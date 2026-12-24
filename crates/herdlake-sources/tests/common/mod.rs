//! Checks shared by the source test suites. Each takes a client, a database
//! and a table name the caller owns.
#![allow(dead_code)]

use herdlake_core::{
    CaptureLimits, Op, PollRequest, PollResult, Rows, SqlValue, parse_poll, poll_sql,
};
use herdlake_sources::{Client, DbRef, SourceError, install, read_schema, uninstall};

pub async fn run(client: &Client, db: &DbRef, sql: &[&str]) -> Vec<Rows> {
    let stmts: Vec<String> = sql.iter().map(|s| (*s).to_owned()).collect();
    match client.batch(db, &stmts).await {
        Ok(rows) => rows,
        Err(e) => panic!("{e} in {stmts:?}"),
    }
}

pub fn int(rows: &Rows) -> i64 {
    match rows.rows.first().and_then(|r| r.first()) {
        Some(SqlValue::Int(i)) => *i,
        other => panic!("expected an integer, got {other:?}"),
    }
}

/// A batch whose second statement fails at prepare time, and one whose last
/// statement fails at run time, both leave the table untouched.
pub async fn failing_statement_rolls_back(client: &Client, db: &DbRef, table: &str) {
    let drop = format!("DROP TABLE IF EXISTS {table}");
    run(
        client,
        db,
        &[
            &drop,
            &format!("CREATE TABLE {table} (x INTEGER CHECK (x < 10))"),
        ],
    )
    .await;

    let missing = format!("{table}_missing");
    let prepare_fails = [
        format!("INSERT INTO {table} VALUES (1)"),
        format!("INSERT INTO {missing} VALUES (1)"),
    ];
    let err = client.batch(db, &prepare_fails).await.unwrap_err();
    assert!(matches!(err, SourceError::Sql(_)), "got {err:?}");

    let run_fails = [
        format!("INSERT INTO {table} VALUES (1)"),
        format!("INSERT INTO {table} VALUES (2)"),
        format!("INSERT INTO {table} VALUES (99)"),
    ];
    let err = client.batch(db, &run_fails).await.unwrap_err();
    assert!(matches!(err, SourceError::Sql(_)), "got {err:?}");

    let count = format!("SELECT count(*) AS n FROM {table}");
    let rows = run(client, db, &[&count, &drop]).await;
    assert_eq!(int(&rows[0]), 0, "the failed batches left rows behind");
}

/// Installs capture, writes three rows with `write` (or through the client),
/// polls them back, then uninstalls. Returns the poll result.
pub async fn install_then_poll(client: &Client, db: &DbRef, table: &str) -> PollResult {
    run(
        client,
        db,
        &[
            &format!("DROP TABLE IF EXISTS {table}"),
            &format!("CREATE TABLE {table} (id INTEGER PRIMARY KEY, v TEXT)"),
        ],
    )
    .await;
    let report = install(client, db, &CaptureLimits::default())
        .await
        .unwrap();
    assert!(report.tables.iter().any(|t| t.name == table));
    run(
        client,
        db,
        &[&format!(
            "INSERT INTO {table} (id, v) VALUES (1, 'a'), (2, 'b'), (3, 'c')"
        )],
    )
    .await;
    let result = poll(client, db, table).await;
    finish(client, db, table).await;
    result
}

/// Polls from the start and checks there are three inserts into `table`.
pub async fn poll(client: &Client, db: &DbRef, table: &str) -> PollResult {
    let req = PollRequest {
        prune_below: None,
        check: None,
        after: 0,
        limit: 1000,
        probe: client.schema_probe(),
    };
    let results = client.batch(db, &poll_sql(&req)).await.unwrap();
    let mut result = parse_poll(&req, &results).unwrap();
    result.changes.retain(|c| c.table == table);
    assert_eq!(result.changes.len(), 3, "{:?}", result.changes);
    assert!(result.changes.iter().all(|c| c.op == Op::Insert));
    assert!(!result.restored && !result.overflow);
    result
}

/// Uninstalls capture, checks no trigger is left and drops the table.
pub async fn finish(client: &Client, db: &DbRef, table: &str) {
    uninstall(client, db).await.unwrap();
    let after = read_schema(client, db).await.unwrap();
    assert!(
        after.installed_triggers.is_empty(),
        "{:?}",
        after.installed_triggers
    );
    run(client, db, &[&format!("DROP TABLE IF EXISTS {table}")]).await;
}

/// Removes every trace of capture: triggers and Herdlake tables.
pub async fn reset(client: &Client, db: &DbRef) {
    uninstall(client, db).await.unwrap();
    run(
        client,
        db,
        &[
            "DROP TABLE IF EXISTS _herdlake_changes",
            "DROP TABLE IF EXISTS _herdlake_meta",
        ],
    )
    .await;
}

pub async fn large_integers_survive_transport(client: &Client, db: &DbRef) {
    let rows = run(
        client,
        db,
        &["SELECT 9007199254740993 AS big, -9223372036854775808 AS min, 1.5 AS f, NULL AS n, 'x' AS t"],
    )
    .await;
    assert_eq!(
        rows[0].rows[0],
        vec![
            SqlValue::Int(9_007_199_254_740_993),
            SqlValue::Int(i64::MIN),
            SqlValue::Real(1.5),
            SqlValue::Null,
            SqlValue::Text("x".to_owned()),
        ]
    );
    assert_eq!(rows[0].columns, ["big", "min", "f", "n", "t"]);
}

/// The schema signature a poll reads with the client's probe: after setup,
/// after `ALTER TABLE ADD COLUMN`, after `CREATE TABLE`. Cleans up after.
pub async fn probe_changes_on_alter(client: &Client, db: &DbRef, table: &str) -> Vec<String> {
    let other = format!("{table}_2");
    run(
        client,
        db,
        &[
            &format!("DROP TABLE IF EXISTS {table}"),
            &format!("DROP TABLE IF EXISTS {other}"),
            &format!("CREATE TABLE {table} (id INTEGER PRIMARY KEY)"),
        ],
    )
    .await;
    install(client, db, &CaptureLimits::default())
        .await
        .unwrap();
    let mut seen = vec![signature(client, db).await];
    run(
        client,
        db,
        &[&format!("ALTER TABLE {table} ADD COLUMN extra TEXT")],
    )
    .await;
    seen.push(signature(client, db).await);
    run(
        client,
        db,
        &[&format!("CREATE TABLE {other} (id INTEGER PRIMARY KEY)")],
    )
    .await;
    seen.push(signature(client, db).await);
    uninstall(client, db).await.unwrap();
    run(
        client,
        db,
        &[
            &format!("DROP TABLE IF EXISTS {table}"),
            &format!("DROP TABLE IF EXISTS {other}"),
        ],
    )
    .await;
    assert_ne!(seen[0], seen[1], "ADD COLUMN: {seen:?}");
    assert_ne!(seen[1], seen[2], "CREATE TABLE: {seen:?}");
    seen
}

async fn signature(client: &Client, db: &DbRef) -> String {
    let req = PollRequest {
        prune_below: None,
        check: None,
        after: 0,
        limit: 1,
        probe: client.schema_probe(),
    };
    let results = client.batch(db, &poll_sql(&req)).await.unwrap();
    parse_poll(&req, &results).unwrap().schema_signature
}
