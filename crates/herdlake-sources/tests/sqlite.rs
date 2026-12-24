mod common;

use common::{failing_statement_rolls_back, int, run};
use herdlake_core::{
    CaptureLimits, Op, PollRequest, SchemaProbe, load_config, parse_poll, poll_sql,
};
use herdlake_sources::{Client, DbRef, SourceError, install, read_schema, uninstall};
use herdlake_testkit::sqlite_dir;
use rusqlite::Connection;

fn create(dir: &std::path::Path, file: &str) -> DbRef {
    let path = dir.join(file);
    Connection::open(&path).unwrap();
    DbRef {
        name: file.split('.').next().unwrap().to_owned(),
        locator: path.display().to_string(),
    }
}

/// The client as `serve` would build it, from a config file.
fn client(dir: &std::path::Path, glob: &str) -> Client {
    let config = dir.join("herdlake.toml.txt");
    std::fs::write(
        &config,
        format!(
            "[lake]\ncatalog = \"x\"\ndata_path = \"x\"\n\n[[source]]\nname = \"local\"\nkind = \"sqlite\"\npath = {:?}\nmatch = {glob:?}\n",
            dir.display().to_string()
        ),
    )
    .unwrap();
    let config = load_config(&config).unwrap();
    Client::from_config(&config.sources[0]).unwrap()
}

#[tokio::test]
async fn a_failing_statement_rolls_back_the_whole_batch() {
    let dir = sqlite_dir();
    let db = create(dir.path(), "shop.db");
    let client = client(dir.path(), "*");
    failing_statement_rolls_back(&client, &db, "t").await;
}

#[tokio::test]
async fn results_come_back_one_per_statement() {
    let dir = sqlite_dir();
    let db = create(dir.path(), "shop.db");
    let client = client(dir.path(), "*");
    let rows = run(
        &client,
        &db,
        &[
            "CREATE TABLE t (x)",
            "INSERT INTO t VALUES (7)",
            "SELECT x, 'a' AS y FROM t",
        ],
    )
    .await;
    assert_eq!(rows.len(), 3);
    assert!(rows[0].columns.is_empty() && rows[1].columns.is_empty());
    assert_eq!(rows[2].columns, ["x", "y"]);
    assert_eq!(int(&rows[2]), 7);
}

#[tokio::test]
async fn discovery_lists_matching_files_and_a_removed_file_is_gone() {
    let dir = sqlite_dir();
    let a = create(dir.path(), "tenant-a.db");
    let b = create(dir.path(), "tenant-b.sqlite");
    create(dir.path(), "other.db");
    std::fs::write(dir.path().join("tenant-c.txt"), "not a database").unwrap();
    let client = client(dir.path(), "tenant-*");

    let mut found = client.discover().await.unwrap();
    found.sort_by(|x, y| x.name.cmp(&y.name));
    assert_eq!(found, vec![a.clone(), b]);

    std::fs::remove_file(&a.locator).unwrap();
    let err = client
        .batch(&a, &["SELECT 1".to_owned()])
        .await
        .unwrap_err();
    assert!(matches!(err, SourceError::Gone), "got {err:?}");
    // Asking must not bring the file back.
    assert!(!std::path::Path::new(&a.locator).exists());
}

#[tokio::test]
async fn install_then_poll_round_trip() {
    let dir = sqlite_dir();
    let db = create(dir.path(), "shop.db");
    let client = client(dir.path(), "*");
    let conn = Connection::open(&db.locator).unwrap();
    conn.execute_batch("CREATE TABLE items (id INTEGER PRIMARY KEY, v TEXT)")
        .unwrap();

    let report = install(&client, &db, &CaptureLimits::default())
        .await
        .unwrap();
    assert_eq!(report.tables.len(), 1);
    conn.execute_batch("INSERT INTO items VALUES (1, 'a'); INSERT INTO items VALUES (2, 'b'); INSERT INTO items VALUES (3, 'c');")
        .unwrap();

    let req = PollRequest {
        prune_below: None,
        check: None,
        after: 0,
        limit: 100,
        probe: client.schema_probe(),
    };
    let results = client.batch(&db, &poll_sql(&req)).await.unwrap();
    let polled = parse_poll(&req, &results).unwrap();
    assert_eq!(polled.changes.len(), 3);
    assert!(
        polled
            .changes
            .iter()
            .all(|c| c.op == Op::Insert && c.table == "items")
    );
    assert_eq!(client.schema_probe(), SchemaProbe::Pragma);
    assert!(polled.schema_signature.parse::<i64>().is_ok());

    uninstall(&client, &db).await.unwrap();
    assert!(
        read_schema(&client, &db)
            .await
            .unwrap()
            .installed_triggers
            .is_empty()
    );
    let n = run(&client, &db, &["SELECT count(*) FROM _herdlake_changes"]).await;
    assert_eq!(int(&n[0]), 3, "uninstall keeps pending changes");
}

#[tokio::test]
async fn a_locked_database_waits_instead_of_failing() {
    let dir = sqlite_dir();
    let db = create(dir.path(), "shop.db");
    let client = client(dir.path(), "*");
    run(&client, &db, &["CREATE TABLE t (x)"]).await;

    let holder = Connection::open(&db.locator).unwrap();
    holder
        .execute_batch("BEGIN IMMEDIATE; INSERT INTO t VALUES (1);")
        .unwrap();
    let release = std::thread::spawn(move || {
        std::thread::sleep(std::time::Duration::from_millis(300));
        holder.execute_batch("COMMIT").unwrap();
    });
    let rows = run(
        &client,
        &db,
        &["INSERT INTO t VALUES (2)", "SELECT count(*) FROM t"],
    )
    .await;
    release.join().unwrap();
    assert_eq!(int(&rows[1]), 2);
}

#[tokio::test]
async fn existence_is_whether_the_file_is_there() {
    use std::os::unix::fs::PermissionsExt;
    let dir = sqlite_dir();
    let db = create(dir.path(), "here.db");
    let client = client(dir.path(), "*");
    assert_eq!(client.exists(&db).await, Ok(true));
    // Unreadable is still there.
    std::fs::set_permissions(&db.locator, std::fs::Permissions::from_mode(0o000)).unwrap();
    let unreadable = client.exists(&db).await;
    std::fs::set_permissions(&db.locator, std::fs::Permissions::from_mode(0o644)).unwrap();
    assert_eq!(unreadable, Ok(true));
    std::fs::remove_file(&db.locator).unwrap();
    assert_eq!(client.exists(&db).await, Ok(false));
}
