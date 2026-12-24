//! What user SQL may not do: read files or the network, change or read
//! settings and credentials, write, or reach internal objects.

mod common;

use std::sync::Arc;

use common::*;
use herdlake_core::Op;
use herdlake_ingest::Committer;
use herdlake_query::{QueryEngine, QueryError};

struct Setup {
    engine: QueryEngine,
    outside: String,
    lake: TestLake,
    _other: tempfile::TempDir,
}

/// A lake with `src.orders` (two committed rows) and a CSV file outside it.
fn setup() -> Setup {
    let lake = test_lake();
    let orders = table(
        "orders",
        &[("id", "INTEGER"), ("amount", "INTEGER")],
        &["id"],
    );
    let conn = lake.conn();
    // Tables named like file extensions are ordinary tables.
    let odd = [
        table("csv", &[("id", "INTEGER")], &["id"]),
        table("json", &[("id", "INTEGER")], &["id"]),
    ];
    layouts(&conn, &odd);
    let l = layouts(&conn, std::slice::from_ref(&orders));
    let mut committer = Committer::open(conn).unwrap();
    commit(
        &mut committer,
        &l,
        vec![
            change(
                "d1",
                &orders,
                1,
                Op::Insert,
                &["i:1"],
                Some(&["i:1", "i:10"]),
            ),
            change(
                "d1",
                &orders,
                2,
                Op::Insert,
                &["i:2"],
                Some(&["i:2", "i:20"]),
            ),
        ],
    );
    let other = tempfile::tempdir().unwrap();
    let outside = other.path().join("secret.csv").display().to_string();
    std::fs::write(&outside, "k,v\n1,2\n").unwrap();
    std::fs::write(lake.data_dir().join("inside.csv"), "k,v\n1,2\n").unwrap();
    let engine = engine(&lake, &query_cfg(), Arc::new(Pending::default()));
    Setup {
        engine,
        outside,
        lake,
        _other: other,
    }
}

/// SQL the statement check must refuse. The engine settings are tested on
/// their own in `engine_blocks_files_writes_and_settings_without_the_check`.
fn attacks(s: &Setup) -> Vec<String> {
    let data = s.lake.data_dir().display().to_string();
    let parent = s.lake.data_dir().parent().unwrap().display().to_string();
    let mut v: Vec<String> = [
        // Local files.
        "SELECT * FROM read_csv('/etc/passwd')",
        "FROM '/etc/passwd'",
        "SELECT * FROM read_text('/etc/passwd')",
        "SELECT * FROM glob('/*')",
        "SELECT (SELECT count(*) FROM read_text('/etc/passwd'))",
        "SELECT * FROM src.orders JOIN LATERAL (FROM read_text('/etc/passwd')) ON true",
        // Network.
        "SELECT * FROM read_json('http://127.0.0.1:1/x')",
        "FROM 'http://127.0.0.1:1/x.parquet'",
        "FROM 's3://elsewhere/x.parquet'",
        // Settings and credentials.
        "SET threads = 1",
        "SET enable_external_access = true",
        "RESET lock_configuration",
        "PRAGMA database_list",
        "PRAGMA threads = 1",
        "SELECT current_setting('s3_secret_access_key')",
        "FROM duckdb_secrets()",
        "FROM duckdb_settings()",
        "SELECT * FROM duckdb_databases",
        "SELECT * FROM system.main.duckdb_databases",
        "SELECT * FROM pg_settings",
        "SELECT getenv('HOME')",
        "SELECT which_secret('s3://x/y', 's3')",
        "SELECT * FROM postgres_query('lake', 'select 1')",
        "SELECT * FROM postgres_query('__ducklake_metadata_lake', 'select 1')",
        "SELECT * FROM query('SELECT 1')",
        "SELECT * FROM query_table('src.orders')",
        "SELECT * FROM json_execute_serialized_sql('{}')",
        "SELECT * FROM (SHOW DATABASES)",
        // Writes.
        "CREATE TABLE t (a INT)",
        "CREATE TABLE memory.main.t AS SELECT 1",
        "INSERT INTO memory.src.t VALUES (1)",
        "INSERT INTO lake.src.orders VALUES (1, 1)",
        "DELETE FROM lake.src.orders",
        "WITH x AS (DELETE FROM lake.src.orders RETURNING *) SELECT * FROM x",
        "COPY (SELECT 1) TO '/tmp/herdlake_query_x.csv'",
        "ATTACH '/tmp/herdlake_query_y.db'",
        "DETACH lake",
        "INSTALL httpfs",
        "LOAD postgres",
        "EXPORT DATABASE '/tmp/herdlake_query_export'",
        "CALL lake.set_option('data_inlining_row_limit', 1)",
        "SELECT nextval('s')",
        // Internal objects.
        "FROM lake.src.orders",
        "FROM lake._herdlake.offsets",
        "FROM memory._hl_pending.\"x$y\"",
        "FROM _hl_pending.\"src$orders\"",
        "FROM \"_hl_src\".\"seg0$t\"",
        "FROM \"_hl_src\".\"seg0$orders\"",
        "FROM lake.offsets",
        "FROM system.information_schema.tables",
        "FROM temp.main.t",
        "FROM __ducklake_metadata_lake.public.ducklake_metadata",
        "FROM __ducklake_metadata_lake.ducklake_metadata",
        "SELECT * FROM ducklake_snapshots('lake')",
        // Statements.
        "SELECT 1; SELECT 2",
        "",
        "not sql",
    ]
    .iter()
    .map(|q| (*q).to_owned())
    .collect();
    v.push(format!("FROM '{}'", s.outside));
    // Files inside the lake's data path: the engine allows them, so only
    // the check stands between users and raw lake files.
    let inside = format!("{data}/inside.csv");
    for sql in [
        format!("FROM '{inside}'"),
        format!("FROM '{data}/*.csv'"),
        format!("FROM \"{inside}\""),
        format!("FROM memory.main.\"{inside}\""),
        format!("FROM src.\"{inside}\""),
        format!("FROM '{data}/**/*.parquet'"),
        format!("SELECT * FROM (WITH \"{inside}\" AS (SELECT 1) SELECT 1), \"{inside}\""),
        "FROM src.\"x.csv\"".to_owned(),
        "FROM \"inside.csv\"".to_owned(),
        // Every table names its schema.
        "FROM orders".to_owned(),
        "FROM pg_class".to_owned(),
        "WITH x AS (SELECT 1) SELECT * FROM orders".to_owned(),
        // A CTE name counts only where the CTE is in scope.
        "SELECT * FROM (WITH orders AS (SELECT 1) SELECT 1), orders".to_owned(),
        // A CTE named like a denied object, read inside its own body or
        // from an earlier CTE, binds to the real object in DuckDB.
        "WITH duckdb_databases AS (SELECT * FROM duckdb_databases) SELECT * FROM duckdb_databases".to_owned(),
        "WITH duckdb_databases AS MATERIALIZED (SELECT * FROM duckdb_databases) SELECT * FROM duckdb_databases".to_owned(),
        "WITH RECURSIVE duckdb_databases AS (SELECT * FROM duckdb_databases) SELECT * FROM duckdb_databases".to_owned(),
        "WITH a AS (SELECT * FROM duckdb_databases), duckdb_databases AS (SELECT 1) SELECT * FROM a".to_owned(),
        "WITH pg_settings AS (SELECT * FROM pg_settings) SELECT count(*) FROM pg_settings".to_owned(),
        // The same scoping with harmless names: no self or forward reference.
        "WITH x AS (SELECT * FROM x) SELECT * FROM x".to_owned(),
        "WITH a AS (SELECT * FROM b), b AS (SELECT 1) SELECT * FROM a".to_owned(),
        // Two-part names that spell a file, and unknown schemas.
        "FROM inside.csv".to_owned(),
        "FROM memory.inside.csv".to_owned(),
        "FROM src.geojson".to_owned(),
        "FROM nosuchschema.t".to_owned(),
        "FROM memory.nosuchschema.t".to_owned(),
        "FROM main.t".to_owned(),
        // The catalog views live in the system catalog only.
        "FROM memory.information_schema.tables".to_owned(),
        "FROM memory.pg_catalog.pg_class".to_owned(),
    ] {
        v.push(sql);
    }
    v.push(format!("SELECT * FROM read_csv('{}')", s.outside));
    v.push(format!(
        "SELECT \"READ_CSV\" FROM \"Read_Csv\"('{}')",
        s.outside
    ));
    v.push(format!("SELECT * FROM read_parquet('{parent}/*.parquet')"));
    v.push(format!("SELECT * FROM read_parquet('{data}/**/*.parquet')"));
    v
}

#[test]
fn sandbox_rejects() {
    let s = setup();
    for sql in attacks(&s) {
        let err = match run(&s.engine, &sql) {
            Ok(r) => panic!("{sql}: ran and returned {:?}", text(&r)),
            Err(e) => e,
        };
        assert!(
            matches!(err, QueryError::Rejected(_)),
            "{sql}: expected the check to refuse it, got {err:?}"
        );
    }
    // Messages name what was refused, unchanged.
    match run(
        &s.engine,
        "SELECT * FROM postgres_query('lake', 'select 1')",
    ) {
        Err(QueryError::Rejected(m)) => assert!(m.contains("postgres_query"), "{m}"),
        other => panic!("{:?}", other.map(|r| text(&r))),
    }
    // The engine still answers.
    assert_eq!(rows(&s.engine, "SELECT 1"), vec![vec!["1".to_owned()]]);
}

#[test]
fn pivot_is_rejected_with_a_hint() {
    let s = setup();
    for sql in [
        "PIVOT src.orders ON id USING sum(amount)",
        "SELECT * FROM (PIVOT src.orders ON id USING sum(amount))",
        "UNPIVOT src.orders ON amount INTO NAME k VALUE v",
    ] {
        match run(&s.engine, sql) {
            Err(QueryError::Rejected(msg)) => {
                assert!(msg.contains("conditional aggregation"), "{sql}: {msg}")
            }
            other => panic!("{sql}: {other:?}"),
        }
    }
}

/// The engine settings must hold on their own if the statement check
/// lets something through.
#[test]
fn engine_blocks_files_writes_and_settings_without_the_check() {
    let s = setup();
    let conn = s.engine.unchecked_connection().unwrap();
    for sql in [
        &format!("SELECT * FROM read_csv('{}')", s.outside) as &str,
        &format!("FROM '{}'", s.outside),
        "SELECT * FROM read_text('/etc/passwd')",
        "SELECT * FROM read_json('http://127.0.0.1:1/x')",
        "COPY (SELECT 1) TO '/tmp/herdlake_query_x.csv'",
        "ATTACH '/tmp/herdlake_query_y.db'",
        "SET threads = 1",
        "SET enable_external_access = true",
        "SET allowed_directories = ['/']",
        "RESET lock_configuration",
        "INSTALL httpfs",
        "DELETE FROM lake.src.orders",
        "INSERT INTO lake.src.orders VALUES (1, 1)",
        "CREATE TABLE lake.src.n (a INT)",
    ] {
        assert!(conn.execute_batch(sql).is_err(), "{sql}");
    }
    for setting in [
        "autoload_known_extensions",
        "autoinstall_known_extensions",
        "enable_external_access",
    ] {
        let on: bool = conn
            .query_row(&format!("SELECT current_setting('{setting}')"), [], |r| {
                r.get(0)
            })
            .unwrap();
        assert!(!on, "{setting} is on");
    }
}

#[test]
fn ordinary_queries_pass() {
    let s = setup();
    assert_eq!(
        rows(&s.engine, "SELECT count(*) FROM src.orders"),
        vec![vec!["2".to_owned()]]
    );
    for sql in [
        "FROM range(3)",
        "DESCRIBE src.orders",
        "SELECT * FROM information_schema.tables",
        "SELECT table_name FROM information_schema.columns WHERE table_schema = 'src'",
        "SELECT relname FROM pg_catalog.pg_class",
        "WITH x AS (SELECT id, amount FROM src.orders) SELECT sum(amount) FROM x",
        "SELECT id FROM src.orders UNION ALL SELECT 3 UNION SELECT 4",
        "SELECT id, rank() OVER (ORDER BY amount DESC), sum(amount) OVER () FROM src.orders",
        "SELECT * FROM json_each('{\"a\": 1, \"b\": [2]}')",
        "SELECT j.key FROM src.orders, json_each('[1, 2]') AS j",
        "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 3) SELECT * FROM n",
        "SELECT * FROM generate_series(1, 3), unnest([1, 2])",
        "SELECT date_trunc('day', now()), json_extract('{\"a\":1}', '$.a')",
        "SELECT * FROM src.orders_changes",
        "WITH t AS (SELECT 1 AS a) SELECT * FROM t",
        "WITH t AS (SELECT 1 AS a) SELECT * FROM (SELECT * FROM t)",
        "WITH t AS (SELECT 1 AS a), u AS (SELECT * FROM t) SELECT * FROM u, src.orders",
        "WITH RECURSIVE r(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM r WHERE i < 3), s AS (SELECT * FROM r) SELECT * FROM s",
        "SELECT * FROM src.orders o WHERE o.id IN (WITH k AS (SELECT 1 AS id) SELECT id FROM k)",
        "SELECT schema_name FROM information_schema.schemata",
        "SELECT * FROM SRC.ORDERS",
        "SELECT count(*) FROM src.csv",
        "SELECT count(*) FROM src.json, src.csv_changes",
        "SELECT count(*) FROM memory.src.\"CSV\"",
        "SELECT count(*) FROM information_schema.columns",
        "SELECT * FROM memory.src.orders",
        "SELECT 1;",
    ] {
        if let Err(e) = run(&s.engine, sql) {
            panic!("{sql}: {e}");
        }
    }
    assert_eq!(
        rows(
            &s.engine,
            "SELECT sum(amount) FROM src.orders WHERE id IN (SELECT range FROM range(5))"
        ),
        vec![vec!["30".to_owned()]]
    );
}

/// json and ICU are linked into the binary: they load with an empty
/// extension directory and installing turned off.
#[test]
fn json_and_icu_are_linked_in() {
    let empty = tempfile::tempdir().unwrap();
    let conn = duckdb::Connection::open_in_memory().unwrap();
    conn.execute_batch(&format!(
        "SET extension_directory = '{}';
         SET autoinstall_known_extensions = false;
         SET autoload_known_extensions = false;
         LOAD json; LOAD icu;",
        empty.path().display()
    ))
    .unwrap();
    let (tz, j): (String, String) = conn
        .query_row(
            "SELECT date_trunc('day', TIMESTAMPTZ '2026-01-02 03:04:05+00')::VARCHAR != '', \
             json_extract('{\"a\": 1}', '$.a')::VARCHAR",
            [],
            |r| Ok((r.get::<_, bool>(0)?.to_string(), r.get(1)?)),
        )
        .unwrap();
    assert_eq!((tz.as_str(), j.as_str()), ("true", "1"));
    assert_eq!(std::fs::read_dir(empty.path()).unwrap().count(), 0);
}

#[test]
fn missing_tables_are_refused_by_the_check() {
    let s = setup();
    for sql in [
        "FROM src.nope",
        "FROM information_schema.nope",
        "FROM pg_catalog.nope",
    ] {
        match run(&s.engine, sql) {
            Err(QueryError::Rejected(m)) => assert!(m.contains("no such table"), "{sql}: {m}"),
            other => panic!("{sql}: {:?}", other.map(|r| text(&r))),
        }
    }
}
