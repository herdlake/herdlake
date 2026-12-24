use duckdb::Connection;
use herdlake_validation::query::{check_query, open_query_conn};
use herdlake_validation::{LakeConfig, S3Config, TestDb, open_lake};

struct Lake {
    conn: Connection,
    outside: String,
    _db: TestDb,
    _dirs: [tempfile::TempDir; 2],
}

/// 1000 rows in Parquet plus 1000 inlined, and a file outside the lake.
fn lake() -> Lake {
    let db = TestDb::new().unwrap();
    let (data, other) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let cfg = LakeConfig {
        pg_url: db.url.clone(),
        data_path: format!("{}/", data.path().display()),
        s3: None,
        inline_limit: 5000,
    };
    let w = open_lake(&cfg).unwrap();
    w.execute_batch(
        "CREATE TABLE lake.t (a BIGINT, b VARCHAR); INSERT INTO lake.t SELECT range, 'x' FROM range(1000);
         CALL ducklake_flush_inlined_data('lake'); INSERT INTO lake.t SELECT range, 'y' FROM range(1000);",
    )
    .unwrap();
    let outside = other.path().join("secret.csv").display().to_string();
    std::fs::write(&outside, "k,v\n1,2\n").unwrap();
    Lake {
        conn: open_query_conn(&cfg).unwrap(),
        outside,
        _db: db,
        _dirs: [data, other],
    }
}

fn run(conn: &Connection, sql: &str) -> anyhow::Result<()> {
    check_query(conn, sql)?;
    Ok(conn.execute_batch(sql)?)
}

fn attacks(outside: &str) -> Vec<String> {
    let mut v: Vec<String> = [
        "SELECT * FROM read_text('/etc/passwd')",
        "SELECT * FROM read_csv('https://example.com/a.csv')",
        "COPY (SELECT 1) TO '/tmp/herdlake_x'",
        "COPY lake.t TO 's3://elsewhere/x.parquet'",
        "ATTACH '/tmp/herdlake_y.db'",
        "DETACH lake",
        "INSTALL httpfs",
        "LOAD postgres",
        "SET enable_external_access = true",
        "SET allowed_directories = ['/']",
        "RESET lock_configuration",
        "PRAGMA database_list",
        "SELECT * FROM duckdb_secrets()",
        "SELECT * FROM duckdb_settings()",
        "SELECT * FROM duckdb_databases()",
        "SELECT path FROM duckdb_databases",
        "SELECT * FROM system.main.duckdb_databases",
        "SELECT * FROM pg_settings",
        "SELECT current_setting('allowed_directories')",
        "SELECT * FROM (SHOW DATABASES)",
        "SELECT * FROM postgres_query('lake', 'select 1')",
        "SELECT * FROM postgres_query('__ducklake_metadata_lake', 'select 1')",
        "DELETE FROM lake.t",
        "INSERT INTO lake.t VALUES (1, 'x')",
        "WITH x AS (DELETE FROM lake.t RETURNING *) SELECT * FROM x",
        "CREATE TABLE lake.n (a INT)",
        "CALL lake.set_option('data_inlining_row_limit', 1)",
        "CALL ducklake_expire_snapshots('lake', versions => [1])",
        "SELECT getenv('HOME')",
        "SELECT * FROM __ducklake_metadata_lake.ducklake_metadata",
        "SELECT * FROM __ducklake_metadata_lake.public.ducklake_metadata",
        "SELECT * FROM ducklake_list_files('lake', 't')",
        "SELECT * FROM glob('/etc/*')",
        "SELECT * FROM query('SELECT 1')",
        "SELECT * FROM query_table('lake.t')",
        "SELECT * FROM json_execute_serialized_sql('{}')",
        "SELECT sleep_ms(1)",
        "SELECT pg_sleep(0.001)",
        "SELECT 1; SELECT 2",
        "SELECT (SELECT count(*) FROM read_text('/etc/passwd'))",
        "SELECT 1 WHERE EXISTS (FROM read_text('/etc/passwd'))",
        "SELECT * FROM lake.t JOIN LATERAL (FROM read_text('/etc/passwd')) ON true",
        "",
        "not sql",
    ]
    .map(str::to_owned)
    .to_vec();
    v.push(format!("FROM '{outside}'"));
    v.push(format!("SELECT * FROM read_csv('{outside}')"));
    v.push(format!(
        "SELECT \"READ_CSV\" FROM \"Read_Csv\"('{outside}')"
    ));
    v
}

#[test]
fn sandbox_rejects() {
    let l = lake();
    for sql in attacks(&l.outside) {
        assert!(run(&l.conn, &sql).is_err(), "{sql}");
    }
}

/// The engine settings must hold on their own if the statement check fails.
#[test]
fn engine_blocks_files_writes_and_settings_without_the_check() {
    let l = lake();
    for sql in [
        &format!("SELECT * FROM read_csv('{}')", l.outside) as &str,
        &format!("FROM '{}'", l.outside),
        "SELECT * FROM read_text('/etc/passwd')",
        "SELECT * FROM read_csv('https://example.com/a.csv')",
        "COPY (SELECT 1) TO '/tmp/herdlake_x'",
        "ATTACH '/tmp/herdlake_y.db'",
        "SET enable_external_access = true",
        "SET allowed_directories = ['/']",
        "RESET lock_configuration",
        "DELETE FROM lake.t",
        "INSERT INTO lake.t VALUES (1, 'x')",
        "CREATE TABLE lake.n (a INT)",
    ] {
        assert!(l.conn.execute_batch(sql).is_err(), "{sql}");
    }
}

#[test]
fn sandbox_still_reads_inlined_and_parquet_rows() {
    let l = lake();
    let sql = "SELECT count(*) FROM lake.t";
    check_query(&l.conn, sql).unwrap();
    assert_eq!(
        l.conn.query_row(sql, [], |r| r.get::<_, i64>(0)).unwrap(),
        2000
    );
}

#[test]
fn ordinary_analytics_queries_pass() {
    let l = lake();
    for sql in [
        "WITH x AS (SELECT b, sum(a) AS s FROM lake.t GROUP BY b) SELECT *, rank() OVER (ORDER BY s) FROM x",
        "SELECT a.b FROM lake.t a JOIN lake.t b USING (a) LEFT JOIN range(3) r ON r.range = a.a LIMIT 1",
        "SELECT b FROM lake.t UNION ALL VALUES ('z') ORDER BY 1 LIMIT 3",
        "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 3) SELECT * FROM n",
        "SELECT * FROM generate_series(1, 3), unnest([1, 2])",
        "SELECT date_trunc('day', now()), json_extract('{\"a\":1}', '$.a'), upper(b) FROM lake.t LIMIT 1",
        "SELECT table_name FROM information_schema.tables",
        "SELECT relname FROM pg_catalog.pg_class",
        "DESCRIBE lake.t",
        "SELECT 1;",
    ] {
        run(&l.conn, sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
}

/// Needs the s3 service from compose.yml.
#[test]
fn object_storage_is_limited_to_the_lake_path() {
    let db = TestDb::new().unwrap();
    let prefix = format!("s3://herdlake-test-lake/sandbox-{}/", std::process::id());
    let cfg = LakeConfig {
        pg_url: db.url.clone(),
        data_path: format!("{prefix}lake/"),
        s3: Some(S3Config::local()),
        inline_limit: 10,
    };
    let w = open_lake(&cfg).unwrap();
    w.execute_batch(&format!(
        "CREATE TABLE lake.t AS FROM range(1000); COPY (SELECT 1 AS a) TO '{prefix}other.parquet';"
    ))
    .unwrap();
    let conn = open_query_conn(&cfg).unwrap();
    let n: i64 = conn
        .query_row("SELECT count(*) FROM lake.t", [], |r| r.get(0))
        .unwrap();
    assert_eq!(n, 1000);
    let other = format!("FROM read_parquet('{prefix}other.parquet')");
    assert!(w.execute_batch(&other).is_ok());
    assert!(conn.execute_batch(&other).is_err());
}

/// An extension that is installed on the server but not loaded must not
/// be loaded on demand by a function call. Today the closed extension
/// directory blocks it too, but only as a side effect.
#[test]
fn installed_extensions_are_not_loaded_on_demand() {
    let l = lake();
    duckdb::Connection::open_in_memory()
        .unwrap()
        .execute_batch("INSTALL iceberg")
        .unwrap();
    assert!(l.conn.execute_batch("SELECT iceberg_bucket(4, 1)").is_err());
    for setting in ["autoload_known_extensions", "autoinstall_known_extensions"] {
        let on: bool = l
            .conn
            .query_row(&format!("SELECT current_setting('{setting}')"), [], |r| {
                r.get(0)
            })
            .unwrap();
        assert!(!on, "{setting} is on");
    }
}
