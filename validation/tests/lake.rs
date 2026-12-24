use duckdb::Connection;
use herdlake_validation::{LakeConfig, TestDb, diff_rows, open_lake};
use std::path::Path;

fn setup() -> (TestDb, tempfile::TempDir, LakeConfig) {
    let db = TestDb::new().unwrap();
    let dir = tempfile::tempdir().unwrap();
    let cfg = LakeConfig {
        pg_url: db.url.clone(),
        data_path: format!("{}/", dir.path().display()),
        s3: None,
        inline_limit: 5000,
    };
    (db, dir, cfg)
}

fn scalar(c: &Connection, sql: &str) -> i64 {
    c.query_row(sql, [], |r| r.get(0)).unwrap()
}

fn parquet_files(dir: &Path) -> usize {
    std::fs::read_dir(dir)
        .map(|entries| {
            entries
                .flatten()
                .map(|e| {
                    let p = e.path();
                    if p.is_dir() {
                        parquet_files(&p)
                    } else {
                        usize::from(p.extension().is_some_and(|x| x == "parquet"))
                    }
                })
                .sum()
        })
        .unwrap_or(0)
}

#[test]
fn small_write_is_inlined() {
    let (_db, dir, cfg) = setup();
    let lake = open_lake(&cfg).unwrap();
    lake.execute_batch("CREATE TABLE lake.t (a BIGINT); INSERT INTO lake.t FROM range(1000);")
        .unwrap();
    assert_eq!(scalar(&lake, "SELECT count(*) FROM lake.t"), 1000);
    assert_eq!(parquet_files(dir.path()), 0);
}

#[test]
fn data_and_offset_roll_back_together() {
    let (_db, _dir, cfg) = setup();
    let lake = open_lake(&cfg).unwrap();
    lake.execute_batch(
        "CREATE TABLE lake.t (a BIGINT);
         CREATE TABLE lake.offsets (seq BIGINT);
         INSERT INTO lake.offsets VALUES (0);
         BEGIN;
         INSERT INTO lake.t FROM range(10);
         UPDATE lake.offsets SET seq = 10;
         ROLLBACK;",
    )
    .unwrap();
    assert_eq!(scalar(&lake, "SELECT count(*) FROM lake.t"), 0);
    assert_eq!(scalar(&lake, "SELECT seq FROM lake.offsets"), 0);
}

#[test]
fn second_connection_reads_inlined_rows() {
    let (_db, _dir, cfg) = setup();
    let lake = open_lake(&cfg).unwrap();
    lake.execute_batch("CREATE TABLE lake.t (a BIGINT); INSERT INTO lake.t FROM range(1000);")
        .unwrap();
    let other = open_lake(&cfg).unwrap();
    assert_eq!(scalar(&other, "SELECT count(*) FROM lake.t"), 1000);
}

#[test]
fn diff_rows_detects_a_changed_value() {
    let a = Connection::open_in_memory().unwrap();
    let b = Connection::open_in_memory().unwrap();
    let same = "SELECT i, i * 2 AS v FROM range(5) t(i)";
    let changed = "SELECT i, CASE WHEN i = 3 THEN 7 ELSE i * 2 END AS v FROM range(5) t(i)";
    assert!(diff_rows(&a, same, &b, same).unwrap().is_empty());
    assert_eq!(diff_rows(&a, same, &b, changed).unwrap().len(), 1);
    assert_eq!(
        diff_rows(&a, same, &b, "SELECT 1::BIGINT AS i, 2::BIGINT AS v")
            .unwrap()
            .len(),
        4
    );
}

#[test]
fn test_database_uses_synchronous_commit() {
    let db = TestDb::new().unwrap();
    let mut pg = postgres::Client::connect(&db.url, postgres::NoTls).unwrap();
    let v: String = pg.query_one("SHOW synchronous_commit", &[]).unwrap().get(0);
    assert_eq!(v, "on");
}
