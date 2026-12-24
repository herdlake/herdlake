#![allow(dead_code)]
use duckdb::Connection;
use herdlake_core::config::LakeSection;
use herdlake_core::{Column, Table};
use herdlake_lake::{Role, open_lake};
use herdlake_testkit::TestDb;

pub struct TestLake {
    pub db: TestDb,
    pub dir: tempfile::TempDir,
    pub cfg: LakeSection,
}

pub fn test_lake() -> TestLake {
    let db = TestDb::new().unwrap();
    let dir = tempfile::tempdir().unwrap();
    let cfg = LakeSection {
        catalog: db.url.clone(),
        data_path: format!("{}/", dir.path().display()),
        memory_limit: "1GB".to_owned(),
        inlining_row_limit: Some(100_000),
        catalog_max_connections: None,
        s3: None,
    };
    TestLake { db, dir, cfg }
}

impl TestLake {
    pub fn conn(&self) -> Connection {
        open_lake(&self.cfg, Role::Commit).unwrap()
    }
}

pub fn table(name: &str, cols: &[(&str, &str)], pk: &[&str]) -> Table {
    Table {
        name: name.to_owned(),
        columns: cols
            .iter()
            .map(|(n, t)| Column {
                name: (*n).to_owned(),
                declared_type: (*t).to_owned(),
                default_sql: None,
            })
            .collect(),
        pk: pk.iter().map(|s| (*s).to_owned()).collect(),
        rowid_pk: pk.is_empty(),
        unique: Vec::new(),
        rowid_alias: None,
    }
}

pub fn columns_of(conn: &Connection, schema: &str, table: &str) -> Vec<(String, String)> {
    let mut stmt = conn
        .prepare(
            "SELECT column_name, data_type FROM information_schema.columns \
             WHERE table_catalog = 'lake' AND table_schema = ? AND table_name = ? ORDER BY ordinal_position",
        )
        .unwrap();
    stmt.query_map([schema, table], |r| Ok((r.get(0)?, r.get(1)?)))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

pub fn tables_in(conn: &Connection, schema: &str) -> Vec<String> {
    let mut stmt = conn
        .prepare(
            "SELECT table_name FROM information_schema.tables \
             WHERE table_catalog = 'lake' AND table_schema = ? ORDER BY table_name",
        )
        .unwrap();
    stmt.query_map([schema], |r| r.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}
