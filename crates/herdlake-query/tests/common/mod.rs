//! A real lake on the shared PostgreSQL server, a hand-controlled buffer
//! and helpers to commit changes through the ingest commit path.

#![allow(dead_code)]

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use duckdb::Connection;
use duckdb::arrow::util::display::array_value_to_string;
use herdlake_core::config::{LakeSection, QuerySection};
use herdlake_core::{Column, LakeType, Op, RawChange, Table, declared_type};
use herdlake_ingest::{Buffer, Committer, DbKey, Decoded, Folder, Layouts, PendingChanges, decode};
use herdlake_lake::{Catalog, Role, open_lake};
use herdlake_query::{CancelToken, QueryEngine, QueryError, QueryResult};
use herdlake_testkit::TestDb;

pub struct TestLake {
    _db: TestDb,
    _dir: tempfile::TempDir,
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
    TestLake {
        _db: db,
        _dir: dir,
        cfg,
    }
}

impl TestLake {
    pub fn conn(&self) -> Connection {
        open_lake(&self.cfg, Role::Commit).unwrap()
    }

    pub fn data_dir(&self) -> &std::path::Path {
        self._dir.path()
    }
}

/// Changes "not committed yet", set by the test.
#[derive(Default)]
pub struct Pending {
    changes: Mutex<Vec<Decoded>>,
    generation: AtomicU64,
}

impl Pending {
    pub fn set(&self, changes: Vec<Decoded>) {
        *self.changes.lock().unwrap() = changes;
        self.generation.fetch_add(1, Ordering::SeqCst);
    }
}

impl PendingChanges for Pending {
    fn copy(&self) -> Vec<Decoded> {
        self.changes.lock().unwrap().clone()
    }

    fn generation(&self) -> u64 {
        self.generation.load(Ordering::SeqCst)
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
        rowid_alias: if pk.is_empty() { Some("rowid") } else { None },
    }
}

/// Creates (or widens) the lake tables of `tables` under source "src".
pub fn layouts(conn: &Connection, tables: &[Table]) -> Layouts {
    layouts_in(conn, "src", tables)
}

/// [`layouts`] under source `source`.
pub fn layouts_in(conn: &Connection, source: &str, tables: &[Table]) -> Layouts {
    let catalog = Catalog::new(conn);
    catalog.ensure_internal().unwrap();
    let mut out = HashMap::new();
    for t in tables {
        let decl: HashMap<String, String> = t
            .columns
            .iter()
            .map(|c| (c.name.clone(), c.declared_type.clone()))
            .collect();
        let ty = |c: &str| declared_type(&decl[c]).unwrap_or(LakeType::Varchar);
        let layout = catalog.ensure_table(source, t, &ty).unwrap();
        out.insert((source.to_owned(), t.name.clone()), layout);
    }
    out
}

pub fn key(db: &str) -> DbKey {
    (Arc::from("src"), Arc::from(db))
}

/// One change of table `t` in database `db` of source "src". `pk` and
/// `row` are encoded values (`"i:1"`, `"t:x"`).
pub fn change(db: &str, t: &Table, seq: i64, op: Op, pk: &[&str], row: Option<&[&str]>) -> Decoded {
    change_in("src", db, t, seq, op, pk, row)
}

/// [`change`] of source `source`.
pub fn change_in(
    source: &str,
    db: &str,
    t: &Table,
    seq: i64,
    op: Op,
    pk: &[&str],
    row: Option<&[&str]>,
) -> Decoded {
    let cols: Arc<[String]> = t.columns.iter().map(|c| c.name.clone()).collect();
    let name = t.name.clone();
    let raw = RawChange {
        seq,
        nonce: format!("n{seq}"),
        table: t.name.clone(),
        op,
        pk: serde_json::to_string(pk).unwrap(),
        row: row.map(|r| serde_json::to_string(r).unwrap()),
        schema_ver: 1,
        ts_ms: 1_700_000_000_000 + seq,
    };
    decode(
        (Arc::from(source), Arc::from(db)),
        Arc::from(format!("tenant-{db}").as_str()),
        &|tbl: &str, _ver: i64| (tbl == name).then(|| cols.clone()),
        raw,
    )
    .unwrap()
}

/// A buffer holding `changes`, pushed per database in order.
pub fn buffer_of(changes: Vec<Decoded>) -> Buffer {
    let buffer = Buffer::new(usize::MAX);
    let mut per_db: BTreeMap<DbKey, Vec<Decoded>> = BTreeMap::new();
    for c in changes {
        per_db.entry(c.key.clone()).or_default().push(c);
    }
    for (k, v) in per_db {
        buffer.push(&k, v).unwrap();
    }
    buffer
}

pub fn commit(committer: &mut Committer, l: &Layouts, changes: Vec<Decoded>) {
    let batch = buffer_of(changes).take(usize::MAX);
    committer.commit(batch, l).unwrap();
}

pub fn fold(lake: &TestLake, committer: &Committer, l: &Layouts) {
    Folder::new(lake.conn(), committer.active())
        .fold(l)
        .unwrap();
}

pub fn query_cfg() -> QuerySection {
    QuerySection {
        threads: 2,
        memory_limit: "1GB".to_owned(),
        ..QuerySection::default()
    }
}

/// Opens the engine; creates the lake first if no test did.
pub fn engine(lake: &TestLake, cfg: &QuerySection, pending: Arc<Pending>) -> QueryEngine {
    Catalog::new(&lake.conn()).ensure_internal().unwrap();
    QueryEngine::open(&lake.cfg, cfg, pending).unwrap()
}

pub fn run(engine: &QueryEngine, sql: &str) -> Result<QueryResult, QueryError> {
    engine.run(sql, &CancelToken::new())
}

/// The values of a result as text, NULL as "NULL".
pub fn text(result: &QueryResult) -> Vec<Vec<String>> {
    let mut out = Vec::new();
    for b in &result.batches {
        for r in 0..b.num_rows() {
            out.push(
                b.columns()
                    .iter()
                    .map(|c| {
                        if c.is_null(r) {
                            "NULL".to_owned()
                        } else {
                            array_value_to_string(c, r).unwrap()
                        }
                    })
                    .collect(),
            );
        }
    }
    out
}

pub fn rows(engine: &QueryEngine, sql: &str) -> Vec<Vec<String>> {
    match run(engine, sql) {
        Ok(r) => text(&r),
        Err(e) => panic!("{sql}: {e}"),
    }
}

pub fn columns(result: &QueryResult) -> Vec<String> {
    result
        .schema
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect()
}
