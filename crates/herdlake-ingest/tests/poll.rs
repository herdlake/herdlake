use std::collections::{BTreeMap, HashMap};
use std::path::Path;
use std::sync::Arc;

use duckdb::Connection as Lake;
use herdlake_core::config::LakeSection;
use herdlake_core::{
    CaptureLimits, LakeType, Op, SchemaReport, Table, Value, declared_type, decode_row, sql_literal,
};
use herdlake_ingest::{
    Buffer, Committer, DbKey, DbState, Decoded, Folder, Layouts, PollError, PollOutcome,
    SchemaCache, SnapshotReason, current_sql, poll_once,
};
use herdlake_lake::{Catalog, Role, open_lake};
use herdlake_sources::{Client, DbRef, SqliteClient, install};
use herdlake_testkit::{TestDb, sqlite_dir};
use rusqlite::Connection;

const SOURCE: &str = "src";

struct TestLake {
    _db: TestDb,
    _dir: tempfile::TempDir,
    cfg: LakeSection,
}

fn test_lake() -> TestLake {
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

/// Committer, folder and layouts of one lake.
struct Pipe {
    lake: TestLake,
    committer: Committer,
    folder: Folder,
    layouts: Layouts,
}

/// Lake type by declared type; untyped columns hold blobs, so every other
/// storage class there goes to `_hl_mismatch` and stays exact.
fn lake_type(decl: &str) -> LakeType {
    declared_type(decl).unwrap_or(LakeType::Blob)
}

fn pipe(tables: &[Table]) -> Pipe {
    let lake = test_lake();
    let conn = open_lake(&lake.cfg, Role::Commit).unwrap();
    let catalog = Catalog::new(&conn);
    catalog.ensure_internal().unwrap();
    let mut layouts = HashMap::new();
    for t in tables {
        let decl: HashMap<String, String> = t
            .columns
            .iter()
            .map(|c| (c.name.clone(), c.declared_type.clone()))
            .collect();
        let layout = catalog
            .ensure_table(SOURCE, t, &|c: &str| lake_type(&decl[c]))
            .unwrap();
        layouts.insert((SOURCE.to_owned(), t.name.clone()), layout);
    }
    let committer = Committer::open(conn).unwrap();
    let folder = Folder::new(
        open_lake(&lake.cfg, Role::Commit).unwrap(),
        committer.active(),
    );
    Pipe {
        lake,
        committer,
        folder,
        layouts,
    }
}

impl Pipe {
    /// Commits everything buffered, moves the confirmed positions, folds.
    fn commit(&mut self, buffer: &Buffer, states: &mut [&mut DbState]) {
        let batch = buffer.take(usize::MAX);
        let outcome = self.committer.commit(batch, &self.layouts).unwrap();
        for s in states.iter_mut() {
            if let Some(pos) = outcome.committed.get(&s.key) {
                s.confirmed = Some(pos.clone());
            }
        }
        self.folder.fold(&self.layouts).unwrap();
    }

    fn reader(&self) -> Lake {
        open_lake(&self.lake.cfg, Role::Commit).unwrap()
    }
}

/// Runs a future to completion. The tests are synchronous because the
/// catalog helpers use the blocking PostgreSQL client, which refuses to run
/// inside an async runtime.
fn block<F: std::future::Future>(f: F) -> F::Output {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(f)
}

fn client(dir: &Path) -> Client {
    Client::Sqlite(SqliteClient::new(dir.to_path_buf(), "*".to_owned()))
}

/// Creates `name.db` with `ddl` and installs capture.
fn source_db(
    client: &Client,
    dir: &Path,
    name: &str,
    ddl: &str,
    limits: &CaptureLimits,
) -> (DbRef, SchemaReport) {
    let path = dir.join(format!("{name}.db"));
    Connection::open(&path).unwrap().execute_batch(ddl).unwrap();
    let db = DbRef {
        name: name.to_owned(),
        locator: path.display().to_string(),
    };
    let report = block(install(client, &db, limits)).unwrap();
    (db, report)
}

fn key(name: &str) -> DbKey {
    (Arc::from(SOURCE), Arc::from(name))
}

/// A database whose capture was installed before any row was written, so
/// it needs no initial snapshot: the lake position starts at 0.
fn state(db: &DbRef, report: &SchemaReport) -> DbState {
    let schema = SchemaCache::new();
    schema.set_installed(report, None);
    DbState {
        key: key(&db.name),
        tenant: Arc::from(format!("tenant-{}", db.name).as_str()),
        db: db.clone(),
        read: 0,
        confirmed: Some((0, String::new())),
        pruned: 0,
        schema: Arc::new(schema),
        more: false,
        pushed_bytes: 0,
    }
}

/// Polls until idle, then commits and folds; repeats until nothing is new.
fn sync(client: &Client, state: &mut DbState, buffer: &Buffer, pipe: &mut Pipe, limit: u32) {
    loop {
        let mut read = 0;
        loop {
            match block(poll_once(client, state, buffer, limit)).unwrap() {
                PollOutcome::Changes(n) => read += n,
                PollOutcome::Idle => break,
                other => panic!("unexpected poll outcome {other:?}"),
            }
        }
        if read == 0 {
            return;
        }
        pipe.commit(buffer, &mut [state]);
    }
}

fn sql_value(v: rusqlite::types::ValueRef<'_>) -> Value {
    use rusqlite::types::ValueRef;
    match v {
        ValueRef::Null => Value::Null,
        ValueRef::Integer(i) => Value::Int(i),
        ValueRef::Real(f) => Value::Real(f),
        ValueRef::Text(t) => Value::Text(t.to_vec()),
        ValueRef::Blob(b) => Value::Blob(b.to_vec()),
    }
}

/// Source rows by integer key: every column, in table order.
fn source_rows(path: &str, table: &Table) -> BTreeMap<i64, Vec<Value>> {
    let conn = Connection::open(path).unwrap();
    let cols: Vec<String> = table
        .columns
        .iter()
        .map(|c| format!("\"{}\"", c.name))
        .collect();
    let mut st = conn
        .prepare(&format!(
            "SELECT \"{}\", {} FROM \"{}\"",
            table.pk[0],
            cols.join(", "),
            table.name
        ))
        .unwrap();
    let mut out = BTreeMap::new();
    let mut rows = st.query([]).unwrap();
    while let Some(r) = rows.next().unwrap() {
        let id: i64 = r.get(0).unwrap();
        let values = (1..=cols.len())
            .map(|i| sql_value(r.get_ref(i).unwrap()))
            .collect();
        out.insert(id, values);
    }
    out
}

/// Lake rows of `db` by integer key, rebuilt as source values: typed
/// columns map back one to one, NULLs come from `_hl_mismatch` when there.
fn lake_rows(pipe: &Pipe, db: &str, table: &Table) -> BTreeMap<i64, Vec<Value>> {
    let layout = &pipe.layouts[&(SOURCE.to_owned(), table.name.clone())];
    let lake = pipe.reader();
    let cols: Vec<String> = layout
        .columns
        .iter()
        .map(|c| format!("\"{}\"", c.lake))
        .collect();
    let mut st = lake
        .prepare(&format!(
            "SELECT _hl_pk, {}, _hl_mismatch FROM ({}) WHERE _hl_db = ?",
            cols.join(", "),
            current_sql(layout)
        ))
        .unwrap();
    let mut out = BTreeMap::new();
    let mut rows = st.query([db]).unwrap();
    while let Some(r) = rows.next().unwrap() {
        let pk: String = r.get(0).unwrap();
        let [Value::Int(id)] = decode_row(&pk).unwrap()[..] else {
            panic!("integer key expected");
        };
        let mismatch: Option<String> = r.get(cols.len() + 1).unwrap();
        let mismatch: HashMap<String, Option<String>> = mismatch
            .map(|m| serde_json::from_str(&m).unwrap())
            .unwrap_or_default();
        let mut values = Vec::new();
        for (i, c) in layout.columns.iter().enumerate() {
            let v: duckdb::types::Value = r.get(i + 1).unwrap();
            values.push(match v {
                duckdb::types::Value::Null => match mismatch.get(&c.lake) {
                    Some(enc) => {
                        decode_row(&serde_json::to_string(&[enc]).unwrap()).unwrap()[0].clone()
                    }
                    None => Value::Null,
                },
                duckdb::types::Value::BigInt(i) => Value::Int(i),
                duckdb::types::Value::Double(f) => Value::Real(f),
                duckdb::types::Value::Text(s) => Value::Text(s.into_bytes()),
                duckdb::types::Value::Blob(b) => Value::Blob(b),
                other => panic!("unexpected lake value {other:?}"),
            });
        }
        out.insert(id, values);
    }
    out
}

fn pending(path: &str) -> Vec<(i64, String)> {
    let conn = Connection::open(path).unwrap();
    let mut st = conn
        .prepare("SELECT seq, op FROM _herdlake_changes ORDER BY seq")
        .unwrap();
    st.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

/// xorshift64*, seeded: the same writes on every run.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_f491_4f6c_dd1d)
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }

    fn pick<'a, T>(&mut self, items: &'a [T]) -> &'a T {
        &items[self.below(items.len() as u64) as usize]
    }
}

fn pool() -> Vec<Value> {
    vec![
        Value::Null,
        Value::Int(0),
        Value::Int(-7),
        Value::Int(i64::MIN),
        Value::Int(i64::MAX),
        Value::Real(2.5),
        Value::Real(-1e300),
        Value::Text(b"plain".to_vec()),
        Value::Text(b"".to_vec()),
        Value::Text(b"a\0b".to_vec()),
        Value::Text("\u{fc}ber".as_bytes().to_vec()),
        Value::Text(vec![0xff, 0xfe, b'x']),
        Value::Blob(vec![0, 1, 2]),
        Value::Blob(Vec::new()),
    ]
}

const ROWS_DDL: &str = "CREATE TABLE t (id INTEGER PRIMARY KEY, email TEXT UNIQUE, \
    i INTEGER, r REAL, x TEXT, u)";

#[test]
fn rows_written_between_polls_reach_the_lake_identically() {
    let dir = sqlite_dir();
    let client = client(dir.path());
    let (db, report) = source_db(
        &client,
        dir.path(),
        "a",
        ROWS_DDL,
        &CaptureLimits::default(),
    );
    let table = report.tables[0].clone();
    let mut pipe = pipe(&report.tables);
    let mut st = state(&db, &report);
    let buffer = Buffer::new(usize::MAX);
    let src = Connection::open(&db.locator).unwrap();
    let values = pool();
    let emails: Vec<Value> = ["a", "b", "c", "d"]
        .iter()
        .map(|e| Value::Text(e.as_bytes().to_vec()))
        .chain([Value::Null])
        .collect();
    let mut rng = Rng(0x9e37_79b9_7f4a_7c15);
    let lit = |v: &Value| sql_literal(v);

    let mut ops = [0usize; 6];
    for round in 0..12 {
        for _ in 0..40 {
            let id = rng.below(25) + 1;
            let op = rng.below(6) as usize;
            let sql = match op {
                0 | 1 => format!(
                    "INSERT OR {} INTO t VALUES ({id}, {}, {}, {}, {}, {})",
                    if op == 0 { "REPLACE" } else { "IGNORE" },
                    lit(rng.pick(&emails)),
                    lit(rng.pick(&values)),
                    lit(rng.pick(&values)),
                    lit(rng.pick(&values)),
                    lit(rng.pick(&values)),
                ),
                2 => format!(
                    "UPDATE t SET i = {}, r = {}, x = {}, u = {} WHERE id = {id}",
                    lit(rng.pick(&values)),
                    lit(rng.pick(&values)),
                    lit(rng.pick(&values)),
                    lit(rng.pick(&values)),
                ),
                3 => format!(
                    "UPDATE OR REPLACE t SET email = {} WHERE id = {id}",
                    lit(rng.pick(&emails))
                ),
                4 => format!(
                    "UPDATE OR IGNORE t SET id = {} WHERE id = {id}",
                    rng.below(25) + 1
                ),
                _ => format!("DELETE FROM t WHERE id = {id}"),
            };
            src.execute_batch(&sql).unwrap();
            ops[op] += 1;
        }
        sync(&client, &mut st, &buffer, &mut pipe, 13);
        assert_eq!(
            lake_rows(&pipe, "a", &table),
            source_rows(&db.locator, &table),
            "round {round}"
        );
    }
    let source = source_rows(&db.locator, &table);
    assert!(source.len() > 5, "the source keeps rows: {}", source.len());
    let rechecks: i64 = pipe
        .reader()
        .query_row(
            &format!(
                "SELECT count(*) FROM {} WHERE op = 'c'",
                pipe.layouts[&(SOURCE.to_owned(), "t".to_owned())].log
            ),
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert!(
        rechecks > 0,
        "REPLACE through the email index was rechecked"
    );
}

#[test]
fn the_source_is_pruned_only_after_the_lake_commit() {
    let dir = sqlite_dir();
    let client = client(dir.path());
    let (db, report) = source_db(
        &client,
        dir.path(),
        "a",
        ROWS_DDL,
        &CaptureLimits::default(),
    );
    let mut pipe = pipe(&report.tables);
    let mut st = state(&db, &report);
    let buffer = Buffer::new(usize::MAX);
    let src = Connection::open(&db.locator).unwrap();
    src.execute_batch(
        "INSERT INTO t (id, i) VALUES (1, 1); INSERT INTO t (id, i) VALUES (2, 2); \
         UPDATE t SET i = 3 WHERE id = 1;",
    )
    .unwrap();

    let out = block(poll_once(&client, &mut st, &buffer, 100)).unwrap();
    assert_eq!(out, PollOutcome::Changes(3));
    assert_eq!(buffer.copy().len(), 3);
    assert_eq!(st.read, 3);
    assert_eq!(
        pending(&db.locator).len(),
        3,
        "nothing pruned before the commit"
    );
    assert_eq!(
        block(poll_once(&client, &mut st, &buffer, 100)).unwrap(),
        PollOutcome::Idle
    );
    assert_eq!(pending(&db.locator).len(), 3, "still nothing committed");

    pipe.commit(&buffer, &mut [&mut st]);
    assert_eq!(st.confirmed.as_ref().unwrap().0, 3);
    assert_eq!(
        block(poll_once(&client, &mut st, &buffer, 100)).unwrap(),
        PollOutcome::Idle
    );
    assert_eq!(
        pending(&db.locator),
        vec![(3, "u".to_owned())],
        "only the confirmed change stays"
    );
    assert_eq!(st.pruned, 3);
}

#[test]
fn a_restored_database_asks_for_a_snapshot() {
    let dir = sqlite_dir();
    let client = client(dir.path());
    let (db, report) = source_db(
        &client,
        dir.path(),
        "a",
        ROWS_DDL,
        &CaptureLimits::default(),
    );
    let mut pipe = pipe(&report.tables);
    let mut st = state(&db, &report);
    let buffer = Buffer::new(usize::MAX);
    {
        let src = Connection::open(&db.locator).unwrap();
        src.execute_batch("INSERT INTO t (id) VALUES (1); INSERT INTO t (id) VALUES (2);")
            .unwrap();
    }
    sync(&client, &mut st, &buffer, &mut pipe, 100);
    let backup = dir.path().join("a.db.bak");
    std::fs::copy(&db.locator, &backup).unwrap();
    {
        let src = Connection::open(&db.locator).unwrap();
        src.execute_batch("INSERT INTO t (id) VALUES (3); DELETE FROM t WHERE id = 1;")
            .unwrap();
    }
    sync(&client, &mut st, &buffer, &mut pipe, 100);
    assert_eq!(st.confirmed.as_ref().unwrap().0, 4);
    std::fs::copy(&backup, &db.locator).unwrap();

    let read = st.read;
    let out = block(poll_once(&client, &mut st, &buffer, 100)).unwrap();
    assert_eq!(out, PollOutcome::NeedsSnapshot(SnapshotReason::Restored));
    assert_eq!(st.read, read);
    assert!(buffer.copy().is_empty());

    // Also when the restored copy has reached the same seq again with
    // other writes: the nonce differs.
    {
        let src = Connection::open(&db.locator).unwrap();
        src.execute_batch("INSERT INTO t (id) VALUES (8); INSERT INTO t (id) VALUES (9);")
            .unwrap();
    }
    let out = block(poll_once(&client, &mut st, &buffer, 100)).unwrap();
    assert_eq!(out, PollOutcome::NeedsSnapshot(SnapshotReason::Restored));
    assert!(buffer.copy().is_empty());
}

#[test]
fn an_overflowed_database_asks_for_a_snapshot() {
    let dir = sqlite_dir();
    let client = client(dir.path());
    let limits = CaptureLimits {
        max_rows: 100,
        ..CaptureLimits::default()
    };
    let (db, report) = source_db(&client, dir.path(), "a", ROWS_DDL, &limits);
    let mut st = state(&db, &report);
    let buffer = Buffer::new(usize::MAX);
    let src = Connection::open(&db.locator).unwrap();
    for id in 1..=300 {
        src.execute_batch(&format!("INSERT INTO t (id) VALUES ({id})"))
            .unwrap();
    }
    let out = block(poll_once(&client, &mut st, &buffer, 1000)).unwrap();
    assert_eq!(out, PollOutcome::NeedsSnapshot(SnapshotReason::Overflow));
    assert_eq!(st.read, 0);
    assert!(buffer.copy().is_empty());
}

#[test]
fn a_database_without_a_lake_position_needs_an_initial_snapshot() {
    let dir = sqlite_dir();
    let client = client(dir.path());
    let (db, report) = source_db(
        &client,
        dir.path(),
        "a",
        ROWS_DDL,
        &CaptureLimits::default(),
    );
    let mut st = state(&db, &report);
    st.confirmed = None;
    let buffer = Buffer::new(usize::MAX);
    let out = block(poll_once(&client, &mut st, &buffer, 100)).unwrap();
    assert_eq!(out, PollOutcome::NeedsSnapshot(SnapshotReason::Initial));
}

#[test]
fn a_big_row_is_rechecked_and_a_deleted_one_becomes_a_delete() {
    let dir = sqlite_dir();
    let client = client(dir.path());
    let limits = CaptureLimits {
        max_row_bytes: 1000,
        ..CaptureLimits::default()
    };
    let ddl = "CREATE TABLE big (id INTEGER PRIMARY KEY, tag TEXT UNIQUE, body TEXT)";
    let (db, report) = source_db(&client, dir.path(), "a", ddl, &limits);
    let table = report.tables[0].clone();
    let mut pipe = pipe(&report.tables);
    let mut st = state(&db, &report);
    let buffer = Buffer::new(usize::MAX);
    let src = Connection::open(&db.locator).unwrap();
    let body = |c: char| c.to_string().repeat(5000);
    src.execute_batch(&format!(
        "INSERT INTO big VALUES (1, 'one', '{}'); INSERT INTO big VALUES (2, 'two', 'small'); \
         INSERT INTO big VALUES (3, 'three', '{}'); INSERT INTO big VALUES (4, 'four', '{}');",
        body('a'),
        body('c'),
        body('d')
    ))
    .unwrap();
    // Logged by key only: the poll reads the rows back.
    assert_eq!(
        pending(&db.locator)
            .iter()
            .map(|(_, op)| op.as_str())
            .collect::<Vec<_>>(),
        ["c", "i", "c", "c"]
    );
    let newest: String = src
        .query_row(
            "SELECT nonce FROM _herdlake_changes WHERE seq = 4",
            [],
            |r| r.get(0),
        )
        .unwrap();
    let out = block(poll_once(&client, &mut st, &buffer, 100)).unwrap();
    assert_eq!(out, PollOutcome::Changes(4));
    let buffered = buffer.copy();
    let rechecks: Vec<&Decoded> = buffered.iter().filter(|c| c.op == Op::Recheck).collect();
    assert_eq!(rechecks.len(), 3);
    assert!(
        rechecks.iter().all(|c| c.seq == 4 && c.nonce == newest),
        "rechecks take the newest seq and its nonce"
    );
    assert!(rechecks.iter().all(|c| c.values.is_some()));
    pipe.commit(&buffer, &mut [&mut st]);
    assert_eq!(st.confirmed.as_ref().unwrap().0, 4);
    let lake = lake_rows(&pipe, "a", &table);
    assert_eq!(lake, source_rows(&db.locator, &table));
    assert_eq!(lake[&1][2], Value::Text(body('a').into_bytes()));

    // Row 1 grows and is deleted before the next poll: its last change is a
    // delete. Row 3 is removed silently by REPLACE through the tag index:
    // its last change is a recheck that finds nothing. Row 4 grows.
    src.execute_batch(&format!(
        "UPDATE big SET body = '{}' WHERE id = 1; DELETE FROM big WHERE id = 1; \
         INSERT OR REPLACE INTO big VALUES (5, 'three', 'small'); \
         UPDATE big SET body = '{}' WHERE id = 4;",
        body('b'),
        body('e')
    ))
    .unwrap();
    sync(&client, &mut st, &buffer, &mut pipe, 100);
    let lake = lake_rows(&pipe, "a", &table);
    assert_eq!(lake, source_rows(&db.locator, &table));
    assert!(!lake.contains_key(&1) && !lake.contains_key(&3));
    assert_eq!(lake[&4][2], Value::Text(body('e').into_bytes()));
}

#[test]
fn a_corrupt_change_row_is_an_error_for_that_database_only() {
    let dir = sqlite_dir();
    let client = client(dir.path());
    let limits = CaptureLimits::default();
    let (a, report) = source_db(&client, dir.path(), "a", ROWS_DDL, &limits);
    let (b, _) = source_db(&client, dir.path(), "b", ROWS_DDL, &limits);
    let mut sa = state(&a, &report);
    let mut sb = state(&b, &report);
    let buffer = Buffer::new(usize::MAX);
    for db in [&a, &b] {
        Connection::open(&db.locator)
            .unwrap()
            .execute_batch(
                "INSERT INTO t (id, x) VALUES (1, 'secret-value'); INSERT INTO t (id) VALUES (2);",
            )
            .unwrap();
    }
    Connection::open(&a.locator)
        .unwrap()
        .execute_batch(r#"UPDATE _herdlake_changes SET row = '["i:1"' WHERE seq = 2"#)
        .unwrap();

    let err = block(poll_once(&client, &mut sa, &buffer, 100)).unwrap_err();
    assert!(matches!(err, PollError::Data(_)), "got {err:?}");
    assert!(!err.to_string().contains("secret"), "{err}");
    assert_eq!(sa.read, 0, "the position does not move");
    assert!(buffer.copy().is_empty(), "nothing of a is buffered");
    // Again on the next poll, and nothing else changes.
    assert!(matches!(
        block(poll_once(&client, &mut sa, &buffer, 100)),
        Err(PollError::Data(_))
    ));

    assert_eq!(
        block(poll_once(&client, &mut sb, &buffer, 100)).unwrap(),
        PollOutcome::Changes(2)
    );
    assert_eq!(sb.read, 2);
    assert!(buffer.copy().iter().all(|c| c.key == key("b")));
}

#[test]
fn a_schema_change_stops_the_poll_until_it_is_handled() {
    let dir = sqlite_dir();
    let client = client(dir.path());
    let (db, report) = source_db(
        &client,
        dir.path(),
        "a",
        ROWS_DDL,
        &CaptureLimits::default(),
    );
    let mut st = state(&db, &report);
    let buffer = Buffer::new(usize::MAX);
    let src = Connection::open(&db.locator).unwrap();
    src.execute_batch("INSERT INTO t (id) VALUES (1)").unwrap();
    assert_eq!(
        block(poll_once(&client, &mut st, &buffer, 100)).unwrap(),
        PollOutcome::Changes(1)
    );
    src.execute_batch(
        "ALTER TABLE t ADD COLUMN extra TEXT DEFAULT 'z'; INSERT INTO t (id) VALUES (2);",
    )
    .unwrap();
    for _ in 0..2 {
        assert_eq!(
            block(poll_once(&client, &mut st, &buffer, 100)).unwrap(),
            PollOutcome::SchemaChanged
        );
        assert_eq!(st.read, 1, "the position does not move");
        assert_eq!(buffer.copy().len(), 1, "nothing new is buffered");
    }
}

#[test]
fn a_change_recorded_before_a_column_was_added_is_rechecked() {
    let dir = sqlite_dir();
    let client = client(dir.path());
    let limits = CaptureLimits::default();
    let (db, report) = source_db(&client, dir.path(), "a", ROWS_DDL, &limits);
    let mut st = state(&db, &report);
    let buffer = Buffer::new(usize::MAX);
    // The cache learns the installed schema version on a poll.
    assert_eq!(
        block(poll_once(&client, &mut st, &buffer, 100)).unwrap(),
        PollOutcome::Idle
    );
    let src = Connection::open(&db.locator).unwrap();
    src.execute_batch(
        "INSERT INTO t (id, i) VALUES (1, 10); INSERT INTO t (id, i) VALUES (2, 20); \
         DELETE FROM t WHERE id = 2;",
    )
    .unwrap();
    src.execute_batch("ALTER TABLE t ADD COLUMN extra TEXT DEFAULT 'z'")
        .unwrap();
    // What the schema handler does: reinstall, then tell the cache.
    let report = block(install(&client, &db, &limits)).unwrap();
    st.schema.set_installed(&report, None);
    src.execute_batch("INSERT INTO t (id, i, extra) VALUES (3, 30, 'new')")
        .unwrap();

    assert_eq!(
        block(poll_once(&client, &mut st, &buffer, 100)).unwrap(),
        PollOutcome::Changes(3)
    );
    let got = buffer.copy();
    let summary: Vec<(i64, Op, String, usize)> = got
        .iter()
        .map(|c| (c.seq, c.op, c.pk.clone(), c.cols.len()))
        .collect();
    assert_eq!(
        summary,
        vec![
            (3, Op::Delete, r#"["i:2"]"#.to_owned(), 6),
            (4, Op::Insert, r#"["i:3"]"#.to_owned(), 7),
            (4, Op::Recheck, r#"["i:1"]"#.to_owned(), 7),
        ]
    );
    assert_eq!(
        got[2].values.as_ref().unwrap()[6],
        Value::Text(b"z".to_vec())
    );
    assert_eq!(got[2].values.as_ref().unwrap()[2], Value::Int(10));
}

#[test]
fn a_removed_database_is_gone() {
    let dir = sqlite_dir();
    let client = client(dir.path());
    let (db, report) = source_db(
        &client,
        dir.path(),
        "a",
        ROWS_DDL,
        &CaptureLimits::default(),
    );
    let mut st = state(&db, &report);
    std::fs::remove_file(&db.locator).unwrap();
    let buffer = Buffer::new(usize::MAX);
    assert_eq!(
        block(poll_once(&client, &mut st, &buffer, 100)).unwrap(),
        PollOutcome::Gone
    );
}

fn decoded(seq: i64, pk: &str) -> Decoded {
    Decoded {
        key: key("a"),
        tenant: Arc::from("a"),
        table: Arc::from("t"),
        seq,
        nonce: format!("n{seq}"),
        op: Op::Delete,
        pk: pk.to_owned(),
        cols: Arc::from(Vec::new()),
        row: None,
        values: None,
        schema_ver: 1,
        ts_ms: 0,
    }
}

#[test]
fn the_buffer_keeps_equal_seqs_of_one_push_together() {
    let buffer = Buffer::new(usize::MAX);
    let k = key("a");
    buffer
        .push(
            &k,
            vec![
                decoded(1, "[\"i:1\"]"),
                decoded(2, "[\"i:2\"]"),
                decoded(2, "[\"i:3\"]"),
                decoded(2, "[\"i:4\"]"),
            ],
        )
        .unwrap();
    assert_eq!(buffer.copy().len(), 4, "rechecks share the newest seq");
    // A later push may not repeat a seq already accepted.
    buffer.push(&k, vec![decoded(2, "[\"i:5\"]")]).unwrap();
    assert_eq!(buffer.dropped(), 1);
    // A take never splits a seq: the committer would drop the rest.
    let first = buffer.take(2);
    assert_eq!(first.changes.len(), 4);
    assert_eq!(first.positions[&k].0, 2);
}
