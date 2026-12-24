//! Source schema changes: appended columns are added in place with their
//! default filled in, everything else is snapshotted again per table.

use std::collections::{BTreeMap, HashMap};
use std::path::Path;
use std::sync::Arc;

use duckdb::Connection as Lake;
use herdlake_core::config::LakeSection;
use herdlake_core::{CaptureLimits, LakeType, Value, decode_row};
use herdlake_ingest::{
    Buffer, Committer, DbKey, DbState, Detected, Folder, LakeRequests, Layouts, PollOutcome,
    SchemaAction, SchemaCache, SnapshotBlocked, SnapshotJob, SnapshotReason, SnapshotWriter,
    current_sql, handle_schema_change, handle_schema_change_from, poll_once, reconcile,
    run_snapshot, run_snapshot_pages, start_snapshot,
};
use herdlake_lake::{Catalog, Role, TableLayout, open_lake};
use herdlake_sources::{Client, DbRef, SqliteClient};
use herdlake_testkit::{TestDb, sqlite_dir};
use rusqlite::Connection;

const SOURCE: &str = "src";

fn block<F: std::future::Future>(f: F) -> F::Output {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(f)
}

/// Committer, folder and snapshot writer of one lake. The lake starts
/// empty: snapshots and commits create the lake tables they need.
struct Pipe {
    _db: TestDb,
    _dir: tempfile::TempDir,
    cfg: LakeSection,
    committer: Committer,
    folder: Folder,
    writer: SnapshotWriter,
    layouts: Layouts,
    requests: LakeRequests,
}

fn pipe() -> Pipe {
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
    let committer = Committer::open(open_lake(&cfg, Role::Commit).unwrap()).unwrap();
    let folder = Folder::new(open_lake(&cfg, Role::Commit).unwrap(), committer.active());
    let writer = SnapshotWriter::new(
        open_lake(&cfg, Role::Commit).unwrap(),
        CaptureLimits::default(),
    )
    .unwrap();
    let requests = committer.requests();
    Pipe {
        _db: db,
        _dir: dir,
        cfg,
        committer,
        folder,
        writer,
        layouts: HashMap::new(),
        requests,
    }
}

impl Pipe {
    /// Takes everything buffered, prepares the lake for it (queued lake
    /// requests, missing tables and columns), commits it and moves the
    /// confirmed positions.
    fn commit(&mut self, buffer: &Buffer, states: &mut [&mut DbState]) {
        let batch = buffer.take(usize::MAX);
        let schemas: HashMap<DbKey, Arc<SchemaCache>> = states
            .iter()
            .map(|s| (s.key.clone(), s.schema.clone()))
            .collect();
        self.committer
            .prepare(
                &batch,
                &|k: &DbKey| schemas.get(k).cloned(),
                &mut self.layouts,
            )
            .unwrap();
        let outcome = self.committer.commit(batch, &self.layouts).unwrap();
        for s in states.iter_mut() {
            if let Some(pos) = outcome.committed.get(&s.key) {
                s.confirmed = Some(pos.clone());
            }
        }
    }

    fn fold_and_finish(&self) -> Vec<DbKey> {
        self.folder.fold(&self.layouts).unwrap();
        let report = self.folder.finish_snapshots(&self.layouts).unwrap();
        assert!(
            report.failed.is_empty(),
            "failed swaps: {:?}",
            report.failed
        );
        report.swapped
    }

    fn reader(&self) -> Lake {
        open_lake(&self.cfg, Role::Commit).unwrap()
    }

    fn layout(&self, table: &str) -> TableLayout {
        Catalog::new(&self.reader())
            .layout(SOURCE, table)
            .unwrap()
            .expect("the table is in the lake")
    }

    fn count(&self, sql: &str) -> i64 {
        self.reader().query_row(sql, [], |r| r.get(0)).unwrap()
    }

    fn snapshots(&self) -> i64 {
        self.count("SELECT count(*) FROM lake._herdlake.snapshots")
    }

    fn start(
        &self,
        client: &Client,
        st: &mut DbState,
        buffer: &Buffer,
        reason: SnapshotReason,
        tables: Option<Vec<String>>,
    ) -> SnapshotJob {
        block(start_snapshot(
            client,
            st,
            reason,
            tables,
            &self.writer,
            buffer,
        ))
        .unwrap()
    }

    /// Starts and reads a snapshot, then syncs until it is swapped in.
    fn snapshot(
        &mut self,
        client: &Client,
        st: &mut DbState,
        buffer: &Buffer,
        reason: SnapshotReason,
        tables: Option<Vec<String>>,
    ) -> SnapshotJob {
        let job = self.start(client, st, buffer, reason, tables);
        block(run_snapshot(client, &job, &self.writer, 100)).unwrap();
        sync(client, st, buffer, self);
        job
    }
}

fn client(dir: &Path) -> Client {
    Client::Sqlite(SqliteClient::new(dir.to_path_buf(), "*".to_owned()))
}

fn create_db(dir: &Path, name: &str, ddl: &str) -> DbRef {
    let path = dir.join(format!("{name}.db"));
    Connection::open(&path).unwrap().execute_batch(ddl).unwrap();
    DbRef {
        name: name.to_owned(),
        locator: path.display().to_string(),
    }
}

fn key(name: &str) -> DbKey {
    (Arc::from(SOURCE), Arc::from(name))
}

fn new_state(db: &DbRef) -> DbState {
    DbState {
        key: key(&db.name),
        tenant: Arc::from(format!("tenant-{}", db.name).as_str()),
        db: db.clone(),
        read: 0,
        confirmed: None,
        pruned: 0,
        schema: Arc::new(SchemaCache::new()),
        more: false,
        pushed_bytes: 0,
    }
}

fn exec(db: &DbRef, sql: &str) {
    Connection::open(&db.locator)
        .unwrap()
        .execute_batch(sql)
        .unwrap();
}

/// Polls until idle (panics on anything else) and returns the changes read.
fn poll_all(client: &Client, st: &mut DbState, buffer: &Buffer) -> usize {
    let mut read = 0;
    loop {
        match block(poll_once(client, st, buffer, 1000)).unwrap() {
            PollOutcome::Changes(n) => read += n,
            PollOutcome::Idle => return read,
            other => panic!("unexpected poll outcome {other:?}"),
        }
    }
}

/// Polls, commits, folds and swaps until nothing is new.
fn sync(client: &Client, st: &mut DbState, buffer: &Buffer, pipe: &mut Pipe) {
    loop {
        let read = poll_all(client, st, buffer);
        pipe.commit(buffer, &mut [st]);
        let swapped = pipe.fold_and_finish();
        if read == 0 && swapped.is_empty() {
            return;
        }
    }
}

/// A database with its initial snapshot swapped in.
fn synced(client: &Client, db: &DbRef, buffer: &Buffer, pipe: &mut Pipe) -> DbState {
    let mut st = new_state(db);
    assert_eq!(
        block(poll_once(client, &mut st, buffer, 100)).unwrap(),
        PollOutcome::NeedsSnapshot(SnapshotReason::Initial)
    );
    pipe.snapshot(client, &mut st, buffer, SnapshotReason::Initial, None);
    // The first poll after the install takes the probe baseline.
    sync(client, &mut st, buffer, pipe);
    st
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

/// Rows by `id`, each a map from source column name to value.
type Rows = BTreeMap<i64, BTreeMap<String, Value>>;

fn source_rows(db: &DbRef, table: &str) -> Rows {
    let conn = Connection::open(&db.locator).unwrap();
    let mut st = conn.prepare(&format!("SELECT * FROM \"{table}\"")).unwrap();
    let names: Vec<String> = st.column_names().map(str::to_owned).collect();
    let mut out = BTreeMap::new();
    let mut rows = st.query([]).unwrap();
    while let Some(r) = rows.next().unwrap() {
        let mut row = BTreeMap::new();
        for (i, n) in names.iter().enumerate() {
            row.insert(n.clone(), sql_value(r.get_ref(i).unwrap()));
        }
        let Value::Int(id) = row["id"] else {
            panic!("id is an integer")
        };
        out.insert(id, row);
    }
    out
}

/// Lake rows of `db` as readers see them, values rebuilt from the typed
/// columns and `_hl_mismatch`. Keyed by the source column name.
fn lake_rows(pipe: &Pipe, db: &str, table: &str) -> Rows {
    let Some(layout) = Catalog::new(&pipe.reader()).layout(SOURCE, table).unwrap() else {
        return BTreeMap::new();
    };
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
            current_sql(&layout)
        ))
        .unwrap();
    let mut out = BTreeMap::new();
    let mut rows = st.query([db]).unwrap();
    while let Some(r) = rows.next().unwrap() {
        let pk: String = r.get(0).unwrap();
        let Value::Int(id) = decode_row(&pk).unwrap()[0] else {
            panic!("integer keys only")
        };
        let mismatch: Option<String> = r.get(cols.len() + 1).unwrap();
        let mismatch: HashMap<String, Option<String>> = mismatch
            .map(|m| serde_json::from_str(&m).unwrap())
            .unwrap_or_default();
        let mut row = BTreeMap::new();
        for (i, c) in layout.columns.iter().enumerate() {
            let v: duckdb::types::Value = r.get(i + 1).unwrap();
            let v = match v {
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
            };
            row.insert(c.source.clone(), v);
        }
        assert!(out.insert(id, row).is_none(), "one lake row per key");
    }
    out
}

/// The lake equals the source on every source column; lake columns the
/// source table lacks are NULL; source columns the lake lacks are NULL in
/// the source.
fn assert_matches(pipe: &Pipe, db: &DbRef, table: &str, what: &str) {
    let lake = lake_rows(pipe, &db.name, table);
    let source = source_rows(db, table);
    assert_eq!(
        lake.keys().collect::<Vec<_>>(),
        source.keys().collect::<Vec<_>>(),
        "{what}: keys of {table}"
    );
    for (id, src) in &source {
        let got = &lake[id];
        for (col, v) in src {
            let l = got.get(col).unwrap_or(&Value::Null);
            assert_eq!(l, v, "{what}: {table} row {id} column {col}");
        }
        for (col, v) in got {
            if !src.contains_key(col) {
                assert_eq!(*v, Value::Null, "{what}: {table} row {id} column {col}");
            }
        }
    }
}

fn column_type(pipe: &Pipe, table: &str, column: &str) -> Option<LakeType> {
    pipe.layout(table)
        .columns
        .iter()
        .find(|c| c.source == column)
        .map(|c| c.ty)
}

fn snapshot_tables(pipe: &Pipe, db: &str) -> Vec<String> {
    let lake = pipe.reader();
    let mut st = lake
        .prepare(
            "SELECT tables FROM lake._herdlake.snapshots WHERE source = ? AND db = ? ORDER BY gen",
        )
        .unwrap();
    st.query_map([SOURCE, db], |r| r.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

fn fill_t(db: &DbRef, from: i64, to: i64) {
    exec(
        db,
        &format!(
            "WITH RECURSIVE s(i) AS (SELECT {from} UNION ALL SELECT i + 1 FROM s WHERE i < {to}) \
             INSERT INTO t (id, name) SELECT i, 'name ' || i FROM s"
        ),
    );
}

#[test]
fn adding_a_column_does_not_resnapshot_and_fills_the_default() {
    let dir = sqlite_dir();
    let client = client(dir.path());
    let db = create_db(
        dir.path(),
        "a",
        "CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT)",
    );
    fill_t(&db, 1, 30);
    let mut pipe = pipe();
    let buffer = Buffer::new(usize::MAX);
    let mut st = synced(&client, &db, &buffer, &mut pipe);
    assert_matches(&pipe, &db, "t", "initial");

    // Committed, not folded: rows in a segment.
    exec(
        &db,
        "UPDATE t SET name = 'seg' WHERE id <= 5; INSERT INTO t (id, name) VALUES (31, 'seg'), (32, 'seg');",
    );
    poll_all(&client, &mut st, &buffer);
    pipe.commit(&buffer, &mut [&mut st]);
    // Read, not committed: rows in the buffer.
    exec(
        &db,
        "UPDATE t SET name = 'buf' WHERE id BETWEEN 6 AND 10; INSERT INTO t (id, name) VALUES (36, 'buf');",
    );
    poll_all(&client, &mut st, &buffer);
    assert!(!buffer.copy().is_empty());

    exec(
        &db,
        "ALTER TABLE t ADD COLUMN extra TEXT DEFAULT 'x'; ALTER TABLE t ADD COLUMN k INTEGER DEFAULT 7;",
    );
    // Written after the ALTER, captured by the old triggers.
    exec(
        &db,
        "INSERT INTO t (id, name, extra, k) VALUES (41, 'between', 'real', 1); \
         UPDATE t SET extra = 'set' WHERE id = 2; UPDATE t SET extra = 'seven', k = 70 WHERE id = 7; \
         UPDATE t SET k = 12 WHERE id = 12;",
    );
    let read_before = st.read;
    assert_eq!(
        block(poll_once(&client, &mut st, &buffer, 1000)).unwrap(),
        PollOutcome::SchemaChanged
    );
    let snapshots = pipe.snapshots();
    let action = block(handle_schema_change(
        &client,
        &mut st,
        &pipe.writer,
        &pipe.requests,
    ))
    .unwrap();
    assert_eq!(
        action,
        SchemaAction::ColumnsAdded(vec![(
            "t".to_owned(),
            vec!["extra".to_owned(), "k".to_owned()]
        )])
    );
    assert_eq!(st.read, read_before, "nothing was skipped");
    exec(
        &db,
        "INSERT INTO t (id, name, extra, k) VALUES (42, 'after', 'later', 2); UPDATE t SET extra = 'upd' WHERE id = 20;",
    );
    sync(&client, &mut st, &buffer, &mut pipe);

    assert_eq!(pipe.snapshots(), snapshots, "no snapshot was started");
    assert_eq!(column_type(&pipe, "t", "extra"), Some(LakeType::Varchar));
    assert_eq!(column_type(&pipe, "t", "k"), Some(LakeType::BigInt));
    let lake = lake_rows(&pipe, "a", "t");
    assert_eq!(lake[&1]["extra"], Value::Text(b"x".to_vec()), "segment row");
    assert_eq!(
        lake[&8]["extra"],
        Value::Text(b"x".to_vec()),
        "buffered row"
    );
    assert_eq!(lake[&25]["k"], Value::Int(7), "folded row");
    assert_eq!(lake[&41]["extra"], Value::Text(b"real".to_vec()));
    assert_eq!(lake[&2]["extra"], Value::Text(b"set".to_vec()));
    assert_eq!(lake[&7]["k"], Value::Int(70));
    assert_matches(&pipe, &db, "t", "after the column was added");

    // And later changes keep flowing.
    exec(
        &db,
        "UPDATE t SET k = k + 1 WHERE id % 3 = 0; DELETE FROM t WHERE id = 4;",
    );
    sync(&client, &mut st, &buffer, &mut pipe);
    assert_matches(&pipe, &db, "t", "after later changes");
    assert_eq!(pipe.snapshots(), snapshots);
    // The applied request settled its stored decision.
    assert_eq!(
        block(reconcile(&client, &mut st, &pipe.writer)).unwrap(),
        SchemaAction::None
    );
}

#[test]
fn a_snapshot_waiting_for_its_swap_gets_the_default() {
    let dir = sqlite_dir();
    let client = client(dir.path());
    let db = create_db(
        dir.path(),
        "a",
        "CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT)",
    );
    fill_t(&db, 1, 10);
    let mut pipe = pipe();
    let buffer = Buffer::new(usize::MAX);
    let mut st = new_state(&db);
    let job = pipe.start(&client, &mut st, &buffer, SnapshotReason::Initial, None);
    // Not polled yet: the pages are newer than the read position.
    exec(&db, "INSERT INTO t (id, name) VALUES (11, 'late')");
    block(run_snapshot(&client, &job, &pipe.writer, 100)).unwrap();
    assert!(st.read < job.start_seq + 1);
    exec(&db, "ALTER TABLE t ADD COLUMN extra TEXT DEFAULT 'x'");
    assert_eq!(
        block(poll_once(&client, &mut st, &buffer, 1000)).unwrap(),
        PollOutcome::SchemaChanged
    );
    let action = block(handle_schema_change(
        &client,
        &mut st,
        &pipe.writer,
        &pipe.requests,
    ))
    .unwrap();
    assert!(
        matches!(action, SchemaAction::ColumnsAdded(_)),
        "{action:?}"
    );
    sync(&client, &mut st, &buffer, &mut pipe);
    assert_matches(&pipe, &db, "t", "swapped after the column was added");
}

#[test]
fn an_added_column_found_by_the_periodic_check_resnapshots_the_table() {
    let dir = sqlite_dir();
    let client = client(dir.path());
    let db = create_db(
        dir.path(),
        "a",
        "CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT); CREATE TABLE u (id INTEGER PRIMARY KEY)",
    );
    fill_t(&db, 1, 10);
    let mut pipe = pipe();
    let buffer = Buffer::new(usize::MAX);
    let mut st = synced(&client, &db, &buffer, &mut pipe);
    exec(&db, "ALTER TABLE t ADD COLUMN extra TEXT DEFAULT 'x'");
    let action = block(handle_schema_change_from(
        &client,
        &mut st,
        &pipe.writer,
        &pipe.requests,
        Detected::Check,
    ))
    .unwrap();
    assert_eq!(action, SchemaAction::Resnapshot(vec!["t".to_owned()]));
    pipe.snapshot(
        &client,
        &mut st,
        &buffer,
        SnapshotReason::SchemaChanged,
        Some(vec!["t".to_owned()]),
    );
    assert_matches(&pipe, &db, "t", "after the resnapshot");
}

#[test]
fn dropping_a_column_resnapshots_only_that_table() {
    let dir = sqlite_dir();
    let client = client(dir.path());
    let db = create_db(
        dir.path(),
        "a",
        "CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT, gone TEXT); \
         CREATE TABLE u (id INTEGER PRIMARY KEY, v TEXT);",
    );
    exec(
        &db,
        "WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < 250) \
         INSERT INTO t SELECT i, 'n' || i, 'g' || i FROM s; \
         INSERT INTO u VALUES (1, 'one'), (2, 'two');",
    );
    let mut pipe = pipe();
    let buffer = Buffer::new(usize::MAX);
    let mut st = synced(&client, &db, &buffer, &mut pipe);
    assert_matches(&pipe, &db, "t", "initial");

    // Read before the change and still buffered when the snapshot starts.
    exec(&db, "UPDATE t SET name = 'old' WHERE id <= 3");
    poll_all(&client, &mut st, &buffer);
    // SQLite refuses to drop a column a trigger reads, so the capture
    // triggers of the table go first; writes until the reinstall are not
    // captured, and the snapshot covers them.
    exec(
        &db,
        "DROP TRIGGER _herdlake_ai_t; DROP TRIGGER _herdlake_au_t; DROP TRIGGER _herdlake_ad_t; \
         ALTER TABLE t DROP COLUMN gone; UPDATE t SET name = 'after' WHERE id BETWEEN 4 AND 6; \
         INSERT INTO u VALUES (3, 'three');",
    );
    assert_eq!(
        block(poll_once(&client, &mut st, &buffer, 1000)).unwrap(),
        PollOutcome::SchemaChanged
    );
    let action = block(handle_schema_change(
        &client,
        &mut st,
        &pipe.writer,
        &pipe.requests,
    ))
    .unwrap();
    assert_eq!(action, SchemaAction::Resnapshot(vec!["t".to_owned()]));

    let before = snapshot_tables(&pipe, "a").len();
    let job = pipe.start(
        &client,
        &mut st,
        &buffer,
        SnapshotReason::SchemaChanged,
        Some(vec!["t".to_owned()]),
    );
    assert_eq!(job.tables, vec!["t".to_owned()]);
    assert!(!job.full, "only the table is snapshotted");
    // Writes during the subset snapshot.
    let first = block(run_snapshot_pages(&client, &job, &pipe.writer, 100, 1)).unwrap();
    assert_eq!(first.pages, 1);
    exec(
        &db,
        "UPDATE t SET name = 'during' WHERE id IN (1, 150, 240); DELETE FROM t WHERE id IN (2, 200); \
         INSERT INTO t (id, name) VALUES (1000, 'new');",
    );
    block(run_snapshot(&client, &job, &pipe.writer, 100)).unwrap();
    // Changes read before the start are not committed yet: the swap waits.
    pipe.folder.fold(&pipe.layouts).unwrap();
    let report = pipe.folder.finish_snapshots(&pipe.layouts).unwrap();
    assert!(report.swapped.is_empty() && report.failed.is_empty());
    // Committed but not folded: it still waits.
    poll_all(&client, &mut st, &buffer);
    pipe.commit(&buffer, &mut [&mut st]);
    let report = pipe.folder.finish_snapshots(&pipe.layouts).unwrap();
    assert!(report.swapped.is_empty() && report.failed.is_empty());
    sync(&client, &mut st, &buffer, &mut pipe);

    let tables = snapshot_tables(&pipe, "a");
    assert_eq!(tables.len(), before + 1);
    assert_eq!(tables.last().unwrap(), r#"["t"]"#);
    assert_eq!(
        pipe.count(
            "SELECT count(*) FROM lake._herdlake.snapshots WHERE db = 'a' AND status <> 'finished'"
        ),
        0
    );
    assert_matches(&pipe, &db, "t", "t after the resnapshot");
    assert_matches(&pipe, &db, "u", "u untouched");
    exec(&db, "UPDATE t SET name = 'later' WHERE id < 10");
    sync(&client, &mut st, &buffer, &mut pipe);
    assert_matches(&pipe, &db, "t", "t after later changes");
}

#[test]
fn a_new_table_is_captured_and_snapshotted() {
    let dir = sqlite_dir();
    let client = client(dir.path());
    let db = create_db(
        dir.path(),
        "a",
        "CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT)",
    );
    fill_t(&db, 1, 20);
    let mut pipe = pipe();
    let buffer = Buffer::new(usize::MAX);
    let mut st = synced(&client, &db, &buffer, &mut pipe);

    exec(
        &db,
        "CREATE TABLE v (id INTEGER PRIMARY KEY, w TEXT, r REAL); \
         WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < 250) \
         INSERT INTO v SELECT i, 'w' || i, i / 4.0 FROM s;",
    );
    assert_eq!(
        block(poll_once(&client, &mut st, &buffer, 1000)).unwrap(),
        PollOutcome::SchemaChanged
    );
    let action = block(handle_schema_change(
        &client,
        &mut st,
        &pipe.writer,
        &pipe.requests,
    ))
    .unwrap();
    assert_eq!(action, SchemaAction::Resnapshot(vec!["v".to_owned()]));
    // Captured from now on.
    exec(
        &db,
        "UPDATE v SET w = 'early' WHERE id = 1; INSERT INTO v VALUES (300, 'x', NULL);",
    );
    let job = pipe.snapshot(
        &client,
        &mut st,
        &buffer,
        SnapshotReason::SchemaChanged,
        Some(vec!["v".to_owned()]),
    );
    assert!(!job.full);
    assert_matches(&pipe, &db, "v", "v after its snapshot");
    assert_eq!(column_type(&pipe, "v", "r"), Some(LakeType::Double));
    exec(
        &db,
        "UPDATE v SET w = 'later' WHERE id < 10; DELETE FROM v WHERE id > 240; UPDATE t SET name = 'x' WHERE id = 1;",
    );
    sync(&client, &mut st, &buffer, &mut pipe);
    assert_matches(&pipe, &db, "v", "v after changes");
    assert_matches(&pipe, &db, "t", "t");
}

#[test]
fn a_dropped_table_leaves_no_rows_of_that_database() {
    let dir = sqlite_dir();
    let client = client(dir.path());
    let ddl = "CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT); \
               CREATE TABLE u (id INTEGER PRIMARY KEY, v TEXT); \
               INSERT INTO t VALUES (1, 'a'), (2, 'b'); INSERT INTO u VALUES (1, 'x'), (2, 'y');";
    let a = create_db(dir.path(), "a", ddl);
    let b = create_db(dir.path(), "b", ddl);
    let c = create_db(dir.path(), "c", ddl);
    let mut pipe = pipe();
    let buffer = Buffer::new(usize::MAX);
    let mut sa = synced(&client, &a, &buffer, &mut pipe);
    let mut sb = synced(&client, &b, &buffer, &mut pipe);
    let mut sc = synced(&client, &c, &buffer, &mut pipe);
    assert_eq!(lake_rows(&pipe, "a", "u").len(), 2);

    // Changes of u still in the change table when it is dropped.
    exec(
        &a,
        "INSERT INTO u VALUES (3, 'z'); UPDATE u SET v = 'w' WHERE id = 1; \
         INSERT INTO u VALUES (4, hex(randomblob(500000))); \
         DROP TABLE u; UPDATE t SET name = 'c' WHERE id = 1;",
    );
    assert_eq!(
        block(poll_once(&client, &mut sa, &buffer, 1000)).unwrap(),
        PollOutcome::SchemaChanged
    );
    let action = block(handle_schema_change(
        &client,
        &mut sa,
        &pipe.writer,
        &pipe.requests,
    ))
    .unwrap();
    assert_eq!(action, SchemaAction::Resnapshot(vec!["u".to_owned()]));
    // The leftover changes of u are not an error.
    assert!(poll_all(&client, &mut sa, &buffer) > 0);
    pipe.snapshot(
        &client,
        &mut sa,
        &buffer,
        SnapshotReason::SchemaChanged,
        Some(vec!["u".to_owned()]),
    );
    assert!(lake_rows(&pipe, "a", "u").is_empty(), "no rows of a in u");
    assert_matches(&pipe, &a, "t", "a.t");
    assert_matches(&pipe, &b, "u", "b.u untouched");

    // A whole-database snapshot also clears tables the database no longer has.
    exec(&b, "DROP TABLE u");
    let job = pipe.snapshot(&client, &mut sb, &buffer, SnapshotReason::Initial, None);
    assert!(job.full);
    assert!(job.tables.contains(&"u".to_owned()), "{:?}", job.tables);
    assert!(lake_rows(&pipe, "b", "u").is_empty(), "no rows of b in u");
    assert_matches(&pipe, &b, "t", "b.t");
    assert_matches(&pipe, &c, "u", "c.u untouched");

    // A table created and dropped before any of it reached the lake.
    exec(&c, "CREATE TABLE w (id INTEGER PRIMARY KEY)");
    assert_eq!(
        block(poll_once(&client, &mut sc, &buffer, 1000)).unwrap(),
        PollOutcome::SchemaChanged
    );
    let action = block(handle_schema_change(
        &client,
        &mut sc,
        &pipe.writer,
        &pipe.requests,
    ))
    .unwrap();
    assert_eq!(action, SchemaAction::Resnapshot(vec!["w".to_owned()]));
    exec(&c, "INSERT INTO w VALUES (1), (2); DROP TABLE w;");
    assert_eq!(
        block(poll_once(&client, &mut sc, &buffer, 1000)).unwrap(),
        PollOutcome::SchemaChanged
    );
    let action = block(handle_schema_change(
        &client,
        &mut sc,
        &pipe.writer,
        &pipe.requests,
    ))
    .unwrap();
    assert_eq!(action, SchemaAction::Resnapshot(vec!["w".to_owned()]));
    let job = pipe.snapshot(
        &client,
        &mut sc,
        &buffer,
        SnapshotReason::SchemaChanged,
        Some(vec!["w".to_owned()]),
    );
    assert!(job.tables.is_empty(), "w never reached the lake");
    assert!(
        Catalog::new(&pipe.reader())
            .layout(SOURCE, "w")
            .unwrap()
            .is_none()
    );
    assert_matches(&pipe, &c, "t", "c.t");
}

#[test]
fn an_ambiguous_column_takes_its_type_from_the_first_values() {
    let dir = sqlite_dir();
    let client = client(dir.path());
    let ddl = "CREATE TABLE t (id INTEGER PRIMARY KEY, n NUMERIC); INSERT INTO t VALUES (1, 1), (2, 2), (3, NULL);";

    // Inferred from the snapshot page.
    let a = create_db(dir.path(), "a", ddl);
    let mut pipe_a = pipe();
    let buffer = Buffer::new(usize::MAX);
    let mut sa = synced(&client, &a, &buffer, &mut pipe_a);
    assert_eq!(column_type(&pipe_a, "t", "n"), Some(LakeType::BigInt));
    exec(&a, "INSERT INTO t VALUES (4, 2.5)");
    sync(&client, &mut sa, &buffer, &mut pipe_a);
    assert_matches(&pipe_a, &a, "t", "2.5 kept in _hl_mismatch");
    assert_eq!(
        pipe_a.count(&format!(
            "SELECT count(*) FROM ({}) WHERE _hl_pk = '[\"i:4\"]' AND n IS NULL AND _hl_mismatch IS NOT NULL",
            current_sql(&pipe_a.layout("t"))
        )),
        1
    );

    // An added column without default and without values waits for them.
    exec(&a, "ALTER TABLE t ADD COLUMN m NUMERIC");
    assert_eq!(
        block(poll_once(&client, &mut sa, &buffer, 1000)).unwrap(),
        PollOutcome::SchemaChanged
    );
    let action = block(handle_schema_change(
        &client,
        &mut sa,
        &pipe_a.writer,
        &pipe_a.requests,
    ))
    .unwrap();
    assert_eq!(
        action,
        SchemaAction::ColumnsAdded(vec![("t".to_owned(), vec!["m".to_owned()])])
    );
    sync(&client, &mut sa, &buffer, &mut pipe_a);
    assert_eq!(column_type(&pipe_a, "t", "m"), None, "no values yet");
    exec(
        &a,
        "INSERT INTO t VALUES (5, 5, 1); UPDATE t SET m = 2 WHERE id = 1;",
    );
    sync(&client, &mut sa, &buffer, &mut pipe_a);
    assert_eq!(column_type(&pipe_a, "t", "m"), Some(LakeType::BigInt));
    assert_matches(&pipe_a, &a, "t", "m from its first values");

    // A configured type wins from the start.
    let b = create_db(dir.path(), "b", ddl);
    let mut pipe_b = pipe();
    let mut sb = new_state(&b);
    sb.schema
        .set_column_types(BTreeMap::from([("t.n".to_owned(), LakeType::Double)]));
    pipe_b.snapshot(&client, &mut sb, &buffer, SnapshotReason::Initial, None);
    assert_eq!(column_type(&pipe_b, "t", "n"), Some(LakeType::Double));
    exec(&b, "INSERT INTO t VALUES (4, 2.5)");
    sync(&client, &mut sb, &buffer, &mut pipe_b);
    let n: Vec<Value> = lake_rows(&pipe_b, "b", "t")
        .values()
        .map(|r| r["n"].clone())
        .collect();
    assert_eq!(
        n,
        vec![
            Value::Real(1.0),
            Value::Real(2.0),
            Value::Null,
            Value::Real(2.5)
        ]
    );
    assert_eq!(
        pipe_b.count(&format!(
            "SELECT count(*) FROM ({}) WHERE _hl_mismatch IS NOT NULL",
            current_sql(&pipe_b.layout("t"))
        )),
        0
    );
}

/// Drops every lake connection and opens new ones, as after a crash. The
/// state of `db` is rebuilt from the lake: a fresh schema cache, read and
/// confirmed at the committed position.
fn crash(pipe: &mut Pipe, db: &DbRef) -> DbState {
    pipe.committer = Committer::open(open_lake(&pipe.cfg, Role::Commit).unwrap()).unwrap();
    pipe.folder = Folder::new(
        open_lake(&pipe.cfg, Role::Commit).unwrap(),
        pipe.committer.active(),
    );
    pipe.writer = SnapshotWriter::new(
        open_lake(&pipe.cfg, Role::Commit).unwrap(),
        CaptureLimits::default(),
    )
    .unwrap();
    pipe.requests = pipe.committer.requests();
    pipe.layouts = HashMap::new();
    let mut st = new_state(db);
    let pos = pipe.committer.positions()[&st.key].clone();
    st.read = pos.0;
    st.confirmed = Some(pos);
    st
}

/// Starts a snapshot of `tables` the way the runner must: a schema that
/// moved since it was cached is handled first (its tables join the
/// snapshot), and pending lake requests are committed first.
fn start_handled(
    pipe: &mut Pipe,
    client: &Client,
    st: &mut DbState,
    buffer: &Buffer,
    mut tables: Vec<String>,
) -> SnapshotJob {
    for _ in 0..5 {
        match block(start_snapshot(
            client,
            st,
            SnapshotReason::SchemaChanged,
            Some(tables.clone()),
            &pipe.writer,
            buffer,
        )) {
            Ok(job) => return job,
            Err(e) => match e.downcast_ref::<SnapshotBlocked>() {
                Some(SnapshotBlocked::SchemaMoved | SnapshotBlocked::SchemaChanged) => {
                    let action = block(handle_schema_change(
                        client,
                        st,
                        &pipe.writer,
                        &pipe.requests,
                    ))
                    .unwrap();
                    if let SchemaAction::Resnapshot(more) = action {
                        tables.extend(more);
                        tables.sort();
                        tables.dedup();
                    }
                }
                Some(SnapshotBlocked::RequestsPending) => pipe.commit(buffer, &mut [st]),
                None => panic!("start failed: {e:#}"),
            },
        }
    }
    panic!("the snapshot never started")
}

#[test]
fn a_migration_caught_halfway_is_classified_before_the_snapshot() {
    let dir = sqlite_dir();
    let client = client(dir.path());
    let db = create_db(
        dir.path(),
        "a",
        "CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT, gone TEXT); \
         CREATE TABLE u (id INTEGER PRIMARY KEY, v TEXT); \
         CREATE TABLE w (id INTEGER PRIMARY KEY); \
         INSERT INTO t VALUES (1, 'a', 'g'), (2, 'b', 'g'); INSERT INTO u VALUES (1, 'x'), (2, 'y'); \
         INSERT INTO w VALUES (1), (2);",
    );
    let mut pipe = pipe();
    let buffer = Buffer::new(usize::MAX);
    let mut st = synced(&client, &db, &buffer, &mut pipe);

    // The probe sees the first statement of the migration.
    exec(
        &db,
        "DROP TRIGGER _herdlake_ai_t; DROP TRIGGER _herdlake_au_t; DROP TRIGGER _herdlake_ad_t; \
         ALTER TABLE t DROP COLUMN gone;",
    );
    assert_eq!(
        block(poll_once(&client, &mut st, &buffer, 1000)).unwrap(),
        PollOutcome::SchemaChanged
    );
    let action = block(handle_schema_change(
        &client,
        &mut st,
        &pipe.writer,
        &pipe.requests,
    ))
    .unwrap();
    assert_eq!(action, SchemaAction::Resnapshot(vec!["t".to_owned()]));
    // The rest runs before the snapshot starts.
    exec(
        &db,
        "ALTER TABLE u ADD COLUMN extra TEXT DEFAULT 'd'; \
         CREATE TABLE v (id INTEGER PRIMARY KEY, q TEXT); INSERT INTO v VALUES (1, 'v1'), (2, 'v2'); \
         DROP TABLE w;",
    );
    let job = start_handled(&mut pipe, &client, &mut st, &buffer, vec!["t".to_owned()]);
    assert_eq!(job.tables, ["t", "v", "w"].map(str::to_owned).to_vec());
    block(run_snapshot(&client, &job, &pipe.writer, 100)).unwrap();
    sync(&client, &mut st, &buffer, &mut pipe);
    for t in ["t", "u", "v"] {
        assert_matches(&pipe, &db, t, t);
    }
    assert!(lake_rows(&pipe, "a", "w").is_empty(), "w was dropped");
}

#[test]
fn a_snapshot_waits_for_pending_lake_requests() {
    let dir = sqlite_dir();
    let client = client(dir.path());
    let db = create_db(
        dir.path(),
        "a",
        "CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT)",
    );
    fill_t(&db, 1, 5);
    let mut pipe = pipe();
    let buffer = Buffer::new(usize::MAX);
    let mut st = synced(&client, &db, &buffer, &mut pipe);
    // Written by the old triggers right after the ALTER: its seq is the
    // request's upto_seq, and so is the max_seq of a page read now.
    exec(
        &db,
        "ALTER TABLE t ADD COLUMN extra TEXT DEFAULT 'x'; UPDATE t SET extra = 'real' WHERE id = 1;",
    );
    assert_eq!(
        block(poll_once(&client, &mut st, &buffer, 1000)).unwrap(),
        PollOutcome::SchemaChanged
    );
    let action = block(handle_schema_change(
        &client,
        &mut st,
        &pipe.writer,
        &pipe.requests,
    ))
    .unwrap();
    assert!(matches!(action, SchemaAction::ColumnsAdded(_)));
    // A whole-database snapshot before the request is applied.
    let err = block(start_snapshot(
        &client,
        &mut st,
        SnapshotReason::Initial,
        None,
        &pipe.writer,
        &buffer,
    ))
    .expect_err("the request is not applied yet");
    assert!(
        matches!(
            err.downcast_ref::<SnapshotBlocked>(),
            Some(SnapshotBlocked::RequestsPending)
        ),
        "{err:#}"
    );
    pipe.commit(&buffer, &mut [&mut st]);
    pipe.snapshot(&client, &mut st, &buffer, SnapshotReason::Initial, None);
    assert_eq!(
        lake_rows(&pipe, "a", "t")[&1]["extra"],
        Value::Text(b"real".to_vec())
    );
    assert_matches(&pipe, &db, "t", "after the snapshot");
}

#[test]
fn reconcile_after_a_crash_finds_lost_decisions() {
    let dir = sqlite_dir();
    let client = client(dir.path());
    let db = create_db(
        dir.path(),
        "a",
        "CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT); \
         CREATE TABLE u (id INTEGER PRIMARY KEY, v TEXT, gone TEXT); \
         CREATE TABLE w (id INTEGER PRIMARY KEY); CREATE TABLE z (id INTEGER PRIMARY KEY); \
         INSERT INTO t VALUES (1, 'a'), (2, 'b'); INSERT INTO u VALUES (1, 'x', 'g'); \
         INSERT INTO w VALUES (1); INSERT INTO z VALUES (1);",
    );
    let mut pipe = pipe();
    let buffer = Buffer::new(usize::MAX);
    let mut st = synced(&client, &db, &buffer, &mut pipe);

    // Reinstalled and the request sent, but never applied.
    exec(&db, "ALTER TABLE t ADD COLUMN extra TEXT DEFAULT 'x'");
    assert_eq!(
        block(poll_once(&client, &mut st, &buffer, 1000)).unwrap(),
        PollOutcome::SchemaChanged
    );
    block(handle_schema_change(
        &client,
        &mut st,
        &pipe.writer,
        &pipe.requests,
    ))
    .unwrap();
    // Resnapshots decided, but no snapshot row written.
    exec(
        &db,
        "DROP TRIGGER _herdlake_ai_u; DROP TRIGGER _herdlake_au_u; DROP TRIGGER _herdlake_ad_u; \
         ALTER TABLE u DROP COLUMN gone; DROP TABLE w; \
         CREATE TABLE v (id INTEGER PRIMARY KEY, q TEXT); INSERT INTO v VALUES (1, 'v1'); \
         CREATE TABLE y (id INTEGER PRIMARY KEY); INSERT INTO y VALUES (1);",
    );
    assert_eq!(
        block(poll_once(&client, &mut st, &buffer, 1000)).unwrap(),
        PollOutcome::SchemaChanged
    );
    let action = block(handle_schema_change(
        &client,
        &mut st,
        &pipe.writer,
        &pipe.requests,
    ))
    .unwrap();
    assert_eq!(
        action,
        SchemaAction::Resnapshot(["u", "v", "w", "y"].map(str::to_owned).to_vec())
    );

    let buffer = Buffer::new(usize::MAX);
    let mut st = crash(&mut pipe, &db);
    // y has lake tables (as if another database had it), but no row of a.
    let report = block(herdlake_sources::read_schema(&client, &db)).unwrap();
    let y = report.tables.iter().find(|t| t.name == "y").unwrap();
    Catalog::new(pipe.committer.conn())
        .ensure_table(SOURCE, y, &|_: &str| LakeType::BigInt)
        .unwrap();
    let action = block(reconcile(&client, &mut st, &pipe.writer)).unwrap();
    assert_eq!(
        action,
        SchemaAction::Resnapshot(["t", "u", "v", "w", "y"].map(str::to_owned).to_vec())
    );
    let SchemaAction::Resnapshot(tables) = action else {
        unreachable!()
    };
    let job = start_handled(&mut pipe, &client, &mut st, &buffer, tables);
    block(run_snapshot(&client, &job, &pipe.writer, 100)).unwrap();
    sync(&client, &mut st, &buffer, &mut pipe);
    for t in ["t", "u", "v", "y", "z"] {
        assert_matches(&pipe, &db, t, t);
    }
    assert!(lake_rows(&pipe, "a", "w").is_empty());
    // Nothing is left to reconcile.
    assert_eq!(
        block(reconcile(&client, &mut st, &pipe.writer)).unwrap(),
        SchemaAction::None
    );
}

#[test]
fn a_snapshot_started_before_an_added_column_keeps_real_values() {
    let dir = sqlite_dir();
    let client = client(dir.path());
    let db = create_db(
        dir.path(),
        "a",
        "CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT)",
    );
    fill_t(&db, 1, 5);
    let mut pipe = pipe();
    let buffer = Buffer::new(usize::MAX);
    let mut st = synced(&client, &db, &buffer, &mut pipe);
    // Started under the old schema; no page written yet.
    let job = pipe.start(&client, &mut st, &buffer, SnapshotReason::Initial, None);
    exec(
        &db,
        "ALTER TABLE t ADD COLUMN extra TEXT DEFAULT 'x'; UPDATE t SET extra = 'real' WHERE id = 1;",
    );
    assert_eq!(
        block(poll_once(&client, &mut st, &buffer, 1000)).unwrap(),
        PollOutcome::SchemaChanged
    );
    let action = block(handle_schema_change(
        &client,
        &mut st,
        &pipe.writer,
        &pipe.requests,
    ))
    .unwrap();
    assert!(matches!(action, SchemaAction::ColumnsAdded(_)));
    let mut job = job;
    for _ in 0..5 {
        match block(run_snapshot(&client, &job, &pipe.writer, 100)) {
            Ok(()) => break,
            Err(e)
                if matches!(
                    e.downcast_ref::<SnapshotBlocked>(),
                    Some(SnapshotBlocked::RequestsPending)
                ) =>
            {
                pipe.commit(&buffer, &mut [&mut st]);
            }
            // Pages under another schema than the start's: start again.
            Err(e) if format!("{e:#}").contains("schema changed") => {
                job = pipe.start(&client, &mut st, &buffer, SnapshotReason::Initial, None);
            }
            Err(e) => panic!("{e:#}"),
        }
    }
    sync(&client, &mut st, &buffer, &mut pipe);
    assert_eq!(
        lake_rows(&pipe, "a", "t")[&1]["extra"],
        Value::Text(b"real".to_vec())
    );
    assert_matches(&pipe, &db, "t", "after the snapshot");
}

/// Captured tables t (to be rebuilt) and u (untouched), synced.
const REBUILD_DDL: &str = "CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER); \
     CREATE TABLE u (id INTEGER PRIMARY KEY, v TEXT); \
     INSERT INTO t VALUES (1, 10), (2, 20); INSERT INTO u VALUES (1, 'x');";

/// Changes the type of t.n by rebuilding the table (which drops its
/// triggers), then writes to it before capture is reinstalled.
const REBUILD_T: &str = "CREATE TABLE t2 (id INTEGER PRIMARY KEY, n TEXT); \
     INSERT INTO t2 SELECT id, n FROM t; DROP TABLE t; ALTER TABLE t2 RENAME TO t; \
     UPDATE t SET n = 'changed' WHERE id = 1; INSERT INTO t VALUES (3, 'new'); DELETE FROM t WHERE id = 2;";

/// The same table rebuilt with the same shape: the fingerprint stays, the
/// triggers are gone.
const SAME_SHAPE_T: &str = "CREATE TABLE t2 (id INTEGER PRIMARY KEY, n INTEGER); \
     INSERT INTO t2 SELECT id, n FROM t; DROP TABLE t; ALTER TABLE t2 RENAME TO t; \
     UPDATE t SET n = 11 WHERE id = 1; INSERT INTO t VALUES (3, 30); DELETE FROM t WHERE id = 2;";

fn resnapshot_and_check(
    pipe: &mut Pipe,
    client: &Client,
    st: &mut DbState,
    buffer: &Buffer,
    db: &DbRef,
    tables: Vec<String>,
) {
    let job = start_handled(pipe, client, st, buffer, tables);
    block(run_snapshot(client, &job, &pipe.writer, 100)).unwrap();
    sync(client, st, buffer, pipe);
    assert_matches(pipe, db, "t", "t");
    assert_matches(pipe, db, "u", "u");
    assert_eq!(
        block(reconcile(client, st, &pipe.writer)).unwrap(),
        SchemaAction::None,
        "nothing left to reconcile"
    );
}

#[test]
fn a_crash_after_the_intent_was_stored_resnapshots_the_database() {
    let dir = sqlite_dir();
    let client = client(dir.path());
    let db = create_db(dir.path(), "a", REBUILD_DDL);
    let mut pipe = pipe();
    let buffer = Buffer::new(usize::MAX);
    let mut st = synced(&client, &db, &buffer, &mut pipe);
    exec(&db, SAME_SHAPE_T);
    assert_eq!(
        block(poll_once(&client, &mut st, &buffer, 1000)).unwrap(),
        PollOutcome::SchemaChanged
    );
    // The reinstall fails (the database is locked), as if the process died
    // right after storing its intent.
    let lock = Connection::open(&db.locator).unwrap();
    lock.execute_batch("BEGIN EXCLUSIVE").unwrap();
    block(handle_schema_change(
        &client,
        &mut st,
        &pipe.writer,
        &pipe.requests,
    ))
    .expect_err("the database is locked");
    lock.execute_batch("ROLLBACK").unwrap();
    drop(lock);

    let buffer = Buffer::new(usize::MAX);
    let mut st = crash(&mut pipe, &db);
    let action = block(reconcile(&client, &mut st, &pipe.writer)).unwrap();
    assert_eq!(
        action,
        SchemaAction::Resnapshot(vec!["t".to_owned(), "u".to_owned()])
    );
    let SchemaAction::Resnapshot(tables) = action else {
        unreachable!()
    };
    resnapshot_and_check(&mut pipe, &client, &mut st, &buffer, &db, tables);
}

#[test]
fn a_rebuilt_table_decision_survives_a_crash() {
    let dir = sqlite_dir();
    let client = client(dir.path());
    let db = create_db(dir.path(), "a", REBUILD_DDL);
    let mut pipe = pipe();
    let buffer = Buffer::new(usize::MAX);
    let mut st = synced(&client, &db, &buffer, &mut pipe);
    exec(&db, REBUILD_T);
    assert_eq!(
        block(poll_once(&client, &mut st, &buffer, 1000)).unwrap(),
        PollOutcome::SchemaChanged
    );
    let action = block(handle_schema_change(
        &client,
        &mut st,
        &pipe.writer,
        &pipe.requests,
    ))
    .unwrap();
    assert_eq!(action, SchemaAction::Resnapshot(vec!["t".to_owned()]));
    // Reinstalled, no snapshot row yet: the process dies.
    let buffer = Buffer::new(usize::MAX);
    let mut st = crash(&mut pipe, &db);
    let action = block(reconcile(&client, &mut st, &pipe.writer)).unwrap();
    assert_eq!(action, SchemaAction::Resnapshot(vec!["t".to_owned()]));
    resnapshot_and_check(
        &mut pipe,
        &client,
        &mut st,
        &buffer,
        &db,
        vec!["t".to_owned()],
    );
}

#[test]
fn a_table_rebuilt_while_stopped_is_resnapshotted() {
    let dir = sqlite_dir();
    let client = client(dir.path());
    let db = create_db(dir.path(), "a", REBUILD_DDL);
    let mut pipe = pipe();
    let buffer = Buffer::new(usize::MAX);
    synced(&client, &db, &buffer, &mut pipe);
    let mut st = crash(&mut pipe, &db);
    exec(&db, SAME_SHAPE_T);
    let action = block(reconcile(&client, &mut st, &pipe.writer)).unwrap();
    assert_eq!(action, SchemaAction::Resnapshot(vec!["t".to_owned()]));
    resnapshot_and_check(
        &mut pipe,
        &client,
        &mut st,
        &buffer,
        &db,
        vec!["t".to_owned()],
    );
}

#[test]
fn a_same_shape_rebuild_is_resnapshotted() {
    let dir = sqlite_dir();
    let client = client(dir.path());
    let db = create_db(dir.path(), "a", REBUILD_DDL);
    let mut pipe = pipe();
    let buffer = Buffer::new(usize::MAX);
    let mut st = synced(&client, &db, &buffer, &mut pipe);
    exec(&db, SAME_SHAPE_T);
    // A snapshot of another table must not reinstall over the lost triggers.
    let err = block(start_snapshot(
        &client,
        &mut st,
        SnapshotReason::SchemaChanged,
        Some(vec!["u".to_owned()]),
        &pipe.writer,
        &buffer,
    ))
    .expect_err("t lost its triggers");
    assert!(
        matches!(
            err.downcast_ref::<SnapshotBlocked>(),
            Some(SnapshotBlocked::SchemaMoved)
        ),
        "{err:#}"
    );
    assert_eq!(
        block(poll_once(&client, &mut st, &buffer, 1000)).unwrap(),
        PollOutcome::SchemaChanged
    );
    let action = block(handle_schema_change(
        &client,
        &mut st,
        &pipe.writer,
        &pipe.requests,
    ))
    .unwrap();
    assert_eq!(action, SchemaAction::Resnapshot(vec!["t".to_owned()]));
    resnapshot_and_check(
        &mut pipe,
        &client,
        &mut st,
        &buffer,
        &db,
        vec!["t".to_owned()],
    );
}
