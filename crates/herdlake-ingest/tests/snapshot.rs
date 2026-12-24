use std::collections::{BTreeMap, HashMap};
use std::path::Path;
use std::sync::Arc;

use duckdb::Connection as Lake;
use herdlake_core::config::LakeSection;
use herdlake_core::{CaptureLimits, LakeType, Table, Value, declared_type, decode_row};
use herdlake_ingest::{
    Buffer, Committer, DbKey, DbState, Folder, Layouts, PollOutcome, SchemaCache, SnapshotJob,
    SnapshotReason, SnapshotWriter, WriterFenced, WriterStop, current_sql, poll_once, run_snapshot,
    run_snapshot_pages, start_snapshot,
};
use herdlake_lake::{Catalog, Role, open_lake};
use herdlake_sources::{Client, DbRef, SqliteClient, install, read_schema};
use herdlake_testkit::{TestDb, sqlite_dir};
use rusqlite::Connection;

const SOURCE: &str = "src";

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

/// Committer, folder, snapshot writer and layouts of one lake.
struct Pipe {
    lake: TestLake,
    committer: Committer,
    folder: Folder,
    writer: SnapshotWriter,
    layouts: Layouts,
    limits: CaptureLimits,
}

fn lake_type(decl: &str) -> LakeType {
    declared_type(decl).unwrap_or(LakeType::Blob)
}

fn pipe(tables: &[Table], limits: &CaptureLimits) -> Pipe {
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
    let writer =
        SnapshotWriter::new(open_lake(&lake.cfg, Role::Commit).unwrap(), limits.clone()).unwrap();
    Pipe {
        lake,
        committer,
        folder,
        writer,
        layouts,
        limits: limits.clone(),
    }
}

impl Pipe {
    /// Commits everything buffered and moves the confirmed positions.
    fn commit(&mut self, buffer: &Buffer, states: &mut [&mut DbState]) {
        let batch = buffer.take(usize::MAX);
        let outcome = self.committer.commit(batch, &self.layouts).unwrap();
        for s in states.iter_mut() {
            if let Some(pos) = outcome.committed.get(&s.key) {
                s.confirmed = Some(pos.clone());
            }
        }
    }

    /// Folds, then swaps in finished snapshots.
    fn fold_and_finish(&self) -> Vec<DbKey> {
        self.folder.fold(&self.layouts).unwrap();
        self.finish()
    }

    /// Swaps in finished snapshots; every swap must succeed.
    fn finish(&self) -> Vec<DbKey> {
        let report = self.folder.finish_snapshots(&self.layouts).unwrap();
        assert!(
            report.failed.is_empty(),
            "failed swaps: {:?}",
            report.failed
        );
        report.swapped
    }

    fn reader(&self) -> Lake {
        open_lake(&self.lake.cfg, Role::Commit).unwrap()
    }

    /// Drops every connection and opens new ones from what the lake holds.
    fn restart(&mut self) {
        let conn = open_lake(&self.lake.cfg, Role::Commit).unwrap();
        self.committer = Committer::open(conn).unwrap();
        self.folder = Folder::new(
            open_lake(&self.lake.cfg, Role::Commit).unwrap(),
            self.committer.active(),
        );
        self.writer = SnapshotWriter::new(
            open_lake(&self.lake.cfg, Role::Commit).unwrap(),
            self.limits.clone(),
        )
        .unwrap();
    }

    fn layout(&self, table: &str) -> &herdlake_lake::TableLayout {
        &self.layouts[&(SOURCE.to_owned(), table.to_owned())]
    }

    fn count(&self, sql: &str) -> i64 {
        self.reader().query_row(sql, [], |r| r.get(0)).unwrap()
    }

    /// Starts a whole-database snapshot. The committer is not told: it
    /// must notice the moved position by itself.
    fn start(
        &mut self,
        client: &Client,
        st: &mut DbState,
        buffer: &Buffer,
        reason: SnapshotReason,
    ) -> SnapshotJob {
        block(start_snapshot(
            client,
            st,
            reason,
            None,
            &self.writer,
            buffer,
        ))
        .unwrap()
    }
}

fn client(dir: &Path) -> Client {
    Client::Sqlite(SqliteClient::new(dir.to_path_buf(), "*".to_owned()))
}

/// Creates `name.db` with `ddl` (capture not installed).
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

/// A database the lake knows nothing about yet.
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

/// A database whose capture was installed before any row was written.
fn installed_state(client: &Client, db: &DbRef, limits: &CaptureLimits) -> DbState {
    let report = block(install(client, db, limits)).unwrap();
    let mut st = new_state(db);
    st.schema.set_installed(&report, None);
    st.confirmed = Some((0, String::new()));
    st
}

/// Polls until idle, commits, folds and swaps in finished snapshots;
/// repeats until nothing is new.
fn sync(client: &Client, st: &mut DbState, buffer: &Buffer, pipe: &mut Pipe) {
    loop {
        let mut read = 0;
        loop {
            match block(poll_once(client, st, buffer, 1000)).unwrap() {
                PollOutcome::Changes(n) => read += n,
                PollOutcome::Idle => break,
                other => panic!("unexpected poll outcome {other:?}"),
            }
        }
        pipe.commit(buffer, &mut [st]);
        pipe.fold_and_finish();
        if read == 0 {
            return;
        }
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

type Rows = BTreeMap<String, Vec<Value>>;

/// Source rows by key (debug text of the key values): every column.
fn source_rows(path: &str, table: &Table) -> Rows {
    let conn = Connection::open(path).unwrap();
    let q = |n: &String| format!("\"{n}\"");
    let keys: Vec<String> = table.pk.iter().map(q).collect();
    let cols: Vec<String> = table.columns.iter().map(|c| q(&c.name)).collect();
    let mut st = conn
        .prepare(&format!(
            "SELECT {}, {} FROM \"{}\"",
            keys.join(", "),
            cols.join(", "),
            table.name
        ))
        .unwrap();
    let mut out = BTreeMap::new();
    let mut rows = st.query([]).unwrap();
    while let Some(r) = rows.next().unwrap() {
        let key: Vec<Value> = (0..keys.len())
            .map(|i| sql_value(r.get_ref(i).unwrap()))
            .collect();
        let values = (keys.len()..keys.len() + cols.len())
            .map(|i| sql_value(r.get_ref(i).unwrap()))
            .collect();
        assert!(out.insert(format!("{key:?}"), values).is_none());
    }
    out
}

/// Lake rows of `db` as readers see them, rebuilt as source values.
fn lake_rows(pipe: &Pipe, db: &str, table: &Table) -> Rows {
    let layout = pipe.layout(&table.name);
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
        let key = decode_row(&pk).unwrap();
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
        assert!(
            out.insert(format!("{key:?}"), values).is_none(),
            "one lake row per key"
        );
    }
    out
}

fn assert_matches(pipe: &Pipe, db: &DbRef, table: &Table, what: &str) {
    let lake = lake_rows(pipe, &db.name, table);
    let source = source_rows(&db.locator, table);
    if lake != source {
        let missing: Vec<&String> = source.keys().filter(|k| !lake.contains_key(*k)).collect();
        let extra: Vec<&String> = lake.keys().filter(|k| !source.contains_key(*k)).collect();
        let differ: Vec<&String> = source
            .iter()
            .filter(|(k, v)| lake.get(*k).is_some_and(|l| l != *v))
            .map(|(k, _)| k)
            .collect();
        panic!(
            "{what}: lake differs from the source ({} vs {} rows); missing {:?}, extra {:?}, differ {:?}",
            lake.len(),
            source.len(),
            &missing[..missing.len().min(10)],
            &extra[..extra.len().min(10)],
            &differ[..differ.len().min(10)],
        );
    }
}

/// The reset markers of `db` in the change log of `table`: their seqs.
fn reset_markers(pipe: &Pipe, db: &str, table: &str) -> Vec<i64> {
    let lake = pipe.reader();
    let mut st = lake
        .prepare(&format!(
            "SELECT _hl_seq FROM {} WHERE _hl_db = ? AND op = 'reset' AND pk = '' AND \"row\" IS NULL ORDER BY _hl_seq",
            pipe.layout(table).log
        ))
        .unwrap();
    st.query_map([db], |r| r.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

fn snapshot_status(pipe: &Pipe, db: &str) -> Vec<String> {
    let lake = pipe.reader();
    let mut st = lake
        .prepare(
            "SELECT status FROM lake._herdlake.snapshots WHERE source = ? AND db = ? ORDER BY gen",
        )
        .unwrap();
    st.query_map([SOURCE, db], |r| r.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

/// The lake's position of `db`; the nonce is `None` until a commit stores
/// one.
fn offset(pipe: &Pipe, db: &str) -> (i64, Option<String>) {
    let o = herdlake_ingest::lake_offset(&pipe.reader(), SOURCE, db)
        .unwrap()
        .unwrap();
    (o.seq, (!o.nonce.is_empty()).then_some(o.nonce))
}

const T_DDL: &str = "CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT, n INTEGER, r REAL, b BLOB)";

fn fill(path: &str, from: i64, to: i64) {
    let conn = Connection::open(path).unwrap();
    conn.execute_batch(&format!(
        "WITH RECURSIVE s(i) AS (SELECT {from} UNION ALL SELECT i + 1 FROM s WHERE i < {to}) \
         INSERT INTO t SELECT i, 'name ' || i, i * 3, i / 7.0, \
           CASE WHEN i % 5 = 0 THEN NULL ELSE randomblob(4) END FROM s"
    ))
    .unwrap();
}

#[test]
fn initial_snapshot_then_changes_match_the_source() {
    let dir = sqlite_dir();
    let client = client(dir.path());
    let db = create_db(dir.path(), "a", T_DDL);
    fill(&db.locator, 1, 333);
    // A value that does not fit its column goes to _hl_mismatch.
    Connection::open(&db.locator)
        .unwrap()
        .execute_batch("UPDATE t SET n = 'not a number' WHERE id = 7")
        .unwrap();
    let report = block(read_schema(&client, &db)).unwrap();
    let table = report.tables[0].clone();
    let mut pipe = pipe(&report.tables, &CaptureLimits::default());
    let mut st = new_state(&db);
    let buffer = Buffer::new(usize::MAX);

    assert_eq!(
        block(poll_once(&client, &mut st, &buffer, 100)).unwrap(),
        PollOutcome::NeedsSnapshot(SnapshotReason::Initial)
    );
    let job = pipe.start(&client, &mut st, &buffer, SnapshotReason::Initial);
    assert_eq!(job.tables, vec!["t".to_owned()]);
    assert_eq!(st.confirmed, Some((job.start_seq, String::new())));
    assert_eq!(offset(&pipe, "a"), (job.start_seq, None));
    assert_eq!(snapshot_status(&pipe, "a"), vec!["running".to_owned()]);

    let run = block(run_snapshot_pages(
        &client,
        &job,
        &pipe.writer,
        50,
        usize::MAX,
    ))
    .unwrap();
    assert!(run.done);
    assert_eq!(run.pages, 7, "333 rows in pages of 50");
    assert_eq!(snapshot_status(&pipe, "a"), vec!["done".to_owned()]);
    assert!(
        lake_rows(&pipe, "a", &table).is_empty(),
        "nothing is visible before the swap"
    );

    assert_eq!(pipe.fold_and_finish(), vec![key("a")]);
    assert_matches(&pipe, &db, &table, "after the swap");
    assert_eq!(reset_markers(&pipe, "a", "t"), vec![job.start_seq]);
    assert_eq!(snapshot_status(&pipe, "a"), vec!["finished".to_owned()]);
    assert_eq!(
        pipe.count(&format!("SELECT count(*) FROM {}", pipe.layout("t").snap)),
        0,
        "the stage is emptied"
    );
    assert!(
        pipe.fold_and_finish().is_empty(),
        "a finished snapshot is not swapped again"
    );

    // Changes after the snapshot flow as usual.
    Connection::open(&db.locator)
        .unwrap()
        .execute_batch(
            "UPDATE t SET name = 'changed' WHERE id < 20; DELETE FROM t WHERE id > 300; \
             INSERT INTO t (id, name) VALUES (1000, 'new'); UPDATE t SET id = 2000 WHERE id = 100;",
        )
        .unwrap();
    sync(&client, &mut st, &buffer, &mut pipe);
    assert_matches(&pipe, &db, &table, "after changes");
}

#[test]
fn writes_during_the_snapshot_are_neither_lost_nor_resurrected() {
    let dir = sqlite_dir();
    let client = client(dir.path());
    let db = create_db(dir.path(), "a", T_DDL);
    fill(&db.locator, 1, 5000);
    let report = block(read_schema(&client, &db)).unwrap();
    let table = report.tables[0].clone();
    let mut pipe = pipe(&report.tables, &CaptureLimits::default());
    let mut st = new_state(&db);
    let buffer = Buffer::new(usize::MAX);
    let job = pipe.start(&client, &mut st, &buffer, SnapshotReason::Initial);
    let src = Connection::open(&db.locator).unwrap();

    let mut round: i64 = 0;
    loop {
        let run = block(run_snapshot_pages(&client, &job, &pipe.writer, 100, 1)).unwrap();
        assert_eq!(run.pages, 1);
        // Rows up to about `paged` were read, the rest not yet.
        let paged = (round + 1) * 100;
        let ahead = 4900 - round * 7;
        src.execute_batch(&format!(
            "DELETE FROM t WHERE id = {a};
             DELETE FROM t WHERE id = {b};
             UPDATE t SET name = 'upd ' || id, n = n + 1 WHERE id IN ({c}, {d});
             INSERT OR REPLACE INTO t (id, name) VALUES ({e}, 'new ahead'), ({f}, 'new behind');
             UPDATE OR REPLACE t SET id = {g} WHERE id = {h};
             UPDATE OR IGNORE t SET id = {a} WHERE id = {i};",
            a = paged - 50,
            b = ahead,
            c = paged - 30,
            d = ahead - 1,
            e = 9000 + round,
            f = -round,
            g = 20000 + round,
            h = paged - 10,
            i = ahead - 2,
        ))
        .unwrap();
        if round % 3 == 1 {
            sync(&client, &mut st, &buffer, &mut pipe);
            assert!(
                snapshot_status(&pipe, "a") != vec!["finished".to_owned()] || run.done,
                "not swapped before the end"
            );
        }
        round += 1;
        if run.done {
            break;
        }
    }
    assert!(round > 40, "the snapshot took {round} pages");
    sync(&client, &mut st, &buffer, &mut pipe);
    assert_eq!(snapshot_status(&pipe, "a"), vec!["finished".to_owned()]);
    assert_matches(&pipe, &db, &table, "after finish and fold");
    src.execute_batch("DELETE FROM t WHERE id % 11 = 0; UPDATE t SET r = 0.5 WHERE id % 13 = 0;")
        .unwrap();
    sync(&client, &mut st, &buffer, &mut pipe);
    assert_matches(&pipe, &db, &table, "after more changes");
}

#[test]
fn queries_see_the_old_version_until_the_swap() {
    let dir = sqlite_dir();
    let client = client(dir.path());
    let limits = CaptureLimits {
        max_rows: 100,
        ..CaptureLimits::default()
    };
    let db = create_db(dir.path(), "a", T_DDL);
    let mut st = installed_state(&client, &db, &limits);
    let report = block(read_schema(&client, &db)).unwrap();
    let table = report.tables[0].clone();
    let mut pipe = pipe(&report.tables, &limits);
    let buffer = Buffer::new(usize::MAX);
    fill(&db.locator, 1, 200);
    sync(&client, &mut st, &buffer, &mut pipe);
    assert_matches(&pipe, &db, &table, "before");
    let old = lake_rows(&pipe, "a", &table);
    assert_eq!(old.len(), 200);

    // Half the rows go, and enough writes follow to overflow the capture.
    Connection::open(&db.locator)
        .unwrap()
        .execute_batch(
            "DELETE FROM t WHERE id % 2 = 0; UPDATE t SET n = n + 1; UPDATE t SET n = n + 1; \
             UPDATE t SET n = n + 1; UPDATE t SET n = n + 1;",
        )
        .unwrap();
    assert_eq!(
        block(poll_once(&client, &mut st, &buffer, 1000)).unwrap(),
        PollOutcome::NeedsSnapshot(SnapshotReason::Overflow)
    );
    let job = pipe.start(&client, &mut st, &buffer, SnapshotReason::Overflow);
    assert_eq!(st.pruned, 0, "pruning restarts from the new position");
    assert_eq!(st.read, job.start_seq);
    assert_eq!(
        block(poll_once(&client, &mut st, &buffer, 1000)).unwrap(),
        PollOutcome::Idle,
        "capture runs again"
    );
    block(run_snapshot(&client, &job, &pipe.writer, 30)).unwrap();
    pipe.folder.fold(&pipe.layouts).unwrap();
    assert_eq!(
        lake_rows(&pipe, "a", &table),
        old,
        "the old version until the swap"
    );
    assert_eq!(pipe.fold_and_finish(), vec![key("a")]);
    assert_eq!(lake_rows(&pipe, "a", &table).len(), 100);
    assert_matches(&pipe, &db, &table, "after the swap");
}

#[test]
fn a_snapshot_resumes_from_its_last_page_after_a_restart() {
    let dir = sqlite_dir();
    let client = client(dir.path());
    let db = create_db(
        dir.path(),
        "a",
        &format!("{T_DDL}; CREATE TABLE u (k TEXT PRIMARY KEY, v INTEGER) WITHOUT ROWID;"),
    );
    fill(&db.locator, 1, 950);
    Connection::open(&db.locator)
        .unwrap()
        .execute_batch(
            "WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < 120) \
             INSERT INTO u SELECT 'key ' || printf('%04d', i), i FROM s",
        )
        .unwrap();
    let report = block(read_schema(&client, &db)).unwrap();
    let mut pipe = pipe(&report.tables, &CaptureLimits::default());
    let mut st = new_state(&db);
    let buffer = Buffer::new(usize::MAX);
    let job = pipe.start(&client, &mut st, &buffer, SnapshotReason::Initial);
    assert_eq!(job.tables, vec!["t".to_owned(), "u".to_owned()]);

    // t takes 10 pages of 100, u takes 2.
    let first = block(run_snapshot_pages(&client, &job, &pipe.writer, 100, 3)).unwrap();
    assert_eq!((first.pages, first.done), (3, false));
    let staged =
        |pipe: &Pipe, t: &str| pipe.count(&format!("SELECT count(*) FROM {}", pipe.layout(t).snap));
    assert_eq!(staged(&pipe, "t"), 300);

    // Everything is dropped: connections, the job, the poller state.
    drop(job);
    pipe.restart();
    let st = new_state(&db);
    st.schema.set_installed(&report, None);
    let job = pipe
        .writer
        .resume(&st)
        .unwrap()
        .expect("a running snapshot");
    assert_eq!(job.tables, vec!["t".to_owned(), "u".to_owned()]);
    let second = block(run_snapshot_pages(&client, &job, &pipe.writer, 100, 8)).unwrap();
    assert_eq!((second.pages, second.done), (8, false));
    assert_eq!(staged(&pipe, "t"), 950);
    assert_eq!(staged(&pipe, "u"), 100);

    pipe.restart();
    let job = pipe
        .writer
        .resume(&st)
        .unwrap()
        .expect("a running snapshot");
    let third = block(run_snapshot_pages(
        &client,
        &job,
        &pipe.writer,
        100,
        usize::MAX,
    ))
    .unwrap();
    assert_eq!((third.pages, third.done), (1, true), "no page read twice");
    assert_eq!(staged(&pipe, "u"), 120);
    assert!(
        pipe.writer.resume(&st).unwrap().is_some(),
        "done, not yet swapped"
    );

    assert_eq!(pipe.fold_and_finish(), vec![key("a")]);
    assert!(pipe.writer.resume(&st).unwrap().is_none());
    for t in &report.tables {
        assert_matches(&pipe, &db, t, &format!("table {}", t.name));
    }
}

#[test]
fn restore_and_overflow_end_in_a_matching_lake_with_a_reset_marker() {
    let dir = sqlite_dir();
    let client = client(dir.path());
    let limits = CaptureLimits {
        max_rows: 100,
        ..CaptureLimits::default()
    };
    let a = create_db(dir.path(), "a", T_DDL);
    let b = create_db(dir.path(), "b", T_DDL);
    let mut sa = installed_state(&client, &a, &limits);
    let mut sb = installed_state(&client, &b, &limits);
    let report = block(read_schema(&client, &a)).unwrap();
    let table = report.tables[0].clone();
    let mut pipe = pipe(&report.tables, &limits);
    let buffer = Buffer::new(usize::MAX);

    // a: restored from a backup taken early; the lost timeline ran to
    // higher seqs than the restored copy will reach.
    fill(&a.locator, 1, 50);
    sync(&client, &mut sa, &buffer, &mut pipe);
    let backup = dir.path().join("a.bak");
    std::fs::copy(&a.locator, &backup).unwrap();
    let src = Connection::open(&a.locator).unwrap();
    for _ in 0..3 {
        src.execute_batch("UPDATE t SET name = 'lost ' || id WHERE id <= 40")
            .unwrap();
        sync(&client, &mut sa, &buffer, &mut pipe);
    }
    src.execute_batch(
        "DELETE FROM t WHERE id <= 10; INSERT INTO t (id, name) VALUES (100, 'lost'), (101, 'lost');",
    )
    .unwrap();
    sync(&client, &mut sa, &buffer, &mut pipe);
    drop(src);
    let lost_seq = sa.confirmed.as_ref().unwrap().0;
    assert!(lost_seq > 150);
    std::fs::copy(&backup, &a.locator).unwrap();
    let src = Connection::open(&a.locator).unwrap();
    src.execute_batch(
        "INSERT INTO t (id, name) VALUES (200, 'after restore'); UPDATE t SET n = -1 WHERE id = 20;",
    )
    .unwrap();

    // b: overflows.
    fill(&b.locator, 1, 200);
    sync(&client, &mut sb, &buffer, &mut pipe);
    Connection::open(&b.locator)
        .unwrap()
        .execute_batch(
            "DELETE FROM t WHERE id % 3 = 0; UPDATE t SET n = n + 1; UPDATE t SET n = n + 1; \
             UPDATE t SET n = n + 1; UPDATE t SET n = n + 1;",
        )
        .unwrap();

    assert_eq!(
        block(poll_once(&client, &mut sa, &buffer, 1000)).unwrap(),
        PollOutcome::NeedsSnapshot(SnapshotReason::Restored)
    );
    assert_eq!(
        block(poll_once(&client, &mut sb, &buffer, 1000)).unwrap(),
        PollOutcome::NeedsSnapshot(SnapshotReason::Overflow)
    );
    let ja = pipe.start(&client, &mut sa, &buffer, SnapshotReason::Restored);
    let jb = pipe.start(&client, &mut sb, &buffer, SnapshotReason::Overflow);
    assert!(ja.start_seq < lost_seq);

    // Writes while both snapshots run, committed before the swap.
    src.execute_batch("UPDATE t SET name = 'during' WHERE id = 30; DELETE FROM t WHERE id = 31;")
        .unwrap();
    Connection::open(&b.locator)
        .unwrap()
        .execute_batch("UPDATE t SET name = 'during' WHERE id = 1; DELETE FROM t WHERE id = 2;")
        .unwrap();
    block(run_snapshot_pages(&client, &ja, &pipe.writer, 7, 2)).unwrap();
    sync(&client, &mut sa, &buffer, &mut pipe);
    sync(&client, &mut sb, &buffer, &mut pipe);
    block(run_snapshot(&client, &ja, &pipe.writer, 7)).unwrap();
    block(run_snapshot(&client, &jb, &pipe.writer, 25)).unwrap();
    // A change still in the active segment at the swap is applied by the
    // next fold.
    src.execute_batch("UPDATE t SET name = 'unfolded' WHERE id = 32; DELETE FROM t WHERE id = 33;")
        .unwrap();
    assert!(matches!(
        block(poll_once(&client, &mut sa, &buffer, 1000)).unwrap(),
        PollOutcome::Changes(2)
    ));
    pipe.folder.fold(&pipe.layouts).unwrap();
    pipe.commit(&buffer, &mut [&mut sa]);
    let mut swapped = pipe.finish();
    swapped.sort();
    assert_eq!(swapped, vec![key("a"), key("b")]);
    assert_matches(&pipe, &a, &table, "restored, before the next fold");
    sync(&client, &mut sa, &buffer, &mut pipe);

    assert_matches(&pipe, &a, &table, "restored");
    assert_matches(&pipe, &b, &table, "overflowed");
    assert_eq!(reset_markers(&pipe, "a", "t"), vec![ja.start_seq]);
    assert_eq!(reset_markers(&pipe, "b", "t"), vec![jb.start_seq]);
    assert_eq!(snapshot_status(&pipe, "a"), vec!["finished".to_owned()]);
    assert_eq!(snapshot_status(&pipe, "b"), vec!["finished".to_owned()]);

    // Both keep syncing.
    src.execute_batch("DELETE FROM t WHERE id > 40; UPDATE t SET name = 'later' WHERE id < 15;")
        .unwrap();
    Connection::open(&b.locator)
        .unwrap()
        .execute_batch("DELETE FROM t WHERE id > 150; INSERT INTO t (id) VALUES (999);")
        .unwrap();
    sync(&client, &mut sa, &buffer, &mut pipe);
    sync(&client, &mut sb, &buffer, &mut pipe);
    assert_matches(&pipe, &a, &table, "restored, later");
    assert_matches(&pipe, &b, &table, "overflowed, later");
    assert!(
        offset(&pipe, "a").1.is_some(),
        "the restore check is back on"
    );
}

#[test]
fn a_swap_waits_until_changes_committed_before_the_start_are_folded() {
    let dir = sqlite_dir();
    let client = client(dir.path());
    let db = create_db(dir.path(), "a", T_DDL);
    let limits = CaptureLimits::default();
    let mut st = installed_state(&client, &db, &limits);
    let report = block(read_schema(&client, &db)).unwrap();
    let table = report.tables[0].clone();
    let mut pipe = pipe(&report.tables, &limits);
    let buffer = Buffer::new(usize::MAX);
    fill(&db.locator, 1, 10);
    assert!(matches!(
        block(poll_once(&client, &mut st, &buffer, 1000)).unwrap(),
        PollOutcome::Changes(10)
    ));
    pipe.commit(&buffer, &mut [&mut st]);
    Connection::open(&db.locator)
        .unwrap()
        .execute_batch("UPDATE t SET name = 'newer'")
        .unwrap();

    let job = pipe.start(&client, &mut st, &buffer, SnapshotReason::Initial);
    block(run_snapshot(&client, &job, &pipe.writer, 100)).unwrap();
    assert!(
        pipe.folder
            .finish_snapshots(&pipe.layouts)
            .unwrap()
            .swapped
            .is_empty(),
        "older changes are still in a segment"
    );
    assert_eq!(pipe.fold_and_finish(), vec![key("a")]);
    assert_matches(&pipe, &db, &table, "after the swap");
    pipe.folder.fold(&pipe.layouts).unwrap();
    assert_matches(&pipe, &db, &table, "after the next fold");
}

#[test]
fn a_batch_taken_before_a_restore_snapshot_and_committed_after_it_is_dropped() {
    let dir = sqlite_dir();
    let client = client(dir.path());
    let limits = CaptureLimits::default();
    let a = create_db(dir.path(), "a", T_DDL);
    let mut st = installed_state(&client, &a, &limits);
    let report = block(read_schema(&client, &a)).unwrap();
    let table = report.tables[0].clone();
    let mut pipe = pipe(&report.tables, &limits);
    let buffer = Buffer::new(usize::MAX);
    fill(&a.locator, 1, 50);
    sync(&client, &mut st, &buffer, &mut pipe);
    let backup = dir.path().join("a.bak");
    std::fs::copy(&a.locator, &backup).unwrap();

    // The lost timeline: some of it committed, the rest read into the
    // buffer and taken for a commit that comes late.
    Connection::open(&a.locator)
        .unwrap()
        .execute_batch("UPDATE t SET r = 0.25 WHERE id > 40;")
        .unwrap();
    sync(&client, &mut st, &buffer, &mut pipe);
    Connection::open(&a.locator)
        .unwrap()
        .execute_batch(
            "UPDATE t SET name = 'lost'; UPDATE t SET n = -5; \
             INSERT INTO t (id, name) VALUES (300, 'lost'); DELETE FROM t WHERE id <= 5;",
        )
        .unwrap();
    assert!(matches!(
        block(poll_once(&client, &mut st, &buffer, 1000)).unwrap(),
        PollOutcome::Changes(_)
    ));
    let late = buffer.take(usize::MAX);
    assert!(!late.changes.is_empty());

    std::fs::copy(&backup, &a.locator).unwrap();
    let src = Connection::open(&a.locator).unwrap();
    src.execute_batch("UPDATE t SET name = 'restored' WHERE id = 7;")
        .unwrap();
    assert_eq!(
        block(poll_once(&client, &mut st, &buffer, 1000)).unwrap(),
        PollOutcome::NeedsSnapshot(SnapshotReason::Restored)
    );
    let job = pipe.start(&client, &mut st, &buffer, SnapshotReason::Restored);

    let outcome = pipe.committer.commit(late, &pipe.layouts).unwrap();
    assert!(
        !outcome.committed.contains_key(&key("a")),
        "the late batch's changes of a are dropped"
    );
    assert_eq!(offset(&pipe, "a"), (job.start_seq, None));
    assert_eq!(
        pipe.committer.positions().get(&key("a")),
        Some(&(job.start_seq, String::new())),
        "the committer took the position the snapshot set"
    );

    // Changes after the start reach the lake without any manual reload.
    src.execute_batch("UPDATE t SET name = 'after' WHERE id = 8; DELETE FROM t WHERE id = 9;")
        .unwrap();
    sync(&client, &mut st, &buffer, &mut pipe);
    assert!(
        offset(&pipe, "a").0 > job.start_seq,
        "post-start changes committed"
    );
    block(run_snapshot(&client, &job, &pipe.writer, 20)).unwrap();
    assert_eq!(pipe.fold_and_finish(), vec![key("a")]);
    assert_matches(&pipe, &a, &table, "after the swap");
    src.execute_batch("UPDATE t SET name = 'later' WHERE id < 20;")
        .unwrap();
    sync(&client, &mut st, &buffer, &mut pipe);
    assert_matches(&pipe, &a, &table, "later");
}

#[test]
fn snapshots_of_several_databases_are_swapped_in_together() {
    let dir = sqlite_dir();
    let client = client(dir.path());
    let limits = CaptureLimits::default();
    let dbs: Vec<DbRef> = ["a", "b", "c"]
        .iter()
        .map(|n| create_db(dir.path(), n, T_DDL))
        .collect();
    let mut states: Vec<DbState> = dbs
        .iter()
        .map(|d| installed_state(&client, d, &limits))
        .collect();
    let table = block(read_schema(&client, &dbs[0])).unwrap().tables[0].clone();
    let mut pipe = pipe(std::slice::from_ref(&table), &limits);
    let buffer = Buffer::new(usize::MAX);
    for (d, st) in dbs.iter().zip(&mut states) {
        fill(&d.locator, 1, 40);
        sync(&client, st, &buffer, &mut pipe);
    }
    let jobs: Vec<_> = states
        .iter_mut()
        .map(|st| pipe.start(&client, st, &buffer, SnapshotReason::Restored))
        .collect();
    // Changes after the start, of one database, reach the lake first.
    Connection::open(&dbs[1].locator)
        .unwrap()
        .execute_batch("UPDATE t SET name = 'after' WHERE id = 8; DELETE FROM t WHERE id = 9;")
        .unwrap();
    sync(&client, &mut states[1], &buffer, &mut pipe);
    for job in &jobs {
        block(run_snapshot(&client, job, &pipe.writer, 15)).unwrap();
    }
    pipe.folder.fold(&pipe.layouts).unwrap();
    let lake_snapshots = || pipe.count("SELECT count(*) FROM ducklake_snapshots('lake')");
    let before = lake_snapshots();
    assert_eq!(pipe.finish(), vec![key("a"), key("b"), key("c")]);
    assert_eq!(lake_snapshots(), before + 1, "one transaction");
    for (d, job) in dbs.iter().zip(&jobs) {
        assert_matches(&pipe, d, &table, "after the swap");
        assert_eq!(
            reset_markers(&pipe, &d.name, &table.name),
            vec![job.start_seq]
        );
    }
    assert_eq!(snapshot_status(&pipe, "b"), vec!["finished".to_owned()]);
    // And they go on following their databases.
    for (d, st) in dbs.iter().zip(&mut states) {
        Connection::open(&d.locator)
            .unwrap()
            .execute_batch("UPDATE t SET name = 'later' WHERE id < 20;")
            .unwrap();
        sync(&client, st, &buffer, &mut pipe);
        assert_matches(&pipe, d, &table, "later");
    }
}

#[test]
fn a_failing_swap_does_not_hold_up_other_databases() {
    let dir = sqlite_dir();
    let client = client(dir.path());
    let a = create_db(dir.path(), "a", T_DDL);
    let b = create_db(dir.path(), "b", T_DDL);
    fill(&a.locator, 1, 30);
    fill(&b.locator, 1, 30);
    let report = block(read_schema(&client, &a)).unwrap();
    let table = report.tables[0].clone();
    let mut pipe = pipe(&report.tables, &CaptureLimits::default());
    let buffer = Buffer::new(usize::MAX);
    let mut sa = new_state(&a);
    let mut sb = new_state(&b);
    let ja = pipe.start(&client, &mut sa, &buffer, SnapshotReason::Initial);
    let jb = pipe.start(&client, &mut sb, &buffer, SnapshotReason::Initial);
    block(run_snapshot(&client, &ja, &pipe.writer, 100)).unwrap();
    block(run_snapshot(&client, &jb, &pipe.writer, 100)).unwrap();
    pipe.reader()
        .execute_batch("UPDATE lake._herdlake.snapshots SET progress = 'not json' WHERE db = 'a'")
        .unwrap();

    pipe.folder.fold(&pipe.layouts).unwrap();
    let report = pipe.folder.finish_snapshots(&pipe.layouts).unwrap();
    assert_eq!(report.swapped, vec![key("b")]);
    assert_eq!(report.failed.len(), 1);
    assert_eq!(report.failed[0].0, key("a"));
    assert!(
        !format!("{:#}", report.failed[0].1).contains("not json"),
        "errors hold no stored content"
    );
    assert_matches(&pipe, &b, &table, "b swapped");
    assert!(lake_rows(&pipe, "a", &table).is_empty());
    assert_eq!(snapshot_status(&pipe, "a"), vec!["done".to_owned()]);
}

#[test]
fn a_schema_change_during_the_snapshot_stops_it() {
    let dir = sqlite_dir();
    let client = client(dir.path());
    let db = create_db(dir.path(), "a", T_DDL);
    fill(&db.locator, 1, 300);
    let report = block(read_schema(&client, &db)).unwrap();
    let pipe = pipe(&report.tables, &CaptureLimits::default());
    let buffer = Buffer::new(usize::MAX);
    let mut st = new_state(&db);
    let job = block(start_snapshot(
        &client,
        &mut st,
        SnapshotReason::Initial,
        None,
        &pipe.writer,
        &buffer,
    ))
    .unwrap();
    let first = block(run_snapshot_pages(&client, &job, &pipe.writer, 100, 1)).unwrap();
    assert_eq!(first.pages, 1);
    Connection::open(&db.locator)
        .unwrap()
        .execute_batch("ALTER TABLE t ADD COLUMN extra TEXT DEFAULT 'x'")
        .unwrap();
    block(install(&client, &db, &CaptureLimits::default())).unwrap();
    let err = block(run_snapshot_pages(
        &client,
        &job,
        &pipe.writer,
        100,
        usize::MAX,
    ))
    .expect_err("the schema version moved");
    assert!(format!("{err:#}").contains("schema changed"), "{err:#}");
}

/// Polls until idle without committing.
fn poll_all(client: &Client, st: &mut DbState, buffer: &Buffer) {
    loop {
        match block(poll_once(client, st, buffer, 1000)).unwrap() {
            PollOutcome::Changes(_) => {}
            PollOutcome::Idle => return,
            other => panic!("unexpected poll outcome {other:?}"),
        }
    }
}

/// Key 1 is updated ten times on a timeline a restore throws away, and the
/// new timeline updates it once more with a lower seq. With
/// `fold_before_restore` the lost changes are folded before the restore;
/// without it they are still in a segment when the new change is
/// committed, so one fold sees both timelines.
fn restore_with_lost_changes(fold_before_restore: bool) {
    let dir = sqlite_dir();
    let client = client(dir.path());
    let limits = CaptureLimits::default();
    let a = create_db(
        dir.path(),
        "a",
        "CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT)",
    );
    let mut st = installed_state(&client, &a, &limits);
    let report = block(read_schema(&client, &a)).unwrap();
    let table = report.tables[0].clone();
    let mut pipe = pipe(&report.tables, &limits);
    let buffer = Buffer::new(usize::MAX);
    Connection::open(&a.locator)
        .unwrap()
        .execute_batch("INSERT INTO t VALUES (1, 'one'), (2, 'two'), (3, 'three')")
        .unwrap();
    sync(&client, &mut st, &buffer, &mut pipe);
    let backup = dir.path().join("a.bak");
    std::fs::copy(&a.locator, &backup).unwrap();

    let src = Connection::open(&a.locator).unwrap();
    for i in 0..10 {
        src.execute_batch(&format!("UPDATE t SET name = 'lost {i}' WHERE id = 1"))
            .unwrap();
    }
    drop(src);
    poll_all(&client, &mut st, &buffer);
    pipe.commit(&buffer, &mut [&mut st]);
    if fold_before_restore {
        pipe.folder.fold(&pipe.layouts).unwrap();
    }

    std::fs::copy(&backup, &a.locator).unwrap();
    assert_eq!(
        block(poll_once(&client, &mut st, &buffer, 1000)).unwrap(),
        PollOutcome::NeedsSnapshot(SnapshotReason::Restored)
    );
    let job = pipe.start(&client, &mut st, &buffer, SnapshotReason::Restored);
    block(run_snapshot(&client, &job, &pipe.writer, 100)).unwrap();
    // The new timeline writes key 1 after the page was read.
    Connection::open(&a.locator)
        .unwrap()
        .execute_batch("UPDATE t SET name = 'new' WHERE id = 1")
        .unwrap();
    poll_all(&client, &mut st, &buffer);
    pipe.commit(&buffer, &mut [&mut st]);

    for _ in 0..2 {
        pipe.fold_and_finish();
    }
    assert_eq!(snapshot_status(&pipe, "a"), vec!["finished".to_owned()]);
    assert_matches(&pipe, &a, &table, "after the restore");
    let names: Vec<Value> = lake_rows(&pipe, "a", &table)
        .into_values()
        .map(|v| v[1].clone())
        .collect();
    assert_eq!(
        names,
        ["new", "two", "three"].map(|n| Value::Text(n.as_bytes().to_vec()))
    );
}

#[test]
fn a_fold_mixing_the_lost_and_the_restored_timeline_keeps_every_key() {
    restore_with_lost_changes(false);
}

#[test]
fn a_restore_after_the_lost_changes_were_folded_keeps_every_key() {
    restore_with_lost_changes(true);
}

/// What a snapshot start may change in the lake: positions, the `moves`
/// counter and the snapshot rows.
fn start_marks(pipe: &Pipe) -> String {
    let lake = pipe.reader();
    let dump = |sql: &str| -> Vec<Vec<String>> {
        let mut st = lake.prepare(sql).unwrap();
        let n = st.column_count();
        st.query_map([], |r| {
            (0..n)
                .map(|i| {
                    let v: duckdb::types::Value = r.get(i)?;
                    Ok(format!("{v:?}"))
                })
                .collect()
        })
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
    };
    format!(
        "{:?}\n{:?}\n{:?}\n{:?}",
        dump(
            "SELECT source, db, seq, nonce, locator, batch FROM lake._herdlake.offsets ORDER BY ALL"
        ),
        dump("SELECT * FROM lake._herdlake.offset_log ORDER BY ALL"),
        dump("SELECT k, v FROM lake._herdlake.state WHERE k <> 'writer' ORDER BY ALL"),
        dump(
            "SELECT source, db, gen, tables, start_seq, progress, status FROM lake._herdlake.snapshots ORDER BY ALL"
        ),
    )
}

/// The source's capture state: pending changes and the meta counters.
fn capture_marks(path: &str) -> (i64, Vec<(String, String)>) {
    let conn = Connection::open(path).unwrap();
    let n = conn
        .query_row("SELECT count(*) FROM _herdlake_changes", [], |r| r.get(0))
        .unwrap();
    let mut st = conn
        .prepare("SELECT k, CAST(v AS TEXT) FROM _herdlake_meta ORDER BY k")
        .unwrap();
    let meta = st
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    (n, meta)
}

#[test]
fn a_writer_fenced_off_by_a_newer_one_starts_no_snapshot() {
    let dir = sqlite_dir();
    let client = client(dir.path());
    let limits = CaptureLimits {
        max_rows: 100,
        ..CaptureLimits::default()
    };
    let a = create_db(dir.path(), "a", T_DDL);
    let mut st = installed_state(&client, &a, &limits);
    let report = block(read_schema(&client, &a)).unwrap();
    let mut pipe = pipe(&report.tables, &limits);
    let buffer = Buffer::new(usize::MAX);
    fill(&a.locator, 1, 50);
    sync(&client, &mut st, &buffer, &mut pipe);

    let old_token = pipe.committer.claim_writer().unwrap();
    let stop = Arc::new(WriterStop::default());
    let old =
        SnapshotWriter::fenced(pipe.reader(), limits.clone(), old_token, stop.clone()).unwrap();
    Committer::open(pipe.reader())
        .unwrap()
        .claim_writer()
        .unwrap();

    fill(&a.locator, 51, 300);
    assert_eq!(
        block(poll_once(&client, &mut st, &buffer, 1000)).unwrap(),
        PollOutcome::NeedsSnapshot(SnapshotReason::Overflow)
    );
    let lake_before = start_marks(&pipe);
    let source_before = capture_marks(&a.locator);
    assert!(source_before.0 > 0);
    assert!(
        source_before
            .1
            .iter()
            .any(|(k, v)| k == "overflow" && v != "0"),
        "{source_before:?}"
    );
    let st_before = (st.read, st.confirmed.clone(), st.pruned);
    for reason in [SnapshotReason::Overflow, SnapshotReason::Restored] {
        let err = block(start_snapshot(
            &client, &mut st, reason, None, &old, &buffer,
        ))
        .expect_err("a fenced writer starts no snapshot");
        assert!(err.downcast_ref::<WriterFenced>().is_some(), "{err:#}");
        assert!(stop.is_stopped());
        assert!(stop.reason().is_some(), "the fence is fatal");
        assert_eq!(start_marks(&pipe), lake_before, "{reason:?}");
        assert_eq!(capture_marks(&a.locator), source_before, "{reason:?}");
        assert_eq!((st.read, st.confirmed.clone(), st.pruned), st_before);
    }

    // The token decides, not only the stop flag: a fenced writer whose
    // writers were not stopped yet cannot start either, and stops them.
    let stop = Arc::new(WriterStop::default());
    let late =
        SnapshotWriter::fenced(pipe.reader(), limits.clone(), old_token, stop.clone()).unwrap();
    let err = block(start_snapshot(
        &client,
        &mut st,
        SnapshotReason::Requested,
        None,
        &late,
        &buffer,
    ))
    .expect_err("a fenced writer starts no snapshot");
    assert!(err.downcast_ref::<WriterFenced>().is_some(), "{err:#}");
    assert!(stop.is_stopped());
    assert_eq!(start_marks(&pipe), lake_before);
}

fn iceberg_config(prefix: &str) -> herdlake_core::config::IcebergSection {
    herdlake_core::config::IcebergSection {
        catalog: "rest".to_owned(),
        uri: Some("http://127.0.0.1:34902".to_owned()),
        warehouse: Some("herdlake".to_owned()),
        token: Some("hl-test-catalog-token-5f1c".to_owned()),
        auth: None,
        connection: None,
        catalog_name: None,
        signing_name: None,
        signing_region: None,
        location: None,
        cleanup: true,
        namespace_prefix: prefix.to_owned(),
        interval_s: 60,
        snapshot_retention_s: 86_400,
        s3: Some(herdlake_core::config::S3Section {
            session_token: None,
            key_id: "local".to_owned(),
            secret: "local-secret".to_owned(),
            endpoint: Some("127.0.0.1:34900".to_owned()),
            region: "us-east-1".to_owned(),
            url_style: "path".to_owned(),
            use_ssl: false,
        }),
    }
}

/// Reads an Iceberg table with PyIceberg (the checker of the lake crate's
/// tests, run through `uv`) into the local Parquet file `out`.
fn iceberg_dump(ice: &herdlake_core::config::IcebergSection, table: &str, out: &Path) {
    let s3 = ice.s3.as_ref().unwrap();
    let uv = std::env::var("UV").unwrap_or_else(|_| {
        let local = format!(
            "{}/.local/bin/uv",
            std::env::var("HOME").unwrap_or_default()
        );
        if Path::new(&local).exists() {
            local
        } else {
            "uv".to_owned()
        }
    });
    let o = std::process::Command::new(uv)
        .args([
            "run",
            "--no-project",
            "--quiet",
            "--with",
            "pyiceberg[pyarrow]",
            "python",
            "-I",
            concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/../herdlake-lake/tests/iceberg_check.py"
            ),
            "dump",
            table,
        ])
        .arg(out)
        .envs([
            ("ICEBERG_URI", ice.uri.clone().unwrap()),
            ("ICEBERG_WAREHOUSE", ice.warehouse.clone().unwrap()),
            ("ICEBERG_TOKEN", ice.token.clone().unwrap_or_default()),
            (
                "S3_ENDPOINT",
                format!("http://{}", s3.endpoint.as_deref().unwrap()),
            ),
            ("S3_KEY", s3.key_id.clone()),
            ("S3_SECRET", s3.secret.clone()),
            ("S3_REGION", s3.region.clone()),
        ])
        .output()
        .expect("uv is needed to read Iceberg tables");
    assert!(
        o.status.success(),
        "iceberg_check failed: {}",
        String::from_utf8_lossy(&o.stderr)
    );
}

/// One publish pass over the source; the change rows it appended.
fn publish_pass(publisher: &herdlake_lake::Publisher, lake: &LakeSection) -> u64 {
    let conn = open_lake(lake, Role::Publish).unwrap();
    let mut rows = 0;
    for plan in herdlake_lake::plan_tables(&conn, SOURCE, None).unwrap() {
        let out = publisher.publish_table(&conn, &plan).unwrap();
        match out.changes {
            herdlake_lake::Step::Published { rows: n } => rows += n,
            herdlake_lake::Step::Skipped => {}
            herdlake_lake::Step::Failed(e) => panic!("publishing failed: {e}"),
        }
    }
    rows
}

/// Review r0 finding I1: a snapshot of some tables reads its base batch on
/// the snapshot writer's connection; before its start commits, a commit
/// (and fold) moves past that batch and a publish pass reads the lake. The
/// pass sees neither the running snapshot nor its base batch, yet the
/// reset row the swap later writes at that base batch must still reach the
/// Iceberg change table, once. Needs the s3 (34900) and Iceberg REST
/// (34902) services of `validation/compose.yml`.
#[test]
fn a_reset_row_of_a_snapshot_started_during_a_publish_read_is_published_once() {
    let dir = sqlite_dir();
    let client = client(dir.path());
    // Hooks are keyed by database name and shared by every test of this
    // binary: a name no other test uses.
    let db = create_db(dir.path(), "race_reset", T_DDL);
    let limits = CaptureLimits::default();
    let mut st = installed_state(&client, &db, &limits);
    let report = block(read_schema(&client, &db)).unwrap();
    let mut pipe = pipe(&report.tables, &limits);
    let buffer = Buffer::new(usize::MAX);
    fill(&db.locator, 1, 40);
    sync(&client, &mut st, &buffer, &mut pipe);

    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let ice = iceberg_config(&format!("hlrace{}x{nanos}_", std::process::id()));
    let publisher =
        Arc::new(herdlake_lake::Publisher::connect(&ice, ice.s3.as_ref().unwrap()).unwrap());
    let mut published = publish_pass(&publisher, &pipe.lake.cfg);

    let log = pipe.layout("t").log.clone();
    let lake_cfg = pipe.lake.cfg.clone();
    let hook_publisher = publisher.clone();
    let in_hook = Arc::new(std::sync::Mutex::new(None));
    let hook_out = in_hook.clone();
    let hook_log = log.clone();
    herdlake_ingest::set_before_start_commit(
        "race_reset",
        Box::new(move || {
            // Another database's commit lands and is folded.
            let conn = open_lake(&lake_cfg, Role::Commit).unwrap();
            let last: i64 = conn
                .query_row(
                    "SELECT v FROM lake._herdlake.state WHERE k = 'next_batch'",
                    [],
                    |r| r.get(0),
                )
                .unwrap();
            conn.execute_batch(&format!(
                "BEGIN;
                 UPDATE lake._herdlake.state SET v = {next} WHERE k = 'next_batch';
                 INSERT INTO {hook_log} (_hl_tenant, _hl_db, _hl_seq, _hl_batch, op, pk, cols, \"row\", schema_ver, ts, _hl_committed_at)
                   VALUES ('t', 'other', 1, {next}, 'i', '1', NULL, '{{}}', 1, now()::TIMESTAMP, now()::TIMESTAMP);
                 COMMIT;",
                next = last + 1
            ))
            .unwrap();
            // A publish pass reads the lake meanwhile.
            let rows = publish_pass(&hook_publisher, &lake_cfg);
            *hook_out.lock().unwrap() = Some((last, rows));
        }),
    );
    let job = block(start_snapshot(
        &client,
        &mut st,
        SnapshotReason::Requested,
        Some(vec!["t".to_owned()]),
        &pipe.writer,
        &buffer,
    ))
    .unwrap();
    assert!(!job.full);
    let (base_seen, rows) = in_hook.lock().unwrap().take().expect("the hook ran");
    published += rows;
    assert_eq!(
        job.base_batch, base_seen,
        "the start read its base batch before the commit in the hook"
    );
    block(run_snapshot(&client, &job, &pipe.writer, 100)).unwrap();
    assert_eq!(pipe.fold_and_finish(), vec![key("race_reset")]);
    let resets: i64 = pipe.count(&format!(
        "SELECT count(*) FROM {log} WHERE op = 'reset' AND _hl_batch = {}",
        job.base_batch
    ));
    assert_eq!(resets, 1);
    published += publish_pass(&publisher, &pipe.lake.cfg);
    published += publish_pass(&publisher, &pipe.lake.cfg);
    let in_log = pipe.count(&format!("SELECT count(*) FROM {log}"));
    assert_eq!(
        published as i64, in_log,
        "every change log row, the reset row included, is published once"
    );
    // The totals could hide a lost row and a repeated one: compare the
    // published change table itself with the log.
    let out = dir.path().join("t_changes.parquet");
    iceberg_dump(
        &ice,
        &format!("{}{SOURCE}.t_changes", ice.namespace_prefix),
        &out,
    );
    let file = out.display();
    let published_resets = pipe.count(&format!(
        "SELECT count(*) FROM '{file}' WHERE op = 'reset' AND _hl_batch = {}",
        job.base_batch
    ));
    assert_eq!(published_resets, 1, "one reset row at the base batch");
    let cols = "_hl_db, _hl_seq, _hl_batch, op, pk";
    for (a, b) in [
        (format!("FROM '{file}'"), format!("FROM {log}")),
        (format!("FROM {log}"), format!("FROM '{file}'")),
    ] {
        let extra = pipe.count(&format!(
            "SELECT count(*) FROM (SELECT {cols} {a} EXCEPT ALL SELECT {cols} {b})"
        ));
        assert_eq!(extra, 0, "rows {a} has and {b} lacks");
    }
}
