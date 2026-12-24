//! Push sources: an in-process executor plays the SDK. It takes jobs from
//! the hub, runs them on a SQLite file and sends the results back.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use herdlake_core::CaptureLimits;
use herdlake_core::config::{Config, ServerSection, SourceSection};
use herdlake_ingest::{
    Buffer, CommitFeed, Committer, Folder, Layouts, RunnerDeps, RunnerHandle, SchemaMap,
    SnapshotWriter, SourceRunner, SourceStats, current_sql, wake_delay,
};
use herdlake_lake::{Catalog, DbRow, Registry, Role, Status, open_lake};
use herdlake_sources::Client;
use herdlake_sources::push::{
    Control, IngestReply, JobResult, PushError, PushHub, PushSettings, WireRows,
};
use herdlake_testkit::{TestDb, sqlite_dir};
use rusqlite::Connection;
use rusqlite::types::ValueRef;
use serde_json::Value;
use tokio::sync::watch;

const TOKEN: &str = "test-push-token-0123456789";

struct Harness {
    rt: tokio::runtime::Runtime,
    cfg: Config,
    writer: Arc<SnapshotWriter>,
    buffer: Arc<Buffer>,
    feed: Arc<CommitFeed>,
    schemas: SchemaMap,
    requests: herdlake_ingest::LakeRequests,
    stop: Arc<AtomicBool>,
    committer: Option<JoinHandle<()>>,
    _lake_dir: tempfile::TempDir,
    db: TestDb,
}

fn config(catalog: &str, data_path: &str, sources: &str) -> Config {
    let text = format!(
        "[lake]\ncatalog = {catalog:?}\ndata_path = {data_path:?}\ninlining_row_limit = 100000\n\n\
         [server]\npush_token = {TOKEN:?}\nhold_ms = 500\njob_timeout_s = 5\npause_ttl_s = 4\n\n{sources}"
    );
    let mut f = tempfile::NamedTempFile::new().unwrap();
    std::io::Write::write_all(&mut f, text.as_bytes()).unwrap();
    herdlake_core::load_config(f.path()).unwrap()
}

/// A pushing sqlite source; `extra` adds fields (`path` for a fallback).
fn push_source(name: &str, extra: &str) -> String {
    format!(
        "[[source]]\nname = {name:?}\nkind = \"sqlite\"\nmode = \"push\"\n\
         min_interval_ms = 100\ndiscover_interval_s = 1\n{extra}\n"
    )
}

fn poll_source(name: &str, dir: &Path) -> String {
    format!(
        "[[source]]\nname = {name:?}\nkind = \"sqlite\"\npath = {:?}\nmatch = \"*\"\n\
         auto_install = true\nmin_interval_ms = 100\nmax_interval_s = 1\ndiscover_interval_s = 1\n",
        dir.display().to_string()
    )
}

fn settings(s: &ServerSection) -> PushSettings {
    PushSettings {
        hold: Duration::from_millis(s.hold_ms),
        job_timeout: Duration::from_secs(s.job_timeout_s),
        pause_ttl: Duration::from_secs(s.pause_ttl_s),
        wake_hold: herdlake_sources::push::DEFAULT_WAKE_HOLD,
    }
}

type Pipeline = (
    Arc<SnapshotWriter>,
    Arc<Buffer>,
    Arc<CommitFeed>,
    SchemaMap,
    herdlake_ingest::LakeRequests,
    Arc<AtomicBool>,
    JoinHandle<()>,
);

/// Snapshot writer, buffer and a commit thread on the lake of `cfg`.
fn pipeline(cfg: &Config) -> Pipeline {
    let conn = open_lake(&cfg.lake, Role::Commit).unwrap();
    Catalog::new(&conn).ensure_internal().unwrap();
    let committer = Committer::open(conn).unwrap();
    let folder = Folder::new(
        open_lake(&cfg.lake, Role::Commit).unwrap(),
        committer.active(),
    );
    let writer = Arc::new(
        SnapshotWriter::new(
            open_lake(&cfg.lake, Role::Commit).unwrap(),
            CaptureLimits::default(),
        )
        .unwrap(),
    );
    let buffer = Arc::new(Buffer::new(64 << 20));
    let feed = Arc::new(CommitFeed::default());
    let schemas = SchemaMap::default();
    let requests = committer.requests();
    let stop = Arc::new(AtomicBool::new(false));
    let thread = {
        let (buffer, feed, schemas, stop) =
            (buffer.clone(), feed.clone(), schemas.clone(), stop.clone());
        std::thread::spawn(move || commit_loop(committer, folder, &buffer, &feed, &schemas, &stop))
    };
    (writer, buffer, feed, schemas, requests, stop, thread)
}

fn commit_loop(
    mut committer: Committer,
    folder: Folder,
    buffer: &Buffer,
    feed: &CommitFeed,
    schemas: &SchemaMap,
    stop: &AtomicBool,
) {
    let mut layouts = Layouts::new();
    while !stop.load(Ordering::SeqCst) {
        let batch = buffer.take(5000);
        let epochs = batch.epochs();
        let mut done = false;
        for _ in 0..20 {
            let prepared = committer.prepare(&batch, &|k| schemas.get(k), &mut layouts);
            if prepared.is_err() {
                std::thread::sleep(Duration::from_millis(20));
                continue;
            }
            match committer.commit(batch.clone(), &layouts) {
                Ok(out) => {
                    feed.publish(&epochs, &out.committed);
                    done = true;
                    break;
                }
                Err(_) => std::thread::sleep(Duration::from_millis(20)),
            }
        }
        assert!(done, "a batch could not be committed");
        let _ = folder.fold(&layouts);
        if let Ok(report) = folder.finish_snapshots(&layouts) {
            feed.publish_swaps(&report.generations);
        }
        std::thread::sleep(Duration::from_millis(100));
    }
}

impl Harness {
    fn new(sources: impl FnOnce() -> String) -> Self {
        let db = TestDb::new().unwrap();
        let lake_dir = tempfile::tempdir().unwrap();
        let cfg = config(
            &db.url,
            &format!("{}/", lake_dir.path().display()),
            &sources(),
        );
        let (writer, buffer, feed, schemas, requests, stop, thread) = pipeline(&cfg);
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_all()
            .build()
            .unwrap();
        Self {
            rt,
            cfg,
            writer,
            buffer,
            feed,
            schemas,
            requests,
            stop,
            committer: Some(thread),
            _lake_dir: lake_dir,
            db,
        }
    }

    fn source(&self, name: &str) -> SourceSection {
        self.cfg
            .sources
            .iter()
            .find(|s| s.name == name)
            .unwrap()
            .clone()
    }

    fn deps(&self) -> RunnerDeps {
        RunnerDeps {
            catalog: self.cfg.lake.catalog.clone(),
            workspace: self.cfg.workspace_id.clone(),
            ingest: self.cfg.ingest.clone(),
            writer: self.writer.clone(),
            buffer: self.buffer.clone(),
            requests: self.requests.clone(),
            feed: self.feed.clone(),
            schemas: self.schemas.clone(),
            lock: None,
        }
    }

    fn start(&self, name: &str) -> RunnerHandle {
        SourceRunner::new(&self.source(name), self.deps())
            .unwrap()
            .spawn(self.rt.handle())
    }

    /// A push runner with a hub of its own.
    fn start_push(&self, name: &str) -> (RunnerHandle, PushHub) {
        let section = self.source(name);
        let (hub, signals) = PushHub::new(name, settings(&self.cfg.server));
        let client = Client::push(&section, hub.clone()).unwrap();
        let runner = SourceRunner::push(&section, client, signals, self.deps()).unwrap();
        (runner.spawn(self.rt.handle()), hub)
    }

    fn stop(&self, h: RunnerHandle) {
        self.rt.block_on(h.stop());
    }

    fn registry(&self) -> Registry {
        Registry::connect(&self.cfg.lake.catalog, &self.cfg.workspace_id).unwrap()
    }

    fn row(&self, source: &str, db: &str) -> Option<DbRow> {
        self.registry()
            .dbs(source)
            .unwrap()
            .into_iter()
            .find(|r| r.db == db)
    }

    /// Current lake values of `t.v` for `db`, sorted; empty without lake
    /// tables.
    fn lake_values(&self, source: &str, db: &str) -> Vec<String> {
        let conn = open_lake(&self.cfg.lake, Role::Commit).unwrap();
        let Some(layout) = Catalog::new(&conn).layout(source, "t").unwrap() else {
            return Vec::new();
        };
        let mut st = conn
            .prepare(&format!(
                "SELECT v FROM ({}) WHERE _hl_db = ? ORDER BY v",
                current_sql(&layout)
            ))
            .unwrap();
        st.query_map([db], |r| r.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap()
    }

    fn lake_tenants(&self, source: &str, db: &str) -> Vec<String> {
        let conn = open_lake(&self.cfg.lake, Role::Commit).unwrap();
        let layout = Catalog::new(&conn).layout(source, "t").unwrap().unwrap();
        let mut st = conn
            .prepare(&format!(
                "SELECT DISTINCT _hl_tenant FROM ({}) WHERE _hl_db = ?",
                current_sql(&layout)
            ))
            .unwrap();
        st.query_map([db], |r| r.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap()
    }

    /// Starts an executor for `db` on `path`.
    fn sdk(&self, hub: &PushHub, db: &str, path: &Path, opts: Opts) -> Sdk {
        let (tx, rx) = watch::channel(false);
        let exec = Exec {
            tenant: opts.tenant,
            fail: opts.fail,
            wake: Arc::new(AtomicBool::new(opts.wake)),
            jobs: Arc::new(AtomicUsize::new(0)),
        };
        let (wake, jobs) = (exec.wake.clone(), exec.jobs.clone());
        let (hub, db, path) = (hub.clone(), db.to_owned(), path.to_owned());
        let join = self
            .rt
            .spawn(async move { serve_sqlite(hub, &db, path, rx, exec).await });
        Sdk {
            wake,
            jobs,
            stop: tx,
            join,
        }
    }

    /// Stops an executor once it has no job in hand.
    fn stop_sdk(&self, sdk: Sdk) {
        let _ = sdk.stop.send(true);
        self.rt.block_on(sdk.join).unwrap();
    }
}

impl Drop for Harness {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        if let Some(t) = self.committer.take() {
            let _ = t.join();
        }
        let _ = &self.db;
    }
}

#[derive(Default)]
struct Opts {
    tenant: Option<String>,
    /// Answer every job with an error.
    fail: bool,
    /// Send a wake with the first request.
    wake: bool,
}

struct Exec {
    tenant: Option<String>,
    fail: bool,
    /// Sent with the next request, then cleared.
    wake: Arc<AtomicBool>,
    /// Jobs taken.
    jobs: Arc<AtomicUsize>,
}

struct Sdk {
    wake: Arc<AtomicBool>,
    jobs: Arc<AtomicUsize>,
    stop: watch::Sender<bool>,
    join: tokio::task::JoinHandle<()>,
}

impl Sdk {
    fn wake(&self) {
        self.wake.store(true, Ordering::SeqCst);
    }
}

/// The SDK protocol in process: ask for a job, run it in one `BEGIN
/// IMMEDIATE` transaction, send the result with the next request. A failed
/// request (503) is retried with a wake after 100 ms, as the Durable
/// Object adapter retries from its alarm. Once `stop` is set, ends at the
/// first `idle`, so no job is left unanswered.
async fn serve_sqlite(
    hub: PushHub,
    db: &str,
    path: PathBuf,
    stop: watch::Receiver<bool>,
    exec: Exec,
) {
    let mut result = None;
    loop {
        let stopping = *stop.borrow();
        let wake = exec.wake.swap(false, Ordering::SeqCst);
        let asked = Instant::now();
        let reply = hub
            .exchange(db, exec.tenant.clone(), wake, result.take(), None)
            .await;
        match reply {
            Ok(IngestReply::Job { id, statements }) => {
                exec.jobs.fetch_add(1, Ordering::SeqCst);
                let outcome = if exec.fail {
                    Err("the test executor fails every job".to_owned())
                } else {
                    let path = path.clone();
                    tokio::task::spawn_blocking(move || run_job(&path, &statements))
                        .await
                        .unwrap()
                };
                result = Some(match outcome {
                    Ok(rows) => JobResult {
                        job: id,
                        results: Some(rows),
                        error: None,
                    },
                    Err(e) => JobResult {
                        job: id,
                        results: None,
                        error: Some(e),
                    },
                });
            }
            Ok(_) => {
                if stopping {
                    return;
                }
                // Idle at once (paused, or another request holds): no spin.
                if asked.elapsed() < Duration::from_millis(20) {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            }
            Err(PushError::Closed) => return,
            Err(_) => {
                if stopping {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
                exec.wake.store(true, Ordering::SeqCst);
            }
        }
    }
}

fn run_job(path: &Path, stmts: &[String]) -> Result<Vec<WireRows>, String> {
    let conn = Connection::open(path).map_err(|e| e.to_string())?;
    conn.busy_timeout(Duration::from_secs(5))
        .map_err(|e| e.to_string())?;
    conn.execute_batch("BEGIN IMMEDIATE")
        .map_err(|e| e.to_string())?;
    let out: Result<Vec<WireRows>, String> = stmts.iter().map(|s| query(&conn, s)).collect();
    match out {
        Ok(rows) => {
            conn.execute_batch("COMMIT").map_err(|e| e.to_string())?;
            Ok(rows)
        }
        Err(e) => {
            let _ = conn.execute_batch("ROLLBACK");
            Err(e)
        }
    }
}

fn query(conn: &Connection, sql: &str) -> Result<WireRows, String> {
    let mut st = conn.prepare(sql).map_err(|e| e.to_string())?;
    let columns: Vec<String> = st.column_names().map(str::to_owned).collect();
    let n = columns.len();
    let mut rows = Vec::new();
    let mut cursor = st.query([]).map_err(|e| e.to_string())?;
    while let Some(r) = cursor.next().map_err(|e| e.to_string())? {
        let row = (0..n)
            .map(|i| match r.get_ref(i).map_err(|e| e.to_string())? {
                ValueRef::Null => Ok(Value::Null),
                ValueRef::Integer(v) => Ok(Value::from(v)),
                ValueRef::Real(v) => Ok(Value::from(v)),
                ValueRef::Text(t) => Ok(Value::from(String::from_utf8_lossy(t).into_owned())),
                ValueRef::Blob(_) => Err("a blob".to_owned()),
            })
            .collect::<Result<Vec<_>, _>>()?;
        rows.push(row);
    }
    Ok(WireRows { columns, rows })
}

/// A wake sent by a request of its own. A job it happens to get is
/// counted and answered with an error at once.
fn wake_direct(h: &Harness, hub: &PushHub, db: &str, jobs: &AtomicUsize) {
    h.rt.block_on(async {
        if let Ok(IngestReply::Job { id, .. }) = hub.exchange(db, None, true, None, None).await {
            jobs.fetch_add(1, Ordering::SeqCst);
            let failed = JobResult {
                job: id,
                results: None,
                error: Some("the test executor fails every job".to_owned()),
            };
            hub.exchange(db, None, false, Some(failed), Some(Control::Resume))
                .await
                .unwrap();
        }
    });
}

fn create_db(path: &Path, values: &[&str]) {
    let conn = Connection::open(path).unwrap();
    conn.execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT);")
        .unwrap();
    for v in values {
        conn.execute("INSERT INTO t (v) VALUES (?)", [v]).unwrap();
    }
}

/// Replaces the file at `path` by a new database holding `values`.
fn recreate_db(path: &Path, values: &[&str]) {
    let tmp = path.with_extension("tmp");
    let _ = std::fs::remove_file(&tmp);
    create_db(&tmp, values);
    std::fs::rename(&tmp, path).unwrap();
}

fn insert(path: &Path, values: &[&str]) {
    let conn = Connection::open(path).unwrap();
    for v in values {
        conn.execute("INSERT INTO t (v) VALUES (?)", [v]).unwrap();
    }
}

fn source_values(path: &Path) -> Vec<String> {
    Connection::open(path)
        .unwrap()
        .prepare("SELECT v FROM t ORDER BY v")
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

fn triggers(path: &Path) -> i64 {
    Connection::open(path)
        .unwrap()
        .query_row(
            "SELECT count(*) FROM sqlite_master WHERE type = 'trigger' AND name LIKE '\\_herdlake\\_%' ESCAPE '\\'",
            [],
            |r| r.get(0),
        )
        .unwrap()
}

/// What the SDK's `uninstall()` does locally: drop every capture trigger.
fn drop_triggers(path: &Path) {
    let conn = Connection::open(path).unwrap();
    let names: Vec<String> = conn
        .prepare(
            "SELECT name FROM sqlite_master WHERE type = 'trigger' AND name LIKE '\\_herdlake\\_%' ESCAPE '\\'",
        )
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    for n in names {
        conn.execute_batch(&format!("DROP TRIGGER \"{n}\""))
            .unwrap();
    }
}

fn wait_for(what: &str, timeout: Duration, mut cond: impl FnMut() -> bool) {
    let start = Instant::now();
    while !cond() {
        assert!(start.elapsed() < timeout, "timed out waiting for {what}");
        std::thread::sleep(Duration::from_millis(50));
    }
}

fn status(stats: &SourceStats, db: &str) -> Option<Status> {
    stats.dbs.get(db).map(|d| d.status)
}

fn live(h: &RunnerHandle, db: &str) -> bool {
    status(&h.stats(), db) == Some(Status::Live)
}

fn dormant(h: &RunnerHandle, db: &str) -> bool {
    h.stats().dbs.get(db).is_some_and(|d| d.dormant)
}

fn wake_opts() -> Opts {
    Opts {
        wake: true,
        ..Opts::default()
    }
}

#[test]
fn wake_delay_doubles_up_to_30_seconds() {
    assert_eq!(wake_delay(0), Duration::ZERO);
    assert_eq!(wake_delay(1), Duration::from_secs(1));
    assert_eq!(wake_delay(2), Duration::from_secs(2));
    assert_eq!(wake_delay(3), Duration::from_secs(4));
    assert_eq!(wake_delay(5), Duration::from_secs(16));
    assert_eq!(wake_delay(6), Duration::from_secs(30));
    assert_eq!(wake_delay(u32::MAX), Duration::from_secs(30));
}

#[test]
fn a_pushed_database_is_installed_snapshotted_and_follows_writes() {
    let dir = sqlite_dir();
    let h = Harness::new(|| push_source("app", ""));
    let path = dir.path().join("a.db");
    create_db(&path, &["r1", "r2", "r3"]);
    let (runner, hub) = h.start_push("app");
    let sdk = h.sdk(&hub, "a", &path, wake_opts());

    wait_for("a live", Duration::from_secs(30), || live(&runner, "a"));
    wait_for("a snapshotted", Duration::from_secs(15), || {
        h.lake_values("app", "a") == source_values(&path)
    });
    let row = h.row("app", "a").unwrap();
    assert!(row.installed);
    assert_eq!(row.status, Status::Live);
    assert_eq!(row.locator, "push");
    assert_eq!(row.tenant, "a");
    assert!(triggers(&path) > 0, "capture installed through the SDK");
    let stats = runner.stats();
    assert!(stats.push);
    assert!(!stats.fallback);
    assert!(stats.dbs["a"].last_contact_at.is_some());
    assert!(!stats.dbs["a"].dormant);

    insert(&path, &["r4", "r5"]);
    sdk.wake();
    wait_for("writes follow", Duration::from_secs(10), || {
        h.lake_values("app", "a") == source_values(&path)
    });
    Connection::open(&path)
        .unwrap()
        .execute_batch("DELETE FROM t WHERE v = 'r1'; UPDATE t SET v = 'r2b' WHERE v = 'r2';")
        .unwrap();
    sdk.wake();
    wait_for(
        "updates and deletes follow",
        Duration::from_secs(10),
        || h.lake_values("app", "a") == source_values(&path),
    );
    assert_eq!(runner.stats().dbs["a"].errors, 0);
    h.stop_sdk(sdk);
    h.stop(runner);
}

/// Without a fallback nothing but its SDK reaches a database: it gets no
/// periodic poll and no startup check, and waits for a wake.
#[test]
fn without_an_sdk_a_database_waits_for_a_wake_without_errors() {
    let dir = sqlite_dir();
    let h = Harness::new(|| push_source("app", "max_interval_s = 1"));
    // Registered by an earlier run; no SDK ever connects in this one.
    h.registry()
        .upsert_db(&DbRow {
            source: "app".to_owned(),
            db: "b".to_owned(),
            tenant: "b".to_owned(),
            locator: "push".to_owned(),
            status: Status::Live,
            installed: true,
            last_change_at: None,
            last_poll_at: None,
            error: None,
            error_count: 0,
            deleted_at: None,
            warning: None,
        })
        .unwrap();
    let path = dir.path().join("a.db");
    create_db(&path, &["r1"]);
    let (runner, hub) = h.start_push("app");
    let sdk = h.sdk(&hub, "a", &path, wake_opts());
    wait_for("a live", Duration::from_secs(30), || live(&runner, "a"));
    // Registered before the start: dormant from the start, never checked.
    wait_for("b dormant", Duration::from_secs(15), || {
        dormant(&runner, "b")
    });

    // The SDK goes away: no periodic poll comes (max_interval_s = 1).
    h.stop_sdk(sdk);
    std::thread::sleep(Duration::from_secs(3));
    let stats = runner.stats();
    assert_eq!(stats.dbs["b"].polls, 0, "b is not polled");
    assert!(stats.dbs["b"].dormant);
    assert!(!stats.dbs["a"].dormant, "a is idle, not unreachable");
    for db in ["a", "b"] {
        let d = &stats.dbs[db];
        assert_eq!(d.errors, 0, "{db} has no errors");
        assert_ne!(d.status, Status::Error, "{db}");
        let row = h.row("app", db).unwrap();
        assert_eq!(row.error, None, "{db}");
        assert_eq!(row.error_count, 0, "{db}");
        assert_ne!(row.status, Status::Error, "{db}");
    }
    assert_eq!(stats.dbs["a"].status, Status::Live);
    assert!(stats.dbs["b"].last_contact_at.is_none());
    // Not polled again until a wake.
    let polls = stats.dbs["a"].polls;
    std::thread::sleep(Duration::from_secs(2));
    assert_eq!(runner.stats().dbs["a"].polls, polls);
    h.stop(runner);
}

#[test]
fn writes_while_dormant_arrive_after_the_next_wake() {
    let dir = sqlite_dir();
    let h = Harness::new(|| push_source("app", "max_interval_s = 1"));
    let path = dir.path().join("a.db");
    create_db(&path, &["r1", "r2"]);
    let (runner, hub) = h.start_push("app");
    let sdk = h.sdk(&hub, "a", &path, wake_opts());
    wait_for("a live", Duration::from_secs(30), || live(&runner, "a"));
    wait_for("a snapshotted", Duration::from_secs(15), || {
        h.lake_values("app", "a") == source_values(&path)
    });
    h.stop_sdk(sdk);

    insert(&path, &["r3", "r4"]);
    std::thread::sleep(Duration::from_secs(2));
    assert_eq!(h.lake_values("app", "a"), ["r1", "r2"]);

    let sdk = h.sdk(&hub, "a", &path, wake_opts());
    wait_for("writes arrive", Duration::from_secs(10), || {
        h.lake_values("app", "a") == source_values(&path)
    });
    assert!(!dormant(&runner, "a"));
    assert_eq!(runner.stats().dbs["a"].errors, 0);
    h.stop_sdk(sdk);
    h.stop(runner);
}

#[test]
fn uninstall_stops_the_database_and_a_later_wake_installs_it_again() {
    let dir = sqlite_dir();
    let h = Harness::new(|| push_source("app", ""));
    let path = dir.path().join("a.db");
    create_db(&path, &["r1", "r2"]);
    let (runner, hub) = h.start_push("app");
    let sdk = h.sdk(&hub, "a", &path, wake_opts());
    wait_for("a live", Duration::from_secs(30), || live(&runner, "a"));
    wait_for("a snapshotted", Duration::from_secs(15), || {
        h.lake_values("app", "a") == source_values(&path)
    });

    // The SDK's uninstall(): tell the server, then drop the triggers.
    let reply =
        h.rt.block_on(hub.exchange("a", None, false, None, Some(Control::Uninstall)))
            .unwrap();
    assert_eq!(reply, IngestReply::Ok);
    let row = h.row("app", "a").unwrap();
    assert!(!row.installed);
    assert_eq!(row.status, Status::NotInstalled);
    assert_eq!(status(&runner.stats(), "a"), Some(Status::NotInstalled));
    drop_triggers(&path);
    // Unknown databases are answered too.
    let reply =
        h.rt.block_on(hub.exchange("nobody", None, false, None, Some(Control::Uninstall)))
            .unwrap();
    assert_eq!(reply, IngestReply::Ok);

    // Writes while uninstalled are not captured, and no job runs.
    insert(&path, &["r3"]);
    let jobs = sdk.jobs.load(Ordering::SeqCst);
    std::thread::sleep(Duration::from_secs(2));
    assert_eq!(sdk.jobs.load(Ordering::SeqCst), jobs);
    assert_eq!(triggers(&path), 0);
    assert_eq!(h.lake_values("app", "a"), ["r1", "r2"]);
    assert_eq!(h.row("app", "a").unwrap().status, Status::NotInstalled);
    // The unknown database is registered by the next discovery, and the
    // uninstall it asked for holds.
    wait_for("nobody registered", Duration::from_secs(10), || {
        h.row("app", "nobody")
            .is_some_and(|r| r.status == Status::NotInstalled && !r.installed)
    });
    assert_eq!(
        status(&runner.stats(), "nobody"),
        Some(Status::NotInstalled)
    );

    // A later write notice reconnects it: capture again, and the tables
    // that lost their triggers are snapshotted again.
    insert(&path, &["r4"]);
    sdk.wake();
    wait_for("a live again", Duration::from_secs(30), || {
        live(&runner, "a") && h.lake_values("app", "a") == source_values(&path)
    });
    assert!(triggers(&path) > 0);
    let row = h.row("app", "a").unwrap();
    assert!(row.installed);
    assert_eq!(row.status, Status::Live);
    insert(&path, &["r5"]);
    sdk.wake();
    wait_for("writes follow again", Duration::from_secs(10), || {
        h.lake_values("app", "a") == source_values(&path)
    });
    h.stop_sdk(sdk);
    h.stop(runner);
}

#[test]
fn a_recreated_empty_database_is_snapshotted_again() {
    let dir = sqlite_dir();
    let h = Harness::new(|| push_source("app", ""));
    let path = dir.path().join("a.db");
    create_db(&path, &["old1", "old2", "old3"]);
    let (runner, hub) = h.start_push("app");
    let sdk = h.sdk(&hub, "a", &path, wake_opts());
    wait_for("a live", Duration::from_secs(30), || live(&runner, "a"));
    wait_for("a snapshotted", Duration::from_secs(15), || {
        h.lake_values("app", "a") == source_values(&path)
    });
    h.stop_sdk(sdk);

    recreate_db(&path, &["new1", "new2"]);
    let sdk = h.sdk(&hub, "a", &path, wake_opts());
    wait_for(
        "the new database in the lake",
        Duration::from_secs(30),
        || h.lake_values("app", "a") == ["new1", "new2"],
    );
    wait_for("a live", Duration::from_secs(15), || live(&runner, "a"));
    assert!(triggers(&path) > 0);
    insert(&path, &["new3"]);
    sdk.wake();
    wait_for("writes follow", Duration::from_secs(10), || {
        h.lake_values("app", "a") == source_values(&path)
    });
    h.stop_sdk(sdk);
    h.stop(runner);
}

#[test]
fn the_first_contact_sets_the_tenant_and_later_ones_only_warn() {
    let dir = sqlite_dir();
    let h = Harness::new(|| push_source("app", ""));
    let path = dir.path().join("a.db");
    create_db(&path, &["r1"]);
    let (runner, hub) = h.start_push("app");
    let acme = Opts {
        tenant: Some("acme".to_owned()),
        wake: true,
        ..Opts::default()
    };
    let sdk = h.sdk(&hub, "a", &path, acme);
    wait_for("a live", Duration::from_secs(30), || live(&runner, "a"));
    wait_for("a snapshotted", Duration::from_secs(15), || {
        h.lake_values("app", "a") == ["r1"]
    });
    let row = h.row("app", "a").unwrap();
    assert_eq!(row.tenant, "acme");
    assert_eq!(row.warning, None);
    assert_eq!(h.lake_tenants("app", "a"), ["acme"]);
    h.stop_sdk(sdk);
    h.stop(runner);

    // After a restart the SDK gives another tenant: kept, with a warning.
    let (runner, hub) = h.start_push("app");
    let other = Opts {
        tenant: Some("other".to_owned()),
        wake: true,
        ..Opts::default()
    };
    let sdk = h.sdk(&hub, "a", &path, other);
    let expected = "the SDK sent tenant \"other\", the registered tenant is kept";
    wait_for("the warning", Duration::from_secs(15), || {
        h.row("app", "a")
            .is_some_and(|r| r.warning.as_deref() == Some(expected))
    });
    insert(&path, &["r2"]);
    sdk.wake();
    wait_for("writes follow", Duration::from_secs(15), || {
        h.lake_values("app", "a") == ["r1", "r2"]
    });
    assert_eq!(h.row("app", "a").unwrap().tenant, "acme");
    assert_eq!(h.lake_tenants("app", "a"), ["acme"]);
    h.stop_sdk(sdk);
    h.stop(runner);
}

#[test]
fn push_with_fallback_catches_up_without_the_sdk() {
    let dir = sqlite_dir();
    let h = Harness::new(|| {
        push_source(
            "app",
            &format!(
                "max_interval_s = 2\npath = {:?}",
                dir.path().display().to_string()
            ),
        )
    });
    let path = dir.path().join("a.db");
    create_db(&path, &["r1"]);
    let (runner, hub) = h.start_push("app");
    let sdk = h.sdk(&hub, "a", &path, wake_opts());
    wait_for("a live", Duration::from_secs(30), || live(&runner, "a"));
    wait_for("a snapshotted", Duration::from_secs(15), || {
        h.lake_values("app", "a") == ["r1"]
    });
    let stats = runner.stats();
    assert!(stats.push);
    assert!(stats.fallback);
    h.stop_sdk(sdk);

    insert(&path, &["r2", "r3"]);
    wait_for(
        "the fallback poll catches up",
        Duration::from_secs(15),
        || h.lake_values("app", "a") == source_values(&path),
    );
    let d = &runner.stats().dbs["a"];
    assert!(!d.dormant);
    assert_eq!(d.errors, 0);
    h.stop(runner);
}

#[test]
fn wakes_do_not_bypass_the_backoff_of_a_failing_database() {
    let dir = sqlite_dir();
    let h = Harness::new(|| push_source("app", ""));
    let path = dir.path().join("a.db");
    create_db(&path, &["r1"]);
    let (runner, hub) = h.start_push("app");
    let failing = Opts {
        fail: true,
        wake: true,
        ..Opts::default()
    };
    let sdk = h.sdk(&hub, "a", &path, failing);
    wait_for("a failing", Duration::from_secs(30), || {
        runner.stats().dbs.get("a").is_some_and(|d| d.errors >= 1)
    });
    let direct = AtomicUsize::new(0);
    let jobs = || sdk.jobs.load(Ordering::SeqCst) + direct.load(Ordering::SeqCst);
    let before = jobs();
    let start = Instant::now();
    for _ in 0..20 {
        wake_direct(&h, &hub, "a", &direct);
        std::thread::sleep(Duration::from_millis(50));
    }
    let spent = start.elapsed();
    assert!(spent < Duration::from_millis(2500), "wakes took {spent:?}");
    let taken = jobs() - before;
    assert!(taken <= 3, "{taken} jobs for 20 wakes");
    assert_eq!(status(&runner.stats(), "a"), Some(Status::Error));
    assert!(!h.row("app", "a").unwrap().installed);
    h.stop_sdk(sdk);
    h.stop(runner);
}

#[test]
fn a_recreated_poll_database_without_capture_tables_is_restored() {
    let dir = sqlite_dir();
    let h = Harness::new(|| poll_source("src", dir.path()));
    let path = dir.path().join("p.db");
    create_db(&path, &["old1", "old2", "old3"]);
    let runner = h.start("src");
    wait_for("p live", Duration::from_secs(30), || live(&runner, "p"));
    wait_for("p snapshotted", Duration::from_secs(15), || {
        h.lake_values("src", "p") == source_values(&path)
    });

    recreate_db(&path, &["new1", "new2"]);
    wait_for(
        "the new database in the lake",
        Duration::from_secs(30),
        || h.lake_values("src", "p") == ["new1", "new2"],
    );
    wait_for("p live", Duration::from_secs(15), || live(&runner, "p"));
    insert(&path, &["new3"]);
    wait_for("writes follow", Duration::from_secs(10), || {
        h.lake_values("src", "p") == source_values(&path)
    });
    h.stop(runner);
}

#[test]
fn a_dormant_database_of_a_fallback_source_is_polled_again_without_a_wake() {
    let dir = sqlite_dir();
    let h = Harness::new(|| {
        push_source(
            "app",
            &format!(
                "max_interval_s = 2\npath = {:?}",
                dir.path().display().to_string()
            ),
        )
    });
    let path = dir.path().join("a.db");
    create_db(&path, &["r1"]);
    let (runner, hub) = h.start_push("app");
    let sdk = h.sdk(&hub, "a", &path, wake_opts());
    wait_for("a live", Duration::from_secs(30), || live(&runner, "a"));
    wait_for("a snapshotted", Duration::from_secs(15), || {
        h.lake_values("app", "a") == ["r1"]
    });
    h.stop_sdk(sdk);

    // A paused database is unreachable even for the fallback: the next
    // poll finds it paused and the database goes dormant.
    let reply =
        h.rt.block_on(hub.exchange("a", None, false, None, Some(Control::Pause)))
            .unwrap();
    assert_eq!(reply, IngestReply::Ok);
    insert(&path, &["r2", "r3"]);
    wait_for("a dormant", Duration::from_secs(4), || {
        dormant(&runner, "a")
    });

    // The pause expires (pause_ttl_s = 4) and no SDK ever wakes it: the
    // fallback's slow poll picks it up again on its own.
    wait_for("the fallback poll resumes", Duration::from_secs(15), || {
        h.lake_values("app", "a") == source_values(&path)
    });
    let d = &runner.stats().dbs["a"];
    assert!(!d.dormant);
    assert_eq!(d.errors, 0);
    h.stop(runner);
}

/// An uninstall whose request gave up (the SDK was told it failed and kept
/// its triggers) is not applied when the database's turn ends later.
#[test]
fn an_uninstall_the_request_gave_up_on_is_not_applied() {
    let dir = sqlite_dir();
    let h = Harness::new(|| push_source("app", ""));
    let path = dir.path().join("a.db");
    create_db(&path, &["r1"]);
    let (runner, hub) = h.start_push("app");
    let sdk = h.sdk(&hub, "a", &path, wake_opts());
    wait_for("a live", Duration::from_secs(30), || live(&runner, "a"));
    wait_for("a snapshotted", Duration::from_secs(15), || {
        h.lake_values("app", "a") == ["r1"]
    });
    h.stop_sdk(sdk);

    // A request takes the next job and never answers: the turn waits for
    // its result up to job_timeout_s = 5.
    insert(&path, &["r2"]);
    let taken =
        h.rt.block_on(hub.exchange("a", None, true, None, None))
            .unwrap();
    assert!(matches!(taken, IngestReply::Job { .. }), "{taken:?}");
    // The uninstall request gives up meanwhile (as the SDK's timeout does).
    let gave_up = h.rt.block_on(async {
        tokio::time::timeout(
            Duration::from_millis(300),
            hub.exchange("a", None, false, None, Some(Control::Uninstall)),
        )
        .await
    });
    assert!(
        gave_up.is_err(),
        "the uninstall was answered while the turn ran"
    );
    std::thread::sleep(Duration::from_secs(7));
    let row = h.row("app", "a").unwrap();
    assert!(row.installed, "an abandoned uninstall was applied");
    assert_ne!(row.status, Status::NotInstalled);
    h.stop(runner);
}

/// A database whose backoff passed the 10 s a waking request is held is
/// still served by a wake within that hold: a wake waits at most 4 s.
/// Otherwise a wake-only database whose writes come further apart than
/// 10 s would never be served again.
#[test]
fn a_wake_serves_a_database_whose_backoff_is_over_10_s() {
    let dir = sqlite_dir();
    let h = Harness::new(|| push_source("app", ""));
    let path = dir.path().join("a.db");
    create_db(&path, &["r1"]);
    let (runner, hub) = h.start_push("app");
    let failing = Opts {
        fail: true,
        wake: true,
        ..Opts::default()
    };
    let sdk = h.sdk(&hub, "a", &path, failing);
    // Five failures in a row: wake_delay(5) is 16 s.
    wait_for("a failed five times", Duration::from_secs(60), || {
        runner.stats().dbs.get("a").is_some_and(|d| d.errors >= 5)
    });
    h.stop_sdk(sdk);
    std::thread::sleep(Duration::from_millis(500));

    // One waking request, as the SDK sends after a write: it gets the job.
    let start = Instant::now();
    let reply =
        h.rt.block_on(async { hub.exchange("a", None, true, None, None).await });
    let took = start.elapsed();
    let Ok(IngestReply::Job { id, .. }) = reply else {
        panic!("the wake was not served within its hold: {reply:?} after {took:?}");
    };
    assert!(
        took < Duration::from_secs(6),
        "served {took:?} after the wake"
    );
    let failed = JobResult {
        job: id,
        results: None,
        error: Some("the test executor fails every job".to_owned()),
    };
    let hub2 = hub.clone();
    h.rt.spawn(async move {
        let _ = hub2.exchange("a", None, false, Some(failed), None).await;
    });

    // A healthy SDK is served the same way and brings the data in.
    std::thread::sleep(Duration::from_millis(500));
    let sdk = h.sdk(&hub, "a", &path, wake_opts());
    wait_for("a snapshotted", Duration::from_secs(30), || {
        h.lake_values("app", "a") == ["r1"]
    });
    h.stop_sdk(sdk);
    h.stop(runner);
}

/// Wakes do not lift the backoff of a database that keeps failing: with a
/// wake every 500 ms, it is retried at most once per 4 s once its backoff
/// reached that (1 s, 2 s, 4 s, 4 s, ...).
#[test]
fn a_stream_of_wakes_retries_a_failing_database_at_most_every_4_s() {
    let dir = sqlite_dir();
    let h = Harness::new(|| push_source("app", ""));
    let path = dir.path().join("a.db");
    create_db(&path, &["r1"]);
    let (runner, hub) = h.start_push("app");
    let failing = Opts {
        fail: true,
        wake: true,
        ..Opts::default()
    };
    let sdk = h.sdk(&hub, "a", &path, failing);
    let errors = || runner.stats().dbs.get("a").map_or(0, |d| d.errors);
    wait_for("a failing", Duration::from_secs(30), || errors() >= 1);
    let before = errors();
    let start = Instant::now();
    while start.elapsed() < Duration::from_secs(20) {
        sdk.wake();
        std::thread::sleep(Duration::from_millis(500));
    }
    let turns = errors() - before;
    assert!(turns <= 8, "{turns} failed turns in 20 s of wakes");
    h.stop_sdk(sdk);
    h.stop(runner);
}
