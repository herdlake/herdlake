//! Scheduling: pacing, discovery, deletion marks and isolation of one bad
//! database from the others.

use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use herdlake_core::CaptureLimits;
use herdlake_core::config::{Config, SourceSection};
use herdlake_ingest::{
    Buffer, CommitFeed, Committer, Folder, Layouts, Pacer, RunnerDeps, RunnerHandle, SchemaMap,
    SnapshotWriter, SourceRunner, SourceStats, current_sql,
};
use herdlake_lake::{Catalog, DbRow, Registry, Role, Status, open_lake};
use herdlake_sources::{Client, DbRef, SqliteClient, install};
use herdlake_testkit::{TestDb, sqlite_dir};
use rusqlite::Connection;

#[test]
fn pacing_backs_off_when_idle_and_resets_on_change() {
    let p = Pacer {
        min: Duration::from_secs(1),
        max: Duration::from_secs(300),
    };
    // A change resets the idle count to 0: back to the minimum.
    assert_eq!(p.next_delay(0), Duration::from_secs(1));
    assert_eq!(p.next_delay(1), Duration::from_secs(2));
    assert_eq!(p.next_delay(2), Duration::from_secs(4));
    assert_eq!(p.next_delay(8), Duration::from_secs(256));
    assert_eq!(p.next_delay(9), Duration::from_secs(300));
    assert_eq!(p.next_delay(1000), Duration::from_secs(300));
    assert_eq!(p.next_delay(u32::MAX), Duration::from_secs(300));
}

#[test]
fn effective_period_reports_budget_shortfall() {
    let p = Pacer {
        min: Duration::from_secs(1),
        max: Duration::from_secs(300),
    };
    // 1000 dbs, 0.8 share of 1200 calls per 300 s.
    let period = p.effective_period(1000, 0.8 * 1200.0 / 300.0);
    assert!(
        (period.as_secs_f64() - 312.5).abs() < 0.5,
        "period {period:?}"
    );
    assert!(period > p.max);
    // Enough budget: the minimum.
    assert_eq!(p.effective_period(2, 3.2), Duration::from_secs(1));
    // No budget limit at all (local sources).
    assert_eq!(
        p.effective_period(5000, f64::INFINITY),
        Duration::from_secs(1)
    );
}

/// A lake, its commit thread and the shared pieces runners need.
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
        "[lake]\ncatalog = {catalog:?}\ndata_path = {data_path:?}\ninlining_row_limit = 100000\n\n{sources}"
    );
    let mut f = tempfile::NamedTempFile::new().unwrap();
    std::io::Write::write_all(&mut f, text.as_bytes()).unwrap();
    herdlake_core::load_config(f.path()).unwrap()
}

fn sqlite_source(name: &str, dir: &Path, extra: &str) -> String {
    format!(
        "[[source]]\nname = {name:?}\nkind = \"sqlite\"\npath = {:?}\nmatch = \"*\"\n\
         min_interval_ms = 100\nmax_interval_s = 1\ndiscover_interval_s = 1\n{extra}\n",
        dir.display().to_string()
    )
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

impl Harness {
    /// What a crash and restart does to the ingest: the commit thread,
    /// buffer, committed positions and schema caches are lost and built
    /// again from the lake. Stop the runners first.
    fn restart_pipeline(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        if let Some(t) = self.committer.take() {
            t.join().unwrap();
        }
        let (writer, buffer, feed, schemas, requests, stop, thread) = pipeline(&self.cfg);
        self.writer = writer;
        self.buffer = buffer;
        self.feed = feed;
        self.schemas = schemas;
        self.requests = requests;
        self.stop = stop;
        self.committer = Some(thread);
    }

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
        let runner = SourceRunner::new(&self.source(name), self.deps()).unwrap();
        runner.spawn(self.rt.handle())
    }

    /// A runner whose client is `client` instead of the configured one.
    fn start_with(&self, name: &str, client: Client) -> RunnerHandle {
        let runner = SourceRunner::with_client(&self.source(name), client, self.deps()).unwrap();
        runner.spawn(self.rt.handle())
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

    /// Current lake rows of `db` in `table`; 0 when the table has no lake
    /// tables yet.
    fn lake_rows(&self, source: &str, table: &str, db: &str) -> i64 {
        let conn = open_lake(&self.cfg.lake, Role::Commit).unwrap();
        let Some(layout) = Catalog::new(&conn).layout(source, table).unwrap() else {
            return 0;
        };
        conn.query_row(
            &format!(
                "SELECT count(*) FROM ({}) WHERE _hl_db = ?",
                current_sql(&layout)
            ),
            [db],
            |r| r.get(0),
        )
        .unwrap()
    }

    fn lake_tenants(&self, source: &str, table: &str, db: &str) -> Vec<String> {
        let conn = open_lake(&self.cfg.lake, Role::Commit).unwrap();
        let layout = Catalog::new(&conn).layout(source, table).unwrap().unwrap();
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

/// What Task 11's commit and background threads do, inline: take, prepare,
/// commit (retried on a DuckLake conflict), report the committed positions,
/// fold and swap in finished snapshots.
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

fn create_db(dir: &Path, name: &str, rows: usize) -> DbRef {
    let path = dir.join(format!("{name}.db"));
    let conn = Connection::open(&path).unwrap();
    conn.execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT);")
        .unwrap();
    for i in 0..rows {
        conn.execute("INSERT INTO t (v) VALUES (?)", [format!("row {i}")])
            .unwrap();
    }
    DbRef {
        name: name.to_owned(),
        locator: path.display().to_string(),
    }
}

fn triggers(path: &str) -> i64 {
    Connection::open(path)
        .unwrap()
        .query_row(
            "SELECT count(*) FROM sqlite_master WHERE type = 'trigger' AND name LIKE '\\_herdlake\\_%' ESCAPE '\\'",
            [],
            |r| r.get(0),
        )
        .unwrap()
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

fn all_live(h: &RunnerHandle, dbs: &[&str]) -> bool {
    let s = h.stats();
    dbs.iter().all(|d| status(&s, d) == Some(Status::Live))
}

/// Restores a file's permissions when dropped, also on panic.
struct Perms(PathBuf);

impl Drop for Perms {
    fn drop(&mut self) {
        let _ = std::fs::set_permissions(&self.0, std::fs::Permissions::from_mode(0o644));
    }
}

#[test]
fn a_slow_database_does_not_delay_the_others() {
    let dir = sqlite_dir();
    let h = Harness::new(|| sqlite_source("src", dir.path(), "auto_install = true"));
    let mut names: Vec<String> = (0..20).map(|i| format!("fast{i:02}")).collect();
    names.push("slow".to_owned());
    for n in &names {
        create_db(dir.path(), n, 3);
    }
    let runner = h.start("src");
    let refs: Vec<&str> = names.iter().map(String::as_str).collect();
    wait_for("every database live", Duration::from_secs(60), || {
        all_live(&runner, &refs)
    });
    for n in &names {
        assert_eq!(h.lake_rows("src", "t", n), 3, "{n} snapshotted");
    }

    // Hold a write transaction on "slow": its poll waits for the busy
    // timeout (5 s) and fails.
    let slow = Connection::open(dir.path().join("slow.db")).unwrap();
    slow.execute_batch("BEGIN IMMEDIATE; INSERT INTO t (v) VALUES ('held');")
        .unwrap();
    let locked_at = Instant::now();
    let before = runner.stats();
    wait_for("slow recorded as error", Duration::from_secs(10), || {
        status(&runner.stats(), "slow") == Some(Status::Error)
    });
    let row = h.row("src", "slow").unwrap();
    assert_eq!(row.status, Status::Error);
    assert!(row.error.is_some() && row.error_count >= 1);
    let left = Duration::from_secs(7).saturating_sub(locked_at.elapsed());
    std::thread::sleep(left);
    let after = runner.stats();
    let window = locked_at.elapsed();
    for n in names.iter().filter(|n| *n != "slow") {
        let polls = after.dbs[n].polls - before.dbs[n].polls;
        assert!(polls > 0, "{n} was not polled while slow was locked");
        let period = window / polls as u32;
        assert!(
            period < Duration::from_secs(2),
            "{n}: {polls} polls in {window:?}, period {period:?}"
        );
    }
    slow.execute_batch("ROLLBACK").unwrap();
    drop(slow);

    wait_for("slow recovers", Duration::from_secs(15), || {
        status(&runner.stats(), "slow") == Some(Status::Live)
    });
    let row = h.row("src", "slow").unwrap();
    assert_eq!(row.status, Status::Live);
    assert_eq!(row.error, None);
    h.stop(runner);
}

#[test]
fn new_databases_are_not_installed_unless_auto_install() {
    let plain = sqlite_dir();
    let auto = sqlite_dir();
    let h = Harness::new(|| {
        sqlite_source("plain", plain.path(), "")
            + &sqlite_source("auto", auto.path(), "auto_install = true")
    });
    let a1 = create_db(plain.path(), "a1", 2);
    let b1 = create_db(auto.path(), "b1", 4);
    let p = h.start("plain");
    let a = h.start("auto");

    wait_for("a1 registered", Duration::from_secs(10), || {
        h.row("plain", "a1").is_some()
    });
    let row = h.row("plain", "a1").unwrap();
    assert_eq!(row.status, Status::NotInstalled);
    assert!(!row.installed);
    assert_eq!(row.tenant, "a1");

    // A database created while running is found by the next discovery.
    let a2 = create_db(plain.path(), "a2", 1);
    wait_for("a2 registered", Duration::from_secs(10), || {
        h.row("plain", "a2").is_some()
    });
    assert_eq!(h.row("plain", "a2").unwrap().status, Status::NotInstalled);

    wait_for("b1 live", Duration::from_secs(30), || all_live(&a, &["b1"]));
    let row = h.row("auto", "b1").unwrap();
    assert_eq!(row.status, Status::Live);
    assert!(row.installed);
    assert!(triggers(&b1.locator) > 0);
    assert_eq!(h.lake_rows("auto", "t", "b1"), 4);

    // Not installed: no triggers, never polled, nothing in the lake.
    std::thread::sleep(Duration::from_secs(2));
    assert_eq!(triggers(&a1.locator), 0);
    assert_eq!(triggers(&a2.locator), 0);
    let stats = p.stats();
    assert_eq!(stats.dbs["a1"].polls, 0);
    assert_eq!(stats.dbs["a1"].status, Status::NotInstalled);
    assert_eq!(h.lake_rows("plain", "t", "a1"), 0);

    // Installed from outside (as `herdlake install` does): the runner picks
    // it up and takes the initial snapshot.
    let client = Client::Sqlite(SqliteClient::new(plain.path().into(), "*".to_owned()));
    h.rt.block_on(install(&client, &a1, &CaptureLimits::default()))
        .unwrap();
    let mut row = h.row("plain", "a1").unwrap();
    row.installed = true;
    row.status = Status::Pending;
    h.registry().upsert_db(&row).unwrap();
    wait_for("a1 live", Duration::from_secs(30), || all_live(&p, &["a1"]));
    assert_eq!(h.lake_rows("plain", "t", "a1"), 2);
    assert_eq!(h.row("plain", "a1").unwrap().status, Status::Live);
    assert_eq!(h.row("plain", "a2").unwrap().status, Status::NotInstalled);
    assert_eq!(triggers(&a2.locator), 0);

    // Changes flow once live.
    Connection::open(&a1.locator)
        .unwrap()
        .execute("INSERT INTO t (v) VALUES ('later')", [])
        .unwrap();
    wait_for("a1 change in the lake", Duration::from_secs(15), || {
        h.lake_rows("plain", "t", "a1") == 3
    });
    h.stop(p);
    h.stop(a);
}

#[test]
fn only_a_gone_database_is_marked_deleted() {
    let dir = sqlite_dir();
    let h = Harness::new(|| sqlite_source("src", dir.path(), "auto_install = true"));
    create_db(dir.path(), "keep", 2);
    let gone = create_db(dir.path(), "gone", 3);
    let locked = create_db(dir.path(), "locked", 2);
    let runner = h.start("src");
    wait_for("every database live", Duration::from_secs(30), || {
        all_live(&runner, &["keep", "gone", "locked"])
    });
    assert_eq!(h.lake_rows("src", "t", "gone"), 3);

    std::fs::remove_file(&gone.locator).unwrap();
    wait_for("gone marked deleted", Duration::from_secs(15), || {
        h.row("src", "gone")
            .is_some_and(|r| r.status == Status::Deleted)
    });
    let row = h.row("src", "gone").unwrap();
    assert!(row.deleted_at.is_some());
    // The lake keeps its rows.
    assert_eq!(h.lake_rows("src", "t", "gone"), 3);

    // Unreadable is not gone.
    let guard = Perms(PathBuf::from(&locked.locator));
    std::fs::set_permissions(&locked.locator, std::fs::Permissions::from_mode(0o000)).unwrap();
    wait_for("locked recorded as error", Duration::from_secs(15), || {
        h.row("src", "locked")
            .is_some_and(|r| r.status == Status::Error)
    });
    // Several discoveries and retries later it is still an error, and it
    // was retried with backoff (at most 1 s apart here), not in a loop.
    let before = runner.stats().dbs["locked"].errors;
    std::thread::sleep(Duration::from_secs(3));
    let errors = runner.stats().dbs["locked"].errors - before;
    assert!(errors <= 6, "{errors} failed turns in 3 s");
    let row = h.row("src", "locked").unwrap();
    assert_eq!(row.status, Status::Error);
    assert!(row.deleted_at.is_none());
    assert!(row.error.is_some());

    drop(guard);
    wait_for("locked recovers", Duration::from_secs(15), || {
        h.row("src", "locked")
            .is_some_and(|r| r.status == Status::Live)
    });
    assert_eq!(h.row("src", "locked").unwrap().error, None);
    assert_eq!(h.row("src", "keep").unwrap().status, Status::Live);
    assert_eq!(h.row("src", "gone").unwrap().status, Status::Deleted);
    h.stop(runner);
}

#[test]
fn tenants_come_from_the_mapping_table() {
    let dir = sqlite_dir();
    let h = Harness::new(|| {
        sqlite_source(
            "src",
            dir.path(),
            "auto_install = true\ntenant = { map = \"public.tenant_map\" }",
        )
    });
    {
        let mut pg = postgres::Client::connect(&h.db.url, postgres::NoTls).unwrap();
        pg.batch_execute(
            "CREATE TABLE public.tenant_map (db TEXT, tenant TEXT); \
             INSERT INTO public.tenant_map VALUES ('m1', 'acme');",
        )
        .unwrap();
    }
    create_db(dir.path(), "m1", 2);
    create_db(dir.path(), "m2", 1);
    let runner = h.start("src");
    wait_for("both live", Duration::from_secs(30), || {
        all_live(&runner, &["m1", "m2"])
    });
    let m1 = h.row("src", "m1").unwrap();
    assert_eq!(m1.tenant, "acme");
    assert_eq!(m1.warning, None);
    let m2 = h.row("src", "m2").unwrap();
    assert_eq!(m2.tenant, "m2");
    assert!(m2.warning.is_some(), "a missing mapping is warned about");
    assert_eq!(h.lake_tenants("src", "t", "m1"), vec!["acme".to_owned()]);
    assert_eq!(h.lake_tenants("src", "t", "m2"), vec!["m2".to_owned()]);
    h.stop(runner);
}

#[test]
fn schema_changes_are_handled_while_running() {
    let dir = sqlite_dir();
    let h = Harness::new(|| sqlite_source("src", dir.path(), "auto_install = true"));
    let db = create_db(dir.path(), "s1", 2);
    let runner = h.start("src");
    wait_for("s1 live", Duration::from_secs(30), || {
        all_live(&runner, &["s1"])
    });
    Connection::open(&db.locator)
        .unwrap()
        .execute_batch(
            "ALTER TABLE t ADD COLUMN w TEXT DEFAULT 'd'; \
             CREATE TABLE u (id INTEGER PRIMARY KEY, x TEXT); \
             INSERT INTO u (x) VALUES ('a'), ('b'); \
             INSERT INTO t (v, w) VALUES ('new', 'x');",
        )
        .unwrap();
    wait_for("the new table in the lake", Duration::from_secs(30), || {
        h.lake_rows("src", "u", "s1") == 2 && h.lake_rows("src", "t", "s1") == 3
    });
    wait_for("s1 live again", Duration::from_secs(30), || {
        all_live(&runner, &["s1"])
    });
    h.stop(runner);
}

// ---------------------------------------------------------------------------
// A local stand-in for the D1 REST API, backed by SQLite files, so the D1
// code paths (signature probe, per-database existence check) run without
// the network.

#[derive(Default)]
struct FakeState {
    /// uuid -> (name, file)
    dbs: std::collections::BTreeMap<String, (String, PathBuf)>,
    /// Left out of the database list.
    unlisted: std::collections::BTreeSet<String>,
    /// Every route naming the database answers 404.
    route_404: std::collections::BTreeSet<String>,
    /// `/raw` answers 500.
    failing: std::collections::BTreeSet<String>,
}

struct FakeD1 {
    base: String,
    state: Arc<std::sync::Mutex<FakeState>>,
    stop: Arc<AtomicBool>,
}

impl FakeD1 {
    fn start() -> Self {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let base = format!("http://{}/client/v4", listener.local_addr().unwrap());
        let state = Arc::new(std::sync::Mutex::new(FakeState::default()));
        let stop = Arc::new(AtomicBool::new(false));
        let (st, sp) = (state.clone(), stop.clone());
        std::thread::spawn(move || {
            while !sp.load(Ordering::SeqCst) {
                match listener.accept() {
                    Ok((conn, _)) => {
                        let st = st.clone();
                        std::thread::spawn(move || serve_fake(conn, &st));
                    }
                    Err(_) => std::thread::sleep(Duration::from_millis(2)),
                }
            }
        });
        Self { base, state, stop }
    }

    fn uuid(name: &str) -> String {
        format!("uuid-{name}")
    }

    fn add(&self, name: &str, path: &Path) {
        self.state
            .lock()
            .unwrap()
            .dbs
            .insert(Self::uuid(name), (name.to_owned(), path.to_path_buf()));
    }

    /// Replaces the database called `name` by a new one with another uuid.
    fn recreate(&self, name: &str, uuid: &str, path: &Path) {
        let mut st = self.state.lock().unwrap();
        st.dbs.retain(|_, (n, _)| n != name);
        st.dbs
            .insert(uuid.to_owned(), (name.to_owned(), path.to_path_buf()));
    }

    fn with<T>(&self, f: impl FnOnce(&mut FakeState) -> T) -> T {
        f(&mut self.state.lock().unwrap())
    }

    fn client(&self, account: &str) -> Client {
        let budget = Arc::new(herdlake_sources::ApiBudget::new(
            1_000_000,
            Duration::from_secs(1),
        ));
        Client::D1(
            herdlake_sources::D1Client::new(
                account.to_owned(),
                "test-token".to_owned(),
                "*".to_owned(),
                budget,
            )
            .with_base_url(self.base.clone()),
        )
    }
}

impl Drop for FakeD1 {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
    }
}

fn respond(conn: &mut std::net::TcpStream, status: u16, body: &serde_json::Value) {
    use std::io::Write;
    let body = body.to_string();
    let _ = write!(
        conn,
        "HTTP/1.1 {status} X\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
}

fn serve_fake(mut conn: std::net::TcpStream, state: &std::sync::Mutex<FakeState>) {
    use std::io::Read;
    conn.set_nonblocking(false).unwrap();
    let mut buf = Vec::new();
    let mut chunk = [0u8; 8192];
    let head_end = loop {
        let n = conn.read(&mut chunk).unwrap_or(0);
        if n == 0 {
            return;
        }
        buf.extend_from_slice(&chunk[..n]);
        if let Some(at) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break at + 4;
        }
    };
    let head = String::from_utf8_lossy(&buf[..head_end]).to_string();
    let length: usize = head
        .lines()
        .find_map(|l| {
            let (k, v) = l.split_once(':')?;
            k.eq_ignore_ascii_case("content-length")
                .then(|| v.trim().parse().ok())?
        })
        .unwrap_or(0);
    while buf.len() < head_end + length {
        let n = conn.read(&mut chunk).unwrap_or(0);
        if n == 0 {
            break;
        }
        buf.extend_from_slice(&chunk[..n]);
    }
    let body = &buf[head_end..];
    let mut first = head.lines().next().unwrap_or("").split(' ');
    let (method, target) = (first.next().unwrap_or(""), first.next().unwrap_or(""));
    let Some(at) = target.find("/d1/database") else {
        return respond(
            &mut conn,
            404,
            &serde_json::json!({"success": false, "errors": []}),
        );
    };
    let rest = &target[at + "/d1/database".len()..];
    let not_found =
        serde_json::json!({"success": false, "errors": [{"code": 7404, "message": "not found"}]});
    if rest.is_empty() || rest.starts_with('?') {
        let st = state.lock().unwrap();
        let items: Vec<serde_json::Value> = st
            .dbs
            .iter()
            .filter(|(u, _)| !st.unlisted.contains(*u))
            .map(|(u, (n, _))| serde_json::json!({"uuid": u, "name": n}))
            .collect();
        return respond(
            &mut conn,
            200,
            &serde_json::json!({"success": true, "result": items, "result_info": {"total_pages": 1}}),
        );
    }
    let path = rest.trim_start_matches('/');
    let (uuid, raw) = match path.strip_suffix("/raw") {
        Some(u) => (u.to_owned(), true),
        None => (path.to_owned(), false),
    };
    let (file, failing) = {
        let st = state.lock().unwrap();
        if st.route_404.contains(&uuid) {
            drop(st);
            return respond(&mut conn, 404, &not_found);
        }
        match st.dbs.get(&uuid) {
            Some((_, f)) => (f.clone(), st.failing.contains(&uuid)),
            None => {
                drop(st);
                return respond(&mut conn, 404, &not_found);
            }
        }
    };
    if !file.exists() {
        return respond(&mut conn, 404, &not_found);
    }
    if !raw {
        return respond(
            &mut conn,
            200,
            &serde_json::json!({"success": true, "result": {"uuid": uuid}}),
        );
    }
    if method != "POST" || failing {
        return respond(
            &mut conn,
            500,
            &serde_json::json!({"success": false, "errors": [{"code": 7000, "message": "internal"}]}),
        );
    }
    let req: serde_json::Value = serde_json::from_slice(body).unwrap_or_default();
    let stmts: Vec<String> = req["batch"]
        .as_array()
        .map(|a| {
            a.iter()
                .filter_map(|s| s["sql"].as_str().map(str::to_owned))
                .collect()
        })
        .unwrap_or_default();
    match run_fake_batch(&file, &stmts) {
        Ok(results) => respond(
            &mut conn,
            200,
            &serde_json::json!({"success": true, "result": results}),
        ),
        Err(m) => respond(
            &mut conn,
            400,
            &serde_json::json!({"success": false, "errors": [{"code": 7500, "message": m}]}),
        ),
    }
}

fn run_fake_batch(file: &Path, stmts: &[String]) -> Result<Vec<serde_json::Value>, String> {
    use rusqlite::types::ValueRef;
    let conn = Connection::open(file).map_err(|e| e.to_string())?;
    conn.busy_timeout(Duration::from_secs(5)).unwrap();
    conn.execute_batch("BEGIN IMMEDIATE")
        .map_err(|e| e.to_string())?;
    let mut out = Vec::new();
    for sql in stmts {
        let run = || -> rusqlite::Result<serde_json::Value> {
            let mut st = conn.prepare(sql)?;
            let columns: Vec<String> = st.column_names().map(str::to_owned).collect();
            let n = columns.len();
            let mut rows = Vec::new();
            let mut q = st.query([])?;
            while let Some(r) = q.next()? {
                let row: Vec<serde_json::Value> = (0..n)
                    .map(|i| match r.get_ref(i).unwrap() {
                        ValueRef::Null => serde_json::Value::Null,
                        ValueRef::Integer(v) => serde_json::json!(v),
                        ValueRef::Real(v) => serde_json::json!(v),
                        ValueRef::Text(t) => serde_json::json!(String::from_utf8_lossy(t)),
                        ValueRef::Blob(b) => serde_json::json!(b),
                    })
                    .collect();
                rows.push(row);
            }
            Ok(serde_json::json!({"success": true, "results": {"columns": columns, "rows": rows}}))
        };
        match run() {
            Ok(v) => out.push(v),
            Err(e) => {
                let _ = conn.execute_batch("ROLLBACK");
                return Err(e.to_string());
            }
        }
    }
    conn.execute_batch("COMMIT").map_err(|e| e.to_string())?;
    Ok(out)
}

fn d1_source(name: &str, extra: &str) -> String {
    format!(
        "[[source]]\nname = {name:?}\nkind = \"d1\"\naccount_id = \"acct-{name}\"\napi_token = \"t\"\n\
         match = \"*\"\nauto_install = true\nmin_interval_ms = 100\nmax_interval_s = 1\n\
         discover_interval_s = 1\n{extra}\n"
    )
}

#[test]
fn a_failing_database_backs_off_even_when_its_schema_check_is_due() {
    let dir = sqlite_dir();
    let fake = FakeD1::start();
    let h = Harness::new(|| d1_source("d1", "schema_check_interval_s = 1"));
    let good = create_db(dir.path(), "good", 2);
    let bad = create_db(dir.path(), "bad", 2);
    fake.add("good", Path::new(&good.locator));
    fake.add("bad", Path::new(&bad.locator));
    let runner = h.start_with("d1", fake.client("acct-d1"));
    wait_for("both live", Duration::from_secs(30), || {
        all_live(&runner, &["good", "bad"])
    });
    fake.with(|s| s.failing.insert(FakeD1::uuid("bad")));
    wait_for("bad fails", Duration::from_secs(10), || {
        status(&runner.stats(), "bad") == Some(Status::Error)
    });
    // Past the check interval, failing all along.
    std::thread::sleep(Duration::from_secs(2));
    let before = runner.stats().dbs["bad"].errors;
    std::thread::sleep(Duration::from_secs(5));
    let errors = runner.stats().dbs["bad"].errors - before;
    // Backoff tops out at max_interval_s = 1 s: about 5 failures in 5 s.
    assert!(errors <= 8, "{errors} failed turns in 5 s");
    assert_eq!(status(&runner.stats(), "good"), Some(Status::Live));
    fake.with(|s| s.failing.clear());
    wait_for("bad recovers", Duration::from_secs(15), || {
        status(&runner.stats(), "bad") == Some(Status::Live)
    });
    h.stop(runner);
}

#[test]
fn the_periodic_schema_check_runs_for_signature_sources_only() {
    let dir = sqlite_dir();
    let local = sqlite_dir();
    let fake = FakeD1::start();
    let h = Harness::new(|| {
        d1_source("d1", "schema_check_interval_s = 1")
            + &sqlite_source(
                "files",
                local.path(),
                "auto_install = true\nschema_check_interval_s = 1",
            )
    });
    let db = create_db(dir.path(), "r1", 3);
    fake.add("r1", Path::new(&db.locator));
    create_db(local.path(), "l1", 1);
    let d1 = h.start_with("d1", fake.client("acct-d1"));
    let files = h.start("files");
    wait_for("both live", Duration::from_secs(30), || {
        all_live(&d1, &["r1"]) && all_live(&files, &["l1"])
    });
    // Same object count and same total length of the schema text: the
    // signature probe cannot see it, only the full read can.
    Connection::open(&db.locator)
        .unwrap()
        .execute_batch("ALTER TABLE t RENAME COLUMN v TO w;")
        .unwrap();
    wait_for(
        "the renamed column in the lake",
        Duration::from_secs(30),
        || {
            let conn = open_lake(&h.cfg.lake, Role::Commit).unwrap();
            let layout = Catalog::new(&conn).layout("d1", "t").unwrap().unwrap();
            layout.columns.iter().any(|c| c.source == "w")
                && h.lake_rows("d1", "t", "r1") == 3
                && conn
                    .query_row(
                        &format!(
                            "SELECT count(*) FROM ({}) WHERE _hl_db = 'r1' AND w IS NOT NULL",
                            current_sql(&layout)
                        ),
                        [],
                        |r| r.get::<_, i64>(0),
                    )
                    .unwrap()
                    == 3
        },
    );
    assert!(d1.stats().dbs["r1"].schema_checks > 0);
    std::thread::sleep(Duration::from_millis(1500));
    assert_eq!(files.stats().dbs["l1"].schema_checks, 0);
    h.stop(d1);
    h.stop(files);
}

#[test]
fn a_listed_database_is_never_deleted_on_a_route_404() {
    let dir = sqlite_dir();
    let fake = FakeD1::start();
    let h = Harness::new(|| d1_source("d1", ""));
    let db = create_db(dir.path(), "x", 2);
    fake.add("x", Path::new(&db.locator));
    let runner = h.start_with("d1", fake.client("acct-d1"));
    wait_for("x live", Duration::from_secs(30), || {
        all_live(&runner, &["x"])
    });
    // Every per-database route says 404, the list still has it.
    fake.with(|s| s.route_404.insert(FakeD1::uuid("x")));
    // Watched all along: never deleted, never registered again as new.
    let watch = |h: &Harness| {
        let row = h.row("d1", "x").unwrap();
        assert_ne!(row.status, Status::Deleted, "deleted while listed");
        assert!(row.installed, "registered again as a new database");
        assert!(row.deleted_at.is_none());
        row
    };
    wait_for("x recorded as error", Duration::from_secs(10), || {
        watch(&h).status == Status::Error
    });
    let until = Instant::now() + Duration::from_secs(4);
    while Instant::now() < until {
        assert_eq!(watch(&h).status, Status::Error);
        std::thread::sleep(Duration::from_millis(50));
    }
    // Gone from the list as well: now it is deleted, the lake keeps it.
    fake.with(|s| s.unlisted.insert(FakeD1::uuid("x")));
    wait_for("x deleted", Duration::from_secs(10), || {
        h.row("d1", "x")
            .is_some_and(|r| r.status == Status::Deleted)
    });
    assert_eq!(h.lake_rows("d1", "t", "x"), 2);
    h.stop(runner);
}

#[test]
fn a_deleted_database_that_reappears_resumes_as_installed() {
    let dir = sqlite_dir();
    let h = Harness::new(|| sqlite_source("src", dir.path(), ""));
    let db = create_db(dir.path(), "back", 2);
    let client = Client::Sqlite(SqliteClient::new(dir.path().into(), "*".to_owned()));
    h.rt.block_on(install(&client, &db, &CaptureLimits::default()))
        .unwrap();
    h.registry()
        .upsert_db(&DbRow {
            source: "src".to_owned(),
            db: "back".to_owned(),
            tenant: "t-custom".to_owned(),
            locator: db.locator.clone(),
            status: Status::Pending,
            installed: true,
            last_change_at: None,
            last_poll_at: None,
            error: None,
            error_count: 0,
            deleted_at: None,
            warning: None,
        })
        .unwrap();
    let runner = h.start("src");
    wait_for("back live", Duration::from_secs(30), || {
        all_live(&runner, &["back"])
    });
    let saved = dir.path().join("saved.bak");
    std::fs::rename(&db.locator, &saved).unwrap();
    wait_for("back deleted", Duration::from_secs(15), || {
        h.row("src", "back")
            .is_some_and(|r| r.status == Status::Deleted)
    });
    std::fs::rename(&saved, &db.locator).unwrap();
    wait_for("back live again", Duration::from_secs(30), || {
        h.row("src", "back")
            .is_some_and(|r| r.status == Status::Live)
    });
    let row = h.row("src", "back").unwrap();
    assert!(row.installed);
    assert_eq!(row.tenant, "t-custom");
    assert!(row.deleted_at.is_none());
    Connection::open(&db.locator)
        .unwrap()
        .execute("INSERT INTO t (v) VALUES ('after')", [])
        .unwrap();
    wait_for(
        "the change after coming back",
        Duration::from_secs(15),
        || h.lake_rows("src", "t", "back") == 3,
    );
    h.stop(runner);
}

#[test]
fn a_schema_change_seen_by_a_snapshot_page_restarts_the_snapshot() {
    let dir = sqlite_dir();
    // One row per page and rare polls: the snapshot's own page read sees
    // the change before any poll does.
    let h = Harness::new(|| {
        "[ingest]\nsnapshot_page_rows = 1\n\n".to_owned()
            + &format!(
                "[[source]]\nname = \"src\"\nkind = \"sqlite\"\npath = {:?}\nmatch = \"*\"\n\
                 auto_install = true\nmin_interval_ms = 30000\nmax_interval_s = 30\ndiscover_interval_s = 1\n",
                dir.path().display().to_string()
            )
    });
    let db = create_db(dir.path(), "big", 400);
    let runner = h.start("src");
    wait_for("snapshot running", Duration::from_secs(30), || {
        status(&runner.stats(), "big") == Some(Status::Snapshotting)
    });
    std::thread::sleep(Duration::from_millis(300));
    // A column added and capture installed again from outside: a new
    // schema version, which the next page read notices before any poll.
    Connection::open(&db.locator)
        .unwrap()
        .execute_batch("ALTER TABLE t ADD COLUMN extra TEXT;")
        .unwrap();
    let client = Client::Sqlite(SqliteClient::new(dir.path().into(), "*".to_owned()));
    h.rt.block_on(install(&client, &db, &CaptureLimits::default()))
        .unwrap();
    wait_for("big live", Duration::from_secs(120), || {
        all_live(&runner, &["big"])
    });
    assert!(runner.stats().dbs["big"].snapshot_schema_restarts >= 1);
    assert_eq!(h.lake_rows("src", "t", "big"), 400);
    h.stop(runner);
}

#[test]
fn an_unfinished_snapshot_is_resumed_without_a_position() {
    let dir = sqlite_dir();
    let h = Harness::new(|| sqlite_source("src", dir.path(), "auto_install = true"));
    let db = create_db(dir.path(), "res", 3);
    // Start a whole-database snapshot by hand, then lose the position.
    let client = Client::Sqlite(SqliteClient::new(dir.path().into(), "*".to_owned()));
    let mut st = herdlake_ingest::DbState {
        key: (Arc::from("src"), Arc::from("res")),
        tenant: Arc::from("res"),
        db: db.clone(),
        read: 0,
        confirmed: None,
        pruned: 0,
        schema: Arc::new(herdlake_ingest::SchemaCache::new()),
        more: false,
        pushed_bytes: 0,
    };
    let job =
        h.rt.block_on(herdlake_ingest::start_snapshot(
            &client,
            &mut st,
            herdlake_ingest::SnapshotReason::Initial,
            None,
            &h.writer,
            &h.buffer,
        ))
        .unwrap();
    assert_eq!(job.generation, 1);
    let lake = open_lake(&h.cfg.lake, Role::Commit).unwrap();
    lake.execute("DELETE FROM lake._herdlake.offsets WHERE db = 'res'", [])
        .unwrap();
    let runner = h.start("src");
    wait_for("res live", Duration::from_secs(30), || {
        all_live(&runner, &["res"])
    });
    let generation: i64 = lake
        .query_row(
            "SELECT max(gen) FROM lake._herdlake.snapshots WHERE db = 'res'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(generation, 1, "the unfinished snapshot was resumed");
    assert_eq!(h.lake_rows("src", "t", "res"), 3);
    h.stop(runner);
}

#[test]
fn a_database_recreated_under_the_same_name_is_synced_from_the_new_one() {
    let dir = sqlite_dir();
    let fake = FakeD1::start();
    let h = Harness::new(|| d1_source("d1", "tenant = { map = \"public.tmap\" }"));
    {
        let mut pg = postgres::Client::connect(&h.db.url, postgres::NoTls).unwrap();
        pg.batch_execute(
            "CREATE TABLE public.tmap (db TEXT, tenant TEXT); INSERT INTO public.tmap VALUES ('re', 'acme');",
        )
        .unwrap();
    }
    let old = create_db(dir.path(), "re_old", 5);
    fake.add("re", Path::new(&old.locator));
    let runner = h.start_with("d1", fake.client("acct-d1"));
    wait_for("re live", Duration::from_secs(30), || {
        all_live(&runner, &["re"])
    });
    assert_eq!(h.lake_rows("d1", "t", "re"), 5);

    // Deleted and created again under the same name: a new uuid, other rows,
    // no capture installed.
    let new = create_db(dir.path(), "re_new", 2);
    fake.recreate("re", "uuid-re-second", Path::new(&new.locator));
    std::fs::remove_file(&old.locator).unwrap();
    wait_for(
        "re synced from the new database",
        Duration::from_secs(40),
        || {
            h.row("d1", "re")
                .is_some_and(|r| r.locator == "uuid-re-second" && r.status == Status::Live)
                && h.lake_rows("d1", "t", "re") == 2
        },
    );
    let row = h.row("d1", "re").unwrap();
    assert!(row.installed);
    assert_eq!(row.tenant, "acme");
    assert!(
        triggers(&new.locator) > 0,
        "capture installed on the new database"
    );

    Connection::open(&new.locator)
        .unwrap()
        .execute_batch("INSERT INTO t (v) VALUES ('n1'), ('n2'); DELETE FROM t WHERE id = 1;")
        .unwrap();
    wait_for(
        "writes on the new database reach the lake",
        Duration::from_secs(20),
        || h.lake_rows("d1", "t", "re") == 3,
    );
    let conn = open_lake(&h.cfg.lake, Role::Commit).unwrap();
    let layout = Catalog::new(&conn).layout("d1", "t").unwrap().unwrap();
    let mut st = conn
        .prepare(&format!(
            "SELECT v FROM ({}) WHERE _hl_db = 're' ORDER BY v",
            current_sql(&layout)
        ))
        .unwrap();
    let lake: Vec<String> = st
        .query_map([], |r| r.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    let src: Vec<String> = Connection::open(&new.locator)
        .unwrap()
        .prepare("SELECT v FROM t ORDER BY v")
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(lake, src);
    h.stop(runner);
}

#[test]
fn a_restart_after_a_persisted_revive_snapshots_the_new_database() {
    let dir = sqlite_dir();
    let fake = FakeD1::start();
    let mut h = Harness::new(|| d1_source("d1", ""));
    let old = create_db(dir.path(), "re_old", 5);
    fake.add("re", Path::new(&old.locator));
    let runner = h.start_with("d1", fake.client("acct-d1"));
    wait_for("re live", Duration::from_secs(30), || {
        all_live(&runner, &["re"])
    });
    // Changes on the old database move its position to seq 3.
    Connection::open(&old.locator)
        .unwrap()
        .execute_batch("INSERT INTO t (v) VALUES ('o1'), ('o2'), ('o3');")
        .unwrap();
    wait_for("old changes committed", Duration::from_secs(20), || {
        h.lake_rows("d1", "t", "re") == 8
    });
    h.stop(runner);
    h.restart_pipeline();

    // The crash: the revive (new uuid) reached the registry, the snapshot
    // start did not. The lake still has the old position, with an empty
    // nonce so nothing would notice the other sequence space.
    let new = create_db(dir.path(), "re_new", 2);
    fake.recreate("re", "uuid-re-second", Path::new(&new.locator));
    std::fs::remove_file(&old.locator).unwrap();
    let mut row = h.row("d1", "re").unwrap();
    row.locator = "uuid-re-second".to_owned();
    row.status = Status::Pending;
    h.registry().upsert_db(&row).unwrap();
    let lake = open_lake(&h.cfg.lake, Role::Commit).unwrap();
    // The position as an older lake stored it: one offsets row, no nonce,
    // above every logged batch.
    let old_pos = herdlake_ingest::lake_offset(&lake, "d1", "re")
        .unwrap()
        .unwrap();
    lake.execute(
        "UPDATE lake._herdlake.offsets SET seq = ?, nonce = NULL, \
         batch = (SELECT coalesce(max(batch), 0) FROM lake._herdlake.offset_log) WHERE db = 're'",
        [old_pos.seq],
    )
    .unwrap();
    assert_eq!(
        herdlake_ingest::lake_offset(&lake, "d1", "re")
            .unwrap()
            .unwrap()
            .nonce,
        ""
    );
    assert_eq!(
        lake.query_row(
            "SELECT count(*) FROM lake._herdlake.snapshots WHERE db = 're' AND status IN ('running', 'done')",
            [],
            |r| r.get::<_, i64>(0)
        )
        .unwrap(),
        0
    );

    let runner = h.start_with("d1", fake.client("acct-d1"));
    wait_for(
        "capture on the new database",
        Duration::from_secs(20),
        || triggers(&new.locator) > 0,
    );
    wait_for("re live again", Duration::from_secs(30), || {
        std::thread::sleep(Duration::from_millis(500));
        all_live(&runner, &["re"])
    });
    // Logged at seq 1 on the new database, below the old position, after
    // any snapshot: only polling can bring it.
    Connection::open(&new.locator)
        .unwrap()
        .execute("INSERT INTO t (v) VALUES ('n1')", [])
        .unwrap();
    let source_values = || -> Vec<String> {
        Connection::open(&new.locator)
            .unwrap()
            .prepare("SELECT v FROM t ORDER BY v")
            .unwrap()
            .query_map([], |r| r.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap()
    };
    let lake_values = || -> Vec<String> {
        let conn = open_lake(&h.cfg.lake, Role::Commit).unwrap();
        let layout = Catalog::new(&conn).layout("d1", "t").unwrap().unwrap();
        conn.prepare(&format!(
            "SELECT v FROM ({}) WHERE _hl_db = 're' ORDER BY v",
            current_sql(&layout)
        ))
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
    };
    wait_for(
        "the lake equals the new database",
        Duration::from_secs(40),
        || all_live(&runner, &["re"]) && lake_values() == source_values(),
    );
    assert_eq!(lake_values().len(), 3);
    // Set by the snapshot start, kept by the commits since.
    let stored =
        herdlake_ingest::lake_offset(&open_lake(&h.cfg.lake, Role::Commit).unwrap(), "d1", "re")
            .unwrap()
            .unwrap();
    assert_eq!(stored.locator.as_deref(), Some("uuid-re-second"));
    assert!(stored.seq >= 1, "a commit moved the position");
    h.stop(runner);
}

#[test]
fn a_position_from_an_older_lake_is_trusted_and_tied_to_the_database() {
    let dir = sqlite_dir();
    let a = create_db(dir.path(), "older", 4);
    let mut h = Harness::new(|| sqlite_source("lite", dir.path(), "auto_install = true"));
    let runner = h.start("lite");
    wait_for("older live", Duration::from_secs(30), || {
        all_live(&runner, &["older"])
    });
    Connection::open(&a.locator)
        .unwrap()
        .execute("INSERT INTO t (v) VALUES ('x')", [])
        .unwrap();
    wait_for("change committed", Duration::from_secs(20), || {
        h.lake_rows("lite", "t", "older") == 5
    });
    h.stop(runner);
    h.restart_pipeline();
    let lake = open_lake(&h.cfg.lake, Role::Commit).unwrap();
    lake.execute("UPDATE lake._herdlake.offsets SET locator = NULL", [])
        .unwrap();
    let snapshots = |lake: &duckdb::Connection| -> i64 {
        lake.query_row("SELECT count(*) FROM lake._herdlake.snapshots", [], |r| {
            r.get(0)
        })
        .unwrap()
    };
    let before = snapshots(&lake);

    let runner = h.start("lite");
    Connection::open(&a.locator)
        .unwrap()
        .execute("INSERT INTO t (v) VALUES ('y')", [])
        .unwrap();
    wait_for(
        "change committed after restart",
        Duration::from_secs(20),
        || h.lake_rows("lite", "t", "older") == 6,
    );
    h.stop(runner);
    let lake = open_lake(&h.cfg.lake, Role::Commit).unwrap();
    assert_eq!(snapshots(&lake), before, "no new snapshot");
    let stored = herdlake_ingest::lake_offset(&lake, "lite", "older")
        .unwrap()
        .unwrap();
    assert_eq!(stored.locator.as_deref(), Some(a.locator.as_str()));
}

/// The snapshot rows of `db`, as (gen, status), oldest first.
fn snapshot_rows(h: &Harness, db: &str) -> Vec<(i64, String)> {
    let conn = open_lake(&h.cfg.lake, Role::Commit).unwrap();
    let mut st = conn
        .prepare("SELECT gen, status FROM lake._herdlake.snapshots WHERE db = ? ORDER BY gen")
        .unwrap();
    st.query_map([db], |r| Ok((r.get(0)?, r.get(1)?)))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

/// What `herdlake sync` does: a `requested` row, then the request handed
/// to the runner (serve finds the row and hands it over). The runner
/// snapshots the database again and settles the row; a request it already
/// served is not served twice.
#[test]
fn a_requested_snapshot_is_taken_and_its_row_settled() {
    let dir = sqlite_dir();
    let h = Harness::new(|| sqlite_source("src", dir.path(), "auto_install = true"));
    create_db(dir.path(), "d1", 5);
    create_db(dir.path(), "d2", 5);
    let runner = h.start("src");
    wait_for("both live", Duration::from_secs(60), || {
        all_live(&runner, &["d1", "d2"]) && h.lake_rows("src", "t", "d1") == 5
    });
    assert_eq!(snapshot_rows(&h, "d1"), vec![(1, "finished".to_owned())]);

    // Drift the lake: remove d1's rows behind the runner's back.
    let conn = open_lake(&h.cfg.lake, Role::Commit).unwrap();
    conn.execute("DELETE FROM lake.\"src\".\"t\" WHERE _hl_db = 'd1'", [])
        .unwrap();
    conn.execute(
        "INSERT INTO lake._herdlake.snapshots (source, db, gen, tables, start_seq, progress, status) \
         VALUES ('src', 'd1', 2, NULL, NULL, NULL, 'requested')",
        [],
    )
    .unwrap();
    assert_eq!(h.lake_rows("src", "t", "d1"), 0);
    runner.inbox().request("d1", 2, None);

    wait_for("d1 snapshotted again", Duration::from_secs(60), || {
        h.lake_rows("src", "t", "d1") == 5
            && snapshot_rows(&h, "d1").iter().all(|(_, s)| s == "finished")
    });
    let rows = snapshot_rows(&h, "d1");
    assert!(rows.len() == 2 && rows[1].0 > 2, "{rows:?}");
    // Handing the same request over again does nothing.
    runner.inbox().request("d1", 2, None);
    std::thread::sleep(Duration::from_secs(2));
    assert_eq!(snapshot_rows(&h, "d1"), rows);
    // d2 was left alone.
    assert_eq!(snapshot_rows(&h, "d2"), vec![(1, "finished".to_owned())]);
    h.stop(runner);
}

/// A request for a database that is not installed cannot be served: its
/// row goes away, so it does not hold back the stage purge forever.
#[test]
fn a_request_for_a_database_that_is_not_installed_is_dropped_with_its_row() {
    let dir = sqlite_dir();
    let h = Harness::new(|| sqlite_source("src", dir.path(), ""));
    create_db(dir.path(), "d1", 2);
    let runner = h.start("src");
    wait_for("d1 registered", Duration::from_secs(10), || {
        status(&runner.stats(), "d1") == Some(Status::NotInstalled)
    });
    let conn = open_lake(&h.cfg.lake, Role::Commit).unwrap();
    conn.execute(
        "INSERT INTO lake._herdlake.snapshots (source, db, gen, tables, start_seq, progress, status) \
         VALUES ('src', 'd1', 1, NULL, NULL, NULL, 'requested')",
        [],
    )
    .unwrap();
    runner.inbox().request("d1", 1, None);
    wait_for("the request row removed", Duration::from_secs(10), || {
        snapshot_rows(&h, "d1").is_empty()
    });
    h.stop(runner);
}
