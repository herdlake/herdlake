//! Shared helpers for the tests that run the `herdlake` binary: a lake on
//! a throwaway catalog, config files, a background `serve` that is killed
//! when the test ends, writers that change the sources, and the comparison
//! of every source row with the lake.

#![allow(dead_code)]

pub mod iceberg;
pub mod sdk;

use std::fs::File;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Output, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use herdlake_core::config::Config;
use herdlake_ingest::current_sql;
use herdlake_lake::{Catalog, Role, lock, open_lake};
use herdlake_testkit::TestDb;
use tempfile::TempDir;

pub fn bin() -> &'static str {
    env!("CARGO_BIN_EXE_herdlake")
}

/// The source table every test uses.
pub const TABLE_SQL: &str = "CREATE TABLE items (id INTEGER PRIMARY KEY, v TEXT, n INTEGER)";

/// One row of `items`: (db, id, v, n).
pub type Row = (String, i64, Option<String>, Option<i64>);

/// A catalog, a data directory and a config file.
pub struct Lake {
    pub db: TestDb,
    pub dir: TempDir,
    pub config: PathBuf,
}

impl Lake {
    /// `body` is appended after the `[lake]` section: `[ingest]`,
    /// `[maintenance]` and `[[source]]` sections.
    pub fn new(body: &str) -> Self {
        let db = TestDb::new().unwrap();
        let dir = tempfile::Builder::new()
            .prefix("herdlake-test-")
            .tempdir()
            .unwrap();
        let data = dir.path().join("data");
        std::fs::create_dir_all(&data).unwrap();
        let config = dir.path().join("herdlake.toml");
        let lake = format!(
            "[lake]\ncatalog = {:?}\ndata_path = {:?}\n",
            db.url,
            format!("{}/", data.display())
        );
        // Every test serve gets its own free ports, unless the body has a
        // [server] section of its own.
        let ports = if body.contains("[server]") {
            ""
        } else {
            "\n[server]\nlisten = \"127.0.0.1:0\"\npg_listen = \"127.0.0.1:0\"\n"
        };
        std::fs::write(&config, format!("{lake}\n{body}{ports}")).unwrap();
        // The test reads the lake with the lake section only: the sources
        // may reference variables only the binary gets.
        std::fs::write(dir.path().join("lake-only.toml"), lake).unwrap();
        Self { db, dir, config }
    }

    /// The configuration of the lake, without the sources.
    pub fn config(&self) -> Config {
        herdlake_core::load_config(self.dir.path().join("lake-only.toml")).unwrap()
    }

    pub fn log(&self, name: &str) -> PathBuf {
        self.dir.path().join(name)
    }

    /// Runs `herdlake <args> -c <config>`.
    pub fn run(&self, args: &[&str]) -> Output {
        self.run_env(args, &[])
    }

    pub fn run_env(&self, args: &[&str], env: &[(&str, &str)]) -> Output {
        let mut cmd = Command::new(bin());
        cmd.args(args).arg("-c").arg(&self.config);
        for (k, v) in env {
            cmd.env(k, v);
        }
        cmd.output().unwrap()
    }

    pub fn serve(&self, log: &str, env: &[(&str, &str)]) -> Serve {
        Serve::start(&self.config, &self.log(log), env)
    }

    /// Waits until no process holds the writer lock (a killed one keeps
    /// it until PostgreSQL notices the closed connection).
    pub fn wait_lock_free(&self) {
        let start = Instant::now();
        loop {
            match lock(&self.db.url, "default") {
                Ok(g) => {
                    drop(g);
                    return;
                }
                Err(_) => {
                    assert!(
                        start.elapsed() < Duration::from_secs(30),
                        "the writer lock was never released"
                    );
                    std::thread::sleep(Duration::from_millis(100));
                }
            }
        }
    }

    /// Every current `items` row of `source` in the lake, sorted.
    pub fn lake_rows(&self, source: &str) -> Vec<Row> {
        lake_rows(&self.config(), source, "items")
    }
}

pub fn lake_rows(cfg: &Config, source: &str, table: &str) -> Vec<Row> {
    let conn = open_lake(&cfg.lake, Role::Commit).unwrap();
    let Some(layout) = Catalog::new(&conn).layout(source, table).unwrap() else {
        return Vec::new();
    };
    let mut st = conn
        .prepare(&format!(
            "SELECT _hl_db, id, v, n FROM ({}) ORDER BY 1, 2",
            current_sql(&layout)
        ))
        .unwrap();
    st.query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

/// A `herdlake serve` in the background, its stderr in a log file. Killed
/// with SIGKILL when dropped.
pub struct Serve {
    pub child: Option<Child>,
    pub log: PathBuf,
}

impl Serve {
    pub fn start(config: &Path, log: &Path, env: &[(&str, &str)]) -> Self {
        Self::start_args(config, log, &[], env)
    }

    /// `serve -c <config> <args>`.
    pub fn start_args(config: &Path, log: &Path, args: &[&str], env: &[(&str, &str)]) -> Self {
        let out = File::options().create(true).append(true).open(log).unwrap();
        let mut cmd = Command::new(bin());
        cmd.arg("serve")
            .arg("-c")
            .arg(config)
            .args(args)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(out);
        for (k, v) in env {
            cmd.env(k, v);
        }
        Self {
            child: Some(cmd.spawn().unwrap()),
            log: log.to_owned(),
        }
    }

    pub fn log_text(&self) -> String {
        std::fs::read_to_string(&self.log).unwrap_or_default()
    }

    /// The address serve logged it listens on (the last one, when the log
    /// file was shared with an earlier run).
    pub fn listen_addr(&self, timeout: Duration) -> std::net::SocketAddr {
        self.logged_addr("listening on ", timeout)
    }

    /// The address of the Postgres protocol server.
    pub fn pg_addr(&self, timeout: Duration) -> std::net::SocketAddr {
        self.logged_addr("postgres protocol on ", timeout)
    }

    /// The address logged after the last `mark`.
    pub fn logged_addr(&self, mark: &str, timeout: Duration) -> std::net::SocketAddr {
        let start = Instant::now();
        loop {
            let log = self.log_text();
            if let Some(at) = log.rfind(mark) {
                let rest = &log[at + mark.len()..];
                let end = rest
                    .find(|c: char| c.is_whitespace() || c == '"')
                    .unwrap_or(rest.len());
                if let Ok(addr) = rest[..end].parse() {
                    return addr;
                }
            }
            assert!(
                start.elapsed() < timeout,
                "serve did not log {mark:?}; log:\n{log}"
            );
            std::thread::sleep(Duration::from_millis(50));
        }
    }

    pub fn wait_ready(&self, timeout: Duration) {
        let start = Instant::now();
        while !self.log_text().contains("herdlake is serving") {
            assert!(
                start.elapsed() < timeout,
                "serve did not start; log:\n{}",
                self.log_text()
            );
            std::thread::sleep(Duration::from_millis(50));
        }
    }

    /// The exit status once the process ended, `None` after `timeout`.
    pub fn wait_exit(&mut self, timeout: Duration) -> Option<ExitStatus> {
        let start = Instant::now();
        let child = self.child.as_mut()?;
        loop {
            if let Some(s) = child.try_wait().unwrap() {
                self.child = None;
                return Some(s);
            }
            if start.elapsed() >= timeout {
                return None;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
    }

    /// SIGTERM, then waits for a clean exit.
    pub fn stop(mut self) -> ExitStatus {
        let pid = self.child.as_ref().unwrap().id();
        Command::new("kill")
            .args(["-TERM", &pid.to_string()])
            .status()
            .unwrap();
        match self.wait_exit(Duration::from_secs(120)) {
            Some(s) => s,
            None => panic!("serve did not stop; log:\n{}", self.log_text()),
        }
    }

    /// SIGKILL.
    pub fn kill(mut self) {
        if let Some(mut c) = self.child.take() {
            let _ = c.kill();
            let _ = c.wait();
        }
    }
}

impl Drop for Serve {
    fn drop(&mut self) {
        // With HL_KEEP_LOGS set to a folder, a failed test leaves its
        // serve log there (the lake's temporary folder goes away).
        if std::thread::panicking()
            && let Ok(dir) = std::env::var("HL_KEEP_LOGS")
        {
            let n = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos();
            let _ = std::fs::copy(&self.log, format!("{dir}/serve-{n}.log"));
        }
        if let Some(mut c) = self.child.take() {
            let _ = c.kill();
            let _ = c.wait();
        }
    }
}

/// A small deterministic random generator (xorshift).
pub struct Rng(u64);

impl Rng {
    pub fn new(seed: u64) -> Self {
        Self(seed | 1)
    }

    pub fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }

    pub fn below(&mut self, n: u64) -> u64 {
        self.next() % n.max(1)
    }
}

/// SQLite files `<name>.db` in `dir`, each with `rows` rows of `items`.
pub fn sqlite_dbs(dir: &Path, names: &[String], rows: usize) {
    for name in names {
        let conn = rusqlite::Connection::open(dir.join(format!("{name}.db"))).unwrap();
        conn.execute_batch(TABLE_SQL).unwrap();
        let tx = conn.unchecked_transaction().unwrap();
        for i in 0..rows {
            tx.execute(
                "INSERT INTO items (v, n) VALUES (?, ?)",
                rusqlite::params![format!("row {i}"), i as i64],
            )
            .unwrap();
        }
        tx.commit().unwrap();
    }
}

/// One random change of `items`: insert, update or delete, as SQL with
/// the values inlined (for sources reached over HTTP too).
pub fn random_change(rng: &mut Rng, tick: u64) -> String {
    match rng.below(10) {
        0..=4 => format!(
            "INSERT INTO items (v, n) VALUES ('w{tick}', {})",
            rng.below(1_000_000)
        ),
        5..=7 => format!(
            "UPDATE items SET v = 'u{tick}', n = {} WHERE id = (SELECT id FROM items ORDER BY random() LIMIT 1)",
            rng.below(1_000_000)
        ),
        _ => "DELETE FROM items WHERE id = (SELECT id FROM items ORDER BY random() LIMIT 1)"
            .to_owned(),
    }
}

/// Changes the SQLite files of `dir` named in `names` until stopped: a
/// few random changes per transaction, one database at a time.
pub struct Writer {
    stop: Arc<AtomicBool>,
    pub done: Arc<AtomicU64>,
    thread: Option<JoinHandle<()>>,
}

impl Writer {
    pub fn sqlite(dir: &Path, names: &[String], seed: u64, pause: Duration) -> Self {
        let stop = Arc::new(AtomicBool::new(false));
        let done = Arc::new(AtomicU64::new(0));
        let (dir, names) = (dir.to_owned(), names.to_vec());
        let thread = {
            let (stop, done) = (stop.clone(), done.clone());
            std::thread::spawn(move || {
                let mut rng = Rng::new(seed);
                let conns: Vec<rusqlite::Connection> = names
                    .iter()
                    .map(|n| {
                        let c = rusqlite::Connection::open(dir.join(format!("{n}.db"))).unwrap();
                        c.busy_timeout(Duration::from_secs(30)).unwrap();
                        c
                    })
                    .collect();
                let mut tick = 0u64;
                while !stop.load(Ordering::SeqCst) {
                    let conn = &conns[rng.below(conns.len() as u64) as usize];
                    let n = 1 + rng.below(4);
                    let mut sql = String::from("BEGIN IMMEDIATE;");
                    for _ in 0..n {
                        tick += 1;
                        sql += &random_change(&mut rng, tick);
                        sql += ";";
                    }
                    sql += "COMMIT;";
                    if conn.execute_batch(&sql).is_ok() {
                        done.fetch_add(n, Ordering::SeqCst);
                    } else {
                        let _ = conn.execute_batch("ROLLBACK");
                    }
                    std::thread::sleep(pause);
                }
            })
        };
        Self {
            stop,
            done,
            thread: Some(thread),
        }
    }

    pub fn stop(mut self) -> u64 {
        self.stop.store(true, Ordering::SeqCst);
        if let Some(t) = self.thread.take() {
            t.join().unwrap();
        }
        self.done.load(Ordering::SeqCst)
    }
}

impl Drop for Writer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
    }
}

/// Every `items` row of the SQLite files `names` in `dir`, sorted.
pub fn sqlite_rows(dir: &Path, names: &[String]) -> Vec<Row> {
    let mut out = Vec::new();
    for name in names {
        let conn = rusqlite::Connection::open(dir.join(format!("{name}.db"))).unwrap();
        conn.busy_timeout(Duration::from_secs(30)).unwrap();
        let mut st = conn.prepare("SELECT id, v, n FROM items").unwrap();
        let rows = st
            .query_map([], |r| Ok((name.clone(), r.get(0)?, r.get(1)?, r.get(2)?)))
            .unwrap();
        out.extend(rows.map(Result::unwrap));
    }
    out.sort();
    out
}

/// Waits until `lake()` equals `source()`; on timeout, fails with the
/// first difference.
pub fn wait_match(
    what: &str,
    timeout: Duration,
    mut source: impl FnMut() -> Vec<Row>,
    mut lake: impl FnMut() -> Vec<Row>,
) {
    let start = Instant::now();
    loop {
        let (s, l) = (source(), lake());
        if s == l {
            return;
        }
        if start.elapsed() >= timeout {
            let missing: Vec<&Row> = s.iter().filter(|r| !l.contains(r)).take(5).collect();
            let extra: Vec<&Row> = l.iter().filter(|r| !s.contains(r)).take(5).collect();
            panic!(
                "{what}: the lake does not match the source after {timeout:?}: {} source rows, {} lake rows; missing {missing:?}; extra {extra:?}",
                s.len(),
                l.len()
            );
        }
        std::thread::sleep(Duration::from_millis(500));
    }
}

/// Change log rows that appear more than once: (table, db, seq, op, pk).
pub fn duplicate_log_rows(cfg: &Config, source: &str, table: &str) -> Vec<String> {
    let conn = open_lake(&cfg.lake, Role::Commit).unwrap();
    let Some(layout) = Catalog::new(&conn).layout(source, table).unwrap() else {
        return Vec::new();
    };
    let mut st = conn
        .prepare(&format!(
            "SELECT _hl_db || ' ' || _hl_seq || ' ' || op || ' ' || pk || ' x' || count(*) FROM {} \
             WHERE op <> 'reset' GROUP BY _hl_db, _hl_seq, op, pk HAVING count(*) > 1 LIMIT 20",
            layout.log
        ))
        .unwrap();
    st.query_map([], |r| r.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

pub fn names(prefix: &str, n: usize) -> Vec<String> {
    (0..n).map(|i| format!("{prefix}{i:02}")).collect()
}

pub fn sqlite_source(name: &str, dir: &Path, extra: &str) -> String {
    format!(
        "[[source]]\nname = {name:?}\nkind = \"sqlite\"\npath = {:?}\nmatch = \"*\"\n\
         min_interval_ms = 200\nmax_interval_s = 1\ndiscover_interval_s = 2\n{extra}\n",
        dir.display().to_string()
    )
}

/// A `[[source]]` of sqlite databases in push mode. `extra` adds keys,
/// such as `path` (which gives it the fallback poll) or `max_interval_s`.
pub fn push_source(name: &str, extra: &str) -> String {
    format!(
        "[[source]]\nname = {name:?}\nkind = \"sqlite\"\nmode = \"push\"\n\
         min_interval_ms = 100\ndiscover_interval_s = 1\n{extra}\n"
    )
}

/// A `[server]` section on 127.0.0.1:`port` (0 for any free port), with a
/// short hold and a 2 s job timeout.
pub fn server_section(port: u16, token: &str) -> String {
    format!(
        "[server]\nlisten = \"127.0.0.1:{port}\"\npg_listen = \"127.0.0.1:0\"\npush_token = {token:?}\nhold_ms = 500\njob_timeout_s = 2\n"
    )
}

/// A TCP port that was free a moment ago, for a serve that must keep its
/// address across restarts.
pub fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}
