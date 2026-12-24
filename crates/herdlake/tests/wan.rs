//! `serve` with a catalog database that is far away.

mod common;
use common::*;
use herdlake_lake::{Role, open_lake};
use herdlake_testkit::PgTap;
use std::path::Path;
use std::time::{Duration, Instant};

const RTT: Duration = Duration::from_millis(47);
const WAIT: Duration = Duration::from_secs(180);
const TOKEN: &str = "wan-query-token-0123456789";
const PUSH: &str = "wan-push-token-0123456789";
const ADMIN: &str = "wan-admin-token-0123456789";

/// A database with `tables` tables of one row each.
fn source_db(dir: &Path, db: usize, tables: usize) {
    let c = rusqlite::Connection::open(dir.join(format!("db{db:02}.db"))).unwrap();
    for i in 0..tables {
        c.execute_batch(&format!(
            "CREATE TABLE t{i} (id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t{i} (v) VALUES ('a');"
        ))
        .unwrap();
    }
}

struct Site {
    dir: tempfile::TempDir,
    lake: Lake,
    port: u16,
    dbs: usize,
}

impl Site {
    /// Adds a row to `t0` of every database.
    fn insert(&self) {
        for db in 0..self.dbs {
            let file = self.dir.path().join(format!("db{db:02}.db"));
            let c = rusqlite::Connection::open(file).unwrap();
            c.execute_batch("INSERT INTO t0 (v) VALUES ('b')").unwrap();
        }
    }

    /// A lake whose first snapshot is in, with `serve` stopped.
    fn new(tables: usize) -> Self {
        Self::with(1, tables, "")
    }

    /// The stop round is off, so a stop's time is the stop alone; see
    /// [`a_stop_round_keeps_to_its_budget_over_a_far_catalog`].
    fn with(dbs: usize, tables: usize, extra: &str) -> Self {
        Self::with_maintenance(dbs, tables, extra, "stop_round_after_s = 0")
    }

    fn with_maintenance(dbs: usize, tables: usize, extra: &str, maintenance: &str) -> Self {
        let dir = herdlake_testkit::sqlite_dir();
        for db in 0..dbs {
            source_db(dir.path(), db, tables);
        }
        let (port, pg) = (free_port(), free_port());
        let lake = Lake::new(&format!(
            "[server]\nlisten = \"127.0.0.1:{port}\"\npg_listen = \"127.0.0.1:{pg}\"\nquery_token = \"{TOKEN}\"\n{extra}\n[maintenance]\n{maintenance}\n\n{}",
            sqlite_source("files", dir.path(), "auto_install = true")
        ));
        let site = Self {
            dir,
            lake,
            port,
            dbs,
        };
        let serve = site.lake.serve("setup", &[]);
        let start = Instant::now();
        while site.settled(tables) != Some(true) {
            assert!(start.elapsed() < WAIT, "no snapshot:\n{}", serve.log_text());
            std::thread::sleep(Duration::from_millis(500));
        }
        assert!(serve.stop().success());
        site
    }

    fn settled(&self, tables: usize) -> Option<bool> {
        let conn = open_lake(&self.lake.config().lake, Role::Query).ok()?;
        let n = |sql: &str| conn.query_row(sql, [], |r| r.get::<_, i64>(0)).ok();
        let last = n(&format!("SELECT count(*) FROM lake.files.t{}", tables - 1))?;
        let open = n(
            "SELECT count(*) FROM lake._herdlake.snapshots WHERE status IN ('requested', 'running', 'done')",
        )?;
        Some(last == self.dbs as i64 && open == 0)
    }

    /// Sends the catalog traffic of later starts through `tap`.
    fn through(&self, tap: &PgTap) {
        let text = std::fs::read_to_string(&self.lake.config).unwrap();
        std::fs::write(&self.lake.config, text.replace(&self.lake.db.url, &tap.url)).unwrap();
    }

    fn count(&self, table: &str) -> Result<i64, String> {
        let body = serde_json::json!({ "sql": format!("SELECT count(*) FROM files.{table}") });
        let r = reqwest::blocking::Client::new()
            .post(format!("http://127.0.0.1:{}/v1/query", self.port))
            .bearer_auth(TOKEN)
            .json(&body)
            .timeout(Duration::from_secs(30))
            .send()
            .map_err(|e| e.to_string())?;
        let v: serde_json::Value = r.json().map_err(|e| e.to_string())?;
        v["rows"][0][0].as_i64().ok_or_else(|| v.to_string())
    }

    fn wait_count(&self, table: &str, want: i64, serve: &Serve) {
        let start = Instant::now();
        loop {
            let got = self.count(table);
            if got == Ok(want) {
                return;
            }
            assert!(
                start.elapsed() < WAIT,
                "{table}: {got:?}, want {want}; log:\n{}",
                serve.log_text()
            );
            std::thread::sleep(Duration::from_millis(20));
        }
    }
}

struct Times {
    query: Duration,
    ready: Duration,
    /// A change made while `serve` was stopped shows in a query.
    synced: Duration,
    stop: Duration,
    trips: [u64; 3],
    connections: usize,
}

fn wake(tables: usize) -> Times {
    let site = Site::new(tables);
    let tap = PgTap::with_delay(&site.lake.db.url, RTT).unwrap();
    site.through(&tap);
    site.insert();
    let start = Instant::now();
    let serve = site.lake.serve("far", &[]);
    site.wait_count(&format!("t{}", tables - 1), 1, &serve);
    let (query, t0) = (start.elapsed(), tap.trips());
    serve.wait_ready(WAIT);
    let (ready, t1) = (start.elapsed(), tap.trips());
    site.wait_count("t0", 2, &serve);
    let synced = start.elapsed();
    // The pools close what only the start needed after a minute without use.
    let idle = Instant::now();
    while tap.connections() > 5 && idle.elapsed() < Duration::from_secs(180) {
        std::thread::sleep(Duration::from_millis(500));
    }
    let connections = tap.connections();
    let before = tap.trips();
    let stopping = Instant::now();
    assert!(serve.stop().success());
    let out = Times {
        query,
        ready,
        synced,
        stop: stopping.elapsed(),
        trips: [t0, t1, tap.trips() - before],
        connections,
    };
    println!(
        "{tables} tables: query {:.1} s, ready {:.1} s, synced {:.1} s, stop {:.1} s, trips {:?}, {} connections",
        out.query.as_secs_f64(),
        out.ready.as_secs_f64(),
        out.synced.as_secs_f64(),
        out.stop.as_secs_f64(),
        out.trips,
        out.connections
    );
    out
}

/// The limits hold on a loaded test machine, so they are looser than what
/// an idle one takes; the round trips are what the time is made of.
#[test]
fn a_far_catalog_neither_delays_queries_nor_the_stop() {
    let few = std::thread::spawn(|| wake(5));
    let many = wake(50);
    for t in [few.join().unwrap(), many] {
        assert!(t.query < Duration::from_secs(8), "query {:?}", t.query);
        assert!(t.ready < Duration::from_secs(20), "ready {:?}", t.ready);
        assert!(t.synced < Duration::from_secs(40), "synced {:?}", t.synced);
        assert!(t.stop < Duration::from_secs(12), "stop {:?}", t.stop);
        // Measured: up to 204, 299 and 192 (25 when the stop has nothing
        // left to fold).
        assert!(
            t.trips[0] < 240 && t.trips[1] < 360 && t.trips[2] < 230,
            "round trips {:?}",
            t.trips
        );
        assert!(t.connections <= 5, "{} connections", t.connections);
    }
}

/// Each database asks the lake a few things when it starts, and writes to
/// it; done one after another, 20 databases took two minutes.
#[test]
fn many_databases_start_together() {
    let site = Site::with(20, 2, "");
    let tap = PgTap::with_delay(&site.lake.db.url, RTT).unwrap();
    site.through(&tap);
    site.insert();
    let start = Instant::now();
    let serve = site.lake.serve("many", &[]);
    site.wait_count("t0", 40, &serve);
    let took = start.elapsed();
    println!("20 databases: synced {:.1} s", took.as_secs_f64());
    assert!(took < Duration::from_secs(70), "{took:?}");
    assert!(serve.stop().success());
}

/// A `serve` that answers queries while its ingest still starts.
fn starting(extra: &str) -> (Site, PgTap, Serve) {
    let site = Site::with(1, 1, extra);
    let tap = PgTap::with_delay(&site.lake.db.url, RTT).unwrap();
    site.through(&tap);
    let serve = site.lake.serve("starting", &[]);
    site.wait_count("t0", 1, &serve);
    assert!(
        !serve.log_text().contains("herdlake is serving"),
        "the ingest was faster than the query:\n{}",
        serve.log_text()
    );
    (site, tap, serve)
}

#[test]
fn a_stop_while_the_ingest_starts_is_clean_and_loses_nothing() {
    let (site, _tap, serve) = starting("");
    site.insert();
    let stopping = Instant::now();
    let log = site.lake.log("starting");
    assert!(serve.stop().success());
    let text = std::fs::read_to_string(log).unwrap();
    assert!(!text.contains("herdlake is serving"), "{text}");
    assert!(stopping.elapsed() < Duration::from_secs(15));
    // The lock is free again, and the next run reads the change.
    let serve = site.lake.serve("next", &[]);
    site.wait_count("t0", 2, &serve);
    assert!(serve.stop().success());
}

#[test]
fn a_catalog_lost_while_the_ingest_starts_ends_the_process() {
    let (_site, tap, mut serve) = starting("");
    tap.cut();
    let status = serve.wait_exit(Duration::from_secs(60));
    assert!(
        status.is_some_and(|s| !s.success()),
        "{status:?}; log:\n{}",
        serve.log_text()
    );
}

#[test]
fn a_push_that_wakes_waits_for_the_ingest() {
    let (site, _tap, serve) = starting(&format!(
        "push_token = \"{PUSH}\"\nadmin_token = \"{ADMIN}\"\n{}",
        push_source("app", "")
    ));
    let url = format!("http://127.0.0.1:{}", site.port);
    let http = reqwest::blocking::Client::new();
    let status = |starting: bool| {
        let v: serde_json::Value = http
            .get(format!("{url}/v1/status"))
            .bearer_auth(ADMIN)
            .send()
            .unwrap()
            .json()
            .unwrap();
        assert_eq!(v["starting"], starting, "{v}");
    };
    status(true);
    let start = Instant::now();
    loop {
        let r = http
            .post(format!("{url}/v1/ingest"))
            .bearer_auth(PUSH)
            .json(&serde_json::json!({ "v": 1, "source": "app", "kind": "sqlite", "db": "x", "wake": true }))
            .timeout(Duration::from_secs(20))
            .send()
            .unwrap();
        // Held until there is a job, or told to come back.
        let code = r.status().as_u16();
        let body: serde_json::Value = r.json().unwrap();
        if code == 200 {
            assert!(body["job"].is_object(), "{body}");
            break;
        }
        assert_eq!(code, 503, "{body}");
        assert!(start.elapsed() < WAIT);
    }
    serve.wait_ready(WAIT);
    status(false);
    assert!(serve.stop().success());
}

#[test]
fn a_held_lake_is_refused_before_listening() {
    let site = Site::new(1);
    let first = site.lake.serve("first", &[]);
    first.wait_ready(WAIT);
    let mut second = site.lake.serve("second", &[]);
    let status = second.wait_exit(Duration::from_secs(30)).unwrap();
    assert_eq!(status.code(), Some(3));
    assert!(!second.log_text().contains("listening on"));
    assert!(first.stop().success());
}

/// A stop that is due a maintenance round keeps it within
/// `stop_round_budget_s`, however slow the catalog is to reach.
#[test]
fn a_stop_round_keeps_to_its_budget_over_a_far_catalog() {
    let site = Site::with_maintenance(
        1,
        50,
        "",
        "stop_round_after_s = 1\nstop_round_budget_s = 5\nmaintenance_interval_s = 3600",
    );
    let tap = PgTap::with_delay(&site.lake.db.url, RTT).unwrap();
    site.through(&tap);
    site.insert();
    let serve = site.lake.serve("far", &[]);
    serve.wait_ready(WAIT);
    site.wait_count("t0", 2, &serve);
    let log = serve.log.clone();
    let stopping = Instant::now();
    assert!(serve.stop().success());
    let stop = stopping.elapsed();
    let text = std::fs::read_to_string(log).unwrap();
    let round = text
        .lines()
        .find(|l| l.contains("maintenance at stop done"))
        .unwrap_or_else(|| panic!("no stop round:\n{text}"));
    println!("stop {:.1} s; {round}", stop.as_secs_f64());
    let ms: u64 = round
        .split("ms=")
        .nth(1)
        .and_then(|m| m.split_whitespace().next())
        .and_then(|m| m.parse().ok())
        .unwrap_or_else(|| panic!("no ms: {round}"));
    // One table's step may run past the budget: about a second here.
    assert!(ms < 7_000, "the stop round took {ms} ms");
    // The stop without its round takes up to 12 s.
    assert!(stop < Duration::from_secs(12 + 7), "stop {stop:?}");
}
