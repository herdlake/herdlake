//! Queries while ingest writes: `POST /v1/query` against a `serve` whose
//! sources change all the time must never show a row going back to an
//! older value, never lose or double a row, and end equal to the sources.
//! Plus the cost of merging the buffer of uncommitted changes into every
//! query, printed for the report (no pass mark, so ignored by default).
//!
//! `queries_never_go_backwards` writes for 15 s by default; set
//! `HERDLAKE_CONSISTENCY_SECS` (for example 90) for a longer window.
//! Full run: `HERDLAKE_CONSISTENCY_SECS=90 cargo test --release -p herdlake
//! --test query_consistency -- --include-ignored --nocapture --test-threads=1`.

mod common;

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use common::*;
use herdlake_ingest::current_sql;
use herdlake_lake::{Catalog, Role, open_lake};
use herdlake_testkit::push::Agent;
use herdlake_testkit::sqlite_dir;
use reqwest::blocking::Client;
use serde_json::{Value, json};

const QUERY_TOKEN: &str = "query-consistency-token-0123456789";
const PUSH_TOKEN: &str = "push-consistency-token-0123456789";
/// Longest single agent session.
const SESSION: Duration = Duration::from_secs(10);

/// (source, db, id).
type Key = (String, String, i64);

/// `[server]` with both tokens, quick commits and folds, then `sources`.
fn lake_with(sources: &str) -> Lake {
    Lake::new(&format!(
        "[server]\nlisten = \"127.0.0.1:0\"\npg_listen = \"127.0.0.1:0\"\n\
         push_token = {PUSH_TOKEN:?}\nquery_token = {QUERY_TOKEN:?}\nhold_ms = 500\njob_timeout_s = 10\n\n\
         [ingest]\ncommit_interval_ms = 200\nfold_interval_ms = 400\n\n\
         [query]\nthreads = 4\nmemory_limit = \"2GB\"\nmax_rows = 1000000\n\n{sources}"
    ))
}

/// SQLite files `<name>.db` in `dir` with table `t`: ids 1..=`rows`, every
/// count 0.
fn counter_dbs(dir: &Path, names: &[String], rows: i64) {
    for name in names {
        let conn = rusqlite::Connection::open(dir.join(format!("{name}.db"))).unwrap();
        conn.execute_batch(&format!(
            "CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER NOT NULL);
             WITH RECURSIVE r(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM r WHERE i < {rows})
             INSERT INTO t SELECT i, 0 FROM r;"
        ))
        .unwrap();
    }
}

/// Every row of `t` in the files `names` of `dir`, keyed under `source`.
fn source_counts(source: &str, dir: &Path, names: &[String], out: &mut BTreeMap<Key, i64>) {
    for name in names {
        let conn = rusqlite::Connection::open(dir.join(format!("{name}.db"))).unwrap();
        conn.busy_timeout(Duration::from_secs(30)).unwrap();
        let mut st = conn.prepare("SELECT id, n FROM t").unwrap();
        let rows = st
            .query_map([], |r| Ok((r.get::<_, i64>(0)?, r.get::<_, i64>(1)?)))
            .unwrap();
        for r in rows {
            let (id, n) = r.unwrap();
            out.insert((source.to_owned(), name.clone(), id), n);
        }
    }
}

/// A client of `POST /v1/query`.
struct Query {
    http: Client,
    url: String,
}

impl Query {
    fn new(serve: &Serve) -> Self {
        Self {
            http: Client::builder()
                .timeout(Duration::from_secs(120))
                .build()
                .unwrap(),
            url: format!(
                "http://{}/v1/query",
                serve.listen_addr(Duration::from_secs(60))
            ),
        }
    }

    /// The JSON answer, or the status and body of a failure.
    fn run(&self, sql: &str) -> Result<Value, String> {
        let resp = self
            .http
            .post(&self.url)
            .bearer_auth(QUERY_TOKEN)
            .json(&json!({ "sql": sql }))
            .send()
            .map_err(|e| e.to_string())?;
        let status = resp.status();
        let text = resp.text().map_err(|e| e.to_string())?;
        if !status.is_success() {
            return Err(format!("{status}: {text}"));
        }
        let v: Value = serde_json::from_str(&text).map_err(|e| e.to_string())?;
        if v["truncated"] != json!(false) {
            return Err(format!("truncated result: {text}"));
        }
        Ok(v)
    }
}

/// Every source row, both sources in one query (one lake snapshot).
const ALL: &str = "SELECT 'src' AS s, _hl_db, id, n FROM src.t \
                   UNION ALL SELECT 'push' AS s, _hl_db, id, n FROM push.t";

/// The rows of an [`ALL`] answer, in answer order.
fn answer_rows(v: &Value) -> Vec<(Key, i64)> {
    let int = |v: &Value| match v {
        Value::Number(n) => n.as_i64().unwrap(),
        other => panic!("not an integer: {other}"),
    };
    v["rows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| {
            let key = (
                r[0].as_str().unwrap().to_owned(),
                r[1].as_str().unwrap().to_owned(),
                int(&r[2]),
            );
            (key, int(&r[3]))
        })
        .collect()
}

/// The rows of [`ALL`] as a map; empty while a source table is missing.
fn queried_counts(q: &Query) -> BTreeMap<Key, i64> {
    match q.run(ALL) {
        Ok(v) => answer_rows(&v).into_iter().collect(),
        Err(_) => BTreeMap::new(),
    }
}

/// Waits until `queried` equals `source`; fails with the first differences.
fn wait_equal(
    what: &str,
    timeout: Duration,
    mut source: impl FnMut() -> BTreeMap<Key, i64>,
    mut queried: impl FnMut() -> BTreeMap<Key, i64>,
) {
    let start = Instant::now();
    loop {
        let (s, q) = (source(), queried());
        if s == q {
            return;
        }
        if start.elapsed() >= timeout {
            let diff: Vec<String> = s
                .iter()
                .filter(|(k, v)| q.get(*k) != Some(*v))
                .take(5)
                .map(|(k, v)| format!("{k:?}: source {v}, query {:?}", q.get(k)))
                .collect();
            panic!(
                "{what}: the query does not match the sources after {timeout:?}: {} source rows, {} query rows; {diff:?}",
                s.len(),
                q.len()
            );
        }
        std::thread::sleep(Duration::from_millis(300));
    }
}

/// Runs a session of every agent again and again until stopped.
struct Fleet {
    stop: Arc<AtomicBool>,
    errors: Arc<AtomicU64>,
    sessions: Arc<AtomicU64>,
    tasks: Vec<tokio::task::JoinHandle<()>>,
}

impl Fleet {
    fn start(rt: &tokio::runtime::Runtime, agents: Vec<Arc<Agent>>) -> Self {
        let stop = Arc::new(AtomicBool::new(false));
        let errors = Arc::new(AtomicU64::new(0));
        let sessions = Arc::new(AtomicU64::new(0));
        let tasks = agents
            .into_iter()
            .map(|a| {
                let (stop, errors, sessions) = (stop.clone(), errors.clone(), sessions.clone());
                rt.spawn(async move {
                    while !stop.load(Ordering::SeqCst) {
                        if a.sync(SESSION).await.is_err() {
                            errors.fetch_add(1, Ordering::SeqCst);
                        }
                        sessions.fetch_add(1, Ordering::SeqCst);
                        tokio::time::sleep(Duration::from_millis(200)).await;
                    }
                })
            })
            .collect();
        Self {
            stop,
            errors,
            sessions,
            tasks,
        }
    }

    /// (sessions, failed sessions).
    fn stop(self, rt: &tokio::runtime::Runtime) -> (u64, u64) {
        self.stop.store(true, Ordering::SeqCst);
        rt.block_on(async {
            for t in self.tasks {
                t.await.unwrap();
            }
        });
        (
            self.sessions.load(Ordering::SeqCst),
            self.errors.load(Ordering::SeqCst),
        )
    }
}

/// What one query client saw.
#[derive(Default)]
struct Seen {
    queries: u64,
    errors: Vec<String>,
    /// Broken rules: a count going down, a wrong row count, a doubled key.
    violations: Vec<String>,
    micros: Vec<u64>,
}

fn note(list: &mut Vec<String>, what: String) {
    if list.len() < 20 {
        list.push(what);
    }
}

/// Queries [`ALL`] until `stop`, checking every answer against the last
/// one: `expect` rows, no key twice, no count below the one seen before.
fn query_client(q: Query, expect: usize, stop: Arc<AtomicBool>) -> Seen {
    let mut seen = Seen::default();
    let mut last: BTreeMap<Key, i64> = BTreeMap::new();
    while !stop.load(Ordering::SeqCst) {
        let started = Instant::now();
        let answer = q.run(ALL);
        seen.micros.push(started.elapsed().as_micros() as u64);
        seen.queries += 1;
        let rows = match answer {
            Ok(v) => answer_rows(&v),
            Err(e) => {
                note(&mut seen.errors, e);
                continue;
            }
        };
        if rows.len() != expect {
            note(
                &mut seen.violations,
                format!("query {}: {} rows, not {expect}", seen.queries, rows.len()),
            );
        }
        let mut this: BTreeMap<Key, i64> = BTreeMap::new();
        for (key, n) in rows {
            if let Some(before) = last.get(&key)
                && n < *before
            {
                note(
                    &mut seen.violations,
                    format!("query {}: {key:?} went from {before} to {n}", seen.queries),
                );
            }
            if this.insert(key.clone(), n).is_some() {
                note(
                    &mut seen.violations,
                    format!("query {}: {key:?} twice", seen.queries),
                );
            }
        }
        for (key, n) in &last {
            if !this.contains_key(key) {
                note(
                    &mut seen.violations,
                    format!("query {}: {key:?} (count {n}) is gone", seen.queries),
                );
            }
        }
        // Rows seen before but missing now keep their last count, so a
        // later return to an older value is still caught.
        for (key, n) in this {
            last.insert(key, n);
        }
    }
    seen
}

/// The `p`-th percentile of `v` (sorted in place), in milliseconds.
fn pct(v: &mut [u64], p: f64) -> f64 {
    v.sort_unstable();
    if v.is_empty() {
        return f64::NAN;
    }
    let i = ((v.len() - 1) as f64 * p).round() as usize;
    v[i] as f64 / 1000.0
}

fn stop_serve(serve: Serve) {
    let log = serve.log.clone();
    let status = serve.stop();
    assert!(
        status.success(),
        "serve exited with {status}; log:\n{}",
        std::fs::read_to_string(log).unwrap_or_default()
    );
}

#[test]
fn queries_never_go_backwards() {
    const DBS: usize = 4;
    const ROWS: i64 = 100;
    const CLIENTS: usize = 4;
    const UPDATES_PER_S: u64 = 200;
    let write_for = Duration::from_secs(
        std::env::var("HERDLAKE_CONSISTENCY_SECS")
            .ok()
            .and_then(|v| v.parse().ok())
            .filter(|s| *s > 0)
            .unwrap_or(15),
    );

    let poll_dir = sqlite_dir();
    let push_dir = sqlite_dir();
    let poll_dbs = names("poll", DBS);
    let push_dbs = names("push", DBS);
    counter_dbs(poll_dir.path(), &poll_dbs, ROWS);
    counter_dbs(push_dir.path(), &push_dbs, ROWS);
    let expect = 2 * DBS * ROWS as usize;
    let sources = || {
        let mut out = BTreeMap::new();
        source_counts("src", poll_dir.path(), &poll_dbs, &mut out);
        source_counts("push", push_dir.path(), &push_dbs, &mut out);
        out
    };

    let lake = lake_with(&format!(
        "{}{}",
        sqlite_source("src", poll_dir.path(), "auto_install = true"),
        push_source("push", "")
    ));
    let serve = lake.serve("serve.log", &[]);
    let base = format!("http://{}", serve.listen_addr(Duration::from_secs(60)));
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .unwrap();
    let agents: Vec<Arc<Agent>> = push_dbs
        .iter()
        .map(|db| {
            Arc::new(Agent::new(
                &base,
                PUSH_TOKEN,
                "push",
                db,
                push_dir.path().join(format!("{db}.db")),
            ))
        })
        .collect();
    let fleet = Fleet::start(&rt, agents);
    let q = Query::new(&serve);
    wait_equal("first sync", Duration::from_secs(120), sources, || {
        queried_counts(&q)
    });

    // The writer: about UPDATES_PER_S updates a second, each adding 1 to
    // the count of a random row of a random database.
    let stop_writes = Arc::new(AtomicBool::new(false));
    let updates = Arc::new(AtomicU64::new(0));
    let writer = {
        let (stop, updates) = (stop_writes.clone(), updates.clone());
        let files: Vec<_> = poll_dbs
            .iter()
            .map(|n| poll_dir.path().join(format!("{n}.db")))
            .chain(
                push_dbs
                    .iter()
                    .map(|n| push_dir.path().join(format!("{n}.db"))),
            )
            .collect();
        std::thread::spawn(move || {
            let conns: Vec<rusqlite::Connection> = files
                .iter()
                .map(|f| {
                    let c = rusqlite::Connection::open(f).unwrap();
                    c.busy_timeout(Duration::from_secs(30)).unwrap();
                    c
                })
                .collect();
            let mut rng = Rng::new(61);
            let start = Instant::now();
            let mut i = 0u64;
            while !stop.load(Ordering::SeqCst) {
                let due = start + Duration::from_micros(i * 1_000_000 / UPDATES_PER_S);
                if let Some(wait) = due.checked_duration_since(Instant::now()) {
                    std::thread::sleep(wait);
                }
                let conn = &conns[rng.below(conns.len() as u64) as usize];
                let id = 1 + rng.below(ROWS as u64) as i64;
                conn.execute("UPDATE t SET n = n + 1 WHERE id = ?", [id])
                    .unwrap();
                updates.fetch_add(1, Ordering::SeqCst);
                i += 1;
            }
        })
    };

    let stop_queries = Arc::new(AtomicBool::new(false));
    let clients: Vec<_> = (0..CLIENTS)
        .map(|_| {
            let q = Query::new(&serve);
            let stop = stop_queries.clone();
            std::thread::spawn(move || query_client(q, expect, stop))
        })
        .collect();

    std::thread::sleep(write_for);
    stop_writes.store(true, Ordering::SeqCst);
    writer.join().unwrap();
    let updates = updates.load(Ordering::SeqCst);
    // The clients keep querying while ingest catches up.
    wait_equal(
        "after the writes stopped",
        Duration::from_secs(120),
        sources,
        || queried_counts(&q),
    );
    stop_queries.store(true, Ordering::SeqCst);
    let seen: Vec<Seen> = clients.into_iter().map(|c| c.join().unwrap()).collect();
    let (sessions, failed_sessions) = fleet.stop(&rt);

    let mut micros: Vec<u64> = seen.iter().flat_map(|s| s.micros.clone()).collect();
    let queries: Vec<u64> = seen.iter().map(|s| s.queries).collect();
    println!(
        "queries_never_go_backwards: {updates} updates in {write_for:?}, queries per client {queries:?}, \
         query p50 {:.1} ms p95 {:.1} ms max {:.1} ms, {sessions} agent sessions ({failed_sessions} failed)",
        pct(&mut micros, 0.5),
        pct(&mut micros, 0.95),
        pct(&mut micros, 1.0),
    );
    for (i, s) in seen.iter().enumerate() {
        assert!(
            s.violations.is_empty(),
            "client {i} saw broken reads: {:?}",
            s.violations
        );
        assert!(s.errors.is_empty(), "client {i} got errors: {:?}", s.errors);
        assert!(s.queries >= 20, "client {i} ran only {} queries", s.queries);
    }
    stop_serve(serve);
}

/// A measured case: its name, then (p50, p95) in ms of the scan and of
/// the point lookup.
type Measured = (String, (f64, f64), (f64, f64));

/// Timed runs per measurement.
const RUNS: usize = 50;
/// Timed runs per measurement that waits for a capture before each run.
const COPY_RUNS: usize = 10;

/// Times `run` `n` times after 3 warm-up runs: (p50, p95) in ms.
fn time(n: usize, mut run: impl FnMut()) -> (f64, f64) {
    for _ in 0..3 {
        run();
    }
    let mut micros: Vec<u64> = (0..n)
        .map(|_| {
            let started = Instant::now();
            run();
            started.elapsed().as_micros() as u64
        })
        .collect();
    (pct(&mut micros, 0.5), pct(&mut micros, 0.95))
}

/// Times [`Query::run`] of `sql` (see [`time`]).
fn http(q: &Query, sql: &str) -> (f64, f64) {
    time(RUNS, || {
        q.run(sql).unwrap();
    })
}

/// One count of `sql`'s first cell.
fn count(q: &Query, sql: &str) -> Option<i64> {
    q.run(sql).ok()?["rows"][0][0].as_i64()
}

fn wait_count(q: &Query, sql: &str, want: i64, timeout: Duration, serve: &Serve) {
    let start = Instant::now();
    loop {
        let got = count(q, sql);
        if got == Some(want) {
            return;
        }
        assert!(
            start.elapsed() < timeout,
            "{sql}: {got:?}, not {want}, after {timeout:?}; log:\n{}",
            serve.log_text()
        );
        std::thread::sleep(Duration::from_millis(200));
    }
}

#[test]
#[ignore = "measurement; run with --release --ignored"]
fn merge_overhead() {
    const ROWS: i64 = 200_000;
    let dir = sqlite_dir();
    let dbs = vec!["a".to_owned()];
    counter_dbs(dir.path(), &dbs, ROWS);
    let lake = lake_with(&sqlite_source("src", dir.path(), "auto_install = true"));
    let scan = "SELECT count(*), sum(n) FROM src.t";
    let point = "SELECT n FROM src.t WHERE id = 4242";
    let pending = "SELECT count(*) FROM src.t WHERE _hl_committed_at IS NULL";
    let total = "SELECT count(*) FROM src.t";
    let mut table: Vec<Measured> = Vec::new();

    let serve = lake.serve("serve.log", &[]);
    let q = Query::new(&serve);
    wait_count(&q, total, ROWS, Duration::from_secs(300), &serve);
    wait_count(&q, pending, 0, Duration::from_secs(60), &serve);

    // The lake alone: the same query on the lake's current state through
    // a DuckDB connection of the test, no HTTP and no buffer.
    {
        let conn = open_lake(&lake.config().lake, Role::Query).unwrap();
        conn.execute_batch("SET threads = 4").unwrap();
        let layout = Catalog::new(&conn).layout("src", "t").unwrap().unwrap();
        let from = format!("({}) AS t", current_sql(&layout));
        let direct = |sql: &str| {
            let sql = sql.replace("src.t", &from);
            time(RUNS, || {
                conn.query_row(&sql, [], |_| Ok(())).unwrap();
            })
        };
        table.push((
            "lake only (direct DuckDB, no HTTP)".into(),
            direct(scan),
            direct(point),
        ));
    }
    let one = http(&q, "SELECT 1");
    println!(
        "merge_overhead: HTTP round trip of SELECT 1: p50 {:.2} ms p95 {:.2} ms",
        one.0, one.1
    );
    table.push((
        "empty buffer (/v1/query)".into(),
        http(&q, scan),
        http(&q, point),
    ));
    stop_serve(serve);

    // Commits stall from here on: the changes stay in the buffer.
    let serve = lake.serve("stall.log", &[("HERDLAKE_FAILPOINT", "stall_commit")]);
    let q = Query::new(&serve);
    wait_count(&q, total, ROWS, Duration::from_secs(120), &serve);
    let src = rusqlite::Connection::open(dir.path().join("a.db")).unwrap();
    src.busy_timeout(Duration::from_secs(30)).unwrap();
    // Increments of id 1 on top of one per buffered row.
    let mut extra = 0;
    for (from, to) in [(1, 10_000), (10_001, 100_000)] {
        src.execute(
            "UPDATE t SET n = n + 1 WHERE id BETWEEN ? AND ?",
            [from, to],
        )
        .unwrap();
        let filled = Instant::now();
        wait_count(&q, pending, to, Duration::from_secs(300), &serve);
        let captured = filled.elapsed();
        assert_eq!(
            count(&q, "SELECT sum(n) FROM src.t"),
            Some(to + extra),
            "the stalled changes are not all visible"
        );
        println!("merge_overhead: {to} buffered rows visible {captured:?} after the write");
        table.push((
            format!("{to} buffered rows, unchanged (/v1/query)"),
            http(&q, scan),
            http(&q, point),
        ));
        // The buffer moves before every query: one more change of a row
        // already buffered, captured within a second, so the query also
        // copies the whole buffer.
        let moved = |sql: &str| {
            let mut micros: Vec<u64> = (0..COPY_RUNS)
                .map(|_| {
                    src.execute_batch("UPDATE t SET n = n + 1 WHERE id = 1")
                        .unwrap();
                    std::thread::sleep(Duration::from_millis(1500));
                    let started = Instant::now();
                    q.run(sql).unwrap();
                    started.elapsed().as_micros() as u64
                })
                .collect();
            (pct(&mut micros, 0.5), pct(&mut micros, 0.95))
        };
        table.push((
            format!("{to} buffered rows, moved before each query (/v1/query)"),
            moved(scan),
            moved(point),
        ));
        extra += 2 * COPY_RUNS as i64;
    }
    assert!(
        serve.log_text().contains("failpoint stall_commit"),
        "no commit stalled; log:\n{}",
        serve.log_text()
    );
    serve.kill();

    println!(
        "merge_overhead: {ROWS} lake rows, {RUNS} runs per cell after 3 warm-ups \
         ({COPY_RUNS} runs for the moved buffer)\n\
         | case | scan p50 ms | scan p95 ms | point p50 ms | point p95 ms |\n|---|---|---|---|---|"
    );
    for (case, s, p) in &table {
        println!(
            "| {case} | {:.2} | {:.2} | {:.2} | {:.2} |",
            s.0, s.1, p.0, p.1
        );
    }
}
