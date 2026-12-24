//! The TypeScript SDK end to end: `herdlake serve` with push sources, and
//! the SDK running inside workerd (Miniflare) for D1 and Durable Objects,
//! and inside Node for libSQL, through the harness in
//! `sdk/typescript/test/harness.ts`. Source rows are read back through the
//! harness: a Miniflare database is not reachable any other way.
//!
//! Every test skips, with a printed reason, when Node or the SDK's
//! `node_modules` is missing; the libSQL test also when the local libSQL
//! server (`validation/compose.yml`) is down.
//!
//! Ignored tests, run one at a time with `-- --ignored --nocapture`:
//! `push_latency_on_workerd` (3 minutes; run it with `--release`), and the
//! real-platform runs `turso_through_the_sdk_matches_the_lake` (the Turso
//! database of the repository `.env`, `herdlake_test_p3_*` tables only) and
//! `cloudflare_through_the_sdk_matches_the_lake` (D1 `herdlake-test-p3-a`,
//! Worker `herdlake-test-p3`, a cloudflared quick tunnel; D1 through the
//! `.env` API token, wrangler through its own login, which needs Workers
//! Scripts edit and Workers Tail read). Cloud resources are never deleted
//! by the tests.

mod common;

use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use common::sdk::*;
use common::*;
use herdlake_core::config::LibsqlDatabase;
use herdlake_ingest::current_sql;
use herdlake_lake::{Catalog, Registry, Role, open_lake};
use herdlake_sources::{ApiBudget, Client, D1Client, DbRef, LibsqlClient};
use herdlake_testkit::{
    assert_test_name, d1_test_database, env_var, libsql_available, libsql_lock, libsql_url,
};
use serde_json::{Value, json};

const ROOMS: usize = 5;
/// The libSQL test's table; the harness refuses statements without the prefix.
const LIB_TABLE: &str = "herdlake_test_p3_lib_items";
const MATCH_TIMEOUT: Duration = Duration::from_secs(180);

/// Skips the test when the SDK cannot run.
macro_rules! need_sdk {
    () => {
        if let Some(why) = sdk_missing() {
            eprintln!("skipped: {why}");
            return;
        }
    };
}

/// A lake with the three push sources of the harness.
fn sdk_lake() -> Lake {
    let source = |name: &str, kind: &str| {
        format!(
            "[[source]]\nname = {name:?}\nkind = {kind:?}\nmode = \"push\"\n\
             min_interval_ms = 100\ndiscover_interval_s = 1\n\n"
        )
    };
    Lake::new(&format!(
        "[server]\nlisten = \"127.0.0.1:0\"\npush_token = {TOKEN:?}\nhold_ms = 500\njob_timeout_s = 10\n\n\
         [ingest]\ncommit_interval_ms = 200\nfold_interval_ms = 400\nsnapshot_page_rows = 50\n\n{}{}{}",
        source("d1push", "d1"),
        source("rooms", "do"),
        source("libpush", "libsql"),
    ))
}

/// serve and the harness pointed at it.
fn start(lake: &Lake) -> (Serve, Harness) {
    let serve = lake.serve("serve.log", &[]);
    let url = format!("http://{}", serve.listen_addr(Duration::from_secs(60)));
    let harness = Harness::start(&url, &lake.log("harness.log"));
    (serve, harness)
}

/// SIGTERM, and a clean exit.
fn stop(serve: Serve) {
    let log = serve.log.clone();
    let status = serve.stop();
    assert!(
        status.success(),
        "serve exited with {status}; log:\n{}",
        std::fs::read_to_string(log).unwrap_or_default()
    );
}

fn create_items(table: &str, rows: usize) -> Vec<String> {
    let mut s = vec![format!(
        "CREATE TABLE {table} (id INTEGER PRIMARY KEY, v TEXT, n INTEGER)"
    )];
    s.extend((0..rows).map(|i| format!("INSERT INTO {table} (v, n) VALUES ('row {i}', {i})")));
    s
}

fn assert_no_duplicates(lake: &Lake, source: &str, table: &str) {
    let dup = duplicate_log_rows(&lake.config(), source, table);
    assert!(dup.is_empty(), "{source}: duplicated log rows {dup:?}");
}

fn registry(lake: &Lake, source: &str) -> Vec<herdlake_lake::DbRow> {
    Registry::connect(&lake.db.url, "default")
        .unwrap()
        .dbs(source)
        .unwrap()
}

#[test]
fn d1_and_durable_objects_on_workerd_match_the_lake() {
    need_sdk!();
    let lake = sdk_lake();
    let (serve, h) = start(&lake);
    let mut targets: Vec<String> = vec!["/d1/a".to_owned(), "/d1/b".to_owned()];
    targets.extend((0..ROOMS).map(|i| format!("/do/room{i}")));
    for t in &targets {
        h.exec(t, &create_items("items", 20));
    }

    let mut rng = Rng::new(42);
    let mut tick = 0u64;
    let mut changes = 0u64;
    let start = Instant::now();
    while start.elapsed() < Duration::from_secs(60) {
        let t = &targets[rng.below(targets.len() as u64) as usize];
        let n = 1 + rng.below(4);
        let statements: Vec<String> = (0..n)
            .map(|_| {
                tick += 1;
                random_change(&mut rng, tick)
            })
            .collect();
        h.exec(t, &statements);
        changes += n;
    }
    eprintln!("{changes} changes in {:?}", start.elapsed());

    let cfg = lake.config();
    wait_match(
        "d1push",
        MATCH_TIMEOUT,
        || {
            let mut r = h.rows("/d1/a", "items");
            r.extend(h.rows("/d1/b", "items"));
            r.sort();
            r
        },
        || lake_rows(&cfg, "d1push", "items"),
    );
    wait_match(
        "rooms",
        MATCH_TIMEOUT,
        || {
            let mut r: Vec<Row> = (0..ROOMS)
                .flat_map(|i| h.rows(&format!("/do/room{i}"), "items"))
                .collect();
            r.sort();
            r
        },
        || lake_rows(&cfg, "rooms", "items"),
    );
    assert_no_duplicates(&lake, "d1push", "items");
    assert_no_duplicates(&lake, "rooms", "items");
    assert_eq!(registry(&lake, "d1push").len(), 2);
    assert_eq!(registry(&lake, "rooms").len(), ROOMS);
    assert!(
        !serve.log_text().contains(TOKEN)
            && !std::fs::read_to_string(&h.log).unwrap().contains(TOKEN),
        "the token appears in a log"
    );
    drop(h);
    stop(serve);
}

fn libsql_client() -> (Client, DbRef) {
    let database = LibsqlDatabase {
        name: "local".to_owned(),
        url: libsql_url().to_owned(),
        token: None,
    };
    let db = DbRef {
        name: database.name.clone(),
        locator: database.url.clone(),
    };
    (Client::Libsql(LibsqlClient::new(vec![database])), db)
}

/// Removes the test table and every Herdlake object from the shared local
/// libSQL database.
fn reset_libsql() {
    let (client, db) = libsql_client();
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let _ = herdlake_sources::uninstall(&client, &db).await;
            client
                .batch(
                    &db,
                    &[
                        format!("DROP TABLE IF EXISTS {LIB_TABLE}"),
                        "DROP TABLE IF EXISTS _herdlake_changes".to_owned(),
                        "DROP TABLE IF EXISTS _herdlake_meta".to_owned(),
                    ],
                )
                .await
                .unwrap();
        });
}

#[test]
fn libsql_through_the_sdk_matches_the_lake() {
    need_sdk!();
    if !libsql_available() {
        eprintln!("skipped: no libSQL server on {}", libsql_url());
        return;
    }
    let _libsql = libsql_lock();
    reset_libsql();
    let lake = sdk_lake();
    let (serve, h) = start(&lake);
    h.exec("/libsql/lib", &create_items(LIB_TABLE, 30));

    let mut rng = Rng::new(7);
    let mut tick = 0u64;
    let start = Instant::now();
    while start.elapsed() < Duration::from_secs(20) {
        let n = 1 + rng.below(4);
        let statements: Vec<String> = (0..n)
            .map(|_| {
                tick += 1;
                random_change(&mut rng, tick).replace("items", LIB_TABLE)
            })
            .collect();
        h.exec("/libsql/lib", &statements);
    }
    let cfg = lake.config();
    wait_match(
        "libpush",
        MATCH_TIMEOUT,
        || h.rows("/libsql/lib", LIB_TABLE),
        || lake_rows(&cfg, "libpush", LIB_TABLE),
    );
    assert_no_duplicates(&lake, "libpush", LIB_TABLE);
    let dbs = registry(&lake, "libpush");
    assert_eq!(dbs.len(), 1);
    assert_eq!(dbs[0].db, "lib");
    drop(h);
    stop(serve);
    reset_libsql();
}

#[test]
fn a_migration_through_the_sdk_drops_a_column() {
    need_sdk!();
    let lake = sdk_lake();
    let (serve, h) = start(&lake);
    let room = "/do/migrating";
    h.exec(
        room,
        &[
            "CREATE TABLE items (id INTEGER PRIMARY KEY, v TEXT, n INTEGER, extra TEXT)".to_owned(),
            "INSERT INTO items (v, n, extra) VALUES ('a', 1, 'x'), ('b', 2, 'y'), ('c', 3, 'z')"
                .to_owned(),
        ],
    );
    let cfg = lake.config();
    wait_match(
        "before the migration",
        MATCH_TIMEOUT,
        || h.rows(room, "items"),
        || lake_rows(&cfg, "rooms", "items"),
    );
    assert!(
        !h.triggers(room).is_empty(),
        "the server installed triggers"
    );

    // The capture triggers name every column, so a plain DROP COLUMN fails.
    let plain = h.try_post(
        &format!("{room}/exec"),
        json!({ "statements": ["ALTER TABLE items DROP COLUMN extra"] }),
    );
    assert!(
        plain.is_err(),
        "DROP COLUMN with the triggers in place: {plain:?}"
    );

    h.post(
        &format!("{room}/migrate"),
        json!({ "statements": ["ALTER TABLE items DROP COLUMN extra"] }),
    );
    h.exec(
        room,
        &[
            "INSERT INTO items (v, n) VALUES ('d', 4)".to_owned(),
            "UPDATE items SET v = 'B' WHERE n = 2".to_owned(),
            "DELETE FROM items WHERE n = 1".to_owned(),
        ],
    );
    wait_match(
        "after the migration",
        MATCH_TIMEOUT,
        || h.rows(room, "items"),
        || lake_rows(&cfg, "rooms", "items"),
    );
    // Triggers are back, for the new shape: a later change is captured.
    let start = Instant::now();
    while h.triggers(room).is_empty() {
        assert!(
            start.elapsed() < MATCH_TIMEOUT,
            "the triggers were not reinstalled"
        );
        std::thread::sleep(Duration::from_millis(200));
    }
    h.exec(
        room,
        &["INSERT INTO items (v, n) VALUES ('e', 5)".to_owned()],
    );
    wait_match(
        "a change after the migration",
        MATCH_TIMEOUT,
        || h.rows(room, "items"),
        || lake_rows(&cfg, "rooms", "items"),
    );
    assert_no_duplicates(&lake, "rooms", "items");
    drop(h);
    stop(serve);
}

#[test]
fn uninstall_through_the_sdk_stops_syncing() {
    need_sdk!();
    let lake = sdk_lake();
    let (serve, h) = start(&lake);
    let db = "/d1/b";
    h.exec(db, &create_items("items", 10));
    let cfg = lake.config();
    wait_match(
        "before the uninstall",
        MATCH_TIMEOUT,
        || h.rows(db, "items"),
        || lake_rows(&cfg, "d1push", "items"),
    );
    assert!(!h.triggers(db).is_empty());

    h.post(&format!("{db}/uninstall"), json!({}));
    assert!(h.triggers(db).is_empty(), "the SDK dropped the triggers");
    let dbs = registry(&lake, "d1push");
    assert_eq!(dbs.len(), 1);
    assert!(
        !dbs[0].installed,
        "the server marked the database uninstalled"
    );

    // A write the SDK does not see is not synced.
    let before = lake_rows(&cfg, "d1push", "items");
    h.post(
        &format!("{db}/seed"),
        json!({ "statements": ["INSERT INTO items (v, n) VALUES ('unseen', 100)", "DELETE FROM items WHERE n = 0"] }),
    );
    std::thread::sleep(Duration::from_secs(5));
    assert_eq!(lake_rows(&cfg, "d1push", "items"), before);
    assert!(h.triggers(db).is_empty());

    // A write through the SDK connects the database again: triggers and a
    // fresh snapshot, so the unseen changes arrive too.
    h.exec(
        db,
        &["INSERT INTO items (v, n) VALUES ('back', 101)".to_owned()],
    );
    wait_match(
        "after reconnecting",
        MATCH_TIMEOUT,
        || h.rows(db, "items"),
        || lake_rows(&cfg, "d1push", "items"),
    );
    assert!(registry(&lake, "d1push")[0].installed);
    drop(h);
    stop(serve);
}

/// A Durable Object's uninstall() holds across an eviction: the new
/// instance's constructor does not connect it again; its next write does.
#[test]
fn an_uninstalled_durable_object_stays_uninstalled_after_an_eviction() {
    need_sdk!();
    let lake = sdk_lake();
    let (serve, h) = start(&lake);
    let room = "/do/evicted";
    h.exec(room, &create_items("items", 10));
    let cfg = lake.config();
    wait_match(
        "before the uninstall",
        MATCH_TIMEOUT,
        || h.rows(room, "items"),
        || lake_rows(&cfg, "rooms", "items"),
    );
    h.post(&format!("{room}/uninstall"), json!({}));
    assert!(!registry(&lake, "rooms")[0].installed);
    let first = h.post(&format!("{room}/attach"), json!({}))["instance"].clone();

    h.post(&format!("{room}/evict"), json!({}));
    let second = h.post(&format!("{room}/attach"), json!({}))["instance"].clone();
    assert_ne!(first, second, "the eviction made no new instance");
    std::thread::sleep(Duration::from_secs(5));
    assert!(
        !registry(&lake, "rooms")[0].installed,
        "the new instance connected an uninstalled object"
    );

    // Its next write connects it again.
    h.exec(
        room,
        &["INSERT INTO items (v, n) VALUES ('back', 101)".to_owned()],
    );
    wait_match(
        "after the write",
        MATCH_TIMEOUT,
        || h.rows(room, "items"),
        || lake_rows(&cfg, "rooms", "items"),
    );
    assert!(registry(&lake, "rooms")[0].installed);
    drop(h);
    stop(serve);
}

#[test]
fn wake_all_brings_in_objects_written_before_the_sdk() {
    need_sdk!();
    let lake = sdk_lake();
    let (serve, h) = start(&lake);
    let names: Vec<String> = (0..3).map(|i| format!("old{i}")).collect();
    for name in &names {
        h.post(
            &format!("/do/{name}/seed"),
            json!({ "statements": create_items("items", 15) }),
        );
    }
    std::thread::sleep(Duration::from_secs(3));
    let cfg = lake.config();
    assert!(lake_rows(&cfg, "rooms", "items").is_empty());
    assert!(registry(&lake, "rooms").is_empty(), "nothing connected yet");

    let woken = h.post("/do/wake", json!({ "names": names }));
    assert_eq!(woken["woken"], 3, "{woken}");
    assert_eq!(woken["failed"], json!([]));
    wait_match(
        "woken rooms",
        MATCH_TIMEOUT,
        || {
            let mut r: Vec<Row> = names
                .iter()
                .flat_map(|n| h.rows(&format!("/do/{n}"), "items"))
                .collect();
            r.sort();
            r
        },
        || lake_rows(&cfg, "rooms", "items"),
    );
    assert_eq!(registry(&lake, "rooms").len(), 3);
    drop(h);
    stop(serve);
}

// ---------------------------------------------------------------- latency

/// Unix epoch milliseconds, the clock the harness's proxy records with.
fn epoch_ms() -> f64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs_f64()
        * 1000.0
}

/// Nearest-rank percentile of sorted values.
fn pct(sorted: &[f64], p: f64) -> f64 {
    if sorted.is_empty() {
        return f64::NAN;
    }
    let rank = ((p / 100.0) * sorted.len() as f64).ceil() as usize;
    sorted[rank.clamp(1, sorted.len()) - 1]
}

fn summary(name: &str, mut v: Vec<f64>) -> String {
    v.sort_by(f64::total_cmp);
    format!(
        "{name}: n={} p50={:.0} p95={:.0} p99={:.0} max={:.0} ms",
        v.len(),
        pct(&v, 50.0),
        pct(&v, 95.0),
        pct(&v, 99.0),
        v.last().copied().unwrap_or(f64::NAN)
    )
}

fn load_average() -> String {
    Command::new("sysctl")
        .args(["-n", "vm.loadavg"])
        .output()
        .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_owned())
        .unwrap_or_default()
}

/// One latency write: its marker, the database it went to, and when the
/// write request returned.
#[derive(Clone)]
struct Sample {
    marker: String,
    db: String,
    written: f64,
}

/// One proxied `/v1/ingest` exchange (see `Exchange` in harness.ts).
#[derive(Debug, Clone)]
struct Exchange {
    db: String,
    start: f64,
    end: f64,
    status: u16,
    wake: bool,
    result_job: Option<String>,
    result_error: bool,
    result_rows: u64,
    job: Option<String>,
    read: bool,
    idle: bool,
}

impl Exchange {
    fn from_json(v: &Value) -> Self {
        let text = |k: &str| v[k].as_str().map(str::to_owned);
        Self {
            db: text("db").unwrap_or_default(),
            start: v["start"].as_f64().unwrap(),
            end: v["end"].as_f64().unwrap(),
            status: v["status"].as_u64().unwrap() as u16,
            wake: v["wake"].as_bool().unwrap(),
            result_job: text("resultJob"),
            result_error: v["resultError"].as_bool().unwrap(),
            result_rows: v["resultRows"].as_u64().unwrap(),
            job: text("job"),
            read: v["read"].as_bool().unwrap(),
            idle: v["idle"].as_bool().unwrap(),
        }
    }
}

/// Per-write stages from the proxy's record: job hand-out (write returned
/// -> the read job that carried the change reached the SDK), execution
/// (-> its result reached the server) and commit wait (-> visible).
fn stages(samples: &[(Sample, f64)], ex: &[Exchange]) -> (Vec<f64>, Vec<f64>, Vec<f64>) {
    let (mut handout, mut exec, mut commit) = (Vec::new(), Vec::new(), Vec::new());
    for (s, visible) in samples {
        // The first read result for this database sent after the write,
        // with changes in it.
        let result = ex
            .iter()
            .filter(|e| e.db == s.db && e.start >= s.written && e.result_rows > 0)
            .filter(|e| {
                e.result_job.as_ref().is_some_and(|j| {
                    ex.iter()
                        .any(|h| h.job.as_ref() == Some(j) && h.read && h.db == s.db)
                })
            })
            .min_by(|a, b| a.start.total_cmp(&b.start));
        let Some(result) = result else { continue };
        let job = result.result_job.as_ref().unwrap();
        let Some(handed) = ex.iter().find(|h| h.job.as_ref() == Some(job)) else {
            continue;
        };
        let got = handed.end.max(s.written);
        handout.push(got - s.written);
        exec.push(result.start - got);
        commit.push(visible - result.start);
    }
    (handout, exec, commit)
}

#[test]
#[ignore]
fn push_latency_on_workerd() {
    need_sdk!();
    const ROOMS: usize = 20;
    const RATE: f64 = 5.0;
    const SECONDS: u64 = 180;
    const PROBE_EVERY: Duration = Duration::from_millis(50);
    // Default ingest and server settings: what a user gets.
    let source = |name: &str, kind: &str| {
        format!("[[source]]\nname = {name:?}\nkind = {kind:?}\nmode = \"push\"\n\n")
    };
    let lake = Lake::new(&format!(
        "[server]\nlisten = \"127.0.0.1:0\"\npush_token = {TOKEN:?}\n\n{}{}",
        source("d1push", "d1"),
        source("rooms", "do"),
    ));
    let serve = lake.serve("serve.log", &[]);
    let url = format!("http://{}", serve.listen_addr(Duration::from_secs(60)));
    let h = Harness::start_with(&url, &lake.log("harness.log"), true, &[]);

    let mut targets: Vec<String> = vec!["/d1/a".to_owned(), "/d1/b".to_owned()];
    targets.extend((0..ROOMS).map(|i| format!("/do/lat{i:02}")));
    let dbs: Vec<String> = targets
        .iter()
        .map(|t| h.exec(t, &create_items("items", 5)))
        .collect();
    let cfg = lake.config();
    let warm = Instant::now();
    wait_match(
        "warm-up d1",
        MATCH_TIMEOUT,
        || {
            let mut r = h.rows("/d1/a", "items");
            r.extend(h.rows("/d1/b", "items"));
            r.sort();
            r
        },
        || lake_rows(&cfg, "d1push", "items"),
    );
    wait_match(
        "warm-up rooms",
        MATCH_TIMEOUT,
        || {
            let mut r: Vec<Row> = targets[2..]
                .iter()
                .flat_map(|t| h.rows(t, "items"))
                .collect();
            r.sort();
            r
        },
        || lake_rows(&cfg, "rooms", "items"),
    );
    eprintln!("warm-up (first snapshots) {:?}", warm.elapsed());

    // The probe: every 50 ms, the pending markers in current_sql of both sources.
    let pending: Arc<Mutex<Vec<Sample>>> = Arc::default();
    let done = Arc::new(AtomicBool::new(false));
    let prober = {
        let conn = open_lake(&cfg.lake, Role::Commit).unwrap();
        let current: Vec<String> = ["d1push", "rooms"]
            .iter()
            .map(|s| current_sql(&Catalog::new(&conn).layout(s, "items").unwrap().unwrap()))
            .collect();
        let (pending, done) = (pending.clone(), done.clone());
        std::thread::spawn(move || {
            let mut waiting: Vec<Sample> = Vec::new();
            let mut seen: Vec<(Sample, f64)> = Vec::new();
            let mut query_ms: Vec<f64> = Vec::new();
            let mut done_at: Option<Instant> = None;
            loop {
                let tick = Instant::now();
                waiting.append(&mut pending.lock().unwrap());
                if done.load(Ordering::SeqCst) {
                    let at = *done_at.get_or_insert(tick);
                    if waiting.is_empty() || at.elapsed() > Duration::from_secs(60) {
                        break;
                    }
                }
                if !waiting.is_empty() {
                    let list = waiting
                        .iter()
                        .map(|s| format!("'{}'", s.marker))
                        .collect::<Vec<_>>()
                        .join(", ");
                    let sql = current
                        .iter()
                        .map(|c| format!("SELECT v FROM ({c}) WHERE v IN ({list})"))
                        .collect::<Vec<_>>()
                        .join(" UNION ALL ");
                    let started = epoch_ms();
                    let mut st = conn.prepare(&sql).unwrap();
                    let found: std::collections::HashSet<String> = st
                        .query_map([], |r| r.get(0))
                        .unwrap()
                        .collect::<Result<_, _>>()
                        .unwrap();
                    query_ms.push(epoch_ms() - started);
                    waiting.retain(|s| {
                        if found.contains(&s.marker) {
                            seen.push((s.clone(), started));
                            false
                        } else {
                            true
                        }
                    });
                }
                let spent = tick.elapsed();
                if spent < PROBE_EVERY {
                    std::thread::sleep(PROBE_EVERY - spent);
                }
            }
            (seen, waiting.len(), query_ms)
        })
    };

    eprintln!("load average before: {}", load_average());
    let total = (RATE * SECONDS as f64) as usize;
    let every = Duration::from_secs_f64(1.0 / RATE);
    let begin = Instant::now();
    let first_write = epoch_ms();
    let mut behind = Duration::ZERO;
    for i in 0..total {
        let due = begin + every * i as u32;
        let now = Instant::now();
        if due > now {
            std::thread::sleep(due - now);
        } else {
            behind = behind.max(now - due);
        }
        let t = i % targets.len();
        let marker = format!("lat{i:05}");
        h.exec(
            &targets[t],
            &[format!("INSERT INTO items (v, n) VALUES ('{marker}', {i})")],
        );
        pending.lock().unwrap().push(Sample {
            marker,
            db: dbs[t].clone(),
            written: epoch_ms(),
        });
    }
    eprintln!(
        "{total} writes in {:?}, at most {behind:?} behind schedule; load average after: {}",
        begin.elapsed(),
        load_average()
    );
    done.store(true, Ordering::SeqCst);
    let (seen, unseen, query_ms) = prober.join().unwrap();

    let latencies: Vec<f64> = seen.iter().map(|(s, at)| at - s.written).collect();
    let last_seen = seen.iter().map(|(_, at)| *at).fold(first_write, f64::max);
    let stats = h.post("/stats", json!({}));
    let window: Vec<Exchange> = stats["exchanges"]
        .as_array()
        .expect("the harness's stats")
        .iter()
        .map(Exchange::from_json)
        .filter(|e| e.start >= first_write && e.start <= last_seen)
        .collect();
    let count = |f: &dyn Fn(&Exchange) -> bool| window.iter().filter(|e| f(e)).count();
    let requests = window.len();
    eprintln!(
        "HTTP requests in the window: {requests} for {} writes = {:.2} per write \
         (wake {}, carrying a result {}, error results {}, job replies {}, read jobs {}, idle replies {}, non-200 {})",
        seen.len(),
        requests as f64 / seen.len().max(1) as f64,
        count(&|e| e.wake),
        count(&|e| e.result_job.is_some()),
        count(&|e| e.result_error),
        count(&|e| e.job.is_some()),
        count(&|e| e.read),
        count(&|e| e.idle),
        count(&|e| e.status != 200),
    );
    let (handout, exec, commit) = stages(&seen, &window);
    eprintln!(
        "{}",
        summary("visible (write returned -> current_sql)", latencies.clone())
    );
    eprintln!("{}", summary("  job hand-out", handout));
    eprintln!("{}", summary("  execution and result upload", exec));
    eprintln!("{}", summary("  commit wait", commit));
    eprintln!("{}", summary("probe query", query_ms));
    assert_eq!(unseen, 0, "{unseen} writes never became visible");

    // Every row still matches.
    wait_match(
        "after the run, d1",
        MATCH_TIMEOUT,
        || {
            let mut r = h.rows("/d1/a", "items");
            r.extend(h.rows("/d1/b", "items"));
            r.sort();
            r
        },
        || lake_rows(&cfg, "d1push", "items"),
    );
    wait_match(
        "after the run, rooms",
        MATCH_TIMEOUT,
        || {
            let mut r: Vec<Row> = targets[2..]
                .iter()
                .flat_map(|t| h.rows(t, "items"))
                .collect();
            r.sort();
            r
        },
        || lake_rows(&cfg, "rooms", "items"),
    );
    assert_no_duplicates(&lake, "d1push", "items");
    assert_no_duplicates(&lake, "rooms", "items");
    drop(h);
    stop(serve);

    let mut sorted = latencies;
    sorted.sort_by(f64::total_cmp);
    let p95 = pct(&sorted, 95.0);
    assert!(p95 < 2000.0, "visibility p95 {p95:.0} ms is not below 2 s");
}

// ---------------------------------------------------------------- real Turso

/// The Turso test's table: the harness route `/libsql/turso` requires the
/// prefix `herdlake_test_p3_turso_`.
const TURSO_TABLE: &str = "herdlake_test_p3_turso_items";
const TURSO_TEST_TABLES: &str = "herdlake_test_p3_";

fn rt() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
}

/// The Turso database of the repository `.env`: a Rust client for setup and
/// cleanup, and its https URL and token for the harness.
fn turso() -> (Client, DbRef, String, String) {
    let url = env_var("TURSO_URL").expect("TURSO_URL is not set");
    let url = match url.strip_prefix("libsql://") {
        Some(rest) => format!("https://{rest}"),
        None => url,
    };
    let token = env_var("TURSO_KEY").expect("TURSO_KEY is not set");
    let database = LibsqlDatabase {
        name: "turso".to_owned(),
        url: url.clone(),
        token: Some(token.clone()),
    };
    let db = DbRef {
        name: database.name.clone(),
        locator: database.url.clone(),
    };
    (
        Client::Libsql(LibsqlClient::new(vec![database])),
        db,
        url,
        token,
    )
}

/// Refuses to run unless the database holds only `herdlake_test_p3_*`
/// tables and no Herdlake objects: the server installs triggers on every
/// table of a pushed database.
fn turso_preflight(client: &Client, db: &DbRef) {
    let r = rt()
        .block_on(client.batch(
            db,
            &["SELECT type AS kind, name AS name, tbl_name AS tbl FROM sqlite_schema".to_owned()],
        ))
        .unwrap();
    let objects = &r[0];
    let text = |i: usize, c: &str| match objects.get(i, c) {
        Some(herdlake_core::SqlValue::Text(t)) => t.clone(),
        _ => String::new(),
    };
    let unexpected: Vec<String> = (0..objects.rows.len())
        .filter_map(|i| {
            let (kind, name, tbl) = (text(i, "kind"), text(i, "name"), text(i, "tbl"));
            let lower = name.to_ascii_lowercase();
            let internal =
                lower.starts_with("sqlite_") && tbl.to_ascii_lowercase().starts_with("sqlite_");
            let allowed = !lower.starts_with("_herdlake_")
                && (tbl.starts_with(TURSO_TEST_TABLES) || internal);
            (!allowed).then(|| format!("{kind} {name}"))
        })
        .collect();
    assert!(
        unexpected.is_empty(),
        "refusing to run: the Turso test database must hold only {TURSO_TEST_TABLES}* tables and \
         no Herdlake objects, but it has: {}",
        unexpected.join(", ")
    );
}

/// Drops the test table and the Herdlake objects, also when the test fails.
struct TursoCleanup(Client, DbRef);

impl TursoCleanup {
    fn run(client: &Client, db: &DbRef) {
        let (client, db) = (client.clone(), db.clone());
        let _ = std::thread::spawn(move || {
            rt().block_on(async {
                let _ = herdlake_sources::uninstall(&client, &db).await;
                let dropped = client
                    .batch(
                        &db,
                        &[
                            format!("DROP TABLE IF EXISTS {TURSO_TABLE}"),
                            "DROP TABLE IF EXISTS _herdlake_changes".to_owned(),
                            "DROP TABLE IF EXISTS _herdlake_meta".to_owned(),
                        ],
                    )
                    .await;
                if let Err(e) = dropped {
                    eprintln!("could not clean up the Turso test tables: {e}");
                }
            })
        })
        .join();
    }
}

impl Drop for TursoCleanup {
    fn drop(&mut self) {
        Self::run(&self.0, &self.1);
    }
}

#[test]
#[ignore]
fn turso_through_the_sdk_matches_the_lake() {
    need_sdk!();
    let (client, db, url, token) = turso();
    turso_preflight(&client, &db);
    let cleanup = TursoCleanup(client.clone(), db.clone());
    let lake = sdk_lake();
    let serve = lake.serve("serve.log", &[]);
    let local = format!("http://{}", serve.listen_addr(Duration::from_secs(60)));
    let h = Harness::start_with(
        &local,
        &lake.log("harness.log"),
        false,
        &[
            ("HERDLAKE_TEST_LIBSQL_URL", url.as_str()),
            ("HERDLAKE_TEST_LIBSQL_TOKEN", token.as_str()),
        ],
    );
    let route = "/libsql/turso";
    h.post_retry(
        &format!("{route}/exec"),
        json!({ "statements": create_items(TURSO_TABLE, 30) }),
    );

    let mut rng = Rng::new(11);
    let mut tick = 0u64;
    let mut changes = 0u64;
    let start = Instant::now();
    while start.elapsed() < Duration::from_secs(30) {
        let n = 1 + rng.below(4);
        let statements: Vec<String> = (0..n)
            .map(|_| {
                tick += 1;
                random_change(&mut rng, tick).replace("items", TURSO_TABLE)
            })
            .collect();
        h.post_retry(
            &format!("{route}/exec"),
            json!({ "statements": statements }),
        );
        changes += n;
    }
    eprintln!("Turso: {changes} changes in {:?}", start.elapsed());
    let cfg = lake.config();
    let matched = Instant::now();
    wait_match(
        "turso",
        MATCH_TIMEOUT,
        || h.rows_retry(route, TURSO_TABLE),
        || lake_rows(&cfg, "libpush", TURSO_TABLE),
    );
    eprintln!(
        "Turso: the lake matched {:?} after the last write ({} rows)",
        matched.elapsed(),
        lake_rows(&cfg, "libpush", TURSO_TABLE).len()
    );
    assert_no_duplicates(&lake, "libpush", TURSO_TABLE);
    let dbs = registry(&lake, "libpush");
    assert_eq!(dbs.len(), 1);
    assert_eq!(dbs[0].db, "turso");
    let harness_log = h.log.clone();
    drop(h);
    let serve_log = serve.log.clone();
    stop(serve);
    for log in [serve_log, harness_log] {
        let text = std::fs::read_to_string(&log).unwrap_or_default();
        assert!(
            !text.contains(&token) && !text.contains(TOKEN),
            "a token appears in {}",
            log.display()
        );
    }
    drop(cleanup);
    // The cleanup left nothing behind.
    let left = rt()
        .block_on(client.batch(
            &db,
            &["SELECT name FROM sqlite_schema WHERE name LIKE 'herdlake_test_p3_%' OR name LIKE '\\_herdlake\\_%' ESCAPE '\\'".to_owned()],
        ))
        .unwrap();
    assert!(left[0].rows.is_empty(), "left in Turso: {:?}", left[0].rows);
}

// ---------------------------------------------------------------- real Cloudflare

const CF_WORKER: &str = "herdlake-test-p3";
const CF_D1: &str = "herdlake-test-p3-a";
/// Cloudflare API calls counted for each wrangler command.
const CALLS_PER_WRANGLER: u32 = 10;
/// Calls allowed to the whole test in five minutes.
const CALL_LIMIT: u32 = 360;
const CF_ROOMS: usize = 4;

fn wrangler_bin() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../validation/cloud/node_modules/.bin/wrangler")
}

fn random_hex(bytes: usize) -> String {
    use std::io::Read;
    let mut buf = vec![0u8; bytes];
    std::fs::File::open("/dev/urandom")
        .unwrap()
        .read_exact(&mut buf)
        .unwrap();
    buf.iter().map(|b| format!("{b:02x}")).collect()
}

/// A child process started in its own process group, the whole group
/// killed when dropped: the quick tunnel and `wrangler tail` (wrangler's
/// launcher runs the CLI as a child of its own, which would outlive a kill
/// of the launcher alone).
struct Killed(Child);

impl Killed {
    fn spawn(cmd: &mut Command) -> std::io::Result<Self> {
        use std::os::unix::process::CommandExt;
        cmd.process_group(0).spawn().map(Self)
    }
}

impl Drop for Killed {
    fn drop(&mut self) {
        let group = format!("-{}", self.0.id());
        let _ = Command::new("kill").args(["-KILL", "--", &group]).status();
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// Counts the test's Cloudflare API calls: its own (through the budget)
/// and [`CALLS_PER_WRANGLER`] for each wrangler command. Prints the total
/// when dropped, so the count shows also when the test fails.
struct ApiCount {
    budget: Arc<ApiBudget>,
    wrangler: std::cell::Cell<u32>,
    started: Instant,
}

impl ApiCount {
    fn total(&self) -> u32 {
        self.budget.used() + self.wrangler.get() * CALLS_PER_WRANGLER
    }
}

impl Drop for ApiCount {
    fn drop(&mut self) {
        println!(
            "Cloudflare API calls: {} in {:?} (test {}, {} wrangler commands counted as {})",
            self.total(),
            self.started.elapsed(),
            self.budget.used(),
            self.wrangler.get(),
            self.wrangler.get() * CALLS_PER_WRANGLER
        );
    }
}

/// Runs wrangler in `dir` (so no `.env` of the repository is read) with
/// its own login: the Cloudflare variables are removed from its
/// environment, so the `.env` API token (which may not change Workers) is
/// not used, and the account comes from the config. Returns stdout; stops
/// the test on failure with wrangler's output, the account id and the
/// `.env` token replaced.
struct Wrangler<'a> {
    dir: &'a Path,
    config: &'a Path,
    account: &'a str,
    token: &'a str,
    count: &'a ApiCount,
}

impl Wrangler<'_> {
    fn command(&self, args: &[&str]) -> Command {
        assert_test_name(CF_WORKER);
        self.count.wrangler.set(self.count.wrangler.get() + 1);
        let mut cmd = Command::new(wrangler_bin());
        cmd.args(args)
            .arg("--config")
            .arg(self.config)
            .current_dir(self.dir)
            .env_remove("CLOUDFLARE_ACCOUNT_ID")
            .env_remove("CLOUDFLARE_API_TOKEN")
            .env_remove("CF_ACCOUNT_ID")
            .env_remove("CF_API_TOKEN")
            .env("WRANGLER_SEND_METRICS", "false")
            .env("WRANGLER_LOG_PATH", self.dir.join("wrangler-logs"));
        cmd
    }

    fn run(&self, args: &[&str], stdin: Option<&str>) -> String {
        use std::io::Write;
        let mut child = self
            .command(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let mut input = child.stdin.take().unwrap();
        if let Some(s) = stdin {
            input.write_all(s.as_bytes()).unwrap();
        }
        drop(input);
        let out = child.wait_with_output().unwrap();
        // Error messages carry the account id in API paths.
        let clean = |b: &[u8]| {
            String::from_utf8_lossy(b)
                .replace(self.token, "<token>")
                .replace(self.account, "<account>")
        };
        let (stdout, stderr) = (clean(&out.stdout), clean(&out.stderr));
        for text in [&stdout, &stderr] {
            assert!(!text.contains("<token>"), "wrangler printed the API token");
        }
        if !out.status.success()
            && format!("{stdout}{stderr}").contains("No access to the specified resource")
        {
            panic!(
                "wrangler {}: its login may not change Workers in this account (it needs \
                 Workers Scripts Edit, and Workers Tail Read for the tail):\n{stderr}",
                args.first().unwrap_or(&"")
            );
        }
        assert!(
            out.status.success(),
            "wrangler {} failed:\n{stdout}\n{stderr}",
            args.first().unwrap_or(&"")
        );
        stdout
    }
}

/// Starts a quick tunnel to `local` and returns it with its public URL.
fn quick_tunnel(local: &str, log: &Path) -> (Killed, String) {
    let mut tunnel = Killed::spawn(
        Command::new("/opt/homebrew/bin/cloudflared")
            .args(["tunnel", "--no-autoupdate", "--url", local])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped()),
    )
    .expect("cloudflared at /opt/homebrew/bin/cloudflared");
    let err = tunnel.0.stderr.take().unwrap();
    let (tx, rx) = std::sync::mpsc::channel();
    let mut file = std::fs::File::create(log).unwrap();
    std::thread::spawn(move || {
        use std::io::Write;
        let mut sent = false;
        for line in BufReader::new(err).lines().map_while(Result::ok) {
            let _ = writeln!(file, "{line}");
            if !sent && let Some(at) = line.find("https://") {
                let url: String = line[at..]
                    .chars()
                    .take_while(|c| !c.is_whitespace() && *c != '|')
                    .collect();
                if url.ends_with(".trycloudflare.com") {
                    let _ = tx.send(url);
                    sent = true;
                }
            }
        }
    });
    let url = rx
        .recv_timeout(Duration::from_secs(60))
        .unwrap_or_else(|_| {
            panic!(
                "no quick tunnel URL; log:\n{}",
                std::fs::read_to_string(log).unwrap_or_default()
            )
        });
    (tunnel, url)
}

/// GETs `url` until it answers 200 (DNS for a new quick tunnel takes a
/// moment), at most `timeout`.
fn wait_ok(http: &reqwest::blocking::Client, url: &str, timeout: Duration) -> bool {
    let start = Instant::now();
    while start.elapsed() < timeout {
        if let Ok(r) = http.get(url).send()
            && r.status().is_success()
        {
            return true;
        }
        std::thread::sleep(Duration::from_secs(2));
    }
    false
}

/// Credentials, the API count and the D1 test database of a Cloudflare test.
struct Cloud {
    account: String,
    api_token: String,
    count: ApiCount,
    db: DbRef,
    client: Client,
}

fn cloud() -> Cloud {
    let account = env_var("CLOUDFLARE_ACCOUNT_ID").expect("CLOUDFLARE_ACCOUNT_ID is not set");
    let api_token = env_var("CLOUDFLARE_API_TOKEN").expect("CLOUDFLARE_API_TOKEN is not set");
    assert!(
        wrangler_bin().exists(),
        "wrangler is not installed at {}",
        wrangler_bin().display()
    );
    assert_test_name(CF_WORKER);
    assert_test_name(CF_D1);
    let budget = Arc::new(ApiBudget::for_share(0.3));
    let count = ApiCount {
        budget: budget.clone(),
        wrangler: std::cell::Cell::new(0),
        started: Instant::now(),
    };
    let d1 = D1Client::new(
        account.clone(),
        api_token.clone(),
        "herdlake-test-p3-*".to_owned(),
        budget,
    );
    let db = rt()
        .block_on(d1_test_database(&d1, CF_D1))
        .expect("the D1 test database");
    assert_test_name(&db.name);
    Cloud {
        account,
        api_token,
        count,
        db,
        client: Client::D1(d1),
    }
}

/// The deployable copy of test/remote/wrangler.jsonc in the lake's
/// directory: the D1 test database, the account (wrangler's login needs
/// it) and an absolute `main`.
fn wrangler_config(lake: &Lake, db: &DbRef, account: &str) -> PathBuf {
    let template = std::fs::read_to_string(sdk_dir().join("test/remote/wrangler.jsonc")).unwrap();
    let main = sdk_dir()
        .join("test/fixtures/worker.ts")
        .canonicalize()
        .unwrap();
    let config = lake.dir.path().join("wrangler.jsonc");
    std::fs::write(
        &config,
        template
            .replace("DATABASE_ID", &db.locator)
            .replace(
                "\"name\": \"herdlake-test-p3\",",
                &format!("\"name\": \"herdlake-test-p3\",\n  \"account_id\": {account:?},"),
            )
            .replace("../fixtures/worker.ts", main.to_str().unwrap()),
    )
    .unwrap();
    config
}

/// Deploys the fixture Worker reaching Herdlake at `public` with the given
/// secrets, starts `wrangler tail` into `tail_log`, and waits until the
/// Worker accepts the test secret. Returns its routes and the tail.
fn deploy(
    wrangler: &Wrangler,
    lake: &Lake,
    public: &str,
    push_token: &str,
    secret: &str,
    tail_log: &Path,
) -> (Routes, Killed) {
    let var = format!("HERDLAKE_URL:{public}");
    let deployed = wrangler.run(&["deploy", "--var", &var], None);
    let worker = deployed
        .split_whitespace()
        .find(|w| w.starts_with("https://") && w.ends_with(".workers.dev"))
        .unwrap_or_else(|| panic!("no workers.dev URL in the deploy output:\n{deployed}"))
        .to_owned();
    wrangler.run(&["secret", "put", "HERDLAKE_TOKEN"], Some(push_token));
    wrangler.run(&["secret", "put", "TEST_SECRET"], Some(secret));
    let tail = Killed::spawn(
        wrangler
            .command(&["tail", CF_WORKER, "--format", "json"])
            .stdin(Stdio::null())
            .stdout(std::fs::File::create(tail_log).unwrap())
            .stderr(std::fs::File::create(lake.log("tail.err")).unwrap()),
    )
    .unwrap();
    let routes = Routes::new(worker, String::new(), secret, &lake.log("serve.log"));
    // The new secret takes a moment to reach every location.
    let ready = Instant::now();
    while routes
        .try_post("/d1/a/query", json!({ "sql": "SELECT 1" }))
        .is_err()
    {
        assert!(
            ready.elapsed() < Duration::from_secs(120),
            "the Worker did not accept the test secret"
        );
        std::thread::sleep(Duration::from_secs(2));
    }
    // Let the tail connect before the writes.
    std::thread::sleep(Duration::from_secs(5));
    (routes, tail)
}

#[test]
#[ignore]
fn cloudflare_through_the_sdk_matches_the_lake() {
    need_sdk!();
    let Cloud {
        account,
        api_token,
        count,
        db,
        client,
    } = cloud();
    let started = count.started;
    let rt = rt();
    // A database left by an earlier run starts empty again.
    rt.block_on(async {
        let _ = herdlake_sources::uninstall(&client, &db).await;
        client
            .batch(
                &db,
                &[
                    "DROP TABLE IF EXISTS items".to_owned(),
                    "DROP TABLE IF EXISTS _herdlake_changes".to_owned(),
                    "DROP TABLE IF EXISTS _herdlake_meta".to_owned(),
                ],
            )
            .await
            .unwrap();
    });

    // Fresh secrets for this run; the Durable Objects are new ones too.
    let push_token = random_hex(24);
    let secret = random_hex(16);
    let run = random_hex(4);
    let source = |name: &str, kind: &str| {
        format!(
            "[[source]]\nname = {name:?}\nkind = {kind:?}\nmode = \"push\"\n\
             min_interval_ms = 100\ndiscover_interval_s = 1\n\n"
        )
    };
    // No platform credentials on the d1 source: no fallback poll, every
    // change arrives through the SDK.
    let lake = Lake::new(&format!(
        "[server]\nlisten = \"127.0.0.1:0\"\npush_token = {push_token:?}\n\n\
         [ingest]\ncommit_interval_ms = 500\n\n{}{}",
        source("d1push", "d1"),
        source("rooms", "do"),
    ));
    let serve = lake.serve("serve.log", &[]);
    let local = format!("http://{}", serve.listen_addr(Duration::from_secs(60)));
    let (tunnel, public) = quick_tunnel(&local, &lake.log("cloudflared.log"));
    eprintln!("quick tunnel up after {:?}", started.elapsed());
    let http = reqwest::blocking::Client::builder()
        .timeout(Duration::from_secs(30))
        .build()
        .unwrap();
    if !wait_ok(&http, &format!("{public}/healthz"), Duration::from_secs(30)) {
        // Often only this machine's resolver is slow to see the new name.
        eprintln!("the tunnel did not answer /healthz from here within 30 s; going on");
    }

    let config = wrangler_config(&lake, &db, &account);
    let wrangler = Wrangler {
        dir: lake.dir.path(),
        config: &config,
        account: &account,
        token: &api_token,
        count: &count,
    };
    let tail_log = lake.log("tail.log");
    let (routes, tail) = deploy(&wrangler, &lake, &public, &push_token, &secret, &tail_log);
    eprintln!("deployed after {:?}", started.elapsed());

    let mut targets = vec!["/d1/a".to_owned()];
    targets.extend((0..CF_ROOMS).map(|i| format!("/do/p3-{run}-{i}")));
    for t in &targets {
        routes.post_retry(
            &format!("{t}/exec"),
            json!({ "statements": create_items("items", 20) }),
        );
    }
    let mut rng = Rng::new(5);
    let mut tick = 0u64;
    let mut changes = 0u64;
    let writes = Instant::now();
    while writes.elapsed() < Duration::from_secs(60) {
        let t = &targets[rng.below(targets.len() as u64) as usize];
        let n = 1 + rng.below(4);
        let statements: Vec<String> = (0..n)
            .map(|_| {
                tick += 1;
                random_change(&mut rng, tick)
            })
            .collect();
        routes.post_retry(&format!("{t}/exec"), json!({ "statements": statements }));
        changes += n;
    }
    eprintln!("Cloudflare: {changes} changes in {:?}", writes.elapsed());
    let cfg = lake.config();
    let matching = Instant::now();
    wait_match(
        "real D1",
        MATCH_TIMEOUT,
        || routes.rows_retry("/d1/a", "items"),
        || lake_rows(&cfg, "d1push", "items"),
    );
    wait_match(
        "real Durable Objects",
        MATCH_TIMEOUT,
        || {
            let mut r: Vec<Row> = targets[1..]
                .iter()
                .flat_map(|t| routes.rows_retry(t, "items"))
                .collect();
            r.sort();
            r
        },
        || lake_rows(&cfg, "rooms", "items"),
    );
    eprintln!(
        "Cloudflare: the lake matched {:?} after the last write ({} D1 rows, {} DO rows)",
        matching.elapsed(),
        lake_rows(&cfg, "d1push", "items").len(),
        lake_rows(&cfg, "rooms", "items").len()
    );
    assert_no_duplicates(&lake, "d1push", "items");
    assert_no_duplicates(&lake, "rooms", "items");
    assert_eq!(registry(&lake, "d1push").len(), 1);
    assert_eq!(registry(&lake, "rooms").len(), CF_ROOMS);

    // Give the tail a moment for the last events, then stop everything.
    std::thread::sleep(Duration::from_secs(5));
    drop(tail);
    drop(tunnel);
    let serve_log = serve.log.clone();
    stop(serve);

    let tail_text = std::fs::read_to_string(&tail_log).unwrap_or_default();
    // The tail prints pretty JSON: count occurrences in a copy without the
    // space after each colon.
    let compact = tail_text.replace("\": ", "\":");
    let tail_lines = |needle: &str| compact.matches(needle).count();
    eprintln!(
        "wrangler tail: {} bytes, {} events with outcome ok, {} with console logs, {} warn-level logs; \
         occurrences of \"different request\": {}; \"Cannot perform I/O\": {}; \
         \"cross-request\": {}; outcome exception: {}; alarm events: {}; error-level logs: {}",
        tail_text.len(),
        tail_lines("\"outcome\":\"ok\""),
        tail_lines("\"logs\":[{"),
        tail_lines("\"level\":\"warn\""),
        tail_lines("different request"),
        tail_lines("Cannot perform I/O"),
        tail_lines("cross-request"),
        tail_lines("\"outcome\":\"exception\""),
        tail_lines("\"alarm\""),
        tail_lines("\"level\":\"error\""),
    );
    for (name, text) in [
        (
            "serve log",
            std::fs::read_to_string(&serve_log).unwrap_or_default(),
        ),
        ("tail", tail_text.clone()),
    ] {
        assert!(
            !text.contains(&push_token) && !text.contains(&api_token),
            "a token appears in the {name}"
        );
    }

    let total = count.total();
    println!("left in the account: Worker {CF_WORKER} (delete it first), D1 {CF_D1}");
    assert!(total < CALL_LIMIT, "{total} API calls");
}

/// A Durable Object session that runs out of time is retried by the
/// object's alarm. The object's snapshot goes in through a normal serve;
/// serve is then restarted on the same port with its commits stalled
/// (failpoint `stall_commit`, which holds commits with changes, not the
/// snapshot swap), so the session after a write never gets `idle` and
/// ends at the SDK's session limit (20 s in the fixture); serve is then
/// killed and started again. After the restart nothing touches the object
/// (the expected rows are known from what was written, and the lake is
/// polled directly). `wrangler tail` must show no request to the room
/// after the write and an alarm event after it: the write's own session
/// ended at its limit during the stall, so the session that delivered
/// the rows after the restart was started by an alarm. The source is read
/// once, at the end.
#[test]
#[ignore]
fn a_timed_out_durable_object_session_is_retried_by_its_alarm() {
    need_sdk!();
    let Cloud {
        account,
        api_token,
        count,
        db,
        ..
    } = cloud();
    let started = count.started;
    let push_token = random_hex(24);
    let secret = random_hex(16);
    let run = random_hex(4);
    let port = free_port();
    let lake = Lake::new(&format!(
        "[server]\nlisten = \"127.0.0.1:{port}\"\npg_listen = \"127.0.0.1:0\"\npush_token = {push_token:?}\n\n\
         [ingest]\ncommit_interval_ms = 500\n\n\
         [[source]]\nname = \"rooms\"\nkind = \"do\"\nmode = \"push\"\nmin_interval_ms = 100\ndiscover_interval_s = 1\n"
    ));
    let first = lake.serve("first.log", &[]);
    assert_eq!(first.listen_addr(Duration::from_secs(60)).port(), port);
    let local = format!("http://127.0.0.1:{port}");
    let (tunnel, public) = quick_tunnel(&local, &lake.log("cloudflared.log"));
    let http = reqwest::blocking::Client::builder()
        .timeout(Duration::from_secs(30))
        .build()
        .unwrap();
    if !wait_ok(&http, &format!("{public}/healthz"), Duration::from_secs(30)) {
        eprintln!("the tunnel did not answer /healthz from here within 30 s; going on");
    }
    let config = wrangler_config(&lake, &db, &account);
    let wrangler = Wrangler {
        dir: lake.dir.path(),
        config: &config,
        account: &account,
        token: &api_token,
        count: &count,
    };
    let tail_log = lake.log("tail.log");
    let (routes, tail) = deploy(&wrangler, &lake, &public, &push_token, &secret, &tail_log);
    eprintln!("deployed after {:?}", started.elapsed());

    let room = format!("/do/p5-{run}-alarm");
    routes.post_retry(
        &format!("{room}/exec"),
        json!({ "statements": create_items("items", 10) }),
    );
    let cfg = lake.config();
    wait_match(
        "after the snapshot",
        MATCH_TIMEOUT,
        || routes.rows_retry(&room, "items"),
        || lake_rows(&cfg, "rooms", "items"),
    );
    let before = lake_rows(&cfg, "rooms", "items");
    stop(first);
    lake.wait_lock_free();
    let stalled = lake.serve("stalled.log", &[("HERDLAKE_FAILPOINT", "stall_commit")]);
    assert_eq!(stalled.listen_addr(Duration::from_secs(60)).port(), port);
    let more: Vec<String> = (10..20)
        .map(|i| format!("INSERT INTO items (v, n) VALUES ('row {i}', {i})"))
        .collect();
    routes.post_retry(&format!("{room}/exec"), json!({ "statements": more }));
    let wrote = Instant::now();
    let wrote_ms = epoch_ms() as i64;
    while !stalled.log_text().contains("failpoint stall_commit") {
        assert!(
            wrote.elapsed() < Duration::from_secs(90),
            "serve never reached the stalled commit; log:\n{}",
            stalled.log_text()
        );
        std::thread::sleep(Duration::from_millis(500));
    }
    // The first session ends at its 20 s limit; its alarm (5 s later)
    // runs a second one that stalls too.
    std::thread::sleep(Duration::from_secs(35).saturating_sub(wrote.elapsed()));
    assert_eq!(
        lake_rows(&cfg, "rooms", "items"),
        before,
        "rows were committed while the commit thread was stalled"
    );
    stalled.kill();
    lake.wait_lock_free();
    // The rows the source must hold now: the first 10 and the 10 written
    // during the stall (ids 11 to 20), known without reading the object.
    let db = before.first().expect("rows before the stall").0.clone();
    let mut expected = before.clone();
    expected.extend((10..20).map(|i| (db.clone(), i + 1, Some(format!("row {i}")), Some(i))));
    expected.sort();
    let restarted_ms = epoch_ms() as i64;
    let serve = lake.serve("restart.log", &[]);
    assert_eq!(serve.listen_addr(Duration::from_secs(60)).port(), port);
    let restarted = Instant::now();
    // No request reaches the object after this point (no write, no read:
    // a read could rebuild an evicted object, whose constructor wakes the
    // server), so only its alarm can bring the rows in.
    loop {
        let mut got = lake_rows(&cfg, "rooms", "items");
        got.sort();
        if got == expected {
            break;
        }
        assert!(
            restarted.elapsed() < MATCH_TIMEOUT,
            "the rows did not arrive after the restart: lake {got:?}, expected {expected:?}"
        );
        std::thread::sleep(Duration::from_millis(500));
    }
    eprintln!(
        "the rows arrived {:?} after the restart, {:?} after the write",
        restarted.elapsed(),
        wrote.elapsed()
    );
    // Tail events arrive when an invocation ends; give the last ones time.
    std::thread::sleep(Duration::from_secs(20));
    drop(tail);
    drop(tunnel);
    let serve_log = serve.log.clone();
    stop(serve);
    let tail_text = std::fs::read_to_string(&tail_log).unwrap_or_default();
    // `wrangler tail --format json` prints one pretty JSON object per
    // event; an alarm event carries `scheduledTime` without a `cron`.
    let events: Vec<serde_json::Value> = serde_json::Deserializer::from_str(&tail_text)
        .into_iter::<serde_json::Value>()
        .map_while(Result::ok)
        .collect();
    let is_alarm = |e: &serde_json::Value| {
        !e["event"]["scheduledTime"].is_null() && e["event"]["cron"].is_null()
    };
    // The write's own session ended at its limit while serve was stalled,
    // long before the restart. With no request to the room after the
    // write, every later session, the one that delivered the rows
    // included, was started by an alarm. An alarm's event is stamped when
    // its invocation starts, which can be before the restart.
    // `eventTimestamp` is Cloudflare's clock and `wrote_ms` this one's:
    // count only events at least SKEW_MS after the write, so a few seconds
    // of skew cannot put the write's own request after it. The first alarm
    // comes about 25 s after the write (the 20 s session limit, then 5 s).
    const SKEW_MS: i64 = 5_000;
    let after_write = |e: &serde_json::Value| {
        e["eventTimestamp"]
            .as_i64()
            .is_some_and(|t| t > wrote_ms + SKEW_MS)
    };
    let alarms = events.iter().filter(|e| is_alarm(e)).count();
    let alarm_times: Vec<f64> = events
        .iter()
        .filter(|e| is_alarm(e) && after_write(e))
        .filter_map(|e| e["eventTimestamp"].as_i64())
        .map(|t| (t - restarted_ms) as f64 / 1000.0)
        .collect();
    let alarms_after = alarm_times.len();
    eprintln!("alarm events after the write, in s relative to the restart: {alarm_times:?}");
    let requests_after: Vec<String> = events
        .iter()
        .filter(|e| after_write(e))
        .filter_map(|e| e["event"]["request"]["url"].as_str())
        .filter(|u| u.contains(&room))
        .map(str::to_owned)
        .collect();
    let mut shapes: Vec<String> = events
        .iter()
        .map(|e| match e["event"].as_object() {
            Some(o) => o.keys().cloned().collect::<Vec<_>>().join(","),
            None => "none".to_owned(),
        })
        .collect();
    shapes.sort();
    shapes.dedup();
    eprintln!(
        "wrangler tail: {} events, event shapes {shapes:?}",
        events.len()
    );
    eprintln!(
        "wrangler tail: {} bytes, {alarms} alarm events, {alarms_after} after the write",
        tail_text.len()
    );
    for (name, text) in [
        (
            "serve log",
            std::fs::read_to_string(&serve_log).unwrap_or_default(),
        ),
        ("tail", tail_text.clone()),
    ] {
        assert!(
            !text.contains(&push_token) && !text.contains(&api_token),
            "a token appears in the {name}"
        );
    }
    assert!(
        requests_after.is_empty(),
        "requests reached the room after the write: {requests_after:?}"
    );
    assert!(
        alarms_after > 0,
        "wrangler tail shows no alarm event after the write ({alarms} in all)"
    );
    // One read of the source at the very end, after the verdict.
    let mut source = routes.rows_retry(&room, "items");
    source.sort();
    assert_eq!(source, expected, "the source differs from the rows written");
    println!("left in the account: Worker {CF_WORKER}, D1 {CF_D1}, Durable Object {room}");
    let total = count.total();
    assert!(total < CALL_LIMIT, "{total} API calls");
}
