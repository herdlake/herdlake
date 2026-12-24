//! An idle `serve` leaves the catalog database alone, still sees what
//! other processes write, and still retries work that failed.

mod common;
use common::*;
use herdlake_lake::{Role, open_lake};
use herdlake_testkit::PgTap;
use std::os::unix::process::ExitStatusExt;
use std::path::Path;
use std::time::{Duration, Instant};

/// The first snapshot of 100 tables alone takes about a minute.
const WAIT: Duration = Duration::from_secs(180);

/// One database with `tables` tables of one row each.
fn source_db(dir: &Path, tables: usize) {
    let c = rusqlite::Connection::open(dir.join("db00.db")).unwrap();
    for i in 0..tables {
        c.execute_batch(&format!(
            "CREATE TABLE t{i} (id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t{i} (v) VALUES ('a');"
        ))
        .unwrap();
    }
}

fn write(dir: &Path, sql: &str) {
    let c = rusqlite::Connection::open(dir.join("db00.db")).unwrap();
    c.busy_timeout(Duration::from_secs(10)).unwrap();
    c.execute_batch(sql).unwrap();
}

fn count(lake: &Lake, sql: &str) -> i64 {
    // The lake or the table may not exist yet.
    let Ok(conn) = open_lake(&lake.config().lake, Role::Query) else {
        return -1;
    };
    conn.query_row(sql, [], |r| r.get(0)).unwrap_or(-1)
}

fn wait_for(what: &str, mut ok: impl FnMut() -> bool) {
    let start = Instant::now();
    while !ok() {
        assert!(start.elapsed() < WAIT, "timed out: {what}");
        std::thread::sleep(Duration::from_millis(500));
    }
}

fn snapshots_open(lake: &Lake) -> i64 {
    count(
        lake,
        "SELECT count(*) FROM lake._herdlake.snapshots WHERE status IN ('requested', 'running', 'done')",
    )
}

fn setup(tables: usize, extra: &str) -> (tempfile::TempDir, Lake) {
    let dir = herdlake_testkit::sqlite_dir();
    source_db(dir.path(), tables);
    let lake = Lake::new(&format!(
        "{extra}\n{}",
        sqlite_source("files", dir.path(), "auto_install = true")
    ));
    (dir, lake)
}

fn wait_snapshotted(lake: &Lake, tables: usize) {
    let last = format!("SELECT count(*) FROM lake.files.t{}", tables - 1);
    wait_for("the first snapshot", || {
        count(lake, &last) == 1 && snapshots_open(lake) == 0
    });
}

/// Round trips to the catalog per second while nothing happens.
fn idle_rate(tables: usize) -> f64 {
    let (_dir, lake) = setup(tables, "");
    let tap = PgTap::start(&lake.db.url).unwrap();
    let text = std::fs::read_to_string(&lake.config).unwrap();
    std::fs::write(&lake.config, text.replace(&lake.db.url, &tap.url)).unwrap();
    let serve = lake.serve("log", &[]);
    let started = Instant::now();
    wait_snapshotted(&lake, tables);
    // The rounds after the last write, up to maintenance (every 10 s), and
    // the first compaction of the positions a minute after the start.
    let settled = (started + Duration::from_secs(70)).max(Instant::now() + Duration::from_secs(25));
    std::thread::sleep(settled - Instant::now());
    let (before, start) = (tap.trips(), Instant::now());
    std::thread::sleep(Duration::from_secs(30));
    let rate = (tap.trips() - before) as f64 / start.elapsed().as_secs_f64();
    println!("{tables} tables: {rate:.1} round trips/s");
    assert!(serve.stop().success());
    rate
}

#[test]
fn an_idle_serve_hardly_talks_to_the_catalog() {
    let few = std::thread::spawn(|| idle_rate(10));
    let many = idle_rate(100);
    let few = few.join().unwrap();
    assert!(few <= 5.0, "10 tables: {few:.1} round trips/s");
    assert!(many <= 5.0, "100 tables: {many:.1} round trips/s");
}

#[test]
fn an_idle_serve_takes_a_snapshot_another_process_requests() {
    let (_dir, lake) = setup(1, "");
    let serve = lake.serve("log", &[]);
    wait_snapshotted(&lake, 1);
    std::thread::sleep(Duration::from_secs(15));
    let conn = open_lake(&lake.config().lake, Role::Commit).unwrap();
    conn.execute_batch(
        "INSERT INTO lake._herdlake.snapshots (source, db, gen, tables, start_seq, progress, status) \
         SELECT 'files', db, max(gen) + 1, NULL, NULL, NULL, 'requested' \
         FROM lake._herdlake.snapshots GROUP BY db",
    )
    .unwrap();
    drop(conn);
    wait_for("the requested snapshot", || {
        serve.log_text().contains("snapshot requested") && snapshots_open(&lake) == 0
    });
    assert!(serve.stop().success());
}

#[test]
fn a_fold_that_failed_once_runs_again_without_new_writes() {
    let (dir, lake) = setup(1, "");
    // Leaves a change in the segment for the next start.
    let serve = lake.serve("log1", &[]);
    wait_snapshotted(&lake, 1);
    assert!(serve.stop().success());
    write(dir.path(), "INSERT INTO t0 (v) VALUES ('b')");
    let serve = lake.serve("log2", &[("HERDLAKE_FAILPOINT", "fold_fails")]);
    wait_for("the fold after the failed one", || {
        count(&lake, "SELECT count(*) FROM lake.files.t0") == 2
    });
    assert!(serve.log_text().contains("fold failed; retrying"));
    assert!(serve.stop().success());
}

#[test]
fn maintenance_that_failed_once_runs_again_without_new_writes() {
    let (dir, lake) = setup(
        1,
        "[maintenance]\nflush_rows = 100\nmaintenance_interval_s = 3\n",
    );
    // A first run creates the table; the rows come while serve is stopped,
    // so the failed round is followed by no write.
    let serve = lake.serve("log1", &[]);
    wait_snapshotted(&lake, 1);
    assert!(serve.stop().success());
    write(
        dir.path(),
        "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 150) \
         INSERT INTO t0 (v) SELECT 'x' || i FROM n",
    );
    let serve = lake.serve("log", &[("HERDLAKE_FAILPOINT", "maintenance_fails")]);
    wait_for("the flush after the failed round", || {
        count(
            &lake,
            "SELECT count(*) FROM ducklake_list_files('lake', 't0', schema => 'files')",
        ) > 0
    });
    assert!(serve.log_text().contains("maintenance failed"));
    assert!(serve.stop().success());
}

/// The `search_path` of the catalog connection finds another table named
/// like DuckLake's, or no such table at all.
#[test]
fn the_search_path_of_the_catalog_does_not_matter() {
    for (path, stale) in [("other", true), ("nothing", false)] {
        let (dir, lake) = setup(1, "");
        let mut pg = postgres::Client::connect(&lake.db.url, postgres::NoTls).unwrap();
        if stale {
            pg.batch_execute(
                "CREATE SCHEMA other; CREATE TABLE other.ducklake_snapshot (snapshot_id BIGINT); \
                 INSERT INTO other.ducklake_snapshot VALUES (7);",
            )
            .unwrap();
        }
        let text = std::fs::read_to_string(&lake.config).unwrap();
        let url = format!(
            "{}?options=-csearch_path%3D{path}%2Cpg_catalog",
            lake.db.url
        );
        std::fs::write(&lake.config, text.replace(&lake.db.url, &url)).unwrap();
        let mut serve = lake.serve("log", &[]);
        wait_snapshotted(&lake, 1);
        write(dir.path(), "INSERT INTO t0 (v) VALUES ('b')");
        wait_for("the fold", || {
            count(&lake, "SELECT count(*) FROM lake.files.t0") == 2
        });
        assert!(serve.wait_exit(Duration::from_secs(3)).is_none(), "{path}");
        assert!(serve.stop().success());
    }
}

/// `maintained_at` (Unix seconds) of the lake, if a full maintenance round
/// was recorded.
fn maintained_at(lake: &Lake) -> Option<i64> {
    let mut pg = postgres::Client::connect(&lake.db.url, postgres::NoTls).unwrap();
    pg.query_opt(
        "SELECT v FROM herdlake.lake_state WHERE workspace_id = 'default' AND k = 'maintained_at'",
        &[],
    )
    .ok()
    .flatten()
    .map(|r| r.get(0))
}

/// Live Parquet data files of the lake.
fn data_files(lake: &Lake) -> i64 {
    let mut pg = postgres::Client::connect(&lake.db.url, postgres::NoTls).unwrap();
    pg.query_one(
        "SELECT count(*) FROM ducklake_data_file WHERE end_snapshot IS NULL",
        &[],
    )
    .unwrap()
    .get(0)
}

/// No maintenance while running; `after` decides whether a stop does a
/// round. Small flushes, so a round writes Parquet files.
fn stop_round_lake(after: u64) -> (tempfile::TempDir, Lake) {
    setup(
        1,
        &format!(
            "[maintenance]\nmaintenance_interval_s = 3600\nflush_rows = 100\n\
             stop_round_after_s = {after}\nstop_round_budget_s = 60\n"
        ),
    )
}

/// `n` rows in batches of 5, so each commit stays below the inlining
/// limit and the rows wait in the catalog for a flush.
fn insert_rows(dir: &Path, n: usize) {
    for b in 0..n.div_ceil(5) {
        let values: Vec<String> = (b * 5..((b + 1) * 5).min(n))
            .map(|i| format!("('r{i}')"))
            .collect();
        write(
            dir,
            &format!("INSERT INTO t0 (v) VALUES {};", values.join(", ")),
        );
        std::thread::sleep(Duration::from_millis(50));
    }
}

#[test]
fn a_stop_runs_maintenance_when_it_is_due() {
    let (dir, lake) = stop_round_lake(1);
    let serve = lake.serve("serve.log", &[]);
    serve.wait_ready(WAIT);
    wait_snapshotted(&lake, 1);
    // Above flush_rows, below the inlining limit (200) of one fold.
    insert_rows(dir.path(), 150);
    wait_for("the rows", || {
        count(&lake, "SELECT count(*) FROM lake.files.t0") == 151
    });
    std::thread::sleep(Duration::from_secs(2));
    let before = data_files(&lake);
    assert_eq!(maintained_at(&lake), None);
    let log = serve.log.clone();
    assert!(serve.stop().success());
    let text = std::fs::read_to_string(log).unwrap();
    assert!(text.contains("maintenance at stop"), "{text}");
    assert!(maintained_at(&lake).is_some(), "{text}");
    assert!(data_files(&lake) > before, "no rows were flushed: {text}");
    assert_eq!(count(&lake, "SELECT count(*) FROM lake.files.t0"), 151);
}

#[test]
fn a_stop_skips_maintenance_when_it_is_not_due() {
    let (dir, lake) = stop_round_lake(3600);
    let serve = lake.serve("first.log", &[]);
    serve.wait_ready(WAIT);
    wait_snapshotted(&lake, 1);
    assert!(serve.stop().success());
    // A new lake was never maintained: the first stop does a round.
    let first = maintained_at(&lake).expect("the first stop recorded its round");

    let serve = lake.serve("second.log", &[]);
    serve.wait_ready(WAIT);
    insert_rows(dir.path(), 10);
    wait_for("the rows", || {
        count(&lake, "SELECT count(*) FROM lake.files.t0") == 11
    });
    let log = serve.log.clone();
    assert!(serve.stop().success());
    let text = std::fs::read_to_string(log).unwrap();
    assert!(!text.contains("maintenance at stop"), "{text}");
    assert_eq!(maintained_at(&lake), Some(first));
}

#[test]
fn a_killed_stop_round_loses_nothing() {
    let (dir, lake) = stop_round_lake(1);
    let serve = lake.serve("crash.log", &[("HERDLAKE_FAILPOINT", "stop_round_kill")]);
    serve.wait_ready(WAIT);
    wait_snapshotted(&lake, 1);
    // Below the inlining limit (200) of one fold, so the round flushes.
    insert_rows(dir.path(), 150);
    wait_for("the rows", || {
        count(&lake, "SELECT count(*) FROM lake.files.t0") == 151
    });
    let log = serve.log.clone();
    let status = serve.stop();
    assert_eq!(status.signal(), Some(6), "{status:?}");
    let text = std::fs::read_to_string(log).unwrap();
    assert!(text.contains("failpoint stop_round_kill"), "{text}");
    assert_eq!(maintained_at(&lake), None);

    lake.wait_lock_free();
    let serve = lake.serve("restart.log", &[]);
    serve.wait_ready(WAIT);
    insert_rows(dir.path(), 5);
    wait_for("the rows", || {
        count(&lake, "SELECT count(*) FROM lake.files.t0") == 156
    });
    assert!(serve.stop().success());
    assert!(maintained_at(&lake).is_some());
    assert_eq!(count(&lake, "SELECT count(*) FROM lake.files.t0"), 156);
}

/// Runs `serve --until-caught-up` with `args` and waits for it to exit, at
/// most `limit`. Returns the exit code, how long it ran and its log.
fn run_until_caught_up(
    lake: &Lake,
    args: &[&str],
    log: &str,
    limit: Duration,
) -> (i32, Duration, String) {
    let path = lake.log(log);
    let out = std::fs::File::create(&path).unwrap();
    let started = Instant::now();
    let mut child = std::process::Command::new(bin())
        .args(["serve", "-c"])
        .arg(&lake.config)
        .args(args)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(out)
        .spawn()
        .unwrap();
    let status = loop {
        if let Some(s) = child.try_wait().unwrap() {
            break s;
        }
        if started.elapsed() > limit {
            child.kill().unwrap();
            child.wait().unwrap();
            panic!(
                "serve ran past {limit:?}:\n{}",
                std::fs::read_to_string(&path).unwrap_or_default()
            );
        }
        std::thread::sleep(Duration::from_millis(100));
    };
    let text = std::fs::read_to_string(&path).unwrap_or_default();
    let code = status
        .code()
        .unwrap_or_else(|| panic!("serve was killed: {status:?}\n{text}"));
    (code, started.elapsed(), text)
}

/// A lake of the SQLite databases `dbs` in `dir`, first snapshot taken.
fn caught_up_lake(dir: &Path, dbs: &[String], rows: usize) -> Lake {
    sqlite_dbs(dir, dbs, rows);
    let lake = Lake::new(&sqlite_source("files", dir, "auto_install = true"));
    let serve = lake.serve("setup.log", &[]);
    serve.wait_ready(WAIT);
    let cfg = lake.config();
    wait_match(
        "the first snapshots",
        WAIT,
        || sqlite_rows(dir, dbs),
        || lake_rows(&cfg, "files", "items"),
    );
    assert!(serve.stop().success());
    lake
}

#[test]
fn until_caught_up_stops_after_one_round() {
    let dir = herdlake_testkit::sqlite_dir();
    let dbs = names("db", 3);
    let lake = caught_up_lake(dir.path(), &dbs, 20);
    let mut rng = Rng::new(7);
    for (i, db) in dbs.iter().enumerate() {
        let c = rusqlite::Connection::open(dir.path().join(format!("{db}.db"))).unwrap();
        for tick in 0..10 {
            c.execute_batch(&random_change(&mut rng, (i * 10 + tick) as u64))
                .unwrap();
        }
    }
    let (code, took, log) = run_until_caught_up(
        &lake,
        &["--until-caught-up"],
        "run.log",
        Duration::from_secs(60),
    );
    assert_eq!(code, 0, "{log}");
    assert!(took < Duration::from_secs(30), "{took:?}\n{log}");
    let cfg = lake.config();
    assert_eq!(
        sqlite_rows(dir.path(), &dbs),
        lake_rows(&cfg, "files", "items")
    );
}

#[test]
fn a_first_snapshot_spans_several_runs() {
    let dir = herdlake_testkit::sqlite_dir();
    let dbs = names("db", 20);
    sqlite_dbs(dir.path(), &dbs, 20_000);
    let lake = Lake::new(&sqlite_source("files", dir.path(), "auto_install = true"));
    let mut codes = Vec::new();
    let mut logs = String::new();
    loop {
        let (code, _, log) = run_until_caught_up(
            &lake,
            &["--until-caught-up", "--max-run-s", "5"],
            &format!("run{}.log", codes.len()),
            Duration::from_secs(60),
        );
        // The lock check of the last loop may still be closing its
        // connection: not a run.
        if code == 3 {
            std::thread::sleep(Duration::from_secs(1));
            continue;
        }
        logs.push_str(&log);
        codes.push(code);
        assert!(code == 0 || code == 4, "exit {code}:\n{log}");
        if code == 0 {
            break;
        }
        assert!(codes.len() < 40, "never caught up: {codes:?}");
        lake.wait_lock_free();
    }
    assert_eq!(codes[0], 4, "{codes:?}");
    let cfg = lake.config();
    assert_eq!(
        sqlite_rows(dir.path(), &dbs),
        lake_rows(&cfg, "files", "items")
    );
    for db in &dbs {
        let swaps = logs
            .lines()
            .filter(|l| l.contains("snapshot swapped in") && l.contains(&format!("db={db}")))
            .count();
        assert_eq!(swaps, 1, "{db}: {swaps} swaps over {} runs", codes.len());
    }
}

#[test]
fn an_unreachable_database_ends_with_4() {
    let dir = herdlake_testkit::sqlite_dir();
    let dbs = names("db", 2);
    // An existing lake: a new one may take the whole run to start.
    let lake = caught_up_lake(dir.path(), &dbs, 10);
    // Listed, but not a database.
    std::fs::write(
        dir.path().join("broken.db"),
        "not a database file, just text",
    )
    .unwrap();
    let (code, took, log) = run_until_caught_up(
        &lake,
        &["--until-caught-up", "--max-run-s", "10"],
        "run.log",
        Duration::from_secs(60),
    );
    assert_eq!(code, 4, "{log}");
    assert!(took < Duration::from_secs(25), "{took:?}\n{log}");
    let behind = log
        .lines()
        .find(|l| l.contains("not caught up"))
        .unwrap_or_else(|| panic!("no list of what is behind:\n{log}"));
    assert!(behind.contains("files/broken"), "{behind}");
    assert!(!behind.contains("files/db00"), "{behind}");
}

#[test]
fn max_run_without_until_caught_up_is_a_usage_error() {
    let lake = Lake::new("");
    let out = lake.run(&["serve", "--max-run-s", "5"]);
    assert_eq!(
        out.status.code(),
        Some(2),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    for bad in ["0", "3601"] {
        let out = lake.run(&["serve", "--until-caught-up", "--max-run-s", bad]);
        assert_eq!(out.status.code(), Some(2), "{bad}");
    }
}
