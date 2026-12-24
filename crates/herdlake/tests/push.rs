//! End-to-end correctness of push ingest: `herdlake serve` takes jobs to
//! testkit [`Agent`]s, which play the SDK on SQLite files while writers
//! change those files. The lake must end up equal to the files, with no
//! change log row written twice, through concurrency, the fallback poll,
//! crashes, lost results, migrations, restores and uninstalls.

mod common;

use std::os::unix::process::ExitStatusExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use common::*;
use herdlake_lake::Registry;
use herdlake_testkit::push::Agent;
use herdlake_testkit::sqlite_dir;

const TOKEN: &str = "push-e2e-test-token-0123456789";
/// Longest single agent session.
const SESSION: Duration = Duration::from_secs(10);

/// Quick commits and folds, small snapshot pages.
fn ingest_section() -> &'static str {
    "[ingest]\ncommit_interval_ms = 200\nfold_interval_ms = 400\nsnapshot_page_rows = 50\n\n"
}

/// A lake with a push source `app` on `port`; `extra` goes into the
/// source section.
fn push_lake(port: u16, extra: &str) -> Lake {
    Lake::new(&format!(
        "{}\n{}\n{}",
        server_section(port, TOKEN),
        ingest_section(),
        push_source("app", extra)
    ))
}

fn path_key(dir: &Path) -> String {
    format!("path = {:?}\n", dir.display().to_string())
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .unwrap()
}

fn url_of(serve: &Serve) -> String {
    format!("http://{}", serve.listen_addr(Duration::from_secs(60)))
}

fn agents(url: &str, dir: &Path, dbs: &[String]) -> Vec<Arc<Agent>> {
    dbs.iter()
        .map(|db| {
            Arc::new(Agent::new(
                url,
                TOKEN,
                "app",
                db,
                dir.join(format!("{db}.db")),
            ))
        })
        .collect()
}

fn db_path(dir: &Path, db: &str) -> PathBuf {
    dir.join(format!("{db}.db"))
}

fn open(dir: &Path, db: &str) -> rusqlite::Connection {
    let c = rusqlite::Connection::open(db_path(dir, db)).unwrap();
    c.busy_timeout(Duration::from_secs(30)).unwrap();
    c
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

fn assert_no_duplicates(lake: &Lake, what: &str) {
    let dup = duplicate_log_rows(&lake.config(), "app", "items");
    assert!(dup.is_empty(), "{what}: duplicated log rows {dup:?}");
}

/// Finished snapshots of `items` in the lake: each writes one `reset` row
/// to the change log.
fn snapshots(lake: &Lake) -> i64 {
    let conn = herdlake_lake::open_lake(&lake.config().lake, herdlake_lake::Role::Commit).unwrap();
    let Some(layout) = herdlake_lake::Catalog::new(&conn)
        .layout("app", "items")
        .unwrap()
    else {
        return 0;
    };
    conn.query_row(
        &format!("SELECT count(*) FROM {} WHERE op = 'reset'", layout.log),
        [],
        |r| r.get(0),
    )
    .unwrap()
}

/// A writer thread: bursts of 1 to 4 random changes in one transaction,
/// on a random database each time, counting the bursts per database.
struct Bursts {
    stop: Arc<AtomicBool>,
    counts: Arc<Vec<AtomicU64>>,
    changes: Arc<AtomicU64>,
    thread: Option<JoinHandle<()>>,
}

impl Bursts {
    fn start(dir: &Path, dbs: &[String], seed: u64, pause: Duration) -> Self {
        let stop = Arc::new(AtomicBool::new(false));
        let counts: Arc<Vec<AtomicU64>> = Arc::new(dbs.iter().map(|_| AtomicU64::new(0)).collect());
        let changes = Arc::new(AtomicU64::new(0));
        let thread = {
            let (stop, counts, changes) = (stop.clone(), counts.clone(), changes.clone());
            let conns: Vec<_> = dbs.iter().map(|db| open(dir, db)).collect();
            std::thread::spawn(move || {
                let mut rng = Rng::new(seed);
                let mut tick = 0u64;
                while !stop.load(Ordering::SeqCst) {
                    let i = rng.below(conns.len() as u64) as usize;
                    let n = 1 + rng.below(4);
                    let mut sql = String::from("BEGIN IMMEDIATE;");
                    for _ in 0..n {
                        tick += 1;
                        sql += &random_change(&mut rng, tick);
                        sql += ";";
                    }
                    sql += "COMMIT;";
                    if conns[i].execute_batch(&sql).is_ok() {
                        changes.fetch_add(n, Ordering::SeqCst);
                        counts[i].fetch_add(1, Ordering::SeqCst);
                    } else {
                        let _ = conns[i].execute_batch("ROLLBACK");
                    }
                    std::thread::sleep(pause);
                }
            })
        };
        Self {
            stop,
            counts,
            changes,
            thread: Some(thread),
        }
    }

    /// Stops the writer; returns the changes made.
    fn stop(mut self) -> u64 {
        self.stop.store(true, Ordering::SeqCst);
        if let Some(t) = self.thread.take() {
            t.join().unwrap();
        }
        self.changes.load(Ordering::SeqCst)
    }
}

impl Drop for Bursts {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Pace {
    /// Sync after every burst, as the SDK does after each write.
    EveryBurst,
    /// Sync only once the burst count is even: the other bursts are left
    /// to the fallback poll.
    EveryOtherBurst,
}

/// One task per agent, syncing as `pace` says. A failed session (serve
/// down, a 503) or one that ran out of time is retried after 300 ms, as
/// the SDK retries; a session that ends `idle` is the last until the next
/// write.
struct Fleet {
    stop: Arc<AtomicBool>,
    tasks: Vec<tokio::task::JoinHandle<(u32, u32)>>,
}

impl Fleet {
    fn start(
        rt: &tokio::runtime::Runtime,
        agents: &[Arc<Agent>],
        counts: &Arc<Vec<AtomicU64>>,
        index: impl Fn(usize) -> usize,
        pace: Pace,
    ) -> Self {
        let stop = Arc::new(AtomicBool::new(false));
        let tasks = agents
            .iter()
            .enumerate()
            .map(|(k, agent)| {
                let (agent, counts, stop) = (agent.clone(), counts.clone(), stop.clone());
                let i = index(k);
                rt.spawn(async move {
                    let (mut sessions, mut errors) = (0u32, 0u32);
                    // Every agent connects once at the start.
                    let mut seen = u64::MAX;
                    let mut retry = false;
                    loop {
                        // Read before the count: after a stop, the count is final.
                        let stopping = stop.load(Ordering::SeqCst);
                        let now = counts[i].load(Ordering::SeqCst);
                        let due = seen == u64::MAX
                            || retry
                            || (now != seen && (pace == Pace::EveryBurst || now % 2 == 0));
                        if !due {
                            if stopping {
                                break;
                            }
                            tokio::time::sleep(Duration::from_millis(10)).await;
                            continue;
                        }
                        seen = now;
                        sessions += 1;
                        match agent.sync(SESSION).await {
                            Ok(run) => retry = !run.idle,
                            Err(e) => {
                                // A 503 asks the SDK to retry (a turn that
                                // failed, for example on a lake conflict);
                                // anything else is an error.
                                if !format!("{e:#}").contains("answered 503") {
                                    eprintln!("session of {} failed: {e:#}", agent.db);
                                    errors += 1;
                                }
                                retry = true;
                                tokio::time::sleep(Duration::from_millis(300)).await;
                            }
                        }
                    }
                    (sessions, errors)
                })
            })
            .collect();
        Self { stop, tasks }
    }

    /// Lets every agent finish: it syncs what the writers wrote (call this
    /// once they stopped) until a session ends `idle`, and then stops.
    /// Returns the sessions and the failed ones, not counting those that
    /// got a 503 (retried, as the SDK does).
    fn stop(self, rt: &tokio::runtime::Runtime) -> (u32, u32) {
        self.stop.store(true, Ordering::SeqCst);
        rt.block_on(async {
            let mut total = (0, 0);
            for t in self.tasks {
                let (s, e) = t.await.unwrap();
                total.0 += s;
                total.1 += e;
            }
            total
        })
    }
}

/// Sessions of every agent until the lake equals `source()`.
fn sync_until_match(
    rt: &tokio::runtime::Runtime,
    lake: &Lake,
    agents: &[Arc<Agent>],
    what: &str,
    mut source: impl FnMut() -> Vec<Row>,
) {
    let start = Instant::now();
    loop {
        rt.block_on(async {
            for a in agents {
                let _ = a.sync(SESSION).await;
            }
        });
        let (s, l) = (source(), lake.lake_rows("app"));
        if s == l {
            return;
        }
        if start.elapsed() > Duration::from_secs(90) {
            let missing: Vec<&Row> = s.iter().filter(|r| !l.contains(r)).take(5).collect();
            let extra: Vec<&Row> = l.iter().filter(|r| !s.contains(r)).take(5).collect();
            panic!(
                "{what}: no match after 90 s: {} file rows, {} lake rows; missing {missing:?}; extra {extra:?}",
                s.len(),
                l.len()
            );
        }
        std::thread::sleep(Duration::from_millis(300));
    }
}

#[test]
fn many_databases_push_concurrently_and_match() {
    let dir = sqlite_dir();
    let dbs = names("db", 20);
    sqlite_dbs(dir.path(), &dbs, 200);
    let lake = push_lake(0, "");
    let serve = lake.serve("serve.log", &[]);
    let url = url_of(&serve);
    let rt = runtime();
    let agents = agents(&url, dir.path(), &dbs);
    let bursts = Bursts::start(dir.path(), &dbs, 11, Duration::from_millis(20));
    let fleet = Fleet::start(&rt, &agents, &bursts.counts, |k| k, Pace::EveryBurst);
    std::thread::sleep(Duration::from_secs(60));
    let changes = bursts.stop();
    let (sessions, errors) = fleet.stop(&rt);
    assert_eq!(errors, 0, "failed sessions; log:\n{}", serve.log_text());
    // Every agent's last session ended `idle` after the last write, and
    // nothing else reads the files (no fallback, no periodic poll): `idle`
    // means the lake holds it all, at once.
    assert_eq!(
        lake.lake_rows("app"),
        sqlite_rows(dir.path(), &dbs),
        "20 pushed databases: the lake does not match after every SDK got idle"
    );
    assert_no_duplicates(&lake, "20 pushed databases");
    stop(serve);
    println!("{changes} changes, {sessions} sessions");
}

#[test]
fn push_and_poll_together_neither_duplicate_nor_miss() {
    let dir = sqlite_dir();
    let dbs = names("db", 8);
    sqlite_dbs(dir.path(), &dbs, 200);
    let lake = push_lake(0, &format!("{}max_interval_s = 1\n", path_key(dir.path())));
    let serve = lake.serve("serve.log", &[]);
    let url = url_of(&serve);
    let rt = runtime();
    let agents = agents(&url, dir.path(), &dbs);
    let bursts = Bursts::start(dir.path(), &dbs, 22, Duration::from_millis(150));
    let fleet = Fleet::start(&rt, &agents, &bursts.counts, |k| k, Pace::EveryOtherBurst);
    std::thread::sleep(Duration::from_secs(30));
    let changes = bursts.stop();
    let (sessions, errors) = fleet.stop(&rt);
    assert_eq!(errors, 0, "failed sessions; log:\n{}", serve.log_text());
    // No more sessions: the fallback poll reads what is left, at least one
    // more change in every database.
    let mut rng = Rng::new(23);
    for (k, db) in dbs.iter().enumerate() {
        open(dir.path(), db)
            .execute_batch(&random_change(&mut rng, 1_000_000 + k as u64))
            .unwrap();
    }
    wait_match(
        "push and poll",
        Duration::from_secs(60),
        || sqlite_rows(dir.path(), &dbs),
        || lake.lake_rows("app"),
    );
    assert_no_duplicates(&lake, "push and poll");
    stop(serve);
    println!("{changes} changes, {sessions} sessions");
}

#[test]
fn kill_dash_9_mid_push_recovers() {
    for fp in ["after_push_result", "after_commit", "after_snapshot_page"] {
        let dir = sqlite_dir();
        let dbs = names("db", 4);
        sqlite_dbs(dir.path(), &dbs, 400);
        let port = free_port();
        let lake = push_lake(port, "");
        let rt = runtime();
        let url = format!("http://127.0.0.1:{port}");
        let agents = agents(&url, dir.path(), &dbs);
        let bursts = Bursts::start(dir.path(), &dbs, 33, Duration::from_millis(5));

        let mut serve = lake.serve("crash.log", &[("HERDLAKE_FAILPOINT", fp)]);
        assert_eq!(serve.listen_addr(Duration::from_secs(60)).port(), port);
        let fleet = Fleet::start(&rt, &agents, &bursts.counts, |k| k, Pace::EveryBurst);
        let status = serve
            .wait_exit(Duration::from_secs(120))
            .unwrap_or_else(|| {
                panic!(
                    "{fp}: serve did not hit the failpoint; log:\n{}",
                    serve.log_text()
                )
            });
        assert_eq!(
            status.signal(),
            Some(6),
            "{fp}: expected an abort, got {status:?}; log:\n{}",
            serve.log_text()
        );
        assert!(
            serve.log_text().contains(&format!("failpoint {fp}")),
            "{fp}: no failpoint line; log:\n{}",
            serve.log_text()
        );
        drop(serve);

        lake.wait_lock_free();
        let serve = lake.serve("restart.log", &[]);
        assert_eq!(serve.listen_addr(Duration::from_secs(60)).port(), port);
        std::thread::sleep(Duration::from_secs(3));
        let changes = bursts.stop();
        let (sessions, errors) = fleet.stop(&rt);
        sync_until_match(&rt, &lake, &agents, fp, || sqlite_rows(dir.path(), &dbs));
        assert_no_duplicates(&lake, fp);
        stop(serve);
        println!("{fp}: ok after {changes} changes, {sessions} sessions ({errors} failed)");
    }
}

/// What the Durable Object adapter does after a write: one session; a
/// failed one (an error, a 503) or one that ran out of time is retried by
/// its alarm after a growing delay; `idle` ends the work for good, with no
/// other session until the next write. Returns the sessions it took.
fn sync_like_a_durable_object(rt: &tokio::runtime::Runtime, agent: &Agent) -> u32 {
    let start = Instant::now();
    let mut delay = Duration::from_millis(200);
    let mut sessions = 0;
    loop {
        sessions += 1;
        if let Ok(run) = rt.block_on(agent.sync(SESSION))
            && run.idle
        {
            return sessions;
        }
        assert!(
            start.elapsed() < Duration::from_secs(150),
            "no idle within 150 s"
        );
        std::thread::sleep(delay);
        delay = (delay * 2).min(Duration::from_secs(2));
    }
}

/// The SDK takes `idle` as synced: it runs nothing more until the next
/// write or its own retry of a failed session. Here the agent behaves
/// exactly so, and the lake must hold every change the moment the agent
/// gets `idle`: after the first snapshot, across a kill -9 while the
/// changes read wait for their commit, and across a turn that fails on
/// the server.
#[test]
fn idle_means_committed_for_an_sdk_that_stops_at_idle() {
    let dir = sqlite_dir();
    let dbs = vec!["a".to_owned()];
    sqlite_dbs(dir.path(), &dbs, 100);
    let port = free_port();
    let lake = push_lake(port, "");
    let rt = runtime();
    let url = format!("http://127.0.0.1:{port}");
    let a = agents(&url, dir.path(), &dbs).remove(0);
    let rows = || sqlite_rows(dir.path(), &dbs);
    let mut rng = Rng::new(99);

    // The first connection: snapshot, then idle.
    let serve = lake.serve("serve.log", &[]);
    assert_eq!(serve.listen_addr(Duration::from_secs(60)).port(), port);
    sync_like_a_durable_object(&rt, &a);
    assert_eq!(
        lake.lake_rows("app"),
        rows(),
        "idle before the snapshot was in the lake"
    );
    stop(serve);

    // A restart whose commits hang: the changes the session reads are
    // never committed. It is killed while that lasts, well after `hold`,
    // when an `idle` would have ended the session.
    let serve = lake.serve("stall.log", &[("HERDLAKE_FAILPOINT", "stall_commit")]);
    assert_eq!(serve.listen_addr(Duration::from_secs(60)).port(), port);
    write_changes(dir.path(), &mut rng, 0..20);
    let sessions = std::thread::scope(|scope| {
        let driver = scope.spawn(|| sync_like_a_durable_object(&rt, &a));
        let start = Instant::now();
        while !serve.log_text().contains("failpoint stall_commit") {
            assert!(
                start.elapsed() < Duration::from_secs(60),
                "no commit stalled; log:\n{}",
                serve.log_text()
            );
            std::thread::sleep(Duration::from_millis(50));
        }
        std::thread::sleep(Duration::from_secs(4));
        serve.kill();
        lake.wait_lock_free();
        let serve = lake.serve("restart.log", &[]);
        assert_eq!(serve.listen_addr(Duration::from_secs(60)).port(), port);
        (driver.join().unwrap(), serve)
    });
    let (sessions, serve) = sessions;
    assert!(
        sessions >= 2,
        "the session ended idle before its changes were committed"
    );
    assert_eq!(
        lake.lake_rows("app"),
        rows(),
        "idle after the restart, but changes are missing"
    );

    // A turn that fails on the server: the result of the read job cannot
    // be read. The session must not end idle; its retry brings the changes.
    write_changes(dir.path(), &mut rng, 100..120);
    a.corrupt_next_result();
    let sessions = sync_like_a_durable_object(&rt, &a);
    assert!(sessions >= 2, "the failed turn was answered idle");
    assert_eq!(
        lake.lake_rows("app"),
        rows(),
        "idle after a failed turn, but changes are missing"
    );
    assert_no_duplicates(&lake, "idle means committed");
    stop(serve);
}

#[test]
fn an_evicted_sdk_loses_a_job_result_and_nothing_is_lost() {
    let dir = sqlite_dir();
    let dbs = vec!["a".to_owned()];
    sqlite_dbs(dir.path(), &dbs, 300);
    let lake = push_lake(0, "");
    let serve = lake.serve("serve.log", &[]);
    let url = url_of(&serve);
    let rt = runtime();
    let agents = agents(&url, dir.path(), &dbs);
    let a = &agents[0];
    let jobs = a.record_jobs();

    // The first job of the snapshot is lost.
    a.drop_next_result();
    let run = rt.block_on(a.sync(SESSION)).unwrap();
    assert!(run.jobs >= 1);
    std::thread::sleep(Duration::from_secs(3));
    sync_until_match(&rt, &lake, &agents, "lost snapshot result", || {
        sqlite_rows(dir.path(), &dbs)
    });

    // Then the job reading new changes is lost, several times over.
    let mut rng = Rng::new(44);
    for round in 0..3 {
        let conn = open(dir.path(), "a");
        for t in 0..20 {
            conn.execute_batch(&random_change(&mut rng, round * 100 + t))
                .unwrap();
        }
        drop(conn);
        let before = jobs.lock().unwrap().len();
        a.drop_next_result();
        rt.block_on(a.sync(SESSION)).unwrap();
        assert!(
            jobs.lock().unwrap().len() > before,
            "round {round}: no job ran"
        );
        // The server gives up on the result after job_timeout_s = 2.
        std::thread::sleep(Duration::from_secs(3));
        sync_until_match(&rt, &lake, &agents, "lost poll result", || {
            sqlite_rows(dir.path(), &dbs)
        });
    }
    assert_no_duplicates(&lake, "lost results");
    stop(serve);
}

#[test]
fn two_agents_on_one_database_never_run_jobs_at_once() {
    let dir = sqlite_dir();
    let dbs = vec!["a".to_owned()];
    sqlite_dbs(dir.path(), &dbs, 400);
    let lake = push_lake(0, "");
    let serve = lake.serve("serve.log", &[]);
    let url = url_of(&serve);
    let rt = runtime();
    let pair = [
        agents(&url, dir.path(), &dbs),
        agents(&url, dir.path(), &dbs),
    ]
    .concat();
    let times: Vec<_> = pair.iter().map(|a| a.record_jobs()).collect();
    let bursts = Bursts::start(dir.path(), &dbs, 55, Duration::from_millis(5));
    let fleet = Fleet::start(&rt, &pair, &bursts.counts, |_| 0, Pace::EveryBurst);
    std::thread::sleep(Duration::from_secs(20));
    bursts.stop();
    let (_, errors) = fleet.stop(&rt);
    assert_eq!(errors, 0, "failed sessions; log:\n{}", serve.log_text());
    sync_until_match(&rt, &lake, &pair, "two agents", || {
        sqlite_rows(dir.path(), &dbs)
    });
    assert_no_duplicates(&lake, "two agents");

    let per_agent: Vec<usize> = times.iter().map(|t| t.lock().unwrap().len()).collect();
    assert!(
        per_agent.iter().all(|n| *n > 0),
        "each agent should have run jobs: {per_agent:?}"
    );
    let mut all: Vec<(Instant, Instant, usize)> = times
        .iter()
        .enumerate()
        .flat_map(|(k, t)| {
            t.lock()
                .unwrap()
                .iter()
                .map(|(s, e)| (*s, *e, k))
                .collect::<Vec<_>>()
        })
        .collect();
    all.sort();
    for w in all.windows(2) {
        assert!(
            w[1].0 >= w[0].1,
            "agent {} started a job {:?} before agent {} finished its own",
            w[1].2,
            w[0].1 - w[1].0,
            w[0].2
        );
    }
    stop(serve);
    println!("jobs per agent: {per_agent:?}");
}

/// The rows of `a` after `n` was dropped: `n` reads NULL.
fn rows_without_n(dir: &Path) -> Vec<Row> {
    let conn = open(dir, "a");
    let mut st = conn.prepare("SELECT id, v FROM items ORDER BY id").unwrap();
    st.query_map([], |r| Ok(("a".to_owned(), r.get(0)?, r.get(1)?, None)))
        .unwrap()
        .map(Result::unwrap)
        .collect()
}

fn drop_triggers(conn: &rusqlite::Connection) -> usize {
    let names: Vec<String> = conn
        .prepare("SELECT name FROM sqlite_master WHERE type = 'trigger' AND name LIKE '\\_herdlake\\_%' ESCAPE '\\'")
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .map(Result::unwrap)
        .collect();
    for n in &names {
        conn.execute_batch(&format!("DROP TRIGGER \"{n}\""))
            .unwrap();
    }
    names.len()
}

#[test]
fn migrate_drops_a_column_through_pause_and_resume() {
    let dir = sqlite_dir();
    let dbs = vec!["a".to_owned()];
    sqlite_dbs(dir.path(), &dbs, 200);
    let lake = push_lake(0, "");
    let serve = lake.serve("serve.log", &[]);
    let url = url_of(&serve);
    let rt = runtime();
    let agents = agents(&url, dir.path(), &dbs);
    let a = &agents[0];
    sync_until_match(&rt, &lake, &agents, "before the migration", || {
        sqlite_rows(dir.path(), &dbs)
    });
    assert!(lake.lake_rows("app").iter().all(|r| r.3.is_some()));

    let before = snapshots(&lake);
    // migrate(fn): pause, drop the triggers, migrate, resume and wake.
    assert_eq!(rt.block_on(a.control("pause")).unwrap(), 200);
    let conn = open(dir.path(), "a");
    assert!(drop_triggers(&conn) > 0);
    conn.execute_batch(
        "ALTER TABLE items DROP COLUMN n; \
         INSERT INTO items (v) VALUES ('during'); UPDATE items SET v = 'moved' WHERE id = 5; \
         DELETE FROM items WHERE id = 6;",
    )
    .unwrap();
    drop(conn);
    // Paused: a session gets no job.
    let run = rt.block_on(a.sync(Duration::from_secs(2))).unwrap();
    assert_eq!(run.jobs, 0);
    assert_eq!(rt.block_on(a.control("resume")).unwrap(), 200);
    sync_until_match(&rt, &lake, &agents, "after the migration", || {
        rows_without_n(dir.path())
    });
    assert!(snapshots(&lake) > before, "the migration took no snapshot");

    // The triggers are back: later writes sync as changes.
    open(dir.path(), "a")
        .execute_batch("INSERT INTO items (v) VALUES ('after'); DELETE FROM items WHERE id = 7;")
        .unwrap();
    sync_until_match(&rt, &lake, &agents, "writes after the migration", || {
        rows_without_n(dir.path())
    });
    assert_no_duplicates(&lake, "migration");
    stop(serve);
}

#[test]
fn a_restored_backup_is_snapshotted_again() {
    let dir = sqlite_dir();
    let dbs = vec!["a".to_owned()];
    sqlite_dbs(dir.path(), &dbs, 200);
    let lake = push_lake(0, "");
    let serve = lake.serve("serve.log", &[]);
    let url = url_of(&serve);
    let rt = runtime();
    let agents = agents(&url, dir.path(), &dbs);
    let rows = || sqlite_rows(dir.path(), &dbs);
    let mut rng = Rng::new(66);
    let write = |rng: &mut Rng, n: u64, base: u64| {
        let conn = open(dir.path(), "a");
        for t in 0..n {
            conn.execute_batch(&random_change(rng, base + t)).unwrap();
        }
    };
    write(&mut rng, 30, 0);
    sync_until_match(&rt, &lake, &agents, "before the backup", rows);

    let backup = dir.path().join("a.backup");
    std::fs::copy(db_path(dir.path(), "a"), &backup).unwrap();
    write(&mut rng, 60, 1000);
    sync_until_match(&rt, &lake, &agents, "after the backup", rows);

    let before = snapshots(&lake);
    std::fs::copy(&backup, db_path(dir.path(), "a")).unwrap();
    // A few writes after the restore, fewer than were lost.
    write(&mut rng, 5, 2000);
    sync_until_match(&rt, &lake, &agents, "restored", rows);
    assert!(snapshots(&lake) > before, "the restore took no snapshot");
    write(&mut rng, 20, 3000);
    sync_until_match(&rt, &lake, &agents, "writes after the restore", rows);
    stop(serve);
}

fn registry_installed(lake: &Lake) -> bool {
    let mut registry = Registry::connect(&lake.db.url, "default").unwrap();
    let row = registry
        .dbs("app")
        .unwrap()
        .into_iter()
        .find(|r| r.db == "a");
    row.expect("a registry row").installed
}

fn write_changes(dir: &Path, rng: &mut Rng, ticks: std::ops::Range<u64>) {
    let conn = open(dir, "a");
    for t in ticks {
        conn.execute_batch(&random_change(rng, t)).unwrap();
    }
}

/// [`write_changes`] in one transaction: a reader sees none or all of them.
fn write_changes_at_once(dir: &Path, rng: &mut Rng, ticks: std::ops::Range<u64>) {
    let mut sql = String::from("BEGIN;\n");
    for t in ticks {
        sql.push_str(&random_change(rng, t));
        sql.push_str(";\n");
    }
    sql.push_str("COMMIT;");
    open(dir, "a").execute_batch(&sql).unwrap();
}

#[test]
fn uninstall_then_writes_without_sdk_are_not_synced() {
    let dir = sqlite_dir();
    let dbs = vec!["a".to_owned()];
    sqlite_dbs(dir.path(), &dbs, 100);
    // With the fallback poll: nothing but the uninstall keeps the server
    // from reading the file by itself.
    let lake = push_lake(0, &format!("{}max_interval_s = 1\n", path_key(dir.path())));
    let serve = lake.serve("serve.log", &[]);
    let url = url_of(&serve);
    let rt = runtime();
    let agents = agents(&url, dir.path(), &dbs);
    let a = &agents[0];
    sync_until_match(&rt, &lake, &agents, "before the uninstall", || {
        sqlite_rows(dir.path(), &dbs)
    });
    // Five fallback periods of max_interval_s = 1.
    let window = Duration::from_secs(5);
    let mut rng = Rng::new(77);

    // Control: in this same state, with no session, the fallback poll
    // syncs 20 writes within the window. They land in one transaction, so
    // the lake holds either none or all of them; it holds none before the
    // write (it equals the file), and the file differs from that state
    // after it, so a later match means the poll read the write. Comparing
    // with the lake right after the write instead would race the poll.
    let before = lake.lake_rows("app");
    assert_eq!(before, sqlite_rows(dir.path(), &dbs));
    write_changes_at_once(dir.path(), &mut rng, 0..20);
    assert_ne!(
        sqlite_rows(dir.path(), &dbs),
        before,
        "the control writes changed nothing"
    );
    wait_match(
        "fallback poll without uninstall",
        window,
        || sqlite_rows(dir.path(), &dbs),
        || lake.lake_rows("app"),
    );

    // After the uninstall the same writes are captured by the triggers
    // (the SDK has not removed them yet) but must not be read.
    assert_eq!(rt.block_on(a.control("uninstall")).unwrap(), 200);
    assert!(!registry_installed(&lake));
    let before = lake.lake_rows("app");
    write_changes_at_once(dir.path(), &mut rng, 100..120);
    assert_ne!(sqlite_rows(dir.path(), &dbs), before);
    std::thread::sleep(window + Duration::from_secs(1));
    assert_eq!(
        lake.lake_rows("app"),
        before,
        "the lake changed after the uninstall"
    );

    // A later write notice from the SDK installs the database again.
    sync_until_match(&rt, &lake, &agents, "after a new connection", || {
        sqlite_rows(dir.path(), &dbs)
    });
    assert!(registry_installed(&lake));
    assert_no_duplicates(&lake, "uninstall");
    stop(serve);
}

/// The SDK's uninstall(): the server stops, then the triggers go, so later
/// writes are not captured at all. The next connection installs the
/// triggers again and takes a snapshot, which brings those writes in.
#[test]
fn sdk_uninstall_then_a_new_connection_reinstalls_and_snapshots() {
    let dir = sqlite_dir();
    let dbs = vec!["a".to_owned()];
    sqlite_dbs(dir.path(), &dbs, 100);
    let lake = push_lake(0, "");
    let serve = lake.serve("serve.log", &[]);
    let url = url_of(&serve);
    let rt = runtime();
    let agents = agents(&url, dir.path(), &dbs);
    let a = &agents[0];
    sync_until_match(&rt, &lake, &agents, "before the uninstall", || {
        sqlite_rows(dir.path(), &dbs)
    });

    assert_eq!(rt.block_on(a.control("uninstall")).unwrap(), 200);
    assert!(!registry_installed(&lake));
    assert!(drop_triggers(&open(dir.path(), "a")) > 0);
    let taken = snapshots(&lake);
    let mut rng = Rng::new(88);
    write_changes(dir.path(), &mut rng, 0..20);

    sync_until_match(&rt, &lake, &agents, "after a new connection", || {
        sqlite_rows(dir.path(), &dbs)
    });
    assert!(registry_installed(&lake));
    assert!(
        snapshots(&lake) > taken,
        "the new connection took no snapshot"
    );
    let triggers: i64 = open(dir.path(), "a")
        .query_row(
            "SELECT count(*) FROM sqlite_master WHERE type = 'trigger' AND name LIKE '\\_herdlake\\_%' ESCAPE '\\'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert!(triggers > 0, "the triggers were not installed again");
    // Changes flow again through the new triggers.
    write_changes(dir.path(), &mut rng, 100..110);
    sync_until_match(&rt, &lake, &agents, "writes after the reinstall", || {
        sqlite_rows(dir.path(), &dbs)
    });
    assert_no_duplicates(&lake, "reinstall");
    stop(serve);
}
