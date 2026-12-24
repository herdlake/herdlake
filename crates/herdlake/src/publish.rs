//! Publishing the lake as Iceberg tables: the publish thread of `serve`
//! and `herdlake publish`. Both run [`run_once`]-style passes; their
//! commits are conditional, so when they race the later one fails with a
//! conflict (409) and the next pass catches up.

use std::collections::BTreeMap;
use std::panic::AssertUnwindSafe;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, Condvar, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant, SystemTime};

use anyhow::{Context, Result};
use herdlake_core::ConfigSource;
use herdlake_core::config::{Config, IcebergSection};
use herdlake_core::{failpoint_hold, failpoint_once, failpoint_panic_once};
use herdlake_lake::{
    LockHeld, PublishOutcome, Publisher, Role, Step, describe_publish_error, open_lake,
    pg_conninfo, plan_tables, publish_lock, redact_publish_error, split_password,
};
use tracing::{info, warn};

use crate::UsageError;

/// Longest wait for a running pass when `serve` stops. Past it the thread
/// is left behind: Iceberg commits are atomic and the files of an
/// unfinished one are deleted later as orphans.
const STOP_WAIT: Duration = Duration::from_secs(30);

/// Shortens the publish interval, in milliseconds. Debug builds only.
const TEST_INTERVAL_ENV: &str = "HERDLAKE_TEST_PUBLISH_INTERVAL_MS";

/// A pass found `herdlake purge` or `herdlake retype` holding the rewrite
/// lock and published nothing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PublishBusy;

impl std::fmt::Display for PublishBusy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("publish skipped: purge or retype running")
    }
}

impl std::error::Error for PublishBusy {}

/// One published source table: `(source, table)`.
pub type TableKey = (String, String);

/// One table as the publish thread last saw it. Tables no longer in the
/// lake are dropped after the next complete pass.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TablePublish {
    /// The end of the last pass in which both Iceberg tables of this table
    /// were published or skipped (nothing to publish counts as success).
    pub last_success: Option<SystemTime>,
    /// Neither the token nor row values.
    pub last_error: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PublishStats {
    pub last_pass_started: Option<SystemTime>,
    pub last_pass_finished: Option<SystemTime>,
    pub tables: BTreeMap<TableKey, TablePublish>,
    /// Failed tables, plus passes that failed before reaching any table.
    pub errors_total: u64,
    /// Failed tables of the last finished pass; 1 when the pass as a whole
    /// failed or was skipped.
    pub last_pass_failed: u64,
    /// The first failure of the last finished pass, redacted like
    /// [`TablePublish::last_error`].
    pub last_pass_error: Option<String>,
    /// DuckDB memory of the pass's instance while a pass runs, sampled
    /// when it opens and after each table; `None` between passes (the
    /// instance is closed then).
    pub memory: Option<PublishMemory>,
}

/// One sample of the publish instance's `duckdb_memory()`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublishMemory {
    /// By tag, in bytes, without empty tags.
    pub tags: Vec<(String, i64)>,
    pub at: SystemTime,
}

/// Reads the statistics of a [`PublishLoop`] from any thread, also after
/// it stopped.
#[derive(Clone)]
pub struct PublishStatsReader(Arc<Mutex<PublishStats>>);

impl PublishStatsReader {
    pub fn stats(&self) -> PublishStats {
        self.0.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }
}

/// What the publish thread and its callers tell each other.
#[derive(Default)]
struct Control {
    stop: bool,
    /// A pass was asked for and has not started yet.
    requested: bool,
    /// A pass is running.
    running: bool,
}

type Shared = Arc<(Mutex<Control>, Condvar)>;

/// Asks a [`PublishLoop`] for a pass from any thread.
#[derive(Clone)]
pub struct PublishHandle(Shared);

impl PublishHandle {
    /// Starts a pass now; `false` when one is already running or about to
    /// run, or the loop is stopping.
    pub fn trigger(&self) -> bool {
        let (control, cv) = &*self.0;
        let mut c = control.lock().unwrap_or_else(|e| e.into_inner());
        if c.stop || c.requested || c.running {
            return false;
        }
        c.requested = true;
        cv.notify_all();
        true
    }
}

/// The publish thread of `serve`: a pass every `iceberg.interval_s`, the
/// first one an interval after the start, and one whenever
/// [`PublishLoop::trigger`] asks for it.
pub struct PublishLoop {
    control: Shared,
    /// Checked between tables, so a stop does not wait for a whole pass.
    stopping: Arc<AtomicBool>,
    stats: Arc<Mutex<PublishStats>>,
    done: mpsc::Receiver<()>,
    thread: JoinHandle<()>,
}

fn interval(ice: &IcebergSection) -> Duration {
    #[cfg(debug_assertions)]
    if let Some(ms) = std::env::var(TEST_INTERVAL_ENV)
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
    {
        return Duration::from_millis(ms.max(1));
    }
    #[cfg(not(debug_assertions))]
    let _ = TEST_INTERVAL_ENV;
    Duration::from_secs(ice.interval_s)
}

impl PublishLoop {
    /// `None` without an `[iceberg]` section.
    pub fn start(cfg: &Config) -> Option<PublishLoop> {
        let ice = cfg.iceberg.as_ref()?;
        let every = interval(ice);
        let control: Shared = Arc::default();
        let stopping = Arc::new(AtomicBool::new(false));
        let stats = Arc::new(Mutex::new(PublishStats::default()));
        let (done_tx, done) = mpsc::channel();
        let thread = {
            let (cfg, control, stopping, stats) = (
                cfg.clone(),
                control.clone(),
                stopping.clone(),
                stats.clone(),
            );
            std::thread::Builder::new()
                .name("herdlake-publish".to_owned())
                .spawn(move || {
                    run_loop(&cfg, every, &control, &stopping, &stats);
                    let _ = done_tx.send(());
                })
                .expect("spawning the publish thread")
        };
        info!(
            interval_s = every.as_secs_f64(),
            "publishing to the Iceberg catalog"
        );
        Some(PublishLoop {
            control,
            stopping,
            stats,
            done,
            thread,
        })
    }

    /// Reads the statistics of the loop without holding it, for the
    /// status report.
    pub fn stats_reader(&self) -> PublishStatsReader {
        PublishStatsReader(self.stats.clone())
    }

    pub fn handle(&self) -> PublishHandle {
        PublishHandle(self.control.clone())
    }

    /// [`PublishHandle::trigger`].
    // The HTTP server holds a handle instead: `serve` owns the loop.
    #[allow(dead_code)]
    pub fn trigger(&self) -> bool {
        self.handle().trigger()
    }

    /// Stops the thread: at once between passes, after the current table
    /// during one, and gives up waiting after [`STOP_WAIT`].
    pub fn stop(self) {
        self.stopping.store(true, Ordering::SeqCst);
        {
            let (control, cv) = &*self.control;
            control.lock().unwrap_or_else(|e| e.into_inner()).stop = true;
            cv.notify_all();
        }
        match self.done.recv_timeout(STOP_WAIT) {
            Ok(()) | Err(mpsc::RecvTimeoutError::Disconnected) => {
                let _ = self.thread.join();
            }
            Err(mpsc::RecvTimeoutError::Timeout) => warn!(
                "the publish pass did not end within {} s; leaving it behind",
                STOP_WAIT.as_secs()
            ),
        }
    }
}

fn run_loop(
    cfg: &Config,
    every: Duration,
    control: &(Mutex<Control>, Condvar),
    stopping: &AtomicBool,
    stats: &Arc<Mutex<PublishStats>>,
) {
    let mut publisher = None;
    let mut next = Instant::now() + every;
    loop {
        {
            let (control, cv) = control;
            let mut c = control.lock().unwrap_or_else(|e| e.into_inner());
            loop {
                if c.stop {
                    return;
                }
                let now = Instant::now();
                if c.requested || now >= next {
                    break;
                }
                c = cv
                    .wait_timeout(c, next - now)
                    .unwrap_or_else(|e| e.into_inner())
                    .0;
            }
            c.requested = false;
            c.running = true;
        }
        let started = SystemTime::now();
        stats
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .last_pass_started = Some(started);
        let (slow_tx, slow_rx) = mpsc::channel::<()>();
        let result = std::thread::scope(|scope| {
            scope.spawn(move || {
                if let Err(mpsc::RecvTimeoutError::Timeout) = slow_rx.recv_timeout(every * 2) {
                    warn!(
                        "the publish pass is still running after {} s, twice the interval",
                        (every * 2).as_secs_f64()
                    );
                }
            });
            // A panic in a pass (in the Iceberg crate, say) fails this pass
            // only: publishing goes on with a fresh connection.
            let result = std::panic::catch_unwind(AssertUnwindSafe(|| {
                run_pass(cfg, &mut publisher, None, None, stopping, Some(stats))
            }))
            .unwrap_or_else(|panic| {
                publisher = None;
                let what = panic
                    .downcast_ref::<&str>()
                    .map(|s| (*s).to_owned())
                    .or_else(|| panic.downcast_ref::<String>().cloned())
                    .unwrap_or_default();
                Err(anyhow::anyhow!("the publish pass panicked: {what}"))
            });
            drop(slow_tx);
            result
        });
        let finished = SystemTime::now();
        let mut s = stats.lock().unwrap_or_else(|e| e.into_inner());
        s.last_pass_finished = Some(finished);
        s.memory = None;
        match result {
            Ok(outcomes) => {
                // A lost namespace or a catalog that was replaced: start
                // over with a fresh connection next pass.
                if !outcomes.is_empty() && outcomes.iter().all(|(_, o)| failure(o).is_some()) {
                    publisher = None;
                }
                if !stopping.load(Ordering::SeqCst) {
                    s.tables
                        .retain(|key, _| outcomes.iter().any(|(k, _)| k == key));
                }
                s.last_pass_failed = 0;
                s.last_pass_error = None;
                for (key, outcome) in outcomes {
                    let failed = failure(&outcome).map(|e| redact_publish_error(&e, cfg));
                    if let Some(error) = &failed {
                        s.last_pass_failed += 1;
                        s.last_pass_error
                            .get_or_insert_with(|| format!("{}.{}: {error}", key.0, key.1));
                    }
                    let entry = s.tables.entry(key.clone()).or_default();
                    match failed {
                        Some(error) => {
                            warn!(source = key.0, table = key.1, "publish failed: {error}");
                            entry.last_error = Some(error);
                            s.errors_total += 1;
                        }
                        None => {
                            if let Some(e) = &outcome.cleanup_error {
                                warn!(
                                    source = key.0,
                                    table = key.1,
                                    "published, but cleaning up old snapshots failed: {e}"
                                );
                            }
                            entry.last_success = Some(finished);
                            entry.last_error = None;
                        }
                    }
                }
            }
            // Nothing was published, so the pass does not count as clean.
            Err(e) if e.is::<PublishBusy>() => {
                info!("{e}");
                s.last_pass_failed = 1;
                s.last_pass_error = Some(e.to_string());
            }
            Err(e) => {
                let error = describe_publish_error(&e, cfg);
                warn!("publish failed: {error}");
                for entry in s.tables.values_mut() {
                    entry.last_error = Some(error.clone());
                }
                s.errors_total += 1;
                s.last_pass_failed = 1;
                s.last_pass_error = Some(error);
            }
        }
        // Before the result can be read: a caller that sees it may trigger
        // at once. `trigger` takes only the control lock, so holding the
        // stats here cannot deadlock.
        control.0.lock().unwrap_or_else(|e| e.into_inner()).running = false;
        drop(s);
        next = Instant::now() + every;
    }
}

/// Stores the publish instance's memory in [`PublishStats::memory`].
/// Runs on the publish thread, on the pass's own connection, between
/// tables, so nothing else ever runs on the instance during a pass.
fn sample_memory(conn: &duckdb::Connection, stats: Option<&Arc<Mutex<PublishStats>>>) {
    if let Some(stats) = stats
        && let Ok(tags) = herdlake_lake::duckdb_memory(conn)
    {
        stats.lock().unwrap_or_else(|e| e.into_inner()).memory = Some(PublishMemory {
            tags,
            at: SystemTime::now(),
        });
    }
}

/// The error of a table whose state or change step failed.
fn failure(outcome: &PublishOutcome) -> Option<String> {
    let mut parts = Vec::new();
    if let Step::Failed(e) = &outcome.state {
        parts.push(format!("state: {e}"));
    }
    if let Step::Failed(e) = &outcome.changes {
        parts.push(format!("changes: {e}"));
    }
    (!parts.is_empty()).then(|| parts.join("; "))
}

/// One pass over the sources (or `source`, and of it `table`), reusing
/// `publisher` when it is connected. A catalog that cannot be reached
/// fails every table of the pass; `Err` means the lake could not be read.
fn run_pass(
    cfg: &Config,
    publisher: &mut Option<Publisher>,
    source: Option<&str>,
    table: Option<&str>,
    stopping: &AtomicBool,
    memory: Option<&Arc<Mutex<PublishStats>>>,
) -> Result<Vec<(TableKey, PublishOutcome)>> {
    failpoint_panic_once("publish_pass_panic");
    failpoint_hold("publish_hold");
    // An error that quotes the catalog connection, as a driver might.
    if failpoint_once("publish_pass_error") {
        let catalog = &cfg.lake.catalog;
        let password = split_password(pg_conninfo(catalog)).map(|(_, p)| p);
        return Err(anyhow::anyhow!(
            "cannot connect to {catalog} with {}",
            password.unwrap_or_default()
        ));
    }
    let Some(ice) = cfg.iceberg.as_ref() else {
        return Err(UsageError(
            "the configuration has no [iceberg] section, so there is nothing to publish to"
                .to_owned(),
        )
        .into());
    };
    if let Some(s) = source
        && !cfg.sources.iter().any(|c| c.name == s)
    {
        return Err(UsageError(format!("no source named {s} in the configuration")).into());
    }
    // Held for the whole pass: a purge or retype never commits between
    // what this pass reads and what it publishes.
    let _rewrite = match publish_lock(&cfg.lake.catalog) {
        Ok(guard) => guard,
        Err(e) if e.is::<LockHeld>() => return Err(PublishBusy.into()),
        Err(e) => return Err(e.context("taking the rewrite lock")),
    };
    // A new instance per pass: the statistics DuckLake caches while the
    // pass reads go with it, so this instance needs no cache trim
    // (`maintenance.cache_trim_interval_s`).
    let conn = open_lake(&cfg.lake, Role::Publish).context("opening the lake to publish")?;
    sample_memory(&conn, memory);
    let mut plans = Vec::new();
    for src in cfg
        .sources
        .iter()
        .filter(|c| source.is_none_or(|s| s == c.name))
    {
        let found = plan_tables(&conn, &src.name, cfg.maintenance.changes_retention_days)
            .with_context(|| format!("reading the tables of source {}", src.name))?;
        plans.extend(
            found
                .into_iter()
                .filter(|p| table.is_none_or(|t| t == p.table)),
        );
    }
    if let (Some(s), Some(t)) = (source, table)
        && plans.is_empty()
    {
        return Err(UsageError(format!("source {s} has no table {t} in the lake")).into());
    }
    let mut out = Vec::new();
    if plans.is_empty() {
        return Ok(out);
    }
    if publisher.is_none() {
        match Publisher::connect(ice, ice.storage(&cfg.lake)) {
            Ok(p) => *publisher = Some(p),
            Err(e) => {
                let error = format!("connecting to the catalog: {e:#}");
                for plan in plans {
                    out.push((
                        (plan.source, plan.table),
                        PublishOutcome {
                            state: Step::Failed(error.clone()),
                            changes: Step::Failed(error.clone()),
                            cleanup_error: None,
                        },
                    ));
                }
                return Ok(out);
            }
        }
    }
    let p = publisher.as_ref().expect("connected above");
    for plan in plans {
        if stopping.load(Ordering::SeqCst) {
            break;
        }
        let outcome = match p.publish_table(&conn, &plan) {
            Ok(o) => o,
            Err(e) => {
                let error = format!("{e:#}");
                PublishOutcome {
                    state: Step::Failed(error.clone()),
                    changes: Step::Failed(error),
                    cleanup_error: None,
                }
            }
        };
        out.push(((plan.source, plan.table), outcome));
        sample_memory(&conn, memory);
    }
    Ok(out)
}

/// One publish pass in this process, now: what `herdlake publish` and the
/// publish thread both run.
pub fn run_once(
    cfg: &Config,
    source: Option<&str>,
    table: Option<&str>,
) -> Result<Vec<(TableKey, PublishOutcome)>> {
    run_pass(cfg, &mut None, source, table, &AtomicBool::new(false), None)
}

fn describe(step: &Step) -> String {
    match step {
        Step::Skipped => "skipped".to_owned(),
        Step::Published { rows } => format!("published ({rows} rows)"),
        Step::Failed(e) => format!("failed: {e}"),
    }
}

/// `herdlake publish`: one pass, one line per table; exit 1 when a table
/// failed.
pub fn command(config: &ConfigSource, source: Option<&str>, table: Option<&str>) -> Result<()> {
    let cfg = herdlake_core::load_config(config)?;
    let outcomes = run_once(&cfg, source, table)?;
    let mut failed = 0;
    for ((source, table), outcome) in &outcomes {
        let mut line = format!(
            "{source}.{table}: state {}, changes {}",
            describe(&outcome.state),
            describe(&outcome.changes)
        );
        if let Some(e) = &outcome.cleanup_error {
            line += &format!(" (warning: cleaning up old snapshots failed: {e})");
        }
        println!("{line}");
        if failure(outcome).is_some() {
            failed += 1;
        }
    }
    if outcomes.is_empty() {
        println!("nothing to publish: the lake has no tables yet");
    }
    if failed > 0 {
        anyhow::bail!("{failed} of {} tables failed to publish", outcomes.len());
    }
    Ok(())
}
