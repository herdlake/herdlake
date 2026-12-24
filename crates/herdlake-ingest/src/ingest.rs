//! The running ingest of one lake: every piece of the write path on its
//! threads.
//!
//! - The writer lock is taken first and watched by a thread of its own;
//!   when it is lost, nothing is written any more and the ingest reports a
//!   fatal error.
//! - One [`SourceRunner`] per source on a shared tokio runtime polls,
//!   snapshots and checks schemas, filling the [`Buffer`]. A runner pauses
//!   polling while the buffer is full, until it drains below half.
//! - The commit thread takes the buffer every `commit_interval_ms`, applies
//!   pending lake requests ([`Committer::prepare`], also with nothing
//!   buffered), creates tables and columns, commits, and hands committed
//!   positions back to the runners ([`CommitFeed`]). A failed commit is
//!   retried with the same batch; conflicts with folds, maintenance and
//!   snapshot starts are expected and retried quietly.
//! - The background thread folds sealed segments every
//!   `fold_interval_ms`, folds the position log into the offsets rows
//!   every `offsets_compact_interval_s`, swaps in finished snapshots, hands snapshots requested
//!   by `herdlake sync` to the runners, and every `maintenance_interval_s`
//!   runs maintenance. For the status report it also reads
//!   `_herdlake.schema_pending` every 10 seconds and counts the rows with
//!   a `_hl_mismatch` every 5 minutes.
//! - The snapshot writer thread ([`SnapshotWriter`]) writes snapshot pages.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::thread::JoinHandle;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, anyhow, bail};
use chrono::{DateTime, Utc};
use herdlake_core::config::{
    Config, IngestSection, LakeSection, MaintenanceSection, Mode, ServerSection, SourceKind,
};
use herdlake_core::{CaptureLimits, failpoint_once, failpoint_panic, failpoint_stall};
use herdlake_lake::{
    Catalog, LockGuard, Maintenance, Role, Status, TrimOutcome, lock, open_lake, read_txn,
};
use herdlake_sources::push::{PushHub, PushSettings, Signal};
use herdlake_sources::{ApiBudget, Client};
use tokio::sync::mpsc;
use tracing::{debug, error, info, warn};

use crate::buffer::{Batch, Buffer};
use crate::commit::{
    ActiveSegment, CommitOutcome, CommitSteps, Committer, Layouts, WriterFenced, WriterStop,
};
use crate::fold::{Folder, TxnSpan};
use crate::gate::Gate;
use crate::schedule::{
    CommitFeed, RunnerDeps, RunnerHandle, RunnerProbe, SchemaMap, SnapshotInbox, SourceRunner,
    SourceStats,
};
use crate::snapshot::SnapshotWriter;

/// How often the writer lock is checked.
const LOCK_CHECK: Duration = Duration::from_secs(2);

/// Commit attempts while shutting down before the rest of the buffer is
/// given up (it is read from the sources again on the next start).
const DRAIN_ATTEMPTS: u32 = 50;

/// A commit that needed this many retries is worth an info line.
const NOTABLE_RETRIES: u32 = 5;

/// A warning that repeats every maintenance round is logged this often.
const REPEAT_WARNING: Duration = Duration::from_secs(3600);

/// Commits whose timing [`IngestHandle::commit_times`] keeps.
const COMMIT_TIMES: usize = 8192;

/// DuckDB memory by connection role, then by tag, in bytes.
pub type LakeMemory = BTreeMap<&'static str, Vec<(String, i64)>>;

/// How often the DuckDB memory of each connection is sampled, and
/// `_herdlake.schema_pending` read.
const MEMORY_EVERY: Duration = Duration::from_secs(10);

/// How often the rows with a `_hl_mismatch` are counted.
const MISMATCH_EVERY: Duration = Duration::from_secs(300);

/// Shortens [`MISMATCH_EVERY`], in milliseconds. Debug builds only.
#[cfg(debug_assertions)]
const TEST_MISMATCH_ENV: &str = "HERDLAKE_TEST_MISMATCH_INTERVAL_MS";

/// At a stop the position log is compacted only from this many rows on: a
/// short one costs the next start nothing, and a process that never runs
/// for a whole `offsets_compact_interval_s` still keeps it short.
const STOP_COMPACT_ROWS: usize = 500;

/// Most rows of `_herdlake.schema_pending` kept for the status report.
const SCHEMA_PENDING_ROWS: usize = 100;

/// When the ingest's DuckDB instances drop their caches, and the
/// `memory_limit` a trim sets again (`maintenance.cache_trim_interval_s`,
/// see [`herdlake_lake::trim_caches`]). Each instance is trimmed by the
/// thread that owns its connection, between its jobs.
#[derive(Debug, Clone)]
pub(crate) struct CacheTrim {
    every: Option<Duration>,
    limit: String,
}

/// Overrides `maintenance.cache_trim_interval_s`, in milliseconds, so
/// tests see trims within seconds. Debug builds only.
#[cfg(debug_assertions)]
const TEST_CACHE_TRIM_ENV: &str = "HERDLAKE_TEST_CACHE_TRIM_MS";

/// How often a trim that keeps being skipped is logged, per instance.
const TRIM_SKIP_LOG_EVERY: Duration = Duration::from_secs(3600);

/// How soon a trim whose limit could not be set back is tried again.
const TRIM_RETRY: Duration = Duration::from_secs(1);

impl CacheTrim {
    fn new(config: &Config) -> Self {
        let s = config.maintenance.cache_trim_interval_s;
        #[allow(unused_mut)]
        let mut every = (s > 0).then(|| Duration::from_secs(s));
        // The override shortens trimming that is on; 0 stays off.
        #[cfg(debug_assertions)]
        if let (Some(_), Some(ms)) = (
            every,
            std::env::var(TEST_CACHE_TRIM_ENV)
                .ok()
                .and_then(|v| v.parse::<u64>().ok()),
        ) {
            every = Some(Duration::from_millis(ms.max(1)));
        }
        Self {
            every,
            limit: herdlake_lake::role_memory_limit(&config.lake, Role::Commit),
        }
    }

    /// When the next trim is due; `None` when trimming is off (or the time
    /// does not fit an `Instant`).
    fn next(&self) -> Option<Instant> {
        self.every.and_then(|d| Instant::now().checked_add(d))
    }

    /// The next trim after one that ended with `ok`: a trim that could not
    /// set the limit back is tried again in [`TRIM_RETRY`].
    fn next_after(&self, ok: bool) -> Option<Instant> {
        if ok {
            self.next()
        } else {
            Instant::now().checked_add(TRIM_RETRY)
        }
    }

    fn limit(&self) -> &str {
        &self.limit
    }
}

fn mismatch_every() -> Duration {
    #[cfg(debug_assertions)]
    if let Some(ms) = std::env::var(TEST_MISMATCH_ENV)
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
    {
        return Duration::from_millis(ms.max(1));
    }
    MISMATCH_EVERY
}

/// One row of `_herdlake.schema_pending`: a schema change of a database
/// that waits for a decision or a snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SchemaPendingRow {
    pub source: String,
    pub db: String,
    /// Empty when the whole database is concerned.
    pub table: String,
    pub kind: String,
}

/// The first rows of `_herdlake.schema_pending` and how many there are.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SchemaPending {
    /// At most 100, in (source, db, table) order.
    pub rows: Vec<SchemaPendingRow>,
    pub total: u64,
    /// Why the last read failed; the rows are those of the read before.
    pub error: Option<String>,
}

/// Starts the ingest of a configuration. See the module documentation.
pub struct Ingest;

/// The timing of one commit that wrote changes.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct CommitTime {
    /// When the commit ended.
    pub at: Instant,
    /// From taking the batch to the commit in the lake, retries included.
    pub ms: f64,
    /// The last attempt alone.
    pub last_attempt_ms: f64,
    pub changes: usize,
    pub attempts: u32,
    /// The steps of the last attempt.
    pub steps: CommitSteps,
}

/// What a background lake transaction did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LakeWork {
    /// Folding one table's sealed segment.
    Fold,
    /// Folding the position log into the offsets rows.
    CompactOffsets,
    /// A maintenance round (several transactions; `commit_started` is
    /// its start).
    Maintenance,
}

/// The timing of one background lake transaction, see
/// [`IngestHandle::lake_work`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LakeWorkTime {
    pub work: LakeWork,
    pub span: TxnSpan,
    /// The lake table a fold wrote, with the changes it folded.
    pub table: Option<(String, u64)>,
}

/// Reads where a running ingest stands without holding it: the source
/// statistics, commit timings, the buffer and the counts of the background
/// thread. Everything is in memory.
#[derive(Clone)]
pub struct IngestProbe {
    runners: RunnerProbes,
    shared: Arc<Shared>,
    buffer: Arc<Buffer>,
}

/// The probes of the source runners, once they run.
type RunnerProbes = Arc<OnceLock<Vec<(String, RunnerProbe)>>>;

/// See [`Ingest::prepare`].
pub struct Prepared {
    buffer: Arc<Buffer>,
    push: Vec<(PushEndpoint, mpsc::UnboundedReceiver<Signal>)>,
    shared: Arc<Shared>,
    runners: RunnerProbes,
}

impl Prepared {
    /// See [`IngestHandle::buffer`]. Empty until the ingest runs.
    pub fn buffer(&self) -> Arc<Buffer> {
        self.buffer.clone()
    }

    /// The hubs of the push sources. They take requests at once: one that
    /// carries a wake waits for the first job, as long as a hub holds it.
    pub fn push_endpoints(&self) -> Vec<PushEndpoint> {
        self.push.iter().map(|(e, _)| e.clone()).collect()
    }

    /// See [`IngestHandle::probe`].
    pub fn probe(&self) -> IngestProbe {
        IngestProbe {
            runners: self.runners.clone(),
            shared: self.shared.clone(),
            buffer: self.buffer.clone(),
        }
    }
}

/// [`Ingest::start_with`] was cancelled.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StartCancelled;

impl std::fmt::Display for StartCancelled {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("the start of the ingest was cancelled")
    }
}

impl std::error::Error for StartCancelled {}

/// [`RunnerProbe::read_at`] of each running source, taken at one moment.
#[derive(Debug, Clone, Default)]
pub struct ReadTimes(Vec<(String, Option<chrono::DateTime<chrono::Utc>>)>);

impl ReadTimes {
    /// The times of `sources`, matched without ASCII case: `None` for one
    /// that does not run, also while the ingest starts.
    pub fn of(
        &self,
        sources: &std::collections::BTreeSet<String>,
    ) -> BTreeMap<String, Option<chrono::DateTime<chrono::Utc>>> {
        sources
            .iter()
            .map(|name| {
                let at = self
                    .0
                    .iter()
                    .find(|(n, _)| n.eq_ignore_ascii_case(name))
                    .and_then(|(_, t)| *t);
                (name.clone(), at)
            })
            .collect()
    }
}

impl IngestProbe {
    /// Whether the sources are being synced; false while the ingest starts.
    pub fn started(&self) -> bool {
        self.runners.get().is_some()
    }

    /// The read times of every source (see [`ReadTimes`]). Taken before a
    /// query runs, they are no newer than the data it sees.
    pub fn read_times(&self) -> ReadTimes {
        ReadTimes(
            self.each_runner()
                .map(|(name, p)| (name.clone(), p.read_at()))
                .collect(),
        )
    }

    fn each_runner(&self) -> impl Iterator<Item = &(String, RunnerProbe)> {
        self.runners.get().into_iter().flatten()
    }

    /// How long ago each entry of [`IngestProbe::lake_memory`] was sampled.
    pub fn lake_memory_ages(&self) -> BTreeMap<&'static str, Duration> {
        self.shared
            .memory_at
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .map(|(role, at)| (*role, at.elapsed()))
            .collect()
    }

    /// Cache trims done per instance since the start (see
    /// `maintenance.cache_trim_interval_s`).
    pub fn cache_trims(&self) -> BTreeMap<&'static str, u64> {
        self.shared
            .trims
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    /// See [`IngestHandle::lake_memory`].
    pub fn lake_memory(&self) -> LakeMemory {
        self.shared
            .memory
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    /// See [`IngestHandle::stats`].
    pub fn stats(&self) -> Vec<(String, SourceStats)> {
        self.each_runner()
            .map(|(n, p)| (n.clone(), p.stats()))
            .collect()
    }

    /// The API budget of each source that has one (D1).
    pub fn api_budgets(&self) -> Vec<(String, Arc<ApiBudget>)> {
        self.each_runner()
            .filter_map(|(n, p)| p.api_budget().map(|b| (n.clone(), b)))
            .collect()
    }

    /// See [`IngestHandle::commit_times`].
    pub fn commit_times(&self) -> Vec<CommitTime> {
        self.shared
            .commit_times
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .copied()
            .collect()
    }

    /// Bytes buffered and the buffer's limit.
    pub fn buffer_load(&self) -> (usize, usize) {
        (self.buffer.bytes(), self.buffer.max_bytes())
    }

    /// See [`Buffer::oldest_age`].
    pub fn buffer_oldest_age(&self) -> Option<Duration> {
        self.buffer.oldest_age()
    }

    /// See [`IngestHandle::mismatch_counts`].
    pub fn mismatch_counts(&self) -> BTreeMap<(String, String), u64> {
        self.shared
            .mismatches
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    /// The first rows of `_herdlake.schema_pending`, read every 10
    /// seconds.
    pub fn schema_pending(&self) -> SchemaPending {
        self.shared
            .schema_pending
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }
}

/// A running ingest. Stop it with [`IngestHandle::shutdown`].
pub struct IngestHandle {
    rt: Option<tokio::runtime::Runtime>,
    runners: Vec<(String, RunnerHandle)>,
    push: Vec<PushEndpoint>,
    buffer: Arc<Buffer>,
    shared: Arc<Shared>,
    commit: Option<JoinHandle<Result<()>>>,
    background: Option<JoinHandle<()>>,
    lock_watch: Option<JoinHandle<()>>,
    probes: RunnerProbes,
}

#[derive(Default)]
struct Shared {
    /// The runners stopped: commit what is buffered, then end.
    draining: AtomicBool,
    /// Requested snapshots in the lake at the last look, `None` before
    /// it: see [`IngestHandle::behind`].
    requested: Mutex<Option<usize>>,
    /// Set first at a shutdown: no job starts, and no maintenance goes on,
    /// that the stop does not need.
    closing: Arc<AtomicBool>,
    /// About how many rows the position log has.
    log_rows: AtomicUsize,
    /// The commit thread ended: fold once more, then end.
    stopping: AtomicBool,
    /// Every writer ended: release the lock.
    release: AtomicBool,
    /// The writer lock is gone, another writer claimed the lake, or a
    /// writer thread ended: write nothing more. Shared with the snapshot
    /// writer.
    stop: Arc<WriterStop>,
    /// The latest [`COMMIT_TIMES`] commits that wrote changes.
    commit_times: Mutex<VecDeque<CommitTime>>,
    /// The latest [`COMMIT_TIMES`] background transactions.
    lake_work: Mutex<VecDeque<LakeWorkTime>>,
    /// DuckDB memory by connection (see [`IngestHandle::lake_memory`]).
    memory: Arc<Mutex<LakeMemory>>,
    /// See [`IngestHandle::mismatch_counts`].
    mismatches: Mutex<BTreeMap<(String, String), u64>>,
    /// See [`IngestProbe::schema_pending`].
    schema_pending: Mutex<SchemaPending>,
    /// When each entry of `memory` was sampled.
    memory_at: Mutex<BTreeMap<&'static str, Instant>>,
    /// Cache trims done, per instance (see [`IngestProbe::cache_trims`]).
    trims: Mutex<BTreeMap<&'static str, u64>>,
    /// When a skipped trim was last logged, per instance.
    trim_skip_logged: Mutex<HashMap<&'static str, Instant>>,
}

impl Shared {
    fn set_memory(&self, role: &'static str, sample: Result<Vec<(String, i64)>>) {
        if let Ok(tags) = sample {
            self.memory
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .insert(role, tags);
            self.memory_at
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .insert(role, Instant::now());
        }
    }

    /// Counts and logs the outcome of a cache trim of the instance `role`;
    /// false when the limit could not be set back (retry soon).
    fn note_trim(&self, role: &'static str, trimmed: Result<TrimOutcome>) -> bool {
        match trimmed {
            Ok(o) => {
                if o.restored {
                    warn!(
                        instance = role,
                        "the DuckDB memory limit was left low by an earlier cache trim; set it back"
                    );
                }
                if o.trimmed {
                    *self
                        .trims
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .entry(role)
                        .or_default() += 1;
                    debug!(
                        instance = role,
                        freed_mb = o.freed / 1_000_000,
                        "trimmed the DuckDB caches"
                    );
                } else if !o.held.is_empty() {
                    let mut logged = self
                        .trim_skip_logged
                        .lock()
                        .unwrap_or_else(|e| e.into_inner());
                    if logged
                        .get(role)
                        .is_none_or(|t| t.elapsed() >= TRIM_SKIP_LOG_EVERY)
                    {
                        logged.insert(role, Instant::now());
                        let held: Vec<String> =
                            o.held.iter().map(|(tag, b)| format!("{tag}={b}")).collect();
                        info!(
                            instance = role,
                            held = held.join(" "),
                            "cache trim skipped: the DuckDB instance holds more than caches \
                             (logged at most once an hour per instance)"
                        );
                    }
                }
                true
            }
            Err(e) => {
                warn!(instance = role, error = %format!("{e:#}"), "trimming the DuckDB caches failed; retrying");
                false
            }
        }
    }
}

fn push_ring<T>(ring: &Mutex<VecDeque<T>>, item: T) {
    let mut ring = ring.lock().unwrap_or_else(|e| e.into_inner());
    if ring.len() == COMMIT_TIMES {
        ring.pop_front();
    }
    ring.push_back(item);
}

impl Shared {
    fn lost(&self) -> bool {
        self.stop.is_stopped()
    }

    /// Stops every writer at its next check and reports `message` as the
    /// fatal error serve exits with.
    fn stop_writing(&self, message: String) {
        self.stop.stop(message);
    }

    /// Sleeps up to `d`, waking early when `flag` turns true or the lock is
    /// lost.
    fn sleep(&self, d: Duration, flag: &AtomicBool) {
        let end = Instant::now() + d;
        loop {
            if flag.load(Ordering::SeqCst) || self.lost() {
                return;
            }
            let now = Instant::now();
            if now >= end {
                return;
            }
            std::thread::sleep((end - now).min(Duration::from_millis(50)));
        }
    }
}

/// Whether an error is a DuckLake write conflict, expected while folds,
/// maintenance, snapshot starts and commits run side by side.
pub(crate) fn is_conflict(e: &anyhow::Error) -> bool {
    let text = format!("{e:#}").to_ascii_lowercase();
    text.contains("conflict")
}

/// The hub of a push source, where the HTTP server hands SDK requests.
#[derive(Debug, Clone)]
pub struct PushEndpoint {
    pub source: String,
    pub kind: SourceKind,
    pub hub: PushHub,
}

fn push_settings(s: &ServerSection) -> PushSettings {
    PushSettings {
        hold: Duration::from_millis(s.hold_ms),
        job_timeout: Duration::from_secs(s.job_timeout_s),
        pause_ttl: Duration::from_secs(s.pause_ttl_s),
        wake_hold: herdlake_sources::push::DEFAULT_WAKE_HOLD,
    }
}

impl Ingest {
    /// Takes the writer lock, opens the lake and starts every thread and
    /// runner. Fails with [`herdlake_lake::LockHeld`] when another process
    /// writes to the lake. Push sources get a [`PushHub`] each (see
    /// [`IngestHandle::push_endpoints`]). Blocks; call it outside async
    /// code.
    pub fn start(config: Config) -> Result<IngestHandle> {
        let guard = lock(&config.lake.catalog, &config.workspace_id)?;
        let prepared = Self::prepare(&config);
        Self::start_with(config, prepared, guard, &AtomicBool::new(false))
    }

    /// The parts of an ingest that need no catalog connection, so servers
    /// can use them before [`Ingest::start_with`].
    pub fn prepare(config: &Config) -> Prepared {
        let push = config
            .sources
            .iter()
            .filter(|s| s.mode == Mode::Push)
            .map(|s| {
                let (hub, signals) = PushHub::new(&s.name, push_settings(&config.server));
                let endpoint = PushEndpoint {
                    source: s.name.clone(),
                    kind: s.kind,
                    hub,
                };
                (endpoint, signals)
            })
            .collect();
        Prepared {
            buffer: Arc::new(Buffer::new(
                usize::try_from(config.ingest.buffer_max_bytes).unwrap_or(usize::MAX),
            )),
            push,
            shared: Arc::default(),
            runners: Arc::default(),
        }
    }

    /// [`Ingest::start`] with the writer lock taken by the caller. Checked
    /// between its steps, `cancel` ends it early with [`StartCancelled`].
    /// The push hubs are closed when it fails.
    pub fn start_with(
        config: Config,
        prepared: Prepared,
        guard: LockGuard,
        cancel: &AtomicBool,
    ) -> Result<IngestHandle> {
        let hubs: Vec<PushHub> = prepared.push.iter().map(|(e, _)| e.hub.clone()).collect();
        let started = Self::run_start(config, prepared, guard, cancel);
        if started.is_err() {
            for hub in hubs {
                hub.close();
            }
        }
        started
    }

    fn run_start(
        config: Config,
        prepared: Prepared,
        guard: LockGuard,
        cancel: &AtomicBool,
    ) -> Result<IngestHandle> {
        let go_on = || {
            if cancel.load(Ordering::SeqCst) {
                return Err(anyhow::Error::from(StartCancelled));
            }
            Ok(())
        };
        let guard = Arc::new(Mutex::new(guard));
        let open = |what: &str| {
            open_lake(&config.lake, Role::Commit)
                .with_context(|| format!("opening the lake ({what})"))
        };
        // The first instance creates the catalog of a new lake; on one that
        // exists all are opened at once.
        let exists = guard
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .lake_exists()?;
        let (commit, fold, snapshots) = std::thread::scope(|s| {
            let ahead = |what: &'static str| exists.then(|| s.spawn(move || open(what)));
            let (fold, snapshots) = (ahead("fold"), ahead("snapshots"));
            let join = |t: std::thread::ScopedJoinHandle<'_, Result<duckdb::Connection>>| {
                t.join()
                    .unwrap_or_else(|_| Err(anyhow!("opening the lake panicked")))
            };
            let commit = open("commit");
            let (fold, snapshots) = (fold.map(join), snapshots.map(join));
            anyhow::Ok((commit?, fold.transpose()?, snapshots.transpose()?))
        })?;
        go_on()?;
        let mut committer = Committer::open(commit)?;
        // Fences off a predecessor that lost its lock but still writes.
        go_on()?;
        let token = committer.claim_writer()?;
        prepared
            .shared
            .log_rows
            .store(committer.log_rows(), Ordering::SeqCst);
        go_on()?;
        let active = committer.active();
        let Prepared {
            buffer,
            push: prepared_push,
            shared,
            runners: probes,
        } = prepared;
        let (folder, writer) = std::thread::scope(|s| {
            let writer = s.spawn(|| {
                SnapshotWriter::fenced(
                    snapshots.map_or_else(|| open("snapshots"), Ok)?,
                    CaptureLimits::default(),
                    token,
                    shared.stop.clone(),
                )
            });
            // Every table of the configured sources, so the first fold also
            // folds what a crash left in the segments.
            let folder = (|| {
                let fold = fold.map_or_else(|| open("fold"), Ok)?;
                let folder = Folder::new(fold, active.clone())
                    .fenced(token)
                    .asking(guard.clone());
                let sources: Vec<String> = config.sources.iter().map(|s| s.name.clone()).collect();
                let layouts: Layouts = Catalog::new(folder.conn())
                    .layouts(&sources)?
                    .into_iter()
                    .map(|l| ((l.source.clone(), l.table.clone()), l))
                    .collect();
                anyhow::Ok((folder, layouts))
            })();
            let writer = writer
                .join()
                .unwrap_or_else(|_| Err(anyhow!("opening the snapshot writer panicked")));
            anyhow::Ok((folder?, Arc::new(writer?)))
        })?;
        let (folder, layouts) = folder;
        go_on()?;
        let layouts = Arc::new(Mutex::new(layouts));
        let feed = Arc::new(CommitFeed::default());
        let schemas = SchemaMap::default();
        let requests = committer.requests();

        let rt = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .thread_name("herdlake-io")
            .build()
            .context("starting the runtime")?;
        let sources = config.sources.len();
        let mut runners = Vec::new();
        let mut inboxes = HashMap::new();
        let mut push = Vec::new();
        let mut prepared_push: HashMap<String, _> = prepared_push
            .into_iter()
            .map(|(e, signals)| (e.source.clone(), (e, signals)))
            .collect();
        for s in &config.sources {
            let deps = RunnerDeps {
                catalog: config.lake.catalog.clone(),
                workspace: config.workspace_id.clone(),
                ingest: config.ingest.clone(),
                writer: writer.clone(),
                buffer: buffer.clone(),
                requests: requests.clone(),
                feed: feed.clone(),
                schemas: schemas.clone(),
                lock: Some(guard.clone()),
            };
            let runner = if s.mode == Mode::Push {
                let (endpoint, signals) = prepared_push
                    .remove(&s.name)
                    .with_context(|| format!("push source {:?} was not prepared", s.name))?;
                let client = Client::push(s, endpoint.hub.clone())
                    .with_context(|| format!("starting source {:?}", s.name))?;
                push.push(endpoint);
                SourceRunner::push(s, client, signals, deps)
            } else {
                SourceRunner::new(s, deps)
            }
            .with_context(|| format!("starting source {:?}", s.name))?;
            let handle = runner.spawn(rt.handle());
            inboxes.insert(s.name.clone(), handle.inbox());
            runners.push((s.name.clone(), handle));
        }
        let weak_writer = Arc::downgrade(&writer);
        drop(writer);

        let lock_watch = {
            let _ = probes.set(
                runners
                    .iter()
                    .map(|(n, h)| (n.clone(), h.probe()))
                    .collect(),
            );
            let (shared, guard) = (shared.clone(), guard.clone());
            std::thread::Builder::new()
                .name("herdlake-lock".to_owned())
                .spawn(move || watch_lock(guard, &shared))?
        };
        let versions = guard.clone();
        let commit = {
            let (shared, layouts, buffer, feed, schemas) = (
                shared.clone(),
                layouts.clone(),
                buffer.clone(),
                feed.clone(),
                schemas.clone(),
            );
            let ingest = config.ingest.clone();
            let trim = CacheTrim::new(&config);
            std::thread::Builder::new()
                .name("herdlake-commit".to_owned())
                .spawn(move || {
                    let mut exit = ExitGuard::new(&shared, "commit");
                    let c = CommitLoop {
                        committer,
                        lock: guard,
                        layouts,
                        buffer,
                        feed,
                        schemas,
                        ingest,
                        shared: shared.clone(),
                        trim,
                        gate: Gate::default(),
                    };
                    let done = c.run();
                    // Ok only once drained at shutdown; errors already
                    // stopped the writers.
                    exit.clean = true;
                    done
                })?
        };
        let background = {
            let shared = shared.clone();
            let feed = feed.clone();
            let every = Duration::from_millis(config.ingest.commit_interval_ms.max(100));
            let fold_every = Duration::from_millis(config.ingest.fold_interval_ms.max(100));
            let compact_every =
                Duration::from_secs(config.ingest.offsets_compact_interval_s.max(1));
            let maintain_every =
                Duration::from_secs(config.maintenance.maintenance_interval_s.max(1));
            let mismatch_every = mismatch_every();
            let trim = CacheTrim::new(&config);
            let maintenance =
                LazyMaintenance::new(&config, shared.closing.clone(), versions.clone());
            std::thread::Builder::new()
                .name("herdlake-background".to_owned())
                .spawn(move || {
                    let mut exit = ExitGuard::new(&shared, "background");
                    let b = Background {
                        folder,
                        active,
                        maintenance,
                        writer: weak_writer,
                        layouts,
                        inboxes,
                        shared: shared.clone(),
                        every,
                        fold_every,
                        compact_every,
                        maintain_every,
                        mismatch_every,
                        delivered: HashMap::new(),
                        warned: HashMap::new(),
                        recorded: None,
                        trim,
                        snapshot_trim_failed: Arc::new(AtomicBool::new(false)),
                        versions,
                        gates: Gates::default(),
                        feed,
                    };
                    b.run();
                    // Ends on stop, or after a writer stopped everything.
                    exit.clean = shared.stopping.load(Ordering::SeqCst) || shared.lost();
                })?
        };
        info!(sources, "ingest started");
        Ok(IngestHandle {
            rt: Some(rt),
            runners,
            push,
            buffer,
            shared,
            commit: Some(commit),
            background: Some(background),
            lock_watch: Some(lock_watch),
            probes,
        })
    }
}

impl IngestHandle {
    /// Why the ingest cannot go on (the writer lock was lost), if so.
    /// Shut it down then.
    pub fn fatal(&self) -> Option<String> {
        self.shared.stop.reason()
    }

    /// The timing of the latest commits that wrote changes (at most a few
    /// thousand), oldest first.
    pub fn commit_times(&self) -> Vec<CommitTime> {
        self.shared
            .commit_times
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .copied()
            .collect()
    }

    /// The timing of the latest background lake transactions (folds,
    /// offset compactions, maintenance rounds), oldest first.
    pub fn lake_work(&self) -> Vec<LakeWorkTime> {
        self.shared
            .lake_work
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .cloned()
            .collect()
    }

    /// What DuckDB holds in memory, by connection (`commit`, `fold`,
    /// `maintenance`, `snapshots`) and tag, in bytes, largest first.
    /// Sampled every [`MEMORY_EVERY`]; each connection is its own DuckDB
    /// instance with its own `memory_limit`.
    pub fn lake_memory(&self) -> LakeMemory {
        self.shared
            .memory
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    /// What keeps the ingest from being caught up since `since`, one line
    /// each, such as `files/db03 (snapshotting)`; empty once it is. Caught
    /// up: every polled source finished a listing since its scheduling loop
    /// last (re)started; every database being synced (pending,
    /// snapshotting, live or in error) is live and, for
    /// polled sources, had a read started at or after `since` committed
    /// (see [`crate::DbStats::read_at`]); no snapshot is requested, running or
    /// waiting for its swap; and nothing is buffered. Push sources take
    /// part only with their snapshots: their databases are read when their
    /// SDKs say so.
    pub fn behind(&self, since: DateTime<Utc>) -> Vec<String> {
        let mut out = Vec::new();
        match *self
            .shared
            .requested
            .lock()
            .unwrap_or_else(|e| e.into_inner())
        {
            None => out.push("requested snapshots (not read yet)".to_owned()),
            Some(0) => {}
            Some(n) => out.push(format!("{n} requested snapshots")),
        }
        if self.buffer.bytes() > 0 {
            out.push("changes not committed yet".to_owned());
        }
        for (source, stats) in self.stats() {
            source_behind(&source, &stats, since, &mut out);
        }
        out
    }

    /// Whether [`IngestHandle::behind`] is empty.
    pub fn caught_up(&self, since: DateTime<Utc>) -> bool {
        self.behind(since).is_empty()
    }

    /// Where every source stands.
    pub fn stats(&self) -> Vec<(String, SourceStats)> {
        self.runners
            .iter()
            .map(|(n, h)| (n.clone(), h.stats()))
            .collect()
    }

    /// Per (source, source table), the rows with a `_hl_mismatch` at the
    /// last count (every 5 minutes, the first at the start; empty before
    /// it). Tables not created yet are missing.
    pub fn mismatch_counts(&self) -> BTreeMap<(String, String), u64> {
        self.probe().mismatch_counts()
    }

    /// A reader of the ingest's state for the status report, usable from
    /// any thread while the handle is shut down elsewhere.
    pub fn probe(&self) -> IngestProbe {
        IngestProbe {
            runners: self.probes.clone(),
            shared: self.shared.clone(),
            buffer: self.buffer.clone(),
        }
    }

    /// The hubs of the push sources.
    pub fn push_endpoints(&self) -> Vec<PushEndpoint> {
        self.push.clone()
    }

    /// Bytes buffered and the buffer's limit.
    pub fn buffer_load(&self) -> (usize, usize) {
        (self.buffer.bytes(), self.buffer.max_bytes())
    }

    /// The buffer, for servers that check its load after the handle is
    /// gone (see [`Buffer::bytes`] and [`Buffer::max_bytes`]).
    pub fn buffer(&self) -> Arc<Buffer> {
        self.buffer.clone()
    }

    /// The runtime the runners run on, for servers that share it.
    pub fn runtime(&self) -> tokio::runtime::Handle {
        self.rt
            .as_ref()
            .expect("the runtime lives until shutdown")
            .handle()
            .clone()
    }

    /// Closes every push hub: waiting and later SDK requests get 503, and
    /// jobs in flight fail as unreachable.
    pub fn close_push(&self) {
        for p in &self.push {
            p.hub.close();
        }
    }

    /// Closes the push hubs, stops polling, commits what is buffered,
    /// folds once more and ends every thread; then releases the writer
    /// lock. Logs the API calls each source with an API budget used.
    pub fn shutdown(mut self) -> Result<()> {
        info!("stopping");
        self.shared.closing.store(true, Ordering::SeqCst);
        self.close_push();
        let budgets: Vec<(String, Arc<ApiBudget>)> = self
            .runners
            .iter()
            .filter_map(|(n, h)| h.api_budget().map(|b| (n.clone(), b)))
            .collect();
        if let Some(rt) = &self.rt {
            let runners = std::mem::take(&mut self.runners);
            rt.block_on(async {
                let stops = runners.into_iter().map(|(_, h)| h.stop());
                for stop in stops {
                    stop.await;
                }
            });
        }
        self.shared.draining.store(true, Ordering::SeqCst);
        let committed = match self.commit.take().map(JoinHandle::join) {
            Some(Ok(r)) => r,
            Some(Err(_)) => Err(anyhow!("the commit thread panicked")),
            None => Ok(()),
        };
        self.shared.stopping.store(true, Ordering::SeqCst);
        if let Some(b) = self.background.take()
            && b.join().is_err()
        {
            error!("the background thread panicked");
        }
        self.shared.release.store(true, Ordering::SeqCst);
        if let Some(l) = self.lock_watch.take() {
            let _ = l.join();
        }
        if let Some(rt) = self.rt.take() {
            rt.shutdown_timeout(Duration::from_secs(10));
        }
        // D1 sources of one account share a budget: count it once.
        let mut seen: Vec<&Arc<ApiBudget>> = Vec::new();
        for (source, budget) in &budgets {
            if !seen.iter().any(|b| Arc::ptr_eq(b, budget)) {
                seen.push(budget);
                info!(source = %source, api_calls = budget.used(), "api calls used");
            }
        }
        committed?;
        if let Some(f) = self.fatal() {
            bail!("{f}");
        }
        info!("stopped");
        Ok(())
    }
}

impl Drop for IngestHandle {
    fn drop(&mut self) {
        // Without shutdown (an error path): stop writing at once.
        self.close_push();
        self.shared.stop.halt();
        self.shared.closing.store(true, Ordering::SeqCst);
        self.shared.draining.store(true, Ordering::SeqCst);
        self.shared.stopping.store(true, Ordering::SeqCst);
        self.shared.release.store(true, Ordering::SeqCst);
        if let Some(rt) = self.rt.take() {
            rt.shutdown_background();
        }
    }
}

/// Marks a writer thread's end: unless it ended cleanly (`clean`), which
/// includes a panic, every writer stops and serve exits with an error.
struct ExitGuard {
    shared: Arc<Shared>,
    name: &'static str,
    clean: bool,
}

impl ExitGuard {
    fn new(shared: &Arc<Shared>, name: &'static str) -> Self {
        Self {
            shared: shared.clone(),
            name,
            clean: false,
        }
    }
}

impl Drop for ExitGuard {
    fn drop(&mut self) {
        if !self.clean || std::thread::panicking() {
            let how = if std::thread::panicking() {
                "panicked"
            } else {
                "returned"
            };
            self.shared.stop_writing(format!(
                "the {} thread ended unexpectedly ({how}); stopping all writes",
                self.name
            ));
        }
    }
}

/// Checks the writer lock every [`LOCK_CHECK`] (the commit thread also
/// checks it before every commit) and releases it once every writer ended.
fn watch_lock(guard: Arc<Mutex<LockGuard>>, shared: &Shared) {
    let mut next = Instant::now() + LOCK_CHECK;
    while !shared.release.load(Ordering::SeqCst) {
        std::thread::sleep(Duration::from_millis(50));
        if shared.lost() || Instant::now() < next {
            continue;
        }
        next = Instant::now() + LOCK_CHECK;
        let checked = guard.lock().unwrap_or_else(|e| e.into_inner()).check();
        if let Err(e) = checked {
            shared.stop_writing(format!("lost the writer lock, stopping all writes: {e:#}"));
        }
    }
    drop(guard);
}

struct CommitLoop {
    committer: Committer,
    lock: Arc<Mutex<LockGuard>>,
    layouts: Arc<Mutex<Layouts>>,
    buffer: Arc<Buffer>,
    feed: Arc<CommitFeed>,
    schemas: SchemaMap,
    ingest: IngestSection,
    shared: Arc<Shared>,
    trim: CacheTrim,
    /// Rounds without changes: the lake version they last looked at.
    gate: Gate<i64>,
}

impl CommitLoop {
    fn run(mut self) -> Result<()> {
        let interval = Duration::from_millis(self.ingest.commit_interval_ms.max(10));
        let per_db = usize::try_from(self.ingest.per_db_batch_max)
            .unwrap_or(usize::MAX)
            .max(1);
        let mut next_memory = Instant::now();
        let mut next_trim = self.trim.next();
        loop {
            failpoint_panic("commit_thread_panic");
            // Between two commits: nothing else runs on this connection.
            if next_trim.is_some_and(|t| Instant::now() >= t) {
                let ok = self.shared.note_trim(
                    "commit",
                    herdlake_lake::trim_caches(self.committer.conn(), self.trim.limit()),
                );
                next_trim = self.trim.next_after(ok);
            }
            if Instant::now() >= next_memory {
                next_memory = Instant::now() + MEMORY_EVERY;
                self.shared.set_memory(
                    "commit",
                    herdlake_lake::duckdb_memory(self.committer.conn()),
                );
            }
            let started = Instant::now();
            if self.shared.lost() {
                bail!(
                    "the writer lock was lost; the buffered changes are read again on the next start"
                );
            }
            herdlake_core::failpoint_hold("commit_hold");
            let draining = self.shared.draining.load(Ordering::SeqCst);
            let batch = self.buffer.take(per_db);
            let empty = batch.changes.is_empty();
            self.commit(batch, draining)?;
            // The batch is in the lake: queries no longer need its copy.
            self.buffer.release_taken();
            if draining {
                if empty && self.buffer.bytes() == 0 {
                    return Ok(());
                }
                continue;
            }
            let rest = interval.saturating_sub(started.elapsed());
            self.shared.sleep(rest, &self.shared.draining);
        }
    }

    /// Commits `batch`, retrying until it is in the lake. Gives up only
    /// when the lock is lost, or after [`DRAIN_ATTEMPTS`] while draining.
    fn commit(&mut self, batch: Batch, draining: bool) -> Result<()> {
        let epochs = batch.epochs();
        let changes = batch.changes.len();
        if changes > 0 {
            failpoint_stall("stall_commit");
        }
        let started = Instant::now();
        let mut attempt: u32 = 0;
        loop {
            if self.shared.lost() {
                bail!(
                    "the writer lock was lost; the buffered changes are read again on the next start"
                );
            }
            // Closes most of the window between losing the lock and the
            // watcher noticing; the writer token closes the rest.
            let checked = {
                let mut lock = self.lock.lock().unwrap_or_else(|e| e.into_inner());
                if changes == 0 {
                    lock.check_version()
                } else {
                    lock.check().map(|()| None)
                }
            };
            let version = match checked {
                Ok(v) => v,
                Err(e) => {
                    self.shared
                        .stop_writing(format!("lost the writer lock, stopping all writes: {e:#}"));
                    bail!(
                        "the writer lock was lost; the buffered changes are read again on the next start"
                    );
                }
            };
            // Without changes a commit only looks for positions something
            // else moved, which takes a write to the lake. The requests of
            // `prepare` come from memory and never wait for one.
            let idle = changes == 0 && !draining && !self.gate.due(&version);
            let attempt_started = Instant::now();
            let result = {
                let mut layouts = self.layouts.lock().unwrap_or_else(|e| e.into_inner());
                let schemas = &self.schemas;
                self.committer
                    .prepare(&batch, &|k| schemas.get(k), &mut layouts)
                    .and_then(|()| {
                        if idle {
                            return Ok(CommitOutcome::default());
                        }
                        self.committer.commit(batch.clone(), &layouts)
                    })
            };
            match result {
                Ok(out) => {
                    self.feed.publish(&epochs, &out.committed);
                    if changes == 0 {
                        self.gate.finish(version, true);
                    }
                    if out.batch_no > 0 {
                        self.shared.log_rows.fetch_add(1, Ordering::SeqCst);
                        let time = CommitTime {
                            at: Instant::now(),
                            ms: started.elapsed().as_secs_f64() * 1000.0,
                            last_attempt_ms: attempt_started.elapsed().as_secs_f64() * 1000.0,
                            changes,
                            attempts: attempt + 1,
                            steps: out.steps,
                        };
                        push_ring(&self.shared.commit_times, time);
                        debug!(
                            batch = out.batch_no,
                            changes,
                            dbs = out.committed.len(),
                            mismatches = out.mismatches,
                            "committed"
                        );
                    }
                    if attempt >= NOTABLE_RETRIES {
                        info!(attempts = attempt + 1, "commit succeeded after retries");
                    }
                    return Ok(());
                }
                Err(e) => {
                    if e.downcast_ref::<WriterFenced>().is_some() {
                        self.shared.stop_writing(format!("{e:#}"));
                        return Err(e);
                    }
                    attempt += 1;
                    if is_conflict(&e) {
                        debug!(attempt, error = %format!("{e:#}"), "commit conflict; retrying");
                    } else if attempt == 1 || attempt.is_multiple_of(20) {
                        warn!(attempt, error = %format!("{e:#}"), "commit failed; retrying");
                    }
                    if draining && attempt >= DRAIN_ATTEMPTS {
                        return Err(e.context(
                            "giving up the buffered changes at shutdown; they are read again on the next start",
                        ));
                    }
                    let backoff = Duration::from_millis(20u64.saturating_mul(1 << attempt.min(6)));
                    std::thread::sleep(backoff.min(Duration::from_secs(1)));
                }
            }
        }
    }
}

/// A `requested` snapshot row: source, db, gen, tables (JSON).
type RequestedRow = (String, String, i64, Option<String>);

/// Per (source, db): the newest token and the union of the tables.
type Requests = BTreeMap<(String, String), (i64, Option<Vec<String>>)>;

/// The maintenance instance, opened when first needed: a start need not
/// wait for it, and a short run may never use it.
struct LazyMaintenance {
    workspace: String,
    lake: LakeSection,
    cfg: MaintenanceSection,
    stopping: Arc<AtomicBool>,
    /// The writer lock, whose connection maintenance shares.
    lock: Arc<Mutex<LockGuard>>,
    open: Option<Maintenance>,
}

impl LazyMaintenance {
    fn new(config: &Config, stopping: Arc<AtomicBool>, lock: Arc<Mutex<LockGuard>>) -> Self {
        Self {
            workspace: config.workspace_id.clone(),
            lake: config.lake.clone(),
            cfg: config.maintenance.clone(),
            stopping,
            lock,
            open: None,
        }
    }

    fn get(&mut self) -> Result<&Maintenance> {
        Ok(self.get_mut()?)
    }

    fn get_mut(&mut self) -> Result<&mut Maintenance> {
        if self.open.is_none() {
            let opened = Maintenance::new(&self.lake, &self.cfg)
                .context("opening the lake (maintenance)")?;
            self.open = Some(
                opened
                    .until(self.stopping.clone())
                    .on_lock(self.lock.clone()),
            );
        }
        Ok(self.open.as_mut().expect("opened above"))
    }

    /// Unix seconds of the last complete maintenance round, if any.
    fn maintained_at(&self) -> Result<Option<i64>> {
        let mut guard = self.lock.lock().unwrap_or_else(|e| e.into_inner());
        guard.maintained_at(&self.workspace)
    }

    /// Records a complete maintenance round now; a failure only costs a
    /// stop round that was not needed.
    fn record(&self) {
        let mut guard = self.lock.lock().unwrap_or_else(|e| e.into_inner());
        if let Err(e) = guard.set_maintained_at(&self.workspace, unix_now()) {
            debug!(error = %format!("{e:#}"), "recording the maintenance round failed");
        }
    }
}

fn unix_now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs() as i64)
}

/// How often a round over an unchanged lake is recorded.
const RECORD_UNCHANGED_EVERY: Duration = Duration::from_secs(300);

struct Background {
    folder: Folder,
    active: ActiveSegment,
    maintenance: LazyMaintenance,
    /// Only to sample its memory; the runners own it.
    writer: std::sync::Weak<SnapshotWriter>,
    layouts: Arc<Mutex<Layouts>>,
    inboxes: HashMap<String, SnapshotInbox>,
    shared: Arc<Shared>,
    /// How often snapshot swaps and requests are looked at.
    every: Duration,
    fold_every: Duration,
    compact_every: Duration,
    maintain_every: Duration,
    mismatch_every: Duration,
    /// The newest requested-snapshot token handed to a runner, per
    /// (source, db).
    delivered: HashMap<(String, String), i64>,
    /// When a repeating maintenance warning was last logged.
    warned: HashMap<String, Instant>,
    /// When this process last recorded a complete maintenance round.
    recorded: Option<Instant>,
    trim: CacheTrim,
    /// A trim of the snapshot writer's instance could not set its limit
    /// back: trim again at the next round.
    snapshot_trim_failed: Arc<AtomicBool>,
    /// The lock's connection, which also reads the lake version.
    versions: Arc<Mutex<LockGuard>>,
    gates: Gates,
    /// Tells the runners which snapshots were swapped in.
    feed: Arc<CommitFeed>,
}

/// Which lake version each periodic job of the background thread last
/// covered completely: an idle lake is left alone. Every write to the lake
/// moves the version, whichever process or thread wrote it.
#[derive(Default)]
struct Gates {
    fold: Gate<i64>,
    compact: Gate<i64>,
    finish: Gate<i64>,
    requests: Gate<i64>,
    schema_pending: Gate<i64>,
    /// With the number of layouts: a commit may learn of a table without
    /// writing.
    mismatches: Gate<(i64, usize)>,
    /// With the number of layouts and the active segment, which a fold
    /// switches without writing.
    maintenance: Gate<(i64, usize, usize)>,
}

impl Background {
    fn run(mut self) {
        let mut next_maintenance = Instant::now() + self.maintain_every;
        // The first round folds what a crash left in the segments.
        let mut next_fold = Instant::now();
        let mut next_compaction = Instant::now() + self.compact_every;
        let mut next_memory = Instant::now();
        // Not at once: the count scans every table, which would hold up
        // the start.
        let mut next_mismatch = Instant::now() + self.mismatch_every.min(self.maintain_every);
        let mut next_trim = self.trim.next();
        loop {
            failpoint_panic("background_thread_panic");
            if self.shared.lost() {
                return;
            }
            let stopping = self.shared.stopping.load(Ordering::SeqCst);
            // Read before anything else, so the layouts and every job below
            // cover at least what this version holds.
            let seen = self
                .versions
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .version();
            let layouts = self
                .layouts
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clone();
            // At the stop only what is left: work not done now is done after
            // the next start, as after a crash.
            if (stopping || Instant::now() >= next_fold) && self.gates.fold.due(&seen) {
                next_fold = Instant::now() + self.fold_every;
                let done = self.fold(&layouts);
                self.gates.fold.finish(seen, done);
                if self.shared.lost() {
                    return;
                }
            }
            let compact = match stopping {
                true => self.shared.log_rows.load(Ordering::SeqCst) >= STOP_COMPACT_ROWS,
                false => Instant::now() >= next_compaction,
            };
            if compact && self.gates.compact.due(&seen) {
                next_compaction = Instant::now() + self.compact_every;
                let done = self.compact_offsets();
                self.gates.compact.finish(seen, done);
                if self.shared.lost() {
                    return;
                }
            }
            if self.gates.finish.due(&seen) {
                let done = self.finish(&layouts);
                self.gates.finish.finish(seen, done);
            }
            if stopping {
                self.stop_round(&layouts);
                return;
            }
            if self.shared.closing.load(Ordering::SeqCst) {
                // The last commits are on their way. What follows can wait
                // for the next start and would only hold up the stop.
                self.shared.sleep(self.every, &self.shared.stopping);
                continue;
            }
            if next_trim.is_some_and(|t| Instant::now() >= t)
                || self.snapshot_trim_failed.swap(false, Ordering::SeqCst)
            {
                let ok = self.trim_caches();
                next_trim = self.trim.next_after(ok);
            }
            if Instant::now() >= next_memory {
                next_memory = Instant::now() + MEMORY_EVERY;
                self.sample_memory();
                if self.gates.schema_pending.due(&seen) {
                    let done = self.read_schema_pending();
                    self.gates.schema_pending.finish(seen, done);
                }
            }
            if self.gates.requests.due(&seen) {
                let done = self.deliver_requests();
                self.gates.requests.finish(seen, done);
            }
            let known = seen.map(|v| (v, layouts.len()));
            if Instant::now() >= next_mismatch
                && self.gates.mismatches.due(&known)
                && !self.shared.lost()
            {
                let done = self.count_mismatches(&layouts);
                self.gates.mismatches.finish(known, done);
                next_mismatch = Instant::now() + self.mismatch_every;
            }
            if Instant::now() >= next_maintenance && !self.shared.lost() {
                self.maintain(&layouts, seen);
                next_maintenance = Instant::now() + self.maintain_every;
            }
            self.shared.sleep(self.every, &self.shared.stopping);
        }
    }

    /// The maintenance round of a stop, after the last commits and folds:
    /// only when the last complete round is `stop_round_after_s` old or
    /// there was none, and cut off after `stop_round_budget_s`.
    fn stop_round(&mut self, layouts: &Layouts) {
        let after = self.maintenance.cfg.stop_round_after_s;
        if after == 0 || self.shared.lost() {
            return;
        }
        let last = match self.maintenance.maintained_at() {
            Ok(last) => last,
            Err(e) => {
                warn!(error = %format!("{e:#}"), "no maintenance at stop: reading the last round failed");
                return;
            }
        };
        if last.is_some_and(|t| unix_now() - t < after as i64) {
            return;
        }
        let budget = Duration::from_secs(self.maintenance.cfg.stop_round_budget_s);
        info!(budget_s = budget.as_secs(), "maintenance at stop");
        let mut tables: Vec<(String, String)> = layouts.keys().cloned().collect();
        tables.sort();
        let active = self.active.index();
        let began = Instant::now();
        let result = self.maintenance.get_mut().and_then(|m| {
            m.until_deadline(began + budget);
            m.run_once_with(&tables, Some(active))
        });
        match result {
            Ok(report) => {
                info!(
                    flushed = report.flushed.len(),
                    rewritten = report.rewritten.len(),
                    partitioned = report.partitioned.len(),
                    complete = !report.incomplete,
                    ms = report.ms as u64,
                    "maintenance at stop done"
                );
                for e in report.errors.iter().filter(|e| !e.starts_with("warning:")) {
                    warn!(error = %e, "maintenance at stop: a step failed; retried next round");
                }
                if !report.incomplete {
                    self.maintenance.record();
                }
            }
            Err(e) => warn!(error = %format!("{e:#}"), "maintenance at stop failed"),
        }
    }

    /// False when changes may be left in the segments.
    fn fold(&self, layouts: &Layouts) -> bool {
        let folded = if failpoint_once("fold_fails") {
            Err(anyhow::anyhow!("failpoint"))
        } else {
            self.folder.fold(layouts)
        };
        let done = folded.is_ok();
        match folded {
            Ok(r) => {
                for s in &r.spans {
                    let work = LakeWorkTime {
                        work: LakeWork::Fold,
                        span: s.span,
                        table: Some((s.table.clone(), s.rows)),
                    };
                    push_ring(&self.shared.lake_work, work);
                }
                if r.log_rows > 0 {
                    debug!(tables = r.tables, changes = r.log_rows, "folded");
                }
            }
            Err(e) if e.downcast_ref::<WriterFenced>().is_some() => {
                self.shared.stop_writing(format!("{e:#}"));
            }
            Err(e) if is_conflict(&e) => {
                debug!(error = %format!("{e:#}"), "fold conflict; retrying")
            }
            Err(e) => warn!(error = %format!("{e:#}"), "fold failed; retrying"),
        }
        done
    }

    /// Trims the fold and maintenance instances here, between their jobs,
    /// and queues a trim of the snapshot writer's instance on its thread
    /// (a failure there sets `snapshot_trim_failed`, which brings the next
    /// round forward). False when a limit could not be set back.
    fn trim_caches(&self) -> bool {
        let fold = self.shared.note_trim(
            "fold",
            herdlake_lake::trim_caches(self.folder.conn(), self.trim.limit()),
        );
        let maintenance = self
            .maintenance
            .open
            .as_ref()
            .is_none_or(|m| self.shared.note_trim("maintenance", m.trim_caches()));
        if let Some(writer) = self.writer.upgrade() {
            let limit = self.trim.limit().to_owned();
            let (shared, failed) = (self.shared.clone(), self.snapshot_trim_failed.clone());
            let _ = writer.run_detached(
                move |conn| herdlake_lake::trim_caches(conn, &limit),
                move |r| {
                    if !shared.note_trim("snapshots", r) {
                        failed.store(true, Ordering::SeqCst);
                    }
                },
            );
        }
        fold && maintenance
    }

    fn sample_memory(&self) {
        let shared = &self.shared;
        shared.set_memory("fold", herdlake_lake::duckdb_memory(self.folder.conn()));
        if let Some(m) = &self.maintenance.open {
            shared.set_memory("maintenance", m.memory());
        }
        if let Some(writer) = self.writer.upgrade() {
            let shared = shared.clone();
            let _ = writer.sample_memory(move |r| shared.set_memory("snapshots", r));
        }
    }

    /// Reads the first rows of `_herdlake.schema_pending` and their count.
    /// False when that failed.
    fn read_schema_pending(&self) -> bool {
        let read = read_txn(self.folder.conn(), || {
            let conn = self.folder.conn();
            let total: i64 = conn.query_row(
                "SELECT count(*) FROM lake._herdlake.schema_pending",
                [],
                |r| r.get(0),
            )?;
            let mut st = conn.prepare(&format!(
                "SELECT source, db, coalesce(tbl, ''), coalesce(kind, '') \
                 FROM lake._herdlake.schema_pending ORDER BY 1, 2, 3, 4 LIMIT {SCHEMA_PENDING_ROWS}"
            ))?;
            let rows = st
                .query_map([], |r| {
                    Ok(SchemaPendingRow {
                        source: r.get(0)?,
                        db: r.get(1)?,
                        table: r.get(2)?,
                        kind: r.get(3)?,
                    })
                })?
                .collect::<Result<Vec<_>, _>>()?;
            Ok(SchemaPending {
                rows,
                total: u64::try_from(total).unwrap_or(0),
                error: None,
            })
        });
        let mut slot = self
            .shared
            .schema_pending
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let done = read.is_ok();
        match read {
            Ok(p) => *slot = p,
            Err(e) => {
                debug!(error = %format!("{e:#}"), "reading the pending schema changes failed");
                slot.error = Some("reading _herdlake.schema_pending failed".to_owned());
            }
        }
        done
    }

    /// Counts the rows with a `_hl_mismatch` of every table; a table that
    /// cannot be read keeps its last count, and the result is false.
    fn count_mismatches(&mut self, layouts: &Layouts) -> bool {
        let mut tables: Vec<(String, String)> = layouts.keys().cloned().collect();
        tables.sort();
        let (counts, errors) = match self.maintenance.get() {
            Ok(m) => m.mismatch_counts(&tables),
            Err(e) => (BTreeMap::new(), vec![format!("{e:#}")]),
        };
        for e in &errors {
            debug!(error = %e, "counting mismatched rows failed");
        }
        let mut slot = self
            .shared
            .mismatches
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        slot.retain(|k, _| layouts.contains_key(k));
        slot.extend(counts);
        errors.is_empty()
    }

    /// False when it failed.
    fn compact_offsets(&self) -> bool {
        let compacted = self.folder.compact_offsets();
        let done = compacted.is_ok();
        match compacted {
            Ok(r) => {
                // Rows committed meanwhile are counted off too: the number
                // only has to be about right.
                self.shared.log_rows.store(0, Ordering::SeqCst);
                if let Some(span) = r.span {
                    let work = LakeWorkTime {
                        work: LakeWork::CompactOffsets,
                        span,
                        table: None,
                    };
                    push_ring(&self.shared.lake_work, work);
                    debug!(
                        dbs = r.dbs,
                        log_rows = r.log_rows,
                        held_ms = r.held_ms as u64,
                        "compacted the position log"
                    );
                }
            }
            Err(e) if e.downcast_ref::<WriterFenced>().is_some() => {
                self.shared.stop_writing(format!("{e:#}"));
            }
            Err(e) if is_conflict(&e) => {
                debug!(error = %format!("{e:#}"), "position log compaction conflict; retrying")
            }
            Err(e) => warn!(error = %format!("{e:#}"), "position log compaction failed; retrying"),
        }
        done
    }

    /// False when a finished snapshot still waits to be swapped in.
    fn finish(&self, layouts: &Layouts) -> bool {
        match self.folder.finish_snapshots(layouts) {
            Ok(report) => {
                self.feed.publish_swaps(&report.generations);
                let done = report.failed.is_empty() && report.waiting == 0;
                for key in &report.swapped {
                    info!(source = %key.0, db = %key.1, "snapshot swapped in");
                }
                for (key, e) in &report.failed {
                    if e.downcast_ref::<WriterFenced>().is_some() {
                        self.shared.stop_writing(format!("{e:#}"));
                    } else if is_conflict(e) {
                        debug!(source = %key.0, db = %key.1, error = %format!("{e:#}"), "snapshot swap conflict; retrying");
                    } else {
                        warn!(source = %key.0, db = %key.1, error = %format!("{e:#}"), "snapshot swap failed; retrying");
                    }
                }
                done
            }
            Err(e) => {
                warn!(error = %format!("{e:#}"), "reading finished snapshots failed");
                false
            }
        }
    }

    /// Hands `requested` snapshot rows to the runners of their sources;
    /// false when they could not be read.
    fn deliver_requests(&mut self) -> bool {
        let rows: Result<Vec<RequestedRow>> = read_txn(self.folder.conn(), || {
            let mut st = self.folder.conn().prepare(
                "SELECT source, db, gen, tables FROM lake._herdlake.snapshots WHERE status = 'requested'",
            )?;
            let rows = st
                .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))?
                .collect::<Result<_, _>>()?;
            Ok(rows)
        });
        let rows = match rows {
            Ok(r) => r,
            Err(e) => {
                debug!(error = %format!("{e:#}"), "reading requested snapshots failed");
                return false;
            }
        };
        *self
            .shared
            .requested
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some(rows.len());
        let mut by_db = Requests::new();
        for (source, db, generation, tables) in rows {
            let tables = match tables.as_deref().map(serde_json::from_str::<Vec<String>>) {
                None => None,
                Some(Ok(t)) => Some(t),
                Some(Err(_)) => {
                    warn!(source = %source, db = %db, "a requested snapshot has a malformed table list; snapshotting the whole database");
                    None
                }
            };
            let entry = by_db
                .entry((source, db))
                .or_insert((generation, Some(Vec::new())));
            entry.0 = entry.0.max(generation);
            entry.1 = match (entry.1.take(), tables) {
                (Some(mut a), Some(b)) => {
                    a.extend(b);
                    a.sort();
                    a.dedup();
                    Some(a)
                }
                _ => None,
            };
        }
        for ((source, db), (token, tables)) in by_db {
            let key = (source.clone(), db.clone());
            if self.delivered.get(&key).is_some_and(|t| *t >= token) {
                continue;
            }
            let Some(inbox) = self.inboxes.get(&source) else {
                warn!(source = %source, db = %db, "a snapshot was requested for a source that is not configured");
                self.delivered.insert(key, token);
                continue;
            };
            info!(source = %source, db = %db, tables = ?tables, "snapshot requested");
            inbox.request(&db, token, tables);
            self.delivered.insert(key, token);
        }
        true
    }

    /// A maintenance round; only what the clock makes due while the lake
    /// is as the last complete round left it.
    fn maintain(&mut self, layouts: &Layouts, seen: Option<i64>) {
        let active = self.active.index();
        let state = seen.map(|v| (v, layouts.len(), active));
        let changed = self.gates.maintenance.due(&state);
        let mut tables: Vec<(String, String)> = layouts.keys().cloned().collect();
        tables.sort();
        let began = Instant::now();
        let result = if failpoint_once("maintenance_fails") {
            Err(anyhow::anyhow!("failpoint"))
        } else {
            self.maintenance.get().and_then(|m| {
                if changed {
                    m.run_once_with(&tables, Some(active))
                } else {
                    m.run_timed(&tables)
                }
            })
        };
        let complete = result.as_ref().is_ok_and(|r| !r.incomplete);
        if changed {
            self.gates.maintenance.finish(state, complete);
        }
        if complete
            && (changed
                || self
                    .recorded
                    .is_none_or(|t| t.elapsed() >= RECORD_UNCHANGED_EVERY))
        {
            self.maintenance.record();
            self.recorded = Some(Instant::now());
        }
        let work = LakeWorkTime {
            work: LakeWork::Maintenance,
            span: TxnSpan {
                began,
                commit_started: began,
                ended: Instant::now(),
            },
            table: None,
        };
        push_ring(&self.shared.lake_work, work);
        match result {
            Ok(report) => {
                if !report.flushed.is_empty()
                    || !report.rewritten.is_empty()
                    || !report.partitioned.is_empty()
                    || report.retention_deleted > 0
                {
                    info!(
                        flushed = report.flushed.len(),
                        rewritten = report.rewritten.len(),
                        partitioned = report.partitioned.len(),
                        retention_deleted = report.retention_deleted,
                        ms = report.ms as u64,
                        "maintenance"
                    );
                }
                for e in &report.errors {
                    if is_conflict_text(e) {
                        debug!(error = %e, "maintenance conflict; retried next round");
                    } else if e.starts_with("warning:") {
                        // The same warning comes back every round.
                        let key = e.split(" has ").next().unwrap_or(e).to_owned();
                        let due = self
                            .warned
                            .get(&key)
                            .is_none_or(|t| t.elapsed() >= REPEAT_WARNING);
                        if due {
                            warn!("{e}");
                            self.warned.insert(key, Instant::now());
                        }
                    } else {
                        warn!(error = %e, "maintenance step failed; retried next round");
                    }
                }
            }
            Err(e) => warn!(error = %format!("{e:#}"), "maintenance failed; retried next round"),
        }
    }
}

fn is_conflict_text(e: &str) -> bool {
    e.to_ascii_lowercase().contains("conflict")
}

/// The part of [`IngestHandle::behind`] for one source. A polled source
/// counts as listed only while its current scheduling loop has listed its
/// databases: after a panic the loop starts again with nothing listed.
fn source_behind(source: &str, stats: &SourceStats, since: DateTime<Utc>, out: &mut Vec<String>) {
    if !stats.push && !stats.listed {
        out.push(format!("{source} (not listed yet)"));
    }
    for (db, d) in &stats.dbs {
        let why = match d.status {
            Status::NotInstalled | Status::Deleted | Status::Purging => continue,
            Status::Live if stats.push => continue,
            Status::Live if d.read_at.is_some_and(|t| t >= since) => continue,
            Status::Live => "not read since the start",
            other => other.as_str(),
        };
        out.push(format!("{source}/{db} ({why})"));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_polled_source_restarted_after_a_panic_is_behind_until_it_lists_again() {
        let since = Utc::now();
        let behind = |stats: &SourceStats| {
            let mut out = Vec::new();
            source_behind("files", stats, since, &mut out);
            out
        };
        let mut stats = SourceStats::default();
        assert_eq!(behind(&stats), ["files (not listed yet)"]);
        stats.discoveries = 1;
        stats.listed = true;
        assert!(behind(&stats).is_empty());
        stats.forget_after_panic();
        assert_eq!(stats.discoveries, 1);
        assert_eq!(behind(&stats), ["files (not listed yet)"]);
        stats.discoveries = 2;
        stats.listed = true;
        assert!(behind(&stats).is_empty());
        // A push source is read when its SDKs say so: never "not listed".
        let push = SourceStats {
            push: true,
            ..SourceStats::default()
        };
        assert!(behind(&push).is_empty());
    }
}
