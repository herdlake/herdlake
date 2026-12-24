//! Scheduling of one source: a [`SourceRunner`] finds the source's
//! databases, keeps the registry up to date and works on each database in
//! turns: startup checks, snapshots, schema checks and polls. Databases due
//! soonest go first, at most `concurrency` at a time, and a database that
//! fails or hangs only delays itself: it is retried with exponential
//! backoff while the others keep their pace.
//!
//! Commits happen elsewhere (see [`CommitFeed`] for how committed
//! positions come back to the runner).

use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet, BinaryHeap, HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, RwLock};
use std::time::Duration;

use anyhow::{Result, anyhow};
use chrono::{DateTime, Utc};
use herdlake_core::config::{IngestSection, SourceSection, Tenant};
use herdlake_core::{SchemaProbe, SchemaReport};
use herdlake_lake::{DbRow, LockGuard, PollTimes, Registry, Status};
use herdlake_sources::push::{Signal, TurnReport};
use herdlake_sources::{Client, DbRef, SourceError, read_schema};
use tokio::sync::{Notify, mpsc, oneshot, watch};
use tokio::task::{JoinHandle, JoinSet};
use tokio::time::Instant;

use crate::buffer::Buffer;
use crate::decode::DbKey;
use crate::poll::{DbState, PollError, PollOutcome, SchemaCache, SnapshotReason, poll_once};
use crate::schema_change::{
    Detected, LakeRequests, SchemaAction, SnapshotBlocked, handle_schema_change_from, read_stored,
    reconcile_with,
};
use crate::snapshot::{
    SnapshotJob, SnapshotWriter, resumed_job, run_snapshot_pages, start_snapshot,
};

/// Snapshot pages read in one turn of a database, so a large snapshot
/// does not hold a slot for long.
const PAGES_PER_TURN: usize = 4;

/// How often a runner asks the lake about a finished snapshot that this
/// process has not swapped in.
const DONE_CHECK: Duration = Duration::from_secs(30);

/// How often poll times are written to the registry.
const FLUSH_INTERVAL: Duration = Duration::from_secs(10);

/// Error and warning texts stored in the registry are cut to this length.
const MAX_MESSAGE: usize = 1000;

/// The wait before a scheduling loop that panicked starts again; doubled
/// after every restart up to [`RESTART_MAX`]. A loop that ran this long
/// without a panic starts over from [`RESTART_FIRST`].
const RESTART_FIRST: Duration = Duration::from_secs(5);
const RESTART_MAX: Duration = Duration::from_secs(300);

/// Poll pacing of one source.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Pacer {
    pub min: Duration,
    pub max: Duration,
}

impl Pacer {
    /// `min_interval_ms` and `max_interval_s` of the source.
    pub fn from_source(s: &SourceSection) -> Self {
        let min = Duration::from_millis(s.min_interval_ms);
        Self {
            min,
            max: Duration::from_secs(s.max_interval_s).max(min),
        }
    }

    /// The wait before the next poll after `idle_polls` polls in a row
    /// found nothing: `min` right after a change, doubled for every idle
    /// poll, at most `max`. Also the backoff after `idle_polls` failures.
    pub fn next_delay(&self, idle_polls: u32) -> Duration {
        let factor = 1u32 << idle_polls.min(31);
        self.min.saturating_mul(factor).min(self.max)
    }

    /// The poll period `dbs` databases get from an API budget of
    /// `budget_per_s` calls per second (one call per poll), for display:
    /// at least `min`, and above `max` when the budget cannot keep up.
    pub fn effective_period(&self, dbs: usize, budget_per_s: f64) -> Duration {
        if budget_per_s.is_infinite() && budget_per_s > 0.0 {
            return self.min;
        }
        if budget_per_s.is_nan() || budget_per_s <= 0.0 {
            return Duration::MAX;
        }
        Duration::try_from_secs_f64(dbs as f64 / budget_per_s)
            .unwrap_or(Duration::MAX)
            .max(self.min)
    }
}

/// Committed positions on their way from the commit thread back to the
/// runners. The commit thread calls [`CommitFeed::publish`] after every
/// commit; a runner adopts a database's position before its next poll.
/// Positions are tagged with the buffer's reset count of the database
/// when the batch was taken, so a position from before a snapshot reset
/// it is never adopted.
#[derive(Debug, Default)]
pub struct CommitFeed {
    inner: Mutex<HashMap<DbKey, Tagged>>,
    /// The newest snapshot generation swapped in, per database, so a
    /// runner learns of the swap without asking the lake.
    swapped: Mutex<HashMap<DbKey, i64>>,
}

/// A committed position, (seq, nonce), with the reset count it belongs to.
type Tagged = (u64, (i64, String));

impl CommitFeed {
    /// `epochs` from [`crate::Batch::epochs`] of the committed batch,
    /// `committed` from its [`crate::CommitOutcome`].
    pub fn publish(&self, epochs: &HashMap<DbKey, u64>, committed: &HashMap<DbKey, (i64, String)>) {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        for (key, pos) in committed {
            let Some(&epoch) = epochs.get(key) else {
                continue;
            };
            let newer = match inner.get(key) {
                Some((e, old)) => epoch > *e || (epoch == *e && pos.0 > old.0),
                None => true,
            };
            if newer {
                inner.insert(key.clone(), (epoch, pos.clone()));
            }
        }
    }

    /// Snapshots the folder swapped in, from [`crate::FinishReport`].
    pub fn publish_swaps(&self, generations: &HashMap<DbKey, i64>) {
        let mut swapped = self.swapped.lock().unwrap_or_else(|e| e.into_inner());
        for (key, &generation) in generations {
            let newest = swapped.entry(key.clone()).or_insert(generation);
            *newest = (*newest).max(generation);
        }
    }

    /// Whether snapshot `generation` of `key`, or a newer one, was swapped
    /// in by this process.
    pub fn swapped(&self, key: &DbKey, generation: i64) -> bool {
        let swapped = self.swapped.lock().unwrap_or_else(|e| e.into_inner());
        swapped.get(key).is_some_and(|g| *g >= generation)
    }

    /// The newest committed position of `key` published at `epoch`.
    pub fn confirmed(&self, key: &DbKey, epoch: u64) -> Option<(i64, String)> {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner
            .get(key)
            .filter(|(e, _)| *e == epoch)
            .map(|(_, p)| p.clone())
    }
}

/// The schema caches of every database the runners know, for
/// [`crate::Committer::prepare`].
#[derive(Debug, Clone, Default)]
pub struct SchemaMap(Arc<RwLock<HashMap<DbKey, Arc<SchemaCache>>>>);

impl SchemaMap {
    pub fn get(&self, key: &DbKey) -> Option<Arc<SchemaCache>> {
        self.0
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .get(key)
            .cloned()
    }

    pub fn insert(&self, key: DbKey, cache: Arc<SchemaCache>) {
        self.0
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .insert(key, cache);
    }
}

/// Snapshots asked for from outside the runner (`herdlake sync` writes a
/// `requested` row to `_herdlake.snapshots`; serve hands it over here), by
/// database name. Cloned handles share the queue.
#[derive(Clone, Default)]
pub struct SnapshotInbox(Arc<InboxInner>);

#[derive(Default)]
struct InboxInner {
    queue: Mutex<HashMap<String, Requested>>,
    notify: Notify,
}

/// A requested snapshot of one database.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Requested {
    /// The `gen` of the newest `requested` row it stands for. Rows up to
    /// it are deleted once the snapshot started, and a token at or below
    /// one already served is ignored.
    pub token: i64,
    /// Source tables, `None` for the whole database.
    pub tables: Option<Vec<String>>,
}

impl Requested {
    fn merge(self, other: Requested) -> Requested {
        Requested {
            token: self.token.max(other.token),
            tables: union_tables(self.tables, other.tables),
        }
    }
}

/// Both table lists; `None` (the whole database) when either is.
fn union_tables(a: Option<Vec<String>>, b: Option<Vec<String>>) -> Option<Vec<String>> {
    match (a, b) {
        (Some(a), Some(b)) => merge_tables(Some(a), &b),
        _ => None,
    }
}

impl SnapshotInbox {
    /// Asks for a snapshot of `db` (of `tables`, or of the whole database).
    pub fn request(&self, db: &str, token: i64, tables: Option<Vec<String>>) {
        self.put(db, Requested { token, tables });
        self.0.notify.notify_one();
    }

    fn put(&self, db: &str, req: Requested) {
        let mut q = self.0.queue.lock().unwrap_or_else(|e| e.into_inner());
        let merged = match q.remove(db) {
            Some(old) => old.merge(req),
            None => req,
        };
        q.insert(db.to_owned(), merged);
    }

    fn take(&self) -> HashMap<String, Requested> {
        std::mem::take(&mut *self.0.queue.lock().unwrap_or_else(|e| e.into_inner()))
    }
}

/// What a runner shares with the rest of the ingest.
pub struct RunnerDeps {
    /// The catalog PostgreSQL, which also holds the registry and tenant
    /// mapping tables.
    pub catalog: String,
    pub workspace: String,
    pub ingest: IngestSection,
    pub writer: Arc<SnapshotWriter>,
    pub buffer: Arc<Buffer>,
    pub requests: LakeRequests,
    pub feed: Arc<CommitFeed>,
    pub schemas: SchemaMap,
    /// The writer lock, whose connection the registry shares; `None`: a
    /// connection of its own.
    pub lock: Option<Arc<Mutex<LockGuard>>>,
}

/// Where one source stands, for status display and tests.
#[derive(Debug, Clone, Default)]
pub struct SourceStats {
    pub dbs: BTreeMap<String, DbStats>,
    /// Discoveries that completed.
    pub discoveries: u64,
    /// The databases are listed since the scheduling loop last (re)started:
    /// `dbs` is the source's full set.
    pub listed: bool,
    /// The last discovery failure; cleared by a successful one.
    pub discover_error: Option<String>,
    /// The last failed registry write.
    pub registry_error: Option<String>,
    /// See [`Pacer::effective_period`].
    pub effective_period: Duration,
    /// Polling waits until the buffer drains below half.
    pub paused: bool,
    /// A push source.
    pub push: bool,
    /// A push source that reads its databases directly while no SDK is
    /// online.
    pub fallback: bool,
    /// Times the scheduling loop panicked and was started again.
    pub restarts: u64,
}

impl SourceStats {
    /// After a panic of the scheduling loop: the next run lists the
    /// databases again; until then the dead run's entries would be stale.
    pub fn forget_after_panic(&mut self) {
        self.restarts += 1;
        self.dbs.clear();
        self.listed = false;
    }
}

#[derive(Debug, Clone)]
pub struct DbStats {
    pub status: Status,
    pub polls: u64,
    pub changes: u64,
    /// Approximate bytes of the changes read ([`crate::Decoded`] sizes).
    pub change_bytes: u64,
    /// Failed turns since the runner started.
    pub errors: u64,
    pub last_error: Option<String>,
    pub last_poll_at: Option<DateTime<Utc>>,
    pub last_change_at: Option<DateTime<Utc>>,
    /// The start of the last read whose changes are all committed, while
    /// no snapshot of the database is unfinished: the lake holds the
    /// database at least as it was then. Restored from the registry.
    pub read_at: Option<DateTime<Utc>>,
    /// Periodic full schema reads (Signature-probe sources only).
    pub schema_checks: u64,
    /// Snapshots started over because one of their pages was read under
    /// another schema version.
    pub snapshot_schema_restarts: u64,
    /// Push sources: no SDK took the database's last job; it waits for
    /// the next wake.
    pub dormant: bool,
    /// Push sources: the last wake from an SDK.
    pub last_contact_at: Option<DateTime<Utc>>,
}

impl DbStats {
    fn new(status: Status) -> Self {
        Self {
            status,
            polls: 0,
            changes: 0,
            change_bytes: 0,
            errors: 0,
            last_error: None,
            last_poll_at: None,
            last_change_at: None,
            read_at: None,
            schema_checks: 0,
            snapshot_schema_restarts: 0,
            dormant: false,
            last_contact_at: None,
        }
    }
}

#[derive(Default)]
struct StatsInner {
    stats: SourceStats,
    /// Databases with poll times not yet written to the registry.
    dirty: BTreeSet<String>,
}

/// Polls the databases of one source. See the module documentation.
pub struct SourceRunner {
    ctx: Arc<Ctx>,
    /// Push sources: wakes and uninstalls from the hub.
    signals: Option<mpsc::UnboundedReceiver<Signal>>,
}

/// Reads where a running source stands, also from other threads and
/// after the runner stopped.
#[derive(Clone)]
pub struct RunnerProbe {
    stats: Arc<Mutex<StatsInner>>,
    budget: Option<Arc<herdlake_sources::ApiBudget>>,
}

impl RunnerProbe {
    pub fn stats(&self) -> SourceStats {
        self.stats
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .stats
            .clone()
    }

    /// See [`RunnerHandle::api_budget`].
    pub fn api_budget(&self) -> Option<Arc<herdlake_sources::ApiBudget>> {
        self.budget.clone()
    }

    /// The oldest [`DbStats::read_at`] of the databases being synced
    /// (pending, snapshotting, live or in error): `None` when one of them
    /// has none, or there is none.
    pub fn read_at(&self) -> Option<DateTime<Utc>> {
        let s = self.stats.lock().unwrap_or_else(|e| e.into_inner());
        let synced = s.stats.dbs.values().filter(|d| {
            matches!(
                d.status,
                Status::Pending | Status::Snapshotting | Status::Live | Status::Error
            )
        });
        synced
            .map(|d| d.read_at)
            .try_fold(None, |oldest: Option<DateTime<Utc>>, t| {
                t.map(|t| Some(oldest.map_or(t, |o| o.min(t))))
            })
            .flatten()
    }
}

/// A running [`SourceRunner`].
pub struct RunnerHandle {
    ctx: Arc<Ctx>,
    shutdown: watch::Sender<bool>,
    join: JoinHandle<()>,
}

impl RunnerHandle {
    pub fn stats(&self) -> SourceStats {
        self.ctx.stats().stats.clone()
    }

    /// A reader of [`RunnerHandle::stats`] and
    /// [`RunnerHandle::api_budget`] that does not hold the runner.
    pub fn probe(&self) -> RunnerProbe {
        RunnerProbe {
            stats: self.ctx.stats.clone(),
            budget: self.api_budget(),
        }
    }

    /// Where to hand this source requested snapshots.
    pub fn inbox(&self) -> SnapshotInbox {
        self.ctx.inbox.clone()
    }

    /// The API budget the source's client takes its calls from (D1;
    /// `None` for sources without one). D1 sources of one account share a
    /// budget. Its count of used calls stays readable after a stop.
    pub fn api_budget(&self) -> Option<Arc<herdlake_sources::ApiBudget>> {
        match &self.ctx.client {
            Client::D1(c) => Some(c.budget().clone()),
            _ => None,
        }
    }

    /// Stops scheduling, lets the turns in flight finish and writes the
    /// poll times to the registry.
    pub async fn stop(self) {
        let _ = self.shutdown.send(true);
        let _ = self.join.await;
    }
}

struct Ctx {
    source: Arc<str>,
    section: SourceSection,
    client: Client,
    writer: Arc<SnapshotWriter>,
    buffer: Arc<Buffer>,
    requests: LakeRequests,
    feed: Arc<CommitFeed>,
    schemas: SchemaMap,
    registry: Arc<RegistryCell>,
    stats: Arc<Mutex<StatsInner>>,
    pacer: Pacer,
    poll_limit: u32,
    page_rows: u32,
    /// The periodic full schema read, for sources whose poll probe is the
    /// approximate signature (D1). `None`: the probe is exact.
    schema_check: Option<Duration>,
    paused: AtomicBool,
    /// The last successful listing, name to locator; `None` before the
    /// first. A database listed under another locator (D1: deleted and
    /// created again under the same name, a new uuid) counts as not listed.
    listing: Mutex<Option<BTreeMap<String, String>>>,
    inbox: SnapshotInbox,
    /// A push source: databases come from SDK contacts and the registry.
    push: bool,
    /// A push source without a fallback poll: nothing reads its databases
    /// but their SDKs, so they get no periodic poll and no startup check
    /// of their own; they wait for a wake.
    wake_only: bool,
    /// Short waits: a snapshot swap, pending lake requests, a full buffer.
    short: Duration,
    /// `read_at` of the registry, until the database's [`DbStats`] takes
    /// it; `None` before the first discovery read it.
    restored: Mutex<Option<HashMap<String, DateTime<Utc>>>>,
}

/// The registry connection. The blocking PostgreSQL client cannot be
/// closed on a runtime thread, so dropping it there hands it to a thread
/// of its own.
struct RegistryCell(Mutex<Option<Registry>>);

impl Drop for RegistryCell {
    fn drop(&mut self) {
        let reg = self.0.get_mut().unwrap_or_else(|e| e.into_inner()).take();
        if let Some(reg) = reg
            && tokio::runtime::Handle::try_current().is_ok()
        {
            let _ = std::thread::spawn(move || drop(reg)).join();
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Phase {
    /// Known, capture not installed: only checked for deletion.
    NotInstalled,
    /// Startup checks pending (position, unfinished snapshot, reconcile).
    Init,
    Ready,
    Deleted,
}

enum Snap {
    /// Retried until it starts; polling waits meanwhile.
    Start {
        reason: SnapshotReason,
        /// `None`: the whole database.
        tables: Option<Vec<String>>,
    },
    Running(SnapshotJob),
    /// Every page read; waits for the swap. The lake was last asked about
    /// it at the instant.
    Done(SnapshotJob, Instant),
}

struct Db {
    name: String,
    state: DbState,
    phase: Phase,
    snap: Option<Snap>,
    idle_polls: u32,
    failures: u32,
    next_poll: Instant,
    next_snap: Instant,
    next_check: Instant,
    /// Confirm with the source whether the database still exists.
    check_gone: bool,
    /// A new database behind a known name (revived after deletion, or
    /// listed under a new locator): Init ignores the lake's position and
    /// any unfinished snapshot and takes a whole-database snapshot.
    fresh_source: bool,
    /// The status last written to the registry.
    status: Status,
    due: Instant,
    /// The token of a requested snapshot merged into `snap` that has not
    /// started yet.
    request_token: Option<i64>,
    /// The newest requested snapshot started.
    served_token: i64,
    /// Push sources: no SDK took the last job; waits for a wake.
    dormant: bool,
    /// The last turn failed (or found no SDK to finish it).
    turn_failed: bool,
    /// When the last turn started.
    turn_started: Instant,
    /// Reads not known to be committed yet: the read position after each,
    /// and when it started.
    reads: VecDeque<(i64, DateTime<Utc>)>,
}

/// Why a turn failed. Messages never hold credentials or row values.
struct Failure {
    message: String,
    retry_after: Duration,
    /// [`SourceError::Unreachable`]: the database goes dormant, no failure.
    unreachable: bool,
}

impl From<anyhow::Error> for Failure {
    fn from(e: anyhow::Error) -> Self {
        let retry_after = e
            .chain()
            .find_map(|c| match c.downcast_ref::<SourceError>() {
                Some(SourceError::RateLimited { retry_after }) => Some(*retry_after),
                _ => None,
            })
            .unwrap_or_default();
        let unreachable = e.chain().any(|c| {
            matches!(
                c.downcast_ref::<SourceError>(),
                Some(SourceError::Unreachable)
            )
        });
        Self {
            message: format!("{e:#}"),
            retry_after,
            unreachable,
        }
    }
}

impl From<SourceError> for Failure {
    fn from(e: SourceError) -> Self {
        anyhow::Error::from(e).into()
    }
}

impl From<PollError> for Failure {
    fn from(e: PollError) -> Self {
        match e {
            PollError::Source(s) => s.into(),
            other => anyhow::Error::from(other).into(),
        }
    }
}

/// Longest delay a wake applies to a failing database: well within the
/// 10 s a waking request is held, so the request is still served.
pub const WAKE_DELAY_CAP: Duration = Duration::from_secs(4);

/// The earliest retry a wake may bring for a database that failed
/// `failures` times in a row: none for a healthy one, then 1 s doubled per
/// failure, at most 30 s.
pub fn wake_delay(failures: u32) -> Duration {
    match failures {
        0 => Duration::ZERO,
        n => Duration::from_secs(1u64 << (n - 1).min(5)).min(Duration::from_secs(30)),
    }
}

fn far_future() -> Instant {
    Instant::now() + Duration::from_secs(86_400 * 365)
}

fn clip(mut s: String) -> String {
    if s.len() > MAX_MESSAGE {
        let mut at = MAX_MESSAGE;
        while !s.is_char_boundary(at) {
            at -= 1;
        }
        s.truncate(at);
    }
    s
}

impl Ctx {
    fn stats(&self) -> MutexGuard<'_, StatsInner> {
        self.stats.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn db_stats(&self, name: &str, f: impl FnOnce(&mut DbStats)) {
        let mut s = self.stats();
        if let Some(d) = s.stats.dbs.get_mut(name) {
            f(d);
        }
    }

    /// Runs `f` on the registry on a blocking thread.
    async fn registry<T: Send + 'static>(
        &self,
        f: impl FnOnce(&mut Registry) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let reg = self.registry.clone();
        tokio::task::spawn_blocking(move || {
            let mut r = reg.0.lock().unwrap_or_else(|e| e.into_inner());
            match r.as_mut() {
                Some(r) => f(r),
                None => Err(anyhow!("the registry connection is closed")),
            }
        })
        .await
        .map_err(|e| anyhow!("registry worker failed: {e}"))?
    }

    /// A registry write whose failure must not stop the turn: it is kept
    /// in the stats.
    async fn registry_write(&self, f: impl FnOnce(&mut Registry) -> Result<()> + Send + 'static) {
        if let Err(e) = self.registry(f).await {
            self.stats().stats.registry_error = Some(clip(format!("{e:#}")));
        }
    }

    /// Writes the status to the registry, then to the stats.
    async fn set_status(&self, db: &mut Db, status: Status) {
        if db.status != status {
            let (source, name) = (self.source.to_string(), db.name.clone());
            self.registry_write(move |r| r.set_status(&source, &name, status))
                .await;
            db.status = status;
        }
        self.db_stats(&db.name, |d| d.status = status);
    }

    fn budget_per_s(&self) -> f64 {
        match &self.client {
            Client::D1(c) => c.budget().per_second(),
            _ => f64::INFINITY,
        }
    }

    fn new_db(&self, dbref: DbRef, tenant: &str, status: Status, phase: Phase) -> Box<Db> {
        self.make_db(dbref, tenant, status, phase, false)
    }

    /// `fresh_source`: a new database behind a known name; its schema
    /// cache starts empty (schema versions of the old one mean nothing).
    fn make_db(
        &self,
        dbref: DbRef,
        tenant: &str,
        status: Status,
        phase: Phase,
        fresh_source: bool,
    ) -> Box<Db> {
        let key: DbKey = (self.source.clone(), Arc::from(dbref.name.as_str()));
        // A database known before (a panicked turn, a deleted database
        // that came back) keeps its cache: the buffer may still hold its
        // changes, and the committer prepares them with it. Init's
        // reconcile refreshes it before the next poll.
        let known = self.schemas.get(&key).filter(|_| !fresh_source);
        let schema = known.unwrap_or_else(|| {
            let fresh = Arc::new(SchemaCache::new());
            self.schemas.insert(key.clone(), fresh.clone());
            fresh
        });
        let now = Instant::now();
        let name = dbref.name.clone();
        // Waits for its SDK's wake, also after a restart: nobody else can
        // reach it, so a startup check would only hold a slot.
        let dormant = self.wake_only && phase != Phase::NotInstalled;
        {
            let mut s = self.stats();
            let d = s
                .stats
                .dbs
                .entry(name.clone())
                .or_insert_with(|| DbStats::new(status));
            d.status = status;
            d.dormant = dormant;
            if d.read_at.is_none() {
                d.read_at = self
                    .restored
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .as_mut()
                    .and_then(|r| r.remove(&name));
            }
        }
        Box::new(Db {
            name,
            state: DbState {
                key,
                tenant: Arc::from(tenant),
                db: dbref,
                read: 0,
                confirmed: None,
                pruned: 0,
                schema,
                more: false,
                pushed_bytes: 0,
            },
            phase,
            snap: None,
            idle_polls: 0,
            failures: 0,
            next_poll: now,
            next_snap: now,
            next_check: now,
            check_gone: false,
            fresh_source,
            status,
            due: now,
            request_token: None,
            served_token: 0,
            dormant,
            turn_failed: false,
            turn_started: Instant::now(),
            reads: VecDeque::new(),
        })
    }

    /// When the database needs its next turn.
    fn due(&self, db: &Db) -> Instant {
        let now = Instant::now();
        match db.phase {
            Phase::Deleted => return far_future(),
            _ if db.check_gone => return now,
            // With a fallback the slow poll goes on (a pause or a listing
            // that missed the database ends on its own); without, a wake.
            _ if db.dormant && self.client.has_push_fallback() => return db.next_poll,
            _ if db.dormant => return far_future(),
            Phase::NotInstalled => return far_future(),
            Phase::Init => return db.next_poll,
            Phase::Ready => {}
        }
        let mut due = far_future();
        if self.schema_check.is_some() {
            due = db.next_check;
        }
        if db.snap.is_some() {
            due = due.min(db.next_snap);
        }
        if !matches!(db.snap, Some(Snap::Start { .. })) {
            let poll = if self.paused.load(Ordering::Relaxed) {
                db.next_poll.max(now + self.short)
            } else {
                db.next_poll
            };
            due = due.min(poll);
        }
        due
    }
}

/// What a discovery found that the runner did not know.
struct Found {
    add: Vec<NewDb>,
    /// Known databases discovery no longer lists.
    missing: Vec<String>,
    /// Databases not installed before that are now (installed from
    /// outside, or `auto_install` turned on).
    activate: Vec<String>,
}

struct NewDb {
    db: DbRef,
    tenant: String,
    status: Status,
    phase: Phase,
    check_gone: bool,
    fresh_source: bool,
}

enum Slot {
    Idle(Box<Db>),
    /// In a turn; what to apply when it returns.
    Busy(Pending),
}

#[derive(Default)]
struct Pending {
    check_gone: bool,
    activate: bool,
    /// An SDK woke the database (after any uninstall below).
    woken: bool,
    /// Uninstalls asked for, answered once applied.
    uninstall: Vec<oneshot::Sender<Result<(), String>>>,
}

impl SourceRunner {
    /// Builds the source's client and connects to the registry. Blocks:
    /// call it outside async code (or in `spawn_blocking`).
    pub fn new(source: &SourceSection, deps: RunnerDeps) -> Result<Self> {
        let client = Client::from_config(source)?;
        Self::with_client(source, client, deps)
    }

    /// [`SourceRunner::new`] with a client built elsewhere (for example a
    /// D1 client pointed at a proxy).
    pub fn with_client(source: &SourceSection, client: Client, deps: RunnerDeps) -> Result<Self> {
        let registry = match &deps.lock {
            Some(guard) => Registry::on_lock(guard.clone(), &deps.workspace)?,
            None => Registry::connect(&deps.catalog, &deps.workspace)?,
        };
        let push = matches!(client, Client::Push(_));
        let mut pacer = Pacer::from_source(source);
        let short = pacer.min.max(Duration::from_millis(50));
        if push {
            // Wakes bring polls forward; the pace is only the fallback's
            // safety net (without a fallback there is no periodic poll).
            pacer.min = pacer.max;
        }
        let wake_only = push && !client.has_push_fallback();
        if let Client::Push(p) = &client {
            // The hub answers `idle` only once what a session read is
            // committed: the positions the commit thread publishes.
            let (feed, buffer) = (deps.feed.clone(), deps.buffer.clone());
            let source: Arc<str> = Arc::from(source.name.as_str());
            p.hub().track_commits(move |db| {
                let key: DbKey = (source.clone(), Arc::from(db));
                feed.confirmed(&key, buffer.epoch(&key)).map(|p| p.0)
            });
        }
        let client_probe = client.schema_probe();
        let mut stats = StatsInner::default();
        stats.stats.push = push;
        stats.stats.fallback = client.has_push_fallback();
        let ctx = Ctx {
            source: Arc::from(source.name.as_str()),
            section: source.clone(),
            client,
            writer: deps.writer,
            buffer: deps.buffer,
            requests: deps.requests,
            feed: deps.feed,
            schemas: deps.schemas,
            registry: Arc::new(RegistryCell(Mutex::new(Some(registry)))),
            stats: Arc::new(Mutex::new(stats)),
            pacer,
            poll_limit: u32::try_from(deps.ingest.per_db_batch_max)
                .unwrap_or(u32::MAX)
                .max(1),
            page_rows: u32::try_from(deps.ingest.snapshot_page_rows)
                .unwrap_or(u32::MAX)
                .max(1),
            schema_check: (client_probe == SchemaProbe::Signature)
                .then(|| Duration::from_secs(source.schema_check_interval_s.max(1))),
            paused: AtomicBool::new(false),
            listing: Mutex::new(None),
            inbox: SnapshotInbox::default(),
            push,
            wake_only,
            short,
            restored: Mutex::new(None),
        };
        Ok(Self {
            ctx: Arc::new(ctx),
            signals: None,
        })
    }

    /// The runner of a push source: `client` from [`Client::push`],
    /// `signals` from the same hub.
    pub fn push(
        source: &SourceSection,
        client: Client,
        signals: mpsc::UnboundedReceiver<Signal>,
        deps: RunnerDeps,
    ) -> Result<Self> {
        let mut runner = Self::with_client(source, client, deps)?;
        runner.signals = Some(signals);
        Ok(runner)
    }

    /// Runs the source on `rt` until [`RunnerHandle::stop`]. A scheduling
    /// loop that panics is logged and started again after
    /// [`RESTART_FIRST`], doubling up to [`RESTART_MAX`]; the restarts are
    /// counted in [`SourceStats::restarts`].
    pub fn spawn(self, rt: &tokio::runtime::Handle) -> RunnerHandle {
        let (tx, rx) = watch::channel(false);
        let ctx = self.ctx.clone();
        let join = rt.spawn(self.run(rx));
        RunnerHandle {
            ctx,
            shutdown: tx,
            join,
        }
    }

    /// The scheduling loop, started again when it panics (see
    /// [`SourceRunner::spawn`]); ends when `shutdown` turns true or its
    /// sender is dropped. Turns in flight are finished first.
    pub async fn run(self, mut shutdown: watch::Receiver<bool>) {
        let ctx = self.ctx;
        // Lent to each run of the loop; a panic gives it back as the
        // guard unwinds.
        let signals = Arc::new(tokio::sync::Mutex::new(self.signals));
        let mut delay = RESTART_FIRST;
        loop {
            let started = Instant::now();
            let run = tokio::spawn(run_loop(ctx.clone(), signals.clone(), shutdown.clone()));
            match run.await {
                Ok(()) => return,
                Err(e) if !e.is_panic() => return,
                Err(_) => {}
            }
            if *shutdown.borrow() {
                return;
            }
            if started.elapsed() >= RESTART_MAX {
                delay = RESTART_FIRST;
            }
            ctx.stats().stats.forget_after_panic();
            tracing::error!(
                source = %ctx.source,
                restart_in_s = delay.as_secs(),
                "the scheduling loop of the source panicked; starting it again"
            );
            tokio::select! {
                _ = tokio::time::sleep(delay) => {}
                _ = shutdown.wait_for(|stop| *stop) => return,
            }
            delay = (delay * 2).min(RESTART_MAX);
        }
    }
}

/// Aborts a task when dropped.
struct AbortOnDrop(Option<tokio::task::AbortHandle>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        if let Some(h) = &self.0 {
            h.abort();
        }
    }
}

/// One run of the scheduling loop of a source: discovers its databases
/// from scratch and works on them until `shutdown`.
async fn run_loop(
    ctx: Arc<Ctx>,
    signals: Arc<tokio::sync::Mutex<Option<mpsc::UnboundedReceiver<Signal>>>>,
    mut shutdown: watch::Receiver<bool>,
) {
    herdlake_core::failpoint_panic_once("source_loop_panic");
    let mut signals_guard = signals.lock().await;
    let signals = &mut *signals_guard;
    // Wakes (true) and uninstalls (false) of databases the runner does
    // not know yet, with when they came: applied once discovery adds
    // them.
    let mut early: HashMap<String, (Instant, bool)> = HashMap::new();
    let mut discovery_started = Instant::now();
    let mut slots: HashMap<String, Slot> = HashMap::new();
    let mut heap: BinaryHeap<Reverse<(Instant, u64, String)>> = BinaryHeap::new();
    let mut order = 0u64;
    let mut tasks: JoinSet<Box<Db>> = JoinSet::new();
    let mut running: HashMap<tokio::task::Id, (String, DbRef, Arc<str>)> = HashMap::new();
    let mut discovery: Option<JoinHandle<Result<Found>>> = None;
    // Aborts the discovery in flight when this run ends, also by a panic.
    let mut discovery_guard = AbortOnDrop(None);
    let mut next_discover = Instant::now();
    let mut next_flush = Instant::now() + FLUSH_INTERVAL;
    let discover_every = Duration::from_secs(ctx.section.discover_interval_s.max(1));
    let concurrency = ctx.section.concurrency.max(1);

    let mut schedule =
        |db: Box<Db>, slots: &mut HashMap<String, Slot>, heap: &mut BinaryHeap<_>| {
            let mut db = db;
            db.due = ctx.due(&db);
            if !matches!(db.phase, Phase::Deleted | Phase::NotInstalled) || db.check_gone {
                order += 1;
                heap.push(Reverse((db.due, order, db.name.clone())));
            }
            slots.insert(db.name.clone(), Slot::Idle(db));
        };

    loop {
        if *shutdown.borrow() {
            break;
        }
        for (name, req) in ctx.inbox.take() {
            match slots.remove(&name) {
                Some(Slot::Idle(mut db)) if db.phase == Phase::Ready => {
                    apply_request(&mut db, req);
                    schedule(db, &mut slots, &mut heap);
                }
                // Not installed or deleted: nothing to snapshot. The
                // row goes, or it would hold back the stage purge.
                Some(Slot::Idle(db))
                    if matches!(db.phase, Phase::NotInstalled | Phase::Deleted) =>
                {
                    let (c, key) = (ctx.clone(), db.state.key.clone());
                    tokio::spawn(async move { settle_request(&c, &key, req.token).await });
                    slots.insert(name, Slot::Idle(db));
                }
                // Busy, starting up or not discovered yet: later.
                other => {
                    if let Some(slot) = other {
                        slots.insert(name.clone(), slot);
                    }
                    ctx.inbox.put(&name, req);
                }
            }
        }
        let now = Instant::now();
        if discovery.is_none() && now >= next_discover {
            let busy: HashMap<&str, &str> = running
                .values()
                .map(|(n, d, _)| (n.as_str(), d.locator.as_str()))
                .collect();
            let known: HashMap<String, (Phase, String)> = slots
                .iter()
                .map(|(n, s)| {
                    let known = match s {
                        Slot::Idle(db) => (db.phase, db.state.db.locator.clone()),
                        Slot::Busy(_) => (
                            Phase::Ready,
                            busy.get(n.as_str())
                                .map_or_else(String::new, |l| (*l).to_owned()),
                        ),
                    };
                    (n.clone(), known)
                })
                .collect();
            discovery_started = now;
            let task = tokio::spawn(discover(ctx.clone(), known));
            discovery_guard.0 = Some(task.abort_handle());
            discovery = Some(task);
        }
        if ctx.paused.load(Ordering::Relaxed) && ctx.buffer.bytes() <= ctx.buffer.max_bytes() / 2 {
            ctx.paused.store(false, Ordering::Relaxed);
            ctx.stats().stats.paused = false;
        }
        while tasks.len() < concurrency {
            let Some(Reverse((due, _, _))) = heap.peek() else {
                break;
            };
            if *due > now {
                break;
            }
            let Some(Reverse((due, _, name))) = heap.pop() else {
                break;
            };
            let valid = matches!(slots.get(&name), Some(Slot::Idle(db)) if db.due == due);
            if !valid {
                continue;
            }
            let Some(Slot::Idle(mut db)) =
                slots.insert(name.clone(), Slot::Busy(Pending::default()))
            else {
                continue;
            };
            db.turn_started = Instant::now();
            let info = (name, db.state.db.clone(), db.state.tenant.clone());
            let handle = tasks.spawn(turn(ctx.clone(), db));
            running.insert(handle.id(), info);
        }
        if now >= next_flush {
            next_flush = now + FLUSH_INTERVAL;
            // Databases that wait long for their next poll (push sources
            // wait for a wake) still settle their last reads.
            for slot in slots.values_mut() {
                if let Slot::Idle(db) = slot
                    && db.phase == Phase::Ready
                    && !db.reads.is_empty()
                {
                    catch_up(&ctx, db);
                }
            }
            tokio::spawn(flush(ctx.clone()));
        }

        let mut wake = next_flush;
        if discovery.is_none() {
            wake = wake.min(next_discover);
        }
        if tasks.len() < concurrency
            && let Some(Reverse((due, _, _))) = heap.peek()
        {
            wake = wake.min(*due);
        }
        if ctx.paused.load(Ordering::Relaxed) {
            wake = wake.min(now + Duration::from_millis(50));
        }

        tokio::select! {
            changed = shutdown.changed() => {
                if changed.is_err() {
                    break;
                }
            }
            Some(joined) = tasks.join_next_with_id(), if !tasks.is_empty() => {
                let (db, id) = match joined {
                    Ok((id, db)) => (db, id),
                    Err(e) => {
                        // The turn panicked: start the database over.
                        let id = e.id();
                        let Some((name, dbref, tenant)) = running.remove(&id) else {
                            continue;
                        };
                        // Keeps the schema cache and the counters.
                        let mut db = ctx.new_db(dbref, &tenant, Status::Error, Phase::Init);
                        let pending = match slots.remove(&name) {
                            Some(Slot::Busy(p)) => p,
                            _ => Pending::default(),
                        };
                        db.failures = 1;
                        db.next_poll = Instant::now() + ctx.pacer.next_delay(1);
                        let message = "internal error while working on the database".to_owned();
                        let (source, n) = (ctx.source.to_string(), name.clone());
                        let m = message.clone();
                        ctx.registry_write(move |r| {
                            r.record_error(&source, &n, &m)?;
                            r.set_status(&source, &n, Status::Error)
                        })
                        .await;
                        ctx.db_stats(&name, |d| {
                            d.errors += 1;
                            d.last_error = Some(message);
                        });
                        settle(&ctx, &mut db, pending).await;
                        // Its start is lost: every waiting request
                        // counts as part of it.
                        db.turn_failed = true;
                        report(&ctx, &db);
                        schedule(db, &mut slots, &mut heap);
                        continue;
                    }
                };
                running.remove(&id);
                let mut db = db;
                if let Some(Slot::Busy(pending)) = slots.remove(&db.name) {
                    settle(&ctx, &mut db, pending).await;
                }
                report(&ctx, &db);
                schedule(db, &mut slots, &mut heap);
            }
            found = async { discovery.as_mut().expect("guarded").await }, if discovery.is_some() => {
                discovery = None;
                next_discover = Instant::now() + discover_every;
                let found = found.map_err(|e| anyhow!("discovery task failed: {e}")).and_then(|r| r);
                match found {
                    Ok(found) => {
                        for new in found.add {
                            if matches!(slots.get(&new.db.name), Some(Slot::Busy(_))) {
                                continue;
                            }
                            let mut db = ctx.make_db(
                                new.db,
                                &new.tenant,
                                new.status,
                                new.phase,
                                new.fresh_source,
                            );
                            db.check_gone = new.check_gone;
                            match early.remove(&db.name) {
                                Some((_, true)) => wake_up(&ctx, &mut db),
                                Some((_, false)) => {
                                    let _ = uninstall(&ctx, &mut db).await;
                                }
                                None => {}
                            }
                            schedule(db, &mut slots, &mut heap);
                        }
                        // What came while this discovery ran may not be
                        // in it: look again at once.
                        early.retain(|_, (at, _)| *at > discovery_started);
                        if !early.is_empty() {
                            next_discover = Instant::now();
                        }
                        for name in found.activate {
                            if let Some(Slot::Busy(p)) = slots.get_mut(&name) {
                                p.activate = true;
                            } else if let Some(Slot::Idle(mut db)) = slots.remove(&name) {
                                if db.phase == Phase::NotInstalled {
                                    db.phase = Phase::Init;
                                    db.next_poll = Instant::now();
                                }
                                schedule(db, &mut slots, &mut heap);
                            }
                        }
                        for name in found.missing {
                            if let Some(Slot::Busy(p)) = slots.get_mut(&name) {
                                p.check_gone = true;
                            } else if let Some(Slot::Idle(mut db)) = slots.remove(&name) {
                                if db.phase != Phase::Deleted {
                                    db.check_gone = true;
                                }
                                schedule(db, &mut slots, &mut heap);
                            }
                        }
                        let active = slots
                            .values()
                            .filter(|s| match s {
                                Slot::Idle(db) => matches!(db.phase, Phase::Init | Phase::Ready),
                                Slot::Busy(_) => true,
                            })
                            .count();
                        let period = ctx.pacer.effective_period(active, ctx.budget_per_s());
                        let mut s = ctx.stats();
                        s.stats.discoveries += 1;
                        s.stats.listed = true;
                        s.stats.discover_error = None;
                        s.stats.effective_period = period;
                    }
                    Err(e) => {
                        ctx.stats().stats.discover_error = Some(clip(format!("{e:#}")));
                    }
                }
            }
            signal = async { signals.as_mut().expect("guarded").recv().await }, if signals.is_some() => {
                match signal {
                    // The hub is gone: polling goes on without wakes.
                    None => *signals = None,
                    Some(Signal::Wake(contact)) => match slots.get_mut(&contact.db) {
                        Some(Slot::Busy(p)) => {
                            p.woken = true;
                            ctx.db_stats(&contact.db, |d| d.last_contact_at = Some(Utc::now()));
                        }
                        Some(Slot::Idle(_)) => {
                            if let Some(Slot::Idle(mut db)) = slots.remove(&contact.db) {
                                wake_up(&ctx, &mut db);
                                schedule(db, &mut slots, &mut heap);
                            }
                        }
                        None => {
                            early.insert(contact.db, (Instant::now(), true));
                            if discovery.is_none() {
                                next_discover = Instant::now();
                            }
                        }
                    },
                    Some(Signal::Uninstall { db: name, done }) => match slots.get_mut(&name) {
                        Some(Slot::Busy(p)) => {
                            p.woken = false;
                            p.uninstall.push(done);
                        }
                        Some(Slot::Idle(_)) => {
                            if let Some(Slot::Idle(mut db)) = slots.remove(&name) {
                                let _ = done.send(uninstall(&ctx, &mut db).await);
                                schedule(db, &mut slots, &mut heap);
                            }
                        }
                        None => {
                            early.insert(name.clone(), (Instant::now(), false));
                            let _ = done.send(uninstall_row(&ctx, &name).await);
                        }
                    },
                }
            }
            _ = ctx.inbox.0.notify.notified() => {}
            _ = tokio::time::sleep_until(wake) => {}
        }
    }

    while tasks.join_next().await.is_some() {}
    if let Some(d) = discovery {
        d.abort();
    }
    flush(ctx).await;
}

/// Applies what arrived while the database was in a turn.
async fn settle(ctx: &Ctx, db: &mut Db, pending: Pending) {
    db.check_gone |= pending.check_gone;
    if pending.activate && db.phase == Phase::NotInstalled {
        db.phase = Phase::Init;
        db.next_poll = Instant::now();
    }
    // An uninstall whose request gave up was answered as failed: the SDK
    // keeps its triggers, so the server must keep syncing.
    let mut asked = pending.uninstall;
    asked.retain(|done| !done.is_closed());
    if !asked.is_empty() {
        let result = uninstall(ctx, db).await;
        for done in asked {
            let _ = done.send(result.clone());
        }
    }
    if pending.woken {
        wake_up(ctx, db);
    }
}

/// Tells the hub of a push source how the database's turn ended, so a
/// request waiting for `idle` knows whether what its session read is
/// committed, and a request waiting for a job learns of a failure.
fn report(ctx: &Ctx, db: &Db) {
    let Client::Push(p) = &ctx.client else {
        return;
    };
    let more = !db.dormant
        && match db.phase {
            Phase::Init => true,
            Phase::Ready => db.snap.is_some() || db.next_poll <= Instant::now() + ctx.short,
            Phase::NotInstalled | Phase::Deleted => false,
        };
    p.hub().turn_ended(
        &db.name,
        TurnReport {
            read: db.state.read,
            confirmed: db.state.confirmed.as_ref().map(|c| c.0),
            more,
            failed: db.turn_failed,
            started: db.turn_started,
        },
    );
}

/// An SDK wrote to the database: bring its work forward, after at most
/// [`WAKE_DELAY_CAP`]. A failing database keeps its failure count, so a
/// stream of wakes retries it at most once per [`wake_delay`] of that
/// count (capped), and the backoff between wakes stays. A database not
/// installed is installed again.
fn wake_up(ctx: &Ctx, db: &mut Db) {
    let at = Instant::now() + wake_delay(db.failures).min(WAKE_DELAY_CAP);
    db.dormant = false;
    if db.phase == Phase::NotInstalled {
        db.phase = Phase::Init;
        db.next_poll = at;
    }
    db.next_poll = db.next_poll.min(at);
    if db.snap.is_some() {
        db.next_snap = db.next_snap.min(at);
    }
    ctx.db_stats(&db.name, |d| {
        d.dormant = false;
        d.last_contact_at = Some(Utc::now());
    });
}

/// Stops syncing the database until a later wake: registry first, then
/// the runner's state.
async fn uninstall(ctx: &Ctx, db: &mut Db) -> Result<(), String> {
    uninstall_row(ctx, &db.name).await?;
    db.status = Status::NotInstalled;
    db.phase = Phase::NotInstalled;
    db.snap = None;
    db.dormant = false;
    ctx.db_stats(&db.name, |d| {
        d.status = Status::NotInstalled;
        d.dormant = false;
    });
    Ok(())
}

/// Marks the database not installed in the registry; nothing when it has
/// no row.
async fn uninstall_row(ctx: &Ctx, name: &str) -> Result<(), String> {
    let (source, name) = (ctx.source.to_string(), name.to_owned());
    ctx.registry(move |r| {
        r.set_installed(&source, &name, false)?;
        r.set_status(&source, &name, Status::NotInstalled)
    })
    .await
    .map_err(|e| clip(format!("{e:#}")))
}

/// Writes the poll times gathered since the last flush.
async fn flush(ctx: Arc<Ctx>) {
    let polls: Vec<PollTimes> = {
        let mut s = ctx.stats();
        let dirty = std::mem::take(&mut s.dirty);
        dirty
            .into_iter()
            .filter_map(|name| {
                s.stats.dbs.get(&name).map(|d| PollTimes {
                    db: name.clone(),
                    last_poll_at: d.last_poll_at,
                    last_change_at: d.last_change_at,
                    read_at: d.read_at,
                })
            })
            .collect()
    };
    let source = ctx.source.to_string();
    ctx.registry_write(move |r| r.record_polls(&source, &polls))
        .await;
}

/// Lists the source's databases and registers new ones. `known` holds
/// what the runner works on now.
async fn discover(ctx: Arc<Ctx>, known: HashMap<String, (Phase, String)>) -> Result<Found> {
    let listed = ctx
        .client
        .discover()
        .await
        .map_err(|e| anyhow!("listing the databases: {e}"))?;
    *ctx.listing.lock().unwrap_or_else(|e| e.into_inner()) = Some(
        listed
            .iter()
            .map(|d| (d.name.clone(), d.locator.clone()))
            .collect(),
    );
    let first = ctx
        .restored
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .is_none();
    if first {
        let source = ctx.source.to_string();
        let times = ctx.registry(move |r| r.read_times(&source)).await?;
        *ctx.restored.lock().unwrap_or_else(|e| e.into_inner()) = Some(times);
    }
    let source = ctx.source.to_string();
    let rows: HashMap<String, DbRow> = ctx
        .registry(move |r| r.dbs(&source))
        .await?
        .into_iter()
        .map(|r| (r.db.clone(), r))
        .collect();
    // A database `herdlake purge` is erasing is left alone, listed or not,
    // until the purge removes its row.
    let purging: BTreeSet<String> = rows
        .values()
        .filter(|r| r.status == Status::Purging)
        .map(|r| r.db.clone())
        .collect();
    let rows: HashMap<String, DbRow> = rows
        .into_iter()
        .filter(|(db, _)| !purging.contains(db))
        .collect();
    // Push sources sync what SDKs connect for, whatever auto_install says.
    let auto = ctx.section.auto_install && !ctx.push;
    let install_new = auto || ctx.push;
    // A push database stays synced until its SDK uninstalls it, also when
    // its first install never finished.
    let active =
        |row: &DbRow| row.installed || auto || (ctx.push && row.status != Status::NotInstalled);
    let listed_names: BTreeSet<&str> = listed.iter().map(|d| d.name.as_str()).collect();
    let mut found = Found {
        add: Vec::new(),
        missing: Vec::new(),
        activate: Vec::new(),
    };
    let mut fresh = Vec::new();
    let mut revived = Vec::new();
    let mut warnings = Vec::new();
    for d in listed.iter().filter(|d| !purging.contains(&d.name)) {
        // The first tenant an SDK gave stays; a different one is warned
        // about (an identifier the SDK sent, not customer data).
        if let (Some(t), Some(row)) = (ctx.client.push_contact_tenant(&d.name), rows.get(&d.name))
            && t != row.tenant
        {
            let warning = format!("the SDK sent tenant {t:?}, the registered tenant is kept");
            if row.warning.as_deref() != Some(warning.as_str()) {
                warnings.push((d.name.clone(), warning));
            }
        }
        match (known.get(&d.name).map(|(p, _)| *p), rows.get(&d.name)) {
            (Some(Phase::Init | Phase::Ready), _) => {}
            (Some(Phase::NotInstalled), row) => {
                let installed = row.is_some_and(|r| r.installed && r.status != Status::Deleted);
                if auto || installed {
                    found.activate.push(d.name.clone());
                }
            }
            (None | Some(Phase::Deleted), None) => fresh.push(d.clone()),
            // Registered before: by an earlier run, or deleted and now
            // listed again. It keeps its tenant and installed flag.
            (None | Some(Phase::Deleted), Some(row)) => {
                let active = active(row);
                let deleted = row.status == Status::Deleted;
                // Another locator is another database: D1 gives a database
                // created again under the same name a new uuid.
                let moved = row.locator != d.locator;
                let status = match (active, deleted || moved) {
                    (false, _) => Status::NotInstalled,
                    (true, true) => Status::Pending,
                    (true, false) => row.status,
                };
                if deleted || moved {
                    revived.push(DbRow {
                        status,
                        locator: d.locator.clone(),
                        deleted_at: None,
                        ..row.clone()
                    });
                }
                found.add.push(NewDb {
                    db: d.clone(),
                    tenant: row.tenant.clone(),
                    status,
                    phase: if active {
                        Phase::Init
                    } else {
                        Phase::NotInstalled
                    },
                    check_gone: false,
                    fresh_source: deleted || moved,
                });
            }
        }
    }
    if !revived.is_empty() {
        ctx.registry(move |r| revived.iter().try_for_each(|row| r.upsert_db(row)))
            .await?;
    }
    if !warnings.is_empty() {
        // Read again in the same call: turns may have written the rows.
        let source = ctx.source.to_string();
        ctx.registry(move |r| {
            let mut rows = r.dbs(&source)?;
            for (db, warning) in warnings {
                if let Some(row) = rows.iter_mut().find(|row| row.db == db) {
                    row.warning = Some(warning);
                    r.upsert_db(row)?;
                }
            }
            Ok(())
        })
        .await?;
    }
    // Registered databases discovery does not list: confirm they are gone.
    for row in rows.values() {
        if row.status == Status::Deleted
            || listed_names.contains(row.db.as_str())
            || known.contains_key(&row.db)
        {
            continue;
        }
        let active = active(row);
        found.add.push(NewDb {
            db: DbRef {
                name: row.db.clone(),
                locator: row.locator.clone(),
            },
            tenant: row.tenant.clone(),
            status: row.status,
            phase: if active {
                Phase::Init
            } else {
                Phase::NotInstalled
            },
            // Push databases are never deleted; they wait for their SDK.
            check_gone: !ctx.push,
            fresh_source: false,
        });
    }
    let listed_at: HashMap<&str, &str> = listed
        .iter()
        .map(|d| (d.name.as_str(), d.locator.as_str()))
        .collect();
    for (name, (phase, locator)) in &known {
        // Listed under another locator counts as not listed.
        let same = listed_at
            .get(name.as_str())
            .is_some_and(|l| locator.is_empty() || l == locator);
        if *phase != Phase::Deleted && !same && !ctx.push {
            found.missing.push(name.clone());
        }
    }

    if !fresh.is_empty() {
        let mut contacted = HashMap::new();
        let mut names = Vec::new();
        for d in &fresh {
            match ctx.client.push_contact_tenant(&d.name) {
                Some(t) => {
                    contacted.insert(d.name.clone(), (t, None));
                }
                None => names.push(d.name.clone()),
            }
        }
        let mut tenants = tenants(&ctx, names).await?;
        tenants.extend(contacted);
        let status = if install_new {
            Status::Pending
        } else {
            Status::NotInstalled
        };
        let mut new_rows = Vec::new();
        for d in fresh {
            let (tenant, warning) = tenants
                .get(&d.name)
                .cloned()
                .unwrap_or_else(|| (d.name.clone(), None));
            new_rows.push(DbRow {
                source: ctx.source.to_string(),
                db: d.name.clone(),
                tenant: tenant.clone(),
                locator: d.locator.clone(),
                status,
                installed: false,
                last_change_at: None,
                last_poll_at: None,
                error: None,
                error_count: 0,
                deleted_at: None,
                warning,
            });
            found.add.push(NewDb {
                db: d,
                tenant,
                status,
                phase: if install_new {
                    Phase::Init
                } else {
                    Phase::NotInstalled
                },
                check_gone: false,
                fresh_source: false,
            });
        }
        ctx.registry(move |r| new_rows.iter().try_for_each(|row| r.upsert_db(row)))
            .await?;
    }
    Ok(found)
}

/// The tenant of each database and a warning when it falls back to the
/// database name. Failing to read the mapping table fails the discovery:
/// a wrong tenant would mix data of different tenants.
async fn tenants(
    ctx: &Ctx,
    names: Vec<String>,
) -> Result<HashMap<String, (String, Option<String>)>> {
    if names.is_empty() {
        return Ok(HashMap::new());
    }
    let table = match &ctx.section.tenant {
        Tenant::Name => return Ok(names.into_iter().map(|n| (n.clone(), (n, None))).collect()),
        Tenant::Map(table) => table.clone(),
    };
    let lookup = names.clone();
    let t = table.clone();
    let mapped = ctx
        .registry(move |r| r.tenants(&t, &lookup))
        .await
        .map_err(|e| anyhow!("reading the tenant mapping table {table:?}: {e:#}"))?;
    Ok(names
        .into_iter()
        .map(|n| {
            let v = match mapped.get(&n) {
                Some(t) => (t.clone(), None),
                None => (
                    n.clone(),
                    Some(format!(
                        "no row for this database in the tenant mapping table {table:?}; using the database name"
                    )),
                ),
            };
            (n, v)
        })
        .collect())
}

/// One turn of one database; never fails, errors are recorded and
/// retried with backoff.
async fn turn(ctx: Arc<Ctx>, mut db: Box<Db>) -> Box<Db> {
    let result = step(&ctx, &mut db).await;
    let now = Instant::now();
    db.turn_failed = result.is_err();
    match result {
        // No SDK took the job: not a failure, the database waits for a wake.
        Err(f) if f.unreachable => {
            db.dormant = true;
            db.next_poll = now + ctx.pacer.max;
            ctx.db_stats(&db.name, |d| d.dormant = true);
        }
        Ok(()) => {
            if db.dormant {
                db.dormant = false;
                ctx.db_stats(&db.name, |d| d.dormant = false);
            }
            if db.phase == Phase::Deleted {
                return db;
            }
            // Also an error left in the registry by an earlier run.
            if db.failures > 0 || db.status == Status::Error {
                db.failures = 0;
                let (source, name) = (ctx.source.to_string(), db.name.clone());
                ctx.registry_write(move |r| r.clear_error(&source, &name))
                    .await;
                ctx.db_stats(&db.name, |d| d.last_error = None);
            }
            let status = match (db.phase, &db.snap) {
                (Phase::NotInstalled, _) => Status::NotInstalled,
                (Phase::Init, _) => db.status,
                (_, Some(_)) => Status::Snapshotting,
                (_, None) => Status::Live,
            };
            ctx.set_status(&mut db, status).await;
        }
        Err(f) => {
            db.failures = db.failures.saturating_add(1);
            let delay = ctx.pacer.next_delay(db.failures).max(f.retry_after);
            db.next_poll = now + delay;
            db.next_snap = now + delay;
            // Every kind of work waits, or a due check would retry at once.
            db.next_check = db.next_check.max(now + delay);
            let message = clip(f.message);
            let (source, name, m) = (ctx.source.to_string(), db.name.clone(), message.clone());
            ctx.registry_write(move |r| r.record_error(&source, &name, &m))
                .await;
            ctx.db_stats(&db.name, |d| {
                d.errors += 1;
                d.last_error = Some(message);
            });
            ctx.set_status(&mut db, Status::Error).await;
        }
    }
    db
}

async fn step(ctx: &Ctx, db: &mut Db) -> Result<(), Failure> {
    if db.check_gone {
        db.check_gone = false;
        if confirm_gone(ctx, db).await? {
            return Ok(());
        }
    }
    match db.phase {
        Phase::NotInstalled | Phase::Deleted => return Ok(()),
        Phase::Init => init(ctx, db).await?,
        Phase::Ready => {}
    }
    let now = Instant::now();
    if db.snap.is_some() && now >= db.next_snap {
        snapshot_step(ctx, db).await?;
    }
    if let Some(every) = ctx.schema_check
        && now >= db.next_check
    {
        schema_check(ctx, db).await?;
        db.next_check = Instant::now() + every;
    }
    let can_poll = !matches!(db.snap, Some(Snap::Start { .. }))
        && !ctx.paused.load(Ordering::Relaxed)
        && db.phase == Phase::Ready;
    if can_poll && now >= db.next_poll {
        poll_step(ctx, db).await?;
    }
    Ok(())
}

/// Whether the database is gone, and if so marks it deleted (the lake
/// keeps its data). Both must hold: the last successful listing of the
/// source does not have it, and the database's own check
/// ([`Client::exists`]) says it does not exist. A route-level 404 on a
/// database that is still listed is an error, never a deletion. libSQL
/// databases come from the configuration and are never deleted.
async fn confirm_gone(ctx: &Ctx, db: &mut Db) -> Result<bool, Failure> {
    if matches!(ctx.client, Client::Libsql(_) | Client::Push(_)) {
        return Ok(false);
    }
    // Listed under another locator is a different database.
    let listed = ctx
        .listing
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .as_ref()
        .map(|l| l.get(&db.name) == Some(&db.state.db.locator));
    if listed != Some(false) || ctx.client.exists(&db.state.db).await? {
        return Ok(false);
    }
    let (source, name) = (ctx.source.to_string(), db.name.clone());
    ctx.registry_write(move |r| r.mark_deleted(&source, &name))
        .await;
    db.status = Status::Deleted;
    db.phase = Phase::Deleted;
    db.snap = None;
    ctx.db_stats(&db.name, |d| d.status = Status::Deleted);
    Ok(true)
}

/// Startup checks before the first poll: the lake's position, an
/// unfinished snapshot, and [`crate::reconcile`] (which installs capture).
async fn init(ctx: &Ctx, db: &mut Db) -> Result<(), Failure> {
    if ctx.push {
        // Reach the SDK before reconcile marks a reinstall: a reinstall cut
        // short makes the next one snapshot every table again.
        ctx.client
            .batch(&db.state.db, &["SELECT 1".to_owned()])
            .await?;
    }
    let st = &mut db.state;
    st.schema.set_column_types(ctx.section.columns.clone());
    // A new database behind a known name (revived in this process, or a
    // position stored for another locator, which also covers a crash
    // between a revive and its snapshot start): the lake's position and
    // nonce belong to the old database, so it starts with a whole-database
    // snapshot, which replaces any unfinished one.
    let mut on_lake = read_stored(&ctx.writer, &st.key).await?;
    let mut fresh = db.fresh_source;
    let mut stored = if fresh { None } else { on_lake.offset.take() };
    match stored.as_ref().map(|o| o.locator.clone()) {
        Some(Some(locator)) if locator != st.db.locator => {
            stored = None;
            fresh = true;
        }
        // Stored before positions carried a locator: trusted, and from now
        // on tied to this database.
        Some(None) => {
            ctx.writer
                .adopt_offset_locator(&st.key, &st.db.locator)
                .await?;
        }
        _ => {}
    }
    let offset = stored.map(|o| (o.seq, o.nonce));
    let resumed = if fresh {
        None
    } else {
        resumed_job(st, on_lake.unfinished.take())?
    };
    if let Some((seq, _)) = &offset {
        st.read = *seq;
    }
    st.confirmed = offset;
    // A whole-database snapshot moved the position to its start when it
    // began; without a stored position, continue it from there rather than
    // starting over.
    if st.confirmed.is_none()
        && let Some(job) = resumed.as_ref().filter(|j| j.full)
    {
        st.read = job.start_seq;
        st.confirmed = Some((job.start_seq, String::new()));
    }
    let (layouts, name) = (on_lake.layouts.clone(), db.name.clone());
    let rows = ctx
        .registry(move |r| r.rows_of(&layouts, &name))
        .await
        .unwrap_or_else(|e| {
            tracing::debug!(error = %format!("{e:#}"), "reading the lake catalog failed; counting rows");
            vec![None; on_lake.layouts.len()]
        });
    let (checks, lake) = on_lake.into_checks(&ctx.writer, &st.key, rows).await?;
    let action = reconcile_with(&ctx.client, st, &ctx.writer, checks, lake).await?;
    db.snap = if st.confirmed.is_none() {
        Some(Snap::Start {
            reason: SnapshotReason::Initial,
            tables: None,
        })
    } else {
        match (resumed, action) {
            (Some(job), SchemaAction::Resnapshot(tables)) => Some(Snap::Start {
                reason: SnapshotReason::SchemaChanged,
                tables: merge_tables(job_tables(&job), &tables),
            }),
            (None, SchemaAction::Resnapshot(tables)) => Some(Snap::Start {
                reason: SnapshotReason::SchemaChanged,
                tables: Some(tables),
            }),
            (Some(job), _) => Some(Snap::Running(job)),
            (None, _) => None,
        }
    };
    let (source, name) = (ctx.source.to_string(), db.name.clone());
    ctx.registry(move |r| r.set_installed(&source, &name, true))
        .await?;
    let now = Instant::now();
    db.fresh_source = false;
    db.phase = Phase::Ready;
    db.next_poll = now;
    db.next_snap = now;
    db.next_check = now + ctx.schema_check.unwrap_or_default();
    Ok(())
}

/// The tables of a job, `None` for the whole database.
fn job_tables(job: &SnapshotJob) -> Option<Vec<String>> {
    (!job.full).then(|| job.tables.clone())
}

/// `current` (`None`: the whole database) plus `add`.
fn merge_tables(current: Option<Vec<String>>, add: &[String]) -> Option<Vec<String>> {
    current.map(|mut t| {
        t.extend(add.iter().cloned());
        t.sort();
        t.dedup();
        t
    })
}

fn blocked(e: &anyhow::Error) -> Option<SnapshotBlocked> {
    e.chain()
        .find_map(|c| c.downcast_ref::<SnapshotBlocked>().copied())
}

/// Handles a schema change and restarts any snapshot of the database
/// with the tables the change needs snapshotted again.
async fn schema_changed(ctx: &Ctx, db: &mut Db, detected: Detected) -> Result<(), Failure> {
    let action = handle_schema_change_from(
        &ctx.client,
        &mut db.state,
        &ctx.writer,
        &ctx.requests,
        detected,
    )
    .await?;
    let add = match action {
        SchemaAction::Resnapshot(t) => t,
        _ => Vec::new(),
    };
    db.snap = match db.snap.take() {
        None if add.is_empty() => None,
        None => Some(Snap::Start {
            reason: SnapshotReason::SchemaChanged,
            tables: Some(add),
        }),
        Some(Snap::Start { reason, tables }) => Some(Snap::Start {
            reason,
            tables: merge_tables(tables, &add),
        }),
        // A snapshot read under the old schema starts over.
        Some(Snap::Running(job) | Snap::Done(job, _)) => Some(Snap::Start {
            reason: SnapshotReason::SchemaChanged,
            tables: merge_tables(job_tables(&job), &add),
        }),
    };
    db.next_snap = Instant::now();
    Ok(())
}

/// Merges a requested snapshot into the database's snapshot work. A
/// snapshot already running or read restarts: the request asks for a
/// read from now on.
fn apply_request(db: &mut Db, req: Requested) {
    if req.token <= db.served_token {
        return;
    }
    db.snap = Some(match db.snap.take() {
        None => Snap::Start {
            reason: SnapshotReason::Requested,
            tables: req.tables,
        },
        Some(Snap::Start { reason, tables }) => Snap::Start {
            reason,
            tables: union_tables(tables, req.tables),
        },
        Some(Snap::Running(job) | Snap::Done(job, _)) => Snap::Start {
            reason: SnapshotReason::Requested,
            tables: union_tables(job_tables(&job), req.tables),
        },
    });
    db.request_token = Some(db.request_token.unwrap_or(0).max(req.token));
    db.next_snap = Instant::now();
}

/// Deletes the `requested` rows a started snapshot served. A failure
/// leaves them for the next start of the process, which snapshots again.
async fn settle_request(ctx: &Ctx, key: &DbKey, token: i64) {
    let (source, db) = (key.0.to_string(), key.1.to_string());
    let _ = ctx
        .writer
        .call(move |conn| {
            conn.execute(
                "DELETE FROM lake._herdlake.snapshots \
                 WHERE source = ? AND db = ? AND status = 'requested' AND gen <= ?",
                duckdb::params![source, db, token],
            )?;
            Ok(())
        })
        .await;
}

/// Moves the database's snapshot one step: start it, read some pages, or
/// see whether the swap happened.
async fn snapshot_step(ctx: &Ctx, db: &mut Db) -> Result<(), Failure> {
    let wait = ctx.short;
    let now = Instant::now();
    match db.snap.take() {
        None => Ok(()),
        Some(Snap::Start { reason, tables }) => {
            let started = start_snapshot(
                &ctx.client,
                &mut db.state,
                reason,
                tables.clone(),
                &ctx.writer,
                &ctx.buffer,
            )
            .await;
            match started {
                Ok(job) => {
                    db.snap = Some(Snap::Running(job));
                    db.next_snap = now;
                    if let Some(token) = db.request_token.take() {
                        db.served_token = db.served_token.max(token);
                        settle_request(ctx, &db.state.key, token).await;
                    }
                    Ok(())
                }
                Err(e) => {
                    db.snap = Some(Snap::Start { reason, tables });
                    match blocked(&e) {
                        Some(SnapshotBlocked::RequestsPending) => {
                            db.next_snap = now + wait;
                            Ok(())
                        }
                        Some(SnapshotBlocked::SchemaMoved | SnapshotBlocked::SchemaChanged) => {
                            schema_changed(ctx, db, Detected::Check).await
                        }
                        // Never back to polling: after an overflow the
                        // capture reset may already have run.
                        None => Err(e.into()),
                    }
                }
            }
        }
        Some(Snap::Running(job)) => {
            let run = run_snapshot_pages(
                &ctx.client,
                &job,
                &ctx.writer,
                ctx.page_rows,
                PAGES_PER_TURN,
            )
            .await;
            match run {
                Ok(run) if run.done => {
                    db.snap = Some(Snap::Done(job, now));
                    db.next_snap = now + wait;
                    Ok(())
                }
                Ok(_) => {
                    db.snap = Some(Snap::Running(job));
                    db.next_snap = now;
                    Ok(())
                }
                Err(e) => {
                    if blocked(&e) == Some(SnapshotBlocked::RequestsPending) {
                        db.snap = Some(Snap::Running(job));
                        db.next_snap = now + wait;
                        return Ok(());
                    }
                    if blocked(&e) == Some(SnapshotBlocked::SchemaChanged) {
                        db.snap = Some(Snap::Running(job));
                        ctx.db_stats(&db.name, |d| d.snapshot_schema_restarts += 1);
                        return schema_changed(ctx, db, Detected::Check).await;
                    }
                    if ctx
                        .writer
                        .snapshot_status(&job.key, job.generation)
                        .await
                        .is_ok_and(|s| s.is_none())
                    {
                        // Replaced by a newer snapshot row: start over.
                        db.snap = Some(Snap::Start {
                            reason: SnapshotReason::SchemaChanged,
                            tables: job_tables(&job),
                        });
                        db.next_snap = now;
                        return Ok(());
                    }
                    db.snap = Some(Snap::Running(job));
                    Err(e.into())
                }
            }
        }
        // The folder of this process swaps it in and says so; the lake is
        // asked now and then in case another snapshot replaced it.
        Some(Snap::Done(job, _)) if ctx.feed.swapped(&job.key, job.generation) => Ok(()),
        Some(Snap::Done(job, asked)) if now < asked + DONE_CHECK => {
            db.snap = Some(Snap::Done(job, asked));
            db.next_snap = now + wait;
            Ok(())
        }
        Some(Snap::Done(job, _)) => {
            match ctx.writer.snapshot_status(&job.key, job.generation).await {
                Ok(Some(s)) if s == "done" => {
                    db.snap = Some(Snap::Done(job, Instant::now()));
                    db.next_snap = now + wait;
                    Ok(())
                }
                Ok(_) => Ok(()),
                Err(e) => {
                    db.snap = Some(Snap::Done(job, now));
                    Err(e.into())
                }
            }
        }
    }
}

/// Whether every capture trigger of the report's tables is there.
fn triggers_complete(report: &SchemaReport) -> bool {
    let present: BTreeSet<&str> = report
        .installed_triggers
        .iter()
        .map(String::as_str)
        .collect();
    present.contains("_herdlake_overflow")
        && report.tables.iter().all(|t| {
            ["ai", "ad", "au"]
                .iter()
                .all(|k| present.contains(format!("_herdlake_{k}_{}", t.name).as_str()))
        })
}

/// The periodic full schema read: catches what the poll's probe cannot,
/// such as a rebuilt table that lost its triggers.
async fn schema_check(ctx: &Ctx, db: &mut Db) -> Result<(), Failure> {
    let report = read_schema(&ctx.client, &db.state.db).await?;
    ctx.db_stats(&db.name, |d| d.schema_checks += 1);
    let same =
        db.state.schema.installed_fingerprint().as_deref() == Some(report.fingerprint.as_str());
    if !same || !triggers_complete(&report) {
        schema_changed(ctx, db, Detected::Check).await?;
    }
    Ok(())
}

/// Moves the database's `read_at` to the newest read whose changes the
/// lake committed, once no snapshot of it is unfinished: until its swap a
/// snapshot's rows are not in the lake. Reads made under another position
/// (a snapshot moved it back) settle once the commits pass it again.
fn settle_reads(ctx: &Ctx, db: &mut Db) {
    if db.snap.is_some() {
        return;
    }
    let Some(confirmed) = db.state.confirmed.as_ref().map(|c| c.0) else {
        return;
    };
    let mut newest = None;
    while let Some(&(pos, at)) = db.reads.front()
        && pos <= confirmed
    {
        newest = Some(at);
        db.reads.pop_front();
    }
    let Some(at) = newest else {
        return;
    };
    let mut s = ctx.stats();
    if let Some(d) = s.stats.dbs.get_mut(&db.name)
        && d.read_at.is_none_or(|t| t < at)
    {
        d.read_at = Some(at);
        s.dirty.insert(db.name.clone());
    }
}

/// Takes the newest committed position of the database, then settles its
/// reads.
fn catch_up(ctx: &Ctx, db: &mut Db) {
    let key = &db.state.key;
    if let Some(pos) = ctx.feed.confirmed(key, ctx.buffer.epoch(key))
        && db.state.confirmed.as_ref().is_none_or(|c| c.0 <= pos.0)
    {
        db.state.confirmed = Some(pos);
    }
    settle_reads(ctx, db);
}

async fn poll_step(ctx: &Ctx, db: &mut Db) -> Result<(), Failure> {
    catch_up(ctx, db);
    let read_started = Utc::now();
    let outcome = poll_once(&ctx.client, &mut db.state, &ctx.buffer, ctx.poll_limit).await;
    if let Err(PollError::Source(SourceError::Unreachable)) = outcome {
        return Err(SourceError::Unreachable.into());
    }
    let now = Instant::now();
    let at = Utc::now();
    {
        let mut s = ctx.stats();
        if let Some(d) = s.stats.dbs.get_mut(&db.name) {
            d.polls += 1;
            d.last_poll_at = Some(at);
            if let Ok(PollOutcome::Changes(n)) = &outcome {
                d.changes += *n as u64;
                d.change_bytes += db.state.pushed_bytes;
                d.last_change_at = Some(at);
            }
        }
        s.dirty.insert(db.name.clone());
    }
    // A read cut at the limit says nothing about the time it started.
    if matches!(outcome, Ok(PollOutcome::Changes(_) | PollOutcome::Idle)) && !db.state.more {
        let pos = db.state.read;
        match db.reads.back_mut() {
            // A snapshot moved the position back: the reads before it no
            // longer say anything.
            Some(back) if back.0 > pos => {
                db.reads.clear();
                db.reads.push_back((pos, read_started));
            }
            // Read again with nothing new: the newer time stands for both.
            Some(back) if back.0 == pos => back.1 = read_started,
            _ => db.reads.push_back((pos, read_started)),
        }
        settle_reads(ctx, db);
    }
    match outcome {
        Ok(PollOutcome::Changes(_)) => {
            db.idle_polls = 0;
            db.next_poll = if db.state.more {
                now
            } else if ctx.wake_only {
                far_future()
            } else {
                now + ctx.pacer.next_delay(0)
            };
            Ok(())
        }
        Ok(PollOutcome::Idle) => {
            db.idle_polls = db.idle_polls.saturating_add(1);
            db.next_poll = if ctx.wake_only {
                far_future()
            } else {
                now + ctx.pacer.next_delay(db.idle_polls)
            };
            Ok(())
        }
        Ok(PollOutcome::NeedsSnapshot(reason)) => {
            // Replaces any unfinished snapshot: it covers the whole database.
            db.snap = Some(Snap::Start {
                reason,
                tables: None,
            });
            db.next_snap = now;
            db.next_poll = now;
            Ok(())
        }
        Ok(PollOutcome::SchemaChanged) => {
            schema_changed(ctx, db, Detected::Probe).await?;
            db.next_poll = Instant::now();
            Ok(())
        }
        Ok(PollOutcome::Gone) => {
            if confirm_gone(ctx, db).await? {
                Ok(())
            } else {
                Err(Failure {
                    message: "the source answered that this database does not exist, but the \
                              latest listing still has it under the same id (or its own \
                              existence check finds it), so it is not marked deleted; \
                              retrying. A lasting 404 here points at the platform or its \
                              routing, not at a deleted database"
                        .to_owned(),
                    retry_after: Duration::ZERO,
                    unreachable: false,
                })
            }
        }
        Err(PollError::BufferFull(_)) => {
            ctx.paused.store(true, Ordering::Relaxed);
            ctx.stats().stats.paused = true;
            db.next_poll = now + ctx.short;
            Ok(())
        }
        Err(e) => Err(e.into()),
    }
}
