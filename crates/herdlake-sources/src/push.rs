//! Push sources: the SDK in the customer's code runs the statements
//! Herdlake generates and sends the raw results back. Each SDK request may
//! carry the result of its last job, a wake flag and a control operation,
//! and then waits for the next job. [`PushHub`] hands jobs from the
//! scheduler ([`PushHub::run_job`]) to those waiting requests
//! ([`PushHub::exchange`]). Only one request per database waits for a job
//! at a time; others get `idle` at once. An `idle` after a delivered
//! result is sent only once what the session read is in the lake (see
//! [`PushHub::exchange`]).
//!
//! This module also holds the wire types of `POST /v1/ingest` and the push
//! [`Client`] variant, which falls back to reading the database directly
//! when the source has platform credentials and no SDK is waiting.

use std::collections::hash_map::RandomState;
use std::collections::{HashMap, VecDeque};
use std::hash::BuildHasher;
use std::sync::{Arc, Mutex, MutexGuard, OnceLock};
use std::time::Duration;

use herdlake_core::Rows;
use herdlake_core::config::SourceKind;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::{Notify, mpsc, oneshot};
use tokio::time::{Instant, timeout, timeout_at};

use crate::d1::json_value;
use crate::{Client, DbRef, SourceError};

pub const PROTOCOL_VERSION: u32 = 1;
/// How much longer than `job_timeout` a request waits for the scheduler
/// to finish an uninstall.
const UNINSTALL_MARGIN: Duration = Duration::from_secs(10);
/// Longest SDK error message kept, in bytes.
const ERROR_MAX: usize = 1000;
/// Locator of every database of a push source.
pub const PUSH_LOCATOR: &str = "push";

/// The body of `POST /v1/ingest`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct IngestRequest {
    pub v: u32,
    pub source: String,
    pub db: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tenant: Option<String>,
    pub kind: String,
    #[serde(default)]
    pub wake: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result: Option<JobResult>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub op: Option<Control>,
}

/// The result of a job: one entry per statement, or the error that made
/// the batch fail.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct JobResult {
    pub job: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub results: Option<Vec<WireRows>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// One statement's result as the SDK sends it.
#[derive(Clone, PartialEq, Serialize, Deserialize)]
pub struct WireRows {
    pub columns: Vec<String>,
    pub rows: Vec<Vec<Value>>,
}

/// Leaves the row values out: they are customer data.
impl std::fmt::Debug for WireRows {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WireRows")
            .field("columns", &self.columns)
            .field("rows", &self.rows.len())
            .finish()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Control {
    Pause,
    Resume,
    Uninstall,
}

/// What an ingest request gets back.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IngestReply {
    Job { id: String, statements: Vec<String> },
    Idle,
    Ok,
}

/// The reply body: `{"job": {...}}`, `{"idle": true}` or `{"ok": true}`.
pub fn serialize_reply(reply: &IngestReply) -> Value {
    match reply {
        IngestReply::Job { id, statements } => {
            json!({ "job": { "id": id, "statements": statements } })
        }
        IngestReply::Idle => json!({ "idle": true }),
        IngestReply::Ok => json!({ "ok": true }),
    }
}

/// Reads a reply body written by [`serialize_reply`].
pub fn parse_reply(v: &Value) -> Result<IngestReply, String> {
    if let Some(job) = v.get("job") {
        let id = job["id"].as_str().ok_or("job.id is not a string")?;
        let statements = job["statements"]
            .as_array()
            .ok_or("job.statements is not an array")?
            .iter()
            .map(|s| s.as_str().map(str::to_owned))
            .collect::<Option<Vec<_>>>()
            .ok_or("job.statements holds a non-string")?;
        return Ok(IngestReply::Job {
            id: id.to_owned(),
            statements,
        });
    }
    if v["idle"] == true {
        return Ok(IngestReply::Idle);
    }
    if v["ok"] == true {
        return Ok(IngestReply::Ok);
    }
    Err("the reply is neither a job, idle nor ok".to_owned())
}

/// A wire result as [`Rows`]: integer numbers become `Int`, other numbers
/// `Real`, booleans 0 and 1; arrays and objects are refused. Errors name
/// the column, never the value.
pub fn rows_from_wire(w: &WireRows) -> Result<Rows, String> {
    let rows = w
        .rows
        .iter()
        .enumerate()
        .map(|(i, row)| {
            if row.len() != w.columns.len() {
                return Err(format!(
                    "row {i} has {} values for {} columns",
                    row.len(),
                    w.columns.len()
                ));
            }
            row.iter()
                .zip(&w.columns)
                .map(|(v, c)| json_value(v).map_err(|e| format!("column {c}: {e}")))
                .collect()
        })
        .collect::<Result<_, _>>()?;
    Ok(Rows {
        columns: w.columns.clone(),
        rows,
    })
}

#[derive(Debug, Clone, Copy)]
pub struct PushSettings {
    /// How long a request waits for a job before it gets `idle`.
    pub hold: Duration,
    /// How long a handed-out job may stay unanswered.
    pub job_timeout: Duration,
    /// Longest pause a migration may hold a database.
    pub pause_ttl: Duration,
    /// How much longer than `hold` a request that carries a wake keeps
    /// waiting for its job: an `idle` ends the SDK session, so a wake
    /// answered before the scheduler produced its job would leave the
    /// change behind until the next write. The whole hold of a waking
    /// request is `min(hold + wake_hold, WAKE_HOLD_CAP)` from its start,
    /// and never less than `hold`. The cap keeps it below the SDK's request
    /// timeout, its own holdMs plus 10 s: 12 s with the default holdMs of
    /// 2000, which the adapters do not change.
    pub wake_hold: Duration,
}

impl PushSettings {
    /// The whole hold of a waking request, from its start.
    fn wake_total(&self) -> Duration {
        self.hold
            .max((self.hold + self.wake_hold).min(WAKE_HOLD_CAP))
    }

    /// The longest any request is held, from its start: also the bound of
    /// the wait for a commit before `idle` (see [`PushHub::exchange`]).
    fn cap_total(&self) -> Duration {
        self.hold.max(WAKE_HOLD_CAP)
    }
}

/// Default of [`PushSettings::wake_hold`].
pub const DEFAULT_WAKE_HOLD: Duration = Duration::from_millis(8000);
/// Longest hold of a waking request, counted from its start (unless `hold`
/// alone is longer). Also the longest wait of a request for the commit of
/// the changes its session read.
pub const WAKE_HOLD_CAP: Duration = Duration::from_millis(10_000);
/// How often a request past `hold` checks whether its database was paused
/// meanwhile, and whether the changes its session read are committed.
const WAKE_HOLD_CHECK: Duration = Duration::from_millis(100);

/// A database an SDK connected for, with the tenant it first gave.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Contact {
    pub db: String,
    pub tenant: Option<String>,
}

/// What the hub tells the scheduler.
#[derive(Debug)]
pub enum Signal {
    /// The database was written since its SDK last took a job.
    Wake(Contact),
    /// The SDK asks to stop syncing the database; answer on `done`. A
    /// `done` whose receiver is gone (the request gave up) must not be
    /// applied: the SDK was told the uninstall failed.
    Uninstall {
        db: String,
        done: oneshot::Sender<Result<(), String>>,
    },
}

/// What the scheduler tells the hub when a turn of a database ends (see
/// [`PushHub::turn_ended`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TurnReport {
    /// The newest change read into the buffer.
    pub read: i64,
    /// The newest change the lake holds, as the database's own state knows
    /// it (the stored position, or a snapshot's start).
    pub confirmed: Option<i64>,
    /// More work through the SDK follows at once: startup checks, a
    /// snapshot, a full read or a wake that came during the turn.
    pub more: bool,
    /// The turn failed, or found no SDK to finish its work.
    pub failed: bool,
    /// When the turn started. A failed turn answers only the requests
    /// that took part in it: waiting since before this, or delivered a
    /// result of it.
    pub started: Instant,
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum PushError {
    #[error("the push hub is closed")]
    Closed,
    #[error("uninstall failed: {0}")]
    UninstallFailed(String),
    /// The turn that works on the database failed while the request was
    /// held; the SDK retries.
    #[error("the work on the database failed, retry")]
    TurnFailed,
    /// The changes the request's session read were not committed to the
    /// lake within [`WAKE_HOLD_CAP`]; the SDK retries.
    #[error("the changes read are not committed yet, retry")]
    NotCommitted,
    /// The request carried a result the hub no longer waits for (its job
    /// timed out, or it is from before a restart): the changes that job
    /// read may not be in the lake, so the SDK retries with a wake.
    #[error("the job result was not accepted, retry")]
    ResultRejected,
    /// A waking request got no job within [`WAKE_HOLD_CAP`]: the wake was
    /// not served, so the SDK retries.
    #[error("no job came for the wake, retry")]
    WakeNotServed,
}

/// The newest committed `seq` of a database, by name.
type Committed = Arc<dyn Fn(&str) -> Option<i64> + Send + Sync>;

/// Hands jobs to the SDK requests of one push source. Cheap to clone.
#[derive(Clone)]
pub struct PushHub {
    inner: Arc<Inner>,
}

impl std::fmt::Debug for PushHub {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PushHub")
            .field("source", &self.inner.source)
            .finish_non_exhaustive()
    }
}

struct Inner {
    source: String,
    settings: PushSettings,
    /// Random per hub, so ids from before a restart are never taken for
    /// current ones.
    boot: u64,
    signals: mpsc::UnboundedSender<Signal>,
    state: Mutex<State>,
    /// A job in flight ended (answered, timed out, dropped or closed).
    ended: Notify,
    /// Set by the scheduler ([`PushHub::track_commits`]). Without it the
    /// hub has nothing to wait for before `idle`.
    committed: OnceLock<Committed>,
    /// For each wake sent, whether a holder for its database was
    /// registered at that moment.
    #[cfg(test)]
    wakes: Mutex<Vec<bool>>,
}

#[derive(Default)]
struct State {
    closed: bool,
    next_job: u64,
    next_holder: u64,
    dbs: HashMap<String, DbState>,
    /// Database to the tenant its SDK first gave.
    contacts: HashMap<String, Option<String>>,
}

#[derive(Default)]
struct DbState {
    holder: Option<Holder>,
    queue: VecDeque<Queued>,
    in_flight: HashMap<String, oneshot::Sender<JobResult>>,
    paused_until: Option<Instant>,
    /// Results delivered so far.
    delivered: u64,
    /// The last turn report, with `delivered` at that moment.
    reported: Option<(u64, TurnReport)>,
}

impl DbState {
    fn paused(&self) -> bool {
        self.paused_until.is_some_and(|t| t > Instant::now())
    }

    fn live_holder(&self) -> bool {
        self.holder.as_ref().is_some_and(|h| !h.tx.is_closed())
    }

    /// Gives the job to the waiting request, if one is still there;
    /// otherwise gives both back.
    fn offer(
        &mut self,
        job: Handed,
        result: oneshot::Sender<JobResult>,
    ) -> Result<(), (Handed, oneshot::Sender<JobResult>)> {
        let Some(holder) = self.holder.take() else {
            return Err((job, result));
        };
        let id = job.id.clone();
        match holder.tx.send(Handoff::Job(job)) {
            Ok(()) => {
                self.in_flight.insert(id, result);
                Ok(())
            }
            Err(Handoff::Job(job)) => Err((job, result)),
            Err(Handoff::Failed) => unreachable!("a job was sent"),
        }
    }
}

struct Holder {
    token: u64,
    tx: oneshot::Sender<Handoff>,
    /// When the request started.
    start: Instant,
    /// Until when it waits for a job.
    end: Instant,
    /// It carried a wake, or a waking request extended its hold.
    waking: bool,
    /// It delivered a result: part of the turn that sent that job.
    delivered: bool,
}

/// What a waiting request gets.
enum Handoff {
    Job(Handed),
    /// The turn working on the database failed.
    Failed,
}

struct Handed {
    id: String,
    statements: Vec<String>,
}

struct Queued {
    job: Handed,
    result: oneshot::Sender<JobResult>,
    picked: oneshot::Sender<()>,
}

/// Whether the changes a session read are in the lake.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Settled {
    Yes,
    No,
    Failed,
}

/// What a request does once its result is delivered.
enum Next {
    Control(Control),
    Reply(Result<IngestReply, PushError>),
    /// Wait for a job as the holder.
    Hold(u64),
    /// Another request holds: wait only for the commit.
    Settle,
}

impl PushHub {
    pub fn new(source: &str, settings: PushSettings) -> (PushHub, mpsc::UnboundedReceiver<Signal>) {
        let (tx, rx) = mpsc::unbounded_channel();
        let boot = RandomState::new().hash_one((std::time::SystemTime::now(), std::process::id()));
        let hub = PushHub {
            inner: Arc::new(Inner {
                source: source.to_owned(),
                settings,
                boot,
                signals: tx,
                state: Mutex::new(State::default()),
                ended: Notify::new(),
                committed: OnceLock::new(),
                #[cfg(test)]
                wakes: Mutex::default(),
            }),
        };
        (hub, rx)
    }

    pub fn source(&self) -> &str {
        &self.inner.source
    }

    pub fn settings(&self) -> PushSettings {
        self.inner.settings
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.inner.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Lets the hub answer `idle` only once what a session read is in the
    /// lake: `committed` gives the newest committed `seq` of a database.
    /// Called once by the scheduler of the source; later calls are ignored.
    pub fn track_commits(&self, committed: impl Fn(&str) -> Option<i64> + Send + Sync + 'static) {
        let _ = self.inner.committed.set(Arc::new(committed));
    }

    /// The scheduler finished a turn of `db`. A failed turn fails the
    /// request waiting for a job of `db` (it gets 503 and the SDK retries)
    /// rather than leaving it to an `idle` that would end its session.
    pub fn turn_ended(&self, db: &str, report: TurnReport) {
        let mut st = self.lock();
        let d = st.dbs.entry(db.to_owned()).or_default();
        d.reported = Some((d.delivered, report));
        // A request that came after the turn started, with nothing of it,
        // stays for the next turn.
        let took_part = |h: &Holder| h.delivered || h.start <= report.started;
        if report.failed
            && d.holder.as_ref().is_some_and(took_part)
            && let Some(h) = d.holder.take()
        {
            let _ = h.tx.send(Handoff::Failed);
        }
    }

    /// One SDK request. The steps run in the protocol's order: record the
    /// contact, deliver the result, run the control operation, signal the
    /// wake, then hand a job or wait for one up to `hold` (longer for a
    /// waking request). Delivering the result and registering the request
    /// as the next holder happen in one step, so the scheduler's next job
    /// of the same turn always finds it.
    ///
    /// `idle` means synced: a request that delivered a result is answered
    /// `idle` only once the turn that took the result ended with no more
    /// work and the changes it read are committed to the lake. Until then
    /// it keeps holding (and takes the next job if one comes); after
    /// [`WAKE_HOLD_CAP`] from its start it gets [`PushError::NotCommitted`]
    /// and a failed turn it took part in gives [`PushError::TurnFailed`].
    /// A waking request that got no job by then gets
    /// [`PushError::WakeNotServed`], and a result the hub no longer waits
    /// for gets [`PushError::ResultRejected`] at once. All of these make the
    /// SDK retry with a wake. A closed hub answers [`PushError::Closed`].
    pub async fn exchange(
        &self,
        db: &str,
        tenant: Option<String>,
        wake: bool,
        result: Option<JobResult>,
        op: Option<Control>,
    ) -> Result<IngestReply, PushError> {
        let settings = self.inner.settings;
        let start = Instant::now();
        let hold_end = start + settings.hold;
        let cap_end = start + settings.cap_total();
        let (tx, rx) = oneshot::channel();
        let (contact, delivered, next) = {
            let mut guard = self.lock();
            let st = &mut *guard;
            let tenant = st.contacts.entry(db.to_owned()).or_insert(tenant).clone();
            let contact = Contact {
                db: db.to_owned(),
                tenant,
            };
            let closed = st.closed;
            st.next_holder += 1;
            let token = st.next_holder;
            let d = st.dbs.entry(db.to_owned()).or_default();
            // Unknown, timed-out or earlier-boot ids find nothing.
            let rejected = result.is_some();
            let delivered = result.and_then(|r| {
                let tx = d.in_flight.remove(&r.job)?;
                let _ = tx.send(r);
                d.delivered += 1;
                Some(d.delivered)
            });
            let next = if let Some(op) = op {
                Next::Control(op)
            } else if closed {
                Next::Reply(Err(PushError::Closed))
            } else if rejected && delivered.is_none() {
                Next::Reply(Err(PushError::ResultRejected))
            } else if d.paused() {
                if delivered.is_some() {
                    Next::Settle
                } else {
                    Next::Reply(Ok(IngestReply::Idle))
                }
            } else if let Some(job) = pop_queued(d) {
                Next::Reply(Ok(job))
            } else if let Some(h) = d.holder.as_mut().filter(|h| !h.tx.is_closed()) {
                // A wake for a database whose holder came without one: that
                // holder waits as long as a waking request would, so the
                // job the wake asks for still finds it.
                if wake && !h.waking {
                    let wake_end =
                        (start + settings.wake_total()).min(h.start + settings.cap_total());
                    h.end = h.end.max(wake_end);
                    h.waking = true;
                }
                if delivered.is_some() {
                    Next::Settle
                } else {
                    Next::Reply(Ok(IngestReply::Idle))
                }
            } else {
                d.holder = Some(Holder {
                    token,
                    tx,
                    start,
                    end: if wake {
                        start + settings.wake_total()
                    } else {
                        hold_end
                    },
                    waking: wake,
                    delivered: delivered.is_some(),
                });
                Next::Hold(token)
            };
            (contact, delivered, next)
        };
        if delivered.is_some() {
            self.inner.ended.notify_waiters();
            herdlake_core::failpoint("after_push_result");
        }
        // Sent once the request is the holder (when it becomes one), so the
        // scheduler sees the holder when it acts on the wake and does not
        // pick the fallback.
        let wake_signal = || {
            if wake {
                #[cfg(test)]
                {
                    let held = self.has_holder(db);
                    self.inner.wakes.lock().unwrap().push(held);
                }
                let _ = self.inner.signals.send(Signal::Wake(contact.clone()));
            }
        };
        if !matches!(next, Next::Control(_)) {
            wake_signal();
        }
        match next {
            Next::Control(op) => {
                self.control(db, op).await?;
                wake_signal();
                Ok(IngestReply::Ok)
            }
            Next::Reply(reply) => reply,
            Next::Settle => {
                let k = delivered.expect("settle follows a delivery");
                self.settle(db, k, cap_end).await
            }
            Next::Hold(token) => {
                let guard = HolderGuard {
                    hub: self,
                    db,
                    token,
                    rx,
                    taken: false,
                };
                self.hold(guard, delivered, hold_end, cap_end).await
            }
        }
    }

    /// Waits as the holder of `guard.db`: for a job until the holder's end
    /// (extended by a later wake), stopping early once the database is
    /// paused after `hold`; then, after a delivered result, for its commit.
    async fn hold(
        &self,
        mut guard: HolderGuard<'_>,
        delivered: Option<u64>,
        hold_end: Instant,
        cap_end: Instant,
    ) -> Result<IngestReply, PushError> {
        let db = guard.db;
        loop {
            let now = Instant::now();
            let (end, waking, paused) = {
                let st = self.lock();
                let d = st.dbs.get(db);
                let mine = d
                    .and_then(|d| d.holder.as_ref())
                    .filter(|h| h.token == guard.token);
                (
                    mine.map(|h| h.end),
                    mine.is_some_and(|h| h.waking),
                    d.is_some_and(DbState::paused),
                )
            };
            let over = end.is_some_and(|e| now >= e) || (now >= hold_end && paused);
            if over {
                let answer = match delivered {
                    // A wake no job answered: the SDK must not end at idle.
                    None if waking && !paused => Some(Err(PushError::WakeNotServed)),
                    None => Some(Ok(IngestReply::Idle)),
                    Some(k) => match self.settled(db, k) {
                        Settled::Yes => Some(Ok(IngestReply::Idle)),
                        Settled::Failed => Some(Err(PushError::TurnFailed)),
                        Settled::No if now >= cap_end => Some(Err(PushError::NotCommitted)),
                        // Keeps holding: more of the turn's jobs may come.
                        Settled::No => None,
                    },
                };
                if let Some(answer) = answer {
                    // A job or failure handed just before the withdrawal
                    // is already in the channel.
                    return match guard.withdraw() {
                        Some(handoff) => handoff.into_reply(),
                        None if self.is_closed() => Err(PushError::Closed),
                        None => answer,
                    };
                }
            }
            let until = if now < hold_end {
                hold_end
            } else {
                (now + WAKE_HOLD_CHECK).min(cap_end.max(now + Duration::from_millis(1)))
            };
            match timeout_at(until, &mut guard.rx).await {
                Ok(Ok(handoff)) => {
                    guard.taken = true;
                    return handoff.into_reply();
                }
                // Only close drops a waiting holder.
                Ok(Err(_)) => {
                    guard.taken = true;
                    return Err(PushError::Closed);
                }
                Err(_) => {}
            }
        }
    }

    /// Waits, without holding, until the changes read with delivery `k` of
    /// `db` are committed, at most until `cap_end`.
    async fn settle(&self, db: &str, k: u64, cap_end: Instant) -> Result<IngestReply, PushError> {
        loop {
            if self.is_closed() {
                return Err(PushError::Closed);
            }
            match self.settled(db, k) {
                Settled::Yes => return Ok(IngestReply::Idle),
                Settled::Failed => return Err(PushError::TurnFailed),
                Settled::No => {}
            }
            let now = Instant::now();
            if now >= cap_end {
                return Err(PushError::NotCommitted);
            }
            tokio::time::sleep_until((now + WAKE_HOLD_CHECK).min(cap_end)).await;
        }
    }

    /// Whether what the turn that took delivery `k` of `db` read is in the
    /// lake: the latest turn report covers that delivery, has no more work
    /// to do and its read position is committed.
    fn settled(&self, db: &str, k: u64) -> Settled {
        let Some(committed) = self.inner.committed.get() else {
            return Settled::Yes;
        };
        let reported = self.lock().dbs.get(db).and_then(|d| d.reported);
        match reported {
            Some((delivered, r)) if delivered >= k => {
                if r.failed {
                    Settled::Failed
                } else if r.more {
                    Settled::No
                } else if r.confirmed.max(committed(db)).is_some_and(|c| c >= r.read) {
                    Settled::Yes
                } else {
                    Settled::No
                }
            }
            _ => Settled::No,
        }
    }

    async fn control(&self, db: &str, op: Control) -> Result<(), PushError> {
        if self.lock().closed {
            return Err(PushError::Closed);
        }
        match op {
            Control::Uninstall => {
                let (done, rx) = oneshot::channel();
                self.inner
                    .signals
                    .send(Signal::Uninstall {
                        db: db.to_owned(),
                        done,
                    })
                    .map_err(|_| PushError::Closed)?;
                // The scheduler applies it once the database's turn ends,
                // and a turn may wait up to job_timeout for a result. When
                // this gives up (or the request goes away), the dropped
                // receiver tells the scheduler not to apply it.
                let wait = self.inner.settings.job_timeout + UNINSTALL_MARGIN;
                match timeout(wait, rx).await {
                    Ok(Ok(Ok(()))) => Ok(()),
                    Ok(Ok(Err(e))) => Err(PushError::UninstallFailed(e)),
                    Ok(Err(_)) => Err(PushError::Closed),
                    Err(_) => Err(PushError::UninstallFailed(format!(
                        "not done within {} s",
                        wait.as_secs()
                    ))),
                }
            }
            Control::Pause => {
                let until = Instant::now() + self.inner.settings.pause_ttl;
                self.lock()
                    .dbs
                    .entry(db.to_owned())
                    .or_default()
                    .paused_until = Some(until);
                let deadline = Instant::now() + self.inner.settings.job_timeout;
                loop {
                    let ended = self.inner.ended.notified();
                    tokio::pin!(ended);
                    ended.as_mut().enable();
                    let busy = self
                        .lock()
                        .dbs
                        .get(db)
                        .is_some_and(|d| !d.in_flight.is_empty());
                    if !busy || timeout_at(deadline, ended).await.is_err() {
                        return Ok(());
                    }
                }
            }
            Control::Resume => {
                if let Some(d) = self.lock().dbs.get_mut(db) {
                    d.paused_until = None;
                }
                Ok(())
            }
        }
    }

    /// Runs `stmts` through the SDK of `db`: hands them to the waiting
    /// request, or queues them for up to `pickup` until one comes, then
    /// waits up to `job_timeout` for the result.
    pub async fn run_job(
        &self,
        db: &str,
        stmts: &[String],
        pickup: Duration,
    ) -> Result<Vec<Rows>, SourceError> {
        let (result_tx, result_rx) = oneshot::channel();
        let (id, picked) = {
            let mut st = self.lock();
            if st.closed {
                return Err(SourceError::Unreachable);
            }
            st.next_job += 1;
            let id = format!("{:x}-{}", self.inner.boot, st.next_job);
            let d = st.dbs.entry(db.to_owned()).or_default();
            if d.paused() {
                return Err(SourceError::Unreachable);
            }
            let job = Handed {
                id: id.clone(),
                statements: stmts.to_vec(),
            };
            match d.offer(job, result_tx) {
                Ok(()) => (id, None),
                Err(_) if pickup.is_zero() => return Err(SourceError::Unreachable),
                Err((job, result)) => {
                    let (tx, rx) = oneshot::channel();
                    d.queue.push_back(Queued {
                        job,
                        result,
                        picked: tx,
                    });
                    (id, Some(rx))
                }
            }
        };
        let _guard = JobGuard {
            hub: self,
            db,
            id: &id,
        };
        if let Some(picked) = picked {
            match timeout(pickup, picked).await {
                Ok(Ok(())) => {}
                Ok(Err(_)) => return Err(SourceError::Unreachable),
                Err(_) => {
                    let mut st = self.lock();
                    let queue = st.dbs.get_mut(db).map(|d| &mut d.queue);
                    if let Some(queue) = queue
                        && let Some(at) = queue.iter().position(|q| q.job.id == id)
                    {
                        queue.remove(at);
                        return Err(SourceError::Unreachable);
                    }
                    // Not queued any more: either picked right at the
                    // deadline (wait for its result) or cleared by close
                    // (the result channel then gives Unreachable).
                }
            }
        }
        match timeout(self.inner.settings.job_timeout, result_rx).await {
            Ok(Ok(result)) => outcome(result),
            // Closed, or the request that took the job went away before
            // its reply was sent.
            Ok(Err(_)) => Err(SourceError::Unreachable),
            Err(_) => Err(SourceError::Transient(format!(
                "the SDK did not return the result of a job within {} s",
                self.inner.settings.job_timeout.as_secs()
            ))),
        }
    }

    /// Whether an SDK request for `db` is waiting for a job.
    pub fn has_holder(&self, db: &str) -> bool {
        self.lock().dbs.get(db).is_some_and(DbState::live_holder)
    }

    pub fn is_paused(&self, db: &str) -> bool {
        self.lock().dbs.get(db).is_some_and(DbState::paused)
    }

    pub fn is_closed(&self) -> bool {
        self.lock().closed
    }

    /// The databases SDKs connected for since the hub started, each once,
    /// with the tenant first given, by name.
    pub fn contacts(&self) -> Vec<Contact> {
        let mut out: Vec<Contact> = self
            .lock()
            .contacts
            .iter()
            .map(|(db, tenant)| Contact {
                db: db.clone(),
                tenant: tenant.clone(),
            })
            .collect();
        out.sort_by(|a, b| a.db.cmp(&b.db));
        out
    }

    pub(crate) fn contact_tenant(&self, db: &str) -> Option<String> {
        self.lock().contacts.get(db).cloned().flatten()
    }

    /// Releases every waiting request with [`PushError::Closed`] (503) and
    /// fails every queued or running job with [`SourceError::Unreachable`].
    /// Requests after this get [`PushError::Closed`] at once.
    pub fn close(&self) {
        {
            let mut st = self.lock();
            st.closed = true;
            for d in st.dbs.values_mut() {
                d.holder = None;
                d.queue.clear();
                d.in_flight.clear();
            }
        }
        self.inner.ended.notify_waiters();
    }
}

/// The first queued job a scheduler still waits to hand out, now in flight.
fn pop_queued(d: &mut DbState) -> Option<IngestReply> {
    while let Some(q) = d.queue.pop_front() {
        // The scheduler stopped waiting: its guard removes the entry, so
        // this only guards against a race with that.
        if q.picked.send(()).is_err() {
            continue;
        }
        d.in_flight.insert(q.job.id.clone(), q.result);
        return Some(IngestReply::Job {
            id: q.job.id,
            statements: q.job.statements,
        });
    }
    None
}

impl Handoff {
    fn into_reply(self) -> Result<IngestReply, PushError> {
        match self {
            Handoff::Job(job) => Ok(IngestReply::Job {
                id: job.id,
                statements: job.statements,
            }),
            Handoff::Failed => Err(PushError::TurnFailed),
        }
    }
}

fn outcome(result: JobResult) -> Result<Vec<Rows>, SourceError> {
    if let Some(mut e) = result.error {
        if e.len() > ERROR_MAX {
            let mut end = ERROR_MAX;
            while !e.is_char_boundary(end) {
                end -= 1;
            }
            e.truncate(end);
        }
        return Err(SourceError::Sql(e));
    }
    let Some(results) = result.results else {
        return Err(SourceError::Transient(
            "the SDK returned a job result without results".to_owned(),
        ));
    };
    results
        .iter()
        .map(|w| rows_from_wire(w).map_err(|e| SourceError::Sql(format!("job result: {e}"))))
        .collect()
}

/// The waiting request of a database. Withdraws it when it stops waiting
/// (hold over, or the HTTP request dropped). A job handed to a request
/// that went away before taking it is reclaimed at once: its run fails as
/// unreachable instead of waiting `job_timeout` for a result that cannot
/// come.
struct HolderGuard<'a> {
    hub: &'a PushHub,
    db: &'a str,
    token: u64,
    rx: oneshot::Receiver<Handoff>,
    /// What came through `rx` was taken.
    taken: bool,
}

impl HolderGuard<'_> {
    fn unregister(&self) {
        let mut st = self.hub.lock();
        if let Some(d) = st.dbs.get_mut(self.db)
            && d.holder.as_ref().is_some_and(|h| h.token == self.token)
        {
            d.holder = None;
        }
    }

    /// Stops waiting; returns what was handed just before, if anything.
    fn withdraw(&mut self) -> Option<Handoff> {
        self.unregister();
        self.taken = true;
        self.rx.try_recv().ok()
    }
}

impl Drop for HolderGuard<'_> {
    fn drop(&mut self) {
        if self.taken {
            return;
        }
        self.unregister();
        if let Ok(Handoff::Job(job)) = self.rx.try_recv() {
            let reclaimed = self
                .hub
                .lock()
                .dbs
                .get_mut(self.db)
                .and_then(|d| d.in_flight.remove(&job.id))
                .is_some();
            if reclaimed {
                self.hub.inner.ended.notify_waiters();
            }
        }
    }
}

/// Removes a job from the queue and the jobs in flight once `run_job`
/// returns or is dropped, so a late result is ignored and a pause does
/// not wait for it.
struct JobGuard<'a> {
    hub: &'a PushHub,
    db: &'a str,
    id: &'a str,
}

impl Drop for JobGuard<'_> {
    fn drop(&mut self) {
        let ended = {
            let mut st = self.hub.lock();
            let Some(d) = st.dbs.get_mut(self.db) else {
                return;
            };
            d.queue.retain(|q| q.job.id != self.id);
            d.in_flight.remove(self.id).is_some()
        };
        if ended {
            self.hub.inner.ended.notify_waiters();
        }
    }
}

/// The client of a push source: jobs go through the SDK, or through the
/// fallback client when the source has credentials and no SDK waits.
#[derive(Debug, Clone)]
pub struct PushClient {
    hub: PushHub,
    kind: SourceKind,
    fallback: Option<Box<Client>>,
    /// Database name to the fallback's reference, from its last listing.
    names: Arc<Mutex<HashMap<String, DbRef>>>,
}

impl PushClient {
    pub(crate) fn new(hub: PushHub, kind: SourceKind, fallback: Option<Client>) -> Self {
        Self {
            hub,
            kind,
            fallback: fallback.map(Box::new),
            names: Arc::default(),
        }
    }

    pub fn hub(&self) -> &PushHub {
        &self.hub
    }

    pub(crate) fn kind(&self) -> SourceKind {
        self.kind
    }

    pub(crate) fn has_fallback(&self) -> bool {
        self.fallback.is_some()
    }

    fn names(&self) -> MutexGuard<'_, HashMap<String, DbRef>> {
        self.names.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub(crate) async fn batch(
        &self,
        db: &DbRef,
        stmts: &[String],
    ) -> Result<Vec<Rows>, SourceError> {
        if self.hub.is_paused(&db.name) {
            return Err(SourceError::Unreachable);
        }
        let direct = match &self.fallback {
            Some(f) if !self.hub.has_holder(&db.name) => {
                self.names().get(&db.name).cloned().map(|r| (f, r))
            }
            _ => None,
        };
        match direct {
            Some((f, r)) => Box::pin(f.batch(&r, stmts)).await.map_err(|e| match e {
                // Push sources never mark a database deleted.
                SourceError::Gone => SourceError::Transient(
                    "the fallback poll says the database does not exist".to_owned(),
                ),
                other => other,
            }),
            // No pickup wait: the request that delivers a result is the
            // holder for the turn's next job from that moment, so a job
            // without a holder has no SDK to go to and costs no slot time.
            None => self.hub.run_job(&db.name, stmts, Duration::ZERO).await,
        }
    }

    /// The databases SDKs connected for. Refreshes the fallback's names on
    /// the way; a failed listing keeps the previous ones.
    pub(crate) async fn discover(&self) -> Result<Vec<DbRef>, SourceError> {
        if let Some(f) = &self.fallback
            && let Ok(found) = Box::pin(f.discover()).await
        {
            *self.names() = found.into_iter().map(|d| (d.name.clone(), d)).collect();
        }
        Ok(self
            .hub
            .contacts()
            .into_iter()
            .map(|c| DbRef {
                name: c.db,
                locator: PUSH_LOCATOR.to_owned(),
            })
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hub() -> (PushHub, mpsc::UnboundedReceiver<Signal>) {
        PushHub::new(
            "app",
            PushSettings {
                hold: Duration::from_secs(2),
                job_timeout: Duration::from_secs(30),
                pause_ttl: Duration::from_secs(600),
                wake_hold: DEFAULT_WAKE_HOLD,
            },
        )
    }

    /// The wake must reach the scheduler only once the request that sent
    /// it is the holder, or the scheduler could pick the fallback in
    /// between. Checked at the moment the signal is sent.
    #[tokio::test]
    async fn a_waking_request_is_the_holder_when_its_wake_is_sent() {
        let (hub, mut signals) = hub();
        let first = {
            let hub = hub.clone();
            tokio::spawn(async move { hub.exchange("a", None, true, None, None).await })
        };
        assert!(matches!(signals.recv().await, Some(Signal::Wake(_))));
        assert_eq!(*hub.inner.wakes.lock().unwrap(), [true]);
        // A second waking request for the same database gets idle; the
        // first one still holds when its wake goes out.
        let second = hub.exchange("a", None, true, None, None).await.unwrap();
        assert_eq!(second, IngestReply::Idle);
        assert_eq!(*hub.inner.wakes.lock().unwrap(), [true, true]);
        hub.close();
        assert_eq!(first.await.unwrap(), Err(PushError::Closed));
    }
}
