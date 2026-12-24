//! Snapshots: read every row of a database's tables page by page into the
//! stage tables, resumable from the last page written, and swap the result
//! in all at once (see [`crate::Folder::finish_snapshots`]). Until the swap,
//! readers see the old version of the database.
//!
//! A snapshot of the whole database moves its read position to `start_seq`,
//! the newest change seq when the snapshot started: every page is read later
//! and so reflects every change up to it, and changes after it are polled
//! and committed as usual while the snapshot runs.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, mpsc};
use std::thread::JoinHandle;

use anyhow::{Context, Result, anyhow, bail};
use duckdb::types::Value as DbValue;
use duckdb::{Connection, appender_params_from_iter, params};
use herdlake_core::{
    CaptureLimits, Page, SqlValue, Table, Value, decode_row, encode_value, failpoint,
    failpoint_panic, max_seq_sql, parse_page, reset_capture_sql, snapshot_page_sql,
};
use herdlake_lake::{Catalog, TableLayout};
use herdlake_sources::{Client, DbRef, install_with_probe, read_schema};
use serde::{Deserialize, Serialize};

use crate::asks::{Answer, Ask, What, answer};
use crate::buffer::Buffer;
use crate::commit::{ToLake, WriterFenced, WriterStop, check_writer, millis_now, quote, rowid_of};
use crate::decode::DbKey;
use crate::poll::{DbState, SchemaCache, SnapshotReason};
use crate::schema_change::{SnapshotBlocked, ensure_layout};

/// A database's committed position in the lake.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LakeOffset {
    pub seq: i64,
    pub nonce: String,
    /// The locator of the database the sequence belongs to.
    pub locator: Option<String>,
}

/// One snapshot of one database.
#[derive(Debug, Clone)]
pub struct SnapshotJob {
    pub key: DbKey,
    /// Numbers the snapshots of a database; stage rows carry it in `_hl_gen`.
    pub generation: i64,
    /// Source table names, sorted.
    pub tables: Vec<String>,
    /// The newest change seq when the snapshot started.
    pub start_seq: i64,
    pub db: DbRef,
    pub tenant: Arc<str>,
    pub schema: Arc<SchemaCache>,
    /// Whether the snapshot covers the whole database and moved its read
    /// position to `start_seq`.
    pub full: bool,
    /// The last batch committed before the snapshot started. Changes
    /// committed by later batches are newer than the snapshot's start.
    pub base_batch: i64,
    /// The progress this process last stored in the snapshot row, so the
    /// next pages need not read it back. `None`: read it from the lake.
    stored: Arc<Mutex<Option<Progress>>>,
}

/// What one call of [`run_snapshot_pages`] did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SnapshotRun {
    /// Pages read from the source and written to the stage.
    pub pages: usize,
    /// Every table was read; the snapshot waits for the swap.
    pub done: bool,
}

/// Stored in `_herdlake.snapshots.progress`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub(crate) struct Progress {
    pub tenant: String,
    pub base_batch: i64,
    pub full: bool,
    /// The schema version of the first page; every page must match it.
    #[serde(default)]
    pub schema_ver: Option<i64>,
    pub tables: BTreeMap<String, TableProgress>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub(crate) struct TableProgress {
    /// The encoded key of the last row written, `after` for the next page.
    pub after: Option<String>,
    pub done: bool,
}

impl Progress {
    pub(crate) fn parse(text: &str) -> Result<Self> {
        // serde messages may quote the text, which holds row keys.
        serde_json::from_str(text).map_err(|_| anyhow!("malformed snapshot progress"))
    }
}

pub(crate) fn parse_tables(text: &str) -> Result<Vec<String>> {
    serde_json::from_str(text).map_err(|_| anyhow!("malformed snapshot table list"))
}

enum Task {
    Run(Box<dyn FnOnce(&Connection) + Send>),
    Ask(Ask),
    Start(StartTask),
    Page(PageTask),
}

/// A snapshot start waiting for the writer thread.
struct StartTask {
    req: StartRequest,
    reply: tokio::sync::oneshot::Sender<Result<Started>>,
}

/// The most [`Ask`]s answered together.
const ASKS_MAX: usize = 256;

/// Runs the tasks in the order they were sent; asks that wait one after
/// another are answered together, one of each database: a later one of the
/// same database shall see what an earlier one wrote.
fn run_tasks(conn: &Connection, rx: mpsc::Receiver<Task>) {
    let mut next = None;
    while let Some(task) = next.take().or_else(|| rx.recv().ok()) {
        failpoint_panic("snapshot_thread_panic");
        let mut asks = match task {
            Task::Run(run) => {
                run(conn);
                continue;
            }
            Task::Ask(first) => vec![first],
            Task::Start(first) => {
                // Starts of other databases of the same source that wait
                // right behind it are written together.
                let mut starts = vec![first];
                while starts.len() < ASKS_MAX {
                    match rx.try_recv() {
                        Ok(Task::Start(more))
                            if more.req.source == starts[0].req.source
                                && more.req.token == starts[0].req.token
                                && starts.iter().all(|s| s.req.db != more.req.db) =>
                        {
                            starts.push(more);
                        }
                        Ok(later) => {
                            next = Some(later);
                            break;
                        }
                        Err(_) => break,
                    }
                }
                start_group(conn, starts);
                continue;
            }
            Task::Page(first) => {
                // Pages of other databases of the same source that wait
                // right behind it are written together.
                let mut pages = vec![first];
                while pages.len() < ASKS_MAX {
                    match rx.try_recv() {
                        Ok(Task::Page(more))
                            if more.prep.source == pages[0].prep.source
                                && pages.iter().all(|p| p.prep.db != more.prep.db) =>
                        {
                            pages.push(more);
                        }
                        Ok(later) => {
                            next = Some(later);
                            break;
                        }
                        Err(_) => break,
                    }
                }
                page_group(conn, pages);
                continue;
            }
        };
        while asks.len() < ASKS_MAX {
            match rx.try_recv() {
                Ok(Task::Ask(more)) if asks.iter().all(|a| a.key != more.key) => asks.push(more),
                Ok(later) => {
                    next = Some(later);
                    break;
                }
                Err(_) => break,
            }
        }
        answer(conn, asks);
    }
}

/// Writes snapshot pages to the lake on its own DuckDB connection and its
/// own thread, so snapshots never hold up commits.
pub struct SnapshotWriter {
    tx: Option<mpsc::Sender<Task>>,
    thread: Option<JoinHandle<()>>,
    limits: CaptureLimits,
    /// The writer token from [`crate::Committer::claim_writer`], checked
    /// in every transaction that moves a position.
    token: Option<i64>,
    stop: Arc<WriterStop>,
}

/// Ends the writer thread: a panic in a task stops every writer of the
/// ingest, which then exits with an error instead of holding the lake
/// while no database can start a snapshot.
struct ThreadExit(Arc<WriterStop>);

impl Drop for ThreadExit {
    fn drop(&mut self) {
        if std::thread::panicking() {
            self.0.stop(
                "the snapshot thread ended unexpectedly (panicked); stopping all writes".to_owned(),
            );
        }
    }
}

impl SnapshotWriter {
    /// `limits` are used when a snapshot has to install capture. The
    /// writer is not fenced: for tests and tools that hold no writer token.
    pub fn new(conn: Connection, limits: CaptureLimits) -> Result<Self> {
        Self::build(conn, limits, None, Arc::default())
    }

    /// A writer for an ingest that claimed the lake with `token`: snapshot
    /// starts and locator adoptions check the token in their transaction
    /// and fail with [`WriterFenced`] once a newer writer claimed the lake
    /// (which also stops `stop`). Once `stop` is stopped, no snapshot
    /// starts: not even the source side of one (capture install, overflow
    /// reset). A panic in the writer thread stops `stop`.
    pub fn fenced(
        conn: Connection,
        limits: CaptureLimits,
        token: i64,
        stop: Arc<WriterStop>,
    ) -> Result<Self> {
        // The committer that claimed the lake made the internal tables.
        Self::build(conn, limits, Some(token), stop)
    }

    fn build(
        conn: Connection,
        limits: CaptureLimits,
        token: Option<i64>,
        stop: Arc<WriterStop>,
    ) -> Result<Self> {
        if token.is_none() {
            Catalog::new(&conn).ensure_internal()?;
        }
        let (tx, rx) = mpsc::channel::<Task>();
        let exit = ThreadExit(stop.clone());
        let thread = std::thread::Builder::new()
            .name("herdlake-snapshot".to_owned())
            .spawn(move || {
                let _exit = exit;
                run_tasks(&conn, rx);
            })?;
        Ok(Self {
            tx: Some(tx),
            thread: Some(thread),
            limits,
            token,
            stop,
        })
    }

    /// Fails with [`WriterFenced`] once the writers were stopped.
    fn ensure_writing(&self) -> Result<()> {
        if self.stop.is_stopped() {
            return Err(WriterFenced.into());
        }
        Ok(())
    }

    /// Stops every writer when `e` says a newer writer claimed the lake.
    fn note_fenced(&self, e: &anyhow::Error) {
        if e.downcast_ref::<WriterFenced>().is_some() {
            self.stop.stop(format!("{e:#}"));
        }
    }

    pub fn limits(&self) -> &CaptureLimits {
        &self.limits
    }

    fn submit<T: Send + 'static>(
        &self,
        f: impl FnOnce(&Connection) -> Result<T> + Send + 'static,
        reply: impl FnOnce(Result<T>) + Send + 'static,
    ) -> Result<()> {
        self.send(Task::Run(Box::new(move |conn| reply(f(conn)))))
    }

    fn send(&self, task: Task) -> Result<()> {
        self.tx
            .as_ref()
            .and_then(|tx| tx.send(task).ok())
            .ok_or_else(|| anyhow!("the snapshot writer stopped"))
    }

    /// Fails with [`WriterFenced`] when another writer took the lake. Run
    /// before source work that changes capture.
    async fn check_token(&self) -> Result<()> {
        let Some(token) = self.token else {
            return Ok(());
        };
        let checked = self.call(move |conn| check_writer(conn, Some(token))).await;
        if let Err(e) = &checked {
            self.note_fenced(e);
        }
        checked
    }

    /// Writes a snapshot page; see [`page_group`].
    async fn page(&self, prep: PagePrep) -> Result<()> {
        let (reply, rx) = tokio::sync::oneshot::channel();
        self.send(Task::Page(PageTask { prep, reply }))?;
        rx.await
            .map_err(|_| anyhow!("the snapshot writer stopped"))?
    }

    /// Records a snapshot start; see [`start_group`].
    async fn start(&self, req: StartRequest) -> Result<Started> {
        let (reply, rx) = tokio::sync::oneshot::channel();
        self.send(Task::Start(StartTask { req, reply }))?;
        rx.await
            .map_err(|_| anyhow!("the snapshot writer stopped"))?
    }

    /// Asks `what` about database `key`; see [`crate::asks`].
    pub(crate) async fn ask(&self, key: &DbKey, what: What) -> Result<Answer> {
        let (reply, rx) = tokio::sync::oneshot::channel();
        self.send(Task::Ask(Ask {
            key: key.clone(),
            what,
            reply,
        }))?;
        rx.await
            .map_err(|_| anyhow!("the snapshot writer stopped"))?
    }

    /// Measures [`herdlake_lake::duckdb_memory`] of the writer's
    /// connection after the work queued before it, and hands it to `done`
    /// on the writer thread. Does not wait.
    pub fn sample_memory(
        &self,
        done: impl FnOnce(Result<Vec<(String, i64)>>) + Send + 'static,
    ) -> Result<()> {
        self.submit(herdlake_lake::duckdb_memory, done)
    }

    /// Runs `f` on the writer's thread after the work queued before it and
    /// hands its result to `done` there. Does not wait.
    pub(crate) fn run_detached<T: Send + 'static>(
        &self,
        f: impl FnOnce(&Connection) -> Result<T> + Send + 'static,
        done: impl FnOnce(Result<T>) + Send + 'static,
    ) -> Result<()> {
        self.submit(f, done)
    }

    pub(crate) async fn call<T: Send + 'static>(
        &self,
        f: impl FnOnce(&Connection) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        self.submit(f, move |r| {
            let _ = tx.send(r);
        })?;
        rx.await
            .map_err(|_| anyhow!("the snapshot writer stopped"))?
    }

    /// Blocks the calling thread until the writer thread ran `f`.
    fn call_blocking<T: Send + 'static>(
        &self,
        f: impl FnOnce(&Connection) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let (tx, rx) = mpsc::sync_channel(1);
        self.submit(f, move |r| {
            let _ = tx.send(r);
        })?;
        rx.recv()
            .map_err(|_| anyhow!("the snapshot writer stopped"))?
    }

    /// Writes one page of `table` to its stage table, converted to the lake
    /// types, with `_hl_seq` = `page.max_seq`, and stores `progress` in the
    /// snapshot row, in one transaction. Blocks until written.
    pub fn write_page(
        &self,
        job: &SnapshotJob,
        table: &str,
        page: &Page,
        progress: &str,
    ) -> Result<()> {
        self.call_blocking(page_task(
            job,
            table,
            page.clone(),
            progress.to_owned(),
            false,
        )?)
    }

    /// The unfinished snapshot of `state`'s database (running, or read
    /// completely and waiting for the swap), to continue after a restart.
    /// Blocks until read.
    pub fn resume(&self, state: &DbState) -> Result<Option<SnapshotJob>> {
        let found = self.call_blocking(unfinished_task(&state.key))?;
        resumed_job(state, found)
    }

    /// [`SnapshotWriter::resume`] for async callers.
    pub async fn resume_async(&self, state: &DbState) -> Result<Option<SnapshotJob>> {
        let found = self.call(unfinished_task(&state.key)).await?;
        resumed_job(state, found)
    }

    /// The lake's committed position of a database, as
    /// [`crate::Committer::positions`] holds it (an empty nonce when the
    /// lake stores none), with the locator of the database it was read
    /// from (`None` for positions stored before locators were). `None`
    /// when the lake has no position.
    pub async fn offset(&self, key: &DbKey) -> Result<Option<LakeOffset>> {
        let (source, db) = (key.0.to_string(), key.1.to_string());
        self.call(move |conn| crate::offsets::lake_offset(conn, &source, &db))
            .await
    }

    /// Records `locator` on a position stored without one.
    pub async fn adopt_offset_locator(&self, key: &DbKey, locator: &str) -> Result<()> {
        self.ensure_writing()?;
        let (source, db, locator) = (key.0.to_string(), key.1.to_string(), locator.to_owned());
        let token = self.token;
        let done = self
            .call(move |conn| {
                in_transaction(conn, || {
                    check_writer(conn, token)?;
                    // In the transaction, so a commit or compaction that
                    // stores the position meanwhile conflicts with this one.
                    let Some(now) =
                        crate::offsets::read_one(conn, &source, &db, crate::offsets::Txn::Callers)?
                    else {
                        return Ok(());
                    };
                    if now.locator.is_some() {
                        return Ok(());
                    }
                    conn.execute(
                        "DELETE FROM lake._herdlake.offsets WHERE source = ? AND db = ?",
                        params![source, db],
                    )?;
                    conn.execute(
                    "INSERT INTO lake._herdlake.offsets (source, db, seq, nonce, locator, batch) \
                     VALUES (?, ?, ?, ?, ?, ?)",
                    params![source, db, now.seq, now.nonce, locator, now.batch],
                )?;
                    crate::offsets::bump_moves(conn)
                })
            })
            .await;
        if let Err(e) = &done {
            self.note_fenced(e);
        }
        done
    }

    /// The status of a snapshot row (`running`, `done`, `finished`), `None`
    /// when the row is gone (replaced by a newer snapshot).
    pub async fn snapshot_status(&self, key: &DbKey, generation: i64) -> Result<Option<String>> {
        let (source, db) = (key.0.to_string(), key.1.to_string());
        self.call(move |conn| {
            let found = conn.query_row(
                "SELECT status FROM lake._herdlake.snapshots WHERE source = ? AND db = ? AND gen = ?",
                params![source, db, generation],
                |r| r.get::<_, String>(0),
            );
            match found {
                Ok(s) => Ok(Some(s)),
                Err(duckdb::Error::QueryReturnedNoRows) => Ok(None),
                Err(e) => Err(e.into()),
            }
        })
        .await
    }
}

pub(crate) type Unfinished = Option<(i64, String, i64, String)>;

fn unfinished_task(key: &DbKey) -> impl FnOnce(&Connection) -> Result<Unfinished> + Send + 'static {
    let key = key.clone();
    move |conn| unfinished(conn, &key.0, &key.1)
}

pub(crate) fn unfinished(conn: &Connection, source: &str, db: &str) -> Result<Unfinished> {
    let mut st = conn.prepare(
        "SELECT gen, tables, start_seq, progress FROM lake._herdlake.snapshots \
         WHERE source = ? AND db = ? AND status IN ('running', 'done') \
         ORDER BY gen DESC LIMIT 1",
    )?;
    let mut rows = st.query(params![source, db])?;
    Ok(match rows.next()? {
        Some(r) => Some((
            r.get::<_, i64>(0)?,
            r.get::<_, String>(1)?,
            r.get::<_, i64>(2)?,
            r.get::<_, String>(3)?,
        )),
        None => None,
    })
}

pub(crate) fn resumed_job(state: &DbState, found: Unfinished) -> Result<Option<SnapshotJob>> {
    let Some((generation, tables, start_seq, progress)) = found else {
        return Ok(None);
    };
    let progress = Progress::parse(&progress)?;
    Ok(Some(SnapshotJob {
        key: state.key.clone(),
        generation,
        tables: parse_tables(&tables)?,
        start_seq,
        db: state.db.clone(),
        tenant: state.tenant.clone(),
        schema: state.schema.clone(),
        full: progress.full,
        base_batch: progress.base_batch,
        stored: Arc::default(),
    }))
}

impl Drop for SnapshotWriter {
    fn drop(&mut self) {
        // Closing the channel ends the thread once queued tasks ran.
        self.tx.take();
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
    }
}

/// Makes sure capture is installed as the schema cache describes it, and
/// installs it otherwise; the cache is updated. For a snapshot of some
/// tables, a schema that moved away from the installed one in the cache,
/// or a captured table that lost a trigger (SQLite drops them when a table
/// is rebuilt, and writes since were not logged), is refused with
/// [`SnapshotBlocked::SchemaMoved`]: installing over it would hide the
/// change. A whole-database snapshot reads every table anyway.
async fn ensure_capture(
    client: &Client,
    state: &DbState,
    writer: &SnapshotWriter,
    full: bool,
) -> Result<()> {
    let report = read_schema(client, &state.db).await?;
    let expected = report
        .tables
        .iter()
        .flat_map(|t| ["ai", "ad", "au"].map(|k| format!("_herdlake_{k}_{}", t.name)))
        .chain(["_herdlake_overflow".to_owned()]);
    let present: BTreeSet<&str> = report
        .installed_triggers
        .iter()
        .map(String::as_str)
        .collect();
    let installed = expected
        .into_iter()
        .all(|name| present.contains(name.as_str()));
    let cached = state.schema.installed_fingerprint();
    if installed && cached.as_deref() == Some(report.fingerprint.as_str()) {
        return Ok(());
    }
    if !full && cached.is_some() {
        return Err(SnapshotBlocked::SchemaMoved.into());
    }
    // Installing again is harmless; it also covers triggers built from a
    // schema the cache does not know.
    writer.check_token().await?;
    let installed = install_with_probe(client, &state.db, writer.limits()).await?;
    state.schema.set_installed_probed(&installed);
    Ok(())
}

struct StartRequest {
    /// The installed schema version: every page must be read under it.
    schema_ver: Option<i64>,
    /// The writer token, checked in the transaction.
    token: Option<i64>,
    source: String,
    db: String,
    tenant: String,
    /// Tables asked for. Those neither captured nor in the lake are left
    /// out: they have nothing to snapshot and nothing to remove.
    wanted: Vec<String>,
    /// Every captured table.
    all: Vec<String>,
    full: bool,
    start_seq: i64,
    /// The database the new position belongs to.
    locator: String,
}

struct Started {
    generation: i64,
    tables: Vec<String>,
    full: bool,
    base_batch: i64,
    progress: Progress,
}

/// Starts a snapshot of `state`'s database: of `tables`, or of the whole
/// database when `tables` is `None` or the reason is `Restored` or
/// `Overflow`. A table that is in the lake but no longer captured (it was
/// dropped) is snapshotted as empty, so the swap removes the database's
/// rows from it; a whole-database snapshot covers every such table of the
/// source. A subset request merged into an unfinished whole-database
/// snapshot makes the new one whole as well (check [`SnapshotJob::full`]).
/// On error, call it again rather than going back to polling; a
/// [`SnapshotBlocked`] error says what to do first.
///
/// Capture is installed first when it is missing or was built from another
/// schema than the cache holds. For `Overflow` the backlog is discarded and
/// capture restarted, in the same source transaction that reads `start_seq`.
/// Then one lake transaction replaces any unfinished snapshot of the
/// database (the new one covers its tables too), writes the snapshot row
/// and, for a whole-database snapshot, sets the database's offset to
/// `start_seq` with a NULL nonce (nothing to check until a change is
/// committed).
///
/// A writer made with [`SnapshotWriter::fenced`] refuses to start once its
/// writers were stopped, and checks its token before it installs or resets
/// capture and in the lake transaction: a writer that lost the lake fails with
/// [`WriterFenced`] and leaves the source capture, the position and the
/// snapshot rows alone.
///
/// For a whole-database snapshot `state` and `buffer` restart from
/// `start_seq`: `read` and the confirmed position move there (nonce empty),
/// `pruned` goes back to 0 and the buffer forgets the database. The buffer
/// is reset before the lake transaction, so a batch taken earlier is stale
/// for the database by the time its position moves, and
/// [`crate::Committer::commit`] drops its changes. The committer notices
/// the moved position by itself.
pub async fn start_snapshot(
    client: &Client,
    state: &mut DbState,
    reason: SnapshotReason,
    tables: Option<Vec<String>>,
    writer: &SnapshotWriter,
    buffer: &Buffer,
) -> Result<SnapshotJob> {
    let full =
        tables.is_none() || matches!(reason, SnapshotReason::Restored | SnapshotReason::Overflow);
    writer.ensure_writing()?;
    if state.schema.pending_requests() > 0 {
        return Err(SnapshotBlocked::RequestsPending.into());
    }
    ensure_capture(client, state, writer, full)
        .await
        .context("installing capture")?;
    if reason == SnapshotReason::Overflow {
        writer.check_token().await?;
    }

    let mut stmts = Vec::new();
    if reason == SnapshotReason::Overflow {
        stmts.extend(reset_capture_sql());
    }
    stmts.push(max_seq_sql());
    let results = client.batch(&state.db, &stmts).await?;
    let start_seq = match results.last().and_then(|r| r.get(0, "max_seq")) {
        Some(SqlValue::Int(s)) => *s,
        _ => bail!("the change sequence could not be read"),
    };

    let all = state.schema.table_names();
    let wanted = tables.unwrap_or_else(|| all.clone());
    let req = StartRequest {
        source: state.key.0.to_string(),
        db: state.key.1.to_string(),
        tenant: state.tenant.to_string(),
        wanted,
        all,
        full,
        start_seq,
        schema_ver: state.schema.installed_schema_ver(),
        token: writer.token,
        locator: state.db.locator.clone(),
    };
    if full {
        // Before the position moves: see the commit's stale check.
        buffer.reset(&state.key);
    }
    let started = writer.start(req).await;
    if let Err(e) = &started {
        writer.note_fenced(e);
    }
    let started = started.context("recording the snapshot")?;

    // A replaced whole-database snapshot makes this one whole too; the
    // buffer was reset when that one started.
    if started.full {
        state.read = start_seq;
        state.confirmed = Some((start_seq, String::new()));
        // The confirmed seq may now be below the old pruned value.
        state.pruned = 0;
    }
    Ok(SnapshotJob {
        key: state.key.clone(),
        generation: started.generation,
        tables: started.tables,
        start_seq,
        db: state.db.clone(),
        tenant: state.tenant.clone(),
        schema: state.schema.clone(),
        full: started.full,
        base_batch: started.base_batch,
        stored: Arc::new(Mutex::new(Some(started.progress))),
    })
}

fn rollback(conn: &Connection) {
    let _ = conn.execute_batch("ROLLBACK");
}

/// Runs `f` inside BEGIN and COMMIT, rolling back on error.
fn in_transaction<T>(conn: &Connection, f: impl FnOnce() -> Result<T>) -> Result<T> {
    conn.execute_batch("BEGIN")?;
    match f().and_then(|v| conn.execute_batch("COMMIT").map(|()| v).map_err(Into::into)) {
        Ok(v) => Ok(v),
        Err(e) => {
            rollback(conn);
            Err(e)
        }
    }
}

/// A hook [`start_tx`] runs right before committing the start of a
/// snapshot of the named database, once. Only for tests of races.
#[cfg(feature = "test-hooks")]
type StartHook = (String, Box<dyn FnOnce() + Send>);

#[cfg(feature = "test-hooks")]
static BEFORE_START_COMMIT: std::sync::Mutex<Vec<StartHook>> = std::sync::Mutex::new(Vec::new());

/// Test hook: runs `hook` on the snapshot writer's thread right before the
/// transaction that starts a snapshot of database `db` commits (after it
/// read the base batch), once.
#[cfg(feature = "test-hooks")]
#[doc(hidden)]
pub fn set_before_start_commit(db: &str, hook: Box<dyn FnOnce() + Send>) {
    BEFORE_START_COMMIT
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .push((db.to_owned(), hook));
}

#[cfg(feature = "test-hooks")]
fn before_start_commit(db: &str) {
    let hook = {
        let mut hooks = BEFORE_START_COMMIT
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        hooks
            .iter()
            .position(|(d, _)| d == db)
            .map(|i| hooks.remove(i).1)
    };
    if let Some(hook) = hook {
        hook();
    }
}

#[cfg(not(feature = "test-hooks"))]
fn before_start_commit(_db: &str) {}

/// Records the starts in one transaction. When that fails, each is
/// recorded on its own, so each gets its own answer and one failing start
/// does not hold up the others.
fn start_group(conn: &Connection, starts: Vec<StartTask>) {
    if starts.len() > 1 {
        let reqs: Vec<&StartRequest> = starts.iter().map(|s| &s.req).collect();
        match in_transaction(conn, || start_many_in_tx(conn, &reqs)) {
            Ok(started) => {
                for (s, started) in starts.into_iter().zip(started) {
                    let _ = s.reply.send(Ok(started));
                }
                return;
            }
            Err(e) => {
                tracing::debug!(error = %format!("{e:#}"), "starting snapshots together failed; one at a time");
            }
        }
    }
    for s in starts {
        let _ = s.reply.send(start_tx(conn, &s.req));
    }
}

/// `?, ?, ...` for `n` parameters.
fn marks(n: usize) -> String {
    vec!["?"; n].join(", ")
}

/// [`start_in_tx`] for several databases of one source, with the same
/// statements for any number of them.
fn start_many_in_tx(conn: &Connection, reqs: &[&StartRequest]) -> Result<Vec<Started>> {
    let source = reqs[0].source.as_str();
    check_writer(conn, reqs[0].token)?;
    let catalog = Catalog::new(conn);
    let in_lake: BTreeSet<String> = catalog.tables(source)?.into_iter().collect();
    let dbs: Vec<&str> = reqs.iter().map(|r| r.db.as_str()).collect();
    let in_dbs = marks(dbs.len());
    let with_source = |more: &[&str]| -> Vec<String> {
        std::iter::once(source)
            .chain(more.iter().copied())
            .map(str::to_owned)
            .collect()
    };

    // Unfinished snapshots are replaced, as in `start_in_tx`.
    let mut unfinished: BTreeMap<String, (BTreeSet<String>, bool)> = BTreeMap::new();
    {
        let mut st = conn.prepare(&format!(
            "SELECT db, tables, progress FROM lake._herdlake.snapshots \
             WHERE source = ? AND status IN ('running', 'done') AND db IN ({in_dbs})"
        ))?;
        let mut rows = st.query(duckdb::params_from_iter(with_source(&dbs)))?;
        while let Some(r) = rows.next()? {
            let e = unfinished.entry(r.get::<_, String>(0)?).or_default();
            e.0.extend(parse_tables(&r.get::<_, String>(1)?)?);
            e.1 |= Progress::parse(&r.get::<_, String>(2)?)?.full;
        }
    }
    let mut newest: BTreeMap<String, i64> = BTreeMap::new();
    {
        let mut st = conn.prepare(&format!(
            "SELECT db, max(gen) FROM lake._herdlake.snapshots \
             WHERE source = ? AND db IN ({in_dbs}) GROUP BY db"
        ))?;
        let mut rows = st.query(duckdb::params_from_iter(with_source(&dbs)))?;
        while let Some(r) = rows.next()? {
            newest.insert(r.get(0)?, r.get(1)?);
        }
    }
    let base_batch: i64 = conn.query_row(
        "SELECT v FROM lake._herdlake.state WHERE k = 'next_batch'",
        [],
        |r| r.get(0),
    )?;

    let mut started = Vec::with_capacity(reqs.len());
    let mut known_tables: BTreeSet<String> = BTreeSet::new();
    for req in reqs {
        let mut known: BTreeSet<String> = req.all.iter().cloned().collect();
        known.extend(in_lake.iter().cloned());
        let mut tables: BTreeSet<String> = req
            .wanted
            .iter()
            .filter(|t| known.contains(*t))
            .cloned()
            .collect();
        let mut full = req.full;
        if let Some((old, old_full)) = unfinished.get(&req.db) {
            full |= *old_full;
            tables.extend(old.iter().filter(|t| known.contains(*t)).cloned());
        }
        if full {
            tables = known.clone();
        }
        known_tables.extend(known);
        let tables: Vec<String> = tables.into_iter().collect();
        let progress = Progress {
            tenant: req.tenant.clone(),
            base_batch,
            full,
            schema_ver: req.schema_ver,
            tables: tables
                .iter()
                .map(|t| (t.clone(), TableProgress::default()))
                .collect(),
        };
        started.push(Started {
            generation: newest.get(&req.db).copied().unwrap_or(0) + 1,
            tables,
            full,
            base_batch,
            progress,
        });
    }

    // Stage rows of replaced snapshots: every row of these databases, the
    // new snapshots have none yet.
    for t in &known_tables {
        if let Some(layout) = catalog.layout(source, t)? {
            let older = vec!["(_hl_db = ? AND _hl_gen < ?)"; reqs.len()].join(" OR ");
            let mut values: Vec<DbValue> = Vec::new();
            for (req, s) in reqs.iter().zip(&started) {
                values.push(DbValue::Text(req.db.clone()));
                values.push(DbValue::BigInt(s.generation));
            }
            conn.execute(
                &format!("DELETE FROM {} WHERE {older}", layout.snap),
                duckdb::params_from_iter(values),
            )?;
        }
    }
    conn.execute(
        &format!(
            "DELETE FROM lake._herdlake.snapshots \
             WHERE source = ? AND status IN ('running', 'done') AND db IN ({in_dbs})"
        ),
        duckdb::params_from_iter(with_source(&dbs)),
    )?;
    // Schema decisions waiting for these snapshots are settled by them.
    let full_dbs: Vec<&str> = reqs
        .iter()
        .zip(&started)
        .filter(|(_, s)| s.full)
        .map(|(r, _)| r.db.as_str())
        .collect();
    if !full_dbs.is_empty() {
        conn.execute(
            &format!(
                "DELETE FROM lake._herdlake.schema_pending WHERE source = ? AND db IN ({})",
                marks(full_dbs.len())
            ),
            duckdb::params_from_iter(with_source(&full_dbs)),
        )?;
    }
    for (req, s) in reqs.iter().zip(&started).filter(|(_, s)| !s.full) {
        for t in req.wanted.iter().chain(&s.tables) {
            conn.execute(
                "DELETE FROM lake._herdlake.schema_pending WHERE source = ? AND db = ? AND tbl = ? \
                 AND kind <> 'all'",
                params![req.source, req.db, t],
            )?;
        }
    }
    let mut values: Vec<DbValue> = Vec::new();
    for (req, s) in reqs.iter().zip(&started) {
        values.extend([
            DbValue::Text(req.source.clone()),
            DbValue::Text(req.db.clone()),
            DbValue::BigInt(s.generation),
            DbValue::Text(serde_json::to_string(&s.tables)?),
            DbValue::BigInt(req.start_seq),
            DbValue::Text(serde_json::to_string(&s.progress)?),
        ]);
    }
    conn.execute(
        &format!(
            "INSERT INTO lake._herdlake.snapshots (source, db, gen, tables, start_seq, progress, status) VALUES {}",
            vec!["(?, ?, ?, ?, ?, ?, 'running')"; reqs.len()].join(", ")
        ),
        duckdb::params_from_iter(values),
    )?;
    if !full_dbs.is_empty() {
        conn.execute(
            &format!(
                "DELETE FROM lake._herdlake.offsets WHERE source = ? AND db IN ({})",
                marks(full_dbs.len())
            ),
            duckdb::params_from_iter(with_source(&full_dbs)),
        )?;
        // Log entries of earlier batches no longer count (see
        // `crate::offsets`); commits notice the move through `moves`.
        let mut values: Vec<DbValue> = Vec::new();
        for (req, _) in reqs.iter().zip(&started).filter(|(_, s)| s.full) {
            values.extend([
                DbValue::Text(req.source.clone()),
                DbValue::Text(req.db.clone()),
                DbValue::BigInt(req.start_seq),
                DbValue::Text(req.locator.clone()),
                DbValue::BigInt(base_batch),
            ]);
        }
        conn.execute(
            &format!(
                "INSERT INTO lake._herdlake.offsets (source, db, seq, nonce, locator, batch) VALUES {}",
                vec!["(?, ?, ?, NULL, ?, ?)"; full_dbs.len()].join(", ")
            ),
            duckdb::params_from_iter(values),
        )?;
        crate::offsets::bump_moves(conn)?;
    }
    for req in reqs {
        before_start_commit(&req.db);
    }
    Ok(started)
}

fn start_tx(conn: &Connection, req: &StartRequest) -> Result<Started> {
    // One transaction: each statement outside one would be a lake
    // transaction of its own.
    in_transaction(conn, || start_in_tx(conn, req))
}

fn start_in_tx(conn: &Connection, req: &StartRequest) -> Result<Started> {
    // Unfinished snapshots of the database are replaced; the new one covers
    // their tables, and the whole database if any of them did.
    let mut full = req.full;
    let catalog = Catalog::new(conn);
    // Captured tables, and lake tables of dropped ones.
    let mut known: BTreeSet<String> = req.all.iter().cloned().collect();
    known.extend(catalog.tables(&req.source)?);
    let mut tables: BTreeSet<String> = req
        .wanted
        .iter()
        .filter(|t| known.contains(*t))
        .cloned()
        .collect();
    let mut st = conn.prepare(
        "SELECT tables, progress FROM lake._herdlake.snapshots \
         WHERE source = ? AND db = ? AND status IN ('running', 'done')",
    )?;
    let mut rows = st.query(params![req.source, req.db])?;
    while let Some(r) = rows.next()? {
        let old_tables = parse_tables(&r.get::<_, String>(0)?)?;
        full |= Progress::parse(&r.get::<_, String>(1)?)?.full;
        tables.extend(old_tables.into_iter().filter(|t| known.contains(t)));
    }
    drop(rows);
    if full {
        tables = known.clone();
    }
    let tables: Vec<String> = tables.into_iter().collect();
    // Stage rows of replaced snapshots, of any table the lake has.
    let mut stages = Vec::new();
    for t in &known {
        if let Some(layout) = catalog.layout(&req.source, t)? {
            stages.push(layout.snap);
        }
    }

    {
        // A writer that lost the lake must not move the position under
        // its successor.
        check_writer(conn, req.token)?;
        // In the transaction: a `requested` row written by `herdlake sync`
        // meanwhile makes one of the two conflict instead of sharing a gen.
        let generation: i64 = conn.query_row(
            "SELECT coalesce(max(gen), 0) + 1 FROM lake._herdlake.snapshots WHERE source = ? AND db = ?",
            params![req.source, req.db],
            |r| r.get(0),
        )?;
        let base_batch: i64 = conn.query_row(
            "SELECT v FROM lake._herdlake.state WHERE k = 'next_batch'",
            [],
            |r| r.get(0),
        )?;
        let progress = Progress {
            tenant: req.tenant.clone(),
            base_batch,
            full,
            schema_ver: req.schema_ver,
            tables: tables
                .iter()
                .map(|t| (t.clone(), TableProgress::default()))
                .collect(),
        };
        for snap in &stages {
            conn.execute(
                &format!("DELETE FROM {snap} WHERE _hl_db = ? AND _hl_gen < ?"),
                params![req.db, generation],
            )?;
        }
        conn.execute(
            "DELETE FROM lake._herdlake.snapshots WHERE source = ? AND db = ? AND status IN ('running', 'done')",
            params![req.source, req.db],
        )?;
        // Schema decisions waiting for this snapshot are settled by it.
        if full {
            conn.execute(
                "DELETE FROM lake._herdlake.schema_pending WHERE source = ? AND db = ?",
                params![req.source, req.db],
            )?;
        } else {
            for t in req.wanted.iter().chain(&tables) {
                conn.execute(
                    "DELETE FROM lake._herdlake.schema_pending WHERE source = ? AND db = ? AND tbl = ? \
                     AND kind <> 'all'",
                    params![req.source, req.db, t],
                )?;
            }
        }
        conn.execute(
            "INSERT INTO lake._herdlake.snapshots (source, db, gen, tables, start_seq, progress, status) \
             VALUES (?, ?, ?, ?, ?, ?, 'running')",
            params![
                req.source,
                req.db,
                generation,
                serde_json::to_string(&tables)?,
                req.start_seq,
                serde_json::to_string(&progress)?,
            ],
        )?;
        let progress = progress.clone();
        if full {
            conn.execute(
                "DELETE FROM lake._herdlake.offsets WHERE source = ? AND db = ?",
                params![req.source, req.db],
            )?;
            // Log entries of earlier batches no longer count (see
            // `crate::offsets`); commits notice the move through `moves`.
            conn.execute(
                "INSERT INTO lake._herdlake.offsets (source, db, seq, nonce, locator, batch) VALUES (?, ?, ?, NULL, ?, ?)",
                params![req.source, req.db, req.start_seq, req.locator, base_batch],
            )?;
            crate::offsets::bump_moves(conn)?;
        }
        before_start_commit(&req.db);
        Ok(Started {
            generation,
            tables: tables.clone(),
            full,
            base_batch,
            progress,
        })
    }
}

const PAGE_STAGE: &str = "hl_snap_stage";

/// The writer-thread work of [`SnapshotWriter::write_page`]. Creates the
/// table's lake tables, or the columns its page has values for, when the
/// lake lacks them; an ambiguous column takes its type from the first page
/// with values (see `decide_type`).
fn page_task(
    job: &SnapshotJob,
    table: &str,
    page: Page,
    progress: String,
    finish: bool,
) -> Result<impl FnOnce(&Connection) -> Result<()> + Send + 'static> {
    let prep = page_prep(job, table, page, progress, finish)?;
    Ok(move |conn: &Connection| write_page_one(conn, &prep))
}

/// A snapshot page ready for the writer thread.
struct PagePrep {
    source: String,
    db: String,
    tenant: String,
    generation: i64,
    table: String,
    def: Arc<Table>,
    schema: Arc<SchemaCache>,
    cols: Vec<String>,
    rows: Vec<(String, Vec<Value>)>,
    max_seq: i64,
    progress: String,
    /// The last page: the snapshot is done.
    finish: bool,
}

/// A page waiting for the writer thread.
struct PageTask {
    prep: PagePrep,
    reply: tokio::sync::oneshot::Sender<Result<()>>,
}

fn page_prep(
    job: &SnapshotJob,
    table: &str,
    page: Page,
    progress: String,
    finish: bool,
) -> Result<PagePrep> {
    let def = job
        .schema
        .table(table)
        .ok_or_else(|| anyhow!("table {table:?} is not captured"))?;
    let cols: Vec<String> = def.columns.iter().map(|c| c.name.clone()).collect();
    let mut rows = Vec::with_capacity(page.rows.len());
    for (pk, row) in &page.rows {
        // Parser messages may quote values; keep them out.
        let values = decode_row(row).map_err(|_| anyhow!("malformed encoded row"))?;
        if values.len() != cols.len() {
            bail!(
                "a row has {} values for {} columns",
                values.len(),
                cols.len()
            );
        }
        rows.push((pk.clone(), values));
    }
    Ok(PagePrep {
        source: job.key.0.to_string(),
        db: job.key.1.to_string(),
        tenant: job.tenant.to_string(),
        generation: job.generation,
        table: table.to_owned(),
        def,
        schema: job.schema.clone(),
        cols,
        rows,
        max_seq: page.max_seq,
        progress,
        finish,
    })
}

impl PagePrep {
    /// Non-NULL values of `col` in the page, for the type of a new column.
    fn samples(&self, col: &str) -> Vec<Value> {
        let Some(i) = self.cols.iter().position(|c| c == col) else {
            return Vec::new();
        };
        self.rows
            .iter()
            .map(|(_, v)| &v[i])
            .filter(|v| **v != Value::Null)
            .cloned()
            .collect()
    }
}

/// Writes one page in a transaction of its own.
fn write_page_one(conn: &Connection, p: &PagePrep) -> Result<()> {
    let current = Catalog::new(conn).layout(&p.source, &p.table)?;
    let samples = |col: &str| p.samples(col);
    let layout = ensure_layout(
        conn,
        &p.source,
        &p.def,
        &p.schema,
        current.as_ref(),
        &samples,
        None,
    )
    .with_context(|| format!("creating lake columns of table {:?}", p.table))?;
    if !p.rows.is_empty() {
        stage_page(conn, &layout, &p.cols, &p.rows)
            .with_context(|| format!("staging a snapshot page of {:?}", p.table))?;
    }
    let written = in_transaction(conn, || {
        if !p.rows.is_empty() {
            conn.execute(
                &insert_snap_sql(&layout),
                params![p.tenant, p.db, p.max_seq, millis_now(), p.generation],
            )?;
        }
        let status = if p.finish { "done" } else { "running" };
        let n = conn.execute(
            "UPDATE lake._herdlake.snapshots SET progress = ?, status = ? \
             WHERE source = ? AND db = ? AND gen = ? AND status = 'running'",
            params![p.progress, status, p.source, p.db, p.generation],
        )?;
        if n != 1 {
            bail!(
                "snapshot {} of database {:?} was replaced or finished",
                p.generation,
                p.db
            );
        }
        Ok(())
    });
    let _ = conn.execute_batch(&format!("DROP TABLE IF EXISTS memory.main.{PAGE_STAGE}"));
    written?;
    failpoint("after_snapshot_page");
    Ok(())
}

/// Writes pages of several databases of one source in one transaction:
/// one insert per lake table and one update of the snapshot rows. New lake
/// tables and columns are made first, each in a transaction of its own.
fn write_pages_many(conn: &Connection, pages: &[&PagePrep]) -> Result<()> {
    let source = pages[0].source.as_str();
    let mut tables: Vec<&str> = pages.iter().map(|p| p.table.as_str()).collect();
    tables.sort_unstable();
    tables.dedup();
    let catalog = Catalog::new(conn);
    let mut layouts: BTreeMap<&str, Option<TableLayout>> = herdlake_lake::read_txn(conn, || {
        tables
            .iter()
            .map(|t| Ok((*t, catalog.layout(source, t)?)))
            .collect()
    })?;
    for p in pages {
        let current = layouts.get(p.table.as_str()).cloned().flatten();
        let samples = |col: &str| p.samples(col);
        let layout = ensure_layout(
            conn,
            source,
            &p.def,
            &p.schema,
            current.as_ref(),
            &samples,
            None,
        )
        .with_context(|| format!("creating lake columns of table {:?}", p.table))?;
        layouts.insert(p.table.as_str(), Some(layout));
    }
    let now = millis_now();
    let mut staged = Vec::new();
    let mut run = || -> Result<()> {
        for (n, (table, layout)) in layouts.iter().enumerate() {
            let layout = layout.as_ref().expect("made above");
            let of_table: Vec<&&PagePrep> = pages.iter().filter(|p| p.table == *table).collect();
            if of_table.iter().all(|p| p.rows.is_empty()) {
                continue;
            }
            let stage = format!("{PAGE_STAGE}_{n}");
            let mut def = String::from("_hl_pk VARCHAR, _hl_rowid BIGINT");
            for (j, c) in layout.columns.iter().enumerate() {
                def += &format!(", c{j} {}", c.ty.sql());
            }
            def += ", _hl_mismatch VARCHAR, _hl_s_tenant VARCHAR, _hl_s_db VARCHAR, _hl_s_seq BIGINT, _hl_s_gen BIGINT";
            conn.execute_batch(&format!(
                "CREATE OR REPLACE TABLE memory.main.{stage} ({def})"
            ))?;
            staged.push((stage.clone(), layout));
            let to_lake = ToLake::new(layout);
            let mut app = conn.appender(&stage)?;
            for p in of_table {
                for (pk, values) in &p.rows {
                    let (cells, mismatch, _) = to_lake.convert(&p.cols, values);
                    let rowid =
                        rowid_of(layout, pk).map_err(|_| anyhow!("malformed encoded key"))?;
                    let mut out = vec![DbValue::Text(pk.clone()), rowid];
                    out.extend(cells);
                    out.extend([
                        mismatch,
                        DbValue::Text(p.tenant.clone()),
                        DbValue::Text(p.db.clone()),
                        DbValue::BigInt(p.max_seq),
                        DbValue::BigInt(p.generation),
                    ]);
                    app.append_row(appender_params_from_iter(out))?;
                }
            }
            app.flush()?;
        }
        in_transaction(conn, || {
            for (stage, layout) in &staged {
                conn.execute(&insert_staged_sql(layout, stage), params![now])?;
            }
            let mut values: Vec<DbValue> = Vec::new();
            for p in pages {
                values.extend([
                    DbValue::Text(p.db.clone()),
                    DbValue::BigInt(p.generation),
                    DbValue::Text(p.progress.clone()),
                    DbValue::Text(if p.finish { "done" } else { "running" }.to_owned()),
                ]);
            }
            values.push(DbValue::Text(source.to_owned()));
            let n = conn.execute(
                &format!(
                    "UPDATE lake._herdlake.snapshots AS x SET progress = v.progress, status = v.status \
                     FROM (VALUES {}) AS v(db, gen, progress, status) \
                     WHERE x.db = v.db AND x.gen = v.gen AND x.source = ? AND x.status = 'running'",
                    vec!["(?, ?::BIGINT, ?, ?)"; pages.len()].join(", ")
                ),
                duckdb::params_from_iter(values),
            )?;
            if n != pages.len() {
                bail!("a snapshot was replaced or finished");
            }
            Ok(())
        })
    };
    let written = run();
    for (stage, _) in &staged {
        let _ = conn.execute_batch(&format!("DROP TABLE IF EXISTS memory.main.{stage}"));
    }
    written?;
    failpoint("after_snapshot_page");
    Ok(())
}

/// Moves staged rows of several pages into the table's stage in the lake.
/// Parameter: committed-at millis.
fn insert_staged_sql(layout: &TableLayout, stage: &str) -> String {
    let mut target = String::from("_hl_tenant, _hl_db, _hl_pk");
    let mut source = String::from("_hl_s_tenant, _hl_s_db, _hl_pk");
    if layout.rowid {
        target += ", _hl_rowid";
        source += ", _hl_rowid";
    }
    for (j, c) in layout.columns.iter().enumerate() {
        target += &format!(", {}", quote(&c.lake));
        source += &format!(", c{j}");
    }
    target += ", _hl_seq, _hl_committed_at, _hl_mismatch, _hl_gen";
    source += ", _hl_s_seq, epoch_ms(?::BIGINT), _hl_mismatch, _hl_s_gen";
    format!(
        "INSERT INTO {} ({target}) SELECT {source} FROM memory.main.{stage}",
        layout.snap
    )
}

/// Writes the pages in one transaction; when that fails, each on its own,
/// so each gets its own answer.
fn page_group(conn: &Connection, pages: Vec<PageTask>) {
    if pages.len() > 1 {
        let preps: Vec<&PagePrep> = pages.iter().map(|p| &p.prep).collect();
        match write_pages_many(conn, &preps) {
            Ok(()) => {
                for p in pages {
                    let _ = p.reply.send(Ok(()));
                }
                return;
            }
            Err(e) => {
                tracing::debug!(error = %format!("{e:#}"), "writing snapshot pages together failed; one at a time");
            }
        }
    }
    for p in pages {
        let _ = p.reply.send(write_page_one(conn, &p.prep));
    }
}

/// Writes the page rows, converted, into a memory table shaped for
/// [`insert_snap_sql`].
fn stage_page(
    conn: &Connection,
    layout: &TableLayout,
    cols: &[String],
    rows: &[(String, Vec<Value>)],
) -> Result<()> {
    let mut def = String::from("_hl_pk VARCHAR, _hl_rowid BIGINT");
    for (j, c) in layout.columns.iter().enumerate() {
        def += &format!(", c{j} {}", c.ty.sql());
    }
    def += ", _hl_mismatch VARCHAR";
    conn.execute_batch(&format!(
        "CREATE OR REPLACE TABLE memory.main.{PAGE_STAGE} ({def})"
    ))?;
    let to_lake = ToLake::new(layout);
    let mut app = conn.appender(PAGE_STAGE)?;
    for (pk, values) in rows {
        let (cells, mismatch, _) = to_lake.convert(cols, values);
        let rowid = rowid_of(layout, pk).map_err(|_| anyhow!("malformed encoded key"))?;
        let mut out = vec![DbValue::Text(pk.clone()), rowid];
        out.extend(cells);
        out.push(mismatch);
        app.append_row(appender_params_from_iter(out))?;
    }
    app.flush()?;
    Ok(())
}

/// Parameters: tenant, db, seq, committed-at millis, gen.
fn insert_snap_sql(layout: &TableLayout) -> String {
    let mut target = String::from("_hl_tenant, _hl_db, _hl_pk");
    let mut source = String::from("?, ?, _hl_pk");
    if layout.rowid {
        target += ", _hl_rowid";
        source += ", _hl_rowid";
    }
    for (j, c) in layout.columns.iter().enumerate() {
        target += &format!(", {}", quote(&c.lake));
        source += &format!(", c{j}");
    }
    target += ", _hl_seq, _hl_committed_at, _hl_mismatch, _hl_gen";
    source += ", ?, epoch_ms(?::BIGINT), _hl_mismatch, ?";
    format!(
        "INSERT INTO {} ({target}) SELECT {source} FROM memory.main.{PAGE_STAGE}",
        layout.snap
    )
}

fn encode_key(key: &[Value]) -> Result<String> {
    let cells: Vec<Option<String>> = key.iter().map(encode_value).collect();
    Ok(serde_json::to_string(&cells)?)
}

/// Reads up to `max_pages` pages of the snapshot, continuing after the last
/// page written. A page read under another schema version than the first
/// one is refused with [`SnapshotBlocked::SchemaChanged`]: handle the
/// change and start the snapshot again. Tables are read in order, each in pages of `page_rows`
/// rows; a table is complete after a page with fewer rows. When every table
/// is complete the snapshot is marked done and waits for
/// [`crate::Folder::finish_snapshots`].
pub async fn run_snapshot_pages(
    client: &Client,
    job: &SnapshotJob,
    writer: &SnapshotWriter,
    page_rows: u32,
    max_pages: usize,
) -> Result<SnapshotRun> {
    if page_rows == 0 {
        bail!("snapshot pages need at least one row");
    }
    // A page read now could carry values a pending default fill would
    // overwrite.
    if job.schema.pending_requests() > 0 {
        return Err(SnapshotBlocked::RequestsPending.into());
    }
    let (source, db, generation) = (job.key.0.to_string(), job.key.1.to_string(), job.generation);
    let stored = job.stored.lock().unwrap_or_else(|e| e.into_inner()).take();
    let mut progress = match stored {
        Some(p) => p,
        None => match read_progress(writer, source, db, generation, job).await? {
            Some(p) => p,
            None => {
                return Ok(SnapshotRun {
                    pages: 0,
                    done: true,
                });
            }
        },
    };
    let result = write_pages(client, job, writer, page_rows, max_pages, &mut progress).await;
    if matches!(result, Ok(SnapshotRun { done: false, .. })) {
        *job.stored.lock().unwrap_or_else(|e| e.into_inner()) = Some(progress);
    }
    result
}

/// The progress stored in the snapshot row; `None` when every page was
/// written.
async fn read_progress(
    writer: &SnapshotWriter,
    source: String,
    db: String,
    generation: i64,
    job: &SnapshotJob,
) -> Result<Option<Progress>> {
    let (progress, status) = writer
        .call(move |conn| {
            let found = conn.query_row(
                "SELECT progress, status FROM lake._herdlake.snapshots WHERE source = ? AND db = ? AND gen = ?",
                params![source, db, generation],
                |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)),
            );
            match found {
                Ok(v) => Ok(Some(v)),
                Err(duckdb::Error::QueryReturnedNoRows) => Ok(None),
                Err(e) => Err(e.into()),
            }
        })
        .await?
        .ok_or_else(|| anyhow!("snapshot {} of database {:?} was replaced", job.generation, job.key.1))?;
    match status.as_str() {
        "running" => Ok(Some(Progress::parse(&progress)?)),
        "done" | "finished" => Ok(None),
        other => bail!("snapshot {} has status {other:?}", job.generation),
    }
}

/// The pages of [`run_snapshot_pages`] from `progress` on; it is moved
/// along.
async fn write_pages(
    client: &Client,
    job: &SnapshotJob,
    writer: &SnapshotWriter,
    page_rows: u32,
    max_pages: usize,
    progress: &mut Progress,
) -> Result<SnapshotRun> {
    if progress.schema_ver.is_none() {
        progress.schema_ver = job.schema.installed_schema_ver();
    }
    // Dropped tables have no rows: the swap removes the database's rows.
    for table in &job.tables {
        if job.schema.table(table).is_none() {
            progress.tables.entry(table.clone()).or_default().done = true;
        }
    }
    let all_done = |progress: &Progress| {
        job.tables
            .iter()
            .all(|t| progress.tables.get(t).is_some_and(|p| p.done))
    };

    let mut pages = 0;
    for table in &job.tables {
        if progress.tables.get(table).is_some_and(|p| p.done) {
            continue;
        }
        let Some(def) = job.schema.table(table) else {
            continue;
        };
        loop {
            if pages >= max_pages {
                return Ok(SnapshotRun { pages, done: false });
            }
            let after = progress
                .tables
                .entry(table.clone())
                .or_default()
                .after
                .as_deref()
                .map(decode_row)
                .transpose()
                .map_err(|_| anyhow!("malformed snapshot progress"))?;
            let stmts = snapshot_page_sql(&def, after.as_deref(), page_rows);
            let results = client.batch(&job.db, &stmts).await?;
            let page = parse_page(&def, &results)
                .with_context(|| format!("snapshot page of table {table:?}"))?;
            match progress.schema_ver {
                Some(v) if v != page.schema_ver => {
                    return Err(anyhow::Error::from(SnapshotBlocked::SchemaChanged)
                        .context(format!("snapshot page of table {table:?}")));
                }
                Some(_) => {}
                None => progress.schema_ver = Some(page.schema_ver),
            }
            let entry = progress.tables.entry(table.clone()).or_default();
            if let Some(key) = &page.last_key {
                entry.after = Some(encode_key(key)?);
            }
            entry.done = page.rows.len() < page_rows as usize;
            let complete = entry.done;
            // The last page marks the snapshot done in its transaction.
            let last = all_done(progress);
            let prep = page_prep(job, table, page, serde_json::to_string(&*progress)?, last)?;
            writer.page(prep).await?;
            pages += 1;
            if last {
                return Ok(SnapshotRun { pages, done: true });
            }
            if complete {
                break;
            }
        }
    }

    // No page was left: every table was done or dropped.
    let (source, db, generation) = (job.key.0.to_string(), job.key.1.to_string(), job.generation);
    writer
        .call(move |conn| {
            let n = conn.execute(
                "UPDATE lake._herdlake.snapshots SET status = 'done' \
                 WHERE source = ? AND db = ? AND gen = ? AND status = 'running'",
                params![source, db, generation],
            )?;
            if n != 1 {
                bail!("snapshot {generation} of database {db:?} was replaced or finished");
            }
            Ok(())
        })
        .await?;
    Ok(SnapshotRun { pages, done: true })
}

/// Reads the rest of the snapshot (see [`run_snapshot_pages`]).
pub async fn run_snapshot(
    client: &Client,
    job: &SnapshotJob,
    writer: &SnapshotWriter,
    page_rows: u32,
) -> Result<()> {
    run_snapshot_pages(client, job, writer, page_rows, usize::MAX)
        .await
        .map(|_| ())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A second ask of one database is answered after the first one's
    /// transaction; it cannot fail or slow down the group.
    #[test]
    fn a_database_is_in_a_group_of_asks_once() {
        let conn = Connection::open_in_memory().unwrap();
        // Enough of a lake for the marks.
        conn.execute_batch(
            "ATTACH ':memory:' AS lake; CREATE SCHEMA lake._herdlake;
             CREATE TABLE lake._herdlake.schema_pending (source VARCHAR, db VARCHAR, tbl VARCHAR, kind VARCHAR);",
        )
        .unwrap();
        let (tx, rx) = mpsc::channel();
        let mut replies = Vec::new();
        for (db, table) in [("a", "x"), ("b", "x"), ("a", "y"), ("c", "x")] {
            let (reply, answer) = tokio::sync::oneshot::channel();
            replies.push(answer);
            tx.send(Task::Ask(Ask {
                key: ("s".into(), db.into()),
                what: What::Decide(vec![(table.to_owned(), "resnapshot")]),
                reply,
            }))
            .unwrap();
        }
        drop(tx);
        run_tasks(&conn, rx);
        let waiting: Vec<usize> = replies
            .into_iter()
            .map(|r| match r.blocking_recv().unwrap().unwrap() {
                Answer::Decided(w) => w.len(),
                _ => 0,
            })
            .collect();
        assert_eq!(waiting, [1, 1, 2, 1]);
    }
}
