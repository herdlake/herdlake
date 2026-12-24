//! Segmented commits: one DuckLake transaction appends a batch to the
//! active segment of every table it touches and stores the read positions,
//! so after a crash a change is neither lost nor written twice.

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, mpsc};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, bail};
use duckdb::Connection;
use duckdb::types::Value as DbValue;
use herdlake_core::{Cell, Op, Value, convert, decode_row, failpoint, lake_column, mismatch_json};
use herdlake_lake::{Catalog, TableLayout, read_txn};

use crate::buffer::Batch;
use crate::decode::{DbKey, Decoded};
use crate::offsets::{self, MOVES};
use crate::pending::{segment_columns, stage_rows};
use crate::poll::SchemaCache;
use crate::schema_change::{LakeRequest, LakeRequests, applied_sql, ensure_layout, fill_sql};

/// Table layouts by (source name, source table name).
pub type Layouts = HashMap<(String, String), TableLayout>;

/// Index of the segment commits write to. A commit holds the lock from
/// start to end, so once [`ActiveSegment::seal`] returns no commit is still
/// writing to the sealed segment.
/// Only the [`Committer`] makes one (see [`Committer::active`]), so the
/// folder and maintenance always share the committer's.
#[derive(Debug, Clone)]
pub struct ActiveSegment(Arc<Mutex<usize>>);

impl ActiveSegment {
    fn new(index: usize) -> Self {
        Self(Arc::new(Mutex::new(index)))
    }

    /// Held by a commit from start to end; whoever holds it knows no
    /// commit is running.
    pub(crate) fn lock(&self) -> MutexGuard<'_, usize> {
        self.0.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub fn index(&self) -> usize {
        *self.lock()
    }

    /// Switches commits to the other segment; returns the sealed index.
    pub fn seal(&self) -> usize {
        let mut active = self.lock();
        let sealed = *active;
        *active = 1 - sealed;
        sealed
    }
}

/// A newer writer claimed the lake (see [`Committer::claim_writer`]): this
/// one lost its lock and must not write any more. Nothing was written.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WriterFenced;

impl std::fmt::Display for WriterFenced {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("another writer claimed the lake; this one stops writing")
    }
}

impl std::error::Error for WriterFenced {}

/// Shared by the writers of one ingest (commit, background and snapshot
/// threads): once stopped, none of them writes any more, and the first
/// reason given is the fatal error the ingest ends with.
#[derive(Debug, Default)]
pub struct WriterStop {
    stopped: AtomicBool,
    reason: Mutex<Option<String>>,
}

impl WriterStop {
    pub fn is_stopped(&self) -> bool {
        self.stopped.load(Ordering::SeqCst)
    }

    /// Stops every writer and records `reason` (logged) unless an earlier
    /// one was recorded.
    pub fn stop(&self, reason: String) {
        tracing::error!("{reason}");
        self.stopped.store(true, Ordering::SeqCst);
        self.reason
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get_or_insert(reason);
    }

    /// Stops every writer without a fatal error (the ingest is dropped).
    pub fn halt(&self) {
        self.stopped.store(true, Ordering::SeqCst);
    }

    /// The fatal error, if one was recorded.
    pub fn reason(&self) -> Option<String> {
        self.reason
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }
}

/// Fails with [`WriterFenced`] when `token` is set and the lake's writer
/// token differs. Call it inside a write transaction: it fences off every
/// transaction that begins after a newer writer's claim committed. A claim
/// committed while the transaction runs can only make it conflict when the
/// transaction writes `_herdlake.state` too (commits bump `next_batch`,
/// whole-database snapshot starts and locator adoptions bump `moves`).
/// Folds, swaps and offset compactions only read it, so one that began
/// before the claim committed may still commit after it.
pub(crate) fn check_writer(conn: &Connection, token: Option<i64>) -> Result<()> {
    if token.is_none() {
        return Ok(());
    }
    let stored = conn.query_row(
        "SELECT v FROM lake._herdlake.state WHERE k = 'writer'",
        [],
        |r| r.get::<_, i64>(0),
    );
    match stored {
        Ok(v) => check_token(Some(v), token),
        Err(duckdb::Error::QueryReturnedNoRows) => check_token(None, token),
        Err(e) => Err(e.into()),
    }
}

/// [`check_writer`] with the stored token already read.
fn check_token(stored: Option<i64>, token: Option<i64>) -> Result<()> {
    match token {
        Some(t) if stored != Some(t) => Err(WriterFenced.into()),
        _ => Ok(()),
    }
}

/// A token no other writer picks.
fn fresh_token() -> i64 {
    use std::hash::{BuildHasher, Hasher};
    let mut h = std::collections::hash_map::RandomState::new().build_hasher();
    h.write_u128(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos()),
    );
    h.write_u32(std::process::id());
    h.finish() as i64
}

/// How long the parts of the last attempt of a commit took, in
/// milliseconds.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct CommitSteps {
    /// Writing the changes to memory tables shaped like the segments.
    pub stage_ms: f64,
    /// Waiting for the active segment: a fold seals it, and the offset
    /// compaction holds it.
    pub lock_ms: f64,
    /// Reads in the transaction: the state row, and all positions when a
    /// snapshot moved one since the last commit.
    pub read_ms: f64,
    /// The inserts into the segments and the position log, and the
    /// counter update.
    pub write_ms: f64,
    /// The COMMIT statement, where DuckLake writes the catalog.
    pub commit_ms: f64,
    /// When the COMMIT statement started and ended.
    pub commit_span: Option<(Instant, Instant)>,
}

#[derive(Debug, Clone, Default)]
pub struct CommitOutcome {
    /// The batch number written to `_hl_batch`; 0 when the batch held
    /// nothing new and no transaction ran.
    pub batch_no: i64,
    /// Per database, the position committed by this batch.
    pub committed: HashMap<DbKey, (i64, String)>,
    /// Values that did not fit their lake column and went to `_hl_mismatch`.
    pub mismatches: u64,
    /// Databases whose changes were dropped because the buffer was reset
    /// for them after the batch was taken (a snapshot started).
    pub stale: Vec<DbKey>,
    /// Step timings of the attempt that committed.
    pub steps: CommitSteps,
}

pub struct Committer {
    conn: Connection,
    positions: HashMap<DbKey, (i64, String)>,
    log_rows: usize,
    /// The last committed batch number (`_herdlake.state` key `next_batch`,
    /// which starts at 0, so the first batch is 1).
    last_batch: i64,
    active: ActiveSegment,
    /// The segment index stored in `_herdlake.state` key `segment`.
    stored_segment: Option<usize>,
    requests_tx: mpsc::Sender<LakeRequest>,
    requests_rx: mpsc::Receiver<LakeRequest>,
    /// Requests received and not applied yet, oldest first.
    pending: VecDeque<LakeRequest>,
    /// Defaults of added columns for changes still to commit, by database
    /// and table: a change up to `upto_seq` whose columns lack one was
    /// recorded before the column existed and gets the default.
    fills: HashMap<(DbKey, String), Vec<Fill>>,
    /// The writer token this committer claimed; commits check it.
    writer: Option<i64>,
    /// The state key `moves` when `positions` were last read from the
    /// lake (see [`crate::offsets`]).
    moves: i64,
    /// Test hook: report the next successful COMMIT as failed.
    lose_ack: bool,
    /// Test hook: runs right before the next COMMIT of a batch.
    before_commit: Option<Box<dyn FnOnce() + Send>>,
}

#[derive(Debug, Clone)]
struct Fill {
    column: String,
    value: Value,
    upto_seq: i64,
}

/// How often a commit starts over because a snapshot moved a position
/// between reading it and the transaction.
const MOVE_RETRIES: usize = 5;

pub(crate) fn millis_now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as i64)
}

fn rollback(conn: &Connection) {
    // Fails when the failed statement already ended the transaction.
    let _ = conn.execute_batch("ROLLBACK");
}

impl Committer {
    /// Reads the committed positions, the last batch number and the active
    /// segment from `_herdlake`. The active segment is the one the last
    /// commit wrote to: after a crash during a fold, that is the newer one.
    pub fn open(conn: Connection) -> Result<Self> {
        let catalog = Catalog::new(&conn);
        // One snapshot: a move after it is noticed by the first commit.
        let read = || {
            read_txn(&conn, || {
                if !catalog.has_internal()? {
                    return Ok(None);
                }
                let state = read_state(&conn)?;
                if !state.contains_key("next_batch") {
                    return Ok(None);
                }
                let positions = offsets::read_all(&conn, offsets::Txn::Callers)?;
                Ok(Some((state, positions)))
            })
        };
        let (state, positions) = match read()? {
            Some(found) => found,
            None => {
                catalog.ensure_internal()?;
                read()?.context("the lake's internal tables are missing")?
            }
        };
        let log_rows = positions.log_rows;
        let positions = positions
            .stored
            .into_iter()
            .map(|(k, s)| (k, (s.seq, s.nonce.unwrap_or_default())))
            .collect();
        let last_batch = state.get("next_batch").copied().unwrap_or(0);
        let stored_segment = state.get("segment").map(|&s| usize::from(s == 1));
        let (requests_tx, requests_rx) = mpsc::channel();
        Ok(Self {
            conn,
            positions,
            log_rows,
            last_batch,
            active: ActiveSegment::new(stored_segment.unwrap_or(0)),
            stored_segment,
            requests_tx,
            requests_rx,
            pending: VecDeque::new(),
            fills: HashMap::new(),
            writer: None,
            moves: state.get(MOVES).copied().unwrap_or(0),
            lose_ack: false,
            before_commit: None,
        })
    }

    /// Rows of the position log when the committer was opened.
    pub fn log_rows(&self) -> usize {
        self.log_rows
    }

    /// Test hook: the next COMMIT that succeeds returns an error, as when
    /// the catalog committed but the reply was lost.
    #[doc(hidden)]
    pub fn lose_next_commit_ack(&mut self) {
        self.lose_ack = true;
    }

    /// Test hook: runs `f` after the next batch is written in its
    /// transaction and before its COMMIT.
    #[doc(hidden)]
    pub fn before_next_commit(&mut self, f: impl FnOnce() + Send + 'static) {
        self.before_commit = Some(Box::new(f));
    }

    /// Makes this committer the lake's writer: stores a fresh writer token
    /// in `_herdlake.state` and returns it. From then on every commit
    /// checks the token inside its transaction and fails with
    /// [`WriterFenced`] once a newer writer claimed the lake, so a writer
    /// that lost its lock cannot write after its successor started. Give
    /// the token to the [`crate::Folder`] as well.
    pub fn claim_writer(&mut self) -> Result<i64> {
        let token = fresh_token();
        self.conn
            .execute_batch(&format!(
                "BEGIN;
                 DELETE FROM lake._herdlake.state WHERE k = 'writer';
                 INSERT INTO lake._herdlake.state VALUES ('writer', {token});
                 COMMIT;"
            ))
            .map_err(|e| {
                rollback(&self.conn);
                anyhow::Error::from(e).context("claiming the lake")
            })?;
        self.writer = Some(token);
        Ok(token)
    }

    /// A handle to send this committer [`LakeRequest`]s.
    pub fn requests(&self) -> LakeRequests {
        LakeRequests(self.requests_tx.clone())
    }

    /// Readies the lake for `batch`. Call it after taking the batch and
    /// before [`Committer::commit`]:
    ///
    /// 1. Applies the queued [`LakeRequest`]s in order, each in one lake
    ///    transaction. A request sent before the batch was taken is applied
    ///    before any of the batch's changes are committed.
    /// 2. Creates the lake tables of the batch's tables that have none, and
    ///    adds the columns the batch has values for and the lake lacks. A
    ///    column of ambiguous declared type takes its type from the batch's
    ///    values (see `decide_type`).
    ///
    /// `schemas` gives a database's schema cache (table definitions and
    /// configured column types). `layouts` is updated in place; use the same
    /// map for the commit and the fold. On error the requests not applied
    /// stay queued and the call can be repeated.
    pub fn prepare(
        &mut self,
        batch: &Batch,
        schemas: &dyn Fn(&DbKey) -> Option<Arc<SchemaCache>>,
        layouts: &mut Layouts,
    ) -> Result<()> {
        self.pending.extend(self.requests_rx.try_iter());
        while let Some(req) = self.pending.front().cloned() {
            self.apply(&req, schemas, layouts)?;
            self.pending.pop_front();
        }

        let mut groups: BTreeMap<(&str, &str), Vec<&Decoded>> = BTreeMap::new();
        for c in &batch.changes {
            groups.entry((&c.key.0, &c.table)).or_default().push(&**c);
        }
        for ((source, table), changes) in groups {
            let lkey = (source.to_owned(), table.to_owned());
            if !layouts.contains_key(&lkey)
                && let Some(l) = Catalog::new(&self.conn).layout(source, table)?
            {
                layouts.insert(lkey.clone(), l);
            }
            let current = layouts.get(&lkey);
            let mut seen: HashMap<String, Vec<Value>> = HashMap::new();
            let mut rows = false;
            for c in &changes {
                let Some(values) = &c.values else { continue };
                rows = true;
                for (name, v) in c.cols.iter().zip(values) {
                    if *v != Value::Null {
                        seen.entry(name.clone()).or_default().push(v.clone());
                    }
                }
            }
            let missing = match current {
                None => rows,
                Some(l) => seen.keys().any(|n| {
                    let lake = lake_column(n);
                    !l.columns.iter().any(|c| c.lake.eq_ignore_ascii_case(&lake))
                }),
            };
            if !missing {
                continue;
            }
            let Some((schema, def)) = changes.iter().find_map(|c| {
                let schema = schemas(&c.key)?;
                let def = schema.table(table)?;
                Some((schema, def))
            }) else {
                // Not captured any more: its changes only remove rows.
                continue;
            };
            let samples = |col: &str| seen.get(col).cloned().unwrap_or_default();
            let layout = ensure_layout(&self.conn, source, &def, &schema, current, &samples, None)
                .with_context(|| format!("adding lake columns of table {table:?}"))?;
            layouts.insert(lkey, layout);
        }
        Ok(())
    }

    /// Applies one request in one lake transaction.
    fn apply(
        &mut self,
        req: &LakeRequest,
        schemas: &dyn Fn(&DbKey) -> Option<Arc<SchemaCache>>,
        layouts: &mut Layouts,
    ) -> Result<()> {
        let LakeRequest::AddColumns { key, .. } = req;
        // A database the caller no longer tracks: its schema cache, and
        // with it the pending count that could block its snapshots, went
        // away with its state. Its stored decision stays for `reconcile`.
        let Some(schema) = schemas(key) else {
            return Ok(());
        };
        self.apply_to(req, &schema, layouts)?;
        schema.request_done();
        Ok(())
    }

    fn apply_to(
        &mut self,
        req: &LakeRequest,
        schema: &Arc<SchemaCache>,
        layouts: &mut Layouts,
    ) -> Result<()> {
        let LakeRequest::AddColumns {
            key,
            table,
            defaults,
            upto_seq,
        } = req;
        let Some(def) = schema.table(table) else {
            return Ok(());
        };
        let source = key.0.as_ref();
        let lkey = (source.to_owned(), table.clone());
        let current = match layouts.get(&lkey) {
            Some(l) => Some(l.clone()),
            None => Catalog::new(&self.conn).layout(source, table)?,
        };
        let wanted: Vec<&String> = defaults.iter().map(|(c, _)| c).collect();
        let only = herdlake_core::Table {
            columns: def
                .columns
                .iter()
                .filter(|c| wanted.contains(&&c.name))
                .cloned()
                .collect(),
            ..(*def).clone()
        };
        let by_name: HashMap<&str, &Value> =
            defaults.iter().map(|(c, v)| (c.as_str(), v)).collect();
        let samples = |col: &str| {
            by_name
                .get(col)
                .filter(|v| ***v != Value::Null)
                .map(|v| vec![(*v).clone()])
                .unwrap_or_default()
        };
        let db = key.1.to_string();
        let extra = |layout: &TableLayout| {
            let mut sql: String = defaults
                .iter()
                .filter(|(_, v)| *v != Value::Null)
                .map(|(c, v)| fill_sql(layout, &db, c, v, *upto_seq))
                .collect();
            sql += &applied_sql(key, table);
            sql
        };
        let layout = ensure_layout(
            &self.conn,
            source,
            &only,
            schema,
            current.as_ref(),
            &samples,
            Some(&extra),
        )
        .with_context(|| format!("adding columns to table {table:?}"))?;
        let fills: Vec<Fill> = defaults
            .iter()
            .filter(|(c, v)| {
                *v != Value::Null && {
                    let lake = lake_column(c);
                    layout
                        .columns
                        .iter()
                        .any(|l| l.lake.eq_ignore_ascii_case(&lake))
                }
            })
            .map(|(c, v)| Fill {
                column: c.clone(),
                value: v.clone(),
                upto_seq: *upto_seq,
            })
            .collect();
        layouts.insert(lkey, layout);
        if !fills.is_empty() {
            self.fills
                .entry((key.clone(), table.clone()))
                .or_default()
                .extend(fills);
        }
        Ok(())
    }

    pub fn positions(&self) -> &HashMap<DbKey, (i64, String)> {
        &self.positions
    }

    pub fn active(&self) -> ActiveSegment {
        self.active.clone()
    }

    pub fn conn(&self) -> &Connection {
        &self.conn
    }

    /// Commits `batch` in one transaction. Changes at or below a database's
    /// committed position are dropped first. Every table of the batch needs
    /// its layout in `layouts`. On error nothing was committed and the
    /// whole batch can be retried, also when the COMMIT reached the catalog
    /// before the error: the next attempt reads the positions from the lake
    /// first.
    ///
    /// A snapshot (see [`crate::start_snapshot`]) moves a database's
    /// position in the lake behind the committer's back and increments the
    /// state key `moves`. The transaction reads the state row; when `moves`
    /// changed since the positions were last read, it reads all positions
    /// again and adopts them, and if one of the batch's databases moved the
    /// commit starts over with the new positions. Changes of a database
    /// that was reset in the buffer after the batch was taken are dropped:
    /// they belong to the timeline the snapshot replaces. A snapshot that
    /// commits concurrently with this transaction makes one of the two fail
    /// with a DuckLake conflict (both write `_herdlake.state`); nothing is
    /// lost, the caller retries.
    pub fn commit(&mut self, batch: Batch, layouts: &Layouts) -> Result<CommitOutcome> {
        let keys: BTreeSet<DbKey> = batch.changes.iter().map(|c| c.key.clone()).collect();
        let stale: Vec<DbKey> = keys.iter().filter(|k| batch.is_stale(k)).cloned().collect();
        let mut changes = batch.changes;
        changes.retain(|c| !stale.contains(&c.key));
        // A reset database restarts from a snapshot of its current schema.
        self.fills.retain(|(k, _), _| !stale.contains(k));
        for _ in 0..MOVE_RETRIES {
            if let Some(mut outcome) = self.try_commit(&changes, &keys, layouts)? {
                outcome.stale = stale;
                let positions = &self.positions;
                self.fills.retain(|(k, _), fills| {
                    let at = positions.get(k).map_or(i64::MIN, |p| p.0);
                    fills.retain(|f| f.upto_seq > at);
                    !fills.is_empty()
                });
                return Ok(outcome);
            }
        }
        bail!("read positions kept moving while a batch was committed")
    }

    /// `None` when a position of `keys` moved since it was read; the new
    /// positions are adopted.
    fn try_commit(
        &mut self,
        changes: &[Arc<Decoded>],
        keys: &BTreeSet<DbKey>,
        layouts: &Layouts,
    ) -> Result<Option<CommitOutcome>> {
        let mut steps = CommitSteps::default();
        let step = Instant::now();
        let fresh: Vec<&Decoded> = changes
            .iter()
            .map(|c| &**c)
            .filter(|c| self.positions.get(&c.key).is_none_or(|(s, _)| c.seq > *s))
            .collect();
        if fresh.is_empty() {
            // Nothing new by the positions in memory; they may be stale.
            let moves = read_state(&self.conn)?.get(MOVES).copied().unwrap_or(0);
            if moves != self.moves {
                self.adopt_lake_positions(moves, offsets::Txn::Own)?;
                return Ok(None);
            }
            return Ok(Some(CommitOutcome::default()));
        }
        // The positions the changes were filtered with.
        let used: Vec<(DbKey, Option<(i64, String)>)> = keys
            .iter()
            .map(|k| (k.clone(), self.positions.get(k).cloned()))
            .collect();
        // Derived from the changes themselves, so a position never runs
        // ahead of what is written.
        let mut committed: HashMap<DbKey, (i64, String)> = HashMap::new();
        for c in &fresh {
            let pos = committed
                .entry(c.key.clone())
                .or_insert((c.seq, String::new()));
            if c.seq >= pos.0 {
                *pos = (c.seq, c.nonce.clone());
            }
        }

        let mut groups: BTreeMap<(&str, &str), Vec<&Decoded>> = BTreeMap::new();
        for c in &fresh {
            groups.entry((&c.key.0, &c.table)).or_default().push(c);
        }
        let now = millis_now();
        let mut staged = Vec::with_capacity(groups.len());
        let mut mismatches = 0;
        for (i, ((source, table), changes)) in groups.iter().enumerate() {
            let Some(layout) = layouts.get(&((*source).to_owned(), (*table).to_owned())) else {
                // Removals of rows the lake never had: nothing to write, but
                // they count for the position.
                if changes.iter().all(|c| c.removes()) {
                    continue;
                }
                self.drop_stages(&staged);
                bail!("no layout for table {table:?} of source {source:?}");
            };
            let stage = format!("hl_stage_{i}");
            let counted = self
                .stage(&stage, layout, changes)
                .with_context(|| format!("staging changes of {}", layout.lake));
            staged.push((stage, layout));
            match counted {
                Ok(n) => mismatches += n,
                Err(e) => {
                    self.drop_stages(&staged);
                    return Err(e);
                }
            }
        }
        steps.stage_ms = ms_since(step);

        let step = Instant::now();
        let active = self.active.clone();
        let segment = active.lock();
        steps.lock_ms = ms_since(step);
        let result = self.write(&staged, &committed, &used, *segment, now, &mut steps);
        let batch_no = match result {
            Ok(Some(n)) => n,
            Ok(None) => {
                rollback(&self.conn);
                self.drop_stages(&staged);
                return Ok(None);
            }
            Err(e) => {
                rollback(&self.conn);
                self.drop_stages(&staged);
                // The COMMIT may have reached the catalog before the error:
                // the positions in memory would then let the retry write
                // the batch again. Read them from the lake next time.
                self.moves = i64::MIN;
                return Err(e).context("committing a batch");
            }
        };
        self.stored_segment = Some(*segment);
        drop(segment);
        self.drop_stages(&staged);
        self.last_batch = batch_no;
        self.positions
            .extend(committed.iter().map(|(k, v)| (k.clone(), v.clone())));
        failpoint("after_commit");
        Ok(Some(CommitOutcome {
            batch_no,
            committed,
            mismatches,
            stale: Vec::new(),
            steps,
        }))
    }

    /// Replaces the positions in memory with the lake's, read when the
    /// state key `moves` was `moves`.
    fn adopt_lake_positions(&mut self, moves: i64, txn: offsets::Txn) -> Result<()> {
        self.positions = offsets::read_all(&self.conn, txn)?
            .stored
            .into_iter()
            .map(|(k, s)| (k, (s.seq, s.nonce.unwrap_or_default())))
            .collect();
        self.moves = moves;
        Ok(())
    }

    /// The transaction of [`Committer::try_commit`]; the caller rolls back
    /// on `Ok(None)` and errors.
    fn write(
        &mut self,
        staged: &[(String, &TableLayout)],
        committed: &HashMap<DbKey, (i64, String)>,
        used: &[(DbKey, Option<(i64, String)>)],
        segment: usize,
        now: i64,
        steps: &mut CommitSteps,
    ) -> Result<Option<i64>> {
        let step = Instant::now();
        self.conn.execute_batch("BEGIN")?;
        // One read: the writer token, the batch counter and `moves`.
        let state = read_state(&self.conn)?;
        check_token(state.get("writer").copied(), self.writer)?;
        let moves = state.get(MOVES).copied().unwrap_or(0);
        if moves != self.moves {
            // A snapshot moved a position since the last read. Read in the
            // transaction: a move that commits after this read conflicts
            // with the commit below.
            self.adopt_lake_positions(moves, offsets::Txn::Callers)?;
            if used
                .iter()
                .any(|(k, p)| self.positions.get(k) != p.as_ref())
            {
                return Ok(None);
            }
        }
        // Read, not taken from memory: a COMMIT that failed after the
        // catalog committed leaves the counter here behind the lake.
        let last_batch = state.get("next_batch").copied().unwrap_or(0);
        let batch_no = last_batch.max(self.last_batch) + 1;
        steps.read_ms = ms_since(step);

        let step = Instant::now();
        let mut sql = String::new();
        for (stage, layout) in staged {
            sql += &insert_segment_sql(stage, layout, segment, batch_no, now);
        }
        sql += &offsets::log_insert_sql(batch_no, committed)?;
        sql += &format!("UPDATE lake._herdlake.state SET v = {batch_no} WHERE k = 'next_batch';\n");
        if self.stored_segment != Some(segment) {
            sql += &format!(
                "DELETE FROM lake._herdlake.state WHERE k = 'segment';
                 INSERT INTO lake._herdlake.state VALUES ('segment', {segment});\n"
            );
        }
        self.conn.execute_batch(&sql)?;
        steps.write_ms = ms_since(step);

        if let Some(hook) = self.before_commit.take() {
            hook();
        }
        let started = Instant::now();
        self.conn.execute_batch("COMMIT")?;
        if std::mem::take(&mut self.lose_ack) {
            bail!("the COMMIT acknowledgement was lost (test hook)");
        }
        let ended = Instant::now();
        steps.commit_ms = ms_since(started);
        steps.commit_span = Some((started, ended));
        Ok(Some(batch_no))
    }

    fn drop_stages(&self, staged: &[(String, &TableLayout)]) {
        for (stage, _) in staged {
            let _ = self
                .conn
                .execute_batch(&format!("DROP TABLE IF EXISTS memory.main.{stage}"));
        }
    }

    /// Writes the changes of one table into a memory table shaped like its
    /// segment (see [`crate::pending::stage_rows`]), giving changes
    /// recorded before a column was added the column's default. Returns
    /// the number of mismatched values.
    fn stage(&self, stage: &str, layout: &TableLayout, changes: &[&Decoded]) -> Result<u64> {
        let missing = |c: &Decoded| -> Vec<(String, Value)> {
            if self.fills.is_empty() {
                return Vec::new();
            }
            let Some(fills) = self.fills.get(&(c.key.clone(), c.table.to_string())) else {
                return Vec::new();
            };
            // Recorded before the column existed: SQLite gives the row its
            // default.
            fills
                .iter()
                .filter(|f| {
                    c.seq <= f.upto_seq && !c.cols.iter().any(|n| n.eq_ignore_ascii_case(&f.column))
                })
                .map(|f| (f.column.clone(), f.value.clone()))
                .collect()
        };
        stage_rows(&self.conn, stage, layout, changes, &missing)
    }
}

/// The state rows the commit path uses, by key.
fn read_state(conn: &Connection) -> Result<HashMap<String, i64>> {
    Ok(conn
        .prepare(
            "SELECT k, v FROM lake._herdlake.state WHERE k IN ('writer', 'next_batch', 'segment', 'moves')",
        )?
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
        .collect::<Result<_, _>>()?)
}

fn ms_since(t: Instant) -> f64 {
    t.elapsed().as_secs_f64() * 1000.0
}

/// The rowid of a change of a rowid table (its key is the rowid), NULL for
/// other tables.
pub(crate) fn rowid_of(layout: &TableLayout, pk: &str) -> Result<DbValue> {
    if !layout.rowid {
        return Ok(DbValue::Null);
    }
    Ok(match decode_row(pk)?.as_slice() {
        [Value::Int(r)] => DbValue::BigInt(*r),
        _ => DbValue::Null,
    })
}

/// Converts source rows into the business columns of a layout.
pub(crate) struct ToLake<'a> {
    layout: &'a TableLayout,
    by_name: HashMap<String, usize>,
}

impl<'a> ToLake<'a> {
    pub(crate) fn new(layout: &'a TableLayout) -> Self {
        let by_name = layout
            .columns
            .iter()
            .enumerate()
            .map(|(j, c)| (c.source.to_ascii_lowercase(), j))
            .collect();
        Self { layout, by_name }
    }

    /// One cell per layout column, the `_hl_mismatch` value, and the number
    /// of values that did not fit their column.
    pub(crate) fn convert(
        &self,
        cols: &[String],
        values: &[Value],
    ) -> (Vec<DbValue>, DbValue, u64) {
        let mut cells = vec![DbValue::Null; self.layout.columns.len()];
        let mut misfits = Vec::new();
        for (name, v) in cols.iter().zip(values) {
            match self.by_name.get(&name.to_ascii_lowercase()) {
                Some(&j) => match convert(v, self.layout.columns[j].ty) {
                    Some(cell) => cells[j] = db_value(cell),
                    None => misfits.push((self.layout.columns[j].lake.clone(), v.clone())),
                },
                // The layout lacks the column: keep the value anyway.
                None if *v != Value::Null => misfits.push((lake_column(name), v.clone())),
                None => {}
            }
        }
        if misfits.is_empty() {
            (cells, DbValue::Null, 0)
        } else {
            let n = misfits.len() as u64;
            (cells, DbValue::Text(mismatch_json(&misfits)), n)
        }
    }
}

pub(crate) fn op_code(op: Op) -> &'static str {
    match op {
        Op::Insert => "i",
        Op::Update => "u",
        Op::Delete => "d",
        Op::Recheck => "c",
    }
}

fn db_value(cell: Cell) -> DbValue {
    match cell {
        Cell::Null => DbValue::Null,
        Cell::Int(i) => DbValue::BigInt(i),
        Cell::Double(d) => DbValue::Double(d),
        Cell::Text(s) => DbValue::Text(s),
        Cell::Blob(b) => DbValue::Blob(b),
    }
}

pub(crate) fn quote(ident: &str) -> String {
    format!("\"{}\"", ident.replace('"', "\"\""))
}

fn insert_segment_sql(
    stage: &str,
    layout: &TableLayout,
    segment: usize,
    batch_no: i64,
    now_ms: i64,
) -> String {
    let (target, source): (Vec<String>, Vec<String>) = segment_columns(
        layout,
        &batch_no.to_string(),
        &format!("epoch_ms({now_ms}::BIGINT)"),
    )
    .into_iter()
    .unzip();
    format!(
        "INSERT INTO {} ({}) SELECT {} FROM memory.main.{stage};\n",
        layout.segments[segment],
        target.join(", "),
        source.join(", ")
    )
}
