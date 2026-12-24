//! Folding sealed segments into the change log and the current state.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use anyhow::{Context, Result};
use duckdb::{Connection, params};
use herdlake_core::failpoint;
use herdlake_lake::{Catalog, LockGuard, TableLayout, read_txn};
use tracing::debug;

use crate::commit::{ActiveSegment, Layouts, check_writer, millis_now, quote};
use crate::decode::DbKey;
use crate::offsets::{self, MOVES, positions_sql};
use crate::snapshot::{Progress, parse_tables};

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct FoldReport {
    /// Tables with rows to fold, counted once per segment folded.
    pub tables: usize,
    /// Changes moved into the change logs.
    pub log_rows: u64,
    /// The transactions that committed, one per table and segment.
    pub spans: Vec<FoldSpan>,
}

/// One fold transaction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FoldSpan {
    /// The lake table of the sealed segment.
    pub table: String,
    /// Changes folded.
    pub rows: u64,
    pub span: TxnSpan,
}

/// When a lake transaction began, when its COMMIT statement started (the
/// part where DuckLake writes the catalog and other commits wait) and
/// when it ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TxnSpan {
    pub began: Instant,
    pub commit_started: Instant,
    pub ended: Instant,
}

/// What [`Folder::compact_offsets`] did.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct CompactReport {
    /// Offsets rows written from the position log.
    pub dbs: usize,
    /// Position log rows removed.
    pub log_rows: usize,
    /// How long commits were held off, in milliseconds.
    pub held_ms: f64,
    pub span: Option<TxnSpan>,
}

/// Moves sealed segments into the change log and the current state. Use
/// one folder per lake, on its own connection next to the committer.
pub struct Folder {
    conn: Connection,
    active: ActiveSegment,
    writer: Option<i64>,
    /// See [`Folder::asking`].
    catalog: Option<Arc<Mutex<LockGuard>>>,
    /// Test hook: runs right before the next offsets compaction's COMMIT.
    before_compaction_commit: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    /// Set when swapping in snapshots together hit a conflict: the next
    /// call swaps them in one at a time, so one busy database cannot hold
    /// back the others again and again.
    group_conflict: AtomicBool,
}

/// What [`Folder::finish_snapshots`] did.
#[derive(Debug, Default)]
pub struct FinishReport {
    /// Databases whose snapshot was swapped in.
    pub swapped: Vec<DbKey>,
    /// The generation of each swapped snapshot.
    pub generations: HashMap<DbKey, i64>,
    /// Databases whose swap failed; their snapshot stays `done` and is
    /// tried again on the next call. Messages hold no row contents.
    pub failed: Vec<(DbKey, anyhow::Error)>,
    /// How many finished snapshots wait for a fold or a commit.
    pub waiting: usize,
}

/// A snapshot row with status `done`: source, db, gen, tables, start_seq,
/// progress.
type DoneRow = (String, String, i64, String, i64, String);

/// A finished snapshot that can be swapped in now.
struct Ready {
    source: String,
    db: String,
    generation: i64,
    start_seq: i64,
    progress: Progress,
    targets: Vec<TableLayout>,
}

impl Ready {
    fn swap(&self) -> Swap<'_> {
        Swap {
            source: &self.source,
            db: &self.db,
            generation: self.generation,
            start_seq: self.start_seq,
            progress: &self.progress,
        }
    }
}

/// The memory table [`Folder::swap_many`] joins against.
const SWAPS: &str = "hl_swaps";

struct Swap<'a> {
    source: &'a str,
    db: &'a str,
    generation: i64,
    start_seq: i64,
    progress: &'a Progress,
}

/// The state columns of a layout, in table order.
fn state_columns(layout: &TableLayout) -> Vec<String> {
    let mut cols: Vec<String> = ["_hl_tenant", "_hl_db", "_hl_pk"]
        .map(str::to_owned)
        .to_vec();
    if layout.rowid {
        cols.push("_hl_rowid".to_owned());
    }
    cols.extend(layout.columns.iter().map(|c| quote(&c.lake)));
    cols.extend(["_hl_seq", "_hl_committed_at", "_hl_mismatch"].map(str::to_owned));
    cols
}

/// The newest version per key first, within the segment rows. The batch
/// decides: changes of one database reach the segments in the order they
/// were polled, so a later batch holds the newer change even when its seq
/// is lower (a restored database, or a recreated D1 database, counts seqs
/// again from where its copy was). Within one batch a key's seqs are
/// unique: one poll reads every change once (a recheck takes the poll's
/// newest seq and replaces the key's last change), and the next poll of
/// the batch reads only higher seqs.
const LATEST: &str = "QUALIFY row_number() OVER (PARTITION BY _hl_db, _hl_pk ORDER BY _hl_batch DESC, _hl_seq DESC) = 1";

impl Folder {
    pub fn new(conn: Connection, active: ActiveSegment) -> Self {
        Self {
            conn,
            active,
            writer: None,
            catalog: None,
            before_compaction_commit: Mutex::new(None),
            group_conflict: AtomicBool::new(false),
        }
    }

    /// Test hook: runs `f` after the next offsets compaction wrote its
    /// changes and before its COMMIT.
    #[doc(hidden)]
    pub fn before_next_compaction_commit(&self, f: impl FnOnce() + Send + 'static) {
        *self
            .before_compaction_commit
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some(Box::new(f));
    }

    /// Checks the writer token from [`crate::Committer::claim_writer`] in
    /// every fold and swap transaction: once a newer writer claimed the
    /// lake they fail with [`crate::WriterFenced`] and write nothing.
    pub fn fenced(mut self, token: i64) -> Self {
        self.writer = Some(token);
        self
    }

    /// Asks the catalog on `guard`'s connection which segments have rows,
    /// instead of reading every table.
    pub fn asking(mut self, guard: Arc<Mutex<LockGuard>>) -> Self {
        self.catalog = Some(guard);
        self
    }

    pub fn conn(&self) -> &Connection {
        &self.conn
    }

    /// Folds the segment a crash may have left behind, then seals the
    /// active segment and folds it. Every table that has committed changes
    /// must be in `layouts`. One transaction per table and segment.
    ///
    /// The layouts only name the tables: their columns are read again from
    /// the lake, after the seal for the sealed segment, because the commit
    /// thread may have added a column (and committed values for it) after
    /// the caller copied `layouts`.
    pub fn fold(&self, layouts: &Layouts) -> Result<FoldReport> {
        let current = self.active.index();
        // The leftover is older than anything in the active segment.
        let mut report = self.fold_segment(1 - current, &self.with_rows(1 - current, layouts)?)?;
        let sealed = self.active.seal();
        let second = self.fold_segment(sealed, &self.with_rows(sealed, layouts)?)?;
        report.tables += second.tables;
        report.log_rows += second.log_rows;
        report.spans.extend(second.spans);
        Ok(report)
    }

    /// The tables whose segment `g` may have rows, with the layouts the
    /// lake has now, sorted by lake table. Without a catalog connection
    /// (or when it cannot tell) every table.
    fn with_rows(&self, g: usize, layouts: &Layouts) -> Result<Vec<TableLayout>> {
        let named: Vec<&TableLayout> = match &self.catalog {
            None => layouts.values().collect(),
            Some(catalog) => {
                let tables: Vec<(String, String)> = layouts
                    .values()
                    .map(|l| (l.source.clone(), l.table.clone()))
                    .collect();
                let mut catalog = catalog.lock().unwrap_or_else(|e| e.into_inner());
                match catalog.segments_with_rows(&tables, g) {
                    Ok(found) => layouts
                        .values()
                        .filter(|l| found.contains(&(l.source.clone(), l.table.clone())))
                        .collect(),
                    Err(e) => {
                        debug!(error = %format!("{e:#}"), "looking for segments with rows failed");
                        layouts.values().collect()
                    }
                }
            }
        };
        if named.is_empty() {
            return Ok(Vec::new());
        }
        let catalog = Catalog::new(&self.conn);
        let mut out = read_txn(&self.conn, || {
            named
                .into_iter()
                .map(|l| {
                    let now = catalog.layout(&l.source, &l.table)?;
                    Ok(now.unwrap_or_else(|| l.clone()))
                })
                .collect::<Result<Vec<_>>>()
        })?;
        out.sort_by(|a, b| a.lake.cmp(&b.lake));
        Ok(out)
    }

    /// Swaps in every snapshot that was read completely (status `done`):
    /// one transaction per database covering all its tables. Call it right
    /// after [`Folder::fold`]. A snapshot whose database still has changes
    /// in a segment that were committed before the snapshot started waits
    /// for the next fold.
    ///
    /// For database D, table T, snapshot rows S (gen g), current rows C and
    /// the folded change log L (only changes committed after the snapshot
    /// started, `_hl_batch` above its base batch: a restored database
    /// reuses seqs, so older log rows can carry higher seqs):
    ///
    /// - s in S is kept when no row of L for (D, s._hl_pk) has a higher
    ///   `_hl_seq`; of several s for one key, the newest.
    /// - c in C is kept when it was written by a change of L after
    ///   `start_seq` and no s for its key has a seq at or above its own.
    /// - everything else of D in C is deleted.
    ///
    /// Rows still in the active segment are not consulted: the next fold
    /// applies them on top. In the same transaction one log row per table
    /// marks the reset (op `reset`, pk '', row NULL, `_hl_seq` = start_seq,
    /// `_hl_batch` = the base batch), S of (D, g) is deleted and the
    /// snapshot row is marked finished (inserted anew, so it gets a new
    /// DuckLake row id). A publish pass may already have covered the base
    /// batch; the Iceberg publisher finds the reset row through that
    /// finished row (see `herdlake_lake::iceberg`), so no batch is
    /// allocated here and the swap never touches what commits write.
    ///
    /// Databases are independent: one whose swap fails is reported in
    /// [`FinishReport::failed`] and retried on the next call, and the
    /// others go on. Only failing to read the snapshot rows at all is an
    /// `Err`. A snapshot of some tables (not the whole database) also waits
    /// until the lake committed the database's changes up to `start_seq`
    /// and folded those at or below it: they may have been read before the
    /// snapshot started. Layouts are read from the lake (snapshot pages may
    /// have added tables and columns); `_layouts` is not used. The offset
    /// nonce needs no update:
    /// every commit since the start wrote the nonce of its newest change,
    /// and without one it stays NULL (no restore check until then).
    pub fn finish_snapshots(&self, _layouts: &Layouts) -> Result<FinishReport> {
        let done: Vec<DoneRow> = read_txn(&self.conn, || {
            let rows = self
                .conn
                .prepare(
                    "SELECT source, db, gen, tables, start_seq, progress FROM lake._herdlake.snapshots \
                     WHERE status = 'done' ORDER BY source, db, gen",
                )?
                .query_map([], |r| {
                    Ok((
                        r.get(0)?,
                        r.get(1)?,
                        r.get(2)?,
                        r.get(3)?,
                        r.get(4)?,
                        r.get(5)?,
                    ))
                })?
                .collect::<Result<_, _>>()?;
            Ok(rows)
        })?;
        let mut report = FinishReport::default();
        // Which can be swapped now, all read from one lake snapshot; when a
        // read fails each is read on its own, so one failing database does
        // not hold up the others.
        let checked = read_txn(&self.conn, || self.ready_all(&done))
            .map(|all| all.into_iter().map(Ok).collect::<Vec<_>>())
            .unwrap_or_else(|_| {
                done.iter()
                    .map(|row| self.ready(row, offsets::Txn::Own))
                    .collect()
            });
        let mut ready: Vec<Ready> = Vec::new();
        for (row, checked) in done.iter().zip(checked) {
            match checked {
                Ok(Some(r)) => ready.push(r),
                Ok(None) => report.waiting += 1,
                Err(e) => report.failed.push((
                    (Arc::from(row.0.as_str()), Arc::from(row.1.as_str())),
                    e.context(format!(
                        "swapping in snapshot {} of database {:?}",
                        row.2, row.1
                    )),
                )),
            }
        }
        // The snapshots of one source are swapped in together; if that
        // fails, one at a time.
        let alone = self.group_conflict.swap(false, Ordering::Relaxed);
        while !ready.is_empty() {
            let source = ready[0].source.clone();
            let (group, rest): (Vec<Ready>, Vec<Ready>) =
                ready.into_iter().partition(|r| r.source == source);
            ready = rest;
            if group.len() > 1 && !alone {
                match self.swap_many(&source, &group) {
                    Ok(()) => {
                        for r in group {
                            let key: DbKey =
                                (Arc::from(r.source.as_str()), Arc::from(r.db.as_str()));
                            report.generations.insert(key.clone(), r.generation);
                            report.swapped.push(key);
                        }
                        continue;
                    }
                    // Another writer got there first: again on the next
                    // call, one at a time.
                    Err(e) if crate::ingest::is_conflict(&e) => {
                        self.group_conflict.store(true, Ordering::Relaxed);
                        let text = format!("{e:#}");
                        for r in group {
                            let key: DbKey =
                                (Arc::from(r.source.as_str()), Arc::from(r.db.as_str()));
                            report.failed.push((key, anyhow::anyhow!("{text}")));
                        }
                        continue;
                    }
                    Err(e) => {
                        debug!(error = %format!("{e:#}"), "swapping in snapshots together failed; one at a time");
                    }
                }
            }
            for r in group {
                let key: DbKey = (Arc::from(r.source.as_str()), Arc::from(r.db.as_str()));
                match self.swap(&r.swap(), &r.targets) {
                    Ok(()) => {
                        report.generations.insert(key.clone(), r.generation);
                        report.swapped.push(key);
                    }
                    Err(e) => report.failed.push((
                        key,
                        e.context(format!(
                            "swapping in snapshot {} of database {:?}",
                            r.generation, r.db
                        )),
                    )),
                }
            }
        }
        Ok(report)
    }

    /// [`Folder::ready`] of every row, in the caller's transaction, with
    /// one statement per lake table and segment for all of them.
    fn ready_all(&self, rows: &[DoneRow]) -> Result<Vec<Option<Ready>>> {
        let catalog = Catalog::new(&self.conn);
        let mut layouts: HashMap<(String, String), Option<TableLayout>> = HashMap::new();
        let mut out = Vec::with_capacity(rows.len());
        for (source, db, generation, tables, start_seq, progress) in rows {
            let progress = Progress::parse(progress)?;
            let mut targets = Vec::new();
            for t in parse_tables(tables)? {
                let k = (source.clone(), t);
                if !layouts.contains_key(&k) {
                    let layout = catalog.layout(&k.0, &k.1)?;
                    layouts.insert(k.clone(), layout);
                }
                targets.extend(layouts[&k].clone());
            }
            if !progress.full && !self.caught_up(source, db, *start_seq, offsets::Txn::Callers)? {
                out.push(None);
                continue;
            }
            out.push(Some(Ready {
                source: source.clone(),
                db: db.clone(),
                generation: *generation,
                start_seq: *start_seq,
                progress,
                targets,
            }));
        }
        // Older changes still in a segment: see `has_older_pending`.
        let mut segments: Vec<&str> = out
            .iter()
            .flatten()
            .flat_map(|r| {
                r.targets
                    .iter()
                    .flat_map(|l| l.segments.iter().map(String::as_str))
            })
            .collect();
        segments.sort_unstable();
        segments.dedup();
        // (source, db): a segment belongs to one source.
        let mut waiting: std::collections::HashSet<(String, String)> =
            std::collections::HashSet::new();
        for seg in segments {
            let using: Vec<&Ready> = out
                .iter()
                .flatten()
                .filter(|r| {
                    r.targets
                        .iter()
                        .any(|l| l.segments.iter().any(|s| s == seg))
                })
                .collect();
            let mut values: Vec<duckdb::types::Value> = Vec::new();
            for r in &using {
                values.push(duckdb::types::Value::Text(r.db.clone()));
                values.push(duckdb::types::Value::BigInt(r.progress.base_batch));
                // A whole-database snapshot moved the position to
                // start_seq, so nothing at or below it is committed after
                // its start.
                values.push(duckdb::types::Value::BigInt(if r.progress.full {
                    i64::MIN
                } else {
                    r.start_seq
                }));
            }
            let mut st = self.conn.prepare(&format!(
                "SELECT DISTINCT w.db FROM {seg} AS s JOIN (VALUES {}) AS w(db, base, below) \
                 ON s._hl_db = w.db AND (s._hl_batch <= w.base OR s._hl_seq <= w.below)",
                vec!["(?, ?::BIGINT, ?::BIGINT)"; using.len()].join(", ")
            ))?;
            let found = st
                .query_map(duckdb::params_from_iter(values), |r| r.get::<_, String>(0))?
                .collect::<Result<Vec<_>, _>>()?;
            waiting.extend(found.into_iter().map(|db| (using[0].source.clone(), db)));
        }
        Ok(out
            .into_iter()
            .map(|r| r.filter(|r| !waiting.contains(&(r.source.clone(), r.db.clone()))))
            .collect())
    }

    /// The snapshot of `row` with the lake tables to swap, or `None` while
    /// it must wait for a fold or a commit.
    fn ready(&self, row: &DoneRow, txn: offsets::Txn) -> Result<Option<Ready>> {
        let (source, db, generation, tables, start_seq, progress) = row;
        let progress = Progress::parse(progress)?;
        let mut targets = Vec::new();
        for t in parse_tables(tables)? {
            // Read from the lake, not the caller's layouts: snapshot pages
            // may have added tables and columns.
            // A table without lake tables has nothing to swap.
            targets.extend(Catalog::new(&self.conn).layout(source, &t)?);
        }
        if !progress.full && !self.caught_up(source, db, *start_seq, txn)? {
            return Ok(None);
        }
        // A whole-database snapshot moved the position to start_seq, so
        // nothing at or below it is committed after its start.
        let below = (!progress.full).then_some(*start_seq);
        if self.has_older_pending(db, progress.base_batch, below, &targets)? {
            return Ok(None);
        }
        Ok(Some(Ready {
            source: source.clone(),
            db: db.clone(),
            generation: *generation,
            start_seq: *start_seq,
            progress,
            targets,
        }))
    }

    /// Swaps in the snapshots of `group`, all of `source`, in one
    /// transaction, as [`Folder::swap`] does for one.
    fn swap_many(&self, source: &str, group: &[Ready]) -> Result<()> {
        let conn = &self.conn;
        let now = millis_now();
        // One row per snapshot (`tbl` NULL) and one per lake table of it.
        conn.execute_batch(&format!(
            "CREATE OR REPLACE TABLE memory.main.{SWAPS} \
             (tbl VARCHAR, db VARCHAR, gen BIGINT, start_seq BIGINT, base_batch BIGINT, tenant VARCHAR)"
        ))?;
        let mut tables: Vec<&TableLayout> = Vec::new();
        {
            let mut app = conn.appender(SWAPS)?;
            for r in group {
                let (db, generation, start, base, tenant) = (
                    &r.db,
                    r.generation,
                    r.start_seq,
                    r.progress.base_batch,
                    &r.progress.tenant,
                );
                app.append_row(params![None::<String>, db, generation, start, base, tenant])?;
                for t in &r.targets {
                    app.append_row(params![t.lake, db, generation, start, base, tenant])?;
                    if !tables.iter().any(|x| x.lake == t.lake) {
                        tables.push(t);
                    }
                }
            }
            app.flush()?;
        }
        conn.execute_batch("BEGIN")?;
        let run = || -> Result<()> {
            check_writer(conn, self.writer)?;
            for layout in &tables {
                let (lake, log, snap) = (&layout.lake, &layout.log, &layout.snap);
                let cols = state_columns(layout);
                let source_cols: Vec<String> = cols.iter().map(|c| format!("s.{c}")).collect();
                let (cols, source_cols) = (cols.join(", "), source_cols.join(", "));
                conn.execute(
                    &format!(
                        "DELETE FROM {lake} AS c USING memory.main.{SWAPS} AS w \
                         WHERE w.tbl = $1 AND c._hl_db = w.db AND NOT (c._hl_seq > w.start_seq \
                         AND EXISTS (SELECT 1 FROM {log} AS l WHERE l._hl_db = w.db AND l.pk = c._hl_pk \
                           AND l._hl_seq = c._hl_seq AND l._hl_batch > w.base_batch) \
                         AND NOT EXISTS (SELECT 1 FROM {snap} AS s WHERE s._hl_db = w.db AND s._hl_gen = w.gen \
                           AND s._hl_pk = c._hl_pk AND s._hl_seq >= c._hl_seq))"
                    ),
                    params![lake],
                )?;
                conn.execute(
                    &format!(
                        "INSERT INTO {lake} ({cols}) SELECT {source_cols} FROM {snap} AS s \
                         JOIN memory.main.{SWAPS} AS w ON w.tbl = $1 AND s._hl_db = w.db AND s._hl_gen = w.gen \
                         WHERE NOT EXISTS (SELECT 1 FROM {log} AS l WHERE l._hl_db = s._hl_db AND l.pk = s._hl_pk \
                           AND l._hl_seq > s._hl_seq AND l._hl_batch > w.base_batch) \
                         QUALIFY row_number() OVER (PARTITION BY s._hl_db, s._hl_pk ORDER BY s._hl_seq DESC) = 1"
                    ),
                    params![lake],
                )?;
                conn.execute(
                    &format!(
                        "INSERT INTO {log} (_hl_tenant, _hl_db, _hl_seq, _hl_batch, op, pk, cols, \"row\", \
                         schema_ver, ts, _hl_committed_at) \
                         SELECT tenant, db, start_seq, base_batch, 'reset', '', NULL, NULL, NULL, \
                         epoch_ms($2::BIGINT), epoch_ms($2::BIGINT) FROM memory.main.{SWAPS} WHERE tbl = $1"
                    ),
                    params![lake, now],
                )?;
                conn.execute(
                    &format!(
                        "DELETE FROM {snap} AS s USING memory.main.{SWAPS} AS w \
                         WHERE w.tbl = $1 AND s._hl_db = w.db AND s._hl_gen = w.gen"
                    ),
                    params![lake],
                )?;
            }
            // Inserted anew, not updated; see `Folder::swap`.
            let n = conn.execute(
                &format!(
                    "INSERT INTO lake._herdlake.snapshots (source, db, gen, tables, start_seq, progress, status) \
                     SELECT x.source, x.db, x.gen, x.tables, x.start_seq, x.progress, 'finished' \
                     FROM lake._herdlake.snapshots AS x JOIN memory.main.{SWAPS} AS w \
                       ON w.tbl IS NULL AND x.db = w.db AND x.gen = w.gen \
                     WHERE x.source = $1 AND x.status = 'done'"
                ),
                params![source],
            )?;
            let deleted = conn.execute(
                &format!(
                    "DELETE FROM lake._herdlake.snapshots AS x USING memory.main.{SWAPS} AS w \
                     WHERE w.tbl IS NULL AND x.db = w.db AND x.gen = w.gen \
                       AND x.source = $1 AND x.status = 'done'"
                ),
                params![source],
            )?;
            if n != group.len() || deleted != group.len() {
                anyhow::bail!("a snapshot row changed while it was swapped in");
            }
            failpoint("before_snapshot_swap");
            self.commit_between_commits()?;
            Ok(())
        };
        let done = run();
        if done.is_err() {
            let _ = conn.execute_batch("ROLLBACK");
        }
        let _ = conn.execute_batch(&format!("DROP TABLE IF EXISTS memory.main.{SWAPS}"));
        done
    }

    /// Whether the lake committed every change of `db` up to `start_seq`. A
    /// snapshot of some tables leaves the read position alone, so changes
    /// read before it started may still be buffered; committed and folded
    /// after the swap they would lay older rows over it.
    fn caught_up(&self, source: &str, db: &str, start_seq: i64, txn: offsets::Txn) -> Result<bool> {
        let stored = offsets::read_one(&self.conn, source, db, txn)?;
        Ok(stored.is_some_and(|s| s.seq >= start_seq))
    }

    /// Folds the position log into the offsets rows (see
    /// [`crate::offsets`]): every database the log moved gets its offsets
    /// row rewritten with its newest entry, and the log rows read are
    /// removed. Run it on the folding thread, about once a minute.
    ///
    /// The log is read before the transaction; the transaction runs while
    /// holding the active segment, so no commit appends to the log at the
    /// same time (DuckLake would make the two conflict). A snapshot start
    /// or locator adoption after the read changes `moves`, and the
    /// compaction is skipped until the next call.
    pub fn compact_offsets(&self) -> Result<CompactReport> {
        let conn = &self.conn;
        let moves_of = |conn: &Connection| -> Result<i64> {
            match conn.query_row(
                "SELECT v FROM lake._herdlake.state WHERE k = ?",
                params![MOVES],
                |r| r.get::<_, i64>(0),
            ) {
                Ok(v) => Ok(v),
                Err(duckdb::Error::QueryReturnedNoRows) => Ok(0),
                Err(e) => Err(e.into()),
            }
        };
        let (moves, positions) = read_txn(conn, || {
            Ok((
                moves_of(conn)?,
                offsets::read_all(conn, offsets::Txn::Callers)?,
            ))
        })?;
        let Some(upto) = positions.log_upto else {
            return Ok(CompactReport::default());
        };
        conn.execute_batch(
            "CREATE OR REPLACE TABLE memory.main.hl_offsets \
             (source VARCHAR, db VARCHAR, seq BIGINT, nonce VARCHAR, locator VARCHAR, batch BIGINT)",
        )?;
        {
            let mut app = conn.appender("hl_offsets")?;
            for k in &positions.from_log {
                let s = &positions.stored[k];
                app.append_row(params![
                    k.0.as_ref(),
                    k.1.as_ref(),
                    s.seq,
                    s.nonce,
                    s.locator,
                    s.batch
                ])?;
            }
            app.flush()?;
        }
        let segment = self.active.lock();
        let held = Instant::now();
        let run = || -> Result<Option<TxnSpan>> {
            let began = Instant::now();
            conn.execute_batch("BEGIN")?;
            check_writer(conn, self.writer)?;
            if moves_of(conn)? != moves {
                return Ok(None);
            }
            conn.execute_batch(&format!(
                "DELETE FROM lake._herdlake.offsets AS o USING memory.main.hl_offsets AS b \
                   WHERE o.source = b.source AND o.db = b.db;
                 INSERT INTO lake._herdlake.offsets (source, db, seq, nonce, locator, batch) \
                   SELECT source, db, seq, nonce, locator, batch FROM memory.main.hl_offsets;
                 DELETE FROM lake._herdlake.offset_log WHERE batch <= {upto};"
            ))?;
            failpoint("mid_offset_compaction");
            let hook = self
                .before_compaction_commit
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .take();
            if let Some(hook) = hook {
                hook();
            }
            let commit_started = Instant::now();
            conn.execute_batch("COMMIT")?;
            Ok(Some(TxnSpan {
                began,
                commit_started,
                ended: Instant::now(),
            }))
        };
        let done = run();
        if !matches!(done, Ok(Some(_))) {
            let _ = conn.execute_batch("ROLLBACK");
        }
        let held_ms = held.elapsed().as_secs_f64() * 1000.0;
        drop(segment);
        let _ = conn.execute_batch("DROP TABLE IF EXISTS memory.main.hl_offsets");
        Ok(match done? {
            Some(span) => CompactReport {
                dbs: positions.from_log.len(),
                log_rows: positions.log_rows,
                held_ms,
                span: Some(span),
            },
            None => CompactReport {
                held_ms,
                ..CompactReport::default()
            },
        })
    }

    /// Whether a segment holds changes of `db` committed by `base_batch` or
    /// earlier, or at or below `start_seq` when given (a snapshot of some
    /// tables). Folding them after the swap would lay older rows over it.
    fn has_older_pending(
        &self,
        db: &str,
        base_batch: i64,
        start_seq: Option<i64>,
        layouts: &[TableLayout],
    ) -> Result<bool> {
        for layout in layouts {
            for seg in &layout.segments {
                let n: i64 = self.conn.query_row(
                    &format!(
                        "SELECT count(*) FROM {seg} WHERE _hl_db = ? AND (_hl_batch <= ? OR _hl_seq <= ?)"
                    ),
                    params![db, base_batch, start_seq.unwrap_or(i64::MIN)],
                    |r| r.get(0),
                )?;
                if n > 0 {
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }

    fn swap(&self, s: &Swap<'_>, layouts: &[TableLayout]) -> Result<()> {
        let conn = &self.conn;
        let (db, generation, start, base) =
            (s.db, s.generation, s.start_seq, s.progress.base_batch);
        let now = millis_now();
        conn.execute_batch("BEGIN")?;
        let run = || -> Result<()> {
            check_writer(conn, self.writer)?;
            for layout in layouts {
                let (lake, log, snap) = (&layout.lake, &layout.log, &layout.snap);
                let cols = state_columns(layout).join(", ");
                conn.execute(
                    &format!(
                        "DELETE FROM {lake} AS c WHERE c._hl_db = $1 AND NOT (c._hl_seq > $2 \
                         AND EXISTS (SELECT 1 FROM {log} AS l WHERE l._hl_db = $1 AND l.pk = c._hl_pk \
                           AND l._hl_seq = c._hl_seq AND l._hl_batch > $3) \
                         AND NOT EXISTS (SELECT 1 FROM {snap} AS s WHERE s._hl_db = $1 AND s._hl_gen = $4 \
                           AND s._hl_pk = c._hl_pk AND s._hl_seq >= c._hl_seq))"
                    ),
                    params![db, start, base, generation],
                )?;
                conn.execute(
                    &format!(
                        "INSERT INTO {lake} ({cols}) SELECT {cols} FROM {snap} AS s \
                         WHERE s._hl_db = $1 AND s._hl_gen = $2 \
                         AND NOT EXISTS (SELECT 1 FROM {log} AS l WHERE l._hl_db = $1 AND l.pk = s._hl_pk \
                           AND l._hl_seq > s._hl_seq AND l._hl_batch > $3) \
                         QUALIFY row_number() OVER (PARTITION BY s._hl_pk ORDER BY s._hl_seq DESC) = 1"
                    ),
                    params![db, generation, base],
                )?;
                conn.execute(
                    &format!(
                        "INSERT INTO {log} (_hl_tenant, _hl_db, _hl_seq, _hl_batch, op, pk, cols, \"row\", \
                         schema_ver, ts, _hl_committed_at) \
                         VALUES ($1, $2, $3, $4, 'reset', '', NULL, NULL, NULL, epoch_ms($5::BIGINT), epoch_ms($5::BIGINT))"
                    ),
                    params![s.progress.tenant, db, start, base, now],
                )?;
                conn.execute(
                    &format!("DELETE FROM {snap} WHERE _hl_db = $1 AND _hl_gen = $2"),
                    params![db, generation],
                )?;
            }
            // Inserted anew, not updated: an UPDATE keeps the DuckLake row
            // id, and the Iceberg publisher finds the snapshots swapped in
            // since its last read by row id (see `herdlake_lake::iceberg`).
            let n = conn.execute(
                "INSERT INTO lake._herdlake.snapshots (source, db, gen, tables, start_seq, progress, status) \
                 SELECT source, db, gen, tables, start_seq, progress, 'finished' \
                 FROM lake._herdlake.snapshots \
                 WHERE source = $1 AND db = $2 AND gen = $3 AND status = 'done'",
                params![s.source, db, generation],
            )?;
            let deleted = conn.execute(
                "DELETE FROM lake._herdlake.snapshots \
                 WHERE source = $1 AND db = $2 AND gen = $3 AND status = 'done'",
                params![s.source, db, generation],
            )?;
            if n != 1 || deleted != 1 {
                anyhow::bail!("the snapshot row changed while it was swapped in");
            }
            failpoint("before_snapshot_swap");
            self.commit_between_commits()?;
            Ok(())
        };
        let done = run();
        if done.is_err() {
            let _ = conn.execute_batch("ROLLBACK");
        }
        done
    }

    /// Runs COMMIT while holding the active segment, so it never runs at
    /// the same time as a commit's COMMIT. Two DuckLake commits at once
    /// race for the next snapshot id in the catalog; the loser waits for
    /// the winner, fails and starts over (measured: a commit that ran into
    /// a fold's COMMIT took about 300 ms instead of 20). Waiting here for
    /// the commit to end costs the fold less, and the commit waits at most
    /// for one fold COMMIT. Returns when the COMMIT started.
    fn commit_between_commits(&self) -> Result<Instant> {
        let _segment = self.active.lock();
        let started = Instant::now();
        self.conn.execute_batch("COMMIT")?;
        Ok(started)
    }

    fn fold_segment(&self, g: usize, layouts: &[TableLayout]) -> Result<FoldReport> {
        let mut report = FoldReport::default();
        for layout in layouts {
            let sealed = &layout.segments[g];
            let rows = self
                .copy_segment(sealed)
                .with_context(|| format!("reading {sealed}"))?;
            if rows == 0 {
                continue;
            }
            let span = self
                .fold_table(layout, sealed)
                .with_context(|| format!("folding {sealed}"))?;
            report.spans.push(FoldSpan {
                table: layout.lake.clone(),
                rows: rows as u64,
                span,
            });
            report.tables += 1;
            report.log_rows += rows as u64;
        }
        Ok(report)
    }

    /// Copies a sealed segment to memory for [`Folder::fold_table`] and
    /// returns its rows. It receives no writes, so copying it before the
    /// transaction of the fold is safe and keeps that one short.
    fn copy_segment(&self, sealed: &str) -> Result<i64> {
        let copy = || -> Result<i64> {
            self.conn.execute_batch(&format!(
                "BEGIN;
                 CREATE OR REPLACE TABLE memory.main.hl_fold AS SELECT * FROM {sealed};
                 CREATE OR REPLACE TABLE memory.main.hl_fold_latest AS
                   SELECT * FROM memory.main.hl_fold {LATEST};"
            ))?;
            let rows =
                self.conn
                    .query_row("SELECT count(*) FROM memory.main.hl_fold", [], |r| r.get(0))?;
            self.conn.execute_batch("COMMIT")?;
            Ok(rows)
        };
        let copied = copy();
        if copied.is_err() {
            let _ = self.conn.execute_batch("ROLLBACK");
        }
        copied
    }

    /// Folds the segment [`Folder::copy_segment`] copied.
    fn fold_table(&self, layout: &TableLayout, sealed: &str) -> Result<TxnSpan> {
        let cols = state_columns(layout).join(", ");
        let log = &layout.log;
        let lake = &layout.lake;
        let steps = [
            format!(
                "INSERT INTO {log} ({LOG_COLUMNS}) {}",
                log_rows_sql("memory.main.hl_fold")
            ),
            // DuckLake has no MERGE that fits here; delete then insert.
            format!(
                "DELETE FROM {lake} AS c USING memory.main.hl_fold_latest AS b \
                 WHERE c._hl_db = b._hl_db AND c._hl_pk = b._hl_pk"
            ),
            format!(
                "INSERT INTO {lake} ({cols}) SELECT {cols} FROM memory.main.hl_fold_latest \
                 WHERE _hl_row IS NOT NULL"
            ),
        ];
        let run = || -> Result<TxnSpan> {
            let began = Instant::now();
            self.conn.execute_batch("BEGIN")?;
            check_writer(&self.conn, self.writer)?;
            for step in &steps {
                self.conn.execute_batch(step)?;
            }
            failpoint("mid_fold");
            self.conn.execute_batch(&format!("DELETE FROM {sealed}"))?;
            let commit_started = self.commit_between_commits()?;
            Ok(TxnSpan {
                began,
                commit_started,
                ended: Instant::now(),
            })
        };
        let done = run();
        if done.is_err() {
            let _ = self.conn.execute_batch("ROLLBACK");
        }
        // One transaction for both drops; a failed one must not leave it
        // open for the next user of the connection.
        if self
            .conn
            .execute_batch(
                "BEGIN; DROP TABLE IF EXISTS memory.main.hl_fold; \
                 DROP TABLE IF EXISTS memory.main.hl_fold_latest; COMMIT;",
            )
            .is_err()
        {
            let _ = self.conn.execute_batch("ROLLBACK");
        }
        done
    }
}

/// The columns of a change log table, in table order.
const LOG_COLUMNS: &str = "_hl_tenant, _hl_db, _hl_seq, _hl_batch, op, pk, cols, \"row\", schema_ver, ts, _hl_committed_at";

/// The rows of a segment-shaped table `from` as change log rows: the
/// columns of [`LOG_COLUMNS`], in order and under their names.
fn log_rows_sql(from: &str) -> String {
    log_rows_with_batch_sql(from, "_hl_batch")
}

/// [`log_rows_sql`] with `batch` as the expression for `_hl_batch`.
fn log_rows_with_batch_sql(from: &str, batch: &str) -> String {
    format!(
        "SELECT _hl_tenant, _hl_db, _hl_seq, {batch} AS _hl_batch, _hl_op AS op, _hl_pk AS pk, _hl_cols AS cols, \
         _hl_row AS \"row\", _hl_schema_ver AS schema_ver, _hl_ts AS ts, _hl_committed_at FROM {from}"
    )
}

/// The current state with the newest version of each key from the segment
/// tables and from `extra` (already filtered) laid over the state table.
/// `out` are the output columns.
fn state_sql(layout: &TableLayout, extra: Option<&str>, out: &str) -> String {
    let cols = state_columns(layout).join(", ");
    let [seg0, seg1] = &layout.segments;
    let mut unfolded = format!(
        "SELECT {cols}, _hl_row, _hl_batch FROM {seg0}
             UNION ALL SELECT {cols}, _hl_row, _hl_batch FROM {seg1}"
    );
    let mut with = String::new();
    if let Some(extra) = extra {
        with = format!("hl_pos AS MATERIALIZED ({}),\n", positions_sql());
        unfolded += &format!("\n             UNION ALL {extra}");
    }
    format!(
        "WITH {with}hl_unfolded AS MATERIALIZED (
           SELECT * FROM (
             {unfolded}
           ) {LATEST})
         SELECT {out} FROM {} AS c
         WHERE NOT EXISTS (SELECT 1 FROM hl_unfolded AS p WHERE p._hl_db = c._hl_db AND p._hl_pk = c._hl_pk)
         UNION ALL SELECT {out} FROM hl_unfolded WHERE _hl_row IS NOT NULL",
        layout.lake
    )
}

/// The condition that keeps a row `b` of a pending table of `layout`: its
/// change is above its database's committed position in `hl_pos`, the
/// rule the commit path drops changes by.
fn uncommitted(layout: &TableLayout) -> String {
    format!(
        "NOT EXISTS (SELECT 1 FROM hl_pos AS o WHERE o.source = '{}' AND o.db = b._hl_db \
         AND o.seq >= b._hl_seq)",
        layout.source.replace('\'', "''")
    )
}

/// The current state of a table as readers see it: the state table, with
/// the newest unfolded version of each key from both segments laid over it.
/// Columns are those of the state table.
pub fn current_sql(layout: &TableLayout) -> String {
    state_sql(layout, None, &state_columns(layout).join(", "))
}

/// [`current_sql`] with a third source of newer versions: the rows of
/// table `pending` (written by [`crate::write_pending`]) whose changes are
/// not committed yet by the positions read in the same lake snapshot
/// ([`crate::positions_sql`]). Columns are those of the state table
/// without `_hl_pk`; rows from `pending` have a NULL `_hl_committed_at`.
/// `None` stands for a pending table without rows and saves reading the
/// positions.
pub fn merged_state_sql(layout: &TableLayout, pending: Option<&str>) -> String {
    let cols = state_columns(layout).join(", ");
    let out: Vec<String> = state_columns(layout)
        .into_iter()
        .filter(|c| c != "_hl_pk")
        .collect();
    let extra = pending.map(|pending| {
        format!(
            "SELECT {cols}, _hl_row, _hl_batch FROM {pending} AS b WHERE {}",
            uncommitted(layout)
        )
    });
    state_sql(layout, extra.as_deref(), &out.join(", "))
}

/// The change log of a table as readers see it: the log table, the rows of
/// both segments, and the rows of table `pending` whose changes are not
/// committed yet (as in [`merged_state_sql`]). Columns are those of the
/// change log table; rows from `pending` have a NULL `_hl_batch` (the
/// sort sentinel of the pending table stays internal) and a NULL
/// `_hl_committed_at`. `None` as in [`merged_state_sql`].
pub fn merged_changes_sql(layout: &TableLayout, pending: Option<&str>) -> String {
    let [seg0, seg1] = &layout.segments;
    let committed = format!(
        "SELECT {LOG_COLUMNS} FROM {}
         UNION ALL {}
         UNION ALL {}",
        layout.log,
        log_rows_sql(seg0),
        log_rows_sql(seg1),
    );
    let Some(pending) = pending else {
        return committed;
    };
    format!(
        "WITH hl_pos AS MATERIALIZED ({})
         {committed}
         UNION ALL SELECT * FROM ({}) AS b WHERE {}",
        positions_sql(),
        log_rows_with_batch_sql(pending, "NULL::BIGINT"),
        uncommitted(layout)
    )
}
