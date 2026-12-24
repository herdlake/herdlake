//! Background maintenance of the lake: flushing inlined rows to Parquet,
//! rewriting files with deleted rows, partitioning large tables, merging
//! small files and expiring old snapshots.
//!
//! Only the state tables and change logs of source tables are maintained
//! in full. The segment tables and the snapshot stage of a source table
//! are emptied by every fold or swap, so they are never rewritten for
//! layout, partitioned or merged; the dead rows they leave in the catalog
//! are purged from the segment commits are not writing to and from the
//! stages of sources without an unfinished snapshot (see
//! [`Maintenance::run_once`]). The tables in schema `_herdlake` are never
//! flushed or rewritten: the commit path relies on the conflicts DuckLake
//! reports for their inlined rows. Their dead rows go when snapshots
//! expire, which is why the default retention is short (1 hour).
//!
//! With `changes_retention_days` set, change log rows committed before
//! the cutoff are deleted once an hour (see [`Maintenance::run_once`]);
//! the files they leave behind go through the usual flush and rewrite
//! rules.
//!
//! Every round also drops the PostgreSQL statistics of
//! `_ducklake_end_snapshot` in the catalog's inlined data tables (see
//! [`untrack_end_snapshot`]).
//!
//! Failures never stop a round: each table's error is recorded in the
//! report and the next round tries again.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use duckdb::Connection;
use herdlake_core::config::{LakeSection, MaintenanceSection};

use crate::layout::{check_source, raw_names};
use crate::open::{Role, open_lake, pg_conninfo, sql_str};
use crate::registry::LockGuard;

/// A large table is rewritten whole only when one of its partitions holds
/// this many times `max_files_per_bucket` files.
const LARGE_CROWD_FACTOR: i64 = 4;

/// Tables with more live rows are never rewritten whole: on remote storage
/// that takes minutes (about 30 s per million rows on R2).
const MAX_WHOLE_REWRITE_ROWS: i64 = 20_000_000;

/// The delete threshold of a whole-table rewrite: every file with at least
/// one deleted row.
const ANY_DELETE: f64 = 1e-9;

/// The `_herdlake` tables `herdlake purge` deletes rows of a database from.
const PURGED_INTERNAL: [&str; 4] = ["offsets", "offset_log", "snapshots", "schema_pending"];

/// Error messages kept in a report are cut to this many characters.
const ERROR_CHARS: usize = 300;

/// How often change log rows past `changes_retention_days` are deleted.
const RETENTION_EVERY: Duration = Duration::from_secs(3600);

/// Shortens [`RETENTION_EVERY`], in milliseconds, read when a
/// [`Maintenance`] is created. Debug builds only.
#[cfg(debug_assertions)]
const TEST_RETENTION_ENV: &str = "HERDLAKE_TEST_RETENTION_INTERVAL_MS";

fn retention_every() -> Duration {
    #[cfg(debug_assertions)]
    if let Some(ms) = std::env::var(TEST_RETENTION_ENV)
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
    {
        return Duration::from_millis(ms.max(1));
    }
    RETENTION_EVERY
}

#[derive(Debug, Clone, Default)]
pub struct MaintenanceReport {
    /// Tables whose inlined rows were written to Parquet, as
    /// `schema.table`.
    pub flushed: Vec<String>,
    /// Tables whose files with deleted rows were rewritten; `true` for a
    /// whole-table rewrite (every file with a deleted row) because a
    /// partition held too many files.
    pub rewritten: Vec<(String, bool)>,
    /// Tables that became partitioned.
    pub partitioned: Vec<String>,
    /// Whether old snapshots were expired and their files deleted.
    pub expired: bool,
    /// Change log rows deleted because they were committed more than
    /// `changes_retention_days` ago.
    pub retention_deleted: u64,
    /// What failed, one entry per table or step; retried next round.
    pub errors: Vec<String>,
    /// Work is left for the next round although nothing in the lake
    /// changed: something failed or was put off.
    pub incomplete: bool,
    /// Wall time of the round.
    pub ms: f64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    State,
    Log,
    /// Segment table 0 or 1.
    Segment(usize),
    /// The snapshot stage.
    Stage,
}

/// What a round learns once from `_herdlake` about who writes to the
/// hidden tables. `None` when it cannot be read: no purge then.
struct Writers {
    /// The segment commits write to: the one stored by the last commit,
    /// 0 before any.
    active_segment: Option<usize>,
    /// Sources (lower case) with a `requested`, `running` or `done`
    /// snapshot (a `done` one waits for its swap, which reads the stage).
    busy_sources: Option<BTreeSet<String>>,
}

/// Whether to rewrite every file with a deleted row of a table.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Whole {
    No,
    Yes {
        large: bool,
    },
    /// Crowded, but too large to rewrite whole.
    TooLarge,
}

/// The whole-table rewrite rule. A table of at most `partition_rows` rows
/// is rewritten when one partition holds more than `max_files_per_bucket`
/// files; a larger one only past [`LARGE_CROWD_FACTOR`] times that, and
/// only if no other large table was rewritten this round
/// (`large_taken`). Never above [`MAX_WHOLE_REWRITE_ROWS`] rows. Only
/// files with deleted rows are rewritten, so a table without any is left
/// to the merge.
fn whole_rewrite(stats: &Stats, cfg: &MaintenanceSection, large_taken: bool) -> Whole {
    let max_files = i64::try_from(cfg.max_files_per_bucket).unwrap_or(i64::MAX);
    let partition_rows = i64::try_from(cfg.partition_rows).unwrap_or(i64::MAX);
    if stats.delete_files == 0 {
        return Whole::No;
    }
    let large = stats.rows > partition_rows;
    let limit = if large {
        max_files.saturating_mul(LARGE_CROWD_FACTOR)
    } else {
        max_files
    };
    if stats.max_files_per_partition <= limit {
        return Whole::No;
    }
    if stats.rows > MAX_WHOLE_REWRITE_ROWS {
        return Whole::TooLarge;
    }
    if large && large_taken {
        return Whole::No;
    }
    Whole::Yes { large }
}

/// How often snapshots expire: a sixth of the retention, between one
/// minute and one hour.
fn expire_every(retention_s: u64) -> Duration {
    Duration::from_secs((retention_s / 6).clamp(60, 3600))
}

/// What the catalog says about one table.
#[derive(Debug, Default)]
struct Stats {
    /// Rows in the inlined data tables, live and dead, plus inlined deletes.
    inlined: i64,
    /// Live inlined rows.
    inlined_live: i64,
    /// Live rows, counting files, deletes and inlined rows.
    rows: i64,
    delete_files: i64,
    /// Live data files.
    files: i64,
    max_files_per_partition: i64,
    partitioned: bool,
}

/// Runs maintenance rounds on its own lake connection
/// ([`Role::Background`]) and reads the DuckLake catalog tables directly.
pub struct Maintenance {
    conn: Connection,
    /// The connection's `memory_limit`, set again after a cache trim.
    memory_limit: String,
    pg: CatalogPg,
    cfg: MaintenanceSection,
    last_expire: Mutex<Option<Instant>>,
    retention_every: Duration,
    /// When the change log retention last ran through.
    last_retention: Mutex<Option<Instant>>,
    /// Live data files per table id at the end of the last round.
    last_files: Mutex<HashMap<i64, i64>>,
    /// Set when the process stops, see [`Maintenance::until`].
    stop: Arc<AtomicBool>,
    /// See [`Maintenance::until_deadline`].
    deadline: Option<Instant>,
}

impl Maintenance {
    pub fn new(lake: &LakeSection, cfg: &MaintenanceSection) -> Result<Self> {
        let conn = open_lake(lake, Role::Background)?;
        let memory_limit = crate::open::role_memory_limit(lake, Role::Background);
        let conninfo = pg_conninfo(&lake.catalog).to_owned();
        Ok(Self {
            conn,
            memory_limit,
            pg: CatalogPg::Own {
                conninfo,
                slot: Mutex::new(None),
            },
            cfg: cfg.clone(),
            last_expire: Mutex::new(None),
            retention_every: retention_every(),
            last_retention: Mutex::new(None),
            last_files: Mutex::new(HashMap::new()),
            stop: Arc::default(),
            deadline: None,
        })
    }

    /// Reads and writes the catalog on the writer lock's connection, one
    /// statement at a time, instead of a connection of its own.
    pub fn on_lock(mut self, guard: Arc<Mutex<LockGuard>>) -> Self {
        self.pg = CatalogPg::Lock(guard);
        self
    }

    /// Rounds and counts end early, between two tables, once `stop` is
    /// set; what is left counts as incomplete.
    pub fn until(mut self, stop: Arc<AtomicBool>) -> Self {
        self.stop = stop;
        self
    }

    /// Rounds and counts end early at `deadline` instead, whatever the
    /// flag of [`Maintenance::until`] says: for the round of a stop, which
    /// runs after that flag is set.
    pub fn until_deadline(&mut self, deadline: Instant) {
        self.stop = Arc::default();
        self.deadline = Some(deadline);
    }

    fn stopped(&self) -> bool {
        self.stop.load(Ordering::SeqCst) || self.deadline.is_some_and(|d| Instant::now() >= d)
    }

    /// One round over `tables`, given as (source, source table).
    ///
    /// State tables and change logs: flushed once they hold `flush_rows`
    /// inlined rows (inlined deletes count); after a flush, files with at
    /// least `rewrite_delete_ratio` deleted rows are rewritten; a crowded
    /// table rewrites every file with a deleted row (see [`whole_rewrite`]:
    /// more than `max_files_per_bucket` files in one partition, for tables
    /// over `partition_rows` rows more than 4 times that, one such table
    /// per round, never above 20 million rows, which only adds a warning
    /// to `errors`); tables over `partition_rows` rows become partitioned
    /// by `bucket(buckets, _hl_tenant)` (logs also by `day(ts)`); small
    /// files are merged when the table changed. Segment tables and
    /// snapshot stages are only purged of dead inlined rows (flushed, then
    /// the fully deleted file is dropped) once those reach `flush_rows`,
    /// and only the segment commits are not writing to (`_herdlake.state`
    /// key `segment`, see [`Maintenance::run_once_with`]) and the stages of
    /// sources without a `requested`, `running` or `done` snapshot.
    /// Snapshots older than `snapshot_retention_s` expire, and files no snapshot needs are deleted, every sixth of the
    /// retention (between 1 minute and 1 hour).
    ///
    /// With `changes_retention_days` set, the change logs of `tables` lose
    /// their rows committed before the cutoff once an hour, before the
    /// tables are maintained (see [`Maintenance::retention`]).
    ///
    /// Caller contract: run it on the thread that folds and swaps
    /// snapshots, right after the fold, so maintenance never races a fold
    /// or swap on the same tables (commits and snapshot pages run
    /// concurrently and only write hidden and `_herdlake` tables). Log an
    /// `Err` and the report's `errors`, and go on: never propagate them.
    /// `Err` only means the catalog could not be reached; everything else
    /// ends up in [`MaintenanceReport::errors`] and is retried next round.
    pub fn run_once(&self, tables: &[(String, String)]) -> Result<MaintenanceReport> {
        self.run_once_with(tables, None)
    }

    /// [`Maintenance::run_once`] with the segment commits write to as the
    /// committer holds it in memory. The stored one (`_herdlake.state` key
    /// `segment`) lags after every seal until the next commit, so callers
    /// that share the committer's active segment pass it here; `None`
    /// falls back to the stored one.
    pub fn run_once_with(
        &self,
        tables: &[(String, String)],
        active_segment: Option<usize>,
    ) -> Result<MaintenanceReport> {
        self.round(tables, active_segment, true)
    }

    /// The part of a round that is due by the clock alone, for a lake that
    /// has not changed since a complete round: the change log retention
    /// and the expiry of snapshots.
    pub fn run_timed(&self, tables: &[(String, String)]) -> Result<MaintenanceReport> {
        self.round(tables, None, false)
    }

    fn round(
        &self,
        tables: &[(String, String)],
        active_segment: Option<usize>,
        changed: bool,
    ) -> Result<MaintenanceReport> {
        let start = Instant::now();
        let mut report = MaintenanceReport::default();
        let pg = &self.pg;
        if self.stopped() {
            report.incomplete = true;
            return Ok(report);
        }
        if changed {
            if let Err(e) = untrack_end_snapshot(pg, &|| self.stopped()) {
                report
                    .errors
                    .push(clip(&format!("inlined table statistics: {e:#}")));
            }
            self.retention(pg, tables, &mut report);
            if !self.stopped() {
                self.tables(pg, tables, active_segment, &mut report);
            }
        } else {
            self.retention(pg, tables, &mut report);
        }
        let mut last = self.last_expire.lock().unwrap_or_else(|e| e.into_inner());
        let every = expire_every(self.cfg.snapshot_retention_s);
        if !self.stopped() && last.is_none_or(|t| t.elapsed() >= every) {
            match self.expire() {
                Ok(()) => {
                    *last = Some(Instant::now());
                    report.expired = true;
                }
                Err(e) => report.errors.push(clip(&format!("{e:#}"))),
            }
        }
        report.incomplete |=
            self.stopped() || report.errors.iter().any(|e| !e.starts_with("warning:"));
        report.ms = start.elapsed().as_secs_f64() * 1000.0;
        Ok(report)
    }

    /// The upkeep of every table of `tables`, see [`Maintenance::run_once`].
    fn tables(
        &self,
        pg: &CatalogPg,
        tables: &[(String, String)],
        active_segment: Option<usize>,
        report: &mut MaintenanceReport,
    ) {
        let mut writers = self.writers();
        if let Some(a) = active_segment {
            writers.active_segment = Some(a.min(1));
        }
        let mut large_taken = false;
        for (source, table) in tables {
            if self.stopped() {
                break;
            }
            if let Err(e) = check_source(source) {
                report.errors.push(clip(&format!("{e:#}")));
                continue;
            }
            for (idx, (schema, name)) in raw_names(source, table).into_iter().enumerate() {
                if self.stopped() {
                    break;
                }
                let kind = match idx {
                    0 => Kind::State,
                    1 => Kind::Log,
                    2 | 3 => Kind::Segment(idx - 2),
                    _ => Kind::Stage,
                };
                let purge = match kind {
                    Kind::State | Kind::Log => true,
                    Kind::Segment(i) => writers.active_segment.is_some_and(|a| a != i),
                    Kind::Stage => writers
                        .busy_sources
                        .as_ref()
                        .is_some_and(|b| !b.contains(&source.to_lowercase())),
                };
                if !purge {
                    continue;
                }
                if let Err(e) = self.table(pg, &schema, &name, kind, &mut large_taken, report) {
                    report.errors.push(clip(&format!("{schema}.{name}: {e:#}")));
                }
                if self.deadline.is_some() && !report.flushed.is_empty() {
                    herdlake_core::failpoint("stop_round_kill");
                }
            }
        }
        // Another large table may wait for its turn, and an unknown writer
        // kept hidden tables from being purged.
        report.incomplete |=
            large_taken || writers.active_segment.is_none() || writers.busy_sources.is_none();
    }

    /// Deletes the change log rows of `tables` committed more than
    /// `changes_retention_days` ago, at most once per [`RETENTION_EVERY`].
    /// Each log is one autocommit delete: change logs are written only by
    /// the fold, which runs on this thread, so the deletes never conflict
    /// with commits. `rewrites` is left alone: the deletes change neither
    /// the state nor what the Iceberg marker counts, and the Iceberg change
    /// tables apply the same cutoff themselves. A round with an error runs
    /// again the next round instead of an hour later.
    fn retention(
        &self,
        pg: &CatalogPg,
        tables: &[(String, String)],
        report: &mut MaintenanceReport,
    ) {
        let Some(days) = self.cfg.changes_retention_days else {
            return;
        };
        let mut last = self
            .last_retention
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if last.is_some_and(|t| t.elapsed() < self.retention_every) {
            return;
        }
        let cutoff_ms = cutoff_ms(days);
        let mut failed = false;
        for (source, table) in tables {
            if self.stopped() {
                failed = true;
                break;
            }
            if check_source(source).is_err() {
                continue;
            }
            let [_, (schema, name), ..] = raw_names(source, table);
            match self.delete_old(pg, &schema, &name, cutoff_ms) {
                Ok(n) => report.retention_deleted += n,
                Err(e) => {
                    failed = true;
                    report
                        .errors
                        .push(clip(&format!("retention of {schema}.{name}: {e:#}")));
                }
            }
        }
        if !failed {
            *last = Some(Instant::now());
        }
    }

    /// Deletes the rows of one change log committed before `cutoff_ms`
    /// (Unix milliseconds); 0 when the table does not exist.
    fn delete_old(&self, pg: &CatalogPg, schema: &str, table: &str, cutoff_ms: i64) -> Result<u64> {
        let Some((_, schema, table)) = pg.with(|c| table_id(c, schema, table))? else {
            return Ok(0);
        };
        let n = self
            .conn
            .execute(
                &format!(
                    "DELETE FROM lake.{}.{} WHERE _hl_committed_at < epoch_ms({cutoff_ms}::BIGINT)",
                    quote(&schema),
                    quote(&table)
                ),
                [],
            )
            .context("deleting old change log rows")?;
        Ok(u64::try_from(n).unwrap_or(0))
    }

    /// Per (source, source table) of `tables`, the rows of its state table
    /// with a `_hl_mismatch`: values kept aside because they did not fit
    /// their column's type. Scans the folded state (changes not folded yet
    /// count after the next fold), so call it rarely. A table that does
    /// not exist yet is left out; one that cannot be read is an error in
    /// the second list, and the counting goes on.
    pub fn mismatch_counts(
        &self,
        tables: &[(String, String)],
    ) -> (BTreeMap<(String, String), u64>, Vec<String>) {
        let mut counts = BTreeMap::new();
        let mut errors = Vec::new();
        // One transaction for all tables: each of its own would cost about
        // nine more round trips to the catalog. An error ends it, so the
        // tables after one start another.
        let begin = || self.conn.execute_batch("BEGIN");
        let end = || self.conn.execute_batch("ROLLBACK");
        if let Err(e) = begin() {
            return (counts, vec![clip(&e.to_string())]);
        }
        let existing: Option<BTreeSet<(String, String)>> = self
            .conn
            .prepare(
                "SELECT schema_name, table_name FROM duckdb_tables() WHERE database_name = 'lake'",
            )
            .and_then(|mut st| {
                st.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))?
                    .collect()
            })
            .ok();
        for (source, table) in tables {
            if self.stopped() {
                errors.push("stopped".to_owned());
                break;
            }
            if check_source(source).is_err() {
                continue;
            }
            let [(schema, name), ..] = raw_names(source, table);
            if let Some(e) = &existing
                && !e.contains(&(schema.clone(), name.clone()))
            {
                continue;
            }
            let sql = format!(
                "SELECT count(*) FROM lake.{}.{} WHERE _hl_mismatch IS NOT NULL",
                quote(&schema),
                quote(&name)
            );
            match self.conn.query_row(&sql, [], |r| r.get::<_, i64>(0)) {
                Ok(n) => {
                    counts.insert(
                        (source.clone(), table.clone()),
                        u64::try_from(n).unwrap_or(0),
                    );
                }
                Err(e) => {
                    errors.push(clip(&format!("{schema}.{name}: {e}")));
                    let _ = end();
                    if let Err(e) = begin() {
                        errors.push(clip(&e.to_string()));
                        break;
                    }
                }
            }
        }
        let _ = end();
        (counts, errors)
    }

    /// [`crate::duckdb_memory`] of the maintenance connection.
    pub fn memory(&self) -> Result<Vec<(String, i64)>> {
        crate::duckdb_memory(&self.conn)
    }

    /// [`crate::trim_caches`] on the maintenance connection. Call it from
    /// the thread that runs the rounds, between them.
    pub fn trim_caches(&self) -> Result<crate::TrimOutcome> {
        crate::trim_caches(&self.conn, &self.memory_limit)
    }

    fn writers(&self) -> Writers {
        // One transaction, see [`read_txn`].
        let _ = self.conn.execute_batch("BEGIN");
        let active_segment = self
            .conn
            .prepare("SELECT v FROM lake._herdlake.state WHERE k = 'segment'")
            .and_then(|mut st| {
                st.query_map([], |r| r.get::<_, i64>(0))?
                    .collect::<Result<Vec<_>, _>>()
            })
            .ok()
            .map(|v| v.first().map_or(0, |&s| usize::from(s == 1)));
        let busy_sources = self
            .conn
            .prepare(
                "SELECT DISTINCT lower(source) FROM lake._herdlake.snapshots \
                 WHERE status IN ('requested', 'running', 'done')",
            )
            .and_then(|mut st| {
                st.query_map([], |r| r.get::<_, String>(0))?
                    .collect::<Result<BTreeSet<_>, _>>()
            })
            .ok();
        let _ = self.conn.execute_batch("ROLLBACK");
        Writers {
            active_segment,
            busy_sources,
        }
    }

    fn table(
        &self,
        pg: &CatalogPg,
        schema: &str,
        table: &str,
        kind: Kind,
        large_taken: &mut bool,
        report: &mut MaintenanceReport,
    ) -> Result<()> {
        let Some((id, schema, table)) = pg.with(|c| table_id(c, schema, table))? else {
            return Ok(());
        };
        let name = format!("{schema}.{table}");
        let target = (sql_str(&schema), sql_str(&table));
        let mut stats = pg.with(|c| stats(c, id))?;
        let flush_rows = i64::try_from(self.cfg.flush_rows)
            .unwrap_or(i64::MAX)
            .max(1);

        if matches!(kind, Kind::Segment(_) | Kind::Stage) {
            // Dead inlined rows stay in the catalog until their snapshots
            // expire and slow every read of the table. Flushing turns them
            // into one fully deleted file, which a rewrite drops. The
            // caller only gets here for a segment commits are not writing
            // to or a stage without an unfinished snapshot; live rows
            // there are left for the fold or swap.
            if stats.inlined_live == 0 && stats.inlined >= flush_rows {
                self.flush(&target)?;
                report.flushed.push(name);
                self.rewrite(&target, 1.0)?;
            }
            return Ok(());
        }

        let previous = self
            .last_files
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&id)
            .copied();
        let mut changed = previous != Some(stats.files);
        if stats.inlined >= flush_rows {
            self.flush(&target)?;
            report.flushed.push(name.clone());
            changed = true;
            stats = pg.with(|c| self::stats(c, id))?;
            if stats.delete_files > 0 {
                self.rewrite(&target, self.cfg.rewrite_delete_ratio)?;
                report.rewritten.push((name.clone(), false));
                stats = pg.with(|c| self::stats(c, id))?;
            }
        }
        match whole_rewrite(&stats, &self.cfg, *large_taken) {
            Whole::No => {}
            Whole::Yes { large } => {
                self.rewrite(&target, ANY_DELETE)?;
                report.rewritten.push((name.clone(), true));
                *large_taken |= large;
                changed = true;
            }
            Whole::TooLarge => report.errors.push(format!(
                "warning: {name} has {} live rows, too many to rewrite whole; its files per partition stay above the limit",
                stats.rows
            )),
        }
        let partition_rows = i64::try_from(self.cfg.partition_rows).unwrap_or(i64::MAX);
        if stats.rows > partition_rows && !stats.partitioned {
            let b = self.cfg.buckets;
            let by = match kind {
                Kind::Log => format!("bucket({b}, _hl_tenant), day(ts)"),
                _ => format!("bucket({b}, _hl_tenant)"),
            };
            self.conn
                .execute_batch(&format!(
                    "ALTER TABLE lake.{}.{} SET PARTITIONED BY ({by})",
                    quote(&schema),
                    quote(&table)
                ))
                .context("partitioning")?;
            report.partitioned.push(name.clone());
        }
        if changed {
            self.conn
                .execute_batch(&format!(
                    "CALL ducklake_merge_adjacent_files('lake', {}, schema => {})",
                    target.1, target.0
                ))
                .context("merging files")?;
            stats = pg.with(|c| self::stats(c, id))?;
        }
        self.last_files
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(id, stats.files);
        Ok(())
    }

    /// Removes deleted rows from storage for good, for `herdlake purge`:
    /// flushes the inlined rows of the five lake tables of every (source,
    /// source table) in `tables`, rewrites every file of them with a
    /// deleted row, then expires every snapshot but the newest one and
    /// deletes every file no remaining snapshot needs, whatever its age.
    /// Files the catalog does not know (left by an interrupted write) are
    /// deleted too, but only inside the folders of these tables: the data
    /// path may hold other files (Iceberg files, another lake's tables).
    /// Time travel starts over afterwards.
    ///
    /// The `_herdlake` tables purge deletes from ([`PURGED_INTERNAL`]) are
    /// not flushed or rewritten (see the module documentation), so their
    /// DuckLake column statistics, which never shrink on a delete, would
    /// keep the minimum and maximum values the purged rows had (a tenant
    /// name, a primary key in a snapshot's progress). They are cleared
    /// instead: DuckLake keeps unknown statistics unknown on later writes
    /// and only loses pruning on these small tables. Last, PostgreSQL's
    /// own statistics are taken again from the remaining rows (see
    /// [`refresh_pg_statistics`]).
    ///
    /// Unlike [`Maintenance::run_once`] it stops at the first error. The
    /// caller must hold the writer lock and no ingest may run.
    pub fn erase_deleted(&self, tables: &[(String, String)]) -> Result<()> {
        // Runs with ingest stopped: holding the connection throughout
        // delays nothing.
        self.pg.with(|pg| {
            let mut folders = Vec::new();
            let mut ids = Vec::new();
            for (source, table) in tables {
                check_source(source)?;
                for (schema, name) in raw_names(source, table) {
                    let Some((id, schema, name)) = table_id(pg, &schema, &name)? else {
                        continue;
                    };
                    ids.push(id);
                    folders.extend(table_folder(pg, id)?);
                    let target = (sql_str(&schema), sql_str(&name));
                    self.flush(&target)
                        .with_context(|| format!("{schema}.{name}"))?;
                    self.rewrite(&target, ANY_DELETE)
                        .with_context(|| format!("{schema}.{name}"))?;
                }
            }
            // Snapshots are stamped by this machine's clock; the margin covers
            // the ones just made. The newest snapshot never expires.
            self.conn
                .execute_batch(
                    "CALL ducklake_expire_snapshots('lake', older_than => now()::TIMESTAMP + to_seconds(3600));",
                )
                .context("expiring snapshots")?;
            let orphans: Vec<String> = self
                .conn
                .prepare(
                    "SELECT path FROM ducklake_delete_orphaned_files('lake', cleanup_all => true, dry_run => true)",
                )
                .and_then(|mut st| st.query_map([], |r| r.get(0))?.collect())
                .context("listing orphaned files")?;
            // DuckLake deletes what is scheduled for deletion, on whatever
            // storage the lake uses: schedule ours. Writing this catalog table
            // directly was checked against the ducklake extension 08089b16dc
            // (DuckDB 2.0.1, catalog version 1.1): an absolute path with
            // `path_is_relative = false` is deleted by the cleanup below, and
            // the id must not be negative (it is read as UINT64). A path a
            // crashed purge already scheduled is not scheduled twice.
            for (i, path) in orphans
                .iter()
                .filter(|p| folders.iter().any(|f| p.starts_with(f.as_str())))
                .enumerate()
            {
                let id = i64::MAX - i64::try_from(i).unwrap_or(0);
                pg.execute(
                    "INSERT INTO ducklake_files_scheduled_for_deletion \
                     (data_file_id, path, path_is_relative, schedule_start) \
                     SELECT $1, $2::text, false, now() - interval '1 day' \
                     WHERE NOT EXISTS (SELECT 1 FROM ducklake_files_scheduled_for_deletion \
                       WHERE path = $2::text AND NOT path_is_relative)",
                    &[&id, path],
                )
                .context("scheduling an orphaned file for deletion")?;
            }
            self.conn
                .execute_batch("CALL ducklake_cleanup_old_files('lake', cleanup_all => true);")
                .context("deleting old files")?;
            let mut internal = Vec::new();
            for name in PURGED_INTERNAL {
                if let Some((id, _, _)) = table_id(pg, "_herdlake", name)? {
                    internal.push(id);
                }
            }
            pg.execute(
                "UPDATE ducklake_table_column_stats SET min_value = NULL, max_value = NULL, \
                 extra_stats = NULL, min_is_exact = false, max_is_exact = false \
                 WHERE table_id = ANY($1)",
                &[&internal],
            )
            .context("clearing the statistics of the internal tables")?;
            ids.extend(internal);
            let inlined: Vec<String> = pg
                .query(
                    "SELECT i.table_name::text FROM ducklake_inlined_data_tables i \
                     WHERE i.table_id = ANY($1) AND to_regclass(quote_ident(i.table_name)) IS NOT NULL",
                    &[&ids],
                )
                .context("listing the inlined data tables")?
                .iter()
                .map(|r| r.get(0))
                .collect();
    refresh_pg_statistics(pg, &inlined)
        })
    }

    fn flush(&self, (schema, table): &(String, String)) -> Result<()> {
        self.conn
            .execute_batch(&format!(
                "CALL ducklake_flush_inlined_data('lake', schema_name => {schema}, table_name => {table})"
            ))
            .context("flushing inlined rows")
    }

    fn rewrite(&self, (schema, table): &(String, String), threshold: f64) -> Result<()> {
        self.conn
            .execute_batch(&format!(
                "CALL ducklake_rewrite_data_files('lake', {table}, schema => {schema}, delete_threshold => {threshold:?})"
            ))
            .context("rewriting files")
    }

    fn expire(&self) -> Result<()> {
        // Without ICU, TIMESTAMPTZ has no arithmetic; plain timestamps
        // are UTC here and cast back implicitly.
        let keep = self.cfg.snapshot_retention_s;
        self.conn
            .execute_batch(&format!(
                "CALL ducklake_expire_snapshots('lake', older_than => now()::TIMESTAMP - to_seconds({keep}));"
            ))
            .context("expiring snapshots")?;
        self.conn
            .execute_batch(&format!(
                "CALL ducklake_cleanup_old_files('lake', older_than => now()::TIMESTAMP - to_seconds({keep}));"
            ))
            .context("deleting old files")
    }
}

/// Unix milliseconds `days` days before now.
fn cutoff_ms(days: u32) -> i64 {
    (chrono::Utc::now() - chrono::Duration::days(i64::from(days))).timestamp_millis()
}

fn quote(ident: &str) -> String {
    format!("\"{}\"", ident.replace('"', "\"\""))
}

fn clip(msg: &str) -> String {
    let line = msg.lines().next().unwrap_or_default();
    line.chars().take(ERROR_CHARS).collect()
}

/// The live table's id and its stored schema and table names; `None` when
/// the table does not exist.
fn table_id(
    pg: &mut postgres::Client,
    schema: &str,
    table: &str,
) -> Result<Option<(i64, String, String)>> {
    let row = pg.query_opt(
        "SELECT t.table_id, s.schema_name::text, t.table_name::text
         FROM ducklake_table t JOIN ducklake_schema s USING (schema_id)
         WHERE lower(s.schema_name) = lower($1) AND lower(t.table_name) = lower($2)
           AND t.end_snapshot IS NULL AND s.end_snapshot IS NULL
         ORDER BY t.table_id DESC LIMIT 1",
        &[&schema, &table],
    )?;
    Ok(row.map(|r| (r.get(0), r.get(1), r.get(2))))
}

/// The folder of a live table's files, ending in `/`: the data path,
/// the schema's path and the table's path, as DuckLake joins them.
/// `None` when the table has no folder of its own.
fn table_folder(pg: &mut postgres::Client, id: i64) -> Result<Option<String>> {
    let row = pg.query_one(
        "SELECT (SELECT value FROM ducklake_metadata WHERE key = 'data_path' LIMIT 1),
                s.path, s.path_is_relative, t.path, t.path_is_relative
         FROM ducklake_table t JOIN ducklake_schema s USING (schema_id)
         WHERE t.table_id = $1 AND t.end_snapshot IS NULL AND s.end_snapshot IS NULL",
        &[&id],
    )?;
    let slash = |p: String| {
        if p.ends_with('/') { p } else { format!("{p}/") }
    };
    let data: Option<String> = row.get(0);
    let (schema, schema_rel): (Option<String>, Option<bool>) = (row.get(1), row.get(2));
    let (table, table_rel): (Option<String>, Option<bool>) = (row.get(3), row.get(4));
    let schema = schema.unwrap_or_default();
    let base = if schema_rel.unwrap_or(true) {
        format!(
            "{}{schema}",
            slash(data.context("the catalog has no data path")?)
        )
    } else {
        schema
    };
    let Some(table) = table.filter(|t| !t.trim_matches('/').is_empty()) else {
        return Ok(None);
    };
    let folder = if table_rel.unwrap_or(true) {
        format!("{}{table}", slash(base))
    } else {
        table
    };
    Ok(Some(slash(folder)))
}

/// Takes PostgreSQL's statistics (`pg_stats`) of the catalog again from
/// the rows left after a purge, so its most common values and histograms
/// no longer show purged values: `inlined` (the inlined data tables of the
/// purged tables) are vacuumed, their collected statistics cleared (an
/// ANALYZE of an empty table keeps the old ones; the clearing needs
/// PostgreSQL 18, older servers keep what an empty table had) and analyzed
/// again; DuckLake's own tables (their column statistics hold values) are
/// analyzed again.
fn refresh_pg_statistics(pg: &mut postgres::Client, inlined: &[String]) -> Result<()> {
    let clear: bool = pg
        .query_one(
            "SELECT to_regprocedure('pg_clear_attribute_stats(text,text,text,boolean)') IS NOT NULL",
            &[],
        )?
        .get(0);
    for name in inlined {
        let table = quote(name);
        pg.batch_execute(&format!("VACUUM {table}"))
            .with_context(|| format!("vacuuming {name}"))?;
        if clear {
            pg.execute(
                "SELECT pg_clear_attribute_stats(current_schema(), $1, a.attname::text, false) \
                 FROM pg_attribute a \
                 WHERE a.attrelid = to_regclass(quote_ident($1)) AND a.attnum > 0 AND NOT a.attisdropped",
                &[name],
            )
            .with_context(|| format!("clearing the statistics of {name}"))?;
        }
        pg.batch_execute(&format!("ANALYZE {table}"))
            .with_context(|| format!("analyzing {name}"))?;
    }
    let own: Vec<String> = pg
        .query(
            "SELECT c.relname::text FROM pg_class c \
             WHERE c.relnamespace = current_schema()::regnamespace AND c.relkind = 'r' \
               AND c.relname LIKE 'ducklake%' \
               AND NOT EXISTS (SELECT 1 FROM ducklake_inlined_data_tables i WHERE i.table_name = c.relname)",
            &[],
        )?
        .iter()
        .map(|r| r.get(0))
        .collect();
    for name in own {
        pg.batch_execute(&format!("ANALYZE {}", quote(&name)))
            .with_context(|| format!("analyzing {name}"))?;
    }
    Ok(())
}

/// Turns off the PostgreSQL statistics of `_ducklake_end_snapshot` in every
/// inlined data table that still has them, and clears what was collected.
///
/// A fold deletes every row of a segment: DuckLake sets their
/// `_ducklake_end_snapshot` with `UPDATE .. FROM (VALUES ..) WHERE
/// _ducklake_row_id = .. AND _ducklake_end_snapshot IS NULL`. An autoanalyze
/// that runs right after a fold sees no NULL in the column, so the planner
/// expects one live row and joins the next fold's thousands of row ids in a
/// nested loop over every live row: seconds instead of milliseconds (3.8 s
/// for 6000 rows, measured), all inside the fold's COMMIT. Without
/// statistics the planner uses its default selectivity and a hash join.
/// The tables have no index, so the column's statistics serve no other plan.
/// Runs once per table; `pg_clear_attribute_stats` needs PostgreSQL 18,
/// older servers keep what was collected until the table is replaced.
fn untrack_end_snapshot(pg: &CatalogPg, stopped: &dyn Fn() -> bool) -> Result<usize> {
    let (names, clear) = pg.with(|c| {
        let names: Vec<String> = c
            .query(
                "SELECT i.table_name::text FROM ducklake_inlined_data_tables i \
                 JOIN pg_class c ON c.relname = i.table_name \
                  AND c.relnamespace = current_schema()::regnamespace \
                 JOIN pg_attribute a ON a.attrelid = c.oid AND a.attname = '_ducklake_end_snapshot' \
                 WHERE coalesce(a.attstattarget, -1) <> 0",
                &[],
            )?
            .iter()
            .map(|r| r.get(0))
            .collect();
        if names.is_empty() {
            return Ok((names, false));
        }
        let clear: bool = c
            .query_one(
                "SELECT to_regprocedure('pg_clear_attribute_stats(text,text,text,boolean)') IS NOT NULL",
                &[],
            )?
            .get(0);
        Ok((names, clear))
    })?;
    for name in &names {
        if stopped() {
            break;
        }
        let clear = match clear {
            true => format!(
                "SELECT pg_clear_attribute_stats(current_schema(), {}, '_ducklake_end_snapshot', false);",
                sql_str(name)
            ),
            false => String::new(),
        };
        // One round trip per table, and one transaction. Waits for an
        // autovacuum of the table at most this long; the next round tries
        // again.
        pg.with(|c| {
            let done = c.batch_execute(&format!(
                "BEGIN;
                 SET LOCAL lock_timeout = '2s';
                 ALTER TABLE {} ALTER COLUMN _ducklake_end_snapshot SET STATISTICS 0;
                 {clear}
                 COMMIT;",
                quote(name)
            ));
            if let Err(e) = done {
                let _ = c.batch_execute("ROLLBACK");
                return Err(e.into());
            }
            Ok(())
        })?;
    }
    Ok(names.len())
}

/// The catalog connection of a [`Maintenance`].
enum CatalogPg {
    /// Its own, connected when first needed and again once closed.
    Own {
        conninfo: String,
        slot: Mutex<Option<Box<postgres::Client>>>,
    },
    /// The writer lock's, taken for one statement at a time so the lock
    /// checks before commits never wait for a whole round.
    Lock(Arc<Mutex<LockGuard>>),
}

impl CatalogPg {
    fn with<T>(&self, f: impl FnOnce(&mut postgres::Client) -> Result<T>) -> Result<T> {
        match self {
            Self::Own { conninfo, slot } => {
                let mut slot = slot.lock().unwrap_or_else(|e| e.into_inner());
                if slot.as_ref().is_none_or(|c| c.is_closed()) {
                    *slot = None;
                    let client = crate::pg::connect(conninfo).map_err(|e| {
                        anyhow::anyhow!("connecting to the lake catalog failed: {e:#}")
                    })?;
                    *slot = Some(Box::new(client));
                }
                f(slot.as_mut().expect("connected above"))
            }
            Self::Lock(guard) => f(&mut guard.lock().unwrap_or_else(|e| e.into_inner()).client),
        }
    }
}

fn stats(pg: &mut postgres::Client, id: i64) -> Result<Stats> {
    let mut s = Stats::default();
    let inlined: Vec<String> = pg
        .query(
            "SELECT table_name::text FROM ducklake_inlined_data_tables WHERE table_id = $1",
            &[&id],
        )?
        .iter()
        .map(|r| r.get(0))
        .collect();
    for name in inlined {
        let row = pg.query_one(
            &format!(
                "SELECT count(*), count(*) FILTER (WHERE _ducklake_end_snapshot IS NULL) FROM {}",
                quote(&name)
            ),
            &[],
        )?;
        s.inlined += row.get::<_, i64>(0);
        s.inlined_live += row.get::<_, i64>(1);
    }
    let deletes = format!("ducklake_inlined_delete_{id}");
    let inlined_deletes: i64 = pg
        .query_one(
            "SELECT CASE WHEN to_regclass($1) IS NULL THEN -1 ELSE 0 END::bigint",
            &[&deletes],
        )?
        .get(0);
    let inlined_deletes = if inlined_deletes < 0 {
        0
    } else {
        pg.query_one(&format!("SELECT count(*) FROM {}", quote(&deletes)), &[])?
            .get(0)
    };
    s.inlined += inlined_deletes;
    let row = pg.query_one(
        "SELECT
           (SELECT coalesce(sum(record_count), 0)::bigint FROM ducklake_data_file
             WHERE table_id = $1 AND end_snapshot IS NULL),
           (SELECT coalesce(sum(delete_count), 0)::bigint FROM ducklake_delete_file
             WHERE table_id = $1 AND end_snapshot IS NULL),
           (SELECT count(*) FROM ducklake_delete_file
             WHERE table_id = $1 AND end_snapshot IS NULL),
           (SELECT count(*) FROM ducklake_data_file
             WHERE table_id = $1 AND end_snapshot IS NULL),
           (SELECT coalesce(max(n), 0) FROM (
              SELECT count(*) AS n FROM ducklake_data_file f
              WHERE f.table_id = $1 AND f.end_snapshot IS NULL
              GROUP BY (SELECT string_agg(v.partition_key_index || '=' || v.partition_value, '/'
                                          ORDER BY v.partition_key_index)
                        FROM ducklake_file_partition_value v
                        WHERE v.data_file_id = f.data_file_id)) x),
           EXISTS (SELECT 1 FROM ducklake_partition_info
                   WHERE table_id = $1 AND end_snapshot IS NULL)",
        &[&id],
    )?;
    let file_rows: i64 = row.get(0);
    let deleted: i64 = row.get(1);
    s.delete_files = row.get(2);
    s.files = row.get(3);
    s.max_files_per_partition = row.get(4);
    s.partitioned = row.get(5);
    s.rows = file_rows - deleted + s.inlined_live - inlined_deletes;
    Ok(s)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cfg() -> MaintenanceSection {
        MaintenanceSection {
            max_files_per_bucket: 8,
            partition_rows: 1_000_000,
            ..MaintenanceSection::default()
        }
    }

    fn stats(rows: i64, max_files: i64, delete_files: i64) -> Stats {
        Stats {
            rows,
            max_files_per_partition: max_files,
            delete_files,
            ..Stats::default()
        }
    }

    #[test]
    fn small_tables_are_rewritten_past_the_file_limit() {
        let c = cfg();
        assert_eq!(whole_rewrite(&stats(1000, 8, 3), &c, false), Whole::No);
        assert_eq!(
            whole_rewrite(&stats(1000, 9, 3), &c, true),
            Whole::Yes { large: false }
        );
        // Nothing to rewrite without deleted rows.
        assert_eq!(whole_rewrite(&stats(1000, 9, 0), &c, false), Whole::No);
        assert_eq!(
            whole_rewrite(&stats(1_000_000, 9, 1), &c, false),
            Whole::Yes { large: false }
        );
    }

    #[test]
    fn large_tables_wait_for_four_times_the_limit_one_per_round() {
        let c = cfg();
        assert_eq!(whole_rewrite(&stats(1_000_001, 9, 3), &c, false), Whole::No);
        assert_eq!(
            whole_rewrite(&stats(1_000_001, 32, 3), &c, false),
            Whole::No
        );
        assert_eq!(
            whole_rewrite(&stats(1_000_001, 33, 3), &c, false),
            Whole::Yes { large: true }
        );
        assert_eq!(whole_rewrite(&stats(1_000_001, 33, 3), &c, true), Whole::No);
        assert_eq!(
            whole_rewrite(&stats(20_000_000, 33, 3), &c, false),
            Whole::Yes { large: true }
        );
    }

    #[test]
    fn huge_tables_are_never_rewritten_whole() {
        let c = cfg();
        assert_eq!(
            whole_rewrite(&stats(20_000_001, 33, 3), &c, false),
            Whole::TooLarge
        );
        assert_eq!(
            whole_rewrite(&stats(20_000_001, 32, 3), &c, false),
            Whole::No
        );
        let all = MaintenanceSection {
            partition_rows: u64::MAX,
            ..cfg()
        };
        assert_eq!(
            whole_rewrite(&stats(30_000_000, 9, 3), &all, false),
            Whole::TooLarge
        );
    }

    #[test]
    fn expiry_runs_every_sixth_of_the_retention_within_bounds() {
        assert_eq!(expire_every(0), Duration::from_secs(60));
        assert_eq!(expire_every(3600), Duration::from_secs(600));
        assert_eq!(expire_every(86_400), Duration::from_secs(3600));
        assert_eq!(expire_every(6000), Duration::from_secs(1000));
    }
}
