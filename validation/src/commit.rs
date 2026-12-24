//! The write path under test: many databases per commit, one DuckLake
//! transaction for the change log, the current state and read positions.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Instant;

use anyhow::{Context, Result};
use duckdb::{Connection, params};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommitMode {
    /// Updates the current-state tables in every commit.
    Merge,
    /// Appends to the active one of two segment tables. A [`Folder`] moves the
    /// sealed segment into the log and the current state, so commits and
    /// background work never touch the same table.
    Segmented,
}

#[derive(Debug, Clone, Copy)]
pub struct CommitterConfig {
    pub tables: usize,
    pub buckets: u32,
}

#[derive(Debug, Clone, Copy, Default)]
pub struct CommitStats {
    pub total_ms: f64,
    pub log_ms: f64,
    pub current_ms: f64,
    pub offsets_ms: f64,
}

#[derive(Debug, Clone)]
pub struct Change {
    pub table: usize,
    pub db: u32,
    pub id: i64,
    pub op: char,
    pub seq: i64,
    pub name: String,
    pub amount: f64,
}

pub type Batch = Vec<Change>;

pub struct Committer {
    conn: Connection,
    config: CommitterConfig,
    mode: CommitMode,
    offsets: HashMap<u32, i64>,
    next_batch: i64,
    active: ActiveSegment,
}

/// Index of the segment that commits write to. The lock is held for a whole
/// commit, so after switching it no commit can still be writing to the other.
#[derive(Debug, Clone, Default)]
pub struct ActiveSegment(Arc<Mutex<usize>>);

const STATE_COLUMNS: &str =
    "_hl_tenant VARCHAR, _hl_db INTEGER, id BIGINT, name VARCHAR, amount DOUBLE, _hl_seq BIGINT";

impl Committer {
    pub fn create(conn: Connection, config: CommitterConfig, mode: CommitMode) -> Result<Self> {
        let b = config.buckets;
        let mut sql = String::from("CREATE TABLE lake.offsets (db INTEGER, seq BIGINT);");
        for t in 0..config.tables {
            sql += &format!(
                "CREATE TABLE lake.t{t} ({STATE_COLUMNS});
                 ALTER TABLE lake.t{t} SET PARTITIONED BY (bucket({b}, _hl_tenant));
                 CREATE TABLE lake.t{t}_changes (_hl_tenant VARCHAR, _hl_db INTEGER, seq BIGINT, op VARCHAR, pk VARCHAR, row VARCHAR, ts TIMESTAMP);
                 ALTER TABLE lake.t{t}_changes SET PARTITIONED BY (bucket({b}, _hl_tenant), day(ts));"
            );
            if mode == CommitMode::Segmented {
                for g in 0..2 {
                    sql += &format!(
                        "CREATE TABLE lake.t{t}_seg{g} (batch BIGINT, op VARCHAR, pk VARCHAR, row VARCHAR, ts TIMESTAMP, {STATE_COLUMNS});"
                    );
                }
            }
        }
        conn.execute_batch(&sql).context("creating lake tables")?;
        Self::open(conn, config, mode)
    }

    pub fn open(conn: Connection, config: CommitterConfig, mode: CommitMode) -> Result<Self> {
        conn.execute_batch(
            "CREATE TABLE memory.main.batch (tbl INTEGER, db INTEGER, id BIGINT, op VARCHAR, seq BIGINT, name VARCHAR, amount DOUBLE);
             CREATE TABLE memory.main.batch_offsets (db INTEGER, seq BIGINT);",
        )?;
        let offsets = conn
            .prepare("SELECT db, seq FROM lake.offsets")?
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
            .collect::<Result<_, _>>()?;
        let mut last = [-1_i64; 2];
        if mode == CommitMode::Segmented {
            for t in 0..config.tables {
                for (g, last) in last.iter_mut().enumerate() {
                    let sql = format!("SELECT coalesce(max(batch), -1) FROM lake.t{t}_seg{g}");
                    *last = (*last).max(conn.query_row(&sql, [], |r| r.get(0))?);
                }
            }
        }
        // After a crash both segments can hold rows; keep writing to the newer.
        let active = ActiveSegment(Arc::new(Mutex::new(usize::from(last[1] > last[0]))));
        Ok(Self {
            conn,
            config,
            mode,
            offsets,
            next_batch: last[0].max(last[1]) + 1,
            active,
        })
    }

    /// Seals the active segment without folding it.
    pub fn switch_segment(&self) {
        let mut active = self.active.0.lock().expect("segment lock");
        *active = 1 - *active;
    }

    /// A folder that works on its own connection, next to this committer.
    pub fn folder(&self, conn: Connection) -> Folder {
        Folder {
            conn,
            tables: self.config.tables,
            active: self.active.clone(),
        }
    }

    pub fn conn(&self) -> &Connection {
        &self.conn
    }

    /// Loads the starting rows of the workload straight into Parquet.
    pub fn prefill(&mut self, load: &Workload) -> Result<()> {
        for t in 0..self.config.tables {
            self.conn.execute_batch(&format!(
                "INSERT INTO lake.t{t} SELECT 'tenant-' || db, db, id, name, amount, 0 FROM ({})",
                prefill_sql(load.dbs, load.rows_per_db)
            ))?;
        }
        Ok(())
    }

    pub fn commit(&mut self, batch: &Batch) -> Result<CommitStats> {
        let start = Instant::now();
        let mut positions: HashMap<u32, i64> = HashMap::new();
        self.conn.execute_batch(
            "DELETE FROM memory.main.batch; DELETE FROM memory.main.batch_offsets;",
        )?;
        {
            let mut rows = self.conn.appender("batch")?;
            for c in batch {
                if self.offsets.get(&c.db).is_some_and(|&done| c.seq <= done) {
                    continue;
                }
                let last = positions.entry(c.db).or_default();
                *last = (*last).max(c.seq);
                rows.append_row(params![
                    c.table as i32,
                    c.db,
                    c.id,
                    c.op.to_string(),
                    c.seq,
                    c.name,
                    c.amount
                ])?;
            }
            rows.flush()?;
            let mut rows = self.conn.appender("batch_offsets")?;
            for (db, seq) in &positions {
                rows.append_row(params![db, seq])?;
            }
            rows.flush()?;
        }
        if positions.is_empty() {
            return Ok(CommitStats::default());
        }

        let mut stats = CommitStats::default();
        let active = self.active.clone();
        let segment = active.0.lock().expect("segment lock");
        self.conn.execute_batch("BEGIN")?;
        let written = self.write(*segment, &mut stats);
        if let Err(e) = written.and_then(|()| Ok(self.conn.execute_batch("COMMIT")?)) {
            // The failed COMMIT may already have ended the transaction.
            let _ = self.conn.execute_batch("ROLLBACK");
            return Err(e);
        }
        self.offsets.extend(positions);
        self.next_batch += 1;
        stats.total_ms = ms(start);
        Ok(stats)
    }

    fn write(&self, segment: usize, stats: &mut CommitStats) -> Result<()> {
        let encoded = "'[\"i:' || id || '\"]' AS pk,
             CASE WHEN op <> 'd' THEN '[\"i:' || id || '\",\"t:' || name || '\",\"r:' || amount || '\"]' END AS row,
             now()::TIMESTAMP AS ts";
        for t in 0..self.config.tables {
            let rows = format!("FROM memory.main.batch WHERE tbl = {t}");
            let step = Instant::now();
            self.conn.execute_batch(&match self.mode {
                CommitMode::Merge => format!(
                    "INSERT INTO lake.t{t}_changes SELECT 'tenant-' || db, db, seq, op, {encoded} {rows}"
                ),
                CommitMode::Segmented => format!(
                    "INSERT INTO lake.t{t}_seg{segment}
                     SELECT {}, op, {encoded}, 'tenant-' || db, db, id, name, amount, seq {rows}",
                    self.next_batch
                ),
            })?;
            stats.log_ms += ms(step);

            if self.mode == CommitMode::Merge {
                let step = Instant::now();
                self.conn.execute_batch(&replace_rows(
                    t,
                    &format!(
                        "SELECT * {rows} QUALIFY row_number() OVER (PARTITION BY db, id ORDER BY seq DESC) = 1"
                    ),
                ))?;
                stats.current_ms += ms(step);
            }
        }

        let step = Instant::now();
        self.conn.execute_batch(
            "DELETE FROM lake.offsets WHERE db IN (SELECT db FROM memory.main.batch_offsets);
             INSERT INTO lake.offsets SELECT * FROM memory.main.batch_offsets;",
        )?;
        stats.offsets_ms = ms(step);
        Ok(())
    }

    /// Current state as a reader sees it, including rows not folded yet.
    pub fn current_sql(&self, t: usize) -> String {
        current_sql(self.mode, t)
    }

    pub fn logged_changes(&self) -> Result<i64> {
        let mut total = 0;
        for t in 0..self.config.tables {
            let mut tables = vec![format!("t{t}_changes")];
            if self.mode == CommitMode::Segmented {
                tables.extend([format!("t{t}_seg0"), format!("t{t}_seg1")]);
            }
            for table in tables {
                let sql = format!("SELECT count(*) FROM lake.{table}");
                total += self.conn.query_row(&sql, [], |r| r.get::<_, i64>(0))?;
            }
        }
        Ok(total)
    }
}

pub fn ms(since: Instant) -> f64 {
    since.elapsed().as_secs_f64() * 1000.0
}

fn replace_rows(t: usize, latest: &str) -> String {
    format!(
        "DELETE FROM lake.t{t} USING ({latest}) AS b WHERE _hl_db = b.db AND t{t}.id = b.id;
         INSERT INTO lake.t{t} SELECT 'tenant-' || db, db, id, name, amount, seq FROM ({latest}) WHERE op <> 'd';"
    )
}

/// Moves sealed segments into the change log and the current state.
pub struct Folder {
    conn: Connection,
    tables: usize,
    active: ActiveSegment,
}

impl Folder {
    pub fn conn(&self) -> &Connection {
        &self.conn
    }

    /// Runs `f` on this connection while no commit runs: the committer
    /// holds the active segment from its BEGIN to its COMMIT.
    pub fn between_commits<T>(&self, f: impl FnOnce(&Connection) -> T) -> T {
        let _segment = self.active.0.lock().expect("segment lock");
        f(&self.conn)
    }

    /// Seals the active segment and folds it, one transaction per table.
    pub fn fold(&self) -> Result<()> {
        // A segment left over from a crash is older and has to go first.
        let current = *self.active.0.lock().expect("segment lock");
        self.fold_segment(1 - current)?;
        *self.active.0.lock().expect("segment lock") = 1 - current;
        self.fold_segment(current)
    }

    fn fold_segment(&self, g: usize) -> Result<()> {
        for t in 0..self.tables {
            let sealed = format!("lake.t{t}_seg{g}");
            let rows: i64 =
                self.conn
                    .query_row(&format!("SELECT count(*) FROM {sealed}"), [], |r| r.get(0))?;
            if rows == 0 {
                continue;
            }
            let sql = format!(
                "CREATE OR REPLACE TABLE memory.main.fold AS SELECT * FROM {sealed};
                 BEGIN;
                 INSERT INTO lake.t{t}_changes SELECT _hl_tenant, _hl_db, _hl_seq, op, pk, row, ts FROM memory.main.fold;
                 {}
                 DELETE FROM {sealed};",
                replace_rows(
                    t,
                    "SELECT op, _hl_db AS db, id, name, amount, _hl_seq AS seq FROM memory.main.fold
                     QUALIFY row_number() OVER (PARTITION BY _hl_db, id ORDER BY _hl_seq DESC) = 1"
                )
            );
            // COMMIT between two commits, as the product does: two DuckLake
            // commits at once race for the next snapshot id.
            let done = self
                .conn
                .execute_batch(&sql)
                .and_then(|()| self.between_commits(|c| c.execute_batch("COMMIT")));
            if let Err(e) = done {
                let _ = self.conn.execute_batch("ROLLBACK");
                return Err(e).with_context(|| format!("folding {sealed}"));
            }
        }
        Ok(())
    }
}

pub fn current_sql(mode: CommitMode, t: usize) -> String {
    let columns = "_hl_db AS db, id, name, amount";
    match mode {
        CommitMode::Merge => format!("SELECT {columns} FROM lake.t{t}"),
        CommitMode::Segmented => format!(
            "WITH pending AS MATERIALIZED (
               SELECT * FROM (FROM lake.t{t}_seg0 UNION ALL FROM lake.t{t}_seg1)
               QUALIFY row_number() OVER (PARTITION BY _hl_db, id ORDER BY _hl_seq DESC) = 1)
             SELECT {columns} FROM lake.t{t} AS c
             WHERE NOT EXISTS (SELECT 1 FROM pending AS p WHERE p._hl_db = c._hl_db AND p.id = c.id)
             UNION ALL SELECT {columns} FROM pending WHERE op <> 'd'"
        ),
    }
}

fn prefill_sql(dbs: u32, rows_per_db: i64) -> String {
    format!(
        "SELECT d.range::INTEGER AS db, i.range AS id, 'name-' || i.range AS name, i.range * 0.5::DOUBLE AS amount
         FROM range({dbs}) AS d, range({rows_per_db}) AS i"
    )
}

/// Generates changes and applies them to an independent in-memory copy.
pub struct Workload {
    dbs: u32,
    tables: usize,
    per_db: usize,
    rows_per_db: i64,
    /// Live id range per (db, table): deletes take the oldest id.
    live: Vec<(i64, i64)>,
    seq: Vec<i64>,
    mirror: Connection,
    rng: u64,
    generated: i64,
}

impl Workload {
    pub fn new(dbs: u32, tables: usize, per_db: usize, rows_per_db: i64) -> Result<Self> {
        let mirror = Connection::open_in_memory()?;
        mirror.execute_batch(
            "CREATE TABLE batch (tbl INTEGER, db INTEGER, id BIGINT, op VARCHAR, seq BIGINT, name VARCHAR, amount DOUBLE)",
        )?;
        for t in 0..tables {
            mirror.execute_batch(&format!(
                "CREATE TABLE t{t} AS {}",
                prefill_sql(dbs, rows_per_db)
            ))?;
        }
        Ok(Self {
            dbs,
            tables,
            per_db,
            rows_per_db,
            live: vec![(0, rows_per_db); dbs as usize * tables],
            seq: vec![0; dbs as usize],
            mirror,
            rng: 0x9E37_79B9_7F4A_7C15,
            generated: 0,
        })
    }

    fn random(&mut self, below: u64) -> u64 {
        self.rng ^= self.rng << 13;
        self.rng ^= self.rng >> 7;
        self.rng ^= self.rng << 17;
        self.rng % below
    }

    /// 50% inserts, 40% updates, 10% deletes, spread over all tables.
    pub fn next_batch(&mut self) -> Result<Batch> {
        let mut batch = Vec::with_capacity(self.dbs as usize * self.per_db);
        for db in 0..self.dbs {
            for _ in 0..self.per_db {
                let table = self.random(self.tables as u64) as usize;
                let roll = self.random(10);
                let slot = db as usize * self.tables + table;
                let (lo, hi) = self.live[slot];
                let (op, id) = match roll {
                    5..=8 if hi > lo => ('u', lo + self.random((hi - lo) as u64) as i64),
                    9 if hi > lo => {
                        self.live[slot].0 += 1;
                        ('d', lo)
                    }
                    _ => {
                        self.live[slot].1 += 1;
                        ('i', hi)
                    }
                };
                self.seq[db as usize] += 1;
                let seq = self.seq[db as usize];
                let amount = self.random(1_000_000) as f64 / 8.0;
                batch.push(Change {
                    table,
                    db,
                    id,
                    op,
                    seq,
                    name: format!("v{seq}-{id}"),
                    amount,
                });
            }
        }
        self.generated += batch.len() as i64;
        self.apply(&batch)?;
        Ok(batch)
    }

    fn apply(&self, batch: &Batch) -> Result<()> {
        self.mirror.execute_batch("DELETE FROM batch")?;
        let mut rows = self.mirror.appender("batch")?;
        for c in batch {
            rows.append_row(params![
                c.table as i32,
                c.db,
                c.id,
                c.op.to_string(),
                c.seq,
                c.name,
                c.amount
            ])?;
        }
        rows.flush()?;
        for t in 0..self.tables {
            self.mirror.execute_batch(&format!(
                "DELETE FROM t{t} USING batch b WHERE b.tbl = {t} AND t{t}.db = b.db AND t{t}.id = b.id;
                 INSERT INTO t{t} SELECT db, id, arg_max(name, seq), arg_max(amount, seq) FROM batch
                 WHERE tbl = {t} GROUP BY db, id HAVING arg_max(op, seq) <> 'd';"
            ))?;
        }
        Ok(())
    }

    pub fn mirror(&self) -> &Connection {
        &self.mirror
    }

    pub fn current_sql(&self, t: usize) -> String {
        format!("SELECT db, id, name, amount FROM t{t}")
    }

    pub fn generated(&self) -> i64 {
        self.generated
    }
}
