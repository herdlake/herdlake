//! The buffer copy: before a query, the changes not committed yet are
//! written into `memory._hl_pending`, one table per lake table, and the
//! views are rebuilt when the lake's schema moved. One refresh runs at a
//! time; queries already running keep the copy their transaction saw.
//!
//! The refresh reads the lake only to build the views. Whether they still
//! fit is checked by each query in its own transaction
//! ([`Refresher::misfit`]): a transaction of its own for that would cost
//! every query about ten round trips to the catalog.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::{Mutex, MutexGuard};
use std::time::{Duration, Instant};

use anyhow::Result;
use duckdb::Connection;
use herdlake_ingest::{Decoded, PendingChanges, write_pending};
use herdlake_lake::TableLayout;

use crate::sandbox::PIN_TABLE;
use crate::views::{
    current_snapshot, load_layouts, pending_table, rebuild_sql, schema_version, view_sql,
};

/// (schema, view) of every user view, unquoted.
type Views = BTreeSet<(String, String)>;

/// How long views go on reading a copy that became empty. Replacing a view
/// reads the lake while other queries wait, so a table written now and
/// then shall not have its views replaced at every commit.
const KEEP_MERGED: Duration = Duration::from_secs(60);

pub(crate) struct Refresher {
    state: Mutex<State>,
    #[cfg(feature = "test-hooks")]
    hook: Mutex<Option<crate::Hook>>,
}

struct State {
    conn: Connection,
    /// What the copy was made from; `None` forces a refresh.
    generation: Option<u64>,
    /// The lake snapshot the views were built from; `None` forces a
    /// rebuild.
    built: Option<i64>,
    /// The newest snapshot whose schema version was read, and that version.
    latest: Option<(i64, i64)>,
    layouts: Vec<TableLayout>,
    views: Views,
    /// Pending tables (quoted names) that hold rows.
    filled: BTreeSet<String>,
    /// Pending tables the views read, with the last time each was seen to
    /// hold rows; every filled one is among them.
    merged: BTreeMap<String, Instant>,
    keep_merged: Duration,
    /// Pending tables `p0..copies` exist.
    copies: usize,
}

impl State {
    /// Whether views read a copy that has been empty for long.
    fn unmerge_due(&self) -> bool {
        self.merged
            .iter()
            .any(|(t, seen)| !self.filled.contains(t) && seen.elapsed() >= self.keep_merged)
    }
}

/// Matching is ASCII case-insensitive, like DuckDB identifiers.
fn table_key(source: &str, table: &str) -> (String, String) {
    (source.to_ascii_lowercase(), table.to_ascii_lowercase())
}

impl Refresher {
    pub(crate) fn new(conn: Connection) -> Self {
        Self {
            state: Mutex::new(State {
                conn,
                generation: None,
                built: None,
                latest: None,
                layouts: Vec::new(),
                views: BTreeSet::new(),
                filled: BTreeSet::new(),
                merged: BTreeMap::new(),
                keep_merged: KEEP_MERGED,
                copies: 0,
            }),
            #[cfg(feature = "test-hooks")]
            hook: Mutex::new(None),
        }
    }

    #[cfg(feature = "test-hooks")]
    pub(crate) fn during_next_refresh(&self, f: crate::Hook) {
        *self.hook.lock().unwrap_or_else(|e| e.into_inner()) = Some(f);
    }

    #[cfg(feature = "test-hooks")]
    pub(crate) fn keep_merged(&self, time: Duration) {
        self.lock().keep_merged = time;
    }

    #[cfg(feature = "test-hooks")]
    pub(crate) fn merged(&self) -> usize {
        self.lock().merged.len()
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        match self.state.lock() {
            Ok(st) => st,
            Err(poisoned) => {
                // A refresh panicked, perhaps inside its transaction: end
                // that transaction and start over.
                self.state.clear_poison();
                let mut st = poisoned.into_inner();
                let _ = st.conn.execute_batch("ROLLBACK");
                st.generation = None;
                st.built = None;
                st
            }
        }
    }

    /// Brings the buffer copy up to date, and with `misfit` (from
    /// [`Refresher::misfit`]) also the views, unless another query rebuilt
    /// them since. Does nothing when neither is needed.
    pub(crate) fn refresh(&self, pending: &dyn PendingChanges, misfit: Option<i64>) -> Result<()> {
        let mut st = self.lock();
        let rebuild = match (st.built, misfit) {
            (None, _) => true,
            (Some(built), Some(seen)) => built < seen,
            (Some(_), None) => false,
        };
        if !rebuild && !st.unmerge_due() && st.generation == Some(pending.generation()) {
            return Ok(());
        }
        // Fails with "no transaction is active" unless an earlier refresh
        // left one open; either way BEGIN then starts clean.
        let _ = st.conn.execute_batch("ROLLBACK");
        st.conn.execute_batch("BEGIN TRANSACTION")?;
        let done = self.refresh_in_txn(&mut st, pending, rebuild, misfit.is_some());
        if done.is_err() {
            let _ = st.conn.execute_batch("ROLLBACK");
            st.built = None;
        }
        done
    }

    /// The lake snapshot of `conn`'s open transaction when the views that
    /// transaction sees were built for another schema of the lake.
    pub(crate) fn misfit(&self, conn: &Connection) -> Result<Option<i64>> {
        let (built, version): (i64, Option<i64>) = conn.query_row(
            &format!("SELECT snapshot, version FROM {PIN_TABLE}"),
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        let now = current_snapshot(conn)?;
        if now == built {
            return Ok(None);
        }
        let Some(version) = version else {
            return Ok(Some(now));
        };
        let known = self.lock().latest;
        let current = match known {
            Some((snapshot, v)) if snapshot == now => v,
            _ => {
                let v = schema_version(conn)?;
                self.lock().latest = Some((now, v));
                v
            }
        };
        Ok((current != version).then_some(now))
    }

    /// Ends with the COMMIT. The version of the lake's schema is read only
    /// `with_version`: the first build does without, and the first query
    /// that finds a newer snapshot rebuilds.
    fn refresh_in_txn(
        &self,
        st: &mut State,
        pending: &dyn PendingChanges,
        rebuild: bool,
        with_version: bool,
    ) -> Result<()> {
        // Read before the copy: a change after it moves the generation
        // again, so the next refresh sees it.
        let generation = pending.generation();
        st.generation = None;
        let mut built = None;
        if rebuild {
            st.built = None;
            let snapshot = current_snapshot(&st.conn)?;
            let version = match with_version {
                true => Some(schema_version(&st.conn)?),
                false => None,
            };
            st.conn.execute_batch(&format!(
                "DELETE FROM {PIN_TABLE}; INSERT INTO {PIN_TABLE} VALUES ({snapshot}, {});",
                version.map_or("NULL".to_owned(), |v| v.to_string())
            ))?;
            st.layouts = load_layouts(&st.conn)?;
            built = Some(snapshot);
        }
        let copy = pending.copy();
        let mut by_table: HashMap<(String, String), Vec<&Decoded>> = HashMap::new();
        for c in &copy {
            by_table
                .entry(table_key(&c.key.0, &c.table))
                .or_default()
                .push(c);
        }

        #[cfg(feature = "test-hooks")]
        {
            let hook = self.hook.lock().unwrap_or_else(|e| e.into_inner()).take();
            if let Some(hook) = hook {
                hook();
            }
        }
        let mut filled = BTreeSet::new();
        for (index, layout) in st.layouts.iter().enumerate() {
            let target = pending_table(index);
            let rows = by_table
                .get(&table_key(&layout.source, &layout.table))
                .map(Vec::as_slice)
                .unwrap_or_default();
            // An empty table stays empty unless the views are rebuilt (a
            // new table needs its copy before its view).
            if rows.is_empty() && !rebuild && !st.filled.contains(&target) {
                continue;
            }
            write_pending(&st.conn, &target, layout, rows)?;
            if !rows.is_empty() {
                filled.insert(target);
            }
        }
        let now = Instant::now();
        let mut merged = st.merged.clone();
        merged.extend(filled.union(&st.filled).map(|t| (t.clone(), now)));
        merged.retain(|t, seen| filled.contains(t) || now - *seen < st.keep_merged);
        // Rows of tables the lake does not have yet wait for the refresh
        // after the table is created.
        let mut views = None;
        if rebuild {
            let (mut sql, built) = rebuild_sql(&st.views, &st.layouts, &|i| {
                merged.contains_key(&pending_table(i))
            });
            for index in st.layouts.len()..st.copies {
                sql += &format!("DROP TABLE IF EXISTS {};\n", pending_table(index));
            }
            st.conn.execute_batch(&sql)?;
            views = Some(built);
        } else {
            let sql: String = st
                .layouts
                .iter()
                .enumerate()
                .filter(|(i, _)| {
                    let table = pending_table(*i);
                    merged.contains_key(&table) != st.merged.contains_key(&table)
                })
                .map(|(i, layout)| view_sql(i, layout, merged.contains_key(&pending_table(i))))
                .collect();
            st.conn.execute_batch(&sql)?;
        }
        st.conn.execute_batch("COMMIT")?;
        st.filled = filled;
        st.merged = merged;
        if let Some(views) = views {
            st.views = views;
            st.copies = st.layouts.len();
        }
        if built.is_some() {
            st.built = built;
        }
        st.generation = Some(generation);
        Ok(())
    }
}
