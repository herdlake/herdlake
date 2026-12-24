//! Changes not committed yet, and the one conversion that turns changes
//! into segment-shaped rows. The commit path stages its batches with it
//! (see [`crate::Committer`]); the query side writes a copy of the buffer
//! with it ([`write_pending`]), so both see a change the same way.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use anyhow::Result;
use duckdb::types::Value as DbValue;
use duckdb::{Connection, appender_params_from_iter};
use herdlake_core::Value;
use herdlake_lake::TableLayout;

use crate::buffer::Buffer;
use crate::commit::{ToLake, op_code, quote, rowid_of};
use crate::decode::Decoded;

/// Where the query side reads changes that are not committed yet. The open
/// source build reads the ingest buffer of its own process.
pub trait PendingChanges: Send + Sync {
    /// Every change not committed yet, per database in seq order. A change
    /// may stay listed after its commit (the query drops it by the
    /// committed positions of its lake snapshot), but must not leave the
    /// list before its commit is visible in the lake: a query in between
    /// would show the row's older value.
    fn copy(&self) -> Vec<Decoded>;
    /// Moves whenever the result of [`PendingChanges::copy`] may have
    /// changed; equal values mean the same changes.
    fn generation(&self) -> u64;
}

impl PendingChanges for Buffer {
    fn copy(&self) -> Vec<Decoded> {
        Buffer::pending(self)
    }

    fn generation(&self) -> u64 {
        Buffer::generation(self)
    }
}

/// Values for columns a change lacks: (source column, value). The commit
/// path gives defaults of columns added after the change was recorded.
pub(crate) type MissingColumns<'a> = &'a dyn Fn(&Decoded) -> Vec<(String, Value)>;

/// Writes the changes of one table into `memory.main.<stage>`, with the
/// log columns, `_hl_ts` in milliseconds, the business columns as `c<j>`
/// and `_hl_mismatch`. Only the last version of each key in `changes` gets
/// its business columns; older versions keep only the log columns.
/// Returns the number of values that did not fit their column.
pub(crate) fn stage_rows(
    conn: &Connection,
    stage: &str,
    layout: &TableLayout,
    changes: &[&Decoded],
    missing: MissingColumns<'_>,
) -> Result<u64> {
    let mut cols = String::from(
        "_hl_tenant VARCHAR, _hl_db VARCHAR, _hl_seq BIGINT, _hl_op VARCHAR, _hl_pk VARCHAR, \
         _hl_cols VARCHAR, _hl_row VARCHAR, _hl_schema_ver BIGINT, _hl_ts BIGINT, _hl_rowid BIGINT",
    );
    for (j, c) in layout.columns.iter().enumerate() {
        cols += &format!(", c{j} {}", c.ty.sql());
    }
    cols += ", _hl_mismatch VARCHAR";
    conn.execute_batch(&format!(
        "CREATE OR REPLACE TABLE memory.main.{stage} ({cols})"
    ))?;

    let to_lake = ToLake::new(layout);
    let mut latest = vec![false; changes.len()];
    let mut seen = HashSet::new();
    for (i, c) in changes.iter().enumerate().rev() {
        latest[i] = seen.insert((&*c.key.1, c.pk.as_str()));
    }
    let mut names_json: HashMap<*const [String], String> = HashMap::new();
    let mut mismatches = 0;
    let mut app = conn.appender(stage)?;
    for (c, &is_latest) in changes.iter().zip(&latest) {
        let cols_json = match names_json.get(&Arc::as_ptr(&c.cols)) {
            Some(j) => j.clone(),
            None => {
                let j = serde_json::to_string(&*c.cols)?;
                names_json.insert(Arc::as_ptr(&c.cols), j.clone());
                j
            }
        };
        let rowid = rowid_of(layout, &c.pk)?;
        let mut row = vec![
            DbValue::Text(c.tenant.to_string()),
            DbValue::Text(c.key.1.to_string()),
            DbValue::BigInt(c.seq),
            DbValue::Text(op_code(c.op).to_owned()),
            DbValue::Text(c.pk.clone()),
            DbValue::Text(cols_json),
            c.row.clone().map_or(DbValue::Null, DbValue::Text),
            DbValue::BigInt(c.schema_ver),
            DbValue::BigInt(c.ts_ms),
            rowid,
        ];
        let (cells, mismatch, misfits) = match (is_latest, &c.values) {
            (true, Some(values)) => {
                let extra = missing(c);
                if extra.is_empty() {
                    to_lake.convert(&c.cols, values)
                } else {
                    let mut cols = c.cols.to_vec();
                    let mut values = values.clone();
                    for (column, value) in extra {
                        cols.push(column);
                        values.push(value);
                    }
                    to_lake.convert(&cols, &values)
                }
            }
            _ => (vec![DbValue::Null; layout.columns.len()], DbValue::Null, 0),
        };
        mismatches += misfits;
        row.extend(cells);
        row.push(mismatch);
        app.append_row(appender_params_from_iter(row))?;
    }
    app.flush()?;
    Ok(mismatches)
}

/// The segment columns of `layout` in table order, each with the
/// expression that computes it from a table written by [`stage_rows`].
/// `batch` and `committed_at` are SQL expressions for `_hl_batch` and
/// `_hl_committed_at`.
pub(crate) fn segment_columns(
    layout: &TableLayout,
    batch: &str,
    committed_at: &str,
) -> Vec<(String, String)> {
    let mut out: Vec<(String, String)> = [
        ("_hl_tenant", "_hl_tenant"),
        ("_hl_db", "_hl_db"),
        ("_hl_seq", "_hl_seq"),
        ("_hl_batch", batch),
        ("_hl_op", "_hl_op"),
        ("_hl_pk", "_hl_pk"),
        ("_hl_cols", "_hl_cols"),
        ("_hl_row", "_hl_row"),
        ("_hl_schema_ver", "_hl_schema_ver"),
        ("_hl_ts", "epoch_ms(_hl_ts)"),
        ("_hl_committed_at", committed_at),
    ]
    .iter()
    .map(|(c, e)| ((*c).to_owned(), (*e).to_owned()))
    .collect();
    if layout.rowid {
        out.push(("_hl_rowid".to_owned(), "_hl_rowid".to_owned()));
    }
    for (j, c) in layout.columns.iter().enumerate() {
        out.push((quote(&c.lake), format!("c{j}")));
    }
    out.push(("_hl_mismatch".to_owned(), "_hl_mismatch".to_owned()));
    out
}

/// Names the stage tables of [`write_pending`], so connections that share
/// the memory database never write to the same one.
static NEXT_STAGE: AtomicU64 = AtomicU64::new(0);

/// Replaces table `target` with `changes` (all of `layout`'s table) as
/// rows shaped like the table's segments: the same columns, values
/// converted by the same code as the commit path. `_hl_batch` is
/// `i64::MAX`, so the rows sort newer than any committed one, and
/// `_hl_committed_at` is NULL. Pass the changes in buffer order: the last
/// change of a key is its newest. Columns added after a change was
/// recorded stay NULL (the commit path fills in their defaults).
pub fn write_pending(
    conn: &Connection,
    target: &str,
    layout: &TableLayout,
    changes: &[&Decoded],
) -> Result<()> {
    let stage = format!(
        "hl_pending_stage_{}",
        NEXT_STAGE.fetch_add(1, Ordering::Relaxed)
    );
    let run = || -> Result<()> {
        stage_rows(conn, &stage, layout, changes, &|_| Vec::new())?;
        let select = segment_columns(layout, &format!("{}::BIGINT", i64::MAX), "NULL::TIMESTAMP")
            .into_iter()
            .map(|(col, expr)| format!("{expr} AS {col}"))
            .collect::<Vec<_>>()
            .join(", ");
        conn.execute_batch(&format!(
            "CREATE OR REPLACE TABLE {target} AS SELECT {select} FROM memory.main.{stage}"
        ))?;
        Ok(())
    };
    let done = run();
    let _ = conn.execute_batch(&format!("DROP TABLE IF EXISTS memory.main.{stage}"));
    done
}
