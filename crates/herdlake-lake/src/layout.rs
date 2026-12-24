use std::collections::BTreeSet;

use anyhow::{Result, bail};
use duckdb::Connection;
use herdlake_core::{INTERNAL_COLUMNS, LakeType, Table, lake_column, lake_table, log_table};

/// One business column. `lake` is the column name in the lake.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LakeColumn {
    pub source: String,
    pub lake: String,
    pub ty: LakeType,
}

/// Where a source table lives in the lake. `lake`, `log`, `segments` and
/// `snap` are fully qualified and quoted (`lake."src"."orders"`), ready to
/// paste into SQL.
///
/// - `lake` and `log` are in the schema named after the source.
/// - Segments and the snapshot stage are in schema `_hl_<source>`, under
///   `seg0$<lake table>`, `seg1$<lake table>` and `snap$<lake table>`; the
///   fixed prefix keeps the map injective whatever the source tables are
///   called.
/// - Segment tables name the log-only columns `_hl_op`, `_hl_cols`, `_hl_row`,
///   `_hl_schema_ver`, `_hl_ts` (the log's `pk` is `_hl_pk`), because a
///   business column may be called `op`, `ts` or `row`. Business column
///   names never start with `_hl_`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableLayout {
    pub source: String,
    pub table: String,
    pub lake: String,
    pub log: String,
    pub segments: [String; 2],
    pub snap: String,
    /// Rows are identified by rowid: the tables carry `_hl_rowid`.
    pub rowid: bool,
    pub columns: Vec<LakeColumn>,
}

pub struct Catalog<'a> {
    pub(crate) conn: &'a Connection,
}

pub(crate) fn quote(ident: &str) -> String {
    format!("\"{}\"", ident.replace('"', "\"\""))
}

fn qualified(schema: &str, table: &str) -> String {
    format!("lake.{}.{}", quote(schema), quote(table))
}

fn internal_schema(source: &str) -> String {
    format!("_hl_{source}")
}

/// Unquoted (schema, table) names of the five lake tables of a source
/// table, in the order state, log, segment 0, segment 1, snapshot stage.
pub(crate) fn raw_names(source: &str, table: &str) -> [(String, String); 5] {
    let lake = lake_table(table);
    let hidden = internal_schema(source);
    [
        (source.to_owned(), lake.clone()),
        (source.to_owned(), log_table(table)),
        (hidden.clone(), format!("seg0${lake}")),
        (hidden.clone(), format!("seg1${lake}")),
        (hidden, format!("snap${lake}")),
    ]
}

pub(crate) fn check_source(source: &str) -> Result<()> {
    let lower = source.to_ascii_lowercase();
    if source.is_empty() || lower.starts_with("_hl_") || lower == "_herdlake" || lower == "herdlake"
    {
        bail!("source name {source:?} is reserved or empty");
    }
    Ok(())
}

/// The source table a lake table name belongs to; `None` for change logs.
/// Inverts [`lake_table`] and tells it apart from [`log_table`]: a lake
/// table never ends in `_changes`, a log always does.
fn source_table(lake: &str) -> Option<String> {
    let lower = lake.to_ascii_lowercase();
    if lower.ends_with("_changes") {
        return None;
    }
    if lower.trim_end_matches('_').ends_with("_changes") {
        Some(lake[..lake.len() - 1].to_owned())
    } else {
        Some(lake.to_owned())
    }
}

fn type_from_duckdb(name: &str) -> Result<LakeType> {
    LakeType::parse(name).ok_or_else(|| anyhow::anyhow!("lake column has unsupported type {name}"))
}

fn is_internal(name: &str) -> bool {
    INTERNAL_COLUMNS
        .iter()
        .any(|c| c.eq_ignore_ascii_case(name))
}

const STATE_HEAD: &str = "_hl_tenant VARCHAR, _hl_db VARCHAR, _hl_pk VARCHAR";
const STATE_TAIL: &str = "_hl_seq BIGINT, _hl_committed_at TIMESTAMP, _hl_mismatch VARCHAR";

impl<'a> Catalog<'a> {
    pub fn new(conn: &'a Connection) -> Self {
        Self { conn }
    }

    /// Whether [`Catalog::ensure_internal`] has no table or column to
    /// create. Cheap in a transaction that reads more: creating what is
    /// there already costs a transaction that writes.
    pub fn has_internal(&self) -> Result<bool> {
        let mut st = self.conn.prepare(
            "SELECT table_name || '.' || column_name FROM information_schema.columns \
             WHERE table_catalog = 'lake' AND table_schema = '_herdlake'",
        )?;
        let there: BTreeSet<String> = st.query_map([], |r| r.get(0))?.collect::<Result<_, _>>()?;
        Ok([
            "offsets.nonce",
            "offsets.locator",
            "offsets.batch",
            "offset_log.positions",
            "state.v",
            "snapshots.status",
            "schema_pending.kind",
        ]
        .iter()
        .all(|c| there.contains(*c)))
    }

    /// Creates the `_herdlake` schema and tables if they are missing.
    pub fn ensure_internal(&self) -> Result<()> {
        self.conn.execute_batch(
            "BEGIN;
             CREATE SCHEMA IF NOT EXISTS lake._herdlake;
             CREATE TABLE IF NOT EXISTS lake._herdlake.offsets (source VARCHAR, db VARCHAR, seq BIGINT, nonce VARCHAR, locator VARCHAR, batch BIGINT);
             CREATE TABLE IF NOT EXISTS lake._herdlake.offset_log (batch BIGINT, positions VARCHAR);
             CREATE TABLE IF NOT EXISTS lake._herdlake.state (k VARCHAR, v BIGINT);
             CREATE TABLE IF NOT EXISTS lake._herdlake.snapshots (source VARCHAR, db VARCHAR, gen BIGINT, tables VARCHAR, start_seq BIGINT, progress VARCHAR, status VARCHAR);
             CREATE TABLE IF NOT EXISTS lake._herdlake.schema_pending (source VARCHAR, db VARCHAR, tbl VARCHAR, kind VARCHAR);
             INSERT INTO lake._herdlake.state SELECT 'next_batch', 0 WHERE NOT EXISTS (SELECT 1 FROM lake._herdlake.state WHERE k = 'next_batch');
             COMMIT;",
        ).map_err(|e| self.rollback(e))?;
        // Lakes made before positions carried the locator of their
        // database, or the batch that wrote them.
        let offsets = self.describe("_herdlake", "offsets")?;
        for column in ["locator VARCHAR", "batch BIGINT"] {
            let name = column.split(' ').next().unwrap_or(column);
            if !offsets.iter().any(|(c, _)| c.eq_ignore_ascii_case(name)) {
                self.conn.execute_batch(&format!(
                    "ALTER TABLE lake._herdlake.offsets ADD COLUMN IF NOT EXISTS {column}"
                ))?;
            }
        }
        Ok(())
    }

    /// [`Catalog::tables`] and [`Catalog::layout`] of every one of
    /// `sources`, from one snapshot of the lake.
    pub fn layouts(&self, sources: &[String]) -> Result<Vec<TableLayout>> {
        read_txn(self.conn, || {
            let mut out = Vec::new();
            for source in sources {
                out.extend(self.source_layouts(source)?);
            }
            Ok(out)
        })
    }

    /// The layouts of one source, in table order. Run it in a transaction:
    /// every table takes a statement of its own.
    pub fn source_layouts(&self, source: &str) -> Result<Vec<TableLayout>> {
        let mut out = Vec::new();
        for table in self.tables(source)? {
            out.extend(self.layout(source, &table)?);
        }
        Ok(out)
    }

    fn rollback(&self, e: duckdb::Error) -> anyhow::Error {
        // Fails when the transaction already ended, which is fine.
        let _ = self.conn.execute_batch("ROLLBACK");
        e.into()
    }

    /// Columns of a lake table in table order: (name, data_type).
    pub(crate) fn describe(&self, schema: &str, table: &str) -> Result<Vec<(String, String)>> {
        let mut stmt = self.conn.prepare(
            "SELECT column_name, data_type FROM information_schema.columns \
             WHERE table_catalog = 'lake' AND lower(table_schema) = lower(?) AND lower(table_name) = lower(?) \
             ORDER BY ordinal_position",
        )?;
        let rows = stmt.query_map([schema, table], |r| Ok((r.get(0)?, r.get(1)?)))?;
        Ok(rows.collect::<Result<_, _>>()?)
    }

    fn names(source: &str, table: &str, columns: Vec<LakeColumn>, rowid: bool) -> TableLayout {
        let [lake, log, seg0, seg1, snap] =
            raw_names(source, table).map(|(s, t)| qualified(&s, &t));
        TableLayout {
            source: source.to_owned(),
            table: table.to_owned(),
            lake,
            log,
            segments: [seg0, seg1],
            snap,
            rowid,
            columns,
        }
    }

    /// The layout of a table that `ensure_table` created, read back from the
    /// lake; `None` when the table does not exist.
    pub fn layout(&self, source: &str, table: &str) -> Result<Option<TableLayout>> {
        let existing = self.describe(source, &lake_table(table))?;
        if existing.is_empty() {
            return Ok(None);
        }
        let rowid = existing.iter().any(|(n, _)| n == "_hl_rowid");
        let mut columns = Vec::new();
        for (name, ty) in existing.iter().filter(|(n, _)| !is_internal(n)) {
            let src = name.strip_prefix("_hl_").unwrap_or(name);
            columns.push(LakeColumn {
                source: src.to_owned(),
                lake: name.clone(),
                ty: type_from_duckdb(ty)?,
            });
        }
        Ok(Some(Self::names(source, table, columns, rowid)))
    }

    /// The source tables that have lake tables under `source`, sorted.
    pub fn tables(&self, source: &str) -> Result<Vec<String>> {
        let mut stmt = self.conn.prepare(
            "SELECT DISTINCT table_name FROM information_schema.tables \
             WHERE table_catalog = 'lake' AND lower(table_schema) = lower(?)",
        )?;
        let names: Vec<String> = stmt
            .query_map([source], |r| r.get(0))?
            .collect::<Result<_, _>>()?;
        let mut out: Vec<String> = names.iter().filter_map(|n| source_table(n)).collect();
        out.sort();
        out.dedup();
        Ok(out)
    }

    /// Creates the five lake tables of `table`, or adds the columns the lake
    /// lacks, in one transaction. A column that exists keeps its type;
    /// `ty` is asked only for new columns.
    pub fn ensure_table(
        &self,
        source: &str,
        table: &Table,
        ty: &dyn Fn(&str) -> LakeType,
    ) -> Result<TableLayout> {
        self.ensure_table_and(source, table, ty, &|_| String::new())
    }

    /// [`Catalog::ensure_table`], with the statements `extra` returns for
    /// the resulting layout run in the same transaction, after the tables
    /// and columns exist.
    pub fn ensure_table_and(
        &self,
        source: &str,
        table: &Table,
        ty: &dyn Fn(&str) -> LakeType,
        extra: &dyn Fn(&TableLayout) -> String,
    ) -> Result<TableLayout> {
        check_source(source)?;
        let existing = self.describe(source, &lake_table(&table.name))?;
        let rowid = if existing.is_empty() {
            table.rowid_pk
        } else {
            existing.iter().any(|(n, _)| n == "_hl_rowid")
        };
        // The union: columns the lake already has (any tenant), then new ones.
        let mut columns = Vec::new();
        for (name, t) in existing.iter().filter(|(n, _)| !is_internal(n)) {
            columns.push(LakeColumn {
                source: name.strip_prefix("_hl_").unwrap_or(name).to_owned(),
                lake: name.clone(),
                ty: type_from_duckdb(t)?,
            });
        }
        for c in &table.columns {
            let lake = lake_column(&c.name);
            if !columns.iter().any(|k| k.lake.eq_ignore_ascii_case(&lake)) {
                columns.push(LakeColumn {
                    source: c.name.clone(),
                    lake,
                    ty: ty(&c.name),
                });
            }
        }
        let planned = Self::names(source, &table.name, columns, rowid);
        let hidden = internal_schema(source);
        let biz: Vec<(String, String)> = planned
            .columns
            .iter()
            .map(|c| (quote(&c.lake), c.ty.sql().to_owned()))
            .collect();
        let rowid_col = if rowid { ", _hl_rowid BIGINT" } else { "" };
        let biz_sql = biz
            .iter()
            .map(|(n, t)| format!("{n} {t}"))
            .collect::<Vec<_>>()
            .join(", ");
        let biz_sql = if biz_sql.is_empty() {
            String::new()
        } else {
            format!(", {biz_sql}")
        };
        let state_cols = format!("{STATE_HEAD}{rowid_col}{biz_sql}, {STATE_TAIL}");
        let log_cols = "_hl_tenant VARCHAR, _hl_db VARCHAR, _hl_seq BIGINT, _hl_batch BIGINT, op VARCHAR, \
                        pk VARCHAR, cols VARCHAR, row VARCHAR, schema_ver BIGINT, ts TIMESTAMP, _hl_committed_at TIMESTAMP"
            .to_owned();
        let seg_cols = format!(
            "_hl_tenant VARCHAR, _hl_db VARCHAR, _hl_seq BIGINT, _hl_batch BIGINT, _hl_op VARCHAR, \
             _hl_pk VARCHAR, _hl_cols VARCHAR, _hl_row VARCHAR, _hl_schema_ver BIGINT, _hl_ts TIMESTAMP, \
             _hl_committed_at TIMESTAMP{rowid_col}{biz_sql}, _hl_mismatch VARCHAR"
        );
        let snap_cols = format!("{state_cols}, _hl_gen BIGINT");

        let mut sql = format!(
            "BEGIN; CREATE SCHEMA IF NOT EXISTS lake.{}; CREATE SCHEMA IF NOT EXISTS lake.{};\n",
            quote(source),
            quote(&hidden)
        );
        let lake_name = lake_table(&table.name);
        let log_name = log_table(&table.name);
        let plan: [(&str, String, &String, &str); 5] = [
            (source, lake_name.clone(), &state_cols, &planned.lake),
            (source, log_name, &log_cols, &planned.log),
            (
                &hidden,
                format!("seg0${lake_name}"),
                &seg_cols,
                &planned.segments[0],
            ),
            (
                &hidden,
                format!("seg1${lake_name}"),
                &seg_cols,
                &planned.segments[1],
            ),
            (
                &hidden,
                format!("snap${lake_name}"),
                &snap_cols,
                &planned.snap,
            ),
        ];
        for (idx, (schema, name, cols, q)) in plan.iter().enumerate() {
            let have = self.describe(schema, name)?;
            if have.is_empty() {
                sql += &format!("CREATE TABLE {q} ({cols});\n");
            } else if idx != 1 {
                // The log has no business columns.
                for (lake_name, ty) in &biz {
                    let bare = lake_name.trim_matches('"').replace("\"\"", "\"");
                    if !have.iter().any(|(n, _)| n.eq_ignore_ascii_case(&bare)) {
                        sql += &format!("ALTER TABLE {q} ADD COLUMN {lake_name} {ty};\n");
                    }
                }
            }
        }
        sql += &extra(&planned);
        sql += "\nCOMMIT;";
        self.conn
            .execute_batch(&sql)
            .map_err(|e| self.rollback(e))?;
        // The union over all tenants, not just the columns of `table`.
        self.layout(source, &table.name)?
            .ok_or_else(|| anyhow::anyhow!("table {} vanished after creation", table.name))
    }
}

/// Runs `read` in one transaction of `conn`. Every transaction on the lake
/// costs about nine round trips to the catalog database before it reads
/// anything, so reads that belong together share one. Not for writes: the
/// transaction is rolled back.
pub fn read_txn<T>(conn: &Connection, read: impl FnOnce() -> Result<T>) -> Result<T> {
    conn.execute_batch("BEGIN")?;
    let out = read();
    // Fails when the read ended the transaction, which is fine.
    let _ = conn.execute_batch("ROLLBACK");
    out
}
