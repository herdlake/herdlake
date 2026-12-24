//! Source schema changes. A table that only gained columns at its end gets
//! them in the lake in place, with the column default filled into the rows
//! that existed before; any other change (new, dropped or reshaped table)
//! is handled by snapshotting the affected tables again.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::{Arc, mpsc};

use anyhow::{Result, anyhow, bail};
use duckdb::Connection;
use herdlake_core::{
    Cell, Column, LakeType, SqlValue, Table, Value, convert, declared_type, decode_row,
    default_values_sql, inferred_type, lake_column, max_seq_sql, mismatch_json,
};
use herdlake_lake::{Catalog, DbRows, TableLayout, read_txn};
use herdlake_sources::{Client, install_with_probe};

use crate::asks::{Answer, What};
use crate::decode::DbKey;
use crate::poll::{DbState, SchemaCache};
use crate::snapshot::{LakeOffset, SnapshotWriter};

/// Work for the commit thread, applied in order before its next commit
/// (see [`crate::Committer::prepare`]), so a request lands before the
/// database's later changes.
#[derive(Debug, Clone, PartialEq)]
pub enum LakeRequest {
    /// Add `defaults`' columns to the lake tables of `table` and set them to
    /// the default in every row of the database with `_hl_seq <= upto_seq`
    /// (current state, both segments and the snapshot stage); changes up to
    /// `upto_seq` committed later get the default too. Those rows were
    /// written while the column did not exist, so SQLite gives them the
    /// default.
    AddColumns {
        key: DbKey,
        table: String,
        defaults: Vec<(String, Value)>,
        upto_seq: i64,
    },
}

/// Sends [`LakeRequest`]s to the committer that made it
/// ([`crate::Committer::requests`]).
#[derive(Debug, Clone)]
pub struct LakeRequests(pub(crate) mpsc::Sender<LakeRequest>);

impl LakeRequests {
    pub fn send(&self, request: LakeRequest) -> Result<()> {
        self.0
            .send(request)
            .map_err(|_| anyhow!("the committer stopped"))
    }
}

/// What [`handle_schema_change`] did and what the caller still has to do.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SchemaAction {
    /// Capture was reinstalled; nothing else changed for the lake.
    None,
    /// Columns were appended to these tables: (table, columns). Requests to
    /// add them were sent; nothing else to do.
    ColumnsAdded(Vec<(String, Vec<String>)>),
    /// Snapshot these tables again with [`crate::start_snapshot`]
    /// (`SnapshotReason::SchemaChanged`, `Some(tables)`). Dropped tables are
    /// listed too: their snapshot is empty and removes the database's rows.
    /// Requests for columns appended to other tables were sent as well.
    Resnapshot(Vec<String>),
}

/// Why [`crate::start_snapshot`] refused to start, or
/// [`crate::run_snapshot_pages`] to go on; find it in the error chain with
/// `anyhow::Error::chain` and `downcast_ref`. All are retried by the
/// caller.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum SnapshotBlocked {
    /// The source schema differs from the installed one in the cache. Run
    /// [`handle_schema_change`] first and add its tables to the snapshot:
    /// installing over the change would hide it (appended columns would
    /// lose their defaults, new tables would never be snapshotted, dropped
    /// ones would keep their lake rows).
    #[error("the source schema changed since it was cached; handle the change first")]
    SchemaMoved,
    /// Lake requests of the database are not applied yet. A page read now
    /// could carry real values that the request's default fill would then
    /// overwrite. Retry after the committer's next
    /// [`crate::Committer::prepare`], which must run on every commit cycle,
    /// even when the buffer is empty.
    #[error("lake requests of the database are not applied yet")]
    RequestsPending,
    /// A snapshot page was read under another schema version than the
    /// snapshot's first page. Handle the change
    /// ([`handle_schema_change_from`] with [`Detected::Check`]) and start
    /// the snapshot again with the tables it asks for.
    #[error("the schema changed during the snapshot")]
    SchemaChanged,
}

/// How the schema change was found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Detected {
    /// A poll's schema probe changed, in the same source transaction that
    /// read its changes: every change read before was written before the
    /// change of schema.
    Probe,
    /// A periodic full schema read, between polls. Changes applied since
    /// the schema changed may lack an appended column's real values, so an
    /// appended column is handled as a reshaped table.
    Check,
}

enum TableChange {
    Same,
    Appended(Vec<String>),
    Reshaped,
}

/// Compares what the lake keeps of a table: column names and declared
/// types in order, and the key. Unique indexes only affect the triggers.
fn compare(old: &Table, new: &Table) -> TableChange {
    if old.pk != new.pk
        || old.rowid_pk != new.rowid_pk
        || new.columns.len() < old.columns.len()
        || old
            .columns
            .iter()
            .zip(&new.columns)
            .any(|(o, n)| o.name != n.name || o.declared_type != n.declared_type)
    {
        return TableChange::Reshaped;
    }
    if new.columns.len() == old.columns.len() {
        TableChange::Same
    } else {
        TableChange::Appended(
            new.columns[old.columns.len()..]
                .iter()
                .map(|c| c.name.clone())
                .collect(),
        )
    }
}

/// [`handle_schema_change_from`] for a change found by a poll's schema probe
/// (`PollOutcome::SchemaChanged`).
pub async fn handle_schema_change(
    client: &Client,
    state: &mut DbState,
    writer: &SnapshotWriter,
    requests: &LakeRequests,
) -> Result<SchemaAction> {
    handle_schema_change_from(client, state, writer, requests, Detected::Probe).await
}

/// Reinstalls capture, compares the new schema with the cached one and
/// updates the cache.
///
/// - A table whose columns were only appended (names, declared types and
///   key of the other columns unchanged) found by [`Detected::Probe`]: the
///   defaults of the new columns are read from the source and an
///   [`LakeRequest::AddColumns`] is sent. `upto_seq` is the newest change
///   seq after the reinstall (at least `state.read`): every change up to it
///   was either written before the ALTER, or recorded by the old triggers
///   at the old schema version, which the poll reads back with the new
///   columns.
/// - Any other change, a new table, a dropped table, or an appended column
///   found by [`Detected::Check`]: the table is listed for a new snapshot.
///
/// `state.read` does not move. On error nothing is cached, so the poll keeps
/// returning `SchemaChanged` and the call can be repeated. Without an
/// installed schema in the cache (nothing to compare with) every captured
/// table is listed for a new snapshot.
pub async fn handle_schema_change_from(
    client: &Client,
    state: &mut DbState,
    writer: &SnapshotWriter,
    requests: &LakeRequests,
    detected: Detected,
) -> Result<SchemaAction> {
    let known = state.schema.installed_fingerprint().is_some();
    let old: HashMap<String, Arc<Table>> = state
        .schema
        .tables()
        .into_iter()
        .map(|t| (t.name.clone(), t))
        .collect();
    // A marker left by an attempt that may have reinstalled: which tables
    // lost their triggers before it is unknown.
    let key = state.key.clone();
    let before = writer
        .call(move |conn| read_pending(conn, &key.0, &key.1))
        .await?;
    mark_reinstalling(writer, &state.key).await?;
    let installed = install_with_probe(client, &state.db, writer.limits()).await?;
    let report = &installed.report;

    let mut added: Vec<(String, Vec<String>)> = Vec::new();
    let mut resnapshot: BTreeSet<String> = installed.unguarded.iter().cloned().collect();
    if before.all {
        resnapshot.extend(report.tables.iter().map(|t| t.name.clone()));
        resnapshot.extend(old.keys().cloned());
    }
    for table in &report.tables {
        let change = match old.get(&table.name) {
            Some(o) if known => compare(o, table),
            _ => TableChange::Reshaped,
        };
        match change {
            TableChange::Same => {}
            TableChange::Appended(_) if resnapshot.contains(&table.name) => {}
            TableChange::Appended(cols) if detected == Detected::Probe => {
                added.push((table.name.clone(), cols));
            }
            TableChange::Appended(_) | TableChange::Reshaped => {
                resnapshot.insert(table.name.clone());
            }
        }
    }
    for name in old.keys() {
        if !report.tables.iter().any(|t| &t.name == name) {
            resnapshot.insert(name.clone());
        }
    }
    let added_names: Vec<String> = added.iter().map(|(t, _)| t.clone()).collect();
    let resnapshot = record_decisions(writer, &state.key, &resnapshot, &added_names).await?;

    if !added.is_empty() {
        let defs: Vec<&Table> = added
            .iter()
            .map(|(name, _)| {
                report
                    .tables
                    .iter()
                    .find(|t| &t.name == name)
                    .expect("added tables come from the report")
            })
            .collect();
        let mut stmts: Vec<String> = defs
            .iter()
            .zip(&added)
            .map(|(def, (_, cols))| default_values_sql(def, cols))
            .collect();
        stmts.push(max_seq_sql());
        let results = client.batch(&state.db, &stmts).await?;
        let upto_seq = match results.last().and_then(|r| r.get(0, "max_seq")) {
            Some(SqlValue::Int(s)) => (*s).max(state.read),
            _ => bail!("the change sequence could not be read"),
        };
        let mut sends = Vec::new();
        for ((table, cols), rows) in added.iter().zip(&results) {
            let Some(SqlValue::Text(encoded)) = rows.get(0, "defaults") else {
                bail!("the defaults of table {table:?} could not be read");
            };
            // Parser messages may quote values; keep them out.
            let values = decode_row(encoded)
                .map_err(|_| anyhow!("malformed defaults of table {table:?}"))?;
            if values.len() != cols.len() {
                bail!(
                    "table {table:?} returned {} defaults for {} columns",
                    values.len(),
                    cols.len()
                );
            }
            sends.push(LakeRequest::AddColumns {
                key: state.key.clone(),
                table: table.clone(),
                defaults: cols.iter().cloned().zip(values).collect(),
                upto_seq,
            });
        }
        for r in sends {
            // Counted before sending: a snapshot must not start until the
            // committer applied it (see [`SnapshotBlocked::RequestsPending`]).
            state.schema.request_sent();
            if let Err(e) = requests.send(r) {
                state.schema.request_done();
                return Err(e);
            }
        }
    }
    // Columns of the old schema version stay cached for changes recorded
    // under it.
    state.schema.set_installed_probed(&installed);

    Ok(if !resnapshot.is_empty() {
        SchemaAction::Resnapshot(resnapshot.into_iter().collect())
    } else if !added.is_empty() {
        SchemaAction::ColumnsAdded(added)
    } else {
        SchemaAction::None
    })
}

/// Schema decisions of one database stored in `_herdlake.schema_pending`.
#[derive(Debug, Default)]
pub(crate) struct Pending {
    /// A reinstall started and its decisions were not stored.
    all: bool,
    /// Tables to snapshot again, and tables with an `AddColumns` request
    /// not applied yet.
    tables: BTreeSet<String>,
}

impl Pending {
    /// Adds a row of `_herdlake.schema_pending`.
    pub(crate) fn add(&mut self, table: String, kind: &str) {
        if kind == "all" {
            self.all = true;
        } else {
            self.tables.insert(table);
        }
    }
}

fn read_pending(conn: &Connection, source: &str, db: &str) -> Result<Pending> {
    let mut st = conn.prepare(
        "SELECT tbl, kind FROM lake._herdlake.schema_pending WHERE source = ? AND db = ?",
    )?;
    let rows: Vec<(String, String)> = st
        .query_map(duckdb::params![source, db], |r| Ok((r.get(0)?, r.get(1)?)))?
        .collect::<Result<_, _>>()?;
    let mut out = Pending::default();
    for (tbl, kind) in rows {
        out.add(tbl, &kind);
    }
    Ok(out)
}

/// Stores, before a reinstall, that one is under way: if the process stops
/// before [`record_decisions`], [`reconcile`] snapshots the whole database
/// again, since a reinstall hides which tables had lost their triggers.
async fn mark_reinstalling(writer: &SnapshotWriter, key: &DbKey) -> Result<()> {
    writer.ask(key, What::Mark).await.map(|_| ())
}

/// Replaces the reinstall marker with the decisions, in one transaction,
/// and returns every table of the database waiting for a new snapshot.
/// Entries go away with the snapshot row that covers them
/// ([`crate::start_snapshot`]) or, for `added`, with the applied request.
async fn record_decisions(
    writer: &SnapshotWriter,
    key: &DbKey,
    resnapshot: &BTreeSet<String>,
    added: &[String],
) -> Result<BTreeSet<String>> {
    let entries = resnapshot
        .iter()
        .map(|t| (t.clone(), "resnapshot"))
        .chain(added.iter().map(|t| (t.clone(), "add")))
        .collect();
    match writer.ask(key, What::Decide(entries)).await? {
        Answer::Decided(waiting) => Ok(waiting),
        _ => bail!("the wrong answer to a decision"),
    }
}

/// The statement that settles an `AddColumns` entry; runs in the request's
/// own transaction.
pub(crate) fn applied_sql(key: &DbKey, table: &str) -> String {
    format!(
        "DELETE FROM lake._herdlake.schema_pending WHERE source = {} AND db = {} AND tbl = {} AND kind = 'add';\n",
        str_literal(&key.0),
        str_literal(&key.1),
        str_literal(table)
    )
}

/// What the lake holds of one database, for [`reconcile`].
#[derive(Debug, Clone, Default)]
pub struct LakeSchema {
    tables: BTreeMap<String, LakeTable>,
}

#[derive(Debug, Clone)]
struct LakeTable {
    /// The database has rows in the table (state or segments).
    has_rows: bool,
    /// Source names of columns with a non-NULL value in a row of the
    /// database.
    filled: BTreeSet<String>,
}

impl LakeSchema {
    /// Reads every lake table of `source` and what the rows of `db` hold,
    /// by counting them.
    pub fn read(conn: &Connection, source: &str, db: &str) -> Result<Self> {
        let layouts = read_txn(conn, || Catalog::new(conn).source_layouts(source))?;
        let unknown = vec![None; layouts.len()];
        Self::resolve(conn, &layouts, unknown, db)
    }

    /// From what the catalog told of each of `layouts`
    /// ([`herdlake_lake::Registry::rows_of`]); counts the rows of the
    /// others.
    pub fn resolve(
        conn: &Connection,
        layouts: &[TableLayout],
        rows: Vec<Option<DbRows>>,
        db: &str,
    ) -> Result<Self> {
        let rows = read_txn(conn, || {
            layouts
                .iter()
                .zip(rows)
                .map(|(l, known)| known.map_or_else(|| count_rows(conn, l, db), Ok))
                .collect::<Result<Vec<_>>>()
        })?;
        Ok(Self::known(layouts, rows))
    }

    fn known(layouts: &[TableLayout], rows: Vec<DbRows>) -> Self {
        let tables = layouts
            .iter()
            .zip(rows)
            .map(|(layout, rows)| {
                let filled = layout
                    .columns
                    .iter()
                    .filter(|c| rows.filled.contains(&c.lake))
                    .map(|c| c.source.clone())
                    .collect();
                let table = LakeTable {
                    has_rows: rows.has_rows,
                    filled,
                };
                (layout.table.clone(), table)
            })
            .collect();
        Self { tables }
    }
}

fn count_rows(conn: &Connection, layout: &TableLayout, db: &str) -> Result<DbRows> {
    let mut select = String::from("count(*)");
    for c in &layout.columns {
        select += &format!(", count({})", crate::commit::quote(&c.lake));
    }
    let mut cols = String::from("_hl_db");
    for c in &layout.columns {
        cols += &format!(", {}", crate::commit::quote(&c.lake));
    }
    let [seg0, seg1] = &layout.segments;
    let sql = format!(
        "SELECT {select} FROM (SELECT {cols} FROM {} WHERE _hl_db = $1 \
         UNION ALL SELECT {cols} FROM {seg0} WHERE _hl_db = $1 AND _hl_row IS NOT NULL \
         UNION ALL SELECT {cols} FROM {seg1} WHERE _hl_db = $1 AND _hl_row IS NOT NULL)",
        layout.lake
    );
    let counts: Vec<i64> = conn.query_row(&sql, duckdb::params![db], |r| {
        (0..=layout.columns.len()).map(|i| r.get(i)).collect()
    })?;
    Ok(DbRows {
        has_rows: counts[0] > 0,
        filled: layout
            .columns
            .iter()
            .zip(&counts[1..])
            .filter(|(_, n)| **n > 0)
            .map(|(c, _)| c.lake.clone())
            .collect(),
    })
}

/// What the lake stores of a database that its startup needs, read in one
/// transaction.
pub(crate) struct Stored {
    pub offset: Option<LakeOffset>,
    pub unfinished: crate::snapshot::Unfinished,
    /// The lake tables of the source.
    pub layouts: Vec<TableLayout>,
    pub checks: Checks,
}

/// The part of [`Stored`] only [`reconcile`] looks at.
pub(crate) struct Checks {
    pub pending: Pending,
    /// Tables an unfinished snapshot covers.
    pub covered: BTreeSet<String>,
}

pub(crate) async fn read_stored(writer: &SnapshotWriter, key: &DbKey) -> Result<Stored> {
    match writer.ask(key, What::Stored).await? {
        Answer::Stored(s) => Ok(*s),
        _ => bail!("the wrong answer to what is stored"),
    }
}

impl Stored {
    /// Splits off what [`reconcile_with`] takes. `rows`: what the catalog
    /// told of each of the layouts.
    pub(crate) async fn into_checks(
        self,
        writer: &SnapshotWriter,
        key: &DbKey,
        rows: Vec<Option<DbRows>>,
    ) -> Result<(Checks, LakeSchema)> {
        let (layouts, db) = (self.layouts, key.1.to_string());
        let lake = if rows.iter().all(Option::is_some) {
            // Every answer is there: nothing to wait for the writer for.
            LakeSchema::known(&layouts, rows.into_iter().flatten().collect())
        } else {
            writer
                .call(move |conn| LakeSchema::resolve(conn, &layouts, rows, &db))
                .await?
        };
        Ok((self.checks, lake))
    }
}

/// Startup check of one database before its first poll or commit. Lists
/// for a new snapshot, as for [`Detected::Check`], every table that:
///
/// - has a decision stored by [`handle_schema_change`] and not settled yet
///   (a resnapshot without snapshot row, an `AddColumns` request not
///   applied), or every table when a reinstall was under way;
/// - lost one of its capture triggers (SQLite drops them when a table is
///   rebuilt, for example to change a column type or the key), checked in
///   the reinstall's own transaction: writes since were not logged;
///
/// - a captured table without lake tables, or whose lake tables hold no
///   row of the database while the source table has rows, unless an
///   unfinished snapshot of the database covers it (its rows are in the
///   snapshot stage until the swap);
/// - a lake table with rows of the database whose source table is gone;
/// - a source column with a non-NULL default that the lake lacks or that
///   holds no value for the database although the database has rows there
///   (a lost default fill; a missing column without default needs
///   nothing: old rows are NULL and later changes are read back);
/// - a lake column with values for the database that the source no longer
///   has (a dropped column).
///
/// Capture is reinstalled and the schema cached. The decisions are stored
/// before the result is returned (the reinstall marker first), so a crash
/// at any point leaves them for the next call.
pub async fn reconcile(
    client: &Client,
    state: &mut DbState,
    writer: &SnapshotWriter,
) -> Result<SchemaAction> {
    let stored = read_stored(writer, &state.key).await?;
    let rows = vec![None; stored.layouts.len()];
    let (checks, lake) = stored.into_checks(writer, &state.key, rows).await?;
    reconcile_with(client, state, writer, checks, lake).await
}

/// [`reconcile`] with what the lake holds already read. Nothing may write
/// to the database's tables in between.
pub(crate) async fn reconcile_with(
    client: &Client,
    state: &mut DbState,
    writer: &SnapshotWriter,
    checks: Checks,
    lake: LakeSchema,
) -> Result<SchemaAction> {
    let Checks { pending, covered } = checks;
    mark_reinstalling(writer, &state.key).await?;
    let installed = install_with_probe(client, &state.db, writer.limits()).await?;
    let report = &installed.report;
    let mut resnapshot: BTreeSet<String> = installed.unguarded.iter().cloned().collect();
    resnapshot.extend(pending.tables.iter().cloned());
    if pending.all {
        resnapshot.extend(report.tables.iter().map(|t| t.name.clone()));
        resnapshot.extend(
            lake.tables
                .iter()
                .filter(|(_, t)| t.has_rows)
                .map(|(n, _)| n.clone()),
        );
    }
    let mut empty_in_lake = Vec::new();
    let has_default = |c: &Column| {
        c.default_sql
            .as_deref()
            .is_some_and(|d| !d.trim().eq_ignore_ascii_case("NULL"))
    };
    for def in &report.tables {
        let Some(lt) = lake.tables.get(&def.name) else {
            if !covered.contains(&def.name) {
                resnapshot.insert(def.name.clone());
            }
            continue;
        };
        if !lt.has_rows && !covered.contains(&def.name) {
            empty_in_lake.push(def.name.clone());
        }
        for c in &def.columns {
            // A missing column without default is fine: old rows are NULL
            // and changes since are read back with their values.
            let unfilled = lt.has_rows
                && has_default(c)
                && !lt.filled.iter().any(|f| f.eq_ignore_ascii_case(&c.name));
            if unfilled {
                resnapshot.insert(def.name.clone());
            }
        }
        for f in &lt.filled {
            if !def.columns.iter().any(|c| c.name.eq_ignore_ascii_case(f)) {
                resnapshot.insert(def.name.clone());
            }
        }
    }
    for (name, lt) in &lake.tables {
        if lt.has_rows && !report.tables.iter().any(|t| &t.name == name) {
            resnapshot.insert(name.clone());
        }
    }
    if !empty_in_lake.is_empty() {
        let stmts: Vec<String> = empty_in_lake
            .iter()
            .map(|t| {
                format!(
                    "SELECT EXISTS (SELECT 1 FROM \"{}\") AS has_rows",
                    t.replace('"', "\"\"")
                )
            })
            .collect();
        let results = client.batch(&state.db, &stmts).await?;
        for (t, rows) in empty_in_lake.iter().zip(&results) {
            if matches!(rows.get(0, "has_rows"), Some(SqlValue::Int(1))) {
                resnapshot.insert(t.clone());
            }
        }
    }
    let resnapshot = record_decisions(writer, &state.key, &resnapshot, &[]).await?;
    state.schema.set_installed_probed(&installed);
    Ok(if resnapshot.is_empty() {
        SchemaAction::None
    } else {
        SchemaAction::Resnapshot(resnapshot.into_iter().collect())
    })
}

/// The lake type of a new column: the configured one, else the declared
/// one, else inferred from the non-NULL `samples`. `None` when the
/// declaration is ambiguous and no value was seen yet: the column waits
/// for its first values (a NULL needs no lake column).
pub(crate) fn decide_type(
    schema: &SchemaCache,
    table: &str,
    column: &Column,
    samples: &[&Value],
) -> Option<LakeType> {
    if let Some(t) = schema.column_type(table, &column.name) {
        return Some(t);
    }
    if let Some(t) = declared_type(&column.declared_type) {
        return Some(t);
    }
    let seen: Vec<&Value> = samples
        .iter()
        .copied()
        .filter(|v| **v != Value::Null)
        .collect();
    (!seen.is_empty()).then(|| inferred_type(seen))
}

fn has_column(layout: &TableLayout, source: &str) -> bool {
    let lake = lake_column(source);
    layout
        .columns
        .iter()
        .any(|c| c.lake.eq_ignore_ascii_case(&lake))
}

/// Makes sure the lake tables of `def` exist and have every column whose
/// type can be decided now (see [`decide_type`]); `samples(column)` gives
/// values seen for a column. `current` is the layout as last known.
/// `extra` runs in the same transaction (see
/// [`Catalog::ensure_table_and`]). Returns `current` when nothing is
/// missing and `extra` is not needed.
pub(crate) fn ensure_layout(
    conn: &Connection,
    source: &str,
    def: &Table,
    schema: &SchemaCache,
    current: Option<&TableLayout>,
    samples: &dyn Fn(&str) -> Vec<Value>,
    extra: Option<&dyn Fn(&TableLayout) -> String>,
) -> Result<TableLayout> {
    let mut types: HashMap<String, LakeType> = HashMap::new();
    let mut columns = Vec::new();
    for c in &def.columns {
        if current.is_some_and(|l| has_column(l, &c.name)) {
            continue;
        }
        let seen = samples(&c.name);
        let refs: Vec<&Value> = seen.iter().collect();
        if let Some(t) = decide_type(schema, &def.name, c, &refs) {
            types.insert(c.name.clone(), t);
            columns.push(c.clone());
        }
    }
    if let Some(l) = current
        && columns.is_empty()
        && extra.is_none()
    {
        return Ok(l.clone());
    }
    let subset = Table {
        columns,
        ..def.clone()
    };
    let ty = |c: &str| types.get(c).copied().unwrap_or(LakeType::Varchar);
    let catalog = Catalog::new(conn);
    match extra {
        Some(f) => catalog.ensure_table_and(source, &subset, &ty, f),
        None => catalog.ensure_table(source, &subset, &ty),
    }
}

/// A DuckDB literal for a converted cell.
fn duck_literal(cell: &Cell) -> String {
    match cell {
        Cell::Null => "NULL".to_owned(),
        Cell::Int(i) => format!("({i})::BIGINT"),
        Cell::Double(d) if d.is_nan() => "'nan'::DOUBLE".to_owned(),
        Cell::Double(d) if d.is_infinite() => {
            format!("'{}inf'::DOUBLE", if *d < 0.0 { "-" } else { "" })
        }
        Cell::Double(d) => format!("({d:?})::DOUBLE"),
        Cell::Text(s) => format!("'{}'::VARCHAR", s.replace('\'', "''")),
        Cell::Blob(b) => {
            let hex: String = b.iter().map(|x| format!("{x:02x}")).collect();
            format!("from_hex('{hex}')")
        }
    }
}

pub(crate) fn str_literal(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

/// Statements that set `column` to `value` in the rows of `db` with
/// `_hl_seq <= upto_seq`, in the state table, both segments and the
/// snapshot stage. A value that does not fit the column is appended to
/// `_hl_mismatch` instead, as a commit would store it.
pub(crate) fn fill_sql(
    layout: &TableLayout,
    db: &str,
    column: &str,
    value: &Value,
    upto_seq: i64,
) -> String {
    let Some(col) = layout
        .columns
        .iter()
        .find(|c| c.lake.eq_ignore_ascii_case(&lake_column(column)))
    else {
        return String::new();
    };
    let set = match convert(value, col.ty) {
        Some(cell) => format!(
            "{} = {}",
            crate::commit::quote(&col.lake),
            duck_literal(&cell)
        ),
        None => {
            let json = mismatch_json(&[(col.lake.clone(), value.clone())]);
            let tail = &json[1..];
            format!(
                "_hl_mismatch = CASE WHEN _hl_mismatch IS NULL THEN {} \
                 ELSE left(_hl_mismatch, length(_hl_mismatch) - 1) || ',' || {} END",
                str_literal(&json),
                str_literal(tail)
            )
        }
    };
    let mut sql = String::new();
    for t in [
        &layout.lake,
        &layout.segments[0],
        &layout.segments[1],
        &layout.snap,
    ] {
        sql += &format!(
            "UPDATE {t} SET {set} WHERE _hl_db = {} AND _hl_seq <= {upto_seq};\n",
            str_literal(db)
        );
    }
    sql
}
