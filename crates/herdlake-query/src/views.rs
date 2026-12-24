//! The views users query: in schema `<source>` of the default catalog,
//! `<lake table>` (current state) and `<lake table>_changes` (change log),
//! each over the lake tables and the buffer copy of its table.

use std::collections::BTreeSet;

use anyhow::Result;
use duckdb::Connection;
use herdlake_core::{lake_table, log_table};
use herdlake_ingest::{merged_changes_sql, merged_state_sql};
use herdlake_lake::{Catalog, TableLayout};

use crate::sandbox::PENDING_SCHEMA;

pub(crate) fn quote(ident: &str) -> String {
    format!("\"{}\"", ident.replace('"', "\"\""))
}

/// The lake's current schema version; it moves with every table or column
/// change.
pub(crate) fn schema_version(conn: &Connection) -> Result<i64> {
    Ok(conn.query_row(
        "SELECT schema_version FROM ducklake_snapshots('lake') ORDER BY snapshot_id DESC LIMIT 1",
        [],
        |r| r.get(0),
    )?)
}

/// The lake snapshot the open transaction reads. Costs no round trip to
/// the catalog beyond those of the transaction itself.
pub(crate) fn current_snapshot(conn: &Connection) -> Result<i64> {
    Ok(conn.query_row("SELECT * FROM lake.current_snapshot()", [], |r| r.get(0))?)
}

/// The layout of every source table in the lake. A source is a schema
/// that has its internal `_hl_<source>` schema next to it.
pub(crate) fn load_layouts(conn: &Connection) -> Result<Vec<TableLayout>> {
    let schemas: Vec<String> = conn
        .prepare(
            "SELECT schema_name FROM information_schema.schemata WHERE catalog_name = 'lake' \
             ORDER BY schema_name",
        )?
        .query_map([], |r| r.get(0))?
        .collect::<Result<_, _>>()?;
    let lower: BTreeSet<String> = schemas.iter().map(|s| s.to_ascii_lowercase()).collect();
    let catalog = Catalog::new(conn);
    let mut out = Vec::new();
    for source in &schemas {
        if source.starts_with('_')
            || !lower.contains(&format!("_hl_{}", source.to_ascii_lowercase()))
        {
            continue;
        }
        for table in catalog.tables(source)? {
            out.extend(catalog.layout(source, &table)?);
        }
    }
    Ok(out)
}

/// The table that holds the buffer copy of the `index`th table of the
/// loaded layouts. Numbered, because no joint of source and table names
/// is unique for every pair of names.
pub(crate) fn pending_table(index: usize) -> String {
    format!("{PENDING_SCHEMA}.p{index}")
}

/// (schema, view) of both views of `layout`'s table, unquoted.
fn view_names(layout: &TableLayout) -> [(String, String); 2] {
    [
        (layout.source.clone(), lake_table(&layout.table)),
        (layout.source.clone(), log_table(&layout.table)),
    ]
}

/// The statements that create or replace both views of the `index`th
/// layout. With `pending` they lay the rows of [`pending_table`]`(index)`
/// over the lake; without, that table must have no rows. Leaving it out
/// saves every query reading the committed positions, which is most of
/// what a query of a small table costs when the catalog is far away.
pub(crate) fn view_sql(index: usize, layout: &TableLayout, pending: bool) -> String {
    let pending = pending.then(|| pending_table(index));
    let [state, changes] = view_names(layout);
    [
        (state, merged_state_sql(layout, pending.as_deref())),
        (changes, merged_changes_sql(layout, pending.as_deref())),
    ]
    .iter()
    .map(|((schema, view), body)| {
        format!(
            "CREATE OR REPLACE VIEW memory.{}.{} AS {body};\n",
            quote(schema),
            quote(view)
        )
    })
    .collect()
}

/// Statements that replace the views in `old` by those of `layouts`, and
/// the views they leave. `pending(i)` tells whether the `i`th table has
/// rows in its buffer copy, see [`view_sql`]. Run them in the transaction
/// that writes the copies, after the copies exist.
pub(crate) fn rebuild_sql(
    old: &BTreeSet<(String, String)>,
    layouts: &[TableLayout],
    pending: &dyn Fn(usize) -> bool,
) -> (String, BTreeSet<(String, String)>) {
    let mut sql = String::new();
    let mut built = BTreeSet::new();
    let mut schemas = BTreeSet::new();
    for (index, layout) in layouts.iter().enumerate() {
        if schemas.insert(layout.source.clone()) {
            sql += &format!(
                "CREATE SCHEMA IF NOT EXISTS memory.{};\n",
                quote(&layout.source)
            );
        }
        sql += &view_sql(index, layout, pending(index));
        built.extend(view_names(layout));
    }
    for (schema, view) in old.difference(&built) {
        sql += &format!(
            "DROP VIEW IF EXISTS memory.{}.{};\n",
            quote(schema),
            quote(view)
        );
    }
    (sql, built)
}
