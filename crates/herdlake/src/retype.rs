//! `herdlake retype`: changes the lake type of a column to the one
//! `[source].columns` names, and the start check of `serve` that refuses
//! to run while a configured type differs from the lake.

use anyhow::{Context, Result};
use herdlake_core::ConfigSource;
use herdlake_core::config::Config;
use herdlake_ingest::{Committer, Folder, Layouts};
use herdlake_lake::{Catalog, Role, lock, open_lake, rewrite_lock};
use tracing::info;

use crate::UsageError;

/// One line per configured column type that differs from the lake.
fn differences(config: &Config) -> Result<Vec<String>> {
    let mut out = Vec::new();
    if config.sources.iter().all(|s| s.columns.is_empty()) {
        return Ok(out);
    }
    let conn = open_lake(&config.lake, Role::Commit).context("opening the lake")?;
    let catalog = Catalog::new(&conn);
    for s in config.sources.iter().filter(|s| !s.columns.is_empty()) {
        for t in catalog.tables(&s.name)? {
            let Some(layout) = catalog.layout(&s.name, &t)? else {
                continue;
            };
            for c in &layout.columns {
                // The same lookup the ingest uses for new columns.
                if let Some(&want) = s.columns.get(&format!("{t}.{}", c.source))
                    && want != c.ty
                {
                    out.push(format!(
                        "column {t}.{col} of source {name:?} is {lake} in the lake but {want} in the configuration; run herdlake retype --source {name} --table {t} --column {col}",
                        col = c.source,
                        name = s.name,
                        lake = c.ty.sql(),
                        want = want.sql(),
                    ));
                }
            }
        }
    }
    Ok(out)
}

/// Fails (exit 2) when a column type in `[source].columns` differs from
/// the lake: the ingest would keep writing the lake type. Run before the
/// ingest starts, holding the writer lock: attaching may create the
/// catalog of a new lake.
pub fn check_column_types(config: &Config) -> Result<()> {
    let diffs = differences(config)?;
    if diffs.is_empty() {
        return Ok(());
    }
    Err(UsageError(format!(
        "{} (or set the configuration back)",
        diffs.join("; ")
    ))
    .into())
}

/// Whether a `requested` or `running` snapshot covers `table` of `source`
/// (a snapshot without a table list covers every table).
fn snapshot_open(conn: &duckdb::Connection, source: &str, table: &str) -> Result<bool> {
    let mut stmt = conn.prepare(
        "SELECT tables FROM lake._herdlake.snapshots \
         WHERE source = ? AND status IN ('requested', 'running')",
    )?;
    let lists = stmt
        .query_map([source], |r| r.get::<_, Option<String>>(0))?
        .collect::<Result<Vec<_>, _>>()?;
    for list in lists {
        let Some(list) = list else {
            return Ok(true);
        };
        let tables: Vec<String> = serde_json::from_str(&list)
            .with_context(|| format!("reading a snapshot row of source {source:?}"))?;
        if tables.iter().any(|t| t == table) {
            return Ok(true);
        }
    }
    Ok(false)
}

/// `herdlake retype -c cfg --source S --table T --column C`.
pub fn command(config: &ConfigSource, source: &str, table: &str, column: &str) -> Result<()> {
    let config = herdlake_core::load_config(config)?;
    let section = config
        .sources
        .iter()
        .find(|s| s.name == source)
        .ok_or_else(|| UsageError(format!("the configuration has no source {source:?}")))?;
    let key = format!("{table}.{column}");
    let Some(&to) = section.columns.get(&key) else {
        return Err(UsageError(format!(
            "source {source:?} configures no type for {key:?}; add \"{key}\" = \"<TYPE>\" to its columns first"
        ))
        .into());
    };
    let guard = lock(&config.lake.catalog, &config.workspace_id)?;
    let open = |what: &str| {
        open_lake(&config.lake, Role::Commit).with_context(|| format!("opening the lake ({what})"))
    };
    let mut committer = Committer::open(open("commit")?)?;
    let conn = open("retype")?;
    let catalog = Catalog::new(&conn);
    let Some(layout) = catalog.layout(source, table)? else {
        return Err(UsageError(format!(
            "the lake has no table {table:?} of source {source:?}"
        ))
        .into());
    };
    let Some(col) = layout.columns.iter().find(|c| c.source == column).cloned() else {
        return Err(UsageError(format!(
            "table {table:?} of source {source:?} has no column {column:?} in the lake"
        ))
        .into());
    };
    if col.ty == to {
        return Err(UsageError(format!(
            "column {key} of source {source:?} already is {} in the lake; nothing to do",
            to.sql()
        ))
        .into());
    }
    if snapshot_open(&conn, source, table)? {
        return Err(UsageError(format!(
            "table {table:?} of source {source:?} has a snapshot requested or running; let serve finish it (with the old type configured), then run retype again"
        ))
        .into());
    }

    // Fences off a serve that lost its lock but still writes.
    let token = committer.claim_writer()?;
    // Fold what the segments hold first, so the rewrite sees the newest
    // version of every row in the state table.
    let folder = Folder::new(conn, committer.active()).fenced(token);
    let mut layouts = Layouts::new();
    layouts.insert((source.to_owned(), table.to_owned()), layout);
    folder.fold(&layouts).context("folding the segments")?;

    // A publish pass reading the lake now would publish the old type
    // after the change.
    let rewrite = rewrite_lock(&config.lake.catalog, crate::purge::REWRITE_WAIT)
        .context("waiting for a running Iceberg publish to finish")?;
    let report = Catalog::new(folder.conn()).retype_column(source, table, column, to)?;
    drop(rewrite);
    drop(guard);
    info!(source, table, column, "column retyped");
    println!(
        "{source}.{key}: {} -> {}: {} converted, {} moved to _hl_mismatch, {} recovered from _hl_mismatch, {} with an ambiguous source type",
        col.ty.sql(),
        to.sql(),
        report.converted,
        report.to_mismatch,
        report.from_mismatch,
        report.ambiguous
    );
    if report.ambiguous > 0 {
        println!(
            "{} values had an ambiguous source type; run herdlake verify --repair with serve running to reconcile them with the source",
            report.ambiguous
        );
    }
    Ok(())
}
