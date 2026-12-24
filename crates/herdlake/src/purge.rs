//! `herdlake purge`: erases every row of one database, or of every
//! database of one tenant, from the lake for good, then forgets the
//! databases in the registry.
//!
//! The rows go from the state tables, change logs, segments and snapshot
//! stages of every table of the source, and from `_herdlake.offsets`,
//! `offset_log`, `snapshots` and `schema_pending`, in one lake transaction
//! that also adds 1 to the state key `rewrites`. Then the deleted rows leave storage: inlined rows are flushed, every
//! file with a deleted row is rewritten, every snapshot but the newest
//! expires and every file no snapshot needs is deleted (time travel starts
//! over), and the statistics the catalog keeps of the purged rows are
//! cleared. With `[iceberg]`, both Iceberg tables of every table of the
//! source are replaced whole and their older snapshots and files deleted.
//! Only then do the registry rows go.
//!
//! Until then every purged database has a registry row in status
//! `purging` (one is added for a database the registry does not know):
//! discovery, `auto_install`, the push SDK, `install` and `migrate` leave
//! it alone, so it cannot come back while the lake, its storage or the
//! Iceberg tables still hold its rows. A purge that stopped half way, by a
//! crash or an error such as an unreachable Iceberg catalog, finishes when
//! run again with the same arguments.
//!
//! A database that comes back afterwards is a new database: it has no
//! registry row and no position, so it is snapshotted from scratch.
//!
//! Nothing here prints or logs a row value.

use std::collections::{BTreeMap, BTreeSet};
use std::io::{BufRead, IsTerminal, Write};

use anyhow::{Context, Result, anyhow};
use duckdb::Connection;
use herdlake_core::ConfigSource;
use herdlake_core::config::{Config, Mode};
use herdlake_core::{failpoint, lake_table, log_table};
use herdlake_ingest::{Committer, Folder, Layouts};
use herdlake_lake::{
    BUMP_REWRITES_SQL, Catalog, DbRow, Maintenance, Publisher, Registry, Role, Status, TableLayout,
    lock, open_lake, plan_tables, rewrite_lock,
};
use std::time::Duration;

use tracing::info;

use crate::UsageError;

/// How long purge and retype wait for a running Iceberg publish pass.
pub(crate) const REWRITE_WAIT: Duration = Duration::from_secs(60);

/// What to purge.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PurgeTarget {
    Db { source: String, db: String },
    Tenant { source: String, tenant: String },
}

impl PurgeTarget {
    pub fn source(&self) -> &str {
        match self {
            PurgeTarget::Db { source, .. } | PurgeTarget::Tenant { source, .. } => source,
        }
    }

    /// The name the user types to confirm.
    fn name(&self) -> &str {
        match self {
            PurgeTarget::Db { db, .. } => db,
            PurgeTarget::Tenant { tenant, .. } => tenant,
        }
    }

    fn describe(&self) -> String {
        match self {
            PurgeTarget::Db { source, db } => format!("database {db:?} of source {source:?}"),
            PurgeTarget::Tenant { source, tenant } => {
                format!("tenant {tenant:?} of source {source:?}")
            }
        }
    }
}

/// Whether to ask before purging.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Confirm {
    /// `--yes`: purge without asking.
    Yes,
    /// Print what goes and ask to type the database or tenant name, on a
    /// terminal only.
    Ask,
}

/// What a purge removed.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PurgeReport {
    /// The databases purged, sorted.
    pub dbs: Vec<String>,
    /// Rows deleted per lake table: the current state under the table's
    /// lake name, the change log under its `_changes` name.
    pub rows: BTreeMap<String, u64>,
}

fn sql_str(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

/// `('a', 'b')`, for `IN`; never empty (an empty set matches nothing).
fn sql_list(items: &BTreeSet<String>) -> String {
    if items.is_empty() {
        return "(NULL)".to_owned();
    }
    let list: Vec<String> = items.iter().map(|s| sql_str(s)).collect();
    format!("({})", list.join(", "))
}

/// The five lake tables of a source table.
fn lake_tables(layout: &TableLayout) -> [&str; 5] {
    [
        &layout.lake,
        &layout.log,
        &layout.segments[0],
        &layout.segments[1],
        &layout.snap,
    ]
}

/// The databases with rows of `tenant` in any lake table of the source.
fn tenant_dbs(
    conn: &Connection,
    layouts: &[TableLayout],
    tenant: &str,
) -> Result<BTreeSet<String>> {
    let mut out = BTreeSet::new();
    for layout in layouts {
        for t in lake_tables(layout) {
            let mut st = conn.prepare(&format!(
                "SELECT DISTINCT _hl_db FROM {t} WHERE _hl_tenant = ? AND _hl_db IS NOT NULL"
            ))?;
            let dbs = st
                .query_map([tenant], |r| r.get::<_, String>(0))?
                .collect::<Result<Vec<_>, _>>()?;
            out.extend(dbs);
        }
    }
    Ok(out)
}

fn count(conn: &Connection, table: &str, dbs: &str) -> Result<u64> {
    let n: i64 = conn.query_row(
        &format!("SELECT count(*) FROM {table} WHERE _hl_db IN {dbs}"),
        [],
        |r| r.get(0),
    )?;
    Ok(u64::try_from(n).unwrap_or(0))
}

/// The statements that drop the entries of `dbs` of `source` from the
/// position log, rewriting the rows that also hold other databases.
fn offset_log_sql(conn: &Connection, source: &str, dbs: &BTreeSet<String>) -> Result<String> {
    let rows: Vec<(i64, String)> = conn
        .prepare("SELECT batch, positions FROM lake._herdlake.offset_log")?
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
        .collect::<Result<_, _>>()?;
    let mut sql = String::new();
    for (batch, json) in rows {
        let entries: Vec<serde_json::Value> = serde_json::from_str(&json)
            .with_context(|| format!("reading the positions of batch {batch}"))?;
        let ours = |e: &serde_json::Value| {
            e.get(0).and_then(|v| v.as_str()) == Some(source)
                && e.get(1)
                    .and_then(|v| v.as_str())
                    .is_some_and(|d| dbs.contains(d))
        };
        if !entries.iter().any(ours) {
            continue;
        }
        let kept: Vec<&serde_json::Value> = entries.iter().filter(|e| !ours(e)).collect();
        sql += &format!("DELETE FROM lake._herdlake.offset_log WHERE batch = {batch};\n");
        if !kept.is_empty() {
            sql += &format!(
                "INSERT INTO lake._herdlake.offset_log (batch, positions) VALUES ({batch}, {});\n",
                sql_str(&serde_json::to_string(&kept)?)
            );
        }
    }
    Ok(sql)
}

/// Prints what goes and asks for the name; `Err` (exit 2) when the answer
/// differs.
fn ask(target: &PurgeTarget) -> Result<()> {
    print!(
        "type {:?} to erase it for good, or anything else to stop: ",
        target.name()
    );
    std::io::stdout().flush()?;
    let mut line = String::new();
    std::io::stdin().lock().read_line(&mut line)?;
    if line.trim_end_matches(['\r', '\n']) != target.name() {
        return Err(UsageError("not confirmed; nothing was purged".to_owned()).into());
    }
    Ok(())
}

/// Purges `target` (see the module documentation). Takes the writer lock
/// (exit 3 when held); refuses (exit 2) a database that is still
/// installed, and [`Confirm::Ask`] without a terminal.
pub fn purge(cfg: &Config, target: &PurgeTarget, confirm: Confirm) -> Result<PurgeReport> {
    let source = target.source();
    let section = cfg
        .sources
        .iter()
        .find(|s| s.name == source)
        .ok_or_else(|| UsageError(format!("the configuration has no source {source:?}")))?;
    if confirm == Confirm::Ask && !std::io::stdin().is_terminal() {
        return Err(UsageError(
            "purge asks to type the database or tenant name on a terminal; pass --yes to purge without asking"
                .to_owned(),
        )
        .into());
    }
    let guard = lock(&cfg.lake.catalog, &cfg.workspace_id)?;
    let mut registry = Registry::connect(&cfg.lake.catalog, &cfg.workspace_id)?;
    let registered = registry.dbs(source)?;

    let open = |what: &str| {
        open_lake(&cfg.lake, Role::Commit).with_context(|| format!("opening the lake ({what})"))
    };
    let mut committer = Committer::open(open("commit")?)?;
    let conn = open("purge")?;
    let catalog = Catalog::new(&conn);
    let mut layouts = Vec::new();
    for t in catalog.tables(source)? {
        if let Some(layout) = catalog.layout(source, &t)? {
            layouts.push(layout);
        }
    }

    let dbs: BTreeSet<String> = match target {
        PurgeTarget::Db { db, .. } => BTreeSet::from([db.clone()]),
        PurgeTarget::Tenant { tenant, .. } => {
            // The registry says which tenant a database belongs to now; one
            // with rows of this tenant that is mapped elsewhere is not
            // purged by tenant.
            let in_lake = tenant_dbs(&conn, &layouts, tenant)?;
            let moved: Vec<&str> = registered
                .iter()
                .filter(|r| in_lake.contains(&r.db) && &r.tenant != tenant)
                .map(|r| r.db.as_str())
                .collect();
            if !moved.is_empty() {
                return Err(UsageError(format!(
                    "these databases have rows of tenant {tenant:?} but now belong to another tenant: {}; purge them with --db, or map them back first",
                    moved.join(", ")
                ))
                .into());
            }
            let mut dbs = in_lake;
            dbs.extend(
                registered
                    .iter()
                    .filter(|r| &r.tenant == tenant)
                    .map(|r| r.db.clone()),
            );
            dbs
        }
    };
    // A row left `purging` by an interrupted purge is this purge's own.
    let installed: Vec<&str> = registered
        .iter()
        .filter(|r| {
            dbs.contains(&r.db)
                && r.installed
                && !matches!(r.status, Status::Deleted | Status::Purging)
        })
        .map(|r| r.db.as_str())
        .collect();
    if !installed.is_empty() {
        let how = if section.mode == Mode::Push {
            "with the SDK's uninstall()".to_owned()
        } else {
            format!("with herdlake uninstall --source {source} --db <db>")
        };
        return Err(UsageError(format!(
            "still installed in source {source:?}: {}; uninstall first ({how}), then purge",
            installed.join(", ")
        ))
        .into());
    }

    // Fences off a serve that lost its lock but still writes, and folds
    // the segments and the position log, so what is counted and deleted
    // is in the state tables, the logs and the offsets rows.
    let token = committer.claim_writer()?;
    let folder = Folder::new(conn, committer.active()).fenced(token);
    let by_key: Layouts = layouts
        .iter()
        .map(|l| ((l.source.clone(), l.table.clone()), l.clone()))
        .collect();
    folder.fold(&by_key).context("folding the segments")?;
    folder
        .compact_offsets()
        .context("compacting the position log")?;
    let conn = folder.conn();

    let list = sql_list(&dbs);
    let has_row = registered.iter().any(|r| dbs.contains(&r.db));
    let mut report = PurgeReport {
        dbs: dbs.iter().cloned().collect(),
        rows: BTreeMap::new(),
    };
    for layout in &layouts {
        report
            .rows
            .insert(lake_table(&layout.table), count(conn, &layout.lake, &list)?);
        report
            .rows
            .insert(log_table(&layout.table), count(conn, &layout.log, &list)?);
    }
    if !has_row && report.rows.values().all(|&n| n == 0) {
        report.dbs.clear();
        match target {
            PurgeTarget::Db { db, .. } => {
                println!("no rows of {db} found; finishing cleanup only");
            }
            PurgeTarget::Tenant { tenant, .. } => {
                println!("no rows of tenant {tenant} found; finishing cleanup only");
            }
        }
    } else {
        println!(
            "{}: {} {}",
            target.describe(),
            if dbs.len() == 1 {
                "database"
            } else {
                "databases"
            },
            report.dbs.join(", ")
        );
        for (table, n) in &report.rows {
            println!("  {table}: {n} rows");
        }
        if confirm == Confirm::Ask {
            ask(target)?;
        }
    }

    // From here to the Iceberg step no publish pass runs.
    let rewrite = rewrite_lock(&cfg.lake.catalog, REWRITE_WAIT)
        .context("waiting for a running Iceberg publish to finish")?;
    // Nothing syncs or installs these databases again until the purge
    // finished, also when it is interrupted and run again later. A
    // database with rows in the lake but no registry row gets one, so it
    // cannot be installed as a new database in between either.
    for db in &dbs {
        match registered.iter().find(|r| &r.db == db) {
            Some(_) => registry.set_status(source, db, Status::Purging)?,
            None => registry.upsert_db(&DbRow {
                source: source.to_owned(),
                db: db.clone(),
                tenant: match target {
                    PurgeTarget::Tenant { tenant, .. } => tenant.clone(),
                    PurgeTarget::Db { db, .. } => db.clone(),
                },
                locator: String::new(),
                status: Status::Purging,
                installed: false,
                last_change_at: None,
                last_poll_at: None,
                error: None,
                error_count: 0,
                deleted_at: None,
                warning: None,
            })?,
        }
    }

    let mut sql = String::from("BEGIN;\n");
    for layout in &layouts {
        for t in lake_tables(layout) {
            sql += &format!("DELETE FROM {t} WHERE _hl_db IN {list};\n");
        }
    }
    let src = sql_str(source);
    for t in ["offsets", "snapshots", "schema_pending"] {
        sql += &format!("DELETE FROM lake._herdlake.{t} WHERE source = {src} AND db IN {list};\n");
    }
    sql += &offset_log_sql(conn, source, &dbs)?;
    sql += BUMP_REWRITES_SQL;
    let done = conn
        .execute_batch(&sql)
        .and_then(|()| conn.execute_batch("COMMIT"));
    if let Err(e) = done {
        let _ = conn.execute_batch("ROLLBACK");
        return Err(anyhow::Error::from(e).context("deleting the rows"));
    }
    failpoint("mid_purge");
    drop(folder);
    drop(committer);

    let tables: Vec<(String, String)> = layouts
        .iter()
        .map(|l| (source.to_owned(), l.table.clone()))
        .collect();
    Maintenance::new(&cfg.lake, &cfg.maintenance)?
        .erase_deleted(&tables)
        .context("removing the deleted rows from storage")?;
    failpoint("mid_purge_iceberg");

    if let Some(ice) = &cfg.iceberg {
        let publish = || -> Result<()> {
            let conn =
                open_lake(&cfg.lake, Role::Publish).context("opening the lake to publish")?;
            let plans = plan_tables(&conn, source, cfg.maintenance.changes_retention_days)?;
            if plans.is_empty() {
                return Ok(());
            }
            let publisher = Publisher::connect(ice, ice.storage(&cfg.lake))
                .map_err(|e| anyhow!("connecting to the Iceberg catalog: {e:#}"))?;
            for plan in &plans {
                publisher.replace_all(&conn, plan).with_context(|| {
                    format!("replacing the Iceberg tables of {source}.{}", plan.table)
                })?;
            }
            Ok(())
        };
        publish().map_err(|e| {
            e.context(
                "the lake is purged, but the Iceberg tables still hold the purged data until herdlake purge is run again with the same arguments; until then the databases stay purging and nothing syncs or installs them",
            )
        })?;
    }
    // Last: the databases may come back as new ones from here on.
    for db in &dbs {
        registry.delete_db(source, db)?;
    }
    registry
        .analyze()
        .context("refreshing the statistics of the registry")?;
    drop(rewrite);
    drop(guard);
    Ok(report)
}

/// `herdlake purge -c cfg --source S (--db D | --tenant T) [--yes]`.
pub fn command(
    config: &ConfigSource,
    source: &str,
    db: Option<String>,
    tenant: Option<String>,
    yes: bool,
) -> Result<()> {
    let cfg = herdlake_core::load_config(config)?;
    let target = match (db, tenant) {
        (Some(db), None) => PurgeTarget::Db {
            source: source.to_owned(),
            db,
        },
        (None, Some(tenant)) => PurgeTarget::Tenant {
            source: source.to_owned(),
            tenant,
        },
        _ => return Err(UsageError("give one of --db and --tenant".to_owned()).into()),
    };
    let confirm = if yes { Confirm::Yes } else { Confirm::Ask };
    let report = purge(&cfg, &target, confirm)?;
    let rows: u64 = report.rows.values().sum();
    info!(source, dbs = report.dbs.len(), rows, "purged");
    println!(
        "purged {rows} rows of {} {}; old lake snapshots and files deleted{}",
        report.dbs.len(),
        if report.dbs.len() == 1 {
            "database"
        } else {
            "databases"
        },
        if cfg.iceberg.is_some() {
            "; Iceberg tables replaced"
        } else {
            ""
        }
    );
    Ok(())
}
