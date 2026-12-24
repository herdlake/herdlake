//! `herdlake migrate`: runs a schema migration on databases of a poll
//! source without breaking capture.
//!
//! The capture triggers name every column of their table, so a migration
//! that drops or renames a column fails while they are there. For each
//! database, in one source transaction, the Herdlake triggers are dropped
//! and the migration runs; then capture is installed again for the new
//! schema (a second transaction) and a snapshot of every table is
//! requested, so writes between the two transactions are not lost. When
//! the migration fails, its transaction rolls back with the dropped
//! triggers, capture is installed again all the same and the snapshot is
//! requested, and the database is reported as failed.
//!
//! Databases whose capture is not installed (no registry row, or
//! uninstalled) only get the migration. Databases left `purging` by an
//! interrupted purge are skipped. Takes the writer lock, so serve is not
//! running meanwhile; it takes the requested snapshots when it starts.
//! Four databases are migrated at a time.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{Context, Result, anyhow, bail};
use herdlake_core::ConfigSource;
use herdlake_core::config::{Config, Mode};
use herdlake_core::{CaptureLimits, uninstall_sql};
use herdlake_lake::{Registry, Role, Status, lock, open_lake};
use herdlake_sources::{Client, DbRef, install_with_probe, read_schema};
use tokio::sync::Semaphore;
use tracing::{info, warn};

use crate::UsageError;
use crate::commands::{request_snapshot, runtime};

/// Databases migrated at the same time.
const CONCURRENCY: usize = 4;

/// What `herdlake migrate` was asked to do.
#[derive(Debug, Clone)]
pub struct MigrateArgs {
    pub source: String,
    /// The databases named with `--db`; empty with `--all-dbs`.
    pub dbs: Vec<String>,
    pub all_dbs: bool,
    /// The file with the migration SQL.
    pub sql: PathBuf,
}

/// One statement of a migration file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Statement {
    /// The statement as written, comments before it included.
    pub text: String,
    /// Its first two tokens, upper case, comments skipped; a string,
    /// quoted name or punctuation is an empty token.
    pub head: Vec<String>,
}

/// Splits SQL text into statements at the semicolons that end them. A
/// semicolon inside a string, a quoted name, a comment or the body of a
/// `CREATE TRIGGER` does not split; a trigger ends at `; END ;`, as
/// SQLite's `sqlite3_complete` decides. Empty statements are dropped.
pub fn split_statements(sql: &str) -> Result<Vec<Statement>, String> {
    let chars: Vec<(usize, char)> = sql.char_indices().collect();
    let mut out = Vec::new();
    let mut start = 0usize;
    // The words and semicolons of the current statement, upper case.
    let mut tokens: Vec<String> = Vec::new();
    let mut i = 0usize;
    let at = |i: usize| chars.get(i).map(|&(_, c)| c);
    let pos = |i: usize| chars.get(i).map_or(sql.len(), |&(p, _)| p);
    while let Some(c) = at(i) {
        match c {
            '-' if at(i + 1) == Some('-') => {
                while at(i).is_some_and(|c| c != '\n') {
                    i += 1;
                }
            }
            '/' if at(i + 1) == Some('*') => {
                i += 2;
                while at(i).is_some() && !(at(i) == Some('*') && at(i + 1) == Some('/')) {
                    i += 1;
                }
                if at(i).is_none() {
                    return Err("a /* comment is not closed".to_owned());
                }
                i += 2;
            }
            '\'' | '"' | '`' | '[' => {
                let close = if c == '[' { ']' } else { c };
                i += 1;
                loop {
                    match at(i) {
                        None => return Err(format!("a {c} quote is not closed")),
                        Some(x) if x == close => {
                            // A doubled quote is an escaped one.
                            if close != ']' && at(i + 1) == Some(close) {
                                i += 2;
                                continue;
                            }
                            i += 1;
                            break;
                        }
                        Some(_) => i += 1,
                    }
                }
                tokens.push(String::new());
            }
            ';' => {
                tokens.push(";".to_owned());
                i += 1;
                let trigger = is_create_trigger(&tokens);
                let n = tokens.len();
                let ends = !trigger || (n >= 3 && tokens[n - 2] == "END" && tokens[n - 3] == ";");
                if ends {
                    if tokens.len() > 1 {
                        out.push(Statement {
                            text: sql[start..pos(i)].trim().to_owned(),
                            head: tokens.iter().take(2).cloned().collect(),
                        });
                    }
                    start = pos(i);
                    tokens.clear();
                }
            }
            c if c.is_alphanumeric() || c == '_' || c == '$' || !c.is_ascii() => {
                let from = i;
                while at(i)
                    .is_some_and(|c| c.is_alphanumeric() || c == '_' || c == '$' || !c.is_ascii())
                {
                    i += 1;
                }
                tokens.push(sql[pos(from)..pos(i)].to_ascii_uppercase());
            }
            c if c.is_whitespace() => i += 1,
            _ => {
                tokens.push(String::new());
                i += 1;
            }
        }
    }
    if !tokens.is_empty() {
        out.push(Statement {
            text: sql[start..].trim().to_owned(),
            head: tokens.iter().take(2).cloned().collect(),
        });
    }
    Ok(out)
}

/// Whether the statement starts with `CREATE [TEMP|TEMPORARY] TRIGGER`.
fn is_create_trigger(tokens: &[String]) -> bool {
    let mut words = tokens.iter().map(String::as_str);
    if words.next() != Some("CREATE") {
        return false;
    }
    match words.next() {
        Some("TEMP" | "TEMPORARY") => words.next() == Some("TRIGGER"),
        Some("TRIGGER") => true,
        _ => false,
    }
}

/// Reads and splits the migration file. Transaction statements are
/// refused: each database's migration already runs in one transaction.
fn read_migration(path: &Path) -> Result<Vec<String>> {
    let sql = std::fs::read_to_string(path).map_err(|e| {
        UsageError(format!(
            "cannot read the migration file {}: {e}",
            path.display()
        ))
    })?;
    let stmts = split_statements(&sql)
        .map_err(|e| UsageError(format!("the migration file {}: {e}", path.display())))?;
    if stmts.is_empty() {
        return Err(UsageError(format!(
            "the migration file {} has no statement",
            path.display()
        ))
        .into());
    }
    for st in &stmts {
        if let Some(word) = transaction_control(&st.head) {
            return Err(UsageError(format!(
                "the migration file {} has a {word} statement; remove BEGIN, COMMIT, END and ROLLBACK: herdlake runs the migration of each database in one transaction",
                path.display()
            ))
            .into());
        }
    }
    Ok(stmts.into_iter().map(|st| st.text).collect())
}

/// The keyword of a statement that would end or open the transaction the
/// migration runs in: `BEGIN`, `COMMIT`, `END` or `ROLLBACK` (not
/// `ROLLBACK TO`). `SAVEPOINT`, `RELEASE` and `ROLLBACK TO` are allowed:
/// inside an open transaction they only nest, and SQLite refuses a
/// `RELEASE` of a savepoint the file did not open.
fn transaction_control(head: &[String]) -> Option<&str> {
    let first = head.first().map(String::as_str)?;
    let second = head.get(1).map(String::as_str);
    match first {
        "BEGIN" | "COMMIT" | "END" => Some(first),
        "ROLLBACK" if second != Some("TO") => Some(first),
        _ => None,
    }
}

/// One database to migrate, and whether its capture is installed.
struct Target {
    db: DbRef,
    capture: bool,
}

/// Migrates one database (see the module documentation).
async fn migrate_db(
    client: &Client,
    source: &str,
    target: &Target,
    stmts: &[String],
) -> Result<()> {
    if !target.capture {
        client
            .batch(&target.db, stmts)
            .await
            .context("the migration failed")?;
        return Ok(());
    }
    let migrated = async {
        let report = read_schema(client, &target.db)
            .await
            .context("reading the schema")?;
        let mut all = uninstall_sql(&report);
        all.extend(stmts.iter().cloned());
        client
            .batch(&target.db, &all)
            .await
            .context("the migration failed")?;
        anyhow::Ok(())
    }
    .await;
    let reinstalled = install_with_probe(client, &target.db, &CaptureLimits::default()).await;
    match (migrated, reinstalled) {
        (Ok(()), Ok(_)) => Ok(()),
        (Err(e), Ok(_)) => Err(e),
        (migrated, Err(e)) => {
            let what = if migrated.is_ok() {
                "the migration ran"
            } else {
                "the migration failed"
            };
            Err(anyhow!(
                "{what}, but installing capture again failed: {e}; run herdlake install --source {source} --db {} before serve",
                target.db.name
            ))
        }
    }
}

/// Runs the migration file on the databases of `args` (see the module
/// documentation) and returns the result of each, sorted by name; a
/// failed snapshot request is part of its database's result. `Err` only
/// for what stops the command before any source write: a usage error
/// (exit 2), the lock (exit 3), or the registry, the lake or the listing
/// of the databases failing.
pub fn migrate(cfg: &Config, args: &MigrateArgs) -> Result<Vec<(String, Result<()>)>> {
    let source = &args.source;
    let section = cfg
        .sources
        .iter()
        .find(|s| &s.name == source)
        .ok_or_else(|| UsageError(format!("the configuration has no source {source:?}")))?;
    if section.mode == Mode::Push {
        return Err(UsageError(format!(
            "source {source:?} uses mode \"push\": run the migration from your code with the SDK's migrate(), which keeps capture working"
        ))
        .into());
    }
    if args.all_dbs == !args.dbs.is_empty() {
        return Err(UsageError("give --db or --all-dbs".to_owned()).into());
    }
    let stmts = Arc::new(read_migration(&args.sql)?);
    let client = Client::from_config(section)?;
    let guard = lock(&cfg.lake.catalog, &cfg.workspace_id)?;
    // Opened before any source write: a lake that cannot take the
    // snapshot requests stops the command while nothing has changed.
    let conn = open_lake(&cfg.lake, Role::Commit).context("opening the lake")?;
    herdlake_lake::Catalog::new(&conn).ensure_internal()?;
    let lake = Arc::new(std::sync::Mutex::new(conn));
    let mut registry = Registry::connect(&cfg.lake.catalog, &cfg.workspace_id)?;
    let rows: BTreeMap<String, herdlake_lake::DbRow> = registry
        .dbs(source)?
        .into_iter()
        .map(|r| (r.db.clone(), r))
        .collect();
    let rt = runtime()?;
    let listed = rt
        .block_on(client.discover())
        .with_context(|| format!("listing the databases of source {source:?}"))?;

    let mut targets = Vec::new();
    if args.all_dbs {
        for db in listed {
            if rows
                .get(&db.name)
                .is_some_and(|r| r.status == Status::Purging)
            {
                warn!(source = %source, db = %db.name, "skipped: a purge of this database did not finish");
                continue;
            }
            targets.push(db);
        }
    } else {
        let wanted: BTreeSet<&String> = args.dbs.iter().collect();
        let missing: Vec<&str> = wanted
            .iter()
            .filter(|n| !listed.iter().any(|d| &&d.name == *n))
            .map(|n| n.as_str())
            .collect();
        if !missing.is_empty() {
            return Err(UsageError(format!(
                "source {source:?} has no database {}; nothing was migrated",
                missing.join(", ")
            ))
            .into());
        }
        let purging: Vec<&str> = wanted
            .iter()
            .filter(|n| rows.get(**n).is_some_and(|r| r.status == Status::Purging))
            .map(|n| n.as_str())
            .collect();
        if !purging.is_empty() {
            return Err(UsageError(format!(
                "a purge of {} did not finish; run herdlake purge again first; nothing was migrated",
                purging.join(", ")
            ))
            .into());
        }
        // A source can list one name twice (two libSQL entries); each is
        // migrated.
        targets.extend(listed.into_iter().filter(|d| wanted.contains(&d.name)));
    }
    targets.sort_by(|a, b| a.name.cmp(&b.name).then(a.locator.cmp(&b.locator)));
    let targets: Vec<Target> = targets
        .into_iter()
        .map(|db| Target {
            capture: rows.get(&db.name).is_some_and(|r| r.installed),
            db,
        })
        .collect();
    for t in targets.iter().filter(|t| !t.capture) {
        info!(source = %source, db = %t.db.name, "capture is not installed: only the migration runs");
    }

    let results: Vec<Result<()>> = rt.block_on(async {
        let permits = Arc::new(Semaphore::new(CONCURRENCY));
        let mut set = tokio::task::JoinSet::new();
        for (i, target) in targets.iter().enumerate() {
            let (client, stmts, permits) = (client.clone(), stmts.clone(), permits.clone());
            let (source, lake) = (source.clone(), lake.clone());
            let target = Target {
                db: target.db.clone(),
                capture: target.capture,
            };
            set.spawn(async move {
                let _permit = permits.acquire_owned().await;
                let mut r = migrate_db(&client, &source, &target, &stmts).await;
                // Capture went off and on again: writes between the two
                // transactions were not captured. Requested right away, so
                // an interrupted run leaves at most the databases in
                // flight without a request.
                if target.capture {
                    let db = target.db.name.clone();
                    let source = source.clone();
                    let requested = tokio::task::spawn_blocking(move || {
                        let conn = lake
                            .lock()
                            .map_err(|_| anyhow!("the lake connection is poisoned"))?;
                        request_full_snapshot(&conn, &source, &db)
                    })
                    .await
                    .map_err(|e| anyhow!("the snapshot request task failed: {e}"))
                    .and_then(|r| r);
                    if let Err(e) = requested {
                        r = match r {
                            Ok(()) => Err(anyhow!(
                                "migrated, but requesting the snapshot failed: {e:#}"
                            )),
                            Err(m) => {
                                Err(anyhow!("{m:#}; requesting the snapshot failed too: {e:#}"))
                            }
                        };
                    }
                }
                match &r {
                    Ok(()) => info!(db = %target.db.name, "migrated"),
                    Err(e) => {
                        warn!(db = %target.db.name, error = %format!("{e:#}"), "migration failed")
                    }
                }
                (i, r)
            });
        }
        let mut out: Vec<Option<Result<()>>> = targets.iter().map(|_| None).collect();
        while let Some(joined) = set.join_next().await {
            match joined {
                Ok((i, r)) => out[i] = Some(r),
                Err(e) => warn!(error = %e, "a migration task failed"),
            }
        }
        out.into_iter()
            .map(|r| r.unwrap_or_else(|| Err(anyhow!("the migration task stopped"))))
            .collect()
    });

    drop(guard);
    if let Client::D1(c) = &client {
        info!(source = %source, api_calls = c.budget().used(), "api calls used");
    }
    Ok(targets
        .into_iter()
        .map(|t| t.db.name)
        .zip(results)
        .collect())
}

/// Requests a snapshot of every table of `db`, unless the lake has no
/// position for it yet (serve takes an initial snapshot anyway).
fn request_full_snapshot(conn: &duckdb::Connection, source: &str, db: &str) -> Result<()> {
    if herdlake_ingest::lake_offset(conn, source, db)?.is_none() {
        return Ok(());
    }
    request_snapshot(conn, source, db, None)?;
    info!(source, db, "snapshot requested");
    Ok(())
}

/// `herdlake migrate`: prints one line per database; exit 1 when any
/// failed.
pub fn command(config: &ConfigSource, args: &MigrateArgs) -> Result<()> {
    let cfg = herdlake_core::load_config(config)?;
    let results = migrate(&cfg, args)?;
    let mut failed = 0usize;
    for (db, r) in &results {
        match r {
            Ok(()) => println!("{db}: ok"),
            Err(e) => {
                failed += 1;
                println!("{db}: failed: {e:#}");
            }
        }
    }
    info!(
        migrated = results.len() - failed,
        failed, "migrate finished"
    );
    if failed > 0 {
        bail!("{failed} of {} databases failed", results.len());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{split_statements, transaction_control};

    fn refused(sql: &str) -> Vec<Option<String>> {
        split_statements(sql)
            .unwrap()
            .iter()
            .map(|s| transaction_control(&s.head).map(str::to_owned))
            .collect()
    }

    #[test]
    fn transaction_statements_are_found_past_comments() {
        assert_eq!(
            refused("-- begin: add a column\nALTER TABLE t ADD c;"),
            [None]
        );
        assert_eq!(
            refused("/* step 1 */ ALTER TABLE t ADD c; /* step 2 */ COMMIT;"),
            [None, Some("COMMIT".to_owned())]
        );
        assert_eq!(
            refused(
                "begin immediate; end transaction; rollback; ROLLBACK TO sp; SAVEPOINT sp; RELEASE sp"
            ),
            [
                Some("BEGIN".to_owned()),
                Some("END".to_owned()),
                Some("ROLLBACK".to_owned()),
                None,
                None,
                None
            ]
        );
        assert_eq!(refused("CREATE TABLE \"begin\" (x)"), [None]);
    }

    #[test]
    fn statements_split_at_their_semicolons() {
        let sql = "-- a; comment\nALTER TABLE t ADD COLUMN a TEXT DEFAULT 'x;y';\n\
                   /* b; */ CREATE TABLE \"q;\" ([c;] INTEGER);;\n\
                   CREATE TEMP TRIGGER tr AFTER INSERT ON t BEGIN UPDATE t SET a = CASE WHEN 1 THEN 'a' END; DELETE FROM t WHERE 0; END;\n\
                   DROP TABLE x";
        let got: Vec<String> = split_statements(sql)
            .unwrap()
            .into_iter()
            .map(|s| s.text)
            .collect();
        assert_eq!(
            got,
            [
                "-- a; comment\nALTER TABLE t ADD COLUMN a TEXT DEFAULT 'x;y';",
                "/* b; */ CREATE TABLE \"q;\" ([c;] INTEGER);",
                "CREATE TEMP TRIGGER tr AFTER INSERT ON t BEGIN UPDATE t SET a = CASE WHEN 1 THEN 'a' END; DELETE FROM t WHERE 0; END;",
                "DROP TABLE x",
            ]
        );
        assert!(split_statements("SELECT 'open").is_err());
        assert!(
            split_statements("  -- only a comment\n")
                .unwrap()
                .is_empty()
        );
    }
}
