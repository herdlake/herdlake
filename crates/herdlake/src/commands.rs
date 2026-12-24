//! `install`, `uninstall`, `sync` and `query`.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail};
use herdlake_core::CaptureLimits;
use herdlake_core::ConfigSource;
use herdlake_core::config::{Config, Mode, SourceSection, Tenant};
use herdlake_lake::{DbRow, LockHeld, Registry, Role, Status, lock, open_lake};
use herdlake_sources::{ApiBudget, Client, DbRef, install_with_probe, read_schema};
use tracing::{error, info, warn};

use crate::UsageError;

pub(crate) fn runtime() -> Result<tokio::runtime::Runtime> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .context("starting the runtime")
}

/// The sources a command works on: all, or the one named.
fn select<'a>(config: &'a Config, source: Option<&str>) -> Result<Vec<&'a SourceSection>> {
    match source {
        None => Ok(config.sources.iter().collect()),
        Some(name) => {
            let found = config
                .sources
                .iter()
                .find(|s| s.name == name)
                .ok_or_else(|| UsageError(format!("the configuration has no source {name:?}")))?;
            Ok(vec![found])
        }
    }
}

/// Refuses push sources: their SDK installs and uninstalls capture.
fn refuse_push(sources: &[&SourceSection]) -> Result<()> {
    if let Some(s) = sources.iter().find(|s| s.mode == Mode::Push) {
        return Err(UsageError(format!(
            "source {:?} uses mode \"push\": its databases are installed by serve when the SDK connects and uninstalled with the SDK's uninstall()",
            s.name
        ))
        .into());
    }
    Ok(())
}

/// The databases of `source` a command works on: every listed one, or
/// the one named.
fn databases(
    rt: &tokio::runtime::Runtime,
    client: &Client,
    source: &str,
    db: Option<&str>,
) -> Result<Vec<DbRef>> {
    let listed = rt
        .block_on(client.discover())
        .with_context(|| format!("listing the databases of source {source:?}"))?;
    match db {
        None => Ok(listed),
        Some(name) => {
            let found: Vec<DbRef> = listed.into_iter().filter(|d| d.name == name).collect();
            if found.is_empty() {
                bail!("source {source:?} has no database {name:?}");
            }
            Ok(found)
        }
    }
}

/// Logs the API calls of each distinct budget (D1 sources of one account
/// share one).
fn log_api_calls(budgets: &[(String, Arc<ApiBudget>)]) {
    let mut seen: Vec<&Arc<ApiBudget>> = Vec::new();
    for (source, budget) in budgets {
        if seen.iter().any(|b| Arc::ptr_eq(b, budget)) {
            continue;
        }
        seen.push(budget);
        info!(source = %source, api_calls = budget.used(), "api calls used");
    }
}

fn budget_of(client: &Client) -> Option<Arc<ApiBudget>> {
    match client {
        Client::D1(c) => Some(c.budget().clone()),
        _ => None,
    }
}

/// The tenant of each new database, with a warning when it falls back to
/// the database name (see [`Tenant`]).
fn tenants(
    registry: &mut Registry,
    source: &SourceSection,
    names: &[String],
) -> Result<HashMap<String, (String, Option<String>)>> {
    let table = match &source.tenant {
        Tenant::Name => {
            return Ok(names
                .iter()
                .map(|n| (n.clone(), (n.clone(), None)))
                .collect());
        }
        Tenant::Map(t) => t,
    };
    let mapped = registry
        .tenants(table, names)
        .with_context(|| format!("reading the tenant mapping table {table:?}"))?;
    Ok(names
        .iter()
        .map(|n| {
            let v = match mapped.get(n) {
                Some(t) => (t.clone(), None),
                None => (
                    n.clone(),
                    Some(format!(
                        "no row for this database in the tenant mapping table {table:?}; using the database name"
                    )),
                ),
            };
            (n.clone(), v)
        })
        .collect())
}

/// Installs capture on the selected databases and registers them as
/// installed. No snapshot: `serve` takes the initial one.
pub fn install(config: &ConfigSource, source: Option<&str>, db: Option<&str>) -> Result<()> {
    let config = herdlake_core::load_config(config)?;
    let sources = select(&config, source)?;
    refuse_push(&sources)?;
    let mut registry = Registry::connect(&config.lake.catalog, &config.workspace_id)?;
    let rt = runtime()?;
    let limits = CaptureLimits::default();
    let (mut installed, mut failed) = (0usize, 0usize);
    let mut budgets = Vec::new();
    // Databases installed again after an uninstall: writes in between were
    // not captured, so they need a snapshot.
    let mut again: Vec<(String, String)> = Vec::new();
    for s in sources {
        let client = Client::from_config(s)?;
        if let Some(b) = budget_of(&client) {
            budgets.push((s.name.clone(), b));
        }
        let dbs = databases(&rt, &client, &s.name, db)?;
        let rows: HashMap<String, DbRow> = registry
            .dbs(&s.name)?
            .into_iter()
            .map(|r| (r.db.clone(), r))
            .collect();
        let new: Vec<String> = dbs
            .iter()
            .filter(|d| !rows.contains_key(&d.name))
            .map(|d| d.name.clone())
            .collect();
        let tenants = tenants(&mut registry, s, &new)?;
        for d in dbs {
            if rows
                .get(&d.name)
                .is_some_and(|r| r.status == Status::Purging)
            {
                failed += 1;
                error!(source = %s.name, db = %d.name, "a purge of this database did not finish; run herdlake purge again first");
                continue;
            }
            match rt.block_on(install_with_probe(&client, &d, &limits)) {
                Ok(done) => {
                    let row = match rows.get(&d.name) {
                        // A deleted database keeps its status: serve sees
                        // it revived and snapshots it from scratch.
                        Some(r) => DbRow {
                            installed: true,
                            status: if r.status == Status::NotInstalled {
                                Status::Pending
                            } else {
                                r.status
                            },
                            ..r.clone()
                        },
                        None => {
                            let (tenant, warning) = tenants
                                .get(&d.name)
                                .cloned()
                                .unwrap_or_else(|| (d.name.clone(), None));
                            DbRow {
                                source: s.name.clone(),
                                db: d.name.clone(),
                                tenant,
                                locator: d.locator.clone(),
                                status: Status::Pending,
                                installed: true,
                                last_change_at: None,
                                last_poll_at: None,
                                error: None,
                                error_count: 0,
                                deleted_at: None,
                                warning,
                            }
                        }
                    };
                    registry.upsert_db(&row)?;
                    if rows.get(&d.name).is_some_and(|r| !r.installed) {
                        again.push((s.name.clone(), d.name.clone()));
                    }
                    installed += 1;
                    info!(
                        source = %s.name,
                        db = %d.name,
                        tables = done.report.tables.len(),
                        "capture installed"
                    );
                }
                Err(e) => {
                    failed += 1;
                    error!(source = %s.name, db = %d.name, error = %e, "installing capture failed");
                }
            }
        }
    }
    if !again.is_empty() {
        let conn = open_lake(&config.lake, Role::Commit)?;
        herdlake_lake::Catalog::new(&conn).ensure_internal()?;
        for (source, db) in &again {
            // Without a position serve takes an initial snapshot anyway.
            if herdlake_ingest::lake_offset(&conn, source, db)?.is_none() {
                continue;
            }
            request_snapshot(&conn, source, db, None)?;
            info!(source = %source, db = %db, "installed again: snapshot requested");
        }
    }
    log_api_calls(&budgets);
    info!(installed, failed, "install finished");
    if failed > 0 {
        bail!("{failed} databases could not be installed");
    }
    Ok(())
}

/// Removes capture from the selected databases. The lake keeps their
/// data. Needs the writer lock: a running serve would install it again.
pub fn uninstall(config: &ConfigSource, source: Option<&str>, db: Option<&str>) -> Result<()> {
    let config = herdlake_core::load_config(config)?;
    let sources = select(&config, source)?;
    refuse_push(&sources)?;
    let guard = lock(&config.lake.catalog, &config.workspace_id)?;
    let mut registry = Registry::connect(&config.lake.catalog, &config.workspace_id)?;
    let rt = runtime()?;
    let (mut removed, mut failed) = (0usize, 0usize);
    let mut budgets = Vec::new();
    for s in sources {
        let client = Client::from_config(s)?;
        if let Some(b) = budget_of(&client) {
            budgets.push((s.name.clone(), b));
        }
        let known: HashMap<String, DbRow> = registry
            .dbs(&s.name)?
            .into_iter()
            .map(|r| (r.db.clone(), r))
            .collect();
        for d in databases(&rt, &client, &s.name, db)? {
            match rt.block_on(herdlake_sources::uninstall(&client, &d)) {
                Ok(()) => {
                    if known.contains_key(&d.name) {
                        registry.set_installed(&s.name, &d.name, false)?;
                        registry.set_status(&s.name, &d.name, Status::NotInstalled)?;
                    }
                    removed += 1;
                    info!(source = %s.name, db = %d.name, "capture removed");
                }
                Err(e) => {
                    failed += 1;
                    error!(source = %s.name, db = %d.name, error = %e, "removing capture failed");
                }
            }
        }
        if s.auto_install {
            warn!(source = %s.name, "auto_install is on: serve installs capture again");
        }
    }
    drop(guard);
    log_api_calls(&budgets);
    info!(removed, failed, "uninstall finished");
    if failed > 0 {
        bail!("{failed} databases could not be uninstalled");
    }
    Ok(())
}

/// Writes a `requested` row for a snapshot of `db` (of the tables in the
/// JSON list `tables`, all without one); serve hands it to the runner.
pub(crate) fn request_snapshot(
    conn: &duckdb::Connection,
    source: &str,
    db: &str,
    tables: Option<&str>,
) -> Result<()> {
    let mut attempt = 0;
    loop {
        attempt += 1;
        let inserted = conn.execute(
            "INSERT INTO lake._herdlake.snapshots (source, db, gen, tables, start_seq, progress, status) \
             SELECT ?, ?, coalesce(max(gen), 0) + 1, ?, NULL, NULL, 'requested' \
             FROM lake._herdlake.snapshots WHERE source = ? AND db = ?",
            duckdb::params![source, db, tables, source, db],
        );
        match inserted {
            Ok(_) => return Ok(()),
            // Serve writes the same table; a conflict is retried.
            Err(e) if attempt < 20 && e.to_string().to_ascii_lowercase().contains("conflict") => {
                std::thread::sleep(Duration::from_millis(100));
            }
            Err(e) => return Err(anyhow::Error::from(e).context("recording the snapshot request")),
        }
    }
}

/// Fails unless a `serve` runs on the lake (it holds the writer lock):
/// only it takes requested snapshots. `what` names the command to run
/// again.
pub(crate) fn require_serve(config: &Config, what: &str) -> Result<()> {
    match lock(&config.lake.catalog, &config.workspace_id) {
        Ok(guard) => {
            drop(guard);
            bail!("herdlake serve is not running on this lake; start it, then run {what} again");
        }
        Err(e) if e.is::<LockHeld>() => Ok(()),
        Err(e) => Err(e),
    }
}

/// Asks the running `serve` for a new snapshot of a database: writes a
/// `requested` row to `_herdlake.snapshots`, which serve picks up.
pub fn sync(config: &ConfigSource, source: &str, db: &str, tables: &[String]) -> Result<()> {
    let config = herdlake_core::load_config(config)?;
    let section = select(&config, Some(source))?[0];
    require_serve(&config, "sync")?;
    let mut registry = Registry::connect(&config.lake.catalog, &config.workspace_id)?;
    let row = registry
        .dbs(source)?
        .into_iter()
        .find(|r| r.db == db)
        .ok_or_else(|| anyhow!("source {source:?} has no registered database {db:?}"))?;
    if !row.installed {
        bail!("database {db:?} of source {source:?} is not installed; run herdlake install first");
    }
    let tables = if tables.is_empty() {
        None
    } else {
        // A name the database does not have would be skipped silently.
        let client = Client::from_config(section)?;
        let dbref = DbRef {
            name: row.db.clone(),
            locator: row.locator.clone(),
        };
        let report = runtime()?
            .block_on(read_schema(&client, &dbref))
            .with_context(|| format!("reading the tables of database {db:?}"))?;
        for t in tables {
            if !report.tables.iter().any(|x| &x.name == t) {
                bail!("database {db:?} of source {source:?} has no table {t:?}");
            }
        }
        let mut t = tables.to_vec();
        t.sort();
        t.dedup();
        Some(serde_json::to_string(&t)?)
    };
    let conn = open_lake(&config.lake, Role::Commit)?;
    request_snapshot(&conn, source, db, tables.as_deref())?;
    info!(source, db, "snapshot requested; the running serve takes it");
    Ok(())
}

/// The address `herdlake query` reaches the running serve on: `listen`,
/// with a wildcard address replaced by the loopback one.
pub(crate) fn serve_address(listen: &str) -> Result<String> {
    let Ok(addr) = listen.parse::<std::net::SocketAddr>() else {
        // A host name.
        return Ok(listen.to_owned());
    };
    if addr.port() == 0 {
        return Err(UsageError(
            "server.listen uses port 0, so serve's port is not known; set a fixed port".to_owned(),
        )
        .into());
    }
    let ip = match addr.ip() {
        std::net::IpAddr::V4(ip) if ip.is_unspecified() => std::net::Ipv4Addr::LOCALHOST.into(),
        std::net::IpAddr::V6(ip) if ip.is_unspecified() => std::net::Ipv6Addr::LOCALHOST.into(),
        ip => ip,
    };
    Ok(std::net::SocketAddr::new(ip, addr.port()).to_string())
}

/// A value of a JSON result as table text: NULL for null, strings
/// unquoted with line breaks escaped so rows stay on one line.
fn cell(v: &serde_json::Value) -> String {
    match v {
        serde_json::Value::Null => "NULL".to_owned(),
        serde_json::Value::String(s) => s
            .replace('\\', "\\\\")
            .replace('\n', "\\n")
            .replace('\r', "\\r")
            .replace('\t', "\\t"),
        other => other.to_string(),
    }
}

/// The rows of a `/v1/query` JSON result as an aligned text table.
fn render_table(result: &serde_json::Value) -> String {
    let header: Vec<String> = result["columns"]
        .as_array()
        .map(|c| {
            c.iter()
                .map(|c| c["name"].as_str().unwrap_or_default().to_owned())
                .collect()
        })
        .unwrap_or_default();
    let rows: Vec<Vec<String>> = result["rows"]
        .as_array()
        .map(|rows| {
            rows.iter()
                .map(|r| {
                    r.as_array()
                        .map(|r| r.iter().map(cell).collect())
                        .unwrap_or_default()
                })
                .collect()
        })
        .unwrap_or_default();
    let mut widths: Vec<usize> = header.iter().map(|h| h.chars().count()).collect();
    for r in &rows {
        for (i, v) in r.iter().enumerate() {
            if let Some(w) = widths.get_mut(i) {
                *w = (*w).max(v.chars().count());
            }
        }
    }
    let line = |cells: &[String]| {
        let padded: Vec<String> = cells
            .iter()
            .zip(&widths)
            .map(|(c, w)| format!("{c:<w$}"))
            .collect();
        padded.join(" | ").trim_end().to_owned()
    };
    let mut out = String::new();
    out += &line(&header);
    out.push('\n');
    let rule: Vec<String> = widths.iter().map(|w| "-".repeat(*w)).collect();
    out += &rule.join("-+-");
    out.push('\n');
    for r in &rows {
        out += &line(r);
        out.push('\n');
    }
    let n = rows.len();
    out += &format!("({n} {})\n", if n == 1 { "row" } else { "rows" });
    if result["truncated"] == serde_json::Value::Bool(true) {
        out += "(truncated: the result has more rows than query.max_rows)\n";
    }
    out
}

/// `herdlake extensions install`: the lake's DuckDB extensions into
/// `HERDLAKE_EXTENSION_DIR`, so a container never downloads them.
pub fn install_extensions() -> Result<()> {
    let (dir, names) = herdlake_lake::install_extensions()?;
    let dir = if dir.is_empty() {
        "the default DuckDB directory"
    } else {
        &dir
    };
    println!("installed {} into {dir}", names.join(", "));
    Ok(())
}

/// Runs `sql` on the running serve (`POST /v1/query` on `server.listen`
/// with `server.query_token`) and prints the rows as a table.
pub fn query(config: &ConfigSource, sql: &str) -> Result<()> {
    let config = herdlake_core::load_config(config)?;
    let Some(token) = config.server.query_token.as_deref() else {
        return Err(UsageError(
            "server.query_token is not set, so serve does not answer queries".to_owned(),
        )
        .into());
    };
    let addr = serve_address(&config.server.listen)?;
    let client = reqwest::blocking::Client::builder()
        .timeout(Duration::from_secs(
            config.query.timeout_s.saturating_add(30),
        ))
        .build()
        .context("starting the HTTP client")?;
    let resp = client
        .post(format!("http://{addr}/v1/query"))
        .bearer_auth(token)
        .json(&serde_json::json!({ "sql": sql }))
        .send()
        .map_err(|e| anyhow!("cannot reach herdlake serve on {addr}; is it running? ({e})"))?;
    let status = resp.status();
    let body: serde_json::Value = resp
        .json()
        .with_context(|| format!("reading the answer of serve on {addr} ({status})"))?;
    if !status.is_success() {
        let msg = body["error"].as_str().unwrap_or("no message");
        bail!("the query failed ({status}): {msg}");
    }
    print!("{}", render_table(&body));
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{render_table, serve_address};
    use serde_json::json;

    #[test]
    fn tables_are_aligned() {
        let t = render_table(&json!({
            "columns": [{"name": "id", "type": "BIGINT"}, {"name": "value", "type": "VARCHAR"}],
            "rows": [[1, "a"], [100, null], [2, "x\ny"]],
            "truncated": true
        }));
        assert_eq!(
            t,
            "id  | value\n----+------\n1   | a\n100 | NULL\n2   | x\\ny\n(3 rows)\n(truncated: the result has more rows than query.max_rows)\n"
        );
    }

    #[test]
    fn wildcard_addresses_become_loopback() {
        assert_eq!(serve_address("0.0.0.0:8080").unwrap(), "127.0.0.1:8080");
        assert_eq!(serve_address("[::]:8080").unwrap(), "[::1]:8080");
        assert_eq!(serve_address("10.0.0.2:80").unwrap(), "10.0.0.2:80");
        assert_eq!(serve_address("localhost:80").unwrap(), "localhost:80");
        assert!(serve_address("127.0.0.1:0").is_err());
    }
}
