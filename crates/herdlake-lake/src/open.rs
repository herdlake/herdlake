use std::collections::BTreeMap;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::SystemTime;

use anyhow::{Context, Result};
use duckdb::{Config, Connection};
use herdlake_core::config::LakeSection;

/// Which job a connection serves; it decides the thread budget.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Role {
    /// The ingest commit path: DuckDB's default threads.
    Commit,
    /// Maintenance (flush, compaction): 4 threads.
    Background,
    /// The query engine: the lake attached read-only, without the commit
    /// retry settings. The caller sets threads and locks the connection.
    Query,
    /// The Iceberg publisher: attached read-only like [`Role::Query`],
    /// takes no lock, and always loads httpfs to write the Iceberg files.
    Publish,
}

impl Role {
    fn read_only(self) -> bool {
        matches!(self, Role::Query | Role::Publish)
    }
}

/// How long a pooled catalog connection may stay idle, in milliseconds.
const POOL_IDLE_MS: u64 = 60_000;

/// Used when the config carries no `inlining_row_limit` (twice the default
/// `flush_rows`).
const DEFAULT_INLINING_ROW_LIMIT: u64 = 100_000;

pub(crate) fn sql_str(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

/// The libpq connection string of the catalog. A leading `postgres:` (the
/// DuckDB spelling, as in `postgres:dbname=x`) is dropped; URIs and plain
/// `key=value` strings pass through.
pub fn pg_conninfo(catalog: &str) -> &str {
    match catalog.strip_prefix("postgres:") {
        Some(rest) if !rest.starts_with("//") => rest,
        _ => catalog,
    }
}

/// The environment variable naming a directory of preinstalled DuckDB
/// extensions. When it is set, every connection installs and loads its
/// extensions from there, so a container needs no download at runtime.
pub const EXTENSION_DIR_ENV: &str = "HERDLAKE_EXTENSION_DIR";

/// The extensions the lake uses; `herdlake extensions install` puts them
/// into [`EXTENSION_DIR_ENV`].
pub const LAKE_EXTENSIONS: [&str; 4] = ["ducklake", "postgres", "httpfs", "parquet"];

/// Points `conn`'s extension directory at [`EXTENSION_DIR_ENV`] when it is
/// set. Call it before the first `INSTALL` or `LOAD`.
fn use_extension_dir(conn: &Connection) -> Result<()> {
    if let Some(dir) = std::env::var_os(EXTENSION_DIR_ENV).filter(|d| !d.is_empty()) {
        let dir = dir.to_string_lossy();
        conn.execute_batch(&format!("SET extension_directory = {};", sql_str(&dir)))
            .with_context(|| format!("setting the extension directory from {EXTENSION_DIR_ENV}"))?;
    }
    Ok(())
}

/// Installs the lake's extensions into the extension directory (the one
/// [`EXTENSION_DIR_ENV`] names, or DuckDB's default) and loads each once to
/// check it. Returns the directory and the installed extensions.
pub fn install_extensions() -> Result<(String, Vec<String>)> {
    let conn = Connection::open_in_memory()?;
    use_extension_dir(&conn)?;
    for ext in LAKE_EXTENSIONS {
        conn.execute_batch(&format!("INSTALL {ext}; LOAD {ext};"))
            .with_context(|| format!("installing the {ext} extension"))?;
    }
    let dir: String = conn.query_row("SELECT current_setting('extension_directory')", [], |r| {
        r.get(0)
    })?;
    let names = LAKE_EXTENSIONS
        .iter()
        .map(|e| (*e).to_owned())
        .collect::<Vec<_>>();
    Ok((dir, names))
}

/// What identifies an extension file on disk.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Fingerprint {
    len: u64,
    modified: Option<SystemTime>,
    /// Device, inode and the change time, which a rewrite cannot set back.
    #[cfg(unix)]
    file: (u64, u64, i64, i64),
}

fn fingerprint(path: &str) -> Option<Fingerprint> {
    let m = std::fs::metadata(path).ok()?;
    Some(Fingerprint {
        len: m.len(),
        modified: m.modified().ok(),
        #[cfg(unix)]
        file: {
            use std::os::unix::fs::MetadataExt;
            (m.dev(), m.ino(), m.ctime(), m.ctime_nsec())
        },
    })
}

/// An extension file whose signature this process has checked.
struct Verified {
    path: String,
    print: Fingerprint,
}

/// The files checked so far, by (extension directory, extension). Checking
/// the signatures is nearly all the CPU an instance costs to open, and
/// `serve` opens several.
static VERIFIED: Mutex<BTreeMap<(String, &'static str), Verified>> = Mutex::new(BTreeMap::new());

/// The [`LAKE_EXTENSIONS`] an instance of `role` loads.
fn needed_extensions(cfg: &LakeSection, role: Role) -> Vec<&'static str> {
    let uses_s3 = cfg.s3.is_some() || cfg.data_path.starts_with("s3://") || role == Role::Publish;
    LAKE_EXTENSIONS
        .into_iter()
        .filter(|e| *e != "httpfs" || uses_s3)
        .collect()
}

fn extension_dir_key() -> String {
    std::env::var_os(EXTENSION_DIR_ENV)
        .map(|d| d.to_string_lossy().into_owned())
        .unwrap_or_default()
}

/// Opens an in-memory DuckDB that checks the signature of every extension
/// it loads, installs and loads those `role` needs, and remembers the files
/// so that later internal instances skip the check ([`open_lake`]). The
/// lake is not attached yet: see [`attach_lake`].
pub fn verified_instance(cfg: &LakeSection, role: Role) -> Result<Connection> {
    let conn = Connection::open_in_memory()?;
    use_extension_dir(&conn)?;
    let dir = extension_dir_key();
    for ext in needed_extensions(cfg, role) {
        conn.execute_batch(&format!("INSTALL {ext};"))
            .with_context(|| format!("installing the {ext} extension"))?;
        let path = extension_path(&conn, ext)?;
        let before = path.as_deref().and_then(fingerprint);
        conn.execute_batch(&format!("LOAD {ext};"))
            .with_context(|| format!("loading the {ext} extension"))?;
        // Only a file that stayed the same around the check counts.
        if let (Some(path), Some(print)) = (path, before)
            && fingerprint(&path).as_ref() == Some(&print)
        {
            VERIFIED
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .insert((dir.clone(), ext), Verified { path, print });
        }
    }
    Ok(conn)
}

/// The file an installed extension loads from.
fn extension_path(conn: &Connection, ext: &str) -> Result<Option<String>> {
    let mut st = conn.prepare(
        "SELECT install_path FROM duckdb_extensions() \
         WHERE installed AND (extension_name = ?1 OR list_contains(aliases, ?1))",
    )?;
    let paths = st
        .query_map([ext], |r| r.get::<_, Option<String>>(0))?
        .collect::<Result<Vec<_>, _>>()?;
    Ok(paths.into_iter().flatten().next())
}

/// An instance that loads the extensions `role` needs without checking
/// their signatures again; `None` unless this process checked every one of
/// the files and none changed since. Whoever can replace a file in that
/// moment can replace the herdlake binary too. Never for user SQL.
fn trusted_instance(cfg: &LakeSection, role: Role) -> Result<Option<Connection>> {
    let needed = needed_extensions(cfg, role);
    let dir = extension_dir_key();
    {
        let verified = VERIFIED.lock().unwrap_or_else(|e| e.into_inner());
        let unchanged = |ext: &&'static str| {
            verified
                .get(&(dir.clone(), *ext))
                .is_some_and(|v| fingerprint(&v.path).as_ref() == Some(&v.print))
        };
        if !needed.iter().all(unchanged) {
            return Ok(None);
        }
    }
    // Nothing but the files checked above may load.
    let config = Config::default()
        .allow_unsigned_extensions()?
        .enable_autoload_extension(false)?
        .with("autoinstall_known_extensions", "false")?;
    let conn = Connection::open_in_memory_with_flags(config)?;
    use_extension_dir(&conn)?;
    for ext in needed {
        conn.execute_batch(&format!("LOAD {ext};"))
            .with_context(|| format!("loading the {ext} extension"))?;
    }
    Ok(Some(conn))
}

/// Opens an in-memory DuckDB with the DuckLake catalog attached as `lake`.
/// Extension signatures are checked once per process and file; a
/// [`Role::Query`] instance, which runs user SQL, always checks them.
pub fn open_lake(cfg: &LakeSection, role: Role) -> Result<Connection> {
    let trusted = if role == Role::Query {
        None
    } else {
        trusted_instance(cfg, role)?
    };
    let conn = match trusted {
        Some(conn) => conn,
        None => verified_instance(cfg, role)?,
    };
    attach_lake(conn, cfg, role)
}

/// Attaches the lake to an instance from [`verified_instance`] and applies
/// the settings of `role`, which must be the one the instance was made for.
pub fn attach_lake(conn: Connection, cfg: &LakeSection, role: Role) -> Result<Connection> {
    if let Some(s3) = &cfg.s3 {
        let endpoint = s3
            .endpoint
            .as_ref()
            .map(|e| format!(", ENDPOINT {}", sql_str(e)))
            .unwrap_or_default();
        let token = s3
            .session_token
            .as_ref()
            .map(|t| format!(", SESSION_TOKEN {}", sql_str(t)))
            .unwrap_or_default();
        // The statement text holds the secret; errors must not echo it.
        conn.execute_batch(&format!(
            "CREATE SECRET lake_s3 (TYPE s3, KEY_ID {}, SECRET {}, REGION {}, URL_STYLE {}, USE_SSL {}{endpoint}{token});",
            sql_str(&s3.key_id),
            sql_str(&s3.secret),
            sql_str(&s3.region),
            sql_str(&s3.url_style),
            s3.use_ssl,
        ))
        .map_err(|_| anyhow::anyhow!("creating the S3 secret failed"))?;
    }
    let options = if role.read_only() {
        "READ_ONLY".to_owned()
    } else {
        let inline = cfg.inlining_row_limit.unwrap_or(DEFAULT_INLINING_ROW_LIMIT);
        format!("DATA_INLINING_ROW_LIMIT {inline}")
    };
    // The query engine keeps the catalog password out of the attach string,
    // which `duckdb_databases()` shows: it goes into the default postgres
    // secret, whose fields libpq gets ahead of the connection string.
    let mut conninfo = pg_conninfo(&cfg.catalog).to_owned();
    if role.read_only()
        && let Some((without, password)) = split_password(&conninfo)
    {
        conn.execute_batch(&format!(
            "CREATE SECRET (TYPE postgres, PASSWORD {});",
            sql_str(&password)
        ))
        .map_err(|_| anyhow::anyhow!("creating the catalog secret failed"))?;
        conninfo = without;
    }
    // Pushed down, a small catalog query takes four round trips (it is
    // prepared to learn its types) instead of one per table it reads.
    // A pooled catalog connection idle this long is closed, also while
    // nothing asks for one: an instance that rests (the snapshot writer
    // between snapshots, the query engine between queries) holds none.
    conn.execute_batch(&format!(
        "SET pg_enable_remote_pushdown = false;
         SET GLOBAL pg_pool_enable_reaper_thread = true;
         SET GLOBAL pg_pool_idle_timeout_millis = {POOL_IDLE_MS};"
    ))
    .context("applying lake settings")?;
    if let Some(total) = cfg.catalog_max_connections {
        // Past its share, an instance waits for one of its connections to
        // come free instead of opening another.
        conn.execute_batch(&format!(
            "SET GLOBAL pg_pool_max_connections = {};
             SET GLOBAL pg_pool_acquire_mode = 'wait';",
            role_connections(total, role)
        ))
        .context("applying lake settings")?;
    }
    conn.execute_batch(&format!(
        "ATTACH {} AS lake (DATA_PATH {}, {options});",
        sql_str(&format!("ducklake:postgres:{conninfo}")),
        sql_str(&cfg.data_path),
    ))
    .map_err(|e| anyhow::anyhow!("attaching the lake failed: {}", redact(&e.to_string(), cfg)))?;
    let memory_limit = role_memory_limit(cfg, role);
    conn.execute_batch(&format!("SET memory_limit = {};", sql_str(&memory_limit)))
        .context("applying lake settings")?;
    if !role.read_only() {
        conn.execute_batch(
            "SET ducklake_retry_wait_ms = 5;
             SET ducklake_max_retry_count = 100;",
        )
        .context("applying lake settings")?;
    }
    if role == Role::Background {
        conn.execute_batch("SET threads = 4;")?;
    }
    if role == Role::Publish {
        // Inside `serve` the publisher shares the machine with the commit
        // path: few threads, half the memory, and spilling so a large
        // table still copies under the smaller limit.
        let n = PUBLISH_TEMP.fetch_add(1, Ordering::Relaxed);
        let temp =
            std::env::temp_dir().join(format!("herdlake-publish-{}-{n}", std::process::id()));
        // Under a connection cap, one thread: more could wait on each
        // other for the publisher's connections.
        let threads = if cfg.catalog_max_connections.is_some() {
            1
        } else {
            PUBLISH_THREADS
        };
        conn.execute_batch(&format!(
            "SET threads = {threads}; SET temp_directory = {};",
            sql_str(&temp.display().to_string())
        ))
        .context("applying publish settings")?;
    }
    Ok(conn)
}

/// Threads of a [`Role::Publish`] connection.
const PUBLISH_THREADS: u32 = 2;

/// Numbers the spill directories of publish connections in this process.
static PUBLISH_TEMP: AtomicU64 = AtomicU64::new(0);

/// The catalog connections of one instance of `role` when a `serve` may
/// open `total`, less the Iceberg publisher's own
/// ([`herdlake_core::PUBLISH_CATALOG_CONNECTIONS`]): one each for the
/// writer lock, the three `Commit` instances (commit, snapshot writer,
/// fold), maintenance and the registry reads of the status page; the query
/// engine gets the rest ([`query_connections`]). The publisher runs one
/// thread: one connection for it and one for its transaction.
fn role_connections(total: u32, role: Role) -> u32 {
    match role {
        Role::Commit | Role::Background => 1,
        Role::Publish => 2,
        Role::Query => query_connections(total),
    }
}

/// The query engine's share of `total` catalog connections.
pub fn query_connections(total: u32) -> u32 {
    total.saturating_sub(6).max(1)
}

/// The `memory_limit` [`open_lake`] gives a connection of `role`: the
/// configured one, half of it for [`Role::Publish`].
pub fn role_memory_limit(cfg: &LakeSection, role: Role) -> String {
    if role == Role::Publish {
        half_memory_limit(&cfg.memory_limit).unwrap_or_else(|| cfg.memory_limit.clone())
    } else {
        cfg.memory_limit.clone()
    }
}

/// Half of a DuckDB size string such as `2GB`, `512 MiB` or `1.5gb`, in
/// bytes (`<n>B`); `None` when it does not parse.
fn half_memory_limit(limit: &str) -> Option<String> {
    let bytes = parse_memory_limit(limit)? as f64 / 2.0;
    (bytes >= 1.0).then(|| format!("{}B", bytes as u64))
}

/// A DuckDB size string such as `2GB`, `512 MiB` or `1.5gb` in bytes
/// (B, KB/MB/GB/TB by 1000, KiB/MiB/GiB/TiB by 1024); `None` when it does
/// not parse.
pub fn parse_memory_limit(limit: &str) -> Option<u64> {
    let t = limit.trim();
    let split = t
        .find(|c: char| !(c.is_ascii_digit() || c == '.'))
        .unwrap_or(t.len());
    let (number, unit) = t.split_at(split);
    let number: f64 = number.parse().ok()?;
    let factor: f64 = match unit.trim().to_ascii_lowercase().as_str() {
        "" | "b" | "byte" | "bytes" => 1.0,
        "k" | "kb" | "kilobyte" | "kilobytes" => 1e3,
        "m" | "mb" | "megabyte" | "megabytes" => 1e6,
        "g" | "gb" | "gigabyte" | "gigabytes" => 1e9,
        "t" | "tb" | "terabyte" | "terabytes" => 1e12,
        "kib" => 1024.0,
        "mib" => 1024.0 * 1024.0,
        "gib" => 1024.0 * 1024.0 * 1024.0,
        "tib" => 1024.0 * 1024.0 * 1024.0 * 1024.0,
        _ => return None,
    };
    let bytes = number * factor;
    (bytes.is_finite() && bytes >= 0.0).then_some(bytes as u64)
}

/// What DuckDB holds in memory for `conn`'s database instance, by tag
/// (`duckdb_memory()`: memory plus spilled temporary storage, in bytes),
/// largest first, without empty tags.
pub fn duckdb_memory(conn: &Connection) -> Result<Vec<(String, i64)>> {
    Ok(conn
        .prepare(
            "SELECT tag, (memory_usage_bytes + temporary_storage_bytes)::BIGINT AS b \
             FROM duckdb_memory() WHERE b > 0 ORDER BY b DESC",
        )?
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
        .collect::<Result<_, _>>()?)
}

/// The [`duckdb_memory`] tags that hold only caches DuckDB rebuilds on
/// demand. DuckLake keeps the table statistics of every snapshot it reads
/// in the object cache; those of old snapshots are never read again, but
/// DuckDB only evicts them once the instance reaches its `memory_limit`.
const CACHE_TAGS: [&str; 2] = ["OBJECT_CACHE", "EXTERNAL_FILE_CACHE"];

/// A trim is skipped while the caches hold less than this.
const TRIM_MIN_BYTES: i64 = 16 << 20;

/// Overrides [`TRIM_MIN_BYTES`], so tests can trim small caches. Debug
/// builds only.
#[cfg(debug_assertions)]
pub const TEST_TRIM_MIN_BYTES_ENV: &str = "HERDLAKE_TEST_TRIM_MIN_BYTES";

fn trim_min_bytes() -> i64 {
    #[cfg(debug_assertions)]
    if let Some(b) = std::env::var(TEST_TRIM_MIN_BYTES_ENV)
        .ok()
        .and_then(|v| v.parse::<i64>().ok())
    {
        return b;
    }
    TRIM_MIN_BYTES
}

/// The `memory_limit` a trim lowers to for a moment, above what the
/// allocator holds.
const TRIM_SLACK_BYTES: i64 = 16 << 20;

/// The one [`duckdb_memory`] tag besides [`CACHE_TAGS`] a trim ignores:
/// the allocator's own memory, which a lower limit cannot evict or spill.
const ALLOCATOR_TAG: &str = "ALLOCATOR";

/// What [`trim_caches`] did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TrimOutcome {
    /// The limit was lowered and set again.
    pub trimmed: bool,
    /// Bytes the instance holds less afterwards.
    pub freed: u64,
    /// The limit was below the configured one (an earlier trim failed to
    /// set it back) and was set again first.
    pub restored: bool,
    /// The trim was skipped because the instance held these tags (bytes)
    /// besides caches.
    pub held: Vec<(String, i64)>,
}

/// Drops the caches of `conn`'s DuckDB instance ([`CACHE_TAGS`]): lowers
/// its `memory_limit` to a few MB, which makes DuckDB evict them, and sets
/// `limit` again. Run it on the thread that owns the connection, between
/// its jobs: the instance must not run anything else meanwhile.
///
/// - First, a limit found below half of `limit` (a restore that failed
///   before) is set again, whatever else happens.
/// - Skipped while the caches are small, and while the instance holds
///   anything besides caches and allocator memory: DuckDB evicts other
///   blocks (tables, intermediates) before cache entries, so a lower limit
///   would spill those and keep the cache. [`TrimOutcome::held`] says what.
/// - The limit is set back even when lowering it fails, with one retry;
///   only failing to set it back is an error (the next call retries).
pub fn trim_caches(conn: &Connection, limit: &str) -> Result<TrimOutcome> {
    let mut out = TrimOutcome::default();
    let restore = || -> Result<()> {
        let sql = format!("SET memory_limit = {};", sql_str(limit));
        conn.execute_batch(&sql)
            .or_else(|_| conn.execute_batch(&sql))
            .context("setting the memory limit back after a cache trim")
    };
    let current: String =
        conn.query_row("SELECT current_setting('memory_limit')", [], |r| r.get(0))?;
    if let (Some(now), Some(want)) = (parse_memory_limit(&current), parse_memory_limit(limit))
        && now.saturating_mul(2) < want
    {
        restore()?;
        out.restored = true;
    }
    let before = duckdb_memory(conn)?;
    let total: i64 = before.iter().map(|(_, b)| b).sum();
    let cached: i64 = before
        .iter()
        .filter(|(tag, _)| CACHE_TAGS.contains(&tag.as_str()))
        .map(|(_, b)| b)
        .sum();
    let allocator: i64 = before
        .iter()
        .filter(|(tag, _)| tag == ALLOCATOR_TAG)
        .map(|(_, b)| b)
        .sum();
    out.held = before
        .iter()
        .filter(|(tag, _)| !CACHE_TAGS.contains(&tag.as_str()) && tag != ALLOCATOR_TAG)
        .cloned()
        .collect();
    if cached < trim_min_bytes() || !out.held.is_empty() {
        return Ok(out);
    }
    let target = TRIM_SLACK_BYTES + allocator;
    // Lowering may fail when the rest cannot be evicted; DuckDB then keeps
    // the old limit, and the restore sets it again either way.
    let _ = conn.execute_batch(&format!("SET memory_limit = '{target}B';"));
    restore()?;
    let after: i64 = duckdb_memory(conn)?.iter().map(|(_, b)| b).sum();
    out.trimmed = true;
    out.freed = u64::try_from(total - after).unwrap_or(0);
    Ok(out)
}

/// The catalog string may hold a password; keep it out of error text.
fn redact(msg: &str, cfg: &LakeSection) -> String {
    msg.replace(pg_conninfo(&cfg.catalog), "<catalog>")
}

/// `conninfo` as a `key=value` string without its password, and the
/// password; `None` when it has no password or is a URI this does not
/// take apart (several hosts, IPv6 literals). The password comes unquoted
/// and percent-decoded. Callers that need the catalog password use this
/// one parser, so they cannot disagree about where it is.
pub fn split_password(conninfo: &str) -> Option<(String, String)> {
    let mut pairs = conninfo_pairs(conninfo)?;
    // libpq takes the last setting of a keyword.
    let password = pairs.iter().rev().find(|(k, _)| k == "password")?.1.clone();
    pairs.retain(|(k, _)| k != "password");
    let rest = pairs
        .iter()
        .map(|(k, v)| format!("{k}={}", kv_quote(v)))
        .collect::<Vec<_>>()
        .join(" ");
    Some((rest, password))
}

/// The pairs of a libpq URI or `key=value` string, values unquoted and
/// decoded.
pub(crate) fn conninfo_pairs(conninfo: &str) -> Option<Vec<(String, String)>> {
    if conninfo.starts_with("postgresql://") || conninfo.starts_with("postgres://") {
        uri_pairs(conninfo)
    } else {
        kv_pairs(conninfo)
    }
}

pub(crate) fn kv_quote(v: &str) -> String {
    format!("'{}'", v.replace('\\', "\\\\").replace('\'', "\\'"))
}

/// The pairs of a libpq `key=value` string, values unquoted.
fn kv_pairs(s: &str) -> Option<Vec<(String, String)>> {
    let mut out = Vec::new();
    let mut chars = s.chars().peekable();
    loop {
        while chars.next_if(|c| c.is_whitespace()).is_some() {}
        if chars.peek().is_none() {
            return Some(out);
        }
        let mut key = String::new();
        while let Some(c) = chars.next_if(|c| *c != '=' && !c.is_whitespace()) {
            key.push(c);
        }
        while chars.next_if(|c| c.is_whitespace()).is_some() {}
        chars.next_if_eq(&'=')?;
        while chars.next_if(|c| c.is_whitespace()).is_some() {}
        let mut value = String::new();
        if chars.next_if_eq(&'\'').is_some() {
            loop {
                match chars.next()? {
                    '\\' => value.push(chars.next()?),
                    '\'' => break,
                    c => value.push(c),
                }
            }
        } else {
            while let Some(c) = chars.next_if(|c| !c.is_whitespace()) {
                if c == '\\' {
                    value.push(chars.next()?);
                } else {
                    value.push(c);
                }
            }
        }
        out.push((key, value));
    }
}

fn percent_decode(s: &str) -> Option<String> {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            let hex = std::str::from_utf8(bytes.get(i + 1..i + 3)?).ok()?;
            out.push(u8::from_str_radix(hex, 16).ok()?);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).ok()
}

/// The pairs of a `postgresql://user:password@host:port/dbname?k=v` URI.
fn uri_pairs(uri: &str) -> Option<Vec<(String, String)>> {
    let rest = uri.split_once("://")?.1;
    let (main, query) = match rest.split_once('?') {
        Some((m, q)) => (m, Some(q)),
        None => (rest, None),
    };
    let (authority, dbname) = match main.split_once('/') {
        Some((a, d)) => (a, Some(d)),
        None => (main, None),
    };
    let (userinfo, hostport) = match authority.rsplit_once('@') {
        Some((u, h)) => (Some(u), h),
        None => (None, authority),
    };
    if hostport.contains([',', '[']) {
        return None;
    }
    let mut out = Vec::new();
    if let Some(userinfo) = userinfo {
        let (user, password) = match userinfo.split_once(':') {
            Some((u, p)) => (u, Some(p)),
            None => (userinfo, None),
        };
        if !user.is_empty() {
            out.push(("user".to_owned(), percent_decode(user)?));
        }
        if let Some(p) = password {
            out.push(("password".to_owned(), percent_decode(p)?));
        }
    }
    let (host, port) = match hostport.split_once(':') {
        Some((h, p)) => (h, Some(p)),
        None => (hostport, None),
    };
    if !host.is_empty() {
        out.push(("host".to_owned(), percent_decode(host)?));
    }
    if let Some(p) = port.filter(|p| !p.is_empty()) {
        out.push(("port".to_owned(), p.to_owned()));
    }
    if let Some(d) = dbname.filter(|d| !d.is_empty()) {
        out.push(("dbname".to_owned(), percent_decode(d)?));
    }
    for kv in query
        .into_iter()
        .flat_map(|q| q.split('&'))
        .filter(|kv| !kv.is_empty())
    {
        let (k, v) = kv.split_once('=')?;
        out.push((percent_decode(k)?, percent_decode(v)?));
    }
    Some(out)
}

#[cfg(test)]
mod tests {
    #[test]
    fn half_memory_limits() {
        use super::half_memory_limit as half;
        assert_eq!(half("2GB").as_deref(), Some("1000000000B"));
        assert_eq!(half(" 1 GiB ").as_deref(), Some("536870912B"));
        assert_eq!(half("1.5gb").as_deref(), Some("750000000B"));
        assert_eq!(half("512MB").as_deref(), Some("256000000B"));
        assert_eq!(half("80%"), None);
        assert_eq!(half("lots"), None);
        assert_eq!(half(""), None);
    }

    #[test]
    fn memory_limits_parse() {
        assert_eq!(parse_memory_limit("1GB"), Some(1_000_000_000));
        assert_eq!(parse_memory_limit("2 GiB"), Some(2 << 30));
        assert_eq!(parse_memory_limit("256MB"), Some(256_000_000));
        assert_eq!(parse_memory_limit("123"), Some(123));
        assert_eq!(parse_memory_limit("80%"), None);
    }

    use super::*;

    #[test]
    fn passwords_come_out_of_connection_strings() {
        assert_eq!(
            split_password("postgresql://u%40x:p%40ss@h:5432/db?sslmode=disable"),
            Some((
                "user='u@x' host='h' port='5432' dbname='db' sslmode='disable'".to_owned(),
                "p@ss".to_owned()
            ))
        );
        assert_eq!(
            split_password("dbname=x password='a b\\'c' user=u"),
            Some(("dbname='x' user='u'".to_owned(), "a b'c".to_owned()))
        );
        assert_eq!(
            split_password("host=h password = pw"),
            Some(("host='h'".to_owned(), "pw".to_owned()))
        );
        // Every password entry goes; libpq uses the last one.
        assert_eq!(
            split_password("password=a dbname=x password=b"),
            Some(("dbname='x'".to_owned(), "b".to_owned()))
        );
        assert_eq!(
            split_password("postgresql://u:a@h/db?password=b&sslmode=require"),
            Some((
                "user='u' host='h' dbname='db' sslmode='require'".to_owned(),
                "b".to_owned()
            ))
        );
        assert_eq!(
            split_password("postgresql://u@h/db?password=c"),
            Some(("user='u' host='h' dbname='db'".to_owned(), "c".to_owned()))
        );
        assert_eq!(split_password("postgresql://u@h/db"), None);
        assert_eq!(split_password("dbname=x"), None);
        assert_eq!(split_password("postgresql://u:p@h1,h2/db"), None);
        assert_eq!(split_password("dbname='unterminated password=x"), None);
    }
}
