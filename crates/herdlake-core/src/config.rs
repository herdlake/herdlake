//! TOML configuration. String values may reference environment variables as
//! `${NAME}`; a missing variable is an error that names the variable and
//! never prints any value.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Deserializer};

use crate::types::LakeType;

#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    #[error("cannot read config {path}: {message}")]
    Read { path: String, message: String },
    #[error("invalid config: {0}")]
    Parse(String),
    #[error("environment variable {0} is not set")]
    MissingEnv(String),
    #[error("unterminated ${{ reference in a config string")]
    BadReference,
    #[error("source {source_name:?}: {message}")]
    Source {
        source_name: String,
        message: String,
    },
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// Always `default` in the open-source build; loading refuses any
    /// other value.
    #[serde(default = "default_workspace")]
    pub workspace_id: String,
    pub lake: LakeSection,
    #[serde(default)]
    pub ingest: IngestSection,
    #[serde(default)]
    pub maintenance: MaintenanceSection,
    #[serde(default)]
    pub server: ServerSection,
    #[serde(default)]
    pub query: QuerySection,
    /// Publishing to an Iceberg REST catalog; off without this section.
    pub iceberg: Option<IcebergSection>,
    #[serde(default, rename = "source")]
    pub sources: Vec<SourceSection>,
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct ServerSection {
    /// Address the HTTP server listens on.
    pub listen: String,
    /// Bearer token the push SDKs present. Required (16 bytes or more) when
    /// any source uses `mode = "push"`.
    pub push_token: Option<String>,
    /// Bearer token (and Postgres protocol password) for queries, 16 bytes
    /// or more and different from `push_token`. Without it queries are off.
    pub query_token: Option<String>,
    /// Bearer token (or Basic password) for the status page and metrics,
    /// 16 bytes or more and different from the other two tokens. Without it
    /// those routes answer 404.
    pub admin_token: Option<String>,
    /// Address of the Postgres protocol server (only when queries are on).
    pub pg_listen: String,
    pub max_body_bytes: u64,
    /// Milliseconds a request waits for a job before it gets `idle`.
    pub hold_ms: u64,
    /// Seconds a handed-out job may stay unanswered.
    pub job_timeout_s: u64,
    /// Longest pause, in seconds, a migration may hold a database.
    pub pause_ttl_s: u64,
}

impl Default for ServerSection {
    fn default() -> Self {
        Self {
            listen: "127.0.0.1:8080".to_owned(),
            push_token: None,
            query_token: None,
            admin_token: None,
            pg_listen: "127.0.0.1:5433".to_owned(),
            max_body_bytes: 33_554_432,
            hold_ms: 2000,
            job_timeout_s: 30,
            pause_ttl_s: 600,
        }
    }
}

impl std::fmt::Debug for ServerSection {
    /// The push and query tokens are credentials.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ServerSection")
            .field("listen", &self.listen)
            .field("push_token", &self.push_token.as_ref().map(|_| "<set>"))
            .field("query_token", &self.query_token.as_ref().map(|_| "<set>"))
            .field("admin_token", &self.admin_token.as_ref().map(|_| "<set>"))
            .field("pg_listen", &self.pg_listen)
            .field("max_body_bytes", &self.max_body_bytes)
            .field("hold_ms", &self.hold_ms)
            .field("job_timeout_s", &self.job_timeout_s)
            .field("pause_ttl_s", &self.pause_ttl_s)
            .finish()
    }
}

/// Limits of the query side (`[query]`).
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct QuerySection {
    /// DuckDB threads of the query engine.
    pub threads: u32,
    pub memory_limit: String,
    /// Seconds a query may run (1 to 3600).
    pub timeout_s: u64,
    /// Queries running at once; more are refused, not queued.
    pub max_concurrency: usize,
    /// Rows a result may hold before it is cut off or refused.
    pub max_rows: usize,
    pub max_sql_bytes: usize,
}

impl Default for QuerySection {
    fn default() -> Self {
        Self {
            threads: 4,
            memory_limit: "2GB".to_owned(),
            timeout_s: 30,
            max_concurrency: 8,
            max_rows: 100_000,
            max_sql_bytes: 1_048_576,
        }
    }
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LakeSection {
    /// DuckLake metadata catalog connection string.
    pub catalog: String,
    /// Where Parquet files live (local path or object store URL).
    pub data_path: String,
    #[serde(default = "default_memory_limit")]
    pub memory_limit: String,
    /// DuckLake `DATA_INLINING_ROW_LIMIT`. Left out, it becomes twice
    /// `maintenance.flush_rows`, so the maintenance thread decides when to
    /// flush instead of DuckLake spilling on its own.
    pub inlining_row_limit: Option<u64>,
    /// Most catalog connections one `serve` opens, at least
    /// [`min_catalog_connections`]. Without it each
    /// DuckDB instance opens as many as it needs.
    #[serde(default)]
    pub catalog_max_connections: Option<u32>,
    /// Credentials for an `s3://` data path. Without it DuckDB's own
    /// credential chain applies.
    pub s3: Option<S3Section>,
}

impl std::fmt::Debug for LakeSection {
    /// The catalog string may hold a database password.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LakeSection")
            .field("catalog", &"<redacted>")
            .field("data_path", &self.data_path)
            .field("memory_limit", &self.memory_limit)
            .field("inlining_row_limit", &self.inlining_row_limit)
            .field("catalog_max_connections", &self.catalog_max_connections)
            .field("s3", &self.s3)
            .finish()
    }
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct S3Section {
    pub key_id: String,
    pub secret: String,
    /// Session token of temporary credentials, such as R2 temporary credentials.
    #[serde(default)]
    pub session_token: Option<String>,
    /// `host:port` for S3 compatible stores; AWS when absent.
    pub endpoint: Option<String>,
    #[serde(default = "default_s3_region")]
    pub region: String,
    /// `vhost` or `path`.
    #[serde(default = "default_s3_url_style")]
    pub url_style: String,
    #[serde(default = "default_true")]
    pub use_ssl: bool,
}

impl std::fmt::Debug for S3Section {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("S3Section")
            .field("key_id", &"<redacted>")
            .field("secret", &"<redacted>")
            .field(
                "session_token",
                &self.session_token.as_ref().map(|_| "<redacted>"),
            )
            .field("endpoint", &self.endpoint)
            .field("region", &self.region)
            .field("url_style", &self.url_style)
            .field("use_ssl", &self.use_ssl)
            .finish()
    }
}

/// `[iceberg]`: where and how often the lake is published as Iceberg tables.
#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IcebergSection {
    /// `rest` (an Iceberg REST catalog) or `postgres` (the tables of the
    /// Iceberg JDBC catalog in a PostgreSQL database).
    #[serde(default = "default_iceberg_catalog")]
    pub catalog: String,
    /// REST catalog address; required with `rest`, refused with `postgres`.
    pub uri: Option<String>,
    /// Required with `rest`, refused with `postgres`.
    pub warehouse: Option<String>,
    /// Sent as a Bearer token only when present.
    pub token: Option<String>,
    /// How catalog requests authenticate: `bearer` (the default) or
    /// `sigv4` (signed with the keys of `[iceberg.s3]`). Read it with
    /// [`IcebergSection::auth`]; refused with `postgres`.
    pub auth: Option<String>,
    /// SigV4 service name, such as `glue` or `s3tables`.
    pub signing_name: Option<String>,
    /// SigV4 region.
    pub signing_region: Option<String>,
    /// `s3://.../`: set as the `location` of the namespaces Herdlake creates.
    pub location: Option<String>,
    /// Whether publishing expires old snapshots and deletes files; off
    /// leaves that to the catalog's own maintenance.
    #[serde(default = "default_true")]
    pub cleanup: bool,
    /// Prepended to the source name to make the namespace.
    #[serde(default)]
    pub namespace_prefix: String,
    /// Seconds between two publish rounds (60 to 86400).
    #[serde(default = "default_iceberg_interval_s")]
    pub interval_s: u64,
    /// Seconds an Iceberg snapshot is kept (at least `interval_s`).
    #[serde(default = "default_iceberg_retention_s")]
    pub snapshot_retention_s: u64,
    /// Credentials for the data files; the lake's own are used without it.
    pub s3: Option<S3Section>,
    /// PostgreSQL connection string of the `postgres` catalog. May hold a
    /// password: never shown.
    pub connection: Option<String>,
    /// The `catalog_name` of the `postgres` catalog's rows.
    pub catalog_name: Option<String>,
}

impl IcebergSection {
    /// `bearer` or `sigv4`.
    pub fn auth(&self) -> &str {
        self.auth.as_deref().unwrap_or("bearer")
    }

    /// Whether this is the PostgreSQL catalog.
    pub fn is_postgres(&self) -> bool {
        self.catalog == "postgres"
    }

    /// Catalog connections the publisher takes from the lake's cap:
    /// [`PUBLISH_CATALOG_CONNECTIONS`], and one more for the PostgreSQL
    /// catalog, which shares the lake catalog's role and its connection
    /// limit.
    pub fn catalog_connections(&self) -> u32 {
        PUBLISH_CATALOG_CONNECTIONS + u32::from(self.is_postgres())
    }

    /// The credentials the Iceberg data files are written with. Loading
    /// guarantees that one of the two exists.
    pub fn storage<'a>(&'a self, lake: &'a LakeSection) -> &'a S3Section {
        self.s3
            .as_ref()
            .or(lake.s3.as_ref())
            .expect("config load checks that iceberg has s3 credentials")
    }
}

impl std::fmt::Debug for IcebergSection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("IcebergSection")
            .field("catalog", &self.catalog)
            .field("uri", &self.uri)
            .field("warehouse", &self.warehouse)
            .field("token", &self.token.as_ref().map(|_| "<set>"))
            .field("auth", &self.auth())
            .field("signing_name", &self.signing_name)
            .field("signing_region", &self.signing_region)
            .field("location", &self.location)
            .field("cleanup", &self.cleanup)
            .field("namespace_prefix", &self.namespace_prefix)
            .field("interval_s", &self.interval_s)
            .field("snapshot_retention_s", &self.snapshot_retention_s)
            .field("s3", &self.s3)
            .field("connection", &self.connection.as_ref().map(|_| "<set>"))
            .field("catalog_name", &self.catalog_name)
            .finish()
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct IngestSection {
    pub commit_interval_ms: u64,
    /// How often sealed segments are folded into the change logs and the
    /// state tables. Every fold transaction holds up the commits that try
    /// to commit while it does, so folding seldom keeps commits fast;
    /// readers see unfolded changes all the same (see `current_sql`).
    pub fold_interval_ms: u64,
    /// How often the per-commit position log is folded into one offsets
    /// row per database.
    pub offsets_compact_interval_s: u64,
    pub buffer_max_bytes: u64,
    pub per_db_batch_max: u64,
    pub snapshot_page_rows: u64,
}

impl Default for IngestSection {
    fn default() -> Self {
        Self {
            commit_interval_ms: 1000,
            fold_interval_ms: 5000,
            offsets_compact_interval_s: 60,
            buffer_max_bytes: 268_435_456,
            per_db_batch_max: 5000,
            snapshot_page_rows: 500,
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct MaintenanceSection {
    pub flush_rows: u64,
    pub rewrite_delete_ratio: f64,
    pub max_files_per_bucket: u64,
    pub partition_rows: u64,
    pub buckets: u32,
    pub maintenance_interval_s: u64,
    /// Seconds a lake snapshot is kept before it expires and the files
    /// only it needed are deleted.
    pub snapshot_retention_s: u64,
    /// Days the change logs are kept (at least 1). Without it they are kept
    /// for ever.
    pub changes_retention_days: Option<u32>,
    /// Seconds between two cache trims of the ingest's DuckDB instances
    /// (commit, fold, maintenance, snapshots): 0 turns trimming off,
    /// otherwise 60 to 86400 (default 300).
    /// DuckLake caches the table statistics of every lake snapshot an
    /// instance reads, and DuckDB evicts them only once the instance
    /// reaches `lake.memory_limit`, so without trims each instance fills
    /// its whole limit with statistics of old snapshots. A trim drops the
    /// caches and costs the next commit a fresh read of the current
    /// statistics. The query engine is not trimmed (its configuration is
    /// locked): it fills up to `query.memory_limit` and holds there. The
    /// Iceberg publisher opens a new instance for every pass.
    pub cache_trim_interval_s: u64,
    /// A stop runs a maintenance round when the last complete one is at
    /// least this many seconds old (or there was none): a serve that only
    /// runs for short spells would never get one otherwise. 0 turns it off.
    pub stop_round_after_s: u64,
    /// Seconds that stop round may take, 1 to 600: what is left waits for
    /// the next round.
    pub stop_round_budget_s: u64,
}

impl Default for MaintenanceSection {
    fn default() -> Self {
        Self {
            flush_rows: 50_000,
            rewrite_delete_ratio: 0.1,
            max_files_per_bucket: 8,
            partition_rows: 1_000_000,
            buckets: 16,
            maintenance_interval_s: 10,
            snapshot_retention_s: 3600,
            changes_retention_days: None,
            cache_trim_interval_s: 300,
            stop_round_after_s: 3600,
            stop_round_budget_s: 30,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SourceKind {
    D1,
    Libsql,
    Sqlite,
    /// Durable Objects: push only.
    Do,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Mode {
    Poll,
    Push,
}

#[derive(Clone, PartialEq, Eq, Deserialize)]
pub struct LibsqlDatabase {
    pub name: String,
    pub url: String,
    /// Sent as a Bearer token only when present.
    pub token: Option<String>,
}

impl std::fmt::Debug for LibsqlDatabase {
    /// The token is a credential.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LibsqlDatabase")
            .field("name", &self.name)
            .field("url", &self.url)
            .field("token", &self.token.as_ref().map(|_| "<set>"))
            .finish()
    }
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SourceSection {
    pub name: String,
    pub kind: SourceKind,
    #[serde(default = "default_mode")]
    pub mode: Mode,
    #[serde(default)]
    pub auto_install: bool,
    #[serde(default = "default_api_share")]
    pub api_share: f64,
    #[serde(default = "default_min_interval_ms")]
    pub min_interval_ms: u64,
    #[serde(default = "default_max_interval_s")]
    pub max_interval_s: u64,
    /// `"name"` (the database name) or `{ map = "table" }`.
    #[serde(default)]
    pub tenant: Tenant,
    /// `"table.column" = "BIGINT"` type overrides.
    #[serde(default, deserialize_with = "column_types")]
    pub columns: BTreeMap<String, LakeType>,
    /// d1 only.
    pub account_id: Option<String>,
    /// d1 only.
    pub api_token: Option<String>,
    /// d1 and sqlite: glob over database names.
    #[serde(rename = "match")]
    pub match_glob: Option<String>,
    /// libsql only.
    #[serde(default)]
    pub databases: Vec<LibsqlDatabase>,
    /// sqlite only: directory holding one file per database.
    pub path: Option<String>,
    /// Seconds between two discoveries of the source's databases.
    #[serde(default = "default_discover_interval_s")]
    pub discover_interval_s: u64,
    /// Seconds between two full schema reads of a database, on top of the
    /// probe every poll carries. Only for sources whose probe is the
    /// approximate schema signature (D1); the exact `schema_version` of
    /// SQLite and libSQL needs no check.
    #[serde(default = "default_schema_check_interval_s")]
    pub schema_check_interval_s: u64,
    /// Databases of the source worked on at the same time.
    #[serde(default = "default_concurrency")]
    pub concurrency: usize,
}

impl std::fmt::Debug for SourceSection {
    /// The API token is a credential (the libSQL tokens are redacted by
    /// [`LibsqlDatabase`]).
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SourceSection")
            .field("name", &self.name)
            .field("kind", &self.kind)
            .field("mode", &self.mode)
            .field("auto_install", &self.auto_install)
            .field("api_share", &self.api_share)
            .field("min_interval_ms", &self.min_interval_ms)
            .field("max_interval_s", &self.max_interval_s)
            .field("tenant", &self.tenant)
            .field("columns", &self.columns)
            .field("account_id", &self.account_id)
            .field("api_token", &self.api_token.as_ref().map(|_| "<set>"))
            .field("match_glob", &self.match_glob)
            .field("databases", &self.databases)
            .field("path", &self.path)
            .field("discover_interval_s", &self.discover_interval_s)
            .field("schema_check_interval_s", &self.schema_check_interval_s)
            .field("concurrency", &self.concurrency)
            .finish()
    }
}

impl SourceSection {
    /// True when a push source carries the credentials to read its
    /// databases directly, so it can poll while no SDK is online.
    pub fn push_fallback(&self) -> bool {
        if self.mode != Mode::Push {
            return false;
        }
        match self.kind {
            SourceKind::D1 => self.account_id.is_some() && self.api_token.is_some(),
            SourceKind::Libsql => !self.databases.is_empty(),
            SourceKind::Sqlite => self.path.is_some(),
            SourceKind::Do => false,
        }
    }
}

/// Where a database's tenant comes from.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum Tenant {
    /// The database name.
    #[default]
    Name,
    /// A PostgreSQL table `(db TEXT, tenant TEXT)` in the catalog database,
    /// optionally schema-qualified. A database without a row there uses its
    /// name, with a warning in the registry.
    Map(String),
}

impl<'de> Deserialize<'de> for Tenant {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum Raw {
            Word(String),
            Map { map: String },
        }
        let bad = || serde::de::Error::custom("tenant must be \"name\" or { map = \"table\" }");
        match Raw::deserialize(d).map_err(|_| bad())? {
            Raw::Word(w) if w == "name" => Ok(Tenant::Name),
            Raw::Map { map } if !map.trim().is_empty() => Ok(Tenant::Map(map)),
            _ => Err(bad()),
        }
    }
}

/// Shortest and longest `iceberg.interval_s`.
pub const MIN_ICEBERG_INTERVAL_S: u64 = 60;
pub const MAX_ICEBERG_INTERVAL_S: u64 = 86_400;

fn default_iceberg_catalog() -> String {
    "rest".to_owned()
}

fn default_iceberg_interval_s() -> u64 {
    300
}
fn default_iceberg_retention_s() -> u64 {
    86_400
}
fn default_workspace() -> String {
    "default".to_owned()
}
fn default_memory_limit() -> String {
    "1GB".to_owned()
}
fn default_s3_region() -> String {
    "us-east-1".to_owned()
}
fn default_s3_url_style() -> String {
    "vhost".to_owned()
}
fn default_true() -> bool {
    true
}
fn default_mode() -> Mode {
    Mode::Poll
}
fn default_api_share() -> f64 {
    0.8
}
fn default_min_interval_ms() -> u64 {
    1000
}
fn default_max_interval_s() -> u64 {
    300
}
fn default_discover_interval_s() -> u64 {
    60
}
fn default_schema_check_interval_s() -> u64 {
    3600
}
fn default_concurrency() -> usize {
    32
}

fn column_types<'de, D: Deserializer<'de>>(d: D) -> Result<BTreeMap<String, LakeType>, D::Error> {
    let raw = BTreeMap::<String, String>::deserialize(d)?;
    raw.into_iter()
        .map(|(k, v)| {
            if !k.contains('.') {
                return Err(serde::de::Error::custom(format!(
                    "column override {k:?} must be written \"table.column\""
                )));
            }
            LakeType::parse(&v).map(|t| (k.clone(), t)).ok_or_else(|| {
                serde::de::Error::custom(format!(
                    "column override {k:?}: unknown type (use BIGINT, DOUBLE, VARCHAR or BLOB)"
                ))
            })
        })
        .collect()
}

/// Where the configuration is read from: a TOML file, or (`env:NAME` on
/// the command line) the TOML text of the environment variable `NAME`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConfigSource {
    File(PathBuf),
    Env(String),
}

impl std::str::FromStr for ConfigSource {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.strip_prefix("env:") {
            Some("") => {
                Err("env: needs the name of a variable, e.g. env:HERDLAKE_CONFIG".to_owned())
            }
            Some(name) => Ok(Self::Env(name.to_owned())),
            None => Ok(Self::File(PathBuf::from(s))),
        }
    }
}

impl std::fmt::Display for ConfigSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::File(p) => write!(f, "{}", p.display()),
            Self::Env(name) => write!(f, "env:{name}"),
        }
    }
}

impl From<&Path> for ConfigSource {
    fn from(p: &Path) -> Self {
        Self::File(p.to_owned())
    }
}

impl From<&PathBuf> for ConfigSource {
    fn from(p: &PathBuf) -> Self {
        Self::File(p.clone())
    }
}

impl From<PathBuf> for ConfigSource {
    fn from(p: PathBuf) -> Self {
        Self::File(p)
    }
}

impl From<&ConfigSource> for ConfigSource {
    fn from(s: &ConfigSource) -> Self {
        s.clone()
    }
}

/// Reads and checks the configuration. `${VAR}` references are replaced
/// with the environment the same way for both kinds of source.
pub fn load(source: impl Into<ConfigSource>) -> Result<Config, ConfigError> {
    let text = match source.into() {
        ConfigSource::File(path) => {
            std::fs::read_to_string(&path).map_err(|e| ConfigError::Read {
                path: path.display().to_string(),
                message: e.kind().to_string(),
            })?
        }
        ConfigSource::Env(name) => {
            std::env::var(&name).map_err(|_| ConfigError::MissingEnv(name.clone()))?
        }
    };
    parse(&text, |name| std::env::var(name).ok())
}

pub(crate) fn parse(
    text: &str,
    env: impl Fn(&str) -> Option<String>,
) -> Result<Config, ConfigError> {
    let table: toml::Table = text
        .parse()
        .map_err(|e: toml::de::Error| ConfigError::Parse(e.message().to_owned()))?;
    let mut value = toml::Value::Table(table);
    let used = std::cell::RefCell::new(Vec::<String>::new());
    let recording = |name: &str| {
        let v = env(name);
        if let Some(v) = &v {
            used.borrow_mut().push(v.clone());
        }
        v
    };
    substitute(&mut value, &recording)?;
    let mut config: Config = value.try_into().map_err(|e: toml::de::Error| {
        // serde quotes the offending value (Debug-escaped), which may be a
        // substituted secret, so fail closed whenever substitution happened.
        if used.borrow().is_empty() {
            ConfigError::Parse(e.message().to_owned())
        } else {
            ConfigError::Parse(
                "a field is invalid; check the fields that use ${...} references (wrong type or value not allowed)"
                    .to_owned(),
            )
        }
    })?;
    validate(&config)?;
    for s in &mut config.sources {
        // A pushing sqlite source with a path and no pattern takes every file.
        if s.mode == Mode::Push && s.kind == SourceKind::Sqlite && s.match_glob.is_none() {
            s.match_glob = Some("*".to_owned());
        }
    }
    if config.lake.inlining_row_limit.is_none() {
        config.lake.inlining_row_limit = Some(config.maintenance.flush_rows.saturating_mul(2));
    }
    Ok(config)
}

fn substitute(
    v: &mut toml::Value,
    env: &impl Fn(&str) -> Option<String>,
) -> Result<(), ConfigError> {
    match v {
        toml::Value::String(s) => *s = expand(s, env)?,
        toml::Value::Array(a) => a.iter_mut().try_for_each(|x| substitute(x, env))?,
        toml::Value::Table(t) => t.iter_mut().try_for_each(|(_, x)| substitute(x, env))?,
        _ => {}
    }
    Ok(())
}

fn expand(s: &str, env: &impl Fn(&str) -> Option<String>) -> Result<String, ConfigError> {
    let mut out = String::with_capacity(s.len());
    let mut rest = s;
    while let Some(at) = rest.find("${") {
        out.push_str(&rest[..at]);
        let after = &rest[at + 2..];
        let end = after.find('}').ok_or(ConfigError::BadReference)?;
        let name = &after[..end];
        out.push_str(&env(name).ok_or_else(|| ConfigError::MissingEnv(name.to_owned()))?);
        rest = &after[end + 1..];
    }
    out.push_str(rest);
    Ok(out)
}

/// Largest `server.hold_ms`: a request that delivered a result waits at
/// most 10 s from its start for the commit, so at least 5 s remain for it.
pub const MAX_HOLD_MS: u64 = 5_000;
/// Largest `server.job_timeout_s`: an uninstall waits up to this plus 10 s
/// on the server, and the SDK gives up on it after 45 s.
pub const MAX_JOB_TIMEOUT_S: u64 = 35;
/// Smallest `maintenance.cache_trim_interval_s` other than 0: every trim
/// costs the next commit a fresh read of the lake statistics.
pub const MIN_CACHE_TRIM_INTERVAL_S: u64 = 60;
/// Largest `maintenance.stop_round_budget_s`.
pub const MAX_STOP_ROUND_BUDGET_S: u64 = 600;

/// Largest `maintenance.cache_trim_interval_s`.
pub const MAX_CACHE_TRIM_INTERVAL_S: u64 = 86_400;
/// Largest `query.timeout_s`.
pub const MAX_QUERY_TIMEOUT_S: u64 = 3600;

/// Catalog connections of the Iceberg publisher under a cap: its DuckDB
/// instance (one thread and its transaction) and its rewrite lock.
pub const PUBLISH_CATALOG_CONNECTIONS: u32 = 3;

/// The fewest catalog connections `lake.catalog_max_connections` allows:
/// six for the writer lock, the ingest's DuckDB instances and the registry
/// reads of the status page, for the query engine one per query thread,
/// one for the query's transaction and one for the view refresh, and
/// [`IcebergSection::catalog_connections`] with `iceberg`.
pub fn min_catalog_connections(query_threads: u32, iceberg: Option<&IcebergSection>) -> u32 {
    6 + query_threads + 2 + iceberg.map_or(0, IcebergSection::catalog_connections)
}

fn validate(config: &Config) -> Result<(), ConfigError> {
    let iceberg = config.iceberg.as_ref();
    let least = min_catalog_connections(config.query.threads, iceberg);
    if let Some(n) = config.lake.catalog_max_connections
        && n < least
    {
        let publisher = match iceberg {
            Some(ice) => format!(", {} for the Iceberg publisher", ice.catalog_connections()),
            None => String::new(),
        };
        return Err(ConfigError::Parse(format!(
            "lake.catalog_max_connections must be at least {least}: 6 for the parts of serve, \
             query.threads + 2 for one query{publisher}"
        )));
    }
    if config.workspace_id != default_workspace() {
        return Err(ConfigError::Parse(
            "workspace_id must be \"default\" (the only workspace of the open-source build); \
             leave it out"
                .to_owned(),
        ));
    }
    if config.server.hold_ms > MAX_HOLD_MS {
        return Err(ConfigError::Parse(format!(
            "server.hold_ms must be at most {MAX_HOLD_MS}: a request waits at most 10 s for the commit of what it read"
        )));
    }
    if config.server.job_timeout_s > MAX_JOB_TIMEOUT_S {
        return Err(ConfigError::Parse(format!(
            "server.job_timeout_s must be at most {MAX_JOB_TIMEOUT_S}: the SDK gives up on an uninstall after 45 s"
        )));
    }
    for (name, value) in [
        ("hold_ms", config.server.hold_ms),
        ("job_timeout_s", config.server.job_timeout_s),
        ("pause_ttl_s", config.server.pause_ttl_s),
    ] {
        if value == 0 {
            return Err(ConfigError::Parse(format!(
                "server.{name} must be at least 1"
            )));
        }
    }
    let trim = config.maintenance.cache_trim_interval_s;
    if trim != 0 && !(MIN_CACHE_TRIM_INTERVAL_S..=MAX_CACHE_TRIM_INTERVAL_S).contains(&trim) {
        return Err(ConfigError::Parse(format!(
            "maintenance.cache_trim_interval_s must be 0 (off) or between {MIN_CACHE_TRIM_INTERVAL_S} and {MAX_CACHE_TRIM_INTERVAL_S}"
        )));
    }
    if !(1..=MAX_STOP_ROUND_BUDGET_S).contains(&config.maintenance.stop_round_budget_s) {
        return Err(ConfigError::Parse(format!(
            "maintenance.stop_round_budget_s must be between 1 and {MAX_STOP_ROUND_BUDGET_S}"
        )));
    }
    let q = &config.query;
    if !(1..=MAX_QUERY_TIMEOUT_S).contains(&q.timeout_s) {
        return Err(ConfigError::Parse(format!(
            "query.timeout_s must be between 1 and {MAX_QUERY_TIMEOUT_S}"
        )));
    }
    for (name, value) in [
        ("threads", q.threads as usize),
        ("max_concurrency", q.max_concurrency),
        ("max_rows", q.max_rows),
        ("max_sql_bytes", q.max_sql_bytes),
    ] {
        if value == 0 {
            return Err(ConfigError::Parse(format!(
                "query.{name} must be at least 1"
            )));
        }
    }
    if let Some(t) = config.server.query_token.as_deref() {
        if t.len() < 16 {
            return Err(ConfigError::Parse(
                "server.query_token must be at least 16 bytes".to_owned(),
            ));
        }
        if config.server.push_token.as_deref() == Some(t) {
            return Err(ConfigError::Parse(
                "server.query_token must differ from server.push_token".to_owned(),
            ));
        }
    }
    if let Some(t) = config.server.admin_token.as_deref() {
        if t.len() < 16 {
            return Err(ConfigError::Parse(
                "server.admin_token must be at least 16 bytes".to_owned(),
            ));
        }
        if config.server.push_token.as_deref() == Some(t)
            || config.server.query_token.as_deref() == Some(t)
        {
            return Err(ConfigError::Parse(
                "server.admin_token must differ from server.push_token and server.query_token"
                    .to_owned(),
            ));
        }
    }
    if config.maintenance.changes_retention_days == Some(0) {
        return Err(ConfigError::Parse(
            "maintenance.changes_retention_days must be at least 1".to_owned(),
        ));
    }
    if let Some(ice) = &config.iceberg {
        if !(MIN_ICEBERG_INTERVAL_S..=MAX_ICEBERG_INTERVAL_S).contains(&ice.interval_s) {
            return Err(ConfigError::Parse(format!(
                "iceberg.interval_s must be between {MIN_ICEBERG_INTERVAL_S} and {MAX_ICEBERG_INTERVAL_S}"
            )));
        }
        if ice.snapshot_retention_s < ice.interval_s {
            return Err(ConfigError::Parse(
                "iceberg.snapshot_retention_s must be at least iceberg.interval_s".to_owned(),
            ));
        }
        let fail = |message: &str| Err(ConfigError::Parse(message.to_owned()));
        let given = |v: &Option<String>| v.as_deref().is_some_and(|v| !v.is_empty());
        match ice.catalog.as_str() {
            "rest" => {
                if !given(&ice.uri) {
                    return fail("iceberg.uri is required with catalog = \"rest\"");
                }
                if !given(&ice.warehouse) {
                    return fail("iceberg.warehouse is required with catalog = \"rest\"");
                }
                if ice.connection.is_some() {
                    return fail("iceberg.connection is only for catalog = \"postgres\"");
                }
                if ice.catalog_name.is_some() {
                    return fail("iceberg.catalog_name is only for catalog = \"postgres\"");
                }
            }
            "postgres" => {
                if !given(&ice.connection) {
                    return fail("iceberg.connection is required with catalog = \"postgres\"");
                }
                if !given(&ice.catalog_name) {
                    return fail("iceberg.catalog_name is required with catalog = \"postgres\"");
                }
                if ice.location.is_none() {
                    return fail("iceberg.location is required with catalog = \"postgres\"");
                }
                for (field, set) in [
                    ("uri", ice.uri.is_some()),
                    ("warehouse", ice.warehouse.is_some()),
                    ("token", ice.token.is_some()),
                    ("auth", ice.auth.is_some()),
                    ("signing_name", ice.signing_name.is_some()),
                    ("signing_region", ice.signing_region.is_some()),
                ] {
                    if set {
                        return Err(ConfigError::Parse(format!(
                            "iceberg.{field} must not be set with catalog = \"postgres\""
                        )));
                    }
                }
            }
            _ => return fail("iceberg.catalog must be \"rest\" or \"postgres\""),
        }
        match ice.auth() {
            "bearer" => {}
            "sigv4" => {
                if ice.signing_name.as_deref().is_none_or(str::is_empty) {
                    return fail("iceberg.signing_name is required with auth = \"sigv4\"");
                }
                if ice.signing_region.as_deref().is_none_or(str::is_empty) {
                    return fail("iceberg.signing_region is required with auth = \"sigv4\"");
                }
                if ice.token.is_some() {
                    return fail("iceberg.token must not be set with auth = \"sigv4\"");
                }
                if ice.s3.is_none() {
                    return fail("auth = \"sigv4\" signs with [iceberg.s3], which is missing");
                }
            }
            _ => return fail("iceberg.auth must be \"bearer\" or \"sigv4\""),
        }
        if let Some(location) = &ice.location
            && !(location.starts_with("s3://") && location.ends_with('/'))
        {
            return fail("iceberg.location must start with s3:// and end with /");
        }
        if ice.s3.is_none() && config.lake.s3.is_none() {
            return Err(ConfigError::Parse(
                "iceberg needs s3 credentials: add [iceberg.s3] or [lake.s3]".to_owned(),
            ));
        }
    }
    if config.maintenance.buckets == 0 {
        return Err(ConfigError::Parse(
            "maintenance.buckets must be at least 1".to_owned(),
        ));
    }
    let mut any_push = false;
    let mut seen = std::collections::BTreeSet::new();
    for s in &config.sources {
        let fail = |message: &str| ConfigError::Source {
            source_name: s.name.clone(),
            message: message.to_owned(),
        };
        let lower = s.name.to_ascii_lowercase();
        // The lake uses `_*` and `herdlake`; the query engine names a
        // schema after each source next to its own catalogs and schemas.
        if lower.is_empty()
            || lower.starts_with('_')
            || [
                "herdlake",
                "lake",
                "system",
                "temp",
                "main",
                "memory",
                "information_schema",
                "pg_catalog",
            ]
            .contains(&lower.as_str())
        {
            return Err(fail(
                "the name is empty or reserved (names starting with _, herdlake, lake, system, temp, main, memory, information_schema, pg_catalog)",
            ));
        }
        // Queries name a table `<source>.<table>`; the push API and the
        // registry put the name in paths and `source:db` keys.
        if s.name.contains(['.', ':', '/']) {
            return Err(fail("the name must not contain '.', ':' or '/'"));
        }
        if !seen.insert(lower) {
            return Err(fail("duplicate source name"));
        }
        if s.concurrency == 0 {
            return Err(fail("concurrency must be at least 1"));
        }
        if !(s.api_share > 0.0 && s.api_share <= 1.0) {
            return Err(fail("api_share must be in (0, 1]"));
        }
        match s.mode {
            Mode::Poll => match s.kind {
                SourceKind::D1 => {
                    if s.account_id.is_none() || s.api_token.is_none() || s.match_glob.is_none() {
                        return Err(fail("kind d1 needs account_id, api_token and match"));
                    }
                }
                SourceKind::Libsql => {
                    if s.databases.is_empty() {
                        return Err(fail("kind libsql needs a non-empty databases list"));
                    }
                }
                SourceKind::Sqlite => {
                    if s.path.is_none() || s.match_glob.is_none() {
                        return Err(fail("kind sqlite needs path and match"));
                    }
                }
                SourceKind::Do => return Err(fail("kind do only supports mode \"push\"")),
            },
            Mode::Push => {
                if s.kind == SourceKind::D1 && s.account_id.is_some() != s.api_token.is_some() {
                    return Err(fail("account_id and api_token go together"));
                }
                any_push = true;
            }
        }
    }
    if any_push {
        match config.server.push_token.as_deref() {
            None => {
                return Err(ConfigError::Parse(
                    "server.push_token is required when a source uses mode \"push\"".to_owned(),
                ));
            }
            Some(t) if t.len() < 16 => {
                return Err(ConfigError::Parse(
                    "server.push_token must be at least 16 bytes".to_owned(),
                ));
            }
            Some(_) => {}
        }
    }
    Ok(())
}
