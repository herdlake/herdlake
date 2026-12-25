//! The status report of `serve` (`/v1/status`, `/status`) and its metrics
//! (`/metrics`). Everything comes from memory (the ingest's statistics,
//! the query counters, the publish thread) and from the registry; nothing
//! scans the lake. The report never holds a token, the catalog connection
//! string or storage keys: only names, counts, times and error texts.
//!
//! The problem lists hold at most [`MAX_LISTED`] entries each, with the
//! total next to them, so the report stays small with any number of
//! databases.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use chrono::{DateTime, SecondsFormat, Utc};
use herdlake_core::config::{Config, Mode, SourceKind};
use herdlake_ingest::{IngestProbe, SourceStats};
use herdlake_lake::{DbRow, Registry, Status};
use herdlake_server::{DbsQuery, StatusService};
use serde::Serialize;

use crate::publish::{PublishStats, PublishStatsReader};

/// Most entries of each problem list.
pub const MAX_LISTED: usize = 100;

/// The commits the percentiles cover.
const COMMIT_WINDOW: Duration = Duration::from_secs(300);

/// Most characters of an error text in the report.
const MAX_ERROR_CHARS: usize = 500;

/// The outcomes of the queries, as counted and as the metric labels.
pub const OUTCOMES: [&str; 6] = ["ok", "rejected", "failed", "timeout", "busy", "cancelled"];

/// Counters of the queries that ran (HTTP and Postgres protocol).
#[derive(Debug, Default)]
pub struct QueryCounters {
    /// Per [`OUTCOMES`] entry.
    outcomes: [AtomicU64; 6],
    nanos: AtomicU64,
}

impl QueryCounters {
    /// Counts a query that ended with `outcome` (an index into
    /// [`OUTCOMES`]) after `took`.
    pub fn record(&self, outcome: usize, took: Duration) {
        self.outcomes[outcome.min(OUTCOMES.len() - 1)].fetch_add(1, Ordering::Relaxed);
        let nanos = u64::try_from(took.as_nanos()).unwrap_or(u64::MAX);
        self.nanos.fetch_add(nanos, Ordering::Relaxed);
    }

    fn get(&self, outcome: usize) -> u64 {
        self.outcomes[outcome].load(Ordering::Relaxed)
    }
}

/// What the status needs from the query servers.
pub trait QueryLoad: Send + Sync {
    fn running(&self) -> u64;
    fn counters(&self) -> &QueryCounters;
    /// The query engine's DuckDB memory by tag, in bytes, when readable.
    fn duckdb_memory(&self) -> Option<Vec<(String, i64)>> {
        None
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct StatusReport {
    pub generated_at: String,
    /// `sync`, or `query-only` (`serve --query-only`: nothing is read,
    /// committed or published).
    pub mode: &'static str,
    /// The sources are not synced yet: `serve` answers queries, from what
    /// the lake had, before its ingest has started.
    pub starting: bool,
    pub sources: Vec<SourceReport>,
    pub buffer: BufferReport,
    pub commits: CommitReport,
    pub queries: QueryReport,
    pub publish: PublishReport,
    pub memory: MemoryReport,
    pub problems: Problems,
}

/// DuckDB memory of the instances `serve` keeps open: the ingest's
/// (`commit`, `fold`, `maintenance`, `snapshots`, sampled every 10 s), the
/// query engine's (`query`, read with the report, left out while its
/// connection is busy) and, while an Iceberg pass runs, the publisher's
/// (`publish`, sampled when it opens and after each table; the instance is
/// closed between passes).
/// Each instance has its own `memory_limit`.
#[derive(Debug, Clone, Serialize)]
pub struct MemoryReport {
    /// The sum over `instances`.
    pub total_bytes: u64,
    /// The sum of the limits of every instance `serve` opens, the Iceberg
    /// publisher's (one pass at a time) included; `None` when a limit is
    /// not a size (such as a percentage).
    pub limits_total_bytes: Option<u64>,
    pub instances: BTreeMap<String, InstanceMemory>,
}

#[derive(Debug, Clone, Serialize)]
pub struct InstanceMemory {
    pub total_bytes: u64,
    pub limit_bytes: Option<u64>,
    /// How old the sample is, in seconds (0 for one read with the report).
    pub age_s: f64,
    /// Cache trims since the start (`maintenance.cache_trim_interval_s`);
    /// `None` for instances that are never trimmed (`query`, `publish`).
    pub cache_trims: Option<u64>,
    /// By `duckdb_memory()` tag, without empty tags.
    pub tags: BTreeMap<String, u64>,
}

#[derive(Debug, Clone, Serialize)]
pub struct SourceReport {
    pub name: String,
    pub kind: &'static str,
    pub mode: &'static str,
    /// Databases by status, every status listed.
    pub dbs: BTreeMap<&'static str, u64>,
    /// Null until the source has listed its databases, in this process and
    /// since its scheduling loop last restarted.
    pub dbs_total: Option<u64>,
    /// The poll period the source can keep (see the pacer); `None` when
    /// it cannot poll at all.
    pub poll_period_s: Option<f64>,
    /// Polling waits for the buffer to drain.
    pub paused: bool,
    pub push: bool,
    /// A push source that reads its databases itself while no SDK is
    /// connected.
    pub fallback: bool,
    /// Push databases waiting for their SDK.
    pub dormant: u64,
    pub last_contact_at: Option<String>,
    pub last_change_at: Option<String>,
    pub polls: u64,
    pub changes: u64,
    /// Approximate bytes of the changes read since the start.
    pub change_bytes: u64,
    pub errors: u64,
    /// Times the scheduling loop panicked and was started again.
    pub restarts: u64,
    /// D1: API calls made since the start, and the most the share of the
    /// account's limit allows per 5 minutes.
    pub api_calls: Option<u64>,
    pub api_calls_per_5min: Option<u64>,
    pub discover_error: Option<String>,
    pub registry_error: Option<String>,
    /// What the operator should look at.
    pub hints: Vec<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct BufferReport {
    pub bytes: u64,
    pub max_bytes: u64,
    /// How long the oldest change not in the lake yet has waited.
    pub oldest_s: Option<f64>,
}

#[derive(Debug, Clone, Serialize)]
pub struct CommitReport {
    pub window_s: u64,
    /// Commits that wrote changes within the window.
    pub count: u64,
    /// 0 without commits in the window.
    pub p50_ms: f64,
    pub p95_ms: f64,
    pub p99_ms: f64,
    pub max_ms: f64,
}

#[derive(Debug, Clone, Serialize)]
pub struct QueryReport {
    pub enabled: bool,
    pub running: u64,
    pub ok: u64,
    pub rejected: u64,
    pub failed: u64,
    pub timeout: u64,
    pub busy: u64,
    pub cancelled: u64,
    pub seconds_sum: f64,
}

#[derive(Debug, Clone, Serialize)]
pub struct PublishReport {
    pub enabled: bool,
    pub last_pass_started: Option<String>,
    pub last_pass_finished: Option<String>,
    /// Failed tables of the last pass; 1 when it failed as a whole.
    pub last_pass_failed: u64,
    /// The first failure of the last pass, without credentials.
    pub last_pass_error: Option<String>,
    pub errors_total: u64,
    pub tables: Vec<TablePublishReport>,
}

#[derive(Debug, Clone, Serialize)]
pub struct TablePublishReport {
    pub source: String,
    pub table: String,
    pub last_success: Option<String>,
    pub last_error: Option<String>,
}

/// A list capped at [`MAX_LISTED`] entries, with the full count.
#[derive(Debug, Clone, Serialize)]
pub struct Listed<T> {
    pub total: u64,
    pub items: Vec<T>,
    /// Why the list could not be read (registry or lake unreachable).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

impl<T> Default for Listed<T> {
    fn default() -> Self {
        Self {
            total: 0,
            items: Vec::new(),
            error: None,
        }
    }
}

impl<T> Listed<T> {
    fn push(&mut self, item: T) {
        self.total += 1;
        if self.items.len() < MAX_LISTED {
            self.items.push(item);
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct Problems {
    pub not_installed: Listed<DbProblem>,
    pub errors: Listed<DbProblem>,
    pub deleted: Listed<DbProblem>,
    pub schema_pending: Listed<SchemaPendingItem>,
    pub mismatches: Listed<MismatchItem>,
}

#[derive(Debug, Clone, Serialize)]
pub struct DbProblem {
    pub source: String,
    pub db: String,
    pub tenant: String,
    pub status: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub warning: Option<String>,
    pub last_poll_at: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub deleted_at: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct SchemaPendingItem {
    pub source: String,
    pub db: String,
    pub table: String,
    pub kind: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct MismatchItem {
    pub source: String,
    pub table: String,
    pub rows: u64,
}

/// The status of a running `serve`.
pub struct LiveStatus {
    probe: IngestProbe,
    config: Config,
    queries: Option<Arc<dyn QueryLoad>>,
    /// Set once the ingest runs and the publisher with it.
    publish: Arc<OnceLock<PublishStatsReader>>,
    registry: StatusRegistry,
    query_only: bool,
}

impl LiveStatus {
    pub fn new(
        probe: IngestProbe,
        config: &Config,
        queries: Option<Arc<dyn QueryLoad>>,
        publish: Arc<OnceLock<PublishStatsReader>>,
        query_only: bool,
    ) -> Self {
        Self {
            probe,
            config: config.clone(),
            queries,
            publish,
            registry: StatusRegistry::new(config),
            query_only,
        }
    }

    pub fn build(&self) -> StatusReport {
        let stats: BTreeMap<String, SourceStats> = self.probe.stats().into_iter().collect();
        let budgets: BTreeMap<String, _> = self.probe.api_budgets().into_iter().collect();
        let sources = self
            .config
            .sources
            .iter()
            .map(|s| {
                let st = stats.get(&s.name).cloned().unwrap_or_default();
                let budget = budgets.get(&s.name);
                source_report(s, &st, budget.map(|b| (b.used(), b.max_calls())))
            })
            .collect();

        let (bytes, max_bytes) = self.probe.buffer_load();
        let buffer = BufferReport {
            bytes: bytes as u64,
            max_bytes: max_bytes as u64,
            oldest_s: self.probe.buffer_oldest_age().map(|d| d.as_secs_f64()),
        };
        let commits = commit_report(&self.commit_ms());
        let queries = self.query_report();
        let publish = publish_report(self.publish.get().map(PublishStatsReader::stats));
        let memory = self.memory_report();

        let mut problems = Problems {
            not_installed: Listed::default(),
            errors: Listed::default(),
            deleted: Listed::default(),
            schema_pending: Listed::default(),
            mismatches: Listed::default(),
        };
        match self.registry.rows() {
            Ok(rows) => classify(rows, &mut problems),
            Err(e) => {
                problems.not_installed.error = Some(e.clone());
                problems.errors.error = Some(e.clone());
                problems.deleted.error = Some(e);
            }
        }
        let pending = self.probe.schema_pending();
        problems.schema_pending.total = pending.total;
        problems.schema_pending.error = pending.error;
        problems.schema_pending.items = pending
            .rows
            .into_iter()
            .take(MAX_LISTED)
            .map(|r| SchemaPendingItem {
                source: r.source,
                db: r.db,
                table: r.table,
                kind: r.kind,
            })
            .collect();
        for ((source, table), rows) in self.probe.mismatch_counts() {
            if rows > 0 {
                problems.mismatches.push(MismatchItem {
                    source,
                    table,
                    rows,
                });
            }
        }

        StatusReport {
            generated_at: rfc3339(Utc::now()),
            mode: if self.query_only {
                "query-only"
            } else {
                "sync"
            },
            starting: !self.probe.started(),
            sources,
            buffer,
            commits,
            queries,
            publish,
            memory,
            problems,
        }
    }

    /// See [`MemoryReport`].
    fn memory_report(&self) -> MemoryReport {
        let lake = herdlake_lake::parse_memory_limit(&self.config.lake.memory_limit);
        let query = herdlake_lake::parse_memory_limit(&self.config.query.memory_limit);
        let publish_limit = herdlake_lake::parse_memory_limit(&herdlake_lake::role_memory_limit(
            &self.config.lake,
            herdlake_lake::Role::Publish,
        ));
        let mut instances = BTreeMap::new();
        let mut add = |name: &str,
                       tags: Vec<(String, i64)>,
                       limit: Option<u64>,
                       age: Duration,
                       cache_trims: Option<u64>| {
            let tags: BTreeMap<String, u64> = tags
                .into_iter()
                .map(|(t, b)| (t, u64::try_from(b).unwrap_or(0)))
                .collect();
            instances.insert(
                name.to_owned(),
                InstanceMemory {
                    total_bytes: tags.values().sum(),
                    limit_bytes: limit,
                    age_s: age.as_secs_f64(),
                    cache_trims,
                    tags,
                },
            );
        };
        let ages = self.probe.lake_memory_ages();
        let trims = self.probe.cache_trims();
        for (role, tags) in self.probe.lake_memory() {
            let age = ages.get(role).copied().unwrap_or_default();
            add(
                role,
                tags,
                lake,
                age,
                Some(trims.get(role).copied().unwrap_or(0)),
            );
        }
        if let Some(tags) = self.queries.as_ref().and_then(|q| q.duckdb_memory()) {
            add("query", tags, query, Duration::ZERO, None);
        }
        if let Some(m) = self.publish.get().and_then(|p| p.stats().memory) {
            let age = m.at.elapsed().unwrap_or_default();
            add("publish", m.tags, publish_limit, age, None);
        }
        let mut limits = vec![lake.map(|l| 4 * l)];
        if self.queries.is_some() {
            limits.push(query);
        }
        if self.config.iceberg.is_some() {
            limits.push(publish_limit);
        }
        MemoryReport {
            total_bytes: instances.values().map(|i| i.total_bytes).sum(),
            limits_total_bytes: limits.into_iter().sum(),
            instances,
        }
    }

    /// The durations of the commits in [`COMMIT_WINDOW`], in ms.
    fn commit_ms(&self) -> Vec<f64> {
        self.probe
            .commit_times()
            .into_iter()
            .filter(|c| c.at.elapsed() <= COMMIT_WINDOW)
            .map(|c| c.ms)
            .collect()
    }

    fn query_report(&self) -> QueryReport {
        let Some(q) = &self.queries else {
            return QueryReport {
                enabled: false,
                running: 0,
                ok: 0,
                rejected: 0,
                failed: 0,
                timeout: 0,
                busy: 0,
                cancelled: 0,
                seconds_sum: 0.0,
            };
        };
        let c = q.counters();
        QueryReport {
            enabled: true,
            running: q.running(),
            ok: c.get(0),
            rejected: c.get(1),
            failed: c.get(2),
            timeout: c.get(3),
            busy: c.get(4),
            cancelled: c.get(5),
            seconds_sum: c.nanos.load(Ordering::Relaxed) as f64 / 1e9,
        }
    }

    /// The metrics in the Prometheus text format, with the fixed names.
    pub fn render_metrics(&self) -> String {
        let mut out = String::with_capacity(4096);
        let stats = self.probe.stats();

        family(
            &mut out,
            "herdlake_dbs",
            "gauge",
            "Databases by source and status.",
        );
        for (source, st) in &stats {
            let counts = status_counts(st);
            for status in Status::ALL {
                let n = counts.get(status.as_str()).copied().unwrap_or(0);
                sample(
                    &mut out,
                    "herdlake_dbs",
                    &[("source", source), ("status", status.as_str())],
                    n as f64,
                );
            }
        }

        let (bytes, max) = self.probe.buffer_load();
        family(
            &mut out,
            "herdlake_buffer_bytes",
            "gauge",
            "Bytes of changes in the buffer.",
        );
        sample(&mut out, "herdlake_buffer_bytes", &[], bytes as f64);
        family(
            &mut out,
            "herdlake_buffer_max_bytes",
            "gauge",
            "The buffer's limit in bytes.",
        );
        sample(&mut out, "herdlake_buffer_max_bytes", &[], max as f64);
        family(
            &mut out,
            "herdlake_buffer_oldest_seconds",
            "gauge",
            "How long the oldest change not in the lake yet has waited; 0 when there is none.",
        );
        let oldest = self.probe.buffer_oldest_age().unwrap_or_default();
        sample(
            &mut out,
            "herdlake_buffer_oldest_seconds",
            &[],
            oldest.as_secs_f64(),
        );

        let ms = self.commit_ms();
        let commits = commit_report(&ms);
        family(
            &mut out,
            "herdlake_commit_seconds",
            "summary",
            "Duration of the commits of the last 5 minutes that wrote changes.",
        );
        sample(
            &mut out,
            "herdlake_commit_seconds",
            &[("quantile", "0.5")],
            commits.p50_ms / 1000.0,
        );
        sample(
            &mut out,
            "herdlake_commit_seconds",
            &[("quantile", "0.95")],
            commits.p95_ms / 1000.0,
        );
        sample(
            &mut out,
            "herdlake_commit_seconds_sum",
            &[],
            ms.iter().sum::<f64>() / 1000.0,
        );
        sample(
            &mut out,
            "herdlake_commit_seconds_count",
            &[],
            ms.len() as f64,
        );

        let per_source = |out: &mut String,
                          name: &str,
                          kind: &str,
                          help: &str,
                          f: &dyn Fn(&SourceStats) -> f64| {
            family(out, name, kind, help);
            for (source, st) in &stats {
                sample(out, name, &[("source", source)], f(st));
            }
        };
        per_source(
            &mut out,
            "herdlake_changes_total",
            "counter",
            "Changes read from the databases of the source.",
            &|st| st.dbs.values().map(|d| d.changes).sum::<u64>() as f64,
        );
        per_source(
            &mut out,
            "herdlake_change_bytes_total",
            "counter",
            "Approximate bytes of the changes read from the databases of the source.",
            &|st| st.dbs.values().map(|d| d.change_bytes).sum::<u64>() as f64,
        );
        per_source(
            &mut out,
            "herdlake_source_errors_total",
            "counter",
            "Failed turns of the databases of the source.",
            &|st| st.dbs.values().map(|d| d.errors).sum::<u64>() as f64,
        );
        per_source(
            &mut out,
            "herdlake_source_restarts_total",
            "counter",
            "Restarts of the scheduling loop of the source after a panic.",
            &|st| st.restarts as f64,
        );
        per_source(
            &mut out,
            "herdlake_poll_period_seconds",
            "gauge",
            "The poll period the source can keep.",
            &|st| period_s(st.effective_period).unwrap_or(f64::INFINITY),
        );

        family(
            &mut out,
            "herdlake_mismatch_rows",
            "gauge",
            "Rows with values that did not fit their column type, counted every 5 minutes.",
        );
        for ((source, table), rows) in self.probe.mismatch_counts() {
            sample(
                &mut out,
                "herdlake_mismatch_rows",
                &[("source", &source), ("table", &table)],
                rows as f64,
            );
        }

        let empty = QueryCounters::default();
        let (running, counters) = match &self.queries {
            Some(q) => (q.running(), q.counters()),
            None => (0, &empty),
        };
        family(
            &mut out,
            "herdlake_queries_running",
            "gauge",
            "Queries running now.",
        );
        sample(&mut out, "herdlake_queries_running", &[], running as f64);
        family(
            &mut out,
            "herdlake_queries_total",
            "counter",
            "Queries that ended, by outcome.",
        );
        for (i, outcome) in OUTCOMES.iter().enumerate() {
            sample(
                &mut out,
                "herdlake_queries_total",
                &[("outcome", outcome)],
                counters.get(i) as f64,
            );
        }
        family(
            &mut out,
            "herdlake_query_seconds_sum",
            "counter",
            "Total time of the queries that ended.",
        );
        sample(
            &mut out,
            "herdlake_query_seconds_sum",
            &[],
            counters.nanos.load(Ordering::Relaxed) as f64 / 1e9,
        );

        let publish = self
            .publish
            .get()
            .map(PublishStatsReader::stats)
            .unwrap_or_default();
        family(
            &mut out,
            "herdlake_publish_last_success_timestamp_seconds",
            "gauge",
            "When each table was last published to the Iceberg catalog, as a Unix time.",
        );
        for ((source, table), t) in &publish.tables {
            if let Some(at) = t.last_success.and_then(unix_s) {
                sample(
                    &mut out,
                    "herdlake_publish_last_success_timestamp_seconds",
                    &[("source", source), ("table", table)],
                    at,
                );
            }
        }
        family(
            &mut out,
            "herdlake_publish_errors_total",
            "counter",
            "Failed table publishes and failed publish passes.",
        );
        sample(
            &mut out,
            "herdlake_publish_errors_total",
            &[],
            publish.errors_total as f64,
        );

        let memory = self.memory_report();
        family(
            &mut out,
            "herdlake_duckdb_memory_bytes",
            "gauge",
            "DuckDB memory of each instance serve keeps open, by duckdb_memory() tag.",
        );
        for (instance, m) in &memory.instances {
            for (tag, bytes) in &m.tags {
                sample(
                    &mut out,
                    "herdlake_duckdb_memory_bytes",
                    &[("instance", instance), ("tag", tag)],
                    *bytes as f64,
                );
            }
        }
        family(
            &mut out,
            "herdlake_duckdb_memory_limit_bytes",
            "gauge",
            "The memory_limit of each DuckDB instance serve keeps open.",
        );
        for (instance, m) in &memory.instances {
            if let Some(limit) = m.limit_bytes {
                sample(
                    &mut out,
                    "herdlake_duckdb_memory_limit_bytes",
                    &[("instance", instance)],
                    limit as f64,
                );
            }
        }
        family(
            &mut out,
            "herdlake_duckdb_memory_sample_age_seconds",
            "gauge",
            "How old each instance's herdlake_duckdb_memory_bytes sample is.",
        );
        for (instance, m) in &memory.instances {
            sample(
                &mut out,
                "herdlake_duckdb_memory_sample_age_seconds",
                &[("instance", instance)],
                m.age_s,
            );
        }
        family(
            &mut out,
            "herdlake_duckdb_cache_trims_total",
            "counter",
            "Cache trims of each ingest DuckDB instance (maintenance.cache_trim_interval_s).",
        );
        for (instance, m) in &memory.instances {
            if let Some(n) = m.cache_trims {
                sample(
                    &mut out,
                    "herdlake_duckdb_cache_trims_total",
                    &[("instance", instance)],
                    n as f64,
                );
            }
        }
        out
    }
}

impl StatusService for LiveStatus {
    fn report(&self) -> serde_json::Value {
        serde_json::to_value(self.build()).unwrap_or_default()
    }

    fn metrics(&self) -> String {
        self.render_metrics()
    }

    fn dbs(&self, query: &DbsQuery) -> Result<serde_json::Value, String> {
        let page = db_page(self.registry.rows()?, query);
        serde_json::to_value(page).map_err(|_| "listing the databases failed".to_owned())
    }
}

/// Databases on a page of `/v1/dbs`: the default and the most.
const DBS_PAGE: usize = 50;
const DBS_PAGE_MAX: usize = 500;

/// A page of `/v1/dbs`.
#[derive(Debug, Clone, Serialize)]
pub struct DbPage {
    /// The databases that match, on every page.
    pub total: u64,
    pub offset: usize,
    pub limit: usize,
    pub items: Vec<DbItem>,
}

#[derive(Debug, Clone, Serialize)]
pub struct DbItem {
    pub source: String,
    pub db: String,
    pub tenant: String,
    pub status: &'static str,
    pub installed: bool,
    pub error: Option<String>,
    pub error_count: i32,
    pub warning: Option<String>,
    pub last_poll_at: Option<String>,
    pub last_change_at: Option<String>,
    pub deleted_at: Option<String>,
}

/// Whether the database needs a look: failing, warned about, or not
/// installed (one still waiting for its first turn is not a problem).
fn is_problem(row: &DbRow) -> bool {
    match row.status {
        Status::Deleted | Status::Purging => false,
        Status::Error | Status::NotInstalled => true,
        Status::Pending => row.error.is_some() || row.warning.is_some(),
        Status::Snapshotting | Status::Live => {
            !row.installed || row.error.is_some() || row.warning.is_some()
        }
    }
}

/// The rows `query` asks for, in the order given.
fn db_page(rows: Vec<DbRow>, query: &DbsQuery) -> DbPage {
    let needle = query.q.trim().to_lowercase();
    let limit = match query.limit {
        0 => DBS_PAGE,
        n => n.min(DBS_PAGE_MAX),
    };
    let mut total = 0;
    let mut items = Vec::new();
    for row in rows {
        let wanted = match query.status.as_str() {
            "" => true,
            "problem" => is_problem(&row),
            s => row.status.as_str() == s,
        };
        let named = needle.is_empty()
            || row.db.to_lowercase().contains(&needle)
            || row.tenant.to_lowercase().contains(&needle);
        if !wanted || !named {
            continue;
        }
        if total >= query.offset && items.len() < limit {
            items.push(DbItem {
                source: row.source,
                db: row.db,
                tenant: row.tenant,
                status: row.status.as_str(),
                installed: row.installed,
                error: row.error.as_deref().map(clip),
                error_count: row.error_count,
                warning: row.warning.as_deref().map(clip),
                last_poll_at: row.last_poll_at.map(rfc3339),
                last_change_at: row.last_change_at.map(rfc3339),
                deleted_at: row.deleted_at.map(rfc3339),
            });
        }
        total += 1;
    }
    DbPage {
        total: total as u64,
        offset: query.offset,
        limit,
        items,
    }
}

/// Longest wait for a registry read; past it the report says the registry
/// does not answer and the read is left to finish on its own thread.
const REGISTRY_WAIT: Duration = Duration::from_secs(3);

/// A read older than this no longer blocks new ones (its thread may hang
/// in the PostgreSQL startup handshake, which has no time limit).
const REGISTRY_STUCK: Duration = Duration::from_secs(60);

/// Points the status at another registry, to test a catalog that hangs.
/// Debug builds only.
#[cfg(debug_assertions)]
const TEST_REGISTRY_ENV: &str = "HERDLAKE_TEST_STATUS_REGISTRY_URL";

/// The registry as the status reads it: on a thread of its own per read,
/// waited for at most [`REGISTRY_WAIT`], one read at a time, over a
/// connection with time limits ([`Registry::connect_for_reading`]) that is
/// kept between reads. A slow or hung catalog never holds a runtime
/// thread for long, and never more than one thread at a time.
struct StatusRegistry {
    url: String,
    workspace: String,
    sources: Vec<String>,
    /// The connection between reads; a read takes it out while it runs.
    cached: Arc<Mutex<Option<Registry>>>,
    /// When the read in progress started.
    in_flight: Arc<Mutex<Option<std::time::Instant>>>,
}

impl StatusRegistry {
    fn new(config: &Config) -> Self {
        #[cfg(debug_assertions)]
        let url = std::env::var(TEST_REGISTRY_ENV).unwrap_or_else(|_| config.lake.catalog.clone());
        #[cfg(not(debug_assertions))]
        let url = config.lake.catalog.clone();
        Self {
            url,
            workspace: config.workspace_id.clone(),
            sources: config.sources.iter().map(|s| s.name.clone()).collect(),
            cached: Arc::new(Mutex::new(None)),
            in_flight: Arc::new(Mutex::new(None)),
        }
    }

    /// The rows of every source; on failure the error to show (never the
    /// connection string).
    fn rows(&self) -> Result<Vec<DbRow>, String> {
        let started = std::time::Instant::now();
        {
            let mut busy = self.in_flight.lock().unwrap_or_else(|e| e.into_inner());
            if busy.is_some_and(|at| at.elapsed() < REGISTRY_STUCK) {
                return Err("the registry is busy: an earlier read has not returned".to_owned());
            }
            *busy = Some(started);
        }
        let (tx, rx) = std::sync::mpsc::channel();
        let (url, workspace, sources) = (
            self.url.clone(),
            self.workspace.clone(),
            self.sources.clone(),
        );
        let (cached, in_flight) = (self.cached.clone(), self.in_flight.clone());
        let spawned = std::thread::Builder::new()
            .name("herdlake-status-registry".to_owned())
            .spawn(move || {
                let rows = read_registry(&cached, &url, &workspace, &sources);
                let mut busy = in_flight.lock().unwrap_or_else(|e| e.into_inner());
                if *busy == Some(started) {
                    *busy = None;
                }
                drop(busy);
                let _ = tx.send(rows);
            });
        if spawned.is_err() {
            *self.in_flight.lock().unwrap_or_else(|e| e.into_inner()) = None;
            return Err("reading the registry failed".to_owned());
        }
        match rx.recv_timeout(REGISTRY_WAIT) {
            Ok(rows) => rows,
            Err(_) => Err(format!(
                "the registry did not answer within {} s",
                REGISTRY_WAIT.as_secs()
            )),
        }
    }
}

/// One read on the calling (non-runtime) thread: the cached connection or
/// a new one, kept for the next read only when the read worked.
fn read_registry(
    cached: &Mutex<Option<Registry>>,
    url: &str,
    workspace: &str,
    sources: &[String],
) -> Result<Vec<DbRow>, String> {
    let taken = cached.lock().unwrap_or_else(|e| e.into_inner()).take();
    let mut registry = match taken {
        Some(r) => r,
        None => match Registry::connect_for_reading(url, workspace, REGISTRY_WAIT) {
            Ok(r) => r,
            Err(e) => {
                tracing::debug!(error = %format!("{e:#}"), "status: connecting to the registry failed");
                return Err("the registry cannot be reached".to_owned());
            }
        },
    };
    let mut rows = Vec::new();
    for s in sources {
        match registry.dbs(s) {
            Ok(r) => rows.extend(r),
            Err(e) => {
                tracing::debug!(error = %format!("{e:#}"), "status: reading the registry failed");
                return Err("reading the registry failed".to_owned());
            }
        }
    }
    *cached.lock().unwrap_or_else(|e| e.into_inner()) = Some(registry);
    Ok(rows)
}

impl Drop for StatusRegistry {
    /// The blocking PostgreSQL client must not be closed on a runtime
    /// thread, which is where the router drops its state.
    fn drop(&mut self) {
        let taken = self.cached.lock().unwrap_or_else(|e| e.into_inner()).take();
        if let Some(r) = taken {
            let _ = std::thread::spawn(move || drop(r)).join();
        }
    }
}

fn kind_name(kind: SourceKind) -> &'static str {
    match kind {
        SourceKind::D1 => "d1",
        SourceKind::Do => "do",
        SourceKind::Libsql => "libsql",
        SourceKind::Sqlite => "sqlite",
    }
}

fn status_counts(st: &SourceStats) -> BTreeMap<&'static str, u64> {
    let mut counts: BTreeMap<&'static str, u64> =
        Status::ALL.iter().map(|s| (s.as_str(), 0)).collect();
    for d in st.dbs.values() {
        *counts.entry(d.status.as_str()).or_default() += 1;
    }
    counts
}

/// `None` for a period that cannot be kept at all.
fn period_s(d: Duration) -> Option<f64> {
    (d < Duration::from_secs(10 * 365 * 86_400)).then_some(d.as_secs_f64())
}

fn source_report(
    s: &herdlake_core::config::SourceSection,
    st: &SourceStats,
    budget: Option<(u32, u32)>,
) -> SourceReport {
    let mode = match s.mode {
        Mode::Poll => "poll",
        Mode::Push => "push",
    };
    let poll_period_s = period_s(st.effective_period);
    let mut hints = Vec::new();
    if st.push && !st.fallback {
        hints.push(
            "push source without fallback: its databases sync only while their SDK is connected; \
             give the source platform credentials (or a path) so herdlake can read them itself"
                .to_owned(),
        );
    }
    let max = Duration::from_secs(s.max_interval_s);
    if budget.is_some() && !st.push && st.effective_period > max {
        hints.push(format!(
            "the API budget cannot poll every database within max_interval_s ({} s); \
             consider mode = \"push\"",
            s.max_interval_s
        ));
    }
    if st.paused {
        hints.push("polling paused: the change buffer is full".to_owned());
    }
    let latest = |f: &dyn Fn(&herdlake_ingest::DbStats) -> Option<DateTime<Utc>>| {
        st.dbs.values().filter_map(f).max().map(rfc3339)
    };
    SourceReport {
        name: s.name.clone(),
        kind: kind_name(s.kind),
        mode,
        dbs: status_counts(st),
        dbs_total: st.listed.then_some(st.dbs.len() as u64),
        poll_period_s,
        paused: st.paused,
        push: st.push,
        fallback: st.fallback,
        dormant: st.dbs.values().filter(|d| d.dormant).count() as u64,
        last_contact_at: latest(&|d| d.last_contact_at),
        last_change_at: latest(&|d| d.last_change_at),
        polls: st.dbs.values().map(|d| d.polls).sum(),
        changes: st.dbs.values().map(|d| d.changes).sum(),
        change_bytes: st.dbs.values().map(|d| d.change_bytes).sum(),
        errors: st.dbs.values().map(|d| d.errors).sum(),
        restarts: st.restarts,
        api_calls: budget.map(|(used, _)| u64::from(used)),
        api_calls_per_5min: budget.map(|(_, max)| u64::from(max)),
        discover_error: st.discover_error.as_deref().map(clip),
        registry_error: st.registry_error.as_deref().map(clip),
        hints,
    }
}

/// Puts the registry rows with a problem into their lists.
fn classify(rows: Vec<DbRow>, problems: &mut Problems) {
    for row in rows {
        let (status, installed) = (row.status, row.installed);
        let item = db_problem(row);
        match status {
            Status::Deleted => problems.deleted.push(item),
            Status::NotInstalled => problems.not_installed.push(item),
            Status::Error => {
                // Not installed any more and failing: both lists, so the
                // error stays visible.
                if !installed {
                    problems.not_installed.push(item.clone());
                }
                problems.errors.push(item);
            }
            _ if !installed => problems.not_installed.push(item),
            _ => {}
        }
    }
}

fn db_problem(row: DbRow) -> DbProblem {
    DbProblem {
        source: row.source,
        db: row.db,
        tenant: row.tenant,
        status: row.status.as_str(),
        error: row.error.as_deref().map(clip),
        warning: row.warning.as_deref().map(clip),
        last_poll_at: row.last_poll_at.map(rfc3339),
        deleted_at: row.deleted_at.map(rfc3339),
    }
}

/// The p-th percentile (nearest rank) of `values`; 0 when empty.
fn percentile(sorted: &[f64], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let rank = (p * sorted.len() as f64).ceil() as usize;
    sorted[rank.clamp(1, sorted.len()) - 1]
}

fn commit_report(ms: &[f64]) -> CommitReport {
    let mut sorted = ms.to_vec();
    sorted.sort_by(f64::total_cmp);
    CommitReport {
        window_s: COMMIT_WINDOW.as_secs(),
        count: sorted.len() as u64,
        p50_ms: percentile(&sorted, 0.5),
        p95_ms: percentile(&sorted, 0.95),
        p99_ms: percentile(&sorted, 0.99),
        max_ms: sorted.last().copied().unwrap_or(0.0),
    }
}

fn publish_report(stats: Option<PublishStats>) -> PublishReport {
    let enabled = stats.is_some();
    let stats = stats.unwrap_or_default();
    PublishReport {
        enabled,
        last_pass_started: stats.last_pass_started.map(system_rfc3339),
        last_pass_finished: stats.last_pass_finished.map(system_rfc3339),
        last_pass_failed: stats.last_pass_failed,
        last_pass_error: stats.last_pass_error.as_deref().map(clip),
        errors_total: stats.errors_total,
        tables: stats
            .tables
            .into_iter()
            .map(|((source, table), t)| TablePublishReport {
                source,
                table,
                last_success: t.last_success.map(system_rfc3339),
                last_error: t.last_error.as_deref().map(clip),
            })
            .collect(),
    }
}

fn rfc3339(t: DateTime<Utc>) -> String {
    t.to_rfc3339_opts(SecondsFormat::Millis, true)
}

fn system_rfc3339(t: SystemTime) -> String {
    rfc3339(DateTime::<Utc>::from(t))
}

fn unix_s(t: SystemTime) -> Option<f64> {
    t.duration_since(UNIX_EPOCH).ok().map(|d| d.as_secs_f64())
}

/// The first line of an error text, at most [`MAX_ERROR_CHARS`]
/// characters.
fn clip(text: &str) -> String {
    let line = text.lines().next().unwrap_or_default();
    line.chars().take(MAX_ERROR_CHARS).collect()
}

/// The `# HELP` and `# TYPE` lines of a metric.
fn family(out: &mut String, name: &str, kind: &str, help: &str) {
    let _ = writeln!(out, "# HELP {name} {help}");
    let _ = writeln!(out, "# TYPE {name} {kind}");
}

/// One sample line; label values escaped as the text format requires.
fn sample(out: &mut String, name: &str, labels: &[(&str, &str)], value: f64) {
    out.push_str(name);
    if !labels.is_empty() {
        out.push('{');
        for (i, (k, v)) in labels.iter().enumerate() {
            if i > 0 {
                out.push(',');
            }
            let _ = write!(out, "{k}=\"{}\"", label_value(v));
        }
        out.push('}');
    }
    out.push(' ');
    if value.is_nan() {
        out.push_str("NaN");
    } else if value == f64::INFINITY {
        out.push_str("+Inf");
    } else if value == f64::NEG_INFINITY {
        out.push_str("-Inf");
    } else {
        let _ = write!(out, "{value}");
    }
    out.push('\n');
}

fn label_value(v: &str) -> String {
    let mut out = String::with_capacity(v.len());
    for c in v.chars() {
        match c {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' => out.push_str("\\n"),
            c => out.push(c),
        }
    }
    out
}

// ---- the `status` command ----

/// How many databases of one problem list the text prints.
const TEXT_LISTED: usize = 20;

/// `herdlake status`: the live report of `serve` when it runs and has an
/// admin token; otherwise the registry, read directly. Exit 0 unless the
/// registry cannot be read (or serve refuses the token).
pub fn status_command(config: &herdlake_core::ConfigSource) -> anyhow::Result<()> {
    use anyhow::Context;
    let config = herdlake_core::load_config(config)?;
    let client = reqwest::blocking::Client::builder()
        .connect_timeout(Duration::from_secs(2))
        .timeout(Duration::from_secs(15))
        .build()
        .context("starting the HTTP client")?;
    // A listen address with port 0 has no known port: serve cannot be
    // found, so it counts as not running.
    let addr = crate::commands::serve_address(&config.server.listen).ok();
    let admin = config.server.admin_token.as_deref();
    // `None`: nothing listens. `Some(Err(()))`: something listens but did
    // not answer in time or reset the connection.
    let probe = |path: &str| -> Option<Result<reqwest::blocking::Response, ()>> {
        let addr = addr.as_ref()?;
        let mut req = client.get(format!("http://{addr}{path}"));
        if let Some(token) = admin {
            req = req.bearer_auth(token);
        }
        match req.send() {
            Ok(resp) => Some(Ok(resp)),
            Err(e) if e.is_connect() => None,
            Err(_) => Some(Err(())),
        }
    };
    let mut live = None;
    let header = if admin.is_some() {
        match probe("/v1/status") {
            None => "serve: not running".to_owned(),
            Some(Err(())) => "serve: running (live status unavailable: no answer)".to_owned(),
            Some(Ok(resp)) if resp.status().is_success() => {
                match resp.json::<serde_json::Value>() {
                    Ok(body) if body.get("sources").is_some() => {
                        live = Some(body);
                        "serve: running".to_owned()
                    }
                    _ => "serve: running (live status unavailable: invalid response)".to_owned(),
                }
            }
            Some(Ok(resp)) if resp.status() == reqwest::StatusCode::UNAUTHORIZED => {
                eprintln!(
                    "warning: herdlake serve refused server.admin_token; is serve running with another configuration?"
                );
                "serve: running (admin token refused)".to_owned()
            }
            Some(Ok(resp)) => format!(
                "serve: running (live status unavailable: HTTP {})",
                resp.status().as_u16()
            ),
        }
    } else {
        match probe("/healthz") {
            None => "serve: not running".to_owned(),
            Some(Ok(r)) if r.status().is_success() => {
                "serve: running (set server.admin_token for live status)".to_owned()
            }
            Some(_) => "serve: not running".to_owned(),
        }
    };
    if let Some(report) = live {
        print!("{header}\n{}", render_live(&report));
        return Ok(());
    }
    println!("{header}");
    let rows = read_registry_once(&config).map_err(|e| anyhow::anyhow!("{e}"))?;
    print!("{}", render_registry(&config, &rows));
    Ok(())
}

/// Reads every source's rows on a thread that can be given up on (the
/// connection handshake has no time limit of its own).
fn read_registry_once(config: &Config) -> Result<Vec<DbRow>, String> {
    let cached = Mutex::new(None);
    let (url, workspace) = (config.lake.catalog.clone(), config.workspace_id.clone());
    let sources: Vec<String> = config.sources.iter().map(|s| s.name.clone()).collect();
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::Builder::new()
        .name("herdlake-status-registry".to_owned())
        .spawn(move || {
            let _ = tx.send(read_registry(&cached, &url, &workspace, &sources));
        })
        .map_err(|_| "reading the registry failed".to_owned())?;
    match rx.recv_timeout(Duration::from_secs(15)) {
        Ok(r) => r,
        Err(_) => Err("the registry did not answer within 15 s".to_owned()),
    }
}

/// The text of a registry read: databases by status for every source,
/// then the databases that need a look.
fn render_registry(config: &Config, rows: &[DbRow]) -> String {
    let mut out = String::new();
    let mut not_installed = Vec::new();
    let mut errors = Vec::new();
    let mut deleted = Vec::new();
    for s in &config.sources {
        let mut counts: BTreeMap<&'static str, u64> = BTreeMap::new();
        for r in rows.iter().filter(|r| r.source == s.name) {
            *counts.entry(r.status.as_str()).or_default() += 1;
            let item = (format!("{}/{}", r.source, r.db), r.error.clone());
            match r.status {
                Status::Deleted => deleted.push(item),
                Status::Error => errors.push(item),
                Status::NotInstalled => not_installed.push(item),
                _ if !r.installed => not_installed.push(item),
                _ => {}
            }
        }
        let mode = match s.mode {
            Mode::Push => "push",
            _ => "poll",
        };
        let _ = writeln!(
            out,
            "source {}  {}  {}  {}",
            s.name,
            kind_name(s.kind),
            mode,
            counts_text(&counts)
        );
    }
    out.push_str(&problem_lines("not installed", &not_installed));
    out.push_str(&problem_lines("error", &errors));
    out.push_str(&problem_lines("deleted", &deleted));
    out
}

/// `dbs 3: live 1, error 1` from counts by status; zero counts are left
/// out.
fn counts_text(counts: &BTreeMap<&str, u64>) -> String {
    let total: u64 = counts.values().sum();
    let parts: Vec<String> = counts
        .iter()
        .filter(|(_, n)| **n > 0)
        .map(|(s, n)| format!("{s} {n}"))
        .collect();
    if parts.is_empty() {
        "dbs 0".to_owned()
    } else {
        format!("dbs {total}: {}", parts.join(", "))
    }
}

/// One line per database of a problem list, at most [`TEXT_LISTED`].
fn problem_lines(label: &str, items: &[(String, Option<String>)]) -> String {
    let mut out = String::new();
    for (name, error) in items.iter().take(TEXT_LISTED) {
        match error {
            Some(e) => {
                let _ = writeln!(out, "{label}: {name}: {e}");
            }
            None => {
                let _ = writeln!(out, "{label}: {name}");
            }
        }
    }
    if items.len() > TEXT_LISTED {
        let _ = writeln!(out, "{label}: ... and {} more", items.len() - TEXT_LISTED);
    }
    out
}

/// The text of a live `/v1/status` report.
fn render_live(report: &serde_json::Value) -> String {
    let mut out = String::new();
    let num = |v: &serde_json::Value| v.as_f64().unwrap_or(0.0);
    for s in report["sources"].as_array().into_iter().flatten() {
        let counts: BTreeMap<&str, u64> = s["dbs"]
            .as_object()
            .into_iter()
            .flatten()
            .map(|(k, v)| (k.as_str(), v.as_u64().unwrap_or(0)))
            .collect();
        let _ = write!(
            out,
            "source {}  {}  {}  {}",
            s["name"].as_str().unwrap_or("?"),
            s["kind"].as_str().unwrap_or("?"),
            s["mode"].as_str().unwrap_or("?"),
            counts_text(&counts)
        );
        if let Some(p) = s["poll_period_s"].as_f64() {
            let _ = write!(out, "  poll every {p}s");
        }
        if s["paused"] == true {
            out.push_str("  paused (buffer full)");
        }
        let _ = write!(
            out,
            "  changes {}  errors {}",
            s["changes"].as_u64().unwrap_or(0),
            s["errors"].as_u64().unwrap_or(0)
        );
        if s["restarts"].as_u64().unwrap_or(0) > 0 {
            let _ = write!(out, "  restarts {}", s["restarts"]);
        }
        out.push('\n');
        if let Some(e) = s["discover_error"].as_str() {
            let _ = writeln!(out, "  discover error: {e}");
        }
        if let Some(e) = s["registry_error"].as_str() {
            let _ = writeln!(out, "  registry error: {e}");
        }
        for h in s["hints"].as_array().into_iter().flatten() {
            let _ = writeln!(out, "  hint: {}", h.as_str().unwrap_or(""));
        }
    }
    let b = &report["buffer"];
    let _ = write!(
        out,
        "buffer: {} of {} bytes",
        b["bytes"].as_u64().unwrap_or(0),
        b["max_bytes"].as_u64().unwrap_or(0)
    );
    if let Some(age) = b["oldest_s"].as_f64() {
        let _ = write!(out, ", oldest change {age:.1}s");
    }
    out.push('\n');
    let c = &report["commits"];
    let _ = writeln!(
        out,
        "commits: {} in {}s, p50 {:.0} ms, p95 {:.0} ms",
        c["count"].as_u64().unwrap_or(0),
        c["window_s"].as_u64().unwrap_or(0),
        num(&c["p50_ms"]),
        num(&c["p95_ms"])
    );
    let q = &report["queries"];
    if q["enabled"] == true {
        let _ = writeln!(
            out,
            "queries: running {}, ok {}, rejected {}, failed {}, timeout {}, busy {}, cancelled {}",
            q["running"],
            q["ok"],
            q["rejected"],
            q["failed"],
            q["timeout"],
            q["busy"],
            q["cancelled"]
        );
    }
    let p = &report["publish"];
    if p["enabled"] == true {
        let _ = writeln!(out, "publish: errors {}", p["errors_total"]);
        for t in p["tables"].as_array().into_iter().flatten() {
            let _ = writeln!(
                out,
                "  {}.{}: last success {}{}",
                t["source"].as_str().unwrap_or("?"),
                t["table"].as_str().unwrap_or("?"),
                t["last_success"].as_str().unwrap_or("never"),
                t["last_error"]
                    .as_str()
                    .map(|e| format!(", last error: {e}"))
                    .unwrap_or_default()
            );
        }
    }
    let pr = &report["problems"];
    let total = |k: &str| pr[k]["total"].as_u64().unwrap_or(0);
    let _ = writeln!(
        out,
        "problems: not_installed {}, errors {}, deleted {}, schema_pending {}, mismatches {}",
        total("not_installed"),
        total("errors"),
        total("deleted"),
        total("schema_pending"),
        total("mismatches")
    );
    let db_items = |k: &str| -> Vec<(String, Option<String>)> {
        pr[k]["items"]
            .as_array()
            .into_iter()
            .flatten()
            .map(|i| {
                (
                    format!(
                        "{}/{}",
                        i["source"].as_str().unwrap_or("?"),
                        i["db"].as_str().unwrap_or("?")
                    ),
                    i["error"].as_str().map(str::to_owned),
                )
            })
            .collect()
    };
    out.push_str(&problem_lines("not installed", &db_items("not_installed")));
    out.push_str(&problem_lines("error", &db_items("errors")));
    out.push_str(&problem_lines("deleted", &db_items("deleted")));
    let pending: Vec<(String, Option<String>)> = pr["schema_pending"]["items"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|i| {
            (
                format!(
                    "{}/{}.{}",
                    i["source"].as_str().unwrap_or("?"),
                    i["db"].as_str().unwrap_or("?"),
                    i["table"].as_str().unwrap_or("?")
                ),
                i["kind"].as_str().map(str::to_owned),
            )
        })
        .collect();
    out.push_str(&problem_lines("schema pending", &pending));
    let mism: Vec<(String, Option<String>)> = pr["mismatches"]["items"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|i| {
            (
                format!(
                    "{}.{}",
                    i["source"].as_str().unwrap_or("?"),
                    i["table"].as_str().unwrap_or("?")
                ),
                Some(format!("{} rows", i["rows"])),
            )
        })
        .collect();
    out.push_str(&problem_lines("mismatch", &mism));
    out
}

#[cfg(test)]
mod tests {
    use super::{DbsQuery, Listed, Problems, classify, db_page, label_value, percentile, sample};
    use herdlake_lake::{DbRow, Status};

    fn row(db: &str, status: Status, installed: bool) -> DbRow {
        DbRow {
            source: "s".to_owned(),
            db: db.to_owned(),
            tenant: db.to_owned(),
            locator: String::new(),
            status,
            installed,
            last_change_at: None,
            last_poll_at: None,
            error: (status == Status::Error).then(|| "boom".to_owned()),
            error_count: 0,
            deleted_at: None,
            warning: None,
        }
    }

    #[test]
    fn problems_are_listed_by_status_and_install_state() {
        let mut p = Problems {
            not_installed: Listed::default(),
            errors: Listed::default(),
            deleted: Listed::default(),
            schema_pending: Listed::default(),
            mismatches: Listed::default(),
        };
        let mut rows = vec![
            row("live", Status::Live, true),
            row("failing", Status::Error, true),
            row("failing-uninstalled", Status::Error, false),
            row("uninstalled", Status::Live, false),
            row("never", Status::NotInstalled, false),
            row("gone", Status::Deleted, false),
        ];
        rows.extend((0..150).map(|i| row(&format!("n{i}"), Status::NotInstalled, false)));
        classify(rows, &mut p);
        let names = |l: &Listed<super::DbProblem>| -> Vec<String> {
            l.items.iter().take(3).map(|i| i.db.clone()).collect()
        };
        assert_eq!(names(&p.errors), ["failing", "failing-uninstalled"]);
        assert_eq!(p.errors.items[1].error.as_deref(), Some("boom"));
        assert_eq!(
            names(&p.not_installed),
            ["failing-uninstalled", "uninstalled", "never"]
        );
        assert_eq!(p.not_installed.total, 153);
        assert_eq!(p.not_installed.items.len(), 100);
        assert_eq!(names(&p.deleted), ["gone"]);
    }

    #[test]
    fn databases_are_filtered_and_paged() {
        let mut warned = row("warned", Status::Live, true);
        warned.warning = Some("slow".to_owned());
        warned.tenant = "Acme".to_owned();
        let mut rows = vec![
            row("failing", Status::Error, true),
            row("gone", Status::Deleted, false),
            row("new", Status::Pending, false),
            row("never", Status::NotInstalled, false),
            row("uninstalled", Status::Live, false),
            warned,
        ];
        rows.extend((0..700).map(|i| row(&format!("db{i:03}"), Status::Live, true)));
        let page = |status: &str, q: &str, offset, limit| {
            let p = db_page(
                rows.clone(),
                &DbsQuery {
                    status: status.to_owned(),
                    q: q.to_owned(),
                    offset,
                    limit,
                },
            );
            let names: Vec<String> = p.items.into_iter().map(|i| i.db).collect();
            (p.total, names)
        };
        assert_eq!(
            page("problem", "", 0, 0),
            (
                4,
                ["failing", "never", "uninstalled", "warned"]
                    .map(String::from)
                    .to_vec()
            )
        );
        assert_eq!(page("pending", "", 0, 0), (1, vec!["new".to_owned()]));
        assert_eq!(page("", "aCm", 0, 0), (1, vec!["warned".to_owned()]));
        assert_eq!(page("", "db", 699, 10), (700, vec!["db699".to_owned()]));
        assert_eq!(page("live", "db", 700, 10), (700, vec![]));
        assert_eq!(page("", "", 0, 0).1.len(), 50);
        assert_eq!(page("", "", 0, 9999).1.len(), 500);
    }

    #[test]
    fn the_database_count_is_absent_until_the_first_listing() {
        let section: herdlake_core::config::SourceSection = serde_json::from_value(
            serde_json::json!({ "name": "app", "kind": "sqlite", "path": "/nowhere" }),
        )
        .expect("section");
        let count = |st: &herdlake_ingest::SourceStats| {
            serde_json::to_value(super::source_report(&section, st, None)).expect("json")
                ["dbs_total"]
                .clone()
        };
        let mut st = herdlake_ingest::SourceStats::default();
        assert_eq!(count(&st), serde_json::Value::Null);
        st.discoveries = 1;
        st.listed = true;
        assert_eq!(count(&st), serde_json::json!(0));
        // Listed before, then its loop restarted after a panic: no count until it lists again.
        st.forget_after_panic();
        assert_eq!(st.discoveries, 1);
        assert_eq!(count(&st), serde_json::Value::Null);
        st.listed = true;
        assert_eq!(count(&st), serde_json::json!(0));
    }

    #[test]
    fn percentiles_use_the_nearest_rank() {
        assert_eq!(percentile(&[], 0.5), 0.0);
        assert_eq!(percentile(&[7.0], 0.95), 7.0);
        let v: Vec<f64> = (1..=100).map(f64::from).collect();
        assert_eq!(percentile(&v, 0.5), 50.0);
        assert_eq!(percentile(&v, 0.95), 95.0);
    }

    #[test]
    fn label_values_are_escaped() {
        assert_eq!(label_value("a\"b\\c\nd"), "a\\\"b\\\\c\\nd");
        let mut out = String::new();
        sample(&mut out, "m", &[("t", "x\"y")], 1.5);
        sample(&mut out, "m", &[], f64::INFINITY);
        assert_eq!(out, "m{t=\"x\\\"y\"} 1.5\n+Inf\n".replace("+Inf", "m +Inf"));
    }
}
