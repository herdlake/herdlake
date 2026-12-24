//! Read-only SQL over the lake. A separate in-memory DuckDB instance
//! attaches the lake read-only, behind engine settings and a statement
//! check (`sandbox::check_statement`). Users query views, one schema per source,
//! that merge the lake with a copy of the changes not committed yet
//! ([`herdlake_ingest::PendingChanges`]), so a change is visible as soon as
//! it is buffered and never twice around its commit.
//!
//! Rows buffered before a column was added carry NULL in that column until
//! they are committed: the commit path fills in the column default, the
//! query side does not know it.

mod encode;
pub mod pg;
mod refresh;
mod run;
mod sandbox;
mod views;

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use chrono::{DateTime, Utc};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use duckdb::Connection;
use duckdb::arrow::datatypes::SchemaRef;
use duckdb::arrow::record_batch::RecordBatch;
use herdlake_core::config::{LakeSection, QuerySection};
use herdlake_ingest::PendingChanges;

pub use encode::{as_of_text, to_arrow_ipc, to_json, try_to_arrow_ipc};

use refresh::Refresher;
use sandbox::{CheckError, Redactor};

/// The rows of a query, at most `query.max_rows` of them.
#[derive(Debug, Clone)]
pub struct QueryResult {
    pub schema: SchemaRef,
    pub batches: Vec<RecordBatch>,
    /// The query had more rows than `query.max_rows`; the rest were dropped.
    pub truncated: bool,
    /// The sources the query read, lower-cased: empty for one that reads
    /// only the catalog views or no table at all.
    pub sources: BTreeSet<String>,
    /// When the data of `sources` was read; filled in by the caller that
    /// knows the ingest. Without it the result says nothing about it.
    pub as_of: Option<AsOf>,
}

/// When the data a result shows was read from its sources: for each
/// source the time of its oldest database's last read whose changes are
/// all committed, `None` while one of its databases has none.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AsOf {
    /// The oldest of `sources`; `None` when one of them is.
    pub overall: Option<DateTime<Utc>>,
    pub sources: BTreeMap<String, Option<DateTime<Utc>>>,
}

impl AsOf {
    pub fn new(sources: BTreeMap<String, Option<DateTime<Utc>>>) -> Self {
        let overall = sources
            .values()
            .try_fold(None, |oldest: Option<DateTime<Utc>>, t| {
                t.map(|t| Some(oldest.map_or(t, |o| o.min(t))))
            })
            .flatten();
        Self { overall, sources }
    }
}

/// Why a query gave no result. Messages never hold the lake credentials;
/// DuckDB's own errors may quote the query text.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum QueryError {
    /// The statement check refused the SQL.
    Rejected(String),
    /// DuckDB failed to run it.
    Failed(String),
    TimedOut,
    /// `query.max_concurrency` queries are running.
    Busy,
    Cancelled,
}

impl fmt::Display for QueryError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Rejected(m) => write!(f, "query rejected: {m}"),
            Self::Failed(m) => write!(f, "query failed: {m}"),
            Self::TimedOut => f.write_str("query timed out"),
            Self::Busy => f.write_str("too many queries running"),
            Self::Cancelled => f.write_str("query cancelled"),
        }
    }
}

impl std::error::Error for QueryError {}

/// Stops a query from another thread: [`CancelToken::cancel`] interrupts
/// the query that runs with the token, or the next one that starts with it.
#[derive(Debug, Clone, Default)]
pub struct CancelToken(Arc<AtomicBool>);

impl CancelToken {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn cancel(&self) {
        self.0.store(true, Ordering::SeqCst);
    }

    pub fn is_cancelled(&self) -> bool {
        self.0.load(Ordering::SeqCst)
    }
}

#[cfg(feature = "test-hooks")]
pub(crate) type Hook = Box<dyn FnOnce() + Send>;

/// The query instance. Share it between threads; [`QueryEngine::run`]
/// blocks, so call it from a blocking context.
pub struct QueryEngine {
    /// Every query runs on its own clone of this connection.
    base: Mutex<Connection>,
    refresher: Refresher,
    pending: Arc<dyn PendingChanges>,
    cfg: QuerySection,
    running: AtomicUsize,
    redactor: Redactor,
    /// The empty `file_search_path` directory; removed with the engine.
    _search_dir: tempfile::TempDir,
    #[cfg(feature = "test-hooks")]
    before_begin: Mutex<Option<Hook>>,
}

/// A DuckDB instance with its extensions checked and loaded, before the lake
/// exists. See [`QueryEngine::prepare`].
pub struct PreparedQuery(duckdb::Connection);

impl QueryEngine {
    /// [`QueryEngine::prepare`] and [`QueryEngine::open_prepared`].
    pub fn open(
        lake: &LakeSection,
        cfg: &QuerySection,
        pending: Arc<dyn PendingChanges>,
    ) -> anyhow::Result<QueryEngine> {
        Self::open_prepared(Self::prepare(lake)?, lake, cfg, pending)
    }

    /// Makes the query instance and loads its extensions with their
    /// signatures checked. Call it before anything else opens the lake: the
    /// other instances of the process then skip the check, which is most
    /// of the CPU of a start. Errors hold no credentials.
    pub fn prepare(lake: &LakeSection) -> anyhow::Result<PreparedQuery> {
        herdlake_lake::verified_instance(lake, herdlake_lake::Role::Query)
            .map(PreparedQuery)
            .map_err(|e| {
                anyhow::anyhow!(
                    "opening the query engine failed: {}",
                    Redactor::new(lake).clean(&format!("{e:#}"))
                )
            })
    }

    /// Attaches the lake, locks the instance and builds the views. Errors
    /// hold no credentials.
    pub fn open_prepared(
        prepared: PreparedQuery,
        lake: &LakeSection,
        cfg: &QuerySection,
        pending: Arc<dyn PendingChanges>,
    ) -> anyhow::Result<QueryEngine> {
        let redactor = Redactor::new(lake);
        let mut cfg = cfg.clone();
        if let Some(total) = lake.catalog_max_connections {
            // A query holds up to one catalog connection per thread plus
            // its transaction's, and the view refresh one: no more queries
            // run at once than can all get theirs, or they would wait on
            // each other for good.
            let share = herdlake_lake::query_connections(total);
            let fit = (share.saturating_sub(1) / (cfg.threads + 1)).max(1);
            cfg.max_concurrency = cfg.max_concurrency.min(fit as usize);
        }
        let cfg = &cfg;
        let opened = || -> anyhow::Result<QueryEngine> {
            let search_dir = tempfile::Builder::new()
                .prefix("herdlake-query-")
                .tempdir()
                .map_err(|e| anyhow::anyhow!("creating the file search directory: {e}"))?;
            let base = sandbox::open_engine(prepared.0, lake, cfg, search_dir.path())?;
            let refresher = Refresher::new(base.try_clone()?);
            let engine = QueryEngine {
                base: Mutex::new(base),
                refresher,
                pending,
                cfg: cfg.clone(),
                running: AtomicUsize::new(0),
                redactor: redactor.clone(),
                _search_dir: search_dir,
                #[cfg(feature = "test-hooks")]
                before_begin: Mutex::new(None),
            };
            engine.refresher.refresh(&*engine.pending, None)?;
            Ok(engine)
        };
        opened().map_err(|e| {
            anyhow::anyhow!(
                "opening the query engine failed: {}",
                redactor.clean(&format!("{e:#}"))
            )
        })
    }

    /// What the instance holds in memory, by `duckdb_memory()` tag, in
    /// bytes ([`herdlake_lake::duckdb_memory`]). The instance is never
    /// trimmed like the ingest's (its configuration is locked, so
    /// `memory_limit` cannot be lowered for a moment): DuckLake caches the
    /// table statistics of every snapshot a query reads, so the instance
    /// grows to `query.memory_limit` (2 GB by default) and holds there,
    /// where DuckDB evicts the oldest entries.
    ///
    /// Does not wait: `None` while the base connection is busy (a query is
    /// being cloned from it), so a status request never queues behind the
    /// engine.
    pub fn memory(&self) -> Option<anyhow::Result<Vec<(String, i64)>>> {
        let base = match self.base.try_lock() {
            Ok(base) => base,
            Err(std::sync::TryLockError::Poisoned(e)) => e.into_inner(),
            Err(std::sync::TryLockError::WouldBlock) => return None,
        };
        Some(herdlake_lake::duckdb_memory(&base))
    }

    /// The longest SQL text [`QueryEngine::run`] takes, in bytes.
    pub fn max_sql_bytes(&self) -> usize {
        self.cfg.max_sql_bytes
    }

    fn check_error(&self, e: CheckError) -> QueryError {
        match e {
            CheckError::Rejected(m) => QueryError::Rejected(m),
            CheckError::Failed(m) => self.failed(&m),
        }
    }

    fn connection(&self) -> Result<Connection, QueryError> {
        let base = self.base.lock().unwrap_or_else(|e| e.into_inner());
        base.try_clone().map_err(|e| self.failed(&e.to_string()))
    }

    fn failed(&self, msg: &str) -> QueryError {
        QueryError::Failed(self.redactor.clean(msg))
    }

    /// Test hook: runs `f` once, in the next query, after the buffer copy
    /// and before the query's transaction starts.
    #[cfg(feature = "test-hooks")]
    #[doc(hidden)]
    pub fn before_next_begin(&self, f: impl FnOnce() + Send + 'static) {
        *self.before_begin.lock().unwrap_or_else(|e| e.into_inner()) = Some(Box::new(f));
    }

    /// Test hook: runs `f` once, inside the transaction of the next buffer
    /// refresh that writes something.
    #[cfg(feature = "test-hooks")]
    #[doc(hidden)]
    pub fn during_next_refresh(&self, f: impl FnOnce() + Send + 'static) {
        self.refresher.during_next_refresh(Box::new(f));
    }

    /// Test hook: how long views read a buffer copy that became empty.
    #[cfg(feature = "test-hooks")]
    #[doc(hidden)]
    pub fn keep_merged(&self, time: std::time::Duration) {
        self.refresher.keep_merged(time);
    }

    /// Test hook: how many tables' views read their buffer copy.
    #[cfg(feature = "test-hooks")]
    #[doc(hidden)]
    pub fn merged(&self) -> usize {
        self.refresher.merged()
    }

    /// Test hook: a connection of the instance without the statement
    /// check, to test the engine settings on their own.
    #[cfg(feature = "test-hooks")]
    #[doc(hidden)]
    pub fn unchecked_connection(&self) -> anyhow::Result<Connection> {
        let base = self.base.lock().unwrap_or_else(|e| e.into_inner());
        Ok(base.try_clone()?)
    }
}
