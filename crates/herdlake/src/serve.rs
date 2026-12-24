//! `herdlake serve`: the ingest until a signal or a fatal error. It also
//! serves HTTP on `server.listen`: the SDK protocol for push sources and,
//! with a query token, `/v1/query` over the query engine; with a query
//! token it also serves the Postgres protocol on `server.pg_listen`. With
//! an `[iceberg]` section a thread publishes the lake every
//! `iceberg.interval_s`. With an admin token it serves the status page,
//! `/v1/status` and `/metrics` ([`crate::status`]).
//!
//! `serve --query-only` serves the same over the lake as it is and syncs
//! nothing: no source is read, push requests answer 503 with when to come
//! back, nothing is committed or published.

use std::collections::HashMap;
use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, RecvTimeoutError};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, bail};
use herdlake_core::ConfigError;
use herdlake_core::ConfigSource;
use herdlake_core::config::Config;
use herdlake_ingest::{Buffer, Ingest, IngestHandle, IngestProbe, PushEndpoint, StartCancelled};
use herdlake_lake::{LockGuard, lock};
use herdlake_query::pg::PgQueries;
use herdlake_query::{AsOf, CancelToken, PreparedQuery, QueryEngine, QueryError, QueryResult};
use herdlake_server::{
    PublishTrigger, QueryService, ServerState, StaticTokens, StatusService, router,
};
use tokio::runtime::Runtime;
use tokio::signal::unix::{SignalKind, signal};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tracing::{debug, info, warn};

use crate::publish::{PublishHandle, PublishLoop, PublishStatsReader};
use crate::status::{LiveStatus, QueryCounters, QueryLoad};

/// Threads of the runtime the servers run on; queries block threads of
/// their own.
const SERVER_THREADS: usize = 2;

/// Longest wait for a server to finish its requests at shutdown. The hubs
/// are closed first, so held requests end at once.
const SERVER_STOP: Duration = Duration::from_secs(10);

/// With `--query-only`: how long push requests are told to wait.
const QUERY_ONLY_RETRY: Duration = Duration::from_secs(6 * 3600);

/// What a query answers with `--query-only` on a lake that cannot be
/// read, as before its first sync.
const NO_TABLES: &str = "the lake has no tables yet";

enum Stop {
    Signal(&'static str),
    Fatal(String),
    /// `--until-caught-up`: caught up.
    CaughtUp,
    /// `--until-caught-up`: `--max-run-s` passed; what was behind.
    OutOfTime(String),
}

/// `serve --until-caught-up` stopped at `--max-run-s` before it caught
/// up: exit code 4. Holds what was behind.
#[derive(Debug)]
pub struct NotCaughtUp(pub String);

impl std::fmt::Display for NotCaughtUp {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "stopped at --max-run-s, not caught up: {}", self.0)
    }
}

impl std::error::Error for NotCaughtUp {}

/// What the main thread waits for.
enum Event {
    Signal(&'static str),
    /// A server task ended, with why.
    ServerEnded(String),
    /// The ingest runs, or could not start.
    Started(Box<Result<IngestHandle>>),
}

/// A running server task (HTTP or Postgres protocol).
struct Server {
    what: &'static str,
    stop: oneshot::Sender<()>,
    task: JoinHandle<Result<(), String>>,
}

impl Server {
    /// Runs `serving` on `rt`; its end, a panic included, is an event.
    fn spawn(
        rt: &Runtime,
        what: &'static str,
        stop: oneshot::Sender<()>,
        serving: impl Future<Output = std::io::Result<()>> + Send + 'static,
        events: mpsc::Sender<Event>,
    ) -> Self {
        let serving = rt.spawn(serving);
        let task = rt.spawn(async move {
            let ended = match serving.await {
                Ok(Ok(())) => Ok(()),
                Ok(Err(e)) => Err(e.to_string()),
                Err(e) => Err(e.to_string()),
            };
            let why = ended.clone().err().unwrap_or("it stopped".to_owned());
            let _ = events.send(Event::ServerEnded(format!("the {what} failed: {why}")));
            ended
        });
        Self { what, stop, task }
    }

    /// Stops the server and waits for it, at most [`SERVER_STOP`].
    fn stop(self, rt: &Runtime) {
        let what = self.what;
        let _ = self.stop.send(());
        match rt.block_on(async { tokio::time::timeout(SERVER_STOP, self.task).await }) {
            Ok(Ok(Ok(()))) => {}
            Ok(Ok(Err(e))) => warn!("the {what} ended with an error: {e}"),
            Ok(Err(e)) => warn!("the {what} task failed: {e}"),
            Err(_) => warn!("the {what} did not stop within {} s", SERVER_STOP.as_secs()),
        }
    }
}

/// The query engine as the servers (HTTP and Postgres protocol) use it:
/// it counts the queries for the status, and at shutdown
/// [`Queries::stop`] cancels the running queries and refuses new ones, so
/// the servers drain at once instead of after `query.timeout_s`.
struct Queries {
    /// `None` with `--query-only` on a lake that cannot be read: every
    /// query fails with [`NO_TABLES`].
    engine: Option<Arc<QueryEngine>>,
    max_sql_bytes: usize,
    /// Says when the data of a result was read.
    probe: IngestProbe,
    running: Mutex<(bool, u64, HashMap<u64, CancelToken>)>,
    counters: QueryCounters,
}

impl Queries {
    fn stop(&self) {
        let mut running = self.running.lock().unwrap_or_else(|e| e.into_inner());
        running.0 = true;
        for token in running.2.values() {
            token.cancel();
        }
    }
}

impl Queries {
    /// Runs one statement, counted by outcome unless `count` is false (a
    /// Postgres protocol describe: tracked for running and cancellation,
    /// but not a query of its own).
    fn run_counted(
        &self,
        sql: &str,
        cancel: &CancelToken,
        count: bool,
    ) -> Result<QueryResult, QueryError> {
        let started = Instant::now();
        let id = {
            let mut running = self.running.lock().unwrap_or_else(|e| e.into_inner());
            if running.0 {
                drop(running);
                if count {
                    self.counters.record(5, started.elapsed());
                }
                return Err(QueryError::Cancelled);
            }
            running.1 += 1;
            let id = running.1;
            running.2.insert(id, cancel.clone());
            id
        };
        // Taken before the query sees the lake: a read settles only once
        // its changes are committed, so the query sees at least as much.
        let read = self.probe.read_times();
        let out = match &self.engine {
            Some(engine) => engine.run(sql, cancel),
            None => Err(QueryError::Failed(NO_TABLES.to_owned())),
        };
        let out = out.map(|mut r| {
            if !r.sources.is_empty() {
                r.as_of = Some(AsOf::new(read.of(&r.sources)));
            }
            r
        });
        let outcome = match &out {
            Ok(_) => 0,
            Err(QueryError::Rejected(_)) => 1,
            Err(QueryError::Failed(_)) => 2,
            Err(QueryError::TimedOut) => 3,
            Err(QueryError::Busy) => 4,
            Err(QueryError::Cancelled) => 5,
        };
        if count {
            self.counters.record(outcome, started.elapsed());
        }
        let mut running = self.running.lock().unwrap_or_else(|e| e.into_inner());
        running.2.remove(&id);
        out
    }
}

impl QueryLoad for Queries {
    fn running(&self) -> u64 {
        let running = self.running.lock().unwrap_or_else(|e| e.into_inner());
        running.2.len() as u64
    }

    fn counters(&self) -> &QueryCounters {
        &self.counters
    }

    fn duckdb_memory(&self) -> Option<Vec<(String, i64)>> {
        self.engine
            .as_ref()
            .and_then(|e| e.memory())
            .and_then(Result::ok)
    }
}

impl PgQueries for Queries {
    fn run(&self, sql: &str, cancel: &CancelToken) -> Result<QueryResult, QueryError> {
        self.run_counted(sql, cancel, true)
    }

    fn describe(&self, sql: &str, cancel: &CancelToken) -> Result<QueryResult, QueryError> {
        self.run_counted(sql, cancel, false)
    }
}

impl QueryService for Queries {
    fn run(&self, sql: &str, cancel: &CancelToken) -> Result<QueryResult, QueryError> {
        self.run_counted(sql, cancel, true)
    }

    fn max_sql_bytes(&self) -> usize {
        self.max_sql_bytes
    }
}

/// Opens the query engine over the lake, with the ingest buffer as the
/// changes not committed yet.
fn open_query(
    prepared: PreparedQuery,
    buffer: Arc<Buffer>,
    probe: IngestProbe,
    config: &Config,
) -> Result<Arc<Queries>> {
    let engine = QueryEngine::open_prepared(prepared, &config.lake, &config.query, buffer)?;
    Ok(new_queries(Some(engine), probe, config))
}

fn new_queries(engine: Option<QueryEngine>, probe: IngestProbe, config: &Config) -> Arc<Queries> {
    Arc::new(Queries {
        engine: engine.map(Arc::new),
        max_sql_bytes: config.query.max_sql_bytes,
        probe,
        running: Mutex::new((false, 0, HashMap::new())),
        counters: QueryCounters::default(),
    })
}

/// What the servers need of the ingest, before it runs.
struct Parts {
    buffer: Arc<Buffer>,
    endpoints: Vec<PushEndpoint>,
    probe: IngestProbe,
    publish: Arc<OnceLock<PublishStatsReader>>,
    trigger: Arc<OnceLock<PublishHandle>>,
    /// `--query-only`: nothing syncs.
    query_only: bool,
}

/// The publisher as the HTTP server sees it, set once it runs.
struct Trigger(Arc<OnceLock<PublishHandle>>);

impl PublishTrigger for Trigger {
    fn trigger(&self) -> Option<bool> {
        self.0.get().map(PublishHandle::trigger)
    }
}

/// Starts the HTTP server. It always listens, with or without push
/// sources.
fn start_http(
    rt: &Runtime,
    config: &Config,
    parts: &Parts,
    query: Option<Arc<Queries>>,
    events: mpsc::Sender<Event>,
) -> Result<Server> {
    let server = &config.server;
    let listen = server.listen.clone();
    let listener = rt
        .block_on(tokio::net::TcpListener::bind(&listen))
        .map_err(|e| ConfigError::Parse(format!("server.listen {listen}: cannot listen: {e}")))?;
    let addr = listener
        .local_addr()
        .with_context(|| format!("reading the address bound for {listen}"))?;
    let status = server.admin_token.as_ref().map(|_| {
        Arc::new(LiveStatus::new(
            parts.probe.clone(),
            config,
            query.clone().map(|q| q as Arc<dyn QueryLoad>),
            parts.publish.clone(),
            parts.query_only,
        )) as Arc<dyn StatusService>
    });
    let buffer = parts.buffer.clone();
    let state = ServerState {
        endpoints: parts.endpoints.clone(),
        auth: Arc::new(StaticTokens::new(
            server.push_token.clone(),
            server.query_token.clone(),
            server.admin_token.clone(),
        )),
        load: Arc::new(move || (buffer.bytes(), buffer.max_bytes())),
        max_body_bytes: usize::try_from(server.max_body_bytes).unwrap_or(usize::MAX),
        retry_after: Duration::from_millis(config.ingest.commit_interval_ms.saturating_mul(2)),
        query: query.map(|q| q as Arc<dyn QueryService>),
        status,
        publish: config
            .iceberg
            .as_ref()
            .map(|_| Arc::new(Trigger(parts.trigger.clone())) as Arc<dyn PublishTrigger>),
        syncing_stopped: parts.query_only.then_some(QUERY_ONLY_RETRY),
    };
    let (stop, stopped) = oneshot::channel::<()>();
    let serving = herdlake_server::serve(listener, router(state), async {
        let _ = stopped.await;
    });
    let http = Server::spawn(rt, "HTTP server", stop, serving, events);
    info!("listening on {addr}");
    if server.admin_token.is_none() {
        info!("status disabled: no server.admin_token");
    }
    if server.query_token.is_none() {
        info!("query disabled: no server.query_token");
    }
    Ok(http)
}

/// Starts the Postgres protocol server on `server.pg_listen`; `None`
/// without queries.
fn start_pg(
    rt: &Runtime,
    config: &Config,
    query: Option<&Arc<Queries>>,
    events: mpsc::Sender<Event>,
) -> Result<Option<Server>> {
    let (Some(query), Some(token)) = (query, config.server.query_token.as_ref()) else {
        return Ok(None);
    };
    let listen = config.server.pg_listen.clone();
    let listener = rt
        .block_on(tokio::net::TcpListener::bind(&listen))
        .map_err(|e| {
            ConfigError::Parse(format!("server.pg_listen {listen}: cannot listen: {e}"))
        })?;
    let addr = listener
        .local_addr()
        .with_context(|| format!("reading the address bound for {listen}"))?;
    let (stop, stopped) = oneshot::channel::<()>();
    let serving = herdlake_query::pg::serve_pg(
        listener,
        query.clone() as Arc<dyn PgQueries>,
        token.clone(),
        async {
            let _ = stopped.await;
        },
    );
    let pg = Server::spawn(rt, "Postgres protocol server", stop, serving, events);
    info!("postgres protocol on {addr}");
    if !addr.ip().is_loopback() {
        warn!(
            "server.pg_listen {addr} is not a loopback address and the Postgres protocol has no TLS: \
             the query token and results cross the network in the clear; put it behind a TLS proxy"
        );
    }
    Ok(Some(pg))
}

/// The servers and the engine behind them.
struct Front {
    queries: Option<Arc<Queries>>,
    servers: Vec<Server>,
}

impl Front {
    /// Binds both ports. When the second fails, the first server is
    /// stopped again.
    fn start(
        rt: &Runtime,
        config: &Config,
        parts: &Parts,
        queries: Option<Arc<Queries>>,
        events: &mpsc::Sender<Event>,
    ) -> Result<Self> {
        let http = start_http(rt, config, parts, queries.clone(), events.clone())?;
        match start_pg(rt, config, queries.as_ref(), events.clone()) {
            Ok(pg) => Ok(Self {
                queries,
                servers: pg.into_iter().chain([http]).collect(),
            }),
            Err(e) => {
                http.stop(rt);
                Err(e)
            }
        }
    }

    /// Cancels the running queries and stops the servers.
    fn stop(self, rt: &Runtime) {
        if let Some(q) = &self.queries {
            q.stop();
        }
        for s in self.servers {
            s.stop(rt);
        }
    }
}

/// Sends SIGTERM and SIGINT as events from now on.
fn watch_signals(rt: &Runtime, events: mpsc::Sender<Event>) -> Result<()> {
    let _in_runtime = rt.enter();
    let mut term = signal(SignalKind::terminate()).context("listening for SIGTERM")?;
    let mut int = signal(SignalKind::interrupt()).context("listening for SIGINT")?;
    rt.spawn(async move {
        loop {
            let name = tokio::select! {
                _ = term.recv() => "SIGTERM",
                _ = int.recv() => "SIGINT",
            };
            if events.send(Event::Signal(name)).is_err() {
                return;
            }
        }
    });
    Ok(())
}

/// Takes the writer lock and, at the same time, opens the query engine over
/// the lake as the last run left it. The engine is `Ok(None)` when queries
/// are off, and why it failed when the lake cannot be read (yet, as before
/// its first start, or at all).
fn open_first(
    config: &Config,
    buffer: Arc<Buffer>,
    probe: IngestProbe,
) -> Result<(LockGuard, Result<Option<Arc<Queries>>>)> {
    std::thread::scope(|s| {
        let guard = s.spawn(|| lock(&config.lake.catalog, &config.workspace_id));
        // Prepared before anything opens the lake: it checks the extension
        // signatures for the whole process.
        let prepared = config
            .server
            .query_token
            .as_ref()
            .map(|_| QueryEngine::prepare(&config.lake));
        let queries = match prepared {
            Some(Ok(p)) => Ok(Some(open_query(p, buffer, probe, config))),
            Some(Err(e)) => Err(e),
            None => Ok(None),
        };
        // First, whatever else failed: another `serve` holding the lake has
        // an exit code of its own.
        let guard = guard
            .join()
            .unwrap_or_else(|_| Err(anyhow!("taking the writer lock panicked")))?;
        Ok((guard, queries?.transpose()))
    })
}

/// Runs until a signal or a fatal error; with `until_caught_up` (the
/// longest run) also until the ingest caught up, see
/// [`IngestHandle::behind`]. Every way ends with the same stop. With
/// `query_only` see [`serve_query_only`].
pub fn serve(
    config: &ConfigSource,
    until_caught_up: Option<Duration>,
    query_only: bool,
) -> Result<()> {
    let began = Instant::now();
    let since = chrono::Utc::now();
    let mut config = herdlake_core::load_config(config)?;
    // The publisher's connections come off the top: the rest is shared as
    // without it.
    if let Some(ice) = &config.iceberg
        && let Some(cap) = config.lake.catalog_max_connections.as_mut()
    {
        *cap -= ice.catalog_connections();
    }
    let prepared = Ingest::prepare(&config);
    let parts = Parts {
        buffer: prepared.buffer(),
        endpoints: prepared.push_endpoints(),
        probe: prepared.probe(),
        publish: Arc::default(),
        trigger: Arc::default(),
        query_only,
    };
    let (guard, opened) = open_first(&config, parts.buffer.clone(), parts.probe.clone())?;
    if query_only {
        return serve_query_only(&config, &parts, guard, opened);
    }
    let queries = opened.unwrap_or_else(|e| {
        debug!("queries wait for the ingest: {e:#}");
        None
    });

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(SERVER_THREADS)
        .enable_all()
        .thread_name("herdlake-serve")
        .build()
        .context("starting the server runtime")?;
    let (events, inbox) = mpsc::channel();
    // From here on a signal stops the servers and the ingest in order.
    watch_signals(&rt, events.clone())?;
    // The lake is ours. Queries need not wait for the ingest, which takes
    // many more round trips to the catalog, unless the lake is new.
    let wait_for_lake = config.server.query_token.is_some() && queries.is_none();
    let mut front = match wait_for_lake {
        true => None,
        false => Some(Front::start(&rt, &config, &parts, queries, &events)?),
    };
    let cancel = Arc::new(AtomicBool::new(false));
    {
        let (config, cancel, events) = (config.clone(), cancel.clone(), events.clone());
        std::thread::Builder::new()
            .name("herdlake-start".to_owned())
            .spawn(move || {
                let started = std::panic::catch_unwind(AssertUnwindSafe(|| {
                    crate::retype::check_column_types(&config)?;
                    Ingest::start_with(config, prepared, guard, &cancel)
                }))
                .unwrap_or_else(|_| Err(anyhow!("starting the ingest panicked")));
                let _ = events.send(Event::Started(Box::new(started)));
            })
            .context("starting the ingest thread")?;
    }

    let mut handle: Option<IngestHandle> = None;
    let mut publish = None;
    let mut start_error = None;
    let stop = loop {
        match inbox.recv_timeout(Duration::from_millis(250)) {
            Ok(Event::Signal(s)) => break Stop::Signal(s),
            Ok(Event::ServerEnded(why)) => break Stop::Fatal(why),
            Ok(Event::Started(started)) => {
                let running = match *started {
                    Ok(running) => handle.insert(running),
                    Err(e) => {
                        start_error = Some(e);
                        break Stop::Fatal(String::new());
                    }
                };
                if front.is_none() {
                    let opened = QueryEngine::prepare(&config.lake)
                        .and_then(|p| open_query(p, running.buffer(), parts.probe.clone(), &config))
                        .and_then(|q| Front::start(&rt, &config, &parts, Some(q), &events));
                    match opened {
                        Ok(f) => front = Some(f),
                        Err(e) => {
                            start_error = Some(e);
                            break Stop::Fatal(String::new());
                        }
                    }
                }
                publish = PublishLoop::start(&config);
                if let Some(p) = &publish {
                    let _ = parts.publish.set(p.stats_reader());
                    let _ = parts.trigger.set(p.handle());
                }
                info!("herdlake is serving");
            }
            Err(RecvTimeoutError::Timeout) => {
                if let Some(f) = handle.as_ref().and_then(IngestHandle::fatal) {
                    break Stop::Fatal(f);
                }
                if let Some(max) = until_caught_up {
                    let behind = match &handle {
                        Some(h) => h.behind(since),
                        None => vec!["the ingest (still starting)".to_owned()],
                    };
                    if behind.is_empty() {
                        break Stop::CaughtUp;
                    }
                    if began.elapsed() >= max {
                        break Stop::OutOfTime(behind.join(", "));
                    }
                }
            }
            Err(RecvTimeoutError::Disconnected) => {
                break Stop::Fatal("the server runtime ended".to_owned());
            }
        }
    };
    match &stop {
        Stop::Signal(s) => info!(signal = s, "shutting down"),
        Stop::CaughtUp => info!(secs = began.elapsed().as_secs(), "caught up; shutting down"),
        Stop::OutOfTime(behind) => {
            info!(behind = %behind, "--max-run-s passed, not caught up; shutting down")
        }
        Stop::Fatal(_) => {}
    }
    cancel.store(true, Ordering::SeqCst);
    // Held and new SDK requests get 503 (the SDK retries after the
    // restart) and running queries are cancelled, so the servers can
    // drain before the ingest stops. The Postgres protocol server cancels
    // its own queries and closes its connections when stopped.
    for e in &parts.endpoints {
        e.hub.close();
    }
    if let Some(f) = front {
        f.stop(&rt);
    }
    // A publish pass reads the lake; let it end before the ingest stops.
    if let Some(p) = publish {
        p.stop();
    }
    // An ingest still starting stops at its next step; a finished start is
    // shut down like any other.
    if handle.is_none() && start_error.is_none() {
        while let Ok(event) = inbox.recv() {
            if let Event::Started(started) = event {
                match *started {
                    Ok(running) => handle = Some(running),
                    Err(e) if e.is::<StartCancelled>() => info!("stopped"),
                    Err(e) => start_error = Some(e),
                }
                break;
            }
        }
    }
    let done = handle.map_or(Ok(()), IngestHandle::shutdown);
    rt.shutdown_timeout(Duration::from_secs(1));
    if let Some(e) = start_error {
        if let Err(stop) = done {
            warn!("stopping after the start failed: {stop:#}");
        }
        return Err(e);
    }
    match stop {
        Stop::Fatal(f) => bail!("{f}"),
        Stop::OutOfTime(behind) => {
            done?;
            Err(NotCaughtUp(behind).into())
        }
        _ => done,
    }
}

/// `serve --query-only`: the servers over the lake as it is, until a
/// signal or a server fails. The ingest and the publisher never start; the
/// writer lock is held all the same, so it never runs beside a syncing
/// `serve`. A new lake (no DuckLake catalog yet) is not created: its
/// queries fail with [`NO_TABLES`]. Any other failure to open the lake ends
/// the run with its cause (exit code 1): nothing in this mode would open it
/// later, and the next start (the next query wakes one) tries again, where
/// answering [`NO_TABLES`] would hide data that is there.
fn serve_query_only(
    config: &Config,
    parts: &Parts,
    guard: LockGuard,
    opened: Result<Option<Arc<Queries>>>,
) -> Result<()> {
    let queries = match opened {
        Ok(q) => q,
        Err(e) => {
            let exists = herdlake_lake::lake_exists(&config.lake.catalog)
                .context("checking whether the lake exists")?;
            if exists {
                return Err(e.context("opening the query engine over the lake"));
            }
            warn!("the lake has no catalog yet: queries answer \"{NO_TABLES}\" ({e:#})");
            Some(new_queries(None, parts.probe.clone(), config))
        }
    };
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(SERVER_THREADS)
        .enable_all()
        .thread_name("herdlake-serve")
        .build()
        .context("starting the server runtime")?;
    let (events, inbox) = mpsc::channel();
    watch_signals(&rt, events.clone())?;
    let front = Front::start(&rt, config, parts, queries, &events)?;
    info!("herdlake is serving queries only: syncing is stopped");
    let stop = loop {
        match inbox.recv() {
            Ok(Event::Signal(s)) => break Stop::Signal(s),
            Ok(Event::ServerEnded(why)) => break Stop::Fatal(why),
            Ok(Event::Started(_)) => {}
            Err(_) => break Stop::Fatal("the server runtime ended".to_owned()),
        }
    };
    if let Stop::Signal(s) = &stop {
        info!(signal = s, "shutting down");
    }
    for e in &parts.endpoints {
        e.hub.close();
    }
    front.stop(&rt);
    rt.shutdown_timeout(Duration::from_secs(1));
    drop(guard);
    match stop {
        Stop::Fatal(f) => bail!("{f}"),
        _ => Ok(()),
    }
}
