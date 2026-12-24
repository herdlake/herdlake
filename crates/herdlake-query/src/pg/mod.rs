//! The Postgres wire protocol in front of the query engine, so psql and BI
//! tools (Metabase, Grafana) can connect and query.
//!
//! - Authentication: SCRAM-SHA-256 with the query token as the password
//!   ([`auth`]). No TLS: put the server behind a TLS proxy when it listens
//!   beyond loopback.
//! - Statements: session statements and `SHOW` are answered here
//!   ([`compat`]); everything else runs through [`QueryEngine::run`], one
//!   statement at a time, so every limit and check of the engine applies.
//! - Extended protocol: parameters are filled into the SQL text as typed
//!   literals; a statement is described by running it with no rows
//!   (`LIMIT 0`) through the engine.
//! - Errors: a refused statement is SQLSTATE 42000, an execution error
//!   XX000, timeout and cancellation 57014, a full engine 53300, and a
//!   result over `query.max_rows` 54000 after its first `max_rows` rows.
//!   Errors never end the connection.
//! - A CancelRequest interrupts the query of its connection.

mod auth;
mod compat;
mod types;

use std::collections::HashMap;
use std::fmt::Debug;
use std::future::Future;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use bytes::{BufMut, Bytes, BytesMut};
use futures::sink::{Sink, SinkExt};
use futures::stream::{self, StreamExt};
use pgwire::api::auth::StartupHandler;
use pgwire::api::cancel::CancelHandler;
use pgwire::api::portal::{Format, Portal, PortalExecutionState};
use pgwire::api::query::{ExtendedQueryHandler, SimpleQueryHandler, send_execution_response};
use pgwire::api::results::{
    DescribePortalResponse, DescribeStatementResponse, FieldFormat, FieldInfo, QueryResponse,
    Response, Tag,
};
use pgwire::api::stmt::{QueryParser, StoredStatement};
use pgwire::api::store::{Entry, PortalStore};
use pgwire::api::{
    ClientInfo, ClientPortalStore, DEFAULT_NAME, PgWireConnectionState, PgWireServerHandlers, Type,
};
use pgwire::error::{ErrorInfo, PgWireError, PgWireResult};
use pgwire::messages::PgWireBackendMessage;
use pgwire::messages::cancel::CancelRequest;
use pgwire::messages::data::DataRow;
use pgwire::messages::extendedquery::{Execute, PortalSuspended};
use pgwire::messages::response::EmptyQueryResponse;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore};
use tokio::task::JoinSet;
use tracing::{debug, warn};

use crate::{CancelToken, QueryEngine, QueryError, QueryResult};
use compat::{Statement, Txn};

/// Most connections open at once, authenticated or not. A fixed number:
/// far above what BI pools use at `query.max_concurrency` running queries,
/// low enough that open sockets cannot exhaust the process. Further
/// connections get SQLSTATE 53300 and are closed.
pub const MAX_CONNECTIONS: usize = 64;

/// Time a connection has to authenticate.
const STARTUP_TIMEOUT: Duration = Duration::from_secs(10);

/// Most parameters a statement may have, as in Postgres.
const MAX_PARAMETERS: usize = 65_535;

/// Time a refused connection gets to send its startup packet, and the most
/// refusals answered at once (more are just closed).
const REFUSE_WAIT: Duration = Duration::from_secs(2);
const MAX_REFUSING: usize = 64;

/// Longest wait at shutdown for interrupted queries to return.
const STOP_WAIT: Duration = Duration::from_secs(10);

/// What runs the statements of the Postgres protocol: the
/// [`QueryEngine`], or a wrapper of it that counts or stops queries.
pub trait PgQueries: Send + Sync + 'static {
    /// [`QueryEngine::run`]; blocks.
    fn run(&self, sql: &str, cancel: &CancelToken) -> Result<QueryResult, QueryError>;

    /// Runs the `LIMIT 0` form of a statement to describe its result
    /// columns (extended protocol): an engine call like [`PgQueries::run`],
    /// but not a query of its own, so wrappers that count queries leave
    /// it out.
    fn describe(&self, sql: &str, cancel: &CancelToken) -> Result<QueryResult, QueryError> {
        self.run(sql, cancel)
    }
}

impl PgQueries for QueryEngine {
    fn run(&self, sql: &str, cancel: &CancelToken) -> Result<QueryResult, QueryError> {
        QueryEngine::run(self, sql, cancel)
    }
}

/// Serves the Postgres protocol on `listener` until `shutdown` completes.
/// Then it stops accepting, cancels the running queries, closes every
/// connection and returns once the queries have stopped. `token` is the
/// password; it never appears in logs or messages.
pub async fn serve_pg(
    listener: TcpListener,
    engine: Arc<dyn PgQueries>,
    token: String,
    shutdown: impl Future<Output = ()>,
) -> std::io::Result<()> {
    let shared = Arc::new(Shared {
        engine,
        running: Mutex::new(Running::default()),
    });
    let handlers = Arc::new(Handlers {
        startup: Arc::new(auth::startup_handler(&token)),
        queries: Arc::new(Queries {
            shared: shared.clone(),
        }),
        cancel: Arc::new(Cancels {
            shared: shared.clone(),
        }),
    });
    drop(token);
    let mut connections = JoinSet::new();
    let slots = Arc::new(Semaphore::new(MAX_CONNECTIONS));
    let refusals = Arc::new(Semaphore::new(MAX_REFUSING));
    tokio::pin!(shutdown);
    loop {
        tokio::select! {
            _ = &mut shutdown => break,
            accepted = listener.accept() => match accepted {
                Ok((socket, _)) => {
                    let _ = socket.set_nodelay(true);
                    match slots.clone().try_acquire_owned() {
                        Ok(slot) => {
                            connections.spawn(connection(socket, handlers.clone(), slot));
                        }
                        Err(_) => {
                            if let Ok(r) = refusals.clone().try_acquire_owned() {
                                connections.spawn(refuse(socket, shared.clone(), r));
                            }
                        }
                    }
                }
                Err(e) => {
                    // Out of descriptors and the like: wait, do not spin.
                    warn!("postgres protocol: accepting a connection failed: {e}");
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            },
            Some(_) = connections.join_next(), if !connections.is_empty() => {}
        }
    }
    drop(listener);
    shared.close();
    connections.shutdown().await;
    shared.wait_idle(STOP_WAIT).await;
    Ok(())
}

/// Serves one connection, holding one of the [`MAX_CONNECTIONS`] slots;
/// closes it unless it authenticates within [`STARTUP_TIMEOUT`].
async fn connection(socket: TcpStream, handlers: Arc<Handlers>, _slot: OwnedSemaphorePermit) {
    let started = Arc::new(Notify::new());
    let conn = pgwire::tokio::process_socket(
        socket,
        None,
        Connection {
            handlers,
            started: started.clone(),
        },
    );
    tokio::pin!(conn);
    let in_time = tokio::select! {
        ended = &mut conn => {
            if let Err(e) = ended {
                debug!("postgres connection ended: {e}");
            }
            return;
        }
        started = tokio::time::timeout(STARTUP_TIMEOUT, started.notified()) => started.is_ok(),
    };
    if !in_time {
        debug!("postgres connection closed: no authentication within the startup timeout");
        return;
    }
    if let Err(e) = conn.await {
        debug!("postgres connection ended: {e}");
    }
}

/// Answers a connection over [`MAX_CONNECTIONS`]: a cancel request is
/// still carried out (it is how a client stops a query on a full server);
/// anything else gets FATAL 53300 and the connection is closed.
async fn refuse(mut socket: TcpStream, shared: Arc<Shared>, _slot: OwnedSemaphorePermit) {
    const SSL_REQUEST: i32 = 80_877_103;
    const GSS_REQUEST: i32 = 80_877_104;
    const CANCEL_REQUEST: i32 = 80_877_102;
    let answered = async {
        loop {
            let mut len = [0u8; 4];
            socket.read_exact(&mut len).await?;
            let len = i32::from_be_bytes(len);
            if !(8..=10_000).contains(&len) {
                return Ok(());
            }
            let mut body = vec![0u8; len as usize - 4];
            socket.read_exact(&mut body).await?;
            match i32::from_be_bytes([body[0], body[1], body[2], body[3]]) {
                SSL_REQUEST | GSS_REQUEST => socket.write_all(b"N").await?,
                CANCEL_REQUEST => {
                    if body.len() >= 12 {
                        let pid = i32::from_be_bytes([body[4], body[5], body[6], body[7]]);
                        shared.cancel(&(pid, Bytes::copy_from_slice(&body[8..])));
                    }
                    return Ok(());
                }
                _ => {
                    let mut fields = Vec::new();
                    for (tag, value) in [
                        (b'S', "FATAL"),
                        (b'V', "FATAL"),
                        (b'C', "53300"),
                        (b'M', "sorry, too many clients already"),
                    ] {
                        fields.push(tag);
                        fields.extend_from_slice(value.as_bytes());
                        fields.push(0);
                    }
                    fields.push(0);
                    let mut message = vec![b'E'];
                    message.extend_from_slice(&(fields.len() as i32 + 4).to_be_bytes());
                    message.extend_from_slice(&fields);
                    socket.write_all(&message).await?;
                    socket.flush().await?;
                    return Ok::<(), std::io::Error>(());
                }
            }
        }
    };
    let _ = tokio::time::timeout(REFUSE_WAIT, answered).await;
}

/// A connection's identity for cancel requests: its process id and secret
/// key.
type ConnKey = (i32, Bytes);

fn conn_key<C: ClientInfo>(client: &C) -> ConnKey {
    let (pid, key) = client.pid_and_secret_key();
    (pid, key.to_bytes())
}

#[derive(Default)]
struct Running {
    closed: bool,
    next: u64,
    queries: HashMap<u64, (ConnKey, CancelToken)>,
    /// Engine calls not returned yet, cancelled or not.
    in_flight: usize,
}

struct Shared {
    engine: Arc<dyn PgQueries>,
    running: Mutex<Running>,
}

impl Shared {
    fn lock(&self) -> std::sync::MutexGuard<'_, Running> {
        self.running.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn close(&self) {
        let mut r = self.lock();
        r.closed = true;
        for (_, token) in r.queries.values() {
            token.cancel();
        }
    }

    fn cancel(&self, key: &ConnKey) {
        for (k, token) in self.lock().queries.values() {
            if k == key {
                token.cancel();
            }
        }
    }

    async fn wait_idle(&self, limit: Duration) {
        let deadline = Instant::now() + limit;
        while self.lock().in_flight > 0 {
            if Instant::now() >= deadline {
                warn!("postgres protocol: queries still running at shutdown");
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    /// Runs `sql` on the engine for connection `key`, cancellable by its
    /// cancel requests, by shutdown, and by dropping the future.
    /// `describe`: a `LIMIT 0` run for Describe ([`PgQueries::describe`]).
    async fn run(
        self: &Arc<Self>,
        key: ConnKey,
        sql: String,
        describe: bool,
    ) -> Result<QueryResult, QueryError> {
        let token = CancelToken::new();
        let id = {
            let mut r = self.lock();
            if r.closed {
                return Err(QueryError::Cancelled);
            }
            r.next += 1;
            let id = r.next;
            r.queries.insert(id, (key, token.clone()));
            r.in_flight += 1;
            id
        };
        let mut registered = Registered {
            shared: self.clone(),
            id,
            token: token.clone(),
            done: false,
        };
        let in_flight = InFlight(self.clone());
        let engine = self.engine.clone();
        let joined = tokio::task::spawn_blocking(move || {
            let _in_flight = in_flight;
            if describe {
                engine.describe(&sql, &token)
            } else {
                engine.run(&sql, &token)
            }
        })
        .await;
        registered.done = true;
        let result =
            joined.unwrap_or_else(|_| Err(QueryError::Failed("the query task failed".to_owned())));
        if let Err(e @ (QueryError::Rejected(_) | QueryError::Failed(_))) = &result {
            // The error may quote stored values: never above debug. No SQL
            // here: `sql` has the bound parameter values substituted in;
            // the text as the client sent it was logged at Parse or at the
            // simple query.
            debug!("postgres protocol: statement did not run: {e}");
        }
        result
    }
}

/// A query in [`Running::queries`]; removed when dropped, and cancelled if
/// dropped before the engine returned (the connection went away).
struct Registered {
    shared: Arc<Shared>,
    id: u64,
    token: CancelToken,
    done: bool,
}

impl Drop for Registered {
    fn drop(&mut self) {
        if !self.done {
            self.token.cancel();
        }
        self.shared.lock().queries.remove(&self.id);
    }
}

struct InFlight(Arc<Shared>);

impl Drop for InFlight {
    fn drop(&mut self) {
        self.0.lock().in_flight -= 1;
    }
}

/// An error for the client, boxed: [`ErrorInfo`] is large.
type Error = Box<ErrorInfo>;

fn error(code: &str, message: impl Into<String>) -> Error {
    Box::new(ErrorInfo::new(
        "ERROR".to_owned(),
        code.to_owned(),
        message.into(),
    ))
}

fn query_error(e: QueryError) -> Error {
    match e {
        QueryError::Rejected(m) => error("42000", format!("query rejected: {m}")),
        QueryError::Failed(m) => {
            // May quote stored values: never above debug.
            debug!("postgres protocol: query failed: {m}");
            error("XX000", format!("query failed: {m}"))
        }
        QueryError::TimedOut => error("57014", "canceling statement due to statement timeout"),
        QueryError::Cancelled => error("57014", "canceling statement due to user request"),
        QueryError::Busy => error("53300", "too many queries running (query.max_concurrency)"),
    }
}

fn row_limit_error() -> Error {
    error("54000", "result exceeds query.max_rows")
}

fn user_error(e: Error) -> PgWireError {
    PgWireError::UserError(e)
}

/// The format of result column or parameter `idx`; text when the client
/// sent fewer codes than columns.
fn format_of(format: &Format, idx: usize) -> FieldFormat {
    match format {
        Format::UnifiedText => FieldFormat::Text,
        Format::UnifiedBinary => FieldFormat::Binary,
        Format::Individual(v) => v
            .get(idx)
            .map_or(FieldFormat::Text, |c| FieldFormat::from(*c)),
    }
}

/// A one-row, one-text-column result.
fn single_text(name: &str, value: &str, format: FieldFormat) -> QueryResponse {
    let fields = Arc::new(vec![text_field(name, format)]);
    let mut buf = BytesMut::new();
    buf.put_i32(value.len() as i32);
    buf.put_slice(value.as_bytes());
    let row = DataRow::new(buf, 1);
    QueryResponse::new(fields, stream::iter(vec![Ok(row)]))
}

fn text_field(name: &str, format: FieldFormat) -> FieldInfo {
    FieldInfo::new(name.to_owned(), None, None, Type::TEXT, format)
}

/// A prepared statement of the extended protocol.
#[derive(Debug, Clone)]
pub(crate) struct Prepared {
    statement: Statement,
    /// The type of each parameter: from the client, else from a cast in
    /// the SQL, else text.
    params: Vec<Type>,
}

impl Prepared {
    /// The SQL with parameters filled in from `values`; `None` values fill
    /// in typed NULLs (to describe the statement).
    fn sql(&self, sql: &str, values: Option<&Portal<Prepared>>) -> Result<String, Error> {
        if let Some(portal) = values
            && portal.parameters.len() != self.params.len()
        {
            return Err(error(
                "08P01",
                format!(
                    "bind message supplies {} parameters, but prepared statement requires {}",
                    portal.parameters.len(),
                    self.params.len()
                ),
            ));
        }
        let mut bad = None;
        let out = compat::substitute(sql, |n| {
            let Some((i, t)) = n
                .checked_sub(1)
                .and_then(|i| Some((i, self.params.get(i)?)))
            else {
                bad = Some(error("08P01", format!("there is no parameter ${n}")));
                return String::new();
            };
            match values {
                None => types::null_literal(t),
                Some(portal) => {
                    let value = portal.parameters.get(i).and_then(|v| v.as_deref());
                    let binary = format_of(&portal.parameter_format, i) == FieldFormat::Binary;
                    match types::literal(n, t, value, binary) {
                        Ok(l) => l,
                        Err(e) => {
                            bad = Some(error("22P02", e.0));
                            String::new()
                        }
                    }
                }
            }
        });
        match bad {
            Some(e) => Err(e),
            None => Ok(out),
        }
    }
}

struct Queries {
    shared: Arc<Shared>,
}

impl Queries {
    /// Runs a query and returns its rows in the formats `format` gives.
    async fn query(
        &self,
        key: ConnKey,
        sql: String,
        format: impl Fn(usize) -> FieldFormat,
    ) -> Result<QueryResponse, Error> {
        let result = self
            .shared
            .run(key, sql, false)
            .await
            .map_err(query_error)?;
        let fields = Arc::new(types::fields(&result.schema, format));
        let end = result.truncated.then(row_limit_error);
        let rows = types::Rows::new(result.batches, fields.clone(), end);
        Ok(QueryResponse::new(fields, stream::iter(rows)))
    }

    /// The result columns of `sql`, from a run with no rows.
    async fn describe(
        &self,
        key: ConnKey,
        sql: &str,
        format: impl Fn(usize) -> FieldFormat,
    ) -> Result<Vec<FieldInfo>, Error> {
        let result = self
            .shared
            .run(key, compat::describe_query(sql), true)
            .await
            .map_err(query_error)?;
        Ok(types::fields(&result.schema, format))
    }

    /// The response to one statement.
    async fn answer(
        &self,
        key: ConnKey,
        statement: &Statement,
        sql: Option<String>,
        format: impl Fn(usize) -> FieldFormat,
    ) -> Result<Response, Error> {
        Ok(match statement {
            Statement::Session { tag, txn } => {
                let tag = Tag::new(tag);
                match txn {
                    Txn::None => Response::Execution(tag),
                    Txn::Start => Response::TransactionStart(tag),
                    Txn::End => Response::TransactionEnd(tag),
                }
            }
            Statement::Show { name, value } => Response::Query(single_text(name, value, format(0))),
            Statement::Version => {
                Response::Query(single_text("version", compat::VERSION, format(0)))
            }
            Statement::Query(q) => {
                let sql = sql.unwrap_or_else(|| q.clone());
                Response::Query(self.query(key, sql, format).await?)
            }
        })
    }

    /// Describes the result of a prepared statement.
    async fn describe_fields(
        &self,
        key: ConnKey,
        prepared: &Prepared,
        portal: Option<&Portal<Prepared>>,
    ) -> Result<Vec<FieldInfo>, Error> {
        let format =
            |i: usize| portal.map_or(FieldFormat::Text, |p| format_of(&p.result_column_format, i));
        match &prepared.statement {
            Statement::Session { .. } => Ok(Vec::new()),
            Statement::Show { name, .. } => Ok(vec![text_field(name, format(0))]),
            Statement::Version => Ok(vec![text_field("version", format(0))]),
            Statement::Query(q) => {
                let sql = prepared.sql(q, portal)?;
                self.describe(key, &sql, format).await
            }
        }
    }
}

#[async_trait]
impl SimpleQueryHandler for Queries {
    async fn do_query<C>(&self, client: &mut C, query: &str) -> PgWireResult<Vec<Response>>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let key = conn_key(client);
        let mut out = Vec::new();
        for sql in compat::split(query) {
            debug!("postgres protocol: simple query: {sql}");
            let statement = compat::classify(&sql);
            match self
                .answer(key.clone(), &statement, None, |_| FieldFormat::Text)
                .await
            {
                Ok(r) => out.push(r),
                Err(e) => {
                    // Like Postgres, an error ends the rest of the string.
                    out.push(Response::Error(e));
                    break;
                }
            }
        }
        if out.is_empty() {
            out.push(Response::EmptyQuery);
        }
        Ok(out)
    }
}

/// Parses statements of the extended protocol.
struct Parser;

#[async_trait]
impl QueryParser for Parser {
    type Statement = Prepared;

    async fn parse_sql<C>(
        &self,
        _client: &C,
        sql: &str,
        types: &[Option<Type>],
    ) -> PgWireResult<Option<Prepared>>
    where
        C: ClientInfo + Unpin + Send + Sync,
    {
        let mut statements = compat::split(sql);
        if statements.len() > 1 {
            return Err(user_error(error(
                "42601",
                "cannot insert multiple commands into a prepared statement",
            )));
        }
        let Some(sql) = statements.pop() else {
            return Ok(None);
        };
        debug!("postgres protocol: parse: {sql}");
        let casts = compat::param_casts(&sql);
        let count = compat::param_count(&sql).max(types.len());
        if count > MAX_PARAMETERS {
            return Err(user_error(error(
                "54023",
                format!("too many parameters: at most {MAX_PARAMETERS}"),
            )));
        }
        let params = (1..=count)
            .map(|n| {
                types
                    .get(n - 1)
                    .cloned()
                    .flatten()
                    .filter(|t| *t != Type::UNKNOWN)
                    .or_else(|| {
                        casts
                            .iter()
                            .find(|(m, _)| *m == n)
                            .and_then(|(_, name)| types::type_of_name(name))
                    })
                    .unwrap_or(Type::TEXT)
            })
            .collect();
        Ok(Some(Prepared {
            statement: compat::classify(&sql),
            params,
        }))
    }

    fn get_parameter_types(&self, stmt: &Prepared) -> PgWireResult<Vec<Type>> {
        Ok(stmt.params.clone())
    }

    fn get_result_schema(
        &self,
        _stmt: &Prepared,
        _column_format: Option<&Format>,
    ) -> PgWireResult<Vec<FieldInfo>> {
        // Described by running the statement: see `do_describe_*`.
        Ok(Vec::new())
    }
}

#[async_trait]
impl ExtendedQueryHandler for Queries {
    type Statement = Prepared;
    type QueryParser = Parser;

    fn query_parser(&self) -> Arc<Parser> {
        Arc::new(Parser)
    }

    async fn do_describe_statement<C>(
        &self,
        client: &mut C,
        target: &StoredStatement<Prepared>,
    ) -> PgWireResult<DescribeStatementResponse>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore<Statement = Prepared>,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let prepared = &target.statement;
        let fields = self
            .describe_fields(conn_key(client), prepared, None)
            .await
            .map_err(user_error)?;
        Ok(DescribeStatementResponse::new(
            prepared.params.clone(),
            fields,
        ))
    }

    async fn do_describe_portal<C>(
        &self,
        client: &mut C,
        portal: &Portal<Prepared>,
    ) -> PgWireResult<DescribePortalResponse>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore<Statement = Prepared>,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let fields = self
            .describe_fields(conn_key(client), &portal.statement.statement, Some(portal))
            .await
            .map_err(user_error)?;
        Ok(DescribePortalResponse::new(fields))
    }

    async fn do_query<C>(
        &self,
        client: &mut C,
        portal: &Portal<Prepared>,
        _max_rows: usize,
    ) -> PgWireResult<Response>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore<Statement = Prepared>,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let prepared = &portal.statement.statement;
        let sql = match &prepared.statement {
            Statement::Query(q) => Some(prepared.sql(q, Some(portal)).map_err(user_error)?),
            _ => None,
        };
        let format = |i| format_of(&portal.result_column_format, i);
        self.answer(conn_key(client), &prepared.statement, sql, format)
            .await
            .map_err(user_error)
    }

    /// Like the default, but rows go to the client as they come: a result
    /// over `query.max_rows` sends its first rows, then the error.
    async fn on_execute<C>(&self, client: &mut C, message: Execute) -> PgWireResult<()>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore<Statement = Prepared>,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        if !matches!(client.state(), PgWireConnectionState::ReadyForQuery) {
            return Err(PgWireError::NotReadyForQuery);
        }
        let mut txn = client.transaction_status();
        client.set_state(PgWireConnectionState::QueryInProgress);
        let name = message.name.as_deref().unwrap_or(DEFAULT_NAME);
        let max_rows = usize::try_from(message.max_rows).unwrap_or(0);
        let portal = match client.portal_store().get_portal(name) {
            Some(Entry::Value(p)) => p,
            Some(Entry::Empty) => {
                client
                    .feed(PgWireBackendMessage::EmptyQueryResponse(
                        EmptyQueryResponse::new(),
                    ))
                    .await?;
                client.set_state(PgWireConnectionState::ReadyForQuery);
                return Ok(());
            }
            None => return Err(PgWireError::PortalNotFound(name.to_owned())),
        };
        let state = portal.state();
        let mut state = state.lock().await;
        if matches!(*state, PortalExecutionState::Initial) {
            match ExtendedQueryHandler::do_query(self, client, &portal, max_rows).await? {
                Response::Query(q) => *state = PortalExecutionState::Suspended(q),
                Response::Execution(tag) => {
                    send_execution_response(client, tag).await?;
                    *state = PortalExecutionState::Finished;
                }
                Response::TransactionStart(tag) => {
                    send_execution_response(client, tag).await?;
                    txn = txn.to_in_transaction_state();
                    *state = PortalExecutionState::Finished;
                }
                Response::TransactionEnd(tag) => {
                    send_execution_response(client, tag).await?;
                    txn = txn.to_idle_state();
                    *state = PortalExecutionState::Finished;
                }
                _ => *state = PortalExecutionState::Finished,
            }
            if !matches!(*state, PortalExecutionState::Suspended(_)) {
                client.set_state(PgWireConnectionState::ReadyForQuery);
                client.set_transaction_status(txn);
                return Ok(());
            }
        }
        let mut sent = 0usize;
        let mut suspended = false;
        let mut tag = "SELECT".to_owned();
        if let PortalExecutionState::Suspended(q) = &mut *state {
            tag = q.command_tag().to_owned();
            loop {
                if max_rows > 0 && sent >= max_rows {
                    suspended = true;
                    break;
                }
                match q.data_rows().next().await {
                    Some(Ok(row)) => {
                        client.feed(PgWireBackendMessage::DataRow(row)).await?;
                        sent += 1;
                    }
                    Some(Err(e)) => {
                        *state = PortalExecutionState::Finished;
                        return Err(e);
                    }
                    None => break,
                }
            }
        }
        if suspended {
            client
                .send(PgWireBackendMessage::PortalSuspended(PortalSuspended::new()))
                .await?;
        } else {
            *state = PortalExecutionState::Finished;
            client
                .send(PgWireBackendMessage::CommandComplete(
                    Tag::new(&tag).with_rows(sent).into(),
                ))
                .await?;
        }
        client.set_state(PgWireConnectionState::ReadyForQuery);
        client.set_transaction_status(txn);
        Ok(())
    }
}

/// Cancel requests: cancel the running query of the connection they name.
struct Cancels {
    shared: Arc<Shared>,
}

#[async_trait]
impl CancelHandler for Cancels {
    async fn on_cancel_request(&self, request: CancelRequest) {
        self.shared
            .cancel(&(request.pid, request.secret_key.to_bytes()));
    }
}

/// The handlers of one connection: the shared ones, with a startup handler
/// that reports a finished authentication.
struct Connection {
    handlers: Arc<Handlers>,
    started: Arc<Notify>,
}

impl PgWireServerHandlers for Connection {
    fn simple_query_handler(&self) -> Arc<impl SimpleQueryHandler> {
        self.handlers.queries.clone()
    }

    fn extended_query_handler(&self) -> Arc<impl ExtendedQueryHandler> {
        self.handlers.queries.clone()
    }

    fn startup_handler(&self) -> Arc<impl StartupHandler> {
        Arc::new(StartupWatch {
            inner: self.handlers.startup.clone(),
            started: self.started.clone(),
        })
    }

    fn cancel_handler(&self) -> Arc<impl CancelHandler> {
        self.handlers.cancel.clone()
    }
}

/// The SCRAM startup handler, telling the connection once it is ready for
/// queries.
struct StartupWatch {
    inner: Arc<pgwire::api::auth::sasl::SASLAuthStartupHandler<auth::Parameters>>,
    started: Arc<Notify>,
}

#[async_trait]
impl StartupHandler for StartupWatch {
    async fn on_startup<C>(
        &self,
        client: &mut C,
        message: pgwire::messages::PgWireFrontendMessage,
    ) -> PgWireResult<()>
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        self.inner.on_startup(client, message).await?;
        if matches!(client.state(), PgWireConnectionState::ReadyForQuery) {
            self.started.notify_one();
        }
        Ok(())
    }
}

struct Handlers {
    startup: Arc<pgwire::api::auth::sasl::SASLAuthStartupHandler<auth::Parameters>>,
    queries: Arc<Queries>,
    cancel: Arc<Cancels>,
}
