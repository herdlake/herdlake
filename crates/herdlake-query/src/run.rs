//! Running one query: a free slot, the statement check, the buffer copy,
//! then the query in its own transaction with a row limit, under a watch
//! that interrupts it on timeout or cancellation.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::{self, RecvTimeoutError};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use duckdb::{Connection, InterruptHandle};

use crate::sandbox::{check_statement, parse_query};
use crate::{CancelToken, QueryEngine, QueryError, QueryResult};

/// How often the watch looks at the clock and the cancel token, and how
/// often it repeats an interrupt until the query has stopped.
const TICK: Duration = Duration::from_millis(10);

/// How often a query starts over because the lake's schema changed under
/// its views.
const VIEW_TRIES: usize = 3;

/// What came of running the query in one transaction.
enum Attempt {
    Done(QueryResult),
    /// The views do not fit the lake snapshot of the transaction.
    Misfit(i64),
}

/// One of `max` running queries; frees its place when dropped.
struct Slot<'a>(&'a AtomicUsize);

impl<'a> Slot<'a> {
    fn take(running: &'a AtomicUsize, max: usize) -> Option<Self> {
        running
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |n| {
                (n < max.max(1)).then_some(n + 1)
            })
            .ok()
            .map(|_| Slot(running))
    }
}

impl Drop for Slot<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Stop {
    TimedOut,
    Cancelled,
}

impl From<Stop> for QueryError {
    fn from(s: Stop) -> Self {
        match s {
            Stop::TimedOut => QueryError::TimedOut,
            Stop::Cancelled => QueryError::Cancelled,
        }
    }
}

/// Interrupts the query on a connection once its deadline passes or its
/// token is cancelled. DuckDB forgets an interrupt that arrives between
/// statements, so the watch repeats it until the query is done.
struct Watch {
    stop: Arc<Mutex<Option<Stop>>>,
    done: Option<mpsc::Sender<()>>,
    thread: Option<JoinHandle<()>>,
}

impl Watch {
    /// `None` when no thread could be started.
    fn start(handle: Arc<InterruptHandle>, timeout: Duration, cancel: CancelToken) -> Option<Self> {
        let stop = Arc::new(Mutex::new(None));
        let (done, finished) = mpsc::channel::<()>();
        let deadline = Instant::now() + timeout;
        let seen = stop.clone();
        let thread = std::thread::Builder::new()
            .name("query-watch".to_owned())
            .spawn(move || {
                loop {
                    match finished.recv_timeout(TICK) {
                        Err(RecvTimeoutError::Timeout) => {}
                        _ => return,
                    }
                    let mut stop = seen.lock().unwrap_or_else(|e| e.into_inner());
                    if stop.is_none() {
                        if cancel.is_cancelled() {
                            *stop = Some(Stop::Cancelled);
                        } else if Instant::now() >= deadline {
                            *stop = Some(Stop::TimedOut);
                        }
                    }
                    if stop.is_some() {
                        handle.interrupt();
                    }
                }
            })
            .ok()?;
        Some(Self {
            stop,
            done: Some(done),
            thread: Some(thread),
        })
    }

    fn stopped(&self) -> Option<Stop> {
        *self.stop.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn check(&self) -> Result<(), QueryError> {
        match self.stopped() {
            Some(s) => Err(s.into()),
            None => Ok(()),
        }
    }

    /// Ends the watch; says whether it stopped the query.
    fn finish(mut self) -> Option<Stop> {
        self.end();
        self.stopped()
    }

    fn end(&mut self) {
        drop(self.done.take());
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
    }
}

impl Drop for Watch {
    fn drop(&mut self) {
        self.end();
    }
}

impl QueryEngine {
    /// Runs one read-only statement. Blocks; refuses at once with
    /// [`QueryError::Busy`] when `query.max_concurrency` queries run.
    pub fn run(&self, sql: &str, cancel: &CancelToken) -> Result<QueryResult, QueryError> {
        let _slot = Slot::take(&self.running, self.cfg.max_concurrency).ok_or(QueryError::Busy)?;
        if cancel.is_cancelled() {
            return Err(QueryError::Cancelled);
        }
        if sql.len() > self.cfg.max_sql_bytes {
            return Err(QueryError::Rejected(
                "the query is longer than query.max_sql_bytes".to_owned(),
            ));
        }
        let conn = self.connection()?;
        // Refuse what does not even parse as one SELECT before paying for a
        // refresh; the full check needs the refreshed views.
        let statement = parse_query(&conn, sql).map_err(QueryError::Rejected)?;
        let watch = Watch::start(
            conn.interrupt_handle(),
            Duration::from_secs(self.cfg.timeout_s),
            cancel.clone(),
        )
        .ok_or_else(|| self.failed("could not start the query timer"))?;
        let result = self.execute(&conn, sql, &statement, &watch);
        let stopped = watch.finish();
        match (result, stopped) {
            (Ok(r), _) => Ok(r),
            (Err(_), Some(stop)) => Err(stop.into()),
            (Err(e), None) => Err(e),
        }
    }

    fn execute(
        &self,
        conn: &Connection,
        sql: &str,
        statement: &serde_json::Value,
        watch: &Watch,
    ) -> Result<QueryResult, QueryError> {
        let mut misfit = None;
        for _ in 0..VIEW_TRIES {
            match self.attempt(conn, sql, statement, watch, misfit, false)? {
                Attempt::Done(r) => return Ok(r),
                Attempt::Misfit(snapshot) => misfit = Some(snapshot),
            }
        }
        // The schema keeps changing: views a moment old still serve.
        match self.attempt(conn, sql, statement, watch, misfit, true)? {
            Attempt::Done(r) => Ok(r),
            Attempt::Misfit(_) => Err(self.failed("the lake's schema keeps changing")),
        }
    }

    /// Refreshes the buffer copy (and the views, after a `misfit`) and runs
    /// the query, unless its transaction finds the views out of date and
    /// not `anyway`.
    fn attempt(
        &self,
        conn: &Connection,
        sql: &str,
        statement: &serde_json::Value,
        watch: &Watch,
        misfit: Option<i64>,
        anyway: bool,
    ) -> Result<Attempt, QueryError> {
        self.refresher
            .refresh(&*self.pending, misfit)
            .map_err(|e| self.failed(&format!("refreshing the buffer copy failed: {e:#}")))?;
        watch.check()?;
        #[cfg(feature = "test-hooks")]
        {
            let hook = self
                .before_begin
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .take();
            if let Some(hook) = hook {
                hook();
            }
        }
        let fail = |e: duckdb::Error| self.failed(&e.to_string());
        conn.execute_batch("BEGIN TRANSACTION").map_err(fail)?;
        let out = self.in_transaction(conn, sql, statement, anyway);
        match out {
            Ok(Attempt::Done(r)) => {
                conn.execute_batch("COMMIT").map_err(fail)?;
                Ok(Attempt::Done(r))
            }
            Ok(misfit) => {
                let _ = conn.execute_batch("ROLLBACK");
                Ok(misfit)
            }
            Err(e) => {
                let _ = conn.execute_batch("ROLLBACK");
                Err(e)
            }
        }
    }

    fn in_transaction(
        &self,
        conn: &Connection,
        sql: &str,
        statement: &serde_json::Value,
        anyway: bool,
    ) -> Result<Attempt, QueryError> {
        let fail = |e: duckdb::Error| self.failed(&e.to_string());
        // Fix the transaction's view of the buffer copies before the query
        // reads the lake: the copy it sees is then older than its lake
        // snapshot, and the read positions in that snapshot drop the
        // changes the copy shares with the lake.
        // The first read of the lake then tells whether the views fit.
        let misfit = self
            .refresher
            .misfit(conn)
            .map_err(|e| self.failed(&format!("{e:#}")))?;
        if let Some(snapshot) = misfit
            && !anyway
        {
            return Ok(Attempt::Misfit(snapshot));
        }
        // The check reads the views this transaction will bind, on the
        // same connection: DuckDB's catalog is versioned per transaction,
        // so a rebuild after this point cannot take a checked name away.
        // It also runs after the refresh, so a new source is known.
        let sources = check_statement(conn, statement).map_err(|e| self.check_error(e))?;
        let mut stmt = conn.prepare(sql).map_err(fail)?;
        let mut stream = stmt.stream_arrow([]).map_err(fail)?;
        let schema = stream.get_schema();
        let max = self.cfg.max_rows;
        let (mut batches, mut total, mut truncated) = (Vec::new(), 0usize, false);
        for batch in stream.by_ref() {
            let batch = batch.map_err(fail)?;
            let n = batch.num_rows();
            if n == 0 {
                continue;
            }
            if total == max {
                truncated = true;
                break;
            }
            let take = n.min(max - total);
            batches.push(if take < n {
                batch.slice(0, take)
            } else {
                batch
            });
            total += take;
            if take < n {
                truncated = true;
                break;
            }
        }
        Ok(Attempt::Done(QueryResult {
            schema,
            batches,
            truncated,
            sources,
            as_of: None,
        }))
    }
}
