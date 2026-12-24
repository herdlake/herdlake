//! A Rust executor that speaks the SDK protocol of `POST /v1/ingest` over
//! HTTP and runs the jobs on a local SQLite file, with the session rules of
//! the TypeScript SDK: the first request carries `wake`, each job runs in
//! one transaction and its result (or its error, cut to 1000 characters)
//! goes with the next request; on `idle` the session ends, unless the file
//! was written during it, which takes one more request with `wake`. A 429
//! waits `retry_after_ms` and retries within the time limit; a network
//! error, a 5xx or another 4xx ends the run.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, bail};
use herdlake_sources::push::{IngestReply, PROTOCOL_VERSION, parse_reply};
use rusqlite::Connection;
use rusqlite::types::ValueRef;
use serde_json::{Map, Value, json};

/// The executor's kind, whatever the source says.
const KIND: &str = "sqlite";
/// Longest error message sent back, in characters.
const ERROR_MAX: usize = 1000;
/// Timeout of one HTTP request: the server holds a request up to
/// `hold_ms`, which tests keep well below this.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

/// Start and end of every job run.
pub type JobTimes = Arc<Mutex<Vec<(Instant, Instant)>>>;

/// One SDK on one database file.
pub struct Agent {
    pub url: String,
    pub token: String,
    pub source: String,
    pub db: String,
    pub tenant: Option<String>,
    pub path: PathBuf,
    http: reqwest::Client,
    drop_next: AtomicBool,
    corrupt_next: AtomicBool,
    jobs: JobTimes,
}

/// How a [`Agent::sync`] run ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AgentRun {
    /// Jobs executed.
    pub jobs: u32,
    /// True when the session ended on `idle`, false at the time limit.
    pub idle: bool,
}

impl Agent {
    /// An agent for `db` of `source` at `url` (without the path), running
    /// the jobs on the SQLite file `path`.
    pub fn new(url: &str, token: &str, source: &str, db: &str, path: impl Into<PathBuf>) -> Self {
        Self {
            url: url.trim_end_matches('/').to_owned(),
            token: token.to_owned(),
            source: source.to_owned(),
            db: db.to_owned(),
            tenant: None,
            path: path.into(),
            http: reqwest::Client::builder()
                .timeout(REQUEST_TIMEOUT)
                .build()
                .expect("an HTTP client"),
            drop_next: AtomicBool::new(false),
            corrupt_next: AtomicBool::new(false),
            jobs: JobTimes::default(),
        }
    }

    pub fn with_tenant(mut self, tenant: &str) -> Self {
        self.tenant = Some(tenant.to_owned());
        self
    }

    /// The next job runs as usual but its result is never sent, as when
    /// the platform recycles an isolate in the middle of a session.
    pub fn drop_next_result(&self) {
        self.drop_next.store(true, Ordering::SeqCst);
    }

    /// The next job runs as usual but its result is sent without any
    /// statement results: valid on the wire, unreadable for the server, so
    /// the server's turn fails after the job ran.
    pub fn corrupt_next_result(&self) {
        self.corrupt_next.store(true, Ordering::SeqCst);
    }

    /// The start and end of every job this agent runs from now on (and
    /// ran before).
    pub fn record_jobs(&self) -> JobTimes {
        self.jobs.clone()
    }

    /// The request fields every body carries.
    fn base(&self) -> Map<String, Value> {
        let mut m = Map::new();
        m.insert("v".into(), json!(PROTOCOL_VERSION));
        m.insert("source".into(), json!(self.source));
        m.insert("db".into(), json!(self.db));
        if let Some(t) = &self.tenant {
            m.insert("tenant".into(), json!(t));
        }
        m.insert("kind".into(), json!(KIND));
        m
    }

    /// Posts `body` as it is. The reply body is `null` when it is not
    /// JSON.
    pub async fn send(&self, body: Value) -> Result<(u16, Value)> {
        let resp = self
            .http
            .post(format!("{}/v1/ingest", self.url))
            .bearer_auth(&self.token)
            .json(&body)
            .send()
            .await
            .context("posting to /v1/ingest")?;
        let status = resp.status().as_u16();
        let text = resp.text().await.context("reading the reply")?;
        Ok((status, serde_json::from_str(&text).unwrap_or(Value::Null)))
    }

    /// Sends the control operation `op` (`pause`, `resume`, `uninstall`)
    /// and returns the status code.
    pub async fn control(&self, op: &str) -> Result<u16> {
        let mut body = self.base();
        body.insert("op".into(), json!(op));
        Ok(self.send(Value::Object(body)).await?.0)
    }

    /// One session: runs jobs until the server answers `idle` with no
    /// write since the last check, or until `limit` passes.
    pub async fn sync(&self, limit: Duration) -> Result<AgentRun> {
        let deadline = Instant::now() + limit;
        let session = Session::open(&self.path).await?;
        let mut run = AgentRun {
            jobs: 0,
            idle: false,
        };
        let mut wake = true;
        let mut result: Option<Value> = None;
        while Instant::now() < deadline {
            let mut body = self.base();
            if wake {
                body.insert("wake".into(), json!(true));
            }
            if let Some(r) = &result {
                body.insert("result".into(), r.clone());
            }
            let (status, reply) = self.send(Value::Object(body)).await?;
            if status == 429 {
                let wait = reply["retry_after_ms"].as_u64().unwrap_or(1000);
                let left = deadline.saturating_duration_since(Instant::now());
                tokio::time::sleep(Duration::from_millis(wait).min(left)).await;
                continue;
            }
            if status != 200 {
                bail!("/v1/ingest answered {status}: {reply}");
            }
            wake = false;
            result = None;
            match parse_reply(&reply).map_err(|e| anyhow!("{e}: {reply}"))? {
                IngestReply::Job { id, statements } => {
                    let started = Instant::now();
                    let outcome = session.run(statements).await?;
                    self.jobs
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .push((started, Instant::now()));
                    run.jobs += 1;
                    if self.drop_next.swap(false, Ordering::SeqCst) {
                        continue;
                    }
                    let corrupt = self.corrupt_next.swap(false, Ordering::SeqCst);
                    result = Some(match outcome {
                        Ok(_) if corrupt => json!({ "job": id, "results": [] }),
                        Ok(results) => json!({ "job": id, "results": results }),
                        Err(e) => {
                            let e: String = e.chars().take(ERROR_MAX).collect();
                            json!({ "job": id, "error": e })
                        }
                    });
                }
                IngestReply::Idle => {
                    if session.written().await? {
                        wake = true;
                        continue;
                    }
                    run.idle = true;
                    return Ok(run);
                }
                IngestReply::Ok => bail!("/v1/ingest answered ok to a request without op"),
            }
        }
        Ok(run)
    }
}

/// The connection of one session. Jobs run on it, so `PRAGMA
/// data_version` changes only for commits of other connections: the
/// writes of the application.
struct Session {
    conn: Arc<Mutex<Connection>>,
    version: Mutex<i64>,
}

impl Session {
    async fn open(path: &Path) -> Result<Self> {
        let path = path.to_owned();
        let (conn, version) = tokio::task::spawn_blocking(move || -> Result<_> {
            let conn =
                Connection::open(&path).with_context(|| format!("opening {}", path.display()))?;
            conn.busy_timeout(Duration::from_secs(5))?;
            let version = data_version(&conn)?;
            Ok((conn, version))
        })
        .await??;
        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
            version: Mutex::new(version),
        })
    }

    /// Runs `statements` in one `BEGIN IMMEDIATE` transaction. The inner
    /// result is the job's: its rows, or the error that rolled it back.
    async fn run(&self, statements: Vec<String>) -> Result<Result<Vec<Value>, String>> {
        let conn = self.conn.clone();
        Ok(tokio::task::spawn_blocking(move || {
            let conn = conn.lock().unwrap_or_else(|e| e.into_inner());
            run_job(&conn, &statements)
        })
        .await?)
    }

    /// Whether another connection committed since the last call (or the
    /// session start).
    async fn written(&self) -> Result<bool> {
        let conn = self.conn.clone();
        let now = tokio::task::spawn_blocking(move || {
            data_version(&conn.lock().unwrap_or_else(|e| e.into_inner()))
        })
        .await??;
        let mut seen = self.version.lock().unwrap_or_else(|e| e.into_inner());
        let changed = *seen != now;
        *seen = now;
        Ok(changed)
    }
}

fn data_version(conn: &Connection) -> Result<i64> {
    Ok(conn.query_row("PRAGMA data_version", [], |r| r.get(0))?)
}

fn run_job(conn: &Connection, statements: &[String]) -> Result<Vec<Value>, String> {
    conn.execute_batch("BEGIN IMMEDIATE")
        .map_err(|e| e.to_string())?;
    let out: Result<Vec<Value>, String> = statements.iter().map(|s| query(conn, s)).collect();
    match out {
        Ok(rows) => {
            if let Err(e) = conn.execute_batch("COMMIT") {
                let _ = conn.execute_batch("ROLLBACK");
                return Err(e.to_string());
            }
            Ok(rows)
        }
        Err(e) => {
            let _ = conn.execute_batch("ROLLBACK");
            Err(e)
        }
    }
}

/// One statement's result in the wire shape `{"columns", "rows"}`.
fn query(conn: &Connection, sql: &str) -> Result<Value, String> {
    let mut st = conn.prepare(sql).map_err(|e| e.to_string())?;
    let columns: Vec<String> = st.column_names().map(str::to_owned).collect();
    let n = columns.len();
    let mut rows = Vec::new();
    let mut cursor = st.query([]).map_err(|e| e.to_string())?;
    while let Some(r) = cursor.next().map_err(|e| e.to_string())? {
        let row = (0..n)
            .map(|i| match r.get_ref(i).map_err(|e| e.to_string())? {
                ValueRef::Null => Ok(Value::Null),
                ValueRef::Integer(v) => Ok(Value::from(v)),
                ValueRef::Real(v) => Ok(Value::from(v)),
                ValueRef::Text(t) => Ok(Value::from(String::from_utf8_lossy(t).into_owned())),
                ValueRef::Blob(_) => Err("a query returned a blob".to_owned()),
            })
            .collect::<Result<Vec<_>, _>>()?;
        rows.push(Value::Array(row));
    }
    Ok(json!({ "columns": columns, "rows": rows }))
}
