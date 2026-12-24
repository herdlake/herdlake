//! The TypeScript SDK harness (`sdk/typescript/test/harness.ts`): Miniflare
//! (workerd) with two D1 bindings and the Room Durable Object, and the
//! Node libSQL routes, as used by `push_sdk.rs` and `acceptance.rs`.

use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, Command, Stdio};
use std::time::{Duration, Instant};

use serde_json::{Value, json};

use super::Row;

pub const TOKEN: &str = "push-sdk-test-token-0123456789";
pub const SECRET: &str = "push-sdk-test-secret";

pub fn sdk_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../sdk/typescript")
}

/// Why the SDK cannot run here, if it cannot.
pub fn sdk_missing() -> Option<String> {
    let dir = sdk_dir();
    if !dir.join("node_modules").is_dir() {
        return Some(format!(
            "{} is missing (run npm install there)",
            dir.join("node_modules").display()
        ));
    }
    match Command::new("node").arg("--version").output() {
        Ok(o) if o.status.success() => None,
        _ => Some("node is not on PATH".to_owned()),
    }
}

/// The test routes of the fixture Worker (in Miniflare or deployed) and of
/// the harness's Node server.
pub struct Routes {
    pub worker: String,
    pub node: String,
    pub secret: String,
    pub log: PathBuf,
    pub http: reqwest::blocking::Client,
}

impl Routes {
    pub fn new(worker: String, node: String, secret: &str, log: &Path) -> Self {
        Self {
            worker,
            node,
            secret: secret.to_owned(),
            log: log.to_owned(),
            http: reqwest::blocking::Client::builder()
                .timeout(Duration::from_secs(120))
                .build()
                .unwrap(),
        }
    }

    /// POST to the Worker (`/d1/..`, `/do/..`) or Node (`/libsql/..`,
    /// `/stats`); a non-200 reply is returned as an error with its body.
    pub fn try_post(&self, path: &str, body: Value) -> Result<Value, String> {
        let base = if path.starts_with("/libsql/") || path == "/stats" {
            &self.node
        } else {
            &self.worker
        };
        let resp = self
            .http
            .post(format!("{base}{path}"))
            .header("x-test-secret", &self.secret)
            .json(&body)
            .send()
            .map_err(|e| e.to_string())?;
        let status = resp.status();
        let text = resp.text().map_err(|e| e.to_string())?;
        if !status.is_success() {
            return Err(format!("{status}: {text}"));
        }
        serde_json::from_str(&text).map_err(|e| e.to_string())
    }

    pub fn post(&self, path: &str, body: Value) -> Value {
        self.try_post(path, body).unwrap_or_else(|e| {
            panic!(
                "POST {path}: {e}; harness log:\n{}",
                std::fs::read_to_string(&self.log).unwrap_or_default()
            )
        })
    }

    /// [`Routes::post`] that tries up to three times, for routes reached
    /// over the internet. A retried write may have been applied twice; the
    /// tests compare the source with the lake, so that does not matter.
    pub fn post_retry(&self, path: &str, body: Value) -> Value {
        for attempt in 1.. {
            match self.try_post(path, body.clone()) {
                Ok(v) => return v,
                Err(e) if attempt < 3 => {
                    eprintln!("retrying POST {path} after: {e}");
                    std::thread::sleep(Duration::from_secs(1));
                }
                Err(e) => panic!("POST {path}: {e}"),
            }
        }
        unreachable!()
    }

    pub fn exec(&self, prefix: &str, statements: &[String]) -> String {
        let r = self.post(
            &format!("{prefix}/exec"),
            json!({ "statements": statements }),
        );
        r["db"].as_str().unwrap().to_owned()
    }

    /// `id, v, n` of `table`, as lake rows of the database the reply names.
    pub fn rows(&self, prefix: &str, table: &str) -> Vec<Row> {
        self.rows_of(self.post(
            &format!("{prefix}/query"),
            json!({ "sql": format!("SELECT id, v, n FROM {table}") }),
        ))
    }

    /// [`Routes::rows`] with retries.
    pub fn rows_retry(&self, prefix: &str, table: &str) -> Vec<Row> {
        self.rows_of(self.post_retry(
            &format!("{prefix}/query"),
            json!({ "sql": format!("SELECT id, v, n FROM {table}") }),
        ))
    }

    pub fn rows_of(&self, r: Value) -> Vec<Row> {
        let db = r["db"].as_str().unwrap().to_owned();
        let mut out: Vec<Row> = r["rows"]
            .as_array()
            .unwrap()
            .iter()
            .map(|row| {
                (
                    db.clone(),
                    row[0].as_i64().unwrap(),
                    row[1].as_str().map(str::to_owned),
                    row[2].as_i64(),
                )
            })
            .collect();
        out.sort();
        out
    }

    /// Names of the Herdlake triggers in a database.
    pub fn triggers(&self, prefix: &str) -> Vec<String> {
        let r = self.post(
            &format!("{prefix}/query"),
            json!({ "sql": "SELECT name FROM sqlite_schema WHERE type = 'trigger' AND substr(name, 1, 10) = '_herdlake_'" }),
        );
        r["rows"]
            .as_array()
            .unwrap()
            .iter()
            .map(|row| row[0].as_str().unwrap().to_owned())
            .collect()
    }
}

/// The harness process: Miniflare and the Node libSQL routes. Closing its
/// stdin stops it; it is killed if it does not stop.
pub struct Harness {
    child: Child,
    stdin: Option<ChildStdin>,
    routes: Routes,
}

impl std::ops::Deref for Harness {
    type Target = Routes;
    fn deref(&self) -> &Routes {
        &self.routes
    }
}

impl Harness {
    pub fn start(herdlake_url: &str, log: &Path) -> Self {
        Self::start_with(herdlake_url, log, false, &[])
    }

    /// `count` puts the harness's counting proxy between the SDK and
    /// Herdlake; `env` is added to the harness's environment.
    pub fn start_with(herdlake_url: &str, log: &Path, count: bool, env: &[(&str, &str)]) -> Self {
        let err = std::fs::File::create(log).unwrap();
        let mut cmd = Command::new("node");
        cmd.args(["test/harness.ts", "--url", herdlake_url, "--token", TOKEN])
            .args(["--secret", SECRET]);
        if count {
            cmd.arg("--count");
        }
        for (k, v) in env {
            cmd.env(k, v);
        }
        let mut child = cmd
            .current_dir(sdk_dir())
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(err)
            .spawn()
            .unwrap();
        let stdin = child.stdin.take();
        let mut out = BufReader::new(child.stdout.take().unwrap());
        let mut line = String::new();
        out.read_line(&mut line).unwrap();
        // Whatever the harness or workerd prints later goes to the log, so
        // the pipe never fills.
        let mut rest = std::fs::File::options().append(true).open(log).unwrap();
        std::thread::spawn(move || {
            let _ = std::io::copy(&mut out, &mut rest);
        });
        let urls: Value = match serde_json::from_str(&line) {
            Ok(v) => v,
            Err(_) => {
                let _ = child.kill();
                let _ = child.wait();
                panic!(
                    "the harness did not start: {line:?}; log:\n{}",
                    std::fs::read_to_string(log).unwrap_or_default()
                );
            }
        };
        Self {
            child,
            stdin,
            routes: Routes::new(
                urls["worker"].as_str().unwrap().to_owned(),
                urls["node"].as_str().unwrap().to_owned(),
                SECRET,
                log,
            ),
        }
    }
}

impl Drop for Harness {
    fn drop(&mut self) {
        if std::env::var_os("HERDLAKE_TEST_SHOW_LOGS").is_some() {
            eprintln!(
                "harness log:\n{}",
                std::fs::read_to_string(&self.log).unwrap_or_default()
            );
        }
        drop(self.stdin.take());
        let start = Instant::now();
        while start.elapsed() < Duration::from_secs(10) {
            if let Ok(Some(_)) = self.child.try_wait() {
                return;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}
