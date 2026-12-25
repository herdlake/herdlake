//! libSQL servers (sqld, Turso) over Hrana HTTP. A batch is one Hrana
//! `batch` request: `BEGIN`, each statement only if the step before it
//! succeeded, `COMMIT`, and a `ROLLBACK` that runs unless `COMMIT` did.

use std::time::Duration;

use herdlake_core::config::LibsqlDatabase;
use herdlake_core::{Rows, SqlValue};
use serde_json::{Value, json};

use crate::{DbRef, SourceError};

#[derive(Clone)]
pub struct LibsqlClient {
    databases: Vec<LibsqlDatabase>,
    http: reqwest::Client,
}

/// Names only: the databases hold tokens.
impl std::fmt::Debug for LibsqlClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LibsqlClient")
            .field(
                "databases",
                &self.databases.iter().map(|d| &d.name).collect::<Vec<_>>(),
            )
            .finish_non_exhaustive()
    }
}

impl LibsqlClient {
    pub fn new(databases: Vec<LibsqlDatabase>) -> Self {
        Self {
            databases,
            http: http_client(),
        }
    }

    /// The configured databases; name-based discovery needs the Turso
    /// Platform API and is not supported.
    pub(crate) fn discover(&self) -> Vec<DbRef> {
        self.databases
            .iter()
            .map(|d| DbRef {
                name: d.name.clone(),
                locator: d.url.clone(),
            })
            .collect()
    }

    fn token(&self, db: &DbRef) -> Option<&str> {
        self.databases
            .iter()
            .find(|d| d.name == db.name && d.url == db.locator)
            .and_then(|d| d.token.as_deref())
    }

    pub(crate) async fn batch(
        &self,
        db: &DbRef,
        stmts: &[String],
    ) -> Result<Vec<Rows>, SourceError> {
        let url = pipeline_url(&db.locator);
        let mut request = self.http.post(url).json(&pipeline(stmts));
        if let Some(token) = self.token(db) {
            request = request.bearer_auth(token);
        }
        let response = request.send().await.map_err(transport)?;
        let status = response.status();
        if !status.is_success() {
            return Err(http_error(status, response.headers()));
        }
        let body: Value = response.json().await.map_err(transport)?;
        parse_response(&body, stmts.len())
    }
}

pub(crate) fn http_client() -> reqwest::Client {
    reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(10))
        .timeout(Duration::from_secs(60))
        .build()
        .expect("the HTTP client builds with default TLS")
}

/// The error without the URL, which may name an account.
pub(crate) fn transport(e: reqwest::Error) -> SourceError {
    SourceError::Transient(e.without_url().to_string())
}

pub(crate) fn http_error(
    status: reqwest::StatusCode,
    headers: &reqwest::header::HeaderMap,
) -> SourceError {
    match status.as_u16() {
        404 => SourceError::Gone,
        429 => SourceError::RateLimited {
            retry_after: retry_after(headers),
        },
        _ => SourceError::Transient(format!("HTTP {status}")),
    }
}

pub(crate) fn retry_after(headers: &reqwest::header::HeaderMap) -> Duration {
    headers
        .get(reqwest::header::RETRY_AFTER)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.trim().parse::<u64>().ok())
        .map_or(Duration::from_secs(1), Duration::from_secs)
}

/// Where a database takes batches. Turso shows `libsql://` addresses, which
/// are HTTPS here; the locator itself stays as configured, because a changed
/// one means another database.
fn pipeline_url(locator: &str) -> String {
    let base = locator.trim_end_matches('/');
    match base.strip_prefix("libsql://") {
        Some(host) => format!("https://{host}/v2/pipeline"),
        None => format!("{base}/v2/pipeline"),
    }
}

fn pipeline(stmts: &[String]) -> Value {
    let n = stmts.len();
    let mut steps = vec![json!({ "stmt": { "sql": "BEGIN" } })];
    for (i, sql) in stmts.iter().enumerate() {
        steps.push(json!({
            "stmt": { "sql": sql },
            "condition": { "type": "ok", "step": i },
        }));
    }
    steps.push(json!({
        "stmt": { "sql": "COMMIT" },
        "condition": { "type": "ok", "step": n },
    }));
    steps.push(json!({
        "stmt": { "sql": "ROLLBACK" },
        "condition": { "type": "not", "cond": { "type": "ok", "step": n + 1 } },
    }));
    json!({
        "baton": null,
        "requests": [
            { "type": "batch", "batch": { "steps": steps } },
            { "type": "close" },
        ],
    })
}

fn parse_response(body: &Value, n: usize) -> Result<Vec<Rows>, SourceError> {
    let bad = |what: &str| SourceError::Transient(format!("unexpected libSQL response: {what}"));
    let first = &body["results"][0];
    if first["type"] != "ok" {
        let message = first["error"]["message"]
            .as_str()
            .unwrap_or("request failed");
        return Err(SourceError::Transient(message.to_owned()));
    }
    let result = &first["response"]["result"];
    let results = result["step_results"]
        .as_array()
        .ok_or_else(|| bad("no step results"))?;
    let errors = result["step_errors"]
        .as_array()
        .ok_or_else(|| bad("no step errors"))?;
    if results.len() != n + 3 || errors.len() != n + 3 {
        return Err(bad("wrong number of steps"));
    }
    let error = |i: usize| errors[i]["message"].as_str().map(str::to_owned);
    if let Some(message) = error(0) {
        return Err(SourceError::Transient(format!("BEGIN failed: {message}")));
    }
    if let Some(message) = (1..=n).find_map(error) {
        return Err(SourceError::Sql(message));
    }
    if let Some(message) = error(n + 1) {
        return Err(SourceError::Transient(format!("COMMIT failed: {message}")));
    }
    if results[n + 1].is_null() {
        return Err(bad("COMMIT did not run"));
    }
    results[1..=n].iter().map(rows).collect()
}

fn rows(result: &Value) -> Result<Rows, SourceError> {
    let bad = |what: &str| SourceError::Transient(format!("unexpected libSQL result: {what}"));
    let columns = result["cols"]
        .as_array()
        .ok_or_else(|| bad("no columns"))?
        .iter()
        .map(|c| c["name"].as_str().unwrap_or("").to_owned())
        .collect();
    let rows = result["rows"]
        .as_array()
        .ok_or_else(|| bad("no rows"))?
        .iter()
        .map(|row| {
            row.as_array()
                .ok_or_else(|| bad("a row is not an array"))?
                .iter()
                .map(value)
                .collect::<Result<Vec<_>, _>>()
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok(Rows { columns, rows })
}

/// Hrana values. Integers arrive as strings so they keep 64 bits.
fn value(v: &Value) -> Result<SqlValue, SourceError> {
    let bad = |what: &str| SourceError::Transient(format!("unexpected libSQL value: {what}"));
    match v["type"].as_str() {
        Some("null") => Ok(SqlValue::Null),
        Some("integer") => match &v["value"] {
            Value::String(s) => s.parse().map(SqlValue::Int).map_err(|_| bad("integer")),
            Value::Number(n) => n.as_i64().map(SqlValue::Int).ok_or_else(|| bad("integer")),
            _ => Err(bad("integer")),
        },
        Some("float") => v["value"]
            .as_f64()
            .map(SqlValue::Real)
            .ok_or_else(|| bad("float")),
        Some("text") => v["value"]
            .as_str()
            .map(|s| SqlValue::Text(s.to_owned()))
            .ok_or_else(|| bad("text")),
        Some("blob") => Err(SourceError::Sql(
            "a query returned a blob; Herdlake queries return encoded text".to_owned(),
        )),
        _ => Err(bad("unknown type")),
    }
}

#[cfg(test)]
mod tests {
    use super::pipeline_url;

    #[test]
    fn libsql_addresses_are_reached_over_https() {
        for (locator, url) in [
            ("libsql://a.turso.io", "https://a.turso.io/v2/pipeline"),
            ("libsql://a.turso.io/", "https://a.turso.io/v2/pipeline"),
            ("https://a.turso.io", "https://a.turso.io/v2/pipeline"),
            (
                "http://127.0.0.1:8080/",
                "http://127.0.0.1:8080/v2/pipeline",
            ),
        ] {
            assert_eq!(pipeline_url(locator), url);
        }
    }
}
