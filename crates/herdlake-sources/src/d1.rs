//! Cloudflare D1 over the REST API. A batch is one `/raw` call with a
//! `batch` body, which D1 runs as one transaction. Every API call first
//! takes from the account's [`ApiBudget`].

use std::sync::Arc;

use herdlake_core::{Rows, SqlValue};
use reqwest::Method;
use serde_json::{Value, json};

use crate::libsql::{http_client, retry_after, transport};
use crate::{ApiBudget, DbRef, SourceError, glob_match, glob_prefix};

const API: &str = "https://api.cloudflare.com/client/v4";
/// Error code D1 gives for a database that does not exist.
const NOT_FOUND: i64 = 7404;
/// Error code D1 gives for a failed statement.
const QUERY_FAILED: i64 = 7500;
const PAGE_SIZE: usize = 100;

#[derive(Clone)]
pub struct D1Client {
    account_id: String,
    api_token: String,
    match_glob: String,
    budget: Arc<ApiBudget>,
    http: reqwest::Client,
    base: String,
}

/// Leaves the token and account out.
impl std::fmt::Debug for D1Client {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("D1Client")
            .field("match_glob", &self.match_glob)
            .finish_non_exhaustive()
    }
}

impl D1Client {
    pub fn new(
        account_id: String,
        api_token: String,
        match_glob: String,
        budget: Arc<ApiBudget>,
    ) -> Self {
        Self {
            account_id,
            api_token,
            match_glob,
            budget,
            http: http_client(),
            base: API.to_owned(),
        }
    }

    /// Sends requests to `base` (for example `http://127.0.0.1:8080/client/v4`)
    /// instead of Cloudflare: for a proxy or a local stand-in in tests.
    pub fn with_base_url(mut self, base: impl Into<String>) -> Self {
        self.base = base.into().trim_end_matches('/').to_owned();
        self
    }

    pub fn budget(&self) -> &Arc<ApiBudget> {
        &self.budget
    }

    /// One budgeted call to `/accounts/{account}/d1/database{path}`.
    /// Returns the whole response envelope on success.
    pub async fn api(
        &self,
        method: Method,
        path: &str,
        body: Option<&Value>,
    ) -> Result<Value, SourceError> {
        self.budget.take().await;
        let url = format!(
            "{}/accounts/{}/d1/database{path}",
            self.base, self.account_id
        );
        let mut request = self.http.request(method, url).bearer_auth(&self.api_token);
        if let Some(body) = body {
            request = request.json(body);
        }
        let response = request.send().await.map_err(transport)?;
        let status = response.status();
        let headers = response.headers().clone();
        let text = response.text().await.map_err(transport)?;
        let envelope: Value = serde_json::from_str(&text).unwrap_or(Value::Null);
        if status.is_success() && envelope["success"] == true {
            return Ok(envelope);
        }
        Err(classify(status, &headers, &envelope))
    }

    pub(crate) async fn batch(
        &self,
        db: &DbRef,
        stmts: &[String],
    ) -> Result<Vec<Rows>, SourceError> {
        let body =
            json!({ "batch": stmts.iter().map(|s| json!({ "sql": s })).collect::<Vec<_>>() });
        let envelope = self
            .api(Method::POST, &format!("/{}/raw", db.locator), Some(&body))
            .await?;
        let bad = |what: &str| SourceError::Transient(format!("unexpected D1 response: {what}"));
        envelope["result"]
            .as_array()
            .ok_or_else(|| bad("no results"))?
            .iter()
            .map(|r| {
                if r["success"] == false {
                    return Err(SourceError::Sql("a statement failed".to_owned()));
                }
                let results = &r["results"];
                let columns = results["columns"]
                    .as_array()
                    .map(|c| {
                        c.iter()
                            .map(|x| x.as_str().unwrap_or("").to_owned())
                            .collect()
                    })
                    .unwrap_or_default();
                let rows = results["rows"]
                    .as_array()
                    .map(|rows| {
                        rows.iter()
                            .map(|row| {
                                row.as_array()
                                    .ok_or_else(|| bad("a row is not an array"))?
                                    .iter()
                                    .map(value)
                                    .collect::<Result<Vec<_>, _>>()
                            })
                            .collect::<Result<Vec<_>, _>>()
                    })
                    .transpose()?
                    .unwrap_or_default();
                Ok(Rows { columns, rows })
            })
            .collect()
    }

    /// Every database whose name contains `name`, through all pages.
    pub async fn list(&self, name: &str) -> Result<Vec<DbRef>, SourceError> {
        let mut found = Vec::new();
        for page in 1.. {
            let envelope = self
                .api(
                    Method::GET,
                    &format!(
                        "?name={}&page={page}&per_page={PAGE_SIZE}",
                        query_escape(name)
                    ),
                    None,
                )
                .await
                .map_err(listing_error)?;
            let items = envelope["result"]
                .as_array()
                .ok_or_else(|| SourceError::Transient("unexpected D1 list response".to_owned()))?;
            for item in items {
                if let (Some(name), Some(uuid)) = (item["name"].as_str(), item["uuid"].as_str()) {
                    found.push(DbRef {
                        name: name.to_owned(),
                        locator: uuid.to_owned(),
                    });
                }
            }
            let total_pages = envelope["result_info"]["total_pages"].as_u64();
            let done = match total_pages {
                Some(total) => page >= total,
                None => items.len() < PAGE_SIZE,
            };
            if done || items.is_empty() {
                break;
            }
        }
        Ok(found)
    }

    /// Whether the database `uuid` exists, asked by its own endpoint
    /// (`GET /accounts/{account}/d1/database/{uuid}`, budgeted). Only a 404
    /// or code 7404 means it does not; other failures are errors.
    pub async fn exists(&self, uuid: &str) -> Result<bool, SourceError> {
        existence(self.api(Method::GET, &format!("/{uuid}"), None).await)
    }

    /// Databases matching the source's glob. The list is narrowed on the
    /// server by the glob's literal prefix and filtered here.
    pub(crate) async fn discover(&self) -> Result<Vec<DbRef>, SourceError> {
        let mut found = self.list(glob_prefix(&self.match_glob)).await?;
        found.retain(|d| glob_match(&self.match_glob, &d.name));
        Ok(found)
    }
}

/// What a failed API response means. Only a 404 or code 7404 says the
/// database is gone; that holds for calls that name one database.
fn classify(
    status: reqwest::StatusCode,
    headers: &reqwest::header::HeaderMap,
    envelope: &Value,
) -> SourceError {
    let codes: Vec<i64> = envelope["errors"]
        .as_array()
        .map(|e| e.iter().filter_map(|x| x["code"].as_i64()).collect())
        .unwrap_or_default();
    let message = || {
        envelope["errors"]
            .as_array()
            .and_then(|e| e.first())
            .and_then(|e| e["message"].as_str())
            .map_or_else(
                || format!("HTTP {status}"),
                |m| format!("HTTP {status}: {m}"),
            )
    };
    match status.as_u16() {
        404 => SourceError::Gone,
        _ if codes.contains(&NOT_FOUND) => SourceError::Gone,
        429 => SourceError::RateLimited {
            retry_after: retry_after(headers),
        },
        401 | 403 => SourceError::Transient(message()),
        s if s >= 500 => SourceError::Transient(message()),
        _ if codes.contains(&QUERY_FAILED) => SourceError::Sql(message()),
        _ => SourceError::Transient(message()),
    }
}

fn existence(response: Result<Value, SourceError>) -> Result<bool, SourceError> {
    match response {
        Ok(_) => Ok(true),
        Err(SourceError::Gone) => Ok(false),
        Err(e) => Err(e),
    }
}

/// Listing names no database, so a "not found" there (for example a wrong
/// account) is a configuration or platform problem, never a deleted one.
fn listing_error(e: SourceError) -> SourceError {
    match e {
        SourceError::Gone => {
            SourceError::Transient("the database list was not found (HTTP 404)".to_owned())
        }
        other => other,
    }
}

/// A JSON value from a source as a [`SqlValue`]. Numbers that are integers
/// become `Int`, other numbers `Real`; booleans become 0 and 1. D1 and the
/// push SDKs carry numbers as JSON, so integers beyond 2^53 may arrive as
/// floats; Herdlake's own queries never produce them. Arrays and objects
/// are refused; the error never carries the value.
pub(crate) fn json_value(v: &Value) -> Result<SqlValue, String> {
    Ok(match v {
        Value::Null => SqlValue::Null,
        Value::Bool(b) => SqlValue::Int(i64::from(*b)),
        Value::Number(n) => match n.as_i64() {
            Some(i) => SqlValue::Int(i),
            None => SqlValue::Real(n.as_f64().unwrap_or(f64::NAN)),
        },
        Value::String(s) => SqlValue::Text(s.clone()),
        Value::Array(_) | Value::Object(_) => {
            return Err("an array or object is not a value".to_owned());
        }
    })
}

fn value(v: &Value) -> Result<SqlValue, SourceError> {
    json_value(v).map_err(|_| {
        SourceError::Sql("a query returned a blob; Herdlake queries return encoded text".to_owned())
    })
}

fn query_escape(s: &str) -> String {
    s.bytes()
        .map(|b| match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                (b as char).to_string()
            }
            _ => format!("%{b:02X}"),
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn envelope(code: i64) -> Value {
        json!({ "success": false, "errors": [{ "code": code, "message": "m" }] })
    }

    #[test]
    fn responses_are_classified() {
        let none = reqwest::header::HeaderMap::new();
        let at = |status: u16, code: i64| {
            classify(
                reqwest::StatusCode::from_u16(status).unwrap(),
                &none,
                &envelope(code),
            )
        };
        assert_eq!(at(404, 0), SourceError::Gone);
        assert_eq!(at(400, NOT_FOUND), SourceError::Gone);
        assert!(matches!(at(429, 0), SourceError::RateLimited { .. }));
        assert!(matches!(at(401, 10000), SourceError::Transient(_)));
        assert!(matches!(at(403, 0), SourceError::Transient(_)));
        assert!(matches!(at(502, 0), SourceError::Transient(_)));
        assert!(matches!(at(400, QUERY_FAILED), SourceError::Sql(_)));
        assert!(matches!(at(400, 0), SourceError::Transient(_)));
    }

    #[test]
    fn existence_only_trusts_gone() {
        assert_eq!(existence(Ok(json!({ "success": true }))), Ok(true));
        assert_eq!(existence(Err(SourceError::Gone)), Ok(false));
        let other = SourceError::Transient("HTTP 502".to_owned());
        assert_eq!(existence(Err(other.clone())), Err(other));
        let limited = SourceError::RateLimited {
            retry_after: std::time::Duration::from_secs(1),
        };
        assert_eq!(existence(Err(limited.clone())), Err(limited));
    }

    /// A 404 while listing names no database, so it must not read as one
    /// that was deleted.
    #[test]
    fn listing_never_reports_gone() {
        assert!(matches!(
            listing_error(SourceError::Gone),
            SourceError::Transient(_)
        ));
        let limited = SourceError::RateLimited {
            retry_after: std::time::Duration::from_secs(2),
        };
        assert_eq!(listing_error(limited.clone()), limited);
    }
}
