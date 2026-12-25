//! `GET /v1/status` (JSON), `GET /status` (an HTML page rendered here,
//! without scripts, that reloads every 10 seconds) and `GET /metrics`
//! (Prometheus text format). All three need the admin token, as a bearer
//! token or as the password of HTTP Basic authentication (any user name),
//! so a browser can open the page. Without a [`StatusService`] (no admin
//! token configured) they answer 404. `GET /v1/dbs` lists the databases a
//! page at a time, under the same token.
//!
//! The report is built by the entry program; this module only renders it.
//! Every text of the report is escaped in the page: database, table and
//! source names and error messages come from outside.

use std::fmt::Write as _;
use std::sync::Arc;
use std::time::Duration;

use axum::Json;
use axum::extract::{Query, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use base64::Engine;
use serde::Deserialize;
use serde_json::{Map, Value, json};

use crate::ServerState;

/// What the status routes show. The open-source one is assembled by the
/// `herdlake` binary.
pub trait StatusService: Send + Sync {
    /// The report as JSON. Reads only memory and the registry; blocks.
    fn report(&self) -> Value;
    /// The metrics in the Prometheus text format; blocks.
    fn metrics(&self) -> String;
    /// One page of the databases as JSON, or why the registry could not be
    /// read (without connection details); blocks.
    fn dbs(&self, query: &DbsQuery) -> Result<Value, String>;
}

/// Which databases `GET /v1/dbs` lists.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default)]
pub struct DbsQuery {
    /// A status such as `live`, or `problem`: failing, warned about or not
    /// installed. Empty for all.
    pub status: String,
    /// Part of the database or tenant name, in any case.
    pub q: String,
    pub offset: usize,
    /// Databases per page; 0 for the default.
    pub limit: usize,
}

/// Longest wait for a report or the metrics; the service bounds its own
/// reads, this only keeps a request from hanging on a stuck thread.
const BUILD_TIMEOUT: Duration = Duration::from_secs(15);

/// Content type of the Prometheus text format.
const METRICS_TYPE: &str = "text/plain; version=0.0.4; charset=utf-8";

/// The order of the known sections on the page; others follow.
const SECTIONS: [&str; 6] = [
    "problems", "sources", "buffer", "commits", "queries", "publish",
];

enum Page {
    Json,
    Html,
    Metrics,
}

/// The token of an `Authorization` header: a bearer token, or the password
/// of Basic authentication.
pub(crate) fn presented(headers: &HeaderMap) -> Option<String> {
    let value = headers.get(header::AUTHORIZATION)?.to_str().ok()?;
    let (scheme, rest) = value.split_once(' ')?;
    let rest = rest.trim();
    if scheme.eq_ignore_ascii_case("bearer") {
        return Some(rest.to_owned());
    }
    if scheme.eq_ignore_ascii_case("basic") {
        let decoded = base64::engine::general_purpose::STANDARD
            .decode(rest)
            .ok()?;
        let text = String::from_utf8(decoded).ok()?;
        let (_, password) = text.split_once(':')?;
        return Some(password.to_owned());
    }
    None
}

fn no_store(mut resp: Response) -> Response {
    resp.headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    resp
}

async fn serve(state: Arc<ServerState>, headers: HeaderMap, page: Page) -> Response {
    let Some(service) = state.status.clone() else {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({ "error": "status is disabled" })),
        )
            .into_response();
    };
    if !presented(&headers).is_some_and(|t| state.auth.admin_allowed(&t)) {
        let mut resp = (
            StatusCode::UNAUTHORIZED,
            Json(json!({ "error": "invalid admin token" })),
        )
            .into_response();
        if matches!(page, Page::Html) {
            resp.headers_mut().insert(
                header::WWW_AUTHENTICATE,
                HeaderValue::from_static("Basic realm=\"herdlake\", charset=\"UTF-8\""),
            );
        }
        return no_store(resp);
    }
    let built = tokio::task::spawn_blocking(move || match page {
        Page::Json => (
            "application/json",
            serde_json::to_string(&service.report()).unwrap_or_else(|_| "{}".to_owned()),
        ),
        Page::Html => ("text/html; charset=utf-8", render_html(&service.report())),
        Page::Metrics => (METRICS_TYPE, service.metrics()),
    });
    let built = tokio::time::timeout(BUILD_TIMEOUT, built).await;
    let resp = match built {
        Ok(Ok((content_type, body))) => {
            (StatusCode::OK, [(header::CONTENT_TYPE, content_type)], body).into_response()
        }
        Err(_) => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "error": "building the status took too long" })),
        )
            .into_response(),
        Ok(Err(_)) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": "building the status failed" })),
        )
            .into_response(),
    };
    no_store(resp)
}

pub(crate) async fn status_json(
    State(state): State<Arc<ServerState>>,
    headers: HeaderMap,
) -> Response {
    serve(state, headers, Page::Json).await
}

/// `GET /v1/dbs`: the databases of every source, a page at a time.
pub(crate) async fn dbs(
    State(state): State<Arc<ServerState>>,
    headers: HeaderMap,
    Query(query): Query<DbsQuery>,
) -> Response {
    let Some(service) = state.status.clone() else {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({ "error": "status is disabled" })),
        )
            .into_response();
    };
    if !presented(&headers).is_some_and(|t| state.auth.admin_allowed(&t)) {
        return no_store(
            (
                StatusCode::UNAUTHORIZED,
                Json(json!({ "error": "invalid admin token" })),
            )
                .into_response(),
        );
    }
    let read = tokio::task::spawn_blocking(move || service.dbs(&query));
    let (code, body) = match tokio::time::timeout(BUILD_TIMEOUT, read).await {
        Ok(Ok(Ok(page))) => (StatusCode::OK, page),
        Ok(Ok(Err(e))) => (StatusCode::SERVICE_UNAVAILABLE, json!({ "error": e })),
        Ok(Err(_)) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            json!({ "error": "listing the databases failed" }),
        ),
        Err(_) => (
            StatusCode::SERVICE_UNAVAILABLE,
            json!({ "error": "listing the databases took too long" }),
        ),
    };
    no_store((code, Json(body)).into_response())
}

pub(crate) async fn status_html(
    State(state): State<Arc<ServerState>>,
    headers: HeaderMap,
) -> Response {
    serve(state, headers, Page::Html).await
}

pub(crate) async fn metrics(State(state): State<Arc<ServerState>>, headers: HeaderMap) -> Response {
    serve(state, headers, Page::Metrics).await
}

/// `text` with `& < > " '` replaced by character references.
pub fn escape(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for c in text.chars() {
        match c {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&#39;"),
            c => out.push(c),
        }
    }
    out
}

const STYLE: &str = "body{font-family:system-ui,sans-serif;margin:1.5em;color:#222}\
table{border-collapse:collapse;margin:.3em 0}\
th,td{border:1px solid #ccc;padding:.2em .5em;text-align:left;vertical-align:top}\
th{background:#f3f3f3}h2{margin-top:1.4em}\
.warn{background:#fff3cd;border:1px solid #e0b000;padding:.5em 1em}\
.muted{color:#777}ul{margin:.2em 0;padding-left:1.2em}";

/// The status page of a report: every section as tables, the hints of the
/// sources on top. Every key and text is escaped.
pub fn render_html(report: &Value) -> String {
    let mut out = String::with_capacity(16 * 1024);
    out.push_str("<!DOCTYPE html>\n<html><head><meta charset=\"utf-8\">");
    out.push_str("<meta http-equiv=\"refresh\" content=\"10\">");
    out.push_str("<title>Herdlake status</title><style>");
    out.push_str(STYLE);
    out.push_str("</style></head><body><h1>Herdlake status</h1>");
    let empty = Map::new();
    let top = report.as_object().unwrap_or(&empty);
    if let Some(at) = top.get("generated_at") {
        let _ = write!(
            out,
            "<p class=\"muted\">Generated at {}. Reloads every 10 seconds.</p>",
            scalar(at)
        );
    }
    if top.get("mode").and_then(Value::as_str) == Some("query-only") {
        out.push_str(
            "<div class=\"warn\">Syncing is stopped: queries see the lake as the last run left it.</div>",
        );
    } else if top.get("starting") == Some(&Value::Bool(true)) {
        out.push_str(
            "<div class=\"warn\">Sync is starting: queries see the lake as the last run left it.</div>",
        );
    }
    let hints: Vec<String> = top
        .get("sources")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .flat_map(|s| {
            let name = s.get("name").map(scalar).unwrap_or_default();
            s.get("hints")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
                .map(move |h| format!("{name}: {}", scalar(h)))
        })
        .collect();
    if !hints.is_empty() {
        out.push_str("<div class=\"warn\"><strong>Attention</strong><ul>");
        for h in &hints {
            let _ = write!(out, "<li>{h}</li>");
        }
        out.push_str("</ul></div>");
    }
    let rest = top
        .keys()
        .filter(|k| {
            !matches!(k.as_str(), "generated_at" | "mode" | "starting")
                && !SECTIONS.contains(&k.as_str())
        })
        .map(String::as_str);
    for key in SECTIONS.iter().copied().chain(rest) {
        let Some(value) = top.get(key) else {
            continue;
        };
        let _ = write!(out, "<h2>{}</h2>", escape(&title(key)));
        render(&mut out, value);
    }
    out.push_str("</body></html>\n");
    out
}

/// `not_installed` as `Not installed`.
fn title(key: &str) -> String {
    let spaced = key.replace('_', " ");
    let mut chars = spaced.chars();
    match chars.next() {
        Some(c) => c.to_uppercase().chain(chars).collect(),
        None => String::new(),
    }
}

/// A scalar as escaped text; containers as escaped JSON.
fn scalar(v: &Value) -> String {
    match v {
        Value::Null => "-".to_owned(),
        Value::String(s) => escape(s),
        other => escape(&other.to_string()),
    }
}

fn render(out: &mut String, value: &Value) {
    match value {
        Value::Object(map) if map.is_empty() => out.push_str("<span class=\"muted\">none</span>"),
        Value::Object(map) => {
            out.push_str("<table>");
            for (k, v) in map {
                let _ = write!(out, "<tr><th>{}</th><td>", escape(&title(k)));
                render(out, v);
                out.push_str("</td></tr>");
            }
            out.push_str("</table>");
        }
        Value::Array(items) if items.is_empty() => {
            out.push_str("<span class=\"muted\">none</span>")
        }
        Value::Array(items) if items.iter().all(Value::is_object) => {
            let mut columns: Vec<&str> = Vec::new();
            for item in items {
                for k in item.as_object().into_iter().flat_map(|m| m.keys()) {
                    if !columns.contains(&k.as_str()) {
                        columns.push(k);
                    }
                }
            }
            out.push_str("<table><tr>");
            for c in &columns {
                let _ = write!(out, "<th>{}</th>", escape(&title(c)));
            }
            out.push_str("</tr>");
            for item in items {
                out.push_str("<tr>");
                for c in &columns {
                    out.push_str("<td>");
                    match item.get(*c) {
                        Some(v) => render(out, v),
                        None => out.push('-'),
                    }
                    out.push_str("</td>");
                }
                out.push_str("</tr>");
            }
            out.push_str("</table>");
        }
        Value::Array(items) => {
            out.push_str("<ul>");
            for item in items {
                out.push_str("<li>");
                render(out, item);
                out.push_str("</li>");
            }
            out.push_str("</ul>");
        }
        other => out.push_str(&scalar(other)),
    }
}

#[cfg(test)]
mod tests {
    use super::{escape, render_html, title};
    use serde_json::json;

    #[test]
    fn escape_replaces_the_five_characters() {
        assert_eq!(
            escape(r#"<a href="x">&'"#),
            "&lt;a href=&quot;x&quot;&gt;&amp;&#39;"
        );
        assert_eq!(escape("plain é"), "plain é");
    }

    #[test]
    fn titles_read_as_words() {
        assert_eq!(title("not_installed"), "Not installed");
        assert_eq!(title(""), "");
    }

    #[test]
    fn hints_go_on_top() {
        let html = render_html(&json!({
            "generated_at": "t",
            "sources": [{ "name": "app", "hints": ["no fallback"] }],
        }));
        let warn = html.find("class=\"warn\"").unwrap();
        let sources = html.find("<h2>Sources</h2>").unwrap();
        assert!(warn < sources, "{html}");
        assert!(html.contains("app: no fallback"), "{html}");
    }

    #[test]
    fn query_only_says_syncing_is_stopped() {
        let html =
            render_html(&json!({ "generated_at": "t", "mode": "query-only", "starting": true }));
        assert!(html.contains("Syncing is stopped"), "{html}");
        assert!(!html.contains("Sync is starting"), "{html}");
        assert!(!html.contains("<h2>Mode</h2>"), "{html}");
    }
}
