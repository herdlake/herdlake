//! `POST /v1/query`: `{"sql": "..."}` in, the rows out as JSON, or as an
//! Arrow IPC stream when the request accepts
//! `application/vnd.apache.arrow.stream`. The checks run in a fixed
//! order: queries enabled, token, body, SQL length; then the query runs
//! on a blocking thread. A client that goes away cancels its query.
//! Neither the token nor the SQL nor an error message is logged: messages
//! of failed queries may quote stored values.

use std::sync::Arc;

use axum::Json;
use axum::body::{Body, to_bytes};
use axum::extract::State;
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use herdlake_query::{
    CancelToken, QueryEngine, QueryError, QueryResult, as_of_text, to_json, try_to_arrow_ipc,
};
use serde_json::{Value, json};
use tracing::debug;

use crate::ServerState;
use crate::ingest::bearer;

/// The media type of an Arrow IPC stream.
pub const ARROW_STREAM: &str = "application/vnd.apache.arrow.stream";
/// Set to `true` on an Arrow response that holds only the first
/// `query.max_rows` rows.
pub const TRUNCATED_HEADER: &str = "herdlake-truncated";
/// The `as_of.overall` of an Arrow result, when it has one.
pub const AS_OF_HEADER: &str = "herdlake-as-of";

/// Runs queries for `/v1/query`. [`QueryEngine`] is the open-source one.
pub trait QueryService: Send + Sync {
    /// Runs one statement; blocks.
    fn run(&self, sql: &str, cancel: &CancelToken) -> Result<QueryResult, QueryError>;

    /// The longest SQL text taken, in bytes; longer ones get 413.
    fn max_sql_bytes(&self) -> usize {
        usize::MAX
    }
}

impl QueryService for QueryEngine {
    fn run(&self, sql: &str, cancel: &CancelToken) -> Result<QueryResult, QueryError> {
        QueryEngine::run(self, sql, cancel)
    }

    fn max_sql_bytes(&self) -> usize {
        QueryEngine::max_sql_bytes(self)
    }
}

fn error(status: StatusCode, message: &str) -> Response {
    (status, Json(json!({ "error": message }))).into_response()
}

/// Cancels the query when the request is dropped, which is what happens
/// to a handler whose client disconnected.
struct CancelOnDrop(CancelToken);

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        self.0.cancel();
    }
}

/// Whether the `Accept` header lists the Arrow stream type.
fn wants_arrow(headers: &HeaderMap) -> bool {
    headers
        .get_all(header::ACCEPT)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(','))
        .any(|range| {
            range
                .split(';')
                .next()
                .is_some_and(|t| t.trim().eq_ignore_ascii_case(ARROW_STREAM))
        })
}

enum Encoded {
    Json(Vec<u8>),
    Arrow {
        bytes: Vec<u8>,
        truncated: bool,
        as_of: Option<String>,
    },
}

fn status_of(e: &QueryError) -> Response {
    match e {
        QueryError::Rejected(m) | QueryError::Failed(m) => error(StatusCode::BAD_REQUEST, m),
        QueryError::TimedOut => error(StatusCode::REQUEST_TIMEOUT, &e.to_string()),
        QueryError::Busy => {
            let mut resp = error(StatusCode::TOO_MANY_REQUESTS, &e.to_string());
            resp.headers_mut()
                .insert(header::RETRY_AFTER, HeaderValue::from_static("1"));
            resp
        }
        // The client left or the server is stopping.
        QueryError::Cancelled => error(StatusCode::SERVICE_UNAVAILABLE, &e.to_string()),
    }
}

fn kind_of(e: &QueryError) -> &'static str {
    match e {
        QueryError::Rejected(_) => "rejected",
        QueryError::Failed(_) => "failed",
        QueryError::TimedOut => "timed out",
        QueryError::Busy => "busy",
        QueryError::Cancelled => "cancelled",
    }
}

pub(crate) async fn query(
    State(state): State<Arc<ServerState>>,
    headers: HeaderMap,
    body: Body,
) -> Response {
    // 1. Queries are on only with a query token.
    let Some(service) = state.query.clone() else {
        return error(StatusCode::NOT_FOUND, "queries are disabled");
    };

    // 2. The token, before the body is read.
    if !bearer(&headers).is_some_and(|t| state.auth.query_allowed(t)) {
        return error(StatusCode::UNAUTHORIZED, "invalid query token");
    }

    // 3. The body.
    let declared = headers
        .get(header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<u64>().ok());
    if declared.is_some_and(|n| n > state.max_body_bytes as u64) {
        return error(StatusCode::PAYLOAD_TOO_LARGE, "request body too large");
    }
    let Ok(bytes) = to_bytes(body, state.max_body_bytes).await else {
        return error(StatusCode::PAYLOAD_TOO_LARGE, "request body too large");
    };
    let sql = match serde_json::from_slice::<Value>(&bytes) {
        Ok(Value::Object(mut m)) => match m.remove("sql") {
            Some(Value::String(s)) => s,
            _ => return error(StatusCode::BAD_REQUEST, "expected {\"sql\": \"...\"}"),
        },
        _ => return error(StatusCode::BAD_REQUEST, "expected {\"sql\": \"...\"}"),
    };

    // 4. The SQL length.
    if sql.len() > service.max_sql_bytes() {
        return error(
            StatusCode::PAYLOAD_TOO_LARGE,
            "the query is longer than query.max_sql_bytes",
        );
    }

    // 5. The query, off the async workers.
    let arrow = wants_arrow(&headers);
    let cancel = CancelToken::new();
    let _guard = CancelOnDrop(cancel.clone());
    let ran = tokio::task::spawn_blocking(move || {
        let result = service.run(&sql, &cancel)?;
        Ok::<_, QueryError>(if arrow {
            match try_to_arrow_ipc(&result) {
                Ok(bytes) => Some(Encoded::Arrow {
                    bytes,
                    truncated: result.truncated,
                    as_of: result
                        .as_of
                        .as_ref()
                        .and_then(|a| a.overall)
                        .map(as_of_text),
                }),
                Err(_) => None,
            }
        } else {
            serde_json::to_vec(&to_json(&result))
                .ok()
                .map(Encoded::Json)
        })
    })
    .await;
    match ran {
        Ok(Ok(Some(Encoded::Json(body)))) => (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "application/json")],
            body,
        )
            .into_response(),
        Ok(Ok(Some(Encoded::Arrow {
            bytes,
            truncated,
            as_of,
        }))) => {
            let mut resp = (
                StatusCode::OK,
                [(header::CONTENT_TYPE, ARROW_STREAM)],
                bytes,
            )
                .into_response();
            if truncated {
                resp.headers_mut()
                    .insert(TRUNCATED_HEADER, HeaderValue::from_static("true"));
            }
            if let Some(v) = as_of.and_then(|t| HeaderValue::from_str(&t).ok()) {
                resp.headers_mut().insert(AS_OF_HEADER, v);
            }
            resp
        }
        Ok(Ok(None)) => error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "encoding the result failed",
        ),
        Ok(Err(e)) => {
            debug!(outcome = kind_of(&e), "query refused or failed");
            status_of(&e)
        }
        Err(_) => error(StatusCode::INTERNAL_SERVER_ERROR, "the query panicked"),
    }
}
