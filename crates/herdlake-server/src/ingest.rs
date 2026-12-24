//! `POST /v1/ingest`. The checks run in a fixed order: token, whether
//! syncing is stopped, body, source and kind, names, buffer; then the hub
//! of the source takes the request. Replies never echo the request body,
//! and the token is never logged.

use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use axum::Json;
use axum::body::{Body, to_bytes};
use axum::extract::State;
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use herdlake_core::config::SourceKind;
use herdlake_sources::push::{
    IngestRequest, PROTOCOL_VERSION, PushError, rows_from_wire, serialize_reply,
};
use serde_json::{Value, json};
use tracing::warn;

use crate::ServerState;

/// Longest database name, in bytes.
const DB_MAX: usize = 512;
/// Longest tenant, in bytes.
const TENANT_MAX: usize = 256;

fn error(status: StatusCode, message: &str) -> Response {
    (status, Json(json!({ "error": message }))).into_response()
}

fn unauthorized() -> Response {
    error(StatusCode::UNAUTHORIZED, "invalid push token")
}

fn bad_request(message: &str) -> Response {
    error(StatusCode::BAD_REQUEST, message)
}

/// 503 with when to come back, in Unix ms: the SDK keeps its cursor and
/// waits until then instead of retrying at once.
fn syncing_stopped(after: Duration) -> Response {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    let at = u64::try_from((now + after).as_millis()).unwrap_or(u64::MAX);
    (
        StatusCode::SERVICE_UNAVAILABLE,
        Json(json!({ "error": "syncing is stopped", "retry_at_ms": at })),
    )
        .into_response()
}

fn too_large() -> Response {
    error(StatusCode::PAYLOAD_TOO_LARGE, "request body too large")
}

/// The token of an `Authorization: Bearer <token>` header.
pub(crate) fn bearer(headers: &HeaderMap) -> Option<&str> {
    let value = headers.get(header::AUTHORIZATION)?.to_str().ok()?;
    let (scheme, token) = value.split_once(' ')?;
    scheme
        .eq_ignore_ascii_case("bearer")
        .then_some(token.trim())
}

fn kind_name(kind: SourceKind) -> &'static str {
    match kind {
        SourceKind::D1 => "d1",
        SourceKind::Do => "do",
        SourceKind::Libsql => "libsql",
        SourceKind::Sqlite => "sqlite",
    }
}

fn parse_kind(kind: &str) -> Option<SourceKind> {
    [
        SourceKind::D1,
        SourceKind::Do,
        SourceKind::Libsql,
        SourceKind::Sqlite,
    ]
    .into_iter()
    .find(|k| kind_name(*k) == kind)
}

/// 1 to `max` bytes, no control characters.
fn valid_name(name: &str, max: usize) -> bool {
    !name.is_empty() && name.len() <= max && !name.chars().any(char::is_control)
}

pub(crate) async fn ingest(
    State(state): State<Arc<ServerState>>,
    headers: HeaderMap,
    body: Body,
) -> Response {
    // 1. The token, before the body is read. The source it is for is in
    // the body, so a token no push source allows is refused here and the
    // source is checked again once known.
    let Some(token) = bearer(&headers) else {
        return unauthorized();
    };
    if !state
        .endpoints
        .iter()
        .any(|e| state.auth.push_allowed(token, &e.source))
    {
        return unauthorized();
    }
    if let Some(after) = state.syncing_stopped {
        return syncing_stopped(after);
    }

    // 2. The body.
    let declared = headers
        .get(header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<u64>().ok());
    if declared.is_some_and(|n| n > state.max_body_bytes as u64) {
        return too_large();
    }
    let Ok(bytes) = to_bytes(body, state.max_body_bytes).await else {
        return too_large();
    };
    let Ok(value) = serde_json::from_slice::<Value>(&bytes) else {
        return bad_request("malformed request");
    };
    match value.get("v") {
        None => return bad_request("malformed request"),
        Some(v) if v.as_u64() != Some(u64::from(PROTOCOL_VERSION)) => {
            return bad_request("unsupported protocol version");
        }
        Some(_) => {}
    }
    let Ok(req) = serde_json::from_value::<IngestRequest>(value) else {
        return bad_request("malformed request");
    };
    if !state.auth.push_allowed(token, &req.source) {
        return unauthorized();
    }

    // 3. The source and its kind.
    let Some(endpoint) = state.endpoints.iter().find(|e| e.source == req.source) else {
        return bad_request("unknown push source");
    };
    let Some(kind) = parse_kind(&req.kind) else {
        return bad_request("kind must be one of d1, do, libsql, sqlite");
    };
    if kind != endpoint.kind {
        return bad_request(&format!(
            "kind {} does not match source kind {}",
            kind_name(kind),
            kind_name(endpoint.kind)
        ));
    }

    // 4. The names, and the values of the result.
    if !valid_name(&req.db, DB_MAX) {
        return bad_request("db must be 1 to 512 bytes without control characters");
    }
    if req
        .tenant
        .as_deref()
        .is_some_and(|t| !valid_name(t, TENANT_MAX))
    {
        return bad_request("tenant must be 1 to 256 bytes without control characters");
    }
    if let Some(results) = req.result.as_ref().and_then(|r| r.results.as_ref()) {
        // The message names the column, never the value.
        if let Some(e) = results.iter().find_map(|w| rows_from_wire(w).err()) {
            return bad_request(&format!("result: {e}"));
        }
    }

    // 5. The buffer: a request that only asks for a job waits while the
    // buffer is full; results and control operations still go through.
    if req.result.is_none() && req.op.is_none() {
        let (used, max) = (state.load)();
        if used >= max {
            let ms = state.retry_after.as_millis();
            let mut resp = (
                StatusCode::TOO_MANY_REQUESTS,
                Json(json!({ "error": "buffer full", "retry_after_ms": ms as u64 })),
            )
                .into_response();
            resp.headers_mut().insert(
                header::RETRY_AFTER,
                HeaderValue::from(ms.div_ceil(1000) as u64),
            );
            return resp;
        }
    }

    // 6. The hub.
    let db = req.db;
    match endpoint
        .hub
        .exchange(&db, req.tenant, req.wake, req.result, req.op)
        .await
    {
        Ok(reply) => (StatusCode::OK, Json(serialize_reply(&reply))).into_response(),
        // 7. Stopping, a failed or unfinished sync (the SDK retries), or an
        // uninstall the scheduler did not finish.
        Err(PushError::Closed) => error(StatusCode::SERVICE_UNAVAILABLE, "server is stopping"),
        Err(
            e @ (PushError::TurnFailed
            | PushError::NotCommitted
            | PushError::ResultRejected
            | PushError::WakeNotServed),
        ) => error(StatusCode::SERVICE_UNAVAILABLE, &e.to_string()),
        Err(PushError::UninstallFailed(e)) => {
            warn!(source = %endpoint.source, db = %db, "uninstall through the SDK failed: {e}");
            error(
                StatusCode::SERVICE_UNAVAILABLE,
                "uninstall did not complete, retry",
            )
        }
    }
}
