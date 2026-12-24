//! `POST /v1/admin/publish`: starts a publish pass now. It needs the admin
//! token and answers 202 with whether a pass was started (`false` when one
//! is already running), 404 without an admin token or without publishing,
//! 409 while syncing is stopped and 503 while the publisher is not running
//! yet.

use std::sync::Arc;

use axum::Json;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use serde_json::json;

use crate::ServerState;
use crate::status::presented;

/// The publisher behind the route, assembled by the `herdlake` binary.
pub trait PublishTrigger: Send + Sync {
    /// Whether a pass was started; `None` when nothing publishes (yet).
    fn trigger(&self) -> Option<bool>;
}

fn error(status: StatusCode, message: &str) -> Response {
    (status, Json(json!({ "error": message }))).into_response()
}

pub(crate) async fn publish_now(
    State(state): State<Arc<ServerState>>,
    headers: HeaderMap,
) -> Response {
    // No status service means no admin token.
    if state.status.is_none() {
        return error(StatusCode::NOT_FOUND, "status is disabled");
    }
    if !presented(&headers).is_some_and(|t| state.auth.admin_allowed(&t)) {
        return error(StatusCode::UNAUTHORIZED, "invalid admin token");
    }
    let Some(publisher) = &state.publish else {
        return error(StatusCode::NOT_FOUND, "publishing is off");
    };
    if state.syncing_stopped.is_some() {
        return error(StatusCode::CONFLICT, "syncing is stopped");
    }
    match publisher.trigger() {
        Some(started) => {
            (StatusCode::ACCEPTED, Json(json!({ "started": started }))).into_response()
        }
        None => error(StatusCode::SERVICE_UNAVAILABLE, "publishing is starting"),
    }
}
