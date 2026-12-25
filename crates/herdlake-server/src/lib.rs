//! The HTTP server of Herdlake: `POST /v1/ingest`, where the SDKs of push
//! sources take jobs and send results back, `POST /v1/query` for SQL over
//! the lake, `GET /healthz`, and with an admin token the status page
//! (`GET /status`), `GET /v1/status`, `GET /metrics` and
//! `POST /v1/admin/publish`. While syncing is stopped
//! ([`ServerState::syncing_stopped`]) only queries and the status work.

mod auth;
mod ingest;
mod publish;
mod query;
mod status;

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::routing::{get, post};
use herdlake_ingest::PushEndpoint;

pub use auth::{Auth, StaticTokens};
pub use publish::PublishTrigger;
pub use query::{ARROW_STREAM, QueryService, TRUNCATED_HEADER};
pub use status::{DbsQuery, StatusService, escape, render_html};

/// What the routes need.
#[derive(Clone)]
pub struct ServerState {
    /// The hubs of the push sources.
    pub endpoints: Vec<PushEndpoint>,
    pub auth: Arc<dyn Auth>,
    /// Bytes buffered and the buffer's limit.
    pub load: Arc<dyn Fn() -> (usize, usize) + Send + Sync>,
    pub max_body_bytes: usize,
    /// How long a request refused for a full buffer should wait.
    pub retry_after: Duration,
    /// Runs `/v1/query`; `None` when queries are off (no query token),
    /// which answers 404.
    pub query: Option<Arc<dyn QueryService>>,
    /// Builds `/status`, `/v1/status`, `/v1/dbs` and `/metrics`; `None` when they
    /// are off (no admin token), which answers 404.
    pub status: Option<Arc<dyn StatusService>>,
    /// Runs `/v1/admin/publish`; `None` without publishing, which answers
    /// 404.
    pub publish: Option<Arc<dyn PublishTrigger>>,
    /// Set while syncing is stopped (`serve --query-only`): push requests
    /// answer 503 with `retry_at_ms` this far ahead, so the SDKs come back
    /// then, and `/v1/admin/publish` answers 409.
    pub syncing_stopped: Option<Duration>,
}

pub fn router(state: ServerState) -> Router {
    Router::new()
        .route("/v1/ingest", post(ingest::ingest))
        .route("/v1/query", post(query::query))
        .route("/healthz", get(healthz))
        .route("/status", get(status::status_html))
        .route("/v1/status", get(status::status_json))
        .route("/v1/dbs", get(status::dbs))
        .route("/metrics", get(status::metrics))
        .route("/v1/admin/publish", post(publish::publish_now))
        .with_state(Arc::new(state))
}

async fn healthz() -> &'static str {
    "ok"
}

/// Serves `router` on `listener` until `shutdown` completes, then waits
/// for the requests in progress.
pub async fn serve(
    listener: tokio::net::TcpListener,
    router: Router,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> std::io::Result<()> {
    axum::serve(listener, router)
        .with_graceful_shutdown(shutdown)
        .await
}
