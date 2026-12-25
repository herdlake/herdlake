//! The `/v1/ingest` router with a real `PushHub`, driven in process.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use axum::Router;
use axum::body::{Body, to_bytes};
use axum::http::{Request, StatusCode, header};
use herdlake_core::config::SourceKind;
use herdlake_ingest::PushEndpoint;
use herdlake_server::{
    Auth, DbsQuery, PublishTrigger, ServerState, StaticTokens, StatusService, router,
};
use herdlake_sources::push::{PushHub, PushSettings, Signal, TurnReport};
use serde_json::{Value, json};
use tokio::sync::mpsc::UnboundedReceiver;
use tower::ServiceExt;

const TOKEN: &str = "router-test-token-0123456789";

struct Setup {
    router: Router,
    hub: PushHub,
    used: Arc<AtomicUsize>,
    _signals: UnboundedReceiver<Signal>,
}

fn setup(max_body_bytes: usize, retry_after: Duration) -> Setup {
    let (hub, signals) = PushHub::new(
        "app",
        PushSettings {
            hold: Duration::from_millis(50),
            job_timeout: Duration::from_secs(1),
            pause_ttl: Duration::from_secs(5),
            wake_hold: herdlake_sources::push::DEFAULT_WAKE_HOLD,
        },
    );
    let used = Arc::new(AtomicUsize::new(0));
    let load = {
        let used = used.clone();
        Arc::new(move || (used.load(Ordering::SeqCst), 100))
    };
    let state = ServerState {
        endpoints: vec![PushEndpoint {
            source: "app".to_owned(),
            kind: SourceKind::Sqlite,
            hub: hub.clone(),
        }],
        auth: Arc::new(StaticTokens::new(Some(TOKEN.to_owned()), None, None)),
        load,
        max_body_bytes,
        retry_after,
        query: None,
        status: None,
        publish: None,
        syncing_stopped: None,
    };
    Setup {
        router: router(state),
        hub,
        used,
        _signals: signals,
    }
}

fn base() -> Value {
    json!({ "v": 1, "source": "app", "db": "a", "kind": "sqlite" })
}

fn post(token: Option<&str>, body: impl Into<Body>) -> Request<Body> {
    let mut r = Request::post("/v1/ingest").header(header::CONTENT_TYPE, "application/json");
    if let Some(t) = token {
        r = r.header(header::AUTHORIZATION, format!("Bearer {t}"));
    }
    r.body(body.into()).unwrap()
}

/// Status, headers and body text of one request.
async fn call(router: &Router, req: Request<Body>) -> (StatusCode, axum::http::HeaderMap, String) {
    let resp = router.clone().oneshot(req).await.unwrap();
    let status = resp.status();
    let headers = resp.headers().clone();
    let body = to_bytes(resp.into_body(), usize::MAX).await.unwrap();
    (status, headers, String::from_utf8(body.to_vec()).unwrap())
}

async fn send(router: &Router, body: &Value) -> (StatusCode, Value) {
    let (status, _, text) = call(router, post(Some(TOKEN), body.to_string())).await;
    (status, serde_json::from_str(&text).unwrap_or(Value::Null))
}

fn with(mut v: Value, key: &str, value: Value) -> Value {
    v[key] = value;
    v
}

#[tokio::test]
async fn missing_or_wrong_token_is_401() {
    let s = setup(1 << 20, Duration::from_secs(2));
    let body = base().to_string();
    let wrong = format!("{TOKEN}x");
    let short = &TOKEN[..TOKEN.len() - 1];
    for req in [
        post(None, body.clone()),
        post(Some(&wrong), body.clone()),
        post(Some(short), body.clone()),
        post(Some(""), body.clone()),
        Request::post("/v1/ingest")
            .header(header::AUTHORIZATION, format!("Basic {TOKEN}"))
            .body(Body::from(body.clone()))
            .unwrap(),
    ] {
        let (status, _, text) = call(&s.router, req).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        let v: Value = serde_json::from_str(&text).unwrap();
        assert_eq!(v, json!({ "error": "invalid push token" }));
        assert!(!text.contains(short));
    }
    // A wrong token is refused before the body is looked at.
    let (status, _, _) = call(&s.router, post(Some(&wrong), "{not json")).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert!(s.hub.contacts().is_empty(), "refused requests reach no hub");
    let (status, v) = send(&s.router, &base()).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(v, json!({ "idle": true }));
}

#[tokio::test]
async fn unknown_source_and_kind_mismatch_are_400() {
    let s = setup(1 << 20, Duration::from_secs(2));
    let (status, v) = send(&s.router, &with(base(), "source", json!("other"))).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(v, json!({ "error": "unknown push source" }));
    let (status, v) = send(&s.router, &with(base(), "kind", json!("d1"))).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(
        v,
        json!({ "error": "kind d1 does not match source kind sqlite" })
    );
    let (status, v) = send(&s.router, &with(base(), "kind", json!("mysql-xyz"))).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(!v.to_string().contains("mysql-xyz"), "{v}");
    assert!(s.hub.contacts().is_empty());
}

#[tokio::test]
async fn bad_json_and_protocol_version_are_400_without_echoing_the_body() {
    let s = setup(1 << 20, Duration::from_secs(2));
    let secret = "customer-secret-value-42";
    let (status, _, text) = call(
        &s.router,
        post(Some(TOKEN), format!("{{\"v\": 1, \"db\": \"{secret}")),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(
        serde_json::from_str::<Value>(&text).unwrap(),
        json!({ "error": "malformed request" })
    );
    assert!(!text.contains(secret));

    let (status, v) = send(&s.router, &with(base(), "v", json!(2))).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(v, json!({ "error": "unsupported protocol version" }));

    // A field of the wrong type, and a missing one.
    let (status, v) = send(&s.router, &with(base(), "db", json!([secret]))).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(v, json!({ "error": "malformed request" }));
    let mut missing = base();
    missing.as_object_mut().unwrap().remove("db");
    let (status, v) = send(&s.router, &missing).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(v, json!({ "error": "malformed request" }));

    // A result value that is neither null, a number nor a string.
    let result =
        json!({ "job": "1-1", "results": [{ "columns": ["c"], "rows": [[{ "k": secret }]] }] });
    let (status, v) = send(&s.router, &with(base(), "result", result)).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(!v.to_string().contains(secret), "{v}");
    assert!(v["error"].as_str().unwrap().contains("result"), "{v}");
    assert!(s.hub.contacts().is_empty());
}

#[tokio::test]
async fn an_oversized_body_is_413() {
    let s = setup(1024, Duration::from_secs(2));
    let big = with(base(), "tenant", json!("t".repeat(2000)));
    let (status, _, text) = call(&s.router, post(Some(TOKEN), big.to_string())).await;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
    assert!(!text.contains("ttttt"));
    // With a length header too: refused before the body is read.
    let req = Request::post("/v1/ingest")
        .header(header::AUTHORIZATION, format!("Bearer {TOKEN}"))
        .header(header::CONTENT_LENGTH, big.to_string().len())
        .body(Body::from(big.to_string()))
        .unwrap();
    let (status, _, _) = call(&s.router, req).await;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
    let (status, _) = send(&s.router, &base()).await;
    assert_eq!(status, StatusCode::OK);
}

#[tokio::test]
async fn db_and_tenant_names_with_control_characters_are_400() {
    let s = setup(1 << 20, Duration::from_secs(2));
    for (key, value) in [
        ("db", json!("a\nb")),
        ("db", json!("a\u{7f}")),
        ("db", json!("")),
        ("db", json!("d".repeat(513))),
        ("tenant", json!("t\u{0}")),
        ("tenant", json!("")),
        ("tenant", json!("t".repeat(257))),
    ] {
        let (status, v) = send(&s.router, &with(base(), key, value.clone())).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{key} = {value}");
        assert!(v["error"].as_str().unwrap().starts_with(key), "{v}");
    }
    assert!(s.hub.contacts().is_empty());
    // The longest allowed names pass.
    let long = with(base(), "db", json!("d".repeat(512)));
    let long = with(long, "tenant", json!("é".repeat(128)));
    let (status, _) = send(&s.router, &long).await;
    assert_eq!(status, StatusCode::OK);
}

#[tokio::test]
async fn a_full_buffer_answers_429_with_retry_after_but_still_takes_results() {
    let s = setup(1 << 20, Duration::from_millis(1500));
    s.used.store(100, Ordering::SeqCst);
    let (status, headers, text) = call(
        &s.router,
        post(Some(TOKEN), with(base(), "wake", json!(true)).to_string()),
    )
    .await;
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(
        serde_json::from_str::<Value>(&text).unwrap(),
        json!({ "error": "buffer full", "retry_after_ms": 1500 })
    );
    assert_eq!(headers[header::RETRY_AFTER], "2");
    assert!(s.hub.contacts().is_empty(), "a refused wake reaches no hub");

    // A result still reaches the hub (which answers 503 for a job it does
    // not wait for, so the SDK retries), and so does a control operation.
    let result = json!({ "job": "0-1", "results": [{ "columns": ["n"], "rows": [[1]] }] });
    let (status, v) = send(&s.router, &with(base(), "result", result)).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(
        v,
        json!({ "error": "the job result was not accepted, retry" })
    );
    let (status, v) = send(&s.router, &with(base(), "op", json!("resume"))).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(v, json!({ "ok": true }));

    s.used.store(99, Ordering::SeqCst);
    let (status, _) = send(&s.router, &base()).await;
    assert_eq!(status, StatusCode::OK);
}

#[tokio::test]
async fn a_closed_hub_answers_503() {
    let s = setup(1 << 20, Duration::from_secs(2));
    // A request held when the server stops gets 503, not idle.
    let held = {
        let router = s.router.clone();
        tokio::spawn(async move { send(&router, &with(base(), "wake", json!(true))).await })
    };
    while !s.hub.has_holder("a") {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    s.hub.close();
    let (status, v) = held.await.unwrap();
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(v["error"], "server is stopping");
    for body in [
        with(base(), "op", json!("pause")),
        base(),
        with(base(), "wake", json!(true)),
    ] {
        let (status, v) = send(&s.router, &body).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
        assert!(v["error"].is_string(), "{v}");
    }
}

#[tokio::test]
async fn a_failed_turn_answers_the_held_request_503() {
    let s = setup(1 << 20, Duration::from_secs(2));
    let held = {
        let router = s.router.clone();
        tokio::spawn(async move { send(&router, &with(base(), "wake", json!(true))).await })
    };
    while !s.hub.has_holder("a") {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    s.hub.turn_ended(
        "a",
        TurnReport {
            read: 0,
            confirmed: None,
            more: false,
            failed: true,
            started: tokio::time::Instant::now(),
        },
    );
    let (status, v) = held.await.unwrap();
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(v["error"], "the work on the database failed, retry");
}

#[tokio::test]
async fn healthz_answers_ok() {
    let s = setup(1 << 20, Duration::from_secs(2));
    let req = Request::get("/healthz").body(Body::empty()).unwrap();
    let (status, _, text) = call(&s.router, req).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(text, "ok");
}

#[test]
fn token_comparison_needs_equal_bytes() {
    let auth = StaticTokens::new(Some(TOKEN.to_owned()), None, None);
    assert!(auth.push_allowed(TOKEN, "app"));
    assert!(auth.push_allowed(TOKEN, "any"));
    assert!(!auth.push_allowed(&TOKEN[..TOKEN.len() - 1], "app"));
    assert!(!auth.push_allowed(&format!("{TOKEN}0"), "app"));
    assert!(!auth.push_allowed(&TOKEN.to_uppercase(), "app"));
    assert!(!auth.push_allowed("", "app"));
    let none = StaticTokens::new(None, None, None);
    assert!(!none.push_allowed("", "app"));
    assert!(!none.push_allowed(TOKEN, "app"));
}

#[test]
fn admin_token_is_not_a_query_token() {
    let auth = StaticTokens::new(
        Some(TOKEN.to_owned()),
        Some("query-token-0123456789".to_owned()),
        Some("admin-token-0123456789".to_owned()),
    );
    assert!(auth.admin_allowed("admin-token-0123456789"));
    assert!(!auth.admin_allowed("query-token-0123456789"));
    assert!(!auth.admin_allowed(TOKEN));
    assert!(!auth.admin_allowed(""));
    assert!(auth.query_allowed("query-token-0123456789"));
    assert!(!auth.query_allowed("admin-token-0123456789"));
    assert!(!auth.push_allowed("admin-token-0123456789", "app"));
    let none = StaticTokens::new(None, None, None);
    assert!(!none.admin_allowed(""));
    assert!(!none.admin_allowed("admin-token-0123456789"));
}

const QUERY_TOKEN: &str = "router-query-token-0123456789";
const ADMIN_TOKEN: &str = "router-admin-token-0123456789";

/// A status service with a fixed report.
struct FixedStatus(Value);

impl StatusService for FixedStatus {
    fn report(&self) -> Value {
        self.0.clone()
    }

    fn metrics(&self) -> String {
        "# TYPE herdlake_buffer_bytes gauge\nherdlake_buffer_bytes 0\n".to_owned()
    }

    fn dbs(&self, query: &DbsQuery) -> Result<Value, String> {
        if query.q == "down" {
            return Err("the registry cannot be reached".to_owned());
        }
        Ok(
            json!({ "status": query.status, "q": query.q, "offset": query.offset, "limit": query.limit }),
        )
    }
}

#[tokio::test]
async fn databases_are_listed_with_the_admin_token() {
    let r = status_router(Some(json!({})));
    for auth in [None, Some(format!("Bearer {QUERY_TOKEN}"))] {
        let (status, _, _) = call(&r, get("/v1/dbs", auth)).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
    }
    let admin = || Some(format!("Bearer {ADMIN_TOKEN}"));
    let (status, _, text) = call(
        &r,
        get("/v1/dbs?status=problem&q=a%20b&offset=50&limit=10", admin()),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{text}");
    let v: Value = serde_json::from_str(&text).unwrap();
    assert_eq!(
        v,
        json!({ "status": "problem", "q": "a b", "offset": 50, "limit": 10 })
    );
    let (status, _, _) = call(&r, get("/v1/dbs", admin())).await;
    assert_eq!(status, StatusCode::OK);
    let (status, _, _) = call(&r, get("/v1/dbs?offset=x", admin())).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let (status, _, text) = call(&r, get("/v1/dbs?q=down", admin())).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{text}");
    let (status, _, _) = call(&status_router(None), get("/v1/dbs", admin())).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

fn status_router(report: Option<Value>) -> Router {
    admin_router(report, None)
}

fn admin_router(report: Option<Value>, publish: Option<Option<bool>>) -> Router {
    let state = ServerState {
        endpoints: Vec::new(),
        auth: Arc::new(StaticTokens::new(
            Some(TOKEN.to_owned()),
            Some(QUERY_TOKEN.to_owned()),
            Some(ADMIN_TOKEN.to_owned()),
        )),
        load: Arc::new(|| (0, 100)),
        max_body_bytes: 1 << 20,
        retry_after: Duration::from_secs(1),
        query: None,
        status: report.map(|r| Arc::new(FixedStatus(r)) as Arc<dyn StatusService>),
        publish: publish.map(|p| Arc::new(FixedTrigger(p)) as Arc<dyn PublishTrigger>),
        syncing_stopped: None,
    };
    router(state)
}

fn get(path: &str, authorization: Option<String>) -> Request<Body> {
    let mut r = Request::get(path);
    if let Some(a) = authorization {
        r = r.header(header::AUTHORIZATION, a);
    }
    r.body(Body::empty()).unwrap()
}

fn basic(user: &str, password: &str) -> String {
    use base64::Engine;
    let raw = format!("{user}:{password}");
    format!(
        "Basic {}",
        base64::engine::general_purpose::STANDARD.encode(raw)
    )
}

#[tokio::test]
async fn status_routes_need_the_admin_token() {
    let r = status_router(Some(json!({ "generated_at": "now", "sources": [] })));
    for path in ["/status", "/v1/status", "/metrics"] {
        for auth in [
            None,
            Some(format!("Bearer {QUERY_TOKEN}")),
            Some(format!("Bearer {TOKEN}")),
            Some(format!("Bearer {ADMIN_TOKEN}x")),
            Some(basic("admin", QUERY_TOKEN)),
            Some(basic(ADMIN_TOKEN, "")),
            Some("Basic !!!".to_owned()),
        ] {
            let (status, headers, text) = call(&r, get(path, auth.clone())).await;
            assert_eq!(status, StatusCode::UNAUTHORIZED, "{path} {auth:?}");
            assert!(!text.contains(ADMIN_TOKEN), "{text}");
            if path == "/status" {
                let challenge = headers[header::WWW_AUTHENTICATE].to_str().unwrap();
                assert!(challenge.starts_with("Basic "), "{challenge}");
            }
        }
        for auth in [
            format!("Bearer {ADMIN_TOKEN}"),
            basic("admin", ADMIN_TOKEN),
            basic("anyone-at-all", ADMIN_TOKEN),
            basic("", ADMIN_TOKEN),
        ] {
            let (status, headers, text) = call(&r, get(path, Some(auth.clone()))).await;
            assert_eq!(status, StatusCode::OK, "{path} {auth}: {text}");
            let ct = headers[header::CONTENT_TYPE].to_str().unwrap();
            match path {
                "/status" => {
                    assert!(ct.starts_with("text/html"), "{ct}");
                    assert!(
                        text.contains(r#"<meta http-equiv="refresh" content="10">"#),
                        "{text}"
                    );
                    assert!(!text.contains("<script"), "{text}");
                }
                "/v1/status" => {
                    assert!(ct.starts_with("application/json"), "{ct}");
                    let v: Value = serde_json::from_str(&text).unwrap();
                    assert_eq!(v["generated_at"], "now");
                }
                _ => {
                    assert!(ct.starts_with("text/plain"), "{ct}");
                    assert!(text.contains("herdlake_buffer_bytes 0"), "{text}");
                }
            }
        }
    }
    // Without an admin token the routes do not exist.
    let off = status_router(None);
    for path in ["/status", "/v1/status", "/metrics"] {
        let (status, _, _) = call(&off, get(path, Some(format!("Bearer {ADMIN_TOKEN}")))).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{path}");
        let (status, _, _) = call(&off, get(path, None)).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{path}");
    }
    // Health checks need no token either way.
    let (status, _, _) = call(&r, get("/healthz", None)).await;
    assert_eq!(status, StatusCode::OK);
}

#[tokio::test]
async fn html_escapes_everything() {
    let evil = "<script>alert(1)</script>";
    let error = r#"bad "quote" & <tag> it's"#;
    let report = json!({
        "generated_at": "2026-12-20T00:00:00Z",
        "sources": [{ "name": evil, "kind": "sqlite", "hints": [evil] }],
        "problems": {
            "errors": { "total": 1, "items": [{ "source": evil, "db": evil, "error": error }] },
            "mismatches": { "total": 1, "items": [{ "source": "s", "table": evil, "rows": 3 }] },
        },
        evil: { evil: error },
    });
    let r = status_router(Some(report));
    let (status, _, text) = call(&r, get("/status", Some(format!("Bearer {ADMIN_TOKEN}")))).await;
    assert_eq!(status, StatusCode::OK);
    assert!(!text.contains("<script"), "{text}");
    assert!(!text.contains(r#""quote""#), "{text}");
    assert!(!text.contains("& <tag>"), "{text}");
    assert!(!text.contains("it's"), "{text}");
    assert!(
        text.contains("&lt;script&gt;alert(1)&lt;/script&gt;"),
        "{text}"
    );
    assert!(
        text.contains("bad &quot;quote&quot; &amp; &lt;tag&gt; it&#39;s"),
        "{text}"
    );
}

struct FixedTrigger(Option<bool>);

impl PublishTrigger for FixedTrigger {
    fn trigger(&self) -> Option<bool> {
        self.0
    }
}

#[tokio::test]
async fn publish_now_answers_by_token_and_publisher() {
    let request = |token: &str| {
        Request::post("/v1/admin/publish")
            .header(header::AUTHORIZATION, format!("Bearer {token}"))
            .body(Body::empty())
            .unwrap()
    };
    let report = || Some(json!({}));
    let cases = [
        (None, Some(Some(true)), ADMIN_TOKEN, 404, "disabled"),
        (report(), Some(Some(true)), QUERY_TOKEN, 401, "admin token"),
        (report(), None, ADMIN_TOKEN, 404, "publishing is off"),
        (
            report(),
            Some(None),
            ADMIN_TOKEN,
            503,
            "publishing is starting",
        ),
        (
            report(),
            Some(Some(true)),
            ADMIN_TOKEN,
            202,
            "\"started\":true",
        ),
        (
            report(),
            Some(Some(false)),
            ADMIN_TOKEN,
            202,
            "\"started\":false",
        ),
    ];
    for (status, publish, token, code, text) in cases {
        let (got, _, body) = call(&admin_router(status, publish), request(token)).await;
        assert_eq!(got.as_u16(), code, "{body}");
        assert!(body.contains(text), "{body}");
    }
}

#[tokio::test]
async fn while_syncing_is_stopped_push_is_503_with_retry_at_and_publish_409() {
    let mut s = setup(1 << 20, Duration::from_secs(2));
    // The same router, rebuilt with syncing stopped for 6 h.
    let state = ServerState {
        endpoints: vec![PushEndpoint {
            source: "app".to_owned(),
            kind: SourceKind::Sqlite,
            hub: s.hub.clone(),
        }],
        auth: Arc::new(StaticTokens::new(
            Some(TOKEN.to_owned()),
            None,
            Some(ADMIN_TOKEN.to_owned()),
        )),
        load: Arc::new(|| (0, 100)),
        max_body_bytes: 1 << 20,
        retry_after: Duration::from_secs(1),
        query: None,
        status: Some(Arc::new(FixedStatus(json!({}))) as Arc<dyn StatusService>),
        publish: Some(Arc::new(FixedTrigger(Some(true))) as Arc<dyn PublishTrigger>),
        syncing_stopped: Some(Duration::from_secs(6 * 3600)),
    };
    s.router = router(state);
    let now = || {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64
    };
    let before = now();
    let (status, v) = send(&s.router, &base()).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(v["error"], "syncing is stopped");
    let at = v["retry_at_ms"].as_u64().unwrap();
    let six_h = 6 * 3600 * 1000;
    assert!(at >= before + six_h && at <= now() + six_h, "{v}");
    assert!(s.hub.contacts().is_empty(), "the hub is never reached");
    // A wrong token is still refused as such.
    let (status, _, _) = call(&s.router, post(Some("wrong-token"), base().to_string())).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    let req = Request::post("/v1/admin/publish")
        .header(header::AUTHORIZATION, format!("Bearer {ADMIN_TOKEN}"))
        .body(Body::empty())
        .unwrap();
    let (status, _, body) = call(&s.router, req).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert!(body.contains("syncing is stopped"), "{body}");
}
