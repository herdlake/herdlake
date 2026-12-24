//! `serve --query-only`: queries over the lake as it is, no source reads,
//! no push processing, no commits.

mod common;

use std::net::SocketAddr;
use std::path::Path;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use common::*;
use herdlake_testkit::sqlite_dir;
use serde_json::{Value, json};

const ADMIN: &str = "hl-test-admin-token-0002";
const QUERY: &str = "hl-test-query-token-0002";
const PUSH: &str = "hl-test-push-token-00002";

fn config(dir: &Path) -> String {
    format!(
        "[server]\nlisten = \"127.0.0.1:0\"\npg_listen = \"127.0.0.1:0\"\n\
         push_token = {PUSH:?}\nquery_token = {QUERY:?}\nadmin_token = {ADMIN:?}\n\n\
         [ingest]\ncommit_interval_ms = 200\n\n{}\n{}",
        sqlite_source("src", dir, "auto_install = true"),
        push_source("app", ""),
    )
}

fn client() -> reqwest::blocking::Client {
    reqwest::blocking::Client::builder()
        .timeout(Duration::from_secs(30))
        .build()
        .unwrap()
}

/// `POST /v1/query`: the status and the JSON body.
fn query(addr: SocketAddr, sql: &str) -> (u16, Value) {
    let resp = client()
        .post(format!("http://{addr}/v1/query"))
        .bearer_auth(QUERY)
        .json(&json!({ "sql": sql }))
        .send()
        .unwrap();
    (resp.status().as_u16(), resp.json().unwrap())
}

fn status(addr: SocketAddr) -> Value {
    let resp = client()
        .get(format!("http://{addr}/v1/status"))
        .bearer_auth(ADMIN)
        .send()
        .unwrap();
    assert_eq!(resp.status().as_u16(), 200);
    resp.json().unwrap()
}

/// The newest snapshot of the lake; `None` without a catalog.
fn snapshot(lake: &Lake) -> Option<i64> {
    let mut pg = postgres::Client::connect(&lake.db.url, postgres::NoTls).unwrap();
    let exists: bool = pg
        .query_one(
            "SELECT to_regclass('public.ducklake_snapshot') IS NOT NULL",
            &[],
        )
        .unwrap()
        .get(0);
    exists.then(|| {
        pg.query_one("SELECT max(snapshot_id) FROM public.ducklake_snapshot", &[])
            .unwrap()
            .get(0)
    })
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

/// A push request is refused with when to come back: about 6 h from now.
fn assert_push_refused(addr: SocketAddr) {
    let before = now_ms();
    let resp = client()
        .post(format!("http://{addr}/v1/ingest"))
        .bearer_auth(PUSH)
        .json(&json!({ "v": 1, "source": "app", "kind": "sqlite", "db": "x" }))
        .send()
        .unwrap();
    assert_eq!(resp.status().as_u16(), 503);
    let body: Value = resp.json().unwrap();
    assert_eq!(body["error"], "syncing is stopped", "{body}");
    let at = body["retry_at_ms"].as_u64().expect("retry_at_ms");
    let six_h = 6 * 3600 * 1000;
    assert!(
        at >= before + six_h && at <= now_ms() + six_h,
        "retry_at_ms {at}"
    );
}

#[test]
fn query_only_serves_queries_and_reads_nothing() {
    let dir = sqlite_dir();
    let conn = rusqlite::Connection::open(dir.path().join("a.db")).unwrap();
    conn.execute_batch(&format!(
        "{TABLE_SQL}; INSERT INTO items VALUES (1, 'one', 1), (2, 'two', 2);"
    ))
    .unwrap();
    let lake = Lake::new(&config(dir.path()));
    let names = ["a".to_owned()];

    let serve = lake.serve("serve.log", &[]);
    wait_match(
        "the first sync",
        Duration::from_secs(60),
        || sqlite_rows(dir.path(), &names),
        || lake.lake_rows("src"),
    );
    assert!(serve.stop().success());
    let committed = lake.lake_rows("src");
    let before = snapshot(&lake).expect("a snapshot");

    // Newer rows the query-only serve must not read.
    conn.execute_batch("INSERT INTO items VALUES (3, 'three', 3);")
        .unwrap();

    let serve = Serve::start_args(
        &lake.config,
        &lake.log("query-only.log"),
        &["--query-only"],
        &[],
    );
    serve.wait_ready(Duration::from_secs(60));
    let addr = serve.listen_addr(Duration::from_secs(5));

    let (code, body) = query(addr, "SELECT id FROM src.items ORDER BY id");
    assert_eq!(code, 200, "{body}");
    let ids: Vec<i64> = body["rows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r[0].as_i64().unwrap())
        .collect();
    assert_eq!(ids, vec![1, 2]);

    assert_push_refused(addr);

    let (code, body) = {
        let resp = client()
            .post(format!("http://{addr}/v1/admin/publish"))
            .bearer_auth(ADMIN)
            .send()
            .unwrap();
        (resp.status().as_u16(), resp.text().unwrap())
    };
    // No [iceberg] section: publishing is off.
    assert_eq!(code, 404, "{body}");

    std::thread::sleep(Duration::from_secs(3));
    assert_eq!(snapshot(&lake), Some(before), "the lake got a commit");
    assert_eq!(lake.lake_rows("src"), committed);
    let report = status(addr);
    assert_eq!(report["mode"], "query-only", "{report}");
    let src = report["sources"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["name"] == "src")
        .unwrap();
    assert_eq!(src["polls"], 0, "{report}");
    assert_eq!(src["changes"], 0, "{report}");

    let log = serve.log.clone();
    let code = serve.stop();
    assert!(
        code.success(),
        "{code}; log:\n{}",
        std::fs::read_to_string(log).unwrap_or_default()
    );
    assert_eq!(snapshot(&lake), Some(before));
}

#[test]
fn query_only_on_a_new_lake_creates_nothing() {
    let dir = sqlite_dir();
    let conn = rusqlite::Connection::open(dir.path().join("a.db")).unwrap();
    conn.execute_batch(&format!(
        "{TABLE_SQL}; INSERT INTO items VALUES (1, 'one', 1);"
    ))
    .unwrap();
    let lake = Lake::new(&config(dir.path()));
    let serve = Serve::start_args(
        &lake.config,
        &lake.log("query-only.log"),
        &["--query-only"],
        &[],
    );
    serve.wait_ready(Duration::from_secs(60));
    let addr = serve.listen_addr(Duration::from_secs(5));

    let (code, body) = query(addr, "SELECT id FROM src.items");
    assert_eq!(code, 400, "{body}");
    assert_eq!(body["error"], "the lake has no tables yet", "{body}");
    assert_push_refused(addr);
    assert_eq!(status(addr)["mode"], "query-only");

    std::thread::sleep(Duration::from_secs(2));
    assert!(serve.stop().success());
    assert_eq!(snapshot(&lake), None, "the lake was created");
}

#[test]
fn query_only_conflicts_with_until_caught_up() {
    let dir = sqlite_dir();
    let lake = Lake::new(&config(dir.path()));
    let out = lake.run(&["serve", "--query-only", "--until-caught-up"]);
    assert_eq!(out.status.code(), Some(2));
}

#[test]
fn normal_serve_reports_its_mode() {
    let dir = sqlite_dir();
    let lake = Lake::new(&config(dir.path()));
    let serve = lake.serve("serve.log", &[]);
    serve.wait_ready(Duration::from_secs(60));
    let addr = serve.listen_addr(Duration::from_secs(5));
    assert_eq!(status(addr)["mode"], "sync");
    assert!(serve.stop().success());
}

/// A lake that exists but cannot be opened is not mistaken for a new one:
/// `serve --query-only` exits with the cause instead of answering "no
/// tables yet" for the whole run.
#[test]
fn query_only_on_a_broken_lake_exits_with_the_cause() {
    let dir = sqlite_dir();
    let conn = rusqlite::Connection::open(dir.path().join("a.db")).unwrap();
    conn.execute_batch(&format!(
        "{TABLE_SQL}; INSERT INTO items VALUES (1, 'one', 1);"
    ))
    .unwrap();
    let lake = Lake::new(&config(dir.path()));
    let names = ["a".to_owned()];
    let serve = lake.serve("serve.log", &[]);
    wait_match(
        "the first sync",
        Duration::from_secs(60),
        || sqlite_rows(dir.path(), &names),
        || lake.lake_rows("src"),
    );
    assert!(serve.stop().success());
    // The catalog is there, but DuckLake can no longer attach it.
    let mut pg = postgres::Client::connect(&lake.db.url, postgres::NoTls).unwrap();
    pg.batch_execute("DROP TABLE public.ducklake_metadata")
        .unwrap();

    let mut serve = Serve::start_args(
        &lake.config,
        &lake.log("query-only.log"),
        &["--query-only"],
        &[],
    );
    let status = serve
        .wait_exit(Duration::from_secs(60))
        .unwrap_or_else(|| panic!("serve kept running; log:\n{}", serve.log_text()));
    let log = serve.log_text();
    assert_eq!(status.code(), Some(1), "{log}");
    assert!(!log.contains("herdlake is serving"), "{log}");
    assert!(!log.contains("no tables yet"), "{log}");
    assert!(
        log.contains("opening the query engine over the lake")
            && log.contains("attaching the lake failed"),
        "{log}"
    );
}
