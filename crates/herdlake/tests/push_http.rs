//! Push ingest through the real binary: `serve` listens for the SDK
//! protocol and the testkit [`Agent`] plays the SDK on a SQLite file.

mod common;

use std::path::Path;
use std::time::{Duration, Instant};

use common::{Lake, Serve, sqlite_dbs, sqlite_rows};
use herdlake_lake::Registry;
use herdlake_testkit::push::Agent;
use herdlake_testkit::sqlite_dir;
use serde_json::json;

const TOKEN: &str = "push-http-test-token-0123456789";

fn push_config() -> String {
    format!(
        "[server]\nlisten = \"127.0.0.1:0\"\npush_token = {TOKEN:?}\nhold_ms = 500\njob_timeout_s = 5\n\n\
         [ingest]\ncommit_interval_ms = 200\n\n\
         [[source]]\nname = \"app\"\nkind = \"sqlite\"\nmode = \"push\"\n\
         min_interval_ms = 100\ndiscover_interval_s = 1\n"
    )
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
}

/// The address `serve` logged it listens on.
fn listening(serve: &Serve) -> String {
    let start = Instant::now();
    loop {
        let log = serve.log_text();
        if let Some(at) = log.find("listening on ") {
            let rest = &log[at + "listening on ".len()..];
            let end = rest
                .find(|c: char| c.is_whitespace() || c == '"')
                .unwrap_or(rest.len());
            return format!("http://{}", &rest[..end]);
        }
        assert!(
            start.elapsed() < Duration::from_secs(60),
            "serve did not listen; log:\n{log}"
        );
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// SIGTERM, and a clean exit.
fn stop(serve: Serve) {
    let log = serve.log.clone();
    let status = serve.stop();
    assert!(
        status.success(),
        "serve exited with {status}; log:\n{}",
        std::fs::read_to_string(log).unwrap_or_default()
    );
}

fn agent(url: &str, dir: &Path, db: &str) -> Agent {
    Agent::new(url, TOKEN, "app", db, dir.join(format!("{db}.db")))
}

/// Runs sessions until the lake holds the rows of the file.
fn sync_until_match(rt: &tokio::runtime::Runtime, lake: &Lake, a: &Agent, dir: &Path) {
    let names = [a.db.clone()];
    let start = Instant::now();
    loop {
        rt.block_on(a.sync(Duration::from_secs(10))).unwrap();
        let (s, l) = (sqlite_rows(dir, &names), lake.lake_rows("app"));
        if s == l {
            return;
        }
        assert!(
            start.elapsed() < Duration::from_secs(60),
            "the lake does not match the file: {} file rows, {} lake rows",
            s.len(),
            l.len()
        );
        std::thread::sleep(Duration::from_millis(200));
    }
}

#[test]
fn an_agent_syncs_a_database_end_to_end() {
    let dir = sqlite_dir();
    sqlite_dbs(dir.path(), &["a".to_owned()], 50);
    let lake = Lake::new(&push_config());
    let serve = lake.serve("serve.log", &[]);
    let url = listening(&serve);
    let rt = runtime();
    let health = rt
        .block_on(async { reqwest::get(format!("{url}/healthz")).await?.text().await })
        .unwrap();
    assert_eq!(health, "ok");

    let a = agent(&url, dir.path(), "a");
    let jobs = a.record_jobs();
    sync_until_match(&rt, &lake, &a, dir.path());
    assert!(!jobs.lock().unwrap().is_empty());

    let conn = rusqlite::Connection::open(dir.path().join("a.db")).unwrap();
    conn.execute_batch(
        "INSERT INTO items (v, n) VALUES ('new', 1); \
         UPDATE items SET v = 'changed' WHERE id = 2; DELETE FROM items WHERE id = 3;",
    )
    .unwrap();
    sync_until_match(&rt, &lake, &a, dir.path());
    let run = rt.block_on(a.sync(Duration::from_secs(10))).unwrap();
    assert!(run.idle);

    let mut registry = Registry::connect(&lake.db.url, "default").unwrap();
    let rows = registry.dbs("app").unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].db, "a");
    assert!(rows[0].installed);
    stop(serve);
}

#[test]
fn rejected_requests_register_nothing() {
    let lake = Lake::new(&push_config());
    let serve = lake.serve("serve.log", &[]);
    let url = listening(&serve);
    let rt = runtime();
    let dir = sqlite_dir();
    let good = agent(&url, dir.path(), "x");
    let wrong = Agent::new(
        &url,
        "wrong-token-0123456789",
        "app",
        "x",
        dir.path().join("x.db"),
    );
    let body = json!({ "v": 1, "source": "app", "db": "x", "kind": "sqlite", "wake": true });
    let (status, _) = rt.block_on(wrong.send(body.clone())).unwrap();
    assert_eq!(status, 401);
    for (key, value) in [
        ("kind", json!("d1")),
        ("source", json!("other")),
        ("v", json!(2)),
        ("db", json!("x\n")),
    ] {
        let mut b = body.clone();
        b[key] = value;
        let (status, _) = rt.block_on(good.send(b)).unwrap();
        assert_eq!(status, 400, "{key}");
    }
    assert_eq!(rt.block_on(wrong.control("pause")).unwrap(), 401);
    std::thread::sleep(Duration::from_secs(3));
    let mut registry = Registry::connect(&lake.db.url, "default").unwrap();
    assert!(registry.dbs("app").unwrap().is_empty());
    stop(serve);
}

#[test]
fn install_and_uninstall_refuse_push_sources() {
    let lake = Lake::new(&push_config());
    for args in [
        &["install"][..],
        &["install", "--source", "app"],
        &["uninstall"],
        &["uninstall", "--source", "app", "--db", "a"],
    ] {
        let out = lake.run(args);
        assert_eq!(out.status.code(), Some(2), "{args:?}");
        let err = String::from_utf8_lossy(&out.stderr);
        assert!(
            err.contains(
                "source \"app\" uses mode \"push\": its databases are installed by serve when the SDK connects and uninstalled with the SDK's uninstall()"
            ),
            "{args:?}: {err}"
        );
    }
}

#[test]
fn the_push_token_never_appears_in_the_log() {
    let dir = sqlite_dir();
    sqlite_dbs(dir.path(), &["a".to_owned()], 5);
    let lake = Lake::new(&push_config());
    let serve = lake.serve(
        "serve.log",
        &[("HERDLAKE_LOG", "debug,postgres=warn,tokio_postgres=warn")],
    );
    let url = listening(&serve);
    let rt = runtime();
    let a = agent(&url, dir.path(), "a");
    sync_until_match(&rt, &lake, &a, dir.path());
    let wrong_token = "wrong-but-long-token-9876543210";
    let wrong = Agent::new(&url, wrong_token, "app", "a", dir.path().join("a.db"));
    let (status, reply) = rt
        .block_on(wrong.send(json!({ "v": 1, "source": "app", "db": "a", "kind": "sqlite" })))
        .unwrap();
    assert_eq!(status, 401);
    assert!(!reply.to_string().contains(wrong_token));
    let (status, reply) = rt
        .block_on(a.send(json!({ "v": 1, "source": "app", "db": "a", "kind": TOKEN })))
        .unwrap();
    assert_eq!(status, 400);
    assert!(!reply.to_string().contains(TOKEN));
    let log_path = serve.log.clone();
    stop(serve);
    let log = std::fs::read_to_string(log_path).unwrap();
    assert!(log.contains("listening on"));
    assert!(!log.contains(TOKEN), "the push token is in the log");
    assert!(
        !log.contains(wrong_token),
        "a presented token is in the log"
    );
}

#[test]
fn a_listen_address_in_use_is_a_config_error() {
    let taken = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = taken.local_addr().unwrap().to_string();
    let lake = Lake::new(&push_config().replace("127.0.0.1:0", &addr));
    let mut serve = lake.serve("serve.log", &[]);
    let status = serve
        .wait_exit(Duration::from_secs(60))
        .expect("serve exits when it cannot listen");
    assert_eq!(status.code(), Some(2), "{}", serve.log_text());
    assert!(serve.log_text().contains(&addr), "{}", serve.log_text());
    drop(taken);
}

#[test]
fn serve_listens_without_push_sources() {
    let dir = sqlite_dir();
    sqlite_dbs(dir.path(), &["a".to_owned()], 3);
    let lake = Lake::new(&common::sqlite_source("files", dir.path(), ""));
    let serve = lake.serve("serve.log", &[]);
    let url = listening(&serve);
    let rt = runtime();
    let (status, body) = rt.block_on(async {
        let r = reqwest::get(format!("{url}/healthz")).await.unwrap();
        (r.status().as_u16(), r.text().await.unwrap())
    });
    assert_eq!(status, 200);
    assert_eq!(body, "ok");
    assert!(
        serve
            .log_text()
            .contains("query disabled: no server.query_token"),
        "{}",
        serve.log_text()
    );
    stop(serve);
}
