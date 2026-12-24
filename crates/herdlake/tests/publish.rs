//! Publishing the lake as Iceberg tables: the publish thread of `serve`
//! and `herdlake publish`. Needs the s3 (34900) and iceberg REST (34902)
//! services from `validation/compose.yml`, and `uv` for PyIceberg.

mod common;

use std::io::{BufRead, BufReader, Write};
use std::net::{SocketAddr, TcpListener};
use std::time::{Duration, Instant};

use common::iceberg::*;
use common::*;
use herdlake_testkit::sqlite_dir;
use serde_json::{Value, json};

/// Quick commits and folds.
const INGEST: &str = "[ingest]\ncommit_interval_ms = 200\nfold_interval_ms = 400\n\n";

/// The publish interval of the test serves (debug builds only).
const FAST: (&str, &str) = ("HERDLAKE_TEST_PUBLISH_INTERVAL_MS", "2000");

fn body(dir: &std::path::Path, iceberg: &str) -> String {
    format!(
        "{INGEST}{}\n{iceberg}",
        sqlite_source("files", dir, "auto_install = true")
    )
}

fn assert_no_secrets(what: &str, text: &str) {
    for secret in secrets() {
        assert!(!text.contains(secret), "{what} holds a secret:\n{text}");
    }
}

#[test]
fn serve_publishes_every_interval() {
    let dir = sqlite_dir();
    let dbs = names("db", 3);
    sqlite_dbs(dir.path(), &dbs, 50);
    let prefix = unique_prefix();
    let lake = Lake::new(&body(dir.path(), &iceberg_section(ICEBERG_URI, &prefix)));
    let ice = Iceberg::new(&prefix, lake.dir.path());

    let serve = lake.serve("serve.log", &[FAST]);
    serve.wait_ready(Duration::from_secs(60));
    let writer = Writer::sqlite(dir.path(), &dbs, 7, Duration::from_millis(10));
    std::thread::sleep(Duration::from_secs(3));
    let changes = writer.stop();
    assert!(changes > 0);
    wait_published(
        "after the writes",
        &ice,
        &lake.config(),
        "files",
        Duration::from_secs(10),
        || sqlite_rows(dir.path(), &dbs),
    );

    // More writes, another pass.
    let writer = Writer::sqlite(dir.path(), &dbs, 8, Duration::from_millis(10));
    std::thread::sleep(Duration::from_secs(2));
    writer.stop();
    wait_published(
        "after more writes",
        &ice,
        &lake.config(),
        "files",
        Duration::from_secs(10),
        || sqlite_rows(dir.path(), &dbs),
    );
    assert!(serve.stop().success(), "{}", serve_log(&lake, "serve.log"));
    assert_no_secrets("the serve log", &serve_log(&lake, "serve.log"));
}

/// Final review minor 2: a pass that panics fails that pass only; the
/// publish thread goes on and the next pass publishes.
#[test]
fn a_panicking_pass_does_not_stop_publishing() {
    let dir = sqlite_dir();
    let dbs = names("db", 2);
    sqlite_dbs(dir.path(), &dbs, 20);
    let prefix = unique_prefix();
    let lake = Lake::new(&body(dir.path(), &iceberg_section(ICEBERG_URI, &prefix)));
    let ice = Iceberg::new(&prefix, lake.dir.path());
    let serve = lake.serve(
        "panic.log",
        &[FAST, ("HERDLAKE_FAILPOINT", "publish_pass_panic")],
    );
    serve.wait_ready(Duration::from_secs(60));
    wait_published(
        "after the panicking pass",
        &ice,
        &lake.config(),
        "files",
        Duration::from_secs(60),
        || sqlite_rows(dir.path(), &dbs),
    );
    let log = serve.log_text();
    assert!(log.contains("failpoint publish_pass_panic"), "{log}");
    assert!(log.contains("the publish pass panicked"), "{log}");
    assert!(serve.stop().success(), "{}", serve_log(&lake, "panic.log"));
}

fn serve_log(lake: &Lake, name: &str) -> String {
    std::fs::read_to_string(lake.log(name)).unwrap_or_default()
}

#[test]
fn publish_command_works_with_and_without_serve() {
    let dir = sqlite_dir();
    let dbs = names("db", 3);
    sqlite_dbs(dir.path(), &dbs, 40);
    let prefix = unique_prefix();
    let lake = Lake::new(&body(dir.path(), &iceberg_section(ICEBERG_URI, &prefix)));
    let ice = Iceberg::new(&prefix, lake.dir.path());

    // Ingest without publishing (the default interval is 60 s), then stop.
    let serve = lake.serve("ingest.log", &[]);
    serve.wait_ready(Duration::from_secs(60));
    let writer = Writer::sqlite(dir.path(), &dbs, 3, Duration::from_millis(10));
    std::thread::sleep(Duration::from_secs(2));
    writer.stop();
    wait_match(
        "ingest",
        Duration::from_secs(60),
        || sqlite_rows(dir.path(), &dbs),
        || lake.lake_rows("files"),
    );
    assert!(serve.stop().success());

    // Without serve.
    let out = lake.run(&["publish"]);
    let stdout = String::from_utf8_lossy(&out.stdout).to_string();
    let stderr = String::from_utf8_lossy(&out.stderr).to_string();
    assert_eq!(out.status.code(), Some(0), "{stdout}\n{stderr}");
    assert!(stdout.contains("files.items:"), "{stdout}");
    assert!(stdout.contains("published"), "{stdout}");
    assert_no_secrets("publish output", &format!("{stdout}{stderr}"));
    wait_published(
        "publish without serve",
        &ice,
        &lake.config(),
        "files",
        Duration::from_secs(5),
        || sqlite_rows(dir.path(), &dbs),
    );
    // Nothing changed: a second run skips both tables.
    let out = lake.run(&["publish", "--source", "files", "--table", "items"]);
    let stdout = String::from_utf8_lossy(&out.stdout).to_string();
    assert_eq!(out.status.code(), Some(0), "{stdout}");
    assert!(
        stdout.contains("files.items: state skipped, changes skipped"),
        "{stdout}"
    );

    // With serve publishing every second, under writes.
    let serve = lake.serve(
        "serve.log",
        &[("HERDLAKE_TEST_PUBLISH_INTERVAL_MS", "1000")],
    );
    serve.wait_ready(Duration::from_secs(60));
    let writer = Writer::sqlite(dir.path(), &dbs, 4, Duration::from_millis(5));
    let (mut ok, mut conflicts) = (0, 0);
    let start = Instant::now();
    while start.elapsed() < Duration::from_secs(8) {
        let out = lake.run(&["publish"]);
        let text = format!(
            "{}{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        assert_no_secrets("publish output", &text);
        match out.status.code() {
            Some(0) => ok += 1,
            Some(1) if text.contains("409") => conflicts += 1,
            other => panic!("publish exited {other:?}: {text}"),
        }
    }
    println!("{ok} runs ok, {conflicts} conflicts");
    writer.stop();
    wait_published(
        "publish with serve",
        &ice,
        &lake.config(),
        "files",
        Duration::from_secs(30),
        || sqlite_rows(dir.path(), &dbs),
    );
    assert!(serve.stop().success(), "{}", serve_log(&lake, "serve.log"));
}

#[test]
fn a_dead_catalog_does_not_stop_ingest_or_queries() {
    let dir = sqlite_dir();
    let dbs = names("db", 2);
    sqlite_dbs(dir.path(), &dbs, 30);
    let prefix = unique_prefix();
    let dead = format!("http://127.0.0.1:{}", free_port());
    let server = format!(
        "[server]\nlisten = \"127.0.0.1:{}\"\npg_listen = \"127.0.0.1:0\"\nquery_token = \"hl-test-query-token-0001\"\n",
        free_port()
    );
    let lake = Lake::new(&format!(
        "{}{server}",
        body(dir.path(), &iceberg_section(&dead, &prefix))
    ));
    let ice = Iceberg::new(&prefix, lake.dir.path());

    let serve = lake.serve("dead.log", &[FAST]);
    serve.wait_ready(Duration::from_secs(60));
    let writer = Writer::sqlite(dir.path(), &dbs, 5, Duration::from_millis(10));
    std::thread::sleep(Duration::from_secs(2));
    writer.stop();
    wait_match(
        "ingest with a dead catalog",
        Duration::from_secs(60),
        || sqlite_rows(dir.path(), &dbs),
        || lake.lake_rows("files"),
    );
    let expected = sqlite_rows(dir.path(), &dbs).len();
    let out = lake.run(&["query", "SELECT count(*) AS n FROM files.items"]);
    let stdout = String::from_utf8_lossy(&out.stdout).to_string();
    assert_eq!(
        out.status.code(),
        Some(0),
        "{stdout}{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(stdout.contains(&expected.to_string()), "{stdout}");
    let start = Instant::now();
    while !serve.log_text().contains("publish failed") {
        assert!(
            start.elapsed() < Duration::from_secs(20),
            "no publish failure logged:\n{}",
            serve.log_text()
        );
        std::thread::sleep(Duration::from_millis(200));
    }
    assert!(serve.stop().success(), "{}", serve_log(&lake, "dead.log"));
    assert_no_secrets("the serve log", &serve_log(&lake, "dead.log"));

    // The catalog is back: the next pass publishes everything once.
    let text = std::fs::read_to_string(&lake.config).unwrap();
    std::fs::write(&lake.config, text.replace(&dead, ICEBERG_URI)).unwrap();
    let serve = lake.serve("back.log", &[FAST]);
    serve.wait_ready(Duration::from_secs(60));
    wait_published(
        "after the catalog came back",
        &ice,
        &lake.config(),
        "files",
        Duration::from_secs(30),
        || sqlite_rows(dir.path(), &dbs),
    );
    assert!(serve.stop().success(), "{}", serve_log(&lake, "back.log"));
}

#[test]
fn publish_without_iceberg_config_exits_2() {
    let dir = sqlite_dir();
    sqlite_dbs(dir.path(), &names("db", 1), 1);
    let lake = Lake::new(&format!(
        "{INGEST}{}",
        sqlite_source("files", dir.path(), "")
    ));
    let out = lake.run(&["publish"]);
    let stderr = String::from_utf8_lossy(&out.stderr).to_string();
    assert_eq!(out.status.code(), Some(2), "{stderr}");
    assert!(stderr.contains("[iceberg]"), "{stderr}");
}

const ADMIN: &str = "hl-test-admin-token-0001";
const QUERY: &str = "hl-test-query-token-0001";

/// A `[server]` section with the admin and query tokens, on free ports.
fn admin_server() -> String {
    format!(
        "[server]\nlisten = \"127.0.0.1:0\"\npg_listen = \"127.0.0.1:0\"\n\
         query_token = {QUERY:?}\nadmin_token = {ADMIN:?}\n\n"
    )
}

/// The fixture's `[iceberg]` section with no pass due for a day.
fn daily(uri: &str, prefix: &str) -> String {
    iceberg_section(uri, prefix).replace("interval_s = 60", "interval_s = 86400")
}

/// `POST /v1/admin/publish`: the status code and the body.
fn post_publish(addr: SocketAddr, token: Option<&str>) -> (u16, Value) {
    let mut request = reqwest::blocking::Client::new()
        .post(format!("http://{addr}/v1/admin/publish"))
        .timeout(Duration::from_secs(10));
    if let Some(t) = token {
        request = request.bearer_auth(t);
    }
    let resp = request.send().unwrap();
    let code = resp.status().as_u16();
    let text = resp.text().unwrap();
    (code, serde_json::from_str(&text).unwrap_or(Value::Null))
}

/// The `publish` part of `/v1/status` once a pass finished, and the whole
/// report as text.
fn wait_pass(addr: SocketAddr) -> (Value, String) {
    let start = Instant::now();
    loop {
        let text = reqwest::blocking::Client::new()
            .get(format!("http://{addr}/v1/status"))
            .bearer_auth(ADMIN)
            .timeout(Duration::from_secs(20))
            .send()
            .unwrap()
            .text()
            .unwrap();
        let report: Value = serde_json::from_str(&text).unwrap();
        if !report["publish"]["last_pass_finished"].is_null() {
            return (report["publish"].clone(), text);
        }
        assert!(
            start.elapsed() < Duration::from_secs(30),
            "no publish pass finished: {text}"
        );
        std::thread::sleep(Duration::from_millis(200));
    }
}

/// A sqlite source in `dir` with `uri` as the catalog, a `serve` that is
/// ready and has ingested the rows.
fn admin_serve(
    dir: &std::path::Path,
    dbs: &[String],
    iceberg: &str,
    env: &[(&str, &str)],
) -> (Lake, Serve, SocketAddr) {
    let lake = Lake::new(&format!("{}{}", admin_server(), body(dir, iceberg)));
    let serve = lake.serve("admin.log", env);
    serve.wait_ready(Duration::from_secs(60));
    let addr = serve.listen_addr(Duration::from_secs(5));
    wait_match(
        "ingest",
        Duration::from_secs(60),
        || sqlite_rows(dir, dbs),
        || lake.lake_rows("files"),
    );
    (lake, serve, addr)
}

#[test]
fn admin_publish_runs_a_pass_now() {
    let dir = sqlite_dir();
    let dbs = names("db", 2);
    sqlite_dbs(dir.path(), &dbs, 20);
    let prefix = unique_prefix();
    let (lake, serve, addr) = admin_serve(dir.path(), &dbs, &daily(ICEBERG_URI, &prefix), &[]);
    let ice = Iceberg::new(&prefix, lake.dir.path());

    assert_eq!(
        post_publish(addr, Some(ADMIN)),
        (202, json!({ "started": true }))
    );
    let (publish, _) = wait_pass(addr);
    assert_eq!(publish["last_pass_failed"], json!(0), "{publish}");
    assert_eq!(publish["last_pass_error"], Value::Null, "{publish}");
    wait_published(
        "after the triggered pass",
        &ice,
        &lake.config(),
        "files",
        Duration::from_secs(5),
        || sqlite_rows(dir.path(), &dbs),
    );
    assert!(serve.stop().success(), "{}", serve_log(&lake, "admin.log"));
}

#[test]
fn admin_publish_does_not_overlap() {
    let dir = sqlite_dir();
    let dbs = names("db", 1);
    sqlite_dbs(dir.path(), &dbs, 5);
    let prefix = unique_prefix();
    // The pass waits while this file exists.
    let hold = dir.path().join("hold");
    std::fs::write(&hold, "").unwrap();
    let env = [
        ("HERDLAKE_FAILPOINT", "publish_hold"),
        ("HERDLAKE_FAILPOINT_FILE", hold.to_str().unwrap()),
    ];
    let (lake, serve, addr) = admin_serve(dir.path(), &dbs, &daily(ICEBERG_URI, &prefix), &env);

    assert_eq!(
        post_publish(addr, Some(ADMIN)),
        (202, json!({ "started": true }))
    );
    assert_eq!(
        post_publish(addr, Some(ADMIN)),
        (202, json!({ "started": false }))
    );
    std::thread::sleep(Duration::from_millis(500));
    assert_eq!(
        post_publish(addr, Some(ADMIN)),
        (202, json!({ "started": false }))
    );
    std::fs::remove_file(&hold).unwrap();
    wait_pass(addr);
    // Once that pass ended, another one can start.
    assert_eq!(
        post_publish(addr, Some(ADMIN)),
        (202, json!({ "started": true }))
    );
    assert!(serve.stop().success(), "{}", serve_log(&lake, "admin.log"));
}

#[test]
fn admin_publish_needs_the_admin_token() {
    let dir = sqlite_dir();
    let dbs = names("db", 1);
    sqlite_dbs(dir.path(), &dbs, 1);
    let prefix = unique_prefix();
    let (lake, serve, addr) = admin_serve(dir.path(), &dbs, &daily(ICEBERG_URI, &prefix), &[]);
    assert_eq!(post_publish(addr, None).0, 401);
    assert_eq!(post_publish(addr, Some(QUERY)).0, 401);
    assert!(serve.stop().success(), "{}", serve_log(&lake, "admin.log"));

    let (lake, serve, addr) = admin_serve(dir.path(), &dbs, "", &[]);
    assert_eq!(post_publish(addr, Some(ADMIN)).0, 404);
    assert!(serve.stop().success(), "{}", serve_log(&lake, "admin.log"));
}

/// A catalog that refuses every request and quotes the credentials it got.
fn refusing_catalog() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let uri = format!("http://{}", listener.local_addr().unwrap());
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let mut stream = stream.unwrap();
            let mut reader = BufReader::new(stream.try_clone().unwrap());
            let (mut line, mut token) = (String::new(), String::new());
            while reader.read_line(&mut line).unwrap() > 2 {
                if line.to_ascii_lowercase().starts_with("authorization:") {
                    token = line["authorization:".len()..].trim().to_owned();
                }
                line.clear();
            }
            let answer = json!({ "error": { "message": format!("refused {token}") } }).to_string();
            let _ = write!(
                stream,
                "HTTP/1.1 401 Unauthorized\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{answer}",
                answer.len()
            );
        }
    });
    uri
}

#[test]
fn a_failed_pass_is_in_the_status() {
    let dir = sqlite_dir();
    let dbs = names("db", 1);
    sqlite_dbs(dir.path(), &dbs, 5);
    let prefix = unique_prefix();
    let (lake, serve, addr) =
        admin_serve(dir.path(), &dbs, &daily(&refusing_catalog(), &prefix), &[]);

    assert_eq!(
        post_publish(addr, Some(ADMIN)),
        (202, json!({ "started": true }))
    );
    let (publish, report) = wait_pass(addr);
    assert_eq!(publish["last_pass_failed"], json!(1), "{publish}");
    let error = publish["last_pass_error"].as_str().unwrap();
    assert!(error.starts_with("files.items: "), "{error}");
    assert!(error.contains("refused Bearer <redacted>"), "{error}");
    assert_no_secrets("the status", &report);
    assert!(serve.stop().success(), "{}", serve_log(&lake, "admin.log"));
    assert_no_secrets("the serve log", &serve_log(&lake, "admin.log"));
}

#[test]
fn a_failed_pass_does_not_show_the_catalog_password() {
    let dir = sqlite_dir();
    let dbs = names("db", 1);
    sqlite_dbs(dir.path(), &dbs, 5);
    let prefix = unique_prefix();
    let env = [("HERDLAKE_FAILPOINT", "publish_pass_error")];
    let (lake, serve, addr) = admin_serve(dir.path(), &dbs, &daily(ICEBERG_URI, &prefix), &env);
    let catalog = lake.config().lake.catalog;
    let (_, password) = herdlake_lake::split_password(herdlake_lake::pg_conninfo(&catalog))
        .expect("the test catalog has a password");

    assert_eq!(
        post_publish(addr, Some(ADMIN)),
        (202, json!({ "started": true }))
    );
    let (publish, report) = wait_pass(addr);
    assert_eq!(publish["last_pass_failed"], json!(1), "{publish}");
    let error = publish["last_pass_error"].as_str().unwrap();
    assert!(error.starts_with("cannot connect to <redacted>"), "{error}");
    assert!(!error.contains(&password), "{error}");
    assert!(!report.contains(&catalog), "{report}");
    assert!(serve.stop().success(), "{}", serve_log(&lake, "admin.log"));
    let log = serve_log(&lake, "admin.log");
    assert!(!log.contains(&catalog), "{log}");
}
