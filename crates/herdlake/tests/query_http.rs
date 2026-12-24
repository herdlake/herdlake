//! `POST /v1/query` and `herdlake query` through the real binary: a
//! `serve` with one polled SQLite source and a query token.

mod common;

use std::path::Path;
use std::time::{Duration, Instant};

use common::{Lake, Serve, free_port, sqlite_source, wait_match};
use duckdb::arrow::array::Array;
use duckdb::arrow::util::display::array_value_to_string;
use herdlake_testkit::sqlite_dir;
use reqwest::StatusCode;
use reqwest::blocking::{Client, Response};
use serde_json::{Value, json};

const QUERY_TOKEN: &str = "query-http-test-token-0123456789";
const PUSH_TOKEN: &str = "push-http-test-token-0123456789";
const ARROW: &str = "application/vnd.apache.arrow.stream";
/// A query that runs far longer than a second.
const SLOW: &str = "SELECT count(*) FROM range(1000000000) a, range(1000000) b \
                    WHERE (a.range * 31 + b.range) % 1000003 = 7";

/// (db, id, v, n) of table `t`.
type Row = (String, i64, Option<String>, Option<i64>);

/// The config body: a `[server]` with both tokens (no query token when
/// `query` is false), `[query]` settings and one SQLite source.
fn config(dir: &Path, port: u16, query: bool, query_section: &str) -> String {
    let token = if query {
        format!("query_token = {QUERY_TOKEN:?}\n")
    } else {
        String::new()
    };
    format!(
        "[server]\nlisten = \"127.0.0.1:{port}\"\npg_listen = \"127.0.0.1:0\"\npush_token = {PUSH_TOKEN:?}\n{token}\n\
         [ingest]\ncommit_interval_ms = 200\n\n\
         [query]\nthreads = 2\nmemory_limit = \"1GB\"\n{query_section}\n\n{}",
        sqlite_source("src", dir, "auto_install = true")
    )
}

/// A SQLite database `a.db` with table `t` and a few awkward values.
fn source_db(dir: &Path) -> rusqlite::Connection {
    let conn = rusqlite::Connection::open(dir.join("a.db")).unwrap();
    conn.execute_batch(
        "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT, n INTEGER);
         INSERT INTO t VALUES (1, 'plain', 10), (2, 'say \"hi\"', NULL),
             (3, 'two' || char(10) || 'lines', -9007199254740993), (4, NULL, 9007199254740991);",
    )
    .unwrap();
    conn
}

fn source_rows(dir: &Path) -> Vec<Row> {
    let conn = rusqlite::Connection::open(dir.join("a.db")).unwrap();
    conn.busy_timeout(Duration::from_secs(30)).unwrap();
    let mut st = conn.prepare("SELECT id, v, n FROM t ORDER BY id").unwrap();
    st.query_map([], |r| {
        Ok(("a".to_owned(), r.get(0)?, r.get(1)?, r.get(2)?))
    })
    .unwrap()
    .map(Result::unwrap)
    .collect()
}

fn url(serve: &Serve) -> String {
    format!(
        "http://{}/v1/query",
        serve.listen_addr(Duration::from_secs(60))
    )
}

fn client() -> Client {
    Client::builder()
        .timeout(Duration::from_secs(60))
        .build()
        .unwrap()
}

fn post(url: &str, token: Option<&str>, accept: Option<&str>, sql: &str) -> Response {
    post_with(&client(), url, token, accept, sql).unwrap()
}

fn post_with(
    client: &Client,
    url: &str,
    token: Option<&str>,
    accept: Option<&str>,
    sql: &str,
) -> reqwest::Result<Response> {
    let mut req = client.post(url).json(&json!({ "sql": sql }));
    if let Some(t) = token {
        req = req.bearer_auth(t);
    }
    if let Some(a) = accept {
        req = req.header(reqwest::header::ACCEPT, a);
    }
    req.send()
}

fn index(names: &[String], name: &str) -> usize {
    names
        .iter()
        .position(|n| n == name)
        .unwrap_or_else(|| panic!("no column {name} in {names:?}"))
}

/// The rows of `sql` as JSON; empty while the query fails (the table may
/// not exist yet).
fn json_rows(url: &str, sql: &str) -> Vec<Row> {
    let resp = post(url, Some(QUERY_TOKEN), None, sql);
    if resp.status() != StatusCode::OK {
        return Vec::new();
    }
    let v: Value = resp.json().unwrap();
    assert_eq!(v["truncated"], json!(false));
    let names: Vec<String> = v["columns"]
        .as_array()
        .unwrap()
        .iter()
        .map(|c| c["name"].as_str().unwrap().to_owned())
        .collect();
    let (db, id, val, n) = (
        index(&names, "_hl_db"),
        index(&names, "id"),
        index(&names, "v"),
        index(&names, "n"),
    );
    let int = |v: &Value| match v {
        Value::Null => None,
        Value::Number(n) => Some(n.as_i64().unwrap()),
        Value::String(s) => Some(s.parse().unwrap()),
        other => panic!("not an integer: {other}"),
    };
    v["rows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| {
            (
                r[db].as_str().unwrap().to_owned(),
                int(&r[id]).unwrap(),
                r[val].as_str().map(str::to_owned),
                int(&r[n]),
            )
        })
        .collect()
}

/// The rows of `sql` as Arrow.
fn arrow_rows(url: &str, sql: &str) -> Vec<Row> {
    let resp = post(url, Some(QUERY_TOKEN), Some(ARROW), sql);
    if resp.status() != StatusCode::OK {
        return Vec::new();
    }
    assert_eq!(resp.headers()["content-type"], ARROW);
    assert!(resp.headers().get("herdlake-truncated").is_none());
    let bytes = resp.bytes().unwrap();
    let reader =
        arrow_ipc::reader::StreamReader::try_new(std::io::Cursor::new(bytes), None).unwrap();
    let names: Vec<String> = reader
        .schema()
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect();
    let (db, id, val, n) = (
        index(&names, "_hl_db"),
        index(&names, "id"),
        index(&names, "v"),
        index(&names, "n"),
    );
    let mut out = Vec::new();
    for batch in reader {
        let batch = batch.unwrap();
        let text = |c: usize, r: usize| {
            let a = batch.column(c);
            (!a.is_null(r)).then(|| array_value_to_string(a, r).unwrap())
        };
        for r in 0..batch.num_rows() {
            out.push((
                text(db, r).unwrap(),
                text(id, r).unwrap().parse().unwrap(),
                text(val, r),
                text(n, r).map(|s| s.parse().unwrap()),
            ));
        }
    }
    out
}

fn stop(serve: Serve) {
    let log = serve.log.clone();
    let status = serve.stop();
    assert!(
        status.success(),
        "serve exited with {status}; log:\n{}",
        std::fs::read_to_string(log).unwrap_or_default()
    );
}

const ALL: &str = "SELECT * FROM src.t ORDER BY id";

#[test]
fn query_returns_source_rows() {
    let dir = sqlite_dir();
    let conn = source_db(dir.path());
    let lake = Lake::new(&config(dir.path(), 0, true, ""));
    let serve = lake.serve("serve.log", &[]);
    let url = url(&serve);
    wait_match(
        "json",
        Duration::from_secs(60),
        || source_rows(dir.path()),
        || json_rows(&url, ALL),
    );
    conn.execute_batch(
        "INSERT INTO t VALUES (5, 'five', 5); UPDATE t SET v = 'changed' WHERE id = 1; DELETE FROM t WHERE id = 2;",
    )
    .unwrap();
    wait_match(
        "json after writes",
        Duration::from_secs(60),
        || source_rows(dir.path()),
        || json_rows(&url, ALL),
    );
    wait_match(
        "arrow",
        Duration::from_secs(60),
        || source_rows(dir.path()),
        || arrow_rows(&url, ALL),
    );
    stop(serve);
}

/// Every status code of decision 6, and the row limit, against a serve
/// with [`STATUS_QUERY`].
fn exercise_status_codes(url: &str) {
    // 401: no token, the push token, a wrong token.
    let resp = post(url, None, None, "SELECT 1");
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
    let body = resp.text().unwrap();
    assert!(!body.contains(QUERY_TOKEN) && !body.contains(PUSH_TOKEN));
    let resp = post(url, Some(PUSH_TOKEN), None, "SELECT 1");
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
    let body = resp.text().unwrap();
    assert!(!body.contains(PUSH_TOKEN), "{body}");
    let resp = post(url, Some("not-the-token-0123456789"), None, "SELECT 1");
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);

    // 200.
    let resp = post(url, Some(QUERY_TOKEN), None, "SELECT 1 AS one");
    assert_eq!(resp.status(), StatusCode::OK);
    let v: Value = resp.json().unwrap();
    assert_eq!(v["rows"], json!([[1]]));

    // 400: PIVOT, other refused SQL, SQL that fails, a malformed body.
    let resp = post(
        url,
        Some(QUERY_TOKEN),
        None,
        "PIVOT src.t ON v USING count(*)",
    );
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    let v: Value = resp.json().unwrap();
    assert!(
        v["error"].as_str().unwrap().contains("PIVOT"),
        "{}",
        v["error"]
    );
    let resp = post(
        url,
        Some(QUERY_TOKEN),
        None,
        "SELECT * FROM read_csv('/etc/passwd')",
    );
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    let resp = post(url, Some(QUERY_TOKEN), None, "SELECT 1/0::INTEGER + 'x'");
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    let resp = client()
        .post(url)
        .bearer_auth(QUERY_TOKEN)
        .body("{\"query\": 1}")
        .send()
        .unwrap();
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);

    // 413: longer than max_sql_bytes = 4096.
    let long = format!("SELECT 1 -- {}", "x".repeat(5000));
    let resp = post(url, Some(QUERY_TOKEN), None, &long);
    assert_eq!(resp.status(), StatusCode::PAYLOAD_TOO_LARGE);

    // The row limit: max_rows = 10.
    let resp = post(url, Some(QUERY_TOKEN), None, "SELECT * FROM range(100)");
    assert_eq!(resp.status(), StatusCode::OK);
    let v: Value = resp.json().unwrap();
    assert_eq!(v["truncated"], json!(true));
    assert_eq!(v["rows"].as_array().unwrap().len(), 10);
    let resp = post(
        url,
        Some(QUERY_TOKEN),
        Some(ARROW),
        "SELECT * FROM range(100)",
    );
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(resp.headers()["herdlake-truncated"], "true");
    let reader =
        arrow_ipc::reader::StreamReader::try_new(std::io::Cursor::new(resp.bytes().unwrap()), None)
            .unwrap();
    let rows: usize = reader.map(|b| b.unwrap().num_rows()).sum();
    assert_eq!(rows, 10);
    let resp = post(
        url,
        Some(QUERY_TOKEN),
        Some(ARROW),
        "SELECT * FROM range(10)",
    );
    assert!(resp.headers().get("herdlake-truncated").is_none());

    // 429 while the slow query holds the only slot, then 408 for it. A
    // poll can take the slot before the slow query does, so the slow query
    // gets 429 itself; then the round is repeated, with a longer head
    // start for the slow query.
    let mut seen = None;
    for head_start in [100, 200, 400, 700, 700, 700, 700, 700] {
        let slow = {
            let url = url.to_owned();
            std::thread::spawn(move || {
                let resp = post(&url, Some(QUERY_TOKEN), None, SLOW);
                (resp.status(), resp.text().unwrap())
            })
        };
        std::thread::sleep(Duration::from_millis(head_start));
        let mut busy = None;
        while busy.is_none() && !slow.is_finished() {
            let resp = post(url, Some(QUERY_TOKEN), None, "SELECT 1");
            if resp.status() == StatusCode::TOO_MANY_REQUESTS {
                busy = Some(resp);
            } else {
                std::thread::sleep(Duration::from_millis(20));
            }
        }
        let (status, body) = slow.join().unwrap();
        if status == StatusCode::TOO_MANY_REQUESTS {
            continue;
        }
        assert_eq!(status, StatusCode::REQUEST_TIMEOUT, "{body}");
        if let Some(busy) = busy {
            seen = Some(busy);
            break;
        }
    }
    let busy = seen.expect("a second query while one runs was not refused");
    assert_eq!(busy.headers()["retry-after"], "1");
    let v: Value = busy.json().unwrap();
    assert!(v["error"].is_string());

    // The slot is free again.
    let resp = post(url, Some(QUERY_TOKEN), None, "SELECT 1");
    assert_eq!(resp.status(), StatusCode::OK);
}

const STATUS_QUERY: &str =
    "timeout_s = 1\nmax_concurrency = 1\nmax_sql_bytes = 4096\nmax_rows = 10";

#[test]
fn query_status_codes() {
    let dir = sqlite_dir();
    let _conn = source_db(dir.path());
    let lake = Lake::new(&config(dir.path(), 0, true, STATUS_QUERY));
    let serve = lake.serve("serve.log", &[]);
    exercise_status_codes(&url(&serve));
    stop(serve);
}

#[test]
fn client_disconnect_cancels_the_query() {
    let dir = sqlite_dir();
    let _conn = source_db(dir.path());
    let lake = Lake::new(&config(
        dir.path(),
        0,
        true,
        "timeout_s = 600\nmax_concurrency = 1",
    ));
    let serve = lake.serve("serve.log", &[]);
    let url = url(&serve);
    let impatient = Client::builder()
        .timeout(Duration::from_millis(500))
        .build()
        .unwrap();
    assert!(post_with(&impatient, &url, Some(QUERY_TOKEN), None, SLOW).is_err());
    // Without the cancellation the slow query would hold the only slot for
    // ten minutes.
    let start = Instant::now();
    loop {
        let resp = post(&url, Some(QUERY_TOKEN), None, "SELECT 1");
        if resp.status() == StatusCode::OK {
            break;
        }
        assert_eq!(resp.status(), StatusCode::TOO_MANY_REQUESTS);
        assert!(
            start.elapsed() < Duration::from_secs(10),
            "the query of a client that left kept running"
        );
        std::thread::sleep(Duration::from_millis(100));
    }
    stop(serve);
}

#[test]
fn stopping_cancels_running_queries() {
    let dir = sqlite_dir();
    let _conn = source_db(dir.path());
    let lake = Lake::new(&config(
        dir.path(),
        0,
        true,
        "timeout_s = 600\nmax_concurrency = 1",
    ));
    let serve = lake.serve("serve.log", &[]);
    let url = url(&serve);
    // Running once a second query is refused; a poll that took the slot
    // first leaves the slow query with 429, which is retried.
    let start = Instant::now();
    let slow = 'running: loop {
        assert!(
            start.elapsed() < Duration::from_secs(30),
            "the slow query never ran"
        );
        let slow = {
            let url = url.clone();
            std::thread::spawn(move || {
                post_with(&client(), &url, Some(QUERY_TOKEN), None, SLOW).map(|r| r.status())
            })
        };
        std::thread::sleep(Duration::from_millis(300));
        while !slow.is_finished() {
            let status = post(&url, Some(QUERY_TOKEN), None, "SELECT 1").status();
            if status == StatusCode::TOO_MANY_REQUESTS {
                break 'running slow;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        let status = slow.join().unwrap().unwrap();
        assert_eq!(status, StatusCode::TOO_MANY_REQUESTS);
    };
    let start = Instant::now();
    stop(serve);
    // Without the cancellation the HTTP server waits HTTP_STOP (10 s) for
    // the request.
    assert!(
        start.elapsed() < Duration::from_secs(8),
        "stopping waited for the query: {:?}",
        start.elapsed()
    );
    match slow.join().unwrap() {
        Ok(status) => assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE),
        Err(e) => assert!(!e.is_timeout(), "{e}"),
    }
}

#[test]
fn query_disabled_without_token() {
    let dir = sqlite_dir();
    let _conn = source_db(dir.path());
    let lake = Lake::new(&config(dir.path(), 0, false, ""));
    let serve = lake.serve("serve.log", &[]);
    let url = url(&serve);
    serve.wait_ready(Duration::from_secs(60));
    for token in [None, Some(QUERY_TOKEN), Some(PUSH_TOKEN)] {
        let resp = post(&url, token, None, "SELECT 1");
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);
    }
    assert!(
        serve
            .log_text()
            .contains("query disabled: no server.query_token")
    );
    assert!(!serve.log_text().contains("postgres protocol on"));
    stop(serve);
}

/// A Postgres protocol client of the serve's `server.pg_listen`.
fn pg_client(serve: &Serve, password: &str) -> Result<postgres::Client, postgres::Error> {
    let addr = serve.pg_addr(Duration::from_secs(60));
    postgres::Config::new()
        .host("127.0.0.1")
        .port(addr.port())
        .user("herdlake")
        .dbname("herdlake")
        .password(password)
        .connect_timeout(Duration::from_secs(10))
        .connect(postgres::NoTls)
}

fn pg_rows(client: &mut postgres::Client, sql: &str) -> Vec<Row> {
    match client.query(sql, &[]) {
        Ok(rows) => rows
            .iter()
            .map(|r| (r.get(0), r.get(1), r.get(2), r.get(3)))
            .collect(),
        Err(_) => Vec::new(),
    }
}

#[test]
fn postgres_protocol_serves_queries() {
    let dir = sqlite_dir();
    let _conn = source_db(dir.path());
    // Every interface, for the warning; the test connects over loopback.
    let body = config(dir.path(), 0, true, "timeout_s = 600")
        .replace("pg_listen = \"127.0.0.1:0\"", "pg_listen = \"0.0.0.0:0\"");
    let lake = Lake::new(&body);
    let serve = lake.serve("serve.log", &[("HERDLAKE_LOG", "debug")]);
    let mut client = pg_client(&serve, QUERY_TOKEN).unwrap();
    wait_match(
        "postgres protocol",
        Duration::from_secs(60),
        || source_rows(dir.path()),
        || {
            pg_rows(
                &mut client,
                "SELECT _hl_db, id, v, n FROM src.t ORDER BY id",
            )
        },
    );
    let err = pg_client(&serve, PUSH_TOKEN)
        .err()
        .expect("the push token was accepted");
    assert!(!format!("{err:?}").contains(PUSH_TOKEN));
    let err = client
        .query("SELECT CAST(v AS INTEGER) FROM src.t", &[])
        .unwrap_err();
    assert!(err.as_db_error().is_some(), "{err:?}");
    let log = serve.log_text();
    assert_eq!(log.matches("is not a loopback address").count(), 1, "{log}");

    // Stopping cancels a running query and closes the connection.
    let slow = std::thread::spawn(move || client.simple_query(SLOW).map(|_| ()));
    std::thread::sleep(Duration::from_millis(500));
    let start = Instant::now();
    let log_path = serve.log.clone();
    stop(serve);
    assert!(
        start.elapsed() < Duration::from_secs(8),
        "stopping waited for the query: {:?}",
        start.elapsed()
    );
    assert!(slow.join().unwrap().is_err());
    let log = std::fs::read_to_string(log_path).unwrap();
    assert!(!log.contains(QUERY_TOKEN), "the query token was logged");
    assert!(!log.contains(PUSH_TOKEN), "the push token was logged");
}

#[test]
fn token_not_in_logs() {
    let dir = sqlite_dir();
    let conn = source_db(dir.path());
    let lake = Lake::new(&config(dir.path(), 0, true, STATUS_QUERY));
    let serve = lake.serve("serve.log", &[("HERDLAKE_LOG", "debug")]);
    let url = url(&serve);
    wait_match(
        "json",
        Duration::from_secs(60),
        || source_rows(dir.path()),
        || json_rows(&url, "SELECT * FROM src.t ORDER BY id LIMIT 10"),
    );
    exercise_status_codes(&url);
    conn.execute_batch("INSERT INTO t VALUES (6, 'six', 6)")
        .unwrap();
    let _ = arrow_rows(&url, ALL);
    let log_path = serve.log.clone();
    stop(serve);
    let log = std::fs::read_to_string(log_path).unwrap();
    assert!(log.contains("DEBUG"), "not a debug log:\n{log}");
    assert!(!log.contains(QUERY_TOKEN), "the query token was logged");
    assert!(!log.contains(PUSH_TOKEN), "the push token was logged");
}

#[test]
fn cli_query_prints_rows() {
    let dir = sqlite_dir();
    let _conn = source_db(dir.path());
    let lake = Lake::new(&config(dir.path(), free_port(), true, ""));
    let serve = lake.serve("serve.log", &[]);
    let url = url(&serve);
    wait_match(
        "json",
        Duration::from_secs(60),
        || source_rows(dir.path()),
        || json_rows(&url, ALL),
    );
    let out = lake.run(&["query", "SELECT id, v FROM src.t ORDER BY id"]);
    let stdout = String::from_utf8_lossy(&out.stdout).into_owned();
    let stderr = String::from_utf8_lossy(&out.stderr).into_owned();
    assert!(out.status.success(), "stdout:\n{stdout}\nstderr:\n{stderr}");
    let lines: Vec<&str> = stdout.lines().collect();
    assert!(
        lines[0].contains("id") && lines[0].contains('v'),
        "{stdout}"
    );
    for id in 1..=4 {
        assert!(
            lines
                .iter()
                .skip(2)
                .any(|l| l.split_whitespace().next() == Some(&id.to_string())),
            "id {id} missing:\n{stdout}"
        );
    }
    assert!(stdout.contains("say \"hi\""), "{stdout}");
    assert!(!stdout.contains(QUERY_TOKEN) && !stderr.contains(QUERY_TOKEN));

    // A refused query fails with the server's message.
    let out = lake.run(&["query", "PIVOT src.t ON v USING count(*)"]);
    assert_eq!(out.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&out.stderr).contains("PIVOT"));

    stop(serve);
    let out = lake.run(&["query", "SELECT 1"]);
    assert_eq!(
        out.status.code(),
        Some(1),
        "stderr:\n{}",
        String::from_utf8_lossy(&out.stderr)
    );
}

// ---- as_of: when the data a result shows was read ----

/// Serve config of `sources` (name, directory), each a polled SQLite
/// source of the `*.db` files in its directory.
fn as_of_config(port: u16, sources: &[(&str, &Path)]) -> String {
    let mut body = format!(
        "[server]\nlisten = \"127.0.0.1:{port}\"\npg_listen = \"127.0.0.1:0\"\nquery_token = {QUERY_TOKEN:?}\n\n\
         [ingest]\ncommit_interval_ms = 200\n\n[query]\nthreads = 2\nmemory_limit = \"1GB\"\n\n"
    );
    for (name, dir) in sources {
        body.push_str(&sqlite_source(name, dir, "auto_install = true"));
        body.push('\n');
    }
    body
}

/// The `as_of` object of the JSON result of `sql`.
fn as_of(url: &str, sql: &str) -> Value {
    let resp = post(url, Some(QUERY_TOKEN), None, sql);
    assert_eq!(resp.status(), StatusCode::OK);
    let v: Value = resp.json().unwrap();
    v.get("as_of")
        .cloned()
        .unwrap_or_else(|| panic!("no as_of in {v}"))
}

fn time(v: &Value) -> chrono::DateTime<chrono::Utc> {
    let s = v.as_str().unwrap_or_else(|| panic!("not a time: {v}"));
    assert!(s.ends_with('Z'), "{s}");
    chrono::DateTime::parse_from_rfc3339(s).unwrap().into()
}

fn wait_rows(url: &str, sql: &str, want: usize) {
    let start = Instant::now();
    loop {
        let resp = post(url, Some(QUERY_TOKEN), None, sql);
        if resp.status() == StatusCode::OK {
            let v: Value = resp.json().unwrap();
            if v["rows"].as_array().map_or(0, Vec::len) == want {
                return;
            }
        }
        assert!(
            start.elapsed() < Duration::from_secs(120),
            "{sql}: never {want} rows"
        );
        std::thread::sleep(Duration::from_millis(200));
    }
}

#[test]
fn results_say_when_the_data_was_read() {
    let (a, b) = (sqlite_dir(), sqlite_dir());
    source_db(a.path());
    source_db(b.path());
    let port = free_port();
    let lake = Lake::new(&as_of_config(port, &[("a", a.path()), ("b", b.path())]));
    let started = chrono::Utc::now();
    let serve = lake.serve("serve.log", &[]);
    let url = url(&serve);
    serve.wait_ready(Duration::from_secs(120));
    wait_rows(&url, "SELECT * FROM a.t", 4);
    wait_rows(&url, "SELECT * FROM b.t", 4);
    // Both read and committed at least once more.
    std::thread::sleep(Duration::from_secs(3));

    let one = as_of(&url, "SELECT * FROM a.t");
    let answered = chrono::Utc::now();
    let sources = one["sources"].as_object().unwrap();
    assert_eq!(sources.keys().collect::<Vec<_>>(), ["a"], "{one}");
    let at = time(&one["sources"]["a"]);
    assert_eq!(time(&one["overall"]), at);
    assert!(started < at && at <= answered, "{started} {at} {answered}");

    let both = as_of(&url, "SELECT * FROM a.t JOIN b.t USING (id)");
    let sources = both["sources"].as_object().unwrap();
    assert_eq!(sources.keys().collect::<Vec<_>>(), ["a", "b"], "{both}");
    let overall = time(&both["overall"]);
    assert_eq!(
        overall,
        time(&both["sources"]["a"]).min(time(&both["sources"]["b"]))
    );

    // Only the catalog views: no data time at all.
    let resp = post(
        &url,
        Some(QUERY_TOKEN),
        None,
        "SELECT count(*) FROM information_schema.tables",
    );
    let v: Value = resp.json().unwrap();
    assert!(v.get("as_of").is_none(), "{v}");

    // Arrow carries the overall time in a header.
    let resp = post(&url, Some(QUERY_TOKEN), Some(ARROW), "SELECT * FROM a.t");
    assert_eq!(resp.status(), StatusCode::OK);
    let header = resp.headers()["herdlake-as-of"]
        .to_str()
        .unwrap()
        .to_owned();
    assert!(time(&Value::String(header)) >= at);
    stop(serve);
}

#[test]
fn a_held_commit_does_not_move_as_of() {
    let a = sqlite_dir();
    let conn = source_db(a.path());
    let hold = a.path().join("hold");
    let port = free_port();
    let lake = Lake::new(&as_of_config(port, &[("a", a.path())]));
    let serve = lake.serve(
        "serve.log",
        &[
            ("HERDLAKE_FAILPOINT", "commit_hold"),
            ("HERDLAKE_FAILPOINT_FILE", hold.to_str().unwrap()),
        ],
    );
    let url = url(&serve);
    serve.wait_ready(Duration::from_secs(120));
    wait_rows(&url, "SELECT * FROM a.t", 4);

    std::fs::write(&hold, "").unwrap();
    // The commit in flight, if any, ends; then no commit runs.
    std::thread::sleep(Duration::from_secs(2));
    let written = chrono::Utc::now();
    conn.execute_batch("INSERT INTO t VALUES (5, 'new', 5)")
        .unwrap();
    // Several polls read it.
    std::thread::sleep(Duration::from_secs(3));
    let held = time(&as_of(&url, "SELECT * FROM a.t")["overall"]);
    assert!(held < written, "{held} {written}");
    std::thread::sleep(Duration::from_secs(2));
    assert_eq!(time(&as_of(&url, "SELECT * FROM a.t")["overall"]), held);

    std::fs::remove_file(&hold).unwrap();
    let start = Instant::now();
    loop {
        let now = time(&as_of(&url, "SELECT * FROM a.t")["overall"]);
        if now > written {
            break;
        }
        assert!(
            start.elapsed() < Duration::from_secs(60),
            "as_of stayed at {now}"
        );
        std::thread::sleep(Duration::from_millis(200));
    }
    assert_eq!(json_rows(&url, "SELECT _hl_db, id, v, n FROM a.t").len(), 5);
    stop(serve);
}

#[test]
fn a_never_read_source_has_no_time() {
    let (a, b) = (sqlite_dir(), sqlite_dir());
    source_db(a.path());
    source_db(b.path());
    // `b` also lists a database that cannot be read: not SQLite.
    std::fs::write(b.path().join("z.db"), "not a database file, just text").unwrap();
    let port = free_port();
    let lake = Lake::new(&as_of_config(port, &[("a", a.path()), ("b", b.path())]));
    let serve = lake.serve("serve.log", &[]);
    let url = url(&serve);
    serve.wait_ready(Duration::from_secs(120));
    wait_rows(&url, "SELECT * FROM a.t", 4);
    wait_rows(&url, "SELECT * FROM b.t", 4);
    std::thread::sleep(Duration::from_secs(3));
    let v = as_of(&url, "SELECT * FROM a.t JOIN b.t USING (id)");
    assert!(v["overall"].is_null(), "{v}");
    assert!(v["sources"]["b"].is_null(), "{v}");
    time(&v["sources"]["a"]);
    stop(serve);
}

#[test]
fn as_of_is_no_newer_than_the_data_a_long_query_saw() {
    let a = sqlite_dir();
    let conn = source_db(a.path());
    let port = free_port();
    let config = as_of_config(port, &[("a", a.path())]).replace(
        "memory_limit = \"1GB\"\n",
        "memory_limit = \"1GB\"\ntimeout_s = 120\n",
    );
    let lake = Lake::new(&config);
    let serve = lake.serve("serve.log", &[]);
    let url = url(&serve);
    serve.wait_ready(Duration::from_secs(120));
    wait_rows(&url, "SELECT * FROM a.t", 4);
    std::thread::sleep(Duration::from_secs(3));

    // Sees the table as it was when it started, then runs for a while.
    let slow = {
        let url = url.clone();
        std::thread::spawn(move || {
            let resp = post(
                &url,
                Some(QUERY_TOKEN),
                None,
                "SELECT (SELECT count(*) FROM a.t) AS n, \
                 (SELECT count(*) FROM range(2000000000) r WHERE r.range % 1000003 = 7) AS k",
            );
            let status = resp.status();
            let v: Value = resp.json().unwrap();
            assert_eq!(status, StatusCode::OK, "{v}");
            (v, chrono::Utc::now())
        })
    };
    std::thread::sleep(Duration::from_millis(500));
    conn.execute("INSERT INTO t VALUES (5, 'later', 5)", [])
        .unwrap();
    let written = chrono::Utc::now();
    // The new row is read and committed while the slow query runs.
    let start = Instant::now();
    let passed = loop {
        let one = as_of(&url, "SELECT * FROM a.t");
        let at = time(&one["overall"]);
        if at > written {
            break chrono::Utc::now();
        }
        assert!(
            start.elapsed() < Duration::from_secs(60),
            "as_of stays at {at}"
        );
        std::thread::sleep(Duration::from_millis(100));
    };
    let (v, ended) = slow.join().unwrap();
    assert!(
        ended > passed,
        "the slow query ended too early to tell: {v}"
    );
    let at = time(&v["as_of"]["overall"]);
    let n = v["rows"][0][0].as_i64().unwrap_or_else(|| {
        v["rows"][0][0]
            .as_str()
            .and_then(|s| s.parse().ok())
            .unwrap()
    });
    assert!(
        at <= written || n == 5,
        "as_of {at} is after the write ({written}) but the query saw {n} rows"
    );
    stop(serve);
}

#[test]
fn a_read_cut_at_the_batch_limit_does_not_move_as_of() {
    let a = sqlite_dir();
    let conn = source_db(a.path());
    let port = free_port();
    let config = as_of_config(port, &[("a", a.path())]).replace(
        "commit_interval_ms = 200\n",
        // Reads of 5 changes, one at a time in the buffer: the reads
        // follow the commits, so the lake holds a part while more is unread.
        "commit_interval_ms = 50\nper_db_batch_max = 5\nbuffer_max_bytes = 1\n",
    );
    let lake = Lake::new(&config);
    let serve = lake.serve("first.log", &[]);
    serve.wait_ready(Duration::from_secs(120));
    wait_rows(&url(&serve), "SELECT * FROM a.t", 4);
    std::thread::sleep(Duration::from_secs(3));
    stop(serve);

    // Written while nothing reads: a read that starts later and stops at
    // the batch limit leaves most of them unread.
    conn.execute_batch(
        "WITH RECURSIVE k(i) AS (SELECT 5 UNION ALL SELECT i + 1 FROM k WHERE i < 254)
         INSERT INTO t (id, v, n) SELECT i, 'later', i FROM k;",
    )
    .unwrap();
    let written = chrono::Utc::now();
    std::thread::sleep(Duration::from_millis(1100));

    let serve = lake.serve("second.log", &[]);
    let url = url(&serve);
    serve.wait_ready(Duration::from_secs(120));
    let start = Instant::now();
    let mut seen = Vec::new();
    loop {
        let resp = post(&url, Some(QUERY_TOKEN), None, "SELECT count(*) FROM a.t");
        assert_eq!(resp.status(), StatusCode::OK);
        let v: Value = resp.json().unwrap();
        let count = v["rows"][0][0]
            .as_i64()
            .or_else(|| v["rows"][0][0].as_str().and_then(|s| s.parse().ok()))
            .unwrap_or_else(|| panic!("no count in {v}"));
        let at = v["as_of"]["overall"]
            .as_str()
            .map(|s| time(&Value::from(s)));
        seen.push((count, at));
        if let Some(at) = at
            && at > written
        {
            assert_eq!(
                count, 254,
                "as_of {at} is after the writes ({written}) but the lake has {count} rows"
            );
            break;
        }
        assert!(
            start.elapsed() < Duration::from_secs(120),
            "as_of never passed the writes: {:?}",
            &seen[seen.len().saturating_sub(3)..]
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    stop(serve);
}

#[test]
fn as_of_survives_a_restart() {
    let a = sqlite_dir();
    source_db(a.path());
    let port = free_port();
    let lake = Lake::new(&as_of_config(port, &[("a", a.path())]));
    let serve = lake.serve("first.log", &[]);
    let url = url(&serve);
    serve.wait_ready(Duration::from_secs(120));
    wait_rows(&url, "SELECT * FROM a.t", 4);
    std::thread::sleep(Duration::from_secs(3));
    stop(serve);

    // The source cannot be read after the restart: an exclusive lock.
    let blocker = rusqlite::Connection::open(a.path().join("a.db")).unwrap();
    blocker.execute_batch("BEGIN EXCLUSIVE").unwrap();
    let before = {
        let mut pg = postgres::Client::connect(&lake.db.url, postgres::NoTls).unwrap();
        let t: chrono::DateTime<chrono::Utc> = pg
            .query_one(
                "SELECT read_at FROM herdlake.dbs WHERE source = 'a' AND db = 'a'",
                &[],
            )
            .unwrap()
            .get(0);
        t
    };
    let serve = lake.serve("second.log", &[]);
    serve.wait_ready(Duration::from_secs(120));
    std::thread::sleep(Duration::from_secs(2));
    let after = time(&as_of(&url, "SELECT * FROM a.t")["overall"]);
    assert_eq!(after.timestamp_millis(), before.timestamp_millis());
    blocker.execute_batch("ROLLBACK").unwrap();
    stop(serve);
}
