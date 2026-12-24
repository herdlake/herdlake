//! Metabase and Grafana against the Postgres protocol of a real `serve`:
//! both run in Docker, connect through `host.docker.internal`, list the
//! source tables and run queries through their HTTP APIs.
//!
//! Needs Docker and about 1.5 GB for the two images. Ignored by default;
//! run with `cargo test -p herdlake --test query_bi -- --ignored --nocapture`.
//! The containers are removed at the end, and so are the images unless
//! `HERDLAKE_BI_KEEP_IMAGES=1` is set (handy while iterating). Every SQL
//! statement the tools send is logged by serve at debug level; the ones the
//! engine refused or failed to run are printed at the end;
//! `HERDLAKE_BI_LOG_COPY=<file>` keeps a copy of the whole serve log.

mod common;

use std::path::Path;
use std::process::Command;
use std::time::{Duration, Instant};

use common::{Lake, Serve};
use herdlake_testkit::sqlite_dir;
use reqwest::blocking::{Client, RequestBuilder};
use serde_json::{Value, json};

const QUERY_TOKEN: &str = "query-bi-test-token-0123456789abcdef";
const METABASE_IMAGE: &str = "metabase/metabase:v0.66.2";
const GRAFANA_IMAGE: &str = "grafana/grafana:13.4.0";
const METABASE: &str = "herdlake-test-metabase";
const GRAFANA: &str = "herdlake-test-grafana";
/// Login of the throwaway admin users the test creates in both tools.
const ADMIN_PASSWORD: &str = "Herdlake-bi-test-7Qx9";
const ROWS: usize = 1000;
/// What serve logs for a statement the engine refused or failed to run.
const FAILED_MARK: &str = "postgres protocol: statement did not run: ";

/// `text` with the query token replaced, for messages.
fn redact(text: &str) -> String {
    text.replace(QUERY_TOKEN, "<query-token>")
}

fn docker(args: &[&str]) -> (bool, String) {
    let out = Command::new("docker").args(args).output().unwrap();
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    (out.status.success(), text.trim().to_owned())
}

/// Removes the test containers (and their anonymous volumes) when dropped,
/// and the images too unless they are to be kept.
struct Containers {
    keep_images: bool,
}

impl Drop for Containers {
    fn drop(&mut self) {
        for name in [METABASE, GRAFANA] {
            docker(&["rm", "-f", "-v", name]);
        }
        if !self.keep_images {
            for image in [METABASE_IMAGE, GRAFANA_IMAGE] {
                docker(&["rmi", image]);
            }
        }
    }
}

/// Starts `image` as `name` with port `port` published on a free loopback
/// port; returns its base URL.
fn start(name: &str, image: &str, port: u16, env: &[&str]) -> String {
    docker(&["rm", "-f", "-v", name]);
    let publish = format!("127.0.0.1::{port}");
    let mut args = vec![
        "run",
        "-d",
        "--name",
        name,
        "--add-host",
        "host.docker.internal:host-gateway",
        "-p",
        &publish,
    ];
    for e in env {
        args.extend(["-e", e]);
    }
    args.push(image);
    let (ok, out) = docker(&args);
    assert!(ok, "docker run {image}: {out}");
    let (ok, out) = docker(&["port", name, &format!("{port}/tcp")]);
    assert!(ok, "docker port {name}: {out}");
    let addr = out.lines().next().unwrap().trim();
    format!("http://{addr}")
}

/// Waits until `ready` returns a value.
fn wait_for<T>(what: &str, timeout: Duration, mut ready: impl FnMut() -> Option<T>) -> T {
    let start = Instant::now();
    loop {
        if let Some(v) = ready() {
            return v;
        }
        assert!(
            start.elapsed() < timeout,
            "{what}: not ready after {timeout:?}"
        );
        std::thread::sleep(Duration::from_secs(1));
    }
}

/// Sends `req`; returns the status and the JSON body (or the text as a
/// JSON string).
fn send(req: RequestBuilder) -> (u16, Value) {
    match req.send() {
        Ok(resp) => {
            let status = resp.status().as_u16();
            let text = resp.text().unwrap_or_default();
            let body = serde_json::from_str(&text).unwrap_or(Value::String(text));
            (status, body)
        }
        Err(e) => (0, Value::String(e.to_string())),
    }
}

/// Two SQLite tables of `ROWS` rows each in `dir/shop.db`.
fn source_db(dir: &Path) {
    let conn = rusqlite::Connection::open(dir.join("shop.db")).unwrap();
    conn.execute_batch(
        "CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT NOT NULL, amount REAL, created TEXT);
         CREATE TABLE u (id INTEGER PRIMARY KEY, t_id INTEGER, label TEXT);",
    )
    .unwrap();
    let tx = conn.unchecked_transaction().unwrap();
    for i in 0..ROWS {
        tx.execute(
            "INSERT INTO t (name, amount, created) VALUES (?, ?, ?)",
            rusqlite::params![
                format!("item {i}"),
                i as f64 * 1.5,
                format!("2026-12-{:02} 10:00:00", i % 28 + 1)
            ],
        )
        .unwrap();
        tx.execute(
            "INSERT INTO u (t_id, label) VALUES (?, ?)",
            rusqlite::params![i as i64 + 1, format!("label {}", i % 7)],
        )
        .unwrap();
    }
    tx.commit().unwrap();
}

/// Free space of the file system holding the system temp directory, GB.
fn free_gb() -> f64 {
    let out = Command::new("df")
        .args(["-k", &std::env::temp_dir().display().to_string()])
        .output()
        .unwrap();
    let text = String::from_utf8_lossy(&out.stdout);
    let line = text.lines().nth(1).unwrap();
    let kb: f64 = line.split_whitespace().nth(3).unwrap().parse().unwrap();
    kb / 1024.0 / 1024.0
}

/// The SQL statements serve logged as refused or failed.
fn failed_statements(serve: &Serve) -> Vec<String> {
    let log = serve.log_text();
    let mut out = Vec::new();
    let mut rest = log.as_str();
    while let Some(at) = rest.find(FAILED_MARK) {
        let after = &rest[at + FAILED_MARK.len()..];
        // The entry runs until the next log line (a line starting with a
        // timestamp) or the end.
        let end = after
            .match_indices('\n')
            .find(|(i, _)| {
                after[i + 1..]
                    .chars()
                    .next()
                    .is_some_and(|c| c.is_ascii_digit())
                    && after[i + 1..].get(4..5) == Some("-")
            })
            .map_or(after.len(), |(i, _)| i);
        out.push(redact(after[..end].trim()));
        rest = &after[end..];
    }
    out
}

fn metabase(base: &str, pg_port: u16) {
    let http = Client::builder()
        .timeout(Duration::from_secs(120))
        .build()
        .unwrap();
    wait_for("metabase health", Duration::from_secs(300), || {
        let (s, b) = send(http.get(format!("{base}/api/health")));
        (s == 200 && b["status"] == "ok").then_some(())
    });
    let (s, props) = send(http.get(format!("{base}/api/session/properties")));
    assert_eq!(s, 200, "metabase session properties");
    let setup_token = props["setup-token"]
        .as_str()
        .expect("metabase setup token")
        .to_owned();
    let (s, body) = send(http.post(format!("{base}/api/setup")).json(&json!({
        "token": setup_token,
        "user": {
            "first_name": "Herd",
            "last_name": "Lake",
            "email": "bi-test@herdlake.invalid",
            "password": ADMIN_PASSWORD,
            "password_confirm": ADMIN_PASSWORD,
        },
        "prefs": { "site_name": "herdlake test", "site_locale": "en", "allow_tracking": false },
    })));
    assert_eq!(s, 200, "metabase setup: {body}");
    let session = body["id"].as_str().expect("metabase session").to_owned();
    let auth = |r: RequestBuilder| r.header("X-Metabase-Session", &session);

    let (s, body) = send(
        auth(http.post(format!("{base}/api/database"))).json(&json!({
            "engine": "postgres",
            "name": "herdlake",
            "details": {
                "host": "host.docker.internal",
                "port": pg_port,
                "dbname": "herdlake",
                "user": "herdlake",
                "password": QUERY_TOKEN,
                "ssl": false,
                "tunnel-enabled": false,
                "advanced-options": false,
            },
            "is_full_sync": true,
        })),
    );
    assert_eq!(
        s,
        200,
        "metabase add database: {}",
        redact(&body.to_string())
    );
    let db = body["id"].as_i64().expect("metabase database id");
    println!("metabase: database {db} added");

    // Sync: wait for the first sync to end, then the two source tables
    // must be there with their fields.
    let status = wait_for("metabase sync", Duration::from_secs(300), || {
        let (s, body) = send(auth(http.get(format!("{base}/api/database/{db}"))));
        let status = body["initial_sync_status"]
            .as_str()
            .unwrap_or("")
            .to_owned();
        (s == 200 && status != "incomplete" && !status.is_empty()).then_some(status)
    });
    println!("metabase: initial sync {status}");
    let (s, body) = send(auth(http.get(format!(
        "{base}/api/database/{db}/metadata?include_hidden=true"
    ))));
    assert_eq!(s, 200, "metabase metadata");
    let tables: Vec<(String, String, i64, usize)> = body["tables"]
        .as_array()
        .expect("metabase tables")
        .iter()
        .map(|t| {
            (
                t["schema"].as_str().unwrap_or("").to_owned(),
                t["name"].as_str().unwrap_or("").to_owned(),
                t["id"].as_i64().unwrap_or(0),
                t["fields"].as_array().map_or(0, Vec::len),
            )
        })
        .collect();
    let has = |name: &str| {
        tables
            .iter()
            .any(|(s, n, _, f)| s == "src" && n == name && *f > 0)
    };
    assert!(
        has("t") && has("u"),
        "metabase sync did not find src.t and src.u with fields: {tables:?}"
    );
    println!(
        "metabase: synced tables {:?}",
        tables
            .iter()
            .map(|(s, n, _, f)| format!("{s}.{n} ({f} fields)"))
            .collect::<Vec<_>>()
    );
    assert!(
        tables.iter().all(|(s, _, _, _)| s == "src"),
        "metabase lists internal schemas: {tables:?}"
    );
    let t_id = tables
        .iter()
        .find(|(s, n, _, _)| s == "src" && n == "t")
        .unwrap()
        .2;
    // The fields of src.t and the types Metabase gave them.
    let t_meta = body["tables"]
        .as_array()
        .unwrap()
        .iter()
        .find(|t| t["id"].as_i64() == Some(t_id))
        .unwrap();
    let field = |name: &str| -> (i64, String) {
        let f = t_meta["fields"]
            .as_array()
            .unwrap()
            .iter()
            .find(|f| f["name"] == name)
            .unwrap_or_else(|| panic!("metabase has no field src.t.{name}"));
        (
            f["id"].as_i64().unwrap(),
            f["base_type"].as_str().unwrap_or("").to_owned(),
        )
    };
    let types: Vec<(String, String, String)> = t_meta["fields"]
        .as_array()
        .unwrap()
        .iter()
        .map(|f| {
            (
                f["name"].as_str().unwrap_or("").to_owned(),
                f["database_type"].as_str().unwrap_or("").to_owned(),
                f["base_type"].as_str().unwrap_or("").to_owned(),
            )
        })
        .collect();
    println!("metabase: src.t fields {types:?}");
    let (amount_id, amount_type) = field("amount");
    assert_eq!(amount_type, "type/Float");
    assert_eq!(field("id").1, "type/BigInteger");
    assert_eq!(field("name").1, "type/Text");
    let (committed_id, committed_type) = field("_hl_committed_at");
    assert_eq!(committed_type, "type/DateTime");

    // A GUI question: count of rows of src.t.
    let (s, body) = send(auth(http.post(format!("{base}/api/dataset"))).json(&json!({
        "database": db,
        "type": "query",
        "query": { "source-table": t_id, "aggregation": [["count"]] },
    })));
    assert!(
        s == 200 || s == 202,
        "metabase count question: {}",
        redact(&body.to_string())
    );
    assert_eq!(
        body["status"],
        "completed",
        "metabase count question: {}",
        redact(&body.to_string())
    );
    assert_eq!(body["data"]["rows"], json!([[ROWS]]), "metabase count");
    println!("metabase: GUI count question = {}", body["data"]["rows"]);

    // A GUI question with a filter and a breakdown (grouped, sorted).
    let (s, body) = send(auth(http.post(format!("{base}/api/dataset"))).json(&json!({
        "database": db,
        "type": "query",
        "query": { "source-table": t_id, "aggregation": [["count"]], "limit": 5,
                   "filter": [">", ["field", amount_id, null], 100] },
    })));
    assert!(s == 200 || s == 202, "metabase filtered question: {s}");
    assert_eq!(
        body["status"],
        "completed",
        "metabase filtered question: {}",
        redact(&body.to_string())
    );
    println!("metabase: filtered question = {}", body["data"]["rows"]);

    // A GUI question grouped by day of the commit time.
    let (s, body) = send(auth(http.post(format!("{base}/api/dataset"))).json(&json!({
        "database": db,
        "type": "query",
        "query": { "source-table": t_id, "aggregation": [["count"]],
                   "breakout": [["field", committed_id, {"temporal-unit": "day"}]] },
    })));
    assert!(s == 200 || s == 202, "metabase grouped question: {s}");
    assert_eq!(
        body["status"],
        "completed",
        "metabase grouped question: {}",
        redact(&body.to_string())
    );
    let total: u64 = body["data"]["rows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r[1].as_u64().unwrap_or(0))
        .sum();
    assert_eq!(
        total, ROWS as u64,
        "metabase grouped question: {}",
        body["data"]["rows"]
    );
    println!("metabase: grouped by day = {}", body["data"]["rows"]);

    // A table preview: the rows of src.t, as the data browser shows them.
    let (s, body) = send(auth(http.post(format!("{base}/api/dataset"))).json(&json!({
        "database": db,
        "type": "query",
        "query": { "source-table": t_id, "limit": 10 },
    })));
    assert!(s == 200 || s == 202, "metabase preview: {s}");
    assert_eq!(
        body["status"],
        "completed",
        "metabase preview: {}",
        redact(&body.to_string())
    );
    assert_eq!(body["data"]["rows"].as_array().map(Vec::len), Some(10));

    // A native query.
    let (s, body) = send(auth(http.post(format!("{base}/api/dataset"))).json(&json!({
        "database": db,
        "type": "native",
        "native": { "query": "SELECT count(*) AS n FROM src.u WHERE label = 'label 3'" },
    })));
    assert!(s == 200 || s == 202, "metabase native query: {s}");
    assert_eq!(
        body["status"],
        "completed",
        "metabase native query: {}",
        redact(&body.to_string())
    );
    let expected = (0..ROWS).filter(|i| i % 7 == 3).count();
    assert_eq!(body["data"]["rows"], json!([[expected]]), "metabase native");
    println!("metabase: native query = {}", body["data"]["rows"]);
}

fn grafana(base: &str, pg_port: u16) {
    let http = Client::builder()
        .timeout(Duration::from_secs(120))
        .build()
        .unwrap();
    wait_for("grafana health", Duration::from_secs(180), || {
        let (s, b) = send(http.get(format!("{base}/api/health")));
        (s == 200 && b["database"] == "ok").then_some(())
    });
    let auth = |r: RequestBuilder| r.basic_auth("admin", Some(ADMIN_PASSWORD));
    let (s, body) = send(
        auth(http.post(format!("{base}/api/datasources"))).json(&json!({
            "name": "herdlake",
            "type": "grafana-postgresql-datasource",
            "access": "proxy",
            "url": format!("host.docker.internal:{pg_port}"),
            "user": "herdlake",
            "jsonData": { "database": "herdlake", "sslmode": "disable", "postgresVersion": 1600 },
            "secureJsonData": { "password": QUERY_TOKEN },
        })),
    );
    assert_eq!(
        s,
        200,
        "grafana add data source: {}",
        redact(&body.to_string())
    );
    let uid = body["datasource"]["uid"]
        .as_str()
        .expect("grafana data source uid")
        .to_owned();

    let (s, body) = send(auth(
        http.get(format!("{base}/api/datasources/uid/{uid}/health")),
    ));
    assert_eq!(
        (s, body["status"].as_str()),
        (200, Some("OK")),
        "grafana health check: {}",
        redact(&body.to_string())
    );
    println!("grafana: data source health = {}", body["message"]);

    let query = |sql: &str, format: &str| {
        let (s, body) = send(
            auth(http.post(format!("{base}/api/ds/query"))).json(&json!({
                "from": "now-30d",
                "to": "now+1h",
                "queries": [{
                    "refId": "A",
                    "datasource": { "uid": uid, "type": "grafana-postgresql-datasource" },
                    "rawSql": sql,
                    "format": format,
                    "rawQuery": true,
                    "editorMode": "code",
                }],
            })),
        );
        let result = &body["results"]["A"];
        assert!(
            s == 200 && result.get("error").is_none(),
            "grafana query {sql:?}: {s} {}",
            redact(&body.to_string())
        );
        result["frames"].clone()
    };

    let frames = query("SELECT count(*) FROM src.t", "table");
    assert_eq!(
        frames[0]["data"]["values"],
        json!([[ROWS]]),
        "grafana count: {frames}"
    );
    println!("grafana: count = {}", frames[0]["data"]["values"]);

    let frames = query(
        "SELECT $__timeGroupAlias(_hl_committed_at, '1m'), count(*) AS rows \
         FROM src.t WHERE $__timeFilter(_hl_committed_at) GROUP BY 1 ORDER BY 1",
        "time_series",
    );
    let points: usize = frames
        .as_array()
        .unwrap()
        .iter()
        .map(|f| {
            f["data"]["values"][1].as_array().map_or(0, |v| {
                v.iter().map(|x| x.as_u64().unwrap_or(0) as usize).sum()
            })
        })
        .sum();
    assert_eq!(points, ROWS, "grafana time series: {frames}");
    println!("grafana: time series ok, {points} rows over the buckets");

    // information_schema.tables as tools that read it directly see it:
    // each source table twice (the view and the lake's internal table of
    // the same name). Printed, not asserted: a known limitation.
    let frames = query(
        "SELECT table_schema || '.' || table_name AS name FROM information_schema.tables \
         WHERE table_schema = 'src' ORDER BY 1",
        "table",
    );
    println!("grafana: tables = {}", frames[0]["data"]["values"]);
}

#[test]
#[ignore = "needs Docker; pulls the Metabase and Grafana images"]
fn metabase_and_grafana_can_query() {
    let free = free_gb();
    assert!(
        free >= 10.0,
        "only {free:.1} GB free; the BI images need room (stopping, see the ledger)"
    );
    let dir = sqlite_dir();
    source_db(dir.path());
    let source = format!(
        "[[source]]\nname = \"src\"\nkind = \"sqlite\"\npath = {:?}\nmatch = \"*\"\n\
         min_interval_ms = 200\nmax_interval_s = 1\ndiscover_interval_s = 2\nauto_install = true\n",
        dir.path().display().to_string()
    );
    let lake = Lake::new(&format!(
        "[server]\nlisten = \"127.0.0.1:0\"\npg_listen = \"0.0.0.0:0\"\nquery_token = {QUERY_TOKEN:?}\n\n\
         [ingest]\ncommit_interval_ms = 200\n\n[query]\nthreads = 2\nmemory_limit = \"1GB\"\n\n{source}"
    ));
    let serve = lake.serve(
        "serve.log",
        &[(
            "HERDLAKE_LOG",
            "info,postgres=warn,tokio_postgres=warn,herdlake_query::pg=debug",
        )],
    );
    serve.wait_ready(Duration::from_secs(60));
    let pg_port = serve.pg_addr(Duration::from_secs(60)).port();
    let http_url = format!(
        "http://{}/v1/query",
        serve.listen_addr(Duration::from_secs(60))
    );
    let http = Client::new();
    wait_for("both tables in the lake", Duration::from_secs(60), || {
        let (s, body) = send(http.post(&http_url).bearer_auth(QUERY_TOKEN).json(&json!({
            "sql": "SELECT (SELECT count(*) FROM src.t) + (SELECT count(*) FROM src.u)"
        })));
        (s == 200 && body["rows"] == json!([[2 * ROWS]])).then_some(())
    });

    let _containers = Containers {
        keep_images: std::env::var("HERDLAKE_BI_KEEP_IMAGES").is_ok_and(|v| v == "1"),
    };
    let grafana_url = start(
        GRAFANA,
        GRAFANA_IMAGE,
        3000,
        &[
            &format!("GF_SECURITY_ADMIN_PASSWORD={ADMIN_PASSWORD}"),
            "GF_ANALYTICS_REPORTING_ENABLED=false",
            "GF_ANALYTICS_CHECK_FOR_UPDATES=false",
            "GF_ANALYTICS_CHECK_FOR_PLUGIN_UPDATES=false",
            "GF_PLUGINS_PREINSTALL_AUTO_UPDATE=false",
        ],
    );
    let metabase_url = start(
        METABASE,
        METABASE_IMAGE,
        3000,
        &[
            "MB_CHECK_FOR_UPDATES=false",
            "MB_ANON_TRACKING_ENABLED=false",
        ],
    );

    let grafana_result = std::panic::catch_unwind(|| grafana(&grafana_url, pg_port));
    let metabase_result = std::panic::catch_unwind(|| metabase(&metabase_url, pg_port));

    let failed = failed_statements(&serve);
    println!(
        "\nstatements the engine refused or failed ({}):",
        failed.len()
    );
    for f in &failed {
        println!("---\n{f}");
    }
    let log = serve.log_text();
    if let Ok(copy) = std::env::var("HERDLAKE_BI_LOG_COPY") {
        std::fs::write(copy, redact(&log)).unwrap();
    }
    assert!(
        !log.contains(QUERY_TOKEN),
        "the query token appeared in the serve log"
    );
    if let Err(e) = grafana_result {
        std::panic::resume_unwind(e);
    }
    if let Err(e) = metabase_result {
        std::panic::resume_unwind(e);
    }
    drop(serve);
}
