//! The status page, `/v1/status` and `/metrics` of a running `serve`.
//! `metrics_use_the_fixed_names` needs the s3 (34900) and iceberg REST
//! (34902) services from `validation/compose.yml`.

mod common;

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::path::Path;
use std::time::{Duration, Instant};

use common::iceberg::{ICEBERG_URI, iceberg_section, secrets, unique_prefix};
use common::*;
use herdlake_testkit::sqlite_dir;
use serde_json::Value;

const ADMIN: &str = "hl-test-admin-token-0001";
const QUERY: &str = "hl-test-query-token-0001";
const PUSH: &str = "hl-test-push-token-00001";

/// Quick commits and folds.
const INGEST: &str = "[ingest]\ncommit_interval_ms = 200\nfold_interval_ms = 400\n\n";

fn server() -> String {
    format!(
        "[server]\nlisten = \"127.0.0.1:0\"\npg_listen = \"127.0.0.1:0\"\n\
         push_token = {PUSH:?}\nquery_token = {QUERY:?}\nadmin_token = {ADMIN:?}\n\n"
    )
}

fn client() -> reqwest::blocking::Client {
    reqwest::blocking::Client::builder()
        .timeout(Duration::from_secs(30))
        .build()
        .unwrap()
}

/// `GET path` with the admin token: the status code and the body.
fn get(addr: SocketAddr, path: &str) -> (u16, String) {
    let resp = client()
        .get(format!("http://{addr}{path}"))
        .bearer_auth(ADMIN)
        .send()
        .unwrap();
    (resp.status().as_u16(), resp.text().unwrap())
}

fn status(addr: SocketAddr) -> Value {
    let (code, text) = get(addr, "/v1/status");
    assert_eq!(code, 200, "{text}");
    serde_json::from_str(&text).unwrap()
}

/// Polls `/v1/status` until `done` holds; fails with the last report.
fn wait_status(
    addr: SocketAddr,
    what: &str,
    timeout: Duration,
    done: impl Fn(&Value) -> bool,
) -> Value {
    let start = Instant::now();
    loop {
        let v = status(addr);
        if done(&v) {
            return v;
        }
        assert!(
            start.elapsed() < timeout,
            "{what}: not reached after {timeout:?}; report:\n{}",
            serde_json::to_string_pretty(&v).unwrap()
        );
        std::thread::sleep(Duration::from_millis(300));
    }
}

fn query(addr: SocketAddr, sql: &str) -> u16 {
    client()
        .post(format!("http://{addr}/v1/query"))
        .bearer_auth(QUERY)
        .json(&serde_json::json!({ "sql": sql }))
        .send()
        .unwrap()
        .status()
        .as_u16()
}

/// The names of the databases in a problem list.
fn listed(report: &Value, list: &str) -> BTreeSet<String> {
    report["problems"][list]["items"]
        .as_array()
        .map(|items| {
            items
                .iter()
                .map(|i| i["db"].as_str().unwrap_or_default().to_owned())
                .collect()
        })
        .unwrap_or_default()
}

fn source<'a>(report: &'a Value, name: &str) -> &'a Value {
    report["sources"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["name"] == name)
        .unwrap_or_else(|| panic!("no source {name} in {report}"))
}

fn assert_no_secrets(what: &str, text: &str, lake: &Lake) {
    for secret in [ADMIN, QUERY, PUSH, lake.db.url.as_str()]
        .into_iter()
        .chain(secrets())
    {
        assert!(!text.contains(secret), "{what} holds a secret:\n{text}");
    }
}

#[test]
fn status_reports_what_the_operator_needs() {
    let dir = sqlite_dir();
    let dbs = names("db", 3);
    sqlite_dbs(dir.path(), &dbs, 10);
    let body = format!(
        "[ingest]\ncommit_interval_ms = 200\nfold_interval_ms = 400\nbuffer_max_bytes = 50000000\n\n{}{}{}",
        sqlite_source("files", dir.path(), ""),
        push_source("app", ""),
        server()
    );
    let lake = Lake::new(&body);
    for db in ["db00", "db01"] {
        let out = lake.run(&["install", "--source", "files", "--db", db]);
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
    }
    // db01 is installed and then its file breaks; db02 never gets triggers.
    corrupt(dir.path(), "db01");

    let serve = lake.serve("serve.log", &[]);
    serve.wait_ready(Duration::from_secs(60));
    let addr = serve.listen_addr(Duration::from_secs(5));

    // Something to commit; a write before the initial snapshot ends up
    // in it, so write until a commit shows.
    let conn = rusqlite::Connection::open(dir.path().join("db00.db")).unwrap();
    let report = wait_status(addr, "problems listed", Duration::from_secs(60), |v| {
        conn.execute_batch("INSERT INTO items (v, n) VALUES ('x', 1)")
            .unwrap();
        listed(v, "not_installed").contains("db02")
            && listed(v, "errors").contains("db01")
            && v["commits"]["count"].as_u64().unwrap_or(0) > 0
            && v["memory"]["instances"]["snapshots"].is_object()
            // Opened when it is first needed.
            && v["memory"]["instances"]["maintenance"].is_object()
    });
    assert_eq!(report["starting"], false);
    assert_eq!(report["mode"], "sync");
    for key in [
        "generated_at",
        "mode",
        "sources",
        "buffer",
        "commits",
        "queries",
        "publish",
        "memory",
        "problems",
    ] {
        assert!(report.get(key).is_some(), "no {key} in {report}");
    }
    assert_eq!(report.as_object().unwrap().len(), 10, "{report}");
    // Every DuckDB instance serve keeps open, with its limit (the lake's
    // default 1 GB, the query engine's 2 GB).
    let memory = &report["memory"];
    let mut sum = 0;
    for (instance, limit) in [
        ("commit", 1_000_000_000u64),
        ("fold", 1_000_000_000),
        ("maintenance", 1_000_000_000),
        ("snapshots", 1_000_000_000),
        ("query", 2_000_000_000),
    ] {
        let m = &memory["instances"][instance];
        assert_eq!(m["limit_bytes"], limit, "{instance}: {memory}");
        let age = m["age_s"].as_f64().unwrap();
        assert!((0.0..60.0).contains(&age), "{instance}: {memory}");
        // The ingest's instances count their trims; the query engine is
        // never trimmed.
        assert_eq!(
            m["cache_trims"].is_u64(),
            instance != "query",
            "{instance}: {memory}"
        );
        let total = m["total_bytes"].as_u64().unwrap();
        let tags: u64 = m["tags"]
            .as_object()
            .unwrap()
            .values()
            .map(|v| v.as_u64().unwrap())
            .sum();
        assert_eq!(total, tags, "{instance}: {memory}");
        sum += total;
    }
    assert_eq!(memory["total_bytes"], sum, "{memory}");
    assert_eq!(memory["limits_total_bytes"], 6_000_000_000u64, "{memory}");
    for list in [
        "not_installed",
        "errors",
        "deleted",
        "schema_pending",
        "mismatches",
    ] {
        assert!(
            report["problems"][list]["total"].is_u64(),
            "{list}: {report}"
        );
    }
    assert_eq!(
        listed(&report, "not_installed"),
        BTreeSet::from(["db02".to_owned()])
    );
    assert_eq!(
        listed(&report, "errors"),
        BTreeSet::from(["db01".to_owned()])
    );
    let files = source(&report, "files");
    assert_eq!(files["kind"], "sqlite");
    assert_eq!(files["mode"], "poll");
    assert_eq!(files["restarts"], 0);
    let app = source(&report, "app");
    assert_eq!(app["mode"], "push");
    assert_eq!(app["push"], true);
    assert_eq!(app["fallback"], false);
    assert!(
        !app["hints"].as_array().unwrap().is_empty(),
        "a push source without fallback gets a hint: {app}"
    );
    assert_eq!(report["buffer"]["max_bytes"], 50_000_000);
    assert!(report["buffer"]["bytes"].is_u64(), "{report}");
    assert!(report["commits"]["p50_ms"].is_number(), "{report}");
    assert!(report["commits"]["p95_ms"].is_number(), "{report}");
    assert!(report["commits"]["p99_ms"].is_number(), "{report}");
    assert!(report["commits"]["max_ms"].is_number(), "{report}");
    assert_eq!(report["publish"]["enabled"], false);

    // Two queries and one refused.
    assert_eq!(query(addr, "SELECT count(*) FROM files.items"), 200);
    assert_eq!(query(addr, "SELECT 1"), 200);
    assert_eq!(query(addr, "DELETE FROM files.items"), 400);
    let q = &status(addr)["queries"];
    assert_eq!(q["ok"], 2, "{q}");
    assert_eq!(q["rejected"], 1, "{q}");
    assert_eq!(q["failed"], 0, "{q}");
    assert_eq!(q["running"], 0, "{q}");
    assert!(q["seconds_sum"].as_f64().unwrap() > 0.0, "{q}");

    // The list of databases says the same, a page at a time.
    let (code, text) = get(addr, "/v1/dbs?status=problem");
    assert_eq!(code, 200, "{text}");
    assert_no_secrets("/v1/dbs", &text, &lake);
    let page: Value = serde_json::from_str(&text).unwrap();
    assert_eq!(page["total"], 2, "{page}");
    assert_eq!(page["items"][0]["db"], "db01", "{page}");
    assert!(page["items"][0]["error"].is_string(), "{page}");
    assert_eq!(page["items"][1]["db"], "db02", "{page}");
    let (_, text) = get(addr, "/v1/dbs?q=DB00");
    let page: Value = serde_json::from_str(&text).unwrap();
    assert_eq!(page["total"], 1, "{page}");
    assert_eq!(page["items"][0]["status"], "live", "{page}");
    assert!(page["items"][0]["last_poll_at"].is_string(), "{page}");

    // The page shows the same, and nothing secret.
    let (code, html) = get(addr, "/status");
    assert_eq!(code, 200);
    assert!(html.contains("db02") && html.contains("db01"), "{html}");
    assert_no_secrets("the status page", &html, &lake);
    assert_no_secrets("the status report", &status(addr).to_string(), &lake);
    let (code, metrics) = get(addr, "/metrics");
    assert_eq!(code, 200);
    assert_no_secrets("the metrics", &metrics, &lake);

    // Without the admin token: refused.
    let resp = client()
        .get(format!("http://{addr}/v1/status"))
        .bearer_auth(QUERY)
        .send()
        .unwrap();
    assert_eq!(resp.status().as_u16(), 401);
    assert!(serve.stop().success());
}

/// Overwrites the start of a SQLite file with garbage.
fn corrupt(dir: &Path, name: &str) {
    for ext in ["-wal", "-shm"] {
        let _ = std::fs::remove_file(dir.join(format!("{name}.db{ext}")));
    }
    let path = dir.join(format!("{name}.db"));
    let mut bytes = std::fs::read(&path).unwrap();
    for b in bytes.iter_mut().take(4096) {
        *b = b'x';
    }
    std::fs::write(&path, bytes).unwrap();
}

/// One sample of the Prometheus text format.
#[derive(Debug)]
struct Sample {
    name: String,
    labels: BTreeMap<String, String>,
    value: f64,
}

/// A minimal parser of the Prometheus text format: comments, then
/// `name{label="value",...} value` lines. Panics on anything else.
fn parse_metrics(text: &str) -> Vec<Sample> {
    let mut out = Vec::new();
    for line in text.lines() {
        if line.is_empty() {
            continue;
        }
        if let Some(rest) = line.strip_prefix('#') {
            let rest = rest.trim_start();
            assert!(
                rest.starts_with("HELP ") || rest.starts_with("TYPE "),
                "bad comment: {line}"
            );
            continue;
        }
        let chars: Vec<char> = line.chars().collect();
        let mut i = 0;
        while i < chars.len()
            && (chars[i].is_ascii_alphanumeric() || chars[i] == '_' || chars[i] == ':')
        {
            i += 1;
        }
        let name: String = chars[..i].iter().collect();
        assert!(
            !name.is_empty() && !name.starts_with(|c: char| c.is_ascii_digit()),
            "bad name: {line}"
        );
        let mut labels = BTreeMap::new();
        if chars.get(i) == Some(&'{') {
            i += 1;
            loop {
                if chars.get(i) == Some(&'}') {
                    i += 1;
                    break;
                }
                let start = i;
                while i < chars.len() && (chars[i].is_ascii_alphanumeric() || chars[i] == '_') {
                    i += 1;
                }
                let key: String = chars[start..i].iter().collect();
                assert!(!key.is_empty(), "bad label: {line}");
                assert_eq!(chars.get(i), Some(&'='), "bad label: {line}");
                assert_eq!(chars.get(i + 1), Some(&'"'), "bad label: {line}");
                i += 2;
                let mut value = String::new();
                loop {
                    match chars.get(i) {
                        Some('\\') => {
                            match chars.get(i + 1) {
                                Some('n') => value.push('\n'),
                                Some('\\') => value.push('\\'),
                                Some('"') => value.push('"'),
                                other => panic!("bad escape {other:?}: {line}"),
                            }
                            i += 2;
                        }
                        Some('"') => {
                            i += 1;
                            break;
                        }
                        Some(c) => {
                            value.push(*c);
                            i += 1;
                        }
                        None => panic!("unterminated label: {line}"),
                    }
                }
                labels.insert(key, value);
                match chars.get(i) {
                    Some(',') => i += 1,
                    Some('}') => {}
                    other => panic!("bad label list at {other:?}: {line}"),
                }
            }
        }
        assert_eq!(chars.get(i), Some(&' '), "no value: {line}");
        let rest: String = chars[i + 1..].iter().collect();
        let value = match rest.as_str() {
            "+Inf" => f64::INFINITY,
            "-Inf" => f64::NEG_INFINITY,
            "NaN" => f64::NAN,
            v => v
                .parse::<f64>()
                .unwrap_or_else(|_| panic!("bad value: {line}")),
        };
        out.push(Sample {
            name,
            labels,
            value,
        });
    }
    out
}

/// The fixed metric names and the labels each sample of them carries.
const METRICS: &[(&str, &[&str])] = &[
    ("herdlake_dbs", &["source", "status"]),
    ("herdlake_buffer_bytes", &[]),
    ("herdlake_buffer_max_bytes", &[]),
    ("herdlake_buffer_oldest_seconds", &[]),
    ("herdlake_commit_seconds", &["quantile"]),
    ("herdlake_changes_total", &["source"]),
    ("herdlake_source_errors_total", &["source"]),
    ("herdlake_source_restarts_total", &["source"]),
    ("herdlake_poll_period_seconds", &["source"]),
    ("herdlake_mismatch_rows", &["source", "table"]),
    ("herdlake_queries_running", &[]),
    ("herdlake_queries_total", &["outcome"]),
    ("herdlake_query_seconds_sum", &[]),
    (
        "herdlake_publish_last_success_timestamp_seconds",
        &["source", "table"],
    ),
    ("herdlake_publish_errors_total", &[]),
    ("herdlake_duckdb_memory_bytes", &["instance", "tag"]),
    ("herdlake_duckdb_memory_limit_bytes", &["instance"]),
    ("herdlake_duckdb_memory_sample_age_seconds", &["instance"]),
    ("herdlake_duckdb_cache_trims_total", &["instance"]),
];

/// The names in `METRICS` with no sample yet.
fn missing_metrics(samples: &[Sample]) -> Vec<&'static str> {
    METRICS
        .iter()
        .filter(|(name, _)| !samples.iter().any(|s| s.name == *name))
        .map(|(name, _)| *name)
        .collect()
}

#[test]
fn metrics_use_the_fixed_names() {
    let dir = sqlite_dir();
    let dbs = names("db", 2);
    sqlite_dbs(dir.path(), &dbs, 20);
    let prefix = unique_prefix();
    let lake = Lake::new(&format!(
        "{INGEST}{}{}{}",
        sqlite_source("files", dir.path(), "auto_install = true"),
        server(),
        iceberg_section(ICEBERG_URI, &prefix)
    ));
    let serve = lake.serve(
        "serve.log",
        &[
            ("HERDLAKE_TEST_PUBLISH_INTERVAL_MS", "1500"),
            ("HERDLAKE_TEST_MISMATCH_INTERVAL_MS", "500"),
        ],
    );
    serve.wait_ready(Duration::from_secs(60));
    let addr = serve.listen_addr(Duration::from_secs(5));
    let writer = Writer::sqlite(dir.path(), &dbs, 3, Duration::from_millis(20));
    std::thread::sleep(Duration::from_secs(2));
    writer.stop();
    assert_eq!(query(addr, "SELECT 1"), 200);

    let start = Instant::now();
    let (text, samples) = loop {
        let (code, text) = get(addr, "/metrics");
        assert_eq!(code, 200, "{text}");
        let samples = parse_metrics(&text);
        let missing = missing_metrics(&samples);
        if missing.is_empty() {
            break (text, samples);
        }
        assert!(
            start.elapsed() < Duration::from_secs(90),
            "missing {missing:?} in:\n{text}\nlog:\n{}",
            serve.log_text()
        );
        std::thread::sleep(Duration::from_millis(500));
    };
    for (name, labels) in METRICS {
        for s in samples.iter().filter(|s| s.name == *name) {
            let keys: Vec<&str> = s.labels.keys().map(String::as_str).collect();
            let mut want: Vec<&str> = labels.to_vec();
            want.sort_unstable();
            assert_eq!(keys, want, "{name}: {s:?}");
        }
    }
    // The publisher's instance shows while a pass runs (every 1.5 s here).
    let start = Instant::now();
    let publish = loop {
        let v = status(addr);
        let p = &v["memory"]["instances"]["publish"];
        if p.is_object() {
            break p.clone();
        }
        assert!(
            start.elapsed() < Duration::from_secs(60),
            "no publish instance in {}\nlog:\n{}",
            v["memory"],
            serve.log_text()
        );
        std::thread::sleep(Duration::from_millis(20));
    };
    assert_eq!(publish["limit_bytes"], 500_000_000u64, "{publish}");
    // A fresh instance may hold nothing yet; the total is its tags' sum.
    let tags: u64 = publish["tags"]
        .as_object()
        .unwrap()
        .values()
        .map(|v| v.as_u64().unwrap())
        .sum();
    assert_eq!(publish["total_bytes"], tags, "{publish}");
    assert!(publish["age_s"].as_f64().unwrap() < 30.0, "{publish}");
    assert!(publish["cache_trims"].is_null(), "{publish}");
    let quantiles: BTreeSet<&str> = samples
        .iter()
        .filter(|s| s.name == "herdlake_commit_seconds")
        .map(|s| s.labels["quantile"].as_str())
        .collect();
    assert_eq!(quantiles, BTreeSet::from(["0.5", "0.95"]));
    let outcomes: BTreeSet<&str> = samples
        .iter()
        .filter(|s| s.name == "herdlake_queries_total")
        .map(|s| s.labels["outcome"].as_str())
        .collect();
    assert_eq!(
        outcomes,
        BTreeSet::from(["ok", "rejected", "failed", "timeout", "busy", "cancelled"])
    );
    let ok = samples
        .iter()
        .find(|s| s.name == "herdlake_queries_total" && s.labels["outcome"] == "ok")
        .unwrap();
    assert!(ok.value >= 1.0, "{ok:?}");
    let changes = samples
        .iter()
        .find(|s| s.name == "herdlake_changes_total" && s.labels["source"] == "files")
        .unwrap();
    assert!(changes.value > 0.0, "{changes:?}");
    let max = samples
        .iter()
        .find(|s| s.name == "herdlake_buffer_max_bytes")
        .unwrap();
    assert!(max.value > 0.0);
    assert_no_secrets("the metrics", &text, &lake);
    assert!(serve.stop().success());
}

#[test]
fn lists_are_capped() {
    let dir = sqlite_dir();
    let dbs = names("db", 2000);
    for name in &dbs {
        let conn = rusqlite::Connection::open(dir.path().join(format!("{name}.db"))).unwrap();
        conn.execute_batch(TABLE_SQL).unwrap();
    }
    let lake = Lake::new(&format!(
        "{INGEST}{}{}",
        sqlite_source("many", dir.path(), "concurrency = 16"),
        server()
    ));
    let serve = lake.serve("serve.log", &[]);
    serve.wait_ready(Duration::from_secs(60));
    let addr = serve.listen_addr(Duration::from_secs(5));
    let report = wait_status(addr, "2000 listed", Duration::from_secs(240), |v| {
        v["problems"]["not_installed"]["total"] == 2000
    });
    let items = report["problems"]["not_installed"]["items"]
        .as_array()
        .unwrap();
    assert_eq!(items.len(), 100);
    let (_, text) = get(addr, "/v1/status");
    assert!(text.len() < 256 * 1024, "{} bytes", text.len());
    let (code, html) = get(addr, "/status");
    assert_eq!(code, 200);
    assert!(html.len() < 512 * 1024, "{} bytes", html.len());
    assert!(serve.stop().success());
}

#[test]
fn a_panicking_source_loop_restarts() {
    let (one, two) = (sqlite_dir(), sqlite_dir());
    let dbs = names("db", 2);
    sqlite_dbs(one.path(), &dbs, 20);
    sqlite_dbs(two.path(), &dbs, 20);
    let lake = Lake::new(&format!(
        "{INGEST}{}{}{}",
        sqlite_source("one", one.path(), "auto_install = true"),
        sqlite_source("two", two.path(), "auto_install = true"),
        server()
    ));
    let serve = lake.serve("serve.log", &[("HERDLAKE_FAILPOINT", "source_loop_panic")]);
    serve.wait_ready(Duration::from_secs(60));
    let addr = serve.listen_addr(Duration::from_secs(5));
    let report = wait_status(addr, "one restart", Duration::from_secs(30), |v| {
        v["sources"]
            .as_array()
            .unwrap()
            .iter()
            .any(|s| s["restarts"] == 1)
    });
    let restarts: Vec<u64> = ["one", "two"]
        .iter()
        .map(|n| source(&report, n)["restarts"].as_u64().unwrap())
        .collect();
    let mut sorted = restarts.clone();
    sorted.sort_unstable();
    assert_eq!(sorted, vec![0, 1], "{report}");
    assert!(serve.log_text().contains("failpoint source_loop_panic"));

    // Both sources sync, before and after more writes.
    for round in 0..2 {
        let w1 = Writer::sqlite(one.path(), &dbs, 11 + round, Duration::from_millis(20));
        let w2 = Writer::sqlite(two.path(), &dbs, 21 + round, Duration::from_millis(20));
        std::thread::sleep(Duration::from_secs(1));
        assert!(w1.stop() > 0);
        assert!(w2.stop() > 0);
        for (name, dir) in [("one", &one), ("two", &two)] {
            wait_match(
                name,
                Duration::from_secs(60),
                || sqlite_rows(dir.path(), &dbs),
                || lake.lake_rows(name),
            );
        }
    }
    let report = status(addr);
    let after: Vec<u64> = ["one", "two"]
        .iter()
        .map(|n| source(&report, n)["restarts"].as_u64().unwrap())
        .collect();
    assert_eq!(after, restarts, "no further restarts: {report}");
    assert!(serve.stop().success());
}

#[test]
fn publish_errors_show_up() {
    let dir = sqlite_dir();
    let dbs = names("db", 2);
    sqlite_dbs(dir.path(), &dbs, 10);
    let dead = format!("http://127.0.0.1:{}", free_port());
    let lake = Lake::new(&format!(
        "{INGEST}{}{}{}",
        sqlite_source("files", dir.path(), "auto_install = true"),
        server(),
        iceberg_section(&dead, &unique_prefix())
    ));
    let serve = lake.serve(
        "serve.log",
        &[("HERDLAKE_TEST_PUBLISH_INTERVAL_MS", "1000")],
    );
    serve.wait_ready(Duration::from_secs(60));
    let addr = serve.listen_addr(Duration::from_secs(5));
    let report = wait_status(addr, "a publish error", Duration::from_secs(60), |v| {
        v["publish"]["tables"]
            .as_array()
            .is_some_and(|t| !t.is_empty() && t.iter().all(|t| t["last_error"].is_string()))
    });
    let publish = &report["publish"];
    assert_eq!(publish["enabled"], true);
    assert!(publish["last_pass_started"].is_string(), "{publish}");
    assert!(publish["last_pass_finished"].is_string(), "{publish}");
    let tables = publish["tables"].as_array().unwrap();
    assert!(
        tables
            .iter()
            .any(|t| t["source"] == "files" && t["table"] == "items"),
        "{publish}"
    );
    for t in tables {
        assert!(t["last_success"].is_null(), "{t}");
    }
    let errors = |text: &str| -> f64 {
        parse_metrics(text)
            .into_iter()
            .find(|s| s.name == "herdlake_publish_errors_total")
            .expect("herdlake_publish_errors_total")
            .value
    };
    let first = errors(&get(addr, "/metrics").1);
    assert!(first >= 1.0, "{first}");
    let start = Instant::now();
    loop {
        let now = errors(&get(addr, "/metrics").1);
        if now > first {
            break;
        }
        assert!(start.elapsed() < Duration::from_secs(30), "stuck at {now}");
        std::thread::sleep(Duration::from_millis(300));
    }
    assert_no_secrets("the status report", &status(addr).to_string(), &lake);
    assert_no_secrets("the status page", &get(addr, "/status").1, &lake);
    assert!(serve.stop().success());
}

#[test]
fn mismatch_rows_are_counted() {
    let dir = sqlite_dir();
    let dbs = names("db", 1);
    sqlite_dbs(dir.path(), &dbs, 5);
    let lake = Lake::new(&format!(
        "{INGEST}{}{}",
        sqlite_source("files", dir.path(), "auto_install = true"),
        server()
    ));
    let serve = lake.serve(
        "serve.log",
        &[("HERDLAKE_TEST_MISMATCH_INTERVAL_MS", "500")],
    );
    serve.wait_ready(Duration::from_secs(60));
    let addr = serve.listen_addr(Duration::from_secs(5));
    wait_match(
        "initial snapshot",
        Duration::from_secs(60),
        || sqlite_rows(dir.path(), &dbs),
        || lake.lake_rows("files"),
    );
    // `n` is INTEGER in the lake; text does not fit.
    let conn = rusqlite::Connection::open(dir.path().join("db00.db")).unwrap();
    conn.execute_batch("INSERT INTO items (v, n) VALUES ('bad', 'not a number')")
        .unwrap();
    let report = wait_status(addr, "one mismatch", Duration::from_secs(60), |v| {
        v["problems"]["mismatches"]["items"]
            .as_array()
            .is_some_and(|items| {
                items
                    .iter()
                    .any(|i| i["source"] == "files" && i["table"] == "items" && i["rows"] == 1)
            })
    });
    assert_eq!(report["problems"]["mismatches"]["total"], 1, "{report}");
    let (_, metrics) = get(addr, "/metrics");
    let sample = parse_metrics(&metrics)
        .into_iter()
        .find(|s| {
            s.name == "herdlake_mismatch_rows"
                && s.labels.get("table").map(String::as_str) == Some("items")
        })
        .expect("herdlake_mismatch_rows for items");
    assert_eq!(sample.value, 1.0);
    assert!(serve.stop().success());
}

#[test]
fn a_hung_registry_does_not_hang_the_status() {
    // A "catalog" that accepts connections and never answers.
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    std::thread::spawn(move || {
        let mut held = Vec::new();
        for conn in listener.incoming() {
            held.push(conn);
        }
    });
    let hung = format!("postgresql://postgres:postgres@127.0.0.1:{port}/herdlake_hung");

    let dir = sqlite_dir();
    let dbs = names("db", 1);
    sqlite_dbs(dir.path(), &dbs, 5);
    let lake = Lake::new(&format!(
        "{INGEST}{}{}",
        sqlite_source("files", dir.path(), "auto_install = true"),
        server()
    ));
    let serve = lake.serve(
        "serve.log",
        &[("HERDLAKE_TEST_STATUS_REGISTRY_URL", hung.as_str())],
    );
    serve.wait_ready(Duration::from_secs(60));
    let addr = serve.listen_addr(Duration::from_secs(5));
    for round in 0..3 {
        let start = Instant::now();
        let report = status(addr);
        let took = start.elapsed();
        assert!(took < Duration::from_secs(10), "round {round}: {took:?}");
        for list in ["not_installed", "errors", "deleted"] {
            let error = report["problems"][list]["error"]
                .as_str()
                .unwrap_or_default();
            assert!(error.contains("registry"), "round {round} {list}: {report}");
        }
        // The rest of the report is there.
        assert_eq!(source(&report, "files")["kind"], "sqlite");
        assert!(report["buffer"]["max_bytes"].as_u64().unwrap() > 0);
        assert!(report["queries"]["enabled"].as_bool().unwrap());
        assert!(!report.to_string().contains(&hung), "{report}");
        let (code, _) = get(addr, "/status");
        assert_eq!(code, 200);
    }
    // The ingest is not held up.
    wait_match(
        "ingest beside a hung status registry",
        Duration::from_secs(60),
        || sqlite_rows(dir.path(), &dbs),
        || lake.lake_rows("files"),
    );
    assert!(serve.stop().success());
}

#[test]
fn a_prepared_statement_counts_once() {
    let dir = sqlite_dir();
    let dbs = names("db", 1);
    sqlite_dbs(dir.path(), &dbs, 5);
    let lake = Lake::new(&format!(
        "{INGEST}{}{}",
        sqlite_source("files", dir.path(), "auto_install = true"),
        server()
    ));
    let serve = lake.serve("serve.log", &[]);
    serve.wait_ready(Duration::from_secs(60));
    let addr = serve.listen_addr(Duration::from_secs(5));
    let pg = serve.pg_addr(Duration::from_secs(60));
    let mut client = postgres::Config::new()
        .host("127.0.0.1")
        .port(pg.port())
        .user("herdlake")
        .dbname("herdlake")
        .password(QUERY)
        .connect_timeout(Duration::from_secs(10))
        .connect(postgres::NoTls)
        .unwrap();
    let before = status(addr)["queries"]["ok"].as_u64().unwrap();
    // Parse, Describe, Bind, Execute: one query.
    let stmt = client.prepare("SELECT 1 AS one").unwrap();
    let rows = client.query(&stmt, &[]).unwrap();
    assert_eq!(rows.len(), 1);
    let q = status(addr)["queries"].clone();
    assert_eq!(q["ok"].as_u64().unwrap(), before + 1, "{q}");
    assert_eq!(q["running"], 0, "{q}");
    drop(client);
    assert!(serve.stop().success());
}

/// A `[server]` section on a fixed port, so the status command can find
/// serve; `admin` adds the admin token.
fn fixed_server(port: u16, admin: bool) -> String {
    let admin = if admin {
        format!("admin_token = {ADMIN:?}\n")
    } else {
        String::new()
    };
    format!(
        "[server]\nlisten = \"127.0.0.1:{port}\"\npg_listen = \"127.0.0.1:0\"\n\
         push_token = {PUSH:?}\nquery_token = {QUERY:?}\n{admin}\n"
    )
}

fn text(out: &std::process::Output) -> (String, String) {
    (
        String::from_utf8_lossy(&out.stdout).into_owned(),
        String::from_utf8_lossy(&out.stderr).into_owned(),
    )
}

#[test]
fn status_with_live_serve() {
    let dir = sqlite_dir();
    sqlite_dbs(dir.path(), &names("db", 3), 10);
    let port = free_port();
    let lake = Lake::new(&format!(
        "{INGEST}{}{}{}",
        sqlite_source("files", dir.path(), ""),
        push_source("app", ""),
        fixed_server(port, true)
    ));
    let out = lake.run(&["install", "--source", "files", "--db", "db00"]);
    assert!(out.status.success());
    let serve = lake.serve("serve.log", &[]);
    serve.wait_ready(Duration::from_secs(60));
    let addr = serve.listen_addr(Duration::from_secs(5));
    wait_status(addr, "db00 live", Duration::from_secs(60), |v| {
        source(v, "files")["dbs"]["live"] == 1
    });

    let out = lake.run(&["status"]);
    let (stdout, stderr) = text(&out);
    assert!(out.status.success(), "{stderr}");
    assert!(stdout.contains("serve: running\n"), "{stdout}");
    let files = stdout
        .lines()
        .find(|l| l.starts_with("source files"))
        .unwrap_or_else(|| panic!("no files line:\n{stdout}"));
    for part in [
        "sqlite",
        "poll",
        "live 1",
        "not_installed 2",
        "poll every 0.2s",
    ] {
        assert!(files.contains(part), "{part} missing in {files:?}");
    }
    let app = stdout
        .lines()
        .find(|l| l.starts_with("source app"))
        .unwrap_or_else(|| panic!("no app line:\n{stdout}"));
    assert!(app.contains("push"), "{app}");
    assert!(
        stdout.contains(
            "problems: not_installed 2, errors 0, deleted 0, schema_pending 0, mismatches 0"
        ),
        "{stdout}"
    );
    for secret in [ADMIN, QUERY, PUSH] {
        assert!(
            !stdout.contains(secret) && !stderr.contains(secret),
            "{stdout}{stderr}"
        );
    }
    assert!(serve.stop().success());
}

#[test]
fn status_without_serve_reads_the_registry() {
    let dir = sqlite_dir();
    sqlite_dbs(dir.path(), &names("db", 3), 10);
    let lake = Lake::new(&format!(
        "{INGEST}{}{}",
        sqlite_source("files", dir.path(), ""),
        fixed_server(free_port(), true)
    ));
    // db00 is live after a sync; db01 is installed and broken; db02 has
    // no triggers.
    for db in ["db00", "db01"] {
        let out = lake.run(&["install", "--source", "files", "--db", db]);
        assert!(out.status.success());
    }
    corrupt(dir.path(), "db01");
    {
        let serve = lake.serve("serve.log", &[]);
        serve.wait_ready(Duration::from_secs(60));
        let addr = serve.listen_addr(Duration::from_secs(5));
        wait_status(addr, "registry settled", Duration::from_secs(60), |v| {
            listed(v, "errors").contains("db01") && listed(v, "not_installed").contains("db02")
        });
        assert!(serve.stop().success());
    }
    lake.wait_lock_free();

    let out = lake.run(&["status"]);
    let (stdout, stderr) = text(&out);
    assert_eq!(out.status.code(), Some(0), "{stderr}");
    assert!(stdout.contains("serve: not running"), "{stdout}");
    let files = stdout
        .lines()
        .find(|l| l.starts_with("source files"))
        .unwrap_or_else(|| panic!("no files line:\n{stdout}"));
    for part in ["error 1", "not_installed 1"] {
        assert!(files.contains(part), "{part} missing in {files:?}");
    }
    assert!(stdout.contains("not installed: files/db02"), "{stdout}");
    assert!(stdout.contains("error: files/db01"), "{stdout}");
    assert!(!stdout.contains(&lake.db.url), "{stdout}");
}

#[test]
fn status_without_admin_token() {
    let dir = sqlite_dir();
    sqlite_dbs(dir.path(), &names("db", 2), 5);
    let lake = Lake::new(&format!(
        "{INGEST}{}{}",
        sqlite_source("files", dir.path(), ""),
        fixed_server(free_port(), false)
    ));
    let serve = lake.serve("serve.log", &[]);
    serve.wait_ready(Duration::from_secs(60));

    let out = lake.run(&["status"]);
    let (stdout, stderr) = text(&out);
    assert_eq!(out.status.code(), Some(0), "{stderr}");
    assert!(
        stdout.contains("serve: running (set server.admin_token for live status)"),
        "{stdout}"
    );
    assert!(stdout.contains("source files"), "{stdout}");
    assert!(stdout.contains("not_installed 2"), "{stdout}");
    assert!(serve.stop().success());
}

#[test]
fn status_with_unreachable_registry_exits_1() {
    let dir = sqlite_dir();
    sqlite_dbs(dir.path(), &names("db", 1), 5);
    let lake = Lake::new(&format!(
        "{}{}",
        sqlite_source("files", dir.path(), ""),
        fixed_server(free_port(), true)
    ));
    // Nothing listens on this port.
    let url = format!(
        "postgresql://postgres:secret-pw@127.0.0.1:{}/nope",
        free_port()
    );
    let cfg = std::fs::read_to_string(&lake.config).unwrap();
    let broken = lake.dir.path().join("broken.toml");
    std::fs::write(&broken, cfg.replace(&lake.db.url, &url)).unwrap();
    let out = std::process::Command::new(bin())
        .args(["status", "-c"])
        .arg(&broken)
        .output()
        .unwrap();
    let (stdout, stderr) = text(&out);
    assert_eq!(out.status.code(), Some(1), "{stdout}{stderr}");
    assert!(stdout.contains("serve: not running"), "{stdout}");
    assert!(!stdout.contains("secret-pw") && !stderr.contains("secret-pw"));
}

#[test]
fn status_with_a_wrong_admin_token_falls_back() {
    let dir = sqlite_dir();
    sqlite_dbs(dir.path(), &names("db", 2), 5);
    let port = free_port();
    let lake = Lake::new(&format!(
        "{INGEST}{}{}",
        sqlite_source("files", dir.path(), ""),
        fixed_server(port, true)
    ));
    let serve = lake.serve("serve.log", &[]);
    serve.wait_ready(Duration::from_secs(60));
    // The client config carries another admin token than serve's.
    let cfg = std::fs::read_to_string(&lake.config).unwrap();
    let other = lake.dir.path().join("other.toml");
    std::fs::write(&other, cfg.replace(ADMIN, "hl-test-admin-token-WRONG")).unwrap();
    let out = std::process::Command::new(bin())
        .args(["status", "-c"])
        .arg(&other)
        .output()
        .unwrap();
    let (stdout, stderr) = text(&out);
    assert_eq!(out.status.code(), Some(0), "{stderr}");
    assert!(
        stdout.contains("serve: running (admin token refused)"),
        "{stdout}"
    );
    assert!(stdout.contains("source files"), "{stdout}");
    for secret in [ADMIN, "hl-test-admin-token-WRONG"] {
        assert!(
            !stdout.contains(secret) && !stderr.contains(secret),
            "{stdout}{stderr}"
        );
    }
    assert!(serve.stop().success());
}

#[test]
fn status_with_a_foreign_listener_falls_back() {
    use std::io::{Read, Write};
    let dir = sqlite_dir();
    sqlite_dbs(dir.path(), &names("db", 1), 5);
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut s) = stream else { break };
            let mut buf = [0u8; 2048];
            let _ = s.read(&mut buf);
            let _ = s.write_all(
                b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
            );
        }
    });
    let lake = Lake::new(&format!(
        "{}{}",
        sqlite_source("files", dir.path(), ""),
        fixed_server(port, true)
    ));
    // Creates the registry.
    let out = lake.run(&["install", "--source", "files", "--db", "db00"]);
    assert!(out.status.success());
    let out = lake.run(&["status"]);
    let (stdout, stderr) = text(&out);
    assert_eq!(out.status.code(), Some(0), "{stderr}");
    assert!(
        stdout.contains("serve: running (live status unavailable: HTTP 404)"),
        "{stdout}"
    );
    assert!(stdout.contains("source files"), "{stdout}");
}

/// The ingest's DuckDB instances are trimmed on their own threads every
/// `maintenance.cache_trim_interval_s` (shortened here), and never with 0.
#[test]
fn cache_trims_reach_every_ingest_instance() {
    let trimmed = ["commit", "fold", "maintenance", "snapshots"];
    let trims =
        |v: &Value, instance: &str| v["memory"]["instances"][instance]["cache_trims"].as_u64();
    let env = [
        ("HERDLAKE_TEST_CACHE_TRIM_MS", "200"),
        ("HERDLAKE_TEST_TRIM_MIN_BYTES", "0"),
    ];
    for (interval, on) in [
        ("", true),
        ("[maintenance]\ncache_trim_interval_s = 0\n\n", false),
    ] {
        let dir = sqlite_dir();
        let dbs = names("db", 2);
        sqlite_dbs(dir.path(), &dbs, 10);
        let lake = Lake::new(&format!(
            "{INGEST}{interval}{}{}",
            sqlite_source("files", dir.path(), "auto_install = true"),
            server()
        ));
        let serve = lake.serve("serve.log", &env);
        serve.wait_ready(Duration::from_secs(60));
        let addr = serve.listen_addr(Duration::from_secs(5));
        let writer = Writer::sqlite(dir.path(), &dbs, 3, Duration::from_millis(20));
        let report = if on {
            wait_status(
                addr,
                "two trims of each instance",
                Duration::from_secs(60),
                |v| trimmed.iter().all(|i| trims(v, i).is_some_and(|n| n >= 2)),
            )
        } else {
            wait_status(
                addr,
                "every instance sampled",
                Duration::from_secs(60),
                |v| {
                    trimmed.iter().all(|i| trims(v, i).is_some())
                        && v["commits"]["count"].as_u64().unwrap_or(0) > 0
                },
            );
            std::thread::sleep(Duration::from_secs(3));
            let v = status(addr);
            for i in trimmed {
                assert_eq!(trims(&v, i), Some(0), "{i}: {}", v["memory"]);
            }
            v
        };
        // The lake still commits after the trims.
        let before = report["commits"]["count"].as_u64().unwrap();
        wait_status(
            addr,
            "a commit after the trims",
            Duration::from_secs(30),
            |v| v["commits"]["count"].as_u64().unwrap_or(0) > before,
        );
        writer.stop();
        let log = serve.log_text();
        assert!(!log.contains("trimming the DuckDB caches failed"), "{log}");
        assert!(!log.contains("left low"), "{log}");
        assert!(serve.stop().success());
    }
}

#[test]
fn status_counts_the_bytes_of_the_changes_read() {
    let dir = sqlite_dir();
    let dbs = names("db", 1);
    sqlite_dbs(dir.path(), &dbs, 0);
    let lake = Lake::new(&format!(
        "{INGEST}{}{}",
        sqlite_source("files", dir.path(), "auto_install = true"),
        server()
    ));
    let serve = lake.serve("serve.log", &[]);
    serve.wait_ready(Duration::from_secs(60));
    let addr = serve.listen_addr(Duration::from_secs(5));
    wait_status(addr, "db00 live", Duration::from_secs(60), |v| {
        source(v, "files")["dbs"]["live"] == 1
    });
    let before = source(&status(addr), "files")["change_bytes"]
        .as_u64()
        .unwrap();

    let conn = rusqlite::Connection::open(dir.path().join("db00.db")).unwrap();
    let tx = conn.unchecked_transaction().unwrap();
    for i in 0..100 {
        tx.execute(
            "INSERT INTO items (v, n) VALUES (?, ?)",
            rusqlite::params!["x".repeat(1000), i],
        )
        .unwrap();
    }
    tx.commit().unwrap();
    let v = wait_status(addr, "100 changes read", Duration::from_secs(60), |v| {
        source(v, "files")["changes"].as_u64() >= Some(100)
    });
    let bytes = source(&v, "files")["change_bytes"].as_u64().unwrap() - before;
    assert!((100_000..400_000).contains(&bytes), "{bytes} bytes");

    let (code, metrics) = get(addr, "/metrics");
    assert_eq!(code, 200);
    let now = source(&status(addr), "files")["change_bytes"]
        .as_u64()
        .unwrap();
    let line = format!("herdlake_change_bytes_total{{source=\"files\"}} {now}");
    assert!(
        metrics.lines().any(|l| l == line),
        "{line} not in\n{metrics}"
    );
    assert!(serve.stop().success());
}
