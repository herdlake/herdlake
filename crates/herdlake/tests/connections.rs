//! `lake.catalog_max_connections` bounds the catalog connections of one
//! `serve`, also while a snapshot, writes and several queries run at once.

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use common::{Lake, Writer, names, sqlite_dbs, sqlite_rows, sqlite_source, wait_match};
use herdlake_testkit::sqlite_dir;
use reqwest::StatusCode;
use serde_json::json;

const QUERY_TOKEN: &str = "connections-test-token-0123456789";

/// Connections to the lake's catalog database now.
fn connections(admin_url: &str, db: &str) -> usize {
    let mut admin = postgres::Client::connect(admin_url, postgres::NoTls).unwrap();
    let n: i64 = admin
        .query_one(
            "SELECT count(*) FROM pg_stat_activity WHERE datname = $1",
            &[&db],
        )
        .unwrap()
        .get(0);
    usize::try_from(n).unwrap()
}

#[test]
fn a_capped_serve_stays_within_its_connections() {
    let dir = sqlite_dir();
    let dbs = names("db", 5);
    sqlite_dbs(dir.path(), &dbs[1..], 200);
    // Big enough that its snapshot runs while the connections are counted.
    sqlite_dbs(dir.path(), &dbs[..1], 20_000);
    let lake = Lake::new(&format!(
        "catalog_max_connections = 10\n\n\
         [server]\nlisten = \"127.0.0.1:0\"\npg_listen = \"127.0.0.1:0\"\nquery_token = {QUERY_TOKEN:?}\n\n\
         [ingest]\ncommit_interval_ms = 200\n\n\
         [query]\nthreads = 2\nmemory_limit = \"1GB\"\nmax_concurrency = 8\n\n{}",
        sqlite_source("files", dir.path(), "auto_install = true")
    ));
    let (base, name) = lake.db.url.rsplit_once('/').unwrap();
    let admin = format!("{base}/postgres");
    let name = name.to_owned();

    let serve = lake.serve("serve.log", &[]);
    let url = format!(
        "http://{}/v1/query",
        serve.listen_addr(Duration::from_secs(60))
    );
    serve.wait_ready(Duration::from_secs(60));
    let cfg = lake.config();
    wait_match(
        "first snapshots",
        Duration::from_secs(120),
        || sqlite_rows(dir.path(), &dbs),
        || common::lake_rows(&cfg, "files", "items"),
    );
    let writer = Writer::sqlite(dir.path(), &dbs, 3, Duration::from_millis(20));

    // `herdlake sync` is a process of its own with its own connections:
    // it only asks for the snapshot, which serve then takes while the
    // connections are counted.
    let out = lake.run(&["sync", "--source", "files", "--db", "db00"]);
    assert!(
        out.status.success(),
        "sync: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let stop = Arc::new(AtomicBool::new(false));
    let most = Arc::new(AtomicUsize::new(0));
    let sampler = {
        let (stop, most, admin, name) = (stop.clone(), most.clone(), admin.clone(), name.clone());
        std::thread::spawn(move || {
            while !stop.load(Ordering::SeqCst) {
                most.fetch_max(connections(&admin, &name), Ordering::SeqCst);
                std::thread::sleep(Duration::from_millis(200));
            }
        })
    };
    let queries: Vec<_> = (0..8)
        .map(|_| {
            let (stop, url) = (stop.clone(), url.clone());
            std::thread::spawn(move || {
                let client = reqwest::blocking::Client::new();
                let mut answered = 0u32;
                while !stop.load(Ordering::SeqCst) {
                    let started = Instant::now();
                    let response = client
                        .post(&url)
                        .bearer_auth(QUERY_TOKEN)
                        .json(&json!({ "sql": "SELECT count(*), sum(n) FROM files.items" }))
                        .timeout(Duration::from_secs(60))
                        .send()
                        .unwrap();
                    let status = response.status();
                    assert!(
                        status == StatusCode::OK
                            || status == StatusCode::SERVICE_UNAVAILABLE
                            || status == StatusCode::TOO_MANY_REQUESTS,
                        "query answered {status}: {}",
                        response.text().unwrap_or_default()
                    );
                    assert!(
                        started.elapsed() < Duration::from_secs(30),
                        "a query waited {:?}",
                        started.elapsed()
                    );
                    if status == StatusCode::OK {
                        answered += 1;
                    }
                }
                answered
            })
        })
        .collect();

    std::thread::sleep(Duration::from_secs(40));

    stop.store(true, Ordering::SeqCst);
    let answered: u32 = queries.into_iter().map(|q| q.join().unwrap()).sum();
    sampler.join().unwrap();
    writer.stop();
    wait_match(
        "capped",
        Duration::from_secs(120),
        || sqlite_rows(dir.path(), &dbs),
        || common::lake_rows(&cfg, "files", "items"),
    );
    let most = most.load(Ordering::SeqCst);
    eprintln!("most catalog connections: {most}");
    assert!(answered > 0, "no query was answered");
    assert!(most <= 10, "{most} catalog connections");
    assert!(serve.stop().success());
}

/// With Iceberg on, the publish pass (its DuckDB instance and its rewrite
/// lock) and the registry reads of `/v1/status` fit the cap too, and a
/// publish pass does not stall on it.
#[test]
fn a_capped_serve_with_iceberg_and_status_stays_within_its_connections() {
    use common::iceberg::{ICEBERG_URI, Iceberg, iceberg_section, unique_prefix, wait_published};
    const ADMIN: &str = "connections-admin-token-0123456789";
    let dir = sqlite_dir();
    let dbs = names("db", 3);
    sqlite_dbs(dir.path(), &dbs, 200);
    let prefix = unique_prefix();
    let lake = Lake::new(&format!(
        "catalog_max_connections = 13\n\n\
         [server]\nlisten = \"127.0.0.1:0\"\npg_listen = \"127.0.0.1:0\"\n\
         query_token = {QUERY_TOKEN:?}\nadmin_token = {ADMIN:?}\n\n\
         [ingest]\ncommit_interval_ms = 200\nfold_interval_ms = 400\n\n\
         [query]\nthreads = 2\nmemory_limit = \"1GB\"\nmax_concurrency = 8\n\n{}\n{}",
        sqlite_source("files", dir.path(), "auto_install = true"),
        iceberg_section(ICEBERG_URI, &prefix)
    ));
    let ice = Iceberg::new(&prefix, lake.dir.path());
    let (base, name) = lake.db.url.rsplit_once('/').unwrap();
    let admin = format!("{base}/postgres");
    let name = name.to_owned();

    let serve = lake.serve(
        "serve.log",
        &[("HERDLAKE_TEST_PUBLISH_INTERVAL_MS", "1000")],
    );
    let addr = serve.listen_addr(Duration::from_secs(60));
    let url = format!("http://{addr}/v1/query");
    serve.wait_ready(Duration::from_secs(60));
    let cfg = lake.config();
    wait_match(
        "first snapshots",
        Duration::from_secs(120),
        || sqlite_rows(dir.path(), &dbs),
        || common::lake_rows(&cfg, "files", "items"),
    );
    let writer = Writer::sqlite(dir.path(), &dbs, 3, Duration::from_millis(20));

    let stop = Arc::new(AtomicBool::new(false));
    let most = Arc::new(AtomicUsize::new(0));
    let sampler = {
        let (stop, most, admin, name) = (stop.clone(), most.clone(), admin.clone(), name.clone());
        std::thread::spawn(move || {
            while !stop.load(Ordering::SeqCst) {
                most.fetch_max(connections(&admin, &name), Ordering::SeqCst);
                std::thread::sleep(Duration::from_millis(100));
            }
        })
    };
    let status = {
        let stop = stop.clone();
        std::thread::spawn(move || {
            let client = reqwest::blocking::Client::new();
            while !stop.load(Ordering::SeqCst) {
                let r = client
                    .get(format!("http://{addr}/v1/status"))
                    .bearer_auth(ADMIN)
                    .timeout(Duration::from_secs(30))
                    .send()
                    .unwrap();
                assert_eq!(r.status(), StatusCode::OK);
                std::thread::sleep(Duration::from_millis(200));
            }
        })
    };
    let queries: Vec<_> = (0..8)
        .map(|_| {
            let (stop, url) = (stop.clone(), url.clone());
            std::thread::spawn(move || {
                let client = reqwest::blocking::Client::new();
                while !stop.load(Ordering::SeqCst) {
                    let status = client
                        .post(&url)
                        .bearer_auth(QUERY_TOKEN)
                        .json(&json!({ "sql": "SELECT count(*) FROM files.items a JOIN files.items b ON a.n % 7 = b.n % 7" }))
                        .timeout(Duration::from_secs(60))
                        .send()
                        .unwrap()
                        .status();
                    assert!(
                        status == StatusCode::OK
                            || status == StatusCode::SERVICE_UNAVAILABLE
                            || status == StatusCode::TOO_MANY_REQUESTS,
                        "query answered {status}"
                    );
                }
            })
        })
        .collect();

    std::thread::sleep(Duration::from_secs(30));
    writer.stop();
    wait_published(
        "while capped",
        &ice,
        &cfg,
        "files",
        Duration::from_secs(60),
        || sqlite_rows(dir.path(), &dbs),
    );
    stop.store(true, Ordering::SeqCst);
    for q in queries {
        q.join().unwrap();
    }
    status.join().unwrap();
    sampler.join().unwrap();
    let most = most.load(Ordering::SeqCst);
    eprintln!("most catalog connections: {most}");
    assert!(most <= 13, "{most} catalog connections");
    assert!(serve.stop().success());
}
