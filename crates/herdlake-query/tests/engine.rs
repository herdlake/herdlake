//! Limits of the query engine: time, cancellation, concurrency, rows,
//! memory, and what errors may show.

mod common;

use std::sync::Arc;
use std::time::{Duration, Instant};

use common::*;
use herdlake_core::config::{LakeSection, QuerySection, S3Section};
use herdlake_query::{CancelToken, QueryEngine, QueryError};

/// Runs for minutes unless interrupted.
const SLOW: &str = "SELECT count(*) FROM range(1000000000) a, range(1000000) b \
                    WHERE (a.range * 31 + b.range) % 1000003 = 7";

fn open(lake: &TestLake, cfg: QuerySection) -> Arc<QueryEngine> {
    Arc::new(engine(lake, &cfg, Arc::new(Pending::default())))
}

fn assert_quick_select(engine: &QueryEngine) {
    let start = Instant::now();
    assert_eq!(rows(engine, "SELECT 1"), vec![vec!["1".to_owned()]]);
    assert!(
        start.elapsed() < Duration::from_secs(1),
        "{:?}",
        start.elapsed()
    );
}

#[test]
fn timeout_interrupts_and_next_query_runs() {
    let lake = test_lake();
    let engine = open(
        &lake,
        QuerySection {
            timeout_s: 1,
            ..query_cfg()
        },
    );
    let start = Instant::now();
    match run(&engine, SLOW) {
        Err(QueryError::TimedOut) => {}
        other => panic!("{:?}", other.map(|r| text(&r))),
    }
    let took = start.elapsed();
    assert!(
        took >= Duration::from_secs(1) && took < Duration::from_secs(5),
        "{took:?}"
    );
    assert_quick_select(&engine);
    assert_eq!(QueryError::TimedOut.to_string(), "query timed out");
}

#[test]
fn cancel_interrupts() {
    let lake = test_lake();
    let engine = open(&lake, query_cfg());
    let cancel = CancelToken::new();
    let (e, c) = (engine.clone(), cancel.clone());
    let worker = std::thread::spawn(move || {
        let start = Instant::now();
        (e.run(SLOW, &c), start.elapsed())
    });
    std::thread::sleep(Duration::from_millis(500));
    cancel.cancel();
    let (result, took) = worker.join().unwrap();
    assert!(
        matches!(result, Err(QueryError::Cancelled)),
        "{:?}",
        result.map(|r| text(&r))
    );
    assert!(took < Duration::from_secs(5), "{took:?}");
    // A token cancelled before the query starts.
    assert!(matches!(
        engine.run("SELECT 1", &cancel),
        Err(QueryError::Cancelled)
    ));
    assert_quick_select(&engine);
}

#[test]
fn busy_when_full() {
    let lake = test_lake();
    let engine = open(
        &lake,
        QuerySection {
            max_concurrency: 1,
            ..query_cfg()
        },
    );
    let cancel = CancelToken::new();
    let (e, c) = (engine.clone(), cancel.clone());
    let worker = std::thread::spawn(move || e.run(SLOW, &c));
    // Probing at once could take the only slot before the worker does.
    std::thread::sleep(Duration::from_millis(300));
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut seen_busy = false;
    while Instant::now() < deadline && !worker.is_finished() {
        let start = Instant::now();
        match run(&engine, "SELECT 1") {
            Err(QueryError::Busy) => {
                assert!(
                    start.elapsed() < Duration::from_millis(100),
                    "refused at once"
                );
                seen_busy = true;
                break;
            }
            // The worker may not hold its slot yet.
            Ok(_) => std::thread::sleep(Duration::from_millis(20)),
            Err(e) => panic!("{e}"),
        }
    }
    assert!(
        seen_busy,
        "never refused; the first query ended with {:?}",
        worker.join().unwrap().map(|r| text(&r))
    );
    cancel.cancel();
    assert!(matches!(worker.join().unwrap(), Err(QueryError::Cancelled)));
    // The slot is free again.
    assert_quick_select(&engine);
}

#[test]
fn row_limit_truncates() {
    let lake = test_lake();
    let engine = open(
        &lake,
        QuerySection {
            max_rows: 10,
            ..query_cfg()
        },
    );
    let r = run(&engine, "FROM range(100)").unwrap();
    assert_eq!(text(&r).len(), 10);
    assert!(r.truncated);
    assert_eq!(columns(&r), ["range"]);
    let r = run(&engine, "FROM range(10)").unwrap();
    assert_eq!(text(&r).len(), 10);
    assert!(!r.truncated, "exactly max_rows is complete");
    // More rows than one Arrow batch holds.
    let r = run(
        &engine,
        "SELECT range % 7 AS x FROM range(100000) ORDER BY range",
    )
    .unwrap();
    assert_eq!(text(&r).len(), 10);
    assert!(r.truncated);
    let long = format!("SELECT 1 -- {}", "x".repeat(query_cfg().max_sql_bytes));
    assert!(matches!(run(&engine, &long), Err(QueryError::Rejected(_))));
    let r = run(&engine, "SELECT 1 WHERE false").unwrap();
    assert_eq!(text(&r).len(), 0);
    assert!(!r.truncated);
}

#[test]
fn memory_limit_is_an_error_not_a_crash() {
    let lake = test_lake();
    let engine = open(
        &lake,
        QuerySection {
            memory_limit: "64MB".to_owned(),
            ..query_cfg()
        },
    );
    let big = "SELECT count(DISTINCT x) FROM (SELECT range::VARCHAR || repeat('x', 50) AS x FROM range(20000000))";
    match run(&engine, big) {
        Err(QueryError::Failed(msg)) => assert!(msg.to_lowercase().contains("memory"), "{msg}"),
        other => panic!("{:?}", other.map(|r| text(&r))),
    }
    assert_quick_select(&engine);
    assert_eq!(
        rows(&engine, "SELECT sum(range) FROM range(1000)"),
        vec![vec!["499500".to_owned()]]
    );
}

const SECRET: &str = "hl-s3-secret-9f8e7d6c5b4a";
const KEY_ID: &str = "hl-s3-key-1a2b3c";
const PASSWORD: &str = "hl_wrong_pw_7f3a2c";

fn with_s3(mut cfg: LakeSection) -> LakeSection {
    cfg.s3 = Some(S3Section {
        session_token: None,
        key_id: KEY_ID.to_owned(),
        secret: SECRET.to_owned(),
        endpoint: Some("127.0.0.1:1".to_owned()),
        region: "us-east-1".to_owned(),
        url_style: "path".to_owned(),
        use_ssl: false,
    });
    cfg
}

fn assert_clean(text: &str) {
    for s in [SECRET, KEY_ID, PASSWORD] {
        assert!(!text.contains(s), "{s} leaked: {text}");
    }
}

#[test]
fn errors_hide_secrets() {
    let lake = test_lake();
    // Attaching fails: wrong catalog password, with an S3 secret configured.
    let mut bad = with_s3(lake.cfg.clone());
    bad.catalog = format!("postgresql://postgres:{PASSWORD}@127.0.0.1:34321/postgres");
    let err = match QueryEngine::open(&bad, &query_cfg(), Arc::new(Pending::default())) {
        Ok(_) => panic!("opened with a wrong password"),
        Err(e) => e,
    };
    assert_clean(&format!("{err:#}"));
    assert_clean(&format!("{err:?}"));
    // An S3 data path that cannot be reached.
    let mut s3_path = with_s3(lake.cfg.clone());
    s3_path.data_path = "s3://herdlake-test-none/lake/".to_owned();
    if let Err(e) = QueryEngine::open(&s3_path, &query_cfg(), Arc::new(Pending::default())) {
        assert_clean(&format!("{e:#}"));
    }

    // Queries fail with the secret loaded in the engine.
    herdlake_lake::Catalog::new(&lake.conn())
        .ensure_internal()
        .unwrap();
    let engine = QueryEngine::open(
        &with_s3(lake.cfg.clone()),
        &query_cfg(),
        Arc::new(Pending::default()),
    )
    .unwrap();
    for sql in [
        "SELECT 'abc'::INTEGER",
        "SELECT * FROM no_such_table",
        "FROM 's3://herdlake-test-none/x.parquet'",
        "SELECT current_setting('s3_secret_access_key')",
        "FROM duckdb_secrets()",
        "SELECT * FROM which_secret('s3://herdlake-test-none/x', 's3')",
    ] {
        let err = match engine.run(sql, &CancelToken::new()) {
            Ok(r) => panic!("{sql}: {:?}", text(&r)),
            Err(e) => e,
        };
        assert_clean(&err.to_string());
        assert_clean(&format!("{err:?}"));
    }
}

/// What `duckdb_databases()` shows of the attached lake: never the catalog
/// password, which goes into a postgres secret instead.
#[test]
fn the_attach_string_holds_no_catalog_password() {
    let lake = test_lake();
    let db = lake.cfg.catalog.rsplit('/').next().unwrap().to_owned();
    let mut kv = lake.cfg.clone();
    kv.catalog =
        format!("postgres:host=127.0.0.1 port=34321 user=postgres password='postgres' dbname={db}");
    for cfg in [lake.cfg.clone(), kv] {
        assert!(cfg.catalog.contains("postgres@") || cfg.catalog.contains("password="));
        let engine = QueryEngine::open(&cfg, &query_cfg(), Arc::new(Pending::default()));
        let engine = match engine {
            Ok(e) => e,
            Err(_) => {
                herdlake_lake::Catalog::new(&lake.conn())
                    .ensure_internal()
                    .unwrap();
                QueryEngine::open(&cfg, &query_cfg(), Arc::new(Pending::default())).unwrap()
            }
        };
        let conn = engine.unchecked_connection().unwrap();
        let paths: Vec<String> = conn
            .prepare("SELECT coalesce(path, '') FROM duckdb_databases()")
            .unwrap()
            .query_map([], |r| r.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert!(paths.iter().any(|p| p.contains(&db)), "{paths:?}");
        for p in &paths {
            assert!(!p.contains(":postgres@") && !p.contains("password"), "{p}");
        }
        assert_eq!(rows(&engine, "SELECT 1"), vec![vec!["1".to_owned()]]);
    }
}
