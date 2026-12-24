//! `herdlake install` and `serve` against real Cloudflare D1 and the real
//! Turso database of the repository `.env`. Ignored by default; run with
//! `cargo test -p herdlake --test remote_d1 -- --ignored --test-threads=1`.
//!
//! D1: only `herdlake-test-p2-a/b/c` (they must exist; none is created).
//! Turso: only `herdlake_test_p2_*` tables, dropped at the end, behind a
//! preflight that refuses a database holding anything else.

mod common;

use std::sync::Arc;
use std::time::{Duration, Instant};

use common::*;
use herdlake_core::config::LibsqlDatabase;
use herdlake_core::{Rows, SqlValue};
use herdlake_sources::{ApiBudget, Client, D1Client, DbRef, LibsqlClient, SourceError};
use herdlake_testkit::{assert_test_name, env_var};

const D1_DATABASES: [&str; 3] = [
    "herdlake-test-p2-a",
    "herdlake-test-p2-b",
    "herdlake-test-p2-c",
];

/// Calls allowed to the whole test (serve, install and the test itself)
/// in five minutes.
const CALL_LIMIT: u32 = 360;

fn rt() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
}

/// Runs a source call again after a transient error (the network to the
/// hosted platforms drops a request now and then).
fn retry<T>(mut f: impl FnMut() -> Result<T, SourceError>) -> T {
    let mut attempt = 0;
    loop {
        attempt += 1;
        match f() {
            Ok(v) => return v,
            Err(SourceError::Transient(e)) if attempt < 5 => {
                eprintln!("retrying after a transient error: {e}");
                std::thread::sleep(Duration::from_secs(1));
            }
            Err(e) => panic!("source call failed: {e}"),
        }
    }
}

fn rows_of(name: &str, r: &Rows) -> Vec<Row> {
    let mut out: Vec<Row> = r
        .rows
        .iter()
        .map(|r| {
            let int = |v: &SqlValue| match v {
                SqlValue::Int(i) => Some(*i),
                SqlValue::Real(f) => Some(*f as i64),
                _ => None,
            };
            let text = |v: &SqlValue| match v {
                SqlValue::Text(t) => Some(t.clone()),
                _ => None,
            };
            (
                name.to_owned(),
                int(&r[0]).unwrap(),
                text(&r[1]),
                int(&r[2]),
            )
        })
        .collect();
    out.sort();
    out
}

/// The number after `api_calls=` in each line of `log` that has one.
fn api_calls(log: &str) -> u32 {
    log.lines()
        .filter_map(|l| {
            let at = l.find("api_calls=")? + "api_calls=".len();
            let digits: String = l[at..].chars().take_while(char::is_ascii_digit).collect();
            digits.parse::<u32>().ok()
        })
        .sum()
}

fn seed_sql(table: &str) -> Vec<String> {
    let mut stmts = vec![
        format!("DROP TABLE IF EXISTS {table}"),
        "DROP TABLE IF EXISTS _herdlake_changes".to_owned(),
        "DROP TABLE IF EXISTS _herdlake_meta".to_owned(),
        format!("CREATE TABLE {table} (id INTEGER PRIMARY KEY, v TEXT, n INTEGER)"),
    ];
    stmts.extend((1..=20).map(|i| format!("INSERT INTO {table} (v, n) VALUES ('seed', {i})")));
    stmts
}

#[test]
#[ignore]
fn serve_syncs_three_real_d1_databases() {
    let account = env_var("CLOUDFLARE_ACCOUNT_ID").expect("CLOUDFLARE_ACCOUNT_ID is not set");
    let token = env_var("CLOUDFLARE_API_TOKEN").expect("CLOUDFLARE_API_TOKEN is not set");
    let budget = Arc::new(ApiBudget::for_share(0.3));
    let d1 = D1Client::new(
        account.clone(),
        token.clone(),
        "herdlake-test-p2-*".to_owned(),
        budget.clone(),
    );
    let rt = rt();
    let listed = rt.block_on(d1.list("herdlake-test-p2-")).unwrap();
    let dbs: Vec<DbRef> = D1_DATABASES
        .iter()
        .map(|name| {
            listed
                .iter()
                .find(|d| d.name == *name)
                .unwrap_or_else(|| panic!("D1 database {name} does not exist"))
                .clone()
        })
        .collect();
    let client = Client::D1(d1);
    for db in &dbs {
        assert_test_name(&db.name);
        rt.block_on(async {
            let _ = herdlake_sources::uninstall(&client, db).await;
            client.batch(db, &seed_sql("items")).await.unwrap();
        });
    }

    let lake = Lake::new(
        "[ingest]\ncommit_interval_ms = 500\n\n\
         [[source]]\nname = \"cf\"\nkind = \"d1\"\n\
         account_id = \"${HERDLAKE_TEST_CF_ACCOUNT}\"\napi_token = \"${HERDLAKE_TEST_CF_TOKEN}\"\n\
         match = \"herdlake-test-p2-*\"\napi_share = 0.3\nmin_interval_ms = 3000\nmax_interval_s = 6\n\
         discover_interval_s = 300\n",
    );
    let env = [
        ("HERDLAKE_TEST_CF_ACCOUNT", account.as_str()),
        ("HERDLAKE_TEST_CF_TOKEN", token.as_str()),
    ];
    let started = Instant::now();
    let installed = lake.run_env(&["install"], &env);
    let install_log = String::from_utf8_lossy(&installed.stderr).into_owned();
    assert!(installed.status.success(), "install: {install_log}");
    assert!(!install_log.contains(&token), "install printed the token");

    let serve = lake.serve("serve.log", &env);
    serve.wait_ready(Duration::from_secs(60));
    // 200 writes per database, 20 per API call.
    let mut rng = Rng::new(42);
    let mut tick = 0;
    for _ in 0..10 {
        for db in &dbs {
            let stmts: Vec<String> = (0..20)
                .map(|_| {
                    tick += 1;
                    random_change(&mut rng, tick)
                })
                .collect();
            retry(|| rt.block_on(client.batch(db, &stmts)));
        }
        std::thread::sleep(Duration::from_millis(500));
    }
    let source = || {
        let mut all = Vec::new();
        for db in &dbs {
            let r =
                retry(|| rt.block_on(client.batch(db, &["SELECT id, v, n FROM items".to_owned()])));
            all.extend(rows_of(&db.name, &r[0]));
        }
        all.sort();
        all
    };
    let start = Instant::now();
    let expected = source();
    loop {
        let got = lake.lake_rows("cf");
        if got == expected {
            break;
        }
        assert!(
            start.elapsed() < Duration::from_secs(180),
            "the lake does not match D1: {} source rows, {} lake rows",
            expected.len(),
            got.len()
        );
        std::thread::sleep(Duration::from_secs(3));
    }
    // Read the source once more: nothing may have moved since.
    assert_eq!(lake.lake_rows("cf"), source());
    assert!(serve.stop().success());

    let serve_log = std::fs::read_to_string(lake.log("serve.log")).unwrap();
    assert!(!serve_log.contains(&token), "serve printed the token");
    let (by_test, by_install, by_serve) = (
        budget.used(),
        api_calls(&install_log),
        api_calls(&serve_log),
    );
    let total = by_test + by_install + by_serve;
    println!(
        "Cloudflare API calls: {total} in {:?} (test {by_test}, install {by_install}, serve {by_serve})",
        started.elapsed()
    );
    assert!(by_serve > 0, "serve did not report its API calls");
    assert!(total < CALL_LIMIT, "{total} API calls");
}

const TURSO_TABLE: &str = "herdlake_test_p2_serve";
const TEST_TABLES: &str = "herdlake_test_p2_";

fn turso() -> (Client, DbRef, String, String) {
    let url = env_var("TURSO_URL").expect("TURSO_URL is not set");
    let url = match url.strip_prefix("libsql://") {
        Some(rest) => format!("https://{rest}"),
        None => url,
    };
    let token = env_var("TURSO_KEY").expect("TURSO_KEY is not set");
    let database = LibsqlDatabase {
        name: "turso".to_owned(),
        url: url.clone(),
        token: Some(token.clone()),
    };
    let db = DbRef {
        name: database.name.clone(),
        locator: database.url.clone(),
    };
    (
        Client::Libsql(LibsqlClient::new(vec![database])),
        db,
        url,
        token,
    )
}

/// Refuses to run unless the database holds only `herdlake_test_p2_*`
/// tables and no Herdlake objects: install acts on the whole database.
fn preflight(client: &Client, db: &DbRef) {
    let r = rt()
        .block_on(client.batch(
            db,
            &["SELECT type AS kind, name AS name, tbl_name AS tbl FROM sqlite_schema".to_owned()],
        ))
        .unwrap();
    let objects = &r[0];
    let text = |i: usize, c: &str| match objects.get(i, c) {
        Some(SqlValue::Text(t)) => t.clone(),
        _ => String::new(),
    };
    let unexpected: Vec<String> = (0..objects.rows.len())
        .filter_map(|i| {
            let (kind, name, tbl) = (text(i, "kind"), text(i, "name"), text(i, "tbl"));
            let lower = name.to_ascii_lowercase();
            let internal =
                lower.starts_with("sqlite_") && tbl.to_ascii_lowercase().starts_with("sqlite_");
            let allowed =
                !lower.starts_with("_herdlake_") && (tbl.starts_with(TEST_TABLES) || internal);
            (!allowed).then(|| format!("{kind} {name}"))
        })
        .collect();
    assert!(
        unexpected.is_empty(),
        "refusing to run: the Turso test database must hold only {TEST_TABLES}* tables and no \
         Herdlake objects, but it has: {}",
        unexpected.join(", ")
    );
}

/// Drops the test table and the capture objects, also when the test fails.
struct TursoCleanup(Client, DbRef);

impl Drop for TursoCleanup {
    fn drop(&mut self) {
        let (client, db) = (self.0.clone(), self.1.clone());
        let _ = std::thread::spawn(move || {
            rt().block_on(async {
                let _ = herdlake_sources::uninstall(&client, &db).await;
                let _ = client
                    .batch(
                        &db,
                        &[
                            format!("DROP TABLE IF EXISTS {TURSO_TABLE}"),
                            "DROP TABLE IF EXISTS _herdlake_changes".to_owned(),
                            "DROP TABLE IF EXISTS _herdlake_meta".to_owned(),
                        ],
                    )
                    .await;
            })
        })
        .join();
    }
}

#[test]
#[ignore]
fn install_and_serve_against_turso() {
    let (client, db, url, token) = turso();
    preflight(&client, &db);
    let _cleanup = TursoCleanup(client.clone(), db.clone());
    let rt = rt();
    rt.block_on(client.batch(&db, &seed_sql(TURSO_TABLE)))
        .unwrap();

    let lake = Lake::new(&format!(
        "[ingest]\ncommit_interval_ms = 500\n\n\
         [[source]]\nname = \"turso\"\nkind = \"libsql\"\nmin_interval_ms = 500\nmax_interval_s = 2\n\
         databases = [{{ name = \"turso\", url = {url:?}, token = \"${{HERDLAKE_TEST_TURSO_KEY}}\" }}]\n"
    ));
    let env = [("HERDLAKE_TEST_TURSO_KEY", token.as_str())];
    let installed = lake.run_env(&["install"], &env);
    let install_log = String::from_utf8_lossy(&installed.stderr).into_owned();
    assert!(installed.status.success(), "install: {install_log}");

    let serve = lake.serve("serve.log", &env);
    serve.wait_ready(Duration::from_secs(60));
    let mut rng = Rng::new(9);
    for tick in 0..60 {
        let sql = random_change(&mut rng, tick).replace("items", TURSO_TABLE);
        retry(|| rt.block_on(client.batch(&db, std::slice::from_ref(&sql))));
    }
    let source = || {
        let r = retry(|| {
            rt.block_on(client.batch(&db, &[format!("SELECT id, v, n FROM {TURSO_TABLE}")]))
        });
        rows_of("turso", &r[0])
    };
    wait_match("turso", Duration::from_secs(120), source, || {
        lake_rows(&lake.config(), "turso", TURSO_TABLE)
    });
    assert!(serve.stop().success());
    let serve_log = std::fs::read_to_string(lake.log("serve.log")).unwrap();
    assert!(!serve_log.contains(&token) && !install_log.contains(&token));
}
