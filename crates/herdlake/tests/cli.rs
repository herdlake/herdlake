//! The `herdlake` binary end to end: install, serve, sync, the lock and
//! configuration errors. Runs the built binary.

mod common;

use std::time::{Duration, Instant};

use common::*;
use herdlake_core::config::LibsqlDatabase;
use herdlake_sources::{Client, DbRef, LibsqlClient};
use herdlake_testkit::{libsql_available, libsql_lock, libsql_url, sqlite_dir};

const LIBSQL_TABLE: &str = "herdlake_test_p2_cli";

fn libsql() -> (Client, DbRef) {
    let database = LibsqlDatabase {
        name: "local".to_owned(),
        url: libsql_url().to_owned(),
        token: None,
    };
    let db = DbRef {
        name: database.name.clone(),
        locator: database.url.clone(),
    };
    (Client::Libsql(LibsqlClient::new(vec![database])), db)
}

fn block_on<T>(f: impl std::future::Future<Output = T>) -> T {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(f)
}

/// Removes the test table and every Herdlake object from the shared
/// local libSQL database.
fn reset_libsql(client: &Client, db: &DbRef) {
    block_on(async {
        let _ = herdlake_sources::uninstall(client, db).await;
        client
            .batch(
                db,
                &[
                    format!("DROP TABLE IF EXISTS {LIBSQL_TABLE}"),
                    "DROP TABLE IF EXISTS _herdlake_changes".to_owned(),
                    "DROP TABLE IF EXISTS _herdlake_meta".to_owned(),
                ],
            )
            .await
            .unwrap();
    });
}

fn libsql_rows(client: &Client, db: &DbRef) -> Vec<Row> {
    let rows = block_on(client.batch(
        db,
        &[format!("SELECT id, v, n FROM {LIBSQL_TABLE} ORDER BY id")],
    ))
    .unwrap();
    let mut out: Vec<Row> = rows[0]
        .rows
        .iter()
        .map(|r| {
            let int = |v: &herdlake_core::SqlValue| match v {
                herdlake_core::SqlValue::Int(i) => Some(*i),
                _ => None,
            };
            let text = |v: &herdlake_core::SqlValue| match v {
                herdlake_core::SqlValue::Text(t) => Some(t.clone()),
                _ => None,
            };
            (
                "local".to_owned(),
                int(&r[0]).unwrap(),
                text(&r[1]),
                int(&r[2]),
            )
        })
        .collect();
    out.sort();
    out
}

fn stderr(o: &std::process::Output) -> String {
    String::from_utf8_lossy(&o.stderr).into_owned()
}

#[test]
fn serve_syncs_sqlite_and_libsql_sources_until_they_match() {
    let dir = sqlite_dir();
    let dbs = names("db", 50);
    sqlite_dbs(dir.path(), &dbs, 20);
    let with_libsql = libsql_available();
    let _libsql = with_libsql.then(libsql_lock);
    let (client, ldb) = libsql();
    let mut body = format!(
        "[ingest]\ncommit_interval_ms = 300\n\n[maintenance]\nmaintenance_interval_s = 2\n\n{}",
        sqlite_source("files", dir.path(), "")
    );
    if with_libsql {
        reset_libsql(&client, &ldb);
        block_on(client.batch(
            &ldb,
            &[
                format!("CREATE TABLE {LIBSQL_TABLE} (id INTEGER PRIMARY KEY, v TEXT, n INTEGER)"),
                format!("INSERT INTO {LIBSQL_TABLE} (v, n) SELECT 'seed', value FROM generate_series(1, 30)"),
            ],
        ))
        .or_else(|_| {
            // Older servers lack generate_series.
            let mut stmts = vec![format!(
                "CREATE TABLE IF NOT EXISTS {LIBSQL_TABLE} (id INTEGER PRIMARY KEY, v TEXT, n INTEGER)"
            )];
            stmts.extend((1..=30).map(|i| format!("INSERT INTO {LIBSQL_TABLE} (v, n) VALUES ('seed', {i})")));
            block_on(client.batch(&ldb, &stmts))
        })
        .unwrap();
        body += &format!(
            "[[source]]\nname = \"remote\"\nkind = \"libsql\"\nmin_interval_ms = 200\nmax_interval_s = 1\n\
             databases = [{{ name = \"local\", url = {:?} }}]\n",
            libsql_url()
        );
    } else {
        eprintln!("libSQL part skipped: no libSQL server on {}", libsql_url());
    }
    let lake = Lake::new(&body);

    let installed = lake.run(&["install"]);
    assert!(
        installed.status.success(),
        "install: {}",
        stderr(&installed)
    );

    let serve = lake.serve("serve.log", &[]);
    serve.wait_ready(Duration::from_secs(60));
    let writer = Writer::sqlite(dir.path(), &dbs, 7, Duration::from_millis(5));
    let libsql_writer = with_libsql.then(|| {
        let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let s = stop.clone();
        let (client, ldb) = (client.clone(), ldb.clone());
        let t = std::thread::spawn(move || {
            let mut rng = Rng::new(11);
            let mut tick = 0u64;
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            while !s.load(std::sync::atomic::Ordering::SeqCst) {
                tick += 1;
                let sql = random_change(&mut rng, tick).replace("items", LIBSQL_TABLE);
                let _ = rt.block_on(client.batch(&ldb, &[sql]));
                std::thread::sleep(Duration::from_millis(20));
            }
            tick
        });
        (stop, t)
    });
    std::thread::sleep(Duration::from_secs(20));
    let changes = writer.stop();
    let libsql_changes = libsql_writer.map(|(stop, t)| {
        stop.store(true, std::sync::atomic::Ordering::SeqCst);
        t.join().unwrap()
    });
    println!("sqlite changes: {changes}, libsql changes: {libsql_changes:?}");
    assert!(changes > 500, "the writer made only {changes} changes");

    wait_match(
        "sqlite",
        Duration::from_secs(120),
        || sqlite_rows(dir.path(), &dbs),
        || lake.lake_rows("files"),
    );
    if with_libsql {
        wait_match(
            "libsql",
            Duration::from_secs(60),
            || libsql_rows(&client, &ldb),
            || lake_rows(&lake.config(), "remote", LIBSQL_TABLE),
        );
    }
    let status = serve.stop();
    assert!(status.success(), "serve exited with {status:?}");
    if with_libsql {
        reset_libsql(&client, &ldb);
    }
}

#[test]
fn a_second_serve_on_the_same_lake_exits_with_code_3() {
    let dir = sqlite_dir();
    sqlite_dbs(dir.path(), &names("db", 1), 3);
    let lake = Lake::new(&sqlite_source("files", dir.path(), "auto_install = true"));
    let first = lake.serve("first.log", &[]);
    first.wait_ready(Duration::from_secs(60));

    let second = lake.run(&["serve"]);
    assert_eq!(second.status.code(), Some(3), "{}", stderr(&second));
    assert!(
        stderr(&second).contains("another herdlake process"),
        "{}",
        stderr(&second)
    );
    // So does uninstall, which must not race a running serve.
    let uninstall = lake.run(&["uninstall"]);
    assert_eq!(uninstall.status.code(), Some(3), "{}", stderr(&uninstall));

    assert!(first.stop().success());
}

#[test]
fn a_missing_env_variable_exits_with_code_2_without_printing_values() {
    let secret = "s3cr3t-Value-4711";
    let lake = Lake::new("");
    let config = "[lake]\ncatalog = \"${HERDLAKE_TEST_CLI_UNSET}\"\ndata_path = \"/tmp/x\"\n\n\
         [[source]]\nname = \"cf\"\nkind = \"d1\"\naccount_id = \"acc\"\napi_token = \"${HERDLAKE_TEST_CLI_SECRET}\"\n\
         match = \"herdlake-test-*\"\n";
    std::fs::write(&lake.config, config).unwrap();
    for cmd in [
        &["serve"][..],
        &["install"],
        &["uninstall"],
        &["sync", "--source", "cf", "--db", "x"],
    ] {
        let out = lake.run_env(cmd, &[("HERDLAKE_TEST_CLI_SECRET", secret)]);
        let text = format!("{}{}", stderr(&out), String::from_utf8_lossy(&out.stdout));
        assert_eq!(out.status.code(), Some(2), "{cmd:?}: {text}");
        assert!(text.contains("HERDLAKE_TEST_CLI_UNSET"), "{cmd:?}: {text}");
        assert!(!text.contains(secret), "{cmd:?} printed the secret: {text}");
    }

    // A substituted value of the wrong type: still no value in the output.
    let config = "[lake]\ncatalog = \"x\"\ndata_path = \"/tmp/x\"\n\n\
         [[source]]\nname = \"cf\"\nkind = \"d1\"\naccount_id = \"acc\"\napi_token = \"t\"\n\
         match = \"herdlake-test-*\"\nmode = \"${HERDLAKE_TEST_CLI_SECRET}\"\n";
    std::fs::write(&lake.config, config).unwrap();
    let out = lake.run_env(&["serve"], &[("HERDLAKE_TEST_CLI_SECRET", secret)]);
    assert_eq!(out.status.code(), Some(2), "{}", stderr(&out));
    assert!(!stderr(&out).contains(secret), "{}", stderr(&out));

    // An unknown source on the command line is a usage error too.
    let lake = Lake::new(&sqlite_source("files", sqlite_dir().path(), ""));
    let out = lake.run(&["sync", "--source", "nope", "--db", "x"]);
    assert_eq!(out.status.code(), Some(2), "{}", stderr(&out));
}

#[test]
fn sync_resnapshots_a_running_server() {
    let dir = sqlite_dir();
    let dbs = names("db", 2);
    sqlite_dbs(dir.path(), &dbs, 40);
    let lake = Lake::new(&format!(
        "[ingest]\ncommit_interval_ms = 300\n\n{}",
        sqlite_source("files", dir.path(), "")
    ));
    assert!(lake.run(&["install"]).status.success());

    // Without a running serve, sync refuses.
    let out = lake.run(&["sync", "--source", "files", "--db", "db00"]);
    assert_eq!(out.status.code(), Some(1), "{}", stderr(&out));
    assert!(stderr(&out).contains("not running"), "{}", stderr(&out));

    let serve = lake.serve("serve.log", &[]);
    serve.wait_ready(Duration::from_secs(60));
    wait_match(
        "initial",
        Duration::from_secs(60),
        || sqlite_rows(dir.path(), &dbs),
        || lake.lake_rows("files"),
    );

    // Drift: db00's rows disappear from the lake behind serve's back.
    let cfg = lake.config();
    let start = Instant::now();
    loop {
        let conn = herdlake_lake::open_lake(&cfg.lake, herdlake_lake::Role::Commit).unwrap();
        if conn
            .execute(
                "DELETE FROM lake.\"files\".\"items\" WHERE _hl_db = 'db00'",
                [],
            )
            .is_ok()
        {
            break;
        }
        assert!(
            start.elapsed() < Duration::from_secs(30),
            "could not drift the lake"
        );
    }
    std::thread::sleep(Duration::from_secs(2));
    assert!(
        lake.lake_rows("files").iter().all(|r| r.0 != "db00"),
        "the lake healed without sync"
    );

    let out = lake.run(&["sync", "--source", "files", "--db", "db00"]);
    assert!(out.status.success(), "sync: {}", stderr(&out));
    wait_match(
        "after sync",
        Duration::from_secs(60),
        || sqlite_rows(dir.path(), &dbs),
        || lake.lake_rows("files"),
    );
    // A table the database does not have is refused.
    let out = lake.run(&[
        "sync", "--source", "files", "--db", "db01", "--table", "nope",
    ]);
    assert_eq!(out.status.code(), Some(1), "{}", stderr(&out));
    assert!(
        stderr(&out).contains("has no table \"nope\""),
        "{}",
        stderr(&out)
    );
    // A table subset works as well.
    let out = lake.run(&[
        "sync", "--source", "files", "--db", "db01", "--table", "items",
    ]);
    assert!(out.status.success(), "sync --table: {}", stderr(&out));
    let start = Instant::now();
    loop {
        let conn = herdlake_lake::open_lake(&cfg.lake, herdlake_lake::Role::Commit).unwrap();
        let open: i64 = conn
            .query_row(
                "SELECT count(*) FROM lake._herdlake.snapshots WHERE status <> 'finished'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        let db01: i64 = conn
            .query_row(
                "SELECT count(*) FROM lake._herdlake.snapshots WHERE db = 'db01' AND status = 'finished'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        if open == 0 && db01 == 2 {
            break;
        }
        assert!(
            start.elapsed() < Duration::from_secs(60),
            "sync of db01 never finished"
        );
        std::thread::sleep(Duration::from_millis(300));
    }
    assert!(serve.stop().success());
}

#[test]
fn serve_stops_writing_and_exits_when_its_lock_is_lost() {
    let dir = sqlite_dir();
    sqlite_dbs(dir.path(), &names("db", 2), 3);
    let lake = Lake::new(&sqlite_source("files", dir.path(), "auto_install = true"));
    let mut serve = lake.serve("serve.log", &[]);
    serve.wait_ready(Duration::from_secs(60));
    let writer = Writer::sqlite(dir.path(), &names("db", 2), 13, Duration::from_millis(5));
    std::thread::sleep(Duration::from_secs(2));

    // End the session that holds the writer lock, as a PostgreSQL restart
    // or a network failure would.
    let mut admin = postgres::Client::connect(&lake.db.url, postgres::NoTls).unwrap();
    let ended: i64 = admin
        .query_one(
            "SELECT count(pg_terminate_backend(pid)) FROM pg_locks \
             WHERE locktype = 'advisory' AND pid <> pg_backend_pid() \
             AND database = (SELECT oid FROM pg_database WHERE datname = current_database())",
            &[],
        )
        .unwrap()
        .get(0);
    assert_eq!(ended, 1);
    // A commit that was in flight when the session ended may still land;
    // anything later must not.
    std::thread::sleep(Duration::from_millis(300));
    let next_batch = || -> i64 {
        let conn =
            herdlake_lake::open_lake(&lake.config().lake, herdlake_lake::Role::Commit).unwrap();
        conn.query_row(
            "SELECT v FROM lake._herdlake.state WHERE k = 'next_batch'",
            [],
            |r| r.get(0),
        )
        .unwrap()
    };
    let at_loss = next_batch();
    let status = serve
        .wait_exit(Duration::from_secs(30))
        .unwrap_or_else(|| panic!("serve kept running without its lock:\n{}", serve.log_text()));
    assert_eq!(status.code(), Some(1), "{}", serve.log_text());
    assert!(
        serve.log_text().contains("lost the writer lock"),
        "{}",
        serve.log_text()
    );
    assert_eq!(
        next_batch(),
        at_loss,
        "serve committed after losing its lock"
    );
    drop(writer);
}

#[test]
fn new_commands_parse() {
    for cmd in ["status", "verify", "retype", "purge", "migrate", "publish"] {
        let out = std::process::Command::new(bin())
            .args([cmd, "--help"])
            .output()
            .unwrap();
        assert_eq!(out.status.code(), Some(0), "{cmd}: {}", stderr(&out));
    }
    let out = std::process::Command::new(bin())
        .args(["purge", "-c", "x", "--source", "s"])
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(2), "{}", stderr(&out));
}

#[test]
fn extensions_install_fills_the_extension_directory_and_stays_hidden() {
    let dir = tempfile::Builder::new()
        .prefix("herdlake-test-ext-")
        .tempdir()
        .unwrap();
    let out = std::process::Command::new(bin())
        .args(["extensions", "install"])
        .env("HERDLAKE_EXTENSION_DIR", dir.path())
        .output()
        .unwrap();
    assert!(out.status.success(), "{}", stderr(&out));
    // <dir>/<duckdb version>/<platform>/<name>.duckdb_extension
    let mut found = Vec::new();
    for version in std::fs::read_dir(dir.path()).unwrap() {
        for platform in std::fs::read_dir(version.unwrap().path()).unwrap() {
            for file in std::fs::read_dir(platform.unwrap().path()).unwrap() {
                let name = file.unwrap().file_name().to_string_lossy().into_owned();
                if let Some(ext) = name.strip_suffix(".duckdb_extension") {
                    found.push(ext.to_owned());
                }
            }
        }
    }
    for ext in ["ducklake", "postgres_scanner", "httpfs", "parquet"] {
        assert!(found.iter().any(|f| f == ext), "{ext} missing in {found:?}");
    }
    let help = std::process::Command::new(bin())
        .arg("--help")
        .output()
        .unwrap();
    assert!(!String::from_utf8_lossy(&help.stdout).contains("extensions"));
}

#[test]
fn serve_reads_its_config_from_the_environment() {
    let dir = sqlite_dir();
    let dbs = names("db", 1);
    sqlite_dbs(dir.path(), &dbs, 50);
    let lake = Lake::new(&sqlite_source("files", dir.path(), "auto_install = true"));
    let catalog = lake.db.url.clone();
    let text = std::fs::read_to_string(&lake.config)
        .unwrap()
        .replace(&format!("{catalog:?}"), "\"${HERDLAKE_TEST_CATALOG}\"");
    assert!(text.contains("${HERDLAKE_TEST_CATALOG}"), "{text}");
    // No file holds the configuration.
    std::fs::remove_file(&lake.config).unwrap();
    let serve = Serve::start(
        std::path::Path::new("env:HERDLAKE_TEST_CONFIG"),
        &lake.log("serve.log"),
        &[
            ("HERDLAKE_TEST_CONFIG", &text),
            ("HERDLAKE_TEST_CATALOG", &catalog),
        ],
    );
    serve.wait_ready(Duration::from_secs(120));
    let cfg = lake.config();
    wait_match(
        "config from the environment",
        Duration::from_secs(120),
        || sqlite_rows(dir.path(), &dbs),
        || lake_rows(&cfg, "files", "items"),
    );
    assert!(serve.stop().success());
}

#[test]
fn a_missing_config_variable_exits_2() {
    let out = std::process::Command::new(bin())
        .args(["serve", "-c", "env:HERDLAKE_NOPE_CONFIG"])
        .env("HERDLAKE_SOME_SECRET", "do-not-print-this-value")
        .env_remove("HERDLAKE_NOPE_CONFIG")
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(2), "{}", stderr(&out));
    let err = stderr(&out);
    assert!(
        err.contains("environment variable HERDLAKE_NOPE_CONFIG is not set"),
        "{err}"
    );
    assert!(!err.contains("do-not-print-this-value"), "{err}");
}
