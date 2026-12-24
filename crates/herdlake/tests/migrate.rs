//! `herdlake migrate`: a schema migration run on the databases of a poll
//! source with capture taken off and put back around it, and a new
//! snapshot requested for every table.

mod common;

use std::path::{Path, PathBuf};
use std::process::Output;
use std::time::{Duration, Instant};

use common::*;
use herdlake_core::config::LibsqlDatabase;
use herdlake_ingest::current_sql;
use herdlake_lake::{Catalog, Role, open_lake};
use herdlake_sources::{Client, DbRef, LibsqlClient};
use herdlake_testkit::{libsql_available, libsql_lock, libsql_url, sqlite_dir};

const INGEST: &str = "[ingest]\ncommit_interval_ms = 200\nfold_interval_ms = 400\n\n";
const TIMEOUT: Duration = Duration::from_secs(90);

fn text(out: &Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    )
}

fn stdout(out: &Output) -> String {
    String::from_utf8_lossy(&out.stdout).into_owned()
}

fn open(dir: &Path, db: &str) -> rusqlite::Connection {
    let conn = rusqlite::Connection::open(dir.join(format!("{db}.db"))).unwrap();
    conn.busy_timeout(Duration::from_secs(30)).unwrap();
    conn
}

/// The SQL of the Herdlake capture triggers on `table` of `db`, by name
/// (`ad`, `ai`, `au`).
fn triggers(dir: &Path, db: &str, table: &str) -> Vec<String> {
    let conn = open(dir, db);
    let mut st = conn
        .prepare(
            "SELECT sql FROM sqlite_schema WHERE type = 'trigger' AND tbl_name = ? \
             AND name LIKE '\\_herdlake\\_%' ESCAPE '\\' ORDER BY name",
        )
        .unwrap();
    st.query_map([table], |r| r.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

fn columns(dir: &Path, db: &str, table: &str) -> Vec<String> {
    let conn = open(dir, db);
    let mut st = conn
        .prepare(&format!("SELECT name FROM pragma_table_info('{table}')"))
        .unwrap();
    st.query_map([], |r| r.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

fn migration(dir: &Path, sql: &str) -> PathBuf {
    let path = dir.join("migration.sql");
    std::fs::write(&path, sql).unwrap();
    path
}

fn snapshots(lake: &Lake, db: &str, status: &str) -> i64 {
    let conn = open_lake(&lake.config().lake, Role::Query).unwrap();
    conn.query_row(
        "SELECT count(*) FROM lake._herdlake.snapshots WHERE source = 'files' AND db = ? AND status = ?",
        duckdb::params![db, status],
        |r| r.get(0),
    )
    .unwrap_or(-1)
}

fn open_snapshots(lake: &Lake) -> i64 {
    let conn = open_lake(&lake.config().lake, Role::Query).unwrap();
    conn.query_row(
        "SELECT count(*) FROM lake._herdlake.snapshots WHERE status <> 'finished'",
        [],
        |r| r.get(0),
    )
    .unwrap_or(1)
}

fn lake_count(lake: &Lake, table: &str) -> i64 {
    let conn = open_lake(&lake.config().lake, Role::Query).unwrap();
    let Some(layout) = Catalog::new(&conn).layout("files", table).unwrap() else {
        return -1;
    };
    conn.query_row(
        &format!("SELECT count(*) FROM ({})", current_sql(&layout)),
        [],
        |r| r.get(0),
    )
    .unwrap()
}

fn wait_until(what: &str, mut done: impl FnMut() -> bool) {
    let start = Instant::now();
    while !done() {
        assert!(start.elapsed() < TIMEOUT, "{what} never happened");
        std::thread::sleep(Duration::from_millis(300));
    }
}

/// Installs the sources of `lake`, lets serve take the initial snapshots
/// until `table` has `rows` rows, then stops serve.
fn ingest_once(lake: &Lake, table: &str, rows: i64) {
    let out = lake.run(&["install", "--source", "files"]);
    assert!(out.status.success(), "{}", text(&out));
    let serve = lake.serve("serve.log", &[]);
    serve.wait_ready(TIMEOUT);
    wait_until("the initial snapshot", || {
        lake_count(lake, table) == rows && open_snapshots(lake) == 0
    });
    assert!(serve.stop().success());
    lake.wait_lock_free();
}

#[test]
fn dropping_a_referenced_column_works() {
    let dir = sqlite_dir();
    {
        let conn = open(dir.path(), "db00");
        conn.execute_batch(
            "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT, c TEXT);
             INSERT INTO t (v, c) VALUES ('a', 'old'), ('b', 'old'), ('c', 'old');",
        )
        .unwrap();
    }
    let lake = Lake::new(&format!(
        "{INGEST}{}",
        sqlite_source("files", dir.path(), "")
    ));
    ingest_once(&lake, "t", 3);

    // Run directly, the drop fails: the capture triggers use the column.
    let direct = open(dir.path(), "db00").execute_batch("ALTER TABLE t DROP COLUMN c");
    assert!(direct.is_err(), "dropping c directly should fail");

    let file = migration(dir.path(), "ALTER TABLE t DROP COLUMN c;\n");
    let out = lake.run(&[
        "migrate",
        "--source",
        "files",
        "--db",
        "db00",
        "--sql",
        file.to_str().unwrap(),
    ]);
    assert!(out.status.success(), "{}", text(&out));
    assert!(stdout(&out).contains("db00: ok"), "{}", text(&out));
    assert_eq!(columns(dir.path(), "db00", "t"), ["id", "v"]);
    assert_eq!(triggers(dir.path(), "db00", "t").len(), 3);
    assert_eq!(snapshots(&lake, "db00", "requested"), 1);

    open(dir.path(), "db00")
        .execute_batch("INSERT INTO t (v) VALUES ('d'), ('e'); UPDATE t SET v = 'a2' WHERE id = 1;")
        .unwrap();
    let serve = lake.serve("serve2.log", &[]);
    serve.wait_ready(TIMEOUT);
    wait_until("the snapshot after the migration", || {
        lake_count(&lake, "t") == 5 && open_snapshots(&lake) == 0
    });
    let conn = open_lake(&lake.config().lake, Role::Query).unwrap();
    let layout = Catalog::new(&conn).layout("files", "t").unwrap().unwrap();
    let has_c: bool = conn
        .query_row(
            &format!(
                "SELECT count(*) > 0 FROM (DESCRIBE SELECT * FROM ({})) WHERE column_name = 'c'",
                current_sql(&layout)
            ),
            [],
            |r| r.get(0),
        )
        .unwrap();
    // The lake keeps the dropped column (columns are only ever added);
    // the snapshot rewrote every row without a value for it.
    println!("lake keeps column c: {has_c}");
    if has_c {
        let with_c: i64 = conn
            .query_row(
                &format!(
                    "SELECT count(*) FROM ({}) WHERE c IS NOT NULL",
                    current_sql(&layout)
                ),
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(with_c, 0, "rows still have a value of the dropped column");
    }
    let verified = lake.run(&["verify", "--source", "files"]);
    assert!(verified.status.success(), "{}", text(&verified));
    drop(serve);
}

#[test]
fn all_dbs_and_concurrency() {
    let dir = sqlite_dir();
    let dbs = names("db", 5);
    sqlite_dbs(dir.path(), &dbs, 10);
    let lake = Lake::new(&format!(
        "{INGEST}{}",
        sqlite_source("files", dir.path(), "")
    ));
    let out = lake.run(&["install", "--source", "files"]);
    assert!(out.status.success(), "{}", text(&out));

    let file = migration(
        dir.path(),
        "-- adds a column; a ';' in a comment does not split\n\
         ALTER TABLE items ADD COLUMN extra TEXT DEFAULT 'x;y';\n\
         CREATE INDEX items_extra ON items (extra);\n",
    );
    let out = lake.run(&[
        "migrate",
        "--source",
        "files",
        "--all-dbs",
        "--sql",
        file.to_str().unwrap(),
    ]);
    assert!(out.status.success(), "{}", text(&out));
    let printed = stdout(&out);
    let lines: Vec<&str> = printed.lines().collect();
    assert_eq!(lines.len(), 5, "{printed}");
    for (db, line) in dbs.iter().zip(&lines) {
        assert_eq!(*line, format!("{db}: ok"));
        assert_eq!(columns(dir.path(), db, "items"), ["id", "v", "n", "extra"]);
        let t = triggers(dir.path(), db, "items");
        assert_eq!(t.len(), 3);
        // The insert trigger logs the new column.
        assert!(t[1].contains("\"extra\""), "{t:?}");
    }
}

#[test]
fn a_failing_migration_still_reinstalls_triggers() {
    let dir = sqlite_dir();
    let dbs = names("db", 2);
    sqlite_dbs(dir.path(), &dbs, 4);
    let lake = Lake::new(&format!(
        "{INGEST}{}",
        sqlite_source("files", dir.path(), "")
    ));
    ingest_once(&lake, "items", 8);

    let file = migration(dir.path(), "ALTER TABLE items ADD COLUMN;\n");
    let out = lake.run(&[
        "migrate",
        "--source",
        "files",
        "--all-dbs",
        "--sql",
        file.to_str().unwrap(),
    ]);
    assert_eq!(out.status.code(), Some(1), "{}", text(&out));
    for db in &dbs {
        assert!(
            stdout(&out).contains(&format!("{db}: failed")),
            "{}",
            text(&out)
        );
        assert_eq!(triggers(dir.path(), db, "items").len(), 3, "{db}");
        assert_eq!(columns(dir.path(), db, "items"), ["id", "v", "n"]);
        assert_eq!(snapshots(&lake, db, "requested"), 1, "{db}");
    }
}

#[test]
fn push_sources_are_refused_with_a_pointer_to_the_sdk() {
    let dir = sqlite_dir();
    let lake = Lake::new(&format!(
        "{}\n{}",
        server_section(0, "push-token-for-tests"),
        push_source("app", "")
    ));
    let file = migration(dir.path(), "ALTER TABLE items ADD COLUMN extra TEXT;\n");
    let out = lake.run(&[
        "migrate",
        "--source",
        "app",
        "--all-dbs",
        "--sql",
        file.to_str().unwrap(),
    ]);
    assert_eq!(out.status.code(), Some(2), "{}", text(&out));
    assert!(text(&out).contains("migrate()"), "{}", text(&out));
}

#[test]
fn serve_running_means_exit_3() {
    let dir = sqlite_dir();
    sqlite_dbs(dir.path(), &names("db", 1), 3);
    let lake = Lake::new(&sqlite_source("files", dir.path(), "auto_install = true"));
    let serve = lake.serve("serve.log", &[]);
    serve.wait_ready(TIMEOUT);
    let file = migration(dir.path(), "ALTER TABLE items ADD COLUMN extra TEXT;\n");
    let out = lake.run(&[
        "migrate",
        "--source",
        "files",
        "--all-dbs",
        "--sql",
        file.to_str().unwrap(),
    ]);
    assert_eq!(out.status.code(), Some(3), "{}", text(&out));
    assert_eq!(columns(dir.path(), "db00", "items"), ["id", "v", "n"]);
    drop(serve);
}

const LIBSQL_TABLE: &str = "herdlake_test_p5_migrate";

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

fn libsql_texts(client: &Client, db: &DbRef, sql: &str) -> Vec<String> {
    let rows = block_on(client.batch(db, &[sql.to_owned()])).unwrap();
    rows[0]
        .rows
        .iter()
        .map(|r| match &r[0] {
            herdlake_core::SqlValue::Text(t) => t.clone(),
            other => panic!("not text: {other:?}"),
        })
        .collect()
}

#[test]
fn libsql_migration() {
    if !libsql_available() {
        eprintln!("skipped: no libSQL server on {}", libsql_url());
        return;
    }
    let _libsql = libsql_lock();
    let database = LibsqlDatabase {
        name: "local".to_owned(),
        url: libsql_url().to_owned(),
        token: None,
    };
    let db = DbRef {
        name: database.name.clone(),
        locator: database.url.clone(),
    };
    let client = Client::Libsql(LibsqlClient::new(vec![database]));
    reset_libsql(&client, &db);
    block_on(client.batch(
        &db,
        &[
            format!("CREATE TABLE {LIBSQL_TABLE} (id INTEGER PRIMARY KEY, v TEXT)"),
            format!("INSERT INTO {LIBSQL_TABLE} (v) VALUES ('a'), ('b')"),
        ],
    ))
    .unwrap();
    let dir = sqlite_dir();
    let lake = Lake::new(&format!(
        "[[source]]\nname = \"files\"\nkind = \"libsql\"\ndatabases = [{{ name = \"local\", url = {:?} }}]\n",
        libsql_url()
    ));
    let out = lake.run(&["install", "--source", "files"]);
    assert!(out.status.success(), "{}", text(&out));

    let file = migration(
        dir.path(),
        &format!("ALTER TABLE {LIBSQL_TABLE} ADD COLUMN extra TEXT;"),
    );
    let out = lake.run(&[
        "migrate",
        "--source",
        "files",
        "--db",
        "local",
        "--sql",
        file.to_str().unwrap(),
    ]);
    let result = || {
        assert!(out.status.success(), "{}", text(&out));
        assert!(stdout(&out).contains("local: ok"), "{}", text(&out));
        let cols = libsql_texts(
            &client,
            &db,
            &format!("SELECT name FROM pragma_table_info('{LIBSQL_TABLE}')"),
        );
        assert_eq!(cols, ["id", "v", "extra"]);
        let trig = libsql_texts(
            &client,
            &db,
            &format!(
                "SELECT sql FROM sqlite_schema WHERE type = 'trigger' AND tbl_name = '{LIBSQL_TABLE}' ORDER BY name"
            ),
        );
        assert_eq!(trig.len(), 3, "{trig:?}");
        assert!(trig[1].contains("\"extra\""), "{trig:?}");
    };
    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(result));
    reset_libsql(&client, &db);
    if let Err(e) = outcome {
        std::panic::resume_unwind(e);
    }
}
