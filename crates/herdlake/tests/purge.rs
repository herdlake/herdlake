//! `herdlake purge`: a database or a tenant erased from the lake, its
//! storage, the catalog, the registry and the Iceberg tables, for good.
//! Every test writes a sentinel string no other test uses into the
//! business values it purges, and looks for it afterwards.

mod common;

use std::os::unix::process::ExitStatusExt;
use std::path::Path;
use std::process::Output;
use std::time::{Duration, Instant};

use common::iceberg::*;
use common::*;
use herdlake_lake::{Catalog, Registry, Role, Status, open_lake, rewrite_lock};
use herdlake_testkit::push::Agent;
use herdlake_testkit::sqlite_dir;

const INGEST: &str = "[ingest]\ncommit_interval_ms = 200\nfold_interval_ms = 400\n\n";
/// Inserts of more than 28 rows go to Parquet files, smaller ones stay
/// inlined until 14 rows are: the lake holds both.
const MAINTENANCE: &str = "[maintenance]\nflush_rows = 14\nmaintenance_interval_s = 1\n\n";
const TIMEOUT: Duration = Duration::from_secs(90);

fn text(out: &Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    )
}

fn sqlite(dir: &Path, db: &str, sql: &str) {
    let conn = rusqlite::Connection::open(dir.join(format!("{db}.db"))).unwrap();
    conn.busy_timeout(Duration::from_secs(30)).unwrap();
    conn.execute_batch(sql).unwrap();
}

/// `items` in `<db>.db` with `n` rows whose `v` starts with `tag`.
fn make_db(dir: &Path, db: &str, tag: &str, n: usize) {
    let conn = rusqlite::Connection::open(dir.join(format!("{db}.db"))).unwrap();
    conn.execute_batch(TABLE_SQL).unwrap();
    let tx = conn.unchecked_transaction().unwrap();
    for i in 0..n {
        tx.execute(
            "INSERT INTO items (v, n) VALUES (?, ?)",
            rusqlite::params![format!("{tag}-{i}"), i as i64],
        )
        .unwrap();
    }
    tx.commit().unwrap();
}

fn names_of(dbs: &[&str]) -> Vec<String> {
    dbs.iter().map(|s| (*s).to_owned()).collect()
}

fn wait_synced(lake: &Lake, dir: &Path, dbs: &[&str], what: &str) {
    let names = names_of(dbs);
    wait_match(
        what,
        TIMEOUT,
        || sqlite_rows(dir, &names),
        || lake.lake_rows("files"),
    );
}

fn files_under(dir: &Path, out: &mut Vec<std::path::PathBuf>) {
    for e in std::fs::read_dir(dir).unwrap() {
        let p = e.unwrap().path();
        if p.is_dir() {
            files_under(&p, out);
        } else {
            out.push(p);
        }
    }
}

fn contains(hay: &[u8], needle: &str) -> bool {
    hay.windows(needle.len()).any(|w| w == needle.as_bytes())
}

/// Parquet files (and their rows, read by DuckDB) and other files that
/// hold `needle`.
fn sentinel_in_parquet(files: &[(String, Vec<u8>)], needle: &str) -> Vec<String> {
    let conn = store_conn();
    let mut out = Vec::new();
    for (path, bytes) in files {
        let hit = if path.ends_with(".parquet") {
            let n: i64 = conn
                .query_row(
                    &format!(
                        "SELECT count(*) FROM read_parquet('{path}') AS t WHERE contains(t::VARCHAR, ?)"
                    ),
                    [needle],
                    |r| r.get(0),
                )
                .unwrap_or_else(|e| panic!("reading {path}: {e}"));
            n > 0 || contains(bytes, needle)
        } else {
            contains(bytes, needle)
        };
        if hit {
            out.push(path.clone());
        }
    }
    out
}

/// Files of the lake's data directory that hold `needle`.
fn sentinel_in_lake_files(lake: &Lake, needle: &str) -> Vec<String> {
    let mut paths = Vec::new();
    files_under(&lake.dir.path().join("data"), &mut paths);
    let files: Vec<(String, Vec<u8>)> = paths
        .into_iter()
        .map(|p| (p.display().to_string(), std::fs::read(&p).unwrap()))
        .collect();
    sentinel_in_parquet(&files, needle)
}

/// Tables of the catalog database (DuckLake's inlined data and every
/// other one) with a row that holds `needle`, with the count.
fn sentinel_in_pg(lake: &Lake, needle: &str) -> Vec<String> {
    let mut pg = postgres::Client::connect(&lake.db.url, postgres::NoTls).unwrap();
    let tables: Vec<(String, String)> = pg
        .query(
            "SELECT schemaname::text, tablename::text FROM pg_tables \
             WHERE schemaname NOT IN ('pg_catalog', 'information_schema')",
            &[],
        )
        .unwrap()
        .iter()
        .map(|r| (r.get(0), r.get(1)))
        .collect();
    let mut out = Vec::new();
    for (schema, table) in tables {
        // DuckLake keeps inlined text as bytea.
        let binary: Vec<String> = pg
            .query(
                "SELECT column_name::text FROM information_schema.columns \
                 WHERE table_schema = $1 AND table_name = $2 AND data_type = 'bytea'",
                &[&schema, &table],
            )
            .unwrap()
            .iter()
            .map(|r| r.get(0))
            .collect();
        let mut test = "strpos(x::text, $1) > 0".to_owned();
        for c in &binary {
            test += &format!(" OR position(convert_to($1, 'UTF8') IN x.\"{c}\") > 0");
        }
        let n: i64 = pg
            .query_one(
                &format!("SELECT count(*) FROM \"{schema}\".\"{table}\" AS x WHERE {test}"),
                &[&needle],
            )
            .unwrap()
            .get(0);
        if n > 0 {
            out.push(format!("{schema}.{table}: {n}"));
        }
    }
    out
}

/// Inlined data tables of the catalog with a row that holds `needle`.
fn sentinel_inlined(lake: &Lake, needle: &str) -> Vec<String> {
    sentinel_in_pg(lake, needle)
        .into_iter()
        .filter(|t| t.contains("ducklake_inlined"))
        .collect()
}

/// DuckLake's column statistics (minimum and maximum) of the `_herdlake`
/// tables that hold `needle`.
fn sentinel_in_internal_stats(lake: &Lake, needle: &str) -> Vec<String> {
    let mut pg = postgres::Client::connect(&lake.db.url, postgres::NoTls).unwrap();
    pg.query(
        "SELECT t.table_name::text || '.' || c.column_id::text \
         FROM ducklake_table_column_stats c \
         JOIN ducklake_table t ON t.table_id = c.table_id AND t.end_snapshot IS NULL \
         JOIN ducklake_schema s ON s.schema_id = t.schema_id AND s.end_snapshot IS NULL \
         WHERE s.schema_name = '_herdlake' \
           AND (strpos(coalesce(c.min_value, ''), $1) > 0 OR strpos(coalesce(c.max_value, ''), $1) > 0)",
        &[&needle],
    )
    .unwrap()
    .iter()
    .map(|r| r.get(0))
    .collect()
}

/// Columns whose PostgreSQL statistics (`pg_stats`: most common values,
/// histogram) hold `needle`, as text or as the hex of a bytea, except in
/// `except` (a table of the test's own, such as the tenant mapping).
fn sentinel_in_pg_stats(lake: &Lake, needle: &str, except: &str) -> Vec<String> {
    let mut pg = postgres::Client::connect(&lake.db.url, postgres::NoTls).unwrap();
    pg.query(
        "SELECT schemaname::text || '.' || tablename::text || '.' || attname::text FROM pg_stats \
         WHERE schemaname NOT IN ('pg_catalog', 'information_schema') \
           AND schemaname::text || '.' || tablename::text <> $2 \
           AND (strpos(coalesce(most_common_vals::text, '') || coalesce(histogram_bounds::text, ''), $1) > 0 \
             OR strpos(coalesce(most_common_vals::text, '') || coalesce(histogram_bounds::text, ''), \
                       encode(convert_to($1, 'UTF8'), 'hex')) > 0)",
        &[&needle, &except],
    )
    .unwrap()
    .iter()
    .map(|r| r.get(0))
    .collect()
}

fn registry_dbs(lake: &Lake, source: &str) -> Vec<String> {
    let mut r = Registry::connect(&lake.db.url, "default").unwrap();
    r.dbs(source).unwrap().into_iter().map(|d| d.db).collect()
}

/// Change log rows of `items` whose encoded row holds `needle`.
fn log_rows_with(lake: &Lake, source: &str, needle: &str) -> i64 {
    let cfg = lake.config();
    let conn = open_lake(&cfg.lake, Role::Commit).unwrap();
    let layout = Catalog::new(&conn)
        .layout(source, "items")
        .unwrap()
        .unwrap();
    conn.query_row(
        &format!(
            "SELECT count(*) FROM {} WHERE contains(coalesce(row, ''), ?)",
            layout.log
        ),
        [needle],
        |r| r.get(0),
    )
    .unwrap()
}

fn files_config(dir: &Path, extra: &str, tail: &str) -> String {
    format!(
        "{INGEST}{MAINTENANCE}{}\n{tail}",
        sqlite_source("files", dir, &format!("auto_install = true\n{extra}"))
    )
}

/// Syncs, changes db00 (updates, a delete, an insert) and syncs again,
/// then stops serve. `publish` runs after each sync when set.
fn sync_with_history(lake: &Lake, dir: &Path, dbs: &[&str], tag: &str, publish: bool) {
    let serve = lake.serve("serve.log", &[]);
    serve.wait_ready(Duration::from_secs(60));
    wait_synced(lake, dir, dbs, "first sync");
    if publish {
        let out = lake.run(&["publish"]);
        assert_eq!(out.status.code(), Some(0), "{}", text(&out));
    }
    sqlite(
        dir,
        "db00",
        &format!(
            "UPDATE items SET v = v || '-u' WHERE id <= 3; DELETE FROM items WHERE id = 4;
             INSERT INTO items (v, n) VALUES ('{tag}-new', 1000);"
        ),
    );
    wait_synced(lake, dir, dbs, "after the changes");
    if publish {
        let out = lake.run(&["publish"]);
        assert_eq!(out.status.code(), Some(0), "{}", text(&out));
    }
    assert!(serve.stop().success());
    lake.wait_lock_free();
}

fn uninstall(lake: &Lake, db: &str) {
    let out = lake.run(&["uninstall", "--source", "files", "--db", db]);
    assert_eq!(out.status.code(), Some(0), "{}", text(&out));
}

/// Nothing of `needle` in the lake's files and the catalog.
fn assert_gone(lake: &Lake, needle: &str) {
    assert_eq!(
        sentinel_in_lake_files(lake, needle),
        Vec::<String>::new(),
        "lake files"
    );
    assert_eq!(
        sentinel_in_pg(lake, needle),
        Vec::<String>::new(),
        "catalog"
    );
}

/// Besides `items`, a table `emails` whose text primary key holds the
/// sentinel, and the purged database belongs to a tenant whose name holds
/// it and sorts first: a snapshot's progress (in `_herdlake.snapshots`)
/// carries both, and the purged values would be the minimum of DuckLake's
/// column statistics (final review finding I2).
#[test]
fn purged_data_is_gone_everywhere() {
    const S: &str = "sentinel-gone-everywhere-5d2a";
    let dir = sqlite_dir();
    make_db(dir.path(), "db00", S, 30);
    make_db(dir.path(), "db01", "keep", 30);
    for (db, tag) in [("db00", format!("a-{S}")), ("db01", "keep".to_owned())] {
        let mut sql = "CREATE TABLE emails (email TEXT PRIMARY KEY, note TEXT);".to_owned();
        for i in 0..20 {
            sql += &format!("INSERT INTO emails VALUES ('{tag}-{i:02}@example.com', 'n{i}');");
        }
        sqlite(dir.path(), db, &sql);
    }
    let prefix = unique_prefix();
    let lake = Lake::new(&files_config(
        dir.path(),
        "tenant = { map = \"public.tenants\" }",
        &iceberg_section(ICEBERG_URI, &prefix),
    ));
    let mut pg = postgres::Client::connect(&lake.db.url, postgres::NoTls).unwrap();
    pg.batch_execute(&format!(
        "CREATE TABLE public.tenants (db TEXT, tenant TEXT);
         INSERT INTO public.tenants VALUES ('db00', 'a-tenant-{S}'), ('db01', 'keep-tenant');"
    ))
    .unwrap();
    let ice = Iceberg::new(&prefix, lake.dir.path());
    sync_with_history(&lake, dir.path(), &["db00", "db01"], S, true);
    // Publishing reads folded rows only: serve folded everything when it
    // stopped, so this one has the changes if the last one missed them.
    let out = lake.run(&["publish"]);
    assert_eq!(out.status.code(), Some(0), "{}", text(&out));

    // The sentinel is there to find: in Parquet files, inlined rows and
    // Iceberg files.
    assert!(!sentinel_in_lake_files(&lake, S).is_empty());
    assert!(!sentinel_inlined(&lake, S).is_empty());
    let (location, snapshots) = ice.location_and_snapshots("files", "items").unwrap();
    assert!(snapshots > 1, "{snapshots}");
    assert!(!sentinel_in_parquet(&stored_objects(&location), S).is_empty());
    // And in the statistics: DuckLake's of the snapshot progress, and
    // PostgreSQL's once the catalog is analyzed.
    assert!(!sentinel_in_internal_stats(&lake, S).is_empty());
    pg.batch_execute("ANALYZE").unwrap();
    assert!(!sentinel_in_pg_stats(&lake, S, "public.tenants").is_empty());

    uninstall(&lake, "db00");
    // The mapping table is the user's own.
    pg.batch_execute("DELETE FROM public.tenants WHERE db = 'db00'")
        .unwrap();
    let out = lake.run(&["purge", "--source", "files", "--db", "db00", "--yes"]);
    assert_eq!(out.status.code(), Some(0), "{}", text(&out));
    assert!(!text(&out).contains(S), "{}", text(&out));
    assert!(text(&out).contains("items: "), "{}", text(&out));
    assert!(text(&out).contains("emails: "), "{}", text(&out));

    let kept = sqlite_rows(dir.path(), &names_of(&["db01"]));
    assert_eq!(lake.lake_rows("files"), kept);
    assert_gone(&lake, S);
    assert_eq!(sentinel_in_internal_stats(&lake, S), Vec::<String>::new());
    assert_eq!(
        sentinel_in_pg_stats(&lake, S, "public.tenants"),
        Vec::<String>::new()
    );
    assert_eq!(registry_dbs(&lake, "files"), ["db01"]);
    let out = lake.run(&["verify", "--source", "files", "--db", "db01"]);
    assert_eq!(out.status.code(), Some(0), "{}", text(&out));

    for table in ["items", "items_changes"] {
        let (location, snapshots) = ice.location_and_snapshots("files", table).unwrap();
        assert_eq!(snapshots, 1, "{table}");
        assert_eq!(
            sentinel_in_parquet(&stored_objects(&location), S),
            Vec::<String>::new(),
            "{table}"
        );
    }
    let (published, deletes) = ice.state_rows("files").unwrap();
    assert_eq!(published, kept);
    assert_eq!(deletes, 0);
    // The next publish has nothing to add.
    let out = lake.run(&["publish"]);
    assert_eq!(out.status.code(), Some(0), "{}", text(&out));
    assert!(text(&out).contains("state skipped"), "{}", text(&out));
}

#[test]
fn purge_by_tenant_covers_all_its_dbs() {
    const S: &str = "sentinel-tenant-acme-90b4";
    let dir = sqlite_dir();
    make_db(dir.path(), "db00", S, 12);
    make_db(dir.path(), "db01", S, 12);
    make_db(dir.path(), "db02", "solo", 12);
    let lake = Lake::new(&files_config(
        dir.path(),
        "tenant = { map = \"public.tenants\" }",
        "",
    ));
    let mut pg = postgres::Client::connect(&lake.db.url, postgres::NoTls).unwrap();
    pg.batch_execute(
        "CREATE TABLE public.tenants (db TEXT, tenant TEXT);
         INSERT INTO public.tenants VALUES ('db00', 'acme'), ('db01', 'acme'), ('db02', 'solo');",
    )
    .unwrap();
    sync_with_history(&lake, dir.path(), &["db00", "db01", "db02"], S, false);

    // db01 has rows of acme but belongs to another tenant now.
    pg.batch_execute("UPDATE herdlake.dbs SET tenant = 'other' WHERE db = 'db01'")
        .unwrap();
    let moved = lake.run(&["purge", "--source", "files", "--tenant", "acme", "--yes"]);
    assert_eq!(moved.status.code(), Some(2), "{}", text(&moved));
    assert!(
        text(&moved).contains("now belong to another tenant: db01"),
        "{}",
        text(&moved)
    );
    pg.batch_execute("UPDATE herdlake.dbs SET tenant = 'acme' WHERE db = 'db01'")
        .unwrap();

    // db01 is still installed.
    uninstall(&lake, "db00");
    let args = ["purge", "--source", "files", "--tenant", "acme", "--yes"];
    let out = lake.run(&args);
    assert_eq!(out.status.code(), Some(2), "{}", text(&out));
    assert!(text(&out).contains("db01"), "{}", text(&out));
    assert!(text(&out).contains("uninstall"), "{}", text(&out));
    assert_eq!(
        lake.lake_rows("files"),
        sqlite_rows(dir.path(), &names_of(&["db00", "db01", "db02"]))
    );

    uninstall(&lake, "db01");
    let out = lake.run(&args);
    assert_eq!(out.status.code(), Some(0), "{}", text(&out));
    assert!(
        text(&out).contains("databases db00, db01"),
        "{}",
        text(&out)
    );
    assert!(!text(&out).contains(S), "{}", text(&out));
    assert_eq!(
        lake.lake_rows("files"),
        sqlite_rows(dir.path(), &names_of(&["db02"]))
    );
    assert_eq!(registry_dbs(&lake, "files"), ["db02"]);
    assert_gone(&lake, S);
}

#[test]
fn installed_dbs_are_refused() {
    const S: &str = "sentinel-installed-31c7";
    let dir = sqlite_dir();
    make_db(dir.path(), "db00", S, 5);
    let lake = Lake::new(&files_config(dir.path(), "", ""));
    let serve = lake.serve("serve.log", &[]);
    serve.wait_ready(Duration::from_secs(60));
    wait_synced(&lake, dir.path(), &["db00"], "sync");
    assert!(serve.stop().success());
    lake.wait_lock_free();

    let out = lake.run(&["purge", "--source", "files", "--db", "db00", "--yes"]);
    assert_eq!(out.status.code(), Some(2), "{}", text(&out));
    assert!(
        text(&out).contains("uninstall first (with herdlake uninstall --source files"),
        "{}",
        text(&out)
    );
    assert_eq!(
        lake.lake_rows("files"),
        sqlite_rows(dir.path(), &names_of(&["db00"]))
    );
    assert_eq!(registry_dbs(&lake, "files"), ["db00"]);
}

#[test]
fn confirmation_is_required() {
    const S: &str = "sentinel-confirm-e6f0";
    let dir = sqlite_dir();
    make_db(dir.path(), "db00", S, 5);
    let lake = Lake::new(&files_config(dir.path(), "", ""));
    let serve = lake.serve("serve.log", &[]);
    serve.wait_ready(Duration::from_secs(60));
    wait_synced(&lake, dir.path(), &["db00"], "sync");
    assert!(serve.stop().success());
    lake.wait_lock_free();
    uninstall(&lake, "db00");

    // stdin is not a terminal here.
    let out = lake.run(&["purge", "--source", "files", "--db", "db00"]);
    assert_eq!(out.status.code(), Some(2), "{}", text(&out));
    assert!(text(&out).contains("--yes"), "{}", text(&out));
    assert_eq!(lake.lake_rows("files").len(), 5);

    let out = lake.run(&["purge", "--source", "files", "--db", "db00", "--yes"]);
    assert_eq!(out.status.code(), Some(0), "{}", text(&out));
    assert!(lake.lake_rows("files").is_empty());
    assert!(registry_dbs(&lake, "files").is_empty());
    assert_gone(&lake, S);

    // A database the lake never had.
    let out = lake.run(&["purge", "--source", "files", "--db", "nosuch", "--yes"]);
    assert_eq!(out.status.code(), Some(0), "{}", text(&out));
    assert!(
        text(&out).contains("no rows of nosuch found; finishing cleanup only"),
        "{}",
        text(&out)
    );
}

const TOKEN: &str = "purge-push-test-token-0123456789";

/// Runs sessions until the lake holds the rows of the agent's file.
fn agent_sync(rt: &tokio::runtime::Runtime, lake: &Lake, a: &Agent, dir: &Path) {
    let names = [a.db.clone()];
    let start = Instant::now();
    loop {
        rt.block_on(a.sync(Duration::from_secs(10))).unwrap();
        let (s, l) = (sqlite_rows(dir, &names), lake.lake_rows("app"));
        if s == l {
            return;
        }
        assert!(
            start.elapsed() < TIMEOUT,
            "the lake does not match the file: {s:?} vs {l:?}"
        );
        std::thread::sleep(Duration::from_millis(200));
    }
}

#[test]
fn a_purged_push_db_comes_back_as_new() {
    const S: &str = "sentinel-push-back-4a8e";
    let dir = sqlite_dir();
    make_db(dir.path(), "a", S, 20);
    let lake = Lake::new(&format!(
        "{}{INGEST}{MAINTENANCE}{}",
        server_section(0, TOKEN),
        push_source("app", "")
    ));
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();

    let serve = lake.serve("serve.log", &[]);
    let url = format!("http://{}", serve.listen_addr(Duration::from_secs(60)));
    let a = Agent::new(&url, TOKEN, "app", "a", dir.path().join("a.db"));
    agent_sync(&rt, &lake, &a, dir.path());
    sqlite(
        dir.path(),
        "a",
        "UPDATE items SET v = v || '-u' WHERE id <= 3",
    );
    agent_sync(&rt, &lake, &a, dir.path());
    assert_eq!(rt.block_on(a.control("uninstall")).unwrap(), 200);
    assert!(serve.stop().success());
    lake.wait_lock_free();

    let out = lake.run(&["purge", "--source", "app", "--db", "a", "--yes"]);
    assert_eq!(out.status.code(), Some(0), "{}", text(&out));
    assert!(lake.lake_rows("app").is_empty());
    assert!(registry_dbs(&lake, "app").is_empty());
    assert_gone(&lake, S);

    // The application starts over in the same file, and the SDK connects
    // again.
    sqlite(
        dir.path(),
        "a",
        "DELETE FROM items; INSERT INTO items (v, n) VALUES ('fresh-1', 1), ('fresh-2', 2);",
    );
    let serve = lake.serve("serve2.log", &[]);
    let url = format!("http://{}", serve.listen_addr(Duration::from_secs(60)));
    let a = Agent::new(&url, TOKEN, "app", "a", dir.path().join("a.db"));
    agent_sync(&rt, &lake, &a, dir.path());
    sqlite(
        dir.path(),
        "a",
        "INSERT INTO items (v, n) VALUES ('fresh-3', 3)",
    );
    agent_sync(&rt, &lake, &a, dir.path());
    let rows = lake.lake_rows("app");
    assert_eq!(rows.len(), 3, "{rows:?}");
    assert!(
        rows.iter()
            .all(|r| !r.2.as_deref().unwrap_or("").contains(S))
    );
    assert_eq!(log_rows_with(&lake, "app", S), 0);
    assert_eq!(registry_dbs(&lake, "app"), ["a"]);
    assert!(serve.stop().success());
    lake.wait_lock_free();
    assert_gone(&lake, S);
}

#[test]
fn a_killed_purge_can_be_rerun() {
    const S: &str = "sentinel-killed-purge-c37d";
    let dir = sqlite_dir();
    make_db(dir.path(), "db00", S, 30);
    make_db(dir.path(), "db01", "keep", 30);
    let lake = Lake::new(&files_config(dir.path(), "", ""));
    sync_with_history(&lake, dir.path(), &["db00", "db01"], S, false);
    uninstall(&lake, "db00");

    let args = ["purge", "--source", "files", "--db", "db00", "--yes"];
    let out = lake.run_env(&args, &[("HERDLAKE_FAILPOINT", "mid_purge")]);
    assert_eq!(out.status.signal(), Some(6), "{}", text(&out));
    assert!(text(&out).contains("failpoint mid_purge"), "{}", text(&out));
    lake.wait_lock_free();
    // The rows are gone, the rest is not done yet.
    let kept = sqlite_rows(dir.path(), &names_of(&["db01"]));
    assert_eq!(lake.lake_rows("files"), kept);
    assert_eq!(registry_dbs(&lake, "files"), ["db00", "db01"]);
    assert!(!sentinel_in_lake_files(&lake, S).is_empty());

    // serve (with auto_install) leaves the half-purged database alone.
    let serve = lake.serve("between.log", &[]);
    serve.wait_ready(Duration::from_secs(60));
    sqlite(
        dir.path(),
        "db00",
        "INSERT INTO items (v, n) VALUES ('later', 1)",
    );
    // Several discovery rounds (every 2 s).
    std::thread::sleep(Duration::from_secs(6));
    assert!(serve.stop().success());
    lake.wait_lock_free();
    let mut registry = Registry::connect(&lake.db.url, "default").unwrap();
    let row = registry
        .dbs("files")
        .unwrap()
        .into_iter()
        .find(|r| r.db == "db00")
        .unwrap();
    assert_eq!(row.status, Status::Purging);
    assert!(!row.installed);
    assert_eq!(lake.lake_rows("files"), kept);
    // An uninstall keeps the status too.
    uninstall(&lake, "db00");
    let row = registry
        .dbs("files")
        .unwrap()
        .into_iter()
        .find(|r| r.db == "db00")
        .unwrap();
    assert_eq!(row.status, Status::Purging);
    assert!(!row.installed);

    let out = lake.run(&args);
    assert_eq!(out.status.code(), Some(0), "{}", text(&out));
    assert!(text(&out).contains("items: 0 rows"), "{}", text(&out));
    assert_eq!(lake.lake_rows("files"), kept);
    assert_eq!(registry_dbs(&lake, "files"), ["db01"]);
    assert_gone(&lake, S);
    let out = lake.run(&["verify", "--source", "files", "--db", "db01"]);
    assert_eq!(out.status.code(), Some(0), "{}", text(&out));
}

/// Final review finding I3: a purge that dies after the lake is cleaned,
/// before the Iceberg tables are replaced. The databases stay `purging`,
/// so `serve` (with `auto_install`) cannot bring the purged one back as a
/// new database, and running the purge again replaces the Iceberg tables.
#[test]
fn a_purge_stopped_before_the_iceberg_step_finishes_when_run_again() {
    const S: &str = "sentinel-iceberg-step-71fa";
    let dir = sqlite_dir();
    make_db(dir.path(), "db00", S, 30);
    make_db(dir.path(), "db01", "keep", 30);
    let prefix = unique_prefix();
    let lake = Lake::new(&files_config(
        dir.path(),
        "",
        &iceberg_section(ICEBERG_URI, &prefix),
    ));
    let ice = Iceberg::new(&prefix, lake.dir.path());
    sync_with_history(&lake, dir.path(), &["db00", "db01"], S, true);
    let out = lake.run(&["publish"]);
    assert_eq!(out.status.code(), Some(0), "{}", text(&out));
    uninstall(&lake, "db00");

    let args = ["purge", "--source", "files", "--db", "db00", "--yes"];
    let out = lake.run_env(&args, &[("HERDLAKE_FAILPOINT", "mid_purge_iceberg")]);
    assert_eq!(out.status.signal(), Some(6), "{}", text(&out));
    assert!(
        text(&out).contains("failpoint mid_purge_iceberg"),
        "{}",
        text(&out)
    );
    lake.wait_lock_free();
    // The lake is clean, the Iceberg change table is not.
    let kept = sqlite_rows(dir.path(), &names_of(&["db01"]));
    assert_eq!(lake.lake_rows("files"), kept);
    assert_gone(&lake, S);
    let (location, _) = ice
        .location_and_snapshots("files", "items_changes")
        .unwrap();
    assert!(!sentinel_in_parquet(&stored_objects(&location), S).is_empty());
    assert_eq!(registry_dbs(&lake, "files"), ["db00", "db01"]);

    // serve (with auto_install) does not install db00 again.
    let serve = lake.serve("between.log", &[]);
    serve.wait_ready(Duration::from_secs(60));
    sqlite(
        dir.path(),
        "db00",
        "INSERT INTO items (v, n) VALUES ('later', 1)",
    );
    // Several discovery rounds (every 2 s).
    std::thread::sleep(Duration::from_secs(6));
    assert!(serve.stop().success());
    lake.wait_lock_free();
    let mut registry = Registry::connect(&lake.db.url, "default").unwrap();
    let row = registry
        .dbs("files")
        .unwrap()
        .into_iter()
        .find(|r| r.db == "db00")
        .unwrap();
    assert_eq!(row.status, Status::Purging);
    assert!(!row.installed);
    assert_eq!(lake.lake_rows("files"), kept);

    let out = lake.run(&args);
    assert_eq!(out.status.code(), Some(0), "{}", text(&out));
    assert_eq!(registry_dbs(&lake, "files"), ["db01"]);
    assert_eq!(lake.lake_rows("files"), kept);
    assert_gone(&lake, S);
    for table in ["items", "items_changes"] {
        let (location, snapshots) = ice.location_and_snapshots("files", table).unwrap();
        assert_eq!(snapshots, 1, "{table}");
        assert_eq!(
            sentinel_in_parquet(&stored_objects(&location), S),
            Vec::<String>::new(),
            "{table}"
        );
    }
}

#[test]
fn serve_running_means_exit_3() {
    let dir = sqlite_dir();
    make_db(dir.path(), "db00", "sentinel-serve-running-77e2", 5);
    let lake = Lake::new(&files_config(dir.path(), "", ""));
    let serve = lake.serve("serve.log", &[]);
    serve.wait_ready(Duration::from_secs(60));
    wait_synced(&lake, dir.path(), &["db00"], "sync");
    let out = lake.run(&["purge", "--source", "files", "--db", "db00", "--yes"]);
    assert_eq!(out.status.code(), Some(3), "{}", text(&out));
    assert_eq!(lake.lake_rows("files").len(), 5);
    assert!(serve.stop().success());
}

/// Writes a small Parquet file at `path`.
fn parquet_at(path: &Path) {
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    let c = duckdb::Connection::open_in_memory().unwrap();
    c.execute_batch(&format!(
        "COPY (SELECT 'foreign' AS x) TO '{}' (FORMAT parquet)",
        path.display()
    ))
    .unwrap();
}

#[test]
fn only_the_purged_tables_lose_unknown_files() {
    const S: &str = "sentinel-orphans-0b9d";
    let dir = sqlite_dir();
    let other = sqlite_dir();
    make_db(dir.path(), "db00", S, 30);
    make_db(other.path(), "x00", "other", 30);
    let lake = Lake::new(&format!(
        "{}{}",
        files_config(dir.path(), "", ""),
        sqlite_source("other", other.path(), "auto_install = true\n")
    ));
    let serve = lake.serve("serve.log", &[]);
    serve.wait_ready(Duration::from_secs(60));
    wait_synced(&lake, dir.path(), &["db00"], "files");
    let names = names_of(&["x00"]);
    wait_match(
        "other",
        TIMEOUT,
        || sqlite_rows(other.path(), &names),
        || lake.lake_rows("other"),
    );
    assert!(serve.stop().success());
    lake.wait_lock_free();
    uninstall(&lake, "db00");

    let data = lake.dir.path().join("data");
    assert!(data.join("other/items").is_dir());
    let foreign = [
        data.join("iceberg/x/hl-1.parquet"),
        data.join("other/items/foreign.parquet"),
        data.join("files/items2/foreign.parquet"),
    ];
    let orphan = data.join("files/items/orphan.parquet");
    for p in foreign.iter().chain([&orphan]) {
        parquet_at(p);
    }

    let out = lake.run(&["purge", "--source", "files", "--db", "db00", "--yes"]);
    assert_eq!(out.status.code(), Some(0), "{}", text(&out));
    for p in &foreign {
        assert!(p.exists(), "{} was deleted", p.display());
    }
    assert!(!orphan.exists(), "the orphan in the purged table survived");
    assert_eq!(lake.lake_rows("other"), sqlite_rows(other.path(), &names));
    assert!(lake.lake_rows("files").is_empty());
    let out = lake.run(&["verify", "--source", "other"]);
    assert_eq!(out.status.code(), Some(0), "{}", text(&out));
}

#[test]
fn publish_waits_for_no_purge_or_retype() {
    let prefix = unique_prefix();
    let dir = sqlite_dir();
    let lake = Lake::new(&files_config(
        dir.path(),
        "",
        &iceberg_section(ICEBERG_URI, &prefix),
    ));
    let held = rewrite_lock(&lake.db.url, Duration::ZERO).unwrap();
    let out = lake.run(&["publish"]);
    assert_eq!(out.status.code(), Some(1), "{}", text(&out));
    assert!(
        text(&out).contains("publish skipped: purge or retype running"),
        "{}",
        text(&out)
    );
    drop(held);
    // Not refused any more (this lake has no catalog yet, so it fails
    // further on).
    let out = lake.run(&["publish"]);
    assert!(!text(&out).contains("publish skipped"), "{}", text(&out));
}
