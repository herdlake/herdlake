//! `herdlake verify [--repair]`: a row-by-row comparison of the source
//! databases with the lake that reports keys, never values.

mod common;

use std::collections::BTreeMap;
use std::path::Path;
use std::process::Output;
use std::time::{Duration, Instant};

use common::*;
use herdlake_core::config::Config;
use herdlake_ingest::current_sql;
use herdlake_lake::{Catalog, Role, open_lake};
use herdlake_testkit::sqlite_dir;

/// Quick commits and folds: the recheck waits 3 * 200 + 400 ms.
const INGEST: &str = "[ingest]\ncommit_interval_ms = 200\nfold_interval_ms = 400\n\n";

/// Every business value of these tests contains it; no output may.
const SENTINEL: &str = "zq7sentinel";

fn text(out: &Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    )
}

fn assert_no_values(out: &Output) {
    let all = text(out);
    assert!(
        !all.contains(SENTINEL),
        "verify printed a business value:\n{all}"
    );
}

/// SQLite files with `items` and `notes`, `rows` rows each, every text
/// value unique and holding [`SENTINEL`].
fn make_dbs(dir: &Path, names: &[String], rows: usize) {
    for name in names {
        let conn = rusqlite::Connection::open(dir.join(format!("{name}.db"))).unwrap();
        conn.execute_batch(&format!(
            "{TABLE_SQL}; CREATE TABLE notes (k TEXT PRIMARY KEY, body TEXT) WITHOUT ROWID;"
        ))
        .unwrap();
        let tx = conn.unchecked_transaction().unwrap();
        for i in 0..rows {
            tx.execute(
                "INSERT INTO items (v, n) VALUES (?, ?)",
                rusqlite::params![format!("{SENTINEL}-{name}-item-{i}"), i as i64],
            )
            .unwrap();
            tx.execute(
                "INSERT INTO notes (k, body) VALUES (?, ?)",
                rusqlite::params![format!("k{i}"), format!("{SENTINEL}-{name}-note-{i}")],
            )
            .unwrap();
        }
        tx.commit().unwrap();
    }
}

fn source_count(dir: &Path, names: &[String], table: &str) -> i64 {
    names
        .iter()
        .map(|n| {
            let conn = rusqlite::Connection::open(dir.join(format!("{n}.db"))).unwrap();
            conn.busy_timeout(Duration::from_secs(30)).unwrap();
            conn.query_row(&format!("SELECT count(*) FROM {table}"), [], |r| {
                r.get::<_, i64>(0)
            })
            .unwrap()
        })
        .sum()
}

fn lake_count(cfg: &Config, table: &str) -> i64 {
    let conn = open_lake(&cfg.lake, Role::Query).unwrap();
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

/// Snapshot rows that are not finished yet.
fn open_snapshots(cfg: &Config) -> i64 {
    let conn = open_lake(&cfg.lake, Role::Query).unwrap();
    conn.query_row(
        "SELECT count(*) FROM lake._herdlake.snapshots WHERE status <> 'finished'",
        [],
        |r| r.get(0),
    )
    .unwrap_or(1)
}

/// Waits until both tables hold as many rows as the sources and no
/// snapshot is open.
fn wait_synced(lake: &Lake, dir: &Path, names: &[String]) {
    let cfg = lake.config();
    let start = Instant::now();
    loop {
        let done = ["items", "notes"]
            .iter()
            .all(|t| lake_count(&cfg, t) == source_count(dir, names, t))
            && open_snapshots(&cfg) == 0;
        if done {
            return;
        }
        assert!(
            start.elapsed() < Duration::from_secs(90),
            "the lake never caught up"
        );
        std::thread::sleep(Duration::from_millis(300));
    }
}

/// A lake over the files in `dir`, installed, with serve running and the
/// initial snapshots taken.
fn synced(dir: &Path, names: &[String]) -> (Lake, Serve) {
    let lake = Lake::new(&format!("{INGEST}{}", sqlite_source("files", dir, "")));
    let out = lake.run(&["install", "--source", "files"]);
    assert!(out.status.success(), "{}", text(&out));
    let serve = lake.serve("serve.log", &[]);
    serve.wait_ready(Duration::from_secs(60));
    wait_synced(&lake, dir, names);
    (lake, serve)
}

/// The `_hl_pk` of row `id` of `items` in `db`.
fn lake_pk(conn: &duckdb::Connection, db: &str, id: i64) -> String {
    let layout = Catalog::new(conn)
        .layout("files", "items")
        .unwrap()
        .unwrap();
    conn.query_row(
        &format!(
            "SELECT _hl_pk FROM ({}) WHERE _hl_db = ? AND id = ?",
            current_sql(&layout)
        ),
        duckdb::params![db, id],
        |r| r.get(0),
    )
    .unwrap()
}

/// With serve stopped: sets `v` of row `change` and removes row `delete`
/// of `items` in `db`, in the state table and in both segments.
fn tamper_lake(cfg: &Config, db: &str, change: Option<i64>, delete: Option<i64>) -> Vec<String> {
    let conn = open_lake(&cfg.lake, Role::Commit).unwrap();
    let layout = Catalog::new(&conn)
        .layout("files", "items")
        .unwrap()
        .unwrap();
    let mut keys = Vec::new();
    let tables = [&layout.lake, &layout.segments[0], &layout.segments[1]];
    if let Some(id) = change {
        let pk = lake_pk(&conn, db, id);
        for t in tables {
            conn.execute(
                &format!("UPDATE {t} SET v = ? WHERE _hl_db = ? AND _hl_pk = ?"),
                duckdb::params![format!("{SENTINEL}-tampered"), db, pk],
            )
            .unwrap();
        }
        keys.push(pk);
    }
    if let Some(id) = delete {
        let pk = lake_pk(&conn, db, id);
        for t in tables {
            conn.execute(
                &format!("DELETE FROM {t} WHERE _hl_db = ? AND _hl_pk = ?"),
                duckdb::params![db, pk],
            )
            .unwrap();
        }
        keys.push(pk);
    }
    keys
}

/// Runs `sql` on the source file and then removes the change it logged,
/// as if the change had been lost.
fn lost_change(dir: &Path, db: &str, sql: &str) {
    let conn = rusqlite::Connection::open(dir.join(format!("{db}.db"))).unwrap();
    conn.execute_batch(&format!(
        "BEGIN; {sql}; DELETE FROM _herdlake_changes WHERE seq = (SELECT max(seq) FROM _herdlake_changes); COMMIT;"
    ))
    .unwrap();
}

/// The newest snapshot gen of each database.
fn snapshot_gens(cfg: &Config) -> BTreeMap<String, i64> {
    let conn = open_lake(&cfg.lake, Role::Query).unwrap();
    let mut st = conn
        .prepare(
            "SELECT db, max(gen) FROM lake._herdlake.snapshots WHERE source = 'files' GROUP BY db",
        )
        .unwrap();
    st.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

/// (db, tables, status) of snapshot rows newer than `before`.
fn new_snapshots(cfg: &Config, before: &BTreeMap<String, i64>) -> Vec<(String, String, String)> {
    let conn = open_lake(&cfg.lake, Role::Query).unwrap();
    let mut st = conn
        .prepare(
            "SELECT db, coalesce(tables, ''), status, gen FROM lake._herdlake.snapshots \
             WHERE source = 'files' ORDER BY db, gen",
        )
        .unwrap();
    let rows: Vec<(String, String, String, i64)> = st
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    rows.into_iter()
        .filter(|(db, _, _, g)| *g > before.get(db).copied().unwrap_or(0))
        .map(|(db, t, s, _)| (db, t, s))
        .collect()
}

#[test]
fn a_synced_lake_verifies_clean() {
    let dir = sqlite_dir();
    let dbs = names("db", 2);
    make_dbs(dir.path(), &dbs, 20);
    // A value that does not fit its column: NULL in the lake, the
    // original in `_hl_mismatch`. It counts as equal.
    let conn = rusqlite::Connection::open(dir.path().join("db00.db")).unwrap();
    conn.execute_batch(&format!(
        "INSERT INTO items (v, n) VALUES ('{SENTINEL}-v', '{SENTINEL}-not-a-number')"
    ))
    .unwrap();
    drop(conn);
    let (lake, _serve) = synced(dir.path(), &dbs);
    let misfits: i64 = {
        let conn = open_lake(&lake.config().lake, Role::Query).unwrap();
        let layout = Catalog::new(&conn)
            .layout("files", "items")
            .unwrap()
            .unwrap();
        conn.query_row(
            &format!(
                "SELECT count(*) FROM ({}) WHERE _hl_mismatch IS NOT NULL AND n IS NULL",
                current_sql(&layout)
            ),
            [],
            |r| r.get(0),
        )
        .unwrap()
    };
    assert_eq!(misfits, 1);

    let out = lake.run(&["verify", "--source", "files"]);
    assert_eq!(out.status.code(), Some(0), "{}", text(&out));
    let stdout = String::from_utf8_lossy(&out.stdout);
    for db in &dbs {
        for t in ["items", "notes"] {
            assert!(
                stdout.contains(&format!("files/{db}/{t}: ok")),
                "{db}/{t} not ok:\n{}",
                text(&out)
            );
        }
    }
    assert_no_values(&out);

    // One database and one table.
    let out = lake.run(&[
        "verify", "--source", "files", "--db", "db01", "--table", "notes",
    ]);
    assert_eq!(out.status.code(), Some(0), "{}", text(&out));
    assert_eq!(
        String::from_utf8_lossy(&out.stdout).trim(),
        "files/db01/notes: ok"
    );
}

#[test]
fn differences_are_found_and_reported_by_key() {
    let dir = sqlite_dir();
    let dbs = names("db", 2);
    make_dbs(dir.path(), &dbs, 10);
    let (lake, serve) = synced(dir.path(), &dbs);
    assert!(serve.stop().success());
    lake.wait_lock_free();

    // The lake loses row 5 and gets another value for row 3.
    let tampered = tamper_lake(&lake.config(), "db00", Some(3), Some(5));
    // Row 7 leaves db00 and a new row enters db01 without a logged change.
    lost_change(dir.path(), "db00", "DELETE FROM items WHERE id = 7");
    lost_change(
        dir.path(),
        "db01",
        &format!("INSERT INTO items (id, v, n) VALUES (11, '{SENTINEL}-lost', 1)"),
    );
    let pks = {
        let conn = open_lake(&lake.config().lake, Role::Query).unwrap();
        let extra = lake_pk(&conn, "db00", 7);
        // Keys are encoded the same way for every row of the table.
        let lost = extra.replace("i:7", "i:11");
        (extra, lost)
    };

    let _serve = lake.serve("serve2.log", &[]);
    _serve.wait_ready(Duration::from_secs(60));

    let out = lake.run(&["verify", "--source", "files"]);
    assert_eq!(out.status.code(), Some(1), "{}", text(&out));
    let stdout = String::from_utf8_lossy(&out.stdout).to_string();
    assert!(
        stdout.contains("files/db00/items: 1 missing, 1 extra, 1 different"),
        "{stdout}"
    );
    assert!(
        stdout.contains("files/db01/items: 1 missing, 0 extra, 0 different"),
        "{stdout}"
    );
    assert!(stdout.contains("files/db00/notes: ok"), "{stdout}");
    assert!(stdout.contains("files/db01/notes: ok"), "{stdout}");
    for key in tampered.iter().chain([&pks.0, &pks.1]) {
        assert!(
            stdout.contains(key.as_str()),
            "key {key} not listed:\n{stdout}"
        );
    }
    assert!(
        stdout.contains(&format!("different {}", tampered[0])),
        "{stdout}"
    );
    assert!(
        stdout.contains(&format!("missing {}", tampered[1])),
        "{stdout}"
    );
    assert!(stdout.contains(&format!("extra {}", pks.0)), "{stdout}");
    assert!(stdout.contains(&format!("missing {}", pks.1)), "{stdout}");
    // Lost changes are no lag: the lake has everything the source logged.
    assert!(!text(&out).contains("lake behind"), "{}", text(&out));
    assert_no_values(&out);
}

#[test]
fn concurrent_writes_are_not_differences() {
    let dir = sqlite_dir();
    let dbs = names("db", 3);
    make_dbs(dir.path(), &dbs, 300);
    let (lake, _serve) = synced(dir.path(), &dbs);

    // About 50 write transactions a second across the databases.
    let writer = Writer::sqlite(dir.path(), &dbs, 7, Duration::from_millis(20));
    std::thread::sleep(Duration::from_secs(2));
    let mut rechecked = false;
    for _ in 0..2 {
        let out = lake.run(&["verify", "--source", "files"]);
        assert_eq!(out.status.code(), Some(0), "{}", text(&out));
        assert_no_values(&out);
        rechecked |= text(&out).contains("checking keys that differ again");
    }
    let written = writer.stop();
    assert!(written > 100, "the writer barely wrote: {written}");
    // The writes did reach the comparison: some keys differed at first.
    assert!(rechecked, "no key was ever checked again");
}

#[test]
fn repair_requests_snapshots_only_for_differing_tables() {
    let dir = sqlite_dir();
    let dbs = names("db", 2);
    make_dbs(dir.path(), &dbs, 10);
    let (lake, serve) = synced(dir.path(), &dbs);
    assert!(serve.stop().success());
    lake.wait_lock_free();
    tamper_lake(&lake.config(), "db00", Some(2), None);

    // --repair needs the running serve, like sync.
    let out = lake.run(&["verify", "--source", "files", "--repair"]);
    assert_eq!(out.status.code(), Some(1), "{}", text(&out));
    assert!(text(&out).contains("not running"), "{}", text(&out));

    let serve = lake.serve("serve2.log", &[]);
    serve.wait_ready(Duration::from_secs(60));
    let cfg = lake.config();
    let before = snapshot_gens(&cfg);

    let out = lake.run(&["verify", "--source", "files", "--repair"]);
    assert_eq!(out.status.code(), Some(1), "{}", text(&out));
    assert!(
        String::from_utf8_lossy(&out.stdout)
            .contains("files/db00/items: 0 missing, 0 extra, 1 different"),
        "{}",
        text(&out)
    );
    assert_no_values(&out);
    let added = new_snapshots(&cfg, &before);
    assert!(!added.is_empty(), "no snapshot was requested");
    for (db, tables, _) in &added {
        assert_eq!(db, "db00", "{added:?}");
        assert_eq!(tables, "[\"items\"]", "{added:?}");
    }

    let start = Instant::now();
    while !new_snapshots(&cfg, &before)
        .iter()
        .any(|(_, _, s)| s == "finished")
        || open_snapshots(&cfg) > 0
    {
        assert!(
            start.elapsed() < Duration::from_secs(60),
            "the repair snapshot never finished: {:?}\n{}",
            new_snapshots(&cfg, &before),
            serve.log_text()
        );
        std::thread::sleep(Duration::from_millis(300));
    }
    let out = lake.run(&["verify", "--source", "files"]);
    assert_eq!(out.status.code(), Some(0), "{}", text(&out));
}

#[test]
fn push_only_and_do_sources_are_refused() {
    let body = format!(
        "{}{}[[source]]\nname = \"dos\"\nkind = \"do\"\nmode = \"push\"\n\n\
         [server]\nlisten = \"127.0.0.1:0\"\npg_listen = \"127.0.0.1:0\"\npush_token = \"hl-test-push-token-00001\"\n",
        INGEST,
        push_source("app", "")
    );
    let lake = Lake::new(&body);
    for source in ["app", "dos"] {
        let out = lake.run(&["verify", "--source", source]);
        assert_eq!(out.status.code(), Some(2), "{source}: {}", text(&out));
        assert!(text(&out).contains("sync"), "{source}: {}", text(&out));
    }
    let out = lake.run(&["verify", "--source", "nope"]);
    assert_eq!(out.status.code(), Some(2), "{}", text(&out));
}

#[test]
fn typed_values_compare_equal() {
    let dir = sqlite_dir();
    let dbs = names("db", 1);
    make_dbs(dir.path(), &dbs, 3);
    let conn = rusqlite::Connection::open(dir.path().join("db00.db")).unwrap();
    conn.execute_batch(&format!(
        "CREATE TABLE vals (id INTEGER PRIMARY KEY, r REAL, b BLOB, t TEXT);
         INSERT INTO vals (r, b, t) VALUES (NULL, NULL, NULL);
         INSERT INTO vals (r, b, t) VALUES (-0.0, X'00FF10', '{SENTINEL}-1');
         INSERT INTO vals (r, b, t) VALUES (0.1, X'', '{SENTINEL}-2');
         INSERT INTO vals (r, b, t) VALUES (3.141592653589793, X'DEADBEEF', NULL);
         INSERT INTO vals (r, b, t) VALUES (-1.5e300, NULL, '{SENTINEL}-3');
         INSERT INTO vals (r, b, t) VALUES (2.0, X'7A', '{SENTINEL}-4');"
    ))
    .unwrap();
    drop(conn);
    let (lake, _serve) = synced(dir.path(), &dbs);
    let cfg = lake.config();
    let start = Instant::now();
    while lake_count(&cfg, "vals") != 6 {
        assert!(
            start.elapsed() < Duration::from_secs(60),
            "vals never synced"
        );
        std::thread::sleep(Duration::from_millis(300));
    }

    let out = lake.run(&["verify", "--source", "files", "--table", "vals"]);
    assert_eq!(out.status.code(), Some(0), "{}", text(&out));
    assert_eq!(
        String::from_utf8_lossy(&out.stdout).trim(),
        "files/db00/vals: ok"
    );
    assert!(
        !text(&out).contains("checking keys that differ again"),
        "typed values differed at first:\n{}",
        text(&out)
    );
    assert_no_values(&out);
}

#[test]
fn a_lake_behind_the_source_is_flagged() {
    let dir = sqlite_dir();
    let dbs = names("db", 1);
    make_dbs(dir.path(), &dbs, 5);
    let (lake, serve) = synced(dir.path(), &dbs);
    assert!(serve.stop().success());
    lake.wait_lock_free();
    // Logged, but nobody commits it.
    let conn = rusqlite::Connection::open(dir.path().join("db00.db")).unwrap();
    conn.execute_batch(&format!(
        "INSERT INTO items (v, n) VALUES ('{SENTINEL}-late', 1)"
    ))
    .unwrap();
    drop(conn);

    let out = lake.run(&["verify", "--source", "files"]);
    assert_eq!(out.status.code(), Some(1), "{}", text(&out));
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(
        stdout.contains("files/db00/items: 1 missing, 0 extra, 0 different (lake behind)"),
        "{}",
        text(&out)
    );
    assert!(stdout.contains("files/db00/notes: ok"), "{}", text(&out));
    assert!(
        String::from_utf8_lossy(&out.stderr)
            .contains("files/db00: lake is behind the source (committed "),
        "{}",
        text(&out)
    );
    assert_no_values(&out);
}

#[test]
fn skipped_databases_are_listed_and_named_ones_refused() {
    let dir = sqlite_dir();
    let dbs = names("db", 3);
    make_dbs(dir.path(), &dbs, 0);
    let lake = Lake::new(&format!(
        "{INGEST}{}",
        sqlite_source("files", dir.path(), "")
    ));
    for db in ["db00", "db01"] {
        let out = lake.run(&["install", "--source", "files", "--db", db]);
        assert!(out.status.success(), "{}", text(&out));
    }
    let out = lake.run(&["uninstall", "--source", "files", "--db", "db01"]);
    assert!(out.status.success(), "{}", text(&out));
    // Creates the lake, which verify only reads.
    drop(open_lake(&lake.config().lake, Role::Commit).unwrap());

    // db00 is empty on both sides, db01 is uninstalled, db02 was never
    // registered.
    let out = lake.run(&["verify", "--source", "files"]);
    assert_eq!(out.status.code(), Some(0), "{}", text(&out));
    let stdout = String::from_utf8_lossy(&out.stdout);
    for line in [
        "files/db00/items: ok",
        "files/db01: skipped (not installed)",
        "files/db02: skipped (not registered)",
    ] {
        assert!(stdout.contains(line), "no {line:?}:\n{}", text(&out));
    }
    for db in ["db01", "db02", "nope"] {
        let out = lake.run(&["verify", "--source", "files", "--db", db]);
        assert_eq!(out.status.code(), Some(2), "{db}: {}", text(&out));
    }
}
