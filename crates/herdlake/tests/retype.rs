//! `herdlake retype`: changing the lake type of a column to the one the
//! configuration names, and the start check of `serve` that asks for it.

mod common;

use std::os::unix::process::ExitStatusExt;
use std::path::Path;
use std::process::Output;
use std::time::{Duration, Instant};

use common::iceberg::*;
use common::*;
use herdlake_core::LakeType;
use herdlake_core::config::Config;
use herdlake_ingest::current_sql;
use herdlake_lake::{Catalog, Role, open_lake};
use herdlake_testkit::sqlite_dir;

/// Quick commits and folds.
const INGEST: &str = "[ingest]\ncommit_interval_ms = 200\nfold_interval_ms = 400\n";
/// Quick commits, folds only at start and stop: commits stay in the
/// segments.
const NO_FOLD: &str = "[ingest]\ncommit_interval_ms = 200\nfold_interval_ms = 3600000\n";

/// A lake whose config can be rewritten: `#INGEST` and `#COLUMNS` in the
/// template are replaced.
struct Retype {
    lake: Lake,
    template: String,
}

impl Retype {
    fn new(dir: &Path, tail: &str) -> Self {
        let body = format!(
            "#INGEST\n\n{}\n{tail}",
            sqlite_source("files", dir, "auto_install = true\n#COLUMNS")
        );
        let lake = Lake::new(&body);
        let template = std::fs::read_to_string(&lake.config).unwrap();
        let me = Self { lake, template };
        me.set(INGEST, "");
        me
    }

    /// Writes the config with this `[ingest]` section and `columns` line.
    fn set(&self, ingest: &str, columns: &str) {
        let text = self
            .template
            .replace("#INGEST", ingest)
            .replace("#COLUMNS", columns);
        std::fs::write(&self.lake.config, text).unwrap();
    }

    fn columns(&self, columns: &str) {
        self.set(INGEST, columns);
    }
}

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

/// The lake type of `column` of `table`.
fn lake_type(cfg: &Config, table: &str, column: &str) -> LakeType {
    let conn = open_lake(&cfg.lake, Role::Commit).unwrap();
    let layout = Catalog::new(&conn).layout("files", table).unwrap().unwrap();
    layout
        .columns
        .iter()
        .find(|c| c.source == column)
        .unwrap()
        .ty
}

/// (db, id, column as text, `_hl_mismatch`) of every current row.
type LakeRow = (String, i64, Option<String>, Option<String>);

fn rows(cfg: &Config, table: &str, column: &str) -> Vec<LakeRow> {
    let conn = open_lake(&cfg.lake, Role::Commit).unwrap();
    let Some(layout) = Catalog::new(&conn).layout("files", table).unwrap() else {
        return Vec::new();
    };
    let mut st = conn
        .prepare(&format!(
            "SELECT _hl_db, id, CAST(\"{column}\" AS VARCHAR), _hl_mismatch FROM ({}) ORDER BY 1, 2",
            current_sql(&layout)
        ))
        .unwrap();
    st.query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

fn wait_rows(cfg: &Config, table: &str, column: &str, n: usize) {
    let start = Instant::now();
    while rows(cfg, table, column).len() != n {
        assert!(
            start.elapsed() < Duration::from_secs(90),
            "{table} never reached {n} rows: {:?}",
            rows(cfg, table, column)
        );
        std::thread::sleep(Duration::from_millis(300));
    }
}

/// `_herdlake.state` key `rewrites`, 0 when missing.
fn rewrites(cfg: &Config) -> i64 {
    let conn = open_lake(&cfg.lake, Role::Commit).unwrap();
    conn.query_row(
        "SELECT coalesce(max(v), 0) FROM lake._herdlake.state WHERE k = 'rewrites'",
        [],
        |r| r.get(0),
    )
    .unwrap()
}

/// The DuckDB type of `column` in a Parquet dump.
fn dump_type(path: &str, column: &str) -> String {
    let conn = duckdb::Connection::open_in_memory().unwrap();
    conn.query_row(
        &format!("SELECT column_type FROM (DESCRIBE SELECT * FROM '{path}') WHERE column_name = ?"),
        [column],
        |r| r.get(0),
    )
    .unwrap()
}

fn row(id: i64, v: Option<&str>, mismatch: Option<&str>) -> LakeRow {
    (
        "db00".to_owned(),
        id,
        v.map(str::to_owned),
        mismatch.map(str::to_owned),
    )
}

/// `ev (id, at DATETIME)` in db00: three dates as text, so the lake
/// infers VARCHAR, then three integers once serve has the column.
fn dates_then_numbers(lake: &Lake, dir: &Path) {
    let serve = lake.serve("serve.log", &[]);
    serve.wait_ready(Duration::from_secs(60));
    let cfg = lake.config();
    wait_rows(&cfg, "ev", "at", 3);
    assert_eq!(lake_type(&cfg, "ev", "at"), LakeType::Varchar);
    sqlite(
        dir,
        "db00",
        "INSERT INTO ev (id, at) VALUES (4, 1700000004), (5, 1700000005), (6, 1700000006)",
    );
    wait_rows(&cfg, "ev", "at", 6);
    assert!(serve.stop().success());
    lake.wait_lock_free();
}

fn make_ev(dir: &Path) {
    sqlite(
        dir,
        "db00",
        "CREATE TABLE ev (id INTEGER PRIMARY KEY, at DATETIME);
         INSERT INTO ev (id, at) VALUES (1, '2024-01-01'), (2, '2024-01-02'), (3, '2024-01-03');",
    );
}

fn retyped_ev() -> Vec<LakeRow> {
    vec![
        row(1, None, Some("{\"at\":\"t:2024-01-01\"}")),
        row(2, None, Some("{\"at\":\"t:2024-01-02\"}")),
        row(3, None, Some("{\"at\":\"t:2024-01-03\"}")),
        row(4, Some("1700000004"), None),
        row(5, Some("1700000005"), None),
        row(6, Some("1700000006"), None),
    ]
}

#[test]
fn varchar_numbers_become_bigint() {
    let dir = sqlite_dir();
    make_ev(dir.path());
    let prefix = unique_prefix();
    let r = Retype::new(dir.path(), &iceberg_section(ICEBERG_URI, &prefix));
    let lake = &r.lake;
    let ice = Iceberg::new(&prefix, lake.dir.path());
    dates_then_numbers(lake, dir.path());
    let cfg = lake.config();

    let out = lake.run(&["publish", "--source", "files"]);
    assert_eq!(out.status.code(), Some(0), "{}", text(&out));
    let (path, _) = ice.dump("files", "ev").expect("ev was published");
    assert_eq!(dump_type(&path, "at"), "VARCHAR");

    // serve refuses a configured type that differs from the lake.
    r.columns("columns = { \"ev.at\" = \"BIGINT\" }");
    let mut serve = lake.serve("refused.log", &[]);
    let status = serve
        .wait_exit(Duration::from_secs(60))
        .unwrap_or_else(|| panic!("serve started anyway:\n{}", serve.log_text()));
    assert_eq!(status.code(), Some(2), "{}", serve.log_text());
    assert!(
        serve.log_text().contains("herdlake retype"),
        "{}",
        serve.log_text()
    );
    drop(serve);
    lake.wait_lock_free();

    let out = lake.run(&[
        "retype", "--source", "files", "--table", "ev", "--column", "at",
    ]);
    assert_eq!(out.status.code(), Some(0), "{}", text(&out));
    assert!(
        String::from_utf8_lossy(&out.stdout).contains(
            "files.ev.at: VARCHAR -> BIGINT: 3 converted, 3 moved to _hl_mismatch, 0 recovered from _hl_mismatch, 3 with an ambiguous source type\n3 values had an ambiguous source type; run herdlake verify --repair with serve running to reconcile them with the source"
        ),
        "{}",
        text(&out)
    );
    assert_eq!(lake_type(&cfg, "ev", "at"), LakeType::BigInt);
    assert_eq!(rows(&cfg, "ev", "at"), retyped_ev());
    assert_eq!(rewrites(&cfg), 1);

    // The next publish replaces the column in the current state.
    let out = lake.run(&["publish", "--source", "files"]);
    assert_eq!(out.status.code(), Some(0), "{}", text(&out));
    let (path, deletes) = ice.dump("files", "ev").expect("ev was published");
    assert_eq!(deletes, 0);
    assert_eq!(dump_type(&path, "at"), "BIGINT");
    let conn = duckdb::Connection::open_in_memory().unwrap();
    let published: Vec<(i64, Option<i64>)> = conn
        .prepare(&format!("SELECT id, \"at\" FROM '{path}' ORDER BY id"))
        .unwrap()
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(
        published,
        vec![
            (1, None),
            (2, None),
            (3, None),
            (4, Some(1700000004)),
            (5, Some(1700000005)),
            (6, Some(1700000006))
        ]
    );

    // serve runs again and writes new values with the new type.
    let serve = lake.serve("serve2.log", &[]);
    serve.wait_ready(Duration::from_secs(60));
    sqlite(
        dir.path(),
        "db00",
        "INSERT INTO ev (id, at) VALUES (7, 1700000007), (8, 'later')",
    );
    wait_rows(&cfg, "ev", "at", 8);
    let mut expected = retyped_ev();
    expected.push(row(7, Some("1700000007"), None));
    expected.push(row(8, None, Some("{\"at\":\"t:later\"}")));
    assert_eq!(rows(&cfg, "ev", "at"), expected);
    let out = lake.run(&["verify", "--source", "files"]);
    assert_eq!(out.status.code(), Some(0), "{}", text(&out));
}

#[test]
fn mismatches_are_recovered() {
    let dir = sqlite_dir();
    sqlite(
        dir.path(),
        "db00",
        "CREATE TABLE m (id INTEGER PRIMARY KEY, x REAL, y INTEGER);
         INSERT INTO m (id, x, y) VALUES (1, 1.5, 1), (2, 2, 2), (3, 'abc', 3), (4, 'def', 'zzz');",
    );
    let r = Retype::new(dir.path(), "");
    let lake = &r.lake;
    let cfg = lake.config();
    let serve = lake.serve("serve.log", &[]);
    serve.wait_ready(Duration::from_secs(60));
    wait_rows(&cfg, "m", "x", 4);
    assert!(serve.stop().success());
    lake.wait_lock_free();
    assert_eq!(lake_type(&cfg, "m", "x"), LakeType::Double);
    let before = rows(&cfg, "m", "x");
    assert_eq!(before[2].2, None);
    assert!(before[2].3.as_deref().unwrap().contains("t:abc"));

    r.columns("columns = { \"m.x\" = \"VARCHAR\" }");
    let out = lake.run(&[
        "retype", "--source", "files", "--table", "m", "--column", "x",
    ]);
    assert_eq!(out.status.code(), Some(0), "{}", text(&out));
    assert!(
        String::from_utf8_lossy(&out.stdout).contains(
            "files.m.x: DOUBLE -> VARCHAR: 2 converted, 0 moved to _hl_mismatch, 2 recovered from _hl_mismatch, 1 with an ambiguous source type\n1 values had an ambiguous source type"
        ),
        "{}",
        text(&out)
    );
    assert_eq!(lake_type(&cfg, "m", "x"), LakeType::Varchar);
    assert_eq!(
        rows(&cfg, "m", "x"),
        vec![
            row(1, Some("1.5"), None),
            // REAL 2.0 reads like an integer: guessed, so "2".
            row(2, Some("2"), None),
            row(3, Some("abc"), None),
            row(4, Some("def"), Some("{\"y\":\"t:zzz\"}")),
        ]
    );
    // The commit path writes "2.0" for the REAL: verify finds the guess,
    // and the repair the hint names reconciles it.
    let out = lake.run(&["verify", "--source", "files", "--table", "m"]);
    assert_eq!(out.status.code(), Some(1), "{}", text(&out));
    assert!(
        String::from_utf8_lossy(&out.stdout)
            .contains("files/db00/m: 0 missing, 0 extra, 1 different"),
        "{}",
        text(&out)
    );
    let serve = lake.serve("repair.log", &[]);
    serve.wait_ready(Duration::from_secs(60));
    let out = lake.run(&["verify", "--source", "files", "--table", "m", "--repair"]);
    assert_eq!(out.status.code(), Some(1), "{}", text(&out));
    let start = Instant::now();
    while rows(&cfg, "m", "x")[1].2.as_deref() != Some("2.0") {
        assert!(
            start.elapsed() < Duration::from_secs(60),
            "the repair never landed: {:?}\n{}",
            rows(&cfg, "m", "x"),
            serve.log_text()
        );
        std::thread::sleep(Duration::from_millis(300));
    }
    let out = lake.run(&["verify", "--source", "files"]);
    assert_eq!(out.status.code(), Some(0), "{}", text(&out));
}

#[test]
fn retype_needs_the_lock_and_a_config_change() {
    let dir = sqlite_dir();
    make_ev(dir.path());
    let r = Retype::new(dir.path(), "");
    let lake = &r.lake;
    let cfg = lake.config();
    let args = [
        "retype", "--source", "files", "--table", "ev", "--column", "at",
    ];
    let serve = lake.serve("serve.log", &[]);
    serve.wait_ready(Duration::from_secs(60));
    wait_rows(&cfg, "ev", "at", 3);

    // serve holds the lock (it read its config before the change).
    r.columns("columns = { \"ev.at\" = \"BIGINT\" }");
    let out = lake.run(&args);
    assert_eq!(out.status.code(), Some(3), "{}", text(&out));
    // A second serve checks the types under the lock: held, so exit 3.
    let mut second = lake.serve("second.log", &[]);
    let status = second
        .wait_exit(Duration::from_secs(60))
        .unwrap_or_else(|| panic!("a second serve started:\n{}", second.log_text()));
    assert_eq!(status.code(), Some(3), "{}", second.log_text());
    drop(second);
    assert!(serve.stop().success());
    lake.wait_lock_free();

    // No type configured, or the type the lake has.
    r.columns("");
    let out = lake.run(&args);
    assert_eq!(out.status.code(), Some(2), "{}", text(&out));
    r.columns("columns = { \"ev.at\" = \"VARCHAR\" }");
    let out = lake.run(&args);
    assert_eq!(out.status.code(), Some(2), "{}", text(&out));
    // A column the lake does not have.
    r.columns("columns = { \"ev.nope\" = \"BIGINT\" }");
    let out = lake.run(&[
        "retype", "--source", "files", "--table", "ev", "--column", "nope",
    ]);
    assert_eq!(out.status.code(), Some(2), "{}", text(&out));

    // A requested snapshot of the table.
    r.columns("columns = { \"ev.at\" = \"BIGINT\" }");
    let conn = open_lake(&cfg.lake, Role::Commit).unwrap();
    conn.execute_batch(
        "INSERT INTO lake._herdlake.snapshots (source, db, gen, tables, start_seq, progress, status) \
         VALUES ('files', 'db00', 100, '[\"ev\"]', NULL, NULL, 'requested')",
    )
    .unwrap();
    let out = lake.run(&args);
    assert_eq!(out.status.code(), Some(2), "{}", text(&out));
    assert!(text(&out).contains("snapshot"), "{}", text(&out));
    assert_eq!(lake_type(&cfg, "ev", "at"), LakeType::Varchar);

    conn.execute_batch("DELETE FROM lake._herdlake.snapshots WHERE gen = 100")
        .unwrap();
    let out = lake.run(&args);
    assert_eq!(out.status.code(), Some(0), "{}", text(&out));
    assert_eq!(lake_type(&cfg, "ev", "at"), LakeType::BigInt);
}

/// Rows in both segments of a table.
fn segment_rows(cfg: &Config, table: &str) -> i64 {
    let conn = open_lake(&cfg.lake, Role::Commit).unwrap();
    let layout = Catalog::new(&conn).layout("files", table).unwrap().unwrap();
    let [s0, s1] = &layout.segments;
    conn.query_row(
        &format!("SELECT (SELECT count(*) FROM {s0}) + (SELECT count(*) FROM {s1})"),
        [],
        |r| r.get(0),
    )
    .unwrap()
}

#[test]
fn unfolded_segments_are_retyped_too() {
    let dir = sqlite_dir();
    make_ev(dir.path());
    let r = Retype::new(dir.path(), "");
    let lake = &r.lake;
    let cfg = lake.config();
    dates_then_numbers(lake, dir.path());

    // A serve that folds only at start: its commits stay in the segments
    // when it is killed.
    r.set(NO_FOLD, "");
    let serve = lake.serve("nofold.log", &[]);
    serve.wait_ready(Duration::from_secs(60));
    sqlite(
        dir.path(),
        "db00",
        "UPDATE ev SET at = 1700000001 WHERE id = 1;
         UPDATE ev SET at = 'not a number' WHERE id = 4;
         DELETE FROM ev WHERE id = 5;
         INSERT INTO ev (id, at) VALUES (7, 1700000007), (8, 'eight');",
    );
    let start = Instant::now();
    while rows(&cfg, "ev", "at").len() != 7
        || rows(&cfg, "ev", "at")[0].2.as_deref() != Some("1700000001")
    {
        assert!(
            start.elapsed() < Duration::from_secs(60),
            "the changes were never committed"
        );
        std::thread::sleep(Duration::from_millis(300));
    }
    serve.kill();
    lake.wait_lock_free();
    assert!(segment_rows(&cfg, "ev") > 0, "nothing left unfolded");

    r.columns("columns = { \"ev.at\" = \"BIGINT\" }");
    let out = lake.run(&[
        "retype", "--source", "files", "--table", "ev", "--column", "at",
    ]);
    assert_eq!(out.status.code(), Some(0), "{}", text(&out));
    assert!(
        String::from_utf8_lossy(&out.stdout).contains(
            "files.ev.at: VARCHAR -> BIGINT: 3 converted, 4 moved to _hl_mismatch, 0 recovered from _hl_mismatch, 3 with an ambiguous source type\n3 values had an ambiguous source type; run herdlake verify --repair with serve running to reconcile them with the source"
        ),
        "{}",
        text(&out)
    );
    let conn = open_lake(&cfg.lake, Role::Commit).unwrap();
    for t in ["seg0$ev", "seg1$ev", "snap$ev"] {
        let ty: String = conn
            .query_row(
                "SELECT data_type FROM information_schema.columns WHERE table_catalog = 'lake' \
                 AND table_schema = '_hl_files' AND table_name = ? AND column_name = 'at'",
                [t],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(ty, "BIGINT", "{t}");
    }
    drop(conn);
    assert_eq!(
        rows(&cfg, "ev", "at"),
        vec![
            row(1, Some("1700000001"), None),
            row(2, None, Some("{\"at\":\"t:2024-01-02\"}")),
            row(3, None, Some("{\"at\":\"t:2024-01-03\"}")),
            row(4, None, Some("{\"at\":\"t:not a number\"}")),
            row(6, Some("1700000006"), None),
            row(7, Some("1700000007"), None),
            row(8, None, Some("{\"at\":\"t:eight\"}")),
        ]
    );
    let out = lake.run(&["verify", "--source", "files"]);
    assert_eq!(out.status.code(), Some(0), "{}", text(&out));
    assert!(
        String::from_utf8_lossy(&out.stdout).contains("files/db00/ev: ok"),
        "{}",
        text(&out)
    );
}

#[test]
fn a_killed_retype_changes_nothing_and_can_be_rerun() {
    let dir = sqlite_dir();
    make_ev(dir.path());
    let r = Retype::new(dir.path(), "");
    let lake = &r.lake;
    let cfg = lake.config();
    dates_then_numbers(lake, dir.path());
    let before = rows(&cfg, "ev", "at");

    r.columns("columns = { \"ev.at\" = \"BIGINT\" }");
    let args = [
        "retype", "--source", "files", "--table", "ev", "--column", "at",
    ];
    let out = lake.run_env(&args, &[("HERDLAKE_FAILPOINT", "mid_retype")]);
    assert_eq!(out.status.signal(), Some(6), "{}", text(&out));
    assert!(
        text(&out).contains("failpoint mid_retype"),
        "{}",
        text(&out)
    );
    lake.wait_lock_free();
    assert_eq!(lake_type(&cfg, "ev", "at"), LakeType::Varchar);
    assert_eq!(rows(&cfg, "ev", "at"), before);
    assert_eq!(rewrites(&cfg), 0);

    let out = lake.run(&args);
    assert_eq!(out.status.code(), Some(0), "{}", text(&out));
    assert!(
        String::from_utf8_lossy(&out.stdout).contains(
            "files.ev.at: VARCHAR -> BIGINT: 3 converted, 3 moved to _hl_mismatch, 0 recovered from _hl_mismatch, 3 with an ambiguous source type\n3 values had an ambiguous source type; run herdlake verify --repair with serve running to reconcile them with the source"
        ),
        "{}",
        text(&out)
    );
    assert_eq!(lake_type(&cfg, "ev", "at"), LakeType::BigInt);
    assert_eq!(rows(&cfg, "ev", "at"), retyped_ev());
    assert_eq!(rewrites(&cfg), 1);
}
