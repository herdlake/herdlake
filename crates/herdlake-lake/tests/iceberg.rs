//! Needs the s3 (34900) and iceberg REST (34902) services from
//! `validation/compose.yml`, and `uv` for the PyIceberg reader. The
//! PostgreSQL catalog tests (`pg_catalog_*`, `rls_*`) need only s3 and the
//! local PostgreSQL server of the other tests.

mod common;

use std::collections::{BTreeMap, BTreeSet};
use std::io::{BufRead, BufReader, Read, Write};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use chrono::{DateTime, TimeZone, Utc};
use common::*;
use duckdb::Connection;
use herdlake_core::LakeType;
use herdlake_core::config::{IcebergSection, S3Section};
use herdlake_lake::{
    Catalog, Publisher, Role, Step, TableLayout, TablePlan, open_lake, plan_tables,
};
use herdlake_testkit::TestDb;
use postgres::NoTls;
use serde_json::Value;
use sha2::Digest;

const TOKEN: &str = "hl-test-catalog-token-5f1c";
const BUCKET: &str = "herdlake-test-lake";

fn s3() -> S3Section {
    S3Section {
        session_token: None,
        key_id: "local".to_owned(),
        secret: "local-secret".to_owned(),
        endpoint: Some("127.0.0.1:34900".to_owned()),
        region: "us-east-1".to_owned(),
        url_style: "path".to_owned(),
        use_ssl: false,
    }
}

struct Env {
    lake: TestLake,
    conn: Connection,
    cfg: IcebergSection,
    source: String,
}

fn env() -> Env {
    let lake = test_lake();
    let conn = lake.conn();
    // The publisher reads `_herdlake.snapshots`.
    Catalog::new(&conn).ensure_internal().unwrap();
    let source = format!("s{}", uuid());
    Env {
        conn,
        lake,
        cfg: IcebergSection {
            catalog: "rest".to_owned(),
            uri: Some("http://127.0.0.1:34902".to_owned()),
            warehouse: Some("herdlake".to_owned()),
            token: Some(TOKEN.to_owned()),
            auth: None,
            connection: None,
            catalog_name: None,
            signing_name: None,
            signing_region: None,
            location: None,
            cleanup: true,
            namespace_prefix: "hltest_".to_owned(),
            interval_s: 60,
            snapshot_retention_s: 86_400,
            s3: Some(s3()),
        },
        source,
    }
}

fn uuid() -> String {
    uuid::Uuid::new_v4().simple().to_string()
}

impl Env {
    fn publisher(&self) -> Publisher {
        Publisher::connect(&self.cfg, self.cfg.s3.as_ref().unwrap()).unwrap()
    }

    /// `namespace.table` as PyIceberg names it.
    fn name(&self, table: &str) -> String {
        format!("{}{}.{table}", self.cfg.namespace_prefix, self.source)
    }

    /// A plan whose state table is `state` and whose change table is
    /// empty and never moves.
    fn state_plan(&self, table: &str, state: &str, marker: &str) -> TablePlan {
        TablePlan {
            source: self.source.clone(),
            table: table.to_owned(),
            state_select: state.to_owned(),
            changes_select: Box::new(|_, _| "SELECT 0::BIGINT AS _hl_batch WHERE false".to_owned()),
            marker: marker.to_owned(),
            max_batch: -1,
            retention_cutoff: None,
        }
    }

    /// A plan whose change table follows `from` (a lake table) up to
    /// `max_batch`, with a fixed one-row state table.
    fn changes_plan(&self, table: &str, from: &str, max_batch: i64) -> TablePlan {
        let from = from.to_owned();
        TablePlan {
            source: self.source.clone(),
            table: table.to_owned(),
            state_select: "SELECT 1::BIGINT AS x".to_owned(),
            changes_select: Box::new(move |columns, condition| {
                format!("SELECT {columns} FROM {from} WHERE {condition}")
            }),
            marker: "fixed".to_owned(),
            max_batch,
            retention_cutoff: None,
        }
    }

    /// What a snapshot swap writes besides its reset row: the snapshot's
    /// `finished` row, inserted anew.
    fn finish_snapshot_sql(&self, db: &str, generation: i64, base: i64) -> String {
        format!(
            "DELETE FROM lake._herdlake.snapshots WHERE source = '{s}' AND db = '{db}' AND gen = {generation};
             INSERT INTO lake._herdlake.snapshots (source, db, gen, progress, status)
               VALUES ('{s}', '{db}', {generation}, '{{\"base_batch\": {base}}}', 'finished');",
            s = self.source
        )
    }

    fn check(&self, args: &[&str]) -> String {
        let s3 = s3();
        let uv = std::env::var("UV").unwrap_or_else(|_| {
            let home = std::env::var("HOME").unwrap_or_default();
            let local = format!("{home}/.local/bin/uv");
            if std::path::Path::new(&local).exists() {
                local
            } else {
                "uv".to_owned()
            }
        });
        let out = Command::new(uv)
            .args([
                "run",
                "--no-project",
                "--quiet",
                "--with",
                "pyiceberg[pyarrow,sql-postgres]",
                "python",
                "-I",
                concat!(env!("CARGO_MANIFEST_DIR"), "/tests/iceberg_check.py"),
            ])
            .args(self.catalog_args())
            .args(args)
            .envs(self.check_env(&s3))
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "iceberg_check failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8(out.stdout).unwrap()
    }

    /// How the check script finds a PostgreSQL catalog; nothing for REST.
    fn catalog_args(&self) -> Vec<String> {
        if !self.cfg.is_postgres() {
            return Vec::new();
        }
        vec![
            "--sql-catalog".to_owned(),
            self.cfg.connection.clone().unwrap(),
            "--catalog-name".to_owned(),
            self.cfg.catalog_name.clone().unwrap(),
        ]
    }

    fn check_env(&self, s3: &S3Section) -> Vec<(&'static str, String)> {
        vec![
            ("ICEBERG_URI", self.cfg.uri.clone().unwrap_or_default()),
            (
                "ICEBERG_WAREHOUSE",
                self.cfg.warehouse.clone().unwrap_or_default(),
            ),
            ("ICEBERG_TOKEN", TOKEN.to_owned()),
            (
                "S3_ENDPOINT",
                format!("http://{}", s3.endpoint.as_deref().unwrap()),
            ),
            ("S3_KEY", s3.key_id.clone()),
            ("S3_SECRET", s3.secret.clone()),
            ("S3_REGION", s3.region.clone()),
        ]
    }

    fn json(&self, args: &[&str]) -> Value {
        serde_json::from_str(self.check(args).trim()).unwrap()
    }

    /// Reads the table with PyIceberg into a local Parquet file; returns
    /// the file and the number of delete files.
    fn dump(&self, table: &str) -> (String, i64) {
        let path = self
            .lake
            .dir
            .path()
            .join(format!("dump-{}.parquet", uuid()))
            .display()
            .to_string();
        let summary = self.json(&["dump", &self.name(table), &path]);
        (path, summary["delete_files"].as_i64().unwrap())
    }

    fn rows(&self, table: &str) -> i64 {
        let (path, _) = self.dump(table);
        self.conn
            .query_row(&format!("SELECT count(*) FROM '{path}'"), [], |r| r.get(0))
            .unwrap()
    }

    /// Asserts that PyIceberg reads exactly the rows of `expected`.
    fn assert_same(&self, expected: &str, table: &str) {
        let (path, deletes) = self.dump(table);
        let diff = diff_rows(&self.conn, expected, &format!("FROM '{path}'"));
        assert!(
            diff.is_empty(),
            "{} differences, first {}",
            diff.len(),
            diff[0]
        );
        assert_eq!(deletes, 0, "delete files");
    }

    fn schema(&self, table: &str) -> Vec<(String, i64, String)> {
        self.json(&["schema", &self.name(table)])
            .as_array()
            .unwrap()
            .iter()
            .map(|f| {
                (
                    f["name"].as_str().unwrap().to_owned(),
                    f["id"].as_i64().unwrap(),
                    f["type"].as_str().unwrap().to_owned(),
                )
            })
            .collect()
    }

    fn files(&self, table: &str) -> Files {
        let v = self.json(&["files", &self.name(table)]);
        let strings = |k: &str| -> BTreeSet<String> {
            v[k].as_array()
                .unwrap()
                .iter()
                .map(|s| s.as_str().unwrap().to_owned())
                .collect()
        };
        Files {
            location: v["location"].as_str().unwrap().to_owned(),
            snapshots: v["snapshots"].as_i64().unwrap(),
            referenced: strings("referenced"),
            data_files: strings("data_files"),
            sequences: v["sequences"]
                .as_array()
                .unwrap()
                .iter()
                .map(|p| (p[0].as_i64(), p[1].as_i64()))
                .collect(),
        }
    }

    /// Every object under `location`, from the store itself.
    fn stored(&self, location: &str) -> BTreeSet<String> {
        let c = Connection::open_in_memory().unwrap();
        c.execute_batch(
            "INSTALL httpfs; LOAD httpfs;
             CREATE SECRET (TYPE s3, KEY_ID 'local', SECRET 'local-secret', REGION 'us-east-1',
               ENDPOINT '127.0.0.1:34900', URL_STYLE 'path', USE_SSL false);",
        )
        .unwrap();
        let mut stmt = c
            .prepare(&format!("SELECT file FROM glob('{location}/**')"))
            .unwrap();
        stmt.query_map([], |r| r.get::<_, String>(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap()
    }

    fn put(&self, path: &str) {
        self.conn
            .execute_batch(&format!(
                "INSTALL httpfs; LOAD httpfs;
                 CREATE OR REPLACE SECRET hl_test_put (TYPE s3, KEY_ID 'local', SECRET 'local-secret',
                   REGION 'us-east-1', ENDPOINT '127.0.0.1:34900', URL_STYLE 'path', USE_SSL false,
                   SCOPE 's3://{BUCKET}/');
                 COPY (SELECT 1 AS x) TO '{path}' (FORMAT parquet);"
            ))
            .unwrap();
    }
}

struct Files {
    location: String,
    snapshots: i64,
    referenced: BTreeSet<String>,
    data_files: BTreeSet<String>,
    /// (sequence, file sequence) of every entry of the current snapshot.
    sequences: Vec<(Option<i64>, Option<i64>)>,
}

fn basename(path: &str) -> &str {
    path.rsplit('/').next().unwrap()
}

fn hl_files(files: &BTreeSet<String>) -> BTreeSet<String> {
    files
        .iter()
        .filter(|f| basename(f).starts_with("hl-"))
        .cloned()
        .collect()
}

fn row_counts(conn: &Connection, sql: &str) -> BTreeMap<String, i64> {
    let mut stmt = conn.prepare(sql).unwrap();
    let mut rows = stmt.query([]).unwrap();
    let columns = rows.as_ref().unwrap().column_count();
    let mut counts = BTreeMap::new();
    while let Some(row) = rows.next().unwrap() {
        let values = (0..columns)
            .map(|i| row.get::<_, duckdb::types::Value>(i))
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        *counts.entry(format!("{values:?}")).or_insert(0) += 1;
    }
    counts
}

/// Compares two result sets as multisets of rows, including value types.
fn diff_rows(conn: &Connection, a: &str, b: &str) -> Vec<String> {
    let mut delta = row_counts(conn, a);
    for (row, n) in row_counts(conn, b) {
        *delta.entry(row).or_insert(0) -= n;
    }
    delta
        .into_iter()
        .filter(|(_, n)| *n != 0)
        .map(|(row, n)| format!("{n:+} {row}"))
        .collect()
}

fn published(step: &Step) -> u64 {
    match step {
        Step::Published { rows } => *rows,
        other => panic!("expected a publish, got {other:?}"),
    }
}

const ROWS: &str =
    "SELECT range AS id, CASE WHEN range % 10 > 0 THEN range * 0.25::DOUBLE END AS amount,
    'name ' || range AS name, encode('b' || range) AS payload FROM range(5000)";

#[test]
fn replacing_current_state_leaves_only_the_new_rows() {
    let e = env();
    let p = e.publisher();
    e.conn
        .execute_batch(&format!("CREATE TABLE lake.t AS {ROWS}"))
        .unwrap();
    for (i, change) in [
        "",
        "UPDATE lake.t SET name = 'new' WHERE id < 10; DELETE FROM lake.t WHERE id > 4000;",
    ]
    .into_iter()
    .enumerate()
    {
        e.conn.execute_batch(change).unwrap();
        let out = p
            .publish_table(
                &e.conn,
                &e.state_plan("current", "FROM lake.t", &i.to_string()),
            )
            .unwrap();
        published(&out.state);
        e.assert_same("FROM lake.t", "current");
    }
}

#[test]
fn an_empty_table_can_be_published() {
    let e = env();
    let p = e.publisher();
    e.conn
        .execute_batch(&format!("CREATE TABLE lake.t AS {ROWS}"))
        .unwrap();
    p.publish_table(&e.conn, &e.state_plan("empty", "FROM lake.t", "1"))
        .unwrap();
    let out = p
        .publish_table(
            &e.conn,
            &e.state_plan("empty", "FROM lake.t WHERE false", "2"),
        )
        .unwrap();
    assert_eq!(out.state, Step::Published { rows: 0 });
    assert_eq!(e.rows("empty"), 0);
}

#[test]
fn readers_never_see_a_partial_replacement() {
    let e = env();
    let p = e.publisher();
    p.publish_table(&e.conn, &e.state_plan("swap", "FROM range(5000)", "0"))
        .unwrap();
    let s3 = s3();
    let uv = std::env::var("UV")
        .unwrap_or_else(|_| format!("{}/.local/bin/uv", std::env::var("HOME").unwrap()));
    let mut watcher = Command::new(uv)
        .args([
            "run",
            "--no-project",
            "--quiet",
            "--with",
            "pyiceberg[pyarrow]",
            "python",
            "-I",
            concat!(env!("CARGO_MANIFEST_DIR"), "/tests/iceberg_check.py"),
            "watch",
            &e.name("swap"),
        ])
        .envs(e.check_env(&s3))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut output = BufReader::new(watcher.stdout.take().unwrap());
    let mut line = String::new();
    output.read_line(&mut line).unwrap();
    assert_eq!(line.trim(), "ready");
    for i in 1..=20 {
        let sql = format!("FROM range({})", 5000 + i % 2);
        let out = p
            .publish_table(&e.conn, &e.state_plan("swap", &sql, &i.to_string()))
            .unwrap();
        published(&out.state);
    }
    drop(watcher.stdin.take());
    line.clear();
    output.read_line(&mut line).unwrap();
    assert!(watcher.wait().unwrap().success());
    let seen: BTreeMap<String, u64> = serde_json::from_str(line.trim()).unwrap();
    assert!(
        seen.keys().all(|k| k == "5000" || k == "5001"),
        "saw {seen:?}"
    );
    assert!(seen.values().sum::<u64>() >= 3, "saw {seen:?}");
}

#[test]
fn appended_changes_are_neither_lost_nor_repeated_after_a_crash() {
    let e = env();
    let crash = Arc::new(AtomicBool::new(false));
    let mut p = e.publisher();
    let flag = crash.clone();
    p.set_before_commit(Some(Box::new(move |table: &str| {
        if table == "changes_changes" && flag.load(Ordering::SeqCst) {
            anyhow::bail!("the process died here");
        }
        Ok(())
    })));
    e.conn
        .execute_batch("CREATE TABLE lake.c (_hl_batch BIGINT, v VARCHAR)")
        .unwrap();
    for batch in 0..10 {
        e.conn
            .execute_batch(&format!(
                "INSERT INTO lake.c SELECT {batch}, 'v' || range FROM range(100)"
            ))
            .unwrap();
        let plan = e.changes_plan("changes", "lake.c", batch);
        if batch == 5 {
            // Everything is written, but the process dies before the commit.
            crash.store(true, Ordering::SeqCst);
            let out = p.publish_table(&e.conn, &plan).unwrap();
            assert!(matches!(out.changes, Step::Failed(_)), "{out:?}");
            crash.store(false, Ordering::SeqCst);
        }
        let out = p.publish_table(&e.conn, &plan).unwrap();
        assert_eq!(out.changes, Step::Published { rows: 100 });
        // The same pass again after a successful commit appends nothing.
        // This is not a lost response (no commit fails here); a retry after
        // one reloads the table the same way, and the real kill after the
        // commit is `crash::kill_during_a_late_reset_publish_then_restart_publishes_it_once`.
        let out = p.publish_table(&e.conn, &plan).unwrap();
        assert_eq!(out.changes, Step::Skipped);
    }
    e.assert_same("FROM lake.c", "changes_changes");
}

#[test]
fn a_concurrent_commit_is_rejected_instead_of_overwritten() {
    let e = env();
    let mut p = e.publisher();
    p.publish_table(&e.conn, &e.state_plan("race", "FROM range(10)", "1"))
        .unwrap();
    let other = Mutex::new((
        e.publisher(),
        open_lake(&e.lake.cfg, Role::Publish).unwrap(),
    ));
    let racer = e.state_plan("race", "FROM range(30)", "3");
    let raced = AtomicBool::new(false);
    let racer = Mutex::new(racer);
    let shared = Arc::new((other, racer, raced));
    let hook = shared.clone();
    p.set_before_commit(Some(Box::new(move |table: &str| {
        let (other, racer, raced) = &*hook;
        if table == "race" && !raced.swap(true, Ordering::SeqCst) {
            let (publisher, conn) = &*other.lock().unwrap();
            let out = publisher
                .publish_table(conn, &racer.lock().unwrap())
                .unwrap();
            assert_eq!(out.state, Step::Published { rows: 30 });
        }
        Ok(())
    })));
    let out = p
        .publish_table(&e.conn, &e.state_plan("race", "FROM range(20)", "2"))
        .unwrap();
    let Step::Failed(text) = &out.state else {
        panic!("the stale commit went through: {out:?}");
    };
    eprintln!("the stale commit failed with: {text}");
    assert!(text.contains("409"), "{text}");
    assert!(!text.contains(TOKEN), "{text}");
    assert!(!format!("{p:?}").contains(TOKEN));
    assert!(!format!("{p:?}").contains("local-secret"));
    assert_eq!(e.rows("race"), 30);
}

/// A batch committed after the caller chose `upto` must wait for the next
/// publish instead of being published twice.
#[test]
fn a_batch_committed_during_publishing_is_published_once() {
    let e = env();
    let p = e.publisher();
    e.conn
        .execute_batch(
            "CREATE TABLE lake.c (_hl_batch BIGINT, v VARCHAR);
             INSERT INTO lake.c SELECT 1, 'v' || range FROM range(10);
             INSERT INTO lake.c SELECT 2, 'w' || range FROM range(10);",
        )
        .unwrap();
    // The caller saw batch 1 as the newest, then batch 2 landed.
    let out = p
        .publish_table(&e.conn, &e.changes_plan("late", "lake.c", 1))
        .unwrap();
    assert_eq!(out.changes, Step::Published { rows: 10 });
    let out = p
        .publish_table(&e.conn, &e.changes_plan("late", "lake.c", 2))
        .unwrap();
    assert_eq!(out.changes, Step::Published { rows: 10 });
    e.assert_same("FROM lake.c", "late_changes");
}

/// A reset row that a snapshot swap writes after a pass, at a batch the
/// pass already covered, is appended by the next pass exactly once: also
/// when the process dies after writing it but before the commit, and when
/// the pass runs again after its commit (a retry after a lost response
/// reloads the table the same way). Another snapshot of the same database
/// that ends at the same base batch adds only its own reset row.
#[test]
fn a_late_reset_row_at_a_published_batch_is_published_once() {
    let e = env();
    let crash = Arc::new(AtomicBool::new(false));
    let mut p = e.publisher();
    let flag = crash.clone();
    p.set_before_commit(Some(Box::new(move |table: &str| {
        if table == "late_changes" && flag.load(Ordering::SeqCst) {
            anyhow::bail!("the process died here");
        }
        Ok(())
    })));
    e.conn
        .execute_batch(&format!(
            "CREATE TABLE lake.c (_hl_batch BIGINT, op VARCHAR, v VARCHAR);
             INSERT INTO lake.c SELECT 1, 'i', 'a' || range FROM range(10);
             INSERT INTO lake.c SELECT 2, 'i', 'b' || range FROM range(10);
             INSERT INTO lake.c SELECT 3, 'i', 'c' || range FROM range(10);
             INSERT INTO lake._herdlake.snapshots (source, db, gen, progress, status)
               VALUES ('{}', 'db0', 1, '{{\"base_batch\": 2}}', 'running');",
            e.source
        ))
        .unwrap();
    let out = p
        .publish_table(&e.conn, &e.changes_plan("late", "lake.c", 3))
        .unwrap();
    assert_eq!(out.changes, Step::Published { rows: 30 });
    // The swap of the snapshot that started at batch 2; then batch 4.
    e.conn
        .execute_batch(&format!(
            "BEGIN; INSERT INTO lake.c VALUES (2, 'reset', 'r1'); {} COMMIT;
             INSERT INTO lake.c SELECT 4, 'i', 'd' || range FROM range(5);",
            e.finish_snapshot_sql("db0", 1, 2)
        ))
        .unwrap();
    let plan = e.changes_plan("late", "lake.c", 4);
    crash.store(true, Ordering::SeqCst);
    let out = p.publish_table(&e.conn, &plan).unwrap();
    assert!(matches!(out.changes, Step::Failed(_)), "{out:?}");
    crash.store(false, Ordering::SeqCst);
    let out = p.publish_table(&e.conn, &plan).unwrap();
    assert_eq!(out.changes, Step::Published { rows: 6 });
    let out = p.publish_table(&e.conn, &plan).unwrap();
    assert_eq!(out.changes, Step::Skipped);

    // Another snapshot of db0 with the same base batch, and one of db1 that
    // started at the newest batch; no newer batch to publish.
    e.conn
        .execute_batch(&format!(
            "BEGIN; INSERT INTO lake.c VALUES (2, 'reset', 'r2'); {} COMMIT;
             BEGIN; INSERT INTO lake.c VALUES (4, 'reset', 'r3'); {} COMMIT;",
            e.finish_snapshot_sql("db0", 2, 2),
            e.finish_snapshot_sql("db1", 1, 4)
        ))
        .unwrap();
    let out = p.publish_table(&e.conn, &plan).unwrap();
    assert_eq!(out.changes, Step::Published { rows: 2 });
    let out = p.publish_table(&e.conn, &plan).unwrap();
    assert_eq!(out.changes, Step::Skipped);
    e.assert_same("FROM lake.c", "late_changes");
}

/// The data files `sql` reads, from `EXPLAIN ANALYZE`.
fn files_read(conn: &Connection, sql: &str) -> i64 {
    let mut st = conn.prepare(&format!("EXPLAIN ANALYZE {sql}")).unwrap();
    let plan: Vec<String> = st
        .query_map([], |r| r.get::<_, String>(1))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    // A query DuckDB answers from statistics alone shows no scan at all.
    plan.join("\n")
        .lines()
        .filter_map(|l| l.split("Total Files Read:").nth(1))
        .filter_map(|rest| {
            rest.trim_matches(|c: char| !c.is_ascii_digit())
                .parse::<i64>()
                .ok()
        })
        .sum()
}

/// Review r0 finding I2: a snapshot that stays `running` adds no late-row
/// scan to any pass, and the scan after a swap reads only the files that
/// can hold its reset row, not the change log from the snapshot's base
/// batch on.
#[test]
fn a_stuck_snapshot_adds_no_scan_and_a_swap_scans_only_its_batch() {
    let e = env();
    let p = e.publisher();
    e.conn
        .execute_batch(&format!(
            "CREATE TABLE lake.main.c (_hl_batch BIGINT, op VARCHAR, v VARCHAR);
             INSERT INTO lake._herdlake.snapshots (source, db, gen, progress, status)
               VALUES ('{}', 'stuck', 1, '{{\"base_batch\": 1}}', 'running');",
            e.source
        ))
        .unwrap();
    // One data file per batch.
    for batch in 1..=30 {
        e.conn
            .execute_batch(&format!(
                "INSERT INTO lake.main.c SELECT {batch}, 'i', 'v' || range FROM range(20);
                 CALL ducklake_flush_inlined_data('lake');"
            ))
            .unwrap();
        let out = p
            .publish_table(&e.conn, &e.changes_plan("stuck", "lake.main.c", batch))
            .unwrap();
        assert_eq!(out.changes, Step::Published { rows: 20 });
    }
    assert_eq!(p.take_late_scans(), Vec::<String>::new());
    // A fresh connection: one that published shows HTTP statistics instead.
    let fresh = e.lake.conn();
    assert_eq!(
        files_read(
            &fresh,
            "SELECT count(*) FROM lake.main.c WHERE v LIKE '%1%'"
        ),
        30
    );

    // Another snapshot that started at batch 5 is swapped in now.
    e.conn
        .execute_batch(&format!(
            "BEGIN; INSERT INTO lake.main.c VALUES (5, 'reset', 'r'); {} COMMIT;
             CALL ducklake_flush_inlined_data('lake');",
            e.finish_snapshot_sql("other", 1, 5)
        ))
        .unwrap();
    let out = p
        .publish_table(&e.conn, &e.changes_plan("stuck", "lake.main.c", 30))
        .unwrap();
    assert_eq!(out.changes, Step::Published { rows: 1 });
    let scans = p.take_late_scans();
    assert_eq!(scans.len(), 1, "{scans:?}");
    let read = files_read(&fresh, &scans[0]);
    assert!(
        (1..=2).contains(&read),
        "the late scan read {read} of 31 files: {}",
        scans[0]
    );
    // Nothing new: no scan at all.
    let out = p
        .publish_table(&e.conn, &e.changes_plan("stuck", "lake.main.c", 30))
        .unwrap();
    assert_eq!(out.changes, Step::Skipped);
    assert_eq!(p.take_late_scans(), Vec::<String>::new());
    e.assert_same("FROM lake.main.c", "stuck_changes");
}

/// A source table `orders` with every business column type, 1000 rows in
/// the state table and 3 batches in the change log.
fn orders(e: &Env) -> TableLayout {
    let catalog = Catalog::new(&e.conn);
    catalog.ensure_internal().unwrap();
    let t = table(
        "orders",
        &[
            ("id", "INTEGER"),
            ("amount", "REAL"),
            ("name", "TEXT"),
            ("payload", "BLOB"),
        ],
        &["id"],
    );
    let lay = catalog
        .ensure_table(&e.source, &t, &|c| match c {
            "id" => LakeType::BigInt,
            "amount" => LakeType::Double,
            "payload" => LakeType::Blob,
            _ => LakeType::Varchar,
        })
        .unwrap();
    e.conn
        .execute_batch(&format!(
            "INSERT INTO {} (_hl_tenant, _hl_db, _hl_pk, id, amount, name, payload, _hl_seq, _hl_committed_at, _hl_mismatch)
             SELECT 't' || (i % 4), 'db' || (i % 4), i::VARCHAR, i,
               CASE WHEN i % 7 > 0 THEN i / 3.0 END, 'n' || i, encode('p' || i), i,
               TIMESTAMP '2026-12-01 00:00:00' + to_microseconds(i),
               CASE WHEN i % 100 = 0 THEN '{{\"name\":1}}' END
             FROM range(1000) r(i);
             INSERT INTO {} (_hl_tenant, _hl_db, _hl_seq, _hl_batch, op, pk, cols, \"row\", schema_ver, ts, _hl_committed_at)
             SELECT 't0', 'db0', i, i % 3 + 1, 'u', i::VARCHAR, NULL, '{{}}', 1,
               TIMESTAMP '2026-12-01 00:00:00', TIMESTAMP '2026-12-01 00:00:01'
             FROM range(30) r(i);",
            lay.lake, lay.log
        ))
        .unwrap();
    lay
}

fn reader(e: &Env) -> Connection {
    open_lake(&e.lake.cfg, Role::Publish).unwrap()
}

fn plan_of(e: &Env, conn: &Connection) -> TablePlan {
    let mut plans = plan_tables(conn, &e.source, None).unwrap();
    assert_eq!(plans.len(), 1);
    plans.pop().unwrap()
}

#[test]
fn columns_match_the_query_views() {
    let e = env();
    let lay = orders(&e);
    let conn = reader(&e);
    let plan = plan_of(&e, &conn);
    assert_eq!(plan.max_batch, 3);
    let out = e.publisher().publish_table(&conn, &plan).unwrap();
    assert_eq!(published(&out.state), 1000);
    assert_eq!(published(&out.changes), 30);
    let schema = e.schema("orders");
    let names: Vec<&str> = schema.iter().map(|(n, _, _)| n.as_str()).collect();
    assert_eq!(
        names,
        [
            "_hl_tenant",
            "_hl_db",
            "id",
            "amount",
            "name",
            "payload",
            "_hl_seq",
            "_hl_committed_at",
            "_hl_mismatch"
        ]
    );
    let types: Vec<&str> = schema.iter().map(|(_, _, t)| t.as_str()).collect();
    assert_eq!(
        types,
        [
            "string",
            "string",
            "long",
            "double",
            "string",
            "binary",
            "long",
            "timestamp",
            "string"
        ]
    );
    e.assert_same(
        &format!("SELECT * EXCLUDE (_hl_pk) FROM {}", lay.lake),
        "orders",
    );
    e.assert_same(&format!("FROM {}", lay.log), "orders_changes");
}

#[test]
fn an_unchanged_table_is_skipped() {
    let e = env();
    orders(&e);
    e.conn
        .execute_batch(
            "INSERT INTO lake._herdlake.snapshots (source, db, gen, status)
             VALUES ('other', 'db0', 1, 'done');",
        )
        .unwrap();
    e.conn
        .execute(
            "INSERT INTO lake._herdlake.snapshots (source, db, gen, status) VALUES
             (?, 'db0', 1, 'done'), (?, 'db1', 1, 'running')",
            [&e.source, &e.source],
        )
        .unwrap();
    let conn = reader(&e);
    let p = e.publisher();
    let plan = plan_of(&e, &conn);
    // No snapshot of the source was swapped in yet.
    assert_eq!(plan.marker, "3:-1:0");
    let out = p.publish_table(&conn, &plan).unwrap();
    published(&out.state);
    published(&out.changes);
    let before = (
        e.files("orders").snapshots,
        e.files("orders_changes").snapshots,
    );
    let out = p.publish_table(&conn, &plan_of(&e, &conn)).unwrap();
    assert_eq!(out.state, Step::Skipped);
    assert_eq!(out.changes, Step::Skipped);
    let after = (
        e.files("orders").snapshots,
        e.files("orders_changes").snapshots,
    );
    assert_eq!(before, after);
}

/// Final review finding I1: a snapshot that starts, finishes and is
/// swapped in between two passes adds no batch (its reset row reuses the
/// base batch, which was already published). The next pass must still
/// replace the current state, and a pass after it skips again.
#[test]
fn a_swap_without_a_new_batch_republishes_the_state() {
    let e = env();
    let lay = orders(&e);
    // A snapshot of db0 is running at the first pass, based at batch 3.
    e.conn
        .execute(
            "INSERT INTO lake._herdlake.snapshots (source, db, gen, progress, status) \
             VALUES (?, 'db0', 1, '{\"base_batch\": 3}', 'running')",
            [&e.source],
        )
        .unwrap();
    let conn = reader(&e);
    let p = e.publisher();
    let before = plan_of(&e, &conn);
    published(&p.publish_table(&conn, &before).unwrap().state);
    assert_eq!(
        p.publish_table(&conn, &plan_of(&e, &conn)).unwrap().state,
        Step::Skipped
    );

    // The swap: db0's rows replaced, a reset row at batch 3, the
    // snapshot row finished. No new batch.
    e.conn
        .execute_batch(&format!(
            "BEGIN;
             DELETE FROM {lake} WHERE _hl_db = 'db0';
             INSERT INTO {lake} (_hl_tenant, _hl_db, _hl_pk, id, name, _hl_seq, _hl_committed_at)
               VALUES ('t0', 'db0', '5000', 5000, 'swapped', 5000, TIMESTAMP '2026-12-02 00:00:00');
             INSERT INTO {log} (_hl_tenant, _hl_db, _hl_seq, _hl_batch, op, pk, ts, _hl_committed_at)
               VALUES ('t0', 'db0', 5000, 3, 'reset', '', TIMESTAMP '2026-12-02 00:00:00', TIMESTAMP '2026-12-02 00:00:00');
             {finish}
             COMMIT;",
            lake = lay.lake,
            log = lay.log,
            finish = e.finish_snapshot_sql("db0", 1, 3)
        ))
        .unwrap();
    let after = plan_of(&e, &conn);
    assert_eq!(after.max_batch, before.max_batch);
    assert_ne!(after.marker, before.marker);
    let out = p.publish_table(&conn, &after).unwrap();
    assert_eq!(published(&out.state), 751);
    assert_eq!(out.changes, Step::Published { rows: 1 });
    e.assert_same(
        &format!("SELECT * EXCLUDE (_hl_pk) FROM {}", lay.lake),
        "orders",
    );
    e.assert_same(&format!("FROM {}", lay.log), "orders_changes");
    let out = p.publish_table(&conn, &plan_of(&e, &conn)).unwrap();
    assert_eq!(out.state, Step::Skipped);
    assert_eq!(out.changes, Step::Skipped);
}

#[test]
fn an_added_column_evolves_the_schema() {
    let e = env();
    let lay = orders(&e);
    let conn = reader(&e);
    let p = e.publisher();
    p.publish_table(&conn, &plan_of(&e, &conn)).unwrap();
    let before = e.schema("orders");
    let t = table("orders", &[("note", "TEXT")], &["id"]);
    Catalog::new(&e.conn)
        .ensure_table(&e.source, &t, &|_| LakeType::Varchar)
        .unwrap();
    e.conn
        .execute_batch(&format!(
            "UPDATE {} SET note = 'note ' || id WHERE id % 2 = 0",
            lay.lake
        ))
        .unwrap();
    let out = p.publish_table(&conn, &plan_of(&e, &conn)).unwrap();
    published(&out.state);
    let after = e.schema("orders");
    for field in &before {
        assert!(after.contains(field), "{field:?} changed: {after:?}");
    }
    let note = after.iter().find(|(n, _, _)| n == "note").unwrap();
    assert_eq!(note.2, "string");
    assert!(before.iter().all(|(_, id, _)| *id != note.1));
    // Business columns come before the trailing internal ones, as in the
    // query view, although the lake appended `note` after them.
    let names: Vec<&str> = after.iter().map(|(n, _, _)| n.as_str()).collect();
    assert_eq!(&names[6..8], ["note", "_hl_seq"]);
    e.assert_same(
        &format!(
            "SELECT _hl_tenant, _hl_db, id, amount, name, payload, note, _hl_seq, \
             _hl_committed_at, _hl_mismatch FROM {}",
            lay.lake
        ),
        "orders",
    );
}

#[test]
fn a_retyped_column_gets_a_new_field_id() {
    let e = env();
    let lay = orders(&e);
    let conn = reader(&e);
    let p = e.publisher();
    p.publish_table(&conn, &plan_of(&e, &conn)).unwrap();
    let before = e.schema("orders");
    // `retype` arrives later; change the type in the lake directly.
    let mut sql = String::new();
    for t in [&lay.lake, &lay.segments[0], &lay.segments[1], &lay.snap] {
        sql +=
            &format!("ALTER TABLE {t} DROP COLUMN name; ALTER TABLE {t} ADD COLUMN name BIGINT;\n");
    }
    sql += &format!("UPDATE {} SET name = id * 2;", lay.lake);
    e.conn.execute_batch(&sql).unwrap();
    let out = p.publish_table(&conn, &plan_of(&e, &conn)).unwrap();
    published(&out.state);
    let after = e.schema("orders");
    let old = before.iter().find(|(n, _, _)| n == "name").unwrap();
    let new = after.iter().find(|(n, _, _)| n == "name").unwrap();
    assert_eq!(old.2, "string");
    assert_eq!(new.2, "long");
    assert_ne!(old.1, new.1);
    for field in before.iter().filter(|(n, _, _)| n != "name") {
        assert!(after.contains(field), "{field:?} changed: {after:?}");
    }
    // Dropped and added again, `name` is now the last business column.
    e.assert_same(
        &format!(
            "SELECT _hl_tenant, _hl_db, id, amount, payload, name, _hl_seq, \
             _hl_committed_at, _hl_mismatch FROM {}",
            lay.lake
        ),
        "orders",
    );
}

fn assert_only_referenced(e: &Env, table: &str) -> Files {
    let files = e.files(table);
    assert_eq!(files.snapshots, 1, "{table}");
    let stored = hl_files(&e.stored(&files.location));
    let referenced = hl_files(&files.referenced);
    assert_eq!(stored, referenced, "{table}");
    files
}

#[test]
fn old_snapshots_and_their_files_are_removed() {
    let mut e = env();
    e.cfg.snapshot_retention_s = 0;
    let p = e.publisher();
    e.conn
        .execute_batch("CREATE TABLE lake.c (_hl_batch BIGINT, v VARCHAR)")
        .unwrap();
    for round in 1..=3 {
        e.conn
            .execute_batch(&format!(
                "INSERT INTO lake.c SELECT {round}, 'v' || range FROM range(10)"
            ))
            .unwrap();
        let mut plan = e.changes_plan("old", "lake.c", round);
        plan.state_select = format!("FROM range({round})");
        plan.marker = round.to_string();
        let out = p.publish_table(&e.conn, &plan).unwrap();
        published(&out.state);
        published(&out.changes);
        assert_eq!(out.cleanup_error, None);
    }
    let state = assert_only_referenced(&e, "old");
    assert_eq!(state.data_files.len(), 1);
    let changes = assert_only_referenced(&e, "old_changes");
    assert_eq!(changes.data_files.len(), 3);
    assert_eq!(e.rows("old"), 3);
    e.assert_same("FROM lake.c", "old_changes");
}

#[test]
fn orphans_older_than_an_hour_are_removed_and_young_ones_kept() {
    let e = env();
    // The store sets modification times itself, so instead of files from
    // two hours ago the age limit shrinks to a few seconds.
    let age = Duration::from_secs(10);
    let p = e.publisher().with_orphan_age(age);
    p.publish_table(&e.conn, &e.state_plan("orphans", "FROM range(3)", "1"))
        .unwrap();
    let location = e.files("orphans").location;
    let old = format!("{location}/data/hl-orphan-old.parquet");
    let young = format!("{location}/data/hl-orphan-young.parquet");
    let foreign = format!("{location}/data/orphan-foreign.parquet");
    e.put(&old);
    let old_at = Instant::now();
    // A wide margin over the age, for clock skew between host and store.
    std::thread::sleep(age + Duration::from_secs(4));
    let young_at = Instant::now();
    e.put(&young);
    e.put(&foreign);
    let out = p
        .publish_table(&e.conn, &e.state_plan("orphans", "FROM range(4)", "2"))
        .unwrap();
    published(&out.state);
    assert_eq!(out.cleanup_error, None);
    // Only meaningful while the young file was still young at the end.
    assert!(
        young_at.elapsed() + Duration::from_secs(4) < age,
        "the publish took too long to tell young from old"
    );
    assert!(old_at.elapsed() >= age);
    let stored = e.stored(&location);
    assert!(!stored.contains(&old), "{stored:?}");
    assert!(stored.contains(&young), "{stored:?}");
    assert!(stored.contains(&foreign), "{stored:?}");
}

#[test]
fn expired_change_files_are_dropped_whole() {
    let e = env();
    let p = e.publisher();
    e.conn
        .execute_batch(
            "CREATE TABLE lake.c (_hl_batch BIGINT, v VARCHAR, _hl_committed_at TIMESTAMP);
             INSERT INTO lake.c SELECT 1, 'a' || i, TIMESTAMP '2026-01-01 00:00:00' + to_minutes(i) FROM range(10) r(i);
             INSERT INTO lake.c SELECT 2, 'b' || i, TIMESTAMP '2026-01-02 00:00:00' + to_minutes(i) FROM range(10) r(i);
             INSERT INTO lake.c SELECT 3, 'c' || i, TIMESTAMP '2026-01-03 00:00:00' + to_minutes(i) FROM range(10) r(i);",
        )
        .unwrap();
    let mut first_files = BTreeSet::new();
    for batch in 1..=3 {
        let mut plan = e.changes_plan("expiry", "lake.c", batch);
        if batch == 3 {
            // In the middle of batch 2.
            let cutoff: DateTime<Utc> = Utc.with_ymd_and_hms(2026, 1, 2, 0, 5, 0).unwrap();
            plan.retention_cutoff = Some(cutoff);
        }
        let out = p.publish_table(&e.conn, &plan).unwrap();
        assert_eq!(out.changes, Step::Published { rows: 10 });
        assert_eq!(out.cleanup_error, None);
        if batch == 1 {
            first_files = e.files("expiry_changes").data_files;
            assert_eq!(first_files.len(), 1);
        }
    }
    let files = e.files("expiry_changes");
    assert_eq!(files.data_files.len(), 2);
    assert_eq!(
        files.sequences.len(),
        3,
        "two existing and one deleted entry"
    );
    for (seq, file_seq) in &files.sequences {
        assert!(
            seq.is_some_and(|s| s >= 0) && file_seq.is_some_and(|s| s >= 0),
            "{:?}",
            files.sequences
        );
    }
    assert!(files.data_files.is_disjoint(&first_files));
    e.assert_same("FROM lake.c WHERE _hl_batch > 1", "expiry_changes");
}

#[test]
fn replace_all_leaves_one_snapshot() {
    let e = env();
    let p = e.publisher();
    e.conn
        .execute_batch("CREATE TABLE lake.c (_hl_batch BIGINT, v VARCHAR)")
        .unwrap();
    let mut removed = BTreeSet::new();
    for round in 1..=3 {
        e.conn
            .execute_batch(&format!(
                "INSERT INTO lake.c SELECT {round}, 'v' || range FROM range(10)"
            ))
            .unwrap();
        let mut plan = e.changes_plan("purged", "lake.c", round);
        plan.state_select = format!("FROM range({round})");
        plan.marker = round.to_string();
        p.publish_table(&e.conn, &plan).unwrap();
    }
    for table in ["purged", "purged_changes"] {
        removed.extend(hl_files(&e.files(table).referenced));
    }
    // What is left after a purge.
    e.conn
        .execute_batch("DELETE FROM lake.c WHERE _hl_batch = 2")
        .unwrap();
    let mut plan = e.changes_plan("purged", "lake.c", 3);
    plan.state_select = "FROM range(2)".to_owned();
    plan.marker = "4".to_owned();
    p.replace_all(&e.conn, &plan).unwrap();
    let state = assert_only_referenced(&e, "purged");
    let changes = assert_only_referenced(&e, "purged_changes");
    for f in state.referenced.iter().chain(&changes.referenced) {
        removed.remove(f);
    }
    for table in ["purged", "purged_changes"] {
        let stored = e.stored(&e.files(table).location);
        assert!(stored.is_disjoint(&removed), "old files left");
    }
    assert_eq!(e.rows("purged"), 2);
    e.assert_same("FROM lake.c", "purged_changes");
}

/// Past 32 manifests an append merges the old ones; nothing is lost.
#[test]
fn many_appends_merge_their_manifests() {
    let e = env();
    let p = e.publisher();
    e.conn
        .execute_batch("CREATE TABLE lake.c (_hl_batch BIGINT, v VARCHAR)")
        .unwrap();
    for batch in 0..40 {
        e.conn
            .execute_batch(&format!(
                "INSERT INTO lake.c SELECT {batch}, 'v' || range FROM range(3)"
            ))
            .unwrap();
        let out = p
            .publish_table(&e.conn, &e.changes_plan("many", "lake.c", batch))
            .unwrap();
        assert_eq!(out.changes, Step::Published { rows: 3 });
    }
    let files = e.files("many_changes");
    assert_eq!(files.data_files.len(), 40);
    e.assert_same("FROM lake.c", "many_changes");
}

/// The publish connection must not compete with the commit path for every
/// core and the whole memory limit: 2 threads, half the lake's limit, and
/// a spill directory.
#[test]
fn the_publish_connection_is_capped() {
    let lake = test_lake();
    drop(lake.conn());
    let conn = open_lake(&lake.cfg, Role::Publish).unwrap();
    let setting = |c: &Connection, name: &str| -> String {
        c.query_row(
            &format!("SELECT current_setting('{name}')::VARCHAR"),
            [],
            |r| r.get(0),
        )
        .unwrap()
    };
    assert_eq!(setting(&conn, "threads"), "2");
    assert_eq!(lake.cfg.memory_limit, "1GB");
    let reference = Connection::open_in_memory().unwrap();
    reference
        .execute_batch("SET memory_limit = '500MB'")
        .unwrap();
    assert_eq!(
        setting(&conn, "memory_limit"),
        setting(&reference, "memory_limit")
    );
    let temp = setting(&conn, "temp_directory");
    assert!(
        temp.starts_with(&std::env::temp_dir().display().to_string())
            && temp.contains("herdlake-publish-"),
        "{temp}"
    );
    // The commit role keeps the full limit.
    let commit = lake.conn();
    reference.execute_batch("SET memory_limit = '1GB'").unwrap();
    assert_eq!(
        setting(&commit, "memory_limit"),
        setting(&reference, "memory_limit")
    );
}

/// One request a [`Proxy`] saw.
struct Seen {
    method: String,
    path: String,
    headers: BTreeMap<String, String>,
    body: Vec<u8>,
}

/// Answer requests whose method, path and body hold `needle` with a 500
/// carrying `message`, instead of passing them on.
#[derive(Clone)]
struct Fault {
    needle: &'static str,
    message: String,
}

/// An HTTP proxy in front of the REST fixture that records every request
/// and can fail some.
struct Proxy {
    uri: String,
    seen: Arc<Mutex<Vec<Seen>>>,
    fault: Arc<Mutex<Option<Fault>>>,
}

fn proxy(upstream: &str) -> Proxy {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let proxy = Proxy {
        uri: format!("http://{}", listener.local_addr().unwrap()),
        seen: Arc::default(),
        fault: Arc::default(),
    };
    let (seen, fault) = (proxy.seen.clone(), proxy.fault.clone());
    let upstream = upstream.to_owned();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let (seen, fault) = (seen.clone(), fault.clone());
            let upstream = upstream.clone();
            std::thread::spawn(move || relay(stream.unwrap(), &upstream, &seen, &fault));
        }
    });
    proxy
}

/// Serves one request of one connection.
fn relay(
    mut stream: std::net::TcpStream,
    upstream: &str,
    seen: &Mutex<Vec<Seen>>,
    fault: &Mutex<Option<Fault>>,
) {
    let mut reader = BufReader::new(stream.try_clone().unwrap());
    let mut line = String::new();
    if reader.read_line(&mut line).unwrap() == 0 {
        return;
    }
    let mut parts = line.split_whitespace();
    let method = parts.next().unwrap().to_owned();
    let path = parts.next().unwrap().to_owned();
    let mut headers = BTreeMap::new();
    loop {
        let mut line = String::new();
        reader.read_line(&mut line).unwrap();
        let Some((name, value)) = line.trim_end().split_once(':') else {
            break;
        };
        headers.insert(name.to_ascii_lowercase(), value.trim().to_owned());
    }
    let length = headers
        .get("content-length")
        .map_or(0, |v| v.parse().unwrap());
    let mut body = vec![0; length];
    reader.read_exact(&mut body).unwrap();
    let text = format!("{method} {path} {}", String::from_utf8_lossy(&body));
    seen.lock().unwrap().push(Seen {
        method: method.clone(),
        path: path.clone(),
        headers,
        body: body.clone(),
    });
    let fault = fault.lock().unwrap().clone();
    let (status, answer) = match fault.filter(|f| text.contains(f.needle)) {
        Some(f) => {
            let answer = serde_json::json!({ "error": { "message": f.message } });
            (500, answer.to_string().into_bytes())
        }
        None => {
            let response = reqwest::blocking::Client::new()
                .request(method.parse().unwrap(), format!("{upstream}{path}"))
                .header("content-type", "application/json")
                .body(body)
                .send()
                .unwrap();
            let status = response.status().as_u16();
            (status, response.bytes().unwrap().to_vec())
        }
    };
    let head = format!(
        "HTTP/1.1 {status} x\r\ncontent-type: application/json\r\n\
         content-length: {}\r\nconnection: close\r\n\r\n",
        answer.len()
    );
    stream.write_all(head.as_bytes()).unwrap();
    if method != "HEAD" {
        stream.write_all(&answer).unwrap();
    }
}

#[test]
fn namespace_gets_the_configured_location() {
    let mut e = env();
    let location = format!("s3://{BUCKET}/loc-{}/", uuid());
    e.cfg.location = Some(location.clone());
    let out = e
        .publisher()
        .publish_table(&e.conn, &e.state_plan("located", "FROM range(3)", "1"))
        .unwrap();
    published(&out.state);
    let url = format!(
        "{}/v1/namespaces/{}{}",
        e.cfg.uri.as_deref().unwrap(),
        e.cfg.namespace_prefix,
        e.source
    );
    let namespace = reqwest::blocking::get(url).unwrap().text().unwrap();
    let namespace: Value = serde_json::from_str(&namespace).unwrap();
    assert_eq!(namespace["properties"]["location"], location.as_str());
    let table = e.files("located").location;
    let namespace = format!("{}{}", e.cfg.namespace_prefix, e.source);
    assert_eq!(table, format!("{location}{namespace}/located"));
    assert_eq!(e.rows("located"), 3);
}

#[test]
fn no_cleanup_keeps_every_file() {
    let mut e = env();
    e.cfg.cleanup = false;
    // With cleanup on, both would remove files right away.
    e.cfg.snapshot_retention_s = 0;
    let p = e.publisher().with_orphan_age(Duration::ZERO);
    e.conn
        .execute_batch("CREATE TABLE lake.c (_hl_batch BIGINT, v VARCHAR)")
        .unwrap();
    let mut stored: BTreeMap<&str, BTreeSet<String>> = BTreeMap::new();
    // The second round has no rows, neither as state nor as changes.
    for (round, rows) in [(1, 10), (2, 0), (3, 10)] {
        e.conn
            .execute_batch(&format!(
                "INSERT INTO lake.c SELECT {round}, 'v' || range FROM range({rows})"
            ))
            .unwrap();
        let mut plan = e.changes_plan("kept", "lake.c", round);
        plan.state_select = format!("FROM range({rows})");
        plan.marker = round.to_string();
        let out = p.publish_table(&e.conn, &plan).unwrap();
        assert_eq!(out.state, Step::Published { rows });
        let changes = if rows == 0 {
            Step::Skipped
        } else {
            Step::Published { rows }
        };
        assert_eq!(out.changes, changes);
        assert_eq!(out.cleanup_error, None);
        for table in ["kept", "kept_changes"] {
            let now = e.stored(&e.files(table).location);
            let before = stored.entry(table).or_default();
            assert!(before.is_subset(&now), "round {round}: {table} lost a file");
            *before = now;
        }
    }
    for (table, commits) in [("kept", 3), ("kept_changes", 2)] {
        let files = e.files(table);
        assert_eq!(files.snapshots, commits, "{table}");
        // The empty data file of the second round stayed.
        let data = stored[table].iter().filter(|f| f.ends_with(".parquet"));
        assert_eq!(data.count(), 3, "{table}");
    }
    let error = p
        .replace_all(&e.conn, &e.changes_plan("kept", "lake.c", 3))
        .unwrap_err()
        .to_string();
    assert_eq!(error, "cleanup is off for this catalog");
}

#[test]
fn errors_never_carry_credentials() {
    const SESSION: &str = "hl-test-session-token-9b2e";
    let signed = "s3://b/k?X-Amz-Credential=AKIA123&X-Amz-Signature=deadbeef";
    let message = format!("denied {TOKEN} local-secret at '{signed}' end");
    let clean = |text: &str| {
        for secret in [TOKEN, "local-secret", SESSION, "X-Amz-", "deadbeef"] {
            assert!(!text.contains(secret), "{text}");
        }
        assert!(text.contains("denied") && text.contains("end"), "{text}");
    };
    let fault = |needle, message: &str| {
        Some(Fault {
            needle,
            message: message.to_owned(),
        })
    };
    let mut e = env();
    let proxy = proxy(e.cfg.uri.as_deref().unwrap());
    e.cfg.uri = Some(proxy.uri.clone());
    e.cfg.snapshot_retention_s = 0;
    let p = e.publisher();
    p.publish_table(&e.conn, &e.state_plan("leaks", "FROM range(3)", "1"))
        .unwrap();

    // The commit succeeds, expiring the old snapshot fails.
    *proxy.fault.lock().unwrap() = fault("remove-snapshots", &message);
    let out = p
        .publish_table(&e.conn, &e.state_plan("leaks", "FROM range(4)", "2"))
        .unwrap();
    published(&out.state);
    clean(&out.cleanup_error.expect("the cleanup failed"));

    *proxy.fault.lock().unwrap() = fault("add-snapshot", &message);
    let out = p
        .publish_table(&e.conn, &e.state_plan("leaks", "FROM range(5)", "3"))
        .unwrap();
    let Step::Failed(text) = out.state else {
        panic!("{:?}", out.state);
    };
    clean(&text);

    // AWS quotes signed requests, session token included.
    *proxy.fault.lock().unwrap() = fault(
        "/v1/config",
        &format!("denied {SESSION} local-secret at '{signed}' end"),
    );
    e.cfg.auth = Some("sigv4".to_owned());
    e.cfg.token = None;
    e.cfg.signing_name = Some("glue".to_owned());
    e.cfg.signing_region = Some("us-east-1".to_owned());
    e.cfg.s3.as_mut().unwrap().session_token = Some(SESSION.to_owned());
    let error = Publisher::connect(&e.cfg, e.cfg.s3.as_ref().unwrap()).unwrap_err();
    clean(&format!("{error:#}"));

    // A location with a query string: nothing under it can be written.
    let mut e = env();
    e.cfg.location = Some(format!(
        "s3://{BUCKET}/q-{}/?X-Amz-Signature=deadbeef/",
        uuid()
    ));
    let out = e
        .publisher()
        .publish_table(&e.conn, &e.state_plan("query", "FROM range(3)", "1"))
        .unwrap();
    let text = format!("{out:?}");
    assert!(matches!(out.state, Step::Failed(_)), "{text}");
    for secret in [TOKEN, "local-secret", "X-Amz-", "deadbeef"] {
        assert!(!text.contains(secret), "{text}");
    }
}

#[test]
fn sigv4_signs_every_catalog_request() {
    let mut e = env();
    // The fixture checks no signature; the proxy shows what was sent.
    let proxy = proxy(e.cfg.uri.as_deref().unwrap());
    e.cfg.uri = Some(proxy.uri.clone());
    e.cfg.auth = Some("sigv4".to_owned());
    e.cfg.token = None;
    e.cfg.signing_name = Some("glue".to_owned());
    e.cfg.signing_region = Some("eu-west-1".to_owned());
    let out = e
        .publisher()
        .publish_table(&e.conn, &e.state_plan("signed", "FROM range(3)", "1"))
        .unwrap();
    published(&out.state);
    let seen = proxy.seen.lock().unwrap();
    assert!(seen.iter().any(|r| r.method == "POST"));
    for r in seen.iter() {
        let authorization = &r.headers["authorization"];
        assert!(
            authorization.starts_with("AWS4-HMAC-SHA256 Credential=local/")
                && authorization.contains("/eu-west-1/glue/aws4_request, "),
            "{} {}: {authorization}",
            r.method,
            r.path
        );
        let body: String = sha2::Sha256::digest(&r.body)
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect();
        assert_eq!(r.headers["x-amz-content-sha256"], body, "{}", r.path);
    }
}

/// The first SQL block of the README after `marker`.
fn readme_sql(marker: &str) -> String {
    let path = concat!(env!("CARGO_MANIFEST_DIR"), "/../../README.md");
    let text = std::fs::read_to_string(path).unwrap();
    let after = &text[text.find(marker).expect(marker)..];
    let start = after.find("```sql\n").unwrap() + "```sql\n".len();
    let end = after[start..].find("```").unwrap();
    after[start..start + end].to_owned()
}

/// A database with the PostgreSQL catalog tables, created with the SQL of
/// the README, and the roles made for it; all dropped at the end.
struct PgCatalogDb {
    db: Option<TestDb>,
    roles: Vec<String>,
}

impl PgCatalogDb {
    fn new(tables: bool) -> Self {
        let db = Self {
            db: Some(TestDb::new().unwrap()),
            roles: Vec::new(),
        };
        if tables {
            db.admin()
                .batch_execute(&readme_sql("<!-- pg-catalog-tables -->"))
                .unwrap();
        }
        db
    }

    fn url(&self) -> &str {
        &self.db.as_ref().unwrap().url
    }

    fn admin(&self) -> postgres::Client {
        postgres::Client::connect(self.url(), NoTls).unwrap()
    }

    /// The database's connection string as `user`.
    fn url_as(&self, user: &str, password: &str) -> String {
        let host = self.url().split_once('@').unwrap().1;
        format!("postgresql://{user}:{password}@{host}")
    }

    /// What the engine connects with: the tables are found on the
    /// `search_path`, as in the hosted runtime.
    fn engine_url(&self, url: &str) -> String {
        format!("{url}?options=-c%20search_path%3Diceberg")
    }

    /// A new login role and its password; `grant` gives it the catalog
    /// tables.
    fn role(&mut self, name: &str, grant: bool) -> (String, String) {
        let role = format!("hl_test_{name}_{}", uuid());
        let password = format!("hl-pg-secret-{}", uuid());
        let mut admin = self.admin();
        admin
            .batch_execute(&format!("CREATE ROLE {role} LOGIN PASSWORD '{password}'"))
            .unwrap();
        self.roles.push(role.clone());
        if grant {
            admin
                .batch_execute(&format!(
                    "GRANT USAGE ON SCHEMA iceberg TO {role};
                     GRANT SELECT, INSERT, UPDATE, DELETE
                       ON iceberg.iceberg_tables, iceberg.iceberg_namespace_properties TO {role};"
                ))
                .unwrap();
        }
        (role, password)
    }

    /// `metadata_location`, `previous_metadata_location` and `iceberg_type`
    /// of a table, as the superuser sees them.
    fn table_row(&self, catalog: &str, table: &str) -> (String, Option<String>, String) {
        let row = self
            .admin()
            .query_one(
                "SELECT metadata_location, previous_metadata_location, iceberg_type
                 FROM iceberg.iceberg_tables WHERE catalog_name = $1 AND table_name = $2",
                &[&catalog, &table],
            )
            .unwrap();
        (row.get(0), row.get(1), row.get(2))
    }
}

impl Drop for PgCatalogDb {
    fn drop(&mut self) {
        let Some(db) = self.db.take() else { return };
        let (base, _) = db.url.rsplit_once('/').unwrap();
        let admin_url = format!("{base}/postgres");
        // The roles' grants go with the database.
        drop(db);
        if self.roles.is_empty() {
            return;
        }
        let mut admin = postgres::Client::connect(&admin_url, NoTls).unwrap();
        for role in &self.roles {
            if let Err(e) = admin.batch_execute(&format!("DROP ROLE IF EXISTS {role}")) {
                eprintln!("could not drop role {role}: {e}");
            }
        }
    }
}

/// An environment publishing to the PostgreSQL catalog in `db` as the
/// superuser, under `catalog_name`.
fn pg_env(db: &PgCatalogDb, catalog_name: &str) -> Env {
    let mut e = env();
    e.cfg.catalog = "postgres".to_owned();
    e.cfg.uri = None;
    e.cfg.warehouse = None;
    e.cfg.token = None;
    e.cfg.connection = Some(db.engine_url(db.url()));
    e.cfg.catalog_name = Some(catalog_name.to_owned());
    e.cfg.location = Some(format!("s3://{BUCKET}/pg-{}/", uuid()));
    e
}

impl Env {
    fn namespace(&self) -> String {
        format!("{}{}", self.cfg.namespace_prefix, self.source)
    }

    /// The metadata files of a table, from the store.
    fn metadata_files(&self, table: &str) -> BTreeSet<String> {
        let location = format!(
            "{}{}/{table}/metadata",
            self.cfg.location.as_deref().unwrap(),
            self.namespace()
        );
        self.stored(&location)
            .into_iter()
            .filter(|f| f.ends_with(".metadata.json"))
            .collect()
    }
}

fn metadata_version(path: &str) -> u32 {
    basename(path).split('-').next().unwrap().parse().unwrap()
}

#[test]
fn pg_catalog_publishes_and_reads_back() {
    let db = PgCatalogDb::new(true);
    let e = pg_env(&db, "herdlake");
    let p = e.publisher();
    e.conn
        .execute_batch(&format!("CREATE TABLE lake.t AS {ROWS}"))
        .unwrap();
    let mut previous: Option<String> = None;
    for (i, change) in [
        "",
        "UPDATE lake.t SET name = 'new' WHERE id < 10; DELETE FROM lake.t WHERE id > 4000;",
    ]
    .into_iter()
    .enumerate()
    {
        e.conn.execute_batch(change).unwrap();
        let out = p
            .publish_table(
                &e.conn,
                &e.state_plan("current", "FROM lake.t", &i.to_string()),
            )
            .unwrap();
        published(&out.state);
        // PyIceberg's SqlCatalog reads the same rows.
        e.assert_same("FROM lake.t", "current");

        let (location, before, kind) = db.table_row("herdlake", "current");
        assert_eq!(kind, "TABLE");
        let dir = format!(
            "{}{}/current/metadata/",
            e.cfg.location.as_deref().unwrap(),
            e.namespace()
        );
        // Created at version 0, then one commit per round.
        assert!(location.starts_with(&dir), "{location}");
        assert_eq!(metadata_version(&location), i as u32 + 1);
        let before = before.unwrap();
        match &previous {
            Some(p) => assert_eq!(&before, p),
            None => assert_eq!(metadata_version(&before), 0),
        }
        assert!(e.metadata_files("current").contains(&location));
        previous = Some(location);
    }
    assert_eq!(e.files("current").location, {
        let l = e.cfg.location.as_deref().unwrap();
        format!("{l}{}/current", e.namespace())
    });
    let properties: Vec<(String, String)> = db
        .admin()
        .query(
            "SELECT property_key, property_value FROM iceberg.iceberg_namespace_properties
             WHERE catalog_name = 'herdlake' AND namespace = $1 ORDER BY property_key",
            &[&e.namespace()],
        )
        .unwrap()
        .iter()
        .map(|r| (r.get(0), r.get(1)))
        .collect();
    assert_eq!(
        properties,
        [
            ("exists".to_owned(), "true".to_owned()),
            ("location".to_owned(), e.cfg.location.clone().unwrap())
        ]
    );
}

#[test]
fn pg_catalog_evolves_the_schema_of_a_published_table() {
    let db = PgCatalogDb::new(true);
    let e = pg_env(&db, "herdlake");
    let lay = orders(&e);
    let conn = reader(&e);
    let p = e.publisher();
    published(&p.publish_table(&conn, &plan_of(&e, &conn)).unwrap().state);
    let (first, _, _) = db.table_row("herdlake", "orders");
    let before = e.schema("orders");
    // A column added at the source: the next pass commits a schema change
    // through the row swap of the PostgreSQL catalog.
    let t = table("orders", &[("note", "TEXT")], &["id"]);
    Catalog::new(&e.conn)
        .ensure_table(&e.source, &t, &|_| LakeType::Varchar)
        .unwrap();
    e.conn
        .execute_batch(&format!(
            "UPDATE {} SET note = 'note ' || id WHERE id % 2 = 0",
            lay.lake
        ))
        .unwrap();
    published(&p.publish_table(&conn, &plan_of(&e, &conn)).unwrap().state);
    let (now, previous, _) = db.table_row("herdlake", "orders");
    assert_eq!(previous.as_deref(), Some(first.as_str()));
    assert!(metadata_version(&now) > metadata_version(&first), "{now}");
    let after = e.schema("orders");
    for field in &before {
        assert!(after.contains(field), "{field:?} changed: {after:?}");
    }
    let note = after.iter().find(|(n, _, _)| n == "note").unwrap();
    assert_eq!(note.2, "string");
    assert!(before.iter().all(|(_, id, _)| *id != note.1));
    e.assert_same(
        &format!(
            "SELECT _hl_tenant, _hl_db, id, amount, name, payload, note, _hl_seq, \
             _hl_committed_at, _hl_mismatch FROM {}",
            lay.lake
        ),
        "orders",
    );
}

#[test]
fn pg_catalog_commit_conflict_retries() {
    let db = PgCatalogDb::new(true);
    let e = pg_env(&db, "herdlake");
    let mut p = e.publisher();
    let out = p
        .publish_table(&e.conn, &e.state_plan("race", "FROM range(10)", "1"))
        .unwrap();
    published(&out.state);
    // Another writer moves the row on: back to the file before.
    let other = "UPDATE iceberg.iceberg_tables
         SET metadata_location = previous_metadata_location,
             previous_metadata_location = metadata_location
         WHERE catalog_name = 'herdlake' AND table_name = 'race'";
    // Before the commit loads the table (its requirements fail), and after
    // it wrote its metadata file (its swap updates no row).
    for (round, swap) in [(2, false), (3, true)] {
        let files = e.metadata_files("race");
        let loaded = db.table_row("herdlake", "race");
        let fired = Arc::new(AtomicBool::new(false));
        let hook = {
            let (fired, url) = (fired.clone(), db.url().to_owned());
            Box::new(move |table: &str| {
                if table == "race" && !fired.swap(true, Ordering::SeqCst) {
                    let mut c = postgres::Client::connect(&url, NoTls)?;
                    assert_eq!(c.execute(other, &[])?, 1);
                }
                Ok(())
            })
        };
        if swap {
            p.set_before_swap(Some(hook)).unwrap();
        } else {
            p.set_before_commit(Some(hook));
        }
        let rows = round * 10;
        let plan = e.state_plan("race", &format!("FROM range({rows})"), &round.to_string());
        let out = p.publish_table(&e.conn, &plan).unwrap();
        assert!(fired.load(Ordering::SeqCst));
        let Step::Failed(text) = &out.state else {
            panic!("the stale commit went through: {out:?}");
        };
        assert!(text.contains("409"), "{text}");
        // The other writer's row stays, and no file of the failed commit.
        let (theirs, was, _) = db.table_row("herdlake", "race");
        assert_eq!(Some(&theirs), loaded.1.as_ref());
        assert_eq!(was, Some(loaded.0));
        assert_eq!(e.metadata_files("race"), files);

        p.set_before_commit(None);
        p.set_before_swap(None).unwrap();
        // The next pass starts again from the other writer's state.
        let out = p.publish_table(&e.conn, &plan).unwrap();
        assert_eq!(out.state, Step::Published { rows });
        let (now, before, _) = db.table_row("herdlake", "race");
        assert_eq!(before.as_deref(), Some(theirs.as_str()));
        assert_eq!(metadata_version(&now), metadata_version(&theirs) + 1);
        assert_eq!(e.rows("race"), rows as i64);
    }
}

#[test]
fn pg_catalog_keeps_ten_metadata_files() {
    for cleanup in [true, false] {
        let db = PgCatalogDb::new(true);
        let mut e = pg_env(&db, "herdlake");
        e.cfg.cleanup = cleanup;
        let p = e.publisher();
        for round in 1..=13u32 {
            let plan = e.state_plan("kept", &format!("FROM range({round})"), &round.to_string());
            let out = p.publish_table(&e.conn, &plan).unwrap();
            assert_eq!(out.state, Step::Published { rows: round.into() });
            assert_eq!(out.cleanup_error, None);
        }
        let files = e.metadata_files("kept");
        let versions: BTreeSet<u32> = files.iter().map(|f| metadata_version(f)).collect();
        let (current, ..) = db.table_row("herdlake", "kept");
        assert!(files.contains(&current), "{current} is gone");
        // The creation wrote version 0, each round one more.
        assert_eq!(metadata_version(&current), 13);
        if cleanup {
            assert_eq!(files.len(), 10, "{files:?}");
            assert_eq!(versions, (4..=13).collect());
        } else {
            assert_eq!(files.len(), 14, "{files:?}");
            assert_eq!(versions, (0..=13).collect());
        }
        assert_eq!(e.rows("kept"), 13);
    }
}

#[test]
fn pg_catalog_missing_tables_is_a_clear_error() {
    let mut db = PgCatalogDb::new(false);
    let (role, password) = db.role("missing", false);
    let mut e = pg_env(&db, &role);
    e.cfg.connection = Some(db.engine_url(&db.url_as(&role, &password)));
    let error = Publisher::connect(&e.cfg, e.cfg.s3.as_ref().unwrap()).unwrap_err();
    let text = format!("{error:#}");
    eprintln!("without the tables: {text}");
    assert!(text.contains("iceberg_tables"), "{text}");
    assert!(!text.contains(&password), "{text}");
}

#[test]
fn rls_hides_other_catalogs() {
    // The tables' owner runs the README SQL: an ordinary role, as in the
    // hosted runtime, that reads every catalog.
    let mut db = PgCatalogDb::new(false);
    let (owner, owner_password) = db.role("owner", false);
    let name = db.url().rsplit_once('/').unwrap().1.to_owned();
    db.admin()
        .batch_execute(&format!("GRANT CREATE ON DATABASE {name} TO {owner}"))
        .unwrap();
    let mut as_owner =
        postgres::Client::connect(&db.url_as(&owner, &owner_password), NoTls).unwrap();
    as_owner
        .batch_execute(&readme_sql("<!-- pg-catalog-tables -->"))
        .unwrap();
    as_owner
        .batch_execute(&readme_sql("<!-- pg-catalog-rls -->"))
        .unwrap();
    let (a, a_password) = db.role("a", true);
    let (b, b_password) = db.role("b", true);

    // A and B each publish to their own catalog.
    let mut e = pg_env(&db, &a);
    e.cfg.connection = Some(db.engine_url(&db.url_as(&a, &a_password)));
    let out = e
        .publisher()
        .publish_table(&e.conn, &e.state_plan("mine", "FROM range(5)", "1"))
        .unwrap();
    published(&out.state);
    let mut b_cfg = e.cfg.clone();
    b_cfg.connection = Some(db.engine_url(&db.url_as(&b, &b_password)));
    b_cfg.catalog_name = Some(b.clone());
    b_cfg.location = Some(format!("s3://{BUCKET}/pg-{}/", uuid()));
    let out = Publisher::connect(&b_cfg, b_cfg.s3.as_ref().unwrap())
        .unwrap()
        .publish_table(&e.conn, &e.state_plan("yours", "FROM range(3)", "1"))
        .unwrap();
    published(&out.state);
    // A reads its own table through RLS.
    assert_eq!(e.rows("mine"), 5);
    let (location, ..) = db.table_row(&a, "mine");

    let catalogs = |c: &mut postgres::Client, table: &str| -> BTreeSet<String> {
        c.query(
            &format!("SELECT DISTINCT catalog_name FROM iceberg.{table}"),
            &[],
        )
        .unwrap()
        .iter()
        .map(|r| r.get(0))
        .collect()
    };
    let mut as_a = postgres::Client::connect(&db.url_as(&a, &a_password), NoTls).unwrap();
    let mut as_b = postgres::Client::connect(&db.url_as(&b, &b_password), NoTls).unwrap();
    for table in ["iceberg_tables", "iceberg_namespace_properties"] {
        assert_eq!(
            catalogs(&mut as_a, table),
            BTreeSet::from([a.clone()]),
            "{table}"
        );
        assert_eq!(
            catalogs(&mut as_b, table),
            BTreeSet::from([b.clone()]),
            "{table}"
        );
        // The owner is not bound by the policies.
        assert_eq!(
            catalogs(&mut as_owner, table),
            BTreeSet::from([a.clone(), b.clone()]),
            "{table}"
        );
        let changed = as_b
            .execute(
                &format!("UPDATE iceberg.{table} SET catalog_name = $1 WHERE catalog_name = $2"),
                &[&b, &a],
            )
            .unwrap();
        assert_eq!(changed, 0, "{table}");
        let deleted = as_b
            .execute(
                &format!("DELETE FROM iceberg.{table} WHERE catalog_name = $1"),
                &[&a],
            )
            .unwrap();
        assert_eq!(deleted, 0, "{table}");
    }
    let forged = as_b.execute(
        "INSERT INTO iceberg.iceberg_tables (catalog_name, table_namespace, table_name)
         VALUES ($1, 'x', 'y')",
        &[&a],
    );
    assert!(forged.is_err());
    // Nor can B move its own rows into A's catalog.
    let moved = as_b.execute("UPDATE iceberg.iceberg_tables SET catalog_name = $1", &[&a]);
    assert!(moved.is_err());

    // B's engine claiming A's catalog fails, and A's table stays.
    let mut cfg = e.cfg.clone();
    cfg.connection = b_cfg.connection.clone();
    let b_publisher = Publisher::connect(&cfg, cfg.s3.as_ref().unwrap()).unwrap();
    let plan = e.state_plan("mine", "FROM range(7)", "2");
    match b_publisher.publish_table(&e.conn, &plan) {
        Err(error) => eprintln!("B as A: {error:#}"),
        Ok(out) => assert!(matches!(out.state, Step::Failed(_)), "{out:?}"),
    }
    assert_eq!(db.table_row(&a, "mine").0, location);
    assert_eq!(e.rows("mine"), 5);
    let tables: Vec<(String, String)> = as_owner
        .query(
            "SELECT catalog_name, table_name FROM iceberg.iceberg_tables ORDER BY 1, 2",
            &[],
        )
        .unwrap()
        .iter()
        .map(|r| (r.get(0), r.get(1)))
        .collect();
    let mut expected = vec![
        (a.clone(), "mine".to_owned()),
        (a.clone(), "mine_changes".to_owned()),
        (b.clone(), "yours".to_owned()),
        (b.clone(), "yours_changes".to_owned()),
    ];
    expected.sort();
    assert_eq!(tables, expected);
}
