//! The Iceberg side of the publish tests: an `[iceberg]` section for the
//! REST fixture (127.0.0.1:34902) and the SeaweedFS store (127.0.0.1:34900)
//! of `validation/compose.yml`, and PyIceberg reads of what `serve` or
//! `herdlake publish` committed.

use std::collections::{BTreeSet, HashSet};
use std::path::Path;
use std::process::Command;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use duckdb::Connection;
use herdlake_core::config::Config;
use herdlake_lake::{Catalog, Role, open_lake};

use super::Row;

pub const ICEBERG_URI: &str = "http://127.0.0.1:34902";
pub const ICEBERG_TOKEN: &str = "hl-test-catalog-token-5f1c";
const S3_SECRET: &str = "local-secret";

/// A namespace prefix no other test uses.
pub fn unique_prefix() -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    format!("hltest_{}_{nanos}_", std::process::id())
}

/// `[iceberg]` and `[iceberg.s3]` for the fixture, at `uri`.
pub fn iceberg_section(uri: &str, prefix: &str) -> String {
    format!(
        "[iceberg]\nuri = {uri:?}\nwarehouse = \"herdlake\"\ntoken = {ICEBERG_TOKEN:?}\n\
         namespace_prefix = {prefix:?}\ninterval_s = 60\n\n\
         [iceberg.s3]\nkey_id = \"local\"\nsecret = {S3_SECRET:?}\nendpoint = \"127.0.0.1:34900\"\n\
         region = \"us-east-1\"\nurl_style = \"path\"\nuse_ssl = false\n\n"
    )
}

/// Texts that must never appear in a log or an output.
pub fn secrets() -> [&'static str; 2] {
    [ICEBERG_TOKEN, S3_SECRET]
}

fn uv() -> String {
    std::env::var("UV").unwrap_or_else(|_| {
        let home = std::env::var("HOME").unwrap_or_default();
        let local = format!("{home}/.local/bin/uv");
        if Path::new(&local).exists() {
            local
        } else {
            "uv".to_owned()
        }
    })
}

/// PyIceberg reads of the tables under one namespace prefix.
pub struct Iceberg {
    pub prefix: String,
    pub dir: std::path::PathBuf,
}

impl Iceberg {
    /// `dir` holds the dumps.
    pub fn new(prefix: &str, dir: &Path) -> Self {
        let me = Self {
            prefix: prefix.to_owned(),
            dir: dir.to_owned(),
        };
        // The first `uv run` resolves PyIceberg; keep that out of the
        // timed waits.
        let out = Command::new(uv())
            .args([
                "run",
                "--no-project",
                "--quiet",
                "--with",
                "pyiceberg[pyarrow]",
                "python",
                "-c",
                "import pyiceberg",
            ])
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "uv: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        me
    }

    /// Dumps `<prefix><source>.<table>` to a Parquet file: the path and the
    /// number of delete files; `None` when the table cannot be read (not
    /// created yet).
    pub fn dump(&self, source: &str, table: &str) -> Option<(String, i64)> {
        let path = self
            .dir
            .join(format!(
                "dump-{table}-{}.parquet",
                SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap()
                    .as_nanos()
            ))
            .display()
            .to_string();
        let out = self.script(&["dump", &format!("{}{source}.{table}", self.prefix), &path]);
        if !out.status.success() {
            return None;
        }
        let summary: serde_json::Value =
            serde_json::from_str(String::from_utf8_lossy(&out.stdout).trim()).unwrap();
        Some((path, summary["delete_files"].as_i64().unwrap()))
    }

    /// Runs `iceberg_check.py` with `args`.
    fn script(&self, args: &[&str]) -> std::process::Output {
        Command::new(uv())
            .args([
                "run",
                "--no-project",
                "--quiet",
                "--with",
                "pyiceberg[pyarrow]",
                "python",
                "-I",
                concat!(
                    env!("CARGO_MANIFEST_DIR"),
                    "/../herdlake-lake/tests/iceberg_check.py"
                ),
            ])
            .args(args)
            .envs([
                ("ICEBERG_URI", ICEBERG_URI),
                ("ICEBERG_WAREHOUSE", "herdlake"),
                ("ICEBERG_TOKEN", ICEBERG_TOKEN),
                ("S3_ENDPOINT", "http://127.0.0.1:34900"),
                ("S3_KEY", "local"),
                ("S3_SECRET", S3_SECRET),
                ("S3_REGION", "us-east-1"),
            ])
            .output()
            .unwrap()
    }

    /// The location and the number of snapshots of
    /// `<prefix><source>.<table>`; `None` when it cannot be read.
    pub fn location_and_snapshots(&self, source: &str, table: &str) -> Option<(String, i64)> {
        let out = self.script(&["files", &format!("{}{source}.{table}", self.prefix)]);
        if !out.status.success() {
            return None;
        }
        let v: serde_json::Value =
            serde_json::from_str(String::from_utf8_lossy(&out.stdout).trim()).unwrap();
        Some((
            v["location"].as_str().unwrap().to_owned(),
            v["snapshots"].as_i64().unwrap(),
        ))
    }

    /// The published current state of `items`, sorted, and the number of
    /// delete files.
    pub fn state_rows(&self, source: &str) -> Option<(Vec<Row>, i64)> {
        let (path, deletes) = self.dump(source, "items")?;
        let conn = Connection::open_in_memory().unwrap();
        let mut st = conn
            .prepare(&format!(
                "SELECT _hl_db, id, v, n FROM '{path}' ORDER BY 1, 2"
            ))
            .unwrap();
        let rows = st
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        Some((rows, deletes))
    }

    /// The published change log of `items` as sorted
    /// `db seq batch op pk` keys, and the number of delete files.
    pub fn change_keys(&self, source: &str) -> Option<(Vec<String>, i64)> {
        let (path, deletes) = self.dump(source, "items_changes")?;
        let conn = Connection::open_in_memory().unwrap();
        Some((log_keys(&conn, &format!("'{path}'")), deletes))
    }
}

/// A DuckDB connection that reads the fixture's store.
pub fn store_conn() -> Connection {
    let c = Connection::open_in_memory().unwrap();
    c.execute_batch(&format!(
        "INSTALL httpfs; LOAD httpfs;
         CREATE SECRET (TYPE s3, KEY_ID 'local', SECRET '{S3_SECRET}', REGION 'us-east-1',
           ENDPOINT '127.0.0.1:34900', URL_STYLE 'path', USE_SSL false);"
    ))
    .unwrap();
    c
}

/// Every object under `location` in the fixture's store, with its bytes.
pub fn stored_objects(location: &str) -> Vec<(String, Vec<u8>)> {
    let c = store_conn();
    let mut st = c
        .prepare(&format!(
            "SELECT filename, content FROM read_blob('{}/**')",
            location.trim_end_matches('/')
        ))
        .unwrap();
    st.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

fn log_keys(conn: &Connection, from: &str) -> Vec<String> {
    let mut st = conn
        .prepare(&format!(
            "SELECT _hl_db || ' ' || _hl_seq || ' ' || _hl_batch || ' ' || op || ' ' || coalesce(pk, '') \
             FROM {from} ORDER BY 1"
        ))
        .unwrap();
    st.query_map([], |r| r.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

/// The folded change log of `items` in the lake, as [`Iceberg::change_keys`]
/// gives it.
pub fn lake_change_keys(cfg: &Config, source: &str) -> Vec<String> {
    let conn = open_lake(&cfg.lake, Role::Commit).unwrap();
    let Some(layout) = Catalog::new(&conn).layout(source, "items").unwrap() else {
        return Vec::new();
    };
    log_keys(&conn, &layout.log)
}

/// Waits until PyIceberg reads exactly `source()` as the current state of
/// `items` and exactly the lake's change log as its change table, both
/// without delete files. Fails with the difference after `timeout`.
pub fn wait_published(
    what: &str,
    ice: &Iceberg,
    cfg: &Config,
    source_name: &str,
    timeout: Duration,
    mut source: impl FnMut() -> Vec<Row>,
) {
    let start = Instant::now();
    loop {
        let expected = source();
        let state = ice.state_rows(source_name);
        let lake_log = lake_change_keys(cfg, source_name);
        let changes = ice.change_keys(source_name);
        let state_ok = matches!(&state, Some((rows, 0)) if *rows == expected);
        let changes_ok = matches!(&changes, Some((keys, 0)) if *keys == lake_log);
        if state_ok && changes_ok {
            return;
        }
        if start.elapsed() >= timeout {
            let describe_state = match &state {
                None => "not readable".to_owned(),
                Some((rows, deletes)) => {
                    let missing: Vec<&Row> = expected
                        .iter()
                        .filter(|r| !rows.contains(r))
                        .take(5)
                        .collect();
                    let extra: Vec<&Row> = rows
                        .iter()
                        .filter(|r| !expected.contains(r))
                        .take(5)
                        .collect();
                    format!(
                        "{} rows vs {} in the source, {deletes} delete files, missing {missing:?}, extra {extra:?}",
                        rows.len(),
                        expected.len()
                    )
                }
            };
            let describe_changes = match &changes {
                None => "not readable".to_owned(),
                Some((keys, deletes)) => {
                    let mut dups = keys.clone();
                    dups.dedup();
                    // Missing batches above the published ones were not
                    // published yet; those below never will be.
                    let batch = |k: &String| -> i64 {
                        k.split(' ').nth(2).and_then(|b| b.parse().ok()).unwrap()
                    };
                    let published: HashSet<&String> = keys.iter().collect();
                    let missing: BTreeSet<i64> = lake_log
                        .iter()
                        .filter(|k| !published.contains(k))
                        .map(batch)
                        .collect();
                    let examples: Vec<&String> = lake_log
                        .iter()
                        .filter(|k| !published.contains(k))
                        .take(5)
                        .collect();
                    format!(
                        "{} rows ({} distinct) vs {} in the lake, {deletes} delete files, \
                         published up to batch {:?}, missing batches {missing:?}, \
                         for example {examples:?}",
                        keys.len(),
                        dups.len(),
                        lake_log.len(),
                        keys.iter().map(batch).max()
                    )
                }
            };
            panic!(
                "{what}: Iceberg does not match after {timeout:?}: state {describe_state}; changes {describe_changes}"
            );
        }
        std::thread::sleep(Duration::from_millis(300));
    }
}
