//! Shared helpers for the validation programs: lake access, throwaway
//! catalog databases and row-by-row comparison.

pub mod commit;
pub mod iceberg;
pub mod query;

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result};
use duckdb::Connection;
use postgres::NoTls;

/// Sets the flag when dropped. Created before the main loop of a test
/// whose background threads run until the flag is set: when the main
/// thread panics, `std::thread::scope` waits for those threads before it
/// passes the panic on, and without the guard they would run for ever.
pub struct StopOnDrop<'a>(pub &'a AtomicBool);

impl Drop for StopOnDrop<'_> {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Relaxed);
    }
}

/// Shared local PostgreSQL server. Override with `HERDLAKE_TEST_PG`.
const DEFAULT_PG: &str = "postgresql://postgres:postgres@127.0.0.1:34321";

#[derive(Debug, Clone)]
pub struct S3Config {
    pub endpoint: String,
    pub key: String,
    pub secret: String,
    pub region: String,
    pub url_style: String,
    pub use_ssl: bool,
}

impl S3Config {
    /// The object store from `compose.yml`.
    pub fn local() -> Self {
        Self {
            endpoint: "127.0.0.1:34900".into(),
            key: "local".into(),
            secret: "local-secret".into(),
            region: "us-east-1".into(),
            url_style: "path".into(),
            use_ssl: false,
        }
    }
}

#[derive(Debug, Clone)]
pub struct LakeConfig {
    pub pg_url: String,
    pub data_path: String,
    pub s3: Option<S3Config>,
    pub inline_limit: u32,
}

pub fn sql_str(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

/// Opens an in-memory DuckDB and attaches the DuckLake catalog as `lake`.
pub fn open_lake(cfg: &LakeConfig) -> Result<Connection> {
    let conn = Connection::open_in_memory()?;
    attach_lake(&conn, cfg, false)?;
    Ok(conn)
}

pub(crate) fn attach_lake(conn: &Connection, cfg: &LakeConfig, read_only: bool) -> Result<()> {
    conn.execute_batch(
        "INSTALL ducklake; LOAD ducklake; INSTALL postgres; LOAD postgres;
         INSTALL httpfs; LOAD httpfs;",
    )
    .context("loading extensions")?;
    if let Some(s3) = &cfg.s3 {
        conn.execute_batch(&format!(
            "CREATE SECRET lake_s3 (TYPE s3, KEY_ID {}, SECRET {}, REGION {}, ENDPOINT {}, URL_STYLE {}, USE_SSL {});",
            sql_str(&s3.key),
            sql_str(&s3.secret),
            sql_str(&s3.region),
            sql_str(&s3.endpoint),
            sql_str(&s3.url_style),
            s3.use_ssl,
        ))
        .context("creating the S3 secret")?;
    }
    conn.execute_batch(&format!(
        "ATTACH {} AS lake (DATA_PATH {}, DATA_INLINING_ROW_LIMIT {}{});",
        sql_str(&format!("ducklake:postgres:{}", cfg.pg_url)),
        sql_str(&cfg.data_path),
        cfg.inline_limit,
        if read_only { ", READ_ONLY" } else { "" },
    ))
    .context("attaching the lake")
}

/// A catalog database that is dropped when the value goes out of scope.
pub struct TestDb {
    pub url: String,
    admin_url: String,
    name: String,
}

impl TestDb {
    pub fn new() -> Result<Self> {
        static NEXT: AtomicU32 = AtomicU32::new(0);
        let base = std::env::var("HERDLAKE_TEST_PG").unwrap_or_else(|_| DEFAULT_PG.to_owned());
        let name = format!(
            "herdlake_test_{}_{}_{}",
            SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis(),
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed),
        );
        let admin_url = format!("{base}/postgres");
        let mut admin = postgres::Client::connect(&admin_url, NoTls)?;
        admin.batch_execute(&format!("CREATE DATABASE {name}"))?;
        let db = Self {
            url: format!("{base}/{name}"),
            admin_url,
            name,
        };
        // The shared server runs with synchronous_commit off, which would
        // make commit latencies look better than a durable setup.
        admin.batch_execute(&format!(
            "ALTER DATABASE {} SET synchronous_commit = on",
            db.name
        ))?;
        Ok(db)
    }
}

impl Drop for TestDb {
    fn drop(&mut self) {
        let dropped = postgres::Client::connect(&self.admin_url, NoTls).and_then(|mut c| {
            c.batch_execute(&format!(
                "DROP DATABASE IF EXISTS {} WITH (FORCE)",
                self.name
            ))
        });
        if let Err(e) = dropped {
            eprintln!("could not drop {}: {e}", self.name);
        }
    }
}

fn row_counts(conn: &Connection, sql: &str) -> Result<BTreeMap<String, i64>> {
    let mut stmt = conn.prepare(sql)?;
    let mut rows = stmt.query([])?;
    let columns = rows.as_ref().context("statement is gone")?.column_count();
    let mut counts = BTreeMap::new();
    while let Some(row) = rows.next()? {
        let values = (0..columns)
            .map(|i| row.get::<_, duckdb::types::Value>(i))
            .collect::<Result<Vec<_>, _>>()?;
        *counts.entry(format!("{values:?}")).or_insert(0) += 1;
    }
    Ok(counts)
}

/// Compares two result sets as multisets of rows, including value types.
/// Returns one line per differing row; empty means identical.
pub fn diff_rows(a: &Connection, a_sql: &str, b: &Connection, b_sql: &str) -> Result<Vec<String>> {
    let mut delta = row_counts(a, a_sql)?;
    for (row, n) in row_counts(b, b_sql)? {
        *delta.entry(row).or_insert(0) -= n;
    }
    let (mut left, mut right) = (Vec::new(), Vec::new());
    for (row, n) in delta {
        let side = if n > 0 { &mut left } else { &mut right };
        side.extend(std::iter::repeat_n(row, n.unsigned_abs() as usize));
    }
    Ok((0..left.len().max(right.len()))
        .map(|i| {
            let side = |v: &[String]| v.get(i).cloned().unwrap_or_else(|| "(none)".to_owned());
            format!("a: {} | b: {}", side(&left), side(&right))
        })
        .collect())
}
