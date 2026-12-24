//! V7: how long a flush of inlined rows takes on a remote object store,
//! whether more threads upload partition files in parallel, and how many
//! files a large table keeps per partition when only the delete ratio rule
//! rewrites it.
//!
//! cargo run --release -p herdlake-validation --bin v7_flush -- r2
//! cargo run --release -p herdlake-validation --bin v7_flush -- local [rounds]
//!
//! `r2` writes under `s3://herdlake-test-lake/p2-flush-<pid>/`. The lake
//! files are deleted at the end through DuckLake; the five latency probes
//! `probe-<i>.parquet` stay (DuckDB cannot delete objects) and are removed
//! with any S3 client. Credentials come from the environment and are never
//! printed.

use std::time::Instant;

use anyhow::{Context, Result, bail, ensure};
use duckdb::Connection;
use herdlake_core::config::{LakeSection, MaintenanceSection, S3Section};
use herdlake_core::{Column, LakeType, Table};
use herdlake_lake::{Catalog, Maintenance, Role, TableLayout, open_lake};
use herdlake_validation::TestDb;
use herdlake_validation::commit::ms;

const BUCKET: &str = "herdlake-test-lake";
const ROWS: i64 = 1_000_000;
const BUCKETS: u32 = 16;
const TENANTS: i64 = 1000;
const FLUSH_ROWS: i64 = 50_000;

fn r2_lake(catalog: &str, prefix: &str) -> Result<LakeSection> {
    let var = |k: &str| std::env::var(k).with_context(|| format!("{k} is not set"));
    let bucket = var("R2_BUCKET")?;
    ensure!(bucket == BUCKET, "refusing to write to bucket {bucket}");
    Ok(LakeSection {
        catalog: catalog.to_owned(),
        data_path: format!("s3://{bucket}/{prefix}"),
        memory_limit: "1GB".into(),
        inlining_row_limit: Some(100_000),
        catalog_max_connections: None,
        s3: Some(S3Section {
            session_token: None,
            key_id: var("R2_ACCESS_KEY_ID")?,
            secret: var("R2_SECRET_ACCESS_KEY")?,
            endpoint: Some(
                var("R2_ENDPOINT")?
                    .trim_start_matches("https://")
                    .trim_end_matches('/')
                    .to_owned(),
            ),
            region: "auto".into(),
            url_style: "path".into(),
            use_ssl: true,
        }),
    })
}

fn create(conn: &Connection) -> Result<TableLayout> {
    let t = Table {
        name: "t".into(),
        columns: ["id", "v"]
            .map(|n| Column {
                name: n.into(),
                declared_type: if n == "id" { "INTEGER" } else { "TEXT" }.into(),
                default_sql: None,
            })
            .to_vec(),
        pk: vec!["id".into()],
        rowid_pk: false,
        unique: Vec::new(),
        rowid_alias: None,
    };
    let lay = Catalog::new(conn).ensure_table("p2", &t, &|c| {
        if c == "id" {
            LakeType::BigInt
        } else {
            LakeType::Varchar
        }
    })?;
    conn.execute_batch(&format!(
        "ALTER TABLE {} SET PARTITIONED BY (bucket({BUCKETS}, _hl_tenant))",
        lay.lake
    ))?;
    Ok(lay)
}

fn insert(conn: &Connection, lay: &TableLayout, from: i64, to: i64, tag: &str) -> Result<()> {
    conn.execute_batch(&format!(
        "INSERT INTO {} (_hl_tenant, _hl_db, _hl_pk, id, v, _hl_seq) \
         SELECT 't' || (i % {TENANTS}), 'db' || (i % {TENANTS}), i::VARCHAR, i, '{tag}' || repeat('x', 40), 1 \
         FROM range({from}, {to}) r(i)",
        lay.lake
    ))?;
    Ok(())
}

fn max_file_id(pg: &mut postgres::Client) -> Result<i64> {
    Ok(pg
        .query_one(
            "SELECT coalesce(max(data_file_id), 0) FROM ducklake_data_file",
            &[],
        )?
        .get(0))
}

/// Base names of the data files added after `after`.
fn new_files(pg: &mut postgres::Client, after: i64) -> Result<Vec<String>> {
    Ok(pg
        .query(
            "SELECT path FROM ducklake_data_file WHERE data_file_id > $1",
            &[&after],
        )?
        .iter()
        .map(|r| {
            let p: String = r.get(0);
            p.rsplit('/').next().unwrap_or_default().to_owned()
        })
        .collect())
}

/// Seconds between the first and the last Last-Modified of `names` in the
/// store (whole seconds, as the store reports them).
fn upload_spread(conn: &Connection, prefix: &str, names: &[String]) -> Result<(usize, i64)> {
    let mut stmt = conn.prepare(&format!(
        "SELECT filename, epoch(last_modified)::BIGINT FROM read_blob('{prefix}**/*.parquet')"
    ))?;
    let all: Vec<(String, i64)> = stmt
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
        .collect::<Result<_, _>>()?;
    let times: Vec<i64> = all
        .iter()
        .filter(|(f, _)| names.iter().any(|n| f.ends_with(n.as_str())))
        .map(|(_, t)| *t)
        .collect();
    let spread = times.iter().max().unwrap_or(&0) - times.iter().min().unwrap_or(&0);
    Ok((times.len(), spread))
}

fn r2() -> Result<()> {
    let db = TestDb::new()?;
    let prefix = format!("p2-flush-{}/", std::process::id());
    let cfg = r2_lake(&db.url, &prefix)?;
    let root = format!("s3://{BUCKET}/{prefix}");
    let conn = open_lake(&cfg, Role::Background)?;
    let lay = create(&conn)?;
    let mut pg = postgres::Client::connect(&db.url, postgres::NoTls)?;

    let start = Instant::now();
    insert(&conn, &lay, 0, ROWS, "a")?;
    println!(
        "prefill {ROWS} rows into {BUCKETS} buckets (threads 4, direct Parquet): {:.0} ms",
        ms(start)
    );
    // One small object per PUT, sequentially: the latency a flush would
    // pay per partition file if it uploaded them one after another.
    let mut puts = Vec::new();
    for i in 0..5 {
        let start = Instant::now();
        conn.execute_batch(&format!(
            "COPY (SELECT 1 AS x) TO '{root}probe-{i}.parquet' (FORMAT parquet)"
        ))?;
        puts.push(ms(start));
    }
    println!("single small PUT: {puts:.0?} ms");
    let mut next = ROWS;
    for threads in [1, 4, 16, 16, 4, 1] {
        conn.execute_batch(&format!("SET threads = {threads}"))?;
        insert(&conn, &lay, next, next + FLUSH_ROWS, "b")?;
        next += FLUSH_ROWS;
        let before = max_file_id(&mut pg)?;
        let start = Instant::now();
        conn.execute_batch(
            "CALL ducklake_flush_inlined_data('lake', schema_name => 'p2', table_name => 't')",
        )?;
        let took = ms(start);
        let files = new_files(&mut pg, before)?;
        let (seen, spread) = upload_spread(&conn, &root, &files)?;
        println!(
            "threads {threads:>2}: flush of {FLUSH_ROWS} inlined rows {took:.0} ms, {} new files ({seen} found in the store), Last-Modified spread {spread} s",
            files.len()
        );
    }

    // Scattered deletes (10% of the rows of every file), then the rewrite
    // the maintenance thread does for a crowded small table: every file
    // with a deleted row, which here is the whole table.
    conn.execute_batch("SET threads = 4")?;
    conn.execute_batch(&format!("DELETE FROM {} WHERE id % 10 = 3", lay.lake))?;
    conn.execute_batch(
        "CALL ducklake_flush_inlined_data('lake', schema_name => 'p2', table_name => 't')",
    )?;
    let before = max_file_id(&mut pg)?;
    let start = Instant::now();
    conn.execute_batch(
        "CALL ducklake_rewrite_data_files('lake', 't', schema => 'p2', delete_threshold => 1e-9)",
    )?;
    println!(
        "whole-table rewrite of {} rows (threads 4): {:.0} ms, {} new files",
        next,
        ms(start),
        new_files(&mut pg, before)?.len()
    );

    // Leave nothing behind under the prefix: drop the tables, expire
    // every snapshot and let DuckLake delete the files.
    conn.execute_batch(
        "DROP SCHEMA lake.p2 CASCADE; DROP SCHEMA lake._hl_p2 CASCADE;
         CALL ducklake_expire_snapshots('lake', older_than => now()::TIMESTAMP + INTERVAL 1 MINUTE);
         CALL ducklake_cleanup_old_files('lake', cleanup_all => true);",
    )?;
    let left: i64 = conn.query_row(&format!("SELECT count(*) FROM glob('{root}**')"), [], |r| {
        r.get(0)
    })?;
    println!(
        "cleanup: lake files deleted; {left} objects remain under {root} ({} are the PUT probes, which DuckDB cannot delete: remove them with an S3 client)",
        puts.len()
    );
    Ok(())
}

fn local(rounds: u32) -> Result<()> {
    for (label, partition_rows) in [
        ("large table, delete ratio rule only", 1_000_000u64),
        (
            "same table treated as small (whole-table rewrite allowed)",
            u64::MAX,
        ),
    ] {
        let db = TestDb::new()?;
        let dir = std::env::temp_dir().join(format!("herdlake-v7-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir)?;
        let cfg = LakeSection {
            catalog: db.url.clone(),
            data_path: format!("{}/", dir.display()),
            memory_limit: "1GB".into(),
            inlining_row_limit: Some(100_000),
            catalog_max_connections: None,
            s3: None,
        };
        let conn = open_lake(&cfg, Role::Commit)?;
        let lay = create(&conn)?;
        insert(&conn, &lay, 0, ROWS, "a")?;
        let m = Maintenance::new(
            &cfg,
            &MaintenanceSection {
                partition_rows,
                buckets: BUCKETS,
                ..MaintenanceSection::default()
            },
        )?;
        let mut pg = postgres::Client::connect(&db.url, postgres::NoTls)?;
        let mut next = ROWS;
        let mut worst = 0i64;
        let tables = [("p2".to_owned(), "t".to_owned())];
        println!("{label}: {rounds} rounds of {FLUSH_ROWS} changes, 40% updates");
        for round in 0..rounds {
            let updates = FLUSH_ROWS * 4 / 10;
            insert(&conn, &lay, next, next + FLUSH_ROWS - updates, "n")?;
            next += FLUSH_ROWS - updates;
            conn.execute_batch(&format!(
                "UPDATE {} SET v = 'r{round}' WHERE id IN (SELECT id FROM {} ORDER BY hash(id + {round}) LIMIT {updates})",
                lay.lake, lay.lake
            ))?;
            let report = m.run_once(&tables)?;
            if !report.errors.is_empty() {
                bail!("maintenance failed: {:?}", report.errors);
            }
            let (files, max): (i64, i64) = {
                let r = pg.query_one(
                    "SELECT count(*), coalesce(max(n), 0)::bigint FROM (
                       SELECT count(*) OVER (PARTITION BY v.partition_value) AS n
                       FROM ducklake_data_file f
                       JOIN ducklake_table t USING (table_id)
                       LEFT JOIN ducklake_file_partition_value v USING (data_file_id)
                       WHERE t.table_name = 't' AND f.end_snapshot IS NULL AND t.end_snapshot IS NULL) x",
                    &[],
                )?;
                (r.get(0), r.get(1))
            };
            worst = worst.max(max);
            println!(
                "  round {round:>2}: {files} files, at most {max} in one bucket, rewritten {:?}, {:.0} ms",
                report
                    .rewritten
                    .iter()
                    .map(|(_, all)| *all)
                    .collect::<Vec<_>>(),
                report.ms
            );
        }
        println!("  worst: {worst} files in one bucket");
        drop(m);
        drop(conn);
        std::fs::remove_dir_all(&dir)?;
    }
    Ok(())
}

fn main() -> Result<()> {
    let mut args = std::env::args().skip(1);
    match args.next().as_deref() {
        Some("r2") => r2(),
        Some("local") => local(args.next().map(|r| r.parse()).transpose()?.unwrap_or(30)),
        _ => bail!("usage: v7_flush r2|local [rounds]"),
    }
}
