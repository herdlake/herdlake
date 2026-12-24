//! V2: how query time grows with rows inlined in the catalog, how long a
//! flush takes, and what merging an in-memory buffer costs.
//!
//! cargo run --release --bin v2_inline

use std::time::Instant;

use anyhow::{Result, ensure};
use duckdb::Connection;
use herdlake_validation::commit::{CommitMode, Committer, CommitterConfig, Workload, ms};
use herdlake_validation::query::{merged_view_sql, open_query_conn};
use herdlake_validation::{LakeConfig, S3Config, TestDb, diff_rows, open_lake};

const BASE_ROWS: u64 = 1_000_000;

const QUERIES: [(&str, &str); 3] = [
    (
        "all tenants",
        "SELECT tenant, count(*), sum(amount) FROM lake.t GROUP BY tenant",
    ),
    (
        "one tenant",
        "SELECT kind, count(*), sum(amount) FROM lake.t WHERE tenant = 'tenant-42' GROUP BY kind",
    ),
    (
        "last hour",
        "SELECT kind, count(*) FROM lake.t WHERE ts >= TIMESTAMP '2026-12-17 11:00:00' GROUP BY kind",
    ),
];

fn median(conn: &Connection, sql: &str) -> Result<f64> {
    let mut took = Vec::new();
    for _ in 0..5 {
        let start = Instant::now();
        conn.execute_batch(&format!(
            "CREATE OR REPLACE TABLE memory.main.sink AS {sql}"
        ))?;
        took.push(ms(start));
    }
    took.sort_by(f64::total_cmp);
    Ok(took[2])
}

fn lake(inline_limit: u32, name: &str) -> Result<(TestDb, LakeConfig)> {
    let db = TestDb::new()?;
    let cfg = LakeConfig {
        pg_url: db.url.clone(),
        data_path: format!("s3://herdlake-test-lake/{name}-{}/", std::process::id()),
        s3: Some(S3Config::local()),
        inline_limit,
    };
    Ok((db, cfg))
}

fn rows(from: u64, count: u64, hour: u32) -> String {
    format!(
        "SELECT 'tenant-' || (range % 1000) AS tenant, range AS id, 'kind-' || (range % 7) AS kind,
                (range % 10007) / 4.0::DOUBLE AS amount, repeat('x', 80) AS payload,
                TIMESTAMP '2026-12-17 00:00:00' + to_hours({hour}) + to_milliseconds((range % 3600000)::BIGINT) AS ts
         FROM range({from}, {from} + {count})"
    )
}

fn inlined(count: u64) -> Result<()> {
    let (_db, cfg) = lake(2_000_000, &format!("v2-{count}"))?;
    let w = open_lake(&cfg)?;
    // Base rows spread over eleven older hours, the new ones in the last.
    w.execute_batch(
        "CREATE TABLE lake.t (tenant VARCHAR, id BIGINT, kind VARCHAR, amount DOUBLE, payload VARCHAR, ts TIMESTAMP);
         ALTER TABLE lake.t SET PARTITIONED BY (bucket(16, tenant));
         CALL lake.set_option('data_inlining_row_limit', 0, table_name => 't');",
    )?;
    for hour in 0..10 {
        w.execute_batch(&format!(
            "INSERT INTO lake.t {}",
            rows(u64::from(hour) * BASE_ROWS / 10, BASE_ROWS / 10, hour)
        ))?;
    }
    w.execute_batch(
        "CALL lake.set_option('data_inlining_row_limit', 2000000, table_name => 't');",
    )?;
    for part in 0..10 {
        w.execute_batch(&format!(
            "INSERT INTO lake.t {}",
            rows(BASE_ROWS + part * count / 10, count / 10, 11)
        ))?;
    }
    let reader = open_lake(&cfg)?;
    let mut before = Vec::new();
    for (i, (_, sql)) in QUERIES.iter().enumerate() {
        before.push(median(&reader, sql)?);
        reader.execute_batch(&format!(
            "CREATE OR REPLACE TABLE memory.main.inline{i} AS {sql}"
        ))?;
    }
    let start = Instant::now();
    w.execute_batch("CALL ducklake_flush_inlined_data('lake')")?;
    let flush = ms(start);
    for (i, (name, sql)) in QUERIES.iter().enumerate() {
        let after = median(&reader, sql)?;
        let diff = diff_rows(
            &reader,
            &format!("FROM memory.main.inline{i}"),
            &reader,
            sql,
        )?;
        ensure!(diff.is_empty(), "{name}: {}", diff[0]);
        println!(
            "{count},{name},{:.0},{after:.0},{:.1},{flush:.0}",
            before[i],
            before[i] / after
        );
    }
    Ok(())
}

fn buffered(count: usize) -> Result<()> {
    let (_db, cfg) = lake(100_000, &format!("v5-{count}"))?;
    let config = CommitterConfig {
        tables: 1,
        buckets: 16,
    };
    let load = Workload::new(1000, 1, 2, 1000)?;
    let mut c = Committer::create(open_lake(&cfg)?, config, CommitMode::Segmented)?;
    c.prefill(&load)?;
    let q = open_query_conn(&cfg)?;
    q.execute_batch(&format!(
        "CREATE TABLE memory.main.buffer AS
         SELECT 'u' AS op, 'tenant-' || (range % 1000) AS _hl_tenant, (range % 1000)::INTEGER AS _hl_db,
                range // 1000 AS id, 'new' AS name, 1.0::DOUBLE AS amount, (range + 1)::BIGINT AS _hl_seq
         FROM range({count})"
    ))?;
    let total = |from: &str| format!("SELECT _hl_tenant, sum(amount) FROM {from} GROUP BY 1");
    let plain = median(&q, &total("lake.t0"))?;
    let merged = median(
        &q,
        &total(&format!(
            "({})",
            merged_view_sql("t0", "memory.main.buffer")
        )),
    )?;
    println!("{count},{plain:.0},{merged:.0}");
    Ok(())
}

fn main() -> Result<()> {
    println!("inlined_rows,query,inlined_ms,parquet_ms,ratio,flush_ms");
    for count in [10_000, 50_000, 100_000, 500_000, 1_000_000] {
        inlined(count)?;
    }
    println!("\nbuffered_rows,lake_only_ms,merged_ms");
    for count in [0, 10_000, 100_000] {
        buffered(count)?;
    }
    Ok(())
}
