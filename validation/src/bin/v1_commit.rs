//! V1: one commit per second covering many databases, for as long as asked.
//!
//! cargo run --release --bin v1_commit -- --duration 3600 --mode merge

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use herdlake_validation::commit::{
    CommitMode, CommitStats, Committer, CommitterConfig, Workload, current_sql, ms,
};
use herdlake_validation::{LakeConfig, S3Config, TestDb, diff_rows, open_lake};

/// More data files than this per partition trigger a full rewrite of a table.
const MAX_FILES_PER_BUCKET: i64 = 8;

struct Args {
    dbs: u32,
    changes_per_db: usize,
    tables: usize,
    prefill: i64,
    duration: u64,
    mode: CommitMode,
    storage: String,
    maintain_every: u64,
    background_threads: u32,
    retry_wait_ms: u32,
    /// Flush a table once this many of its rows are inlined.
    flush_rows: i64,
    /// After a flush, rewrite files with at least this share of deleted rows.
    rewrite_threshold: f64,
    /// Memory limit of each lake connection in MB, 0 for the DuckDB default.
    memory_limit: u32,
}

fn parse_args() -> Result<Args> {
    let mut a = Args {
        dbs: 1000,
        changes_per_db: 2,
        tables: 10,
        prefill: 10_000_000,
        duration: 60,
        mode: CommitMode::Merge,
        storage: "s3".into(),
        maintain_every: 60,
        background_threads: 0,
        retry_wait_ms: 0,
        flush_rows: 0,
        rewrite_threshold: 0.0,
        memory_limit: 0,
    };
    let mut it = std::env::args().skip(1);
    while let Some(flag) = it.next() {
        let v = it.next().with_context(|| format!("{flag} needs a value"))?;
        match flag.as_str() {
            "--dbs" => a.dbs = v.parse()?,
            "--changes-per-db" => a.changes_per_db = v.parse()?,
            "--tables" => a.tables = v.parse()?,
            "--prefill" => a.prefill = v.parse()?,
            "--duration" => a.duration = v.parse()?,
            "--maintain-every" => a.maintain_every = v.parse()?,
            "--background-threads" => a.background_threads = v.parse()?,
            "--retry-wait-ms" => a.retry_wait_ms = v.parse()?,
            "--flush-rows" => a.flush_rows = v.parse()?,
            "--rewrite-threshold" => a.rewrite_threshold = v.parse()?,
            "--memory-limit" => a.memory_limit = v.parse()?,
            "--storage" => a.storage = v,
            "--mode" => {
                a.mode = match v.as_str() {
                    "merge" => CommitMode::Merge,
                    "segmented" => CommitMode::Segmented,
                    _ => bail!("unknown mode {v}"),
                }
            }
            _ => bail!("unknown flag {flag}"),
        }
    }
    Ok(a)
}

fn storage(kind: &str, run: &str) -> Result<(String, Option<S3Config>)> {
    let var = |k: &str| std::env::var(k).with_context(|| format!("{k} is not set"));
    Ok(match kind {
        "local" => {
            let dir = std::env::temp_dir().join(run);
            std::fs::create_dir_all(&dir)?;
            (format!("{}/", dir.display()), None)
        }
        "s3" => (
            format!("s3://herdlake-test-lake/{run}/"),
            Some(S3Config::local()),
        ),
        "r2" => {
            let bucket = var("R2_BUCKET")?;
            if !bucket.starts_with("herdlake-test-") {
                bail!("refusing to write to bucket {bucket}");
            }
            let endpoint = var("R2_ENDPOINT")?
                .trim_start_matches("https://")
                .to_owned();
            (
                format!("s3://{bucket}/{run}/"),
                Some(S3Config {
                    endpoint,
                    key: var("R2_ACCESS_KEY_ID")?,
                    secret: var("R2_SECRET_ACCESS_KEY")?,
                    region: "auto".into(),
                    url_style: "path".into(),
                    use_ssl: true,
                }),
            )
        }
        _ => bail!("unknown storage {kind}"),
    })
}

fn percentile(samples: &mut [f64], p: f64) -> f64 {
    if samples.is_empty() {
        return 0.0;
    }
    samples.sort_by(f64::total_cmp);
    samples[((samples.len() - 1) as f64 * p).round() as usize]
}

fn memory_mb() -> Result<u64> {
    let pid = std::process::id().to_string();
    let out = std::process::Command::new("ps")
        .args(["-o", "rss=", "-p", &pid])
        .output()?;
    Ok(String::from_utf8(out.stdout)?.trim().parse::<u64>()? / 1024)
}

/// Each table as one row per database: row count and an order-free hash.
fn digest(current: &str) -> String {
    format!(
        "SELECT db, count(*), sum(hash(id, name, amount)::HUGEINT)::VARCHAR FROM ({current}) GROUP BY db"
    )
}

/// Memory DuckDB itself accounts for in one connection's instance.
fn duckdb_mb(conn: &duckdb::Connection) -> Result<i64> {
    Ok(conn.query_row(
        "SELECT (sum(memory_usage_bytes) // 1048576)::BIGINT FROM duckdb_memory()",
        [],
        |r| r.get(0),
    )?)
}

/// DuckDB memory by kind, for finding what grows.
fn memory_tags(conn: &duckdb::Connection) -> Result<String> {
    Ok(conn.query_row(
        "SELECT coalesce(string_agg(tag || ' ' || memory_usage_bytes // 1048576, ', '), '')
         FROM duckdb_memory() WHERE memory_usage_bytes > 1048576",
        [],
        |r| r.get(0),
    )?)
}

/// Live data files of a table.
fn data_files(url: &str, table: &str) -> Result<i64> {
    Ok(postgres::Client::connect(url, postgres::NoTls)?
        .query_one(
            "SELECT count(*) FROM ducklake_data_file f JOIN ducklake_table t USING (table_id)
             WHERE t.table_name = $1 AND f.end_snapshot IS NULL AND t.end_snapshot IS NULL",
            &[&table],
        )?
        .get(0))
}

/// Rows and deletes of a table that are still stored in PostgreSQL.
fn inlined_rows(url: &str, table: &str) -> Result<i64> {
    let mut pg = postgres::Client::connect(url, postgres::NoTls)?;
    let id: i64 = pg
        .query_one(
            "SELECT table_id FROM ducklake_table WHERE table_name = $1 AND end_snapshot IS NULL",
            &[&table],
        )?
        .get(0);
    let names = pg.query(
        "SELECT relname::text FROM pg_class WHERE relkind = 'r' AND relname ~ $1",
        &[&format!("^ducklake_inlined_(data|delete)_{id}(_|$)")],
    )?;
    let mut rows = 0;
    for name in names {
        let name: String = name.get(0);
        rows += pg
            .query_one(&format!("SELECT count(*) FROM {name}"), &[])?
            .get::<_, i64>(0);
    }
    Ok(rows)
}

/// Live files in the catalog, to relate maintenance time to lake layout.
fn catalog_shape(url: &str) -> Result<String> {
    let row = postgres::Client::connect(url, postgres::NoTls)?.query_one(
        "SELECT format('snapshots %s, current files %s, change files %s, delete files %s with %s rows',
           (SELECT count(*) FROM ducklake_snapshot),
           count(*) FILTER (WHERE t.table_name NOT LIKE '%changes'),
           count(*) FILTER (WHERE t.table_name LIKE '%changes'),
           (SELECT count(*) FROM ducklake_delete_file WHERE end_snapshot IS NULL),
           (SELECT sum(delete_count) FROM ducklake_delete_file WHERE end_snapshot IS NULL))
         FROM ducklake_data_file f JOIN ducklake_table t USING (table_id)
         WHERE f.end_snapshot IS NULL AND t.end_snapshot IS NULL",
        &[],
    )?;
    Ok(row.get(0))
}

fn main() -> Result<()> {
    let args = parse_args()?;
    let db = TestDb::new()?;
    let run = format!("v1-{}", std::process::id());
    let (data_path, s3) = storage(&args.storage, &run)?;
    let lake = LakeConfig {
        pg_url: db.url.clone(),
        data_path,
        s3,
        inline_limit: 100_000,
    };
    let config = CommitterConfig {
        tables: args.tables,
        buckets: 16,
    };

    let rows_per_db = args.prefill / i64::from(args.dbs) / args.tables as i64;
    let mut load = Workload::new(args.dbs, args.tables, args.changes_per_db, rows_per_db)?;
    let open_tuned = |threads: u32| -> Result<duckdb::Connection> {
        let conn = open_lake(&lake)?;
        if threads > 0 {
            conn.execute_batch(&format!("SET threads = {threads}"))?;
        }
        if args.memory_limit > 0 {
            conn.execute_batch(&format!("SET memory_limit = '{}MB'", args.memory_limit))?;
        }
        if args.retry_wait_ms > 0 {
            conn.execute_batch(&format!(
                "SET ducklake_retry_wait_ms = {}",
                args.retry_wait_ms
            ))?;
        }
        Ok(conn)
    };
    let mut committer = Committer::create(open_tuned(0)?, config, args.mode)?;
    committer.prefill(&load)?;
    eprintln!(
        "prefilled {} rows per table",
        rows_per_db * i64::from(args.dbs)
    );

    let stop = Arc::new(AtomicBool::new(false));
    let conflicts = Arc::new(AtomicU64::new(0));
    let maintenance = thread::spawn({
        let (folder, stop, conflicts) = (
            committer.folder(open_tuned(args.background_threads)?),
            stop.clone(),
            conflicts.clone(),
        );
        let (mode, every) = (args.mode, Duration::from_secs(args.maintain_every));
        let (url, flush_rows) = (db.url.clone(), args.flush_rows);
        let rewrite_threshold = args.rewrite_threshold;
        move || {
            let mut next = Instant::now() + every;
            let mut cycle = 0u32;
            while !stop.load(Ordering::Relaxed) {
                thread::sleep(Duration::from_millis(200));
                if Instant::now() < next {
                    continue;
                }
                let start = Instant::now();
                if mode == CommitMode::Segmented
                    && let Err(e) = folder.fold()
                {
                    eprintln!("{e:#}");
                    conflicts.fetch_add(1, Ordering::Relaxed);
                }
                let folded = ms(start);
                let mut flush_ms = [0.0; 2];
                for t in 0..config.tables {
                    for (kind, table) in [format!("t{t}"), format!("t{t}_changes")]
                        .iter()
                        .enumerate()
                    {
                        let step = Instant::now();
                        if flush_rows > 0
                            && inlined_rows(&url, table).expect("catalog") < flush_rows
                        {
                            continue;
                        }
                        let sql = format!(
                            "CALL ducklake_flush_inlined_data('lake', table_name => '{table}')"
                        );
                        if let Err(e) = folder.conn().execute_batch(&sql) {
                            eprintln!("flush {table}: {e}");
                            conflicts.fetch_add(1, Ordering::Relaxed);
                        }
                        flush_ms[kind] += ms(step);
                        if kind == 0 && rewrite_threshold > 0.0 {
                            let step = Instant::now();
                            // Files with any deleted row are skipped by the
                            // merge, so too many of them need a full rewrite.
                            let many = data_files(&url, table).expect("catalog")
                                > i64::from(config.buckets) * MAX_FILES_PER_BUCKET;
                            let threshold = if many { 1e-6 } else { rewrite_threshold };
                            let sql = format!(
                                "CALL ducklake_rewrite_data_files('lake', '{table}', delete_threshold => {threshold})"
                            );
                            if let Err(e) = folder.conn().execute_batch(&sql) {
                                eprintln!("rewrite {table}: {e}");
                                conflicts.fetch_add(1, Ordering::Relaxed);
                            }
                            eprintln!("rewrite {:.0} ms: {table} full {many}", ms(step));
                        }
                    }
                }
                let flushed = ms(start);
                cycle += 1;
                if cycle.is_multiple_of(5) {
                    for call in [
                        "ducklake_expire_snapshots('lake', older_than => now()::TIMESTAMP - INTERVAL 5 MINUTE)",
                        "ducklake_rewrite_data_files('lake')",
                        "ducklake_merge_adjacent_files('lake')",
                        "ducklake_cleanup_old_files('lake', older_than => now()::TIMESTAMP - INTERVAL 5 MINUTE)",
                    ] {
                        let step = Instant::now();
                        if let Err(e) = folder.conn().execute_batch(&format!("CALL {call}")) {
                            eprintln!(
                                "{call}: {}",
                                e.to_string().lines().next().unwrap_or_default()
                            );
                            conflicts.fetch_add(1, Ordering::Relaxed);
                        }
                        eprintln!("compaction {:.0} ms: {}", ms(step), &call[..28]);
                    }
                }
                eprintln!(
                    "flush {:.0} ms: current {:.0}, changes {:.0}",
                    flushed - folded,
                    flush_ms[0],
                    flush_ms[1]
                );
                match catalog_shape(&url) {
                    Ok(shape) => eprintln!("catalog: {shape}"),
                    Err(e) => eprintln!("catalog: {e:#}"),
                }
                eprintln!(
                    "folder memory {}",
                    memory_tags(folder.conn()).unwrap_or_default()
                );
                eprintln!("maintenance {:.0} ms, of which fold {folded:.0}", ms(start));
                next = Instant::now() + every;
            }
        }
    });
    let reader = thread::spawn({
        let (conn, stop, mode) = (open_tuned(0)?, stop.clone(), args.mode);
        move || -> Vec<f64> {
            let mut took = Vec::new();
            while !stop.load(Ordering::Relaxed) {
                let start = Instant::now();
                let sql = format!(
                    "SELECT db, sum(amount) FROM ({}) GROUP BY db",
                    current_sql(mode, 0)
                );
                if let Err(e) = conn.execute_batch(&sql) {
                    eprintln!("query: {e}");
                }
                took.push(ms(start));
                thread::sleep(Duration::from_secs(5));
            }
            took
        }
    });

    println!(
        "second,p50_ms,p95_ms,p99_ms,max_ms,log_ms,current_ms,offsets_ms,memory_mb,catalog_mb,committer_mb,mirror_mb"
    );
    let mut pg = postgres::Client::connect(&db.url, postgres::NoTls)?;
    let start = Instant::now();
    let mut all: Vec<(f64, f64)> = Vec::new();
    let mut window: Vec<CommitStats> = Vec::new();
    let (mut late, mut retries) = (0u64, 0u64);
    let mut tick = 0u64;
    while start.elapsed().as_secs() < args.duration {
        let batch = load.next_batch()?;
        let due = start + Duration::from_secs(tick);
        match due.checked_duration_since(Instant::now()) {
            Some(wait) => thread::sleep(wait),
            None => late += 1,
        }
        let began = Instant::now();
        let mut stats = loop {
            match committer.commit(&batch) {
                Ok(s) => break s,
                Err(e) if retries < 1000 => {
                    retries += 1;
                    eprintln!(
                        "retry: {}",
                        format!("{e:#}").chars().take(300).collect::<String>()
                    );
                }
                Err(e) => return Err(e),
            }
        };
        // Retries count towards latency: that is what a user would wait.
        stats.total_ms = ms(began);
        all.push((start.elapsed().as_secs_f64(), stats.total_ms));
        window.push(stats);
        tick = (tick + 1).max(start.elapsed().as_secs());
        if window.len() == 10 {
            let mut t: Vec<f64> = window.iter().map(|s| s.total_ms).collect();
            let mean = |f: fn(&CommitStats) -> f64| window.iter().map(f).sum::<f64>() / 10.0;
            let catalog: i64 = pg
                .query_one("SELECT pg_database_size(current_database()) / 1048576", &[])?
                .get(0);
            println!(
                "{:.0},{:.0},{:.0},{:.0},{:.0},{:.0},{:.0},{:.0},{},{catalog},{},{}",
                start.elapsed().as_secs_f64(),
                percentile(&mut t, 0.5),
                percentile(&mut t, 0.95),
                percentile(&mut t, 0.99),
                percentile(&mut t, 1.0),
                mean(|s| s.log_ms),
                mean(|s| s.current_ms),
                mean(|s| s.offsets_ms),
                memory_mb()?,
                duckdb_mb(committer.conn())?,
                duckdb_mb(load.mirror())?,
            );
            window.clear();
        }
    }
    stop.store(true, Ordering::Relaxed);
    maintenance.join().expect("maintenance thread");
    let mut queries = reader.join().expect("reader thread");

    let edge = |from: f64, to: f64| {
        let mut v: Vec<f64> = all
            .iter()
            .filter(|(t, _)| (from..to).contains(t))
            .map(|(_, m)| *m)
            .collect();
        percentile(&mut v, 0.99)
    };
    let total = start.elapsed().as_secs_f64();
    let span = (total / 6.0).min(600.0);
    let mut every: Vec<f64> = all.iter().map(|(_, m)| *m).collect();
    eprintln!(
        "commits {} late {late} retries {retries} maintenance errors {}",
        every.len(),
        conflicts.load(Ordering::Relaxed)
    );
    eprintln!(
        "commit p50 {:.0} p95 {:.0} p99 {:.0} max {:.0} ms; p99 first window {:.0}, last window {:.0}",
        percentile(&mut every, 0.5),
        percentile(&mut every, 0.95),
        percentile(&mut every, 0.99),
        percentile(&mut every, 1.0),
        edge(0.0, span),
        edge(total - span, total + 1.0),
    );
    eprintln!(
        "query p50 {:.0} p99 {:.0} ms",
        percentile(&mut queries, 0.5),
        percentile(&mut queries, 0.99)
    );

    for t in 0..args.tables {
        let diff = diff_rows(
            committer.conn(),
            &digest(&committer.current_sql(t)),
            load.mirror(),
            &digest(&load.current_sql(t)),
        )?;
        if !diff.is_empty() {
            bail!(
                "table t{t}: {} databases differ, first: {}",
                diff.len(),
                diff[0]
            );
        }
    }
    let logged = committer.logged_changes()?;
    if logged != load.generated() {
        bail!("log has {logged} changes, expected {}", load.generated());
    }
    eprintln!("verified: every table matches the source, {logged} changes logged");
    Ok(())
}
