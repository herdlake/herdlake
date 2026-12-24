//! V3: publishes a table to Iceberg, replaces it repeatedly while PyIceberg
//! reads it, and compares the final content row by row.
//!
//! Usage: v3_iceberg local|r2 PYTHON

use std::io::{BufRead, BufReader};
use std::process::{Command, Stdio};
use std::time::Instant;

use anyhow::{Context, Result, bail, ensure};
use herdlake_validation::commit::ms;
use herdlake_validation::iceberg::{IcebergConfig, Publisher};
use herdlake_validation::{LakeConfig, S3Config, TestDb, diff_rows, open_lake, sql_str};

const REPLACEMENTS: usize = 20;

fn main() -> Result<()> {
    let mut args = std::env::args().skip(1);
    let (target, python) = (
        args.next().context("target")?,
        args.next().context("python")?,
    );
    let (bucket, config) = match target.as_str() {
        "local" => ("herdlake-test-lake".to_owned(), IcebergConfig::local()),
        "r2" => r2()?,
        _ => bail!("unknown target {target}"),
    };
    let run = uuid::Uuid::new_v4().simple().to_string();
    let table = format!("v3_{run}");
    let name = format!("{}.{table}", config.namespace);

    let db = TestDb::new()?;
    let lake = open_lake(&LakeConfig {
        pg_url: db.url.clone(),
        data_path: format!("s3://{bucket}/v3-{run}/"),
        s3: Some(config.s3.clone()),
        inline_limit: 5000,
    })?;
    lake.execute_batch(
        "CREATE TABLE lake.t AS SELECT 9007199254740993 + range AS id,
           CASE WHEN range % 10 > 0 THEN range / 7.0::DOUBLE END AS amount,
           CASE WHEN range % 9 > 0 THEN 'name ' || range || ' \u{e9}' END AS name,
           encode('b' || range) AS payload FROM range(100001)",
    )?;

    let check = |mode: &str| {
        let scheme = if config.s3.use_ssl { "https" } else { "http" };
        let mut command = Command::new(&python);
        command
            .args(["-I", "validation/iceberg_check.py", mode, &name])
            .env("ICEBERG_URI", &config.uri)
            .env("ICEBERG_WAREHOUSE", &config.warehouse)
            .env("ICEBERG_TOKEN", config.token.as_deref().unwrap_or(""))
            .env("S3_ENDPOINT", format!("{scheme}://{}", config.s3.endpoint))
            .env("S3_KEY", &config.s3.key)
            .env("S3_SECRET", &config.s3.secret)
            .env("S3_REGION", &config.s3.region);
        command
    };

    let publisher = Publisher::connect(config.clone())?;
    let smaller = "FROM lake.t WHERE id < 9007199254740993 + 100000";
    publisher.publish_current(&lake, smaller, &table)?;

    let mut watcher = check("watch")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()?;
    let mut output = BufReader::new(watcher.stdout.take().context("stdout")?);
    let mut line = String::new();
    output.read_line(&mut line)?;
    ensure!(
        line.trim() == "ready",
        "the concurrent reader failed to start"
    );
    let mut times = Vec::new();
    for i in 0..REPLACEMENTS {
        let start = Instant::now();
        publisher.publish_current(
            &lake,
            if i % 2 == 0 { "FROM lake.t" } else { smaller },
            &table,
        )?;
        times.push(ms(start));
    }
    drop(watcher.stdin.take());
    line.clear();
    output.read_line(&mut line)?;
    ensure!(watcher.wait()?.success(), "the concurrent reader failed");
    let seen: std::collections::BTreeMap<String, u64> = serde_json::from_str(&line)?;
    println!("row counts seen by PyIceberg: {seen:?}");
    ensure!(
        seen.values().sum::<u64>() > 1,
        "the reader did not overlap the replacements"
    );
    ensure!(
        seen.keys().all(|n| n == "100000" || n == "100001"),
        "a reader saw a partial table"
    );

    times.sort_by(f64::total_cmp);
    println!(
        "replace 100k rows: median {:.0} ms, max {:.0} ms",
        times[times.len() / 2],
        times[times.len() - 1]
    );

    let dump = std::env::temp_dir().join(format!("{table}.parquet"));
    let out = check("dump").arg(&dump).output()?;
    ensure!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    println!("PyIceberg: {}", String::from_utf8_lossy(&out.stdout).trim());
    let summary: serde_json::Value = serde_json::from_slice(&out.stdout)?;
    let read = format!("FROM read_parquet({})", sql_str(&dump.to_string_lossy()));
    let diff = diff_rows(&lake, smaller, &lake, &read)?;
    std::fs::remove_file(&dump)?;
    ensure!(diff.is_empty(), "rows differ, first: {:?}", diff.first());
    ensure!(summary["delete_files"] == 0, "delete files were written");
    println!("PASS {target} {name}");
    Ok(())
}

fn r2() -> Result<(String, IcebergConfig)> {
    let var = |name: &str| std::env::var(name).with_context(|| format!("{name} is not set"));
    let bucket = var("R2_BUCKET")?;
    ensure!(
        bucket.starts_with("herdlake-test-"),
        "refusing to write to bucket {bucket}"
    );
    let account = var("CLOUDFLARE_ACCOUNT_ID")?;
    let config = IcebergConfig {
        uri: format!("https://catalog.cloudflarestorage.com/{account}/{bucket}"),
        warehouse: format!("{account}_{bucket}"),
        token: Some(var("CLOUDFLARE_API_TOKEN")?),
        namespace: "herdlake_test".into(),
        s3: S3Config {
            endpoint: var("R2_ENDPOINT")?
                .trim_start_matches("https://")
                .to_owned(),
            key: var("R2_ACCESS_KEY_ID")?,
            secret: var("R2_SECRET_ACCESS_KEY")?,
            region: "auto".into(),
            url_style: "path".into(),
            use_ssl: true,
        },
    };
    Ok((bucket, config))
}
