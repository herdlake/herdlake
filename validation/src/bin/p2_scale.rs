//! P2 scale: many local SQLite databases synced by the in-process
//! [`Ingest`] into a lake on the local catalog and a local data path, while
//! writers change every database at a steady rate.
//!
//! cargo run --release -p herdlake-validation --bin p2_scale -- --dbs 1000 --seconds 600
//!
//! Options: `--dbs N`, `--seconds S`, `--rows-per-db R` (preloaded, spread
//! over 10 tables), `--probes-per-s P` (sampled visibility probes),
//! `--writers W` (writer threads), `--fold-interval-ms F` (the ingest
//! setting; the default is the product default), `--memory-limit M`
//! (`lake.memory_limit`) and `--query-memory-limit M` (`query.memory_limit`
//! of the serve child).
//!
//! More options: `--query-clients N` (N threads loop cross-tenant aggregate
//! queries over `/v1/query` during the measured window), `--s3 seaweed|r2`
//! (the lake's data files go to the local SeaweedFS on 34900, or to R2 with
//! the credentials of the repository `.env`; the bucket must start with
//! `herdlake-test-`), `--sample-memory-s S` (RSS of the measured process
//! every S seconds, with the regression slope and the min and max of the
//! last 30 minutes), `--publish` (Iceberg publishing to the REST catalog on
//! 34902, needs `--s3`; at the end, after a publish pass that started once
//! everything was folded, every published table is read back with
//! PyIceberg through `uv` and compared with the lake), `--serve` (run `herdlake serve` as a child process
//! instead of the in-process ingest), `--s3-endpoint HOST:PORT` (with
//! `--s3 seaweed`: the lake reaches SeaweedFS through this address, for a
//! request-counting proxy) and `--out FILE` (the JSON result).
//! `--query-clients` and `--publish` imply `--serve`: queries and publishing
//! are served by the real `herdlake serve` binary (built next to this one,
//! `cargo build --release -p herdlake`), and the memory sampled is its RSS.
//! The in-process ingest-only metrics (per-commit steps, lake work) exist
//! only without `--serve`; with it the commit percentiles and poll counts
//! come from `/v1/status`.
//!
//! Every database gets two changes per second in one transaction: an update
//! of a random `t0` row whose `n` takes a globally increasing value, and an
//! insert, update or delete in one of `t1`..`t9`. A sample of the `t0`
//! updates (about `P` per second) is probed: a probe thread queries
//! `current_sql` of `t0` every 100 ms for the pending samples only and
//! records, for each, the time from the source commit to the start of the
//! first query that saw it (resolution 100 ms plus the query time, which is
//! reported). At the end every row of every table of every database is
//! compared with the lake.
//!
//! The writers run in a child process (this program with `--writer-child`),
//! so the memory and CPU reported for the ingest process are its own.
//!
//! The JSON result has three verdicts. `ok` is correctness: the run, the
//! row comparisons and a clean shutdown. `memory_ok` (with `--serve` and
//! `--sample-memory-s`) holds when phys_footprint stayed below the sum of
//! serve's DuckDB memory limits plus 1 GB and phys_footprint minus the
//! DuckDB memory serve reports was flat over the last 30 minutes (slope
//! within two standard errors of zero, or under 100 MiB/h).
//! `commit_p99_ok` (with `--serve`) holds when no 5-minute window had a
//! commit p99 above 500 ms. Both are null when not measured. Memory is in
//! MiB (2^20 bytes) throughout, also in the JSON keys (`*_mib`).
//!
//! The SQLite files live in a temporary directory and the catalog in a
//! throwaway `herdlake_test_*` database; both are removed at the end.

use std::collections::{BTreeMap, HashMap};
use std::io::{BufRead, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, bail};
use duckdb::Connection;
use herdlake_core::config::Config;
use herdlake_ingest::{CommitTime, Ingest, IngestHandle, LakeWork, LakeWorkTime, current_sql};
use herdlake_lake::{Catalog, Role, Status, TableLayout, open_lake};
use herdlake_validation::TestDb;

const SOURCE: &str = "scale";

/// Set by SIGINT and SIGTERM: the run stops and unwinds through its normal
/// cleanup (children, catalog database, object store files, temp dir).
static INTERRUPTED: AtomicBool = AtomicBool::new(false);

/// Pids of the children, for the second-signal path (0 when none).
static SERVE_PID: AtomicU32 = AtomicU32::new(0);
static WRITER_PID: AtomicU32 = AtomicU32::new(0);

/// The config file path as a C string, for the second-signal path (the file
/// may hold object store credentials).
static CONFIG_PATH: std::sync::OnceLock<std::ffi::CString> = std::sync::OnceLock::new();

unsafe extern "C" {
    fn unlink(path: *const std::ffi::c_char) -> i32;
    fn kill(pid: i32, sig: i32) -> i32;
    fn _exit(code: i32) -> !;
}

/// The signal handler: the first signal sets the flag; a second one kills
/// the children and exits at once (code 130).
fn on_signal() {
    if INTERRUPTED.swap(true, Ordering::SeqCst) {
        for pid in [&SERVE_PID, &WRITER_PID] {
            let p = pid.load(Ordering::SeqCst);
            if p != 0 {
                // SAFETY: kill and _exit are async-signal-safe.
                unsafe { kill(p as i32, 9) };
            }
        }
        if let Some(path) = CONFIG_PATH.get() {
            // SAFETY: unlink is async-signal-safe and the string is valid.
            unsafe { unlink(path.as_ptr()) };
        }
        // SAFETY: see above.
        unsafe { _exit(130) };
    }
}

fn interrupted() -> bool {
    INTERRUPTED.load(Ordering::SeqCst)
}
const TABLES: usize = 10;
const PROBE_EVERY: Duration = Duration::from_millis(100);
const SAMPLE_EVERY: Duration = Duration::from_secs(5);
/// The window of the commit percentiles `/v1/status` reports.
const COMMIT_WINDOW: Duration = Duration::from_secs(300);

#[derive(Debug, Clone)]
struct Args {
    dbs: usize,
    seconds: u64,
    rows_per_db: usize,
    probes_per_s: f64,
    writers: usize,
    fold_interval_ms: Option<u64>,
    /// `lake.memory_limit` of the ingest (each DuckDB instance).
    memory_limit: Option<String>,
    /// `query.memory_limit` of the serve child's query engine.
    query_memory_limit: Option<String>,
    /// Log plans of slow catalog statements (auto_explain, set on the
    /// test database only).
    pg_explain: bool,
    /// Threads running queries over `/v1/query` (needs the serve child).
    query_clients: usize,
    s3: Option<S3Target>,
    /// `--s3 seaweed` only: the `host:port` the lake's `[lake.s3]` uses
    /// instead of SeaweedFS itself (a counting proxy in front of it).
    /// Iceberg and the cleanup still talk to SeaweedFS directly.
    s3_endpoint: Option<String>,
    /// Seconds between two RSS samples of the measured process.
    sample_memory_s: Option<u64>,
    publish: bool,
    /// Run `herdlake serve` as a child process.
    serve: bool,
    /// Where the JSON result goes.
    out: Option<PathBuf>,
    /// Child mode: the writers only (see [`writer_child`]).
    child: Option<ChildArgs>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum S3Target {
    Seaweed,
    R2,
}

#[derive(Debug, Clone)]
struct ChildArgs {
    dir: PathBuf,
    /// When the write schedule starts, Unix time in nanoseconds.
    start_unix_ns: u128,
}

fn args() -> Result<Args> {
    let mut a = Args {
        dbs: 1000,
        seconds: 600,
        rows_per_db: 1000,
        probes_per_s: 20.0,
        writers: 8,
        fold_interval_ms: None,
        memory_limit: None,
        query_memory_limit: None,
        pg_explain: false,
        query_clients: 0,
        s3: None,
        s3_endpoint: None,
        sample_memory_s: None,
        publish: false,
        serve: false,
        out: None,
        child: None,
    };
    let mut child = false;
    let mut dir = None;
    let mut start_unix_ns = None;
    let mut it = std::env::args().skip(1);
    while let Some(k) = it.next() {
        if k == "--writer-child" {
            child = true;
            continue;
        }
        if k == "--pg-explain" {
            a.pg_explain = true;
            continue;
        }
        if k == "--publish" {
            a.publish = true;
            continue;
        }
        if k == "--serve" {
            a.serve = true;
            continue;
        }
        let v = it.next().with_context(|| format!("{k} needs a value"))?;
        match k.as_str() {
            "--query-clients" => a.query_clients = v.parse()?,
            "--sample-memory-s" => a.sample_memory_s = Some(v.parse()?),
            "--out" => a.out = Some(PathBuf::from(v)),
            "--s3-endpoint" => a.s3_endpoint = Some(v.to_owned()),
            "--s3" => {
                a.s3 = Some(match v.as_str() {
                    "seaweed" => S3Target::Seaweed,
                    "r2" => S3Target::R2,
                    _ => bail!("--s3 takes seaweed or r2"),
                })
            }
            "--dir" => dir = Some(PathBuf::from(v)),
            "--start-unix-ns" => start_unix_ns = Some(v.parse()?),
            "--dbs" => a.dbs = v.parse()?,
            "--seconds" => a.seconds = v.parse()?,
            "--rows-per-db" => a.rows_per_db = v.parse()?,
            "--probes-per-s" => a.probes_per_s = v.parse()?,
            "--writers" => a.writers = v.parse()?,
            "--fold-interval-ms" => a.fold_interval_ms = Some(v.parse()?),
            "--memory-limit" => a.memory_limit = Some(v.to_owned()),
            "--query-memory-limit" => a.query_memory_limit = Some(v.to_owned()),
            _ => bail!("unknown option {k}"),
        }
    }
    if child {
        a.child = Some(ChildArgs {
            dir: dir.context("--writer-child needs --dir")?,
            start_unix_ns: start_unix_ns.context("--writer-child needs --start-unix-ns")?,
        });
    }
    if a.dbs == 0 || a.writers == 0 || a.rows_per_db < TABLES {
        bail!("--dbs and --writers must be positive, --rows-per-db at least {TABLES}");
    }
    if a.sample_memory_s == Some(0) {
        bail!("--sample-memory-s must be positive");
    }
    if a.publish && a.s3.is_none() {
        bail!("--publish needs --s3 (the Iceberg publisher writes data files to object storage)");
    }
    if a.query_clients > 0 || a.publish {
        a.serve = true;
    }
    Ok(a)
}

/// xorshift64*, enough for picking rows.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n.max(1)
    }
    fn unit(&mut self) -> f64 {
        (self.next() >> 11) as f64 / (1u64 << 53) as f64
    }
}

fn db_name(i: usize) -> String {
    format!("db{i:05}")
}

fn shell(cmd: &str, args: &[&str]) -> String {
    std::process::Command::new(cmd)
        .args(args)
        .output()
        .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_owned())
        .unwrap_or_default()
}

fn load_avg() -> String {
    if cfg!(target_os = "macos") {
        shell("sysctl", &["-n", "vm.loadavg"])
            .trim_matches(|c| c == '{' || c == '}' || c == ' ')
            .to_owned()
    } else {
        std::fs::read_to_string("/proc/loadavg")
            .map(|t| t.split_whitespace().take(3).collect::<Vec<_>>().join(" "))
            .unwrap_or_default()
    }
}

/// CPU model, cores, memory in GB and OS version, on macOS and Linux.
fn machine() -> serde_json::Value {
    let (cpu, cores, mem_gb, os) = if cfg!(target_os = "macos") {
        (
            shell("sysctl", &["-n", "machdep.cpu.brand_string"]),
            shell("sysctl", &["-n", "hw.ncpu"])
                .parse::<u64>()
                .unwrap_or(0),
            shell("sysctl", &["-n", "hw.memsize"])
                .parse::<f64>()
                .unwrap_or(0.0)
                / 1e9,
            format!("macOS {}", shell("sw_vers", &["-productVersion"])),
        )
    } else {
        let cpuinfo = std::fs::read_to_string("/proc/cpuinfo").unwrap_or_default();
        let cpu = cpuinfo
            .lines()
            .find(|l| l.starts_with("model name"))
            .and_then(|l| l.split_once(':'))
            .map(|(_, v)| v.trim().to_owned())
            .unwrap_or_default();
        let meminfo = std::fs::read_to_string("/proc/meminfo").unwrap_or_default();
        let kb: f64 = meminfo
            .lines()
            .find(|l| l.starts_with("MemTotal:"))
            .and_then(|l| l.split_whitespace().nth(1))
            .and_then(|v| v.parse().ok())
            .unwrap_or(0.0);
        let os = std::fs::read_to_string("/etc/os-release")
            .ok()
            .and_then(|t| {
                t.lines()
                    .find_map(|l| l.strip_prefix("PRETTY_NAME="))
                    .map(|v| v.trim_matches('"').to_owned())
            })
            .unwrap_or_else(|| shell("uname", &["-sr"]));
        (
            cpu,
            shell("nproc", &[]).parse::<u64>().unwrap_or(0),
            kb * 1024.0 / 1e9,
            os,
        )
    };
    serde_json::json!({ "cpu": cpu, "cores": cores, "memory_gb": (mem_gb * 10.0).round() / 10.0, "os": os })
}

/// Least-squares slope of `y` over `x`; 0 for fewer than two points.
fn slope(points: &[(f64, f64)]) -> f64 {
    let n = points.len() as f64;
    if points.len() < 2 {
        return 0.0;
    }
    let (sx, sy) = points
        .iter()
        .fold((0.0, 0.0), |(a, b), (x, y)| (a + x, b + y));
    let (mx, my) = (sx / n, sy / n);
    let num: f64 = points.iter().map(|(x, y)| (x - mx) * (y - my)).sum();
    let den: f64 = points.iter().map(|(x, _)| (x - mx) * (x - mx)).sum();
    if den == 0.0 { 0.0 } else { num / den }
}

/// Least-squares fit of `y` over `x`: (slope, standard error of the
/// slope, R squared); `None` for fewer than three points or no spread in x.
fn regress(points: &[(f64, f64)]) -> Option<(f64, f64, f64)> {
    let n = points.len() as f64;
    if points.len() < 3 {
        return None;
    }
    let mx = points.iter().map(|p| p.0).sum::<f64>() / n;
    let my = points.iter().map(|p| p.1).sum::<f64>() / n;
    let sxx: f64 = points.iter().map(|(x, _)| (x - mx).powi(2)).sum();
    let syy: f64 = points.iter().map(|(_, y)| (y - my).powi(2)).sum();
    let sxy: f64 = points.iter().map(|(x, y)| (x - mx) * (y - my)).sum();
    if sxx == 0.0 {
        return None;
    }
    let b = sxy / sxx;
    let a = my - b * mx;
    let sse: f64 = points.iter().map(|(x, y)| (y - a - b * x).powi(2)).sum();
    let se = (sse / (n - 2.0) / sxx).sqrt();
    let r2 = if syy == 0.0 { 0.0 } else { 1.0 - sse / syy };
    Some((b, se, r2))
}

/// Summary of memory samples `(seconds since the start, MiB)`: the
/// regression slope in MiB per hour over the whole run and over the samples
/// from `window_from_s` up to `window_to_s`; for the last 30 minutes the
/// slope with its standard error and R squared, and the min and max.
fn memory_summary(
    samples: &[(f64, f64)],
    window_from_s: f64,
    window_to_s: f64,
) -> serde_json::Value {
    let last_t = samples.last().map_or(0.0, |s| s.0);
    let tail: Vec<f64> = samples
        .iter()
        .filter(|s| s.0 >= last_t - 1800.0)
        .map(|s| s.1)
        .collect();
    let window: Vec<(f64, f64)> = samples
        .iter()
        .filter(|s| s.0 >= window_from_s && s.0 <= window_to_s)
        .copied()
        .collect();
    // `None` (JSON null) when there is nothing to compute from.
    let max = |v: &[f64]| v.iter().copied().reduce(f64::max);
    let min = |v: &[f64]| v.iter().copied().reduce(f64::min);
    let slope_h = |v: &[(f64, f64)]| (v.len() >= 2).then(|| slope(v) * 3600.0);
    let all: Vec<f64> = samples.iter().map(|s| s.1).collect();
    let tail_points: Vec<(f64, f64)> = samples
        .iter()
        .filter(|s| s.0 >= last_t - 1800.0)
        .copied()
        .collect();
    let fit = regress(&tail_points);
    serde_json::json!({
        "last_30min_samples": tail_points.len(),
        "last_30min_slope_mib_per_h": fit.map(|f| f.0 * 3600.0),
        "last_30min_slope_stderr_mib_per_h": fit.map(|f| f.1 * 3600.0),
        "last_30min_r2": fit.map(|f| f.2),
        "samples": samples.len(),
        "window_samples": window.len(),
        "slope_mib_per_h_whole_run": slope_h(samples),
        "slope_mib_per_h_measured_window": slope_h(&window),
        "last_30min_max_mib": max(&tail),
        "last_30min_min_mib": min(&tail),
        "last_30min_span_s": (!tail.is_empty()).then(|| 1800.0_f64.min(last_t - samples[0].0)),
        "max_mib": max(&all),
    })
}

/// RSS in MiB of a process; `None` when `ps` finds no such process.
fn rss_mib(pid: u32) -> Option<f64> {
    shell("ps", &["-o", "rss=", "-p", &pid.to_string()])
        .trim()
        .parse::<f64>()
        .ok()
        .map(|kb| kb / 1024.0)
}

/// What the memory sampler collects: `(s since the start, MiB)` series.
#[derive(Default)]
struct MemorySamples {
    rss: Vec<(f64, f64)>,
    footprint: Vec<(f64, f64)>,
    /// The serve child's DuckDB memory (`/v1/status`), one entry per
    /// sample.
    duckdb: Vec<DuckSample>,
    /// The sum of the memory limits of serve's DuckDB instances.
    limits_total_mib: Option<f64>,
}

/// The `memory` part of serve's `/v1/status`, in MiB.
struct StatusMemory {
    total_mib: f64,
    limits_total_mib: Option<f64>,
    instances: BTreeMap<String, f64>,
    /// The oldest of the ingest instances' samples, in seconds (serve
    /// samples them every 10 s; the query engine is read with the report,
    /// the publisher after each table during a pass).
    ingest_age_s: Option<f64>,
}

/// One sample of the serve child's DuckDB memory, in MiB, at `t` s since
/// the start. `total_mib` includes the publish instance while a pass runs.
#[derive(Debug, Clone)]
struct DuckSample {
    t: f64,
    total_mib: f64,
    instances: BTreeMap<String, f64>,
    ingest_age_s: Option<f64>,
}

fn status_memory(
    http: &reqwest::blocking::Client,
    base: &str,
    token: &str,
) -> Option<StatusMemory> {
    let st: serde_json::Value = http
        .get(format!("{base}/v1/status"))
        .bearer_auth(token)
        .send()
        .ok()?
        .error_for_status()
        .ok()?
        .json()
        .ok()?;
    let m = &st["memory"];
    let mib = |v: &serde_json::Value| v.as_f64().map(|b| b / 1048576.0);
    let instances = m["instances"].as_object()?;
    Some(StatusMemory {
        total_mib: mib(&m["total_bytes"])?,
        limits_total_mib: mib(&m["limits_total_bytes"]),
        instances: instances
            .iter()
            .filter_map(|(k, v)| Some((k.clone(), mib(&v["total_bytes"])?)))
            .collect(),
        ingest_age_s: ["commit", "fold", "maintenance", "snapshots"]
            .iter()
            .filter_map(|k| instances.get(*k)?["age_s"].as_f64())
            .reduce(f64::max),
    })
}

/// The gap series counts as flat when its last-30-minute slope is within
/// two standard errors of zero or below this, in MiB per hour.
const FLAT_GAP_MIB_PER_H: f64 = 100.0;

/// The commit p99 target of the scale runs: no 5-minute window above it.
const COMMIT_P99_TARGET_MS: f64 = 500.0;

/// Whether a `memory_summary` of the gap series is flat (see
/// [`FLAT_GAP_MIB_PER_H`]); `None` without a fit.
fn gap_flat(summary: &serde_json::Value) -> Option<bool> {
    let b = summary["last_30min_slope_mib_per_h"].as_f64()?;
    let se = summary["last_30min_slope_stderr_mib_per_h"].as_f64()?;
    Some(b <= FLAT_GAP_MIB_PER_H || b <= 2.0 * se)
}

/// Median and max of the ingest sample ages, in seconds.
fn age_stats(duckdb: &[DuckSample]) -> Option<(f64, f64)> {
    let mut ages: Vec<f64> = duckdb.iter().filter_map(|d| d.ingest_age_s).collect();
    if ages.is_empty() {
        return None;
    }
    ages.sort_by(f64::total_cmp);
    Some((ages[ages.len() / 2], ages[ages.len() - 1]))
}

/// The memory verdict of a serve run (`memory_ok`): phys_footprint must
/// stay below the sum of the DuckDB memory limits plus 1 GB (1e9 bytes)
/// for the whole run, and phys_footprint minus the DuckDB memory serve
/// reports (`gap`, the publish instance included while a pass runs) must
/// be flat over the last 30 minutes (see [`gap_flat`]). Holds the series
/// too.
fn duckdb_summary(
    footprints: &[(f64, f64)],
    duckdb: &[DuckSample],
    limits_total_mib: Option<f64>,
    from_s: f64,
    to_ms: u64,
) -> serde_json::Value {
    // Both are taken at the same sampling moment, so times match exactly.
    let fp: BTreeMap<u64, f64> = footprints.iter().map(|(t, f)| (t.to_bits(), *f)).collect();
    let gap: Vec<(f64, f64)> = duckdb
        .iter()
        .filter_map(|d| fp.get(&d.t.to_bits()).map(|f| (d.t, f - d.total_mib)))
        .collect();
    // The same without the samples taken during a publish pass, whose
    // instance only exists then.
    let gap_between_passes: Vec<(f64, f64)> = duckdb
        .iter()
        .filter(|d| !d.instances.contains_key("publish"))
        .filter_map(|d| fp.get(&d.t.to_bits()).map(|f| (d.t, f - d.total_mib)))
        .collect();
    let totals: Vec<(f64, f64)> = duckdb.iter().map(|d| (d.t, d.total_mib)).collect();
    let gap_summary = memory_summary(&gap, from_s, to_ms as f64 / 1000.0);
    let duck_summary = memory_summary(&totals, from_s, to_ms as f64 / 1000.0);
    let fp_max = footprints.iter().map(|(_, f)| *f).fold(f64::NAN, f64::max);
    let bound = limits_total_mib.map(|l| l + 1e9 / 1048576.0);
    let below = bound.map(|b| fp_max < b);
    let num = |s: &serde_json::Value, k: &str| s[k].as_f64().unwrap_or(f64::NAN);
    println!(
        "memory duckdb (serve /v1/status): limits total {:.0} MiB, bound (+1 GB) {:.0} MiB, footprint max {fp_max:.0} MiB: {}",
        limits_total_mib.unwrap_or(f64::NAN),
        bound.unwrap_or(f64::NAN),
        match below {
            Some(true) => "below",
            Some(false) => "ABOVE",
            None => "no bound",
        }
    );
    let between_summary = memory_summary(&gap_between_passes, from_s, to_ms as f64 / 1000.0);
    let flat = gap_flat(&gap_summary);
    let ok = below.zip(flat).map(|(b, f)| b && f);
    let ages = age_stats(duckdb);
    let with_publish = duckdb
        .iter()
        .filter(|d| d.instances.contains_key("publish"))
        .count();
    println!(
        "memory duckdb samples: {} ({with_publish} during a publish pass, publish instance included); ingest values are serve's 10 s samples, age median {:.1} s, max {:.1} s, so each gap point lags the footprint by up to that",
        duckdb.len(),
        ages.map_or(f64::NAN, |a| a.0),
        ages.map_or(f64::NAN, |a| a.1),
    );
    println!(
        "memory duckdb total: last 30 min slope {:.1} +- {:.1} MiB/h, max {:.0} MiB | footprint minus duckdb: last 30 min slope {:.1} +- {:.1} MiB/h (R2 {:.2}), min {:.0} max {:.0} MiB: {}",
        num(&duck_summary, "last_30min_slope_mib_per_h"),
        num(&duck_summary, "last_30min_slope_stderr_mib_per_h"),
        num(&duck_summary, "last_30min_max_mib"),
        num(&gap_summary, "last_30min_slope_mib_per_h"),
        num(&gap_summary, "last_30min_slope_stderr_mib_per_h"),
        num(&gap_summary, "last_30min_r2"),
        num(&gap_summary, "last_30min_min_mib"),
        num(&gap_summary, "last_30min_max_mib"),
        match flat {
            Some(true) => "flat",
            Some(false) => "NOT FLAT",
            None => "no fit",
        }
    );
    println!(
        "memory footprint minus duckdb, samples outside publish passes only: last 30 min slope {:.1} +- {:.1} MiB/h (R2 {:.2}, {} samples)",
        num(&between_summary, "last_30min_slope_mib_per_h"),
        num(&between_summary, "last_30min_slope_stderr_mib_per_h"),
        num(&between_summary, "last_30min_r2"),
        between_summary["last_30min_samples"],
    );
    serde_json::json!({
        "limits_total_mib": limits_total_mib,
        "bound_mib": bound,
        "footprint_max_mib": fp_max,
        "footprint_below_bound": below,
        "footprint_minus_duckdb_flat": flat,
        "flat_gap_mib_per_h": FLAT_GAP_MIB_PER_H,
        "memory_ok": ok,
        "samples_with_publish": with_publish,
        "ingest_age_s_median": ages.map(|a| a.0),
        "ingest_age_s_max": ages.map(|a| a.1),
        "duckdb_total": duck_summary,
        "footprint_minus_duckdb": gap_summary,
        "footprint_minus_duckdb_between_passes": between_summary,
        "series": duckdb
            .iter()
            .map(|d| serde_json::json!({
                "t": d.t,
                "total_mib": d.total_mib,
                "instances": d.instances,
                "ingest_age_s": d.ingest_age_s,
            }))
            .collect::<Vec<_>>(),
    })
}

/// Reads serve's commit percentiles of the last 5 minutes into `windows`;
/// a failed read is kept as an entry with `error` and counted in `failed`.
fn sample_commits(
    serve: Option<&ServeProc>,
    started: Instant,
    windows: &mut Vec<serde_json::Value>,
    failed: &mut u32,
    label: &str,
) {
    let Some(sv) = serve.as_ref() else { return };
    let at = started.elapsed().as_secs_f64();
    match sv.status() {
        Ok(st) => {
            let c = &st["commits"];
            println!(
                "[{at:>5.0} s] commits of the last 5 min ({label}): {} p50 {:.0} ms p95 {:.0} ms p99 {:.0} ms max {:.0} ms",
                c["count"],
                c["p50_ms"].as_f64().unwrap_or(f64::NAN),
                c["p95_ms"].as_f64().unwrap_or(f64::NAN),
                c["p99_ms"].as_f64().unwrap_or(f64::NAN),
                c["max_ms"].as_f64().unwrap_or(f64::NAN)
            );
            let mut c = c.clone();
            c["at_s"] = at.into();
            c["label"] = label.into();
            windows.push(c);
        }
        Err(e) => {
            println!(
                "[{at:>5.0} s] commits of the last 5 min ({label}): status read failed: {e:#}"
            );
            *failed += 1;
            windows
                .push(serde_json::json!({ "at_s": at, "label": label, "error": format!("{e:#}") }));
        }
    }
}

/// `phys_footprint` in MiB of a process, from `footprint` (macOS). Unlike
/// RSS it counts dirty pages that the kernel compressed or swapped out, so
/// memory compression under load cannot make it drop. `None` elsewhere or
/// when the process is gone.
fn footprint_mib(pid: u32) -> Option<f64> {
    if !cfg!(target_os = "macos") {
        return None;
    }
    let out = shell(
        "footprint",
        &["-p", &pid.to_string(), "-f", "bytes", "--noCategories"],
    );
    out.lines()
        .find_map(|l| l.trim().strip_prefix("phys_footprint:"))
        .and_then(|v| v.trim().trim_end_matches('B').trim().parse::<f64>().ok())
        .map(|b| b / 1048576.0)
}

/// (RSS in MiB, CPU percent) of a process.
fn usage(pid: u32) -> (f64, f64) {
    let pid = pid.to_string();
    let out = shell("ps", &["-o", "rss=,%cpu=", "-p", &pid]);
    let mut parts = out.split_whitespace();
    let rss = parts
        .next()
        .and_then(|v| v.parse::<f64>().ok())
        .unwrap_or(0.0);
    let cpu = parts
        .next()
        .and_then(|v| v.parse::<f64>().ok())
        .unwrap_or(0.0);
    (rss / 1024.0, cpu)
}

/// A catalog statement seen running for a while (by its longest sighting).
#[derive(Debug, Clone)]
struct PgSlow {
    at: Instant,
    ms: f64,
    wait: String,
    query: String,
}

/// Watches the catalog database every 100 ms for statements running over
/// 500 ms; one entry per (pid, query start), with the longest duration
/// seen and the wait events seen.
/// Also samples, every second, the autovacuum and autoanalyze counts of
/// the catalog's inlined data tables and returns each increase with its
/// time.
type Analyzed = Vec<(Instant, String, &'static str)>;

fn pg_watch(
    url: String,
    stop: Arc<AtomicBool>,
) -> std::thread::JoinHandle<(Vec<PgSlow>, Analyzed)> {
    std::thread::spawn(move || {
        let mut seen: HashMap<(i32, String), PgSlow> = HashMap::new();
        let mut counts: HashMap<String, (i64, i64)> = HashMap::new();
        let mut analyzed: Analyzed = Vec::new();
        let mut next_counts = Instant::now();
        let Ok(mut pg) = postgres::Client::connect(&url, postgres::NoTls) else {
            return (Vec::new(), Vec::new());
        };
        while !stop.load(Ordering::SeqCst) {
            if Instant::now() >= next_counts {
                next_counts = Instant::now() + Duration::from_secs(1);
                let rows = pg.query(
                    "SELECT relname::text, autovacuum_count, autoanalyze_count FROM pg_stat_user_tables \
                     WHERE relname LIKE 'ducklake_inlined%'",
                    &[],
                );
                if let Ok(rows) = rows {
                    for r in rows {
                        let name: String = r.get(0);
                        let now = (r.get::<_, i64>(1), r.get::<_, i64>(2));
                        if let Some(old) = counts.insert(name.clone(), now) {
                            if now.0 > old.0 {
                                analyzed.push((Instant::now(), name.clone(), "vacuum"));
                            }
                            if now.1 > old.1 {
                                analyzed.push((Instant::now(), name, "analyze"));
                            }
                        }
                    }
                }
            }
            let rows = pg.query(
                "SELECT pid, query_start::text, \
                   (extract(epoch FROM clock_timestamp() - query_start) * 1000)::float8, \
                   coalesce(wait_event_type || ':' || wait_event, 'cpu'), left(regexp_replace(query, '\\s+', ' ', 'g'), 140) \
                 FROM pg_stat_activity \
                 WHERE datname = current_database() AND pid <> pg_backend_pid() AND state = 'active' \
                   AND clock_timestamp() - query_start > interval '500 milliseconds'",
                &[],
            );
            if let Ok(rows) = rows {
                for r in rows {
                    let key = (r.get::<_, i32>(0), r.get::<_, String>(1));
                    let ms: f64 = r.get(2);
                    let wait: String = r.get(3);
                    let e = seen.entry(key).or_insert_with(|| PgSlow {
                        at: Instant::now() - Duration::from_secs_f64(ms / 1000.0),
                        ms,
                        wait: String::new(),
                        query: r.get(4),
                    });
                    e.ms = e.ms.max(ms);
                    if !e.wait.split(',').any(|w| w == wait) {
                        if !e.wait.is_empty() {
                            e.wait.push(',');
                        }
                        e.wait.push_str(&wait);
                    }
                }
            }
            std::thread::sleep(Duration::from_millis(100));
        }
        let mut out: Vec<PgSlow> = seen.into_values().collect();
        out.sort_by(|a, b| b.ms.total_cmp(&a.ms));
        (out, analyzed)
    })
}

/// Bytes DuckDB holds for `conn`'s instance.
fn lake_mem_total(conn: &Connection) -> i64 {
    herdlake_lake::duckdb_memory(conn)
        .map(|t| t.iter().map(|(_, b)| b).sum())
        .unwrap_or(0)
}

fn pct(sorted: &[f64], p: f64) -> f64 {
    if sorted.is_empty() {
        return f64::NAN;
    }
    let i = ((sorted.len() as f64 - 1.0) * p).round() as usize;
    sorted[i.min(sorted.len() - 1)]
}

fn summary(name: &str, mut v: Vec<f64>) -> String {
    v.sort_by(f64::total_cmp);
    let mean = if v.is_empty() {
        f64::NAN
    } else {
        v.iter().sum::<f64>() / v.len() as f64
    };
    format!(
        "{name}: n={} p50={:.0} p95={:.0} p99={:.0} max={:.0} mean={:.0} (ms)",
        v.len(),
        pct(&v, 0.5),
        pct(&v, 0.95),
        pct(&v, 0.99),
        v.last().copied().unwrap_or(f64::NAN),
        mean
    )
}

/// Creates the databases: `t0`..`t9 (id INTEGER PRIMARY KEY, v TEXT,
/// n INTEGER)` with `rows_per_db / 10` rows each, in WAL mode.
fn create_dbs(dir: &Path, a: &Args) -> Result<()> {
    let per_table = a.rows_per_db / TABLES;
    let threads = a.writers.max(4);
    let handles: Vec<JoinHandle<Result<()>>> = (0..threads)
        .map(|k| {
            let dir = dir.to_owned();
            let dbs = a.dbs;
            std::thread::spawn(move || {
                for i in (k..dbs).step_by(threads) {
                    let conn = rusqlite::Connection::open(dir.join(format!("{}.db", db_name(i))))?;
                    conn.execute_batch("PRAGMA journal_mode = WAL; BEGIN")?;
                    for t in 0..TABLES {
                        conn.execute_batch(&format!(
                            "CREATE TABLE t{t} (id INTEGER PRIMARY KEY, v TEXT, n INTEGER)"
                        ))?;
                        let mut st = conn
                            .prepare(&format!("INSERT INTO t{t} (id, v, n) VALUES (?1, ?2, 0)"))?;
                        for id in 1..=per_table as i64 {
                            st.execute(rusqlite::params![id, format!("r{i}-{t}-{id}")])?;
                        }
                    }
                    conn.execute_batch("COMMIT")?;
                }
                Ok(())
            })
        })
        .collect();
    for h in handles {
        h.join()
            .map_err(|_| anyhow::anyhow!("a create thread panicked"))??;
    }
    Ok(())
}

fn layouts(conn: &Connection) -> Result<Vec<TableLayout>> {
    let catalog = Catalog::new(conn);
    (0..TABLES)
        .map(|t| {
            catalog
                .layout(SOURCE, &format!("t{t}"))?
                .with_context(|| format!("lake table t{t} missing"))
        })
        .collect()
}

fn lake_count(conn: &Connection) -> Result<i64> {
    let catalog = Catalog::new(conn);
    let mut total = 0;
    for t in 0..TABLES {
        let Some(l) = catalog.layout(SOURCE, &format!("t{t}"))? else {
            return Ok(-1);
        };
        let n: i64 = conn.query_row(
            &format!("SELECT count(*) FROM ({})", current_sql(&l)),
            [],
            |r| r.get(0),
        )?;
        total += n;
    }
    Ok(total)
}

/// One sampled `t0` update: database index, row id, the `n` written and
/// when the source commit returned.
#[derive(Debug, Clone, Copy)]
struct Sample {
    db: usize,
    id: i64,
    n: i64,
    at: Instant,
}

#[derive(Default)]
struct WriteStats {
    txs: AtomicU64,
    changes: AtomicU64,
    noops: AtomicU64,
    errors: AtomicU64,
    /// Largest delay of a write behind its schedule, microseconds.
    max_lag_us: AtomicU64,
    late_txs: AtomicU64,
}

#[allow(clippy::too_many_arguments)]
fn writer(
    k: usize,
    a: Args,
    dir: PathBuf,
    start: Instant,
    seq: Arc<AtomicU64>,
    samples: Arc<Mutex<Vec<Sample>>>,
    stats: Arc<WriteStats>,
    stop: Arc<AtomicBool>,
) -> Result<()> {
    let per_table = (a.rows_per_db / TABLES) as i64;
    let mine: Vec<usize> = (k..a.dbs).step_by(a.writers).collect();
    let mut conns = Vec::with_capacity(mine.len());
    for &i in &mine {
        let c = rusqlite::Connection::open(dir.join(format!("{}.db", db_name(i))))?;
        c.busy_timeout(Duration::from_secs(10))?;
        c.set_prepared_statement_cache_capacity(64);
        conns.push(c);
    }
    // Highest id per table and database, for inserts and random picks.
    let mut max_id = vec![[per_table; TABLES]; mine.len()];
    let mut rng = Rng(0x9E37_79B9_7F4A_7C15 ^ (k as u64 + 1).wrapping_mul(0xA24B_AED4_963E_E407));
    let p_sample = a.probes_per_s / a.dbs as f64;
    for sec in 0.. {
        for (j, &i) in mine.iter().enumerate() {
            if stop.load(Ordering::Relaxed) {
                return Ok(());
            }
            let due =
                start + Duration::from_secs(sec) + Duration::from_secs_f64(i as f64 / a.dbs as f64);
            let now = Instant::now();
            if due > now {
                std::thread::sleep(due - now);
            } else {
                let lag = (now - due).as_micros() as u64;
                stats.max_lag_us.fetch_max(lag, Ordering::Relaxed);
                if lag > 1_000_000 {
                    stats.late_txs.fetch_add(1, Ordering::Relaxed);
                }
            }
            let c = &conns[j];
            let id0 = 1 + rng.below(per_table as u64) as i64;
            let n = seq.fetch_add(1, Ordering::Relaxed) as i64 + 1;
            let t = 1 + rng.below((TABLES - 1) as u64) as usize;
            let roll = rng.unit();
            let ids = &mut max_id[j];
            let tx = (|| -> rusqlite::Result<(usize, usize)> {
                c.execute_batch("BEGIN IMMEDIATE")?;
                let a1 = c
                    .prepare_cached("UPDATE t0 SET n = ?1, v = ?2 WHERE id = ?3")?
                    .execute(rusqlite::params![n, format!("u{n}"), id0])?;
                let a2 = if roll < 0.25 {
                    let id = ids[t] + 1;
                    let r = c
                        .prepare_cached(&format!(
                            "INSERT INTO t{t} (id, v, n) VALUES (?1, ?2, ?3)"
                        ))?
                        .execute(rusqlite::params![id, format!("i{n}"), n])?;
                    ids[t] = id;
                    r
                } else if roll < 0.85 {
                    let id = 1 + rng.below(ids[t] as u64) as i64;
                    c.prepare_cached(&format!("UPDATE t{t} SET v = ?1, n = ?2 WHERE id = ?3"))?
                        .execute(rusqlite::params![format!("u{n}"), n, id])?
                } else {
                    let id = 1 + rng.below(ids[t] as u64) as i64;
                    c.prepare_cached(&format!("DELETE FROM t{t} WHERE id = ?1"))?
                        .execute(rusqlite::params![id])?
                };
                c.execute_batch("COMMIT")?;
                Ok((a1, a2))
            })();
            match tx {
                Ok((a1, a2)) => {
                    let at = Instant::now();
                    stats.txs.fetch_add(1, Ordering::Relaxed);
                    stats.changes.fetch_add((a1 + a2) as u64, Ordering::Relaxed);
                    stats
                        .noops
                        .fetch_add((2 - a1 - a2) as u64, Ordering::Relaxed);
                    if rng.unit() < p_sample {
                        samples.lock().unwrap().push(Sample {
                            db: i,
                            id: id0,
                            n,
                            at,
                        });
                    }
                }
                Err(e) => {
                    let _ = c.execute_batch("ROLLBACK");
                    if stats.errors.fetch_add(1, Ordering::Relaxed) < 5 {
                        eprintln!("write to {} failed: {e}", db_name(i));
                    }
                }
            }
        }
    }
    unreachable!("the writer loop ends through the stop flag")
}

fn unix_ns(t: SystemTime) -> u128 {
    t.duration_since(UNIX_EPOCH).map_or(0, |d| d.as_nanos())
}

/// Child mode: runs the writers on the schedule the parent gave, prints
/// every sample as `s <db> <id> <n> <unix ns>` and the counters as
/// `t <txs> <changes> <noops> <errors> <max lag us> <late txs>` about every
/// 100 ms, and stops when its stdin closes.
fn writer_child(a: &Args, c: &ChildArgs) -> Result<()> {
    let (ref_i, ref_s) = (Instant::now(), unix_ns(SystemTime::now()));
    let ahead = c.start_unix_ns.saturating_sub(ref_s);
    let start = ref_i + Duration::from_nanos(u64::try_from(ahead).unwrap_or(u64::MAX));
    let seq = Arc::new(AtomicU64::new(0));
    let samples = Arc::new(Mutex::new(Vec::new()));
    let stats = Arc::new(WriteStats::default());
    let stop = Arc::new(AtomicBool::new(false));
    {
        let stop = stop.clone();
        std::thread::spawn(move || {
            let mut sink = String::new();
            while std::io::stdin().read_line(&mut sink).is_ok_and(|n| n > 0) {
                sink.clear();
            }
            stop.store(true, Ordering::SeqCst);
        });
    }
    let writers: Vec<JoinHandle<Result<()>>> = (0..a.writers)
        .map(|k| {
            let (a, dir, seq, samples, stats, stop) = (
                a.clone(),
                c.dir.clone(),
                seq.clone(),
                samples.clone(),
                stats.clone(),
                stop.clone(),
            );
            std::thread::spawn(move || writer(k, a, dir, start, seq, samples, stats, stop))
        })
        .collect();
    let out = std::io::stdout();
    let report = |last: bool| -> Result<()> {
        let mut out = out.lock();
        for s in std::mem::take(&mut *samples.lock().unwrap()) {
            let at = ref_s + s.at.saturating_duration_since(ref_i).as_nanos();
            writeln!(out, "s {} {} {} {at}", s.db, s.id, s.n)?;
        }
        writeln!(
            out,
            "t {} {} {} {} {} {}{}",
            stats.txs.load(Ordering::Relaxed),
            stats.changes.load(Ordering::Relaxed),
            stats.noops.load(Ordering::Relaxed),
            stats.errors.load(Ordering::Relaxed),
            stats.max_lag_us.load(Ordering::Relaxed),
            stats.late_txs.load(Ordering::Relaxed),
            if last { " end" } else { "" }
        )?;
        out.flush()?;
        Ok(())
    };
    while writers.iter().any(|w| !w.is_finished()) {
        report(false)?;
        std::thread::sleep(Duration::from_millis(100));
    }
    let mut failed = None;
    for w in writers {
        match w.join() {
            Ok(Ok(())) => {}
            Ok(Err(e)) => failed = Some(format!("{e:#}")),
            Err(_) => failed = Some("a writer panicked".to_owned()),
        }
    }
    report(true)?;
    if let Some(f) = failed {
        bail!("writer failed: {f}");
    }
    Ok(())
}

/// The writer child process, seen from the parent.
struct Writers {
    child: Child,
    stdin: Option<ChildStdin>,
    reader: Option<JoinHandle<()>>,
}

impl Writers {
    fn spawn(
        a: &Args,
        dir: &Path,
        start: SystemTime,
        samples: Arc<Mutex<Vec<Sample>>>,
        stats: Arc<WriteStats>,
    ) -> Result<Self> {
        let mut child = Command::new(std::env::current_exe()?)
            .args([
                "--writer-child",
                "--dir",
                &dir.display().to_string(),
                "--dbs",
                &a.dbs.to_string(),
                "--writers",
                &a.writers.to_string(),
                "--rows-per-db",
                &a.rows_per_db.to_string(),
                "--probes-per-s",
                &a.probes_per_s.to_string(),
                "--start-unix-ns",
                &unix_ns(start).to_string(),
            ])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .context("starting the writer process")?;
        let stdin = child.stdin.take();
        let stdout = child.stdout.take().context("writer stdout")?;
        let reader = std::thread::spawn(move || {
            let (ref_i, ref_s) = (Instant::now(), unix_ns(SystemTime::now()));
            let to_instant = |ns: u128| {
                if ns >= ref_s {
                    ref_i + Duration::from_nanos(u64::try_from(ns - ref_s).unwrap_or(u64::MAX))
                } else {
                    ref_i
                        .checked_sub(Duration::from_nanos(
                            u64::try_from(ref_s - ns).unwrap_or(u64::MAX),
                        ))
                        .unwrap_or(ref_i)
                }
            };
            for line in std::io::BufReader::new(stdout).lines() {
                let Ok(line) = line else { break };
                let f: Vec<&str> = line.split_whitespace().collect();
                match f.first() {
                    Some(&"s") if f.len() == 5 => {
                        let (Ok(db), Ok(id), Ok(n), Ok(at)) = (
                            f[1].parse(),
                            f[2].parse(),
                            f[3].parse(),
                            f[4].parse::<u128>(),
                        ) else {
                            continue;
                        };
                        samples.lock().unwrap().push(Sample {
                            db,
                            id,
                            n,
                            at: to_instant(at),
                        });
                    }
                    Some(&"t") if f.len() >= 7 => {
                        let v: Vec<u64> = f[1..7].iter().filter_map(|x| x.parse().ok()).collect();
                        if v.len() == 6 {
                            stats.txs.store(v[0], Ordering::Relaxed);
                            stats.changes.store(v[1], Ordering::Relaxed);
                            stats.noops.store(v[2], Ordering::Relaxed);
                            stats.errors.store(v[3], Ordering::Relaxed);
                            stats.max_lag_us.store(v[4], Ordering::Relaxed);
                            stats.late_txs.store(v[5], Ordering::Relaxed);
                        }
                    }
                    _ => {}
                }
            }
        });
        Ok(Self {
            child,
            stdin,
            reader: Some(reader),
        })
    }

    fn pid(&self) -> u32 {
        self.child.id()
    }

    fn ended(&mut self) -> bool {
        let ended = !matches!(self.child.try_wait(), Ok(None));
        if ended {
            WRITER_PID.store(0, Ordering::SeqCst);
        }
        ended
    }

    /// Stops the writers and waits for their last samples.
    fn stop(mut self) -> Result<()> {
        drop(self.stdin.take());
        let status = self.child.wait();
        WRITER_PID.store(0, Ordering::SeqCst);
        let status = status?;
        if let Some(r) = self.reader.take() {
            let _ = r.join();
        }
        if !status.success() {
            bail!("the writer process failed: {status}");
        }
        Ok(())
    }
}

impl Drop for Writers {
    fn drop(&mut self) {
        if matches!(self.child.try_wait(), Ok(None)) {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
        WRITER_PID.store(0, Ordering::SeqCst);
    }
}

struct ProbeResult {
    /// (when the sample was written, ms until visible).
    visible_ms: Vec<(Instant, f64)>,
    query_ms: Vec<f64>,
    unseen: usize,
}

/// Probes the pending samples every [`PROBE_EVERY`] until `writers_done`
/// and nothing is pending, or `deadline` after `writers_done`.
fn probe(
    conn: Connection,
    t0: TableLayout,
    samples: Arc<Mutex<Vec<Sample>>>,
    writers_done: Arc<AtomicBool>,
    deadline: Duration,
    memory: Arc<AtomicI64>,
) -> Result<ProbeResult> {
    let cur = current_sql(&t0);
    let mut next_memory = Instant::now();
    let mut pending: Vec<Sample> = Vec::new();
    let mut out = ProbeResult {
        visible_ms: Vec::new(),
        query_ms: Vec::new(),
        unseen: 0,
    };
    let mut done_at: Option<Instant> = None;
    loop {
        if interrupted() {
            break;
        }
        let tick = Instant::now();
        if tick >= next_memory {
            next_memory = tick + Duration::from_secs(10);
            memory.store(lake_mem_total(&conn), Ordering::Relaxed);
        }
        let done = writers_done.load(Ordering::SeqCst);
        pending.append(&mut samples.lock().unwrap());
        if done {
            let at = *done_at.get_or_insert(tick);
            if pending.is_empty() {
                break;
            }
            if at.elapsed() > deadline {
                out.unseen = pending.len();
                break;
            }
        }
        if !pending.is_empty() {
            let filter = pending
                .iter()
                .map(|s| format!("(_hl_db = '{}' AND id = {})", db_name(s.db), s.id))
                .collect::<Vec<_>>()
                .join(" OR ");
            let started = Instant::now();
            let mut st =
                conn.prepare(&format!("SELECT _hl_db, id, n FROM ({cur}) WHERE {filter}"))?;
            let seen: HashMap<(String, i64), i64> = st
                .query_map([], |r| Ok(((r.get(0)?, r.get(1)?), r.get(2)?)))?
                .collect::<Result<_, _>>()?;
            out.query_ms.push(started.elapsed().as_secs_f64() * 1000.0);
            pending.retain(|s| {
                let visible = seen.get(&(db_name(s.db), s.id)).is_some_and(|n| *n >= s.n);
                if visible {
                    out.visible_ms.push((
                        s.at,
                        started.saturating_duration_since(s.at).as_secs_f64() * 1000.0,
                    ));
                }
                !visible
            });
        }
        let spent = tick.elapsed();
        if spent < PROBE_EVERY {
            std::thread::sleep(PROBE_EVERY - spent);
        }
    }
    Ok(out)
}

type Row = (i64, Option<String>, Option<i64>);

/// Compares every row of every table with the lake. Returns the number of
/// differing rows and a few examples (keys only).
fn verify(conn: &Connection, dir: &Path, a: &Args) -> Result<(usize, usize, Vec<String>)> {
    let layouts = layouts(conn)?;
    let mut rows = 0;
    let mut diffs = 0;
    let mut examples = Vec::new();
    for (t, layout) in layouts.iter().enumerate() {
        let mut lake: BTreeMap<(String, i64), (Option<String>, Option<i64>)> = BTreeMap::new();
        let mut st = conn.prepare(&format!(
            "SELECT _hl_db, id, v, n FROM ({})",
            current_sql(layout)
        ))?;
        let mut q = st.query([])?;
        while let Some(r) = q.next()? {
            lake.insert((r.get(0)?, r.get(1)?), (r.get(2)?, r.get(3)?));
        }
        for i in 0..a.dbs {
            let name = db_name(i);
            let c = rusqlite::Connection::open_with_flags(
                dir.join(format!("{name}.db")),
                rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
            )?;
            let mut st = c.prepare(&format!("SELECT id, v, n FROM t{t}"))?;
            let src: Vec<Row> = st
                .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
                .collect::<Result<_, _>>()?;
            for (id, v, n) in src {
                rows += 1;
                match lake.remove(&(name.clone(), id)) {
                    Some(l) if l == (v.clone(), n) => {}
                    other => {
                        diffs += 1;
                        if examples.len() < 10 {
                            let what = if other.is_some() {
                                "differs"
                            } else {
                                "missing"
                            };
                            examples.push(format!("t{t} {name} id {id} {what}"));
                        }
                    }
                }
            }
        }
        for (db, id) in lake.keys() {
            diffs += 1;
            if examples.len() < 10 {
                examples.push(format!("t{t} {db} id {id} extra in the lake"));
            }
        }
    }
    Ok((rows, diffs, examples))
}

/// What opening a source database costs the poller, which opens one
/// connection per poll: the schema (tables plus capture triggers) is parsed
/// on the first statement. Measured on one thread, so without contention.
fn parse_cost(dir: &Path, a: &Args) -> Result<()> {
    let n = a.dbs.min(50);
    let mut ms = Vec::with_capacity(n);
    let mut size = (0i64, 0i64);
    for i in 0..n {
        let t = Instant::now();
        let c = rusqlite::Connection::open_with_flags(
            dir.join(format!("{}.db", db_name(i))),
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )?;
        size = c.query_row(
            "SELECT count(*), sum(length(sql)) FROM sqlite_schema",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        ms.push(t.elapsed().as_secs_f64() * 1000.0);
    }
    ms.sort_by(f64::total_cmp);
    println!(
        "source open + schema parse, one thread: p50 {:.2} ms, max {:.2} ms ({} schema objects, {} bytes of SQL per database)",
        pct(&ms, 0.5),
        ms.last().copied().unwrap_or(f64::NAN),
        size.0,
        size.1
    );
    Ok(())
}

/// Bucket of the local SeaweedFS (`validation/compose.yml`) and its
/// credentials.
const SEAWEED_BUCKET: &str = "herdlake-test-lake";
const SEAWEED_ENDPOINT: &str = "127.0.0.1:34900";
const SEAWEED_KEY: &str = "local";
const SEAWEED_SECRET: &str = "local-secret";
const ICEBERG_URI: &str = "http://127.0.0.1:34902";
const ICEBERG_TOKEN: &str = "hl-test-catalog-token-5f1c";

/// The values of the repository `.env` (no shell expansion). Values are
/// never printed.
fn read_dotenv() -> Result<HashMap<String, String>> {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../.env");
    let text =
        std::fs::read_to_string(&path).with_context(|| format!("reading {}", path.display()))?;
    Ok(text
        .lines()
        .filter_map(|l| {
            let l = l.trim().strip_prefix("export ").unwrap_or(l.trim());
            let (k, v) = l.split_once('=')?;
            let v = v.trim().trim_matches(|c| c == '"' || c == '\'');
            (!k.starts_with('#')).then(|| (k.trim().to_owned(), v.to_owned()))
        })
        .collect())
}

/// What `--s3` resolved to: the `[lake.s3]` text, the data path, and how to
/// remove the files afterwards.
struct S3Plan {
    data_path: String,
    lake_s3: String,
    /// Seaweed prefix to delete at the end (R2 files are never deleted
    /// automatically).
    cleanup_prefix: Option<String>,
}

fn s3_plan(target: S3Target, run_id: &str, endpoint: Option<&str>) -> Result<S3Plan> {
    let endpoint = endpoint.unwrap_or(SEAWEED_ENDPOINT);
    match target {
        S3Target::Seaweed => Ok(S3Plan {
            data_path: format!("s3://{SEAWEED_BUCKET}/{run_id}/"),
            lake_s3: format!(
                "[lake.s3]\nkey_id = {SEAWEED_KEY:?}\nsecret = {SEAWEED_SECRET:?}\nendpoint = {endpoint:?}\nregion = \"us-east-1\"\nurl_style = \"path\"\nuse_ssl = false\n"
            ),
            cleanup_prefix: Some(format!("s3://{SEAWEED_BUCKET}/{run_id}/")),
        }),
        S3Target::R2 => {
            let env = read_dotenv()?;
            let get = |k: &str| {
                env.get(k)
                    .filter(|v| !v.is_empty())
                    .cloned()
                    .with_context(|| format!("{k} is missing in the repository .env"))
            };
            let bucket = get("R2_BUCKET")?;
            if !bucket.starts_with("herdlake-test-") {
                bail!(
                    "refusing to write to an R2 bucket whose name does not start with herdlake-test-"
                );
            }
            let endpoint = get("R2_ENDPOINT")?;
            let endpoint = endpoint
                .trim_start_matches("https://")
                .trim_end_matches('/')
                .to_owned();
            Ok(S3Plan {
                data_path: format!("s3://{bucket}/{run_id}/"),
                lake_s3: format!(
                    "[lake.s3]\nkey_id = {:?}\nsecret = {:?}\nendpoint = {endpoint:?}\nregion = \"auto\"\nurl_style = \"path\"\nuse_ssl = true\n",
                    get("R2_ACCESS_KEY_ID")?,
                    get("R2_SECRET_ACCESS_KEY")?
                ),
                cleanup_prefix: None,
            })
        }
    }
}

/// Deletes the objects under a SeaweedFS prefix this run created, with the
/// AWS CLI when it is installed. Returns what happened.
fn seaweed_cleanup(prefix: &str) -> String {
    let out = Command::new("aws")
        .args([
            "--endpoint-url",
            &format!("http://{SEAWEED_ENDPOINT}"),
            "s3",
            "rm",
            prefix,
            "--recursive",
            "--only-show-errors",
        ])
        .env("AWS_ACCESS_KEY_ID", SEAWEED_KEY)
        .env("AWS_SECRET_ACCESS_KEY", SEAWEED_SECRET)
        .env("AWS_DEFAULT_REGION", "us-east-1")
        .output();
    match out {
        Ok(o) if o.status.success() => format!("removed {prefix}"),
        Ok(o) => format!(
            "could not remove {prefix}: {}",
            String::from_utf8_lossy(&o.stderr).trim()
        ),
        Err(e) => format!("could not remove {prefix}: aws CLI not usable ({e})"),
    }
}

/// Drops the Iceberg tables and the namespaces of one run from the local
/// REST catalog (best effort); returns how many tables went.
fn iceberg_cleanup(prefix: &str) -> String {
    let Ok(http) = reqwest::blocking::Client::builder()
        .timeout(Duration::from_secs(60))
        .build()
    else {
        return "no http client".into();
    };
    let get = |url: String| {
        http.get(url)
            .bearer_auth(ICEBERG_TOKEN)
            .send()
            .ok()
            .and_then(|r| r.json::<serde_json::Value>().ok())
    };
    let Some(namespaces) = get(format!("{ICEBERG_URI}/v1/namespaces")) else {
        return "could not list namespaces".into();
    };
    let mut dropped = 0;
    let mut spaces = 0;
    for ns in namespaces["namespaces"].as_array().into_iter().flatten() {
        let Some(name) = ns[0].as_str().filter(|n| n.starts_with(prefix)) else {
            continue;
        };
        if let Some(tables) = get(format!("{ICEBERG_URI}/v1/namespaces/{name}/tables")) {
            for t in tables["identifiers"].as_array().into_iter().flatten() {
                if let Some(t) = t["name"].as_str() {
                    let r = http
                        .delete(format!(
                            "{ICEBERG_URI}/v1/namespaces/{name}/tables/{t}?purgeRequested=true"
                        ))
                        .bearer_auth(ICEBERG_TOKEN)
                        .send();
                    if r.is_ok_and(|r| r.status().is_success()) {
                        dropped += 1;
                    }
                }
            }
        }
        let r = http
            .delete(format!("{ICEBERG_URI}/v1/namespaces/{name}"))
            .bearer_auth(ICEBERG_TOKEN)
            .send();
        if r.is_ok_and(|r| r.status().is_success()) {
            spaces += 1;
        }
    }
    format!("dropped {dropped} Iceberg tables and {spaces} namespaces under {prefix}")
}

/// The config text of the run.
fn config_text(
    a: &Args,
    catalog_url: &str,
    data_dir: &Path,
    dbs_dir: &Path,
    s3: Option<&S3Plan>,
    iceberg_prefix: &str,
    tokens: Option<(&str, &str)>,
) -> String {
    let data_path = s3.map_or_else(
        || format!("{}/", data_dir.display()),
        |s| s.data_path.clone(),
    );
    let mut t = format!("[lake]\ncatalog = {catalog_url:?}\ndata_path = {data_path:?}\n");
    // The serve child reads only the file, so the limit must be in it.
    if let Some(m) = &a.memory_limit {
        t += &format!("memory_limit = {m:?}\n");
    }
    t += "\n";
    if let Some(s) = s3 {
        t += &s.lake_s3;
        t += "\n";
    }
    if let Some((query, admin)) = tokens {
        t += &format!(
            "[server]\nlisten = \"127.0.0.1:0\"\npg_listen = \"127.0.0.1:0\"\nquery_token = {query:?}\nadmin_token = {admin:?}\n\n"
        );
    }
    if let Some(m) = &a.query_memory_limit {
        t += &format!("[query]\nmemory_limit = {m:?}\n\n");
    }
    if a.publish {
        t += &format!(
            "[iceberg]\nuri = {ICEBERG_URI:?}\nwarehouse = \"herdlake\"\ntoken = {ICEBERG_TOKEN:?}\nnamespace_prefix = {iceberg_prefix:?}\ninterval_s = 60\n\n[iceberg.s3]\nkey_id = {SEAWEED_KEY:?}\nsecret = {SEAWEED_SECRET:?}\nendpoint = {SEAWEED_ENDPOINT:?}\nregion = \"us-east-1\"\nurl_style = \"path\"\nuse_ssl = false\n\n"
        );
    }
    t += &format!(
        "[[source]]\nname = {SOURCE:?}\nkind = \"sqlite\"\npath = {:?}\nmatch = \"*\"\nauto_install = true\n",
        dbs_dir.display().to_string()
    );
    t
}

/// A `herdlake serve` child process.
struct ServeProc {
    child: Child,
    base: String,
    query_token: String,
    admin_token: String,
    log: PathBuf,
    http: reqwest::blocking::Client,
}

impl ServeProc {
    fn start(config: &Path, log: &Path, query_token: &str, admin_token: &str) -> Result<Self> {
        let bin = std::env::current_exe()?
            .parent()
            .context("no executable directory")?
            .join("herdlake");
        if !bin.exists() {
            bail!(
                "{} not found: build it first (cargo build --release -p herdlake)",
                bin.display()
            );
        }
        let out = std::fs::File::create(log)?;
        let mut child = Command::new(bin)
            .arg("serve")
            .arg("-c")
            .arg(config)
            .env("NO_COLOR", "1")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(out)
            .spawn()
            .context("starting herdlake serve")?;
        let began = Instant::now();
        let addr = loop {
            let text = std::fs::read_to_string(log).unwrap_or_default();
            if let Some(at) = text.rfind("listening on ") {
                let rest = &text[at + "listening on ".len()..];
                let end = rest
                    .find(|c: char| c.is_whitespace() || c == '"')
                    .unwrap_or(rest.len());
                if let Ok(addr) = rest[..end].parse::<std::net::SocketAddr>() {
                    break addr;
                }
            }
            if interrupted() {
                let _ = child.kill();
                let _ = child.wait();
                bail!("interrupted by a signal");
            }
            if let Ok(Some(st)) = child.try_wait() {
                bail!("serve exited at start ({st}); log tail:\n{}", log_tail(log));
            }
            if began.elapsed() > Duration::from_secs(120) {
                let _ = child.kill();
                bail!(
                    "serve did not log its address; log tail:\n{}",
                    log_tail(log)
                );
            }
            std::thread::sleep(Duration::from_millis(100));
        };
        Ok(Self {
            child,
            base: format!("http://{addr}"),
            query_token: query_token.to_owned(),
            admin_token: admin_token.to_owned(),
            log: log.to_owned(),
            http: reqwest::blocking::Client::builder()
                .timeout(Duration::from_secs(30))
                .build()?,
        })
    }

    fn pid(&self) -> u32 {
        self.child.id()
    }

    /// The exit status text once the process ended.
    fn exited(&mut self) -> Option<String> {
        match self.child.try_wait() {
            Ok(None) => None,
            Ok(Some(s)) => {
                SERVE_PID.store(0, Ordering::SeqCst);
                Some(format!("serve exited: {s}"))
            }
            Err(e) => Some(format!("serve state unknown: {e}")),
        }
    }

    fn status(&self) -> Result<serde_json::Value> {
        let r = self
            .http
            .get(format!("{}/v1/status", self.base))
            .bearer_auth(&self.admin_token)
            .send()?
            .error_for_status()?;
        Ok(r.json()?)
    }

    /// SIGTERM and wait; returns the exit text and the time it took.
    fn stop(&mut self) -> (String, f64) {
        let t = Instant::now();
        let _ = Command::new("kill")
            .args(["-TERM", &self.child.id().to_string()])
            .status();
        loop {
            if let Ok(Some(s)) = self.child.try_wait() {
                SERVE_PID.store(0, Ordering::SeqCst);
                return (format!("{s}"), t.elapsed().as_secs_f64());
            }
            if t.elapsed() > Duration::from_secs(120) {
                let _ = self.child.kill();
                let _ = self.child.wait();
                SERVE_PID.store(0, Ordering::SeqCst);
                return ("killed after 120 s".into(), t.elapsed().as_secs_f64());
            }
            std::thread::sleep(Duration::from_millis(100));
        }
    }
}

impl Drop for ServeProc {
    fn drop(&mut self) {
        if matches!(self.child.try_wait(), Ok(None)) {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
        SERVE_PID.store(0, Ordering::SeqCst);
    }
}

/// The last lines of a log file (it never holds a token or a credential).
fn log_tail(log: &Path) -> String {
    let text = std::fs::read_to_string(log).unwrap_or_default();
    let lines: Vec<&str> = text.lines().collect();
    lines[lines.len().saturating_sub(40)..].join("\n")
}

/// What one query client saw.
#[derive(Default)]
struct QueryStats {
    ms: Vec<f64>,
    errors: u64,
    /// First few error descriptions (status or transport kind only).
    examples: Vec<String>,
}

/// Cross-tenant aggregates over the views of the `scale` source.
const QUERIES: [&str; 4] = [
    "SELECT count(*) AS c, sum(n) AS s FROM scale.t0",
    "SELECT _hl_tenant, count(*) AS c, max(n) AS m FROM scale.t1 GROUP BY 1 ORDER BY c DESC, 1 LIMIT 20",
    "SELECT count(DISTINCT _hl_tenant) AS tenants, avg(n) AS a FROM scale.t2 WHERE n > 0",
    "SELECT _hl_tenant, sum(n) AS s FROM scale.t3 GROUP BY 1 ORDER BY s DESC, 1 LIMIT 10",
];

/// `n` threads that loop [`QUERIES`] over `/v1/query` until `stop`.
fn query_clients(
    n: usize,
    base: &str,
    token: &str,
    stop: Arc<AtomicBool>,
) -> Vec<JoinHandle<QueryStats>> {
    (0..n)
        .map(|k| {
            let (base, token, stop) = (base.to_owned(), token.to_owned(), stop.clone());
            std::thread::spawn(move || {
                let mut st = QueryStats::default();
                let Ok(http) = reqwest::blocking::Client::builder()
                    .timeout(Duration::from_secs(60))
                    .build()
                else {
                    st.errors += 1;
                    return st;
                };
                let mut i = k;
                while !stop.load(Ordering::SeqCst) {
                    let sql = QUERIES[i % QUERIES.len()];
                    i += 1;
                    let t = Instant::now();
                    let r = http
                        .post(format!("{base}/v1/query"))
                        .bearer_auth(&token)
                        .json(&serde_json::json!({ "sql": sql }))
                        .send();
                    let ok = match r {
                        Ok(r) if r.status().is_success() => r.bytes().is_ok(),
                        Ok(r) => {
                            if st.examples.len() < 5 {
                                st.examples.push(format!("HTTP {}", r.status()));
                            }
                            false
                        }
                        Err(e) => {
                            if st.examples.len() < 5 {
                                st.examples.push(format!(
                                    "transport error (timeout {}, connect {})",
                                    e.is_timeout(),
                                    e.is_connect()
                                ));
                            }
                            false
                        }
                    };
                    if ok {
                        st.ms.push(t.elapsed().as_secs_f64() * 1000.0);
                    } else {
                        st.errors += 1;
                        std::thread::sleep(Duration::from_millis(200));
                    }
                }
                st
            })
        })
        .collect()
}

/// Percentiles of a sample as JSON (milliseconds).
fn dist(mut v: Vec<f64>) -> serde_json::Value {
    v.sort_by(f64::total_cmp);
    if v.is_empty() {
        return serde_json::json!({
            "n": 0, "p50_ms": null, "p95_ms": null, "p99_ms": null, "max_ms": null, "mean_ms": null
        });
    }
    let mean = v.iter().sum::<f64>() / v.len() as f64;
    let j = |x: f64| (x * 10.0).round() / 10.0;
    serde_json::json!({
        "n": v.len(),
        "p50_ms": j(pct(&v, 0.5)),
        "p95_ms": j(pct(&v, 0.95)),
        "p99_ms": j(pct(&v, 0.99)),
        "max_ms": j(v[v.len() - 1]),
        "mean_ms": j(mean),
    })
}

fn polls(h: &IngestHandle) -> (u64, u64, u64) {
    let mut polls = 0;
    let mut changes = 0;
    let mut errors = 0;
    for (_, s) in h.stats() {
        for d in s.dbs.values() {
            polls += d.polls;
            changes += d.changes;
            errors += d.errors;
        }
    }
    (polls, changes, errors)
}

fn main() -> Result<()> {
    // As `herdlake serve` does. SAFETY: first thing in main, no other
    // thread exists yet.
    let memstatus_off = unsafe { herdlake_sources::disable_sqlite_memstatus() };
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "warn".into()),
        )
        .with_writer(std::io::stderr)
        .init();
    let a = args()?;
    if let Some(c) = &a.child {
        return writer_child(&a, c);
    }
    for sig in [2, 15] {
        // SAFETY: the handler only stores into an atomic.
        unsafe { signal_hook_registry::register(sig, on_signal) }
            .context("installing the signal handler")?;
    }
    println!("p2_scale {a:?}");
    println!("load average before: {}", load_avg());
    println!("SQLite memory statistics off: {memstatus_off}");
    let tmp = tempfile::Builder::new()
        .prefix("herdlake-test-p2scale-")
        .tempdir()?;
    let result = run(&a, tmp.path());
    println!("load average after: {}", load_avg());
    drop(tmp);
    result
}

fn unix_ms() -> u128 {
    unix_ns(SystemTime::now()) / 1_000_000
}

fn run(a: &Args, root: &Path) -> Result<()> {
    let dir = root.join("dbs");
    std::fs::create_dir_all(&dir)?;
    let data = root.join("data");
    std::fs::create_dir_all(&data)?;
    let t = Instant::now();
    create_dbs(&dir, a)?;
    println!(
        "created {} databases, {} rows, in {:.1} s",
        a.dbs,
        a.dbs * (a.rows_per_db / TABLES) * TABLES,
        t.elapsed().as_secs_f64()
    );

    let catalog = TestDb::new()?;
    let pg_version = postgres::Client::connect(&catalog.url, postgres::NoTls)
        .and_then(|mut c| c.query_one("SHOW server_version", &[]))
        .map(|r| r.get::<_, String>(0))
        .unwrap_or_else(|_| "unknown".to_owned());
    let mut machine = machine();
    machine["postgres"] = pg_version.into();
    println!(
        "machine: {} | {} cores | {} GB | {} | PostgreSQL {}",
        machine["cpu"].as_str().unwrap_or_default(),
        machine["cores"],
        machine["memory_gb"],
        machine["os"].as_str().unwrap_or_default(),
        machine["postgres"].as_str().unwrap_or_default()
    );
    if a.pg_explain {
        // Only sessions of this test database load auto_explain; the
        // plans go to the server log.
        let name = catalog
            .url
            .rsplit('/')
            .next()
            .unwrap_or_default()
            .to_owned();
        let admin = catalog
            .url
            .rsplit_once('/')
            .map(|(b, _)| b)
            .unwrap_or_default();
        let mut pg = postgres::Client::connect(&format!("{admin}/postgres"), postgres::NoTls)?;
        pg.batch_execute(&format!(
            "ALTER DATABASE {name} SET session_preload_libraries = 'auto_explain';
             ALTER DATABASE {name} SET auto_explain.log_min_duration = '300ms';
             ALTER DATABASE {name} SET auto_explain.log_analyze = on;
             ALTER DATABASE {name} SET auto_explain.log_buffers = on;
             ALTER DATABASE {name} SET auto_explain.log_nested_statements = on;
             ALTER DATABASE {name} SET log_min_duration_statement = '300ms';"
        ))?;
        println!("auto_explain on for {name}");
    }
    let stamp = unix_ms();
    let run_id = format!("herdlake-test-p2scale-{}-{stamp}", std::process::id());
    let iceberg_prefix = format!("herdlake-test-bench-{stamp}-");
    if a.s3_endpoint.is_some() && a.s3 != Some(S3Target::Seaweed) {
        bail!("--s3-endpoint needs --s3 seaweed");
    }
    let s3 =
        a.s3.map(|t| s3_plan(t, &run_id, a.s3_endpoint.as_deref()))
            .transpose()?;
    let tokens = a.serve.then(|| {
        (
            format!("q{}", uuid::Uuid::new_v4().simple()),
            format!("a{}", uuid::Uuid::new_v4().simple()),
        )
    });
    let cfg_path = root.join("herdlake.toml");
    std::fs::write(
        &cfg_path,
        config_text(
            a,
            &catalog.url,
            &data,
            &dir,
            s3.as_ref(),
            &iceberg_prefix,
            tokens.as_ref().map(|(q, ad)| (q.as_str(), ad.as_str())),
        ),
    )?;
    if let Ok(c) = std::ffi::CString::new(cfg_path.as_os_str().as_encoded_bytes()) {
        let _ = CONFIG_PATH.set(c);
    }
    {
        // The file may hold object store credentials.
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&cfg_path, std::fs::Permissions::from_mode(0o600))?;
    }
    let mut config: Config = herdlake_core::load_config(&cfg_path)?;
    // Neither the in-process ingest nor the writer child reads the file
    // again; `herdlake serve` reads it once at start (removed below, once it
    // is up).
    if !a.serve {
        let _ = std::fs::remove_file(&cfg_path);
    }
    if let Some(m) = &a.memory_limit {
        config.lake.memory_limit = m.clone();
    }
    if let Some(f) = a.fold_interval_ms {
        config.ingest.fold_interval_ms = f;
    }
    println!(
        "config: memory_limit={} commit_interval_ms={} fold_interval_ms={} offsets_compact_interval_s={} min_interval_ms={} concurrency={} flush_rows={} maintenance_interval_s={}",
        config.lake.memory_limit,
        config.ingest.commit_interval_ms,
        config.ingest.fold_interval_ms,
        config.ingest.offsets_compact_interval_s,
        config.sources[0].min_interval_ms,
        config.sources[0].concurrency,
        config.maintenance.flush_rows,
        config.maintenance.maintenance_interval_s
    );
    println!(
        "lake data: {}; serve child: {}; query clients: {}; iceberg publish: {}; memory sampling: {}",
        match a.s3 {
            None => "local directory".to_owned(),
            Some(S3Target::Seaweed) => "SeaweedFS (127.0.0.1:34900)".to_owned(),
            Some(S3Target::R2) => "R2".to_owned(),
        },
        a.serve,
        a.query_clients,
        a.publish,
        a.sample_memory_s
            .map_or("off".to_owned(), |s| format!("every {s} s"))
    );

    let started = Instant::now();
    // Memory and CPU of the measured process (the serve child, or this
    // process without `--serve`) and of the writer process, and the
    // machine's load, sampled every few seconds. The measured process is
    // known once it has started.
    let measured_pid = Arc::new(AtomicU32::new(0));
    let monitor_stop = Arc::new(AtomicBool::new(false));
    let writer_pid = Arc::new(AtomicU32::new(0));
    let window_from_ms = Arc::new(AtomicU64::new(u64::MAX));
    let window_to_ms = Arc::new(AtomicU64::new(u64::MAX));
    let monitor = {
        let (stop, writer_pid, measured) = (
            monitor_stop.clone(),
            writer_pid.clone(),
            measured_pid.clone(),
        );
        std::thread::spawn(move || {
            let mut peak: f64 = 0.0;
            let mut next_line = Instant::now();
            while !stop.load(Ordering::SeqCst) {
                let pid = measured.load(Ordering::SeqCst);
                let (rss, cpu) = if pid == 0 { (0.0, 0.0) } else { usage(pid) };
                peak = peak.max(rss);
                if Instant::now() >= next_line {
                    let w = writer_pid.load(Ordering::SeqCst);
                    let writers = if w == 0 {
                        String::new()
                    } else {
                        let (wr, wc) = usage(w);
                        format!(" | writers rss {wr:.0} MiB cpu {wc:.0}%")
                    };
                    println!(
                        "[{:>5.0} s] ingest rss {:.0} MiB (peak {:.0}) cpu {:.0}%{writers} | load {}",
                        started.elapsed().as_secs_f64(),
                        rss,
                        peak,
                        cpu,
                        load_avg()
                    );
                    next_line += Duration::from_secs(60);
                }
                std::thread::sleep(SAMPLE_EVERY);
            }
            peak
        })
    };
    let sampler_stop = Arc::new(AtomicBool::new(false));
    // `/v1/status` of the serve child (base URL, admin token), for the
    // DuckDB memory it reports.
    let status_target: Arc<Mutex<Option<(String, String)>>> = Arc::new(Mutex::new(None));
    let sampler = a.sample_memory_s.map(|every| {
        let (stop, measured, target) = (
            sampler_stop.clone(),
            measured_pid.clone(),
            status_target.clone(),
        );
        std::thread::spawn(move || {
            // RSS, phys_footprint and the serve child's DuckDB memory,
            // sampled at the same moments.
            let mut s = MemorySamples::default();
            let http = reqwest::blocking::Client::builder()
                .timeout(Duration::from_secs(5))
                .build()
                .ok();
            let mut next = Instant::now();
            while !stop.load(Ordering::SeqCst) {
                if Instant::now() >= next {
                    next += Duration::from_secs(every);
                    let pid = measured.load(Ordering::SeqCst);
                    if let Some(rss) = (pid != 0).then(|| rss_mib(pid)).flatten() {
                        let t = started.elapsed().as_secs_f64();
                        s.rss.push((t, rss));
                        if let Some(f) = footprint_mib(pid) {
                            s.footprint.push((t, f));
                        }
                        let target = target.lock().unwrap_or_else(|e| e.into_inner()).clone();
                        if let (Some((base, token)), Some(http)) = (target, http.as_ref())
                            && let Some(m) = status_memory(http, &base, &token)
                        {
                            s.limits_total_mib = m.limits_total_mib.or(s.limits_total_mib);
                            s.duckdb.push(DuckSample {
                                t,
                                total_mib: m.total_mib,
                                instances: m.instances,
                                ingest_age_s: m.ingest_age_s,
                            });
                        }
                    }
                }
                std::thread::sleep(Duration::from_millis(200));
            }
            s
        })
    });

    let mut report = serde_json::Map::new();
    report.insert("machine".into(), machine);
    report.insert("args".into(), format!("{a:?}").into());
    report.insert(
        "mode".into(),
        if a.serve { "serve-child" } else { "in-process" }.into(),
    );
    report.insert(
        "storage".into(),
        match a.s3 {
            None => "local",
            Some(S3Target::Seaweed) => "seaweed",
            Some(S3Target::R2) => "r2",
        }
        .into(),
    );

    let mut serve: Option<ServeProc> = None;
    let mut handle: Option<IngestHandle> = None;
    let started_ok: Result<()> = (|| {
        if let Some((q, ad)) = &tokens {
            let p = ServeProc::start(&cfg_path, &root.join("serve.log"), q, ad)?;
            // serve loads its config once, before it listens.
            let _ = std::fs::remove_file(&cfg_path);
            measured_pid.store(p.pid(), Ordering::SeqCst);
            *status_target.lock().unwrap_or_else(|e| e.into_inner()) =
                Some((p.base.clone(), p.admin_token.clone()));
            SERVE_PID.store(p.pid(), Ordering::SeqCst);
            serve = Some(p);
        } else {
            handle = Some(Ingest::start(config.clone())?);
            measured_pid.store(std::process::id(), Ordering::SeqCst);
        }
        Ok(())
    })();
    let result = started_ok.and_then(|()| {
        drive(
            a,
            &dir,
            &config,
            handle.as_ref(),
            &mut serve,
            started,
            &writer_pid,
            &window_from_ms,
            &window_to_ms,
            &iceberg_prefix,
            &mut report,
        )
    });
    let t = Instant::now();
    // Stop sampling before the measured process goes away.
    sampler_stop.store(true, Ordering::SeqCst);
    let samples = sampler.map(|s| s.join().unwrap_or_default());
    let shut = if let Some(h) = handle.take() {
        h.shutdown()
    } else if let Some(sv) = serve.as_mut() {
        let (exit, secs) = sv.stop();
        println!("serve stopped: {exit} after {secs:.1} s");
        report.insert("serve_exit".into(), exit.clone().into());
        if exit == "exit status: 0" {
            Ok(())
        } else if result.is_err() {
            println!("serve log tail:\n{}", log_tail(&sv.log));
            Ok(())
        } else {
            Err(anyhow::anyhow!("serve did not stop cleanly: {exit}"))
        }
    } else {
        Ok(())
    };
    println!("shutdown in {:.1} s", t.elapsed().as_secs_f64());
    monitor_stop.store(true, Ordering::SeqCst);
    let peak = monitor.join().unwrap_or(0.0);
    println!("peak rss of the measured process {peak:.0} MiB");
    report.insert("peak_rss_mib".into(), peak.round().into());
    if let Some(MemorySamples {
        rss: samples,
        footprint: footprints,
        duckdb,
        limits_total_mib,
    }) = samples
    {
        let from = window_from_ms.load(Ordering::SeqCst);
        let to = window_to_ms.load(Ordering::SeqCst);
        let from_s = if from == u64::MAX {
            0.0
        } else {
            from as f64 / 1000.0
        };
        let mut m = memory_summary(&samples, from_s, to as f64 / 1000.0);
        let f = memory_summary(&footprints, from_s, to as f64 / 1000.0);
        for (name, s) in [("rss", &m), ("phys_footprint", &f)] {
            let num = |k: &str| s[k].as_f64().unwrap_or(f64::NAN);
            println!(
                "memory {name}: {} samples | slope {:.1} MiB/h over the measured window ({:.1} MiB/h whole run) | last 30 min: slope {:.1} +- {:.1} MiB/h (R2 {:.2}, {} samples), max {:.0} min {:.0} MiB",
                s["samples"],
                num("slope_mib_per_h_measured_window"),
                num("slope_mib_per_h_whole_run"),
                num("last_30min_slope_mib_per_h"),
                num("last_30min_slope_stderr_mib_per_h"),
                num("last_30min_r2"),
                s["last_30min_samples"],
                num("last_30min_max_mib"),
                num("last_30min_min_mib")
            );
        }
        m["phys_footprint"] = f;
        if !duckdb.is_empty() {
            m["duckdb"] = duckdb_summary(&footprints, &duckdb, limits_total_mib, from_s, to);
        }
        // The series themselves, (s since the start, MiB), so a verdict can
        // be checked afterwards.
        m["rss_series"] = serde_json::json!(samples);
        m["phys_footprint_series"] = serde_json::json!(footprints);
        report.insert("memory".into(), m);
    }
    // Cleanup of what this run left in the local object store and catalog.
    let mut cleanup = Vec::new();
    if a.publish {
        cleanup.push(iceberg_cleanup(&iceberg_prefix));
    }
    if let Some(prefix) = s3.as_ref().and_then(|s| s.cleanup_prefix.as_deref()) {
        cleanup.push(seaweed_cleanup(prefix));
    }
    if a.s3 == Some(S3Target::R2) {
        cleanup.push(format!(
            "R2 objects left under s3://<bucket>/{run_id}/ (never deleted automatically)"
        ));
    }
    for c in &cleanup {
        println!("cleanup: {c}");
    }
    report.insert("cleanup".into(), cleanup.into());
    // `ok` is correctness (the run, the comparisons, the shutdown); the
    // memory and commit latency criteria are separate (null when not
    // measured).
    let ok = result.is_ok() && shut.is_ok();
    let memory_ok = report
        .get("memory")
        .and_then(|m| m["duckdb"]["memory_ok"].as_bool());
    let commit_p99_ok = report
        .get("commit_windows")
        .and_then(|c| c["worst_p99_ms"].as_f64())
        .map(|p99| p99 <= COMMIT_P99_TARGET_MS);
    let show = |v: Option<bool>| v.map_or("not measured".to_owned(), |v| v.to_string());
    println!(
        "verdict: ok (correctness) {ok}; memory_ok {}; commit_p99_ok (worst 5-min p99 <= {COMMIT_P99_TARGET_MS:.0} ms) {}",
        show(memory_ok),
        show(commit_p99_ok)
    );
    report.insert("ok".into(), ok.into());
    report.insert("memory_ok".into(), memory_ok.into());
    report.insert("commit_p99_ok".into(), commit_p99_ok.into());
    if let Err(e) = &result {
        report.insert("error".into(), format!("{e:#}").into());
    }
    let out = a.out.clone().unwrap_or_else(|| {
        Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../target")
            .join(format!("p2_scale-{stamp}.json"))
    });
    std::fs::write(
        &out,
        serde_json::to_string_pretty(&serde_json::Value::Object(report))?,
    )
    .with_context(|| format!("writing {}", out.display()))?;
    println!("result: {}", out.display());
    drop(catalog);
    result.and(shut)
}

/// Source errors and loop restarts of the serve child, from `/v1/status`.
fn st_errors(sv: &ServeProc) -> serde_json::Value {
    sv.status().map_or(serde_json::Value::Null, |st| {
        serde_json::json!({
            "source_errors": st["sources"][0]["errors"].clone(),
            "restarts": st["sources"][0]["restarts"].clone(),
        })
    })
}

/// The first fatal problem of the measured process, if any.
fn fatal(handle: Option<&IngestHandle>, serve: &mut Option<ServeProc>) -> Option<String> {
    if interrupted() {
        return Some("interrupted by a signal".to_owned());
    }
    match (handle, serve) {
        (Some(h), _) => h.fatal(),
        (None, Some(s)) => s.exited(),
        (None, None) => None,
    }
}

/// (polls, changes, errors) of the source, from the handle or `/v1/status`.
fn counters(handle: Option<&IngestHandle>, serve: &Option<ServeProc>) -> (u64, u64, u64) {
    if let Some(h) = handle {
        return polls(h);
    }
    let Some(Ok(st)) = serve.as_ref().map(ServeProc::status) else {
        return (0, 0, 0);
    };
    let src = &st["sources"][0];
    (
        src["polls"].as_u64().unwrap_or(0),
        src["changes"].as_u64().unwrap_or(0),
        src["errors"].as_u64().unwrap_or(0),
    )
}

fn uv() -> String {
    std::env::var("UV").unwrap_or_else(|_| {
        let local = format!(
            "{}/.local/bin/uv",
            std::env::var("HOME").unwrap_or_default()
        );
        if Path::new(&local).exists() {
            local
        } else {
            "uv".to_owned()
        }
    })
}

/// Dumps the Iceberg table `name` (`namespace.table`) to the Parquet file
/// `out` with PyIceberg (`iceberg_check.py`); returns its JSON summary
/// (`rows`, `delete_files`).
fn iceberg_dump(name: &str, out: &Path) -> Result<serde_json::Value> {
    let o = Command::new(uv())
        .args([
            "run",
            "--no-project",
            "--quiet",
            "--with",
            "pyiceberg[pyarrow]",
            "python",
            "-I",
            concat!(env!("CARGO_MANIFEST_DIR"), "/iceberg_check.py"),
            "dump",
            name,
        ])
        .arg(out)
        .envs([
            ("ICEBERG_URI", ICEBERG_URI),
            ("ICEBERG_WAREHOUSE", "herdlake"),
            ("ICEBERG_TOKEN", ICEBERG_TOKEN),
            ("S3_ENDPOINT", &format!("http://{SEAWEED_ENDPOINT}")),
            ("S3_KEY", SEAWEED_KEY),
            ("S3_SECRET", SEAWEED_SECRET),
            ("S3_REGION", "us-east-1"),
        ])
        .output()
        .context("uv is needed to read Iceberg tables")?;
    if !o.status.success() {
        bail!(
            "reading Iceberg table {name} failed: {}",
            String::from_utf8_lossy(&o.stderr)
                .lines()
                .last()
                .unwrap_or("")
        );
    }
    Ok(serde_json::from_str(
        String::from_utf8_lossy(&o.stdout).trim(),
    )?)
}

/// Compares the published Iceberg tables with the lake: the current state
/// (`_hl_db, id, v, n, _hl_seq`) and the change log (`_hl_db, _hl_seq,
/// _hl_batch, op, pk`) of every table, as multisets.
fn iceberg_matches_lake(conn: &Connection, prefix: &str, work: &Path) -> Result<serde_json::Value> {
    std::fs::create_dir_all(work)?;
    let (mut rows, mut differing, mut deletes, mut tables) = (0i64, 0i64, 0i64, 0);
    let mut details = Vec::new();
    for (t, layout) in layouts(conn)?.iter().enumerate() {
        let plans = [
            (
                format!("t{t}"),
                format!(
                    "SELECT _hl_db, id, v, n, _hl_seq FROM ({})",
                    current_sql(layout)
                ),
                "_hl_db, id, v, n, _hl_seq",
            ),
            (
                format!("t{t}_changes"),
                format!(
                    "SELECT _hl_db, _hl_seq, _hl_batch, op, pk FROM {}",
                    layout.log
                ),
                "_hl_db, _hl_seq, _hl_batch, op, pk",
            ),
        ];
        for (table, lake_sql, cols) in plans {
            let path = work.join(format!("{table}.parquet"));
            let summary = iceberg_dump(&format!("{prefix}{SOURCE}.{table}"), &path)?;
            let file = format!("read_parquet('{}')", path.display());
            let count =
                |sql: String| -> Result<i64> { Ok(conn.query_row(&sql, [], |r| r.get(0))?) };
            let missing = count(format!(
                "SELECT count(*) FROM ({lake_sql} EXCEPT ALL SELECT {cols} FROM {file})"
            ))?;
            let extra = count(format!(
                "SELECT count(*) FROM (SELECT {cols} FROM {file} EXCEPT ALL {lake_sql})"
            ))?;
            let n = summary["rows"].as_i64().unwrap_or(-1);
            let d = summary["delete_files"].as_i64().unwrap_or(-1);
            rows += n;
            differing += missing + extra;
            deletes += d;
            tables += 1;
            details.push(serde_json::json!({
                "table": table, "rows": n, "missing_in_iceberg": missing,
                "extra_in_iceberg": extra, "delete_files": d,
            }));
            std::fs::remove_file(&path)?;
        }
    }
    Ok(serde_json::json!({
        "tables": tables,
        "rows": rows,
        "differing_rows": differing,
        "delete_files": deletes,
        "per_table": details,
    }))
}

#[allow(clippy::too_many_arguments)]
fn drive(
    a: &Args,
    dir: &Path,
    config: &Config,
    handle: Option<&IngestHandle>,
    serve: &mut Option<ServeProc>,
    started: Instant,
    writer_pid: &AtomicU32,
    window_from_ms: &AtomicU64,
    window_to_ms: &AtomicU64,
    iceberg_prefix: &str,
    report: &mut serde_json::Map<String, serde_json::Value>,
) -> Result<()> {
    let expected = (a.dbs * (a.rows_per_db / TABLES) * TABLES) as i64;
    // With `--serve`, `--memory-limit` is the serve child's; the reader,
    // the prober and the final comparisons keep the default limit, so a
    // small limit under test does not starve them.
    let harness_lake = if a.serve {
        herdlake_core::config::LakeSection {
            memory_limit: "1GB".to_owned(),
            ..config.lake.clone()
        }
    } else {
        config.lake.clone()
    };
    let reader = open_lake(&harness_lake, Role::Commit)?;

    // Initial snapshots.
    let mut last_print = Instant::now();
    loop {
        if let Some(f) = fatal(handle, serve) {
            bail!("ingest failed: {f}");
        }
        // Without the in-process handle the row count alone decides.
        let live = handle.map_or(a.dbs, |h| {
            h.stats()
                .iter()
                .flat_map(|(_, s)| s.dbs.values())
                .filter(|d| d.status == Status::Live)
                .count()
        });
        let count = lake_count(&reader)?;
        if live == a.dbs && count == expected {
            break;
        }
        if last_print.elapsed() >= Duration::from_secs(30) {
            println!(
                "[{:>5.0} s] initial sync: {live}/{} live, {count}/{expected} rows",
                started.elapsed().as_secs_f64(),
                a.dbs
            );
            last_print = Instant::now();
        }
        std::thread::sleep(Duration::from_secs(2));
    }
    println!(
        "initial sync done in {:.1} s ({expected} rows, {} databases)",
        started.elapsed().as_secs_f64(),
        a.dbs
    );
    report.insert(
        "initial_sync_s".into(),
        started.elapsed().as_secs_f64().into(),
    );
    report.insert("dbs".into(), a.dbs.into());
    report.insert("rows_per_db".into(), a.rows_per_db.into());
    report.insert("window_s_requested".into(), a.seconds.into());
    parse_cost(dir, a)?;
    // Let the first maintenance rounds flush the snapshot rows.
    for _ in 0..150 {
        if interrupted() {
            bail!("interrupted by a signal");
        }
        std::thread::sleep(Duration::from_millis(100));
    }

    let t0 = layouts(&reader)?.remove(0);
    let samples = Arc::new(Mutex::new(Vec::new()));
    let writers_done = Arc::new(AtomicBool::new(false));
    let probe_memory = Arc::new(AtomicI64::new(0));
    let prober = {
        let conn = open_lake(&harness_lake, Role::Commit)?;
        let (samples, done, mem) = (samples.clone(), writers_done.clone(), probe_memory.clone());
        std::thread::spawn(move || probe(conn, t0, samples, done, Duration::from_secs(120), mem))
    };

    let write_start_wall = SystemTime::now() + Duration::from_millis(500);
    let write_start = Instant::now() + Duration::from_millis(500);
    let wstats = Arc::new(WriteStats::default());
    let per_db_idle: HashMap<String, u64> = handle
        .map(|h| {
            h.stats()
                .into_iter()
                .flat_map(|(_, s)| s.dbs.into_iter().map(|(n, d)| (n, d.changes)))
                .collect()
        })
        .unwrap_or_default();
    let idle_changes = counters(handle, serve).1;
    println!(
        "[{:>5.0} s] writing {} changes/s",
        started.elapsed().as_secs_f64(),
        2 * a.dbs,
    );
    let mut writers = Writers::spawn(a, dir, write_start_wall, samples.clone(), wstats.clone())?;
    writer_pid.store(writers.pid(), Ordering::SeqCst);
    WRITER_PID.store(writers.pid(), Ordering::SeqCst);
    let pg_stop = Arc::new(AtomicBool::new(false));
    let pg_watch = pg_watch(config.lake.catalog.clone(), pg_stop.clone());

    // Warm-up: idle databases are polled with a backoff (up to
    // max_interval_s), so the first writes wait for the next backed-off
    // poll. The measurement starts once every database has had a poll that
    // read changes.
    let mut failed = None;
    let warm_began = Instant::now();
    let warm = loop {
        if let Some(f) = fatal(handle, serve) {
            failed = Some(f);
            break Instant::now();
        }
        if writers.ended() {
            failed = Some("the writer process ended early".to_owned());
            break Instant::now();
        }
        let cold = match handle {
            Some(h) => h
                .stats()
                .into_iter()
                .flat_map(|(_, s)| s.dbs.into_iter())
                .filter(|(n, d)| per_db_idle.get(n).is_none_or(|c| d.changes <= *c))
                .count(),
            // Per-database counts are not available over `/v1/status`: the
            // warm-up ends once as many changes were read as there are
            // databases (every database writes twice a second), or after
            // 5 minutes.
            None => {
                let read = counters(handle, serve).1.saturating_sub(idle_changes);
                usize::from(read < a.dbs as u64 && warm_began.elapsed() < Duration::from_secs(300))
            }
        };
        if cold == 0 {
            break Instant::now();
        }
        std::thread::sleep(if handle.is_some() {
            Duration::from_millis(200)
        } else {
            Duration::from_secs(1)
        });
    };
    window_from_ms.store(started.elapsed().as_millis() as u64, Ordering::SeqCst);
    report.insert(
        "warmup_s".into(),
        warm.saturating_duration_since(write_start)
            .as_secs_f64()
            .into(),
    );
    let query_stop = Arc::new(AtomicBool::new(false));
    let queriers = match serve.as_ref() {
        Some(sv) if a.query_clients > 0 => query_clients(
            a.query_clients,
            &sv.base,
            &sv.query_token,
            query_stop.clone(),
        ),
        _ => Vec::new(),
    };
    println!(
        "[{:>5.0} s] warm-up: every database read its first change {:.1} s after the writes began; measuring {} s",
        started.elapsed().as_secs_f64(),
        warm.saturating_duration_since(write_start).as_secs_f64(),
        a.seconds
    );
    let (polls0, changes0, errors0) = counters(handle, serve);
    let txs0 = wstats.txs.load(Ordering::Relaxed);
    let end = warm + Duration::from_secs(a.seconds);
    let mut next_memory = Instant::now();
    // serve keeps the commit durations of the last 5 minutes: one sample
    // of its percentiles per 5 minutes covers every commit of the window.
    // A failed read is kept as null, and counted, so a gap is visible.
    let mut commit_windows: Vec<serde_json::Value> = Vec::new();
    let mut commit_reads_failed = 0u32;
    let mut next_commits = warm + COMMIT_WINDOW;
    while failed.is_none() && Instant::now() < end {
        if Instant::now() >= next_commits {
            next_commits += COMMIT_WINDOW;
            sample_commits(
                serve.as_ref(),
                started,
                &mut commit_windows,
                &mut commit_reads_failed,
                "window",
            );
        }
        if Instant::now() >= next_memory {
            next_memory += Duration::from_secs(60);
            let (rss, _) = usage(serve.as_ref().map_or(std::process::id(), ServeProc::pid));
            let mut line = format!(
                "[{:>5.0} s] memory: rss {rss:.0} MiB; duckdb MiB:",
                started.elapsed().as_secs_f64()
            );
            let mut sum = 0;
            for (role, tags) in handle.map(|h| h.lake_memory()).unwrap_or_default() {
                let total: i64 = tags.iter().map(|(_, b)| b).sum();
                sum += total;
                let top: Vec<String> = tags
                    .iter()
                    .take(3)
                    .map(|(t, b)| format!("{t} {}", b >> 20))
                    .collect();
                line += &format!(" {role} {} ({})", total >> 20, top.join(", "));
            }
            let reader_mem = lake_mem_total(&reader);
            let probe_mem = probe_memory.load(Ordering::Relaxed);
            sum += reader_mem + probe_mem;
            line += &format!(
                " bench reader {} probe {}; total {}",
                reader_mem >> 20,
                probe_mem >> 20,
                sum >> 20
            );
            println!("{line}");
        }
        if let Some(f) = fatal(handle, serve) {
            failed = Some(f);
        } else if writers.ended() {
            failed = Some("the writer process ended early".to_owned());
        }
        std::thread::sleep(Duration::from_millis(500));
    }
    // The final read covers the last 5 minutes, including the part after
    // the last periodic sample.
    sample_commits(
        serve.as_ref(),
        started,
        &mut commit_windows,
        &mut commit_reads_failed,
        "final",
    );
    if !commit_windows.is_empty() {
        let worst = |k: &str| {
            commit_windows
                .iter()
                .filter_map(|c| c[k].as_f64())
                .fold(0.0, f64::max)
        };
        println!(
            "commits per 5 min ({} reads, {commit_reads_failed} failed): worst 5-min p95 {:.0} ms, worst 5-min p99 {:.0} ms, max {:.0} ms",
            commit_windows.len(),
            worst("p95_ms"),
            worst("p99_ms"),
            worst("max_ms")
        );
        report.insert(
            "commit_windows".into(),
            serde_json::json!({
                "windows": commit_windows,
                "failed_reads": commit_reads_failed,
                "worst_p95_ms": worst("p95_ms"),
                "worst_p99_ms": worst("p99_ms"),
                "max_ms": worst("max_ms"),
            }),
        );
    }
    let (polls1, changes1, errors1) = counters(handle, serve);
    let txs1 = wstats.txs.load(Ordering::Relaxed);
    let window = warm.elapsed().as_secs_f64();
    window_to_ms.store(started.elapsed().as_millis() as u64, Ordering::SeqCst);
    query_stop.store(true, Ordering::SeqCst);
    let mut qstats = QueryStats::default();
    for q in queriers {
        let q = q
            .join()
            .map_err(|_| anyhow::anyhow!("a query client panicked"))?;
        qstats.ms.extend(q.ms);
        qstats.errors += q.errors;
        qstats.examples.extend(q.examples);
    }
    if let Err(e) = writers.stop() {
        failed.get_or_insert(format!("{e:#}"));
    }
    writer_pid.store(0, Ordering::SeqCst);
    WRITER_PID.store(0, Ordering::SeqCst);
    writers_done.store(true, Ordering::SeqCst);
    let probes = prober
        .join()
        .map_err(|_| anyhow::anyhow!("the probe thread panicked"))??;
    if let Some(f) = failed {
        bail!("run failed: {f}");
    }

    pg_stop.store(true, Ordering::SeqCst);
    let (pg_slow, analyzed) = pg_watch.join().unwrap_or_default();
    let commits: Vec<CommitTime> = handle
        .map(|h| {
            h.commit_times()
                .into_iter()
                .filter(|c| c.at >= warm && c.at <= end)
                .collect()
        })
        .unwrap_or_default();
    println!("--- results (window of {window:.0} s after warm-up) ---");
    println!(
        "writes: {} transactions in the window ({:.0} tx/s), {} in all; {} row changes ({} no-op picks), {} errors, max lag {:.0} ms, {} tx over 1 s late",
        txs1 - txs0,
        (txs1 - txs0) as f64 / window,
        wstats.txs.load(Ordering::Relaxed),
        wstats.changes.load(Ordering::Relaxed),
        wstats.noops.load(Ordering::Relaxed),
        wstats.errors.load(Ordering::Relaxed),
        wstats.max_lag_us.load(Ordering::Relaxed) as f64 / 1000.0,
        wstats.late_txs.load(Ordering::Relaxed),
    );
    let dpolls = polls1 - polls0;
    println!(
        "polls: {dpolls} in the window, {:.0}/s, mean poll period per database {:.2} s; changes read {}; turn errors {}",
        dpolls as f64 / window,
        a.dbs as f64 * window / dpolls.max(1) as f64,
        changes1 - changes0,
        errors1 - errors0
    );
    let in_window: Vec<f64> = probes
        .visible_ms
        .iter()
        .filter(|(at, _)| *at >= warm && *at <= end)
        .map(|(_, ms)| *ms)
        .collect();
    let warmup: Vec<f64> = probes
        .visible_ms
        .iter()
        .filter(|(at, _)| *at < warm)
        .map(|(_, ms)| *ms)
        .collect();
    let in_window_ms = in_window.clone();
    println!(
        "{}",
        summary(
            "visibility in the window (source commit -> current_sql)",
            in_window
        )
    );
    println!("{}", summary("visibility during warm-up", warmup));
    println!(
        "probes never seen within 120 s after the writers ended: {}",
        probes.unseen
    );
    println!("{}", summary("probe query time", probes.query_ms.clone()));
    if handle.is_some() {
        println!(
            "{}",
            summary(
                "commit (take -> in the lake, retries included)",
                commits.iter().map(|c| c.ms).collect()
            )
        );
        println!(
            "{}",
            summary(
                "commit (last attempt)",
                commits.iter().map(|c| c.last_attempt_ms).collect()
            )
        );
    }
    if let Some(handle) = handle {
        // Per minute of the window, to see a trend.
        let minutes = (window / 60.0).ceil() as u64;
        for m in 0..minutes {
            let from = warm + Duration::from_secs(60 * m);
            let to = from + Duration::from_secs(60);
            let mut c: Vec<f64> = commits
                .iter()
                .filter(|c| c.at >= from && c.at < to)
                .map(|c| c.ms)
                .collect();
            let mut cs: Vec<f64> = commits
                .iter()
                .filter(|c| c.at >= from && c.at < to)
                .map(|c| c.steps.commit_ms)
                .collect();
            cs.sort_by(f64::total_cmp);
            let mut v: Vec<f64> = probes
                .visible_ms
                .iter()
                .filter(|(at, _)| *at >= from && *at < to)
                .map(|(_, ms)| *ms)
                .collect();
            c.sort_by(f64::total_cmp);
            v.sort_by(f64::total_cmp);
            println!(
                "  minute {}: commits {} p99 {:.0} ms max {:.0} ms, COMMIT step p95 {:.0} ms; visibility n={} p50 {:.0} p95 {:.0} p99 {:.0} ms",
                m + 1,
                c.len(),
                pct(&c, 0.99),
                c.last().copied().unwrap_or(f64::NAN),
                pct(&cs, 0.95),
                v.len(),
                pct(&v, 0.5),
                pct(&v, 0.95),
                pct(&v, 0.99)
            );
        }
        // Where the last attempt's time went.
        let step = |f: fn(&CommitTime) -> f64| commits.iter().map(f).collect::<Vec<f64>>();
        println!("commit steps of the last attempt:");
        println!("  {}", summary("stage", step(|c| c.steps.stage_ms)));
        println!(
            "  {}",
            summary("wait for the segment", step(|c| c.steps.lock_ms))
        );
        println!(
            "  {}",
            summary("reads in the transaction", step(|c| c.steps.read_ms))
        );
        println!("  {}", summary("writes", step(|c| c.steps.write_ms)));
        println!("  {}", summary("COMMIT", step(|c| c.steps.commit_ms)));
        // The COMMIT step by what ran next to it.
        let work: Vec<LakeWorkTime> = handle
            .lake_work()
            .into_iter()
            .filter(|w| w.span.ended >= warm && w.span.began <= end)
            .collect();
        let overlaps = |c: &CommitTime, kind: LakeWork, commit_phase: bool| {
            let Some((s, e)) = c.steps.commit_span else {
                return false;
            };
            work.iter().any(|w| {
                w.work == kind && {
                    let from = if commit_phase {
                        w.span.commit_started
                    } else {
                        w.span.began
                    };
                    let to = if commit_phase {
                        w.span.ended
                    } else {
                        w.span.commit_started
                    };
                    from < e && s < to
                }
            })
        };
        let mut groups: [(&str, Vec<f64>); 5] = [
            ("overlaps a fold COMMIT", Vec::new()),
            ("overlaps a fold body only", Vec::new()),
            ("overlaps an offsets compaction", Vec::new()),
            ("overlaps maintenance", Vec::new()),
            ("overlaps nothing", Vec::new()),
        ];
        for c in &commits {
            let g = if overlaps(c, LakeWork::Fold, true) {
                0
            } else if overlaps(c, LakeWork::Fold, false) {
                1
            } else if overlaps(c, LakeWork::CompactOffsets, true)
                || overlaps(c, LakeWork::CompactOffsets, false)
            {
                2
            } else if overlaps(c, LakeWork::Maintenance, false)
                || overlaps(c, LakeWork::Maintenance, true)
            {
                3
            } else {
                4
            };
            groups[g].1.push(c.steps.commit_ms);
        }
        println!("COMMIT step by what ran at the same time:");
        for (name, v) in groups {
            println!("  {}", summary(name, v));
        }
        let span_ms = |w: &LakeWorkTime, commit_phase: bool| {
            let from = if commit_phase {
                w.span.commit_started
            } else {
                w.span.began
            };
            w.span.ended.duration_since(from).as_secs_f64() * 1000.0
        };
        for (kind, name) in [
            (LakeWork::Fold, "fold transactions"),
            (LakeWork::CompactOffsets, "offsets compactions"),
            (LakeWork::Maintenance, "maintenance rounds"),
        ] {
            let of: Vec<&LakeWorkTime> = work.iter().filter(|w| w.work == kind).collect();
            println!(
                "{}",
                summary(
                    &format!("{name} whole"),
                    of.iter().map(|w| span_ms(w, false)).collect()
                )
            );
            if kind != LakeWork::Maintenance {
                println!(
                    "{}",
                    summary(
                        &format!("{name} COMMIT"),
                        of.iter().map(|w| span_ms(w, true)).collect()
                    )
                );
            }
        }
        // The slowest fold COMMITs, with what else happened then.
        let mut folds: Vec<&LakeWorkTime> =
            work.iter().filter(|w| w.work == LakeWork::Fold).collect();
        folds.sort_by(|x, y| span_ms(y, true).total_cmp(&span_ms(x, true)));
        println!(
            "slowest fold COMMITs (s after warm-up, table, changes, ms, maintenance within 1 s):"
        );
        for w in folds.iter().take(15) {
            let near = work.iter().any(|m| {
                m.work == LakeWork::Maintenance
                    && m.span.began < w.span.ended + Duration::from_secs(1)
                    && w.span.commit_started < m.span.ended + Duration::from_secs(1)
            });
            let (table, rows) = w.table.clone().unwrap_or_default();
            // Autoanalyze of an inlined table in the 60 s before.
            let before: Vec<String> = analyzed
                .iter()
                .filter(|(at, _, kind)| {
                    *kind == "analyze"
                        && *at <= w.span.commit_started
                        && w.span.commit_started.duration_since(*at) < Duration::from_secs(60)
                })
                .map(|(at, t, _)| {
                    format!(
                        "{t} -{:.0}s",
                        w.span.commit_started.duration_since(*at).as_secs_f64()
                    )
                })
                .collect();
            println!(
                "  {:>6.1} {table} {rows} {:.0} {} analyzed before: {}",
                w.span
                    .commit_started
                    .saturating_duration_since(warm)
                    .as_secs_f64(),
                span_ms(w, true),
                if near { "maintenance" } else { "-" },
                before.join(" ")
            );
        }
        println!(
            "catalog statements seen running over 500 ms (s after warm-up, ms, wait event, statement):"
        );
        for p in pg_slow
            .iter()
            .filter(|p| p.at >= warm && p.at <= end)
            .take(60)
        {
            println!(
                "  {:>6.1} {:>6.0} {} {}",
                p.at.saturating_duration_since(warm).as_secs_f64(),
                p.ms,
                p.wait,
                p.query
            );
        }
        let in_window: Vec<&(Instant, String, &str)> = analyzed
            .iter()
            .filter(|(at, _, _)| *at >= warm && *at <= end)
            .collect();
        println!(
            "autovacuum / autoanalyze of inlined tables in the window: {} vacuums, {} analyzes",
            in_window.iter().filter(|e| e.2 == "vacuum").count(),
            in_window.iter().filter(|e| e.2 == "analyze").count()
        );
        // Fold COMMITs of the hot table by time since the last analyze of any
        // inlined table.
        let hot: Vec<&LakeWorkTime> = work
            .iter()
            .filter(|w| {
                w.work == LakeWork::Fold
                    && w.table.as_ref().is_some_and(|t| t.0.ends_with("\"t0\""))
            })
            .collect();
        let mut after: [(Vec<f64>, &str); 2] = [
            (Vec::new(), "within 30 s after an analyze"),
            (Vec::new(), "otherwise"),
        ];
        for w in &hot {
            let recent = analyzed.iter().any(|(at, _, kind)| {
                *kind == "analyze"
                    && *at <= w.span.commit_started
                    && w.span.commit_started.duration_since(*at) < Duration::from_secs(30)
            });
            after[usize::from(!recent)].0.push(span_ms(w, true));
        }
        for (v, name) in after {
            println!("  {}", summary(&format!("t0 fold COMMIT {name}"), v));
        }
        let retried = commits.iter().filter(|c| c.attempts > 1).count();
        let changes: usize = commits.iter().map(|c| c.changes).sum();
        println!(
            "commits: {} with changes in the window, {:.0} changes each on average, {retried} needed retries",
            commits.len(),
            changes as f64 / commits.len().max(1) as f64
        );
    }

    // The measured values so far.
    report.insert("window_s".into(), window.into());
    report.insert(
        "writes".into(),
        serde_json::json!({
            "txs_in_window": txs1 - txs0,
            "tx_per_s": (txs1 - txs0) as f64 / window,
            "txs_total": wstats.txs.load(Ordering::Relaxed),
            "row_changes": wstats.changes.load(Ordering::Relaxed),
            "noop_picks": wstats.noops.load(Ordering::Relaxed),
            "errors": wstats.errors.load(Ordering::Relaxed),
            "max_lag_ms": wstats.max_lag_us.load(Ordering::Relaxed) as f64 / 1000.0,
            "late_txs": wstats.late_txs.load(Ordering::Relaxed),
        }),
    );
    report.insert(
        "polls".into(),
        serde_json::json!({
            "in_window": dpolls,
            "per_s": dpolls as f64 / window,
            "changes_read": changes1 - changes0,
            "errors": errors1 - errors0,
        }),
    );
    report.insert(
        "visibility".into(),
        serde_json::json!({
            "in_window": dist(in_window_ms.clone()),
            "probe_query": dist(probes.query_ms.clone()),
            "never_seen": probes.unseen,
        }),
    );
    if handle.is_some() {
        report.insert(
            "commit".into(),
            serde_json::json!({
                "source": "in-process",
                "count": commits.len(),
                "retried": commits.iter().filter(|c| c.attempts > 1).count(),
                "total": dist(commits.iter().map(|c| c.ms).collect()),
                "last_attempt": dist(commits.iter().map(|c| c.last_attempt_ms).collect()),
            }),
        );
    } else if let Some(sv) = serve.as_ref() {
        let st = sv.status()?;
        println!(
            "commits (serve /v1/status, last {} s): {} with changes, p50 {:.0} ms, p95 {:.0} ms, p99 {:.0} ms, max {:.0} ms",
            st["commits"]["window_s"],
            st["commits"]["count"],
            st["commits"]["p50_ms"].as_f64().unwrap_or(0.0),
            st["commits"]["p95_ms"].as_f64().unwrap_or(0.0),
            st["commits"]["p99_ms"].as_f64().unwrap_or(0.0),
            st["commits"]["max_ms"].as_f64().unwrap_or(0.0)
        );
        report.insert(
            "commit".into(),
            serde_json::json!({ "source": "serve /v1/status", "window": st["commits"].clone() }),
        );
        report.insert("buffer".into(), st["buffer"].clone());
    }
    if a.query_clients > 0 {
        let n = qstats.ms.len() as u64;
        let q = serde_json::json!({
            "clients": a.query_clients,
            "ok": n,
            "errors": qstats.errors,
            "qps": n as f64 / window,
            "latency": dist(qstats.ms.clone()),
            "error_examples": qstats.examples.clone(),
            "queries": QUERIES,
        });
        println!(
            "queries: {n} ok, {} errors, {:.1} q/s over {} clients; p50 {:.0} ms p95 {:.0} ms",
            qstats.errors,
            n as f64 / window,
            a.query_clients,
            q["latency"]["p50_ms"].as_f64().unwrap_or(0.0),
            q["latency"]["p95_ms"].as_f64().unwrap_or(0.0)
        );
        report.insert("query".into(), q);
        if qstats.errors > 0 {
            bail!("{} query errors, e.g. {:?}", qstats.errors, qstats.examples);
        }
    }

    // Converge, then compare every row.
    let t = Instant::now();
    loop {
        let (rows, diffs, examples) = verify(&reader, dir, a)?;
        if diffs == 0 {
            report.insert(
                "verify".into(),
                serde_json::json!({
                    "rows": rows,
                    "differing_rows": 0,
                    "converged_after_s": t.elapsed().as_secs_f64(),
                }),
            );
            println!(
                "verify: {rows} source rows, all equal in the lake ({:.1} s after the writers ended)",
                t.elapsed().as_secs_f64()
            );
            break;
        }
        if interrupted() {
            bail!("interrupted by a signal");
        }
        if t.elapsed() > Duration::from_secs(120) {
            bail!("verify: {diffs} of {rows} rows differ, e.g. {examples:?}");
        }
        println!("verify: {diffs} rows differ so far, waiting");
        std::thread::sleep(Duration::from_secs(5));
    }
    // The final status of the serve child: query counters and publishing.
    if let Some(sv) = serve.as_ref() {
        if a.publish {
            // Rounds run every 60 s; give the last one time to cover every
            // table.
            let t = Instant::now();
            loop {
                if interrupted() {
                    bail!("interrupted by a signal");
                }
                let st = sv.status()?;
                let tables = st["publish"]["tables"]
                    .as_array()
                    .cloned()
                    .unwrap_or_default();
                let done = tables
                    .iter()
                    .filter(|t| !t["last_success"].is_null())
                    .count();
                if (done >= TABLES && st["publish"]["errors_total"] == 0)
                    || t.elapsed() > Duration::from_secs(240)
                {
                    println!(
                        "publish: {done}/{TABLES} tables published at least once, {} errors, last pass finished {}",
                        st["publish"]["errors_total"], st["publish"]["last_pass_finished"]
                    );
                    report.insert(
                        "publish".into(),
                        serde_json::json!({
                            "tables_published": done,
                            "tables_expected": TABLES,
                            "errors_total": st["publish"]["errors_total"].clone(),
                            "last_pass_started": st["publish"]["last_pass_started"].clone(),
                            "last_pass_finished": st["publish"]["last_pass_finished"].clone(),
                            "tables": tables.iter().map(|t| serde_json::json!({
                                "table": t["table"].clone(),
                                "last_success": t["last_success"].clone(),
                                "has_error": !t["last_error"].is_null(),
                            })).collect::<Vec<_>>(),
                        }),
                    );
                    if done < TABLES || st["publish"]["errors_total"] != 0 {
                        bail!(
                            "publishing incomplete: {done}/{TABLES} tables, {} errors",
                            st["publish"]["errors_total"]
                        );
                    }
                    break;
                }
                std::thread::sleep(Duration::from_secs(5));
            }
            // Iceberg equals the lake: wait until everything verified is
            // folded (one fold interval and a commit), then for a pass
            // that started after that, and compare both tables of every
            // source table.
            let fold_s = config.ingest.fold_interval_ms.div_ceil(1000) + 2;
            std::thread::sleep(Duration::from_secs(fold_s));
            let before = sv.status()?["publish"]["last_pass_started"].clone();
            let t = Instant::now();
            loop {
                if interrupted() {
                    bail!("interrupted by a signal");
                }
                let st = sv.status()?;
                let p = &st["publish"];
                let fresh = p["last_pass_started"] != before
                    && p["last_pass_finished"].as_str().unwrap_or("")
                        >= p["last_pass_started"].as_str().unwrap_or("~");
                if fresh {
                    if p["errors_total"] != 0 {
                        bail!("the last publish pass failed: {} errors", p["errors_total"]);
                    }
                    break;
                }
                if t.elapsed() > Duration::from_secs(240) {
                    bail!("no publish pass finished within 240 s after verify");
                }
                std::thread::sleep(Duration::from_secs(2));
            }
            let work = dir.with_file_name("iceberg-dumps");
            let cmp = iceberg_matches_lake(&reader, iceberg_prefix, &work);
            let _ = std::fs::remove_dir_all(&work);
            let cmp = cmp?;
            println!(
                "iceberg vs lake: {} tables, {} rows read, {} differing rows, {} delete files ({:.1} s)",
                cmp["tables"],
                cmp["rows"],
                cmp["differing_rows"],
                cmp["delete_files"],
                t.elapsed().as_secs_f64()
            );
            let bad = cmp["differing_rows"] != 0 || cmp["delete_files"] != 0;
            report.insert("iceberg_vs_lake".into(), cmp);
            if bad {
                bail!("Iceberg does not match the lake");
            }
        }
        if a.query_clients > 0 {
            let st = sv.status()?;
            report.insert("serve_query_counters".into(), st["queries"].clone());
        }
        report.insert("serve_errors".into(), st_errors(sv));
    }
    // Unseen probes are missing from the visibility percentiles, which
    // would then look better than they are.
    if probes.unseen > 0 {
        bail!(
            "{} probes were never seen within 120 s after the writers ended",
            probes.unseen
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_sets_report_null() {
        let d = dist(Vec::new());
        assert_eq!(d["n"], 0);
        for k in ["p50_ms", "p95_ms", "p99_ms", "max_ms", "mean_ms"] {
            assert!(d[k].is_null(), "{k}");
        }
        let m = memory_summary(&[], 0.0, 1.0);
        assert_eq!(m["samples"], 0);
        for k in [
            "slope_mib_per_h_whole_run",
            "slope_mib_per_h_measured_window",
            "last_30min_max_mib",
            "last_30min_min_mib",
            "last_30min_span_s",
            "last_30min_slope_mib_per_h",
            "last_30min_r2",
            "max_mib",
        ] {
            assert!(m[k].is_null(), "{k}");
        }
        assert_eq!(dist(vec![1.0, 3.0])["max_ms"], 3.0);
    }

    #[test]
    fn regression_gives_slope_error_and_fit() {
        let line: Vec<(f64, f64)> = (0..10).map(|i| (i as f64, 2.0 * i as f64 + 1.0)).collect();
        let (b, se, r2) = regress(&line).unwrap();
        assert!((b - 2.0).abs() < 1e-9 && se < 1e-9 && (r2 - 1.0).abs() < 1e-9);
        let flat = [(0.0, 5.0), (1.0, 7.0), (2.0, 5.0), (3.0, 7.0)];
        let (b, se, _) = regress(&flat).unwrap();
        assert!(b.abs() < 1.0 && se > 0.0);
        assert!(regress(&line[..2]).is_none());
    }

    /// The memory verdict: below the bound and a flat gap, with run D's
    /// numbers (+612 +- 256 MiB/h) not flat and run C's (-110) flat.
    #[test]
    fn memory_verdict_needs_the_bound_and_a_flat_gap() {
        let fit = |b: f64, se: f64| {
            serde_json::json!({
                "last_30min_slope_mib_per_h": b,
                "last_30min_slope_stderr_mib_per_h": se,
            })
        };
        assert_eq!(gap_flat(&fit(612.0, 256.0)), Some(false));
        assert_eq!(gap_flat(&fit(-110.0, 40.0)), Some(true));
        assert_eq!(gap_flat(&fit(90.0, 10.0)), Some(true));
        assert_eq!(gap_flat(&fit(300.0, 200.0)), Some(true), "within 2 se");
        assert_eq!(gap_flat(&serde_json::json!({})), None);
        // Footprint and gap series at the same moments: a growing gap fails
        // even far below the bound.
        let n = 80;
        let duck: Vec<DuckSample> = (0..n)
            .map(|i| DuckSample {
                t: i as f64 * 30.0,
                total_mib: 1000.0,
                instances: BTreeMap::from([("commit".to_owned(), 1000.0)]),
                ingest_age_s: Some((i % 10) as f64),
            })
            .collect();
        let rising: Vec<(f64, f64)> = duck.iter().map(|d| (d.t, 1500.0 + d.t / 3.6)).collect();
        let level: Vec<(f64, f64)> = duck.iter().map(|d| (d.t, 1500.0)).collect();
        let v = duckdb_summary(&rising, &duck, Some(6000.0), 0.0, 2_400_000);
        assert_eq!(v["footprint_below_bound"], true);
        assert_eq!(v["memory_ok"], false, "{}", v["footprint_minus_duckdb"]);
        assert_eq!(v["ingest_age_s_max"], 9.0);
        let v = duckdb_summary(&level, &duck, Some(6000.0), 0.0, 2_400_000);
        assert_eq!(v["memory_ok"], true);
        let v = duckdb_summary(&level, &duck, Some(100.0), 0.0, 2_400_000);
        assert_eq!(v["memory_ok"], false, "above the bound");
    }

    /// The serve child reads only the config file, so the memory limits
    /// must be written into it, not only into the in-process config.
    #[test]
    fn memory_limits_reach_the_config_file() {
        let a = Args {
            dbs: 1,
            seconds: 1,
            rows_per_db: TABLES,
            probes_per_s: 1.0,
            writers: 1,
            fold_interval_ms: None,
            memory_limit: Some("256MB".to_owned()),
            query_memory_limit: Some("512MB".to_owned()),
            pg_explain: false,
            query_clients: 1,
            s3: None,
            s3_endpoint: None,
            sample_memory_s: None,
            publish: false,
            serve: true,
            out: None,
            child: None,
        };
        let dir = Path::new("/tmp/x");
        let file = std::env::temp_dir().join(format!("p2-cfg-{}.toml", std::process::id()));
        let load = |text: String| {
            std::fs::write(&file, text).unwrap();
            let cfg = herdlake_core::load_config(&file).unwrap();
            std::fs::remove_file(&file).unwrap();
            cfg
        };
        let cfg = load(config_text(
            &a,
            "postgres:dbname=x",
            dir,
            dir,
            None,
            "p-",
            Some(("q".repeat(16).as_str(), "a".repeat(16).as_str())),
        ));
        assert_eq!(cfg.lake.memory_limit, "256MB");
        assert_eq!(cfg.query.memory_limit, "512MB");
        let plain = Args {
            memory_limit: None,
            query_memory_limit: None,
            ..a
        };
        let cfg = load(config_text(
            &plain,
            "postgres:dbname=x",
            dir,
            dir,
            None,
            "p-",
            None,
        ));
        assert_eq!(cfg.lake.memory_limit, "1GB");
        assert_eq!(cfg.query.memory_limit, "2GB");
    }
}
