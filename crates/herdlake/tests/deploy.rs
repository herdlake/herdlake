//! The compose quick start: builds the image, runs the demo profile
//! (PostgreSQL, herdlake and a writer feeding 20 SQLite tenant databases)
//! and waits for a cross-tenant query to see every tenant. A second run
//! puts herdlake and PostgreSQL on an internal network without any route
//! out, which proves the image needs no download at runtime (the DuckDB
//! extensions are installed at build time).
//!
//! Needs Docker with compose; ignored by default:
//! `cargo test -p herdlake --test deploy -- --ignored --nocapture`.
//! Set `HERDLAKE_KEEP_IMAGES=1` to keep the built images afterwards.
//!
//! The test builds its own image tags (`herdlake-test-quickstart:local`
//! and `herdlake-test-quickstart-writer:local`), never the quick start's
//! `herdlake:local`, and removes only those. Before building it checks
//! that the host has at least 10 GiB of free disk and the Docker VM at
//! least 4 GiB of memory not used by running containers, and skips with a
//! message otherwise. The compile jobs follow the free memory (one job per
//! 2.5 GiB, 1 to 4; `HERDLAKE_BUILD_JOBS` overrides). The build leaves
//! layers in the BuildKit cache (the base images, a few hundred MB of
//! herdlake layers); `docker builder prune` removes them, run it yourself
//! if you want the space back.

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::time::{Duration, Instant};

const PROJECT: &str = "herdlake-test-quickstart";
const IMAGE: &str = "herdlake-test-quickstart:local";
const WRITER_IMAGE: &str = "herdlake-test-quickstart-writer:local";
/// A password with a space: the demo config must quote it for libpq.
const PG_PASSWORD: &str = "herdlake test password";
const GIB: u64 = 1 << 30;
const MIN_FREE_DISK: u64 = 10 * GIB;
const MIN_FREE_MEMORY: u64 = 4 * GIB;
/// Memory one compile job may take at its peak (bundled DuckDB C++).
const MEMORY_PER_JOB: u64 = 5 * GIB / 2;
const TENANT_QUERY: &str = "SELECT count(DISTINCT _hl_tenant) FROM demo.orders";

/// The quick start with the override that builds the image from source.
fn compose_files() -> Vec<PathBuf> {
    let deploy = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../deploy");
    vec![deploy.join("compose.yml"), deploy.join("compose.build.yml")]
}

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

/// `docker compose` for the test project, with the test's host ports.
#[derive(Clone)]
struct Compose {
    files: Vec<PathBuf>,
    http_port: u16,
    pg_port: u16,
    build_jobs: u64,
}

impl Compose {
    fn cmd(&self, args: &[&str]) -> Command {
        let mut c = Command::new("docker");
        c.arg("compose").arg("-p").arg(PROJECT);
        for f in &self.files {
            c.arg("-f").arg(f);
        }
        c.args(args)
            .env("HERDLAKE_HTTP_PORT", self.http_port.to_string())
            .env("HERDLAKE_PG_PORT", self.pg_port.to_string())
            .env("HERDLAKE_BUILD_JOBS", self.build_jobs.to_string())
            .env("HERDLAKE_IMAGE", IMAGE)
            .env("HERDLAKE_WRITER_IMAGE", WRITER_IMAGE)
            .env("HERDLAKE_PG_PASSWORD", PG_PASSWORD);
        c
    }

    fn run(&self, args: &[&str]) -> Output {
        self.cmd(args).output().unwrap()
    }

    fn check(&self, args: &[&str]) -> Output {
        let out = self.run(args);
        assert!(
            out.status.success(),
            "docker compose {args:?} failed:\n{}\n{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        out
    }

    fn logs(&self) -> String {
        let out = self.run(&["--profile", "demo", "logs", "--no-color", "--tail", "80"]);
        String::from_utf8_lossy(&out.stdout).into_owned()
    }

    /// `herdlake query` inside the herdlake container, with the image's
    /// working directory and the container's environment.
    fn query(&self, sql: &str) -> Output {
        self.run(&["exec", "-T", "herdlake", "herdlake", "query", sql])
    }

    /// Runs `sql` until its output has a row that is exactly `want`.
    fn wait_for_row(&self, sql: &str, want: &str, limit: Duration) -> Duration {
        let start = Instant::now();
        let mut last = String::new();
        while start.elapsed() < limit {
            let out = self.query(sql);
            last = format!(
                "{}{}",
                String::from_utf8_lossy(&out.stdout),
                String::from_utf8_lossy(&out.stderr)
            );
            if out.status.success()
                && String::from_utf8_lossy(&out.stdout)
                    .lines()
                    .any(|l| l.trim() == want)
            {
                return start.elapsed();
            }
            std::thread::sleep(Duration::from_secs(2));
        }
        panic!(
            "no row {want} for {sql} within {limit:?}; last answer:\n{last}\nlogs:\n{}",
            self.logs()
        );
    }

    fn container_id(&self, service: &str) -> String {
        let out = self.check(&["ps", "-q", service]);
        String::from_utf8_lossy(&out.stdout).trim().to_owned()
    }

    /// Waits for the image's HEALTHCHECK to report the container healthy.
    fn wait_healthy(&self, service: &str, limit: Duration) {
        let id = self.container_id(service);
        assert!(!id.is_empty(), "no container for {service}");
        let start = Instant::now();
        let mut status = String::new();
        while start.elapsed() < limit {
            let out = Command::new("docker")
                .args(["inspect", "--format", "{{.State.Health.Status}}", &id])
                .output()
                .unwrap();
            status = String::from_utf8_lossy(&out.stdout).trim().to_owned();
            if status == "healthy" {
                return;
            }
            std::thread::sleep(Duration::from_secs(2));
        }
        panic!(
            "{service} is {status} after {limit:?}; logs:\n{}",
            self.logs()
        );
    }
}

/// Removes the project's containers, networks and volumes, and the built
/// images, also when the test fails.
struct Cleanup<'a>(&'a Compose);

impl Drop for Cleanup<'_> {
    fn drop(&mut self) {
        let _ = self
            .0
            .run(&["--profile", "demo", "down", "-v", "--remove-orphans"]);
        // The network of the offline run's override file, which `down`
        // with the main file alone does not know.
        let _ = Command::new("docker")
            .args(["network", "rm", &format!("{PROJECT}_offline")])
            .output();
        if std::env::var_os("HERDLAKE_KEEP_IMAGES").is_none() {
            for image in [IMAGE, WRITER_IMAGE] {
                let _ = Command::new("docker").args(["image", "rm", image]).output();
            }
        }
    }
}

/// Bytes in a size such as `1.5GiB`, `512MiB`, `800kB` or `12B`.
fn parse_size(s: &str) -> Option<u64> {
    let s = s.trim();
    let split = s.find(|c: char| !(c.is_ascii_digit() || c == '.'))?;
    let (n, unit) = s.split_at(split);
    let n: f64 = n.parse().ok()?;
    let factor = match unit {
        "B" => 1.0,
        "KiB" => 1024.0,
        "MiB" => 1024.0 * 1024.0,
        "GiB" => 1024.0 * 1024.0 * 1024.0,
        "TiB" => 1024.0 * 1024.0 * 1024.0 * 1024.0,
        "kB" | "KB" => 1e3,
        "MB" => 1e6,
        "GB" => 1e9,
        "TB" => 1e12,
        _ => return None,
    };
    Some((n * factor) as u64)
}

/// Free bytes on the host disk that holds the Docker VM's disk image.
fn host_free_disk() -> u64 {
    let out = Command::new("df").args(["-Pk", "/"]).output().unwrap();
    let text = String::from_utf8_lossy(&out.stdout);
    let line = text.lines().nth(1).expect("df prints a line for /");
    let kb: u64 = line.split_whitespace().nth(3).unwrap().parse().unwrap();
    kb * 1024
}

/// The Docker VM's memory and what running containers use of it.
fn docker_memory() -> (u64, u64) {
    let out = Command::new("docker")
        .args(["info", "--format", "{{.MemTotal}}"])
        .output()
        .unwrap();
    let total: u64 = String::from_utf8_lossy(&out.stdout)
        .trim()
        .parse()
        .expect("docker info reports MemTotal");
    let out = Command::new("docker")
        .args(["stats", "--no-stream", "--format", "{{.MemUsage}}"])
        .output()
        .unwrap();
    let used = String::from_utf8_lossy(&out.stdout)
        .lines()
        .filter_map(|l| l.split('/').next().and_then(parse_size))
        .sum();
    (total, used)
}

/// The compile jobs for the build, or why the test cannot build now.
fn build_jobs() -> Result<u64, String> {
    let disk = host_free_disk();
    if disk < MIN_FREE_DISK {
        return Err(format!(
            "only {} MiB free on the host disk, the build needs at least {} MiB",
            disk >> 20,
            MIN_FREE_DISK >> 20
        ));
    }
    let (total, used) = docker_memory();
    let free = total.saturating_sub(used);
    eprintln!(
        "docker VM memory: {} MiB total, {} MiB used by containers",
        total >> 20,
        used >> 20
    );
    if free < MIN_FREE_MEMORY {
        return Err(format!(
            "only {} MiB of Docker VM memory is free, the build needs at least {} MiB",
            free >> 20,
            MIN_FREE_MEMORY >> 20
        ));
    }
    if let Some(jobs) = std::env::var("HERDLAKE_BUILD_JOBS")
        .ok()
        .and_then(|v| v.parse().ok())
    {
        return Ok(jobs);
    }
    Ok((free / MEMORY_PER_JOB).clamp(1, 4))
}

/// `GET /healthz` on the host port, with a plain socket.
fn healthz(port: u16) -> bool {
    let Ok(mut s) =
        TcpStream::connect_timeout(&([127, 0, 0, 1], port).into(), Duration::from_secs(2))
    else {
        return false;
    };
    let _ = s.set_read_timeout(Some(Duration::from_secs(5)));
    if s.write_all(b"GET /healthz HTTP/1.0\r\nHost: localhost\r\n\r\n")
        .is_err()
    {
        return false;
    }
    let mut answer = String::new();
    let _ = s.read_to_string(&mut answer);
    answer.starts_with("HTTP/1.1 200") || answer.starts_with("HTTP/1.0 200")
}

#[test]
#[ignore = "needs Docker; builds the image"]
fn compose_quickstart_reaches_a_cross_tenant_query() {
    let tmp = tempfile::Builder::new()
        .prefix("herdlake-test-deploy-")
        .tempdir()
        .unwrap();
    let build_jobs = match build_jobs() {
        Ok(jobs) => jobs,
        Err(why) => {
            eprintln!("SKIPPED compose_quickstart_reaches_a_cross_tenant_query: {why}");
            return;
        }
    };
    eprintln!("building with {build_jobs} compile jobs");
    let mut compose = Compose {
        files: compose_files(),
        http_port: free_port(),
        pg_port: free_port(),
        build_jobs,
    };
    // Leftovers of an interrupted run of this test.
    let _ = compose.run(&["--profile", "demo", "down", "-v", "--remove-orphans"]);
    let cleanup_compose = compose.clone();
    let _cleanup = Cleanup(&cleanup_compose);

    // First run: the quick start as a user runs it.
    let start = Instant::now();
    compose.check(&["--profile", "demo", "up", "-d", "--build"]);
    let built = start.elapsed();
    eprintln!("build and start: {built:?}");
    let up = Instant::now();
    while !healthz(compose.http_port) {
        assert!(
            up.elapsed() < Duration::from_secs(300),
            "/healthz never answered; logs:\n{}",
            compose.logs()
        );
        std::thread::sleep(Duration::from_secs(1));
    }
    eprintln!("healthz after {:?}", up.elapsed());
    let took = compose.wait_for_row(TENANT_QUERY, "20", Duration::from_secs(180));
    eprintln!("20 tenants visible {took:?} after healthz");
    compose.wait_healthy("herdlake", Duration::from_secs(120));

    // Second run: herdlake and PostgreSQL alone on an internal network.
    compose.check(&["--profile", "demo", "down"]);
    let offline = tmp.path().join("offline.yml");
    std::fs::write(
        &offline,
        "networks:\n  offline:\n    internal: true\n\
         services:\n  postgres:\n    networks: [offline]\n  herdlake:\n    networks: [offline]\n",
    )
    .unwrap();
    compose.files.push(offline);
    compose.check(&["up", "-d", "--no-build", "postgres", "herdlake"]);
    compose.wait_healthy("herdlake", Duration::from_secs(300));
    // The container really has no way out.
    let probe = compose.run(&[
        "exec",
        "-T",
        "herdlake",
        "bash",
        "-c",
        "timeout 5 bash -c 'exec 3<>/dev/tcp/1.1.1.1/443'",
    ]);
    assert!(
        !probe.status.success(),
        "the offline container reached the internet"
    );
    compose.wait_for_row(TENANT_QUERY, "20", Duration::from_secs(120));
    let logs = compose.logs();
    assert!(
        !logs.contains("extensions.duckdb.org"),
        "herdlake tried to download an extension:\n{logs}"
    );
}
