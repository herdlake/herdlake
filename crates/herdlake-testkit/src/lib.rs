//! Shared helpers for Herdlake tests: throwaway catalog databases, scratch
//! SQLite directories, credentials from the repository `.env`, the local
//! libSQL server, the cloud test databases and a push SDK agent ([`push`]).

pub mod push;
mod tap;
mod tls_proxy;

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::Result;
use herdlake_sources::{D1Client, DbRef, Method, SourceError};
use postgres::NoTls;
use tempfile::TempDir;

pub use tap::PgTap;
pub use tls_proxy::{TlsProxy, unrelated_ca};

/// Shared local PostgreSQL server. Override with `HERDLAKE_TEST_PG`.
const DEFAULT_PG: &str = "postgresql://postgres:postgres@127.0.0.1:34321";

/// Every cloud resource a test touches carries this prefix.
pub const TEST_PREFIX: &str = "herdlake-test-";

/// Panics unless `name` is a test resource name. Call it before creating or
/// changing any cloud resource.
pub fn assert_test_name(name: &str) {
    assert!(
        name.starts_with(TEST_PREFIX) && name.len() > TEST_PREFIX.len(),
        "refusing to touch {name:?}: test resources must start with {TEST_PREFIX:?}"
    );
}

/// A fresh directory that is removed when the value goes out of scope.
pub fn sqlite_dir() -> TempDir {
    tempfile::Builder::new()
        .prefix("herdlake-test-")
        .tempdir()
        .expect("a temporary directory")
}

/// The libSQL server from `validation/compose.yml`.
pub fn libsql_url() -> &'static str {
    "http://127.0.0.1:34901"
}

/// Takes the local libSQL server for as long as the returned file lives.
/// Tests of several test binaries reset the same database (they drop the
/// capture tables), so they take turns across processes.
pub fn libsql_lock() -> std::fs::File {
    let path = std::env::temp_dir().join("herdlake-test-libsql.lock");
    let file = std::fs::OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(false)
        .open(&path)
        .expect("opening the libSQL test lock");
    file.lock().expect("taking the libSQL test lock");
    file
}

/// Whether the local libSQL server accepts connections.
pub fn libsql_available() -> bool {
    std::net::TcpStream::connect_timeout(
        &"127.0.0.1:34901".parse().expect("a socket address"),
        std::time::Duration::from_millis(500),
    )
    .is_ok()
}

fn dotenv_path() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../../.env")
}

/// Reads the repository root `.env` once. Values are never printed. The
/// process environment is left alone (setting variables while tests run on
/// other threads is unsound); use [`env_var`] to read a value.
pub fn load_dotenv() -> &'static BTreeMap<String, String> {
    static VARS: OnceLock<BTreeMap<String, String>> = OnceLock::new();
    VARS.get_or_init(|| {
        let Ok(text) = std::fs::read_to_string(dotenv_path()) else {
            return BTreeMap::new();
        };
        text.lines()
            .filter_map(|line| {
                let line = line.trim();
                if line.is_empty() || line.starts_with('#') {
                    return None;
                }
                let line = line.strip_prefix("export ").unwrap_or(line);
                let (k, v) = line.split_once('=')?;
                let v = v.trim();
                let v = v
                    .strip_prefix('"')
                    .and_then(|x| x.strip_suffix('"'))
                    .or_else(|| v.strip_prefix('\'').and_then(|x| x.strip_suffix('\'')))
                    .unwrap_or(v);
                Some((k.trim().to_owned(), v.to_owned()))
            })
            .collect()
    })
}

/// A variable from the process environment, else from `.env`.
pub fn env_var(name: &str) -> Option<String> {
    std::env::var(name)
        .ok()
        .or_else(|| load_dotenv().get(name).cloned())
        .filter(|v| !v.is_empty())
}

/// The D1 database called `name`, created first if it does not exist.
/// Refuses names without the test prefix. Every call goes through the
/// client's API budget.
pub async fn d1_test_database(client: &D1Client, name: &str) -> Result<DbRef, SourceError> {
    assert_test_name(name);
    if let Some(found) = client
        .list(name)
        .await?
        .into_iter()
        .find(|d| d.name == name)
    {
        return Ok(found);
    }
    assert_test_name(name);
    let created = client
        .api(Method::POST, "", Some(&serde_json::json!({ "name": name })))
        .await?;
    let uuid = created["result"]["uuid"]
        .as_str()
        .ok_or_else(|| SourceError::Transient("create returned no uuid".to_owned()))?;
    Ok(DbRef {
        name: name.to_owned(),
        locator: uuid.to_owned(),
    })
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_names_are_enforced() {
        assert_test_name("herdlake-test-p2-a");
        assert!(std::panic::catch_unwind(|| assert_test_name("production")).is_err());
        assert!(std::panic::catch_unwind(|| assert_test_name("herdlake-test-")).is_err());
    }
}
