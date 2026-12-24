//! TLS to the catalog PostgreSQL: `sslmode` and `sslrootcert` behave as in
//! libpq, for the crate's own connections and for DuckDB's.

mod common;

use herdlake_lake::{Role, lock, open_lake, pg};
use herdlake_testkit::{TestDb, TlsProxy, unrelated_ca};

fn select_one(url: &str) -> i32 {
    let mut client = pg::connect(url).unwrap();
    client.query_one("SELECT 1", &[]).unwrap().get(0)
}

fn refused(url: &str) -> String {
    match pg::connect(url) {
        Ok(_) => panic!("connected with {url}"),
        Err(e) => format!("{e:#}"),
    }
}

#[test]
fn verify_full_with_the_right_ca_connects() {
    let db = TestDb::new().unwrap();
    let proxy = TlsProxy::start(&db.url).unwrap();
    let ca = proxy.ca_path();
    assert_eq!(
        select_one(&proxy.url("localhost", "verify-full", Some(&ca))),
        1
    );
    assert!(proxy.handshakes() >= 1);
}

#[test]
fn verify_full_with_another_ca_fails() {
    let db = TestDb::new().unwrap();
    let proxy = TlsProxy::start(&db.url).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let other = unrelated_ca(dir.path()).unwrap();
    let error = refused(&proxy.url("localhost", "verify-full", Some(&other)));
    assert!(!error.contains(":postgres@"), "{error}");
}

#[test]
fn verify_full_with_a_wrong_host_fails() {
    let db = TestDb::new().unwrap();
    let proxy = TlsProxy::start(&db.url).unwrap();
    refused(&proxy.url("127.0.0.1", "verify-full", Some(&proxy.ca_path())));
}

#[test]
fn verify_ca_ignores_the_host_name() {
    let db = TestDb::new().unwrap();
    let proxy = TlsProxy::start(&db.url).unwrap();
    let url = proxy.url("127.0.0.1", "verify-ca", Some(&proxy.ca_path()));
    assert_eq!(select_one(&url), 1);
    let dir = tempfile::tempdir().unwrap();
    let other = unrelated_ca(dir.path()).unwrap();
    refused(&proxy.url("127.0.0.1", "verify-ca", Some(&other)));
}

#[test]
fn require_skips_verification() {
    let db = TestDb::new().unwrap();
    let proxy = TlsProxy::start(&db.url).unwrap();
    assert_eq!(select_one(&proxy.url("127.0.0.1", "require", None)), 1);
    assert!(proxy.handshakes() >= 1);
}

#[test]
fn prefer_uses_tls_when_offered() {
    let db = TestDb::new().unwrap();
    let proxy = TlsProxy::start(&db.url).unwrap();
    assert_eq!(select_one(&proxy.url("localhost", "prefer", None)), 1);
    assert!(proxy.handshakes() >= 1);
}

#[test]
fn prefer_falls_back_to_plain_and_require_does_not() {
    // The local server has TLS off.
    let db = TestDb::new().unwrap();
    assert_eq!(select_one(&db.url), 1);
    assert_eq!(select_one(&format!("{}?sslmode=prefer", db.url)), 1);
    refused(&format!("{}?sslmode=require", db.url));
}

#[test]
fn the_key_value_form_takes_the_same_options() {
    let db = TestDb::new().unwrap();
    let proxy = TlsProxy::start(&db.url).unwrap();
    let url = proxy.url("localhost", "verify-full", None);
    let (_, rest) = url.split_once("://").unwrap();
    let (creds, rest) = rest.split_once('@').unwrap();
    let (user, password) = creds.split_once(':').unwrap();
    let (hostport, rest) = rest.split_once('/').unwrap();
    let (host, port) = hostport.split_once(':').unwrap();
    let dbname = rest.split('?').next().unwrap();
    let conninfo = format!(
        "host={host} port={port} user={user} password={password} dbname={dbname} \
         sslmode=verify-full sslrootcert='{}'",
        proxy.ca_path().display()
    );
    assert_eq!(select_one(&conninfo), 1);
}

#[test]
fn the_lake_opens_through_tls() {
    let mut lake = common::test_lake();
    let proxy = TlsProxy::start(&lake.db.url).unwrap();
    lake.cfg.catalog = proxy.url("localhost", "verify-full", Some(&proxy.ca_path()));
    let conn = open_lake(&lake.cfg, Role::Commit).unwrap();
    conn.execute_batch("CREATE TABLE lake.t (a INTEGER); INSERT INTO lake.t VALUES (7);")
        .unwrap();
    let a: i32 = conn
        .query_row("SELECT a FROM lake.t", [], |r| r.get(0))
        .unwrap();
    assert_eq!(a, 7);
    let mut guard = lock(&lake.cfg.catalog, "default").unwrap();
    guard.check().unwrap();
    assert!(proxy.handshakes() >= 2);
}
