//! Needs the libSQL server from `validation/compose.yml` on 127.0.0.1:34901.
//! Every test skips, with a printed reason, when it is not running. The
//! tests share one database, so they run one at a time.

mod common;

use herdlake_core::SchemaProbe;
use herdlake_core::config::LibsqlDatabase;
use herdlake_sources::{Client, DbRef, LibsqlClient, SourceError};
use herdlake_testkit::{libsql_available, libsql_lock, libsql_url};
use tokio::sync::Mutex;

static SERIAL: Mutex<()> = Mutex::const_new(());

/// The libSQL server, held until this test binary exits.
static HELD: std::sync::OnceLock<std::fs::File> = std::sync::OnceLock::new();

fn setup() -> Option<(Client, DbRef)> {
    if !libsql_available() {
        eprintln!("skipped: no libSQL server on {}", libsql_url());
        return None;
    }
    HELD.get_or_init(libsql_lock);
    let database = LibsqlDatabase {
        name: "local".to_owned(),
        url: libsql_url().to_owned(),
        token: None,
    };
    let db = DbRef {
        name: database.name.clone(),
        locator: database.url.clone(),
    };
    Some((Client::Libsql(LibsqlClient::new(vec![database])), db))
}

#[tokio::test]
async fn a_failing_statement_rolls_back_the_whole_batch() {
    let _serial = SERIAL.lock().await;
    let Some((client, db)) = setup() else { return };
    common::failing_statement_rolls_back(&client, &db, "herdlake_test_p2_rollback").await;
}

#[tokio::test]
async fn large_integers_survive_transport() {
    let _serial = SERIAL.lock().await;
    let Some((client, db)) = setup() else { return };
    common::large_integers_survive_transport(&client, &db).await;
}

#[tokio::test]
async fn install_then_poll_round_trip() {
    let _serial = SERIAL.lock().await;
    let Some((client, db)) = setup() else { return };
    common::reset(&client, &db).await;
    let polled = common::install_then_poll(&client, &db, "herdlake_test_p2_items").await;
    assert!(polled.schema_signature.parse::<i64>().is_ok());
    common::reset(&client, &db).await;
}

#[tokio::test]
async fn the_pragma_probe_changes_on_alter() {
    let _serial = SERIAL.lock().await;
    let Some((client, db)) = setup() else { return };
    assert_eq!(client.schema_probe(), SchemaProbe::Pragma);
    common::reset(&client, &db).await;
    let seen = common::probe_changes_on_alter(&client, &db, "herdlake_test_p2_alter").await;
    println!("libSQL pragma probe: {seen:?}");
    common::reset(&client, &db).await;
}

#[tokio::test]
async fn discovery_lists_the_configured_databases() {
    let Some((client, db)) = setup() else { return };
    assert_eq!(client.discover().await.unwrap(), vec![db]);
}

#[tokio::test]
async fn an_unreachable_server_is_transient() {
    let database = LibsqlDatabase {
        name: "nowhere".to_owned(),
        url: "http://127.0.0.1:1".to_owned(),
        token: None,
    };
    let db = DbRef {
        name: database.name.clone(),
        locator: database.url.clone(),
    };
    let client = Client::Libsql(LibsqlClient::new(vec![database]));
    let err = client
        .batch(&db, &["SELECT 1".to_owned()])
        .await
        .unwrap_err();
    assert!(matches!(err, SourceError::Transient(_)), "got {err:?}");
}

#[test]
fn debug_output_holds_no_token() {
    let client = Client::Libsql(LibsqlClient::new(vec![LibsqlDatabase {
        name: "db".to_owned(),
        url: "http://example.invalid".to_owned(),
        token: Some("secret-token-value".to_owned()),
    }]));
    assert!(!format!("{client:?}").contains("secret-token-value"));
}

/// Configured databases never disappear: no network call is needed.
#[tokio::test]
async fn a_configured_database_always_exists() {
    let client = Client::Libsql(herdlake_sources::LibsqlClient::new(vec![LibsqlDatabase {
        name: "nowhere".to_owned(),
        url: "http://127.0.0.1:9".to_owned(),
        token: None,
    }]));
    let db = DbRef {
        name: "nowhere".to_owned(),
        locator: "http://127.0.0.1:9".to_owned(),
    };
    assert_eq!(client.exists(&db).await, Ok(true));
}
