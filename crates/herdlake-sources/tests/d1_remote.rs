//! Checks against real Cloudflare D1. Every test but the budget one is
//! ignored; run them with
//! `cargo test -p herdlake-sources --test d1_remote -- --ignored --test-threads=1`.
//! Credentials come from the repository `.env`. The databases
//! `herdlake-test-p2-a/b/c` are created on first use and never deleted.

mod common;

use std::sync::{Arc, OnceLock};
use std::time::Duration;

use herdlake_core::SchemaProbe;
use herdlake_sources::{ApiBudget, Client, D1Client, DbRef, SourceError};
use herdlake_testkit::{d1_test_database, env_var};

const DATABASES: [&str; 3] = [
    "herdlake-test-p2-a",
    "herdlake-test-p2-b",
    "herdlake-test-p2-c",
];

/// One budget for the whole run, so the printed count covers every test.
fn budget() -> Arc<ApiBudget> {
    static BUDGET: OnceLock<Arc<ApiBudget>> = OnceLock::new();
    BUDGET
        .get_or_init(|| Arc::new(ApiBudget::for_share(0.3)))
        .clone()
}

fn d1(token: Option<&str>) -> D1Client {
    let account = env_var("CLOUDFLARE_ACCOUNT_ID").expect("CLOUDFLARE_ACCOUNT_ID is not set");
    let token = token.map_or_else(
        || env_var("CLOUDFLARE_API_TOKEN").expect("CLOUDFLARE_API_TOKEN is not set"),
        str::to_owned,
    );
    D1Client::new(account, token, "herdlake-test-p2-*".to_owned(), budget())
}

async fn setup() -> (Client, DbRef) {
    let client = d1(None);
    let db = d1_test_database(&client, DATABASES[0]).await.unwrap();
    (Client::D1(client), db)
}

fn report() {
    println!("D1 API calls so far: {}", budget().used());
    assert!(budget().used() < 100);
}

#[tokio::test]
#[ignore]
async fn a_failing_statement_rolls_back_the_whole_batch() {
    let (client, db) = setup().await;
    common::failing_statement_rolls_back(&client, &db, "herdlake_test_p2_rollback").await;
    report();
}

#[tokio::test]
#[ignore]
async fn install_then_poll_round_trip() {
    let (client, db) = setup().await;
    common::reset(&client, &db).await;
    common::install_then_poll(&client, &db, "herdlake_test_p2_items").await;
    report();
}

/// Step 4 of the plan: hosted D1 refuses both forms of the pragma with
/// SQLITE_AUTH, so `poll_sql` does not read it. Fails if D1 starts allowing
/// it, which would make the cheaper schema check possible.
#[tokio::test]
#[ignore]
async fn schema_version_is_refused_by_d1() {
    let (client, db) = setup().await;
    for sql in [
        "SELECT schema_version FROM pragma_schema_version",
        "PRAGMA schema_version",
    ] {
        let err = client.batch(&db, &[sql.to_owned()]).await.unwrap_err();
        println!("D1 {sql}: {err}");
        assert!(
            matches!(&err, SourceError::Sql(m) if m.contains("SQLITE_AUTH")),
            "got {err:?}"
        );
    }
    report();
}

/// D1 polls use the signature probe instead.
#[tokio::test]
#[ignore]
async fn schema_signature_changes_on_alter() {
    let (client, db) = setup().await;
    assert_eq!(client.schema_probe(), SchemaProbe::Signature);
    common::reset(&client, &db).await;
    let seen = common::probe_changes_on_alter(&client, &db, "herdlake_test_p2_alter").await;
    println!("D1 signature probe: {seen:?}");
    report();
}

#[tokio::test]
#[ignore]
async fn an_unknown_database_is_gone_and_a_bad_token_is_transient() {
    let (client, db) = setup().await;
    let unknown = DbRef {
        name: "herdlake-test-p2-missing".to_owned(),
        locator: uuid::Uuid::new_v4().to_string(),
    };
    let err = client
        .batch(&unknown, &["SELECT 1".to_owned()])
        .await
        .unwrap_err();
    assert!(matches!(err, SourceError::Gone), "got {err:?}");

    let bad = Client::D1(d1(Some("0123456789abcdefghijklmnopqrstuvwxyzABCD")));
    let err = bad.batch(&db, &["SELECT 1".to_owned()]).await.unwrap_err();
    assert!(matches!(err, SourceError::Transient(_)), "got {err:?}");
    let err = bad.discover().await.unwrap_err();
    assert!(matches!(err, SourceError::Transient(_)), "got {err:?}");
    report();
}

#[tokio::test]
#[ignore]
async fn discovery_finds_the_test_databases_only() {
    let client = d1(None);
    let mut expected = Vec::new();
    for name in DATABASES {
        expected.push(d1_test_database(&client, name).await.unwrap());
    }
    let mut found = Client::D1(client).discover().await.unwrap();
    found.sort_by(|a, b| a.name.cmp(&b.name));
    assert_eq!(found, expected);
    report();
}

#[test]
fn budget_never_exceeds_its_window() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()
        .unwrap();
    rt.block_on(async {
        let budget = ApiBudget::new(3, Duration::from_secs(1));
        let start = tokio::time::Instant::now();
        let mut at = Vec::new();
        for _ in 0..10 {
            budget.take().await;
            at.push(start.elapsed());
        }
        assert!(start.elapsed() >= Duration::from_secs(3), "{at:?}");
        // No window of one second ever holds more than three calls.
        for (i, t) in at.iter().enumerate() {
            let in_window = at[i..]
                .iter()
                .filter(|u| **u - *t < Duration::from_secs(1))
                .count();
            assert!(in_window <= 3, "{at:?}");
        }
        assert_eq!(budget.used(), 10);
    });
    assert_eq!(ApiBudget::for_share(0.3).max_calls(), 360);
}
