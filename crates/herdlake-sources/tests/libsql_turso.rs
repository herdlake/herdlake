//! The libSQL checks against the real Turso database named by `TURSO_URL`
//! and `TURSO_KEY` in the repository `.env`. Run with
//! `cargo test -p herdlake-sources --test libsql_turso -- --ignored --test-threads=1`.
//!
//! Only tables named `herdlake_test_p2_*` are created, and every test drops
//! what it created. Before any write a preflight refuses to run unless the
//! database holds nothing but such tables: no user objects, no Herdlake
//! capture.

mod common;

use herdlake_core::SchemaProbe;
use herdlake_core::config::LibsqlDatabase;
use herdlake_core::{Rows, SqlValue};
use herdlake_sources::{Client, DbRef, LibsqlClient};
use herdlake_testkit::env_var;

fn setup() -> (Client, DbRef) {
    let url = env_var("TURSO_URL").expect("TURSO_URL is not set");
    // As Turso shows it.
    let url = match url.strip_prefix("https://") {
        Some(rest) => format!("libsql://{rest}"),
        None => url,
    };
    let database = LibsqlDatabase {
        name: "turso".to_owned(),
        url,
        token: Some(env_var("TURSO_KEY").expect("TURSO_KEY is not set")),
    };
    let db = DbRef {
        name: database.name.clone(),
        locator: database.url.clone(),
    };
    (Client::Libsql(LibsqlClient::new(vec![database])), db)
}

/// Objects that must not be there before a test writes: anything that is
/// not a `herdlake_test_p2_*` table (or an index of one) or an SQLite
/// internal table, and anything Herdlake owns, which may be a live capture.
fn unexpected_objects(objects: &Rows) -> Vec<String> {
    let text = |i: usize, column: &str| match objects.get(i, column) {
        Some(SqlValue::Text(t)) => t.clone(),
        _ => String::new(),
    };
    (0..objects.rows.len())
        .filter_map(|i| {
            let (kind, name, tbl) = (text(i, "kind"), text(i, "name"), text(i, "tbl"));
            let lower = name.to_ascii_lowercase();
            let internal =
                lower.starts_with("sqlite_") && tbl.to_ascii_lowercase().starts_with("sqlite_");
            let allowed =
                !lower.starts_with("_herdlake_") && (tbl.starts_with(TEST_TABLES) || internal);
            (!allowed).then(|| format!("{kind} {name}"))
        })
        .collect()
}

const TEST_TABLES: &str = "herdlake_test_p2_";

/// Refuses to run unless the database holds only what these tests make:
/// install and uninstall act on the whole database, so a user table would
/// get triggers and a live capture would lose its triggers.
async fn preflight(client: &Client, db: &DbRef) {
    let objects = common::run(
        client,
        db,
        &["SELECT type AS kind, name AS name, tbl_name AS tbl FROM sqlite_schema"],
    )
    .await;
    let unexpected = unexpected_objects(&objects[0]);
    assert!(
        unexpected.is_empty(),
        "refusing to run: the Turso test database must hold only {TEST_TABLES}* tables \
         and no Herdlake capture objects, but it has: {}. Use an empty database, or drop \
         leftovers of an earlier run by hand.",
        unexpected.join(", ")
    );
}

/// Drops the given test tables and the capture tables, even when the test
/// body panicked. The preflight guarantees none of them predate the test.
struct Cleanup {
    client: Client,
    db: DbRef,
    tables: Vec<String>,
}

impl Cleanup {
    async fn new(tables: &[&str]) -> Self {
        let (client, db) = setup();
        preflight(&client, &db).await;
        Self {
            client,
            db,
            tables: tables.iter().map(|t| (*t).to_owned()).collect(),
        }
    }
}

impl Drop for Cleanup {
    fn drop(&mut self) {
        let mut sql: Vec<String> = self
            .tables
            .iter()
            .map(|t| format!("DROP TABLE IF EXISTS {t}"))
            .collect();
        sql.push("DROP TABLE IF EXISTS _herdlake_changes".to_owned());
        sql.push("DROP TABLE IF EXISTS _herdlake_meta".to_owned());
        // Drop runs inside the test's runtime, which cannot make progress
        // while it waits here, so clean up on a new runtime with a new
        // client (pooled connections belong to the old runtime).
        let (client, db) = setup();
        let done = std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(async {
                let _ = herdlake_sources::uninstall(&client, &db).await;
                client.batch(&db, &sql).await
            })
        })
        .join();
        if !matches!(done, Ok(Ok(_))) {
            eprintln!("cleanup of the Turso test tables failed");
        }
    }
}

#[tokio::test]
#[ignore]
async fn a_failing_statement_rolls_back_the_whole_batch() {
    let table = "herdlake_test_p2_rollback";
    let guard = Cleanup::new(&[table]).await;
    common::failing_statement_rolls_back(&guard.client, &guard.db, table).await;
}

#[tokio::test]
#[ignore]
async fn large_integers_survive_transport() {
    let (client, db) = setup();
    common::large_integers_survive_transport(&client, &db).await;
}

#[tokio::test]
#[ignore]
async fn install_then_poll_round_trip() {
    let table = "herdlake_test_p2_items";
    let guard = Cleanup::new(&[table]).await;
    let polled = common::install_then_poll(&guard.client, &guard.db, table).await;
    assert!(polled.schema_signature.parse::<i64>().is_ok());
}

#[tokio::test]
#[ignore]
async fn the_pragma_probe_changes_on_alter() {
    let table = "herdlake_test_p2_alter";
    let guard = Cleanup::new(&[table, "herdlake_test_p2_alter_2"]).await;
    assert_eq!(guard.client.schema_probe(), SchemaProbe::Pragma);
    let seen = common::probe_changes_on_alter(&guard.client, &guard.db, table).await;
    println!("Turso pragma probe: {seen:?}");
}

#[test]
fn the_preflight_refuses_foreign_and_herdlake_objects() {
    let rows = |objects: &[(&str, &str, &str)]| Rows {
        columns: vec!["kind".to_owned(), "name".to_owned(), "tbl".to_owned()],
        rows: objects
            .iter()
            .map(|(k, n, t)| {
                [*k, *n, *t]
                    .iter()
                    .map(|v| SqlValue::Text((*v).to_owned()))
                    .collect()
            })
            .collect(),
    };
    let ours = rows(&[
        ("table", "sqlite_sequence", "sqlite_sequence"),
        ("table", "herdlake_test_p2_items", "herdlake_test_p2_items"),
        (
            "index",
            "sqlite_autoindex_herdlake_test_p2_items_1",
            "herdlake_test_p2_items",
        ),
        (
            "index",
            "herdlake_test_p2_items_v",
            "herdlake_test_p2_items",
        ),
    ]);
    assert!(unexpected_objects(&ours).is_empty());
    let foreign = rows(&[
        ("table", "orders", "orders"),
        ("index", "sqlite_autoindex_orders_1", "orders"),
        ("view", "v", "v"),
    ]);
    assert_eq!(unexpected_objects(&foreign).len(), 3);
    let capture = rows(&[
        ("table", "_herdlake_meta", "_herdlake_meta"),
        (
            "trigger",
            "_herdlake_ai_herdlake_test_p2_items",
            "herdlake_test_p2_items",
        ),
    ]);
    assert_eq!(unexpected_objects(&capture).len(), 2);
}
