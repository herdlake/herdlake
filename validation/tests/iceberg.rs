//! Needs the s3 and iceberg services from compose.yml.

use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;

use duckdb::Connection;
use herdlake_validation::iceberg::{IcebergConfig, Publisher};
use herdlake_validation::{LakeConfig, S3Config, StopOnDrop, TestDb, diff_rows, open_lake};

struct Setup {
    lake: Connection,
    reader: Connection,
    publisher: Publisher,
    _db: TestDb,
}

fn setup() -> Setup {
    let db = TestDb::new().unwrap();
    let cfg = LakeConfig {
        pg_url: db.url.clone(),
        data_path: format!(
            "s3://herdlake-test-lake/ice-{}/",
            db.url.rsplit('/').next().unwrap()
        ),
        s3: Some(S3Config::local()),
        inline_limit: 5000,
    };
    let config = IcebergConfig::local();
    let reader = open_lake(&cfg).unwrap();
    reader.execute_batch(&config.attach_sql("ice")).unwrap();
    Setup {
        lake: open_lake(&cfg).unwrap(),
        reader,
        publisher: Publisher::connect(config).unwrap(),
        _db: db,
    }
}

fn unique(name: &str) -> String {
    format!("{name}_{}", uuid::Uuid::new_v4().simple())
}

const ROWS: &str =
    "SELECT range AS id, CASE WHEN range % 10 > 0 THEN range * 0.25::DOUBLE END AS amount,
    'name ' || range AS name, encode('b' || range) AS payload FROM range(5000)";

fn delete_files(c: &Connection, table: &str) -> i64 {
    c.query_row(
        &format!("SELECT count(*) FROM iceberg_metadata(ice.herdlake_test.{table}) WHERE manifest_content <> 'DATA'"),
        [],
        |r| r.get(0),
    )
    .unwrap()
}

#[test]
fn replacing_current_state_leaves_only_the_new_rows() {
    let s = setup();
    let table = unique("current");
    s.lake
        .execute_batch(&format!("CREATE TABLE lake.t AS {ROWS}"))
        .unwrap();
    for change in [
        "",
        "UPDATE lake.t SET name = 'new' WHERE id < 10; DELETE FROM lake.t WHERE id > 4000;",
    ] {
        s.lake.execute_batch(change).unwrap();
        s.publisher
            .publish_current(&s.lake, "FROM lake.t", &table)
            .unwrap();
        let diff = diff_rows(
            &s.lake,
            "FROM lake.t",
            &s.reader,
            &format!("FROM ice.herdlake_test.{table}"),
        )
        .unwrap();
        assert!(diff.is_empty(), "{:?}", &diff[..1]);
        assert_eq!(delete_files(&s.reader, &table), 0);
    }
}

#[test]
fn an_empty_table_can_be_published() {
    let s = setup();
    let table = unique("empty");
    s.lake
        .execute_batch(&format!("CREATE TABLE lake.t AS {ROWS}"))
        .unwrap();
    s.publisher
        .publish_current(&s.lake, "FROM lake.t", &table)
        .unwrap();
    s.publisher
        .publish_current(&s.lake, "FROM lake.t WHERE false", &table)
        .unwrap();
    let n: i64 = s
        .reader
        .query_row(
            &format!("SELECT count(*) FROM ice.herdlake_test.{table}"),
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(n, 0);
}

#[test]
fn readers_never_see_a_partial_replacement() {
    let s = setup();
    let table = unique("swap");
    s.publisher
        .publish_current(&s.lake, "FROM range(5000)", &table)
        .unwrap();
    let stop = AtomicBool::new(false);
    let Setup {
        lake,
        reader,
        publisher,
        _db,
    } = s;
    thread::scope(|scope| {
        let (stop, name) = (&stop, &table);
        let reads = scope.spawn(move || {
            let mut reads = 0;
            while !stop.load(Ordering::Relaxed) {
                let sql = format!("SELECT count(*) FROM ice.herdlake_test.{name}");
                let n: i64 = reader.query_row(&sql, [], |r| r.get(0)).unwrap();
                assert!(n == 5000 || n == 5001, "saw {n} rows");
                reads += 1;
            }
            reads
        });
        // A panic below stops the reader too, instead of a hang.
        let _stop = StopOnDrop(stop);
        for i in 0..20 {
            assert!(!reads.is_finished(), "the reader stopped early");
            let sql = format!("FROM range({})", 5000 + i % 2);
            publisher.publish_current(&lake, &sql, &table).unwrap();
        }
        stop.store(true, Ordering::Relaxed);
        assert!(reads.join().unwrap() > 20);
    });
}

#[test]
fn appended_changes_are_neither_lost_nor_repeated_after_a_crash() {
    let s = setup();
    let table = unique("changes");
    s.lake
        .execute_batch("CREATE TABLE lake.c (batch BIGINT, v VARCHAR)")
        .unwrap();
    let select =
        |after: i64, upto: i64| format!("FROM lake.c WHERE batch > {after} AND batch <= {upto}");
    for batch in 0..10 {
        s.lake
            .execute_batch(&format!(
                "INSERT INTO lake.c SELECT {batch}, 'v' || range FROM range(100)"
            ))
            .unwrap();
        if batch == 5 {
            // Everything is written, but the process dies before the commit.
            s.publisher
                .write_changes_without_commit(&s.lake, &select, batch, &table)
                .unwrap();
        }
        s.publisher
            .publish_changes(&s.lake, &select, batch, &table)
            .unwrap();
        // A retry after a lost response must not append twice.
        s.publisher
            .publish_changes(&s.lake, &select, batch, &table)
            .unwrap();
    }
    let diff = diff_rows(
        &s.lake,
        "FROM lake.c",
        &s.reader,
        &format!("FROM ice.herdlake_test.{table}"),
    )
    .unwrap();
    assert!(diff.is_empty(), "{:?}", &diff[..1]);
}

#[test]
fn a_concurrent_commit_is_rejected_instead_of_overwritten() {
    let s = setup();
    let table = unique("race");
    s.publisher
        .publish_current(&s.lake, "FROM range(10)", &table)
        .unwrap();
    let stale = s
        .publisher
        .prepare_current(&s.lake, "FROM range(20)", &table)
        .unwrap();
    s.publisher
        .publish_current(&s.lake, "FROM range(30)", &table)
        .unwrap();
    assert!(s.publisher.commit(stale).is_err());
}

/// A batch committed after the caller chose `upto` must wait for the next
/// publish instead of being published twice.
#[test]
fn a_batch_committed_during_publishing_is_published_once() {
    let s = setup();
    let table = unique("late");
    s.lake
        .execute_batch("CREATE TABLE lake.c (batch BIGINT, v VARCHAR)")
        .unwrap();
    let select =
        |after: i64, upto: i64| format!("FROM lake.c WHERE batch > {after} AND batch <= {upto}");
    s.lake
        .execute_batch("INSERT INTO lake.c SELECT 1, 'v' || range FROM range(10)")
        .unwrap();
    // The caller saw batch 1 as the newest, then batch 2 landed.
    s.lake
        .execute_batch("INSERT INTO lake.c SELECT 2, 'w' || range FROM range(10)")
        .unwrap();
    s.publisher
        .publish_changes(&s.lake, &select, 1, &table)
        .unwrap();
    s.publisher
        .publish_changes(&s.lake, &select, 2, &table)
        .unwrap();
    let diff = diff_rows(
        &s.lake,
        "FROM lake.c",
        &s.reader,
        &format!("FROM ice.herdlake_test.{table}"),
    )
    .unwrap();
    assert!(diff.is_empty(), "{:?}", &diff[..1]);
}
