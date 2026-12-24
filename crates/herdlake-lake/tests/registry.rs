use herdlake_lake::{DbRow, LockHeld, PollTimes, Registry, Status, lock};
use herdlake_testkit::TestDb;

fn row(source: &str, db: &str) -> DbRow {
    DbRow {
        source: source.to_owned(),
        db: db.to_owned(),
        tenant: format!("tenant-{db}"),
        locator: format!("loc-{db}"),
        status: Status::Pending,
        installed: false,
        last_change_at: None,
        last_poll_at: None,
        error: None,
        error_count: 0,
        deleted_at: None,
        warning: None,
    }
}

#[test]
fn rows_are_scoped_by_workspace() {
    let pg = TestDb::new().unwrap();
    let mut a = Registry::connect(&pg.url, "ws-a").unwrap();
    let mut b = Registry::connect(&pg.url, "ws-b").unwrap();
    a.upsert_db(&row("s", "one")).unwrap();
    a.upsert_db(&row("s", "two")).unwrap();
    b.upsert_db(&row("s", "one")).unwrap();
    assert_eq!(a.dbs("s").unwrap().len(), 2);
    assert_eq!(b.dbs("s").unwrap().len(), 1);

    // Writes in one workspace never reach the other.
    a.set_status("s", "one", Status::Live).unwrap();
    a.record_error("s", "one", "boom").unwrap();
    let bone = &b.dbs("s").unwrap()[0];
    assert_eq!(bone.status, Status::Pending);
    assert_eq!(bone.error, None);
    assert_eq!(bone.error_count, 0);
    b.set_status("s", "two", Status::Live).unwrap(); // absent in ws-b: no effect
    assert_eq!(a.dbs("s").unwrap()[1].status, Status::Pending);
    assert!(b.dbs("other").unwrap().is_empty());
}

#[test]
fn rows_round_trip_and_errors_accumulate_until_cleared() {
    let pg = TestDb::new().unwrap();
    let mut r = Registry::connect(&pg.url, "default").unwrap();
    let now = chrono::DateTime::from_timestamp(1_800_000_000, 123_000).unwrap();
    let mut full = row("s", "d");
    full.status = Status::NotInstalled;
    full.installed = true;
    full.last_change_at = Some(now);
    full.last_poll_at = Some(now);
    full.deleted_at = Some(now);
    r.upsert_db(&full).unwrap();
    assert_eq!(r.dbs("s").unwrap(), [full.clone()]);

    // Upsert replaces the row.
    full.locator = "new".to_owned();
    full.status = Status::Snapshotting;
    r.upsert_db(&full).unwrap();
    assert_eq!(r.dbs("s").unwrap(), [full.clone()]);

    r.record_error("s", "d", "first").unwrap();
    r.record_error("s", "d", "second").unwrap();
    let got = &r.dbs("s").unwrap()[0];
    assert_eq!((got.error.as_deref(), got.error_count), (Some("second"), 2));
    assert_eq!(got.status, Status::Snapshotting);
    r.clear_error("s", "d").unwrap();
    let got = &r.dbs("s").unwrap()[0];
    assert_eq!((got.error.as_deref(), got.error_count), (None, 0));

    for st in [
        Status::Pending,
        Status::Snapshotting,
        Status::Live,
        Status::Error,
        Status::Deleted,
        Status::NotInstalled,
    ] {
        r.set_status("s", "d", st).unwrap();
        assert_eq!(r.dbs("s").unwrap()[0].status, st);
    }
}

#[test]
fn a_second_lock_on_the_same_workspace_is_refused() {
    let pg = TestDb::new().unwrap();
    let first = lock(&pg.url, "default").unwrap();
    let err = match lock(&pg.url, "default") {
        Ok(_) => panic!("second lock must fail"),
        Err(e) => e.to_string(),
    };
    assert!(
        err.contains("another herdlake process is using this lake"),
        "{err}"
    );
    // Another workspace is independent.
    let other = lock(&pg.url, "other").unwrap();
    drop(first);
    let _again = lock(&pg.url, "default").unwrap();
    drop(other);
}

#[test]
fn a_workspace_named_like_the_schema_lock_does_not_clash() {
    let pg = TestDb::new().unwrap();
    let _lock = lock(&pg.url, "registry-schema").unwrap();
    let _reg = Registry::connect(&pg.url, "registry-schema").unwrap();
}

#[test]
fn scheduler_updates_touch_only_their_fields() {
    let pg = TestDb::new().unwrap();
    let mut r = Registry::connect(&pg.url, "default").unwrap();
    let mut w = row("s", "w");
    w.warning = Some("no tenant mapping".to_owned());
    r.upsert_db(&w).unwrap();
    r.upsert_db(&row("s", "x")).unwrap();
    r.upsert_db(&row("other", "w")).unwrap();
    assert_eq!(r.dbs("s").unwrap()[0], w);

    r.set_installed("s", "w", true).unwrap();
    let t1 = chrono::DateTime::from_timestamp(1_800_000_000, 0).unwrap();
    let t2 = chrono::DateTime::from_timestamp(1_800_000_100, 0).unwrap();
    r.record_polls(
        "s",
        &[
            PollTimes {
                db: "w".to_owned(),
                last_poll_at: Some(t1),
                last_change_at: Some(t2),
                read_at: None,
            },
            PollTimes {
                db: "x".to_owned(),
                last_poll_at: Some(t2),
                last_change_at: None,
                read_at: None,
            },
        ],
    )
    .unwrap();
    r.record_polls(
        "s",
        &[PollTimes {
            db: "w".to_owned(),
            last_poll_at: Some(t2),
            last_change_at: None,
            read_at: None,
        }],
    )
    .unwrap();
    r.mark_deleted("s", "x").unwrap();
    let rows = r.dbs("s").unwrap();
    assert!(rows[0].installed);
    assert_eq!(rows[0].last_poll_at, Some(t2));
    assert_eq!(
        rows[0].last_change_at,
        Some(t2),
        "None keeps the stored value"
    );
    assert_eq!(rows[0].status, Status::Pending);
    assert_eq!(rows[1].last_poll_at, Some(t2));
    assert_eq!(rows[1].last_change_at, None);
    assert_eq!(rows[1].status, Status::Deleted);
    assert!(rows[1].deleted_at.is_some());
    // Other sources are untouched.
    assert_eq!(r.dbs("other").unwrap(), [row("other", "w")]);
}

#[test]
fn tenants_are_read_from_a_mapping_table() {
    let pg = TestDb::new().unwrap();
    let mut admin = postgres::Client::connect(&pg.url, postgres::NoTls).unwrap();
    admin
        .batch_execute(
            "CREATE SCHEMA m; CREATE TABLE m.\"Map\" (db TEXT, tenant TEXT); \
             INSERT INTO m.\"Map\" VALUES ('a', 'acme'), ('b', NULL), ('c', 'other');",
        )
        .unwrap();
    let mut r = Registry::connect(&pg.url, "default").unwrap();
    let got = r
        .tenants("m.Map", &["a".to_owned(), "b".to_owned(), "z".to_owned()])
        .unwrap();
    assert_eq!(got.len(), 1);
    assert_eq!(got["a"], "acme");
    assert!(r.tenants("m.missing", &["a".to_owned()]).is_err());
}

#[test]
fn a_refused_lock_is_typed_and_a_held_lock_checks_out() {
    let pg = TestDb::new().unwrap();
    let mut first = lock(&pg.url, "default").unwrap();
    first.check().unwrap();
    let err = match lock(&pg.url, "default") {
        Ok(_) => panic!("second lock must fail"),
        Err(e) => e,
    };
    assert!(err.downcast_ref::<LockHeld>().is_some(), "{err:#}");

    // A lock whose session ended is lost, and the check says so.
    let mut admin = postgres::Client::connect(&pg.url, postgres::NoTls).unwrap();
    admin
        .execute(
            "SELECT pg_terminate_backend(pid) FROM pg_locks \
             WHERE locktype = 'advisory' AND pid <> pg_backend_pid() \
             AND database = (SELECT oid FROM pg_database WHERE datname = current_database())",
            &[],
        )
        .unwrap();
    assert!(first.check().is_err());
}

#[test]
fn an_unreadable_version_is_not_a_lost_lock() {
    let db = TestDb::new().unwrap();
    // No DuckLake tables in this database.
    let mut guard = lock(&db.url, "default").unwrap();
    assert_eq!(guard.check_version().unwrap(), None);
    assert_eq!(guard.version(), None);
    let mut pg = postgres::Client::connect(&db.url, postgres::NoTls).unwrap();
    pg.batch_execute(
        "CREATE TABLE ducklake_snapshot (snapshot_id BIGINT); INSERT INTO ducklake_snapshot VALUES (3)",
    )
    .unwrap();
    assert_eq!(guard.check_version().unwrap(), Some(3));
    assert_eq!(guard.version(), Some(3));
    // A broken connection is a lost lock for the check alone.
    pg.batch_execute(
        "SELECT pg_terminate_backend(pid) FROM pg_stat_activity \
         WHERE datname = current_database() AND pid <> pg_backend_pid()",
    )
    .unwrap();
    assert_eq!(guard.version(), None);
    assert!(guard.check_version().is_err());
    assert!(guard.check().is_err());
}
