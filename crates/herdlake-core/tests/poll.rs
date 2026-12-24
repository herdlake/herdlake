//! Reads the change table the way a source does, on a real SQLite.

mod common;

use common::{exec, load, query, run, scalar};
use herdlake_core::{
    CaptureLimits, Op, PollRequest, SchemaProbe, install_sql, parse_poll, poll_sql,
    reset_capture_sql,
};
use rusqlite::Connection;

fn setup(limits: &CaptureLimits) -> Connection {
    let db = Connection::open_in_memory().unwrap();
    db.execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")
        .unwrap();
    let report = load(&db);
    exec(&db, &install_sql(&report, limits));
    db
}

fn poll(db: &Connection, req: &PollRequest) -> herdlake_core::PollResult {
    parse_poll(req, &run(db, &poll_sql(req))).unwrap()
}

fn req(after: i64, limit: u32) -> PollRequest {
    PollRequest {
        prune_below: None,
        check: None,
        after,
        limit,
        probe: SchemaProbe::Pragma,
    }
}

fn insert(db: &Connection, from: i64, to: i64) {
    for i in from..=to {
        db.execute("INSERT INTO t VALUES (?1, 'x')", [i]).unwrap();
    }
}

#[test]
fn poll_reads_changes_after_the_position_in_order() {
    let db = setup(&CaptureLimits::default());
    insert(&db, 1, 3);
    let first = poll(&db, &req(0, 2));
    let seqs: Vec<i64> = first.changes.iter().map(|c| c.seq).collect();
    assert_eq!(seqs, [1, 2]);
    assert_eq!(first.changes[0].table, "t");
    assert_eq!(first.changes[0].op, Op::Insert);
    assert_eq!(first.changes[0].pk, "[\"i:1\"]");
    assert_eq!(first.changes[0].row.as_deref(), Some("[\"i:1\",\"t:x\"]"));
    assert!(!first.restored && !first.overflow);
    let pragma = scalar(&db, "SELECT schema_version FROM pragma_schema_version");
    assert_eq!(first.schema_signature, pragma.to_string());
    assert_eq!(first.schema_ver, 1);
    assert_eq!(first.fingerprint.len(), 16);
    let second = poll(&db, &req(2, 2));
    let seqs: Vec<i64> = second.changes.iter().map(|c| c.seq).collect();
    assert_eq!(seqs, [3]);
}

#[test]
fn poll_prunes_below_the_confirmed_change_and_keeps_it() {
    let db = setup(&CaptureLimits::default());
    insert(&db, 1, 3);
    let nonce: String = db
        .query_row(
            "SELECT nonce FROM _herdlake_changes WHERE seq = 3",
            [],
            |r| r.get(0),
        )
        .unwrap();
    let request = PollRequest {
        prune_below: Some(3),
        check: Some((3, nonce)),
        after: 3,
        limit: 10,
        probe: SchemaProbe::Pragma,
    };
    let result = poll(&db, &request);
    assert!(!result.restored);
    assert!(result.changes.is_empty());
    let left = query(&db, "SELECT seq FROM _herdlake_changes");
    assert_eq!(left.rows.len(), 1);
    assert_eq!(scalar(&db, "SELECT seq FROM _herdlake_changes"), 3);
}

#[test]
fn a_missing_confirmed_change_means_the_database_was_restored() {
    let db = setup(&CaptureLimits::default());
    insert(&db, 1, 3);
    let wrong_nonce = PollRequest {
        check: Some((3, "ffff".to_owned())),
        ..req(0, 10)
    };
    assert!(poll(&db, &wrong_nonce).restored);
    let never_existed = PollRequest {
        check: Some((9, "ffff".to_owned())),
        ..req(0, 10)
    };
    assert!(poll(&db, &never_existed).restored);
}

#[test]
fn overflow_flag_is_reported_and_reset_clears_the_backlog() {
    let limits = CaptureLimits {
        max_rows: 256,
        ..CaptureLimits::default()
    };
    let db = setup(&limits);
    insert(&db, 1, 600);
    assert!(poll(&db, &req(0, 10)).overflow);

    exec(&db, &reset_capture_sql());
    let after_reset = poll(&db, &req(0, 10));
    assert!(!after_reset.overflow);
    assert!(after_reset.changes.is_empty());
    let base = scalar(
        &db,
        "SELECT seq FROM sqlite_sequence WHERE name = '_herdlake_changes'",
    );
    assert_eq!(
        scalar(
            &db,
            "SELECT v FROM _herdlake_meta WHERE k = 'logged_through'"
        ),
        base
    );

    insert(&db, 1001, 1001);
    let one = poll(&db, &req(0, 10));
    assert!(!one.overflow);
    assert_eq!(one.changes.len(), 1);

    // Drop that change, then write up to the next multiple of 256 with fewer
    // than 256 pending: the byte accounting starts from zero after the reset.
    exec(&db, &herdlake_core::prune_sql(base + 1));
    let next = (base / 256 + 1) * 256;
    insert(&db, 2000, 2000 + (next - base - 2));
    let seq = scalar(&db, "SELECT max(seq) FROM _herdlake_changes");
    assert_eq!(seq, next);
    let meta = |k: &str| {
        scalar(
            &db,
            &format!("SELECT v FROM _herdlake_meta WHERE k = '{k}'"),
        )
    };
    let pending = scalar(&db, "SELECT sum(bytes) FROM _herdlake_changes");
    assert!(pending > 0);
    assert_eq!(meta("logged_bytes") - meta("pruned_bytes"), pending);
    assert_eq!(meta("overflow"), 0);
}

fn signatures(probe: SchemaProbe) -> Vec<String> {
    let db = setup(&CaptureLimits::default());
    let read = |db: &Connection| {
        poll(
            db,
            &PollRequest {
                probe,
                ..req(0, 10)
            },
        )
        .schema_signature
    };
    let mut seen = vec![read(&db)];
    insert(&db, 1, 3);
    seen.push(read(&db));
    db.execute_batch("ALTER TABLE t ADD COLUMN extra TEXT")
        .unwrap();
    seen.push(read(&db));
    db.execute_batch("CREATE TABLE u (id INTEGER PRIMARY KEY)")
        .unwrap();
    seen.push(read(&db));
    seen
}

#[test]
fn the_pragma_probe_changes_with_the_schema_only() {
    let seen = signatures(SchemaProbe::Pragma);
    assert!(seen.iter().all(|s| s.parse::<i64>().is_ok()), "{seen:?}");
    assert_eq!(seen[0], seen[1], "writing rows is not a schema change");
    assert_ne!(seen[1], seen[2], "ADD COLUMN");
    assert_ne!(seen[2], seen[3], "CREATE TABLE");
}

#[test]
fn the_signature_probe_changes_with_the_schema_only() {
    let seen = signatures(SchemaProbe::Signature);
    for s in &seen {
        let (n, len) = s.split_once(':').expect("<n>:<len>");
        assert!(
            n.parse::<i64>().is_ok() && len.parse::<i64>().is_ok(),
            "{s}"
        );
    }
    assert_eq!(seen[0], seen[1], "writing rows is not a schema change");
    assert_ne!(seen[1], seen[2], "ADD COLUMN");
    assert_ne!(seen[2], seen[3], "CREATE TABLE");
    assert!(
        poll_sql(&PollRequest {
            probe: SchemaProbe::Signature,
            ..req(0, 1)
        })
        .iter()
        .all(|s| !s.contains("pragma_schema_version"))
    );
}
