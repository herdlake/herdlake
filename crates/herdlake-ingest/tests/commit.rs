use std::collections::HashMap;
use std::sync::Arc;

use duckdb::Connection;
use herdlake_core::config::LakeSection;
use herdlake_core::{Column, LakeType, Op, RawChange, Table, declared_type};
use herdlake_ingest::{
    Batch, Buffer, Committer, DbKey, DecodeError, Decoded, Folder, Layouts, WriterFenced,
    current_sql, decode,
};
use herdlake_lake::{Catalog, Role, open_lake};
use herdlake_testkit::TestDb;

struct TestLake {
    _db: TestDb,
    _dir: tempfile::TempDir,
    cfg: LakeSection,
}

fn test_lake() -> TestLake {
    let db = TestDb::new().unwrap();
    let dir = tempfile::tempdir().unwrap();
    let cfg = LakeSection {
        catalog: db.url.clone(),
        data_path: format!("{}/", dir.path().display()),
        memory_limit: "1GB".to_owned(),
        inlining_row_limit: Some(100_000),
        catalog_max_connections: None,
        s3: None,
    };
    TestLake {
        _db: db,
        _dir: dir,
        cfg,
    }
}

impl TestLake {
    fn conn(&self) -> Connection {
        open_lake(&self.cfg, Role::Commit).unwrap()
    }
}

fn table(name: &str, cols: &[(&str, &str)], pk: &[&str]) -> Table {
    Table {
        name: name.to_owned(),
        columns: cols
            .iter()
            .map(|(n, t)| Column {
                name: (*n).to_owned(),
                declared_type: (*t).to_owned(),
                default_sql: None,
            })
            .collect(),
        pk: pk.iter().map(|s| (*s).to_owned()).collect(),
        rowid_pk: pk.is_empty(),
        unique: Vec::new(),
        rowid_alias: if pk.is_empty() { Some("rowid") } else { None },
    }
}

/// Creates the lake tables of `tables` under source "src" and returns the layouts.
fn layouts(conn: &Connection, tables: &[Table]) -> Layouts {
    let catalog = Catalog::new(conn);
    catalog.ensure_internal().unwrap();
    let mut out = HashMap::new();
    for t in tables {
        let decl: HashMap<String, String> = t
            .columns
            .iter()
            .map(|c| (c.name.clone(), c.declared_type.clone()))
            .collect();
        let ty = |c: &str| declared_type(&decl[c]).unwrap_or(LakeType::Varchar);
        let layout = catalog.ensure_table("src", t, &ty).unwrap();
        out.insert(("src".to_owned(), t.name.clone()), layout);
    }
    out
}

fn key(db: &str) -> DbKey {
    (Arc::from("src"), Arc::from(db))
}

/// A change of `db` in table `tbl`: `row` lists encoded cells, `None` for deletes.
fn change(
    db: &str,
    tbl: &str,
    seq: i64,
    op: Op,
    pk: &str,
    row: Option<&str>,
    tables: &[Table],
) -> Decoded {
    let cols: HashMap<String, Arc<[String]>> = tables
        .iter()
        .map(|t| {
            (
                t.name.clone(),
                t.columns.iter().map(|c| c.name.clone()).collect(),
            )
        })
        .collect();
    let raw = RawChange {
        seq,
        nonce: format!("n{seq}"),
        table: tbl.to_owned(),
        op,
        pk: pk.to_owned(),
        row: row.map(str::to_owned),
        schema_ver: 1,
        ts_ms: 1_700_000_000_000 + seq,
    };
    decode(
        key(db),
        Arc::from(format!("tenant-{db}").as_str()),
        &|t: &str, _ver: i64| cols.get(t).cloned(),
        raw,
    )
    .unwrap()
}

fn buffered(changes: Vec<Decoded>) -> Batch {
    let buffer = Buffer::new(usize::MAX);
    let mut per_db: Vec<(DbKey, Vec<Decoded>)> = Vec::new();
    for c in changes {
        match per_db.iter_mut().find(|(k, _)| *k == c.key) {
            Some((_, v)) => v.push(c),
            None => per_db.push((c.key.clone(), vec![c])),
        }
    }
    for (k, v) in per_db {
        buffer.push(&k, v).unwrap();
    }
    buffer.take(usize::MAX)
}

type Row = Vec<Option<String>>;

fn rows(conn: &Connection, sql: &str) -> Vec<Row> {
    let mut stmt = conn.prepare(sql).unwrap();
    let mut out = Vec::new();
    let mut result = stmt.query([]).unwrap();
    while let Some(r) = result.next().unwrap() {
        let n = r.as_ref().column_count();
        out.push(
            (0..n)
                .map(|i| {
                    let v: duckdb::types::Value = r.get(i).unwrap();
                    match v {
                        duckdb::types::Value::Null => None,
                        duckdb::types::Value::Text(s) => Some(s),
                        other => Some(format!("{other:?}")),
                    }
                })
                .collect(),
        );
    }
    out
}

fn count(conn: &Connection, table: &str) -> i64 {
    conn.query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r.get(0))
        .unwrap()
}

fn s(v: &str) -> Option<String> {
    Some(v.to_owned())
}

fn items() -> Table {
    table(
        "items",
        &[("id", "INTEGER"), ("name", "TEXT"), ("n", "INTEGER")],
        &["id"],
    )
}

fn notes() -> Table {
    table("notes", &[("body", "TEXT")], &[])
}

/// Current items as (db, pk, id, name, n), and current notes as (db, rowid, body).
fn current(conn: &Connection, l: &Layouts) -> (Vec<Row>, Vec<Row>) {
    let items = &l[&("src".to_owned(), "items".to_owned())];
    let notes = &l[&("src".to_owned(), "notes".to_owned())];
    (
        rows(
            conn,
            &format!(
                "SELECT _hl_db, _hl_pk, CAST(id AS VARCHAR), name, CAST(n AS VARCHAR) FROM ({}) ORDER BY 1, 2",
                current_sql(items)
            ),
        ),
        rows(
            conn,
            &format!(
                "SELECT _hl_db, CAST(_hl_rowid AS VARCHAR), body, _hl_tenant FROM ({}) ORDER BY 1, 2",
                current_sql(notes)
            ),
        ),
    )
}

#[test]
fn commit_and_fold_give_the_latest_version_per_key() {
    let lake = test_lake();
    let conn = lake.conn();
    let tables = [items(), notes()];
    let l = layouts(&conn, &tables);
    let t = &tables;
    let mut committer = Committer::open(conn).unwrap();

    let first = vec![
        change(
            "d1",
            "items",
            1,
            Op::Insert,
            r#"["i:1"]"#,
            Some(r#"["i:1","t:a","i:1"]"#),
            t,
        ),
        change(
            "d1",
            "items",
            2,
            Op::Insert,
            r#"["i:2"]"#,
            Some(r#"["i:2","t:b","i:2"]"#),
            t,
        ),
        change(
            "d1",
            "items",
            3,
            Op::Update,
            r#"["i:1"]"#,
            Some(r#"["i:1","t:a2","i:10"]"#),
            t,
        ),
        change("d1", "items", 4, Op::Delete, r#"["i:2"]"#, None, t),
        change(
            "d1",
            "notes",
            5,
            Op::Insert,
            r#"["i:7"]"#,
            Some(r#"["t:hello"]"#),
            t,
        ),
        change(
            "d2",
            "items",
            1,
            Op::Insert,
            r#"["i:1"]"#,
            Some(r#"["i:1","t:x","i:5"]"#),
            t,
        ),
        // A key change is a delete of the old key and an insert of the new one.
        change("d2", "items", 2, Op::Delete, r#"["i:1"]"#, None, t),
        change(
            "d2",
            "items",
            3,
            Op::Insert,
            r#"["i:7"]"#,
            Some(r#"["i:7","t:x","i:5"]"#),
            t,
        ),
        change(
            "d3",
            "items",
            1,
            Op::Insert,
            r#"["i:1"]"#,
            Some(r#"["i:1","t:y","i:1"]"#),
            t,
        ),
    ];
    let outcome = committer.commit(buffered(first), &l).unwrap();
    assert_eq!(outcome.batch_no, 1);
    assert_eq!(outcome.mismatches, 0);
    assert_eq!(outcome.committed[&key("d1")], (5, "n5".to_owned()));
    assert_eq!(outcome.committed[&key("d2")], (3, "n3".to_owned()));

    let second = vec![
        // Recheck with a row is an upsert, without a row a delete.
        change(
            "d1",
            "items",
            6,
            Op::Recheck,
            r#"["i:5"]"#,
            Some(r#"["i:5","t:r","i:50"]"#),
            t,
        ),
        change("d1", "items", 7, Op::Recheck, r#"["i:1"]"#, None, t),
        change(
            "d1",
            "notes",
            8,
            Op::Update,
            r#"["i:7"]"#,
            Some(r#"["t:bye"]"#),
            t,
        ),
        change(
            "d3",
            "items",
            2,
            Op::Update,
            r#"["i:1"]"#,
            Some(r#"["i:1","t:y2","i:2"]"#),
            t,
        ),
        change(
            "d3",
            "items",
            3,
            Op::Insert,
            r#"["i:3"]"#,
            Some(r#"["i:3","t:z","i:3"]"#),
            t,
        ),
    ];
    let outcome = committer.commit(buffered(second), &l).unwrap();
    assert_eq!(outcome.batch_no, 2);

    let expected_items = vec![
        vec![s("d1"), s(r#"["i:5"]"#), s("5"), s("r"), s("50")],
        vec![s("d2"), s(r#"["i:7"]"#), s("7"), s("x"), s("5")],
        vec![s("d3"), s(r#"["i:1"]"#), s("1"), s("y2"), s("2")],
        vec![s("d3"), s(r#"["i:3"]"#), s("3"), s("z"), s("3")],
    ];
    let expected_notes = vec![vec![s("d1"), s("7"), s("bye"), s("tenant-d1")]];
    let check = lake.conn();
    assert_eq!(
        current(&check, &l),
        (expected_items.clone(), expected_notes.clone())
    );

    let folder = Folder::new(lake.conn(), committer.active());
    let report = folder.fold(&l).unwrap();
    assert_eq!(report.log_rows, 14);
    assert_eq!(current(&check, &l), (expected_items, expected_notes));
    for layout in l.values() {
        for seg in &layout.segments {
            assert_eq!(count(&check, seg), 0, "{seg} is empty after the fold");
        }
    }
    let items_layout = &l[&("src".to_owned(), "items".to_owned())];
    assert_eq!(count(&check, &items_layout.lake), 4);
    assert_eq!(count(&check, &items_layout.log), 12);
    let log = rows(
        &check,
        &format!(
            "SELECT op, pk, cols, \"row\" FROM {} WHERE _hl_db = 'd1' AND _hl_seq = 7",
            items_layout.log
        ),
    );
    assert_eq!(
        log,
        vec![vec![
            s("c"),
            s(r#"["i:1"]"#),
            s(r#"["id","name","n"]"#),
            None
        ]]
    );
}

#[test]
fn changes_at_or_below_the_committed_position_are_dropped() {
    let lake = test_lake();
    let conn = lake.conn();
    let tables = [items()];
    let l = layouts(&conn, &tables);
    let t = &tables;
    let mut committer = Committer::open(conn).unwrap();
    let batch = (1..=3)
        .map(|i| {
            let row = format!(r#"["i:{i}","t:v{i}","i:{i}"]"#);
            change(
                "d1",
                "items",
                i,
                Op::Insert,
                &format!(r#"["i:{i}"]"#),
                Some(&row),
                t,
            )
        })
        .collect();
    committer.commit(buffered(batch), &l).unwrap();
    assert_eq!(committer.positions()[&key("d1")], (3, "n3".to_owned()));

    // A replay of 2 and 3 with other values, then one new change.
    let replay = vec![
        change(
            "d1",
            "items",
            2,
            Op::Update,
            r#"["i:2"]"#,
            Some(r#"["i:2","t:bad","i:0"]"#),
            t,
        ),
        change("d1", "items", 3, Op::Delete, r#"["i:3"]"#, None, t),
        change(
            "d1",
            "items",
            4,
            Op::Insert,
            r#"["i:4"]"#,
            Some(r#"["i:4","t:v4","i:4"]"#),
            t,
        ),
    ];
    let outcome = committer.commit(buffered(replay), &l).unwrap();
    assert_eq!(outcome.committed[&key("d1")], (4, "n4".to_owned()));

    // Nothing new at all: no batch is used up.
    let stale = vec![change("d1", "items", 4, Op::Delete, r#"["i:4"]"#, None, t)];
    let outcome = committer.commit(buffered(stale), &l).unwrap();
    assert!(outcome.committed.is_empty());

    let layout = &l[&("src".to_owned(), "items".to_owned())];
    let check = lake.conn();
    let names = |c: &Connection| {
        rows(
            c,
            &format!("SELECT name FROM ({}) ORDER BY id", current_sql(layout)),
        )
    };
    let expected = vec![vec![s("v1")], vec![s("v2")], vec![s("v3")], vec![s("v4")]];
    assert_eq!(names(&check), expected);
    Folder::new(lake.conn(), committer.active())
        .fold(&l)
        .unwrap();
    assert_eq!(names(&check), expected);
    assert_eq!(count(&check, &layout.log), 4);
    let stored: Vec<(DbKey, i64, String)> = herdlake_ingest::lake_offsets(&check)
        .unwrap()
        .into_iter()
        .map(|(k, o)| (k, o.seq, o.nonce))
        .collect();
    assert_eq!(stored, vec![(key("d1"), 4, "n4".to_owned())]);
}

#[test]
fn the_batch_counter_survives_a_restart() {
    let lake = test_lake();
    let conn = lake.conn();
    let tables = [items()];
    let l = layouts(&conn, &tables);
    let t = &tables;
    let mut committer = Committer::open(conn).unwrap();
    for i in 1..=3 {
        let row = format!(r#"["i:{i}","t:v","i:{i}"]"#);
        let c = change(
            "d1",
            "items",
            i,
            Op::Insert,
            &format!(r#"["i:{i}"]"#),
            Some(&row),
            t,
        );
        assert_eq!(committer.commit(buffered(vec![c]), &l).unwrap().batch_no, i);
    }
    drop(committer);

    let mut committer = Committer::open(lake.conn()).unwrap();
    assert_eq!(committer.positions()[&key("d1")], (3, "n3".to_owned()));
    let c = change(
        "d1",
        "items",
        4,
        Op::Insert,
        r#"["i:4"]"#,
        Some(r#"["i:4","t:v","i:4"]"#),
        t,
    );
    assert_eq!(committer.commit(buffered(vec![c]), &l).unwrap().batch_no, 4);

    Folder::new(lake.conn(), committer.active())
        .fold(&l)
        .unwrap();
    let layout = &l[&("src".to_owned(), "items".to_owned())];
    let batches = rows(
        &lake.conn(),
        &format!(
            "SELECT CAST(_hl_batch AS VARCHAR) FROM {} ORDER BY _hl_batch",
            layout.log
        ),
    );
    assert_eq!(
        batches,
        vec![vec![s("1")], vec![s("2")], vec![s("3")], vec![s("4")]]
    );
}

#[test]
fn a_value_that_does_not_fit_goes_to_mismatch_losslessly() {
    let lake = test_lake();
    let conn = lake.conn();
    let tables = [items()];
    let l = layouts(&conn, &tables);
    let t = &tables;
    let mut committer = Committer::open(conn).unwrap();
    let batch = vec![
        // An older version of the same key in the same batch: only the
        // latest version is converted, so it is counted once.
        change(
            "d1",
            "items",
            1,
            Op::Insert,
            r#"["i:1"]"#,
            Some(r#"["i:1","t:x","t:old"]"#),
            t,
        ),
        change(
            "d1",
            "items",
            2,
            Op::Update,
            r#"["i:1"]"#,
            Some(r#"["i:1","t:x","t:abc"]"#),
            t,
        ),
    ];
    let outcome = committer.commit(buffered(batch), &l).unwrap();
    assert_eq!(outcome.mismatches, 1);

    let layout = &l[&("src".to_owned(), "items".to_owned())];
    let check = lake.conn();
    let read = |c: &Connection| {
        rows(
            c,
            &format!(
                "SELECT CAST(id AS VARCHAR), name, CAST(n AS VARCHAR), _hl_mismatch FROM ({})",
                current_sql(layout)
            ),
        )
    };
    let expected = vec![vec![s("1"), s("x"), None, s(r#"{"n":"t:abc"}"#)]];
    assert_eq!(read(&check), expected);
    Folder::new(lake.conn(), committer.active())
        .fold(&l)
        .unwrap();
    assert_eq!(read(&check), expected);
    assert_eq!(count(&check, &layout.lake), 1);
}

#[test]
fn a_segment_left_by_a_crash_is_folded_before_the_active_one() {
    let lake = test_lake();
    let conn = lake.conn();
    let tables = [items()];
    let l = layouts(&conn, &tables);
    let t = &tables;
    let mut committer = Committer::open(conn).unwrap();
    let old = vec![
        change(
            "d1",
            "items",
            1,
            Op::Insert,
            r#"["i:1"]"#,
            Some(r#"["i:1","t:old","i:1"]"#),
            t,
        ),
        change(
            "d1",
            "items",
            2,
            Op::Insert,
            r#"["i:2"]"#,
            Some(r#"["i:2","t:gone","i:2"]"#),
            t,
        ),
    ];
    committer.commit(buffered(old), &l).unwrap();
    // A fold sealed the segment and crashed before folding it.
    let sealed = committer.active().seal();
    let new = vec![
        change(
            "d1",
            "items",
            3,
            Op::Update,
            r#"["i:1"]"#,
            Some(r#"["i:1","t:new","i:1"]"#),
            t,
        ),
        change("d1", "items", 4, Op::Delete, r#"["i:2"]"#, None, t),
    ];
    committer.commit(buffered(new), &l).unwrap();
    let layout = &l[&("src".to_owned(), "items".to_owned())];
    let check = lake.conn();
    assert_eq!(count(&check, &layout.segments[sealed]), 2);
    assert_eq!(count(&check, &layout.segments[1 - sealed]), 2);
    drop(committer);

    // After a restart the committer keeps writing to the newer segment.
    let mut committer = Committer::open(lake.conn()).unwrap();
    assert_eq!(committer.active().index(), 1 - sealed);
    let more = vec![change(
        "d1",
        "items",
        5,
        Op::Insert,
        r#"["i:9"]"#,
        Some(r#"["i:9","t:nine","i:9"]"#),
        t,
    )];
    committer.commit(buffered(more), &l).unwrap();
    assert_eq!(count(&check, &layout.segments[1 - sealed]), 3);

    let folder = Folder::new(lake.conn(), committer.active());
    folder.fold(&l).unwrap();
    let current = rows(
        &check,
        &format!("SELECT name FROM {} ORDER BY id", layout.lake),
    );
    assert_eq!(current, vec![vec![s("new")], vec![s("nine")]]);
    assert_eq!(count(&check, &layout.log), 5);
}

#[test]
fn the_buffer_refuses_pushes_beyond_its_limit_and_keeps_order() {
    let t = &[items()];
    let row = r#"["i:1","t:x","i:1"]"#;
    let one = change("d1", "items", 1, Op::Insert, r#"["i:1"]"#, Some(row), t);
    let size = one.approx_bytes();
    let buffer = Buffer::new(size * 3);

    let c = |db: &str, seq: i64| change(db, "items", seq, Op::Insert, r#"["i:1"]"#, Some(row), t);
    buffer
        .push(&key("d1"), vec![c("d1", 1), c("d1", 2)])
        .unwrap();
    assert_eq!(buffer.bytes(), size * 2);
    assert!(
        buffer
            .push(&key("d2"), vec![c("d2", 1), c("d2", 2)])
            .is_err()
    );
    assert_eq!(buffer.bytes(), size * 2, "a refused push adds nothing");

    // Out-of-order changes are dropped and counted; the rest is kept in order.
    buffer
        .push(&key("d1"), vec![c("d1", 2), c("d1", 1)])
        .unwrap();
    assert_eq!(buffer.dropped(), 2);
    buffer.push(&key("d1"), vec![c("d1", 3)]).unwrap();
    assert_eq!(buffer.bytes(), size * 3);

    let copied: Vec<i64> = buffer.copy().iter().map(|d| d.seq).collect();
    assert_eq!(copied, vec![1, 2, 3]);

    let batch = buffer.take(10);
    let seqs: Vec<i64> = batch.changes.iter().map(|d| d.seq).collect();
    assert_eq!(seqs, vec![1, 2, 3]);
    assert_eq!(batch.positions[&key("d1")], (3, "n3".to_owned()));
    assert_eq!(buffer.bytes(), size * 3, "in flight until released");
    buffer.release_taken();
    assert_eq!(buffer.bytes(), 0);
    assert!(buffer.copy().is_empty());

    // The order check outlives a take.
    buffer
        .push(&key("d1"), vec![c("d1", 3), c("d1", 4)])
        .unwrap();
    assert_eq!(buffer.dropped(), 3);
    assert_eq!(buffer.copy().len(), 1);

    // An empty buffer takes a push larger than its limit, so a big poll
    // cannot stall a database forever.
    let small = Buffer::new(1);
    small
        .push(&key("d1"), vec![c("d1", 1), c("d1", 2)])
        .unwrap();
    assert!(small.push(&key("d2"), vec![c("d2", 1)]).is_err());
}

#[test]
fn take_leaves_the_rest_of_a_large_database_for_the_next_batch() {
    let t = &[items()];
    let row = r#"["i:1","t:x","i:1"]"#;
    let c = |db: &str, seq: i64| change(db, "items", seq, Op::Insert, r#"["i:1"]"#, Some(row), t);
    let buffer = Buffer::new(usize::MAX);
    buffer
        .push(&key("big"), (1..=10).map(|i| c("big", i)).collect())
        .unwrap();
    buffer
        .push(&key("small"), vec![c("small", 1), c("small", 2)])
        .unwrap();

    let first = buffer.take(4);
    assert_eq!(first.changes.len(), 6);
    assert_eq!(first.positions[&key("big")], (4, "n4".to_owned()));
    assert_eq!(first.positions[&key("small")], (2, "n2".to_owned()));
    let second = buffer.take(4);
    let seqs: Vec<i64> = second.changes.iter().map(|d| d.seq).collect();
    assert_eq!(seqs, vec![5, 6, 7, 8]);
    assert_eq!(second.positions.len(), 1);
    let third = buffer.take(4);
    assert_eq!(third.positions[&key("big")], (10, "n10".to_owned()));
    assert!(buffer.take(4).changes.is_empty());
    buffer.release_taken();
    assert_eq!(buffer.bytes(), 0);
}

#[test]
fn decode_rejects_rows_that_do_not_match_the_schema() {
    let cols: Arc<[String]> = vec!["id".to_owned(), "name".to_owned()].into();
    let raw = |op: Op, row: Option<&str>| RawChange {
        seq: 1,
        nonce: "n".to_owned(),
        table: "items".to_owned(),
        op,
        pk: r#"["i:1"]"#.to_owned(),
        row: row.map(str::to_owned),
        schema_ver: 1,
        ts_ms: 0,
    };
    let known = |_: &str, _: i64| Some(cols.clone());
    let tenant: Arc<str> = Arc::from("t");
    let wrong_width = decode(
        key("d1"),
        tenant.clone(),
        &known,
        raw(Op::Insert, Some(r#"["i:1"]"#)),
    );
    assert!(matches!(wrong_width, Err(DecodeError::Width { .. })));
    let no_row = decode(key("d1"), tenant.clone(), &known, raw(Op::Update, None));
    assert!(matches!(no_row, Err(DecodeError::MissingRow(_))));
    let unknown = decode(
        key("d1"),
        tenant.clone(),
        &|_: &str, _: i64| None,
        raw(Op::Insert, Some(r#"["i:1","t:a"]"#)),
    );
    assert!(matches!(unknown, Err(DecodeError::UnknownSchema { .. })));
    let bad = decode(
        key("d1"),
        tenant.clone(),
        &known,
        raw(Op::Insert, Some(r#"["q:1","t:a"]"#)),
    );
    assert!(matches!(bad, Err(DecodeError::Malformed(_))));
    let ok = decode(key("d1"), tenant, &known, raw(Op::Recheck, None)).unwrap();
    assert!(ok.values.is_none() && ok.op == Op::Recheck);
}

/// A COMMIT that fails after the catalog committed leaves the committer's
/// batch counter behind the lake. The batch number must come from the lake,
/// as a second committer on the same lake shows.
#[test]
fn the_batch_number_comes_from_the_lake_not_from_memory() {
    let lake = test_lake();
    let conn = lake.conn();
    let tables = [items()];
    let l = layouts(&conn, &tables);
    let t = &tables;
    let mut first = Committer::open(conn).unwrap();
    let mut second = Committer::open(lake.conn()).unwrap();
    let c = |db: &str| {
        change(
            db,
            "items",
            1,
            Op::Insert,
            r#"["i:1"]"#,
            Some(r#"["i:1","t:v","i:1"]"#),
            t,
        )
    };
    assert_eq!(
        first.commit(buffered(vec![c("d1")]), &l).unwrap().batch_no,
        1
    );
    assert_eq!(
        second.commit(buffered(vec![c("d2")]), &l).unwrap().batch_no,
        2
    );
    assert_eq!(
        first.commit(buffered(vec![c("d3")]), &l).unwrap().batch_no,
        3
    );
}

/// The fold runs on its own thread with a copy of the layouts, which can be
/// older than a column the commit thread added right before committing.
/// The fold must still carry the new column's values into the state.
#[test]
fn a_fold_with_layouts_older_than_its_segment_keeps_new_columns() {
    let lake = test_lake();
    let conn = lake.conn();
    let old = layouts(&conn, &[items()]);
    let wider = table(
        "items",
        &[
            ("id", "INTEGER"),
            ("name", "TEXT"),
            ("n", "INTEGER"),
            ("extra", "TEXT"),
        ],
        &["id"],
    );
    let new = layouts(&conn, std::slice::from_ref(&wider));
    let mut committer = Committer::open(conn).unwrap();
    let c = change(
        "d1",
        "items",
        1,
        Op::Insert,
        r#"["i:1"]"#,
        Some(r#"["i:1","t:a","i:1","t:wide"]"#),
        &[wider],
    );
    committer.commit(buffered(vec![c]), &new).unwrap();
    Folder::new(lake.conn(), committer.active())
        .fold(&old)
        .unwrap();
    let layout = &new[&("src".to_owned(), "items".to_owned())];
    assert_eq!(
        rows(
            &lake.conn(),
            &format!("SELECT name, extra FROM {}", layout.lake)
        ),
        vec![vec![s("a"), s("wide")]]
    );
}

/// Two writers on one lake, the first after losing its lock: once the
/// second claimed the lake, the first's commits and folds fail and write
/// nothing.
#[test]
fn a_writer_fenced_off_by_a_newer_one_writes_nothing() {
    let lake = test_lake();
    let conn = lake.conn();
    let tables = [items()];
    let l = layouts(&conn, &tables);
    let t = &tables;
    let c = |db: &str, seq: i64| {
        let pk = format!(r#"["i:{seq}"]"#);
        let row = format!(r#"["i:{seq}","t:v","i:{seq}"]"#);
        change(db, "items", seq, Op::Insert, &pk, Some(&row), t)
    };
    let mut old = Committer::open(conn).unwrap();
    let old_token = old.claim_writer().unwrap();
    assert_eq!(
        old.commit(buffered(vec![c("d1", 1)]), &l).unwrap().batch_no,
        1
    );

    let mut new = Committer::open(lake.conn()).unwrap();
    let new_token = new.claim_writer().unwrap();
    assert_ne!(old_token, new_token);
    assert_eq!(
        new.commit(buffered(vec![c("d2", 1)]), &l).unwrap().batch_no,
        2
    );

    let err = old.commit(buffered(vec![c("d1", 2)]), &l).unwrap_err();
    assert!(err.downcast_ref::<WriterFenced>().is_some(), "{err:#}");
    let layout = &l[&("src".to_owned(), "items".to_owned())];
    let check = lake.conn();
    let segs = |c: &Connection| count(c, &layout.segments[0]) + count(c, &layout.segments[1]);
    assert_eq!(segs(&check), 2);
    let next: i64 = check
        .query_row(
            "SELECT v FROM lake._herdlake.state WHERE k = 'next_batch'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(next, 2);

    // The old writer's folder is fenced too; the new one folds.
    let err = Folder::new(lake.conn(), old.active())
        .fenced(old_token)
        .fold(&l)
        .unwrap_err();
    assert!(err.downcast_ref::<WriterFenced>().is_some(), "{err:#}");
    assert_eq!(segs(&check), 2);
    Folder::new(lake.conn(), new.active())
        .fenced(new_token)
        .fold(&l)
        .unwrap();
    assert_eq!(segs(&check), 0);
    assert_eq!(count(&check, &layout.lake), 2);
}

/// Commit `seq` of `db` into `items`.
fn item(db: &str, seq: i64) -> Decoded {
    let pk = format!(r#"["i:{seq}"]"#);
    let row = format!(r#"["i:{seq}","t:v{seq}","i:{seq}"]"#);
    change(db, "items", seq, Op::Insert, &pk, Some(&row), &[items()])
}

fn positions_of(conn: &Connection) -> Vec<(DbKey, i64, String)> {
    let mut v: Vec<(DbKey, i64, String)> = herdlake_ingest::lake_offsets(conn)
        .unwrap()
        .into_iter()
        .map(|(k, o)| (k, o.seq, o.nonce))
        .collect();
    v.sort();
    v
}

#[test]
fn commits_only_append_positions_and_compaction_keeps_them() {
    let lake = test_lake();
    let conn = lake.conn();
    let l = layouts(&conn, &[items()]);
    let mut committer = Committer::open(conn).unwrap();
    for seq in 1..=3 {
        let batch = buffered(vec![item("d1", seq), item("d2", seq * 10)]);
        committer.commit(batch, &l).unwrap();
    }
    let check = lake.conn();
    let want = vec![
        (key("d1"), 3, "n3".to_owned()),
        (key("d2"), 30, "n30".to_owned()),
    ];
    assert_eq!(positions_of(&check), want);
    // One log row per commit and no offsets row rewritten: a commit
    // deletes nothing anywhere (the dead rows used to pile up).
    assert_eq!(count(&check, "lake._herdlake.offsets"), 0);
    assert_eq!(count(&check, "lake._herdlake.offset_log"), 3);
    let deleting: i64 = check
        .query_row(
            "SELECT count(*) FROM ducklake_snapshots('lake') \
             WHERE snapshot_id > (SELECT max(snapshot_id) - 3 FROM ducklake_snapshots('lake')) \
             AND map_contains(changes, 'tables_deleted_from')",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(deleting, 0, "commits delete nothing");

    // A restart reads the positions from the log.
    drop(committer);
    let mut committer = Committer::open(lake.conn()).unwrap();
    assert_eq!(committer.positions()[&key("d1")], (3, "n3".to_owned()));
    let folder = Folder::new(lake.conn(), committer.active());
    let report = folder.compact_offsets().unwrap();
    assert_eq!((report.dbs, report.log_rows), (2, 3));
    assert_eq!(count(&check, "lake._herdlake.offsets"), 2);
    assert_eq!(count(&check, "lake._herdlake.offset_log"), 0);
    assert_eq!(positions_of(&check), want);
    // Nothing new: nothing written.
    assert_eq!(folder.compact_offsets().unwrap().span, None);

    // Commits after the compaction go on from it, also after a restart.
    committer
        .commit(buffered(vec![item("d1", 3), item("d1", 4)]), &l)
        .unwrap();
    drop(committer);
    let committer = Committer::open(lake.conn()).unwrap();
    assert_eq!(committer.positions()[&key("d1")], (4, "n4".to_owned()));
    assert_eq!(committer.positions()[&key("d2")], (30, "n30".to_owned()));
    let layout = &l[&("src".to_owned(), "items".to_owned())];
    let segs = count(&check, &layout.segments[0]) + count(&check, &layout.segments[1]);
    assert_eq!(segs, 7, "the replayed seq 3 was dropped");
}

#[test]
fn a_position_moved_outside_the_committer_is_adopted_before_writing() {
    let lake = test_lake();
    let conn = lake.conn();
    let l = layouts(&conn, &[items()]);
    let mut committer = Committer::open(conn).unwrap();
    committer
        .commit(buffered(vec![item("d1", 3), item("d2", 1)]), &l)
        .unwrap();

    // What a snapshot start does: a new offsets row stamped with the last
    // batch, and `moves` incremented, in one transaction.
    let other = lake.conn();
    other
        .execute_batch(
            "BEGIN;
             DELETE FROM lake._herdlake.offsets WHERE db = 'd1';
             INSERT INTO lake._herdlake.offsets VALUES ('src', 'd1', 10, NULL, 'loc', 1);
             INSERT INTO lake._herdlake.state VALUES ('moves', 1);
             COMMIT;",
        )
        .unwrap();
    let out = committer
        .commit(
            buffered(
                (5..=12)
                    .map(|s| item("d1", s))
                    .chain([item("d2", 2)])
                    .collect(),
            ),
            &l,
        )
        .unwrap();
    assert_eq!(out.committed[&key("d1")], (12, "n12".to_owned()));
    let layout = &l[&("src".to_owned(), "items".to_owned())];
    let check = lake.conn();
    let seqs: Vec<Row> = rows(
        &check,
        &format!(
            "SELECT CAST(_hl_seq AS VARCHAR) FROM (SELECT * FROM {} UNION ALL SELECT * FROM {}) \
             WHERE _hl_db = 'd1' ORDER BY _hl_seq",
            layout.segments[0], layout.segments[1]
        ),
    );
    assert_eq!(
        seqs,
        vec![vec![s("3")], vec![s("11")], vec![s("12")]],
        "only the changes above the moved position were written"
    );
    let stored = herdlake_ingest::lake_offset(&check, "src", "d1")
        .unwrap()
        .unwrap();
    assert_eq!((stored.seq, stored.locator.as_deref()), (12, Some("loc")));
}

#[test]
fn a_fenced_writer_cannot_compact_the_position_log() {
    let lake = test_lake();
    let conn = lake.conn();
    let l = layouts(&conn, &[items()]);
    let mut old = Committer::open(conn).unwrap();
    let old_token = old.claim_writer().unwrap();
    old.commit(buffered(vec![item("d1", 1)]), &l).unwrap();
    let mut new = Committer::open(lake.conn()).unwrap();
    new.claim_writer().unwrap();
    let err = Folder::new(lake.conn(), old.active())
        .fenced(old_token)
        .compact_offsets()
        .unwrap_err();
    assert!(err.downcast_ref::<WriterFenced>().is_some(), "{err:#}");
    let check = lake.conn();
    assert_eq!(count(&check, "lake._herdlake.offsets"), 0);
    assert_eq!(count(&check, "lake._herdlake.offset_log"), 1);
}

#[test]
fn a_position_moved_back_is_adopted_even_when_the_batch_looks_old() {
    let lake = test_lake();
    let conn = lake.conn();
    let l = layouts(&conn, &[items()]);
    let mut committer = Committer::open(conn).unwrap();
    committer.commit(buffered(vec![item("d1", 5)]), &l).unwrap();
    // A restored database: the snapshot start moved the position back.
    lake.conn()
        .execute_batch(
            "BEGIN;
             INSERT INTO lake._herdlake.offsets VALUES ('src', 'd1', 1, NULL, 'loc', 1);
             INSERT INTO lake._herdlake.state VALUES ('moves', 1);
             COMMIT;",
        )
        .unwrap();
    // Below the position the committer still holds in memory.
    let out = committer.commit(buffered(vec![item("d1", 2)]), &l).unwrap();
    assert_eq!(out.committed[&key("d1")], (2, "n2".to_owned()));
    assert_eq!(committer.positions()[&key("d1")], (2, "n2".to_owned()));
}

/// The `_hl_seq` values of database `db` in both segments, ascending.
fn segment_seqs(conn: &Connection, l: &Layouts, db: &str) -> Vec<i64> {
    let layout = &l[&("src".to_owned(), "items".to_owned())];
    conn.prepare(&format!(
        "SELECT _hl_seq FROM (SELECT * FROM {} UNION ALL SELECT * FROM {}) \
         WHERE _hl_db = '{db}' ORDER BY _hl_seq",
        layout.segments[0], layout.segments[1]
    ))
    .unwrap()
    .query_map([], |r| r.get(0))
    .unwrap()
    .collect::<Result<_, _>>()
    .unwrap()
}

/// What a snapshot start commits: the position of `db` moved to `seq`,
/// stamped with the last batch, and `moves` incremented. Locator adoption
/// writes the same rows.
const MOVE_D1: &str = "BEGIN;
     DELETE FROM lake._herdlake.offsets WHERE db = 'd1';
     INSERT INTO lake._herdlake.offsets VALUES ('src', 'd1', 10, NULL, 'loc',
       (SELECT v FROM lake._herdlake.state WHERE k = 'next_batch'));
     DELETE FROM lake._herdlake.state WHERE k = 'moves';
     INSERT INTO lake._herdlake.state VALUES ('moves', 7);
     COMMIT;";

#[test]
fn a_commit_whose_acknowledgement_was_lost_is_not_written_twice() {
    let lake = test_lake();
    let conn = lake.conn();
    let l = layouts(&conn, &[items()]);
    let mut committer = Committer::open(conn).unwrap();
    committer.claim_writer().unwrap();
    committer.commit(buffered(vec![item("d1", 1)]), &l).unwrap();
    // The catalog commits, the reply is lost: the caller retries the batch.
    committer.lose_next_commit_ack();
    let batch = || buffered(vec![item("d1", 2), item("d1", 3), item("d2", 1)]);
    assert!(committer.commit(batch(), &l).is_err());
    let check = lake.conn();
    assert_eq!(segment_seqs(&check, &l, "d1"), vec![1, 2, 3]);
    let out = committer.commit(batch(), &l).unwrap();
    assert!(out.committed.is_empty(), "{:?}", out.committed);
    assert_eq!(segment_seqs(&check, &l, "d1"), vec![1, 2, 3]);
    assert_eq!(segment_seqs(&check, &l, "d2"), vec![1]);
    assert_eq!(count(&check, "lake._herdlake.offset_log"), 2);
    assert_eq!(committer.positions()[&key("d1")], (3, "n3".to_owned()));
    // Later batches go on normally.
    let out = committer
        .commit(buffered(vec![item("d1", 3), item("d1", 4)]), &l)
        .unwrap();
    assert_eq!(out.committed[&key("d1")], (4, "n4".to_owned()));
    assert_eq!(segment_seqs(&check, &l, "d1"), vec![1, 2, 3, 4]);
}

#[test]
fn a_position_move_during_a_compaction_is_kept() {
    let lake = test_lake();
    let conn = lake.conn();
    let l = layouts(&conn, &[items()]);
    let mut committer = Committer::open(conn).unwrap();
    committer
        .commit(buffered(vec![item("d1", 3), item("d2", 5)]), &l)
        .unwrap();
    let folder = Folder::new(lake.conn(), committer.active());
    // A snapshot start commits after the compaction checked `moves` in its
    // transaction and before its COMMIT.
    let other = lake.conn();
    folder.before_next_compaction_commit(move || other.execute_batch(MOVE_D1).unwrap());
    let result = folder.compact_offsets();
    let check = lake.conn();
    let d1 = herdlake_ingest::lake_offset(&check, "src", "d1")
        .unwrap()
        .unwrap();
    assert_eq!(
        (d1.seq, d1.locator.as_deref()),
        (10, Some("loc")),
        "the move survives (compaction: {:?})",
        result.as_ref().map(|r| r.dbs)
    );
    let d2 = herdlake_ingest::lake_offset(&check, "src", "d2")
        .unwrap()
        .unwrap();
    assert_eq!(d2.seq, 5);
    // DuckLake makes the two conflict: both delete the offsets row of d1.
    let err = result.unwrap_err();
    assert!(format!("{err:#}").contains("onflict"), "{err:#}");
    // The next round compacts.
    let report = folder.compact_offsets().unwrap();
    assert_eq!(report.log_rows, 1);
    let d1 = herdlake_ingest::lake_offset(&check, "src", "d1")
        .unwrap()
        .unwrap();
    assert_eq!(d1.seq, 10);
    assert_eq!(count(&check, "lake._herdlake.offset_log"), 0);
}

#[test]
fn a_snapshot_start_racing_a_commit_is_adopted_on_retry() {
    let lake = test_lake();
    let conn = lake.conn();
    let l = layouts(&conn, &[items()]);
    let mut committer = Committer::open(conn).unwrap();
    committer.commit(buffered(vec![item("d1", 3)]), &l).unwrap();
    // The snapshot start commits while the commit's transaction is open.
    let other = lake.conn();
    committer.before_next_commit(move || other.execute_batch(MOVE_D1).unwrap());
    let batch = || buffered((4..=12).map(|s| item("d1", s)).collect());
    let err = committer.commit(batch(), &l).unwrap_err();
    assert!(format!("{err:#}").contains("onflict"), "{err:#}");
    let check = lake.conn();
    assert_eq!(segment_seqs(&check, &l, "d1"), vec![3]);
    // The caller retries the batch: only the changes above the moved
    // position are written.
    let out = committer.commit(batch(), &l).unwrap();
    assert_eq!(out.committed[&key("d1")], (12, "n12".to_owned()));
    assert_eq!(segment_seqs(&check, &l, "d1"), vec![3, 11, 12]);
    let d1 = herdlake_ingest::lake_offset(&check, "src", "d1")
        .unwrap()
        .unwrap();
    assert_eq!((d1.seq, d1.locator.as_deref()), (12, Some("loc")));
}

#[test]
fn concurrent_deletes_of_one_inlined_offsets_row_conflict() {
    let lake = test_lake();
    let a = lake.conn();
    herdlake_lake::Catalog::new(&a).ensure_internal().unwrap();
    a.execute_batch("INSERT INTO lake._herdlake.offsets VALUES ('src', 'd1', 1, 'n1', NULL, 0);")
        .unwrap();
    let b = lake.conn();
    a.execute_batch(
        "BEGIN;
         DELETE FROM lake._herdlake.offsets WHERE db = 'd1';
         INSERT INTO lake._herdlake.offsets VALUES ('src', 'd1', 5, 'n5', NULL, 1);",
    )
    .unwrap();
    b.execute_batch(
        "BEGIN;
         DELETE FROM lake._herdlake.offsets WHERE db = 'd1';
         INSERT INTO lake._herdlake.offsets VALUES ('src', 'd1', 10, NULL, 'loc', 1);
         COMMIT;",
    )
    .unwrap();
    let err = a.execute_batch("COMMIT").unwrap_err();
    assert!(err.to_string().contains("onflict"), "{err}");
    let _ = a.execute_batch("ROLLBACK");
    let rows: i64 = a
        .query_row("SELECT count(*) FROM lake._herdlake.offsets", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(rows, 1);
    let d1 = herdlake_ingest::lake_offset(&a, "src", "d1")
        .unwrap()
        .unwrap();
    assert_eq!(d1.seq, 10);
}
