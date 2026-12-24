//! The ingest pieces the query engine builds on: the pending changes
//! interface, the shared segment row writer, committed positions in SQL
//! and the merged state and change log SQL.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use duckdb::Connection;
use herdlake_core::config::LakeSection;
use herdlake_core::{Column, LakeType, Op, RawChange, Table, declared_type};
use herdlake_ingest::{
    Buffer, Committer, DbKey, Decoded, Folder, Layouts, PendingChanges, current_sql, decode,
    lake_offsets, merged_changes_sql, merged_state_sql, positions_sql, write_pending,
};
use herdlake_lake::{Catalog, Role, TableLayout, open_lake};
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

/// Creates the lake tables of `tables` under source "src".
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

fn change(db: &str, tbl: &str, seq: i64, op: Op, pk: &str, row: Option<&str>) -> Decoded {
    let cols: HashMap<String, Arc<[String]>> = [items(), notes()]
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

fn item(db: &str, seq: i64, op: Op, id: i64, name: &str) -> Decoded {
    let row = format!(r#"["i:{id}","t:{name}","i:{seq}"]"#);
    let row = (op != Op::Delete).then_some(row.as_str());
    change(db, "items", seq, op, &format!(r#"["i:{id}"]"#), row)
}

/// A buffer holding `changes`, pushed per database in order.
fn buffer_of(changes: Vec<Decoded>) -> Buffer {
    let buffer = Buffer::new(usize::MAX);
    let mut per_db: BTreeMap<DbKey, Vec<Decoded>> = BTreeMap::new();
    for c in changes {
        per_db.entry(c.key.clone()).or_default().push(c);
    }
    for (k, v) in per_db {
        buffer.push(&k, v).unwrap();
    }
    buffer
}

fn commit(committer: &mut Committer, l: &Layouts, changes: Vec<Decoded>) {
    let batch = buffer_of(changes).take(usize::MAX);
    committer.commit(batch, l).unwrap();
}

/// Writes the changes of `layout`'s table into `target` the way the query
/// engine does: from a buffer copy, in buffer order.
fn pending(conn: &Connection, target: &str, layout: &TableLayout, copy: &[Decoded]) {
    let mine: Vec<&Decoded> = copy
        .iter()
        .filter(|c| *c.table == *layout.table && *c.key.0 == *layout.source)
        .collect();
    write_pending(conn, target, layout, &mine).unwrap();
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

/// (name, type) of every column `sql` returns.
fn shape(conn: &Connection, sql: &str) -> Vec<(String, String)> {
    rows(conn, &format!("DESCRIBE {sql}"))
        .into_iter()
        .map(|r| (r[0].clone().unwrap(), r[1].clone().unwrap()))
        .collect()
}

fn s(v: &str) -> Option<String> {
    Some(v.to_owned())
}

fn l<'a>(layouts: &'a Layouts, t: &str) -> &'a TableLayout {
    &layouts[&("src".to_owned(), t.to_owned())]
}

#[test]
fn positions_sql_matches_lake_offsets() {
    let lake = test_lake();
    let conn = lake.conn();
    Catalog::new(&conn).ensure_internal().unwrap();
    conn.execute_batch(
        r#"
        -- a: reset by a snapshot start after batch 5; the log entry of batch 4
        -- is older than the reset, the one of batch 6 counts.
        INSERT INTO lake._herdlake.offsets VALUES ('s', 'a', 100, 'n', 'loc', 5);
        -- b: an offsets row from before the batch column existed.
        INSERT INTO lake._herdlake.offsets VALUES ('s', 'b', 7, 'n', NULL, NULL);
        -- d: a snapshot start after every log batch.
        INSERT INTO lake._herdlake.offsets VALUES ('s', 'd', 3, NULL, 'loc', 10);
        -- e: two rows from writers that raced, the newer batch wins.
        INSERT INTO lake._herdlake.offsets VALUES ('s', 'e', 1, 'n', NULL, 1);
        INSERT INTO lake._herdlake.offsets VALUES ('s', 'e', 2, 'n', NULL, 2);
        -- f: only an offsets row. Same db name under another source.
        INSERT INTO lake._herdlake.offsets VALUES ('s', 'f', 42, 'n', NULL, 0);
        INSERT INTO lake._herdlake.offsets VALUES ('t', 'a', 9, 'n', NULL, 0);
        INSERT INTO lake._herdlake.offset_log VALUES
          (4, '[["s","a",900,"n900"],["s","b",8,"n8"]]'),
          (6, '[["s","a",101,"n101"],["s","c",1,"n1"],["s","d",50,"n50"]]'),
          -- c moves again; a restored database may count seqs from lower.
          (7, '[["s","c",0,"n0"],["s","it''s \"q\"",5,"x\\y"]]');
        "#,
    )
    .unwrap();
    let expected: BTreeMap<(String, String), i64> = lake_offsets(&conn)
        .unwrap()
        .into_iter()
        .map(|((s, d), o)| ((s.to_string(), d.to_string()), o.seq))
        .collect();
    let got: BTreeMap<(String, String), i64> = conn
        .prepare(&format!(
            "SELECT source, db, seq FROM ({})",
            positions_sql()
        ))
        .unwrap()
        .query_map([], |r| Ok(((r.get(0)?, r.get(1)?), r.get(2)?)))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(got, expected);
    assert_eq!(got[&("s".to_owned(), "a".to_owned())], 101);
    assert_eq!(got[&("s".to_owned(), "c".to_owned())], 0);
    assert_eq!(got[&("s".to_owned(), "d".to_owned())], 3);
    assert_eq!(got[&("s".to_owned(), r#"it's "q""#.to_owned())], 5);
    assert_eq!(
        shape(&conn, &format!("({})", positions_sql())),
        vec![
            ("source".to_owned(), "VARCHAR".to_owned()),
            ("db".to_owned(), "VARCHAR".to_owned()),
            ("seq".to_owned(), "BIGINT".to_owned()),
        ]
    );
}

/// Inserts, updates, deletes, rechecks with and without a row, a value
/// that does not fit its column, two versions of one key, and a rowid
/// table.
fn mixed_changes() -> Vec<Decoded> {
    vec![
        item("d1", 1, Op::Insert, 1, "a"),
        item("d1", 2, Op::Insert, 2, "b"),
        item("d1", 3, Op::Update, 1, "a2"),
        item("d1", 4, Op::Delete, 2, ""),
        change(
            "d1",
            "items",
            5,
            Op::Recheck,
            r#"["i:3"]"#,
            Some(r#"["i:3","t:c","t:not a number"]"#),
        ),
        change("d1", "items", 6, Op::Recheck, r#"["i:4"]"#, None),
        change(
            "d1",
            "notes",
            7,
            Op::Insert,
            r#"["i:7"]"#,
            Some(r#"["t:hello"]"#),
        ),
        change("d1", "notes", 8, Op::Delete, r#"["i:8"]"#, None),
        item("d2", 1, Op::Insert, 1, "x"),
    ]
}

#[test]
fn write_pending_matches_commit_staging() {
    let lake = test_lake();
    let conn = lake.conn();
    let lay = layouts(&conn, &[items(), notes()]);
    let reader = lake.conn();
    let mut committer = Committer::open(conn).unwrap();
    let segment = committer.active().index();

    let buffer = buffer_of(mixed_changes());
    let copy = buffer.copy();
    committer.commit(buffer.take(usize::MAX), &lay).unwrap();

    for t in ["items", "notes"] {
        let layout = l(&lay, t);
        let seg = &layout.segments[segment];
        let target = format!("memory.main.p_{t}");
        pending(&reader, &target, layout, &copy);
        assert_eq!(
            shape(&reader, &target),
            shape(&reader, seg),
            "{t}: same columns as the segment"
        );
        let order = "ORDER BY _hl_db, _hl_seq, _hl_pk";
        let cmp = |from: &str| {
            rows(
                &reader,
                &format!("SELECT * EXCLUDE (_hl_batch, _hl_committed_at) FROM {from} {order}"),
            )
        };
        let committed = cmp(seg);
        assert!(!committed.is_empty());
        assert_eq!(cmp(&target), committed, "{t}: same rows");
        let odd = rows(
            &reader,
            &format!(
                "SELECT count(*) FROM {target} WHERE _hl_batch <> 9223372036854775807 \
                 OR _hl_committed_at IS NOT NULL"
            ),
        );
        assert_eq!(odd, vec![vec![s("BigInt(0)")]]);
    }
    let mismatch = rows(
        &reader,
        "SELECT _hl_mismatch FROM memory.main.p_items WHERE _hl_seq = 5 AND _hl_db = 'd1'",
    );
    assert!(mismatch[0][0].is_some(), "the misfit value is kept aside");
}

/// Commits a few batches and folds some, so the lake has rows in the state
/// table and in a segment.
fn seeded(lake: &TestLake) -> (Committer, Layouts) {
    let conn = lake.conn();
    let lay = layouts(&conn, &[items(), notes()]);
    let mut committer = Committer::open(conn).unwrap();
    commit(&mut committer, &lay, mixed_changes());
    Folder::new(lake.conn(), committer.active())
        .fold(&lay)
        .unwrap();
    commit(
        &mut committer,
        &lay,
        vec![
            item("d1", 10, Op::Update, 3, "c2"),
            item("d1", 11, Op::Insert, 5, "e"),
            item("d1", 12, Op::Delete, 1, ""),
            item("d2", 2, Op::Update, 1, "x2"),
        ],
    );
    (committer, lay)
}

#[test]
fn merged_state_without_pending_equals_current_sql() {
    let lake = test_lake();
    let (_committer, lay) = seeded(&lake);
    let conn = lake.conn();
    for t in ["items", "notes"] {
        let layout = l(&lay, t);
        write_pending(&conn, "memory.main.p", layout, &[]).unwrap();
        let merged = rows(
            &conn,
            &format!(
                "SELECT * FROM ({}) ORDER BY ALL",
                merged_state_sql(layout, Some("memory.main.p"))
            ),
        );
        let current = rows(
            &conn,
            &format!(
                "SELECT * EXCLUDE (_hl_pk) FROM ({}) ORDER BY ALL",
                current_sql(layout)
            ),
        );
        assert!(!current.is_empty());
        assert_eq!(merged, current, "{t}");
        assert_eq!(
            shape(
                &conn,
                &format!("({})", merged_state_sql(layout, Some("memory.main.p")))
            ),
            shape(
                &conn,
                &format!("(SELECT * EXCLUDE (_hl_pk) FROM ({}))", current_sql(layout))
            ),
        );
    }
}

#[test]
fn merged_state_filters_committed_pending() {
    let lake = test_lake();
    let (mut committer, lay) = seeded(&lake);
    let conn = lake.conn();
    let layout = l(&lay, "items");
    // Committed (in a segment, the position moved past it) and still in the
    // buffer copy the query took before the commit.
    let dup = item("d1", 20, Op::Insert, 6, "f");
    commit(&mut committer, &lay, vec![dup.clone()]);
    let copy = vec![
        dup,
        // Only buffered: an update over a folded row, a delete of a row in
        // a segment, and a row of a database the lake has no position for.
        item("d1", 21, Op::Update, 3, "c3"),
        item("d1", 22, Op::Delete, 5, ""),
        item("d3", 1, Op::Insert, 9, "z"),
    ];
    pending(&conn, "memory.main.p", layout, &copy);
    let got = rows(
        &conn,
        &format!(
            "SELECT _hl_db, CAST(id AS VARCHAR), name, CAST(_hl_seq AS VARCHAR), \
             _hl_committed_at IS NULL FROM ({}) ORDER BY 1, 2",
            merged_state_sql(layout, Some("memory.main.p"))
        ),
    );
    let t = s("Boolean(true)");
    let f = s("Boolean(false)");
    assert_eq!(
        got,
        vec![
            vec![s("d1"), s("3"), s("c3"), s("21"), t.clone()],
            vec![s("d1"), s("6"), s("f"), s("20"), f.clone()],
            vec![s("d2"), s("1"), s("x2"), s("2"), f],
            vec![s("d3"), s("9"), s("z"), s("1"), t],
        ]
    );
    let cols: Vec<String> = shape(
        &conn,
        &format!("({})", merged_state_sql(layout, Some("memory.main.p"))),
    )
    .into_iter()
    .map(|(n, _)| n)
    .collect();
    assert_eq!(
        cols,
        [
            "_hl_tenant",
            "_hl_db",
            "id",
            "name",
            "n",
            "_hl_seq",
            "_hl_committed_at",
            "_hl_mismatch"
        ]
    );
    let notes = l(&lay, "notes");
    write_pending(&conn, "memory.main.pn", notes, &[]).unwrap();
    let cols: Vec<String> = shape(
        &conn,
        &format!("({})", merged_state_sql(notes, Some("memory.main.pn"))),
    )
    .into_iter()
    .map(|(n, _)| n)
    .collect();
    assert_eq!(
        cols,
        [
            "_hl_tenant",
            "_hl_db",
            "_hl_rowid",
            "body",
            "_hl_seq",
            "_hl_committed_at",
            "_hl_mismatch"
        ]
    );
}

#[test]
fn leaving_an_empty_pending_table_out_changes_nothing() {
    let lake = test_lake();
    let (_committer, lay) = seeded(&lake);
    let conn = lake.conn();
    for t in ["items", "notes"] {
        let layout = l(&lay, t);
        write_pending(&conn, "memory.main.p", layout, &[]).unwrap();
        for sql in [merged_state_sql, merged_changes_sql] {
            let [with, without] = [Some("memory.main.p"), None].map(|p| {
                let sql = sql(layout, p);
                (
                    rows(&conn, &format!("SELECT * FROM ({sql}) ORDER BY ALL")),
                    shape(&conn, &format!("({sql})")),
                )
            });
            assert!(!with.0.is_empty());
            assert_eq!(with, without, "{t}");
        }
    }
}

#[test]
fn merged_changes_has_each_change_once() {
    let lake = test_lake();
    // Folded into the change log: d1 seqs 1..=6 of items, d2 seq 1. In a
    // segment: d1 10..=12, d2 2.
    let (mut committer, lay) = seeded(&lake);
    let conn = lake.conn();
    let layout = l(&lay, "items");
    let dup = item("d1", 20, Op::Insert, 6, "f");
    commit(&mut committer, &lay, vec![dup.clone()]);
    let copy = vec![dup, item("d1", 21, Op::Update, 6, "g")];
    pending(&conn, "memory.main.p", layout, &copy);
    let sql = merged_changes_sql(layout, Some("memory.main.p"));
    let got = rows(
        &conn,
        &format!(
            "SELECT _hl_db, CAST(_hl_seq AS VARCHAR), CAST(count(*) AS VARCHAR) FROM ({sql}) \
             GROUP BY _hl_db, _hl_seq ORDER BY _hl_db, _hl_seq"
        ),
    );
    let mut expected: Vec<Row> = [1, 2, 3, 4, 5, 6, 10, 11, 12, 20, 21]
        .iter()
        .map(|q| vec![s("d1"), Some(q.to_string()), s("1")])
        .collect();
    expected.push(vec![s("d2"), s("1"), s("1")]);
    expected.push(vec![s("d2"), s("2"), s("1")]);
    assert_eq!(got, expected);
    assert_eq!(
        shape(&conn, &format!("({sql})")),
        shape(&conn, &layout.log),
        "the columns of the change log"
    );
    let pending_row = rows(
        &conn,
        &format!(
            "SELECT op, pk, \"row\", _hl_committed_at IS NULL, _hl_batch IS NULL \
             FROM ({sql}) WHERE _hl_seq = 21"
        ),
    );
    assert_eq!(
        pending_row,
        vec![vec![
            s("u"),
            s(r#"["i:6"]"#),
            s(r#"["i:6","t:g","i:21"]"#),
            s("Boolean(true)"),
            s("Boolean(true)")
        ]]
    );
}

#[test]
fn buffer_generation_moves() {
    let buffer = Buffer::new(usize::MAX);
    let g0 = buffer.generation();
    buffer
        .push(&key("d1"), vec![item("d1", 1, Op::Insert, 1, "a")])
        .unwrap();
    let g1 = buffer.generation();
    assert!(g1 > g0, "push");
    let _ = buffer.copy();
    assert_eq!(buffer.generation(), g1, "copy");
    let _ = buffer.take(usize::MAX);
    buffer.release_taken();
    let g2 = buffer.generation();
    assert!(g2 > g1, "take and release");
    buffer
        .push(&key("d1"), vec![item("d1", 2, Op::Insert, 1, "a")])
        .unwrap();
    let g3 = buffer.generation();
    buffer.reset(&key("d1"));
    assert!(buffer.generation() > g3, "reset");
    // Through the trait the query engine uses.
    let pending: &dyn PendingChanges = &buffer;
    assert_eq!(pending.generation(), buffer.generation());
    assert!(pending.copy().is_empty());
}

/// A taken batch stays in the pending copy until its commit is released,
/// so a query between take and commit still sees its changes; a reset
/// drops it.
#[test]
fn taken_changes_stay_pending_until_released() {
    let buffer = Buffer::new(usize::MAX);
    let pending: &dyn PendingChanges = &buffer;
    let seqs = |p: &dyn PendingChanges| -> Vec<(String, i64)> {
        p.copy()
            .iter()
            .map(|d| (d.key.1.to_string(), d.seq))
            .collect()
    };
    buffer
        .push(
            &key("d1"),
            (1..=3).map(|s| item("d1", s, Op::Insert, s, "a")).collect(),
        )
        .unwrap();
    buffer
        .push(&key("d2"), vec![item("d2", 1, Op::Insert, 1, "a")])
        .unwrap();
    let batch = buffer.take(2);
    assert_eq!(batch.changes.len(), 3);
    buffer
        .push(&key("d1"), vec![item("d1", 4, Op::Insert, 4, "a")])
        .unwrap();
    // Taken first, then queued, per database in seq order.
    let all = vec![
        ("d1".to_owned(), 1),
        ("d1".to_owned(), 2),
        ("d1".to_owned(), 3),
        ("d1".to_owned(), 4),
        ("d2".to_owned(), 1),
    ];
    assert_eq!(seqs(pending), all);
    // The queue alone no longer has them.
    assert_eq!(buffer.copy().len(), 2);

    let g = buffer.generation();
    buffer.release_taken();
    assert!(buffer.generation() > g, "release");
    assert_eq!(
        seqs(pending),
        vec![("d1".to_owned(), 3), ("d1".to_owned(), 4)]
    );
    let g = buffer.generation();
    buffer.release_taken();
    assert_eq!(buffer.generation(), g, "nothing to release");

    let _ = buffer.take(1);
    buffer.reset(&key("d1"));
    assert!(pending.copy().is_empty(), "a reset drops taken changes");
}

#[test]
fn buffer_oldest_age_follows_the_oldest_change() {
    let buffer = Buffer::new(usize::MAX);
    assert_eq!(buffer.oldest_age(), None);
    buffer
        .push(&key("a"), vec![item("a", 1, Op::Insert, 1, "x")])
        .unwrap();
    std::thread::sleep(std::time::Duration::from_millis(60));
    buffer
        .push(
            &key("b"),
            vec![
                item("b", 1, Op::Insert, 1, "x"),
                item("b", 2, Op::Insert, 2, "x"),
            ],
        )
        .unwrap();
    let age = buffer.oldest_age().unwrap();
    assert!(age >= std::time::Duration::from_millis(60), "{age:?}");

    // Taken but not released: still waiting for the lake.
    let batch = buffer.take(1);
    assert_eq!(batch.changes.len(), 2);
    assert!(buffer.oldest_age().unwrap() >= std::time::Duration::from_millis(60));
    // Released: only b's second change is left, which is younger.
    buffer.release_taken();
    let age = buffer.oldest_age().unwrap();
    assert!(age < std::time::Duration::from_millis(60), "{age:?}");
    buffer.reset(&key("b"));
    assert_eq!(buffer.oldest_age(), None);
}

/// A take moves changes from the queue to the in-flight list, which
/// [`Buffer::pending`] lists in the same order: nothing a query reads
/// changes, so the generation stays. The release changes it.
#[test]
fn take_does_not_bump_the_generation() {
    let buffer = Buffer::new(usize::MAX);
    buffer
        .push(
            &key("d1"),
            (1..=3).map(|s| item("d1", s, Op::Insert, s, "a")).collect(),
        )
        .unwrap();
    let before = buffer.generation();
    let pending_before: Vec<i64> = buffer.pending().iter().map(|d| d.seq).collect();
    let batch = buffer.take(2);
    assert_eq!(batch.changes.len(), 2);
    assert_eq!(buffer.generation(), before, "take");
    let pending_after: Vec<i64> = buffer.pending().iter().map(|d| d.seq).collect();
    assert_eq!(pending_after, pending_before);
    buffer.release_taken();
    assert_eq!(buffer.generation(), before + 1, "release");
}

/// The batch being committed counts against `buffer_max_bytes` from its
/// take to its release: pushes are refused while queued plus in-flight
/// bytes would pass the limit, and the push endpoint answers 429 once the
/// load (`buffer_load`, that is [`Buffer::bytes`]) reaches the limit.
#[test]
fn in_flight_bytes_count_against_the_limit() {
    let size = item("d1", 1, Op::Insert, 1, "a").approx_bytes();
    let buffer = Buffer::new(size * 3);
    buffer
        .push(
            &key("d1"),
            (1..=2).map(|s| item("d1", s, Op::Insert, s, "a")).collect(),
        )
        .unwrap();
    assert_eq!(buffer.bytes(), size * 2);
    let batch = buffer.take(usize::MAX);
    assert_eq!(batch.changes.len(), 2);
    assert_eq!(buffer.bytes(), size * 2, "in flight still counts");

    // One more fits: queued plus in flight reach the limit exactly.
    buffer
        .push(&key("d2"), vec![item("d2", 1, Op::Insert, 1, "a")])
        .unwrap();
    assert_eq!(buffer.bytes(), size * 3);
    // The server answers 429 when the load reaches the limit.
    assert!(buffer.bytes() >= buffer.max_bytes());
    // Past it, the push is refused whole.
    assert!(
        buffer
            .push(&key("d3"), vec![item("d3", 1, Op::Insert, 1, "a")])
            .is_err()
    );
    assert_eq!(buffer.bytes(), size * 3);

    buffer.release_taken();
    assert_eq!(buffer.bytes(), size, "released");
    buffer
        .push(&key("d3"), vec![item("d3", 1, Op::Insert, 1, "a")])
        .unwrap();
    assert_eq!(buffer.bytes(), size * 2);

    // A reset drops the database's in-flight changes and their bytes.
    let _ = buffer.take(usize::MAX);
    assert_eq!(buffer.bytes(), size * 2);
    buffer.reset(&key("d2"));
    assert_eq!(buffer.bytes(), size);
    buffer.release_taken();
    assert_eq!(buffer.bytes(), 0);
}
