//! User-facing views over the lake merged with the changes not committed
//! yet.

mod common;

use std::sync::{Arc, Mutex};

use common::*;
use herdlake_core::{Op, Table};
use herdlake_ingest::{Committer, Decoded, Layouts};

fn t() -> Table {
    table("t", &[("id", "INTEGER"), ("name", "TEXT")], &["id"])
}

fn row(db: &str, t: &Table, seq: i64, op: Op, id: i64, name: &str) -> Decoded {
    let pk = format!("i:{id}");
    let name = format!("t:{name}");
    let values = [pk.as_str(), name.as_str()];
    let row = (op != Op::Delete).then_some(&values[..]);
    change(db, t, seq, op, &[&pk], row)
}

fn strs(rows: &[&[&str]]) -> Vec<Vec<String>> {
    rows.iter()
        .map(|r| r.iter().map(|s| (*s).to_owned()).collect())
        .collect()
}

/// A lake with `src.t` holding ids 1, 2, 3 of database d1.
fn seeded(lake: &TestLake) -> (Committer, Layouts) {
    let conn = lake.conn();
    let l = layouts(&conn, &[t()]);
    let mut committer = Committer::open(conn).unwrap();
    commit(
        &mut committer,
        &l,
        vec![
            row("d1", &t(), 1, Op::Insert, 1, "a"),
            row("d1", &t(), 2, Op::Insert, 2, "b"),
            row("d1", &t(), 3, Op::Insert, 3, "c"),
        ],
    );
    (committer, l)
}

#[test]
fn query_sees_pending_changes() {
    let lake = test_lake();
    let (_committer, _l) = seeded(&lake);
    let pending = Arc::new(Pending::default());
    let engine = engine(&lake, &query_cfg(), pending.clone());
    let sql = "SELECT id, name, _hl_committed_at IS NULL FROM src.t ORDER BY id, name";
    assert_eq!(
        rows(&engine, sql),
        strs(&[
            &["1", "a", "false"],
            &["2", "b", "false"],
            &["3", "c", "false"]
        ])
    );
    pending.set(vec![
        row("d1", &t(), 4, Op::Update, 1, "a2"),
        row("d1", &t(), 5, Op::Delete, 2, ""),
        row("d1", &t(), 6, Op::Insert, 4, "d"),
        row("d2", &t(), 1, Op::Insert, 1, "x"),
    ]);
    assert_eq!(
        rows(&engine, sql),
        strs(&[
            &["1", "a2", "true"],
            &["1", "x", "true"],
            &["3", "c", "false"],
            &["4", "d", "true"],
        ])
    );
    let result = run(&engine, "SELECT * FROM src.t LIMIT 0").unwrap();
    assert_eq!(
        columns(&result),
        [
            "_hl_tenant",
            "_hl_db",
            "id",
            "name",
            "_hl_seq",
            "_hl_committed_at",
            "_hl_mismatch"
        ]
    );
    // The buffer moves on: the next query sees the new copy.
    pending.set(vec![row("d1", &t(), 4, Op::Delete, 1, "")]);
    assert_eq!(
        rows(&engine, sql),
        strs(&[&["2", "b", "false"], &["3", "c", "false"]])
    );
}

#[test]
fn views_read_the_copy_only_while_it_is_in_use() {
    let lake = test_lake();
    let (mut committer, l) = seeded(&lake);
    let pending = Arc::new(Pending::default());
    let engine = engine(&lake, &query_cfg(), pending.clone());
    let names = |engine: &_| {
        rows(engine, "SELECT name FROM src.t ORDER BY id")
            .concat()
            .concat()
    };
    let changes = |engine: &_| rows(engine, "SELECT count(*) FROM src.t_changes").concat();
    assert_eq!((names(&engine).as_str(), engine.merged()), ("abc", 0));

    let change = row("d1", &t(), 4, Op::Update, 1, "x");
    pending.set(vec![change.clone()]);
    assert_eq!((names(&engine).as_str(), engine.merged()), ("xbc", 1));
    assert_eq!(changes(&engine), ["4"]);

    // Committed: the copy is empty, and the views stay for now.
    commit(&mut committer, &l, vec![change]);
    pending.set(Vec::new());
    assert_eq!((names(&engine).as_str(), engine.merged()), ("xbc", 1));
    assert_eq!(changes(&engine), ["4"]);

    // Later they change without a change of the buffer.
    engine.keep_merged(std::time::Duration::ZERO);
    assert_eq!((names(&engine).as_str(), engine.merged()), ("xbc", 0));
    assert_eq!(changes(&engine), ["4"]);

    pending.set(vec![row("d1", &t(), 5, Op::Delete, 2, "")]);
    assert_eq!((names(&engine).as_str(), engine.merged()), ("xc", 1));
    assert_eq!(changes(&engine), ["5"]);
}

#[test]
fn commit_between_copy_and_lake_read_is_not_duplicated() {
    let lake = test_lake();
    let (committer, l) = seeded(&lake);
    let committer = Arc::new(Mutex::new(committer));
    let pending = Arc::new(Pending::default());
    let engine = engine(&lake, &query_cfg(), pending.clone());
    let buffered = vec![
        row("d1", &t(), 4, Op::Update, 1, "a2"),
        row("d1", &t(), 5, Op::Insert, 5, "e"),
        row("d1", &t(), 6, Op::Update, 1, "a3"),
        row("d1", &t(), 7, Op::Delete, 3, ""),
    ];
    pending.set(buffered.clone());
    // The engine has copied the buffer; seqs 4 to 6 reach the lake before
    // the query reads it.
    let (c, l2, first) = (committer.clone(), l.clone(), buffered[..3].to_vec());
    engine.before_next_begin(move || commit(&mut c.lock().unwrap(), &l2, first));
    let got = rows(
        &engine,
        "SELECT id, name, _hl_seq, _hl_committed_at IS NULL, count(*) OVER (PARTITION BY id) \
         FROM src.t ORDER BY id",
    );
    assert_eq!(
        got,
        strs(&[
            &["1", "a3", "6", "false"][..],
            &["2", "b", "2", "false"],
            &["5", "e", "5", "false"],
        ])
        .into_iter()
        .map(|mut r| {
            r.push("1".to_owned());
            r
        })
        .collect::<Vec<_>>()
    );
    // The same for the change log: seq 7 is only in the buffer copy.
    let (c, l2, last) = (committer.clone(), l.clone(), buffered[3..].to_vec());
    engine.before_next_begin(move || commit(&mut c.lock().unwrap(), &l2, last));
    assert_eq!(
        rows(
            &engine,
            "SELECT _hl_seq, count(*) FROM src.t_changes GROUP BY 1 ORDER BY 1"
        ),
        (1..=7)
            .map(|s| vec![s.to_string(), "1".to_owned()])
            .collect::<Vec<_>>()
    );
}

#[test]
fn changes_view_lists_each_change_once() {
    let lake = test_lake();
    let (mut committer, l) = seeded(&lake);
    // Seqs 1 to 3 folded into the change log, 4 and 5 in a segment, 6 and
    // 7 only in the buffer.
    fold(&lake, &committer, &l);
    commit(
        &mut committer,
        &l,
        vec![
            row("d1", &t(), 4, Op::Update, 1, "a2"),
            row("d1", &t(), 5, Op::Delete, 2, ""),
        ],
    );
    let pending = Arc::new(Pending::default());
    pending.set(vec![
        row("d1", &t(), 6, Op::Update, 1, "a3"),
        row("d1", &t(), 7, Op::Insert, 9, "z"),
    ]);
    let engine = engine(&lake, &query_cfg(), pending);
    assert_eq!(
        rows(
            &engine,
            "SELECT _hl_seq, op, count(*), bool_and(_hl_batch IS NULL), \
             bool_and(_hl_committed_at IS NULL) FROM src.t_changes GROUP BY 1, 2 ORDER BY 1"
        ),
        strs(&[
            &["1", "i", "1", "false", "false"],
            &["2", "i", "1", "false", "false"],
            &["3", "i", "1", "false", "false"],
            &["4", "u", "1", "false", "false"],
            &["5", "d", "1", "false", "false"],
            &["6", "u", "1", "true", "true"],
            &["7", "i", "1", "true", "true"],
        ])
    );
    let max_batch = rows(&engine, "SELECT max(_hl_batch) < 1000 FROM src.t_changes");
    assert_eq!(max_batch, strs(&[&["true"]]));
    assert_eq!(
        rows(&engine, "SELECT id, name FROM src.t ORDER BY id"),
        strs(&[&["1", "a3"], &["3", "c"], &["9", "z"]])
    );
}

#[test]
fn new_table_and_column_visible_next_query() {
    let lake = test_lake();
    let (committer, _l) = seeded(&lake);
    let committer = Arc::new(Mutex::new(committer));
    let pending = Arc::new(Pending::default());
    let u = table("u", &[("k", "INTEGER"), ("v", "TEXT")], &["k"]);
    let t2 = table(
        "t",
        &[("id", "INTEGER"), ("name", "TEXT"), ("extra", "INTEGER")],
        &["id"],
    );
    // A buffered change of a table the lake does not have yet is left out.
    pending.set(vec![change(
        "d1",
        &u,
        20,
        Op::Insert,
        &["i:1"],
        Some(&["i:1", "t:pending"]),
    )]);
    let engine = engine(&lake, &query_cfg(), pending.clone());
    assert_eq!(rows(&engine, "SELECT count(*) FROM src.t"), strs(&[&["3"]]));
    assert!(run(&engine, "SELECT * FROM src.u").is_err());

    // The views of this query are built; the lake changes before it reads.
    let (c, lake_cfg) = (committer.clone(), lake.cfg.clone());
    let (u2, t3) = (u.clone(), t2.clone());
    engine.before_next_begin(move || {
        let conn = herdlake_lake::open_lake(&lake_cfg, herdlake_lake::Role::Commit).unwrap();
        let l = layouts(&conn, &[t3.clone(), u2.clone()]);
        let mut c = c.lock().unwrap();
        commit(
            &mut c,
            &l,
            vec![change(
                "d1",
                &t3,
                10,
                Op::Insert,
                &["i:7"],
                Some(&["i:7", "t:g", "i:70"]),
            )],
        );
    });
    assert_eq!(
        rows(&engine, "SELECT count(*), max(id) FROM src.t"),
        strs(&[&["4", "7"]])
    );

    assert_eq!(
        rows(&engine, "SELECT id, extra FROM src.t ORDER BY id"),
        strs(&[&["1", "NULL"], &["2", "NULL"], &["3", "NULL"], &["7", "70"]])
    );
    assert_eq!(
        rows(&engine, "SELECT k, v, _hl_committed_at IS NULL FROM src.u"),
        strs(&[&["1", "pending", "true"]])
    );
    assert_eq!(
        rows(&engine, "SELECT count(*) FROM src.u_changes"),
        strs(&[&["1"]])
    );
}

#[test]
fn odd_identifiers() {
    let lake = test_lake();
    let names = ["Order Items", "select", "a\"b"];
    let tables: Vec<Table> = names
        .iter()
        .map(|n| {
            table(
                n,
                &[("id", "INTEGER"), ("Group", "TEXT"), ("x\"y", "INTEGER")],
                &["id"],
            )
        })
        .collect();
    let conn = lake.conn();
    let l = layouts(&conn, &tables);
    let mut committer = Committer::open(conn).unwrap();
    let mut committed = Vec::new();
    let mut buffered = Vec::new();
    for (i, t) in tables.iter().enumerate() {
        // Read positions are per database: buffered seqs come after every
        // committed one.
        let seq = i as i64;
        committed.push(change(
            "d1",
            t,
            seq + 1,
            Op::Insert,
            &["i:1"],
            Some(&["i:1", "t:one", "i:11"]),
        ));
        buffered.push(change(
            "d1",
            t,
            seq + 11,
            Op::Insert,
            &["i:2"],
            Some(&["i:2", "t:two", "i:22"]),
        ));
    }
    commit(&mut committer, &l, committed);
    let pending = Arc::new(Pending::default());
    pending.set(buffered);
    let engine = engine(&lake, &query_cfg(), pending);
    for view in ["\"Order Items\"", "\"select\"", "\"a\"\"b\""] {
        assert_eq!(
            rows(
                &engine,
                &format!("SELECT id, \"Group\", \"x\"\"y\" FROM src.{view} ORDER BY id")
            ),
            strs(&[&["1", "one", "11"], &["2", "two", "22"]]),
            "{view}"
        );
    }
    for view in [
        "\"Order Items_changes\"",
        "select_changes",
        "\"a\"\"b_changes\"",
    ] {
        assert_eq!(
            rows(&engine, &format!("SELECT count(*) FROM src.{view}")),
            strs(&[&["2"]]),
            "{view}"
        );
    }
    let listed = rows(
        &engine,
        "SELECT table_name FROM information_schema.tables WHERE table_catalog = 'memory' \
         AND table_schema = 'src' ORDER BY 1",
    );
    assert_eq!(
        listed,
        strs(&[
            &["Order Items"],
            &["Order Items_changes"],
            &["a\"b"],
            &["a\"b_changes"],
            &["select"],
            &["select_changes"],
        ])
    );
}

#[test]
fn dollar_names_do_not_share_a_buffer_copy() {
    let lake = test_lake();
    let c = table("c", &[("id", "INTEGER"), ("name", "TEXT")], &["id"]);
    let bc = table("b$c", &[("id", "INTEGER"), ("name", "TEXT")], &["id"]);
    let conn = lake.conn();
    layouts_in(&conn, "a$b", std::slice::from_ref(&c));
    layouts_in(&conn, "a", std::slice::from_ref(&bc));
    let pending = Arc::new(Pending::default());
    pending.set(vec![
        change_in(
            "a$b",
            "d1",
            &c,
            1,
            Op::Insert,
            &["i:1"],
            Some(&["i:1", "t:from a$b"]),
        ),
        change_in(
            "a",
            "d1",
            &bc,
            1,
            Op::Insert,
            &["i:2"],
            Some(&["i:2", "t:from a"]),
        ),
    ]);
    let engine = engine(&lake, &query_cfg(), pending);
    assert_eq!(
        rows(&engine, "SELECT id, name FROM \"a$b\".c"),
        strs(&[&["1", "from a$b"]])
    );
    assert_eq!(
        rows(&engine, "SELECT id, name FROM a.\"b$c\""),
        strs(&[&["2", "from a"]])
    );
}

#[test]
fn a_refresh_that_panicked_does_not_block_later_ones() {
    let lake = test_lake();
    let (_committer, _l) = seeded(&lake);
    let pending = Arc::new(Pending::default());
    let engine = engine(&lake, &query_cfg(), pending.clone());
    pending.set(vec![row("d1", &t(), 4, Op::Update, 1, "a2")]);
    engine.during_next_refresh(|| panic!("refresh dies inside its transaction"));
    let died = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        run(&engine, "SELECT count(*) FROM src.t")
    }));
    assert!(died.is_err(), "the hook panicked");
    assert_eq!(
        rows(&engine, "SELECT id, name FROM src.t ORDER BY id"),
        strs(&[&["1", "a2"], &["2", "b"], &["3", "c"]])
    );
    pending.set(vec![row("d1", &t(), 5, Op::Delete, 2, "")]);
    assert_eq!(
        rows(&engine, "SELECT id FROM src.t ORDER BY id"),
        strs(&[&["1"], &["3"]])
    );
}

#[test]
fn rejected_sql_does_not_refresh() {
    let lake = test_lake();
    let (_committer, _l) = seeded(&lake);
    let pending = Arc::new(Pending::default());
    let engine = engine(&lake, &query_cfg(), pending.clone());
    pending.set(vec![row("d1", &t(), 4, Op::Update, 1, "a2")]);
    let refreshed = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let seen = refreshed.clone();
    engine.during_next_refresh(move || seen.store(true, std::sync::atomic::Ordering::SeqCst));
    for sql in ["SELECT 1; SELECT 2", "DELETE FROM src.t", "not sql"] {
        assert!(matches!(
            run(&engine, sql),
            Err(herdlake_query::QueryError::Rejected(_))
        ));
    }
    assert!(!refreshed.load(std::sync::atomic::Ordering::SeqCst));
    assert_eq!(
        rows(&engine, "SELECT name FROM src.t WHERE id = 1"),
        strs(&[&["a2"]])
    );
    assert!(refreshed.load(std::sync::atomic::Ordering::SeqCst));
}
