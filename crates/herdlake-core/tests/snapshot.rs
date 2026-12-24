//! Snapshot pages, rechecks, defaults and literals on a real SQLite.

mod common;

use std::collections::BTreeMap;

use common::{exec, load, query, run, scalar};
use herdlake_core::{
    CaptureLimits, SqlValue, Table, Value, decode_row, default_values_sql, install_sql, parse_page,
    recheck_sql, snapshot_page_sql, sql_literal,
};
use rusqlite::Connection;

const DDL: &str = "
CREATE TABLE a (id INTEGER PRIMARY KEY, v);
CREATE TABLE b (name TEXT COLLATE NOCASE, n INT, v, PRIMARY KEY (name, n));
CREATE TABLE c (k TEXT PRIMARY KEY, v) WITHOUT ROWID;
CREATE TABLE d (v, w);
";

const FILL: &str = "
WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < 1234)
INSERT INTO a SELECT i * 7 % 2003, CASE i % 5 WHEN 0 THEN NULL WHEN 1 THEN i WHEN 2 THEN i / 3.0
  WHEN 3 THEN 'text ' || i ELSE x'00ff' || char(i % 200 + 1) END FROM s;
WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < 1234)
INSERT INTO b SELECT CASE i % 2 WHEN 0 THEN 'Key' ELSE 'kEY' END || (i % 37), i, i FROM s;
WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < 1234)
INSERT INTO c SELECT 'k' || i || CASE WHEN i % 10 = 0 THEN char(233) ELSE '' END, i FROM s;
WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < 1234)
INSERT INTO d SELECT i, 'w' || i FROM s;
";

fn table<'a>(report: &'a herdlake_core::SchemaReport, name: &str) -> &'a Table {
    report.tables.iter().find(|t| t.name == name).unwrap()
}

#[test]
fn pages_cover_every_row_once_for_each_key_kind() {
    let db = Connection::open_in_memory().unwrap();
    db.execute_batch(DDL).unwrap();
    let report = load(&db);
    exec(&db, &install_sql(&report, &CaptureLimits::default()));
    db.execute_batch(FILL).unwrap();

    for t in &report.tables {
        // What the triggers recorded is the reference encoding.
        let mut expected: BTreeMap<String, String> = BTreeMap::new();
        let logged = query(
            &db,
            &format!(
                "SELECT pk, row FROM _herdlake_changes WHERE tbl = '{}' AND op = 'i'",
                t.name
            ),
        );
        for i in 0..logged.rows.len() {
            let (SqlValue::Text(pk), SqlValue::Text(row)) =
                (&logged.rows[i][0], &logged.rows[i][1])
            else {
                panic!("text expected")
            };
            expected.insert(pk.clone(), row.clone());
        }
        assert_eq!(expected.len(), 1234, "{}", t.name);

        let mut got: Vec<(String, String)> = Vec::new();
        let mut after: Option<Vec<Value>> = None;
        let mut pages = 0;
        loop {
            let results = run(&db, &snapshot_page_sql(t, after.as_deref(), 100));
            let page = parse_page(t, &results).unwrap();
            pages += 1;
            if page.rows.is_empty() {
                break;
            }
            assert!(page.rows.len() <= 100);
            got.extend(page.rows);
            after = page.last_key;
        }
        assert_eq!(pages, 14, "{}", t.name);
        assert_eq!(got.len(), 1234, "{}", t.name);
        let got_map: BTreeMap<String, String> = got.iter().cloned().collect();
        assert_eq!(got_map, expected, "{}", t.name);
        for (_, row) in &got {
            assert_eq!(decode_row(row).unwrap().len(), t.columns.len());
        }
    }
}

#[test]
fn a_page_and_its_max_seq_come_from_one_transaction() {
    let db = Connection::open_in_memory().unwrap();
    db.execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, v)")
        .unwrap();
    let report = load(&db);
    exec(&db, &install_sql(&report, &CaptureLimits::default()));
    let t = table(&report, "t");
    for i in 1..=5 {
        db.execute("INSERT INTO t VALUES (?1, 1)", [i]).unwrap();
    }
    let page = parse_page(t, &run(&db, &snapshot_page_sql(t, None, 100))).unwrap();
    assert_eq!(
        page.max_seq,
        scalar(&db, "SELECT max(seq) FROM _herdlake_changes")
    );
    assert_eq!(page.max_seq, 5);
    assert_eq!(page.schema_ver, 1);
    assert_eq!(page.rows.len(), 5);
    assert_eq!(page.last_key, Some(vec![Value::Int(5)]));

    // Pruning everything must not move the position back.
    exec(&db, &herdlake_core::prune_sql(5));
    let page = parse_page(t, &run(&db, &snapshot_page_sql(t, None, 100))).unwrap();
    assert_eq!(page.max_seq, 5);
}

fn literal_round_trip(values: &[Value]) {
    let db = Connection::open_in_memory().unwrap();
    for v in values {
        let sql = format!("SELECT {} AS v, typeof({0}) AS t", sql_literal(v));
        let mut st = db.prepare(&sql).unwrap();
        let (got, class): (Value, String) = st
            .query_row([], |r| {
                use rusqlite::types::ValueRef;
                let value = match r.get_ref(0)? {
                    ValueRef::Null => Value::Null,
                    ValueRef::Integer(i) => Value::Int(i),
                    ValueRef::Real(f) => Value::Real(f),
                    ValueRef::Text(t) => Value::Text(t.to_vec()),
                    ValueRef::Blob(b) => Value::Blob(b.to_vec()),
                };
                Ok((value, r.get(1)?))
            })
            .unwrap();
        // Debug output tells -0.0 from 0.0 and keeps the storage class.
        assert_eq!(format!("{got:?}"), format!("{v:?}"), "{sql}");
        let expected = match v {
            Value::Null => "null",
            Value::Int(_) => "integer",
            Value::Real(_) => "real",
            Value::Text(_) => "text",
            Value::Blob(_) => "blob",
        };
        assert_eq!(class, expected);
    }
}

#[test]
fn literals_round_trip_every_storage_class() {
    literal_round_trip(&[
        Value::Null,
        Value::Int(i64::MIN),
        Value::Int(i64::MAX),
        Value::Int(0),
        Value::Int(-1),
        Value::Real(-0.5),
        Value::Real(1e308),
        Value::Real(5e-324),
        Value::Real(0.1),
        Value::Real(100.0),
        Value::Real(-0.0),
        Value::Real(f64::INFINITY),
        Value::Real(f64::NEG_INFINITY),
        Value::Text(b"plain".to_vec()),
        Value::Text(b"nul\0inside".to_vec()),
        Value::Text(vec![0x66, 0xff, 0xfe, 0x67]),
        Value::Text(Vec::new()),
        Value::Blob(Vec::new()),
        Value::Blob(vec![0, 1, 2, 255]),
    ]);
}

#[test]
fn recheck_returns_live_rows_and_omits_gone_ones() {
    let db = Connection::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE t (id INTEGER PRIMARY KEY, v);
         CREATE TABLE u (name TEXT COLLATE NOCASE, n INT, v, PRIMARY KEY (name, n));
         INSERT INTO t VALUES (1, 'a'), (2, 'b'), (3, 'c');
         INSERT INTO u VALUES ('Abc', 1, 'x'), ('def', 2, 'y');",
    )
    .unwrap();
    let report = load(&db);
    let t = table(&report, "t");
    let pks: Vec<String> = ["[\"i:1\"]", "[\"i:3\"]", "[\"i:99\"]"]
        .map(String::from)
        .to_vec();
    let rows = query(&db, &recheck_sql(t, &pks).unwrap());
    assert_eq!(rows.rows.len(), 2);
    assert_eq!(rows.get(0, "pk"), Some(&SqlValue::Text("[\"i:1\"]".into())));
    assert_eq!(
        rows.get(0, "row"),
        Some(&SqlValue::Text("[\"i:1\",\"t:a\"]".into()))
    );
    assert_eq!(rows.get(1, "pk"), Some(&SqlValue::Text("[\"i:3\"]".into())));

    // A key that differs only in case is another key, though NOCASE equates them.
    let u = table(&report, "u");
    let pks: Vec<String> = [
        "[\"t:Abc\",\"i:1\"]",
        "[\"t:abc\",\"i:1\"]",
        "[\"t:def\",\"i:2\"]",
    ]
    .map(String::from)
    .to_vec();
    let rows = query(&db, &recheck_sql(u, &pks).unwrap());
    assert_eq!(rows.rows.len(), 2);
    assert_eq!(
        rows.get(0, "pk"),
        Some(&SqlValue::Text("[\"t:Abc\",\"i:1\"]".into()))
    );

    let none = query(&db, &recheck_sql(t, &[]).unwrap());
    assert!(none.rows.is_empty());
    assert!(recheck_sql(t, &["not json".to_owned()]).is_err());
}

#[test]
fn default_values_are_read_from_the_source() {
    let db = Connection::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE t (id INTEGER PRIMARY KEY);
         ALTER TABLE t ADD COLUMN c TEXT DEFAULT 'x';
         ALTER TABLE t ADD COLUMN n INTEGER;
         ALTER TABLE t ADD COLUMN e INTEGER DEFAULT (1 + 2);",
    )
    .unwrap();
    let report = load(&db);
    let t = table(&report, "t");
    let sql = default_values_sql(
        t,
        &[
            "c".to_owned(),
            "n".to_owned(),
            "e".to_owned(),
            "nope".to_owned(),
        ],
    );
    let rows = query(&db, &sql);
    assert_eq!(
        rows.get(0, "defaults"),
        Some(&SqlValue::Text("[\"t:x\",null,\"i:3\",null]".into()))
    );
    let empty = query(&db, &default_values_sql(t, &[]));
    assert_eq!(empty.get(0, "defaults"), Some(&SqlValue::Text("[]".into())));
}

/// Reads every row through snapshot pages of `limit`, as (pk, row) pairs.
fn all_pages(db: &Connection, t: &Table, limit: u32) -> Vec<(String, String)> {
    let mut got = Vec::new();
    let mut after: Option<Vec<Value>> = None;
    loop {
        let page = parse_page(t, &run(db, &snapshot_page_sql(t, after.as_deref(), limit))).unwrap();
        if page.rows.is_empty() {
            return got;
        }
        assert!(page.rows.len() <= limit as usize);
        got.extend(page.rows);
        after = page.last_key;
    }
}

#[test]
fn defaults_match_what_the_snapshot_reports_for_old_rows() {
    let db = Connection::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE t (id INTEGER PRIMARY KEY);
         INSERT INTO t VALUES (1), (2);
         ALTER TABLE t ADD COLUMN p REAL DEFAULT 0;
         ALTER TABLE t ADD COLUMN q INTEGER DEFAULT '5';
         ALTER TABLE t ADD COLUMN s TEXT DEFAULT 5;
         ALTER TABLE t ADD COLUMN s2 VARCHAR(10) DEFAULT 1.5;
         ALTER TABLE t ADD COLUMN r REAL DEFAULT '2.50';
         ALTER TABLE t ADD COLUMN n NUMERIC DEFAULT '7.0';
         ALTER TABLE t ADD COLUMN i2 INTEGER DEFAULT 2.0;
         ALTER TABLE t ADD COLUMN z INTEGER DEFAULT 'abc';
         ALTER TABLE t ADD COLUMN w INTEGER DEFAULT '5abc';
         ALTER TABLE t ADD COLUMN b BLOB DEFAULT 5;
         ALTER TABLE t ADD COLUMN a DEFAULT '9';
         ALTER TABLE t ADD COLUMN big INTEGER DEFAULT '9223372036854775808';
         ALTER TABLE t ADD COLUMN nl TEXT DEFAULT NULL;",
    )
    .unwrap();
    let report = load(&db);
    exec(&db, &install_sql(&report, &CaptureLimits::default()));
    let t = table(&report, "t");
    let names: Vec<String> = t.columns.iter().skip(1).map(|c| c.name.clone()).collect();
    let defaults = query(&db, &default_values_sql(t, &names));
    let Some(SqlValue::Text(encoded)) = defaults.get(0, "defaults") else {
        panic!("defaults is text")
    };
    let from_defaults = decode_row(encoded).unwrap();
    let pages = all_pages(&db, t, 100);
    assert_eq!(pages.len(), 2);
    let from_row = decode_row(&pages[0].1).unwrap();
    for (i, name) in names.iter().enumerate() {
        assert_eq!(
            format!("{:?}", from_defaults[i]),
            format!("{:?}", from_row[i + 1]),
            "column {name}"
        );
    }
}

#[test]
fn rows_with_null_key_columns_are_all_paged() {
    let db = Connection::open_in_memory().unwrap();
    db.execute_batch("CREATE TABLE n (a, b, v, PRIMARY KEY (a, b))")
        .unwrap();
    let report = load(&db);
    exec(&db, &install_sql(&report, &CaptureLimits::default()));
    db.execute_batch(
        "WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < 350)
         INSERT INTO n SELECT i % 5, CASE WHEN i % 3 = 0 THEN i ELSE NULL END, i FROM s;
         INSERT INTO n VALUES (NULL, NULL, 'both'), (NULL, 1, 'a null');",
    )
    .unwrap();
    let t = table(&report, "n");
    let mut expected: Vec<(String, String)> = Vec::new();
    let logged = query(
        &db,
        "SELECT pk, row FROM _herdlake_changes WHERE tbl = 'n' AND op = 'i'",
    );
    for r in &logged.rows {
        let (SqlValue::Text(pk), SqlValue::Text(row)) = (&r[0], &r[1]) else {
            panic!("text expected")
        };
        expected.push((pk.clone(), row.clone()));
    }
    assert_eq!(expected.len(), 352);
    expected.sort();
    for limit in [1, 7, 100, 351, 352, 1000] {
        let mut got = all_pages(&db, t, limit);
        got.sort();
        assert_eq!(got, expected, "limit {limit}");
    }
}

#[test]
fn recheck_finds_a_live_row_with_a_null_key_column() {
    let db = Connection::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE n (a, b, v, PRIMARY KEY (a, b));
         INSERT INTO n VALUES (1, NULL, 'x'), (2, 3, 'y'), (NULL, NULL, 'z');",
    )
    .unwrap();
    let report = load(&db);
    let t = table(&report, "n");
    let pks: Vec<String> = [
        "[\"i:1\",null]",
        "[\"i:2\",\"i:3\"]",
        "[null,null]",
        "[\"i:9\",null]",
        "[\"i:2\",\"i:4\"]",
    ]
    .map(String::from)
    .to_vec();
    let rows = query(&db, &recheck_sql(t, &pks).unwrap());
    let mut got: Vec<String> = rows
        .rows
        .iter()
        .map(|r| match &r[1] {
            SqlValue::Text(t) => t.clone(),
            _ => panic!("text expected"),
        })
        .collect();
    got.sort();
    assert_eq!(
        got,
        [
            "[\"i:1\",null,\"t:x\"]",
            "[\"i:2\",\"i:3\",\"t:y\"]",
            "[null,null,\"t:z\"]"
        ]
    );
}
