//! Runs generated triggers on a real SQLite and replays the change table.
//! The replayed copy must equal the source table, value types included.

use std::collections::BTreeMap;

use herdlake_core::{
    CaptureLimits, ColumnRow, IndexColumnRow, IndexRow, ObjectRow, SchemaReport, SchemaRows, Value,
    decode_row, install_sql, parse_schema, schema, uninstall_sql,
};
use rusqlite::limits::Limit;
use rusqlite::{Connection, types::ValueRef};

fn load(db: &Connection) -> SchemaReport {
    let mut rows = SchemaRows::default();
    let mut st = db.prepare(schema::OBJECTS_SQL).unwrap();
    rows.objects = st
        .query_map([], |r| {
            Ok(ObjectRow {
                name: r.get(0)?,
                kind: r.get(1)?,
                without_rowid: r.get(2)?,
            })
        })
        .unwrap()
        .map(Result::unwrap)
        .collect();
    let mut st = db.prepare(schema::COLUMNS_SQL).unwrap();
    rows.columns = st
        .query_map([], |r| {
            Ok(ColumnRow {
                table: r.get(0)?,
                name: r.get(1)?,
                declared_type: r.get(2)?,
                not_null: r.get(3)?,
                pk: r.get(4)?,
                hidden: r.get(5)?,
                default_sql: r.get(6)?,
            })
        })
        .unwrap()
        .map(Result::unwrap)
        .collect();
    let mut st = db.prepare(schema::INDEXES_SQL).unwrap();
    rows.indexes = st
        .query_map([], |r| {
            Ok(IndexRow {
                table: r.get(0)?,
                name: r.get(1)?,
                origin: r.get(2)?,
                partial: r.get(3)?,
            })
        })
        .unwrap()
        .map(Result::unwrap)
        .collect();
    let mut st = db.prepare(schema::INDEX_COLUMNS_SQL).unwrap();
    rows.index_columns = st
        .query_map([], |r| {
            Ok(IndexColumnRow {
                index: r.get(0)?,
                column: r.get(1)?,
                collation: r.get(2)?,
            })
        })
        .unwrap()
        .map(Result::unwrap)
        .collect();
    parse_schema(&rows)
}

fn run(db: &Connection, sql: &[String]) {
    for s in sql {
        db.execute_batch(s).unwrap_or_else(|e| panic!("{e}\n{s}"));
    }
}

fn install_with(db: &Connection, limits: &CaptureLimits) -> SchemaReport {
    let report = load(db);
    run(db, &install_sql(&report, limits));
    report
}

fn install(db: &Connection) -> SchemaReport {
    install_with(db, &CaptureLimits::default())
}

fn open(ddl: &str) -> Connection {
    let db = Connection::open_in_memory().unwrap();
    db.execute_batch(ddl).unwrap();
    db
}

fn ops(db: &Connection) -> Vec<String> {
    let mut st = db
        .prepare("SELECT op FROM _herdlake_changes ORDER BY seq")
        .unwrap();
    st.query_map([], |r| r.get(0))
        .unwrap()
        .map(Result::unwrap)
        .collect()
}

fn scalar(db: &Connection, sql: &str) -> i64 {
    db.query_row(sql, [], |r| r.get(0)).unwrap()
}

fn value(v: ValueRef<'_>) -> Value {
    match v {
        ValueRef::Null => Value::Null,
        ValueRef::Integer(i) => Value::Int(i),
        ValueRef::Real(f) => Value::Real(f),
        ValueRef::Text(t) => Value::Text(t.to_vec()),
        ValueRef::Blob(b) => Value::Blob(b.to_vec()),
    }
}

/// `{:?}` keeps the storage class and tells -0.0 from 0.0.
fn key(values: &[Value]) -> String {
    format!("{values:?}")
}

fn source(db: &Connection, report: &SchemaReport, table: &str) -> BTreeMap<String, Vec<Value>> {
    let t = report
        .tables
        .iter()
        .find(|t| t.name == table)
        .expect("table is captured");
    let q = |s: &str| format!("\"{}\"", s.replace('"', "\"\""));
    let keys: Vec<String> = if t.rowid_pk {
        vec!["rowid".into()]
    } else {
        t.pk.iter().map(|c| q(c)).collect()
    };
    let cols: Vec<String> = t.columns.iter().map(|c| q(&c.name)).collect();
    let sql = format!(
        "SELECT {}, {} FROM {}",
        keys.join(","),
        cols.join(","),
        q(table)
    );
    let mut st = db.prepare(&sql).unwrap();
    let mut rows = st.query([]).unwrap();
    let mut out = BTreeMap::new();
    while let Some(r) = rows.next().unwrap() {
        let all: Vec<Value> = (0..keys.len() + cols.len())
            .map(|i| value(r.get_ref(i).unwrap()))
            .collect();
        out.insert(key(&all[..keys.len()]), all[keys.len()..].to_vec());
    }
    out
}

fn assert_replay_matches(db: &Connection, table: &str) {
    // Reading keys next to every column can exceed the limit under test.
    db.set_limit(Limit::SQLITE_LIMIT_COLUMN, 2000).unwrap();
    let want = source(db, &load(db), table);
    let mut got: BTreeMap<String, Vec<Value>> = BTreeMap::new();
    let mut st = db
        .prepare("SELECT op, pk, row FROM _herdlake_changes WHERE tbl = ?1 ORDER BY seq")
        .unwrap();
    let mut rows = st.query([table]).unwrap();
    while let Some(r) = rows.next().unwrap() {
        let (op, pk, row): (String, String, Option<String>) =
            (r.get(0).unwrap(), r.get(1).unwrap(), r.get(2).unwrap());
        let k = key(&decode_row(&pk).unwrap());
        match op.as_str() {
            "i" | "u" => {
                got.insert(k, decode_row(&row.unwrap()).unwrap());
            }
            "d" => {
                got.remove(&k);
            }
            "c" => match want.get(&k) {
                Some(v) => {
                    got.insert(k, v.clone());
                }
                None => {
                    got.remove(&k);
                }
            },
            other => panic!("unknown op {other}"),
        }
    }
    assert_eq!(format!("{got:?}"), format!("{want:?}"));
}

const ITEMS: &str = "CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT, n)";

#[test]
fn insert_update_delete_replay() {
    let db = open(ITEMS);
    install(&db);
    db.execute_batch("INSERT INTO items VALUES (1,'a',1); UPDATE items SET n = 2;")
        .unwrap();
    assert_replay_matches(&db, "items");
    db.execute_batch("DELETE FROM items").unwrap();
    assert_eq!(ops(&db), ["i", "u", "d"]);
    assert_replay_matches(&db, "items");
}

#[test]
fn primary_key_change_is_delete_then_insert() {
    let db = open(ITEMS);
    install(&db);
    db.execute_batch("INSERT INTO items VALUES (1,'a',1); UPDATE items SET id = 2;")
        .unwrap();
    assert_eq!(ops(&db), ["i", "d", "i"]);
    assert_replay_matches(&db, "items");
}

#[test]
fn rollback_leaves_no_change() {
    let db = open(ITEMS);
    install(&db);
    db.execute_batch("BEGIN; INSERT INTO items VALUES (1,'a',1); ROLLBACK;")
        .unwrap();
    assert!(ops(&db).is_empty());
}

#[test]
fn values_round_trip() {
    let db = open(ITEMS);
    install(&db);
    let values: Vec<rusqlite::types::Value> = vec![
        i64::MIN.into(),
        i64::MAX.into(),
        0.1.into(),
        5.0.into(),
        f64::MIN_POSITIVE.into(),
        f64::MAX.into(),
        f64::INFINITY.into(),
        f64::NEG_INFINITY.into(),
        "a\0b".to_owned().into(),
        "\0".to_owned().into(),
        String::new().into(),
        "quote \" back \\ slash '".to_owned().into(),
        "line\nbreak\ttab\u{1}".to_owned().into(),
        "\u{1F9F5} \u{6C49}\u{5B57}".to_owned().into(),
        Vec::<u8>::new().into(),
        vec![0u8, 255].into(),
        rusqlite::types::Value::Null,
    ];
    for v in &values {
        db.execute("INSERT INTO items (n) VALUES (?1)", [v])
            .unwrap();
    }
    // Text that is not valid UTF-8.
    db.execute_batch("INSERT INTO items (n) VALUES (CAST(x'ff41' AS TEXT)), (CAST(x'c3' AS TEXT))")
        .unwrap();
    assert_eq!(ops(&db).len(), values.len() + 2);
    assert_replay_matches(&db, "items");
}

/// SQL in SQLite cannot observe the sign of zero, so triggers cannot either.
#[test]
fn negative_zero_is_captured_as_zero() {
    let db = open(ITEMS);
    install(&db);
    db.execute("INSERT INTO items VALUES (1, NULL, ?1)", [-0.0f64])
        .unwrap();
    let row: String = db
        .query_row("SELECT row FROM _herdlake_changes", [], |r| r.get(0))
        .unwrap();
    assert_eq!(row, r#"["i:1",null,"r:0.0"]"#);
}

#[test]
fn random_floats_round_trip() {
    let db = open(ITEMS);
    install(&db);
    let mut x: u64 = 0x9E37_79B9_7F4A_7C15;
    db.execute_batch("BEGIN").unwrap();
    for _ in 0..50_000 {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        let f = f64::from_bits(x);
        if !f.is_nan() {
            db.execute("INSERT INTO items (n) VALUES (?1)", [f])
                .unwrap();
        }
    }
    db.execute_batch("COMMIT").unwrap();
    assert_replay_matches(&db, "items");
}

#[test]
fn hundred_column_table_installs_with_platform_limits() {
    let cols: Vec<String> = (0..99)
        .map(|i| format!("a_rather_long_column_name_for_a_wide_table_{i} TEXT"))
        .collect();
    let db = open(&format!(
        "CREATE TABLE wide (id INTEGER PRIMARY KEY, {})",
        cols.join(",")
    ));
    db.set_limit(Limit::SQLITE_LIMIT_EXPR_DEPTH, 100).unwrap();
    db.set_limit(Limit::SQLITE_LIMIT_FUNCTION_ARG, 127).unwrap();
    db.set_limit(Limit::SQLITE_LIMIT_SQL_LENGTH, 100_000)
        .unwrap();
    db.set_limit(Limit::SQLITE_LIMIT_COLUMN, 100).unwrap();
    db.set_limit(Limit::SQLITE_LIMIT_COMPOUND_SELECT, 5)
        .unwrap();
    db.set_limit(Limit::SQLITE_LIMIT_LIKE_PATTERN_LENGTH, 50)
        .unwrap();
    db.set_limit(Limit::SQLITE_LIMIT_VDBE_OP, 25_000).unwrap();
    install(&db);
    db.execute_batch(
        "INSERT INTO wide (id, a_rather_long_column_name_for_a_wide_table_98) VALUES (1, 'x');
         UPDATE wide SET a_rather_long_column_name_for_a_wide_table_0 = 'y';",
    )
    .unwrap();
    assert_replay_matches(&db, "wide");
}

#[test]
fn hundred_columns_without_primary_key() {
    let cols: Vec<String> = (0..100).map(|i| format!("c{i}")).collect();
    let db = open(&format!("CREATE TABLE wide ({})", cols.join(",")));
    db.set_limit(Limit::SQLITE_LIMIT_COLUMN, 100).unwrap();
    db.set_limit(Limit::SQLITE_LIMIT_EXPR_DEPTH, 100).unwrap();
    install(&db);
    db.execute_batch("INSERT INTO wide (c0, c99) VALUES (1, 2)")
        .unwrap();
    assert_replay_matches(&db, "wide");
}

#[test]
fn odd_identifiers() {
    let db = open(
        r#"CREATE TABLE "or""der s" ("select" TEXT PRIMARY KEY, "a b" INT, "q""q" INT UNIQUE, "it's")"#,
    );
    install(&db);
    db.execute_batch(
        r#"INSERT INTO "or""der s" VALUES ('k', 1, 2, 3); UPDATE "or""der s" SET "q""q" = 9;
           INSERT OR REPLACE INTO "or""der s" VALUES ('z', 1, 9, 3);"#,
    )
    .unwrap();
    assert_replay_matches(&db, "or\"der s");
}

#[test]
fn skips_virtual_and_shadow_tables() {
    let db = open(ITEMS);
    db.execute_batch("CREATE VIRTUAL TABLE docs USING fts5(body)")
        .unwrap();
    let report = install(&db);
    assert_eq!(report.tables.len(), 1);
    let names: Vec<&str> = report.skipped.iter().map(|s| s.0.as_str()).collect();
    assert!(
        names.contains(&"docs") && names.contains(&"docs_data"),
        "{names:?}"
    );
    assert_eq!(names.len(), 6);
    db.execute_batch("INSERT INTO docs VALUES ('hello')")
        .unwrap();
}

#[test]
fn generated_columns_are_excluded() {
    let db = open(
        "CREATE TABLE g (id INTEGER PRIMARY KEY, a INT, v INT AS (a * 2), s INT AS (a * 3) STORED)",
    );
    let report = install(&db);
    let cols: Vec<&str> = report.tables[0]
        .columns
        .iter()
        .map(|c| c.name.as_str())
        .collect();
    assert_eq!(cols, ["id", "a"]);
    db.execute_batch("INSERT INTO g (a) VALUES (2)").unwrap();
    assert_replay_matches(&db, "g");
}

const USERS: &str = "CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT UNIQUE, n INT)";

#[test]
fn replace_on_secondary_unique_key() {
    let db = open(USERS);
    install(&db);
    db.execute_batch(
        "INSERT INTO users VALUES (1,'a',1), (2,'b',2), (3,'c',3);
         INSERT OR REPLACE INTO users VALUES (9,'a',9);
         UPDATE OR REPLACE users SET email = 'b' WHERE id = 3;
         REPLACE INTO users (email, n) VALUES ('b', 7);",
    )
    .unwrap();
    assert_eq!(scalar(&db, "SELECT count(*) FROM users"), 2);
    assert_replay_matches(&db, "users");
}

#[test]
fn insert_or_ignore_and_upsert_do_not_delete() {
    let db = open(USERS);
    install(&db);
    db.execute_batch(
        "INSERT INTO users VALUES (1,'a',1);
         INSERT OR IGNORE INTO users VALUES (2,'a',2);
         INSERT INTO users VALUES (3,'a',3) ON CONFLICT(email) DO UPDATE SET n = 30;",
    )
    .unwrap();
    assert_eq!(scalar(&db, "SELECT n FROM users WHERE id = 1"), 30);
    assert_replay_matches(&db, "users");
}

#[test]
fn unique_index_with_its_own_collation() {
    let db = open(
        "CREATE TABLE u (id INTEGER PRIMARY KEY, e TEXT); CREATE UNIQUE INDEX ux ON u (e COLLATE NOCASE);",
    );
    install(&db);
    db.execute_batch("INSERT INTO u VALUES (1,'A'); REPLACE INTO u VALUES (2,'a');")
        .unwrap();
    assert_eq!(scalar(&db, "SELECT count(*) FROM u"), 1);
    assert_replay_matches(&db, "u");
}

#[test]
fn primary_keys_that_compare_equal_but_differ() {
    let db = open(
        "CREATE TABLE nc (k TEXT PRIMARY KEY COLLATE NOCASE, v);
         CREATE TABLE bare (k PRIMARY KEY, v) WITHOUT ROWID;",
    );
    install(&db);
    db.execute_batch(
        "INSERT INTO nc VALUES ('A',1), ('B',2); REPLACE INTO nc VALUES ('a',3); UPDATE nc SET k = 'b' WHERE k = 'B';
         INSERT INTO bare VALUES (1,'int'); REPLACE INTO bare VALUES (1.0,'real');",
    )
    .unwrap();
    assert_replay_matches(&db, "nc");
    assert_replay_matches(&db, "bare");
}

#[test]
fn unsupported_unique_indexes_and_nullable_keys_warn() {
    let db = open(
        "CREATE TABLE w (id TEXT PRIMARY KEY, a TEXT, b TEXT);
         CREATE UNIQUE INDEX w_expr ON w (lower(a));
         CREATE UNIQUE INDEX w_part ON w (b) WHERE b > 'm';",
    );
    let report = install(&db);
    let all = report.warnings.join("\n");
    assert!(
        all.contains("w_expr") && all.contains("w_part") && all.contains("NULL"),
        "{all}"
    );
}

#[test]
fn table_without_primary_key_uses_rowid() {
    let db = open("CREATE TABLE log (msg TEXT)");
    let report = install(&db);
    assert!(report.tables[0].rowid_pk);
    db.execute_batch("INSERT INTO log VALUES ('x'), ('x'); DELETE FROM log WHERE rowid = 1;")
        .unwrap();
    assert_replay_matches(&db, "log");
}

#[test]
fn without_rowid_and_composite_key() {
    let db = open("CREATE TABLE c (a TEXT, b INT, v, PRIMARY KEY (b, a)) WITHOUT ROWID");
    let report = install(&db);
    assert_eq!(report.tables[0].pk, ["b", "a"]);
    db.execute_batch("INSERT INTO c VALUES ('x',1,1), ('y',1,2); UPDATE c SET b = 5 WHERE a = 'y'; DELETE FROM c WHERE a = 'x';")
        .unwrap();
    assert_replay_matches(&db, "c");
}

#[test]
fn oversized_row_is_recorded_as_recheck() {
    let db = open("CREATE TABLE blobs (id INTEGER PRIMARY KEY, b BLOB)");
    install(&db);
    db.execute_batch("INSERT INTO blobs VALUES (1, zeroblob(1500000))")
        .unwrap();
    assert_eq!(ops(&db), ["c"]);
    assert_replay_matches(&db, "blobs");
    db.execute_batch("UPDATE blobs SET b = x'01'").unwrap();
    assert_eq!(ops(&db), ["c", "u"]);
    assert_replay_matches(&db, "blobs");
}

#[test]
fn largest_captured_row_fits_the_platform_value_limit() {
    let db = open("CREATE TABLE blobs (id INTEGER PRIMARY KEY, b BLOB, t TEXT)");
    install(&db);
    db.execute(
        "INSERT INTO blobs VALUES (1, zeroblob(449000), ?1)",
        ["\"".repeat(450_000)],
    )
    .unwrap();
    assert_eq!(ops(&db), ["i"]);
    assert!(scalar(&db, "SELECT length(row) FROM _herdlake_changes") < 1_900_000);
}

#[test]
fn overflow_stops_capture_but_not_writes() {
    let db = open(ITEMS);
    install_with(
        &db,
        &CaptureLimits {
            max_rows: 512,
            ..Default::default()
        },
    );
    for i in 0..2000 {
        db.execute("INSERT INTO items VALUES (?1, 'a', 1)", [i])
            .unwrap();
    }
    assert_eq!(scalar(&db, "SELECT count(*) FROM items"), 2000);
    assert_eq!(
        scalar(&db, "SELECT v FROM _herdlake_meta WHERE k = 'overflow'"),
        1
    );
    assert!(scalar(&db, "SELECT count(*) FROM _herdlake_changes") <= 768);
}

#[test]
fn overflow_by_bytes() {
    let db = open("CREATE TABLE blobs (id INTEGER PRIMARY KEY, b BLOB)");
    install_with(
        &db,
        &CaptureLimits {
            max_bytes: 1_000_000,
            ..Default::default()
        },
    );
    for _ in 0..600 {
        db.execute("INSERT INTO blobs (b) VALUES (zeroblob(5000))", [])
            .unwrap();
    }
    assert_eq!(
        scalar(&db, "SELECT v FROM _herdlake_meta WHERE k = 'overflow'"),
        1
    );
    assert_eq!(scalar(&db, "SELECT count(*) FROM blobs"), 600);
}

#[test]
fn last_insert_rowid_and_changes_are_unaffected() {
    let db = open(USERS);
    install(&db);
    let changed = db
        .execute("INSERT INTO users VALUES (42, 'a', 1)", [])
        .unwrap();
    assert_eq!(changed, 1);
    assert_eq!(db.last_insert_rowid(), 42);
    assert_eq!(db.changes(), 1);
}

#[test]
fn customer_triggers_created_before_and_after_ours() {
    let app = |n: &str| {
        format!(
            "CREATE TRIGGER app_i_{n} AFTER INSERT ON items BEGIN UPDATE items SET n = ifnull(n,0) + 10 WHERE id = NEW.id; END;
             CREATE TRIGGER app_u_{n} AFTER UPDATE OF name ON items BEGIN UPDATE items SET n = n + 1 WHERE id = NEW.id; END;"
        )
    };
    let db = open(&format!("{ITEMS};{}", app("early")));
    install(&db);
    db.execute_batch(&app("late")).unwrap();
    db.execute_batch("INSERT INTO items VALUES (1,'a',1); UPDATE items SET name = 'b';")
        .unwrap();
    assert_eq!(scalar(&db, "SELECT n FROM items"), 23);
    assert_replay_matches(&db, "items");
}

#[test]
fn cascading_deletes_are_captured() {
    let db = open(
        "PRAGMA foreign_keys = ON; CREATE TABLE p (id INTEGER PRIMARY KEY);
         CREATE TABLE k (id INTEGER PRIMARY KEY, p INT REFERENCES p ON DELETE CASCADE);",
    );
    install(&db);
    db.execute_batch("INSERT INTO p VALUES (1); INSERT INTO k VALUES (1,1); DELETE FROM p;")
        .unwrap();
    assert_replay_matches(&db, "k");
    assert_eq!(scalar(&db, "SELECT count(*) FROM k"), 0);
}

#[test]
fn install_twice_is_idempotent_and_uninstall_allows_drop_column() {
    let db = open(ITEMS);
    install(&db);
    db.execute_batch("INSERT INTO items VALUES (1,'a',1)")
        .unwrap();
    install(&db);
    db.execute_batch("INSERT INTO items VALUES (2,'a',1)")
        .unwrap();
    assert_eq!(ops(&db), ["i", "i"]);
    let ver = "SELECT v FROM _herdlake_meta WHERE k = 'schema_ver'";
    assert_eq!(scalar(&db, ver), 1);
    assert!(
        db.execute_batch("ALTER TABLE items DROP COLUMN name")
            .is_err()
    );

    run(&db, &uninstall_sql(&load(&db)));
    db.execute_batch("ALTER TABLE items DROP COLUMN name")
        .unwrap();
    install(&db);
    assert_eq!(scalar(&db, ver), 2);
    db.execute_batch("INSERT INTO items VALUES (3, 5)").unwrap();
    let row: String = db
        .query_row(
            "SELECT row FROM _herdlake_changes ORDER BY seq DESC LIMIT 1",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(decode_row(&row).unwrap(), [Value::Int(3), Value::Int(5)]);
}

#[test]
fn renamed_table_is_recaptured_under_its_new_name() {
    let db = open(ITEMS);
    install(&db);
    db.execute_batch("ALTER TABLE items RENAME TO things")
        .unwrap();
    install(&db);
    db.execute_batch("INSERT INTO things VALUES (1,'a',1)")
        .unwrap();
    assert_eq!(ops(&db), ["i"]);
    assert_replay_matches(&db, "things");
}

#[test]
fn decode_rejects_malformed_input() {
    for bad in [
        "",
        "{}",
        "[1]",
        "[\"q:1\"]",
        "[\"i:x\"]",
        "[\"b:0\"]",
        "[\"b:zz\"]",
    ] {
        assert!(decode_row(bad).is_err(), "{bad}");
    }
}

/// A virtual table whose module this connection lacks, like a sqlite-vec
/// table read through a driver without the extension.
#[test]
fn virtual_table_with_an_unknown_module_does_not_fail_the_database() {
    let db = open(ITEMS);
    db.execute_batch(
        "CREATE VIRTUAL TABLE r USING rtree(id, x0, x1);
         PRAGMA writable_schema = ON;
         UPDATE sqlite_schema SET sql = replace(sql, 'rtree', 'vec0') WHERE name = 'r';
         PRAGMA writable_schema = OFF;",
    )
    .unwrap();
    let path = std::env::temp_dir().join(format!("herdlake-vtab-{}.db", std::process::id()));
    let _ = std::fs::remove_file(&path);
    db.execute("VACUUM INTO ?1", [path.to_str().unwrap()])
        .unwrap();
    let reopened = Connection::open(&path).unwrap();
    let report = install(&reopened);
    std::fs::remove_file(&path).unwrap();
    let tables: Vec<&str> = report.tables.iter().map(|t| t.name.as_str()).collect();
    assert_eq!(tables, ["items"]);
    let skipped: Vec<&str> = report.skipped.iter().map(|s| s.0.as_str()).collect();
    for name in ["r", "r_node", "r_parent", "r_rowid"] {
        assert!(skipped.contains(&name), "{name} not skipped: {skipped:?}");
    }
}

#[test]
fn strict_any_key_that_compares_equal_but_differs() {
    let db = open("CREATE TABLE s (k ANY PRIMARY KEY, v TEXT) STRICT");
    install(&db);
    db.execute_batch("INSERT INTO s VALUES (1, 'int'); REPLACE INTO s VALUES (1.0, 'real');")
        .unwrap();
    assert_replay_matches(&db, "s");
}

/// D1 caps a value at 2 MB; the key is stored twice, in `pk` and `row`.
#[test]
fn a_large_key_counts_towards_the_row_size_cap() {
    let db = open("CREATE TABLE big (k TEXT PRIMARY KEY, t TEXT)");
    db.set_limit(Limit::SQLITE_LIMIT_LENGTH, 2_000_000).unwrap();
    install(&db);
    db.execute(
        "INSERT INTO big VALUES (?1, ?2)",
        ["\u{e9}".repeat(60_000), "\u{e9}".repeat(389_000)],
    )
    .unwrap();
    assert_eq!(ops(&db), ["c"]);
    assert_replay_matches(&db, "big");
}

/// SQLite virtual machine steps for `n` single-row inserts.
fn steps_for_inserts(db: &mut Connection, first: i64, n: i64) -> u64 {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, Ordering};
    let steps = Arc::new(AtomicU64::new(0));
    let counter = steps.clone();
    db.progress_handler(
        1,
        Some(move || {
            counter.fetch_add(1, Ordering::Relaxed);
            false
        }),
    )
    .unwrap();
    for i in first..first + n {
        db.execute("INSERT INTO items VALUES (?1, 'a', 1)", [i])
            .unwrap();
    }
    db.progress_handler(1, None::<fn() -> bool>).unwrap();
    steps.load(Ordering::Relaxed)
}

/// The backlog grows exactly when Herdlake is down; checking it must not
/// read the whole change table, which D1 bills row by row.
#[test]
fn backlog_check_cost_does_not_grow_with_the_backlog() {
    let mut db = open(ITEMS);
    install(&db);
    let small = steps_for_inserts(&mut db, 0, 512);
    let filler =
        "WITH RECURSIVE n(i) AS (SELECT 1000 UNION ALL SELECT i + 1 FROM n WHERE i < 51000)
                  INSERT INTO items SELECT i, 'a', 1 FROM n";
    db.execute_batch(filler).unwrap();
    let large = steps_for_inserts(&mut db, 100_000, 512);
    assert!(
        large < small * 3 / 2,
        "{small} steps with an empty backlog, {large} with 50k"
    );
}

#[test]
fn byte_backlog_shrinks_when_changes_are_pruned() {
    let db = open("CREATE TABLE blobs (id INTEGER PRIMARY KEY, b BLOB)");
    install_with(
        &db,
        &CaptureLimits {
            max_bytes: 3_000_000,
            ..Default::default()
        },
    );
    for round in 0..4 {
        for _ in 0..512 {
            db.execute("INSERT INTO blobs (b) VALUES (zeroblob(5000))", [])
                .unwrap();
        }
        // Everything logged so far is acknowledged.
        let last = scalar(&db, "SELECT max(seq) FROM _herdlake_changes");
        run(&db, &herdlake_core::prune_sql(last));
        assert_eq!(
            scalar(&db, "SELECT v FROM _herdlake_meta WHERE k = 'overflow'"),
            0,
            "round {round}"
        );
    }
}
