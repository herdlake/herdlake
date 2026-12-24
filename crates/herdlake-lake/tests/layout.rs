mod common;
use common::*;
use herdlake_core::LakeType;
use herdlake_lake::{Catalog, Role, open_lake};

fn ty_by_decl(t: &herdlake_core::Table) -> impl Fn(&str) -> LakeType + '_ {
    move |col| {
        let c = t.columns.iter().find(|c| c.name == col).unwrap();
        herdlake_core::declared_type(&c.declared_type).unwrap_or(LakeType::Varchar)
    }
}

fn names(cols: &[(String, String)]) -> Vec<&str> {
    cols.iter().map(|(n, _)| n.as_str()).collect()
}

#[test]
fn a_table_gets_all_five_lake_tables_with_internal_columns() {
    let l = test_lake();
    let conn = l.conn();
    let cat = Catalog::new(&conn);
    let t = table(
        "orders",
        &[
            ("id", "INTEGER"),
            ("op", "TEXT"),
            ("ts", "REAL"),
            ("row", "BLOB"),
        ],
        &["id"],
    );
    let lay = cat.ensure_table("shop", &t, &ty_by_decl(&t)).unwrap();
    assert!(!lay.rowid);

    let state = columns_of(&conn, "shop", "orders");
    assert_eq!(
        names(&state),
        [
            "_hl_tenant",
            "_hl_db",
            "_hl_pk",
            "id",
            "op",
            "ts",
            "row",
            "_hl_seq",
            "_hl_committed_at",
            "_hl_mismatch"
        ]
    );
    assert_eq!(state[3].1, "BIGINT");
    assert_eq!(state[5].1, "DOUBLE");
    assert_eq!(state[6].1, "BLOB");
    assert_eq!(state[8].1, "TIMESTAMP");

    let log = columns_of(&conn, "shop", "orders_changes");
    assert_eq!(
        names(&log),
        [
            "_hl_tenant",
            "_hl_db",
            "_hl_seq",
            "_hl_batch",
            "op",
            "pk",
            "cols",
            "row",
            "schema_ver",
            "ts",
            "_hl_committed_at"
        ]
    );
    assert_eq!(tables_in(&conn, "shop"), ["orders", "orders_changes"]);

    // Segments and the snapshot stage live in the internal schema, and a
    // business column named like a log column does not collide there.
    assert_eq!(tables_in(&conn, "_hl_shop").len(), 3);
    for seg in &lay.segments {
        let cols = lake_cols(&conn, seg);
        let n: Vec<_> = cols.iter().map(|(n, _)| n.as_str()).collect();
        for want in [
            "_hl_batch",
            "_hl_op",
            "_hl_pk",
            "id",
            "op",
            "ts",
            "row",
            "_hl_mismatch",
        ] {
            assert!(n.contains(&want), "{seg}: missing {want} in {n:?}");
        }
        let mut sorted = n.clone();
        sorted.sort();
        sorted.dedup();
        assert_eq!(sorted.len(), n.len(), "{seg}: duplicate columns");
    }
    let snap = lake_cols(&conn, &lay.snap);
    let n: Vec<_> = snap.iter().map(|(n, _)| n.as_str()).collect();
    assert_eq!(n.last(), Some(&"_hl_gen"));
    assert!(n.contains(&"_hl_mismatch") && n.contains(&"op"));
}

/// Columns of a layout name (`lake."schema"."table"`).
fn lake_cols(conn: &duckdb::Connection, qualified: &str) -> Vec<(String, String)> {
    let mut stmt = conn.prepare(&format!("DESCRIBE {qualified}")).unwrap();
    stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

#[test]
fn a_rowid_table_gets_a_rowid_column() {
    let l = test_lake();
    let conn = l.conn();
    let cat = Catalog::new(&conn);
    let t = table("log", &[("msg", "TEXT")], &[]);
    let lay = cat.ensure_table("s", &t, &ty_by_decl(&t)).unwrap();
    assert!(lay.rowid);
    let state = columns_of(&conn, "s", "log");
    assert_eq!(
        names(&state)[..4],
        ["_hl_tenant", "_hl_db", "_hl_pk", "_hl_rowid"]
    );
    assert!(cat.layout("s", "log").unwrap().unwrap().rowid);
}

#[test]
fn a_column_added_by_one_tenant_is_added_once_and_keeps_its_first_type() {
    let l = test_lake();
    let conn = l.conn();
    let cat = Catalog::new(&conn);
    let a = table("t", &[("id", "INTEGER"), ("x", "TEXT")], &["id"]);
    let b = table(
        "t",
        &[("id", "INTEGER"), ("x", "TEXT"), ("y", "REAL")],
        &["id"],
    );
    let c = table("t", &[("id", "INTEGER"), ("y", "TEXT")], &["id"]);
    cat.ensure_table("s", &a, &ty_by_decl(&a)).unwrap();
    cat.ensure_table("s", &b, &ty_by_decl(&b)).unwrap();
    let lay = cat.ensure_table("s", &c, &ty_by_decl(&c)).unwrap();
    // Idempotent re-run.
    cat.ensure_table("s", &b, &ty_by_decl(&b)).unwrap();

    let cols: Vec<_> = lay
        .columns
        .iter()
        .map(|c| (c.source.as_str(), c.ty))
        .collect();
    assert_eq!(
        cols,
        [
            ("id", LakeType::BigInt),
            ("x", LakeType::Varchar),
            ("y", LakeType::Double)
        ]
    );
    for qualified in std::iter::once(&lay.lake)
        .chain(&lay.segments)
        .chain([&lay.snap])
    {
        let d = lake_cols(&conn, qualified);
        let ys: Vec<_> = d.iter().filter(|(n, _)| n == "y").collect();
        assert_eq!(ys.len(), 1, "{qualified}");
        assert_eq!(ys[0].1, "DOUBLE", "{qualified}");
    }
}

#[test]
fn colliding_source_names_get_distinct_lake_tables() {
    let l = test_lake();
    let conn = l.conn();
    let cat = Catalog::new(&conn);
    let mut layouts = Vec::new();
    for name in [
        "orders",
        "orders_changes",
        "orders_changes_",
        "orders_seg0",
        "seg0$orders",
    ] {
        let t = table(
            name,
            &[("id", "INTEGER"), ("_hl_seq", "INTEGER"), ("v", "TEXT")],
            &["id"],
        );
        layouts.push(cat.ensure_table("s", &t, &ty_by_decl(&t)).unwrap());
    }
    let mut want = vec![
        "orders",
        "orders_changes",
        "orders_changes_",
        "orders_changes__",
        "orders_changes__changes",
        "orders_changes___changes",
        "orders_seg0",
        "orders_seg0_changes",
        "seg0$orders",
        "seg0$orders_changes",
    ];
    want.sort();
    let mut got = tables_in(&conn, "s");
    got.sort();
    assert_eq!(got, want);
    // 5 source tables * 3 internal tables, all distinct.
    assert_eq!(tables_in(&conn, "_hl_s").len(), 15);
    assert_eq!(layouts[1].lake, "lake.\"s\".\"orders_changes_\"");
    assert_eq!(layouts[1].log, "lake.\"s\".\"orders_changes__changes\"");
    assert!(names(&columns_of(&conn, "s", "orders")).contains(&"_hl__hl_seq"));

    // Inserting into every state, log, segment and snapshot table touches
    // no other table.
    let mut all: Vec<String> = Vec::new();
    for lay in &layouts {
        all.push(lay.lake.clone());
        all.push(lay.log.clone());
        all.extend(lay.segments.iter().cloned());
        all.push(lay.snap.clone());
    }
    let mut sorted = all.clone();
    sorted.sort();
    sorted.dedup();
    assert_eq!(sorted.len(), all.len());
    for (i, tbl) in all.iter().enumerate() {
        conn.execute_batch(&format!(
            "INSERT INTO {tbl} (_hl_tenant, _hl_db) VALUES ('t', 'd{i}')"
        ))
        .unwrap();
    }
    for tbl in &all {
        let n: i64 = conn
            .query_row(&format!("SELECT count(*) FROM {tbl}"), [], |r| r.get(0))
            .unwrap();
        assert_eq!(n, 1, "{tbl}");
    }
}

#[test]
fn layout_reads_back_what_ensure_table_created() {
    let l = test_lake();
    {
        let conn = l.conn();
        let cat = Catalog::new(&conn);
        assert!(cat.layout("s", "t").unwrap().is_none());
        let t = table(
            "t",
            &[
                ("id", "INTEGER"),
                ("_hl_x", "TEXT"),
                ("price", "REAL"),
                ("b", "BLOB"),
            ],
            &["id"],
        );
        cat.ensure_table("s", &t, &ty_by_decl(&t)).unwrap();
    }
    // A fresh connection, as after a restart.
    let conn = open_lake(&l.cfg, Role::Background).unwrap();
    let cat = Catalog::new(&conn);
    let lay = cat.layout("s", "t").unwrap().unwrap();
    assert_eq!((lay.source.as_str(), lay.table.as_str()), ("s", "t"));
    let cols: Vec<_> = lay
        .columns
        .iter()
        .map(|c| (c.source.as_str(), c.lake.as_str(), c.ty))
        .collect();
    assert_eq!(
        cols,
        [
            ("id", "id", LakeType::BigInt),
            ("_hl_x", "_hl__hl_x", LakeType::Varchar),
            ("price", "price", LakeType::Double),
            ("b", "b", LakeType::Blob),
        ]
    );
    assert!(cat.layout("s", "other").unwrap().is_none());
    assert!(cat.layout("nosuchsource", "t").unwrap().is_none());
}

#[test]
fn ensure_internal_is_idempotent_and_seeds_next_batch() {
    let l = test_lake();
    let conn = l.conn();
    let cat = Catalog::new(&conn);
    cat.ensure_internal().unwrap();
    conn.execute_batch("UPDATE lake._herdlake.state SET v = 41 WHERE k = 'next_batch'")
        .unwrap();
    cat.ensure_internal().unwrap();
    let v: i64 = conn
        .query_row(
            "SELECT v FROM lake._herdlake.state WHERE k = 'next_batch'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(v, 41);
    assert_eq!(
        names(&columns_of(&conn, "_herdlake", "offsets")),
        ["source", "db", "seq", "nonce", "locator", "batch"]
    );
    assert_eq!(
        names(&columns_of(&conn, "_herdlake", "offset_log")),
        ["batch", "positions"]
    );
    assert_eq!(
        names(&columns_of(&conn, "_herdlake", "snapshots")),
        [
            "source",
            "db",
            "gen",
            "tables",
            "start_seq",
            "progress",
            "status"
        ]
    );
}

#[test]
fn open_lake_applies_settings_by_role() {
    let l = test_lake();
    let get = |c: &duckdb::Connection, name: &str| -> String {
        c.query_row(
            &format!("SELECT current_setting('{name}')::VARCHAR"),
            [],
            |r| r.get(0),
        )
        .unwrap()
    };
    let commit = open_lake(&l.cfg, Role::Commit).unwrap();
    let bg = open_lake(&l.cfg, Role::Background).unwrap();
    assert_eq!(get(&bg, "threads"), "4");
    assert_ne!(get(&commit, "threads"), "4");
    assert_eq!(get(&commit, "ducklake_retry_wait_ms"), "5");
    assert_eq!(get(&commit, "ducklake_max_retry_count"), "100");
    assert!(
        get(&commit, "memory_limit").contains("GiB")
            || get(&commit, "memory_limit").contains("MiB")
    );
}

#[test]
fn recreated_companion_tables_get_the_union_of_columns() {
    let l = test_lake();
    let conn = l.conn();
    let cat = Catalog::new(&conn);
    let a = table("t", &[("id", "INTEGER"), ("x", "TEXT")], &["id"]);
    let b = table(
        "t",
        &[("id", "INTEGER"), ("x", "TEXT"), ("y", "REAL")],
        &["id"],
    );
    let c = table("t", &[("id", "INTEGER"), ("x", "TEXT")], &["id"]);
    cat.ensure_table("s", &a, &ty_by_decl(&a)).unwrap();
    let lay = cat.ensure_table("s", &b, &ty_by_decl(&b)).unwrap();
    conn.execute_batch(&format!(
        "DROP TABLE {}; DROP TABLE {}; DROP TABLE {}",
        lay.snap, lay.segments[1], lay.log
    ))
    .unwrap();
    let lay = cat.ensure_table("s", &c, &ty_by_decl(&c)).unwrap();
    assert!(lay.columns.iter().any(|c| c.source == "y"));
    for q in [&lay.lake, &lay.segments[0], &lay.segments[1], &lay.snap] {
        let d = lake_cols(&conn, q);
        assert!(
            d.iter().any(|(n, t)| n == "y" && t == "DOUBLE"),
            "{q}: {d:?}"
        );
    }
    // A companion that exists but lacks a union column gets it back.
    conn.execute_batch(&format!("ALTER TABLE {} DROP COLUMN y", lay.segments[0]))
        .unwrap();
    cat.ensure_table("s", &c, &ty_by_decl(&c)).unwrap();
    assert!(
        lake_cols(&conn, &lay.segments[0])
            .iter()
            .any(|(n, _)| n == "y")
    );
}

#[test]
fn tables_differing_only_in_case_share_one_lake_table() {
    let l = test_lake();
    let conn = l.conn();
    let cat = Catalog::new(&conn);
    let a = table("Orders", &[("Id", "INTEGER"), ("Name", "TEXT")], &["Id"]);
    let b = table(
        "orders",
        &[("id", "INTEGER"), ("NAME", "BLOB"), ("extra", "REAL")],
        &["id"],
    );
    cat.ensure_table("s", &a, &ty_by_decl(&a)).unwrap();
    let lay = cat.ensure_table("s", &b, &ty_by_decl(&b)).unwrap();
    assert_eq!(tables_in(&conn, "s").len(), 2); // state and log, once
    let cols: Vec<_> = lay
        .columns
        .iter()
        .map(|c| (c.lake.as_str(), c.ty))
        .collect();
    assert_eq!(
        cols,
        [
            ("Id", LakeType::BigInt),
            ("Name", LakeType::Varchar),
            ("extra", LakeType::Double)
        ]
    );
    assert_eq!(tables_in(&conn, "_hl_s").len(), 3);
}

#[test]
fn tables_lists_the_source_tables_of_a_source() {
    let l = test_lake();
    let conn = l.conn();
    let cat = Catalog::new(&conn);
    assert!(cat.tables("s").unwrap().is_empty());
    let names = [
        "orders",
        "orders_changes",
        "orders_changes_",
        "Orders_Changes__",
    ];
    for name in names {
        let t = table(name, &[("id", "INTEGER")], &["id"]);
        cat.ensure_table("s", &t, &ty_by_decl(&t)).unwrap();
    }
    let other = table("elsewhere", &[("id", "INTEGER")], &["id"]);
    cat.ensure_table("other", &other, &ty_by_decl(&other))
        .unwrap();
    let mut want: Vec<String> = names.iter().map(|n| (*n).to_owned()).collect();
    want.sort();
    assert_eq!(cat.tables("s").unwrap(), want);
}

#[test]
fn an_older_lake_gets_the_offsets_locator_and_batch_columns() {
    let l = test_lake();
    let conn = l.conn();
    conn.execute_batch(
        "CREATE SCHEMA lake._herdlake;
         CREATE TABLE lake._herdlake.offsets (source VARCHAR, db VARCHAR, seq BIGINT, nonce VARCHAR);
         INSERT INTO lake._herdlake.offsets VALUES ('s', 'd', 7, 'n');",
    )
    .unwrap();
    let cat = Catalog::new(&conn);
    cat.ensure_internal().unwrap();
    // Twice: the second call finds the column and changes nothing.
    cat.ensure_internal().unwrap();
    let got: (i64, String, Option<String>, Option<i64>) = conn
        .query_row(
            "SELECT seq, nonce, locator, batch FROM lake._herdlake.offsets WHERE db = 'd'",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )
        .unwrap();
    assert_eq!(got, (7, "n".to_owned(), None, None));
}
