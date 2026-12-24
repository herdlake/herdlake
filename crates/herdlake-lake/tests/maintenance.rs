mod common;
use common::*;
use duckdb::Connection;
use herdlake_core::LakeType;
use herdlake_core::config::MaintenanceSection;
use herdlake_lake::{Catalog, Maintenance, TableLayout};

fn settings() -> MaintenanceSection {
    MaintenanceSection {
        flush_rows: 1000,
        rewrite_delete_ratio: 0.1,
        max_files_per_bucket: 3,
        partition_rows: 1_000_000,
        buckets: 4,
        maintenance_interval_s: 10,
        snapshot_retention_s: 3600,
        changes_retention_days: None,
        cache_trim_interval_s: 300,
        ..MaintenanceSection::default()
    }
}

fn orders(conn: &Connection, name: &str) -> TableLayout {
    let t = table(name, &[("id", "INTEGER"), ("v", "TEXT")], &["id"]);
    Catalog::new(conn)
        .ensure_table("shop", &t, &|c| {
            if c == "id" {
                LakeType::BigInt
            } else {
                LakeType::Varchar
            }
        })
        .unwrap()
}

/// Inserts rows `from..to` into the state table, spread over 8 tenants.
fn insert(conn: &Connection, lay: &TableLayout, from: i64, to: i64) {
    conn.execute_batch(&format!(
        "INSERT INTO {} (_hl_tenant, _hl_db, _hl_pk, id, v, _hl_seq) \
         SELECT 't' || (i % 8), 'db' || (i % 8), i::VARCHAR, i, 'v' || i, 1 FROM range({from}, {to}) r(i)",
        lay.lake
    ))
    .unwrap();
}

/// Appends `n` change log rows dated today.
fn log_rows(conn: &Connection, lay: &TableLayout, n: i64) {
    conn.execute_batch(&format!(
        "INSERT INTO {} (_hl_tenant, _hl_db, _hl_seq, _hl_batch, op, pk, ts) \
         SELECT 't' || (i % 8), 'db' || (i % 8), i, 1, 'u', i::VARCHAR, now()::TIMESTAMP FROM range({n}) r(i)",
        lay.log
    ))
    .unwrap();
}

/// Every row of the state table, in key order.
fn rows(conn: &Connection, lay: &TableLayout) -> Vec<(String, i64, String)> {
    let mut stmt = conn
        .prepare(&format!(
            "SELECT _hl_tenant, id, v FROM {} ORDER BY id",
            lay.lake
        ))
        .unwrap();
    stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

/// Reads the DuckLake catalog directly, independent of the code under test.
struct Cat(postgres::Client);

impl Cat {
    fn new(l: &TestLake) -> Self {
        Self(postgres::Client::connect(&l.db.url, postgres::NoTls).unwrap())
    }

    fn id(&mut self, schema: &str, table: &str) -> i64 {
        self.0
            .query_one(
                "SELECT t.table_id FROM ducklake_table t JOIN ducklake_schema s USING (schema_id) \
                 WHERE s.schema_name = $1 AND t.table_name = $2 AND t.end_snapshot IS NULL AND s.end_snapshot IS NULL",
                &[&schema, &table],
            )
            .unwrap()
            .get(0)
    }

    /// Rows stored in PostgreSQL: inlined data (live and dead) and inlined
    /// deletes.
    fn inlined(&mut self, schema: &str, table: &str) -> i64 {
        let id = self.id(schema, table);
        let mut names: Vec<String> = self
            .0
            .query(
                "SELECT table_name::text FROM ducklake_inlined_data_tables WHERE table_id = $1",
                &[&id],
            )
            .unwrap()
            .iter()
            .map(|r| r.get(0))
            .collect();
        let delete = format!("ducklake_inlined_delete_{id}");
        let has_delete: bool = self
            .0
            .query_one("SELECT to_regclass($1) IS NOT NULL", &[&delete])
            .unwrap()
            .get(0);
        if has_delete {
            names.push(delete);
        }
        names
            .iter()
            .map(|n| {
                self.0
                    .query_one(&format!("SELECT count(*) FROM {n}"), &[])
                    .unwrap()
                    .get::<_, i64>(0)
            })
            .sum()
    }

    fn files(&mut self, schema: &str, table: &str) -> i64 {
        let id = self.id(schema, table);
        self.0
            .query_one(
                "SELECT count(*) FROM ducklake_data_file WHERE table_id = $1 AND end_snapshot IS NULL",
                &[&id],
            )
            .unwrap()
            .get(0)
    }

    fn delete_files(&mut self, schema: &str, table: &str) -> i64 {
        let id = self.id(schema, table);
        self.0
            .query_one(
                "SELECT count(*) FROM ducklake_delete_file WHERE table_id = $1 AND end_snapshot IS NULL",
                &[&id],
            )
            .unwrap()
            .get(0)
    }

    /// The most live data files any one partition of the table holds.
    fn max_files_per_partition(&mut self, schema: &str, table: &str) -> i64 {
        let id = self.id(schema, table);
        self.0
            .query_one(
                "SELECT coalesce(max(n), 0) FROM (
                   SELECT count(*) AS n FROM ducklake_data_file f
                   WHERE f.table_id = $1 AND f.end_snapshot IS NULL
                   GROUP BY (SELECT string_agg(v.partition_key_index || '=' || v.partition_value, '/' ORDER BY v.partition_key_index)
                             FROM ducklake_file_partition_value v WHERE v.data_file_id = f.data_file_id)) x",
                &[&id],
            )
            .unwrap()
            .get(0)
    }

    /// The live partition transforms of the table, in key order.
    fn partitioning(&mut self, schema: &str, table: &str) -> Vec<String> {
        let id = self.id(schema, table);
        self.0
            .query(
                "SELECT c.column_name || ':' || p.transform FROM ducklake_partition_column p
                 JOIN ducklake_partition_info i USING (partition_id, table_id)
                 JOIN ducklake_column c ON c.table_id = p.table_id AND c.column_id = p.column_id AND c.end_snapshot IS NULL
                 WHERE p.table_id = $1 AND i.end_snapshot IS NULL ORDER BY p.partition_key_index",
                &[&id],
            )
            .unwrap()
            .iter()
            .map(|r| r.get(0))
            .collect()
    }

    fn snapshots(&mut self) -> i64 {
        self.0
            .query_one("SELECT count(*) FROM ducklake_snapshot", &[])
            .unwrap()
            .get(0)
    }

    /// File names (without directories) of every live data and delete file.
    fn live_file_names(&mut self) -> std::collections::BTreeSet<String> {
        self.0
            .query(
                "SELECT path FROM ducklake_data_file WHERE end_snapshot IS NULL
                 UNION ALL SELECT path FROM ducklake_delete_file WHERE end_snapshot IS NULL",
                &[],
            )
            .unwrap()
            .iter()
            .map(|r| {
                let p: String = r.get(0);
                p.rsplit('/').next().unwrap().to_owned()
            })
            .collect()
    }
}

fn parquet_on_disk(dir: &std::path::Path) -> std::collections::BTreeSet<String> {
    let mut out = std::collections::BTreeSet::new();
    let mut stack = vec![dir.to_path_buf()];
    while let Some(d) = stack.pop() {
        for e in std::fs::read_dir(&d).unwrap() {
            let p = e.unwrap().path();
            if p.is_dir() {
                stack.push(p);
            } else if p.extension().is_some_and(|x| x == "parquet") {
                out.insert(p.file_name().unwrap().to_string_lossy().into_owned());
            }
        }
    }
    out
}

fn key(t: &str) -> Vec<(String, String)> {
    vec![("shop".to_owned(), t.to_owned())]
}

#[test]
fn tables_are_flushed_at_the_threshold_only() {
    let l = test_lake();
    let conn = l.conn();
    Catalog::new(&conn).ensure_internal().unwrap();
    let small = orders(&conn, "small");
    let full = orders(&conn, "full");
    insert(&conn, &small, 0, 999);
    insert(&conn, &full, 0, 1000);
    // Internal tables stay inlined whatever their size.
    conn.execute_batch(
        "INSERT INTO lake._herdlake.offsets SELECT 's', 'db' || i, i, NULL, NULL, NULL FROM range(5000) r(i)",
    )
    .unwrap();
    let m = Maintenance::new(&l.cfg, &settings()).unwrap();
    let mut tables = key("small");
    tables.extend(key("full"));
    tables.push(("_herdlake".to_owned(), "offsets".to_owned()));
    let report = m.run_once(&tables).unwrap();
    assert_eq!(report.flushed, ["shop.full"]);
    assert!(report.ms > 0.0);
    let mut cat = Cat::new(&l);
    assert_eq!(cat.inlined("shop", "small"), 999);
    assert_eq!(cat.files("shop", "small"), 0);
    assert_eq!(cat.inlined("shop", "full"), 0);
    assert!(cat.files("shop", "full") > 0);
    assert_eq!(cat.inlined("_herdlake", "offsets"), 5000);
    assert_eq!(cat.files("_herdlake", "offsets"), 0);
    assert_eq!(rows(&conn, &full).len(), 1000);

    // One more row reaches the threshold.
    insert(&conn, &small, 999, 1000);
    let report = m.run_once(&key("small")).unwrap();
    assert_eq!(report.flushed, ["shop.small"]);
    assert_eq!(cat.inlined("shop", "small"), 0);
}

#[test]
fn files_with_many_deleted_rows_are_rewritten() {
    let l = test_lake();
    let conn = l.conn();
    let lay = orders(&conn, "orders");
    insert(&conn, &lay, 0, 3000);
    let m = Maintenance::new(&l.cfg, &settings()).unwrap();
    assert_eq!(m.run_once(&key("orders")).unwrap().flushed, ["shop.orders"]);
    let mut cat = Cat::new(&l);
    assert_eq!(cat.delete_files("shop", "orders"), 0);

    // 20% of the flushed rows are deleted (kept inline), plus new rows:
    // together they reach the flush threshold.
    conn.execute_batch(&format!("DELETE FROM {} WHERE id % 5 = 0", lay.lake))
        .unwrap();
    insert(&conn, &lay, 3000, 3500);
    let before = rows(&conn, &lay);
    let report = m.run_once(&key("orders")).unwrap();
    assert_eq!(report.flushed, ["shop.orders"]);
    assert!(
        report
            .rewritten
            .contains(&("shop.orders".to_owned(), false)),
        "{report:?}"
    );
    assert_eq!(cat.delete_files("shop", "orders"), 0);
    assert_eq!(rows(&conn, &lay), before);
}

#[test]
fn file_count_per_bucket_stays_bounded_over_many_rounds() {
    let l = test_lake();
    let conn = l.conn();
    let lay = orders(&conn, "orders");
    conn.execute_batch(&format!(
        "ALTER TABLE {} SET PARTITIONED BY (bucket(4, _hl_tenant))",
        lay.lake
    ))
    .unwrap();
    let cfg = MaintenanceSection {
        flush_rows: 200,
        ..settings()
    };
    let m = Maintenance::new(&l.cfg, &cfg).unwrap();
    let mut cat = Cat::new(&l);
    let mut next = 0i64;
    let mut worst = 0;
    let mut full = 0;
    for round in 0..50i64 {
        // 200 changes: 120 new rows and 80 updates of existing ones.
        insert(&conn, &lay, next, next + 120);
        next += 120;
        if next > 120 {
            conn.execute_batch(&format!(
                "UPDATE {} SET v = 'r{round}' WHERE id IN (SELECT id FROM {} ORDER BY hash(id + {round}) LIMIT 80)",
                lay.lake, lay.lake
            ))
            .unwrap();
        }
        let report = m.run_once(&key("orders")).unwrap();
        assert!(report.errors.is_empty(), "{report:?}");
        full += report.rewritten.iter().filter(|(_, whole)| *whole).count();
        worst = worst.max(cat.max_files_per_partition("shop", "orders"));
        assert!(
            worst <= 2 * cfg.max_files_per_bucket as i64,
            "round {round}: {worst} files in one bucket"
        );
    }
    assert!(full > 0, "the bound was never enforced by a full rewrite");
    assert_eq!(rows(&conn, &lay).len() as i64, next);
}

#[test]
fn a_large_table_becomes_partitioned_and_a_small_one_does_not() {
    let l = test_lake();
    let conn = l.conn();
    let big = orders(&conn, "big");
    let small = orders(&conn, "small");
    insert(&conn, &big, 0, 3000);
    log_rows(&conn, &big, 3000);
    insert(&conn, &small, 0, 500);
    log_rows(&conn, &small, 500);
    let cfg = MaintenanceSection {
        partition_rows: 2000,
        ..settings()
    };
    let m = Maintenance::new(&l.cfg, &cfg).unwrap();
    let mut tables = key("big");
    tables.extend(key("small"));
    let mut report = m.run_once(&tables).unwrap();
    report.partitioned.sort();
    assert_eq!(report.partitioned, ["shop.big", "shop.big_changes"]);
    let mut cat = Cat::new(&l);
    assert_eq!(cat.partitioning("shop", "big"), ["_hl_tenant:bucket(4)"]);
    assert_eq!(
        cat.partitioning("shop", "big_changes"),
        ["_hl_tenant:bucket(4)", "ts:day"]
    );
    assert!(cat.partitioning("shop", "small").is_empty());
    assert!(cat.partitioning("shop", "small_changes").is_empty());

    // Partitioned once only; new data lands in partitioned files.
    insert(&conn, &big, 3000, 4000);
    let report = m.run_once(&tables).unwrap();
    assert!(report.partitioned.is_empty(), "{report:?}");
    assert!(cat.max_files_per_partition("shop", "big") >= 1);
    assert_eq!(rows(&conn, &big).len(), 4000);
}

#[test]
fn expired_snapshots_and_their_files_are_removed() {
    let l = test_lake();
    let conn = l.conn();
    let lay = orders(&conn, "orders");
    insert(&conn, &lay, 0, 2000);
    let cfg = MaintenanceSection {
        snapshot_retention_s: 0,
        ..settings()
    };
    // A first maintenance that keeps snapshots writes the first files.
    let keep = Maintenance::new(&l.cfg, &settings()).unwrap();
    keep.run_once(&key("orders")).unwrap();
    conn.execute_batch(&format!("DELETE FROM {} WHERE id < 800", lay.lake))
        .unwrap();
    insert(&conn, &lay, 2000, 2500);
    keep.run_once(&key("orders")).unwrap();
    let mut cat = Cat::new(&l);
    assert!(cat.snapshots() > 1);
    let before = rows(&conn, &lay);
    assert!(parquet_on_disk(l.dir.path()).len() > cat.live_file_names().len());

    let m = Maintenance::new(&l.cfg, &cfg).unwrap();
    let report = m.run_once(&key("orders")).unwrap();
    assert!(report.errors.is_empty(), "{report:?}");
    assert_eq!(cat.snapshots(), 1);
    assert_eq!(parquet_on_disk(l.dir.path()), cat.live_file_names());
    assert_eq!(rows(&conn, &lay), before);
}

/// Inserts `n` rows into a hidden table and deletes them again, as a fold
/// or a swap does: only dead inlined rows remain.
fn dead_rows(conn: &Connection, hidden: &str, n: i64) {
    let gen_col = if hidden.contains("snap$") {
        ", _hl_gen"
    } else {
        ", _hl_batch"
    };
    conn.execute_batch(&format!(
        "INSERT INTO {hidden} (_hl_tenant, _hl_db, _hl_seq, _hl_pk, id{gen_col}) \
         SELECT 't', 'db', i, i::VARCHAR, i, 1 FROM range({n}) r(i); DELETE FROM {hidden};"
    ))
    .unwrap();
}

fn set_segment(conn: &Connection, active: i64) {
    conn.execute_batch(&format!(
        "DELETE FROM lake._herdlake.state WHERE k = 'segment';
         INSERT INTO lake._herdlake.state VALUES ('segment', {active});"
    ))
    .unwrap();
}

#[test]
fn dead_segment_rows_are_purged_from_the_catalog() {
    let l = test_lake();
    let conn = l.conn();
    Catalog::new(&conn).ensure_internal().unwrap();
    let lay = orders(&conn, "orders");
    for seg in &lay.segments {
        dead_rows(&conn, seg, 1200);
    }
    // Commits go to segment 1: only segment 0 may be purged.
    set_segment(&conn, 1);
    let m = Maintenance::new(&l.cfg, &settings()).unwrap();
    let report = m.run_once(&key("orders")).unwrap();
    assert_eq!(report.flushed, ["_hl_shop.seg0$orders"]);
    let mut cat = Cat::new(&l);
    assert_eq!(cat.inlined("_hl_shop", "seg0$orders"), 0);
    assert_eq!(cat.files("_hl_shop", "seg0$orders"), 0);
    assert_eq!(cat.inlined("_hl_shop", "seg1$orders"), 1200);
    assert!(cat.partitioning("_hl_shop", "seg1$orders").is_empty());

    // Without a stored segment the committer starts on segment 0.
    conn.execute_batch("DELETE FROM lake._herdlake.state WHERE k = 'segment'")
        .unwrap();
    dead_rows(&conn, &lay.segments[0], 1200);
    let report = m.run_once(&key("orders")).unwrap();
    assert_eq!(report.flushed, ["_hl_shop.seg1$orders"]);
    assert_eq!(cat.inlined("_hl_shop", "seg0$orders"), 1200);
    assert_eq!(cat.inlined("_hl_shop", "seg1$orders"), 0);
}

/// The commit thread switches segments in memory at every seal and stores
/// the switch only with its next commit, so the caller's in-memory active
/// segment wins over the stored one.
#[test]
fn the_active_segment_given_by_the_caller_wins_over_the_stored_one() {
    let l = test_lake();
    let conn = l.conn();
    Catalog::new(&conn).ensure_internal().unwrap();
    let lay = orders(&conn, "orders");
    for seg in &lay.segments {
        dead_rows(&conn, seg, 1200);
    }
    // The state lags: it still names segment 1, commits now go to 0.
    set_segment(&conn, 1);
    let m = Maintenance::new(&l.cfg, &settings()).unwrap();
    let report = m.run_once_with(&key("orders"), Some(0)).unwrap();
    assert_eq!(report.flushed, ["_hl_shop.seg1$orders"]);
    let mut cat = Cat::new(&l);
    assert_eq!(cat.inlined("_hl_shop", "seg0$orders"), 1200);
    assert_eq!(cat.inlined("_hl_shop", "seg1$orders"), 0);
}

#[test]
fn the_snapshot_stage_is_purged_only_without_an_unfinished_snapshot() {
    let l = test_lake();
    let conn = l.conn();
    Catalog::new(&conn).ensure_internal().unwrap();
    let lay = orders(&conn, "orders");
    dead_rows(&conn, &lay.snap, 1200);
    let m = Maintenance::new(&l.cfg, &settings()).unwrap();
    let mut cat = Cat::new(&l);
    for status in ["requested", "running", "done"] {
        conn.execute_batch(&format!(
            "DELETE FROM lake._herdlake.snapshots;
             INSERT INTO lake._herdlake.snapshots VALUES ('shop', 'db', 1, NULL, 0, NULL, '{status}');"
        ))
        .unwrap();
        let report = m.run_once(&key("orders")).unwrap();
        assert!(report.flushed.is_empty(), "{status}: {report:?}");
        assert_eq!(cat.inlined("_hl_shop", "snap$orders"), 1200);
    }
    // A snapshot of another source does not hold this one back.
    conn.execute_batch(
        "DELETE FROM lake._herdlake.snapshots;
         INSERT INTO lake._herdlake.snapshots VALUES ('other', 'db', 1, NULL, 0, NULL, 'running');
         INSERT INTO lake._herdlake.snapshots VALUES ('shop', 'db', 1, NULL, 0, NULL, 'finished');",
    )
    .unwrap();
    let report = m.run_once(&key("orders")).unwrap();
    assert_eq!(report.flushed, ["_hl_shop.snap$orders"]);
    assert_eq!(cat.inlined("_hl_shop", "snap$orders"), 0);
    assert_eq!(cat.files("_hl_shop", "snap$orders"), 0);
}

/// A writer commits rows into a segment one by one and folds each into a
/// sink right away (insert, then copy and delete in one transaction),
/// while maintenance purges that very segment as often as it can: the
/// state names the other segment as active, the window right after a seal
/// in which the stored segment lags. Every row whose insert committed must
/// reach the sink exactly once.
#[test]
fn purging_a_segment_never_loses_a_committed_row() {
    let l = test_lake();
    let conn = l.conn();
    Catalog::new(&conn).ensure_internal().unwrap();
    let lay = orders(&conn, "orders");
    set_segment(&conn, 1);
    conn.execute_batch("CREATE TABLE lake.shop.sink (id BIGINT)")
        .unwrap();
    let seg = lay.segments[0].clone();
    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let purger = std::thread::spawn({
        let (cfg, stop) = (l.cfg.clone(), stop.clone());
        move || {
            let m = Maintenance::new(
                &cfg,
                &MaintenanceSection {
                    flush_rows: 1,
                    ..settings()
                },
            )
            .unwrap();
            let (mut purges, mut errors) = (0, Vec::new());
            while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                let r = m.run_once(&key("orders")).unwrap();
                purges += r.flushed.len();
                errors.extend(r.errors);
            }
            (purges, errors)
        }
    });
    let retry = |sql: &str| -> u32 {
        for attempt in 0..200 {
            match conn.execute_batch(sql) {
                Ok(()) => return attempt,
                Err(_) => {
                    let _ = conn.execute_batch("ROLLBACK");
                }
            }
        }
        panic!("gave up on {sql}");
    };
    const N: i64 = 300;
    let mut retried = 0;
    for i in 0..N {
        retried += retry(&format!(
            "INSERT INTO {seg} (_hl_tenant, _hl_db, _hl_seq, _hl_batch, _hl_pk, id) VALUES ('t', 'db', {i}, {i}, '{i}', {i})"
        ));
        retried += retry(&format!(
            "BEGIN; INSERT INTO lake.shop.sink SELECT id FROM {seg}; DELETE FROM {seg}; COMMIT;"
        ));
        // Quiet moments let some purges commit, not only conflict.
        if i % 10 == 0 {
            std::thread::sleep(std::time::Duration::from_millis(30));
        }
    }
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    let (purges, errors) = purger.join().unwrap();
    eprintln!(
        "purges {purges}, purge errors {}, writer retries {retried}; first error: {:?}",
        errors.len(),
        errors.first()
    );
    assert!(purges > 0, "the purge never ran");
    let (count, distinct, low, high): (i64, i64, i64, i64) = conn
        .query_row(
            "SELECT count(*), count(DISTINCT id), min(id), max(id) FROM lake.shop.sink",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )
        .unwrap();
    assert_eq!((count, distinct, low, high), (N, N, 0, N - 1));
    let left: i64 = conn
        .query_row(&format!("SELECT count(*) FROM {seg}"), [], |r| r.get(0))
        .unwrap();
    assert_eq!(left, 0);
}

/// The plan PostgreSQL picks for DuckLake's delete of `ids` row ids in the
/// inlined table `name` (the statement DuckLake sends on commit).
fn inlined_delete_plan(pg: &mut postgres::Client, name: &str, ids: std::ops::Range<i64>) -> String {
    let values: Vec<String> = ids.map(|i| format!("({i})")).collect();
    pg.query(
        &format!(
            "EXPLAIN WITH deleted_row_list(deleted_row_id) AS (VALUES {}) \
             UPDATE \"{name}\" SET _ducklake_end_snapshot = 999999 FROM deleted_row_list \
             WHERE _ducklake_row_id = deleted_row_id AND _ducklake_end_snapshot IS NULL \
             AND _ducklake_begin_snapshot != 999999",
            values.join(", ")
        ),
        &[],
    )
    .unwrap()
    .iter()
    .map(|r| r.get::<_, String>(0))
    .collect::<Vec<_>>()
    .join("\n")
}

#[test]
fn deleting_a_whole_segment_after_an_analyze_keeps_a_hash_join() {
    let lake = test_lake();
    let conn = lake.conn();
    conn.execute_batch("CREATE SCHEMA lake.s; CREATE TABLE lake.s.seg (id BIGINT, v VARCHAR);")
        .unwrap();
    // A segment that folds emptied many times: 320,000 inlined rows, none
    // live (each insert stays under the inlining limit).
    for b in 0..4 {
        conn.execute_batch(&format!(
            "INSERT INTO lake.s.seg SELECT i, 'v' FROM range({}, {}) r(i); DELETE FROM lake.s.seg;",
            b * 80_000,
            (b + 1) * 80_000
        ))
        .unwrap();
    }
    let mut pg = postgres::Client::connect(&lake.db.url, postgres::NoTls).unwrap();
    let name: String = pg
        .query_one(
            "SELECT i.table_name::text FROM ducklake_inlined_data_tables i \
             JOIN ducklake_table t USING (table_id) WHERE t.table_name = 'seg'",
            &[],
        )
        .unwrap()
        .get(0);
    // An autoanalyze right after a fold: no live row in the sample.
    pg.batch_execute(&format!("ANALYZE \"{name}\"")).unwrap();
    conn.execute_batch("INSERT INTO lake.s.seg SELECT i, 'v' FROM range(320000, 326000) r(i);")
        .unwrap();
    let before = inlined_delete_plan(&mut pg, &name, 320_000..326_000);
    assert!(before.contains("Nested Loop"), "{before}");

    let m = Maintenance::new(&lake.cfg, &settings()).unwrap();
    let report = m.run_once(&[]).unwrap();
    assert!(report.errors.is_empty(), "{:?}", report.errors);
    let after = inlined_delete_plan(&mut pg, &name, 320_000..326_000);
    assert!(after.contains("Hash Join"), "{after}");
    // Later analyzes leave the column alone.
    pg.batch_execute(&format!("ANALYZE \"{name}\"")).unwrap();
    let after = inlined_delete_plan(&mut pg, &name, 320_000..326_000);
    assert!(after.contains("Hash Join"), "{after}");
    let tracked: i64 = pg
        .query_one(
            "SELECT count(*) FROM pg_stats WHERE tablename = $1 AND attname = '_ducklake_end_snapshot'",
            &[&name],
        )
        .unwrap()
        .get(0);
    assert_eq!(tracked, 0);
    // Once per table: the next round finds nothing to change.
    assert!(m.run_once(&[]).unwrap().errors.is_empty());
}

#[test]
fn mismatch_rows_are_counted_per_table() {
    let l = test_lake();
    let conn = l.conn();
    Catalog::new(&conn).ensure_internal().unwrap();
    let a = orders(&conn, "a");
    let b = orders(&conn, "b");
    insert(&conn, &a, 0, 10);
    insert(&conn, &b, 0, 5);
    conn.execute_batch(&format!(
        "UPDATE {} SET _hl_mismatch = '{{\"v\":\"x\"}}' WHERE id IN (2, 7)",
        a.lake
    ))
    .unwrap();
    let m = Maintenance::new(&l.cfg, &settings()).unwrap();
    let mut tables = key("a");
    tables.extend(key("b"));
    tables.extend(key("missing"));
    let (counts, errors) = m.mismatch_counts(&tables);
    assert!(errors.is_empty(), "{errors:?}");
    let expected: std::collections::BTreeMap<(String, String), u64> = [
        (("shop".to_owned(), "a".to_owned()), 2),
        (("shop".to_owned(), "b".to_owned()), 0),
    ]
    .into();
    assert_eq!(counts, expected);
}

/// Appends `n` change log rows committed `days_ago` days ago, with seqs
/// from `first`.
fn dated_log_rows(conn: &Connection, lay: &TableLayout, first: i64, n: i64, days_ago: i64) {
    conn.execute_batch(&format!(
        "INSERT INTO {} (_hl_tenant, _hl_db, _hl_seq, _hl_batch, op, pk, ts, _hl_committed_at) \
         SELECT 't' || (i % 8), 'db' || (i % 8), i, 1, 'u', i::VARCHAR, now()::TIMESTAMP, \
           now()::TIMESTAMP - to_days({days_ago}) FROM range({first}, {first} + {n}) r(i)",
        lay.log
    ))
    .unwrap();
}

/// (rows committed more than a day ago, all rows) of the change log.
fn log_ages(conn: &Connection, lay: &TableLayout) -> (i64, i64) {
    conn.query_row(
        &format!(
            "SELECT count(*) FILTER (WHERE _hl_committed_at < now()::TIMESTAMP - to_days(1)), count(*) FROM {}",
            lay.log
        ),
        [],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )
    .unwrap()
}

fn rewrites(conn: &Connection) -> i64 {
    conn.query_row(
        "SELECT coalesce(max(v), 0) FROM lake._herdlake.state WHERE k = 'rewrites'",
        [],
        |r| r.get(0),
    )
    .unwrap()
}

#[test]
fn old_change_rows_are_deleted_once_an_hour() {
    let l = test_lake();
    let conn = l.conn();
    Catalog::new(&conn).ensure_internal().unwrap();
    let lay = orders(&conn, "orders");
    let other = orders(&conn, "other");
    dated_log_rows(&conn, &lay, 0, 50, 2);
    dated_log_rows(&conn, &lay, 50, 30, 0);
    dated_log_rows(&conn, &other, 0, 5, 3);
    let mut cfg = settings();
    cfg.changes_retention_days = Some(1);
    let mut tables = key("orders");
    tables.extend(key("other"));

    let m = Maintenance::new(&l.cfg, &cfg).unwrap();
    let report = m.run_once(&tables).unwrap();
    assert!(report.errors.is_empty(), "{:?}", report.errors);
    assert_eq!(report.retention_deleted, 55);
    assert_eq!(log_ages(&conn, &lay), (0, 30));
    assert_eq!(log_ages(&conn, &other), (0, 0));
    // The state and the Iceberg marker are untouched.
    assert_eq!(rewrites(&conn), 0);

    // Within the hour nothing more goes.
    dated_log_rows(&conn, &lay, 100, 20, 2);
    let report = m.run_once(&tables).unwrap();
    assert_eq!(report.retention_deleted, 0);
    assert_eq!(log_ages(&conn, &lay), (20, 50));

    // Without a retention nothing ever goes.
    let keep = Maintenance::new(&l.cfg, &settings()).unwrap();
    assert_eq!(keep.run_once(&tables).unwrap().retention_deleted, 0);
    assert_eq!(log_ages(&conn, &lay), (20, 50));

    // A shorter interval (debug builds only) runs it again. Only this test
    // sets the variable, and it is read when the maintenance is created.
    // SAFETY: no other test of this binary reads or writes it.
    unsafe { std::env::set_var("HERDLAKE_TEST_RETENTION_INTERVAL_MS", "1") };
    let fast = Maintenance::new(&l.cfg, &cfg).unwrap();
    unsafe { std::env::remove_var("HERDLAKE_TEST_RETENTION_INTERVAL_MS") };
    let report = fast.run_once(&tables).unwrap();
    assert_eq!(report.retention_deleted, 20);
    dated_log_rows(&conn, &lay, 200, 7, 2);
    std::thread::sleep(std::time::Duration::from_millis(5));
    let report = fast.run_once(&tables).unwrap();
    assert!(report.errors.is_empty(), "{:?}", report.errors);
    assert_eq!(report.retention_deleted, 7);
    assert_eq!(log_ages(&conn, &lay), (0, 30));
    std::thread::sleep(std::time::Duration::from_millis(5));
    assert_eq!(fast.run_once(&tables).unwrap().retention_deleted, 0);
    assert_eq!(rewrites(&conn), 0);
}
