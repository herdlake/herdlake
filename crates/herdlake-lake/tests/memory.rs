//! DuckLake keeps per-snapshot metadata (table stats, schema, row counts)
//! in DuckDB's object cache, so every commit adds entries. The cache is an
//! LRU that DuckDB evicts once the instance reaches `memory_limit`: the
//! memory of a long-running connection grows up to that limit and stays
//! there. This test pins that bound, which serve's memory relies on.

mod common;
use common::*;
use duckdb::Connection;

fn object_cache(conn: &Connection) -> i64 {
    herdlake_lake::duckdb_memory(conn)
        .unwrap()
        .iter()
        .filter(|(tag, _)| tag == "OBJECT_CACHE")
        .map(|(_, b)| *b)
        .sum()
}

#[test]
fn the_ducklake_metadata_cache_stays_within_the_memory_limit() {
    const LIMIT: i64 = 16 << 20;
    let lake = test_lake();
    let conn = lake.conn();
    // Wide rows make each commit's cached stats large, so few commits
    // would pass the limit without eviction.
    let cols: Vec<String> = (0..60).map(|i| format!("c{i} VARCHAR")).collect();
    let vals: Vec<String> = (0..60).map(|i| format!("'v{i}'")).collect();
    conn.execute_batch(&format!(
        "SET memory_limit = '16MB'; CREATE SCHEMA lake.s; CREATE TABLE lake.s.t (id BIGINT, {});",
        cols.join(", ")
    ))
    .unwrap();
    let mut after_100 = 0;
    for i in 0..1200 {
        conn.execute_batch(&format!(
            "INSERT INTO lake.s.t VALUES ({i}, {})",
            vals.join(", ")
        ))
        .unwrap();
        if i == 99 {
            after_100 = object_cache(&conn);
        }
    }
    let end = object_cache(&conn);
    // Without eviction 1200 commits hold 12 times what 100 hold.
    assert!(after_100 > 0, "commits cache metadata");
    assert!(
        12 * after_100 > LIMIT,
        "the test must outgrow the limit: {after_100} bytes per 100 commits"
    );
    assert!(end <= LIMIT, "object cache {end} bytes, limit {LIMIT}");
    let total: i64 = herdlake_lake::duckdb_memory(&conn)
        .unwrap()
        .iter()
        .map(|(_, b)| b)
        .sum();
    assert!(total <= LIMIT, "DuckDB holds {total} bytes, limit {LIMIT}");
}

fn total(conn: &Connection) -> i64 {
    herdlake_lake::duckdb_memory(conn)
        .unwrap()
        .iter()
        .map(|(_, b)| *b)
        .sum()
}

/// A trim drops the statistics DuckLake cached for the old snapshots and
/// sets the configured limit again. It waits while the instance holds
/// anything besides caches, which a lower limit would spill instead.
#[test]
fn a_cache_trim_frees_the_statistics_of_old_snapshots() {
    let lake = test_lake();
    let conn = lake.conn();
    let tables = 20;
    let cols: Vec<String> = (0..12).map(|i| format!("c{i} VARCHAR")).collect();
    conn.execute_batch("CREATE SCHEMA lake.s;").unwrap();
    for t in 0..tables {
        conn.execute_batch(&format!(
            "CREATE TABLE lake.s.t{t} (id BIGINT, {});",
            cols.join(", ")
        ))
        .unwrap();
    }
    // An in-memory table of the instance, like the commit path's stages.
    conn.execute_batch(
        "CREATE TABLE memory.main.stage AS SELECT range AS i, repeat('x', 100) AS v FROM range(200000);",
    )
    .unwrap();
    let o = herdlake_lake::trim_caches(&conn, "1GB").unwrap();
    assert!(
        !o.trimmed && o.freed == 0,
        "nothing worth a trim yet: {o:?}"
    );
    let vals: Vec<String> = (0..12).map(|j| format!("'v{j}'")).collect();
    for i in 0..400 {
        let mut sql = String::from("BEGIN;");
        for t in 0..tables {
            sql += &format!("INSERT INTO lake.s.t{t} VALUES ({i}, {});", vals.join(", "));
        }
        sql += "COMMIT;";
        conn.execute_batch(&sql).unwrap();
    }
    let cached = object_cache(&conn);
    assert!(cached > 20 << 20, "400 snapshots cache {cached} bytes");
    let o = herdlake_lake::trim_caches(&conn, "1GB").unwrap();
    assert!(!o.trimmed, "no trim while a table is in memory: {o:?}");
    assert!(
        o.held.iter().any(|(tag, _)| tag == "IN_MEMORY_TABLE"),
        "the skip names what the instance holds: {o:?}"
    );
    assert_eq!(object_cache(&conn), cached);
    let rows: i64 = conn
        .query_row("SELECT count(*) FROM memory.main.stage", [], |r| r.get(0))
        .unwrap();
    assert_eq!(rows, 200000);
    conn.execute_batch("DROP TABLE memory.main.stage;").unwrap();
    let before = total(&conn);
    let o = herdlake_lake::trim_caches(&conn, "1GB").unwrap();
    assert!(o.trimmed && !o.restored && o.held.is_empty(), "{o:?}");
    let freed = o.freed;
    let after = total(&conn);
    assert!(
        object_cache(&conn) <= 16 << 20,
        "cache after the trim: {} bytes, before {cached}",
        object_cache(&conn)
    );
    assert!(
        freed as i64 >= cached - (16 << 20) && after <= before - (cached - (16 << 20)),
        "freed {freed}: total {before} -> {after}, cache was {cached}"
    );
    let limit: String = conn
        .query_row("SELECT current_setting('memory_limit')", [], |r| r.get(0))
        .unwrap();
    assert_eq!(limit, "953.6 MiB", "the limit is set again");
    // The lake still reads and commits after the trim.
    conn.execute_batch(&format!(
        "INSERT INTO lake.s.t0 VALUES (-1, {});",
        vals.join(", ")
    ))
    .unwrap();
    let n: i64 = conn
        .query_row("SELECT count(*) FROM lake.s.t0", [], |r| r.get(0))
        .unwrap();
    assert_eq!(n, 401);
}

/// A limit left low (a restore that failed after an earlier trim) is set
/// back by the next trim call, even when that call skips the trim itself.
#[test]
fn a_limit_left_low_is_set_back_by_the_next_trim() {
    let lake = test_lake();
    let conn = lake.conn();
    conn.execute_batch("SET memory_limit = '16MB';").unwrap();
    let o = herdlake_lake::trim_caches(&conn, "1GB").unwrap();
    assert!(o.restored && !o.trimmed, "{o:?}");
    let limit: String = conn
        .query_row("SELECT current_setting('memory_limit')", [], |r| r.get(0))
        .unwrap();
    assert_eq!(limit, "953.6 MiB");
    let o = herdlake_lake::trim_caches(&conn, "1GB").unwrap();
    assert!(!o.restored, "nothing to restore the second time: {o:?}");
}
