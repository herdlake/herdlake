//! Defense in depth behind the statement check, for relative file names
//! that reach DuckDB anyway. DuckDB 2.0.1 resolves a relative name without
//! glob characters against the working directory of the process, and
//! checks the resolved path against allowed_directories; `file_search_path`
//! only replaces the working directory as the root of glob patterns (and
//! is a fallback for plain names not found there). So the engine sets the
//! search path to an empty directory of its own, and refuses to open while
//! the working directory is inside the data path. Its own test binary,
//! because it changes the directory of the process.

mod common;

use std::sync::Arc;

use common::*;
use herdlake_query::QueryEngine;

/// Rows `sql` returns on `conn`, or its error.
fn read(conn: &duckdb::Connection, sql: &str) -> Result<usize, String> {
    conn.prepare(sql)
        .and_then(|mut st| st.query_map([], |_| Ok(())).map(|r| r.count()))
        .map_err(|e| e.to_string())
}

#[test]
fn relative_names_cannot_reach_lake_files() {
    let lake = test_lake();
    layouts(
        &lake.conn(),
        &[table("orders", &[("id", "INTEGER")], &["id"])],
    );
    std::fs::write(lake.data_dir().join("bait.csv"), "k,v\n1,2\n").unwrap();
    std::fs::create_dir_all(lake.data_dir().join("sub")).unwrap();
    std::fs::write(lake.data_dir().join("sub/bait.csv"), "k,v\n1,2\n").unwrap();
    let start = std::env::current_dir().unwrap();

    // Glob patterns start in the engine's empty search directory, not in
    // the working directory, on every connection of the instance.
    let engine = engine(&lake, &query_cfg(), Arc::new(Pending::default()));
    std::env::set_current_dir(lake.data_dir()).unwrap();
    let conn = engine.unchecked_connection().unwrap();
    let absolute = lake.data_dir().join("bait.csv");
    assert_eq!(
        read(&conn, &format!("SELECT * FROM '{}'", absolute.display())),
        Ok(1),
        "the absolute path is inside allowed_directories"
    );
    for sql in [
        "SELECT * FROM 'b*.csv'",
        "SELECT * FROM '*/bait.csv'",
        "SELECT * FROM 'sub/*.csv'",
        "SELECT * FROM '**/*.csv'",
        "SELECT * FROM read_csv('*.csv')",
        "SELECT * FROM read_text('bait.cs?')",
        "SELECT * FROM glob('*')",
        "SELECT * FROM glob('**')",
    ] {
        match read(&conn, sql) {
            Err(_) | Ok(0) => {}
            Ok(n) => panic!("{sql}: read {n} rows through a relative glob"),
        }
    }
    drop(conn);
    drop(engine);

    // A plain relative name resolves against the working directory, so
    // the engine does not open there, nor below it.
    for dir in [lake.data_dir().to_owned(), lake.data_dir().join("sub")] {
        std::env::set_current_dir(&dir).unwrap();
        let opened = QueryEngine::open(&lake.cfg, &query_cfg(), Arc::new(Pending::default()));
        match opened {
            Err(e) => assert!(
                format!("{e:#}").contains("working directory"),
                "{}: {e:#}",
                dir.display()
            ),
            Ok(_) => panic!("the engine opened in {}", dir.display()),
        }
    }
    std::env::set_current_dir(&start).unwrap();
    assert!(
        QueryEngine::open(&lake.cfg, &query_cfg(), Arc::new(Pending::default())).is_ok(),
        "the engine opens outside the data path"
    );
}
