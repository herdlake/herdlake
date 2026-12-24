//! A two-part name that spells a file (`inside.csv`) must not reach
//! DuckDB's replacement scan, which reads it relative to the working
//! directory. Its own test binary, because it changes the directory of
//! the process.

mod common;

use std::sync::Arc;

use common::*;
use herdlake_query::QueryError;

#[test]
fn file_names_relative_to_the_data_path_are_refused() {
    let lake = test_lake();
    layouts(
        &lake.conn(),
        &[table("orders", &[("id", "INTEGER")], &["id"])],
    );
    std::fs::write(lake.data_dir().join("inside.csv"), "k,v\n1,2\n").unwrap();
    // `src.geojson` is the file `src.geojson` to a replacement scan.
    std::fs::write(lake.data_dir().join("src.geojson"), "42").unwrap();
    let engine = engine(&lake, &query_cfg(), Arc::new(Pending::default()));
    std::env::set_current_dir(lake.data_dir()).unwrap();
    for sql in [
        "FROM inside.csv",
        "SELECT * FROM inside.csv",
        "FROM memory.inside.csv",
        "FROM \"inside.csv\"",
        "FROM 'inside.csv'",
        "FROM inside.\"csv\"",
        "FROM src.geojson",
        "SELECT * FROM memory.src.geojson",
    ] {
        match run(&engine, sql) {
            Err(QueryError::Rejected(_)) => {}
            other => panic!("{sql}: {:?}", other.map(|r| text(&r))),
        }
    }
}
