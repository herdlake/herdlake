//! DuckDB matches identifiers ignoring ASCII case only. A name that equals
//! a view only under Unicode case folding is not bound to the view and
//! falls through to a replacement scan, so the check must not accept it.
//! Its own test binary, because it changes the directory of the process.

mod common;

use std::sync::Arc;

use common::*;
use herdlake_query::QueryError;

#[test]
fn names_equal_only_under_unicode_case_folding_are_refused() {
    let lake = test_lake();
    let conn = lake.conn();
    layouts_in(
        &conn,
        "DATÄ",
        &[table("csv", &[("id", "INTEGER")], &["id"])],
    );
    // U+212A KELVIN SIGN folds to "k" in Unicode, not in ASCII.
    layouts(
        &conn,
        &[table("duc\u{212A}db", &[("id", "INTEGER")], &["id"])],
    );
    std::fs::write(lake.data_dir().join("datä.csv"), "k,v\n1,2\n").unwrap();
    std::fs::write(lake.data_dir().join("src.duckdb"), "not a database").unwrap();
    let engine = engine(&lake, &query_cfg(), Arc::new(Pending::default()));
    std::env::set_current_dir(lake.data_dir()).unwrap();
    for sql in [
        "FROM \"datä\".csv",
        "FROM memory.\"datä\".csv",
        "FROM src.duckdb",
    ] {
        match run(&engine, sql) {
            Err(QueryError::Rejected(_)) => {}
            other => panic!("{sql}: {:?}", other.map(|r| text(&r))),
        }
    }
    // The real names, and their ASCII case variants, are views.
    for sql in [
        "SELECT count(*) FROM \"DATÄ\".csv",
        "SELECT count(*) FROM \"datÄ\".CSV",
        "SELECT count(*) FROM src.\"duc\u{212A}db\"",
        "SELECT count(*) FROM SRC.\"DUC\u{212A}DB\"",
    ] {
        assert_eq!(rows(&engine, sql), vec![vec!["0".to_owned()]], "{sql}");
    }
}
