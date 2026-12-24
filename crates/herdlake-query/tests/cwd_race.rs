//! The check and the query must see the same views: a view dropped by a
//! concurrent rebuild after the check would leave its name to a
//! replacement scan. Its own test binary, because it changes the
//! directory of the process.

mod common;

use std::sync::Arc;

use common::*;
use herdlake_query::QueryError;

#[test]
fn a_view_dropped_after_the_check_is_not_read_as_a_file() {
    let lake = test_lake();
    layouts(
        &lake.conn(),
        &[
            table("csv", &[("id", "INTEGER")], &["id"]),
            table("orders", &[("id", "INTEGER")], &["id"]),
        ],
    );
    std::fs::write(lake.data_dir().join("src.csv"), "k\n7\n").unwrap();
    let engine = Arc::new(engine(&lake, &query_cfg(), Arc::new(Pending::default())));
    std::env::set_current_dir(lake.data_dir()).unwrap();
    assert_eq!(
        rows(&engine, "SELECT count(*) FROM src.csv"),
        vec![vec!["0".to_owned()]]
    );

    // After this query's refresh and before its transaction: the table
    // leaves the lake and another query rebuilds the views.
    let (inner, cfg) = (engine.clone(), lake.cfg.clone());
    engine.before_next_begin(move || {
        let conn = herdlake_lake::open_lake(&cfg, herdlake_lake::Role::Commit).unwrap();
        conn.execute_batch("DROP TABLE lake.src.csv").unwrap();
        run(&inner, "SELECT count(*) FROM src.orders").unwrap();
    });
    match run(&engine, "SELECT * FROM src.csv") {
        Err(QueryError::Rejected(m)) => assert!(m.contains("no such table"), "{m}"),
        other => panic!("{:?}", other.map(|r| text(&r))),
    }
}
