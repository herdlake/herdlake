//! Bridges the trigger generator to other languages.
//!
//! `emit_sql queries` prints the catalog queries. `emit_sql` reads
//! `{"rows": {name: [[..]]}, "max_rows": n?}` on stdin and prints the SQL.

use std::io::Read;

use herdlake_core::{
    CaptureLimits, ColumnRow, IndexColumnRow, IndexRow, ObjectRow, SchemaRows, install_sql,
    parse_schema, schema, uninstall_sql,
};
use serde::de::DeserializeOwned;
use serde_json::{Value, json};

fn rows<T: DeserializeOwned>(input: &Value, name: &str) -> Vec<T> {
    serde_json::from_value(input["rows"][name].clone()).expect(name)
}

fn main() {
    if std::env::args().nth(1).as_deref() == Some("queries") {
        let queries = json!({
            "objects": schema::OBJECTS_SQL,
            "columns": schema::COLUMNS_SQL,
            "indexes": schema::INDEXES_SQL,
            "index_columns": schema::INDEX_COLUMNS_SQL,
        });
        println!("{queries}");
        return;
    }
    let mut text = String::new();
    std::io::stdin().read_to_string(&mut text).expect("stdin");
    let input: Value = serde_json::from_str(&text).expect("JSON input");
    let report = parse_schema(&SchemaRows {
        objects: rows::<ObjectRow>(&input, "objects"),
        columns: rows::<ColumnRow>(&input, "columns"),
        indexes: rows::<IndexRow>(&input, "indexes"),
        index_columns: rows::<IndexColumnRow>(&input, "index_columns"),
    });
    let mut limits = CaptureLimits::default();
    if let Some(n) = input["max_rows"].as_u64() {
        limits.max_rows = n;
    }
    let out = json!({
        "install": install_sql(&report, &limits),
        "uninstall": uninstall_sql(&report),
        "tables": report.tables,
    });
    println!("{out}");
}
