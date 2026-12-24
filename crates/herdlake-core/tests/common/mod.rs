//! Shared helpers: load a schema from a real SQLite and run statements the
//! way a source driver would.
#![allow(dead_code)]

use herdlake_core::{
    ColumnRow, IndexColumnRow, IndexRow, ObjectRow, Rows, SchemaReport, SchemaRows, SqlValue,
    parse_schema, schema,
};
use rusqlite::{Connection, types::ValueRef};

pub fn load(db: &Connection) -> SchemaReport {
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

/// Runs the statements in one transaction and returns one `Rows` each.
pub fn run(db: &Connection, stmts: &[String]) -> Vec<Rows> {
    db.execute_batch("BEGIN").unwrap();
    let out = stmts.iter().map(|s| query(db, s)).collect::<Vec<_>>();
    db.execute_batch("COMMIT").unwrap();
    out
}

pub fn query(db: &Connection, sql: &str) -> Rows {
    let mut st = db.prepare(sql).unwrap_or_else(|e| panic!("{e}\n{sql}"));
    let columns: Vec<String> = st.column_names().map(str::to_owned).collect();
    if columns.is_empty() {
        st.execute([]).unwrap_or_else(|e| panic!("{e}\n{sql}"));
        return Rows::default();
    }
    let n = columns.len();
    let mut rows = Vec::new();
    let mut cursor = st.query([]).unwrap_or_else(|e| panic!("{e}\n{sql}"));
    while let Some(r) = cursor.next().unwrap_or_else(|e| panic!("{e}\n{sql}")) {
        rows.push(
            (0..n)
                .map(|i| match r.get_ref(i).unwrap() {
                    ValueRef::Null => SqlValue::Null,
                    ValueRef::Integer(v) => SqlValue::Int(v),
                    ValueRef::Real(v) => SqlValue::Real(v),
                    ValueRef::Text(t) => SqlValue::Text(String::from_utf8(t.to_vec()).unwrap()),
                    ValueRef::Blob(_) => panic!("sources never return blobs"),
                })
                .collect(),
        );
    }
    Rows { columns, rows }
}

pub fn exec(db: &Connection, stmts: &[String]) {
    for s in stmts {
        db.execute_batch(s).unwrap_or_else(|e| panic!("{e}\n{s}"));
    }
}

pub fn scalar(db: &Connection, sql: &str) -> i64 {
    db.query_row(sql, [], |r| r.get(0)).unwrap()
}
