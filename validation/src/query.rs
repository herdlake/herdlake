//! Read path under test: a locked-down connection, a statement check, and a
//! view that adds changes the committer has not written yet.

use anyhow::{Context, Result, bail};
use duckdb::Connection;
use serde_json::Value;

use crate::{LakeConfig, attach_lake, sql_str};

/// Table functions that neither read files nor expose internals.
const TABLE_FUNCTIONS: &[&str] = &[
    "range",
    "generate_series",
    "unnest",
    "json_each",
    "json_tree",
];

/// Parts of a FROM clause that are safe once their contents are checked.
/// Anything the parser adds later is rejected until it has been reviewed.
const FROM_TYPES: &[&str] = &[
    "BASE_TABLE",
    "SUBQUERY",
    "JOIN",
    "TABLE_FUNCTION",
    "EXPRESSION_LIST",
    "EMPTY",
    "PIVOT",
];
const QUERY_NODES: &[&str] = &["SELECT_NODE", "SET_OPERATION_NODE", "RECURSIVE_CTE_NODE"];

const FUNCTIONS_DENIED: &[&str] = &[
    "getenv",
    "current_setting",
    "getvariable",
    "write_log",
    "sleep_ms",
    "pg_sleep",
    "nextval",
    "setval",
    "currval",
    "setseed",
    "parse_duckdb_log_message",
];
const PREFIXES_DENIED: &[&str] = &[
    "duckdb_",
    "ducklake_",
    "__ducklake",
    "postgres_",
    "pragma_",
    "read_",
];
const TABLES_DENIED: &[&str] = &["pg_settings", "pg_prepared_statements"];

/// A connection that can read the lake and nothing else.
///
/// The engine settings are the boundary for files, network and writes.
/// [`check_query`] covers what they leave open: catalogs, credentials in
/// system views, and the PostgreSQL connection behind the lake.
pub fn open_query_conn(cfg: &LakeConfig) -> Result<Connection> {
    let conn = Connection::open_in_memory()?;
    attach_lake(&conn, cfg, true)?;
    conn.execute_batch(&format!(
        "INSTALL json; LOAD json; INSTALL icu; LOAD icu;
         SET allowed_directories = [{}];
         SET autoload_known_extensions = false;
         SET autoinstall_known_extensions = false;
         SET enable_external_access = false;
         SET lock_configuration = true;",
        sql_str(&cfg.data_path)
    ))
    .context("locking the query connection")?;
    Ok(conn)
}

/// Accepts exactly one read-only statement made of reviewed building blocks.
pub fn check_query(conn: &Connection, sql: &str) -> Result<()> {
    // DuckDB's own parser produces the tree, so there is no second dialect
    // to disagree with.
    let tree: String = conn
        .query_row(
            "SELECT json_serialize_sql(?::VARCHAR)::VARCHAR",
            [sql],
            |r| r.get(0),
        )
        .context("parsing the query")?;
    let tree: Value = serde_json::from_str(&tree)?;
    if tree["error"] != Value::Bool(false) {
        bail!(
            "not a read-only query: {}",
            tree["error_message"].as_str().unwrap_or("unknown")
        );
    }
    match tree["statements"].as_array().map(Vec::as_slice) {
        Some([one]) => check_node(one),
        _ => bail!("expected exactly one statement"),
    }
}

fn check_node(node: &Value) -> Result<()> {
    match node {
        Value::Array(items) => items.iter().try_for_each(check_node),
        Value::Object(map) => {
            let kind = map.get("type").and_then(Value::as_str).unwrap_or_default();
            if kind.ends_with("_NODE") && !QUERY_NODES.contains(&kind) {
                bail!("{kind} is not allowed");
            }
            for (key, value) in map {
                if matches!(key.as_str(), "from_table" | "left" | "right" | "source")
                    && value.get("class").is_none()
                    && let Some(from) = value.get("type").and_then(Value::as_str)
                    && !QUERY_NODES.contains(&from)
                    && !is_allowed_from(from, value)
                {
                    bail!("{from} is not allowed in FROM");
                }
                check_node(value)?;
            }
            if kind == "TABLE_FUNCTION" {
                let name = last_name(&map["function"])?;
                if !TABLE_FUNCTIONS.contains(&name.as_str()) {
                    bail!("table function {name} is not allowed");
                }
            }
            if kind == "BASE_TABLE" {
                for part in path(node)? {
                    if is_denied(&part, TABLES_DENIED) {
                        bail!("table {part} is not allowed");
                    }
                }
            }
            if kind == "FUNCTION" || map.contains_key("function_name") {
                let name = last_name(node)?;
                if is_denied(&name, FUNCTIONS_DENIED) && !name.starts_with("read_") {
                    bail!("function {name} is not allowed");
                }
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

/// DESCRIBE is a SHOW_REF around a query; SHOW lists attached databases.
fn is_allowed_from(kind: &str, node: &Value) -> bool {
    FROM_TYPES.contains(&kind) || (kind == "SHOW_REF" && node["show_type"] == "DESCRIBE")
}

fn is_denied(name: &str, exact: &[&str]) -> bool {
    exact.contains(&name) || PREFIXES_DENIED.iter().any(|p| name.starts_with(p))
}

/// Lower-cased name parts, because identifiers are case-insensitive.
fn path(node: &Value) -> Result<Vec<String>> {
    let parts = node["qualified_name"]["path"]
        .as_array()
        .context("name without a path")?;
    Ok(parts
        .iter()
        .filter_map(Value::as_str)
        .map(str::to_ascii_lowercase)
        .collect())
}

fn last_name(node: &Value) -> Result<String> {
    path(node)?.pop().context("empty name")
}

/// Current state of one source table, including pending segments and
/// `buffer`: a table in the query instance with changes not committed yet.
///
/// Fill the buffer before running the query. A change committed in between
/// is then in both places, and the read position of its database, taken
/// from the same lake snapshot, tells that the lake already has it.
pub fn merged_view_sql(table: &str, buffer: &str) -> String {
    let columns = "_hl_tenant, _hl_db, id, name, amount, _hl_seq";
    format!(
        "WITH pending AS MATERIALIZED (
           SELECT * FROM (
             SELECT op, {columns} FROM lake.{table}_seg0
             UNION ALL SELECT op, {columns} FROM lake.{table}_seg1
             UNION ALL SELECT op, {columns} FROM {buffer} AS b
               WHERE NOT EXISTS (SELECT 1 FROM lake.offsets AS o WHERE o.db = b._hl_db AND o.seq >= b._hl_seq))
           QUALIFY row_number() OVER (PARTITION BY _hl_db, id ORDER BY _hl_seq DESC) = 1)
         SELECT {columns} FROM lake.{table} AS c
         WHERE NOT EXISTS (SELECT 1 FROM pending AS p WHERE p._hl_db = c._hl_db AND p.id = c.id)
         UNION ALL SELECT {columns} FROM pending WHERE op <> 'd'"
    )
}
