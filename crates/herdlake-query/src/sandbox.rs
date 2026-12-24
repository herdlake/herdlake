//! The boundary of user SQL: the engine settings that keep a query away
//! from files, the network, writes and settings, and the statement check
//! that covers what the settings leave open (internal schemas, credentials
//! in system views and functions, the PostgreSQL connection behind the
//! lake).

use std::cell::RefCell;
use std::collections::BTreeSet;
use std::path::Path;

use anyhow::{Context, Result};
use duckdb::Connection;
use herdlake_core::config::{LakeSection, QuerySection};
use herdlake_lake::{Role, attach_lake, pg_conninfo, split_password};
use serde_json::Value;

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
];
const QUERY_NODES: &[&str] = &[
    "SELECT_NODE",
    "SET_OPERATION_NODE",
    "RECURSIVE_CTE_NODE",
    "CTE_NODE",
];

const FUNCTIONS_DENIED: &[&str] = &[
    "getenv",
    "current_setting",
    "getvariable",
    "which_secret",
    "write_log",
    "sleep_ms",
    "pg_sleep",
    "nextval",
    "setval",
    "currval",
    "setseed",
    "parse_duckdb_log_message",
    "json_execute_serialized_sql",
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

/// Catalogs and schemas a table reference may not name.
const NAMES_DENIED: &[&str] = &["lake", "system", "temp"];

const PIVOT_HINT: &str = "PIVOT is not supported; use conditional aggregation instead, e.g. sum(x) FILTER (WHERE k = 'a')";

/// Where buffer copies live; hidden from users by the leading underscore.
pub(crate) const PENDING_SCHEMA: &str = "memory._hl_pending";
/// One row: the lake snapshot the views were built from and the version of
/// its schema, NULL when it was not read. The query transaction reads it
/// first, so its view of the buffer copies is fixed before it reads the
/// lake.
pub(crate) const PIN_TABLE: &str = "memory._hl_pending.hl_pin";

pub(crate) fn sql_str(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

/// Opens the query instance: the lake attached read-only, the limits of
/// `cfg`, files only under the lake's data path, no extension loading, no
/// external access, and the configuration locked.
///
/// Relative file names are a second line of defense behind the statement
/// check. DuckDB resolves a plain relative name against the working
/// directory of the process and checks the resolved path against
/// `allowed_directories`, so the instance does not open while the working
/// directory is inside the data path. Glob patterns start in the first
/// `file_search_path` directory instead of the working directory, so that
/// is `search_dir`, an empty directory outside the data path.
///
/// `conn` comes from [`herdlake_lake::verified_instance`]: an instance that
/// runs user SQL checks the signature of every extension.
pub(crate) fn open_engine(
    conn: Connection,
    lake: &LakeSection,
    cfg: &QuerySection,
    search_dir: &Path,
) -> Result<Connection> {
    refuse_working_directory_inside(&lake.data_path)?;
    let conn = attach_lake(conn, lake, Role::Query)?;
    // TIMESTAMPTZ functions (now(), date_trunc on them) need ICU, which is
    // linked into the binary.
    conn.execute_batch("LOAD icu;")
        .context("loading the linked ICU extension")?;
    conn.execute_batch(&format!(
        "CREATE SCHEMA {PENDING_SCHEMA};
         CREATE TABLE {PIN_TABLE} (snapshot BIGINT, version BIGINT);"
    ))
    .context("creating the buffer schema")?;
    conn.execute_batch(&format!(
        "SET threads = {threads};
         SET memory_limit = {memory};
         SET temp_directory = '';
         SET GLOBAL file_search_path = {search};
         SET allowed_directories = [{data}];
         SET autoload_known_extensions = false;
         SET autoinstall_known_extensions = false;
         SET enable_external_access = false;
         SET lock_configuration = true;",
        threads = cfg.threads.max(1),
        memory = sql_str(&cfg.memory_limit),
        data = sql_str(&lake.data_path),
        search = sql_str(&search_dir.display().to_string()),
    ))
    .context("locking the query engine")?;
    Ok(conn)
}

/// Fails when the working directory of the process is the local data
/// path or inside it: a relative file name would then name a lake file.
fn refuse_working_directory_inside(data_path: &str) -> Result<()> {
    if data_path.contains("://") {
        return Ok(());
    }
    // A data path that does not exist yet holds no working directory.
    let (Ok(data), Ok(cwd)) = (
        std::fs::canonicalize(data_path),
        std::env::current_dir().and_then(std::fs::canonicalize),
    ) else {
        return Ok(());
    };
    if cwd.starts_with(&data) {
        anyhow::bail!(
            "the working directory is inside lake.data_path, where queries could name lake files by relative path; start herdlake from another directory"
        );
    }
    Ok(())
}

/// Why a statement did not pass the check.
#[derive(Debug)]
pub(crate) enum CheckError {
    /// The statement is not allowed; the message is for the user.
    Rejected(String),
    /// The check itself failed; the message is DuckDB's and may need
    /// redaction.
    Failed(String),
}

impl From<String> for CheckError {
    fn from(m: String) -> Self {
        Self::Rejected(m)
    }
}

impl From<&str> for CheckError {
    fn from(m: &str) -> Self {
        Self::Rejected(m.to_owned())
    }
}

/// The syntax tree of the single statement in `sql`; refuses anything
/// that is not one SELECT. Cheap: no catalog lookups.
pub(crate) fn parse_query(conn: &Connection, sql: &str) -> Result<Value, String> {
    // DuckDB's own parser produces the tree, so there is no second dialect
    // to disagree with.
    let tree: String = conn
        .query_row(
            "SELECT json_serialize_sql(?::VARCHAR)::VARCHAR",
            [sql],
            |r| r.get(0),
        )
        .map_err(|e| format!("parsing the query failed: {e}"))?;
    let mut tree: Value =
        serde_json::from_str(&tree).map_err(|e| format!("parsing the query failed: {e}"))?;
    if tree["error"] != Value::Bool(false) {
        if mentions_pivot(sql) {
            return Err(PIVOT_HINT.to_owned());
        }
        return Err(match tree["error_type"].as_str() {
            Some("not implemented") => {
                "only a single read-only SELECT statement is allowed".to_owned()
            }
            _ => tree["error_message"]
                .as_str()
                .unwrap_or("the query could not be parsed")
                .to_owned(),
        });
    }
    match tree["statements"].as_array_mut().map(Vec::as_mut_slice) {
        Some([one]) => Ok(one.take()),
        _ => Err("expected exactly one statement".to_owned()),
    }
}

/// Accepts exactly one read-only statement made of reviewed building
/// blocks that reads only views of the sources and the catalog views, given
/// as a tree from [`parse_query`]. The error says why, in words fit for the
/// user.
/// Checks `statement` and returns the sources it reads: the schemas of the
/// source views it names, lower-cased.
pub(crate) fn check_statement(
    conn: &Connection,
    statement: &Value,
) -> Result<BTreeSet<String>, CheckError> {
    let objects = readable_objects(conn).map_err(CheckError::Failed)?;
    let read = RefCell::new(BTreeSet::new());
    let scope = Scope {
        objects: &objects,
        ctes: Vec::new(),
        read: &read,
    };
    check_node(statement, &scope)?;
    Ok(read.into_inner())
}

/// The catalog views users may read, from the system catalog only.
const CATALOG_SCHEMAS: &[&str] = &["information_schema", "pg_catalog"];

/// Schema names that are not sources even if the lake had one so named:
/// DuckDB would bind them to another catalog or to the catalog views.
const NOT_SOURCES: &[&str] = &[
    "main",
    "lake",
    "system",
    "temp",
    "memory",
    "information_schema",
    "pg_catalog",
];

/// What a table reference may read, as (schema, name) lower-cased the way
/// DuckDB matches identifiers (ASCII case only; SQL `lower` folds all of
/// Unicode, which would accept names DuckDB does not bind): the views of
/// every source in the default catalog, and the views of
/// `information_schema` and `pg_catalog`. A reference to an existing
/// object binds to it and never reaches a replacement scan.
pub(crate) struct Readable {
    sources: BTreeSet<(String, String)>,
    catalog: BTreeSet<(String, String)>,
}

fn readable_objects(conn: &Connection) -> Result<Readable, String> {
    let list = |sql: &str| -> Result<Vec<(String, String)>, String> {
        conn.prepare(sql)
            .and_then(|mut st| st.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?.collect())
            .map_err(|e| format!("listing the tables failed: {e}"))
    };
    let fold = |(s, t): (String, String)| (s.to_ascii_lowercase(), t.to_ascii_lowercase());
    let sources = list(
        "SELECT table_schema, table_name FROM information_schema.tables \
         WHERE table_catalog = 'memory'",
    )?
    .into_iter()
    .map(fold)
    .filter(|(s, _)| !s.starts_with('_') && !NOT_SOURCES.contains(&s.as_str()))
    .collect();
    let catalog = list(
        "SELECT schema_name, view_name FROM duckdb_views() \
         WHERE database_name = 'system' AND schema_name IN ('information_schema', 'pg_catalog')",
    )?
    .into_iter()
    .map(fold)
    .collect();
    Ok(Readable { sources, catalog })
}

/// Whether `sql` holds a PIVOT keyword outside quotes, roughly: enough to
/// pick the error message, never to accept anything.
fn mentions_pivot(sql: &str) -> bool {
    sql.split(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
        .any(|w| {
            let w = w.to_ascii_lowercase();
            w == "pivot" || w == "unpivot" || w == "pivot_wider" || w == "pivot_longer"
        })
}

/// What a table reference may name at one place in the tree.
#[derive(Clone)]
struct Scope<'a> {
    objects: &'a Readable,
    /// Lower-cased CTE names in scope: the only names a table reference
    /// may use without a schema.
    ctes: Vec<String>,
    /// The sources the statement reads, gathered while it is checked.
    read: &'a RefCell<BTreeSet<String>>,
}

fn check_node(node: &Value, scope: &Scope<'_>) -> Result<(), String> {
    match node {
        Value::Array(items) => items.iter().try_for_each(|i| check_node(i, scope)),
        Value::Object(map) => {
            let entries = match map.get("cte_map") {
                None => &[][..],
                Some(cte_map) => cte_map["map"]
                    .as_array()
                    .map(Vec::as_slice)
                    .ok_or("unexpected query structure")?,
            };
            if entries.is_empty() {
                return check_object(node, map, scope);
            }
            // DuckDB's CTE scope: a CTE is visible in the main query of its
            // WITH and in the CTEs after it; in its own body only when it is
            // recursive (a UNION, parsed as RECURSIVE_CTE_NODE).
            let mut names = Vec::new();
            for entry in entries {
                let (Some(name), Some(_)) = (entry["key"].as_str(), entry["value"].as_object())
                else {
                    return Err("unexpected query structure".to_owned());
                };
                let name = name.to_ascii_lowercase();
                check_cte_name(&name)?;
                let mut inner = scope.clone();
                inner.ctes.extend(names.iter().cloned());
                if entry["value"]["query_node"]["type"] == "RECURSIVE_CTE_NODE" {
                    inner.ctes.push(name.clone());
                }
                check_node(&entry["value"], &inner)?;
                names.push(name);
            }
            let mut body = scope.clone();
            body.ctes.extend(names);
            check_object(node, map, &body)
        }
        _ => Ok(()),
    }
}

/// A CTE may not take the name of something users may not read: under
/// that name a reference the CTE does not cover reads the real object.
fn check_cte_name(name: &str) -> Result<(), String> {
    if name.starts_with('_')
        || NAMES_DENIED.contains(&name)
        || is_denied(name, TABLES_DENIED)
        || looks_like_a_file(name)
    {
        return Err(format!("a CTE may not be called {name}"));
    }
    Ok(())
}

fn check_object(
    node: &Value,
    map: &serde_json::Map<String, Value>,
    scope: &Scope<'_>,
) -> Result<(), String> {
    let kind = map.get("type").and_then(Value::as_str).unwrap_or_default();
    if kind.ends_with("_NODE") && !QUERY_NODES.contains(&kind) {
        return Err(format!("{kind} is not allowed"));
    }
    if map.get("class").is_none() {
        if kind == "PIVOT" {
            return Err(PIVOT_HINT.to_owned());
        }
        if kind == "SHOW_REF" && node["show_type"] != "DESCRIBE" {
            return Err("SHOW is not allowed".to_owned());
        }
    }
    for (key, value) in map {
        if matches!(key.as_str(), "from_table" | "left" | "right" | "source")
            && value.get("class").is_none()
            && let Some(from) = value.get("type").and_then(Value::as_str)
            && !QUERY_NODES.contains(&from)
            && !is_allowed_from(from, value)
        {
            if from == "PIVOT" {
                return Err(PIVOT_HINT.to_owned());
            }
            return Err(format!("{from} is not allowed in FROM"));
        }
        if key == "cte_map" {
            // Checked by check_node with each CTE's own scope.
            continue;
        }
        check_node(value, scope)?;
    }
    if kind == "TABLE_FUNCTION" {
        let name = last_name(&map["function"])?;
        if !TABLE_FUNCTIONS.contains(&name.as_str()) {
            return Err(format!("table function {name} is not allowed"));
        }
    }
    if kind == "BASE_TABLE" && map.get("class").is_none() {
        check_table(node, scope)?;
    }
    if kind == "FUNCTION" || map.contains_key("function_name") {
        let name = last_name(node)?;
        if is_denied(&name, FUNCTIONS_DENIED) && !name.starts_with("read_") {
            return Err(format!("function {name} is not allowed"));
        }
    }
    Ok(())
}

/// Extensions DuckDB reads a file by when a table name ends in them.
const FILE_EXTENSIONS: &[&str] = &[
    "csv", "tsv", "txt", "text", "json", "jsonl", "ndjson", "parquet", "arrow", "avro", "xlsx",
    "gz", "zst", "db", "duckdb", "sqlite", "sqlite3", "blob", "geojson",
];

/// Whether `name` could be read as a file or URL instead of a table.
fn looks_like_a_file(name: &str) -> bool {
    name.contains(['/', '\\', ':', '*', '?', '~'])
        || name
            .rsplit_once('.')
            .is_some_and(|(_, ext)| FILE_EXTENSIONS.contains(&ext))
}

/// Users read existing views of a source or the catalog views BI tools
/// need, always with the schema; only a CTE in scope goes without one. Any
/// other name may fall through to a replacement scan, which reads files
/// under the lake's data path (relative names against the working
/// directory).
fn check_table(node: &Value, scope: &Scope<'_>) -> Result<(), String> {
    let field = |k: &str| node[k].as_str().unwrap_or_default().to_ascii_lowercase();
    let (catalog, schema) = (field("catalog_name"), field("schema_name"));
    let table = field("table_name");
    let parts = path(node)?;
    // A second guard; the existence check below is what keeps names like
    // `inside.csv` (schema `inside`, table `csv`) from a replacement scan.
    if parts.iter().any(|p| looks_like_a_file(p)) {
        return Err("reading files is not allowed".to_owned());
    }
    for part in &parts {
        if is_denied(part, TABLES_DENIED) {
            return Err(format!("table {part} is not allowed"));
        }
    }
    if schema.is_empty() {
        if catalog.is_empty() && scope.ctes.contains(&table) {
            return Ok(());
        }
        return Err(format!(
            "table {table} needs its schema, e.g. <source>.{table} or information_schema.{table}"
        ));
    }
    let key = (schema.clone(), table.clone());
    let found = if CATALOG_SCHEMAS.contains(&schema.as_str()) {
        // Only the system catalog has them; `memory.information_schema`
        // does not exist and would be looked up some other way.
        catalog.is_empty() && scope.objects.catalog.contains(&key)
    } else {
        (catalog.is_empty() || catalog == "memory") && scope.objects.sources.contains(&key)
    };
    if !found {
        return Err(format!("no such table: {}", parts.join(".")));
    }
    if !CATALOG_SCHEMAS.contains(&schema.as_str()) {
        scope.read.borrow_mut().insert(schema);
    }
    Ok(())
}

/// DESCRIBE is a SHOW_REF around a query; SHOW lists attached databases.
fn is_allowed_from(kind: &str, node: &Value) -> bool {
    FROM_TYPES.contains(&kind) || (kind == "SHOW_REF" && node["show_type"] == "DESCRIBE")
}

fn is_denied(name: &str, exact: &[&str]) -> bool {
    exact.contains(&name) || PREFIXES_DENIED.iter().any(|p| name.starts_with(p))
}

/// Lower-cased name parts, because identifiers are case-insensitive.
fn path(node: &Value) -> Result<Vec<String>, String> {
    let parts = node["qualified_name"]["path"]
        .as_array()
        .ok_or("name without a path")?;
    Ok(parts
        .iter()
        .filter_map(Value::as_str)
        .map(str::to_ascii_lowercase)
        .collect())
}

fn last_name(node: &Value) -> Result<String, String> {
    path(node)?.pop().ok_or_else(|| "empty name".to_owned())
}

/// Strings that must never reach an error message: the S3 credentials and
/// the catalog connection string with its password.
#[derive(Clone)]
pub(crate) struct Redactor {
    secrets: Vec<String>,
}

impl Redactor {
    pub(crate) fn new(lake: &LakeSection) -> Self {
        let mut secrets = vec![lake.catalog.clone(), pg_conninfo(&lake.catalog).to_owned()];
        // A password can be a plain word ("postgres") that error messages
        // use on their own, so it goes only in the forms that carry it.
        if let Some(pw) = catalog_password(&lake.catalog).filter(|p| !p.is_empty()) {
            let quoted = format!("'{}'", pw.replace('\\', "\\\\").replace('\'', "\\'"));
            secrets.push(format!(":{pw}@"));
            secrets.push(format!("password={pw}"));
            secrets.push(format!("password='{pw}'"));
            secrets.push(format!("password={quoted}"));
            secrets.push(format!("password = {quoted}"));
            // URI forms carry the password percent-encoded.
            let encoded = percent_encode(&pw);
            if encoded != pw {
                secrets.push(format!(":{encoded}@"));
                secrets.push(format!("password={encoded}"));
            }
        }
        if let Some(s3) = &lake.s3 {
            secrets.push(s3.secret.clone());
            secrets.push(s3.key_id.clone());
            if let Some(token) = &s3.session_token {
                secrets.push(token.clone());
            }
        }
        secrets.retain(|s| !s.is_empty());
        // Longest first, so a secret inside another goes with it.
        secrets.sort_by_key(|s| std::cmp::Reverse(s.len()));
        Self { secrets }
    }

    pub(crate) fn clean(&self, msg: &str) -> String {
        let mut out = msg.to_owned();
        for s in &self.secrets {
            if out.contains(s.as_str()) {
                out = out.replace(s.as_str(), "<redacted>");
            }
        }
        out
    }
}

/// Percent-encodes every byte outside the URI unreserved set, the way a
/// catalog URI writes a password.
fn percent_encode(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for b in text.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_' | b'~') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

/// The password of the catalog connection string, in any form libpq
/// takes (URI user info or `?password=`, `key=value` with or without
/// quotes), from the same parser the lake uses to move it into a secret.
fn catalog_password(catalog: &str) -> Option<String> {
    split_password(pg_conninfo(catalog)).map(|(_, password)| password)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn passwords_are_found() {
        assert_eq!(
            catalog_password("postgresql://u:p%40ss@h:5432/db?x=1").as_deref(),
            Some("p@ss")
        );
        assert_eq!(
            catalog_password("postgres:dbname=x password=sec user=u").as_deref(),
            Some("sec")
        );
        assert_eq!(
            catalog_password("postgresql://u@h/db?password=q%20s&sslmode=require").as_deref(),
            Some("q s")
        );
        assert_eq!(
            catalog_password("postgres:dbname=x password='a b\\'c' user=u").as_deref(),
            Some("a b'c")
        );
        assert_eq!(catalog_password("postgresql://u@h/db"), None);
        assert_eq!(catalog_password("dbname=x"), None);
    }

    #[test]
    fn quoted_and_query_passwords_are_redacted() {
        let lake = |catalog: &str| LakeSection {
            catalog: catalog.to_owned(),
            data_path: "/nowhere".to_owned(),
            memory_limit: "1GB".to_owned(),
            inlining_row_limit: None,
            catalog_max_connections: None,
            s3: None,
        };
        let r = Redactor::new(&lake("postgres:dbname=x password='top secret' user=u"));
        let out = r.clean("failed: password='top secret' and password=top secret");
        assert!(!out.contains("top secret"), "{out}");
        let r = Redactor::new(&lake("postgresql://u@h/db?password=hunter-two"));
        let out = r.clean("connect failed: password=hunter-two");
        assert!(!out.contains("hunter-two"), "{out}");
        let r = Redactor::new(&lake("postgresql://u:p%40ss@h/db?x=1"));
        let out = r.clean("bad uri postgresql://u:p%40ss@h/other");
        assert!(!out.contains("p%40ss"), "{out}");
        let r = Redactor::new(&lake("postgresql://u@h/db?password=q%20s&sslmode=require"));
        let out = r.clean("bad option password=q%20s&x=1");
        assert!(!out.contains("q%20s"), "{out}");
    }

    #[test]
    fn odd_cte_maps_fail_closed() {
        let objects = Readable {
            sources: BTreeSet::new(),
            catalog: BTreeSet::new(),
        };
        let read = RefCell::new(BTreeSet::new());
        let scope = Scope {
            objects: &objects,
            ctes: Vec::new(),
            read: &read,
        };
        for cte_map in [
            serde_json::json!({"map": {}}),
            serde_json::json!(null),
            serde_json::json!({"map": [{"key": "x"}]}),
            serde_json::json!({"map": [{"key": 1, "value": {}}]}),
        ] {
            let node = serde_json::json!({"type": "SELECT_NODE", "cte_map": cte_map});
            assert!(check_node(&node, &scope).is_err(), "{node}");
        }
        let fine = serde_json::json!({"type": "SELECT_NODE", "cte_map": {"map": []}});
        assert!(check_node(&fine, &scope).is_ok());
    }

    #[test]
    fn the_sources_read_are_returned() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(
            "CREATE SCHEMA a; CREATE TABLE a.t (x INT); CREATE SCHEMA b; CREATE TABLE b.t (x INT);",
        )
        .unwrap();
        let read = |sql: &str| {
            let statement = parse_query(&conn, sql).unwrap();
            check_statement(&conn, &statement)
                .unwrap()
                .into_iter()
                .collect::<Vec<_>>()
        };
        assert_eq!(read("SELECT * FROM a.t JOIN B.T USING (x)"), ["a", "b"]);
        assert_eq!(read("WITH c AS (SELECT * FROM b.t) SELECT * FROM c"), ["b"]);
        assert_eq!(read("SELECT (SELECT max(x) FROM a.t)"), ["a"]);
        assert!(read("SELECT 1").is_empty());
        assert!(read("SELECT count(*) FROM information_schema.tables").is_empty());
    }

    #[test]
    fn listing_errors_are_failures_not_rejections() {
        let conn = Connection::open_in_memory().unwrap();
        let statement = parse_query(&conn, "SELECT 1").unwrap();
        assert!(check_statement(&conn, &statement).is_ok());
        // A failed statement aborts the transaction: every later statement
        // in it fails, the table listing included.
        conn.execute_batch("BEGIN TRANSACTION").unwrap();
        assert!(conn.execute_batch("SELECT error('boom')").is_err());
        match check_statement(&conn, &statement) {
            Err(CheckError::Failed(m)) => assert!(m.contains("listing the tables"), "{m}"),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn pivot_words() {
        assert!(mentions_pivot("PIVOT t ON a"));
        assert!(mentions_pivot(
            "select * from (unpivot t on a into name k value v)"
        ));
        assert!(!mentions_pivot("SELECT pivoted FROM t"));
    }
}
