//! Generates the change table and the triggers that fill it.
//!
//! Triggers read the row back from the table instead of using `NEW`:
//! customer triggers may already have modified the row when ours fires.

use crate::schema::{SchemaReport, Table};

#[derive(Debug, Clone)]
pub struct CaptureLimits {
    /// Pending changes after which capture stops and a resync is needed.
    pub max_rows: u64,
    /// Pending bytes after which capture stops.
    pub max_bytes: u64,
    /// Rows above this size are logged by key only. Encoding can double the
    /// size, and D1 caps a value at 2 MB.
    pub max_row_bytes: u64,
}

impl Default for CaptureLimits {
    fn default() -> Self {
        Self {
            max_rows: 100_000,
            max_bytes: 512 * 1024 * 1024,
            max_row_bytes: 900_000,
        }
    }
}

const CAPTURING: &str = "(SELECT v FROM _herdlake_meta WHERE k = 'overflow') = 0";
const INSERT_CHANGE: &str = "INSERT INTO _herdlake_changes (nonce, tbl, op, pk, bytes, row, schema_ver, ts) SELECT lower(hex(randomblob(8)))";
const VERSION_AND_TIME: &str = "(SELECT v FROM _herdlake_meta WHERE k = 'schema_ver'), \
     CAST((julianday('now') - 2440587.5) * 86400000 AS INTEGER)";

/// Statements that set up capture. Running them again is harmless, and
/// replaces triggers that no longer match the schema.
pub fn install_sql(report: &SchemaReport, limits: &CaptureLimits) -> Vec<String> {
    let mut sql = vec![
        "CREATE TABLE IF NOT EXISTS _herdlake_changes (\
         seq INTEGER PRIMARY KEY AUTOINCREMENT, nonce TEXT NOT NULL, tbl TEXT NOT NULL, \
         op TEXT NOT NULL, pk TEXT NOT NULL, bytes INTEGER NOT NULL, row TEXT, \
         schema_ver INTEGER NOT NULL, ts INTEGER NOT NULL)"
            .to_owned(),
        "CREATE TABLE IF NOT EXISTS _herdlake_meta (k TEXT PRIMARY KEY, v)".to_owned(),
        "INSERT OR IGNORE INTO _herdlake_meta (k, v) VALUES \
         ('format', 1), ('schema_ver', 0), ('fingerprint', ''), ('overflow', 0), \
         ('logged_bytes', 0), ('pruned_bytes', 0), ('logged_through', 0)"
            .to_owned(),
    ];
    sql.extend(uninstall_sql(report));
    sql.push(format!(
        "UPDATE _herdlake_meta SET v = v + 1 WHERE k = 'schema_ver' AND \
         (SELECT v FROM _herdlake_meta WHERE k = 'fingerprint') IS NOT {}",
        text(&report.fingerprint)
    ));
    sql.push(format!(
        "UPDATE _herdlake_meta SET v = {} WHERE k = 'fingerprint'",
        text(&report.fingerprint)
    ));
    // Checked once per 256 changes, reading only those 256: a backlog grows
    // when the lake is unreachable, and D1 bills every row a check reads.
    // Rows are counted from the oldest pending seq. Bytes are a running sum
    // of what was logged minus what was pruned, both kept in the meta table.
    sql.push(format!(
        "CREATE TRIGGER _herdlake_overflow AFTER INSERT ON _herdlake_changes \
         WHEN NEW.seq % 256 = 0 BEGIN \
         UPDATE _herdlake_meta SET v = v + (SELECT ifnull(sum(bytes), 0) FROM _herdlake_changes \
         WHERE seq > (SELECT v FROM _herdlake_meta WHERE k = 'logged_through')) WHERE k = 'logged_bytes'; \
         UPDATE _herdlake_meta SET v = NEW.seq WHERE k = 'logged_through'; \
         UPDATE _herdlake_meta SET v = 1 WHERE k = 'overflow' AND \
         (NEW.seq - (SELECT min(seq) FROM _herdlake_changes) + 1 >= {} \
         OR (SELECT v FROM _herdlake_meta WHERE k = 'logged_bytes') \
         - (SELECT v FROM _herdlake_meta WHERE k = 'pruned_bytes') >= {}); END",
        limits.max_rows, limits.max_bytes
    ));
    for table in &report.tables {
        sql.extend(table_triggers(table, limits));
    }
    sql
}

/// Statements that drop changes the lake has committed, up to `seq`.
///
/// Run them in one transaction. Only bytes already added to the running sum
/// are subtracted, so the sum never drops below what is still pending.
pub fn prune_sql(seq: i64) -> Vec<String> {
    vec![
        format!(
            "UPDATE _herdlake_meta SET v = v + (SELECT ifnull(sum(bytes), 0) FROM _herdlake_changes \
             WHERE seq <= min({seq}, (SELECT v FROM _herdlake_meta WHERE k = 'logged_through'))) \
             WHERE k = 'pruned_bytes'"
        ),
        format!("DELETE FROM _herdlake_changes WHERE seq <= {seq}"),
    ]
}

/// Statements that remove every Herdlake trigger. Pending changes stay.
pub fn uninstall_sql(report: &SchemaReport) -> Vec<String> {
    report
        .installed_triggers
        .iter()
        .map(|t| format!("DROP TRIGGER IF EXISTS {}", ident(t)))
        .collect()
}

fn table_triggers(table: &Table, limits: &CaptureLimits) -> Vec<String> {
    let source = ident(&table.name);
    let create = |kind: &str, event: &str, body: &[String]| {
        format!(
            "CREATE TRIGGER {} {event} ON {source} WHEN {CAPTURING} BEGIN {}; END",
            ident(&format!("_herdlake_{kind}_{}", table.name)),
            body.join("; ")
        )
    };

    let gone = log_old_key_if_gone(table);
    let mut out = vec![
        create("ai", "AFTER INSERT", &[log_live_row(table, limits, "'i'")]),
        create("ad", "AFTER DELETE", std::slice::from_ref(&gone)),
        create(
            "au",
            "AFTER UPDATE",
            &[gone, log_live_row(table, limits, &update_op(table))],
        ),
    ];

    if !table.unique.is_empty() {
        let conflicts = |extra: &str| -> Vec<String> {
            table
                .unique
                .iter()
                .map(|key| {
                    let same: Vec<String> = key
                        .iter()
                        .map(|c| {
                            let col = ident(&c.name);
                            format!("r.{col} = NEW.{col} COLLATE {}", ident(&c.collation))
                        })
                        .collect();
                    format!(
                        "{INSERT_CHANGE}, {}, 'c', {}, 0, NULL, {VERSION_AND_TIME} FROM {source} AS r WHERE {}{extra}",
                        text(&table.name),
                        encoded_key(table, "r"),
                        same.join(" AND "),
                    )
                })
                .collect()
        };
        out.push(create("bi", "BEFORE INSERT", &conflicts("")));
        let mut columns: Vec<String> = table
            .unique
            .iter()
            .flatten()
            .map(|c| ident(&c.name))
            .collect();
        columns.sort();
        columns.dedup();
        out.push(create(
            "bu",
            &format!("BEFORE UPDATE OF {}", columns.join(", ")),
            &conflicts(&format!(" AND NOT ({})", same_row(table, "OLD"))),
        ));
    }
    out
}

/// Logs the current content of the row the trigger fired for.
fn log_live_row(table: &Table, limits: &CaptureLimits, op: &str) -> String {
    let alias = |i: usize| format!("c{i}");
    let columns: Vec<String> = table
        .columns
        .iter()
        .enumerate()
        .map(|(i, c)| format!("r.{} AS {}", ident(&c.name), alias(i)))
        .collect();
    let aliases: Vec<String> = (0..table.columns.len()).map(alias).collect();
    // The key is stored a second time in `pk`; an integer rowid is small.
    let mut key_parts = Vec::new();
    let key = if table.rowid_pk {
        encoded_key(table, "NEW")
    } else {
        let names: Vec<String> = table
            .pk
            .iter()
            .map(|k| match table.columns.iter().position(|c| &c.name == k) {
                Some(i) => alias(i),
                None => format!("NEW.{}", ident(k)),
            })
            .collect();
        key_parts.clone_from(&names);
        encoded_array(&names)
    };
    let byte_length = |a: &String| format!("ifnull(length(CAST({a} AS BLOB)), 0)");
    let sizes: Vec<String> = aliases.iter().map(byte_length).collect();
    let size = balanced(&sizes, " + ");
    let mut counted = sizes.clone();
    counted.extend(key_parts.iter().map(byte_length));
    let too_big = format!("{} > {}", balanced(&counted, " + "), limits.max_row_bytes);
    format!(
        "{INSERT_CHANGE}, {}, CASE WHEN {too_big} THEN 'c' ELSE {op} END, {key}, \
         CASE WHEN {too_big} THEN 0 ELSE {size} END, \
         CASE WHEN {too_big} THEN NULL ELSE {} END, {VERSION_AND_TIME} \
         FROM (SELECT {} FROM {} AS r WHERE {})",
        text(&table.name),
        encoded_array(&aliases),
        columns.join(", "),
        ident(&table.name),
        same_row(table, "NEW"),
    )
}

/// Logs a delete for the old key, unless a row with exactly that key exists.
fn log_old_key_if_gone(table: &Table) -> String {
    let name = ident(&table.name);
    let old = encoded_key(table, "OLD");
    let matches = if table.rowid_pk {
        same_row(table, "OLD")
    } else {
        let keys: Vec<String> = table
            .pk
            .iter()
            .map(|k| format!("r.{0} = OLD.{0}", ident(k)))
            .collect();
        format!(
            "{} AND {} = {old}",
            keys.join(" AND "),
            encoded_key(table, "r")
        )
    };
    format!(
        "{INSERT_CHANGE}, {}, 'd', {old}, 0, NULL, {VERSION_AND_TIME} \
         WHERE NOT EXISTS (SELECT 1 FROM {name} AS r WHERE {matches})",
        text(&table.name)
    )
}

/// A changed key makes the update an insert under the new key.
fn update_op(table: &Table) -> String {
    format!(
        "CASE WHEN {} = {} THEN 'u' ELSE 'i' END",
        encoded_key(table, "OLD"),
        encoded_key(table, "NEW")
    )
}

fn same_row(table: &Table, side: &str) -> String {
    match table.rowid_alias {
        Some(rowid) => format!("r.{rowid} = {side}.{rowid}"),
        None => {
            let keys: Vec<String> = table
                .pk
                .iter()
                .map(|k| format!("r.{0} = {side}.{0}", ident(k)))
                .collect();
            keys.join(" AND ")
        }
    }
}

pub(crate) fn encoded_key(table: &Table, side: &str) -> String {
    let parts: Vec<String> = match table.rowid_alias {
        Some(rowid) if table.rowid_pk => vec![format!("{side}.{rowid}")],
        _ => table
            .pk
            .iter()
            .map(|k| format!("{side}.{}", ident(k)))
            .collect(),
    };
    encoded_array(&parts)
}

pub(crate) fn encoded_array(values: &[String]) -> String {
    let mut parts = Vec::with_capacity(values.len() * 2 + 1);
    for (i, v) in values.iter().enumerate() {
        parts.push(if i == 0 { "'['" } else { "','" }.to_owned());
        parts.push(encoded_value(v));
    }
    parts.push("']'".to_owned());
    balanced(&parts, " || ")
}

/// See [`crate::value`] for the format. The length comparison catches NUL
/// and multi-byte text, the GLOB catches control and stray high bytes.
pub(crate) fn encoded_value(v: &str) -> String {
    format!(
        "CASE typeof({v}) WHEN 'null' THEN 'null' WHEN 'integer' THEN '\"i:' || {v} || '\"' \
         WHEN 'real' THEN '\"r:' || printf('%!.17g', {v}) || '\"' \
         WHEN 'text' THEN CASE WHEN length({v}) = length(CAST({v} AS BLOB)) AND {v} NOT GLOB '*[^ -~]*' \
         THEN json_quote('t:' || {v}) ELSE '\"x:' || hex({v}) || '\"' END \
         ELSE '\"b:' || hex({v}) || '\"' END"
    )
}

/// Joins with a binary operator as a balanced tree, because hosted SQLite
/// limits expression depth and a left-deep chain grows by one per column.
pub(crate) fn balanced(parts: &[String], op: &str) -> String {
    match parts {
        [] => "''".to_owned(),
        [one] => one.clone(),
        _ => {
            let (a, b) = parts.split_at(parts.len() / 2);
            format!("({}{op}{})", balanced(a, op), balanced(b, op))
        }
    }
}

pub(crate) fn ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

pub(crate) fn text(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}
