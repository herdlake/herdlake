//! The SQL a source runs to hand changes and snapshots to the pipeline.
//! Each function returns statements for one transaction and a parser for the
//! rows they return, so any driver can execute them.

use std::fmt::Write;

use crate::schema::Table;
use crate::trigger::{encoded_array, encoded_key, ident, prune_sql, text};
use crate::value::{Value, decode_row};
use crate::{CoreError, Rows};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Op {
    Insert,
    Update,
    Delete,
    /// The row must be read again from the table.
    Recheck,
}

impl Op {
    fn parse(s: &str) -> Result<Self, CoreError> {
        match s {
            "i" => Ok(Self::Insert),
            "u" => Ok(Self::Update),
            "d" => Ok(Self::Delete),
            "c" => Ok(Self::Recheck),
            _ => Err(CoreError::BadResult("unknown change op".to_owned())),
        }
    }
}

/// One row of the change table, as recorded by a trigger.
#[derive(Debug, Clone, PartialEq)]
pub struct RawChange {
    pub seq: i64,
    pub nonce: String,
    pub table: String,
    pub op: Op,
    /// Encoded primary key.
    pub pk: String,
    /// Encoded row; none for deletes and rechecks.
    pub row: Option<String>,
    pub schema_ver: i64,
    pub ts_ms: i64,
}

/// How a poll notices that the schema may have changed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SchemaProbe {
    /// `PRAGMA schema_version`. Hosted D1 refuses it (SQLITE_AUTH).
    Pragma,
    /// Object count and total length of the schema SQL. Any DDL that
    /// changes a definition changes the text, and with it almost always
    /// the length; a periodic full schema read catches the rest.
    Signature,
}

#[derive(Debug, Clone)]
pub struct PollRequest {
    /// Drop changes below this seq. The change at this seq stays, so the
    /// next poll can tell whether the database was restored.
    pub prune_below: Option<i64>,
    /// The last confirmed change (seq, nonce).
    pub check: Option<(i64, String)>,
    pub after: i64,
    pub limit: u32,
    pub probe: SchemaProbe,
}

#[derive(Debug, Clone)]
pub struct PollResult {
    /// The confirmed change is gone or differs: the database went back in time.
    pub restored: bool,
    pub overflow: bool,
    pub schema_ver: i64,
    pub fingerprint: String,
    /// What the schema probe read: the pragma value in decimal for
    /// [`SchemaProbe::Pragma`], `"<n>:<len>"` for [`SchemaProbe::Signature`].
    /// Compare with the last value seen; any difference means the schema
    /// may have changed.
    pub schema_signature: String,
    pub changes: Vec<RawChange>,
}

/// Statements, in order: prune (two, only with `prune_below`), the check
/// (one, only with `check`), meta, schema probe, changes.
pub fn poll_sql(req: &PollRequest) -> Vec<String> {
    let mut sql = Vec::new();
    if let Some(below) = req.prune_below {
        sql.extend(prune_sql(below - 1));
    }
    if let Some((seq, _)) = &req.check {
        sql.push(format!(
            "SELECT nonce FROM _herdlake_changes WHERE seq = {seq}"
        ));
    }
    sql.push(
        "SELECT (SELECT v FROM _herdlake_meta WHERE k = 'overflow') AS overflow, \
         (SELECT v FROM _herdlake_meta WHERE k = 'schema_ver') AS schema_ver, \
         (SELECT v FROM _herdlake_meta WHERE k = 'fingerprint') AS fingerprint"
            .to_owned(),
    );
    sql.push(
        match req.probe {
            SchemaProbe::Pragma => {
                "SELECT schema_version AS schema_version FROM pragma_schema_version"
            }
            SchemaProbe::Signature => {
                "SELECT count(*) AS n, total(length(sql)) AS len FROM sqlite_schema"
            }
        }
        .to_owned(),
    );
    sql.push(format!(
        "SELECT seq, nonce, tbl, op, pk, row, schema_ver, ts FROM _herdlake_changes \
         WHERE seq > {} ORDER BY seq LIMIT {}",
        req.after, req.limit
    ));
    sql
}

/// `results` has one entry per statement of [`poll_sql`].
pub fn parse_poll(req: &PollRequest, results: &[Rows]) -> Result<PollResult, CoreError> {
    let prune = if req.prune_below.is_some() { 2 } else { 0 };
    let check = usize::from(req.check.is_some());
    if results.len() != prune + check + 3 {
        return Err(CoreError::BadResult(format!(
            "expected {} results, got {}",
            prune + check + 3,
            results.len()
        )));
    }
    let restored = match &req.check {
        Some((_, nonce)) => {
            let found = &results[prune];
            found.rows.is_empty() || found.text(0, "nonce")? != nonce
        }
        None => false,
    };
    let meta = &results[prune + check];
    if meta.rows.is_empty() {
        return Err(CoreError::BadResult("meta row is missing".to_owned()));
    }
    let probe = &results[prune + check + 1];
    if probe.rows.is_empty() {
        return Err(CoreError::BadResult(
            "schema probe row is missing".to_owned(),
        ));
    }
    let schema_signature = match req.probe {
        SchemaProbe::Pragma => probe.int(0, "schema_version")?.to_string(),
        SchemaProbe::Signature => format!("{}:{}", probe.int(0, "n")?, probe.int(0, "len")?),
    };
    let changed = &results[prune + check + 2];
    let changes = (0..changed.rows.len())
        .map(|i| {
            Ok(RawChange {
                seq: changed.int(i, "seq")?,
                nonce: changed.text(i, "nonce")?.to_owned(),
                table: changed.text(i, "tbl")?.to_owned(),
                op: Op::parse(changed.text(i, "op")?)?,
                pk: changed.text(i, "pk")?.to_owned(),
                row: changed.opt_text(i, "row")?.map(str::to_owned),
                schema_ver: changed.int(i, "schema_ver")?,
                ts_ms: changed.int(i, "ts")?,
            })
        })
        .collect::<Result<_, CoreError>>()?;
    Ok(PollResult {
        restored,
        overflow: meta.int(0, "overflow")? != 0,
        schema_ver: meta.int(0, "schema_ver")?,
        fingerprint: meta.text(0, "fingerprint")?.to_owned(),
        schema_signature,
        changes,
    })
}

/// Discards the backlog and restarts the overflow accounting. The next
/// accounting window starts at the current sequence number.
pub fn reset_capture_sql() -> Vec<String> {
    vec![
        "DELETE FROM _herdlake_changes".to_owned(),
        "UPDATE _herdlake_meta SET v = 0 WHERE k IN ('overflow', 'logged_bytes', 'pruned_bytes')"
            .to_owned(),
        "UPDATE _herdlake_meta SET v = ifnull((SELECT seq FROM sqlite_sequence \
         WHERE name = '_herdlake_changes'), 0) WHERE k = 'logged_through'"
            .to_owned(),
    ]
}

#[derive(Debug, Clone)]
pub struct Page {
    /// The newest change seq when the page was read. Reading changes after
    /// this seq never misses a write the page lacks.
    pub max_seq: i64,
    pub schema_ver: i64,
    /// (encoded key, encoded row) in key order.
    pub rows: Vec<(String, String)>,
    /// Key of the last row, to pass as `after` for the next page.
    pub last_key: Option<Vec<Value>>,
}

/// The columns pages are ordered by. Tables with a rowid are paged by rowid,
/// because a primary key on such a table may hold NULLs, and a row-value
/// comparison is NULL for them. WITHOUT ROWID tables forbid NULL keys.
fn key_columns(table: &Table) -> Vec<String> {
    match table.rowid_alias {
        Some(rowid) => vec![format!("r.{rowid}")],
        None => table.pk.iter().map(|k| format!("r.{}", ident(k))).collect(),
    }
}

fn row_columns(table: &Table) -> Vec<String> {
    table
        .columns
        .iter()
        .map(|c| format!("r.{}", ident(&c.name)))
        .collect()
}

/// One row, `max_seq`: the newest change seq ever assigned. The sequence
/// survives pruning and [`reset_capture_sql`], unlike `max(seq)`.
pub fn max_seq_sql() -> String {
    "SELECT ifnull((SELECT seq FROM sqlite_sequence WHERE name = '_herdlake_changes'), 0) \
     AS max_seq"
        .to_owned()
}

/// One row, `max_seq`: the seq of the newest change still in the change
/// table, 0 when it is empty. Unlike [`max_seq_sql`] it skips seqs whose
/// changes were removed, which no reader can ever commit.
pub fn newest_logged_seq_sql() -> String {
    "SELECT ifnull(max(seq), 0) AS max_seq FROM _herdlake_changes".to_owned()
}

/// Three statements for one transaction: the newest change seq, the schema
/// version, then up to `limit` rows after the key `after`, in key order.
/// Rows are encoded exactly as the triggers encode them. For a table with a
/// rowid the page key is the rowid (`Page::last_key` holds it as one `Int`);
/// otherwise it is the primary key.
///
/// # Panics
///
/// When `after` does not have one value per key column.
pub fn snapshot_page_sql(table: &Table, after: Option<&[Value]>, limit: u32) -> Vec<String> {
    let keys = key_columns(table);
    let filter = match after {
        None => String::new(),
        Some(values) => {
            assert_eq!(values.len(), keys.len(), "one value per key column");
            let literals: Vec<String> = values.iter().map(sql_literal).collect();
            if keys.len() == 1 {
                format!(" WHERE {} > {}", keys[0], literals[0])
            } else {
                format!(" WHERE ({}) > ({})", keys.join(", "), literals.join(", "))
            }
        }
    };
    vec![
        max_seq_sql(),
        "SELECT v AS schema_ver FROM _herdlake_meta WHERE k = 'schema_ver'".to_owned(),
        format!(
            "SELECT {}{} AS pk, {} AS row FROM {} AS r{filter} ORDER BY {} LIMIT {limit}",
            table
                .rowid_alias
                .map_or_else(String::new, |rowid| format!("r.{rowid} AS rid, ")),
            encoded_key(table, "r"),
            encoded_array(&row_columns(table)),
            ident(&table.name),
            keys.join(", "),
        ),
    ]
}

/// `results` has one entry per statement of [`snapshot_page_sql`].
pub fn parse_page(table: &Table, results: &[Rows]) -> Result<Page, CoreError> {
    let [seq, version, page] = results else {
        return Err(CoreError::BadResult(format!(
            "expected 3 results, got {}",
            results.len()
        )));
    };
    if seq.rows.is_empty() || version.rows.is_empty() {
        return Err(CoreError::BadResult("meta row is missing".to_owned()));
    }
    let rows = (0..page.rows.len())
        .map(|i| {
            Ok((
                page.text(i, "pk")?.to_owned(),
                page.text(i, "row")?.to_owned(),
            ))
        })
        .collect::<Result<Vec<_>, CoreError>>()?;
    let last_key = match rows.last() {
        Some(_) if table.rowid_alias.is_some() => {
            Some(vec![Value::Int(page.int(page.rows.len() - 1, "rid")?)])
        }
        Some((pk, _)) => {
            let key = decode_row(pk)?;
            if key.len() != key_columns(table).len() {
                return Err(CoreError::BadResult("key has the wrong width".to_owned()));
            }
            Some(key)
        }
        None => None,
    };
    Ok(Page {
        max_seq: seq.int(0, "max_seq")?,
        schema_ver: version.int(0, "schema_ver")?,
        rows,
        last_key,
    })
}

/// The current (`pk`, `row`) of each row whose encoded key is in `pks`.
/// Rows that no longer exist are not returned. Keys without NULL are matched
/// as values first, so an index can be used, then by the exact encoded key
/// so that keys equal only under a collation do not match. Keys with a NULL
/// can only be matched by the encoded key. Rows that share a key (possible
/// when a key column is NULL) are all returned.
pub fn recheck_sql(table: &Table, pks: &[String]) -> Result<String, CoreError> {
    let keys: Vec<String> = match table.rowid_alias {
        Some(_) if !table.rowid_pk => table.pk.iter().map(|k| format!("r.{}", ident(k))).collect(),
        _ => key_columns(table),
    };
    let mut tuples = Vec::new();
    let mut exact = Vec::new();
    let mut with_null = Vec::new();
    for pk in pks {
        let values = decode_row(pk)?;
        if values.len() != keys.len() {
            return Err(CoreError::MalformedRow(
                "key has the wrong width".to_owned(),
            ));
        }
        if values.contains(&Value::Null) {
            with_null.push(text(pk));
            continue;
        }
        let literals: Vec<String> = values.iter().map(sql_literal).collect();
        tuples.push(if keys.len() == 1 {
            literals[0].clone()
        } else {
            format!("({})", literals.join(", "))
        });
        exact.push(text(pk));
    }
    let encoded = encoded_key(table, "r");
    let mut clauses = Vec::new();
    if !tuples.is_empty() {
        let list = tuples.join(", ");
        let by_value = if keys.len() == 1 {
            format!("{} IN ({list})", keys[0])
        } else {
            format!("({}) IN (VALUES {list})", keys.join(", "))
        };
        clauses.push(format!(
            "({by_value} AND {encoded} IN ({}))",
            exact.join(", ")
        ));
    }
    if !with_null.is_empty() {
        clauses.push(format!("{encoded} IN ({})", with_null.join(", ")));
    }
    let filter = if clauses.is_empty() {
        "0".to_owned()
    } else {
        clauses.join(" OR ")
    };
    Ok(format!(
        "SELECT {encoded} AS pk, {} AS row FROM {} AS r WHERE {filter}",
        encoded_array(&row_columns(table)),
        ident(&table.name),
    ))
}

/// One row with one column, `defaults`: the encoded array of the default of
/// each named column, as stored for a row that predates the column. Column
/// affinity is applied (`REAL DEFAULT 0` reads as 0.0, `INTEGER DEFAULT '5'`
/// as 5), so the result equals what triggers and snapshots report. Columns
/// without a default give `null`.
pub fn default_values_sql(table: &Table, columns: &[String]) -> String {
    let exprs: Vec<String> = columns
        .iter()
        .map(|name| {
            table
                .columns
                .iter()
                .find(|c| &c.name == name)
                .and_then(|c| c.default_sql.as_deref())
                .map_or_else(|| "NULL".to_owned(), |d| format!("({d})"))
        })
        .collect();
    if exprs.is_empty() {
        return "SELECT '[]' AS defaults".to_owned();
    }
    let raw: Vec<String> = (0..exprs.len()).map(|i| format!("d{i}")).collect();
    let selected: Vec<String> = exprs
        .iter()
        .zip(&raw)
        .map(|(e, a)| format!("{e} AS {a}"))
        .collect();
    let converted: Vec<String> = columns
        .iter()
        .zip(&raw)
        .map(|(name, d)| {
            let declared = table
                .columns
                .iter()
                .find(|c| &c.name == name)
                .map_or("", |c| c.declared_type.as_str());
            with_affinity(d, affinity(declared))
        })
        .collect();
    let named: Vec<String> = converted
        .iter()
        .enumerate()
        .map(|(i, e)| format!("{e} AS a{i}"))
        .collect();
    let aliases: Vec<String> = (0..exprs.len()).map(|i| format!("a{i}")).collect();
    // Evaluated once per level: encoding reads each value several times, and
    // a default such as random() would differ between reads.
    format!(
        "SELECT {} AS defaults FROM (SELECT {} FROM (SELECT {}))",
        encoded_array(&aliases),
        named.join(", "),
        selected.join(", ")
    )
}

#[derive(Clone, Copy, PartialEq)]
enum Affinity {
    Integer,
    Text,
    Blob,
    Real,
    Numeric,
}

/// SQLite's rules for the affinity of a declared type, in their order.
fn affinity(declared: &str) -> Affinity {
    let t = declared.to_ascii_uppercase();
    if t.contains("INT") {
        Affinity::Integer
    } else if t.contains("CHAR") || t.contains("CLOB") || t.contains("TEXT") {
        Affinity::Text
    } else if t.contains("BLOB") || t.trim().is_empty() {
        Affinity::Blob
    } else if t.contains("REAL") || t.contains("FLOA") || t.contains("DOUB") {
        Affinity::Real
    } else {
        Affinity::Numeric
    }
}

/// What storing the value `d` in a column of this affinity gives. Text is
/// converted only when it is a well-formed number: comparing a NUMERIC cast
/// with `d` makes SQLite apply numeric affinity to `d`, which succeeds
/// exactly for such text, so the comparison holds exactly then.
fn with_affinity(d: &str, affinity: Affinity) -> String {
    let numeric_text = format!("(typeof({d}) = 'text' AND CAST({d} AS NUMERIC) = {d})");
    match affinity {
        Affinity::Blob => d.to_owned(),
        Affinity::Text => format!(
            "CASE WHEN typeof({d}) IN ('integer', 'real') THEN CAST({d} AS TEXT) ELSE {d} END"
        ),
        Affinity::Real => format!(
            "CASE WHEN typeof({d}) = 'integer' OR {numeric_text} THEN CAST({d} AS REAL) ELSE {d} END"
        ),
        Affinity::Integer | Affinity::Numeric => format!(
            "CASE WHEN {numeric_text} THEN CAST({d} AS NUMERIC) \
             WHEN typeof({d}) = 'real' AND {d} = CAST({d} AS INTEGER) THEN CAST({d} AS INTEGER) \
             ELSE {d} END"
        ),
    }
}

/// A SQL expression that evaluates to exactly `v`, storage class included.
pub fn sql_literal(v: &Value) -> String {
    match v {
        Value::Null => "NULL".to_owned(),
        // The smallest integer has no positive counterpart to negate.
        Value::Int(i64::MIN) => "(-9223372036854775807 - 1)".to_owned(),
        Value::Int(i) => i.to_string(),
        Value::Real(f) if f.is_nan() => "NULL".to_owned(),
        Value::Real(f) if f.is_infinite() => if *f > 0.0 { "9e999" } else { "-9e999" }.to_owned(),
        // Rust prints the shortest text that reads back to the same f64.
        Value::Real(f) => format!("{f:?}"),
        Value::Text(b) => format!("CAST(X'{}' AS TEXT)", hex(b)),
        Value::Blob(b) => format!("X'{}'", hex(b)),
    }
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().fold(String::new(), |mut s, b| {
        let _ = write!(s, "{b:02X}");
        s
    })
}
