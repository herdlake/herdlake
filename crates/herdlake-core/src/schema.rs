//! Table definitions, read through plain catalog queries so that any driver
//! can supply the rows. Result columns have distinct names because the D1
//! binding returns rows as objects keyed by name. `_cf_` tables are filtered
//! in SQL because hosted D1 rejects any pragma that touches them.

use serde::{Deserialize, Serialize};

/// Tables of every kind, plus the triggers Herdlake installed earlier.
pub const OBJECTS_SQL: &str = "SELECT name, type AS kind, wr AS without_rowid FROM pragma_table_list \
     WHERE schema = 'main' AND type IN ('table', 'virtual', 'shadow') \
     UNION ALL SELECT name, 'trigger', 0 FROM sqlite_schema \
     WHERE type = 'trigger' AND substr(name, 1, 10) = '_herdlake_'";

/// Ordinary tables only: a pragma on a virtual table whose module the
/// connection lacks fails the whole query.
pub const COLUMNS_SQL: &str = "SELECT m.name AS tbl, c.name AS name, c.type AS declared_type, \
     c.\"notnull\" AS not_null, c.pk AS pk, c.hidden AS hidden, c.dflt_value AS default_sql \
     FROM pragma_table_list AS m, pragma_table_xinfo(m.name) AS c \
     WHERE m.schema = 'main' AND m.type = 'table' AND substr(m.name, 1, 4) <> '_cf_' ORDER BY m.name, c.cid";

/// Unique indexes only.
pub const INDEXES_SQL: &str = "SELECT m.name AS tbl, i.name AS name, i.origin AS origin, i.partial AS partial \
     FROM pragma_table_list AS m, pragma_index_list(m.name) AS i \
     WHERE m.schema = 'main' AND m.type = 'table' AND substr(m.name, 1, 4) <> '_cf_' AND i.\"unique\" = 1 ORDER BY m.name, i.name";

/// Key columns of unique indexes. The column name is NULL for expressions.
pub const INDEX_COLUMNS_SQL: &str = "SELECT i.name AS idx, x.name AS col, x.coll AS collation \
     FROM pragma_table_list AS m, pragma_index_list(m.name) AS i, pragma_index_xinfo(i.name) AS x \
     WHERE m.schema = 'main' AND m.type = 'table' AND substr(m.name, 1, 4) <> '_cf_' AND i.\"unique\" = 1 AND x.key = 1 ORDER BY i.name, x.seqno";

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SchemaRows {
    pub objects: Vec<ObjectRow>,
    pub columns: Vec<ColumnRow>,
    pub indexes: Vec<IndexRow>,
    pub index_columns: Vec<IndexColumnRow>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ObjectRow {
    pub name: String,
    pub kind: String,
    pub without_rowid: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ColumnRow {
    pub table: String,
    pub name: String,
    pub declared_type: String,
    pub not_null: i64,
    /// 1-based position in the primary key, 0 when not part of it.
    pub pk: i64,
    pub hidden: i64,
    /// The `DEFAULT` expression as written, if any.
    #[serde(default)]
    pub default_sql: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IndexRow {
    pub table: String,
    pub name: String,
    pub origin: String,
    pub partial: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IndexColumnRow {
    pub index: String,
    pub column: Option<String>,
    pub collation: String,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Table {
    pub name: String,
    /// Stored columns in table order; generated columns are left out.
    pub columns: Vec<Column>,
    pub pk: Vec<String>,
    /// No declared primary key: rows are identified by rowid.
    pub rowid_pk: bool,
    /// Unique keys through which a REPLACE can remove a different row.
    pub unique: Vec<Vec<UniqueColumn>>,
    /// A rowid alias no column hides; None for WITHOUT ROWID tables.
    pub rowid_alias: Option<&'static str>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Column {
    pub name: String,
    pub declared_type: String,
    /// The `DEFAULT` expression as written. Not part of the fingerprint:
    /// a changed default does not change what the triggers capture.
    #[serde(skip)]
    pub default_sql: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct UniqueColumn {
    pub name: String,
    pub collation: String,
}

#[derive(Debug, Clone, Default)]
pub struct SchemaReport {
    pub tables: Vec<Table>,
    /// Tables that cannot be captured, with the reason.
    pub skipped: Vec<(String, String)>,
    pub warnings: Vec<String>,
    /// Changes whenever the captured tables change shape.
    pub fingerprint: String,
    /// Herdlake triggers already present in the database.
    pub installed_triggers: Vec<String>,
}

pub fn parse_schema(rows: &SchemaRows) -> SchemaReport {
    let mut report = SchemaReport::default();
    // Shadow tables of a module the connection lacks are listed as tables.
    let virtual_prefixes: Vec<String> = rows
        .objects
        .iter()
        .filter(|o| o.kind == "virtual")
        .map(|o| format!("{}_", o.name))
        .collect();
    for object in &rows.objects {
        let name = &object.name;
        match object.kind.as_str() {
            "trigger" => report.installed_triggers.push(name.clone()),
            _ if is_internal(name) => {}
            "table"
                if virtual_prefixes
                    .iter()
                    .any(|p| name.starts_with(p.as_str())) =>
            {
                report.skipped.push((
                    name.clone(),
                    "probably a shadow table of a virtual table".to_owned(),
                ));
            }
            "table" => match parse_table(rows, object, &mut report.warnings) {
                Ok(table) => report.tables.push(table),
                Err(reason) => report.skipped.push((name.clone(), reason)),
            },
            kind => report.skipped.push((name.clone(), format!("{kind} table"))),
        }
    }
    report.tables.sort_by(|a, b| a.name.cmp(&b.name));
    report.fingerprint = fingerprint(&report.tables);
    report
}

fn is_internal(name: &str) -> bool {
    let lower = name.to_ascii_lowercase();
    ["sqlite_", "_cf_", "_herdlake_"]
        .iter()
        .any(|p| lower.starts_with(p))
}

fn parse_table(
    rows: &SchemaRows,
    object: &ObjectRow,
    warnings: &mut Vec<String>,
) -> Result<Table, String> {
    let name = &object.name;
    let all: Vec<&ColumnRow> = rows.columns.iter().filter(|c| &c.table == name).collect();
    let mut pk: Vec<&ColumnRow> = all.iter().copied().filter(|c| c.pk > 0).collect();
    pk.sort_by_key(|c| c.pk);

    let without_rowid = object.without_rowid != 0;
    let rowid_alias = if without_rowid {
        None
    } else {
        ["rowid", "_rowid_", "oid"]
            .into_iter()
            .find(|a| !all.iter().any(|c| c.name.eq_ignore_ascii_case(a)))
    };
    if pk.is_empty() && rowid_alias.is_none() {
        return Err("no primary key, and columns hide every rowid alias".to_owned());
    }

    let indexes: Vec<&IndexRow> = rows.indexes.iter().filter(|i| &i.table == name).collect();
    // An INTEGER PRIMARY KEY is the rowid itself and has no index of its own.
    let has_pk_index = indexes.iter().any(|i| i.origin == "pk");
    if has_pk_index && !without_rowid && pk.iter().any(|c| c.not_null == 0) {
        warnings.push(format!(
            "{name}: the primary key allows NULL; rows with a NULL key cannot be told apart"
        ));
    }

    let mut unique = Vec::new();
    for index in indexes {
        let keys: Vec<&IndexColumnRow> = rows
            .index_columns
            .iter()
            .filter(|c| c.index == index.name)
            .collect();
        let columns: Option<Vec<UniqueColumn>> = keys
            .iter()
            .map(|k| {
                let name = k.column.clone()?;
                Some(UniqueColumn {
                    name,
                    collation: k.collation.clone(),
                })
            })
            .collect();
        let Some(columns) = columns.filter(|_| index.partial == 0) else {
            warnings.push(format!(
                "{name}: REPLACE through unique index {} (partial or on an expression) can delete rows unnoticed",
                index.name
            ));
            continue;
        };
        // Replacing a row by an identical key is an ordinary overwrite. Only
        // keys that can be equal without being identical need a re-read.
        let exact = columns.iter().all(|c| {
            c.collation.eq_ignore_ascii_case("BINARY")
                && all
                    .iter()
                    .any(|a| a.name == c.name && has_fixed_class(&a.declared_type))
        });
        if index.origin != "pk" || !exact {
            unique.push(columns);
        }
    }

    Ok(Table {
        name: name.clone(),
        columns: all
            .iter()
            .filter(|c| c.hidden == 0)
            .map(|c| Column {
                name: c.name.clone(),
                declared_type: c.declared_type.clone(),
                default_sql: c.default_sql.clone(),
            })
            .collect(),
        rowid_pk: pk.is_empty(),
        pk: pk.iter().map(|c| c.name.clone()).collect(),
        unique,
        rowid_alias,
    })
}

/// False for columns without type affinity, where 1 and 1.0 stay distinct
/// values yet compare equal.
fn has_fixed_class(declared_type: &str) -> bool {
    let upper = declared_type.trim().to_ascii_uppercase();
    // A STRICT table's ANY column keeps every value as given.
    !upper.is_empty() && !upper.contains("BLOB") && upper != "ANY"
}

/// FNV-1a over the serialized tables. Not a security boundary.
fn fingerprint(tables: &[Table]) -> String {
    let json = serde_json::to_string(tables).expect("plain structs always serialize");
    let hash = json.bytes().fold(0xcbf2_9ce4_8422_2325_u64, |h, b| {
        (h ^ u64::from(b)).wrapping_mul(0x0100_0000_01b3)
    });
    format!("{hash:016x}")
}
