//! Turning raw change rows into values the committer can write.

use std::sync::Arc;

use herdlake_core::{CoreError, Op, RawChange, Value, decode_row};

/// (source name, database name).
pub type DbKey = (Arc<str>, Arc<str>);

/// One change, checked against the table's columns and decoded.
#[derive(Debug, Clone, PartialEq)]
pub struct Decoded {
    pub key: DbKey,
    pub tenant: Arc<str>,
    pub table: Arc<str>,
    pub seq: i64,
    /// Identifies the change at `seq`; stored with the read position so a
    /// restored database can be told apart.
    pub nonce: String,
    pub op: Op,
    /// Encoded primary key.
    pub pk: String,
    /// Source column names of `row`, in row order.
    pub cols: Arc<[String]>,
    /// Encoded row as recorded; none for deletes and for rechecks of rows
    /// that no longer exist.
    pub row: Option<String>,
    /// `row` decoded, one value per entry of `cols`.
    pub values: Option<Vec<Value>>,
    pub schema_ver: i64,
    pub ts_ms: i64,
}

impl Decoded {
    /// Whether the change removes the row: a delete, or a recheck that
    /// found no row.
    pub fn removes(&self) -> bool {
        self.values.is_none()
    }

    /// The memory the change holds, roughly; what [`crate::Buffer`] counts.
    pub fn approx_bytes(&self) -> usize {
        let values: usize = self.values.as_ref().map_or(0, |v| {
            v.iter()
                .map(|x| {
                    32 + match x {
                        Value::Text(b) | Value::Blob(b) => b.len(),
                        _ => 0,
                    }
                })
                .sum()
        });
        160 + self.table.len()
            + self.nonce.len()
            + self.pk.len()
            + self.row.as_ref().map_or(0, String::len)
            + values
    }
}

/// Source columns of a table at a schema version, `None` when unknown.
pub type ColsFor<'a> = dyn Fn(&str, i64) -> Option<Arc<[String]>> + 'a;

/// Why a change cannot be decoded. Messages never hold row contents.
#[derive(Debug, thiserror::Error)]
pub enum DecodeError {
    #[error("no columns known for table {table:?} at schema version {schema_ver}")]
    UnknownSchema { table: String, schema_ver: i64 },
    #[error("row of table {table:?} has {got} values for {expected} columns")]
    Width {
        table: String,
        expected: usize,
        got: usize,
    },
    #[error("an insert or update of table {0:?} carries no row")]
    MissingRow(String),
    #[error(transparent)]
    Malformed(#[from] CoreError),
}

/// Decodes `raw`. `cols_for(table, schema_ver)` gives the source columns of
/// a table at a schema version. A change without a row needs no columns;
/// it gets the known ones, or none.
pub fn decode(
    key: DbKey,
    tenant: Arc<str>,
    cols_for: &ColsFor<'_>,
    raw: RawChange,
) -> Result<Decoded, DecodeError> {
    decode_row(&raw.pk)?;
    let cols = cols_for(&raw.table, raw.schema_ver);
    let row = match raw.op {
        // A delete never carries a row; ignore one if a writer sent it.
        Op::Delete => None,
        Op::Insert | Op::Update if raw.row.is_none() => {
            return Err(DecodeError::MissingRow(raw.table));
        }
        _ => raw.row,
    };
    let (cols, values) = match (&row, cols) {
        (None, cols) => (cols.unwrap_or_else(|| Arc::from(Vec::new())), None),
        (Some(_), None) => {
            return Err(DecodeError::UnknownSchema {
                table: raw.table,
                schema_ver: raw.schema_ver,
            });
        }
        (Some(row), Some(cols)) => {
            let values = decode_row(row)?;
            if values.len() != cols.len() {
                return Err(DecodeError::Width {
                    table: raw.table,
                    expected: cols.len(),
                    got: values.len(),
                });
            }
            (cols, Some(values))
        }
    };
    Ok(Decoded {
        key,
        tenant,
        table: Arc::from(raw.table.as_str()),
        seq: raw.seq,
        nonce: raw.nonce,
        op: raw.op,
        pk: raw.pk,
        cols,
        row,
        values,
        schema_ver: raw.schema_ver,
        ts_ms: raw.ts_ms,
    })
}
