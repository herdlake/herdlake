//! What a source returns for a query. Queries Herdlake runs on a source only
//! produce encoded text and integers up to 2^53, because D1 carries numbers
//! as JSON.

use crate::CoreError;

#[derive(Debug, Clone, PartialEq)]
pub enum SqlValue {
    Null,
    Int(i64),
    Real(f64),
    Text(String),
}

/// The result of one statement.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Rows {
    pub columns: Vec<String>,
    pub rows: Vec<Vec<SqlValue>>,
}

impl Rows {
    pub fn get(&self, row: usize, column: &str) -> Option<&SqlValue> {
        let index = self.columns.iter().position(|c| c == column)?;
        self.rows.get(row)?.get(index)
    }

    pub(crate) fn int(&self, row: usize, column: &str) -> Result<i64, CoreError> {
        match self.get(row, column) {
            Some(SqlValue::Int(i)) => Ok(*i),
            // JSON transports may give 3.0 for 3.
            Some(SqlValue::Real(f)) if f.fract() == 0.0 && f.abs() <= 9_007_199_254_740_992.0 => {
                Ok(*f as i64)
            }
            _ => Err(bad(column, "an integer")),
        }
    }

    pub(crate) fn text(&self, row: usize, column: &str) -> Result<&str, CoreError> {
        match self.get(row, column) {
            Some(SqlValue::Text(t)) => Ok(t),
            _ => Err(bad(column, "text")),
        }
    }

    pub(crate) fn opt_text(&self, row: usize, column: &str) -> Result<Option<&str>, CoreError> {
        match self.get(row, column) {
            Some(SqlValue::Null) => Ok(None),
            Some(SqlValue::Text(t)) => Ok(Some(t)),
            _ => Err(bad(column, "text or NULL")),
        }
    }
}

fn bad(column: &str, expected: &str) -> CoreError {
    CoreError::BadResult(format!("column {column} is not {expected}"))
}
