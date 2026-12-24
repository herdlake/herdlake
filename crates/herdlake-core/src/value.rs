//! Lossless text encoding of SQLite values.
//!
//! A row is a JSON array. NULL is `null`; everything else is a string whose
//! prefix names the storage class: `i:` integer, `r:` real, `t:` printable
//! ASCII text, `x:` any other text as hex, `b:` blob as hex.

use crate::CoreError;

/// One SQLite value. Text is kept as bytes because SQLite does not guarantee
/// that it is valid UTF-8.
#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    Null,
    Int(i64),
    Real(f64),
    Text(Vec<u8>),
    Blob(Vec<u8>),
}

pub fn decode_row(encoded: &str) -> Result<Vec<Value>, CoreError> {
    let cells: Vec<Option<String>> =
        serde_json::from_str(encoded).map_err(|e| CoreError::MalformedRow(e.to_string()))?;
    cells
        .into_iter()
        .map(|c| c.map_or(Ok(Value::Null), |c| decode_value(&c)))
        .collect()
}

fn decode_value(cell: &str) -> Result<Value, CoreError> {
    // Cell contents are customer data, so errors name only the prefix.
    let bad = || CoreError::MalformedRow(format!("bad {:?} value", cell.get(..2).unwrap_or("")));
    let (kind, body) = cell.split_once(':').ok_or_else(bad)?;
    match kind {
        "i" => body.parse().map(Value::Int).map_err(|_| bad()),
        "r" => body.parse().map(Value::Real).map_err(|_| bad()),
        "t" => Ok(Value::Text(body.as_bytes().to_vec())),
        "x" => decode_hex(body).map(Value::Text).ok_or_else(bad),
        "b" => decode_hex(body).map(Value::Blob).ok_or_else(bad),
        _ => Err(bad()),
    }
}

fn decode_hex(s: &str) -> Option<Vec<u8>> {
    let digit = |b: u8| (b as char).to_digit(16).map(|d| d as u8);
    let bytes = s.as_bytes();
    if !bytes.len().is_multiple_of(2) {
        return None;
    }
    bytes
        .chunks_exact(2)
        .map(|p| Some(digit(p[0])? << 4 | digit(p[1])?))
        .collect()
}

/// Inverse of [`decode_row`] for one value: `None` is NULL, otherwise the
/// prefixed string. Reals use the shortest text that reads back identically.
pub fn encode_value(v: &Value) -> Option<String> {
    fn hex(b: &[u8]) -> String {
        b.iter().map(|x| format!("{x:02x}")).collect()
    }
    Some(match v {
        Value::Null => return None,
        Value::Int(i) => format!("i:{i}"),
        Value::Real(r) => format!("r:{r:?}"),
        Value::Text(t) => match std::str::from_utf8(t) {
            Ok(s) if s.bytes().all(|b| (b' '..=b'~').contains(&b)) => format!("t:{s}"),
            _ => format!("x:{}", hex(t)),
        },
        Value::Blob(b) => format!("b:{}", hex(b)),
    })
}
