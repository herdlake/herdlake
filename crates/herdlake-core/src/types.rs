//! Lake column types and the conversion of SQLite values into them.

use crate::value::{Value, encode_value};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LakeType {
    BigInt,
    Double,
    Varchar,
    Blob,
}

impl LakeType {
    pub fn sql(self) -> &'static str {
        match self {
            LakeType::BigInt => "BIGINT",
            LakeType::Double => "DOUBLE",
            LakeType::Varchar => "VARCHAR",
            LakeType::Blob => "BLOB",
        }
    }

    /// Parses a type name as written in the config (case-insensitive).
    pub fn parse(s: &str) -> Option<Self> {
        match s.trim().to_ascii_uppercase().as_str() {
            "BIGINT" => Some(LakeType::BigInt),
            "DOUBLE" => Some(LakeType::Double),
            "VARCHAR" => Some(LakeType::Varchar),
            "BLOB" => Some(LakeType::Blob),
            _ => None,
        }
    }
}

/// SQLite's affinity rules, except that NUMERIC affinity (which can store
/// anything) yields `None` so the caller infers from the data.
pub fn declared_type(decl: &str) -> Option<LakeType> {
    let d = decl.to_ascii_uppercase();
    if d.contains("INT") {
        Some(LakeType::BigInt)
    } else if d.contains("CHAR") || d.contains("CLOB") || d.contains("TEXT") {
        Some(LakeType::Varchar)
    } else if d.contains("BLOB") {
        Some(LakeType::Blob)
    } else if d.contains("REAL") || d.contains("FLOA") || d.contains("DOUB") {
        Some(LakeType::Double)
    } else {
        None
    }
}

pub fn inferred_type<'a>(samples: impl IntoIterator<Item = &'a Value>) -> LakeType {
    let (mut seen, mut all_int, mut all_num, mut all_blob) = (false, true, true, true);
    for v in samples {
        match v {
            Value::Null => continue,
            Value::Int(_) => all_blob = false,
            Value::Real(_) => {
                all_int = false;
                all_blob = false;
            }
            Value::Blob(_) => {
                all_int = false;
                all_num = false;
            }
            Value::Text(_) => {
                all_int = false;
                all_num = false;
                all_blob = false;
            }
        }
        seen = true;
    }
    match (seen, all_int, all_num, all_blob) {
        (true, true, _, _) => LakeType::BigInt,
        (true, false, true, _) => LakeType::Double,
        (true, _, _, true) => LakeType::Blob,
        _ => LakeType::Varchar,
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum Cell {
    Null,
    Int(i64),
    Double(f64),
    Text(String),
    Blob(Vec<u8>),
}

const MAX_EXACT: u64 = 1 << 53;

/// `None` means the value does not fit; the caller writes NULL and records
/// the original in `_hl_mismatch`. Values are never altered to fit.
pub fn convert(v: &Value, t: LakeType) -> Option<Cell> {
    match (v, t) {
        (Value::Null, _) => Some(Cell::Null),
        (Value::Int(i), LakeType::BigInt) => Some(Cell::Int(*i)),
        (Value::Int(i), LakeType::Double) => {
            (i.unsigned_abs() <= MAX_EXACT).then_some(Cell::Double(*i as f64))
        }
        (Value::Int(i), LakeType::Varchar) => Some(Cell::Text(i.to_string())),
        (Value::Real(r), LakeType::Double) => Some(Cell::Double(*r)),
        (Value::Real(r), LakeType::Varchar) => Some(Cell::Text(real_text(*r))),
        (Value::Text(b), LakeType::Varchar) => std::str::from_utf8(b)
            .ok()
            .map(|s| Cell::Text(s.to_owned())),
        (Value::Blob(b), LakeType::Blob) => Some(Cell::Blob(b.clone())),
        _ => None,
    }
}

/// Shortest decimal that reads back to the same f64, always showing it is a
/// real (`1.0`, `-0.0`). Infinities are `Inf` and `-Inf` as SQLite prints them.
fn real_text(r: f64) -> String {
    if r.is_nan() {
        "NaN".to_owned()
    } else if r.is_infinite() {
        if r > 0.0 { "Inf" } else { "-Inf" }.to_owned()
    } else {
        let s = r.to_string();
        if s.contains('.') { s } else { format!("{s}.0") }
    }
}

/// `{"column": "encoded value"}` with the encoding of [`encode_value`].
pub fn mismatch_json(cells: &[(String, Value)]) -> String {
    let mut out = String::from("{");
    for (i, (name, v)) in cells.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        out.push_str(&serde_json::to_string(name).expect("string serializes"));
        out.push(':');
        out.push_str(&serde_json::to_string(&encode_value(v)).expect("option serializes"));
    }
    out.push('}');
    out
}
