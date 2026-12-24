//! Results as JSON and as an Arrow IPC stream.
//!
//! JSON values: integers within +-(2^53 - 1) are numbers and larger ones
//! strings, so no client loses digits; NaN and the infinities of floating
//! point columns are the strings `"NaN"`, `"Infinity"` and `"-Infinity"`;
//! BLOBs are base64; dates and times are ISO 8601 strings; every other type
//! is its text form.

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use chrono::{DateTime, SecondsFormat, Utc};
use duckdb::arrow::array::{
    Array, ArrayRef, AsArray, BinaryArray, BinaryViewArray, FixedSizeBinaryArray, LargeBinaryArray,
    LargeStringArray, StringArray, StringViewArray,
};
use duckdb::arrow::datatypes::{
    DataType, Decimal128Type, Decimal256Type, Float16Type, Float32Type, Float64Type, Int8Type,
    Int16Type, Int32Type, Int64Type, IntervalMonthDayNanoType, IntervalUnit, TimeUnit, UInt8Type,
    UInt16Type, UInt32Type, UInt64Type,
};
use duckdb::arrow::error::ArrowError;
use duckdb::arrow::util::display::{ArrayFormatter, FormatOptions};
use serde_json::{Map, Number, Value, json};

use crate::QueryResult;

/// The largest integer every JSON reader holds exactly (2^53 - 1).
const SAFE_INT: i128 = 9_007_199_254_740_991;

/// `{"columns": [{"name", "type"}], "rows": [[...]], "truncated": bool}`.
pub fn to_json(result: &QueryResult) -> Value {
    let columns: Vec<Value> = result
        .schema
        .fields()
        .iter()
        .map(|f| json!({ "name": f.name(), "type": type_name(f.data_type()) }))
        .collect();
    let mut rows = Vec::new();
    for batch in &result.batches {
        let encoders: Vec<Column<'_>> = batch.columns().iter().map(Column::new).collect();
        for r in 0..batch.num_rows() {
            rows.push(Value::Array(encoders.iter().map(|c| c.value(r)).collect()));
        }
    }
    let mut out = Map::new();
    out.insert("columns".to_owned(), Value::Array(columns));
    out.insert("rows".to_owned(), Value::Array(rows));
    out.insert("truncated".to_owned(), Value::Bool(result.truncated));
    if let Some(as_of) = &result.as_of {
        let time =
            |t: &Option<DateTime<Utc>>| t.map_or(Value::Null, |t| Value::String(as_of_text(t)));
        let sources: Map<String, Value> = as_of
            .sources
            .iter()
            .map(|(s, t)| (s.clone(), time(t)))
            .collect();
        out.insert(
            "as_of".to_owned(),
            json!({ "overall": time(&as_of.overall), "sources": sources }),
        );
    }
    Value::Object(out)
}

/// A time of [`crate::AsOf`] as text: RFC 3339 in UTC to the millisecond,
/// such as `2026-12-22T01:02:03.456Z`.
pub fn as_of_text(t: DateTime<Utc>) -> String {
    t.to_rfc3339_opts(SecondsFormat::Millis, true)
}

/// The result as an Arrow IPC stream: the schema, then every batch. The
/// stream does not say whether the result was cut off; HTTP sends that in
/// a header.
pub fn try_to_arrow_ipc(result: &QueryResult) -> Result<Vec<u8>, ArrowError> {
    let mut writer = arrow_ipc::writer::StreamWriter::try_new(Vec::new(), &result.schema)?;
    for batch in &result.batches {
        writer.write(batch)?;
    }
    writer.finish()?;
    writer.into_inner()
}

/// [`try_to_arrow_ipc`] for results of the query engine, whose column
/// types the IPC format always holds.
pub fn to_arrow_ipc(result: &QueryResult) -> Vec<u8> {
    try_to_arrow_ipc(result).expect("Arrow IPC holds every type DuckDB exports")
}

/// DuckDB's name for the type a column was exported as.
fn type_name(t: &DataType) -> String {
    match t {
        DataType::Null => "NULL".to_owned(),
        DataType::Boolean => "BOOLEAN".to_owned(),
        DataType::Int8 => "TINYINT".to_owned(),
        DataType::Int16 => "SMALLINT".to_owned(),
        DataType::Int32 => "INTEGER".to_owned(),
        DataType::Int64 => "BIGINT".to_owned(),
        DataType::UInt8 => "UTINYINT".to_owned(),
        DataType::UInt16 => "USMALLINT".to_owned(),
        DataType::UInt32 => "UINTEGER".to_owned(),
        DataType::UInt64 => "UBIGINT".to_owned(),
        DataType::Float16 | DataType::Float32 => "FLOAT".to_owned(),
        DataType::Float64 => "DOUBLE".to_owned(),
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => "VARCHAR".to_owned(),
        DataType::Binary
        | DataType::LargeBinary
        | DataType::BinaryView
        | DataType::FixedSizeBinary(_) => "BLOB".to_owned(),
        DataType::Date32 | DataType::Date64 => "DATE".to_owned(),
        DataType::Time32(_) | DataType::Time64(_) => "TIME".to_owned(),
        DataType::Timestamp(_, None) => "TIMESTAMP".to_owned(),
        DataType::Timestamp(_, Some(_)) => "TIMESTAMP WITH TIME ZONE".to_owned(),
        DataType::Interval(_) | DataType::Duration(_) => "INTERVAL".to_owned(),
        // DuckDB exports HUGEINT as DECIMAL(38,0).
        DataType::Decimal128(38, 0) => "HUGEINT".to_owned(),
        DataType::Decimal32(p, s)
        | DataType::Decimal64(p, s)
        | DataType::Decimal128(p, s)
        | DataType::Decimal256(p, s) => format!("DECIMAL({p},{s})"),
        DataType::List(f)
        | DataType::LargeList(f)
        | DataType::ListView(f)
        | DataType::LargeListView(f) => format!("{}[]", type_name(f.data_type())),
        DataType::FixedSizeList(f, n) => format!("{}[{n}]", type_name(f.data_type())),
        DataType::Struct(fields) => {
            let inner: Vec<String> = fields
                .iter()
                .map(|f| format!("\"{}\" {}", f.name(), type_name(f.data_type())))
                .collect();
            format!("STRUCT({})", inner.join(", "))
        }
        DataType::Map(entries, _) => match entries.data_type() {
            DataType::Struct(kv) if kv.len() == 2 => format!(
                "MAP({}, {})",
                type_name(kv[0].data_type()),
                type_name(kv[1].data_type())
            ),
            other => format!("MAP({other})"),
        },
        DataType::Dictionary(_, v) => type_name(v),
        other => other.to_string(),
    }
}

/// Encodes the values of one column.
pub(crate) struct Column<'a> {
    array: &'a ArrayRef,
    /// The text form, for the types without a rule of their own.
    text: Option<ArrayFormatter<'a>>,
}

/// ISO 8601 with a `T`, fractional seconds only when present.
const TIMESTAMP_FORMAT: &str = "%Y-%m-%dT%H:%M:%S%.f";
const TIMESTAMP_TZ_FORMAT: &str = "%Y-%m-%dT%H:%M:%S%.f%:z";

impl<'a> Column<'a> {
    pub(crate) fn new(array: &'a ArrayRef) -> Self {
        let options = FormatOptions::new()
            .with_null("")
            .with_timestamp_format(Some(TIMESTAMP_FORMAT))
            .with_timestamp_tz_format(Some(TIMESTAMP_TZ_FORMAT));
        let text = ArrayFormatter::try_new(array.as_ref(), &options).ok();
        Self { array, text }
    }

    fn value(&self, row: usize) -> Value {
        let a = self.array;
        if a.is_null(row) {
            return Value::Null;
        }
        match a.data_type() {
            DataType::Null => Value::Null,
            DataType::Boolean => Value::Bool(a.as_boolean().value(row)),
            DataType::Int8 => int(a.as_primitive::<Int8Type>().value(row).into()),
            DataType::Int16 => int(a.as_primitive::<Int16Type>().value(row).into()),
            DataType::Int32 => int(a.as_primitive::<Int32Type>().value(row).into()),
            DataType::Int64 => int(a.as_primitive::<Int64Type>().value(row).into()),
            DataType::UInt8 => int(a.as_primitive::<UInt8Type>().value(row).into()),
            DataType::UInt16 => int(a.as_primitive::<UInt16Type>().value(row).into()),
            DataType::UInt32 => int(a.as_primitive::<UInt32Type>().value(row).into()),
            DataType::UInt64 => int(a.as_primitive::<UInt64Type>().value(row).into()),
            DataType::Float16 => float(f64::from(a.as_primitive::<Float16Type>().value(row))),
            DataType::Float32 => {
                let v = a.as_primitive::<Float32Type>().value(row);
                // The shortest text of the f32, not the widened f64
                // (0.1 rather than 0.10000000149011612).
                if v.is_finite() {
                    float(v.to_string().parse().unwrap_or(f64::from(v)))
                } else {
                    float(f64::from(v))
                }
            }
            DataType::Float64 => float(a.as_primitive::<Float64Type>().value(row)),
            DataType::Decimal128(_, 0) => int(a.as_primitive::<Decimal128Type>().value(row)),
            DataType::Decimal256(_, 0) => {
                match a.as_primitive::<Decimal256Type>().value(row).to_i128() {
                    Some(v) => int(v),
                    None => self.text(row),
                }
            }
            DataType::Utf8 => string(
                a.as_any()
                    .downcast_ref::<StringArray>()
                    .map(|s| s.value(row)),
            ),
            DataType::LargeUtf8 => string(
                a.as_any()
                    .downcast_ref::<LargeStringArray>()
                    .map(|s| s.value(row)),
            ),
            DataType::Utf8View => string(
                a.as_any()
                    .downcast_ref::<StringViewArray>()
                    .map(|s| s.value(row)),
            ),
            DataType::Binary => bytes(
                a.as_any()
                    .downcast_ref::<BinaryArray>()
                    .map(|b| b.value(row)),
            ),
            DataType::LargeBinary => bytes(
                a.as_any()
                    .downcast_ref::<LargeBinaryArray>()
                    .map(|b| b.value(row)),
            ),
            DataType::BinaryView => bytes(
                a.as_any()
                    .downcast_ref::<BinaryViewArray>()
                    .map(|b| b.value(row)),
            ),
            DataType::FixedSizeBinary(_) => bytes(
                a.as_any()
                    .downcast_ref::<FixedSizeBinaryArray>()
                    .map(|b| b.value(row)),
            ),
            DataType::Interval(IntervalUnit::MonthDayNano) => {
                let v = a.as_primitive::<IntervalMonthDayNanoType>().value(row);
                Value::String(interval_text(v.months, v.days, v.nanoseconds / 1000))
            }
            DataType::Duration(unit) => {
                let n = a.as_primitive::<Int64Type>().value(row);
                let micros = match unit {
                    TimeUnit::Second => n.saturating_mul(1_000_000),
                    TimeUnit::Millisecond => n.saturating_mul(1000),
                    TimeUnit::Microsecond => n,
                    TimeUnit::Nanosecond => n / 1000,
                };
                Value::String(interval_text(0, 0, micros))
            }
            _ => self.text(row),
        }
    }

    /// The value as text: strings as they are, other JSON values in their
    /// JSON text (numbers, booleans); `None` for NULL. The Postgres
    /// protocol sends the types it has no rule for this way.
    pub(crate) fn text_form(&self, row: usize) -> Option<String> {
        match self.value(row) {
            Value::Null => None,
            Value::String(s) => Some(s),
            other => Some(other.to_string()),
        }
    }

    fn text(&self, row: usize) -> Value {
        match &self.text {
            Some(f) => Value::String(f.value(row).to_string()),
            None => Value::Null,
        }
    }
}

fn int(v: i128) -> Value {
    if (-SAFE_INT..=SAFE_INT).contains(&v) {
        // Within +-(2^53 - 1), so it fits an i64.
        Value::Number(Number::from(v as i64))
    } else {
        Value::String(v.to_string())
    }
}

fn float(v: f64) -> Value {
    if v.is_nan() {
        Value::String("NaN".to_owned())
    } else if v.is_infinite() {
        Value::String(if v > 0.0 { "Infinity" } else { "-Infinity" }.to_owned())
    } else {
        Number::from_f64(v).map_or(Value::Null, Value::Number)
    }
}

fn string(v: Option<&str>) -> Value {
    v.map_or(Value::Null, |s| Value::String(s.to_owned()))
}

fn bytes(v: Option<&[u8]>) -> Value {
    v.map_or(Value::Null, |b| Value::String(BASE64.encode(b)))
}

/// DuckDB's text form of an interval: `1 year 2 months 3 days 04:05:06.5`,
/// `00:00:00` when empty.
fn interval_text(months: i32, days: i32, micros: i64) -> String {
    let mut parts = Vec::new();
    let unit = |n: i64, one: &str| {
        if n.abs() == 1 {
            format!("{n} {one}")
        } else {
            format!("{n} {one}s")
        }
    };
    let (years, months) = (months / 12, months % 12);
    if years != 0 {
        parts.push(unit(years.into(), "year"));
    }
    if months != 0 {
        parts.push(unit(months.into(), "month"));
    }
    if days != 0 {
        parts.push(unit(days.into(), "day"));
    }
    if micros != 0 || parts.is_empty() {
        let sign = if micros < 0 { "-" } else { "" };
        let m = micros.unsigned_abs();
        let (h, rest) = (m / 3_600_000_000, m % 3_600_000_000);
        let (min, rest) = (rest / 60_000_000, rest % 60_000_000);
        let (s, frac) = (rest / 1_000_000, rest % 1_000_000);
        let mut t = format!("{sign}{h:02}:{min:02}:{s:02}");
        if frac != 0 {
            let f = format!("{frac:06}");
            t.push('.');
            t.push_str(f.trim_end_matches('0'));
        }
        parts.push(t);
    }
    parts.join(" ")
}

#[cfg(test)]
mod tests {
    use super::interval_text;

    #[test]
    fn intervals_read_like_duckdb() {
        assert_eq!(interval_text(0, 0, 0), "00:00:00");
        assert_eq!(
            interval_text(14, 3, 14_706_500_000),
            "1 year 2 months 3 days 04:05:06.5"
        );
        assert_eq!(interval_text(1, 1, 0), "1 month 1 day");
        assert_eq!(interval_text(0, 0, -1_000_001), "-00:00:01.000001");
        assert_eq!(interval_text(-24, -2, 0), "-2 years -2 days");
    }
}
