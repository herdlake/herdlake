//! Result columns as Postgres types, values in the text and the binary
//! format, and query parameters as SQL literals.
//!
//! Column types: the integer family (BIGINT, INTEGER, SMALLINT, TINYINT and
//! the unsigned ones up to UINTEGER) is `int8`; DOUBLE and FLOAT `float8`;
//! DECIMAL (and HUGEINT and UBIGINT, which do not fit `int8`) `numeric`;
//! VARCHAR `text`; BLOB `bytea`; BOOLEAN `bool`; DATE `date`; TIMESTAMP
//! `timestamp`; TIMESTAMP WITH TIME ZONE `timestamptz` (in UTC, the
//! session time zone the server reports); every other type `text`, in
//! DuckDB's text form.

use std::collections::VecDeque;
use std::sync::Arc;

use bytes::{BufMut, BytesMut};
use chrono::{DateTime, Datelike, NaiveDate, NaiveDateTime, Timelike};
use duckdb::arrow::array::{Array, ArrayRef, AsArray};
use duckdb::arrow::datatypes::{
    DataType, Date32Type, Date64Type, Float16Type, Float32Type, Float64Type, Int8Type, Int16Type,
    Int32Type, Int64Type, Schema, TimeUnit, TimestampMicrosecondType, TimestampMillisecondType,
    TimestampNanosecondType, TimestampSecondType, UInt8Type, UInt16Type, UInt32Type, UInt64Type,
};
use duckdb::arrow::record_batch::RecordBatch;
use pgwire::api::Type;
use pgwire::api::results::{FieldFormat, FieldInfo};
use pgwire::error::{ErrorInfo, PgWireResult};
use pgwire::messages::data::DataRow;

use crate::encode::Column;

/// Days from 1970-01-01 to 2000-01-01, the Postgres epoch.
const PG_EPOCH_DAYS: i64 = 10_957;
/// Microseconds from 1970-01-01 to 2000-01-01.
const PG_EPOCH_MICROS: i64 = PG_EPOCH_DAYS * 86_400_000_000;

/// The Postgres type a result column is sent as.
pub(crate) fn pg_type(t: &DataType) -> Type {
    match t {
        DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32 => Type::INT8,
        DataType::UInt64
        | DataType::Decimal32(..)
        | DataType::Decimal64(..)
        | DataType::Decimal128(..)
        | DataType::Decimal256(..) => Type::NUMERIC,
        DataType::Float16 | DataType::Float32 | DataType::Float64 => Type::FLOAT8,
        DataType::Binary
        | DataType::LargeBinary
        | DataType::BinaryView
        | DataType::FixedSizeBinary(_) => Type::BYTEA,
        DataType::Boolean => Type::BOOL,
        DataType::Date32 | DataType::Date64 => Type::DATE,
        DataType::Timestamp(_, None) => Type::TIMESTAMP,
        DataType::Timestamp(_, Some(_)) => Type::TIMESTAMPTZ,
        _ => Type::TEXT,
    }
}

/// The field descriptions of a result, with the format of each column.
pub(crate) fn fields(schema: &Schema, format: impl Fn(usize) -> FieldFormat) -> Vec<FieldInfo> {
    schema
        .fields()
        .iter()
        .enumerate()
        .map(|(i, f)| {
            FieldInfo::new(
                f.name().clone(),
                None,
                None,
                pg_type(f.data_type()),
                format(i),
            )
        })
        .collect()
}

/// The rows of a result as data rows; after the last one, `end` if given
/// (the row limit error).
pub(crate) struct Rows {
    batches: std::vec::IntoIter<RecordBatch>,
    fields: Arc<Vec<FieldInfo>>,
    ready: VecDeque<DataRow>,
    end: Option<Box<ErrorInfo>>,
}

impl Rows {
    pub(crate) fn new(
        batches: Vec<RecordBatch>,
        fields: Arc<Vec<FieldInfo>>,
        end: Option<Box<ErrorInfo>>,
    ) -> Self {
        Self {
            batches: batches.into_iter(),
            fields,
            ready: VecDeque::new(),
            end,
        }
    }
}

impl Iterator for Rows {
    type Item = PgWireResult<DataRow>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            if let Some(row) = self.ready.pop_front() {
                return Some(Ok(row));
            }
            match self.batches.next() {
                Some(batch) => encode_batch(&batch, &self.fields, &mut self.ready),
                None => {
                    return self
                        .end
                        .take()
                        .map(|e| Err(pgwire::error::PgWireError::UserError(e)));
                }
            }
        }
    }
}

fn encode_batch(batch: &RecordBatch, fields: &[FieldInfo], out: &mut VecDeque<DataRow>) {
    let columns: Vec<(&ArrayRef, Column<'_>)> = batch
        .columns()
        .iter()
        .map(|a| (a, Column::new(a)))
        .collect();
    for row in 0..batch.num_rows() {
        let mut buf = BytesMut::with_capacity(16 * columns.len());
        for (i, (array, text)) in columns.iter().enumerate() {
            let (ty, format) = fields.get(i).map_or((Type::TEXT, FieldFormat::Text), |f| {
                (f.datatype().clone(), f.format())
            });
            encode_value(array, text, &ty, format, row, &mut buf);
        }
        out.push_back(DataRow::new(buf, columns.len() as i16));
    }
}

/// Writes one value with its length prefix, -1 for NULL.
fn encode_value(
    array: &ArrayRef,
    text: &Column<'_>,
    ty: &Type,
    format: FieldFormat,
    row: usize,
    buf: &mut BytesMut,
) {
    // A NULL-typed column has no null buffer, yet every value is NULL.
    if array.is_null(row) || *array.data_type() == DataType::Null {
        buf.put_i32(-1);
        return;
    }
    let binary = format == FieldFormat::Binary;
    let mut put = |bytes: &[u8]| {
        buf.put_i32(bytes.len() as i32);
        buf.put_slice(bytes);
    };
    match *ty {
        Type::INT8 => {
            let v = int_value(array, row).unwrap_or_default();
            if binary {
                put(&v.to_be_bytes());
            } else {
                put(v.to_string().as_bytes());
            }
        }
        Type::FLOAT8 => {
            let v = float_value(array, row).unwrap_or_default();
            if binary {
                put(&v.to_be_bytes());
            } else {
                put(float_text(v).as_bytes());
            }
        }
        Type::NUMERIC => {
            let t = match array.data_type() {
                DataType::UInt64 => array.as_primitive::<UInt64Type>().value(row).to_string(),
                _ => text.text_form(row).unwrap_or_default(),
            };
            if binary {
                put(&numeric_binary(&t));
            } else {
                put(t.as_bytes());
            }
        }
        Type::BOOL => {
            let v = array.as_boolean().value(row);
            if binary {
                put(&[u8::from(v)]);
            } else {
                put(if v { b"t" } else { b"f" });
            }
        }
        Type::BYTEA => {
            let v = bytes_value(array, row).unwrap_or_default();
            if binary {
                put(v);
            } else {
                let mut t = String::with_capacity(2 + 2 * v.len());
                t.push_str("\\x");
                for b in v {
                    t.push_str(&format!("{b:02x}"));
                }
                put(t.as_bytes());
            }
        }
        Type::DATE => {
            let days = date_value(array, row).unwrap_or_default();
            if binary {
                put(&date_binary(days).to_be_bytes());
            } else {
                put(date_text(days).as_bytes());
            }
        }
        Type::TIMESTAMP | Type::TIMESTAMPTZ => {
            let micros = timestamp_value(array, row).unwrap_or_default();
            let tz = *ty == Type::TIMESTAMPTZ;
            if binary {
                put(&timestamp_binary(micros).to_be_bytes());
            } else {
                put(timestamp_text(micros, tz).as_bytes());
            }
        }
        _ => match text_value(array, text, row) {
            Some(t) => put(t.as_bytes()),
            None => buf.put_i32(-1),
        },
    }
}

fn int_value(a: &ArrayRef, row: usize) -> Option<i64> {
    Some(match a.data_type() {
        DataType::Int8 => a.as_primitive::<Int8Type>().value(row).into(),
        DataType::Int16 => a.as_primitive::<Int16Type>().value(row).into(),
        DataType::Int32 => a.as_primitive::<Int32Type>().value(row).into(),
        DataType::Int64 => a.as_primitive::<Int64Type>().value(row),
        DataType::UInt8 => a.as_primitive::<UInt8Type>().value(row).into(),
        DataType::UInt16 => a.as_primitive::<UInt16Type>().value(row).into(),
        DataType::UInt32 => a.as_primitive::<UInt32Type>().value(row).into(),
        _ => return None,
    })
}

fn float_value(a: &ArrayRef, row: usize) -> Option<f64> {
    Some(match a.data_type() {
        DataType::Float16 => a.as_primitive::<Float16Type>().value(row).into(),
        DataType::Float32 => {
            // The shortest text of the f32, not the widened f64 (0.1
            // rather than 0.10000000149011612).
            let v = a.as_primitive::<Float32Type>().value(row);
            if v.is_finite() {
                v.to_string().parse().unwrap_or(f64::from(v))
            } else {
                f64::from(v)
            }
        }
        DataType::Float64 => a.as_primitive::<Float64Type>().value(row),
        _ => return None,
    })
}

fn bytes_value(a: &ArrayRef, row: usize) -> Option<&[u8]> {
    Some(match a.data_type() {
        DataType::Binary => a.as_binary::<i32>().value(row),
        DataType::LargeBinary => a.as_binary::<i64>().value(row),
        DataType::BinaryView => a.as_binary_view().value(row),
        DataType::FixedSizeBinary(_) => a.as_fixed_size_binary().value(row),
        _ => return None,
    })
}

/// Days since 1970-01-01.
fn date_value(a: &ArrayRef, row: usize) -> Option<i64> {
    Some(match a.data_type() {
        DataType::Date32 => {
            let d = a.as_primitive::<Date32Type>().value(row);
            match d {
                i32::MAX => i64::MAX,
                i32::MIN => i64::MIN,
                d => d.into(),
            }
        }
        DataType::Date64 => a
            .as_primitive::<Date64Type>()
            .value(row)
            .div_euclid(86_400_000),
        _ => return None,
    })
}

/// Microseconds since 1970-01-01 UTC; `i64::MAX` and `i64::MIN` are the
/// infinities.
fn timestamp_value(a: &ArrayRef, row: usize) -> Option<i64> {
    let DataType::Timestamp(unit, _) = a.data_type() else {
        return None;
    };
    let (v, per_micro, micros_per) = match unit {
        TimeUnit::Second => (
            a.as_primitive::<TimestampSecondType>().value(row),
            1,
            1_000_000,
        ),
        TimeUnit::Millisecond => (
            a.as_primitive::<TimestampMillisecondType>().value(row),
            1,
            1000,
        ),
        TimeUnit::Microsecond => (
            a.as_primitive::<TimestampMicrosecondType>().value(row),
            1,
            1,
        ),
        TimeUnit::Nanosecond => (
            a.as_primitive::<TimestampNanosecondType>().value(row),
            1000,
            1,
        ),
    };
    if v == i64::MAX || v == i64::MIN {
        return Some(v);
    }
    Some(v.div_euclid(per_micro).saturating_mul(micros_per))
}

fn text_value(a: &ArrayRef, text: &Column<'_>, row: usize) -> Option<String> {
    Some(match a.data_type() {
        DataType::Utf8 => a.as_string::<i32>().value(row).to_owned(),
        DataType::LargeUtf8 => a.as_string::<i64>().value(row).to_owned(),
        DataType::Utf8View => a.as_string_view().value(row).to_owned(),
        _ => return text.text_form(row),
    })
}

/// Postgres' text form of a double.
fn float_text(v: f64) -> String {
    if v.is_nan() {
        "NaN".to_owned()
    } else if v.is_infinite() {
        if v > 0.0 { "Infinity" } else { "-Infinity" }.to_owned()
    } else {
        v.to_string()
    }
}

/// NUMERIC in the binary format from its decimal text (`-12.340`):
/// base-10000 digits with weight, sign and display scale.
pub(crate) fn numeric_binary(text: &str) -> Vec<u8> {
    let (neg, digits) = match text.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, text.strip_prefix('+').unwrap_or(text)),
    };
    let (int, frac) = digits.split_once('.').unwrap_or((digits, ""));
    let int = int.trim_start_matches('0');
    let dscale = frac.len();
    let int_padded = format!("{}{int}", "0".repeat((4 - int.len() % 4) % 4));
    let frac_padded = format!("{frac}{}", "0".repeat((4 - frac.len() % 4) % 4));
    let all = format!("{int_padded}{frac_padded}");
    let mut groups: Vec<i16> = all
        .as_bytes()
        .chunks(4)
        .map(|c| {
            std::str::from_utf8(c)
                .ok()
                .and_then(|s| s.parse().ok())
                .unwrap_or(0)
        })
        .collect();
    let mut weight = (int_padded.len() / 4) as i16 - 1;
    while groups.first() == Some(&0) {
        groups.remove(0);
        weight -= 1;
    }
    while groups.last() == Some(&0) {
        groups.pop();
    }
    if groups.is_empty() {
        weight = 0;
    }
    let sign: u16 = if neg && !groups.is_empty() { 0x4000 } else { 0 };
    let mut out = Vec::with_capacity(8 + 2 * groups.len());
    out.extend_from_slice(&(groups.len() as i16).to_be_bytes());
    out.extend_from_slice(&weight.to_be_bytes());
    out.extend_from_slice(&sign.to_be_bytes());
    out.extend_from_slice(&(dscale as i16).to_be_bytes());
    for g in groups {
        out.extend_from_slice(&g.to_be_bytes());
    }
    out
}

fn date_binary(days: i64) -> i32 {
    match days {
        i64::MAX => i32::MAX,
        i64::MIN => i32::MIN,
        d => i32::try_from(d - PG_EPOCH_DAYS).unwrap_or(if d > 0 { i32::MAX } else { i32::MIN }),
    }
}

fn timestamp_binary(micros: i64) -> i64 {
    match micros {
        i64::MAX | i64::MIN => micros,
        m => m.saturating_sub(PG_EPOCH_MICROS),
    }
}

/// `YYYY-MM-DD`, with ` BC` for years before 1 like Postgres.
fn ymd(d: NaiveDate) -> (String, bool) {
    let y = d.year();
    if y > 0 {
        (format!("{y:04}-{:02}-{:02}", d.month(), d.day()), false)
    } else {
        (
            format!("{:04}-{:02}-{:02}", 1 - y, d.month(), d.day()),
            true,
        )
    }
}

fn date_text(days: i64) -> String {
    match days {
        i64::MAX => return "infinity".to_owned(),
        i64::MIN => return "-infinity".to_owned(),
        _ => {}
    }
    let date = i32::try_from(days + 719_163)
        .ok()
        .and_then(NaiveDate::from_num_days_from_ce_opt);
    match date {
        Some(d) => {
            let (s, bc) = ymd(d);
            if bc { format!("{s} BC") } else { s }
        }
        None => days.to_string(),
    }
}

fn timestamp_text(micros: i64, tz: bool) -> String {
    match micros {
        i64::MAX => return "infinity".to_owned(),
        i64::MIN => return "-infinity".to_owned(),
        _ => {}
    }
    let Some(t): Option<NaiveDateTime> =
        DateTime::from_timestamp_micros(micros).map(|t| t.naive_utc())
    else {
        return micros.to_string();
    };
    let (date, bc) = ymd(t.date());
    let mut s = format!("{date} {:02}:{:02}:{:02}", t.hour(), t.minute(), t.second());
    let frac = micros.rem_euclid(1_000_000);
    if frac != 0 {
        let f = format!("{frac:06}");
        s.push('.');
        s.push_str(f.trim_end_matches('0'));
    }
    if tz {
        s.push_str("+00");
    }
    if bc {
        s.push_str(" BC");
    }
    s
}

/// The DuckDB type a parameter of Postgres type `t` is cast to; `None`
/// for the text-like types, which go in as plain string literals so
/// DuckDB casts them by context like any other literal.
fn duckdb_type(t: &Type) -> Option<&'static str> {
    Some(match *t {
        Type::INT2 => "SMALLINT",
        Type::INT4 => "INTEGER",
        Type::INT8 => "BIGINT",
        Type::FLOAT4 => "FLOAT",
        Type::FLOAT8 => "DOUBLE",
        Type::BOOL => "BOOLEAN",
        Type::BYTEA => "BLOB",
        Type::DATE => "DATE",
        Type::TIMESTAMP => "TIMESTAMP",
        Type::TIMESTAMPTZ => "TIMESTAMPTZ",
        Type::UUID => "UUID",
        Type::NUMERIC => "DECIMAL(38,10)",
        _ => return None,
    })
}

/// The Postgres type of a type name a parameter is cast to in SQL.
pub(crate) fn type_of_name(name: &str) -> Option<Type> {
    Some(match name {
        "bigint" | "int8" | "long" | "hugeint" | "ubigint" => Type::INT8,
        "integer" | "int" | "int4" | "signed" | "uinteger" => Type::INT4,
        "smallint" | "int2" | "short" | "tinyint" | "int1" | "usmallint" | "utinyint" => Type::INT2,
        "double" | "double precision" | "float8" | "float" => Type::FLOAT8,
        "real" | "float4" => Type::FLOAT4,
        "numeric" | "decimal" => Type::NUMERIC,
        "boolean" | "bool" | "logical" => Type::BOOL,
        "text" | "varchar" | "string" | "char" | "bpchar" | "character varying" | "character" => {
            Type::TEXT
        }
        "bytea" | "blob" | "binary" | "varbinary" => Type::BYTEA,
        "date" => Type::DATE,
        "timestamp" | "datetime" => Type::TIMESTAMP,
        "timestamptz" | "timestamp with time zone" => Type::TIMESTAMPTZ,
        "uuid" => Type::UUID,
        _ => return None,
    })
}

/// A parameter that cannot be used.
#[derive(Debug)]
pub(crate) struct BadParameter(pub String);

fn quote(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

fn cast(literal: &str, t: &Type) -> String {
    match duckdb_type(t) {
        Some(d) => format!("CAST({literal} AS {d})"),
        None => literal.to_owned(),
    }
}

/// The SQL literal for a NULL parameter of type `t`.
pub(crate) fn null_literal(t: &Type) -> String {
    cast("NULL", t)
}

/// The SQL literal for parameter `n` (1-based) of type `t`, sent in the
/// binary format if `binary`.
pub(crate) fn literal(
    n: usize,
    t: &Type,
    value: Option<&[u8]>,
    binary: bool,
) -> Result<String, BadParameter> {
    let Some(raw) = value else {
        return Ok(null_literal(t));
    };
    let bad = |why: &str| BadParameter(format!("parameter ${n} ({}): {why}", t.name()));
    if !binary {
        let text = std::str::from_utf8(raw).map_err(|_| bad("not UTF-8"))?;
        return Ok(match *t {
            Type::BOOL => {
                let v = match text.trim().to_ascii_lowercase().as_str() {
                    "t" | "true" | "y" | "yes" | "on" | "1" => true,
                    "f" | "false" | "n" | "no" | "off" | "0" => false,
                    _ => return Err(bad("not a boolean")),
                };
                if v { "TRUE" } else { "FALSE" }.to_owned()
            }
            Type::BYTEA => {
                let hex = text
                    .strip_prefix("\\x")
                    .ok_or_else(|| bad("only the hex format (\\x...) is supported"))?;
                let bytes = (0..hex.len())
                    .step_by(2)
                    .map(|i| u8::from_str_radix(hex.get(i..i + 2).unwrap_or("zz"), 16))
                    .collect::<Result<Vec<u8>, _>>()
                    .map_err(|_| bad("not hex"))?;
                blob_literal(&bytes)
            }
            _ => cast(&quote(text), t),
        });
    }
    let fixed = |len: usize| -> Result<&[u8], BadParameter> {
        if raw.len() == len {
            Ok(raw)
        } else {
            Err(bad(&format!("expected {len} bytes, got {}", raw.len())))
        }
    };
    Ok(match *t {
        Type::INT2 => cast(
            &i16::from_be_bytes(fixed(2)?.try_into().unwrap_or_default()).to_string(),
            t,
        ),
        Type::INT4 => cast(
            &i32::from_be_bytes(fixed(4)?.try_into().unwrap_or_default()).to_string(),
            t,
        ),
        Type::INT8 => cast(
            &i64::from_be_bytes(fixed(8)?.try_into().unwrap_or_default()).to_string(),
            t,
        ),
        Type::FLOAT4 => {
            let v = f32::from_be_bytes(fixed(4)?.try_into().unwrap_or_default());
            cast(&quote(&v.to_string()), t)
        }
        Type::FLOAT8 => {
            let v = f64::from_be_bytes(fixed(8)?.try_into().unwrap_or_default());
            cast(&quote(&v.to_string()), t)
        }
        Type::BOOL => if fixed(1)?[0] != 0 { "TRUE" } else { "FALSE" }.to_owned(),
        Type::BYTEA => blob_literal(raw),
        Type::DATE => {
            let d = i32::from_be_bytes(fixed(4)?.try_into().unwrap_or_default());
            let days = match d {
                i32::MAX => i64::MAX,
                i32::MIN => i64::MIN,
                d => i64::from(d) + PG_EPOCH_DAYS,
            };
            cast(&quote(&date_text(days)), t)
        }
        Type::TIMESTAMP | Type::TIMESTAMPTZ => {
            let v = i64::from_be_bytes(fixed(8)?.try_into().unwrap_or_default());
            let micros = match v {
                i64::MAX | i64::MIN => v,
                v => v.saturating_add(PG_EPOCH_MICROS),
            };
            cast(&quote(&timestamp_text(micros, *t == Type::TIMESTAMPTZ)), t)
        }
        Type::UUID => {
            let b = fixed(16)?;
            let hex: String = b.iter().map(|x| format!("{x:02x}")).collect();
            let s = format!(
                "{}-{}-{}-{}-{}",
                &hex[0..8],
                &hex[8..12],
                &hex[12..16],
                &hex[16..20],
                &hex[20..32]
            );
            cast(&quote(&s), t)
        }
        Type::NUMERIC => cast(
            &quote(&numeric_text(raw).ok_or_else(|| bad("bad numeric"))?),
            t,
        ),
        Type::TEXT | Type::VARCHAR | Type::BPCHAR | Type::NAME | Type::UNKNOWN | Type::JSON => {
            let text = std::str::from_utf8(raw).map_err(|_| bad("not UTF-8"))?;
            quote(text)
        }
        _ => return Err(bad("the binary format is not supported for this type")),
    })
}

/// A BLOB literal of `bytes`, every byte as a `\xNN` escape.
fn blob_literal(bytes: &[u8]) -> String {
    let mut s = String::with_capacity(4 * bytes.len() + 16);
    s.push_str("CAST('");
    for b in bytes {
        s.push_str(&format!("\\x{b:02X}"));
    }
    s.push_str("' AS BLOB)");
    s
}

/// The decimal text of a NUMERIC in the binary format.
fn numeric_text(raw: &[u8]) -> Option<String> {
    let word = |i: usize| -> Option<i16> {
        Some(i16::from_be_bytes([*raw.get(2 * i)?, *raw.get(2 * i + 1)?]))
    };
    let ndigits = usize::try_from(word(0)?).ok()?;
    let weight = i64::from(word(1)?);
    let sign = word(2)? as u16;
    let dscale = usize::try_from(word(3)?).ok()?;
    if sign == 0xC000 {
        return Some("NaN".to_owned());
    }
    let digits: Vec<i64> = (0..ndigits)
        .map(|i| word(4 + i).map(i64::from))
        .collect::<Option<_>>()?;
    let mut int = String::new();
    let mut frac = String::new();
    // Integer groups: weight..=0; fractional groups: -1, -2, ...
    for pos in (0..=weight.max(-1)).rev() {
        let idx = weight - pos;
        let d = usize::try_from(idx)
            .ok()
            .and_then(|i| digits.get(i))
            .copied()
            .unwrap_or(0);
        if int.is_empty() {
            if d != 0 {
                int = d.to_string();
            }
        } else {
            int.push_str(&format!("{d:04}"));
        }
    }
    if int.is_empty() {
        int.push('0');
    }
    let mut pos = -1;
    while frac.len() < dscale {
        let idx = weight - pos;
        let d = usize::try_from(idx)
            .ok()
            .and_then(|i| digits.get(i))
            .copied()
            .unwrap_or(0);
        frac.push_str(&format!("{d:04}"));
        pos -= 1;
    }
    frac.truncate(dscale);
    let sign = if sign == 0x4000 { "-" } else { "" };
    Some(if frac.is_empty() {
        format!("{sign}{int}")
    } else {
        format!("{sign}{int}.{frac}")
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn numeric_round_trip() {
        for t in [
            "0",
            "0.00",
            "12.34",
            "-0.001",
            "10000",
            "123456789012345678901234567890",
            "-99999.99990",
            "1.0001",
            "0.0000001",
        ] {
            assert_eq!(numeric_text(&numeric_binary(t)).as_deref(), Some(t), "{t}");
        }
        // Postgres' own encoding of 12.34: 2 digits, weight 0, scale 2.
        assert_eq!(
            numeric_binary("12.34"),
            vec![0, 2, 0, 0, 0, 0, 0, 2, 0, 12, 13, 72]
        );
    }

    #[test]
    fn text_forms() {
        assert_eq!(float_text(f64::NAN), "NaN");
        assert_eq!(float_text(f64::NEG_INFINITY), "-Infinity");
        assert_eq!(float_text(1.5), "1.5");
        assert_eq!(date_text(0), "1970-01-01");
        assert_eq!(date_text(-719_163), "0001-12-31 BC");
        assert_eq!(timestamp_text(1_500_000, true), "1970-01-01 00:00:01.5+00");
        assert_eq!(timestamp_text(-1, false), "1969-12-31 23:59:59.999999");
        assert_eq!(timestamp_text(i64::MAX, false), "infinity");
    }

    #[test]
    fn literals() {
        assert_eq!(
            literal(1, &Type::INT8, Some(&7i64.to_be_bytes()), true).unwrap(),
            "CAST(7 AS BIGINT)"
        );
        assert_eq!(
            literal(1, &Type::TEXT, Some(b"it's"), false).unwrap(),
            "'it''s'"
        );
        assert_eq!(
            literal(1, &Type::INT4, Some(b"1); DROP"), false).unwrap(),
            "CAST('1); DROP' AS INTEGER)"
        );
        assert_eq!(literal(1, &Type::BOOL, Some(b"t"), false).unwrap(), "TRUE");
        assert_eq!(
            literal(1, &Type::BYTEA, Some(b"\\x0aff"), false).unwrap(),
            "CAST('\\x0A\\xFF' AS BLOB)"
        );
        assert_eq!(
            literal(1, &Type::DATE, None, true).unwrap(),
            "CAST(NULL AS DATE)"
        );
        assert_eq!(literal(1, &Type::TEXT, None, true).unwrap(), "NULL");
        assert!(literal(1, &Type::INT8, Some(b"\x01"), true).is_err());
    }
}
