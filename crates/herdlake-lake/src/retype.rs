//! Changing the lake type of one business column (`herdlake retype`).
//!
//! The column is rewritten in the state table, both segments and the
//! snapshot stage of its source table. The change log keeps the encoded
//! source rows and needs nothing. Every value comes from the old value or,
//! when the old cell is NULL, from the original recorded in `_hl_mismatch`;
//! a value that does not fit the new type becomes NULL and its original
//! goes into `_hl_mismatch`.
//!
//! Originals in `_hl_mismatch` carry their SQLite storage class, so they
//! convert exactly as the commit path would convert them. A value that fit
//! its old column does not: the lake keeps no record of its class. Retype
//! then guesses the class that suits the new type, and counts the value as
//! ambiguous ([`RetypeReport::ambiguous`]):
//!
//! - a VARCHAR cell holding the canonical text of an integer (no leading
//!   zeros, no sign but `-`), or of a real when the new type is DOUBLE, is
//!   read as that number when the new type is numeric;
//! - an integral DOUBLE cell is read as an integer when the new type is
//!   BIGINT or VARCHAR (`2.0` becomes `2` and the text `"2"`).
//!
//! Such a value may differ from what the commit path writes for the
//! source row (a REAL 3.0 does not fit BIGINT there, a TEXT `"12345"`
//! does not either); `herdlake verify --repair` reconciles them.

use anyhow::{Context, Result, anyhow, bail};
use duckdb::appender_params_from_iter;
use duckdb::types::Value as DbValue;
use herdlake_core::{Cell, LakeType, Value, convert, decode_row, failpoint, mismatch_json};

use crate::layout::{Catalog, quote, raw_names};

/// What [`Catalog::retype_column`] did, in rows of the state table, the
/// segments and the snapshot stage together.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RetypeReport {
    /// Non-NULL values that fit the new type.
    pub converted: u64,
    /// Non-NULL values that do not fit the new type: now NULL, the
    /// original in `_hl_mismatch`.
    pub to_mismatch: u64,
    /// Originals in `_hl_mismatch` that fit the new type and moved back
    /// into the column.
    pub from_mismatch: u64,
    /// Values (in any of the counts above) whose source type the lake does
    /// not record, converted by a guess (see the module documentation).
    pub ambiguous: u64,
}

/// Adds 1 to `_herdlake.state` key `rewrites` (inserted when missing), in
/// the caller's transaction. The Iceberg publisher puts the key in its
/// marker, so the next pass overwrites the current state.
pub const BUMP_REWRITES_SQL: &str = "UPDATE lake._herdlake.state SET v = v + 1 WHERE k = 'rewrites';
INSERT INTO lake._herdlake.state SELECT 'rewrites', 1 WHERE NOT EXISTS (SELECT 1 FROM lake._herdlake.state WHERE k = 'rewrites');";

/// The temporary name of the new column inside the transaction. Business
/// columns never start with `_hl_`.
const NEW_COLUMN: &str = "_hl_retype$";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Converted,
    ToMismatch,
    FromMismatch,
}

/// The new cell and `_hl_mismatch` of one distinct (old value,
/// `_hl_mismatch`) pair.
struct Rewrite {
    cell: DbValue,
    mismatch: Option<String>,
    kind: Kind,
    ambiguous: bool,
}

/// The text the transaction joins old values on: injective per type.
fn key_sql(column: &str, ty: LakeType) -> String {
    match ty {
        LakeType::Blob => format!("hex({column})"),
        _ => format!("CAST({column} AS VARCHAR)"),
    }
}

fn db_value(cell: Cell) -> DbValue {
    match cell {
        Cell::Null => DbValue::Null,
        Cell::Int(i) => DbValue::BigInt(i),
        Cell::Double(d) => DbValue::Double(d),
        Cell::Text(s) => DbValue::Text(s),
        Cell::Blob(b) => DbValue::Blob(b),
    }
}

/// Distinct values converted per round trip.
const PAGE: i64 = 10_000;

const MAX_EXACT: f64 = 9_007_199_254_740_992.0;

/// The source value an old cell stands for, given the type it moves to,
/// and whether that is a guess.
fn origin(old: &DbValue, to: LakeType) -> Result<(Value, bool)> {
    Ok(match old {
        DbValue::Null => (Value::Null, false),
        DbValue::BigInt(i) => (Value::Int(*i), false),
        DbValue::Int(i) => (Value::Int(i64::from(*i)), false),
        DbValue::Double(d) => {
            let integral = d.fract() == 0.0 && d.abs() <= MAX_EXACT;
            if integral && matches!(to, LakeType::BigInt | LakeType::Varchar) {
                (Value::Int(*d as i64), true)
            } else {
                (Value::Real(*d), false)
            }
        }
        DbValue::Text(s) => text_origin(s, to),
        DbValue::Blob(b) => (Value::Blob(b.clone()), false),
        _ => bail!("the lake column holds a value of an unexpected type"),
    })
}

/// A VARCHAR cell: the canonical text of an integer (or of a real, for
/// DOUBLE) is read as that number when the new type is numeric, which is
/// a guess.
fn text_origin(s: &str, to: LakeType) -> (Value, bool) {
    if matches!(to, LakeType::BigInt | LakeType::Double) {
        if let Ok(i) = s.parse::<i64>()
            && i.to_string() == s
        {
            return (Value::Int(i), true);
        }
        if to == LakeType::Double
            && let Ok(r) = s.parse::<f64>()
            && convert(&Value::Real(r), LakeType::Varchar) == Some(Cell::Text(s.to_owned()))
        {
            return (Value::Real(r), true);
        }
    }
    (Value::Text(s.as_bytes().to_vec()), false)
}

/// The entries of a `_hl_mismatch` value, in order.
fn parse_mismatch(text: &str) -> Result<Vec<(String, Value)>> {
    let bad = || anyhow!("a _hl_mismatch value is not valid");
    let parsed: serde_json::Value = serde_json::from_str(text).map_err(|_| bad())?;
    let obj = parsed.as_object().ok_or_else(bad)?;
    let mut out = Vec::with_capacity(obj.len());
    for (name, encoded) in obj {
        if !(encoded.is_string() || encoded.is_null()) {
            return Err(bad());
        }
        let row = serde_json::to_string(&[encoded]).map_err(|_| bad())?;
        let value = decode_row(&row).map_err(|_| bad())?.pop().ok_or_else(bad)?;
        out.push((name.clone(), value));
    }
    Ok(out)
}

/// The rewrite of one pair; `None` when its rows stay as they are (no
/// value, or an original that still does not fit).
fn rewrite(
    old: &DbValue,
    mismatch: Option<&str>,
    column: &str,
    to: LakeType,
) -> Result<Option<Rewrite>> {
    let mut entries = match mismatch {
        Some(m) => parse_mismatch(m)?,
        None => Vec::new(),
    };
    let entry = entries
        .iter()
        .position(|(n, _)| n.eq_ignore_ascii_case(column));
    let finish = |entries: &[(String, Value)], cell: Cell, kind: Kind, ambiguous: bool| Rewrite {
        cell: db_value(cell),
        mismatch: (!entries.is_empty()).then(|| mismatch_json(entries)),
        kind,
        ambiguous,
    };
    if *old != DbValue::Null {
        // A stale original next to a value is replaced by the value.
        if let Some(i) = entry {
            entries.remove(i);
        }
        let (value, guessed) = origin(old, to)?;
        return Ok(Some(match convert(&value, to) {
            Some(cell) => finish(&entries, cell, Kind::Converted, guessed),
            None => {
                entries.push((column.to_owned(), value));
                finish(&entries, Cell::Null, Kind::ToMismatch, guessed)
            }
        }));
    }
    let Some(i) = entry else {
        return Ok(None);
    };
    match convert(&entries[i].1, to) {
        Some(cell) => {
            entries.remove(i);
            Ok(Some(finish(&entries, cell, Kind::FromMismatch, false)))
        }
        None => Ok(None),
    }
}

impl Catalog<'_> {
    /// Changes the lake type of business column `column` (its source
    /// name) of `table` to `to`, in the state table, both segments and the
    /// snapshot stage, and adds 1 to `_herdlake.state` key `rewrites`, in
    /// one transaction. The column is dropped and added again, so it moves
    /// to the end of each table.
    ///
    /// Values are read before the transaction (DuckDB writes one database
    /// per transaction, and the join tables are temporary), so the caller
    /// must hold the writer lock and nothing else may write the table.
    /// Failpoint `mid_retype` aborts after the changes and before COMMIT.
    pub fn retype_column(
        &self,
        source: &str,
        table: &str,
        column: &str,
        to: LakeType,
    ) -> Result<RetypeReport> {
        let layout = self
            .layout(source, table)?
            .ok_or_else(|| anyhow!("the lake has no table {table:?} of source {source:?}"))?;
        let col = layout
            .columns
            .iter()
            .find(|c| c.source.eq_ignore_ascii_case(column))
            .ok_or_else(|| {
                anyhow!("table {table:?} of source {source:?} has no column {column:?} in the lake")
            })?
            .clone();
        let from = col.ty;
        if from == to {
            bail!(
                "column {column:?} of table {table:?} already has type {}",
                to.sql()
            );
        }
        let [state, _log, seg0, seg1, snap] = raw_names(source, table);
        let targets = [
            (state, &layout.lake),
            (seg0, &layout.segments[0]),
            (seg1, &layout.segments[1]),
            (snap, &layout.snap),
        ];
        for ((schema, name), _) in &targets {
            let have = self.describe(schema, name)?;
            let found = have.iter().find(|(n, _)| n.eq_ignore_ascii_case(&col.lake));
            match found {
                Some((_, t)) if LakeType::parse(t) == Some(from) => {}
                _ => bail!(
                    "lake table {schema}.{name} lacks column {:?} of type {}",
                    col.lake,
                    from.sql()
                ),
            }
        }

        let quoted = quote(&col.lake);
        let mut report = RetypeReport::default();
        let mut temps: Vec<String> = Vec::new();
        let result = (|| -> Result<()> {
            for (i, (_, q)) in targets.iter().enumerate() {
                // Temporary tables: governed by memory_limit and spilled
                // to disk, however many distinct values the column has.
                let pairs = format!("hl_retype_src_{i}");
                let map = format!("hl_retype_{i}");
                temps.push(pairs.clone());
                temps.push(map.clone());
                self.conn
                    .execute_batch(&format!(
                        "CREATE OR REPLACE TEMP TABLE {pairs} AS
                           SELECT row_number() OVER () AS rn, k, v, mm, n FROM (
                             SELECT {key} AS k, {quoted} AS v, _hl_mismatch AS mm, count(*) AS n FROM {q}
                             WHERE {quoted} IS NOT NULL OR _hl_mismatch IS NOT NULL GROUP BY k, v, mm)
                           ORDER BY rn;
                         CREATE OR REPLACE TEMP TABLE {map} (k VARCHAR, mm VARCHAR, v {ty}, new_mm VARCHAR);",
                        key = key_sql(&quoted, from),
                        ty = to.sql(),
                    ))
                    .context("collecting the values of the column")?;
                let total: i64 = self.conn.query_row(
                    &format!("SELECT count(*) FROM temp.main.{pairs}"),
                    [],
                    |r| r.get(0),
                )?;
                let mut stmt = self.conn.prepare(&format!(
                    "SELECT k, v, mm, n FROM temp.main.{pairs} WHERE rn > ? AND rn <= ?"
                ))?;
                let mut done = 0i64;
                while done < total {
                    let page = stmt
                        .query_map(duckdb::params![done, done + PAGE], |r| {
                            Ok((
                                r.get::<_, Option<String>>(0)?,
                                r.get::<_, DbValue>(1)?,
                                r.get::<_, Option<String>>(2)?,
                                r.get::<_, i64>(3)?,
                            ))
                        })?
                        .collect::<Result<Vec<_>, _>>()?;
                    done += PAGE;
                    let mut app = self.conn.appender_to_catalog_and_db(&map, "temp", "main")?;
                    for (k, old, mm, n) in page {
                        let Some(rw) = rewrite(&old, mm.as_deref(), &col.lake, to)? else {
                            continue;
                        };
                        let n = n as u64;
                        match rw.kind {
                            Kind::Converted => report.converted += n,
                            Kind::ToMismatch => report.to_mismatch += n,
                            Kind::FromMismatch => report.from_mismatch += n,
                        }
                        if rw.ambiguous {
                            report.ambiguous += n;
                        }
                        app.append_row(appender_params_from_iter([
                            k.map_or(DbValue::Null, DbValue::Text),
                            mm.map_or(DbValue::Null, DbValue::Text),
                            rw.cell,
                            rw.mismatch.map_or(DbValue::Null, DbValue::Text),
                        ]))?;
                    }
                    app.flush()?;
                }
            }

            let new = quote(NEW_COLUMN);
            let mut sql = String::from("BEGIN;\n");
            for (i, (_, q)) in targets.iter().enumerate() {
                sql += &format!(
                    "ALTER TABLE {q} ADD COLUMN {new} {ty};
                     UPDATE {q} AS c SET {new} = m.v, _hl_mismatch = m.new_mm FROM temp.main.hl_retype_{i} AS m
                       WHERE {key} IS NOT DISTINCT FROM m.k AND c._hl_mismatch IS NOT DISTINCT FROM m.mm;
                     ALTER TABLE {q} DROP COLUMN {quoted};
                     ALTER TABLE {q} RENAME COLUMN {new} TO {quoted};\n",
                    ty = to.sql(),
                    key = key_sql(&format!("c.{quoted}"), from),
                );
            }
            sql += BUMP_REWRITES_SQL;
            let done = self
                .conn
                .execute_batch(&sql)
                .map_err(anyhow::Error::from)
                .and_then(|()| {
                    failpoint("mid_retype");
                    self.conn.execute_batch("COMMIT").map_err(Into::into)
                });
            if let Err(e) = done {
                let _ = self.conn.execute_batch("ROLLBACK");
                return Err(e.context(format!(
                    "changing the type of column {column:?} of table {table:?}"
                )));
            }
            Ok(())
        })();
        for t in &temps {
            let _ = self
                .conn
                .execute_batch(&format!("DROP TABLE IF EXISTS temp.main.{t}"));
        }
        result.map(|()| report)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    type Out = Option<(DbValue, Option<String>, Kind, bool)>;

    fn rw(old: DbValue, mm: Option<&str>, to: LakeType) -> Out {
        rewrite(&old, mm, "c", to)
            .unwrap()
            .map(|r| (r.cell, r.mismatch, r.kind, r.ambiguous))
    }

    #[test]
    fn guessed_source_types_are_flagged() {
        assert_eq!(
            rw(DbValue::Text("17".into()), None, LakeType::BigInt),
            Some((DbValue::BigInt(17), None, Kind::Converted, true))
        );
        // Leading zeros: text for sure.
        assert_eq!(
            rw(DbValue::Text("017".into()), None, LakeType::BigInt),
            Some((
                DbValue::Null,
                Some("{\"c\":\"t:017\"}".to_owned()),
                Kind::ToMismatch,
                false
            ))
        );
        assert_eq!(
            rw(DbValue::Text("2.5".into()), None, LakeType::Double),
            Some((DbValue::Double(2.5), None, Kind::Converted, true))
        );
        assert_eq!(
            rw(DbValue::Double(3.0), None, LakeType::BigInt),
            Some((DbValue::BigInt(3), None, Kind::Converted, true))
        );
        assert_eq!(
            rw(DbValue::Double(2.0), None, LakeType::Varchar),
            Some((DbValue::Text("2".into()), None, Kind::Converted, true))
        );
        assert_eq!(
            rw(DbValue::Double(2.5), None, LakeType::Varchar),
            Some((DbValue::Text("2.5".into()), None, Kind::Converted, false))
        );
        assert_eq!(
            rw(DbValue::BigInt(5), None, LakeType::Varchar),
            Some((DbValue::Text("5".into()), None, Kind::Converted, false))
        );
    }

    #[test]
    fn originals_come_back_and_others_stay() {
        assert_eq!(
            rw(
                DbValue::Null,
                Some("{\"c\":\"t:abc\",\"d\":\"t:zz\"}"),
                LakeType::Varchar
            ),
            Some((
                DbValue::Text("abc".into()),
                Some("{\"d\":\"t:zz\"}".to_owned()),
                Kind::FromMismatch,
                false
            ))
        );
        // Still does not fit: the rows stay as they are.
        assert_eq!(
            rw(DbValue::Null, Some("{\"c\":\"t:abc\"}"), LakeType::BigInt),
            None
        );
        // An entry of another column only.
        assert_eq!(
            rw(DbValue::Null, Some("{\"d\":\"t:zz\"}"), LakeType::BigInt),
            None
        );
        assert!(rewrite(&DbValue::Null, Some("[1]"), "c", LakeType::BigInt).is_err());
    }
}
