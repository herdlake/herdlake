//! What the lake holds of one database, from the DuckLake catalog alone.
//!
//! The startup check of a database asks for every table whether the lake has
//! rows of it and which columns hold a value. Counting them costs a scan and
//! about fifteen round trips to the catalog per table. The catalog already
//! has the answer for most tables: rows not yet in a file are in it, and it
//! keeps, per file and column, the smallest and largest value and the number
//! of values. Where that does not settle it (files shared by several
//! databases, values that may all be deleted), the answer is `None` and the
//! caller counts.

use std::collections::{BTreeSet, HashMap};

use anyhow::Result;
use postgres::IsolationLevel;
use postgres::types::Type;

use crate::layout::{TableLayout, raw_names};
use crate::registry::Registry;

/// The rows of one database in one lake table, those not folded yet included.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DbRows {
    pub has_rows: bool,
    /// Lake names of the columns with a non-NULL value in one of the rows.
    pub filled: BTreeSet<String>,
}

/// DuckLake cuts longer values in the statistics (at 255 bytes).
const EXACT_BYTES: usize = 200;

/// Per lake table: its id, the inlined deletes table, the files that may
/// hold rows of the database, and the inlined data tables with their
/// columns. `live` is the most rows a file with rows of only this database
/// keeps after its delete file.
const TABLES_SQL: &str = "\
WITH t AS (
  SELECT w.n, t.table_id
  FROM unnest($1::text[], $2::text[]) WITH ORDINALITY AS w(s, t, n)
  JOIN public.ducklake_schema s ON lower(s.schema_name) = lower(w.s) AND s.end_snapshot IS NULL
  JOIN public.ducklake_table t ON t.schema_id = s.schema_id AND lower(t.table_name) = lower(w.t)
    AND t.end_snapshot IS NULL
), f AS (
  SELECT t.n, f.data_file_id, f.record_count,
    -- A merged file keeps the snapshot of its oldest rows.
    coalesce(f.partial_max, f.begin_snapshot) AS newest,
    f.record_count - coalesce((SELECT sum(d.delete_count) FROM public.ducklake_delete_file d
      WHERE d.data_file_id = f.data_file_id AND d.end_snapshot IS NULL), 0)::bigint AS live,
    coalesce(s.min_value = $3 AND s.max_value = $3 AND s.null_count = 0, false) AS only_db
  FROM t
  JOIN public.ducklake_data_file f ON f.table_id = t.table_id AND f.end_snapshot IS NULL
  LEFT JOIN public.ducklake_column c ON c.table_id = t.table_id AND c.end_snapshot IS NULL
    AND c.parent_column IS NULL AND c.column_name = '_hl_db'
  LEFT JOIN public.ducklake_file_column_stats s ON s.table_id = t.table_id
    AND s.data_file_id = f.data_file_id AND s.column_id = c.column_id
  WHERE s.min_value IS NULL OR s.max_value IS NULL
    OR (s.min_value COLLATE \"C\" <= $3 AND s.max_value COLLATE \"C\" >= $3)
)";

/// A table's row of [`TABLES_SQL`] and what the inlined tables add.
#[derive(Default)]
struct Found {
    files: i64,
    live: i64,
    /// Rows deleted from files by entries in the catalog.
    deleted: i64,
    inlined: i64,
    filled: BTreeSet<String>,
    /// Column, the most values a file of only this database keeps for it,
    /// and whether any file may hold one.
    columns: Vec<(String, i64, bool)>,
    unknown: bool,
}

fn quote(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

fn literal(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

impl Registry {
    /// What each of `layouts` holds of `db`, in their order; `None` where
    /// only counting the rows tells. Five round trips to the catalog
    /// however many tables there are, all reading one snapshot of it.
    pub fn rows_of(&mut self, layouts: &[TableLayout], db: &str) -> Result<Vec<Option<DbRows>>> {
        // PostgreSQL has no text with a NUL.
        if layouts.is_empty() || db.len() > EXACT_BYTES || db.contains('\0') {
            return Ok(vec![None; layouts.len()]);
        }
        // State table, segment 0 and segment 1 of each.
        let raw: Vec<(String, String)> = layouts
            .iter()
            .flat_map(|l| {
                let [state, _, seg0, seg1, _] = raw_names(&l.source, &l.table);
                [state, seg0, seg1]
            })
            .collect();
        let schemas: Vec<&str> = raw.iter().map(|(s, _)| s.as_str()).collect();
        let names: Vec<&str> = raw.iter().map(|(_, t)| t.as_str()).collect();
        let mut found: HashMap<i64, Found> = HashMap::new();
        let mut client = self.client_mut();
        let mut tx = client
            .build_transaction()
            .isolation_level(IsolationLevel::RepeatableRead)
            .read_only(true)
            .start()?;
        let params: [(&(dyn postgres::types::ToSql + Sync), Type); 3] = [
            (&schemas, Type::TEXT_ARRAY),
            (&names, Type::TEXT_ARRAY),
            (&db, Type::TEXT),
        ];
        let rows = tx.query_typed(
            &format!(
                "{TABLES_SQL}
                 SELECT t.n, t.table_id,
                   to_regclass('public.ducklake_inlined_delete_' || t.table_id) IS NOT NULL,
                   (SELECT count(*) FROM f WHERE f.n = t.n),
                   coalesce((SELECT max(f.live) FROM f WHERE f.n = t.n AND f.only_db), 0)::bigint,
                   i.table_name::text,
                   ARRAY(SELECT a.attname::text FROM pg_attribute a
                         WHERE a.attrelid = to_regclass('public.' || quote_ident(i.table_name))
                           AND a.attnum > 0 AND NOT a.attisdropped),
                   (SELECT a.atttypid = 'bytea'::regtype FROM pg_attribute a
                    WHERE a.attrelid = to_regclass('public.' || quote_ident(i.table_name))
                      AND a.attname = '_hl_db'),
                   EXISTS (SELECT 1 FROM public.ducklake_column c
                     WHERE c.table_id = t.table_id AND c.end_snapshot IS NULL
                       AND c.begin_snapshot > coalesce((SELECT min(v.begin_snapshot)
                         FROM public.ducklake_schema_versions v
                         WHERE v.table_id = t.table_id AND v.schema_version = i.schema_version), -1)
                       AND (EXISTS (SELECT 1 FROM public.ducklake_column o
                              WHERE o.table_id = t.table_id AND o.column_id = c.column_id
                                AND o.end_snapshot IS NOT NULL)
                         OR EXISTS (SELECT 1 FROM pg_attribute a
                              WHERE a.attrelid = to_regclass('public.' || quote_ident(i.table_name))
                                AND a.attname = c.column_name)))
                 FROM t LEFT JOIN public.ducklake_inlined_data_tables i ON i.table_id = t.table_id"
            ),
            &params,
        )?;
        let mut look = BTreeSet::new();
        let bytes: String = db.bytes().map(|b| format!("{b:02x}")).collect();
        for r in &rows {
            let n: i64 = r.get(0);
            let at = usize::try_from(n - 1)?;
            let table: i64 = r.get(1);
            let f = found.entry(n).or_default();
            f.files = r.get(3);
            f.live = r.get(4);
            if r.get(2) && f.files > 0 {
                look.insert(format!(
                    "SELECT {n}::bigint, true, false, count(*), NULL::text[] \
                     FROM public.ducklake_inlined_delete_{table}"
                ));
            }
            let Some(inlined) = r.get::<_, Option<String>>(5) else {
                continue;
            };
            if r.get::<_, Option<bool>>(7) != Some(true) {
                f.unknown = true;
                continue;
            }
            let has: Vec<String> = r.get(6);
            let filled: Vec<String> = layouts[at / 3]
                .columns
                .iter()
                .filter(|c| has.contains(&c.lake))
                .map(|c| {
                    format!(
                        "CASE WHEN bool_or({} IS NOT NULL) THEN {} END",
                        quote(&c.lake),
                        literal(&c.lake)
                    )
                })
                .collect();
            // The table names a column otherwise than the lake does now, or
            // has one of a name since given to another column.
            let renamed: bool = r.get(8);
            // A segment row without `_hl_row` is a deletion.
            let kept = match at % 3 {
                0 => "",
                _ => " AND _hl_row IS NOT NULL",
            };
            look.insert(format!(
                "SELECT {n}::bigint, false, {renamed}, count(*), array_remove(ARRAY[{}]::text[], NULL) \
                 FROM public.{} WHERE _ducklake_end_snapshot IS NULL \
                 AND _hl_db = '\\x{bytes}'::bytea{kept}",
                filled.join(", "),
                quote(&inlined)
            ));
        }
        for r in &tx.query_typed(
            &format!(
                "{TABLES_SQL}
                 SELECT f.n, c.column_name::text,
                   coalesce(max(s.value_count - (f.record_count - f.live)) FILTER (WHERE f.only_db), 0)::bigint,
                   bool_or(CASE
                     WHEN s.data_file_id IS NULL
                       THEN c.begin_snapshot <= f.newest OR c.initial_default IS NOT NULL
                     ELSE coalesce(s.value_count, 1) > 0 END)
                 FROM f JOIN t ON t.n = f.n
                 JOIN public.ducklake_column c ON c.table_id = t.table_id AND c.end_snapshot IS NULL
                   AND c.parent_column IS NULL
                 LEFT JOIN public.ducklake_file_column_stats s ON s.table_id = t.table_id
                   AND s.data_file_id = f.data_file_id AND s.column_id = c.column_id
                 WHERE f.n % 3 = 1
                 GROUP BY 1, 2"
            ),
            &params,
        )? {
            let f = found.entry(r.get(0)).or_default();
            f.columns.push((r.get(1), r.get(2), r.get(3)));
        }
        if !look.is_empty() {
            let sql: Vec<String> = look.into_iter().collect();
            for r in &tx.query_typed(&sql.join(" UNION ALL "), &[])? {
                let f = found.entry(r.get(0)).or_default();
                let count: i64 = r.get(3);
                if r.get(1) {
                    f.deleted += count;
                } else {
                    f.inlined += count;
                    f.unknown |= count > 0 && r.get::<_, bool>(2);
                    f.filled
                        .extend(r.get::<_, Option<Vec<String>>>(4).into_iter().flatten());
                }
            }
        }
        tx.commit()?;
        let mut out = Vec::new();
        for (i, layout) in layouts.iter().enumerate() {
            let n = i64::try_from(i * 3)? + 1;
            let mut at = |n: i64| found.remove(&n);
            out.push(match (at(n), at(n + 1), at(n + 2)) {
                (Some(state), Some(seg0), Some(seg1)) => decide(layout, &state, &[seg0, seg1]),
                // Not in the catalog under this name.
                _ => None,
            });
        }
        Ok(out)
    }
}

/// `None` unless every part of the answer is certain.
fn decide(layout: &TableLayout, state: &Found, segments: &[Found; 2]) -> Option<DbRows> {
    // Segments are folded away soon, and a file of one also holds
    // deletions: not worth telling apart.
    if state.unknown || segments.iter().any(|s| s.unknown || s.files > 0) {
        return None;
    }
    let inlined = state.inlined + segments.iter().map(|s| s.inlined).sum::<i64>();
    let has_rows = inlined > 0 || state.live > state.deleted;
    if !has_rows && state.files > 0 {
        return None;
    }
    let mut filled = BTreeSet::new();
    for c in &layout.columns {
        let in_file = state.columns.iter().find(|(name, ..)| *name == c.lake);
        let certain = state.filled.contains(&c.lake)
            || segments.iter().any(|s| s.filled.contains(&c.lake))
            || in_file.is_some_and(|(_, values, _)| *values > state.deleted);
        if certain {
            filled.insert(c.lake.clone());
        } else if state.files > 0 && in_file.is_none_or(|(.., possible)| *possible) {
            return None;
        }
    }
    Some(DbRows { has_rows, filled })
}
