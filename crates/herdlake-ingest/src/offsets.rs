//! Committed read positions.
//!
//! A position is the newest committed change of a database (its seq and
//! nonce) plus the locator of the database the sequence belongs to. It is
//! kept in two tables:
//!
//! - `_herdlake.offsets`: one row per database (`source`, `db`, `seq`,
//!   `nonce`, `locator`, `batch`). Snapshot starts write it (they move a
//!   position), so does locator adoption and the compaction below.
//! - `_herdlake.offset_log`: one row per commit (`batch`, `positions`, a
//!   JSON array of `[source, db, seq, nonce]` for the databases the batch
//!   moved). Commits only append here, in the transaction that writes
//!   their changes.
//!
//! A database's position is its newest log entry with a batch above the
//! `batch` of its offsets row, else the offsets row. A snapshot start
//! stores the last committed batch in `batch`, so log entries from before
//! it no longer count.
//!
//! Why the split: DuckLake keeps a deleted inlined row in the catalog
//! until its snapshot expires, and every read scans those rows. Rewriting
//! one offsets row per database in every commit left about one dead row
//! per database per second, so every read of the table got slower for as
//! long as the retention (1 hour by default). A commit now adds one row,
//! and [`crate::Folder::compact_offsets`] folds the log into the offsets
//! rows about once a minute.
//!
//! Commits do not read positions: they keep their own in memory. Snapshot
//! starts and locator adoption increment the state key `moves` in their
//! transaction, so a commit reads the state row once, and the positions
//! only when `moves` changed. Both write `_herdlake.state`, as every
//! commit does (`next_batch`), so DuckLake makes concurrent ones conflict.

use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

use anyhow::{Context, Result};
use duckdb::{Connection, params};

use crate::decode::DbKey;
use crate::schema_change::str_literal;
use crate::snapshot::LakeOffset;

/// The state key snapshot starts and locator adoption increment.
pub(crate) const MOVES: &str = "moves";

/// A position as stored, with the batch it was committed in (`i64::MIN`
/// for offsets rows written before the column existed).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Stored {
    pub seq: i64,
    /// `None` after a snapshot start, until a commit stores one.
    pub nonce: Option<String>,
    pub locator: Option<String>,
    pub batch: i64,
}

impl Stored {
    pub fn offset(&self) -> LakeOffset {
        LakeOffset {
            seq: self.seq,
            nonce: self.nonce.clone().unwrap_or_default(),
            locator: self.locator.clone(),
        }
    }
}

/// All positions, and the newest log batch read (`None` when the log is
/// empty).
pub(crate) struct Positions {
    pub stored: HashMap<DbKey, Stored>,
    /// Databases whose position comes from the log.
    pub from_log: Vec<DbKey>,
    pub log_upto: Option<i64>,
    /// Log rows read.
    pub log_rows: usize,
}

fn key(source: &str, db: &str) -> DbKey {
    (Arc::from(source), Arc::from(db))
}

fn base_rows(conn: &Connection, only: Option<&BTreeSet<DbKey>>) -> Result<HashMap<DbKey, Stored>> {
    let mut sql = String::from(
        "SELECT source, db, seq, nonce, locator, coalesce(batch, -9223372036854775808) \
         FROM lake._herdlake.offsets",
    );
    if let Some(keys) = only {
        let dbs: Vec<String> = keys.iter().map(|k| str_literal(&k.1)).collect();
        sql += &format!(" WHERE db IN ({})", dbs.join(", "));
    }
    let mut st = conn.prepare(&sql)?;
    let map = |r: &duckdb::Row<'_>| {
        Ok((
            key(&r.get::<_, String>(0)?, &r.get::<_, String>(1)?),
            Stored {
                seq: r.get(2)?,
                nonce: r.get(3)?,
                locator: r.get(4)?,
                batch: r.get(5)?,
            },
        ))
    };
    let rows: Vec<(DbKey, Stored)> = st.query_map([], map)?.collect::<Result<_, _>>()?;
    let mut out: HashMap<DbKey, Stored> = HashMap::new();
    for (k, s) in rows {
        if only.is_some_and(|keys| !keys.contains(&k)) {
            continue;
        }
        // Two rows of one database only come from writers that raced;
        // the newer batch wins.
        match out.get(&k) {
            Some(old) if old.batch >= s.batch => {}
            _ => {
                out.insert(k, s);
            }
        }
    }
    Ok(out)
}

type Entry = (String, String, i64, String);

/// Every log row, oldest batch first.
fn log_rows(conn: &Connection) -> Result<Vec<(i64, Vec<Entry>)>> {
    let rows: Vec<(i64, String)> = conn
        .prepare("SELECT batch, positions FROM lake._herdlake.offset_log ORDER BY batch")?
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
        .collect::<Result<_, _>>()?;
    rows.into_iter()
        .map(|(batch, json)| {
            let entries: Vec<Entry> = serde_json::from_str(&json)
                .with_context(|| format!("reading the positions of batch {batch}"))?;
            Ok((batch, entries))
        })
        .collect()
}

/// Lays the log over the offsets rows.
fn overlay(
    mut stored: HashMap<DbKey, Stored>,
    log: Vec<(i64, Vec<Entry>)>,
    only: Option<&BTreeSet<DbKey>>,
) -> Positions {
    let mut from_log = Vec::new();
    let mut log_upto = None;
    let log_rows = log.len();
    for (batch, entries) in log {
        log_upto = Some(batch);
        for (source, db, seq, nonce) in entries {
            let k = key(&source, &db);
            if only.is_some_and(|keys| !keys.contains(&k)) {
                continue;
            }
            match stored.get_mut(&k) {
                Some(s) if s.batch >= batch => {}
                Some(s) => {
                    s.seq = seq;
                    s.nonce = Some(nonce);
                    s.batch = batch;
                    from_log.push(k);
                }
                None => {
                    stored.insert(
                        k.clone(),
                        Stored {
                            seq,
                            nonce: Some(nonce),
                            locator: None,
                            batch,
                        },
                    );
                    from_log.push(k);
                }
            }
        }
    }
    from_log.sort();
    from_log.dedup();
    Positions {
        stored,
        from_log,
        log_upto,
        log_rows,
    }
}

/// Where a read runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Txn {
    /// In a transaction of its own.
    Own,
    /// In the transaction the caller has open.
    Callers,
}

/// Reads the offsets rows and the log from one snapshot of the lake. Two
/// autocommit reads could straddle a compaction (the log rows gone, the
/// offsets rows read before they were updated) and return an older
/// position.
fn read(conn: &Connection, only: Option<&BTreeSet<DbKey>>, txn: Txn) -> Result<Positions> {
    let own = txn == Txn::Own;
    if own {
        conn.execute_batch("BEGIN")?;
    }
    let result = (|| {
        let base = base_rows(conn, only)?;
        #[cfg(test)]
        tests::between_reads();
        Ok(overlay(base, log_rows(conn)?, only))
    })();
    if own {
        // Read only: nothing to commit.
        let _ = conn.execute_batch("ROLLBACK");
    }
    result
}

/// Every database's position.
pub(crate) fn read_all(conn: &Connection, txn: Txn) -> Result<Positions> {
    read(conn, None, txn)
}

/// One database's position.
pub(crate) fn read_one(
    conn: &Connection,
    source: &str,
    db: &str,
    txn: Txn,
) -> Result<Option<Stored>> {
    let k = key(source, db);
    Ok(read_some(conn, &BTreeSet::from([k.clone()]), txn)?.remove(&k))
}

/// The positions of the databases in `keys` that have one.
pub(crate) fn read_some(
    conn: &Connection,
    keys: &BTreeSet<DbKey>,
    txn: Txn,
) -> Result<HashMap<DbKey, Stored>> {
    Ok(read(conn, Some(keys), txn)?.stored)
}

/// The committed position of a database (an empty nonce when the lake
/// stores none), `None` when the lake has none. Opens a transaction of its
/// own: call it outside one.
pub fn lake_offset(conn: &Connection, source: &str, db: &str) -> Result<Option<LakeOffset>> {
    Ok(read_one(conn, source, db, Txn::Own)?.map(|s| s.offset()))
}

/// Every committed position, by database. Opens a transaction of its own:
/// call it outside one.
pub fn lake_offsets(conn: &Connection) -> Result<HashMap<DbKey, LakeOffset>> {
    Ok(read_all(conn, Txn::Own)?
        .stored
        .into_iter()
        .map(|(k, s)| (k, s.offset()))
        .collect())
}

/// One SELECT returning `(source VARCHAR, db VARCHAR, seq BIGINT)`: every
/// database's committed position, by the rule of this module (the newest
/// log entry with a batch above the offsets row's, else the offsets row;
/// of two offsets rows the newer batch). Plain SQL over
/// `lake._herdlake.offsets` and `lake._herdlake.offset_log`, so it reads
/// the same lake snapshot as the query it is part of. Uses the DuckDB
/// `json` extension.
pub fn positions_sql() -> String {
    "SELECT coalesce(b.source, g.source) AS source, coalesce(b.db, g.db) AS db, \
       CASE WHEN g.batch IS NOT NULL AND (b.batch IS NULL OR g.batch > b.batch) \
         THEN g.seq ELSE b.seq END AS seq \
     FROM ( \
       SELECT source, db, seq, coalesce(batch, -9223372036854775807 - 1) AS batch \
       FROM lake._herdlake.offsets \
       QUALIFY row_number() OVER (PARTITION BY source, db \
         ORDER BY coalesce(batch, -9223372036854775807 - 1) DESC) = 1 \
     ) AS b \
     FULL OUTER JOIN ( \
       SELECT * FROM ( \
         SELECT json_extract_string(e, '$[0]') AS source, json_extract_string(e, '$[1]') AS db, \
           CAST(json_extract(e, '$[2]') AS BIGINT) AS seq, batch \
         FROM ( \
           SELECT batch, unnest(from_json(positions, '[\"JSON\"]')) AS e \
           FROM lake._herdlake.offset_log \
         ) \
       ) \
       QUALIFY row_number() OVER (PARTITION BY source, db ORDER BY batch DESC) = 1 \
     ) AS g ON b.source = g.source AND b.db = g.db"
        .to_owned()
}

/// The statement that appends the positions of batch `batch_no`.
pub(crate) fn log_insert_sql(
    batch_no: i64,
    committed: &HashMap<DbKey, (i64, String)>,
) -> Result<String> {
    if committed.is_empty() {
        return Ok(String::new());
    }
    let mut entries: Vec<(&str, &str, i64, &str)> = committed
        .iter()
        .map(|((s, d), (seq, nonce))| (s.as_ref(), d.as_ref(), *seq, nonce.as_str()))
        .collect();
    entries.sort();
    let json = serde_json::to_string(&entries)?;
    Ok(format!(
        "INSERT INTO lake._herdlake.offset_log (batch, positions) VALUES ({batch_no}, '{}');\n",
        json.replace('\'', "''")
    ))
}

/// Increments the state key `moves`. Call it in the transaction that moves
/// a position outside a commit.
pub(crate) fn bump_moves(conn: &Connection) -> Result<()> {
    let n = conn.execute(
        "UPDATE lake._herdlake.state SET v = v + 1 WHERE k = ?",
        params![MOVES],
    )?;
    if n == 0 {
        conn.execute(
            "INSERT INTO lake._herdlake.state VALUES (?, 1)",
            params![MOVES],
        )?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::RefCell;

    thread_local! {
        static BETWEEN: RefCell<Option<Box<dyn FnOnce()>>> = RefCell::new(None);
    }

    /// Runs the hook a test set, between the two reads of [`read`].
    pub(super) fn between_reads() {
        if let Some(f) = BETWEEN.with(|b| b.borrow_mut().take()) {
            f();
        }
    }

    /// A compaction that commits between the offsets read and the log read
    /// must not make the position go back.
    #[test]
    fn a_compaction_between_the_two_reads_does_not_move_a_position_back() {
        let db = herdlake_testkit::TestDb::new().unwrap();
        let dir = tempfile::tempdir().unwrap();
        let cfg = herdlake_core::config::LakeSection {
            catalog: db.url.clone(),
            data_path: format!("{}/", dir.path().display()),
            memory_limit: "1GB".to_owned(),
            inlining_row_limit: Some(100_000),
            catalog_max_connections: None,
            s3: None,
        };
        let open = || herdlake_lake::open_lake(&cfg, herdlake_lake::Role::Commit).unwrap();
        let reader = open();
        herdlake_lake::Catalog::new(&reader)
            .ensure_internal()
            .unwrap();
        reader
            .execute_batch(
                "INSERT INTO lake._herdlake.offsets VALUES ('s', 'd1', 1, 'n1', NULL, 0);
                 INSERT INTO lake._herdlake.offset_log VALUES (1, '[[\"s\",\"d1\",5,\"n5\"]]');",
            )
            .unwrap();
        let writer = open();
        BETWEEN.with(|b| {
            *b.borrow_mut() = Some(Box::new(move || {
                // What compact_offsets commits.
                writer
                    .execute_batch(
                        "BEGIN;
                         DELETE FROM lake._herdlake.offsets WHERE source = 's' AND db = 'd1';
                         INSERT INTO lake._herdlake.offsets VALUES ('s', 'd1', 5, 'n5', NULL, 1);
                         DELETE FROM lake._herdlake.offset_log WHERE batch <= 1;
                         COMMIT;",
                    )
                    .unwrap();
            }));
        });
        let p = read_one(&reader, "s", "d1", Txn::Own).unwrap().unwrap();
        assert!(BETWEEN.with(|b| b.borrow().is_none()), "the hook ran");
        assert_eq!((p.seq, p.nonce.as_deref()), (5, Some("n5")));
        // And after the compaction, from the offsets row alone.
        assert_eq!(
            read_one(&reader, "s", "d1", Txn::Own).unwrap().unwrap().seq,
            5
        );
    }

    fn stored(seq: i64, batch: i64) -> Stored {
        Stored {
            seq,
            nonce: None,
            locator: Some("loc".to_owned()),
            batch,
        }
    }

    fn entry(db: &str, seq: i64) -> Entry {
        ("s".to_owned(), db.to_owned(), seq, format!("n{seq}"))
    }

    #[test]
    fn log_entries_count_only_above_the_batch_of_the_offsets_row() {
        let mut base = HashMap::new();
        // Reset by a snapshot start after batch 5.
        base.insert(key("s", "a"), stored(100, 5));
        base.insert(key("s", "b"), stored(7, i64::MIN));
        let log = vec![
            (4, vec![entry("a", 900), entry("b", 8)]),
            (6, vec![entry("a", 101), entry("c", 1)]),
        ];
        let p = overlay(base, log, None);
        let a = &p.stored[&key("s", "a")];
        assert_eq!((a.seq, a.nonce.as_deref(), a.batch), (101, Some("n101"), 6));
        assert_eq!(a.locator.as_deref(), Some("loc"), "the locator is kept");
        assert_eq!(p.stored[&key("s", "b")].seq, 8);
        let c = &p.stored[&key("s", "c")];
        assert_eq!((c.seq, c.locator.as_deref()), (1, None));
        assert_eq!(p.log_upto, Some(6));
        assert_eq!(
            p.from_log,
            vec![key("s", "a"), key("s", "b"), key("s", "c")]
        );

        let only = overlay(
            HashMap::from([(key("s", "a"), stored(100, 5))]),
            vec![(4, vec![entry("a", 900)])],
            Some(&BTreeSet::from([key("s", "a")])),
        );
        assert_eq!(only.stored[&key("s", "a")].seq, 100, "older than the reset");
    }

    #[test]
    fn the_log_row_escapes_quotes() {
        let committed = HashMap::from([(key("s", "it's"), (3, "n'3".to_owned()))]);
        let sql = log_insert_sql(9, &committed).unwrap();
        assert_eq!(
            sql,
            "INSERT INTO lake._herdlake.offset_log (batch, positions) VALUES (9, '[[\"s\",\"it''s\",3,\"n''3\"]]');\n"
        );
    }
}
