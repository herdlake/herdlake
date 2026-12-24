//! The small things every database asks of the lake when it starts. With a
//! catalog far away a transaction takes a second or more, and so does
//! every few statements in it, whatever little they do. Asks that wait for
//! the writer thread are therefore answered together: one transaction and
//! the same few statements for all of them.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use anyhow::{Result, anyhow, bail};
use duckdb::Connection;
use herdlake_lake::{Catalog, TableLayout};
use tokio::sync::oneshot;

use crate::decode::DbKey;
use crate::offsets;
use crate::schema_change::{Checks, Pending, Stored, str_literal};
use crate::snapshot::{Unfinished, parse_tables};

pub(crate) enum What {
    /// What the lake stores of the database.
    Stored,
    /// Stores that a reinstall of capture is under way.
    Mark,
    /// Replaces that marker by these (table, kind) entries of
    /// `_herdlake.schema_pending`.
    Decide(Vec<(String, &'static str)>),
}

pub(crate) enum Answer {
    Stored(Box<Stored>),
    Marked,
    /// Every table of the database that waits for a new snapshot.
    Decided(BTreeSet<String>),
}

pub(crate) struct Ask {
    pub key: DbKey,
    pub what: What,
    pub reply: oneshot::Sender<Result<Answer>>,
}

/// Answers `asks` once their transaction ended. When it fails each gets
/// one of its own, so only the ask that fails gets the error.
pub(crate) fn answer(conn: &Connection, asks: Vec<Ask>) {
    match in_one_transaction(conn, &asks) {
        Err(_) if asks.len() > 1 => {
            for ask in asks {
                let out = in_one_transaction(conn, std::slice::from_ref(&ask))
                    .and_then(|mut a| a.pop().ok_or_else(|| anyhow!("no answer")));
                let _ = ask.reply.send(out);
            }
        }
        Err(e) => {
            if let Some(ask) = asks.into_iter().next() {
                let _ = ask.reply.send(Err(e));
            }
        }
        Ok(answers) => {
            for (ask, a) in asks.into_iter().zip(answers) {
                let _ = ask.reply.send(Ok(a));
            }
        }
    }
}

fn in_one_transaction(conn: &Connection, asks: &[Ask]) -> Result<Vec<Answer>> {
    let writes = asks.iter().any(|a| !matches!(a.what, What::Stored));
    conn.execute_batch("BEGIN")?;
    let mut done = answers(conn, asks);
    if writes && done.is_ok() {
        done = done.and_then(|a| Ok(conn.execute_batch("COMMIT").map(|()| a)?));
    }
    if !writes || done.is_err() {
        let _ = conn.execute_batch("ROLLBACK");
    }
    done
}

/// One answer per ask, in order.
fn answers(conn: &Connection, asks: &[Ask]) -> Result<Vec<Answer>> {
    let keys = |f: fn(&What) -> bool| -> BTreeSet<DbKey> {
        asks.iter()
            .filter(|a| f(&a.what))
            .map(|a| a.key.clone())
            .collect()
    };
    let mut stored = read_stored(conn, &keys(|w| matches!(w, What::Stored)))?;
    write_pending(conn, asks)?;
    let mut waiting = read_waiting(conn, &keys(|w| matches!(w, What::Decide(_))))?;
    asks.iter()
        .map(|a| {
            Ok(match a.what {
                What::Stored => match stored.remove(&a.key) {
                    Some(s) => Answer::Stored(Box::new(s)),
                    None => bail!("a database asked twice"),
                },
                What::Mark => Answer::Marked,
                What::Decide(_) => Answer::Decided(waiting.remove(&a.key).unwrap_or_default()),
            })
        })
        .collect()
}

/// `(source, db) IN (...)`.
fn is_one_of<'a>(keys: impl IntoIterator<Item = &'a DbKey>) -> String {
    let list: Vec<String> = keys
        .into_iter()
        .map(|(s, d)| format!("({}, {})", str_literal(s), str_literal(d)))
        .collect();
    format!("(source, db) IN ({})", list.join(", "))
}

fn read_stored(conn: &Connection, keys: &BTreeSet<DbKey>) -> Result<HashMap<DbKey, Stored>> {
    if keys.is_empty() {
        return Ok(HashMap::new());
    }
    let mut positions = offsets::read_some(conn, keys, offsets::Txn::Callers)?;
    let chosen = is_one_of(keys);
    let mut snapshots: HashMap<DbKey, (Unfinished, BTreeSet<String>)> = HashMap::new();
    let mut st = conn.prepare(&format!(
        "SELECT source, db, gen, tables, start_seq, progress FROM lake._herdlake.snapshots \
         WHERE status IN ('running', 'done') AND {chosen} ORDER BY gen"
    ))?;
    let mut rows = st.query([])?;
    while let Some(r) = rows.next()? {
        let (newest, covered) = snapshots.entry(key(r)?).or_default();
        let tables: String = r.get(3)?;
        covered.extend(parse_tables(&tables)?);
        *newest = Some((r.get(2)?, tables, r.get(4)?, r.get(5)?));
    }
    let mut pending: HashMap<DbKey, Pending> = HashMap::new();
    let mut st = conn.prepare(&format!(
        "SELECT source, db, tbl, kind FROM lake._herdlake.schema_pending WHERE {chosen}"
    ))?;
    let mut rows = st.query([])?;
    while let Some(r) = rows.next()? {
        pending
            .entry(key(r)?)
            .or_default()
            .add(r.get(2)?, &r.get::<_, String>(3)?);
    }
    let mut layouts: BTreeMap<&str, Vec<TableLayout>> = BTreeMap::new();
    for (source, _) in keys {
        if !layouts.contains_key(&**source) {
            layouts.insert(source, Catalog::new(conn).source_layouts(source)?);
        }
    }
    Ok(keys
        .iter()
        .map(|k| {
            let (unfinished, covered) = snapshots.remove(k).unwrap_or_default();
            let stored = Stored {
                offset: positions.remove(k).map(|s| s.offset()),
                unfinished,
                layouts: layouts[&*k.0].clone(),
                checks: Checks {
                    pending: pending.remove(k).unwrap_or_default(),
                    covered,
                },
            };
            (k.clone(), stored)
        })
        .collect())
}

fn key(r: &duckdb::Row<'_>) -> duckdb::Result<DbKey> {
    Ok((r.get::<_, String>(0)?.into(), r.get::<_, String>(1)?.into()))
}

fn write_pending(conn: &Connection, asks: &[Ask]) -> Result<()> {
    let mut old = Vec::new();
    let mut entries = BTreeSet::new();
    for a in asks {
        let mut entry = |table: &str, kind: &str| {
            entries.insert(format!(
                "({}, {}, {}, {})",
                str_literal(&a.key.0),
                str_literal(&a.key.1),
                str_literal(table),
                str_literal(kind)
            ));
        };
        match &a.what {
            What::Stored => continue,
            What::Mark => entry("", "all"),
            What::Decide(decided) => decided.iter().for_each(|(t, kind)| entry(t, kind)),
        }
        old.push(&a.key);
    }
    if old.is_empty() {
        return Ok(());
    }
    let mut stale = format!("(kind = 'all' AND {})", is_one_of(old));
    let entries: Vec<String> = entries.into_iter().collect();
    let entries = entries.join(", ");
    if !entries.is_empty() {
        stale += &format!(" OR (source, db, tbl, kind) IN ({entries})");
    }
    conn.execute(
        &format!("DELETE FROM lake._herdlake.schema_pending WHERE {stale}"),
        [],
    )?;
    if !entries.is_empty() {
        conn.execute(
            &format!("INSERT INTO lake._herdlake.schema_pending VALUES {entries}"),
            [],
        )?;
    }
    Ok(())
}

fn read_waiting(
    conn: &Connection,
    keys: &BTreeSet<DbKey>,
) -> Result<HashMap<DbKey, BTreeSet<String>>> {
    let mut out: HashMap<DbKey, BTreeSet<String>> = HashMap::new();
    if keys.is_empty() {
        return Ok(out);
    }
    let mut st = conn.prepare(&format!(
        "SELECT source, db, tbl FROM lake._herdlake.schema_pending \
         WHERE kind = 'resnapshot' AND {}",
        is_one_of(keys)
    ))?;
    let mut rows = st.query([])?;
    while let Some(r) = rows.next()? {
        out.entry(key(r)?).or_default().insert(r.get(2)?);
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Lake {
        conn: Connection,
        _db: herdlake_testkit::TestDb,
        _dir: tempfile::TempDir,
    }

    fn lake() -> Lake {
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
        let conn = herdlake_lake::open_lake(&cfg, herdlake_lake::Role::Commit).unwrap();
        Catalog::new(&conn).ensure_internal().unwrap();
        Lake {
            conn,
            _db: db,
            _dir: dir,
        }
    }

    /// Asks everything at once and returns the answers in order.
    fn ask(conn: &Connection, asks: Vec<(&str, &str, What)>) -> Vec<Result<Answer>> {
        let (asks, answers): (Vec<_>, Vec<_>) = asks
            .into_iter()
            .map(|(source, db, what)| {
                let (reply, rx) = oneshot::channel();
                let key = (source.into(), db.into());
                (Ask { key, what, reply }, rx)
            })
            .unzip();
        answer(conn, asks);
        answers
            .into_iter()
            .map(|rx| rx.blocking_recv().unwrap())
            .collect()
    }

    fn pending(conn: &Connection) -> Vec<String> {
        conn.prepare(
            "SELECT concat_ws(' ', source, db, tbl, kind) FROM lake._herdlake.schema_pending ORDER BY 1",
        )
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
    }

    fn snapshot(conn: &Connection) -> i64 {
        conn.query_row("SELECT * FROM lake.current_snapshot()", [], |r| r.get(0))
            .unwrap()
    }

    #[test]
    fn each_database_gets_what_is_its_own() {
        let lake = lake();
        lake.conn
            .execute_batch(
                "INSERT INTO lake._herdlake.offsets VALUES
                   ('s', 'a', 1, 'n1', 'l1', 0), ('t', 'a', 2, 'n2', 'l2', 0), ('s', 'o''b', 3, 'n3', NULL, 0);
                 INSERT INTO lake._herdlake.offset_log VALUES (1, '[[\"t\",\"a\",9,\"n9\"]]');
                 INSERT INTO lake._herdlake.snapshots VALUES
                   ('s', 'a', 1, '[\"x\"]', 1, 'p1', 'done'), ('s', 'a', 2, '[\"y\"]', 2, 'p2', 'running'),
                   ('s', 'a', 3, '[\"z\"]', 3, 'p3', 'finished'), ('t', 'a', 1, '[\"w\"]', 4, 'p4', 'running');
                 INSERT INTO lake._herdlake.schema_pending VALUES
                   ('s', 'o''b', '', 'all'), ('t', 'a', 'x', 'add');",
            )
            .unwrap();
        let asks = ["s a", "t a", "s o'b", "s new"].map(|k| {
            let (source, db) = k.split_once(' ').unwrap();
            (source, db, What::Stored)
        });
        let got: Vec<String> = ask(&lake.conn, asks.into())
            .into_iter()
            .map(|a| {
                let Ok(Answer::Stored(s)) = a else { panic!() };
                let offset = s.offset.map(|o| (o.seq, o.nonce, o.locator));
                let newest = s.unfinished.map(|u| (u.0, u.1, u.2, u.3));
                format!(
                    "{offset:?} {newest:?} {:?} {:?}",
                    s.checks.covered, s.checks.pending
                )
            })
            .collect();
        assert_eq!(
            got,
            [
                r#"Some((1, "n1", Some("l1"))) Some((2, "[\"y\"]", 2, "p2")) {"x", "y"} Pending { all: false, tables: {} }"#,
                r#"Some((9, "n9", Some("l2"))) Some((1, "[\"w\"]", 4, "p4")) {"w"} Pending { all: false, tables: {"x"} }"#,
                r#"Some((3, "n3", None)) None {} Pending { all: true, tables: {} }"#,
                r#"None None {} Pending { all: false, tables: {} }"#,
            ]
        );
    }

    #[test]
    fn writes_that_wait_together_are_one_commit() {
        let lake = lake();
        let before = snapshot(&lake.conn);
        let marks = ["a", "b", "o'c"].map(|db| ("s", db, What::Mark));
        assert!(ask(&lake.conn, marks.into()).iter().all(Result::is_ok));
        assert_eq!(pending(&lake.conn), ["s a  all", "s b  all", "s o'c  all"]);
        assert_eq!(snapshot(&lake.conn), before + 1);

        // Twice: the entries replace those of an earlier attempt.
        for _ in 0..2 {
            let answers = ask(
                &lake.conn,
                vec![
                    ("s", "a", What::Decide(vec![("x".into(), "resnapshot")])),
                    ("s", "b", What::Decide(vec![("y".into(), "add")])),
                    ("t", "a", What::Mark),
                ],
            );
            let waiting: Vec<BTreeSet<String>> = answers
                .into_iter()
                .filter_map(|a| match a.unwrap() {
                    Answer::Decided(w) => Some(w),
                    _ => None,
                })
                .collect();
            assert_eq!(waiting, [BTreeSet::from(["x".to_owned()]), BTreeSet::new()]);
            assert_eq!(
                pending(&lake.conn),
                ["s a x resnapshot", "s b y add", "s o'c  all", "t a  all"]
            );
        }
    }

    #[test]
    fn an_ask_that_fails_does_not_take_the_others_with_it() {
        let lake = lake();
        lake.conn
            .execute_batch(
                "INSERT INTO lake._herdlake.snapshots VALUES ('s', 'bad', 1, 'no json', 1, '', 'running')",
            )
            .unwrap();
        let answers = ask(
            &lake.conn,
            vec![
                ("s", "a", What::Mark),
                ("s", "bad", What::Stored),
                ("s", "b", What::Stored),
            ],
        );
        let ok: Vec<bool> = answers.iter().map(Result::is_ok).collect();
        assert_eq!(ok, [true, false, true]);
        assert_eq!(pending(&lake.conn), ["s a  all"]);
    }
}
