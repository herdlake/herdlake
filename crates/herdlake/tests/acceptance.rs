//! Section 11 acceptance of the design: the same scenario of inserts,
//! deletes, updates, primary key changes, mixed types, an added column and
//! a dropped column, run against every kind of source, and after each step
//! every row of every source database is compared with the lake, column by
//! column, including the values the lake keeps in `_hl_mismatch`.
//!
//! Local (run by default): SQLite files, the local libSQL server
//! (`validation/compose.yml`), D1 and Durable Objects pushed through the
//! TypeScript SDK in workerd (Miniflare), and push with the fallback poll
//! of the libSQL server, both moving at once. A test whose service (the
//! libSQL container, or the SDK's `node_modules`) is missing prints
//! `skipped: <why>` and returns, which cargo reports as passed; set
//! `HERDLAKE_REQUIRE_LOCAL_SERVICES=1` to make it fail instead, as the
//! acceptance run of a release must.
//!
//! Ignored (real platforms, `-- --ignored --test-threads=1`): D1 polled
//! through the Cloudflare API (`herdlake-test-p2-a`, `-b` and `-c`, which
//! must exist; only the table `herdlake_test_p5_acc` is created) and the Turso
//! database of the repository `.env` (`herdlake_test_p5_*` tables only).
//!
//! A source value compares equal when it converts to the lake column's
//! type and the lake holds that value, or when it does not fit and the
//! lake holds NULL with the original in `_hl_mismatch`. Source values are
//! read as typed tokens computed by SQLite itself (`typeof`, `hex`,
//! `printf`), so every platform reports them the same way.

mod common;

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use common::sdk::*;
use common::*;
use herdlake_core::config::{Config, LibsqlDatabase};
use herdlake_core::{Cell, SqlValue, Value, convert, encode_value};
use herdlake_ingest::current_sql;
use herdlake_lake::{Catalog, Role, open_lake};
use herdlake_sources::{ApiBudget, Client, D1Client, DbRef, LibsqlClient, SourceError};
use herdlake_testkit::{
    assert_test_name, env_var, libsql_available, libsql_lock, libsql_url, sqlite_dir,
};
use serde_json::json;

const MATCH_TIMEOUT: Duration = Duration::from_secs(180);

/// Tests that use the shared local libSQL database run one at a time:
/// `install` acts on the whole database.
static LIBSQL: Mutex<()> = Mutex::new(());

/// Ends a test whose local service is missing: a failure when
/// `HERDLAKE_REQUIRE_LOCAL_SERVICES=1`, otherwise a printed skip.
fn missing_service(why: &str) {
    if std::env::var("HERDLAKE_REQUIRE_LOCAL_SERVICES").as_deref() == Ok("1") {
        panic!("a required local service is missing: {why}");
    }
    eprintln!("skipped: {why}");
}

/// Skips the test when the SDK cannot run.
macro_rules! need_sdk {
    () => {
        if let Some(why) = sdk_missing() {
            missing_service(&why);
            return;
        }
    };
}

// ---------------------------------------------------------------- scenario

/// The steps of the scenario on table `t`, in order. Each step is one
/// transaction (one batch) per database, compared with the lake after it.
fn create_steps(t: &str) -> Vec<String> {
    let mut s = vec![format!(
        "CREATE TABLE {t} (id INTEGER PRIMARY KEY, name TEXT, qty INTEGER, price REAL, tag)"
    )];
    s.extend((1..=30).map(|i| {
        format!(
            "INSERT INTO {t} (id, name, qty, price, tag) VALUES ({i}, 'n{i}', {i}, {}, {})",
            i as f64 * 0.5,
            i * 10
        )
    }));
    s
}

/// (step name, statements) after the initial sync. The column drop is not
/// here: every kind of source has its own way to run it.
fn steps(t: &str) -> Vec<(&'static str, Vec<String>)> {
    vec![
        (
            "insert",
            vec![
                format!("INSERT INTO {t} (name, qty, price, tag) VALUES ('ins a', 1, 1.25, 5)"),
                format!(
                    "INSERT INTO {t} (name, qty, price, tag) VALUES ('ins b', NULL, NULL, NULL)"
                ),
                format!("INSERT INTO {t} (name, qty, price, tag) VALUES ('it''s', -7, -0.75, 9)"),
            ],
        ),
        (
            "update",
            vec![
                format!("UPDATE {t} SET name = 'upd ' || id, qty = qty + 100 WHERE id % 3 = 0"),
                format!("UPDATE {t} SET price = NULL WHERE id = 4"),
            ],
        ),
        (
            "delete",
            vec![
                format!("DELETE FROM {t} WHERE id % 7 = 0"),
                format!("DELETE FROM {t} WHERE name = 'ins b'"),
            ],
        ),
        (
            "primary key change",
            vec![
                format!("UPDATE {t} SET id = id + 1000 WHERE id IN (1, 2, 4)"),
                format!("UPDATE {t} SET id = 500, name = 'moved' WHERE id = 5"),
            ],
        ),
        (
            "mixed types",
            vec![
                // Text and a real in an INTEGER column, text in a REAL
                // column: SQLite keeps them, the lake can not.
                format!("UPDATE {t} SET qty = 'many' WHERE id = 8"),
                format!("UPDATE {t} SET qty = 2.5 WHERE id = 9"),
                format!("UPDATE {t} SET price = 'n/a' WHERE id = 10"),
                // The column without a type took BIGINT from its first
                // values: text, a blob and a real do not fit.
                format!("UPDATE {t} SET tag = 'text' WHERE id = 11"),
                format!("UPDATE {t} SET tag = X'00ff' WHERE id = 12"),
                format!("UPDATE {t} SET tag = 1.25 WHERE id = 13"),
                // Affinity converts these, so they fit.
                format!("UPDATE {t} SET name = 42 WHERE id = 15"),
                format!("UPDATE {t} SET qty = '77' WHERE id = 16"),
                // A blob in a TEXT column, an integer in a REAL column.
                format!(
                    "INSERT INTO {t} (id, name, qty, price, tag) VALUES (600, X'41', 'x', 3, 'mixed')"
                ),
            ],
        ),
        (
            "add column",
            vec![
                format!("ALTER TABLE {t} ADD COLUMN note TEXT DEFAULT 'none'"),
                format!("UPDATE {t} SET note = 'set ' || id WHERE id % 2 = 0"),
                format!(
                    "INSERT INTO {t} (name, qty, price, tag, note) VALUES ('after add', 1, 1.5, 7, 'new')"
                ),
            ],
        ),
    ]
}

fn drop_column(t: &str) -> Vec<String> {
    vec![format!("ALTER TABLE {t} DROP COLUMN price")]
}

fn after_drop(t: &str) -> Vec<String> {
    vec![
        format!("INSERT INTO {t} (name, qty, tag, note) VALUES ('after drop', 2, 8, 'n2')"),
        format!("UPDATE {t} SET qty = 3, note = 'later' WHERE id = 3"),
        format!("DELETE FROM {t} WHERE id = 6"),
    ]
}

/// One cell of a source row as a SQL expression yielding a typed token.
fn token_sql(column: &str) -> String {
    let c = format!("\"{}\"", column.replace('"', "\"\""));
    format!(
        "CASE typeof({c}) WHEN 'integer' THEN 'i:' || {c} WHEN 'real' THEN 'r:' || printf('%.17g', {c}) \
         WHEN 'text' THEN 'x:' || hex({c}) WHEN 'blob' THEN 'b:' || hex({c}) END"
    )
}

fn unhex(s: &str) -> Vec<u8> {
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
        .collect()
}

fn decode_token(t: Option<&str>) -> Value {
    let Some(t) = t else { return Value::Null };
    let (kind, rest) = t.split_at(2);
    match kind {
        "i:" => Value::Int(rest.parse().unwrap()),
        "r:" => Value::Real(rest.parse().unwrap()),
        "x:" => Value::Text(unhex(rest)),
        "b:" => Value::Blob(unhex(rest)),
        _ => panic!("bad token {t:?}"),
    }
}

/// A source database the scenario reads and writes.
trait SourceDb {
    /// Runs `statements` as one transaction.
    fn exec(&self, statements: &[String]);
    /// The rows of `sql`, every cell as text or NULL.
    fn query(&self, sql: &str) -> Vec<Vec<Option<String>>>;
    /// The database's name in the lake (`_hl_db`).
    fn lake_db(&self) -> String;
}

/// Columns and typed rows (by id) of table `t`.
type SourceTable = (Vec<String>, BTreeMap<i64, Vec<Value>>);

fn source_table(db: &dyn SourceDb, t: &str) -> SourceTable {
    let columns: Vec<String> = db
        .query(&format!(
            "SELECT name FROM pragma_table_xinfo('{t}') WHERE hidden = 0 ORDER BY cid"
        ))
        .into_iter()
        .map(|r| r[0].clone().unwrap())
        .collect();
    assert!(!columns.is_empty(), "table {t} has no columns");
    let select: Vec<String> = columns.iter().map(|c| token_sql(c)).collect();
    let id = columns.iter().position(|c| c == "id").unwrap();
    let rows = db
        .query(&format!("SELECT {} FROM {t}", select.join(", ")))
        .into_iter()
        .map(|r| {
            let values: Vec<Value> = r.iter().map(|c| decode_token(c.as_deref())).collect();
            let Value::Int(key) = values[id] else {
                panic!("id is not an integer")
            };
            (key, values)
        })
        .collect();
    (columns, rows)
}

fn lake_cell(v: duckdb::types::Value) -> Cell {
    use duckdb::types::Value as D;
    match v {
        D::Null => Cell::Null,
        D::BigInt(i) => Cell::Int(i),
        D::Int(i) => Cell::Int(i.into()),
        D::Double(d) => Cell::Double(d),
        D::Text(s) => Cell::Text(s),
        D::Blob(b) => Cell::Blob(b),
        other => panic!("unexpected lake value {other:?}"),
    }
}

/// Rows of `db` in the lake's current state of `table`: id to (lake
/// column name to cell) and the `_hl_mismatch` object.
type LakeRows = BTreeMap<
    i64,
    (
        BTreeMap<String, Cell>,
        serde_json::Map<String, serde_json::Value>,
    ),
>;

/// Differences between the source table and the lake, as readable lines
/// (test data only, so values may be shown).
fn differences(cfg: &Config, source: &str, t: &str, dbs: &[(String, SourceTable)]) -> Vec<String> {
    let conn = open_lake(&cfg.lake, Role::Commit).unwrap();
    let Some(layout) = Catalog::new(&conn).layout(source, t).unwrap() else {
        return vec![format!("{source}.{t} is not in the lake yet")];
    };
    let lake_cols: Vec<String> = layout.columns.iter().map(|c| c.lake.clone()).collect();
    let Some(id_col) = layout.columns.iter().find(|c| c.source == "id") else {
        return vec!["the lake has no id column".to_owned()];
    };
    let quoted: Vec<String> = lake_cols
        .iter()
        .map(|c| format!("\"{}\"", c.replace('"', "\"\"")))
        .collect();
    let mut out = Vec::new();
    for (name, (columns, source_rows)) in dbs {
        let mut lake: LakeRows = BTreeMap::new();
        let mut st = conn
            .prepare(&format!(
                "SELECT {}, _hl_mismatch FROM ({}) AS hl WHERE _hl_db = ?",
                quoted.join(", "),
                current_sql(&layout)
            ))
            .unwrap();
        let mut rows = st.query([name]).unwrap();
        let id_at = lake_cols.iter().position(|c| *c == id_col.lake).unwrap();
        while let Some(r) = rows.next().unwrap() {
            let mut cells = BTreeMap::new();
            for (i, c) in lake_cols.iter().enumerate() {
                cells.insert(c.clone(), lake_cell(r.get(i).unwrap()));
            }
            let misfits = match r.get::<_, Option<String>>(lake_cols.len()).unwrap() {
                Some(text) => serde_json::from_str(&text).unwrap(),
                None => serde_json::Map::new(),
            };
            let Cell::Int(id) = cells[&lake_cols[id_at]] else {
                out.push(format!("{name}: a lake row without an integer id"));
                continue;
            };
            if lake.insert(id, (cells, misfits)).is_some() {
                out.push(format!("{name}: id {id} twice in the lake"));
            }
        }
        for (id, values) in source_rows {
            let Some((cells, misfits)) = lake.remove(id) else {
                out.push(format!("{name}: id {id} missing in the lake"));
                continue;
            };
            let mut seen = Vec::new();
            for (c, v) in columns.iter().zip(values) {
                let Some(lc) = layout
                    .columns
                    .iter()
                    .find(|lc| lc.source.eq_ignore_ascii_case(c))
                else {
                    out.push(format!("{name}: column {c} is not in the lake"));
                    continue;
                };
                seen.push(lc.lake.clone());
                let cell = &cells[&lc.lake];
                let misfit = misfits.get(&lc.lake).and_then(|m| m.as_str());
                match convert(v, lc.ty) {
                    Some(expected) => {
                        if *cell != expected || misfit.is_some() {
                            out.push(format!(
                                "{name}: id {id} column {c}: source {v:?}, lake {cell:?} mismatch {misfit:?}"
                            ));
                        }
                    }
                    None => {
                        let expected = encode_value(v);
                        if *cell != Cell::Null || misfit != expected.as_deref() {
                            out.push(format!(
                                "{name}: id {id} column {c}: source {v:?} does not fit {:?}, lake {cell:?} mismatch {misfit:?}",
                                lc.ty
                            ));
                        }
                    }
                }
            }
            // A column the source no longer has holds nothing.
            for lc in &lake_cols {
                if !seen.contains(lc) && (cells[lc] != Cell::Null || misfits.contains_key(lc)) {
                    out.push(format!(
                        "{name}: id {id} dropped column {lc} still holds {:?} / {:?}",
                        cells[lc],
                        misfits.get(lc)
                    ));
                }
            }
        }
        for id in lake.keys() {
            out.push(format!("{name}: id {id} extra in the lake"));
        }
    }
    out
}

/// Waits until the lake equals every database of `dbs`. The sources are
/// read once (they do not change while the test waits), which keeps the
/// calls to hosted platforms few.
fn wait_equal(what: &str, cfg: &Config, source: &str, t: &str, dbs: &[&dyn SourceDb]) {
    let tables: Vec<(String, SourceTable)> = dbs
        .iter()
        .map(|d| (d.lake_db(), source_table(*d, t)))
        .collect();
    let start = Instant::now();
    loop {
        let diff = differences(cfg, source, t, &tables);
        if diff.is_empty() {
            println!("{what}: equal after {:.1} s", start.elapsed().as_secs_f64());
            return;
        }
        if start.elapsed() > MATCH_TIMEOUT {
            panic!(
                "{what}: the lake does not match after {MATCH_TIMEOUT:?} ({} differences): {:#?}",
                diff.len(),
                &diff[..diff.len().min(15)]
            );
        }
        std::thread::sleep(Duration::from_millis(500));
    }
}

/// The scenario. `dbs` already hold the table from [`create_steps`];
/// `drop` runs [`drop_column`] in every database the way the source kind
/// needs it.
fn run_scenario(
    label: &str,
    cfg: &Config,
    source: &str,
    t: &str,
    dbs: &[&dyn SourceDb],
    drop: &mut dyn FnMut(&[String]),
) {
    wait_equal(&format!("{label} initial"), cfg, source, t, dbs);
    for (step, statements) in steps(t) {
        for db in dbs {
            db.exec(&statements);
        }
        wait_equal(&format!("{label} {step}"), cfg, source, t, dbs);
    }
    drop(&drop_column(t));
    for db in dbs {
        db.exec(&after_drop(t));
    }
    wait_equal(&format!("{label} drop column"), cfg, source, t, dbs);
    let dup = duplicate_log_rows(cfg, source, t);
    assert!(dup.is_empty(), "{label}: duplicated log rows {dup:?}");
    // The comparison went through the `_hl_mismatch` branch: qty 'many'
    // and 2.5, tag 'text', X'00ff' and 1.25, name X'41' and qty 'x' are
    // still there in every database after the drop.
    let conn = open_lake(&cfg.lake, Role::Commit).unwrap();
    let layout = Catalog::new(&conn).layout(source, t).unwrap().unwrap();
    let misfits: i64 = conn
        .query_row(
            &format!(
                "SELECT count(*) FROM ({}) AS hl WHERE _hl_mismatch IS NOT NULL AND _hl_mismatch <> '{{}}'",
                current_sql(&layout)
            ),
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(
        misfits,
        6 * dbs.len() as i64,
        "{label}: rows with a value in _hl_mismatch"
    );
}

/// `herdlake migrate --all-dbs` of `statements` with serve stopped, then
/// serve again.
fn migrate_offline(
    lake: &Lake,
    serve: &mut Option<Serve>,
    source: &str,
    statements: &[String],
    env: &[(&str, &str)],
) {
    let s = serve.take().unwrap();
    assert!(s.stop().success(), "serve did not stop cleanly");
    lake.wait_lock_free();
    let file = lake.dir.path().join("drop.sql");
    std::fs::write(&file, statements.join(";\n") + ";\n").unwrap();
    let out = lake.run_env(
        &[
            "migrate",
            "--source",
            source,
            "--all-dbs",
            "--sql",
            file.to_str().unwrap(),
        ],
        env,
    );
    let text =
        String::from_utf8_lossy(&out.stdout).to_string() + &String::from_utf8_lossy(&out.stderr);
    // The env values are the source credentials.
    for (_, secret) in env {
        assert!(
            !text.contains(secret),
            "the migrate output holds a credential"
        );
    }
    assert!(out.status.success(), "migrate: {text}");
    let next = lake.serve("serve-after-migrate.log", env);
    next.wait_ready(Duration::from_secs(60));
    *serve = Some(next);
}

fn rt() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
}

fn text_cells(rows: &herdlake_core::Rows) -> Vec<Vec<Option<String>>> {
    rows.rows
        .iter()
        .map(|r| {
            r.iter()
                .map(|v| match v {
                    SqlValue::Null => None,
                    SqlValue::Text(t) => Some(t.clone()),
                    SqlValue::Int(i) => Some(i.to_string()),
                    SqlValue::Real(f) => Some(f.to_string()),
                })
                .collect()
        })
        .collect()
}

/// Runs a source call again after a transient error.
fn retry<T>(mut f: impl FnMut() -> Result<T, SourceError>) -> T {
    let mut attempt = 0;
    loop {
        attempt += 1;
        match f() {
            Ok(v) => return v,
            Err(SourceError::Transient(e)) if attempt < 5 => {
                eprintln!("retrying after a transient error: {e}");
                std::thread::sleep(Duration::from_secs(1));
            }
            Err(e) => panic!("source call failed: {e}"),
        }
    }
}

// ---------------------------------------------------------------- source kinds

struct SqliteFile {
    dir: std::path::PathBuf,
    name: String,
}

impl SqliteFile {
    fn conn(&self) -> rusqlite::Connection {
        let c = rusqlite::Connection::open(self.dir.join(format!("{}.db", self.name))).unwrap();
        c.busy_timeout(Duration::from_secs(30)).unwrap();
        c
    }
}

impl SourceDb for SqliteFile {
    fn exec(&self, statements: &[String]) {
        let c = self.conn();
        c.execute_batch(&format!(
            "BEGIN IMMEDIATE; {}; COMMIT;",
            statements.join("; ")
        ))
        .unwrap();
    }
    fn query(&self, sql: &str) -> Vec<Vec<Option<String>>> {
        let c = self.conn();
        let mut st = c.prepare(sql).unwrap();
        let n = st.column_count();
        st.query_map([], |r| {
            (0..n).map(|i| r.get::<_, Option<String>>(i)).collect()
        })
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
    }
    fn lake_db(&self) -> String {
        self.name.clone()
    }
}

/// A database reached through a [`Client`] (libSQL, Turso, D1 over the API).
struct Remote {
    client: Client,
    db: DbRef,
    lake_name: String,
}

impl SourceDb for Remote {
    fn exec(&self, statements: &[String]) {
        retry(|| rt().block_on(self.client.batch(&self.db, statements)));
    }
    fn query(&self, sql: &str) -> Vec<Vec<Option<String>>> {
        let r = retry(|| rt().block_on(self.client.batch(&self.db, &[sql.to_owned()])));
        text_cells(&r[0])
    }
    fn lake_db(&self) -> String {
        self.lake_name.clone()
    }
}

/// A database behind the SDK harness: `/d1/a`, `/do/<name>`, `/libsql/<name>`.
struct Pushed {
    routes: Arc<Harness>,
    prefix: String,
    lake_name: String,
}

impl Pushed {
    /// Creates the table through the SDK; the reply names the database.
    fn create(routes: &Arc<Harness>, prefix: &str, statements: &[String]) -> Self {
        let r = routes.post(
            &format!("{prefix}/exec"),
            json!({ "statements": statements }),
        );
        Self {
            routes: routes.clone(),
            prefix: prefix.to_owned(),
            lake_name: r["db"].as_str().unwrap().to_owned(),
        }
    }
}

impl SourceDb for Pushed {
    fn exec(&self, statements: &[String]) {
        self.routes.post(
            &format!("{}/exec", self.prefix),
            json!({ "statements": statements }),
        );
    }
    fn query(&self, sql: &str) -> Vec<Vec<Option<String>>> {
        let r = self
            .routes
            .post(&format!("{}/query", self.prefix), json!({ "sql": sql }));
        r["rows"]
            .as_array()
            .unwrap()
            .iter()
            .map(|row| {
                row.as_array()
                    .unwrap()
                    .iter()
                    .map(|v| match v {
                        serde_json::Value::Null => None,
                        serde_json::Value::String(s) => Some(s.clone()),
                        other => Some(other.to_string()),
                    })
                    .collect()
            })
            .collect()
    }
    fn lake_db(&self) -> String {
        self.lake_name.clone()
    }
}

// ---------------------------------------------------------------- local tests

#[test]
fn sqlite_files_match_through_every_kind_of_change() {
    let dir = sqlite_dir();
    let dbs: Vec<SqliteFile> = ["acc0", "acc1"]
        .iter()
        .map(|n| SqliteFile {
            dir: dir.path().to_owned(),
            name: (*n).to_owned(),
        })
        .collect();
    for db in &dbs {
        db.exec(&create_steps("acc"));
    }
    let lake = Lake::new(&format!(
        "[ingest]\ncommit_interval_ms = 300\nfold_interval_ms = 600\n\n{}",
        sqlite_source("files", dir.path(), "")
    ));
    let out = lake.run(&["install"]);
    assert!(
        out.status.success(),
        "install: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let first = lake.serve("serve.log", &[]);
    first.wait_ready(Duration::from_secs(60));
    let mut serve = Some(first);
    let refs: Vec<&dyn SourceDb> = dbs.iter().map(|d| d as &dyn SourceDb).collect();
    let cfg = lake.config();
    run_scenario("sqlite", &cfg, "files", "acc", &refs, &mut |sql| {
        migrate_offline(&lake, &mut serve, "files", sql, &[])
    });
    assert!(serve.take().unwrap().stop().success());

    // The comparison itself sees a change the lake does not have yet.
    dbs[0].exec(&[
        "UPDATE acc SET qty = 999 WHERE id = 3".to_owned(),
        "UPDATE acc SET tag = 'odd' WHERE id = 15".to_owned(),
        "DELETE FROM acc WHERE id = 16".to_owned(),
    ]);
    let tables: Vec<(String, SourceTable)> = refs
        .iter()
        .map(|d| (d.lake_db(), source_table(*d, "acc")))
        .collect();
    let diff = differences(&cfg, "files", "acc", &tables);
    assert_eq!(diff.len(), 3, "{diff:#?}");
}

fn local_libsql(table: &str) -> Remote {
    let database = LibsqlDatabase {
        name: "local".to_owned(),
        url: libsql_url().to_owned(),
        token: None,
    };
    let db = DbRef {
        name: database.name.clone(),
        locator: database.url.clone(),
    };
    let r = Remote {
        client: Client::Libsql(LibsqlClient::new(vec![database])),
        db,
        lake_name: "local".to_owned(),
    };
    reset_table(&r, table);
    r
}

/// Drops `table` and every Herdlake object of the database.
fn reset_table(r: &Remote, table: &str) {
    rt().block_on(async {
        let _ = herdlake_sources::uninstall(&r.client, &r.db).await;
    });
    r.exec(&[
        format!("DROP TABLE IF EXISTS {table}"),
        "DROP TABLE IF EXISTS _herdlake_changes".to_owned(),
        "DROP TABLE IF EXISTS _herdlake_meta".to_owned(),
    ]);
}

#[test]
fn libsql_matches_through_every_kind_of_change() {
    if !libsql_available() {
        missing_service(&format!("no libSQL server on {}", libsql_url()));
        return;
    }
    let _libsql = libsql_lock();
    let _guard = LIBSQL.lock().unwrap_or_else(|e| e.into_inner());
    let t = "herdlake_test_p5_acc";
    let db = local_libsql(t);
    db.exec(&create_steps(t));
    let lake = Lake::new(&format!(
        "[ingest]\ncommit_interval_ms = 300\nfold_interval_ms = 600\n\n\
         [[source]]\nname = \"lib\"\nkind = \"libsql\"\nmin_interval_ms = 200\nmax_interval_s = 1\n\
         databases = [{{ name = \"local\", url = {:?} }}]\n",
        libsql_url()
    ));
    let out = lake.run(&["install"]);
    assert!(
        out.status.success(),
        "install: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let first = lake.serve("serve.log", &[]);
    first.wait_ready(Duration::from_secs(60));
    let mut serve = Some(first);
    let cfg = lake.config();
    run_scenario("libsql", &cfg, "lib", t, &[&db], &mut |sql| {
        migrate_offline(&lake, &mut serve, "lib", sql, &[])
    });
    assert!(serve.take().unwrap().stop().success());
    reset_table(&db, t);
}

/// A lake with the push sources the harness reaches.
fn harness_lake(extra: &str) -> Lake {
    let source = |name: &str, kind: &str| {
        format!(
            "[[source]]\nname = {name:?}\nkind = {kind:?}\nmode = \"push\"\n\
             min_interval_ms = 100\ndiscover_interval_s = 1\n\n"
        )
    };
    Lake::new(&format!(
        "[server]\nlisten = \"127.0.0.1:0\"\npg_listen = \"127.0.0.1:0\"\npush_token = {TOKEN:?}\nhold_ms = 500\njob_timeout_s = 10\n\n\
         [ingest]\ncommit_interval_ms = 200\nfold_interval_ms = 400\nsnapshot_page_rows = 50\n\n{}{}{extra}",
        source("d1push", "d1"),
        source("rooms", "do"),
    ))
}

fn start_harness(lake: &Lake) -> (Serve, Arc<Harness>) {
    let serve = lake.serve("serve.log", &[]);
    let url = format!("http://{}", serve.listen_addr(Duration::from_secs(60)));
    let harness = Harness::start(&url, &lake.log("harness.log"));
    (serve, Arc::new(harness))
}

/// The SDK's `migrate()` in every database.
fn sdk_migrate(dbs: &[Pushed], statements: &[String]) {
    for db in dbs {
        db.routes.post(
            &format!("{}/migrate", db.prefix),
            json!({ "statements": statements }),
        );
    }
}

#[test]
fn d1_pushed_from_workerd_matches_through_every_kind_of_change() {
    need_sdk!();
    let lake = harness_lake("");
    let (serve, h) = start_harness(&lake);
    let dbs: Vec<Pushed> = ["/d1/a", "/d1/b"]
        .iter()
        .map(|p| Pushed::create(&h, p, &create_steps("acc")))
        .collect();
    let refs: Vec<&dyn SourceDb> = dbs.iter().map(|d| d as &dyn SourceDb).collect();
    let cfg = lake.config();
    run_scenario("d1 push", &cfg, "d1push", "acc", &refs, &mut |sql| {
        sdk_migrate(&dbs, sql)
    });
    drop(refs);
    drop(dbs);
    drop(h);
    assert!(serve.stop().success());
}

#[test]
fn durable_objects_pushed_from_workerd_match_through_every_kind_of_change() {
    need_sdk!();
    let lake = harness_lake("");
    let (serve, h) = start_harness(&lake);
    let dbs: Vec<Pushed> = ["/do/acc0", "/do/acc1"]
        .iter()
        .map(|p| Pushed::create(&h, p, &create_steps("acc")))
        .collect();
    let refs: Vec<&dyn SourceDb> = dbs.iter().map(|d| d as &dyn SourceDb).collect();
    let cfg = lake.config();
    run_scenario("do push", &cfg, "rooms", "acc", &refs, &mut |sql| {
        sdk_migrate(&dbs, sql)
    });
    drop(refs);
    drop(dbs);
    drop(h);
    assert!(serve.stop().success());
}

/// Push and the fallback poll at once on the same database: the SDK (in
/// Node, through the harness) pushes its writes while serve also polls the
/// libSQL server directly, and other writes reach the database without the
/// SDK, so only a poll or a later session can bring them in. Nothing is
/// lost or written twice.
#[test]
fn push_and_fallback_poll_together_through_the_sdk() {
    need_sdk!();
    if !libsql_available() {
        missing_service(&format!("no libSQL server on {}", libsql_url()));
        return;
    }
    let _libsql = libsql_lock();
    let _guard = LIBSQL.lock().unwrap_or_else(|e| e.into_inner());
    let t = "herdlake_test_p3_lib_both";
    let direct = local_libsql(t);
    let lake = harness_lake(&format!(
        "[[source]]\nname = \"libpush\"\nkind = \"libsql\"\nmode = \"push\"\n\
         min_interval_ms = 200\nmax_interval_s = 1\ndiscover_interval_s = 1\n\
         databases = [{{ name = \"lib\", url = {:?} }}]\n",
        libsql_url()
    ));
    let (serve, h) = start_harness(&lake);
    let pushed = Pushed::create(&h, "/libsql/lib", &create_steps(t));
    assert_eq!(pushed.lake_name, "lib");
    let direct = Remote {
        lake_name: "lib".to_owned(),
        ..direct
    };
    let cfg = lake.config();
    wait_equal("push and poll initial", &cfg, "libpush", t, &[&pushed]);

    // Both paths at once for 30 s: every other write through the SDK.
    let mut rng = Rng::new(31);
    let start = Instant::now();
    let (mut via_sdk, mut via_direct) = (0u32, 0u32);
    while start.elapsed() < Duration::from_secs(30) {
        let tick = rng.next() % 1_000_000;
        let sql = random_change(&mut rng, tick)
            .replace("items", t)
            .replace("(v, n)", "(name, qty)")
            .replace("SET v =", "SET name =")
            .replace(", n =", ", qty =");
        if rng.below(2) == 0 {
            pushed.exec(&[sql]);
            via_sdk += 1;
        } else {
            direct.exec(&[sql]);
            via_direct += 1;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    wait_equal("push and poll together", &cfg, "libpush", t, &[&pushed]);
    // Only writes the SDK never sees: the fallback poll alone brings them.
    for i in 0..20 {
        direct.exec(&[format!(
            "INSERT INTO {t} (name, qty) VALUES ('poll only', {i})"
        )]);
    }
    wait_equal("poll only", &cfg, "libpush", t, &[&pushed]);
    let dup = duplicate_log_rows(&cfg, "libpush", t);
    assert!(dup.is_empty(), "duplicated log rows {dup:?}");
    let polled = serve
        .log_text()
        .lines()
        .filter(|l| l.contains("libpush"))
        .count();
    println!(
        "{via_sdk} writes through the SDK, {via_direct} without it; {polled} serve log lines name libpush"
    );
    drop(pushed);
    drop(h);
    assert!(serve.stop().success());
    reset_table(&direct, t);
}

// ---------------------------------------------------------------- real platforms

const D1_DATABASES: [&str; 3] = [
    "herdlake-test-p2-a",
    "herdlake-test-p2-b",
    "herdlake-test-p2-c",
];
const REAL_TABLE: &str = "herdlake_test_p5_acc";

#[test]
#[ignore]
fn real_d1_polled_matches_through_every_kind_of_change() {
    let account = env_var("CLOUDFLARE_ACCOUNT_ID").expect("CLOUDFLARE_ACCOUNT_ID is not set");
    let token = env_var("CLOUDFLARE_API_TOKEN").expect("CLOUDFLARE_API_TOKEN is not set");
    let budget = Arc::new(ApiBudget::for_share(0.1));
    let d1 = D1Client::new(
        account.clone(),
        token.clone(),
        "herdlake-test-p2-*".to_owned(),
        budget.clone(),
    );
    let listed = rt().block_on(d1.list("herdlake-test-p2-")).unwrap();
    let client = Client::D1(d1);
    let dbs: Vec<Remote> = D1_DATABASES
        .iter()
        .map(|name| {
            let db = listed
                .iter()
                .find(|d| d.name == *name)
                .unwrap_or_else(|| panic!("D1 database {name} does not exist"))
                .clone();
            assert_test_name(&db.name);
            let r = Remote {
                client: client.clone(),
                db,
                lake_name: (*name).to_owned(),
            };
            reset_table(&r, REAL_TABLE);
            r.exec(&create_steps(REAL_TABLE));
            r
        })
        .collect();
    let lake = Lake::new(
        "[ingest]\ncommit_interval_ms = 500\n\n\
         [[source]]\nname = \"cf\"\nkind = \"d1\"\n\
         account_id = \"${HERDLAKE_TEST_CF_ACCOUNT}\"\napi_token = \"${HERDLAKE_TEST_CF_TOKEN}\"\n\
         match = \"herdlake-test-p2-?\"\napi_share = 0.2\nmin_interval_ms = 3000\nmax_interval_s = 6\n\
         discover_interval_s = 300\n",
    );
    let env = [
        ("HERDLAKE_TEST_CF_ACCOUNT", account.as_str()),
        ("HERDLAKE_TEST_CF_TOKEN", token.as_str()),
    ];
    let started = Instant::now();
    let out = lake.run_env(&["install"], &env);
    assert!(
        out.status.success(),
        "install: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let first = lake.serve("serve.log", &env);
    first.wait_ready(Duration::from_secs(60));
    let mut serve = Some(first);
    let refs: Vec<&dyn SourceDb> = dbs.iter().map(|d| d as &dyn SourceDb).collect();
    let cfg = lake.config();
    run_scenario("real d1", &cfg, "cf", REAL_TABLE, &refs, &mut |sql| {
        migrate_offline(&lake, &mut serve, "cf", sql, &env)
    });
    assert!(serve.take().unwrap().stop().success());
    let mut logs = String::new();
    for f in ["serve.log", "serve-after-migrate.log"] {
        logs += &std::fs::read_to_string(lake.log(f)).unwrap_or_default();
    }
    assert!(!logs.contains(&token), "a log holds the API token");
    println!(
        "real d1: {:?}, test-side API calls {}",
        started.elapsed(),
        budget.used()
    );
    for db in &dbs {
        reset_table(db, REAL_TABLE);
    }
}

fn turso() -> (Remote, String, String) {
    let url = env_var("TURSO_URL").expect("TURSO_URL is not set");
    let url = match url.strip_prefix("libsql://") {
        Some(rest) => format!("https://{rest}"),
        None => url,
    };
    let token = env_var("TURSO_KEY").expect("TURSO_KEY is not set");
    let database = LibsqlDatabase {
        name: "turso".to_owned(),
        url: url.clone(),
        token: Some(token.clone()),
    };
    let db = DbRef {
        name: database.name.clone(),
        locator: database.url.clone(),
    };
    (
        Remote {
            client: Client::Libsql(LibsqlClient::new(vec![database])),
            db,
            lake_name: "turso".to_owned(),
        },
        url,
        token,
    )
}

/// Refuses to run unless every table of the Turso database is a
/// `herdlake_test_*` table: install acts on the whole database.
fn turso_preflight(r: &Remote) {
    let objects = r.query("SELECT type, name, tbl_name FROM sqlite_schema");
    let unexpected: Vec<String> = objects
        .iter()
        .filter_map(|o| {
            let (kind, name, tbl) = (
                o[0].clone().unwrap_or_default(),
                o[1].clone().unwrap_or_default(),
                o[2].clone().unwrap_or_default(),
            );
            let lower = name.to_ascii_lowercase();
            let internal = lower.starts_with("sqlite_") || lower.starts_with("_herdlake_");
            (!internal && !tbl.starts_with("herdlake_test_")).then(|| format!("{kind} {name}"))
        })
        .collect();
    assert!(
        unexpected.is_empty(),
        "refusing to run: the Turso test database holds objects that are not herdlake_test_*: {}",
        unexpected.join(", ")
    );
}

#[test]
#[ignore]
fn real_turso_matches_through_every_kind_of_change() {
    let (db, url, token) = turso();
    turso_preflight(&db);
    reset_table(&db, REAL_TABLE);
    db.exec(&create_steps(REAL_TABLE));
    let lake = Lake::new(&format!(
        "[ingest]\ncommit_interval_ms = 500\n\n\
         [[source]]\nname = \"turso\"\nkind = \"libsql\"\nmin_interval_ms = 500\nmax_interval_s = 2\n\
         databases = [{{ name = \"turso\", url = {url:?}, token = \"${{HERDLAKE_TEST_TURSO_KEY}}\" }}]\n"
    ));
    let env = [("HERDLAKE_TEST_TURSO_KEY", token.as_str())];
    let out = lake.run_env(&["install"], &env);
    let install =
        String::from_utf8_lossy(&out.stdout).to_string() + &String::from_utf8_lossy(&out.stderr);
    assert!(
        !install.contains(&token),
        "the install output holds the Turso token"
    );
    assert!(out.status.success(), "install: {install}");
    let first = lake.serve("serve.log", &env);
    first.wait_ready(Duration::from_secs(60));
    let mut serve = Some(first);
    let cfg = lake.config();
    run_scenario(
        "real turso",
        &cfg,
        "turso",
        REAL_TABLE,
        &[&db],
        &mut |sql| migrate_offline(&lake, &mut serve, "turso", sql, &env),
    );
    assert!(serve.take().unwrap().stop().success());
    let mut logs = String::new();
    for f in ["serve.log", "serve-after-migrate.log"] {
        logs += &std::fs::read_to_string(lake.log(f)).unwrap_or_default();
    }
    assert!(!logs.is_empty(), "no serve log to check");
    assert!(!logs.contains(&token), "a log holds the Turso token");
    reset_table(&db, REAL_TABLE);
}

// ---------------------------------------------------------------- Iceberg

/// A snapshot that finishes after a publish pass already covered its start
/// batch: the `reset` row the swap writes to the change log carries that
/// start batch, so it must still reach the Iceberg change table (found by
/// the one-hour run of task 13, when the publisher appended only
/// `_hl_batch > published`).
#[test]
fn a_snapshot_after_a_publish_pass_reaches_the_iceberg_change_log() {
    use common::iceberg::*;
    let dir = sqlite_dir();
    let dbs = names("db", 2);
    sqlite_dbs(dir.path(), &dbs, 50);
    let prefix = unique_prefix();
    let lake = Lake::new(&format!(
        "[ingest]\ncommit_interval_ms = 200\nfold_interval_ms = 400\n\n{}\n{}",
        sqlite_source("files", dir.path(), "auto_install = true"),
        iceberg_section(ICEBERG_URI, &prefix)
    ));
    let ice = Iceberg::new(&prefix, lake.dir.path());
    let serve = lake.serve(
        "serve.log",
        &[("HERDLAKE_TEST_PUBLISH_INTERVAL_MS", "2000")],
    );
    serve.wait_ready(Duration::from_secs(60));
    let writer = Writer::sqlite(dir.path(), &dbs, 3, Duration::from_millis(10));
    std::thread::sleep(Duration::from_secs(2));
    writer.stop();
    let cfg = lake.config();
    wait_published(
        "before the snapshot",
        &ice,
        &cfg,
        "files",
        Duration::from_secs(20),
        || sqlite_rows(dir.path(), &dbs),
    );
    // No write in between: the snapshot starts at an already published batch.
    let out = lake.run(&["sync", "--source", "files", "--db", "db00"]);
    assert!(
        out.status.success(),
        "sync: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    std::thread::sleep(Duration::from_secs(5));
    let writer = Writer::sqlite(dir.path(), &dbs, 4, Duration::from_millis(10));
    std::thread::sleep(Duration::from_secs(1));
    writer.stop();
    wait_published(
        "after the snapshot",
        &ice,
        &cfg,
        "files",
        Duration::from_secs(20),
        || sqlite_rows(dir.path(), &dbs),
    );
    assert!(serve.stop().success());
}
