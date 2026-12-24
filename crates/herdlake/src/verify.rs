//! `herdlake verify [--repair]`: compares every row of a source's
//! databases with the committed current state in the lake.
//!
//! Read-only and without the writer lock. Source tables are read page by
//! page with the snapshot SQL, the lake through [`current_sql`] (the state
//! table and both segments, not the memory buffer). Values are converted
//! to the lake column types before they are compared; a value the lake
//! keeps in `_hl_mismatch` compares with its original there.
//!
//! The source keeps changing while it is read, so the keys that differ
//! are checked again, once per database after one wait of
//! `3 * commit_interval_ms + fold_interval_ms`: the source is read, the
//! lake once it committed everything that read saw (it gets one more such
//! wait per database, else the tables are marked `lake behind`), and the
//! source once more. A key counts only when both source reads agree with
//! each other and not with the lake. Output names keys, never values.

use std::collections::hash_map::DefaultHasher;
use std::collections::{BTreeMap, HashMap};
use std::hash::{Hash, Hasher};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, bail};
use duckdb::Connection;
use duckdb::types::Value as DbValue;
use herdlake_core::ConfigSource;
use herdlake_core::config::{Config, Mode, SourceKind, SourceSection};
use herdlake_core::{
    Cell, SqlValue, Table, Value, convert, decode_row, encode_value, lake_column,
    newest_logged_seq_sql, parse_page, recheck_sql, snapshot_page_sql,
};
use herdlake_ingest::{current_sql, lake_offset};
use herdlake_lake::{Catalog, Registry, Role, Status, TableLayout, open_lake};
use herdlake_sources::{Client, DbRef, read_schema};
use tracing::info;

use crate::UsageError;
use crate::commands::{request_snapshot, require_serve, runtime};

/// Keys rechecked per source statement.
const RECHECK_CHUNK: usize = 200;
/// Keys listed per table.
const SAMPLE_KEYS: usize = 5;

/// The command line of `verify`.
#[derive(Debug, Clone)]
pub struct VerifyArgs {
    pub source: String,
    pub db: Option<String>,
    pub table: Option<String>,
    pub repair: bool,
    pub api_share: f64,
}

/// The outcome for one table of one database.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableDiff {
    pub source: String,
    pub db: String,
    pub table: String,
    /// Rows the source has and the lake lacks.
    pub missing: u64,
    /// Rows the lake has and the source lacks.
    pub extra: u64,
    /// Rows whose values differ.
    pub different: u64,
    /// Up to five keys, each as `<kind> <encoded key>`.
    pub sample_keys: Vec<String>,
    /// The lake had not committed what the source showed when the keys
    /// were checked again: the differences may be lag.
    pub lake_behind: bool,
}

impl TableDiff {
    pub fn is_ok(&self) -> bool {
        self.missing == 0 && self.extra == 0 && self.different == 0
    }

    /// One line, then one indented line per sample key.
    pub fn render(&self) -> String {
        let head = format!("{}/{}/{}", self.source, self.db, self.table);
        if self.is_ok() {
            return format!("{head}: ok\n");
        }
        let behind = if self.lake_behind {
            " (lake behind)"
        } else {
            ""
        };
        let mut out = format!(
            "{head}: {} missing, {} extra, {} different{behind}\n",
            self.missing, self.extra, self.different
        );
        for k in &self.sample_keys {
            out += &format!("  {k}\n");
        }
        out
    }
}

/// `herdlake verify`: prints one line per table, exits 1 on differences.
/// With `--repair`, requests a snapshot of the differing tables of each
/// database from the running serve, as `herdlake sync` does.
pub fn command(config: &ConfigSource, args: &VerifyArgs) -> Result<()> {
    let config = herdlake_core::load_config(config)?;
    if args.repair {
        require_serve(&config, "verify --repair")?;
    }
    let diffs = verify(&config, args)?;
    let mut differing: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
    for d in &diffs {
        print!("{}", d.render());
        if !d.is_ok() {
            differing.entry(&d.db).or_default().push(&d.table);
        }
    }
    if differing.is_empty() {
        return Ok(());
    }
    if args.repair {
        let conn = open_lake(&config.lake, Role::Commit)?;
        for (db, tables) in &differing {
            let mut tables: Vec<&str> = tables.clone();
            tables.sort_unstable();
            tables.dedup();
            request_snapshot(
                &conn,
                &args.source,
                db,
                Some(&serde_json::to_string(&tables)?),
            )?;
            println!(
                "{}/{db}: snapshot requested for {}",
                args.source,
                tables.join(", ")
            );
        }
    }
    let n: usize = differing.values().map(Vec::len).sum();
    bail!("{n} tables differ from the source")
}

/// Compares the selected databases and tables of `args.source` with the
/// lake. Databases that are not installed, or marked deleted, are skipped.
pub fn verify(cfg: &Config, args: &VerifyArgs) -> Result<Vec<TableDiff>> {
    let section = cfg
        .sources
        .iter()
        .find(|s| s.name == args.source)
        .ok_or_else(|| UsageError(format!("the configuration has no source {:?}", args.source)))?;
    if !(args.api_share > 0.0 && args.api_share <= 1.0) {
        return Err(UsageError("--api-share must be above 0 and at most 1".to_owned()).into());
    }
    let client = Client::from_config(&readable(section, args.api_share)?)?;
    let rt = runtime()?;
    let mut registry = Registry::connect(&cfg.lake.catalog, &cfg.workspace_id)?;
    let rows = registry.dbs(&section.name)?;
    if let Some(db) = &args.db
        && !rows.iter().any(|r| &r.db == db)
    {
        return Err(UsageError(format!(
            "source {:?} has no registered database {db:?}",
            section.name
        ))
        .into());
    }
    let found: HashMap<String, DbRef> = rt
        .block_on(client.discover())
        .with_context(|| format!("listing the databases of source {:?}", section.name))?
        .into_iter()
        .map(|d| (d.name.clone(), d))
        .collect();
    let conn = open_lake(&cfg.lake, Role::Query)?;
    let lake_tables = Catalog::new(&conn).tables(&section.name)?;
    let checker = Checker {
        client: &client,
        conn: &conn,
        rt: &rt,
        source: &section.name,
        page_rows: u32::try_from(cfg.ingest.snapshot_page_rows.max(1)).unwrap_or(u32::MAX),
        wait: Duration::from_millis(
            cfg.ingest
                .commit_interval_ms
                .saturating_mul(3)
                .saturating_add(cfg.ingest.fold_interval_ms),
        ),
    };

    if let Some(db) = &args.db {
        let skip = match rows.iter().find(|r| &r.db == db) {
            None => Some("is not registered"),
            Some(r) if r.status == Status::Deleted => Some("is marked deleted"),
            Some(r) if !r.installed => Some("has no capture installed"),
            Some(_) if !found.contains_key(db) => Some("is not listed by the source"),
            Some(_) => None,
        };
        if let Some(why) = skip {
            return Err(UsageError(format!(
                "database {db:?} of source {:?} {why}; nothing to verify",
                section.name
            ))
            .into());
        }
    }

    let mut out = Vec::new();
    let mut table_seen = false;
    let mut unregistered: Vec<&String> = found
        .keys()
        .filter(|name| !rows.iter().any(|r| &&r.db == name))
        .collect();
    unregistered.sort();
    for name in unregistered {
        if args.db.is_none() {
            println!("{}/{name}: skipped (not registered)", section.name);
        }
    }
    for row in &rows {
        if args.db.as_ref().is_some_and(|d| d != &row.db) {
            continue;
        }
        let skip = if row.status == Status::Deleted {
            Some("deleted")
        } else if !row.installed {
            Some("not installed")
        } else if !found.contains_key(&row.db) {
            Some("not listed by the source")
        } else {
            None
        };
        if let Some(why) = skip {
            println!("{}/{}: skipped ({why})", section.name, row.db);
            continue;
        }
        let dbref = &found[&row.db];
        let report = rt
            .block_on(read_schema(&client, dbref))
            .with_context(|| format!("reading the tables of database {:?}", row.db))?;
        // Source tables, then lake tables the database no longer has, by
        // lower-case name.
        let mut tables: BTreeMap<String, (String, Option<&Table>)> = BTreeMap::new();
        for t in &report.tables {
            tables.insert(t.name.to_ascii_lowercase(), (t.name.clone(), Some(t)));
        }
        for t in &lake_tables {
            tables
                .entry(t.to_ascii_lowercase())
                .or_insert_with(|| (t.clone(), None));
        }
        let mut compared = Vec::new();
        for (lower, (name, def)) in tables {
            if args
                .table
                .as_ref()
                .is_some_and(|t| t.to_ascii_lowercase() != lower)
            {
                continue;
            }
            table_seen = true;
            let layout = Catalog::new(&conn).layout(&section.name, &name)?;
            let first = checker
                .first_pass(dbref, def, layout.as_ref())
                .with_context(|| format!("verifying table {name:?} of database {:?}", row.db))?;
            // A lake table this database never had is not listed.
            if let Some(suspects) = first {
                compared.push((name, def, layout, suspects));
            }
        }
        out.extend(
            checker
                .recheck_db(dbref, compared)
                .with_context(|| format!("verifying database {:?}", row.db))?,
        );
    }
    if let Some(t) = &args.table
        && !table_seen
    {
        return Err(UsageError(format!(
            "no verified database of source {:?} has a table {t:?}",
            section.name
        ))
        .into());
    }
    if let Client::D1(c) = &client {
        info!(source = %section.name, api_calls = c.budget().used(), "api calls used");
    }
    Ok(out)
}

/// The section to read the source's databases directly with: a push
/// source needs platform credentials, which turn it into a poll source
/// here. D1 takes `api_share` of the account budget.
fn readable(section: &SourceSection, api_share: f64) -> Result<SourceSection> {
    let refused = || {
        UsageError(format!(
            "source {:?} is reached only through the SDK, so verify cannot read its databases; reconnect them with the SDK, then run herdlake sync",
            section.name
        ))
    };
    if section.kind == SourceKind::Do {
        return Err(refused().into());
    }
    let mut s = section.clone();
    if s.mode == Mode::Push {
        if !s.push_fallback() {
            return Err(refused().into());
        }
        s.mode = Mode::Poll;
        s.match_glob.get_or_insert_with(|| "*".to_owned());
    }
    s.api_share = api_share;
    Ok(s)
}

/// One compared value: the lake cell, or the encoded original that did
/// not fit it (kept in `_hl_mismatch`).
#[derive(Hash)]
enum Token {
    Null,
    Int(i64),
    Double(u64),
    Text(String),
    Blob(Vec<u8>),
    Misfit(String),
}

fn double(d: f64) -> Token {
    // Zero and NaN have more than one bit pattern.
    if d == 0.0 {
        Token::Double(0)
    } else if d.is_nan() {
        Token::Double(u64::MAX)
    } else {
        Token::Double(d.to_bits())
    }
}

fn from_cell(c: Cell) -> Token {
    match c {
        Cell::Null => Token::Null,
        Cell::Int(i) => Token::Int(i),
        Cell::Double(d) => double(d),
        Cell::Text(s) => Token::Text(s),
        Cell::Blob(b) => Token::Blob(b),
    }
}

fn from_lake(v: DbValue) -> Token {
    match v {
        DbValue::Null => Token::Null,
        DbValue::BigInt(i) => Token::Int(i),
        DbValue::Int(i) => Token::Int(i.into()),
        DbValue::SmallInt(i) => Token::Int(i.into()),
        DbValue::TinyInt(i) => Token::Int(i.into()),
        DbValue::Double(d) => double(d),
        DbValue::Float(f) => double(f.into()),
        DbValue::Text(s) => Token::Text(s),
        DbValue::Blob(b) => Token::Blob(b),
        other => Token::Text(format!("{other:?}")),
    }
}

/// A source column and where the lake keeps it.
struct Compared {
    /// Index into the layout's columns; `None` when the lake has no such
    /// column (its values can only be in `_hl_mismatch`).
    lake: Option<usize>,
    /// Its key in `_hl_mismatch`.
    misfit_key: String,
}

/// How rows of one table are reduced to a hash of their compared values.
struct Shape<'a> {
    layout: Option<&'a TableLayout>,
    columns: Vec<Compared>,
}

impl<'a> Shape<'a> {
    fn new(def: Option<&Table>, layout: Option<&'a TableLayout>) -> Self {
        let columns = def
            .map(|d| {
                d.columns
                    .iter()
                    .map(|c| {
                        let lake = layout.and_then(|l| {
                            l.columns
                                .iter()
                                .position(|lc| lc.source.eq_ignore_ascii_case(&c.name))
                        });
                        let misfit_key = match (lake, layout) {
                            (Some(j), Some(l)) => l.columns[j].lake.clone(),
                            _ => lake_column(&c.name),
                        };
                        Compared { lake, misfit_key }
                    })
                    .collect()
            })
            .unwrap_or_default();
        Self { layout, columns }
    }

    /// The hash of a source row (values in the source table's order),
    /// converted as the ingest converts it.
    fn source_hash(&self, values: &[Value]) -> Result<u64> {
        if values.len() != self.columns.len() {
            bail!(
                "a row has {} values for {} columns",
                values.len(),
                self.columns.len()
            );
        }
        let mut h = DefaultHasher::new();
        for (c, v) in self.columns.iter().zip(values) {
            let token = match (c.lake, self.layout) {
                (Some(j), Some(l)) => match convert(v, l.columns[j].ty) {
                    Some(cell) => from_cell(cell),
                    None => Token::Misfit(encode_value(v).unwrap_or_default()),
                },
                _ => match encode_value(v) {
                    None => Token::Null,
                    Some(e) => Token::Misfit(e),
                },
            };
            token.hash(&mut h);
        }
        Ok(h.finish())
    }

    /// `SELECT _hl_pk, <lake columns of the compared ones>, _hl_mismatch`
    /// of the committed rows of `db`, of the keys `keys` when given.
    fn lake_sql(&self, layout: &TableLayout, keys: Option<&[String]>) -> String {
        let mut cols = String::from("_hl_pk");
        for c in &self.columns {
            if let Some(j) = c.lake {
                cols += &format!(", {}", quote(&layout.columns[j].lake));
            }
        }
        cols += ", _hl_mismatch";
        let filter = match keys {
            None => String::new(),
            Some(keys) => {
                let list: Vec<String> = keys
                    .iter()
                    .map(|k| format!("'{}'", k.replace('\'', "''")))
                    .collect();
                format!(" AND _hl_pk IN ({})", list.join(", "))
            }
        };
        format!(
            "SELECT {cols} FROM ({}) AS hl WHERE _hl_db = ?{filter}",
            current_sql(layout)
        )
    }

    /// Key to row hash of the committed lake rows of `db`, of `keys`
    /// when given. Without `keys` the whole (db, table) is held in memory:
    /// about (key bytes + 8) bytes per row, plus the map's overhead. The
    /// `_hl_db` filter reaches the scan of the state table, where DuckLake
    /// skips data files by their `_hl_db` min/max; files written by commits
    /// hold many databases each, so most files are still read. The two
    /// segments are read whole (they hold only unfolded changes).
    fn lake_rows(
        &self,
        conn: &Connection,
        db: &str,
        keys: Option<&[String]>,
    ) -> Result<HashMap<String, u64>> {
        let Some(layout) = self.layout else {
            return Ok(HashMap::new());
        };
        let width = 2 + self.columns.iter().filter(|c| c.lake.is_some()).count();
        let mut st = conn.prepare(&self.lake_sql(layout, keys))?;
        let mut rows = st.query([db])?;
        let mut out = HashMap::new();
        while let Some(r) = rows.next()? {
            let pk: String = r.get(0)?;
            let misfits: serde_json::Map<String, serde_json::Value> =
                match r.get::<_, Option<String>>(width - 1)? {
                    // Its parser messages could quote values.
                    Some(t) => {
                        serde_json::from_str(&t).map_err(|_| anyhow!("malformed _hl_mismatch"))?
                    }
                    None => serde_json::Map::new(),
                };
            let mut h = DefaultHasher::new();
            let mut i = 1;
            for c in &self.columns {
                let misfit = misfits
                    .get(&c.misfit_key)
                    .map(|v| Token::Misfit(v.as_str().unwrap_or_default().to_owned()));
                let token = match c.lake {
                    Some(_) => {
                        let cell: DbValue = r.get(i)?;
                        i += 1;
                        misfit.unwrap_or_else(|| from_lake(cell))
                    }
                    None => misfit.unwrap_or(Token::Null),
                };
                token.hash(&mut h);
            }
            out.insert(pk, h.finish());
        }
        Ok(out)
    }
}

fn quote(ident: &str) -> String {
    format!("\"{}\"", ident.replace('"', "\"\""))
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Kind {
    Missing,
    Extra,
    Different,
}

impl Kind {
    fn name(self) -> &'static str {
        match self {
            Kind::Missing => "missing",
            Kind::Extra => "extra",
            Kind::Different => "different",
        }
    }

    /// What a key with these hashes in the source and the lake is.
    fn of(source: Option<u64>, lake: Option<u64>) -> Option<Self> {
        match (source, lake) {
            (Some(_), None) => Some(Kind::Missing),
            (None, Some(_)) => Some(Kind::Extra),
            (Some(s), Some(l)) if s != l => Some(Kind::Different),
            _ => None,
        }
    }
}

struct Checker<'a> {
    client: &'a Client,
    conn: &'a Connection,
    rt: &'a tokio::runtime::Runtime,
    source: &'a str,
    page_rows: u32,
    wait: Duration,
}

/// (committed seq, source seq) when the lake had not caught up.
type Lag = Option<(i64, i64)>;

/// A table of one database after the first pass: its name, source
/// definition, lake layout and the keys that differed.
type FirstPass<'t> = (String, Option<&'t Table>, Option<TableLayout>, Vec<String>);

impl Checker<'_> {
    /// Compares one table of one database once and returns the keys that
    /// differ. `None` when neither side has the table for this database.
    fn first_pass(
        &self,
        db: &DbRef,
        def: Option<&Table>,
        layout: Option<&TableLayout>,
    ) -> Result<Option<Vec<String>>> {
        let shape = Shape::new(def, layout);
        let mut lake = shape.lake_rows(self.conn, &db.name, None)?;
        if def.is_none() && lake.is_empty() {
            return Ok(None);
        }
        let mut suspects = Vec::new();
        if let Some(def) = def {
            let mut after: Option<Vec<Value>> = None;
            loop {
                let stmts = snapshot_page_sql(def, after.as_deref(), self.page_rows);
                let results = self.rt.block_on(self.client.batch(db, &stmts))?;
                let page = parse_page(def, &results)?;
                for (pk, row) in &page.rows {
                    let values = decode_row(row).map_err(|_| anyhow!("malformed encoded row"))?;
                    let h = shape.source_hash(&values)?;
                    if Kind::of(Some(h), lake.remove(pk)).is_some() {
                        suspects.push(pk.clone());
                    }
                }
                if page.rows.len() < self.page_rows as usize {
                    break;
                }
                after = page.last_key;
            }
        }
        suspects.extend(lake.into_keys());
        Ok(Some(suspects))
    }

    /// Checks the differing keys of every table of one database again,
    /// after one wait of `wait` for the whole database. The lake then gets
    /// one more `wait` in all to catch up with the source; when it does
    /// not, a warning goes to stderr and the tables are marked.
    fn recheck_db(&self, db: &DbRef, tables: Vec<FirstPass<'_>>) -> Result<Vec<TableDiff>> {
        let keys: usize = tables.iter().map(|t| t.3.len()).sum();
        let deadline = if keys > 0 {
            info!(source = %self.source, db = %db.name, keys, "checking keys that differ again");
            std::thread::sleep(self.wait);
            Instant::now() + self.wait
        } else {
            Instant::now()
        };
        let mut behind: Option<(i64, i64)> = None;
        let mut out = Vec::new();
        for (name, def, layout, suspects) in tables {
            let shape = Shape::new(def, layout.as_ref());
            let mut found: Vec<(Kind, String)> = Vec::new();
            let mut lake_behind = false;
            for chunk in suspects.chunks(RECHECK_CHUNK) {
                let (keys, lag) = self.recheck(db, def, &shape, chunk, deadline)?;
                if let Some(lag) = lag {
                    lake_behind = true;
                    behind = Some(lag);
                }
                found.extend(keys);
            }
            found.sort();
            let count = |k: Kind| found.iter().filter(|(x, _)| *x == k).count() as u64;
            out.push(TableDiff {
                source: self.source.to_owned(),
                db: db.name.clone(),
                table: name,
                missing: count(Kind::Missing),
                extra: count(Kind::Extra),
                different: count(Kind::Different),
                sample_keys: found
                    .iter()
                    .take(SAMPLE_KEYS)
                    .map(|(k, key)| format!("{} {key}", k.name()))
                    .collect(),
                lake_behind: lake_behind && !found.is_empty(),
            });
        }
        if let Some((committed, source)) = behind
            && out.iter().any(|d| d.lake_behind)
        {
            eprintln!(
                "{}/{}: lake is behind the source (committed {committed}, source {source}); differences may be lag",
                self.source, db.name
            );
        }
        Ok(out)
    }

    /// The keys of `keys` that still differ: read the source, wait (until
    /// `deadline` at most) for the lake to commit everything that read
    /// saw, read the lake, read the source again. Keys whose two source
    /// reads disagree are changing right now and are not counted. Also
    /// returns (committed seq, source seq) when the lake did not catch up.
    fn recheck(
        &self,
        db: &DbRef,
        def: Option<&Table>,
        shape: &Shape,
        keys: &[String],
        deadline: Instant,
    ) -> Result<(Vec<(Kind, String)>, Lag)> {
        let (first, seq) = self.source_rows(db, def, shape, keys)?;
        let committed = loop {
            let committed = lake_offset(self.conn, self.source, &db.name)?.map_or(0, |o| o.seq);
            if committed >= seq || Instant::now() >= deadline {
                break committed;
            }
            std::thread::sleep(Duration::from_millis(100));
        };
        let lake = shape.lake_rows(self.conn, &db.name, Some(keys))?;
        let (second, _) = self.source_rows(db, def, shape, keys)?;
        let found = keys
            .iter()
            .filter(|k| first.get(*k) == second.get(*k))
            .filter_map(|k| {
                Kind::of(first.get(k).copied(), lake.get(k).copied()).map(|kind| (kind, k.clone()))
            })
            .collect();
        Ok((found, (committed < seq).then_some((committed, seq))))
    }

    /// Key to row hash of the rows of `keys` in the source, and the seq of
    /// the newest logged change when they were read (what the lake has to
    /// commit to have seen everything that read saw).
    fn source_rows(
        &self,
        db: &DbRef,
        def: Option<&Table>,
        shape: &Shape,
        keys: &[String],
    ) -> Result<(HashMap<String, u64>, i64)> {
        let mut stmts = vec![newest_logged_seq_sql()];
        if let Some(def) = def {
            stmts.push(recheck_sql(def, keys).map_err(|_| anyhow!("malformed row key"))?);
        }
        let results = self.rt.block_on(self.client.batch(db, &stmts))?;
        let seq = match results.first().and_then(|r| r.get(0, "max_seq")) {
            Some(SqlValue::Int(s)) => *s,
            Some(SqlValue::Real(f)) => *f as i64,
            _ => bail!("the change sequence could not be read"),
        };
        let mut out = HashMap::new();
        if let Some(rows) = results.get(1) {
            for i in 0..rows.rows.len() {
                let (Some(SqlValue::Text(pk)), Some(SqlValue::Text(row))) =
                    (rows.get(i, "pk"), rows.get(i, "row"))
                else {
                    bail!("unexpected recheck result");
                };
                let values = decode_row(row).map_err(|_| anyhow!("malformed encoded row"))?;
                out.insert(pk.clone(), shape.source_hash(&values)?);
            }
        }
        Ok((out, seq))
    }
}
