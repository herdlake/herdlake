//! Runs statement batches on SQLite-family sources and finds their
//! databases. A batch is one transaction: every statement takes effect or
//! none does. Three kinds are polled: local SQLite files, libSQL servers
//! (sqld, Turso) over Hrana HTTP, and Cloudflare D1 over its REST API. Push
//! sources run their batches through the SDK in the customer's code (see
//! [`push`]).
//!
//! Errors never carry credentials. They carry the source's own message for
//! a failed statement, which names tables and columns but not row values.

mod budget;
mod d1;
mod libsql;
pub mod push;
mod sqlite;

use std::time::Duration;

use herdlake_core::config::{Mode, SourceKind, SourceSection};
use herdlake_core::{
    CaptureLimits, ColumnRow, ConfigError, IndexColumnRow, IndexRow, ObjectRow, PollRequest, Rows,
    SchemaProbe, SchemaReport, SchemaRows, SqlValue, install_sql, parse_poll, parse_schema,
    poll_sql, schema, uninstall_sql,
};

pub use budget::ApiBudget;
pub use d1::D1Client;
pub use libsql::LibsqlClient;
pub use push::{PushClient, PushHub};
pub use reqwest::Method;
pub use sqlite::{SqliteClient, disable_sqlite_memstatus};

/// One database of a source.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct DbRef {
    pub name: String,
    /// D1: the database uuid. libSQL: the URL. SQLite: the file path.
    /// Push sources: always `push`.
    pub locator: String,
}

#[derive(Debug, Clone, PartialEq, thiserror::Error)]
pub enum SourceError {
    /// The platform says the database does not exist.
    #[error("the database no longer exists")]
    Gone,
    #[error("rate limited, retry after {retry_after:?}")]
    RateLimited { retry_after: Duration },
    /// Anything that may succeed later: network, authentication, server
    /// errors, a locked database.
    #[error("temporary source error: {0}")]
    Transient(String),
    /// A statement failed; the batch was rolled back.
    #[error("statement failed: {0}")]
    Sql(String),
    /// A push source's database has no SDK request to run the batch, and
    /// no fallback was used: dormant, not an error.
    #[error("no SDK connection for this database right now")]
    Unreachable,
}

#[derive(Debug, Clone)]
pub enum Client {
    Sqlite(SqliteClient),
    Libsql(LibsqlClient),
    D1(D1Client),
    Push(PushClient),
}

impl Client {
    /// Builds the client for a configured poll source. D1 sources of the
    /// same account share one API budget. Push sources need a hub: see
    /// [`Client::push`].
    pub fn from_config(s: &SourceSection) -> Result<Self, ConfigError> {
        if s.mode == Mode::Push {
            return Err(ConfigError::Source {
                source_name: s.name.clone(),
                message: "push sources are built with Client::push".to_owned(),
            });
        }
        platform_client(s)
    }

    /// The client of a push source. With platform credentials
    /// ([`SourceSection::push_fallback`]) it also gets a fallback client
    /// that reads the databases directly while no SDK is waiting; the
    /// fallback finds databases by name only, so a missing `match` is `*`.
    pub fn push(s: &SourceSection, hub: PushHub) -> Result<Self, ConfigError> {
        if s.mode != Mode::Push {
            return Err(ConfigError::Source {
                source_name: s.name.clone(),
                message: "Client::push needs a source with mode \"push\"".to_owned(),
            });
        }
        let fallback = if s.push_fallback() {
            let mut f = s.clone();
            f.match_glob.get_or_insert_with(|| "*".to_owned());
            Some(platform_client(&f)?)
        } else {
            None
        };
        Ok(Self::Push(PushClient::new(hub, s.kind, fallback)))
    }

    /// Whether this is a push source that can read its databases directly.
    pub fn has_push_fallback(&self) -> bool {
        matches!(self, Self::Push(c) if c.has_fallback())
    }

    /// The tenant the SDK first gave for `db` (push sources only).
    pub fn push_contact_tenant(&self, db: &str) -> Option<String> {
        match self {
            Self::Push(c) => c.hub().contact_tenant(db),
            _ => None,
        }
    }

    /// Runs `stmts` in one transaction and returns one result per statement.
    /// On any error nothing has changed.
    pub async fn batch(&self, db: &DbRef, stmts: &[String]) -> Result<Vec<Rows>, SourceError> {
        if stmts.is_empty() {
            return Ok(Vec::new());
        }
        let rows = match self {
            Self::Sqlite(c) => c.batch(db, stmts).await?,
            Self::Libsql(c) => c.batch(db, stmts).await?,
            Self::D1(c) => c.batch(db, stmts).await?,
            Self::Push(c) => c.batch(db, stmts).await?,
        };
        if rows.len() != stmts.len() {
            return Err(SourceError::Transient(format!(
                "expected {} results, got {}",
                stmts.len(),
                rows.len()
            )));
        }
        Ok(rows)
    }

    /// How polls of this source notice schema changes. Hosted D1 refuses
    /// `PRAGMA schema_version` (SQLITE_AUTH), so it uses the signature.
    pub fn schema_probe(&self) -> SchemaProbe {
        match self {
            Self::Sqlite(_) | Self::Libsql(_) => SchemaProbe::Pragma,
            Self::D1(_) => SchemaProbe::Signature,
            Self::Push(c) => match c.kind() {
                SourceKind::D1 | SourceKind::Do => SchemaProbe::Signature,
                SourceKind::Libsql | SourceKind::Sqlite => SchemaProbe::Pragma,
            },
        }
    }

    /// Whether the database still exists, asked of the database itself.
    /// SQLite: whether its file is there (an unreadable file exists).
    /// libSQL: always, the databases come from the configuration. D1: its
    /// own endpoint, where only a 404 or code 7404 means it does not. Push:
    /// always.
    pub async fn exists(&self, db: &DbRef) -> Result<bool, SourceError> {
        match self {
            Self::Sqlite(_) => {
                let path = std::path::PathBuf::from(&db.locator);
                tokio::task::spawn_blocking(move || path.try_exists())
                    .await
                    .map_err(|e| SourceError::Transient(format!("worker thread failed: {e}")))?
                    .map_err(|e| {
                        SourceError::Transient(format!(
                            "cannot check the database file: {}",
                            e.kind()
                        ))
                    })
            }
            // Push databases are never marked deleted.
            Self::Libsql(_) | Self::Push(_) => Ok(true),
            Self::D1(c) => c.exists(&db.locator).await,
        }
    }

    /// The databases of this source, in no particular order.
    pub async fn discover(&self) -> Result<Vec<DbRef>, SourceError> {
        match self {
            Self::Sqlite(c) => c.discover().await,
            Self::Libsql(c) => Ok(c.discover()),
            Self::D1(c) => c.discover().await,
            Self::Push(c) => c.discover().await,
        }
    }
}

/// Builds the client that reads a source's databases directly.
fn platform_client(s: &SourceSection) -> Result<Client, ConfigError> {
    let missing = |field: &str| ConfigError::Source {
        source_name: s.name.clone(),
        message: format!("kind {:?} needs {field}", s.kind).to_ascii_lowercase(),
    };
    Ok(match s.kind {
        SourceKind::Sqlite => Client::Sqlite(SqliteClient::new(
            s.path.clone().ok_or_else(|| missing("path"))?.into(),
            s.match_glob.clone().ok_or_else(|| missing("match"))?,
        )),
        SourceKind::Libsql => Client::Libsql(LibsqlClient::new(s.databases.clone())),
        SourceKind::Do => {
            return Err(ConfigError::Source {
                source_name: s.name.clone(),
                message: "kind do is push-only".to_owned(),
            });
        }
        SourceKind::D1 => {
            let account = s.account_id.clone().ok_or_else(|| missing("account_id"))?;
            let budget = budget::for_account(&account, s.api_share);
            Client::D1(D1Client::new(
                account,
                s.api_token.clone().ok_or_else(|| missing("api_token"))?,
                s.match_glob.clone().ok_or_else(|| missing("match"))?,
                budget,
            ))
        }
    })
}

/// Reads the catalog in one batch and parses it.
pub async fn read_schema(client: &Client, db: &DbRef) -> Result<SchemaReport, SourceError> {
    let stmts = [
        schema::OBJECTS_SQL,
        schema::COLUMNS_SQL,
        schema::INDEXES_SQL,
        schema::INDEX_COLUMNS_SQL,
    ]
    .map(str::to_owned);
    let results = client.batch(db, &stmts).await?;
    let rows =
        schema_rows(&results).map_err(|e| SourceError::Sql(format!("catalog query: {e}")))?;
    Ok(parse_schema(&rows))
}

/// Sets up capture for every capturable table and returns the schema the
/// triggers were built from. Running it again replaces the triggers.
pub async fn install(
    client: &Client,
    db: &DbRef,
    limits: &CaptureLimits,
) -> Result<SchemaReport, SourceError> {
    let report = read_schema(client, db).await?;
    client.batch(db, &install_sql(&report, limits)).await?;
    Ok(report)
}

/// What [`install_with_probe`] did.
#[derive(Debug, Clone)]
pub struct Installed {
    /// The schema the triggers were built from.
    pub report: SchemaReport,
    /// The schema probe read in the install's transaction; `None` when the
    /// schema changed between the read the triggers were built from and
    /// the install: treat the schema as changed.
    pub probe: Option<String>,
    /// The schema version the install wrote.
    pub schema_ver: i64,
    /// Captured tables that lacked one of their insert, update or delete
    /// triggers right before the install (same transaction): writes to them
    /// since the triggers went away were not logged.
    pub unguarded: Vec<String>,
}

/// [`install`], and in the same transaction as the triggers: the
/// triggers present before, the schema read again, the schema version and
/// the schema probe polls compare with (see [`Client::schema_probe`]). A
/// probe taken later than the install could miss a change made in between.
pub async fn install_with_probe(
    client: &Client,
    db: &DbRef,
    limits: &CaptureLimits,
) -> Result<Installed, SourceError> {
    let report = read_schema(client, db).await?;
    let mut stmts = vec![schema::OBJECTS_SQL.to_owned()];
    stmts.extend(install_sql(&report, limits));
    let installed = stmts.len();
    stmts.extend(
        [
            schema::OBJECTS_SQL,
            schema::COLUMNS_SQL,
            schema::INDEXES_SQL,
            schema::INDEX_COLUMNS_SQL,
        ]
        .map(str::to_owned),
    );
    let probe = PollRequest {
        prune_below: None,
        check: None,
        after: i64::MAX,
        limit: 0,
        probe: client.schema_probe(),
    };
    stmts.extend(poll_sql(&probe));
    let results = client.batch(db, &stmts).await?;
    let before = &results[0];
    let present: Vec<&str> = (0..before.rows.len())
        .filter(|&i| matches!(before.get(i, "kind"), Some(SqlValue::Text(k)) if k == "trigger"))
        .filter_map(|i| match before.get(i, "name") {
            Some(SqlValue::Text(n)) => Some(n.as_str()),
            _ => None,
        })
        .collect();
    let unguarded = report
        .tables
        .iter()
        .filter(|t| {
            ["ai", "ad", "au"]
                .iter()
                .any(|k| !present.contains(&format!("_herdlake_{k}_{}", t.name).as_str()))
        })
        .map(|t| t.name.clone())
        .collect();
    let rows = schema_rows(&results[installed..installed + 4])
        .map_err(|e| SourceError::Sql(format!("catalog query: {e}")))?;
    let now = parse_schema(&rows);
    let polled = parse_poll(&probe, &results[installed + 4..])
        .map_err(|e| SourceError::Sql(format!("schema probe: {e}")))?;
    let same = now.fingerprint == report.fingerprint;
    Ok(Installed {
        report,
        probe: same.then_some(polled.schema_signature),
        schema_ver: polled.schema_ver,
        unguarded,
    })
}

/// Removes every Herdlake trigger. The change and meta tables stay.
pub async fn uninstall(client: &Client, db: &DbRef) -> Result<(), SourceError> {
    let report = read_schema(client, db).await?;
    client.batch(db, &uninstall_sql(&report)).await?;
    Ok(())
}

fn schema_rows(results: &[Rows]) -> Result<SchemaRows, String> {
    let [objects, columns, indexes, index_columns] = results else {
        return Err(format!("expected 4 results, got {}", results.len()));
    };
    Ok(SchemaRows {
        objects: each(objects)
            .into_iter()
            .map(|r| {
                Ok(ObjectRow {
                    name: r.text("name")?,
                    kind: r.text("kind")?,
                    without_rowid: r.int("without_rowid")?,
                })
            })
            .collect::<Result<_, String>>()?,
        columns: each(columns)
            .into_iter()
            .map(|r| {
                Ok(ColumnRow {
                    table: r.text("tbl")?,
                    name: r.text("name")?,
                    declared_type: r.text("declared_type")?,
                    not_null: r.int("not_null")?,
                    pk: r.int("pk")?,
                    hidden: r.int("hidden")?,
                    default_sql: r.opt_text("default_sql")?,
                })
            })
            .collect::<Result<_, String>>()?,
        indexes: each(indexes)
            .into_iter()
            .map(|r| {
                Ok(IndexRow {
                    table: r.text("tbl")?,
                    name: r.text("name")?,
                    origin: r.text("origin")?,
                    partial: r.int("partial")?,
                })
            })
            .collect::<Result<_, String>>()?,
        index_columns: each(index_columns)
            .into_iter()
            .map(|r| {
                Ok(IndexColumnRow {
                    index: r.text("idx")?,
                    column: r.opt_text("col")?,
                    collation: r.text("collation")?,
                })
            })
            .collect::<Result<_, String>>()?,
    })
}

fn each(rows: &Rows) -> Vec<Cell<'_>> {
    (0..rows.rows.len()).map(|i| Cell { rows, i }).collect()
}

/// One row of a catalog result, read by column name.
struct Cell<'a> {
    rows: &'a Rows,
    i: usize,
}

impl Cell<'_> {
    fn get(&self, column: &str) -> Result<&SqlValue, String> {
        self.rows
            .get(self.i, column)
            .ok_or_else(|| format!("column {column} is missing"))
    }

    fn int(&self, column: &str) -> Result<i64, String> {
        match self.get(column)? {
            SqlValue::Int(i) => Ok(*i),
            SqlValue::Real(f) if f.fract() == 0.0 && f.abs() <= 9_007_199_254_740_992.0 => {
                Ok(*f as i64)
            }
            _ => Err(format!("column {column} is not an integer")),
        }
    }

    fn opt_text(&self, column: &str) -> Result<Option<String>, String> {
        match self.get(column)? {
            SqlValue::Null => Ok(None),
            SqlValue::Text(t) => Ok(Some(t.clone())),
            _ => Err(format!("column {column} is not text")),
        }
    }

    /// Declared types and collations may be empty; SQLite gives '' for them.
    fn text(&self, column: &str) -> Result<String, String> {
        self.opt_text(column)?
            .ok_or_else(|| format!("column {column} is NULL"))
    }
}

/// Glob match over the whole name: `*` is any run of characters, `?` one
/// character. Everything else matches itself, case-sensitively.
pub fn glob_match(pattern: &str, name: &str) -> bool {
    let p: Vec<char> = pattern.chars().collect();
    let n: Vec<char> = name.chars().collect();
    let (mut pi, mut ni) = (0, 0);
    let mut star: Option<(usize, usize)> = None;
    while ni < n.len() {
        if pi < p.len() && (p[pi] == '?' || p[pi] == n[ni]) {
            pi += 1;
            ni += 1;
        } else if pi < p.len() && p[pi] == '*' {
            star = Some((pi, ni));
            pi += 1;
        } else if let Some((sp, sn)) = star {
            pi = sp + 1;
            ni = sn + 1;
            star = Some((sp, sn + 1));
        } else {
            return false;
        }
    }
    p[pi..].iter().all(|c| *c == '*')
}

/// The text before the first wildcard.
pub(crate) fn glob_prefix(pattern: &str) -> &str {
    pattern
        .find(['*', '?'])
        .map_or(pattern, |at| &pattern[..at])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn globs() {
        assert!(glob_match("herdlake-test-p2-*", "herdlake-test-p2-a"));
        assert!(glob_match("*", ""));
        assert!(glob_match("a*b*c", "aXXbYbZc"));
        assert!(glob_match("t?", "t1"));
        assert!(!glob_match("t?", "t12"));
        assert!(!glob_match("herdlake-test-p2-*", "herdlake-test-v4"));
        assert!(!glob_match("abc", "abcd"));
        assert_eq!(glob_prefix("herdlake-test-p2-*"), "herdlake-test-p2-");
        assert_eq!(glob_prefix("exact"), "exact");
    }
}
