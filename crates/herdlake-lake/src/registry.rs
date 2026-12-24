use std::collections::{HashMap, HashSet};
use std::ops::{Deref, DerefMut};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use anyhow::{Result, bail};
use chrono::{DateTime, Utc};
use postgres::types::Type;
use postgres::{Client, IsolationLevel, Row, Statement};

use tracing::warn;

use crate::layout::raw_names;

/// The lake's version: the newest DuckLake snapshot id. Every write to the
/// lake makes a new snapshot, whichever process writes, so an unchanged
/// version means nothing in the lake changed. `public` is where DuckLake
/// keeps its tables, whatever the `search_path` of the connection: another
/// table of that name would never move.
const VERSION_SQL: &str = "SELECT max(snapshot_id) FROM public.ducklake_snapshot";

/// How often a version that cannot be read is logged.
const LOG_EVERY: Duration = Duration::from_secs(3600);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Status {
    Pending,
    Snapshotting,
    Live,
    Error,
    Deleted,
    NotInstalled,
    /// `herdlake purge` is erasing it: nothing syncs or installs it until
    /// the purge finishes and removes the row.
    Purging,
}

impl Status {
    /// Every status, in the order of a database's life.
    pub const ALL: [Status; 7] = [
        Status::Pending,
        Status::Snapshotting,
        Status::Live,
        Status::Error,
        Status::Deleted,
        Status::NotInstalled,
        Status::Purging,
    ];

    /// The name stored in the registry, such as `not_installed`.
    pub fn as_str(self) -> &'static str {
        match self {
            Status::Pending => "pending",
            Status::Snapshotting => "snapshotting",
            Status::Live => "live",
            Status::Error => "error",
            Status::Deleted => "deleted",
            Status::NotInstalled => "not_installed",
            Status::Purging => "purging",
        }
    }

    fn parse(s: &str) -> Result<Self> {
        Ok(match s {
            "pending" => Status::Pending,
            "snapshotting" => Status::Snapshotting,
            "live" => Status::Live,
            "error" => Status::Error,
            "deleted" => Status::Deleted,
            "not_installed" => Status::NotInstalled,
            "purging" => Status::Purging,
            other => bail!("unknown database status {other:?} in the registry"),
        })
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct DbRow {
    pub source: String,
    pub db: String,
    pub tenant: String,
    pub locator: String,
    pub status: Status,
    pub installed: bool,
    pub last_change_at: Option<DateTime<Utc>>,
    pub last_poll_at: Option<DateTime<Utc>>,
    pub error: Option<String>,
    pub error_count: i32,
    pub deleted_at: Option<DateTime<Utc>>,
    /// Something to look at that does not stop syncing, such as a missing
    /// tenant mapping.
    pub warning: Option<String>,
}

/// The databases of one workspace. Every query is scoped by `workspace_id`.
pub struct Registry {
    client: RegistryClient,
    workspace: String,
}

enum RegistryClient {
    Own(Box<Client>),
    /// The writer lock's connection, shared to keep one connection fewer.
    Lock(Arc<Mutex<LockGuard>>),
}

impl RegistryClient {
    fn get(&mut self) -> ClientRef<'_> {
        match self {
            Self::Own(c) => ClientRef::Own(c),
            Self::Lock(g) => ClientRef::Lock(g.lock().unwrap_or_else(|e| e.into_inner())),
        }
    }
}

/// The connection of a [`Registry`] for one use.
pub(crate) enum ClientRef<'a> {
    Own(&'a mut Client),
    Lock(MutexGuard<'a, LockGuard>),
}

impl Deref for ClientRef<'_> {
    type Target = Client;
    fn deref(&self) -> &Client {
        match self {
            Self::Own(c) => c,
            Self::Lock(g) => &g.client,
        }
    }
}

impl DerefMut for ClientRef<'_> {
    fn deref_mut(&mut self) -> &mut Client {
        match self {
            Self::Own(c) => c,
            Self::Lock(g) => &mut g.client,
        }
    }
}

/// Advisory lock classes (first key of the two-int form), so a workspace name
/// can never collide with the schema lock.
const WRITER_LOCK_CLASS: i32 = 0x484c_0001;

/// Whether this session holds an advisory lock of the class `$1`.
const HELD_SQL: &str = "SELECT EXISTS (SELECT 1 FROM pg_locks WHERE locktype = 'advisory' \
     AND pid = pg_backend_pid() AND granted AND classid::bigint = $1::bigint)";
const SCHEMA_LOCK_CLASS: i32 = 0x484c_0002;
const REWRITE_LOCK_CLASS: i32 = 0x484c_0003;

const SCHEMA_SQL: &str = "
CREATE SCHEMA IF NOT EXISTS herdlake;
CREATE TABLE IF NOT EXISTS herdlake.dbs (
    workspace_id text NOT NULL,
    source text NOT NULL,
    db text NOT NULL,
    tenant text NOT NULL,
    locator text NOT NULL,
    status text NOT NULL,
    installed boolean NOT NULL DEFAULT false,
    last_change_at timestamptz,
    last_poll_at timestamptz,
    error text,
    error_count integer NOT NULL DEFAULT 0,
    deleted_at timestamptz,
    PRIMARY KEY (workspace_id, source, db)
);
ALTER TABLE herdlake.dbs ADD COLUMN IF NOT EXISTS warning text;
ALTER TABLE herdlake.dbs ADD COLUMN IF NOT EXISTS read_at timestamptz;
CREATE TABLE IF NOT EXISTS herdlake.lake_state (
    workspace_id text NOT NULL,
    k text NOT NULL,
    v bigint NOT NULL,
    PRIMARY KEY (workspace_id, k)
);";

const COLUMNS: &str = "source, db, tenant, locator, status, installed, last_change_at, last_poll_at, \
     error, error_count, deleted_at, warning";

/// Creates the registry tables when missing.
fn ensure_schema(client: &mut Client) -> Result<()> {
    // Concurrent first starts would race on CREATE ... IF NOT EXISTS.
    let mut tx = client.transaction()?;
    tx.execute("SELECT pg_advisory_xact_lock($1, 0)", &[&SCHEMA_LOCK_CLASS])?;
    tx.batch_execute(SCHEMA_SQL)?;
    tx.commit()?;
    Ok(())
}

impl Registry {
    /// `url` is the catalog PostgreSQL (URI or `key=value`).
    pub fn connect(url: &str, workspace: &str) -> Result<Self> {
        let mut client = crate::pg::connect(url)
            .map_err(|e| anyhow::anyhow!("connecting to the registry: {e:#}"))?;
        ensure_schema(&mut client)?;
        Ok(Self {
            client: RegistryClient::Own(Box::new(client)),
            workspace: workspace.to_owned(),
        })
    }

    /// A registry on the connection of `guard`, the writer lock's, so a
    /// writer needs no connection of its own for it. Its statements wait
    /// while another user of the lock's connection runs one.
    pub fn on_lock(guard: Arc<Mutex<LockGuard>>, workspace: &str) -> Result<Self> {
        ensure_schema(&mut guard.lock().unwrap_or_else(|e| e.into_inner()).client)?;
        Ok(Self {
            client: RegistryClient::Lock(guard),
            workspace: workspace.to_owned(),
        })
    }

    pub(crate) fn client_mut(&mut self) -> ClientRef<'_> {
        self.client.get()
    }

    /// Inserts the row or replaces every field of the existing one.
    pub fn upsert_db(&mut self, row: &DbRow) -> Result<()> {
        self.client.get().execute(
            "INSERT INTO herdlake.dbs (workspace_id, source, db, tenant, locator, status, installed, \
             last_change_at, last_poll_at, error, error_count, deleted_at, warning) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13) \
             ON CONFLICT (workspace_id, source, db) DO UPDATE SET tenant = $4, locator = $5, \
             status = $6, installed = $7, last_change_at = $8, last_poll_at = $9, error = $10, \
             error_count = $11, deleted_at = $12, warning = $13",
            &[
                &self.workspace,
                &row.source,
                &row.db,
                &row.tenant,
                &row.locator,
                &row.status.as_str(),
                &row.installed,
                &row.last_change_at,
                &row.last_poll_at,
                &row.error,
                &row.error_count,
                &row.deleted_at,
                &row.warning,
            ],
        )?;
        Ok(())
    }

    /// A connection for reading only (the status report): no schema
    /// setup, so it never waits for the schema lock; `timeout` bounds the
    /// TCP connect and every statement (`statement_timeout`), and TCP
    /// keepalives detect a peer that went away. The startup handshake has
    /// no limit of its own in the PostgreSQL client: callers that must not
    /// hang run this on a thread they can give up on.
    pub fn connect_for_reading(url: &str, workspace: &str, timeout: Duration) -> Result<Self> {
        let mut prepared = crate::pg::prepare(url)
            .map_err(|e| anyhow::anyhow!("parsing the registry connection string: {e:#}"))?;
        let config = &mut prepared.config;
        let ms = timeout.as_millis().max(1);
        let options = match config.get_options() {
            Some(o) if !o.is_empty() => format!("{o} -c statement_timeout={ms}"),
            _ => format!("-c statement_timeout={ms}"),
        };
        config
            .connect_timeout(timeout)
            .options(&options)
            .keepalives(true)
            .keepalives_idle(Duration::from_secs(5))
            .keepalives_interval(Duration::from_secs(2))
            .keepalives_retries(3);
        let client = prepared
            .connect()
            .map_err(|e| anyhow::anyhow!("connecting to the registry: {e:#}"))?;
        Ok(Self {
            client: RegistryClient::Own(Box::new(client)),
            workspace: workspace.to_owned(),
        })
    }

    pub fn dbs(&mut self, source: &str) -> Result<Vec<DbRow>> {
        let rows = self.client.get().query(
            &format!(
                "SELECT {COLUMNS} FROM herdlake.dbs WHERE workspace_id = $1 AND source = $2 ORDER BY db"
            ),
            &[&self.workspace, &source],
        )?;
        rows.iter().map(from_row).collect()
    }

    /// Sets the status. A `purging` row keeps it (only another `purging`
    /// is written): the purge that set it removes the row when it ends.
    pub fn set_status(&mut self, source: &str, db: &str, status: Status) -> Result<()> {
        self.client.get().execute(
            "UPDATE herdlake.dbs SET status = $4 WHERE workspace_id = $1 AND source = $2 AND db = $3 \
             AND (status <> 'purging' OR $4 = 'purging')",
            &[&self.workspace, &source, &db, &status.as_str()],
        )?;
        Ok(())
    }

    /// Stores the message and counts it. The status is left to the caller:
    /// a live database with a transient error keeps serving.
    pub fn record_error(&mut self, source: &str, db: &str, message: &str) -> Result<()> {
        self.client.get().execute(
            "UPDATE herdlake.dbs SET error = $4, error_count = error_count + 1 \
             WHERE workspace_id = $1 AND source = $2 AND db = $3",
            &[&self.workspace, &source, &db, &message],
        )?;
        Ok(())
    }

    pub fn set_installed(&mut self, source: &str, db: &str, installed: bool) -> Result<()> {
        self.client.get().execute(
            "UPDATE herdlake.dbs SET installed = $4 WHERE workspace_id = $1 AND source = $2 AND db = $3",
            &[&self.workspace, &source, &db, &installed],
        )?;
        Ok(())
    }

    /// Marks the database deleted now. Its lake data is not touched. A
    /// `purging` row stays as it is.
    pub fn mark_deleted(&mut self, source: &str, db: &str) -> Result<()> {
        self.client.get().execute(
            "UPDATE herdlake.dbs SET status = $4, deleted_at = now() \
             WHERE workspace_id = $1 AND source = $2 AND db = $3 AND status <> 'purging'",
            &[&self.workspace, &source, &db, &Status::Deleted.as_str()],
        )?;
        Ok(())
    }

    /// Stores when databases were last polled, last had a change and last
    /// had a read committed, in one statement. A `None` keeps the stored
    /// value.
    pub fn record_polls(&mut self, source: &str, polls: &[PollTimes]) -> Result<()> {
        if polls.is_empty() {
            return Ok(());
        }
        let dbs: Vec<&str> = polls.iter().map(|p| p.db.as_str()).collect();
        let polled: Vec<Option<DateTime<Utc>>> = polls.iter().map(|p| p.last_poll_at).collect();
        let changed: Vec<Option<DateTime<Utc>>> = polls.iter().map(|p| p.last_change_at).collect();
        let read: Vec<Option<DateTime<Utc>>> = polls.iter().map(|p| p.read_at).collect();
        self.client.get().execute(
            "UPDATE herdlake.dbs d SET \
             last_poll_at = coalesce(u.polled, d.last_poll_at), \
             last_change_at = coalesce(u.changed, d.last_change_at), \
             read_at = coalesce(u.read, d.read_at) \
             FROM unnest($3::text[], $4::timestamptz[], $5::timestamptz[], $6::timestamptz[]) \
                 AS u(db, polled, changed, read) \
             WHERE d.workspace_id = $1 AND d.source = $2 AND d.db = u.db",
            &[&self.workspace, &source, &dbs, &polled, &changed, &read],
        )?;
        Ok(())
    }

    /// The stored `read_at` of the databases of `source` that have one.
    pub fn read_times(&mut self, source: &str) -> Result<HashMap<String, DateTime<Utc>>> {
        let rows = self.client.get().query(
            "SELECT db, read_at FROM herdlake.dbs \
             WHERE workspace_id = $1 AND source = $2 AND read_at IS NOT NULL",
            &[&self.workspace, &source],
        )?;
        Ok(rows.into_iter().map(|r| (r.get(0), r.get(1))).collect())
    }

    /// Tenants of `dbs` from a `(db TEXT, tenant TEXT)` table of this
    /// PostgreSQL database (`table` or `schema.table`). Databases without a
    /// row are left out.
    pub fn tenants(&mut self, table: &str, dbs: &[String]) -> Result<HashMap<String, String>> {
        let quoted = table
            .split('.')
            .map(|part| format!("\"{}\"", part.replace('"', "\"\"")))
            .collect::<Vec<_>>()
            .join(".");
        let rows = self.client.get().query(
            &format!("SELECT db, tenant FROM {quoted} WHERE db = ANY($1) AND tenant IS NOT NULL"),
            &[&dbs],
        )?;
        Ok(rows.iter().map(|r| (r.get(0), r.get(1))).collect())
    }

    /// Removes the row of a database. Nothing when it has none.
    pub fn delete_db(&mut self, source: &str, db: &str) -> Result<()> {
        self.client.get().execute(
            "DELETE FROM herdlake.dbs WHERE workspace_id = $1 AND source = $2 AND db = $3",
            &[&self.workspace, &source, &db],
        )?;
        Ok(())
    }

    /// Takes PostgreSQL's statistics of the registry table again, after
    /// `herdlake purge` removed rows: its most common values and histograms
    /// may show database and tenant names. What was collected is cleared
    /// first, as an ANALYZE of an empty table keeps it (the clearing needs
    /// PostgreSQL 18).
    pub fn analyze(&mut self) -> Result<()> {
        let clear: bool = self
            .client
            .get()
            .query_one(
                "SELECT to_regprocedure('pg_clear_attribute_stats(text,text,text,boolean)') IS NOT NULL",
                &[],
            )?
            .get(0);
        if clear {
            self.client.get().execute(
                "SELECT pg_clear_attribute_stats('herdlake', 'dbs', a.attname::text, false) \
                 FROM pg_attribute a \
                 WHERE a.attrelid = 'herdlake.dbs'::regclass AND a.attnum > 0 AND NOT a.attisdropped",
                &[],
            )?;
        }
        self.client.get().batch_execute("ANALYZE herdlake.dbs")?;
        Ok(())
    }

    pub fn clear_error(&mut self, source: &str, db: &str) -> Result<()> {
        self.client.get().execute(
            "UPDATE herdlake.dbs SET error = NULL, error_count = 0 \
             WHERE workspace_id = $1 AND source = $2 AND db = $3",
            &[&self.workspace, &source, &db],
        )?;
        Ok(())
    }
}

fn from_row(r: &Row) -> Result<DbRow> {
    Ok(DbRow {
        source: r.get(0),
        db: r.get(1),
        tenant: r.get(2),
        locator: r.get(3),
        status: Status::parse(r.get::<_, &str>(4))?,
        installed: r.get(5),
        last_change_at: r.get(6),
        last_poll_at: r.get(7),
        error: r.get(8),
        error_count: r.get(9),
        deleted_at: r.get(10),
        warning: r.get(11),
    })
}

/// One database's poll times for [`Registry::record_polls`].
#[derive(Debug, Clone, PartialEq)]
pub struct PollTimes {
    pub db: String,
    pub last_poll_at: Option<DateTime<Utc>>,
    pub last_change_at: Option<DateTime<Utc>>,
    /// The start of the last read whose changes are all committed.
    pub read_at: Option<DateTime<Utc>>,
}

/// Another process holds the writer lock of the workspace.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LockHeld;

impl std::fmt::Display for LockHeld {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("another herdlake process is using this lake")
    }
}

impl std::error::Error for LockHeld {}

/// Holds the writer lock for as long as it lives: the lock belongs to the
/// PostgreSQL session, so it also goes away if the process dies.
pub struct LockGuard {
    pub(crate) client: Client,
    /// The statements of [`LockGuard::check`] and
    /// [`LockGuard::check_version`], once prepared.
    held: Option<Statement>,
    version: Option<Statement>,
    /// The statement of [`LockGuard::version`], and when a failure of it
    /// was last logged.
    alone: Option<Statement>,
    logged: Option<Instant>,
    /// Whether [`ensure_schema`] ran on this connection.
    schema: bool,
}

impl LockGuard {
    /// Unix seconds of the last complete maintenance round of `workspace`,
    /// if one was recorded.
    pub fn maintained_at(&mut self, workspace: &str) -> Result<Option<i64>> {
        self.state(workspace, "maintained_at")
    }

    /// Records a complete maintenance round of `workspace` at `at` (Unix
    /// seconds).
    pub fn set_maintained_at(&mut self, workspace: &str, at: i64) -> Result<()> {
        self.set_state(workspace, "maintained_at", at)
    }

    fn state(&mut self, workspace: &str, key: &str) -> Result<Option<i64>> {
        self.ensure_schema()?;
        let row = self.client.query_opt(
            "SELECT v FROM herdlake.lake_state WHERE workspace_id = $1 AND k = $2",
            &[&workspace, &key],
        )?;
        Ok(row.map(|r| r.get(0)))
    }

    fn set_state(&mut self, workspace: &str, key: &str, value: i64) -> Result<()> {
        self.ensure_schema()?;
        self.client.execute(
            "INSERT INTO herdlake.lake_state (workspace_id, k, v) VALUES ($1, $2, $3) \
             ON CONFLICT (workspace_id, k) DO UPDATE SET v = excluded.v",
            &[&workspace, &key, &value],
        )?;
        Ok(())
    }

    fn ensure_schema(&mut self) -> Result<()> {
        if !self.schema {
            ensure_schema(&mut self.client)?;
            self.schema = true;
        }
        Ok(())
    }

    fn new(client: Client) -> Self {
        Self {
            client,
            held: None,
            version: None,
            alone: None,
            logged: None,
            schema: false,
        }
    }

    /// [`LockGuard::check`] and [`LockGuard::version`], in one round trip. Only the lock decides
    /// about an error: `None` when it is held but the version cannot be
    /// read.
    pub fn check_version(&mut self) -> Result<Option<i64>> {
        let Ok(row) = self.held_and_version() else {
            self.version = None;
            return self.check().map(|()| None);
        };
        if !row.get::<_, bool>(0) {
            bail!("the writer lock is no longer held");
        }
        Ok(row.get(1))
    }

    /// The lake version (the newest DuckLake snapshot id), or `None` when
    /// it cannot be read: treat that as changed. Says nothing about the
    /// lock: [`LockGuard::check`] notices a broken connection.
    pub fn version(&mut self) -> Option<i64> {
        let read = (|| -> Result<Option<i64>, postgres::Error> {
            let st = match &self.alone {
                Some(st) => st.clone(),
                None => {
                    let st = self.client.prepare(VERSION_SQL)?;
                    self.alone.insert(st).clone()
                }
            };
            Ok(self.client.query_one(&st, &[])?.get(0))
        })();
        match read {
            Ok(version) => version,
            Err(e) => {
                self.alone = None;
                if self.logged.is_none_or(|t| t.elapsed() >= LOG_EVERY) {
                    self.logged = Some(Instant::now());
                    warn!(error = %e, "reading the lake version failed; periodic work runs every round until it can be read");
                }
                None
            }
        }
    }

    /// Whether the lake was created: its DuckLake catalog is there.
    pub fn lake_exists(&mut self) -> Result<bool> {
        let rows = self.client.query_typed(
            "SELECT to_regclass('public.ducklake_snapshot') IS NOT NULL",
            &[],
        )?;
        Ok(rows.first().is_some_and(|r| r.get(0)))
    }

    /// Which of `tables` (source, source table) may have rows in segment
    /// `segment` (0 or 1), from the DuckLake catalog in four round trips
    /// however many tables there are. A table left out has none; one
    /// returned may turn out empty.
    pub fn segments_with_rows(
        &mut self,
        tables: &[(String, String)],
        segment: usize,
    ) -> Result<HashSet<(String, String)>> {
        let raw: Vec<(String, String)> = tables
            .iter()
            .map(|(s, t)| {
                let [_, _, seg0, seg1, _] = raw_names(s, t);
                if segment == 0 { seg0 } else { seg1 }
            })
            .collect();
        let schemas: Vec<&str> = raw.iter().map(|(s, _)| s.as_str()).collect();
        let names: Vec<&str> = raw.iter().map(|(_, t)| t.as_str()).collect();
        // One snapshot of the catalog: adding a column moves rows from an
        // inlined table the first query lists to a new one it does not.
        let mut tx = self
            .client
            .build_transaction()
            .isolation_level(IsolationLevel::RepeatableRead)
            .read_only(true)
            .start()?;
        // Untyped parameters: one round trip, without preparing first.
        let rows = tx.query_typed(
            "SELECT w.n, \
                    EXISTS (SELECT 1 FROM public.ducklake_data_file f \
                            WHERE f.table_id = t.table_id AND f.end_snapshot IS NULL), \
                    ARRAY(SELECT i.table_name::text FROM public.ducklake_inlined_data_tables i \
                          WHERE i.table_id = t.table_id) \
             FROM unnest($1::text[], $2::text[]) WITH ORDINALITY AS w(s, t, n) \
             JOIN public.ducklake_schema s ON lower(s.schema_name) = lower(w.s) AND s.end_snapshot IS NULL \
             JOIN public.ducklake_table t ON t.schema_id = s.schema_id AND lower(t.table_name) = lower(w.t) \
                  AND t.end_snapshot IS NULL",
            &[(&schemas, Type::TEXT_ARRAY), (&names, Type::TEXT_ARRAY)],
        )?;
        let mut found = HashSet::new();
        let mut look = Vec::new();
        for r in &rows {
            let n: i64 = r.get(0);
            if r.get(1) {
                found.insert(n);
                continue;
            }
            for table in r.get::<_, Vec<String>>(2) {
                look.push(format!(
                    "SELECT {n}::bigint WHERE EXISTS (SELECT 1 FROM public.\"{}\" \
                     WHERE _ducklake_end_snapshot IS NULL)",
                    table.replace('"', "\"\"")
                ));
            }
        }
        if !look.is_empty() {
            let rows = tx.query_typed(&look.join(" UNION ALL "), &[])?;
            found.extend(rows.iter().map(|r| r.get::<_, i64>(0)));
        }
        tx.commit()?;
        Ok(found
            .into_iter()
            .filter_map(|n| tables.get(usize::try_from(n - 1).ok()?).cloned())
            .collect())
    }

    fn held_and_version(&mut self) -> Result<Row, postgres::Error> {
        let st = match &self.version {
            Some(st) => st.clone(),
            None => {
                let sql = format!("SELECT ({HELD_SQL}), ({VERSION_SQL})");
                let st = self.client.prepare(&sql)?;
                self.version.insert(st).clone()
            }
        };
        self.client.query_one(&st, &[&i64::from(WRITER_LOCK_CLASS)])
    }

    /// Whether the lock is still held: an error when its connection broke
    /// (the session, and with it the lock, is gone) or the lock is not
    /// listed for the session. Writers stop writing on an error.
    pub fn check(&mut self) -> Result<()> {
        let fail = |e: postgres::Error| anyhow::anyhow!("checking the writer lock: {e}");
        let st = match &self.held {
            Some(st) => st.clone(),
            None => {
                let st = self.client.prepare(HELD_SQL).map_err(fail)?;
                self.held.insert(st).clone()
            }
        };
        let held: bool = self
            .client
            .query_one(&st, &[&i64::from(WRITER_LOCK_CLASS)])
            .map_err(fail)?
            .get(0);
        if !held {
            bail!("the writer lock is no longer held");
        }
        Ok(())
    }
}

/// Whether the lake on catalog `url` was created (its DuckLake catalog is
/// there), on a connection of its own; see [`Registry::lake_exists`].
pub fn lake_exists(url: &str) -> Result<bool> {
    let mut client =
        crate::pg::connect(url).map_err(|e| anyhow::anyhow!("connecting to the catalog: {e:#}"))?;
    let rows = client.query_typed(
        "SELECT to_regclass('public.ducklake_snapshot') IS NOT NULL",
        &[],
    )?;
    Ok(rows.first().is_some_and(|r| r.get(0)))
}

/// Takes the single-writer lock of a workspace on a dedicated connection.
/// Fails with [`LockHeld`] when another process holds it.
pub fn lock(url: &str, workspace: &str) -> Result<LockGuard> {
    let mut client = crate::pg::connect(url)
        .map_err(|e| anyhow::anyhow!("connecting for the writer lock: {e:#}"))?;
    let got: bool = client
        .query_one(
            "SELECT pg_try_advisory_lock($1, hashtext($2))",
            &[&WRITER_LOCK_CLASS, &workspace],
        )?
        .get(0);
    if !got {
        return Err(LockHeld.into());
    }
    Ok(LockGuard::new(client))
}

/// Takes the rewrite lock of a lake on a dedicated connection, for
/// `herdlake purge` and `herdlake retype`: exclusive, against every
/// Iceberg publish pass, which holds it shared ([`publish_lock`]), so a
/// publish never reads the lake before such a rewrite and commits after
/// it. There is one per catalog database (`url`), which identifies the
/// lake, so two spellings of the same data path cannot miss each other.
/// Waits up to `wait`, then fails with [`LockHeld`]. The lock goes with
/// the guard, or with the process.
pub fn rewrite_lock(url: &str, wait: Duration) -> Result<LockGuard> {
    advisory(url, wait, "pg_try_advisory_lock")
}

/// The rewrite lock held shared, for one Iceberg publish pass: passes do
/// not exclude each other (their commits are conditional), only purge and
/// retype. One try; [`LockHeld`] when a rewrite holds it.
pub fn publish_lock(url: &str) -> Result<LockGuard> {
    advisory(url, Duration::ZERO, "pg_try_advisory_lock_shared")
}

fn advisory(url: &str, wait: Duration, function: &str) -> Result<LockGuard> {
    let mut client = crate::pg::connect(url)
        .map_err(|e| anyhow::anyhow!("connecting for the rewrite lock: {e:#}"))?;
    let deadline = std::time::Instant::now() + wait;
    loop {
        let got: bool = client
            .query_one(&format!("SELECT {function}($1, 0)"), &[&REWRITE_LOCK_CLASS])?
            .get(0);
        if got {
            return Ok(LockGuard::new(client));
        }
        if std::time::Instant::now() >= deadline {
            return Err(LockHeld.into());
        }
        std::thread::sleep(Duration::from_millis(200));
    }
}
