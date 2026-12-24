//! Publishes the committed, folded lake tables as Iceberg tables.
//!
//! Every source becomes a namespace (`namespace_prefix` plus the source
//! name) and every source table two Iceberg v2 tables: `<table>` with the
//! current state, replaced whole on each change, and `<table>_changes`
//! with the change log, appended batch by batch. Neither ever gets delete
//! files: DuckDB writes the Parquet files, this module writes the
//! manifests and swaps the snapshot in one conditional commit
//! (`assert-table-uuid` and `assert-ref-snapshot-id`), so a concurrent
//! publisher fails with a conflict instead of overwriting. The catalog is
//! an Iceberg REST catalog or, with `catalog = "postgres"`, the tables of
//! the Iceberg JDBC catalog in PostgreSQL ([`pgcatalog`]).
//!
//! Snapshot properties carry the progress: `herdlake.marker` on the state
//! table (see [`plan_tables`]) and a [`Watermark`] on the change table.
//! After each successful commit, snapshots
//! older than `snapshot_retention_s` expire (the current one stays) and the
//! `hl-` files only they referenced are deleted, as are unreferenced `hl-`
//! files older than an hour (left by interrupted runs).
//!
//! The publisher blocks: call it from a plain thread, not from inside an
//! async runtime.

mod files;
mod pgcatalog;
mod rest;
mod sigv4;

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use ::iceberg::spec::{
    ManifestFile, NestedField, PrimitiveLiteral, PrimitiveType, Schema, SchemaRef, TableMetadata,
    Type,
};
use anyhow::{Context, Result, anyhow, bail, ensure};
use chrono::{DateTime, Utc};
use duckdb::{Connection, params};
use herdlake_core::config::{Config, IcebergSection, S3Section};
use herdlake_core::{lake_table, log_table};
use serde_json::{Value, json};
use uuid::Uuid;

use crate::layout::Catalog;
use crate::{pg_conninfo, split_password};
use files::{Entry, LiveFile, Storage, object_key};
use pgcatalog::PgCatalog;
use rest::{Auth, Conflict, Rest};
use sigv4::SigV4Creds;

/// State table snapshot property: what the snapshot was made from.
const MARKER_PROPERTY: &str = "herdlake.marker";
/// Change table snapshot property: [`Watermark::batch`].
const BATCH_PROPERTY: &str = "herdlake.batch";
/// Change table snapshot property: [`Watermark::row`].
const ROW_PROPERTY: &str = "herdlake.row";
/// Change table snapshot property: [`Watermark::snaps`].
const SNAPS_PROPERTY: &str = "herdlake.snaps";
/// Unreferenced `hl-` files older than this were left by an interrupted run.
const ORPHAN_AGE: Duration = Duration::from_secs(3600);
/// Past this many manifests an append merges the old ones into one.
const MAX_MANIFESTS: usize = 32;

/// What the publisher needs of a catalog. A commit that loses a race
/// fails with [`Conflict`].
pub(crate) trait CatalogClient: Send + Sync {
    /// Creates the namespace unless it exists, at `location` when given.
    fn ensure_namespace(&self, namespace: &str, location: Option<&str>) -> Result<()>;
    /// The table's metadata; `None` when it does not exist.
    fn load(&self, namespace: &str, table: &str) -> Result<Option<TableMetadata>>;
    /// Creates an unpartitioned v2 table with `fields` (Iceberg JSON), at
    /// `location` or where the catalog puts it.
    fn create(
        &self,
        namespace: &str,
        table: &str,
        fields: Vec<Value>,
        location: Option<&str>,
    ) -> Result<TableMetadata>;
    /// Commits `updates` (REST JSON) if `requirements` hold; the new
    /// metadata.
    fn commit(
        &self,
        namespace: &str,
        table: &str,
        requirements: Vec<Value>,
        updates: Vec<Value>,
    ) -> Result<TableMetadata>;
    /// Deletes the old metadata files a catalog does not delete itself.
    /// Runs only with cleanup on.
    fn prune_metadata(&self, _namespace: &str, _table: &str) -> Result<()> {
        Ok(())
    }
    /// See [`Publisher::set_before_swap`].
    #[cfg(feature = "test-hooks")]
    fn set_before_swap(&mut self, _hook: Option<CommitHook>) -> Result<()> {
        bail!("only the PostgreSQL catalog swaps rows")
    }
}

/// The properties of the tables Herdlake creates.
fn table_properties() -> HashMap<String, String> {
    [
        ("format-version", "2"),
        // Java-based catalogs then drop old metadata files themselves.
        ("write.metadata.delete-after-commit.enabled", "true"),
        ("write.metadata.previous-versions-max", "10"),
    ]
    .into_iter()
    .map(|(k, v)| (k.to_owned(), v.to_owned()))
    .collect()
}

/// See [`TablePlan::changes_select`].
pub type ChangesSelect = Box<dyn Fn(&str, &str) -> String + Send + Sync>;

/// What to publish for one source table.
pub struct TablePlan {
    pub source: String,
    /// The source table name; the Iceberg tables are named like the
    /// query views (`lake_table` and `log_table` of it).
    pub table: String,
    /// The current state, with the columns of the query view.
    pub state_select: String,
    /// `changes_select(columns, condition)`: `SELECT columns` over the
    /// change log rows for which the SQL `condition` holds. The condition
    /// names `_hl_batch`, `op` and `rowid` (the DuckLake row id of the
    /// change log); `columns` is `*` or an aggregate such as `count(*)`.
    pub changes_select: ChangesSelect,
    /// Equal markers mean an equal current state.
    pub marker: String,
    /// The newest folded batch of the change log; `-1` when empty.
    pub max_batch: i64,
    /// Change files whose every row was committed before this are dropped.
    pub retention_cutoff: Option<DateTime<Utc>>,
}

impl std::fmt::Debug for TablePlan {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TablePlan")
            .field("source", &self.source)
            .field("table", &self.table)
            .field("marker", &self.marker)
            .field("max_batch", &self.max_batch)
            .field("retention_cutoff", &self.retention_cutoff)
            .finish_non_exhaustive()
    }
}

/// Which change log rows a change table holds, stored as properties of
/// its snapshot and committed with the rows they describe, so a publish
/// that dies before its commit leaves the old watermark and a retry
/// selects the same rows again.
///
/// Every append reads the change log and `_herdlake.snapshots` in one
/// lake snapshot (a read-only transaction around the selection and the
/// Parquet write), and stores what that read covered:
///
/// - `batch`: the table holds every row with `_hl_batch <= batch` that the
///   read saw, and the read saw every row folded up to the plan's batch;
/// - `row`: the highest DuckLake row id among the rows taken;
/// - `snaps`: the highest DuckLake row id of `_herdlake.snapshots` the read
///   saw.
///
/// Folds append whole batches in order, so a row committed after the read
/// normally has a batch above `batch` and the next append takes it. The
/// one exception is the `reset` row of a snapshot swap: it keeps the base
/// batch its snapshot started at, which an earlier append may already
/// have covered, however that snapshot's start interleaved with commits.
/// The swap writes the reset row and the snapshot's `finished` row in one
/// transaction, inserting the latter anew, and DuckLake gives a table's
/// rows ids in commit order. So the snapshots finished after the read are
/// exactly the `finished` rows with a row id above `snaps`, and their
/// reset rows have a row id above `row`. The next append takes those as
/// late rows: `op = 'reset'`, `_hl_batch` one of those snapshots' base
/// batches at or below `batch`, row id above `row`. A snapshot that stays
/// `running` adds nothing to that scan, and the batch list keeps it to the
/// files holding those batches.
///
/// That makes each change log row reach the change table once, provided
/// that (1) only snapshot swaps write rows at or below a folded batch,
/// (2) each swap marks its snapshot `finished` in the same transaction,
/// and (3) DuckLake keeps row ids in commit order and keeps them through
/// inlining flushes, compaction, rewrites and snapshot expiry, which was
/// verified on the DuckDB and DuckLake versions this crate pins, not taken
/// from a specification.
///
/// Late rows are appended after rows with higher batches, so the Iceberg
/// file order is not batch order; their `_hl_seq` and `_hl_batch` are the
/// lake's.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Watermark {
    batch: i64,
    /// `None` for a table published before row ids were tracked: it holds
    /// every row with `_hl_batch <= batch`, late rows of that time
    /// included or lost.
    row: Option<i64>,
    /// `None` like `row`: no late rows are looked for until the next
    /// append records it.
    snaps: Option<i64>,
}

impl Watermark {
    /// An empty change table.
    const EMPTY: Watermark = Watermark {
        batch: -1,
        row: Some(-1),
        snaps: Some(-1),
    };

    fn read(properties: &HashMap<String, String>) -> Result<Watermark> {
        let number = |key: &str| -> Result<Option<i64>> {
            properties
                .get(key)
                .map(|v| v.parse::<i64>())
                .transpose()
                .with_context(|| format!("the change table has an invalid {key} property"))
        };
        let batch = number(BATCH_PROPERTY)?
            .context("the change table was last written by something else")?;
        let row = number(ROW_PROPERTY)?;
        let snaps = row.and(number(SNAPS_PROPERTY)?);
        Ok(Watermark { batch, row, snaps })
    }

    fn summary(&self) -> HashMap<String, String> {
        let mut out = HashMap::from([(BATCH_PROPERTY.to_owned(), self.batch.to_string())]);
        if let (Some(row), Some(snaps)) = (self.row, self.snaps) {
            out.insert(ROW_PROPERTY.to_owned(), row.to_string());
            out.insert(SNAPS_PROPERTY.to_owned(), snaps.to_string());
        }
        out
    }
}

/// What one append takes from the change log, read in one lake snapshot.
struct Selection {
    /// The conditions of the rows to take; empty when there are none.
    parts: Vec<String>,
    /// Rows among them below the old watermark's batch (reset rows).
    late_rows: i64,
    /// The snapshots table's highest row id in the read.
    snaps: i64,
}

impl Selection {
    /// The rows to take, as one select.
    fn select(&self, plan: &TablePlan) -> Option<String> {
        match self.parts.as_slice() {
            [] => None,
            [one] => Some((plan.changes_select)("*", one)),
            parts => Some(
                parts
                    .iter()
                    .map(|p| format!("SELECT * FROM ({})", (plan.changes_select)("*", p)))
                    .collect::<Vec<_>>()
                    .join(" UNION ALL "),
            ),
        }
    }

    /// The highest row id among the rows to take; `-1` when none.
    fn max_row(&self, conn: &Connection, plan: &TablePlan) -> Result<i64> {
        let mut best = -1;
        for part in &self.parts {
            let sql = (plan.changes_select)("coalesce(max(rowid), -1)", part);
            let row: i64 = conn
                .query_row(&sql, [], |r| r.get(0))
                .context("reading the row ids to publish")?;
            best = best.max(row);
        }
        Ok(best)
    }
}

/// The highest DuckLake row id of `_herdlake.snapshots`; `-1` when empty.
fn snapshots_row(conn: &Connection) -> Result<i64> {
    conn.query_row(
        "SELECT coalesce(max(rowid), -1) FROM lake._herdlake.snapshots",
        [],
        |r| r.get(0),
    )
    .context("reading the snapshot rows")
}

/// What happened to one Iceberg table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Step {
    /// Nothing changed since the last publish.
    Skipped,
    Published {
        rows: u64,
    },
    /// The text holds neither the token nor row values.
    Failed(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublishOutcome {
    pub state: Step,
    pub changes: Step,
    /// Expiring old snapshots or deleting old files failed after a
    /// successful publish (the steps still say `Published`); the next
    /// commit tries again. Same redaction as [`Step::Failed`].
    pub cleanup_error: Option<String>,
}

/// A step, and a cleanup error that followed a successful commit.
type Done = (Step, Option<anyhow::Error>);

type CommitHook = Box<dyn Fn(&str) -> Result<()> + Send + Sync>;

pub struct Publisher {
    catalog: Box<dyn CatalogClient>,
    storage: Arc<Storage>,
    namespace_prefix: String,
    /// The `location` of the namespaces this creates; tables go below it.
    location: Option<String>,
    /// Off: nothing is expired or deleted.
    cleanup: bool,
    retention: Duration,
    orphan_age: Duration,
    namespaces: Mutex<HashSet<String>>,
    /// Files a manifest list or manifest references, by its path. Both are
    /// immutable, so the entries stay valid until the file is deleted.
    references: Mutex<HashMap<String, Arc<Vec<String>>>>,
    before_commit: Option<CommitHook>,
    /// The count queries of late-row scans, for tests.
    #[cfg(feature = "test-hooks")]
    late_scans: Mutex<Vec<String>>,
    /// Texts that must never appear in an error.
    secrets: Vec<String>,
}

// The publish thread owns a publisher, and tests share one across threads.
const _: () = {
    const fn send_sync<T: Send + Sync>() {}
    send_sync::<Publisher>();
    send_sync::<TablePlan>();
};

impl std::fmt::Debug for Publisher {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Publisher")
            .field("namespace_prefix", &self.namespace_prefix)
            .field("location", &self.location)
            .field("cleanup", &self.cleanup)
            .field("retention", &self.retention)
            .field("orphan_age", &self.orphan_age)
            .finish_non_exhaustive()
    }
}

/// The Iceberg schema an update will commit, and how to get there.
struct Target {
    schema: SchemaRef,
    requirements: Vec<Value>,
    updates: Vec<Value>,
}

impl Target {
    fn changed(&self) -> bool {
        !self.updates.is_empty()
    }
}

enum Operation {
    Overwrite,
    Append,
    Delete,
}

impl Operation {
    fn name(&self) -> &'static str {
        match self {
            Operation::Overwrite => "overwrite",
            Operation::Append => "append",
            Operation::Delete => "delete",
        }
    }
}

/// One table being written: names and the metadata it was loaded with.
struct Table<'a> {
    namespace: &'a str,
    name: String,
    /// The table location without trailing slashes, so the paths built
    /// from it never hold `//`.
    location: String,
    meta: TableMetadata,
}

fn table_location(raw: &str) -> String {
    raw.trim_end_matches('/').to_owned()
}

fn quote(ident: &str) -> String {
    format!("\"{}\"", ident.replace('"', "\"\""))
}

fn new_snapshot_id() -> i64 {
    (Uuid::new_v4().as_u64_pair().0 >> 1) as i64
}

impl Publisher {
    /// Reads `/v1/config` of a REST catalog, or checks the tables of the
    /// PostgreSQL catalog. Namespaces are created on first use, one per
    /// source.
    pub fn connect(cfg: &IcebergSection, storage: &S3Section) -> Result<Publisher> {
        let mut secrets = vec![storage.secret.clone()];
        if let Some(token) = &cfg.token {
            secrets.push(token.clone());
        }
        if let Some(connection) = &cfg.connection {
            secrets.push(connection.clone());
            secrets.extend(crate::split_password(connection).map(|(_, password)| password));
        }
        let auth = if cfg.auth() == "sigv4" {
            // Config load checks all three.
            let keys = cfg.s3.as_ref().context("sigv4 needs [iceberg.s3]")?;
            let region = cfg.signing_region.clone();
            let service = cfg.signing_name.clone();
            secrets.extend(keys.session_token.clone());
            secrets.push(keys.secret.clone());
            Auth::SigV4(SigV4Creds {
                key_id: keys.key_id.clone(),
                secret: keys.secret.clone(),
                session_token: keys.session_token.clone(),
                region: region.context("sigv4 needs signing_region")?,
                service: service.context("sigv4 needs signing_name")?,
            })
        } else {
            Auth::Bearer(cfg.token.clone())
        };
        secrets.extend(storage.session_token.clone());
        secrets.retain(|s| !s.is_empty());
        let redact = |e: anyhow::Error| anyhow!(describe_error(&e, &secrets));
        let storage = Arc::new(Storage::new(storage).map_err(redact)?);
        let catalog: Box<dyn CatalogClient> = if cfg.is_postgres() {
            // Config load checks both.
            let connection = cfg
                .connection
                .as_deref()
                .context("postgres needs connection")?;
            let name = cfg
                .catalog_name
                .as_deref()
                .context("postgres needs catalog_name")?;
            Box::new(PgCatalog::connect(connection, name, storage.clone()).map_err(redact)?)
        } else {
            let uri = cfg.uri.as_deref().context("rest needs uri")?;
            let warehouse = cfg.warehouse.as_deref().context("rest needs warehouse")?;
            Box::new(Rest::connect(uri, warehouse, auth).map_err(redact)?)
        };
        Ok(Publisher {
            catalog,
            storage,
            namespace_prefix: cfg.namespace_prefix.clone(),
            location: cfg.location.clone(),
            cleanup: cfg.cleanup,
            retention: Duration::from_secs(cfg.snapshot_retention_s),
            orphan_age: ORPHAN_AGE,
            namespaces: Mutex::new(HashSet::new()),
            references: Mutex::new(HashMap::new()),
            before_commit: None,
            #[cfg(feature = "test-hooks")]
            late_scans: Mutex::new(Vec::new()),
            secrets,
        })
    }

    /// Changes how old an unreferenced `hl-` file must be before it counts
    /// as left over (one hour by default). Only for tests.
    #[cfg(feature = "test-hooks")]
    pub fn with_orphan_age(mut self, age: Duration) -> Self {
        self.orphan_age = age;
        self
    }

    /// Runs `hook` with the Iceberg table name right before every snapshot
    /// commit; an error stops that commit as if the process had died
    /// there. Only for tests of crashes and races.
    #[cfg(feature = "test-hooks")]
    pub fn set_before_commit(&mut self, hook: Option<CommitHook>) {
        self.before_commit = hook;
    }

    /// Runs `hook` with the table name when a commit to the PostgreSQL
    /// catalog wrote its metadata file and is about to swap the row; an
    /// error stops that commit there. Only for tests of races.
    #[cfg(feature = "test-hooks")]
    pub fn set_before_swap(&mut self, hook: Option<CommitHook>) -> Result<()> {
        self.catalog.set_before_swap(hook)
    }

    fn namespace(&self, source: &str) -> String {
        format!("{}{source}", self.namespace_prefix)
    }

    fn ensure_namespace(&self, namespace: &str) -> Result<()> {
        let mut known = self.namespaces.lock().unwrap_or_else(|e| e.into_inner());
        if !known.contains(namespace) {
            self.catalog
                .ensure_namespace(namespace, self.location.as_deref())?;
            known.insert(namespace.to_owned());
        }
        Ok(())
    }

    fn redact(&self, e: &anyhow::Error) -> String {
        describe_error(e, &self.secrets)
    }

    /// Publishes the current state (when its marker or columns changed)
    /// and the change batches after the last published one. Each table
    /// fails on its own; `Err` means the catalog could not be used at all.
    pub fn publish_table(&self, conn: &Connection, plan: &TablePlan) -> Result<PublishOutcome> {
        let namespace = self.namespace(&plan.source);
        self.ensure_namespace(&namespace)
            .map_err(|e| anyhow!(self.redact(&e)))?;
        let mut cleanup = Vec::new();
        let mut step = |what: &str, r: Result<Done>| match r {
            Ok((step, error)) => {
                if let Some(e) = error {
                    cleanup.push(format!("{what}: {}", self.redact(&e)));
                }
                step
            }
            Err(e) => Step::Failed(self.redact(&e)),
        };
        let state = step("state", self.publish_state(conn, &namespace, plan));
        let changes = step("changes", self.publish_changes(conn, &namespace, plan));
        Ok(PublishOutcome {
            state,
            changes,
            cleanup_error: (!cleanup.is_empty()).then(|| cleanup.join("; ")),
        })
    }

    /// Replaces both tables whole and deletes every older snapshot and
    /// every unreferenced `hl-` file, whatever its age. For `purge`.
    ///
    /// The caller must make sure no other publisher runs meanwhile: a
    /// concurrent publish could commit a snapshot referencing files this
    /// deletes as unreferenced. `purge` holds the exclusive rewrite lock
    /// (`herdlake_lake::rewrite_lock`), which every publish pass, of `serve`
    /// or of a standalone `herdlake publish`, takes shared.
    ///
    /// Fails when cleanup is off: old rows would stay in the catalog.
    pub fn replace_all(&self, conn: &Connection, plan: &TablePlan) -> Result<()> {
        let namespace = self.namespace(&plan.source);
        ensure!(self.cleanup, "cleanup is off for this catalog");
        let run = || -> Result<()> {
            self.ensure_namespace(&namespace)?;
            let mut state = self.table(
                conn,
                &namespace,
                &lake_table(&plan.table),
                &plan.state_select,
            )?;
            let target = target_schema(&state.meta, &describe(conn, &plan.state_select)?)?;
            let summary = HashMap::from([(MARKER_PROPERTY.to_owned(), plan.marker.clone())]);
            self.overwrite(conn, &mut state, &target, &plan.state_select, summary)?;
            self.clean(&state, true)?;

            let mut changes = self.table(
                conn,
                &namespace,
                &log_table(&plan.table),
                &(plan.changes_select)("*", "false"),
            )?;
            in_read_transaction(conn, || {
                let condition = format!("_hl_batch <= {}", plan.max_batch);
                let all = (plan.changes_select)("*", &condition);
                let target = target_schema(&changes.meta, &describe(conn, &all)?)?;
                let row: i64 = conn
                    .query_row(
                        &(plan.changes_select)("coalesce(max(rowid), -1)", &condition),
                        [],
                        |r| r.get(0),
                    )
                    .context("reading the row ids to publish")?;
                let watermark = Watermark {
                    batch: plan.max_batch,
                    row: Some(row),
                    snaps: Some(snapshots_row(conn)?),
                };
                self.overwrite(conn, &mut changes, &target, &all, watermark.summary())
            })?;
            self.clean(&changes, true)
        };
        run().map_err(|e| anyhow!(self.redact(&e)))
    }

    /// Loads the table, or creates it with the columns of `select`.
    fn table<'a>(
        &self,
        conn: &Connection,
        namespace: &'a str,
        name: &str,
        select: &str,
    ) -> Result<Table<'a>> {
        let meta = match self.catalog.load(namespace, name)? {
            Some(meta) => meta,
            None => {
                let fields =
                    describe(conn, select)?
                        .into_iter()
                        .enumerate()
                        .map(|(i, (name, ty))| {
                            Arc::new(NestedField::optional(
                                i as i32 + 1,
                                name,
                                Type::Primitive(ty),
                            ))
                        });
                let schema = Schema::builder().with_fields(fields).build()?;
                let fields = serde_json::to_value(&schema)?["fields"].clone();
                let fields = fields.as_array().cloned().unwrap_or_default();
                // Not every catalog places tables under the namespace's
                // location. The namespace keeps equally named tables of
                // two sources apart.
                let location = self
                    .location
                    .as_ref()
                    .map(|l| format!("{l}{namespace}/{name}"));
                self.catalog
                    .create(namespace, name, fields, location.as_deref())?
            }
        };
        Ok(Table {
            namespace,
            name: name.to_owned(),
            location: table_location(meta.location()),
            meta,
        })
    }

    fn publish_state(&self, conn: &Connection, namespace: &str, plan: &TablePlan) -> Result<Done> {
        let name = lake_table(&plan.table);
        let mut table = self.table(conn, namespace, &name, &plan.state_select)?;
        let target = target_schema(&table.meta, &describe(conn, &plan.state_select)?)?;
        let marker = table
            .meta
            .current_snapshot()
            .and_then(|s| s.summary().additional_properties.get(MARKER_PROPERTY));
        if !target.changed() && marker == Some(&plan.marker) {
            return Ok((Step::Skipped, None));
        }
        let summary = HashMap::from([(MARKER_PROPERTY.to_owned(), plan.marker.clone())]);
        let rows = self.overwrite(conn, &mut table, &target, &plan.state_select, summary)?;
        Ok((Step::Published { rows }, self.clean(&table, false).err()))
    }

    fn publish_changes(
        &self,
        conn: &Connection,
        namespace: &str,
        plan: &TablePlan,
    ) -> Result<Done> {
        let name = log_table(&plan.table);
        let empty = (plan.changes_select)("*", "false");
        let mut table = self.table(conn, namespace, &name, &empty)?;
        let target = target_schema(&table.meta, &describe(conn, &empty)?)?;
        let (published, mut manifests) = match table.meta.current_snapshot() {
            Some(snapshot) => (
                Watermark::read(&snapshot.summary().additional_properties)?,
                self.current_manifests(&table)?,
            ),
            None => (Watermark::EMPTY, Vec::new()),
        };
        let mut rows = 0;
        let mut committed = false;
        let mut watermark = published;
        // One lake snapshot for what is selected, written and recorded.
        in_read_transaction(conn, || {
            let selection = self.select_changes(conn, plan, &published)?;
            let Some(select) = selection.select(plan) else {
                return Ok(());
            };
            let snapshot = new_snapshot_id();
            let sequence = table.meta.last_sequence_number() + 1;
            let (file, written) = self.write_data(conn, &table, &target, &select)?;
            let Some(file) = file else {
                return Ok(());
            };
            rows = written;
            let next = Watermark {
                batch: published.batch.max(plan.max_batch),
                row: Some(
                    published
                        .row
                        .unwrap_or(-1)
                        .max(selection.max_row(conn, plan)?),
                ),
                snaps: Some(published.snaps.unwrap_or(-1).max(selection.snaps)),
            };
            let location = table.location.clone();
            let id = Uuid::new_v4();
            if manifests.len() >= MAX_MANIFESTS {
                let live = self.live_files(&manifests)?;
                let merged = self.storage.write_rewritten(
                    &format!("{location}/metadata/hl-{id}-m1.avro"),
                    snapshot,
                    &target.schema,
                    table.meta.default_partition_spec(),
                    live.into_iter().map(Entry::Existing).collect(),
                )?;
                manifests = vec![merged];
            }
            manifests.push(self.storage.write_added(
                &format!("{location}/metadata/hl-{id}-m0.avro"),
                snapshot,
                sequence,
                &target.schema,
                table.meta.default_partition_spec(),
                file,
            )?);
            let mut summary = next.summary();
            summary.insert("added-records".to_owned(), rows.to_string());
            if selection.late_rows > 0 {
                herdlake_core::failpoint("publish_late_after_data");
            }
            self.commit_snapshot(
                &mut table,
                &target,
                Operation::Append,
                snapshot,
                std::mem::take(&mut manifests),
                summary,
            )?;
            if selection.late_rows > 0 {
                herdlake_core::failpoint("publish_late_after_commit");
            }
            watermark = next;
            committed = true;
            Ok(())
        })?;
        let mut cleanup = None;
        if let Some(cutoff) = plan.retention_cutoff {
            // Read back from the committed list: in-memory manifests of a
            // fresh commit carry no sequence numbers yet.
            let dropped = self.current_manifests(&table).and_then(|manifests| {
                let target = target_schema(&table.meta, &describe(conn, &empty)?)?;
                self.drop_expired(&mut table, &target, &manifests, cutoff, watermark)
            });
            match dropped {
                Ok(dropped) => committed |= dropped,
                // The append went through; report it and retry the rest.
                Err(e) if committed => cleanup = Some(e),
                Err(e) => return Err(e),
            }
        }
        if !committed {
            return Ok((Step::Skipped, None));
        }
        let cleaned = self.clean(&table, false).err();
        Ok((Step::Published { rows }, cleanup.or(cleaned)))
    }

    /// The change log rows of the current lake snapshot that a table at
    /// `from` lacks (see [`Watermark`]). Call it in a read transaction.
    fn select_changes(
        &self,
        conn: &Connection,
        plan: &TablePlan,
        from: &Watermark,
    ) -> Result<Selection> {
        let mut parts = Vec::new();
        if plan.max_batch > from.batch {
            parts.push(format!(
                "_hl_batch > {} AND _hl_batch <= {}",
                from.batch, plan.max_batch
            ));
        }
        let snaps = snapshots_row(conn)?;
        let mut late_rows = 0;
        if let (Some(row), Some(after)) = (from.row, from.snaps)
            && snaps > after
        {
            // The base batches of the snapshots swapped in since `from`.
            let mut st = conn.prepare(
                "SELECT DISTINCT base FROM (\
                   SELECT TRY_CAST(json_extract_string(progress, '$.base_batch') AS BIGINT) AS base \
                   FROM lake._herdlake.snapshots \
                   WHERE source = ? AND status = 'finished' AND rowid > ?) \
                 WHERE base <= ? ORDER BY base",
            )?;
            let bases: Vec<i64> = st
                .query_map(params![plan.source, after, from.batch], |r| r.get(0))?
                .collect::<Result<_, _>>()?;
            if !bases.is_empty() {
                let list = bases
                    .iter()
                    .map(i64::to_string)
                    .collect::<Vec<_>>()
                    .join(", ");
                let late = format!("op = 'reset' AND _hl_batch IN ({list}) AND rowid > {row}");
                let count = (plan.changes_select)("count(*)", &late);
                #[cfg(feature = "test-hooks")]
                self.late_scans
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .push(count.clone());
                late_rows = conn
                    .query_row(&count, [], |r| r.get::<_, i64>(0))
                    .context("counting the late change rows")?;
                if late_rows > 0 {
                    parts.push(late);
                }
            }
        }
        Ok(Selection {
            parts,
            late_rows,
            snaps,
        })
    }

    /// The count queries of the late-row scans so far, taken out. Only for
    /// tests of what those scans read.
    #[cfg(feature = "test-hooks")]
    pub fn take_late_scans(&self) -> Vec<String> {
        std::mem::take(&mut *self.late_scans.lock().unwrap_or_else(|e| e.into_inner()))
    }

    /// Commits a `delete` snapshot without the change files whose rows
    /// were all committed before `cutoff`; `false` when there are none.
    fn drop_expired(
        &self,
        table: &mut Table<'_>,
        target: &Target,
        manifests: &[ManifestFile],
        cutoff: DateTime<Utc>,
        watermark: Watermark,
    ) -> Result<bool> {
        let Some(field) = target
            .schema
            .as_struct()
            .fields()
            .iter()
            .find(|f| f.name == "_hl_committed_at")
        else {
            return Ok(false);
        };
        let limit = cutoff.timestamp_micros();
        let live = self.live_files(manifests)?;
        let expired = |f: &LiveFile| {
            matches!(
                f.file.upper_bounds().get(&field.id).map(|d| d.literal()),
                Some(PrimitiveLiteral::Long(upper)) if *upper < limit
            )
        };
        if !live.iter().any(expired) {
            return Ok(false);
        }
        let mut removed = 0;
        let entries = live
            .into_iter()
            .map(|f| {
                if expired(&f) {
                    removed += f.file.record_count();
                    Entry::Deleted(f)
                } else {
                    Entry::Existing(f)
                }
            })
            .collect();
        let snapshot = new_snapshot_id();
        let location = &table.location;
        let manifest = self.storage.write_rewritten(
            &format!("{location}/metadata/hl-{}-m0.avro", Uuid::new_v4()),
            snapshot,
            &target.schema,
            table.meta.default_partition_spec(),
            entries,
        )?;
        let mut summary = watermark.summary();
        summary.insert("deleted-records".to_owned(), removed.to_string());
        self.commit_snapshot(
            table,
            target,
            Operation::Delete,
            snapshot,
            vec![manifest],
            summary,
        )?;
        Ok(true)
    }

    /// Writes the rows of `select` as one data file; `None` (and no file
    /// left behind) when there are none.
    fn write_data(
        &self,
        conn: &Connection,
        table: &Table<'_>,
        target: &Target,
        select: &str,
    ) -> Result<(Option<::iceberg::spec::DataFile>, u64)> {
        let location = &table.location;
        self.storage.prepare_duckdb(conn, location)?;
        let path = format!("{location}/data/hl-{}.parquet", Uuid::new_v4());
        let file = self.storage.write_parquet(
            conn,
            select,
            &path,
            &target.schema,
            table.meta.default_partition_spec_id(),
        )?;
        let rows = file.record_count();
        if rows == 0 {
            // Without cleanup it stays; no manifest names it.
            if self.cleanup {
                self.storage.delete(location, &[path])?;
            }
            return Ok((None, 0));
        }
        Ok((Some(file), rows))
    }

    /// Replaces the table's content with the rows of `select`.
    fn overwrite(
        &self,
        conn: &Connection,
        table: &mut Table<'_>,
        target: &Target,
        select: &str,
        mut summary: HashMap<String, String>,
    ) -> Result<u64> {
        let snapshot = new_snapshot_id();
        let sequence = table.meta.last_sequence_number() + 1;
        let (file, rows) = self.write_data(conn, table, target, select)?;
        let mut manifests = Vec::new();
        if let Some(file) = file {
            let location = &table.location;
            manifests.push(self.storage.write_added(
                &format!("{location}/metadata/hl-{}-m0.avro", Uuid::new_v4()),
                snapshot,
                sequence,
                &target.schema,
                table.meta.default_partition_spec(),
                file,
            )?);
        }
        summary.insert("added-records".to_owned(), rows.to_string());
        self.commit_snapshot(
            table,
            target,
            Operation::Overwrite,
            snapshot,
            manifests,
            summary,
        )?;
        Ok(rows)
    }

    /// Writes the manifest list and makes `snapshot` current, if the table
    /// is still where it was loaded. Leaves the new metadata in `table`.
    fn commit_snapshot(
        &self,
        table: &mut Table<'_>,
        target: &Target,
        operation: Operation,
        snapshot: i64,
        manifests: Vec<ManifestFile>,
        mut summary: HashMap<String, String>,
    ) -> Result<()> {
        let meta = &table.meta;
        let location = &table.location;
        let parent = meta.current_snapshot_id();
        let sequence = meta.last_sequence_number() + 1;
        let list = format!(
            "{location}/metadata/hl-snap-{snapshot}-{}.avro",
            Uuid::new_v4()
        );
        self.storage
            .write_manifest_list(&list, snapshot, parent, sequence, manifests)?;
        summary.insert("operation".to_owned(), operation.name().to_owned());
        let mut entry = json!({
            "snapshot-id": snapshot,
            "sequence-number": sequence,
            "timestamp-ms": Utc::now().timestamp_millis().max(meta.last_updated_ms()),
            "manifest-list": list,
            "summary": summary,
            "schema-id": target.schema.schema_id(),
        });
        if let Some(parent) = parent {
            entry["parent-snapshot-id"] = json!(parent);
        }
        let mut requirements = vec![
            json!({ "type": "assert-table-uuid", "uuid": meta.uuid() }),
            // This makes the commit a compare-and-swap.
            json!({ "type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": parent }),
        ];
        requirements.extend(target.requirements.iter().cloned());
        let mut updates = target.updates.clone();
        updates.push(json!({ "action": "add-snapshot", "snapshot": entry }));
        updates.push(json!({
            "action": "set-snapshot-ref", "ref-name": "main", "type": "branch", "snapshot-id": snapshot
        }));
        herdlake_core::failpoint("publish_after_data");
        if let Some(hook) = &self.before_commit {
            hook(&table.name)?;
        }
        table.meta = self
            .catalog
            .commit(table.namespace, &table.name, requirements, updates)?;
        herdlake_core::failpoint("publish_after_commit");
        Ok(())
    }

    /// The manifests of the table's current snapshot, as committed.
    fn current_manifests(&self, table: &Table<'_>) -> Result<Vec<ManifestFile>> {
        match table.meta.current_snapshot() {
            Some(snapshot) => self.storage.read_manifest_list(snapshot.manifest_list()),
            None => Ok(Vec::new()),
        }
    }

    /// The live data files of `manifests`.
    fn live_files(&self, manifests: &[ManifestFile]) -> Result<Vec<LiveFile>> {
        let mut out = Vec::new();
        for manifest in manifests {
            out.extend(self.storage.read_manifest(manifest)?);
        }
        Ok(out)
    }

    /// The files `path` (a manifest list or a manifest) references.
    fn references(&self, path: &str, list: bool) -> Result<Arc<Vec<String>>> {
        if let Some(hit) = self
            .references
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(path)
        {
            return Ok(hit.clone());
        }
        let found: Vec<String> = if list {
            self.storage
                .read_manifest_list(path)?
                .into_iter()
                .map(|m| m.manifest_path)
                .collect()
        } else {
            self.storage.live_paths(path)?
        };
        let found = Arc::new(found);
        self.references
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(path.to_owned(), found.clone());
        Ok(found)
    }

    /// Every file the snapshots with manifest lists `lists` reference.
    fn referenced<'a>(&self, lists: impl Iterator<Item = &'a str>) -> Result<HashSet<String>> {
        let mut out = HashSet::new();
        for list in lists {
            if !out.insert(list.to_owned()) {
                continue;
            }
            for manifest in self.references(list, true)?.iter() {
                if out.insert(manifest.clone()) {
                    out.extend(self.references(manifest, false)?.iter().cloned());
                }
            }
        }
        Ok(out)
    }

    /// Expires old snapshots (all but the current one when `all`), then
    /// deletes the `hl-` files no remaining snapshot references that
    /// either an expired snapshot referenced or are older than the orphan
    /// age (any age when `all`), and old metadata files the catalog keeps
    /// (see [`CatalogClient::prune_metadata`]). Snapshots a ref (branch or
    /// tag) points to never expire. Files are matched by object key, so
    /// differences in how a path is spelled cannot make a live file look
    /// unreferenced. Does nothing when cleanup is off.
    fn clean(&self, table: &Table<'_>, all: bool) -> Result<()> {
        if !self.cleanup {
            return Ok(());
        }
        let meta = &table.meta;
        let current = meta.current_snapshot_id();
        let protected = ref_targets(meta)?;
        let horizon = SystemTime::now()
            .checked_sub(self.retention)
            .and_then(|t| t.duration_since(SystemTime::UNIX_EPOCH).ok())
            .map_or(i64::MIN, |d| d.as_millis() as i64);
        let (expired, kept): (Vec<_>, Vec<_>) = meta.snapshots().partition(|s| {
            Some(s.snapshot_id()) != current
                && !protected.contains(&s.snapshot_id())
                && (all || s.timestamp_ms() < horizon)
        });
        let mut garbage = HashSet::new();
        if !expired.is_empty() {
            garbage = keys(&self.referenced(expired.iter().map(|s| s.manifest_list()))?);
            let ids: Vec<i64> = expired.iter().map(|s| s.snapshot_id()).collect();
            let requirements = vec![
                json!({ "type": "assert-table-uuid", "uuid": meta.uuid() }),
                json!({ "type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": current }),
            ];
            let updates = vec![json!({ "action": "remove-snapshots", "snapshot-ids": ids })];
            match self
                .catalog
                .commit(table.namespace, &table.name, requirements, updates)
            {
                Ok(_) => {}
                // Someone else moved the table on; the next round cleans.
                // A purge must not report success with old snapshots left.
                Err(e) if e.is::<Conflict>() && !all => return Ok(()),
                Err(e) => return Err(e),
            }
        }
        let live = keys(&self.referenced(kept.iter().map(|s| s.manifest_list()))?);
        let now = SystemTime::now();
        let doomed: Vec<String> = self
            .storage
            .list_ours(&table.location)?
            .into_iter()
            .filter(|f| {
                if live.contains(&f.key) {
                    return false;
                }
                let old = f
                    .modified
                    .and_then(|m| now.duration_since(m).ok())
                    .is_some_and(|age| age >= self.orphan_age);
                all || garbage.contains(&f.key) || old
            })
            .map(|f| f.path)
            .collect();
        self.storage.delete(&table.location, &doomed)?;
        let gone: HashSet<String> = doomed.iter().filter_map(|p| object_key(p)).collect();
        let mut cache = self.references.lock().unwrap_or_else(|e| e.into_inner());
        cache.retain(|path, _| object_key(path).is_none_or(|k| !gone.contains(&k)));
        drop(cache);
        self.catalog.prune_metadata(table.namespace, &table.name)
    }
}

/// The object keys of `paths`; paths that are not `s3://` URIs drop out.
fn keys(paths: &HashSet<String>) -> HashSet<String> {
    paths.iter().filter_map(|p| object_key(p)).collect()
}

/// The snapshots that a ref (branch or tag) of the table points to.
fn ref_targets(meta: &TableMetadata) -> Result<HashSet<i64>> {
    let json = serde_json::to_value(meta)?;
    Ok(json["refs"]
        .as_object()
        .map(|refs| {
            refs.values()
                .filter_map(|r| r["snapshot-id"].as_i64())
                .collect()
        })
        .unwrap_or_default())
}

/// The schema to commit for columns `desired`: a column keeps its field
/// id while its name and type stay, and gets a new one otherwise (so a
/// retyped column is dropped and added again).
fn target_schema(meta: &TableMetadata, desired: &[(String, PrimitiveType)]) -> Result<Target> {
    let current = meta.current_schema();
    let mut last = meta.last_column_id();
    let fields: Vec<_> = desired
        .iter()
        .map(|(name, ty)| {
            let kept = current
                .as_struct()
                .fields()
                .iter()
                .find(|f| f.name == *name && *f.field_type == Type::Primitive(ty.clone()));
            let id = match kept {
                Some(f) => f.id,
                None => {
                    last += 1;
                    last
                }
            };
            Arc::new(NestedField::optional(
                id,
                name.clone(),
                Type::Primitive(ty.clone()),
            ))
        })
        .collect();
    let same = |schema: &Schema| {
        let have = schema.as_struct().fields();
        have.len() == fields.len()
            && have.iter().zip(&fields).all(|(a, b)| {
                a.id == b.id && a.name == b.name && a.field_type == b.field_type && !a.required
            })
    };
    let mut requirements = vec![
        json!({ "type": "assert-current-schema-id", "current-schema-id": meta.current_schema_id() }),
    ];
    if same(current) {
        return Ok(Target {
            schema: current.clone(),
            requirements,
            updates: Vec::new(),
        });
    }
    requirements.push(json!({
        "type": "assert-last-assigned-field-id", "last-assigned-field-id": meta.last_column_id()
    }));
    if let Some(existing) = meta.schemas_iter().find(|s| same(s)) {
        return Ok(Target {
            schema: existing.clone(),
            requirements,
            updates: vec![
                json!({ "action": "set-current-schema", "schema-id": existing.schema_id() }),
            ],
        });
    }
    let id = meta
        .schemas_iter()
        .map(|s| s.schema_id())
        .max()
        .unwrap_or(0)
        + 1;
    let schema = Schema::builder()
        .with_schema_id(id)
        .with_fields(fields)
        .build()?;
    let updates = vec![
        json!({ "action": "add-schema", "schema": serde_json::to_value(&schema)?, "last-column-id": last }),
        json!({ "action": "set-current-schema", "schema-id": -1 }),
    ];
    Ok(Target {
        schema: Arc::new(schema),
        requirements,
        updates,
    })
}

/// The columns of `select` as Iceberg types.
fn describe(conn: &Connection, select: &str) -> Result<Vec<(String, PrimitiveType)>> {
    let mut stmt = conn
        .prepare(&format!("DESCRIBE {select}"))
        .map_err(|_| anyhow!("reading the columns to publish failed"))?;
    let columns: Vec<(String, String)> = stmt
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
        .and_then(|rows| rows.collect())
        .map_err(|_| anyhow!("reading the columns to publish failed"))?;
    columns
        .into_iter()
        .map(|(name, ty)| {
            let iceberg = match ty.as_str() {
                "BIGINT" => PrimitiveType::Long,
                "INTEGER" => PrimitiveType::Int,
                "DOUBLE" => PrimitiveType::Double,
                "FLOAT" => PrimitiveType::Float,
                "BOOLEAN" => PrimitiveType::Boolean,
                "VARCHAR" => PrimitiveType::String,
                "BLOB" => PrimitiveType::Binary,
                "DATE" => PrimitiveType::Date,
                "TIMESTAMP" => PrimitiveType::Timestamp,
                "TIMESTAMP WITH TIME ZONE" => PrimitiveType::Timestamptz,
                other => bail!(
                    "column {name} has type {other}, which Iceberg publishing does not support"
                ),
            };
            Ok((name, iceberg))
        })
        .collect()
}

/// An error as text without secrets and without DuckDB's messages,
/// which may quote row values.
fn describe_error(e: &anyhow::Error, secrets: &[String]) -> String {
    let mut parts = Vec::new();
    for cause in e.chain() {
        if cause.downcast_ref::<duckdb::Error>().is_some() {
            parts.push("database error".to_owned());
        } else {
            parts.push(cause.to_string());
        }
    }
    parts.dedup();
    let mut text = parts.join(": ");
    for secret in secrets {
        text = text.replace(secret.as_str(), "<redacted>");
    }
    redact_signatures(&text)
}

/// Every credential of the configuration, whole connection strings before
/// the passwords inside them.
fn config_secrets(cfg: &Config) -> Vec<String> {
    let mut connections = vec![cfg.lake.catalog.as_str(), pg_conninfo(&cfg.lake.catalog)];
    let mut secrets = Vec::new();
    let mut stores = vec![cfg.lake.s3.as_ref()];
    if let Some(ice) = &cfg.iceberg {
        connections.extend(ice.connection.as_deref());
        secrets.extend(ice.token.clone());
        stores.push(ice.s3.as_ref());
    }
    for store in stores.into_iter().flatten() {
        secrets.push(store.secret.clone());
        secrets.extend(store.session_token.clone());
    }
    let mut all: Vec<String> = connections.iter().map(|c| (*c).to_owned()).collect();
    all.append(&mut secrets);
    all.extend(
        connections
            .iter()
            .filter_map(|c| split_password(c).map(|(_, password)| password)),
    );
    all.retain(|s| !s.is_empty());
    all
}

/// The error of a publish pass as it may be shown to users: redacted like
/// the publisher's own errors, with every credential of `cfg`, the lake
/// catalog's included.
pub fn describe_publish_error(e: &anyhow::Error, cfg: &Config) -> String {
    describe_error(e, &config_secrets(cfg))
}

/// [`describe_publish_error`] for an error that is already text.
pub fn redact_publish_error(text: &str, cfg: &Config) -> String {
    describe_publish_error(&anyhow!("{text}"), cfg)
}

/// Cuts the query parameters of presigned URLs (`X-Amz-...`), each up to
/// the end of the word.
fn redact_signatures(text: &str) -> String {
    let mut out = String::new();
    let mut rest = text;
    while let Some(start) = rest.find("X-Amz-") {
        out.push_str(&rest[..start]);
        out.push_str("<redacted>");
        rest = &rest[start..];
        let end = rest.find(|c: char| c.is_whitespace() || "\"'<>)".contains(c));
        rest = &rest[end.unwrap_or(rest.len())..];
    }
    out + rest
}

/// Runs `f` in a read-only transaction on `conn`, so every read of the
/// lake in it sees one lake snapshot.
fn in_read_transaction<T>(conn: &Connection, f: impl FnOnce() -> Result<T>) -> Result<T> {
    conn.execute_batch("BEGIN")?;
    let out = f();
    let end = conn.execute_batch(if out.is_ok() { "COMMIT" } else { "ROLLBACK" });
    let out = out?;
    end?;
    Ok(out)
}

/// One plan per table of `source`, from what is committed and folded in
/// the lake: the state table and the change log (never segments or the
/// buffer). The marker is
/// `"<max folded batch>:<last swap>:<rewrites>"`, where the last swap is
/// the highest DuckLake row id of the source's `finished` rows in
/// `_herdlake.snapshots` (`-1` when none). A swap changes the current
/// state without adding a batch (its `reset` row reuses the snapshot's
/// base batch), but it inserts its `finished` row anew, and row ids are
/// never reused, so every swap moves the marker.
///
/// Everything is read in one lake snapshot (a read-only transaction), so
/// the marker is consistent; `conn` must not be in a transaction.
pub fn plan_tables(
    conn: &Connection,
    source: &str,
    retention_days: Option<u32>,
) -> Result<Vec<TablePlan>> {
    let read = || in_read_transaction(conn, || read_plans(conn, source, retention_days));
    read().map_err(|e| anyhow!(describe_error(&e, &[])))
}

fn read_plans(
    conn: &Connection,
    source: &str,
    retention_days: Option<u32>,
) -> Result<Vec<TablePlan>> {
    let swap: i64 = conn.query_row(
        "SELECT coalesce(max(rowid), -1) FROM lake._herdlake.snapshots \
         WHERE source = ? AND status = 'finished'",
        [source],
        |r| r.get(0),
    )?;
    let rewrites: i64 = conn.query_row(
        "SELECT coalesce(max(v), 0) FROM lake._herdlake.state WHERE k = 'rewrites'",
        [],
        |r| r.get(0),
    )?;
    let retention_cutoff =
        retention_days.map(|d| Utc::now() - chrono::Duration::days(i64::from(d)));
    let catalog = Catalog::new(conn);
    let mut plans = Vec::new();
    for table in catalog.tables(source)? {
        let Some(layout) = catalog.layout(source, &table)? else {
            continue;
        };
        let mut columns = vec!["_hl_tenant".to_owned(), "_hl_db".to_owned()];
        if layout.rowid {
            columns.push("_hl_rowid".to_owned());
        }
        columns.extend(layout.columns.iter().map(|c| quote(&c.lake)));
        columns.extend(["_hl_seq", "_hl_committed_at", "_hl_mismatch"].map(str::to_owned));
        let max_batch: i64 = conn.query_row(
            &format!("SELECT coalesce(max(_hl_batch), -1) FROM {}", layout.log),
            [],
            |r| r.get(0),
        )?;
        let log = layout.log.clone();
        plans.push(TablePlan {
            source: source.to_owned(),
            table: table.clone(),
            state_select: format!("SELECT {} FROM {}", columns.join(", "), layout.lake),
            changes_select: Box::new(move |columns, condition| {
                format!("SELECT {columns} FROM {log} WHERE {condition}")
            }),
            marker: format!("{max_batch}:{swap}:{rewrites}"),
            max_batch,
            retention_cutoff,
        });
    }
    Ok(plans)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn paths_under_a_trailing_slash_location_have_no_empty_segment() {
        let location = table_location("s3://b/wh/ns/t/");
        assert_eq!(location, "s3://b/wh/ns/t");
        let list = format!("{location}/metadata/hl-snap-1.avro");
        assert!(!list.contains("t//"));
        assert_eq!(
            object_key(&list),
            object_key("s3://b/wh/ns/t//metadata/hl-snap-1.avro")
        );
    }
}
