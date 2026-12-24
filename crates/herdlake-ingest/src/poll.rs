//! One poll of one source database: prune what the lake has committed,
//! check that the database was not restored or overflowed, read new
//! changes, read back the rows that were logged by key only, decode, and
//! hand the result to the buffer.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, RwLock, RwLockReadGuard, RwLockWriteGuard};

use herdlake_core::{
    CoreError, LakeType, Op, PollRequest, PollResult, RawChange, SchemaReport, SqlValue, Table,
    parse_poll, poll_sql, recheck_sql,
};
use herdlake_sources::{Client, DbRef, SourceError};

use crate::buffer::{Buffer, BufferFull};
use crate::decode::{DbKey, DecodeError, Decoded, decode};

/// A probe baseline no poll reads: the schema changed during an install.
const MOVED: &str = "moved during install";

/// Keys per recheck statement. Keeps statements well inside the size and
/// variable limits of hosted SQLite.
const RECHECK_CHUNK: usize = 50;

/// Where one database stands.
#[derive(Debug)]
pub struct DbState {
    pub key: DbKey,
    pub tenant: Arc<str>,
    pub db: DbRef,
    /// The newest change read into the buffer.
    pub read: i64,
    /// The newest change the lake has committed, (seq, nonce). `None` when
    /// the lake has no position for the database: it needs an initial
    /// snapshot. An empty nonce means "do not check": the position was set
    /// by a snapshot, not by a committed change.
    pub confirmed: Option<(i64, String)>,
    /// Changes below this seq were pruned from the source.
    pub pruned: i64,
    pub schema: Arc<SchemaCache>,
    /// The last poll stopped at its limit: changes made before it started
    /// may still be unread.
    pub more: bool,
    /// Approximate bytes the last poll put into the buffer.
    pub pushed_bytes: u64,
}

/// What the poller knows about a database's schema: the captured tables as
/// installed, their columns at each schema version seen, the installed
/// fingerprint and schema version, and the last schema probe value.
#[derive(Debug, Default)]
pub struct SchemaCache {
    inner: RwLock<CacheInner>,
}

#[derive(Debug, Default)]
struct CacheInner {
    tables: HashMap<String, Arc<Table>>,
    cols: HashMap<(String, i64), Arc<[String]>>,
    fingerprint: Option<String>,
    schema_ver: Option<i64>,
    signature: Option<String>,
    column_types: BTreeMap<String, LakeType>,
    /// Lake requests sent and not applied yet.
    pending_requests: usize,
}

impl CacheInner {
    fn record_installed_cols(&mut self, schema_ver: i64) {
        for t in self.tables.values() {
            let cols: Arc<[String]> = t.columns.iter().map(|c| c.name.clone()).collect();
            self.cols.insert((t.name.clone(), schema_ver), cols);
        }
    }
}

impl SchemaCache {
    pub fn new() -> Self {
        Self::default()
    }

    fn read(&self) -> RwLockReadGuard<'_, CacheInner> {
        self.inner.read().unwrap_or_else(|e| e.into_inner())
    }

    fn write(&self) -> RwLockWriteGuard<'_, CacheInner> {
        self.inner.write().unwrap_or_else(|e| e.into_inner())
    }

    /// Records the schema capture was just installed from. `schema_ver` is
    /// the version the install left in the meta table; with `None` the next
    /// poll takes it from the database when the fingerprint matches. Columns
    /// of earlier versions are kept. The probe baseline is cleared, so the
    /// next poll takes a new one (the install itself changes the schema).
    pub fn set_installed(&self, report: &SchemaReport, schema_ver: Option<i64>) {
        let mut inner = self.write();
        inner.tables = report
            .tables
            .iter()
            .map(|t| (t.name.clone(), Arc::new(t.clone())))
            .collect();
        inner.fingerprint = Some(report.fingerprint.clone());
        inner.schema_ver = schema_ver;
        inner.signature = None;
        if let Some(v) = schema_ver {
            inner.record_installed_cols(v);
        }
    }

    /// [`SchemaCache::set_installed`] with the schema version and probe
    /// value read in the install's own transaction (see `herdlake_sources::install_with_probe`)
    /// as the baseline, so a change right after the install is noticed.
    /// Without a probe (the schema moved during the install) the next poll
    /// reports `SchemaChanged`.
    pub fn set_installed_probed(&self, installed: &herdlake_sources::Installed) {
        self.set_installed(&installed.report, Some(installed.schema_ver));
        self.set_signature(Some(
            installed.probe.clone().unwrap_or_else(|| MOVED.to_owned()),
        ));
    }

    /// Source columns of `table` at `schema_ver`, `None` when unknown.
    pub fn cols(&self, table: &str, schema_ver: i64) -> Option<Arc<[String]>> {
        self.read()
            .cols
            .get(&(table.to_owned(), schema_ver))
            .cloned()
    }

    /// Records the columns of a table at a schema version.
    pub fn record_cols(&self, table: &str, schema_ver: i64, cols: Arc<[String]>) {
        self.write()
            .cols
            .insert((table.to_owned(), schema_ver), cols);
    }

    /// The captured tables as installed, sorted by name.
    pub fn tables(&self) -> Vec<Arc<Table>> {
        let mut tables: Vec<Arc<Table>> = self.read().tables.values().cloned().collect();
        tables.sort_by(|a, b| a.name.cmp(&b.name));
        tables
    }

    /// Lake types the source configuration fixes, by `"table.column"`.
    pub fn set_column_types(&self, types: BTreeMap<String, LakeType>) {
        self.write().column_types = types;
    }

    /// The configured lake type of a column, if any.
    pub fn column_type(&self, table: &str, column: &str) -> Option<LakeType> {
        self.read()
            .column_types
            .get(&format!("{table}.{column}"))
            .copied()
    }

    /// Lake requests of the database sent and not yet applied by the
    /// committer. A snapshot does not start while there are any.
    pub fn pending_requests(&self) -> usize {
        self.read().pending_requests
    }

    pub(crate) fn request_sent(&self) {
        self.write().pending_requests += 1;
    }

    pub(crate) fn request_done(&self) {
        let mut inner = self.write();
        inner.pending_requests = inner.pending_requests.saturating_sub(1);
    }

    /// The names of the captured tables, sorted.
    pub fn table_names(&self) -> Vec<String> {
        let mut names: Vec<String> = self.read().tables.keys().cloned().collect();
        names.sort();
        names
    }

    /// The installed definition of a captured table.
    pub fn table(&self, name: &str) -> Option<Arc<Table>> {
        self.read().tables.get(name).cloned()
    }

    pub fn installed_fingerprint(&self) -> Option<String> {
        self.read().fingerprint.clone()
    }

    pub fn installed_schema_ver(&self) -> Option<i64> {
        self.read().schema_ver
    }

    /// The schema probe value polls compare against (see
    /// [`PollResult::schema_signature`]).
    pub fn signature(&self) -> Option<String> {
        self.read().signature.clone()
    }

    /// Sets the probe baseline; `None` lets the next poll take one.
    pub fn set_signature(&self, signature: Option<String>) {
        self.write().signature = signature;
    }

    /// Whether `polled` shows a schema other than the cached one. Learns
    /// the installed version and the probe baseline when they are missing.
    fn changed(&self, polled: &PollResult) -> bool {
        let mut inner = self.write();
        if let Some(fingerprint) = &inner.fingerprint {
            if *fingerprint != polled.fingerprint {
                return true;
            }
            match inner.schema_ver {
                None => {
                    inner.schema_ver = Some(polled.schema_ver);
                    inner.record_installed_cols(polled.schema_ver);
                }
                Some(v) if v != polled.schema_ver => return true,
                Some(_) => {}
            }
        }
        match &inner.signature {
            None => {
                inner.signature = Some(polled.schema_signature.clone());
                false
            }
            Some(s) => *s != polled.schema_signature,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SnapshotReason {
    /// The confirmed change is gone or differs: the database went back in time.
    Restored,
    /// Capture stopped because the backlog grew past its limits.
    Overflow,
    /// The lake has no position for the database.
    Initial,
    /// Tables were created, dropped or changed in a way that cannot be
    /// applied in place (see [`crate::handle_schema_change`]).
    SchemaChanged,
    /// Asked for from outside (`herdlake sync`).
    Requested,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PollOutcome {
    /// This many changes went into the buffer.
    Changes(usize),
    Idle,
    NeedsSnapshot(SnapshotReason),
    /// The schema differs from the cache. Nothing was buffered and `read`
    /// did not move; the same is returned until the cache is updated.
    SchemaChanged,
    /// The platform says the database does not exist.
    Gone,
}

#[derive(Debug, thiserror::Error)]
pub enum PollError {
    /// The source could not be read; retry later.
    #[error(transparent)]
    Source(#[from] SourceError),
    /// The database returned changes that cannot be decoded. Nothing was
    /// buffered and `read` did not move. Messages never hold row contents.
    #[error("bad change data: {0}")]
    Data(String),
    /// Nothing was buffered and `read` did not move; retry after a commit.
    #[error(transparent)]
    BufferFull(#[from] BufferFull),
}

/// Describes a decode failure without row contents. A malformed row's
/// parser message may quote part of the row, so it is left out.
fn data_error(raw_table: &str, seq: i64, e: &DecodeError) -> PollError {
    let reason = match e {
        DecodeError::Malformed(_) => "malformed encoded row or key".to_owned(),
        other => other.to_string(),
    };
    PollError::Data(format!("change {seq} of table {raw_table:?}: {reason}"))
}

/// A poll result that does not parse. Parser messages name columns only.
fn result_error(what: &str, e: &CoreError) -> PollError {
    PollError::Data(format!("{what}: {e}"))
}

/// Whether a statement error says the capture tables do not exist.
fn capture_missing(message: &str) -> bool {
    [
        "no such table: _herdlake_changes",
        "no such table: _herdlake_meta",
    ]
    .iter()
    .any(|t| message.contains(t))
}

/// Polls `state.db` once and pushes what it read into `buffer`.
///
/// One source transaction prunes changes below the confirmed seq (only when
/// that moved since the last prune), checks that the confirmed change is
/// still there, reads the meta row, the schema probe and up to `limit`
/// changes after `read`. Rows that must be read again (op `c`: logged by
/// key only, or removed by a REPLACE through a unique index; and rows
/// recorded at an older schema version whose columns differ from the
/// installed table) are read back in a second transaction, together with
/// the meta row and the probe again. A key is read back only when such a
/// change is its last one in the poll; a later change supersedes it. Read
/// back rows become `Recheck` changes with the row, keys found missing
/// become `Recheck` without a row (a delete). They all take the newest seq
/// and nonce of the poll: they show the state at the time of reading, which
/// is newer than every change read, and the committed position after them
/// is a real change of the source.
pub async fn poll_once(
    client: &Client,
    state: &mut DbState,
    buffer: &Buffer,
    limit: u32,
) -> Result<PollOutcome, PollError> {
    let Some(confirmed) = state.confirmed.clone() else {
        return Ok(PollOutcome::NeedsSnapshot(SnapshotReason::Initial));
    };
    let after = state.read.max(confirmed.0);
    let req = PollRequest {
        prune_below: (confirmed.0 > state.pruned).then_some(confirmed.0),
        check: (!confirmed.1.is_empty()).then(|| confirmed.clone()),
        after,
        limit,
        probe: client.schema_probe(),
    };
    let results = match client.batch(&state.db, &poll_sql(&req)).await {
        Ok(r) => r,
        Err(SourceError::Gone) => return Ok(PollOutcome::Gone),
        // A database created again under the same name, without capture.
        Err(SourceError::Sql(m)) if capture_missing(&m) => {
            return Ok(PollOutcome::NeedsSnapshot(SnapshotReason::Restored));
        }
        Err(e) => return Err(e.into()),
    };
    // The batch is one transaction: the prune took effect.
    if let Some(below) = req.prune_below {
        state.pruned = below;
    }
    let polled = parse_poll(&req, &results).map_err(|e| result_error("poll result", &e))?;
    if polled.restored {
        return Ok(PollOutcome::NeedsSnapshot(SnapshotReason::Restored));
    }
    if polled.overflow {
        return Ok(PollOutcome::NeedsSnapshot(SnapshotReason::Overflow));
    }
    if state.schema.changed(&polled) {
        return Ok(PollOutcome::SchemaChanged);
    }
    let Some(newest) = polled.changes.iter().max_by_key(|c| c.seq).cloned() else {
        state.read = after;
        state.more = false;
        return Ok(PollOutcome::Idle);
    };

    let cache = &state.schema;
    let cols_for = |t: &str, v: i64| cache.cols(t, v);
    let installed_ver = cache.installed_schema_ver();
    let needs_recheck = |c: &RawChange| {
        c.op == Op::Recheck
            || (c.row.is_some()
                && installed_ver != Some(c.schema_ver)
                && cache.table(&c.table).is_some_and(|t| {
                    let now: Vec<&str> = t.columns.iter().map(|c| c.name.as_str()).collect();
                    cache.cols(&c.table, c.schema_ver).is_none_or(|then| {
                        then.len() != now.len() || then.iter().zip(&now).any(|(a, b)| a != b)
                    })
                }))
    };

    let mut last_of_key: HashMap<(&str, &str), usize> = HashMap::new();
    for (i, c) in polled.changes.iter().enumerate() {
        last_of_key.insert((&c.table, &c.pk), i);
    }
    let mut out = Vec::with_capacity(polled.changes.len());
    let mut recheck: BTreeMap<String, Vec<String>> = BTreeMap::new();
    // Once capture was installed, a change of a table that is no longer
    // captured (it was dropped) can only remove its row: the table's lake
    // rows go with the snapshot that handles the drop.
    let installed = cache.installed_fingerprint().is_some();
    for (i, c) in polled.changes.iter().enumerate() {
        if installed && cache.table(&c.table).is_none() {
            let gone = RawChange {
                op: Op::Recheck,
                row: None,
                ..c.clone()
            };
            let d = decode(state.key.clone(), state.tenant.clone(), &cols_for, gone)
                .map_err(|e| data_error(&c.table, c.seq, &e))?;
            out.push(d);
            continue;
        }
        if needs_recheck(c) {
            if last_of_key[&(c.table.as_str(), c.pk.as_str())] == i {
                recheck
                    .entry(c.table.clone())
                    .or_default()
                    .push(c.pk.clone());
            }
            continue;
        }
        let d = decode(
            state.key.clone(),
            state.tenant.clone(),
            &cols_for,
            c.clone(),
        )
        .map_err(|e| data_error(&c.table, c.seq, &e))?;
        out.push(d);
    }

    if !recheck.is_empty() {
        match read_back(client, state, &polled, &newest, recheck).await? {
            Some(rechecked) => out.extend(rechecked),
            None => return Ok(PollOutcome::SchemaChanged),
        }
    }

    let n = out.len();
    let bytes = out.iter().map(|c| c.approx_bytes() as u64).sum();
    buffer.push(&state.key, out)?;
    state.pushed_bytes = bytes;
    state.read = newest.seq;
    state.more = polled.changes.len() >= limit as usize;
    Ok(PollOutcome::Changes(n))
}

/// Reads the current rows of `keys` (table -> encoded keys) and returns
/// them as `Recheck` changes at the newest seq of the poll. `None` when the
/// schema changed since the poll read its changes.
async fn read_back(
    client: &Client,
    state: &DbState,
    polled: &PollResult,
    newest: &RawChange,
    keys: BTreeMap<String, Vec<String>>,
) -> Result<Option<Vec<Decoded>>, PollError> {
    let cache = &state.schema;
    // Meta row and probe again, in the recheck's own transaction: rows read
    // under another schema would not match the cached columns.
    let probe = PollRequest {
        prune_below: None,
        check: None,
        after: i64::MAX,
        limit: 0,
        probe: client.schema_probe(),
    };
    let mut stmts = poll_sql(&probe);
    let fixed = stmts.len();
    let mut asked: Vec<(Arc<Table>, Vec<String>)> = Vec::new();
    for (table, pks) in keys {
        let Some(def) = cache.table(&table) else {
            return Err(PollError::Data(format!(
                "change {} of table {table:?} must be read back, but the table is not captured",
                newest.seq
            )));
        };
        for chunk in pks.chunks(RECHECK_CHUNK) {
            stmts.push(
                recheck_sql(&def, chunk)
                    .map_err(|e| data_error(&table, newest.seq, &DecodeError::Malformed(e)))?,
            );
            asked.push((def.clone(), chunk.to_vec()));
        }
    }
    let results = client.batch(&state.db, &stmts).await?;
    let now = parse_poll(&probe, &results[..fixed]).map_err(|e| result_error("recheck", &e))?;
    if now.fingerprint != polled.fingerprint
        || now.schema_ver != polled.schema_ver
        || now.schema_signature != polled.schema_signature
    {
        return Ok(None);
    }

    let cols_for = |t: &str, v: i64| cache.cols(t, v);
    let mut out = Vec::new();
    for ((def, pks), rows) in asked.iter().zip(&results[fixed..]) {
        let mut found: HashMap<&str, &str> = HashMap::new();
        for i in 0..rows.rows.len() {
            let (Some(SqlValue::Text(pk)), Some(SqlValue::Text(row))) =
                (rows.get(i, "pk"), rows.get(i, "row"))
            else {
                return Err(PollError::Data(format!(
                    "recheck of table {:?} returned a row without key or content",
                    def.name
                )));
            };
            // Rows that share a key (NULL in a key column) collapse into one
            // lake row anyway; the first one read is kept.
            found.entry(pk.as_str()).or_insert(row.as_str());
        }
        for pk in pks {
            let raw = RawChange {
                seq: newest.seq,
                nonce: newest.nonce.clone(),
                table: def.name.clone(),
                op: Op::Recheck,
                pk: pk.clone(),
                row: found.get(pk.as_str()).map(|r| (*r).to_owned()),
                schema_ver: polled.schema_ver,
                ts_ms: newest.ts_ms,
            };
            let d = decode(state.key.clone(), state.tenant.clone(), &cols_for, raw)
                .map_err(|e| data_error(&def.name, newest.seq, &e))?;
            out.push(d);
        }
    }
    Ok(Some(out))
}
