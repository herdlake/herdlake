//! Local SQLite files, one database per file in a directory. Meant for
//! development and tests, not production.

use std::path::{Path, PathBuf};
use std::time::Duration;

use herdlake_core::{Rows, SqlValue};
use rusqlite::{Connection, ErrorCode, OpenFlags, types::ValueRef};

use crate::{DbRef, SourceError, glob_match};

/// File extensions taken as databases. The database name is the file name
/// without the extension.
const EXTENSIONS: [&str; 3] = ["db", "sqlite", "sqlite3"];

/// Turns SQLite's memory statistics off for the whole process. With them
/// on, every SQLite allocation takes one global mutex. The sqlite source
/// opens a connection per poll, and its first statement parses the schema
/// with all capture triggers; with many polls in parallel those parses
/// queue on that mutex (measured by p2_scale: 0.3 ms on one thread, about
/// 500 ms with 32 polls at once on a busy machine).
///
/// Returns whether it took effect: SQLite refuses it once initialized.
///
/// # Safety
///
/// Call it before anything in the process uses SQLite and while no other
/// thread can (at the start of `main`): `sqlite3_config` is not thread
/// safe.
pub unsafe fn disable_sqlite_memstatus() -> bool {
    // SAFETY: the caller guarantees no concurrent SQLite use; the option
    // takes one int argument.
    unsafe {
        rusqlite::ffi::sqlite3_config(rusqlite::ffi::SQLITE_CONFIG_MEMSTATUS, 0 as std::ffi::c_int)
            == rusqlite::ffi::SQLITE_OK
    }
}

#[derive(Debug, Clone)]
pub struct SqliteClient {
    dir: PathBuf,
    match_glob: String,
}

impl SqliteClient {
    pub fn new(dir: PathBuf, match_glob: String) -> Self {
        Self { dir, match_glob }
    }

    pub(crate) async fn batch(
        &self,
        db: &DbRef,
        stmts: &[String],
    ) -> Result<Vec<Rows>, SourceError> {
        let path = PathBuf::from(&db.locator);
        let stmts = stmts.to_vec();
        tokio::task::spawn_blocking(move || run(&path, &stmts))
            .await
            .map_err(|e| SourceError::Transient(format!("worker thread failed: {e}")))?
    }

    pub(crate) async fn discover(&self) -> Result<Vec<DbRef>, SourceError> {
        let dir = self.dir.clone();
        let glob = self.match_glob.clone();
        tokio::task::spawn_blocking(move || list(&dir, &glob))
            .await
            .map_err(|e| SourceError::Transient(format!("worker thread failed: {e}")))?
    }
}

fn list(dir: &Path, glob: &str) -> Result<Vec<DbRef>, SourceError> {
    let entries = std::fs::read_dir(dir).map_err(|e| {
        SourceError::Transient(format!("cannot list the source directory: {}", e.kind()))
    })?;
    let mut found = Vec::new();
    for entry in entries {
        let entry = entry.map_err(|e| SourceError::Transient(e.kind().to_string()))?;
        let path = entry.path();
        if !entry.file_type().is_ok_and(|t| t.is_file()) {
            continue;
        }
        let ext = path.extension().and_then(|e| e.to_str()).unwrap_or("");
        if !EXTENSIONS.contains(&ext) {
            continue;
        }
        let Some(name) = path.file_stem().and_then(|s| s.to_str()) else {
            continue;
        };
        if glob_match(glob, name) {
            found.push(DbRef {
                name: name.to_owned(),
                locator: path.display().to_string(),
            });
        }
    }
    Ok(found)
}

fn run(path: &Path, stmts: &[String]) -> Result<Vec<Rows>, SourceError> {
    if !path.is_file() {
        return Err(SourceError::Gone);
    }
    // Without CREATE: a removed database must stay removed.
    let conn = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .map_err(|e| match e.sqlite_error_code() {
        Some(ErrorCode::CannotOpen) if !path.exists() => SourceError::Gone,
        _ => classify(&e),
    })?;
    conn.busy_timeout(Duration::from_secs(5))
        .map_err(|e| classify(&e))?;
    // Parses the schema (every table and trigger) before the write lock is
    // taken, so writers of the database are not held up by the parse. A
    // schema change in between is noticed and parsed again by SQLite.
    conn.prepare("SELECT 1 FROM sqlite_schema LIMIT 0")
        .map_err(|e| classify(&e))?;
    conn.execute_batch("BEGIN IMMEDIATE")
        .map_err(|e| classify(&e))?;
    let out = stmts
        .iter()
        .map(|sql| query(&conn, sql))
        .collect::<Result<Vec<_>, _>>()
        .and_then(|rows| {
            conn.execute_batch("COMMIT")
                .map_err(|e| classify(&e))
                .map(|()| rows)
        });
    if out.is_err() && !conn.is_autocommit() {
        let _ = conn.execute_batch("ROLLBACK");
    }
    out
}

fn query(conn: &Connection, sql: &str) -> Result<Rows, SourceError> {
    let mut st = conn.prepare(sql).map_err(|e| classify(&e))?;
    let columns: Vec<String> = st.column_names().map(str::to_owned).collect();
    let n = columns.len();
    let mut rows = Vec::new();
    let mut cursor = st.query([]).map_err(|e| classify(&e))?;
    while let Some(r) = cursor.next().map_err(|e| classify(&e))? {
        let row = (0..n)
            .map(|i| match r.get_ref(i) {
                Ok(ValueRef::Null) => Ok(SqlValue::Null),
                Ok(ValueRef::Integer(v)) => Ok(SqlValue::Int(v)),
                Ok(ValueRef::Real(v)) => Ok(SqlValue::Real(v)),
                Ok(ValueRef::Text(t)) => String::from_utf8(t.to_vec())
                    .map(SqlValue::Text)
                    .map_err(|_| SourceError::Sql("a query returned invalid UTF-8".to_owned())),
                Ok(ValueRef::Blob(_)) => Err(SourceError::Sql(
                    "a query returned a blob; Herdlake queries return encoded text".to_owned(),
                )),
                Err(e) => Err(classify(&e)),
            })
            .collect::<Result<Vec<_>, _>>()?;
        rows.push(row);
    }
    Ok(Rows { columns, rows })
}

fn classify(e: &rusqlite::Error) -> SourceError {
    match e.sqlite_error_code() {
        Some(
            ErrorCode::DatabaseBusy
            | ErrorCode::DatabaseLocked
            | ErrorCode::SystemIoFailure
            | ErrorCode::CannotOpen
            | ErrorCode::OutOfMemory
            | ErrorCode::DiskFull,
        ) => SourceError::Transient(e.to_string()),
        _ => SourceError::Sql(e.to_string()),
    }
}
