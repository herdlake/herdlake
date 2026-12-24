//! Lake names for source tables and columns.
//!
//! The maps are injective and never produce a name Herdlake owns: a source
//! table ending in `_changes` (ignoring trailing underscores) gets one more
//! underscore, so the change log `<table>_changes` cannot be hit; a source
//! column starting with `_hl_` gets another `_hl_` in front. Matching is
//! ASCII case-insensitive, like DuckDB and SQLite identifiers.

pub const INTERNAL_COLUMNS: &[&str] = &[
    "_hl_tenant",
    "_hl_db",
    "_hl_pk",
    "_hl_seq",
    "_hl_committed_at",
    "_hl_mismatch",
    "_hl_rowid",
];

const LOG_SUFFIX: &str = "_changes";

pub fn lake_table(src: &str) -> String {
    let lower = src.to_ascii_lowercase();
    if lower.trim_end_matches('_').ends_with(LOG_SUFFIX) {
        format!("{src}_")
    } else {
        src.to_owned()
    }
}

pub fn log_table(src: &str) -> String {
    format!("{}{LOG_SUFFIX}", lake_table(src))
}

pub fn lake_column(src: &str) -> String {
    if src.to_ascii_lowercase().starts_with("_hl_") {
        format!("_hl_{src}")
    } else {
        src.to_owned()
    }
}
