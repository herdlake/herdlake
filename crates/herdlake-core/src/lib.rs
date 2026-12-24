//! Change capture shared by every SQLite-family source.
//!
//! [`parse_schema`] turns catalog queries into capturable tables,
//! [`install_sql`] generates the triggers, and [`decode_row`] reads back the
//! rows those triggers record. Nothing here talks to a database, so the same
//! code serves D1, Durable Objects, libSQL and plain SQLite.

pub mod change;
pub mod config;
pub mod failpoint;
pub mod names;
pub mod rows;
pub mod schema;
pub mod trigger;
pub mod types;
pub mod value;

pub use change::{
    Op, Page, PollRequest, PollResult, RawChange, SchemaProbe, default_values_sql, max_seq_sql,
    newest_logged_seq_sql, parse_page, parse_poll, poll_sql, recheck_sql, reset_capture_sql,
    snapshot_page_sql, sql_literal,
};
pub use config::{
    Config, ConfigError, ConfigSource, PUBLISH_CATALOG_CONNECTIONS, load as load_config,
};
pub use failpoint::{
    failpoint, failpoint_hold, failpoint_once, failpoint_panic, failpoint_panic_once,
    failpoint_stall,
};
pub use names::{INTERNAL_COLUMNS, lake_column, lake_table, log_table};
pub use rows::{Rows, SqlValue};
pub use schema::{
    Column, ColumnRow, IndexColumnRow, IndexRow, ObjectRow, SchemaReport, SchemaRows, Table,
    UniqueColumn, parse_schema,
};
pub use trigger::{CaptureLimits, install_sql, prune_sql, uninstall_sql};
pub use types::{Cell, LakeType, convert, declared_type, inferred_type, mismatch_json};
pub use value::{Value, decode_row, encode_value};

#[derive(Debug, thiserror::Error)]
pub enum CoreError {
    #[error("malformed change row: {0}")]
    MalformedRow(String),
    #[error("unexpected query result: {0}")]
    BadResult(String),
}
