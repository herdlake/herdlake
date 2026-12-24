//! The lake: opening DuckLake, the table layout of every source table, the
//! internal tables, the PostgreSQL registry of databases and the
//! single-writer lock.
//!
//! The registry lives in schema `herdlake` of the same PostgreSQL database
//! that holds the DuckLake catalog (`lake.catalog`), so one connection
//! string configures both and the writer lock covers both.

pub mod iceberg;
mod layout;
mod maintenance;
mod open;
pub mod pg;
mod presence;
mod registry;
mod retype;

pub use iceberg::{
    PublishOutcome, Publisher, Step, TablePlan, describe_publish_error, plan_tables,
    redact_publish_error,
};
pub use layout::{Catalog, LakeColumn, TableLayout, read_txn};
pub use maintenance::{Maintenance, MaintenanceReport};
#[cfg(debug_assertions)]
pub use open::TEST_TRIM_MIN_BYTES_ENV;
pub use open::{
    EXTENSION_DIR_ENV, LAKE_EXTENSIONS, Role, TrimOutcome, attach_lake, duckdb_memory,
    install_extensions, open_lake, parse_memory_limit, pg_conninfo, query_connections,
    role_memory_limit, split_password, trim_caches, verified_instance,
};
pub use presence::DbRows;
pub use registry::{
    DbRow, LockGuard, LockHeld, PollTimes, Registry, Status, lake_exists, lock, publish_lock,
    rewrite_lock,
};
pub use retype::{BUMP_REWRITES_SQL, RetypeReport};
