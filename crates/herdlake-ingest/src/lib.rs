//! The ingest write path: buffer decoded changes, commit them in segments
//! together with the read positions, and fold sealed segments into the
//! change log and the current-state tables. Polling reads the changes of
//! one source database at a time into the buffer; a [`SourceRunner`]
//! schedules the polls, snapshots and schema checks of a source.

mod asks;
mod buffer;
mod commit;
mod decode;
mod fold;
mod gate;
mod ingest;
mod offsets;
mod pending;
mod poll;
mod schedule;
mod schema_change;
mod snapshot;

pub use buffer::{Batch, Buffer, BufferFull};
pub use commit::{
    ActiveSegment, CommitOutcome, CommitSteps, Committer, Layouts, WriterFenced, WriterStop,
};
pub use decode::{ColsFor, DbKey, DecodeError, Decoded, decode};
pub use fold::{
    CompactReport, FinishReport, FoldReport, FoldSpan, Folder, TxnSpan, current_sql,
    merged_changes_sql, merged_state_sql,
};
pub use ingest::{
    CommitTime, Ingest, IngestHandle, IngestProbe, LakeMemory, LakeWork, LakeWorkTime, Prepared,
    PushEndpoint, ReadTimes, SchemaPending, SchemaPendingRow, StartCancelled,
};
pub use offsets::{lake_offset, lake_offsets, positions_sql};
pub use pending::{PendingChanges, write_pending};
pub use poll::{DbState, PollError, PollOutcome, SchemaCache, SnapshotReason, poll_once};
pub use schedule::{
    CommitFeed, DbStats, Pacer, Requested, RunnerDeps, RunnerHandle, RunnerProbe, SchemaMap,
    SnapshotInbox, SourceRunner, SourceStats, wake_delay,
};
pub use schema_change::{
    Detected, LakeRequest, LakeRequests, LakeSchema, SchemaAction, SnapshotBlocked,
    handle_schema_change, handle_schema_change_from, reconcile,
};
#[cfg(feature = "test-hooks")]
#[doc(hidden)]
pub use snapshot::set_before_start_commit;
pub use snapshot::{
    LakeOffset, SnapshotJob, SnapshotRun, SnapshotWriter, run_snapshot, run_snapshot_pages,
    start_snapshot,
};
