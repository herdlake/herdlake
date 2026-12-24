//! Crash injection for kill-style tests. A no-op unless `HERDLAKE_FAILPOINT`
//! is set, and the variable is read only once.
//!
//! The Iceberg publisher has two: `publish_after_data` (data files,
//! manifests and manifest list written, snapshot not committed) and
//! `publish_after_commit` (snapshot committed, old snapshots and files not
//! cleaned yet), and the same two points only for a change table append
//! that holds late rows (rows at or below the published batch, such as the
//! `reset` row of a snapshot swap): `publish_late_after_data` and
//! `publish_late_after_commit`.
//!
//! `herdlake retype` has `mid_retype`: the column rewritten in its
//! transaction, not committed yet.
//!
//! `herdlake purge` has `mid_purge`: the rows deleted and committed, the
//! old files and snapshots, the Iceberg tables and the registry rows not
//! cleaned yet; and `mid_purge_iceberg`: the lake and its storage cleaned,
//! the Iceberg tables and the registry rows not yet.
//!
//! The publish thread of `serve` has `publish_pass_panic`: the first pass
//! of the process panics once. A publish pass also has `publish_hold`: it
//! waits at its start while the file `HERDLAKE_FAILPOINT_FILE` exists.
//! `publish_pass_error`: the first pass of the process fails with an error
//! that quotes the catalog connection string and password.
//!
//! The ingest has `source_loop_panic`: the first scheduling loop of a
//! source to start in the process panics once (see [`failpoint_panic_once`]).
//!
//! `fold_fails` and `maintenance_fails`: the first fold or maintenance
//! round of the process fails once (see [`failpoint_once`]).
//!
//! `stop_round_kill`: the maintenance round of a stop aborts after its
//! first flush. `commit_hold`: the commit thread waits before each commit
//! while the file `HERDLAKE_FAILPOINT_FILE` exists (see
//! [`failpoint_hold`]).

use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, Ordering};

static ACTIVE: OnceLock<Option<String>> = OnceLock::new();

fn active(name: &str) -> bool {
    let active = ACTIVE.get_or_init(|| std::env::var("HERDLAKE_FAILPOINT").ok());
    active.as_deref() == Some(name)
}

/// Aborts the process when `HERDLAKE_FAILPOINT` equals `name`, after
/// writing `failpoint <name>` to stderr.
pub fn failpoint(name: &str) {
    if active(name) {
        eprintln!("failpoint {name}");
        std::process::abort();
    }
}

/// Panics the calling thread when `HERDLAKE_FAILPOINT` equals `name`,
/// after writing `failpoint <name>` to stderr.
pub fn failpoint_panic(name: &str) {
    if active(name) {
        eprintln!("failpoint {name}");
        panic!("failpoint {name}");
    }
}

/// [`failpoint_panic`], but only the first time any caller reaches it in
/// this process.
pub fn failpoint_panic_once(name: &str) {
    static FIRED: AtomicBool = AtomicBool::new(false);
    if active(name) && !FIRED.swap(true, Ordering::SeqCst) {
        eprintln!("failpoint {name}");
        panic!("failpoint {name}");
    }
}

/// Blocks the calling thread for good when `HERDLAKE_FAILPOINT` equals
/// `name`, after writing `failpoint <name>` to stderr: for tests that kill
/// the process while that thread's work is stuck.
pub fn failpoint_stall(name: &str) {
    if active(name) {
        eprintln!("failpoint {name}");
        loop {
            std::thread::sleep(std::time::Duration::from_secs(3600));
        }
    }
}

/// Blocks the calling thread while the file `HERDLAKE_FAILPOINT_FILE`
/// exists, when `HERDLAKE_FAILPOINT` equals `name`: for tests that hold
/// a step and let it go again.
pub fn failpoint_hold(name: &str) {
    if !active(name) {
        return;
    }
    let Some(file) = std::env::var_os("HERDLAKE_FAILPOINT_FILE") else {
        return;
    };
    while std::path::Path::new(&file).exists() {
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
}

/// True once per process when `HERDLAKE_FAILPOINT` equals `name`, after
/// writing `failpoint <name>` to stderr: the caller then fails once.
pub fn failpoint_once(name: &str) -> bool {
    static FIRED: AtomicBool = AtomicBool::new(false);
    let fire = active(name) && !FIRED.swap(true, Ordering::SeqCst);
    if fire {
        eprintln!("failpoint {name}");
    }
    fire
}
