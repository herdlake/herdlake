//! `kill -9` of `herdlake serve` at every failpoint and at random moments
//! under load: after a restart the lake matches the source, and no change
//! is lost or written twice.

mod common;

use std::os::unix::process::ExitStatusExt;
use std::time::Duration;

use common::*;
use herdlake_testkit::sqlite_dir;

/// Many small snapshot pages, quick commits and folds.
fn body(dir: &std::path::Path) -> String {
    format!(
        "[ingest]\ncommit_interval_ms = 200\nfold_interval_ms = 400\noffsets_compact_interval_s = 1\n\
         snapshot_page_rows = 50\n\n\
         [maintenance]\nmaintenance_interval_s = 1\n\n{}",
        sqlite_source("files", dir, "auto_install = true")
    )
}

#[test]
fn kill_minus_nine_at_every_failpoint_then_restart_matches_the_source() {
    for fp in [
        "after_commit",
        "mid_fold",
        "mid_offset_compaction",
        "after_snapshot_page",
        "before_snapshot_swap",
    ] {
        let dir = sqlite_dir();
        let dbs = names("db", 4);
        sqlite_dbs(dir.path(), &dbs, 400);
        let lake = Lake::new(&body(dir.path()));
        let writer = Writer::sqlite(dir.path(), &dbs, 3, Duration::from_millis(5));

        let mut serve = lake.serve("crash.log", &[("HERDLAKE_FAILPOINT", fp)]);
        let status = serve
            .wait_exit(Duration::from_secs(120))
            .unwrap_or_else(|| {
                panic!(
                    "{fp}: serve did not hit the failpoint; log:\n{}",
                    serve.log_text()
                )
            });
        assert_eq!(
            status.signal(),
            Some(6),
            "{fp}: expected an abort, got {status:?}; log:\n{}",
            serve.log_text()
        );
        assert!(
            serve.log_text().contains(&format!("failpoint {fp}")),
            "{fp}: no failpoint line; log:\n{}",
            serve.log_text()
        );
        drop(serve);

        lake.wait_lock_free();
        let serve = lake.serve("restart.log", &[]);
        serve.wait_ready(Duration::from_secs(60));
        std::thread::sleep(Duration::from_secs(2));
        let changes = writer.stop();
        wait_match(
            fp,
            Duration::from_secs(120),
            || sqlite_rows(dir.path(), &dbs),
            || lake.lake_rows("files"),
        );
        let dup = duplicate_log_rows(&lake.config(), "files", "items");
        assert!(dup.is_empty(), "{fp}: duplicated log rows {dup:?}");
        assert!(serve.stop().success(), "{fp}: restart did not stop cleanly");
        println!("{fp}: ok after {changes} changes");
    }
}

#[test]
fn random_kills_during_load_never_lose_or_duplicate_changes() {
    let dir = sqlite_dir();
    let dbs = names("db", 6);
    sqlite_dbs(dir.path(), &dbs, 300);
    let lake = Lake::new(&body(dir.path()));
    let writer = Writer::sqlite(dir.path(), &dbs, 5, Duration::from_millis(3));
    let mut rng = Rng::new(2026);
    for round in 0..10 {
        lake.wait_lock_free();
        let serve = lake.serve(&format!("round{round}.log"), &[]);
        let wait = Duration::from_millis(1000 + rng.below(4000));
        std::thread::sleep(wait);
        serve.kill();
        println!("round {round}: killed after {wait:?}");
    }
    lake.wait_lock_free();
    let serve = lake.serve("final.log", &[]);
    serve.wait_ready(Duration::from_secs(60));
    std::thread::sleep(Duration::from_secs(2));
    let changes = writer.stop();
    wait_match(
        "after random kills",
        Duration::from_secs(180),
        || sqlite_rows(dir.path(), &dbs),
        || lake.lake_rows("files"),
    );
    let dup = duplicate_log_rows(&lake.config(), "files", "items");
    assert!(dup.is_empty(), "duplicated log rows {dup:?}");
    assert!(serve.stop().success());
    println!("{changes} changes survived 10 kills");
}

/// A panic in the commit, background or snapshot thread is fatal: serve
/// exits non-zero and leaves the writer lock free, instead of holding it
/// while syncing nothing (or, for the snapshot thread, while no database
/// can start a snapshot).
#[test]
fn a_panicked_writer_thread_ends_serve_and_frees_the_lock() {
    for fp in [
        "commit_thread_panic",
        "background_thread_panic",
        "snapshot_thread_panic",
    ] {
        let dir = sqlite_dir();
        sqlite_dbs(dir.path(), &names("db", 2), 5);
        let lake = Lake::new(&body(dir.path()));
        let mut serve = lake.serve("panic.log", &[("HERDLAKE_FAILPOINT", fp)]);
        let status = serve
            .wait_exit(Duration::from_secs(60))
            .unwrap_or_else(|| panic!("{fp}: serve kept running; log:\n{}", serve.log_text()));
        assert_eq!(
            status.code(),
            Some(1),
            "{fp}: {status:?}; log:\n{}",
            serve.log_text()
        );
        let log = serve.log_text();
        assert!(log.contains(&format!("failpoint {fp}")), "{fp}: {log}");
        assert!(log.contains("thread ended"), "{fp}: {log}");
        herdlake_lake::lock(&lake.db.url, "default").expect("the lock is free after the exit");
    }
}

/// `kill -9` in the middle of a publish: after the data files and
/// manifests are written but before the commit, and after the commit but
/// before old snapshots expire. The restarted serve publishes every change
/// exactly once, without delete files.
#[test]
fn kill_during_publish_then_restart_publishes_exactly_once() {
    use common::iceberg::*;

    for fp in ["publish_after_data", "publish_after_commit"] {
        let dir = sqlite_dir();
        let dbs = names("db", 3);
        sqlite_dbs(dir.path(), &dbs, 100);
        let prefix = unique_prefix();
        let lake = Lake::new(&format!(
            "{}\n{}",
            body(dir.path()),
            iceberg_section(ICEBERG_URI, &prefix)
        ));
        let ice = Iceberg::new(&prefix, lake.dir.path());
        let writer = Writer::sqlite(dir.path(), &dbs, 11, Duration::from_millis(10));
        let fast = ("HERDLAKE_TEST_PUBLISH_INTERVAL_MS", "2000");

        let mut serve = lake.serve("crash.log", &[("HERDLAKE_FAILPOINT", fp), fast]);
        let status = serve
            .wait_exit(Duration::from_secs(120))
            .unwrap_or_else(|| {
                panic!(
                    "{fp}: serve did not hit the failpoint; log:\n{}",
                    serve.log_text()
                )
            });
        assert_eq!(
            status.signal(),
            Some(6),
            "{fp}: expected an abort, got {status:?}; log:\n{}",
            serve.log_text()
        );
        assert!(
            serve.log_text().contains(&format!("failpoint {fp}")),
            "{fp}: no failpoint line; log:\n{}",
            serve.log_text()
        );
        drop(serve);

        lake.wait_lock_free();
        let serve = lake.serve("restart.log", &[fast]);
        serve.wait_ready(Duration::from_secs(60));
        std::thread::sleep(Duration::from_secs(2));
        let changes = writer.stop();
        wait_match(
            fp,
            Duration::from_secs(120),
            || sqlite_rows(dir.path(), &dbs),
            || lake.lake_rows("files"),
        );
        wait_published(
            fp,
            &ice,
            &lake.config(),
            "files",
            Duration::from_secs(60),
            || sqlite_rows(dir.path(), &dbs),
        );
        assert!(serve.stop().success(), "{fp}: restart did not stop cleanly");
        println!("{fp}: ok after {changes} changes");
    }
}

/// `kill -9` while a publish appends a late `reset` row (a snapshot swapped
/// in at a batch an earlier pass already published): after its data is
/// written but before the commit that moves the watermark, and right after
/// that commit. Snapshots are requested over and over until a pass hits
/// the failpoint. The restarted serve publishes the row exactly once: the
/// change table equals the lake's change log, without duplicates.
#[test]
fn kill_during_a_late_reset_publish_then_restart_publishes_it_once() {
    use common::iceberg::*;

    for fp in ["publish_late_after_data", "publish_late_after_commit"] {
        let dir = sqlite_dir();
        let dbs = names("db", 3);
        sqlite_dbs(dir.path(), &dbs, 100);
        let prefix = unique_prefix();
        let lake = Lake::new(&format!(
            "{}\n{}",
            body(dir.path()),
            iceberg_section(ICEBERG_URI, &prefix)
        ));
        let ice = Iceberg::new(&prefix, lake.dir.path());
        let writer = Writer::sqlite(dir.path(), &dbs, 11, Duration::from_millis(10));
        let fast = ("HERDLAKE_TEST_PUBLISH_INTERVAL_MS", "1000");

        let mut serve = lake.serve("crash.log", &[("HERDLAKE_FAILPOINT", fp), fast]);
        serve.wait_ready(Duration::from_secs(60));
        let started = std::time::Instant::now();
        let mut syncs = 0;
        let status = loop {
            if let Some(status) = serve.wait_exit(Duration::from_secs(3)) {
                break status;
            }
            assert!(
                started.elapsed() < Duration::from_secs(300),
                "{fp}: serve did not hit the failpoint after {syncs} snapshots; log:\n{}",
                serve.log_text()
            );
            let db = &dbs[syncs % dbs.len()];
            let out = lake.run(&["sync", "--source", "files", "--db", db]);
            assert!(
                out.status.success(),
                "{fp}: sync: {}",
                String::from_utf8_lossy(&out.stderr)
            );
            syncs += 1;
        };
        assert_eq!(
            status.signal(),
            Some(6),
            "{fp}: expected an abort, got {status:?}; log:\n{}",
            serve.log_text()
        );
        assert!(
            serve.log_text().contains(&format!("failpoint {fp}")),
            "{fp}: no failpoint line; log:\n{}",
            serve.log_text()
        );
        drop(serve);

        lake.wait_lock_free();
        let serve = lake.serve("restart.log", &[fast]);
        serve.wait_ready(Duration::from_secs(60));
        std::thread::sleep(Duration::from_secs(2));
        let changes = writer.stop();
        wait_match(
            fp,
            Duration::from_secs(120),
            || sqlite_rows(dir.path(), &dbs),
            || lake.lake_rows("files"),
        );
        wait_published(
            fp,
            &ice,
            &lake.config(),
            "files",
            Duration::from_secs(60),
            || sqlite_rows(dir.path(), &dbs),
        );
        let resets = lake_change_keys(&lake.config(), "files")
            .iter()
            .filter(|k| k.contains(" reset"))
            .count();
        assert!(resets > 0, "{fp}: no reset row in the lake");
        assert!(serve.stop().success(), "{fp}: restart did not stop cleanly");
        println!("{fp}: ok after {changes} changes, {syncs} snapshots, {resets} reset rows");
    }
}
