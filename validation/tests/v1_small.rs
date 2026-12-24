use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use herdlake_validation::commit::{CommitMode, Committer, CommitterConfig, Workload};
use herdlake_validation::{LakeConfig, StopOnDrop, TestDb, diff_rows, open_lake};

const CONFIG: CommitterConfig = CommitterConfig {
    tables: 3,
    buckets: 4,
};

struct Setup {
    lake: LakeConfig,
    _db: TestDb,
    _dir: tempfile::TempDir,
}

fn setup() -> Setup {
    let db = TestDb::new().unwrap();
    let dir = tempfile::tempdir().unwrap();
    let lake = LakeConfig {
        pg_url: db.url.clone(),
        data_path: format!("{}/", dir.path().display()),
        s3: None,
        inline_limit: 5000,
    };
    Setup {
        lake,
        _db: db,
        _dir: dir,
    }
}

fn check(c: &Committer, load: &Workload) {
    for t in 0..CONFIG.tables {
        let diff = diff_rows(
            c.conn(),
            &c.current_sql(t),
            load.mirror(),
            &load.current_sql(t),
        )
        .unwrap();
        assert!(diff.is_empty(), "table {t}: {diff:#?}");
    }
    assert_eq!(c.logged_changes().unwrap(), load.generated());
}

fn run(mode: CommitMode, fold_every: Option<usize>) {
    let s = setup();
    let mut load = Workload::new(50, 3, 4, 20).unwrap();
    let mut c = Committer::create(open_lake(&s.lake).unwrap(), CONFIG, mode).unwrap();
    c.prefill(&load).unwrap();
    let folder = c.folder(open_lake(&s.lake).unwrap());

    let mut last = None;
    for i in 0..20 {
        let batch = load.next_batch().unwrap();
        c.commit(&batch).unwrap();
        if fold_every.is_some_and(|n| i % n == n - 1) {
            folder.fold().unwrap();
        }
        last = Some(batch);
    }
    check(&c, &load);

    // A restarted committer must ignore a batch that was already committed.
    drop((c, folder));
    let mut c = Committer::open(open_lake(&s.lake).unwrap(), CONFIG, mode).unwrap();
    c.commit(&last.unwrap()).unwrap();
    check(&c, &load);
}

#[test]
fn merge_mode_matches_source() {
    run(CommitMode::Merge, None);
}

#[test]
fn segmented_mode_matches_source_before_any_fold() {
    run(CommitMode::Segmented, None);
}

#[test]
fn segmented_mode_matches_source_with_folds() {
    run(CommitMode::Segmented, Some(3));
}

#[test]
fn folding_and_flushing_never_conflict_with_commits() {
    let s = setup();
    let mut load = Workload::new(50, 3, 4, 20).unwrap();
    // The retry settings of the product (`herdlake-lake` sets them on every
    // lake connection). With DuckLake's default of 10 retries, two catalog
    // commits racing for the next snapshot id gave up on a busy machine.
    let open = || {
        let conn = open_lake(&s.lake).unwrap();
        conn.execute_batch("SET ducklake_retry_wait_ms = 5; SET ducklake_max_retry_count = 100;")
            .unwrap();
        conn
    };
    let mut c = Committer::create(open(), CONFIG, CommitMode::Segmented).unwrap();
    c.prefill(&load).unwrap();
    let folder = c.folder(open());
    let stop = AtomicBool::new(false);
    let folds = AtomicU32::new(0);
    thread::scope(|scope| {
        let (stop, folds) = (&stop, &folds);
        let background = scope.spawn(move || {
            while !stop.load(Ordering::Relaxed) {
                folder.fold().unwrap();
                for table in ["t0", "t0_changes", "t1", "t1_changes", "t2", "t2_changes"] {
                    // The flush overlaps the commits; only its COMMIT waits
                    // for none to run, like the fold's (and the product's).
                    let sql = format!(
                        "BEGIN; CALL ducklake_flush_inlined_data('lake', table_name => '{table}')"
                    );
                    let conn = folder.conn();
                    let done = conn
                        .execute_batch(&sql)
                        .and_then(|()| folder.between_commits(|c| c.execute_batch("COMMIT")));
                    if let Err(e) = done {
                        let _ = conn.execute_batch("ROLLBACK");
                        panic!("flushing {table}: {e}");
                    }
                }
                folds.fetch_add(1, Ordering::Relaxed);
            }
        });
        // A panic below stops the background too, instead of a hang.
        let _stop = StopOnDrop(stop);
        // Commit until the background has run a few full cycles alongside.
        let start = Instant::now();
        let mut commits = 0;
        while folds.load(Ordering::Relaxed) < 3 && !background.is_finished() {
            assert!(
                commits < 2000 && start.elapsed() < Duration::from_secs(600),
                "the background made no progress"
            );
            // Any conflict surfaces here as an error.
            c.commit(&load.next_batch().unwrap()).unwrap();
            commits += 1;
        }
        stop.store(true, Ordering::Relaxed);
        background.join().unwrap();
    });
    check(&c, &load);
}

#[test]
fn rows_left_in_both_segments_by_a_crash_fold_in_order() {
    let s = setup();
    let mut load = Workload::new(50, 3, 4, 20).unwrap();
    let mut c =
        Committer::create(open_lake(&s.lake).unwrap(), CONFIG, CommitMode::Segmented).unwrap();
    c.prefill(&load).unwrap();
    for _ in 0..3 {
        c.commit(&load.next_batch().unwrap()).unwrap();
    }
    c.switch_segment();
    for _ in 0..3 {
        c.commit(&load.next_batch().unwrap()).unwrap();
    }
    drop(c);
    let mut c =
        Committer::open(open_lake(&s.lake).unwrap(), CONFIG, CommitMode::Segmented).unwrap();
    c.commit(&load.next_batch().unwrap()).unwrap();
    check(&c, &load);
    c.folder(open_lake(&s.lake).unwrap()).fold().unwrap();
    check(&c, &load);
}
