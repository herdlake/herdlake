use std::collections::BTreeMap;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use duckdb::{Connection, params};
use herdlake_validation::commit::{Batch, CommitMode, Committer, CommitterConfig, Workload};
use herdlake_validation::query::{merged_view_sql, open_query_conn};
use herdlake_validation::{LakeConfig, StopOnDrop, TestDb, diff_rows, open_lake};

const CONFIG: CommitterConfig = CommitterConfig {
    tables: 1,
    buckets: 4,
};

struct Setup {
    lake: LakeConfig,
    load: Workload,
    committer: Committer,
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
    let load = Workload::new(50, 1, 4, 20).unwrap();
    let mut committer =
        Committer::create(open_lake(&lake).unwrap(), CONFIG, CommitMode::Segmented).unwrap();
    committer.prefill(&load).unwrap();
    Setup {
        lake,
        load,
        committer,
        _db: db,
        _dir: dir,
    }
}

fn fill(conn: &Connection, batches: &[&Batch]) {
    conn.execute_batch(
        "CREATE OR REPLACE TABLE memory.main.buffer (op VARCHAR, _hl_tenant VARCHAR, _hl_db INTEGER, id BIGINT, name VARCHAR, amount DOUBLE, _hl_seq BIGINT)",
    )
    .unwrap();
    let mut rows = conn.appender("buffer").unwrap();
    for c in batches.iter().flat_map(|b| b.iter()) {
        rows.append_row(params![
            c.op.to_string(),
            format!("tenant-{}", c.db),
            c.db,
            c.id,
            c.name,
            c.amount,
            c.seq
        ])
        .unwrap();
    }
    rows.flush().unwrap();
}

fn merged() -> String {
    format!(
        "SELECT _hl_db AS db, id, name, amount FROM ({})",
        merged_view_sql("t0", "memory.main.buffer")
    )
}

fn digest(conn: &Connection, sql: &str) -> String {
    conn.query_row(
        &format!("SELECT count(*) || ':' || sum(hash(db, id, name, amount)::HUGEINT) FROM ({sql})"),
        [],
        |r| r.get(0),
    )
    .unwrap()
}

#[test]
fn merged_view_equals_source_with_pending_changes() {
    let mut s = setup();
    s.committer.commit(&s.load.next_batch().unwrap()).unwrap();
    let pending = [s.load.next_batch().unwrap(), s.load.next_batch().unwrap()];
    let ops: Vec<char> = pending.iter().flatten().map(|c| c.op).collect();
    assert!(['i', 'u', 'd'].iter().all(|o| ops.contains(o)));
    let q = open_query_conn(&s.lake).unwrap();
    fill(&q, &[&pending[0], &pending[1]]);
    let diff = diff_rows(&q, &merged(), s.load.mirror(), &s.load.current_sql(0)).unwrap();
    assert!(diff.is_empty(), "{diff:#?}");
}

/// A stale buffer must not bring back rows the lake has since deleted.
#[test]
fn rows_present_in_both_buffer_and_lake_appear_once() {
    let mut s = setup();
    let batches: Vec<Batch> = (0..5).map(|_| s.load.next_batch().unwrap()).collect();
    for b in &batches {
        s.committer.commit(b).unwrap();
    }
    s.committer
        .folder(open_lake(&s.lake).unwrap())
        .fold()
        .unwrap();
    let q = open_query_conn(&s.lake).unwrap();
    fill(&q, &batches.iter().collect::<Vec<_>>());
    let diff = diff_rows(&q, &merged(), s.load.mirror(), &s.load.current_sql(0)).unwrap();
    assert!(diff.is_empty(), "{diff:#?}");
}

/// Readers must always see a state the source really had, no older than the
/// buffer they started from.
#[test]
fn no_loss_or_duplicates_while_committing() {
    let Setup {
        lake,
        mut load,
        mut committer,
        _db,
        _dir,
    } = setup();
    let folder = committer.folder(open_lake(&lake).unwrap());
    let reader = open_query_conn(&lake).unwrap();
    let states: Mutex<BTreeMap<u64, String>> = Mutex::default();
    let buffer: Mutex<Option<(u64, Batch)>> = Mutex::default();
    let stop = AtomicBool::new(false);
    let (stop, states, buffer) = (&stop, &states, &buffer);

    thread::scope(|scope| {
        let folds = scope.spawn(move || {
            while !stop.load(Ordering::Relaxed) {
                folder.fold().unwrap();
            }
        });
        let queries = scope.spawn(move || {
            let mut count = 0;
            while !stop.load(Ordering::Relaxed) {
                let Some((version, batch)) = buffer.lock().unwrap().clone() else {
                    continue;
                };
                fill(&reader, &[&batch]);
                let seen = digest(&reader, &merged());
                let known = states.lock().unwrap();
                assert!(
                    known.range(version..).any(|(_, d)| *d == seen),
                    "state {seen} is not version {version} or later"
                );
                count += 1;
            }
            count
        });
        // A panic below stops the background threads too, instead of a hang.
        let _stop = StopOnDrop(stop);
        let start = Instant::now();
        let mut version = 0;
        while start.elapsed() < Duration::from_secs(30)
            && !queries.is_finished()
            && !folds.is_finished()
        {
            let batch = load.next_batch().unwrap();
            version += 1;
            states
                .lock()
                .unwrap()
                .insert(version, digest(load.mirror(), &load.current_sql(0)));
            *buffer.lock().unwrap() = Some((version, batch.clone()));
            thread::sleep(Duration::from_millis(50));
            committer.commit(&batch).unwrap();
        }
        stop.store(true, Ordering::Relaxed);
        let count = queries.join().unwrap();
        println!("{version} commits, {count} queries");
        assert!(count >= 200, "only {count} queries ran");
    });
}
