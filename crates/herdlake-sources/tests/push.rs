//! The push hub: jobs handed to the SDK's waiting request, results coming
//! back, pauses, signals and the push client's choice between the SDK and
//! the fallback poll. The executor side calls `PushHub::exchange` directly,
//! as the HTTP layer does.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use herdlake_core::{CaptureLimits, Rows, SqlValue, load_config};
use herdlake_sources::push::{
    Control, DEFAULT_WAKE_HOLD, IngestReply, IngestRequest, JobResult, PushError, PushHub,
    PushSettings, Signal, TurnReport, WireRows, parse_reply, rows_from_wire, serialize_reply,
};
use herdlake_sources::{Client, DbRef, SourceError, install};
use herdlake_testkit::sqlite_dir;
use serde_json::{Value, json};

fn settings() -> PushSettings {
    PushSettings {
        hold: Duration::from_millis(2000),
        job_timeout: Duration::from_secs(30),
        pause_ttl: Duration::from_secs(600),
        wake_hold: DEFAULT_WAKE_HOLD,
    }
}

fn hub() -> (PushHub, tokio::sync::mpsc::UnboundedReceiver<Signal>) {
    PushHub::new("app", settings())
}

fn stmts(sql: &[&str]) -> Vec<String> {
    sql.iter().map(|s| (*s).to_owned()).collect()
}

fn ok(job: &str, value: Value) -> Option<JobResult> {
    Some(JobResult {
        job: job.to_owned(),
        results: Some(vec![WireRows {
            columns: vec!["x".to_owned()],
            rows: vec![vec![value]],
        }]),
        error: None,
    })
}

fn one(x: i64) -> Vec<Rows> {
    vec![Rows {
        columns: vec!["x".to_owned()],
        rows: vec![vec![SqlValue::Int(x)]],
    }]
}

/// Asks for work until a job comes, the way an SDK session does.
async fn take(hub: &PushHub, db: &str) -> (String, Vec<String>) {
    loop {
        match hub.exchange(db, None, false, None, None).await.unwrap() {
            IngestReply::Job { id, statements } => return (id, statements),
            IngestReply::Idle => tokio::task::yield_now().await,
            IngestReply::Ok => panic!("ok without an op"),
        }
    }
}

async fn until(what: impl Fn() -> bool) {
    for _ in 0..2000 {
        if what() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    panic!("condition not reached");
}

#[tokio::test]
async fn a_job_goes_to_the_waiting_holder_and_its_result_comes_back() {
    let (hub, _signals) = hub();
    let executor = {
        let hub = hub.clone();
        tokio::spawn(async move { hub.exchange("a", None, false, None, None).await })
    };
    until(|| hub.has_holder("a")).await;
    let job = {
        let hub = hub.clone();
        tokio::spawn(async move {
            hub.run_job("a", &stmts(&["SELECT 1"]), Duration::ZERO)
                .await
        })
    };
    let IngestReply::Job { id, statements } = executor.await.unwrap().unwrap() else {
        panic!("expected a job");
    };
    assert_eq!(statements, ["SELECT 1"]);
    let boot = id.split_once('-').expect("id is boot-n").0;
    assert!(u64::from_str_radix(boot, 16).is_ok());
    assert!(!hub.has_holder("a"));

    // The result rides on the next request, which then waits for work.
    let next = {
        let hub = hub.clone();
        tokio::spawn(async move {
            hub.exchange("a", None, false, ok(&id, json!(7)), None)
                .await
        })
    };
    assert_eq!(job.await.unwrap().unwrap(), one(7));
    until(|| hub.has_holder("a")).await;
    hub.close();
    assert_eq!(next.await.unwrap(), Err(PushError::Closed));
}

#[tokio::test]
async fn without_a_holder_within_pickup_the_job_is_unreachable() {
    let (hub, _signals) = hub();
    let err = hub
        .run_job("a", &stmts(&["SELECT 1"]), Duration::ZERO)
        .await
        .unwrap_err();
    assert_eq!(err, SourceError::Unreachable);
    assert_eq!(
        err.to_string(),
        "no SDK connection for this database right now"
    );
    let err = hub
        .run_job("a", &stmts(&["SELECT 1"]), Duration::from_millis(30))
        .await
        .unwrap_err();
    assert_eq!(err, SourceError::Unreachable);
    // The withdrawn job is not handed to a request that comes later.
    let (hub2, _s) = PushHub::new(
        "app",
        PushSettings {
            hold: Duration::from_millis(50),
            ..settings()
        },
    );
    assert_eq!(
        hub2.run_job("a", &stmts(&["SELECT 1"]), Duration::from_millis(10))
            .await,
        Err(SourceError::Unreachable)
    );
    assert_eq!(
        hub2.exchange("a", None, false, None, None).await.unwrap(),
        IngestReply::Idle
    );

    // A job queued within pickup is taken by the next request.
    let job = {
        let hub = hub.clone();
        tokio::spawn(async move {
            hub.run_job("a", &stmts(&["SELECT 2"]), Duration::from_secs(5))
                .await
        })
    };
    let (id, statements) = take(&hub, "a").await;
    assert_eq!(statements, ["SELECT 2"]);
    let reply = {
        let hub = hub.clone();
        tokio::spawn(async move {
            hub.exchange("a", None, false, ok(&id, json!(2)), None)
                .await
        })
    };
    assert_eq!(job.await.unwrap().unwrap(), one(2));
    hub.close();
    assert_eq!(reply.await.unwrap(), Err(PushError::Closed));
}

#[tokio::test]
async fn a_second_request_for_the_same_db_gets_idle_at_once() {
    let (hub, _signals) = hub();
    let first = {
        let hub = hub.clone();
        tokio::spawn(async move { hub.exchange("a", None, false, None, None).await })
    };
    until(|| hub.has_holder("a")).await;
    let second = tokio::time::timeout(
        Duration::from_millis(500),
        hub.exchange("a", None, false, None, None),
    )
    .await
    .expect("the second request returns at once");
    assert_eq!(second.unwrap(), IngestReply::Idle);
    // Another database has its own holder.
    let other = {
        let hub = hub.clone();
        tokio::spawn(async move { hub.exchange("b", None, false, None, None).await })
    };
    until(|| hub.has_holder("b")).await;
    assert!(hub.has_holder("a"));
    hub.close();
    assert_eq!(first.await.unwrap(), Err(PushError::Closed));
    assert_eq!(other.await.unwrap(), Err(PushError::Closed));
}

#[tokio::test(start_paused = true)]
async fn a_holder_without_work_gets_idle_after_hold() {
    let (hub, _signals) = hub();
    let start = tokio::time::Instant::now();
    let reply = hub.exchange("a", None, false, None, None).await.unwrap();
    assert_eq!(reply, IngestReply::Idle);
    assert_eq!(start.elapsed(), Duration::from_millis(2000));
    assert!(!hub.has_holder("a"));
}

/// A result the hub does not wait for (unknown id, an id of an earlier
/// boot, or the right id for another database) is not run and gets 503 at
/// once: the changes its job read may not be in the lake, so the SDK must
/// retry rather than end at `idle`.
#[tokio::test]
async fn a_result_for_an_unknown_job_gets_503_at_once() {
    let (hub, _signals) = hub();
    for id in ["0-1", "zz"] {
        assert_eq!(
            hub.exchange("a", None, false, ok(id, json!(1)), None).await,
            Err(PushError::ResultRejected)
        );
        assert!(!hub.has_holder("a"), "a rejected result does not hold");
    }
    let holder = {
        let hub = hub.clone();
        tokio::spawn(async move { hub.exchange("a", None, false, None, None).await })
    };
    until(|| hub.has_holder("a")).await;
    let job = {
        let hub = hub.clone();
        tokio::spawn(async move {
            hub.run_job("a", &stmts(&["SELECT 1"]), Duration::ZERO)
                .await
        })
    };
    let IngestReply::Job { id, .. } = holder.await.unwrap().unwrap() else {
        panic!("expected a job");
    };
    // A result for the right job but another database does not count.
    assert_eq!(
        hub.exchange("b", None, false, ok(&id, json!(5)), None)
            .await,
        Err(PushError::ResultRejected)
    );
    assert!(!job.is_finished());
    let right = {
        let hub = hub.clone();
        tokio::spawn(async move {
            hub.exchange("a", None, false, ok(&id, json!(9)), None)
                .await
        })
    };
    assert_eq!(job.await.unwrap().unwrap(), one(9));
    hub.close();
    assert_eq!(right.await.unwrap(), Err(PushError::Closed));
}

#[tokio::test(start_paused = true)]
async fn a_result_that_never_comes_fails_as_transient() {
    let (hub, _signals) = hub();
    let job = {
        let hub = hub.clone();
        tokio::spawn(async move {
            hub.run_job("a", &stmts(&["SELECT 1"]), Duration::from_secs(5))
                .await
        })
    };
    let (id, _) = take(&hub, "a").await;
    let err = job.await.unwrap().unwrap_err();
    assert_eq!(
        err,
        SourceError::Transient("the SDK did not return the result of a job within 30 s".to_owned())
    );
    // The late result is not run, and the request gets 503.
    let late = hub
        .exchange("a", None, false, ok(&id, json!(1)), None)
        .await;
    assert_eq!(late, Err(PushError::ResultRejected));
}

#[tokio::test]
async fn an_sdk_error_becomes_a_sql_error_cut_to_1000_bytes() {
    let (hub, _signals) = hub();
    for (message, expected) in [
        ("no such table: t".to_owned(), "no such table: t".to_owned()),
        ("x".repeat(1500), "x".repeat(1000)),
        // Cut on a character boundary: 999 bytes, not half a character.
        (format!("{}\u{e9}tail", "y".repeat(999)), "y".repeat(999)),
    ] {
        let job = {
            let hub = hub.clone();
            tokio::spawn(async move {
                hub.run_job("a", &stmts(&["SELECT 1"]), Duration::from_secs(5))
                    .await
            })
        };
        let (id, _) = take(&hub, "a").await;
        let result = Some(JobResult {
            job: id,
            results: None,
            error: Some(message),
        });
        let next = {
            let hub = hub.clone();
            tokio::spawn(async move { hub.exchange("a", None, false, result, None).await })
        };
        assert_eq!(job.await.unwrap(), Err(SourceError::Sql(expected)));
        until(|| hub.has_holder("a")).await;
        // Releases the holder for the next round.
        let h = hub.clone();
        let release =
            tokio::spawn(
                async move { h.run_job("a", &stmts(&["SELECT 0"]), Duration::ZERO).await },
            );
        assert!(matches!(
            next.await.unwrap().unwrap(),
            IngestReply::Job { .. }
        ));
        release.abort();
    }
}

#[tokio::test(start_paused = true)]
async fn a_paused_db_gets_no_jobs_until_resume_or_ttl() {
    let (hub, _signals) = hub();
    let reply = hub
        .exchange("a", None, false, None, Some(Control::Pause))
        .await
        .unwrap();
    assert_eq!(reply, IngestReply::Ok);
    assert!(hub.is_paused("a"));
    assert!(!hub.is_paused("b"));
    let start = tokio::time::Instant::now();
    assert_eq!(
        hub.run_job("a", &stmts(&["SELECT 1"]), Duration::from_secs(5))
            .await,
        Err(SourceError::Unreachable)
    );
    assert_eq!(
        hub.exchange("a", None, false, None, None).await.unwrap(),
        IngestReply::Idle
    );
    assert_eq!(start.elapsed(), Duration::ZERO);

    let reply = hub
        .exchange("a", None, false, None, Some(Control::Resume))
        .await
        .unwrap();
    assert_eq!(reply, IngestReply::Ok);
    assert!(!hub.is_paused("a"));
    let job = {
        let hub = hub.clone();
        tokio::spawn(async move {
            hub.run_job("a", &stmts(&["SELECT 1"]), Duration::from_secs(5))
                .await
        })
    };
    let (id, _) = take(&hub, "a").await;
    let reply = {
        let hub = hub.clone();
        tokio::spawn(async move {
            hub.exchange("a", None, false, ok(&id, json!(1)), None)
                .await
        })
    };
    assert_eq!(job.await.unwrap().unwrap(), one(1));
    assert_eq!(reply.await.unwrap().unwrap(), IngestReply::Idle);

    // A pause nobody lifts ends after pause_ttl.
    hub.exchange("a", None, false, None, Some(Control::Pause))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_secs(599)).await;
    assert!(hub.is_paused("a"));
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert!(!hub.is_paused("a"));
    let job = {
        let hub = hub.clone();
        tokio::spawn(async move {
            hub.run_job("a", &stmts(&["SELECT 1"]), Duration::from_secs(5))
                .await
        })
    };
    let (id, _) = take(&hub, "a").await;
    let reply = {
        let hub = hub.clone();
        tokio::spawn(async move {
            hub.exchange("a", None, false, ok(&id, json!(3)), None)
                .await
        })
    };
    assert_eq!(job.await.unwrap().unwrap(), one(3));
    reply.await.unwrap().unwrap();
}

#[tokio::test]
async fn pause_waits_for_the_job_in_flight() {
    let (hub, _signals) = hub();
    let job = {
        let hub = hub.clone();
        tokio::spawn(async move {
            hub.run_job("a", &stmts(&["SELECT 1"]), Duration::from_secs(5))
                .await
        })
    };
    let (id, _) = take(&hub, "a").await;
    // Another session of the same database asks for the pause.
    let pause = {
        let hub = hub.clone();
        tokio::spawn(async move {
            hub.exchange("a", None, false, None, Some(Control::Pause))
                .await
        })
    };
    until(|| hub.is_paused("a")).await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(!pause.is_finished(), "pause returned with a job in flight");
    let reply = hub
        .exchange("a", None, false, ok(&id, json!(4)), None)
        .await
        .unwrap();
    // Paused: the result is taken, no new work is given.
    assert_eq!(reply, IngestReply::Idle);
    assert_eq!(job.await.unwrap().unwrap(), one(4));
    assert_eq!(pause.await.unwrap().unwrap(), IngestReply::Ok);
}

#[tokio::test(start_paused = true)]
async fn pause_waits_at_most_job_timeout() {
    let (hub, _signals) = hub();
    let job = {
        let hub = hub.clone();
        tokio::spawn(async move {
            hub.run_job("a", &stmts(&["SELECT 1"]), Duration::from_secs(5))
                .await
        })
    };
    take(&hub, "a").await;
    let start = tokio::time::Instant::now();
    let reply = hub
        .exchange("a", None, false, None, Some(Control::Pause))
        .await
        .unwrap();
    assert_eq!(reply, IngestReply::Ok);
    assert!(start.elapsed() <= Duration::from_secs(30));
    assert!(matches!(job.await.unwrap(), Err(SourceError::Transient(_))));
}

#[tokio::test]
async fn wake_and_uninstall_reach_the_signal_channel() {
    let (hub, mut signals) = hub();
    // The wake reaches the channel with the contact. That the request is
    // the holder when the wake is sent is checked by the unit test
    // push::tests::a_waking_request_is_the_holder_when_its_wake_is_sent.
    let waking = {
        let hub = hub.clone();
        tokio::spawn(async move {
            hub.exchange("a", Some("acme".to_owned()), true, None, None)
                .await
        })
    };
    let Some(Signal::Wake(contact)) = signals.recv().await else {
        panic!("expected a wake");
    };
    assert_eq!(contact.db, "a");
    assert_eq!(contact.tenant.as_deref(), Some("acme"));
    assert!(hub.has_holder("a"));

    // Uninstall succeeds once the scheduler says it is done.
    let uninstall = {
        let hub = hub.clone();
        tokio::spawn(async move {
            hub.exchange("b", None, false, None, Some(Control::Uninstall))
                .await
        })
    };
    let Some(Signal::Uninstall { db, done }) = signals.recv().await else {
        panic!("expected an uninstall");
    };
    assert_eq!(db, "b");
    done.send(Ok(())).unwrap();
    assert_eq!(uninstall.await.unwrap().unwrap(), IngestReply::Ok);

    let failing = {
        let hub = hub.clone();
        tokio::spawn(async move {
            hub.exchange("b", None, false, None, Some(Control::Uninstall))
                .await
        })
    };
    let Some(Signal::Uninstall { done, .. }) = signals.recv().await else {
        panic!("expected an uninstall");
    };
    done.send(Err("registry unavailable".to_owned())).unwrap();
    assert_eq!(
        failing.await.unwrap(),
        Err(herdlake_sources::push::PushError::UninstallFailed(
            "registry unavailable".to_owned()
        ))
    );

    // The first tenant stays; contacts list each database once.
    hub.exchange(
        "a",
        Some("other".to_owned()),
        false,
        None,
        Some(Control::Resume),
    )
    .await
    .unwrap();
    let contacts = hub.contacts();
    assert_eq!(contacts.len(), 2);
    let a = contacts.iter().find(|c| c.db == "a").unwrap();
    assert_eq!(a.tenant.as_deref(), Some("acme"));
    hub.close();
    assert_eq!(waking.await.unwrap(), Err(PushError::Closed));
}

#[tokio::test]
/// Stopping is not synced: held and new requests get 503 (the SDK
/// retries), never `idle`.
async fn close_answers_503_to_held_and_new_requests_and_fails_jobs() {
    let (hub, _signals) = hub();
    let holder = {
        let hub = hub.clone();
        tokio::spawn(async move { hub.exchange("a", None, false, None, None).await })
    };
    until(|| hub.has_holder("a")).await;
    let in_flight = {
        let hub = hub.clone();
        tokio::spawn(async move {
            hub.run_job("a", &stmts(&["SELECT 1"]), Duration::ZERO)
                .await
        })
    };
    assert!(matches!(
        holder.await.unwrap().unwrap(),
        IngestReply::Job { .. }
    ));
    let waiting = {
        let hub = hub.clone();
        tokio::spawn(async move { hub.exchange("b", None, false, None, None).await })
    };
    until(|| hub.has_holder("b")).await;
    let queued = {
        let hub = hub.clone();
        tokio::spawn(async move {
            hub.run_job("c", &stmts(&["SELECT 1"]), Duration::from_secs(30))
                .await
        })
    };
    tokio::time::sleep(Duration::from_millis(20)).await;
    hub.close();
    assert_eq!(waiting.await.unwrap(), Err(PushError::Closed));
    assert_eq!(in_flight.await.unwrap(), Err(SourceError::Unreachable));
    assert_eq!(queued.await.unwrap(), Err(SourceError::Unreachable));
    // After close nothing waits and no job starts: plain, waking and
    // result-carrying requests all get 503 at once.
    for (wake, result) in [(false, None), (true, None), (false, ok("0-1", json!(1)))] {
        let reply = tokio::time::timeout(
            Duration::from_millis(500),
            hub.exchange("a", None, wake, result, None),
        )
        .await
        .unwrap();
        assert_eq!(reply, Err(PushError::Closed));
    }
    assert_eq!(
        hub.run_job("a", &stmts(&["SELECT 1"]), Duration::from_secs(5))
            .await,
        Err(SourceError::Unreachable)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_executors_never_hold_jobs_of_one_db_at_once() {
    let (hub, _signals) = PushHub::new(
        "app",
        PushSettings {
            hold: Duration::from_millis(200),
            ..settings()
        },
    );
    let held = Arc::new(AtomicUsize::new(0));
    let done = Arc::new(AtomicUsize::new(0));
    let executors: Vec<_> = (0..2)
        .map(|_| {
            let hub = hub.clone();
            let held = held.clone();
            let done = done.clone();
            tokio::spawn(async move {
                let mut result = None;
                loop {
                    match hub.exchange("a", None, false, result.take(), None).await {
                        Ok(IngestReply::Job { id, statements }) => {
                            assert_eq!(held.fetch_add(1, Ordering::SeqCst), 0, "two holders");
                            let n: i64 =
                                statements[0].trim_start_matches("SELECT ").parse().unwrap();
                            tokio::task::yield_now().await;
                            held.fetch_sub(1, Ordering::SeqCst);
                            done.fetch_add(1, Ordering::SeqCst);
                            result = ok(&id, json!(n));
                        }
                        Ok(IngestReply::Idle) => {
                            tokio::time::sleep(Duration::from_millis(1)).await;
                        }
                        Err(PushError::Closed) => return,
                        other => panic!("unexpected {other:?}"),
                    }
                }
            })
        })
        .collect();
    for n in 0..50 {
        let rows = hub
            .run_job("a", &[format!("SELECT {n}")], Duration::from_secs(5))
            .await
            .unwrap();
        assert_eq!(rows, one(n));
    }
    assert_eq!(done.load(Ordering::SeqCst), 50);
    hub.close();
    for e in executors {
        e.await.unwrap();
    }
}

fn push_config(dir: &std::path::Path, body: &str) -> herdlake_core::config::SourceSection {
    let path = dir.join("herdlake.toml.txt");
    std::fs::write(
        &path,
        format!(
            "[lake]\ncatalog = \"x\"\ndata_path = \"x\"\n\n[server]\npush_token = \"0123456789abcdef0123\"\n\n[[source]]\nname = \"local\"\nmode = \"push\"\n{body}\n"
        ),
    )
    .unwrap();
    load_config(&path).unwrap().sources.remove(0)
}

#[tokio::test]
async fn push_client_uses_the_fallback_only_without_a_holder_and_never_while_paused() {
    let dir = sqlite_dir();
    let src = dir.path().join("src");
    std::fs::create_dir(&src).unwrap();
    let file = src.join("a.db");
    rusqlite::Connection::open(&file)
        .unwrap()
        .execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")
        .unwrap();
    let dbref = DbRef {
        name: "a".to_owned(),
        locator: file.display().to_string(),
    };
    let poll = Client::Sqlite(herdlake_sources::SqliteClient::new(
        src.clone(),
        "*".to_owned(),
    ));
    install(&poll, &dbref, &CaptureLimits::default())
        .await
        .unwrap();

    let section = push_config(
        dir.path(),
        &format!("kind = \"sqlite\"\npath = {:?}", src.display().to_string()),
    );
    let err = Client::from_config(&section).unwrap_err();
    assert!(
        err.to_string()
            .contains("push sources are built with Client::push")
    );
    let (hub, _signals) = hub();
    let client = Client::push(&section, hub.clone()).unwrap();
    assert!(client.has_push_fallback());
    assert_eq!(client.schema_probe(), herdlake_core::SchemaProbe::Pragma);
    let pushed = DbRef {
        name: "a".to_owned(),
        locator: "push".to_owned(),
    };
    assert!(client.exists(&pushed).await.unwrap());
    let count = stmts(&["SELECT count(*) AS x FROM _herdlake_changes"]);

    // Before a discovery the fallback does not know the name, and with a
    // fallback the hub does not wait for pickup.
    assert_eq!(
        client.batch(&pushed, &count).await,
        Err(SourceError::Unreachable)
    );
    assert_eq!(client.discover().await.unwrap(), Vec::<DbRef>::new());
    assert_eq!(client.batch(&pushed, &count).await.unwrap(), one(0));

    // With a holder the SDK runs it.
    let holder = {
        let hub = hub.clone();
        tokio::spawn(async move {
            hub.exchange("a", Some("acme".to_owned()), false, None, None)
                .await
        })
    };
    until(|| hub.has_holder("a")).await;
    let via_sdk = {
        let client = client.clone();
        let pushed = pushed.clone();
        let count = count.clone();
        tokio::spawn(async move { client.batch(&pushed, &count).await })
    };
    let IngestReply::Job { id, .. } = holder.await.unwrap().unwrap() else {
        panic!("expected a job");
    };
    let reply = {
        let hub = hub.clone();
        tokio::spawn(async move {
            hub.exchange("a", None, false, ok(&id, json!(42)), None)
                .await
        })
    };
    assert_eq!(via_sdk.await.unwrap().unwrap(), one(42));
    assert_eq!(
        client.discover().await.unwrap(),
        vec![pushed.clone()],
        "contacts are discovered with locator push"
    );
    assert_eq!(client.push_contact_tenant("a").as_deref(), Some("acme"));
    assert_eq!(client.push_contact_tenant("b"), None);

    // Paused: neither the SDK nor the fallback.
    hub.exchange("a", None, false, None, Some(Control::Pause))
        .await
        .unwrap();
    assert_eq!(reply.await.unwrap().unwrap(), IngestReply::Idle);
    assert_eq!(
        client.batch(&pushed, &count).await,
        Err(SourceError::Unreachable)
    );
    hub.exchange("a", None, false, None, Some(Control::Resume))
        .await
        .unwrap();
    assert_eq!(client.batch(&pushed, &count).await.unwrap(), one(0));

    // A failed listing keeps the old mapping, and a missing file is not
    // Gone for a push source.
    std::fs::rename(&src, dir.path().join("moved")).unwrap();
    assert_eq!(client.discover().await.unwrap(), vec![pushed.clone()]);
    assert_eq!(
        client.batch(&pushed, &count).await,
        Err(SourceError::Transient(
            "the fallback poll says the database does not exist".to_owned()
        ))
    );
    hub.close();
}

/// Without a holder a job has no SDK to go to: it fails at once rather
/// than holding a scheduler slot for a pickup wait. (Absent SDKs cost no
/// slot time; the request that delivers a result is already the holder
/// for the turn's next job.)
#[tokio::test]
async fn push_client_without_fallback_does_not_wait_for_pickup() {
    let dir = sqlite_dir();
    let section = push_config(dir.path(), "kind = \"do\"");
    let (hub, _signals) = hub();
    let client = Client::push(&section, hub.clone()).unwrap();
    assert!(!client.has_push_fallback());
    assert_eq!(client.schema_probe(), herdlake_core::SchemaProbe::Signature);
    let pushed = DbRef {
        name: "a".to_owned(),
        locator: "push".to_owned(),
    };
    let start = std::time::Instant::now();
    assert_eq!(
        client.batch(&pushed, &stmts(&["SELECT 1"])).await,
        Err(SourceError::Unreachable)
    );
    assert!(
        start.elapsed() < Duration::from_millis(500),
        "waited {:?} for a pickup",
        start.elapsed()
    );
    let holder = {
        let hub = hub.clone();
        tokio::spawn(async move { hub.exchange("a", None, false, None, None).await })
    };
    until(|| hub.has_holder("a")).await;
    let job = {
        let client = client.clone();
        let pushed = pushed.clone();
        tokio::spawn(async move { client.batch(&pushed, &stmts(&["SELECT 1"])).await })
    };
    let IngestReply::Job { id, .. } = holder.await.unwrap().unwrap() else {
        panic!("expected a job");
    };
    // The request with the result is the holder from the moment it
    // delivers: a second job of the same turn, offered right after the
    // result arrives, finds it without any pickup wait.
    let reply = {
        let hub = hub.clone();
        tokio::spawn(async move {
            hub.exchange("a", None, false, ok(&id, json!(1)), None)
                .await
        })
    };
    assert_eq!(job.await.unwrap().unwrap(), one(1));
    assert!(hub.has_holder("a"), "the delivering request holds at once");
    let second = {
        let client = client.clone();
        tokio::spawn(async move { client.batch(&pushed, &stmts(&["SELECT 2"])).await })
    };
    let IngestReply::Job { id, statements } = reply.await.unwrap().unwrap() else {
        panic!("expected the second job");
    };
    assert_eq!(statements, ["SELECT 2"]);
    let last = {
        let hub = hub.clone();
        tokio::spawn(async move {
            hub.exchange("a", None, false, ok(&id, json!(2)), None)
                .await
        })
    };
    assert_eq!(second.await.unwrap().unwrap(), one(2));
    hub.close();
    assert_eq!(last.await.unwrap(), Err(PushError::Closed));
}

#[test]
fn wire_rows_parse_numbers_and_refuse_nested_values() {
    let w = WireRows {
        columns: ["a", "b", "c", "d", "e"].map(str::to_owned).to_vec(),
        rows: vec![vec![
            json!(1),
            json!(2.5),
            json!("x"),
            Value::Null,
            json!(true),
        ]],
    };
    let rows = rows_from_wire(&w).unwrap();
    assert_eq!(
        rows.rows[0],
        [
            SqlValue::Int(1),
            SqlValue::Real(2.5),
            SqlValue::Text("x".to_owned()),
            SqlValue::Null,
            SqlValue::Int(1),
        ]
    );
    assert_eq!(rows.columns, w.columns);

    for nested in [json!([1234567]), json!({ "secret": "s3cr3t-value" })] {
        let w = WireRows {
            columns: vec!["payload".to_owned()],
            rows: vec![vec![nested]],
        };
        let err = rows_from_wire(&w).unwrap_err();
        assert!(err.contains("payload"), "{err}");
        assert!(!err.contains("1234567") && !err.contains("s3cr3t"), "{err}");
    }
    let short = WireRows {
        columns: vec!["a".to_owned(), "b".to_owned()],
        rows: vec![vec![json!("s3cr3t")]],
    };
    let err = rows_from_wire(&short).unwrap_err();
    assert!(!err.contains("s3cr3t"), "{err}");
}

#[test]
fn wire_fixture_round_trips() {
    let text = include_str!("fixtures/wire.json");
    let fixture: Value = serde_json::from_str(text).unwrap();
    let requests = fixture["requests"].as_array().unwrap();
    assert_eq!(requests.len(), 5);
    for r in requests {
        let parsed: IngestRequest = serde_json::from_value(r.clone()).unwrap();
        assert_eq!(serde_json::to_value(&parsed).unwrap(), *r);
    }
    let first: IngestRequest = serde_json::from_value(requests[0].clone()).unwrap();
    assert_eq!(first.v, 1);
    assert_eq!(first.tenant.as_deref(), Some("acme"));
    assert!(first.wake);
    let result = first.result.unwrap();
    assert_eq!(result.job, "9f2c-17");
    assert_eq!(
        rows_from_wire(&result.results.unwrap()[2]).unwrap().rows[0][0],
        SqlValue::Real(2.5)
    );
    let second: IngestRequest = serde_json::from_value(requests[1].clone()).unwrap();
    assert!(second.result.unwrap().error.is_some());
    let third: IngestRequest = serde_json::from_value(requests[2].clone()).unwrap();
    assert_eq!(third.op, Some(Control::Pause));
    assert_eq!(third.tenant, None);
    // wake may be left out.
    let bare: IngestRequest =
        serde_json::from_value(json!({ "v": 1, "source": "s", "db": "d", "kind": "d1" })).unwrap();
    assert!(!bare.wake && bare.result.is_none() && bare.op.is_none());

    let replies = fixture["replies"].as_array().unwrap();
    let expected = [
        IngestReply::Job {
            id: "9f2c-18".to_owned(),
            statements: stmts(&["SELECT 1", "SELECT seq FROM _herdlake_changes"]),
        },
        IngestReply::Idle,
        IngestReply::Ok,
    ];
    for (reply, want) in replies.iter().zip(expected) {
        let parsed = parse_reply(reply).unwrap();
        assert_eq!(parsed, want);
        assert_eq!(serialize_reply(&parsed), *reply);
    }
}

/// A waking request keeps holding past `hold` while the scheduler is slow
/// to produce the job: an `idle` would end the SDK session, and a source
/// without a fallback would then wait for the next write.
#[tokio::test(start_paused = true)]
async fn a_waking_request_holds_past_hold_until_its_job_comes() {
    let (hub, _signals) = PushHub::new(
        "app",
        PushSettings {
            hold: Duration::from_millis(100),
            ..settings()
        },
    );
    let request = {
        let hub = hub.clone();
        tokio::spawn(async move { hub.exchange("a", None, true, None, None).await })
    };
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(hub.has_holder("a"), "still holding after 1 s");
    let job = {
        let hub = hub.clone();
        tokio::spawn(async move {
            hub.run_job("a", &stmts(&["SELECT 1"]), Duration::from_millis(100))
                .await
        })
    };
    let reply = request.await.unwrap().unwrap();
    let IngestReply::Job { id, statements } = reply else {
        panic!("expected the job, got {reply:?}");
    };
    assert_eq!(statements, stmts(&["SELECT 1"]));
    hub.exchange("a", None, false, ok(&id, json!(1)), None)
        .await
        .unwrap();
    assert_eq!(job.await.unwrap().unwrap(), one(1));
}

/// Without a job, a waking request gets 503 after `hold` + `wake_hold`
/// (8 s by default, below the SDK's request timeout): its wake was not
/// served, so the SDK must not end at `idle`. A request without wake gets
/// `idle` after `hold`; a pause ends the longer hold with `idle`.
#[tokio::test(start_paused = true)]
async fn a_waking_request_without_a_job_gets_503_after_the_wake_hold() {
    assert_eq!(settings().wake_hold, Duration::from_millis(8000));
    let (hub, _signals) = PushHub::new(
        "app",
        PushSettings {
            hold: Duration::from_millis(100),
            ..settings()
        },
    );
    let start = tokio::time::Instant::now();
    let reply = hub.exchange("a", None, true, None, None).await;
    assert_eq!(reply, Err(PushError::WakeNotServed));
    assert_eq!(start.elapsed(), Duration::from_millis(8100));
    assert!(!hub.has_holder("a"));

    let start = tokio::time::Instant::now();
    let reply = hub.exchange("a", None, false, None, None).await.unwrap();
    assert_eq!(reply, IngestReply::Idle);
    assert_eq!(start.elapsed(), Duration::from_millis(100));

    // A pause while a waking request holds past `hold` releases it.
    let request = {
        let hub = hub.clone();
        tokio::spawn(async move { hub.exchange("a", None, true, None, None).await })
    };
    tokio::time::sleep(Duration::from_millis(1000)).await;
    let start = tokio::time::Instant::now();
    assert_eq!(
        hub.exchange("a", None, false, None, Some(Control::Pause))
            .await
            .unwrap(),
        IngestReply::Ok
    );
    assert_eq!(request.await.unwrap().unwrap(), IngestReply::Idle);
    assert!(start.elapsed() <= Duration::from_millis(100));
    // A paused database still answers a waking request idle at once.
    let start = tokio::time::Instant::now();
    assert_eq!(
        hub.exchange("a", None, true, None, None).await.unwrap(),
        IngestReply::Idle
    );
    assert_eq!(start.elapsed(), Duration::ZERO);
}

/// The whole hold of a waking request is capped at 10 s from its start
/// (the SDK's request timeout is 12 s with its default holdMs), and never
/// shorter than `hold`.
#[tokio::test(start_paused = true)]
async fn a_waking_request_holds_at_most_10_s_in_all() {
    for (hold, want) in [(5000, 10_000), (10_000, 10_000), (1500, 9500)] {
        let (hub, _signals) = PushHub::new(
            "app",
            PushSettings {
                hold: Duration::from_millis(hold),
                ..settings()
            },
        );
        let start = tokio::time::Instant::now();
        let reply = hub.exchange("a", None, true, None, None).await;
        assert_eq!(reply, Err(PushError::WakeNotServed));
        assert_eq!(start.elapsed(), Duration::from_millis(want), "hold {hold}");
    }
    // A hold above the cap (refused by the config) is still kept in full.
    let (hub, _signals) = PushHub::new(
        "app",
        PushSettings {
            hold: Duration::from_millis(12_000),
            ..settings()
        },
    );
    let start = tokio::time::Instant::now();
    let reply = hub.exchange("a", None, true, None, None).await;
    assert_eq!(reply, Err(PushError::WakeNotServed));
    assert_eq!(start.elapsed(), Duration::from_millis(12_000));
}

/// A hub whose "lake" has committed up to the returned position.
fn tracked(hold_ms: u64) -> (PushHub, Arc<std::sync::atomic::AtomicI64>) {
    let (hub, _signals) = PushHub::new(
        "app",
        PushSettings {
            hold: Duration::from_millis(hold_ms),
            ..settings()
        },
    );
    let committed = Arc::new(std::sync::atomic::AtomicI64::new(0));
    let c = committed.clone();
    hub.track_commits(move |_| Some(c.load(Ordering::SeqCst)));
    (hub, committed)
}

fn report(read: i64, more: bool, failed: bool) -> TurnReport {
    TurnReport {
        read,
        confirmed: Some(0),
        more,
        failed,
        // The turn started now: every request waiting took part in it.
        started: tokio::time::Instant::now(),
    }
}

/// Hands one job of `db` to a request and returns its id once taken.
async fn hand_one(
    hub: &PushHub,
    db: &str,
) -> (
    String,
    tokio::task::JoinHandle<Result<Vec<Rows>, SourceError>>,
) {
    let holder = {
        let hub = hub.clone();
        let db = db.to_owned();
        tokio::spawn(async move { hub.exchange(&db, None, true, None, None).await })
    };
    until(|| hub.has_holder(db)).await;
    let job = {
        let hub = hub.clone();
        let db = db.to_owned();
        tokio::spawn(async move {
            hub.run_job(&db, &stmts(&["SELECT 1"]), Duration::ZERO)
                .await
        })
    };
    let IngestReply::Job { id, .. } = holder.await.unwrap().unwrap() else {
        panic!("expected a job");
    };
    (id, job)
}

/// `idle` means synced: the request that delivered a result is answered
/// `idle` only once its turn ended without more work and the lake holds
/// what it read.
#[tokio::test(start_paused = true)]
async fn idle_after_a_result_waits_for_the_commit() {
    let (hub, committed) = tracked(100);
    let (id, job) = hand_one(&hub, "a").await;
    let start = tokio::time::Instant::now();
    let reply = {
        let hub = hub.clone();
        tokio::spawn(async move {
            hub.exchange("a", None, false, ok(&id, json!(1)), None)
                .await
        })
    };
    assert_eq!(job.await.unwrap().unwrap(), one(1));
    // The turn read up to 5 and ends; nothing is committed yet.
    hub.turn_ended("a", report(5, false, false));
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert!(!reply.is_finished(), "idle before the commit");
    assert!(hub.has_holder("a"), "it keeps holding meanwhile");
    committed.store(5, Ordering::SeqCst);
    assert_eq!(reply.await.unwrap().unwrap(), IngestReply::Idle);
    assert!(start.elapsed() < Duration::from_millis(2200));

    // A request without a result is not held back.
    let start = tokio::time::Instant::now();
    assert_eq!(
        hub.exchange("a", None, false, None, None).await.unwrap(),
        IngestReply::Idle
    );
    assert_eq!(start.elapsed(), Duration::from_millis(100));
}

/// A turn that reports more work keeps the request holding, and the next
/// job goes to it; a commit that never comes ends in 503 at the cap.
#[tokio::test(start_paused = true)]
async fn a_result_whose_changes_are_not_committed_gets_503_at_the_cap() {
    let (hub, committed) = tracked(100);
    let (id, job) = hand_one(&hub, "a").await;
    let start = tokio::time::Instant::now();
    let reply = {
        let hub = hub.clone();
        tokio::spawn(async move {
            hub.exchange("a", None, false, ok(&id, json!(1)), None)
                .await
        })
    };
    job.await.unwrap().unwrap();
    hub.turn_ended("a", report(5, true, false));
    committed.store(5, Ordering::SeqCst);
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(!reply.is_finished(), "more work follows: no idle");
    // The next job of the work goes to the same request.
    let next = {
        let hub = hub.clone();
        tokio::spawn(async move {
            hub.run_job("a", &stmts(&["SELECT 2"]), Duration::ZERO)
                .await
        })
    };
    let IngestReply::Job { id, .. } = reply.await.unwrap().unwrap() else {
        panic!("expected the next job");
    };
    let start2 = tokio::time::Instant::now();
    let last = {
        let hub = hub.clone();
        tokio::spawn(async move {
            hub.exchange("a", None, false, ok(&id, json!(2)), None)
                .await
        })
    };
    next.await.unwrap().unwrap();
    hub.turn_ended("a", report(9, false, false));
    assert_eq!(last.await.unwrap(), Err(PushError::NotCommitted));
    assert_eq!(start2.elapsed(), Duration::from_secs(10));
    assert!(start.elapsed() > Duration::from_secs(10));
    assert!(!hub.has_holder("a"));
}

/// A failed turn answers the request held for that database with 503, both
/// a request waiting for a job and one waiting for its result's commit.
#[tokio::test(start_paused = true)]
async fn a_failed_turn_answers_the_held_request_503() {
    let (hub, _committed) = tracked(100);
    let waking = {
        let hub = hub.clone();
        tokio::spawn(async move { hub.exchange("a", None, true, None, None).await })
    };
    until(|| hub.has_holder("a")).await;
    hub.turn_ended("a", report(0, false, true));
    assert_eq!(waking.await.unwrap(), Err(PushError::TurnFailed));
    assert!(!hub.has_holder("a"));

    let (id, job) = hand_one(&hub, "a").await;
    let reply = {
        let hub = hub.clone();
        tokio::spawn(async move {
            hub.exchange("a", None, false, ok(&id, json!(1)), None)
                .await
        })
    };
    job.await.unwrap().unwrap();
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert!(!reply.is_finished());
    hub.turn_ended("a", report(5, false, true));
    assert_eq!(reply.await.unwrap(), Err(PushError::TurnFailed));

    // A result delivered while another request holds waits without
    // holding, and learns of the failure too.
    let (id, job) = hand_one(&hub, "a").await;
    let other = {
        let hub = hub.clone();
        tokio::spawn(async move { hub.exchange("a", None, false, None, None).await })
    };
    until(|| hub.has_holder("a")).await;
    let reply = {
        let hub = hub.clone();
        tokio::spawn(async move {
            hub.exchange("a", None, false, ok(&id, json!(1)), None)
                .await
        })
    };
    job.await.unwrap().unwrap();
    hub.turn_ended("a", report(5, false, true));
    assert_eq!(reply.await.unwrap(), Err(PushError::TurnFailed));
    assert_eq!(other.await.unwrap(), Err(PushError::TurnFailed));
}

/// An HTTP request that goes away after its job was handed to it, before
/// it took the job, gives the job back at once: the scheduler does not
/// wait `job_timeout` (30 s here) for a result that cannot come.
#[tokio::test]
async fn a_dropped_request_gives_its_job_back_at_once() {
    let (hub, _signals) = hub();
    let mut request = Box::pin(hub.exchange("a", None, false, None, None));
    // Polled once: it is the holder now.
    std::future::poll_fn(|cx| {
        assert!(std::future::Future::poll(request.as_mut(), cx).is_pending());
        std::task::Poll::Ready(())
    })
    .await;
    assert!(hub.has_holder("a"));
    let job = {
        let hub = hub.clone();
        tokio::spawn(async move {
            hub.run_job("a", &stmts(&["SELECT 1"]), Duration::ZERO)
                .await
        })
    };
    until(|| !hub.has_holder("a")).await;
    // Handed, not yet taken: the client disconnects.
    drop(request);
    let start = std::time::Instant::now();
    let result = tokio::time::timeout(Duration::from_secs(5), job)
        .await
        .expect("the job is given back at once");
    assert_eq!(result.unwrap(), Err(SourceError::Unreachable));
    assert!(start.elapsed() < Duration::from_secs(1));
}

/// A waking request that finds a holder without a wake extends that
/// holder's wait to the wake hold, so the job its wake asks for still
/// finds a request after the old `hold` is over.
#[tokio::test(start_paused = true)]
async fn a_wake_extends_the_hold_of_a_holder_without_one() {
    let (hub, _signals) = PushHub::new(
        "app",
        PushSettings {
            hold: Duration::from_millis(500),
            ..settings()
        },
    );
    let plain = {
        let hub = hub.clone();
        tokio::spawn(async move { hub.exchange("a", None, false, None, None).await })
    };
    until(|| hub.has_holder("a")).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(
        hub.exchange("a", None, true, None, None).await.unwrap(),
        IngestReply::Idle,
        "one request holds at a time"
    );
    // Past the plain request's own hold, the job of the wake comes.
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert!(hub.has_holder("a"), "the holder still waits");
    let job = {
        let hub = hub.clone();
        tokio::spawn(async move {
            hub.run_job("a", &stmts(&["SELECT 1"]), Duration::ZERO)
                .await
        })
    };
    let reply = plain.await.unwrap().unwrap();
    let IngestReply::Job { id, .. } = reply else {
        panic!("expected the job, got {reply:?}");
    };
    hub.exchange("a", None, false, ok(&id, json!(1)), None)
        .await
        .unwrap();
    job.await.unwrap().unwrap();
    // Without a job it would have ended at the wake hold of the waking
    // request (500 ms + 8 s from its start).
    let plain = {
        let hub = hub.clone();
        tokio::spawn(async move { hub.exchange("a", None, false, None, None).await })
    };
    until(|| hub.has_holder("a")).await;
    let start2 = tokio::time::Instant::now();
    hub.exchange("a", None, true, None, None).await.unwrap();
    // The wake it took over was not served: 503, not idle.
    assert_eq!(plain.await.unwrap(), Err(PushError::WakeNotServed));
    // Checked every 100 ms once past the plain hold.
    let held = start2.elapsed();
    assert!(
        held >= Duration::from_millis(8500) && held <= Duration::from_millis(8600),
        "{held:?}"
    );
}

/// With `hold` as long as the cap, a request that delivered a result and
/// whose changes are committed gets `idle` when its hold ends, not 503:
/// the commit is checked before the cap.
#[tokio::test(start_paused = true)]
async fn a_hold_as_long_as_the_cap_still_ends_idle_once_committed() {
    let (hub, committed) = tracked(10_000);
    let (id, job) = hand_one(&hub, "a").await;
    let start = tokio::time::Instant::now();
    let reply = {
        let hub = hub.clone();
        tokio::spawn(async move {
            hub.exchange("a", None, false, ok(&id, json!(1)), None)
                .await
        })
    };
    job.await.unwrap().unwrap();
    hub.turn_ended("a", report(5, false, false));
    committed.store(5, Ordering::SeqCst);
    assert_eq!(reply.await.unwrap(), Ok(IngestReply::Idle));
    assert_eq!(start.elapsed(), Duration::from_secs(10));
}

/// A failed turn answers 503 only to a request that took part in it. A
/// request that came after the turn started, with no result of it, stays
/// and is served by the next turn.
#[tokio::test(start_paused = true)]
async fn a_failed_turn_leaves_a_request_that_came_after_it_started() {
    let (hub, _committed) = tracked(2000);
    let started = tokio::time::Instant::now();
    tokio::time::sleep(Duration::from_millis(500)).await;
    let fresh = {
        let hub = hub.clone();
        tokio::spawn(async move { hub.exchange("a", None, true, None, None).await })
    };
    until(|| hub.has_holder("a")).await;
    hub.turn_ended(
        "a",
        TurnReport {
            started,
            ..report(0, false, true)
        },
    );
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        !fresh.is_finished(),
        "a request after the turn started got 503"
    );
    assert!(hub.has_holder("a"));
    // The next turn's job reaches it.
    let job = {
        let hub = hub.clone();
        tokio::spawn(async move {
            hub.run_job("a", &stmts(&["SELECT 1"]), Duration::ZERO)
                .await
        })
    };
    let IngestReply::Job { .. } = fresh.await.unwrap().unwrap() else {
        panic!("expected the next turn's job");
    };
    drop(job);
}
