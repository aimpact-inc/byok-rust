//! What a product sees of a run while its agent works.
#![allow(clippy::unwrap_used)]

mod support;

use byok_host::http::{Seen, Watch};
use byok_kernel::run::Conclusion;
use byok_wire::v9::Payload;
use http::{Request, Response, StatusCode, header};
use http_body::Body as _;
use serde_json::{Value, json};
use std::future::poll_fn;
use std::pin::Pin;
use support::{Device, Host, message, run_id, tenant};

fn claim(number: u8, task: &str, device: &Device) -> Value {
    message(number, "task.claim", task, json!({ "deviceId": device.id }))
}

fn says(number: u8, task: &str, seq: u64, text: &str) -> Value {
    let events = json!([{ "type": "progress", "text": text }]);
    let mut message = message(number, "task.progress", task, json!({}));
    message["payload"] = json!({ "seq": seq, "events": events });
    message
}

fn complete(number: u8, task: &str) -> Value {
    let payload = json!({ "summary": "done", "sessionRef": "session-1" });
    message(number, "task.complete", task, payload)
}

/// A device that claimed `task.1`.
async fn working() -> (Host, Device) {
    let host = Host::new();
    let device = host.pair("a", 1).await;
    host.offer("a", "task", &device.id).await;
    let claimed = host.outcome_of(&device, claim(1, "task.1", &device)).await;
    assert_eq!(claimed, "accepted -");
    (host, device)
}

async fn watch(host: &Host) -> Watch {
    let watch = host.app.watch(&tenant("a"), &run_id("task")).await;
    watch.unwrap().unwrap()
}

/// The name of a state, the text of a step, or how many are missing.
async fn next(watch: &mut Watch) -> Option<String> {
    Some(match watch.next().await.unwrap()? {
        Seen::Run(run) if matches!(run.conclusion(), Some(Conclusion::Completed { .. })) => {
            "completed".into()
        }
        Seen::Run(run) => format!("{:?}", run.phase()),
        Seen::Step(step) => {
            assert_eq!(step.attempt.as_str(), "task.1");
            let payload = Payload::from(step.progress.clone()).encode();
            let payload: Value = serde_json::from_str(&payload).unwrap();
            let text = &payload["events"][0]["text"];
            text.as_str().map_or(payload.to_string(), str::to_owned)
        }
        Seen::Missed(messages) => format!("missed {messages}"),
    })
}

#[tokio::test]
async fn a_watch_shows_the_state_then_every_step_and_the_end_last() {
    let (host, device) = working().await;
    let mut first = watch(&host).await;
    assert_eq!(next(&mut first).await.unwrap(), "Working");

    // Another connection sees whether anything was written.
    let file = host.file();
    let version = || -> i64 {
        let version = file.query_row("PRAGMA data_version", [], |row| row.get(0));
        version.unwrap()
    };
    let before = version();
    let one = says(2, "task.1", 1, "one");
    for _ in 0..2 {
        // The device repeats what it got no answer for.
        assert_eq!(host.outcome_of(&device, one.clone()).await, "accepted -");
    }
    assert_eq!(version(), before);
    assert_eq!(next(&mut first).await.unwrap(), "one");

    // Who comes later starts with the state, and gets what follows.
    let mut second = watch(&host).await;
    assert_eq!(next(&mut second).await.unwrap(), "Working");
    let rest = [says(3, "task.1", 2, "two"), complete(4, "task.1")];
    let (status, _) = host.report(&device, &rest).await;
    assert_eq!(status, StatusCode::OK);
    for watch in [&mut first, &mut second] {
        assert_eq!(next(watch).await.unwrap(), "two");
        assert_eq!(next(watch).await.unwrap(), "completed");
        assert_eq!(next(watch).await, None);
    }
    let late = says(5, "task.1", 3, "three");
    let outcome = host.outcome_of(&device, late).await;
    assert_eq!(outcome, "rejected state_conflict");
}

#[tokio::test]
async fn only_the_device_that_claimed_the_task_is_heard() {
    let (host, device) = working().await;
    let mut watch = watch(&host).await;
    assert_eq!(next(&mut watch).await.unwrap(), "Working");
    for (owner, seed) in [("a", 2), ("b", 3)] {
        let other = host.pair(owner, seed).await;
        let outcome = host.outcome_of(&other, says(2, "task.1", 1, "lie")).await;
        assert_eq!(outcome, "rejected not_permitted");
        host.offer(owner, "unclaimed", &other.id).await;
        let early = says(3, "unclaimed.1", 1, "early");
        let outcome = host.outcome_of(&other, early).await;
        assert_eq!(outcome, "rejected not_permitted");
    }
    let (owner, task) = (tenant("a"), run_id("task"));
    let now = support::START;
    // Another part of the program, or another process, cancels the run.
    let runs = &host.app.runs;
    let cancelled = runs.cancel(&owner, &task, "user".into(), now).await;
    cancelled.unwrap();
    assert_eq!(next(&mut watch).await.unwrap(), "Stopping");
    // The work goes on until the device heard of it.
    host.outcome_of(&device, says(4, "task.1", 1, "still"))
        .await;
    assert_eq!(next(&mut watch).await.unwrap(), "still");
}

#[tokio::test]
async fn a_slow_reader_loses_the_oldest_and_hears_of_it() {
    let (host, device) = working().await;
    let mut watch = watch(&host).await;
    let text = |seq: u64| format!("{seq} {}", "x".repeat(300_000));
    for seq in 1..=5 {
        let step = says(10 + seq as u8, "task.1", seq, &text(seq));
        assert_eq!(host.outcome_of(&device, step).await, "accepted -");
    }
    assert_eq!(next(&mut watch).await.unwrap(), "Working");
    assert_eq!(next(&mut watch).await.unwrap(), "missed 2");
    for seq in 3..=5 {
        assert_eq!(next(&mut watch).await.unwrap(), text(seq));
    }
}

#[tokio::test]
async fn a_sealed_step_passes_unopened() {
    let (host, device) = working().await;
    let mut watch = watch(&host).await;
    let golden = include_str!("../../byok-wire/tests/golden/v9.envelopes.ndjson");
    let golden = golden.lines().find(|line| {
        line.contains(r#""type":"task.progress""#) && line.contains(r#""ciphertext":"#)
    });
    let mut sealed: Value = serde_json::from_str(golden.unwrap()).unwrap();
    sealed["task_id"] = json!("task.1");
    // The golden line has version 1. This Host never checks a signature.
    sealed["payload"]["sealed"]["v"] = json!(2);
    sealed["payload"]["sealed"]["sig"] = json!("A".repeat(86));
    let payload = sealed["payload"].clone();
    assert_eq!(host.outcome_of(&device, sealed).await, "accepted -");
    assert_eq!(next(&mut watch).await.unwrap(), "Working");
    let step: Value = serde_json::from_str(&next(&mut watch).await.unwrap()).unwrap();
    assert_eq!(step, payload);
}

async fn open(host: &Host, session: &str, query: &str) -> Response<byok_host::http::Answer> {
    let request = Request::get(format!("/byok/host/live?{query}")).header(header::COOKIE, session);
    host.app.handle(request.body(String::new()).unwrap()).await
}

/// What a quiet stream sends.
const BEAT: &str = ":\n\n";

/// The next message of a stream. The clock of the tests runs ahead while a store works.
async fn piece(answer: &mut Response<byok_host::http::Answer>) -> Option<String> {
    loop {
        let frame = frame(answer).await;
        if frame.as_deref() != Some(BEAT) {
            return frame;
        }
    }
}

async fn frame(answer: &mut Response<byok_host::http::Answer>) -> Option<String> {
    let body = answer.body_mut();
    let frame = poll_fn(|context| Pin::new(&mut *body).poll_frame(context)).await?;
    let bytes = frame.unwrap().into_data().unwrap();
    Some(String::from_utf8(bytes.to_vec()).unwrap())
}

#[tokio::test]
async fn a_product_reads_the_run_of_its_own_tenant_as_events() {
    let (host, device) = working().await;
    for (session, query) in [("b", "run=task"), ("a", "run=other"), ("a", "")] {
        let answer = open(&host, session, query).await;
        assert_eq!(answer.status(), StatusCode::NOT_FOUND, "{session} {query}");
    }
    let nobody = Request::get("/byok/host/live?run=task").body(String::new());
    let answer = host.app.handle(nobody.unwrap()).await;
    assert_eq!(answer.status(), StatusCode::UNAUTHORIZED);

    let mut answer = open(&host, "a", "run=t%61sk").await;
    assert_eq!(answer.headers()["content-type"], "text/event-stream");
    let state = piece(&mut answer).await.unwrap();
    let state = state.strip_prefix("event: run\ndata: ").unwrap();
    // The order of the keys depends on the features that other crates turn on.
    let state: Value = serde_json::from_str(state).unwrap();
    assert_eq!(state, json!({ "attempt": "task.1", "phase": "working" }));
    let rest = [says(2, "task.1", 1, "one\ntwo"), complete(3, "task.1")];
    host.report(&device, &rest).await;
    let step = r#"{"seq":1,"events":[{"type":"progress","text":"one\ntwo"}]}"#;
    let step = format!(r#"{{"attempt":"task.1","progress":{step}}}"#);
    let step = format!("event: progress\ndata: {step}\n\n");
    assert_eq!(piece(&mut answer).await.unwrap(), step);
    let end = piece(&mut answer).await.unwrap();
    assert!(end.contains(r#""phase":"ended""#), "{end}");
    assert!(end.contains(r#""kind":"completed""#), "{end}");
    assert_eq!(piece(&mut answer).await, None);
}

#[tokio::test]
async fn a_stream_ends_when_its_login_does() {
    let (mut host, _) = working().await;
    let login = std::sync::Arc::new(support::Leaving::default());
    host.app.login = login.clone();
    let mut answer = open(&host, "a", "run=task").await;
    assert!(piece(&mut answer).await.is_some());
    // Nothing happens, and the connection stays in use.
    assert_eq!(frame(&mut answer).await.unwrap(), BEAT);
    login.left.store(true, std::sync::atomic::Ordering::SeqCst);
    host.advance(30_000);
    assert_eq!(piece(&mut answer).await, None);
}

#[tokio::test]
async fn a_tenant_has_a_number_of_streams_at_once() {
    let (mut host, _) = working().await;
    host.app.settings.watches_per_tenant = 1;
    let first = open(&host, "a", "run=task").await;
    assert_eq!(first.status(), StatusCode::OK);
    let second = open(&host, "a", "run=task").await;
    assert_eq!(second.status(), StatusCode::TOO_MANY_REQUESTS);
    drop(first);
    let third = open(&host, "a", "run=task").await;
    assert_eq!(third.status(), StatusCode::OK);
}
