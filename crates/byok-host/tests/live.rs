//! What a product sees of a run while its agent works.
#![allow(clippy::unwrap_used)]

mod support;

use byok_host::http::{Seen, Watch};
use byok_kernel::run::{Conclusion, Retry};
use byok_wire::v10::Payload;
use byok_wire::v10::event::{TodoProgress, received_todo_progress};
use byok_wire::v10::lifecycle::Progress;
use http::{Request, Response, StatusCode, header};
use http_body::Body as _;
use serde_json::{Value, json};
use std::future::poll_fn;
use std::pin::Pin;
use support::{Device, Host, message, run_id, submit, tenant};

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

    // Who comes later starts with the state, replays cached progress, and gets what follows.
    let mut second = watch(&host).await;
    assert_eq!(next(&mut second).await.unwrap(), "Working");
    assert_eq!(next(&mut second).await.unwrap(), "one");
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
    let golden = include_str!("../../byok-wire/tests/golden/v10.envelopes.ndjson");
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

fn progress_events(number: u8, task: &str, seq: u64, events: Value) -> Value {
    let mut msg = message(number, "task.progress", task, json!({}));
    msg["payload"] = json!({ "seq": seq, "events": events });
    msg
}

fn pi_todo(number: u8, task: &str, seq: u64, tasks: Value) -> Value {
    progress_events(
        number,
        task,
        seq,
        json!([{
            "type": "tool_result",
            "tool": "todo",
            "toolCallId": format!("todo-{seq}"),
            "isError": false,
            "output": { "result": { "details": { "tasks": tasks } } },
        }]),
    )
}

fn sealed_step(number: u8, task: &str, seq: u64) -> Value {
    let golden = include_str!("../../byok-wire/tests/golden/v10.envelopes.ndjson");
    let golden = golden.lines().find(|line| {
        line.contains(r#""type":"task.progress""#) && line.contains(r#""ciphertext":"#)
    });
    let mut sealed: Value = serde_json::from_str(golden.unwrap()).unwrap();
    sealed["id"] = json!(format!("00000000-0000-4000-8000-{number:012}"));
    sealed["task_id"] = json!(task);
    sealed["payload"]["seq"] = json!(seq);
    sealed["payload"]["sealed"]["v"] = json!(2);
    sealed["payload"]["sealed"]["sig"] = json!("A".repeat(86));
    sealed
}

async fn take_seen(watch: &mut Watch, count: usize) -> Vec<Seen> {
    let mut seen = Vec::with_capacity(count);
    for _ in 0..count {
        seen.push(watch.next().await.unwrap().unwrap());
    }
    seen
}

async fn collect_until_end(watch: &mut Watch) -> Vec<Seen> {
    let mut seen = Vec::new();
    while let Some(item) = watch.next().await.unwrap() {
        seen.push(item);
    }
    seen
}

fn step_seq(seen: &Seen) -> Option<i64> {
    match seen {
        Seen::Step(step) => Some(match &step.progress {
            Progress::Plain(plain) => plain.seq.get(),
            Progress::Sealed(sealed) => sealed.seq.get(),
        }),
        Seen::Run(_) | Seen::Missed(_) => None,
    }
}

fn fold_steps(seen: &[Seen]) -> Option<TodoProgress> {
    let mut events = Vec::new();
    for item in seen {
        if let Seen::Step(step) = item
            && let Progress::Plain(plain) = &step.progress
        {
            events.extend(plain.events.iter());
        }
    }
    received_todo_progress(events)
}

#[tokio::test]
async fn mid_run_reconnect_replays_cached_steps_without_duplicates() {
    let (host, device) = working().await;
    let mut first = watch(&host).await;
    assert_eq!(next(&mut first).await.unwrap(), "Working");
    for seq in 1..=2 {
        let msg = says(seq as u8 + 1, "task.1", seq, &format!("s{seq}"));
        assert_eq!(host.outcome_of(&device, msg).await, "accepted -");
        assert_eq!(next(&mut first).await.unwrap(), format!("s{seq}"));
    }
    drop(first);

    assert_eq!(
        host.outcome_of(&device, says(4, "task.1", 3, "s3")).await,
        "accepted -"
    );

    let mut second = watch(&host).await;
    assert_eq!(next(&mut second).await.unwrap(), "Working");
    assert_eq!(next(&mut second).await.unwrap(), "s1");
    assert_eq!(next(&mut second).await.unwrap(), "s2");
    assert_eq!(next(&mut second).await.unwrap(), "s3");

    // Duplicate retransmission of seq 3 is dropped; seq 4 continues seamlessly.
    assert_eq!(
        host.outcome_of(&device, says(5, "task.1", 3, "s3-dup"))
            .await,
        "accepted -"
    );
    assert_eq!(
        host.outcome_of(&device, says(6, "task.1", 4, "s4")).await,
        "accepted -"
    );
    assert_eq!(next(&mut second).await.unwrap(), "s4");
}

#[tokio::test]
async fn retry_attempt_id_isolates_and_evicts_old_attempt_snapshot() {
    let host = Host::new();
    let device = host.pair("a", 1).await;
    let retry = Retry {
        delays: vec![1_000],
        failures: true,
    };
    submit(&host.app, "a", "task", &device.id, retry).await;
    let claim1 = claim(1, "task.1", &device);
    let step1 = says(2, "task.1", 1, "attempt-1");
    let fail1 = message(3, "task.fail", "task.1", json!({ "reason": "boom" }));
    for msg in [claim1, step1, fail1] {
        assert_eq!(host.outcome_of(&device, msg).await, "accepted -");
    }

    // While waiting between attempts, attempt 1's snapshot is already evicted.
    let mut between = watch(&host).await;
    assert!(matches!(
        between.next().await.unwrap().unwrap(),
        Seen::Run(_)
    ));

    host.advance(1_000);
    host.app.runs.advance(support::START + 1_000).await.unwrap();
    assert_eq!(
        host.outcome_of(&device, claim(4, "task.2", &device)).await,
        "accepted -"
    );
    assert_eq!(
        host.outcome_of(&device, says(5, "task.2", 1, "attempt-2"))
            .await,
        "accepted -"
    );
    assert_eq!(
        host.outcome_of(&device, complete(6, "task.2")).await,
        "accepted -"
    );
    let between_steps: Vec<_> = collect_until_end(&mut between)
        .await
        .into_iter()
        .filter_map(|item| match item {
            Seen::Step(step) => Some(step),
            Seen::Run(_) | Seen::Missed(_) => None,
        })
        .collect();
    assert_eq!(between_steps.len(), 1);
    assert_eq!(between_steps[0].attempt.as_str(), "task.2");
    assert!(
        Payload::from(between_steps[0].progress.clone())
            .encode()
            .contains("attempt-2")
    );

    // Direct transition without an intervening watch still drops attempt 1.
    let host2 = Host::new();
    let dev2 = host2.pair("a", 2).await;
    let retry2 = Retry {
        delays: vec![1_000],
        failures: true,
    };
    submit(&host2.app, "a", "task", &dev2.id, retry2).await;
    for msg in [
        claim(1, "task.1", &dev2),
        says(2, "task.1", 1, "old-1"),
        says(3, "task.1", 2, "old-2"),
        message(4, "task.fail", "task.1", json!({ "reason": "boom" })),
    ] {
        assert_eq!(host2.outcome_of(&dev2, msg).await, "accepted -");
    }
    host2.advance(1_000);
    host2
        .app
        .runs
        .advance(support::START + 1_000)
        .await
        .unwrap();
    assert_eq!(
        host2.outcome_of(&dev2, claim(5, "task.2", &dev2)).await,
        "accepted -"
    );
    assert_eq!(
        host2
            .outcome_of(&dev2, says(6, "task.2", 1, "fresh-2"))
            .await,
        "accepted -"
    );
    let mut after = watch(&host2).await;
    assert_eq!(
        host2.outcome_of(&dev2, complete(7, "task.2")).await,
        "accepted -"
    );
    let seen = collect_until_end(&mut after).await;
    let steps: Vec<_> = seen
        .into_iter()
        .filter_map(|item| match item {
            Seen::Step(step) => Some(step),
            Seen::Run(_) | Seen::Missed(_) => None,
        })
        .collect();
    assert_eq!(steps.len(), 1);
    assert_eq!(steps[0].attempt.as_str(), "task.2");
    assert!(
        Payload::from(steps[0].progress.clone())
            .encode()
            .contains("fresh-2")
    );
}

#[tokio::test]
async fn ring_evicts_by_step_count_and_bytes_and_retains_latest_todo_progress() {
    // 1) Todo inside the 16-step window is not duplicated and emits no Missed.
    let (host, device) = working().await;
    let initial_todo = json!([
        { "status": "completed" },
        { "status": "in_progress" },
        { "status": "pending" }
    ]);
    assert_eq!(
        host.outcome_of(&device, pi_todo(2, "task.1", 1, initial_todo.clone()))
            .await,
        "accepted -"
    );
    for seq in 2..=10 {
        let msg = says(seq as u8 + 1, "task.1", seq, &format!("t{seq}"));
        assert_eq!(host.outcome_of(&device, msg).await, "accepted -");
    }
    let mut in_window = watch(&host).await;
    let seen = take_seen(&mut in_window, 11).await;
    let seqs: Vec<_> = seen.iter().filter_map(step_seq).collect();
    assert_eq!(seqs, (1..=10).collect::<Vec<_>>());
    assert!(!seen.iter().any(|item| matches!(item, Seen::Missed(_))));
    assert_eq!(fold_steps(&seen), Some(TodoProgress { done: 1, total: 3 }));
    drop(in_window);

    // 2) After >16 chatty steps push seq 1 out of the ring, seq 1 is still replayed with Missed.
    for seq in 11..=18 {
        let msg = says(seq as u8 + 1, "task.1", seq, &format!("t{seq}"));
        assert_eq!(host.outcome_of(&device, msg).await, "accepted -");
    }
    let mut after_evict = watch(&host).await;
    let seen = take_seen(&mut after_evict, 19).await;
    assert!(matches!(seen[0], Seen::Run(_)));
    assert_eq!(seen[1], Seen::Missed(2));
    let seqs: Vec<_> = seen.iter().filter_map(step_seq).collect();
    let mut expected = vec![1];
    expected.extend(3..=18);
    assert_eq!(seqs, expected);
    assert_eq!(fold_steps(&seen), Some(TodoProgress { done: 1, total: 3 }));
    drop(after_evict);

    // 3) A readable empty todo clear supersedes the old todo snapshot.
    assert_eq!(
        host.outcome_of(&device, pi_todo(20, "task.1", 19, json!([])))
            .await,
        "accepted -"
    );
    let mut cleared = watch(&host).await;
    assert_eq!(
        host.outcome_of(&device, complete(21, "task.1")).await,
        "accepted -"
    );
    let seen = collect_until_end(&mut cleared).await;
    assert!(matches!(seen[0], Seen::Run(_)));
    assert_eq!(seen[1], Seen::Missed(3));
    assert!(!seen.iter().filter_map(step_seq).any(|seq| seq == 1));
    assert_eq!(fold_steps(&seen), None);

    // 4) Split TodoWrite ToolUse + ToolResult across two steps stays paired after >16 chatty steps.
    let (host, device) = working().await;
    let use_msg = progress_events(
        2,
        "task.1",
        1,
        json!([{
            "type": "tool_use",
            "tool": "TodoWrite",
            "toolCallId": "tw-1",
            "input": { "todos": [
                { "content": "a", "status": "completed" },
                { "content": "b", "status": "pending" }
            ] },
        }]),
    );
    let res_msg = progress_events(
        3,
        "task.1",
        2,
        json!([{
            "type": "tool_result",
            "tool": "TodoWrite",
            "toolCallId": "tw-1",
            "isError": false,
            "output": "ok",
        }]),
    );
    assert_eq!(host.outcome_of(&device, use_msg).await, "accepted -");
    assert_eq!(host.outcome_of(&device, res_msg).await, "accepted -");
    for seq in 3..=19 {
        let msg = says(seq as u8 + 1, "task.1", seq, &format!("c{seq}"));
        assert_eq!(host.outcome_of(&device, msg).await, "accepted -");
    }
    let mut split_watch = watch(&host).await;
    assert_eq!(
        host.outcome_of(&device, complete(21, "task.1")).await,
        "accepted -"
    );
    let seen = collect_until_end(&mut split_watch).await;
    assert!(matches!(seen[0], Seen::Run(_)));
    assert_eq!(seen[1], Seen::Missed(3));
    let seqs: Vec<_> = seen.iter().filter_map(step_seq).collect();
    let mut expected = vec![1, 2];
    expected.extend(4..=19);
    assert_eq!(seqs, expected);
    assert_eq!(fold_steps(&seen), Some(TodoProgress { done: 1, total: 2 }));

    // 5) 64 KiB byte cap evicts older large steps while keeping retained todo within 64 KiB.
    let (host, device) = working().await;
    let todo_msg = pi_todo(
        2,
        "task.1",
        1,
        json!([
            { "status": "completed" },
            { "status": "completed" },
            { "status": "pending" },
            { "status": "pending" }
        ]),
    );
    assert_eq!(host.outcome_of(&device, todo_msg).await, "accepted -");
    let big = "y".repeat(25_000);
    for seq in 2..=4 {
        let msg = says(seq as u8 + 1, "task.1", seq, &big);
        assert_eq!(host.outcome_of(&device, msg).await, "accepted -");
    }
    let mut capped = watch(&host).await;
    assert_eq!(
        host.outcome_of(&device, complete(6, "task.1")).await,
        "accepted -"
    );
    let seen = collect_until_end(&mut capped).await;
    assert!(matches!(seen[0], Seen::Run(_)));
    assert_eq!(seen[1], Seen::Missed(2));
    let seqs: Vec<_> = seen.iter().filter_map(step_seq).collect();
    assert_eq!(seqs, vec![1, 3, 4]);
    let total_bytes: usize = seen
        .iter()
        .filter_map(|item| match item {
            Seen::Step(step) => Some(Payload::from(step.progress.clone()).encode().len()),
            Seen::Run(_) | Seen::Missed(_) => None,
        })
        .sum();
    assert!(total_bytes <= 64 * 1024, "total_bytes={total_bytes}");
    assert_eq!(fold_steps(&seen), Some(TodoProgress { done: 2, total: 4 }));
}

#[tokio::test]
async fn live_snapshot_bytes_evicts_lru_across_runs_and_tenants() {
    let mut host = Host::new();
    let dev_a = host.pair("a", 1).await;
    let dev_b = host.pair("b", 2).await;
    let dev_c = host.pair("c", 3).await;
    let dev_d = host.pair("d", 4).await;
    for (owner, run, dev, num) in [
        ("a", "r1", &dev_a, 1),
        ("b", "r2", &dev_b, 2),
        ("c", "r3", &dev_c, 3),
        ("d", "r4", &dev_d, 4),
    ] {
        host.offer(owner, run, &dev.id).await;
        let task = format!("{run}.1");
        assert_eq!(
            host.outcome_of(dev, claim(num, &task, dev)).await,
            "accepted -"
        );
    }

    let step_msg = |num: u8, run: &str, seq: u64, fill: char| {
        says(num, &format!("{run}.1"), seq, &fill.to_string().repeat(200))
    };
    let one_size = step_msg(10, "r1", 1, 'a')["payload"].to_string().len();
    // Fits 3 steps across runs, but not 4.
    host.app.settings.live_snapshot_bytes = one_size * 3 + 16;

    // r1 (1 step), r2 (1 step), then touch r1 (2 steps total) so r2 becomes LRU.
    assert_eq!(
        host.outcome_of(&dev_a, step_msg(10, "r1", 1, 'a')).await,
        "accepted -"
    );
    assert_eq!(
        host.outcome_of(&dev_b, step_msg(11, "r2", 1, 'b')).await,
        "accepted -"
    );
    assert_eq!(
        host.outcome_of(&dev_a, step_msg(12, "r1", 2, 'a')).await,
        "accepted -"
    );
    // r3 pushes total over budget and evicts r2 (not r1).
    assert_eq!(
        host.outcome_of(&dev_c, step_msg(13, "r3", 1, 'c')).await,
        "accepted -"
    );
    // An oversized single step for r4 is not cached and does not evict r1 or r3.
    let huge = says(14, "r4.1", 1, &"z".repeat(one_size * 4));
    assert_eq!(host.outcome_of(&dev_d, huge).await, "accepted -");

    let mut w1 = host
        .app
        .watch(&tenant("a"), &run_id("r1"))
        .await
        .unwrap()
        .unwrap();
    let mut w2 = host
        .app
        .watch(&tenant("b"), &run_id("r2"))
        .await
        .unwrap()
        .unwrap();
    let mut w3 = host
        .app
        .watch(&tenant("c"), &run_id("r3"))
        .await
        .unwrap()
        .unwrap();
    let mut w4 = host
        .app
        .watch(&tenant("d"), &run_id("r4"))
        .await
        .unwrap()
        .unwrap();
    for (dev, run, num) in [
        (&dev_a, "r1.1", 20),
        (&dev_b, "r2.1", 21),
        (&dev_c, "r3.1", 22),
        (&dev_d, "r4.1", 23),
    ] {
        assert_eq!(host.outcome_of(dev, complete(num, run)).await, "accepted -");
    }
    let s1: Vec<_> = collect_until_end(&mut w1)
        .await
        .into_iter()
        .filter_map(|s| step_seq(&s))
        .collect();
    let s2: Vec<_> = collect_until_end(&mut w2)
        .await
        .into_iter()
        .filter_map(|s| step_seq(&s))
        .collect();
    let s3: Vec<_> = collect_until_end(&mut w3)
        .await
        .into_iter()
        .filter_map(|s| step_seq(&s))
        .collect();
    let s4: Vec<_> = collect_until_end(&mut w4)
        .await
        .into_iter()
        .filter_map(|s| step_seq(&s))
        .collect();
    assert_eq!(s1, vec![1, 2]);
    assert!(s2.is_empty());
    assert_eq!(s3, vec![1]);
    assert!(s4.is_empty());
}

#[tokio::test]
async fn settlement_evicts_snapshot() {
    let (host, device) = working().await;
    assert_eq!(
        host.outcome_of(&device, says(2, "task.1", 1, "work")).await,
        "accepted -"
    );
    assert_eq!(
        host.outcome_of(&device, complete(3, "task.1")).await,
        "accepted -"
    );
    let mut settled = watch(&host).await;
    assert_eq!(next(&mut settled).await.unwrap(), "completed");
    assert_eq!(next(&mut settled).await, None);
}

#[tokio::test]
async fn sealed_progress_snapshot_stays_opaque_and_bounded() {
    let (host, device) = working().await;
    let mut expected_payloads = Vec::new();
    for seq in 1..=18u64 {
        let msg = sealed_step(seq as u8 + 1, "task.1", seq);
        expected_payloads.push(msg["payload"].clone());
        assert_eq!(host.outcome_of(&device, msg).await, "accepted -");
    }
    let mut reconnected = watch(&host).await;
    assert_eq!(
        host.outcome_of(&device, complete(20, "task.1")).await,
        "accepted -"
    );
    let seen = collect_until_end(&mut reconnected).await;
    assert!(matches!(seen[0], Seen::Run(_)));
    assert_eq!(seen[1], Seen::Missed(2));
    let actual_payloads: Vec<Value> = seen
        .iter()
        .filter_map(|item| match item {
            Seen::Step(step) => {
                assert!(matches!(step.progress, Progress::Sealed(_)));
                Some(serde_json::from_str(&Payload::from(step.progress.clone()).encode()).unwrap())
            }
            Seen::Run(_) | Seen::Missed(_) => None,
        })
        .collect();
    assert_eq!(actual_payloads, expected_payloads[2..].to_vec());
}
