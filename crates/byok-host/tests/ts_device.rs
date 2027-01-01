//! The published TypeScript device against this application, over a real socket on this machine.
#![allow(clippy::unwrap_used)]

mod support;

use byok_host::http::Environment as _;
use byok_kernel::attempt::{self, Closing, Command as Step, Report, Settlement};
use byok_kernel::run::Phase;
use byok_kernel::{Executor, InstallationId};
use byok_store::blobs::BlobId;
use byok_wire::v10::lifecycle::Artifact;
use serde_json::{Value, json};
use std::path::Path;
use std::process::Stdio;
use std::sync::atomic::Ordering::SeqCst;
use std::time::Duration;
use support::server::{Coordinator, Machine, Network, Turn};
use support::{START, attempt, offer_payload, run_id, submit_offer, tenant};
use tempfile::TempDir;
use tokio::io::{AsyncBufReadExt as _, BufReader, Lines};
use tokio::process::{Child, ChildStdout, Command};

/// The next event of the device that has this kind.
async fn next(lines: &mut Lines<BufReader<ChildStdout>>, kind: &str) -> Value {
    let wait = async {
        while let Some(line) = lines.next_line().await.unwrap() {
            println!("device: {line}");
            if let Ok(event) = serde_json::from_str::<Value>(&line)
                && event["kind"] == kind
            {
                return event;
            }
        }
        panic!("the device ended before `{kind}`");
    };
    let waited = tokio::time::timeout(Duration::from_secs(60), wait).await;
    waited.unwrap_or_else(|_| panic!("no `{kind}` in time"))
}

struct Session {
    process: Child,
    lines: Lines<BufReader<ChildStdout>>,
}

/// Starts the device over this state. Without a code it is already paired.
fn start(coordinator: &Coordinator, state: &Path, code: &str) -> Session {
    let mut process = Command::new("node")
        .arg(std::env::var_os("BYOK_TS_DEVICE").unwrap())
        .env_clear()
        .env("PATH", std::env::var_os("PATH").unwrap())
        .env("HOME", state)
        .env("TMPDIR", state)
        .env("BYOK_SERVER", &coordinator.server)
        .env("BYOK_CODE", code)
        .env("BYOK_STATE", state.canonicalize().unwrap())
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let lines = BufReader::new(process.stdout.take().unwrap()).lines();
    Session { process, lines }
}

/// The client has a socket below its scratch folder, and the path of a socket is short.
fn state() -> TempDir {
    tempfile::tempdir_in("/tmp").unwrap()
}

/// `tests/ts/run.sh` installs the client and runs this file.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Node and the client from the npm registry"]
async fn a_typescript_device_pairs_renews_works_and_stops_when_it_is_revoked() {
    let coordinator = Coordinator::start().await;
    let host = &coordinator.host;
    let state = state();
    let mut device = start(&coordinator, state.path(), &host.code("a").await);
    let paired = next(&mut device.lines, "paired").await;
    let id = paired["deviceId"].as_str().unwrap().to_owned();

    // The second task arrives after the first access token expired.
    for run in ["first", "second"] {
        host.offer("a", run, &id).await;
        next(&mut device.lines, "completed").await;
        coordinator.completed(&format!("{run}.1")).await;
        tokio::time::sleep(Duration::from_secs(3)).await;
    }
    // This instruction is a blob. The agent gives it back, which the client makes another blob of.
    let long = "Say hello. ".repeat(60_000);
    let blobs = host.app.runs.blobs();
    let (owner, runs) = (tenant("a"), &host.app.runs);
    let blob = runs.put(&owner, long.as_bytes(), START).await.unwrap();
    let mut payload = offer_payload("agent");
    payload["instruction"] = json!({ "blobRef": {
        "blobId": blob.to_string(),
        "contentHash": blob.to_string(),
        "size": long.len(),
        "contentType": "text/plain",
    } });
    submit_offer(&host.app, "a", "long", &id, &payload)
        .await
        .unwrap();
    let seen = tokio::time::timeout(Duration::from_secs(60), coordinator.live("a", "long"));
    let seen = seen.await.unwrap();
    println!("{seen}");
    next(&mut device.lines, "completed").await;
    coordinator.completed("long.1").await;
    let echo = BlobId::of(json!(long).to_string().as_bytes());
    let echo = blobs.size(&tenant("a"), echo).await.unwrap();
    assert_eq!(echo, Some(long.len() as u64 + 2));
    // What the agent made is kept with the run, and the large file is a blob of the tenant.
    let runs = &host.app.runs;
    let made = runs.artifacts(&tenant("a"), &run_id("long"), 0, 10).await;
    let made = made.unwrap();
    let made = made.iter().map(|made| match &made.artifact {
        Artifact::Plain(plain) => {
            let blob = plain.blob_ref.as_ref().map(|blob| blob.blob_id.clone());
            (&*plain.name, plain.inline.is_some(), blob)
        }
        Artifact::Sealed(_) => unreachable!(),
    });
    let large = BlobId::of("a".repeat(100_000).as_bytes()).to_string();
    let expected = [("small.txt", true, None), ("large.txt", false, Some(large))];
    assert_eq!(made.collect::<Vec<_>>(), expected);

    // The product saw the work in its order, and where the long output is.
    let mut rest = &*seen;
    for part in [
        "event: run\n".to_owned(),
        r#""type":"progress","text":"Hello from the fake agent.""#.into(),
        r#""type":"tool_use","tool":"echo","input":{"say":"hello"}"#.into(),
        r#""type":"tool_result","tool":"echo""#.into(),
        BlobId::of(json!(long).to_string().as_bytes()).to_string(),
        r#""type":"usage","inputTokens":7,"outputTokens":5"#.into(),
        r#""phase":"ended""#.into(),
    ] {
        let found = rest.find(&part);
        rest = &rest[found.unwrap_or_else(|| panic!("no {part}"))..];
    }

    let kept = host.contents.kept.lock().unwrap().clone();
    assert_eq!(kept.len(), 3);
    assert!(kept[0].1.contains("Hello from the fake agent."));
    assert!(coordinator.logged("POST /byok/token 200"));

    let installation = InstallationId::new(&*id).unwrap();
    assert!(host.app.revoke(&tenant("a"), &installation).await.unwrap());
    let ended = tokio::time::timeout(Duration::from_secs(30), device.process.wait()).await;
    let mut last = String::new();
    while let Some(line) = device.lines.next_line().await.unwrap() {
        println!("device: {line}");
        last = line;
    }
    println!("{:#?}", coordinator.log.lock().unwrap());
    assert!(ended.unwrap().unwrap().success());
    assert!(last.contains(r#""reason":"device_revoked""#), "{last}");
}

/// The device does its work while no report after the claim arrives, and is killed. After its
/// restart it repeats the result and not the start.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Node and the client from the npm registry"]
async fn a_typescript_device_delivers_after_a_restart_what_it_finished_before() {
    let coordinator = Coordinator::start().await;
    let host = &coordinator.host;
    let state = state();
    let mut device = start(&coordinator, state.path(), &host.code("a").await);
    let paired = next(&mut device.lines, "paired").await;
    coordinator.lost.store(true, SeqCst);
    host.offer("a", "task", paired["deviceId"].as_str().unwrap())
        .await;
    // It sends a result only after it kept the result in its journal.
    let finished = async {
        while !coordinator.logged("task.complete lost") {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    let finished = tokio::time::timeout(Duration::from_secs(30), finished).await;
    finished.unwrap_or_else(|_| panic!("{:#?}", coordinator.log.lock().unwrap()));
    device.process.kill().await.unwrap();
    assert_eq!(host.phase("a", "task").await, Phase::Working);
    assert!(coordinator.logged("task.started lost"));

    coordinator.lost.store(false, SeqCst);
    let device = start(&coordinator, state.path(), "");
    coordinator.completed("task.1").await;
    let kept = host.contents.kept.lock().unwrap().clone();
    assert_eq!(kept.len(), 1);
    assert!(kept[0].1.contains("Hello from the fake agent."));
    assert!(!coordinator.logged("task.started arrived"));
    drop(device);
}

/// Longer than many retries of the device: it waits 50 ms before a retry and 10 ms between polls.
const WINDOW: Duration = Duration::from_secs(5);

/// Reads what the device says for this long. A full pipe would stop it.
async fn watch(device: &mut Session, time: Duration) {
    let read = async {
        while let Some(line) = device.lines.next_line().await.unwrap() {
            println!("device: {line}");
        }
        panic!("the device ended");
    };
    let _: Result<(), _> = tokio::time::timeout(time, read).await;
}

impl Coordinator {
    fn turn(
        &self,
        on: &'static str,
        network: Network,
        host: impl Future<Output = ()> + Send + 'static,
    ) {
        let host = Box::pin(host);
        *self.turns.lock().unwrap() = Some(Turn { on, network, host });
    }

    /// The Host cancels the run of this name.
    fn cancel(&self, run: &'static str) -> impl Future<Output = ()> + Send + 'static {
        let app = self.host.app.clone();
        async move {
            let (tenant, run, now) = (tenant("a"), run_id(run), Machine.now());
            let runs = &app.runs;
            runs.cancel(&tenant, &run, "user".into(), now)
                .await
                .unwrap();
        }
    }

    /// The Host has this command of the installation before the request of the device.
    fn apply(
        &self,
        task: &'static str,
        command: Step,
    ) -> impl Future<Output = ()> + Send + 'static {
        let app = self.host.app.clone();
        async move {
            let (tenant, task, now) = (tenant("a"), attempt(task), Machine.now());
            app.runs
                .report(&tenant, &task, command, None, now)
                .await
                .unwrap();
        }
    }

    /// Offers a run and lets the device work on it for [`WINDOW`].
    async fn offer_and_watch(&self, device: &mut Session, id: &str, run: &str) {
        self.host.offer("a", run, id).await;
        watch(device, WINDOW).await;
        let turn = self.turns.lock().unwrap().is_some();
        assert!(!turn, "{run}: the turn did not come");
    }

    /// The answers for the first attempt of this run, in order, without the unchecked progress.
    fn about(&self, run: &str) -> Vec<String> {
        let task = format!("{run}.1");
        let log = self.log.lock().unwrap();
        let answers = log.iter().filter_map(|line| {
            let (kind, rest) = line.split_once(' ')?;
            let outcome = rest.strip_prefix(&task)?.strip_prefix(' ')?;
            (kind != "task.progress").then(|| format!("{kind} {outcome}"))
        });
        answers.collect()
    }

    async fn attempt_phase(&self, task: &str) -> attempt::Phase {
        let state = self
            .host
            .app
            .runs
            .store()
            .load(&tenant("a"), &attempt(task))
            .await;
        state.unwrap().unwrap().value.phase().clone()
    }
}

/// What the Host answers to everything that the device sends about each run, restarts included.
/// `unanswered` is a lost answer, or in the last run the refused access of a revoked device.
const ANSWERS: [(&str, &[&str]); 8] = [
    (
        "ended",
        &[
            "task.claim accepted -",
            "task.started accepted -",
            "task.complete rejected state_conflict",
        ],
    ),
    (
        "reclaimed",
        &[
            "task.claim unanswered -",
            "task.claim rejected state_conflict",
            "task.decline accepted -",
        ],
    ),
    (
        "reclaimed-ended",
        &[
            "task.claim unanswered -",
            "task.claim rejected state_conflict",
            "task.decline rejected state_conflict",
        ],
    ),
    (
        "started",
        &[
            "task.claim accepted -",
            "task.started rejected state_conflict",
            "task.complete accepted -",
        ],
    ),
    (
        "unclaimed",
        &[
            "task.claim rejected state_conflict",
            "task.cancelled+executor accepted -",
        ],
    ),
    (
        "late",
        &[
            "task.claim accepted -",
            "task.started rejected state_conflict",
            "task.complete accepted -",
        ],
    ),
    ("away", &[]),
    (
        "revoked",
        &[
            "task.claim accepted -",
            "task.started accepted -",
            "task.complete unanswered -",
        ],
    ),
];

/// The cases of issue #72, in the order of its table. In each the Host answers as the kernel
/// decides, and the device is watched for [`WINDOW`] afterwards.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Node and the client from the npm registry"]
async fn a_typescript_device_takes_the_answers_of_the_kernel_as_final() {
    // No access token expires on the way, so only the cases refuse a request.
    let coordinator = Coordinator::start_with(600).await;
    let host = &coordinator.host;
    let state = state();
    let mut device = start(&coordinator, state.path(), &host.code("a").await);
    let paired = next(&mut device.lines, "paired").await;
    let id = paired["deviceId"].as_str().unwrap().to_owned();
    let installation = InstallationId::new(&*id).unwrap();
    let failed = Step::Settle {
        by: installation.clone(),
        executor: Some(Executor::new("pi").unwrap()),
        report: Report::Failed {
            reason: "other".into(),
            retryable: false,
        },
    };

    // 1. A second, different report after the end.
    let host_side = coordinator.apply("ended.1", failed.clone());
    coordinator.turn("task.complete", Network::Delivers, host_side);
    coordinator.offer_and_watch(&mut device, &id, "ended").await;

    // 2. The claim again and the start, after a cancellation or the end.
    let host_side = coordinator.cancel("reclaimed");
    coordinator.turn("task.claim", Network::LosesTheAnswer, host_side);
    coordinator
        .offer_and_watch(&mut device, &id, "reclaimed")
        .await;
    let host_side = coordinator.apply("reclaimed-ended.1", failed);
    coordinator.turn("task.claim", Network::LosesTheAnswer, host_side);
    coordinator
        .offer_and_watch(&mut device, &id, "reclaimed-ended")
        .await;
    let host_side = coordinator.cancel("started");
    coordinator.turn("task.started", Network::Delivers, host_side);
    coordinator
        .offer_and_watch(&mut device, &id, "started")
        .await;

    // 3. A cancellation of an ended attempt is a request of the product. The device hears nothing.
    let (runs, owner, ended) = (&host.app.runs, tenant("a"), run_id("ended"));
    let late = runs
        .cancel(&owner, &ended, "late".into(), Machine.now())
        .await;
    assert!(late.is_err(), "{late:?}");
    watch(&mut device, WINDOW).await;

    // 4 and 6. Cancelled before the claim: the attempt waits in `cancelling`, and the device, which
    // gets the cancellation while its claim is under way, answers with the executor.
    let cancel = coordinator.cancel("unclaimed");
    let host_side = async move {
        cancel.await;
        tokio::time::sleep(Duration::from_secs(2)).await;
    };
    coordinator.turn("task.claim", Network::Delivers, host_side);
    coordinator
        .offer_and_watch(&mut device, &id, "unclaimed")
        .await;
    let attempt::Phase::Settled { settlement } = coordinator.attempt_phase("unclaimed.1").await
    else {
        panic!("the device did not close the cancellation");
    };
    let confirmed = Settlement::Host {
        executor: None,
        reason: "user".into(),
        closed_by: Closing::Report(Report::Cancelled),
    };
    assert_eq!(settlement, confirmed);

    // 5. A report of work after a cancellation before the claim. This device starts only after an
    // accepted claim, so the network has to accept the claim in place of the Host.
    let cancel = Box::pin(coordinator.cancel("late"));
    let turns = coordinator.turns.clone();
    let then_cancel = async move {
        *turns.lock().unwrap() = Some(Turn {
            on: "task.started",
            network: Network::Delivers,
            host: cancel,
        });
    };
    coordinator.turn("task.claim", Network::Accepts, then_cancel);
    coordinator.offer_and_watch(&mut device, &id, "late").await;
    let attempt::Phase::Settled {
        settlement: Settlement::Host { closed_by, .. },
    } = coordinator.attempt_phase("late.1").await
    else {
        panic!("the report did not close the cancellation");
    };
    assert!(
        matches!(closed_by, Closing::Report(Report::Completed { .. })),
        "{closed_by:?}"
    );

    // 6. A device that was away gets only the cancellation, and says nothing.
    device.process.kill().await.unwrap();
    host.offer("a", "away", &id).await;
    coordinator.cancel("away").await;
    let mut device = start(&coordinator, state.path(), "");
    watch(&mut device, WINDOW).await;
    assert!(matches!(
        coordinator.attempt_phase("away.1").await,
        attempt::Phase::Cancelling { executor: None, .. }
    ));

    // The connection still works.
    host.offer("a", "after", &id).await;
    next(&mut device.lines, "completed").await;
    coordinator.completed("after.1").await;

    // 7. Revoked during a cancellation.
    let cancel = coordinator.cancel("revoked");
    let app = host.app.clone();
    let host_side = async move {
        cancel.await;
        assert!(app.revoke(&tenant("a"), &installation).await.unwrap());
    };
    coordinator.turn("task.complete", Network::Delivers, host_side);
    host.offer("a", "revoked", &id).await;
    let ended = tokio::time::timeout(Duration::from_secs(30), device.process.wait()).await;
    let mut last = String::new();
    while let Some(line) = device.lines.next_line().await.unwrap() {
        println!("device: {line}");
        last = line;
    }
    assert!(ended.unwrap().unwrap().success());
    assert!(last.contains(r#""reason":"device_revoked""#), "{last}");
    let attempt::Phase::Settled { settlement } = coordinator.attempt_phase("revoked.1").await
    else {
        panic!("the revocation did not close the cancellation");
    };
    let retired = Settlement::Host {
        executor: Some(Executor::new("pi").unwrap()),
        reason: "user".into(),
        closed_by: Closing::Retirement {
            cause: "device_revoked".into(),
        },
    };
    assert_eq!(settlement, retired);

    let measured = ANSWERS.map(|(run, _)| (run, coordinator.about(run)));
    let expected = ANSWERS.map(|(run, answers)| {
        (
            run,
            answers.iter().map(|&answer| answer.to_owned()).collect(),
        )
    });
    assert_eq!(measured, expected);
}
