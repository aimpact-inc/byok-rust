//! The published TypeScript device against this application, over a real socket on this machine.
#![allow(clippy::unwrap_used)]

mod support;

use async_trait::async_trait;
use byok_host::http::{App, Environment, Failure, Settings};
use byok_kernel::attempt::{self, Closing, Command as Step, Report, Settlement};
use byok_kernel::run::Phase;
use byok_kernel::{Executor, InstallationId};
use http_body::Body as _;
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use serde_json::{Value, json};
use std::convert::Infallible;
use std::future::poll_fn;
use std::path::Path;
use std::pin::Pin;
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use support::{Host, attempt, run_id, tenant};
use tempfile::TempDir;
use tokio::io::{AsyncBufReadExt as _, BufReader, Lines};
use tokio::net::TcpListener;
use tokio::process::{Child, ChildStdout, Command};

/// The clock of this machine. A message comes in time only because the store tells of it.
struct Machine;

#[async_trait]
impl Environment for Machine {
    fn now(&self) -> u64 {
        let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
        now.as_millis().try_into().unwrap()
    }

    fn fill_random(&self, bytes: &mut [u8]) {
        getrandom::fill(bytes).unwrap();
    }

    async fn sleep(&self, at_most: u64) {
        tokio::time::sleep(Duration::from_millis(at_most)).await;
    }

    fn failed(&self, failure: &Failure) {
        panic!("internal error: {failure}");
    }
}

/// The path and the status of every answer, what became of each report after a claim, and the
/// answer for each message about a task: `<type> <task> <outcome> <reason>`.
type Log = Arc<Mutex<Vec<String>>>;

/// What the network does with the reports that follow a claim.
type Lost = Arc<AtomicBool>;

/// What the Host and the network do with the next request that carries a message of this type.
struct Turn {
    on: &'static str,
    network: Network,
    host: Pin<Box<dyn Future<Output = ()> + Send>>,
}

enum Network {
    /// The Host acts first and then reads the request.
    Delivers,
    /// The Host reads the request, acts, and its answer gets lost.
    LosesTheAnswer,
    /// The Host acts but never sees the request, and the device is told that all is accepted.
    Accepts,
}

type Turns = Arc<Mutex<Option<Turn>>>;

fn answered(status: http::StatusCode, body: String) -> http::Response<String> {
    let mut answer = http::Response::new(body);
    *answer.status_mut() = status;
    answer
}

async fn handle(app: &App, request: http::Request<String>) -> http::Response<String> {
    let (parts, body) = app.handle(request).await.into_parts();
    let body = String::from_utf8(body.into_bytes().to_vec()).unwrap();
    http::Response::from_parts(parts, body)
}

async fn text(mut body: Incoming) -> String {
    let mut text = Vec::new();
    while let Some(frame) = poll_fn(|context| Pin::new(&mut body).poll_frame(context)).await {
        if let Ok(data) = frame.unwrap().into_data() {
            text.extend_from_slice(&data);
        }
    }
    String::from_utf8(text).unwrap()
}

async fn serve(listener: TcpListener, app: App, log: Log, lost: Lost, turns: Turns) {
    loop {
        let (stream, _) = listener.accept().await.unwrap();
        let (app, log, lost, turns) = (app.clone(), log.clone(), lost.clone(), turns.clone());
        let service = service_fn(move |request: http::Request<Incoming>| {
            let (app, log, lost, turns) = (app.clone(), log.clone(), lost.clone(), turns.clone());
            async move {
                let line = format!("{} {}", request.method(), request.uri().path());
                let (parts, body) = request.into_parts();
                let body = text(body).await;
                let mut follows = vec!["task.started", "task.progress", "task.complete"];
                follows.retain(|kind| body.contains(kind));
                let lost = lost.load(SeqCst) && !follows.is_empty();
                let fate = if lost { "lost" } else { "arrived" };
                let reports = follows.iter().map(|kind| format!("{kind} {fate}"));
                log.lock().unwrap().extend(reports);
                let unavailable = http::StatusCode::SERVICE_UNAVAILABLE;
                if lost {
                    return Ok::<_, Infallible>(answered(unavailable, String::new()));
                }
                let batch: Value = serde_json::from_str(&body).unwrap_or_default();
                let sent = batch["messages"].as_array().cloned().unwrap_or_default();
                let turn = turns
                    .lock()
                    .unwrap()
                    .take_if(|turn| sent.iter().any(|message| message["type"] == turn.on));
                let request = http::Request::from_parts(parts, body);
                let answer = match turn {
                    None => handle(&app, request).await,
                    Some(Turn { network, host, .. }) => match network {
                        Network::Delivers => {
                            host.await;
                            handle(&app, request).await
                        }
                        Network::LosesTheAnswer => {
                            handle(&app, request).await;
                            host.await;
                            answered(unavailable, String::new())
                        }
                        Network::Accepts => {
                            host.await;
                            let outcomes: Vec<Value> = sent
                                .iter()
                                .map(|message| json!({"id": message["id"], "outcome": "accepted"}))
                                .collect();
                            let body = json!({
                                "accepted": outcomes.len(),
                                "rejected": 0,
                                "outcomes": outcomes,
                            });
                            answered(http::StatusCode::OK, body.to_string())
                        }
                    },
                };
                let answers: Value = serde_json::from_str(answer.body()).unwrap_or_default();
                for message in &sent {
                    let Some(task) = message["task_id"].as_str() else {
                        continue;
                    };
                    let mut kind = message["type"].as_str().unwrap_or_default().to_owned();
                    if kind == "task.cancelled" && message["payload"]["executor"].is_object() {
                        kind.push_str("+executor");
                    }
                    let outcomes = answers["outcomes"].as_array();
                    let outcome = outcomes
                        .into_iter()
                        .flatten()
                        .find(|outcome| outcome["id"] == message["id"]);
                    let outcome = outcome.map_or_else(
                        || "unanswered -".to_owned(),
                        |outcome| {
                            let reason = outcome["reason"].as_str().unwrap_or("-");
                            format!("{} {reason}", outcome["outcome"].as_str().unwrap())
                        },
                    );
                    log.lock().unwrap().push(format!("{kind} {task} {outcome}"));
                }
                log.lock()
                    .unwrap()
                    .push(format!("{line} {}", answer.status().as_u16()));
                Ok(answer)
            }
        });
        tokio::spawn(
            hyper::server::conn::http1::Builder::new()
                .serve_connection(TokioIo::new(stream), service),
        );
    }
}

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

struct Coordinator {
    host: Host,
    server: String,
    log: Log,
    lost: Lost,
    turns: Turns,
}

impl Coordinator {
    async fn start(access_token_seconds: u32) -> Self {
        let settings = Settings {
            access_token_seconds,
            hold_ms: 1_000,
        };
        let clock = Host::new().clock;
        let host = Host::with(Arc::new(Machine), clock, settings);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let server = format!("http://{}", listener.local_addr().unwrap());
        let (log, lost, turns) = (Log::default(), Lost::default(), Turns::default());
        let app = host.app.clone();
        tokio::spawn(serve(
            listener,
            app,
            log.clone(),
            lost.clone(),
            turns.clone(),
        ));
        Self {
            host,
            server,
            log,
            lost,
            turns,
        }
    }

    /// Starts the device over this state. Without a code it is already paired.
    fn device(&self, state: &Path, code: &str) -> Session {
        let mut process = Command::new("node")
            .arg(std::env::var_os("BYOK_TS_DEVICE").unwrap())
            .env_clear()
            .env("PATH", std::env::var_os("PATH").unwrap())
            .env("HOME", state)
            .env("TMPDIR", state)
            .env("BYOK_SERVER", &self.server)
            .env("BYOK_CODE", code)
            .env("BYOK_STATE", state.canonicalize().unwrap())
            .stdout(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let lines = BufReader::new(process.stdout.take().unwrap()).lines();
        Session { process, lines }
    }

    fn logged(&self, line: &str) -> bool {
        self.log.lock().unwrap().iter().any(|entry| entry == line)
    }

    async fn completed(&self, attempt: &str) {
        let outcome = async {
            loop {
                if let Some(outcome) = self.host.outcome("a", attempt).await {
                    return outcome;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        };
        let outcome = tokio::time::timeout(Duration::from_secs(20), outcome).await;
        let outcome = outcome.unwrap_or_else(|_| panic!("{:#?}", self.log.lock().unwrap()));
        assert!(outcome.starts_with("Completed"), "{outcome}");
    }
}

/// The client has a socket below its scratch folder, and the path of a socket is short.
fn state() -> TempDir {
    tempfile::tempdir_in("/tmp").unwrap()
}

/// `tests/ts/run.sh` installs the client and runs this file.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Node and the client from the npm registry"]
async fn a_typescript_device_pairs_renews_works_and_stops_when_it_is_revoked() {
    let coordinator = Coordinator::start(2).await;
    let host = &coordinator.host;
    let state = state();
    let mut device = coordinator.device(state.path(), &host.code("a").await);
    let paired = next(&mut device.lines, "paired").await;
    let id = paired["deviceId"].as_str().unwrap().to_owned();

    // The second task arrives after the first access token expired.
    for run in ["first", "second"] {
        host.offer("a", run, &id).await;
        next(&mut device.lines, "completed").await;
        coordinator.completed(&format!("{run}.1")).await;
        tokio::time::sleep(Duration::from_secs(3)).await;
    }
    let kept = host.contents.kept.lock().unwrap().clone();
    assert_eq!(kept.len(), 2);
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
    let coordinator = Coordinator::start(2).await;
    let host = &coordinator.host;
    let state = state();
    let mut device = coordinator.device(state.path(), &host.code("a").await);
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
    let device = coordinator.device(state.path(), "");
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
            let runs = app.runs();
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
            app.runs()
                .report(&tenant, &task, command, now)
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
        let state = self.host.app.store.load(&tenant("a"), &attempt(task)).await;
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
    let coordinator = Coordinator::start(600).await;
    let host = &coordinator.host;
    let state = state();
    let mut device = coordinator.device(state.path(), &host.code("a").await);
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
    let (runs, owner, ended) = (host.app.runs(), tenant("a"), run_id("ended"));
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
    let mut device = coordinator.device(state.path(), "");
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
