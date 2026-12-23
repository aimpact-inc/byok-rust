//! The published TypeScript device against this application, over a real socket on this machine.
#![allow(clippy::unwrap_used)]

mod support;

use async_trait::async_trait;
use byok_host::http::{Answer, App, Environment, Failure, Settings};
use byok_kernel::InstallationId;
use byok_kernel::run::{Phase, Retry};
use byok_store::blobs::{BlobId, put};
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
use support::{Host, offer_payload, submit_offer, tenant};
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

/// The path and the status of every answer, and what became of each report after a claim.
type Log = Arc<Mutex<Vec<String>>>;

/// What the network does with the reports that follow a claim.
type Lost = Arc<AtomicBool>;

async fn text(mut body: Incoming) -> String {
    let mut text = Vec::new();
    while let Some(frame) = poll_fn(|context| Pin::new(&mut body).poll_frame(context)).await {
        if let Ok(data) = frame.unwrap().into_data() {
            text.extend_from_slice(&data);
        }
    }
    String::from_utf8(text).unwrap()
}

async fn serve(listener: TcpListener, app: App, log: Log, lost: Lost) {
    loop {
        let (stream, _) = listener.accept().await.unwrap();
        let (app, log, lost) = (app.clone(), log.clone(), lost.clone());
        let service = service_fn(move |request: http::Request<Incoming>| {
            let (app, log, lost) = (app.clone(), log.clone(), lost.clone());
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
                if lost {
                    let mut answer = http::Response::new(Answer::default());
                    *answer.status_mut() = http::StatusCode::SERVICE_UNAVAILABLE;
                    return Ok::<_, Infallible>(answer);
                }
                let answer = app.handle(http::Request::from_parts(parts, body)).await;
                let line = format!("{line} {}", answer.status().as_u16());
                log.lock().unwrap().push(line);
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
}

impl Coordinator {
    async fn start() -> Self {
        let settings = Settings {
            access_token_seconds: 2,
            hold_ms: 1_000,
        };
        let clock = Host::new().clock;
        let host = Host::with(Arc::new(Machine), clock, settings);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let server = format!("http://{}", listener.local_addr().unwrap());
        let (log, lost) = (Log::default(), Lost::default());
        tokio::spawn(serve(listener, host.app.clone(), log.clone(), lost.clone()));
        Self {
            host,
            server,
            log,
            lost,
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
    let coordinator = Coordinator::start().await;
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
    // This instruction is a blob. The agent gives it back, which the client makes another blob of.
    let long = "Say hello. ".repeat(60_000);
    let blobs = &*host.app.blobs;
    let blob = put(blobs, &tenant("a"), long.as_bytes()).await.unwrap();
    let mut payload = offer_payload("agent");
    payload["instruction"] = json!({ "blobRef": {
        "blobId": blob.to_string(),
        "contentHash": blob.to_string(),
        "size": long.len(),
        "contentType": "text/plain",
    } });
    submit_offer(&host.app, "a", "long", &id, &payload, Retry::default())
        .await
        .unwrap();
    next(&mut device.lines, "completed").await;
    coordinator.completed("long.1").await;
    let echo = BlobId::of(json!(long).to_string().as_bytes());
    let echo = blobs.size(&tenant("a"), echo).await.unwrap();
    assert_eq!(echo, Some(long.len() as u64 + 2));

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
