//! The published TypeScript device against this application, over a real socket on this machine.
#![allow(clippy::unwrap_used)]

mod support;

use async_trait::async_trait;
use byok_host::http::{App, Environment, Failure, Settings};
use byok_kernel::{InstallationId, TenantId};
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use serde_json::Value;
use std::convert::Infallible;
use std::process::Stdio;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use support::{Host, tenant};
use tokio::io::{AsyncBufReadExt as _, BufReader, Lines};
use tokio::net::TcpListener;
use tokio::process::{ChildStdout, Command};

/// The clock of this machine. A wait is a short sleep, the simplest hint that is allowed.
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

    async fn wait(&self, _: &TenantId, _: &InstallationId, at_most: u64) {
        tokio::time::sleep(Duration::from_millis(at_most.min(50))).await;
    }

    fn failed(&self, failure: &Failure) {
        panic!("internal error: {failure}");
    }
}

/// Counts the answers of each path and status.
type Log = Arc<Mutex<Vec<String>>>;

async fn serve(listener: TcpListener, app: App, log: Log) {
    loop {
        let (stream, _) = listener.accept().await.unwrap();
        let (app, log) = (app.clone(), log.clone());
        let service = service_fn(move |request: http::Request<hyper::body::Incoming>| {
            let (app, log) = (app.clone(), log.clone());
            async move {
                let line = format!("{} {}", request.method(), request.uri().path());
                let answer = app.handle(request).await;
                let line = format!("{line} {}", answer.status().as_u16());
                log.lock().unwrap().push(line);
                Ok::<_, Infallible>(answer)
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

/// `tests/ts/run.sh` installs the client and runs this.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Node and the client from the npm registry"]
async fn a_typescript_device_pairs_renews_works_and_stops_when_it_is_revoked() {
    let settings = Settings {
        access_token_seconds: 2,
        hold_ms: 1_000,
    };
    let clock = Host::new().clock;
    let host = Host::with(Arc::new(Machine), clock, settings);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let server = format!("http://{}", listener.local_addr().unwrap());
    let log = Log::default();
    tokio::spawn(serve(listener, host.app.clone(), log.clone()));

    // The client has a socket below its scratch folder, and the path of a socket is short.
    let state = tempfile::tempdir_in("/tmp").unwrap();
    let mut device = Command::new("node")
        .arg(std::env::var_os("BYOK_TS_DEVICE").unwrap())
        .env_clear()
        .env("PATH", std::env::var_os("PATH").unwrap())
        .env("HOME", state.path())
        .env("TMPDIR", state.path())
        .env("BYOK_SERVER", server)
        .env("BYOK_CODE", host.code("a").await)
        .env("BYOK_STATE", state.path().canonicalize().unwrap())
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut lines = BufReader::new(device.stdout.take().unwrap()).lines();
    let paired = next(&mut lines, "paired").await;
    let id = paired["deviceId"].as_str().unwrap().to_owned();

    // The second task arrives after the first access token expired.
    for task in ["task-1", "task-2"] {
        host.offer("a", task, &id).await;
        next(&mut lines, "completed").await;
        let outcome = async {
            loop {
                if let Some(outcome) = host.outcome("a", task).await {
                    return outcome;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        };
        let outcome = tokio::time::timeout(Duration::from_secs(20), outcome).await;
        assert!(outcome.unwrap().starts_with("Completed"));
        tokio::time::sleep(Duration::from_secs(3)).await;
    }
    let kept = host.contents.kept.lock().unwrap().clone();
    assert_eq!(kept.len(), 2);
    assert!(kept[0].1.contains("Hello from the fake agent."));
    let renewals = |log: &Log| {
        let log = log.lock().unwrap();
        log.iter()
            .filter(|line| *line == "POST /byok/token 200")
            .count()
    };
    assert!(renewals(&log) >= 1);

    let installation = InstallationId::new(&*id).unwrap();
    assert!(host.app.revoke(&tenant("a"), &installation).await.unwrap());
    let ended = tokio::time::timeout(Duration::from_secs(30), device.wait()).await;
    let mut last = String::new();
    while let Some(line) = lines.next_line().await.unwrap() {
        println!("device: {line}");
        last = line;
    }
    println!("{:#?}", log.lock().unwrap());
    assert!(ended.unwrap().unwrap().success());
    assert!(last.contains(r#""reason":"device_revoked""#), "{last}");
}
