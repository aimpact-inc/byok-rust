//! The published TypeScript device against this application, over a real socket on this machine.
#![allow(clippy::unwrap_used)]

mod support;

use byok_kernel::InstallationId;
use byok_kernel::run::Phase;
use byok_store::blobs::{BlobId, put};
use byok_wire::v9::lifecycle::Artifact;
use serde_json::{Value, json};
use std::path::Path;
use std::process::Stdio;
use std::sync::atomic::Ordering::SeqCst;
use std::time::Duration;
use support::server::Coordinator;
use support::{offer_payload, run_id, submit_offer, tenant};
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
    let blob = put(blobs, &tenant("a"), long.as_bytes()).await.unwrap();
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
