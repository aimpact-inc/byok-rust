//! The published TypeScript server. `tests/ts/run.sh` installs it and starts this test.

use crate::connection::transport;
use crate::device::{Device, Nothing, until_stopped};
use byok_device::admission::TaskAdmission;
use byok_device::blobs::{Download as _, Upload as _};
use byok_device::connection::{HttpTransport, Introduction};
use byok_device::executions::Executions;
use byok_device::home::DeviceRoot;
use byok_device::http::{Ask, Client, Request};
use byok_device::identity::{Identity, IdentityError};
use byok_device::mailbox::{Connection, Transport as _};
use byok_device::providers::Providers;
use byok_device::runtimes::{Candidate, Runtimes};
use byok_device::tasks::{CAPABILITIES, TaskOutbox, Tasks};
use byok_device::workspaces::AgentWorkspaces;
use byok_kernel::Executor;
use byok_runtime::testing::ScriptedRuntime;
use byok_runtime::{Descriptor, Runtime as _};
use byok_store::{SqliteJournal, SqliteMailbox, SqliteProfileStore};
use byok_wire::v9::common::ClientVersion;
use byok_wire::v9::{Count, List, MessageType, Payload};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Lines, Write};
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::time::sleep;

/// `server.mjs` answers each line with one line of JSON.
struct Server {
    process: Child,
    input: ChildStdin,
    output: Lines<BufReader<ChildStdout>>,
}

impl Server {
    fn start() -> Self {
        let script = std::env::var_os("BYOK_TS_SERVER").expect("run tests/ts/run.sh");
        let mut process = Command::new("node")
            .arg(script)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let input = process.stdin.take().unwrap();
        let output = BufReader::new(process.stdout.take().unwrap()).lines();
        Self {
            process,
            input,
            output,
        }
    }

    fn ask(&mut self, line: &str) -> Value {
        writeln!(self.input, "{line}").unwrap();
        serde_json::from_str(&self.output.next().unwrap().unwrap()).unwrap()
    }

    fn text(&mut self, line: &str) -> String {
        self.ask(line).as_str().unwrap().to_owned()
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.process.kill();
        let _ = self.process.wait();
    }
}

#[tokio::test]
#[ignore = "needs Node: run tests/ts/run.sh"]
async fn the_typescript_server_agrees() {
    let mut server = Server::start();
    let url = server.text("url");
    let device = Device::new();
    let identity = device.open(&url);
    let id = |identity: &Identity| {
        let installation = identity.installation().unwrap();
        serde_json::json!([installation.device_id.as_str()])
    };

    identity.pair(&server.text("code")).await.unwrap();
    assert_accepted(&url, &identity).await;
    assert_eq!(server.ask("devices"), id(&identity));
    let rejected = identity.pair("unknown").await;
    assert!(matches!(rejected, Err(IdentityError::CodeRejected)));

    identity.reject_token(&identity.access_token().await.unwrap());
    assert_accepted(&url, &identity).await;
    drop(identity);

    // The process dies between the registration and the write of the answer.
    let mut process = device.pair_elsewhere(&url, &server.text("code"), Some(2));
    until_stopped(&mut process);
    process.kill().unwrap();
    process.wait().unwrap();
    let registered = server.ask("devices");
    let identity = device.open(&url);
    assert_ne!(registered, id(&identity));
    let unfinished = identity.access_token().await;
    assert!(matches!(unfinished, Err(IdentityError::PairingUnfinished)));
    identity.resume().await.unwrap().unwrap();
    assert_eq!(registered, id(&identity));
    assert_accepted(&url, &identity).await;

    let revoked = identity.installation().unwrap();
    server.ask(&format!("revoke {}", revoked.device_id.as_str()));
    identity.reject_token(&identity.access_token().await.unwrap());
    let refused = identity.access_token().await;
    assert!(matches!(refused, Err(IdentityError::Revoked)));

    // The server knows no device of this machine now, so the first request meets its fence.
    identity.pair(&server.text("code")).await.unwrap();
    assert_eq!(server.ask("devices"), id(&identity));
    assert_accepted(&url, &identity).await;

    let identity = Arc::new(identity);
    let greeted = transport(&identity).connect(Count::new(0).unwrap()).await;
    assert_eq!(greeted, Ok(()));
}

#[tokio::test]
#[ignore = "needs Node: run tests/ts/run.sh"]
async fn the_typescript_server_gives_a_task_and_takes_its_result() {
    let mut server = Server::start();
    let device = Device::new();
    let identity = Arc::new(device.open(&server.text("url")));
    identity.pair(&server.text("code")).await.unwrap();

    let inventory = json!({
        "protocolVersions": [9],
        "deviceId": "",
        "productId": "",
        "capabilities": CAPABILITIES,
        "harnesses": [{
            "id": "pi",
            "capabilities": {
                "steer": false, "resume": false,
                "selectionModes": ["device-default"], "effort": false,
            },
        }],
    });
    let hello = Payload::decode(MessageType::ConnHello, &inventory.to_string()).unwrap();
    let Payload::ConnHello(hello) = hello else {
        unreachable!()
    };
    let introduction = Introduction {
        capabilities: List::new(hello.capabilities.to_vec()).unwrap(),
        client_version: Some(ClientVersion::new("1.2.3").unwrap()),
        harnesses: hello.harnesses.clone(),
        runtime_unavailable: None,
        configured_toolsets: None,
    };
    let transport = HttpTransport::new(identity.clone(), introduction).unwrap();
    let blobs = transport.blobs();
    let place = tempfile::tempdir().unwrap();
    let place = place.path().canonicalize().unwrap();
    let store = SqliteMailbox::open(&place.join("mailbox")).unwrap();
    let (post, connection) = Connection::open(Arc::new(store)).await.unwrap();
    let store = SqliteProfileStore::open(&place.join("profiles")).unwrap();
    let profiles = Arc::new(transport.profiles(Arc::new(store)));
    let outbox = Arc::new(TaskOutbox::new(
        post,
        transport.speaker(),
        Some(Arc::new(transport.blobs())),
        profiles,
    ));
    let root = DeviceRoot::open(&place.join("root")).unwrap();
    let providers = Arc::new(Providers::open(&root, Box::new(Nothing)).unwrap());
    let pi = Candidate {
        runtime: Arc::new(ScriptedRuntime::new(Descriptor {
            id: Executor::new("pi").unwrap(),
            instructions: true,
            ..ScriptedRuntime::plain().descriptor().clone()
        })),
        executable: None,
    };
    let runtimes = Runtimes::new(vec![pi], providers);
    let admission = TaskAdmission::new(
        runtimes,
        BTreeMap::new(),
        false,
        Arc::new(transport.blobs()),
        outbox.clone(),
    );
    let homes = root.recover().await;
    let workspaces = Arc::new(AgentWorkspaces::new(&homes, Arc::new(admission)));
    let journal = Arc::new(SqliteJournal::open(&place.join("journal")).unwrap());
    let executions = Executions::open(homes, journal, workspaces, outbox.clone());
    let tasks = Arc::new(Tasks::new(executions.await.unwrap(), outbox));
    let running = tokio::spawn(async move { connection.run(&transport, tasks).await });
    while server.ask("harnesses") != json!(["pi"]) {
        sleep(Duration::from_millis(50)).await;
    }

    let stored = blobs.upload(b"[1]".to_vec(), "application/json").await;
    let read = blobs.fetch(&stored.unwrap(), 3).await;
    assert_eq!(read.unwrap(), b"[1]");

    let id = identity.installation().unwrap().device_id;
    let started = Instant::now();
    let hash = server.text(&format!("project {}", id.as_str()));
    while server.text(&format!("projected {}", id.as_str())) != "applied" {
        assert!(started.elapsed() < Duration::from_secs(30), "no answer");
        sleep(Duration::from_millis(50)).await;
    }
    server.ask(&format!("submit {}", id.as_str()));
    let ended = loop {
        let ended = server.ask("ended");
        if !ended[0].is_null() {
            break ended;
        }
        assert!(started.elapsed() < Duration::from_secs(30), "no result");
        sleep(Duration::from_millis(50)).await;
    };
    running.abort();
    assert_eq!(ended[0]["type"], "task.complete", "{ended}");
    assert_eq!(ended[0]["payload"]["summary"], "hello");
    let ran_with = json!({ "profileRevision": "1", "projectionHash": hash });
    assert_eq!(ended[0]["payload"]["agentHomeProjection"], ran_with);
    let shown = ended[1].to_string();
    assert!(shown.contains("hello"), "{shown}");
}

async fn assert_accepted(url: &str, identity: &Identity) {
    let token = identity.access_token().await.unwrap();
    let request = Request {
        path: "/byok/messages",
        token: Some(&token),
        ask: Ask::Post(r#"{"messages":[]}"#),
        deadline: Duration::from_secs(15),
        idempotency_key: None,
        max_answer_bytes: 1000,
    };
    let answer = Client::new(url).unwrap().send(&request).await;
    assert_eq!(answer.unwrap().status, 200);
}
