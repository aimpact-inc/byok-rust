//! The device of this repository against this application, over a real socket on this machine.
#![allow(clippy::unwrap_used)]

mod support;

use async_trait::async_trait;
use byok_device::admission::TaskAdmission;
use byok_device::assertions::Assertions;
use byok_device::blobs::Upload as _;
use byok_device::connection::{HttpTransport, Introduction};
use byok_device::executions::{Executions, Unacknowledged};
use byok_device::gateway::{Definition, Listed};
use byok_device::home::DeviceRoot;
use byok_device::identity::{Identity, Secrets, Settings};
use byok_device::mailbox::{Answer, Connection, Halt, Incoming, Receiver};
use byok_device::providers::Providers;
use byok_device::runtimes::{Candidate, Runtimes};
use byok_device::tasks::{CAPABILITIES, TaskOutbox, Tasks};
use byok_device::toolsets::{Toolset, Toolsets};
use byok_device::workspaces::AgentWorkspaces;
use byok_kernel::{Executor, InstallationId};
use byok_platform::key_store::KeyStoreError;
use byok_runtime::testing::ScriptedRuntime;
use byok_runtime::{
    Control, ControlError, Descriptor, Found, Launch, OpenError, Runtime, Session, SessionRef,
    StillRunning, UserInput,
};
use byok_store::{SqliteJournal, SqliteMailbox, SqliteProfileStore};
use byok_wire::v9::common::{ClientVersion, ToolsetId};
use byok_wire::v9::conn::Inventory;
use byok_wire::v9::http::DeviceName;
use byok_wire::v9::{Envelope, List, MessageType};
use serde_json::value::RawValue;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use support::server::Coordinator;
use support::{AUDIENCE, PRODUCT, START, TOOLS, TOOLSET, offer_payload, submit_offer, tenant};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpStream;
use tokio::task::JoinHandle;

/// Stands in for the key store of the system.
#[derive(Default)]
struct Memory(Mutex<Option<Vec<u8>>>);

impl Secrets for Memory {
    fn read(&self, _: &str) -> Result<Option<Vec<u8>>, KeyStoreError> {
        Ok(self.0.lock().unwrap().clone())
    }

    fn write(&self, _: &str, secret: &[u8]) -> Result<(), KeyStoreError> {
        *self.0.lock().unwrap() = Some(secret.to_vec());
        Ok(())
    }

    fn delete(&self, _: &str) -> Result<(), KeyStoreError> {
        *self.0.lock().unwrap() = None;
        Ok(())
    }
}

/// The agent of every offer. It repeats its instruction. With a tool of the product, it calls that with the
/// instruction, and says the answer.
#[derive(Debug)]
struct Agent(ScriptedRuntime);

#[derive(Debug)]
struct Playing {
    control: Arc<dyn Control>,
    server: Option<String>,
}

#[async_trait]
impl Runtime for Agent {
    fn descriptor(&self) -> &Descriptor {
        self.0.descriptor()
    }

    async fn probe(&self, launch: Launch) -> Result<Found, OpenError> {
        self.0.probe(launch).await
    }

    async fn start(&self, launch: Launch) -> Result<Session, OpenError> {
        let mut servers = launch.mcp_servers.iter();
        let server = servers.find(|server| !server.name.starts_with("byokagent"));
        let server = server.map(|server| server.url.clone());
        let Session { control, events } = self.0.start(launch).await?;
        let control = Arc::new(Playing { control, server });
        Ok(Session { control, events })
    }
}

#[async_trait]
impl Control for Playing {
    fn session_ref(&self) -> SessionRef {
        self.control.session_ref()
    }

    async fn prompt(&self, mut input: UserInput) -> Result<(), ControlError> {
        if let Some(server) = &self.server {
            input.text = call(server, &input.text).await;
        }
        self.control.prompt(input).await
    }

    async fn steer(&self, input: UserInput) -> Result<(), ControlError> {
        self.control.steer(input).await
    }

    async fn interrupt(&self) -> Result<(), ControlError> {
        self.control.interrupt().await
    }

    async fn close(&self) -> Result<(), StillRunning> {
        self.control.close().await
    }
}

async fn call(server: &str, text: &str) -> String {
    let (address, path) = server
        .strip_prefix("http://")
        .unwrap()
        .split_once('/')
        .unwrap();
    let call = json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/call",
        "params": { "name": "repeat", "arguments": { "text": text } } });
    let call = call.to_string();
    let length = call.len();
    let request = format!(
        "POST /{path} HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\n\
         Content-Type: application/json\r\nContent-Length: {length}\r\n\r\n{call}"
    );
    let mut stream = TcpStream::connect(address).await.unwrap();
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut answer = String::new();
    stream.read_to_string(&mut answer).await.unwrap();
    let (_, body) = answer.split_once("\r\n\r\n").unwrap();
    let body: Value = serde_json::from_str(body).unwrap_or_else(|_| panic!("{answer}"));
    let said = body["result"]["content"][0]["text"].as_str();
    said.unwrap_or_else(|| panic!("{answer}")).to_owned()
}

fn pi() -> Candidate {
    Candidate {
        runtime: Arc::new(Agent(ScriptedRuntime::new(Descriptor {
            id: Executor::new("pi").unwrap(),
            mcp_servers: true,
            ..ScriptedRuntime::plain().descriptor().clone()
        }))),
        executable: None,
    }
}

/// What the program of the product knows of its tools.
fn toolsets(identity: &Arc<Identity>) -> Toolsets {
    let repeat = Definition {
        name: "repeat".into(),
        description: "Repeats its input.".into(),
        input_schema: RawValue::from_string(r#"{"type":"object"}"#.into()).unwrap(),
        only_reads: true,
        is_harmless: true,
    };
    let toolset = Toolset {
        id: ToolsetId::new(TOOLSET).unwrap(),
        listed: Listed::new("example", vec![repeat]),
        audience: AUDIENCE.into(),
        path: TOOLS.into(),
    };
    let assertions = Assertions::new(identity.clone(), [AUDIENCE.to_owned()]).unwrap();
    Toolsets::new(assertions, vec![toolset]).unwrap()
}

/// The receiver of a device, and what the Host answered it.
struct Watched {
    tasks: Tasks,
    answers: Mutex<Vec<(MessageType, Answer)>>,
}

#[async_trait]
impl Receiver for Watched {
    async fn take(&self, incoming: Incoming) -> Result<(), Unacknowledged> {
        self.tasks.take(incoming).await
    }

    fn answered(&self, message: &Envelope, answer: Answer) {
        let named = (message.message_type(), answer);
        self.answers.lock().unwrap().push(named);
        self.tasks.answered(message, answer);
    }
}

/// Works until the Host ends it.
async fn run(
    identity: &Arc<Identity>,
    root: DeviceRoot,
    place: &Path,
) -> (String, String, Arc<Watched>, JoinHandle<Halt>) {
    let capabilities = CAPABILITIES.map(str::to_owned).to_vec();
    let introduction = Introduction {
        capabilities: List::new(capabilities).unwrap(),
        client_version: Some(ClientVersion::new("1.2.3").unwrap()),
        harnesses: Inventory::new(vec![]).unwrap(),
        runtime_unavailable: None,
        configured_toolsets: None,
    };
    let transport = HttpTransport::new(identity.clone(), introduction).unwrap();
    let file = transport.mailbox_file();
    let store = SqliteMailbox::open(&place.join(&file)).unwrap();
    let (post, connection) = Connection::open(Arc::new(store)).await.unwrap();
    let store = SqliteProfileStore::open(&place.join(transport.profiles_file())).unwrap();
    let profiles = Arc::new(transport.profiles(Arc::new(store)));
    let outbox = Arc::new(TaskOutbox::new(
        post,
        transport.speaker(),
        Some(Arc::new(transport.blobs())),
        profiles,
    ));
    let providers = Providers::open(&root, Box::<Memory>::default()).unwrap();
    let runtimes = Runtimes::new(vec![pi()], Arc::new(providers));
    let admission = TaskAdmission::new(
        runtimes,
        BTreeMap::new(),
        false,
        Arc::new(transport.blobs()),
        outbox.clone(),
    );
    let admission = admission.with_toolsets(toolsets(identity));
    let homes = root.recover().await;
    let workspaces = Arc::new(AgentWorkspaces::new(&homes, Arc::new(admission)));
    let journal = SqliteJournal::open(&place.join(transport.journal_file())).unwrap();
    let executions = Executions::open(homes, Arc::new(journal), workspaces, outbox.clone());
    let receiver = Arc::new(Watched {
        tasks: Tasks::new(executions.await.unwrap(), outbox),
        answers: Mutex::default(),
    });
    let blobs = transport.blobs();
    let stored = blobs.upload(b"[1]".to_vec(), "application/json");
    assert_eq!(stored.await.unwrap().size.get(), 3);
    let id = identity.installation().unwrap().device_id;
    let watched = receiver.clone();
    let running = tokio::spawn(async move { connection.run(&transport, receiver).await });
    (id.as_str().to_owned(), file, watched, running)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_device_pairs_renews_works_and_stops_when_it_is_revoked() {
    let coordinator = Coordinator::start().await;
    let host = &coordinator.host;
    let place = tempfile::tempdir().unwrap();
    // The system may name its temporary directory through a link.
    let place = place.path().canonicalize().unwrap();
    let settings = Settings {
        server_url: coordinator.server.clone(),
        product_id: PRODUCT.to_owned(),
        device_name: DeviceName::new("device").unwrap(),
    };
    let secrets = Box::<Memory>::default();
    let root = DeviceRoot::open(&place.join("root")).unwrap();
    let identity = Arc::new(Identity::open(&root, settings, secrets).unwrap());

    let mut files = Vec::new();
    // The second pairing starts with a cursor of its own.
    for round in ["old", "new"] {
        identity.pair(&host.code("a").await).await.unwrap();
        let work = DeviceRoot::open(&place.join(round)).unwrap();
        let (id, file, worker, running) = run(&identity, work, &place).await;
        files.push(file);
        // The second task arrives after the first access token expired.
        for task in ["first", "second"] {
            let run = format!("{round}-{task}");
            if task == "first" {
                host.offer("a", &run, &id).await;
            } else {
                // Its instruction lies beside the messages.
                let text = "Say hello, at length.";
                let owner = tenant("a");
                let blob = host.app.runs.put(&owner, text.as_bytes(), START);
                let blob = blob.await.unwrap().to_string();
                let mut offer = offer_payload("agent");
                offer["requiredToolsets"] = json!([TOOLSET]);
                offer["agentMemory"] = json!("none");
                offer["instruction"] = json!({ "blobRef": {
                    "blobId": blob,
                    "contentHash": blob,
                    "size": text.len(),
                    "contentType": "text/plain",
                } });
                let submitted = submit_offer(&host.app, "a", &run, &id, &offer);
                submitted.await.unwrap();
            }
            coordinator.completed(&format!("{run}.1")).await;
            tokio::time::sleep(Duration::from_millis(2_500)).await;
        }
        // The tool of the Host has seen the instruction, and knows who asked.
        let said = host.contents.kept.lock().unwrap().last().unwrap().1.clone();
        let said: Value = serde_json::from_str(&said).unwrap();
        let expected = format!(
            r#"a agent {round}-second {round}-second.1: {{"text":"Say hello, at length."}}"#
        );
        assert_eq!(said["summary"], expected);
        let mut answers = worker.answers.lock().unwrap().clone();
        // How many messages the progress takes depends on the time.
        answers.dedup();
        let task = [
            MessageType::TaskClaim,
            MessageType::TaskStarted,
            MessageType::TaskProgress,
            MessageType::TaskComplete,
        ];
        let accepted = task.map(|kind| (kind, Answer::Accepted));
        assert_eq!(answers, accepted.repeat(2));

        let installation = InstallationId::new(&*id).unwrap();
        assert!(host.app.revoke(&tenant("a"), &installation).await.unwrap());
        let halt = tokio::time::timeout(Duration::from_secs(20), running).await;
        assert_eq!(halt.unwrap().unwrap(), Halt::Revoked);
    }
    assert_ne!(files[0], files[1]);
    assert!(coordinator.logged("POST /byok/token 200"));
}
