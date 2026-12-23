//! The device of this repository against this application, over a real socket on this machine.
#![allow(clippy::unwrap_used)]

mod support;

use async_trait::async_trait;
use byok_device::connection::{HttpTransport, Introduction};
use byok_device::executions::Unacknowledged;
use byok_device::home::DeviceRoot;
use byok_device::identity::{Identity, Secrets, Settings};
use byok_device::mailbox::{Answer, Connection, Halt, Incoming, Post, Receiver};
use byok_kernel::InstallationId;
use byok_platform::key_store::KeyStoreError;
use byok_store::SqliteMailbox;
use byok_wire::v9::conn::Inventory;
use byok_wire::v9::http::DeviceName;
use byok_wire::v9::{Envelope, List, MessageType};
use serde_json::json;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use support::server::Coordinator;
use support::{PRODUCT, message, tenant};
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

/// Finishes every task at once.
struct Worker {
    device: String,
    post: Mutex<Option<Post>>,
    answers: Mutex<Vec<(MessageType, Answer)>>,
}

#[async_trait]
impl Receiver for Worker {
    async fn take(&self, incoming: Incoming) -> Result<(), Unacknowledged> {
        let Incoming::Message { envelope, .. } = incoming else {
            panic!("{incoming:?}")
        };
        assert_eq!(envelope.message_type(), MessageType::TaskOffer);
        let task = envelope.task_id().unwrap();
        let first = envelope.seq().unwrap() as u8 * 10;
        let complete = json!({ "summary": "done", "sessionRef": "session-1" });
        for (number, kind, payload) in [
            (first, "task.claim", json!({ "deviceId": self.device })),
            (first + 1, "task.started", json!({})),
            (first + 2, "task.complete", complete),
        ] {
            let report = message(number, kind, task, payload).to_string();
            self.post
                .lock()
                .unwrap()
                .as_ref()
                .unwrap()
                .send(report)
                .unwrap();
        }
        Ok(())
    }

    fn answered(&self, message: &Envelope, answer: Answer) {
        let answer = (message.message_type(), answer);
        self.answers.lock().unwrap().push(answer);
    }
}

/// Exchanges messages until the Host ends it.
async fn run(
    identity: &Arc<Identity>,
    place: &Path,
) -> (String, String, Arc<Worker>, JoinHandle<Halt>) {
    let introduction = Introduction {
        capabilities: List::new(vec![]).unwrap(),
        client_version: None,
        harnesses: Inventory::new(vec![]).unwrap(),
        runtime_unavailable: None,
        configured_toolsets: None,
    };
    let transport = HttpTransport::new(identity.clone(), introduction).unwrap();
    let file = transport.mailbox_file();
    let store = SqliteMailbox::open(&place.join(&file)).unwrap();
    let (post, connection) = Connection::open(Arc::new(store)).await.unwrap();
    let id = identity.installation().unwrap().device_id;
    let worker = Arc::new(Worker {
        device: id.as_str().to_owned(),
        post: Mutex::new(Some(post)),
        answers: Mutex::default(),
    });
    let receiver = worker.clone();
    let running = tokio::spawn(async move { connection.run(&transport, receiver).await });
    (id.as_str().to_owned(), file, worker, running)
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
        let (id, file, worker, running) = run(&identity, &place).await;
        files.push(file);
        // The second task arrives after the first access token expired.
        for task in ["first", "second"] {
            let run = format!("{round}-{task}");
            host.offer("a", &run, &id).await;
            coordinator.completed(&format!("{run}.1")).await;
            tokio::time::sleep(Duration::from_millis(2_500)).await;
        }
        let answers = worker.answers.lock().unwrap().clone();
        assert_eq!(answers.len(), 6);
        assert!(
            answers
                .iter()
                .all(|(_, answer)| *answer == Answer::Accepted)
        );

        let installation = InstallationId::new(&*id).unwrap();
        assert!(host.app.revoke(&tenant("a"), &installation).await.unwrap());
        let halt = tokio::time::timeout(Duration::from_secs(20), running).await;
        assert_eq!(halt.unwrap().unwrap(), Halt::Revoked);
    }
    assert_ne!(files[0], files[1]);
    assert!(coordinator.logged("POST /byok/token 200"));
}
