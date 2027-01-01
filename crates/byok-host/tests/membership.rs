//! A device of this repository becomes a member through this application, over a real socket.
#![allow(clippy::unwrap_used)]

mod support;

use byok_device::connection::{HttpTransport, Introduction};
use byok_device::home::DeviceRoot;
use byok_device::identity::{Identity, Secrets, Settings};
use byok_device::mailbox::Transport as _;
use byok_device::sealed::{Custody, MemberError, Membership};
use byok_platform::key_store::KeyStoreError;
use byok_store::SqliteMemberStore;
use byok_wire::member::{Change, PairingVerification};
use byok_wire::v10::common::NonEmpty;
use byok_wire::v10::conn::Inventory;
use byok_wire::v10::http::DeviceName;
use byok_wire::v10::{Count, List};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use support::PRODUCT;
use support::client::{Client, secret};
use support::server::Coordinator;
use tempfile::TempDir;
use tokio::task::JoinHandle;
use tokio::time::{sleep, timeout};

const LONG: Duration = Duration::from_secs(20);

/// Stands in for the key store of the system.
#[derive(Clone, Default)]
struct Memory(Arc<Mutex<BTreeMap<String, Vec<u8>>>>);

impl Secrets for Memory {
    fn read(&self, name: &str) -> Result<Option<Vec<u8>>, KeyStoreError> {
        Ok(self.0.lock().unwrap().get(name).cloned())
    }

    fn write(&self, name: &str, secret: &[u8]) -> Result<(), KeyStoreError> {
        self.0.lock().unwrap().insert(name.into(), secret.into());
        Ok(())
    }

    fn delete(&self, name: &str) -> Result<(), KeyStoreError> {
        self.0.lock().unwrap().remove(name);
        Ok(())
    }
}

impl Memory {
    /// The entry of the secret that waits for the client.
    fn pending(&self) -> Option<(String, Vec<u8>)> {
        let entries = self.0.lock().unwrap().clone();
        entries
            .into_iter()
            .find(|(name, _)| name.ends_with("-pairing"))
    }
}

struct Stage {
    coordinator: Coordinator,
    place: TempDir,
    secrets: Memory,
    identity: Arc<Identity>,
    id: String,
    pairing: PairingVerification,
}

/// A running device.
struct Running {
    members: Membership,
    transport: Arc<HttpTransport>,
    ends: JoinHandle<MemberError>,
}

impl Stage {
    /// The user has typed what the client shows.
    async fn new() -> Self {
        let coordinator = Coordinator::start().await;
        let place = tempfile::tempdir().unwrap();
        let root = DeviceRoot::open(&place.path().canonicalize().unwrap().join("root")).unwrap();
        let settings = Settings {
            server_url: coordinator.server.clone(),
            product_id: PRODUCT.to_owned(),
            device_name: DeviceName::new("device").unwrap(),
        };
        let secrets = Memory::default();
        let identity = Identity::open(&root, settings, Box::new(secrets.clone())).unwrap();
        let identity = Arc::new(identity);
        let code = NonEmpty::new(coordinator.host.code("a").await).unwrap();
        let typed = secret().to_input(&code);
        let (code, pairing) = PairingVerification::from_input(&typed).unwrap();
        let id = identity.pair(code.as_str()).await.unwrap().device_id;
        let stage = Self {
            coordinator,
            place,
            secrets,
            identity,
            id: id.as_str().to_owned(),
            pairing,
        };
        stage.custody().begin(&stage.pairing).await.unwrap();
        stage
    }

    fn custody(&self) -> Custody {
        let store = SqliteMemberStore::open(&self.place.path().join("members")).unwrap();
        let secrets = Arc::new(self.secrets.clone());
        Custody::of(&self.identity, secrets, Arc::new(store)).unwrap()
    }

    fn run(&self) -> Running {
        let introduction = Introduction {
            capabilities: List::new(vec!["one".to_owned()]).unwrap(),
            client_version: None,
            harnesses: Inventory::new(vec![]).unwrap(),
            brain_unavailable: None,
            configured_toolsets: None,
        };
        let transport = HttpTransport::new(self.identity.clone(), introduction).unwrap();
        let (members, transport) = (Membership::joining(), Arc::new(transport));
        let (joining, over, custody) = (members.clone(), transport.clone(), self.custody());
        Running {
            members,
            transport,
            ends: tokio::spawn(async move { joining.run(custody, over).await }),
        }
    }

    async fn says(&self, device: &Running, capabilities: &str) {
        device
            .transport
            .connect(Count::new(0).unwrap())
            .await
            .unwrap();
        let log = self.coordinator.log.lock().unwrap();
        let hello = log.iter().rfind(|line| line.starts_with("hello "));
        assert_eq!(hello.unwrap(), &format!("hello {capabilities}"));
    }
}

impl Running {
    async fn is(&self, state: &str) {
        let state = format!("Membership({state})");
        let reached = async {
            while format!("{:?}", self.members) != state {
                sleep(Duration::from_millis(10)).await;
            }
        };
        timeout(LONG, reached).await.unwrap();
    }

    async fn end(self) -> MemberError {
        timeout(LONG, self.ends).await.unwrap().unwrap()
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_device_is_a_member_from_its_approval_to_its_removal() {
    let stage = Stage::new().await;
    let host = &stage.coordinator.host;
    let mut client = Client::new("a");
    let device = stage.run();
    let bundle = client.device(host, &stage.id, &stage.pairing).await;
    stage.says(&device, "one").await;
    // The device ends in the middle, and starts again.
    device.ends.abort();
    let own = client.keys.bundle();
    client.change(host, Change::Add(&own)).await;
    client.change(host, Change::Add(&bundle)).await;
    // The Host does not know the secret, so whatever it relays itself changes nothing.
    client.relay(host, &stage.id, &secret()).await;
    let device = stage.run();
    // It asks again after it refused the first answer.
    let has_asked_twice = async {
        let log = &stage.coordinator.log;
        let is_relay = |line: &&String| *line == "GET /byok/e2ee/pairing-mac 200";
        while log.lock().unwrap().iter().filter(is_relay).count() < 2 {
            sleep(Duration::from_millis(10)).await;
        }
    };
    timeout(LONG, has_asked_twice).await.unwrap();
    device.is("joining").await;
    client.relay(host, &stage.id, &stage.pairing).await;
    device.is("present").await;
    stage.says(&device, "one,sealed-content-v2").await;
    assert_eq!(stage.secrets.pending(), None);

    device.ends.abort();
    let device = stage.run();
    device.is("present").await;
    device.ends.abort();

    client.change(host, Change::Remove(bundle.id())).await;
    let device = stage.run();
    device.is("absent").await;
    stage.says(&device, "one").await;
    assert!(matches!(device.end().await, MemberError::Removed));

    stage.identity.unpair().await.unwrap();
    assert!(stage.secrets.0.lock().unwrap().is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_secret_is_worth_nothing_after_its_time() {
    let stage = Stage::new().await;
    let (entry, text) = stage.secrets.pending().unwrap();
    let text = String::from_utf8(text).unwrap();
    let (since, input) = text.split_once(' ').unwrap();
    let since: u64 = since.parse().unwrap();
    // Ten minutes ago, and by a clock that was set back since.
    for since in [since - 10 * 60_000, since + 60_000] {
        let text = format!("{since} {input}");
        stage.secrets.write(&entry, text.as_bytes()).unwrap();
        assert!(matches!(stage.run().end().await, MemberError::Expired));
        assert_eq!(stage.secrets.pending(), None);
        assert!(matches!(stage.run().end().await, MemberError::NotApproved));
    }
    let log = stage.coordinator.log.lock().unwrap();
    assert!(!log.iter().any(|line| line.contains("e2ee")));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_host_that_refuses_the_member_ends_the_pairing() {
    let stage = Stage::new().await;
    let first = stage.run();
    let client = Client::new("a");
    client
        .device(&stage.coordinator.host, &stage.id, &stage.pairing)
        .await;
    first.ends.abort();
    // The key store of the device was replaced, so it has other keys than the Host knows.
    let entries = stage.secrets.0.lock().unwrap().clone();
    let keys = entries.keys().find(|name| name.ends_with("-member"));
    stage.secrets.delete(keys.unwrap()).unwrap();
    let refused = stage.run().end().await;
    let MemberError::Host(refused) = refused else {
        panic!("{refused:?}")
    };
    let why = refused.to_string();
    assert!(
        why.ends_with("status 409 e2ee_member_key_conflict"),
        "{why}"
    );
    assert_eq!(stage.secrets.pending(), None);
}
