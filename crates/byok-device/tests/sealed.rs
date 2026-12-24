//! Sealed tasks of a device whose Host may do anything. The keys and the first key package are those
//! of the TypeScript vectors, and the outcomes are those of `sealed-payload-daemon.test.ts` and
//! `e2ee-keyring.test.ts` of the TypeScript SDK.

#![allow(clippy::unwrap_used, clippy::wildcard_enum_match_arm)]

use async_trait::async_trait;
use byok_device::admission::TaskAdmission;
use byok_device::blobs::{BlobError, Download, Upload};
use byok_device::connection::Speaker;
use byok_device::executions::{Executions, REPORT_UNSEALABLE, Unsealable};
use byok_device::home::DeviceRoot;
use byok_device::identity::{Installation, Secrets};
use byok_device::mailbox::{Connection, Lost, Transport};
use byok_device::profiles::{Profiles, ProjectionError, Receipts};
use byok_device::providers::Providers;
use byok_device::runtimes::{Candidate, Runtimes};
use byok_device::sealed::{
    Custody, Keyring, MemberError, MemberHost, Membership, NoData, Refusal, SealedTask, Why,
};
use byok_device::tasks::{TaskOutbox, Tasks};
use byok_device::workspaces::AgentWorkspaces;
use byok_kernel::device::OpenFault;
use byok_platform::key_store::KeyStoreError;
use byok_runtime::testing::ScriptedRuntime;
use byok_runtime::{
    Control, ControlError, Descriptor, Event, Found, Launch, OpenError as NotOpened, Runtime,
    Session, SessionRef, StillRunning, ToolCall, ToolGate, ToolText, TurnEnd, UserInput,
};
use byok_store::{
    MemberStore, SqliteJournal, SqliteMailbox, SqliteMemberStore, SqliteProfileStore, StoreError,
};
use byok_wire::member::http::ClientRelay;
use byok_wire::member::{Change, MemberChain, MemberId, MemberKeys, PairingVerification};
use byok_wire::proof::AgentRef;
use byok_wire::sealed::{
    Binding, IdentityValue, KemRecipient, OpenError, Opener, ScopeEpoch, ScopeKey, SealedContent,
    SealedDirection, Sealer, Target,
};
use byok_wire::v9::common::{BlobRef, ContentHash, NonEmpty, UtcMilliseconds, Uuid};
use byok_wire::v9::http::{
    Body, DeviceId, EventsPollQuery, EventsPollResponse, HomeProjectionCompletion,
    MessagesSendRequest, MessagesSendResponse, TenantId,
};
use byok_wire::v9::json::{Json, Object};
use byok_wire::v9::lifecycle::{
    Approve, AwaitApproval, Progress, SealedSteer, Steer, SteerRefusalReason,
};
use byok_wire::v9::offer::{AgentMemory, Offer, SealedOffer};
use byok_wire::v9::sealed::{
    Ciphertext, RoutineRef, SealedCategories, SealedCategory, SealedChainHead, SealedFields,
    SealedInput, TaskSealing,
};
use byok_wire::v9::terminal::{Complete, Fail};
use byok_wire::v9::{Checked, Count, Envelope, Header, MessageType, Payload, Positive};
use getrandom::SysRng;
use getrandom::rand_core::{TryCryptoRng, TryRng, UnwrapErr};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::convert::Infallible;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::Duration;
use std::{env, fs, thread};
use tempfile::TempDir;
use tokio::sync::{Notify, mpsc, watch};
use tokio::time::{sleep, timeout};

static CASES: LazyLock<Value> = LazyLock::new(|| {
    let cases = include_str!("../../byok-wire/tests/golden/sealed-cases-v1.json");
    serde_json::from_str(cases).unwrap()
});

const SCOPE: &str = "scope-1";
const NOW: &str = "2026-01-02T00:00:00.000Z";
const BOTH: [SealedCategory; 2] = [SealedCategory::TaskInput, SealedCategory::TaskOutput];

fn name(text: &str) -> NonEmpty {
    NonEmpty::new(text).unwrap()
}

fn number(value: i64) -> Positive {
    Positive::new(value).unwrap()
}

fn vector_keys(name: &str) -> MemberKeys {
    MemberKeys::from_record(CASES["records"][name].as_str().unwrap()).unwrap()
}

/// Gives the scope key of the vectors.
struct Given(Vec<u8>);

impl TryRng for Given {
    type Error = Infallible;

    fn try_next_u32(&mut self) -> Result<u32, Infallible> {
        unreachable!()
    }

    fn try_next_u64(&mut self) -> Result<u64, Infallible> {
        unreachable!()
    }

    fn try_fill_bytes(&mut self, out: &mut [u8]) -> Result<(), Infallible> {
        out.copy_from_slice(&self.0);
        Ok(())
    }
}

impl TryCryptoRng for Given {}

/// The key store of the system. `byok-platform` tests the real one.
#[derive(Default)]
struct Vault(Mutex<Option<Vec<u8>>>);

impl Secrets for Vault {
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

#[derive(Default)]
struct Disk {
    record: Mutex<Option<String>>,
    broken: AtomicBool,
}

#[async_trait]
impl MemberStore for Disk {
    async fn load(&self) -> Result<Option<String>, StoreError> {
        Ok(self.record.lock().unwrap().clone())
    }

    async fn save(&self, record: String) -> Result<(), StoreError> {
        if self.broken.load(Ordering::Relaxed) {
            return Err(StoreError::Backend("the disk is broken".into()));
        }
        *self.record.lock().unwrap() = Some(record);
        Ok(())
    }
}

#[derive(Default)]
struct Host {
    entries: Mutex<Vec<String>>,
    packages: Mutex<BTreeMap<i64, String>>,
    /// How often a device asked for a package.
    asked: AtomicUsize,
    away: AtomicBool,
}

struct Remote(Arc<Host>);

#[async_trait]
impl MemberHost for Remote {
    async fn chain(&self, seq: i64) -> Result<Vec<String>, NoData> {
        if self.0.away.load(Ordering::Relaxed) {
            return Err(NoData::Unreachable("away".into()));
        }
        let entries = self.0.entries.lock().unwrap();
        let from = usize::try_from(seq).unwrap();
        Ok(entries[from..].to_vec())
    }

    async fn key_package(&self, _: &NonEmpty, epoch: Positive) -> Result<Option<String>, NoData> {
        self.0.asked.fetch_add(1, Ordering::Relaxed);
        Ok(self.0.packages.lock().unwrap().get(&epoch.get()).cloned())
    }
}

/// The client of a user, the Host and one approved device.
struct Stage {
    client: MemberKeys,
    device: MemberId,
    /// As the client sees it.
    chain: MemberChain,
    /// The key of epoch 1.
    key: ScopeKey,
    host: Arc<Host>,
    disk: Arc<Disk>,
    custody: Custody,
    keyring: Arc<Keyring>,
}

fn custody(secrets: Arc<dyn Secrets>, store: Arc<dyn MemberStore>) -> Custody {
    let installation = Installation {
        tenant_id: TenantId::new("tenant-1").unwrap(),
        device_id: DeviceId::new("device-1").unwrap(),
    };
    Custody::new(&installation, secrets, "member".into(), store)
}

async fn stage(policy: &[SealedCategory]) -> Stage {
    let record = CASES["records"]["device"].as_str().unwrap();
    let vault = Arc::new(Vault(Mutex::new(Some(record.into()))));
    let disk = Arc::new(Disk::default());
    let custody = custody(vault.clone(), disk.clone());
    let client = vector_keys("client");
    let keys = custody.enroll().await.unwrap();
    let device = keys.id().clone();

    let chain = MemberChain::empty(name("tenant-1"));
    let (first, chain) = chain
        .append(Change::Add(&client.bundle()), &client)
        .unwrap();
    let (second, chain) = chain.append(Change::Add(&keys.bundle()), &client).unwrap();
    let pairing = PairingVerification::generate(&mut UnwrapErr(SysRng));
    let (bundle, head) = (client.bundle(), chain.head().unwrap());
    let mac = pairing.client_mac(&bundle, head).unwrap();
    let relay = ClientRelay {
        client: bundle,
        head: head.clone(),
        mac,
    };
    let entries = [first, second];
    let member = custody.approve(keys, &pairing, &relay, &entries).await;

    let host = Arc::new(Host::default());
    *host.entries.lock().unwrap() = entries.to_vec();
    let package = CASES["packages"][0]["text"].as_str().unwrap();
    host.packages.lock().unwrap().insert(1, package.into());
    let hex = CASES["scopeKey"].as_str().unwrap();
    let bytes = (0..hex.len())
        .step_by(2)
        .map(|at| u8::from_str_radix(&hex[at..at + 2], 16).unwrap());
    let remote = Box::new(Remote(host.clone()));
    let keyring = Arc::new(Keyring::new(custody.clone(), remote, member.unwrap()));
    let mut stage = Stage {
        client,
        device: device.clone(),
        chain,
        key: ScopeKey::generate(&mut Given(bytes.collect())),
        host,
        disk,
        custody,
        keyring,
    };
    stage.policy(policy, &[&device]);
    stage
}

impl Stage {
    /// The client puts an entry on the chain.
    fn change(&mut self, change: Change<'_>) {
        let (entry, chain) = self.chain.append(change, &self.client).unwrap();
        self.chain = chain;
        self.host.entries.lock().unwrap().push(entry);
    }

    /// The client is always in the scope.
    fn policy(&mut self, categories: &[SealedCategory], others: &[&MemberId]) {
        let own = [self.client.id()];
        let mut members: Vec<_> = own.iter().chain(others).map(|id| (*id).clone()).collect();
        members.sort();
        self.change(Change::ScopePolicy {
            scope_id: &name(SCOPE),
            categories,
            members: &members,
        });
    }

    /// Adds another client of the user, in the scope or not.
    fn join(&mut self, in_scope: bool) -> MemberKeys {
        let other = MemberKeys::generate(name("tenant-1"), None, &mut UnwrapErr(SysRng));
        self.change(Change::Add(&other.bundle()));
        if in_scope {
            let device = self.device.clone();
            self.policy(&BOTH, &[&device, other.id()]);
        }
        other
    }

    fn head(&self) -> SealedChainHead {
        self.chain.head().unwrap().clone()
    }

    /// What `sender` seals with the scope key of `epoch`.
    fn seal(
        &self,
        sender: &MemberKeys,
        head: &SealedChainHead,
        epoch: (i64, &ScopeKey),
        binding: &Binding,
        content: &Value,
    ) -> SealedInput {
        let sealer = Sealer {
            scope_key: epoch.1,
            scope_id: &name(SCOPE),
            epoch: number(epoch.0),
            chain_head: head,
            sender,
            category: SealedCategory::TaskInput,
            binding,
        };
        let content = object(&content.to_string());
        let sealed = sealer.seal(&content, 1 << 20, &mut UnwrapErr(SysRng));
        let SealedContent::Inline(sealed) = sealed.unwrap() else {
            panic!("a blob");
        };
        SealedInput::new(sealed).unwrap()
    }

    fn offer_of(&self, sender: &MemberKeys, content: &Value) -> SealedOffer {
        let sealed = self.seal(
            sender,
            &self.head(),
            (1, &self.key),
            &binding("task.offer", None, &BOTH),
            content,
        );
        offer(&BOTH, 1, Some(sealed))
    }

    /// The content as it is, with a signature of `other`.
    fn signed_by(&self, other: &MemberKeys, sealed: &SealedFields) -> SealedInput {
        let offer = self.offer_of(other, &json!({ "instruction": "run" }));
        let signature = offer.sealed.unwrap().signature.clone();
        SealedInput::new(SealedFields {
            signature,
            ..sealed.clone()
        })
        .unwrap()
    }

    /// An offer without a fault.
    fn offer(&self) -> SealedOffer {
        self.offer_of(&self.client, &json!({ "instruction": "run" }))
    }

    fn steer(&self, id: &str, text: &str) -> SealedSteer {
        self.steer_with(id, &json!({ "text": text }))
    }

    fn steer_with(&self, id: &str, content: &Value) -> SealedSteer {
        let identity = Some(("steerId", IdentityValue::Text(name(id))));
        let bound = binding("task.steer", identity, &BOTH);
        let key = (1, &self.key);
        SealedSteer {
            steer_id: Uuid::new(id).unwrap(),
            sealed: self.seal(&self.client, &self.head(), key, &bound, content),
        }
    }

    async fn open(&self, offer: &SealedOffer) -> Result<(SealedTask, Offer), Refusal> {
        let now = UtcMilliseconds::new(NOW).unwrap();
        self.keyring.open_offer(name("task-1"), offer, &now).await
    }

    /// The content of an output, as the client reads it with the key of `epoch`.
    fn read(
        &self,
        output: &Payload,
        epoch: (i64, &ScopeKey),
        binding: &Binding,
    ) -> Result<Value, OpenError> {
        let fields: &SealedFields = match output {
            Payload::TaskFail(output) => match &**output {
                Fail::Sealed(output) => &output.sealed,
                Fail::Plain(_) => panic!("in plain"),
            },
            Payload::TaskProgress(output) => match &**output {
                Progress::Sealed(output) => &output.sealed,
                Progress::Plain(_) => panic!("in plain"),
            },
            Payload::TaskComplete(output) => match &**output {
                Complete::Sealed(output) => &output.sealed,
                Complete::Plain(_) => panic!("in plain"),
            },
            Payload::TaskAwaitApproval(output) => match &**output {
                AwaitApproval::Sealed(output) => &output.sealed,
                AwaitApproval::Plain(_) => panic!("in plain"),
            },
            other => panic!("{other:?}"),
        };
        let opener = Opener {
            scope_id: &name(SCOPE),
            min_epoch: number(1),
            binding,
        };
        let device = self.chain.member(&self.device).unwrap();
        let opened = opener
            .verify(fields, device, None)?
            .open(epoch.1, 1 << 21)?;
        Ok(serde_json::from_str(opened.as_json()).unwrap())
    }
}

fn object(text: &str) -> Object {
    let Json::Object(object) = Json::parse(text).unwrap() else {
        panic!("not an object");
    };
    object
}

fn binding(
    family: &str,
    identity: Option<(&str, IdentityValue)>,
    categories: &[SealedCategory],
) -> Binding {
    let task = ("taskId", IdentityValue::Text(name("task-1")));
    let direction = if matches!(family, "task.offer" | "task.steer") {
        SealedDirection::ServerToDaemon
    } else {
        SealedDirection::DaemonToServer
    };
    Binding {
        tenant_id: name("tenant-1"),
        family: family.into(),
        direction,
        identity: [task]
            .into_iter()
            .chain(identity)
            .map(|(field, value)| (field.to_owned(), value))
            .collect(),
        target: Target::Device(name("device-1")),
        agent_ref: Some(AgentRef {
            agent_id: "agent-1".into(),
            profile_revision: "rev-1".into(),
        }),
        categories: categories.to_vec(),
    }
}

fn offer(categories: &[SealedCategory], epoch: i64, sealed: Option<SealedInput>) -> SealedOffer {
    let plain = r#"{"agentRef":{"agentId":"agent-1","profileRevision":"rev-1"},
        "target":{"lane":"auto"},"session":{"mode":"fresh"},"instruction":"in plain",
        "agentMemory":"none",
        "egressPolicy":{"policyRevision":"r",
            "activity":{"delivery":"latest-value","maxCoalesceMs":1,"maxEventBytes":16384},
            "reliable":{"maxPendingEventsPerAgent":1,"maxPendingBytesPerAgent":1,
                "maxPendingBytesPerTenant":1},
            "transfers":{"workspace":"disabled","transcript":"disabled","artifact":"disabled"}}}"#;
    let Payload::TaskOffer(plain) = Payload::decode(MessageType::TaskOffer, plain).unwrap() else {
        unreachable!()
    };
    let Offer::Plain(plain) = *plain else {
        unreachable!()
    };
    let plain = plain.into_inner();
    SealedOffer {
        instruction: plain.instruction.filter(|_| sealed.is_none()),
        sealing: TaskSealing {
            scope_id: name(SCOPE),
            epoch: number(epoch),
            categories: SealedCategories::new(categories.to_vec()).unwrap(),
        },
        sealed,
        routine_ref: None,
        terms: plain.terms,
    }
}

fn instruction(offer: &Offer) -> String {
    let offer: Value =
        serde_json::from_str(&Payload::TaskOffer(Box::new(offer.clone())).encode()).unwrap();
    assert!(offer.get("sealing").is_none());
    offer["instruction"].as_str().unwrap().to_owned()
}

#[tokio::test]
async fn a_sealed_task_goes_in_and_out() {
    let stage = stage(&BOTH).await;
    let (task, plain) = stage.open(&stage.offer()).await.unwrap();
    assert_eq!(instruction(&plain), "run");

    let send = |kind: MessageType, payload: Value| {
        let payload = Payload::decode(kind, &payload.to_string()).unwrap();
        stage.keyring.protect(&task, payload)
    };
    let sealed = send(
        MessageType::TaskFail,
        json!({ "reason": "tool crashed", "retryable": true }),
    );
    let sealed = sealed.unwrap();
    let kept: Value = serde_json::from_str(&sealed.encode()).unwrap();
    assert_eq!(kept["retryable"], json!(true));
    assert!(kept.get("reason").is_none());
    let key = (1, &stage.key);
    let content = stage.read(&sealed, key, &binding("task.fail", None, &BOTH));
    assert_eq!(content.unwrap(), json!({ "reason": "tool crashed" }));

    // The number of a batch is in the binding, so that the Host cannot put them in another order.
    let events = json!([{ "type": "progress", "text": "hello" }]);
    let progress = send(
        MessageType::TaskProgress,
        json!({ "seq": 7, "events": events }),
    )
    .unwrap();
    let at = |seq| Some(("seq", IdentityValue::Number(seq)));
    let content = stage.read(&progress, key, &binding("task.progress", at(7), &BOTH));
    assert_eq!(content.unwrap()["events"][0]["text"], json!("hello"));
    let moved = stage.read(&progress, key, &binding("task.progress", at(8), &BOTH));
    assert_eq!(moved, Err(OpenError::OpenFailed));

    // It would need a blob for its ciphertext.
    let long = json!({
        "executor": { "id": "a" },
        "sessionRef": "s",
        "summary": "x".repeat(300_000),
    });
    let refused = send(MessageType::TaskComplete, long);
    assert_eq!(refused, Err(Unsealable::Report));
}

/// Each case breaks one rule of an offer that opens otherwise.
#[tokio::test]
async fn an_offer_that_breaks_one_rule_is_not_used() {
    type Break = fn(&mut Stage) -> SealedOffer;
    type Expected = fn(&Why) -> bool;
    let cases: [(&str, OpenFault, Expected, Break); 19] = [
        (
            "the Host does not answer",
            OpenFault::KeyUnavailable,
            |why| matches!(why, Why::Host(_)),
            |stage| {
                stage.host.away.store(true, Ordering::Relaxed);
                stage.offer()
            },
        ),
        (
            "there is no key package",
            OpenFault::KeyUnavailable,
            |why| matches!(why, Why::NoPackage),
            |stage| {
                stage.host.packages.lock().unwrap().clear();
                stage.offer()
            },
        ),
        (
            "a member outside of the scope wrapped the key",
            OpenFault::KeyUnavailable,
            |why| matches!(why, Why::PackageSender),
            |stage| {
                let other = stage.join(false);
                stage.wrap(1, &other);
                stage.offer()
            },
        ),
        (
            "a member that left wrapped the key",
            OpenFault::KeyUnavailable,
            |why| matches!(why, Why::PackageSender),
            |stage| {
                let other = stage.join(true);
                stage.wrap(1, &other);
                stage.change(Change::Remove(other.id()));
                stage.offer()
            },
        ),
        (
            "the ciphertext was changed",
            OpenFault::OpenFailed,
            |why| matches!(why, Why::Open(OpenError::OpenFailed)),
            |stage| {
                let mut offer = stage.offer();
                let mut fields = (**offer.sealed.as_ref().unwrap()).clone();
                let Ciphertext::Inline(text) = &mut fields.ciphertext else {
                    unreachable!()
                };
                let first = if text.starts_with('A') { "B" } else { "A" };
                text.replace_range(..1, first);
                offer.sealed = Some(SealedInput::new(fields).unwrap());
                offer
            },
        ),
        (
            "the policy asks for more than the task seals",
            OpenFault::PolicyMismatch,
            |why| matches!(why, Why::BelowPolicy),
            |stage| {
                let input = [SealedCategory::TaskInput];
                let binding = binding("task.offer", None, &input);
                let content = json!({ "instruction": "run" });
                let key = (1, &stage.key);
                let sealed = stage.seal(&stage.client, &stage.head(), key, &binding, &content);
                offer(&input, 1, Some(sealed))
            },
        ),
        (
            "the Host holds back the entry that the content names",
            OpenFault::OpenFailed,
            |why| matches!(why, Why::ForeignHead),
            |stage| {
                let device = stage.device.clone();
                stage.policy(&BOTH, &[&device]);
                stage.host.entries.lock().unwrap().pop();
                stage.offer()
            },
        ),
        (
            "the chain head has another hash",
            OpenFault::OpenFailed,
            |why| matches!(why, Why::ForeignHead),
            |stage| {
                let head = SealedChainHead {
                    hash: ContentHash::new(format!("sha256:{}", "0".repeat(64))).unwrap(),
                    ..stage.head()
                };
                let binding = binding("task.offer", None, &BOTH);
                let content = json!({ "instruction": "run" });
                let key = (1, &stage.key);
                let sealed = stage.seal(&stage.client, &head, key, &binding, &content);
                offer(&BOTH, 1, Some(sealed))
            },
        ),
        (
            "another current member signed it",
            OpenFault::OpenFailed,
            |why| matches!(why, Why::Open(OpenError::OpenFailed)),
            |stage| {
                let other = stage.join(true);
                let mut offer = stage.offer();
                offer.sealed = Some(stage.signed_by(&other, offer.sealed.as_ref().unwrap()));
                offer
            },
        ),
        (
            "the sender left",
            OpenFault::OpenFailed,
            |why| matches!(why, Why::SenderGone),
            |stage| {
                let other = stage.join(true);
                let offer = stage.offer_of(&other, &json!({ "instruction": "run" }));
                stage.change(Change::Remove(other.id()));
                offer
            },
        ),
        (
            "the sender is not in the scope any more",
            OpenFault::OpenFailed,
            |why| matches!(why, Why::SenderNotInScope),
            |stage| {
                let other = stage.join(true);
                let offer = stage.offer_of(&other, &json!({ "instruction": "run" }));
                let device = stage.device.clone();
                stage.policy(&BOTH, &[&device]);
                offer
            },
        ),
        (
            "the sender came into the scope after the head of the content",
            OpenFault::OpenFailed,
            |why| matches!(why, Why::SenderNotInScope),
            |stage| {
                let other = stage.join(false);
                let offer = stage.offer_of(&other, &json!({ "instruction": "run" }));
                let device = stage.device.clone();
                stage.policy(&BOTH, &[&device, other.id()]);
                offer
            },
        ),
        (
            "the scope does not name this device",
            OpenFault::KeyUnavailable,
            |why| matches!(why, Why::NotInScope),
            |stage| {
                stage.policy(&BOTH, &[]);
                stage.offer()
            },
        ),
        (
            "the scope names another device",
            OpenFault::KeyUnavailable,
            |why| matches!(why, Why::SharedScope),
            |stage| {
                let other = vector_keys("stranger");
                stage.change(Change::Add(&other.bundle()));
                let device = stage.device.clone();
                stage.policy(&BOTH, &[&device, other.id()]);
                stage.offer()
            },
        ),
        (
            "the scope was shredded",
            OpenFault::KeyUnavailable,
            |why| matches!(why, Why::ScopeUnknown),
            |stage| {
                let scope_id = &name(SCOPE);
                stage.change(Change::Shred { scope_id });
                stage.offer()
            },
        ),
        (
            "this device was removed",
            OpenFault::KeyUnavailable,
            |why| matches!(why, Why::Member(MemberError::Removed)),
            |stage| {
                let device = stage.device.clone();
                stage.change(Change::Remove(&device));
                stage.offer()
            },
        ),
        (
            "the new head cannot be stored",
            OpenFault::KeyUnavailable,
            |why| matches!(why, Why::Member(MemberError::Store(_))),
            |stage| {
                stage.disk.broken.store(true, Ordering::Relaxed);
                stage.offer()
            },
        ),
        (
            "the sealed instruction names a blob",
            OpenFault::PolicyMismatch,
            |why| matches!(why, Why::Open(OpenError::PolicyMismatch)),
            |stage| {
                let hash = format!("sha256:{}", "1".repeat(64));
                let blob = json!({ "blobId": "b", "contentHash": hash, "size": 1, "contentType": "text/plain" });
                let content = json!({ "instruction": { "blobRef": blob } });
                stage.offer_of(&stage.client, &content)
            },
        ),
        (
            "the content has a field that is not sealed input",
            OpenFault::OpenFailed,
            |why| matches!(why, Why::Open(OpenError::OpenFailed)),
            |stage| {
                let content = json!({ "instruction": "run", "homeAccess": "memory-reader" });
                stage.offer_of(&stage.client, &content)
            },
        ),
    ];
    for (rule, fault, expected, change) in cases {
        let mut stage = stage(&BOTH).await;
        let offer = change(&mut stage);
        let refusal = stage.open(&offer).await.unwrap_err();
        assert!(expected(&refusal.why), "{rule}: {:?}", refusal.why);
        assert_eq!(refusal.fault, fault, "{rule}");
    }
}

impl Stage {
    /// `sender` wraps the key of the vectors, or a new one for a later epoch, to the device.
    fn wrap(&self, epoch: i64, sender: &MemberKeys) -> ScopeKey {
        let scope = ScopeEpoch {
            tenant_id: name("tenant-1"),
            scope_id: name(SCOPE),
            epoch: number(epoch),
        };
        let key = ScopeKey::generate(&mut UnwrapErr(SysRng));
        let device = self.chain.member(&self.device).unwrap();
        let recipient = KemRecipient::from(device);
        let package = key.wrap(&scope, recipient, sender, &mut UnwrapErr(SysRng));
        let package = package.unwrap().to_json();
        self.host.packages.lock().unwrap().insert(epoch, package);
        key
    }
}

#[tokio::test]
async fn a_task_that_needs_a_later_version_is_refused() {
    let stage = stage(&BOTH).await;
    let mut offer = stage.offer();
    let with_messages = [
        SealedCategory::TaskInput,
        SealedCategory::AgentMessage,
        SealedCategory::TaskOutput,
    ];
    offer.sealing.categories = SealedCategories::new(with_messages.to_vec()).unwrap();
    let refusal = stage.open(&offer).await.unwrap_err();
    assert_eq!(refusal.fault, OpenFault::KeyUnavailable);
    assert!(matches!(refusal.why, Why::Unsupported));
}

#[tokio::test]
async fn a_routine_template_opens_until_it_expires() {
    let stage = stage(&BOTH).await;
    for (not_after, opens) in [(NOW, true), ("2026-01-01T23:59:59.999Z", false)] {
        let not_after = UtcMilliseconds::new(not_after).unwrap();
        let identity = [
            ("routineId", IdentityValue::Text(name("routine-1"))),
            ("definitionVersion", IdentityValue::Number(4)),
        ];
        let template = Binding {
            family: "routine.template".into(),
            identity: identity
                .into_iter()
                .map(|(field, value)| (field.to_owned(), value))
                .collect(),
            target: Target::RoutineTemplate {
                not_after: not_after.clone(),
            },
            ..binding("task.offer", None, &BOTH)
        };
        let content = json!({ "instruction": "daily" });
        let key = (1, &stage.key);
        let sealed = stage.seal(&stage.client, &stage.head(), key, &template, &content);
        let mut offer = offer(&BOTH, 1, Some(sealed));
        offer.routine_ref = Some(RoutineRef {
            routine_id: name("routine-1"),
            definition_version: Count::new(4).unwrap(),
            not_after,
        });
        match stage.open(&offer).await {
            Ok((_, plain)) => {
                assert!(opens);
                assert_eq!(instruction(&plain), "daily");
            }
            Err(refusal) => {
                assert!(!opens, "{refusal:?}");
                assert_eq!(refusal.fault, OpenFault::PolicyMismatch);
            }
        }
    }
}

#[tokio::test]
async fn output_is_sealed_only_with_a_key_that_nobody_took_along() {
    let output = [SealedCategory::TaskOutput];
    let mut stage = stage(&output).await;
    let other = stage.join(false);
    let device = stage.device.clone();
    stage.policy(&output, &[&device, other.id()]);

    // Nothing was opened with a key yet, so nothing says who has it.
    let refusal = stage.open(&offer(&output, 1, None)).await.unwrap_err();
    assert!(matches!(refusal.why, Why::NoFreshKey));
    assert_eq!(refusal.fault, OpenFault::KeyUnavailable);

    stage.open(&stage.offer()).await.unwrap();
    let (task, plain) = stage.open(&offer(&output, 1, None)).await.unwrap();
    assert_eq!(instruction(&plain), "in plain");
    let report = || Payload::decode(MessageType::TaskFail, r#"{"reason":"a secret"}"#).unwrap();
    assert!(stage.keyring.protect(&task, report()).is_ok());

    // The device learns of the removal with the next content, which the old key still opens.
    stage.change(Change::Remove(other.id()));
    let late = stage.open(&offer(&output, 1, None)).await.unwrap_err();
    assert!(matches!(late.why, Why::NoFreshKey));
    let refused = stage.keyring.protect(&task, report());
    assert_eq!(refused, Err(Unsealable::Key));
    // A content without the signature of its sender changes nothing, and the Host is asked for no key.
    let asked = stage.host.asked.load(Ordering::Relaxed);
    for epoch in [1, 2] {
        let content = json!({ "instruction": "run" });
        let bound = binding("task.offer", None, &BOTH);
        let key = (epoch, &stage.key);
        let sealed = stage.seal(&stage.client, &stage.head(), key, &bound, &content);
        let forged = stage.signed_by(&other, &sealed);
        let refusal = stage.open(&offer(&BOTH, epoch, Some(forged))).await;
        let why = refusal.unwrap_err().why;
        assert!(matches!(why, Why::Open(OpenError::OpenFailed)), "{why:?}");
        let refused = stage.keyring.protect(&task, report());
        assert_eq!(refused, Err(Unsealable::Key));
    }
    assert_eq!(stage.host.asked.load(Ordering::Relaxed), asked);
    // The kernel then ends the task with this code, which needs no key.
    let code = r#"{"reason":"sealed_key_unavailable","retryable":false}"#;
    let code = Payload::decode(MessageType::TaskFail, code).unwrap();
    assert_eq!(stage.keyring.protect(&task, code.clone()), Ok(code));

    let next = stage.wrap(2, &stage.client);
    let content = json!({ "instruction": "run" });
    let bound = binding("task.offer", None, &BOTH);
    let key = (2, &next);
    let sealed = stage.seal(&stage.client, &stage.head(), key, &bound, &content);
    stage.open(&offer(&BOTH, 2, Some(sealed))).await.unwrap();
    let sealed = stage.keyring.protect(&task, report()).unwrap();
    let content = stage.read(&sealed, key, &binding("task.fail", None, &output));
    assert_eq!(content.unwrap(), json!({ "reason": "a secret" }));
}

#[tokio::test]
async fn a_steer_counts_once_and_only_for_a_task_with_sealed_input() {
    let output = [SealedCategory::TaskOutput];
    let mut stage = stage(&output).await;
    let other = stage.join(false);
    let (task, _) = stage.open(&stage.offer()).await.unwrap();
    let (output_only, _) = stage.open(&offer(&output, 1, None)).await.unwrap();
    let id = "00000000-0000-4000-8000-000000000001";
    let steer = |named: &str| SealedSteer {
        steer_id: Uuid::new(named).unwrap(),
        ..stage.steer(id, "go left")
    };
    let open = async |task, steer: &SealedSteer| stage.keyring.open_steer(task, steer).await;

    let refusal = open(&output_only, &steer(id)).await.unwrap_err();
    assert!(matches!(refusal.why, Why::NotSealed));
    let renamed = steer("00000000-0000-4000-8000-000000000002");
    let refusal = open(&task, &renamed).await.unwrap_err();
    assert!(matches!(refusal.why, Why::Open(OpenError::OpenFailed)));
    // A refused one does not use up the id.
    let mut forged = steer(id);
    forged.sealed = stage.signed_by(&other, &forged.sealed);
    let refusal = open(&task, &forged).await.unwrap_err();
    assert!(matches!(refusal.why, Why::Open(OpenError::OpenFailed)));
    assert_eq!(open(&task, &steer(id)).await.unwrap().text, "go left");
    let refusal = open(&task, &steer(id)).await.unwrap_err();
    assert!(matches!(refusal.why, Why::Replayed));
    task.forget_steer(&renamed.steer_id);
    assert!(open(&task, &steer(id)).await.is_err());
    task.forget_steer(&steer(id).steer_id);
    assert!(open(&task, &steer(id)).await.is_ok());
}

#[tokio::test]
async fn a_member_comes_back_only_to_a_chain_that_it_knows() {
    let mut stage = stage(&BOTH).await;
    let approved = stage.chain.clone();
    stage.join(true);
    stage.open(&stage.offer()).await.unwrap();
    let entries = stage.host.entries.lock().unwrap().clone();
    assert!(stage.custody.resume(&entries).await.is_ok());

    let rewound = stage.custody.resume(&entries[..entries.len() - 1]).await;
    assert!(matches!(rewound, Err(MemberError::Rewound)));
    // As long as the real one, and the approver signed every entry of it.
    let mut fork = entries[..3].to_vec();
    let mut chain = approved;
    while fork.len() < entries.len() {
        let other = MemberKeys::generate(name("tenant-1"), None, &mut UnwrapErr(SysRng));
        let added = chain.append(Change::Add(&other.bundle()), &stage.client);
        let (entry, next) = added.unwrap();
        fork.push(entry);
        chain = next;
    }
    let forked = stage.custody.resume(&fork).await;
    assert!(matches!(forked, Err(MemberError::Rewound)));

    let device = stage.device.clone();
    stage.change(Change::Remove(&device));
    let entries = stage.host.entries.lock().unwrap().clone();
    stage.open(&stage.offer()).await.unwrap_err();
    let removed = stage.custody.resume(&entries).await;
    assert!(matches!(removed, Err(MemberError::Removed)));
    let hidden = stage.custody.resume(&entries[..entries.len() - 1]).await;
    assert!(matches!(hidden, Err(MemberError::Rewound)));

    stage.custody.forget().await.unwrap();
    let forgotten = stage.custody.resume(&entries).await;
    assert!(matches!(forgotten, Err(MemberError::NotApproved)));
}

#[tokio::test]
async fn keys_without_an_approval_are_no_member() {
    let (vault, disk) = (Arc::new(Vault::default()), Arc::new(Disk::default()));
    let custody = custody(vault.clone(), disk.clone());
    let keys = custody.enroll().await.unwrap();
    // A device that died before the approval gives the Host the same bundle again.
    assert_eq!(custody.enroll().await.unwrap().bundle(), keys.bundle());
    let resumed = custody.resume(&[]).await;
    assert!(matches!(resumed, Err(MemberError::NotApproved)));

    let client = vector_keys("client");
    let chain = MemberChain::empty(name("tenant-1"));
    let (first, chain) = chain
        .append(Change::Add(&client.bundle()), &client)
        .unwrap();
    let (second, chain) = chain.append(Change::Add(&keys.bundle()), &client).unwrap();
    // The Host puts itself in the place of the client. It does not know the pairing secret.
    let pairing = PairingVerification::generate(&mut UnwrapErr(SysRng));
    let guessed = PairingVerification::generate(&mut UnwrapErr(SysRng));
    let bundle = client.bundle();
    let head = chain.head().unwrap();
    let relay = ClientRelay {
        mac: guessed.client_mac(&bundle, head).unwrap(),
        client: bundle,
        head: head.clone(),
    };
    let approved = custody
        .approve(keys, &pairing, &relay, &[first, second])
        .await;
    assert!(matches!(approved, Err(MemberError::Relay)));
    assert!(disk.record.lock().unwrap().is_none());

    *vault.0.lock().unwrap() = Some(b"{}".to_vec());
    let unreadable = custody.enroll().await;
    assert!(matches!(unreadable, Err(MemberError::Keys)));
    assert_eq!(vault.0.lock().unwrap().as_deref(), Some(&b"{}"[..]));
}

// A whole device -----------------------------------------------------------------------------------

/// What the user says to the agent, and what it repeats.
const SECRET: &str = "the words of the agent";

/// Follows a text, from the offer or from a steer: `wait` does nothing, `ask` wants to use a tool and
/// says what it was told, `long` talks for longer than a sealed report can, `tool` uses one with a
/// long input, `note` writes a file into the home that it reads, and everything else is repeated,
/// with the bytes of its images. A steer `busy` is refused once, and then says every steer that came
/// before.
#[derive(Clone, Debug)]
struct Agent(Descriptor);

#[derive(Debug)]
struct Playing {
    gate: Option<Arc<dyn ToolGate>>,
    events: Mutex<Option<mpsc::Sender<Event>>>,
    cwd: PathBuf,
    was_busy: AtomicBool,
    heard: Mutex<Vec<String>>,
}

#[async_trait]
impl Runtime for Agent {
    fn descriptor(&self) -> &Descriptor {
        &self.0
    }

    async fn probe(&self, _: Launch) -> Result<Found, NotOpened> {
        Ok(Found {
            executable: "/installed/agent".into(),
            version: None,
        })
    }

    async fn start(&self, launch: Launch) -> Result<Session, NotOpened> {
        let (sender, events) = mpsc::channel(100);
        let control = Arc::new(Playing {
            gate: launch.tool_gate,
            events: Mutex::new(Some(sender)),
            cwd: launch.cwd,
            was_busy: AtomicBool::new(false),
            heard: Mutex::default(),
        });
        Ok(Session { control, events })
    }
}

#[async_trait]
impl Control for Playing {
    fn session_ref(&self) -> SessionRef {
        SessionRef("session-1".into())
    }

    async fn prompt(&self, UserInput { text, images }: UserInput) -> Result<(), ControlError> {
        let (gate, events) = (self.gate.clone(), self.events.lock().unwrap().clone());
        let notes = self.cwd.join("../../../notes");
        tokio::spawn(async move {
            let events = events.unwrap();
            let delta = match (text.as_str(), gate) {
                ("wait", _) => return,
                ("ask", Some(gate)) => {
                    let call = ToolCall {
                        name: "write".into(),
                        arguments: SECRET.into(),
                    };
                    let verdict = gate.authorize(&call).await;
                    format!("{SECRET}: {verdict:?}")
                }
                ("long", _) => SECRET.repeat(20_000),
                ("tool", _) => {
                    let used = Event::ToolStarted {
                        call: "call-1".into(),
                        name: "write".into(),
                        input: Some(ToolText::Whole(SECRET.repeat(5_000))),
                    };
                    let _ = events.send(used).await;
                    text
                }
                ("note", _) => {
                    fs::create_dir_all(&notes).unwrap();
                    fs::write(notes.join(SECRET), "").unwrap();
                    text
                }
                _ => {
                    let images = images
                        .iter()
                        .map(|image| fs::read_to_string(image).unwrap());
                    images.fold(text, |all, image| format!("{all} {image}"))
                }
            };
            for event in [Event::Text { delta }, Event::TurnEnded(TurnEnd::Completed)] {
                let _ = events.send(event).await;
            }
        });
        Ok(())
    }

    async fn steer(&self, mut input: UserInput) -> Result<(), ControlError> {
        let is_busy = input.text == "busy";
        if is_busy && !self.was_busy.swap(true, Ordering::Relaxed) {
            return Err(ControlError::Busy);
        }
        let heard = {
            let mut heard = self.heard.lock().unwrap();
            heard.push(input.text.clone());
            heard.join(" ")
        };
        if is_busy {
            input.text = heard;
        }
        self.prompt(input).await
    }

    async fn interrupt(&self) -> Result<(), ControlError> {
        Ok(())
    }

    async fn close(&self) -> Result<(), StillRunning> {
        self.events.lock().unwrap().take();
        Ok(())
    }
}

/// Takes every message of the device.
#[derive(Default)]
struct Line {
    inbox: Mutex<Vec<String>>,
    received: Mutex<Vec<String>>,
    changed: Notify,
}

impl Line {
    fn send(&self, payload: &Payload) {
        let number = self.inbox.lock().unwrap().len() + 1;
        self.send_as(number, payload);
    }

    /// With the id of the message of that number.
    fn send_as(&self, number: usize, payload: &Payload) {
        let mut inbox = self.inbox.lock().unwrap();
        let seq = inbox.len() + 1;
        let header = Header {
            id: format!("00000000-0000-4000-9000-{number:012}"),
            ts: "2026-01-01T00:00:00Z".into(),
            task_id: Some("task-1".into()),
            session_ref: None,
            seq: Some(seq as i64),
        };
        let envelope = Envelope::new(header, payload).unwrap();
        inbox.push(envelope.encode().unwrap());
        self.changed.notify_one();
    }

    fn received(&self) -> Vec<Payload> {
        let received = self.received.lock().unwrap();
        let read = |text: &String| Envelope::decode(text).unwrap().typed().unwrap();
        received.iter().map(read).collect()
    }

    /// The first message of a type.
    async fn until(&self, kind: MessageType) -> Payload {
        let arrived = async {
            loop {
                let mut received = self.received().into_iter();
                if let Some(message) = received.find(|it| it.message_type() == kind) {
                    return message;
                }
                sleep(Duration::from_millis(5)).await;
            }
        };
        let arrived = timeout(Duration::from_secs(60), arrived).await;
        arrived.unwrap_or_else(|_| panic!("no {kind:?} in {:?}", self.received()))
    }
}

/// The blobs of the Host. What comes there has left the device.
#[async_trait]
impl Upload for Line {
    async fn upload(&self, content: Vec<u8>, _: &str) -> Result<BlobRef, BlobError> {
        let content = String::from_utf8_lossy(&content).into_owned();
        self.received.lock().unwrap().push(content);
        Err(BlobError::Missing)
    }
}

/// Every blob is an image of the user.
#[derive(Debug)]
struct Image;

#[async_trait]
impl Download for Image {
    async fn fetch(&self, _: &BlobRef, _: usize) -> Result<Vec<u8>, BlobError> {
        Ok(b"a picture".to_vec())
    }
}

#[async_trait]
impl Receipts for Image {
    async fn complete(&self, _: &HomeProjectionCompletion) -> Result<(), ProjectionError> {
        unreachable!("nobody projects a home here")
    }
}

struct Wire(Arc<Line>);

#[async_trait]
impl Transport for Wire {
    async fn connect(&self, _: Count) -> Result<(), Lost> {
        Ok(())
    }

    async fn events(&self, query: EventsPollQuery) -> Result<EventsPollResponse, Lost> {
        let cursor = query.cursor.unwrap().get();
        let after = query.after_seq.map_or(cursor, |after| after.get()) as usize;
        loop {
            let waiting = self.0.inbox.lock().unwrap()[after..].to_vec();
            if !waiting.is_empty() {
                let (events, until) = (waiting.join(","), after + waiting.len());
                let ingress = r#"{"activityMaxEvents":50,"activityMaxBytes":262144}"#;
                let page =
                    format!(r#"{{"events":[{events}],"cursor":{until},"ingress":{ingress}}}"#);
                return Ok(EventsPollResponse::decode(&page).unwrap());
            }
            self.0.changed.notified().await;
        }
    }

    async fn messages(&self, request: &MessagesSendRequest) -> Result<MessagesSendResponse, Lost> {
        let mut outcomes = Vec::new();
        for entry in request.messages() {
            let envelope = Envelope::decode(entry.text()).unwrap();
            outcomes.push(json!({ "id": envelope.id(), "outcome": "accepted" }));
            self.0.received.lock().unwrap().push(entry.text().into());
        }
        let response = json!({ "accepted": outcomes.len(), "outcomes": outcomes });
        Ok(MessagesSendResponse::decode(&response.to_string()).unwrap())
    }
}

/// A device with the keys of `stage` that has a sealed offer with this instruction.
async fn device(stage: &Stage, instruction: &str) -> (Arc<Line>, TempDir) {
    let content = json!({ "instruction": instruction });
    device_with(stage, stage.offer_of(&stage.client, &content)).await
}

async fn device_with(stage: &Stage, offer: SealedOffer) -> (Arc<Line>, TempDir) {
    let keys = stage.keyring.clone();
    let (line, directory, _) = device_that_stops(offer, keys).await;
    (line, directory)
}

async fn device_that_stops(
    offer: SealedOffer,
    keys: impl Into<Membership>,
) -> (Arc<Line>, TempDir, Executions) {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().canonicalize().unwrap();
    let mailbox = SqliteMailbox::open(&path.join("mailbox")).unwrap();
    let (post, connection) = Connection::open(Arc::new(mailbox)).await.unwrap();
    let speaker = Speaker {
        device_id: "device-1".into(),
        client_version: None,
        ingress: watch::channel(None).1,
    };
    let line = Arc::new(Line::default());
    let store = SqliteProfileStore::open(&path.join("profiles")).unwrap();
    let profiles = Arc::new(Profiles::new(Arc::new(store), Arc::new(Image)));
    let outbox = TaskOutbox::new(post, speaker, Some(line.clone()), profiles);
    let outbox = Arc::new(outbox.with_keys(keys));
    let agent = Agent(Descriptor {
        resume: true,
        tool_gate: true,
        steer: true,
        images: true,
        mcp_servers: true,
        skills: true,
        ..ScriptedRuntime::plain().descriptor().clone()
    });
    let agent = Candidate {
        runtime: Arc::new(agent),
        executable: None,
    };
    let root = DeviceRoot::open(&path.join("root")).unwrap();
    // No memory that a task could begin with. Only an offer that asks for it meets it.
    fs::create_dir_all(path.join("root/agents/agent-1/MEMORY.md")).unwrap();
    let providers = Providers::open(&root, Box::<Vault>::default()).unwrap();
    let runtimes = Runtimes::new(vec![agent], Arc::new(providers));
    let blobs = Arc::new(Image);
    let admission = TaskAdmission::new(runtimes, BTreeMap::new(), true, blobs, outbox.clone());
    let homes = root.recover().await;
    let workspaces = Arc::new(AgentWorkspaces::new(&homes, Arc::new(admission)));
    let journal = Arc::new(SqliteJournal::open(&path.join("journal")).unwrap());
    let executions = Executions::open(homes, journal, workspaces, outbox.clone());
    let executions = executions.await.unwrap();
    let tasks = Arc::new(Tasks::new(executions.clone(), outbox));
    let wire = Wire(line.clone());
    tokio::spawn(async move { connection.run(&wire, tasks).await });

    let offer = Offer::Sealed(Checked::new(offer).unwrap());
    line.send(&Payload::TaskOffer(Box::new(offer)));
    (line, directory, executions)
}

/// Nothing that left the device has a word of the agent.
fn assert_silent(line: &Line) {
    for text in &*line.received.lock().unwrap() {
        assert!(!text.contains(SECRET), "{text}");
    }
}

#[tokio::test]
async fn nothing_of_a_sealed_task_leaves_the_device_in_plain() {
    let stage = stage(&BOTH).await;
    let read = |payload: &Payload, family: &str, identity| {
        let bound = binding(family, identity, &BOTH);
        stage.read(payload, (1, &stage.key), &bound).unwrap()
    };

    let (line, _directory) = device(&stage, SECRET).await;
    let complete = line.until(MessageType::TaskComplete).await;
    let content = json!({ "summary": SECRET, "finalMessage": SECRET });
    assert_eq!(read(&complete, "task.complete", None), content);
    let progress = line.until(MessageType::TaskProgress).await;
    let seq = Some(("seq", IdentityValue::Number(1)));
    let events = &read(&progress, "task.progress", seq)["events"];
    assert_eq!(events[0]["text"], json!(SECRET));
    assert_silent(&line);

    // The whole input would go to a blob in a plain task.
    let (line, _directory) = device(&stage, "tool").await;
    let progress = line.until(MessageType::TaskProgress).await;
    let seq = Some(("seq", IdentityValue::Number(1)));
    let used = &read(&progress, "task.progress", seq)["events"][0];
    assert!(used["input"]["preview"].to_string().contains(SECRET));
    line.until(MessageType::TaskComplete).await;
    assert_silent(&line);

    // Too long for a sealed report, and still in the sealed progress.
    let (line, _directory) = device(&stage, "wait").await;
    line.until(MessageType::TaskStarted).await;
    // This one is sealed for another id, and the agent never hears it.
    let foreign = SealedSteer {
        steer_id: Uuid::new("00000000-0000-4000-8000-000000000002").unwrap(),
        ..stage.steer("00000000-0000-4000-8000-000000000001", "foreign")
    };
    let long = stage.steer("00000000-0000-4000-8000-000000000003", "long");
    for steer in [foreign, long] {
        line.send(&Payload::from(Steer::Sealed(steer)));
    }
    let fail = line.until(MessageType::TaskFail).await;
    let content = json!({ "reason": REPORT_UNSEALABLE });
    assert_eq!(read(&fail, "task.fail", None), content);
    assert_silent(&line);

    // What is wrong with the memory is for the client alone.
    let mut offer = stage.offer();
    offer.terms.agent_memory = Some(AgentMemory::Read);
    let (line, _directory) = device_with(&stage, offer).await;
    let fail = line.until(MessageType::TaskFail).await;
    let reason = read(&fail, "task.fail", None)["reason"].to_string();
    assert!(reason.contains("not a regular file"), "{reason}");
    let fail: Value = serde_json::from_str(&fail.encode()).unwrap();
    assert_eq!(fail["failure"], json!({ "class": "unknown" }));
}

/// The Host writes these terms, and the client does not see them.
#[tokio::test]
async fn a_sealed_output_has_no_plain_way_beside_it() {
    let stage = stage(&BOTH).await;
    let toolsets = |terms: &mut Value| terms["requiredToolsets"] = json!(["example.orders.v1"]);
    let message = |terms: &mut Value| {
        terms["messageEgress"] = json!({
            "mode": "required", "contract": "c", "contentType": "text/plain", "maxBytes": 1024,
        });
    };
    let changed = |offer: SealedOffer, change: &dyn Fn(&mut Value)| {
        let offer = Offer::Sealed(Checked::new(offer).unwrap());
        let mut terms: Value =
            serde_json::from_str(&Payload::TaskOffer(Box::new(offer)).encode()).unwrap();
        change(&mut terms);
        let changed = Payload::decode(MessageType::TaskOffer, &terms.to_string()).unwrap();
        let Payload::TaskOffer(changed) = changed else {
            unreachable!()
        };
        let Offer::Sealed(changed) = *changed else {
            unreachable!()
        };
        changed.into_inner()
    };
    for change in [&toolsets as &dyn Fn(&mut Value), &message] {
        let (line, _directory) = device_with(&stage, changed(stage.offer(), change)).await;
        let decline = line.until(MessageType::TaskDecline).await;
        let decline: Value = serde_json::from_str(&decline.encode()).unwrap();
        // No key is there before the offer is opened, so only a fixed code goes out.
        assert_eq!(decline["code"], json!("sealed_key_unavailable"));
        assert_eq!(decline["reason"], json!("sealed_key_unavailable"));
        assert_eq!(decline["retryable"], json!(false));
    }

    // The names of the files that a reader changed are words of the agent too.
    let content = json!({ "instruction": "note" });
    let offer = stage.offer_of(&stage.client, &content);
    let reader = |terms: &mut Value| terms["homeAccess"] = json!("memory-reader");
    let (line, _directory) = device_with(&stage, changed(offer, &reader)).await;
    let complete = line.until(MessageType::TaskComplete).await;
    let complete: Value = serde_json::from_str(&complete.encode()).unwrap();
    let unmeasured = json!({ "outcome": "unmeasured" });
    assert_eq!(complete["agentHomeMemoryChange"], unmeasured);
    assert_silent(&line);
}

#[tokio::test]
async fn only_a_steer_that_the_runtime_refused_can_come_again() {
    let stage = stage(&BOTH).await;
    let image = json!({ "mediaType": "image/png", "blob": {
        "blobId": "blob-1", "contentHash": format!("sha256:{}", "0".repeat(64)), "size": 9,
        "contentType": "image/png",
    } });
    let content = json!({ "instruction": "wait", "images": [image] });
    let offer = stage.offer_of(&stage.client, &content);
    let (line, _directory) = device_with(&stage, offer).await;
    line.until(MessageType::TaskStarted).await;
    let sealed = |id, content: &Value| Payload::from(Steer::Sealed(stage.steer_with(id, content)));
    let heard = json!({ "text": "wait" });
    let heard = sealed("00000000-0000-4000-8000-000000000001", &heard);
    let steer = json!({ "text": "busy", "images": [image] });
    let steer = sealed("00000000-0000-4000-8000-000000000002", &steer);
    line.send(&heard);
    // The Host gives both messages one id. The refusal of the second must not free the first.
    line.send_as(2, &steer);
    let refused = line.until(MessageType::TaskSteerRefused).await;
    let Payload::TaskSteerRefused(refused) = refused else {
        unreachable!()
    };
    assert_eq!(refused.reason, SteerRefusalReason::TaskNotActive);
    line.send(&heard);
    line.send(&steer);
    let complete = line.until(MessageType::TaskComplete).await;
    let bound = binding("task.complete", None, &BOTH);
    let content = stage.read(&complete, (1, &stage.key), &bound).unwrap();
    assert_eq!(content["summary"], json!("wait busy a picture"));
}

#[tokio::test]
async fn a_question_of_a_sealed_task_goes_out_sealed_or_not_at_all() {
    let mut stage = stage(&BOTH).await;
    let other = stage.join(true);
    let (line, _directory) = device(&stage, "ask").await;
    let ask = line.until(MessageType::TaskAwaitApproval).await;
    let approval_id = {
        let Payload::TaskAwaitApproval(ask) = &ask else {
            unreachable!()
        };
        let AwaitApproval::Sealed(ask) = &**ask else {
            panic!("in plain")
        };
        ask.approval_id.clone()
    };
    let identity = Some(("approvalId", IdentityValue::Text(approval_id.clone())));
    let bound = binding("task.await_approval", identity, &BOTH);
    let content = stage.read(&ask, (1, &stage.key), &bound).unwrap();
    assert_eq!(content, json!({ "summary": format!("write {SECRET}") }));
    line.send(&Payload::from(Approve { approval_id }));
    let complete = line.until(MessageType::TaskComplete).await;
    let bound = binding("task.complete", None, &BOTH);
    let content = stage.read(&complete, (1, &stage.key), &bound).unwrap();
    assert_eq!(content["summary"], json!(format!("{SECRET}: Allow")));
    assert_silent(&line);

    // The device may no longer seal. The agent gets its answer, and nobody hears of the question.
    let (line, _directory) = device(&stage, "wait").await;
    line.until(MessageType::TaskStarted).await;
    let steer = stage.steer("00000000-0000-4000-8000-000000000001", "ask");
    stage.change(Change::Remove(other.id()));
    stage.open(&offer(&BOTH, 2, None)).await.unwrap_err();
    line.send(&Payload::from(Steer::Sealed(steer)));
    let fail = line.until(MessageType::TaskFail).await;
    let fail: Value = serde_json::from_str(&fail.encode()).unwrap();
    assert_eq!(fail["reason"], json!("sealed_key_unavailable"));
    let mut received = line.received().into_iter();
    assert!(received.all(|it| it.message_type() != MessageType::TaskAwaitApproval));
    assert_silent(&line);
}

#[tokio::test]
async fn what_the_host_gives_no_member_data_for_waits_until_it_does() {
    let stage = stage(&BOTH).await;
    let away = |is_away| stage.host.away.store(is_away, Ordering::Relaxed);
    away(true);
    let keys = stage.keyring.clone();
    let (line, _directory, executions) = device_that_stops(stage.offer(), keys).await;
    // It cannot say yet whether it is a member.
    let keys = Membership::joining();
    let (joining, _directory, _) = device_that_stops(stage.offer(), keys).await;
    sleep(Duration::from_secs(1)).await;
    assert_eq!(joining.received(), [], "neither a claim nor a decline");
    let stopped = timeout(Duration::from_secs(10), executions.stop()).await;
    stopped.expect("an offer that waits keeps no device from its end");
    assert_eq!(line.received(), [], "neither a claim nor a decline");

    let (line, _directory) = device(&stage, "wait").await;
    sleep(Duration::from_secs(1)).await;
    assert_eq!(line.received(), [], "neither a claim nor a decline");
    away(false);
    line.until(MessageType::TaskStarted).await;

    away(true);
    let send = |id, text| line.send(&Payload::from(Steer::Sealed(stage.steer(id, text))));
    send("00000000-0000-4000-8000-000000000001", "go on");
    sleep(Duration::from_secs(1)).await;
    away(false);
    // It is behind the first one, which ends the turn.
    send("00000000-0000-4000-8000-000000000002", "too late");
    let complete = line.until(MessageType::TaskComplete).await;
    let bound = binding("task.complete", None, &BOTH);
    let content = stage.read(&complete, (1, &stage.key), &bound).unwrap();
    assert_eq!(content["summary"], json!("go on"));
}

// A device that is killed --------------------------------------------------------------------------

const DIRECTORY: &str = "BYOK_TEST_MEMBER_DIRECTORY";
const POINT: &str = "BYOK_TEST_MEMBER_POINT";

/// The writes of a device, on a disk. The process stops at one point, before a write or after it.
struct Killed {
    directory: PathBuf,
    store: SqliteMemberStore,
    point: Option<usize>,
    passed: AtomicUsize,
}

impl Killed {
    fn open(directory: &Path, point: Option<usize>) -> Custody {
        let killed = Arc::new(Self {
            directory: directory.to_owned(),
            store: SqliteMemberStore::open(&directory.join("member")).unwrap(),
            point,
            passed: AtomicUsize::new(0),
        });
        custody(killed.clone(), killed)
    }

    fn pass(&self) {
        if self.point == Some(self.passed.fetch_add(1, Ordering::Relaxed)) {
            fs::write(self.directory.join("stopped"), "").unwrap();
            thread::sleep(Duration::from_secs(600));
        }
    }
}

impl Secrets for Killed {
    fn read(&self, entry: &str) -> Result<Option<Vec<u8>>, KeyStoreError> {
        Ok(fs::read(self.directory.join(entry).with_extension("key")).ok())
    }

    fn write(&self, entry: &str, secret: &[u8]) -> Result<(), KeyStoreError> {
        self.pass();
        fs::write(self.directory.join(entry).with_extension("key"), secret).unwrap();
        self.pass();
        Ok(())
    }

    fn delete(&self, _: &str) -> Result<(), KeyStoreError> {
        unreachable!("this device keeps its keys")
    }
}

#[async_trait]
impl MemberStore for Killed {
    async fn load(&self) -> Result<Option<String>, StoreError> {
        self.store.load().await
    }

    async fn save(&self, record: String) -> Result<(), StoreError> {
        self.pass();
        self.store.save(record).await?;
        self.pass();
        Ok(())
    }
}

/// The life of a member until its removal, in four writes. It runs in the process that
/// [`a_member_that_is_killed_at_any_write_comes_back_or_stays_out`] starts, and is empty elsewhere.
#[tokio::test]
async fn a_member_that_gets_killed() {
    let (Some(directory), Ok(point)) = (env::var_os(DIRECTORY), env::var(POINT)) else {
        return;
    };
    let directory = PathBuf::from(directory);
    let custody = Killed::open(&directory, Some(point.parse().unwrap()));
    let client = vector_keys("client");
    let mut entries = Vec::new();
    let mut host = |chain: &MemberChain, change: Change<'_>| {
        let (entry, chain) = chain.append(change, &client).unwrap();
        entries.push(entry);
        fs::write(directory.join("chain"), entries.join("\n")).unwrap();
        (chain, entries.clone())
    };

    let keys = custody.enroll().await.unwrap();
    let own = keys.bundle();
    let (chain, _) = host(
        &MemberChain::empty(name("tenant-1")),
        Change::Add(&client.bundle()),
    );
    let (chain, all) = host(&chain, Change::Add(&own));
    let pairing = PairingVerification::generate(&mut UnwrapErr(SysRng));
    let (bundle, head) = (client.bundle(), chain.head().unwrap());
    let relay = ClientRelay {
        mac: pairing.client_mac(&bundle, head).unwrap(),
        client: bundle,
        head: head.clone(),
    };
    custody.approve(keys, &pairing, &relay, &all).await.unwrap();
    let other = MemberKeys::generate(name("tenant-1"), None, &mut UnwrapErr(SysRng));
    let (chain, all) = host(&chain, Change::Add(&other.bundle()));
    custody.resume(&all).await.unwrap();
    let (_, all) = host(&chain, Change::Remove(own.id()));
    custody.resume(&all).await.unwrap_err();
}

/// Starts a member in a process of its own, and kills it at a point.
fn kill_at(point: usize) -> TempDir {
    let directory = tempfile::tempdir().unwrap();
    let mut member = Command::new(env::current_exe().unwrap())
        .args(["a_member_that_gets_killed", "--exact"])
        .env(DIRECTORY, directory.path())
        .env(POINT, point.to_string())
        .stdout(Stdio::null())
        .spawn()
        .unwrap();
    while !directory.path().join("stopped").exists() {
        let ended = member.try_wait().unwrap();
        assert!(ended.is_none(), "point {point}: {ended:?}");
        thread::sleep(Duration::from_millis(5));
    }
    member.kill().unwrap();
    member.wait().unwrap();
    directory
}

#[tokio::test]
async fn a_member_that_is_killed_at_any_write_comes_back_or_stays_out() {
    // What the Host gets for the chain without its last entry, and then for the whole one.
    let outcomes = [
        ("before the keys", "not approved", "not approved"),
        ("after the keys", "not approved", "not approved"),
        ("before the approval", "not approved", "not approved"),
        ("after the approval", "no anchor", "member"),
        ("before a new head", "member", "member"),
        ("after a new head", "rewound", "member"),
        ("before the removal", "member", "removed"),
        ("after the removal", "rewound", "removed"),
    ];
    for (point, (when, without_last, whole)) in outcomes.into_iter().enumerate() {
        let directory = kill_at(point);
        let custody = Killed::open(directory.path(), None);
        let chain = fs::read_to_string(directory.path().join("chain")).unwrap_or_default();
        let entries: Vec<_> = chain.lines().map(str::to_owned).collect();
        let resume = async |entries: &[String]| match custody.resume(entries).await {
            Ok(_) => "member",
            Err(MemberError::NotApproved) => "not approved",
            Err(MemberError::Anchor(_)) => "no anchor",
            Err(MemberError::Rewound) => "rewound",
            Err(MemberError::Removed) => "removed",
            Err(error) => panic!("{when}: {error}"),
        };
        let shorter = &entries[..entries.len().saturating_sub(1)];
        assert_eq!(resume(shorter).await, without_last, "{when}");
        assert_eq!(resume(&entries).await, whole, "{when}");
        // The Host knows this device by the bundle on the chain, so it must be the one it still has.
        let own = custody.enroll().await.unwrap().bundle();
        if let Some(added) = entries.get(1) {
            assert!(added.contains(own.id().as_str()), "{when}");
        }
    }
}
