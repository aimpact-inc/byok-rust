//! Host-side `0..=1` head tool approval persistence, races, cancellation atomicity, real
//! `byok-device` round-trip, SQLite subprocess `SIGKILL` recovery, and optional Postgres parity.
#![allow(clippy::unwrap_used)]

mod support;

use async_trait::async_trait;
use byok_device::admission::TaskAdmission;
use byok_device::connection::{HttpTransport, Introduction};
use byok_device::executions::{Executions, Unacknowledged};
use byok_device::home::DeviceRoot;
use byok_device::identity::{Identity, Secrets, Settings as DeviceSettings};
use byok_device::mailbox::{Answer as DeviceAnswer, Connection, Halt, Incoming, Receiver};
use byok_device::providers::Providers;
use byok_device::runtimes::{Candidate, Runtimes};
use byok_device::tasks::{CAPABILITIES, TaskOutbox, Tasks};
use byok_device::workspaces::AgentWorkspaces;
use byok_host::http::{Settings, Watch};
use byok_host::runs::{
    Added, ApprovalError, ApprovalEvent, ApprovalVerdict, Followed, Follower, Runs,
};
use byok_kernel::approval::Refusal as ApprovalRefusal;
use byok_kernel::{AttemptId, Executor, InstallationId, TenantId};
use byok_platform::key_store::KeyStoreError;
use byok_runtime::testing::ScriptedRuntime;
use byok_runtime::{
    Control, ControlError, Descriptor, Found, Launch, OpenError, Runtime, Session, SessionRef,
    StillRunning, ToolCall, ToolGate, UserInput, Verdict as RuntimeVerdict,
};
use byok_store::runs::{RowChange, RowCheck, RunStore, write_rows};
use byok_store::{
    Applied, AttemptStore, FileBlobs, Mail, PostgresStore, SqliteJournal, SqliteMailbox,
    SqliteProfileStore, SqliteStore, StoreError,
};
use byok_wire::v9::common::ClientVersion;
use byok_wire::v9::conn::Inventory;
use byok_wire::v9::http::DeviceName;
use byok_wire::v9::lifecycle::AwaitApproval;
use byok_wire::v9::{Envelope, List, MessageType, Payload};
use http::StatusCode;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::io::Read as _;
use std::path::Path;
use std::process::{Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use support::server::Coordinator;
use support::{BLOBS, Device, Host, PRODUCT, START, attempt, message, run_id, tenant};
use tempfile::TempDir;
use tokio_postgres::{Config, NoTls};

fn claim(number: u8, task: &str, device: &Device) -> Value {
    message(number, "task.claim", task, json!({ "deviceId": device.id }))
}

fn start(number: u8, task: &str) -> Value {
    message(number, "task.started", task, json!({}))
}

fn await_msg(number: u8, task: &str, approval_id: &str, summary: &str) -> Value {
    let mut frame = message(number, "task.await_approval", task, json!({}));
    frame["payload"] = json!({ "approvalId": approval_id, "summary": summary });
    frame
}

fn resolved_msg(number: u8, task: &str, approval_id: &str, decision: &str) -> Value {
    let mut frame = message(number, "task.approval_resolved", task, json!({}));
    frame["payload"] = json!({
        "approvalId": approval_id,
        "decision": decision,
        "resolvedBy": "local",
        "at": "2027-01-15T08:00:05.000Z",
    });
    frame
}

async fn running_task(host: &Host, run: &str, seed: u8) -> Device {
    let device = host.pair("a", seed).await;
    host.offer("a", run, &device.id).await;
    let task = format!("{run}.1");
    assert_eq!(
        host.outcome_of(&device, claim(1, &task, &device)).await,
        "accepted -"
    );
    assert_eq!(
        host.outcome_of(&device, start(2, &task)).await,
        "accepted -"
    );
    device
}

async fn events_json(host: &Host, device: &Device, query: &str) -> Value {
    let (status, raw) = host.poll(device, query).await;
    assert_eq!(status, StatusCode::OK, "{raw}");
    serde_json::from_str(&raw).unwrap()
}

fn event_payload(event: &Value) -> Value {
    event["payload"].clone()
}

async fn verify_core_lifecycle(host: &Host) {
    let owner = tenant("a");
    let device = running_task(host, "seq", 1).await;
    let run = run_id("seq");
    let task = attempt("seq.1");

    // Duplicate await replays; distinct approval_id while waiting is refused.
    let first = await_msg(3, "seq.1", "a1", "run bash ls");
    assert_eq!(host.outcome_of(&device, first.clone()).await, "accepted -");
    assert_eq!(host.outcome_of(&device, first).await, "duplicate -");
    assert_eq!(
        host.outcome_of(&device, await_msg(4, "seq.1", "a2", "second"))
            .await,
        "rejected state_conflict"
    );
    let pending = host
        .app
        .runs
        .pending_approval(&owner, &run)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(pending.attempt, task);
    assert_eq!(pending.approval_id.as_str(), "a1");
    match pending.request {
        AwaitApproval::Plain(plain) => assert_eq!(plain.summary, "run bash ls"),
        AwaitApproval::Sealed(_) => panic!("expected plain request"),
    }

    // Host decides a1; replay returns Replayed; conflicting verdict returns Conflict.
    assert_eq!(
        host.app
            .runs
            .decide_approval(&owner, &task, "a1", ApprovalVerdict::Approve, START + 10)
            .await
            .unwrap(),
        Applied::Committed
    );
    assert_eq!(
        host.app
            .runs
            .decide_approval(&owner, &task, "a1", ApprovalVerdict::Approve, START + 20)
            .await
            .unwrap(),
        Applied::Replayed
    );
    assert!(matches!(
        host.app
            .runs
            .decide_approval(
                &owner,
                &task,
                "a1",
                ApprovalVerdict::Reject {
                    reason: Some("no".into()),
                },
                START + 20,
            )
            .await,
        Err(ApprovalError::Refused(ApprovalRefusal::Conflict))
    ));
    assert!(
        host.app
            .runs
            .pending_approval(&owner, &run)
            .await
            .unwrap()
            .is_none()
    );
    // Repeated await after decide still replays.
    assert_eq!(
        host.outcome_of(&device, await_msg(5, "seq.1", "a1", "run bash ls"))
            .await,
        "duplicate -"
    );

    // Advance head to a2 before polling a1: events still render a1 deterministically.
    assert_eq!(
        host.outcome_of(&device, await_msg(6, "seq.1", "a2", "write file"))
            .await,
        "accepted -"
    );
    let poll_first = events_json(host, &device, "cursor=1").await;
    let poll_again = events_json(host, &device, "cursor=1").await;
    assert_eq!(poll_first, poll_again);
    let events = poll_first["events"].as_array().unwrap();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0]["type"], "task.approve");
    assert_eq!(events[0]["task_id"], "seq.1");
    assert_eq!(event_payload(&events[0]), json!({ "approvalId": "a1" }));
    assert_eq!(poll_first["cursor"], 2);

    // Late retry of a1 after a2 took the head slot still replays via settled history.
    assert_eq!(
        host.outcome_of(&device, await_msg(7, "seq.1", "a1", "run bash ls"))
            .await,
        "duplicate -"
    );

    // Local resolve of a2 followed by Host decide of same/different polarity and then a3.
    let resolve_a2 = resolved_msg(8, "seq.1", "a2", "reject");
    assert_eq!(
        host.outcome_of(&device, resolve_a2.clone()).await,
        "accepted -"
    );
    assert_eq!(host.outcome_of(&device, resolve_a2).await, "duplicate -");
    assert!(matches!(
        host.app
            .runs
            .decide_approval(&owner, &task, "a2", ApprovalVerdict::Approve, START + 30)
            .await,
        Err(ApprovalError::Refused(ApprovalRefusal::Conflict))
    ));
    assert_eq!(
        host.app
            .runs
            .decide_approval(
                &owner,
                &task,
                "a2",
                ApprovalVerdict::Reject {
                    reason: Some("same polarity".into()),
                },
                START + 30,
            )
            .await
            .unwrap(),
        Applied::Replayed
    );
    assert_eq!(
        host.outcome_of(&device, await_msg(9, "seq.1", "a3", "third"))
            .await,
        "accepted -"
    );
    assert_eq!(
        host.app
            .runs
            .pending_approval(&owner, &run)
            .await
            .unwrap()
            .unwrap()
            .approval_id
            .as_str(),
        "a3"
    );

    // Race: Host decides a3=Approve, then device reports local Reject before polling.
    assert_eq!(
        host.app
            .runs
            .decide_approval(&owner, &task, "a3", ApprovalVerdict::Approve, START + 40)
            .await
            .unwrap(),
        Applied::Committed
    );
    let resolve_a3 = resolved_msg(10, "seq.1", "a3", "reject");
    assert_eq!(
        host.outcome_of(&device, resolve_a3.clone()).await,
        "accepted -"
    );
    assert_eq!(host.outcome_of(&device, resolve_a3).await, "duplicate -");
    let skipped = events_json(host, &device, "cursor=2").await;
    assert_eq!(skipped["events"].as_array().unwrap().len(), 0);
    assert_eq!(skipped["cursor"], 3);
}

#[tokio::test]
async fn approval_lifecycle_sqlite_with_cancel_revocation_and_sealed_request() {
    let mut host = Host::new();
    host.app.settings = Settings {
        hold_ms: 0,
        ..Settings::default()
    };
    verify_core_lifecycle(&host).await;

    let owner = tenant("a");
    let other_owner = tenant("b");
    let device = running_task(&host, "cancel-open", 2).await;
    let run = run_id("cancel-open");
    let task = attempt("cancel-open.1");

    // Pre-running refusal: Offered attempt rejects await_approval.
    let early_device = host.pair("a", 10).await;
    host.offer("a", "offered-only", &early_device.id).await;
    assert_eq!(
        host.outcome_of(
            &early_device,
            await_msg(3, "offered-only.1", "o1", "too early")
        )
        .await,
        "rejected state_conflict"
    );

    // Cancel closes an open waiting approval atomically.
    assert_eq!(
        host.outcome_of(&device, await_msg(4, "cancel-open.1", "c1", "rm file"))
            .await,
        "accepted -"
    );
    assert!(
        host.app
            .runs
            .pending_approval(&owner, &run)
            .await
            .unwrap()
            .is_some()
    );
    // Tenant isolation: tenant b cannot decide tenant a's approval.
    assert!(matches!(
        host.app
            .runs
            .decide_approval(&other_owner, &task, "c1", ApprovalVerdict::Approve, START)
            .await,
        Err(ApprovalError::NotFound)
    ));
    host.app
        .runs
        .cancel(&owner, &run, "stopped".into(), START + 50)
        .await
        .unwrap();
    assert!(
        host.app
            .runs
            .pending_approval(&owner, &run)
            .await
            .unwrap()
            .is_none()
    );
    assert!(matches!(
        host.app
            .runs
            .decide_approval(&owner, &task, "c1", ApprovalVerdict::Approve, START + 51)
            .await,
        Err(ApprovalError::Refused(ApprovalRefusal::AttemptClosed))
    ));
    assert_eq!(
        host.outcome_of(&device, await_msg(5, "cancel-open.1", "c2", "late"))
            .await,
        "rejected state_conflict"
    );

    // Cancel before any approval writes a Closed tombstone so late await is refused.
    let empty_device = running_task(&host, "cancel-empty", 11).await;
    host.app
        .runs
        .cancel(&owner, &run_id("cancel-empty"), "done".into(), START + 60)
        .await
        .unwrap();
    assert_eq!(
        host.outcome_of(&empty_device, await_msg(8, "cancel-empty.1", "e1", "ghost"))
            .await,
        "rejected state_conflict"
    );

    // Decided approval whose Mail::Row is still unpolled is skipped after cancel.
    let decided_device = running_task(&host, "cancel-decided", 12).await;
    assert_eq!(
        host.outcome_of(
            &decided_device,
            await_msg(11, "cancel-decided.1", "d1", "ok?")
        )
        .await,
        "accepted -"
    );
    assert_eq!(
        host.app
            .runs
            .decide_approval(
                &owner,
                &attempt("cancel-decided.1"),
                "d1",
                ApprovalVerdict::Approve,
                START + 70,
            )
            .await
            .unwrap(),
        Applied::Committed
    );
    let before_cancel = events_json(&host, &decided_device, "cursor=0").await;
    let cancel_seq = before_cancel["events"]
        .as_array()
        .unwrap()
        .iter()
        .find(|ev| ev["type"] == "task.approve")
        .unwrap()["seq"]
        .as_u64()
        .unwrap();
    host.app
        .runs
        .cancel(
            &owner,
            &run_id("cancel-decided"),
            "abort".into(),
            START + 71,
        )
        .await
        .unwrap();
    let after_cancel = events_json(
        &host,
        &decided_device,
        &format!("cursor={}", cancel_seq - 1),
    )
    .await;
    assert!(
        after_cancel["events"]
            .as_array()
            .unwrap()
            .iter()
            .all(|ev| ev["type"] != "task.approve")
    );

    // SealedAwaitApproval passes through opaquely.
    let sealed_dev = running_task(&host, "sealed-run", 3).await;
    let golden = include_str!("../../byok-wire/tests/golden/v9.envelopes.ndjson");
    let line = golden
        .lines()
        .find(|line| {
            line.contains(r#""type":"task.await_approval""#) && line.contains(r#""sealed":{"v":2"#)
        })
        .unwrap();
    let mut sealed: Value = serde_json::from_str(line).unwrap();
    sealed["task_id"] = json!("sealed-run.1");
    let expected_payload = sealed["payload"].clone();
    assert_eq!(host.outcome_of(&sealed_dev, sealed).await, "accepted -");
    let pending = host
        .app
        .runs
        .pending_approval(&owner, &run_id("sealed-run"))
        .await
        .unwrap()
        .unwrap();
    let encoded_back: Value =
        serde_json::from_str(&Payload::from(pending.request).encode()).unwrap();
    assert!(matches!(
        Payload::decode(MessageType::TaskAwaitApproval, &encoded_back.to_string()).unwrap(),
        Payload::TaskAwaitApproval(ask) if matches!(*ask, AwaitApproval::Sealed(_))
    ));
    assert_eq!(encoded_back, expected_payload);
    assert_eq!(
        host.app
            .runs
            .decide_approval(
                &owner,
                &attempt("sealed-run.1"),
                pending.approval_id.as_str(),
                ApprovalVerdict::Reject {
                    reason: Some("policy denied".into()),
                },
                START + 80,
            )
            .await
            .unwrap(),
        Applied::Committed
    );
    let polled = events_json(&host, &sealed_dev, "cursor=1").await;
    let reject = &polled["events"][0];
    assert_eq!(reject["type"], "task.reject");
    assert_eq!(
        event_payload(reject),
        json!({
            "approvalId": pending.approval_id.as_str(),
            "reason": "policy denied",
        })
    );

    // Revocation closes open approval rows atomically.
    let revoked = running_task(&host, "rev-run", 4).await;
    assert_eq!(
        host.outcome_of(&revoked, await_msg(3, "rev-run.1", "rv1", "need ok"))
            .await,
        "accepted -"
    );
    let installation = InstallationId::new(&*revoked.id).unwrap();
    assert!(host.app.revoke(&owner, &installation).await.unwrap());
    assert!(
        host.app
            .runs
            .pending_approval(&owner, &run_id("rev-run"))
            .await
            .unwrap()
            .is_none()
    );
    assert!(matches!(
        host.app
            .runs
            .decide_approval(
                &owner,
                &attempt("rev-run.1"),
                "rv1",
                ApprovalVerdict::Approve,
                START + 90,
            )
            .await,
        Err(ApprovalError::Refused(ApprovalRefusal::AttemptClosed))
    ));
}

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

#[derive(Debug)]
struct GatedAgent {
    inner: ScriptedRuntime,
    verdicts: Arc<Mutex<Vec<RuntimeVerdict>>>,
}

#[derive(Debug)]
struct GatedControl {
    control: Arc<dyn Control>,
    gate: Arc<dyn ToolGate>,
    verdicts: Arc<Mutex<Vec<RuntimeVerdict>>>,
}

#[async_trait]
impl Runtime for GatedAgent {
    fn descriptor(&self) -> &Descriptor {
        self.inner.descriptor()
    }

    async fn probe(&self, launch: Launch) -> Result<Found, OpenError> {
        self.inner.probe(launch).await
    }

    async fn start(&self, launch: Launch) -> Result<Session, OpenError> {
        let gate = launch.tool_gate.clone().unwrap();
        let Session { control, events } = self.inner.start(launch).await?;
        Ok(Session {
            control: Arc::new(GatedControl {
                control,
                gate,
                verdicts: self.verdicts.clone(),
            }),
            events,
        })
    }
}

#[async_trait]
impl Control for GatedControl {
    fn session_ref(&self) -> SessionRef {
        self.control.session_ref()
    }

    async fn prompt(&self, input: UserInput) -> Result<(), ControlError> {
        for name in ["first_tool", "second_tool"] {
            let call = ToolCall {
                name: name.into(),
                arguments: r#"{"x":1}"#.into(),
            };
            let verdict = self.gate.authorize(&call).await;
            self.verdicts.lock().unwrap().push(verdict);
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

struct Watched {
    tasks: Tasks,
    answers: Mutex<Vec<(MessageType, DeviceAnswer)>>,
}

#[async_trait]
impl Receiver for Watched {
    async fn take(&self, incoming: Incoming) -> Result<(), Unacknowledged> {
        self.tasks.take(incoming).await
    }

    fn answered(&self, message: &Envelope, answer: DeviceAnswer) {
        self.answers
            .lock()
            .unwrap()
            .push((message.message_type(), answer));
        self.tasks.answered(message, answer);
    }
}

async fn wait_pending(
    runs: &Runs,
    owner: &byok_kernel::TenantId,
    run: &byok_kernel::RunId,
) -> String {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        if let Some(pending) = runs.pending_approval(owner, run).await.unwrap() {
            return pending.approval_id.as_str().to_owned();
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for pending approval"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn real_byok_device_approval_round_trip_and_watch_wakeup() {
    let coordinator = Coordinator::start().await;
    let host = &coordinator.host;
    let place = TempDir::new().unwrap();
    let place = place.path().canonicalize().unwrap();
    let settings = DeviceSettings {
        server_url: coordinator.server.clone(),
        product_id: PRODUCT.to_owned(),
        device_name: DeviceName::new("gated-device").unwrap(),
    };
    let root = DeviceRoot::open(&place.join("root")).unwrap();
    let identity = Arc::new(Identity::open(&root, settings, Box::<Memory>::default()).unwrap());
    identity.pair(&host.code("a").await).await.unwrap();

    let verdicts = Arc::new(Mutex::new(Vec::new()));
    let candidate = Candidate {
        runtime: Arc::new(GatedAgent {
            inner: ScriptedRuntime::new(Descriptor {
                id: Executor::new("pi").unwrap(),
                tool_gate: true,
                ..ScriptedRuntime::plain().descriptor().clone()
            }),
            verdicts: verdicts.clone(),
        }),
        executable: None,
    };
    let capabilities = CAPABILITIES.map(str::to_owned).to_vec();
    let introduction = Introduction {
        capabilities: List::new(capabilities).unwrap(),
        client_version: Some(ClientVersion::new("1.2.3").unwrap()),
        harnesses: Inventory::new(vec![]).unwrap(),
        runtime_unavailable: None,
        configured_toolsets: None,
    };
    let transport = HttpTransport::new(identity.clone(), introduction).unwrap();
    let store = SqliteMailbox::open(&place.join(transport.mailbox_file())).unwrap();
    let (post, connection) = Connection::open(Arc::new(store)).await.unwrap();
    let profiles = Arc::new(transport.profiles(Arc::new(
        SqliteProfileStore::open(&place.join(transport.profiles_file())).unwrap(),
    )));
    let outbox = Arc::new(TaskOutbox::new(
        post,
        transport.speaker(),
        Some(Arc::new(transport.blobs())),
        profiles,
    ));
    let providers = Providers::open(&root, Box::<Memory>::default()).unwrap();
    let runtimes = Runtimes::new(vec![candidate], Arc::new(providers));
    let admission = TaskAdmission::new(
        runtimes,
        BTreeMap::new(),
        true,
        Arc::new(transport.blobs()),
        outbox.clone(),
    );
    let homes = root.recover().await;
    let workspaces = Arc::new(AgentWorkspaces::new(&homes, Arc::new(admission)));
    let journal = SqliteJournal::open(&place.join(transport.journal_file())).unwrap();
    let executions = Executions::open(homes, Arc::new(journal), workspaces, outbox.clone())
        .await
        .unwrap();
    let receiver = Arc::new(Watched {
        tasks: Tasks::new(executions, outbox),
        answers: Mutex::default(),
    });
    let device_id = identity
        .installation()
        .unwrap()
        .device_id
        .as_str()
        .to_owned();
    let running = tokio::spawn({
        let receiver = receiver.clone();
        async move { connection.run(&transport, receiver).await }
    });

    let owner = tenant("a");
    let run = run_id("gated");
    let task = attempt("gated.1");
    host.offer("a", "gated", &device_id).await;
    let mut watch: Watch = host.app.watch(&owner, &run).await.unwrap().unwrap();
    let _initial = watch.next().await.unwrap();

    // First tool call: Approve. Verify Watch wakes up when task.await_approval commits.
    let first_id = wait_pending(&host.app.runs, &owner, &run).await;
    let woken = tokio::time::timeout(Duration::from_secs(5), watch.next())
        .await
        .unwrap()
        .unwrap();
    assert!(woken.is_some());
    assert_eq!(
        host.app
            .runs
            .decide_approval(
                &owner,
                &task,
                &first_id,
                ApprovalVerdict::Approve,
                START + 1
            )
            .await
            .unwrap(),
        Applied::Committed
    );

    // Second tool call: Reject with reason.
    let second_id = loop {
        let candidate_id = wait_pending(&host.app.runs, &owner, &run).await;
        if candidate_id != first_id {
            break candidate_id;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    assert_eq!(
        host.app
            .runs
            .decide_approval(
                &owner,
                &task,
                &second_id,
                ApprovalVerdict::Reject {
                    reason: Some("blocked by policy".into()),
                },
                START + 2,
            )
            .await
            .unwrap(),
        Applied::Committed
    );

    coordinator.completed("gated.1").await;
    assert_eq!(
        verdicts.lock().unwrap().clone(),
        vec![
            RuntimeVerdict::Allow,
            RuntimeVerdict::Deny {
                reason: "blocked by policy".into(),
            },
        ]
    );
    assert!(
        receiver
            .answers
            .lock()
            .unwrap()
            .iter()
            .filter(|(kind, _)| *kind == MessageType::TaskAwaitApproval)
            .all(|(_, answer)| *answer == DeviceAnswer::Accepted)
    );
    assert!(
        host.app
            .runs
            .pending_approval(&owner, &run)
            .await
            .unwrap()
            .is_none()
    );

    let installation = InstallationId::new(&*device_id).unwrap();
    assert!(host.app.revoke(&owner, &installation).await.unwrap());
    let halt = tokio::time::timeout(Duration::from_secs(20), running)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(halt, Halt::Revoked);
}

const CHILD_DB: &str = "BYOK_TEST_APPROVAL_SQLITE_DIR";

fn sqlite_host(dir: &Path) -> Host {
    let store = Arc::new(SqliteStore::open(&dir.join("byok.sqlite")).unwrap());
    sqlite_host_with(dir, store, Arc::new(byok_host::runs::Alone))
}

fn sqlite_host_with(dir: &Path, store: Arc<SqliteStore>, follower: Arc<dyn Follower>) -> Host {
    let mut host = Host::with(
        Arc::new(support::TestClock {
            now: std::sync::atomic::AtomicU64::new(START),
            meanwhile: Mutex::default(),
            failures: Mutex::default(),
        }),
        Arc::new(support::TestClock {
            now: std::sync::atomic::AtomicU64::new(START),
            meanwhile: Mutex::default(),
            failures: Mutex::default(),
        }),
        Settings {
            hold_ms: 0,
            ..Settings::default()
        },
    );
    host.app.runs = Runs::new(
        store,
        Arc::new(FileBlobs::open(&dir.join("blobs"), BLOBS).unwrap()),
        follower,
    );
    host
}

#[tokio::test(flavor = "multi_thread")]
async fn approval_child_process() {
    let Ok(dir) = std::env::var(CHILD_DB) else {
        return;
    };
    let host = sqlite_host(Path::new(&dir));
    let owner = tenant("a");
    let dev = running_task(&host, "crash-decided", 1).await;
    assert_eq!(
        host.outcome_of(&dev, await_msg(3, "crash-decided.1", "k1", "deploy"))
            .await,
        "accepted -"
    );
    assert_eq!(
        host.app
            .runs
            .decide_approval(
                &owner,
                &attempt("crash-decided.1"),
                "k1",
                ApprovalVerdict::Approve,
                START + 100,
            )
            .await
            .unwrap(),
        Applied::Committed
    );
    let waiting_dev = running_task(&host, "crash-waiting", 2).await;
    assert_eq!(
        host.outcome_of(
            &waiting_dev,
            await_msg(6, "crash-waiting.1", "k2", "pending")
        )
        .await,
        "accepted -"
    );
    println!("READY {}", dev.token);
    std::future::pending::<()>().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn subprocess_sigkill_preserves_pending_and_decided_approvals() {
    let dir = TempDir::new().unwrap();
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args(["approval_child_process", "--exact", "--nocapture"])
        .env(CHILD_DB, dir.path())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stdout = child.stdout.take().unwrap();
    let mut output = String::new();
    let mut buf = [0u8; 256];
    let token = loop {
        let n = stdout.read(&mut buf).unwrap();
        assert!(n > 0, "child exited early: {output}");
        output.push_str(&String::from_utf8_lossy(&buf[..n]));
        if let Some(line) = output.lines().find(|line| line.starts_with("READY ")) {
            break line.strip_prefix("READY ").unwrap().to_owned();
        }
    };
    child.kill().unwrap();
    let _ = child.wait().unwrap();

    let host = sqlite_host(dir.path());
    let owner = tenant("a");
    let mut device = Device::new(1);
    device.token = token;

    // Decided approval survived SIGKILL with its atomic Mail::Row delivery intact.
    assert!(
        host.app
            .runs
            .pending_approval(&owner, &run_id("crash-decided"))
            .await
            .unwrap()
            .is_none()
    );
    let polled = events_json(&host, &device, "cursor=1").await;
    let events = polled["events"].as_array().unwrap();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0]["type"], "task.approve");
    assert_eq!(events[0]["task_id"], "crash-decided.1");
    assert_eq!(event_payload(&events[0]), json!({ "approvalId": "k1" }));
    assert_eq!(
        host.app
            .runs
            .decide_approval(
                &owner,
                &attempt("crash-decided.1"),
                "k1",
                ApprovalVerdict::Approve,
                START + 200,
            )
            .await
            .unwrap(),
        Applied::Replayed
    );

    // Waiting approval survived SIGKILL intact.
    let waiting = host
        .app
        .runs
        .pending_approval(&owner, &run_id("crash-waiting"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(waiting.approval_id.as_str(), "k2");
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs BYOK_POSTGRES_URL"]
async fn approval_lifecycle_postgres() {
    let server = std::env::var("BYOK_POSTGRES_URL").expect("BYOK_POSTGRES_URL names a server");
    let config: Config = server.parse().unwrap();
    let (control, connection) = config.connect(NoTls).await.unwrap();
    tokio::spawn(connection);
    let name = "byok_test_approvals";
    control
        .execute(&format!("DROP DATABASE IF EXISTS {name} WITH (FORCE)"), &[])
        .await
        .unwrap();
    control
        .execute(&format!("CREATE DATABASE {name}"), &[])
        .await
        .unwrap();
    let end = server.rfind('/').expect("the URL ends with /<database>");
    let url = format!("{}/{name}?sslmode=disable", &server[..end]);

    let store = PostgresStore::connect(&url, NoTls, 8).await.unwrap();
    let mut host = Host::new();
    let blobs = FileBlobs::open(&host.dir.path().join("no-blobs"), BLOBS).unwrap();
    host.app.runs = Runs::alone(Arc::new(store), Arc::new(blobs));
    host.app.settings = Settings {
        hold_ms: 0,
        ..Settings::default()
    };
    verify_core_lifecycle(&host).await;
}

struct RecordingApprovalFollower {
    events: Mutex<Vec<String>>,
    bump_seq_on_follow: bool,
    inject_conflict_once: Mutex<Option<String>>,
    fail_with_bad_row: Mutex<bool>,
}

impl RecordingApprovalFollower {
    fn new(bump_seq_on_follow: bool) -> Self {
        Self {
            events: Mutex::default(),
            bump_seq_on_follow,
            inject_conflict_once: Mutex::default(),
            fail_with_bad_row: Mutex::default(),
        }
    }

    async fn bump_seq(
        store: &dyn RunStore,
        tenant: &TenantId,
        key: &str,
    ) -> Result<RowChange, StoreError> {
        let current = store.load_row(tenant, "hook", key).await?;
        let next = current
            .as_ref()
            .map_or(1, |row| row.value.parse::<u64>().unwrap() + 1);
        Ok(RowChange {
            area: "hook".into(),
            key: key.into(),
            expected: current.map(|row| row.revision),
            body: next.to_string(),
            ..RowChange::default()
        })
    }
}

#[async_trait]
impl Follower for RecordingApprovalFollower {
    async fn follow(&self, step: Followed<'_>) -> Result<Added, StoreError> {
        if !self.bump_seq_on_follow {
            return Ok(Added::default());
        }
        let closing = step
            .change
            .attempt
            .as_ref()
            .is_some_and(byok_kernel::approval::should_close);
        if !closing {
            return Ok(Added::default());
        }
        let row = Self::bump_seq(step.store, step.tenant, "seq").await?;
        Ok(Added {
            rows: vec![row],
            ..Added::default()
        })
    }

    async fn approval(
        &self,
        store: &dyn RunStore,
        tenant: &TenantId,
        attempt: &AttemptId,
        event: ApprovalEvent<'_>,
        now: u64,
    ) -> Result<Added, StoreError> {
        let (label, key) = match event {
            ApprovalEvent::Waiting {
                approval_id,
                asked_at,
            } => {
                assert_eq!(asked_at, now);
                (
                    format!("{attempt}:waiting:{approval_id}"),
                    format!("{attempt}:{approval_id}:waiting"),
                )
            }
            ApprovalEvent::Decided { approval_id } => (
                format!("{attempt}:decided:{approval_id}"),
                format!("{attempt}:{approval_id}:decided"),
            ),
            ApprovalEvent::ResolvedLocal { approval_id } => (
                format!("{attempt}:resolved:{approval_id}"),
                format!("{attempt}:{approval_id}:resolved"),
            ),
            ApprovalEvent::Closed => (format!("{attempt}:closed"), format!("{attempt}:closed")),
        };
        if *self.fail_with_bad_row.lock().unwrap() {
            return Ok(Added {
                rows: vec![RowChange {
                    area: "approvals".into(),
                    key: attempt.as_str().into(),
                    expected: None,
                    body: "{}".into(),
                    ..RowChange::default()
                }],
                ..Added::default()
            });
        }
        self.events.lock().unwrap().push(label.clone());

        let mut checks = Vec::new();
        let mut rows = vec![
            Self::bump_seq(store, tenant, "seq").await?,
            RowChange {
                area: "hook_event".into(),
                key,
                expected: None,
                body: format!("{label}@{now}"),
                ..RowChange::default()
            },
        ];
        if let Some(guard) = store.load_row(tenant, "hook", "guard").await? {
            checks.push(RowCheck {
                area: "hook".into(),
                key: "guard".into(),
                revision: guard.revision,
            });
        }
        let race_key = self
            .inject_conflict_once
            .lock()
            .unwrap()
            .take()
            .filter(|target| label.contains(target));
        if let Some(target) = race_key {
            let stale_seq = rows[0].clone();
            let race = RowChange {
                area: "hook".into(),
                key: "race".into(),
                expected: None,
                body: target,
                ..RowChange::default()
            };
            write_rows(store, tenant, Vec::new(), vec![stale_seq, race]).await?;
            rows.push(RowChange {
                area: "hook".into(),
                key: "orphan".into(),
                expected: None,
                body: "must-roll-back".into(),
                ..RowChange::default()
            });
        }
        Ok(Added {
            checks,
            rows,
            ..Added::default()
        })
    }
}

#[tokio::test]
async fn approval_follower_commits_atomically_and_coalesces_on_close() {
    let dir = TempDir::new().unwrap();
    let store = Arc::new(SqliteStore::open(&dir.path().join("byok.sqlite")).unwrap());
    let follower = Arc::new(RecordingApprovalFollower::new(true));
    let host = sqlite_host_with(dir.path(), store.clone(), follower.clone());
    let owner = tenant("a");

    write_rows(
        &*store,
        &owner,
        Vec::new(),
        vec![RowChange {
            area: "hook".into(),
            key: "guard".into(),
            expected: None,
            body: "ok".into(),
            ..RowChange::default()
        }],
    )
    .await
    .unwrap();

    let dev = running_task(&host, "hook-run", 1).await;
    let run = run_id("hook-run");
    let task = attempt("hook-run.1");
    let installation = InstallationId::new(&*dev.id).unwrap();

    // Waiting + replay (replay must not invoke the follower again).
    let ask1 = await_msg(3, "hook-run.1", "a1", "first");
    assert_eq!(host.outcome_of(&dev, ask1.clone()).await, "accepted -");
    assert_eq!(host.outcome_of(&dev, ask1).await, "duplicate -");

    // Decided via tell_with + replay.
    assert_eq!(
        host.app
            .runs
            .decide_approval(&owner, &task, "a1", ApprovalVerdict::Approve, START + 10)
            .await
            .unwrap(),
        Applied::Committed
    );
    assert_eq!(
        host.app
            .runs
            .decide_approval(&owner, &task, "a1", ApprovalVerdict::Approve, START + 11)
            .await
            .unwrap(),
        Applied::Replayed
    );

    // Waiting a2 + ResolvedLocal + replay.
    assert_eq!(
        host.outcome_of(&dev, await_msg(4, "hook-run.1", "a2", "second"))
            .await,
        "accepted -"
    );
    let resolve2 = resolved_msg(5, "hook-run.1", "a2", "reject");
    assert_eq!(host.outcome_of(&dev, resolve2.clone()).await, "accepted -");
    assert_eq!(host.outcome_of(&dev, resolve2).await, "duplicate -");

    // Waiting a3 + cancel: both Follower::follow and Follower::approval(Closed) advance hook/seq
    // in the same commit; RowOverlay coalesces them into a single revision bump.
    assert_eq!(
        host.outcome_of(&dev, await_msg(6, "hook-run.1", "a3", "third"))
            .await,
        "accepted -"
    );
    let before_close = store
        .load_row(&owner, "hook", "seq")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(before_close.value, "5");
    host.app
        .runs
        .cancel(&owner, &run, "done".into(), START + 20)
        .await
        .unwrap();
    let after_close = store
        .load_row(&owner, "hook", "seq")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(after_close.value, "7");
    assert_eq!(after_close.revision, before_close.revision + 1);

    // Cancelling an attempt that never awaited an approval writes the tombstone without firing Closed.
    let _empty = running_task(&host, "hook-empty", 2).await;
    host.app
        .runs
        .cancel(&owner, &run_id("hook-empty"), "done".into(), START + 30)
        .await
        .unwrap();

    assert_eq!(
        follower.events.lock().unwrap().clone(),
        vec![
            "hook-run.1:waiting:a1",
            "hook-run.1:decided:a1",
            "hook-run.1:waiting:a2",
            "hook-run.1:resolved:a2",
            "hook-run.1:waiting:a3",
            "hook-run.1:closed",
        ]
    );
    for event_key in [
        "hook-run.1:a1:waiting",
        "hook-run.1:a1:decided",
        "hook-run.1:a2:resolved",
        "hook-run.1:closed",
    ] {
        assert!(
            store
                .load_row(&owner, "hook_event", event_key)
                .await
                .unwrap()
                .is_some(),
            "missing hook_event/{event_key}"
        );
    }
    let mail = store
        .deliveries(&owner, &installation, 0, 10)
        .await
        .unwrap();
    let row_mail: Vec<_> = mail
        .into_iter()
        .filter_map(|delivery| match delivery.mail {
            Mail::Row { area, key, version } => Some((area, key, version)),
            Mail::Attempt(_) => None,
        })
        .collect();
    assert_eq!(
        row_mail,
        [("approvals".into(), "hook-run.1".into(), "a1".into())]
    );

    // Hook attempting to overwrite the approvals row fails closed without committing or sending mail.
    let bad_dev = running_task(&host, "hook-bad", 3).await;
    let bad_installation = InstallationId::new(&*bad_dev.id).unwrap();
    assert_eq!(
        host.outcome_of(&bad_dev, await_msg(7, "hook-bad.1", "b1", "bad"))
            .await,
        "accepted -"
    );
    *follower.fail_with_bad_row.lock().unwrap() = true;
    let err = host
        .app
        .runs
        .decide_approval(
            &owner,
            &attempt("hook-bad.1"),
            "b1",
            ApprovalVerdict::Approve,
            START + 40,
        )
        .await;
    assert!(matches!(
        err,
        Err(ApprovalError::Store(StoreError::Backend(_)))
    ));
    assert_eq!(
        host.app
            .runs
            .pending_approval(&owner, &run_id("hook-bad"))
            .await
            .unwrap()
            .unwrap()
            .approval_id
            .as_str(),
        "b1"
    );
    let bad_mail = store
        .deliveries(&owner, &bad_installation, 0, 10)
        .await
        .unwrap();
    assert!(
        bad_mail
            .iter()
            .all(|delivery| matches!(delivery.mail, Mail::Attempt(_)))
    );
}

#[tokio::test]
async fn approval_follower_retries_on_conflict_without_orphans_or_duplicate_mail() {
    let dir = TempDir::new().unwrap();
    let store = Arc::new(SqliteStore::open(&dir.path().join("byok.sqlite")).unwrap());
    let follower = Arc::new(RecordingApprovalFollower::new(false));
    let host = sqlite_host_with(dir.path(), store.clone(), follower.clone());
    let owner = tenant("a");

    let dev = running_task(&host, "retry-run", 4).await;
    let task = attempt("retry-run.1");
    let installation = InstallationId::new(&*dev.id).unwrap();

    assert_eq!(
        host.outcome_of(&dev, await_msg(3, "retry-run.1", "r1", "run"))
            .await,
        "accepted -"
    );
    *follower.inject_conflict_once.lock().unwrap() = Some("decided:r1".into());
    assert_eq!(
        host.app
            .runs
            .decide_approval(&owner, &task, "r1", ApprovalVerdict::Approve, START + 10)
            .await
            .unwrap(),
        Applied::Committed
    );
    assert_eq!(
        follower.events.lock().unwrap().clone(),
        vec![
            "retry-run.1:waiting:r1",
            "retry-run.1:decided:r1",
            "retry-run.1:decided:r1",
        ]
    );
    // First attempt rolled back: no orphan row and exactly one Mail::Row emitted.
    assert_eq!(
        store.load_row(&owner, "hook", "orphan").await.unwrap(),
        None
    );
    assert_eq!(
        store
            .load_row(&owner, "hook", "race")
            .await
            .unwrap()
            .unwrap()
            .value,
        "decided:r1"
    );
    assert_eq!(
        store
            .load_row(&owner, "hook", "seq")
            .await
            .unwrap()
            .unwrap()
            .value,
        "3"
    );
    let mail = store
        .deliveries(&owner, &installation, 0, 10)
        .await
        .unwrap();
    let row_mail: Vec<_> = mail
        .into_iter()
        .filter_map(|delivery| match delivery.mail {
            Mail::Row { area, key, version } => Some((area, key, version)),
            Mail::Attempt(_) => None,
        })
        .collect();
    assert_eq!(
        row_mail,
        [("approvals".into(), "retry-run.1".into(), "r1".into())]
    );
}
