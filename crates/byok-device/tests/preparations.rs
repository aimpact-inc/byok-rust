//! `ADR-0015` tests for `agent.input.preparation`, receipt upload, replay, expiry, the 5-point
//! crash-kill matrix, tool-surface tamper rejection, usage/context failure contracts, and an
//! optional real `pi-runtime 0.1.2` end-to-end Salesko round (`BYOK_TEST_PI_UNPINNED`).

#![allow(clippy::unwrap_used)]

use async_trait::async_trait;
use byok_device::admission::TaskAdmission;
use byok_device::blobs::{BlobError, Download};
use byok_device::connection::Speaker;
use byok_device::executions::{Declined, Executions};
use byok_device::home::DeviceRoot;
use byok_device::identity::Secrets;
use byok_device::mailbox::{Connection, Lost, Transport};
use byok_device::preparations::{
    PreparationError, PreparationReceipts, PreparationUploadError, Preparations, SourceVerifier,
};
use byok_device::profiles::{Profiles, ProjectionError, Receipts};
use byok_device::providers::{Capabilities, KeyChange, Providers};
use byok_device::runtimes::{Candidate, Runtimes};
use byok_device::tasks::{Assignment, TaskOutbox, Tasks};
use byok_device::toolsets::Toolsets;
use byok_device::workspaces::{Admission, AgentWorkspaces};
use byok_kernel::device::Execution;
use byok_kernel::preparation::{PreparationPhase, PreparationRecord, StoredPreparationOutcome};
use byok_kernel::{AttemptId, Digest, Executor};
use byok_platform::key_store::KeyStoreError;
use byok_runtime::{
    Control, ControlError, Descriptor, Event, FailureClass, Found, Launch, OpenError, PrepareInput,
    PreparedOutput, Runtime, Session, SessionRef, TurnEnd, UserInput,
};
use byok_store::{
    Entry, Journal, PreparationEntry, SqliteJournal, SqliteMailbox, SqliteProfileStore, StoreError,
};
use byok_wire::v9::common::{AgentRef, BlobRef, ClientVersion, ProviderProfileRef};
use byok_wire::v9::http::{
    ActivityIngress, Body as _, EventsPollQuery, EventsPollResponse, HomeProjectionCompletion,
    InputPreparationCompletionRequest, InputPreparationReadback, MessagesSendRequest,
    MessagesSendResponse,
};
use byok_wire::v9::input_preparation::{InputPreparation, PreparationRejectionReason};
use byok_wire::v9::json::Number;
use byok_wire::v9::lifecycle::DeclineCode;
use byok_wire::v9::{Envelope, Int, Payload, Positive};
use http_body_util::{BodyExt as _, Full};
use hyper::body::Bytes;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};
use std::collections::{BTreeMap, VecDeque};
use std::convert::Infallible;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tempfile::TempDir;
use tokio::io::{AsyncBufReadExt as _, AsyncWriteExt as _, BufReader};
use tokio::net::TcpListener;
use tokio::process::Command;
use tokio::sync::{Notify, mpsc, watch};
use tokio::time::{sleep, timeout};

const NOW_MS: u64 = 1_767_225_600_000; // 2026-01-01T00:00:00.000Z
const DEADLINE: &str = "2026-01-01T01:00:00.000Z";
const COMMIT_HEX: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const BODY_SHA: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";

fn uuid(n: usize) -> String {
    format!("00000000-0000-4000-8000-{n:012x}")
}

fn hex_sha256(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

fn temp_canonical() -> (TempDir, PathBuf) {
    let dir = TempDir::new().unwrap();
    let root = fs::canonicalize(dir.path()).unwrap();
    (dir, root)
}

/// Its clones are one key store, like two processes of a device.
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

#[derive(Debug)]
struct NoBlobs;

#[async_trait]
impl Download for NoBlobs {
    async fn fetch(&self, _blob: &BlobRef, _max_bytes: usize) -> Result<Vec<u8>, BlobError> {
        Err(BlobError::Missing)
    }
}

#[derive(Default)]
struct MockHostState {
    inbox: Vec<String>,
    cursor: i64,
    received: Vec<Value>,
    completions: Vec<Value>,
    next_completion_replies: VecDeque<Result<(), PreparationUploadError>>,
}

#[derive(Clone, Default)]
struct MockHost {
    state: Arc<Mutex<MockHostState>>,
    changed: Arc<Notify>,
}

impl MockHost {
    fn send(&self, task: &str, name: &str, payload: &Value) {
        let mut state = self.state.lock().unwrap();
        let seq = state.inbox.len() + 1;
        let mut message = json!({
            "v": 9,
            "id": uuid(seq),
            "ts": "2026-01-01T00:00:00Z",
            "type": name,
            "seq": seq,
            "payload": payload,
        });
        if name.starts_with("task.") {
            message["task_id"] = json!(task);
        }
        state.inbox.push(message.to_string());
        self.changed.notify_waiters();
    }

    fn queue_completion_reply(&self, reply: Result<(), PreparationUploadError>) {
        self.state
            .lock()
            .unwrap()
            .next_completion_replies
            .push_back(reply);
    }

    fn completions(&self) -> Vec<Value> {
        self.state.lock().unwrap().completions.clone()
    }

    fn received(&self, name: &str) -> Vec<Value> {
        self.state
            .lock()
            .unwrap()
            .received
            .iter()
            .filter(|msg| msg["type"] == name)
            .cloned()
            .collect()
    }

    async fn wait_received(&self, name: &str) -> Value {
        timeout(Duration::from_secs(10), async {
            loop {
                if let Some(found) = self.received(name).into_iter().next() {
                    return found;
                }
                self.changed.notified().await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("timed out waiting for {name}"))
    }
}

#[async_trait]
impl Receipts for MockHost {
    async fn complete(
        &self,
        _completion: &HomeProjectionCompletion,
    ) -> Result<(), ProjectionError> {
        Ok(())
    }
}

#[async_trait]
impl PreparationReceipts for MockHost {
    async fn complete(
        &self,
        request: &InputPreparationCompletionRequest,
    ) -> Result<(), PreparationUploadError> {
        let mut state = self.state.lock().unwrap();
        let value: Value = serde_json::from_str(&request.encode()).unwrap();
        state.completions.push(value);
        if let Some(reply) = state.next_completion_replies.pop_front() {
            return reply;
        }
        Ok(())
    }

    async fn readback(
        &self,
        request_id: &str,
        _agent_ref: &AgentRef,
    ) -> Result<InputPreparationReadback, PreparationUploadError> {
        let body = json!({ "requestId": request_id, "status": "pending" });
        InputPreparationReadback::decode(&body.to_string())
            .map_err(|e| PreparationUploadError::Unavailable(e.to_string()))
    }
}

#[async_trait]
impl Transport for MockHost {
    async fn connect(&self, _cursor: byok_wire::v9::Count) -> Result<(), Lost> {
        Ok(())
    }

    async fn events(&self, query: EventsPollQuery) -> Result<EventsPollResponse, Lost> {
        let after = query.after_seq.map_or(0, |seq| seq.get() as usize);
        loop {
            let page = {
                let state = self.state.lock().unwrap();
                if state.inbox.len() > after {
                    let events: Vec<Value> = state.inbox[after..]
                        .iter()
                        .map(|raw| serde_json::from_str(raw).unwrap())
                        .collect();
                    let next_cursor = state.cursor + events.len() as i64;
                    Some(json!({
                        "events": events,
                        "cursor": next_cursor,
                        "ingress": { "activityMaxEvents": 50, "activityMaxBytes": 100000 }
                    }))
                } else {
                    None
                }
            };
            if let Some(page) = page {
                return EventsPollResponse::decode(&page.to_string())
                    .map_err(|e| Lost::Refused(e.to_string()));
            }
            tokio::select! {
                () = self.changed.notified() => {}
                () = sleep(Duration::from_millis(50)) => {}
            }
        }
    }

    async fn messages(&self, request: &MessagesSendRequest) -> Result<MessagesSendResponse, Lost> {
        let mut state = self.state.lock().unwrap();
        let mut outcomes = Vec::new();
        for entry in request.messages() {
            Envelope::decode(entry.text()).unwrap().typed().unwrap();
            let message: Value = serde_json::from_str(entry.text()).unwrap();
            outcomes.push(json!({ "id": message["id"], "outcome": "accepted" }));
            state.received.push(message);
        }
        state.cursor += outcomes.len() as i64;
        self.changed.notify_waiters();
        let response = json!({ "accepted": outcomes.len(), "outcomes": outcomes });
        MessagesSendResponse::decode(&response.to_string())
            .map_err(|e| Lost::Refused(e.to_string()))
    }
}

struct FakePreparer {
    descriptor: Descriptor,
    prepare_calls: AtomicUsize,
    start_calls: AtomicUsize,
    events: Mutex<Vec<Event>>,
    tool_names_override: Mutex<Option<Vec<String>>>,
}

impl FakePreparer {
    fn new(events: Vec<Event>) -> Self {
        Self {
            descriptor: Descriptor {
                id: Executor::new("pi").unwrap(),
                instructions: true,
                mcp_servers: true,
                prepare_input: true,
                effort: true,
                provider: true,
                ..byok_runtime::testing::ScriptedRuntime::plain()
                    .descriptor()
                    .clone()
            },
            prepare_calls: AtomicUsize::new(0),
            start_calls: AtomicUsize::new(0),
            events: Mutex::new(events),
            tool_names_override: Mutex::new(None),
        }
    }
}

#[async_trait]
impl Runtime for FakePreparer {
    fn descriptor(&self) -> &Descriptor {
        &self.descriptor
    }

    async fn probe(&self, _launch: Launch) -> Result<Found, OpenError> {
        Ok(Found {
            executable: PathBuf::from("/fake/pi"),
            version: Some("0.1.2".into()),
        })
    }

    async fn prepare(&self, input: PrepareInput) -> Result<PreparedOutput, OpenError> {
        self.prepare_calls.fetch_add(1, SeqCst);
        let tool_names = self
            .tool_names_override
            .lock()
            .unwrap()
            .clone()
            .unwrap_or_default();
        if let Some(effort) = input.effort {
            assert_eq!(effort, "medium");
            assert_eq!(input.provider.vendor, None);
            assert_eq!(
                input.reasoning.unwrap().mapped_effort.as_deref(),
                Some("medium")
            );
        }
        if let Some(value) = input.provider.temperature
            && value > 1.0
        {
            let why = "pi exited: temperature is too high";
            return Err(OpenError::Unsupported(why.into()));
        }
        let _ = input.prompt;
        Ok(PreparedOutput {
            runtime_name: "pi-runtime".into(),
            runtime_version: "0.1.2".into(),
            runtime_commit: COMMIT_HEX.into(),
            body_sha256: BODY_SHA.into(),
            body_bytes: 123,
            tool_definitions_json: "[]".into(),
            tool_names,
        })
    }

    async fn start(&self, launch: Launch) -> Result<Session, OpenError> {
        self.start_calls.fetch_add(1, SeqCst);
        let session_ref = launch
            .prepared
            .as_ref()
            .map(|p| SessionRef(p.session_id.clone()))
            .unwrap_or_else(|| SessionRef("fake-session".into()));
        let (tx, rx) = mpsc::channel(64);
        let events = self.events.lock().unwrap().clone();
        tokio::spawn(async move {
            for event in events {
                if tx.send(event).await.is_err() {
                    break;
                }
            }
        });
        Ok(Session {
            control: Arc::new(FakeControl(session_ref)),
            events: rx,
        })
    }
}

#[derive(Debug)]
struct FakeControl(SessionRef);

#[async_trait]
impl Control for FakeControl {
    fn session_ref(&self) -> SessionRef {
        self.0.clone()
    }

    async fn prompt(&self, _input: UserInput) -> Result<(), ControlError> {
        Ok(())
    }

    async fn steer(&self, _input: UserInput) -> Result<(), ControlError> {
        Err(ControlError::Unsupported)
    }

    async fn interrupt(&self) -> Result<(), ControlError> {
        Ok(())
    }

    async fn close(&self) -> Result<(), byok_runtime::StillRunning> {
        Ok(())
    }
}

struct ToggleJournal {
    inner: SqliteJournal,
    fail_commit_with_preparation: AtomicBool,
    fail_commit_preparation: AtomicBool,
}

impl ToggleJournal {
    fn new(inner: SqliteJournal) -> Self {
        Self {
            inner,
            fail_commit_with_preparation: AtomicBool::new(false),
            fail_commit_preparation: AtomicBool::new(false),
        }
    }
}

#[async_trait]
impl Journal for ToggleJournal {
    async fn executions(&self) -> Result<Vec<Execution>, StoreError> {
        self.inner.executions().await
    }

    async fn load(&self, attempt: &AttemptId) -> Result<Option<Entry>, StoreError> {
        self.inner.load(attempt).await
    }

    async fn commit(&self, entry: &Entry) -> Result<(), StoreError> {
        self.inner.commit(entry).await
    }

    async fn remove(&self, attempts: &[AttemptId]) -> Result<(), StoreError> {
        self.inner.remove(attempts).await
    }

    async fn session_tools(&self, session: &str) -> Result<Option<Digest>, StoreError> {
        self.inner.session_tools(session).await
    }

    async fn keep_session_tools(&self, session: &str, tools: &Digest) -> Result<(), StoreError> {
        self.inner.keep_session_tools(session, tools).await
    }

    async fn preparations(&self) -> Result<Vec<PreparationRecord>, StoreError> {
        self.inner.preparations().await
    }

    async fn load_preparation(
        &self,
        request_id: &str,
    ) -> Result<Option<PreparationEntry>, StoreError> {
        self.inner.load_preparation(request_id).await
    }

    async fn load_preparation_by_reference(
        &self,
        reference: &str,
    ) -> Result<Option<PreparationEntry>, StoreError> {
        self.inner.load_preparation_by_reference(reference).await
    }

    async fn commit_preparation(&self, entry: &PreparationEntry) -> Result<(), StoreError> {
        if self.fail_commit_preparation.load(SeqCst) {
            return Err(StoreError::Conflict);
        }
        self.inner.commit_preparation(entry).await
    }

    async fn remove_preparations(&self, request_ids: &[String]) -> Result<(), StoreError> {
        self.inner.remove_preparations(request_ids).await
    }

    async fn commit_with_preparation(
        &self,
        execution: &Entry,
        preparation: &PreparationEntry,
    ) -> Result<(), StoreError> {
        if self.fail_commit_with_preparation.load(SeqCst) {
            return Err(StoreError::Conflict);
        }
        self.inner
            .commit_with_preparation(execution, preparation)
            .await
    }
}

struct DenyVerifier;

#[async_trait]
impl SourceVerifier for DenyVerifier {
    async fn verify(&self, _push: &InputPreparation) -> Result<bool, String> {
        Ok(false)
    }
}

fn egress_policy(policy_revision: &str) -> Value {
    json!({
        "policyRevision": policy_revision,
        "activity": { "delivery": "latest-value", "maxCoalesceMs": 10, "maxEventBytes": 1024 },
        "reliable": {
            "maxPendingEventsPerAgent": 1,
            "maxPendingBytesPerAgent": 1024,
            "maxPendingBytesPerTenant": 4096
        },
        "transfers": {
            "workspace": { "maxBytes": 1024, "allowedMimeTypes": ["text/plain"] },
            "transcript": "disabled",
            "artifact": "disabled"
        }
    })
}

fn prep_request(
    request_id: &str,
    base_url: &str,
    model_id: &str,
    context_tokens: u64,
    toolsets: Vec<&str>,
    include_policy: bool,
) -> InputPreparation {
    let context_doc = json!({
        "prompt": { "systemPrompt": "You are Salesko." },
        "messages": [
            { "role": "user", "text": "prior question" },
            { "role": "assistant", "text": "prior answer" },
            { "role": "user", "text": "final prompt" }
        ]
    });
    let mut payload = json!({
        "agentMemory": "none",
        "requestId": request_id,
        "agentRef": { "agentId": "agent-1", "profileRevision": "r1" },
        "profileId": "prof-1",
        "policyRevision": "p1",
        "source": { "revision": "s1", "digest": "d1" },
        "selection": {
            "model": {
                "id": model_id,
                "name": model_id,
                "api": "openai-completions",
                "provider": "openai",
                "baseUrl": base_url,
                "reasoning": false,
                "input": ["text"],
                "cost": { "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0 },
                "contextWindow": context_tokens,
                "maxTokens": 512,
                "compat": { "supportsStore": false }
            },
            "options": {
                "cacheRetention": "none",
                "maxTokens": 256
            }
        },
        "deadlineAt": DEADLINE,
        "context": { "inline": context_doc.to_string() },
        "requiredToolsets": toolsets,
        "accountingPolicyRef": if include_policy {
            json!({
                "revision": "acct-1",
                "ruledRuntime": format!("pi-runtime@0.1.2+{COMMIT_HEX}"),
                "ruledTarget": { "endpoint": base_url, "modelId": model_id },
                "ruledResidualKeys": []
            })
        } else {
            Value::Null
        }
    });
    if !include_policy {
        payload
            .as_object_mut()
            .unwrap()
            .remove("accountingPolicyRef");
    }
    let env = json!({
        "v": 9,
        "id": uuid(900),
        "ts": "2026-01-01T00:00:00Z",
        "type": "agent.input.preparation",
        "seq": 1,
        "payload": payload
    });
    let Payload::AgentInputPreparation(push) =
        Envelope::decode(&env.to_string()).unwrap().typed().unwrap()
    else {
        panic!("expected agent.input.preparation payload");
    };
    *push
}

fn prepared_offer_json(
    reference: &str,
    request_digest: &str,
    artifact_digest: &str,
    toolsets: &[&str],
) -> Value {
    let mut offer = json!({
        "agentRef": { "agentId": "agent-1", "profileRevision": "r1" },
        "session": { "mode": "fresh" },
        "preparation": {
            "reference": reference,
            "requestDigest": request_digest,
            "artifactDigest": artifact_digest
        },
        "agentMemory": "none",
        "target": {
            "lane": "harness",
            "harnessId": "pi",
            "selection": { "mode": "byok", "providerId": "openai", "modelId": "gpt-test" }
        },
        "egressPolicy": egress_policy("p1")
    });
    if !toolsets.is_empty() {
        offer["requiredToolsets"] = json!(toolsets);
    }
    offer
}

fn offer_envelope(task: &str, payload: &Value) -> (byok_kernel::device::Offer, String) {
    let raw = json!({
        "v": 9,
        "id": uuid(777),
        "ts": "2026-01-01T00:00:00Z",
        "type": "task.offer",
        "task_id": task,
        "seq": 1,
        "payload": payload
    })
    .to_string();
    let offer = byok_kernel::device::Offer {
        attempt: AttemptId::new(task).unwrap(),
        agent: byok_kernel::AgentId::new("agent-1").unwrap(),
        seals_input: false,
        seals_output: false,
    };
    (offer, raw)
}

type Setup = (
    Arc<Preparations>,
    Arc<TaskAdmission>,
    Arc<TaskOutbox>,
    Arc<AgentWorkspaces>,
    byok_device::home::Homes,
    Connection,
);

async fn setup_device(
    root: &Path,
    host: Arc<MockHost>,
    journal: Arc<dyn Journal>,
    runtime: Arc<dyn Runtime>,
    toolsets: Option<Toolsets>,
) -> Setup {
    setup_device_with(root, host, journal, runtime, toolsets, Memory::default()).await
}

async fn setup_device_with(
    root: &Path,
    host: Arc<MockHost>,
    journal: Arc<dyn Journal>,
    runtime: Arc<dyn Runtime>,
    toolsets: Option<Toolsets>,
    secrets: Memory,
) -> Setup {
    let device_root = DeviceRoot::open(&root.join("root")).unwrap();
    let providers = Arc::new(Providers::open(&device_root, Box::new(secrets)).unwrap());
    let homes = device_root.recover().await;
    let runtimes = Runtimes::new(
        vec![Candidate {
            runtime,
            executable: None,
        }],
        providers,
    );
    let scratch = root.join("prep-scratch");
    let records = root.join("prep-records");
    fs::create_dir_all(&scratch).unwrap();
    fs::create_dir_all(&records).unwrap();
    let mut preps = Preparations::new(
        "device-1".into(),
        journal,
        host.clone(),
        runtimes.clone(),
        &homes,
        BTreeMap::new(),
        scratch,
        records,
    )
    .with_clock(Arc::new(|| NOW_MS));
    if let Some(ts) = toolsets.clone() {
        preps = preps.with_toolsets(ts);
    }
    let preps = Arc::new(preps);
    let mailbox_store = SqliteMailbox::open(&root.join("mailbox")).unwrap();
    let (post, conn) = Connection::open(Arc::new(mailbox_store)).await.unwrap();
    let ingress = ActivityIngress {
        activity_max_events: Positive::new(50).unwrap(),
        activity_max_bytes: Int::new(100_000).unwrap(),
    };
    let speaker = Speaker {
        device_id: "device-1".into(),
        client_version: Some(ClientVersion::new("1.2.3").unwrap()),
        ingress: watch::channel(Some(ingress)).1,
    };
    let profile_store = SqliteProfileStore::open(&root.join("profiles")).unwrap();
    let profiles = Arc::new(Profiles::new(Arc::new(profile_store), host));
    let outbox =
        Arc::new(TaskOutbox::new(post, speaker, None, profiles).with_preparations(preps.clone()));
    let mut admission = TaskAdmission::new(
        runtimes,
        BTreeMap::new(),
        false,
        Arc::new(NoBlobs),
        outbox.clone(),
    )
    .with_preparations(preps.clone());
    if let Some(ts) = toolsets {
        admission = admission.with_toolsets(ts);
    }
    let admission = Arc::new(admission);
    let workspaces = Arc::new(AgentWorkspaces::new(&homes, admission.clone()));
    (preps, admission, outbox, workspaces, homes, conn)
}

#[tokio::test]
async fn salesko_v1_rejections_and_permanent_host_reply_settlement() {
    let (_dir, root) = temp_canonical();
    let host = Arc::new(MockHost::default());
    let journal = Arc::new(SqliteJournal::open(&root.join("journal")).unwrap());
    let fake = Arc::new(FakePreparer::new(vec![]));
    let (preps, _admission, _outbox, _ws, _homes, _conn) =
        setup_device(&root, host.clone(), journal.clone(), fake, None).await;

    // `supportsStore: false` is accepted; missing `accountingPolicyRef` yields `ready: false`.
    let no_policy = prep_request(
        &uuid(1),
        "http://127.0.0.1:9999/v1",
        "gpt-test",
        4096,
        vec![],
        false,
    );
    preps.take(no_policy).await.unwrap();
    let receipt = &host.completions()[0];
    assert_eq!(receipt["outcome"], "prepared");
    assert_eq!(receipt["receipt"]["ready"], false);
    assert_eq!(receipt["receipt"]["binding"]["deviceId"], "device-1");
    assert_eq!(
        receipt["receipt"]["readinessReasons"],
        json!(["accounting_policy_missing"])
    );

    // Reject `zaiToolStream: true`.
    let mut zai_bad = prep_request(
        &uuid(2),
        "http://127.0.0.1:9999/v1",
        "gpt-test",
        4096,
        vec![],
        true,
    );
    zai_bad
        .selection
        .model
        .compat
        .as_mut()
        .unwrap()
        .zai_tool_stream = Some(true);
    preps.take(zai_bad).await.unwrap();
    assert_eq!(host.completions()[1]["outcome"], "rejected");
    assert_eq!(host.completions()[1]["reason"], "unsupported_input");

    // Reject last message != user.
    let mut bad_role = prep_request(
        &uuid(3),
        "http://127.0.0.1:9999/v1",
        "gpt-test",
        4096,
        vec![],
        true,
    );
    let doc = json!({
        "prompt": { "systemPrompt": "sys" },
        "messages": [{ "role": "assistant", "text": "not user" }]
    });
    bad_role.context = byok_wire::v9::input_preparation::ContextDocument::Inline(
        byok_wire::v9::input_preparation::InlineContextDocument {
            inline: byok_wire::v9::input_preparation::InlineContext::new(doc.to_string()).unwrap(),
        },
    );
    preps.take(bad_role).await.unwrap();
    assert_eq!(host.completions()[2]["outcome"], "rejected");
    assert_eq!(host.completions()[2]["reason"], "bad_request");

    // Uncoded HTTP 404 stays unsettled and returns `Unavailable` for retry.
    host.queue_completion_reply(Err(PreparationUploadError::Refused {
        status: 404,
        code: None,
    }));
    let retry_req = prep_request(
        &uuid(4),
        "http://127.0.0.1:9999/v1",
        "gpt-test",
        4096,
        vec![],
        true,
    );
    let err = preps.take(retry_req.clone()).await.unwrap_err();
    assert!(matches!(err, PreparationError::Unavailable(_)));
    assert!(
        !journal
            .load_preparation(&uuid(4))
            .await
            .unwrap()
            .unwrap()
            .record
            .host_settled()
    );

    // Legacy non-TS error codes stay unsettled for retry.
    host.queue_completion_reply(Err(PreparationUploadError::Refused {
        status: 409,
        code: Some("receipt_conflict".into()),
    }));
    let err = preps.take(retry_req.clone()).await.unwrap_err();
    assert!(matches!(err, PreparationError::Unavailable(_)));
    assert!(
        !journal
            .load_preparation(&uuid(4))
            .await
            .unwrap()
            .unwrap()
            .record
            .host_settled()
    );

    // Permanent TS cloud coded Host refusal settles and acknowledges.
    host.queue_completion_reply(Err(PreparationUploadError::Refused {
        status: 409,
        code: Some("input_preparation_completion_conflict".into()),
    }));
    preps.take(retry_req).await.unwrap();
    assert!(
        journal
            .load_preparation(&uuid(4))
            .await
            .unwrap()
            .unwrap()
            .record
            .host_settled()
    );

    // Verifier denial fails closed as `authority_unavailable`.
    let denied_preps = (*preps).clone().with_verifier(Arc::new(DenyVerifier));
    let denied_req = prep_request(
        &uuid(5),
        "http://127.0.0.1:9999/v1",
        "gpt-test",
        4096,
        vec![],
        true,
    );
    denied_preps.take(denied_req).await.unwrap();
    let last = host.completions().pop().unwrap();
    assert_eq!(last["outcome"], "rejected");
    assert_eq!(
        last["reason"],
        PreparationRejectionReason::AuthorityUnavailable.as_str()
    );
}

fn salesko_effort(request: &mut InputPreparation) {
    use byok_wire::v9::Nullable;
    use byok_wire::v9::input_preparation::{EffortToken, ThinkingLevel, ThinkingLevelMap};
    let model = &mut request.selection.model;
    model.reasoning = true;
    model.provider = byok_wire::v9::common::OpaqueId::new("byok-sdk-binding-zai").unwrap();
    model.thinking_level_map = Some(ThinkingLevelMap {
        off: Nullable(None),
        minimal: Nullable(None),
        low: Nullable(None),
        medium: Nullable(Some(EffortToken::new("medium").unwrap())),
        high: Nullable(Some(EffortToken::new("high").unwrap())),
        xhigh: Nullable(None),
        max: Nullable(None),
    });
    request.selection.options.reasoning_effort = Some(ThinkingLevel::Medium);
    request.selection.options.cache_retention =
        byok_wire::v9::input_preparation::CacheRetention::Short;
}

#[tokio::test]
async fn preparation_refuses_an_unsupported_or_unmapped_effort_before_runtime_work() {
    for case in ["runtime", "model", "unmapped", "compat"] {
        let (_dir, root) = temp_canonical();
        let host = Arc::new(MockHost::default());
        let journal = Arc::new(SqliteJournal::open(&root.join("journal")).unwrap());
        let mut fake = FakePreparer::new(vec![]);
        let mut req = prep_request(
            &uuid(30),
            "http://127.0.0.1:9999/v1",
            "glm-5.3-flash",
            200_000,
            vec![],
            true,
        );
        salesko_effort(&mut req);
        match case {
            "runtime" => fake.descriptor.effort = false,
            "model" => req.selection.model.reasoning = false,
            "unmapped" => {
                req.selection.options.reasoning_effort =
                    Some(byok_wire::v9::input_preparation::ThinkingLevel::Low)
            }
            "compat" => {
                req.selection
                    .model
                    .compat
                    .as_mut()
                    .unwrap()
                    .supports_reasoning_effort = Some(false)
            }
            _ => unreachable!(),
        }
        let fake = Arc::new(fake);
        let (preps, _admission, _outbox, _ws, _homes, _conn) =
            setup_device(&root, host.clone(), journal, fake.clone(), None).await;
        preps.take(req).await.unwrap();
        assert_eq!(
            host.completions()[0]["reason"],
            "unsupported_input",
            "{case}"
        );
        assert_eq!(fake.prepare_calls.load(SeqCst), 0);
    }
}

#[tokio::test]
async fn preparation_refuses_a_temperature_that_the_runtime_refuses() {
    let (_dir, root) = temp_canonical();
    let host = Arc::new(MockHost::default());
    let journal = Arc::new(SqliteJournal::open(&root.join("journal")).unwrap());
    let fake = Arc::new(FakePreparer::new(vec![]));
    let mut req = prep_request(
        &uuid(31),
        "http://127.0.0.1:9999/v1",
        "gpt-test",
        4096,
        vec![],
        true,
    );
    req.selection.options.temperature = Number::new(1.5);
    let (preps, _admission, _outbox, _ws, _homes, _conn) =
        setup_device(&root, host.clone(), journal, fake, None).await;
    preps.take(req).await.unwrap();
    assert_eq!(host.completions()[0]["outcome"], "rejected");
    assert_eq!(host.completions()[0]["reason"], "unsupported_input");
}

/// The first request is fixed, so the value of the profile does not replace the one of the request.
#[tokio::test]
async fn a_profile_does_not_change_the_prepared_temperature() {
    for (number, prepared, stored) in [(32, Some(0.2), None), (33, None, Some(0.7))] {
        let (_dir, root) = temp_canonical();
        let host = Arc::new(MockHost::default());
        let journal = Arc::new(SqliteJournal::open(&root.join("journal")).unwrap());
        let fake = Arc::new(FakePreparer::new(vec![]));
        let url = "http://127.0.0.1:9999/v1";
        let secrets = Memory::default();
        let profile = {
            let device_root = DeviceRoot::open(&root.join("root")).unwrap();
            let providers = Providers::open(&device_root, Box::new(secrets.clone())).unwrap();
            let provider = byok_runtime::Provider {
                protocol: byok_runtime::Protocol::OpenAiChat,
                vendor: None,
                plan: None,
                base_url: url.into(),
                model: "gpt-test".into(),
                context_tokens: 4096,
                output_tokens: 256,
                cache_retention: Some(byok_runtime::CacheRetention::Off),
                temperature: stored,
                allow_lan_http: false,
                ca_cert_path: None,
                headers: BTreeMap::new(),
            };
            let name = ProviderProfileRef::new("main").unwrap();
            let capabilities = Capabilities::new(Vec::new()).unwrap();
            let profile = providers.put(&name, provider, &capabilities, KeyChange::NotNeeded);
            profile.unwrap().binding
        };
        let (preps, admission, _outbox, _ws, _homes, _conn) =
            setup_device_with(&root, host.clone(), journal, fake, None, secrets).await;
        let mut req = prep_request(&uuid(number), url, "gpt-test", 4096, vec![], true);
        req.selection.options.temperature = prepared.and_then(Number::new);
        preps.take(req).await.unwrap();
        let receipt = &host.completions()[0]["receipt"];
        let mut offer = prepared_offer_json(
            receipt["reference"].as_str().unwrap(),
            receipt["binding"]["requestDigest"].as_str().unwrap(),
            receipt["artifact"]["envelopeDigest"].as_str().unwrap(),
            &[],
        );
        offer["target"]["selection"] = json!({
            "mode": "byok-profile",
            "providerProfile": {
                "profileRef": profile.profile_ref.as_str(),
                "profileRevision": profile.profile_revision.as_str(),
                "profileHash": profile.profile_hash.as_str(),
                "requiredCapabilities": [],
            }
        });
        let (offer, content) = offer_envelope("attempt-profile", &offer);
        let place = Place_dummy(&root.join("place"));
        let work = admission.admit(&offer, &content, &place).await.unwrap();
        assert_eq!(work.launch.provider.unwrap().temperature, prepared);
    }
}

#[tokio::test]
async fn adr0015_five_point_crash_kill_matrix() {
    let (_dir, root) = temp_canonical();
    let host = Arc::new(MockHost::default());
    let base_journal = SqliteJournal::open(&root.join("journal")).unwrap();
    let toggle = Arc::new(ToggleJournal::new(base_journal.clone()));
    let fake = Arc::new(FakePreparer::new(vec![
        Event::Usage {
            input_tokens: Some(15),
            output_tokens: Some(5),
            cache_read_tokens: None,
            cache_write_tokens: None,
        },
        Event::TurnEnded(TurnEnd::Completed),
    ]));
    let (preps, admission, outbox, workspaces, homes, connection) =
        setup_device(&root, host.clone(), toggle.clone(), fake.clone(), None).await;

    let mut req = prep_request(
        &uuid(10),
        "http://127.0.0.1:9999/v1",
        "gpt-test",
        4096,
        vec![],
        true,
    );

    salesko_effort(&mut req);
    req.selection.options.temperature = Number::new(0.2);

    // Point 1: fail journal write (nothing persisted) -> retry recomputes cleanly.
    toggle.fail_commit_preparation.store(true, SeqCst);
    assert!(preps.take(req.clone()).await.is_err());
    assert!(
        base_journal
            .load_preparation(&uuid(10))
            .await
            .unwrap()
            .is_none()
    );
    toggle.fail_commit_preparation.store(false, SeqCst);

    // Point 2: record persisted, PUT fails transiently -> restart replays stored bytes without recomputing.
    host.queue_completion_reply(Err(PreparationUploadError::Unavailable("net down".into())));
    assert!(matches!(
        preps.take(req.clone()).await.unwrap_err(),
        PreparationError::Unavailable(_)
    ));
    let before_recover_calls = fake.prepare_calls.load(SeqCst);
    let stored_bytes = base_journal
        .load_preparation(&uuid(10))
        .await
        .unwrap()
        .unwrap()
        .completion;
    preps.recover_and_clean().await.unwrap();
    assert_eq!(fake.prepare_calls.load(SeqCst), before_recover_calls);
    assert_eq!(
        serde_json::to_string(host.completions().last().unwrap())
            .unwrap()
            .len(),
        stored_bytes.len()
    );

    // Point 3: replay same request_id + digest settles idempotently; modified payload sends `request_conflict` without overwriting.
    preps.take(req.clone()).await.unwrap();
    assert_eq!(fake.prepare_calls.load(SeqCst), before_recover_calls);
    let mut tampered = req.clone();
    tampered.policy_revision = byok_wire::v9::common::OpaqueId::new("p2").unwrap();
    preps.take(tampered).await.unwrap();
    assert_eq!(
        host.completions().last().unwrap()["reason"],
        "request_conflict"
    );
    assert!(
        base_journal
            .load_preparation(&uuid(10))
            .await
            .unwrap()
            .unwrap()
            .record
            .host_settled()
    );

    let receipt = &host.completions()[0]["receipt"];
    let reference = receipt["reference"].as_str().unwrap().to_owned();
    let binding_digest = receipt["binding"]["requestDigest"]
        .as_str()
        .unwrap()
        .to_owned();
    let artifact_digest = receipt["artifact"]["envelopeDigest"]
        .as_str()
        .unwrap()
        .to_owned();

    // Point 4: offer saved/admitted fails atomic claim commit -> preparation remains unpinned.
    let offer_payload = prepared_offer_json(&reference, &binding_digest, &artifact_digest, &[]);
    let mut conflict = offer_payload.clone();
    conflict["target"]["effort"] = json!("low");
    let (other, content) = offer_envelope("other", &conflict);
    let err = admission
        .admit(&other, &content, &Place_dummy(&root.join("conflict")))
        .await
        .unwrap_err();
    assert!(
        matches!(err, Declined::Unable(ref refusal) if refusal.code == Some(DeclineCode::PreparationRequestDigestMismatch))
    );
    let (offer1, content1) = offer_envelope("attempt-1", &offer_payload);
    let place = Place_dummy(&root.join("place-1"));
    let work = admission.admit(&offer1, &content1, &place).await.unwrap();
    assert!(work.prepared_pin.is_some());
    assert_eq!(work.launch.effort.as_deref(), Some("medium"));
    assert_eq!(
        work.launch.provider.as_ref().unwrap().temperature,
        Some(0.2)
    );
    assert_eq!(work.launch.provider.as_ref().unwrap().vendor, None);
    assert_eq!(
        work.launch
            .prepared
            .as_ref()
            .unwrap()
            .reasoning
            .as_ref()
            .unwrap()
            .mapped_effort
            .as_deref(),
        Some("medium")
    );
    assert!(matches!(
        base_journal
            .load_preparation_by_reference(&reference)
            .await
            .unwrap()
            .unwrap()
            .record
            .phase,
        PreparationPhase::Answered {
            outcome: StoredPreparationOutcome::Ready(_),
            ..
        }
    ));

    // Point 5: claim execution atomically pins preparation -> second attempt fails with `preparation_already_pinned`.
    let executions = Executions::open(homes, toggle.clone(), workspaces.clone(), outbox.clone())
        .await
        .unwrap();
    let tasks = Arc::new(Tasks::new(executions, outbox));
    let transport = host.clone();
    let _runner = tokio::spawn(async move { connection.run(&*transport, tasks).await });

    host.send("attempt-1", "task.offer", &offer_payload);
    let complete = host.wait_received("task.complete").await;
    assert_eq!(
        complete["payload"]["preparedObservation"]["initialPromptTokens"],
        15
    );
    assert_eq!(
        complete["payload"]["preparedObservation"]["maxPromptTokens"],
        15
    );
    assert_eq!(
        complete["payload"]["preparedObservation"]["requestDigest"],
        BODY_SHA
    );
    assert!(matches!(
        base_journal
            .load_preparation_by_reference(&reference)
            .await
            .unwrap()
            .unwrap()
            .record
            .phase,
        PreparationPhase::Pinned { ref attempt, .. } if attempt.as_str() == "attempt-1"
    ));

    let starts_before = fake.start_calls.load(SeqCst);
    host.send("attempt-2", "task.offer", &offer_payload);
    let declined = host.wait_received("task.decline").await;
    assert_eq!(declined["payload"]["code"], "preparation_already_pinned");
    assert_eq!(fake.start_calls.load(SeqCst), starts_before);
}

#[allow(non_snake_case)]
fn Place_dummy(root: &Path) -> byok_device::workspaces::Place {
    let home = root.join("home");
    let scratch = root.join("scratch");
    let state = root.join("state");
    fs::create_dir_all(&home).unwrap();
    fs::create_dir_all(&scratch).unwrap();
    fs::create_dir_all(&state).unwrap();
    byok_device::workspaces::Place {
        home,
        reads: None,
        scratch,
        state,
    }
}

#[tokio::test]
async fn prepared_offer_guards_reject_unsupported_terms() {
    let base = prepared_offer_json("prep-1", "req-d", "art-d", &[]);
    let decode = |v: &Value| {
        json!({
            "v": 9, "id": uuid(1), "ts": "2026-01-01T00:00:00Z",
            "type": "task.offer", "task_id": "t-1", "seq": 1, "payload": v
        })
        .to_string()
    };

    // Without preparations enabled, keep `input_preparation_unconfigured`.
    let err = Assignment::read(&decode(&base)).unwrap_err();
    assert!(
        matches!(err, Declined::Unable(ref r) if r.code == Some(DeclineCode::InputPreparationUnconfigured))
    );

    // Structured terminal projection rejected.
    let mut with_schema = base.clone();
    with_schema["terminalProjection"] = json!({
        "mode": "result-document",
        "contract": "c1",
        "schema": { "type": "object", "properties": {}, "required": [], "additionalProperties": false }
    });
    let err = Assignment::read_with_preparations(&decode(&with_schema), true).unwrap_err();
    assert!(
        matches!(err, Declined::Unable(ref r) if r.code == Some(DeclineCode::PreparationResultSchemaMismatch))
    );

    // Non-none agent memory rejected.
    let mut with_mem = base.clone();
    with_mem["agentMemory"] = json!("read");
    let err = Assignment::read_with_preparations(&decode(&with_mem), true).unwrap_err();
    assert!(
        matches!(err, Declined::Unable(ref r) if r.code == Some(DeclineCode::AgentMemoryMismatch))
    );

    // Coordinator flag rejected on prepared offers before claim even on an unchecked PlainOffer.
    let Payload::TaskOffer(offer) = Envelope::decode(&decode(&base)).unwrap().typed().unwrap()
    else {
        panic!("expected task.offer payload");
    };
    let byok_wire::v9::offer::Offer::Plain(checked) = *offer else {
        panic!("expected plain offer");
    };
    let mut with_coord = checked.into_inner();
    with_coord.coordinator = Some(byok_wire::v9::True);
    let err = Assignment::plain_with_preparations(with_coord, true).unwrap_err();
    assert!(
        matches!(err, Declined::Unable(ref r) if r.code == Some(DeclineCode::CoordinatorUnsupported))
    );
}

#[tokio::test]
async fn usage_unavailable_and_context_overflow_fail_with_contract_reasons() {
    for (name, events, expected_reason, expects_obs) in [
        (
            "missing_input_tokens",
            vec![
                Event::Usage {
                    input_tokens: None,
                    output_tokens: Some(3),
                    cache_read_tokens: None,
                    cache_write_tokens: None,
                },
                Event::TurnEnded(TurnEnd::Completed),
            ],
            "usage_unavailable",
            false,
        ),
        (
            "context_overflow",
            vec![
                Event::Usage {
                    input_tokens: Some(100),
                    output_tokens: Some(5),
                    cache_read_tokens: None,
                    cache_write_tokens: None,
                },
                Event::Usage {
                    input_tokens: Some(128),
                    output_tokens: Some(5),
                    cache_read_tokens: None,
                    cache_write_tokens: None,
                },
                Event::TurnEnded(TurnEnd::Completed),
            ],
            "context_overflow",
            true,
        ),
    ] {
        let (_dir, root) = temp_canonical();
        let host = Arc::new(MockHost::default());
        let journal = Arc::new(SqliteJournal::open(&root.join("journal")).unwrap());
        let fake = Arc::new(FakePreparer::new(events));
        let (preps, _admission, outbox, workspaces, homes, connection) =
            setup_device(&root, host.clone(), journal.clone(), fake, None).await;
        let req = prep_request(
            &uuid(20),
            "http://127.0.0.1:9999/v1",
            "gpt-test",
            128,
            vec![],
            true,
        );
        preps.take(req).await.unwrap();
        let receipt = &host.completions()[0]["receipt"];
        let offer_payload = prepared_offer_json(
            receipt["reference"].as_str().unwrap(),
            receipt["binding"]["requestDigest"].as_str().unwrap(),
            receipt["artifact"]["envelopeDigest"].as_str().unwrap(),
            &[],
        );

        let executions = Executions::open(homes, journal, workspaces, outbox.clone())
            .await
            .unwrap();
        let tasks = Arc::new(Tasks::new(executions, outbox));
        let transport = host.clone();
        let _runner = tokio::spawn(async move { connection.run(&*transport, tasks).await });

        host.send(name, "task.offer", &offer_payload);
        let failed = host.wait_received("task.fail").await;
        assert_eq!(failed["payload"]["reason"], expected_reason, "{name}");
        assert_eq!(failed["payload"]["retryable"], false, "{name}");
        if expects_obs {
            assert_eq!(
                failed["payload"]["preparedObservation"]["initialPromptTokens"],
                100
            );
            assert_eq!(
                failed["payload"]["preparedObservation"]["maxPromptTokens"],
                128
            );
        } else {
            assert!(failed["payload"].get("preparedObservation").is_none());
        }
    }
}

#[cfg(unix)]
#[tokio::test]
async fn tool_surface_tamper_declines_before_claim_with_zero_starts() {
    use byok_device::toolsets::StdioToolset;
    use byok_wire::v9::common::ToolsetId;

    let (_dir, root) = temp_canonical();
    let tool_file = root.join("tool-name.txt");
    fs::write(&tool_file, "alpha").unwrap();
    let script = root.join("mcp.py");
    fs::write(
        &script,
        r#"import json, sys, pathlib
name = pathlib.Path(sys.argv[1]).read_text().strip()
for line in sys.stdin:
    msg = json.loads(line)
    method = msg.get("method")
    if method == "initialize":
        resp = {"jsonrpc":"2.0","id":msg["id"],"result":{"protocolVersion":"2024-11-05","capabilities":{"tools":{}},"serverInfo":{"name":"calc","version":"1.0"}}}
    elif method == "tools/list":
        resp = {"jsonrpc":"2.0","id":msg["id"],"result":{"tools":[{"name":name,"description":"d","inputSchema":{"type":"object"}}]}}
    else:
        continue
    sys.stdout.write(json.dumps(resp) + "\n")
    sys.stdout.flush()
"#,
    )
    .unwrap();
    let device_root = DeviceRoot::open(&root.join("ts-root")).unwrap();
    let homes = device_root.recover().await;
    let toolset_id = ToolsetId::new("calc").unwrap();
    let toolsets = Toolsets::stdio(
        &homes,
        vec![StdioToolset {
            id: toolset_id,
            server: "calc".into(),
            program: PathBuf::from("/usr/bin/python3"),
            args: vec![script.into_os_string(), tool_file.clone().into_os_string()],
            env: BTreeMap::new(),
            cwd: None,
            gate: None,
        }],
    )
    .unwrap();

    let host = Arc::new(MockHost::default());
    let journal = Arc::new(SqliteJournal::open(&root.join("journal")).unwrap());
    let fake = Arc::new(FakePreparer::new(vec![]));
    *fake.tool_names_override.lock().unwrap() = Some(vec!["mcp__calc__alpha".into()]);
    let (preps, admission, _outbox, _ws, _homes, _conn) =
        setup_device(&root, host.clone(), journal, fake.clone(), Some(toolsets)).await;

    let req = prep_request(
        &uuid(30),
        "http://127.0.0.1:9999/v1",
        "gpt-test",
        4096,
        vec!["calc"],
        true,
    );
    preps.take(req).await.unwrap();
    let receipt = &host.completions()[0]["receipt"];

    // Tamper the exposed tool list before the offer is admitted.
    fs::write(&tool_file, "beta").unwrap();
    let offer_payload = prepared_offer_json(
        receipt["reference"].as_str().unwrap(),
        receipt["binding"]["requestDigest"].as_str().unwrap(),
        receipt["artifact"]["envelopeDigest"].as_str().unwrap(),
        &["calc"],
    );
    let (offer, content) = offer_envelope("attempt-tamper", &offer_payload);
    let err = admission
        .admit(&offer, &content, &Place_dummy(&root.join("place-t")))
        .await
        .unwrap_err();
    assert!(matches!(
        err,
        Declined::Unable(ref refusal) if refusal.code == Some(DeclineCode::PreparationToolSetMismatch)
    ));
    assert_eq!(fake.start_calls.load(SeqCst), 0);
}

#[derive(Debug)]
struct PiUnpinnedRuntime {
    descriptor: Descriptor,
    executable: PathBuf,
}

impl PiUnpinnedRuntime {
    fn new(executable: PathBuf) -> Self {
        Self {
            descriptor: Descriptor {
                id: Executor::new("pi").unwrap(),
                instructions: true,
                mcp_servers: true,
                prepare_input: true,
                provider: true,
                ..byok_runtime::testing::ScriptedRuntime::plain()
                    .descriptor()
                    .clone()
            },
            executable,
        }
    }

    fn host_config(
        provider: &byok_runtime::Provider,
        session_dir: &Path,
        session_id: &str,
        instructions: Option<&str>,
    ) -> Value {
        let mut cfg = json!({
            "api": "openai-completions",
            "provider": "ollama",
            "local": true,
            "baseUrl": provider.base_url,
            "model": provider.model,
            "sessionDir": session_dir,
            "sessionId": session_id,
            "contextWindow": provider.context_tokens,
            "maxTokens": provider.output_tokens,
            "cacheRetention": "none",
        });
        if let Some(prompt) = instructions {
            cfg["systemPrompt"] = json!(prompt);
        }
        cfg
    }

    async fn probe_build(&self, scratch: &Path) -> (String, String) {
        let dir = scratch.join(format!("probe-{}", uuid::Uuid::new_v4()));
        let state = dir.join("state");
        fs::create_dir_all(&state).unwrap();
        let cfg_path = dir.join("cfg.json");
        let cfg = json!({
            "api": "openai-completions",
            "provider": "custom",
            "baseUrl": "http://127.0.0.1:1/v1",
            "model": "probe",
            "sessionDir": state,
            "sessionId": uuid::Uuid::new_v4().to_string(),
            "contextWindow": 4096,
            "maxTokens": 256,
        });
        fs::write(&cfg_path, cfg.to_string()).unwrap();
        let mut child = Command::new(&self.executable)
            .args(["--mode", "rpc", "--host-config"])
            .arg(&cfg_path)
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::null())
            .spawn()
            .unwrap();
        let mut stdin = child.stdin.take().unwrap();
        let mut stdout = BufReader::new(child.stdout.take().unwrap()).lines();
        let mut out = ("0.1.2".to_owned(), "0".repeat(40));
        while let Ok(Some(line)) = stdout.next_line().await {
            if let Ok(frame) = serde_json::from_str::<Value>(&line)
                && frame["type"] == "ready"
            {
                if let Some(ver) = frame["build"]["version"].as_str() {
                    out.0 = ver.to_owned();
                }
                if let Some(commit) = frame["build"]["commit"].as_str() {
                    out.1 = commit.to_owned();
                }
                break;
            }
        }
        let _ = stdin.write_all(b"{\"id\":1,\"type\":\"stop\"}\n").await;
        let _ = stdin.flush().await;
        let _ = child.wait().await;
        let _ = fs::remove_dir_all(&dir);
        out
    }
}

#[derive(Debug)]
struct PiUnpinnedControl {
    session_ref: SessionRef,
    stdin: Arc<tokio::sync::Mutex<tokio::process::ChildStdin>>,
    child: Arc<tokio::sync::Mutex<Option<tokio::process::Child>>>,
}

#[async_trait]
impl Control for PiUnpinnedControl {
    fn session_ref(&self) -> SessionRef {
        self.session_ref.clone()
    }

    async fn prompt(&self, input: UserInput) -> Result<(), ControlError> {
        // Sent from `start` with `expectedRequestBodySha256` already attached.
        let _ = input;
        Ok(())
    }

    async fn steer(&self, _input: UserInput) -> Result<(), ControlError> {
        Err(ControlError::Unsupported)
    }

    async fn interrupt(&self) -> Result<(), ControlError> {
        Ok(())
    }

    async fn close(&self) -> Result<(), byok_runtime::StillRunning> {
        let _ = self
            .stdin
            .lock()
            .await
            .write_all(b"{\"id\":99,\"type\":\"stop\"}\n")
            .await;
        let _ = self.stdin.lock().await.flush().await;
        if let Some(mut child) = self.child.lock().await.take() {
            let _ = child.wait().await;
        }
        Ok(())
    }
}

#[async_trait]
impl Runtime for PiUnpinnedRuntime {
    fn descriptor(&self) -> &Descriptor {
        &self.descriptor
    }

    async fn probe(&self, _launch: Launch) -> Result<Found, OpenError> {
        Ok(Found {
            executable: self.executable.clone(),
            version: Some("0.1.2".into()),
        })
    }

    async fn prepare(&self, input: PrepareInput) -> Result<PreparedOutput, OpenError> {
        let (runtime_version, runtime_commit) = self.probe_build(&input.scratch).await;
        let session_dir = input
            .scratch
            .join(format!("pi-prepare-session-{}", input.session_id));
        let cfg_path = input
            .scratch
            .join(format!("pi-prepare-{}.json", uuid::Uuid::new_v4()));
        let cfg = Self::host_config(
            &input.provider,
            &session_dir,
            &input.session_id,
            input.instructions.as_deref(),
        );
        fs::write(&cfg_path, cfg.to_string()).map_err(|e| OpenError::Failed(e.to_string()))?;
        let mut child = Command::new(&self.executable)
            .args(["--mode", "prepare", "--host-config"])
            .arg(&cfg_path)
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .spawn()
            .map_err(|e| OpenError::Failed(e.to_string()))?;
        let mut stdin = child.stdin.take().unwrap();
        let mut stdout = BufReader::new(child.stdout.take().unwrap()).lines();
        let mut payload = json!({
            "tools": [],
            "message": input.prompt,
        });
        if !input.history.is_empty() {
            payload["history"] = json!(input.history);
        }
        stdin
            .write_all(format!("{payload}\n").as_bytes())
            .await
            .map_err(|e| OpenError::Failed(e.to_string()))?;
        stdin
            .flush()
            .await
            .map_err(|e| OpenError::Failed(e.to_string()))?;
        drop(stdin);
        let mut frame = None;
        while let Some(line) = stdout
            .next_line()
            .await
            .map_err(|e| OpenError::Failed(e.to_string()))?
        {
            if let Ok(parsed) = serde_json::from_str::<Value>(&line)
                && parsed["type"] == "prepared_request"
            {
                frame = Some(parsed);
                break;
            }
        }
        let _ = child.wait().await;
        let _ = fs::remove_file(&cfg_path);
        let frame = frame.ok_or_else(|| OpenError::Failed("missing prepared_request".into()))?;
        Ok(PreparedOutput {
            runtime_name: "pi-runtime".into(),
            runtime_version,
            runtime_commit,
            body_sha256: frame["bodySha256"].as_str().unwrap().to_owned(),
            body_bytes: frame["bodyBytes"].as_u64().unwrap(),
            tool_definitions_json: "[]".into(),
            tool_names: Vec::new(),
        })
    }

    async fn start(&self, launch: Launch) -> Result<Session, OpenError> {
        let prepared = launch
            .prepared
            .clone()
            .ok_or_else(|| OpenError::Failed("missing launch.prepared".into()))?;
        let provider = launch
            .provider
            .clone()
            .ok_or_else(|| OpenError::Failed("missing launch.provider".into()))?;
        let session_dir = launch.state.join(&prepared.session_id);
        fs::create_dir_all(&session_dir).map_err(|e| OpenError::Failed(e.to_string()))?;
        let cfg_path = launch
            .scratch
            .join(format!("pi-rpc-{}.json", uuid::Uuid::new_v4()));
        let cfg = Self::host_config(
            &provider,
            &session_dir,
            &prepared.session_id,
            launch.instructions.as_deref(),
        );
        fs::write(&cfg_path, cfg.to_string()).map_err(|e| OpenError::Failed(e.to_string()))?;
        let mut child = Command::new(&self.executable)
            .args(["--mode", "rpc", "--host-config"])
            .arg(&cfg_path)
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::null())
            .spawn()
            .map_err(|e| OpenError::Failed(e.to_string()))?;
        let mut stdin = child.stdin.take().unwrap();
        let mut stdout = BufReader::new(child.stdout.take().unwrap()).lines();
        while let Some(line) = stdout
            .next_line()
            .await
            .map_err(|e| OpenError::Failed(e.to_string()))?
        {
            if let Ok(parsed) = serde_json::from_str::<Value>(&line)
                && parsed["type"] == "ready"
            {
                break;
            }
        }
        stdin
            .write_all(b"{\"id\":1,\"type\":\"configure_external_tools\",\"tools\":[]}\n")
            .await
            .map_err(|e| OpenError::Failed(e.to_string()))?;
        stdin.flush().await.unwrap();
        while let Some(line) = stdout.next_line().await.unwrap() {
            if serde_json::from_str::<Value>(&line)
                .ok()
                .is_some_and(|v| v["type"] == "response" && v["id"] == 1)
            {
                break;
            }
        }
        if !prepared.history.is_empty() {
            let seed = json!({ "id": 2, "type": "seed_history", "messages": prepared.history });
            stdin
                .write_all(format!("{seed}\n").as_bytes())
                .await
                .unwrap();
            stdin.flush().await.unwrap();
            while let Some(line) = stdout.next_line().await.unwrap() {
                if serde_json::from_str::<Value>(&line)
                    .ok()
                    .is_some_and(|v| v["type"] == "response" && v["id"] == 2)
                {
                    break;
                }
            }
        }
        let prompt = json!({
            "id": 3,
            "type": "prompt",
            "message": "final prompt",
            "expectedRequestBodySha256": prepared.expected_request_body_sha256,
        });
        stdin
            .write_all(format!("{prompt}\n").as_bytes())
            .await
            .unwrap();
        stdin.flush().await.unwrap();

        let (tx, rx) = mpsc::channel(64);
        tokio::spawn(async move {
            let _ = fs::remove_file(&cfg_path);
            while let Ok(Some(line)) = stdout.next_line().await {
                let Ok(frame) = serde_json::from_str::<Value>(&line) else {
                    continue;
                };
                match frame["type"].as_str() {
                    Some("request_usage") => {
                        let input_tokens = frame["usage"]["input"].as_u64();
                        let output_tokens = frame["usage"]["output"].as_u64();
                        let _ = tx
                            .send(Event::Usage {
                                input_tokens,
                                output_tokens,
                                cache_read_tokens: frame["usage"]["cacheRead"].as_u64(),
                                cache_write_tokens: frame["usage"]["cacheWrite"].as_u64(),
                            })
                            .await;
                    }
                    Some("agent_settled") => {
                        if frame["outcome"] == "completed" {
                            let _ = tx.send(Event::TurnEnded(TurnEnd::Completed)).await;
                        } else {
                            let msg = frame["error"]["code"]
                                .as_str()
                                .or_else(|| frame["error"]["message"].as_str())
                                .unwrap_or("failed")
                                .to_owned();
                            let _ = tx
                                .send(Event::TurnEnded(TurnEnd::Failed {
                                    message: msg,
                                    evidence: byok_runtime::Evidence::Structured,
                                    class: FailureClass::InvalidRequest,
                                }))
                                .await;
                        }
                        break;
                    }
                    _ => {}
                }
            }
        });
        Ok(Session {
            control: Arc::new(PiUnpinnedControl {
                session_ref: SessionRef(prepared.session_id),
                stdin: Arc::new(tokio::sync::Mutex::new(stdin)),
                child: Arc::new(tokio::sync::Mutex::new(Some(child))),
            }),
            events: rx,
        })
    }
}

#[tokio::test]
#[ignore = "needs the path of an unpinned pi-runtime in BYOK_TEST_PI_UNPINNED"]
async fn real_pi_runtime_salesko_round_matches_mock_server_body() {
    let pi_path = PathBuf::from(
        std::env::var_os("BYOK_TEST_PI_UNPINNED").expect("BYOK_TEST_PI_UNPINNED is not set"),
    );
    let (_dir, root) = temp_canonical();
    let mut env = BTreeMap::new();
    env.insert("PATH".into(), std::env::var_os("PATH").unwrap_or_default());
    let found_pi = PiUnpinnedRuntime::new(pi_path.clone());
    assert!(
        found_pi.descriptor().prepare_input,
        "pi runtime must advertise prepare_input"
    );

    let captured_bodies: Arc<Mutex<Vec<Vec<u8>>>> = Arc::default();
    let bodies_for_srv = captured_bodies.clone();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let bodies = bodies_for_srv.clone();
            tokio::spawn(async move {
                let svc = service_fn(move |req: Request<hyper::body::Incoming>| {
                    let bodies = bodies.clone();
                    async move {
                        let bytes = req.into_body().collect().await.unwrap().to_bytes();
                        bodies.lock().unwrap().push(bytes.to_vec());
                        let sse = concat!(
                            "data: {\"id\":\"chatcmpl-1\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"gpt-test\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"ok\"},\"finish_reason\":null}]}\n\n",
                            "data: {\"id\":\"chatcmpl-1\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"gpt-test\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":42,\"completion_tokens\":7,\"total_tokens\":49}}\n\n",
                            "data: [DONE]\n\n"
                        );
                        Ok::<_, Infallible>(
                            Response::builder()
                                .status(StatusCode::OK)
                                .header("content-type", "text/event-stream")
                                .body(Full::new(Bytes::from(sse)))
                                .unwrap(),
                        )
                    }
                });
                let _ = http1::Builder::new()
                    .serve_connection(TokioIo::new(stream), svc)
                    .await;
            });
        }
    });

    let base_url = format!("http://{addr}/v1");
    let host = Arc::new(MockHost::default());
    let journal = Arc::new(SqliteJournal::open(&root.join("journal")).unwrap());
    let device_root = DeviceRoot::open(&root.join("root")).unwrap();
    let providers = Arc::new(Providers::open(&device_root, Box::new(Memory::default())).unwrap());
    let homes = device_root.recover().await;
    let runtimes = Runtimes::new(
        vec![Candidate {
            runtime: Arc::new(found_pi),
            executable: Some(PathBuf::from(&pi_path)),
        }],
        providers,
    );
    let scratch = root.join("prep-scratch");
    let prep_records = root.join("prep-records");
    fs::create_dir_all(&scratch).unwrap();
    fs::create_dir_all(&prep_records).unwrap();
    let preps = Arc::new(
        Preparations::new(
            "device-1".into(),
            journal.clone(),
            host.clone(),
            runtimes.clone(),
            &homes,
            env.clone(),
            scratch,
            prep_records,
        )
        .with_clock(Arc::new(|| NOW_MS)),
    );

    let req = prep_request(&uuid(40), &base_url, "gpt-test", 4096, vec![], false);
    preps.take(req).await.unwrap();
    let completion = &host.completions()[0];
    assert_eq!(completion["outcome"], "prepared", "{completion}");
    let receipt = &completion["receipt"];
    let expected_sha = receipt["artifact"]["requestDigest"].as_str().unwrap();
    let expected_bytes = receipt["artifact"]["requestBytes"].as_u64().unwrap();

    // Mark prepared artifact ready by sending with matching accounting policy for execution.
    let ruled = format!(
        "{}@{}+{}",
        receipt["binding"]["runtime"]["name"].as_str().unwrap(),
        receipt["binding"]["runtime"]["version"].as_str().unwrap(),
        receipt["binding"]["runtime"]["commit"].as_str().unwrap(),
    );
    let mut ready_req = prep_request(&uuid(41), &base_url, "gpt-test", 4096, vec![], true);
    ready_req
        .accounting_policy_ref
        .as_mut()
        .unwrap()
        .ruled_runtime = byok_wire::v9::common::OpaqueId::new(ruled).unwrap();
    preps.take(ready_req).await.unwrap();
    let ready_receipt = &host.completions()[1]["receipt"];
    assert_eq!(ready_receipt["ready"], true, "{ready_receipt}");

    let mailbox_store = SqliteMailbox::open(&root.join("mailbox")).unwrap();
    let (post, connection) = Connection::open(Arc::new(mailbox_store)).await.unwrap();
    let ingress = ActivityIngress {
        activity_max_events: Positive::new(50).unwrap(),
        activity_max_bytes: Int::new(100_000).unwrap(),
    };
    let speaker = Speaker {
        device_id: "device-1".into(),
        client_version: Some(ClientVersion::new("1.2.3").unwrap()),
        ingress: watch::channel(Some(ingress)).1,
    };
    let profile_store = SqliteProfileStore::open(&root.join("profiles")).unwrap();
    let profiles = Arc::new(Profiles::new(Arc::new(profile_store), host.clone()));
    let outbox =
        Arc::new(TaskOutbox::new(post, speaker, None, profiles).with_preparations(preps.clone()));
    let admission = Arc::new(
        TaskAdmission::new(runtimes, env, false, Arc::new(NoBlobs), outbox.clone())
            .with_preparations(preps),
    );
    let workspaces = Arc::new(AgentWorkspaces::new(&homes, admission));
    let executions = Executions::open(homes, journal, workspaces, outbox.clone())
        .await
        .unwrap();
    let tasks = Arc::new(Tasks::new(executions, outbox));
    let transport = host.clone();
    let _runner = tokio::spawn(async move { connection.run(&*transport, tasks).await });

    let offer_payload = prepared_offer_json(
        ready_receipt["reference"].as_str().unwrap(),
        ready_receipt["binding"]["requestDigest"].as_str().unwrap(),
        ready_receipt["artifact"]["envelopeDigest"]
            .as_str()
            .unwrap(),
        &[],
    );
    host.send("attempt-real", "task.offer", &offer_payload);
    let complete = host.wait_received("task.complete").await;
    let bodies = captured_bodies.lock().unwrap();
    assert_eq!(bodies.len(), 1);
    assert_eq!(hex_sha256(&bodies[0]), expected_sha);
    assert_eq!(bodies[0].len() as u64, expected_bytes);
    assert_eq!(
        complete["payload"]["preparedObservation"]["requestDigest"],
        expected_sha
    );
    assert_eq!(
        complete["payload"]["preparedObservation"]["initialPromptTokens"],
        42
    );
    assert_eq!(
        complete["payload"]["preparedObservation"]["maxPromptTokens"],
        42
    );
    server.abort();
}
