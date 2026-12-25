//! `ADR-0015` Part 5 tests: coordinator/HTTP contract for `agent.input.preparation` and a full
//! in-process `byok-host::http::App` <-> `byok-device` Salesko round-trip.

#![allow(clippy::unwrap_used)]

mod support;

use async_trait::async_trait;
use byok_device::admission::TaskAdmission;
use byok_device::connection::{HttpTransport, Introduction};
use byok_device::executions::{Executions, Unacknowledged};
use byok_device::home::DeviceRoot;
use byok_device::http::Client;
use byok_device::identity::{Identity, Secrets};
use byok_device::mailbox::{Answer as MailAnswer, Connection, Halt, Incoming, Receiver};
use byok_device::preparations::Preparations;
use byok_device::providers::Providers;
use byok_device::runtimes::{Candidate, Runtimes};
use byok_device::tasks::{CAPABILITIES, TaskOutbox, Tasks};
use byok_device::workspaces::AgentWorkspaces;
use byok_host::http::{AddressKey, App, Live, Settings, Usage};
use byok_host::runs::{Follower, PreparationHostError, Runs};
use byok_kernel::{AttemptId, Executor, InstallationId, TenantId};
use byok_platform::key_store::KeyStoreError;
use byok_runtime::{
    Control, ControlError, Descriptor, Event, Found, Launch, OpenError, PrepareInput,
    PreparedHistoryMessage, PreparedOutput, PreparedRole, Runtime, Session, SessionRef,
    StillRunning, TurnEnd, UserInput,
};
use byok_store::runs::{RowChange, RunStore};
use byok_store::{
    FileBlobs, SqliteJournal, SqliteMailbox, SqliteProfileStore, SqliteStore, StoreError,
};
use byok_wire::v9::common::{ClientVersion, Uuid};
use byok_wire::v9::http::{InputPreparationReadback, InputPreparationReadbackState};
use byok_wire::v9::input_preparation::{InputPreparation, RuntimeIdentity};
use byok_wire::v9::{Envelope, List, MessageType, Payload, date_time};
use http::{Method, StatusCode};
use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};
use std::collections::BTreeMap;
use std::fs;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use support::{BLOBS, Contents, Host, PRODUCT, START, TestClock, submit_offer, tenant};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

const PREP_CAP: &str = "agent-input-preparation-v9";
const COMMIT_HEX: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const BODY_SHA: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";

fn uuid(n: usize) -> String {
    format!("00000000-0000-4000-8000-{n:012x}")
}

fn sha256_hex(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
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

fn sample_preparation(
    request_id: &str,
    base_url: &str,
    model_id: &str,
    policy_revision: &str,
    agent_id: &str,
    profile_revision: &str,
) -> InputPreparation {
    let context_doc = json!({
        "prompt": { "systemPrompt": "You are Salesko." },
        "messages": [
            { "role": "user", "text": "prior question" },
            { "role": "assistant", "text": "prior answer" },
            { "role": "user", "text": "final prompt" }
        ]
    });
    let payload = json!({
        "agentMemory": "none",
        "requestId": request_id,
        "agentRef": { "agentId": agent_id, "profileRevision": profile_revision },
        "profileId": "prof-1",
        "policyRevision": policy_revision,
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
                "contextWindow": 32000,
                "maxTokens": 512,
                "compat": { "supportsStore": false }
            },
            "options": {
                "cacheRetention": "none",
                "maxTokens": 256
            }
        },
        "deadlineAt": date_time(START + 3_600_000),
        "context": { "inline": context_doc.to_string() },
        "requiredToolsets": [],
        "accountingPolicyRef": {
            "revision": "acct-1",
            "ruledRuntime": format!("pi-runtime@0.1.2+{COMMIT_HEX}"),
            "ruledTarget": { "endpoint": base_url, "modelId": model_id },
            "ruledResidualKeys": []
        }
    });
    let Payload::AgentInputPreparation(push) =
        Payload::decode(MessageType::AgentInputPreparation, &payload.to_string()).unwrap()
    else {
        panic!("expected agent.input.preparation payload");
    };
    *push
}

fn rejected_body(
    request_id: &str,
    agent_id: &str,
    profile_revision: &str,
    profile_id: &str,
    policy_revision: &str,
    reason: &str,
) -> Value {
    json!({
        "outcome": "rejected",
        "requestId": request_id,
        "agentRef": { "agentId": agent_id, "profileRevision": profile_revision },
        "profileId": profile_id,
        "policyRevision": policy_revision,
        "reason": reason
    })
}

fn prepared_body(
    device_id: &str,
    push: &InputPreparation,
    profile_id: &str,
    policy_revision: &str,
    base_url: &str,
    model_id: &str,
) -> Value {
    let request_id = push.request_id.as_str();
    let agent_id = push.agent_ref.agent_id.as_str();
    let profile_revision = push.agent_ref.profile_revision.as_str();
    let digest = "c".repeat(64);
    let env_digest = "d".repeat(64);
    let tool_digest = "e".repeat(64);
    json!({
        "outcome": "prepared",
        "requestId": request_id,
        "agentRef": { "agentId": agent_id, "profileRevision": profile_revision },
        "profileId": profile_id,
        "policyRevision": policy_revision,
        "receipt": {
            "reference": "prep-ref-1",
            "state": "prepared",
            "binding": {
                "agentMemory": "none",
                "scopeId": agent_id,
                "deviceId": device_id,
                "agentRef": agent_id,
                "profileId": profile_id,
                "profileRevision": profile_revision,
                "source": { "revision": "s1", "digest": "d1" },
                "target": { "endpoint": base_url, "modelId": model_id },
                "policyRevision": policy_revision,
                "runtime": {
                    "name": "pi-runtime",
                    "version": "0.1.2",
                    "commit": COMMIT_HEX
                },
                "requestDigest": digest,
                "accountingPolicyRef": {
                    "revision": "acct-1",
                    "ruledRuntime": format!("pi-runtime@0.1.2+{COMMIT_HEX}"),
                    "ruledTarget": { "endpoint": base_url, "modelId": model_id },
                    "ruledResidualKeys": []
                }
            },
            "artifact": {
                "requestDigest": BODY_SHA,
                "envelopeDigest": env_digest,
                "toolManifestDigest": tool_digest,
                "requestBytes": 128,
                "projectionBytes": 128,
                "projection": {
                    "version": 3,
                    "kind": "content_complete",
                    "digest": BODY_SHA
                },
                "residual": [],
                "observationDigest": tool_digest,
                "toolBindingDigest": tool_digest,
                "toolNames": []
            },
            "ready": true,
            "readinessReasons": [],
            "artifactExpiresAt": date_time(START + 900_000)
        }
    })
}

struct CountingFollower {
    preparations: AtomicUsize,
}

#[async_trait]
impl Follower for CountingFollower {
    async fn follow(
        &self,
        _: byok_host::runs::Followed<'_>,
    ) -> Result<byok_host::runs::Added, StoreError> {
        Ok(byok_host::runs::Added::default())
    }

    async fn preparation(
        &self,
        _: &dyn RunStore,
        _: &TenantId,
        _: &InstallationId,
        _: &InputPreparationReadback,
        _: u64,
    ) -> Result<Vec<RowChange>, StoreError> {
        self.preparations.fetch_add(1, SeqCst);
        Ok(Vec::new())
    }
}

fn hello_message(id: &str, device_id: &str, capabilities: &[&str]) -> Value {
    json!({
        "v": 9,
        "id": id,
        "ts": date_time(START),
        "type": "conn.hello",
        "payload": {
            "protocolVersions": [9],
            "capabilities": capabilities,
            "deviceId": device_id,
            "productId": PRODUCT,
            "harnesses": []
        }
    })
}

#[tokio::test]
async fn http_and_coordinator_contract() {
    let dir = tempfile::tempdir().unwrap();
    let follower = Arc::new(CountingFollower {
        preparations: AtomicUsize::new(0),
    });
    let clock = Arc::new(TestClock {
        now: std::sync::atomic::AtomicU64::new(START),
        meanwhile: Mutex::default(),
        failures: Mutex::default(),
    });
    let store = Arc::new(SqliteStore::open(&dir.path().join("byok.sqlite")).unwrap());
    let blobs = Arc::new(FileBlobs::open(&dir.path().join("blobs"), BLOBS).unwrap());
    let contents = Arc::<Contents>::default();
    let app = App {
        runs: Runs::new(store, blobs, follower.clone()),
        results: contents,
        address_key: AddressKey::new([7; 32]),
        live: Live::default(),
        usage: Usage::default(),
        login: Arc::new(TestLogin),
        environment: clock.clone(),
        settings: Settings {
            hold_ms: 0,
            ..Settings::default()
        },
    };
    let host = Host {
        app,
        clock,
        contents: Arc::default(),
        dir,
    };

    let dev_a = host.pair("a", 1).await;
    let dev_b = host.pair("a", 2).await;
    let dev_c = host.pair("a", 3).await;
    assert_eq!(
        host.outcome_of(&dev_a, hello_message(&uuid(1), &dev_a.id, &[PREP_CAP]))
            .await,
        "accepted -"
    );
    assert_eq!(
        host.outcome_of(&dev_b, hello_message(&uuid(2), &dev_b.id, &[PREP_CAP]))
            .await,
        "accepted -"
    );
    assert_eq!(
        host.outcome_of(&dev_c, hello_message(&uuid(3), &dev_c.id, &[]))
            .await,
        "accepted -"
    );

    let owner = tenant("a");
    let inst_a = InstallationId::new(&dev_a.id).unwrap();
    let inst_c = InstallationId::new(&dev_c.id).unwrap();
    let req_id = uuid(100);
    let base_url = "http://127.0.0.1:9000/v1";
    let model_id = "gpt-test";
    let push = sample_preparation(&req_id, base_url, model_id, "p1", "agent-1", "rev 1");

    // Device without capability fails with Unable.
    assert!(matches!(
        host.app
            .runs
            .prepare_input(&owner, &inst_c, &push, START)
            .await,
        Err(PreparationHostError::Unable)
    ));

    // Create pending preparation, replay identical, and reject conflicting payload.
    let pending = host
        .app
        .runs
        .prepare_input(&owner, &inst_a, &push, START)
        .await
        .unwrap();
    assert!(matches!(
        pending.state,
        InputPreparationReadbackState::Pending
    ));

    let replayed = host
        .app
        .runs
        .prepare_input(&owner, &inst_a, &push, START + 1)
        .await
        .unwrap();
    assert_eq!(replayed, pending);

    let differing = sample_preparation(&req_id, base_url, "other-model", "p1", "agent-1", "rev 1");
    assert!(matches!(
        host.app
            .runs
            .prepare_input(&owner, &inst_a, &differing, START + 2)
            .await,
        Err(PreparationHostError::RequestConflict)
    ));

    // Poll delivers exactly one AgentInputPreparation event while pending.
    let (status, body) = host.poll(&dev_a, "cursor=0").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let polled: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(polled["events"].as_array().unwrap().len(), 1);
    let env = Envelope::decode(&polled["events"][0].to_string()).unwrap();
    assert_eq!(env.message_type(), MessageType::AgentInputPreparation);

    // Percent-encoded GET status checks.
    let ok_query =
        format!("/byok/input-preparations/{req_id}?agentId=agent-1&profileRevision=rev%201");
    let (status, body) = host
        .send(
            dev_a
                .request(Method::GET, &ok_query)
                .body(String::new())
                .unwrap(),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["status"], "pending");

    // Cross-device GET -> 404.
    let (status, body) = host
        .send(
            dev_b
                .request(Method::GET, &ok_query)
                .body(String::new())
                .unwrap(),
        )
        .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    assert_eq!(body["error"], "input_preparation_request_not_found");

    // Wrong agentRef GET -> 404.
    let wrong_agent =
        format!("/byok/input-preparations/{req_id}?agentId=other&profileRevision=rev%201");
    let (status, body) = host
        .send(
            dev_a
                .request(Method::GET, &wrong_agent)
                .body(String::new())
                .unwrap(),
        )
        .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");

    // Bad/missing/duplicate query and invalid UUID path -> 422.
    for bad_path in [
        "/byok/input-preparations/not-a-uuid?agentId=a&profileRevision=1".to_owned(),
        format!("/byok/input-preparations/{req_id}/extra?agentId=a&profileRevision=1"),
        format!("/byok/input-preparations/{req_id}?agentId=agent-1"),
        format!(
            "/byok/input-preparations/{req_id}?agentId=agent-1&agentId=dup&profileRevision=rev%201"
        ),
        format!(
            "/byok/input-preparations/{req_id}?agentId=agent-1&profileRevision=rev%201&extra=x"
        ),
    ] {
        let (status, _) = host
            .send(
                dev_a
                    .request(Method::GET, &bad_path)
                    .body(String::new())
                    .unwrap(),
            )
            .await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{bad_path}");
    }

    // PUT mismatches (path, profileId, policyRevision) -> 422; cross-device -> 404.
    let put_path = format!("/byok/input-preparations/{req_id}/completion");
    let valid_put = prepared_body(&dev_a.id, &push, "prof-1", "p1", base_url, model_id);
    let other_path = format!("/byok/input-preparations/{}/completion", uuid(101));
    for (dev, path, payload, expected_status, expected_code) in [
        (
            &dev_a,
            other_path.as_str(),
            valid_put.clone(),
            StatusCode::UNPROCESSABLE_ENTITY,
            "input_preparation_receipt_mismatch",
        ),
        (
            &dev_a,
            put_path.as_str(),
            prepared_body(&dev_a.id, &push, "wrong-prof", "p1", base_url, model_id),
            StatusCode::UNPROCESSABLE_ENTITY,
            "input_preparation_receipt_mismatch",
        ),
        (
            &dev_a,
            put_path.as_str(),
            prepared_body(&dev_a.id, &push, "prof-1", "wrong-pol", base_url, model_id),
            StatusCode::UNPROCESSABLE_ENTITY,
            "input_preparation_receipt_mismatch",
        ),
        (
            &dev_b,
            put_path.as_str(),
            valid_put.clone(),
            StatusCode::NOT_FOUND,
            "input_preparation_request_not_found",
        ),
    ] {
        let (status, body) = host
            .send(
                dev.request(Method::PUT, path)
                    .body(payload.to_string())
                    .unwrap(),
            )
            .await;
        assert_eq!(status, expected_status, "{path}: {body}");
        assert_eq!(body["error"], expected_code, "{path}: {body}");
    }

    // Valid PUT -> 200 Prepared (Follower invoked once).
    let (status, body) = host
        .send(
            dev_a
                .request(Method::PUT, &put_path)
                .body(valid_put.to_string())
                .unwrap(),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["status"], "prepared");
    assert_eq!(follower.preparations.load(SeqCst), 1);

    // Replay identical PUT -> 200 Prepared without invoking Follower again.
    let (status, replay_body) = host
        .send(
            dev_a
                .request(Method::PUT, &put_path)
                .body(valid_put.to_string())
                .unwrap(),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{replay_body}");
    assert_eq!(replay_body, body);
    assert_eq!(follower.preparations.load(SeqCst), 1);

    // Conflicting PUT -> 409.
    let conflict = rejected_body(&req_id, "agent-1", "rev 1", "prof-1", "p1", "cancelled");
    let (status, body) = host
        .send(
            dev_a
                .request(Method::PUT, &put_path)
                .body(conflict.to_string())
                .unwrap(),
        )
        .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["error"], "input_preparation_completion_conflict");

    // GET now returns Prepared; completed record is no longer rendered on /byok/events.
    let (status, body) = host
        .send(
            dev_a
                .request(Method::GET, &ok_query)
                .body(String::new())
                .unwrap(),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["status"], "prepared");
    let (status, raw) = host.poll(&dev_a, "cursor=0").await;
    assert_eq!(status, StatusCode::OK, "{raw}");
    let after: Value = serde_json::from_str(&raw).unwrap();
    assert!(after["events"].as_array().unwrap().is_empty(), "{after}");

    // Revoking device A clears preparation records.
    assert!(host.app.revoke(&owner, &inst_a).await.unwrap());
    assert!(
        host.app
            .runs
            .preparation_status(
                &owner,
                &inst_a,
                &Uuid::new(&req_id).unwrap(),
                &push.agent_ref,
            )
            .await
            .unwrap()
            .is_none()
    );
    let (status, _) = host
        .send(
            dev_a
                .request(Method::GET, &ok_query)
                .body(String::new())
                .unwrap(),
        )
        .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
}

struct TestLogin;

#[async_trait]
impl byok_host::http::Login for TestLogin {
    async fn owner(
        &self,
        request: &http::request::Parts,
    ) -> Result<Option<byok_host::http::Owner>, byok_host::http::Failure> {
        Ok(request
            .headers
            .get(http::header::COOKIE)
            .map(|value| byok_host::http::Owner {
                tenant: tenant(value.to_str().unwrap()),
                product: PRODUCT.into(),
            }))
    }
}

#[derive(Clone, Default)]
struct MemorySecrets(Arc<Mutex<BTreeMap<String, Vec<u8>>>>);

impl Secrets for MemorySecrets {
    fn read(&self, name: &str) -> Result<Option<Vec<u8>>, KeyStoreError> {
        Ok(self.0.lock().unwrap().get(name).cloned())
    }

    fn write(&self, name: &str, secret: &[u8]) -> Result<(), KeyStoreError> {
        self.0
            .lock()
            .unwrap()
            .insert(name.to_owned(), secret.to_vec());
        Ok(())
    }

    fn delete(&self, name: &str) -> Result<(), KeyStoreError> {
        self.0.lock().unwrap().remove(name);
        Ok(())
    }
}

#[derive(Debug)]
struct PreparingFakeRuntime {
    descriptor: Descriptor,
    seen_prepared: Arc<Mutex<Vec<byok_runtime::PreparedLaunch>>>,
    seen_prompts: Arc<Mutex<Vec<String>>>,
}

impl PreparingFakeRuntime {
    fn new(
        seen_prepared: Arc<Mutex<Vec<byok_runtime::PreparedLaunch>>>,
        seen_prompts: Arc<Mutex<Vec<String>>>,
    ) -> Self {
        let mut descriptor = byok_runtime::testing::ScriptedRuntime::plain()
            .descriptor()
            .clone();
        descriptor.id = Executor::new("pi").unwrap();
        descriptor.provider = true;
        descriptor.provider_key = true;
        descriptor.instructions = true;
        descriptor.usage_per_request = true;
        descriptor.prepare_input = true;
        Self {
            descriptor,
            seen_prepared,
            seen_prompts,
        }
    }

    fn body_bytes(
        model: &str,
        instructions: Option<&str>,
        history: &[PreparedHistoryMessage],
        prompt: &str,
    ) -> Vec<u8> {
        json!({
            "model": model,
            "instructions": instructions,
            "history": history,
            "prompt": prompt,
        })
        .to_string()
        .into_bytes()
    }
}

#[derive(Debug)]
struct FakePreparedControl {
    session_ref: SessionRef,
    events: mpsc::Sender<Event>,
    seen_prompts: Arc<Mutex<Vec<String>>>,
}

#[async_trait]
impl Control for FakePreparedControl {
    fn session_ref(&self) -> SessionRef {
        self.session_ref.clone()
    }

    async fn prompt(&self, input: UserInput) -> Result<(), ControlError> {
        self.seen_prompts.lock().unwrap().push(input.text);
        let _ = self
            .events
            .send(Event::Usage {
                input_tokens: Some(42),
                output_tokens: Some(7),
                cache_read_tokens: None,
                cache_write_tokens: None,
            })
            .await;
        let _ = self
            .events
            .send(Event::Text {
                delta: "salesko-ok".into(),
            })
            .await;
        let _ = self.events.send(Event::TurnEnded(TurnEnd::Completed)).await;
        Ok(())
    }

    async fn steer(&self, _: UserInput) -> Result<(), ControlError> {
        Err(ControlError::Unsupported)
    }

    async fn interrupt(&self) -> Result<(), ControlError> {
        Ok(())
    }

    async fn close(&self) -> Result<(), StillRunning> {
        Ok(())
    }
}

#[async_trait]
impl Runtime for PreparingFakeRuntime {
    fn descriptor(&self) -> &Descriptor {
        &self.descriptor
    }

    async fn probe(&self, _: Launch) -> Result<Found, OpenError> {
        Ok(Found {
            executable: "/fake/pi-runtime".into(),
            version: Some("0.1.2".into()),
        })
    }

    async fn prepare(&self, input: PrepareInput) -> Result<PreparedOutput, OpenError> {
        let bytes = Self::body_bytes(
            &input.provider.model,
            input.instructions.as_deref(),
            &input.history,
            &input.prompt,
        );
        Ok(PreparedOutput {
            runtime_name: "pi-runtime".into(),
            runtime_version: "0.1.2".into(),
            runtime_commit: COMMIT_HEX.into(),
            body_sha256: sha256_hex(&bytes),
            body_bytes: bytes.len() as u64,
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
            .as_ref()
            .ok_or_else(|| OpenError::Failed("missing launch.provider".into()))?;
        let expected = Self::body_bytes(
            &provider.model,
            launch.instructions.as_deref(),
            &prepared.history,
            "final prompt",
        );
        assert_eq!(sha256_hex(&expected), prepared.expected_request_body_sha256);
        assert!(prepared.hide_built_in_tools);
        assert_eq!(
            prepared.history,
            vec![
                PreparedHistoryMessage {
                    role: PreparedRole::User,
                    text: "prior question".into(),
                },
                PreparedHistoryMessage {
                    role: PreparedRole::Assistant,
                    text: "prior answer".into(),
                },
            ]
        );
        self.seen_prepared.lock().unwrap().push(prepared.clone());
        let (tx, rx) = mpsc::channel(16);
        Ok(Session {
            control: Arc::new(FakePreparedControl {
                session_ref: SessionRef(prepared.session_id),
                events: tx,
                seen_prompts: self.seen_prompts.clone(),
            }),
            events: rx,
        })
    }
}

struct PrepWatched {
    tasks: Tasks,
}

#[async_trait]
impl Receiver for PrepWatched {
    async fn take(&self, incoming: Incoming) -> Result<(), Unacknowledged> {
        self.tasks.take(incoming).await
    }

    fn answered(&self, message: &Envelope, answer: MailAnswer) {
        self.tasks.answered(message, answer);
    }
}

async fn start_prepared_device(
    identity: &Arc<Identity>,
    root: DeviceRoot,
    place: &Path,
    device_id: String,
    candidate: Candidate,
) -> (Arc<HttpTransport>, JoinHandle<Halt>) {
    let caps = CAPABILITIES.map(str::to_owned).to_vec();
    let introduction = Introduction {
        capabilities: List::new(caps).unwrap(),
        client_version: Some(ClientVersion::new("1.2.3").unwrap()),
        harnesses: byok_wire::v9::conn::Inventory::new(vec![]).unwrap(),
        runtime_unavailable: None,
        configured_toolsets: None,
    }
    .with_input_preparation()
    .unwrap();
    let transport = Arc::new(HttpTransport::new(identity.clone(), introduction).unwrap());
    let mailbox = SqliteMailbox::open(&place.join(transport.mailbox_file())).unwrap();
    let (post, connection) = Connection::open(Arc::new(mailbox)).await.unwrap();
    let providers = Arc::new(Providers::open(&root, Box::<MemorySecrets>::default()).unwrap());
    let runtimes = Runtimes::new(vec![candidate], providers);
    let homes = root.recover().await;
    let journal = Arc::new(SqliteJournal::open(&place.join(transport.journal_file())).unwrap());
    let scratch = place.join("prep-scratch");
    let records = place.join("prep-records");
    fs::create_dir_all(&scratch).unwrap();
    fs::create_dir_all(&records).unwrap();
    let preps = Arc::new(
        Preparations::new(
            device_id,
            journal.clone(),
            transport.preparation_receipts(),
            runtimes.clone(),
            &homes,
            BTreeMap::new(),
            scratch,
            records,
        )
        .with_clock(Arc::new(|| START)),
    );
    let profiles = SqliteProfileStore::open(&place.join(transport.profiles_file())).unwrap();
    let profiles = Arc::new(transport.profiles(Arc::new(profiles)));
    let outbox = Arc::new(
        TaskOutbox::new(
            post,
            transport.speaker(),
            Some(Arc::new(transport.blobs())),
            profiles,
        )
        .with_preparations(preps.clone()),
    );
    let admission = TaskAdmission::new(
        runtimes,
        BTreeMap::new(),
        false,
        Arc::new(transport.blobs()),
        outbox.clone(),
    )
    .with_preparations(preps);
    let workspaces = Arc::new(AgentWorkspaces::new(&homes, Arc::new(admission)));
    let executions = Executions::open(homes, journal, workspaces, outbox.clone())
        .await
        .unwrap();
    let tasks = Tasks::new(executions, outbox);
    let receiver = Arc::new(PrepWatched { tasks });
    let t = transport.clone();
    let running = tokio::spawn(async move { connection.run(&*t, receiver).await });
    (transport, running)
}

#[tokio::test(flavor = "multi_thread")]
async fn host_to_device_salesko_round_trip() {
    let dir = tempfile::tempdir().unwrap();
    let place = dir.path().canonicalize().unwrap();
    let clock = Arc::new(TestClock {
        now: std::sync::atomic::AtomicU64::new(START),
        meanwhile: Mutex::default(),
        failures: Mutex::default(),
    });
    let contents = Arc::<Contents>::default();
    let app = App {
        runs: Runs::alone(
            Arc::new(SqliteStore::open(&place.join("byok.sqlite")).unwrap()),
            Arc::new(FileBlobs::open(&place.join("blobs"), BLOBS).unwrap()),
        ),
        results: contents.clone(),
        address_key: AddressKey::new([9; 32]),
        live: Live::default(),
        usage: Usage::default(),
        login: Arc::new(TestLogin),
        environment: clock,
        settings: Settings {
            hold_ms: 500,
            ..Settings::default()
        },
    };
    let client = Client::in_process({
        let app = app.clone();
        move |req| {
            let app = app.clone();
            async move { app.handle(req).await }
        }
    });

    let root = DeviceRoot::open(&place.join("root")).unwrap();
    let identity = Arc::new(
        Identity::open_with_client(&root, PRODUCT, client, Box::<MemorySecrets>::default())
            .unwrap(),
    );
    let code = app
        .issue_pairing_code(byok_host::http::Owner {
            tenant: tenant("a"),
            product: PRODUCT.into(),
        })
        .await
        .unwrap()
        .code;
    let installation = identity.pair(&code).await.unwrap();
    let device_id = installation.device_id.as_str().to_owned();
    let inst_id = InstallationId::new(&device_id).unwrap();
    let owner = tenant("a");

    let seen_prepared = Arc::new(Mutex::new(Vec::new()));
    let seen_prompts = Arc::new(Mutex::new(Vec::new()));
    let candidate = Candidate {
        runtime: Arc::new(PreparingFakeRuntime::new(
            seen_prepared.clone(),
            seen_prompts.clone(),
        )),
        executable: None,
    };
    let (transport, running) =
        start_prepared_device(&identity, root, &place, device_id.clone(), candidate).await;

    // Wait for `conn.hello` to record `agent-input-preparation-v9`.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let req_id = uuid(200);
    let base_url = "http://127.0.0.1:9100/v1";
    let push = sample_preparation(&req_id, base_url, "gpt-test", "p1", "agent-1", "r1");
    loop {
        match app.runs.prepare_input(&owner, &inst_id, &push, START).await {
            Ok(_) => break,
            Err(PreparationHostError::Unable) if tokio::time::Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            Err(err) => panic!("prepare_input failed: {err}"),
        }
    }

    // Wait for device to prepare, PUT completion, and verify readback via Session::readback.
    let receipts = transport.preparation_receipts();
    let readback = loop {
        let current = receipts.readback(&req_id, &push.agent_ref).await.unwrap();
        match current.state {
            InputPreparationReadbackState::Prepared { .. } => break current,
            InputPreparationReadbackState::Pending if tokio::time::Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            other @ (InputPreparationReadbackState::Pending
            | InputPreparationReadbackState::Rejected { .. }) => {
                panic!("unexpected preparation state: {other:?}")
            }
        }
    };
    let InputPreparationReadbackState::Prepared { receipt, .. } = &readback.state else {
        unreachable!();
    };
    assert!(receipt.ready);
    assert_eq!(
        receipt.binding.runtime,
        RuntimeIdentity::Program(byok_wire::v9::input_preparation::ProgramRuntimeIdentity {
            name: byok_wire::v9::common::OpaqueId::new("pi-runtime").unwrap(),
            version: byok_wire::v9::common::OpaqueId::new("0.1.2").unwrap(),
            commit: byok_wire::v9::input_preparation::GitCommit::new(COMMIT_HEX).unwrap(),
        })
    );
    let artifact = receipt.artifact.as_ref().unwrap();

    // Submit prepared task.offer referencing the receipt and wait for Completed outcome.
    let offer = json!({
        "agentRef": { "agentId": "agent-1", "profileRevision": "r1" },
        "session": { "mode": "fresh" },
        "preparation": {
            "reference": receipt.reference.as_str(),
            "requestDigest": receipt.binding.request_digest.as_str(),
            "artifactDigest": artifact.envelope_digest.as_str(),
        },
        "agentMemory": "none",
        "target": {
            "lane": "harness",
            "harnessId": "pi",
            "selection": { "mode": "byok", "providerId": "openai", "modelId": "gpt-test" }
        },
        "egressPolicy": egress_policy("p1")
    });
    submit_offer(&app, "a", "prep-run", &device_id, &offer)
        .await
        .unwrap();

    let attempt = AttemptId::new("prep-run.1").unwrap();
    let outcome = loop {
        let state = app
            .runs
            .store()
            .load(&owner, &attempt)
            .await
            .unwrap()
            .unwrap()
            .value;
        if let Some(outcome) = state.outcome() {
            break format!("{outcome:?}");
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for prepared offer completion"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    assert!(outcome.starts_with("Completed"), "{outcome}");
    assert_eq!(seen_prepared.lock().unwrap().len(), 1);
    assert_eq!(
        *seen_prompts.lock().unwrap(),
        vec!["final prompt".to_owned()]
    );

    // Verify stored completion contains preparedObservation with exact token counts and digest.
    let kept = contents.kept.lock().unwrap();
    assert!(
        !kept.is_empty(),
        "expected task.complete payload in results"
    );
    let complete: Value = serde_json::from_str(&kept[0].1).unwrap();
    let obs = &complete["preparedObservation"];
    assert_eq!(obs["initialPromptTokens"], 42, "{complete}");
    assert_eq!(obs["maxPromptTokens"], 42, "{complete}");
    assert_eq!(
        obs["requestDigest"],
        artifact.request_digest.as_str(),
        "{complete}"
    );
    running.abort();
}
