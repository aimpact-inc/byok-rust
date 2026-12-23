//! A coordinator with real SQLite files, and a device that knows only the wire.
#![allow(dead_code)] // Each test binary uses its own part.

use async_trait::async_trait;
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD as BASE64URL;
use byok_host::http::{
    Answer, App, Environment, Failure, IssuedCode, Login, Offered, Owner, Settings, Work,
};
use byok_kernel::attempt::Outcome;
use byok_kernel::{AgentId, AttemptId, Digest, InstallationId, TenantId};
use byok_store::{SqliteDevices, SqliteStore};
use byok_wire::v9::{Envelope, Payload};
use ed25519_dalek::{Signer as _, SigningKey};
use http::request::Parts;
use http::{Method, Request, Response, StatusCode, header};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use tempfile::TempDir;

pub const PRODUCT: &str = "product";
pub const START: u64 = 1_800_000_000_000;

pub type Later = Pin<Box<dyn Future<Output = ()> + Send>>;

/// A wait passes at once, after what the test does in the meantime.
pub struct TestClock {
    pub now: AtomicU64,
    pub meanwhile: Mutex<Option<Later>>,
    pub failures: Mutex<Vec<String>>,
}

#[async_trait]
impl Environment for TestClock {
    fn now(&self) -> u64 {
        self.now.load(SeqCst)
    }

    fn fill_random(&self, bytes: &mut [u8]) {
        getrandom::fill(bytes).unwrap();
    }

    async fn wait(&self, _: &TenantId, _: &InstallationId, at_most: u64) {
        let meanwhile = self.meanwhile.lock().unwrap().take();
        match meanwhile {
            Some(work) => work.await,
            None => _ = self.now.fetch_add(at_most, SeqCst),
        }
    }

    fn failed(&self, failure: &Failure) {
        self.failures
            .lock()
            .unwrap()
            .push(format!("{failure:?} {failure}"));
    }
}

/// What a product and a store of contents would hold.
#[derive(Default)]
pub struct Contents {
    pub offers: Mutex<HashMap<(TenantId, AttemptId), byok_wire::v9::offer::Offer>>,
    pub kept: Mutex<Vec<(Digest, String)>>,
}

#[async_trait]
impl Work for Contents {
    async fn offer(
        &self,
        tenant: &TenantId,
        attempt: &AttemptId,
    ) -> Result<Option<Offered>, Failure> {
        let key = (tenant.clone(), attempt.clone());
        let offer = self.offers.lock().unwrap().get(&key).cloned();
        Ok(offer.map(|offer| Offered { offer, at: START }))
    }

    async fn keep(
        &self,
        _: &TenantId,
        _: &AttemptId,
        digest: &Digest,
        payload: &str,
    ) -> Result<(), Failure> {
        let kept = (digest.clone(), payload.to_owned());
        self.kept.lock().unwrap().push(kept);
        Ok(())
    }
}

/// The session of the product names its tenant, as if the product had looked it up.
struct Sessions;

#[async_trait]
impl Login for Sessions {
    async fn owner(&self, request: &Parts) -> Result<Option<Owner>, Failure> {
        let session = request.headers.get(header::COOKIE);
        Ok(session.map(|tenant| Owner {
            tenant: self::tenant(tenant.to_str().unwrap()),
            product: PRODUCT.into(),
        }))
    }
}

pub fn tenant(id: &str) -> TenantId {
    TenantId::new(id).unwrap()
}

pub fn attempt(id: &str) -> AttemptId {
    AttemptId::new(id).unwrap()
}

pub struct Host {
    pub app: App,
    pub clock: Arc<TestClock>,
    pub contents: Arc<Contents>,
    pub dir: TempDir,
}

pub fn offer_payload(agent: &str) -> Value {
    json!({
        "instruction": "Say hello.",
        "agentRef": { "agentId": agent, "profileRevision": "1" },
        "session": { "mode": "fresh" },
        "target": { "lane": "harness", "harnessId": "pi", "selection": { "mode": "device-default" } },
        "egressPolicy": {
            "policyRevision": "default-v1",
            "activity": {
                "delivery": "latest-value",
                "maxCoalesceMs": 250,
                "maxEventBytes": 262_144,
            },
            "reliable": {
                "maxPendingEventsPerAgent": 256,
                "maxPendingBytesPerAgent": 4_194_304,
                "maxPendingBytesPerTenant": 16_777_216,
            },
            "transfers": {
                "workspace": "disabled",
                "transcript": "disabled",
                "artifact": "disabled",
            },
        },
    })
}

impl Host {
    pub fn new() -> Self {
        let clock = Arc::new(TestClock {
            now: AtomicU64::new(START),
            meanwhile: Mutex::default(),
            failures: Mutex::default(),
        });
        Self::with(clock.clone(), clock, Settings::default())
    }

    pub fn with(
        environment: Arc<dyn Environment>,
        clock: Arc<TestClock>,
        settings: Settings,
    ) -> Self {
        let dir = TempDir::new().unwrap();
        let contents = Arc::<Contents>::default();
        let app = App {
            attempts: Arc::new(SqliteStore::open(&dir.path().join("attempts")).unwrap()),
            devices: Arc::new(SqliteDevices::open(&dir.path().join("devices")).unwrap()),
            work: contents.clone(),
            login: Arc::new(Sessions),
            environment,
            settings,
        };
        Self {
            app,
            clock,
            contents,
            dir,
        }
    }

    pub fn advance(&self, ms: u64) {
        self.clock.now.fetch_add(ms, SeqCst);
    }

    pub async fn code(&self, owner: &str) -> String {
        let owner = Owner {
            tenant: tenant(owner),
            product: PRODUCT.into(),
        };
        let IssuedCode { code, .. } = self.app.issue_pairing_code(owner).await.unwrap();
        code
    }

    pub async fn offer(&self, owner: &str, id: &str, installation: &str) {
        let envelope = json!({
            "v": 9, "id": "00000000-0000-4000-8000-000000000000", "ts": "2026-01-01T00:00:00Z",
            "type": "task.offer", "task_id": id, "seq": 1, "payload": offer_payload("agent"),
        });
        let envelope = Envelope::decode(&envelope.to_string()).unwrap();
        let Payload::TaskOffer(offer) = envelope.typed().unwrap() else {
            unreachable!()
        };
        let key = (tenant(owner), attempt(id));
        self.contents.offers.lock().unwrap().insert(key, *offer);
        byok_store::offer(
            &*self.app.attempts,
            &tenant(owner),
            attempt(id),
            InstallationId::new(installation).unwrap(),
            AgentId::new("agent").unwrap(),
        )
        .await
        .unwrap();
    }

    /// Debug text of the outcome, or nothing for work that is still open.
    pub async fn outcome(&self, owner: &str, id: &str) -> Option<String> {
        let state = self.app.attempts.load(&tenant(owner), &attempt(id)).await;
        let state = state.unwrap().unwrap().value;
        state
            .outcome()
            .map(|outcome: Outcome<'_>| format!("{outcome:?}"))
    }

    pub async fn send(&self, request: Request<String>) -> (StatusCode, Value) {
        let (status, body) = self.send_raw(request).await;
        (status, serde_json::from_str(&body).unwrap())
    }

    pub async fn send_raw(&self, request: Request<String>) -> (StatusCode, String) {
        text(self.app.handle(request).await)
    }

    /// A request of the product, for the tenant that its session belongs to.
    pub async fn product(&self, session: &str, path: &str, body: Value) -> (StatusCode, Value) {
        let request = Request::post(path)
            .header(header::COOKIE, session)
            .body(body.to_string());
        self.send(request.unwrap()).await
    }

    pub async fn pair(&self, owner: &str, seed: u8) -> Device {
        let mut device = Device::new(seed);
        let code = self.code(owner).await;
        let (status, body) = self.post("/byok/pair", device.pairing(&code)).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        device.accept(&body);
        device
    }

    pub async fn post(&self, path: &str, body: Value) -> (StatusCode, Value) {
        let request = Request::post(path).body(body.to_string());
        self.send(request.unwrap()).await
    }

    pub async fn poll(&self, device: &Device, query: &str) -> (StatusCode, String) {
        let request = device.request(Method::GET, &format!("/byok/events?{query}"));
        self.send_raw(request.body(String::new()).unwrap()).await
    }

    pub async fn report(&self, device: &Device, messages: &[Value]) -> (StatusCode, Value) {
        let request = device.request(Method::POST, "/byok/messages");
        let body = json!({ "messages": messages }).to_string();
        self.send(request.body(body).unwrap()).await
    }

    /// The outcome of one message, with its reason.
    pub async fn outcome_of(&self, device: &Device, message: Value) -> String {
        let (status, body) = self.report(device, &[message]).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let outcome = &body["outcomes"][0];
        let reason = outcome["reason"].as_str().unwrap_or("-");
        format!("{} {reason}", outcome["outcome"].as_str().unwrap())
    }
}

pub fn text(answer: Response<Answer>) -> (StatusCode, String) {
    let (parts, body) = answer.into_parts();
    let body = String::from_utf8(body.into_bytes().to_vec()).unwrap();
    (parts.status, body)
}

pub struct Device {
    pub key: SigningKey,
    pub seed: [u8; 32],
    pub machine: Option<String>,
    pub expected: Option<String>,
    pub id: String,
    pub token: String,
}

impl Device {
    pub fn new(seed: u8) -> Self {
        let seed = [seed; 32];
        Self {
            key: SigningKey::from_bytes(&seed),
            seed,
            machine: None,
            expected: None,
            id: String::new(),
            token: String::new(),
        }
    }

    pub fn pairing(&self, code: &str) -> Value {
        let mut body = json!({
            "pairingCode": code,
            "deviceName": "test device",
            "devicePublicKey": BASE64URL.encode(self.key.verifying_key().as_bytes()),
            "expectedDeviceDigest": self.expected,
        });
        if let Some(machine) = &self.machine {
            body["machineId"] = json!(machine);
        }
        body
    }

    pub fn accept(&mut self, pairing: &Value) {
        self.id = pairing["deviceId"].as_str().unwrap().to_owned();
        self.token = pairing["accessToken"].as_str().unwrap().to_owned();
    }

    pub fn signed(&self, nonce: &str) -> Value {
        let signature = self.key.sign(format!("byok-nonce-v1\n{nonce}").as_bytes());
        json!({
            "deviceId": self.id,
            "nonce": nonce,
            "signature": BASE64URL.encode(signature.to_bytes()),
        })
    }

    pub fn request(&self, method: Method, path: &str) -> http::request::Builder {
        Request::builder()
            .method(method)
            .uri(path)
            .header(header::AUTHORIZATION, format!("Bearer {}", self.token))
    }
}

/// A frame of the device. The payload names the Agent and the executor of [`offer_payload`].
pub fn message(number: u8, kind: &str, task: &str, payload: Value) -> Value {
    let mut full = json!({
        "agentRef": { "agentId": "agent", "profileRevision": "1" },
        "executor": { "id": "pi" },
    });
    if kind == "task.started" {
        full = json!({});
    }
    for (name, value) in payload.as_object().unwrap() {
        full[name] = value.clone();
    }
    if full["executor"].is_null() {
        full.as_object_mut().unwrap().remove("executor");
    }
    json!({
        "v": 9,
        "id": format!("00000000-0000-4000-8000-{number:012}"),
        "ts": "2027-01-15T08:00:00.000Z",
        "type": kind,
        "task_id": task,
        "payload": full,
    })
}
