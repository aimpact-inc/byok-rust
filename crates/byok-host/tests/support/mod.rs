//! A coordinator with real SQLite files, and a device that knows only the wire.
#![allow(dead_code)] // Each test binary uses its own part.

pub mod client;
pub mod server;

use async_trait::async_trait;
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD as BASE64URL;
use byok_host::extensions::{Caller, Credential, Definition, Registry, Tool, ToolError};
use byok_host::http::{
    Accounts, AddressKey, Answer, App, Environment, Failure, IssuedCode, Live, Login, Owner,
    Results, Settings, ToolCalls, Usage,
};
use byok_host::runs::{Refused, Runs, Work};
use byok_kernel::attempt::Outcome;
use byok_kernel::run::{Home, Phase, Retry};
use byok_kernel::{AttemptId, Digest, InstallationId, RunId, TenantId};
use byok_store::blobs::Limits;
use byok_store::runs::RunError;
use byok_store::{Applied, FileBlobs, SqliteStore};
use byok_wire::v10::{MessageType, Payload};
use ed25519_dalek::{Signer as _, SigningKey};
use http::request::Parts;
use http::{Method, Request, Response, StatusCode, header};
use http_body::Body as _;
use serde_json::{Value, json};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};
use tempfile::TempDir;

pub const PRODUCT: &str = "product";
pub const START: u64 = 1_800_000_000_000;
/// How long a run may wait for its claim.
const WAIT: u64 = 24 * 60 * 60_000;
pub const BLOBS: Limits = Limits {
    blob: 1024 * 1024,
    tenant: 3 * 1024 * 1024,
    uploads: 2,
};
const FILE: &str = "byok.sqlite";

pub type Later = Pin<Box<dyn Future<Output = ()> + Send>>;

/// Its time passes only while somebody sleeps, and then at once.
pub struct TestClock {
    pub now: AtomicU64,
    /// Work of somebody else. It comes after this many looks at the clock, or at the next sleep.
    pub meanwhile: Mutex<Option<(usize, Later)>>,
    pub failures: Mutex<Vec<String>>,
}

impl TestClock {
    fn moment(&self, sleeps: bool) {
        let mut meanwhile = self.meanwhile.lock().unwrap();
        if let Some((looks, work)) = meanwhile.take() {
            if looks > 0 && !sleeps {
                *meanwhile = Some((looks - 1, work));
                return;
            }
            drop(meanwhile);
            let elsewhere = || tokio::runtime::Runtime::new().unwrap().block_on(work);
            std::thread::spawn(elsewhere).join().unwrap();
        }
    }
}

#[async_trait]
impl Environment for TestClock {
    fn now(&self) -> u64 {
        self.moment(false);
        self.now.load(SeqCst)
    }

    fn fill_random(&self, bytes: &mut [u8]) {
        getrandom::fill(bytes).unwrap();
    }

    async fn sleep(&self, at_most: u64) {
        self.moment(true);
        // Whoever heard news in the meantime does not come back to this sleep.
        tokio::task::yield_now().await;
        self.now.fetch_add(at_most, SeqCst);
    }

    fn failed(&self, failure: &Failure) {
        self.failures
            .lock()
            .unwrap()
            .push(format!("{failure:?} {failure}"));
    }
}

/// What a store of contents would hold.
#[derive(Default)]
pub struct Contents {
    pub kept: Mutex<Vec<(Digest, String)>>,
}

#[async_trait]
impl Results for Contents {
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

/// A session that the user can leave.
#[derive(Default)]
pub struct Leaving {
    pub left: AtomicBool,
}

#[async_trait]
impl Login for Leaving {
    async fn owner(&self, request: &Parts) -> Result<Option<Owner>, Failure> {
        let owner = Sessions.owner(request).await?;
        Ok(owner.filter(|_| !self.left.load(SeqCst)))
    }
}

/// Says who called it. Without an input it fails.
struct Repeat;

#[async_trait]
impl Tool for Repeat {
    fn definition(&self) -> Definition {
        Definition {
            name: "repeat".into(),
            description: "Repeats its input.".into(),
            input_schema: r#"{"type":"object"}"#.into(),
        }
    }

    async fn call(
        &self,
        caller: Caller<'_>,
        _: Option<&Credential>,
        arguments: &str,
    ) -> Result<String, ToolError> {
        if arguments == "{}" {
            return Err(ToolError::Failed("db://user:pass@host".into()));
        }
        let (tenant, agent) = (caller.tenant, caller.agent);
        let (run, attempt) = (caller.run, caller.attempt);
        Ok(format!("{tenant} {agent} {run} {attempt}: {arguments}"))
    }
}

struct NoAccounts;

#[async_trait]
impl Accounts for NoAccounts {
    async fn connection(&self, _: Caller<'_>, _: &str) -> Result<Option<String>, Failure> {
        Ok(None)
    }
}

/// Where the product takes the calls of its toolset, for this audience.
pub const TOOLS: &str = "/example/tools";
pub const TOOLSET: &str = "example";
pub const AUDIENCE: &str = "example-tools";

pub fn tool_calls(app: &App, issuer: &str) -> ToolCalls {
    let mut registry = Registry::default();
    let tools = registry.add_toolset(TOOLSET, None, vec![Box::new(Repeat)]);
    tools.unwrap();
    ToolCalls {
        runs: app.runs.clone(),
        registry: Arc::new(registry),
        accounts: Arc::new(NoAccounts),
        environment: app.environment.clone(),
        issuer: issuer.into(),
        audience: AUDIENCE.into(),
    }
}

pub fn tenant(id: &str) -> TenantId {
    TenantId::new(id).unwrap()
}

pub fn attempt(id: &str) -> AttemptId {
    AttemptId::new(id).unwrap()
}

pub fn run_id(id: &str) -> RunId {
    RunId::new(id).unwrap()
}

pub async fn submit(app: &App, owner: &str, run: &str, installation: &str, retry: Retry) {
    submit_as(app, owner, run, installation, Home::Writer, retry).await;
}

pub async fn submit_as(
    app: &App,
    owner: &str,
    run: &str,
    installation: &str,
    home: Home,
    retry: Retry,
) {
    let work = work(run, installation, &offer_payload("agent"), home, retry);
    let now = app.environment.now();
    app.runs.submit(&tenant(owner), work, now).await.unwrap();
}

pub async fn submit_offer(
    app: &App,
    owner: &str,
    run: &str,
    installation: &str,
    payload: &Value,
) -> Result<Applied, RunError<Refused>> {
    let work = work(run, installation, payload, Home::Writer, Retry::default());
    let now = app.environment.now();
    app.runs.submit(&tenant(owner), work, now).await
}

pub fn work(run: &str, installation: &str, offer: &Value, home: Home, retry: Retry) -> Work {
    let offer = Payload::decode(MessageType::TaskOffer, &offer.to_string());
    let Payload::TaskOffer(offer) = offer.unwrap() else {
        unreachable!()
    };
    Work {
        run: run_id(run),
        installation: InstallationId::new(installation).unwrap(),
        offer: *offer,
        home,
        wait: WAIT,
        retry,
    }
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
            runs: Runs::alone(
                Arc::new(SqliteStore::open(&dir.path().join(FILE)).unwrap()),
                Arc::new(FileBlobs::open(&dir.path().join("blobs"), BLOBS).unwrap()),
            ),
            results: contents.clone(),
            address_key: AddressKey::new([7; 32]),
            live: Live::default(),
            usage: Usage::default(),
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

    /// Submits a run that never repeats a failure. Its first attempt is `<run>.1`.
    pub async fn offer(&self, owner: &str, run: &str, installation: &str) {
        submit(&self.app, owner, run, installation, Retry::default()).await;
    }

    pub async fn phase(&self, owner: &str, run: &str) -> Phase {
        let run = self.app.runs.get(&tenant(owner), &run_id(run)).await;
        run.unwrap().unwrap().phase().clone()
    }

    /// The file of the store, past the application.
    pub fn file(&self) -> rusqlite::Connection {
        rusqlite::Connection::open(self.dir.path().join(FILE)).unwrap()
    }

    /// Debug text of the outcome, or nothing for work that is still open.
    pub async fn outcome(&self, owner: &str, id: &str) -> Option<String> {
        let state = self
            .app
            .runs
            .store()
            .load(&tenant(owner), &attempt(id))
            .await;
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
    let (parts, mut body) = answer.into_parts();
    // JSON comes at once and in one piece.
    let frame = Pin::new(&mut body).poll_frame(&mut Context::from_waker(Waker::noop()));
    let body = match frame {
        Poll::Ready(Some(frame)) => frame.unwrap().into_data().unwrap().to_vec(),
        Poll::Ready(None) => Vec::new(),
        Poll::Pending => panic!("not JSON"),
    };
    let body = String::from_utf8(body).unwrap();
    (parts.status, body)
}

pub struct Device {
    pub key: SigningKey,
    pub machine: Option<String>,
    pub expected: Option<String>,
    pub id: String,
    pub token: String,
}

impl Device {
    pub fn new(seed: u8) -> Self {
        Self {
            key: SigningKey::from_bytes(&[seed; 32]),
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
        "v": 10,
        "id": format!("00000000-0000-4000-8000-{number:012}"),
        "ts": "2027-01-15T08:00:00.000Z",
        "type": kind,
        "task_id": task,
        "payload": full,
    })
}
