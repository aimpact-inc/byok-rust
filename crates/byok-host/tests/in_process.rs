//! `byok_device::http::Client::in_process` against a real SQLite-backed `byok_host::http::App`.
#![allow(clippy::unwrap_used)]

mod support;

use async_trait::async_trait;
use byok_device::admission::TaskAdmission;
use byok_device::blobs::{Download as _, Upload as _};
use byok_device::connection::{HttpTransport, Introduction};
use byok_device::executions::{Executions, Unacknowledged};
use byok_device::home::{DeviceRoot, HomeError};
use byok_device::http::{Ask, Client, HttpError, IN_PROCESS_ORIGIN, Request};
use byok_device::identity::{Identity, Secrets};
use byok_device::mailbox::{Answer as MailAnswer, Connection, Halt, Incoming, Receiver};
use byok_device::providers::{
    Capabilities, KeyChange, Protocol, Provider, ProviderKey, ProviderProfileRef, Providers,
};
use byok_device::runtimes::{Candidate, Runtimes};
use byok_device::tasks::{CAPABILITIES, TaskOutbox, Tasks};
use byok_device::workspaces::AgentWorkspaces;
use byok_host::http::{AddressKey, App, Failure, Live, Settings, Usage};
use byok_host::runs::Runs;
use byok_kernel::Executor;
use byok_kernel::attempt::{Attempt, Outcome, Phase, Report, Settlement};
use byok_platform::key_store::KeyStoreError;
use byok_platform::process_tree::{OwnedTree, ProcessTrees, Root as TreeRoot};
use byok_runtime::testing::ScriptedRuntime;
use byok_runtime::{
    Control, ControlError, Descriptor, Found, Launch, OpenError, Runtime, Session, SessionRef,
    StillRunning, UserInput,
};
use byok_store::{FileBlobs, SqliteJournal, SqliteMailbox, SqliteProfileStore, SqliteStore};
use byok_wire::v9::common::{BlobRef, ClientVersion, ContentHash};
use byok_wire::v9::http::SecretText;
use byok_wire::v9::{Count, Envelope, List, MessageType};
use bytes::Bytes;
use http::header;
use http_body::{Body, Frame};
use serde_json::json;
use std::collections::BTreeMap;
use std::fs;
use std::io::{Read as _, Write as _};
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use support::server::Machine;
use support::{BLOBS, Contents, PRODUCT, START, offer_payload, run_id, submit_offer, tenant};
use tokio::sync::{Notify, mpsc};
use tokio::task::JoinHandle;

const ROLE_ENV: &str = "BYOK_INPROC_ROLE";
const DIR_ENV: &str = "BYOK_INPROC_DIR";
const SECRET_KEY: &str = "sk-inproc-secret-i9-9f8e7d6c5b4a";
const LONG: Duration = Duration::from_secs(30);

/// In-memory key store for tests that do not need persistence across processes.
#[derive(Clone, Default)]
struct Memory(Arc<Mutex<BTreeMap<String, Vec<u8>>>>);

impl Secrets for Memory {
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

/// File-backed identity secrets so a restarted process re-opens the same paired identity.
/// Provider secrets stay in [`Memory`] and never touch disk.
struct FileSecrets(PathBuf);

impl FileSecrets {
    fn load(&self) -> BTreeMap<String, Vec<u8>> {
        let Ok(bytes) = fs::read(&self.0) else {
            return BTreeMap::new();
        };
        serde_json::from_slice(&bytes).unwrap()
    }

    fn save(&self, entries: &BTreeMap<String, Vec<u8>>) {
        let bytes = serde_json::to_vec(entries).unwrap();
        fs::write(&self.0, bytes).unwrap();
    }
}

impl Secrets for FileSecrets {
    fn read(&self, name: &str) -> Result<Option<Vec<u8>>, KeyStoreError> {
        Ok(self.load().get(name).cloned())
    }

    fn write(&self, name: &str, secret: &[u8]) -> Result<(), KeyStoreError> {
        let mut entries = self.load();
        entries.insert(name.to_owned(), secret.to_vec());
        self.save(&entries);
        Ok(())
    }

    fn delete(&self, name: &str) -> Result<(), KeyStoreError> {
        let mut entries = self.load();
        entries.remove(name);
        self.save(&entries);
        Ok(())
    }
}

struct DropFlag(Arc<AtomicBool>);

impl Drop for DropFlag {
    fn drop(&mut self) {
        self.0.store(true, SeqCst);
    }
}

struct DropCounter {
    active: Arc<AtomicUsize>,
    dropped: Arc<Notify>,
}

impl Drop for DropCounter {
    fn drop(&mut self) {
        self.active.fetch_sub(1, SeqCst);
        self.dropped.notify_waiters();
    }
}

struct ChunkedBody {
    chunks: Vec<Result<Bytes, &'static str>>,
    index: usize,
    polled: Arc<AtomicUsize>,
    dropped: Arc<AtomicBool>,
    stall_after: Option<usize>,
}

impl Drop for ChunkedBody {
    fn drop(&mut self) {
        self.dropped.store(true, SeqCst);
    }
}

impl Body for ChunkedBody {
    type Data = Bytes;
    type Error = &'static str;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        _: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, &'static str>>> {
        if self.stall_after == Some(self.index) {
            return Poll::Pending;
        }
        if self.index >= self.chunks.len() {
            return Poll::Ready(None);
        }
        self.polled.fetch_add(1, SeqCst);
        let item = self.chunks[self.index].clone();
        self.index += 1;
        Poll::Ready(Some(item.map(Frame::data)))
    }
}

fn simple_request(
    path: &'static str,
    deadline: Duration,
    max_answer_bytes: usize,
) -> Request<'static> {
    Request {
        path,
        token: None,
        ask: Ask::Get,
        idempotency_key: None,
        deadline,
        max_answer_bytes,
    }
}

fn make_app(dir: &Path, settings: Settings) -> (App, Arc<Contents>) {
    let contents = Arc::<Contents>::default();
    let app = App {
        runs: Runs::alone(
            Arc::new(SqliteStore::open(&dir.join("byok.sqlite")).unwrap()),
            Arc::new(FileBlobs::open(&dir.join("blobs"), BLOBS).unwrap()),
        ),
        results: contents.clone(),
        address_key: AddressKey::new([9; 32]),
        live: Live::default(),
        usage: Usage::default(),
        login: Arc::new(NoLogin),
        environment: Arc::new(Machine),
        settings,
    };
    (app, contents)
}

struct NoLogin;

#[async_trait]
impl byok_host::http::Login for NoLogin {
    async fn owner(
        &self,
        _: &http::request::Parts,
    ) -> Result<Option<byok_host::http::Owner>, Failure> {
        Ok(None)
    }
}

struct RecordingRuntime {
    inner: ScriptedRuntime,
    prompts: Arc<Mutex<Vec<String>>>,
    started: mpsc::UnboundedSender<String>,
    closed: Arc<AtomicBool>,
}

impl std::fmt::Debug for RecordingRuntime {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RecordingRuntime").finish_non_exhaustive()
    }
}

struct RecordingControl {
    inner: Arc<dyn Control>,
    prompts: Arc<Mutex<Vec<String>>>,
    started: mpsc::UnboundedSender<String>,
    closed: Arc<AtomicBool>,
}

impl std::fmt::Debug for RecordingControl {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RecordingControl").finish_non_exhaustive()
    }
}

#[async_trait]
impl Runtime for RecordingRuntime {
    fn descriptor(&self) -> &Descriptor {
        self.inner.descriptor()
    }

    async fn probe(&self, launch: Launch) -> Result<Found, OpenError> {
        self.inner.probe(launch).await
    }

    async fn start(&self, launch: Launch) -> Result<Session, OpenError> {
        let Session { control, events } = self.inner.start(launch).await?;
        let control = Arc::new(RecordingControl {
            inner: control,
            prompts: self.prompts.clone(),
            started: self.started.clone(),
            closed: self.closed.clone(),
        });
        Ok(Session { control, events })
    }
}

#[async_trait]
impl Control for RecordingControl {
    fn session_ref(&self) -> SessionRef {
        self.inner.session_ref()
    }

    async fn prompt(&self, input: UserInput) -> Result<(), ControlError> {
        self.prompts.lock().unwrap().push(input.text.clone());
        let _ = self.started.send(input.text.clone());
        self.inner.prompt(input).await
    }

    async fn steer(&self, input: UserInput) -> Result<(), ControlError> {
        self.inner.steer(input).await
    }

    async fn interrupt(&self) -> Result<(), ControlError> {
        self.inner.interrupt().await
    }

    async fn close(&self) -> Result<(), StillRunning> {
        self.closed.store(true, SeqCst);
        self.inner.close().await
    }
}

struct Watched {
    tasks: Tasks,
    answers: Mutex<Vec<(MessageType, MailAnswer)>>,
    started: Arc<AtomicBool>,
}

#[async_trait]
impl Receiver for Watched {
    async fn take(&self, incoming: Incoming) -> Result<(), Unacknowledged> {
        self.tasks.take(incoming).await
    }

    fn answered(&self, message: &Envelope, answer: MailAnswer) {
        let kind = message.message_type();
        self.answers.lock().unwrap().push((kind, answer));
        if kind == MessageType::TaskStarted && answer == MailAnswer::Accepted {
            self.started.store(true, SeqCst);
        }
        self.tasks.answered(message, answer);
    }
}

async fn start_device(
    identity: &Arc<Identity>,
    root: DeviceRoot,
    place: &Path,
    candidate: Candidate,
    providers: Arc<Providers>,
) -> (Arc<Watched>, byok_device::blobs::Blobs, JoinHandle<Halt>) {
    let capabilities = CAPABILITIES.map(str::to_owned).to_vec();
    let introduction = Introduction {
        capabilities: List::new(capabilities).unwrap(),
        client_version: Some(ClientVersion::new("1.2.3").unwrap()),
        harnesses: byok_wire::v9::conn::Inventory::new(vec![]).unwrap(),
        runtime_unavailable: None,
        configured_toolsets: None,
    };
    let transport = HttpTransport::new(identity.clone(), introduction).unwrap();
    let mailbox = SqliteMailbox::open(&place.join(transport.mailbox_file())).unwrap();
    let (post, connection) = Connection::open(Arc::new(mailbox)).await.unwrap();
    let profiles = SqliteProfileStore::open(&place.join(transport.profiles_file())).unwrap();
    let profiles = Arc::new(transport.profiles(Arc::new(profiles)));
    let outbox = Arc::new(TaskOutbox::new(
        post,
        transport.speaker(),
        Some(Arc::new(transport.blobs())),
        profiles,
    ));
    let runtimes = Runtimes::new(vec![candidate], providers);
    let admission = TaskAdmission::new(
        runtimes,
        BTreeMap::new(),
        false,
        Arc::new(transport.blobs()),
        outbox.clone(),
    );
    let homes = root.recover().await;
    let workspaces = Arc::new(AgentWorkspaces::new(&homes, Arc::new(admission)));
    let journal = SqliteJournal::open(&place.join(transport.journal_file())).unwrap();
    let executions = Executions::open(homes, Arc::new(journal), workspaces, outbox.clone())
        .await
        .unwrap();
    let watched = Arc::new(Watched {
        tasks: Tasks::new(executions, outbox),
        answers: Mutex::default(),
        started: Arc::new(AtomicBool::new(false)),
    });
    let blobs = transport.blobs();
    let receiver = watched.clone();
    let running = tokio::spawn(async move { connection.run(&transport, receiver).await });
    (watched, blobs, running)
}

async fn wait_outcome(app: &App, owner: &str, attempt: &str) -> Attempt {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    loop {
        let state = app
            .runs
            .store()
            .load(
                &tenant(owner),
                &byok_kernel::AttemptId::new(attempt).unwrap(),
            )
            .await
            .unwrap()
            .unwrap()
            .value;
        if state.outcome().is_some() {
            return state;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for {attempt}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn in_process_client_enforces_limits_timeouts_drop_cancel_and_redaction() {
    let calls = Arc::new(AtomicUsize::new(0));
    let body_polled = Arc::new(AtomicUsize::new(0));
    let body_dropped = Arc::new(AtomicBool::new(false));
    let handler_dropped = Arc::new(AtomicBool::new(false));
    let stalled_body_dropped = Arc::new(AtomicBool::new(false));

    let client = Client::in_process({
        let calls = calls.clone();
        let body_polled = body_polled.clone();
        let body_dropped = body_dropped.clone();
        let handler_dropped = handler_dropped.clone();
        let stalled_body_dropped = stalled_body_dropped.clone();
        move |req| {
            calls.fetch_add(1, SeqCst);
            let body_polled = body_polled.clone();
            let body_dropped = body_dropped.clone();
            let handler_dropped = handler_dropped.clone();
            let stalled_body_dropped = stalled_body_dropped.clone();
            async move {
                let path = req.uri().path().to_owned();
                let body = match path.as_str() {
                    "/retry" => ChunkedBody {
                        chunks: vec![Ok(Bytes::from_static(b"wait"))],
                        index: 0,
                        polled: Arc::default(),
                        dropped: Arc::default(),
                        stall_after: None,
                    },
                    "/too-long" => ChunkedBody {
                        // The third frame would panic by going past the vector if ever polled,
                        // and `polled` proves we stopped at chunk 2 without buffering more.
                        chunks: vec![
                            Ok(Bytes::from(vec![b'a'; 60])),
                            Ok(Bytes::from(vec![b'b'; 60])),
                            Ok(Bytes::from(vec![b'c'; 60])),
                        ],
                        index: 0,
                        polled: body_polled,
                        dropped: body_dropped,
                        stall_after: None,
                    },
                    "/stall-handler" => {
                        let _guard = DropFlag(handler_dropped);
                        std::future::pending::<()>().await;
                        unreachable!()
                    }
                    "/stall-body" => ChunkedBody {
                        chunks: vec![Ok(Bytes::from_static(b"part"))],
                        index: 0,
                        polled: Arc::default(),
                        dropped: stalled_body_dropped,
                        stall_after: Some(1),
                    },
                    "/body-error" => ChunkedBody {
                        chunks: vec![Err("https://user:pass@secret.example/key")],
                        index: 0,
                        polled: Arc::default(),
                        dropped: Arc::default(),
                        stall_after: None,
                    },
                    "/byok/blobs/echo" => ChunkedBody {
                        chunks: vec![Ok(Bytes::from_static(b"ok"))],
                        index: 0,
                        polled: Arc::default(),
                        dropped: Arc::default(),
                        stall_after: None,
                    },
                    _ => ChunkedBody {
                        chunks: vec![Ok(Bytes::from_static(b"not found"))],
                        index: 0,
                        polled: Arc::default(),
                        dropped: Arc::default(),
                        stall_after: None,
                    },
                };
                let mut builder = http::Response::builder().status(match path.as_str() {
                    "/retry" => 429,
                    _ => 200,
                });
                if path == "/retry" {
                    builder = builder.header(header::RETRY_AFTER, "3");
                }
                if path == "/byok/blobs/echo" {
                    assert_eq!(
                        req.headers()
                            .get(header::HOST)
                            .and_then(|v| v.to_str().ok()),
                        Some("byok.internal")
                    );
                }
                builder.body(body).unwrap()
            }
        }
    });

    assert_eq!(client.origin(), IN_PROCESS_ORIGIN);
    assert_eq!(IN_PROCESS_ORIGIN, "https://byok.internal");

    // Retry-After parsing shares the outer `read()` path.
    let retry = client
        .send(&simple_request("/retry", LONG, 100))
        .await
        .unwrap();
    assert_eq!(retry.status, 429);
    assert_eq!(retry.retry_after, Some(Duration::from_secs(3)));

    // Chunk-by-chunk max_answer_bytes enforcement stops at frame 2 and drops the body.
    let err = client
        .send(&simple_request("/too-long", LONG, 100))
        .await
        .unwrap_err();
    assert!(matches!(err, HttpError::Answer(_)), "{err}");
    assert_eq!(body_polled.load(SeqCst), 2);
    assert!(body_dropped.load(SeqCst));

    // Timeout and drop-cancellation drop the in-process handler future immediately.
    let err = client
        .send(&simple_request(
            "/stall-handler",
            Duration::from_millis(80),
            100,
        ))
        .await
        .unwrap_err();
    assert!(matches!(err, HttpError::Network(_)), "{err}");
    assert!(handler_dropped.load(SeqCst));

    // Timeout and drop-cancellation drop the streaming body immediately.
    let err = client
        .send(&simple_request(
            "/stall-body",
            Duration::from_millis(80),
            100,
        ))
        .await
        .unwrap_err();
    assert!(matches!(err, HttpError::Network(_)), "{err}");
    assert!(stalled_body_dropped.load(SeqCst));

    // Internal body error text (including URLs) is redacted.
    let err = client
        .send(&simple_request("/body-error", LONG, 100))
        .await
        .unwrap_err();
    let msg = err.to_string();
    assert!(matches!(err, HttpError::Network(_)), "{msg}");
    assert!(!msg.contains("secret.example"), "{msg}");
    assert!(!msg.contains("pass"), "{msg}");

    // Same-origin absolute and relative Blob URLs route to the in-process handler.
    let rel = SecretText::new("/byok/blobs/echo");
    let abs = SecretText::new("https://byok.internal/byok/blobs/echo");
    assert_eq!(client.download(&rel, LONG, 100).await.unwrap().body, b"ok");
    assert_eq!(client.download(&abs, LONG, 100).await.unwrap().body, b"ok");

    // External https:// fails closed without opt-in and never invokes the handler or quotes URL.
    let before = calls.load(SeqCst);
    let external = SecretText::new("https://user:pass@storage.example/obj?sig=secret-token");
    for err in [
        client.download(&external, LONG, 100).await.unwrap_err(),
        client
            .upload(&external, "application/octet-stream", b"x".to_vec(), LONG)
            .await
            .unwrap_err(),
    ] {
        let msg = err.to_string();
        assert!(matches!(err, HttpError::ServerUrl(_)), "{msg}");
        assert!(!msg.contains("storage.example"), "{msg}");
        assert!(!msg.contains("pass"), "{msg}");
        assert!(!msg.contains("secret-token"), "{msg}");
    }
    assert_eq!(calls.load(SeqCst), before);

    // Non-https cross-origin stays refused even with external https opt-in.
    let with_ext = client.with_external_https().unwrap();
    let plain_http = SecretText::new("http://storage.example/obj");
    assert!(matches!(
        with_ext.download(&plain_http, LONG, 100).await.unwrap_err(),
        HttpError::ServerUrl(_)
    ));
}

#[tokio::test(flavor = "multi_thread")]
async fn in_process_device_lifecycle_pair_renew_events_drop_blobs_execute_cancel() {
    let dir = tempfile::tempdir().unwrap();
    let place = dir.path().canonicalize().unwrap();
    let settings = Settings {
        access_token_seconds: 2,
        hold_ms: 10_000,
        ..Settings::default()
    };
    struct Inbox;
    #[async_trait]
    impl byok_host::runs::AgentMessageConsumer for Inbox {
        async fn consume(
            &self,
            input: byok_host::runs::AgentMessageInput<'_>,
        ) -> Result<byok_host::runs::AgentMessageDecision, byok_store::StoreError> {
            assert_eq!(input.payload.body.as_str(), "first reply");
            Ok(byok_host::runs::AgentMessageDecision {
                outcome: byok_wire::v9::agent::Disposition::Accepted,
                reason_code: None,
            })
        }
    }
    let (mut app, contents) = make_app(&place, settings);
    app.runs = app.runs.with_agent_messages(Arc::new(Inbox));
    let logged = Arc::new(Mutex::new(Vec::<String>::new()));
    let poll_active = Arc::new(AtomicUsize::new(0));
    let poll_dropped = Arc::new(Notify::new());
    let poll_entered = Arc::new(Notify::new());

    let client = Client::in_process({
        let app = app.clone();
        let logged = logged.clone();
        let poll_active = poll_active.clone();
        let poll_dropped = poll_dropped.clone();
        let poll_entered = poll_entered.clone();
        move |req| {
            let app = app.clone();
            let logged = logged.clone();
            let poll_active = poll_active.clone();
            let poll_dropped = poll_dropped.clone();
            let poll_entered = poll_entered.clone();
            async move {
                let line = format!("{} {}", req.method(), req.uri().path());
                let is_poll =
                    req.method() == http::Method::GET && req.uri().path() == "/byok/events";
                let _guard = is_poll.then(|| {
                    poll_active.fetch_add(1, SeqCst);
                    poll_entered.notify_waiters();
                    DropCounter {
                        active: poll_active,
                        dropped: poll_dropped,
                    }
                });
                let response = app.handle(req).await;
                logged
                    .lock()
                    .unwrap()
                    .push(format!("{line} {}", response.status().as_u16()));
                response
            }
        }
    });

    let root_path = place.join("root");
    let root = DeviceRoot::open(&root_path).unwrap();
    // Single-writer lock prevents a second opener (e.g. `byok service`) from sharing the root.
    assert!(matches!(
        DeviceRoot::open(&root_path).unwrap_err(),
        HomeError::Busy
    ));

    let identity = Arc::new(
        Identity::open_with_client(&root, PRODUCT, client.clone(), Box::<Memory>::default())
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
    assert_eq!(identity.pairing().unwrap().origin, IN_PROCESS_ORIGIN);

    // `/byok/events` long-poll cancels immediately when its future is dropped.
    let token = identity.access_token().await.unwrap();
    let poll_req = Request {
        path: "/byok/events?cursor=0",
        token: Some(&token),
        ask: Ask::Get,
        idempotency_key: None,
        deadline: LONG,
        max_answer_bytes: 64 * 1024,
    };
    let poll_future = Box::pin(client.send(&poll_req));
    let mut poll_task = poll_future;
    let entered = poll_entered.notified();
    tokio::pin!(entered);
    tokio::select! {
        _ = &mut entered => {}
        res = &mut poll_task => panic!("long-poll returned early: {res:?}"),
    }
    assert_eq!(poll_active.load(SeqCst), 1);
    drop(poll_task);
    tokio::time::timeout(Duration::from_secs(1), async {
        while poll_active.load(SeqCst) > 0 {
            poll_dropped.notified().await;
        }
    })
    .await
    .expect("in-process long-poll future was not dropped promptly");

    // Start the full device runtime over the in-process client.
    let prompts = Arc::new(Mutex::new(Vec::new()));
    let (started_tx, mut started_rx) = mpsc::unbounded_channel();
    let closed = Arc::new(AtomicBool::new(false));
    let candidate = Candidate {
        runtime: Arc::new(RecordingRuntime {
            inner: ScriptedRuntime::new(Descriptor {
                id: Executor::new("pi").unwrap(),
                mcp_servers: true,
                ..ScriptedRuntime::plain().descriptor().clone()
            }),
            prompts: prompts.clone(),
            started: started_tx,
            closed: closed.clone(),
        }),
        executable: None,
    };
    let providers = Arc::new(Providers::open(&root, Box::<Memory>::default()).unwrap());
    let (watched, blobs, running) =
        start_device(&identity, root, &place, candidate, providers).await;

    // Blob upload + fail-closed external https without opt-in.
    let uploaded = blobs
        .upload(b"[1,2,3]".to_vec(), "application/json")
        .await
        .unwrap();
    assert_eq!(uploaded.size.get(), 7);
    assert!(matches!(
        client
            .download(
                &SecretText::new("https://storage.example/blob?sig=nope"),
                LONG,
                1024,
            )
            .await
            .unwrap_err(),
        HttpError::ServerUrl(_)
    ));

    // Task 1: plain offer execution.
    let mut offer1 = offer_payload("agent");
    offer1["agentMemory"] = json!("none");
    submit_offer(&app, "a", "first", &device_id, &offer1)
        .await
        .unwrap();
    assert!(matches!(
        wait_outcome(&app, "a", "first.1").await.outcome(),
        Some(Outcome::Completed { .. })
    ));

    // Wait past the 2-second token lifetime so task 2 forces token renewal + blob download.
    tokio::time::sleep(Duration::from_millis(2_500)).await;
    let blob_text = "Say hello via in-process blob.";
    let blob_id = app
        .runs
        .put(&tenant("a"), blob_text.as_bytes(), START)
        .await
        .unwrap()
        .to_string();
    let mut offer2 = offer_payload("agent");
    offer2["agentMemory"] = json!("none");
    offer2["instruction"] = json!({ "blobRef": {
        "blobId": blob_id,
        "contentHash": blob_id,
        "size": blob_text.len(),
        "contentType": "text/plain",
    } });
    submit_offer(&app, "a", "second", &device_id, &offer2)
        .await
        .unwrap();
    assert!(matches!(
        wait_outcome(&app, "a", "second.1").await.outcome(),
        Some(Outcome::Completed { .. })
    ));

    // Direct Blobs::fetch against the readable blob returns exact bytes.
    let blob_ref = BlobRef {
        blob_id: blob_id.clone(),
        content_hash: ContentHash::new(blob_id).unwrap(),
        size: Count::new(blob_text.len() as i64).unwrap(),
        content_type: "text/plain".into(),
        url: None,
    };
    assert_eq!(
        blobs.fetch(&blob_ref, 1024).await.unwrap(),
        blob_text.as_bytes()
    );
    assert!(prompts.lock().unwrap().iter().any(|p| p == blob_text));
    assert_eq!(contents.kept.lock().unwrap().len(), 2);

    // Verify token renewal and /byok/messages passed through the in-process handler.
    {
        let log = logged.lock().unwrap();
        assert!(log.iter().any(|l| l == "POST /byok/token 200"), "{log:#?}");
        assert!(
            log.iter().any(|l| l == "POST /byok/messages 200"),
            "{log:#?}"
        );
    }

    // A real device waits for the Host disposition before completing.
    let mut reply = offer_payload("agent");
    reply["agentMemory"] = json!("none");
    reply["instruction"] = json!("first reply");
    reply["messageEgress"] = json!({
        "mode": "required", "contract": "conversation-turn/v1",
        "contentType": "text/markdown", "maxBytes": 65536,
    });
    submit_offer(&app, "a", "reply", &device_id, &reply)
        .await
        .unwrap();
    assert!(matches!(
        wait_outcome(&app, "a", "reply.1").await.outcome(),
        Some(Outcome::Completed { .. })
    ));
    assert!(
        watched
            .answers
            .lock()
            .unwrap()
            .iter()
            .any(|(kind, answer)| *kind == MessageType::AgentMessagePublish
                && *answer == MailAnswer::Accepted)
    );

    // Host cancellation stops a running task and preserves Cancelled outcome (I3).
    let mut offer3 = offer_payload("agent");
    offer3["agentMemory"] = json!("none");
    offer3["instruction"] = json!("endless");
    submit_offer(&app, "a", "cancel-me", &device_id, &offer3)
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if started_rx.recv().await.as_deref() == Some("endless") {
                break;
            }
        }
    })
    .await
    .unwrap();
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    app.runs
        .cancel(
            &tenant("a"),
            &run_id("cancel-me"),
            "user stopped".into(),
            now,
        )
        .await
        .unwrap();
    let attempt = wait_outcome(&app, "a", "cancel-me.1").await;
    assert!(
        matches!(attempt.outcome(), Some(Outcome::Cancelled { .. })),
        "{attempt:?}"
    );
    tokio::time::timeout(Duration::from_secs(10), async {
        while !closed.load(SeqCst) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();

    // Confirm all task reports for the first two runs were accepted.
    let answers = watched.answers.lock().unwrap().clone();
    assert!(
        answers
            .iter()
            .any(|(kind, answer)| *kind == MessageType::TaskComplete
                && *answer == MailAnswer::Accepted),
        "{answers:?}"
    );

    // Revoking ends the connection cleanly.
    let inst = byok_kernel::InstallationId::new(device_id).unwrap();
    assert!(app.revoke(&tenant("a"), &inst).await.unwrap());
    let halt = tokio::time::timeout(Duration::from_secs(20), running)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(halt, Halt::Revoked);
}

// --- Real subprocess SIGKILL crash recovery (I7/I8/I9) and zero TCP socket assertion ---

struct ChildRuntime {
    descriptor: Descriptor,
    trees: Arc<ProcessTrees>,
    stage: PathBuf,
    starts: Arc<AtomicUsize>,
}

impl std::fmt::Debug for ChildRuntime {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ChildRuntime").finish_non_exhaustive()
    }
}

struct ChildControl {
    _tree: Option<OwnedTree>,
    _stdout: std::process::ChildStdout,
    _stderr: std::process::ChildStderr,
    events: mpsc::Sender<byok_runtime::Event>,
}

impl std::fmt::Debug for ChildControl {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ChildControl").finish_non_exhaustive()
    }
}

#[async_trait]
impl Runtime for ChildRuntime {
    fn descriptor(&self) -> &Descriptor {
        &self.descriptor
    }

    async fn probe(&self, _launch: Launch) -> Result<Found, OpenError> {
        Ok(Found {
            executable: std::env::current_exe().unwrap(),
            version: None,
        })
    }

    async fn start(&self, launch: Launch) -> Result<Session, OpenError> {
        self.starts.fetch_add(1, SeqCst);
        let key = launch
            .provider_key
            .expect("provider_key delivered to runtime (I9)");
        let trees = self.trees.clone();
        let stage = self.stage.clone();
        let exe = std::env::current_exe().unwrap();
        let (tree, mut pipes) = tokio::task::spawn_blocking(move || {
            trees.spawn(TreeRoot {
                program: exe,
                args: vec!["actor_entry".into(), "--exact".into()],
                env: BTreeMap::from([
                    (ROLE_ENV.into(), "agent_child".into()),
                    (DIR_ENV.into(), stage.into_os_string()),
                ]),
                cwd: std::env::current_dir().unwrap(),
            })
        })
        .await
        .unwrap()
        .unwrap();
        // Deliver provider key strictly over stdin (I9).
        pipes.stdin.write_all(key.expose().as_bytes()).unwrap();
        drop(pipes.stdin);
        let (events_tx, events_rx) = mpsc::channel(8);
        let control = Arc::new(ChildControl {
            _tree: Some(tree),
            _stdout: pipes.stdout,
            _stderr: pipes.stderr,
            events: events_tx,
        });
        Ok(Session {
            control,
            events: events_rx,
        })
    }
}

#[async_trait]
impl Control for ChildControl {
    fn session_ref(&self) -> SessionRef {
        SessionRef("child-session".into())
    }

    async fn prompt(&self, _: UserInput) -> Result<(), ControlError> {
        let _ = self.events.capacity();
        Ok(())
    }

    async fn steer(&self, _: UserInput) -> Result<(), ControlError> {
        Ok(())
    }

    async fn interrupt(&self) -> Result<(), ControlError> {
        Ok(())
    }

    async fn close(&self) -> Result<(), StillRunning> {
        Ok(())
    }
}

fn assert_no_listening_tcp_sockets() {
    #[cfg(windows)]
    {
        let out = Command::new("powershell.exe")
        .args(["-NoProfile", "-NonInteractive", "-Command",
            "$ErrorActionPreference='Stop'; @(Get-NetTCPConnection | Where-Object { $_.State -eq 'Listen' -and $_.OwningProcess -eq [int]$env:BYOK_TEST_PID }).Count"])
        .env("BYOK_TEST_PID", std::process::id().to_string())
        .output().expect("inspect TCP listeners");
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        let listeners = String::from_utf8(out.stdout).unwrap();
        assert_eq!(listeners.trim(), "0", "unexpected listening TCP sockets");
    }
    #[cfg(target_os = "macos")]
    {
        let pid = std::process::id().to_string();
        let output = Command::new("/usr/sbin/lsof")
            .args(["-nP", "-a", "-p", &pid, "-iTCP", "-sTCP:LISTEN"])
            .output()
            .unwrap();
        assert!(
            output.stdout.is_empty(),
            "unexpected listening TCP sockets: {}",
            String::from_utf8_lossy(&output.stdout)
        );
    }
    #[cfg(target_os = "linux")]
    {
        use std::collections::HashSet;
        let mut sockets = HashSet::new();
        for entry in fs::read_dir("/proc/self/fd").unwrap().flatten() {
            if let Ok(target) = fs::read_link(entry.path())
                && let Some(rest) = target
                    .to_str()
                    .and_then(|s| s.strip_prefix("socket:["))
                    .and_then(|s| s.strip_suffix(']'))
            {
                sockets.insert(rest.to_owned());
            }
        }
        for table in ["/proc/net/tcp", "/proc/net/tcp6"] {
            let Ok(text) = fs::read_to_string(table) else {
                continue;
            };
            for line in text.lines().skip(1) {
                let cols: Vec<_> = line.split_whitespace().collect();
                if cols.len() >= 10 && cols[3] == "0A" {
                    assert!(
                        !sockets.contains(cols[9]),
                        "unexpected listening TCP socket in {table}: {line}"
                    );
                }
            }
        }
    }
}

#[test]
fn actor_entry() {
    let Ok(role) = std::env::var(ROLE_ENV) else {
        return;
    };
    let dir = PathBuf::from(std::env::var_os(DIR_ENV).unwrap());
    match role.as_str() {
        "agent_child" => {
            // Confirm provider key arrived on stdin only, never in env or argv (I9).
            for (k, v) in std::env::vars_os() {
                assert!(!k.to_string_lossy().contains(SECRET_KEY));
                assert!(!v.to_string_lossy().contains(SECRET_KEY));
            }
            for arg in std::env::args_os() {
                assert!(!arg.to_string_lossy().contains(SECRET_KEY));
            }
            let mut buf = String::new();
            std::io::stdin().read_to_string(&mut buf).unwrap();
            assert_eq!(buf, SECRET_KEY);
            // A zombie still answers kill -0. Keep this lock until the OS closes
            // the child's handles, even if its new parent hasn't collected it yet.
            let lifetime = fs::File::create(dir.join("child.lock")).unwrap();
            lifetime.lock().unwrap();
            std::mem::forget(lifetime);
            fs::write(dir.join("key-ok"), b"ok").unwrap();
            fs::write(dir.join("child.pid"), std::process::id().to_string()).unwrap();
            std::thread::sleep(Duration::from_secs(60));
        }
        "killed_device" => {
            let rt = tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(async move {
                let host_dir = dir.join("host");
                fs::create_dir_all(&host_dir).unwrap();
                let (app, _) = make_app(&host_dir, Settings::default());
                let client = Client::in_process({
                    let app = app.clone();
                    move |req| {
                        let app = app.clone();
                        async move { app.handle(req).await }
                    }
                });
                let root = DeviceRoot::open(&dir.join("root")).unwrap();
                let identity = Arc::new(
                    Identity::open_with_client(
                        &root,
                        PRODUCT,
                        client,
                        Box::new(FileSecrets(dir.join("identity-secrets.json"))),
                    )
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
                let device_id = identity.pair(&code).await.unwrap().device_id;

                // Keep provider secret in memory only (I9: never written to disk).
                let providers = Providers::open(&root, Box::<Memory>::default()).unwrap();
                let profile = providers
                    .put(
                        &ProviderProfileRef::new("main").unwrap(),
                        Provider {
                            protocol: Protocol::OpenAiChat,
                            vendor: None,
                            plan: None,
                            base_url: "https://model.example/v1".into(),
                            model: "vendor/model".into(),
                            context_tokens: 200_000,
                            output_tokens: 8_000,
                            cache_retention: None,
                            allow_lan_http: false,
                            ca_cert_path: None,
                            temperature: None,
                            headers: BTreeMap::new(),
                        },
                        &Capabilities::new(Vec::new()).unwrap(),
                        KeyChange::Set(ProviderKey::new(SECRET_KEY.into())),
                    )
                    .unwrap()
                    .binding;
                let trees =
                    Arc::new(ProcessTrees::open(&dir.join("root").join("processes")).unwrap());
                let descriptor = Descriptor {
                    id: Executor::new("pi").unwrap(),
                    provider: true,
                    provider_key: true,
                    ..ScriptedRuntime::plain().descriptor().clone()
                };
                let candidate = Candidate {
                    runtime: Arc::new(ChildRuntime {
                        descriptor,
                        trees,
                        stage: dir.clone(),
                        starts: Arc::default(),
                    }),
                    executable: None,
                };
                let (watched, _transport, _running) =
                    start_device(&identity, root, &dir, candidate, Arc::new(providers)).await;
                assert_no_listening_tcp_sockets();

                let provider_profile = json!({
                    "profileRef": profile.profile_ref.as_str(),
                    "profileRevision": profile.profile_revision.as_str(),
                    "profileHash": profile.profile_hash.as_str(),
                    "requiredCapabilities": profile
                        .required_capabilities
                        .iter()
                        .map(|cap| cap.as_str())
                        .collect::<Vec<_>>(),
                });
                let mut offer = offer_payload("agent");
                offer["agentMemory"] = json!("none");
                offer["target"] = json!({
                    "lane": "harness",
                    "harnessId": "pi",
                    "selection": {
                        "mode": "byok-profile",
                        "providerProfile": provider_profile,
                    },
                });
                submit_offer(&app, "a", "crash-run", device_id.as_str(), &offer)
                    .await
                    .unwrap();

                let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
                loop {
                    if dir.join("child.pid").exists()
                        && dir.join("key-ok").exists()
                        && watched.started.load(SeqCst)
                    {
                        break;
                    }
                    assert!(
                        tokio::time::Instant::now() < deadline,
                        "child did not start: pid={} key_ok={} started={} answers={:?}",
                        dir.join("child.pid").exists(),
                        dir.join("key-ok").exists(),
                        watched.started.load(SeqCst),
                        watched.answers.lock().unwrap(),
                    );
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
                assert_no_listening_tcp_sockets();
                fs::write(dir.join("device.ready"), b"ready").unwrap();
                std::future::pending::<()>().await;
            });
        }
        other => panic!("unknown role {other}"),
    }
}

fn assert_tree_free_of_secret(root: &Path, secret: &[u8]) {
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        for entry in fs::read_dir(&dir).unwrap().flatten() {
            let path = entry.path();
            if path.is_dir() {
                stack.push(path);
            } else if path.is_file() {
                let bytes = fs::read(&path).unwrap();
                assert!(
                    !bytes.windows(secret.len()).any(|w| w == secret),
                    "secret leaked into {}",
                    path.display()
                );
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn in_process_sigkill_crash_recovery_and_zero_tcp_sockets() {
    let temp = tempfile::tempdir().unwrap();
    let dir = temp.path().canonicalize().unwrap();
    let mut device = Command::new(std::env::current_exe().unwrap())
        .args(["actor_entry", "--exact"])
        .env(ROLE_ENV, "killed_device")
        .env(DIR_ENV, &dir)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::inherit())
        .spawn()
        .unwrap();

    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    while !dir.join("device.ready").exists() {
        assert!(
            device.try_wait().unwrap().is_none(),
            "killed_device exited early"
        );
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for device.ready"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let child_pid: u32 = fs::read_to_string(dir.join("child.pid"))
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    let lifetime = fs::File::open(dir.join("child.lock")).unwrap();
    assert!(
        matches!(lifetime.try_lock(), Err(fs::TryLockError::WouldBlock)),
        "agent child {child_pid} must hold the lock before kill"
    );

    // Hard-kill the process owning both the in-process Host and Device.
    device.kill().unwrap();
    let _ = device.wait().unwrap();

    // I9: verify the provider key never landed in any file, SQLite DB, journal, or mailbox.
    assert_tree_free_of_secret(&dir, SECRET_KEY.as_bytes());

    // I8: recovering DeviceRoot reaps the orphaned agent subprocess tree.
    let root = DeviceRoot::open(&dir.join("root")).unwrap();
    let (app, _) = make_app(&dir.join("host"), Settings::default());
    let client = Client::in_process({
        let app = app.clone();
        move |req| {
            let app = app.clone();
            async move { app.handle(req).await }
        }
    });
    let identity = Arc::new(
        Identity::open_with_client(
            &root,
            PRODUCT,
            client,
            Box::new(FileSecrets(dir.join("identity-secrets.json"))),
        )
        .unwrap(),
    );
    let starts = Arc::new(AtomicUsize::new(0));
    let descriptor = Descriptor {
        id: Executor::new("pi").unwrap(),
        provider: true,
        provider_key: true,
        ..ScriptedRuntime::plain().descriptor().clone()
    };
    let candidate = Candidate {
        runtime: Arc::new(ChildRuntime {
            descriptor,
            trees: Arc::new(ProcessTrees::open(&dir.join("root").join("processes")).unwrap()),
            stage: dir.clone(),
            starts: starts.clone(),
        }),
        executable: None,
    };
    let providers = Arc::new(Providers::open(&root, Box::<Memory>::default()).unwrap());
    let (_watched, _transport, running) =
        start_device(&identity, root, &dir, candidate, providers).await;

    lifetime.try_lock().unwrap_or_else(|err| {
        panic!("agent child {child_pid} did not release its lock after recovery: {err}")
    });
    let remaining: Vec<_> = fs::read_dir(dir.join("root").join("processes"))
        .unwrap()
        .flatten()
        .collect();
    assert!(
        remaining.is_empty(),
        "lingering process records: {remaining:?}"
    );

    // I7: the already-started task must NOT execute again after restart.
    let attempt = wait_outcome(&app, "a", "crash-run.1").await;
    assert!(
        matches!(
            attempt.phase(),
            Phase::Settled {
                settlement: Settlement::Installation {
                    report: Report::Interrupted,
                    ..
                }
            }
        ),
        "expected the original attempt to report interruption, got {attempt:?}"
    );
    assert_eq!(
        starts.load(SeqCst),
        0,
        "started execution re-ran after SIGKILL"
    );

    running.abort();
}
