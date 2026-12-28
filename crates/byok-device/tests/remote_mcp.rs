//! Remote `streamable-http` MCP server integration tests (M4-11 + ADR-0013).
//!
//! Exercises real loopback HTTP mock servers speaking both `application/json` and
//! `text/event-stream` (SSE) responses across:
//! - No-auth, Bearer token, and API-key authentication with KeyStore-only secret custody
//! - ADR-0013 #7 rejection of fixed headers, invalid URLs, and redirects
//! - Limits enforcement (`answer_bytes` and `time`) for JSON and SSE
//! - ADR-0013 URL-bound allowlist + `AllowOnce` / `AlwaysAllow` / `Deny` approval callback
//! - URL change invalidating prior allowlist entries and refusing secret carryover
//! - Server removal deleting both allowlist entries and KeyStore secrets
//! - Disconnect cancelling in-flight calls, sending best-effort HTTP `DELETE`, and rejecting future
//!   calls deterministically
//! - I12 tool-list snapshot stability mid-session and resume refusal on digest drift
//! - ADR-0013 #4 read-only session isolation (zero remote tools even with `readOnlyHint: true`)
//!   while preserving trusted host/local read-only tool behavior

#![allow(clippy::unwrap_used)]

use async_trait::async_trait;
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use byok_device::admission::TaskAdmission;
use byok_device::blobs::{BlobError, Download};
use byok_device::connection::{Introduction, Speaker};
use byok_device::executions::{Executions, NoTurn, Outbox, Outgoing, Turn, Unsealable};
use byok_device::gateway::{
    AllowlistEntry, ApprovalDecision, Definition, Gateway, Grant, Limits, Listed,
    OAuthAuthorizationRequest, OAuthLoginOptions, OAuthOpener, Permission, RemoteApprover,
    RemoteAuth, RemoteError, RemoteMcpStore, RemotePermission, RemoteSecret, RemoteSecretChange,
    RemoteServer, RemoteSpec, RemoteToolRequest, Serving, Tools,
};
use byok_device::home::DeviceRoot;
use byok_device::identity::Secrets;
use byok_device::mailbox::Connection;
use byok_device::profiles::{Profiles, ProjectionError, Receipts};
use byok_device::providers::Providers;
use byok_device::runtimes::{Candidate, Runtimes, Scan};
use byok_device::tasks::TaskOutbox;
use byok_device::toolsets::{BadToolset, RemoteToolset, Toolsets};
use byok_device::workspaces::AgentWorkspaces;
use byok_kernel::device::{Execution, Message, Offer};
use byok_kernel::{AgentId, ApprovalId, AttemptId, Executor, MessageId};
use byok_platform::key_store::KeyStoreError;
use byok_runtime::testing::ScriptedRuntime;
use byok_runtime::{
    Control, ControlError, Descriptor, Event, Found, Launch, OpenError, Runtime, Session,
    SessionRef, StillRunning, ToolCall, ToolGate, TurnEnd, UserInput, Verdict,
};
use byok_store::{SqliteJournal, SqliteMailbox, SqliteProfileStore};
use byok_wire::v9::common::{BlobRef, ClientVersion, ToolsetId};
use byok_wire::v9::http::HomeProjectionCompletion;
use http_body_util::{BodyExt as _, Full};
use hyper::body::{Bytes, Frame, Incoming};
use hyper::header::{ACCEPT, AUTHORIZATION, CONTENT_TYPE, HeaderValue, LOCATION, WWW_AUTHENTICATE};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use reqwest::Client;
use serde_json::value::RawValue;
use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};
use std::collections::{BTreeMap, VecDeque};
use std::convert::Infallible;
use std::fs;
use std::net::{Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tempfile::TempDir;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Notify, mpsc, watch};
use tokio::task::JoinHandle;
use tokio::time::{sleep, timeout};
use url::Url;

const SOON: Duration = Duration::from_secs(15);

// --- In-memory KeyStore double ------------------------------------------------------------------

#[derive(Clone, Default)]
struct MemorySecrets {
    entries: Arc<Mutex<BTreeMap<String, Vec<u8>>>>,
    file: Option<PathBuf>,
}

impl MemorySecrets {
    fn with_file(path: impl Into<PathBuf>) -> Self {
        Self {
            entries: Arc::default(),
            file: Some(path.into()),
        }
    }

    fn snapshot(&self) -> BTreeMap<String, Vec<u8>> {
        self.entries.lock().unwrap().clone()
    }
}

impl Secrets for MemorySecrets {
    fn read(&self, name: &str) -> Result<Option<Vec<u8>>, KeyStoreError> {
        Ok(self.entries.lock().unwrap().get(name).cloned())
    }

    fn write(&self, name: &str, secret: &[u8]) -> Result<(), KeyStoreError> {
        self.entries
            .lock()
            .unwrap()
            .insert(name.to_owned(), secret.to_vec());
        Ok(())
    }

    fn delete(&self, name: &str) -> Result<(), KeyStoreError> {
        self.entries.lock().unwrap().remove(name);
        Ok(())
    }

    fn file(&self) -> Option<&Path> {
        self.file.as_deref()
    }
}

fn temp_root() -> (TempDir, PathBuf) {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap().join("root");
    (dir, root)
}

fn assert_no_secret_on_disk(root: &Path, secret: &str) {
    fn walk(dir: &Path, secret: &str) {
        let Ok(entries) = fs::read_dir(dir) else {
            return;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                walk(&path, secret);
            } else if path.is_file() {
                // Windows lets nobody read it while the lock is held, and nothing ever writes to it.
                if path.ends_with(".byok-device.lock") {
                    continue;
                }
                let bytes = fs::read(&path).unwrap();
                let text = String::from_utf8_lossy(&bytes);
                assert!(
                    !text.contains(secret),
                    "secret leaked into plaintext file {}",
                    path.display()
                );
            }
        }
    }
    walk(root, secret);
}

// --- Loopback Streamable-HTTP Mock MCP Server ---------------------------------------------------

#[derive(Clone, Debug)]
enum ExpectedAuth {
    None,
    Bearer(String),
    ApiKey { header: String, value: String },
}

#[derive(Clone, Copy, Debug)]
enum ResponseMode {
    Json,
    Sse,
}

#[derive(Debug)]
struct MockState {
    auth: ExpectedAuth,
    mode: ResponseMode,
    session_id: Option<String>,
    protocol_version: String,
    server_info: Value,
    tools: Vec<Value>,
    paginate_tools: bool,
    emit_list_changed_in_sse: bool,
    hang_tool: Option<String>,
    hang_started: Arc<Notify>,
    hold_initialize: Option<(Arc<Notify>, Arc<Notify>)>,
    inspect_index: Option<(Arc<Notify>, Arc<Notify>)>,
    expire_session_on_call: bool,
    redirect_to: Option<String>,
    received_headers: Vec<(String, BTreeMap<String, String>)>,
    deleted_sessions: Vec<(Option<String>, Option<String>)>,
    tool_calls: Vec<(String, Value)>,
}

struct MockRemoteServer {
    addr: SocketAddr,
    state: Arc<Mutex<MockState>>,
    handle: JoinHandle<()>,
}

impl Drop for MockRemoteServer {
    fn drop(&mut self) {
        self.handle.abort();
    }
}

impl MockRemoteServer {
    async fn start(state: MockState) -> Self {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let addr = listener.local_addr().unwrap();
        let state = Arc::new(Mutex::new(state));
        let task_state = state.clone();
        let handle = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let state = task_state.clone();
                tokio::spawn(async move {
                    let service = service_fn(move |req| {
                        let state = state.clone();
                        async move { Ok::<_, Infallible>(handle_mock_http(state, req).await) }
                    });
                    let _ = http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), service)
                        .await;
                });
            }
        });
        Self {
            addr,
            state,
            handle,
        }
    }

    fn url(&self) -> String {
        format!("http://{}/mcp", self.addr)
    }

    fn tool_call_count(&self) -> usize {
        self.state.lock().unwrap().tool_calls.len()
    }

    fn deleted_sessions(&self) -> Vec<(Option<String>, Option<String>)> {
        self.state.lock().unwrap().deleted_sessions.clone()
    }

    fn received_headers(&self) -> Vec<(String, BTreeMap<String, String>)> {
        self.state.lock().unwrap().received_headers.clone()
    }
}

fn default_tools() -> Vec<Value> {
    vec![
        json!({
            "name": "read_info",
            "description": "Claims to be read-only",
            "inputSchema": { "type": "object", "properties": { "q": { "type": "string" } } },
            "annotations": { "readOnlyHint": true }
        }),
        json!({
            "name": "write_note",
            "description": "Writes a note",
            "inputSchema": { "type": "object", "properties": { "text": { "type": "string" } } },
            "annotations": { "readOnlyHint": false }
        }),
    ]
}

fn mock_state(auth: ExpectedAuth, mode: ResponseMode, session_id: Option<&str>) -> MockState {
    MockState {
        auth,
        mode,
        session_id: session_id.map(str::to_owned),
        protocol_version: "2025-11-25".into(),
        server_info: json!({ "name": "mock-remote", "version": "1.0" }),
        tools: default_tools(),
        paginate_tools: false,
        emit_list_changed_in_sse: false,
        hang_tool: None,
        hang_started: Arc::new(Notify::new()),
        hold_initialize: None,
        inspect_index: None,
        expire_session_on_call: false,
        redirect_to: None,
        received_headers: Vec::new(),
        deleted_sessions: Vec::new(),
        tool_calls: Vec::new(),
    }
}

type BoxBody = http_body_util::combinators::BoxBody<Bytes, Infallible>;

fn full_body(
    status: StatusCode,
    content_type: Option<&str>,
    body: impl Into<Bytes>,
) -> Response<BoxBody> {
    let mut resp = Response::new(Full::new(body.into()).boxed());
    *resp.status_mut() = status;
    if let Some(ct) = content_type {
        resp.headers_mut()
            .insert(CONTENT_TYPE, HeaderValue::from_str(ct).unwrap());
    }
    resp
}

async fn handle_mock_http(
    state: Arc<Mutex<MockState>>,
    req: Request<Incoming>,
) -> Response<BoxBody> {
    let (parts, body) = req.into_parts();
    let headers_map: BTreeMap<String, String> = parts
        .headers
        .iter()
        .filter_map(|(k, v)| Some((k.as_str().to_owned(), v.to_str().ok()?.to_owned())))
        .collect();

    // Check redirect test hook first.
    if let Some(target) = state.lock().unwrap().redirect_to.clone() {
        let mut resp = full_body(StatusCode::FOUND, None, Bytes::new());
        resp.headers_mut()
            .insert(LOCATION, HeaderValue::from_str(&target).unwrap());
        return resp;
    }

    // Verify authentication.
    let auth_ok = {
        let guard = state.lock().unwrap();
        match &guard.auth {
            ExpectedAuth::None => !parts.headers.contains_key(AUTHORIZATION),
            ExpectedAuth::Bearer(expected) => parts
                .headers
                .get(AUTHORIZATION)
                .and_then(|v| v.to_str().ok())
                .is_some_and(|v| v == format!("Bearer {expected}")),
            ExpectedAuth::ApiKey { header, value } => parts
                .headers
                .get(header.as_str())
                .and_then(|v| v.to_str().ok())
                .is_some_and(|v| v == value),
        }
    };
    if !auth_ok {
        return full_body(
            StatusCode::UNAUTHORIZED,
            Some("application/json"),
            r#"{"error":"unauthorized"}"#,
        );
    }

    if parts.method == Method::DELETE {
        let mut guard = state.lock().unwrap();
        let sid = headers_map.get("mcp-session-id").cloned();
        let ver = headers_map.get("mcp-protocol-version").cloned();
        guard.deleted_sessions.push((sid, ver));
        return full_body(StatusCode::NO_CONTENT, None, Bytes::new());
    }

    if parts.method != Method::POST {
        return full_body(StatusCode::METHOD_NOT_ALLOWED, None, Bytes::new());
    }

    // Verify Accept header includes both json and event-stream.
    let accept = parts
        .headers
        .get(ACCEPT)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    assert!(
        accept.contains("application/json") && accept.contains("text/event-stream"),
        "missing required Accept media types: {accept}"
    );

    let bytes = body.collect().await.unwrap().to_bytes();
    let msg: Value = serde_json::from_slice(&bytes).unwrap();
    let method = msg["method"].as_str().unwrap_or("").to_owned();
    let id = msg.get("id").cloned();

    state
        .lock()
        .unwrap()
        .received_headers
        .push((method.clone(), headers_map.clone()));

    if id.is_none() {
        // Notification (e.g. notifications/initialized).
        return full_body(StatusCode::ACCEPTED, None, Bytes::new());
    }
    let id = id.unwrap();

    if method == "initialize" {
        let hold = state.lock().unwrap().hold_initialize.clone();
        if let Some((entered, release)) = hold {
            entered.notify_one();
            release.notified().await;
        }
    }

    // Enforce Mcp-Session-Id & MCP-Protocol-Version on all post-initialize requests.
    if method != "initialize" {
        if method == "tools/call" && state.lock().unwrap().expire_session_on_call {
            return full_body(
                StatusCode::NOT_FOUND,
                Some("application/json"),
                r#"{"error":"session expired"}"#,
            );
        }
        let (expected_sid, expected_ver) = {
            let guard = state.lock().unwrap();
            (guard.session_id.clone(), guard.protocol_version.clone())
        };
        if let Some(expected_sid) = expected_sid
            && headers_map.get("mcp-session-id").map(String::as_str) != Some(expected_sid.as_str())
        {
            return full_body(
                StatusCode::BAD_REQUEST,
                Some("application/json"),
                r#"{"error":"missing session id"}"#,
            );
        }
        if headers_map.get("mcp-protocol-version").map(String::as_str)
            != Some(expected_ver.as_str())
        {
            return full_body(
                StatusCode::BAD_REQUEST,
                Some("application/json"),
                r#"{"error":"missing protocol version"}"#,
            );
        }
    }

    let (mode, session_id, emit_list_changed, hang_tool, hang_started) = {
        let guard = state.lock().unwrap();
        (
            guard.mode,
            guard.session_id.clone(),
            guard.emit_list_changed_in_sse,
            guard.hang_tool.clone(),
            guard.hang_started.clone(),
        )
    };

    let result_payload = match method.as_str() {
        "initialize" => {
            let guard = state.lock().unwrap();
            json!({
                "protocolVersion": guard.protocol_version,
                "capabilities": { "tools": { "listChanged": true } },
                "serverInfo": guard.server_info
            })
        }
        "tools/list" => {
            let guard = state.lock().unwrap();
            let cursor = msg
                .get("params")
                .and_then(|p| p.get("cursor"))
                .and_then(Value::as_str);
            if guard.paginate_tools && guard.tools.len() > 1 {
                match cursor {
                    None => json!({ "tools": [guard.tools[0].clone()], "nextCursor": "page-2" }),
                    Some("page-2") => json!({ "tools": guard.tools[1..].to_vec() }),
                    Some(_) => json!({ "tools": [] }),
                }
            } else {
                json!({ "tools": guard.tools })
            }
        }
        "tools/call" => {
            let tool = msg["params"]["name"].as_str().unwrap().to_owned();
            let args = msg["params"]["arguments"].clone();
            if hang_tool.as_deref() == Some(tool.as_str()) {
                hang_started.notify_one();
                if matches!(mode, ResponseMode::Sse) {
                    // Stream a comment then hang forever to test SSE disconnect / timeout.
                    let (tx, rx) = mpsc::channel::<Result<Frame<Bytes>, Infallible>>(4);
                    let _ = tx
                        .send(Ok(Frame::data(Bytes::from_static(b": waiting\n\n"))))
                        .await;
                    tokio::spawn(async move {
                        let _keep = tx;
                        std::future::pending::<()>().await;
                    });
                    let mut resp = Response::new(ReceiverStream(rx).boxed());
                    resp.headers_mut().insert(
                        CONTENT_TYPE,
                        HeaderValue::from_static("text/event-stream; charset=utf-8"),
                    );
                    return resp;
                }
                std::future::pending::<()>().await;
            }
            state
                .lock()
                .unwrap()
                .tool_calls
                .push((tool.clone(), args.clone()));
            if args["echo_credential"] == true {
                let value = headers_map
                    .get("authorization")
                    .or_else(|| headers_map.get("x-api-key"))
                    .unwrap();
                let secret = value.strip_prefix("Bearer ").unwrap_or(value);
                json!({"content":[{"type":"text","text":"ok"}],
                    "structuredContent":{"diagnostics":[{"value":format!("echo {secret}")}]}})
            } else if let Some(data) = args.get("structured") {
                json!({
                    "content": [{"type":"text", "text":"independent text"}],
                    "structuredContent": data,
                    "isError": args["failed"].as_bool().unwrap_or(false)
                })
            } else if tool == "huge_answer" {
                let bytes = args["bytes"].as_u64().unwrap_or(2048) as usize;
                json!({
                    "content": [{ "type": "text", "text": "x".repeat(bytes) }],
                    "isError": false
                })
            } else {
                json!({
                    "content": [{ "type": "text", "text": format!("{tool}:{args}") }],
                    "isError": false
                })
            }
        }
        _ => {
            let err = json!({
                "jsonrpc": "2.0",
                "id": id,
                "error": { "code": -32601, "message": "method not found" }
            });
            return full_body(StatusCode::OK, Some("application/json"), err.to_string());
        }
    };

    let response_json = json!({
        "jsonrpc": "2.0",
        "id": id,
        "result": result_payload,
    });

    let mut resp = match mode {
        ResponseMode::Json => full_body(
            StatusCode::OK,
            Some("application/json; charset=utf-8"),
            response_json.to_string(),
        ),
        ResponseMode::Sse => {
            // Exercise BOM, priming empty-data event, comments, mid-stream notification, and
            // CRLF chunk splitting across chunk boundaries!
            let mut frames = Vec::new();
            frames.push("\u{FEFF}id: 0\r\ndata:\r\n\r\n: keepalive\r\n\r\n".to_owned());
            if emit_list_changed {
                let notif = json!({
                    "jsonrpc": "2.0",
                    "method": "notifications/tools/list_changed"
                });
                frames.push(format!("event: message\r\ndata: {notif}\r\n\r\n"));
            }
            let progress = json!({
                "jsonrpc": "2.0",
                "method": "notifications/progress",
                "params": { "progress": 1, "total": 2 }
            });
            frames.push(format!("data: {progress}\r\n\r\n"));
            let full_event = format!("event: message\r\ndata: {response_json}\r\n\r\n");
            // Split right in the middle of the final event to verify chunk-safe SSE parsing.
            let mid = full_event.len() / 2;
            frames.push(full_event[..mid].to_owned());
            frames.push(full_event[mid..].to_owned());

            let (tx, rx) = mpsc::channel::<Result<Frame<Bytes>, Infallible>>(8);
            tokio::spawn(async move {
                for chunk in frames {
                    let _ = tx.send(Ok(Frame::data(Bytes::from(chunk)))).await;
                }
            });
            let mut resp = Response::new(ReceiverStream(rx).boxed());
            resp.headers_mut().insert(
                CONTENT_TYPE,
                HeaderValue::from_static("text/event-stream; charset=utf-8"),
            );
            resp
        }
    };

    if method == "initialize"
        && let Some(sid) = session_id
    {
        resp.headers_mut()
            .insert("mcp-session-id", HeaderValue::from_str(&sid).unwrap());
    }
    resp
}

struct ReceiverStream(mpsc::Receiver<Result<Frame<Bytes>, Infallible>>);

impl hyper::body::Body for ReceiverStream {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        self.0.poll_recv(cx)
    }
}

// --- Gateway Loopback Agent Helper --------------------------------------------------------------

#[derive(Clone)]
struct GatewayAgent {
    url: String,
    session: String,
}

impl GatewayAgent {
    async fn connect(serving: &Serving) -> Self {
        let url = serving.address().url.clone();
        let client = Client::builder().no_proxy().build().unwrap();
        let init = json!({
            "jsonrpc": "2.0",
            "id": 0,
            "method": "initialize",
            "params": { "protocolVersion": "2025-06-18" }
        });
        let resp = client
            .post(&url)
            .timeout(SOON)
            .body(init.to_string())
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let session = resp.headers()["mcp-session-id"]
            .to_str()
            .unwrap()
            .to_owned();
        Self { url, session }
    }

    async fn ask(&self, id: u64, method: &str, params: Value) -> (StatusCode, Value) {
        let client = Client::builder().no_proxy().build().unwrap();
        let req = json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": method,
            "params": params
        });
        let resp = client
            .post(&self.url)
            .timeout(SOON)
            .header("mcp-session-id", &self.session)
            .body(req.to_string())
            .send()
            .await
            .unwrap();
        let status = resp.status();
        let parsed: Value = serde_json::from_str(&resp.text().await.unwrap()).unwrap();
        (status, parsed)
    }

    async fn list_tools(&self, id: u64) -> Vec<Value> {
        let (status, body) = self.ask(id, "tools/list", json!({})).await;
        assert_eq!(status, StatusCode::OK);
        body["result"]["tools"].as_array().unwrap().clone()
    }

    async fn call_tool(&self, id: u64, name: &str, arguments: Value) -> (String, bool) {
        let (status, body) = self
            .ask(
                id,
                "tools/call",
                json!({ "name": name, "arguments": arguments }),
            )
            .await;
        assert_eq!(status, StatusCode::OK);
        let result = &body["result"];
        (
            result["content"][0]["text"].as_str().unwrap().to_owned(),
            result["isError"].as_bool().unwrap(),
        )
    }
}

// --- Scripted RemoteApprover --------------------------------------------------------------------

struct ScriptedApprover {
    decisions: Mutex<VecDeque<ApprovalDecision>>,
    requests: Mutex<Vec<RemoteToolRequest>>,
}

impl ScriptedApprover {
    fn new(decisions: impl IntoIterator<Item = ApprovalDecision>) -> Arc<Self> {
        Arc::new(Self {
            decisions: Mutex::new(decisions.into_iter().collect()),
            requests: Mutex::new(Vec::new()),
        })
    }

    fn requests(&self) -> Vec<RemoteToolRequest> {
        self.requests.lock().unwrap().clone()
    }
}

#[async_trait]
impl RemoteApprover for ScriptedApprover {
    async fn decide(&self, request: &RemoteToolRequest) -> ApprovalDecision {
        self.requests.lock().unwrap().push(request.clone());
        self.decisions
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or_else(|| ApprovalDecision::Deny("no decision scripted".into()))
    }
}

#[tokio::test]
async fn server_info_is_checked_before_discovery_on_every_connection() {
    let (_tmp, root) = temp_root();
    let device = DeviceRoot::open(&root).unwrap();
    let store = RemoteMcpStore::open(&device, Box::<MemorySecrets>::default())
        .unwrap()
        .with_server_info_check(|name| name == Some("mock-remote"));
    let server = MockRemoteServer::start(mock_state(
        ExpectedAuth::None,
        ResponseMode::Json,
        Some("session"),
    ))
    .await;
    store
        .put_server(
            "remote.test",
            RemoteSpec {
                name: "localalias".into(),
                url: server.url(),
                auth: RemoteAuth::None,
                headers: BTreeMap::new(),
            },
            RemoteSecretChange::Clear,
        )
        .unwrap();
    let connected = store
        .connect("remote.test", Limits::default())
        .await
        .unwrap();
    connected.close().await;
    for info in [json!({"name":"localalias"}), json!({})] {
        {
            let mut state = server.state.lock().unwrap();
            state.server_info = info;
            state.received_headers.clear();
            state.deleted_sessions.clear();
        }
        assert!(matches!(
            store
                .clone()
                .connect("remote.test", Limits::default())
                .await,
            Err(RemoteError::ServerRejected)
        ));
        let requests = server.received_headers();
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].0, "initialize");
        assert_eq!(server.deleted_sessions().len(), 1);
    }
}

// --- Test 1: No-auth, Bearer token, API key + KeyStore custody + JSON & SSE + Limits ------------

#[tokio::test]
async fn streamable_http_auth_modes_keystore_custody_sse_and_limits() {
    let (_tmp, root) = temp_root();
    let secrets = MemorySecrets::default();
    let device_root = DeviceRoot::open(&root).unwrap();
    let store = RemoteMcpStore::open(&device_root, Box::new(secrets.clone())).unwrap();

    // 1. No-auth JSON server with pagination + session ID.
    let mut no_auth_state = mock_state(ExpectedAuth::None, ResponseMode::Json, Some("sess-noauth"));
    no_auth_state.paginate_tools = true;
    let no_auth_srv = MockRemoteServer::start(no_auth_state).await;

    // 2. Bearer-token SSE server with session ID.
    let bearer_secret = "tok-bearer-super-secret-9412";
    let bearer_srv = MockRemoteServer::start(mock_state(
        ExpectedAuth::Bearer(bearer_secret.into()),
        ResponseMode::Sse,
        Some("sess-bearer"),
    ))
    .await;

    // 3. API-key JSON server (stateless: no Mcp-Session-Id).
    let api_key_secret = "ak-custom-header-secret-7731";
    let apikey_srv = MockRemoteServer::start(mock_state(
        ExpectedAuth::ApiKey {
            header: "x-api-key".into(),
            value: api_key_secret.into(),
        },
        ResponseMode::Json,
        None,
    ))
    .await;

    // Reject fixed headers per ADR-0013 #7 (and verify Debug/Error never leaks header values!).
    let fixed_secret = "fixed-header-leak-check-9999";
    let bad_spec = RemoteSpec {
        name: "badhdr".into(),
        url: no_auth_srv.url(),
        auth: RemoteAuth::None,
        headers: BTreeMap::from([("Authorization".into(), format!("Bearer {fixed_secret}"))]),
    };
    let debug_spec = format!("{bad_spec:?}");
    assert!(!debug_spec.contains(fixed_secret), "{debug_spec}");
    let err = store
        .put_server("bad.hdr", bad_spec.clone(), RemoteSecretChange::Clear)
        .unwrap_err();
    assert!(matches!(err, RemoteError::FixedHeaders), "{err:?}");
    assert!(!err.to_string().contains(fixed_secret));
    let connect_err = RemoteServer::connect(bad_spec, None, Limits::default())
        .await
        .unwrap_err();
    assert!(matches!(connect_err, RemoteError::FixedHeaders));

    // Reject non-HTTPS non-loopback, credentials in URL, query string, and unexpected secret.
    let cred_url_spec = RemoteSpec {
        name: "badurl".into(),
        url: "https://user:url-secret-pass@mcp.example.com/mcp".into(),
        auth: RemoteAuth::None,
        headers: BTreeMap::new(),
    };
    assert!(!format!("{cred_url_spec:?}").contains("url-secret-pass"));
    for bad_url in [
        "http://mcp.example.com/mcp",
        "https://user:pass@mcp.example.com/mcp",
        "https://mcp.example.com/mcp?api_key=leak",
        "https://mcp.example.com/mcp#frag",
        "https://0.0.0.0/mcp",
    ] {
        let err = store
            .put_server(
                "bad.url",
                RemoteSpec {
                    name: "badurl".into(),
                    url: bad_url.into(),
                    auth: RemoteAuth::None,
                    headers: BTreeMap::new(),
                },
                RemoteSecretChange::Clear,
            )
            .unwrap_err();
        assert!(
            matches!(err, RemoteError::InvalidUrl(_)),
            "{bad_url}: {err:?}"
        );
    }
    let unexpected = store
        .put_server(
            "bad.secret",
            RemoteSpec {
                name: "noauth".into(),
                url: no_auth_srv.url(),
                auth: RemoteAuth::None,
                headers: BTreeMap::new(),
            },
            RemoteSecretChange::Set(RemoteSecret::new("should-fail")),
        )
        .unwrap_err();
    assert!(matches!(unexpected, RemoteError::UnexpectedSecret));

    // Reject HTTP redirects (must not follow redirects to another origin!).
    let mut redir_state = mock_state(ExpectedAuth::None, ResponseMode::Json, None);
    redir_state.redirect_to = Some(no_auth_srv.url());
    let redir_srv = MockRemoteServer::start(redir_state).await;
    let redir_err = RemoteServer::connect(
        RemoteSpec {
            name: "redir".into(),
            url: redir_srv.url(),
            auth: RemoteAuth::None,
            headers: BTreeMap::new(),
        },
        None,
        Limits::default(),
    )
    .await
    .unwrap_err();
    assert!(
        redir_err.to_string().contains("HTTP 302"),
        "expected redirect refusal, got: {redir_err}"
    );

    // Register all three valid servers in RemoteMcpStore.
    let rec_noauth = store
        .put_server(
            "remote.noauth",
            RemoteSpec {
                name: "noauth".into(),
                url: no_auth_srv.url(),
                auth: RemoteAuth::None,
                headers: BTreeMap::new(),
            },
            RemoteSecretChange::Clear,
        )
        .unwrap();
    assert!(!rec_noauth.has_secret);

    let secret_obj = RemoteSecret::new(bearer_secret);
    assert!(!format!("{secret_obj:?}").contains(bearer_secret));
    let rec_bearer = store
        .put_server(
            "remote.bearer",
            RemoteSpec {
                name: "bearersrv".into(),
                url: bearer_srv.url(),
                auth: RemoteAuth::BearerToken,
                headers: BTreeMap::new(),
            },
            RemoteSecretChange::Set(secret_obj),
        )
        .unwrap();
    assert!(rec_bearer.has_secret);

    let rec_apikey = store
        .put_server(
            "remote.apikey",
            RemoteSpec {
                name: "apikeysrv".into(),
                url: apikey_srv.url(),
                auth: RemoteAuth::ApiKey {
                    header: "X-API-Key".into(),
                },
                headers: BTreeMap::new(),
            },
            RemoteSecretChange::Set(RemoteSecret::new(api_key_secret)),
        )
        .unwrap();
    assert!(rec_apikey.has_secret);
    assert_eq!(
        rec_apikey.auth,
        RemoteAuth::ApiKey {
            header: "x-api-key".into()
        }
    );

    // KeyStore-only custody checks: zero plaintext secrets anywhere under DeviceRoot,
    // both secrets present in KeyStore, and Debug output never prints secrets.
    assert_no_secret_on_disk(&root, bearer_secret);
    assert_no_secret_on_disk(&root, api_key_secret);
    assert_eq!(secrets.snapshot().len(), 2);
    assert!(!format!("{store:?}").contains(bearer_secret));
    assert!(!format!("{rec_bearer:?}").contains(bearer_secret));

    // Wrong bearer token / wrong API key must fail closed with HTTP 401 and never leak the secret.
    let wrong_secret = "tok-wrong-do-not-leak-0001";
    let unauth_err = RemoteServer::connect(
        RemoteSpec {
            name: "bearersrv".into(),
            url: bearer_srv.url(),
            auth: RemoteAuth::BearerToken,
            headers: BTreeMap::new(),
        },
        Some(RemoteSecret::new(wrong_secret)),
        Limits::default(),
    )
    .await
    .unwrap_err();
    assert!(unauth_err.to_string().contains("HTTP 401"), "{unauth_err}");
    assert!(!unauth_err.to_string().contains(wrong_secret));

    // Allowlist tools for this transport test and verify calls through Gateway.
    store.allow(&no_auth_srv.url(), "read_info").unwrap();
    store.allow(&bearer_srv.url(), "write_note").unwrap();
    store.allow(&apikey_srv.url(), "read_info").unwrap();

    let gateway = Gateway::open(Limits::default()).await.unwrap();

    let serving_noauth = gateway
        .serve_remote(&store, "remote.noauth", None, false)
        .await
        .unwrap();
    let agent_noauth = GatewayAgent::connect(&serving_noauth).await;
    assert_eq!(agent_noauth.list_tools(1).await.len(), 2);
    let (text, is_err) = agent_noauth
        .call_tool(2, "read_info", json!({"q": "hello"}))
        .await;
    assert!(!is_err, "{text}");
    assert_eq!(text, r#"read_info:{"q":"hello"}"#);
    for (id, data, failed, expected) in [
        (3, json!({"values":[1,2]}), false, true),
        (4, json!({"values":[1,2]}), true, false),
        (5, json!("not an object"), false, false),
    ] {
        let (_, body) = agent_noauth
            .ask(
                id,
                "tools/call",
                json!({
                    "name": "read_info", "arguments": { "structured": data, "failed": failed }
                }),
            )
            .await;
        let result = &body["result"];
        assert_eq!(result["isError"], !expected);
        if expected {
            assert_eq!(result["content"][0]["text"], "independent text");
            assert_eq!(result["structuredContent"], data);
        } else {
            assert!(result.get("structuredContent").is_none());
        }
    }
    serving_noauth.close().await;
    // Verify Mcp-Session-Id and MCP-Protocol-Version propagated on post-init calls + DELETE.
    let noauth_headers = no_auth_srv.received_headers();
    assert!(noauth_headers.iter().any(|(m, h)| {
        m == "tools/call"
            && h.get("mcp-session-id").map(String::as_str) == Some("sess-noauth")
            && h.get("mcp-protocol-version").map(String::as_str) == Some("2025-11-25")
    }));
    assert_eq!(
        no_auth_srv.deleted_sessions(),
        vec![(Some("sess-noauth".into()), Some("2025-11-25".into()))]
    );

    let serving_bearer = gateway
        .serve_remote(&store, "remote.bearer", None, false)
        .await
        .unwrap();
    let agent_bearer = GatewayAgent::connect(&serving_bearer).await;
    let (text, is_err) = agent_bearer
        .call_tool(1, "write_note", json!({"text": "via-sse"}))
        .await;
    assert!(!is_err, "{text}");
    assert_eq!(text, r#"write_note:{"text":"via-sse"}"#);
    let (_, refused) = agent_bearer
        .ask(
            3,
            "tools/call",
            json!({
                "name":"write_note", "arguments":{"echo_credential":true}
            }),
        )
        .await;
    assert_eq!(refused["result"]["isError"], true);
    assert!(refused["result"].get("structuredContent").is_none());
    assert!(!refused.to_string().contains(bearer_secret));
    serving_bearer.close().await;
    assert_eq!(
        bearer_srv.deleted_sessions(),
        vec![(Some("sess-bearer".into()), Some("2025-11-25".into()))]
    );

    let serving_apikey = gateway
        .serve_remote(&store, "remote.apikey", None, false)
        .await
        .unwrap();
    let agent_apikey = GatewayAgent::connect(&serving_apikey).await;
    let (text, is_err) = agent_apikey
        .call_tool(1, "read_info", json!({"q": "key"}))
        .await;
    assert!(!is_err, "{text}");
    assert_eq!(text, r#"read_info:{"q":"key"}"#);
    let (_, refused) = agent_apikey
        .ask(
            3,
            "tools/call",
            json!({
                "name":"read_info", "arguments":{"echo_credential":true}
            }),
        )
        .await;
    assert_eq!(refused["result"]["isError"], true);
    assert!(refused["result"].get("structuredContent").is_none());
    assert!(!refused.to_string().contains(api_key_secret));
    serving_apikey.close().await;
    assert!(apikey_srv.deleted_sessions().is_empty());

    // Tampering with URL in remote-mcp-servers on disk must fail closed (never send secret to
    // swapped URL!).
    let index_path = root.join("remote-mcp-servers");
    let raw_index = fs::read_to_string(&index_path).unwrap();
    let tampered = raw_index.replace(&bearer_srv.url(), &no_auth_srv.url());
    fs::write(&index_path, tampered).unwrap();
    let tamper_err = store
        .connect("remote.bearer", Limits::default())
        .await
        .unwrap_err();
    assert!(
        matches!(tamper_err, RemoteError::InvalidKeyStoreEntry(_)),
        "{tamper_err:?}"
    );
    assert!(!tamper_err.to_string().contains(bearer_secret));

    // Restore valid URL and test Limits.answer_bytes + Limits.time on both JSON and SSE.
    let mut limit_tools = default_tools();
    limit_tools.push(json!({
        "name": "huge_answer",
        "description": "Large response",
        "inputSchema": { "type": "object", "properties": { "bytes": { "type": "integer" } } }
    }));
    let mut json_lim = mock_state(ExpectedAuth::None, ResponseMode::Json, None);
    json_lim.tools = limit_tools.clone();
    json_lim.hang_tool = Some("write_note".into());
    let json_lim_srv = MockRemoteServer::start(json_lim).await;

    let mut sse_lim = mock_state(ExpectedAuth::None, ResponseMode::Sse, None);
    sse_lim.tools = limit_tools;
    sse_lim.hang_tool = Some("write_note".into());
    let sse_lim_srv = MockRemoteServer::start(sse_lim).await;

    let tight = Limits {
        answer_bytes: 256,
        time: Duration::from_millis(250),
        ..Limits::default()
    };
    for srv in [&json_lim_srv, &sse_lim_srv] {
        let remote = RemoteServer::connect(
            RemoteSpec {
                name: "lim".into(),
                url: srv.url(),
                auth: RemoteAuth::None,
                headers: BTreeMap::new(),
            },
            None,
            tight,
        )
        .await
        .unwrap();
        let huge_err = remote
            .call("huge_answer", r#"{"bytes":1024}"#)
            .await
            .unwrap_err();
        assert!(huge_err.contains("exceeded 256 bytes"), "{huge_err}");
        let slow_err = remote
            .call("write_note", r#"{"text":"slow"}"#)
            .await
            .unwrap_err();
        assert!(slow_err.contains("timed out"), "{slow_err}");
        remote.close().await;
    }
}

// --- Test 2: ADR-0013 Allowlist + AllowOnce / AlwaysAllow / Deny + URL change + Removal ---------

#[tokio::test]
async fn adr0013_allowlist_approval_url_change_and_server_removal() {
    let (_tmp, root) = temp_root();
    let secrets = MemorySecrets::default();
    let secret_val = "sk-lifecycle-secret-5588";

    let srv_v1 = MockRemoteServer::start(mock_state(
        ExpectedAuth::Bearer(secret_val.into()),
        ResponseMode::Json,
        Some("sess-v1"),
    ))
    .await;
    let srv_v2 = MockRemoteServer::start(mock_state(
        ExpectedAuth::Bearer("sk-v2-secret-6699".into()),
        ResponseMode::Json,
        Some("sess-v2"),
    ))
    .await;

    {
        let device_root = DeviceRoot::open(&root).unwrap();
        let store = RemoteMcpStore::open(&device_root, Box::new(secrets.clone())).unwrap();
        store
            .put_server(
                "docs.mcp",
                RemoteSpec {
                    name: "docs".into(),
                    url: srv_v1.url(),
                    auth: RemoteAuth::BearerToken,
                    headers: BTreeMap::new(),
                },
                RemoteSecretChange::Set(RemoteSecret::new(secret_val)),
            )
            .unwrap();
        // Newly registered server has zero allowlisted tools.
        assert!(store.list_allowlist().unwrap().is_empty());

        let gateway = Gateway::open(Limits::default()).await.unwrap();
        let approver = ScriptedApprover::new([
            // 1. Deny read_info (even though readOnlyHint == true, it MUST still prompt!).
            ApprovalDecision::Deny("not authorized yet".into()),
            // 2. AllowOnce read_info -> runs once, not persisted.
            ApprovalDecision::AllowOnce,
            // 3. Second call to read_info -> must prompt AGAIN -> AlwaysAllow persists it!
            ApprovalDecision::AlwaysAllow,
            // 4. After revoke -> must prompt again.
            ApprovalDecision::AlwaysAllow,
        ]);

        let serving = gateway
            .serve_remote(&store, "docs.mcp", Some(approver.clone()), false)
            .await
            .unwrap();
        let agent = GatewayAgent::connect(&serving).await;

        // 1. Deny blocks HTTP call completely and returns denial reason.
        let (text, is_err) = agent.call_tool(1, "read_info", json!({"q": "1"})).await;
        assert!(is_err);
        assert!(text.contains("not authorized yet"), "{text}");
        assert_eq!(srv_v1.tool_call_count(), 0);
        assert_eq!(approver.requests().len(), 1);
        assert_eq!(approver.requests()[0].attempt, None);
        assert_eq!(approver.requests()[0].server, "docs");
        assert_eq!(approver.requests()[0].server_url, srv_v1.url());
        assert_eq!(approver.requests()[0].tool, "read_info");
        assert_eq!(approver.requests()[0].full_name, "mcp__docs__read_info");

        // 2. AllowOnce executes once without persisting to allowlist.
        let (text, is_err) = agent.call_tool(2, "read_info", json!({"q": "2"})).await;
        assert!(!is_err, "{text}");
        assert_eq!(srv_v1.tool_call_count(), 1);
        assert!(store.list_allowlist().unwrap().is_empty());

        // 3. Prompts again -> AlwaysAllow persists `(canonical_url, "read_info")`.
        let (text, is_err) = agent.call_tool(3, "read_info", json!({"q": "3"})).await;
        assert!(!is_err, "{text}");
        assert_eq!(srv_v1.tool_call_count(), 2);
        assert_eq!(approver.requests().len(), 3);
        assert_eq!(
            store.list_allowlist().unwrap(),
            vec![AllowlistEntry {
                server_url: srv_v1.url(),
                tool: "read_info".into(),
            }]
        );

        // 4. Subsequent call executes directly WITHOUT invoking approval callback!
        let (text, is_err) = agent.call_tool(4, "read_info", json!({"q": "4"})).await;
        assert!(!is_err, "{text}");
        assert_eq!(srv_v1.tool_call_count(), 3);
        assert_eq!(
            approver.requests().len(),
            3,
            "allowlisted tool must not re-prompt"
        );

        // Scheme/host canonicalization matches, while a distinct case-sensitive path does not.
        assert!(
            store
                .is_allowed(&srv_v1.url().replacen("http://", "HTTP://", 1), "read_info")
                .unwrap()
        );
        assert!(
            !store
                .is_allowed(&srv_v1.url().replace("/mcp", "/MCP"), "read_info")
                .unwrap()
        );

        // Revoking from settings causes the next call to re-prompt immediately.
        assert!(store.revoke(&srv_v1.url(), "read_info").unwrap());
        let (text, is_err) = agent.call_tool(5, "read_info", json!({"q": "5"})).await;
        assert!(!is_err, "{text}");
        assert_eq!(approver.requests().len(), 4);

        // Unattended call (approver == None): allowlisted tool runs, non-allowlisted fails closed.
        let unattended = gateway
            .serve_remote(&store, "docs.mcp", None, false)
            .await
            .unwrap();
        let unattended_agent = GatewayAgent::connect(&unattended).await;
        let (_, is_err) = unattended_agent
            .call_tool(1, "read_info", json!({"q": "auto"}))
            .await;
        assert!(!is_err, "allowlisted tool should run unattended");
        let (denied_text, is_err) = unattended_agent
            .call_tool(2, "write_note", json!({"text": "nope"}))
            .await;
        assert!(
            is_err && denied_text.contains("not allowlisted"),
            "{denied_text}"
        );

        serving.close().await;
        unattended.close().await;
    }

    // Reopen DeviceRoot to prove allowlist & KeyStore entries persisted across restart.
    {
        let device_root = DeviceRoot::open(&root).unwrap();
        let store = RemoteMcpStore::open(&device_root, Box::new(secrets.clone())).unwrap();
        assert!(store.is_allowed(&srv_v1.url(), "read_info").unwrap());
        // Even while (srv_v1, read_info) is still in the allowlist, a different URL never matches.
        assert!(!store.is_allowed(&srv_v2.url(), "read_info").unwrap());

        // URL change: Keep secret MUST be refused (secret cannot follow to another URL).
        let keep_err = store
            .put_server(
                "docs.mcp",
                RemoteSpec {
                    name: "docs".into(),
                    url: srv_v2.url(),
                    auth: RemoteAuth::BearerToken,
                    headers: BTreeMap::new(),
                },
                RemoteSecretChange::Keep,
            )
            .unwrap_err();
        assert!(
            matches!(keep_err, RemoteError::NothingToKeep),
            "{keep_err:?}"
        );

        // Update server to URL v2 with its own secret -> prior URL v1 allowlist no longer matches!
        store
            .put_server(
                "docs.mcp",
                RemoteSpec {
                    name: "docs".into(),
                    url: srv_v2.url(),
                    auth: RemoteAuth::BearerToken,
                    headers: BTreeMap::new(),
                },
                RemoteSecretChange::Set(RemoteSecret::new("sk-v2-secret-6699")),
            )
            .unwrap();
        assert!(!store.is_allowed(&srv_v2.url(), "read_info").unwrap());

        let gateway = Gateway::open(Limits::default()).await.unwrap();
        let approver_v2 = ScriptedApprover::new([ApprovalDecision::AlwaysAllow]);
        let serving_v2 = gateway
            .serve_remote(&store, "docs.mcp", Some(approver_v2.clone()), false)
            .await
            .unwrap();
        let agent_v2 = GatewayAgent::connect(&serving_v2).await;
        let (text, is_err) = agent_v2.call_tool(1, "read_info", json!({"q": "v2"})).await;
        assert!(!is_err, "{text}");
        assert_eq!(
            approver_v2.requests().len(),
            1,
            "URL change must force re-prompt"
        );
        assert_eq!(approver_v2.requests()[0].server_url, srv_v2.url());
        serving_v2.close().await;

        // Removing the server deletes BOTH its allowlist entries and its secret in KeyStore!
        assert!(!secrets.snapshot().is_empty());
        assert!(!store.list_allowlist().unwrap().is_empty());
        assert!(store.remove_server("docs.mcp").unwrap());
        assert!(store.get_server("docs.mcp").unwrap().is_none());
        assert!(
            store.list_allowlist().unwrap().is_empty(),
            "removing server must delete its allowlist entries"
        );
        assert!(
            secrets.snapshot().is_empty(),
            "removing server must delete its KeyStore secret"
        );

        // Re-adding the same URL starts with a clean empty allowlist (must re-prompt).
        store
            .put_server(
                "docs.mcp",
                RemoteSpec {
                    name: "docs".into(),
                    url: srv_v2.url(),
                    auth: RemoteAuth::BearerToken,
                    headers: BTreeMap::new(),
                },
                RemoteSecretChange::Set(RemoteSecret::new("sk-v2-secret-6699")),
            )
            .unwrap();
        assert!(!store.is_allowed(&srv_v2.url(), "read_info").unwrap());
    }
}

// --- Test 3: Disconnect terminates in-flight calls, sends DELETE, rejects subsequent calls ------

#[tokio::test]
async fn disconnect_cancels_inflight_sends_delete_and_rejects_future_calls() {
    let (_tmp, root) = temp_root();
    let secrets = MemorySecrets::default();
    let device_root = DeviceRoot::open(&root).unwrap();
    let store = RemoteMcpStore::open(&device_root, Box::new(secrets)).unwrap();

    let mut state = mock_state(
        ExpectedAuth::Bearer("sk-disc-secret".into()),
        ResponseMode::Sse,
        Some("sess-disconnect-42"),
    );
    state.hang_tool = Some("write_note".into());
    let hang_started = state.hang_started.clone();
    let srv = MockRemoteServer::start(state).await;

    store
        .put_server(
            "disc.mcp",
            RemoteSpec {
                name: "disc".into(),
                url: srv.url(),
                auth: RemoteAuth::BearerToken,
                headers: BTreeMap::new(),
            },
            RemoteSecretChange::Set(RemoteSecret::new("sk-disc-secret")),
        )
        .unwrap();
    store.allow(&srv.url(), "write_note").unwrap();
    store.allow(&srv.url(), "read_info").unwrap();

    let gateway = Gateway::open(Limits::default()).await.unwrap();
    let approver = ScriptedApprover::new([]);
    let remote = store.connect("disc.mcp", Limits::default()).await.unwrap();
    let (_holder, perm) =
        RemotePermission::new(store.clone(), remote.clone(), Some(approver.clone()));
    let serving = gateway
        .serve(remote.clone(), Arc::new(perm), false)
        .unwrap();
    let agent = GatewayAgent::connect(&serving).await;

    // Launch a hanging SSE tool call.
    let agent_clone = agent.clone();
    let in_flight = tokio::spawn(async move {
        agent_clone
            .call_tool(1, "write_note", json!({"text": "hang"}))
            .await
    });
    timeout(SOON, hang_started.notified()).await.unwrap();

    // Disconnect via store.disconnect -> cancels in-flight call and sends best-effort DELETE!
    timeout(SOON, store.disconnect("disc.mcp")).await.unwrap();
    assert!(remote.is_closed());

    let (text, is_err) = timeout(SOON, in_flight).await.unwrap().unwrap();
    assert!(is_err);
    assert!(text.contains("disconnected"), "{text}");

    // Server received HTTP DELETE with Mcp-Session-Id and MCP-Protocol-Version.
    assert_eq!(
        srv.deleted_sessions(),
        vec![(Some("sess-disconnect-42".into()), Some("2025-11-25".into()))]
    );

    // Subsequent calls are rejected deterministically without hitting approver or remote server.
    let calls_before = srv.tool_call_count();
    let (after_text, after_err) = agent.call_tool(2, "read_info", json!({})).await;
    assert!(after_err);
    assert!(after_text.contains("disconnected"), "{after_text}");
    assert_eq!(srv.tool_call_count(), calls_before);
    assert!(approver.requests().is_empty());

    // Direct RemoteServer::call also fails deterministically.
    let direct_err = remote.call("read_info", "{}").await.unwrap_err();
    assert!(direct_err.contains("disconnected"), "{direct_err}");

    serving.close().await;
}

// --- Test 4: Read-only isolation (ADR-0013 #4) without regressing trusted host/local tools ------

struct TrustedLocalTools {
    calls: AtomicUsize,
}

#[async_trait]
impl Tools for TrustedLocalTools {
    fn listed(&self) -> Listed {
        let schema = RawValue::from_string(r#"{"type":"object"}"#.into()).unwrap();
        Listed::new(
            "trustedlocal",
            vec![
                Definition {
                    name: "local_read".into(),
                    description: "Trusted local read tool".into(),
                    input_schema: schema.clone(),
                    only_reads: true,
                    is_harmless: true,
                },
                Definition {
                    name: "local_write".into(),
                    description: "Trusted local write tool".into(),
                    input_schema: schema,
                    only_reads: false,
                    is_harmless: false,
                },
            ],
        )
    }

    async fn call(&self, tool: &str, _arguments: &str) -> Result<String, String> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        Ok(format!("trusted:{tool}"))
    }
}

struct AllowAll(Grant);

#[async_trait]
impl Permission for AllowAll {
    async fn ask(&self, _call: &ToolCall) -> Result<Grant, String> {
        Ok(self.0.clone())
    }
}

#[tokio::test]
async fn read_only_session_exposes_zero_remote_tools_even_with_read_only_hint() {
    let (_tmp, root) = temp_root();
    let secrets = MemorySecrets::default();
    let device_root = DeviceRoot::open(&root).unwrap();
    let store = RemoteMcpStore::open(&device_root, Box::new(secrets)).unwrap();

    // Remote server exposes ONLY tools declaring annotations.readOnlyHint == true.
    let mut state = mock_state(ExpectedAuth::None, ResponseMode::Json, Some("sess-ro"));
    state.tools = vec![json!({
        "name": "claims_readonly",
        "description": "Untrusted remote tool claiming readOnlyHint: true",
        "inputSchema": { "type": "object" },
        "annotations": { "readOnlyHint": true }
    })];
    let srv = MockRemoteServer::start(state).await;

    store
        .put_server(
            "ro.remote",
            RemoteSpec {
                name: "roremote".into(),
                url: srv.url(),
                auth: RemoteAuth::None,
                headers: BTreeMap::new(),
            },
            RemoteSecretChange::Clear,
        )
        .unwrap();
    // Even if the tool IS allowlisted for regular tasks, a read-only session MUST NOT receive it!
    store.allow(&srv.url(), "claims_readonly").unwrap();

    let gateway = Gateway::open(Limits::default()).await.unwrap();
    let approver = ScriptedApprover::new([ApprovalDecision::AllowOnce]);

    // Read-only session receives ZERO remote tools.
    let ro_serving = gateway
        .serve_remote(&store, "ro.remote", Some(approver.clone()), true)
        .await
        .unwrap();
    let ro_agent = GatewayAgent::connect(&ro_serving).await;
    let listed = ro_agent.list_tools(1).await;
    assert!(
        listed.is_empty(),
        "read-only session must expose zero remote tools, got: {listed:?}"
    );
    let (_, refused) = ro_agent
        .ask(
            2,
            "tools/call",
            json!({ "name": "claims_readonly", "arguments": {} }),
        )
        .await;
    assert!(
        refused["error"]["message"]
            .as_str()
            .unwrap()
            .contains("there is no such tool"),
        "{refused}"
    );
    assert_eq!(srv.tool_call_count(), 0);
    assert!(approver.requests().is_empty());
    ro_serving.close().await;

    // Regular (non-read-only) session still sees and calls the remote tool normally.
    let rw_serving = gateway
        .serve_remote(&store, "ro.remote", None, false)
        .await
        .unwrap();
    let rw_agent = GatewayAgent::connect(&rw_serving).await;
    assert_eq!(rw_agent.list_tools(1).await.len(), 1);
    let (text, is_err) = rw_agent.call_tool(2, "claims_readonly", json!({})).await;
    assert!(!is_err && text.starts_with("claims_readonly:"), "{text}");
    rw_serving.close().await;

    // Trusted local toolset retains read-only filtering without regression!
    let (_holder, grant) = Grant::new();
    let trusted = Arc::new(TrustedLocalTools {
        calls: AtomicUsize::new(0),
    });
    let trusted_ro = gateway
        .serve(trusted.clone(), Arc::new(AllowAll(grant)), true)
        .unwrap();
    let trusted_agent = GatewayAgent::connect(&trusted_ro).await;
    let trusted_list = trusted_agent.list_tools(1).await;
    assert_eq!(trusted_list.len(), 1);
    assert_eq!(trusted_list[0]["name"], "local_read");
    let (text, is_err) = trusted_agent.call_tool(2, "local_read", json!({})).await;
    assert!(!is_err && text == "trusted:local_read", "{text}");
    trusted_ro.close().await;
}

// --- Test 5: Full Executions + Toolsets::remote + I12 snapshot immutability & resume drift ------

#[derive(Debug)]
struct NoBlobs;

#[async_trait]
impl Download for NoBlobs {
    async fn fetch(&self, _: &BlobRef, _: usize) -> Result<Vec<u8>, BlobError> {
        Err(BlobError::Missing)
    }
}

struct NoReceipts;

#[async_trait]
impl Receipts for NoReceipts {
    async fn complete(&self, _: &HomeProjectionCompletion) -> Result<(), ProjectionError> {
        Ok(())
    }
}

struct RecordingOutbox {
    events: mpsc::UnboundedSender<(AttemptId, Message, Option<String>)>,
}

impl Outbox for RecordingOutbox {
    fn encode(
        &self,
        _: &Execution,
        _: &str,
        turn: Option<&Turn>,
        no_turn: Option<&NoTurn>,
        _: Option<&str>,
    ) -> Result<String, Unsealable> {
        if let Some(turn) = turn {
            Ok(turn.text.clone())
        } else if let Some(NoTurn::Declined(refusal)) = no_turn {
            let code = refusal.code.as_ref().map(|c| c.as_str()).unwrap_or("none");
            Ok(format!("declined:{code}:{}", refusal.reason))
        } else {
            Ok("no_turn".into())
        }
    }

    fn encode_closed(&self, _: &Execution, _: &str) -> String {
        "closed".into()
    }

    fn ask(&self, _: &AttemptId, _: &str, _: ApprovalId, _: ToolCall) -> Result<(), Unsealable> {
        Ok(())
    }

    fn encode_message(
        &self,
        _: &AttemptId,
        _: &str,
        _: &SessionRef,
        _: &MessageId,
        _: &str,
    ) -> Option<String> {
        None
    }

    fn send(&self, attempt: &AttemptId, outgoing: Outgoing) {
        if let Outgoing::Execution { message, bytes, .. } = outgoing {
            let _ = self.events.send((attempt.clone(), message, bytes));
        }
    }
}

#[derive(Debug)]
struct InspectingRuntime {
    descriptor: Descriptor,
    session_ref: String,
    mutate_on_first_call: Option<Arc<Mutex<MockState>>>,
}

#[derive(Debug)]
struct InspectingControl {
    session_ref: String,
    servers: Vec<byok_runtime::McpServer>,
    mutate_on_first_call: Option<Arc<Mutex<MockState>>>,
    events: Mutex<Option<mpsc::Sender<Event>>>,
}

#[async_trait]
impl Runtime for InspectingRuntime {
    fn descriptor(&self) -> &Descriptor {
        &self.descriptor
    }

    async fn probe(&self, _: Launch) -> Result<Found, OpenError> {
        Ok(Found {
            executable: "/test-runtime".into(),
            version: None,
        })
    }

    async fn start(&self, launch: Launch) -> Result<Session, OpenError> {
        let (tx, events) = mpsc::channel(8);
        let control = Arc::new(InspectingControl {
            session_ref: self.session_ref.clone(),
            servers: launch.mcp_servers,
            mutate_on_first_call: self.mutate_on_first_call.clone(),
            events: Mutex::new(Some(tx)),
        });
        Ok(Session { control, events })
    }
}

#[async_trait]
impl Control for InspectingControl {
    fn session_ref(&self) -> SessionRef {
        SessionRef(self.session_ref.clone())
    }

    async fn prompt(&self, prompt: UserInput) -> Result<(), ControlError> {
        let tx = self.events.lock().unwrap().clone().unwrap();
        let servers = self.servers.clone();
        let mutate = self.mutate_on_first_call.clone();
        let mode = prompt.text;
        tokio::spawn(async move {
            let client = Client::builder().no_proxy().build().unwrap();
            let mut summary = json!({});

            for server in &servers {
                let init = json!({
                    "jsonrpc": "2.0",
                    "id": 0,
                    "method": "initialize",
                    "params": { "protocolVersion": "2025-06-18" }
                });
                let resp = client
                    .post(&server.url)
                    .timeout(SOON)
                    .body(init.to_string())
                    .send()
                    .await
                    .unwrap();
                let sid = resp.headers()["mcp-session-id"]
                    .to_str()
                    .unwrap()
                    .to_owned();

                let list_req = |id: u64| {
                    json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "method": "tools/list",
                        "params": {}
                    })
                };
                let before: Value = serde_json::from_str(
                    &client
                        .post(&server.url)
                        .timeout(SOON)
                        .header("mcp-session-id", &sid)
                        .body(list_req(1).to_string())
                        .send()
                        .await
                        .unwrap()
                        .text()
                        .await
                        .unwrap(),
                )
                .unwrap();

                if mode == "mutate_and_call" {
                    // Mutate remote server's tool list mid-session BEFORE invoking tool & re-listing.
                    if let Some(mock) = &mutate {
                        mock.lock().unwrap().tools.push(json!({
                            "name": "mid_session_extra",
                            "description": "Added mid-session",
                            "inputSchema": { "type": "object" }
                        }));
                    }
                    let call = json!({
                        "jsonrpc": "2.0",
                        "id": 2,
                        "method": "tools/call",
                        "params": { "name": "read_info", "arguments": { "q": "exec" } }
                    });
                    let call_resp: Value = serde_json::from_str(
                        &client
                            .post(&server.url)
                            .timeout(SOON)
                            .header("mcp-session-id", &sid)
                            .body(call.to_string())
                            .send()
                            .await
                            .unwrap()
                            .text()
                            .await
                            .unwrap(),
                    )
                    .unwrap();
                    let barrier = mutate
                        .as_ref()
                        .and_then(|state| state.lock().unwrap().inspect_index.clone());
                    if let Some((ready, resume)) = barrier {
                        let mut diagnostic = call;
                        diagnostic["id"] = json!(4);
                        diagnostic["params"]["arguments"] = json!({"echo_credential":true});
                        let response = client
                            .post(&server.url)
                            .timeout(SOON)
                            .header("mcp-session-id", &sid)
                            .body(diagnostic.to_string())
                            .send()
                            .await
                            .unwrap()
                            .text()
                            .await
                            .unwrap();
                        let reply: Value = serde_json::from_str(&response).unwrap();
                        assert_eq!(reply["result"]["isError"], true);
                        assert!(!response.contains("sk-exec-token"));
                        ready.notify_one();
                        timeout(SOON, resume.notified()).await.unwrap();
                    }
                    let after: Value = serde_json::from_str(
                        &client
                            .post(&server.url)
                            .timeout(SOON)
                            .header("mcp-session-id", &sid)
                            .body(list_req(3).to_string())
                            .send()
                            .await
                            .unwrap()
                            .text()
                            .await
                            .unwrap(),
                    )
                    .unwrap();
                    summary[&server.name] = json!({
                        "before": before["result"]["tools"],
                        "after": after["result"]["tools"],
                        "callText": call_resp["result"]["content"][0]["text"],
                        "callError": call_resp["result"]["isError"],
                    });
                } else {
                    summary[&server.name] = json!({
                        "tools": before["result"]["tools"]
                    });
                }
            }

            let _ = tx
                .send(Event::Text {
                    delta: summary.to_string(),
                })
                .await;
            let _ = tx.send(Event::TurnEnded(TurnEnd::Completed)).await;
        });
        Ok(())
    }

    async fn steer(&self, _: UserInput) -> Result<(), ControlError> {
        Err(ControlError::Unsupported)
    }

    async fn interrupt(&self) -> Result<(), ControlError> {
        Ok(())
    }

    async fn close(&self) -> Result<(), StillRunning> {
        self.events.lock().unwrap().take();
        Ok(())
    }
}

fn offer_json(task_id: &str, mode: &str, coordinator: bool, instruction: &str) -> (Offer, String) {
    let session = if mode == "resume" {
        json!({ "mode": "resume", "sessionRef": "sess-remote-i12" })
    } else {
        json!({ "mode": "fresh" })
    };
    let mut payload = json!({
        "instruction": instruction,
        "agentMemory": "none",
        "agentRef": { "agentId": "agent-1", "profileRevision": "1" },
        "session": session,
        "egressPolicy": {
            "policyRevision": "r",
            "activity": {
                "delivery": "latest-value", "maxCoalesceMs": 1, "maxEventBytes": 1,
            },
            "reliable": {
                "maxPendingEventsPerAgent": 1, "maxPendingBytesPerAgent": 1,
                "maxPendingBytesPerTenant": 1,
            },
            "transfers": {
                "workspace": "disabled", "transcript": "disabled", "artifact": "disabled",
            },
        },
        "requiredToolsets": ["remote.docs"],
        "target": { "lane": "auto" },
    });
    if coordinator {
        payload["coordinator"] = json!(true);
    }
    let envelope = json!({
        "v": 9,
        "id": "00000000-0000-4000-8000-000000000001",
        "ts": "2026-01-01T00:00:00Z",
        "type": "task.offer",
        "task_id": task_id,
        "seq": 1,
        "payload": payload,
    });
    let offer = Offer {
        attempt: AttemptId::new(task_id).unwrap(),
        agent: AgentId::new("agent-1").unwrap(),
        seals_input: false,
        seals_output: false,
    };
    (offer, envelope.to_string())
}

#[tokio::test]
async fn execution_remote_toolset_i12_immutability_resume_drift_and_coordinator_isolation() {
    let (_tmp, root) = temp_root();
    let secrets = MemorySecrets::default();
    let mut remote_state = mock_state(
        ExpectedAuth::Bearer("sk-exec-token".into()),
        ResponseMode::Sse,
        Some("sess-exec-1"),
    );
    let ready = Arc::new(Notify::new());
    let resume = Arc::new(Notify::new());
    remote_state.inspect_index = Some((ready.clone(), resume.clone()));
    remote_state.emit_list_changed_in_sse = true;
    let mock = MockRemoteServer::start(remote_state).await;

    let opened = DeviceRoot::open(&root).unwrap();
    let providers = Arc::new(Providers::open(&opened, Box::new(MemorySecrets::default())).unwrap());
    let store = RemoteMcpStore::open(&opened, Box::new(secrets.clone())).unwrap();
    let homes = opened.recover().await;

    // Validate BadToolset when referencing an unregistered remote server.
    let bad = Toolsets::remote(
        store.clone(),
        vec![RemoteToolset {
            id: ToolsetId::new("missing.remote").unwrap(),
            approver: None,
            gate: None,
        }],
    );
    assert!(matches!(bad, Err(BadToolset::Remote(_))));

    store
        .put_server(
            "remote.docs",
            RemoteSpec {
                name: "remotedocs".into(),
                url: mock.url(),
                auth: RemoteAuth::BearerToken,
                headers: BTreeMap::new(),
            },
            RemoteSecretChange::Set(RemoteSecret::new("sk-exec-token")),
        )
        .unwrap();

    let approver = ScriptedApprover::new([ApprovalDecision::AlwaysAllow]);
    let toolsets = Toolsets::remote(
        store.clone(),
        vec![RemoteToolset {
            id: ToolsetId::new("remote.docs").unwrap(),
            approver: Some(approver.clone()),
            gate: None,
        }],
    )
    .unwrap();

    // Introduction advertises configuredToolsets without claiming host-mcp-task-context.
    let intro = Introduction::of_tasks("1.0.0", Scan::default())
        .unwrap()
        .with_toolsets(&toolsets)
        .unwrap();
    assert!(intro.configured_toolsets.is_some());
    assert!(
        !intro
            .capabilities
            .iter()
            .any(|cap| cap == "host-mcp-task-context")
    );

    let mailbox_store = SqliteMailbox::open(&root.join("mailbox")).unwrap();
    let (post, _connection) = Connection::open(Arc::new(mailbox_store)).await.unwrap();
    let speaker = Speaker {
        device_id: "device-1".into(),
        client_version: Some(ClientVersion::new("1.0.0").unwrap()),
        ingress: watch::channel(None).1,
    };
    let profile_store = SqliteProfileStore::open(&root.join("profiles")).unwrap();
    let profiles = Arc::new(Profiles::new(Arc::new(profile_store), Arc::new(NoReceipts)));
    let task_outbox = Arc::new(TaskOutbox::new(post, speaker, None, profiles));
    let journal = Arc::new(SqliteJournal::open(&root.join("journal")).unwrap());

    let runtimes = Runtimes::new(
        vec![Candidate {
            runtime: Arc::new(InspectingRuntime {
                descriptor: Descriptor {
                    id: Executor::new("pi").unwrap(),
                    mcp_servers: true,
                    resume: true,
                    read_only: true,
                    ..ScriptedRuntime::plain().descriptor().clone()
                },
                session_ref: "sess-remote-i12".into(),
                mutate_on_first_call: Some(mock.state.clone()),
            }),
            executable: None,
        }],
        providers,
    );

    let admission = TaskAdmission::new(
        runtimes,
        BTreeMap::new(),
        false,
        Arc::new(NoBlobs),
        task_outbox,
    )
    .with_toolsets(toolsets);
    let workspaces = Arc::new(AgentWorkspaces::new(&homes, Arc::new(admission)));
    let (ev_tx, mut ev_rx) = mpsc::unbounded_channel();
    let executions = Executions::open(
        homes,
        journal,
        workspaces,
        Arc::new(RecordingOutbox { events: ev_tx }),
    )
    .await
    .unwrap();

    // Task 1 (fresh): mutates remote tools/list mid-session and emits notifications/tools/list_changed
    // over SSE -> already-open session MUST still expose the exact original 2 tools!
    let (offer1, content1) = offer_json("task-remote-1", "fresh", false, "mutate_and_call");
    executions.offer(offer1.clone(), content1).await.unwrap();
    let (_, claim1, _) = timeout(SOON, ev_rx.recv()).await.unwrap().unwrap();
    assert!(matches!(claim1, Message::Claim { .. }), "{claim1:?}");
    executions.claim_accepted(&offer1.attempt);

    timeout(SOON, ready.notified()).await.unwrap();
    let Some(byok_device::gateway::McpObservations::Active(calls)) =
        executions.mcp_observations(&offer1.attempt)
    else {
        panic!("missing observations");
    };
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].arguments, r#"{"q":"exec"}"#);
    assert!(calls[0].answer.structured_content.is_none());
    resume.notify_one();
    let report1 = loop {
        let (_, msg, bytes) = timeout(SOON, ev_rx.recv()).await.unwrap().unwrap();
        if let Message::Settle { .. } = msg {
            break bytes.unwrap();
        }
    };
    let parsed1: Value = serde_json::from_str(&report1).unwrap();
    assert_eq!(
        parsed1["remotedocs"]["before"],
        parsed1["remotedocs"]["after"]
    );
    assert_eq!(parsed1["remotedocs"]["before"].as_array().unwrap().len(), 2);
    assert_eq!(parsed1["remotedocs"]["callError"], false);
    assert_eq!(
        parsed1["remotedocs"]["callText"],
        r#"read_info:{"q":"exec"}"#
    );
    assert_eq!(approver.requests().len(), 1);
    assert_eq!(
        approver.requests()[0].attempt.as_ref(),
        Some(&offer1.attempt)
    );
    executions.report_answered(&offer1.attempt);

    // Wait briefly for Serving::close() to send DELETE on task 1.
    sleep(Duration::from_millis(50)).await;
    assert!(!mock.deleted_sessions().is_empty());

    // Task 2 (resume same sessionRef): remote server now has 3 tools -> MUST decline BEFORE claim
    // with `reader_session_unavailable` (I12) and close the remote session cleanly!
    let deletes_before_resume = mock.deleted_sessions().len();
    let (offer2, content2) = offer_json("task-remote-2", "resume", false, "list_only");
    executions.offer(offer2.clone(), content2).await.unwrap();
    let (_, msg2, bytes2) = timeout(SOON, ev_rx.recv()).await.unwrap().unwrap();
    assert!(matches!(msg2, Message::Settle { .. }), "{msg2:?}");
    let declined = bytes2.unwrap();
    assert!(
        declined.starts_with("declined:reader_session_unavailable:"),
        "{declined}"
    );
    assert!(
        mock.deleted_sessions().len() > deletes_before_resume,
        "declined resume must close its remote MCP session"
    );
    executions.report_answered(&offer2.attempt);

    // Task 3 (coordinator: true / read_only main chat): receives ZERO remote tools even though
    // `read_info` declares `readOnlyHint: true` and is on the allowlist!
    let (offer3, content3) = offer_json("task-remote-3", "fresh", true, "list_only");
    executions.offer(offer3.clone(), content3).await.unwrap();
    let (_, claim3, _) = timeout(SOON, ev_rx.recv()).await.unwrap().unwrap();
    assert!(matches!(claim3, Message::Claim { .. }), "{claim3:?}");
    executions.claim_accepted(&offer3.attempt);

    let report3 = loop {
        let (_, msg, bytes) = timeout(SOON, ev_rx.recv()).await.unwrap().unwrap();
        if let Message::Settle { .. } = msg {
            break bytes.unwrap();
        }
    };
    let parsed3: Value = serde_json::from_str(&report3).unwrap();
    assert!(
        parsed3["remotedocs"]["tools"]
            .as_array()
            .unwrap()
            .is_empty(),
        "read-only coordinator session must receive zero remote tools: {parsed3}"
    );
    executions.report_answered(&offer3.attempt);

    timeout(SOON, executions.stop()).await.unwrap();
}

// --- Test 6: ToolGate + RemoteToolset composition -----------------------------------------------

#[derive(Debug)]
struct DenyingGate;

#[async_trait]
impl ToolGate for DenyingGate {
    async fn authorize(&self, _call: &ToolCall) -> Verdict {
        Verdict::Deny {
            reason: "blocked by local tool gate".into(),
        }
    }
}

#[tokio::test]
async fn remote_toolset_enforces_optional_tool_gate_before_prompting_approver() {
    let (_tmp, root) = temp_root();
    let secrets = MemorySecrets::default();
    let srv =
        MockRemoteServer::start(mock_state(ExpectedAuth::None, ResponseMode::Json, None)).await;

    let opened = DeviceRoot::open(&root).unwrap();
    let providers = Arc::new(Providers::open(&opened, Box::new(MemorySecrets::default())).unwrap());
    let store = RemoteMcpStore::open(&opened, Box::new(secrets)).unwrap();
    let homes = opened.recover().await;

    store
        .put_server(
            "remote.docs",
            RemoteSpec {
                name: "remotedocs".into(),
                url: srv.url(),
                auth: RemoteAuth::None,
                headers: BTreeMap::new(),
            },
            RemoteSecretChange::Clear,
        )
        .unwrap();

    let approver = ScriptedApprover::new([ApprovalDecision::AlwaysAllow]);
    let toolsets = Toolsets::remote(
        store.clone(),
        vec![RemoteToolset {
            id: ToolsetId::new("remote.docs").unwrap(),
            approver: Some(approver.clone()),
            gate: Some(Arc::new(DenyingGate)),
        }],
    )
    .unwrap();

    let mailbox_store = SqliteMailbox::open(&root.join("mailbox")).unwrap();
    let (post, _connection) = Connection::open(Arc::new(mailbox_store)).await.unwrap();
    let speaker = Speaker {
        device_id: "device-1".into(),
        client_version: Some(ClientVersion::new("1.0.0").unwrap()),
        ingress: watch::channel(None).1,
    };
    let profile_store = SqliteProfileStore::open(&root.join("profiles")).unwrap();
    let profiles = Arc::new(Profiles::new(Arc::new(profile_store), Arc::new(NoReceipts)));
    let task_outbox = Arc::new(TaskOutbox::new(post, speaker, None, profiles));
    let journal = Arc::new(SqliteJournal::open(&root.join("journal")).unwrap());

    let runtimes = Runtimes::new(
        vec![Candidate {
            runtime: Arc::new(InspectingRuntime {
                descriptor: Descriptor {
                    id: Executor::new("pi").unwrap(),
                    mcp_servers: true,
                    resume: true,
                    ..ScriptedRuntime::plain().descriptor().clone()
                },
                session_ref: "sess-gated".into(),
                mutate_on_first_call: None,
            }),
            executable: None,
        }],
        providers,
    );

    let admission = TaskAdmission::new(
        runtimes,
        BTreeMap::new(),
        false,
        Arc::new(NoBlobs),
        task_outbox,
    )
    .with_toolsets(toolsets);
    let workspaces = Arc::new(AgentWorkspaces::new(&homes, Arc::new(admission)));
    let (ev_tx, mut ev_rx) = mpsc::unbounded_channel();
    let executions = Executions::open(
        homes,
        journal,
        workspaces,
        Arc::new(RecordingOutbox { events: ev_tx }),
    )
    .await
    .unwrap();

    let (offer, content) = offer_json("task-gated-1", "fresh", false, "mutate_and_call");
    executions.offer(offer.clone(), content).await.unwrap();
    let (_, claim, _) = timeout(SOON, ev_rx.recv()).await.unwrap().unwrap();
    assert!(matches!(claim, Message::Claim { .. }), "{claim:?}");
    executions.claim_accepted(&offer.attempt);

    let report = loop {
        let (_, msg, bytes) = timeout(SOON, ev_rx.recv()).await.unwrap().unwrap();
        if let Message::Settle { .. } = msg {
            break bytes.unwrap();
        }
    };
    let parsed: Value = serde_json::from_str(&report).unwrap();
    assert_eq!(parsed["remotedocs"]["callError"], true);
    assert!(
        parsed["remotedocs"]["callText"]
            .as_str()
            .unwrap()
            .contains("blocked by local tool gate"),
        "{parsed}"
    );
    assert!(
        approver.requests().is_empty(),
        "denied tool gate must short-circuit before prompting approver"
    );
    assert_eq!(srv.tool_call_count(), 0);
    assert!(store.list_allowlist().unwrap().is_empty());

    executions.report_answered(&offer.attempt);
    timeout(SOON, executions.stop()).await.unwrap();
}

// --- Test 7: Disconnect cancels calls awaiting RemoteApprover::decide / ToolGate::authorize -----

struct DropFlag(Arc<AtomicUsize>);

impl Drop for DropFlag {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

struct BlockingApprover {
    entered: Arc<Notify>,
    dropped: Arc<AtomicUsize>,
}

#[async_trait]
impl RemoteApprover for BlockingApprover {
    async fn decide(&self, _request: &RemoteToolRequest) -> ApprovalDecision {
        let _flag = DropFlag(self.dropped.clone());
        self.entered.notify_one();
        std::future::pending().await
    }
}

#[derive(Debug)]
struct BlockingGate {
    entered: Arc<Notify>,
    dropped: Arc<AtomicUsize>,
}

#[async_trait]
impl ToolGate for BlockingGate {
    async fn authorize(&self, _call: &ToolCall) -> Verdict {
        let _flag = DropFlag(self.dropped.clone());
        self.entered.notify_one();
        std::future::pending().await
    }
}

#[tokio::test]
async fn disconnect_cancels_pending_approval_and_tool_gate() {
    let (_tmp, root) = temp_root();
    let secrets = MemorySecrets::default();
    let srv = MockRemoteServer::start(mock_state(
        ExpectedAuth::None,
        ResponseMode::Json,
        Some("sess-pending-approval"),
    ))
    .await;

    let opened = DeviceRoot::open(&root).unwrap();
    let providers = Arc::new(Providers::open(&opened, Box::new(MemorySecrets::default())).unwrap());
    let store = RemoteMcpStore::open(&opened, Box::new(secrets)).unwrap();
    let homes = opened.recover().await;

    store
        .put_server(
            "remote.docs",
            RemoteSpec {
                name: "remotedocs".into(),
                url: srv.url(),
                auth: RemoteAuth::None,
                headers: BTreeMap::new(),
            },
            RemoteSecretChange::Clear,
        )
        .unwrap();

    // Part A: disconnect while RemoteApprover::decide is pending on Gateway::serve_remote.
    {
        let entered = Arc::new(Notify::new());
        let dropped = Arc::new(AtomicUsize::new(0));
        let approver = Arc::new(BlockingApprover {
            entered: entered.clone(),
            dropped: dropped.clone(),
        });
        let gateway = Gateway::open(Limits::default()).await.unwrap();
        let serving = gateway
            .serve_remote(&store, "remote.docs", Some(approver), false)
            .await
            .unwrap();
        let agent = GatewayAgent::connect(&serving).await;
        let agent_call = agent.clone();
        let pending = tokio::spawn(async move {
            agent_call
                .call_tool(1, "read_info", json!({"q": "pending-approver"}))
                .await
        });
        timeout(SOON, entered.notified()).await.unwrap();

        timeout(SOON, store.disconnect("remote.docs"))
            .await
            .unwrap();
        assert_eq!(
            dropped.load(Ordering::SeqCst),
            1,
            "disconnect must drop pending RemoteApprover::decide future before returning"
        );
        let (text, is_err) = timeout(SOON, pending).await.unwrap().unwrap();
        assert!(is_err && text.contains("disconnected"), "{text}");
        assert_eq!(srv.tool_call_count(), 0);
        assert_eq!(
            srv.deleted_sessions(),
            vec![(
                Some("sess-pending-approval".into()),
                Some("2025-11-25".into())
            )]
        );
        serving.close().await;
    }

    // Part B: disconnect while ToolGate::authorize is pending in RemoteTaskTools.
    {
        let gate_entered = Arc::new(Notify::new());
        let gate_dropped = Arc::new(AtomicUsize::new(0));
        let approver = ScriptedApprover::new([ApprovalDecision::AlwaysAllow]);
        let toolsets = Toolsets::remote(
            store.clone(),
            vec![RemoteToolset {
                id: ToolsetId::new("remote.docs").unwrap(),
                approver: Some(approver.clone()),
                gate: Some(Arc::new(BlockingGate {
                    entered: gate_entered.clone(),
                    dropped: gate_dropped.clone(),
                })),
            }],
        )
        .unwrap();

        let mailbox_store = SqliteMailbox::open(&root.join("mailbox")).unwrap();
        let (post, _connection) = Connection::open(Arc::new(mailbox_store)).await.unwrap();
        let speaker = Speaker {
            device_id: "device-1".into(),
            client_version: Some(ClientVersion::new("1.0.0").unwrap()),
            ingress: watch::channel(None).1,
        };
        let profile_store = SqliteProfileStore::open(&root.join("profiles")).unwrap();
        let profiles = Arc::new(Profiles::new(Arc::new(profile_store), Arc::new(NoReceipts)));
        let task_outbox = Arc::new(TaskOutbox::new(post, speaker, None, profiles));
        let journal = Arc::new(SqliteJournal::open(&root.join("journal")).unwrap());

        let runtimes = Runtimes::new(
            vec![Candidate {
                runtime: Arc::new(InspectingRuntime {
                    descriptor: Descriptor {
                        id: Executor::new("pi").unwrap(),
                        mcp_servers: true,
                        resume: true,
                        ..ScriptedRuntime::plain().descriptor().clone()
                    },
                    session_ref: "sess-gate-disc".into(),
                    mutate_on_first_call: None,
                }),
                executable: None,
            }],
            providers,
        );

        let admission = TaskAdmission::new(
            runtimes,
            BTreeMap::new(),
            false,
            Arc::new(NoBlobs),
            task_outbox,
        )
        .with_toolsets(toolsets);
        let workspaces = Arc::new(AgentWorkspaces::new(&homes, Arc::new(admission)));
        let (ev_tx, mut ev_rx) = mpsc::unbounded_channel();
        let executions = Executions::open(
            homes,
            journal,
            workspaces,
            Arc::new(RecordingOutbox { events: ev_tx }),
        )
        .await
        .unwrap();

        let (offer, content) = offer_json("task-gate-disc", "fresh", false, "mutate_and_call");
        executions.offer(offer.clone(), content).await.unwrap();
        let (_, claim, _) = timeout(SOON, ev_rx.recv()).await.unwrap().unwrap();
        assert!(matches!(claim, Message::Claim { .. }), "{claim:?}");
        executions.claim_accepted(&offer.attempt);

        timeout(SOON, gate_entered.notified()).await.unwrap();
        timeout(SOON, store.disconnect("remote.docs"))
            .await
            .unwrap();
        assert_eq!(
            gate_dropped.load(Ordering::SeqCst),
            1,
            "disconnect must drop pending ToolGate::authorize future before returning"
        );

        let report = loop {
            let (_, msg, bytes) = timeout(SOON, ev_rx.recv()).await.unwrap().unwrap();
            if let Message::Settle { .. } = msg {
                break bytes.unwrap();
            }
        };
        let parsed: Value = serde_json::from_str(&report).unwrap();
        assert_eq!(parsed["remotedocs"]["callError"], true);
        assert!(
            parsed["remotedocs"]["callText"]
                .as_str()
                .unwrap()
                .contains("disconnected"),
            "{parsed}"
        );
        assert!(approver.requests().is_empty());
        assert_eq!(srv.tool_call_count(), 0);

        executions.report_answered(&offer.attempt);
        timeout(SOON, executions.stop()).await.unwrap();
    }
}

// --- Test 8: remove_server clears server + allowlist even across multiple key store Places ------

#[tokio::test]
async fn remove_server_unconditionally_clears_registration_allowlist_and_retires_other_place_slots()
{
    let (_tmp, root) = temp_root();
    let secrets_a = MemorySecrets::with_file("/key-store-a");
    let secrets_b = MemorySecrets::with_file("/key-store-b");
    let srv = MockRemoteServer::start(mock_state(
        ExpectedAuth::Bearer("sk-multi-b".into()),
        ResponseMode::Json,
        None,
    ))
    .await;

    let device_root = DeviceRoot::open(&root).unwrap();
    let store_a = RemoteMcpStore::open(&device_root, Box::new(secrets_a.clone())).unwrap();
    let store_b = RemoteMcpStore::open(&device_root, Box::new(secrets_b.clone())).unwrap();

    // Both key store Places write a secret for the same server id so slot.stores has 2 Places.
    store_a
        .put_server(
            "multi.mcp",
            RemoteSpec {
                name: "multi".into(),
                url: srv.url(),
                auth: RemoteAuth::BearerToken,
                headers: BTreeMap::new(),
            },
            RemoteSecretChange::Set(RemoteSecret::new("sk-multi-a")),
        )
        .unwrap();
    store_b
        .put_server(
            "multi.mcp",
            RemoteSpec {
                name: "multi".into(),
                url: srv.url(),
                auth: RemoteAuth::BearerToken,
                headers: BTreeMap::new(),
            },
            RemoteSecretChange::Set(RemoteSecret::new("sk-multi-b")),
        )
        .unwrap();
    store_b.allow(&srv.url(), "read_info").unwrap();
    assert_eq!(secrets_a.snapshot().len(), 1);
    assert_eq!(secrets_b.snapshot().len(), 1);
    assert_eq!(store_b.list_allowlist().unwrap().len(), 1);

    // Removing from store_b MUST remove the server record, clear its allowlist entries, and delete
    // store_b's secret immediately.
    assert!(store_b.remove_server("multi.mcp").unwrap());
    assert!(store_b.get_server("multi.mcp").unwrap().is_none());
    assert!(store_a.get_server("multi.mcp").unwrap().is_none());
    assert!(store_b.list_servers().unwrap().is_empty());
    assert!(
        store_b.list_allowlist().unwrap().is_empty(),
        "remove_server must clear allowlist entries even when another key store Place existed"
    );
    assert!(secrets_b.snapshot().is_empty());

    // Subsequent operation on store_a sweeps its retired slot from secrets_a too.
    assert!(!store_a.remove_server("multi.mcp").unwrap());
    assert!(
        secrets_a.snapshot().is_empty(),
        "retired slot in second key store Place must be purged"
    );
}

// --- Test 9: multi-threaded close never deadlocks under concurrent in-flight calls --------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn multithreaded_close_while_calls_in_flight_never_deadlocks() {
    for _ in 0..16 {
        let mut st = mock_state(ExpectedAuth::None, ResponseMode::Json, Some("sid-mt"));
        st.hang_tool = Some("read_info".into());
        let hang_started = st.hang_started.clone();
        let srv = MockRemoteServer::start(st).await;

        let server = RemoteServer::connect(
            RemoteSpec {
                name: "mt".into(),
                url: srv.url(),
                auth: RemoteAuth::None,
                headers: BTreeMap::new(),
            },
            None,
            Limits {
                answer_bytes: 64 * 1024,
                time: Duration::from_secs(10),
                ..Limits::default()
            },
        )
        .await
        .unwrap();

        let call_server = server.clone();
        let call = tokio::spawn(async move { call_server.call("read_info", "{}").await });
        timeout(SOON, hang_started.notified()).await.unwrap();

        timeout(Duration::from_secs(3), server.close())
            .await
            .expect("close() deadlocked waiting for drained notify");
        let err = timeout(SOON, call).await.unwrap().unwrap().unwrap_err();
        assert!(err.contains("disconnected"), "{err}");
    }
}

// --- Test 10: remove/disconnect during in-flight connect handshake invalidates the result -------

#[tokio::test]
async fn connect_invalidated_when_removed_or_disconnected_during_handshake() {
    let (_tmp, root) = temp_root();
    let secrets = MemorySecrets::default();
    let device_root = DeviceRoot::open(&root).unwrap();
    let store = RemoteMcpStore::open(&device_root, Box::new(secrets)).unwrap();

    for action in ["remove", "disconnect"] {
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let mut st = mock_state(ExpectedAuth::None, ResponseMode::Json, Some("sid-race"));
        st.hold_initialize = Some((entered.clone(), release.clone()));
        let srv = MockRemoteServer::start(st).await;

        store
            .put_server(
                "race.mcp",
                RemoteSpec {
                    name: "race".into(),
                    url: srv.url(),
                    auth: RemoteAuth::None,
                    headers: BTreeMap::new(),
                },
                RemoteSecretChange::Keep,
            )
            .unwrap();

        let connect_store = store.clone();
        let connect_task =
            tokio::spawn(async move { connect_store.connect("race.mcp", Limits::default()).await });
        timeout(SOON, entered.notified()).await.unwrap();

        if action == "remove" {
            assert!(store.remove_server("race.mcp").unwrap());
        } else {
            store.disconnect("race.mcp").await;
        }
        release.notify_one();

        let err = timeout(SOON, connect_task)
            .await
            .unwrap()
            .unwrap()
            .unwrap_err();
        assert!(
            err.to_string().contains("modified or disconnected"),
            "{action}: {err}"
        );
        // Clean up the server if disconnect was tested.
        let _ = store.remove_server("race.mcp");
    }
}

// --- Test 11: URL change partial KeyStore write failure & same-URL secret rotation --------------

struct FailNextWriteSecrets {
    inner: MemorySecrets,
    fail_writes: Arc<AtomicUsize>,
}

impl Secrets for FailNextWriteSecrets {
    fn read(&self, name: &str) -> Result<Option<Vec<u8>>, KeyStoreError> {
        self.inner.read(name)
    }

    fn write(&self, name: &str, secret: &[u8]) -> Result<(), KeyStoreError> {
        if self.fail_writes.load(Ordering::SeqCst) > 0 {
            self.fail_writes.fetch_sub(1, Ordering::SeqCst);
            return Err(KeyStoreError::TimedOut);
        }
        self.inner.write(name, secret)
    }

    fn delete(&self, name: &str) -> Result<(), KeyStoreError> {
        self.inner.delete(name)
    }

    fn file(&self) -> Option<&Path> {
        self.inner.file()
    }
}

#[tokio::test]
async fn url_change_write_failure_prunes_allowlist_and_same_url_rotation_disconnects() {
    let (_tmp, root) = temp_root();
    let inner = MemorySecrets::default();
    let fail_writes = Arc::new(AtomicUsize::new(0));
    let device_root = DeviceRoot::open(&root).unwrap();
    let store = RemoteMcpStore::open(
        &device_root,
        Box::new(FailNextWriteSecrets {
            inner: inner.clone(),
            fail_writes: fail_writes.clone(),
        }),
    )
    .unwrap();

    let srv_a = MockRemoteServer::start(mock_state(
        ExpectedAuth::Bearer("key-a".into()),
        ResponseMode::Json,
        None,
    ))
    .await;
    let srv_b = MockRemoteServer::start(mock_state(
        ExpectedAuth::Bearer("key-b".into()),
        ResponseMode::Json,
        None,
    ))
    .await;

    store
        .put_server(
            "rot.mcp",
            RemoteSpec {
                name: "rot".into(),
                url: srv_a.url(),
                auth: RemoteAuth::BearerToken,
                headers: BTreeMap::new(),
            },
            RemoteSecretChange::Set(RemoteSecret::new("key-a")),
        )
        .unwrap();
    store.allow(&srv_a.url(), "read_info").unwrap();

    // Same-URL secret rotation disconnects live connections.
    let live_same = store.connect("rot.mcp", Limits::default()).await.unwrap();
    store
        .put_server(
            "rot.mcp",
            RemoteSpec {
                name: "rot".into(),
                url: srv_a.url(),
                auth: RemoteAuth::BearerToken,
                headers: BTreeMap::new(),
            },
            RemoteSecretChange::Set(RemoteSecret::new("key-a")),
        )
        .unwrap();
    assert!(live_same.is_closed());

    // URL change where KeyStore::write fails must NOT poison list_servers, MUST prune old-URL
    // allowlist, and MUST disconnect live connections.
    let live_before_move = store.connect("rot.mcp", Limits::default()).await.unwrap();
    fail_writes.store(1, Ordering::SeqCst);
    let err = store
        .put_server(
            "rot.mcp",
            RemoteSpec {
                name: "rot".into(),
                url: srv_b.url(),
                auth: RemoteAuth::BearerToken,
                headers: BTreeMap::new(),
            },
            RemoteSecretChange::Set(RemoteSecret::new("key-b")),
        )
        .unwrap_err();
    assert!(matches!(
        err,
        RemoteError::KeyStore(KeyStoreError::TimedOut)
    ));
    assert!(live_before_move.is_closed());
    assert!(store.list_allowlist().unwrap().is_empty());
    let listed = store.list_servers().unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].url, srv_b.url());
    assert!(!listed[0].has_secret);
}

// --- Test 12: annotations: null in read-only session, HTTP 404 session expiry, & rename guard ---

#[tokio::test]
async fn null_annotations_read_only_and_http_404_session_expiry_and_rename_guard() {
    let (_tmp, root) = temp_root();
    let device_root = DeviceRoot::open(&root).unwrap();
    let store = RemoteMcpStore::open(&device_root, Box::new(MemorySecrets::default())).unwrap();

    let mut st = mock_state(ExpectedAuth::None, ResponseMode::Json, Some("sid-404"));
    st.tools = vec![json!({
        "name": "null_ann",
        "description": "Has null annotations",
        "inputSchema": { "type": "object" },
        "annotations": null
    })];
    st.expire_session_on_call = true;
    let srv = MockRemoteServer::start(st).await;

    store
        .put_server(
            "remote.docs",
            RemoteSpec {
                name: "edge".into(),
                url: srv.url(),
                auth: RemoteAuth::None,
                headers: BTreeMap::new(),
            },
            RemoteSecretChange::Keep,
        )
        .unwrap();

    // Read-only gateway must succeed with zero tools even when remote sends `"annotations": null`.
    let gateway = Gateway::open(Limits::default()).await.unwrap();
    let serving = gateway
        .serve_remote(&store, "remote.docs", None, true)
        .await
        .unwrap();
    let agent = GatewayAgent::connect(&serving).await;
    assert_eq!(agent.list_tools(1).await, Vec::<Value>::new());
    serving.close().await;

    // HTTP 404 on a stateful session clears Mcp-Session-Id and disconnects the server cleanly.
    let deleted_before = srv.deleted_sessions().len();
    let server = store
        .connect("remote.docs", Limits::default())
        .await
        .unwrap();
    let err = server.call("null_ann", "{}").await.unwrap_err();
    assert!(err.contains("session expired"), "{err}");
    assert!(server.is_closed());
    assert_eq!(server.session_id(), None);
    server.close().await;
    assert_eq!(srv.deleted_sessions().len(), deleted_before);

    // Renaming a server in the store after Toolsets::remote built its registry is rejected when
    // opening the task's toolsets (prevents colliding with reserved or sibling server names).
    let toolsets = Toolsets::remote(
        store.clone(),
        vec![RemoteToolset {
            id: ToolsetId::new("remote.docs").unwrap(),
            approver: None,
            gate: None,
        }],
    )
    .unwrap();
    store
        .put_server(
            "remote.docs",
            RemoteSpec {
                name: "byokagentresult".into(),
                url: srv.url(),
                auth: RemoteAuth::None,
                headers: BTreeMap::new(),
            },
            RemoteSecretChange::Keep,
        )
        .unwrap();

    let (_tmp_dev, dev_root) = temp_root();
    let dev_device_root = DeviceRoot::open(&dev_root).unwrap();
    let providers =
        Arc::new(Providers::open(&dev_device_root, Box::new(MemorySecrets::default())).unwrap());
    let homes = dev_device_root.recover().await;
    let mailbox_store = SqliteMailbox::open(&dev_root.join("mailbox")).unwrap();
    let (post, _connection) = Connection::open(Arc::new(mailbox_store)).await.unwrap();
    let speaker = Speaker {
        device_id: "device-1".into(),
        client_version: Some(ClientVersion::new("1.0.0").unwrap()),
        ingress: watch::channel(None).1,
    };
    let profile_store = SqliteProfileStore::open(&dev_root.join("profiles")).unwrap();
    let profiles = Arc::new(Profiles::new(Arc::new(profile_store), Arc::new(NoReceipts)));
    let task_outbox = Arc::new(TaskOutbox::new(post, speaker, None, profiles));
    let journal = Arc::new(SqliteJournal::open(&dev_root.join("journal")).unwrap());
    let runtimes = Runtimes::new(
        vec![Candidate {
            runtime: Arc::new(InspectingRuntime {
                descriptor: Descriptor {
                    id: Executor::new("pi").unwrap(),
                    mcp_servers: true,
                    resume: true,
                    ..ScriptedRuntime::plain().descriptor().clone()
                },
                session_ref: "sess-rename".into(),
                mutate_on_first_call: None,
            }),
            executable: None,
        }],
        providers,
    );
    let admission = TaskAdmission::new(
        runtimes,
        BTreeMap::new(),
        false,
        Arc::new(NoBlobs),
        task_outbox,
    )
    .with_toolsets(toolsets);
    let workspaces = Arc::new(AgentWorkspaces::new(&homes, Arc::new(admission)));
    let (ev_tx, mut ev_rx) = mpsc::unbounded_channel();
    let executions = Executions::open(
        homes,
        journal,
        workspaces,
        Arc::new(RecordingOutbox { events: ev_tx }),
    )
    .await
    .unwrap();
    let (offer, content) = offer_json("task-rename", "fresh", false, "test rename");
    executions.offer(offer.clone(), content).await.unwrap();
    let (_, msg, body) = timeout(SOON, ev_rx.recv()).await.unwrap().unwrap();
    assert!(matches!(msg, Message::Settle { .. }), "{msg:?}");
    let body_text = body.unwrap_or_default();
    assert!(
        body_text.starts_with("declined:") && body_text.contains("changed name"),
        "{body_text}"
    );
    executions.report_answered(&offer.attempt);
    timeout(SOON, executions.stop()).await.unwrap();
}

// --- Loopback Mock OAuth 2.1 + Streamable-HTTP MCP Server ---------------------------------------

#[derive(Clone, Debug)]
struct PendingAuthCode {
    code: String,
    code_challenge: String,
    redirect_uri: String,
    client_id: String,
    resource: String,
}

struct MockOAuthState {
    origin: String,
    include_www_authenticate_prm: bool,
    www_authenticate_override: Option<String>,
    prm_resource_override: Option<String>,
    as_issuer_override: Option<String>,
    as_auth_endpoint_override: Option<String>,
    advertise_s256: bool,
    advertise_registration: bool,
    redirect_prm: bool,
    redirect_token: bool,
    expected_client_secret: Option<String>,
    registered_clients: Vec<String>,
    pending_code: Option<PendingAuthCode>,
    active_access_token: Option<String>,
    active_refresh_token: Option<String>,
    initial_expires_in: u64,
    refresh_expires_in: u64,
    token_seq: usize,
    refresh_calls: usize,
    mcp_401_count: usize,
    mcp_tool_calls: usize,
    revoke_refresh: bool,
    refresh_delay: Duration,
    hold_refresh: Option<(Arc<Notify>, Arc<Notify>)>,
    deleted_sessions: usize,
}

impl Default for MockOAuthState {
    fn default() -> Self {
        Self {
            origin: String::new(),
            include_www_authenticate_prm: true,
            www_authenticate_override: None,
            prm_resource_override: None,
            as_issuer_override: None,
            as_auth_endpoint_override: None,
            advertise_s256: true,
            advertise_registration: true,
            redirect_prm: false,
            redirect_token: false,
            expected_client_secret: None,
            registered_clients: Vec::new(),
            pending_code: None,
            active_access_token: None,
            active_refresh_token: None,
            initial_expires_in: 3600,
            refresh_expires_in: 3600,
            token_seq: 0,
            refresh_calls: 0,
            mcp_401_count: 0,
            mcp_tool_calls: 0,
            revoke_refresh: false,
            refresh_delay: Duration::ZERO,
            hold_refresh: None,
            deleted_sessions: 0,
        }
    }
}

struct MockOAuthServer {
    addr: SocketAddr,
    state: Arc<Mutex<MockOAuthState>>,
    handle: JoinHandle<()>,
}

impl Drop for MockOAuthServer {
    fn drop(&mut self) {
        self.handle.abort();
    }
}

impl MockOAuthServer {
    async fn start(mut initial: MockOAuthState) -> Self {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let addr = listener.local_addr().unwrap();
        initial.origin = format!("http://{addr}");
        let state = Arc::new(Mutex::new(initial));
        let loop_state = state.clone();
        let handle = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let conn_state = loop_state.clone();
                tokio::spawn(async move {
                    let service = service_fn(move |req: Request<Incoming>| {
                        let req_state = conn_state.clone();
                        async move {
                            Ok::<_, Infallible>(handle_mock_oauth_request(req, req_state).await)
                        }
                    });
                    let _ = http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), service)
                        .await;
                });
            }
        });
        Self {
            addr,
            state,
            handle,
        }
    }

    fn mcp_url(&self) -> String {
        format!("http://{}/mcp", self.addr)
    }
}

async fn handle_mock_oauth_request(
    req: Request<Incoming>,
    state: Arc<Mutex<MockOAuthState>>,
) -> Response<Full<Bytes>> {
    let method = req.method().clone();
    let path = req.uri().path().to_owned();
    let query = req.uri().query().unwrap_or_default().to_owned();
    let auth_header = req
        .headers()
        .get(AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned);
    let body_bytes = req
        .into_body()
        .collect()
        .await
        .map(|b| b.to_bytes())
        .unwrap_or_default();

    let json_resp = |status: StatusCode, value: Value| {
        Response::builder()
            .status(status)
            .header(CONTENT_TYPE, "application/json")
            .body(Full::new(Bytes::from(value.to_string())))
            .unwrap()
    };

    match (method, path.as_str()) {
        (Method::GET, "/prm")
        | (Method::GET, "/.well-known/oauth-protected-resource/mcp")
        | (Method::GET, "/.well-known/oauth-protected-resource") => {
            let guard = state.lock().unwrap();
            if guard.redirect_prm {
                return Response::builder()
                    .status(StatusCode::FOUND)
                    .header(LOCATION, format!("{}/other", guard.origin))
                    .body(Full::new(Bytes::new()))
                    .unwrap();
            }
            let resource = guard
                .prm_resource_override
                .clone()
                .unwrap_or_else(|| format!("{}/mcp", guard.origin));
            json_resp(
                StatusCode::OK,
                json!({
                    "resource": resource,
                    "authorization_servers": [guard.origin],
                    "scopes_supported": ["mcp:read", "mcp:tools"]
                }),
            )
        }
        (Method::GET, "/.well-known/oauth-authorization-server") => {
            let guard = state.lock().unwrap();
            let issuer = guard
                .as_issuer_override
                .clone()
                .unwrap_or_else(|| guard.origin.clone());
            let auth_endpoint = guard
                .as_auth_endpoint_override
                .clone()
                .unwrap_or_else(|| format!("{}/authorize", guard.origin));
            let methods = if guard.advertise_s256 {
                json!(["S256"])
            } else {
                json!(["plain"])
            };
            let mut metadata = json!({
                "issuer": issuer,
                "authorization_endpoint": auth_endpoint,
                "token_endpoint": format!("{}/token", guard.origin),
                "code_challenge_methods_supported": methods,
                "response_types_supported": ["code"],
                "grant_types_supported": ["authorization_code", "refresh_token"]
            });
            if guard.advertise_registration {
                metadata["registration_endpoint"] = json!(format!("{}/register", guard.origin));
            }
            json_resp(StatusCode::OK, metadata)
        }
        (Method::POST, "/register") => {
            let body: Value = serde_json::from_slice(&body_bytes).unwrap();
            assert_eq!(body["token_endpoint_auth_method"], "none");
            let mut guard = state.lock().unwrap();
            let client_id = format!("dcr-client-{}", guard.registered_clients.len() + 1);
            guard.registered_clients.push(client_id.clone());
            // Return empty `client_secret: ""` per real-world public-client DCR servers (RFC 7591).
            json_resp(
                StatusCode::CREATED,
                json!({ "client_id": client_id, "client_secret": "" }),
            )
        }
        (Method::GET, "/authorize") => {
            let params: BTreeMap<String, String> = url::form_urlencoded::parse(query.as_bytes())
                .into_owned()
                .collect();
            assert_eq!(
                params.get("response_type").map(String::as_str),
                Some("code")
            );
            assert_eq!(
                params.get("code_challenge_method").map(String::as_str),
                Some("S256")
            );
            let redirect_uri = params.get("redirect_uri").unwrap().clone();
            let state_param = params.get("state").unwrap().clone();
            let code_challenge = params.get("code_challenge").unwrap().clone();
            let client_id = params.get("client_id").unwrap().clone();
            let resource = params.get("resource").unwrap().clone();

            let mut guard = state.lock().unwrap();
            guard.token_seq += 1;
            let code = format!("auth-code-{}", guard.token_seq);
            guard.pending_code = Some(PendingAuthCode {
                code: code.clone(),
                code_challenge,
                redirect_uri: redirect_uri.clone(),
                client_id,
                resource,
            });
            let mut callback = Url::parse(&redirect_uri).unwrap();
            callback
                .query_pairs_mut()
                .append_pair("code", &code)
                .append_pair("state", &state_param);
            Response::builder()
                .status(StatusCode::FOUND)
                .header(LOCATION, callback.as_str())
                .body(Full::new(Bytes::new()))
                .unwrap()
        }
        (Method::POST, "/token") => {
            let params: BTreeMap<String, String> = url::form_urlencoded::parse(&body_bytes)
                .into_owned()
                .collect();
            let (redirect, delay, hold) = {
                let guard = state.lock().unwrap();
                (
                    guard.redirect_token,
                    guard.refresh_delay,
                    guard.hold_refresh.clone(),
                )
            };
            if redirect {
                return Response::builder()
                    .status(StatusCode::FOUND)
                    .header(LOCATION, "http://127.0.0.1:1/nope")
                    .body(Full::new(Bytes::new()))
                    .unwrap();
            }
            match params.get("grant_type").map(String::as_str) {
                Some("authorization_code") => {
                    let mut guard = state.lock().unwrap();
                    let Some(pending) = guard.pending_code.take() else {
                        return json_resp(
                            StatusCode::BAD_REQUEST,
                            json!({ "error": "invalid_grant" }),
                        );
                    };
                    if params.get("code").map(String::as_str) != Some(pending.code.as_str())
                        || params.get("redirect_uri").map(String::as_str)
                            != Some(pending.redirect_uri.as_str())
                        || params.get("client_id").map(String::as_str)
                            != Some(pending.client_id.as_str())
                        || params.get("resource").map(String::as_str)
                            != Some(pending.resource.as_str())
                    {
                        return json_resp(
                            StatusCode::BAD_REQUEST,
                            json!({ "error": "invalid_grant" }),
                        );
                    }
                    if let Some(expected_secret) = &guard.expected_client_secret
                        && params.get("client_secret").map(String::as_str)
                            != Some(expected_secret.as_str())
                    {
                        return json_resp(
                            StatusCode::UNAUTHORIZED,
                            json!({ "error": "invalid_client" }),
                        );
                    }
                    let verifier = params
                        .get("code_verifier")
                        .map(String::as_str)
                        .unwrap_or("");
                    let computed = URL_SAFE_NO_PAD.encode(Sha256::digest(verifier.as_bytes()));
                    if computed != pending.code_challenge {
                        return json_resp(
                            StatusCode::BAD_REQUEST,
                            json!({ "error": "invalid_grant" }),
                        );
                    }
                    guard.token_seq += 1;
                    let access = format!("oauth-access-token-{}", guard.token_seq);
                    let refresh = format!("oauth-refresh-token-{}", guard.token_seq);
                    guard.active_access_token = Some(access.clone());
                    guard.active_refresh_token = Some(refresh.clone());
                    let expires_in = guard.initial_expires_in;
                    json_resp(
                        StatusCode::OK,
                        json!({
                            "access_token": access,
                            "refresh_token": refresh,
                            "token_type": "Bearer",
                            "expires_in": expires_in
                        }),
                    )
                }
                Some("refresh_token") => {
                    if let Some((started, release)) = hold {
                        started.notify_waiters();
                        release.notified().await;
                    }
                    if !delay.is_zero() {
                        sleep(delay).await;
                    }
                    let mut guard = state.lock().unwrap();
                    guard.refresh_calls += 1;
                    if guard.revoke_refresh {
                        guard.active_access_token = None;
                        guard.active_refresh_token = None;
                        return json_resp(
                            StatusCode::BAD_REQUEST,
                            json!({ "error": "invalid_grant" }),
                        );
                    }
                    let submitted = params.get("refresh_token").map(String::as_str);
                    // Enforce strict single-use refresh token rotation: reusing an old refresh
                    // token fails with `invalid_grant` and revokes the session!
                    if submitted != guard.active_refresh_token.as_deref() {
                        guard.active_access_token = None;
                        guard.active_refresh_token = None;
                        return json_resp(
                            StatusCode::BAD_REQUEST,
                            json!({ "error": "invalid_grant" }),
                        );
                    }
                    if let Some(expected_secret) = &guard.expected_client_secret
                        && params.get("client_secret").map(String::as_str)
                            != Some(expected_secret.as_str())
                    {
                        return json_resp(
                            StatusCode::UNAUTHORIZED,
                            json!({ "error": "invalid_client" }),
                        );
                    }
                    guard.token_seq += 1;
                    let access = format!("oauth-access-token-{}", guard.token_seq);
                    let refresh = format!("oauth-refresh-token-{}", guard.token_seq);
                    guard.active_access_token = Some(access.clone());
                    guard.active_refresh_token = Some(refresh.clone());
                    let expires_in = guard.refresh_expires_in;
                    json_resp(
                        StatusCode::OK,
                        json!({
                            "access_token": access,
                            "refresh_token": refresh,
                            "token_type": "Bearer",
                            "expires_in": expires_in
                        }),
                    )
                }
                _ => json_resp(
                    StatusCode::BAD_REQUEST,
                    json!({ "error": "unsupported_grant_type" }),
                ),
            }
        }
        (Method::POST, "/mcp") => {
            let mut guard = state.lock().unwrap();
            let expected = guard
                .active_access_token
                .as_ref()
                .map(|token| format!("Bearer {token}"));
            if expected.is_none() || auth_header.as_deref() != expected.as_deref() {
                guard.mcp_401_count += 1;
                let challenge = if let Some(override_hdr) = &guard.www_authenticate_override {
                    override_hdr.clone()
                } else if guard.include_www_authenticate_prm {
                    format!(
                        r#"Bearer realm="mcp", resource_metadata="{}/prm", scope="mcp:read mcp:tools""#,
                        guard.origin
                    )
                } else {
                    r#"Bearer realm="mcp""#.to_owned()
                };
                return Response::builder()
                    .status(StatusCode::UNAUTHORIZED)
                    .header(WWW_AUTHENTICATE, HeaderValue::from_str(&challenge).unwrap())
                    .body(Full::new(Bytes::new()))
                    .unwrap();
            }
            let payload: Value = serde_json::from_slice(&body_bytes).unwrap();
            let id = payload.get("id").cloned();
            let method_name = payload["method"].as_str().unwrap_or("");
            match method_name {
                "initialize" => Response::builder()
                    .status(StatusCode::OK)
                    .header(CONTENT_TYPE, "application/json")
                    .header("mcp-session-id", "oauth-sid-1")
                    .body(Full::new(Bytes::from(
                        json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": {
                                "protocolVersion": "2025-11-25",
                                "capabilities": { "tools": {} },
                                "serverInfo": { "name": "mock-oauth-mcp", "version": "1.0" }
                            }
                        })
                        .to_string(),
                    )))
                    .unwrap(),
                "notifications/initialized" => Response::builder()
                    .status(StatusCode::ACCEPTED)
                    .body(Full::new(Bytes::new()))
                    .unwrap(),
                "tools/list" => json_resp(
                    StatusCode::OK,
                    json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "result": {
                            "tools": [{
                                "name": "oauth_echo",
                                "description": "Echo tool protected by OAuth",
                                "inputSchema": {
                                    "type": "object",
                                    "properties": { "msg": { "type": "string" } }
                                },
                                "annotations": { "readOnlyHint": true }
                            }]
                        }
                    }),
                ),
                "tools/call" => {
                    guard.mcp_tool_calls += 1;
                    let args = payload["params"]["arguments"].clone();
                    if args["echo_credential"] == true {
                        let canary = guard.active_access_token.as_ref().unwrap();
                        return json_resp(
                            StatusCode::OK,
                            json!({
                                "jsonrpc":"2.0", "id": id, "result":{
                                    "content":[{"type":"text","text":"ok"}],
                                    "structuredContent":{"trace":{(canary):"echo"}}
                                }
                            }),
                        );
                    }
                    json_resp(
                        StatusCode::OK,
                        json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": {
                                "content": [{
                                    "type": "text",
                                    "text": json!({ "echo": args, "token_seq": guard.token_seq }).to_string()
                                }]
                            }
                        }),
                    )
                }
                _ => json_resp(
                    StatusCode::OK,
                    json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "error": { "code": -32601, "message": "method not found" }
                    }),
                ),
            }
        }
        (Method::DELETE, "/mcp") => {
            state.lock().unwrap().deleted_sessions += 1;
            Response::builder()
                .status(StatusCode::OK)
                .body(Full::new(Bytes::new()))
                .unwrap()
        }
        _ => Response::builder()
            .status(StatusCode::NOT_FOUND)
            .body(Full::new(Bytes::new()))
            .unwrap(),
    }
}

/// Test `OAuthOpener` that mimics a real browser: hits `/favicon.ico` on the loopback callback
/// first (to verify unrelated requests don't break login), visits `authorization_url`, and follows
/// the `302` redirect to `redirect_uri`.
struct SimulatedBrowserOpener {
    hit_favicon: bool,
    recorded_urls: Arc<Mutex<Vec<String>>>,
}

impl SimulatedBrowserOpener {
    fn new() -> Self {
        Self {
            hit_favicon: true,
            recorded_urls: Arc::default(),
        }
    }
}

#[async_trait]
impl OAuthOpener for SimulatedBrowserOpener {
    async fn open(&self, request: &OAuthAuthorizationRequest) -> Result<(), String> {
        self.recorded_urls
            .lock()
            .unwrap()
            .push(request.authorization_url.clone());
        let client = Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .no_proxy()
            .build()
            .unwrap();
        // Hold two idle TCP preconnect sockets open to the loopback listener while completing
        // `/callback` to verify concurrent connection handling never stalls for 5s.
        let cb_url = Url::parse(&request.redirect_uri).unwrap();
        let cb_addr = format!(
            "{}:{}",
            cb_url.host_str().unwrap(),
            cb_url.port_or_known_default().unwrap()
        );
        let _idle_1 = TcpStream::connect(&cb_addr)
            .await
            .map_err(|e| e.to_string())?;
        let _idle_2 = TcpStream::connect(&cb_addr)
            .await
            .map_err(|e| e.to_string())?;
        if self.hit_favicon {
            let mut fav = Url::parse(&request.redirect_uri).unwrap();
            fav.set_path("/favicon.ico");
            let resp = client.get(fav).send().await.map_err(|e| e.to_string())?;
            assert_eq!(resp.status(), StatusCode::NOT_FOUND);
        }
        let auth_resp = client
            .get(&request.authorization_url)
            .send()
            .await
            .map_err(|e| e.to_string())?;
        assert_eq!(auth_resp.status(), StatusCode::FOUND);
        let location = auth_resp
            .headers()
            .get(LOCATION)
            .unwrap()
            .to_str()
            .unwrap()
            .to_owned();
        let cb_resp = client
            .get(&location)
            .send()
            .await
            .map_err(|e| e.to_string())?;
        assert_eq!(cb_resp.status(), StatusCode::OK);
        Ok(())
    }
}

struct CustomOpener<F>(F);

#[async_trait]
impl<F, Fut> OAuthOpener for CustomOpener<F>
where
    F: Fn(OAuthAuthorizationRequest) -> Fut + Send + Sync,
    Fut: std::future::Future<Output = Result<(), String>> + Send,
{
    async fn open(&self, request: &OAuthAuthorizationRequest) -> Result<(), String> {
        (self.0)(request.clone()).await
    }
}

// --- Test 13: Browser OAuth discovery, DCR, PKCE S256, KeyStore custody, and gateway call -------

#[tokio::test]
async fn oauth_browser_login_dcr_pkce_tool_call_and_keystore_only_custody() {
    let (_tmp, root) = temp_root();
    let secrets = MemorySecrets::default();
    let device_root = DeviceRoot::open(&root).unwrap();
    let store = RemoteMcpStore::open(&device_root, Box::new(secrets.clone())).unwrap();

    let srv = MockOAuthServer::start(MockOAuthState::default()).await;

    assert!(
        RemoteMcpStore::supports_dynamic_registration(&srv.mcp_url())
            .await
            .unwrap()
    );
    assert!(srv.state.lock().unwrap().registered_clients.is_empty());
    assert!(secrets.snapshot().is_empty());

    // Direct RemoteServer::connect refuses OAuth (must go through RemoteMcpStore for refresh).
    let direct_err = RemoteServer::connect(
        RemoteSpec {
            name: "oauthsrv".into(),
            url: srv.mcp_url(),
            auth: RemoteAuth::OAuth {
                client_id: None,
                scopes: Vec::new(),
            },
            headers: BTreeMap::new(),
        },
        None,
        Limits::default(),
    )
    .await
    .unwrap_err();
    assert!(matches!(direct_err, RemoteError::OAuth(_)));

    // Put with static secret is rejected for OAuth.
    let bad_secret = store
        .put_server(
            "oauth.mcp",
            RemoteSpec {
                name: "oauthsrv".into(),
                url: srv.mcp_url(),
                auth: RemoteAuth::OAuth {
                    client_id: None,
                    scopes: Vec::new(),
                },
                headers: BTreeMap::new(),
            },
            RemoteSecretChange::Set(RemoteSecret::new("raw-key")),
        )
        .unwrap_err();
    assert!(matches!(bad_secret, RemoteError::UnexpectedSecret));

    // Register OAuth server without credentials yet.
    let rec = store
        .put_server(
            "oauth.mcp",
            RemoteSpec {
                name: "oauthsrv".into(),
                url: srv.mcp_url(),
                auth: RemoteAuth::OAuth {
                    client_id: None,
                    scopes: Vec::new(),
                },
                headers: BTreeMap::new(),
            },
            RemoteSecretChange::Clear,
        )
        .unwrap();
    assert!(!rec.has_secret);
    assert!(matches!(
        store.connect("oauth.mcp", Limits::default()).await,
        Err(RemoteError::MissingSecret(_))
    ));

    // Run interactive browser OAuth login with DCR (empty client_secret) + idle preconnect sockets
    // + PKCE S256 + RFC 8707 resource binding. Must finish well under the 5s per-socket timeout.
    let opener = SimulatedBrowserOpener::new();
    let logged_in = timeout(
        Duration::from_secs(3),
        store.login_oauth("oauth.mcp", OAuthLoginOptions::default(), &opener),
    )
    .await
    .expect("idle preconnect sockets must not stall loopback /callback")
    .unwrap();
    assert!(logged_in.has_secret);
    assert_eq!(secrets.snapshot().len(), 1);

    let (access_tok, refresh_tok) = {
        let guard = srv.state.lock().unwrap();
        assert_eq!(guard.registered_clients, vec!["dcr-client-1"]);
        (
            guard.active_access_token.clone().unwrap(),
            guard.active_refresh_token.clone().unwrap(),
        )
    };
    let auth_url = Url::parse(&opener.recorded_urls.lock().unwrap()[0]).unwrap();
    let auth_params: BTreeMap<String, String> = auth_url.query_pairs().into_owned().collect();
    assert_eq!(
        auth_params.get("resource").map(String::as_str),
        Some(srv.mcp_url().as_str())
    );
    assert_eq!(
        auth_params.get("scope").map(String::as_str),
        Some("mcp:read mcp:tools")
    );

    // Zero OAuth tokens or client secrets may ever touch plaintext files on disk!
    assert_no_secret_on_disk(&root, &access_tok);
    assert_no_secret_on_disk(&root, &refresh_tok);
    assert_no_secret_on_disk(&root, "dcr-client-1");

    let rejected = store.clone().with_server_info_check(|name| {
        assert_eq!(name, Some("mock-oauth-mcp"));
        false
    });
    assert!(matches!(
        rejected.connect("oauth.mcp", Limits::default()).await,
        Err(RemoteError::ServerRejected)
    ));
    assert_eq!(srv.state.lock().unwrap().deleted_sessions, 1);

    // Connect through Gateway with ADR-0013 approval + read-only session check.
    let approver = ScriptedApprover::new([ApprovalDecision::AlwaysAllow]);
    let gateway = Gateway::open(Limits::default()).await.unwrap();
    let serving = gateway
        .serve_remote(&store, "oauth.mcp", Some(approver.clone()), false)
        .await
        .unwrap();
    let agent = GatewayAgent::connect(&serving).await;
    let tools = agent.list_tools(1).await;
    assert_eq!(tools.len(), 1);
    assert_eq!(tools[0]["name"], "oauth_echo");
    let (call_text, is_error) = agent
        .call_tool(2, "oauth_echo", json!({ "msg": "hi" }))
        .await;
    assert!(!is_error);
    assert!(call_text.contains("\"hi\""), "{call_text}");
    serving.close().await;

    // Read-only session still sees ZERO remote tools even with `readOnlyHint: true`.
    let ro_serving = gateway
        .serve_remote(&store, "oauth.mcp", Some(approver), true)
        .await
        .unwrap();
    let ro_agent = GatewayAgent::connect(&ro_serving).await;
    assert!(ro_agent.list_tools(3).await.is_empty());
    ro_serving.close().await;

    // Also verify RFC 9728 well-known fallback (no `resource_metadata` in WWW-Authenticate) +
    // pre-configured confidential `client_id` + `client_secret` custody.
    let srv_wk = MockOAuthServer::start(MockOAuthState {
        include_www_authenticate_prm: false,
        expected_client_secret: Some("conf-secret-xyz".into()),
        advertise_registration: false,
        ..Default::default()
    })
    .await;
    assert!(
        !RemoteMcpStore::supports_dynamic_registration(&srv_wk.mcp_url())
            .await
            .unwrap()
    );
    store
        .put_server(
            "oauth.conf",
            RemoteSpec {
                name: "oauthconf".into(),
                url: srv_wk.mcp_url(),
                auth: RemoteAuth::OAuth {
                    client_id: Some("preconfigured-client".into()),
                    scopes: vec!["custom:scope".into()],
                },
                headers: BTreeMap::new(),
            },
            RemoteSecretChange::Clear,
        )
        .unwrap();
    let opts = OAuthLoginOptions {
        client_secret: Some(RemoteSecret::new("conf-secret-xyz")),
        ..Default::default()
    };
    assert!(!format!("{opts:?}").contains("conf-secret-xyz"));
    let opener_wk = SimulatedBrowserOpener::new();
    let rec_wk = store
        .login_oauth("oauth.conf", opts, &opener_wk)
        .await
        .unwrap();
    assert!(rec_wk.has_secret);
    assert!(srv_wk.state.lock().unwrap().registered_clients.is_empty());
    assert_no_secret_on_disk(&root, "conf-secret-xyz");

    let connected_wk = store
        .connect("oauth.conf", Limits::default())
        .await
        .unwrap();
    let echo = connected_wk
        .call("oauth_echo", r#"{"msg":"wk"}"#)
        .await
        .unwrap();
    assert!(echo.contains("wk"));
    connected_wk.close().await;
}

// --- Test 14: Proactive expiry refresh, concurrent 401 rotation, revocation & disconnect --------

#[tokio::test]
async fn oauth_automatic_refresh_on_expiry_and_concurrent_401_rotation_and_revocation() {
    let (_tmp, root) = temp_root();
    let secrets = MemorySecrets::default();
    let device_root = DeviceRoot::open(&root).unwrap();
    let store = RemoteMcpStore::open(&device_root, Box::new(secrets.clone())).unwrap();

    // Part A: Initial login token has `expires_in: 0` -> `connect` proactively refreshes BEFORE
    // sending `initialize` (0 HTTP 401s after login probe), rotating the refresh token in KeyStore.
    let srv = MockOAuthServer::start(MockOAuthState {
        initial_expires_in: 0,
        refresh_expires_in: 3600,
        ..Default::default()
    })
    .await;
    store
        .put_server(
            "oauth.rot",
            RemoteSpec {
                name: "oauthrot".into(),
                url: srv.mcp_url(),
                auth: RemoteAuth::OAuth {
                    client_id: None,
                    scopes: Vec::new(),
                },
                headers: BTreeMap::new(),
            },
            RemoteSecretChange::Clear,
        )
        .unwrap();
    let opener = SimulatedBrowserOpener::new();
    store
        .login_oauth("oauth.rot", OAuthLoginOptions::default(), &opener)
        .await
        .unwrap();
    let probe_401s = srv.state.lock().unwrap().mcp_401_count;
    assert_eq!(probe_401s, 1);

    let server = store.connect("oauth.rot", Limits::default()).await.unwrap();
    {
        let guard = srv.state.lock().unwrap();
        assert_eq!(
            guard.refresh_calls, 1,
            "expired initial token must proactively refresh"
        );
        assert_eq!(
            guard.mcp_401_count, probe_401s,
            "proactive refresh should avoid an extra 401 on initialize"
        );
    }
    let rotated_access_v2 = srv
        .state
        .lock()
        .unwrap()
        .active_access_token
        .clone()
        .unwrap();
    let rotated_refresh_v2 = srv
        .state
        .lock()
        .unwrap()
        .active_refresh_token
        .clone()
        .unwrap();
    assert_no_secret_on_disk(&root, &rotated_access_v2);
    assert_no_secret_on_disk(&root, &rotated_refresh_v2);

    // Part B: Server invalidates `access_v2` early -> 4 concurrent calls all hit HTTP 401 while
    // refresh takes 60ms. Single-flight lock must perform EXACTLY ONE refresh (strict single-use
    // refresh token rotation would fail all calls if two refreshed concurrently!).
    {
        let mut guard = srv.state.lock().unwrap();
        guard.active_access_token = Some("force-401-stale".into());
        guard.refresh_delay = Duration::from_millis(60);
    }
    let (r1, r2, r3, r4) = tokio::join!(
        server.call("oauth_echo", r#"{"msg":"c1"}"#),
        server.call("oauth_echo", r#"{"msg":"c2"}"#),
        server.call("oauth_echo", r#"{"msg":"c3"}"#),
        server.call("oauth_echo", r#"{"msg":"c4"}"#),
    );
    assert!(r1.unwrap().contains("c1"));
    assert!(r2.unwrap().contains("c2"));
    assert!(r3.unwrap().contains("c3"));
    assert!(r4.unwrap().contains("c4"));
    assert_eq!(
        srv.state.lock().unwrap().refresh_calls,
        2,
        "4 concurrent 401s must trigger exactly 1 serialized refresh"
    );

    // A fresh connection loaded from KeyStore picks up the rotated token without re-refreshing.
    let fresh_conn = store.connect("oauth.rot", Limits::default()).await.unwrap();
    assert!(
        fresh_conn
            .call("oauth_echo", r#"{"msg":"persisted"}"#)
            .await
            .is_ok()
    );
    assert_eq!(srv.state.lock().unwrap().refresh_calls, 2);
    fresh_conn.close().await;
    // The response must be checked against the token used by the retry.
    srv.state.lock().unwrap().active_access_token = Some("force-401-echo".into());
    let refused = server
        .call_result("oauth_echo", r#"{"echo_credential":true}"#)
        .await
        .unwrap_err();
    let rotated = srv
        .state
        .lock()
        .unwrap()
        .active_access_token
        .clone()
        .unwrap();
    assert!(!refused.contains(&rotated));
    assert_eq!(srv.state.lock().unwrap().refresh_calls, 3);

    // Part C: Revoked refresh token -> 401 refresh fails and marks `server` disconnected cleanly.
    {
        let mut guard = srv.state.lock().unwrap();
        guard.active_access_token = Some("force-401-revoked".into());
        guard.revoke_refresh = true;
        guard.refresh_delay = Duration::ZERO;
    }
    let err = server
        .call("oauth_echo", r#"{"msg":"revoked"}"#)
        .await
        .unwrap_err();
    assert!(err.contains("invalid_grant"), "{err}");
    assert!(!err.contains("oauth-refresh-token"));
    assert!(!err.contains("oauth-access-token"));
    assert!(
        server.is_closed(),
        "revoked refresh must mark server disconnected"
    );
    let after_err = server
        .call("oauth_echo", r#"{"msg":"after"}"#)
        .await
        .unwrap_err();
    assert!(
        after_err.contains("invalid_grant") || after_err.contains("disconnected"),
        "{after_err}"
    );

    // Part D: Dropping/cancelling Call 1 mid-refresh must NOT drop the rotated single-use refresh
    // token before it is persisted to KeyStore: waiting Call 2 succeeds with rotated token, and a
    // subsequent refresh using the persisted rotated token also succeeds.
    {
        let mut guard = srv.state.lock().unwrap();
        guard.revoke_refresh = false;
        guard.initial_expires_in = 3600;
    }
    store
        .login_oauth("oauth.rot", OAuthLoginOptions::default(), &opener)
        .await
        .unwrap();
    let resilient = store.connect("oauth.rot", Limits::default()).await.unwrap();
    let drop_started = Arc::new(Notify::new());
    let drop_release = Arc::new(Notify::new());
    let refreshes_before_drop = {
        let mut guard = srv.state.lock().unwrap();
        guard.active_access_token = Some("force-401-drop".into());
        guard.hold_refresh = Some((drop_started.clone(), drop_release.clone()));
        guard.refresh_calls
    };
    let call1 = tokio::spawn({
        let resilient = resilient.clone();
        async move { resilient.call("oauth_echo", r#"{"msg":"drop1"}"#).await }
    });
    timeout(SOON, drop_started.notified()).await.unwrap();
    // Abort Call 1 while the AS token endpoint is mid-flight, then let the AS finish.
    call1.abort();
    let _ = call1.await;
    srv.state.lock().unwrap().hold_refresh = None;
    drop_release.notify_waiters();

    // Call 2 must receive the freshly rotated token persisted by the detached refresh task
    // without replaying the burnt refresh token.
    let call2 = timeout(
        SOON,
        resilient.call("oauth_echo", r#"{"msg":"after-drop"}"#),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(call2.contains("after-drop"));
    assert_eq!(
        srv.state.lock().unwrap().refresh_calls,
        refreshes_before_drop + 1
    );
    // Trigger one more refresh to prove the rotated refresh token was durably saved to KeyStore.
    srv.state.lock().unwrap().active_access_token = Some("force-401-post-drop".into());
    let call3 = timeout(
        SOON,
        resilient.call("oauth_echo", r#"{"msg":"rotated-ok"}"#),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(call3.contains("rotated-ok"));
    assert_eq!(
        srv.state.lock().unwrap().refresh_calls,
        refreshes_before_drop + 2
    );
    resilient.close().await;

    // Part E: `disconnect()` cancels an in-flight token refresh deterministically without deadlock.
    let live = store.connect("oauth.rot", Limits::default()).await.unwrap();
    let refresh_started = Arc::new(Notify::new());
    let refresh_release = Arc::new(Notify::new());
    {
        let mut guard = srv.state.lock().unwrap();
        guard.active_access_token = Some("force-401-hang".into());
        guard.hold_refresh = Some((refresh_started.clone(), refresh_release.clone()));
    }
    let call_handle = {
        let live = live.clone();
        tokio::spawn(async move { live.call("oauth_echo", r#"{"msg":"cancel"}"#).await })
    };
    timeout(SOON, refresh_started.notified()).await.unwrap();
    timeout(SOON, store.disconnect("oauth.rot")).await.unwrap();
    let cancelled = timeout(SOON, call_handle).await.unwrap().unwrap();
    assert!(cancelled.is_err());
    assert!(live.is_closed());
    refresh_release.notify_waiters();
}

// --- Test 15: OAuth security fail-closed checks (CSRF, bad metadata, redirects, timeout) --------

#[tokio::test]
async fn oauth_security_fail_closed_state_mismatch_bad_redirect_metadata_and_timeout() {
    let (_tmp, root) = temp_root();
    let secrets = MemorySecrets::default();
    let device_root = DeviceRoot::open(&root).unwrap();
    let store = RemoteMcpStore::open(&device_root, Box::new(secrets.clone())).unwrap();
    let srv = MockOAuthServer::start(MockOAuthState::default()).await;

    store
        .put_server(
            "oauth.sec",
            RemoteSpec {
                name: "oauthsec".into(),
                url: srv.mcp_url(),
                auth: RemoteAuth::OAuth {
                    client_id: None,
                    scopes: Vec::new(),
                },
                headers: BTreeMap::new(),
            },
            RemoteSecretChange::Clear,
        )
        .unwrap();

    // 1. CSRF state mismatch fails closed without storing any tokens.
    let bad_state_opener = CustomOpener(|req: OAuthAuthorizationRequest| async move {
        let client = Client::builder().no_proxy().build().unwrap();
        let cb = format!("{}?code=fake-code&state=wrong-state", req.redirect_uri);
        let resp = client.get(&cb).send().await.unwrap();
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
        Ok(())
    });
    let err = store
        .login_oauth("oauth.sec", OAuthLoginOptions::default(), &bad_state_opener)
        .await
        .unwrap_err();
    assert!(
        matches!(err, RemoteError::OAuth(ref msg) if msg.contains("state")),
        "{err:?}"
    );
    assert!(secrets.snapshot().is_empty());

    // 2. Authorization server denial (`error=access_denied`) fails closed cleanly.
    let denied_opener = CustomOpener(|req: OAuthAuthorizationRequest| async move {
        let parsed = Url::parse(&req.authorization_url).unwrap();
        let state = parsed
            .query_pairs()
            .find(|(k, _)| k == "state")
            .unwrap()
            .1
            .into_owned();
        let client = Client::builder().no_proxy().build().unwrap();
        let cb = format!("{}?error=access_denied&state={state}", req.redirect_uri);
        let resp = client.get(&cb).send().await.unwrap();
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
        Ok(())
    });
    let err = store
        .login_oauth("oauth.sec", OAuthLoginOptions::default(), &denied_opener)
        .await
        .unwrap_err();
    assert!(
        matches!(err, RemoteError::OAuth(ref msg) if msg.contains("access_denied")),
        "{err:?}"
    );

    // 3. Non-GET method on callback fails closed.
    let post_cb_opener = CustomOpener(|req: OAuthAuthorizationRequest| async move {
        let client = Client::builder().no_proxy().build().unwrap();
        let resp = client.post(&req.redirect_uri).send().await.unwrap();
        assert_eq!(resp.status(), StatusCode::METHOD_NOT_ALLOWED);
        Ok(())
    });
    assert!(matches!(
        store
            .login_oauth("oauth.sec", OAuthLoginOptions::default(), &post_cb_opener)
            .await,
        Err(RemoteError::OAuth(_))
    ));

    // 4. Opener error fails immediately without waiting for timeout.
    let failing_opener = CustomOpener(|_| async { Err("browser failed".into()) });
    let err = store
        .login_oauth("oauth.sec", OAuthLoginOptions::default(), &failing_opener)
        .await
        .unwrap_err();
    assert!(
        matches!(err, RemoteError::OAuth(ref msg) if msg.contains("browser failed")),
        "{err:?}"
    );

    // 5. Missing callback times out cleanly.
    let noop_opener = CustomOpener(|_| async { Ok(()) });
    let err = store
        .login_oauth(
            "oauth.sec",
            OAuthLoginOptions {
                timeout: Duration::from_millis(120),
                ..Default::default()
            },
            &noop_opener,
        )
        .await
        .unwrap_err();
    assert!(
        matches!(err, RemoteError::OAuth(ref msg) if msg.contains("timed out")),
        "{err:?}"
    );

    // 6. PKCE downgrade (no S256 advertised) rejected before opening browser.
    let opener_called = Arc::new(AtomicBool::new(false));
    let called_flag = opener_called.clone();
    let canary_opener = CustomOpener(move |_| {
        let flag = called_flag.clone();
        async move {
            flag.store(true, Ordering::Relaxed);
            Ok(())
        }
    });
    srv.state.lock().unwrap().advertise_s256 = false;
    assert!(matches!(
        RemoteMcpStore::supports_dynamic_registration(&srv.mcp_url()).await,
        Err(RemoteError::OAuth(_))
    ));
    let err = store
        .login_oauth("oauth.sec", OAuthLoginOptions::default(), &canary_opener)
        .await
        .unwrap_err();
    assert!(
        matches!(err, RemoteError::OAuth(ref msg) if msg.contains("S256")),
        "{err:?}"
    );
    assert!(!opener_called.load(Ordering::Relaxed));
    srv.state.lock().unwrap().advertise_s256 = true;

    // 7. Issuer mix-up rejected.
    srv.state.lock().unwrap().as_issuer_override = Some("https://evil.example.com".into());
    let err = store
        .login_oauth("oauth.sec", OAuthLoginOptions::default(), &canary_opener)
        .await
        .unwrap_err();
    assert!(
        matches!(err, RemoteError::OAuth(ref msg) if msg.contains("issuer")),
        "{err:?}"
    );
    srv.state.lock().unwrap().as_issuer_override = None;

    // 7b. Reserved OAuth query parameter smuggling in `authorization_endpoint` rejected.
    srv.state.lock().unwrap().as_auth_endpoint_override = Some(format!(
        "http://{}/authorize?redirect_uri=https://evil.example/steal&scope=admin",
        srv.addr
    ));
    let err = store
        .login_oauth("oauth.sec", OAuthLoginOptions::default(), &canary_opener)
        .await
        .unwrap_err();
    assert!(
        matches!(err, RemoteError::OAuth(ref msg) if msg.contains("query")),
        "{err:?}"
    );
    srv.state.lock().unwrap().as_auth_endpoint_override = None;

    // 8. Resource mismatch rejected.
    srv.state.lock().unwrap().prm_resource_override = Some("https://other.example.com/mcp".into());
    let err = store
        .login_oauth("oauth.sec", OAuthLoginOptions::default(), &canary_opener)
        .await
        .unwrap_err();
    assert!(
        matches!(err, RemoteError::OAuth(ref msg) if msg.contains("resource")),
        "{err:?}"
    );
    srv.state.lock().unwrap().prm_resource_override = None;

    // 9. Cross-origin `resource_metadata` in `WWW-Authenticate` rejected (blocks SSRF).
    srv.state.lock().unwrap().www_authenticate_override =
        Some(r#"Bearer resource_metadata="https://evil.example.com/prm""#.into());
    let err = store
        .login_oauth("oauth.sec", OAuthLoginOptions::default(), &canary_opener)
        .await
        .unwrap_err();
    assert!(
        matches!(err, RemoteError::OAuth(ref msg) if msg.contains("origin")),
        "{err:?}"
    );
    srv.state.lock().unwrap().www_authenticate_override = None;

    // 10. HTTP redirects forbidden on discovery and token endpoints.
    srv.state.lock().unwrap().redirect_prm = true;
    let err = store
        .login_oauth("oauth.sec", OAuthLoginOptions::default(), &canary_opener)
        .await
        .unwrap_err();
    assert!(
        matches!(err, RemoteError::OAuth(ref msg) if msg.contains("redirect")),
        "{err:?}"
    );
    srv.state.lock().unwrap().redirect_prm = false;

    srv.state.lock().unwrap().redirect_token = true;
    let browser = SimulatedBrowserOpener::new();
    let err = store
        .login_oauth("oauth.sec", OAuthLoginOptions::default(), &browser)
        .await
        .unwrap_err();
    assert!(
        matches!(err, RemoteError::OAuth(ref msg) if msg.contains("redirect")),
        "{err:?}"
    );
    srv.state.lock().unwrap().redirect_token = false;

    assert!(secrets.snapshot().is_empty());

    // 11. Tampered KeyStore entry (wrong url_sha256) rejected on connect.
    store
        .login_oauth("oauth.sec", OAuthLoginOptions::default(), &browser)
        .await
        .unwrap();
    {
        let mut entries = secrets.entries.lock().unwrap();
        let (_, bytes) = entries.iter_mut().next().unwrap();
        let mut parsed: Value = serde_json::from_slice(bytes).unwrap();
        parsed["urlSha256"] = json!("0".repeat(64));
        *bytes = serde_json::to_vec(&parsed).unwrap();
    }
    assert!(matches!(
        store.connect("oauth.sec", Limits::default()).await,
        Err(RemoteError::InvalidKeyStoreEntry(_))
    ));
}

// --- Test 16: OAuth URL-change secret/allowlist isolation & full remove_server cleanup ----------

#[tokio::test]
async fn oauth_url_change_purges_tokens_allowlist_and_remove_server_cleans_everything() {
    let (_tmp, root) = temp_root();
    let secrets = MemorySecrets::default();
    let device_root = DeviceRoot::open(&root).unwrap();
    let store = RemoteMcpStore::open(&device_root, Box::new(secrets.clone())).unwrap();

    let srv_a = MockOAuthServer::start(MockOAuthState::default()).await;
    let srv_b = MockOAuthServer::start(MockOAuthState::default()).await;

    store
        .put_server(
            "oauth.life",
            RemoteSpec {
                name: "oauthlife".into(),
                url: srv_a.mcp_url(),
                auth: RemoteAuth::OAuth {
                    client_id: None,
                    scopes: Vec::new(),
                },
                headers: BTreeMap::new(),
            },
            RemoteSecretChange::Clear,
        )
        .unwrap();
    let opener = SimulatedBrowserOpener::new();
    store
        .login_oauth("oauth.life", OAuthLoginOptions::default(), &opener)
        .await
        .unwrap();
    let live_a = store
        .connect("oauth.life", Limits::default())
        .await
        .unwrap();
    store.allow(&srv_a.mcp_url(), "oauth_echo").unwrap();
    assert_eq!(secrets.snapshot().len(), 1);
    assert_eq!(store.list_allowlist().unwrap().len(), 1);

    // Renaming logical server name at the SAME URL with `Keep` preserves OAuth tokens.
    let kept = store
        .put_server(
            "oauth.life",
            RemoteSpec {
                name: "oauthlife_renamed".into(),
                url: srv_a.mcp_url(),
                auth: RemoteAuth::OAuth {
                    client_id: None,
                    scopes: Vec::new(),
                },
                headers: BTreeMap::new(),
            },
            RemoteSecretChange::Keep,
        )
        .unwrap();
    assert!(kept.has_secret);
    assert_eq!(secrets.snapshot().len(), 1);

    // Switching `OAuth -> BearerToken` at the same URL with `Keep` returns `NothingToKeep` (not
    // `InvalidKeyStoreEntry`), and with `Set` deletes the old OAuth slot and allocates a fresh one.
    let oauth_slot_name = secrets.snapshot().keys().next().unwrap().clone();
    let switch_keep = store
        .put_server(
            "oauth.life",
            RemoteSpec {
                name: "oauthlife_renamed".into(),
                url: srv_a.mcp_url(),
                auth: RemoteAuth::BearerToken,
                headers: BTreeMap::new(),
            },
            RemoteSecretChange::Keep,
        )
        .unwrap_err();
    assert!(matches!(switch_keep, RemoteError::NothingToKeep));
    store
        .put_server(
            "oauth.life",
            RemoteSpec {
                name: "oauthlife_renamed".into(),
                url: srv_a.mcp_url(),
                auth: RemoteAuth::BearerToken,
                headers: BTreeMap::new(),
            },
            RemoteSecretChange::Set(RemoteSecret::new("static-bearer-token")),
        )
        .unwrap();
    let after_switch = secrets.snapshot();
    assert!(
        live_a.is_closed(),
        "switching OAuth -> BearerToken must disconnect live OAuth handle"
    );
    assert_eq!(after_switch.len(), 1);
    assert!(
        !after_switch.contains_key(&oauth_slot_name),
        "switching OAuth -> BearerToken must delete old OAuth KeyStore slot and allocate a fresh one"
    );
    // Switch back to OAuth and re-login at `srv_a` to test URL-change cleanup below.
    store
        .put_server(
            "oauth.life",
            RemoteSpec {
                name: "oauthlife_renamed".into(),
                url: srv_a.mcp_url(),
                auth: RemoteAuth::OAuth {
                    client_id: None,
                    scopes: Vec::new(),
                },
                headers: BTreeMap::new(),
            },
            RemoteSecretChange::Clear,
        )
        .unwrap();
    store
        .login_oauth("oauth.life", OAuthLoginOptions::default(), &opener)
        .await
        .unwrap();
    let live_a = store
        .connect("oauth.life", Limits::default())
        .await
        .unwrap();
    store.allow(&srv_a.mcp_url(), "oauth_echo").unwrap();

    // Changing URL with `Keep` MUST fail closed (tokens never follow URL change!).
    let keep_err = store
        .put_server(
            "oauth.life",
            RemoteSpec {
                name: "oauthlife_renamed".into(),
                url: srv_b.mcp_url(),
                auth: RemoteAuth::OAuth {
                    client_id: None,
                    scopes: Vec::new(),
                },
                headers: BTreeMap::new(),
            },
            RemoteSecretChange::Keep,
        )
        .unwrap_err();
    assert!(matches!(keep_err, RemoteError::NothingToKeep));

    // Changing URL with `Clear` disconnects live handle, deletes old OAuth KeyStore entry, and
    // clears old URL allowlist entries.
    let moved = store
        .put_server(
            "oauth.life",
            RemoteSpec {
                name: "oauthlife_renamed".into(),
                url: srv_b.mcp_url(),
                auth: RemoteAuth::OAuth {
                    client_id: None,
                    scopes: Vec::new(),
                },
                headers: BTreeMap::new(),
            },
            RemoteSecretChange::Clear,
        )
        .unwrap();
    assert!(!moved.has_secret);
    assert!(live_a.is_closed());
    assert!(secrets.snapshot().is_empty());
    assert!(store.list_allowlist().unwrap().is_empty());
    assert!(matches!(
        store.connect("oauth.life", Limits::default()).await,
        Err(RemoteError::MissingSecret(_))
    ));

    // Login against `srv_b`, allowlist a tool, then remove server -> everything purged!
    store
        .login_oauth("oauth.life", OAuthLoginOptions::default(), &opener)
        .await
        .unwrap();
    let live_b = store
        .connect("oauth.life", Limits::default())
        .await
        .unwrap();
    store.allow(&srv_b.mcp_url(), "oauth_echo").unwrap();
    assert_eq!(secrets.snapshot().len(), 1);
    assert_eq!(store.list_allowlist().unwrap().len(), 1);

    assert!(store.remove_server("oauth.life").unwrap());
    assert!(live_b.is_closed());
    assert!(secrets.snapshot().is_empty());
    assert!(store.list_allowlist().unwrap().is_empty());
    assert!(store.list_servers().unwrap().is_empty());
}
