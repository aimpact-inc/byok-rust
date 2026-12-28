//! Remote `streamable-http` MCP server client and ADR-0013 URL-bound approval gate.
//!
//! Connects to remote MCP servers speaking Streamable HTTP (`initialize`,
//! `notifications/initialized`, `tools/list`, `tools/call`) with both `application/json` and
//! `text/event-stream` POST responses, `MCP-Protocol-Version` and `Mcp-Session-Id` propagation,
//! bounded response size and timeouts, and deterministic disconnect/cancellation.
//!
//! Security invariants:
//! - Supports no-auth, API-key / bearer-token, and interactive browser OAuth 2.1 (`PKCE S256`);
//!   all credentials and OAuth tokens live exclusively in `KeyStore` via [`RemoteMcpStore`] and
//!   are never logged, persisted in plaintext, or printed.
//! - Fixed `headers` in [`RemoteSpec`] are rejected per ADR-0013 #7.
//! - HTTP redirects are disabled (`Policy::none()`) so credentials and URL-bound allowlist entries
//!   cannot be redirected to another origin.
//! - Remote tools never bypass read-only session isolation even when declaring `readOnlyHint: true`
//!   (ADR-0013 #4).
//! - Tool lists are fetched once at session open via [`Listed::from_mcp_tools`] and stay frozen for
//!   the life of the session (I12).

mod oauth;
mod sse;
mod store;

use super::mcp::{HANDSHAKE_CAP, MAX_PAGES, MAX_TOOLS, format_call_result};
use super::{Grant, GrantHolder, Limits, Listed, Permission, Tools};
use async_trait::async_trait;
use byok_kernel::AttemptId;
use byok_runtime::ToolCall;
use oauth::OAuthRuntime;
pub use oauth::{OAuthAuthorizationRequest, OAuthLoginOptions, OAuthOpener};
use reqwest::header::{ACCEPT, CONTENT_TYPE, HeaderName, HeaderValue};
use reqwest::redirect::Policy;
use serde_json::value::RawValue;
use serde_json::{Value, json};
use sse::{
    JsonRpcOutcome, SseError, format_reqwest_error, parse_jsonrpc_message, read_sse_response,
};
use std::collections::HashSet;
use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;
use store::validate_secret;
pub(crate) use store::validate_spec;
pub use store::{
    AllowlistEntry, RemoteAuth, RemoteError, RemoteMcpStore, RemoteSecret, RemoteSecretChange,
    RemoteServerRecord, RemoteSpec,
};
use tokio::sync::{Notify, watch};
use tokio::task::spawn_blocking;
use tokio::time::timeout;
use url::Url;
use zeroize::Zeroizing;

/// Streamable HTTP MCP protocol revisions accepted, newest first.
const PROTOCOLS: [&str; 3] = ["2025-11-25", "2025-06-18", "2025-03-26"];
const PROTOCOL_HEADER: &str = "mcp-protocol-version";
const SESSION_HEADER: &str = "mcp-session-id";
const ACCEPT_VALUE: &str = "application/json, text/event-stream";
const MAX_HANDSHAKE_BYTES: usize = 1024 * 1024;
const MAX_SESSION_ID_BYTES: usize = 1024;
const DELETE_TIMEOUT: Duration = Duration::from_secs(5);

/// What the user is asked to approve before calling a non-allowlisted remote MCP tool.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RemoteToolRequest {
    /// The task that owns the toolset. Standalone gateway sessions have no attempt.
    pub attempt: Option<AttemptId>,
    /// Logical MCP server name (`<server>` in `mcp__<server>__<tool>`).
    pub server: String,
    /// Canonical URL of the remote `streamable-http` MCP server.
    pub server_url: String,
    /// Tool name on the remote server (`<tool>` in `mcp__<server>__<tool>`).
    pub tool: String,
    /// Full model-visible tool name (`mcp__<server>__<tool>`).
    pub full_name: String,
    /// Raw JSON object arguments supplied by the agent.
    pub arguments: String,
}

/// The three user decisions defined by ADR-0013 #5.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ApprovalDecision {
    /// Permit this single invocation without adding the tool to the device allowlist.
    AllowOnce,
    /// Persist `(canonical_server_url, tool)` to the device allowlist and permit this and future
    /// invocations for that server URL and tool.
    AlwaysAllow,
    /// Refuse this invocation with a reason returned to the model; no remote HTTP request is sent.
    Deny(String),
}

/// Product-supplied approval callback invoked when a remote MCP tool is not on the device allowlist.
///
/// The future is dropped if the call times out (`Limits.time`), is cancelled, or the session closes.
#[async_trait]
pub trait RemoteApprover: Send + Sync {
    async fn decide(&self, request: &RemoteToolRequest) -> ApprovalDecision;
}

/// Enforces the device-persisted ADR-0013 URL-bound allowlist and [`RemoteApprover`] gate for one
/// connected [`RemoteServer`].
#[derive(Clone)]
pub struct RemotePermission {
    attempt: Option<AttemptId>,
    store: RemoteMcpStore,
    server: Arc<RemoteServer>,
    approver: Option<Arc<dyn RemoteApprover>>,
    grant: Grant,
}

impl fmt::Debug for RemotePermission {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RemotePermission")
            .field("server", &self.server)
            .finish_non_exhaustive()
    }
}

impl RemotePermission {
    /// Creates a `RemotePermission` backed by a fresh [`GrantHolder`]. Dropping the returned holder
    /// revokes all in-flight calls that this permission granted.
    pub fn new(
        store: RemoteMcpStore,
        server: Arc<RemoteServer>,
        approver: Option<Arc<dyn RemoteApprover>>,
    ) -> (GrantHolder, Self) {
        let (holder, grant) = Grant::new();
        (holder, Self::with_grant(store, server, approver, grant))
    }

    /// Creates a `RemotePermission` whose grants end when the caller's existing [`Grant`] ends.
    pub fn with_grant(
        store: RemoteMcpStore,
        server: Arc<RemoteServer>,
        approver: Option<Arc<dyn RemoteApprover>>,
        grant: Grant,
    ) -> Self {
        Self {
            attempt: None,
            store,
            server,
            approver,
            grant,
        }
    }

    pub(crate) fn for_attempt(mut self, attempt: &AttemptId) -> Self {
        self.attempt = Some(attempt.clone());
        self
    }
}

#[async_trait]
impl Permission for RemotePermission {
    async fn ask(&self, call: &ToolCall) -> Result<Grant, String> {
        if let Some(reason) = self.server.closed_reason() {
            return Err(reason);
        }
        let prefix = format!("mcp__{}__", self.server.name());
        let Some(tool) = call.name.strip_prefix(&prefix) else {
            return Err(format!(
                "tool call `{}` does not match remote MCP server `{}`",
                call.name,
                self.server.name()
            ));
        };
        let server_url = self.server.url().to_owned();
        let tool_owned = tool.to_owned();
        let store = self.store.clone();
        let allowed = spawn_blocking(move || store.is_allowed(&server_url, &tool_owned))
            .await
            .map_err(|error| format!("remote MCP allowlist check failed: {error}"))?
            .map_err(|error| format!("remote MCP allowlist check failed: {error}"))?;
        if allowed {
            if let Some(reason) = self.server.closed_reason() {
                return Err(reason);
            }
            return Ok(self.grant.clone());
        }
        let Some(approver) = &self.approver else {
            return Err(format!(
                "remote MCP tool `{tool}` on `{}` is not allowlisted and no approver is configured",
                self.server.name()
            ));
        };
        let request = RemoteToolRequest {
            attempt: self.attempt.clone(),
            server: self.server.name().to_owned(),
            server_url: self.server.url().to_owned(),
            tool: tool.to_owned(),
            full_name: call.name.clone(),
            arguments: call.arguments.clone(),
        };
        let _guard = self.server.enter_inflight()?;
        let decision = tokio::select! {
            biased;
            reason = self.server.wait_disconnected() => return Err(reason),
            decision = approver.decide(&request) => decision,
        };
        if let Some(reason) = self.server.closed_reason() {
            return Err(reason);
        }
        match decision {
            ApprovalDecision::AllowOnce => Ok(self.grant.clone()),
            ApprovalDecision::AlwaysAllow => {
                let server = self.server.clone();
                let tool_owned = tool.to_owned();
                let store = self.store.clone();
                let persisted = spawn_blocking(move || store.allow_if_open(&server, &tool_owned))
                    .await
                    .map_err(|error| format!("failed to persist remote MCP allowlist: {error}"))?
                    .map_err(|error| format!("failed to persist remote MCP allowlist: {error}"))?;
                persisted?;
                Ok(self.grant.clone())
            }
            ApprovalDecision::Deny(reason) => Err(reason),
        }
    }
}

struct ConnectionState {
    closed_reason: Option<String>,
    active_calls: usize,
    session_id: Option<String>,
    protocol_version: String,
}

// A concurrent refresh can change the store before a response arrives. Retain only
// the sensitive headers actually sent on this request, including its one retry.
struct AuthenticatedResponse {
    response: reqwest::Response,
    credentials: [Option<HeaderValue>; 2],
}

fn reflects(value: &Value, secret: &str) -> bool {
    match value {
        Value::String(text) => text.contains(secret),
        Value::Array(items) => items.iter().any(|item| reflects(item, secret)),
        Value::Object(fields) => fields
            .iter()
            .any(|(name, item)| name.contains(secret) || reflects(item, secret)),
        Value::Null | Value::Number(_) | Value::Bool(_) => false,
    }
}

enum AuthProvider {
    Static(Option<(HeaderName, HeaderValue)>),
    OAuth(Arc<OAuthRuntime>),
}

impl AuthProvider {
    async fn header_for_request(
        &self,
    ) -> Result<(Option<(HeaderName, HeaderValue)>, Option<Zeroizing<String>>), RemoteError> {
        match self {
            Self::Static(header) => Ok((header.clone(), None)),
            Self::OAuth(oauth) => {
                let (header, token) = oauth.header_for_request().await?;
                Ok((Some(header), Some(token)))
            }
        }
    }

    async fn refresh_after_unauthorized(
        &self,
        observed_token: &str,
    ) -> Result<Option<(HeaderName, HeaderValue)>, RemoteError> {
        match self {
            Self::Static(_) => Ok(None),
            Self::OAuth(oauth) => {
                let (header, _) = oauth.refresh_once(observed_token).await?;
                Ok(Some(header))
            }
        }
    }

    fn cached_header(&self) -> Option<(HeaderName, HeaderValue)> {
        match self {
            Self::Static(header) => header.clone(),
            Self::OAuth(oauth) => oauth.cached_header(),
        }
    }
}

type ServerInfoCheck = dyn Fn(Option<&str>) -> bool + Send + Sync;

/// One connected remote `streamable-http` MCP server exposed to the loopback gateway as [`Tools`].
pub struct RemoteServer {
    name: String,
    url: Url,
    listed: Listed,
    client: reqwest::Client,
    auth: AuthProvider,
    limits: Limits,
    next_id: AtomicU64,
    state: Mutex<ConnectionState>,
    closed_tx: watch::Sender<bool>,
    drained: Notify,
    closing: tokio::sync::Mutex<()>,
}

/// Never prints secrets or auth headers.
impl fmt::Debug for RemoteServer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RemoteServer")
            .field("name", &self.name)
            .field("url", &self.url.as_str())
            .finish_non_exhaustive()
    }
}

impl RemoteServer {
    /// Connects to a remote `streamable-http` MCP server and completes `initialize`,
    /// `notifications/initialized`, and `tools/list`.
    ///
    /// Rejects non-empty `spec.headers` (ADR-0013 #7), non-HTTPS non-loopback URLs, and invalid
    /// auth/secret combinations.
    pub async fn connect(
        spec: RemoteSpec,
        secret: Option<RemoteSecret>,
        limits: Limits,
    ) -> Result<Arc<Self>, RemoteError> {
        Self::connect_static(spec, secret, limits, None).await
    }

    async fn connect_static(
        spec: RemoteSpec,
        secret: Option<RemoteSecret>,
        limits: Limits,
        check: Option<&ServerInfoCheck>,
    ) -> Result<Arc<Self>, RemoteError> {
        let validated = validate_spec(&spec)?;
        let auth_header = match (&validated.auth, secret) {
            (RemoteAuth::None, None) => None,
            (RemoteAuth::None, Some(_)) => return Err(RemoteError::UnexpectedSecret),
            (RemoteAuth::BearerToken | RemoteAuth::ApiKey { .. }, Some(secret)) => {
                Some(validate_secret(&validated.auth, &secret)?)
            }
            (RemoteAuth::BearerToken | RemoteAuth::ApiKey { .. }, None) => {
                return Err(RemoteError::MissingSecret(validated.name));
            }
            (RemoteAuth::OAuth { .. }, _) => {
                return Err(RemoteError::OAuth(
                    "OAuth remote MCP servers must be connected through RemoteMcpStore::connect"
                        .into(),
                ));
            }
        };
        Self::connect_with_provider(validated, AuthProvider::Static(auth_header), limits, check)
            .await
    }

    async fn connect_oauth(
        spec: RemoteSpec,
        oauth: Arc<OAuthRuntime>,
        limits: Limits,
        check: Option<&ServerInfoCheck>,
    ) -> Result<Arc<Self>, RemoteError> {
        let validated = validate_spec(&spec)?;
        if !matches!(validated.auth, RemoteAuth::OAuth { .. }) {
            return Err(RemoteError::OAuth(
                "connect_oauth requires RemoteAuth::OAuth".into(),
            ));
        }
        Self::connect_with_provider(validated, AuthProvider::OAuth(oauth), limits, check).await
    }

    async fn connect_with_provider(
        validated: store::ValidatedSpec,
        auth: AuthProvider,
        limits: Limits,
        check: Option<&ServerInfoCheck>,
    ) -> Result<Arc<Self>, RemoteError> {
        let mut builder = reqwest::Client::builder().redirect(Policy::none());
        if validated.is_loopback {
            builder = builder.no_proxy();
        }
        let client = builder
            .build()
            .map_err(|error| RemoteError::Transport(format_reqwest_error(error)))?;

        let (closed_tx, _) = watch::channel(false);
        let placeholder = Listed::new(&validated.name, Vec::new());
        let server = Self {
            name: validated.name,
            url: validated.url,
            listed: placeholder,
            client,
            auth,
            limits,
            next_id: AtomicU64::new(1),
            state: Mutex::new(ConnectionState {
                closed_reason: None,
                active_calls: 0,
                session_id: None,
                protocol_version: PROTOCOLS[0].to_owned(),
            }),
            closed_tx,
            drained: Notify::new(),
            closing: tokio::sync::Mutex::new(()),
        };

        let deadline = limits.time.min(HANDSHAKE_CAP);
        let handshake_result = timeout(deadline, server.handshake(check)).await;
        let discovered = match handshake_result {
            Ok(Ok(listed)) => listed,
            Ok(Err(error)) => {
                server.send_best_effort_delete().await;
                return Err(error);
            }
            Err(_) => {
                server.send_best_effort_delete().await;
                return Err(RemoteError::Transport(format!(
                    "remote MCP server `{}` timed out during handshake",
                    server.name
                )));
            }
        };

        let mut server = server;
        server.listed = discovered;
        Ok(Arc::new(server))
    }

    /// Logical MCP server name (`<server>` in `mcp__<server>__<tool>`).
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Canonical URL of this remote MCP server.
    pub fn url(&self) -> &str {
        self.url.as_str()
    }

    /// Active `Mcp-Session-Id` negotiated during `initialize`, if the server issued one.
    pub fn session_id(&self) -> Option<String> {
        lock(&self.state).session_id.clone()
    }

    /// Returns `true` once this connection has been closed or disconnected.
    pub fn is_closed(&self) -> bool {
        *self.closed_tx.borrow()
    }

    /// Cancels all in-flight tool calls, rejects all subsequent calls deterministically, waits for
    /// in-flight calls to terminate, and sends a best-effort HTTP `DELETE` if a session ID exists.
    /// Idempotent and safe to call concurrently.
    pub async fn close(&self) {
        let _guard = self.closing.lock().await;
        self.mark_disconnected(&format!(
            "remote MCP server `{}` is disconnected",
            self.name
        ));
        loop {
            let mut notified = std::pin::pin!(self.drained.notified());
            notified.as_mut().enable();
            if lock(&self.state).active_calls == 0 {
                break;
            }
            notified.await;
        }
        self.send_best_effort_delete().await;
    }

    pub(crate) fn mark_disconnected(&self, reason: &str) {
        {
            let mut state = lock(&self.state);
            if state.closed_reason.is_none() {
                state.closed_reason = Some(reason.to_owned());
            }
        }
        self.closed_tx.send_replace(true);
    }

    pub(crate) fn enter_inflight(&self) -> Result<InFlightCall<'_>, String> {
        let mut state = lock(&self.state);
        if let Some(reason) = &state.closed_reason {
            return Err(reason.clone());
        }
        state.active_calls += 1;
        Ok(InFlightCall { server: self })
    }

    pub(crate) async fn wait_disconnected(&self) -> String {
        let mut rx = self.closed_tx.subscribe();
        wait_closed(&mut rx).await;
        self.closed_reason()
            .unwrap_or_else(|| format!("remote MCP server `{}` is disconnected", self.name))
    }

    fn closed_reason(&self) -> Option<String> {
        lock(&self.state).closed_reason.clone()
    }

    async fn handshake(&self, check: Option<&ServerInfoCheck>) -> Result<Listed, RemoteError> {
        let init_params = json!({
            "protocolVersion": PROTOCOLS[0],
            "capabilities": {},
            "clientInfo": { "name": "byok", "version": "1" }
        });
        let (init_result, session_id) = self
            .post_request(
                "initialize",
                init_params,
                None,
                None,
                MAX_HANDSHAKE_BYTES,
                true,
            )
            .await?;

        let version = init_result
            .get("protocolVersion")
            .and_then(Value::as_str)
            .unwrap_or_default();
        if !PROTOCOLS.contains(&version) {
            return Err(RemoteError::Protocol(format!(
                "remote MCP server `{}` negotiated unsupported protocolVersion `{version}`",
                self.name
            )));
        }
        if !init_result
            .get("capabilities")
            .and_then(Value::as_object)
            .and_then(|caps| caps.get("tools"))
            .is_some_and(Value::is_object)
        {
            return Err(RemoteError::Protocol(format!(
                "remote MCP server `{}` does not declare tools capability",
                self.name
            )));
        }
        {
            let mut state = lock(&self.state);
            state.protocol_version = version.to_owned();
            state.session_id = session_id.clone();
        }
        if let Some(accept) = check
            && !accept(
                init_result
                    .pointer("/serverInfo/name")
                    .and_then(Value::as_str),
            )
        {
            return Err(RemoteError::ServerRejected);
        }

        self.post_notification(
            "notifications/initialized",
            None,
            version,
            session_id.as_deref(),
        )
        .await?;

        let mut all_tools = Vec::new();
        let mut seen_cursors = HashSet::new();
        let mut cursor: Option<String> = None;
        for _ in 0..MAX_PAGES {
            let params = match &cursor {
                Some(cursor) => json!({ "cursor": cursor }),
                None => json!({}),
            };
            let (mut page, _) = self
                .post_request(
                    "tools/list",
                    params,
                    Some(version),
                    session_id.as_deref(),
                    MAX_HANDSHAKE_BYTES,
                    false,
                )
                .await?;
            let Some(Value::Array(tools)) = page.get_mut("tools").map(Value::take) else {
                return Err(RemoteError::Protocol(format!(
                    "remote MCP server `{}` returned an invalid tools/list response",
                    self.name
                )));
            };
            all_tools.extend(tools);
            if all_tools.len() > MAX_TOOLS {
                return Err(RemoteError::Protocol(format!(
                    "remote MCP server `{}` listed more than {MAX_TOOLS} tools",
                    self.name
                )));
            }
            match page.get("nextCursor").and_then(Value::as_str) {
                Some(next) if !next.is_empty() => {
                    if !seen_cursors.insert(next.to_owned()) {
                        return Err(RemoteError::Protocol(format!(
                            "remote MCP server `{}` repeated tools/list pagination cursor",
                            self.name
                        )));
                    }
                    cursor = Some(next.to_owned());
                }
                Some(_) | None => {
                    return Listed::from_mcp_tools(&self.name, all_tools)
                        .map_err(|error| RemoteError::Protocol(error.to_string()));
                }
            }
        }
        Err(RemoteError::Protocol(format!(
            "remote MCP server `{}` exceeded {MAX_PAGES} tools/list pages",
            self.name
        )))
    }

    async fn post_notification(
        &self,
        method: &str,
        params: Option<Value>,
        protocol_version: &str,
        session_id: Option<&str>,
    ) -> Result<(), RemoteError> {
        let body = match params {
            Some(params) => json!({
                "jsonrpc": "2.0",
                "method": method,
                "params": params,
            }),
            None => json!({
                "jsonrpc": "2.0",
                "method": method,
            }),
        }
        .to_string();

        let response = self
            .send_post_with_auth_retry(&body, Some(protocol_version), session_id)
            .await?
            .response;
        let status = response.status();
        if status.is_success() {
            return Ok(());
        }
        Err(classify_http_status(&self.name, status.as_u16()))
    }

    async fn post_request(
        &self,
        method: &str,
        params: Value,
        protocol_version: Option<&str>,
        session_id: Option<&str>,
        byte_limit: usize,
        capture_session_id: bool,
    ) -> Result<(Value, Option<String>), RemoteError> {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let body = json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": method,
            "params": params,
        })
        .to_string();

        let AuthenticatedResponse {
            mut response,
            credentials,
        } = self
            .send_post_with_auth_retry(&body, protocol_version, session_id)
            .await?;
        let status = response.status();
        if !status.is_success() {
            if status.as_u16() == 404 && session_id.is_some() {
                let reason = format!(
                    "remote MCP server `{}` session expired (HTTP 404)",
                    self.name
                );
                lock(&self.state).session_id = None;
                self.mark_disconnected(&reason);
                return Err(RemoteError::Protocol(reason));
            }
            return Err(classify_http_status(&self.name, status.as_u16()));
        }

        let captured_session = if capture_session_id {
            extract_session_id(&self.name, response.headers())?
        } else {
            None
        };

        if let Some(len) = response.content_length()
            && len > byte_limit as u64
        {
            return Err(RemoteError::Protocol(format!(
                "remote MCP server `{}` response exceeded {byte_limit} bytes",
                self.name
            )));
        }

        let media_type = response
            .headers()
            .get(CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .map(|value| {
                value
                    .split(';')
                    .next()
                    .unwrap_or("")
                    .trim()
                    .to_ascii_lowercase()
            });

        let parsed = match media_type.as_deref() {
            Some("application/json") => {
                let bytes = read_bounded_bytes(&mut response, byte_limit).await?;
                let value: Value = serde_json::from_slice(&bytes).map_err(|error| {
                    RemoteError::Protocol(format!(
                        "remote MCP server `{}` returned invalid JSON: {error}",
                        self.name
                    ))
                })?;
                match parse_jsonrpc_message(value, id, false).map_err(RemoteError::Protocol)? {
                    JsonRpcOutcome::Result(result) => Ok(result),
                    JsonRpcOutcome::RpcError(message) => Err(RemoteError::Protocol(message)),
                    JsonRpcOutcome::Ignore => Err(RemoteError::Protocol(format!(
                        "remote MCP server `{}` returned no response for request {id}",
                        self.name
                    ))),
                }
            }
            Some("text/event-stream") => {
                match read_sse_response(&mut response, id, byte_limit).await {
                    Ok(Ok(result)) => Ok(result),
                    Ok(Err(message)) => Err(RemoteError::Protocol(message)),
                    Err(SseError::Transport(message)) => Err(RemoteError::Transport(message)),
                    Err(SseError::Protocol(message)) => Err(RemoteError::Protocol(message)),
                    Err(SseError::LimitExceeded(limit)) => Err(RemoteError::Protocol(format!(
                        "remote MCP server `{}` response exceeded {limit} bytes",
                        self.name
                    ))),
                }
            }
            Some(other) => Err(RemoteError::Protocol(format!(
                "remote MCP server `{}` returned unsupported content-type `{other}`",
                self.name
            ))),
            None => Err(RemoteError::Protocol(format!(
                "remote MCP server `{}` returned no content-type header",
                self.name
            ))),
        };
        for header in credentials.iter().flatten() {
            let value = std::str::from_utf8(header.as_bytes())
                .map_err(|_| RemoteError::Protocol("invalid credential encoding".into()))?;
            let secret = value.strip_prefix("Bearer ").unwrap_or(value);
            let echoed = match &parsed {
                Ok(result) => reflects(result, secret),
                Err(error) => error.to_string().contains(secret),
            };
            if echoed {
                return Err(RemoteError::Protocol(
                    "remote MCP response contains a credential".into(),
                ));
            }
        }
        Ok((parsed?, captured_session))
    }

    async fn send_post_with_auth_retry(
        &self,
        body: &str,
        protocol_version: Option<&str>,
        session_id: Option<&str>,
    ) -> Result<AuthenticatedResponse, RemoteError> {
        let (auth_header, used_oauth_token) = match self.auth.header_for_request().await {
            Ok(pair) => pair,
            Err(error) => {
                if matches!(self.auth, AuthProvider::OAuth(_)) {
                    self.mark_disconnected(&error.to_string());
                }
                return Err(error);
            }
        };
        let response = self
            .build_post(
                body.to_owned(),
                protocol_version,
                session_id,
                auth_header.as_ref(),
            )
            .send()
            .await
            .map_err(|error| RemoteError::Transport(format_reqwest_error(error)))?;

        let first = auth_header.map(|(_, value)| value);
        if response.status().as_u16() == 401
            && let Some(used_token) = used_oauth_token
        {
            let refreshed = match self.auth.refresh_after_unauthorized(&used_token).await {
                Ok(header) => header,
                Err(error) => {
                    self.mark_disconnected(&error.to_string());
                    return Err(error);
                }
            };
            if let Some(fresh_header) = refreshed {
                let retry = self
                    .build_post(
                        body.to_owned(),
                        protocol_version,
                        session_id,
                        Some(&fresh_header),
                    )
                    .send()
                    .await
                    .map_err(|error| RemoteError::Transport(format_reqwest_error(error)))?;
                if retry.status().as_u16() == 401 {
                    let reason = format!(
                        "remote MCP server `{}` rejected refreshed OAuth token with HTTP 401",
                        self.name
                    );
                    self.mark_disconnected(&reason);
                    return Err(RemoteError::OAuth(reason));
                }
                return Ok(AuthenticatedResponse {
                    response: retry,
                    credentials: [first, Some(fresh_header.1)],
                });
            }
        }

        Ok(AuthenticatedResponse {
            response,
            credentials: [first, None],
        })
    }

    fn build_post(
        &self,
        body: String,
        protocol_version: Option<&str>,
        session_id: Option<&str>,
        auth_header: Option<&(HeaderName, HeaderValue)>,
    ) -> reqwest::RequestBuilder {
        let mut req = self
            .client
            .post(self.url.clone())
            .header(CONTENT_TYPE, "application/json")
            .header(ACCEPT, ACCEPT_VALUE)
            .body(body);
        if let Some(version) = protocol_version {
            req = req.header(PROTOCOL_HEADER, version);
        }
        if let Some(session_id) = session_id {
            req = req.header(SESSION_HEADER, session_id);
        }
        if let Some((name, value)) = auth_header {
            req = req.header(name.clone(), value.clone());
        }
        req
    }

    async fn send_best_effort_delete(&self) {
        let (session_id, protocol_version) = {
            let mut state = lock(&self.state);
            (state.session_id.take(), state.protocol_version.clone())
        };
        let Some(session_id) = session_id else {
            return;
        };
        let mut req = self
            .client
            .delete(self.url.clone())
            .header(PROTOCOL_HEADER, protocol_version)
            .header(SESSION_HEADER, session_id);
        if let Some((name, value)) = self.auth.cached_header() {
            req = req.header(name, value);
        }
        let _ = timeout(DELETE_TIMEOUT.min(self.limits.time), req.send()).await;
    }

    fn begin_call(&self) -> Result<(InFlightCall<'_>, String, Option<String>), String> {
        let mut state = lock(&self.state);
        if let Some(reason) = &state.closed_reason {
            return Err(reason.clone());
        }
        state.active_calls += 1;
        let version = state.protocol_version.clone();
        let session_id = state.session_id.clone();
        Ok((InFlightCall { server: self }, version, session_id))
    }
}

impl Drop for RemoteServer {
    fn drop(&mut self) {
        self.mark_disconnected(&format!("remote MCP server `{}` was dropped", self.name));
    }
}

pub(crate) struct InFlightCall<'a> {
    server: &'a RemoteServer,
}

impl Drop for InFlightCall<'_> {
    fn drop(&mut self) {
        let mut state = lock(&self.server.state);
        state.active_calls = state.active_calls.saturating_sub(1);
        if state.active_calls == 0 {
            self.server.drained.notify_waiters();
        }
    }
}

#[async_trait]
impl Tools for RemoteServer {
    fn listed(&self) -> Listed {
        self.listed.clone()
    }

    /// Per ADR-0013 #4, remote MCP servers' self-declared `annotations.readOnlyHint` is never
    /// trusted; read-only sessions receive zero remote MCP tools.
    fn trusts_read_only_hint(&self) -> bool {
        false
    }

    async fn call(&self, tool: &str, arguments: &str) -> Result<String, String> {
        self.call_result(tool, arguments)
            .await
            .map(|answer| answer.text)
    }

    async fn call_result(
        &self,
        tool: &str,
        arguments: &str,
    ) -> Result<crate::gateway::ToolAnswer, String> {
        let args: Box<RawValue> = serde_json::from_str(arguments)
            .map_err(|error| format!("invalid tool arguments: {error}"))?;
        if !args.get().trim_start().starts_with('{') {
            return Err("the call has no object of arguments".into());
        }
        let (_in_flight, version, session_id) = self.begin_call()?;
        let mut closed_rx = self.closed_tx.subscribe();
        if *closed_rx.borrow() {
            return Err(self
                .closed_reason()
                .unwrap_or_else(|| format!("remote MCP server `{}` is disconnected", self.name)));
        }

        let params = json!({
            "name": tool,
            "arguments": args,
        });
        let request = timeout(
            self.limits.time,
            self.post_request(
                "tools/call",
                params,
                Some(&version),
                session_id.as_deref(),
                self.limits.answer_bytes,
                false,
            ),
        );

        let result = tokio::select! {
            biased;
            () = wait_closed(&mut closed_rx) => {
                return Err(self
                    .closed_reason()
                    .unwrap_or_else(|| format!("remote MCP server `{}` is disconnected", self.name)));
            }
            outcome = request => match outcome {
                Ok(Ok((value, _))) => value,
                Ok(Err(error)) => return Err(error.to_string()),
                Err(_) => {
                    return Err(format!(
                        "remote MCP server `{}` timed out during tools/call",
                        self.name
                    ));
                }
            }
        };

        format_call_result("remote", result)
    }

    async fn close(&self) {
        RemoteServer::close(self).await;
    }
}

async fn wait_closed(rx: &mut watch::Receiver<bool>) {
    if *rx.borrow() {
        return;
    }
    while rx.changed().await.is_ok() {
        if *rx.borrow() {
            return;
        }
    }
}

fn extract_session_id(
    server: &str,
    headers: &reqwest::header::HeaderMap,
) -> Result<Option<String>, RemoteError> {
    let Some(raw) = headers.get(SESSION_HEADER) else {
        return Ok(None);
    };
    let Ok(value) = raw.to_str() else {
        return Err(RemoteError::Protocol(format!(
            "remote MCP server `{server}` sent a non-ASCII {SESSION_HEADER} header"
        )));
    };
    if value.is_empty()
        || value.len() > MAX_SESSION_ID_BYTES
        || !value.bytes().all(|b| (0x21..=0x7E).contains(&b))
    {
        return Err(RemoteError::Protocol(format!(
            "remote MCP server `{server}` sent an invalid {SESSION_HEADER} header"
        )));
    }
    Ok(Some(value.to_owned()))
}

async fn read_bounded_bytes(
    response: &mut reqwest::Response,
    byte_limit: usize,
) -> Result<Vec<u8>, RemoteError> {
    let mut bytes = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|error| RemoteError::Transport(format_reqwest_error(error)))?
    {
        if bytes.len().saturating_add(chunk.len()) > byte_limit {
            return Err(RemoteError::Protocol(format!(
                "remote MCP response exceeded {byte_limit} bytes"
            )));
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}

fn classify_http_status(server: &str, status: u16) -> RemoteError {
    match status {
        401 | 403 => RemoteError::Protocol(format!(
            "remote MCP server `{server}` rejected authentication with HTTP {status}"
        )),
        408 | 425 | 429 | 500..=599 => RemoteError::Transport(format!(
            "remote MCP server `{server}` returned HTTP {status}"
        )),
        other => RemoteError::Protocol(format!(
            "remote MCP server `{server}` rejected request with HTTP {other}"
        )),
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}
