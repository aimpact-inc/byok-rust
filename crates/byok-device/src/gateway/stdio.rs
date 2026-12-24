//! Local stdio MCP servers launched and supervised by the device gateway.
//!
//! Each server runs inside a [`ProcessTrees`] tree with `env_clear()` and only the environment
//! variables explicitly declared in [`StdioSpec::env`]. No ambient device or agent environment
//! variables are inherited. Ending the session proves the entire process tree has exited; if the
//! device process is killed abruptly, Windows Job Objects terminate the tree immediately and
//! Unix restarts reap recorded orphans during [`crate::home::DeviceRoot::recover`].

use super::{Grant, GrantHolder, Limits, Listed, Permission, Tools};
use crate::home::Homes;
use crate::restart::{Restart, RestartNeeded};
use async_trait::async_trait;
use byok_platform::process_tree::{OwnedTree, Pipes, ProcessTrees, Root};
use byok_runtime::{OpenError, StillRunning, ToolCall, ToolGate, Verdict};
use serde_json::value::RawValue;
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::ffi::OsString;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;
use std::{fmt, io};
use tokio::io::{AsyncBufReadExt as _, AsyncReadExt as _, AsyncWriteExt as _, BufReader};
use tokio::process::{ChildStderr, ChildStdin, ChildStdout};
use tokio::sync::{mpsc, oneshot};
use tokio::task::{JoinSet, spawn_blocking};
use tokio::time::timeout;

/// Official MCP protocol revisions accepted on stdio, newest first.
const PROTOCOLS: [&str; 4] = ["2025-11-25", "2025-06-18", "2025-03-26", "2024-11-05"];
const MAX_FRAME_BYTES: usize = 4 * 1024 * 1024;
const MAX_OBSERVATION_BYTES: usize = 1024 * 1024;
const MAX_STDERR_BYTES: usize = 8 * 1024;
const MAX_TOOLS: usize = 128;
const MAX_PAGES: usize = 128;
const WRITER_QUEUE: usize = 128;
const HANDSHAKE_CAP: Duration = Duration::from_secs(30);
const END_WITHIN: Duration = Duration::from_secs(10);
const MAX_SERVER_NAME_LEN: usize = 56;

/// Specification for one local stdio MCP server launched by the gateway.
#[derive(Clone)]
pub struct StdioSpec {
    /// MCP server name exposed to the agent (`mcp__<name>__<tool>`).
    pub name: String,
    /// Absolute path to the executable.
    pub program: PathBuf,
    /// Command-line arguments passed to the executable.
    pub args: Vec<OsString>,
    /// Complete explicit environment passed to the child process. Nothing from the device's own
    /// environment is inherited.
    pub env: BTreeMap<OsString, OsString>,
    /// Working directory for the child process.
    pub cwd: PathBuf,
}

/// Omits arguments and environment values because either may carry user secrets.
impl fmt::Debug for StdioSpec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StdioSpec")
            .field("name", &self.name)
            .field("program", &self.program)
            .field("cwd", &self.cwd)
            .finish_non_exhaustive()
    }
}

/// Classifies stdio startup errors into permanent protocol/config faults vs retryable environment
/// failures so admission can decide retryability cleanly.
#[derive(Clone, Debug)]
pub(crate) struct StdioStartError {
    pub message: String,
    pub retryable: bool,
}

impl StdioStartError {
    fn authority(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            retryable: false,
        }
    }

    fn transport(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            retryable: true,
        }
    }
}

impl From<StdioStartError> for OpenError {
    fn from(error: StdioStartError) -> Self {
        OpenError::Failed(error.message)
    }
}

/// Adapts a [`ToolGate`] into a gateway [`Permission`] so any runtime calling the gateway
/// (including runtimes without a built-in `ToolGate`) has every MCP tool call checked before
/// execution.
#[derive(Clone)]
pub struct GatePermission {
    gate: Arc<dyn ToolGate>,
    grant: Grant,
}

impl fmt::Debug for GatePermission {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GatePermission").finish_non_exhaustive()
    }
}

impl GatePermission {
    /// Creates a `GatePermission` backed by a fresh [`GrantHolder`]. Dropping the returned holder
    /// revokes all in-flight calls that this permission granted.
    pub fn new(gate: Arc<dyn ToolGate>) -> (GrantHolder, Self) {
        let (holder, grant) = Grant::new();
        (holder, Self { gate, grant })
    }

    /// Creates a `GatePermission` whose grants end when the caller's existing [`Grant`] ends.
    pub fn with_grant(gate: Arc<dyn ToolGate>, grant: Grant) -> Self {
        Self { gate, grant }
    }
}

#[async_trait]
impl Permission for GatePermission {
    async fn ask(&self, call: &ToolCall) -> Result<Grant, String> {
        match self.gate.authorize(call).await {
            Verdict::Allow => Ok(self.grant.clone()),
            Verdict::Deny { reason } => Err(reason),
        }
    }
}

type PendingReply = oneshot::Receiver<Result<Value, String>>;
type ReplySender = oneshot::Sender<Result<Value, String>>;

#[derive(Default)]
struct State {
    writer: Option<mpsc::Sender<String>>,
    pending: HashMap<u64, ReplySender>,
    closed_reason: Option<String>,
}

/// One running stdio MCP server exposed to the loopback gateway as [`Tools`].
pub struct StdioServer {
    name: String,
    listed: Listed,
    next_id: AtomicU64,
    state: Arc<Mutex<State>>,
    stderr: Arc<Mutex<String>>,
    observing: Arc<AtomicBool>,
    tasks: Mutex<Option<JoinSet<()>>>,
    tree: Mutex<Option<OwnedTree>>,
    closing: tokio::sync::Mutex<()>,
    restart: Restart,
}

impl fmt::Debug for StdioServer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StdioServer")
            .field("name", &self.name)
            .finish_non_exhaustive()
    }
}

impl StdioServer {
    /// Launches a local stdio MCP server under `homes`'s process-tree registry and completes its
    /// `initialize` and `tools/list` handshake.
    pub async fn start(
        homes: &Homes,
        spec: StdioSpec,
        limits: Limits,
    ) -> Result<Arc<Self>, OpenError> {
        Self::start_in(homes.trees(), homes.restart().clone(), spec, limits)
            .await
            .map_err(OpenError::from)
    }

    pub(crate) async fn start_in(
        trees: Arc<ProcessTrees>,
        restart: Restart,
        spec: StdioSpec,
        limits: Limits,
    ) -> Result<Arc<Self>, StdioStartError> {
        validate_server_name(&spec.name)?;
        if !spec.program.is_absolute() {
            return Err(StdioStartError::authority(format!(
                "stdio MCP server `{}` program path must be absolute",
                spec.name
            )));
        }
        if !spec.cwd.is_absolute() {
            return Err(StdioStartError::authority(format!(
                "stdio MCP server `{}` cwd must be absolute",
                spec.name
            )));
        }

        let name = spec.name;
        let root = Root {
            program: spec.program,
            args: spec.args,
            env: spec.env,
            cwd: spec.cwd,
        };
        let (tree, pipes) = spawn_blocking(move || trees.spawn(root))
            .await
            .map_err(|error| {
                StdioStartError::transport(format!(
                    "stdio MCP server `{name}` spawn task failed: {error}"
                ))
            })?
            .map_err(|error| {
                StdioStartError::transport(format!(
                    "stdio MCP server `{name}` failed to start: {error}"
                ))
            })?;

        let (stdin, stdout, stderr) = match into_async_pipes(pipes) {
            Ok(streams) => streams,
            Err(error) => {
                end_tree_blocking(tree, &restart).await;
                return Err(StdioStartError::transport(format!(
                    "stdio MCP server `{name}` pipes could not be opened: {error}"
                )));
            }
        };

        let (write_tx, write_rx) = mpsc::channel(WRITER_QUEUE);
        let state = Arc::new(Mutex::new(State {
            writer: Some(write_tx),
            pending: HashMap::new(),
            closed_reason: None,
        }));
        let stderr_buf = Arc::new(Mutex::new(String::new()));
        let observing = Arc::new(AtomicBool::new(true));

        let mut tasks = JoinSet::new();
        tasks.spawn(write_loop(stdin, write_rx, state.clone(), name.clone()));
        tasks.spawn(drain_stderr(stderr, stderr_buf.clone()));
        tasks.spawn(read_loop(
            BufReader::new(stdout),
            state.clone(),
            stderr_buf.clone(),
            observing.clone(),
            name.clone(),
        ));

        let placeholder = Listed::new(&name, Vec::new());
        let server = Arc::new(Self {
            name: name.clone(),
            listed: placeholder,
            next_id: AtomicU64::new(1),
            state,
            stderr: stderr_buf,
            observing,
            tasks: Mutex::new(Some(tasks)),
            tree: Mutex::new(Some(tree)),
            closing: tokio::sync::Mutex::new(()),
            restart,
        });

        let deadline = limits.time.min(HANDSHAKE_CAP);
        let discovered = match timeout(deadline, server.handshake()).await {
            Ok(Ok(listed)) => listed,
            Ok(Err(error)) => {
                server.close().await;
                return Err(error);
            }
            Err(_) => {
                let tail = server.stderr_snippet();
                server.close().await;
                let suffix = if tail.is_empty() {
                    String::new()
                } else {
                    format!(": {tail}")
                };
                return Err(StdioStartError::transport(format!(
                    "stdio MCP server `{name}` timed out during startup{suffix}"
                )));
            }
        };
        server.observing.store(false, Ordering::Release);

        // `server` has a single owner here; swap in the discovered canonical `Listed`.
        match Arc::try_unwrap(server) {
            Ok(mut inner) => {
                inner.listed = discovered;
                Ok(Arc::new(inner))
            }
            Err(shared) => {
                shared.close().await;
                Err(StdioStartError::transport(format!(
                    "stdio MCP server `{name}` could not finalize tool list"
                )))
            }
        }
    }

    async fn handshake(&self) -> Result<Listed, StdioStartError> {
        let init = json!({
            "protocolVersion": PROTOCOLS[0],
            "capabilities": {},
            "clientInfo": { "name": "byok", "version": "1" }
        });
        let result = self.request("initialize", init).await?;
        let version = result
            .get("protocolVersion")
            .and_then(Value::as_str)
            .unwrap_or_default();
        if !PROTOCOLS.contains(&version) {
            return Err(StdioStartError::authority(format!(
                "stdio MCP server `{}` negotiated unsupported protocolVersion `{version}`",
                self.name
            )));
        }
        if !result
            .get("capabilities")
            .and_then(Value::as_object)
            .and_then(|caps| caps.get("tools"))
            .is_some_and(Value::is_object)
        {
            return Err(StdioStartError::authority(format!(
                "stdio MCP server `{}` does not declare tools capability",
                self.name
            )));
        }

        self.notify("notifications/initialized", None)
            .await
            .map_err(StdioStartError::transport)?;

        let mut all_tools = Vec::new();
        let mut seen_cursors = HashSet::new();
        let mut cursor: Option<String> = None;
        for _ in 0..MAX_PAGES {
            let params = match &cursor {
                Some(cursor) => json!({ "cursor": cursor }),
                None => json!({}),
            };
            let mut page = self.request("tools/list", params).await?;
            let Some(Value::Array(tools)) = page.get_mut("tools").map(Value::take) else {
                return Err(StdioStartError::authority(format!(
                    "stdio MCP server `{}` returned an invalid tools/list response",
                    self.name
                )));
            };
            all_tools.extend(tools);
            if all_tools.len() > MAX_TOOLS {
                return Err(StdioStartError::authority(format!(
                    "stdio MCP server `{}` listed more than {MAX_TOOLS} tools",
                    self.name
                )));
            }
            match page.get("nextCursor").and_then(Value::as_str) {
                Some(next) if !next.is_empty() => {
                    if !seen_cursors.insert(next.to_owned()) {
                        return Err(StdioStartError::authority(format!(
                            "stdio MCP server `{}` repeated tools/list pagination cursor",
                            self.name
                        )));
                    }
                    cursor = Some(next.to_owned());
                }
                Some(_) | None => {
                    return Listed::from_mcp_tools(&self.name, all_tools)
                        .map_err(|error| StdioStartError::authority(error.to_string()));
                }
            }
        }
        Err(StdioStartError::authority(format!(
            "stdio MCP server `{}` exceeded {MAX_PAGES} tools/list pages",
            self.name
        )))
    }

    async fn notify(&self, method: &str, params: Option<Value>) -> Result<(), String> {
        let line = match params {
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
        let writer = {
            let state = lock(&self.state);
            if let Some(reason) = &state.closed_reason {
                return Err(reason.clone());
            }
            state.writer.clone()
        };
        let Some(writer) = writer else {
            return Err(format!("stdio MCP server `{}` is closed", self.name));
        };
        writer
            .send(line)
            .await
            .map_err(|_| format!("stdio MCP server `{}` stdin closed", self.name))
    }

    async fn request(&self, method: &str, params: Value) -> Result<Value, StdioStartError> {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let line = json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": method,
            "params": params,
        })
        .to_string();
        let (rx, writer) = self.register(id).map_err(StdioStartError::transport)?;
        let mut guard = InFlight {
            id,
            state: &self.state,
            writer: Some(writer.clone()),
            completed: false,
        };
        if writer.send(line).await.is_err() {
            guard.completed = true;
            lock(&self.state).pending.remove(&id);
            let reason = self.closed_or_default();
            return Err(StdioStartError::transport(reason));
        }
        let outcome = rx.await;
        guard.completed = true;
        match outcome {
            Ok(Ok(value)) => Ok(value),
            Ok(Err(message)) => Err(classify_rpc_error(&message)),
            Err(_) => Err(StdioStartError::transport(self.closed_or_default())),
        }
    }

    fn register(&self, id: u64) -> Result<(PendingReply, mpsc::Sender<String>), String> {
        let mut state = lock(&self.state);
        if let Some(reason) = &state.closed_reason {
            return Err(reason.clone());
        }
        let Some(writer) = state.writer.clone() else {
            return Err(format!("stdio MCP server `{}` is closed", self.name));
        };
        let (tx, rx) = oneshot::channel();
        state.pending.insert(id, tx);
        Ok((rx, writer))
    }

    fn closed_or_default(&self) -> String {
        let state = lock(&self.state);
        if let Some(reason) = &state.closed_reason {
            return reason.clone();
        }
        let tail = self.stderr_snippet();
        if tail.is_empty() {
            format!("stdio MCP server `{}` exited unexpectedly", self.name)
        } else {
            format!(
                "stdio MCP server `{}` exited unexpectedly: {tail}",
                self.name
            )
        }
    }

    fn stderr_snippet(&self) -> String {
        lock(&self.stderr).trim().to_owned()
    }

    fn fail_all(&self, reason: &str) {
        fail_state(&self.state, reason.to_owned());
    }

    /// Terminates the stdio MCP server process tree and waits until every process in it is proven
    /// ended. Idempotent and safe to call concurrently from multiple shutdown paths.
    pub async fn close(&self) {
        let _guard = self.closing.lock().await;
        self.fail_all(&format!("stdio MCP server `{}` has closed", self.name));
        let tasks = lock(&self.tasks).take();
        if let Some(mut tasks) = tasks {
            tasks.abort_all();
            while tasks.join_next().await.is_some() {}
        }
        let tree = lock(&self.tree).take();
        if let Some(tree) = tree {
            end_tree_blocking(tree, &self.restart).await;
        }
    }
}

impl Drop for StdioServer {
    fn drop(&mut self) {
        self.fail_all(&format!("stdio MCP server `{}` was dropped", self.name));
        if let Some(mut tasks) = lock(&self.tasks).take() {
            tasks.abort_all();
        }
        let Some(mut tree) = lock(&self.tree).take() else {
            return;
        };
        let restart = self.restart.clone();
        let lost = move |error: String| {
            restart.need(RestartNeeded::WorkerLost(StillRunning(error)));
        };
        let ending = {
            let lost = lost.clone();
            move || {
                if let Err(error) = tree.end(END_WITHIN) {
                    lost(error.to_string());
                }
            }
        };
        if let Err(error) = std::thread::Builder::new().spawn(ending) {
            lost(error.to_string());
        }
    }
}

#[async_trait]
impl Tools for StdioServer {
    fn listed(&self) -> Listed {
        self.listed.clone()
    }

    async fn call(&self, tool: &str, arguments: &str) -> Result<String, String> {
        let args: Box<RawValue> = serde_json::from_str(arguments)
            .map_err(|error| format!("invalid tool arguments: {error}"))?;
        if !args.get().trim_start().starts_with('{') {
            return Err("the call has no object of arguments".into());
        }
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let line = json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": "tools/call",
            "params": {
                "name": tool,
                "arguments": args,
            }
        })
        .to_string();
        let (rx, writer) = self.register(id)?;
        let mut guard = InFlight {
            id,
            state: &self.state,
            writer: Some(writer.clone()),
            completed: false,
        };
        if writer.send(line).await.is_err() {
            guard.completed = true;
            lock(&self.state).pending.remove(&id);
            return Err(self.closed_or_default());
        }
        let outcome = rx.await;
        guard.completed = true;
        let result = match outcome {
            Ok(Ok(value)) => value,
            Ok(Err(message)) => return Err(message),
            Err(_) => return Err(self.closed_or_default()),
        };
        format_call_result(result)
    }

    async fn close(&self) {
        StdioServer::close(self).await;
    }
}

/// Removes an in-flight call on drop and sends a best-effort MCP `notifications/cancelled` frame
/// so cancelled, timed-out, or revoked calls do not keep running unattended in the child server.
struct InFlight<'a> {
    id: u64,
    state: &'a Mutex<State>,
    writer: Option<mpsc::Sender<String>>,
    completed: bool,
}

impl Drop for InFlight<'_> {
    fn drop(&mut self) {
        if self.completed {
            return;
        }
        lock(self.state).pending.remove(&self.id);
        if let Some(writer) = self.writer.take() {
            let cancel = json!({
                "jsonrpc": "2.0",
                "method": "notifications/cancelled",
                "params": { "requestId": self.id, "reason": "cancelled" }
            })
            .to_string();
            let _ = writer.try_send(cancel);
        }
    }
}

pub(crate) fn validate_server_name(name: &str) -> Result<(), StdioStartError> {
    let is_plain = |byte: u8| byte.is_ascii_alphanumeric() || b"_-".contains(&byte);
    if name.is_empty() || name.len() > MAX_SERVER_NAME_LEN || !name.bytes().all(is_plain) {
        return Err(StdioStartError::authority(format!(
            "invalid stdio MCP server name `{name}`"
        )));
    }
    Ok(())
}

fn into_async_pipes(pipes: Pipes) -> io::Result<(ChildStdin, ChildStdout, ChildStderr)> {
    Ok((
        ChildStdin::from_std(pipes.stdin)?,
        ChildStdout::from_std(pipes.stdout)?,
        ChildStderr::from_std(pipes.stderr)?,
    ))
}

async fn end_tree_blocking(mut tree: OwnedTree, restart: &Restart) {
    let ended = spawn_blocking(move || tree.end(END_WITHIN)).await;
    match ended {
        Ok(Ok(())) => {}
        Ok(Err(error)) => {
            restart.need(RestartNeeded::WorkerLost(StillRunning(error.to_string())));
        }
        Err(error) => {
            restart.need(RestartNeeded::WorkerLost(StillRunning(error.to_string())));
        }
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

fn fail_state(state: &Mutex<State>, reason: String) {
    let waiters: Vec<_> = {
        let mut state = lock(state);
        state.writer = None;
        if state.closed_reason.is_none() {
            state.closed_reason = Some(reason.clone());
        }
        state.pending.drain().map(|(_, tx)| tx).collect()
    };
    let final_reason = lock(state).closed_reason.clone().unwrap_or(reason);
    for tx in waiters {
        let _ = tx.send(Err(final_reason.clone()));
    }
}

async fn write_loop(
    mut stdin: ChildStdin,
    mut rx: mpsc::Receiver<String>,
    state: Arc<Mutex<State>>,
    name: String,
) {
    while let Some(mut line) = rx.recv().await {
        line.push('\n');
        if let Err(error) = stdin.write_all(line.as_bytes()).await {
            fail_state(
                &state,
                format!("stdio MCP server `{name}` stdin write failed: {error}"),
            );
            return;
        }
        if let Err(error) = stdin.flush().await {
            fail_state(
                &state,
                format!("stdio MCP server `{name}` stdin flush failed: {error}"),
            );
            return;
        }
    }
}

async fn drain_stderr(mut stderr: ChildStderr, buf: Arc<Mutex<String>>) {
    let mut chunk = [0u8; 4096];
    loop {
        match stderr.read(&mut chunk).await {
            Ok(0) | Err(_) => return,
            Ok(read) => {
                let mut stored = lock(&buf);
                if stored.len() < MAX_STDERR_BYTES {
                    let text = String::from_utf8_lossy(&chunk[..read]);
                    for ch in text.chars() {
                        if stored.len() + ch.len_utf8() > MAX_STDERR_BYTES {
                            break;
                        }
                        stored.push(ch);
                    }
                }
            }
        }
    }
}

async fn read_loop(
    mut stdout: BufReader<ChildStdout>,
    state: Arc<Mutex<State>>,
    stderr: Arc<Mutex<String>>,
    observing: Arc<AtomicBool>,
    name: String,
) {
    let mut observation_remaining = MAX_OBSERVATION_BYTES;
    loop {
        let budget = observing
            .load(Ordering::Acquire)
            .then_some(&mut observation_remaining);
        let line = match read_bounded_line(&mut stdout, MAX_FRAME_BYTES, budget).await {
            Ok(Some(line)) => line,
            Ok(None) => {
                let tail = lock(&stderr).trim().to_owned();
                let reason = if tail.is_empty() {
                    format!("stdio MCP server `{name}` closed stdout")
                } else {
                    format!("stdio MCP server `{name}` closed stdout: {tail}")
                };
                fail_state(&state, reason);
                return;
            }
            Err(error) => {
                fail_state(&state, format!("stdio MCP server `{name}` {error}"));
                return;
            }
        };
        if line.iter().all(u8::is_ascii_whitespace) {
            continue;
        }
        let message: Value = match serde_json::from_slice(&line) {
            Ok(value) => value,
            Err(error) => {
                fail_state(
                    &state,
                    format!("stdio MCP server `{name}` sent invalid JSON-RPC on stdout: {error}"),
                );
                return;
            }
        };
        let Some(object) = message.as_object() else {
            fail_state(
                &state,
                format!("stdio MCP server `{name}` sent a non-object JSON-RPC frame"),
            );
            return;
        };
        let id = object.get("id");
        let method = object.get("method").and_then(Value::as_str);
        match (id, method) {
            // Notification from server (e.g. notifications/message, notifications/tools/list_changed).
            // Ignored: tool definitions stay fixed for the entire session (I12).
            (None, _) => {}
            // Server-to-client request: answer ping, refuse everything else cleanly so the server
            // cannot hang waiting for client capabilities we do not advertise.
            (Some(req_id), Some(method)) => {
                let reply = if method == "ping" {
                    json!({ "jsonrpc": "2.0", "id": req_id, "result": {} })
                } else {
                    json!({
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "error": { "code": -32601, "message": "method not supported" }
                    })
                };
                if let Some(writer) = lock(&state).writer.clone() {
                    let _ = writer.try_send(reply.to_string());
                }
            }
            // Response to one of our requests.
            (Some(resp_id), None) => {
                let Some(id) = resp_id.as_u64() else {
                    continue;
                };
                let waiter = lock(&state).pending.remove(&id);
                let Some(tx) = waiter else {
                    continue;
                };
                if let Some(error) = object.get("error") {
                    let code = error.get("code").and_then(Value::as_i64).unwrap_or(-32603);
                    let msg = error
                        .get("message")
                        .and_then(Value::as_str)
                        .unwrap_or("unknown JSON-RPC error");
                    let _ = tx.send(Err(format!("JSON-RPC error {code}: {msg}")));
                } else if let Some(result) = object.get("result") {
                    let _ = tx.send(Ok(result.clone()));
                } else {
                    let _ = tx.send(Err(
                        "JSON-RPC response contained neither result nor error".into()
                    ));
                }
            }
        }
    }
}

async fn read_bounded_line(
    reader: &mut BufReader<ChildStdout>,
    max_line: usize,
    mut observation_budget: Option<&mut usize>,
) -> Result<Option<Vec<u8>>, String> {
    let mut line = Vec::new();
    loop {
        let buf = reader
            .fill_buf()
            .await
            .map_err(|error| format!("stdout read failed: {error}"))?;
        if buf.is_empty() {
            if line.is_empty() {
                return Ok(None);
            }
            if line.last() == Some(&b'\r') {
                line.pop();
            }
            return Ok(Some(line));
        }
        let newline = buf.iter().position(|&b| b == b'\n');
        let take = newline.map_or(buf.len(), |pos| pos + 1);
        if let Some(remaining) = observation_budget.as_deref_mut() {
            if take > *remaining {
                return Err(format!(
                    "wrote more than {MAX_OBSERVATION_BYTES} bytes during handshake"
                ));
            }
            *remaining -= take;
        }
        if line.len() + take > max_line {
            return Err(format!("stdout line exceeded {max_line} bytes"));
        }
        line.extend_from_slice(&buf[..take]);
        reader.consume(take);
        if newline.is_some() {
            if line.last() == Some(&b'\n') {
                line.pop();
            }
            if line.last() == Some(&b'\r') {
                line.pop();
            }
            return Ok(Some(line));
        }
    }
}

fn classify_rpc_error(message: &str) -> StdioStartError {
    // Request-shape / capability / protocol errors are permanent authority failures.
    let permanent = [
        "JSON-RPC error -32600:",
        "JSON-RPC error -32601:",
        "JSON-RPC error -32602:",
        "JSON-RPC error -32021:",
        "JSON-RPC error -32022:",
        "sent invalid JSON-RPC",
        "non-object JSON-RPC",
        "wrote more than",
        "stdout line exceeded",
    ];
    if permanent.iter().any(|marker| message.contains(marker)) {
        StdioStartError::authority(message)
    } else {
        StdioStartError::transport(message)
    }
}

fn format_call_result(result: Value) -> Result<String, String> {
    let Some(object) = result.as_object() else {
        return Err("the stdio MCP server returned an invalid tools/call result".into());
    };
    let is_error = object
        .get("isError")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let mut parts = Vec::new();
    if let Some(content) = object.get("content").and_then(Value::as_array) {
        for item in content {
            match item.get("type").and_then(Value::as_str) {
                Some("text") => {
                    if let Some(text) = item.get("text").and_then(Value::as_str) {
                        parts.push(text.to_owned());
                    }
                }
                Some("resource") => {
                    if let Some(text) = item
                        .get("resource")
                        .and_then(|res| res.get("text"))
                        .and_then(Value::as_str)
                    {
                        parts.push(text.to_owned());
                    } else if let Ok(text) = serde_json::to_string(item) {
                        parts.push(text);
                    }
                }
                Some(_) | None => {
                    if let Ok(text) = serde_json::to_string(item) {
                        parts.push(text);
                    }
                }
            }
        }
    }
    if parts.is_empty()
        && let Some(structured) = object.get("structuredContent")
        && !structured.is_null()
        && let Ok(text) = serde_json::to_string(structured)
    {
        parts.push(text);
    }
    let text = parts.join("\n");
    if is_error {
        Err(if text.is_empty() {
            "the tool returned an error".into()
        } else {
            text
        })
    } else {
        Ok(text)
    }
}
