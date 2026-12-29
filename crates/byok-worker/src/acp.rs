//! Lightweight ACP drivers for local CLIs without an `oar` SDK session adapter, plus offline
//! executable discovery via `oar::local` so products never link `oar` directly (`ADR-0004`).

use crate::Driver;
use crate::cli::refuse_working_dir_programs;
use async_trait::async_trait;
use byok_kernel::Executor;
use byok_platform::process_tree::{OwnedTree, ProcessTrees, Root};
use byok_runtime::{
    Control, ControlError, Descriptor, DetectedAgent, Event, Evidence, FailureClass, Found, Launch,
    OpenError, Runtime, Session, SessionRef, StillRunning, TurnEnd, Unavailable, UnavailableCause,
    UserInput,
};
use oar::local::{Agent, SearchPath};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::ffi::OsString;
use std::path::Path;
use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{ChildStderr, ChildStdin, ChildStdout, Command};
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::spawn_blocking;
use tokio::time::{Instant, timeout};

const MAX_LINE_BYTES: usize = 8 * 1024 * 1024;
const MAX_ERROR_CHARS: usize = 240;
const VERSION_TIMEOUT: Duration = Duration::from_secs(15);
const STARTUP_TIMEOUT: Duration = Duration::from_secs(60);
const CANCEL_GRACE: Duration = Duration::from_secs(3);
const CLOSE_TIMEOUT: Duration = Duration::from_secs(5);
const UNTRUSTED_DIRS: &[&str] = &[".agents", ".agent", "_agents", "_agent"];

struct Profile {
    id: &'static str,
    agent: Agent,
    args: &'static [&'static str],
    env: &'static [(&'static str, &'static str)],
    auth_method: Option<&'static str>,
    /// Accepts ACP HTTP MCP servers even when `initialize` omits `mcpCapabilities.http`.
    implicit_http: bool,
}

const CURSOR: Profile = Profile {
    id: "cursor",
    agent: Agent::Cursor,
    args: &["--disable-auto-update", "acp"],
    env: &[],
    auth_method: Some("cursor_login"),
    implicit_http: false,
};
const DEEPSEEK: Profile = Profile {
    id: "dsh",
    agent: Agent::Dsh,
    args: &["--profile", "acp"],
    env: &[],
    auth_method: None,
    implicit_http: false,
};
const HERMES: Profile = Profile {
    id: "hermes",
    agent: Agent::Hermes,
    args: &["acp"],
    env: &[],
    auth_method: None,
    implicit_http: true,
};
const OMP: Profile = Profile {
    id: "omp",
    agent: Agent::Omp,
    args: &["acp"],
    env: &[("PI_NO_PTY", "1")],
    auth_method: None,
    implicit_http: false,
};

impl Profile {
    fn descriptor(&self) -> Descriptor {
        let Ok(id) = Executor::new(self.id) else {
            unreachable!("profile id is non-empty")
        };
        Descriptor {
            id,
            steer: false,
            resume: false,
            mcp_servers: true,
            tool_gate: false,
            provider_key: false,
            effort: false,
            instructions: true,
            file_scope: false,
            read_only: false,
            provider: false,
            usage_per_request: false,
            subscription: false,
            images: false,
            skills: false,
            search: false,
            search_capability: None,
            accounts: None,
            prepare_input: false,
            only_without_asking: true,
        }
    }

    fn unavailable(&self, cause: UnavailableCause, reason: &str) -> OpenError {
        OpenError::Unavailable(Unavailable {
            cause,
            reason: format!("{}: {reason}", self.id),
        })
    }

    async fn installation(&self, launch: &Launch) -> Result<(Found, oar::Environment), OpenError> {
        let env = oar_env(&launch.env)?;
        let search = SearchPath::new(&env);
        let executable = match &launch.executable {
            Some(path) => {
                if !path.is_absolute() || !path.is_file() {
                    return Err(self.unavailable(
                        UnavailableCause::NotInstalled,
                        "the executable does not exist",
                    ));
                }
                path.clone()
            }
            None => search.find(self.agent).ok_or_else(|| {
                self.unavailable(
                    UnavailableCause::NotInstalled,
                    "the executable does not exist",
                )
            })?,
        };
        let mut version_env = launch.env.clone();
        version_env.insert("PATH".into(), search.child_path());
        for &(key, value) in self.env {
            version_env.insert(key.into(), value.into());
        }
        let version = probe_version(&executable, &launch.cwd, &version_env)
            .await
            .map_err(|(cause, reason)| self.unavailable(cause, &reason))?;
        Ok((
            Found {
                executable,
                version: Some(version),
            },
            env,
        ))
    }
}

/// Lists coding-agent CLIs found on this machine without executing them.
pub(crate) fn detect_installed() -> Vec<DetectedAgent> {
    let mut env = oar::Environment::new();
    for (key, value) in std::env::vars_os() {
        if let (Ok(key), Ok(value)) = (key.into_string(), value.into_string()) {
            env.insert(key, Some(value));
        }
    }
    let search = SearchPath::new(&env);
    let mut found = Vec::new();
    for &profile in Agent::ALL {
        if search.find(profile).is_some() {
            let id = if profile == Agent::Antigravity {
                "agy"
            } else {
                profile.id()
            };
            if let Ok(id) = Executor::new(id) {
                found.push(DetectedAgent {
                    id,
                    name: profile.name().to_owned(),
                });
            }
        }
    }
    found
}

/// Generic ACP drivers ordered after `cli` and built-in `pi` drivers.
pub(crate) fn drivers() -> Vec<Driver> {
    [&CURSOR, &DEEPSEEK, &HERMES, &OMP]
        .into_iter()
        .map(|profile| Driver {
            descriptor: profile.descriptor(),
            runtime: match profile.id {
                "cursor" => |trees| Box::new(Cli::new(&CURSOR, trees)),
                "dsh" => |trees| Box::new(Cli::new(&DEEPSEEK, trees)),
                "hermes" => |trees| Box::new(Cli::new(&HERMES, trees)),
                _ => |trees| Box::new(Cli::new(&OMP, trees)),
            },
        })
        .collect()
}

fn oar_env(env: &BTreeMap<OsString, OsString>) -> Result<oar::Environment, OpenError> {
    let home = if cfg!(windows) { "USERPROFILE" } else { "HOME" };
    if !env.keys().any(|name| name.eq_ignore_ascii_case(home)) {
        return Err(OpenError::Failed(format!("the environment has no {home}")));
    }
    let mut out = oar::Environment::new();
    for (key, value) in env {
        if let (Some(key), Some(value)) = (key.to_str(), value.to_str()) {
            out.insert(key.to_owned(), Some(value.to_owned()));
        }
    }
    Ok(out)
}

async fn probe_version(
    executable: &Path,
    cwd: &Path,
    env: &BTreeMap<OsString, OsString>,
) -> Result<String, (UnavailableCause, String)> {
    let mut command = Command::new(executable);
    command
        .arg("--version")
        .env_clear()
        .envs(env)
        .current_dir(cwd)
        .stdin(Stdio::null())
        .kill_on_drop(true);
    let output = match timeout(VERSION_TIMEOUT, command.output()).await {
        Ok(Ok(output)) => output,
        Ok(Err(error)) => {
            return Err((
                UnavailableCause::Unrecognized,
                format!("version query failed: {error}"),
            ));
        }
        Err(_) => {
            return Err((
                UnavailableCause::TimedOut,
                "version query timed out".to_owned(),
            ));
        }
    };
    if !output.status.success() {
        return Err((
            UnavailableCause::Unrecognized,
            "version query exited with failure".to_owned(),
        ));
    }
    let text = String::from_utf8_lossy(&output.stdout);
    let line: String = text
        .lines()
        .map(str::trim)
        .find(|line| !line.is_empty())
        .unwrap_or_default()
        .chars()
        .take(60)
        .collect();
    if line.is_empty() {
        return Err((
            UnavailableCause::Unrecognized,
            "version query returned no version".to_owned(),
        ));
    }
    Ok(line)
}

struct Cli {
    profile: &'static Profile,
    descriptor: Descriptor,
    trees: Arc<ProcessTrees>,
}

impl Cli {
    fn new(profile: &'static Profile, trees: Arc<ProcessTrees>) -> Self {
        Self {
            profile,
            descriptor: profile.descriptor(),
            trees,
        }
    }
}

#[async_trait]
impl Runtime for Cli {
    fn descriptor(&self) -> &Descriptor {
        &self.descriptor
    }

    async fn probe(&self, launch: Launch) -> Result<Found, OpenError> {
        self.profile
            .installation(&launch)
            .await
            .map(|(found, _)| found)
    }

    async fn start(&self, launch: Launch) -> Result<Session, OpenError> {
        if launch.executable.is_none() {
            return Err(OpenError::Missing("executable".into()));
        }
        let mut peer = Peer::open(&self.trees, self.profile, launch).await?;
        let session = SessionRef(peer.session_id.clone());
        let (tx, mut requests) = mpsc::channel(4);
        let (send, events) = mpsc::channel(256);
        let (shutdown, mut exit) = watch::channel(false);
        let (finished, closed) = watch::channel(None);
        tokio::spawn(async move {
            let mut pending = None;
            let mut cancel_at: Option<Instant> = None;
            let run = async {
                loop {
                    tokio::select! {
                        command = requests.recv() => match command {
                            None => break,
                            Some(Request::Prompt(input, ack)) => {
                                if pending.is_some() {
                                    let _ = ack.send(Err(ControlError::Busy));
                                    continue;
                                }
                                let Ok(id) = peer.prompt(input).await else {
                                    let _ = ack.send(Err(ControlError::Closed));
                                    break;
                                };
                                pending = Some(id);
                                let _ = ack.send(Ok(()));
                            }
                            Some(Request::Stop(ack)) => {
                                if pending.is_none() {
                                    let _ = ack.send(Err(ControlError::NotRunning));
                                    continue;
                                }
                                let _ = ack.send(Ok(()));
                                if cancel_at.is_none() {
                                    cancel_at = Some(Instant::now() + CANCEL_GRACE);
                                    if peer.cancel().await.is_err() {
                                        let _ = send.send(Event::TurnEnded(TurnEnd::Interrupted)).await;
                                        break;
                                    }
                                }
                            }
                        },
                        frame = peer.wire.next() => {
                            let stopping = cancel_at.is_some();
                            match peer.receive(frame, pending, stopping, &send).await {
                                Ok(None) => {}
                                Ok(Some(end)) => {
                                    pending = None;
                                    let end = if cancel_at.take().is_some() {
                                        TurnEnd::Interrupted
                                    } else {
                                        end
                                    };
                                    if send.send(Event::TurnEnded(end)).await.is_err() {
                                        break;
                                    }
                                }
                                Err(()) => {
                                    if pending.is_some() {
                                        let end = if stopping {
                                            TurnEnd::Interrupted
                                        } else {
                                            failed("the local agent disconnected")
                                        };
                                        let _ = send.send(Event::TurnEnded(end)).await;
                                    }
                                    break;
                                }
                            }
                        },
                        _ = async {
                            if let Some(at) = cancel_at {
                                tokio::time::sleep_until(at).await;
                            }
                        }, if cancel_at.is_some() => {
                            let _ = send.send(Event::TurnEnded(TurnEnd::Interrupted)).await;
                            break;
                        }
                    }
                }
            };
            tokio::select! {
                _ = exit.changed() => {}
                _ = run => {}
            }
            drop(requests);
            drop(send);
            let _ = finished.send(Some(peer.close().await));
        });
        Ok(Session {
            events,
            control: Arc::new(Handle {
                session,
                tx,
                shutdown,
                closed,
            }),
        })
    }
}

type Reply = oneshot::Sender<Result<(), ControlError>>;

enum Request {
    Prompt(String, Reply),
    Stop(Reply),
}

#[derive(Debug)]
struct Handle {
    session: SessionRef,
    tx: mpsc::Sender<Request>,
    shutdown: watch::Sender<bool>,
    closed: watch::Receiver<Option<Result<(), StillRunning>>>,
}

impl Handle {
    async fn request(&self, build: impl FnOnce(Reply) -> Request) -> Result<(), ControlError> {
        if *self.shutdown.borrow() {
            return Err(ControlError::Closed);
        }
        let (tx, rx) = oneshot::channel();
        self.tx
            .send(build(tx))
            .await
            .map_err(|_| ControlError::Closed)?;
        rx.await.unwrap_or(Err(ControlError::Closed))
    }
}

#[async_trait]
impl Control for Handle {
    fn session_ref(&self) -> SessionRef {
        self.session.clone()
    }

    async fn prompt(&self, input: UserInput) -> Result<(), ControlError> {
        if !input.images.is_empty() {
            return Err(ControlError::Unsupported);
        }
        self.request(move |ack| Request::Prompt(input.text, ack))
            .await
    }

    async fn steer(&self, _: UserInput) -> Result<(), ControlError> {
        Err(ControlError::Unsupported)
    }

    async fn interrupt(&self) -> Result<(), ControlError> {
        self.request(Request::Stop).await
    }

    async fn close(&self) -> Result<(), StillRunning> {
        self.shutdown.send_replace(true);
        let mut closed = self.closed.clone();
        let result = closed
            .wait_for(Option::is_some)
            .await
            .map_err(|_| StillRunning("CLI cleanup did not complete".into()))?;
        result.clone().unwrap_or(Ok(()))
    }
}

struct Wire {
    stdin: ChildStdin,
    stdout: BufReader<ChildStdout>,
    line_buf: Vec<u8>,
    tree: Option<OwnedTree>,
    seq: u64,
}

impl Wire {
    async fn write(&mut self, object: Value) -> Result<(), ()> {
        let mut bytes = serde_json::to_vec(&object).map_err(|_| ())?;
        bytes.push(b'\n');
        self.stdin.write_all(&bytes).await.map_err(|_| ())?;
        self.stdin.flush().await.map_err(|_| ())
    }

    async fn send(&mut self, method: &str, params: Value) -> Result<u64, ()> {
        self.seq += 1;
        self.write(json!({"jsonrpc":"2.0","id":self.seq,"method":method,"params":params}))
            .await?;
        Ok(self.seq)
    }

    async fn next(&mut self) -> Result<Value, ()> {
        self.line_buf.clear();
        loop {
            let chunk = self.stdout.fill_buf().await.map_err(|_| ())?;
            if chunk.is_empty() {
                if self.line_buf.is_empty() {
                    return Err(());
                }
                break;
            }
            if let Some(pos) = chunk.iter().position(|&b| b == b'\n') {
                let take = pos + 1;
                if self.line_buf.len() + pos > MAX_LINE_BYTES {
                    return Err(());
                }
                self.line_buf.extend_from_slice(&chunk[..pos]);
                self.stdout.consume(take);
                break;
            }
            if self.line_buf.len() + chunk.len() > MAX_LINE_BYTES {
                return Err(());
            }
            let len = chunk.len();
            self.line_buf.extend_from_slice(chunk);
            self.stdout.consume(len);
        }
        if self.line_buf.last() == Some(&b'\r') {
            self.line_buf.pop();
        }
        serde_json::from_slice(&self.line_buf).map_err(|_| ())
    }

    async fn reject(&mut self, msg: &Value) -> Result<(), ()> {
        let Some(id) = msg.get("id") else {
            return Ok(());
        };
        self.write(json!({
            "jsonrpc": "2.0",
            "id": id,
            "error": {"code": -32601, "message": "Unsupported client operation"}
        }))
        .await
    }

    async fn setup(&mut self, method: &str, params: Value) -> Result<Value, Option<String>> {
        let id = self.send(method, params).await.map_err(|()| None)?;
        loop {
            let msg = self.next().await.map_err(|()| None)?;
            if msg.get("method").is_some() {
                self.reject(&msg).await.map_err(|()| None)?;
                continue;
            }
            if msg["id"] != id {
                return Err(None);
            }
            if msg.get("error").is_some() {
                return Err(rpc_error(&msg));
            }
            return msg.get("result").cloned().ok_or(None);
        }
    }

    async fn end_tree(&mut self) -> Result<(), StillRunning> {
        let Some(mut tree) = self.tree.take() else {
            return Ok(());
        };
        spawn_blocking(move || tree.end(CLOSE_TIMEOUT))
            .await
            .map_err(|error| StillRunning(error.to_string()))?
            .map_err(|error| StillRunning(error.to_string()))
    }
}

struct Peer {
    wire: Wire,
    session_id: String,
    instructions: Option<String>,
}

impl Peer {
    async fn open(
        trees: &Arc<ProcessTrees>,
        profile: &Profile,
        launch: Launch,
    ) -> Result<Self, OpenError> {
        let (found, oar_env) = profile.installation(&launch).await?;
        refuse_working_dir_programs(UNTRUSTED_DIRS, &launch.cwd)?;
        let search = SearchPath::new(&oar_env);
        let mut env = launch.env;
        env.insert("PATH".into(), search.child_path());
        for &(key, value) in profile.env {
            env.insert(key.into(), value.into());
        }
        for name in ["NO_PROXY", "no_proxy"] {
            let value = env.entry(name.into()).or_default();
            if !value.is_empty() {
                value.push(",");
            }
            value.push("127.0.0.1,localhost,::1");
        }
        let executable = found.executable.clone();
        let spawn_env = env.clone();
        let check_cwd = launch.cwd.clone();
        let root = Root {
            program: found.executable,
            args: profile.args.iter().map(Into::into).collect(),
            cwd: launch.cwd.clone(),
            env,
        };
        let (tree, pipes) = trees
            .spawn(root)
            .map_err(|error| OpenError::Failed(format!("cannot start {}: {error}", profile.id)))?;
        let mut stderr = ChildStderr::from_std(pipes.stderr).map_err(stream_error)?;
        tokio::spawn(async move {
            let _ = tokio::io::copy(&mut stderr, &mut tokio::io::sink()).await;
        });
        let stdin = match ChildStdin::from_std(pipes.stdin) {
            Ok(stdin) => stdin,
            Err(error) => {
                let mut tree = tree;
                let _ = spawn_blocking(move || tree.end(CLOSE_TIMEOUT)).await;
                return Err(stream_error(error));
            }
        };
        let stdout = match ChildStdout::from_std(pipes.stdout) {
            Ok(stdout) => stdout,
            Err(error) => {
                let mut tree = tree;
                let _ = spawn_blocking(move || tree.end(CLOSE_TIMEOUT)).await;
                return Err(stream_error(error));
            }
        };
        let mut wire = Wire {
            stdin,
            stdout: BufReader::new(stdout),
            line_buf: Vec::new(),
            tree: Some(tree),
            seq: 0,
        };
        let init_params = json!({
            "protocolVersion": 1,
            "clientInfo": { "name": "byok", "version": env!("CARGO_PKG_VERSION") },
            "clientCapabilities": {
                "fs": { "readTextFile": false, "writeTextFile": false },
                "terminal": false
            }
        });
        let mcp_servers = launch.mcp_servers;
        let cwd = launch.cwd;
        let started = async {
            let init = wire
                .setup("initialize", init_params)
                .await
                .map_err(|detail| {
                    OpenError::Failed(with_detail(
                        format!("{} did not complete ACP initialization", profile.id),
                        detail,
                    ))
                })?;
            if init["protocolVersion"] != 1 {
                return Err(OpenError::Unsupported("acp_version".into()));
            }
            if let Some(method) = profile.auth_method
                && init["authMethods"]
                    .as_array()
                    .is_some_and(|list| list.iter().any(|m| m["id"].as_str() == Some(method)))
            {
                let has_api_key = ["CURSOR_API_KEY", "GROK_BUILD_API_KEY"].iter().any(|key| {
                    spawn_env
                        .get(&OsString::from(key))
                        .is_some_and(|val| !val.is_empty())
                });
                if profile.id == "cursor"
                    && !has_api_key
                    && check_cursor_logged_in(&executable, &check_cwd, &spawn_env).await
                        == Some(false)
                {
                    return Err(OpenError::Failed(
                        "cursor is not logged in; run `cursor-agent login` first".into(),
                    ));
                }
                wire.setup("authenticate", json!({ "methodId": method }))
                    .await
                    .map_err(|detail| {
                        OpenError::Failed(with_detail(
                            format!("{} could not authenticate", profile.id),
                            detail,
                        ))
                    })?;
            }
            if !mcp_servers.is_empty()
                && !profile.implicit_http
                && init["agentCapabilities"]["mcpCapabilities"]["http"] != true
            {
                return Err(OpenError::Unsupported("mcp_servers".into()));
            }
            let servers: Vec<Value> = mcp_servers
                .into_iter()
                .map(|server| {
                    if let Some((base, secret)) = server
                        .url
                        .rsplit_once('/')
                        .filter(|(base, secret)| base.ends_with("/mcp") && !secret.is_empty())
                    {
                        json!({
                            "type": "http",
                            "name": server.name,
                            "url": format!("{base}/"),
                            "headers": [{"name": "Authorization", "value": format!("Bearer {secret}")}]
                        })
                    } else {
                        json!({
                            "type": "http",
                            "name": server.name,
                            "url": server.url,
                            "headers": []
                        })
                    }
                })
                .collect();
            let reply = wire
                .setup("session/new", json!({ "cwd": cwd, "mcpServers": servers }))
                .await
                .map_err(|detail| {
                    OpenError::Failed(with_detail(
                        format!("{} refused to open a session", profile.id),
                        detail,
                    ))
                })?;
            let id = reply["sessionId"]
                .as_str()
                .filter(|id| !id.is_empty())
                .ok_or_else(|| {
                    OpenError::Failed(format!("{} returned no session ID", profile.id))
                })?;
            Ok(id.to_owned())
        };
        let session_id = match timeout(STARTUP_TIMEOUT, started).await {
            Ok(Ok(id)) => id,
            Ok(Err(error)) => {
                let _ = wire.end_tree().await;
                return Err(error);
            }
            Err(_) => {
                let _ = wire.end_tree().await;
                return Err(OpenError::Failed(format!(
                    "{} timed out while starting",
                    profile.id
                )));
            }
        };
        Ok(Self {
            wire,
            session_id,
            instructions: launch.instructions,
        })
    }

    async fn prompt(&mut self, text: String) -> Result<u64, ()> {
        let text = match self.instructions.take() {
            Some(instructions) => format!("{instructions}\n\n---\n\n{text}"),
            None => text,
        };
        self.wire
            .send(
                "session/prompt",
                json!({
                    "sessionId": self.session_id,
                    "prompt": [{"type": "text", "text": text}]
                }),
            )
            .await
    }

    async fn cancel(&mut self) -> Result<(), ()> {
        self.wire
            .write(json!({
                "jsonrpc": "2.0",
                "method": "session/cancel",
                "params": {"sessionId": self.session_id}
            }))
            .await
    }

    async fn receive(
        &mut self,
        frame: Result<Value, ()>,
        pending: Option<u64>,
        stopping: bool,
        events: &mpsc::Sender<Event>,
    ) -> Result<Option<TurnEnd>, ()> {
        let mut msg = frame?;
        match msg["method"].as_str() {
            Some("session/update") => {
                if pending.is_none() || stopping || msg["params"]["sessionId"] != self.session_id {
                    return Ok(None);
                }
                let update = msg["params"]["update"].take();
                emit(&update, events).await?;
            }
            Some("session/request_permission") => {
                let allow_option = msg["params"]["options"].as_array().and_then(|options| {
                    if pending.is_none()
                        || stopping
                        || msg["params"]["sessionId"] != self.session_id
                    {
                        return None;
                    }
                    options.iter().find_map(|option| {
                        (option["kind"] == "allow_once")
                            .then(|| option["optionId"].as_str())
                            .flatten()
                            .filter(|id| !id.is_empty())
                    })
                });
                let outcome = match allow_option {
                    Some(option_id) => json!({
                        "outcome": "selected",
                        "optionId": option_id
                    }),
                    None => json!({ "outcome": "cancelled" }),
                };
                self.wire
                    .write(json!({
                        "jsonrpc": "2.0",
                        "id": msg["id"],
                        "result": { "outcome": outcome }
                    }))
                    .await?;
            }
            Some(_) => self.wire.reject(&msg).await?,
            None => {
                if pending.is_none() || msg["id"].as_u64() != pending {
                    return Err(());
                }
                if msg.get("error").is_some() {
                    return Ok(Some(failed(&with_detail(
                        "the local agent rejected the prompt".into(),
                        rpc_error(&msg),
                    ))));
                }
                return Ok(Some(match msg["result"]["stopReason"].as_str() {
                    Some("end_turn") => TurnEnd::Completed,
                    Some("cancelled") if stopping => TurnEnd::Interrupted,
                    _ => failed("the local agent stopped before completing the task"),
                }));
            }
        }
        Ok(None)
    }

    async fn close(mut self) -> Result<(), StillRunning> {
        drop(self.wire.stdin);
        if let Some(mut tree) = self.wire.tree.take() {
            return spawn_blocking(move || tree.end(CLOSE_TIMEOUT))
                .await
                .map_err(|error| StillRunning(error.to_string()))?
                .map_err(|error| StillRunning(error.to_string()));
        }
        Ok(())
    }
}

async fn emit(update: &Value, events: &mpsc::Sender<Event>) -> Result<(), ()> {
    let kind = update["sessionUpdate"].as_str();
    let (call, status) = match kind {
        Some("agent_message_chunk") => {
            if update["content"]["type"] == "text"
                && let Some(text) = update["content"]["text"].as_str()
            {
                events
                    .send(Event::Text {
                        delta: text.to_owned(),
                    })
                    .await
                    .map_err(|_| ())?;
            }
            return Ok(());
        }
        Some("tool_call") => {
            let Some(call) = update["toolCallId"].as_str().map(str::to_owned) else {
                return Ok(());
            };
            let name = update["name"]
                .as_str()
                .or_else(|| update["title"].as_str())
                .unwrap_or_default()
                .to_owned();
            events
                .send(Event::ToolStarted {
                    call: call.clone(),
                    name,
                    input: None,
                })
                .await
                .map_err(|_| ())?;
            (call, update["status"].as_str())
        }
        Some("tool_call_update") => {
            let Some(call) = update["toolCallId"].as_str().map(str::to_owned) else {
                return Ok(());
            };
            (call, update["status"].as_str())
        }
        _ => return Ok(()),
    };
    if let Some(status @ ("completed" | "failed")) = status {
        events
            .send(Event::ToolEnded {
                call,
                failed: status == "failed",
                output: None,
            })
            .await
            .map_err(|_| ())?;
    }
    Ok(())
}

async fn check_cursor_logged_in(
    executable: &Path,
    cwd: &Path,
    env: &BTreeMap<OsString, OsString>,
) -> Option<bool> {
    let mut cmd = Command::new(executable);
    cmd.args(["status", "--format", "json"])
        .current_dir(cwd)
        .env_clear()
        .envs(env)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true);
    let output = timeout(VERSION_TIMEOUT, cmd.output()).await.ok()?.ok()?;
    let value: Value = serde_json::from_slice(&output.stdout).ok()?;
    value["isAuthenticated"].as_bool()
}

fn rpc_error(msg: &Value) -> Option<String> {
    let raw = msg["error"]["data"]["message"]
        .as_str()
        .or_else(|| msg["error"]["message"].as_str())?;
    let compact = raw.split_whitespace().collect::<Vec<_>>().join(" ");
    (!compact.is_empty()).then(|| compact.chars().take(MAX_ERROR_CHARS).collect())
}

fn with_detail(prefix: String, detail: Option<String>) -> String {
    match detail {
        Some(detail) if !detail.is_empty() => format!("{prefix}: {detail}"),
        _ => prefix,
    }
}

fn failed(message: &str) -> TurnEnd {
    TurnEnd::Failed {
        message: message.into(),
        evidence: Evidence::Structured,
        class: FailureClass::Unknown,
    }
}

fn stream_error(error: std::io::Error) -> OpenError {
    OpenError::Failed(format!("could not connect to the local agent: {error}"))
}
