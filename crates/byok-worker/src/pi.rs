//! Drives pi-runtime, a program of its own, over the JSON lines of its host profile.
//!
//! pi only runs the loop around the model. It has no tools: it asks this process to run a tool of
//! the Host, so no call gets past the [`ToolGate`](byok_runtime::ToolGate). It reads nothing but the
//! file that this module writes for it, and keeps the session in [`Launch::state`].
//!
//! The model service charges less for the start of a request that it has seen before. So a session
//! always has the tools that it began with, see [`pinned`], and no system prompt that could change.
//!
//! `TODO(aimpact-inc/pi-runtime#<n>)` marks what this module cannot do before pi can.

mod session;
mod tools;

use crate::Driver;
use async_trait::async_trait;
use byok_kernel::Executor;
use byok_platform::process_tree::{OwnedTree, Pipes, ProcessTrees, Root, SpawnError};
use byok_runtime::{
    CacheRetention, Control, ControlError, Descriptor, Event, Launch, OpenError, Protocol,
    ProviderKey, Runtime, Session, SessionRef, StillRunning,
};
use serde_json::{Value, json};
use session::{Link, Refused};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;
use std::{fmt, fs, io};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::process::{ChildStderr, ChildStdin, ChildStdout};
use tokio::sync::mpsc;
use tokio::task::{JoinHandle, spawn_blocking};
use tokio::time::timeout;
use tools::HostTools;
use uuid::Uuid;

/// How long pi may take to end by itself. With [`END_WITHIN`] it is shorter than the device waits
/// for this process.
const EXIT_WITHIN: Duration = Duration::from_secs(2);
const END_WITHIN: Duration = Duration::from_secs(2);
/// How much of the end of stderr tells why pi did not start.
const REASON_BYTES: usize = 1024;

pub(crate) fn driver() -> Driver {
    Driver {
        descriptor: descriptor(),
        runtime: |trees| {
            Box::new(Pi {
                descriptor: descriptor(),
                trees,
            })
        },
    }
}

fn descriptor() -> Descriptor {
    let Ok(id) = Executor::new("pi") else {
        unreachable!("the id is not empty")
    };
    Descriptor {
        id,
        steer: true,
        resume: true,
        mcp_servers: true,
        tool_gate: true,
        provider_key: true,
        provider: true,
    }
}

#[derive(Debug)]
struct Pi {
    descriptor: Descriptor,
    trees: Arc<ProcessTrees>,
}

/// The directory of the session. pi makes a new session of an id that it does not know, so the
/// directory proves that there is one to resume.
fn directory(launch: &Launch) -> Result<(SessionRef, PathBuf), OpenError> {
    let Some(session) = launch.resume.clone() else {
        let id = Uuid::new_v4().to_string();
        let directory = launch.state.join(&id);
        fs::create_dir(&directory).map_err(failed)?;
        return Ok((SessionRef(id), directory));
    };
    // Only an id of the form above may become a part of a path.
    let known = Uuid::parse_str(&session.0).is_ok_and(|id| id.to_string() == session.0);
    let directory = launch.state.join(&session.0);
    if !known || !directory.is_dir() {
        return Err(failed(format!("there is no session {}", session.0)));
    }
    Ok((session, directory))
}

/// The tools of the session in the very words of its first launch. A server may write the same
/// definitions in another order the next time, and the model service would not know them again.
fn pinned(resumed: bool, directory: &Path, tools: Value) -> Result<Value, OpenError> {
    let file = directory.join("tools.json");
    if !resumed {
        fs::write(file, tools.to_string()).map_err(failed)?;
        return Ok(tools);
    }
    let first = fs::read(file).map_err(failed)?;
    let first: Value = serde_json::from_slice(&first).map_err(failed)?;
    if first != tools {
        let names = |tools: &Value| -> Vec<String> {
            let tools = tools.as_array().into_iter().flatten();
            tools.map(|tool| tool["name"].to_string()).collect()
        };
        return Err(failed(format!(
            "the session began with other tools or other definitions of them: {:?} then, {:?} now",
            names(&first),
            names(&tools)
        )));
    }
    Ok(first)
}

/// What pi reads when it starts. The key is not in it.
fn config(launch: &Launch, id: &str, directory: &Path) -> Result<Value, OpenError> {
    let provider = launch.provider.as_ref();
    let provider = provider.ok_or_else(|| failed("the launch names no provider"))?;
    let path = directory.to_str();
    let path = path.ok_or_else(|| failed("the path of the session is not Unicode"))?;
    Ok(json!({
        "sessionDir": path,
        "sessionId": id,
        // pi knows some vendors by name, and this is the name of none.
        "provider": "custom",
        "api": match provider.protocol {
            Protocol::OpenAiChat => "openai-completions",
            Protocol::OpenAiResponses => "openai-responses",
            Protocol::AnthropicMessages => "anthropic-messages",
            Protocol::GoogleGenerativeAi => "google-generative-ai",
        },
        "baseUrl": provider.base_url,
        "model": provider.model,
        "contextWindow": provider.context_tokens,
        "maxTokens": provider.output_tokens,
        "cacheRetention": match provider.cache_retention.unwrap_or(CacheRetention::Short) {
            CacheRetention::Short => "short",
            CacheRetention::Long => "long",
            CacheRetention::Off => "none",
        },
        // pi takes no HTTP without it, and with it only on this machine.
        "local": provider.base_url.starts_with("http://"),
    }))
}

/// Blocks, because it writes the configuration.
fn root(launch: &Launch, id: &str, directory: &Path) -> Result<Root, OpenError> {
    let program = launch.executable.clone().filter(|path| path.is_absolute());
    // TODO(aimpact-inc/pi-runtime#16): compare the program with a pinned release.
    let program = program.ok_or_else(|| {
        OpenError::Unavailable("pi: the launch names no absolute executable".into())
    })?;
    if !program.is_file() {
        let program = program.display();
        return Err(OpenError::Unavailable(format!(
            "pi: {program} does not exist"
        )));
    }
    let file = launch.scratch.join("pi.json");
    fs::write(&file, config(launch, id, directory)?.to_string()).map_err(failed)?;
    let mut args = vec![
        "--mode".into(),
        "rpc".into(),
        "--host-config".into(),
        file.into(),
    ];
    if launch.provider_key.is_some() {
        args.push("--rpc-startup-credential".into());
    }
    Ok(Root {
        program,
        args,
        env: launch.env.clone(),
        cwd: launch.cwd.clone(),
    })
}

#[async_trait]
impl Runtime for Pi {
    fn descriptor(&self) -> &Descriptor {
        &self.descriptor
    }

    async fn start(&self, launch: Launch) -> Result<Session, OpenError> {
        let tools = HostTools::connect(&launch.mcp_servers).await;
        let tools = tools.map_err(OpenError::Failed)?;
        let (trees, start) = (self.trees.clone(), launch.clone());
        let definitions = tools.definitions();
        let spawned = spawn_blocking(move || {
            let (session, directory) = directory(&start)?;
            let definitions = pinned(start.resume.is_some(), &directory, definitions)?;
            let root = root(&start, &session.0, &directory)?;
            let (tree, pipes) = trees.spawn(root).map_err(|error| match error {
                SpawnError::Start(error) => OpenError::Unavailable(format!("pi: {error}")),
                SpawnError::Own(_) => failed(error),
            })?;
            Ok::<_, OpenError>((session, definitions, tree, pipes))
        });
        let (session, definitions, tree, pipes) = spawned.await.map_err(failed)??;
        let tree = Tree(Arc::new(Mutex::new(tree)));
        let key = launch.provider_key.clone();
        let (connected, last_words) = connect(pipes, &session, launch, tools, definitions).await;
        match connected {
            Ok((link, events)) => {
                let control = Arc::new(PiControl {
                    session,
                    link,
                    tree,
                });
                Ok(Session { control, events })
            }
            Err(reason) => {
                tree.end().await?;
                let last_words = last_words.await.unwrap_or_default();
                let reason = format!("{reason}: {last_words}");
                Err(OpenError::Failed(redact(reason, &key)))
            }
        }
    }
}

fn failed(error: impl fmt::Display) -> OpenError {
    OpenError::Failed(error.to_string())
}

/// A provider can quote the key when it refuses it.
fn redact(text: String, key: &Option<ProviderKey>) -> String {
    match key.as_ref().map(ProviderKey::expose) {
        Some(key) if !key.is_empty() => text.replace(key, "(key)"),
        _ => text,
    }
}

/// Its calls block, so they run on threads that may.
#[derive(Debug)]
struct Tree(Arc<Mutex<OwnedTree>>);

impl Tree {
    async fn end(&self) -> Result<(), StillRunning> {
        let tree = self.0.clone();
        let end = move || {
            let mut tree = tree.lock().unwrap_or_else(PoisonError::into_inner);
            tree.end(END_WITHIN)
        };
        match spawn_blocking(end).await {
            Ok(Ok(())) => Ok(()),
            Ok(Err(error)) => Err(StillRunning(error.to_string())),
            Err(error) => Err(StillRunning(error.to_string())),
        }
    }
}

type Connected = Result<(Arc<Link>, mpsc::Receiver<Event>), String>;

/// Also gives the end of what pi writes to stderr, when pi has closed it.
async fn connect(
    pipes: Pipes,
    session: &SessionRef,
    launch: Launch,
    tools: HostTools,
    definitions: Value,
) -> (Connected, JoinHandle<String>) {
    let Pipes {
        stdin,
        stdout,
        stderr,
    } = pipes;
    let last_words = tokio::spawn(async move {
        let Ok(mut stderr) = ChildStderr::from_std(stderr) else {
            return String::new();
        };
        let (mut end, mut bytes) = (Vec::new(), [0; 4096]);
        while let Ok(length @ 1..) = stderr.read(&mut bytes).await {
            end.extend_from_slice(&bytes[..length]);
            end.drain(..end.len().saturating_sub(REASON_BYTES));
        }
        String::from_utf8_lossy(&end).trim().into()
    });
    let connected = async {
        let broken = |error: io::Error| error.to_string();
        let mut stdin = ChildStdin::from_std(stdin).map_err(broken)?;
        let mut stdout = BufReader::new(ChildStdout::from_std(stdout).map_err(broken)?);
        if let Some(key) = &launch.provider_key {
            until(&mut stdout, "startup_credential_request").await?;
            let key = key.expose().as_bytes();
            let length = u32::try_from(key.len()).map_err(|_| "the key is too long")?;
            let length = length.to_be_bytes();
            stdin.write_all(&length).await.map_err(broken)?;
            stdin.write_all(key).await.map_err(broken)?;
        }
        // TODO(aimpact-inc/pi-runtime#16): also check its version and commit.
        let ready = until(&mut stdout, "ready").await?;
        let spoken = json!([ready["protocol"], ready["profile"], ready["version"]]);
        if spoken != json!(["rpi", "host", 1]) || ready["sessionId"] != session.0 {
            return Err(format!("the program speaks another protocol: {spoken}"));
        }
        let (link, events) = Link::start(stdin, stdout, &ready, launch, tools, definitions);
        match link.prepare().await {
            Ok(()) => Ok((link, events)),
            Err(Refused::Closed) => Err("pi exited".into()),
            Err(Refused::Because(reason)) => Err(reason),
        }
    };
    (connected.await, last_words)
}

async fn until(stdout: &mut BufReader<ChildStdout>, kind: &str) -> Result<Value, String> {
    loop {
        match read(stdout).await {
            Ok(Some(frame)) if frame["type"] == kind => return Ok(frame),
            Ok(Some(_)) => {}
            Ok(None) => return Err("pi exited".into()),
            Err(error) => return Err(error.to_string()),
        }
    }
}

/// `None` at the end of the pipe.
async fn read(stdout: &mut BufReader<ChildStdout>) -> io::Result<Option<Value>> {
    let mut line = Vec::new();
    if stdout.read_until(b'\n', &mut line).await? == 0 {
        return Ok(None);
    }
    Ok(Some(serde_json::from_slice(&line)?))
}

struct PiControl {
    session: SessionRef,
    link: Arc<Link>,
    tree: Tree,
}

impl fmt::Debug for PiControl {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PiControl")
            .field("session", &self.session)
            .finish_non_exhaustive()
    }
}

#[async_trait]
impl Control for PiControl {
    fn session_ref(&self) -> SessionRef {
        self.session.clone()
    }

    async fn prompt(&self, text: String) -> Result<(), ControlError> {
        self.link.prompt(&text)
    }

    async fn steer(&self, text: String) -> Result<(), ControlError> {
        self.link.steer(&text).await
    }

    async fn interrupt(&self) -> Result<(), ControlError> {
        self.link.interrupt()
    }

    async fn close(&self) -> Result<(), StillRunning> {
        self.link.close().await;
        let _ = timeout(EXIT_WITHIN, self.link.ended()).await;
        self.tree.end().await?;
        // What pi wrote last is still in the pipe.
        let _ = timeout(EXIT_WITHIN, self.link.ended()).await;
        self.link.finish("the session is closed");
        Ok(())
    }
}
