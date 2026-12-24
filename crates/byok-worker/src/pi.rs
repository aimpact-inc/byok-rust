//! Drives pi-runtime, a program of its own, over the JSON lines of its host profile.
//!
//! pi only runs the loop around the model. It has no tools: it asks this process to run one of
//! [`crate::tools`] or of the Host, so no call gets past the [`ToolGate`](byok_runtime::ToolGate). It
//! reads nothing but the file that this module writes for it, and keeps the session in
//! [`Launch::state`].
//!
//! The model service charges less for the start of a request that it has seen before. So a session
//! always has the model, the tools and the instructions that it began with, see [`pinned`].

mod release;
mod service;
mod session;
mod tools;

use crate::Driver;
use crate::tools::Tools;
use async_trait::async_trait;
use byok_kernel::Executor;
use byok_platform::process_tree::{OwnedTree, Pipes, ProcessTrees, Root, SpawnError};
use byok_runtime::{
    Control, ControlError, Descriptor, Event, Found, Launch, OpenError, Provider, Runtime, Session,
    SessionRef, StillRunning, Unavailable, UnavailableCause, UserInput, pipe,
};
use serde_json::{Value, json};
use session::Link;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;
use std::{fmt, fs, io};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::process::{ChildStderr, ChildStdin, ChildStdout};
use tokio::sync::mpsc;
use tokio::task::{JoinHandle, spawn_blocking};
use tokio::time::timeout;
use tools::{HostTools, PiTools};
use uuid::Uuid;

/// How long pi may take to end by itself.
const EXIT_WITHIN: Duration = Duration::from_secs(2);
const END_WITHIN: Duration = Duration::from_millis(1500);
/// How long a session may take to end, with pi and every tool. The rest of the time that the device
/// waits is for the end of this process.
const CLOSE_WITHIN: Duration = Duration::from_secs(4);
const _: () = {
    assert!(EXIT_WITHIN.as_millis() + END_WITHIN.as_millis() < CLOSE_WITHIN.as_millis());
    assert!(CLOSE_WITHIN.as_millis() < pipe::CLOSE_WITHIN.as_millis());
};
/// How much of the end of stderr tells why pi did not start.
const REASON_BYTES: usize = 1024;

pub(crate) fn driver() -> Driver {
    Driver {
        descriptor: descriptor(),
        runtime: |trees| {
            Box::new(Pi {
                descriptor: descriptor(),
                trees,
                pin: Pin::Release,
            })
        },
    }
}

#[cfg(feature = "testing")]
pub(crate) fn unpinned_driver() -> Driver {
    Driver {
        descriptor: descriptor(),
        runtime: |trees| {
            Box::new(Pi {
                descriptor: descriptor(),
                trees,
                pin: Pin::Unpinned,
            })
        },
    }
}

#[derive(Clone, Copy, Debug)]
enum Pin {
    Release,
    #[cfg(feature = "testing")]
    Unpinned,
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
        // pi passes on any word, also to a service that ignores it, so nobody could tell.
        effort: false,
        instructions: true,
        file_scope: true,
        usage_per_request: true,
        read_only: true,
        provider: true,
        subscription: false,
        images: true,
    }
}

#[derive(Debug)]
struct Pi {
    descriptor: Descriptor,
    trees: Arc<ProcessTrees>,
    pin: Pin,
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
        let reason = format!("there is no session {}", session.0);
        return Err(OpenError::NotResumable(reason));
    }
    Ok((session, directory))
}

/// What a session keeps for as long as it lives. The tools are in the very words of its first launch:
/// a server may write the same definitions in another order the next time, and the model service
/// would not know them again.
fn pinned(
    launch: &Launch,
    directory: &Path,
    provider: &Provider,
    tools: Value,
) -> Result<Value, OpenError> {
    let file = directory.join("began.json");
    let now = json!({
        "service": service::identity(provider, launch.images),
        "tools": tools,
        "instructions": launch.instructions,
    });
    if launch.resume.is_none() {
        fs::write(file, now.to_string()).map_err(failed)?;
        return Ok(tools);
    }
    let first = fs::read(file).map_err(failed)?;
    let mut first: Value = serde_json::from_slice(&first).map_err(failed)?;
    let service = now["service"].as_object().into_iter().flatten();
    for (name, value) in service {
        if first["service"][name] != *value {
            let reason = format!("it began with another `{name}` of the provider");
            return Err(OpenError::NotResumable(reason));
        }
    }
    if first["instructions"] != now["instructions"] {
        let reason = "it began with other instructions";
        return Err(OpenError::NotResumable(reason.into()));
    }
    if first["tools"] != tools {
        let names = |tools: &Value| -> Vec<String> {
            let tools = tools.as_array().into_iter().flatten();
            tools.map(|tool| tool["name"].to_string()).collect()
        };
        return Err(OpenError::NotResumable(format!(
            "it began with other tools or other definitions of them: {:?} then, {:?} now",
            names(&first["tools"]),
            names(&tools)
        )));
    }
    Ok(first["tools"].take())
}

/// The device brings pi along, so nobody searches for it.
fn program(
    launch: &Launch,
    pin: Pin,
) -> Result<(PathBuf, Option<&'static release::Pinned>), OpenError> {
    let program = launch.executable.clone();
    let program = program.ok_or_else(|| OpenError::Missing("executable".into()))?;
    if !program.is_absolute() || !program.is_file() {
        let reason = format!("{} is no absolute path of a file", program.display());
        return Err(unavailable(UnavailableCause::NotInstalled, &reason));
    }
    match pin {
        Pin::Release => {
            let pinned = release::current()?;
            release::check_executable(&program, pinned)?;
            Ok((program, Some(pinned)))
        }
        #[cfg(feature = "testing")]
        Pin::Unpinned => Ok((program, None)),
    }
}

fn unavailable(cause: UnavailableCause, reason: &str) -> OpenError {
    let reason = format!("pi: {reason}");
    OpenError::Unavailable(Unavailable { cause, reason })
}

/// `config` is what pi reads when it starts. The key is not in it. Blocks, because it writes that.
fn root(
    launch: &Launch,
    program: PathBuf,
    id: &str,
    directory: &Path,
    mut config: Value,
) -> Result<Root, OpenError> {
    let path = directory.to_str();
    let path = path.ok_or_else(|| failed("the path of the session is not Unicode"))?;
    config["sessionDir"] = path.into();
    config["sessionId"] = id.into();
    if let Some(instructions) = &launch.instructions {
        config["systemPrompt"] = instructions.as_str().into();
    }
    let file = launch.scratch.join("pi.json");
    fs::write(&file, config.to_string()).map_err(failed)?;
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

/// The model service of `launch`, and the start of what pi reads about it.
fn configured(launch: &Launch) -> Result<(Provider, Value), OpenError> {
    let provider = launch.provider.clone();
    let provider = provider.ok_or_else(|| OpenError::Missing("provider".into()))?;
    let mut config = service::config(&provider, launch.provider_key.is_some())?;
    if launch.images {
        config["inputModalities"] = json!(["text", "image"]);
    }
    Ok((provider, config))
}

#[async_trait]
impl Runtime for Pi {
    fn descriptor(&self) -> &Descriptor {
        &self.descriptor
    }

    async fn probe(&self, launch: Launch) -> Result<Found, OpenError> {
        configured(&launch)?;
        let pin = self.pin;
        let found = spawn_blocking(move || {
            let (executable, release) = program(&launch, pin)?;
            // Before anybody claims the task.
            if launch.resume.is_some() {
                directory(&launch)?;
            }
            Ok::<_, OpenError>(Found {
                executable,
                version: release.map(|release| release.version.clone()),
            })
        });
        found.await.map_err(failed)?
    }

    async fn start(&self, launch: Launch) -> Result<Session, OpenError> {
        let (provider, config) = configured(&launch)?;
        let (pin, check) = (self.pin, launch.clone());
        let (executable, release) = spawn_blocking(move || program(&check, pin))
            .await
            .map_err(failed)??;
        let host = HostTools::connect(&launch.mcp_servers).await;
        let host = host.map_err(OpenError::Failed)?;
        let (trees, start) = (self.trees.clone(), launch.clone());
        let spawned = spawn_blocking(move || {
            let built_in = Tools::open(&start, trees.clone());
            let built_in = built_in.map_err(|error| failed(format!("the file tools: {error}")))?;
            let tools = PiTools {
                read_only: start.read_only,
                built_in,
                host,
            };
            let (session, directory) = directory(&start)?;
            let definitions = pinned(&start, &directory, &provider, tools.definitions())?;
            let root = root(&start, executable, &session.0, &directory, config)?;
            let (tree, pipes) = trees.spawn(root).map_err(|error| match error {
                SpawnError::Start(error) => {
                    unavailable(UnavailableCause::NotExecutable, &error.to_string())
                }
                SpawnError::Own(_) => failed(error),
            })?;
            Ok::<_, OpenError>((session, tools, definitions, tree, pipes))
        });
        let (session, tools, definitions, tree, pipes) = spawned.await.map_err(failed)??;
        let tree = Tree(Arc::new(Mutex::new(tree)));
        let (connected, last_words) =
            connect(pipes, &session, release, launch, tools, definitions).await;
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
                Err(failed(format!("{reason}: {last_words}")))
            }
        }
    }
}

fn failed(error: impl fmt::Display) -> OpenError {
    OpenError::Failed(error.to_string())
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
    release: Option<&release::Pinned>,
    launch: Launch,
    tools: PiTools,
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
        let ready = until(&mut stdout, "ready").await?;
        release::verify_ready(&ready, session, release)?;
        let (link, events) = Link::start(stdin, stdout, &ready, launch, tools, definitions);
        match link.prepare().await {
            Ok(()) => Ok((link, events)),
            Err(refused) => Err(link.reason(&refused)),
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

    async fn prompt(&self, input: UserInput) -> Result<(), ControlError> {
        self.link.prompt(self.link.content(input).await)
    }

    async fn steer(&self, input: UserInput) -> Result<(), ControlError> {
        let content = self.link.content(input).await;
        let content = content.map_err(|_| ControlError::Unsupported)?;
        self.link.steer(content).await
    }

    async fn interrupt(&self) -> Result<(), ControlError> {
        self.link.interrupt()
    }

    async fn close(&self) -> Result<(), StillRunning> {
        self.link.close();
        let pi = async {
            let _ = timeout(EXIT_WITHIN, self.link.ended()).await;
            self.tree.end().await?;
            // What pi wrote last is still in the pipe. Whoever holds that open still runs.
            self.link.ended().await;
            Ok(())
        };
        let both = async {
            let (pi, tools) = tokio::join!(pi, self.link.end_tools(CLOSE_WITHIN));
            pi.and(tools)
        };
        let ended = timeout(CLOSE_WITHIN, both).await;
        ended.unwrap_or_else(|_| Err(StillRunning("the session did not end in time".into())))
    }
}
