//! The file and command tools that byok gives to an agent that brings none of its own.
//!
//! The file tools stay below one directory, the workspace. They go through [`Directory`] handles,
//! so `..`, absolute paths and links cannot lead out of it, also when a name is swapped during a
//! call.
//!
//! **`run_command` is no sandbox.** A shell runs with every right of the user: it reads and writes
//! every file of the user and uses the network. It starts in the workspace, and nothing keeps it
//! there. What the file tools refuse protects from mistakes, not from an agent that has this tool.
//! Whoever wants a decision about a call asks a [`ToolGate`](byok_runtime::ToolGate) before
//! [`Tools::call`].
//!
//! When a command ends, is cancelled or runs out of time, its whole process tree ends before the
//! call returns. When this process dies, the owner of its tree ends the command, see
//! [`byok_platform::process_tree`] for what can escape on each system.

mod command;
mod edit;
mod find;
mod read;
mod text;

use byok_platform::directory::{Directory, FileVersion, Kind, ReplaceError};
use byok_platform::process_tree::ProcessTrees;
use byok_runtime::{Launch, StillRunning};
use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::ffi::OsString;
use std::future::Future;
use std::path::{Component, Path, PathBuf};
use std::pin::pin;
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::time::Duration;
use std::{fmt, io};
use text::shown;
use tokio::sync::watch;
use tokio::task::spawn_blocking;
use tokio::time::{sleep, timeout};

/// The most text that a call returns, without its last notes.
const MAX_OUTPUT: usize = 50 * 1024;
/// The largest file that is written, edited or searched.
const MAX_FILE: usize = 8 * 1024 * 1024;
const MAX_PATH: usize = 4096;
const FILE_LIMIT: Duration = Duration::from_secs(30);
/// How long a call may take to stop after it was cancelled or ran out of time. Longer than a
/// command takes to end.
const STOP_WITHIN: Duration = Duration::from_secs(15);

/// What an agent is told about a tool.
#[derive(Clone, Debug, PartialEq)]
pub struct Definition {
    pub name: &'static str,
    pub description: String,
    /// JSON Schema, in the subset that draft 7 and 2020-12 share.
    pub input_schema: Value,
    /// Every call returns within this time. A runtime with a time limit of its own must allow
    /// more, or it loses the answer that says what happened.
    pub longest: Duration,
    /// The tool changes nothing. Such calls may run side by side, also next to a change, and may be
    /// repeated when an answer was lost.
    pub reads_only: bool,
}

/// The answer to a call, for the model.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Answer {
    pub text: String,
    /// The tool did not do what it was asked for. A command that ends with another status than 0
    /// has not failed in this sense.
    pub failed: bool,
}

impl Answer {
    fn new(result: Result<String, String>) -> Self {
        let failed = result.is_err();
        let (Ok(text) | Err(text)) = result;
        Self { text, failed }
    }

    fn refused(text: impl Into<String>) -> Self {
        Self::new(Err(text.into()))
    }
}

/// The parsed arguments of a call. It runs on a thread that may block.
trait Call: Send {
    fn limit(&self) -> Duration {
        FILE_LIMIT
    }
    fn run(self: Box<Self>, workspace: &Workspace, stop: &Stop) -> Result<String, String>;
}

struct Tool {
    name: &'static str,
    /// The description, the properties and which of them are required.
    about: fn() -> (String, Value, &'static [&'static str]),
    limit: Duration,
    reads_only: bool,
    parse: fn(Value) -> Result<Box<dyn Call>, String>,
}

const TOOLS: [Tool; 6] = [
    Tool {
        name: "read_file",
        about: read::about,
        limit: FILE_LIMIT,
        reads_only: true,
        parse: parse::<read::Read>,
    },
    Tool {
        name: "write_file",
        about: write_about,
        limit: FILE_LIMIT,
        reads_only: false,
        parse: parse::<Write>,
    },
    Tool {
        name: "edit_file",
        about: edit::about,
        limit: FILE_LIMIT,
        reads_only: false,
        parse: parse::<edit::Edit>,
    },
    Tool {
        name: "list_files",
        about: find::list_about,
        limit: FILE_LIMIT,
        reads_only: true,
        parse: parse::<find::List>,
    },
    Tool {
        name: "search_files",
        about: find::search_about,
        limit: FILE_LIMIT,
        reads_only: true,
        parse: parse::<find::Search>,
    },
    Tool {
        name: "run_command",
        about: command::about,
        limit: command::MAX_LIMIT,
        reads_only: false,
        parse: parse::<command::Run>,
    },
];

fn parse<T: DeserializeOwned + Call + 'static>(arguments: Value) -> Result<Box<dyn Call>, String> {
    let call: T = serde_json::from_value(arguments)
        .map_err(|error| format!("The arguments are not valid: {error}. Nothing was done."))?;
    Ok(Box::new(call))
}

/// The same for every session, workspace and system. A vendor caches the start of a conversation by
/// its bytes, so one that changed would make the user pay for the whole history again.
pub fn definitions() -> Vec<Definition> {
    TOOLS
        .iter()
        .map(|tool| {
            let (description, properties, required) = (tool.about)();
            Definition {
                name: tool.name,
                description,
                input_schema: json!({
                    "type": "object",
                    "properties": properties,
                    "required": required,
                    "additionalProperties": false,
                }),
                longest: tool.limit + STOP_WITHIN,
                reads_only: tool.reads_only,
            }
        })
        .collect()
}

/// The tools of one session.
#[derive(Debug)]
pub struct Tools(Arc<Workspace>);

struct Workspace {
    root: Directory,
    /// Only for commands, in the spelling of the launch. The file tools use the handle.
    path: PathBuf,
    env: BTreeMap<OsString, OsString>,
    trees: Arc<ProcessTrees>,
    /// One change at a time, so that no call replaces what another one has just written.
    changes: Mutex<()>,
    calls: watch::Sender<Calls>,
    leftovers: Mutex<Vec<command::Leftover>>,
}

/// The environment can hold secrets of the user, so it is left out.
impl fmt::Debug for Workspace {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Workspace")
            .field("path", &self.path)
            .finish_non_exhaustive()
    }
}

#[derive(Debug, Default)]
struct Calls {
    closed: bool,
    running: usize,
}

/// Holds the end of the session until the thread of a call is done, also when nobody waits for its
/// answer any more.
struct Running(Arc<Workspace>);

impl Drop for Running {
    fn drop(&mut self) {
        self.0.calls.send_modify(|calls| calls.running -= 1);
    }
}

impl Tools {
    /// `launch.cwd` becomes the workspace, wherever it leads at this moment. Commands get
    /// `launch.env` and nothing of the environment of this process. A variable that holds the
    /// provider key or the address of an MCP server is left out.
    pub fn open(launch: &Launch, trees: Arc<ProcessTrees>) -> io::Result<Self> {
        let path = std::path::absolute(&launch.cwd)?;
        let key = launch.provider_key.iter().map(|key| key.expose());
        let servers = launch.mcp_servers.iter().map(|server| &*server.url);
        let secrets: Vec<&str> = key.chain(servers).filter(|s| !s.is_empty()).collect();
        let env = launch
            .env
            .iter()
            .filter(|(_, value)| {
                let value = value.as_encoded_bytes();
                !secrets.iter().any(|secret| {
                    value
                        .windows(secret.len())
                        .any(|at| at == secret.as_bytes())
                })
            })
            .map(|(name, value)| (name.clone(), value.clone()))
            .collect();
        Ok(Self(Arc::new(Workspace {
            root: resolve(&path)?,
            path,
            env,
            trees,
            changes: Mutex::default(),
            calls: watch::Sender::default(),
            leftovers: Mutex::default(),
        })))
    }

    /// Runs a tool to its end. As soon as `cancelled` is ready, or when the returned future is
    /// dropped, the call stops, with everything that a command has started.
    pub async fn call(
        &self,
        name: &str,
        arguments: Value,
        cancelled: impl Future<Output = ()>,
    ) -> Answer {
        let Some(tool) = TOOLS.iter().find(|tool| tool.name == name) else {
            return Answer::refused(format!("There is no tool `{name}`."));
        };
        let call = match (tool.parse)(arguments) {
            Ok(call) => call,
            Err(error) => return Answer::refused(error),
        };
        let mut cancelled = pin!(cancelled);
        tokio::select! {
            biased;
            () = &mut cancelled => return Answer::refused("Cancelled. Nothing was done."),
            () = std::future::ready(()) => {}
        }
        let Some(running) = self.begin() else {
            return Answer::refused("The session is closing. Nothing was done.");
        };

        let limit = call.limit();
        let stop = StopOnDrop(Arc::default());
        let (seen, workspace) = (stop.0.clone(), self.0.clone());
        let mut work = spawn_blocking(move || {
            let _running = running;
            call.run(&workspace, &seen)
        });
        let mut calls = self.0.calls.subscribe();
        let closing = async move {
            let _ = calls.wait_for(|calls| calls.closed).await;
        };
        let why = tokio::select! {
            result = &mut work => return finished(result),
            () = &mut cancelled => Why::Cancelled,
            () = closing => Why::Cancelled,
            () = sleep(limit) => Why::OutOfTime(limit),
        };
        stop.0.now(why);
        match timeout(STOP_WITHIN, work).await {
            Ok(result) => finished(result),
            Err(_) => Answer::refused(format!(
                "{why}, but the call has not come to an end. What it does can still take effect."
            )),
        }
    }

    fn begin(&self) -> Option<Running> {
        let began = self.0.calls.send_if_modified(|calls| {
            calls.running += usize::from(!calls.closed);
            !calls.closed
        });
        began.then(|| Running(self.0.clone()))
    }

    /// Stops every call and refuses new ones. `Ok` proves that everything has ended that the
    /// commands had started, as far as [`byok_platform::process_tree`] can. The call can be
    /// repeated.
    pub async fn close(&self) -> Result<(), StillRunning> {
        self.0.calls.send_modify(|calls| calls.closed = true);
        let mut calls = self.0.calls.subscribe();
        let idle = calls.wait_for(|calls| calls.running == 0);
        if timeout(STOP_WITHIN, idle).await.is_err() {
            return Err(StillRunning("a tool call has not come to an end".into()));
        }
        let workspace = self.0.clone();
        let ended = spawn_blocking(move || {
            let mut result = Ok(());
            lock(&workspace.leftovers).retain_mut(|leftover| {
                let ended = leftover.end();
                let left = ended.is_err();
                result = std::mem::replace(&mut result, Ok(())).and(ended);
                left
            });
            result
        });
        match ended.await {
            Ok(result) => result.map_err(StillRunning),
            Err(error) => Err(StillRunning(error.to_string())),
        }
    }
}

/// Follows the links in the path of the workspace itself, which the user has chosen.
fn resolve(path: &Path) -> io::Result<Directory> {
    Directory::open(&path.canonicalize()?)
}

fn finished(result: Result<Result<String, String>, tokio::task::JoinError>) -> Answer {
    Answer::new(result.unwrap_or_else(|error| Err(format!("The tool broke down: {error}"))))
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

#[derive(Clone, Copy, Debug)]
enum Why {
    Cancelled,
    OutOfTime(Duration),
}

impl fmt::Display for Why {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Cancelled => f.write_str("Cancelled"),
            Self::OutOfTime(limit) => write!(f, "Stopped after {} seconds", limit.as_secs()),
        }
    }
}

/// Tells the thread of a call to stop.
#[derive(Debug, Default)]
struct Stop {
    why: Mutex<Option<Why>>,
    changed: Condvar,
}

impl Stop {
    fn now(&self, why: Why) {
        lock(&self.why).get_or_insert(why);
        self.changed.notify_all();
    }

    fn why(&self) -> Option<Why> {
        *lock(&self.why)
    }

    fn wait(&self, time: Duration) -> Option<Why> {
        let why = self
            .changed
            .wait_timeout_while(lock(&self.why), time, |why| why.is_none())
            .unwrap_or_else(PoisonError::into_inner);
        *why.0
    }

    /// For a call that has changed nothing yet.
    fn check(&self) -> Result<(), String> {
        match self.why() {
            Some(why) => Err(format!("{why}. Nothing was changed.")),
            None => Ok(()),
        }
    }
}

struct StopOnDrop(Arc<Stop>);

impl Drop for StopOnDrop {
    fn drop(&mut self) {
        self.0.now(Why::Cancelled);
    }
}

/// The path that a model gave, relative to the workspace.
fn relative(text: &str) -> Result<PathBuf, String> {
    let refused = |why: &str| {
        let text: String = text.chars().take(200).collect();
        Err(format!("`{}` {why}", shown(Path::new(&text))))
    };
    if text.len() > MAX_PATH || text.contains('\0') {
        return refused("is not a path. Nothing was done.");
    }
    let mut path = PathBuf::new();
    for part in Path::new(text).components() {
        match part {
            Component::CurDir => {}
            // Only a shell knows that name, and a directory that has it is a trap for one.
            Component::Normal(name) if path.as_os_str().is_empty() && name == "~" => {
                return refused("starts in the home directory. Give a path inside the workspace.");
            }
            Component::Normal(name) => path.push(name),
            Component::ParentDir | Component::RootDir | Component::Prefix(_) => {
                return refused(
                    "can lead out of the workspace. Give a path relative to the workspace, \
                     without `..`.",
                );
            }
        }
    }
    Ok(path)
}

/// Like [`relative`], for a tool that needs a file.
fn file_path(text: &str) -> Result<PathBuf, String> {
    let path = relative(text)?;
    if path.as_os_str().is_empty() {
        return Err("`path` names no file.".into());
    }
    Ok(path)
}

impl Workspace {
    /// Why `path` could not be used as a `wanted`, so that a model can do better.
    fn explain(&self, path: &Path, wanted: Kind, error: &io::Error) -> String {
        let mut seen = PathBuf::new();
        for part in path.components() {
            seen.push(part);
            let last = seen == path;
            let name = shown(&seen);
            match self.root.kind(&seen) {
                Ok(Kind::Link) => {
                    return format!(
                        "`{name}` is a link, and the file tools follow none. If it leads to a \
                         place in the workspace, use the path of that place."
                    );
                }
                Ok(Kind::File) if !last || wanted == Kind::Directory => {
                    return format!("`{name}` is a file, not a directory.");
                }
                Ok(Kind::Directory) if last && wanted == Kind::File => {
                    return format!("`{name}` is a directory, not a file.");
                }
                Ok(Kind::Other) => return format!("`{name}` is neither a file nor a directory."),
                Ok(Kind::File | Kind::Directory) => {}
                Err(error) if error.kind() == io::ErrorKind::NotFound => {
                    return format!("`{name}` does not exist.");
                }
                Err(_) => break,
            }
        }
        if error.kind() == io::ErrorKind::PermissionDenied {
            return format!("There is no permission for this on `{}`.", shown(path));
        }
        format!("`{}` cannot be used: {error}", shown(path))
    }

    /// Replaces the file that was `seen` under this path, or creates it.
    fn replace(
        &self,
        path: &Path,
        bytes: &[u8],
        seen: Option<FileVersion>,
        stop: &Stop,
    ) -> Result<(), String> {
        stop.check()?;
        self.root
            .replace_file(path, bytes, seen)
            .map_err(|error| match error {
                ReplaceError::Changed => format!(
                    "Somebody else changed `{}` during this call. It keeps what they wrote. Read \
                     it again.",
                    shown(path)
                ),
                ReplaceError::Io(error) => {
                    let why = self.explain(path, Kind::File, &error);
                    format!("{why} Nothing was changed.")
                }
            })
    }
}

fn write_about() -> (String, Value, &'static [&'static str]) {
    (
        format!(
            "Write a text file in the workspace. Creates the file and missing directories, or \
             replaces the whole old file. At most {} MB. Use edit_file to change a part of a file.",
            MAX_FILE >> 20
        ),
        json!({
            "path": { "type": "string", "description": "Relative to the workspace." },
            "content": { "type": "string", "description": "The whole new file." },
        }),
        &["path", "content"],
    )
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Write {
    path: String,
    content: String,
}

impl Call for Write {
    fn run(self: Box<Self>, workspace: &Workspace, stop: &Stop) -> Result<String, String> {
        let path = file_path(&self.path)?;
        if self.content.len() > MAX_FILE {
            return Err(format!(
                "The content is larger than {} MB. Nothing was changed.",
                MAX_FILE >> 20
            ));
        }
        let _one_at_a_time = lock(&workspace.changes);
        stop.check()?;
        if let Some(parent) = path.parent() {
            workspace
                .root
                .create_shared_dir_all(parent)
                .map_err(|error| workspace.explain(parent, Kind::Directory, &error))?;
        }
        let seen = match workspace.root.open_file(&path) {
            Ok(file) => FileVersion::of(&file).map(Some),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error),
        }
        .map_err(|error| workspace.explain(&path, Kind::File, &error))?;
        workspace.replace(&path, self.content.as_bytes(), seen, stop)?;
        Ok(format!(
            "{} `{}` with {} bytes.",
            if seen.is_some() {
                "Replaced"
            } else {
                "Created"
            },
            shown(&path),
            self.content.len()
        ))
    }
}
