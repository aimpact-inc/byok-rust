//! The tools of the built-in agent, as [Pi](https://github.com/earendil-works/pi) has them.
//!
//! `read` and `web_fetch` are always open. What `bash`, `edit` and `write` may do is a decision of the
//! user or of the Host:
//!
//! - While the user lets the agents [work without asking](Launch::without_asking), they have the rights
//!   of the user, on every path.
//! - Otherwise nobody answers a question, so `bash` is refused, and `edit` and `write` stay in the
//!   working directory, outside `.git` and `.agents` there. No command passes: to tell the harmless
//!   ones would mean to judge the text of a shell command, and no sandbox would catch a wrong guess.
//! - With a [`ToolGate`](byok_runtime::ToolGate) the Host decides about each call instead.
//!
//! A task that names a [scope](Launch::file_scope) keeps all the file tools inside it.
//!
//! **`bash` is no sandbox, also with a scope.** A command reads and writes every file of the user
//! and uses the network, and no check of a path can change that. So a scope is only taken together
//! with a [`ToolGate`](byok_runtime::ToolGate), see [`byok_runtime::open`]. Whoever calls
//! [`Tools::call`] asks it before every call. Then each command is a decision of the Host.
//!
//! When a command is cancelled or runs out of time, its whole process tree ends before the call
//! returns. What an ordinary command leaves in the background goes on until [`Tools::close`]. When
//! this process dies, the owner of its tree ends all of it, see [`byok_platform::process_tree`] for
//! what can escape on each system.
//!
//! What a model sees is the same as in Pi, byte for byte, except for what `docs/architecture.md`
//! lists. `definitions.json` and the cases in `tests/pi_golden` come from there.

mod arguments;
mod bash;
mod edit;
mod files;
pub(crate) use files::Workspace;
mod image;
mod overflow;
mod read;
pub(crate) mod text;
mod todo;
mod web_fetch;
mod write;

use byok_platform::process_tree::ProcessTrees;
use byok_runtime::{FileRoot, Launch, StillRunning};
use files::{By, Files};
pub(crate) use image::attached;
use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde_json::Value;
use std::collections::BTreeMap;
use std::ffi::OsString;
use std::future::{Future, pending};
use std::path::{Path, PathBuf};
use std::pin::pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Mutex, MutexGuard, PoisonError};
use std::time::Duration;
use std::{fmt, io};
use tokio::sync::{oneshot, watch};
use tokio::task::spawn_blocking;
use tokio::time::{Instant, sleep, timeout, timeout_at};

/// The largest file that is edited, or shown as an image.
const MAX_FILE: usize = 32 * 1024 * 1024;
/// For a file on a disk that does not answer.
const FILE_LIMIT: Duration = Duration::from_secs(120);
/// How long a call may take to stop after it was cancelled or ran out of time. Longer than a
/// command takes to end.
const STOP_WITHIN: Duration = Duration::from_secs(15);

/// What an agent is told about a tool.
#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Definition {
    pub name: String,
    pub description: String,
    /// JSON Schema, in the subset that draft 7 and 2020-12 share.
    pub input_schema: Value,
    /// The tool changes nothing. Such calls may run side by side, also next to a change, and may be
    /// repeated when an answer was lost.
    #[serde(default)]
    pub reads_only: bool,
}

/// The same for every session, directory and system. A vendor caches the start of a conversation by
/// its bytes, so one that changed would make the user pay for the whole history again.
pub fn definitions() -> &'static [Definition] {
    static DEFINITIONS: LazyLock<Vec<Definition>> = LazyLock::new(|| {
        let mut definitions: Vec<Definition> =
            serde_json::from_str(include_str!("tools/definitions.json"))
                .expect("the file is part of the program");
        for tool in &mut definitions {
            tool.reads_only = tool.name == "read";
        }
        definitions.push(web_fetch::definition());
        definitions.push(todo::definition());
        definitions
    });
    &DEFINITIONS
}

/// Tools allowed in a [`Launch::read_only`] session. `todo` mutates only session-local task state
/// (so it is not `reads_only` / parallel), but changes nothing outside the session.
pub(crate) fn is_for_read_only(tool: &Definition) -> bool {
    tool.reads_only || tool.name == "todo"
}

/// The answer to a call, for the model.
#[derive(Clone, Debug, PartialEq)]
pub struct Answer {
    pub text: String,
    /// Only for a model that takes images.
    pub image: Option<Image>,
    /// Host-private structured metadata (never sent to the model; used by `todo` progress folding).
    pub details: Option<Value>,
    pub failed: bool,
}

#[derive(Clone, PartialEq, Eq)]
pub struct Image {
    pub mime_type: &'static str,
    pub bytes: Vec<u8>,
}

impl fmt::Debug for Image {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Image({}, {} bytes)", self.mime_type, self.bytes.len())
    }
}

impl From<String> for Answer {
    fn from(text: String) -> Self {
        Self {
            text,
            image: None,
            details: None,
            failed: false,
        }
    }
}

impl From<Result<Self, String>> for Answer {
    fn from(result: Result<Self, String>) -> Self {
        result.unwrap_or_else(|text| Self {
            failed: true,
            ..text.into()
        })
    }
}

/// The parsed arguments of a call. It runs on a thread that may block.
trait Call: Send {
    fn check(&self) -> Result<(), String> {
        Ok(())
    }
    fn limit(&self) -> Option<Duration> {
        Some(FILE_LIMIT)
    }
    fn stopped(&self, why: Why) -> String {
        why.to_string()
    }
    fn run(self: Box<Self>, session: &Session, stop: &Stop) -> Result<Answer, String>;
}

fn parse<T: DeserializeOwned + Call + 'static>(arguments: Value) -> Result<Box<dyn Call>, String> {
    let call: T = serde_json::from_value(arguments).map_err(|error| error.to_string())?;
    call.check()?;
    Ok(Box::new(call))
}

enum Prepared {
    Blocking(Box<dyn Call>),
    WebFetch(web_fetch::WebFetch),
}

impl Prepared {
    fn limit(&self) -> Option<Duration> {
        match self {
            Self::Blocking(call) => call.limit(),
            Self::WebFetch(_) => Some(web_fetch::LIMIT),
        }
    }

    fn stopped(&self, why: Why) -> String {
        match self {
            Self::Blocking(call) => call.stopped(why),
            Self::WebFetch(_) => web_fetch::stopped(why),
        }
    }
}

impl Definition {
    pub(crate) fn checked_arguments(&self, arguments: Value) -> Result<Value, String> {
        if self.name == "todo" {
            return Ok(arguments);
        }
        arguments::checked(&self.name, &self.input_schema, arguments)
    }
}

fn prepare(name: &str, arguments: Value) -> Result<Prepared, String> {
    match name {
        "todo" => todo::parse(arguments).map(Prepared::Blocking),
        "read" => parse::<read::Read>(arguments).map(Prepared::Blocking),
        "bash" => parse::<bash::Bash>(arguments).map(Prepared::Blocking),
        "edit" => parse::<edit::Edit>(arguments).map(Prepared::Blocking),
        "write" => parse::<write::Write>(arguments).map(Prepared::Blocking),
        "web_fetch" => {
            let fetch: web_fetch::WebFetch =
                serde_json::from_value(arguments).map_err(|error| error.to_string())?;
            fetch.check()?;
            Ok(Prepared::WebFetch(fetch))
        }
        _ => Err(format!("Tool {name} not found")),
    }
}

/// The tools of one session.
#[derive(Debug)]
pub struct Tools(Arc<Session>);

struct Session {
    cwd: PathBuf,
    runs_commands: bool,
    /// For the output of commands that is too long for an answer.
    scratch: PathBuf,
    files: Arc<Files>,
    env: Arc<BTreeMap<OsString, OsString>>,
    trees: Arc<ProcessTrees>,
    /// One change at a time, so that no call replaces what another one has just written.
    changes: Arc<Mutex<()>>,
    /// Session-scoped task list for the built-in `todo` tool.
    todos: Mutex<todo::TodoStore>,
    calls: watch::Sender<Calls>,
    leftovers: Mutex<Vec<bash::Leftover>>,
    bash_handoff: Option<AtomicU64>,
}

/// The environment can hold secrets of the user, so it is left out.
impl fmt::Debug for Session {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Session")
            .field("cwd", &self.cwd)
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
struct Running(Arc<Session>);

impl Drop for Running {
    fn drop(&mut self) {
        self.0.calls.send_modify(|calls| calls.running -= 1);
    }
}

impl Tools {
    /// Commands get `launch.env` and nothing of the environment of this process. A variable that
    /// holds the provider key or the address of an MCP server is left out.
    ///
    /// With a scope the file tools stay in its directories and follow no link there. The same holds
    /// for changes, in the working directory, when nobody answers for the user. It does not make the
    /// temporary directory writable: the skills of the task are there, and nothing but a command needs
    /// a place for files of its own.
    pub fn open(launch: &Launch, trees: Arc<ProcessTrees>) -> io::Result<Self> {
        let cwd = std::path::absolute(&launch.cwd)?;
        // A command that wrote too much is answered with the name of a file there.
        let scratch = std::path::absolute(&launch.scratch)?;
        let may_do_all = launch.without_asking || launch.tool_gate.is_some();
        let limit = match &launch.file_scope {
            Some(roots) => {
                let mut roots = roots.clone();
                roots.push(FileRoot {
                    path: scratch.clone(),
                    writable: false,
                });
                Some((By::Task, roots))
            }
            None if may_do_all => None,
            None => {
                let path = cwd.clone();
                let writable = true;
                Some((By::User, vec![FileRoot { path, writable }]))
            }
        };
        let limit = limit.as_ref().map(|(by, roots)| (*by, &**roots));
        let key = launch.provider_key.iter().map(|key| key.expose());
        let search = launch.search_keys.secrets();
        let servers = launch.mcp_servers.iter().map(|server| &*server.url);
        let secrets: Vec<&str> = key
            .chain(search)
            .chain(servers)
            .filter(|s| !s.is_empty())
            .collect();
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
        let mut files = Files::new(cwd.clone(), &launch.env, limit)?;
        let redact = crate::redact::Redactor::with_search(
            launch.provider_key.as_ref(),
            &launch.search_keys,
            &launch.mcp_servers,
        );
        files.overflow = Some(Arc::new(overflow::Overflow::new(scratch.clone(), redact)?));
        Ok(Self(Arc::new(Session {
            files: Arc::new(files),
            cwd,
            runs_commands: may_do_all,
            scratch,
            env: Arc::new(env),
            trees,
            changes: Arc::default(),
            todos: Mutex::default(),
            calls: watch::Sender::default(),
            leftovers: Mutex::default(),
            bash_handoff: None,
        })))
    }

    /// Builds a read-only handle solely for inspecting tool definitions during offline input
    /// preparation (`ADR-0015`), never enabling command execution or carrying credentials.
    pub(crate) fn for_prepare(
        cwd: &Path,
        scratch: &Path,
        env: &BTreeMap<OsString, OsString>,
        trees: Arc<ProcessTrees>,
    ) -> io::Result<Self> {
        let cwd = std::path::absolute(cwd)?;
        let scratch = std::path::absolute(scratch)?;
        let roots = vec![FileRoot {
            path: cwd.clone(),
            writable: true,
        }];
        Ok(Self(Arc::new(Session {
            files: Arc::new(Files::new(cwd.clone(), env, Some((By::User, &roots)))?),
            cwd,
            runs_commands: false,
            scratch,
            env: Arc::new(BTreeMap::new()),
            trees,
            changes: Arc::default(),
            todos: Mutex::default(),
            calls: watch::Sender::default(),
            leftovers: Mutex::default(),
            bash_handoff: None,
        })))
    }

    /// Shares workspace, file scope, write serialization, command policy, scrubbed env and process
    /// trees with a subagent while giving it an independent call lifecycle and leftover pool so
    /// closing one subagent never closes its parent or siblings.
    pub(crate) fn for_subagent(&self) -> Self {
        Self(Arc::new(Session {
            cwd: self.0.cwd.clone(),
            runs_commands: self.0.runs_commands,
            scratch: self.0.scratch.clone(),
            files: self.0.files.clone(),
            env: self.0.env.clone(),
            trees: self.0.trees.clone(),
            changes: self.0.changes.clone(),
            todos: Mutex::default(),
            calls: watch::Sender::default(),
            leftovers: Mutex::default(),
            bash_handoff: None,
        }))
    }

    #[cfg(feature = "testing")]
    pub(crate) fn enable_bash_handoff(&mut self) {
        Arc::get_mut(&mut self.0)
            .unwrap_or_else(|| unreachable!())
            .bash_handoff = Some(AtomicU64::new(0));
    }

    pub(crate) fn bash_handoff_epoch(&self, name: &str) -> Option<u64> {
        if name != "bash" {
            return None;
        }
        self.0
            .bash_handoff
            .as_ref()
            .map(|epoch| epoch.load(Ordering::Relaxed))
    }

    pub(crate) fn hand_off_bash(&self) {
        if let Some(epoch) = &self.0.bash_handoff {
            epoch.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub(crate) fn clone_handle(&self) -> Self {
        Self(self.0.clone())
    }

    /// Moves any background command trees that could not be reaped during a subagent's teardown
    /// (for example a Linux contested orphan while sibling trees still run) into this parent
    /// session so `PiControl::close` reaps all trees concurrently.
    pub(crate) fn adopt_leftovers(&self, from: &Self) {
        let mut drained = Vec::new();
        std::mem::swap(&mut *lock(&from.0.leftovers), &mut drained);
        if !drained.is_empty() {
            lock(&self.0.leftovers).extend(drained);
        }
    }

    pub(crate) fn stop_calls(&self) {
        self.0.calls.send_modify(|calls| calls.closed = true);
    }

    pub(crate) fn is_idle(&self) -> bool {
        self.0.calls.borrow().running == 0
    }

    pub(crate) fn has_leftovers(&self) -> bool {
        !lock(&self.0.leftovers).is_empty()
    }

    pub(crate) fn env(&self) -> &BTreeMap<OsString, OsString> {
        &self.0.env
    }

    pub(crate) fn cwd(&self) -> &Path {
        &self.0.cwd
    }

    pub(crate) fn scratch(&self) -> &Path {
        &self.0.scratch
    }

    pub(crate) async fn bound_mcp_result(
        &self,
        result: Value,
        can_read: bool,
    ) -> Result<Value, String> {
        let Some(overflow) = self
            .0
            .files
            .overflow
            .clone()
            .filter(|_| overflow::Overflow::needs_mcp_spill(&result))
        else {
            return Ok(result);
        };
        let running = self.begin().ok_or("the call was cancelled")?;
        spawn_blocking(move || {
            let _running = running;
            overflow.mcp(result, can_read)
        })
        .await
        .map_err(|error| error.to_string())
    }

    /// Runs a tool to its end. As soon as `cancelled` is ready, or when the returned future is
    /// dropped, the call stops, with everything that a command has started.
    pub async fn call(
        &self,
        name: &str,
        arguments: Value,
        cancelled: impl Future<Output = ()>,
    ) -> Answer {
        let Some(tool) = definitions().iter().find(|tool| tool.name == name) else {
            return Err(format!("Tool {name} not found")).into();
        };
        match tool.checked_arguments(arguments) {
            Ok(arguments) => self.call_checked(name, arguments, cancelled, None).await,
            Err(error) => Err(error).into(),
        }
    }

    /// The Pi gate has already seen these arguments. Never repair them again after approval.
    pub(crate) async fn call_checked(
        &self,
        name: &str,
        arguments: Value,
        cancelled: impl Future<Output = ()>,
        handed: Option<BashHandoff>,
    ) -> Answer {
        let prepared = match prepare(name, arguments) {
            Ok(prepared) => prepared,
            Err(error) => return Err(error).into(),
        };
        let mut cancelled = pin!(cancelled);
        let is_cancelled = tokio::select! {
            biased;
            () = &mut cancelled => true,
            () = std::future::ready(()) => false,
        };
        let Some(running) = self.begin().filter(|_| !is_cancelled) else {
            return Err(prepared.stopped(Why::Cancelled)).into();
        };

        let limit = prepared.limit();
        let mut calls = self.0.calls.subscribe();
        let closing = async move {
            let _ = calls.wait_for(|calls| calls.closed).await;
        };
        let out_of_time = async {
            match limit {
                Some(limit) => sleep(limit).await,
                None => pending().await,
            }
        };
        match prepared {
            Prepared::WebFetch(fetch) => {
                let page = tokio::select! {
                    result = fetch.run() => match result {
                        Ok(page) => page,
                        Err(error) => return Err(error).into(),
                    },
                    () = &mut cancelled => return Err(web_fetch::stopped(Why::Cancelled)).into(),
                    () = closing => return Err(web_fetch::stopped(Why::Cancelled)).into(),
                    () = out_of_time => return Err(web_fetch::stopped(Why::OutOfTime)).into(),
                };
                let overflow = self.0.files.overflow.clone();
                finished(
                    spawn_blocking(move || {
                        let _running = running;
                        Ok(page.answer(overflow.as_deref()))
                    })
                    .await,
                )
            }
            Prepared::Blocking(call) => {
                let stop = StopOnDrop(Arc::new(Stop {
                    why: Mutex::default(),
                    handed: Mutex::new(handed),
                }));
                let (seen, session) = (stop.0.clone(), self.0.clone());
                let mut work = spawn_blocking(move || {
                    let _running = running;
                    call.run(&session, &seen)
                });
                let why = tokio::select! {
                    result = &mut work => return finished(result),
                    () = &mut cancelled => Why::Cancelled,
                    () = closing => Why::Cancelled,
                    () = out_of_time => Why::OutOfTime,
                };
                stop.0.now(why);
                match timeout(STOP_WITHIN, work).await {
                    Ok(result) => finished(result),
                    Err(_) => Err(format!(
                        "{why}, but the call has not come to an end. What it does can still take effect."
                    ))
                    .into(),
                }
            }
        }
    }

    fn begin(&self) -> Option<Running> {
        let began = self.0.calls.send_if_modified(|calls| {
            calls.running += usize::from(!calls.closed);
            !calls.closed
        });
        began.then(|| Running(self.0.clone()))
    }

    #[cfg(test)]
    pub(crate) fn hold_call(&self) -> Option<impl Drop> {
        self.begin()
    }

    /// Stops every call and refuses new ones. `Ok` proves that everything has ended that the
    /// commands had started, as far as [`byok_platform::process_tree`] can. It answers `within` the
    /// time. The call can be repeated.
    pub async fn close(&self, within: Duration) -> Result<(), StillRunning> {
        let deadline = Instant::now() + within;
        self.0.calls.send_modify(|calls| calls.closed = true);
        let mut calls = self.0.calls.subscribe();
        let idle = calls.wait_for(|calls| calls.running == 0);
        if timeout_at(deadline, idle).await.is_err() {
            return Err(StillRunning("a tool call has not come to an end".into()));
        }
        let session = self.0.clone();
        // All at once: on Linux an orphan that several trees can have created is only ended when all
        // of them are to end.
        let ended = spawn_blocking(move || -> Result<(), String> {
            let mut leftovers = lock(&session.leftovers);
            let ended: Vec<Result<(), String>> = std::thread::scope(|scope| {
                let ending: Vec<_> = leftovers
                    .iter_mut()
                    .map(|left| {
                        let rest = deadline.saturating_duration_since(Instant::now());
                        scope.spawn(move || left.end(rest, |_, _| {}))
                    })
                    .collect();
                let broken = |_| Err("ending a command broke down".into());
                let ended = ending.into_iter();
                ended
                    .map(|thread| thread.join().unwrap_or_else(broken))
                    .collect()
            });
            let mut left = ended.iter().map(Result::is_err);
            leftovers.retain(|_| left.next().unwrap_or(true));
            ended.into_iter().collect()
        });
        match timeout_at(deadline, ended).await {
            Ok(Ok(result)) => result.map_err(StillRunning),
            Ok(Err(error)) => Err(StillRunning(error.to_string())),
            Err(_) => Err(StillRunning("what a command left has not ended".into())),
        }
    }
}

fn finished(result: Result<Result<Answer, String>, tokio::task::JoinError>) -> Answer {
    result
        .unwrap_or_else(|error| Err(format!("The tool broke down: {error}")))
        .into()
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

#[derive(Clone, Copy, Debug)]
enum Why {
    Cancelled,
    OutOfTime,
}

/// For the file tools.
impl fmt::Display for Why {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Cancelled => f.write_str("Operation aborted"),
            Self::OutOfTime => write!(
                f,
                "Operation timed out after {} seconds",
                FILE_LIMIT.as_secs()
            ),
        }
    }
}

#[derive(Debug)]
pub(crate) struct BashHandoff {
    pub(crate) request_epoch: u64,
    pub(crate) response: oneshot::Sender<Answer>,
}

/// Tells the thread of a call to stop.
#[derive(Debug, Default)]
struct Stop {
    why: Mutex<Option<Why>>,
    handed: Mutex<Option<BashHandoff>>,
}

impl Stop {
    fn now(&self, why: Why) {
        lock(&self.why).get_or_insert(why);
    }

    fn why(&self) -> Option<Why> {
        *lock(&self.why)
    }

    /// For a call that has changed nothing yet.
    fn check(&self) -> Result<(), String> {
        self.why().map_or(Ok(()), |why| Err(why.to_string()))
    }
}

struct StopOnDrop(Arc<Stop>);

impl Drop for StopOnDrop {
    fn drop(&mut self) {
        self.0.now(Why::Cancelled);
    }
}
