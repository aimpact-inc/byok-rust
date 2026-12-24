//! Drives the command line programs of Codex and Claude Code. No type of `oar` leaves this module.
//!
//! `oar` starts an agent with the environment of this process, and that is the environment that the
//! device made for the agent. The overlay of `oar` only adds to it what the proxy must not see.
//!
//! `oar` also starts the processes itself. It ends what it can still find, but not a process that a
//! tool of the agent detached, and it does not say so. Only the device can prove the end, through
//! the tree that it holds of this process.

// `oar` adds variants without notice. What this module does not know, it does not translate.
#![allow(clippy::wildcard_enum_match_arm)]

mod app_server;
mod subscription;
mod turns;
mod without_proxy;

use crate::Driver;
use crate::skills::{CODEX_SKILL_ARGS, StagedCodex, stage_claude, stage_codex, validate};
use async_trait::async_trait;
use byok_kernel::Executor;
use byok_runtime::{
    Control, ControlError, Descriptor, FailureClass, Found, Launch, OpenError, ProviderKey,
    Runtime, Session, SessionRef, StillRunning, Unavailable, UnavailableCause, UserInput,
};
use oar::{
    ConfigurationCategory, ControlOutcome, EventBody, Installation, InstallationCode, McpServer,
    McpStartupStatus, ProbeOptions, RejectionCode, ResponseBody, SessionOptions, Subscription,
    UserConfiguration,
};
use serde_json::json;
use std::collections::BTreeSet;
use std::fmt;
use std::path::Path;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;
use subscription::Account;
use tokio::task::spawn_blocking;
use tokio::time::{Instant, timeout};
use turns::{Running, Turns};
use without_proxy::WithoutProxy;

/// How many events wait for the device. A fast model needs ten minutes to write as many.
const EVENTS: usize = 64 * 1024;
/// How much of the raw frames `oar` keeps.
const RETAINED_BYTES: usize = 1024 * 1024;
/// Shorter than the device waits before it ends the process tree.
const DISPOSE_WITHIN: Duration = Duration::from_secs(4);
/// How long the agent may take to begin a turn that a steer or an interrupt is for.
const BEGIN_WITHIN: Duration = Duration::from_secs(60);
/// How long the agent may take to tell what it is signed in with, or what the user has configured.
const ASKED_WITHIN: Duration = Duration::from_secs(25);
/// Between two tries to reach a turn.
const RETRY_EVERY: Duration = Duration::from_millis(50);

/// The drivers of this program.
pub fn drivers() -> Vec<Driver> {
    vec![
        Driver {
            descriptor: CODEX.descriptor(),
            runtime: |_| Box::new(Cli::new(&CODEX)),
        },
        Driver {
            descriptor: CLAUDE.descriptor(),
            runtime: |_| Box::new(Cli::new(&CLAUDE)),
        },
    ]
}

/// What differs between the agents.
#[derive(Debug)]
struct Agent {
    /// `oar` uses the same one.
    id: &'static str,
    /// The oldest version that the tests have run.
    oldest: &'static str,
    /// The arguments that make the agent take the key over its stdin and keep it in memory.
    provider_key: Option<&'static [&'static str]>,
    /// `oar` turns the approvals of an agent off when it is not told otherwise.
    native_permissions: Option<&'static str>,
    args: &'static [&'static str],
    /// The arguments after which the agent runs every tool of these MCP servers without asking. The
    /// device asks for those itself. What the user forbids stays forbidden.
    allow_servers: fn(&[&str]) -> Vec<String>,
    without_proxy: WithoutProxy,
    /// See [`Turns`].
    names_inputs: bool,
    /// See [`Turns`].
    counts_cache_apart: bool,
    account: Account,
    /// The agent reports the start of each MCP server, and a prompt before that misses its tools.
    reports_mcp: bool,
    read_only: ReadOnly,
    skills: SkillsMode,
}

#[derive(Clone, Copy, Debug)]
enum SkillsMode {
    WorkspaceAgentsDir,
    ClaudePluginDir,
}

/// How an agent is kept from every change. What the user allows it otherwise does not count.
#[derive(Clone, Copy, Debug)]
enum ReadOnly {
    /// Codex gets no shell, although it then reads no files: a command that a rule of the user allows
    /// runs outside of every sandbox. The read-only sandbox is for its other tools.
    WithoutShell,
    /// The built-in tools that Claude Code keeps. A list of those that it may not use would miss the
    /// next one that runs commands.
    Tools(&'static str),
}

impl ReadOnly {
    fn apply(self, options: &mut SessionOptions) {
        match self {
            Self::WithoutShell => {
                // `oar` then also turns the questions of Codex off, because nobody would answer them,
                // and repeats the sandbox when it resumes a session.
                options.native_permissions = None;
                let sandbox = Some("read-only".into());
                options.env.insert("OAR_CODEX_SANDBOX".into(), sandbox);
                for setting in [
                    "features.shell_tool=false",
                    "features.plugins=false",
                    "features.apps=false",
                ] {
                    options.launch_args.extend(["-c".into(), setting.into()]);
                }
            }
            Self::Tools(tools) => {
                options.launch_args.push(format!("--tools={tools}"));
                options.user_configuration = Some(UserConfiguration::Partial {
                    exclude: vec![ConfigurationCategory::Mcp],
                });
            }
        }
    }
}

const CODEX: Agent = Agent {
    id: "codex",
    oldest: "0.179.0",
    provider_key: Some(&["-c", "cli_auth_credentials_store=\"ephemeral\""]),
    native_permissions: Some("inherit"),
    args: &[],
    // Codex has a setting for this, but `oar` replaces every other setting of a server that it adds.
    // So Codex asks for a tool that does not say of itself that it is harmless, and is refused.
    allow_servers: |_| Vec::new(),
    without_proxy: WithoutProxy {
        files: without_proxy::env_file,
        settings: None,
    },
    names_inputs: false,
    counts_cache_apart: false,
    account: Account::AppServer,
    reports_mcp: true,
    read_only: ReadOnly::WithoutShell,
    skills: SkillsMode::WorkspaceAgentsDir,
};

const CLAUDE: Agent = Agent {
    id: "claude",
    oldest: "2.1.353",
    provider_key: None,
    // `oar` cannot leave the mode to the user here, so `defaultMode` of the user does not apply. The
    // rules of the user do, and everything else is denied.
    native_permissions: None,
    args: &["--permission-mode", "default"],
    allow_servers: |names| {
        let servers = names.iter().map(|name| format!("mcp__{name}"));
        let servers = servers.collect::<Vec<_>>().join(",");
        vec![format!("--allowedTools={servers}")]
    },
    without_proxy: WithoutProxy {
        files: without_proxy::claude_settings,
        settings: Some("--settings"),
    },
    names_inputs: true,
    counts_cache_apart: true,
    account: Account::AuthStatus,
    reports_mcp: false,
    read_only: ReadOnly::Tools("Read,Glob,Grep,WebFetch,WebSearch,TodoWrite,ToolSearch"),
    skills: SkillsMode::ClaudePluginDir,
};

impl Agent {
    fn descriptor(&self) -> Descriptor {
        let Ok(id) = Executor::new(self.id) else {
            unreachable!("the id is not empty")
        };
        Descriptor {
            id,
            steer: true,
            resume: true,
            mcp_servers: true,
            // An agent runs some of its tools without asking.
            tool_gate: false,
            provider_key: self.provider_key.is_some(),
            effort: true,
            instructions: true,
            file_scope: false,
            usage_per_request: false,
            read_only: true,
            provider: false,
            subscription: true,
            images: true,
            skills: true,
        }
    }

    fn unavailable(&self, cause: UnavailableCause, reason: &str) -> OpenError {
        let reason = format!("{}: {reason}", self.id);
        OpenError::Unavailable(Unavailable { cause, reason })
    }

    /// The agent that `launch` names, or the one that the user has installed.
    async fn installation(&self, launch: &Launch) -> Result<Installation, OpenError> {
        use UnavailableCause::{NotExecutable, NotInstalled, TimedOut, TooOld, Unrecognized};
        // Without it `oar` takes the home directory from the user table of the system.
        let home = if cfg!(windows) { "USERPROFILE" } else { "HOME" };
        let mut names = launch.env.keys();
        if !names.any(|name| name.eq_ignore_ascii_case(home)) {
            return Err(OpenError::Failed(format!("the environment has no {home}")));
        }
        let mut probe = ProbeOptions::default();
        if let Some(path) = &launch.executable {
            // `oar` would search `PATH` for anything else.
            let path = path.is_absolute().then(|| path.to_str()).flatten();
            let path =
                path.ok_or_else(|| self.unavailable(NotInstalled, "the path is not absolute"))?;
            let name = oar::executable_override(self.id);
            probe.env.insert(name, Some(path.to_owned()));
        }
        let found = match oar::probe_installation(self.id, &probe).await {
            Err(error @ oar::Error::Timeout(_)) => {
                return Err(self.unavailable(TimedOut, &error.to_string()));
            }
            Err(error) => return Err(self.unavailable(Unrecognized, &error.to_string())),
            Ok(Installation::NotFound) => {
                return Err(self.unavailable(NotInstalled, "the executable does not exist"));
            }
            Ok(Installation::Unsupported { code, reason, .. }) => {
                let cause = match code {
                    InstallationCode::VersionUnsupported => TooOld,
                    InstallationCode::ReadinessFailed => NotExecutable,
                    _ => Unrecognized,
                };
                return Err(self.unavailable(cause, &reason));
            }
            Ok(found) => found,
        };
        if !oar::version_at_least(found.version(), self.oldest) {
            let version = found.version().unwrap_or("an unknown version");
            let reason = format!("{version} is older than {}", self.oldest);
            return Err(self.unavailable(TooOld, &reason));
        }
        if launch.subscription {
            let asked = self.account.is_subscription(command(&found)?, &launch.cwd);
            match timeout(ASKED_WITHIN, asked).await {
                Ok(Ok(true)) => {}
                Ok(Ok(false)) => return Err(OpenError::Missing("subscription".into())),
                Ok(Err(error)) => return Err(self.unavailable(Unrecognized, &error.to_string())),
                Err(_) => return Err(self.unavailable(TimedOut, "it did not tell its account")),
            }
        }
        Ok(found)
    }

    /// What takes the place of the MCP servers of the user, when no option of `oar` leaves them out.
    async fn dead_servers(
        &self,
        installation: &Installation,
        launch: &Launch,
    ) -> Result<Vec<McpServer>, OpenError> {
        match self.read_only {
            ReadOnly::WithoutShell if launch.read_only => {}
            ReadOnly::WithoutShell | ReadOnly::Tools(_) => return Ok(Vec::new()),
        }
        let asked =
            app_server::dead_servers(command(installation)?, &launch.cwd, &launch.mcp_servers);
        match timeout(ASKED_WITHIN, asked).await {
            Ok(dead) => dead.map_err(|error| OpenError::Failed(error.to_string())),
            Err(_) => Err(OpenError::Failed("the agent names no MCP servers".into())),
        }
    }

    fn options(
        &self,
        launch: Launch,
        dead: Vec<McpServer>,
        skill_args: Vec<String>,
    ) -> Result<SessionOptions, OpenError> {
        let exempt = match &launch.mcp_servers[..] {
            [] => None,
            _ => Some(self.without_proxy.of(&launch)?),
        };
        let mut options = SessionOptions::new(launch.cwd);
        options.model = launch.model;
        options.effort = launch.effort;
        options.append_system_prompt = launch.instructions;
        options.resume = launch.resume.map(|session| session.0);
        options.retained_bytes = Some(RETAINED_BYTES);
        options.native_permissions = self.native_permissions.map(Into::into);
        let key_args = self.provider_key.filter(|_| launch.provider_key.is_some());
        let args = self.args.iter().chain(key_args.into_iter().flatten());
        options.launch_args = args.map(ToString::to_string).collect();
        options.launch_args.extend(skill_args);
        if let Some((env, args)) = exempt {
            let names = launch.mcp_servers.iter().map(|server| &*server.name);
            let allowed = (self.allow_servers)(&names.collect::<Vec<_>>());
            options.launch_args.extend(allowed);
            options.launch_args.extend(args);
            options.env = env;
        }
        if launch.read_only {
            self.read_only.apply(&mut options);
        }
        let servers = launch.mcp_servers.into_iter();
        options.mcp_servers = servers
            .map(|server| McpServer::http(server.name, server.url))
            .chain(dead)
            .collect();
        Ok(options)
    }
}

#[derive(Debug)]
struct Cli {
    agent: &'static Agent,
    descriptor: Descriptor,
}

impl Cli {
    fn new(agent: &'static Agent) -> Self {
        Self {
            agent,
            descriptor: agent.descriptor(),
        }
    }
}

fn command(found: &Installation) -> Result<&Path, OpenError> {
    found.command().map_err(failed)
}

fn failed(error: oar::Error) -> OpenError {
    match error {
        // Another try cannot help.
        oar::Error::UnsupportedOption { option, .. } => OpenError::Unsupported(option),
        error => OpenError::Failed(error.to_string()),
    }
}

#[async_trait]
impl Runtime for Cli {
    fn descriptor(&self) -> &Descriptor {
        &self.descriptor
    }

    async fn probe(&self, launch: Launch) -> Result<Found, OpenError> {
        let check = launch.clone();
        spawn_blocking(move || validate(&check))
            .await
            .map_err(|error| OpenError::Failed(error.to_string()))??;
        let found = self.agent.installation(&launch).await?;
        Ok(Found {
            executable: command(&found)?.to_owned(),
            version: found.version().map(Into::into),
        })
    }

    async fn start(&self, launch: Launch) -> Result<Session, OpenError> {
        // Whoever starts a session has chosen its program.
        if launch.executable.is_none() {
            return Err(OpenError::Missing("executable".into()));
        }
        let installation = self.agent.installation(&launch).await?;
        let key = launch.provider_key.clone();
        let servers = launch.mcp_servers.iter().map(|server| server.name.clone());
        let servers = servers.filter(|_| self.agent.reports_mcp).collect();
        let dead = self.agent.dead_servers(&installation, &launch).await?;
        let mode = self.agent.skills;
        let staging = launch.clone();
        let (skill_args, staged_codex) = spawn_blocking(move || match mode {
            SkillsMode::ClaudePluginDir => {
                let args = match stage_claude(&staging)? {
                    Some(dir) => {
                        let dir = dir.to_str().ok_or_else(|| {
                            OpenError::Failed("the skills plugin path is not Unicode".into())
                        })?;
                        vec!["--plugin-dir".into(), dir.to_owned()]
                    }
                    None => Vec::new(),
                };
                Ok::<_, OpenError>((args, None))
            }
            SkillsMode::WorkspaceAgentsDir => {
                let staged = stage_codex(&staging)?;
                let args = if staged.is_some() {
                    CODEX_SKILL_ARGS.map(str::to_owned).to_vec()
                } else {
                    Vec::new()
                };
                Ok((args, staged))
            }
        })
        .await
        .map_err(|error| OpenError::Failed(error.to_string()))??;
        let options = self.agent.options(launch, dead, skill_args)?;
        let runtime = oar::runtime(self.agent.id).map_err(failed)?;
        let session = runtime
            .session(&installation, options)
            .await
            .map_err(failed)?;
        if let Some(key) = key {
            log_in(&session, &key).await?;
        }
        started(&session, servers).await?;

        let (turns, events) = Turns::new(
            self.agent.names_inputs,
            self.agent.counts_cache_apart,
            EVENTS,
        );
        let turns = Arc::new(turns);
        let subscription = {
            let (turns, root) = (turns.clone(), session.id().to_owned());
            session
                .subscribe(Some(&session.start()), move |record| {
                    turns.record(&root, &record);
                })
                .map_err(failed)?
        };
        let control = Arc::new(CliControl {
            session,
            turns,
            _subscription: subscription,
            staged_codex: Mutex::new(staged_codex),
        });
        Ok(Session { control, events })
    }
}

/// The request goes over the stdin of the agent. `oar` keeps it as a record in clear text, so no
/// record may leave this process.
async fn log_in(session: &oar::Session, key: &ProviderKey) -> Result<(), OpenError> {
    let native = oar::runtimes::codex::experimental_codex_native(session);
    let native = native.ok_or_else(|| OpenError::Failed("the agent takes no key".into()))?;
    let login = json!({"type": "apiKey", "apiKey": key.expose()});
    match native.request("account/login/start", Some(login)).await {
        Ok(answer) if answer.accepted() => Ok(()),
        // An answer can quote the key.
        _ => Err(OpenError::Failed("the agent refused the key".into())),
    }
}

/// Waits until the agent has the tools of all `servers`.
async fn started(session: &oar::Session, mut servers: BTreeSet<String>) -> Result<(), OpenError> {
    let mut records = session.raw_events(Some(&session.start())).map_err(failed)?;
    while !servers.is_empty() {
        let Some(record) = records.recv().await else {
            unreachable!("the session holds the other end")
        };
        if let Some(ResponseBody::Exited { .. }) = record.response() {
            return Err(OpenError::Failed("the agent ended".into()));
        }
        for event in record.events() {
            let EventBody::McpServerStartup { server, status } = event else {
                continue;
            };
            match status {
                McpStartupStatus::Ready => {
                    servers.remove(server);
                }
                McpStartupStatus::Failed | McpStartupStatus::Cancelled
                    if servers.contains(server) =>
                {
                    let reason = format!("the agent did not reach the MCP server {server}");
                    return Err(OpenError::Failed(reason));
                }
                _ => {}
            }
        }
    }
    Ok(())
}

struct CliControl {
    session: oar::Session,
    turns: Arc<Turns>,
    _subscription: Subscription,
    staged_codex: Mutex<Option<StagedCodex>>,
}

impl fmt::Debug for CliControl {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CliControl")
            .field("session", &self.session.id())
            .finish_non_exhaustive()
    }
}

/// Why the agent did not do it.
struct Refusal {
    code: RejectionCode,
    reason: String,
}

fn accepted(outcome: oar::Result<ControlOutcome>) -> Result<(), Refusal> {
    let outcome = outcome.map_err(|error| Refusal {
        code: RejectionCode::Error,
        reason: error.to_string(),
    })?;
    outcome.code.map_or(Ok(()), |code| {
        let reason = outcome.reason.unwrap_or_default();
        Err(Refusal { code, reason })
    })
}

/// `oar` reads the type of an image from its extension.
fn native(input: &UserInput) -> oar::Input {
    let native = oar::Input::new(&input.text);
    input.images.iter().fold(native, oar::Input::image)
}

/// The session is over, whatever the state of its turn.
fn is_closed(code: RejectionCode) -> bool {
    use RejectionCode::{Disposed, RuntimeExited, SessionReleased};
    matches!(code, RuntimeExited | SessionReleased | Disposed)
}

impl CliControl {
    /// Interrupts the turn that runs for `prompt`, or for any prompt. `None` when that has not
    /// worked in time.
    async fn stop_turn(&self, mut prompt: Option<u64>) -> Result<Option<Running>, ControlError> {
        let until = Instant::now() + BEGIN_WITHIN;
        loop {
            let Some(turn) = self.turns.active(prompt, until, None).await? else {
                return Ok(None);
            };
            if accepted(self.session.abort().await).is_ok() {
                return Ok(Some(turn));
            }
            // The agent has not begun the turn, or has just ended it.
            if Instant::now() >= until {
                return Ok(None);
            }
            prompt = Some(turn.prompt);
            tokio::time::sleep(RETRY_EVERY).await;
        }
    }
}

#[async_trait]
impl Control for CliControl {
    fn session_ref(&self) -> SessionRef {
        SessionRef(self.session.id().into())
    }

    async fn prompt(&self, prompt: UserInput) -> Result<(), ControlError> {
        let input = oar::new_id();
        self.turns.begin(&input)?;
        let prompt = native(&prompt).id(&input);
        let Err(refusal) = accepted(self.session.prompt(prompt).await) else {
            return Ok(());
        };
        let (end, error) = match refusal.code {
            RejectionCode::Busy => (None, Err(ControlError::Busy)),
            code if is_closed(code) => (None, Err(ControlError::Closed)),
            // The reason has no other way to the device than the end of the turn.
            _ => {
                let end = turns::failed(refusal.reason, FailureClass::Unknown);
                (Some(end), Ok(()))
            }
        };
        if self.turns.drop_input(&input, end) {
            error
        } else {
            Ok(())
        }
    }

    async fn steer(&self, steer: UserInput) -> Result<(), ControlError> {
        let input = oar::new_id();
        let until = Instant::now() + BEGIN_WITHIN;
        let mut prompt = None;
        loop {
            let running = self.turns.active(prompt, until, Some(&input)).await?;
            let running = running.ok_or(ControlError::NotRunning)?;
            prompt = Some(running.prompt);
            let steer = native(&steer).id(&input);
            let Err(refusal) = accepted(self.session.steer(steer).await) else {
                return Ok(());
            };
            self.turns.drop_input(&input, None);
            match refusal.code {
                RejectionCode::NoActiveTurn if Instant::now() < until => {
                    tokio::time::sleep(RETRY_EVERY).await
                }
                code if is_closed(code) => return Err(ControlError::Closed),
                _ => return Err(ControlError::NotRunning),
            }
        }
    }

    /// Goes on until the prompt ends, because the agent can still have a steer to answer after the
    /// turn that it stops.
    async fn interrupt(&self) -> Result<(), ControlError> {
        let (mut prompt, mut stopped) = (None, false);
        loop {
            match self.stop_turn(prompt).await {
                Ok(Some(turn)) => {
                    (prompt, stopped) = (Some(turn.prompt), true);
                    self.turns.ended(turn).await;
                }
                // The device then ends the agent.
                Ok(None) => {
                    self.turns.finish("the agent could not be interrupted");
                    return Err(ControlError::Closed);
                }
                Err(_) if stopped => return Ok(()),
                Err(error) => return Err(error),
            }
        }
    }

    /// Never `Ok`, because `oar` does not tell what it left behind.
    async fn close(&self) -> Result<(), StillRunning> {
        self.turns.close();
        let disposed = tokio::time::timeout(DISPOSE_WITHIN, self.session.dispose()).await;
        self.turns.finish("the session is closed");
        let staged = self
            .staged_codex
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        if let Some(mut staged) = staged {
            let _ = spawn_blocking(move || staged.clean()).await;
        }
        Err(StillRunning(match disposed {
            Ok(Ok(())) => "a tool of the agent may have detached a process".into(),
            Ok(Err(error)) => error.to_string(),
            Err(_) => "the agent did not end in time".into(),
        }))
    }
}
