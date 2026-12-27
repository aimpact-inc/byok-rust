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
use app_server::Rules;
use async_trait::async_trait;
use byok_kernel::Executor;
use byok_runtime::{
    AccountConfig, AccountStatus, AccountUsage, Control, ControlError, Descriptor, FailureClass,
    Found, Launch, OpenError, ProviderKey, Runtime, SearchCapability, SearchCostClass, Session,
    SessionRef, StillRunning, Unavailable, UnavailableCause, UserInput,
};
use oar::{
    ConfigurationCategory, ControlOutcome, EventBody, Installation, InstallationCode, McpServer,
    McpStartupStatus, ProbeOptions, RejectionCode, ResponseBody, SessionOptions, Subscription,
    UserConfiguration,
};
use serde_json::{Value, json};
use std::collections::BTreeSet;
use std::fmt;
use std::path::Path;
use std::process::Stdio;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;
use subscription::Account;
use tokio::process::Command;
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
    /// Arguments passed in every mode (for example enabling Codex's `update_plan` tool).
    extra_args: &'static [&'static str],
    /// The rules of the user decide, and nobody answers a question. Without a rule the agent writes in
    /// its working directory and opens web pages.
    own_rules: Permissions,
    /// The files of the user are not all that counts for `own_rules`, see [`Rules`].
    asks_for_rules: bool,
    /// See [`Launch::without_asking`].
    without_asking: Permissions,
    /// See [`Launch::read_only`]. What the user allows the agent otherwise does not count.
    only_reads: Permissions,
    user_servers: UserServers,
    /// The arguments after which the agent takes no configuration from its working directory. Only
    /// agents write there, and the next one would run what they left, outside of every sandbox.
    without_project: fn(&Path) -> Vec<String>,
    /// The arguments after which the agent opens web pages and runs every tool of these MCP servers
    /// without asking. The device asks for the servers itself. What the user forbids stays forbidden.
    allow: fn(&[&str]) -> Vec<String>,
    without_proxy: WithoutProxy,
    /// See [`Turns`].
    names_inputs: bool,
    /// See [`Turns`].
    counts_cache_apart: bool,
    account: Account,
    /// Multi-account configuration directory isolation and login metadata (`ADR-0066`).
    accounts: AccountSpec,
    /// The agent reports the start of each MCP server, and a prompt before that misses its tools.
    reports_mcp: bool,
    skills: SkillsMode,
}

#[derive(Clone, Copy, Debug)]
struct AccountSpec {
    config_dir_env: &'static str,
    keychain_service_prefix: Option<&'static str>,
    login_args: &'static [&'static str],
    login_origins: &'static [&'static str],
    usage_probe: bool,
}

impl AccountSpec {
    fn to_config(self) -> AccountConfig {
        AccountConfig {
            config_dir_env: self.config_dir_env.into(),
            keychain_service_prefix: self.keychain_service_prefix.map(Into::into),
            login_args: self.login_args.iter().copied().map(Into::into).collect(),
            login_origins: self.login_origins.iter().copied().map(Into::into).collect(),
            usage_probe: self.usage_probe,
        }
    }
}

#[derive(Clone, Copy, Debug)]
enum SkillsMode {
    WorkspaceAgentsDir,
    ClaudePluginDir,
}

/// How `oar` starts an agent. It turns the questions of an agent off when it is not told otherwise.
#[derive(Debug)]
struct Permissions {
    native: Option<&'static str>,
    args: &'static [&'static str],
    env: &'static [(&'static str, &'static str)],
}

/// What an agent that only reads gets in place of the MCP servers of its user, because nobody here
/// knows what those do.
#[derive(Clone, Copy, Debug)]
enum UserServers {
    /// See [`app_server::dead_servers`].
    Dead,
    /// `oar` leaves them out.
    None,
}

const CODEX: Agent = Agent {
    id: "codex",
    oldest: "0.179.0",
    provider_key: Some(&["-c", "cli_auth_credentials_store=\"ephemeral\""]),
    // Codex >= 0.174 disables update_plan by default; enable it so turn/plan/updated reports todo progress.
    extra_args: &["-c", "tools.update_plan.enabled=true"],
    own_rules: Permissions {
        native: Some("inherit"),
        args: &[],
        env: &[],
    },
    asks_for_rules: true,
    // With the sandbox that Codex has by default it could not even write into the home of the agent,
    // and it would refuse the tools of the device.
    without_asking: Permissions {
        native: None,
        args: &[],
        env: &[("OAR_CODEX_SANDBOX", "danger-full-access")],
    },
    // `oar` then also turns the questions of Codex off, because nobody would answer them, and repeats
    // the sandbox when it resumes a session. Codex gets no shell, although it then reads no files: a
    // command that a rule of the user allows runs outside of every sandbox. The sandbox is for its
    // other tools.
    only_reads: Permissions {
        native: None,
        args: &[
            "-c",
            "features.shell_tool=false",
            "-c",
            "features.plugins=false",
            "-c",
            "features.apps=false",
        ],
        env: &[("OAR_CODEX_SANDBOX", "read-only")],
    },
    user_servers: UserServers::Dead,
    // When Codex may write in a directory, it adds to the configuration of its user that the directory
    // is trusted, unless something says the opposite. It compares the real paths.
    without_project: |cwd| {
        let real = cwd.canonicalize();
        let cwd = json!(real.as_deref().unwrap_or(cwd).to_string_lossy());
        let project = format!("projects={{{cwd}={{trust_level=\"untrusted\"}}}}");
        vec!["-c".into(), project]
    },
    // Its web search does not ask. Codex has a setting for the servers, but `oar` replaces every other
    // setting of a server that it adds. So Codex asks for a tool that does not say of itself that it is
    // harmless, and is refused.
    allow: |_| Vec::new(),
    without_proxy: WithoutProxy {
        files: without_proxy::env_file,
        settings: None,
    },
    names_inputs: false,
    counts_cache_apart: false,
    account: Account::AppServer,
    accounts: AccountSpec {
        config_dir_env: "CODEX_HOME",
        keychain_service_prefix: None,
        login_args: &["login"],
        login_origins: &["https://auth.openai.com"],
        usage_probe: true,
    },
    reports_mcp: true,
    skills: SkillsMode::WorkspaceAgentsDir,
};

const CLAUDE: Agent = Agent {
    id: "claude",
    oldest: "2.1.353",
    provider_key: None,
    extra_args: &[],
    // `oar` cannot leave the mode to the user here, so `defaultMode` of the user does not apply. The
    // rules of the user do, and what this mode would ask about is denied.
    own_rules: Permissions {
        native: None,
        args: &["--permission-mode", "acceptEdits"],
        env: &[],
    },
    asks_for_rules: false,
    without_asking: Permissions {
        native: None,
        args: &[],
        env: &[],
    },
    // The tools that it keeps. A list of those that it may not use would miss the next one that runs
    // commands.
    only_reads: Permissions {
        native: None,
        args: &[
            "--permission-mode",
            "default",
            "--tools=Read,Glob,Grep,WebFetch,WebSearch,TodoWrite,ToolSearch",
        ],
        env: &[],
    },
    user_servers: UserServers::None,
    without_project: |_| vec!["--setting-sources=user".into()],
    allow: |names| {
        let servers = names.iter().map(|name| format!("mcp__{name}"));
        let built_in = ["WebFetch", "WebSearch", "TodoWrite"].map(String::from);
        let allowed: Vec<_> = built_in.into_iter().chain(servers).collect();
        vec![format!("--allowedTools={}", allowed.join(","))]
    },
    without_proxy: WithoutProxy {
        files: without_proxy::claude_settings,
        settings: Some("--settings"),
    },
    names_inputs: true,
    counts_cache_apart: true,
    account: Account::AuthStatus,
    accounts: AccountSpec {
        config_dir_env: "CLAUDE_CONFIG_DIR",
        keychain_service_prefix: Some("Claude Code-credentials-"),
        login_args: &["auth", "login", "--claudeai"],
        login_origins: &[
            "https://claude.ai",
            "https://console.anthropic.com",
            "https://platform.claude.com",
        ],
        usage_probe: true,
    },
    reports_mcp: false,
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
            // Both replace the start of a long session with a summary.
            opening: false,
            file_scope: false,
            usage_per_request: false,
            read_only: true,
            provider: false,
            subscription: true,
            images: true,
            skills: true,
            search: false,
            search_capability: Some(SearchCapability {
                native_search: true,
                tool_channel: true,
                domain_filter: true,
                time_filter: false,
                verifiable_citations: true,
                cost_class: SearchCostClass::IncludedInSubscription,
            }),
            accounts: Some(self.accounts.to_config()),
            prepare_input: false,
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
            let asked = self.account.is_subscription(self.question(&found, launch)?);
            match timeout(ASKED_WITHIN, asked).await {
                Ok(Ok(true)) => {}
                Ok(Ok(false)) => return Err(OpenError::Missing("subscription".into())),
                Ok(Err(error)) => return Err(self.unavailable(Unrecognized, &error.to_string())),
                Err(_) => return Err(self.unavailable(TimedOut, "it did not tell its account")),
            }
        }
        Ok(found)
    }

    /// The program for one question before a session, with the configuration that the session gets.
    fn question(&self, found: &Installation, launch: &Launch) -> Result<Command, OpenError> {
        let mut question = Command::new(command(found)?);
        question
            .env_clear()
            .envs(&launch.env)
            .args((self.without_project)(&launch.cwd))
            .current_dir(&launch.cwd)
            .stderr(Stdio::null())
            .kill_on_drop(true);
        Ok(question)
    }

    /// What takes the place of the MCP servers of the user, when no option of `oar` leaves them out.
    async fn dead_servers(
        &self,
        installation: &Installation,
        launch: &Launch,
    ) -> Result<Vec<McpServer>, OpenError> {
        match self.user_servers {
            UserServers::Dead if launch.read_only => {}
            UserServers::Dead | UserServers::None => return Ok(Vec::new()),
        }
        let question = self.question(installation, launch)?;
        let program = command(installation)?;
        let asked = app_server::dead_servers(question, program, launch);
        match timeout(ASKED_WITHIN, asked).await {
            Ok(dead) => dead.map_err(|error| OpenError::Failed(error.to_string())),
            Err(_) => Err(OpenError::Failed("the agent names no MCP servers".into())),
        }
    }

    async fn rules(
        &self,
        installation: &Installation,
        launch: &Launch,
    ) -> Result<Rules, OpenError> {
        if !self.asks_for_rules || launch.read_only || launch.without_asking {
            return Ok(Rules::default());
        }
        let asked = Rules::ask(self.question(installation, launch)?, &launch.cwd);
        match timeout(ASKED_WITHIN, asked).await {
            Ok(rules) => rules.map_err(|error| OpenError::Failed(error.to_string())),
            Err(_) => Err(OpenError::Failed("the agent names no rules".into())),
        }
    }

    fn options(
        &self,
        launch: Launch,
        dead: Vec<McpServer>,
        more_args: Vec<String>,
    ) -> Result<SessionOptions, OpenError> {
        let exempt = match &launch.mcp_servers[..] {
            [] => None,
            _ => Some(self.without_proxy.of(&launch)?),
        };
        let permissions = if launch.read_only {
            &self.only_reads
        } else if launch.without_asking {
            &self.without_asking
        } else {
            &self.own_rules
        };
        let mut options = SessionOptions::new(launch.cwd);
        options.model = launch.model;
        options.effort = launch.effort;
        options.append_system_prompt = launch.instructions;
        options.resume = launch.resume.map(|session| session.0);
        options.retained_bytes = Some(RETAINED_BYTES);
        options.native_permissions = permissions.native.map(Into::into);
        let key_args = self.provider_key.filter(|_| launch.provider_key.is_some());
        let args = self
            .extra_args
            .iter()
            .chain(permissions.args.iter())
            .chain(key_args.into_iter().flatten());
        options.launch_args = (self.without_project)(&options.cwd);
        options.launch_args.extend(args.map(ToString::to_string));
        options.launch_args.extend(more_args);
        let names = launch.mcp_servers.iter().map(|server| &*server.name);
        let allowed = (self.allow)(&names.collect::<Vec<_>>());
        options.launch_args.extend(allowed);
        if let Some((env, args)) = exempt {
            options.launch_args.extend(args);
            options.env = env;
        }
        for (name, value) in permissions.env {
            options.env.insert((*name).into(), Some((*value).into()));
        }
        // Forward the isolated account directory explicitly in addition to the worker process env.
        if let Some((_, value)) = launch
            .env
            .iter()
            .find(|(name, _)| name.eq_ignore_ascii_case(self.accounts.config_dir_env))
            && let Some(value) = value.to_str()
        {
            options
                .env
                .insert(self.accounts.config_dir_env.into(), Some(value.into()));
        }
        if launch.read_only && matches!(self.user_servers, UserServers::None) {
            options.user_configuration = Some(UserConfiguration::Partial {
                exclude: vec![ConfigurationCategory::Mcp],
            });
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

    async fn account_status(&self, launch: Launch) -> Result<AccountStatus, OpenError> {
        let found = self.agent.installation(&launch).await?;
        let asked = self
            .agent
            .account
            .status(self.agent.question(&found, &launch)?);
        match timeout(ASKED_WITHIN, asked).await {
            Ok(Ok(status)) => Ok(status),
            Ok(Err(error)) => Err(self
                .agent
                .unavailable(UnavailableCause::Unrecognized, &error.to_string())),
            Err(_) => Err(self
                .agent
                .unavailable(UnavailableCause::TimedOut, "it did not tell its account")),
        }
    }

    async fn account_usage(&self, launch: Launch) -> Result<AccountUsage, OpenError> {
        let found = self.agent.installation(&launch).await?;
        self.agent
            .account
            .usage(self.agent.id, &found, &launch, ASKED_WITHIN)
            .await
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
        let rules = self.agent.rules(&installation, &launch).await?;
        let present = rules.present.filter(|_| launch.resume.is_some());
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
        let rules = rules.args.into_iter().map(ToString::to_string);
        let more_args = rules.chain(skill_args).collect();
        let options = self.agent.options(launch, dead, more_args)?;
        let runtime = oar::runtime(self.agent.id).map_err(failed)?;
        let session = runtime
            .session(&installation, options)
            .await
            .map_err(failed)?;
        if let Some(key) = key {
            log_in(&session, &key).await?;
        }
        if let Some(present) = present {
            follow(&session, present).await?;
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

/// See [`Rules::present`].
async fn follow(session: &oar::Session, mut present: Value) -> Result<(), OpenError> {
    let native = oar::runtimes::codex::experimental_codex_native(session);
    let native = native.ok_or_else(|| OpenError::Failed("the agent takes no rules".into()))?;
    present["threadId"] = session.id().into();
    let answer = native.request("thread/settings/update", Some(present));
    match answer.await {
        Ok(answer) if answer.accepted() => Ok(()),
        _ => Err(OpenError::Failed(
            "the agent refused the rules of its user".into(),
        )),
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

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    #[test]
    fn drivers_declare_multi_account_isolation_while_pi_stays_oauth_free() {
        let codex = CODEX.descriptor();
        assert!(codex.subscription);
        let codex_accounts = codex.accounts.as_ref().unwrap();
        assert_eq!(codex_accounts.config_dir_env, "CODEX_HOME");
        assert_eq!(codex_accounts.keychain_service_prefix, None);
        assert!(codex_accounts.usage_probe);
        assert!(codex.search_capability.as_ref().unwrap().native_search);
        assert_eq!(
            codex.search_capability.as_ref().unwrap().cost_class,
            SearchCostClass::IncludedInSubscription
        );

        let claude = CLAUDE.descriptor();
        assert!(claude.subscription);
        let claude_accounts = claude.accounts.as_ref().unwrap();
        assert_eq!(claude_accounts.config_dir_env, "CLAUDE_CONFIG_DIR");
        assert_eq!(
            claude_accounts.keychain_service_prefix.as_deref(),
            Some("Claude Code-credentials-")
        );
        assert!(claude_accounts.usage_probe);
        assert!(claude.search_capability.as_ref().unwrap().native_search);
        assert_eq!(
            claude.search_capability.as_ref().unwrap().cost_class,
            SearchCostClass::IncludedInSubscription
        );

        let pi = crate::pi::driver().descriptor;
        assert!(!pi.subscription);
        assert_eq!(pi.accounts, None);
        assert!(!pi.search_capability.as_ref().unwrap().native_search);
        assert!(pi.search_capability.as_ref().unwrap().tool_channel);
    }

    #[test]
    fn options_forwards_isolated_config_dir_env() {
        let dir = tempfile::tempdir().unwrap();
        let mut env = BTreeMap::new();
        env.insert("CLAUDE_CONFIG_DIR".into(), "/isolated/claude-1".into());
        let launch = Launch {
            cwd: dir.path().to_path_buf(),
            scratch: dir.path().to_path_buf(),
            state: dir.path().to_path_buf(),
            env,
            executable: None,
            model: None,
            effort: None,
            instructions: None,
            opening: None,
            provider: None,
            subscription: true,
            resume: None,
            provider_key: None,
            mcp_servers: Vec::new(),
            tool_gate: None,
            file_scope: None,
            read_only: false,
            without_asking: false,
            images: false,
            skills: Vec::new(),
            search: None,
            search_keys: byok_runtime::SearchKeys::default(),
            prepared: None,
        };
        let options = CLAUDE.options(launch, Vec::new(), Vec::new()).unwrap();
        assert_eq!(
            options.env.get("CLAUDE_CONFIG_DIR"),
            Some(&Some("/isolated/claude-1".into()))
        );
    }
}
