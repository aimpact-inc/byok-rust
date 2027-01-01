//! The tools of the product's own service. No program on this machine runs them: the device sends
//! every call to one path of its Host, and vouches for the task with an assertion.
//!
//! `docs/architecture.md` has the contract that the service keeps. It lets the device repeat a call
//! whose answer got lost, because the service does the work of one request id once.

use crate::assertions::{Assertions, TaskAssertions, ToolAssertions};
use crate::executions::SendMessage;
use crate::gateway::{
    Grant, GrantHolder, Limits, Listed, Permission, RemoteApprover, RemoteMcpStore,
    RemotePermission, RemoteServer, StdioServer, StdioSpec, SubmitResult, Tools,
    validate_mcp_server_name,
};
use crate::home::Homes;
use crate::http::{Ask, HttpError, Request};
use crate::memory::AgentMemory;
use crate::plugins::Plugins;
use crate::restart::Restart;
use crate::runtimes::Refusal;
use crate::search::{BYOK_WEB_SEARCH_SERVER, SearchPoolTools};
use async_trait::async_trait;
use byok_kernel::AttemptId;
use byok_platform::process_tree::ProcessTrees;
use byok_runtime::{ToolCall, ToolGate, Verdict};
use byok_wire::proof;
use byok_wire::v9::common::{AgentRef, ConfiguredToolsets, ToolsetId};
use serde::Serialize;
use serde_json::value::RawValue;
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::ffi::OsString;
use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard};
use std::time::Duration;
use tokio::time::sleep;
use uuid::Uuid;

/// Two of them and the pause fit into the time that the gateway gives a call.
const DEADLINE: Duration = Duration::from_secs(55);
const PAUSE: Duration = Duration::from_millis(500);
/// As much as the gateway passes on.
const MOST_ANSWER_BYTES: usize = 1024 * 1024;

/// Says that the tools of a task can prove to the service which task it is.
pub const TASK_CONTEXT_CAPABILITY: &str = "host-mcp-task-context";

const UNKNOWN: &str =
    "the service of this tool gave no answer, so nobody knows whether the tool ran";

/// What the program of a product says about one set of its tools. It is the same for every task.
#[derive(Clone, Debug)]
pub struct Toolset {
    /// What an offer asks for.
    pub id: ToolsetId,
    /// What a model reads, see [`Listed::new`].
    pub listed: Listed,
    /// One of those that the [`Assertions`] of the program know.
    pub audience: String,
    /// Of the service, on the Host of the device.
    pub path: String,
}

/// A local stdio MCP server configured on this device for tasks that request its toolset id.
#[derive(Clone)]
pub struct StdioToolset {
    /// What an offer asks for in `requiredToolsets`.
    pub id: ToolsetId,
    /// MCP server name exposed to the agent (`mcp__<server>__<tool>`).
    pub server: String,
    /// Absolute path to the executable.
    pub program: PathBuf,
    /// Arguments passed to the executable.
    pub args: Vec<OsString>,
    /// Complete explicit environment passed to the child process. Undeclared environment variables
    /// from the device or agent are never passed.
    pub env: BTreeMap<OsString, OsString>,
    /// Working directory for the child process. When `None`, the execution's workspace is used.
    pub cwd: Option<PathBuf>,
    /// Optional [`ToolGate`] enforced by the gateway before executing any tool on this server.
    pub gate: Option<Arc<dyn ToolGate>>,
}

impl fmt::Debug for StdioToolset {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StdioToolset")
            .field("id", &self.id)
            .field("server", &self.server)
            .field("program", &self.program)
            .field("cwd", &self.cwd)
            .finish_non_exhaustive()
    }
}

/// A remote `streamable-http` MCP server configured on this device for tasks that request its
/// toolset id. Server URLs, KeyStore credentials, and ADR-0013 allowlist entries live in
/// [`RemoteMcpStore`].
#[derive(Clone)]
pub struct RemoteToolset {
    /// What an offer asks for in `requiredToolsets`, matching the server id registered in
    /// [`RemoteMcpStore`].
    pub id: ToolsetId,
    /// Optional product approval callback invoked when a remote tool is not on the device
    /// allowlist. When `None`, non-allowlisted tools fail closed.
    pub approver: Option<Arc<dyn RemoteApprover>>,
    /// Optional [`ToolGate`] enforced in addition to the ADR-0013 allowlist and approval gate.
    pub gate: Option<Arc<dyn ToolGate>>,
}

impl fmt::Debug for RemoteToolset {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RemoteToolset")
            .field("id", &self.id)
            .finish_non_exhaustive()
    }
}

#[derive(Debug, thiserror::Error)]
pub enum BadToolset {
    #[error("there are two toolsets with the id {0}, or too many")]
    Id(String),
    /// An agent may write `-` as `_`, and some look at no case.
    #[error("the name of the server {0} belongs to another one, or differs only in - and _")]
    Server(String),
    #[error("the device makes no assertion for {0}")]
    Audience(String),
    #[error("{0} is not a path from the root, without a query")]
    Path(String),
    #[error("{0} is not an absolute path")]
    Absolute(String),
    #[error("stdio toolsets require initializing process supervision via Toolsets::with_stdio")]
    StdioNotEnabled,
    #[error("remote MCP toolset error: {0}")]
    Remote(String),
}

#[derive(Clone, Debug)]
enum Entry {
    Host(Arc<Toolset>),
    Stdio(Arc<StdioToolset>),
    Remote {
        store: RemoteMcpStore,
        toolset: Arc<RemoteToolset>,
        expected_name: String,
    },
}

#[derive(Clone)]
struct PluginToolsets {
    plugins: Plugins,
    approver: Option<Arc<dyn RemoteApprover>>,
    gate: Option<Arc<dyn ToolGate>>,
}

impl fmt::Debug for PluginToolsets {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PluginToolsets")
            .field("plugins", &self.plugins)
            .finish_non_exhaustive()
    }
}

/// The toolsets of this device.
///
/// Cloning shares the same underlying registry so runtime additions and removals of user stdio or
/// remote MCP toolsets immediately take effect for subsequent task admissions and
/// [`Introduction::with_toolsets`](crate::connection::Introduction::with_toolsets) refreshes.
#[derive(Clone)]
pub struct Toolsets(Arc<RwLock<State>>);

struct State {
    assertions: Option<Assertions>,
    processes: Option<(Arc<ProcessTrees>, Restart)>,
    all: BTreeMap<String, Entry>,
    servers: HashSet<String>,
    ids: ConfiguredToolsets,
    plugins: Option<PluginToolsets>,
}

fn read_state(lock: &RwLock<State>) -> RwLockReadGuard<'_, State> {
    lock.read().unwrap_or_else(PoisonError::into_inner)
}

fn write_state(lock: &RwLock<State>) -> RwLockWriteGuard<'_, State> {
    lock.write().unwrap_or_else(PoisonError::into_inner)
}

impl fmt::Debug for Toolsets {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let state = read_state(&self.0);
        f.debug_struct("Toolsets")
            .field("ids", &state.ids)
            .field("has_plugins", &state.plugins.is_some())
            .finish_non_exhaustive()
    }
}

pub(crate) fn server_name(name: &str) -> String {
    name.replace('-', "_").to_ascii_lowercase()
}

pub(crate) fn reserved_servers() -> HashSet<String> {
    let own = [SubmitResult::NAME, SendMessage::NAME, AgentMemory::RECALL];
    let own = own.map(|name| name.split("__").nth(1));
    let own = own.into_iter().flatten().chain([BYOK_WEB_SEARCH_SERVER]);
    own.map(server_name).collect()
}

impl State {
    fn empty() -> Self {
        let Ok(ids) = ConfiguredToolsets::new(Vec::new()) else {
            unreachable!("empty configured toolsets list is always valid")
        };
        Self {
            assertions: None,
            processes: None,
            all: BTreeMap::new(),
            servers: reserved_servers(),
            ids,
            plugins: None,
        }
    }

    fn all_id_vec(&self) -> Vec<ToolsetId> {
        let mut ids: Vec<ToolsetId> = self.ids.to_vec();
        if let Some(plugin_toolsets) = &self.plugins {
            let mut seen: HashSet<String> = ids.iter().map(|id| id.as_str().to_owned()).collect();
            for id in plugin_toolsets.plugins.remote_server_ids() {
                if !seen.contains(id.as_str()) && !self.servers.contains(&server_name(id.as_str()))
                {
                    seen.insert(id.as_str().to_owned());
                    ids.push(id);
                }
            }
        }
        ids
    }

    fn active_ids(&self) -> Result<ConfiguredToolsets, BadToolset> {
        let ids = self.all_id_vec();
        let last = ids
            .last()
            .map(|id| id.as_str().to_owned())
            .unwrap_or_default();
        ConfiguredToolsets::new(ids).map_err(|_| BadToolset::Id(last))
    }

    fn insert_stdio(
        &mut self,
        homes: Option<&Homes>,
        toolsets: Vec<StdioToolset>,
    ) -> Result<ConfiguredToolsets, BadToolset> {
        if homes.is_none() && self.processes.is_none() {
            return Err(BadToolset::StdioNotEnabled);
        }
        let mut next_servers = self.servers.clone();
        let mut next_ids: Vec<ToolsetId> = self.ids.to_vec();
        let mut staged: Vec<(String, String, Arc<StdioToolset>)> =
            Vec::with_capacity(toolsets.len());
        let mut seen_new: HashSet<String> = HashSet::with_capacity(toolsets.len());
        for toolset in toolsets {
            let id = toolset.id.as_str().to_owned();
            if self.all.contains_key(&id) || !seen_new.insert(id.clone()) {
                return Err(BadToolset::Id(id));
            }
            if validate_mcp_server_name(&toolset.server).is_err()
                || !next_servers.insert(server_name(&toolset.server))
            {
                return Err(BadToolset::Server(toolset.server));
            }
            if !toolset.program.is_absolute() {
                return Err(BadToolset::Absolute(toolset.program.display().to_string()));
            }
            if let Some(cwd) = &toolset.cwd
                && !cwd.is_absolute()
            {
                return Err(BadToolset::Absolute(cwd.display().to_string()));
            }
            next_ids.push(toolset.id.clone());
            let server = toolset.server.clone();
            staged.push((id, server, Arc::new(toolset)));
        }
        let last = staged
            .last()
            .map(|(id, _, _)| id.clone())
            .or_else(|| self.all.keys().next_back().cloned())
            .unwrap_or_default();
        let configured = ConfiguredToolsets::new(next_ids).map_err(|_| BadToolset::Id(last))?;
        self.servers = next_servers;
        self.ids = configured;
        if let Some(homes) = homes {
            self.processes = Some((homes.trees(), homes.restart().clone()));
        }
        for (id, server, toolset) in staged {
            if let Some(plugins) = &self.plugins {
                plugins.plugins.reserve_toolset(&id, &server);
            }
            self.all.insert(id, Entry::Stdio(toolset));
        }
        self.active_ids()
    }

    fn insert_remote(
        &mut self,
        store: RemoteMcpStore,
        toolsets: Vec<RemoteToolset>,
    ) -> Result<ConfiguredToolsets, BadToolset> {
        let mut next_servers = self.servers.clone();
        let mut next_ids: Vec<ToolsetId> = self.ids.to_vec();
        let mut staged: Vec<(String, String, Arc<RemoteToolset>)> =
            Vec::with_capacity(toolsets.len());
        let mut seen_new: HashSet<String> = HashSet::with_capacity(toolsets.len());
        for toolset in toolsets {
            let id = toolset.id.as_str().to_owned();
            if self.all.contains_key(&id) || !seen_new.insert(id.clone()) {
                return Err(BadToolset::Id(id));
            }
            let record = store
                .get_server(&id)
                .map_err(|error| BadToolset::Remote(error.to_string()))?
                .ok_or_else(|| {
                    BadToolset::Remote(format!(
                        "remote MCP server `{id}` is not registered in the store"
                    ))
                })?;
            if validate_mcp_server_name(&record.name).is_err()
                || !next_servers.insert(server_name(&record.name))
            {
                return Err(BadToolset::Server(record.name));
            }
            next_ids.push(toolset.id.clone());
            staged.push((id, record.name, Arc::new(toolset)));
        }
        let last = staged
            .last()
            .map(|(id, _, _)| id.clone())
            .or_else(|| self.all.keys().next_back().cloned())
            .unwrap_or_default();
        let configured = ConfiguredToolsets::new(next_ids).map_err(|_| BadToolset::Id(last))?;
        self.servers = next_servers;
        self.ids = configured;
        for (id, expected_name, toolset) in staged {
            if let Some(plugins) = &self.plugins {
                plugins.plugins.reserve_toolset(&id, &expected_name);
            }
            self.all.insert(
                id,
                Entry::Remote {
                    store: store.clone(),
                    toolset,
                    expected_name,
                },
            );
        }
        self.active_ids()
    }

    fn remove_user(&mut self, id: &str) -> Result<bool, BadToolset> {
        let mcp_name = match self.all.get(id) {
            None => return Ok(false),
            Some(Entry::Host(_)) => return Err(BadToolset::Id(id.to_owned())),
            Some(Entry::Stdio(toolset)) => toolset.server.clone(),
            Some(Entry::Remote { expected_name, .. }) => expected_name.clone(),
        };
        let remaining: Vec<ToolsetId> = self
            .ids
            .iter()
            .filter(|existing| existing.as_str() != id)
            .cloned()
            .collect();
        let configured =
            ConfiguredToolsets::new(remaining).map_err(|_| BadToolset::Id(id.to_owned()))?;
        self.all.remove(id);
        self.servers.remove(&server_name(&mcp_name));
        self.ids = configured;
        if let Some(plugins) = &self.plugins {
            plugins.plugins.unreserve_toolset(id, &mcp_name);
        }
        Ok(true)
    }
}

impl Toolsets {
    pub fn new(assertions: Assertions, toolsets: Vec<Toolset>) -> Result<Self, BadToolset> {
        let mut servers = reserved_servers();
        let ids: Vec<_> = toolsets.iter().map(|toolset| toolset.id.clone()).collect();
        let mut all = BTreeMap::new();
        for toolset in toolsets {
            let id = toolset.id.as_str().to_owned();
            if !servers.insert(server_name(&toolset.listed.server)) {
                return Err(BadToolset::Server(toolset.listed.server));
            }
            if !assertions.knows(&toolset.audience) {
                return Err(BadToolset::Audience(toolset.audience));
            }
            if !toolset.path.starts_with('/') || toolset.path.contains(['?', '#']) {
                return Err(BadToolset::Path(toolset.path));
            }
            if all
                .insert(id.clone(), Entry::Host(Arc::new(toolset)))
                .is_some()
            {
                return Err(BadToolset::Id(id));
            }
        }
        let last = all.keys().next_back().cloned().unwrap_or_default();
        Ok(Self(Arc::new(RwLock::new(State {
            assertions: Some(assertions),
            processes: None,
            all,
            servers,
            ids: ConfiguredToolsets::new(ids).map_err(|_| BadToolset::Id(last))?,
            plugins: None,
        }))))
    }

    /// Creates a toolset registry containing only local stdio MCP servers supervised under
    /// `homes`'s process-tree registry.
    pub fn stdio(homes: &Homes, toolsets: Vec<StdioToolset>) -> Result<Self, BadToolset> {
        let empty = Self(Arc::new(RwLock::new(State::empty())));
        empty.with_stdio(homes, toolsets)
    }

    /// Adds local stdio MCP servers supervised under `homes`'s process-tree registry to this
    /// toolset registry, enforcing unique toolset IDs and non-colliding server names across all
    /// configured toolsets.
    pub fn with_stdio(
        self,
        homes: &Homes,
        toolsets: Vec<StdioToolset>,
    ) -> Result<Self, BadToolset> {
        write_state(&self.0).insert_stdio(Some(homes), toolsets)?;
        Ok(self)
    }

    /// Dynamically registers one local stdio MCP server at runtime without restarting the device.
    ///
    /// Requires [`Self::stdio`] or [`Self::with_stdio`] to have initialized process supervision
    /// before [`Executions::open`](crate::executions::Executions::open) consumed [`Homes`].
    ///
    /// Returns the updated active [`ConfiguredToolsets`] to re-advertise via
    /// [`Introduction::with_toolsets`](crate::connection::Introduction::with_toolsets) and
    /// [`HttpTransport::introduce`](crate::connection::HttpTransport::introduce).
    pub fn add_stdio(&self, toolset: StdioToolset) -> Result<ConfiguredToolsets, BadToolset> {
        write_state(&self.0).insert_stdio(None, vec![toolset])
    }

    /// Creates a toolset registry containing only remote `streamable-http` MCP servers backed by
    /// `store`.
    pub fn remote(store: RemoteMcpStore, toolsets: Vec<RemoteToolset>) -> Result<Self, BadToolset> {
        let empty = Self(Arc::new(RwLock::new(State::empty())));
        empty.with_remote(store, toolsets)
    }

    /// Adds remote `streamable-http` MCP servers backed by `store` to this toolset registry,
    /// verifying that each server is registered in `store` and enforcing unique toolset IDs and
    /// non-colliding server names across all configured toolsets.
    pub fn with_remote(
        self,
        store: RemoteMcpStore,
        toolsets: Vec<RemoteToolset>,
    ) -> Result<Self, BadToolset> {
        write_state(&self.0).insert_remote(store, toolsets)?;
        Ok(self)
    }

    /// Dynamically registers one remote `streamable-http` MCP server backed by `store` at runtime
    /// without restarting the device.
    ///
    /// Returns the updated active [`ConfiguredToolsets`] to re-advertise via
    /// [`Introduction::with_toolsets`](crate::connection::Introduction::with_toolsets) and
    /// [`HttpTransport::introduce`](crate::connection::HttpTransport::introduce).
    pub fn add_remote(
        &self,
        store: RemoteMcpStore,
        toolset: RemoteToolset,
    ) -> Result<ConfiguredToolsets, BadToolset> {
        write_state(&self.0).insert_remote(store, vec![toolset])
    }

    /// Removes a dynamically registered user stdio or remote MCP toolset by ID.
    ///
    /// Returns `Ok(true)` if removed, `Ok(false)` if not registered, or `Err(BadToolset::Id)` when
    /// attempting to remove a static product Host toolset.
    pub fn remove(&self, id: &str) -> Result<bool, BadToolset> {
        write_state(&self.0).remove_user(id)
    }

    /// Creates a toolset registry backed by the remote `streamable-http` MCP servers of installed
    /// plugins in `plugins`.
    pub fn plugins(
        plugins: Plugins,
        approver: Option<Arc<dyn RemoteApprover>>,
        gate: Option<Arc<dyn ToolGate>>,
    ) -> Self {
        let empty = Self(Arc::new(RwLock::new(State::empty())));
        empty.with_plugins(plugins, approver, gate)
    }

    /// Attaches an installed [`Plugins`] registry so tasks can request plugin remote MCP servers by
    /// their unprefixed package names (ADR-0013 #9, #11).
    ///
    /// Automatically reserves all static product and user toolsets in `self` on `plugins` so
    /// plugin installs skip colliding server names.
    pub fn with_plugins(
        self,
        plugins: Plugins,
        approver: Option<Arc<dyn RemoteApprover>>,
        gate: Option<Arc<dyn ToolGate>>,
    ) -> Self {
        let mut state = write_state(&self.0);
        for (id, entry) in &state.all {
            let mcp_name = match entry {
                Entry::Host(toolset) => toolset.listed.server.as_str(),
                Entry::Stdio(toolset) => toolset.server.as_str(),
                Entry::Remote { expected_name, .. } => expected_name.as_str(),
            };
            plugins.reserve_toolset(id, mcp_name);
        }
        state.plugins = Some(PluginToolsets {
            plugins,
            approver,
            gate,
        });
        drop(state);
        self
    }

    pub(crate) fn has_host_toolsets(&self) -> bool {
        read_state(&self.0).assertions.is_some()
    }

    /// Non-plugin toolset IDs currently configured on this registry.
    ///
    /// When plugins are attached via [`Self::with_plugins`], use [`Self::active_ids`] or
    /// [`Introduction::with_toolsets`](crate::connection::Introduction::with_toolsets) to include
    /// currently installed plugin remote MCP server IDs.
    pub fn ids(&self) -> ConfiguredToolsets {
        read_state(&self.0).ids.clone()
    }

    /// All currently active toolset IDs, combining product/user toolsets with installed plugin
    /// remote MCP servers (skipping any plugin ID colliding with product/user toolsets).
    pub fn active_ids(&self) -> Result<ConfiguredToolsets, BadToolset> {
        read_state(&self.0).active_ids()
    }

    pub(crate) fn all_id_vec(&self) -> Vec<ToolsetId> {
        read_state(&self.0).all_id_vec()
    }

    /// Checks that every requested toolset id is configured on this device before probing runtimes
    /// or spawning local stdio MCP servers.
    pub(crate) fn check(&self, ids: &[ToolsetId]) -> Result<(), Refusal> {
        let state = read_state(&self.0);
        for id in ids {
            if let Some(entry) = state.all.get(id.as_str()) {
                match entry {
                    Entry::Host(_) | Entry::Stdio(_) => {}
                    Entry::Remote { store, .. } => {
                        let exists = store.has_server(id.as_str()).map_err(|error| Refusal {
                            reason: error.to_string(),
                            code: None,
                            cause: None,
                            retryable: error.is_retryable(),
                        })?;
                        if !exists {
                            return Err(not_here(id.as_str()));
                        }
                    }
                }
                continue;
            }
            if let Some(plugin_toolsets) = &state.plugins
                && let Some(expected_name) = plugin_toolsets.plugins.has_remote_server(id.as_str())
                && !state.servers.contains(&server_name(&expected_name))
            {
                let exists = plugin_toolsets
                    .plugins
                    .remote_mcp()
                    .has_server(id.as_str())
                    .map_err(|error| Refusal {
                        reason: error.to_string(),
                        code: None,
                        cause: None,
                        retryable: error.is_retryable(),
                    })?;
                if exists {
                    continue;
                }
            }
            return Err(not_here(id.as_str()));
        }
        Ok(())
    }

    /// The tools that an offer asks for. Without one of them the task would do something else than
    /// the Host meant, and another device may have it.
    pub(crate) async fn of_task(
        &self,
        ids: &[ToolsetId],
        task: &AttemptId,
        agent: &AgentRef,
        cwd: &Path,
    ) -> Result<TaskTools, Refusal> {
        // The order of the offer says nothing, and a session must begin and go on with the same one.
        let ids: BTreeSet<_> = ids.iter().map(ToolsetId::as_str).collect();
        let (
            assertions_handle,
            processes_handle,
            requested_host,
            requested_stdio,
            requested_remote,
        ) = {
            let state = read_state(&self.0);
            let mut requested_host = Vec::new();
            let mut requested_stdio = Vec::new();
            let mut requested_remote = Vec::new();
            for id in ids {
                if let Some(entry) = state.all.get(id) {
                    match entry {
                        Entry::Host(toolset) => requested_host.push(toolset.clone()),
                        Entry::Stdio(toolset) => requested_stdio.push(toolset.clone()),
                        Entry::Remote {
                            store,
                            toolset,
                            expected_name,
                        } => {
                            requested_remote.push((
                                store.clone(),
                                toolset.clone(),
                                expected_name.clone(),
                            ));
                        }
                    }
                    continue;
                }
                if let Some(plugin_toolsets) = &state.plugins
                    && let Some(expected_name) = plugin_toolsets.plugins.has_remote_server(id)
                    && !state.servers.contains(&server_name(&expected_name))
                    && let Ok(toolset_id) = ToolsetId::new(id)
                {
                    requested_remote.push((
                        plugin_toolsets.plugins.remote_mcp().clone(),
                        Arc::new(RemoteToolset {
                            id: toolset_id,
                            approver: plugin_toolsets.approver.clone(),
                            gate: plugin_toolsets.gate.clone(),
                        }),
                        expected_name,
                    ));
                    continue;
                }
                return Err(not_here(id));
            }
            (
                state.assertions.clone(),
                state.processes.clone(),
                requested_host,
                requested_stdio,
                requested_remote,
            )
        };
        let assertions = if requested_host.is_empty() {
            None
        } else {
            let Some(device) = assertions_handle else {
                unreachable!("host toolsets always have assertions")
            };
            let agent = proof::AgentRef {
                agent_id: agent.agent_id.as_str().to_owned(),
                profile_revision: agent.profile_revision.as_str().to_owned(),
            };
            let task_assertions = device.for_task(task, agent).map_err(|error| Refusal {
                reason: error.to_string(),
                code: None,
                cause: None,
                retryable: true,
            })?;
            Some((device, task_assertions))
        };
        let (holder, grant) = Grant::new();
        let host_tools: Vec<_> = match &assertions {
            Some((device, task_assertions)) => requested_host
                .into_iter()
                .map(|toolset| {
                    Arc::new(HostTools {
                        assertions: task_assertions.toolset(toolset.id.clone()),
                        toolset,
                        device: device.clone(),
                        grant: grant.clone(),
                    })
                })
                .collect(),
            None => Vec::new(),
        };

        let mut stdio_tools: Vec<Arc<StdioTaskTools>> = Vec::with_capacity(requested_stdio.len());
        if !requested_stdio.is_empty() {
            let Some((trees, restart)) = processes_handle else {
                unreachable!("stdio toolsets always carry the device process-tree registry")
            };
            for toolset in requested_stdio {
                let spec = StdioSpec {
                    name: toolset.server.clone(),
                    program: toolset.program.clone(),
                    args: toolset.args.clone(),
                    env: toolset.env.clone(),
                    cwd: toolset.cwd.clone().unwrap_or_else(|| cwd.to_path_buf()),
                };
                match StdioServer::start_in(trees.clone(), restart.clone(), spec, Limits::default())
                    .await
                {
                    Ok(server) => stdio_tools.push(Arc::new(StdioTaskTools {
                        id: toolset.id.clone(),
                        server,
                        grant: grant.clone(),
                        gate: toolset.gate.clone(),
                    })),
                    Err(error) => {
                        for started in stdio_tools {
                            started.close().await;
                        }
                        return Err(Refusal {
                            reason: error.message,
                            code: None,
                            cause: None,
                            retryable: error.retryable,
                        });
                    }
                }
            }
        }

        let mut remote_tools: Vec<Arc<RemoteTaskTools>> =
            Vec::with_capacity(requested_remote.len());
        for (store, toolset, expected_name) in requested_remote {
            match store.connect(toolset.id.as_str(), Limits::default()).await {
                Ok(server) => {
                    if server.name() != expected_name {
                        let actual_name = server.name().to_owned();
                        server.close().await;
                        for started in stdio_tools {
                            started.close().await;
                        }
                        for connected in remote_tools {
                            connected.close().await;
                        }
                        return Err(Refusal {
                            reason: format!(
                                "remote MCP server `{}` changed name from `{expected_name}` to `{actual_name}`",
                                toolset.id.as_str()
                            ),
                            code: None,
                            cause: None,
                            retryable: false,
                        });
                    }
                    let permission = RemotePermission::with_grant(
                        store,
                        server.clone(),
                        toolset.approver.clone(),
                        grant.clone(),
                    )
                    .for_attempt(task);
                    remote_tools.push(Arc::new(RemoteTaskTools {
                        id: toolset.id.clone(),
                        server,
                        permission,
                        gate: toolset.gate.clone(),
                    }));
                }
                Err(error) => {
                    for started in stdio_tools {
                        started.close().await;
                    }
                    for connected in remote_tools {
                        connected.close().await;
                    }
                    return Err(Refusal {
                        reason: error.to_string(),
                        code: None,
                        cause: None,
                        retryable: error.is_retryable(),
                    });
                }
            }
        }

        Ok(TaskTools {
            tools: host_tools,
            stdio: stdio_tools,
            remote: remote_tools,
            search: None,
            search_has_gate: false,
            right: TaskRight {
                _grant: holder,
                _search: None,
                _assertions: assertions.map(|(_, task_assertions)| task_assertions),
            },
        })
    }
}

pub(crate) fn not_here(id: &str) -> Refusal {
    Refusal {
        // Wire v9 has no code for it.
        code: None,
        cause: None,
        reason: format!("the required toolset `{id}` is not configured on this device"),
        retryable: true,
    }
}

/// The tools of one task.
#[derive(Debug)]
pub struct TaskTools {
    pub tools: Vec<Arc<HostTools>>,
    pub stdio: Vec<Arc<StdioTaskTools>>,
    pub remote: Vec<Arc<RemoteTaskTools>>,
    /// Of the user of this device. No offer asks for it.
    pub(crate) search: Option<Arc<SearchPoolTools>>,
    pub(crate) search_has_gate: bool,
    pub right: TaskRight,
}

impl TaskTools {
    /// `right` ends the searches of `search` together with the calls of the other tools.
    pub(crate) fn with_search(
        tools: Option<Self>,
        search: Arc<SearchPoolTools>,
        right: GrantHolder,
        has_search_gate: bool,
    ) -> Self {
        let mut tools = tools.unwrap_or_else(|| Self {
            tools: Vec::new(),
            stdio: Vec::new(),
            remote: Vec::new(),
            search: None,
            search_has_gate: false,
            right: TaskRight {
                _grant: Grant::new().0,
                _search: None,
                _assertions: None,
            },
        });
        tools.search = Some(search);
        tools.search_has_gate = has_search_gate;
        tools.right._search = Some(right);
        tools
    }

    /// Terminates any local stdio MCP servers and disconnects any remote MCP servers opened for
    /// this task.
    pub async fn close(&self) {
        for server in &self.stdio {
            server.close().await;
        }
        for server in &self.remote {
            server.close().await;
        }
    }
}

/// Dropping it ends the calls that run, and lets no other one start.
#[derive(Debug)]
pub struct TaskRight {
    _grant: GrantHolder,
    _search: Option<GrantHolder>,
    _assertions: Option<TaskAssertions>,
}

/// Lets every call run while the task does.
pub(crate) struct WhileTaskRuns(pub Grant);

#[async_trait]
impl Permission for WhileTaskRuns {
    async fn ask(&self, _: &ToolCall) -> Result<Grant, String> {
        Ok(self.0.clone())
    }
}

/// One local stdio MCP server bound to one task.
pub struct StdioTaskTools {
    pub(crate) id: ToolsetId,
    server: Arc<StdioServer>,
    grant: Grant,
    gate: Option<Arc<dyn ToolGate>>,
}

impl fmt::Debug for StdioTaskTools {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StdioTaskTools")
            .field("id", &self.id)
            .field("server", &self.server)
            .finish_non_exhaustive()
    }
}

impl StdioTaskTools {
    pub(crate) async fn close_checked(&self) -> Result<(), byok_runtime::StillRunning> {
        self.server.close_checked().await
    }

    /// Terminates this stdio MCP server process tree and waits until it is proven ended.
    pub async fn close(&self) {
        self.server.close().await;
    }
}

#[async_trait]
impl Tools for StdioTaskTools {
    fn listed(&self) -> Listed {
        self.server.listed()
    }

    async fn call(&self, tool: &str, arguments: &str) -> Result<String, String> {
        self.server.call(tool, arguments).await
    }

    async fn call_result(
        &self,
        tool: &str,
        arguments: &str,
    ) -> Result<crate::gateway::ToolAnswer, String> {
        self.server.call_result(tool, arguments).await
    }

    async fn close(&self) {
        self.server.close().await;
    }
}

#[async_trait]
impl Permission for StdioTaskTools {
    async fn ask(&self, call: &ToolCall) -> Result<Grant, String> {
        if let Some(gate) = &self.gate {
            match gate.authorize(call).await {
                Verdict::Allow => Ok(self.grant.clone()),
                Verdict::Deny { reason } => Err(reason),
            }
        } else {
            Ok(self.grant.clone())
        }
    }
}

/// One remote `streamable-http` MCP server bound to one task.
pub struct RemoteTaskTools {
    pub(crate) id: ToolsetId,
    server: Arc<RemoteServer>,
    permission: RemotePermission,
    gate: Option<Arc<dyn ToolGate>>,
}

impl fmt::Debug for RemoteTaskTools {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RemoteTaskTools")
            .field("id", &self.id)
            .field("server", &self.server)
            .finish_non_exhaustive()
    }
}

impl RemoteTaskTools {
    /// Disconnects this remote MCP server, terminating in-flight calls and sending best-effort
    /// HTTP `DELETE` if a session ID exists.
    pub async fn close(&self) {
        self.server.close().await;
    }
}

#[async_trait]
impl Tools for RemoteTaskTools {
    fn listed(&self) -> Listed {
        self.server.listed()
    }

    /// Per ADR-0013 #4, remote MCP servers never expose tools to read-only sessions even when
    /// self-declaring `annotations.readOnlyHint: true`.
    fn trusts_read_only_hint(&self) -> bool {
        false
    }

    async fn call(&self, tool: &str, arguments: &str) -> Result<String, String> {
        self.server.call(tool, arguments).await
    }

    async fn call_result(
        &self,
        tool: &str,
        arguments: &str,
    ) -> Result<crate::gateway::ToolAnswer, String> {
        self.server.call_result(tool, arguments).await
    }

    async fn close(&self) {
        self.server.close().await;
    }
}

#[async_trait]
impl Permission for RemoteTaskTools {
    async fn ask(&self, call: &ToolCall) -> Result<Grant, String> {
        if let Some(gate) = &self.gate {
            let verdict = {
                let _guard = self.server.enter_inflight()?;
                tokio::select! {
                    biased;
                    reason = self.server.wait_disconnected() => return Err(reason),
                    verdict = gate.authorize(call) => verdict,
                }
            };
            match verdict {
                Verdict::Allow => {}
                Verdict::Deny { reason } => return Err(reason),
            }
        }
        self.permission.ask(call).await
    }
}

/// One toolset, for one task.
pub struct HostTools {
    pub(crate) toolset: Arc<Toolset>,
    assertions: ToolAssertions,
    device: Assertions,
    grant: Grant,
}

impl fmt::Debug for HostTools {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HostTools")
            .field("toolset", &self.toolset.id)
            .finish_non_exhaustive()
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Call<'a> {
    assertion: &'a RawValue,
    request_id: &'a str,
    toolset: &'a str,
    tool: &'a str,
    input: &'a RawValue,
}

enum Sent {
    /// The tool ran, or the service decided about the call for good.
    Answered(Result<crate::gateway::ToolAnswer, String>),
    NotRun(String),
    /// The tool may have run.
    Lost,
}

impl HostTools {
    async fn send(&self, request_id: &str, tool: &str, arguments: &str) -> Sent {
        let assertion = match self.assertions.issue(&self.toolset.audience) {
            Ok(assertion) => assertion.encode(),
            Err(error) => return Sent::NotRun(error.to_string()),
        };
        let body = assertion.and_then(|assertion| {
            serde_json::to_string(&Call {
                assertion: serde_json::from_str(&assertion)?,
                request_id,
                toolset: self.toolset.id.as_str(),
                tool,
                input: serde_json::from_str(arguments)?,
            })
        });
        let body = match body {
            Ok(body) => body,
            Err(error) => return Sent::NotRun(format!("the call is no JSON: {error}")),
        };
        let request = Request {
            path: &self.toolset.path,
            token: None,
            idempotency_key: None,
            ask: Ask::Post(&body),
            deadline: DEADLINE,
            max_answer_bytes: MOST_ANSWER_BYTES,
        };
        let answer = match self.device.client().send(&request).await {
            Ok(answer) => answer,
            Err(error @ HttpError::Answer(_)) => return Sent::Answered(Err(unreadable(&error))),
            Err(HttpError::Network(_) | HttpError::ServerUrl(_)) => return Sent::Lost,
        };
        let said = read(&answer.body);
        match answer.status {
            200..=299 => Sent::Answered(
                said.unwrap_or_else(|| Err(unreadable("it is not what a tool answers"))),
            ),
            // Something between here and the service, or a service that has no time.
            408 | 425 | 429 => Sent::Lost,
            400..=499 => Sent::NotRun(match said {
                Some(Err(why)) => why,
                Some(Ok(_)) | None => {
                    format!("the service refused the call with status {}", answer.status)
                }
            }),
            _ => Sent::Lost,
        }
    }
}

fn unreadable(why: impl fmt::Display) -> String {
    format!("the tool ran, but nobody can read its answer: {why}")
}

/// `{"result": …}` or `{"error": "…"}`.
fn read(body: &str) -> Option<Result<crate::gateway::ToolAnswer, String>> {
    let answer: BTreeMap<String, Box<RawValue>> = serde_json::from_str(body).ok()?;
    let [(name, value)] = &answer.iter().collect::<Vec<_>>()[..] else {
        return None;
    };
    let text = serde_json::from_str::<String>(value.get()).ok();
    match name.as_str() {
        // A model reads a text better without its quotes.
        "result" => {
            let structured_content = if value.get().starts_with('{') {
                // RawValue already validated the JSON. A deeply nested object can exceed
                // Value's recursion limit while its original text is still usable.
                serde_json::from_str(value.get()).ok()
            } else {
                None
            };
            Some(Ok(crate::gateway::ToolAnswer {
                text: text.unwrap_or_else(|| value.get().to_owned()),
                structured_content,
            }))
        }
        "error" => text.map(Err),
        _ => None,
    }
}

#[async_trait]
impl Tools for HostTools {
    fn listed(&self) -> Listed {
        self.toolset.listed.clone()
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
        let request_id = Uuid::new_v4().to_string();
        match self.send(&request_id, tool, arguments).await {
            Sent::Answered(answer) => return answer,
            Sent::NotRun(why) => return Err(format!("{why}, and the tool did not run")),
            Sent::Lost => sleep(PAUSE).await,
        }
        match self.send(&request_id, tool, arguments).await {
            Sent::Answered(answer) => answer,
            // A refusal now says nothing about the first request.
            Sent::NotRun(_) | Sent::Lost => Err(UNKNOWN.to_owned()),
        }
    }
}

/// The offer asked for these tools. When the Host wants to decide about every call, the gate of the
/// runtime has asked it already.
#[async_trait]
impl Permission for HostTools {
    async fn ask(&self, _: &ToolCall) -> Result<Grant, String> {
        Ok(self.grant.clone())
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use crate::gateway::{RemoteAuth, RemoteSecretChange, RemoteSpec};
    use crate::home::DeviceRoot;
    use crate::skills::Skills;
    use byok_platform::key_store::KeyStoreError;
    use std::sync::Mutex;

    #[derive(Default)]
    struct MemKeys(Mutex<BTreeMap<String, Vec<u8>>>);

    impl crate::identity::Secrets for MemKeys {
        fn read(&self, name: &str) -> Result<Option<Vec<u8>>, KeyStoreError> {
            Ok(self.0.lock().unwrap().get(name).cloned())
        }
        fn write(&self, name: &str, secret: &[u8]) -> Result<(), KeyStoreError> {
            self.0.lock().unwrap().insert(name.into(), secret.to_vec());
            Ok(())
        }
        fn delete(&self, name: &str) -> Result<(), KeyStoreError> {
            self.0.lock().unwrap().remove(name);
            Ok(())
        }
        fn file(&self) -> Option<&Path> {
            None
        }
    }

    #[tokio::test]
    async fn dynamic_stdio_and_remote_mutations_propagate_to_clones_and_stay_atomic() {
        let dir = tempfile::tempdir().unwrap();
        let base = dir.path().canonicalize().unwrap();
        let root = DeviceRoot::open(&base).unwrap();
        let remote_store = RemoteMcpStore::open(&root, Box::new(MemKeys::default())).unwrap();
        let skills = Skills::new();
        let plugins = Plugins::open(&root, skills, remote_store.clone()).unwrap();
        let homes = root.recover().await;

        let toolsets = Toolsets::plugins(plugins.clone(), None, None);

        // Calling add_stdio before process supervision is initialized fails closed.
        let program = dir.path().join("bin-calc");
        let stdio_id = ToolsetId::new("local.calc").unwrap();
        let before_init = toolsets.add_stdio(StdioToolset {
            id: stdio_id.clone(),
            server: "calc".into(),
            program: program.clone(),
            args: Vec::new(),
            env: BTreeMap::new(),
            cwd: None,
            gate: None,
        });
        assert!(matches!(before_init, Err(BadToolset::StdioNotEnabled)));

        // Bind process supervision once before `homes` is consumed by `Executions::open`.
        let toolsets = toolsets.with_stdio(&homes, Vec::new()).unwrap();
        drop(homes);
        let shared = toolsets.clone();

        // Register a remote server in the store and add it dynamically.
        let remote_id = ToolsetId::new("remote.docs").unwrap();
        remote_store
            .put_server(
                "remote.docs",
                RemoteSpec {
                    name: "docs".into(),
                    url: "https://mcp.example.test/v1".into(),
                    auth: RemoteAuth::None,
                    headers: BTreeMap::new(),
                },
                RemoteSecretChange::Clear,
            )
            .unwrap();
        let active = toolsets
            .add_remote(
                remote_store.clone(),
                RemoteToolset {
                    id: remote_id.clone(),
                    approver: None,
                    gate: None,
                },
            )
            .unwrap();
        assert_eq!(active.to_vec(), vec![remote_id.clone()]);
        shared.check(std::slice::from_ref(&remote_id)).unwrap();

        // Failed add (duplicate ID or colliding server name) leaves state untouched.
        let dup = toolsets.add_remote(
            remote_store.clone(),
            RemoteToolset {
                id: remote_id.clone(),
                approver: None,
                gate: None,
            },
        );
        assert!(matches!(dup, Err(BadToolset::Id(_))));

        // Add a local stdio server dynamically after `homes` was consumed and verify both clones see it.
        let active = toolsets
            .add_stdio(StdioToolset {
                id: stdio_id.clone(),
                server: "calc".into(),
                program: program.clone(),
                args: Vec::new(),
                env: BTreeMap::new(),
                cwd: None,
                gate: None,
            })
            .unwrap();
        assert_eq!(active.to_vec(), vec![remote_id.clone(), stdio_id.clone()]);
        shared
            .check(&[remote_id.clone(), stdio_id.clone()])
            .unwrap();

        // Relative stdio program fails closed without mutating the registry.
        let bad_stdio = toolsets.add_stdio(StdioToolset {
            id: ToolsetId::new("local.rel").unwrap(),
            server: "rel".into(),
            program: PathBuf::from("relative/bin"),
            args: Vec::new(),
            env: BTreeMap::new(),
            cwd: None,
            gate: None,
        });
        assert!(matches!(bad_stdio, Err(BadToolset::Absolute(_))));
        assert_eq!(
            shared.ids().to_vec(),
            vec![remote_id.clone(), stdio_id.clone()]
        );

        // Removing dynamic entries updates both clones and frees the server name for re-adding.
        assert!(toolsets.remove("remote.docs").unwrap());
        assert!(!toolsets.remove("remote.docs").unwrap());
        assert!(shared.check(std::slice::from_ref(&remote_id)).is_err());
        assert_eq!(shared.ids().to_vec(), vec![stdio_id.clone()]);

        // Re-adding succeeds once removed.
        toolsets
            .add_remote(
                remote_store,
                RemoteToolset {
                    id: remote_id.clone(),
                    approver: None,
                    gate: None,
                },
            )
            .unwrap();
        assert_eq!(shared.ids().to_vec(), vec![stdio_id, remote_id]);
    }
}
