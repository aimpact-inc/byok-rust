//! The MCP servers that the device itself gives the agent of a task.

use super::{At, SendMessage, Work, of_session};
use crate::gateway::{
    Gateway, Grant, Index, Listed, Permission, Recorder, Serving, SubmitResult, ToolAnswer, Tools,
    listed,
};
use crate::memory::{AgentMemory, MemoryAccess};
use async_trait::async_trait;
use byok_kernel::Digest;
use byok_runtime::{OpenError, ToolCall, Verdict};
use serde_json::Deserializer;
use std::sync::{Arc, OnceLock};
use zeroize::Zeroizing;

const SEARCH_TOOL_FULL_NAME: &str = "mcp__byokwebsearch__byok_web_search";

/// In the order in which the session has them. What is compared before the claim, stored with the
/// session and opened for it comes from the one list here.
pub(super) struct Servers {
    pub message: Option<Arc<SendMessage>>,
    pub submit: Option<Arc<SubmitResult>>,
    host_gates_search: bool,
    memory: Option<MemoryAccess>,
    all: Vec<Server>,
    pub index: Index,
    /// The agent only reads, see [`byok_runtime::Launch::read_only`].
    read_only: bool,
    secrets: Arc<Secrets>,
}

type Server = (Arc<dyn Tools>, Arc<dyn Permission>, Option<Recorder>);
type Secrets = OnceLock<Vec<Zeroizing<String>>>;

impl Servers {
    pub fn new(at: &At, work: &Work) -> Self {
        let mut servers = Self {
            message: None,
            submit: None,
            host_gates_search: false,
            memory: work.memory.as_ref().map(|memory| memory.access()),
            all: Vec::new(),
            index: Index::default(),
            read_only: work.launch.read_only,
            secrets: Arc::default(),
        };
        for tools in work.tools.iter().flat_map(|tools| &tools.tools) {
            servers.push(
                tools.clone(),
                Some(servers.index.bind(tools.toolset.id.clone())),
            );
        }
        for tools in work.tools.iter().flat_map(|tools| &tools.stdio) {
            servers.push(tools.clone(), Some(servers.index.bind(tools.id.clone())));
        }
        for tools in work.tools.iter().flat_map(|tools| &tools.remote) {
            servers.push(tools.clone(), Some(servers.index.bind(tools.id.clone())));
        }
        if let Some(search) = work.tools.as_ref().and_then(|tools| tools.search.clone()) {
            let has_custom_gate = work
                .tools
                .as_ref()
                .is_some_and(|tools| tools.search_has_gate);
            if work.host_approves && !has_custom_gate {
                servers.host_gates_search = true;
                let permission = Arc::new(HostSearchPermission {
                    at: at.clone(),
                    inner: search.clone(),
                });
                servers.push_with_permission(search, permission, None);
            } else {
                servers.push(search, None);
            }
        }
        if let Some(most_bytes) = work.message {
            let message = Arc::new(SendMessage::new(at.clone(), most_bytes));
            // ADR-0015 Decision 8: prepared executions do not add extra tools beyond Host toolsets;
            // the agent's final reply fulfills message_egress via `message.or(&answer)`.
            if work.launch.prepared.is_none() {
                servers.push(message.clone(), None);
            }
            servers.message = Some(message);
        }
        if let Some(contract) = work.result.clone() {
            let submit = Arc::new(SubmitResult::new(contract));
            servers.push(submit.clone(), None);
            servers.submit = Some(submit);
        }
        if let Some(memory) = &work.memory {
            servers.push(memory.clone(), None);
        }
        servers
    }

    fn push(&mut self, server: Arc<impl Tools + Permission + 'static>, recorder: Option<Recorder>) {
        self.push_with_permission(server.clone(), server, recorder);
    }

    fn push_with_permission(
        &mut self,
        tools: Arc<dyn Tools>,
        permission: Arc<dyn Permission>,
        recorder: Option<Recorder>,
    ) {
        let discreet = Discreet {
            tools,
            secrets: self.secrets.clone(),
        };
        self.all.push((Arc::new(discreet), permission, recorder));
    }

    pub fn is_empty(&self) -> bool {
        self.all.is_empty()
    }

    /// What an agent calls the tools of the device itself. They do only what the offer asks for.
    pub fn own_tools(&self) -> Vec<&'static str> {
        let message = self.message.as_ref().map(|_| SendMessage::NAME);
        let submit = self.submit.as_ref().map(|_| SubmitResult::NAME);
        let search = self.host_gates_search.then_some(SEARCH_TOOL_FULL_NAME);
        let memory: &[_] = match self.memory {
            Some(MemoryAccess::ReadWrite) => &[AgentMemory::RECALL, AgentMemory::SAVE],
            Some(MemoryAccess::Read) => &[AgentMemory::RECALL],
            None => &[],
        };
        let own = message.into_iter().chain(submit).chain(search);
        own.chain(memory.iter().copied()).collect()
    }

    pub fn open(&self, gateway: &Gateway) -> Result<Vec<Serving>, OpenError> {
        let open = |(tools, permission, recorder): &Server| {
            gateway.serve_tracked(
                tools.clone(),
                permission.clone(),
                self.read_only,
                recorder.clone(),
                false,
            )
        };
        self.all.iter().map(open).collect()
    }

    pub async fn close(&self) {
        for (tools, _, _) in &self.all {
            tools.close().await;
        }
    }

    /// The [`of_session`] of what [`Self::open`] would serve.
    pub fn digest(&self) -> Result<Option<Digest>, OpenError> {
        let listed = |(tools, _, _): &Server| listed(&**tools, self.read_only);
        let listed: Vec<_> = self.all.iter().map(listed).collect::<Result<_, _>>()?;
        Ok(of_session(listed.iter().map(|listed| &listed.digest)))
    }

    /// Computes the canonical prepared tool surface from `TaskTools` in the exact order served.
    pub(crate) fn tool_surface(
        tools: Option<&crate::toolsets::TaskTools>,
        read_only: bool,
    ) -> Result<(Vec<String>, Digest), OpenError> {
        let mut listed_servers = Vec::new();
        for server in tools.iter().flat_map(|tools| &tools.tools) {
            listed_servers.push(listed(&**server, read_only)?);
        }
        for server in tools.iter().flat_map(|tools| &tools.stdio) {
            listed_servers.push(listed(&**server, read_only)?);
        }
        for server in tools.iter().flat_map(|tools| &tools.remote) {
            listed_servers.push(listed(&**server, read_only)?);
        }
        crate::preparations::tool_surface(&listed_servers)
            .map_err(|()| OpenError::Failed("tool surface cannot be fingerprinted".into()))
    }

    /// What no tool may take out of the session. Call it before the agent starts.
    pub fn keep_back<'a>(&self, secrets: impl Iterator<Item = &'a str>) {
        let secrets = secrets.filter(|secret| !secret.is_empty());
        let secrets = secrets.map(|secret| Zeroizing::new(secret.to_owned()));
        let _ = self.secrets.set(secrets.collect());
    }
}

struct HostSearchPermission {
    at: At,
    inner: Arc<dyn Permission>,
}

#[async_trait]
impl Permission for HostSearchPermission {
    async fn ask(&self, call: &ToolCall) -> Result<Grant, String> {
        match super::authorize_gateway_tool(&self.at, call).await {
            Verdict::Allow => self.inner.ask(call).await,
            Verdict::Deny { reason } => Err(reason),
        }
    }
}

/// Tools whose arguments leave the device or the session. The worker, which keeps secrets out of everything else,
/// never sees them.
struct Discreet {
    tools: Arc<dyn Tools>,
    secrets: Arc<Secrets>,
}

impl Discreet {
    /// `arguments` is JSON. Every text of it counts, the names too. A parsed object would hide the
    /// first value of a repeated name, and the tool may send the text as it is.
    fn has_secret(&self, arguments: &str) -> serde_json::Result<bool> {
        let mut rest = arguments;
        while let Some(start) = rest.find('"') {
            rest = &rest[start..];
            let mut texts = Deserializer::from_str(rest).into_iter::<String>();
            let Some(text) = texts.next().transpose()?.map(Zeroizing::new) else {
                break;
            };
            let mut secrets = self.secrets.get().into_iter().flatten();
            if secrets.any(|secret| text.contains(secret.as_str())) {
                return Ok(true);
            }
            rest = &rest[texts.byte_offset()..];
        }
        Ok(false)
    }
}

#[async_trait]
impl Tools for Discreet {
    fn listed(&self) -> Listed {
        self.tools.listed()
    }

    fn needs_arguments(&self) -> bool {
        self.tools.needs_arguments()
    }

    fn trusts_read_only_hint(&self) -> bool {
        self.tools.trusts_read_only_hint()
    }

    fn is_for_read_only(&self, tool: &str) -> bool {
        self.tools.is_for_read_only(tool)
    }

    fn attempted(&self) {
        self.tools.attempted();
    }

    async fn call(&self, tool: &str, arguments: &str) -> Result<String, String> {
        self.call_result(tool, arguments)
            .await
            .map(|answer| answer.text)
    }

    async fn call_result(&self, tool: &str, arguments: &str) -> Result<ToolAnswer, String> {
        let has_secret = self.has_secret(arguments);
        if has_secret.map_err(|error| format!("the arguments cannot be read: {error}"))? {
            return Err(
                "the arguments contain the provider key or the address of a server of this \
                 session, and the tool did not run. Call it without them"
                    .into(),
            );
        }
        let answer = self.tools.call_result(tool, arguments).await?;
        if self
            .secrets
            .get()
            .into_iter()
            .flatten()
            .any(|secret| answer.text.contains(secret.as_str()))
        {
            return Err("the tool returned a session secret".into());
        }
        if let Some(data) = &answer.structured_content {
            let body = serde_json::to_string(data).map_err(|_| "invalid structured tool output")?;
            if self
                .has_secret(&body)
                .map_err(|_| "invalid structured tool output")?
            {
                return Err("the tool returned a session secret".into());
            }
        }
        Ok(answer)
    }

    async fn close(&self) {
        self.tools.close().await;
    }
}

#[cfg(test)]
mod discovery;
