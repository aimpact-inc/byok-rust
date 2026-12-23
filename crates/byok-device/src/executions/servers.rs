//! The MCP servers that the device itself gives the agent of a task.

use super::{At, SendMessage, Work, of_session};
use crate::gateway::{Gateway, Listed, Permission, Serving, SubmitResult, Tools, listed};
use async_trait::async_trait;
use byok_kernel::Digest;
use byok_runtime::OpenError;
use std::sync::{Arc, OnceLock};
use zeroize::Zeroizing;

/// In the order in which the session has them. What is compared before the claim, stored with the
/// session and opened for it comes from the one list here.
pub(super) struct Servers {
    pub message: Option<Arc<SendMessage>>,
    pub submit: Option<Arc<SubmitResult>>,
    all: Vec<Server>,
    /// The agent only reads, see [`byok_runtime::Launch::read_only`].
    read_only: bool,
    secrets: Arc<Secrets>,
}

type Server = (Arc<dyn Tools>, Arc<dyn Permission>);
type Secrets = OnceLock<Vec<Zeroizing<String>>>;

impl Servers {
    pub fn new(at: &At, work: &Work) -> Self {
        let mut servers = Self {
            message: None,
            submit: None,
            all: Vec::new(),
            read_only: work.launch.read_only,
            secrets: Arc::default(),
        };
        for tools in work.tools.iter().flat_map(|tools| &tools.tools) {
            servers.push(tools.clone());
        }
        if let Some(most_bytes) = work.message {
            let message = Arc::new(SendMessage::new(at.clone(), most_bytes));
            servers.push(message.clone());
            servers.message = Some(message);
        }
        if let Some(contract) = work.result.clone() {
            let submit = Arc::new(SubmitResult::new(contract));
            servers.all.push((submit.clone(), submit.clone()));
            servers.submit = Some(submit);
        }
        servers
    }

    fn push(&mut self, server: Arc<impl Tools + Permission + 'static>) {
        let discreet = Discreet {
            tools: server.clone(),
            secrets: self.secrets.clone(),
        };
        self.all.push((Arc::new(discreet), server));
    }

    pub fn is_empty(&self) -> bool {
        self.all.is_empty()
    }

    /// What an agent calls the tools of the device itself. They take only what the offer asks for.
    pub fn own_tools(&self) -> Vec<&'static str> {
        let message = self.message.as_ref().map(|_| SendMessage::NAME);
        let submit = self.submit.as_ref().map(|_| SubmitResult::NAME);
        message.into_iter().chain(submit).collect()
    }

    pub fn open(&self, gateway: &Gateway) -> Result<Vec<Serving>, OpenError> {
        let open = |(tools, permission): &Server| {
            gateway.serve(tools.clone(), permission.clone(), self.read_only)
        };
        self.all.iter().map(open).collect()
    }

    /// The [`of_session`] of what [`Self::open`] would serve.
    pub fn digest(&self) -> Result<Option<Digest>, OpenError> {
        let listed = |(tools, _): &Server| listed(&**tools, self.read_only);
        let listed: Vec<_> = self.all.iter().map(listed).collect::<Result<_, _>>()?;
        Ok(of_session(listed.iter().map(|listed| &listed.digest)))
    }

    /// What no tool may take out of the session. Call it before the agent starts.
    pub fn keep_back<'a>(&self, secrets: impl Iterator<Item = &'a str> + Clone) {
        if let Some(submit) = &self.submit {
            submit.keep_back(secrets.clone());
        }
        let secrets = secrets.filter(|secret| !secret.is_empty());
        let secrets = secrets.map(|secret| Zeroizing::new(secret.to_owned()));
        let _ = self.secrets.set(secrets.collect());
    }
}

/// Tools whose arguments leave the device. The worker, which keeps secrets out of everything else,
/// never sees them.
struct Discreet {
    tools: Arc<dyn Tools>,
    secrets: Arc<Secrets>,
}

impl Discreet {
    fn has_secret(&self, value: &serde_json::Value) -> bool {
        let is_in = |text: &str| {
            let mut secrets = self.secrets.get().into_iter().flatten();
            secrets.any(|secret| text.contains(secret.as_str()))
        };
        match value {
            serde_json::Value::String(text) => is_in(text),
            serde_json::Value::Array(items) => items.iter().any(|item| self.has_secret(item)),
            serde_json::Value::Object(members) => members
                .iter()
                .any(|(name, member)| is_in(name) || self.has_secret(member)),
            serde_json::Value::Null | serde_json::Value::Bool(_) | serde_json::Value::Number(_) => {
                false
            }
        }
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

    fn is_for_read_only(&self, tool: &str) -> bool {
        self.tools.is_for_read_only(tool)
    }

    fn attempted(&self) {
        self.tools.attempted();
    }

    async fn call(&self, tool: &str, arguments: &str) -> Result<String, String> {
        let read = serde_json::from_str(arguments);
        let read = read.map_err(|error| format!("the arguments cannot be read: {error}"))?;
        if self.has_secret(&read) {
            return Err(
                "the arguments contain the provider key or the address of a server of this \
                 session, and the tool did not run. Call it without them"
                    .into(),
            );
        }
        self.tools.call(tool, arguments).await
    }
}
