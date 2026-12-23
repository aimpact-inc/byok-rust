//! The contract between byok and a coding agent.
//!
//! No type of `oar` and no frame of the pi-runtime RPC crosses this boundary. The drivers live in the
//! `byok-worker` process and translate into these types.

pub mod pipe;
#[cfg(feature = "testing")]
pub mod testing;

use async_trait::async_trait;
use byok_kernel::Executor;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::ffi::OsString;
use std::fmt;
use std::path::PathBuf;
use std::sync::Arc;
use tokio::sync::{mpsc, watch};

/// What a runtime can do. The device reads this; it never compares runtime names.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Descriptor {
    pub id: Executor,
    pub steer: bool,
    pub resume: bool,
    /// The runtime connects to MCP servers that the Host names.
    pub mcp_servers: bool,
    /// The runtime asks a [`ToolGate`] before every tool call, without exception.
    pub tool_gate: bool,
    /// The runtime takes its provider key from byok and not from its own login.
    pub provider_key: bool,
}

/// Everything a runtime may use. A driver reads nothing else from its surroundings.
#[derive(Clone, Debug)]
pub struct Launch {
    pub cwd: PathBuf,
    /// Removed after [`Control::close`] succeeds.
    pub scratch: PathBuf,
    /// The complete environment of the agent, not an overlay. The device decides what the agent
    /// inherits from the user.
    pub env: BTreeMap<OsString, OsString>,
    pub executable: Option<PathBuf>,
    pub model: Option<String>,
    pub resume: Option<SessionRef>,
    pub provider_key: Option<ProviderKey>,
    pub mcp_servers: Vec<McpServer>,
    /// `None` leaves tool permission to the agent and the configuration of its user.
    pub tool_gate: Option<Arc<dyn ToolGate>>,
}

/// The native session of a runtime. It never leaves the device.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionRef(pub String);

/// A loopback MCP server. The URL holds the capability, so it is redacted in logs.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct McpServer {
    pub name: String,
    pub url: String,
}

impl fmt::Debug for McpServer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("McpServer")
            .field("name", &self.name)
            .finish_non_exhaustive()
    }
}

/// A provider key on its way into the worker. It must not reach an environment, an argument list,
/// a file or a log.
#[derive(Clone)]
pub struct ProviderKey(String);

impl ProviderKey {
    pub fn new(secret: String) -> Self {
        Self(secret)
    }

    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for ProviderKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ProviderKey(redacted)")
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolCall {
    pub name: String,
    pub arguments: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Verdict {
    Allow,
    Deny { reason: String },
}

#[async_trait]
pub trait ToolGate: fmt::Debug + Send + Sync {
    async fn authorize(&self, call: &ToolCall) -> Verdict;
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Event {
    Text {
        delta: String,
    },
    ToolStarted {
        call: String,
        name: String,
    },
    ToolEnded {
        call: String,
        failed: bool,
    },
    /// What was used since the last event of this kind.
    Usage {
        input_tokens: u64,
        output_tokens: u64,
    },
    /// Sent exactly once for every accepted prompt.
    TurnEnded(TurnEnd),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum TurnEnd {
    Completed,
    Interrupted,
    Failed { message: String, evidence: Evidence },
}

/// How a driver knows that a turn failed. Text that a model can write is not proof.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Evidence {
    Structured,
    Text,
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum OpenError {
    #[error("the runtime cannot honor `{0}`")]
    Unsupported(&'static str),
    #[error("the runtime is not available: {0}")]
    Unavailable(String),
    #[error("the runtime did not start: {0}")]
    Failed(String),
    /// The start failed, and what it had started may still run.
    #[error(transparent)]
    StillRunning(#[from] StillRunning),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
pub enum ControlError {
    #[error("no turn is running")]
    NotRunning,
    #[error("a turn is already running")]
    Busy,
    #[error("the session is closed")]
    Closed,
    #[error("the runtime cannot steer")]
    Unsupported,
}

/// At least one process of the session may still run. The workspace must stay locked.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("the runtime is not proven stopped: {0}")]
pub struct StillRunning(pub String);

#[async_trait]
pub trait Runtime: Send + Sync {
    fn descriptor(&self) -> &Descriptor;

    /// Starts a session. Call [`open`], which first checks the launch against the descriptor.
    ///
    /// A caller that drops it gets no proof that everything has ended, so the workspace must stay
    /// locked. Limit the time inside, as the client of a worker process does.
    async fn start(&self, launch: Launch) -> Result<Session, OpenError>;

    /// A start that its caller can give up: once `ended` is `true` or its sender is gone, this
    /// returns soon, with the proof of any failed start. A driver may ignore `ended`, because the
    /// device ends its whole worker.
    async fn start_unless(
        &self,
        launch: Launch,
        ended: watch::Receiver<bool>,
    ) -> Result<Session, OpenError> {
        drop(ended);
        self.start(launch).await
    }
}

/// No call waits until somebody takes an event, so a caller that does not read can still interrupt
/// and close.
#[async_trait]
pub trait Control: fmt::Debug + Send + Sync {
    fn session_ref(&self) -> SessionRef;
    async fn prompt(&self, text: String) -> Result<(), ControlError>;
    async fn steer(&self, text: String) -> Result<(), ControlError>;
    async fn interrupt(&self) -> Result<(), ControlError>;
    /// `Ok` proves that every process of the session has ended. The call can be repeated.
    async fn close(&self) -> Result<(), StillRunning>;
}

#[derive(Debug)]
pub struct Session {
    pub control: Arc<dyn Control>,
    /// Bounded and ordered. It ends after [`Control::close`], or when the session breaks.
    pub events: mpsc::Receiver<Event>,
}

/// Starts a session, and refuses an option that the runtime would ignore.
pub async fn open(runtime: &dyn Runtime, launch: Launch) -> Result<Session, OpenError> {
    let (_never, ended) = watch::channel(false);
    open_unless(runtime, launch, ended).await
}

/// [`open`] with [`Runtime::start_unless`].
pub async fn open_unless(
    runtime: &dyn Runtime,
    launch: Launch,
    ended: watch::Receiver<bool>,
) -> Result<Session, OpenError> {
    let can = runtime.descriptor();
    for (requested, supported, option) in [
        (launch.resume.is_some(), can.resume, "resume"),
        (
            !launch.mcp_servers.is_empty(),
            can.mcp_servers,
            "mcp_servers",
        ),
        (launch.tool_gate.is_some(), can.tool_gate, "tool_gate"),
        (
            launch.provider_key.is_some(),
            can.provider_key,
            "provider_key",
        ),
    ] {
        if requested && !supported {
            return Err(OpenError::Unsupported(option));
        }
    }
    runtime.start_unless(launch, ended).await
}
