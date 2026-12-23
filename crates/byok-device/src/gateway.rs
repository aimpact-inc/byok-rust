//! Gives an agent the tools of this device and its product, as MCP servers on the loopback interface.
//!
//! Every server belongs to one session and has an address of its own. The address is the only proof
//! that a caller is the agent of that session, so it is a secret: no error and no `Debug` shows it,
//! and it is worth nothing after the session.
//!
//! What a model reads about the tools is taken once, when the session opens (I12). A session that is
//! opened again must have the same words, see [`Gateway::serve`].

mod listed;
mod server;
mod submit_result;

use async_trait::async_trait;
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use byok_kernel::Digest;
use byok_runtime::{McpServer, OpenError, ToolCall};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::{TokioIo, TokioTimer};
use serde_json::value::RawValue;
use server::Server;
use std::collections::HashMap;
use std::convert::Infallible;
use std::net::{Ipv4Addr, SocketAddr};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;
use std::{fmt, io};
pub use submit_result::SubmitResult;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio::task::{AbortHandle, JoinSet};
use tokio::time::sleep;

/// What a model reads about a tool.
#[derive(Clone, Debug)]
pub struct Definition {
    /// ASCII letters, digits, `_` and `-`. The model sees `mcp__<server>__<tool>`, which may have 64
    /// characters: a longer name is one that some model services refuse and some agents change.
    pub name: String,
    pub description: String,
    /// A JSON Schema of an object. The agent gets it byte for byte.
    pub input_schema: Box<RawValue>,
    /// Agents may run such a tool side by side with others.
    pub only_reads: bool,
    /// It destroys nothing, and it reaches nothing outside this device and its product. When the user of
    /// Codex wants to be asked, Codex refuses a tool that neither says this nor only reads.
    pub is_harmless: bool,
}

/// Everything that a model reads about the tools of one MCP server.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Listed {
    /// The name of the server.
    pub server: String,
    /// The JSON array `tools` in the answer to `tools/list`. The agent gets it byte for byte.
    pub tools: String,
    /// Of the name and the tools.
    pub digest: Digest,
}

/// The tools of one MCP server. A device or a product implements it.
#[async_trait]
pub trait Tools: Send + Sync {
    /// Read once for each session.
    fn listed(&self) -> Listed;

    /// Whether a call without arguments is refused. Any other tool gets `{}`, because Codex leaves
    /// them out when the model writes an empty text.
    fn needs_arguments(&self) -> bool {
        false
    }

    /// Whether an agent that only reads gets this tool, although its definition does not say that it
    /// only reads. For what changes nothing outside of the task.
    fn is_for_read_only(&self, _tool: &str) -> bool {
        false
    }

    /// A call has arrived, or a request that nobody can read and that may be one. It can still be
    /// refused before it runs.
    fn attempted(&self) {}

    /// Runs only with a [`Grant`]. `arguments` is the JSON object as the agent sent it, and nobody has
    /// compared it with the schema. The model reads both texts, `Err` as a failure.
    ///
    /// The future is dropped when the grant or the session ends, the agent gives the call up, or the
    /// time is over. What must not stop half-way belongs into a task of its own.
    async fn call(&self, tool: &str, arguments: &str) -> Result<String, String>;
}

/// Decides about the calls of one session.
#[async_trait]
pub trait Permission: Send + Sync {
    /// Asked before every call, and nothing is remembered here. The name is the one that the model
    /// sees. The model reads the reason of a refusal. The future is dropped when nobody waits for the
    /// answer any more, so a question to a person can go away then.
    async fn ask(&self, call: &ToolCall) -> Result<Grant, String>;
}

/// The right to run a tool, for as long as its [`GrantHolder`] lives. A copy ends with it too.
#[derive(Clone, Debug)]
pub struct Grant(watch::Receiver<()>);

/// Takes the right back when it is dropped, which ends every call that runs with it.
#[derive(Debug)]
pub struct GrantHolder(#[expect(dead_code, reason = "only its end counts")] watch::Sender<()>);

impl Grant {
    pub fn new() -> (GrantHolder, Self) {
        let (holder, grant) = watch::channel(());
        (GrantHolder(holder), Self(grant))
    }

    fn is_over(&self) -> bool {
        self.0.has_changed().is_err()
    }

    async fn over(&self) {
        // Nobody ever sends a value.
        let _ = self.0.clone().changed().await;
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Limits {
    pub request_bytes: usize,
    pub answer_bytes: usize,
    /// How many calls of one session run or wait for their permission at once.
    pub calls: u32,
    /// For one call, with the wait for its permission.
    pub time: Duration,
}

impl Default for Limits {
    /// Those of the TypeScript version.
    fn default() -> Self {
        Self {
            request_bytes: 4 * 1024 * 1024,
            answer_bytes: 1024 * 1024,
            calls: 64,
            time: Duration::from_secs(120),
        }
    }
}

/// The servers by the secret part of their address.
#[derive(Clone, Default)]
struct Servers(Arc<Mutex<HashMap<String, Arc<Server>>>>);

impl Servers {
    fn all(&self) -> MutexGuard<'_, HashMap<String, Arc<Server>>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// One listener for all sessions of the device. Dropping it ends them all.
pub struct Gateway {
    address: SocketAddr,
    limits: Limits,
    servers: Servers,
    listener: AbortHandle,
}

impl fmt::Debug for Gateway {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Gateway").finish_non_exhaustive()
    }
}

impl Drop for Gateway {
    fn drop(&mut self) {
        self.listener.abort();
    }
}

impl Gateway {
    pub async fn open(limits: Limits) -> io::Result<Self> {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
        let address = listener.local_addr()?;
        let servers = Servers::default();
        let listening = tokio::spawn(listen(listener, servers.clone(), limits));
        Ok(Self {
            address,
            limits,
            servers,
            listener: listening.abort_handle(),
        })
    }

    /// Opens a server for one session. An agent that only reads neither sees nor calls a tool that
    /// changes something. This is the one place that decides it, because the agents do not agree about
    /// the hints of a tool. `read_only` is that of the launch, see [`byok_runtime::Launch::read_only`].
    ///
    /// `began_with` is the [`Serving::digest`] of the first launch of the session, and `None` only
    /// for a new one. With other tools, or other words about them, the session cannot go on: its whole
    /// history would cost the full price again.
    pub fn serve(
        &self,
        tools: Arc<dyn Tools>,
        permission: Arc<dyn Permission>,
        read_only: bool,
        began_with: Option<&Digest>,
    ) -> Result<Serving, OpenError> {
        let (session, open) = Grant::new();
        let mut listed = tools.listed();
        if read_only {
            listed = listed.for_read_only(|tool| tools.is_for_read_only(tool))?;
        }
        let server = Server::new(&listed, tools, permission, self.limits, open)?;
        let Listed {
            server: name,
            digest,
            ..
        } = listed;
        if began_with.is_some_and(|first| *first != digest) {
            let reason = format!("the tools of {name} or their definitions have changed");
            return Err(OpenError::NotResumable(reason));
        }
        let mut secret = [0; 32];
        getrandom::fill(&mut secret).map_err(|error| OpenError::Failed(error.to_string()))?;
        let secret = URL_SAFE_NO_PAD.encode(secret);
        let server = Arc::new(server);
        self.servers.all().insert(secret.clone(), server.clone());
        Ok(Serving {
            address: McpServer {
                name,
                url: format!("http://{}{PATH}{secret}", self.address),
            },
            digest,
            secret,
            server,
            servers: self.servers.clone(),
            _session: session,
        })
    }
}

/// The tools of one session. Dropping it makes the address worthless and ends the calls that run.
pub struct Serving {
    address: McpServer,
    digest: Digest,
    secret: String,
    server: Arc<Server>,
    servers: Servers,
    _session: GrantHolder,
}

impl fmt::Debug for Serving {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Serving")
            .field("address", &self.address)
            .finish_non_exhaustive()
    }
}

impl Drop for Serving {
    fn drop(&mut self) {
        self.servers.all().remove(&self.secret);
    }
}

impl Serving {
    /// What the address has that nobody else may know.
    pub(crate) fn secret(&self) -> &str {
        &self.secret
    }

    /// For [`byok_runtime::Launch::mcp_servers`].
    pub fn address(&self) -> &McpServer {
        &self.address
    }

    /// Of everything that the model reads about the tools. Keep it with the session, for
    /// [`Gateway::serve`].
    pub fn digest(&self) -> &Digest {
        &self.digest
    }

    /// Ends the session, and returns when no tool runs for it any more.
    pub async fn close(self) {
        let server = self.server.clone();
        drop(self);
        server.idle().await;
    }
}

const PATH: &str = "/mcp/";

async fn listen(listener: TcpListener, servers: Servers, limits: Limits) {
    let mut connections = JoinSet::new();
    loop {
        tokio::select! {
            accepted = listener.accept() => match accepted {
                Ok((stream, _)) => {
                    connections.spawn(serve(stream, servers.clone(), limits));
                }
                // Such as too many open files. Later sessions need the listener too.
                Err(_) => sleep(Duration::from_millis(100)).await,
            },
            Some(_) = connections.join_next() => {}
        }
    }
}

async fn serve(stream: TcpStream, servers: Servers, limits: Limits) {
    let service = service_fn(|request| {
        let secret = request.uri().path().strip_prefix(PATH);
        let server = secret.and_then(|secret| servers.all().get(secret).cloned());
        async move { Ok::<_, Infallible>(server::answer(server, request, limits).await) }
    });
    // One request for each connection: an agent that sends a call at the moment when an idle
    // connection ends would take it for a failure of the tool.
    let connection = http1::Builder::new()
        .keep_alive(false)
        .timer(TokioTimer::new())
        .serve_connection(TokioIo::new(stream), service);
    // The caller is gone, or did not speak HTTP.
    let _ = connection.await;
}
