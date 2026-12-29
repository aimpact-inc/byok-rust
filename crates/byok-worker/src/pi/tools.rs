//! The tools that pi gets: those of [`crate::tools`], and those of the MCP servers of the Host, over
//! HTTP.

use super::session::Link;
use super::subagent::{self, SUBAGENT_TOOL, SubagentRunner};
use crate::tools::{Answer, Definition, Image, Tools, definitions};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use byok_runtime::{McpServer, SearchChannelKind, SearchQuery, SearchResponse};
use reqwest::header::{ACCEPT, CONTENT_TYPE, HeaderValue};
use reqwest::redirect::Policy;
use reqwest::{Client, Response};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

/// The versions of MCP with this transport, the preferred one first.
const PROTOCOLS: [&str; 3] = ["2025-11-25", "2025-06-18", "2025-03-26"];
const DIALECT: &str = "https://json-schema.org/draft/2020-12/schema";
/// pi takes no more tools, and no longer line.
const TOOLS: usize = 128;
const ANSWER_BYTES: usize = 4 * 1024 * 1024;

/// Parent-only lifecycle tools that a subagent (depth = 1) must never receive or invoke.
pub(super) fn is_parent_only_tool(name: &str) -> bool {
    name == SUBAGENT_TOOL
        || name == "todo"
        || name.starts_with("mcp__byokagentresult__")
        || name.starts_with("mcp__byokagentmessage__")
}

/// Controls which tools a Pi session exposes and dispatches.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Exposure {
    /// Parent session: built-in tools (including `subagent`) unless hidden for prepared input,
    /// plus all Host MCP tools.
    Parent {
        read_only: bool,
        include_built_in: bool,
    },
    /// Ephemeral depth-1 subagent: never exposes `subagent`, `todo`, `mcp__byokagentresult__*`, or
    /// `mcp__byokagentmessage__*`. When `allow_mcp` is `false` (writable parent narrowed with
    /// `readOnly: true`), exposes zero MCP tools.
    Subagent { read_only: bool, allow_mcp: bool },
}

/// The built-in tools come first. No name is in both, because those of the Host begin with `mcp__`.
pub(super) struct PiTools {
    pub(super) exposure: Exposure,
    pub(super) built_in: Tools,
    pub(super) host: HostTools,
    /// Present only on parent sessions; structurally absent on subagents (depth = 1).
    pub(super) subagent: Option<Arc<SubagentRunner>>,
    /// Channel 2 host-delegated `web_search` handler (only when `SearchFallback::Host` is active).
    pub(super) host_search: Option<crate::search::DelegatedSearchConfig>,
}

impl PiTools {
    pub(super) fn parent(
        read_only: bool,
        include_built_in: bool,
        built_in: Tools,
        host: HostTools,
        subagent: Option<Arc<SubagentRunner>>,
    ) -> Self {
        let subagent = if include_built_in { subagent } else { None };
        Self {
            exposure: Exposure::Parent {
                read_only,
                include_built_in,
            },
            built_in,
            host,
            subagent,
            host_search: None,
        }
    }

    pub(super) fn with_host_search(mut self, config: crate::search::DelegatedSearchConfig) -> Self {
        self.host_search = Some(config);
        self
    }

    pub(super) fn subagent(
        read_only: bool,
        allow_mcp: bool,
        built_in: Tools,
        host: HostTools,
    ) -> Self {
        Self {
            exposure: Exposure::Subagent {
                read_only,
                allow_mcp,
            },
            built_in,
            host: host.for_subagent(allow_mcp),
            subagent: None,
            host_search: None,
        }
    }

    pub(super) fn attach_parent(&self, link: &Arc<Link>) {
        if let Some(runner) = &self.subagent {
            runner.attach_parent(link);
        }
    }

    pub(super) fn subagent_runner(&self) -> Option<&Arc<SubagentRunner>> {
        self.subagent.as_ref()
    }

    fn exposes_subagent(&self) -> bool {
        matches!(
            self.exposure,
            Exposure::Parent {
                include_built_in: true,
                ..
            }
        ) && self.subagent.is_some()
    }

    fn definitions_of_built_in(&self) -> impl Iterator<Item = &'static Definition> {
        let exposure = self.exposure;
        let all = definitions().iter();
        all.filter(move |tool| match exposure {
            Exposure::Parent {
                include_built_in: false,
                ..
            } => false,
            Exposure::Parent {
                read_only,
                include_built_in: true,
            } => crate::tools::is_for_read_only(tool) || !read_only,
            Exposure::Subagent { read_only, .. } => {
                !is_parent_only_tool(&tool.name) && (!read_only || tool.reads_only)
            }
        })
    }

    pub(super) fn names(&self) -> impl Iterator<Item = &str> {
        let built_in = self
            .definitions_of_built_in()
            .map(|tool| tool.name.as_str());
        let subagent = self.exposes_subagent().then_some(SUBAGENT_TOOL);
        built_in
            .chain(subagent)
            .chain(self.host.0.keys().map(String::as_str))
    }

    /// What the model reads about them, always in the same order.
    pub(super) fn definitions(&self) -> Value {
        let built_in = self.definitions_of_built_in().map(|tool| {
            let mut definition = json!({"name": tool.name, "description": tool.description,
                "inputSchema": tool.input_schema});
            // These Pi tools repair common model mistakes before asking the gate.
            if matches!(tool.name.as_str(), "read" | "write" | "edit" | "bash") {
                definition["hostValidates"] = true.into();
            }
            definition
        });
        let subagent = self.exposes_subagent().then(subagent::definition);
        built_in
            .chain(subagent)
            .chain(self.host.definitions())
            .collect()
    }

    /// Whether the tool is read-only. Writable `subagent` is NOT `reads_only` even though it may
    /// be scheduled in parallel (`Self::can_run_in_parallel`).
    pub(super) fn only_reads(&self, name: &str) -> bool {
        if name == SUBAGENT_TOOL {
            return false;
        }
        match definitions().iter().find(|tool| tool.name == name) {
            Some(tool) => tool.reads_only,
            None => self.host.0.get(name).is_some_and(|tool| tool.only_reads),
        }
    }

    /// Whether `pi-runtime` may execute multiple calls to this tool concurrently in one batch.
    pub(super) fn can_run_in_parallel(&self, name: &str) -> bool {
        (name == SUBAGENT_TOOL && self.exposes_subagent()) || self.only_reads(name)
    }

    pub(super) fn checked_arguments(&self, name: &str, arguments: Value) -> Result<Value, String> {
        match self
            .definitions_of_built_in()
            .find(|tool| tool.name == name)
        {
            Some(tool) => tool.checked_arguments(arguments),
            None => Ok(arguments),
        }
    }

    /// Ask the gate first. A cancelled command has ended when this returns, with everything that it
    /// had started.
    pub(super) async fn call(
        &self,
        name: &str,
        arguments: Value,
        cancelled: impl Future<Output = ()> + Send,
        handed: Option<crate::tools::BashHandoff>,
    ) -> Result<Value, String> {
        // Defense-in-depth: even if a subagent hallucinates a parent-exclusive tool name, reject
        // it before touching built-in or Host dispatch.
        if matches!(self.exposure, Exposure::Subagent { .. }) && is_parent_only_tool(name) {
            return Err(format!("tool `{name}` is not available inside a subagent"));
        }
        if name == SUBAGENT_TOOL {
            if let (
                Exposure::Parent {
                    include_built_in: true,
                    ..
                },
                Some(runner),
            ) = (self.exposure, &self.subagent)
            {
                return Ok(result(runner.call(arguments, cancelled).await));
            }
            return Err("there is no such tool".into());
        }
        if name == "web_search" && self.host_search.is_some() {
            return self.call_host_search(arguments, cancelled).await.0;
        }
        if self.definitions_of_built_in().any(|tool| tool.name == name) {
            return Ok(result(
                self.built_in
                    .call_checked(name, arguments, cancelled, handed)
                    .await,
            ));
        }
        tokio::select! {
            biased;
            () = cancelled => Err("the call was cancelled".into()),
            result = async {
                let result = self.host.call(name, arguments).await?;
                let can_read = self.definitions_of_built_in().any(|tool| tool.name == "read");
                self.built_in.bound_mcp_result(result, can_read).await
            } => result,
        }
    }
    pub(super) async fn call_host_search(
        &self,
        arguments: Value,
        cancelled: impl Future<Output = ()> + Send,
    ) -> (Result<Value, String>, Value) {
        let Some(config) = &self.host_search else {
            return (
                Err("there is no such tool".into()),
                host_search_failure_observation(0, "disabled"),
            );
        };
        let query: SearchQuery = match serde_json::from_value(arguments) {
            Ok(query) => query,
            Err(error) => {
                return (
                    Err(format!("invalid web_search arguments: {error}")),
                    host_search_failure_observation(0, "invalid_arguments"),
                );
            }
        };
        let sent = std::sync::atomic::AtomicUsize::new(0);
        let (res, obs) = tokio::select! {
            biased;
            () = cancelled => {
                return (
                    Err("the call was cancelled".into()),
                    host_search_failure_observation(
                        sent.load(std::sync::atomic::Ordering::SeqCst),
                        "cancelled",
                    ),
                );
            }
            pair = crate::search::execute_delegated_search_observed(
                config,
                &query,
                &crate::search::OarCodexFallback,
                None,
                &sent,
            ) => pair,
        };
        let observation = host_search_observation_json(&obs);
        let response = match res {
            Ok(response) => response,
            Err(error) => return (Err(error.to_string()), observation),
        };
        let mut text = response.summary.clone().unwrap_or_default();
        if text.is_empty() && !response.provenance.citations.is_empty() {
            text = response
                .provenance
                .citations
                .iter()
                .map(|citation| citation.url.as_str())
                .collect::<Vec<_>>()
                .join("\n");
        }
        let details = json!({
            "results": response.provenance.citations,
            "provenance": response.provenance,
        });
        let value = json!({
            "content": [{"type": "text", "text": text}],
            "isError": false,
            "structuredContent": host_search_structured_content(&response),
            "details": details,
        });
        (Ok(value), observation)
    }

    pub(super) fn has_host_search(&self) -> bool {
        self.host_search.is_some()
    }
}

pub(super) fn host_search_failure_observation(sent_count: usize, error: &str) -> Value {
    json!({
        "sentCount": sent_count,
        "channel": Value::Null,
        "extraFeePossible": Value::Null,
        "degradedFrom": Value::Null,
        "degradedReason": Value::Null,
        "citations": [],
        "error": error,
    })
}

fn host_search_observation_json(obs: &crate::search::DelegatedSearchObservation) -> Value {
    json!({
        "sentCount": obs.sent_count,
        "channel": obs.channel,
        "extraFeePossible": obs.extra_fee_possible,
        "degradedFrom": obs.degraded_from,
        "degradedReason": obs.degraded_reason,
        "citations": obs.citations,
        "error": obs.error,
    })
}

impl Image {
    /// In the form of MCP, which is also that of pi.
    pub(super) fn content(&self) -> Value {
        json!({"type": "image", "mimeType": self.mime_type, "data": BASE64.encode(&self.bytes)})
    }
}

fn host_search_provider_label(channel: SearchChannelKind) -> &'static str {
    match channel {
        SearchChannelKind::DelegatedNative => "codex-delegated",
        SearchChannelKind::NativeCli => "codex-cli",
        SearchChannelKind::HttpPool => "http-pool",
        SearchChannelKind::ApiSearcher => "api-searcher",
        SearchChannelKind::LoopbackGateway => "loopback-gateway",
    }
}

fn is_valid_host_source_url(raw: &str) -> bool {
    reqwest::Url::parse(raw).is_ok_and(|url| {
        matches!(url.scheme(), "http" | "https")
            && url.host().is_some()
            && url.username().is_empty()
            && url.password().is_none()
    })
}

fn host_search_structured_content(response: &SearchResponse) -> Value {
    let mut sources: Vec<Value> = response
        .provenance
        .citations
        .iter()
        .filter(|citation| is_valid_host_source_url(&citation.url))
        .map(|citation| {
            let mut item = serde_json::Map::new();
            item.insert("url".into(), Value::String(citation.url.clone()));
            if let Some(title) = &citation.title {
                item.insert("title".into(), Value::String(title.clone()));
            }
            if let Some(snippet) = &citation.snippet {
                item.insert("snippet".into(), Value::String(snippet.clone()));
            }
            if let Some(published_at) = &citation.published_at {
                item.insert("publishedAt".into(), Value::String(published_at.clone()));
            }
            Value::Object(item)
        })
        .collect();
    if sources.is_empty()
        && let Some(summary) = response
            .summary
            .as_deref()
            .filter(|text| !text.trim().is_empty())
    {
        sources.push(json!({ "snippet": summary }));
    }
    json!({
        "provider": host_search_provider_label(response.provenance.channel),
        "searches": 1,
        "sources": sources,
    })
}

/// In the form of MCP, which is also that of pi.
pub(super) fn result(answer: Answer) -> Value {
    let mut content = vec![json!({"type": "text", "text": answer.text})];
    content.extend(answer.image.as_ref().map(Image::content));
    let mut value = json!({"content": content, "isError": answer.failed});
    if !answer.failed
        && let Some(details) = answer.details
    {
        value["details"] = details;
    }
    value
}

/// The tools by the name that the model sees, which is the same one that other agents make.
#[derive(Clone, Default)]
pub(super) struct HostTools(BTreeMap<String, Tool>);

#[derive(Clone)]
struct Tool {
    server: Arc<Server>,
    /// As the server knows it.
    name: String,
    description: Value,
    input: Value,
    /// Its server says so. The Host chose the server, so the hint is as good as its word.
    only_reads: bool,
}

impl HostTools {
    /// Connects to every Host MCP server and enforces pi-runtime's `TOOLS = 128` cap across all
    /// built-in tools (including `subagent`) plus Host MCP tools.
    pub(super) async fn connect(servers: &[McpServer]) -> Result<Self, String> {
        // Built-in tools in `crate::tools::definitions()` plus Pi's built-in `subagent` tool.
        let built_in_count = definitions().len() + 1;
        let mut all = BTreeMap::new();
        for server in servers {
            let server = Arc::new(Server::connect(server).await?);
            for tool in server.tools().await? {
                let name = tool["name"].as_str().unwrap_or_default().to_owned();
                let full = format!("mcp__{}__{name}", server.name);
                let tool = Tool {
                    server: server.clone(),
                    name,
                    description: tool["description"].as_str().unwrap_or_default().into(),
                    input: tool["inputSchema"].clone(),
                    only_reads: tool["annotations"]["readOnlyHint"] == true,
                };
                if all.insert(full.clone(), tool).is_some() {
                    return Err(format!("two tools have the name {full}"));
                }
                if built_in_count + all.len() > TOOLS {
                    return Err(format!("there are more than {TOOLS} tools"));
                }
            }
        }
        Ok(Self(all))
    }

    /// Reuses existing MCP HTTP clients for a subagent, excluding parent-only lifecycle tools
    /// (`mcp__byokagentresult__*`, `mcp__byokagentmessage__*`) or all MCP tools when `allow_mcp`
    /// is `false`.
    pub(super) fn for_subagent(&self, allow_mcp: bool) -> Self {
        if !allow_mcp {
            return Self::default();
        }
        Self(
            self.0
                .iter()
                .filter(|(name, _)| !is_parent_only_tool(name))
                .map(|(name, tool)| (name.clone(), tool.clone()))
                .collect(),
        )
    }

    fn definitions(&self) -> impl Iterator<Item = Value> {
        self.0.iter().map(|(name, tool)| {
            let mut input = tool.input.clone();
            // MCP reads a schema that names no dialect as this one, and pi as Draft 7.
            if let Some(input) = input.as_object_mut() {
                input.entry("$schema").or_insert_with(|| DIALECT.into());
            }
            json!({"name": name, "description": tool.description, "inputSchema": input})
        })
    }

    /// Dropping the future tells the server that nobody waits any more.
    async fn call(&self, name: &str, arguments: Value) -> Result<Value, String> {
        let tool = self.0.get(name).ok_or("there is no such tool")?;
        let params = json!({"name": tool.name, "arguments": arguments});
        tool.server.request("tools/call", params).await
    }
}

/// One session with an MCP server. Without `Debug`, because the address holds a capability.
#[derive(Clone)]
struct Server {
    http: Client,
    name: String,
    /// No message may quote it.
    url: String,
    session: Option<HeaderValue>,
    version: Option<HeaderValue>,
    requests: Arc<AtomicU64>,
}

impl Server {
    async fn connect(server: &McpServer) -> Result<Self, String> {
        // The address is on this machine, and a proxy would learn the capability.
        let http = Client::builder()
            .no_proxy()
            .redirect(Policy::none())
            .build();
        let mut this = Self {
            http: http.map_err(|error| error.to_string())?,
            name: server.name.clone(),
            url: server.url.clone(),
            session: None,
            version: None,
            requests: Arc::default(),
        };
        let hello = json!({"protocolVersion": PROTOCOLS[0], "capabilities": {},
            "clientInfo": {"name": "byok", "version": env!("CARGO_PKG_VERSION")}});
        let (id, body) = this.frame("initialize", hello);
        let response = this.post(&body).await?;
        this.session = response.headers().get("mcp-session-id").cloned();
        let hello = this.result(id, response).await?;
        let version = hello["protocolVersion"].as_str().unwrap_or_default();
        let version = PROTOCOLS.into_iter().find(|known| *known == version);
        let version = version.ok_or_else(|| this.error("it speaks another version of MCP"))?;
        this.version = Some(HeaderValue::from_static(version));
        this.post(&json!({"jsonrpc": "2.0", "method": "notifications/initialized"}))
            .await?;
        Ok(this)
    }

    async fn tools(&self) -> Result<Vec<Value>, String> {
        let (mut tools, mut params) = (Vec::new(), json!({}));
        // A page can be empty, so the pages count too.
        for _ in 0..=TOOLS {
            let mut page = self.request("tools/list", params).await?;
            let Value::Array(some) = page["tools"].take() else {
                return Err(self.error("it did not list its tools"));
            };
            tools.extend(some);
            if tools.len() > TOOLS {
                break;
            }
            let Value::String(cursor) = page["nextCursor"].take() else {
                return Ok(tools);
            };
            params = json!({"cursor": cursor});
        }
        Err(self.error(format_args!("it has more than {TOOLS} tools or pages")))
    }

    async fn request(&self, method: &str, params: Value) -> Result<Value, String> {
        let (id, body) = self.frame(method, params);
        let mut waiting = Waiting(Some((self, id)));
        let response = self.post(&body).await;
        let result = match response {
            Ok(response) => self.result(id, response).await,
            Err(error) => Err(error),
        };
        waiting.0 = None;
        result
    }

    fn frame(&self, method: &str, params: Value) -> (u64, Value) {
        let id = self.requests.fetch_add(1, Ordering::Relaxed);
        let body = json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params});
        (id, body)
    }

    async fn post(&self, body: &Value) -> Result<Response, String> {
        let mut request = self.http.post(&self.url).body(body.to_string());
        request = request
            .header(CONTENT_TYPE, "application/json")
            .header(ACCEPT, "application/json, text/event-stream");
        for (name, value) in [
            ("mcp-session-id", &self.session),
            ("mcp-protocol-version", &self.version),
        ] {
            if let Some(value) = value {
                request = request.header(name, value);
            }
        }
        let response = request.send().await;
        let response = response.map_err(|error| self.error(error.without_url()))?;
        let status = response.status();
        if status.is_success() {
            Ok(response)
        } else {
            Err(self.error(status))
        }
    }

    /// The answer is the body, or one event of a stream.
    async fn result(&self, id: u64, mut response: Response) -> Result<Value, String> {
        let kind = response.headers().get(CONTENT_TYPE);
        let stream = kind.is_some_and(|kind| kind.as_bytes().starts_with(b"text/event-stream"));
        let mut bytes = Vec::new();
        let mut events = Events::default();
        loop {
            let chunk = response.chunk().await;
            let chunk = chunk.map_err(|error| self.error(error.without_url()))?;
            let part = chunk.as_deref().unwrap_or_default();
            if part.len() > ANSWER_BYTES - bytes.len() {
                let reason = format_args!("an answer has more than {ANSWER_BYTES} bytes");
                return Err(self.error(reason));
            }
            bytes.extend_from_slice(part);
            let mut answers = if stream {
                events.take(&mut bytes)
            } else if chunk.is_none() {
                vec![std::mem::take(&mut bytes)]
            } else {
                continue;
            }
            .into_iter()
            .filter_map(|answer| serde_json::from_slice::<Value>(&answer).ok());
            if let Some(mut answer) = answers.find(|answer| answer["id"] == id) {
                let error = answer["error"].take();
                return match (&error, answer["result"].take()) {
                    (Value::Null, result @ Value::Object(_)) => Ok(result),
                    (Value::Null, _) => Err(self.error("its answer has no result")),
                    _ => {
                        let message = error["message"].as_str();
                        Err(self.error(message.unwrap_or("it refused without a message")))
                    }
                };
            }
            if chunk.is_none() {
                return Err(self.error("it did not answer"));
            }
        }
    }

    fn error(&self, reason: impl std::fmt::Display) -> String {
        format!("the MCP server {}: {reason}", self.name)
    }
}

/// Takes the data of every complete server-sent event. Keep incomplete events
/// in the response buffer so its byte limit still includes every raw line.
#[derive(Default)]
struct Events {
    scanned: usize,
    line: usize,
    data: Vec<u8>,
}

impl Events {
    fn take(&mut self, bytes: &mut Vec<u8>) -> Vec<Vec<u8>> {
        let mut events = Vec::new();
        let mut taken = 0;
        for end in self.scanned..bytes.len() {
            if bytes[end] != b'\n' {
                continue;
            }
            let line = &bytes[self.line..end];
            let line = line.strip_suffix(b"\r").unwrap_or(line);
            self.line = end + 1;
            if let Some(more) = line.strip_prefix(b"data:") {
                self.data.extend_from_slice(more);
                self.data.push(b'\n');
            } else if line.is_empty() {
                events.push(std::mem::take(&mut self.data));
                taken = self.line;
            }
        }
        bytes.drain(..taken);
        self.line -= taken;
        self.scanned = bytes.len();
        events
    }
}

/// A request that nobody has answered yet.
struct Waiting<'a>(Option<(&'a Server, u64)>);

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        let Some((server, id)) = self.0.take() else {
            return;
        };
        let server = server.clone();
        // The end of the connection does not mean it.
        tokio::spawn(async move {
            let cancelled = json!({"jsonrpc": "2.0", "method": "notifications/cancelled",
                "params": {"requestId": id}});
            let _ = server.post(&cancelled).await;
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{BufRead, BufReader, Read, Write};
    use std::net::TcpListener;
    use std::path::PathBuf;
    use std::time::Duration;
    use tokio::time::timeout;

    /// Answers every request with what `body` makes of it, and with a redirect to itself when that is
    /// nothing. Also gives how many requests came.
    fn server(body: fn(&Value) -> Option<Value>) -> (McpServer, Arc<AtomicU64>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}/capability", listener.local_addr().unwrap());
        let count = Arc::<AtomicU64>::default();
        let (counted, address) = (count.clone(), url.clone());
        std::thread::spawn(move || {
            for mut stream in listener.incoming().flatten() {
                counted.fetch_add(1, Ordering::Relaxed);
                let mut reader = BufReader::new(stream.try_clone().unwrap());
                let (mut line, mut length) = (String::new(), 0);
                while reader.read_line(&mut line).unwrap_or(0) > 2 {
                    let lower = line.to_ascii_lowercase();
                    if let Some(value) = lower.strip_prefix("content-length:") {
                        length = value.trim().parse().unwrap();
                    }
                    line.clear();
                }
                let mut request = vec![0; length];
                if reader.read_exact(&mut request).is_err() {
                    continue;
                }
                let request: Value = serde_json::from_slice(&request).unwrap();
                let (status, reply) = match body(&request) {
                    Some(mut reply) => {
                        reply["id"] = request["id"].clone();
                        ("200 OK".to_owned(), reply.to_string())
                    }
                    None => (
                        format!("307 Elsewhere\r\nlocation: {address}"),
                        String::new(),
                    ),
                };
                // The client may have gone away.
                let _ = write!(
                    stream,
                    "HTTP/1.1 {status}\r\ncontent-type: application/json\r\n\
                     connection: close\r\ncontent-length: {}\r\n\r\n{reply}",
                    reply.len()
                );
            }
        });
        let name = "host".into();
        (McpServer { name, url }, count)
    }

    fn hello(version: &str) -> Value {
        json!({"result": {"protocolVersion": version}})
    }

    #[tokio::test]
    async fn a_server_that_goes_wrong_is_refused() {
        type Case = (fn(&Value) -> Option<Value>, &'static str, u64);
        let cases: [Case; 7] = [
            (|_| None, "307 Temporary Redirect", 1),
            (|_| Some(hello("2024-11-05")), "another version of MCP", 1),
            (
                |_| Some(json!({"error": {"code": 1}})),
                "without a message",
                1,
            ),
            (|_| Some(json!({})), "has no result", 1),
            (
                |_| Some(json!({"result": {"text": "a".repeat(ANSWER_BYTES)}})),
                "more than 4194304 bytes",
                1,
            ),
            // The first two are the greeting.
            (
                |request| {
                    Some(match request["method"].as_str() {
                        Some("tools/list") => json!({"result": {"tools": [], "nextCursor": "a"}}),
                        _ => hello(PROTOCOLS[1]),
                    })
                },
                "more than 128 tools",
                2 + 129,
            ),
            (
                |request| {
                    let tool = |at: usize| json!({"name": at.to_string(), "inputSchema": {}});
                    let tools: Value = (0..=TOOLS).map(tool).collect();
                    Some(match request["method"].as_str() {
                        Some("tools/list") => json!({"result": {"tools": tools}}),
                        _ => hello(PROTOCOLS[0]),
                    })
                },
                "more than 128 tools",
                3,
            ),
        ];
        for (body, why, requests) in cases {
            let (server, count) = server(body);
            let servers = [server];
            let connecting = HostTools::connect(&servers);
            let connected = timeout(Duration::from_secs(60), connecting).await;
            let Err(reason) = connected.expect("it goes on for ever") else {
                panic!("{why}: it was taken");
            };
            assert!(
                reason.contains(why) && !reason.contains("capability"),
                "{reason}"
            );
            assert_eq!(count.load(Ordering::Relaxed), requests, "{why}");
        }
    }

    #[test]
    fn an_event_can_arrive_in_pieces() {
        let mut events = Events::default();
        let mut bytes = b": hello\n\nevent: message\r\ndata: {\"a\":\r\ndata: 1}\r".to_vec();
        assert_eq!(events.take(&mut bytes), [b""]);
        assert!(events.take(&mut bytes).is_empty());
        bytes.extend_from_slice(b"\n\r\ndata: 2");
        assert_eq!(events.take(&mut bytes), [b" {\"a\":\n 1}\n"]);
        assert_eq!(bytes, b"data: 2");
    }

    #[tokio::test]
    async fn host_tools_counts_subagent_toward_128_tool_cap() {
        fn make_server(tool_count: usize) -> McpServer {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let url = format!("http://{}/capability", listener.local_addr().unwrap());
            std::thread::spawn(move || {
                for mut stream in listener.incoming().flatten() {
                    let mut reader = BufReader::new(stream.try_clone().unwrap());
                    let (mut line, mut length) = (String::new(), 0);
                    while reader.read_line(&mut line).unwrap_or(0) > 2 {
                        if let Some(value) =
                            line.to_ascii_lowercase().strip_prefix("content-length:")
                        {
                            length = value.trim().parse().unwrap();
                        }
                        line.clear();
                    }
                    let mut request = vec![0; length];
                    if reader.read_exact(&mut request).is_err() {
                        continue;
                    }
                    let request: Value = serde_json::from_slice(&request).unwrap();
                    let mut reply = match request["method"].as_str() {
                        Some("tools/list") => {
                            let tools: Value = (0..tool_count)
                                .map(|at| json!({"name": format!("t{at}"), "inputSchema": {}}))
                                .collect();
                            json!({"result": {"tools": tools}})
                        }
                        _ => hello(PROTOCOLS[0]),
                    };
                    reply["id"] = request["id"].clone();
                    let body = reply.to_string();
                    let _ = write!(
                        stream,
                        "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\n\
                         connection: close\r\ncontent-length: {}\r\n\r\n{body}",
                        body.len()
                    );
                }
            });
            McpServer {
                name: "host".into(),
                url,
            }
        }

        // Built-in tools in `definitions()` + 1 for `subagent`.
        let max_mcp = TOOLS - (definitions().len() + 1);
        let ok = HostTools::connect(&[make_server(max_mcp)]).await;
        assert!(
            ok.is_ok(),
            "expected {max_mcp} MCP tools to fit: {:?}",
            ok.err()
        );

        let over = HostTools::connect(&[make_server(max_mcp + 1)]).await;
        let Err(reason) = over else {
            panic!("expected {} MCP tools to exceed 128 cap", max_mcp + 1);
        };
        assert!(reason.contains("more than 128 tools"), "{reason}");
    }

    #[tokio::test]
    async fn exposure_separates_parallel_from_reads_only_and_enforces_subagent_boundaries() {
        use super::super::Pin;
        use super::super::subagent::SubagentConfig;
        use byok_platform::process_tree::ProcessTrees;
        use byok_runtime::{Launch, SearchKeys};

        let temp = tempfile::tempdir().unwrap();
        let trees = Arc::new(ProcessTrees::open(temp.path().join("records").as_path()).unwrap());
        let launch = Launch {
            cwd: temp.path().to_path_buf(),
            scratch: temp.path().to_path_buf(),
            state: temp.path().to_path_buf(),
            env: BTreeMap::new(),
            executable: None,
            model: None,
            effort: None,
            instructions: None,
            provider: None,
            subscription: false,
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
            search_keys: SearchKeys::default(),
            prepared: None,
        };
        let built_in = Tools::open(&launch, trees.clone()).unwrap();

        // Build a synthetic HostTools containing normal + parent-exclusive MCP tools.
        let (mcp_server, _) = server(|req| {
            Some(match req["method"].as_str() {
                Some("tools/list") => json!({"result": {"tools": [
                    {"name": "ask", "inputSchema": {}, "annotations": {"readOnlyHint": false}},
                    {"name": "look", "inputSchema": {}, "annotations": {"readOnlyHint": true}}
                ]}}),
                _ => hello(PROTOCOLS[0]),
            })
        });
        let mut host = HostTools::connect(&[mcp_server]).await.unwrap();
        let sample = host.0.values().next().unwrap().clone();
        host.0
            .insert("mcp__byokagentresult__submit_result".into(), sample.clone());
        host.0
            .insert("mcp__byokagentmessage__send_agent_message".into(), sample);

        let runner = SubagentRunner::new(SubagentConfig {
            executable: PathBuf::from("/nonexistent"),
            pin: Pin::Release,
            release: None,
            trees,
            base_config: json!({}),
            protocol: None,
            provider_key: None,
            search_keys: SearchKeys::default(),
            mcp_servers: Vec::new(),
            gate: None,
            parent_read_only: false,
            parent_tools: built_in.clone_handle(),
            parent_host: host.clone(),
        });

        // 1. Parent with built-ins enabled: `subagent` is parallel=true, reads_only=false.
        let parent = PiTools::parent(
            false,
            true,
            built_in.clone_handle(),
            host.clone(),
            Some(runner.clone()),
        );
        assert!(parent.names().any(|n| n == SUBAGENT_TOOL));
        assert!(!parent.only_reads(SUBAGENT_TOOL));
        assert!(parent.can_run_in_parallel(SUBAGENT_TOOL));

        // 2. Prepared-input parent hiding built-in tools hides `subagent` too and rejects calls.
        let hidden = PiTools::parent(
            false,
            false,
            built_in.clone_handle(),
            host.clone(),
            Some(runner),
        );
        assert!(!hidden.names().any(|n| n == SUBAGENT_TOOL));
        assert!(
            !hidden
                .names()
                .any(|n| n == "read" || n == "bash" || n == "todo")
        );
        assert!(!hidden.can_run_in_parallel(SUBAGENT_TOOL));
        let err = hidden
            .call(
                SUBAGENT_TOOL,
                json!({"task": "x"}),
                std::future::pending(),
                None,
            )
            .await
            .unwrap_err();
        assert_eq!(err, "there is no such tool");

        // 3. Writable subagent excludes subagent, todo, byokagentresult, byokagentmessage.
        let sub_rw = PiTools::subagent(false, true, built_in.for_subagent(), host.clone());
        let rw_names: Vec<&str> = sub_rw.names().collect();
        assert_eq!(
            rw_names,
            [
                "read",
                "bash",
                "edit",
                "write",
                "web_fetch",
                "mcp__host__ask",
                "mcp__host__look",
            ]
        );
        for forbidden in [
            SUBAGENT_TOOL,
            "todo",
            "mcp__byokagentresult__submit_result",
            "mcp__byokagentmessage__send_agent_message",
        ] {
            let err = sub_rw
                .call(forbidden, json!({}), std::future::pending(), None)
                .await
                .unwrap_err();
            assert!(
                err.contains("not available inside a subagent"),
                "{forbidden}: {err}"
            );
        }

        // 4. Narrowed read-only subagent (writable parent + readOnly: true) exposes ONLY read + web_fetch and ZERO MCP tools.
        let sub_narrow = PiTools::subagent(true, false, built_in.for_subagent(), host);
        let narrow_names: Vec<&str> = sub_narrow.names().collect();
        assert_eq!(narrow_names, ["read", "web_fetch"]);
        let mcp_err = sub_narrow
            .call("mcp__host__look", json!({}), std::future::pending(), None)
            .await
            .unwrap_err();
        assert_eq!(mcp_err, "there is no such tool");
    }

    #[test]
    fn host_search_structured_content_matches_pi_runtime_contract() {
        use byok_runtime::{SearchCitation, SearchProvenance};

        let with_citations = SearchResponse {
            summary: Some("fallback summary".into()),
            provenance: SearchProvenance {
                channel: SearchChannelKind::DelegatedNative,
                extra_fee_possible: false,
                degraded_from: None,
                degraded_reason: None,
                citations: vec![
                    SearchCitation {
                        url: "https://example.com/a".into(),
                        title: Some("Alpha".into()),
                        snippet: Some("snippet".into()),
                        published_at: Some("2026-12-01T00:00:00Z".into()),
                    },
                    SearchCitation {
                        url: "file:///etc/passwd".into(),
                        title: None,
                        snippet: None,
                        published_at: None,
                    },
                ],
            },
        };
        assert_eq!(
            host_search_structured_content(&with_citations),
            json!({
                "provider": "codex-delegated",
                "searches": 1,
                "sources": [{
                    "url": "https://example.com/a",
                    "title": "Alpha",
                    "snippet": "snippet",
                    "publishedAt": "2026-12-01T00:00:00Z",
                }],
            })
        );

        let summary_only = SearchResponse {
            summary: Some("concise finding".into()),
            provenance: SearchProvenance {
                channel: SearchChannelKind::HttpPool,
                extra_fee_possible: true,
                degraded_from: Some(SearchChannelKind::DelegatedNative),
                degraded_reason: Some("fast_path_timeout".into()),
                citations: Vec::new(),
            },
        };
        assert_eq!(
            host_search_structured_content(&summary_only),
            json!({
                "provider": "http-pool",
                "searches": 1,
                "sources": [{ "snippet": "concise finding" }],
            })
        );

        for (channel, expected) in [
            (SearchChannelKind::DelegatedNative, "codex-delegated"),
            (SearchChannelKind::NativeCli, "codex-cli"),
            (SearchChannelKind::HttpPool, "http-pool"),
            (SearchChannelKind::ApiSearcher, "api-searcher"),
            (SearchChannelKind::LoopbackGateway, "loopback-gateway"),
        ] {
            let label = host_search_provider_label(channel);
            assert_eq!(label, expected);
            assert!(!label.contains(':'));
        }
    }
}
