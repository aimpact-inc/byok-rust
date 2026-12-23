//! The tools that pi gets. Today they all come from the MCP servers of the Host, over HTTP.

use byok_runtime::McpServer;
use reqwest::header::{ACCEPT, CONTENT_TYPE, HeaderValue};
use reqwest::{Client, Response};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

const PROTOCOL: &str = "2025-11-25";

/// The tools by the name that the model sees, which is the same one that other agents make.
#[derive(Debug, Default)]
pub(super) struct HostTools(BTreeMap<String, Tool>);

#[derive(Debug)]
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
    pub(super) async fn connect(servers: &[McpServer]) -> Result<Self, String> {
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
            }
        }
        Ok(Self(all))
    }

    pub(super) fn names(&self) -> impl Iterator<Item = &str> {
        self.0.keys().map(String::as_str)
    }

    /// What the model reads about them, always in the same order.
    pub(super) fn definitions(&self) -> Value {
        let tools = self.0.iter().map(|(name, tool)| {
            json!({"name": name, "description": tool.description, "inputSchema": tool.input})
        });
        tools.collect()
    }

    pub(super) fn only_reads(&self, name: &str) -> bool {
        self.0.get(name).is_some_and(|tool| tool.only_reads)
    }

    /// Dropping the future tells the server that nobody waits any more.
    pub(super) async fn call(&self, name: &str, arguments: Value) -> Result<Value, String> {
        let tool = self.0.get(name).ok_or("there is no such tool")?;
        let params = json!({"name": tool.name, "arguments": arguments});
        tool.server.request("tools/call", params).await
    }
}

/// One session with an MCP server.
#[derive(Clone, Debug)]
struct Server {
    http: Client,
    name: String,
    /// Holds a capability, so no message may quote it.
    url: String,
    session: Option<HeaderValue>,
    version: Option<HeaderValue>,
    requests: Arc<AtomicU64>,
}

impl Server {
    async fn connect(server: &McpServer) -> Result<Self, String> {
        // The address is on this machine, and a proxy would learn the capability.
        let http = Client::builder().no_proxy().build();
        let mut this = Self {
            http: http.map_err(|error| error.to_string())?,
            name: server.name.clone(),
            url: server.url.clone(),
            session: None,
            version: None,
            requests: Arc::default(),
        };
        let hello = json!({"protocolVersion": PROTOCOL, "capabilities": {},
            "clientInfo": {"name": "byok", "version": env!("CARGO_PKG_VERSION")}});
        let (id, body) = this.frame("initialize", hello);
        let response = this.post(&body).await?;
        this.session = response.headers().get("mcp-session-id").cloned();
        let hello = this.result(id, response).await?;
        let version = hello["protocolVersion"].as_str().unwrap_or_default();
        this.version = HeaderValue::from_str(version).ok();
        this.post(&json!({"jsonrpc": "2.0", "method": "notifications/initialized"}))
            .await?;
        Ok(this)
    }

    async fn tools(&self) -> Result<Vec<Value>, String> {
        let (mut tools, mut params) = (Vec::new(), json!({}));
        loop {
            let mut page = self.request("tools/list", params).await?;
            let Value::Array(some) = page["tools"].take() else {
                return Err(self.error("it did not list its tools"));
            };
            tools.extend(some);
            match page["nextCursor"].take() {
                Value::String(cursor) => params = json!({"cursor": cursor}),
                _ => return Ok(tools),
            }
        }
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
        let response = response.and_then(Response::error_for_status);
        response.map_err(|error| self.error(error.without_url()))
    }

    /// The answer is the body, or one event of a stream.
    async fn result(&self, id: u64, mut response: Response) -> Result<Value, String> {
        let kind = response.headers().get(CONTENT_TYPE);
        let stream = kind.is_some_and(|kind| kind.as_bytes().starts_with(b"text/event-stream"));
        let mut bytes = Vec::new();
        loop {
            let chunk = response.chunk().await;
            let chunk = chunk.map_err(|error| self.error(error.without_url()))?;
            bytes.extend_from_slice(chunk.as_deref().unwrap_or_default());
            let mut answers = if stream {
                events(&mut bytes)
            } else if chunk.is_none() {
                vec![std::mem::take(&mut bytes)]
            } else {
                continue;
            }
            .into_iter()
            .filter_map(|answer| serde_json::from_slice::<Value>(&answer).ok());
            if let Some(mut answer) = answers.find(|answer| answer["id"] == id) {
                return match answer["error"]["message"].as_str() {
                    Some(message) => Err(self.error(message)),
                    None => Ok(answer["result"].take()),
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

/// Takes the data of every complete server-sent event.
fn events(bytes: &mut Vec<u8>) -> Vec<Vec<u8>> {
    let mut events = Vec::new();
    let (mut data, mut start) = (Vec::new(), 0);
    let mut taken = 0;
    while let Some(length) = bytes[start..].iter().position(|byte| *byte == b'\n') {
        let line = &bytes[start..start + length];
        let line = line.strip_suffix(b"\r").unwrap_or(line);
        start += length + 1;
        if let Some(more) = line.strip_prefix(b"data:") {
            data.extend_from_slice(more);
            data.push(b'\n');
        } else if line.is_empty() {
            events.push(std::mem::take(&mut data));
            taken = start;
        }
    }
    bytes.drain(..taken);
    events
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

    #[test]
    fn an_event_can_arrive_in_pieces() {
        let mut bytes = b": hello\n\nevent: message\r\ndata: {\"a\":\r\ndata: 1}\r".to_vec();
        assert_eq!(events(&mut bytes), [b""]);
        assert!(events(&mut bytes).is_empty());
        bytes.extend_from_slice(b"\n\r\ndata: 2");
        assert_eq!(events(&mut bytes), [b" {\"a\":\n 1}\n"]);
        assert_eq!(bytes, b"data: 2");
    }
}
