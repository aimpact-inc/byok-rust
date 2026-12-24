//! The tools that pi gets: those of [`crate::tools`], and those of the MCP servers of the Host, over
//! HTTP.

use crate::tools::{Answer, Definition, Image, Tools, definitions};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use byok_runtime::McpServer;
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

/// The built-in tools come first. No name is in both, because those of the Host begin with `mcp__`.
pub(super) struct PiTools {
    /// Without the built-in tools that can change something.
    pub(super) read_only: bool,
    pub(super) built_in: Tools,
    pub(super) host: HostTools,
}

impl PiTools {
    fn definitions_of_built_in(&self) -> impl Iterator<Item = &'static Definition> {
        let read_only = self.read_only;
        let all = definitions().iter();
        all.filter(move |tool| crate::tools::is_for_read_only(tool) || !read_only)
    }

    pub(super) fn names(&self) -> impl Iterator<Item = &str> {
        let built_in = self
            .definitions_of_built_in()
            .map(|tool| tool.name.as_str());
        built_in.chain(self.host.0.keys().map(String::as_str))
    }

    /// What the model reads about them, always in the same order.
    pub(super) fn definitions(&self) -> Value {
        let built_in = self.definitions_of_built_in().map(|tool| {
            json!({"name": tool.name, "description": tool.description,
                "inputSchema": tool.input_schema})
        });
        built_in.chain(self.host.definitions()).collect()
    }

    pub(super) fn only_reads(&self, name: &str) -> bool {
        match definitions().iter().find(|tool| tool.name == name) {
            Some(tool) => tool.reads_only,
            None => self.host.0.get(name).is_some_and(|tool| tool.only_reads),
        }
    }

    /// Ask the gate first. A cancelled command has ended when this returns, with everything that it
    /// had started.
    pub(super) async fn call(
        &self,
        name: &str,
        arguments: Value,
        cancelled: impl Future<Output = ()> + Send,
    ) -> Result<Value, String> {
        if self.definitions_of_built_in().any(|tool| tool.name == name) {
            return Ok(result(self.built_in.call(name, arguments, cancelled).await));
        }
        tokio::select! {
            biased;
            () = cancelled => Err("the call was cancelled".into()),
            result = self.host.call(name, arguments) => result,
        }
    }
}

impl Image {
    /// In the form of MCP, which is also that of pi.
    pub(super) fn content(&self) -> Value {
        json!({"type": "image", "mimeType": self.mime_type, "data": BASE64.encode(&self.bytes)})
    }
}

/// In the form of MCP, which is also that of pi.
fn result(answer: Answer) -> Value {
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
#[derive(Default)]
pub(super) struct HostTools(BTreeMap<String, Tool>);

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
                if definitions().len() + all.len() > TOOLS {
                    return Err(format!("there are more than {TOOLS} tools"));
                }
            }
        }
        Ok(Self(all))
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
}
