//! The model provider and the MCP server of the tests, on the loopback interface.
//!
//! A prompt tells the model what to do: `[[say hi]]`. The last such order in the conversation
//! counts, or the result of a tool when it is newer.

use byok_runtime::Provider;
use serde_json::{Value, json};
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

/// The capability in the address of the MCP server.
pub const CAPABILITY: &str = "capability-51c8";
const ACCOUNTS: &str = "/wham/accounts/check";
/// How long an MCP server with `slow` in its path takes to list its tools.
pub const SLOW: Duration = Duration::from_secs(3);
/// What the MCP tool answers.
pub const TOOL_ANSWER: &str = "the host says 4711";

#[derive(Default)]
struct Shared {
    /// The key and the body of every request to the provider.
    asked: Mutex<Vec<(String, Value)>>,
    /// The bytes of the same requests.
    received: Mutex<Vec<String>>,
    released: Mutex<bool>,
    release: Condvar,
}

/// The profile of a model service, for an agent that has no configuration of its own.
pub fn provider(base_url: String) -> Provider {
    Provider {
        protocol: byok_runtime::Protocol::AnthropicMessages,
        vendor: None,
        plan: None,
        base_url,
        model: "test-model".into(),
        context_tokens: 100_000,
        output_tokens: 1_000,
        cache_retention: None,
        allow_lan_http: false,
        ca_cert_path: None,
        temperature: None,
        headers: std::collections::BTreeMap::new(),
    }
}

/// The threads end with the test process.
pub struct Model {
    port: u16,
    shared: Arc<Shared>,
}

impl Model {
    pub fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let shared = Arc::<Shared>::default();
        let served = shared.clone();
        std::thread::spawn(move || {
            for stream in listener.incoming().flatten() {
                let shared = served.clone();
                std::thread::spawn(move || {
                    to_the_end(stream, |stream| serve(stream, &shared));
                });
            }
        });
        Self { port, shared }
    }

    pub fn url(&self, path: &str) -> String {
        format!("http://127.0.0.1:{}/{path}", self.port)
    }

    /// Ends the wait of `[[hold]]`.
    pub fn release(&self) {
        *self.shared.released.lock().unwrap() = true;
        self.shared.release.notify_all();
    }

    /// The key and the body of every request so far.
    pub fn asked(&self) -> Vec<(String, Value)> {
        self.shared.asked.lock().unwrap().clone()
    }

    /// The lines of the head and the body of every request so far.
    pub fn received(&self) -> Vec<String> {
        self.shared.received.lock().unwrap().clone()
    }
}

/// Lets the client read all of the answer. Windows can reset a connection that is closed right after a
/// large one, and then the client loses the rest. The client may close it at any time.
pub fn to_the_end(stream: TcpStream, serve: impl FnOnce(TcpStream) -> io::Result<()>) {
    let Ok(mut rest) = stream.try_clone() else {
        return;
    };
    drop(serve(stream));
    drop(rest.shutdown(Shutdown::Write));
    drop(io::copy(&mut rest, &mut io::sink()));
}

fn serve(mut stream: TcpStream, shared: &Shared) -> io::Result<()> {
    let mut reader = BufReader::new(stream.try_clone()?);
    let mut line = String::new();
    reader.read_line(&mut line)?;
    let path = line.split([' ', '?']).nth(1).unwrap_or_default().to_owned();
    let mut received = line.clone();
    let (mut length, mut key) = (0, String::new());
    loop {
        line.clear();
        if reader.read_line(&mut line)? <= 2 {
            break;
        }
        received.push_str(&line);
        let (name, value) = line.split_once(':').unwrap_or_default();
        match name.to_ascii_lowercase().as_str() {
            "content-length" => length = value.trim().parse().unwrap(),
            "authorization" | "x-api-key" | "x-goog-api-key" => {
                key = value.trim().trim_start_matches("Bearer ").to_owned();
            }
            _ => {}
        }
    }
    let mut body = vec![0; length];
    reader.read_exact(&mut body)?;
    received.push_str(&String::from_utf8_lossy(&body));
    let mut body: Value = serde_json::from_slice(&body).unwrap_or_default();

    let protocol = match path.as_str() {
        "/v1/responses" => Protocol::OpenAi,
        "/v1/messages" => Protocol::Anthropic,
        "/v1/chat/completions" => Protocol::Chat,
        _ if path.contains("enerateContent") => {
            as_messages(&mut body);
            Protocol::Gemini {
                is_streamed: path.contains("stream"),
            }
        }
        _ if (path.ends_with(CAPABILITY) || key == CAPABILITY) && body.is_object() => {
            if path.contains("/slow/") && body["method"] == "tools/list" {
                std::thread::sleep(SLOW);
            }
            return mcp(stream, &body, &path);
        }
        // Codex asks its service where the account is before it says that there is one.
        _ if path.ends_with(ACCOUNTS) => {
            let account = json!({"id": "nobody", "workspace_backend_origin": "https://localhost:1",
                "account_routing_override": "NO_CONSTRAINT"});
            return answer(&mut stream, 200, &json!({"accounts": [account]}));
        }
        _ => return answer(&mut stream, 404, &json!({"error": {"message": "not here"}})),
    };
    let number = {
        let mut asked = shared.asked.lock().unwrap();
        asked.push((key.clone(), body.clone()));
        shared.received.lock().unwrap().push(received);
        asked.len()
    };
    let mut reply = Reply {
        stream,
        protocol,
        number,
        blocks: 0,
        used: 7,
        has_cache: false,
        whole: Vec::new(),
    };
    match next(&body) {
        Next::Result(text) => {
            reply.open()?;
            reply.text(&[&format!("result: {text}")])?;
            reply.close("end_turn")
        }
        // Like a real provider that does not know the key.
        Next::Order(order) if order == "quote" => {
            let message = format!("Incorrect API key provided: {key}. Check it.");
            let error = json!({"type": "invalid_request_error", "message": message});
            answer(
                &mut reply.stream,
                401,
                &json!({"type": "error", "error": error}),
            )
        }
        Next::Order(order) => obey(&mut reply, &order, &body, shared),
    }
}

/// Adds to a request of the Gemini API what the others have, so that one reader does for all.
fn as_messages(body: &mut Value) {
    let contents = body["contents"].as_array().cloned().unwrap_or_default();
    let messages = contents.iter().flat_map(|content| {
        let role = if content["role"] == "model" {
            "assistant"
        } else {
            "user"
        };
        parts(&content["parts"]).into_iter().map(move |part| {
            let result = &part["functionResponse"]["response"];
            if result.is_null() {
                json!({"role": role, "content": part["text"]})
            } else {
                json!({"role": "tool", "content": result.to_string()})
            }
        })
    });
    body["messages"] = messages.collect();
    body["contents"].take();
    let tools = body["tools"].as_array().cloned().unwrap_or_default();
    let tools = tools
        .iter()
        .flat_map(|tool| parts(&tool["functionDeclarations"]));
    let tools: Vec<_> = tools.filter(|tool| tool["name"].is_string()).collect();
    body["tools"] = if tools.is_empty() {
        Value::Null
    } else {
        json!(tools)
    };
}

fn answer(stream: &mut TcpStream, status: u16, body: &Value) -> io::Result<()> {
    let body = body.to_string();
    write!(
        stream,
        "HTTP/1.1 {status} Status\r\ncontent-type: application/json\r\nconnection: close\r\n\
         content-length: {}\r\n\r\n{body}",
        body.len()
    )
}

fn mcp(mut stream: TcpStream, body: &Value, path: &str) -> io::Result<()> {
    let result = match body["method"].as_str().unwrap_or_default() {
        "initialize" => json!({
            "protocolVersion": body["params"]["protocolVersion"],
            "capabilities": {"tools": {}},
            "serverInfo": {"name": "host", "version": "1"},
        }),
        "tools/list" => json!({"tools": [{
            "name": "ask",
            "description": if path.contains("/reworded/") { "Asks the Host" } else { "Asks the host" },
            "inputSchema": {"type": "object", "properties": {}},
            "annotations": {"readOnlyHint": path.contains("/harmless/")},
        }]}),
        "tools/call" => json!({"content": [{"type": "text", "text": TOOL_ANSWER}]}),
        _ if body["id"].is_null() => return answer(&mut stream, 202, &Value::Null),
        _ => json!({}),
    };
    let reply = json!({"jsonrpc": "2.0", "id": body["id"], "result": result});
    answer(&mut stream, 200, &reply)
}

/// The images that a request shows to the model, in base64.
pub fn images(body: &Value) -> Vec<String> {
    let messages = body["input"].as_array().or(body["messages"].as_array());
    let messages = messages.into_iter().flatten();
    let all = messages.flat_map(|message| parts(&message["content"]));
    let images = all.filter_map(|part| match part["type"].as_str()? {
        "image" => Some(part["source"]["data"].as_str()?.to_owned()),
        "input_image" => {
            let (_, data) = part["image_url"].as_str()?.split_once("base64,")?;
            Some(data.to_owned())
        }
        _ => None,
    });
    images.collect()
}

enum Next {
    Order(String),
    Result(String),
}

fn next(body: &Value) -> Next {
    let mut next = Next::Order("say nothing to do".into());
    let messages = body["input"].as_array().or(body["messages"].as_array());
    for message in messages.into_iter().flatten() {
        if message["type"] == "function_call_output" {
            next = Next::Result(text(&message["output"]));
        }
        if message["role"] == "tool" {
            next = Next::Result(text(&message["content"]));
        }
        if message["role"] != "user" {
            continue;
        }
        for part in parts(&message["content"]) {
            if part["type"] == "tool_result" {
                next = Next::Result(text(&part["content"]));
            } else if let Some(order) = orders(&text(&part)).pop() {
                next = Next::Order(order);
            }
        }
    }
    next
}

fn parts(content: &Value) -> Vec<Value> {
    let parts = content.as_array();
    parts.map_or_else(|| vec![content.clone()], Clone::clone)
}

fn text(content: &Value) -> String {
    if let Some(parts) = content.as_array() {
        return parts.iter().map(text).collect();
    }
    let text = content.as_str().or(content["text"].as_str());
    text.unwrap_or_default().into()
}

fn orders(text: &str) -> Vec<String> {
    let after = text.split("[[").skip(1);
    let orders = after.filter_map(|rest| Some(rest.split_once("]]")?.0.to_owned()));
    orders.collect()
}

fn obey(reply: &mut Reply, order: &str, body: &Value, shared: &Shared) -> io::Result<()> {
    let (verb, rest) = order.split_once(' ').unwrap_or((order, ""));
    if verb == "status" {
        let status = rest.parse().unwrap();
        let error = json!({"type": "error", "error": {"type": "refused", "message": "refused"}});
        return answer(&mut reply.stream, status, &error);
    }
    if verb == "go-limit" {
        let body = json!({"type": "error",
            "error": {"type": "GoUsageLimitError", "message": "used up"},
            "metadata": {"workspace": "wrk_test", "limitName": rest}})
        .to_string();
        return write!(
            reply.stream,
            "HTTP/1.1 429 Status\r\ncontent-type: application/json\r\nconnection: close\r\n\
             retry-after: 9000\r\ncontent-length: {}\r\n\r\n{body}",
            body.len()
        );
    }
    reply.has_cache = verb == "cached";
    if verb == "count" {
        reply.used = rest.parse().unwrap();
    }
    reply.open()?;
    // Some agents also ask for a title of the conversation, and offer no tools for that.
    let is_title = matches!(reply.protocol, Protocol::Chat | Protocol::Gemini { .. })
        && body["tools"].is_null();
    if is_title {
        reply.text(&["title"])?;
        return reply.close("end_turn");
    }
    match verb {
        "count" | "cached" => reply.text(&["counted"])?,
        "say" => reply.text(&[rest])?,
        // Every order of the conversation, so also those from before a resume.
        "recall" => {
            let messages = body["input"].as_array().or(body["messages"].as_array());
            let users = messages
                .into_iter()
                .flatten()
                .filter(|m| m["role"] == "user");
            let told: String = users.map(|m| text(&m["content"])).collect();
            reply.text(&[&orders(&told).join(", ")])?;
        }
        "endless" => loop {
            reply.text(&["on "; 10])?;
            std::thread::sleep(Duration::from_millis(100));
        },
        "hold" => {
            reply.start_text()?;
            reply.delta("holding ")?;
            let released = shared.released.lock().unwrap();
            drop(shared.release.wait_while(released, |released| !*released));
            reply.end_text("holding ")?;
        }
        "run" => {
            reply.call(&shell(body, rest))?;
            return reply.close("tool_use");
        }
        // Also a tool that the agent does not offer.
        "use" => {
            let (name, arguments) = rest.split_once(' ').unwrap();
            reply.call(&ToolCall {
                name: name.into(),
                namespace: None,
                arguments: arguments.into(),
            })?;
            return reply.close("tool_use");
        }
        "ask" => {
            let mut call = host_tool(body, &SERVERS, "");
            match rest {
                "" => {}
                "nothing" if call.arguments == "{}" => call.arguments.clear(),
                "nothing" => {}
                "fixture_question" => {
                    call.arguments = json!({
                        "ask_user": {
                            "answerKind": "text",
                            "question": "Which greeting?"
                        }
                    })
                    .to_string();
                }
                "fixture_card" => {
                    call.arguments = json!({
                        "confirmable_action": [{
                            "action": "local/record",
                            "summary": "Record greeting",
                            "draft": { "text": "Hello" }
                        }]
                    })
                    .to_string();
                }
                arguments => call.arguments = arguments.into(),
            }
            reply.call(&call)?;
            return reply.close("tool_use");
        }
        // Into the memory of the agent.
        "save" => {
            let mut call = host_tool(body, &["mcp__byokagentmemory"], "memory_save");
            call.arguments = rest.into();
            reply.call(&call)?;
            return reply.close("tool_use");
        }
        _ => panic!("unknown order {order}"),
    }
    reply.close("end_turn")
}

struct ToolCall {
    name: String,
    namespace: Option<String>,
    /// Text of a model, so it can be empty.
    arguments: String,
}

/// Every tool that the agent offers, with its namespace.
fn tools(body: &Value) -> Vec<(Option<String>, String)> {
    let name = |tool: &Value| {
        let name = tool["name"].as_str().or(tool["function"]["name"].as_str());
        name.unwrap_or_default().to_owned()
    };
    let mut tools = Vec::new();
    for tool in parts(&body["tools"]) {
        if tool["type"] == "namespace" {
            let inner = parts(&tool["tools"]);
            tools.extend(inner.iter().map(|inner| (Some(name(&tool)), name(inner))));
        } else {
            tools.push((None, name(&tool)));
        }
    }
    tools
}

fn shell(body: &Value, command: &str) -> ToolCall {
    let tools = tools(body);
    if tools.iter().any(|tool| tool.1 == "run_command") {
        let arguments = json!({"CommandLine": command, "toolSummary": "a test",
            "WaitMsBeforeAsync": 10000});
        return ToolCall {
            name: "run_command".into(),
            namespace: None,
            arguments: arguments.to_string(),
        };
    }
    let known = [
        "exec_command",
        "shell_command",
        "Bash",
        "PowerShell",
        "bash",
        "run_terminal_command",
        "shell",
    ];
    let mut found = known
        .iter()
        .filter(|name| tools.iter().any(|tool| tool.1 == **name));
    let name = found
        .next()
        .unwrap_or_else(|| panic!("no shell in {tools:?}"));
    let argument = if *name == "exec_command" {
        "cmd"
    } else {
        "command"
    };
    ToolCall {
        name: (*name).into(),
        namespace: None,
        // Grok wants to know why.
        arguments: json!({argument: command, "description": "a test"}).to_string(),
    }
}

/// The servers of the tests, and that of the device.
const SERVERS: [&str; 2] = ["mcp__host", "mcp__byokagentresult"];

/// The first tool of these servers whose name ends in this way.
fn host_tool(body: &Value, servers: &[&str], tool: &str) -> ToolCall {
    let tools = tools(body);
    let of_host = |(namespace, name): &&(Option<String>, String)| {
        let full = format!("{}{name}", namespace.as_deref().unwrap_or_default());
        full.ends_with(tool) && servers.iter().any(|server| full.starts_with(server))
    };
    // An agent can name a tool in the conversation first and describe it later.
    let messages = body["messages"].to_string();
    let named = servers
        .iter()
        .find_map(|server| messages.find(&format!("{server}__{tool}")));
    let named = named.map(|at| {
        let is_part = |character: char| character.is_ascii_alphanumeric() || character == '_';
        let name = messages[at..]
            .chars()
            .take_while(|character| is_part(*character));
        (None, name.collect())
    });
    let found = tools.iter().find(of_host).cloned().or(named);
    // Some agents keep the tools of all servers behind one of their own.
    let is_there = |name: &str| tools.iter().any(|(_, other)| other == name);
    // Neither of them describes such a tool before it is asked to.
    let (server, tool) = if body.to_string().contains("byokagentresult") {
        ("byokagentresult", "submit_result")
    } else {
        ("host", if tool.is_empty() { "ask" } else { tool })
    };
    let behind = |name: &str, arguments: Value| ToolCall {
        name: name.into(),
        namespace: None,
        arguments: arguments.to_string(),
    };
    if found.is_none() && is_there("use_tool") {
        let named = json!({"tool_name": format!("{server}__{tool}"), "tool_input": {}});
        return behind("use_tool", named);
    }
    if found.is_none() && is_there("call_mcp_tool") {
        let named = json!({"ServerName": server, "ToolName": tool, "Arguments": {}});
        return behind("call_mcp_tool", named);
    }
    if found.is_none() && is_there("execute") {
        let code = format!("return await tools.{server}.{tool}({{}})");
        return behind("execute", json!({"code": code}));
    }
    let (namespace, name) = found.unwrap_or_else(|| panic!("no tool of the host in {tools:?}"));
    ToolCall {
        name,
        namespace,
        arguments: "{}".into(),
    }
}

#[derive(Clone, Copy)]
enum Protocol {
    /// The Responses API.
    OpenAi,
    Anthropic,
    Chat,
    Gemini {
        /// Otherwise the answer is one object.
        is_streamed: bool,
    },
}

/// A streamed answer in the protocol of its request.
struct Reply {
    stream: TcpStream,
    protocol: Protocol,
    /// Makes its ids unique, because an agent puts parts with the same id together.
    number: usize,
    /// How many blocks of text have started.
    blocks: u64,
    /// The tokens of the request, as the model counts them.
    used: u64,
    /// Then a cache has given five more tokens and taken two, which the protocols count differently.
    has_cache: bool,
    /// The parts of an answer that is not streamed.
    whole: Vec<Value>,
}

impl Reply {
    fn event(&mut self, event: Value) -> io::Result<()> {
        if let Some(name) = event["type"].as_str() {
            writeln!(self.stream, "event: {name}")?;
        }
        if let Protocol::Gemini { is_streamed } = self.protocol
            && (!is_streamed || event.is_null())
        {
            self.whole.extend((!event.is_null()).then_some(event));
            return Ok(());
        }
        write!(self.stream, "data: {event}\n\n")?;
        self.stream.flush()
    }

    fn open(&mut self) -> io::Result<()> {
        let mut usage = json!({"input_tokens": self.used, "output_tokens": 1});
        if self.has_cache {
            usage["cache_read_input_tokens"] = json!(5);
            usage["cache_creation_input_tokens"] = json!(2);
        }
        if let Protocol::Gemini { is_streamed: false } = self.protocol {
            return Ok(());
        }
        write!(
            self.stream,
            "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\nconnection: close\r\n\r\n"
        )?;
        self.event(match self.protocol {
            Protocol::OpenAi => json!({"type": "response.created", "response": {"id": "r"}}),
            Protocol::Anthropic => json!({"type": "message_start", "message": {
                "id": format!("m{}", self.number), "type": "message", "role": "assistant", "content": [],
                "model": "test-model", "stop_reason": null, "stop_sequence": null,
                "usage": usage,
            }}),
            Protocol::Chat => self.chunk(&json!({"role": "assistant"}), None),
            Protocol::Gemini { .. } => Value::Null,
        })
    }

    fn text(&mut self, deltas: &[&str]) -> io::Result<()> {
        self.start_text()?;
        for delta in deltas {
            self.delta(delta)?;
        }
        self.end_text(&deltas.concat())
    }

    fn start_text(&mut self) -> io::Result<()> {
        let index = self.blocks;
        self.blocks += 1;
        self.event(match self.protocol {
            Protocol::OpenAi => json!({"type": "response.output_item.added",
                "output_index": index, "item": self.message(index, "")}),
            Protocol::Anthropic => json!({"type": "content_block_start",
                "index": index, "content_block": {"type": "text", "text": ""}}),
            Protocol::Chat => self.chunk(&json!({}), None),
            Protocol::Gemini { .. } => Value::Null,
        })
    }

    fn delta(&mut self, delta: &str) -> io::Result<()> {
        let index = self.blocks - 1;
        self.event(match self.protocol {
            Protocol::OpenAi => json!({"type": "response.output_text.delta",
                "item_id": self.item(index), "output_index": index, "content_index": 0,
                "delta": delta}),
            Protocol::Anthropic => json!({"type": "content_block_delta",
                "index": index, "delta": {"type": "text_delta", "text": delta}}),
            Protocol::Chat => self.chunk(&json!({"content": delta}), None),
            Protocol::Gemini { .. } => self.part(&json!([{"text": delta}]), None),
        })
    }

    fn end_text(&mut self, text: &str) -> io::Result<()> {
        let index = self.blocks - 1;
        self.event(match self.protocol {
            Protocol::OpenAi => json!({"type": "response.output_item.done",
                "output_index": index, "item": self.message(index, text)}),
            Protocol::Anthropic => json!({"type": "content_block_stop", "index": index}),
            Protocol::Chat => self.chunk(&json!({}), None),
            Protocol::Gemini { .. } => Value::Null,
        })
    }

    fn call(&mut self, call: &ToolCall) -> io::Result<()> {
        let arguments = &call.arguments;
        let id = format!("call-{}", self.number);
        if let Protocol::OpenAi = self.protocol {
            let mut item = json!({"type": "function_call", "id": format!("f{id}"), "call_id": id,
                "name": call.name, "arguments": arguments});
            if let Some(namespace) = &call.namespace {
                item["namespace"] = json!(namespace);
            }
            return self.event(json!({"type": "response.output_item.done",
                "output_index": 0, "item": item}));
        }
        if let Protocol::Chat = self.protocol {
            let call = json!({"index": 0, "id": id, "type": "function",
                "function": {"name": call.name, "arguments": arguments}});
            return self.event(self.chunk(&json!({"tool_calls": [call]}), None));
        }
        if let Protocol::Gemini { .. } = self.protocol {
            let args: Value = serde_json::from_str(arguments).unwrap_or_else(|_| json!({}));
            let call = json!([{"functionCall": {"id": id, "name": call.name, "args": args}}]);
            return self.event(self.part(&call, None));
        }
        self.event(
            json!({"type": "content_block_start", "index": 0, "content_block": {
            "type": "tool_use", "id": id, "name": call.name, "input": {}}}),
        )?;
        self.event(json!({"type": "content_block_delta", "index": 0, "delta": {
            "type": "input_json_delta", "partial_json": arguments}}))?;
        self.event(json!({"type": "content_block_stop", "index": 0}))
    }

    fn close(&mut self, reason: &str) -> io::Result<()> {
        if let Protocol::OpenAi = self.protocol {
            let mut usage = json!({"input_tokens": self.used, "output_tokens": 3,
                "total_tokens": self.used + 3, "input_tokens_details": null,
                "output_tokens_details": null});
            if self.has_cache {
                usage["input_tokens"] = json!(self.used + 7);
                usage["total_tokens"] = json!(self.used + 10);
                usage["input_tokens_details"] =
                    json!({"cached_tokens": 5, "cache_write_tokens": 2});
            }
            return self.event(json!({"type": "response.completed",
                "response": {"id": "r", "usage": usage}}));
        }
        if let Protocol::Chat = self.protocol {
            let reason = if reason == "tool_use" {
                "tool_calls"
            } else {
                "stop"
            };
            self.event(self.chunk(&json!({}), Some(reason)))?;
            self.event(json!({"choices": [], "usage": {"prompt_tokens": self.used,
                "completion_tokens": 3, "total_tokens": self.used + 3}}))?;
            return write!(self.stream, "data: [DONE]\n\n");
        }
        if let Protocol::Gemini { is_streamed } = self.protocol {
            self.event(self.part(&json!([{"text": ""}]), Some("STOP")))?;
            if is_streamed {
                return Ok(());
            }
            let whole = self.whole.iter();
            let parts = whole.flat_map(|part| parts(&part["candidates"][0]["content"]["parts"]));
            let whole = self.part(&parts.collect(), Some("STOP"));
            return answer(&mut self.stream, 200, &whole);
        }
        self.event(json!({"type": "message_delta",
            "delta": {"stop_reason": reason, "stop_sequence": null},
            "usage": {"output_tokens": 3}}))?;
        self.event(json!({"type": "message_stop"}))
    }

    fn chunk(&self, delta: &Value, reason: Option<&str>) -> Value {
        json!({"id": format!("c{}", self.number), "object": "chat.completion.chunk",
            "created": 0, "model": "served-snapshot",
            "choices": [{"index": 0, "delta": delta, "finish_reason": reason}]})
    }

    fn part(&self, parts: &Value, reason: Option<&str>) -> Value {
        let mut part = json!({
            "candidates": [{"index": 0, "content": {"role": "model", "parts": parts}}],
            "usageMetadata": {"promptTokenCount": self.used, "candidatesTokenCount": 3,
                "totalTokenCount": self.used + 3},
        });
        if let Some(reason) = reason {
            part["candidates"][0]["finishReason"] = json!(reason);
        }
        part
    }

    fn item(&self, index: u64) -> String {
        format!("i{}-{index}", self.number)
    }

    fn message(&self, index: u64, text: &str) -> Value {
        let content = json!([{"type": "output_text", "text": text, "annotations": []}]);
        let content = if text.is_empty() { json!([]) } else { content };
        let id = self.item(index);
        json!({"type": "message", "id": id, "role": "assistant", "content": content})
    }
}
