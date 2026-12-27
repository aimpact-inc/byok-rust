//! Speaks the host profile of pi-runtime without a model, so that the driver has tests on every
//! platform. The first word of a prompt says what happens.

use crate::stage::{HEARD, INSTRUCTIONS};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;

const ASK: &str = "mcp__host__ask";
const LOOK: &str = "mcp__host__look";

pub fn run(args: impl Iterator<Item = std::ffi::OsString>) -> ExitCode {
    let args: Vec<_> = args.collect();
    if args.first().is_some_and(|mode| mode == "prepare") {
        return run_prepare(&args);
    }
    let file = args.iter().position(|arg| arg == "--host-config").unwrap() + 1;
    let config: Value = serde_json::from_slice(&fs::read(&args[file]).unwrap()).unwrap();
    let mut key = String::new();
    if args.iter().any(|arg| arg == "--rpc-startup-credential") {
        say(&json!({"type": "startup_credential_request"}));
        let mut length = [0; 4];
        io::stdin().read_exact(&mut length).unwrap();
        let length = u32::from_be_bytes(length).into();
        let read = io::stdin().take(length).read_to_string(&mut key);
        assert_eq!(read.unwrap() as u64, length);
    }
    let mut search_keys = serde_json::Map::new();
    if args
        .iter()
        .any(|arg| arg == "--rpc-startup-search-credential")
    {
        say(&json!({"type": "startup_search_credential_request"}));
        let mut length = [0; 4];
        io::stdin().read_exact(&mut length).unwrap();
        let length = u32::from_be_bytes(length).into();
        let mut raw = String::new();
        let read = io::stdin().take(length).read_to_string(&mut raw);
        assert_eq!(read.unwrap() as u64, length);
        if let Value::Object(map) = serde_json::from_str::<Value>(&raw).unwrap() {
            search_keys = map;
        }
    }
    let contract = if config["model"] == "next contract" {
        2
    } else {
        1
    };
    say(
        &json!({"type": "ready", "protocol": "rpi", "profile": "host", "version": 1,
        "contractVersion": contract,
        "sessionId": config["sessionId"], "limits": {"frameBytes": 4 * 1024 * 1024},
        "externalTools": {"maxTimeoutMs": 1000},
        "supportedCommands": ["get_state", "prompt", "discard_turn", "configure_external_tools",
            "external_tool_response", "queue_message", "abort", "stop"]}),
    );
    let directory = PathBuf::from(config["sessionDir"].as_str().unwrap());
    let left = directory.join("left.json");
    let is_subagent = config["sessionDir"]
        .as_str()
        .is_some_and(|path| path.contains("subagents"));
    let has_key = args.iter().any(|arg| arg == "--rpc-startup-credential");
    let has_search_keys = args
        .iter()
        .any(|arg| arg == "--rpc-startup-search-credential");
    let mut pi = Pi {
        config: config.clone(),
        has_key,
        has_search_keys,
        key,
        search_keys,
        active_tools: Vec::new(),
        configured_tools: json!([]),
        seeded_history: Vec::new(),
        pending: fs::read(&left).map_or(json!([]), |left| serde_json::from_slice(&left).unwrap()),
        turn: left.exists().then(|| "old".to_owned()),
        left,
        prompt: String::new(),
        raw_prompt: String::new(),
        expected_digest: None,
        turns: 0,
        open: 0,
        pending_tools: BTreeMap::new(),
        pending_order: Vec::new(),
        structured_results: false,
        post_tool_text: None,
        queued_steer: None,
        results: BTreeMap::new(),
        first: None,
    };
    let is_probe = config["model"] == "probe";
    let mut heard = if is_subagent || is_probe {
        None
    } else {
        let stage = crate::stage();
        pi.first = Some(directory.join("first.txt"));
        Some(
            File::options()
                .create(true)
                .append(true)
                .open(stage.path(HEARD))
                .unwrap(),
        )
    };
    for line in io::stdin().lock().lines() {
        let line = line.unwrap();
        if let Some(heard) = &mut heard {
            writeln!(heard, "{line}").unwrap();
        }
        pi.hear(&serde_json::from_str(&line).unwrap());
    }
    ExitCode::SUCCESS
}

fn run_prepare(args: &[std::ffi::OsString]) -> ExitCode {
    assert!(
        !args.iter().any(
            |arg| arg == "--rpc-startup-credential" || arg == "--rpc-startup-search-credential"
        )
    );
    let file = args.iter().position(|arg| arg == "--host-config").unwrap() + 1;
    let config: Value = serde_json::from_slice(&fs::read(&args[file]).unwrap()).unwrap();
    let mut line = String::new();
    io::stdin().lock().read_line(&mut line).unwrap();
    let msg: Value = serde_json::from_str(&line).unwrap();
    let tools = msg.get("tools").cloned().unwrap_or_else(|| json!([]));
    let history = msg.get("history").cloned().unwrap_or_else(|| json!([]));
    let message = msg["message"].as_str().unwrap_or_default();
    let body = synthetic_prepare_body(&config, &tools, &history, message);
    say(&json!({
        "type": "prepared_request",
        "protocol": "rpi",
        "version": 1,
        "contractVersion": 1,
        "bodySha256": sha256_hex(&body),
        "bodyBytes": body.len() as u64,
    }));
    ExitCode::SUCCESS
}

fn sha256_hex(bytes: &[u8]) -> String {
    use sha2::{Digest as _, Sha256};
    let mut out = String::with_capacity(64);
    for byte in Sha256::digest(bytes) {
        out.push_str(&format!("{byte:02x}"));
    }
    out
}

fn synthetic_prepare_body(
    config: &Value,
    tools: &Value,
    history: &Value,
    message: &str,
) -> Vec<u8> {
    json!({
        "model": config["model"],
        "systemPrompt": config["systemPrompt"],
        "tools": tools,
        "history": history,
        "message": message,
    })
    .to_string()
    .into_bytes()
}

fn say(frame: &Value) {
    let mut stdout = io::stdout().lock();
    writeln!(stdout, "{frame}").unwrap();
    stdout.flush().unwrap();
}

struct Pi {
    config: Value,
    has_key: bool,
    has_search_keys: bool,
    key: String,
    search_keys: serde_json::Map<String, Value>,
    active_tools: Vec<String>,
    configured_tools: Value,
    seeded_history: Vec<Value>,
    /// The calls without a result, as in the file that an earlier process left.
    pending: Value,
    left: PathBuf,
    turn: Option<String>,
    prompt: String,
    raw_prompt: String,
    expected_digest: Option<String>,
    turns: usize,
    /// How many calls run.
    open: usize,
    /// Pending external tool calls by `requestId` -> `(toolCallId, toolName)`.
    pending_tools: BTreeMap<String, (String, String)>,
    /// Request ids in dispatch order so batch results stay ordered.
    pending_order: Vec<String>,
    /// When true, emit JSON array of `{"text", "isError"}` on batch completion.
    structured_results: bool,
    /// Optional fixed text to emit after the last tool call completes (instead of tool results).
    post_tool_text: Option<String>,
    queued_steer: Option<String>,
    results: BTreeMap<String, (String, bool)>,
    /// Keeps the first message of the session, as pi does. `None` for one that no test asks about.
    first: Option<PathBuf>,
}

impl Pi {
    fn hear(&mut self, frame: &Value) {
        let kind = frame["type"].as_str().unwrap();
        let data = match kind {
            "get_state" => json!({"turnId": self.turn, "pendingOperations": self.pending}),
            "configure_external_tools" => {
                self.configured_tools = frame["tools"].clone();
                let tools = frame["tools"].as_array().unwrap().iter();
                let mut names: Vec<_> = tools
                    .map(|tool| tool["name"].as_str().unwrap().to_owned())
                    .collect();
                names.sort_unstable();
                self.active_tools = names.clone();
                json!({"activeTools": names})
            }
            "seed_history" => {
                assert!(self.turns == 0 && self.seeded_history.is_empty());
                let messages = frame["messages"].as_array().unwrap().clone();
                let count = messages.len();
                self.seeded_history = messages;
                json!({"seeded": count})
            }
            "prompt" => {
                self.turns += 1;
                self.turn = Some(format!("turn-{}", self.turns));
                let prompt = frame["message"].as_str().unwrap();
                self.raw_prompt = prompt.to_owned();
                if let Some(first) = &self.first {
                    if !first.exists() {
                        fs::write(first, prompt).unwrap();
                    }
                    // What the model reads in every turn, however long the session is.
                    let first = fs::read_to_string(first).unwrap();
                    let told = json!([self.config["systemPrompt"], first]).to_string();
                    crate::stage::note(&crate::stage(), INSTRUCTIONS, &told);
                }
                self.expected_digest = frame["expectedRequestBodySha256"]
                    .as_str()
                    .map(str::to_owned);
                // An order in a longer text looks as it does for the model of the tests.
                let order = prompt.rsplit_once("[[").map(|(_, rest)| rest);
                let order = order.and_then(|rest| Some(rest.split_once("]]")?.0));
                self.prompt = order.unwrap_or(prompt).into();
                json!({"turnId": self.turn})
            }
            "discard_turn" => {
                let discarded = self.turn.take();
                let ops = std::mem::replace(&mut self.pending, json!([]));
                let _ = fs::remove_file(&self.left);
                json!({"discarded": discarded.is_some(), "turnId": discarded,
                    "discardedOperations": ops})
            }
            "queue_message" if self.prompt.starts_with("handoff_bash ") => {
                self.queued_steer = Some(frame["message"].as_str().unwrap().into());
                json!({"accepted": true, "entryId": "handoff-steer"})
            }
            "external_tool_response" => json!({"accepted": true}),
            "abort" => json!({}),
            _ => panic!("{kind}"),
        };
        say(&json!({"type": "response", "id": frame["id"], "success": true, "data": data}));
        match kind {
            "prompt" => self.begin(),
            "queue_message" if self.queued_steer.is_some() => self.write("steer queued"),
            "external_tool_response" => {
                let request_id = frame["requestId"].as_str().unwrap().to_owned();
                let (is_error, wire_result, text) = if let Some(error) = frame["error"].as_str() {
                    (
                        true,
                        json!({"content": [{"type": "text", "text": error}], "details": null}),
                        error.to_owned(),
                    )
                } else {
                    let raw = frame["result"].clone();
                    let is_error = raw["isError"] == true;
                    let text = raw["content"][0]["text"]
                        .as_str()
                        .unwrap_or_default()
                        .to_owned();
                    let details = if is_error {
                        Value::Null
                    } else {
                        json!({"externalToolResult": raw})
                    };
                    (
                        is_error,
                        json!({"content": raw["content"], "details": details}),
                        text,
                    )
                };
                if let Some((call_id, tool_name)) = self.pending_tools.remove(&request_id) {
                    say(&json!({
                        "type": "tool_execution_end",
                        "turnId": self.turn,
                        "toolCallId": call_id,
                        "toolName": tool_name,
                        "isError": is_error,
                        "result": wire_result,
                    }));
                }
                if self.prompt.starts_with("handoff_bash ") {
                    say(&json!({"type":"external_tool_request_closed", "requestId":request_id}));
                    self.open -= 1;
                    self.pending = json!([]);
                    if let Some(steer) = self.queued_steer.take() {
                        // A crash can happen after the tool result is durable but before settlement.
                        fs::write(&self.left, self.pending.to_string()).unwrap();
                        say(&json!({"type":"message_end", "turnId":self.turn,
                            "message":{"role":"user", "content":steer}}));
                        self.write("steering took effect");
                    } else {
                        let _ = fs::remove_file(&self.left);
                        self.write(&text);
                        self.settle("completed", None);
                    }
                    return;
                }
                self.results.insert(request_id, (text, is_error));
                self.open -= 1;
                if self.open == 0 {
                    let order = std::mem::take(&mut self.pending_order);
                    let mut map = std::mem::take(&mut self.results);
                    if let Some(post) = self.post_tool_text.take() {
                        if !post.is_empty() {
                            self.write(&post);
                        }
                    } else if self.structured_results {
                        self.structured_results = false;
                        let entries: Vec<Value> = order
                            .into_iter()
                            .filter_map(|id| map.remove(&id))
                            .map(|(text, is_error)| json!({"text": text, "isError": is_error}))
                            .collect();
                        self.write(&Value::Array(entries).to_string());
                    } else {
                        let texts: Vec<String> = order
                            .into_iter()
                            .filter_map(|id| map.remove(&id))
                            .map(|(text, _)| text)
                            .collect();
                        self.write(&texts.join(","));
                    }
                    self.settle("completed", None);
                }
            }
            "abort" if self.prompt == "hang" => {}
            "abort" => {
                if self.prompt.starts_with("handoff_bash ") && self.pending == json!([]) {
                    let _ = fs::remove_file(&self.left);
                }
                if self.prompt == "late" {
                    request("late", ASK, &json!({}));
                    // Enough for a call that should not run.
                    std::thread::sleep(Duration::from_millis(500));
                }
                self.settle("aborted", None);
            }
            _ => {}
        }
    }

    fn begin(&mut self) {
        let user = json!({"role": "user", "content": self.prompt});
        say(&json!({"type": "message_end", "turnId": self.turn, "message": user}));
        if let Some(expected) = self.expected_digest.take() {
            let body = synthetic_prepare_body(
                &self.config,
                &self.configured_tools,
                &Value::Array(self.seeded_history.clone()),
                &self.raw_prompt,
            );
            let actual = sha256_hex(&body);
            if actual != expected {
                self.settle_with_failure(
                    "failed",
                    Some("request body SHA-256 mismatch"),
                    Some(&json!({"kind": "request_digest_mismatch"})),
                );
                return;
            }
        }
        let prompt = self.prompt.clone();
        let (verb, rest) = prompt.split_once(' ').unwrap_or((&prompt, ""));
        match verb {
            "rate_limits" => {
                let limits: Value = serde_json::from_str(rest).unwrap();
                say(&json!({
                    "type": "request_usage",
                    "turnId": self.turn,
                    "usage": {"input": 10, "output": 2},
                    "rateLimits": limits,
                }));
                self.write("ok");
                self.settle("completed", None);
            }
            "say" => {
                self.write(&rest.replace("(key)", &self.key));
                self.settle("completed", None);
            }
            "empty" => {
                self.settle("completed", None);
            }
            "inspect" => {
                let info = json!({
                    "sessionId": self.config["sessionId"],
                    "maxTurns": self.config["maxTurns"],
                    "search": self.config["search"],
                    "hasSearch": !matches!(self.config["search"], Value::Null | Value::Bool(false)),
                    "hasSkills": self.config["skills"].as_array().is_some_and(|s| !s.is_empty()),
                    "systemPrompt": self.config["systemPrompt"],
                    "activeTools": self.active_tools,
                    "seededHistory": self.seeded_history,
                    "hasKey": self.has_key && !self.key.is_empty(),
                    "hasSearchKeys": self.has_search_keys || !self.search_keys.is_empty(),
                });
                self.write(&info.to_string());
                self.settle("completed", None);
            }
            "ask" => {
                self.open = 1;
                self.dispatch("0", ASK, &json!({"text": rest.replace("(key)", &self.key)}));
            }
            "use" => {
                let (tool, arguments) = rest.split_once(' ').unwrap();
                self.open = 1;
                self.dispatch("0", tool, &serde_json::from_str(arguments).unwrap());
            }
            "use_many" => {
                let calls: Vec<Value> = serde_json::from_str(rest).unwrap();
                self.structured_results = true;
                self.open = calls.len();
                for (idx, call) in calls.into_iter().enumerate() {
                    let tool = call["tool"].as_str().unwrap().to_owned();
                    let args = call["args"].clone();
                    self.dispatch(&idx.to_string(), &tool, &args);
                }
            }
            "after_tool" => {
                let spec: Value = serde_json::from_str(rest).unwrap();
                if let Some(pre) = spec["pre"].as_str()
                    && !pre.is_empty()
                {
                    self.write(pre);
                }
                self.post_tool_text = Some(spec["post"].as_str().unwrap_or_default().to_owned());
                self.open = 1;
                self.dispatch("0", spec["tool"].as_str().unwrap(), &spec["args"]);
            }
            "usage_work" => {
                let spec: Value = serde_json::from_str(rest).unwrap();
                for step in spec["steps"].as_array().into_iter().flatten() {
                    say(&json!({
                        "type": "request_usage",
                        "turnId": self.turn,
                        "usage": step,
                    }));
                }
                if !spec["turnUsage"].is_null() {
                    say(&json!({
                        "type": "turn_usage",
                        "turnId": self.turn,
                        "usage": spec["turnUsage"],
                    }));
                }
                if let Some(ms) = spec["sleepMs"].as_u64() {
                    std::thread::sleep(Duration::from_millis(ms));
                }
                if spec["hang"] == true {
                    self.write("hanging");
                } else if let Some(failure) = spec.get("failure").filter(|v| !v.is_null()) {
                    let err = spec["error"]
                        .as_str()
                        .unwrap_or("failed")
                        .replace("(key)", &self.key);
                    self.settle_with_failure("failed", Some(&err), Some(failure));
                } else if let Some(calls) = spec["calls"].as_array() {
                    self.structured_results = true;
                    self.open = calls.len();
                    for (idx, call) in calls.iter().enumerate() {
                        let tool = call["tool"].as_str().unwrap().to_owned();
                        self.dispatch(&idx.to_string(), &tool, &call["args"]);
                    }
                } else {
                    if let Some(reply) = spec["reply"].as_str() {
                        self.write(reply);
                    }
                    self.settle("completed", None);
                }
            }
            "barrier" => {
                let spec: Value = serde_json::from_str(rest).unwrap();
                let addr = spec["addr"].as_str().unwrap();
                let id = spec["id"].as_str().unwrap_or("id");
                let mut stream = TcpStream::connect(addr).unwrap();
                writeln!(stream, "{id}").unwrap();
                stream.flush().unwrap();
                let mut reader = BufReader::new(stream);
                let mut reply = String::new();
                let _ = reader.read_line(&mut reply);
                self.write(reply.trim());
                self.settle("completed", None);
            }
            "fail_as" => {
                let spec: Value = serde_json::from_str(rest).unwrap();
                let error = spec["error"]
                    .as_str()
                    .unwrap_or("failed")
                    .replace("(key)", &self.key);
                self.settle_with_failure("failed", Some(&error), spec.get("failure"));
            }
            "long_text" => {
                let spec: Value = serde_json::from_str(rest).unwrap();
                let lines = spec["lines"].as_u64().unwrap_or(2100);
                let secret = spec["secret"] == true;
                let mut out = String::new();
                for n in 1..=lines {
                    if secret {
                        out.push_str(&format!("row {n} token={}\n", self.key));
                    } else {
                        out.push_str(&format!("row {n} payload\n"));
                    }
                }
                self.write(&out);
                self.settle("completed", None);
            }
            "exit_now" => {
                std::process::exit(1);
            }
            "freeze" => {
                if !rest.is_empty() {
                    crate::stage().appear(rest.trim());
                }
                self.write("frozen");
                // Ignore stdin EOF completely so only `OwnedTree::end()` can terminate this process.
                std::thread::sleep(Duration::from_secs(600));
            }
            "handoff_bash" => {
                let args = serde_json::from_str(rest).unwrap();
                self.pending =
                    json!([{"operationId":"handoff-bash", "toolName":"bash", "dispatched":true}]);
                fs::write(&self.left, self.pending.to_string()).unwrap();
                self.open = 1;
                self.dispatch("0", "bash", &args);
            }
            "appear_and_bash" => {
                let spec: Value = serde_json::from_str(rest).unwrap();
                let actor = spec["actor"].as_str().unwrap();
                crate::stage().appear(actor);
                self.open = 1;
                self.dispatch("0", "bash", &json!({"command": spec["command"]}));
            }
            "bash_then_exit" => {
                let spec: Value = serde_json::from_str(rest).unwrap();
                let wait_actor = spec["waitActor"].as_str().unwrap().to_owned();
                self.open = 1;
                self.dispatch("0", "bash", &json!({"command": spec["command"]}));
                // Wait until the bash child has started, then exit `fake_pi` immediately so
                // `subagent` teardown hits `tree_ended == Ok` while `sub_tools` is still active.
                let stage = crate::stage();
                stage.until("bash actor started before subagent exit", || {
                    stage.is_up(&wait_actor)
                });
                std::process::exit(0);
            }
            "look" => {
                self.open = rest.parse().unwrap();
                for call in 0..self.open {
                    self.dispatch(&call.to_string(), LOOK, &json!({}));
                }
            }
            "quote" => {
                let reason = format!("the provider does not know {}", self.key);
                self.settle("failed", Some(&reason));
            }
            "quote_search" => {
                let value = &self.search_keys[rest];
                let secret = value
                    .as_str()
                    .or_else(|| value.as_array().and_then(|list| list[0].as_str()))
                    .unwrap_or_default();
                let reason = format!("search failed with {secret}");
                self.settle("failed", Some(&reason));
            }
            // One call was handed over and one was not.
            "die" => {
                let call = |id: &str, dispatched: bool| {
                    json!({"operationId": id, "toolName": ASK, "argumentsSha256": "",
                        "dispatched": dispatched})
                };
                let calls = json!([call("first", true), call("second", false)]);
                fs::write(&self.left, calls.to_string()).unwrap();
                std::process::exit(1);
            }
            "die_subagent" => {
                let call = json!([{
                    "operationId": "sub-1",
                    "toolName": "subagent",
                    "argumentsSha256": "",
                    "dispatched": true
                }]);
                fs::write(&self.left, call.to_string()).unwrap();
                std::process::exit(1);
            }
            "hang" | "late" | "endless" => self.write("on"),
            _ => panic!("{prompt}"),
        }
    }

    fn dispatch(&mut self, id: &str, tool: &str, arguments: &Value) {
        let call_id = format!("call-{}-{id}", self.turns);
        say(&json!({
            "type": "tool_execution_start",
            "turnId": self.turn,
            "toolCallId": call_id,
            "toolName": tool,
            "args": arguments,
        }));
        self.pending_order.push(id.to_owned());
        self.pending_tools
            .insert(id.to_owned(), (call_id, tool.to_owned()));
        request(id, tool, arguments);
    }

    fn write(&self, text: &str) {
        say(
            &json!({"type": "message_update", "eventType": "text_delta", "delta": text,
            "turnId": self.turn}),
        );
    }

    fn settle(&mut self, outcome: &str, error: Option<&str>) {
        self.settle_with_failure(outcome, error, None);
    }

    fn settle_with_failure(&mut self, outcome: &str, error: Option<&str>, failure: Option<&Value>) {
        let turn = if self.pending == json!([]) {
            self.turn.take()
        } else {
            self.turn.clone()
        };
        let mut frame = json!({"type": "agent_settled", "turnId": turn, "outcome": outcome,
            "error": error, "pendingOperations": self.pending});
        if let Some(failure) = failure {
            frame["failure"] = failure.clone();
        }
        say(&frame);
    }
}

fn request(id: &str, tool: &str, arguments: &Value) {
    say(
        &json!({"type": "external_tool_request", "requestId": id, "toolName": tool,
        "arguments": arguments}),
    );
}
