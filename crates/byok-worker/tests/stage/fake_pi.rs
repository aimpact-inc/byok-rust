//! Speaks the host profile of pi-runtime without a model, so that the driver has tests on every
//! platform. The first word of a prompt says what happens.

use crate::stage::{HEARD, INSTRUCTIONS};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{self, BufRead, Read, Write};
use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;

const ASK: &str = "mcp__host__ask";
const LOOK: &str = "mcp__host__look";

pub fn run(args: impl Iterator<Item = std::ffi::OsString>) -> ExitCode {
    let args: Vec<_> = args.collect();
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
    let mut pi = Pi {
        key,
        search_keys,
        pending: fs::read(&left).map_or(json!([]), |left| serde_json::from_slice(&left).unwrap()),
        turn: left.exists().then(|| "old".to_owned()),
        left,
        prompt: String::new(),
        turns: 0,
        open: 0,
        pending_tools: BTreeMap::new(),
        results: Vec::new(),
    };
    let stage = crate::stage();
    crate::stage::note(&stage, INSTRUCTIONS, &config["systemPrompt"].to_string());
    let mut heard = File::options()
        .create(true)
        .append(true)
        .open(stage.path(HEARD))
        .unwrap();
    for line in io::stdin().lock().lines() {
        let line = line.unwrap();
        writeln!(heard, "{line}").unwrap();
        pi.hear(&serde_json::from_str(&line).unwrap());
    }
    ExitCode::SUCCESS
}

fn say(frame: &Value) {
    let mut stdout = io::stdout().lock();
    writeln!(stdout, "{frame}").unwrap();
    stdout.flush().unwrap();
}

struct Pi {
    key: String,
    search_keys: serde_json::Map<String, Value>,
    /// The calls without a result, as in the file that an earlier process left.
    pending: Value,
    left: PathBuf,
    turn: Option<String>,
    prompt: String,
    turns: usize,
    /// How many calls run.
    open: usize,
    /// Pending external tool calls by `requestId` -> `(toolCallId, toolName)`.
    pending_tools: BTreeMap<String, (String, String)>,
    results: Vec<String>,
}

impl Pi {
    fn hear(&mut self, frame: &Value) {
        let kind = frame["type"].as_str().unwrap();
        let data = match kind {
            "get_state" => json!({"turnId": self.turn, "pendingOperations": self.pending}),
            "configure_external_tools" => {
                let tools = frame["tools"].as_array().unwrap().iter();
                let mut names: Vec<_> = tools.map(|tool| tool["name"].as_str().unwrap()).collect();
                names.sort_unstable();
                json!({"activeTools": names})
            }
            "prompt" => {
                self.turns += 1;
                self.turn = Some(format!("turn-{}", self.turns));
                let prompt = frame["message"].as_str().unwrap();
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
            "external_tool_response" => json!({"accepted": true}),
            "abort" => json!({}),
            _ => panic!("{kind}"),
        };
        say(&json!({"type": "response", "id": frame["id"], "success": true, "data": data}));
        match kind {
            "prompt" => self.begin(),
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
                self.results.push(text);
                self.open -= 1;
                if self.open == 0 {
                    let text = std::mem::take(&mut self.results).join(",");
                    self.write(&text);
                    self.settle("completed", None);
                }
            }
            "abort" if self.prompt == "hang" => {}
            "abort" => {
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
        let prompt = self.prompt.clone();
        let (verb, rest) = prompt.split_once(' ').unwrap_or((&prompt, ""));
        match verb {
            "say" => {
                self.write(rest);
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
        let turn = if self.pending == json!([]) {
            self.turn.take()
        } else {
            self.turn.clone()
        };
        say(
            &json!({"type": "agent_settled", "turnId": turn, "outcome": outcome,
            "error": error, "pendingOperations": self.pending}),
        );
    }
}

fn request(id: &str, tool: &str, arguments: &Value) {
    say(
        &json!({"type": "external_tool_request", "requestId": id, "toolName": tool,
        "arguments": arguments}),
    );
}
