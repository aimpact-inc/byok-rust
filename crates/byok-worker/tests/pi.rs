//! The real program of pi-runtime, with a key that is worth nothing, and a model and an MCP server on
//! the loopback interface.
//!
//! `BYOK_TEST_PI` is the absolute path of the program:
//!
//! ```text
//! cargo test --package byok-worker --test pi -- --ignored --test-threads=1
//! ```
//!
//! One at a time, because on Linux one device cannot always tell whose tree an orphan is from.
//!
//! The tests of [`with_a_fake`] need no program.

#![allow(clippy::unwrap_used)]

mod gateway_stage;
mod stage;
mod tool_stage;

use async_trait::async_trait;
use byok_device::gateway::{Gateway, Limits};
use byok_device::worker::{WorkerRuntime, Workers};
use byok_runtime::testing::{Prompts, check_runtime};
use byok_runtime::{
    CacheRetention, ControlError, DiscoveredModel, Event, Evidence, FailureClass, FileRoot, Launch,
    McpServer, OpenError, Protocol, Provider, ProviderAccess, ProviderKey, Runtime, SearchKeys,
    SearchRoute, SearchToolBackend, SearchToolProvider, SearchToolTarget, Session, SessionRef,
    Skill, ToolCall, ToolGate, ToolText, TurnEnd, Unavailable, UnavailableCause, UserInput,
    Verdict, WebSearch, open, probe,
};
use gateway_stage::{ANSWER, Ask, OneGrant, REFUSAL};
use serde_json::{Value, json};
use stage::model::{Model, images, provider};
use stage::{LONG, Stage};
use std::fs::{self, File};
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Barrier};
use std::time::Duration;
use tempfile::TempDir;
use tokio::sync::mpsc::{Receiver, UnboundedReceiver, UnboundedSender, unbounded_channel};
use tokio::sync::{Mutex, oneshot};
use tokio::task::JoinHandle;
use tokio::time::timeout;

const PROGRAM: &str = env!("CARGO_BIN_EXE_byok-worker");
const FAKE: &str = env!("CARGO_BIN_EXE_byok-worker-scripted");
const ASK: &str = "mcp__host__ask";
const LOOK: &str = "mcp__host__look";
const UNKNOWN: &str = "outcome is unknown";
#[cfg(unix)]
const NOT_EXECUTED: &str = "was not executed";

/// The surroundings of one test.
struct Rig {
    stage: Stage,
    model: Model,
    _directory: TempDir,
}

impl Rig {
    fn new() -> Self {
        let directory = tempfile::tempdir().unwrap();
        // macOS has a link in the path of its temporary directory.
        let stage = Stage(if cfg!(unix) {
            directory.path().canonicalize().unwrap()
        } else {
            directory.path().to_owned()
        });
        fs::create_dir(stage.path("home")).unwrap();
        Self {
            stage,
            model: Model::start(),
            _directory: directory,
        }
    }

    fn launch(&self) -> Launch {
        let program = std::env::var_os("BYOK_TEST_PI").expect("BYOK_TEST_PI is not set");
        self.launch_of(program.into())
    }

    fn launch_of(&self, program: PathBuf) -> Launch {
        let mut launch = self.stage.launch();
        for name in ["HOME", "USERPROFILE"] {
            launch
                .env
                .insert(name.into(), self.stage.path("home").into());
        }
        for name in ["SystemRoot", "SystemDrive"] {
            let value = std::env::var_os(name);
            launch.env.extend(value.map(|value| (name.into(), value)));
        }
        launch.executable = Some(program);
        launch.provider = Some(provider(self.model.url("")));
        launch
    }

    /// On Unix the worker has an argument list that only this test knows.
    fn program(&self) -> PathBuf {
        #[cfg(unix)]
        {
            let link = self.stage.path("byok-worker");
            if !link.exists() {
                std::os::unix::fs::symlink(PROGRAM, &link).unwrap();
            }
            link
        }
        #[cfg(windows)]
        PROGRAM.into()
    }

    fn bodies(&self) -> Vec<Value> {
        self.model
            .asked()
            .into_iter()
            .map(|(_, body)| body)
            .collect()
    }

    async fn runtime(&self, launch: &Launch) -> WorkerRuntime {
        let program = if launch
            .env
            .contains_key(std::ffi::OsStr::new(stage::FAKE_PI))
        {
            FAKE.into()
        } else {
            self.program()
        };
        let workers = Workers::open(program, &self.stage.path("records")).unwrap();
        let runtimes = workers.runtimes(launch.env.clone()).await.unwrap();
        let mut runtimes = runtimes.into_iter();
        runtimes
            .find(|runtime| runtime.descriptor().id.as_str() == "pi")
            .unwrap()
    }

    async fn open(&self, launch: Launch) -> Result<Session, OpenError> {
        let runtime = self.runtime(&launch).await;
        timeout(LONG, open(&runtime, launch)).await.unwrap()
    }
}

/// Without the marks for the cache, which move, and with a block for every text, because only a block
/// can have a mark. The order of the keys stays.
fn unmarked(value: &Value) -> Value {
    if let Some(object) = value.as_object() {
        let parts = object.iter().filter(|(key, _)| *key != "cache_control");
        let parts = parts.map(|(key, value)| {
            let text = value.as_str().filter(|_| key == "content");
            let block = text.map(|text| json!([{"type": "text", "text": text}]));
            (key.clone(), block.unwrap_or_else(|| unmarked(value)))
        });
        return Value::Object(parts.collect());
    }
    let values = value.as_array();
    values.map_or_else(|| value.clone(), |all| all.iter().map(unmarked).collect())
}

const CONVERSATION: [&str; 2] = ["messages", "input"];

/// The places of the marks for the cache, counted in blocks from the start of the conversation.
fn marks(body: &Value) -> Vec<usize> {
    let messages = CONVERSATION.iter().find_map(|name| body[name].as_array());
    let blocks = messages.unwrap().iter().flat_map(|message| {
        let blocks = message["content"].as_array().cloned();
        blocks.unwrap_or_else(|| vec![message["content"].clone()])
    });
    let marked = blocks.enumerate().filter(|(_, block)| {
        let mark = &block["cache_control"];
        !mark.is_null()
    });
    marked.map(|(at, _)| at).collect()
}

/// Whether a request goes on where the one before ended and has everything else in common with it,
/// and whether the service can find what it keeps from that one. Anthropic looks for it 20 blocks
/// back from a mark.
fn goes_on(before: &Value, after: &Value) -> bool {
    // As text, because the order of the keys counts.
    let rest = |body: &Value| {
        let mut body = body.clone();
        for name in CONVERSATION {
            body.as_object_mut().unwrap().remove(name);
        }
        body.to_string()
    };
    let conversation = |body: &Value| {
        let messages = CONVERSATION.iter().find(|name| body[name].is_array());
        unmarked(&body[messages.unwrap()]).to_string()
    };
    let start = conversation(before);
    let end = marks(before).pop();
    let found = |end: usize| marks(after).iter().any(|at| (end..end + 20).contains(at));
    rest(before) == rest(after)
        && conversation(after).starts_with(start.strip_suffix(']').unwrap())
        && end.map_or_else(|| marks(after).is_empty(), found)
}

fn go_on(bodies: &[Value]) {
    assert!(bodies.len() > 1);
    for pair in bodies.windows(2) {
        assert!(goes_on(&pair[0], &pair[1]), "{pair:#?}");
    }
}

fn is_empty(directory: PathBuf) -> bool {
    fs::read_dir(directory).unwrap().next().is_none()
}

async fn next(events: &mut Receiver<Event>) -> Option<Event> {
    timeout(LONG, events.recv())
        .await
        .expect("the events went silent")
}

/// Everything up to the end of the turn.
async fn turn(events: &mut Receiver<Event>) -> (Vec<Event>, TurnEnd) {
    let mut seen = Vec::new();
    loop {
        match next(events).await {
            Some(Event::TurnEnded(end)) => return (seen, end),
            Some(event) => seen.push(event),
            None => panic!("the events ended inside a turn: {seen:?}"),
        }
    }
}

async fn until_text(events: &mut Receiver<Event>) {
    while !matches!(next(events).await.unwrap(), Event::Text { .. }) {}
}

async fn ask(session: &mut Session, prompt: impl Into<UserInput>) -> (Vec<Event>, TurnEnd) {
    session.control.prompt(prompt.into()).await.unwrap();
    turn(&mut session.events).await
}

fn text(events: &[Event]) -> String {
    let texts = events.iter().filter_map(|event| {
        if let Event::Text { delta } = event {
            Some(delta.as_str())
        } else {
            None
        }
    });
    texts.collect()
}

fn push_wire_tool_events(
    wire_events: &mut Vec<byok_wire::v9::event::AgentEvent>,
    events: &[Event],
) {
    use byok_wire::v9::common::ToolCallId;
    use byok_wire::v9::event::{AgentEvent, ToolValue};
    use byok_wire::v9::json::Json;

    let mut names = std::collections::HashMap::<String, String>::new();
    for event in events {
        match event {
            Event::ToolStarted { call, name, input } => {
                names.insert(call.clone(), name.clone());
                let input = input.as_ref().and_then(|value| match value {
                    ToolText::Whole(raw) => Json::parse(raw)
                        .ok()
                        .and_then(|parsed| ToolValue::new(parsed).ok()),
                    ToolText::Cut { .. } => None,
                });
                wire_events.push(AgentEvent::ToolUse {
                    agent_path: None,
                    tool: name.clone(),
                    mcp: None,
                    input,
                    tool_call_id: ToolCallId::new(call.clone()).ok(),
                    spill: None,
                });
            }
            Event::ToolEnded {
                call,
                failed,
                output,
            } => {
                let tool = names.remove(call).unwrap_or_default();
                let output = output.as_ref().and_then(|value| match value {
                    ToolText::Whole(raw) => {
                        let json = Json::parse(raw).unwrap_or_else(|_| Json::String(raw.clone()));
                        ToolValue::new(json).ok()
                    }
                    ToolText::Cut { .. } => None,
                });
                wire_events.push(AgentEvent::ToolResult {
                    agent_path: None,
                    tool,
                    mcp: None,
                    output,
                    tool_call_id: ToolCallId::new(call.clone()).ok(),
                    is_error: Some(*failed),
                    spill: None,
                });
            }
            Event::Text { .. } | Event::Usage { .. } | Event::TurnEnded(_) => {}
        }
    }
}

/// An MCP server whose tools write a line into a file whenever they run. It lists them in another
/// order every time, and `look` answers only when it runs twice at the same time. It also is a model
/// that first wants two calls at once.
struct Host {
    server: McpServer,
    /// Where it is a model.
    model: String,
    /// The methods of the requests that are about a call, and what the model reads.
    heard: UnboundedReceiver<String>,
    ran: PathBuf,
}

impl Host {
    /// Without an answer the call never returns.
    fn start(rig: &Rig, schema: Value, answer: Option<&'static str>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let (told, heard) = unbounded_channel();
        let ran = rig.stage.path("ran");
        let file = ran.clone();
        let turned = Arc::new((AtomicBool::new(false), Barrier::new(2)));
        std::thread::spawn(move || {
            for stream in listener.incoming().flatten() {
                let (schema, told, file) = (schema.clone(), told.clone(), file.clone());
                let turned = turned.clone();
                std::thread::spawn(move || {
                    drop(serve(stream, &schema, answer, &told, &file, &turned));
                });
            }
        });
        Self {
            server: McpServer {
                name: "host".into(),
                url: format!("http://{address}/capability-9d1e"),
            },
            model: format!("http://{address}"),
            heard,
            ran,
        }
    }

    fn runs(&self) -> usize {
        fs::read_to_string(&self.ran).map_or(0, |ran| ran.lines().count())
    }

    async fn hears(&mut self) -> String {
        timeout(LONG, self.heard.recv()).await.unwrap().unwrap()
    }
}

fn think(stream: &mut TcpStream, body: &Value) -> io::Result<()> {
    let mut frames = vec![json!({"type": "message_start", "message": {"id": "m",
        "type": "message", "role": "assistant", "content": [], "model": "test-model",
        "stop_reason": null, "stop_sequence": null,
        "usage": {"input_tokens": 7, "output_tokens": 1, "cache_read_input_tokens": 5,
            "cache_creation_input_tokens": 2}}})];
    let mut block = |index: usize, block: Value, delta: Value| {
        frames.extend([
            json!({"type": "content_block_start", "index": index, "content_block": block}),
            json!({"type": "content_block_delta", "index": index, "delta": delta}),
            json!({"type": "content_block_stop", "index": index}),
        ]);
    };
    let first = body["messages"].as_array().unwrap().len() == 1;
    if first {
        let name = body["messages"].to_string().contains("look");
        let name = if name { LOOK } else { ASK };
        for (index, id) in ["call-1", "call-2"].into_iter().enumerate() {
            let call = json!({"type": "tool_use", "id": id, "name": name, "input": {}});
            let arguments = json!({"type": "input_json_delta", "partial_json": "{}"});
            block(index, call, arguments);
        }
    } else {
        let text = json!({"type": "text", "text": ""});
        block(0, text, json!({"type": "text_delta", "text": "done"}));
    }
    let reason = if first { "tool_use" } else { "end_turn" };
    frames.push(
        json!({"type": "message_delta", "usage": {"output_tokens": 3},
        "delta": {"stop_reason": reason, "stop_sequence": null}}),
    );
    frames.push(json!({"type": "message_stop"}));
    write!(
        stream,
        "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\nconnection: close\r\n\r\n"
    )?;
    for frame in frames {
        let name = frame["type"].as_str().unwrap();
        write!(stream, "event: {name}\ndata: {frame}\n\n")?;
    }
    Ok(())
}

fn serve(
    stream: TcpStream,
    schema: &Value,
    answer: Option<&str>,
    told: &UnboundedSender<String>,
    ran: &PathBuf,
    (turned, both): &(AtomicBool, Barrier),
) -> io::Result<()> {
    let mut reader = BufReader::new(stream.try_clone()?);
    let mut stream = stream;
    loop {
        let (mut line, mut length) = (String::new(), 0);
        while reader.read_line(&mut line)? > 2 {
            let lower = line.to_ascii_lowercase();
            if let Some(value) = lower.strip_prefix("content-length:") {
                length = value.trim().parse().unwrap();
            }
            line.clear();
        }
        if length == 0 {
            return Ok(());
        }
        let mut body = vec![0; length];
        reader.read_exact(&mut body)?;
        let body: Value = serde_json::from_slice(&body)?;
        let Some(method) = body["method"].as_str() else {
            let _ = told.send(body.to_string());
            return think(&mut stream, &body);
        };
        let result = match method {
            "initialize" => json!({"protocolVersion": "2025-11-25",
                "capabilities": {"tools": {}}, "serverInfo": {"name": "host", "version": "1"}}),
            "tools/list" => {
                let mut schema = schema.clone();
                let mut names = ["ask", "look"];
                if turned.fetch_xor(true, Ordering::Relaxed) {
                    names.reverse();
                    let keys = std::mem::take(schema.as_object_mut().unwrap());
                    schema = keys.into_iter().rev().collect();
                }
                let tools = names.map(|name| {
                    json!({"name": name, "inputSchema": schema,
                        "annotations": {"readOnlyHint": name == "look"}})
                });
                json!({"tools": tools})
            }
            "tools/call" => {
                let mut ran = File::options().create(true).append(true).open(ran)?;
                writeln!(ran, "{}", body["params"])?;
                told.send(method.into()).unwrap();
                let Some(answer) = answer else {
                    std::thread::park();
                    return Ok(());
                };
                if body["params"]["name"] == "look" {
                    both.wait();
                }
                json!({"content": [{"type": "text", "text": answer}]})
            }
            _ => {
                let _ = told.send(method.into());
                write!(stream, "HTTP/1.1 202 Accepted\r\ncontent-length: 0\r\n\r\n")?;
                continue;
            }
        };
        let reply = json!({"jsonrpc": "2.0", "id": body["id"], "result": result});
        // A server may answer either way.
        if method == "tools/call" {
            let log = json!({"jsonrpc": "2.0", "method": "notifications/message"});
            write!(
                stream,
                "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\nconnection: close\r\n\r\n\
                 event: message\ndata: {log}\n\nevent: message\ndata: {reply}\n\n"
            )?;
            return Ok(());
        }
        let reply = reply.to_string();
        write!(
            stream,
            "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\r\n{reply}",
            reply.len()
        )?;
    }
}

/// Hands every question to the test.
#[derive(Debug)]
struct Asked(UnboundedSender<(ToolCall, oneshot::Sender<Verdict>)>);

type Questions = Mutex<UnboundedReceiver<(ToolCall, oneshot::Sender<Verdict>)>>;

fn gate() -> (Arc<dyn ToolGate>, Questions) {
    let (sender, questions) = unbounded_channel();
    (Arc::new(Asked(sender)), Mutex::new(questions))
}

#[async_trait]
impl ToolGate for Asked {
    async fn authorize(&self, call: &ToolCall) -> Verdict {
        let (answer, verdict) = oneshot::channel();
        self.0.send((call.clone(), answer)).unwrap();
        verdict.await.unwrap()
    }
}

async fn question(questions: &Questions) -> (ToolCall, oneshot::Sender<Verdict>) {
    let mut questions = questions.lock().await;
    let question = timeout(LONG, questions.recv()).await;
    question.expect("nobody asked the gate").unwrap()
}

fn plain() -> Value {
    json!({"type": "object", "properties": {}})
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs the path of a real pi-runtime in BYOK_TEST_PI"]
async fn verifies_the_pinned_release_and_rejects_a_tampered_copy() {
    let rig = Rig::new();
    let launch = rig.launch();
    let runtime = rig.runtime(&launch).await;
    let found = probe(&runtime, launch.clone()).await.unwrap();
    assert_eq!(found.version.as_deref(), Some("0.1.1"));

    let tampered = rig.stage.path("pi-tampered");
    fs::copy(launch.executable.as_ref().unwrap(), &tampered).unwrap();
    let mut bytes = fs::read(&tampered).unwrap();
    bytes.push(0);
    fs::write(&tampered, bytes).unwrap();
    let mut bad = launch;
    bad.executable = Some(tampered);
    for result in [
        probe(&runtime, bad.clone()).await.map(drop),
        open(&runtime, bad).await.map(drop),
    ] {
        assert!(
            matches!(
                result,
                Err(OpenError::Unavailable(Unavailable {
                    cause: UnavailableCause::Unrecognized,
                    ..
                }))
            ),
            "{result:?}"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs the path of a real pi-runtime in BYOK_TEST_PI"]
async fn passes_the_checks_of_a_driver() {
    let rig = Rig::new();
    let launch = rig.launch();
    let runtime = rig.runtime(&launch).await;
    let prompts = Prompts {
        short: "[[say hi]]",
        endless: "[[endless]]",
    };
    check_runtime(&runtime, launch, prompts).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs the path of a real pi-runtime in BYOK_TEST_PI"]
async fn calls_a_tool_of_the_host_only_when_the_gate_allows_it() {
    let rig = Rig::new();
    let host = Host::start(&rig, plain(), Some("the host says 4711"));
    let (gate, questions) = gate();
    let mut launch = rig.launch();
    launch.mcp_servers = vec![host.server.clone()];
    launch.tool_gate = Some(gate);
    let retention = launch.provider.as_mut().map(|it| &mut it.cache_retention);
    *retention.unwrap() = Some(CacheRetention::Long);
    let mut session = rig.open(launch).await.unwrap();

    let refusal = "nobody may ask";
    for allowed in [false, true] {
        session.control.prompt("[[ask]]".into()).await.unwrap();
        let (call, answer) = question(&questions).await;
        let expected = ToolCall {
            name: ASK.into(),
            arguments: "{}".into(),
        };
        assert_eq!(call, expected);
        assert_eq!(host.runs(), 0, "the tool ran before the verdict");
        let reason = refusal.into();
        let verdict = if allowed {
            Verdict::Allow
        } else {
            Verdict::Deny { reason }
        };
        answer.send(verdict).unwrap();
        let (events, end) = turn(&mut session.events).await;
        assert_eq!(end, TurnEnd::Completed, "{events:?}");
        assert_eq!(host.runs(), usize::from(allowed));
        let told = if allowed {
            "the host says 4711"
        } else {
            refusal
        };
        assert!(text(&events).contains(told), "{events:?}");
        let started = events.iter().find_map(|event| {
            if let Event::ToolStarted { call, name, input } = event {
                Some((call.clone(), name.as_str(), input.clone()))
            } else {
                None
            }
        });
        let (call, name, input) = started.unwrap();
        assert_eq!((name, input), (ASK, Some(ToolText::Whole("{}".into()))));
        let ended = events.iter().find_map(|event| {
            if let Event::ToolEnded {
                call: of,
                failed,
                output: Some(ToolText::Whole(output)),
            } = event
                && *of == call
            {
                Some((*failed, output.as_str()))
            } else {
                None
            }
        });
        let (failed, output) = ended.unwrap();
        assert!(failed != allowed && output.contains(told), "{output}");
        let used = Event::Usage {
            input_tokens: Some(7),
            output_tokens: Some(3),
            cache_read_tokens: None,
            cache_write_tokens: None,
        };
        let used = events.iter().filter(|event| **event == used);
        assert_eq!(used.count(), 2, "{events:?}");
    }
    session.control.close().await.unwrap();

    // The model has these tools, in the order of pi, and no other.
    for (_, body) in rig.model.asked() {
        let tools = body["tools"].as_array().unwrap();
        let names: Vec<_> = tools.iter().map(|tool| &tool["name"]).collect();
        assert_eq!(
            names,
            [
                "bash",
                "edit",
                ASK,
                LOOK,
                "read",
                "todo",
                "web_fetch",
                "write"
            ]
        );
    }
    let bodies = rig.bodies();
    go_on(&bodies);
    // The comparison sees what would cost money.
    let mut dated = bodies[1].clone();
    dated["system"] = "Today is Wednesday".into();
    let mut turned = bodies[1].clone();
    turned["tools"].as_array_mut().unwrap().reverse();
    let mut forced = bodies[1].clone();
    forced["tool_choice"] = json!({"type": "any"});
    let mut thinking = bodies[1].clone();
    thinking["thinking"] = json!({"type": "enabled", "budget_tokens": 1024});
    let mut unmarked = unmarked(&bodies[1]);
    unmarked["tools"] = bodies[1]["tools"].clone();
    for changed in [dated, turned, forced, thinking, unmarked] {
        assert!(!goes_on(&bodies[0], &changed), "{changed}");
    }
    let marked = r#""cache_control":{"type":"ephemeral","ttl":"1h"}"#;
    assert!(bodies[0].to_string().contains(marked));
    for name in ["workspace", "home"] {
        assert!(is_empty(rig.stage.path(name)), "pi wrote into {name}");
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs the path of a real pi-runtime in BYOK_TEST_PI"]
async fn tools_that_only_read_run_side_by_side() {
    let rig = Rig::new();
    let host = Host::start(&rig, plain(), Some("seen"));
    let mut launch = rig.launch();
    launch.provider = Some(provider(host.model.clone()));
    launch.mcp_servers = vec![host.server.clone()];
    let mut session = rig.open(launch).await.unwrap();
    let (events, end) = ask(&mut session, "look").await;
    assert_eq!((text(&events).as_str(), end), ("done", TurnEnd::Completed));
    assert_eq!(host.runs(), 2);
    let used = Event::Usage {
        input_tokens: Some(14),
        output_tokens: Some(3),
        cache_read_tokens: Some(5),
        cache_write_tokens: Some(2),
    };
    assert!(events.contains(&used), "{events:?}");
    session.control.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs the path of a real pi-runtime in BYOK_TEST_PI"]
async fn an_interrupt_ends_a_question_and_a_tool() {
    let rig = Rig::new();
    let mut host = Host::start(&rig, plain(), None);
    let (gate, questions) = gate();
    let mut launch = rig.launch();
    launch.mcp_servers = vec![host.server.clone()];
    launch.tool_gate = Some(gate);
    let mut session = rig.open(launch).await.unwrap();

    session.control.prompt("[[ask]]".into()).await.unwrap();
    let (_, late) = question(&questions).await;
    session.control.interrupt().await.unwrap();
    let (_, end) = turn(&mut session.events).await;
    assert_eq!(end, TurnEnd::Interrupted);
    let _ = late.send(Verdict::Allow);

    let (events, end) = ask(&mut session, "[[say hi]]").await;
    assert_eq!((text(&events).as_str(), end), ("hi", TurnEnd::Completed));
    assert_eq!(host.runs(), 0, "the tool ran after the interrupt");

    session.control.prompt("[[ask]]".into()).await.unwrap();
    question(&questions).await.1.send(Verdict::Allow).unwrap();
    while host.hears().await != "tools/call" {}
    session.control.interrupt().await.unwrap();
    let (_, end) = turn(&mut session.events).await;
    assert_eq!(end, TurnEnd::Interrupted);
    assert_eq!(host.hears().await, "notifications/cancelled");

    // The model learns that nobody knows, and the call does not run again.
    let (events, end) = ask(&mut session, "[[say hi]]").await;
    assert_eq!((text(&events).as_str(), end), ("hi", TurnEnd::Completed));
    let (_, body) = rig.model.asked().pop().unwrap();
    assert_eq!(body.to_string().matches(UNKNOWN).count(), 2, "{body}");
    assert_eq!(host.runs(), 1);
    assert!(questions.lock().await.try_recv().is_err());
    session.control.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs the path of a real pi-runtime in BYOK_TEST_PI"]
async fn stops_at_once_after_a_prompt() {
    let rig = Rig::new();
    let mut session = rig.open(rig.launch()).await.unwrap();
    for _ in 0..5 {
        session.control.prompt("[[endless]]".into()).await.unwrap();
        session.control.interrupt().await.unwrap();
        let (_, end) = turn(&mut session.events).await;
        assert_eq!(end, TurnEnd::Interrupted);
    }
    let (events, end) = ask(&mut session, "[[say hi]]").await;
    assert_eq!((text(&events).as_str(), end), ("hi", TurnEnd::Completed));
    session.control.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs the path of a real pi-runtime in BYOK_TEST_PI"]
async fn remembers_after_a_resume() {
    let rig = Rig::new();
    let mut launch = rig.launch();
    launch.instructions = Some("call me Pi".into());
    launch.images = true;
    let mut first = rig.open(launch.clone()).await.unwrap();
    for prompt in [rig.stage.picture("[[say one]]", 3000), "[[say two]]".into()] {
        let (_, end) = ask(&mut first, prompt).await;
        assert_eq!(end, TurnEnd::Completed);
    }
    first.control.close().await.unwrap();

    launch.resume = Some(first.control.session_ref());
    let mut second = rig.open(launch).await.unwrap();
    assert_eq!(second.control.session_ref(), first.control.session_ref());
    let (events, end) = ask(&mut second, "[[recall]]").await;
    assert_eq!(end, TurnEnd::Completed);
    assert_eq!(text(&events), "say one, say two, recall");
    second.control.close().await.unwrap();
    let bodies = rig.bodies();
    assert!(
        bodies
            .iter()
            .all(|body| body["system"].to_string().contains("call me Pi"))
    );
    assert_eq!(images(bodies.last().unwrap()).len(), 1);
    go_on(&bodies);
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs the path of a real pi-runtime in BYOK_TEST_PI"]
async fn fails_only_when_the_provider_does() {
    let rig = Rig::new();
    let mut session = rig.open(rig.launch()).await.unwrap();
    for (status, expected) in [(401, FailureClass::Auth), (500, FailureClass::Provider)] {
        let (_, end) = ask(&mut session, format!("[[status {status}]]")).await;
        let TurnEnd::Failed {
            evidence, class, ..
        } = end
        else {
            panic!("{status}: {end:?}");
        };
        assert_eq!(
            (evidence, class),
            (Evidence::Structured, expected),
            "{status}"
        );
    }
    let words = "http error 401: unauthorized";
    let (events, end) = ask(&mut session, format!("[[say {words}]]")).await;
    assert_eq!((text(&events).as_str(), end), (words, TurnEnd::Completed));
    session.control.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs the path of a real pi-runtime in BYOK_TEST_PI"]
async fn a_steer_belongs_to_the_prompt_that_runs() {
    let rig = Rig::new();
    let mut launch = rig.launch();
    launch.images = true;
    let mut session = rig.open(launch).await.unwrap();
    let control = session.control.clone();
    let steer = || {
        let control = control.clone();
        tokio::spawn(async move { control.steer("[[say steered]]".into()).await })
    };
    let answer = async |steered: JoinHandle<Result<(), ControlError>>| {
        timeout(LONG, steered).await.unwrap().unwrap()
    };
    // Enough for pi to read it.
    let a_moment = || tokio::time::sleep(Duration::from_secs(2));
    let nothing = control.steer("[[say steered]]".into()).await;
    assert_eq!(nothing, Err(ControlError::NotRunning));

    // At once, so before pi works on the prompt.
    control.prompt("[[hold]]".into()).await.unwrap();
    let picture = rig.stage.picture("[[say steered]]", 20);
    let steered = tokio::spawn({
        let control = control.clone();
        async move { control.steer(picture).await }
    });
    a_moment().await;
    rig.model.release();
    let (events, end) = turn(&mut session.events).await;
    assert_eq!(end, TurnEnd::Completed);
    assert!(text(&events).ends_with("steered"), "{events:?}");
    assert_eq!(images(rig.bodies().last().unwrap()).len(), 1);
    assert_eq!(answer(steered).await, Ok(()));

    // The model does not get to it, and the caller learns that.
    control.prompt("[[endless]]".into()).await.unwrap();
    until_text(&mut session.events).await;
    let steered = steer();
    a_moment().await;
    control.interrupt().await.unwrap();
    let (_, end) = turn(&mut session.events).await;
    assert_eq!(end, TurnEnd::Interrupted);
    assert_eq!(answer(steered).await, Err(ControlError::NotRunning));

    let (events, end) = ask(&mut session, "[[say hi]]").await;
    assert_eq!((text(&events).as_str(), end), ("hi", TurnEnd::Completed));
    control.close().await.unwrap();
    assert_eq!(next(&mut session.events).await, None);
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs the path of a real pi-runtime in BYOK_TEST_PI"]
async fn refuses_servers_whose_tools_it_cannot_have() {
    let rig = Rig::new();
    let nobody = McpServer {
        name: "host".into(),
        url: rig.model.url("nothing"),
    };
    let dialect = "https://json-schema.org/draft/2019-09/schema";
    let host = Host::start(&rig, json!({"$schema": dialect, "type": "object"}), None);
    for (server, why) in [
        (nobody, "the MCP server host: 404"),
        (host.server, "$schema dialect"),
    ] {
        let mut launch = rig.launch();
        launch.mcp_servers = vec![server];
        let refused = rig.open(launch).await.unwrap_err();
        assert!(
            matches!(&refused, OpenError::Failed(reason) if reason.contains(why)),
            "{why}: {refused}"
        );
    }

    // Only 2020-12 knows `prefixItems`, and that is what MCP means without a dialect.
    let pair = json!({"type": "array", "prefixItems": [{"type": "string"}]});
    let host = Host::start(
        &rig,
        json!({"type": "object", "properties": {"pair": pair}}),
        None,
    );
    let mut launch = rig.launch();
    launch.mcp_servers = vec![host.server];
    let session = rig.open(launch).await.unwrap();
    session.control.close().await.unwrap();
}

/// What the service receives decides what the conversation costs.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs the path of a real pi-runtime in BYOK_TEST_PI"]
async fn asks_each_service_in_its_own_way_to_keep_the_conversation() {
    const CLAUDE: &str = "anthropic/claude-test";
    const MARK: &str = r#""cache_control":{"type":"ephemeral"}"#;
    const LONG_MARK: &str = r#""cache_control":{"type":"ephemeral","ttl":"1h"}"#;
    const KEY: &str = r#""prompt_cache_key":""#;
    let long = Some(CacheRetention::Long);
    for (protocol, vendor, model, retention, expected) in [
        (Protocol::AnthropicMessages, None, "m", None, &[MARK][..]),
        (
            Protocol::OpenAiChat,
            Some("openrouter"),
            CLAUDE,
            long,
            &[LONG_MARK, "x-session-id: "],
        ),
        (Protocol::OpenAiChat, None, CLAUDE, None, &[]),
        (Protocol::OpenAiChat, Some("openai"), "m", None, &[KEY]),
        (
            Protocol::OpenAiChat,
            Some("xai"),
            "m",
            None,
            &["x-grok-conv-id: "],
        ),
        (Protocol::OpenAiResponses, None, "m", None, &[KEY]),
    ] {
        let rig = Rig::new();
        let host = Host::start(&rig, plain(), Some("the host says 4711"));
        let mut launch = rig.launch();
        launch.mcp_servers = vec![host.server.clone()];
        let is_anthropic = protocol == Protocol::AnthropicMessages;
        let path = if is_anthropic { "" } else { "v1" };
        launch.provider = Some(Provider {
            protocol,
            vendor: vendor.map(Into::into),
            model: model.into(),
            cache_retention: retention,
            ..provider(rig.model.url(path))
        });
        let mut session = rig.open(launch.clone()).await.unwrap();
        for prompt in ["[[ask]]", "[[say two]]"] {
            let (events, end) = ask(&mut session, prompt).await;
            assert_eq!(end, TurnEnd::Completed, "{events:?}");
        }
        session.control.close().await.unwrap();
        launch.resume = Some(session.control.session_ref());
        let mut session = rig.open(launch).await.unwrap();
        let (events, end) = ask(&mut session, "[[say three]]").await;
        assert_eq!((text(&events).as_str(), end), ("three", TurnEnd::Completed));
        session.control.close().await.unwrap();

        let received = rig.model.received();
        assert_eq!(received.len(), 4);
        println!("{protocol:?} {vendor:?} {model}\n{}\n", received.join("\n"));
        go_on(&rig.bodies());
        // The way to ask, and the name of the conversation, stay the same.
        let ways = [
            MARK,
            LONG_MARK,
            KEY,
            "x-session-id: ",
            "x-grok-conv-id: ",
            "x-session-affinity: ",
        ];
        let named = |request: &String| -> Vec<String> {
            let found = ways.iter().filter_map(|way| {
                let (_, rest) = request.split_once(way)?;
                let name: String = rest.chars().take_while(char::is_ascii_hexdigit).collect();
                Some(format!("{way}{name}"))
            });
            found.collect()
        };
        let first = named(&received[0]);
        assert_eq!(first.len(), expected.len(), "{first:?}");
        assert!(first.iter().zip(expected).all(|(a, b)| a.starts_with(b)));
        assert!(received.iter().all(|request| named(request) == first));
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs the path of a real pi-runtime in BYOK_TEST_PI"]
async fn forwards_plans_local_presets_and_custom_headers() {
    // Direct API subscription plan with custom headers.
    let rig = Rig::new();
    let mut launch = rig.launch();
    let mut plan_provider = provider(rig.model.url(""));
    plan_provider.vendor = Some("zai".into());
    plan_provider.plan = Some("coding".into());
    plan_provider
        .headers
        .insert("X-Title".into(), "byok-plan-test".into());
    launch.provider = Some(plan_provider);
    launch.provider_key = Some(ProviderKey::new("sk-plan-test".into()));
    let mut session = rig.open(launch).await.unwrap();
    let (events, end) = ask(&mut session, "[[say hi]]").await;
    assert_eq!((text(&events).as_str(), end), ("hi", TurnEnd::Completed));
    session.control.close().await.unwrap();
    let received = rig.model.received().join("\n").to_ascii_lowercase();
    assert!(received.contains("x-title: byok-plan-test"), "{received}");

    // Anonymous local preset (Ollama) with no provider key.
    let rig = Rig::new();
    let mut launch = rig.launch();
    let mut local_provider = provider(rig.model.url("v1"));
    local_provider.protocol = Protocol::OpenAiChat;
    local_provider.vendor = Some("ollama".into());
    launch.provider = Some(local_provider);
    launch.provider_key = None;
    let mut session = rig.open(launch).await.unwrap();
    let (events, end) = ask(&mut session, "[[say local]]").await;
    assert_eq!((text(&events).as_str(), end), ("local", TurnEnd::Completed));
    session.control.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs the path of a real pi-runtime in BYOK_TEST_PI"]
async fn uses_the_proxy_of_the_user_but_not_for_this_machine() {
    let proxy = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = format!("http://{}", proxy.local_addr().unwrap());
    let (told, mut asked) = unbounded_channel();
    std::thread::spawn(move || {
        for stream in proxy.incoming().flatten() {
            let mut line = String::new();
            let _ = BufReader::new(stream).read_line(&mut line);
            let _ = told.send(line.trim().to_owned());
        }
    });
    let nobody = TcpListener::bind("127.0.0.1:0").unwrap();
    let here = format!("https://{}/v1", nobody.local_addr().unwrap());
    drop(nobody);
    for (base_url, exempt, proxied) in [
        ("https://model.invalid/v1", "", true),
        ("https://model.invalid/v1", "model.invalid", false),
        (here.as_str(), "", false),
    ] {
        let rig = Rig::new();
        let mut launch = rig.launch();
        launch.provider = Some(provider(base_url.into()));
        launch.provider_key = Some(ProviderKey::new("sk-test".into()));
        launch
            .env
            .insert("HTTPS_PROXY".into(), address.clone().into());
        launch.env.insert("NO_PROXY".into(), exempt.into());
        let mut session = rig.open(launch).await.unwrap();
        let (_, end) = ask(&mut session, "hello").await;
        assert!(matches!(end, TurnEnd::Failed { .. }), "{end:?}");
        session.control.close().await.unwrap();
        let heard = std::iter::from_fn(|| asked.try_recv().ok()).next();
        let expected = proxied.then(|| "CONNECT model.invalid:443 HTTP/1.1".to_owned());
        assert_eq!(heard, expected, "{base_url} {exempt}");
        while asked.try_recv().is_ok() {}
    }
}

/// What the driver does on its own, on every platform. See `stage/fake_pi.rs`.
mod with_a_fake {
    use super::*;
    use byok_platform::process_tree::ProcessTrees;
    use byok_runtime::pipe::QUESTIONS;
    use stage::HEARD;

    const KEY: &str = "sk-marker-7f3a-0000000000";

    fn launch(rig: &Rig, host: &Host) -> (Launch, Questions) {
        let (gate, questions) = gate();
        let mut launch = rig.launch_of(FAKE.into());
        launch.env.insert(stage::FAKE_PI.into(), "1".into());
        launch.provider_key = Some(ProviderKey::new(KEY.into()));
        launch.mcp_servers = vec![host.server.clone()];
        launch.tool_gate = Some(gate);
        (launch, questions)
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn the_gate_is_asked_for_every_call_however_many_there_are() {
        let rig = Rig::new();
        let host = Host::start(&rig, plain(), Some("seen"));
        let (launch, questions) = launch(&rig, &host);
        let mut session = rig.open(launch).await.unwrap();

        // The device sees no key, and the tool gets what the model wrote.
        session
            .control
            .prompt("ask with (key)".into())
            .await
            .unwrap();
        let (call, answer) = question(&questions).await;
        assert_eq!(call.name, ASK);
        assert_eq!(call.arguments, r#"{"text":"with [redacted]"}"#);
        assert_eq!(host.runs(), 0, "the tool ran before the verdict");
        let reason = "nobody may ask".to_owned();
        answer.send(Verdict::Deny { reason }).unwrap();
        let (events, end) = turn(&mut session.events).await;
        assert_eq!(
            (text(&events), end),
            ("nobody may ask".into(), TurnEnd::Completed)
        );
        assert_eq!(host.runs(), 0);
        session
            .control
            .prompt("ask with (key)".into())
            .await
            .unwrap();
        question(&questions).await.1.send(Verdict::Allow).unwrap();
        let (events, end) = turn(&mut session.events).await;
        assert_eq!((text(&events), end), ("seen".into(), TurnEnd::Completed));
        assert!(fs::read_to_string(&host.ran).unwrap().contains(KEY));

        // An even number, because they run in pairs.
        let calls = QUESTIONS + 8;
        let prompt = format!("look {calls}");
        session.control.prompt(prompt.into()).await.unwrap();
        let mut open = Vec::new();
        for _ in 0..QUESTIONS {
            open.push(question(&questions).await.1);
        }
        // The device would end a session that asks for more now.
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert!(questions.lock().await.try_recv().is_err());
        for asked in 0..calls {
            if asked >= QUESTIONS {
                open.push(question(&questions).await.1);
            }
            open.remove(0).send(Verdict::Allow).unwrap();
        }
        let (events, end) = turn(&mut session.events).await;
        assert_eq!(end, TurnEnd::Completed);
        assert_eq!(text(&events).matches("seen").count(), calls);
        assert_eq!(host.runs(), 1 + calls);

        let (_, end) = ask(&mut session, "quote").await;
        let TurnEnd::Failed { message, .. } = end else {
            panic!("{end:?}");
        };
        assert_eq!(message, "the provider does not know [redacted]");
        session.control.close().await.unwrap();
    }

    async fn allow(
        session: &mut Session,
        questions: &Questions,
        tool: &str,
        arguments: Value,
    ) -> String {
        let prompt = format!("use {tool} {arguments}");
        session.control.prompt(prompt.into()).await.unwrap();
        let (call, answer) = question(questions).await;
        let asked: Value = serde_json::from_str(&call.arguments).unwrap();
        assert_eq!((call.name.as_str(), asked), (tool, arguments));
        answer.send(Verdict::Allow).unwrap();
        let (events, end) = turn(&mut session.events).await;
        assert_eq!(end, TurnEnd::Completed);
        text(&events)
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_built_in_tool_passes_the_gate_and_stays_in_the_scope() {
        let rig = Rig::new();
        let host = Host::start(&rig, plain(), None);
        let (mut launch, questions) = launch(&rig, &host);
        launch.file_scope = Some(vec![FileRoot {
            path: rig.stage.path("workspace"),
            writable: true,
        }]);
        let mut session = rig.open(launch).await.unwrap();
        let note = rig.stage.path("workspace/note");
        let write = json!({"path": "note", "content": "changed"});

        let prompt = format!("use write {write}");
        session.control.prompt(prompt.into()).await.unwrap();
        let (call, answer) = question(&questions).await;
        assert_eq!(call.name, "write");
        // Enough for a call that does not wait.
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(!note.exists(), "the tool ran before the verdict");
        let reason = "nobody may write".to_owned();
        answer.send(Verdict::Deny { reason }).unwrap();
        let (events, _) = turn(&mut session.events).await;
        assert!(text(&events) == "nobody may write" && !note.exists());

        let mut allowed =
            async |tool, arguments| allow(&mut session, &questions, tool, arguments).await;
        allowed("write", write).await;
        assert_eq!(fs::read(&note).unwrap(), b"changed");

        let outside = json!({"path": "../home/note", "content": "changed"});
        let refused = allowed("write", outside).await;
        assert!(refused.starts_with("file_scope_denied: "), "{refused}");
        assert!(is_empty(rig.stage.path("home")));

        let dot = image::RgbImage::new(1, 1);
        dot.save(rig.stage.path("workspace/dot.png")).unwrap();
        allowed("read", json!({"path": "dot.png"})).await;
        session.control.close().await.unwrap();
        let heard = fs::read_to_string(rig.stage.path(HEARD)).unwrap();
        let last: Value = serde_json::from_str(heard.lines().last().unwrap()).unwrap();
        let image = &last["result"]["content"][1];
        assert_eq!(image["type"], "image", "{last}");
        // How every PNG begins.
        assert!(image["data"].as_str().unwrap().starts_with("iVBORw0KGgo"));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn runs_a_command_only_when_the_user_lets_it_and_goes_on_otherwise() {
        for without_asking in [false, true] {
            let rig = Rig::new();
            let mut launch = rig.launch_of(FAKE.into());
            launch.env.extend(tool_stage::launch(&rig.stage).env);
            launch.env.insert(stage::FAKE_PI.into(), "1".into());
            launch.without_asking = without_asking;
            let mut session = rig.open(launch).await.unwrap();
            let calls = [
                ("bash", json!({"command": "echo it ran | tee ../home/ran"})),
                ("write", json!({"path": "../home/note", "content": "a"})),
            ];
            for ((tool, arguments), file) in calls.into_iter().zip(["ran", "note"]) {
                let (events, end) = ask(&mut session, format!("use {tool} {arguments}")).await;
                assert_eq!(end, TurnEnd::Completed);
                let refusal = "The user of this device does not let agents";
                let told = text(&events);
                assert_eq!(told.starts_with(refusal), !without_asking, "{told}");
                let file = rig.stage.path("home").join(file);
                assert_eq!(file.exists(), without_asking, "{file:?}");
            }
            session.control.close().await.unwrap();
            let heard = fs::read_to_string(rig.stage.path(HEARD)).unwrap();
            let frames = heard
                .lines()
                .map(|line| -> Value { serde_json::from_str(line).unwrap() });
            let answers = frames.filter(|frame| frame["type"] == "external_tool_response");
            let failed: Vec<_> = answers
                .map(|frame| frame["result"]["isError"] == true)
                .collect();
            assert_eq!(failed, [!without_asking; 2]);
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn has_no_tool_that_changes_something_when_it_is_read_only() {
        let rig = Rig::new();
        let host = Host::start(&rig, plain(), Some("seen"));
        let (mut launch, questions) = launch(&rig, &host);
        launch.read_only = true;
        let mut session = rig.open(launch).await.unwrap();
        fs::write(rig.stage.path("workspace/note"), "as it was").unwrap();
        for (tool, arguments, answer) in [
            (
                "bash",
                json!({"command": "echo no >note"}),
                "there is no such tool",
            ),
            (
                "write",
                json!({"path": "note", "content": "no"}),
                "there is no such tool",
            ),
            ("read", json!({"path": "note"}), "as it was"),
            (
                "todo",
                json!({"action": "create", "subject": "Plan review"}),
                "Created #1: Plan review (pending)",
            ),
            (ASK, json!({"text": "hello"}), "seen"),
        ] {
            let told = allow(&mut session, &questions, tool, arguments).await;
            assert!(told.contains(answer), "{tool}: {told}");
        }
        session.control.close().await.unwrap();
        let heard = fs::read_to_string(rig.stage.path(HEARD)).unwrap();
        let heard = heard
            .lines()
            .map(|line| serde_json::from_str(line).unwrap());
        let mut tools = heard.filter(|frame: &Value| frame["type"] == "configure_external_tools");
        let tools = tools.next().unwrap();
        let names = tools["tools"].as_array().unwrap().iter();
        let names: Vec<_> = names.map(|tool| tool["name"].as_str().unwrap()).collect();
        assert_eq!(names, ["read", "web_fetch", "todo", ASK, LOOK]);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn todo_passes_the_gate_isolates_state_and_emits_progress() {
        use byok_wire::v9::event::{AgentEvent, TodoProgress, todo_progress};

        let rig = Rig::new();
        let host = Host::start(&rig, plain(), None);
        let (launch_cfg, questions) = launch(&rig, &host);
        let mut session = rig.open(launch_cfg).await.unwrap();

        let batch_create = json!({
            "action": "create",
            "tasks": [
                {"subject": "Step 1"},
                {"subject": "Step 2"},
                {"subject": "Step 3"},
                {"subject": "Step 4"},
                {"subject": "Step 5"}
            ]
        });

        // 1. ToolGate refusal must NOT mutate session todo state.
        session
            .control
            .prompt(format!("use todo {batch_create}").into())
            .await
            .unwrap();
        let (call, answer) = question(&questions).await;
        assert_eq!(call.name, "todo");
        answer
            .send(Verdict::Deny {
                reason: "nobody may edit todos".into(),
            })
            .unwrap();
        let (denied_events, end) = turn(&mut session.events).await;
        assert_eq!(end, TurnEnd::Completed);
        assert_eq!(text(&denied_events), "nobody may edit todos");
        assert!(
            denied_events
                .iter()
                .any(|event| matches!(event, Event::ToolEnded { failed: true, .. }))
        );

        let listed = allow(&mut session, &questions, "todo", json!({"action": "list"})).await;
        assert_eq!(listed, "No tasks");

        // Helper collecting wire AgentEvents across turns to fold via byok-wire::todo_progress.
        let mut wire_events: Vec<AgentEvent> = Vec::new();
        let allow_and_record =
            async |session: &mut Session, wire_events: &mut Vec<AgentEvent>, arguments: Value| {
                session
                    .control
                    .prompt(format!("use todo {arguments}").into())
                    .await
                    .unwrap();
                let (call, answer) = question(&questions).await;
                assert_eq!(call.name, "todo");
                answer.send(Verdict::Allow).unwrap();
                let (events, end) = turn(&mut session.events).await;
                assert_eq!(end, TurnEnd::Completed);
                push_wire_tool_events(wire_events, &events);
                text(&events)
            };

        // 2. Create 5 tasks, complete 3, start 1 -> folds to 3/5.
        allow_and_record(&mut session, &mut wire_events, batch_create).await;
        for id in [1_u64, 2, 3] {
            allow_and_record(
                &mut session,
                &mut wire_events,
                json!({"action": "update", "id": id, "status": "completed"}),
            )
            .await;
        }
        allow_and_record(
            &mut session,
            &mut wire_events,
            json!({"action": "update", "id": 4, "status": "in_progress"}),
        )
        .await;
        assert_eq!(
            todo_progress(&wire_events),
            Some(TodoProgress { done: 3, total: 5 })
        );

        // 3. Invalid call fails closed and does NOT overwrite the 3/5 progress snapshot.
        let err_text = allow_and_record(
            &mut session,
            &mut wire_events,
            json!({"action": "update", "id": 1, "status": "pending"}),
        )
        .await;
        assert!(err_text.contains("illegal transition"), "{err_text}");
        assert_eq!(
            todo_progress(&wire_events),
            Some(TodoProgress { done: 3, total: 5 })
        );

        // 4. Clearing empties the task list and resets progress to None.
        let cleared =
            allow_and_record(&mut session, &mut wire_events, json!({"action": "clear"})).await;
        assert_eq!(cleared, "Cleared 5 tasks");
        assert_eq!(todo_progress(&wire_events), None);

        session.control.close().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn web_fetch_passes_the_gate_and_blocks_local_addresses() {
        use std::sync::atomic::AtomicUsize;

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        listener.set_nonblocking(true).unwrap();
        let hits = Arc::new(AtomicUsize::new(0));
        let stop = Arc::new(AtomicBool::new(false));
        let (hits_server, stop_server) = (hits.clone(), stop.clone());
        let server = std::thread::spawn(move || {
            while !stop_server.load(Ordering::Relaxed) {
                match listener.accept() {
                    Ok((mut stream, _)) => {
                        hits_server.fetch_add(1, Ordering::SeqCst);
                        let _ = stream.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok");
                    }
                    Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                        std::thread::sleep(Duration::from_millis(10));
                    }
                    Err(_) => break,
                }
            }
        });

        let rig = Rig::new();
        let host = Host::start(&rig, plain(), None);
        let (launch, questions) = launch(&rig, &host);
        let mut session = rig.open(launch).await.unwrap();

        let local_args = json!({"url": format!("http://127.0.0.1:{port}/secret")});
        session
            .control
            .prompt(format!("use web_fetch {local_args}").into())
            .await
            .unwrap();
        let (call, answer) = question(&questions).await;
        assert_eq!(call.name, "web_fetch");
        answer
            .send(Verdict::Deny {
                reason: "nobody may fetch".into(),
            })
            .unwrap();
        let (events, end) = turn(&mut session.events).await;
        assert_eq!(end, TurnEnd::Completed);
        assert_eq!(text(&events), "nobody may fetch");
        assert_eq!(hits.load(Ordering::SeqCst), 0);

        let refused_loopback = allow(&mut session, &questions, "web_fetch", local_args).await;
        assert!(refused_loopback.contains("Refused"), "{refused_loopback}");
        assert_eq!(hits.load(Ordering::SeqCst), 0);

        let refused_private = allow(
            &mut session,
            &questions,
            "web_fetch",
            json!({"url": "http://192.168.1.1/admin"}),
        )
        .await;
        assert!(refused_private.contains("Refused"), "{refused_private}");

        session.control.close().await.unwrap();
        stop.store(true, Ordering::Relaxed);
        server.join().unwrap();
    }

    /// Without the device, which would end everything too.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_command_is_dead_after_an_interrupt_and_after_the_end() {
        let rig = Rig::new();
        let host = Host::start(&rig, plain(), None);
        let (mut launch, questions) = launch(&rig, &host);
        launch.env.extend(tool_stage::launch(&rig.stage).env);
        launch.env.insert("COPY".into(), KEY.into());
        let driver = byok_worker::unpinned_pi_driver();
        let trees = ProcessTrees::open(&rig.stage.path("records")).unwrap();
        let runtime = (driver.runtime)(Arc::new(trees));
        let mut session = timeout(LONG, open(&*runtime, launch))
            .await
            .unwrap()
            .unwrap();
        let assert_dead = |actors: &[&str]| {
            let dead = || actors.iter().all(|actor| rig.stage.is_dead(actor));
            // Only Windows releases a lock later.
            if cfg!(windows) {
                rig.stage.until("the processes are gone", dead);
            }
            assert!(dead(), "a process of {actors:?} still runs");
        };

        let server = format!("{} >/dev/null 2>&1 &", tool_stage::run_actor("server"));
        let server = json!({"command": server});
        allow(&mut session, &questions, "bash", server).await;
        rig.stage
            .until("the server is up", || rig.stage.is_up("server"));
        let command = json!({"command": tool_stage::run_actor("parent")});
        for closes in [false, true] {
            let prompt = format!("use bash {command}");
            session.control.prompt(prompt.into()).await.unwrap();
            question(&questions).await.1.send(Verdict::Allow).unwrap();
            rig.stage
                .until("the child is up", || rig.stage.is_up("child"));
            if closes {
                session.control.close().await.unwrap();
                assert_dead(&["parent", "child", "server"]);
            } else {
                session.control.interrupt().await.unwrap();
            }
            let (_, end) = turn(&mut session.events).await;
            assert_eq!(end, TurnEnd::Interrupted);
            assert_dead(&["parent", "child"]);
            assert_eq!(rig.stage.is_dead("server"), closes);
            let env = fs::read_to_string(rig.stage.path("parent.env")).unwrap();
            assert!(!env.contains(KEY), "{env}");
            for actor in ["parent.pid", "child.pid"] {
                fs::remove_file(rig.stage.path(actor)).unwrap();
            }
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_tool_of_the_gateway_runs_while_it_has_the_grant() {
        let rig = Rig::new();
        let gateway = Gateway::open(Limits::default()).await.unwrap();
        let grants = Arc::new(OneGrant::new());
        let first = gateway.serve(Arc::new(Ask), grants.clone(), false);
        let first = first.unwrap();
        let mut launch = rig.launch_of(FAKE.into());
        launch.env.insert(stage::FAKE_PI.into(), "1".into());
        launch.mcp_servers = vec![first.address().clone()];
        let mut session = rig.open(launch.clone()).await.unwrap();
        for told in [ANSWER, REFUSAL] {
            let (events, end) = ask(&mut session, "ask").await;
            assert_eq!((&*text(&events), end), (told, TurnEnd::Completed));
            grants.revoke();
        }
        session.control.close().await.unwrap();

        // The driver compares the definitions too.
        let grants = Arc::new(OneGrant::new());
        let second = gateway.serve(Arc::new(Ask), grants, false);
        let second = second.unwrap();
        first.close().await;
        launch.mcp_servers = vec![second.address().clone()];
        launch.resume = Some(session.control.session_ref());
        let mut session = rig.open(launch).await.unwrap();
        let (events, _) = ask(&mut session, "ask").await;
        assert_eq!(text(&events), ANSWER);
        session.control.close().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn delivers_search_credentials_separately_and_pins_search_config() {
        const SEARCH_KEY: &str = "tvly-secret-9c21-0000000000";
        let rig = Rig::new();
        let mut launch = rig.launch_of(FAKE.into());
        launch.env.insert(stage::FAKE_PI.into(), "1".into());
        launch.provider_key = Some(ProviderKey::new(KEY.into()));
        let policy = WebSearch {
            route: SearchRoute::Tool(SearchToolBackend::Single {
                target: SearchToolTarget {
                    provider: SearchToolProvider::Tavily,
                    endpoint: None,
                    credential: None,
                },
                count: Some(5),
            }),
            max_searches: Some(2),
        };
        let mut search_keys = SearchKeys::default();
        search_keys.insert("tavily".into(), vec![ProviderKey::new(SEARCH_KEY.into())]);
        launch.search = Some(policy.clone());
        launch.search_keys = search_keys;

        let runtime = rig.runtime(&launch).await;
        probe(&runtime, launch.clone()).await.unwrap();
        let mut session = rig.open(launch.clone()).await.unwrap();
        let pi_json = fs::read_to_string(rig.stage.path("scratch/pi.json")).unwrap();
        assert!(pi_json.contains("\"search\""), "{pi_json}");
        assert!(!pi_json.contains(SEARCH_KEY), "{pi_json}");
        let (events, end) = ask(&mut session, "quote_search tavily").await;
        assert!(
            matches!(end, TurnEnd::Failed { ref message, .. } if message.contains("[redacted]") && !message.contains(SEARCH_KEY)),
            "{end:?} {events:?}"
        );
        let session_ref = session.control.session_ref();
        session.control.close().await.unwrap();
        assert_eq!(rig.stage.files_with(SEARCH_KEY), Vec::<String>::new());

        let mut resumed = launch.clone();
        resumed.resume = Some(session_ref);
        let session = rig.open(resumed.clone()).await.unwrap();
        session.control.close().await.unwrap();

        resumed.search = Some(WebSearch {
            route: SearchRoute::Tool(SearchToolBackend::Single {
                target: SearchToolTarget {
                    provider: SearchToolProvider::Tavily,
                    endpoint: None,
                    credential: None,
                },
                count: Some(3),
            }),
            max_searches: Some(2),
        });
        let refused = rig.open(resumed).await.unwrap_err();
        assert!(
            matches!(&refused, OpenError::NotResumable(reason) if reason.contains("another search configuration")),
            "{refused:?}"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn no_call_runs_after_an_interrupt_and_a_pi_that_hangs_ends() {
        let rig = Rig::new();
        let host = Host::start(&rig, plain(), Some("seen"));
        let (launch, questions) = launch(&rig, &host);
        let mut session = rig.open(launch).await.unwrap();
        session.control.prompt("late".into()).await.unwrap();
        until_text(&mut session.events).await;
        session.control.interrupt().await.unwrap();
        let (_, end) = turn(&mut session.events).await;
        assert_eq!(end, TurnEnd::Interrupted);
        assert!(
            questions.lock().await.try_recv().is_err(),
            "a late question"
        );
        assert_eq!(host.runs(), 0);

        session.control.prompt("hang".into()).await.unwrap();
        until_text(&mut session.events).await;
        session.control.interrupt().await.unwrap();
        let (_, end) = turn(&mut session.events).await;
        let hung = TurnEnd::Failed {
            message: "pi did not end the turn in time".into(),
            evidence: Evidence::Structured,
            class: FailureClass::Unknown,
        };
        assert_eq!(end, hung);
        assert_eq!(next(&mut session.events).await, None);
        session.control.close().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_resumed_session_runs_no_call_again_and_keeps_its_words() {
        let rig = Rig::new();
        let schema = json!({"type": "object", "properties": {}, "required": []});
        let host = Host::start(&rig, schema, Some("seen"));
        let (mut launch, questions) = launch(&rig, &host);
        launch.instructions = Some("call me Pi".into());
        let mut session = rig.open(launch.clone()).await.unwrap();
        let (_, end) = ask(&mut session, "die").await;
        assert!(matches!(end, TurnEnd::Failed { .. }), "{end:?}");
        session.control.close().await.unwrap();

        launch.resume = Some(session.control.session_ref());
        let mut session = rig.open(launch).await.unwrap();
        let (events, end) = ask(&mut session, "say hi").await;
        assert_eq!((text(&events).as_str(), end), ("hi", TurnEnd::Completed));
        session.control.close().await.unwrap();
        assert!(
            questions.lock().await.try_recv().is_err(),
            "a call ran again"
        );
        assert_eq!(host.runs(), 0);
        let config = fs::read(rig.stage.path("scratch/pi.json")).unwrap();
        let config: Value = serde_json::from_slice(&config).unwrap();
        assert_eq!(config["systemPrompt"], "call me Pi");

        let heard = fs::read_to_string(rig.stage.path(HEARD)).unwrap();
        let frames = heard
            .lines()
            .map(|line| -> Value { serde_json::from_str(line).unwrap() });
        let (mut words, mut discarded) = (Vec::new(), Vec::new());
        for frame in frames {
            assert_ne!(frame["type"], "resume_pending");
            assert_ne!(frame["type"], "resolve_external_tool");
            if frame["type"] == "configure_external_tools" {
                words.push(frame["tools"].to_string());
            }
            if frame["type"] == "discard_turn" {
                discarded.push(frame["turnId"].clone());
            }
        }
        assert_eq!(discarded, ["old"]);
        // The server turned them round in between.
        assert_eq!(words.first(), words.last());
        let tools: Vec<Value> = serde_json::from_str(&words[0]).unwrap();
        let tools = tools.iter().map(|tool| (&tool["name"], &tool["parallel"]));
        let (names, parallel): (Vec<_>, Vec<_>) = tools.unzip();
        assert_eq!(
            names,
            [
                "read",
                "bash",
                "edit",
                "write",
                "web_fetch",
                "todo",
                ASK,
                LOOK
            ]
        );
        assert_eq!(
            parallel,
            [true, false, false, false, true, false, false, true]
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn refuses_what_it_cannot_honor() {
        let rig = Rig::new();
        let host = Host::start(&rig, plain(), None);
        let (mut launch, _questions) = launch(&rig, &host);
        let began = rig.open(launch.clone()).await.unwrap();
        began.control.close().await.unwrap();

        let provider = provider(rig.model.url(""));
        for (option, provider) in [
            (
                "vendor",
                Provider {
                    vendor: Some("nobody".into()),
                    ..provider.clone()
                },
            ),
            (
                "cache_retention",
                Provider {
                    protocol: Protocol::OpenAiResponses,
                    cache_retention: Some(CacheRetention::Long),
                    ..provider.clone()
                },
            ),
        ] {
            launch.provider = Some(provider);
            let refused = rig.open(launch.clone()).await.unwrap_err();
            assert_eq!(refused, OpenError::Unsupported(option.into()));
        }

        launch.provider = Some(Provider {
            model: "next contract".into(),
            ..provider.clone()
        });
        let refused = rig.open(launch.clone()).await.unwrap_err();
        assert!(
            matches!(&refused, OpenError::Failed(reason) if reason.contains("another protocol")),
            "{refused}"
        );

        launch.provider = Some(provider.clone());
        launch.resume = Some(began.control.session_ref());
        let mut launches = [(); 6].map(|()| launch.clone());
        launches[0].resume = Some(SessionRef("0198c0de-0000-7000-8000-000000000000".into()));
        // Known before anybody claims the task.
        let runtime = rig.runtime(&launch).await;
        assert!(runtime.probe(launch.clone()).await.is_ok());
        let gone = runtime.probe(launches[0].clone()).await.unwrap_err();
        assert!(matches!(gone, OpenError::NotResumable(_)), "{gone}");
        let other = json!({"type": "object", "properties": {"new": {"type": "string"}}});
        launches[1].mcp_servers = vec![Host::start(&rig, other, None).server];
        launches[2].instructions = Some("be brief".into());
        let mut changed = [(); 3].map(|()| provider.clone());
        changed[0].model = "another".into();
        changed[1].base_url = rig.model.url("v1");
        changed[2].vendor = Some("anthropic".into());
        for (launch, provider) in launches[3..].iter_mut().zip(changed) {
            launch.provider = Some(provider);
        }
        for (launch, why) in launches.into_iter().zip([
            "no session 0198c0de",
            "other tools",
            "other instructions",
            "another `model`",
            "another `base_url`",
            "another `vendor`",
        ]) {
            let refused = rig.open(launch).await.unwrap_err();
            assert!(
                matches!(&refused, OpenError::NotResumable(reason) if reason.contains(why)),
                "{why}: {refused}"
            );
        }
    }
}

#[cfg(unix)]
mod on_unix {
    use super::*;
    use std::process::Command;

    fn lines(command: &mut Command) -> Vec<String> {
        let output = command.output().unwrap();
        let text = String::from_utf8_lossy(&output.stdout).into_owned();
        text.lines().map(|line| line.trim().to_owned()).collect()
    }

    fn worker(rig: &Rig) -> String {
        let path = rig.stage.path("byok-worker");
        let found = lines(Command::new("pgrep").arg("-f").arg(path));
        assert_eq!(found.len(), 1, "{found:?}");
        found[0].clone()
    }

    fn pi(rig: &Rig) -> String {
        let children = lines(Command::new("pgrep").args(["-P", &worker(rig)]));
        let is_pi = |pid: &String| args_and_env(pid).contains("--host-config");
        children.into_iter().find(is_pi).unwrap()
    }

    fn args_and_env(pid: &str) -> String {
        lines(Command::new("ps").args(["eww", "-o", "command=", "-p", pid])).concat()
    }

    fn kill(pid: &str) {
        let status = Command::new("kill").args(["-9", pid]).status().unwrap();
        assert!(status.success());
    }

    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "needs the path of a real pi-runtime in BYOK_TEST_PI"]
    async fn dies_in_a_turn_and_goes_on_after_a_resume() {
        let rig = Rig::new();
        let host = Host::start(&rig, plain(), None);
        let mut launch = rig.launch();
        launch.mcp_servers = vec![host.server];
        let mut session = rig.open(launch.clone()).await.unwrap();
        let (_, end) = ask(&mut session, "[[say one]]").await;
        assert_eq!(end, TurnEnd::Completed);
        session.control.prompt("[[endless]]".into()).await.unwrap();
        until_text(&mut session.events).await;
        kill(&pi(&rig));
        let (_, end) = turn(&mut session.events).await;
        let died = TurnEnd::Failed {
            message: "pi exited".into(),
            evidence: Evidence::Structured,
            class: FailureClass::RuntimeExited,
        };
        assert_eq!(end, died);
        assert_eq!(next(&mut session.events).await, None);
        let again = session.control.prompt("[[say hi]]".into()).await;
        assert_eq!(again, Err(ControlError::Closed));
        session.control.close().await.unwrap();

        launch.resume = Some(session.control.session_ref());
        let mut session = rig.open(launch).await.unwrap();
        let (events, end) = ask(&mut session, "[[recall]]").await;
        assert_eq!(end, TurnEnd::Completed);
        assert_eq!(text(&events), "say one, endless, recall");
        go_on(&rig.bodies());
        session.control.close().await.unwrap();
    }

    /// Either one call runs when pi dies, and pi has not handed over the other one, or both run.
    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "needs the path of a real pi-runtime in BYOK_TEST_PI"]
    async fn no_call_runs_again_after_a_resume() {
        for (prompt, runs) in [("ask", 1), ("look", 2)] {
            let rig = Rig::new();
            let mut host = Host::start(&rig, plain(), None);
            let (gate, questions) = gate();
            let mut launch = rig.launch();
            launch.provider = Some(provider(host.model.clone()));
            launch.mcp_servers = vec![host.server.clone()];
            launch.tool_gate = Some(gate);
            let mut session = rig.open(launch.clone()).await.unwrap();
            session.control.prompt(prompt.into()).await.unwrap();
            for _ in 0..runs {
                question(&questions).await.1.send(Verdict::Allow).unwrap();
            }
            let mut bodies = Vec::new();
            let mut heard = String::new();
            while host.runs() < runs || heard != "tools/call" {
                heard = host.hears().await;
                bodies.extend(serde_json::from_str(&heard));
            }
            kill(&pi(&rig));
            let (_, end) = turn(&mut session.events).await;
            assert!(matches!(end, TurnEnd::Failed { .. }), "{end:?}");
            session.control.close().await.unwrap();

            launch.resume = Some(session.control.session_ref());
            let mut session = rig.open(launch).await.unwrap();
            let (events, end) = ask(&mut session, "go on").await;
            assert_eq!((text(&events).as_str(), end), ("done", TurnEnd::Completed));
            while !heard.contains("go on") {
                heard = host.hears().await;
                bodies.extend(serde_json::from_str(&heard));
            }
            go_on(&bodies);
            assert_eq!(heard.matches(UNKNOWN).count(), runs, "{heard}");
            assert_eq!(heard.matches(NOT_EXECUTED).count(), 2 - runs, "{heard}");
            assert_eq!(host.runs(), runs);
            assert!(questions.lock().await.try_recv().is_err());
            session.control.close().await.unwrap();
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "needs the path of a real pi-runtime in BYOK_TEST_PI"]
    async fn does_not_outlive_a_worker_that_is_killed() {
        let rig = Rig::new();
        let mut session = rig.open(rig.launch()).await.unwrap();
        session.control.prompt("[[endless]]".into()).await.unwrap();
        until_text(&mut session.events).await;
        let pi = pi(&rig);
        kill(&worker(&rig));
        let (_, end) = turn(&mut session.events).await;
        assert!(matches!(end, TurnEnd::Failed { .. }), "{end:?}");
        session.control.close().await.unwrap();
        assert_eq!(args_and_env(&pi), "", "pi still runs");
    }

    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "needs the path of a real pi-runtime in BYOK_TEST_PI"]
    async fn the_key_reaches_the_provider_and_nothing_else() {
        const MARKER: &str = "sk-marker-7f3a-0000000000";
        let rig = Rig::new();
        let mut launch = rig.launch();
        launch.provider_key = Some(ProviderKey::new(MARKER.into()));
        let mut session = rig.open(launch).await.unwrap();
        let (mut events, end) = ask(&mut session, "[[say hi]]").await;
        assert_eq!(end, TurnEnd::Completed);
        // The provider quotes the key, and pi passes on only the status.
        let (more, end) = ask(&mut session, "[[quote]]").await;
        assert!(matches!(end, TurnEnd::Failed { .. }), "{end:?}");
        events.extend(more);
        assert!(!format!("{events:?} {end:?}").contains(MARKER));
        let asked = rig.model.asked();
        assert_eq!(asked.len(), 2);
        assert!(asked.iter().all(|(key, _)| key == MARKER));

        let pi = pi(&rig);
        for pid in [&worker(&rig), &pi] {
            let seen = args_and_env(pid);
            assert!(!seen.is_empty() && !seen.contains(MARKER), "{seen}");
        }
        assert_eq!(rig.stage.files_with(MARKER), Vec::<String>::new());
        // The worst moment to end, because nothing tidies up.
        kill(&pi);
        session.control.close().await.unwrap();
        assert_eq!(rig.stage.files_with(MARKER), Vec::<String>::new());
        // The search finds what is there.
        assert!(!rig.stage.files_with("test-model").is_empty());
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs the path of a real pi-runtime in BYOK_TEST_PI"]
async fn discovers_providers_and_models_through_worker() {
    const MARKER: &str = "sk-discover-9c4b-0000000000";
    let rig = Rig::new();
    let launch = rig.launch();
    let pi = launch.executable.clone().unwrap();
    let workers = Workers::open(rig.program(), &rig.stage.path("records")).unwrap();

    // 1. Built-in presets come directly from the pinned pi-runtime binary.
    let presets = workers
        .list_providers(pi.clone(), launch.env.clone())
        .await
        .unwrap();
    assert!(presets.len() >= 49, "got {} presets", presets.len());
    assert!(presets.iter().any(|p| {
        p.provider == "zai"
            && p.plan.as_deref() == Some("coding")
            && p.access == ProviderAccess::Api
    }));
    assert!(
        presets
            .iter()
            .any(|p| p.provider == "magpie" && p.access == ProviderAccess::Gateway)
    );
    assert!(
        presets
            .iter()
            .any(|p| p.provider == "ollama" && p.access == ProviderAccess::Local)
    );

    // A tampered binary is rejected before execution.
    let tampered = rig.stage.path("tampered-pi");
    fs::write(&tampered, b"not pi-runtime").unwrap();
    let refused = workers
        .list_providers(tampered, launch.env.clone())
        .await
        .unwrap_err();
    assert!(
        matches!(
            refused,
            OpenError::Unavailable(Unavailable {
                cause: UnavailableCause::Unrecognized,
                ..
            })
        ),
        "{refused:?}"
    );

    // 2. Local loopback HTTP server serving OpenAI /v1/models, a 401 quoting the key, and Ollama.
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let seen_auth = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
    let seen_auth_server = seen_auth.clone();
    let server = std::thread::spawn(move || {
        // Expect 4 requests: OpenAI 200, OpenAI 401, Ollama /api/tags, Ollama /api/show.
        for _ in 0..4 {
            let Ok((mut stream, _)) = listener.accept() else {
                break;
            };
            let mut reader = BufReader::new(stream.try_clone().unwrap());
            let mut request_line = String::new();
            reader.read_line(&mut request_line).unwrap();
            let path = request_line.split_whitespace().nth(1).unwrap_or("");
            let mut content_length = 0usize;
            loop {
                let mut header = String::new();
                reader.read_line(&mut header).unwrap();
                let trimmed = header.trim_end();
                if trimmed.is_empty() {
                    break;
                }
                if let Some((k, v)) = trimmed.split_once(':') {
                    if k.eq_ignore_ascii_case("authorization") {
                        seen_auth_server.lock().unwrap().push(v.trim().to_owned());
                    } else if k.eq_ignore_ascii_case("content-length") {
                        content_length = v.trim().parse().unwrap_or(0);
                    }
                }
            }
            if content_length > 0 {
                let mut body = vec![0_u8; content_length];
                let _ = reader.read_exact(&mut body);
            }
            let (status, body) = match path {
                "/v1/models" => (
                    "200 OK",
                    json!({
                        "data": [{
                            "id": "gpt-5.4",
                            "display_name": "GPT 5.4",
                            "context_window": 200_000,
                            "max_output_tokens": 32_768,
                            "tool_call": true,
                            "input_modalities": ["text", "image"],
                            "reasoning": true
                        }]
                    })
                    .to_string(),
                ),
                "/fail/models" => (
                    "401 Unauthorized",
                    json!({"error": format!("bad key {MARKER}")}).to_string(),
                ),
                "/api/tags" => (
                    "200 OK",
                    json!({"models": [{"name": "qwen3:32b", "model": "qwen3:32b"}]}).to_string(),
                ),
                "/api/show" => (
                    "200 OK",
                    json!({
                        "model_info": {
                            "general.architecture": "qwen3",
                            "qwen3.context_length": 65_536
                        },
                        "capabilities": ["completion", "tools", "vision", "thinking"]
                    })
                    .to_string(),
                ),
                other => ("404 Not Found", json!({"path": other}).to_string()),
            };
            let reply = format!(
                "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            stream.write_all(reply.as_bytes()).unwrap();
            stream.flush().unwrap();
        }
    });

    // Authenticated OpenAI-compatible discovery.
    let mut service = provider(format!("http://127.0.0.1:{port}/v1"));
    service.protocol = Protocol::OpenAiChat;
    service.vendor = None;
    let scratch = rig.stage.path("discover-scratch");
    fs::create_dir_all(&scratch).unwrap();
    let models = workers
        .list_models(
            pi.clone(),
            scratch.clone(),
            service.clone(),
            Some(ProviderKey::new(MARKER.into())),
            launch.env.clone(),
        )
        .await
        .unwrap();
    assert_eq!(
        models,
        vec![DiscoveredModel {
            id: "gpt-5.4".into(),
            name: Some("GPT 5.4".into()),
            context_window: Some(200_000),
            max_tokens: Some(32_768),
            supports_tools: Some(true),
            input_modalities: Some(vec!["text".into(), "image".into()]),
            supports_reasoning: Some(true),
            native_apis: Vec::new(),
            recommended: Some(Protocol::OpenAiChat),
        }]
    );
    assert_eq!(rig.stage.files_with(MARKER), Vec::<String>::new());
    assert!(is_empty(scratch.clone()));

    // 401 quoting the key fails cleanly without leaking the credential.
    let mut failing = service.clone();
    failing.base_url = format!("http://127.0.0.1:{port}/fail");
    let err = workers
        .list_models(
            pi.clone(),
            scratch.clone(),
            failing,
            Some(ProviderKey::new(MARKER.into())),
            launch.env.clone(),
        )
        .await
        .unwrap_err();
    assert!(
        matches!(&err, OpenError::Failed(reason) if reason.contains("HTTP 401") && !reason.contains(MARKER)),
        "{err:?}"
    );
    assert_eq!(
        *seen_auth.lock().unwrap(),
        vec![format!("Bearer {MARKER}"), format!("Bearer {MARKER}")]
    );

    // Anonymous Ollama discovery enriches /api/tags via /api/show.
    let mut ollama = service;
    ollama.vendor = Some("ollama".into());
    ollama.base_url = format!("http://127.0.0.1:{port}/v1");
    let local_models = workers
        .list_models(pi, scratch.clone(), ollama, None, launch.env.clone())
        .await
        .unwrap();
    assert_eq!(
        local_models,
        vec![DiscoveredModel {
            id: "qwen3:32b".into(),
            name: None,
            context_window: Some(65_536),
            max_tokens: None,
            supports_tools: Some(true),
            input_modalities: Some(vec!["text".into(), "image".into()]),
            supports_reasoning: Some(true),
            native_apis: Vec::new(),
            recommended: Some(Protocol::OpenAiChat),
        }]
    );
    assert!(is_empty(scratch));
    server.join().unwrap();
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs the path of a real pi-runtime in BYOK_TEST_PI"]
async fn delivers_pinned_skills_to_pi_without_touching_home() {
    const CANARY: &str = "SKILL-CANARY-M45";
    let rig = Rig::new();
    let mut launch = rig.launch();
    let skill_dir = launch.scratch.join("skills/0-review");
    fs::create_dir_all(&skill_dir).unwrap();
    fs::write(
        skill_dir.join("SKILL.md"),
        format!("---\nname: Code Review\ndescription: Review diffs\n---\n{CANARY}\n"),
    )
    .unwrap();
    launch.skills = vec![Skill {
        id: "review".into(),
        name: "Code Review".into(),
        dir: skill_dir,
    }];

    let mut session = rig.open(launch.clone()).await.unwrap();
    let (_, end) = ask(&mut session, "[[say one]]").await;
    assert_eq!(end, TurnEnd::Completed);
    let (_, end) = ask(&mut session, "[[say two]]").await;
    assert_eq!(end, TurnEnd::Completed);
    session.control.close().await.unwrap();

    // Resume in a fresh scratch directory with identical skill content: prompt cache stays intact.
    let fresh_scratch = rig.stage.path("scratch-resume");
    let fresh_skill_dir = fresh_scratch.join("skills/0-review");
    fs::create_dir_all(&fresh_skill_dir).unwrap();
    fs::write(
        fresh_skill_dir.join("SKILL.md"),
        format!("---\nname: Code Review\ndescription: Review diffs\n---\n{CANARY}\n"),
    )
    .unwrap();
    let mut resumed = launch.clone();
    resumed.scratch = fresh_scratch;
    resumed.resume = Some(session.control.session_ref());
    resumed.skills = vec![Skill {
        id: "review".into(),
        name: "Code Review".into(),
        dir: fresh_skill_dir.clone(),
    }];
    let mut session = rig.open(resumed.clone()).await.unwrap();
    let (_, end) = ask(&mut session, "[[say three]]").await;
    assert_eq!(end, TurnEnd::Completed);
    session.control.close().await.unwrap();

    let bodies = rig.bodies();
    assert_eq!(bodies.len(), 3);
    assert!(bodies[0].to_string().contains("## Code Review"));
    assert!(bodies[0].to_string().contains(CANARY));
    go_on(&bodies);
    assert!(is_empty(rig.stage.path("home")));

    // Resuming with changed skill content is refused.
    fs::write(
        fresh_skill_dir.join("SKILL.md"),
        "---\nname: Code Review\ndescription: Review diffs\n---\nCHANGED\n",
    )
    .unwrap();
    let refused = rig.open(resumed).await.unwrap_err();
    assert!(
        matches!(&refused, OpenError::NotResumable(reason) if reason.contains("other skills")),
        "{refused:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs the path of a real pi-runtime in BYOK_TEST_PI"]
async fn real_pi_todo_tool_passes_gate_and_emits_wire_progress() {
    use byok_wire::v9::event::{TodoProgress, todo_progress};

    let rig = Rig::new();
    let (gate, questions) = gate();
    let mut launch = rig.launch();
    launch.tool_gate = Some(gate);
    let mut session = rig.open(launch).await.unwrap();

    let batch_create = json!({
        "action": "create",
        "tasks": [
            {"subject": "Step 1"},
            {"subject": "Step 2"},
            {"subject": "Step 3"},
            {"subject": "Step 4"},
            {"subject": "Step 5"}
        ]
    });

    // Gate denial leaves todo state empty.
    session
        .control
        .prompt(format!("[[use todo {batch_create}]]").into())
        .await
        .unwrap();
    let (call, answer) = question(&questions).await;
    assert_eq!(call.name, "todo");
    answer
        .send(Verdict::Deny {
            reason: "todo denied".into(),
        })
        .unwrap();
    let (denied_events, end) = turn(&mut session.events).await;
    assert_eq!(end, TurnEnd::Completed);
    assert!(text(&denied_events).contains("todo denied"));

    let mut wire_events = Vec::new();
    for args in [
        json!({"action": "list"}),
        batch_create,
        json!({"action": "update", "id": 1, "status": "completed"}),
        json!({"action": "update", "id": 2, "status": "completed"}),
        json!({"action": "update", "id": 3, "status": "completed"}),
        json!({"action": "update", "id": 4, "status": "in_progress"}),
    ] {
        session
            .control
            .prompt(format!("[[use todo {args}]]").into())
            .await
            .unwrap();
        let (call, answer) = question(&questions).await;
        assert_eq!(call.name, "todo");
        answer.send(Verdict::Allow).unwrap();
        let (events, end) = turn(&mut session.events).await;
        assert_eq!(end, TurnEnd::Completed);
        if args["action"] == "list" {
            assert!(text(&events).contains("No tasks"), "{}", text(&events));
        }
        push_wire_tool_events(&mut wire_events, &events);
    }
    assert_eq!(
        todo_progress(&wire_events),
        Some(TodoProgress { done: 3, total: 5 })
    );
    // Provider requests never include host-private `details`.
    for body in rig.bodies() {
        assert!(!body.to_string().contains("externalToolResult"), "{body}");
    }
    session.control.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs the path of a real pi-runtime in BYOK_TEST_PI"]
async fn executes_tavily_tool_search_with_separate_startup_credential() {
    const MODEL_KEY: &str = "sk-model-search-test-0001";
    const SEARCH_KEY: &str = "tvly-search-test-9999";
    let rig = Rig::new();
    let seen_search_auth = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let auth_capture = seen_search_auth.clone();
    let server = std::thread::spawn(move || {
        for index in 0..3 {
            let (mut stream, _) = listener.accept().unwrap();
            let mut reader = BufReader::new(stream.try_clone().unwrap());
            let mut request_line = String::new();
            reader.read_line(&mut request_line).unwrap();
            let path = request_line.split_whitespace().nth(1).unwrap_or_default();
            let mut length = 0usize;
            let mut auth = String::new();
            loop {
                let mut line = String::new();
                if reader.read_line(&mut line).unwrap() <= 2 {
                    break;
                }
                if let Some((name, value)) = line.split_once(':') {
                    match name.to_ascii_lowercase().as_str() {
                        "content-length" => length = value.trim().parse().unwrap_or(0),
                        "authorization" => auth = value.trim().to_owned(),
                        _ => {}
                    }
                }
            }
            let mut body = vec![0; length];
            if length > 0 {
                reader.read_exact(&mut body).unwrap();
            }
            if path == "/tavily/search" {
                auth_capture.lock().unwrap().push(auth);
                let payload = json!({
                    "results": [{
                        "title": "Rust Lang",
                        "url": "https://www.rust-lang.org/",
                        "content": "A systems programming language."
                    }]
                })
                .to_string();
                let reply = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{payload}",
                    payload.len()
                );
                stream.write_all(reply.as_bytes()).unwrap();
                stream.flush().unwrap();
                continue;
            }
            let sse = if index == 0 {
                let chunk1 = json!({
                    "id": "c1",
                    "object": "chat.completion.chunk",
                    "created": 1,
                    "model": "test-model",
                    "choices": [{
                        "index": 0,
                        "delta": {
                            "role": "assistant",
                            "tool_calls": [{
                                "index": 0,
                                "id": "call-1",
                                "type": "function",
                                "function": {
                                    "name": "web_search",
                                    "arguments": "{\"query\":\"rust programming language\"}"
                                }
                            }]
                        },
                        "finish_reason": null
                    }]
                });
                let chunk2 = json!({
                    "id": "c1",
                    "object": "chat.completion.chunk",
                    "created": 1,
                    "model": "test-model",
                    "choices": [{ "index": 0, "delta": {}, "finish_reason": "tool_calls" }]
                });
                format!("data: {chunk1}\n\ndata: {chunk2}\n\ndata: [DONE]\n\n")
            } else {
                let body_str = String::from_utf8_lossy(&body);
                assert!(body_str.contains("Rust Lang"), "{body_str}");
                let chunk1 = json!({
                    "id": "c2",
                    "object": "chat.completion.chunk",
                    "created": 2,
                    "model": "test-model",
                    "choices": [{
                        "index": 0,
                        "delta": { "role": "assistant", "content": "search ok" },
                        "finish_reason": null
                    }]
                });
                let chunk2 = json!({
                    "id": "c2",
                    "object": "chat.completion.chunk",
                    "created": 2,
                    "model": "test-model",
                    "choices": [{ "index": 0, "delta": {}, "finish_reason": "stop" }]
                });
                format!("data: {chunk1}\n\ndata: {chunk2}\n\ndata: [DONE]\n\n")
            };
            let reply = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{sse}",
                sse.len()
            );
            stream.write_all(reply.as_bytes()).unwrap();
            stream.flush().unwrap();
        }
    });

    let mut launch = rig.launch();
    let mut model = provider(format!("http://127.0.0.1:{port}/v1"));
    model.protocol = Protocol::OpenAiChat;
    launch.provider = Some(model);
    launch.provider_key = Some(ProviderKey::new(MODEL_KEY.into()));
    launch.search = Some(WebSearch {
        route: SearchRoute::Tool(SearchToolBackend::Single {
            target: SearchToolTarget {
                provider: SearchToolProvider::Tavily,
                endpoint: Some(format!("http://127.0.0.1:{port}/tavily/search")),
                credential: None,
            },
            count: Some(3),
        }),
        max_searches: Some(2),
    });
    let mut search_keys = SearchKeys::default();
    search_keys.insert("tavily".into(), vec![ProviderKey::new(SEARCH_KEY.into())]);
    launch.search_keys = search_keys;

    let mut session = rig.open(launch).await.unwrap();
    let (events, end) = ask(&mut session, "search rust").await;
    assert_eq!(end, TurnEnd::Completed, "{events:?}");
    assert!(text(&events).contains("search ok"), "{events:?}");
    session.control.close().await.unwrap();
    server.join().unwrap();

    assert_eq!(
        *seen_search_auth.lock().unwrap(),
        vec![format!("Bearer {SEARCH_KEY}")]
    );
    assert_eq!(rig.stage.files_with(SEARCH_KEY), Vec::<String>::new());
}

#[test]
fn actor() {
    tool_stage::enter();
}
