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
    McpServer, OpenError, Protocol, Provider, ProviderAccess, ProviderKey, QuotaScope, Runtime,
    SearchKeys, SearchRoute, SearchToolBackend, SearchToolProvider, SearchToolTarget, Session,
    SessionRef, Skill, ToolCall, ToolGate, ToolText, TurnEnd, Unavailable, UnavailableCause,
    UserInput, Verdict, WebSearch, open, probe,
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
            Event::Text { .. }
            | Event::ResponseModel(_)
            | Event::Usage { .. }
            | Event::RateLimits(_)
            | Event::TurnEnded(_) => {}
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
        Self::with_result(
            rig,
            schema,
            answer.map(|answer| json!({"content": [{"type":"text", "text":answer}]})),
        )
    }

    fn with_result(rig: &Rig, schema: Value, answer: Option<Value>) -> Self {
        let answer = answer.map(Arc::new);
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
                let answer = answer.clone();
                std::thread::spawn(move || {
                    stage::model::to_the_end(stream, |stream| {
                        serve(stream, &schema, answer.as_deref(), &told, &file, &turned)
                    });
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
    answer: Option<&Value>,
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
                answer.clone()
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
    let manifest: Value = serde_json::from_str(include_str!("../src/pi/manifest.json")).unwrap();
    let version = manifest["version"].as_str().unwrap();
    assert_eq!(found.version.as_deref(), Some(version));

    #[cfg(target_os = "macos")]
    {
        let original = launch.executable.as_ref().unwrap();
        let original_bytes = fs::read(original).unwrap();
        let resigned = rig.stage.path("pi-resigned");
        fs::copy(original, &resigned).unwrap();
        let status = std::process::Command::new("/usr/bin/codesign")
            .args([
                "--force",
                "--options",
                "runtime",
                "--identifier",
                "com.aimpact.byok.pi-runtime.test",
                "--sign",
                "-",
            ])
            .arg(&resigned)
            .status()
            .unwrap();
        assert!(status.success(), "codesign re-sign failed");
        let resigned_bytes = fs::read(&resigned).unwrap();
        assert_ne!(
            original_bytes, resigned_bytes,
            "codesign did not mutate Mach-O bytes"
        );
        let mut ok_signed = launch.clone();
        ok_signed.executable = Some(resigned.clone());
        let found_signed = probe(&runtime, ok_signed.clone()).await.unwrap();
        assert_eq!(found_signed.version.as_deref(), Some(version));
        let session = open(&runtime, ok_signed).await.unwrap();
        session.control.close().await.unwrap();

        let tampered_signed = rig.stage.path("pi-tampered-signed");
        let mut bytes = resigned_bytes;
        bytes[0x4000] ^= 0x01;
        fs::write(&tampered_signed, bytes).unwrap();
        let status = std::process::Command::new("/usr/bin/codesign")
            .args(["--force", "--sign", "-"])
            .arg(&tampered_signed)
            .status()
            .unwrap();
        assert!(status.success(), "codesign tampered binary failed");
        let mut bad_signed = launch.clone();
        bad_signed.executable = Some(tampered_signed);
        for result in [
            probe(&runtime, bad_signed.clone()).await.map(drop),
            open(&runtime, bad_signed).await.map(drop),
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
async fn the_gate_decides_on_the_repaired_edit() {
    let rig = Rig::new();
    let (gate, questions) = gate();
    let mut launch = rig.launch();
    launch.tool_gate = Some(gate);
    let note = rig.stage.path("workspace/note");
    fs::write(&note, "old\n").unwrap();
    let mut session = rig.open(launch).await.unwrap();
    let raw = json!({"path":"note", "oldText":"old", "newText":"new"});
    let expected = json!({"path":"note","edits":[{"oldText":"old","newText":"new"}]});
    for allow in [false, true] {
        session
            .control
            .prompt(format!("[[use edit {raw}]]").into())
            .await
            .unwrap();
        let (call, answer) = tokio::select! {
            question = question(&questions) => question,
            done = turn(&mut session.events) => panic!("no approval request: {done:?}"),
        };
        assert_eq!(call.name, "edit");
        assert_eq!(
            serde_json::from_str::<Value>(&call.arguments).unwrap(),
            expected
        );
        assert_eq!(fs::read(&note).unwrap(), b"old\n");
        answer
            .send(if allow {
                Verdict::Allow
            } else {
                Verdict::Deny {
                    reason: "denied".into(),
                }
            })
            .unwrap();
        let (_, end) = turn(&mut session.events).await;
        assert_eq!(end, TurnEnd::Completed);
        assert_eq!(
            fs::read(&note).unwrap(),
            if allow { b"new\n" } else { b"old\n" }
        );
    }
    session.control.close().await.unwrap();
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
                "subagent",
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
async fn a_used_up_go_limit_has_its_scope_and_reset() {
    let rig = Rig::new();
    let mut launch = rig.launch();
    launch.provider.as_mut().unwrap().vendor = Some("opencode-go".into());
    let mut session = rig.open(launch).await.unwrap();
    let (_, end) = ask(&mut session, "[[go-limit weekly]]").await;
    let TurnEnd::Failed {
        class: FailureClass::Quota { resets_at, scope },
        ..
    } = end
    else {
        panic!("{end:?}");
    };
    assert_eq!(scope, Some(QuotaScope::Account));
    // `2027-01-04T00:00:00Z`, the form that the wire takes.
    let shape = resets_at
        .unwrap()
        .replace(|c: char| c.is_ascii_digit(), "0");
    assert_eq!(shape, "0000-00-00T00:00:00Z");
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
async fn effort_reaches_the_provider_in_its_own_format() {
    for (vendor, effort, field, expected) in [
        (
            "openai",
            Some("medium"),
            "reasoning_effort",
            json!("medium"),
        ),
        ("qwen", Some("high"), "enable_thinking", json!(true)),
        ("qwen", Some("off"), "enable_thinking", json!(false)),
        ("qwen", None, "enable_thinking", Value::Null),
    ] {
        let rig = Rig::new();
        let mut launch = rig.launch();
        launch.provider = Some(Provider {
            protocol: Protocol::OpenAiChat,
            vendor: Some(vendor.into()),
            ..provider(rig.model.url("v1"))
        });
        launch.effort = effort.map(str::to_owned);
        let mut session = rig.open(launch.clone()).await.unwrap();
        let (events, end) = ask(&mut session, "[[say hi]]").await;
        assert_eq!(end, TurnEnd::Completed, "{events:?}");
        assert!(
            matches!(events.last(), Some(Event::ResponseModel(id)) if id.as_str() == "served-snapshot"),
            "{events:?}"
        );
        assert_eq!(rig.bodies()[0]["model"], "test-model");
        session.control.close().await.unwrap();
        assert_eq!(rig.bodies()[0][field], expected, "{vendor} {effort:?}");
        if effort == Some("medium") {
            launch.resume = Some(session.control.session_ref());
            launch.effort = Some("low".into());
            assert!(matches!(
                rig.open(launch).await,
                Err(OpenError::NotResumable(_))
            ));
            assert_eq!(rig.bodies().len(), 1);
        }
    }
    let rig = Rig::new();
    let mut launch = rig.launch();
    launch.effort = Some("invented".into());
    assert!(matches!(
        rig.open(launch).await,
        Err(OpenError::Unsupported(_))
    ));
    assert!(rig.model.received().is_empty());
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs the path of a real pi-runtime in BYOK_TEST_PI"]
async fn temperature_reaches_the_provider_and_can_change_with_a_resume() {
    let rig = Rig::new();
    let mut launch = rig.launch();
    let values = [None, Some(0.0), Some(0.7), None];
    for value in values {
        launch.provider.as_mut().unwrap().temperature = value;
        let mut session = rig.open(launch.clone()).await.unwrap();
        let (events, end) = ask(&mut session, "[[say hi]]").await;
        assert_eq!(end, TurnEnd::Completed, "{events:?}");
        session.control.close().await.unwrap();
        launch.resume = Some(session.control.session_ref());
    }
    let sent: Vec<Option<f64>> = rig
        .bodies()
        .iter()
        .map(|body| body.get("temperature").map(|value| value.as_f64().unwrap()))
        .collect();
    assert_eq!(sent, values);

    // Only pi knows the range of the protocol, and its reason reaches the caller.
    launch.provider.as_mut().unwrap().temperature = Some(1.5);
    let refused = rig.open(launch).await.unwrap_err();
    assert!(
        matches!(&refused, OpenError::Failed(why) if why.contains("temperature must be between 0 and 1")),
        "{refused}"
    );
    assert_eq!(rig.bodies().len(), values.len());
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

    fn handoff_launch(rig: &Rig) -> Launch {
        let mut configured = rig.launch_of(FAKE.into());
        let command = tool_stage::launch(&rig.stage);
        configured.env.extend(command.env);
        configured.env.insert(stage::FAKE_PI.into(), "1".into());
        configured
            .env
            .insert("BYOK_TEST_BASH_HANDOFF".into(), "1".into());
        configured.without_asking = true;
        configured
    }

    fn handoff_prompt(command: &str, seconds: f64) -> UserInput {
        let arguments = json!({"command": command, "timeout": seconds});
        format!("handoff_bash {arguments}").into()
    }

    async fn handoff_observed(session: &mut Session) {
        timeout(
            Duration::from_secs(6),
            session.control.steer("take a new direction".into()),
        )
        .await
        .expect("steer did not wait for background Bash")
        .unwrap();
        let mut handed = false;
        loop {
            match next(&mut session.events).await.unwrap() {
                Event::ToolEnded {
                    output: Some(ToolText::Whole(text)),
                    failed: false,
                    ..
                } if text.contains("Bash continues in the background") => handed = true,
                Event::Text { delta } if delta == "steering took effect" => break,
                Event::TurnEnded(end) => panic!("early turn end: {end:?}"),
                Event::Text { .. }
                | Event::ToolStarted { .. }
                | Event::ToolEnded { .. }
                | Event::ResponseModel(_)
                | Event::Usage { .. }
                | Event::RateLimits(_) => {}
            }
        }
        assert!(handed);
    }

    fn captured_text(rig: &Rig) -> Option<String> {
        let files = fs::read_dir(rig.stage.path("scratch/overflow")).ok()?;
        // The worker writes another file first, which then gets the name of this one.
        let file = files
            .map(|file| file.unwrap().path())
            .find(|path| path.extension().is_some_and(|end| end == "txt"))?;
        Some(fs::read_to_string(file).unwrap())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn experimental_steer_keeps_the_bash_output_and_original_process() {
        let rig = Rig::new();
        let mut session = rig.open(handoff_launch(&rig)).await.unwrap();
        // More than the inline limit on both sides of the handoff. Use shell builtins so output order
        // and byte counts are fixed. The second write waits for the actual steer acknowledgement.
        let left = "printf 'a%.0s' {1..60000}";
        let right = "printf 'z%.0s' {1..60000}";
        let command = format!(
            "printf 'spawn\n' >>starts; {left}; touch ready; while [ ! -f proceed ]; do sleep 0.02; done; {right}"
        );
        session
            .control
            .prompt(handoff_prompt(&command, 15.0))
            .await
            .unwrap();
        rig.stage.until("Bash output before steer", || {
            rig.stage.path("workspace/ready").is_file()
        });
        handoff_observed(&mut session).await;
        assert!(captured_text(&rig).is_none());
        fs::write(rig.stage.path("workspace/proceed"), "").unwrap();
        rig.stage.until("the final output is saved", || {
            captured_text(&rig).is_some()
        });
        assert_eq!(
            captured_text(&rig).unwrap(),
            "a".repeat(60_000) + &"z".repeat(60_000)
        );
        assert_eq!(
            fs::read_to_string(rig.stage.path("workspace/starts")).unwrap(),
            "spawn\n"
        );
        session.control.interrupt().await.unwrap();
        let (_, end) = turn(&mut session.events).await;
        assert_eq!(end, TurnEnd::Interrupted);
        session.control.close().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn experimental_steer_uses_the_same_deadline_and_reaps_children() {
        let rig = Rig::new();
        let command = tool_stage::run_actor("parent");
        let mut session = rig.open(handoff_launch(&rig)).await.unwrap();
        let start = std::time::Instant::now();
        session
            .control
            .prompt(handoff_prompt(&command, 12.0))
            .await
            .unwrap();
        rig.stage
            .until("child spawned", || rig.stage.is_up("child"));
        // Give the initial clock an appreciable lead over a clock incorrectly reset on handoff.
        tokio::time::sleep(Duration::from_secs(5)).await;
        assert!(
            !rig.stage.is_dead("parent"),
            "setup did not reach the handoff in time"
        );
        handoff_observed(&mut session).await;
        timeout(Duration::from_secs(9), async {
            while !(rig.stage.is_dead("parent") && rig.stage.is_dead("child")) {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("tree did not end at the original Bash deadline");
        assert!(start.elapsed() >= Duration::from_secs(11));
        session.control.close().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn experimental_steer_keeps_bash_under_close_or_abort() {
        for close in [false, true] {
            let rig = Rig::new();
            let mut session = rig.open(handoff_launch(&rig)).await.unwrap();
            session
                .control
                .prompt(handoff_prompt(&tool_stage::run_actor("parent"), 30.0))
                .await
                .unwrap();
            rig.stage
                .until("child spawned", || rig.stage.is_up("child"));
            handoff_observed(&mut session).await;
            assert!(!rig.stage.is_dead("parent") && !rig.stage.is_dead("child"));
            if !close {
                session.control.interrupt().await.unwrap();
                let (_, end) = turn(&mut session.events).await;
                assert_eq!(end, TurnEnd::Interrupted);
                assert!(rig.stage.is_dead("parent") && rig.stage.is_dead("child"));
            }
            session.control.close().await.unwrap();
            assert!(rig.stage.is_dead("parent") && rig.stage.is_dead("child"));
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn experimental_steer_does_not_start_unapproved_bash() {
        let rig = Rig::new();
        let (gate, questions) = gate();
        let mut configured = handoff_launch(&rig);
        configured.tool_gate = Some(gate);
        configured.without_asking = false;
        configured.file_scope = Some(vec![FileRoot {
            path: configured.cwd.clone(),
            writable: false,
        }]);
        let mut session = rig.open(configured).await.unwrap();
        session
            .control
            .prompt(handoff_prompt("touch forbidden", 15.0))
            .await
            .unwrap();
        let (call, answer) = question(&questions).await;
        assert_eq!(call.name, "bash");
        let control = session.control.clone();
        let steer = tokio::spawn(async move { control.steer("keep it read only".into()).await });
        rig.stage
            .until("steer queued while approval is pending", || {
                fs::read_to_string(rig.stage.path(HEARD))
                    .is_ok_and(|heard| heard.contains("queue_message"))
            });
        answer
            .send(Verdict::Deny {
                reason: "not approved".into(),
            })
            .unwrap();
        timeout(LONG, steer).await.unwrap().unwrap().unwrap();
        session.control.interrupt().await.unwrap();
        let (events, end) = turn(&mut session.events).await;
        assert_eq!(end, TurnEnd::Interrupted);
        assert!(
            events
                .iter()
                .any(|event| matches!(event, Event::ToolEnded { failed: true, .. }))
        );
        assert!(!rig.stage.path("workspace/forbidden").exists());
        assert!(captured_text(&rig).is_none());
        session.control.close().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn experimental_steer_queued_during_approval_hands_off_after_spawn() {
        let rig = Rig::new();
        let (gate, questions) = gate();
        let mut configured = handoff_launch(&rig);
        configured.without_asking = false;
        configured.tool_gate = Some(gate);
        let mut session = rig.open(configured).await.unwrap();
        let command =
            "touch started; while [ ! -f proceed ]; do sleep 0.02; done; printf 'completed'";
        session
            .control
            .prompt(handoff_prompt(command, 20.0))
            .await
            .unwrap();
        let (call, answer) = question(&questions).await;
        assert_eq!(call.name, "bash");
        let control = session.control.clone();
        let steer = tokio::spawn(async move {
            control
                .steer("steer while waiting for approval".into())
                .await
        });
        // The fixture emits this text after its queue receipt, so the driver must already have
        // recorded the accepted steer when the gate opens.
        until_text(&mut session.events).await;
        assert!(!rig.stage.path("workspace/started").exists());
        answer.send(Verdict::Allow).unwrap();
        timeout(Duration::from_secs(10), steer)
            .await
            .expect("steer did not hand off approved Bash")
            .unwrap()
            .unwrap();
        rig.stage
            .until("Bash started under its original approval", || {
                rig.stage.path("workspace/started").is_file()
            });
        assert!(
            captured_text(&rig).is_none(),
            "Bash should still be waiting for release"
        );
        fs::write(rig.stage.path("workspace/proceed"), "").unwrap();
        rig.stage.until("the handed off Bash command finished", || {
            captured_text(&rig).is_some()
        });
        assert_eq!(captured_text(&rig).unwrap(), "completed");
        session.control.close().await.unwrap();
    }

    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread")]
    async fn experimental_steer_recovers_after_worker_death_without_replaying_bash() {
        let rig = Rig::new();
        let worker_link = rig.stage.path("byok-worker");
        std::os::unix::fs::symlink(FAKE, &worker_link).unwrap();
        let mut launch = handoff_launch(&rig);
        let workers = Workers::open(worker_link, &rig.stage.path("records")).unwrap();
        let runtime = workers
            .runtimes(launch.env.clone())
            .await
            .unwrap()
            .into_iter()
            .find(|r| r.descriptor().id.as_str() == "pi")
            .unwrap();
        let mut session = timeout(LONG, open(&runtime, launch.clone()))
            .await
            .unwrap()
            .unwrap();
        let command = format!(
            "printf 'spawn\n' >>starts; {}",
            tool_stage::run_actor("parent")
        );
        session
            .control
            .prompt(handoff_prompt(&command, 30.0))
            .await
            .unwrap();
        rig.stage
            .until("child spawned", || rig.stage.is_up("child"));
        handoff_observed(&mut session).await;
        let session_ref = session.control.session_ref();
        on_unix::kill(&on_unix::worker(&rig));
        let (_, end) = turn(&mut session.events).await;
        assert!(matches!(end, TurnEnd::Failed { .. }), "{end:?}");
        session.control.close().await.unwrap();
        assert!(rig.stage.is_dead("parent") && rig.stage.is_dead("child"));
        // A new attempt gets fresh scratch even though the durable Pi session is the same.
        launch.resume = Some(session_ref);
        launch.scratch = rig.stage.path("resumed");
        fs::create_dir(&launch.scratch).unwrap();
        let mut resumed = timeout(LONG, open(&runtime, launch))
            .await
            .unwrap()
            .unwrap();
        let (events, end) = ask(&mut resumed, "say new work").await;
        assert_eq!(end, TurnEnd::Completed);
        assert_eq!(text(&events), "new work");
        resumed.control.close().await.unwrap();
        assert_eq!(
            fs::read_to_string(rig.stage.path("workspace/starts")).unwrap(),
            "spawn\n"
        );
        let heard = fs::read_to_string(rig.stage.path(HEARD)).unwrap();
        assert_eq!(
            heard.matches("\"type\":\"discard_turn\"").count(),
            1,
            "{heard}"
        );
        assert_eq!(heard.matches("handoff_bash ").count(), 1, "{heard}");
    }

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

    fn last_mcp_result(rig: &Rig) -> Value {
        fs::read_to_string(rig.stage.path(HEARD))
            .unwrap()
            .lines()
            .rev()
            .map(|line| serde_json::from_str::<Value>(line).unwrap())
            .find(|frame| frame["type"] == "external_tool_response")
            .map(|mut frame| {
                assert!(frame["error"].is_null(), "{}", frame["error"]);
                frame["result"].take()
            })
            .unwrap()
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn spilled_mcp_text_stays_readable_and_read_only_in_the_worker() {
        // Both sessions use a real worker process. The fixture Pi subprocess scripts the calls.
        for scoped in [false, true] {
            let rig = Rig::new();
            // One long line in the scoped session. In the other, each block fits on its own.
            let body = format!("{KEY}{}", "界".repeat(if scoped { 21_000 } else { 11_000 }));
            let public = body.replace(KEY, "[redacted]");
            let extra = format!(
                "{}second text block",
                if scoped {
                    String::new()
                } else {
                    "ß".repeat(11_000)
                }
            );
            let structured = json!({"details": {"source": "local fixture"}});
            let host = Host::with_result(
                &rig,
                plain(),
                Some(json!({
                    "content": [{"type":"text", "text":body}, {"type":"text", "text":extra}],
                    "structuredContent": structured,
                    "isError": false,
                })),
            );
            let (mut launch, questions) = launch(&rig, &host);
            if scoped {
                launch.file_scope = Some(vec![FileRoot {
                    path: rig.stage.path("workspace"),
                    writable: true,
                }]);
            }
            let mut session = rig.open(launch).await.unwrap();
            let overflow = rig.stage.path("scratch").join("overflow");
            allow(&mut session, &questions, ASK, json!({})).await;
            let result = last_mcp_result(&rig);
            let shown = result["content"].to_string();
            assert_eq!(result["structuredContent"], structured);
            assert_eq!(result["isError"], false);
            let files: Vec<_> = fs::read_dir(&overflow)
                .unwrap()
                .map(|entry| entry.unwrap().path())
                .collect();
            assert_eq!(files.len(), 1);
            let path = &files[0];
            assert!(result["content"].as_array().unwrap().iter().any(|block| {
                block["text"]
                    .as_str()
                    .unwrap()
                    .contains(&path.display().to_string())
            }));
            assert!(!shown.contains(KEY));
            assert!(!shown.contains("second text block"));
            let whole = format!("{public}\n{extra}");
            assert_eq!(fs::read_to_string(path).unwrap(), whole);
            // The second identical call refers to the same stored file.
            allow(&mut session, &questions, ASK, json!({})).await;
            assert_eq!(last_mcp_result(&rig), result);
            assert_eq!(fs::read_dir(&overflow).unwrap().count(), 1);

            let first = allow(
                &mut session,
                &questions,
                "read",
                json!({"path": path, "limit": 1}),
            )
            .await;
            let (first, note) = first.split_once("\n\n[More overflow text.").unwrap();
            assert!(note.contains("offset=2"));
            let rest = allow(
                &mut session,
                &questions,
                "read",
                json!({"path": path, "offset": 2}),
            )
            .await;
            assert_eq!(format!("{first}{rest}"), whole);

            let denied = allow(
                &mut session,
                &questions,
                "write",
                json!({"path": path, "content": "change"}),
            )
            .await;
            assert!(denied.contains("read_only"), "{denied}");
            let outside = rig.stage.path("home/note");
            fs::write(&outside, "outside spill").unwrap();
            #[cfg(unix)]
            {
                let alias = rig.stage.path("workspace/alias");
                std::os::unix::fs::symlink(path, &alias).unwrap();
                let denied = allow(
                    &mut session,
                    &questions,
                    "write",
                    json!({"path": alias, "content": "change"}),
                )
                .await;
                assert!(
                    denied.contains("read_only") || denied.contains("symlink"),
                    "{denied}"
                );
                let planted = overflow.join("planted");
                std::os::unix::fs::symlink(&outside, &planted).unwrap();
                let refused =
                    allow(&mut session, &questions, "read", json!({"path": planted})).await;
                assert!(!refused.contains("outside spill"), "{refused}");
            }
            let escaped = overflow.join("../..").join("home/note");
            if scoped {
                let denied =
                    allow(&mut session, &questions, "read", json!({"path": escaped})).await;
                assert!(denied.contains("outside_scope"), "{denied}");
            }
            assert_eq!(fs::read_to_string(path).unwrap(), whole);
            #[cfg(unix)]
            {
                fs::remove_file(path).unwrap();
                std::os::unix::fs::symlink(&outside, path).unwrap();
                let refused = allow(&mut session, &questions, "read", json!({"path": path})).await;
                assert!(
                    !refused.is_empty() && !refused.contains("outside spill"),
                    "{refused}"
                );
            }
            assert_eq!(fs::read_to_string(outside).unwrap(), "outside spill");
            session.control.close().await.unwrap();
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_truncated_mcp_reply_keeps_captions_next_to_their_images() {
        let rig = Rig::new();
        let caption_a =
            json!({"type":"text", "text":"caption A", "annotations":{"audience":["assistant"]}});
        let image_a = json!({"type":"image", "mimeType":"image/png", "data":"iVBORw0KGgo="});
        let caption_b = json!({"type":"text", "text":"caption B", "annotations":{"priority":0.8}});
        let image_b = json!({"type":"image", "mimeType":"image/jpeg", "data":"/9j/4A=="});
        let long = format!("prefix {KEY} {} omitted-tail", "a".repeat(60 * 1024));
        let later = "later text";
        let host = Host::with_result(
            &rig,
            plain(),
            Some(json!({
                "content": [caption_a, image_a, caption_b, image_b, {"type":"text", "text":long},
                    {"type":"text", "text":later}],
            })),
        );
        let (mut launch, questions) = launch(&rig, &host);
        launch.images = true;
        let mut session = rig.open(launch).await.unwrap();
        allow(&mut session, &questions, ASK, json!({})).await;

        let result = last_mcp_result(&rig);
        let content = result["content"].as_array().unwrap();
        assert_eq!(content.len(), 5);
        assert_eq!(&content[..4], &[caption_a, image_a, caption_b, image_b]);
        let shown = content[4]["text"].as_str().unwrap();
        assert!(shown.starts_with("prefix [redacted] "));
        let (preview, note) = shown.split_once("\n\n[Output truncated.]").unwrap();
        assert!(preview.len() + "caption A\ncaption B\n".len() <= 50 * 1024);
        let path = fs::read_dir(rig.stage.path("scratch").join("overflow"))
            .unwrap()
            .next()
            .unwrap()
            .unwrap()
            .path();
        assert!(note.contains(&path.display().to_string()));
        assert_eq!(
            fs::read_to_string(path).unwrap(),
            format!(
                "caption A\ncaption B\n{}\n{later}",
                long.replace(KEY, "[redacted]")
            )
        );
        session.control.close().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_mcp_frame_over_the_transport_limit_never_spills() {
        let rig = Rig::new();
        let host = Host::with_result(
            &rig,
            plain(),
            Some(json!({
                "content": [{"type":"text", "text":"x".repeat(4 * 1024 * 1024)}],
            })),
        );
        let (launch, questions) = launch(&rig, &host);
        let mut session = rig.open(launch).await.unwrap();
        let refused = allow(&mut session, &questions, ASK, json!({})).await;
        assert!(refused.contains("more than 4194304 bytes"), "{refused}");
        assert!(!rig.stage.path("scratch/overflow").exists());
        session.control.close().await.unwrap();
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
        assert_eq!(names, ["read", "web_fetch", "todo", "subagent", ASK, LOOK]);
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
        launch.provider.as_mut().unwrap().temperature = Some(0.2);
        let mut session = rig.open(launch.clone()).await.unwrap();
        let (_, end) = ask(&mut session, "die").await;
        assert!(matches!(end, TurnEnd::Failed { .. }), "{end:?}");
        session.control.close().await.unwrap();
        let config = || -> Value {
            let config = fs::read(rig.stage.path("scratch/pi.json")).unwrap();
            serde_json::from_slice(&config).unwrap()
        };
        assert_eq!(config()["temperature"], 0.2);

        // A session does not keep its temperature, because it is not in the prefix of a request.
        launch.provider.as_mut().unwrap().temperature = None;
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
        let config = config();
        assert_eq!(config["systemPrompt"], "call me Pi");
        assert_eq!(config.get("temperature"), None);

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
                "subagent",
                ASK,
                LOOK
            ]
        );
        assert_eq!(
            parallel,
            [true, false, false, false, true, false, true, false, true]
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
        let mut invalid = launch.clone();
        invalid.effort = Some("unknown-level".into());
        assert!(matches!(
            rig.open(invalid).await,
            Err(OpenError::Unsupported(_))
        ));
        let mut launches = [(); 7].map(|()| launch.clone());
        launches[6].effort = Some("high".into());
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
            "another reasoning effort",
        ]) {
            let refused = rig.open(launch).await.unwrap_err();
            assert!(
                matches!(&refused, OpenError::NotResumable(reason) if reason.contains(why)),
                "{why}: {refused}"
            );
        }
    }

    fn subagent_launch(rig: &Rig) -> Launch {
        let mut launch = rig.launch_of(FAKE.into());
        launch.env.extend(tool_stage::launch(&rig.stage).env);
        launch.env.insert(stage::FAKE_PI.into(), "1".into());
        launch.provider_key = Some(ProviderKey::new(KEY.into()));
        launch
    }

    async fn ask_many(session: &mut Session, calls: Value) -> (Vec<Event>, Vec<Value>) {
        let (events, end) = ask(session, format!("use_many {calls}")).await;
        assert_eq!(end, TurnEnd::Completed, "{events:?}");
        let parsed: Vec<Value> = serde_json::from_str(&text(&events))
            .unwrap_or_else(|err| panic!("expected JSON array, got {:?}: {err}", text(&events)));
        (events, parsed)
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn subagents_run_in_parallel_extract_final_text_and_isolate_failures() {
        let rig = Rig::new();
        let mut launch = subagent_launch(&rig);
        launch.without_asking = true;
        let mut session = rig.open(launch).await.unwrap();

        // 1. Real 3-way barrier server: ONLY completes if all 3 subagents run concurrently.
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let barrier = Arc::new(Barrier::new(3));
        let server = std::thread::spawn(move || {
            let mut handles = Vec::new();
            for _ in 0..3 {
                let (mut stream, _) = listener.accept().unwrap();
                let barrier = barrier.clone();
                handles.push(std::thread::spawn(move || {
                    let mut reader = BufReader::new(stream.try_clone().unwrap());
                    let mut id = String::new();
                    reader.read_line(&mut id).unwrap();
                    barrier.wait();
                    writeln!(stream, "done-{}", id.trim()).unwrap();
                    stream.flush().unwrap();
                }));
            }
            for handle in handles {
                handle.join().unwrap();
            }
        });

        let calls = json!([
            {"tool": "subagent", "args": {"task": format!("barrier {}", json!({"addr": addr, "id": "a"})), "label": "worker-a"}},
            {"tool": "subagent", "args": {"task": format!("barrier {}", json!({"addr": addr, "id": "b"}))}},
            {"tool": "subagent", "args": {"task": format!("barrier {}", json!({"addr": addr, "id": "c"})), "label": "worker-c"}},
        ]);
        let (_, results) = ask_many(&mut session, calls).await;
        server.join().unwrap();
        assert_eq!(results.len(), 3);
        assert_eq!(results[0]["isError"], false);
        assert_eq!(results[0]["text"], "[subagent: worker-a]\ndone-a");
        assert_eq!(results[1]["isError"], false);
        assert_eq!(results[1]["text"], "done-b");
        assert_eq!(results[2]["isError"], false);
        assert_eq!(results[2]["text"], "[subagent: worker-c]\ndone-c");

        // 2. Final text extraction: after last tool call, fallback to all text, and empty placeholder.
        fs::write(rig.stage.path("workspace/info.txt"), "hello").unwrap();
        let after_calls = json!([
            {"tool": "subagent", "args": {"task": format!("after_tool {}", json!({
                "pre": "thinking before tool",
                "tool": "read",
                "args": {"path": "info.txt"},
                "post": "final answer after tool"
            }))}},
            {"tool": "subagent", "args": {"task": format!("after_tool {}", json!({
                "pre": "accumulated pre-tool answer",
                "tool": "read",
                "args": {"path": "info.txt"},
                "post": ""
            }))}},
            {"tool": "subagent", "args": {"task": "empty"}},
        ]);
        let (_, extracted) = ask_many(&mut session, after_calls).await;
        assert_eq!(extracted[0]["isError"], false);
        assert_eq!(extracted[0]["text"], "final answer after tool");
        assert_eq!(extracted[1]["isError"], false);
        assert_eq!(extracted[1]["text"], "accumulated pre-tool answer");
        assert_eq!(extracted[2]["isError"], false);
        assert!(
            extracted[2]["text"]
                .as_str()
                .unwrap()
                .contains("without text output"),
            "{}",
            extracted[2]
        );

        // 3. Failure isolation: model error, crash, and invalid args return isError=true without
        // disturbing healthy sibling subagents or failing the parent turn.
        let mixed = json!([
            {"tool": "subagent", "args": {"task": "say sibling-ok"}},
            {"tool": "subagent", "args": {
                "task": format!("fail_as {}", json!({
                    "error": "rate limit for (key)",
                    "failure": {"kind": "rate_limit", "httpStatus": 429}
                })),
                "label": "rate-limited"
            }},
            {"tool": "subagent", "args": {"task": "exit_now"}},
            {"tool": "subagent", "args": {"task": "say bad", "maxTurns": 99}},
        ]);
        let (_, mixed_res) = ask_many(&mut session, mixed).await;
        assert_eq!(mixed_res[0]["isError"], false);
        assert_eq!(mixed_res[0]["text"], "sibling-ok");
        assert_eq!(mixed_res[1]["isError"], true);
        let rate_err = mixed_res[1]["text"].as_str().unwrap();
        assert!(rate_err.contains("rate-limited"), "{rate_err}");
        assert!(rate_err.contains("class=rate_limited"), "{rate_err}");
        assert!(rate_err.contains("[redacted]"), "{rate_err}");
        assert!(!rate_err.contains(KEY), "{rate_err}");
        assert_eq!(mixed_res[2]["isError"], true);
        assert!(
            mixed_res[2]["text"]
                .as_str()
                .unwrap()
                .contains("class=runtime_exited"),
            "{}",
            mixed_res[2]
        );
        assert_eq!(mixed_res[3]["isError"], true);
        assert!(
            mixed_res[3]["text"]
                .as_str()
                .unwrap()
                .contains("class=invalid_request"),
            "{}",
            mixed_res[3]
        );

        session.control.close().await.unwrap();
        // Ephemeral subagent dirs must be removed once each subagent ends.
        let subagents_dir = rig.stage.path("scratch/subagents");
        assert!(
            !subagents_dir.exists() || is_empty(subagents_dir),
            "leftover subagent scratch directories"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn subagents_enforce_concurrency_cap_queue_limit_timeout_start_and_depth_one() {
        use std::sync::Condvar;
        use std::sync::atomic::AtomicUsize;

        let rig = Rig::new();
        let host = Host::start(&rig, plain(), Some("seen"));
        let mut launch = subagent_launch(&rig);
        launch.without_asking = true;
        launch.provider.as_mut().unwrap().temperature = Some(0.2);
        launch.instructions = Some("SECRET PARENT INSTRUCTIONS".into());
        launch.mcp_servers = vec![host.server.clone()];
        let mut session = rig.open(launch).await.unwrap();

        // 1. 6 parallel subagents -> peak concurrency strictly == 4 and all 6 complete.
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let active = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));
        let first_four = Arc::new(Barrier::new(4));
        let hits = Arc::new(AtomicUsize::new(0));
        let (a_srv, p_srv, h_srv) = (active.clone(), peak.clone(), hits.clone());
        let server = std::thread::spawn(move || {
            let mut handles = Vec::new();
            for index in 0..6 {
                let (mut stream, _) = listener.accept().unwrap();
                let (active, peak, hits, barrier) = (
                    a_srv.clone(),
                    p_srv.clone(),
                    h_srv.clone(),
                    first_four.clone(),
                );
                handles.push(std::thread::spawn(move || {
                    let cur = active.fetch_add(1, Ordering::SeqCst) + 1;
                    peak.fetch_max(cur, Ordering::SeqCst);
                    hits.fetch_add(1, Ordering::SeqCst);
                    let mut reader = BufReader::new(stream.try_clone().unwrap());
                    let mut id = String::new();
                    reader.read_line(&mut id).unwrap();
                    if index < 4 {
                        barrier.wait();
                        std::thread::sleep(Duration::from_millis(80));
                    } else {
                        std::thread::sleep(Duration::from_millis(30));
                    }
                    active.fetch_sub(1, Ordering::SeqCst);
                    writeln!(stream, "ok-{}", id.trim()).unwrap();
                    stream.flush().unwrap();
                }));
            }
            for h in handles {
                h.join().unwrap();
            }
        });
        let six_calls: Value = (0..6)
            .map(|i| {
                json!({
                    "tool": "subagent",
                    "args": {"task": format!("barrier {}", json!({"addr": addr, "id": format!("c{i}")}))}
                })
            })
            .collect();
        let (_, six_res) = ask_many(&mut session, six_calls).await;
        server.join().unwrap();
        assert_eq!(peak.load(Ordering::SeqCst), 4);
        assert_eq!(hits.load(Ordering::SeqCst), 6);
        assert!(six_res.iter().all(|r| r["isError"] == false), "{six_res:?}");

        // 2. 18 parallel subagents -> > 16 rejected immediately with deterministic error and zero
        // extra spawns.
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let reached = Arc::new(AtomicUsize::new(0));
        let gate_pair = Arc::new((std::sync::Mutex::new(false), Condvar::new()));
        let (r_srv, g_srv) = (reached.clone(), gate_pair.clone());
        let queue_server = std::thread::spawn(move || {
            let mut handles = Vec::new();
            for _ in 0..16 {
                let (mut stream, _) = listener.accept().unwrap();
                let (reached, gate_pair) = (r_srv.clone(), g_srv.clone());
                handles.push(std::thread::spawn(move || {
                    let count = reached.fetch_add(1, Ordering::SeqCst) + 1;
                    let mut reader = BufReader::new(stream.try_clone().unwrap());
                    let mut id = String::new();
                    reader.read_line(&mut id).unwrap();
                    if count <= 4 {
                        let (lock, cvar) = &*gate_pair;
                        let guard = lock.lock().unwrap();
                        drop(cvar.wait_while(guard, |open| !*open).unwrap());
                    }
                    writeln!(stream, "q-{}", id.trim()).unwrap();
                    stream.flush().unwrap();
                }));
            }
            for h in handles {
                h.join().unwrap();
            }
        });
        let eighteen_calls: Value = (0..18)
            .map(|i| {
                json!({
                    "tool": "subagent",
                    "args": {"task": format!("barrier {}", json!({"addr": addr, "id": format!("q{i}")}))}
                })
            })
            .collect();
        session
            .control
            .prompt(format!("use_many {eighteen_calls}").into())
            .await
            .unwrap();
        // Wait until the 2 overflow errors have been emitted AND all 4 active slots have reached
        // the server before releasing the gate.
        let mut early_events = Vec::new();
        let mut queue_errors = 0usize;
        while queue_errors < 2 {
            let ev = next(&mut session.events).await.unwrap();
            if let Event::ToolEnded {
                failed: true,
                output: Some(ToolText::Whole(ref text)),
                ..
            } = ev
                && text
                    .contains("subagent queue limit exceeded: at most 16 in-flight (4 concurrent)")
            {
                queue_errors += 1;
            }
            early_events.push(ev);
        }
        rig.stage
            .until("all 4 active subagents reached server", || {
                reached.load(Ordering::SeqCst) == 4
            });
        // Give any mistakenly-admitted 5th call a moment to appear; concurrency must stay == 4.
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(reached.load(Ordering::SeqCst), 4);
        // Release the held slots so the 16 admitted subagents complete cleanly.
        {
            let (lock, cvar) = &*gate_pair;
            *lock.lock().unwrap() = true;
            cvar.notify_all();
        }
        let (mut rest_events, end) = turn(&mut session.events).await;
        assert_eq!(end, TurnEnd::Completed);
        early_events.append(&mut rest_events);
        queue_server.join().unwrap();
        assert_eq!(reached.load(Ordering::SeqCst), 16);
        let parsed: Vec<Value> = serde_json::from_str(&text(&early_events)).unwrap();
        assert_eq!(parsed.iter().filter(|r| r["isError"] == false).count(), 16);
        assert_eq!(parsed.iter().filter(|r| r["isError"] == true).count(), 2);

        // 3. Timeout starts AFTER acquiring permit (not while queued), and fires once running.
        // Use a ToolGate on a fresh session so calls t0..t3 deterministically occupy all 4 slots
        // BEFORE t4 (`timeoutSeconds: 1`) is approved and enters the FIFO queue.
        let qt_rig = Rig::new();
        let (qt_gate, qt_questions) = gate();
        let mut qt_launch = subagent_launch(&qt_rig);
        qt_launch.without_asking = true;
        qt_launch.tool_gate = Some(qt_gate);
        let mut qt_session = qt_rig.open(qt_launch).await.unwrap();

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let held = Arc::new(AtomicUsize::new(0));
        let release_pair = Arc::new((std::sync::Mutex::new(false), Condvar::new()));
        let (held_srv, rel_srv) = (held.clone(), release_pair.clone());
        let timer_server = std::thread::spawn(move || {
            let mut handles = Vec::new();
            for _ in 0..5 {
                let (mut stream, _) = listener.accept().unwrap();
                let (held, release_pair) = (held_srv.clone(), rel_srv.clone());
                handles.push(std::thread::spawn(move || {
                    let mut reader = BufReader::new(stream.try_clone().unwrap());
                    let mut id = String::new();
                    reader.read_line(&mut id).unwrap();
                    let id = id.trim().to_owned();
                    if id != "t4" {
                        held.fetch_add(1, Ordering::SeqCst);
                        let (lock, cvar) = &*release_pair;
                        let guard = lock.lock().unwrap();
                        drop(cvar.wait_while(guard, |open| !*open).unwrap());
                    }
                    writeln!(stream, "ok-{id}").unwrap();
                    stream.flush().unwrap();
                }));
            }
            for h in handles {
                h.join().unwrap();
            }
        });
        let queued_timeout_calls: Value = (0..5)
            .map(|i| {
                json!({
                    "tool": "subagent",
                    "args": {
                        "task": format!("barrier {}", json!({"addr": addr, "id": format!("t{i}")})),
                        "timeoutSeconds": if i == 4 { 1 } else { 30 }
                    }
                })
            })
            .collect();
        qt_session
            .control
            .prompt(format!("use_many {queued_timeout_calls}").into())
            .await
            .unwrap();
        let mut t4_answer = None;
        for _ in 0..5 {
            let (call, answer) = question(&qt_questions).await;
            assert_eq!(call.name, "subagent");
            let parsed_args: Value = serde_json::from_str(&call.arguments).unwrap();
            if parsed_args["timeoutSeconds"] == 1 {
                t4_answer = Some(answer);
            } else {
                answer.send(Verdict::Allow).unwrap();
            }
        }
        qt_rig
            .stage
            .until("all 4 slots occupied before queuing t4", || {
                held.load(Ordering::SeqCst) == 4
            });
        // Now approve t4 (`timeoutSeconds: 1`): it must wait in the FIFO queue for > 1s without timing out.
        t4_answer.unwrap().send(Verdict::Allow).unwrap();
        tokio::time::sleep(Duration::from_millis(1250)).await;
        {
            let (lock, cvar) = &*release_pair;
            *lock.lock().unwrap() = true;
            cvar.notify_all();
        }
        let (qt_events, qt_end) = turn(&mut qt_session.events).await;
        assert_eq!(qt_end, TurnEnd::Completed);
        timer_server.join().unwrap();
        let qt_res: Vec<Value> = serde_json::from_str(&text(&qt_events)).unwrap();
        assert!(
            qt_res.iter().all(|r| r["isError"] == false),
            "queued subagent timed out before starting: {qt_res:?}"
        );
        qt_session.control.close().await.unwrap();

        let (_, timed_out) = ask_many(
            &mut session,
            json!([{"tool": "subagent", "args": {"task": "hang", "timeoutSeconds": 1}}]),
        )
        .await;
        assert_eq!(timed_out[0]["isError"], true);
        let msg = timed_out[0]["text"].as_str().unwrap();
        assert!(
            msg.contains("class=limit_reached") && msg.contains("timed out after 1 seconds"),
            "{msg}"
        );

        // 4. Depth = 1, static system prompt isolation, unique sessionId, maxTurns, no search/skills,
        // and structural rejection of subagent/todo/byokagentresult/byokagentmessage.
        let (_, inspected) = ask_many(
            &mut session,
            json!([{"tool": "subagent", "args": {"task": "inspect", "maxTurns": 7}}]),
        )
        .await;
        assert_eq!(inspected[0]["isError"], false);
        let info: Value = serde_json::from_str(inspected[0]["text"].as_str().unwrap()).unwrap();
        assert_ne!(info["sessionId"], session.control.session_ref().0);
        assert_eq!(info["maxTurns"], 7);
        assert_eq!(info["temperature"], 0.2);
        assert_eq!(info["search"], false);
        assert_eq!(info["hasSearch"], false);
        assert_eq!(info["hasSkills"], false);
        assert_eq!(info["hasSearchKeys"], false);
        assert_eq!(info["hasKey"], true);
        let sys = info["systemPrompt"].as_str().unwrap();
        assert!(sys.contains("ephemeral subagent"), "{sys}");
        assert!(!sys.contains("SECRET PARENT INSTRUCTIONS"), "{sys}");
        let sub_tools: Vec<&str> = info["activeTools"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v.as_str().unwrap())
            .collect();
        assert!(!sub_tools.contains(&"subagent"), "{sub_tools:?}");
        assert!(!sub_tools.contains(&"todo"), "{sub_tools:?}");
        assert!(sub_tools.contains(&ASK), "{sub_tools:?}");

        for forbidden in [
            ("subagent", json!({"task": "say nested"})),
            ("todo", json!({"action": "list"})),
            ("mcp__byokagentresult__submit_result", json!({})),
            ("mcp__byokagentmessage__send_agent_message", json!({})),
        ] {
            let (_, res) = ask_many(
                &mut session,
                json!([{"tool": "subagent", "args": {"task": format!("use {} {}", forbidden.0, forbidden.1)}}]),
            )
            .await;
            assert_eq!(res[0]["isError"], false);
            assert!(
                res[0]["text"]
                    .as_str()
                    .unwrap()
                    .contains("not available inside a subagent"),
                "{}: {}",
                forbidden.0,
                res[0]
            );
        }

        session.control.close().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn subagents_enforce_tool_gate_read_only_without_asking_and_file_scope() {
        // 1. Parent ToolGate gates parent `subagent` call BEFORE enqueue AND every tool inside subagent.
        let rig = Rig::new();
        let host = Host::start(&rig, plain(), Some("seen"));
        let (mut launch_cfg, questions) = launch(&rig, &host);
        launch_cfg.env.extend(tool_stage::launch(&rig.stage).env);
        launch_cfg.file_scope = Some(vec![FileRoot {
            path: rig.stage.path("workspace"),
            writable: true,
        }]);
        let mut session = rig.open(launch_cfg).await.unwrap();

        // Deny parent `subagent` call at gate: child never spawns and nothing runs.
        let marker_file = rig.stage.path("workspace/should_not_exist.txt");
        let denied_call = json!([{"tool": "subagent", "args": {
            "task": format!("use write {}", json!({"path": "should_not_exist.txt", "content": "nope"}))
        }}]);
        session
            .control
            .prompt(format!("use_many {denied_call}").into())
            .await
            .unwrap();
        let (call, answer) = question(&questions).await;
        assert_eq!(call.name, "subagent");
        answer
            .send(Verdict::Deny {
                reason: "subagent denied by gate".into(),
            })
            .unwrap();
        let (events, end) = turn(&mut session.events).await;
        assert_eq!(end, TurnEnd::Completed);
        let parsed: Vec<Value> = serde_json::from_str(&text(&events)).unwrap();
        assert_eq!(parsed[0]["isError"], true);
        assert_eq!(parsed[0]["text"], "subagent denied by gate");
        assert!(!marker_file.exists());

        // Allow parent `subagent`, then deny subagent's internal `write`, `bash`, and `mcp__host__ask`.
        for (inner_tool, inner_args) in [
            ("write", json!({"path": "blocked.txt", "content": "x"})),
            ("bash", json!({"command": "echo hi > blocked_bash.txt"})),
            (ASK, json!({"text": "hi"})),
        ] {
            let sub_task = format!("use {inner_tool} {inner_args}");
            session
                .control
                .prompt(
                    format!(
                        "use_many {}",
                        json!([{"tool": "subagent", "args": {"task": sub_task}}])
                    )
                    .into(),
                )
                .await
                .unwrap();
            let (parent_call, parent_answer) = question(&questions).await;
            assert_eq!(parent_call.name, "subagent");
            parent_answer.send(Verdict::Allow).unwrap();

            let (inner_call, inner_answer) = question(&questions).await;
            assert_eq!(inner_call.name, inner_tool);
            inner_answer
                .send(Verdict::Deny {
                    reason: format!("denied {inner_tool}"),
                })
                .unwrap();
            let (events, end) = turn(&mut session.events).await;
            assert_eq!(end, TurnEnd::Completed);
            assert!(text(&events).contains(&format!("denied {inner_tool}")));
        }
        assert!(!rig.stage.path("workspace/blocked.txt").exists());
        assert!(!rig.stage.path("workspace/blocked_bash.txt").exists());
        assert_eq!(host.runs(), 0);

        // Allow subagent `write` outside `file_scope` AND symlink escape -> both refused.
        #[cfg(unix)]
        std::os::unix::fs::symlink(
            rig.stage.path("home"),
            rig.stage.path("workspace/escape_link"),
        )
        .unwrap();
        let scope_paths = if cfg!(unix) {
            vec!["../home/outside.txt", "escape_link/outside.txt"]
        } else {
            vec!["../home/outside.txt"]
        };
        for target in scope_paths {
            let sub_task = format!("use write {}", json!({"path": target, "content": "escape"}));
            session
                .control
                .prompt(
                    format!(
                        "use_many {}",
                        json!([{"tool": "subagent", "args": {"task": sub_task}}])
                    )
                    .into(),
                )
                .await
                .unwrap();
            question(&questions).await.1.send(Verdict::Allow).unwrap();
            let (inner_call, inner_answer) = question(&questions).await;
            assert_eq!(inner_call.name, "write");
            inner_answer.send(Verdict::Allow).unwrap();
            let (events, end) = turn(&mut session.events).await;
            assert_eq!(end, TurnEnd::Completed);
            assert!(
                text(&events).contains("file_scope_denied:"),
                "{target}: {}",
                text(&events)
            );
        }
        assert!(is_empty(rig.stage.path("home")));

        // Writable parent narrowed with `readOnly: true` -> ONLY `read` + `web_fetch`, ZERO MCP tools!
        session
            .control
            .prompt(
                format!(
                    "use_many {}",
                    json!([
                        {"tool": "subagent", "args": {"task": "inspect", "readOnly": true}},
                        {"tool": "subagent", "args": {"task": format!("use {ASK} {{}}"), "readOnly": true}},
                    ])
                )
                .into(),
            )
            .await
            .unwrap();
        // Approve both parent `subagent` calls plus the inner hallucinated `ASK` gate check.
        let mut saw_subagents = 0;
        let mut inner_ask_allowed = false;
        while saw_subagents < 2 || !inner_ask_allowed {
            let (call, answer) = question(&questions).await;
            if call.name == "subagent" {
                saw_subagents += 1;
            } else if call.name == ASK {
                inner_ask_allowed = true;
            }
            answer.send(Verdict::Allow).unwrap();
        }
        let (events, end) = turn(&mut session.events).await;
        assert_eq!(end, TurnEnd::Completed);
        let parsed: Vec<Value> = serde_json::from_str(&text(&events)).unwrap();
        let info: Value = serde_json::from_str(parsed[0]["text"].as_str().unwrap()).unwrap();
        assert_eq!(info["activeTools"], json!(["read", "web_fetch"]));
        assert!(
            parsed[1]["text"]
                .as_str()
                .unwrap()
                .contains("there is no such tool"),
            "{}",
            parsed[1]
        );
        assert_eq!(host.runs(), 0);
        session.control.close().await.unwrap();

        // 2. Read-only parent (`launch.read_only = true`): subagent omits write tools and rejects `readOnly: false`.
        let rig = Rig::new();
        let host = Host::start(&rig, plain(), Some("seen"));
        let mut ro_launch = subagent_launch(&rig);
        ro_launch.read_only = true;
        ro_launch.mcp_servers = vec![host.server.clone()];
        let mut ro_session = rig.open(ro_launch).await.unwrap();
        let (_, ro_res) = ask_many(
            &mut ro_session,
            json!([
                {"tool": "subagent", "args": {"task": "inspect"}},
                {"tool": "subagent", "args": {"task": "say nope", "readOnly": false}},
            ]),
        )
        .await;
        assert_eq!(ro_res[0]["isError"], false);
        let ro_info: Value = serde_json::from_str(ro_res[0]["text"].as_str().unwrap()).unwrap();
        assert_eq!(
            ro_info["activeTools"],
            json!([ASK, LOOK, "read", "web_fetch"])
        );
        assert_eq!(ro_res[1]["isError"], true);
        assert!(
            ro_res[1]["text"].as_str().unwrap().contains("readOnly"),
            "{}",
            ro_res[1]
        );
        ro_session.control.close().await.unwrap();

        // 3. `Launch::without_asking` inheritance (PR #291): subagent honors `without_asking = false`!
        for without_asking in [false, true] {
            let rig = Rig::new();
            let mut launch = subagent_launch(&rig);
            launch.without_asking = without_asking;
            let mut session = rig.open(launch).await.unwrap();
            let calls = json!([
                {"tool": "subagent", "args": {"task": format!("use bash {}", json!({"command": "echo sub | tee ../home/sub_ran"}))}},
                {"tool": "subagent", "args": {"task": format!("use write {}", json!({"path": "../home/sub_outside", "content": "x"}))}},
                {"tool": "subagent", "args": {"task": format!("use write {}", json!({"path": "inside.txt", "content": "ok"}))}},
            ]);
            let (_, res) = ask_many(&mut session, calls).await;
            let refusal = "The user of this device does not let agents";
            assert_eq!(
                res[0]["text"].as_str().unwrap().starts_with(refusal),
                !without_asking,
                "{}",
                res[0]
            );
            assert_eq!(
                res[1]["text"].as_str().unwrap().starts_with(refusal),
                !without_asking,
                "{}",
                res[1]
            );
            assert_eq!(rig.stage.path("home/sub_ran").exists(), without_asking);
            assert_eq!(rig.stage.path("home/sub_outside").exists(), without_asking);
            // Writing inside `cwd` works even when `without_asking = false`.
            assert_eq!(
                fs::read_to_string(rig.stage.path("workspace/inside.txt")).unwrap(),
                "ok"
            );
            session.control.close().await.unwrap();
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn subagents_clean_up_all_trees_on_interrupt_and_close_within_budget() {
        let rig = Rig::new();
        let mut launch = subagent_launch(&rig);
        launch.without_asking = true;
        // Run driver directly in-process (without outer `byok-device` killing the worker) so this
        // test proves `byok-worker` itself reaps every subagent and bash grandchild (I8).
        let driver = byok_worker::unpinned_pi_driver();
        let trees = ProcessTrees::open(&rig.stage.path("records")).unwrap();
        let runtime = (driver.runtime)(Arc::new(trees));
        let mut session = timeout(LONG, open(&*runtime, launch))
            .await
            .unwrap()
            .unwrap();

        let assert_dead = |actors: &[&str]| {
            let dead = || actors.iter().all(|actor| rig.stage.is_dead(actor));
            if cfg!(windows) {
                rig.stage.until("subagent actors are gone", dead);
            }
            assert!(dead(), "a process of {actors:?} still runs");
        };

        // 1. Interrupt with running subagent + bash child/grandchild -> all dead before TurnEnded,
        // and session stays usable for the next turn.
        let sub_bash = json!([
            {"tool": "subagent", "args": {"task": format!("appear_and_bash {}", json!({
                "actor": "sub_int",
                "command": tool_stage::run_actor("parent")
            }))}}
        ]);
        session
            .control
            .prompt(format!("use_many {sub_bash}").into())
            .await
            .unwrap();
        rig.stage.until("subagent and bash grandchild are up", || {
            rig.stage.is_up("sub_int") && rig.stage.is_up("parent") && rig.stage.is_up("child")
        });
        session.control.interrupt().await.unwrap();
        let (_, end) = turn(&mut session.events).await;
        assert_eq!(end, TurnEnd::Interrupted);
        assert_dead(&["sub_int", "parent", "child"]);
        assert!(
            !rig.stage.path("scratch/subagents").exists()
                || is_empty(rig.stage.path("scratch/subagents"))
        );

        let (events, end) = ask(&mut session, "say still-alive").await;
        assert_eq!(
            (text(&events).as_str(), end),
            ("still-alive", TurnEnd::Completed)
        );

        // 2. Concurrent close with 4 hanging `freeze` subagents (ignoring EOF!) + 2 queued calls:
        // must finish inside `CLOSE_WITHIN = 4s`, kill all 4 active subagents, and never spawn the
        // 2 queued calls.
        let freeze_calls: Value = (0..6)
            .map(|i| json!({"tool": "subagent", "args": {"task": format!("freeze sub_f{i}")}}))
            .collect();
        session
            .control
            .prompt(format!("use_many {freeze_calls}").into())
            .await
            .unwrap();
        let names: Vec<String> = (0..6).map(|i| format!("sub_f{i}")).collect();
        rig.stage.until("4 frozen subagents are up", || {
            names.iter().filter(|name| rig.stage.is_up(name)).count() == 4
        });
        let active: Vec<&str> = names
            .iter()
            .filter(|name| rig.stage.is_up(name))
            .map(String::as_str)
            .collect();
        let queued: Vec<&str> = names
            .iter()
            .filter(|name| !rig.stage.is_up(name))
            .map(String::as_str)
            .collect();
        assert_eq!(active.len(), 4);
        assert_eq!(queued.len(), 2);
        let started = std::time::Instant::now();
        session.control.close().await.unwrap();
        let elapsed = started.elapsed();
        assert!(
            elapsed < Duration::from_secs(4),
            "concurrent close took too long: {elapsed:?}"
        );
        assert_dead(&active);
        for name in queued {
            assert!(!rig.stage.is_up(name), "queued subagent {name} spawned");
        }
        assert!(
            !rig.stage.path("scratch/subagents").exists()
                || is_empty(rig.stage.path("scratch/subagents"))
        );
    }

    /// Regression for I8 finding #1: when a subagent `pi-runtime` exits while its `bash` tool is
    /// still actively running inside `sub_tools`, teardown must stop & prove the `bash` tree dead
    /// before releasing the concurrency slot.
    #[tokio::test(flavor = "multi_thread")]
    async fn subagent_exit_while_bash_runs_still_reaps_bash_and_releases_slot() {
        let rig = Rig::new();
        let mut launch = subagent_launch(&rig);
        launch.without_asking = true;
        let driver = byok_worker::unpinned_pi_driver();
        let trees = ProcessTrees::open(&rig.stage.path("records")).unwrap();
        let runtime = (driver.runtime)(Arc::new(trees));
        let mut session = timeout(LONG, open(&*runtime, launch))
            .await
            .unwrap()
            .unwrap();

        let call = json!([
            {"tool": "subagent", "args": {"task": format!("bash_then_exit {}", json!({
                "waitActor": "parent",
                "command": tool_stage::run_actor("parent")
            }))}}
        ]);
        let (_, res) = ask_many(&mut session, call).await;
        assert_eq!(res[0]["isError"], true);
        assert!(
            res[0]["text"]
                .as_str()
                .unwrap()
                .contains("class=runtime_exited"),
            "{}",
            res[0]
        );
        if cfg!(windows) {
            rig.stage.until("bash actors dead after subagent exit", || {
                rig.stage.is_dead("parent")
                    && (!rig.stage.is_up("child") || rig.stage.is_dead("child"))
            });
        }
        assert!(rig.stage.is_dead("parent"), "bash parent still runs");
        if rig.stage.is_up("child") {
            assert!(rig.stage.is_dead("child"), "bash child still runs");
        }
        assert!(
            !rig.stage.path("scratch/subagents").exists()
                || is_empty(rig.stage.path("scratch/subagents"))
        );

        // Verify all 4 concurrency slots are cleanly available afterward using a 4-way barrier.
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let barrier = Arc::new(Barrier::new(4));
        let srv = std::thread::spawn(move || {
            let mut handles = Vec::new();
            for _ in 0..4 {
                let (mut stream, _) = listener.accept().unwrap();
                let barrier = barrier.clone();
                handles.push(std::thread::spawn(move || {
                    let mut reader = BufReader::new(stream.try_clone().unwrap());
                    let mut id = String::new();
                    reader.read_line(&mut id).unwrap();
                    barrier.wait();
                    writeln!(stream, "ok-{}", id.trim()).unwrap();
                    stream.flush().unwrap();
                }));
            }
            for h in handles {
                h.join().unwrap();
            }
        });
        let four: Value = (0..4)
            .map(|i| {
                json!({
                    "tool": "subagent",
                    "args": {"task": format!("barrier {}", json!({"addr": addr, "id": format!("s{i}")}))}
                })
            })
            .collect();
        let (_, four_res) = ask_many(&mut session, four).await;
        srv.join().unwrap();
        assert!(
            four_res.iter().all(|r| r["isError"] == false),
            "{four_res:?}"
        );
        session.control.close().await.unwrap();
    }

    /// Runnable `SIGKILL` hard-kill test (I8 + I7): kills a real `byok-worker` process while a
    /// subagent and its `bash` grandchild are running, verifies `close()` reaps every process via
    /// shared `ProcessTrees` records with zero survivors, and verifies resume discards pending ops.
    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread")]
    async fn subagents_do_not_outlive_killed_worker_and_resume_discards_pending() {
        let rig = Rig::new();
        let worker_link = rig.stage.path("byok-worker-fake");
        std::os::unix::fs::symlink(FAKE, &worker_link).unwrap();

        let mut launch_cfg = subagent_launch(&rig);
        launch_cfg.without_asking = true;
        let workers = Workers::open(worker_link.clone(), &rig.stage.path("records")).unwrap();
        let runtime = workers
            .runtimes(launch_cfg.env.clone())
            .await
            .unwrap()
            .into_iter()
            .find(|r| r.descriptor().id.as_str() == "pi")
            .unwrap();
        let mut session = timeout(LONG, open(&runtime, launch_cfg.clone()))
            .await
            .unwrap()
            .unwrap();

        let sub_bash = json!([
            {"tool": "subagent", "args": {"task": format!("appear_and_bash {}", json!({
                "actor": "sub_kill",
                "command": tool_stage::run_actor("parent")
            }))}}
        ]);
        session
            .control
            .prompt(format!("use_many {sub_bash}").into())
            .await
            .unwrap();
        rig.stage.until("subagent and bash actors are up", || {
            rig.stage.is_up("sub_kill") && rig.stage.is_up("parent") && rig.stage.is_up("child")
        });

        // Locate and SIGKILL the real worker process.
        let pids = std::process::Command::new("pgrep")
            .arg("-f")
            .arg(&worker_link)
            .output()
            .unwrap();
        let found: Vec<String> = String::from_utf8_lossy(&pids.stdout)
            .lines()
            .map(|l| l.trim().to_owned())
            .filter(|l| !l.is_empty())
            .collect();
        assert_eq!(found.len(), 1, "{found:?}");
        stage::kill(&found[0]);

        let (_, end) = turn(&mut session.events).await;
        assert!(matches!(end, TurnEnd::Failed { .. }), "{end:?}");
        let session_ref = session.control.session_ref();
        session.control.close().await.unwrap();

        assert!(
            rig.stage.is_dead("sub_kill"),
            "subagent survived worker SIGKILL"
        );
        assert!(
            rig.stage.is_dead("parent"),
            "bash parent survived worker SIGKILL"
        );
        assert!(
            rig.stage.is_dead("child"),
            "bash child survived worker SIGKILL"
        );

        // Record a pending `subagent` operation in the killed session and verify resume discards
        // it without re-running any subagent (I7).
        let pending_file = rig
            .stage
            .path(&format!("state/{}/left.json", session_ref.0));
        fs::write(
            &pending_file,
            json!([{
                "operationId": "sub-killed",
                "toolName": "subagent",
                "argumentsSha256": "",
                "dispatched": true
            }])
            .to_string(),
        )
        .unwrap();
        let mut resumed_launch = launch_cfg;
        resumed_launch.resume = Some(session_ref);
        let mut resumed = timeout(LONG, open(&runtime, resumed_launch))
            .await
            .unwrap()
            .unwrap();
        let (ev, end) = ask(&mut resumed, "say after-sigkill").await;
        assert_eq!(
            (text(&ev).as_str(), end),
            ("after-sigkill", TurnEnd::Completed)
        );
        resumed.control.close().await.unwrap();
        let heard = fs::read_to_string(rig.stage.path(HEARD)).unwrap();
        assert!(heard.contains("\"type\":\"discard_turn\""), "{heard}");
        assert!(!heard.contains("\"type\":\"resume_pending\""), "{heard}");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn subagents_forward_live_usage_and_preserve_partial_usage_without_double_count() {
        let rig = Rig::new();
        let mut launch = subagent_launch(&rig);
        launch.without_asking = true;
        // OpenAiResponses preserves `input`/`output` directly and passes `cacheRead`/`cacheWrite` verbatim.
        launch.provider.as_mut().unwrap().protocol = Protocol::OpenAiResponses;
        let mut session = rig.open(launch).await.unwrap();

        // 1. Normal: parent emits 2 request_usage + 1 ignored turn_usage; 3 subagents each emit
        // 2 request_usage (including null vs 0) + 1 ignored turn_usage -> exactly 8 Usage events.
        let sub_work = |base: u64| {
            format!(
                "usage_work {}",
                json!({
                    "steps": [
                        {"input": base, "output": 2, "cacheRead": null, "cacheWrite": 0},
                        {"input": base + 1, "output": 3, "cacheRead": 5, "cacheWrite": null}
                    ],
                    "turnUsage": {"input": 9999, "output": 9999},
                    "reply": format!("u-{base}")
                })
            )
        };
        let parent_spec = json!({
            "steps": [
                {"input": 100, "output": 10, "cacheRead": null, "cacheWrite": null},
                {"input": 101, "output": 11, "cacheRead": 0, "cacheWrite": null}
            ],
            "turnUsage": {"input": 8888, "output": 8888},
            "calls": [
                {"tool": "subagent", "args": {"task": sub_work(10)}},
                {"tool": "subagent", "args": {"task": sub_work(20)}},
                {"tool": "subagent", "args": {"task": sub_work(30)}},
            ]
        });
        let (events, end) = ask(&mut session, format!("usage_work {parent_spec}")).await;
        assert_eq!(end, TurnEnd::Completed);
        let usages: Vec<_> = events
            .iter()
            .filter(|ev| matches!(ev, Event::Usage { .. }))
            .cloned()
            .collect();
        assert_eq!(usages.len(), 8, "{usages:?}");
        // Verify none of the ignored turn_usage values leaked in, and None vs Some(0) survived.
        assert!(
            usages.iter().all(|u| !matches!(
                u,
                Event::Usage {
                    input_tokens: Some(8888 | 9999),
                    ..
                }
            )),
            "{usages:?}"
        );
        assert!(usages.contains(&Event::Usage {
            input_tokens: Some(10),
            output_tokens: Some(2),
            cache_read_tokens: None,
            cache_write_tokens: Some(0),
        }));
        assert!(usages.contains(&Event::Usage {
            input_tokens: Some(11),
            output_tokens: Some(3),
            cache_read_tokens: Some(5),
            cache_write_tokens: None,
        }));

        // 2. Partial failure: subagent emits 2 request_usage then fails -> both counted, no duplicates.
        let fail_sub = format!(
            "usage_work {}",
            json!({
                "steps": [
                    {"input": 40, "output": 4, "cacheRead": null, "cacheWrite": null},
                    {"input": 41, "output": 5, "cacheRead": null, "cacheWrite": null}
                ],
                "turnUsage": {"input": 7777, "output": 7777},
                "error": "upstream 429",
                "failure": {"kind": "rate_limit", "httpStatus": 429}
            })
        );
        let (events, res) = ask_many(
            &mut session,
            json!([{"tool": "subagent", "args": {"task": fail_sub}}]),
        )
        .await;
        assert_eq!(res[0]["isError"], true);
        let fail_usages: Vec<_> = events
            .iter()
            .filter(|ev| matches!(ev, Event::Usage { .. }))
            .cloned()
            .collect();
        assert_eq!(
            fail_usages,
            vec![
                Event::Usage {
                    input_tokens: Some(40),
                    output_tokens: Some(4),
                    cache_read_tokens: None,
                    cache_write_tokens: None,
                },
                Event::Usage {
                    input_tokens: Some(41),
                    output_tokens: Some(5),
                    cache_read_tokens: None,
                    cache_write_tokens: None,
                },
            ]
        );

        // 3. Cancelled mid-run: subagent emits 2 request_usage then hangs -> interrupt preserves both live.
        let hang_sub = format!(
            "usage_work {}",
            json!({
                "steps": [
                    {"input": 50, "output": 6, "cacheRead": null, "cacheWrite": null},
                    {"input": 51, "output": 7, "cacheRead": null, "cacheWrite": null}
                ],
                "hang": true
            })
        );
        session
            .control
            .prompt(
                format!(
                    "use_many {}",
                    json!([{"tool": "subagent", "args": {"task": hang_sub}}])
                )
                .into(),
            )
            .await
            .unwrap();
        let mut cancel_usages = Vec::new();
        while cancel_usages.len() < 2 {
            let ev = next(&mut session.events).await.unwrap();
            if matches!(ev, Event::Usage { .. }) {
                cancel_usages.push(ev);
            }
        }
        session.control.interrupt().await.unwrap();
        let (rest, end) = turn(&mut session.events).await;
        assert_eq!(end, TurnEnd::Interrupted);
        cancel_usages.extend(
            rest.into_iter()
                .filter(|ev| matches!(ev, Event::Usage { .. })),
        );
        assert_eq!(cancel_usages.len(), 2, "{cancel_usages:?}");

        session.control.close().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn subagents_isolate_keys_redact_spill_logs_and_discard_pending_on_resume() {
        const SEARCH_KEY: &str = "tvly-subagent-secret-8888";
        let rig = Rig::new();
        let host = Host::start(&rig, plain(), Some("seen"));
        let mut launch_cfg = subagent_launch(&rig);
        launch_cfg.without_asking = true;
        launch_cfg.mcp_servers = vec![host.server.clone()];
        launch_cfg.env.insert("COPY_KEY".into(), KEY.into());
        launch_cfg
            .env
            .insert("COPY_SEARCH".into(), SEARCH_KEY.into());
        let mut search_keys = SearchKeys::default();
        search_keys.insert("tavily".into(), vec![ProviderKey::new(SEARCH_KEY.into())]);
        launch_cfg.search_keys = search_keys;
        launch_cfg.search = Some(WebSearch {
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

        let mut session = rig.open(launch_cfg.clone()).await.unwrap();

        // 1. Subagent `bash` env has neither ProviderKey nor SearchKeys nor MCP capability URL.
        let (env_events, env_res) = ask_many(
            &mut session,
            json!([{"tool": "subagent", "args": {"task": format!("use bash {}", json!({"command": "env"}))}}]),
        )
        .await;
        assert_eq!(env_res[0]["isError"], false);
        let env_out = env_res[0]["text"].as_str().unwrap();
        assert!(!env_out.contains(KEY), "{env_out}");
        assert!(!env_out.contains(SEARCH_KEY), "{env_out}");
        assert!(!env_out.contains("COPY_KEY"), "{env_out}");
        assert!(!env_out.contains("COPY_SEARCH"), "{env_out}");
        assert!(!format!("{env_events:?}").contains(KEY));
        assert!(!format!("{env_events:?}").contains(SEARCH_KEY));

        // 2. Oversized subagent output (> 2000 lines) with secret -> redacted BEFORE spill log!
        let (spill_events, spill_res) = ask_many(
            &mut session,
            json!([{"tool": "subagent", "args": {"task": format!("long_text {}", json!({"lines": 2100, "secret": true}))}}]),
        )
        .await;
        assert_eq!(spill_res[0]["isError"], false);
        let truncated = spill_res[0]["text"].as_str().unwrap();
        assert!(
            truncated.contains("Showing lines 1-2000 of 2100"),
            "{truncated}"
        );
        assert!(truncated.contains("pi-subagent-"), "{truncated}");
        assert!(truncated.contains("[redacted]"), "{truncated}");
        assert!(!truncated.contains(KEY), "{truncated}");
        assert!(!format!("{spill_events:?}").contains(KEY));

        let spill_files: Vec<_> = fs::read_dir(rig.stage.path("scratch"))
            .unwrap()
            .filter_map(|e| e.ok())
            .map(|e| e.path())
            .filter(|p| {
                p.file_name()
                    .and_then(|n| n.to_str())
                    .is_some_and(|n| n.starts_with("pi-subagent-") && n.ends_with(".log"))
            })
            .collect();
        assert_eq!(spill_files.len(), 1, "{spill_files:?}");
        let spilled = fs::read_to_string(&spill_files[0]).unwrap();
        assert!(spilled.contains("row 2100 token=[redacted]"));
        assert!(!spilled.contains(KEY));

        // 3. Zero occurrences of either secret anywhere on disk under stage (scratch, state, workspace).
        assert_eq!(rig.stage.files_with(KEY), Vec::<String>::new());
        assert_eq!(rig.stage.files_with(SEARCH_KEY), Vec::<String>::new());

        // 4. I7 recovery: parent dies with a pending `subagent` operation -> resume discards it
        // without re-running it and keeps I12 tool definitions intact.
        let (_, end) = ask(&mut session, "die_subagent").await;
        assert!(matches!(end, TurnEnd::Failed { .. }), "{end:?}");
        let session_ref = session.control.session_ref();
        session.control.close().await.unwrap();

        launch_cfg.resume = Some(session_ref);
        let mut resumed = rig.open(launch_cfg).await.unwrap();
        let (events, end) = ask(&mut resumed, "say recovered").await;
        assert_eq!(
            (text(&events).as_str(), end),
            ("recovered", TurnEnd::Completed)
        );
        resumed.control.close().await.unwrap();

        let heard = fs::read_to_string(rig.stage.path(HEARD)).unwrap();
        assert!(heard.contains("\"type\":\"discard_turn\""), "{heard}");
        assert!(!heard.contains("\"type\":\"resume_pending\""), "{heard}");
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

    pub(super) fn worker(rig: &Rig) -> String {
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

    pub(super) fn kill(pid: &str) {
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
            effort_levels: Vec::new(),
            default_effort: None,
            is_default: false,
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
            effort_levels: Vec::new(),
            default_effort: None,
            is_default: false,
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

/// Real `pi-runtime` acceptance tests for ADR-0016 (all 6 acceptance criteria + `without_asking`
/// inheritance). Run with:
/// `BYOK_TEST_PI=/path/to/pi-runtime cargo test -p byok-worker --test pi real_pi_subagents -- --ignored --test-threads=1`
mod real_pi_subagents {
    use super::*;
    use std::sync::Condvar;
    use std::sync::atomic::AtomicUsize;

    enum ModelReply {
        Text {
            text: String,
            input_tokens: u64,
            output_tokens: u64,
        },
        ToolCalls {
            calls: Vec<(String, Value)>,
            input_tokens: u64,
            output_tokens: u64,
        },
        Error {
            status: u16,
            message: String,
            kind: &'static str,
        },
        Hold {
            release: Arc<(std::sync::Mutex<bool>, Condvar)>,
        },
    }

    struct MockModel {
        base_url: String,
        recorded: Arc<std::sync::Mutex<Vec<(String, Value)>>>,
    }

    impl MockModel {
        fn start<F>(handler: F) -> Self
        where
            F: Fn(&Value, &str, usize) -> ModelReply + Send + Sync + 'static,
        {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let base_url = format!("http://127.0.0.1:{}", listener.local_addr().unwrap().port());
            let recorded = Arc::new(std::sync::Mutex::new(Vec::new()));
            let counter = Arc::new(AtomicUsize::new(0));
            let handler = Arc::new(handler);
            let rec_srv = recorded.clone();
            std::thread::spawn(move || {
                for stream in listener.incoming().flatten() {
                    let handler = handler.clone();
                    let recorded = rec_srv.clone();
                    let counter = counter.clone();
                    std::thread::spawn(move || {
                        let _ = serve_anthropic(stream, &*handler, &recorded, &counter);
                    });
                }
            });
            Self { base_url, recorded }
        }

        fn recorded(&self) -> Vec<(String, Value)> {
            self.recorded.lock().unwrap().clone()
        }
    }

    fn serve_anthropic<F>(
        mut stream: TcpStream,
        handler: &F,
        recorded: &std::sync::Mutex<Vec<(String, Value)>>,
        counter: &AtomicUsize,
    ) -> io::Result<()>
    where
        F: Fn(&Value, &str, usize) -> ModelReply,
    {
        let mut reader = BufReader::new(stream.try_clone()?);
        let mut line = String::new();
        reader.read_line(&mut line)?;
        let (mut length, mut key) = (0usize, String::new());
        loop {
            line.clear();
            if reader.read_line(&mut line)? <= 2 {
                break;
            }
            if let Some((name, value)) = line.split_once(':') {
                match name.to_ascii_lowercase().as_str() {
                    "content-length" => length = value.trim().parse().unwrap_or(0),
                    "authorization" | "x-api-key" => {
                        key = value.trim().trim_start_matches("Bearer ").to_owned();
                    }
                    _ => {}
                }
            }
        }
        let mut raw = vec![0; length];
        reader.read_exact(&mut raw)?;
        let body: Value = serde_json::from_slice(&raw).unwrap_or_default();
        let num = counter.fetch_add(1, Ordering::SeqCst) + 1;
        recorded.lock().unwrap().push((key.clone(), body.clone()));

        let write_ev = |stream: &mut TcpStream, event: &Value| -> io::Result<()> {
            writeln!(stream, "event: {}", event["type"].as_str().unwrap())?;
            write!(stream, "data: {event}\n\n")?;
            stream.flush()
        };

        match handler(&body, &key, num) {
            ModelReply::Error {
                status,
                message,
                kind,
            } => {
                let payload = json!({"type": "error", "error": {"type": kind, "message": message}})
                    .to_string();
                write!(
                    stream,
                    "HTTP/1.1 {status} Error\r\ncontent-type: application/json\r\n\
                     connection: close\r\ncontent-length: {}\r\n\r\n{payload}",
                    payload.len()
                )
            }
            ModelReply::Text {
                text,
                input_tokens,
                output_tokens,
            } => {
                write!(
                    stream,
                    "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\nconnection: close\r\n\r\n"
                )?;
                write_ev(
                    &mut stream,
                    &json!({"type": "message_start", "message": {
                        "id": format!("m{num}"), "type": "message", "role": "assistant", "content": [],
                        "model": "test-model", "stop_reason": null, "stop_sequence": null,
                        "usage": {"input_tokens": input_tokens, "output_tokens": 1}
                    }}),
                )?;
                write_ev(
                    &mut stream,
                    &json!({"type": "content_block_start", "index": 0, "content_block": {"type": "text", "text": ""}}),
                )?;
                write_ev(
                    &mut stream,
                    &json!({"type": "content_block_delta", "index": 0, "delta": {"type": "text_delta", "text": text}}),
                )?;
                write_ev(
                    &mut stream,
                    &json!({"type": "content_block_stop", "index": 0}),
                )?;
                write_ev(
                    &mut stream,
                    &json!({"type": "message_delta", "delta": {"stop_reason": "end_turn", "stop_sequence": null},
                        "usage": {"output_tokens": output_tokens}}),
                )?;
                write_ev(&mut stream, &json!({"type": "message_stop"}))
            }
            ModelReply::ToolCalls {
                calls,
                input_tokens,
                output_tokens,
            } => {
                write!(
                    stream,
                    "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\nconnection: close\r\n\r\n"
                )?;
                write_ev(
                    &mut stream,
                    &json!({"type": "message_start", "message": {
                        "id": format!("m{num}"), "type": "message", "role": "assistant", "content": [],
                        "model": "test-model", "stop_reason": null, "stop_sequence": null,
                        "usage": {"input_tokens": input_tokens, "output_tokens": 1}
                    }}),
                )?;
                for (idx, (name, args)) in calls.into_iter().enumerate() {
                    let id = format!("call-{num}-{idx}");
                    write_ev(
                        &mut stream,
                        &json!({"type": "content_block_start", "index": idx,
                            "content_block": {"type": "tool_use", "id": id, "name": name, "input": {}}}),
                    )?;
                    write_ev(
                        &mut stream,
                        &json!({"type": "content_block_delta", "index": idx,
                            "delta": {"type": "input_json_delta", "partial_json": args.to_string()}}),
                    )?;
                    write_ev(
                        &mut stream,
                        &json!({"type": "content_block_stop", "index": idx}),
                    )?;
                }
                write_ev(
                    &mut stream,
                    &json!({"type": "message_delta", "delta": {"stop_reason": "tool_use", "stop_sequence": null},
                        "usage": {"output_tokens": output_tokens}}),
                )?;
                write_ev(&mut stream, &json!({"type": "message_stop"}))
            }
            ModelReply::Hold { release } => {
                write!(
                    stream,
                    "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\nconnection: close\r\n\r\n"
                )?;
                write_ev(
                    &mut stream,
                    &json!({"type": "message_start", "message": {
                        "id": format!("m{num}"), "type": "message", "role": "assistant", "content": [],
                        "model": "test-model", "stop_reason": null, "stop_sequence": null,
                        "usage": {"input_tokens": 5, "output_tokens": 1}
                    }}),
                )?;
                write_ev(
                    &mut stream,
                    &json!({"type": "content_block_start", "index": 0, "content_block": {"type": "text", "text": ""}}),
                )?;
                write_ev(
                    &mut stream,
                    &json!({"type": "content_block_delta", "index": 0, "delta": {"type": "text_delta", "text": "holding"}}),
                )?;
                let (lock, cvar) = &*release;
                let guard = lock.lock().unwrap();
                drop(cvar.wait_while(guard, |done| !*done));
                let _ = write_ev(
                    &mut stream,
                    &json!({"type": "content_block_stop", "index": 0}),
                );
                let _ = write_ev(
                    &mut stream,
                    &json!({"type": "message_delta", "delta": {"stop_reason": "end_turn", "stop_sequence": null},
                        "usage": {"output_tokens": 2}}),
                );
                write_ev(&mut stream, &json!({"type": "message_stop"}))
            }
        }
    }

    fn is_subagent_request(body: &Value) -> bool {
        body["system"].to_string().contains("ephemeral subagent")
    }

    fn last_user_text(body: &Value) -> String {
        let Some(messages) = body["messages"].as_array() else {
            return String::new();
        };
        for message in messages.iter().rev() {
            if message["role"] != "user" {
                continue;
            }
            if let Some(s) = message["content"].as_str() {
                return s.to_owned();
            }
            if let Some(parts) = message["content"].as_array() {
                let mut out = Vec::new();
                for part in parts {
                    if let Some(t) = part["text"].as_str() {
                        out.push(t.to_owned());
                    } else if part["type"] == "tool_result" {
                        out.push(part["content"].to_string());
                    }
                }
                return out.join("\n");
            }
        }
        String::new()
    }

    fn tool_results(body: &Value) -> Vec<(String, bool)> {
        let Some(messages) = body["messages"].as_array() else {
            return Vec::new();
        };
        let Some(last) = messages.last() else {
            return Vec::new();
        };
        let Some(parts) = last["content"].as_array() else {
            return Vec::new();
        };
        parts
            .iter()
            .filter(|part| part["type"] == "tool_result")
            .map(|part| {
                let text = part["content"]
                    .as_array()
                    .and_then(|arr| arr.first())
                    .and_then(|p| p["text"].as_str())
                    .or_else(|| part["content"].as_str())
                    .unwrap_or_default()
                    .to_owned();
                (text, part["is_error"] == true)
            })
            .collect()
    }

    /// ADR-0016 Acceptance #1: 3 parallel subagents verified by barrier, ordered results, and I12
    /// byte-for-byte prefix stability across turns and resume.
    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "needs the path of a real pi-runtime in BYOK_TEST_PI"]
    async fn real_pi_subagents_parallel_execution_and_i12_prefix() {
        let rig = Rig::new();
        let barrier = Arc::new(Barrier::new(3));
        let b_srv = barrier.clone();
        let model = MockModel::start(move |body, _, _| {
            if is_subagent_request(body) {
                let prompt = last_user_text(body);
                b_srv.wait();
                return ModelReply::Text {
                    text: format!("sub-done:{prompt}"),
                    input_tokens: 11,
                    output_tokens: 3,
                };
            }
            let results = tool_results(body);
            if !results.is_empty() {
                let joined: Vec<String> = results.into_iter().map(|(t, _)| t).collect();
                return ModelReply::Text {
                    text: format!("summary:{}", joined.join("|")),
                    input_tokens: 20,
                    output_tokens: 5,
                };
            }
            let prompt = last_user_text(body);
            if prompt == "fanout" {
                ModelReply::ToolCalls {
                    calls: vec![
                        ("subagent".into(), json!({"task": "t1", "label": "one"})),
                        ("subagent".into(), json!({"task": "t2", "label": "two"})),
                        ("subagent".into(), json!({"task": "t3", "label": "three"})),
                    ],
                    input_tokens: 15,
                    output_tokens: 4,
                }
            } else {
                ModelReply::Text {
                    text: format!("echo:{prompt}"),
                    input_tokens: 25,
                    output_tokens: 4,
                }
            }
        });

        let mut launch = rig.launch();
        launch.provider = Some(provider(model.base_url.clone()));
        let mut session = rig.open(launch.clone()).await.unwrap();
        let (events, end) = ask(&mut session, "fanout").await;
        assert_eq!(end, TurnEnd::Completed, "{events:?}");
        assert_eq!(
            text(&events),
            "summary:[subagent: one]\nsub-done:t1|[subagent: two]\nsub-done:t2|[subagent: three]\nsub-done:t3"
        );
        let (events2, end2) = ask(&mut session, "turn-two").await;
        assert_eq!(
            (text(&events2).as_str(), end2),
            ("echo:turn-two", TurnEnd::Completed)
        );
        let session_ref = session.control.session_ref();
        session.control.close().await.unwrap();

        // Resume and verify I12 prefix holds across all parent requests.
        launch.resume = Some(session_ref);
        let mut resumed = rig.open(launch).await.unwrap();
        let (events3, end3) = ask(&mut resumed, "after-resume").await;
        assert_eq!(
            (text(&events3).as_str(), end3),
            ("echo:after-resume", TurnEnd::Completed)
        );
        resumed.control.close().await.unwrap();

        let parent_bodies: Vec<Value> = model
            .recorded()
            .into_iter()
            .map(|(_, body)| body)
            .filter(|body| !is_subagent_request(body))
            .collect();
        assert_eq!(parent_bodies.len(), 4);
        go_on(&parent_bodies);
    }

    /// ADR-0016 Acceptance #2: peak concurrency strictly == 4 for 6 calls, >16 rejected immediately,
    /// and depth = 1 excludes parent-only tools.
    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "needs the path of a real pi-runtime in BYOK_TEST_PI"]
    async fn real_pi_subagents_concurrency_cap_queue_limit_and_depth_one() {
        let rig = Rig::new();
        let active = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));
        let six_barrier = Arc::new(Barrier::new(4));
        let six_seen = Arc::new(AtomicUsize::new(0));
        let overflow_seen = Arc::new(AtomicUsize::new(0));
        let sub_tool_names = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));

        let (a_srv, p_srv, sb_srv, ss_srv, os_srv, st_srv) = (
            active.clone(),
            peak.clone(),
            six_barrier.clone(),
            six_seen.clone(),
            overflow_seen.clone(),
            sub_tool_names.clone(),
        );
        let model = MockModel::start(move |body, _, _| {
            if is_subagent_request(body) {
                let prompt = last_user_text(body);
                if prompt == "check-tools" {
                    let names: Vec<String> = body["tools"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .filter_map(|t| t["name"].as_str().map(ToOwned::to_owned))
                        .collect();
                    *st_srv.lock().unwrap() = names;
                    return ModelReply::Text {
                        text: "checked".into(),
                        input_tokens: 5,
                        output_tokens: 2,
                    };
                }
                if prompt.starts_with("six-") {
                    let cur = a_srv.fetch_add(1, Ordering::SeqCst) + 1;
                    p_srv.fetch_max(cur, Ordering::SeqCst);
                    let idx = ss_srv.fetch_add(1, Ordering::SeqCst);
                    if idx < 4 {
                        sb_srv.wait();
                        std::thread::sleep(Duration::from_millis(80));
                    }
                    a_srv.fetch_sub(1, Ordering::SeqCst);
                    return ModelReply::Text {
                        text: format!("done-{prompt}"),
                        input_tokens: 5,
                        output_tokens: 2,
                    };
                }
                if prompt.starts_with("ov-") {
                    os_srv.fetch_add(1, Ordering::SeqCst);
                    std::thread::sleep(Duration::from_millis(250));
                    return ModelReply::Text {
                        text: format!("done-{prompt}"),
                        input_tokens: 5,
                        output_tokens: 2,
                    };
                }
            }
            let results = tool_results(body);
            if !results.is_empty() {
                let ok = results.iter().filter(|(_, err)| !*err).count();
                let queue_err = results
                    .iter()
                    .filter(|(txt, err)| {
                        *err && txt.contains(
                            "subagent queue limit exceeded: at most 16 in-flight (4 concurrent)",
                        )
                    })
                    .count();
                return ModelReply::Text {
                    text: format!("ok={ok},queue_err={queue_err}"),
                    input_tokens: 10,
                    output_tokens: 3,
                };
            }
            match last_user_text(body).as_str() {
                "run-six" => ModelReply::ToolCalls {
                    calls: (0..6)
                        .map(|i| ("subagent".into(), json!({"task": format!("six-{i}")})))
                        .collect(),
                    input_tokens: 10,
                    output_tokens: 3,
                },
                "run-eighteen" => ModelReply::ToolCalls {
                    calls: (0..18)
                        .map(|i| ("subagent".into(), json!({"task": format!("ov-{i}")})))
                        .collect(),
                    input_tokens: 10,
                    output_tokens: 3,
                },
                "check-depth" => ModelReply::ToolCalls {
                    calls: vec![("subagent".into(), json!({"task": "check-tools"}))],
                    input_tokens: 10,
                    output_tokens: 3,
                },
                other => panic!("unexpected prompt: {other}"),
            }
        });

        let mut launch = rig.launch();
        launch.provider = Some(provider(model.base_url.clone()));
        let mut session = rig.open(launch).await.unwrap();

        let (ev6, end6) = ask(&mut session, "run-six").await;
        assert_eq!(
            (text(&ev6).as_str(), end6),
            ("ok=6,queue_err=0", TurnEnd::Completed)
        );
        assert_eq!(peak.load(Ordering::SeqCst), 4);

        let (ev18, end18) = ask(&mut session, "run-eighteen").await;
        assert_eq!(
            (text(&ev18).as_str(), end18),
            ("ok=16,queue_err=2", TurnEnd::Completed)
        );
        assert_eq!(overflow_seen.load(Ordering::SeqCst), 16);

        let (evd, endd) = ask(&mut session, "check-depth").await;
        assert_eq!(
            (text(&evd).as_str(), endd),
            ("ok=1,queue_err=0", TurnEnd::Completed)
        );
        let names = sub_tool_names.lock().unwrap().clone();
        assert!(!names.contains(&"subagent".to_owned()), "{names:?}");
        assert!(!names.contains(&"todo".to_owned()), "{names:?}");
        session.control.close().await.unwrap();
    }

    /// ADR-0016 Acceptance #3 + PR #291: ToolGate, read_only, narrowed readOnly=true zero-MCP,
    /// file_scope, and `without_asking = false` inheritance.
    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "needs the path of a real pi-runtime in BYOK_TEST_PI"]
    async fn real_pi_subagents_tool_gate_read_only_without_asking_and_file_scope() {
        let rig = Rig::new();
        let host = Host::start(&rig, plain(), Some("seen"));
        let (tool_gate, questions) = gate();
        let narrowed_tools = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let nt_srv = narrowed_tools.clone();

        let model = MockModel::start(move |body, _, _| {
            if is_subagent_request(body) {
                let results = tool_results(body);
                if !results.is_empty() {
                    return ModelReply::Text {
                        text: results[0].0.clone(),
                        input_tokens: 5,
                        output_tokens: 2,
                    };
                }
                match last_user_text(body).as_str() {
                    "write-blocked" => ModelReply::ToolCalls {
                        calls: vec![(
                            "write".into(),
                            json!({"path": "gated.txt", "content": "nope"}),
                        )],
                        input_tokens: 5,
                        output_tokens: 2,
                    },
                    "write-outside" => ModelReply::ToolCalls {
                        calls: vec![(
                            "write".into(),
                            json!({"path": "../home/escape.txt", "content": "nope"}),
                        )],
                        input_tokens: 5,
                        output_tokens: 2,
                    },
                    "narrow-check" => {
                        *nt_srv.lock().unwrap() = body["tools"]
                            .as_array()
                            .into_iter()
                            .flatten()
                            .filter_map(|t| t["name"].as_str().map(ToOwned::to_owned))
                            .collect();
                        ModelReply::Text {
                            text: "narrow-ok".into(),
                            input_tokens: 5,
                            output_tokens: 2,
                        }
                    }
                    other => panic!("unexpected sub prompt: {other}"),
                }
            } else {
                let results = tool_results(body);
                if !results.is_empty() {
                    return ModelReply::Text {
                        text: results[0].0.clone(),
                        input_tokens: 10,
                        output_tokens: 2,
                    };
                }
                match last_user_text(body).as_str() {
                    "gated" => ModelReply::ToolCalls {
                        calls: vec![("subagent".into(), json!({"task": "write-blocked"}))],
                        input_tokens: 10,
                        output_tokens: 2,
                    },
                    "scope" => ModelReply::ToolCalls {
                        calls: vec![("subagent".into(), json!({"task": "write-outside"}))],
                        input_tokens: 10,
                        output_tokens: 2,
                    },
                    "narrow" => ModelReply::ToolCalls {
                        calls: vec![(
                            "subagent".into(),
                            json!({"task": "narrow-check", "readOnly": true}),
                        )],
                        input_tokens: 10,
                        output_tokens: 2,
                    },
                    other => panic!("unexpected parent prompt: {other}"),
                }
            }
        });

        let mut launch = rig.launch();
        launch.provider = Some(provider(model.base_url.clone()));
        launch.mcp_servers = vec![host.server.clone()];
        launch.tool_gate = Some(tool_gate);
        launch.file_scope = Some(vec![FileRoot {
            path: rig.stage.path("workspace"),
            writable: true,
        }]);
        let mut session = rig.open(launch).await.unwrap();

        // Deny inner `write` at ToolGate -> file not written.
        session.control.prompt("gated".into()).await.unwrap();
        let (parent_call, parent_ans) = question(&questions).await;
        assert_eq!(parent_call.name, "subagent");
        parent_ans.send(Verdict::Allow).unwrap();
        let (inner_call, inner_ans) = question(&questions).await;
        assert_eq!(inner_call.name, "write");
        inner_ans
            .send(Verdict::Deny {
                reason: "write denied".into(),
            })
            .unwrap();
        let (ev, end) = turn(&mut session.events).await;
        assert_eq!(end, TurnEnd::Completed);
        assert!(text(&ev).contains("write denied"));
        assert!(!rig.stage.path("workspace/gated.txt").exists());

        // Allow inner `write` outside file_scope -> file_scope_denied.
        session.control.prompt("scope".into()).await.unwrap();
        question(&questions).await.1.send(Verdict::Allow).unwrap();
        question(&questions).await.1.send(Verdict::Allow).unwrap();
        let (ev, end) = turn(&mut session.events).await;
        assert_eq!(end, TurnEnd::Completed);
        assert!(text(&ev).contains("file_scope_denied:"));
        assert!(is_empty(rig.stage.path("home")));

        // Narrowed `readOnly: true` exposes ONLY `read` and `web_fetch` (zero MCP tools).
        session.control.prompt("narrow".into()).await.unwrap();
        question(&questions).await.1.send(Verdict::Allow).unwrap();
        let (ev, end) = turn(&mut session.events).await;
        assert_eq!((text(&ev).as_str(), end), ("narrow-ok", TurnEnd::Completed));
        assert_eq!(*narrowed_tools.lock().unwrap(), vec!["read", "web_fetch"]);
        session.control.close().await.unwrap();

        // Verify `Launch::without_asking = false` is inherited by real-pi subagent.
        let rig = Rig::new();
        let model = MockModel::start(|body, _, _| {
            if is_subagent_request(body) {
                let results = tool_results(body);
                if !results.is_empty() {
                    return ModelReply::Text {
                        text: results[0].0.clone(),
                        input_tokens: 5,
                        output_tokens: 2,
                    };
                }
                return ModelReply::ToolCalls {
                    calls: vec![(
                        "bash".into(),
                        json!({"command": "echo no > ../home/sub_cmd"}),
                    )],
                    input_tokens: 5,
                    output_tokens: 2,
                };
            }
            let results = tool_results(body);
            if !results.is_empty() {
                return ModelReply::Text {
                    text: results[0].0.clone(),
                    input_tokens: 5,
                    output_tokens: 2,
                };
            }
            ModelReply::ToolCalls {
                calls: vec![("subagent".into(), json!({"task": "run-bash"}))],
                input_tokens: 5,
                output_tokens: 2,
            }
        });
        let mut launch = rig.launch();
        launch.provider = Some(provider(model.base_url.clone()));
        launch.without_asking = false;
        let mut session = rig.open(launch).await.unwrap();
        let (ev, end) = ask(&mut session, "go").await;
        assert_eq!(end, TurnEnd::Completed);
        assert!(
            text(&ev).contains("The user of this device does not let agents"),
            "{}",
            text(&ev)
        );
        assert!(!rig.stage.path("home/sub_cmd").exists());
        session.control.close().await.unwrap();
    }

    /// ADR-0016 Acceptance #4: active `Control::interrupt()`, active `Control::close()`, and
    /// real `SIGKILL` of `byok-worker` zero-orphan cleanup + I7 no-replay on resume.
    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "needs the path of a real pi-runtime in BYOK_TEST_PI"]
    async fn real_pi_subagents_cancel_close_and_hard_kill_cleanup() {
        let rig = Rig::new();
        let release = Arc::new((std::sync::Mutex::new(false), Condvar::new()));
        let rel_srv = release.clone();
        let bash_cmd = tool_stage::run_actor("parent");
        let cmd_srv = bash_cmd.clone();
        let model = MockModel::start(move |body, _, _| {
            if is_subagent_request(body) {
                let prompt = last_user_text(body);
                if prompt == "run-bash" {
                    return ModelReply::ToolCalls {
                        calls: vec![("bash".into(), json!({"command": cmd_srv}))],
                        input_tokens: 5,
                        output_tokens: 2,
                    };
                }
                return ModelReply::Hold {
                    release: rel_srv.clone(),
                };
            }
            let results = tool_results(body);
            if !results.is_empty() {
                return ModelReply::Text {
                    text: "after".into(),
                    input_tokens: 5,
                    output_tokens: 2,
                };
            }
            match last_user_text(body).as_str() {
                "start" => ModelReply::ToolCalls {
                    calls: vec![
                        ("subagent".into(), json!({"task": "run-bash"})),
                        ("subagent".into(), json!({"task": "hold-1"})),
                    ],
                    input_tokens: 5,
                    output_tokens: 2,
                },
                "after-resume" => ModelReply::Text {
                    text: "resumed-clean".into(),
                    input_tokens: 5,
                    output_tokens: 2,
                },
                other => panic!("unexpected prompt: {other}"),
            }
        });

        let mut launch = rig.launch();
        launch.env.extend(tool_stage::launch(&rig.stage).env);
        launch.provider = Some(provider(model.base_url.clone()));
        launch.without_asking = true;

        // 1. Active `Control::interrupt()` with running subagents + bash grandchild.
        let mut session = rig.open(launch.clone()).await.unwrap();
        session.control.prompt("start".into()).await.unwrap();
        rig.stage
            .until("subagent bash actor is up (interrupt)", || {
                rig.stage.is_up("parent") && rig.stage.is_up("child")
            });
        session.control.interrupt().await.unwrap();
        let (_, end) = turn(&mut session.events).await;
        assert_eq!(end, TurnEnd::Interrupted);
        if cfg!(windows) {
            rig.stage.until("bash actors dead after interrupt", || {
                rig.stage.is_dead("parent") && rig.stage.is_dead("child")
            });
        }
        assert!(rig.stage.is_dead("parent"));
        assert!(rig.stage.is_dead("child"));
        assert!(
            !rig.stage.path("scratch/subagents").exists()
                || is_empty(rig.stage.path("scratch/subagents"))
        );

        // 2. Active `Control::close()` while real `pi-runtime` subagents + bash grandchild run.
        for actor in ["parent.pid", "child.pid"] {
            let _ = fs::remove_file(rig.stage.path(actor));
        }
        session.control.prompt("start".into()).await.unwrap();
        rig.stage.until("subagent bash actor is up (close)", || {
            rig.stage.is_up("parent") && rig.stage.is_up("child")
        });
        session.control.close().await.unwrap();
        if cfg!(windows) {
            rig.stage.until("bash actors dead after close", || {
                rig.stage.is_dead("parent") && rig.stage.is_dead("child")
            });
        }
        assert!(rig.stage.is_dead("parent"));
        assert!(rig.stage.is_dead("child"));
        assert!(
            !rig.stage.path("scratch/subagents").exists()
                || is_empty(rig.stage.path("scratch/subagents"))
        );

        // 3. Real `SIGKILL` of `byok-worker` while real `pi-runtime` subagents + bash grandchild
        // run -> `close()` reaps every child & grandchild, and resume discards pending ops (I7).
        #[cfg(unix)]
        {
            for actor in ["parent.pid", "child.pid"] {
                let _ = fs::remove_file(rig.stage.path(actor));
            }
            let mut killed_session = rig.open(launch.clone()).await.unwrap();
            killed_session.control.prompt("start".into()).await.unwrap();
            rig.stage.until("subagent bash actor is up (SIGKILL)", || {
                rig.stage.is_up("parent") && rig.stage.is_up("child")
            });
            let worker_pid = on_unix::worker(&rig);
            on_unix::kill(&worker_pid);
            let (_, end) = turn(&mut killed_session.events).await;
            assert!(matches!(end, TurnEnd::Failed { .. }), "{end:?}");
            let session_ref = killed_session.control.session_ref();
            killed_session.control.close().await.unwrap();
            assert!(rig.stage.is_dead("parent"), "bash parent survived SIGKILL");
            assert!(rig.stage.is_dead("child"), "bash child survived SIGKILL");

            // Resume verifies no subagent is replayed after hard-kill (I7).
            let mut resumed_launch = launch;
            resumed_launch.resume = Some(session_ref);
            let mut resumed = rig.open(resumed_launch).await.unwrap();
            let (ev, end) = ask(&mut resumed, "after-resume").await;
            assert_eq!(
                (text(&ev).as_str(), end),
                ("resumed-clean", TurnEnd::Completed)
            );
            resumed.control.close().await.unwrap();
        }
        let (lock, cvar) = &*release;
        *lock.lock().unwrap() = true;
        cvar.notify_all();
    }

    /// ADR-0016 Acceptance #5: exact live `Event::Usage` count (normal + partial failure).
    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "needs the path of a real pi-runtime in BYOK_TEST_PI"]
    async fn real_pi_subagents_live_usage_accounting() {
        let rig = Rig::new();
        let fail_steps = Arc::new(AtomicUsize::new(0));
        let fs_srv = fail_steps.clone();

        let model = MockModel::start(move |body, _, _| {
            if is_subagent_request(body) {
                let prompt = last_user_text(body);
                let results = tool_results(body);
                if prompt.contains("partial-fail")
                    || !results.is_empty() && body["messages"].to_string().contains("partial-fail")
                {
                    let step = fs_srv.fetch_add(1, Ordering::SeqCst);
                    if step < 2 {
                        return ModelReply::ToolCalls {
                            calls: vec![("read".into(), json!({"path": "data.txt"}))],
                            input_tokens: 30 + step as u64,
                            output_tokens: 4,
                        };
                    }
                    return ModelReply::Error {
                        status: 400,
                        message: "bad request on step 3".into(),
                        kind: "invalid_request_error",
                    };
                }
                if results.is_empty() {
                    return ModelReply::ToolCalls {
                        calls: vec![("read".into(), json!({"path": "data.txt"}))],
                        input_tokens: 12,
                        output_tokens: 3,
                    };
                }
                return ModelReply::Text {
                    text: "sub-read-ok".into(),
                    input_tokens: 13,
                    output_tokens: 4,
                };
            }
            let results = tool_results(body);
            if !results.is_empty() {
                return ModelReply::Text {
                    text: "done".into(),
                    input_tokens: 22,
                    output_tokens: 5,
                };
            }
            match last_user_text(body).as_str() {
                "normal-8" => ModelReply::ToolCalls {
                    calls: vec![
                        ("subagent".into(), json!({"task": "s1"})),
                        ("subagent".into(), json!({"task": "s2"})),
                        ("subagent".into(), json!({"task": "s3"})),
                    ],
                    input_tokens: 21,
                    output_tokens: 5,
                },
                "partial" => ModelReply::ToolCalls {
                    calls: vec![("subagent".into(), json!({"task": "partial-fail"}))],
                    input_tokens: 40,
                    output_tokens: 5,
                },
                other => panic!("unexpected prompt: {other}"),
            }
        });

        let mut launch = rig.launch();
        fs::write(rig.stage.path("workspace/data.txt"), "hello").unwrap();
        launch.provider = Some(provider(model.base_url.clone()));
        let mut session = rig.open(launch).await.unwrap();

        // Parent 2 requests + 3 subagents x 2 requests = 8 Event::Usage events.
        let (ev1, end1) = ask(&mut session, "normal-8").await;
        assert_eq!(end1, TurnEnd::Completed);
        let mut u1_inputs: Vec<Option<u64>> = ev1
            .iter()
            .filter_map(|e| {
                if let Event::Usage { input_tokens, .. } = e {
                    Some(*input_tokens)
                } else {
                    None
                }
            })
            .collect();
        u1_inputs.sort_unstable();
        assert_eq!(
            u1_inputs,
            vec![
                Some(12),
                Some(12),
                Some(12),
                Some(13),
                Some(13),
                Some(13),
                Some(21),
                Some(22),
            ]
        );

        // Parent 2 requests + failing subagent's 2 billed requests + 1 failed HTTP 400 physical
        // request (`pi-runtime` emits one `request_usage` with all-`None` fields per failed
        // attempt, preserving `StepGranularity::Step` and `None` vs `Some(0)` without duplicates).
        let (ev2, end2) = ask(&mut session, "partial").await;
        assert_eq!(end2, TurnEnd::Completed);
        let u2: Vec<Event> = ev2
            .iter()
            .filter(|e| matches!(e, Event::Usage { .. }))
            .cloned()
            .collect();
        let step = |input: Option<u64>, output: Option<u64>| Event::Usage {
            input_tokens: input,
            output_tokens: output,
            cache_read_tokens: None,
            cache_write_tokens: None,
        };
        assert_eq!(
            u2,
            vec![
                step(Some(40), Some(5)),
                step(Some(30), Some(4)),
                step(Some(31), Some(4)),
                step(None, None),
                step(Some(22), Some(5)),
            ]
        );
        session.control.close().await.unwrap();
    }

    /// ADR-0016 Acceptance #6: I9 key isolation across subagent env, args, scratch, state, gate,
    /// errors, and wire events.
    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "needs the path of a real pi-runtime in BYOK_TEST_PI"]
    async fn real_pi_subagents_i9_key_isolation() {
        const MARKER: &str = "sk-subagent-marker-9f2b-0000000000";
        let rig = Rig::new();
        let model = MockModel::start(|body, key, _| {
            assert_eq!(key, MARKER);
            if is_subagent_request(body) {
                let results = tool_results(body);
                if !results.is_empty() {
                    return ModelReply::Text {
                        text: format!("env-checked:{}", results[0].0),
                        input_tokens: 5,
                        output_tokens: 2,
                    };
                }
                let prompt = last_user_text(body);
                if prompt == "echo-err" {
                    return ModelReply::Error {
                        status: 401,
                        message: format!("invalid key {key}"),
                        kind: "authentication_error",
                    };
                }
                return ModelReply::ToolCalls {
                    calls: vec![("bash".into(), json!({"command": "env"}))],
                    input_tokens: 5,
                    output_tokens: 2,
                };
            }
            let results = tool_results(body);
            if !results.is_empty() {
                return ModelReply::Text {
                    text: results
                        .into_iter()
                        .map(|(t, _)| t)
                        .collect::<Vec<_>>()
                        .join("\n"),
                    input_tokens: 10,
                    output_tokens: 2,
                };
            }
            ModelReply::ToolCalls {
                calls: vec![
                    ("subagent".into(), json!({"task": "check-env"})),
                    ("subagent".into(), json!({"task": "echo-err"})),
                ],
                input_tokens: 10,
                output_tokens: 2,
            }
        });

        let mut launch = rig.launch();
        launch.provider = Some(provider(model.base_url.clone()));
        launch.provider_key = Some(ProviderKey::new(MARKER.into()));
        launch.without_asking = true;
        let mut session = rig.open(launch).await.unwrap();
        let (events, end) = ask(&mut session, "audit-keys").await;
        assert_eq!(end, TurnEnd::Completed);
        assert!(!format!("{events:?}").contains(MARKER));
        session.control.close().await.unwrap();
        assert_eq!(rig.stage.files_with(MARKER), Vec::<String>::new());
    }
}

mod track_2a {
    use super::*;
    use byok_platform::process_tree::ProcessTrees;
    use byok_runtime::{
        PrepareInput, PreparedHistoryMessage, PreparedLaunch, PreparedRole, RateLimitWindow,
        RateLimits,
    };
    use sha2::{Digest as _, Sha256};
    use std::fmt::Write as _;
    use std::process::Stdio;
    use tokio::io::{
        AsyncBufReadExt as _, AsyncReadExt as _, AsyncWriteExt as _, BufReader as AsyncBufReader,
    };
    use tokio::net::TcpListener as AsyncTcpListener;
    use tokio::process::Command as AsyncCommand;

    fn sha256_hex(bytes: &[u8]) -> String {
        let mut out = String::with_capacity(64);
        for byte in Sha256::digest(bytes) {
            let _ = write!(out, "{byte:02x}");
        }
        out
    }

    fn fake_prepare_input(rig: &Rig, session_id: &str, prompt: &str) -> PrepareInput {
        let _ = rig.stage.launch();
        let mut env = rig.stage.env();
        env.insert(stage::FAKE_PI.into(), "1".into());
        for name in ["HOME", "USERPROFILE"] {
            env.insert(name.into(), rig.stage.path("home").into());
        }
        PrepareInput {
            reasoning: None,
            effort: None,
            cwd: rig.stage.path("workspace"),
            scratch: rig.stage.path("scratch"),
            records: rig.stage.path("records"),
            env,
            executable: Some(FAKE.into()),
            instructions: Some("prepared-system".into()),
            provider: provider(rig.model.url("")),
            mcp_servers: Vec::new(),
            images: false,
            session_id: session_id.into(),
            history: vec![
                PreparedHistoryMessage {
                    role: PreparedRole::User,
                    text: "earlier user".into(),
                },
                PreparedHistoryMessage {
                    role: PreparedRole::Assistant,
                    text: "earlier assistant".into(),
                },
            ],
            prompt: prompt.into(),
            hide_built_in_tools: true,
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn fake_pi_prepare_seed_digest_and_rate_limits() {
        let rig = Rig::new();
        let session_id = "11111111-1111-4111-8111-111111111111";
        let driver = byok_worker::unpinned_pi_driver();
        assert!(driver.descriptor.prepare_input);
        let trees = ProcessTrees::open(&rig.stage.path("records")).unwrap();
        let runtime = (driver.runtime)(Arc::new(trees));

        let mut bad_input = fake_prepare_input(&rig, session_id, "inspect");
        bad_input.scratch = PathBuf::from("relative-scratch");
        assert!(runtime.prepare(bad_input).await.is_err());

        let input = fake_prepare_input(&rig, session_id, "inspect");
        let prepared = runtime.prepare(input.clone()).await.unwrap();
        assert_eq!(prepared.runtime_name, "pi-runtime");
        assert_eq!(prepared.runtime_version, "0.0.0");
        assert_eq!(prepared.runtime_commit, "0".repeat(40));
        assert!(prepared.tool_names.is_empty());
        assert!(!rig.stage.path("state").join(session_id).exists());

        // Matching digest + seeded history + hidden built-ins succeeds.
        let mut launch = rig.launch_of(FAKE.into());
        launch.env.insert(stage::FAKE_PI.into(), "1".into());
        launch.instructions = Some("prepared-system".into());
        launch.prepared = Some(PreparedLaunch {
            reasoning: None,
            session_id: session_id.into(),
            history: input.history.clone(),
            expected_request_body_sha256: prepared.body_sha256.clone(),
            hide_built_in_tools: true,
        });
        let mut session = open(&*runtime, launch.clone()).await.unwrap();
        let (events, end) = ask(&mut session, "inspect").await;
        assert_eq!(end, TurnEnd::Completed);
        let info: Value = serde_json::from_str(&text(&events)).unwrap();
        assert_eq!(info["activeTools"], json!([]));
        assert_eq!(info["seededHistory"].as_array().unwrap().len(), 2);
        session.control.close().await.unwrap();

        // Pre-existing session directory is rejected.
        assert!(open(&*runtime, launch.clone()).await.is_err());

        // What the device starts, so the refusals pass the pipe.
        let mut device_launch = rig.launch_of(FAKE.into());
        device_launch.env.insert(stage::FAKE_PI.into(), "1".into());
        let device = rig.runtime(&device_launch).await;
        let mut refused = input.clone();
        refused.provider.temperature = Some(f64::NAN);
        assert_eq!(
            device.prepare(refused.clone()).await.unwrap_err(),
            OpenError::Unsupported("temperature: must be a finite number".into())
        );
        refused.provider.temperature = Some(1.5);
        // More than a pipe holds, so that pi is gone before it has all of it.
        refused.prompt = "long ".repeat(200_000);
        let error = device.prepare(refused).await.unwrap_err();
        assert!(
            matches!(&error, OpenError::Unsupported(why) if why.contains("temperature is too high")),
            "{error}"
        );

        // Resume combined with prepared launch is rejected.
        let mut resume_launch = launch;
        resume_launch.resume = Some(SessionRef(session_id.into()));
        assert!(open(&*runtime, resume_launch).await.is_err());

        // Digest mismatch fails with FailureClass::InvalidRequest and preserves code text.
        let mismatch_id = "22222222-2222-4222-8222-222222222222";
        let mut mismatch_launch = rig.launch_of(FAKE.into());
        mismatch_launch
            .env
            .insert(stage::FAKE_PI.into(), "1".into());
        mismatch_launch.instructions = Some("prepared-system".into());
        mismatch_launch.prepared = Some(PreparedLaunch {
            reasoning: None,
            session_id: mismatch_id.into(),
            history: input.history,
            expected_request_body_sha256: "f".repeat(64),
            hide_built_in_tools: true,
        });
        let mut mismatch_session = open(&*runtime, mismatch_launch).await.unwrap();
        let (_, end) = ask(&mut mismatch_session, "inspect").await;
        match end {
            TurnEnd::Failed {
                message,
                evidence,
                class,
            } => {
                assert!(message.contains("request_digest_mismatch"), "{message}");
                assert_eq!(evidence, Evidence::Structured);
                assert_eq!(class, FailureClass::InvalidRequest);
            }
            other @ (TurnEnd::Completed | TurnEnd::Interrupted) => {
                panic!("expected request_digest_mismatch failure, got {other:?}")
            }
        }
        mismatch_session.control.close().await.unwrap();

        // Non-empty rateLimits emits Event::RateLimits; empty omits it.
        let mut rl_launch = rig.launch_of(FAKE.into());
        rl_launch.env.insert(stage::FAKE_PI.into(), "1".into());
        let mut rl_session = open(&*runtime, rl_launch).await.unwrap();
        let sample = json!({
            "requests": {"limit": 100, "remaining": 42, "resetAfterSeconds": 12.5},
            "retryAfterSeconds": 3.0
        });
        let (events, end) = ask(&mut rl_session, format!("rate_limits {sample}")).await;
        assert_eq!(end, TurnEnd::Completed);
        let emitted: Vec<RateLimits> = events
            .into_iter()
            .filter_map(|event| match event {
                Event::RateLimits(limits) => Some(*limits),
                Event::Text { .. }
                | Event::ToolStarted { .. }
                | Event::ToolEnded { .. }
                | Event::ResponseModel(_)
                | Event::Usage { .. }
                | Event::TurnEnded(_) => None,
            })
            .collect();
        assert_eq!(
            emitted,
            vec![RateLimits {
                requests: Some(RateLimitWindow {
                    limit: Some(100),
                    remaining: Some(42),
                    reset_at: None,
                    reset_after_seconds: Some(12.5),
                }),
                retry_after_seconds: Some(3.0),
                ..RateLimits::default()
            }]
        );
        let (events, end) = ask(&mut rl_session, "rate_limits {}").await;
        assert_eq!(end, TurnEnd::Completed);
        assert!(
            !events
                .iter()
                .any(|event| matches!(event, Event::RateLimits(_)))
        );
        rl_session.control.close().await.unwrap();
    }

    async fn read_http_post_body(listener: &AsyncTcpListener) -> (tokio::net::TcpStream, Vec<u8>) {
        let (stream, _) = timeout(Duration::from_secs(10), listener.accept())
            .await
            .expect("expected HTTP request")
            .unwrap();
        let mut reader = AsyncBufReader::new(stream);
        let mut content_length = 0usize;
        loop {
            let mut line = String::new();
            assert!(reader.read_line(&mut line).await.unwrap() > 0);
            if line == "\r\n" {
                break;
            }
            if let Some((name, val)) = line.split_once(':')
                && name.eq_ignore_ascii_case("content-length")
            {
                content_length = val.trim().parse().unwrap();
            }
        }
        let mut body = vec![0; content_length];
        reader.read_exact(&mut body).await.unwrap();
        (reader.into_inner(), body)
    }

    async fn reply_chat_sse(mut stream: tokio::net::TcpStream, headers: &str, body: &str) {
        let head = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\n{headers}Content-Length: {}\r\nConnection: close\r\n\r\n",
            body.len()
        );
        stream.write_all(head.as_bytes()).await.unwrap();
        stream.write_all(body.as_bytes()).await.unwrap();
        stream.shutdown().await.unwrap();
    }

    fn chat_text_sse(text: &str) -> String {
        let c1 = json!({"choices":[{"index":0,"delta":{"role":"assistant","content":text},"finish_reason":"stop"}]});
        let c2 = json!({"choices":[],"usage":{"prompt_tokens":12,"completion_tokens":3,"total_tokens":15}});
        format!("data: {c1}\n\ndata: {c2}\n\ndata: [DONE]\n\n")
    }

    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "needs the path of a real pi-runtime in BYOK_TEST_PI"]
    async fn real_pi_prepare_rate_limits_and_host_search() {
        let rig = Rig::new();
        let mut launch = rig.launch();
        let runtime = rig.runtime(&launch).await;
        // The raw RPC leg must use the same verified executable as the worker.
        let found = probe(&runtime, launch.clone()).await.unwrap();
        let executable = found.executable;

        // 1. Mode::Host web_search filters + structuredContent -> hostReceipt.
        {
            let dir = tempfile::tempdir().unwrap();
            fs::create_dir(dir.path().join("cwd")).unwrap();
            fs::create_dir(dir.path().join("home")).unwrap();
            fs::create_dir(dir.path().join("state")).unwrap();
            let listener = AsyncTcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let cfg_path = dir.path().join("pi-search.json");
            let cfg = json!({
                "api": "openai-completions",
                "provider": "ollama",
                "local": true,
                "baseUrl": format!("http://{addr}/v1"),
                "model": "fixture",
                "sessionDir": dir.path().join("state"),
                "sessionId": "host-search-e2e",
                "contextWindow": 32000,
                "maxTokens": 2048,
                "search": {
                    "mode": "auto",
                    "fallback": { "type": "host" },
                    "maxSearches": 1
                }
            });
            fs::write(&cfg_path, cfg.to_string()).unwrap();

            let server = tokio::spawn(async move {
                let (s1, _b1) = read_http_post_body(&listener).await;
                let args = json!({
                    "query": "rust 2026",
                    "allowedDomains": ["rust-lang.org"],
                    "blockedDomains": ["spam.example"],
                    "recencyDays": 30
                });
                let tc = json!({
                    "choices": [{
                        "index": 0,
                        "delta": {
                            "role": "assistant",
                            "tool_calls": [{
                                "index": 0,
                                "id": "call_ws_1",
                                "type": "function",
                                "function": {"name": "web_search", "arguments": args.to_string()}
                            }]
                        },
                        "finish_reason": "tool_calls"
                    }]
                });
                let u1 = json!({"choices":[],"usage":{"prompt_tokens":10,"completion_tokens":5,"total_tokens":15}});
                reply_chat_sse(
                    s1,
                    "",
                    &format!("data: {tc}\n\ndata: {u1}\n\ndata: [DONE]\n\n"),
                )
                .await;
                let (s2, _b2) = read_http_post_body(&listener).await;
                reply_chat_sse(s2, "", &chat_text_sse("done")).await;
            });

            let mut child = AsyncCommand::new(&executable)
                .current_dir(dir.path().join("cwd"))
                .env("HOME", dir.path().join("home"))
                .args(["--mode", "rpc", "--host-config"])
                .arg(&cfg_path)
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .kill_on_drop(true)
                .spawn()
                .unwrap();
            let mut stdin = child.stdin.take().unwrap();
            let mut lines = AsyncBufReader::new(child.stdout.take().unwrap()).lines();
            let mut saw_sources = None;
            stdin
                .write_all(b"{\"id\":1,\"type\":\"prompt\",\"message\":\"search\"}\n")
                .await
                .unwrap();
            stdin.flush().await.unwrap();
            while let Some(line) = timeout(Duration::from_secs(30), lines.next_line())
                .await
                .unwrap()
                .unwrap()
            {
                let frame: Value = serde_json::from_str(&line).unwrap();
                match frame["type"].as_str() {
                    Some("external_tool_request") => {
                        assert_eq!(frame["toolName"], "web_search");
                        assert_eq!(
                            frame["arguments"]["allowedDomains"],
                            json!(["rust-lang.org"])
                        );
                        assert_eq!(
                            frame["arguments"]["blockedDomains"],
                            json!(["spam.example"])
                        );
                        assert_eq!(frame["arguments"]["recencyDays"], 30);
                        let reply = json!({
                            "id": 2,
                            "type": "external_tool_response",
                            "requestId": frame["requestId"],
                            "result": {
                                "content": [{"type": "text", "text": "found"}],
                                "isError": false,
                                "structuredContent": {
                                    "provider": "codex-delegated",
                                    "searches": 1,
                                    "sources": [{
                                        "url": "https://www.rust-lang.org/",
                                        "title": "Rust",
                                        "snippet": "fast and safe"
                                    }]
                                }
                            }
                        });
                        stdin
                            .write_all(format!("{reply}\n").as_bytes())
                            .await
                            .unwrap();
                        stdin.flush().await.unwrap();
                    }
                    Some("search_sources") => {
                        saw_sources = Some(frame);
                    }
                    Some("agent_settled") => {
                        assert_eq!(frame["outcome"], "completed", "{frame}");
                        break;
                    }
                    _ => {}
                }
            }
            stdin
                .write_all(b"{\"id\":3,\"type\":\"stop\"}\n")
                .await
                .unwrap();
            stdin.flush().await.unwrap();
            let _ = child.wait().await.unwrap();
            server.await.unwrap();
            let sources = saw_sources.expect("expected search_sources frame");
            assert_eq!(sources["data"]["provider"], "codex-delegated");
            assert_eq!(
                sources["data"]["sources"][0]["provenance"],
                json!("hostReceipt")
            );
        }

        // 2 & 3. RateLimits + prepare + seed_history + byte-identical digest + tamper rejection.
        let listener = AsyncTcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let base_url = format!("http://{addr}/v1");
        let session_id = "33333333-3333-4333-8333-333333333333";

        let prep_input = PrepareInput {
            reasoning: Some(byok_runtime::PreparedReasoning {
                mapped_effort: Some("vendor-medium".into()),
                thinking_format: Some("openai".into()),
                supports_reasoning_effort: Some(true),
            }),
            effort: Some("medium".into()),
            cwd: rig.stage.path("workspace"),
            scratch: rig.stage.path("scratch"),
            records: rig.stage.path("records"),
            env: launch.env.clone(),
            executable: Some(executable.clone()),
            instructions: Some("prepared-system".into()),
            provider: Provider {
                protocol: Protocol::OpenAiChat,
                vendor: None,
                plan: None,
                base_url: base_url.clone(),
                model: "fixture".into(),
                context_tokens: 32000,
                output_tokens: 2048,
                cache_retention: None,
                allow_lan_http: false,
                ca_cert_path: None,
                temperature: Some(0.2),
                headers: std::collections::BTreeMap::new(),
            },
            mcp_servers: Vec::new(),
            images: false,
            session_id: session_id.into(),
            history: vec![
                PreparedHistoryMessage {
                    role: PreparedRole::User,
                    text: "earlier q".into(),
                },
                PreparedHistoryMessage {
                    role: PreparedRole::Assistant,
                    text: "earlier a".into(),
                },
            ],
            prompt: "final question".into(),
            hide_built_in_tools: true,
        };
        let prepared = runtime.prepare(prep_input.clone()).await.unwrap();
        assert_eq!(runtime.prepare(prep_input.clone()).await.unwrap(), prepared);
        let mut refused = prep_input.clone();
        refused.provider.temperature = Some(2.5);
        let error = runtime.prepare(refused).await.unwrap_err();
        assert!(
            matches!(&error, OpenError::Unsupported(why) if why.contains("temperature must be between 0 and 2")),
            "{error}"
        );
        assert_eq!(prepared.runtime_name, "pi-runtime");
        let manifest: Value =
            serde_json::from_str(include_str!("../src/pi/manifest.json")).unwrap();
        assert_eq!(prepared.runtime_version, manifest["version"]);
        assert_eq!(prepared.runtime_commit, manifest["commit"]);
        assert_eq!(prepared.runtime_commit.len(), 40);
        assert!(
            prepared
                .runtime_commit
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        );

        let listener_arc = Arc::new(listener);
        let srv_listener = listener_arc.clone();
        let server = tokio::spawn(async move {
            let (stream, body) = read_http_post_body(&srv_listener).await;
            reply_chat_sse(
                stream,
                "x-ratelimit-limit-requests: 120\r\nx-ratelimit-remaining-requests: 119\r\n",
                &chat_text_sse("matched"),
            )
            .await;
            body
        });

        let mut tamper_launch = launch.clone();
        launch.effort = prep_input.effort.clone();
        launch.provider = Some(prep_input.provider.clone());
        launch.instructions = prep_input.instructions.clone();
        launch.prepared = Some(PreparedLaunch {
            reasoning: prep_input.reasoning.clone(),
            session_id: session_id.into(),
            history: prep_input.history.clone(),
            expected_request_body_sha256: prepared.body_sha256.clone(),
            hide_built_in_tools: true,
        });
        let mut session = open(&runtime, launch).await.unwrap();
        let (events, end) = ask(&mut session, "final question").await;
        assert_eq!(end, TurnEnd::Completed);
        let posted = server.await.unwrap();
        let request: Value = serde_json::from_slice(&posted).unwrap();
        assert_eq!(request["reasoning_effort"], "vendor-medium");
        assert_eq!(request["temperature"], 0.2);
        assert_eq!(sha256_hex(&posted), prepared.body_sha256);
        assert_eq!(posted.len() as u64, prepared.body_bytes);
        let rl = events.iter().find_map(|event| match event {
            Event::RateLimits(limits) => Some(limits.as_ref()),
            Event::Text { .. }
            | Event::ToolStarted { .. }
            | Event::ToolEnded { .. }
            | Event::ResponseModel(_)
            | Event::Usage { .. }
            | Event::TurnEnded(_) => None,
        });
        let rl = rl.expect("expected Event::RateLimits from response headers");
        assert_eq!(rl.requests.as_ref().and_then(|w| w.remaining), Some(119));
        session.control.close().await.unwrap();

        // Tampered digest produces request_digest_mismatch with zero HTTP requests.
        tamper_launch.effort = prep_input.effort;
        tamper_launch.provider = Some(prep_input.provider);
        tamper_launch.instructions = prep_input.instructions;
        tamper_launch.prepared = Some(PreparedLaunch {
            reasoning: prep_input.reasoning,
            session_id: "44444444-4444-4444-8444-444444444444".into(),
            history: prep_input.history,
            expected_request_body_sha256: "0".repeat(64),
            hide_built_in_tools: true,
        });
        let mut tamper_session = open(&runtime, tamper_launch).await.unwrap();
        let (_, end) = ask(&mut tamper_session, "final question").await;
        match end {
            TurnEnd::Failed {
                message,
                evidence,
                class,
            } => {
                assert!(message.contains("request_digest_mismatch"), "{message}");
                assert_eq!(evidence, Evidence::Structured);
                assert_eq!(class, FailureClass::InvalidRequest);
            }
            other @ (TurnEnd::Completed | TurnEnd::Interrupted) => {
                panic!("expected request_digest_mismatch failure, got {other:?}")
            }
        }
        assert!(
            timeout(Duration::from_millis(200), listener_arc.accept())
                .await
                .is_err(),
            "tampered digest must send zero HTTP requests"
        );
        tamper_session.control.close().await.unwrap();
    }
}

#[test]
fn actor() {
    tool_stage::enter();
}

/// `SearchFallback::Host` from the call of the model to the search service, which is on the loopback
/// interface here. The token is worth nothing, and Codex is a script.
mod host_search {
    use super::*;
    use byok_runtime::SearchFallback;
    use std::collections::VecDeque;
    use std::sync::atomic::AtomicUsize;
    use std::sync::{Mutex as StdMutex, PoisonError};

    const TOKEN: &str = "token-marker-416-0000000000";
    const QUERY: &str = r#"{"query":"rust"}"#;

    /// `None` ends the connection without an answer.
    type Reply = Option<(u16, String)>;

    struct Service {
        url: String,
        /// The authorization and the body of every request.
        asked: Arc<StdMutex<Vec<(String, Value)>>>,
        replies: Arc<StdMutex<VecDeque<Reply>>>,
        /// The most requests that waited for an answer at the same time.
        most: Arc<AtomicUsize>,
    }

    impl Service {
        fn start(delay: Duration) -> Self {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let this = Self {
                url: format!("http://{}/search", listener.local_addr().unwrap()),
                asked: Arc::default(),
                replies: Arc::default(),
                most: Arc::default(),
            };
            let (asked, replies) = (this.asked.clone(), this.replies.clone());
            let (most, open) = (this.most.clone(), Arc::new(AtomicUsize::new(0)));
            std::thread::spawn(move || {
                for mut stream in listener.incoming().flatten() {
                    let (asked, replies) = (asked.clone(), replies.clone());
                    let (most, open) = (most.clone(), open.clone());
                    std::thread::spawn(move || {
                        most.fetch_max(open.fetch_add(1, Ordering::SeqCst) + 1, Ordering::SeqCst);
                        asked.lock().unwrap().push(read(&stream));
                        std::thread::sleep(delay);
                        open.fetch_sub(1, Ordering::SeqCst);
                        let reply = replies.lock().unwrap().pop_front();
                        if let Some((status, body)) = reply.unwrap_or_else(|| found(1)) {
                            let _ = write!(
                                stream,
                                "HTTP/1.1 {status} Status\r\nretry-after: 30\r\n\
                                 connection: close\r\ncontent-length: {}\r\n\r\n{body}",
                                body.len()
                            );
                        }
                    });
                }
            });
            this
        }

        fn asked(&self) -> Vec<(String, Value)> {
            self.asked
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .clone()
        }
    }

    fn read(stream: &TcpStream) -> (String, Value) {
        let mut reader = BufReader::new(stream);
        let (mut line, mut length, mut authorization) = (String::new(), 0, String::new());
        while reader.read_line(&mut line).unwrap() > 2 {
            let (name, value) = line.split_once(':').unwrap_or_default();
            match name.to_ascii_lowercase().as_str() {
                "content-length" => length = value.trim().parse().unwrap(),
                "authorization" => authorization = value.trim().into(),
                _ => {}
            }
            line.clear();
        }
        let mut body = vec![0; length];
        reader.read_exact(&mut body).unwrap();
        (authorization, serde_json::from_slice(&body).unwrap())
    }

    fn found(results: usize) -> Reply {
        let result = |at| json!({"url": format!("https://rust-lang.org/{at}"), "title": "Rust"});
        let results: Vec<_> = (0..results).map(result).collect();
        let body = json!({"output": "a language", "results": results});
        Some((200, body.to_string()))
    }

    fn choose_model(rig: &Rig) {
        fs::write(rig.stage.path("codex/config.toml"), "model = \"chosen\"\n").unwrap();
    }

    fn launch(rig: &Rig, service: &Service, program: PathBuf) -> Launch {
        let mut launch = rig.launch_of(program);
        let home = rig.stage.path("codex");
        fs::create_dir(&home).unwrap();
        let auth = json!({"tokens": {"access_token": TOKEN}});
        fs::write(home.join("auth.json"), auth.to_string()).unwrap();
        choose_model(rig);
        let codex = rig.stage.path("codex.sh");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            let script = format!(
                "#!/bin/sh\ncase \"$*\" in\n\
                 'app-server --help') echo 'Usage: codex app-server' ;;\n\
                 --version) echo 'codex-cli 99.0.0' ;;\n\
                 *) echo \"$CODEX_HOME $*\" >>'{}'; exit 1 ;;\nesac\n",
                rig.stage.path("codex.runs").display()
            );
            fs::write(&codex, script).unwrap();
            fs::set_permissions(&codex, fs::Permissions::from_mode(0o755)).unwrap();
        }
        let env = [
            // The driver without a pin. Only that one can be sent to another service and program.
            (stage::FAKE_PI, "1".into()),
            ("BYOK_TEST_SEARCH_URL", service.url.clone().into()),
            ("BYOK_TEST_SEARCH_CODEX", codex.into()),
            ("CODEX_HOME", home.into()),
        ];
        launch
            .env
            .extend(env.map(|(name, value)| (name.into(), value)));
        launch.search = Some(WebSearch {
            route: SearchRoute::Auto {
                fallback: SearchFallback::Host,
                engine: None,
            },
            max_searches: None,
        });
        launch
    }

    /// How often a Codex began to search.
    fn runs(rig: &Rig) -> Vec<String> {
        stage::notes(&rig.stage, "codex.runs")
    }

    fn heard(rig: &Rig, kind: &str) -> Vec<Value> {
        let frames = stage::notes(&rig.stage, stage::HEARD).into_iter();
        let frames = frames.map(|frame| serde_json::from_str::<Value>(&frame).unwrap());
        frames.filter(|frame| frame["type"] == kind).collect()
    }

    async fn search(session: &mut Session, arguments: &str) -> String {
        let (events, end) = ask(session, format!("use web_search {arguments}")).await;
        assert_eq!(end, TurnEnd::Completed);
        text(&events)
    }

    async fn search_events(session: &mut Session, arguments: &str) -> (String, Vec<Value>) {
        let (events, end) = ask(session, format!("use web_search {arguments}")).await;
        assert_eq!(end, TurnEnd::Completed);
        let obs = events
            .iter()
            .filter_map(|event| {
                let Event::ToolEnded {
                    output: Some(byok_runtime::ToolText::Whole(raw)),
                    ..
                } = event
                else {
                    return None;
                };
                assert!(!raw.contains(TOKEN), "{raw}");
                let parsed: Value = serde_json::from_str(raw).ok()?;
                parsed.pointer("/result/details/hostSearch").cloned()
            })
            .collect();
        (text(&events), obs)
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn every_filter_reaches_the_service_and_the_answer_names_its_sources() {
        let rig = Rig::new();
        let service = Service::start(Duration::ZERO);
        service.replies.lock().unwrap().push_back(found(3));
        let mut session = rig.open(launch(&rig, &service, FAKE.into())).await.unwrap();
        let arguments = r#"{"query":"rust","count":2,"allowedDomains":["rust-lang.org"],
            "blockedDomains":["spam.example"],"recencyDays":7}"#;
        let (answer_text, obs) = search_events(&mut session, arguments).await;
        assert_eq!(answer_text, "a language");
        assert_eq!(obs.len(), 1, "{obs:?}");
        assert_eq!(obs[0]["sentCount"], 1);
        assert_eq!(obs[0]["channel"], "delegated_native");
        assert_eq!(obs[0]["extraFeePossible"], false);
        assert_eq!(obs[0]["error"], Value::Null);
        assert_eq!(obs[0]["citations"].as_array().unwrap().len(), 2);

        let asked = service.asked();
        assert_eq!(asked.len(), 1);
        let (authorization, body) = &asked[0];
        assert_eq!(*authorization, format!("Bearer {TOKEN}"));
        assert_eq!(
            body["commands"],
            json!({"search_query": [{"q": "rust", "domains": ["rust-lang.org"], "recency": 7}]})
        );
        assert_eq!(
            body["settings"]["filters"],
            json!({"allowed_domains": ["rust-lang.org"], "blocked_domains": ["spam.example"]})
        );
        let answer = &heard(&rig, "external_tool_response")[0]["result"];
        let source = |at| json!({"url": format!("https://rust-lang.org/{at}"), "title": "Rust"});
        assert_eq!(
            answer["structuredContent"],
            json!({"provider": "codex-delegated", "searches": 1, "sources": [source(0), source(1)]})
        );
        let provenance = &answer["details"]["provenance"];
        assert_eq!(provenance["channel"], "delegated_native");
        assert_eq!(provenance["extraFeePossible"], false);
        session.control.close().await.unwrap();
        assert_eq!(runs(&rig), Vec::<String>::new());
        assert_eq!(rig.stage.files_with(TOKEN), ["codex/auth.json"]);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn returned_citations_are_filtered_by_domain_and_all_disallowed_fails_closed() {
        let rig = Rig::new();
        let service = Service::start(Duration::ZERO);
        let mixed = json!({
            "output": "filtered answer",
            "results": [
                {"url": "https://badrust-lang.org/spoof", "title": "Spoof"},
                {"url": "https://blocked.rust-lang.org/no", "title": "Blocked"},
                {"url": "https://RUST-LANG.ORG./ok", "title": "Exact"},
                {"url": "https://doc.rust-lang.org/std", "title": "Sub"},
            ]
        });
        let all_disallowed = json!({
            "output": "only bad citations",
            "results": [
                {"url": "https://badrust-lang.org/spoof", "title": "Spoof"},
                {"url": "https://sub.blocked.rust-lang.org/no", "title": "Blocked"},
            ]
        });
        {
            let mut replies = service.replies.lock().unwrap();
            replies.push_back(Some((200, mixed.to_string())));
            replies.push_back(Some((200, all_disallowed.to_string())));
        }
        let mut session = rig.open(launch(&rig, &service, FAKE.into())).await.unwrap();
        let arguments = r#"{"query":"rust","count":2,"allowedDomains":["rust-lang.org"],
            "blockedDomains":["blocked.rust-lang.org"]}"#;
        assert_eq!(search(&mut session, arguments).await, "filtered answer");

        let answer = &heard(&rig, "external_tool_response")[0]["result"];
        let expected_sources = json!([
            {"url": "https://rust-lang.org./ok", "title": "Exact"},
            {"url": "https://doc.rust-lang.org/std", "title": "Sub"},
        ]);
        assert_eq!(answer["structuredContent"]["sources"], expected_sources);
        assert_eq!(answer["details"]["results"], expected_sources);

        let (rejected, obs) = search_events(&mut session, arguments).await;
        assert!(
            rejected.contains("fast_path_domain_filter_ignored"),
            "{rejected}"
        );
        assert_eq!(obs.len(), 1, "{obs:?}");
        assert_eq!(obs[0]["sentCount"], 1);
        assert_eq!(obs[0]["error"], "fast_path_domain_filter_ignored");
        assert_eq!(obs[0]["citations"], json!([]));
        assert_eq!(service.asked().len(), 2);
        session.control.close().await.unwrap();
        assert_eq!(runs(&rig), Vec::<String>::new());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_failure_ends_the_call_and_a_filter_that_would_be_lost_sends_nothing() {
        let rig = Rig::new();
        let service = Service::start(Duration::ZERO);
        let mut session = rig.open(launch(&rig, &service, FAKE.into())).await.unwrap();
        let (before, _) = ask(&mut session, "inspect").await;
        let mut sent = 0;
        let refusal = |status| Some((status, "{}".to_owned()));
        for (reply, why) in [
            (refusal(401), "fast_path_http_401"),
            (refusal(403), "fast_path_http_403"),
            (Some((200, "not json".into())), "fast_path_invalid_json"),
            (None, "fast_path_network_error"),
        ] {
            service.replies.lock().unwrap().push_back(reply);
            let (answer, obs) = search_events(&mut session, QUERY).await;
            assert!(answer.contains(why), "{answer}");
            assert_eq!(obs.len(), 1, "{why}: {obs:?}");
            assert_eq!(obs[0]["sentCount"], 1, "{why}: {obs:?}");
            assert_eq!(obs[0]["error"], why, "{why}: {obs:?}");
            sent += 1;
            assert_eq!(service.asked().len(), sent, "{why}");
        }

        // Codex would take the query then, but it has no such filter.
        fs::remove_file(rig.stage.path("codex/config.toml")).unwrap();
        for (arguments, why, code) in [
            (
                r#"{"query":"rust","blockedDomains":["spam.example"]}"#,
                "cli_filters_unsupported",
                "cli_filters_unsupported",
            ),
            (
                r#"{"query":"rust","recencyDays":7}"#,
                "cli_filters_unsupported",
                "cli_filters_unsupported",
            ),
            (
                r#"{"query":"rust","region":"ch"}"#,
                "unknown field",
                "invalid_arguments",
            ),
        ] {
            let (answer, obs) = search_events(&mut session, arguments).await;
            assert!(answer.contains(why), "{answer}");
            assert_eq!(obs.len(), 1, "{why}: {obs:?}");
            assert_eq!(obs[0]["sentCount"], 0, "{why}: {obs:?}");
            assert_eq!(obs[0]["error"], code, "{why}: {obs:?}");
        }
        assert_eq!(service.asked().len(), sent);

        choose_model(&rig);
        service.replies.lock().unwrap().push_back(refusal(429));
        // The second one waits for the time that the service gave.
        for _ in 0..2 {
            let answer = search(&mut session, QUERY).await;
            assert!(answer.contains("rate limited"), "{answer}");
            assert_eq!(service.asked().len(), sent + 1);
        }

        let (after, _) = ask(&mut session, "inspect").await;
        assert_eq!(text(&before), text(&after));
        assert_eq!(heard(&rig, "configure_external_tools").len(), 1);
        session.control.close().await.unwrap();
        assert_eq!(runs(&rig), Vec::<String>::new());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn the_searches_of_an_account_go_out_one_after_the_other() {
        // Each session has a process of its own, and both use the login of the first.
        let (rig, other) = (Rig::new(), Rig::new());
        let service = Service::start(Duration::from_millis(200));
        let mut session = rig.open(launch(&rig, &service, FAKE.into())).await.unwrap();
        let mut launch = launch(&other, &service, FAKE.into());
        let home = rig.stage.path("codex");
        launch.env.insert("CODEX_HOME".into(), home.into());
        let mut second = other.open(launch).await.unwrap();
        let call = json!({"tool": "web_search", "args": {"query": "rust"}});
        let calls = format!("use_many {}", Value::Array(vec![call; 4]));
        let ends = tokio::join!(
            ask(&mut session, calls.clone()),
            ask(&mut second, calls.clone())
        );
        assert_eq!(
            (ends.0.1, ends.1.1),
            (TurnEnd::Completed, TurnEnd::Completed)
        );
        assert_eq!(service.asked().len(), 8);
        assert_eq!(service.most.load(Ordering::SeqCst), 1);
        session.control.close().await.unwrap();
        second.control.close().await.unwrap();
    }

    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread")]
    async fn codex_gets_a_query_that_it_can_keep_once_and_with_its_domains() {
        let rig = Rig::new();
        let service = Service::start(Duration::ZERO);
        let mut session = rig.open(launch(&rig, &service, FAKE.into())).await.unwrap();
        fs::remove_file(rig.stage.path("codex/config.toml")).unwrap();
        let arguments = r#"{"query":"rust","count":2,"allowedDomains":["rust-lang.org"]}"#;
        let answer = search(&mut session, arguments).await;
        assert!(answer.contains("codex_cli_start_failed"), "{answer}");
        session.control.close().await.unwrap();

        let runs = runs(&rig);
        assert_eq!(runs.len(), 1, "{runs:?}");
        let home = rig.stage.path("codex");
        assert!(runs[0].starts_with(home.to_str().unwrap()), "{runs:?}");
        for setting in [
            r#"tools.web_search.allowed_domains=["rust-lang.org"]"#,
            "features.shell_tool=false",
            r#"sandbox_mode="read-only""#,
        ] {
            assert!(runs[0].contains(setting), "{setting}: {runs:?}");
        }
        assert!(service.asked().is_empty());
    }

    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "needs the path of a real pi-runtime in BYOK_TEST_PI"]
    async fn a_real_pi_searches_with_every_filter_and_keeps_its_prefix_after_a_failure() {
        let rig = Rig::new();
        let service = Service::start(Duration::ZERO);
        let program = std::env::var_os("BYOK_TEST_PI").expect("BYOK_TEST_PI is not set");
        let mut session = rig
            .open(launch(&rig, &service, program.into()))
            .await
            .unwrap();
        let arguments = r#"{"query":"rust","count":2,"allowedDomains":["rust-lang.org"],"blockedDomains":["spam.example"],"recencyDays":7}"#;
        let refusal = Some((403, "{}".to_owned()));
        for (reply, expected) in [
            (found(3), "https://rust-lang.org/1"),
            // Pi keeps the reason of the worker from the model.
            (refusal, "host search failed"),
        ] {
            service.replies.lock().unwrap().push_back(reply);
            let (events, end) = ask(&mut session, format!("[[use web_search {arguments}]]")).await;
            assert_eq!(end, TurnEnd::Completed);
            assert!(text(&events).contains(expected), "{events:?}");
            assert!(!text(&events).contains("https://rust-lang.org/2"));
        }
        let asked = service.asked();
        assert_eq!(asked.len(), 2);
        for (_, body) in asked {
            assert_eq!(
                body["commands"],
                json!({"search_query": [{"q": "rust", "domains": ["rust-lang.org"], "recency": 7}]})
            );
            assert_eq!(
                body["settings"]["filters"]["blocked_domains"],
                json!(["spam.example"])
            );
        }
        go_on(&rig.bodies());
        session.control.close().await.unwrap();
        assert_eq!(runs(&rig), Vec::<String>::new());
    }
}
