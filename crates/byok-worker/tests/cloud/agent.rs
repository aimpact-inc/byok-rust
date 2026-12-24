//! The agent of the tests. A word in brackets in its instruction says what it does. The one in
//! `byok-host/tests/ts/device.mjs` does the same for the published device.

use async_trait::async_trait;
use byok_kernel::Executor;
use byok_runtime::testing::ScriptedRuntime;
use byok_runtime::{
    Control, ControlError, Descriptor, Event, Found, Launch, McpServer, OpenError, Runtime,
    Session, SessionRef, StillRunning, ToolText, TurnEnd, UserInput,
};
use byok_worker::Driver;
use serde_json::{Value, json};
use std::fs;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::time::sleep;

/// More than the pause of a device between two messages, so every event gets one of its own.
const STEP: Duration = Duration::from_millis(400);

pub fn worker() -> ExitCode {
    byok_worker::run(vec![Driver {
        descriptor: descriptor(),
        runtime: |_| Box::new(Agent(descriptor())),
    }])
}

fn descriptor() -> Descriptor {
    Descriptor {
        id: Executor::new("pi").unwrap(),
        steer: true,
        images: true,
        mcp_servers: true,
        usage_per_request: true,
        skills: true,
        ..ScriptedRuntime::plain().descriptor().clone()
    }
}

#[derive(Debug)]
struct Agent(Descriptor);

#[async_trait]
impl Runtime for Agent {
    fn descriptor(&self) -> &Descriptor {
        &self.0
    }

    async fn probe(&self, _: Launch) -> Result<Found, OpenError> {
        Ok(Found {
            executable: "/agent".into(),
            version: None,
        })
    }

    async fn start(&self, launch: Launch) -> Result<Session, OpenError> {
        let (sender, events) = mpsc::channel(16);
        let control = Arc::new(Play {
            events: Mutex::new(Some(sender)),
            turn: Mutex::default(),
            servers: launch.mcp_servers,
        });
        Ok(Session { control, events })
    }
}

/// What somebody says to a turn.
enum Word {
    Steer(String),
    Stop,
}

#[derive(Debug)]
struct Play {
    events: Mutex<Option<mpsc::Sender<Event>>>,
    turn: Mutex<Option<mpsc::Sender<Word>>>,
    servers: Vec<McpServer>,
}

impl Play {
    async fn tell(&self, word: Word) -> Result<(), ControlError> {
        let turn = self.turn.lock().unwrap().clone();
        let turn = turn.ok_or(ControlError::NotRunning)?;
        turn.send(word).await.map_err(|_| ControlError::NotRunning)
    }
}

#[async_trait]
impl Control for Play {
    fn session_ref(&self) -> SessionRef {
        SessionRef("session-1".into())
    }

    async fn prompt(&self, UserInput { text, images }: UserInput) -> Result<(), ControlError> {
        let events = self.events.lock().unwrap().clone();
        let events = events.ok_or(ControlError::Closed)?;
        let (turn, words) = mpsc::channel(4);
        *self.turn.lock().unwrap() = Some(turn);
        let servers = self.servers.clone();
        tokio::spawn(async move {
            let end = play(&text, &images, &events, words, &servers).await;
            let _ = events.send(Event::TurnEnded(end)).await;
        });
        Ok(())
    }

    async fn steer(&self, UserInput { text, images }: UserInput) -> Result<(), ControlError> {
        self.tell(Word::Steer(text + &seen(&images))).await
    }

    async fn interrupt(&self) -> Result<(), ControlError> {
        self.tell(Word::Stop).await
    }

    async fn close(&self) -> Result<(), StillRunning> {
        self.events.lock().unwrap().take();
        Ok(())
    }
}

/// What an agent finds when it opens the images. It ends with a dot, because the worker holds back a
/// letter that can begin the secret in the address of an MCP server, and the secret is random.
fn seen(images: &[PathBuf]) -> String {
    let of_one = |path: &PathBuf| {
        let content = fs::read_to_string(path).unwrap();
        format!(" {content}.{}.", path.extension().unwrap().display())
    };
    images.iter().map(of_one).collect()
}

async fn play(
    text: &str,
    images: &[PathBuf],
    events: &mpsc::Sender<Event>,
    mut words: mpsc::Receiver<Word>,
    servers: &[McpServer],
) -> TurnEnd {
    let say = async |event| {
        let _ = events.send(event).await;
        sleep(STEP).await;
    };
    let speak = |text: &str| Event::Text { delta: text.into() };
    if text.contains("[submit]") {
        let taken = submit(
            &servers[0],
            [json!({"answer": 1}), json!({"answer": "yes"})],
        )
        .await;
        say(speak(&format!("Taken: {}", taken.join(", ")))).await;
        return TurnEnd::Completed;
    }
    if text.contains("[wait]") {
        say(speak(&format!("Working.{}", seen(images)))).await;
        return match words.recv().await {
            Some(Word::Steer(text)) => {
                say(speak(&format!("Steered: {text}"))).await;
                TurnEnd::Completed
            }
            Some(Word::Stop) | None => TurnEnd::Interrupted,
        };
    }
    let output = match text {
        text if text.contains("[tool]") => "Say hello.".to_owned(),
        // No two devices send the same content.
        text if let Some((_, own)) = text.split_once("[long]") => {
            format!("{}{own}", "0123456789".repeat(20_000))
        }
        // How much of a long instruction arrived. What the device puts before it is not the same for
        // the two devices.
        text => {
            let own = text.split_once("[count]");
            let marks = own.map_or(0, |(_, own)| own.matches('#').count());
            say(speak(&format!("Hello after {marks} marks."))).await;
            return TurnEnd::Completed;
        }
    };
    let call = || "call-1".to_owned();
    say(Event::ToolStarted {
        call: call(),
        name: "echo".into(),
        input: Some(ToolText::Whole(r#"{"say":"hello"}"#.into())),
    })
    .await;
    say(Event::ToolEnded {
        call: call(),
        failed: false,
        output: Some(ToolText::Whole(output)),
    })
    .await;
    say(Event::Usage {
        input_tokens: Some(7),
        output_tokens: Some(5),
        cache_read_tokens: None,
        cache_write_tokens: None,
    })
    .await;
    say(speak("Done.")).await;
    TurnEnd::Completed
}

/// Gives the documents to `submit_result`, and tells which of them it took.
async fn submit(server: &McpServer, documents: [Value; 2]) -> Vec<String> {
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let post = |method: &str, params: Value| {
        let body = json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": params});
        client.post(&server.url).body(body.to_string())
    };
    let hello = post("initialize", json!({"protocolVersion": "2025-06-18"}));
    let hello = hello.send().await.unwrap();
    let session = &hello.headers()["mcp-session-id"];
    let mut taken = Vec::new();
    for document in documents {
        let params = json!({"name": "submit_result", "arguments": document});
        let call = post("tools/call", params).header("mcp-session-id", session);
        let answer = call.send().await.unwrap().text().await.unwrap();
        let answer: Value = serde_json::from_str(&answer).unwrap();
        taken.push((answer["result"]["isError"] != true).to_string());
    }
    taken
}
