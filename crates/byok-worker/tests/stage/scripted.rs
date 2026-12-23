//! The worker program with a scripted agent, which starts a real process that never ends by itself.

#![allow(clippy::unwrap_used)]

#[path = "mod.rs"]
mod stage;

use async_trait::async_trait;
use byok_platform::process_tree::{OwnedTree, ProcessTrees, Root};
use byok_runtime::pipe::{self, Hello, ToDevice, ToWorker};
use byok_runtime::testing::ScriptedRuntime;
use byok_runtime::{
    Control, ControlError, Descriptor, Event, Launch, OpenError, Runtime, Session, SessionRef,
    StillRunning, ToolCall, ToolGate, TurnEnd, Verdict,
};
use byok_worker::Driver;
use stage::{BREAK, LEAK, LONG, STAGE, Stage};
use std::fs;
use std::io::{Read, Write};
use std::process::ExitCode;
use std::sync::{Arc, Mutex};

fn main() -> ExitCode {
    let mut args = std::env::args_os().skip(1);
    match args.next() {
        // What a tool of a real agent leaves behind.
        Some(role) if role == "detached" => {
            Stage(args.next().unwrap().into()).appear("detached");
            std::thread::sleep(LONG * 4);
            return ExitCode::SUCCESS;
        }
        Some(_) => agent(),
        None => {}
    }
    if let Ok(way) = std::env::var(BREAK) {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(break_protocol(&way));
        return ExitCode::SUCCESS;
    }
    byok_worker::run(vec![Driver {
        descriptor: stage::descriptor(),
        runtime: |trees| {
            Box::new(Scripted {
                trees,
                runtime: ScriptedRuntime::new(stage::descriptor()),
            })
        },
    }])
}

fn stage() -> Stage {
    Stage(std::env::var_os(STAGE).unwrap().into())
}

/// Does not react when its stdin closes, so somebody has to end it.
fn agent() -> ! {
    let stage = stage();
    let mut key = String::new();
    std::io::stdin().read_to_string(&mut key).unwrap();
    let backwards: String = key.chars().rev().collect();
    fs::write(stage.path("agent.got"), backwards).unwrap();
    stage.appear("agent");
    // One that a failed test leaves behind ends itself.
    std::thread::sleep(LONG * 4);
    std::process::exit(3);
}

struct Scripted {
    trees: Arc<ProcessTrees>,
    runtime: ScriptedRuntime,
}

#[async_trait]
impl Runtime for Scripted {
    fn descriptor(&self) -> &Descriptor {
        self.runtime.descriptor()
    }

    async fn start(&self, mut launch: Launch) -> Result<Session, OpenError> {
        let stage = stage();
        stage.appear("worker");
        // More than a pipe holds.
        eprintln!("{}", "noise ".repeat(100_000));
        let mut args = vec!["agent".into()];
        if let Some(leak) = std::env::var_os(LEAK) {
            eprintln!("{}", leak.display());
            for directory in [&launch.cwd, &launch.scratch, &std::env::temp_dir()] {
                fs::write(directory.join("leak"), leak.as_encoded_bytes()).unwrap();
            }
            args.push(leak);
        }
        let (tree, mut pipes) = self
            .trees
            .spawn(Root {
                program: std::env::current_exe().unwrap(),
                args,
                env: launch.env.clone(),
                cwd: launch.cwd.clone(),
            })
            .unwrap();
        if let Some(key) = &launch.provider_key {
            pipes.stdin.write_all(key.expose().as_bytes()).unwrap();
        }
        drop(pipes);
        stage.until("the agent is up", || stage.is_up("agent"));

        let asking = Arc::new(tokio::sync::Mutex::new(()));
        if let Some(gate) = launch.tool_gate.take() {
            let asking = asking.clone();
            launch.tool_gate = Some(Arc::new(Witness { gate, asking }));
        }
        let Session { control, events } = self.runtime.start(launch).await?;
        let control = Arc::new(ScriptedControl {
            control,
            tree: Mutex::new(tree),
            asking,
        });
        Ok(Session { control, events })
    }
}

/// Writes the verdict down, because a device that is gone cannot be told.
#[derive(Debug)]
struct Witness {
    gate: Arc<dyn ToolGate>,
    asking: Arc<tokio::sync::Mutex<()>>,
}

#[async_trait]
impl ToolGate for Witness {
    async fn authorize(&self, call: &ToolCall) -> Verdict {
        let (gate, call) = (self.gate.clone(), call.clone());
        let asking = self.asking.clone().lock_owned().await;
        let asked = tokio::spawn(async move {
            let verdict = gate.authorize(&call).await;
            fs::write(stage().path("verdict"), format!("{verdict:?}")).unwrap();
            drop(asking);
            verdict
        });
        asked.await.unwrap()
    }
}

#[derive(Debug)]
struct ScriptedControl {
    control: Arc<dyn Control>,
    tree: Mutex<OwnedTree>,
    asking: Arc<tokio::sync::Mutex<()>>,
}

#[async_trait]
impl Control for ScriptedControl {
    fn session_ref(&self) -> SessionRef {
        self.control.session_ref()
    }

    async fn prompt(&self, text: String) -> Result<(), ControlError> {
        self.control.prompt(text).await
    }

    async fn steer(&self, text: String) -> Result<(), ControlError> {
        self.control.steer(text).await
    }

    async fn interrupt(&self) -> Result<(), ControlError> {
        self.control.interrupt().await
    }

    async fn close(&self) -> Result<(), StillRunning> {
        drop(self.asking.lock().await);
        self.control.close().await?;
        let ended = self.tree.lock().unwrap().end(LONG);
        ended.map_err(|error| StillRunning(error.to_string()))
    }
}

/// A worker that is broken in one way. All but one of them can open a session.
async fn break_protocol(way: &str) {
    let (mut stdin, mut stdout) = (tokio::io::stdin(), tokio::io::stdout());
    if way == "build" {
        let hello = Hello::new("another build");
        return pipe::write(&mut stdout, &hello).await.unwrap();
    }
    pipe::write(&mut stdout, &Hello::new(pipe::BUILD))
        .await
        .unwrap();
    let _: Hello = pipe::read(&mut stdin).await.unwrap().unwrap();
    for frame in [
        ToDevice::Runtimes(vec![stage::descriptor()]),
        ToDevice::Opened(SessionRef("broken".into())),
    ] {
        pipe::write(&mut stdout, &frame).await.unwrap();
    }
    if way == "overtake" {
        return overtake(&mut stdin, &mut stdout).await;
    }
    while let Some(frame) = pipe::read(&mut stdin).await.unwrap() {
        if let ToWorker::Call { .. } = frame {
            let bytes = match way {
                "long" => u32::MAX.to_le_bytes().to_vec(),
                "malformed" => [&5_u32.to_le_bytes()[..], b"hello"].concat(),
                "unexpected" => pipe::encode(&ToDevice::Runtimes(Vec::new())).unwrap(),
                "questions" => (0..100)
                    .flat_map(|id| {
                        let (name, arguments) = ("write".into(), "{}".into());
                        let call = ToolCall { name, arguments };
                        pipe::encode(&ToDevice::Ask { id, call }).unwrap()
                    })
                    .collect(),
                _ => panic!("unknown way"),
            };
            use tokio::io::AsyncWriteExt;
            stdout.write_all(&bytes).await.unwrap();
            stdout.flush().await.unwrap();
        }
    }
}

/// Ends the turn of the first prompt, but dies at the second one without a reply to either.
async fn overtake(stdin: &mut tokio::io::Stdin, stdout: &mut tokio::io::Stdout) {
    let (mut prompts, mut room) = (0, 0);
    while prompts < 2 {
        let frame = pipe::read(stdin).await.unwrap().unwrap();
        let waited = prompts == 0 || room == 0;
        prompts += i32::from(matches!(frame, ToWorker::Call { .. }));
        room += i32::from(matches!(frame, ToWorker::Room));
        if waited && prompts > 0 && room > 0 {
            let end = ToDevice::Event(Event::TurnEnded(TurnEnd::Completed));
            pipe::write(stdout, &end).await.unwrap();
        }
    }
}
