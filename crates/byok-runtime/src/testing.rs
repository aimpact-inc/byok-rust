//! Conformance checks for a driver, and a scripted runtime that needs no agent.

use crate::{
    Control, ControlError, Descriptor, Event, Found, Launch, OpenError, Runtime, Session,
    SessionRef, StillRunning, ToolCall, ToolGate, ToolText, TurnEnd, UserInput, Verdict, open,
};
use async_trait::async_trait;
use byok_kernel::Executor;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;
use tokio::sync::{mpsc, oneshot};

/// Prompts that make a given agent behave as the checks need.
#[derive(Clone, Copy, Debug)]
pub struct Prompts<'a> {
    /// Ends on its own.
    pub short: &'a str,
    /// Runs until it is interrupted.
    pub endless: &'a str,
}

/// Runs the checks that every driver must pass. Panics on the first violation.
pub async fn check_runtime(runtime: &dyn Runtime, launch: Launch, prompts: Prompts<'_>) {
    let Session {
        control,
        mut events,
    } = open(runtime, launch).await.expect("the session opens");

    for _ in 0..2 {
        control
            .prompt(prompts.short.into())
            .await
            .expect("an idle session accepts a prompt");
        assert_eq!(turn_end(&mut events).await, TurnEnd::Completed);
    }

    control
        .prompt(prompts.endless.into())
        .await
        .expect("a finished turn frees the session");
    assert_eq!(
        control.prompt(prompts.short.into()).await,
        Err(ControlError::Busy),
        "a second prompt must not queue silently"
    );
    control.interrupt().await.expect("a running turn stops");
    assert_eq!(turn_end(&mut events).await, TurnEnd::Interrupted);
    assert_eq!(control.interrupt().await, Err(ControlError::NotRunning));

    control.close().await.expect("the session closes");
    control.close().await.expect("close can be repeated");
    assert_eq!(
        control.prompt(prompts.short.into()).await,
        Err(ControlError::Closed)
    );
    while let Some(event) = next(&mut events).await {
        assert!(
            !matches!(event, Event::TurnEnded(_)),
            "a turn ended more than once"
        );
    }
}

async fn next(events: &mut mpsc::Receiver<Event>) -> Option<Event> {
    tokio::time::timeout(Duration::from_secs(120), events.recv())
        .await
        .expect("the runtime went silent")
}

async fn turn_end(events: &mut mpsc::Receiver<Event>) -> TurnEnd {
    loop {
        match next(events).await {
            Some(Event::TurnEnded(end)) => return end,
            Some(_) => {}
            None => panic!("the events ended inside a turn"),
        }
    }
}

/// Echoes a prompt. Two prompts are special: `endless` counts until it is interrupted, and `tool`
/// calls a tool and tells the reason when the call is denied.
#[derive(Debug)]
pub struct ScriptedRuntime {
    descriptor: Descriptor,
}

impl ScriptedRuntime {
    pub fn new(descriptor: Descriptor) -> Self {
        Self { descriptor }
    }

    /// A runtime without any optional capability.
    pub fn plain() -> Self {
        Self::new(Descriptor {
            id: Executor::new("scripted").expect("the id is not empty"),
            steer: false,
            resume: false,
            mcp_servers: false,
            tool_gate: false,
            provider_key: false,
            effort: false,
            instructions: false,
            file_scope: false,
            usage_per_request: false,
            read_only: false,
            provider: false,
            subscription: false,
            images: false,
            skills: false,
            search: false,
            search_capability: None,
            accounts: None,
            prepare_input: false,
            only_without_asking: false,
        })
    }
}

#[derive(Debug)]
enum Turn {
    Idle(mpsc::Sender<Event>),
    /// Dropping the sender stops the turn.
    Running(Option<oneshot::Sender<()>>),
    Closed,
}

#[derive(Debug)]
struct ScriptedControl {
    turn: Mutex<Turn>,
    tool_gate: Option<Arc<dyn ToolGate>>,
}

impl ScriptedControl {
    fn turn(&self) -> std::sync::MutexGuard<'_, Turn> {
        self.turn.lock().unwrap_or_else(PoisonError::into_inner)
    }

    async fn play(&self, text: String, events: &mpsc::Sender<Event>) -> Option<()> {
        match text.as_str() {
            "endless" => {
                for number in 0_u64.. {
                    let delta = number.to_string();
                    events.send(Event::Text { delta }).await.ok()?;
                }
            }
            "tool" => {
                let call = ToolCall {
                    name: "write".into(),
                    arguments: "{}".into(),
                };
                let started = Event::ToolStarted {
                    call: "1".into(),
                    name: call.name.clone(),
                    input: Some(ToolText::Whole(call.arguments.clone())),
                };
                events.send(started).await.ok()?;
                let verdict = match &self.tool_gate {
                    Some(gate) => gate.authorize(&call).await,
                    None => Verdict::Allow,
                };
                let ended = Event::ToolEnded {
                    call: "1".into(),
                    failed: verdict != Verdict::Allow,
                    output: None,
                };
                events.send(ended).await.ok()?;
                if let Verdict::Deny { reason } = verdict {
                    events.send(Event::Text { delta: reason }).await.ok()?;
                }
            }
            _ => events.send(Event::Text { delta: text }).await.ok()?,
        }
        Some(())
    }
}

#[async_trait]
impl Runtime for ScriptedRuntime {
    fn descriptor(&self) -> &Descriptor {
        &self.descriptor
    }

    async fn probe(&self, launch: Launch) -> Result<Found, OpenError> {
        Ok(Found {
            executable: launch.executable.unwrap_or_else(|| "/scripted".into()),
            version: None,
        })
    }

    async fn start(&self, launch: Launch) -> Result<Session, OpenError> {
        let (sender, events) = mpsc::channel(16);
        let control = Arc::new(ScriptedControl {
            turn: Mutex::new(Turn::Idle(sender)),
            tool_gate: launch.tool_gate,
        });
        Ok(Session {
            control: Arc::new(Scripted(control)),
            events,
        })
    }
}

#[derive(Debug)]
struct Scripted(Arc<ScriptedControl>);

#[async_trait]
impl Control for Scripted {
    fn session_ref(&self) -> SessionRef {
        SessionRef("scripted".into())
    }

    async fn prompt(&self, input: UserInput) -> Result<(), ControlError> {
        let (stop, stopped) = oneshot::channel();
        let events = {
            let mut turn = self.0.turn();
            match std::mem::replace(&mut *turn, Turn::Running(Some(stop))) {
                Turn::Idle(events) => events,
                Turn::Running(stop) => {
                    *turn = Turn::Running(stop);
                    return Err(ControlError::Busy);
                }
                Turn::Closed => {
                    *turn = Turn::Closed;
                    return Err(ControlError::Closed);
                }
            }
        };
        let control = self.0.clone();
        tokio::spawn(async move {
            let end = tokio::select! {
                _ = stopped => TurnEnd::Interrupted,
                _ = control.play(input.text, &events) => TurnEnd::Completed,
            };
            if let Ok(place) = events.reserve().await {
                // Whoever reads the end may prompt again at once.
                let mut turn = control.turn();
                if matches!(*turn, Turn::Running(_)) {
                    *turn = Turn::Idle(events.clone());
                }
                place.send(Event::TurnEnded(end));
            }
        });
        Ok(())
    }

    async fn steer(&self, _input: UserInput) -> Result<(), ControlError> {
        Err(ControlError::Unsupported)
    }

    async fn interrupt(&self) -> Result<(), ControlError> {
        match &mut *self.0.turn() {
            Turn::Closed => Err(ControlError::Closed),
            Turn::Idle(_) => Err(ControlError::NotRunning),
            Turn::Running(stop) => {
                *stop = None;
                Ok(())
            }
        }
    }

    async fn close(&self) -> Result<(), StillRunning> {
        *self.0.turn() = Turn::Closed;
        Ok(())
    }
}
