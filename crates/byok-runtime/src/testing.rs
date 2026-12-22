//! Conformance checks for a driver, and a scripted runtime that needs no agent.

use crate::{
    Control, ControlError, Descriptor, Event, Launch, OpenError, Runtime, Session, SessionRef,
    StillRunning, TurnEnd, open,
};
use async_trait::async_trait;
use byok_kernel::Executor;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;
use tokio::sync::mpsc;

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

/// Echoes a prompt. The prompt `endless` runs until it is interrupted.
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
        })
    }
}

#[derive(Debug)]
enum Turn {
    Idle(mpsc::Sender<Event>),
    Running(mpsc::Sender<Event>),
    Closed,
}

#[derive(Debug)]
struct ScriptedControl {
    turn: Mutex<Turn>,
}

impl ScriptedControl {
    fn turn(&self) -> std::sync::MutexGuard<'_, Turn> {
        self.turn.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[async_trait]
impl Runtime for ScriptedRuntime {
    fn descriptor(&self) -> &Descriptor {
        &self.descriptor
    }

    async fn start(&self, _launch: Launch) -> Result<Session, OpenError> {
        let (sender, events) = mpsc::channel(16);
        let control = Arc::new(ScriptedControl {
            turn: Mutex::new(Turn::Idle(sender)),
        });
        Ok(Session { control, events })
    }
}

#[async_trait]
impl Control for ScriptedControl {
    fn session_ref(&self) -> SessionRef {
        SessionRef("scripted".into())
    }

    async fn prompt(&self, text: String) -> Result<(), ControlError> {
        let events = {
            let mut turn = self.turn();
            match &*turn {
                Turn::Closed => return Err(ControlError::Closed),
                Turn::Running(_) => return Err(ControlError::Busy),
                Turn::Idle(events) => {
                    let events = events.clone();
                    if text == "endless" {
                        *turn = Turn::Running(events);
                        return Ok(());
                    }
                    events
                }
            }
        };
        for event in [
            Event::Text { delta: text },
            Event::TurnEnded(TurnEnd::Completed),
        ] {
            events.send(event).await.map_err(|_| ControlError::Closed)?;
        }
        Ok(())
    }

    async fn steer(&self, _text: String) -> Result<(), ControlError> {
        Err(ControlError::Unsupported)
    }

    async fn interrupt(&self) -> Result<(), ControlError> {
        let events = {
            let mut turn = self.turn();
            match &*turn {
                Turn::Closed => return Err(ControlError::Closed),
                Turn::Idle(_) => return Err(ControlError::NotRunning),
                Turn::Running(events) => {
                    let events = events.clone();
                    *turn = Turn::Idle(events.clone());
                    events
                }
            }
        };
        events
            .send(Event::TurnEnded(TurnEnd::Interrupted))
            .await
            .map_err(|_| ControlError::Closed)
    }

    async fn close(&self) -> Result<(), StillRunning> {
        *self.turn() = Turn::Closed;
        Ok(())
    }
}
