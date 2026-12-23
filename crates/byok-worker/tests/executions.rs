//! What the device does when its runtime and its workspaces behave as a script says. `journal.rs`
//! has real processes and kills them.

#![allow(clippy::unwrap_used)]

use async_trait::async_trait;
use byok_device::executions::{
    Declined, Executions, Outbox, Outgoing, Unacknowledged, Work, Workspaces,
};
use byok_kernel::attempt::Report;
use byok_kernel::device::{Decision, Execution, Input, Message, Offer, Runner, decide};
use byok_kernel::{AgentId, AttemptId};
use byok_runtime::testing::ScriptedRuntime;
use byok_runtime::{
    Control, ControlError, Descriptor, Event, Launch, OpenError, Runtime, Session, SessionRef,
    StillRunning,
};
use byok_store::{Entry, Journal, SqliteJournal};
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{Semaphore, mpsc};
use tokio::time::{sleep, timeout};

fn attempt() -> AttemptId {
    AttemptId::new("attempt-1").unwrap()
}

fn offer() -> Offer {
    Offer {
        attempt: attempt(),
        agent: AgentId::new("agent-1").unwrap(),
        seals_input: false,
        seals_output: false,
    }
}

fn descriptor() -> Descriptor {
    Descriptor {
        steer: true,
        ..ScriptedRuntime::plain().descriptor().clone()
    }
}

/// The workspaces, the runtime and its session, and the way to the coordinator.
#[derive(Debug)]
struct Script {
    /// What happened, in order.
    log: Mutex<Vec<String>>,
    /// How many of the next proofs fail.
    unproven: AtomicUsize,
    /// The start fails, and what it started may still run.
    start_unproven: bool,
    /// Each one lets the runtime answer one steer.
    answers: Semaphore,
    events: Mutex<Option<mpsc::Sender<Event>>>,
    outgoing: mpsc::UnboundedSender<Outgoing>,
}

impl Script {
    fn note(&self, line: impl Into<String>) {
        self.log.lock().unwrap().push(line.into());
    }

    fn log(&self) -> Vec<String> {
        self.log.lock().unwrap().clone()
    }

    async fn until(&self, line: &str) {
        let noted = async {
            while !self.log().iter().any(|noted| noted == line) {
                sleep(Duration::from_millis(1)).await;
            }
        };
        let in_time = timeout(Duration::from_secs(60), noted).await;
        assert!(in_time.is_ok(), "no {line:?} in {:?}", self.log());
    }

    fn prove(&self) -> Result<(), StillRunning> {
        let left = self
            .unproven
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |left| {
                left.checked_sub(1)
            });
        if left.is_ok() {
            self.note("unproven");
            return Err(StillRunning("scripted".into()));
        }
        self.note("proven");
        Ok(())
    }
}

/// What the traits of the seams are implemented on.
#[derive(Clone, Debug)]
struct Seams(Arc<Script>, Descriptor);

#[async_trait]
impl Workspaces for Seams {
    async fn admit(&self, _offer: &Offer, prompt: &str) -> Result<Work, Declined> {
        Ok(Work {
            runtime: Arc::new(self.clone()),
            launch: Launch {
                cwd: PathBuf::new(),
                scratch: PathBuf::new(),
                state: PathBuf::new(),
                env: [].into(),
                executable: None,
                model: None,
                provider: None,
                resume: None,
                provider_key: None,
                mcp_servers: Vec::new(),
                tool_gate: None,
            },
            prompt: prompt.into(),
            host_approves: false,
        })
    }

    async fn end_orphans(&self) -> Result<(), StillRunning> {
        self.0.prove()
    }

    async fn release(&self, _offer: &Offer) {
        self.0.note("released");
    }
}

#[async_trait]
impl Runtime for Seams {
    fn descriptor(&self) -> &Descriptor {
        &self.1
    }

    async fn start(&self, _launch: Launch) -> Result<Session, OpenError> {
        if self.0.start_unproven {
            self.0.note("not started");
            return Err(StillRunning("scripted".into()).into());
        }
        let (sender, events) = mpsc::channel(1);
        *self.0.events.lock().unwrap() = Some(sender);
        Ok(Session {
            control: Arc::new(self.clone()),
            events,
        })
    }
}

#[async_trait]
impl Control for Seams {
    fn session_ref(&self) -> SessionRef {
        SessionRef("scripted".into())
    }

    async fn prompt(&self, _text: String) -> Result<(), ControlError> {
        Ok(())
    }

    async fn steer(&self, text: String) -> Result<(), ControlError> {
        self.0.note(format!("steer {text}"));
        let answer = self.0.answers.acquire().await;
        answer.map_err(|_| ControlError::Closed)?.forget();
        Ok(())
    }

    async fn interrupt(&self) -> Result<(), ControlError> {
        Ok(())
    }

    async fn close(&self) -> Result<(), StillRunning> {
        self.0.answers.close();
        self.0.prove()
    }
}

impl Outbox for Seams {
    fn encode(&self, execution: &Execution, result: &str) -> String {
        format!("{:?} {result:?}", execution.report().unwrap())
    }

    fn send(&self, _attempt: &AttemptId, outgoing: Outgoing) {
        if let Outgoing::Execution {
            message: Message::Settle { report, .. },
            ..
        } = &outgoing
        {
            self.0.note(match report {
                Report::Cancelled => "cancelled",
                Report::Interrupted => "interrupted",
                Report::Failed { .. } => "failed",
                Report::Completed { .. } => "completed",
                Report::Declined { .. } => "declined",
            });
        }
        self.0.outgoing.send(outgoing).unwrap();
    }
}

struct Device {
    script: Arc<Script>,
    executions: Executions,
    outgoing: mpsc::UnboundedReceiver<Outgoing>,
    _directory: tempfile::TempDir,
}

impl Device {
    /// Opens a device whose earlier start has stored `state`.
    async fn open(state: Option<Execution>, unproven: usize, start_unproven: bool) -> Self {
        let directory = tempfile::tempdir().unwrap();
        let journal = SqliteJournal::open(&directory.path().join("journal")).unwrap();
        if let Some(execution) = state {
            let entry = Entry {
                execution,
                offer: String::new(),
                report: None,
            };
            journal.commit(&entry).await.unwrap();
        }
        let (sender, outgoing) = mpsc::unbounded_channel();
        let script = Arc::new(Script {
            log: Mutex::default(),
            unproven: unproven.into(),
            start_unproven,
            answers: Semaphore::new(0),
            events: Mutex::default(),
            outgoing: sender,
        });
        let seams = Arc::new(Seams(script.clone(), descriptor()));
        let executions = Executions::open(Arc::new(journal), seams.clone(), seams).await;
        Self {
            script,
            executions: executions.unwrap(),
            outgoing,
            _directory: directory,
        }
    }

    /// Takes the offer, and has its claim accepted.
    async fn claim(&mut self) {
        let offered = self.executions.offer(offer(), "work".into()).await;
        offered.unwrap();
        let claim = self.next().await;
        assert!(matches!(claim, Message::Claim { .. }));
        self.executions.claim_accepted(&attempt());
    }

    async fn run(&mut self) {
        self.claim().await;
        assert_eq!(self.next().await, Message::Start);
    }

    async fn next(&mut self) -> Message {
        match self.outgoing.recv().await.unwrap() {
            Outgoing::Execution { message, .. } => message,
            outgoing @ (Outgoing::AskHost { .. }
            | Outgoing::TellHost { .. }
            | Outgoing::RefuseSteer) => panic!("{outgoing:?}"),
        }
    }
}

/// The state of an execution whose worker runs.
fn running() -> Execution {
    let runner = Runner {
        executor: descriptor().id,
        steer: true,
    };
    let inputs = [
        Input::Offer(offer()),
        Input::Admitted(runner),
        Input::ClaimAccepted,
        Input::WorkerStarted,
    ];
    let state = inputs.into_iter().fold(None, |state, input| {
        let Decision::Commit { next, .. } = decide(state.as_ref(), input) else {
            panic!("nothing changed")
        };
        Some(next)
    });
    state.unwrap()
}

// --- Steers -------------------------------------------------------------------------------------

#[tokio::test(start_paused = true)]
async fn steers_reach_the_runtime_one_by_one_in_order_and_hold_up_no_cancellation() {
    let mut device = Device::open(None, 0, false).await;
    device.run().await;
    let (executions, script, attempt) = (&device.executions, &device.script, attempt());
    let steer = |text: &str| executions.steer(&attempt, false, text.into());
    let script_goes_on = async {
        script.until("steer 1").await;
        // Long enough for the others, if they did not wait.
        sleep(Duration::from_secs(1)).await;
        assert_eq!(script.log(), ["steer 1"]);
        script.answers.add_permits(2);
        script.until("steer 3").await;
        executions.cancel(&attempt).await
    };
    let (first, second, third, cancelled) =
        tokio::join!(steer("1"), steer("2"), steer("3"), script_goes_on);
    assert_eq!((first, second, cancelled), (Ok(()), Ok(()), Ok(())));
    assert_eq!(third, Err(Unacknowledged));
    script.until("released").await;
    let steered = ["steer 1", "steer 2", "steer 3"];
    assert_eq!(script.log()[..3], steered);
}

// --- Without a proof ----------------------------------------------------------------------------

#[tokio::test(start_paused = true)]
async fn a_worker_that_does_not_close_keeps_its_workspace() {
    let mut device = Device::open(None, 3, false).await;
    device.run().await;
    device.executions.cancel(&attempt()).await.unwrap();
    device.script.until("released").await;
    let unproven = ["unproven"; 3];
    let ended = ["proven", "cancelled", "released"];
    assert_eq!(device.script.log(), [unproven, ended].concat());
}

#[tokio::test(start_paused = true)]
async fn an_orphan_that_does_not_end_keeps_its_workspace() {
    let device = Device::open(Some(running()), 3, false).await;
    device.script.until("released").await;
    // An interruption does not say that the work has stopped.
    let unproven = ["interrupted", "unproven", "unproven", "unproven"];
    let ended = ["proven", "released"];
    assert_eq!(device.script.log(), [&unproven[..], &ended[..]].concat());
}

#[tokio::test(start_paused = true)]
async fn a_start_that_may_have_left_something_behind_keeps_its_workspace() {
    let mut device = Device::open(None, 0, true).await;
    let mut trouble = device.executions.trouble();
    device.claim().await;
    for _ in 0..3 {
        trouble.changed().await.unwrap();
        let trouble = trouble.borrow_and_update().clone();
        assert_eq!(trouble, StillRunning("scripted".into()).to_string());
    }
    assert_eq!(device.script.log(), ["not started", "failed"]);
}
