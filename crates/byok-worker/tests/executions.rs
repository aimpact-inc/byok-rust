//! What the device does when its runtime and its workspaces behave as a script says. `journal.rs`
//! has real processes and kills them.

#![allow(clippy::unwrap_used)]

mod stage;

use async_trait::async_trait;
use byok_device::executions::{
    Declined, Executions, Outbox, Outgoing, REPORT_UNSEALABLE, Steer, Turn, Unacknowledged,
    Unsealable, Usage, Work, Workspaces,
};
use byok_device::home::DeviceRoot;
use byok_device::restart::{RestartNeeded, Stuck};
use byok_kernel::attempt::Report;
use byok_kernel::device::{
    Decision, Execution, Input, Message, NotSteered, Offer, OpenFault, Runner, decide,
};
use byok_kernel::{AgentId, AttemptId};
use byok_runtime::testing::ScriptedRuntime;
use byok_runtime::{
    Control, ControlError, Descriptor, Event, Evidence, FailureClass, Found, Launch, OpenError,
    Runtime, Session, SessionRef, StillRunning, TurnEnd,
};
use byok_store::{Entry, Journal, SqliteJournal};
use std::fmt;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};
use std::time::Duration;
use tokio::sync::{Semaphore, mpsc, watch};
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

fn steer(text: &str) -> Steer {
    Steer {
        message: format!("message {text}"),
        sealed: false,
        text: text.into(),
    }
}

/// Polls once, and says whether the call has returned.
fn poll<T>(call: &mut Pin<Box<impl Future<Output = T> + ?Sized>>) -> bool {
    let mut context = Context::from_waker(Waker::noop());
    matches!(call.as_mut().poll(&mut context), Poll::Ready(_))
}

/// What does not go well.
#[derive(Debug, Default)]
struct Plan {
    /// How many of the first proofs fail.
    unproven: usize,
    /// The start fails, and what it started may still run.
    start_unproven: bool,
    /// The answer to every steer.
    refusal: Option<ControlError>,
    /// Admission finds that the sealed input does not open.
    unopenable: Option<OpenFault>,
    /// Why each report that has to be sealed is not, the first one first.
    unsealable: Vec<Unsealable>,
    /// The session opens only when its execution has its report.
    slow_start: bool,
    /// The call that panics.
    panic: Option<&'static str>,
}

type Call = Pin<Box<dyn Future<Output = Result<(), Unacknowledged>> + Send>>;

/// The workspaces, the runtime and its session, and the way to the coordinator.
struct Script {
    /// What happened, in order.
    log: Mutex<Vec<String>>,
    plan: Plan,
    proofs: AtomicUsize,
    /// Each one lets the runtime open one session.
    opens: Semaphore,
    /// Each one lets the runtime answer one steer.
    answers: Semaphore,
    events: Mutex<Option<mpsc::Sender<Event>>>,
    /// Must not return before the next message to the coordinator has been sent.
    unacknowledged: Mutex<Option<Call>>,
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

    fn count(&self, line: &str) -> usize {
        self.log().iter().filter(|noted| *noted == line).count()
    }

    fn enter(&self, call: &str) {
        assert_ne!(self.plan.panic, Some(call), "scripted");
    }

    async fn event(&self, event: Event) {
        let events = self.events.lock().unwrap().clone().unwrap();
        events.send(event).await.unwrap();
    }

    fn prove(&self) -> Result<(), StillRunning> {
        if self.proofs.fetch_add(1, Ordering::Relaxed) < self.plan.unproven {
            self.note("unproven");
            return Err(StillRunning("scripted".into()));
        }
        self.note("proven");
        Ok(())
    }
}

/// What the traits of the seams are implemented on.
#[derive(Clone)]
struct Seams(Arc<Script>, Descriptor);

impl fmt::Debug for Seams {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Seams")
    }
}

#[async_trait]
impl Workspaces for Seams {
    async fn admit(&self, _offer: &Offer, prompt: &str) -> Result<Work, Declined> {
        self.0.enter("admit");
        if let Some(fault) = self.0.plan.unopenable {
            return Err(Declined::Unopenable(fault));
        }
        Ok(Work {
            runtime: Arc::new(self.clone()),
            launch: Launch {
                cwd: PathBuf::new(),
                scratch: PathBuf::new(),
                state: PathBuf::new(),
                env: [].into(),
                executable: None,
                model: None,
                effort: None,
                instructions: None,
                provider: None,
                subscription: false,
                resume: None,
                provider_key: None,
                mcp_servers: Vec::new(),
                tool_gate: None,
                file_scope: None,
            },
            prompt: prompt.into(),
            host_approves: false,
        })
    }

    async fn release(&self, _offer: &Offer) {
        self.0.note("released");
    }

    fn expect_release(&self, _attempt: &AttemptId, _soon: bool) {}
}

#[async_trait]
impl Runtime for Seams {
    fn descriptor(&self) -> &Descriptor {
        &self.1
    }

    async fn probe(&self, _launch: Launch) -> Result<Found, OpenError> {
        unreachable!("the offer is admitted")
    }

    async fn start(&self, _launch: Launch) -> Result<Session, OpenError> {
        self.0.enter("start");
        if self.0.plan.start_unproven {
            self.0.note("not started");
            return Err(StillRunning("scripted".into()).into());
        }
        if self.0.plan.slow_start {
            self.0.opens.acquire().await.unwrap().forget();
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
        self.0.enter("prompt");
        Ok(())
    }

    async fn steer(&self, text: String) -> Result<(), ControlError> {
        self.0.enter("steer");
        self.0.note(format!("steer {text}"));
        if let Some(refusal) = &self.0.plan.refusal {
            return Err(refusal.clone());
        }
        let answer = self.0.answers.acquire().await;
        answer.map_err(|_| ControlError::Closed)?.forget();
        Ok(())
    }

    async fn interrupt(&self) -> Result<(), ControlError> {
        Ok(())
    }

    async fn close(&self) -> Result<(), StillRunning> {
        self.0.enter("close");
        self.0.answers.close();
        self.0.events.lock().unwrap().take();
        self.0.prove()
    }
}

impl Outbox for Seams {
    fn encode(&self, execution: &Execution, offer: &str, turn: Option<&Turn>) -> String {
        self.0.enter("encode");
        if !execution.offer().seals_output {
            return format!("{turn:?}");
        }
        assert_eq!(turn, None, "nothing of the agent beside a closed code");
        format!("{offer}: {:?}", execution.report().unwrap())
    }

    fn seal(
        &self,
        execution: &Execution,
        offer: &str,
        turn: Option<&Turn>,
    ) -> Result<String, Unsealable> {
        assert!(turn.is_some());
        let tries = self.0.count("seal");
        self.0.note("seal");
        match self.0.plan.unsealable.get(tries) {
            Some(why) => Err(*why),
            None => Ok(format!("{offer}: {:?}", execution.report().unwrap())),
        }
    }

    fn send(&self, _attempt: &AttemptId, outgoing: Outgoing) {
        if let Some(call) = &mut *self.0.unacknowledged.lock().unwrap() {
            assert!(!poll(call), "acknowledged before {outgoing:?}");
        }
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
    restart: watch::Receiver<Vec<RestartNeeded>>,
    _directory: tempfile::TempDir,
}

impl Device {
    /// Opens a device whose earlier start has stored `state`.
    async fn open(state: Option<Execution>, plan: Plan) -> Self {
        let directory = tempfile::tempdir().unwrap();
        let root = stage::real(directory.path());
        let homes = DeviceRoot::open(&root).unwrap().recover().await;
        let restart = homes.restart_needed();
        let journal = SqliteJournal::open(&root.join("journal")).unwrap();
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
            plan,
            proofs: AtomicUsize::new(0),
            opens: Semaphore::new(0),
            answers: Semaphore::new(0),
            events: Mutex::default(),
            unacknowledged: Mutex::default(),
            outgoing: sender,
        });
        let seams = Arc::new(Seams(script.clone(), descriptor()));
        let executions = Executions::open(homes, Arc::new(journal), seams.clone(), seams).await;
        Self {
            script,
            executions: executions.unwrap(),
            outgoing,
            restart,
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

    async fn sent(&mut self) -> Outgoing {
        let sent = timeout(Duration::from_secs(60), self.outgoing.recv()).await;
        let sent = sent.unwrap_or_else(|_| panic!("nothing was sent: {:?}", self.script.log()));
        sent.unwrap()
    }

    async fn next(&mut self) -> Message {
        self.next_with_report().await.0
    }

    async fn next_with_report(&mut self) -> (Message, Option<String>) {
        match self.sent().await {
            Outgoing::Execution { message, report } => (message, report),
            outgoing @ (Outgoing::AskHost { .. }
            | Outgoing::TellHost { .. }
            | Outgoing::RefuseSteer { .. }) => panic!("{outgoing:?}"),
        }
    }

    async fn refused_steer(&mut self) -> (String, NotSteered) {
        match self.sent().await {
            Outgoing::RefuseSteer { message, cause } => (message, cause),
            outgoing @ (Outgoing::Execution { .. }
            | Outgoing::AskHost { .. }
            | Outgoing::TellHost { .. }) => panic!("{outgoing:?}"),
        }
    }

    /// Lets the agent speak and finish.
    async fn complete(&self) {
        for (delta, input_tokens) in [("all ", 3), ("done", 4)] {
            let delta = delta.into();
            self.script.event(Event::Text { delta }).await;
            let usage = Event::Usage {
                input_tokens: Some(input_tokens),
                output_tokens: Some(1),
                cache_read_tokens: Some(2),
                // Only the second request says it.
                cache_write_tokens: (input_tokens == 4).then_some(1),
            };
            self.script.event(usage).await;
        }
        let end = Event::TurnEnded(TurnEnd::Completed);
        self.script.event(end).await;
    }
}

/// Why the one execution stays as it is.
async fn stuck(restart: &mut watch::Receiver<Vec<RestartNeeded>>) -> Stuck {
    let needed = timeout(
        Duration::from_secs(60),
        restart.wait_for(|needed| !needed.is_empty()),
    );
    let needed = needed.await.expect("no restart is needed").unwrap();
    let [RestartNeeded::ExecutionStuck { attempt, why }] = &needed[..] else {
        panic!("{needed:?}")
    };
    assert_eq!(attempt, &self::attempt());
    why.clone()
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

// --- Messages of the coordinator ----------------------------------------------------------------

#[tokio::test(start_paused = true)]
async fn steers_reach_the_runtime_one_by_one_in_order_and_hold_up_no_cancellation() {
    let mut device = Device::open(None, Plan::default()).await;
    device.run().await;
    let (executions, script, attempt) = (&device.executions, &device.script, attempt());
    let script_goes_on = async {
        script.until("steer 1").await;
        // Long enough for the others, if they did not wait.
        sleep(Duration::from_secs(1)).await;
        assert_eq!(script.log(), ["steer 1"]);
        script.answers.add_permits(2);
        script.until("steer 3").await;
        executions.cancel(&attempt).await
    };
    let answers = tokio::join!(
        executions.steer(&attempt, steer("1")),
        executions.steer(&attempt, steer("2")),
        executions.steer(&attempt, steer("3")),
        script_goes_on
    );
    assert_eq!(answers, (Ok(()), Ok(()), Ok(()), Ok(())));
    script.until("released").await;
    assert_eq!(script.log()[..3], ["steer 1", "steer 2", "steer 3"]);
    let refused = ("message 3".into(), NotSteered::NotActive);
    assert_eq!(device.refused_steer().await, refused);
}

#[tokio::test(start_paused = true)]
async fn a_message_takes_effect_with_its_first_poll() {
    let mut device = Device::open(None, Plan::default()).await;
    let executions = device.executions.clone();
    let attempt = attempt();
    assert!(!poll(&mut Box::pin(
        executions.offer(offer(), String::new())
    )));
    assert!(matches!(device.next().await, Message::Claim { .. }));
    executions.claim_accepted(&attempt);
    assert_eq!(device.next().await, Message::Start);
    device.script.answers.add_permits(1);
    assert!(!poll(&mut Box::pin(executions.steer(&attempt, steer("1")))));
    device.script.until("steer 1").await;
    assert!(!poll(&mut Box::pin(executions.cancel(&attempt))));
    device.script.until("released").await;
}

#[tokio::test(start_paused = true)]
async fn a_refused_steer_is_named_and_then_acknowledged_while_the_task_goes_on() {
    for (refusal, cause) in [
        (ControlError::Unsupported, NotSteered::Unsupported),
        (ControlError::NotRunning, NotSteered::NotActive),
        (ControlError::TooLong, NotSteered::TooLong),
    ] {
        let refusal = Some(refusal);
        let plan = Plan {
            refusal,
            ..Plan::default()
        };
        let mut device = Device::open(None, plan).await;
        // The rules refuse the first one, and the runtime refuses the second.
        for (text, cause) in [("1", NotSteered::NotActive), ("2", cause)] {
            let executions = device.executions.clone();
            let call = async move { executions.steer(&attempt(), steer(text)).await };
            let mut call: Call = Box::pin(call);
            assert!(!poll(&mut call));
            *device.script.unacknowledged.lock().unwrap() = Some(call);
            let refused = (format!("message {text}"), cause);
            assert_eq!(device.refused_steer().await, refused);
            let call = device.script.unacknowledged.lock().unwrap().take().unwrap();
            assert_eq!(call.await, Ok(()));
            if text == "1" {
                device.run().await;
            }
        }
        device.complete().await;
        device.script.until("released").await;
        assert_eq!(device.script.log()[1], "completed");
    }
}

/// The start has not seen the cancellation. Its session is closed, and the agent never begins.
#[tokio::test(start_paused = true)]
async fn a_session_that_opens_after_a_cancellation_gets_no_prompt() {
    let plan = Plan {
        slow_start: true,
        panic: Some("prompt"),
        ..Plan::default()
    };
    let mut device = Device::open(None, plan).await;
    device.claim().await;
    device.executions.cancel(&attempt()).await.unwrap();
    device.script.opens.add_permits(1);
    device.script.until("released").await;
    assert_eq!(device.script.log(), ["proven", "cancelled", "released"]);
    assert!(device.restart.borrow().is_empty());
}

// --- Reports ------------------------------------------------------------------------------------

#[tokio::test(start_paused = true)]
async fn a_report_holds_the_session_and_what_its_turn_used() {
    let turn = |text: &str, usage, failure| {
        let session = SessionRef("scripted".into());
        let text = text.into();
        let turn = Turn {
            session,
            text,
            usage,
            failure,
        };
        Some(format!("{:?}", Some(turn)))
    };
    let mut device = Device::open(None, Plan::default()).await;
    device.run().await;
    device.complete().await;
    let usage = Usage {
        input_tokens: Some(7),
        output_tokens: Some(2),
        cache_read_tokens: Some(4),
        cache_write_tokens: None,
    };
    let (_, report) = device.next_with_report().await;
    assert_eq!(report, turn("all done", Some(usage), None));

    let mut device = Device::open(None, Plan::default()).await;
    device.run().await;
    let quota = || FailureClass::Quota {
        resets_at: Some("at noon".into()),
    };
    let end = Event::TurnEnded(TurnEnd::Failed {
        message: "no more".into(),
        evidence: Evidence::Structured,
        class: quota(),
    });
    device.script.event(end).await;
    assert_eq!(
        device.next_with_report().await.1,
        turn("", None, Some(quota()))
    );

    // A turn that is cut off, and an execution without a session.
    let mut device = Device::open(None, Plan::default()).await;
    device.run().await;
    device.executions.cancel(&attempt()).await.unwrap();
    assert_eq!(device.next_with_report().await.1, turn("", None, None));
    let mut device = Device::open(Some(running()), Plan::default()).await;
    assert_eq!(device.next_with_report().await.1, Some("None".into()));
}

/// TypeScript settles with the same codes, see `sealed-payload-daemon.test.ts:671` and `:717`.
#[tokio::test(start_paused = true)]
async fn a_report_that_cannot_be_sealed_gives_way_to_one_that_says_nothing() {
    use Unsealable::{Key, Report as TooLong};
    for (unsealable, reason, is_sealed) in [
        (vec![TooLong], REPORT_UNSEALABLE, true),
        (vec![Key], "sealed_key_unavailable", false),
        (vec![TooLong, Key], "sealed_key_unavailable", false),
    ] {
        let plan = Plan {
            unsealable,
            ..Plan::default()
        };
        let mut device = Device::open(None, plan).await;
        let offer = Offer {
            seals_output: true,
            ..offer()
        };
        let offered = device.executions.offer(offer, "terms".into()).await;
        offered.unwrap();
        device.next().await;
        device.executions.claim_accepted(&attempt());
        device.next().await;
        device.complete().await;
        let (settle, bytes) = device.next_with_report().await;
        let expected = Report::Failed {
            reason: reason.into(),
            retryable: false,
        };
        assert_eq!(bytes, Some(format!("terms: {expected:?}")));
        let Message::Settle { report, sealed, .. } = settle else {
            panic!("{settle:?}")
        };
        assert_eq!((report, sealed), (expected, is_sealed));
        device.script.until("released").await;
    }
}

#[tokio::test(start_paused = true)]
async fn an_offer_that_does_not_open_is_declined_with_a_code() {
    // The Host hears of it also when the offer seals nothing.
    for seals_input in [true, false] {
        let plan = Plan {
            unopenable: Some(OpenFault::PolicyMismatch),
            ..Plan::default()
        };
        let mut device = Device::open(None, plan).await;
        let offer = Offer {
            seals_input,
            ..offer()
        };
        let offered = device.executions.offer(offer, String::new()).await;
        offered.unwrap();
        let declined = Message::Settle {
            executor: None,
            report: Report::Declined {
                reason: "sealing_policy_mismatch".into(),
                retryable: false,
            },
            sealed: false,
        };
        assert_eq!(device.next().await, declined);
    }
}

#[tokio::test(start_paused = true)]
async fn a_report_that_came_too_early_goes_out_again_beside_the_one_stop_of_its_worker() {
    let plan = Plan {
        unproven: usize::MAX,
        ..Plan::default()
    };
    let mut device = Device::open(None, plan).await;
    device.run().await;
    device.complete().await;
    let (settle, report) = device.next_with_report().await;
    device.executions.report_too_early(&attempt());
    assert!(matches!(device.next().await, Message::Claim { .. }));
    assert_eq!(device.next().await, Message::Start);
    assert_eq!(device.next_with_report().await, (settle, report));

    let before = device.script.count("unproven");
    sleep(Duration::from_secs(10)).await;
    let tries = device.script.count("unproven") - before;
    assert!((19..=21).contains(&tries), "{tries} tries in ten seconds");
}

// --- Without a proof ----------------------------------------------------------------------------

#[tokio::test(start_paused = true)]
async fn a_worker_that_does_not_close_keeps_its_workspace() {
    let plan = Plan {
        unproven: 3,
        ..Plan::default()
    };
    let mut device = Device::open(None, plan).await;
    device.run().await;
    device.executions.cancel(&attempt()).await.unwrap();
    device.script.until("released").await;
    let unproven = ["unproven"; 3];
    let ended = ["proven", "cancelled", "released"];
    assert_eq!(device.script.log(), [unproven, ended].concat());
}

#[tokio::test(start_paused = true)]
async fn a_start_that_may_have_left_something_behind_keeps_its_workspace() {
    let plan = Plan {
        start_unproven: true,
        ..Plan::default()
    };
    let mut device = Device::open(None, plan).await;
    device.claim().await;
    let why = stuck(&mut device.restart).await;
    assert_eq!(why, Stuck::StartNotProven(StillRunning("scripted".into())));
    sleep(Duration::from_secs(10)).await;
    assert_eq!(device.script.log(), ["not started", "failed"]);
}

#[tokio::test(start_paused = true)]
async fn a_panic_is_reported_and_releases_nothing() {
    for call in ["admit", "start", "encode", "close", "steer"] {
        let plan = Plan {
            panic: Some(call),
            ..Plan::default()
        };
        let mut device = Device::open(None, plan).await;
        let offered = device.executions.offer(offer(), String::new()).await;
        offered.unwrap();
        if call != "admit" {
            assert!(matches!(device.next().await, Message::Claim { .. }));
            device.executions.claim_accepted(&attempt());
        }
        if call == "steer" {
            assert_eq!(device.next().await, Message::Start);
            let steered = device.executions.steer(&attempt(), steer("1")).await;
            assert_eq!(steered, Err(Unacknowledged));
        }
        if matches!(call, "encode" | "close") {
            assert_eq!(device.next().await, Message::Start);
            let cancelled = device.executions.cancel(&attempt()).await;
            assert_eq!(cancelled.is_ok(), call == "close");
        }
        let why = stuck(&mut device.restart).await;
        assert_eq!(why, Stuck::Panicked, "{call}");
        if call == "start" {
            device.executions.cancel(&attempt()).await.unwrap();
        }
        sleep(Duration::from_secs(10)).await;
        assert_eq!(device.script.log(), Vec::<String>::new(), "{call}");
    }
}
