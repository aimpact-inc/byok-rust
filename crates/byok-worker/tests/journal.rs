//! A device with its journal, real workers and a coordinator with a store of its own.
//!
//! The coordinator lives in the process of the device, but its state does not: like a real one, it
//! sends a message again until the device has acknowledged it.

#![allow(clippy::unwrap_used)]

#[path = "../../byok-kernel/tests/coordinator/mod.rs"]
mod coordinator;
mod stage;

use async_trait::async_trait;
use byok_device::executions::{
    self, Declined, Executions, Outbox, Outgoing, Turn, Unsealable, Work, Workspaces,
};
use byok_device::home::{DeviceRoot, HomeError};
use byok_device::worker::{WorkerRuntime, Workers};
use byok_device::workspaces::{Admission, AgentWorkspaces, Place};
use byok_kernel::attempt::{self, Closing, Refusal, Settlement};
use byok_kernel::device::{Execution, Message, Offer, Open, Phase, Report, Verdict};
use byok_kernel::{AgentId, ApprovalId, AttemptId, Digest, InstallationId, MessageId, TenantId};
use byok_runtime::{Descriptor, Found, Launch, OpenError, Runtime, Session, SessionRef, ToolCall};
use byok_store::{
    AttemptStore, Entry, ExecuteError, Journal, Mail, SqliteJournal, SqliteStore, StoreError,
    execute, offer,
};
use stage::{LONG, STAGE, Stage, note, notes};
use std::fs;
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant, SystemTime};
use tokio::sync::{Mutex, mpsc};
use tokio::time::sleep;

const PROMPT: &str = "SCRIPTED_PROMPT";
/// Where the device stops for its killer: one of [`STEPS`], or the number of a write, and `before`
/// or `after`. With [`REFUSED`] it does not stop, and every write fails once.
const POINT: &str = "SCRIPTED_POINT";
/// What a start has done before it recovers the executions.
const STEPS: [&str; 3] = ["locked", "nobody left", "journal read"];
const REFUSED: &str = "refused";

fn attempt() -> AttemptId {
    AttemptId::new("attempt-1").unwrap()
}

fn agent() -> AgentId {
    AgentId::new("agent-1").unwrap()
}

fn installation() -> InstallationId {
    InstallationId::new("installation-1").unwrap()
}

fn tenant() -> TenantId {
    TenantId::new("tenant-1").unwrap()
}

fn journal(stage: &Stage) -> SqliteJournal {
    SqliteJournal::open(&stage.path("journal")).unwrap()
}

/// Everything that the executions of the device reach. Each call checks that the state which
/// causes it is already in the file, and reads it over a connection of its own.
struct World {
    stage: Stage,
    journal: SqliteJournal,
    workers: Workers,
    outgoing: mpsc::UnboundedSender<Outgoing>,
    questions: mpsc::UnboundedSender<(ApprovalId, ToolCall)>,
}

impl World {
    async fn stored(&self) -> Entry {
        self.journal.load(&attempt()).await.unwrap().unwrap()
    }
}

#[async_trait]
impl Admission for World {
    async fn admit(&self, offer: &Offer, prompt: &str, place: &Place) -> Result<Work, Declined> {
        let stored = self.stored().await;
        assert_eq!(stored.execution.offer(), offer);
        assert_eq!(stored.execution.phase(), &Phase::Received);
        let launch = place.launch(self.stage.env());
        let mut runtimes = self.workers.runtimes(launch.env.clone()).await.unwrap();
        Ok(Work {
            images: None,
            runtime: Arc::new(Counted {
                runtime: runtimes.remove(0),
                stage: Stage(self.stage.0.clone()),
                journal: self.journal.clone(),
            }),
            launch,
            prompt: prompt.into(),
            host_approves: prompt == "tool",
            own_rules: false,
            time_limit: None,
            result: None,
            tools: None,
            message: None,
            memory: None,
            prepared_pin: None,
        })
    }
}

/// The real workspaces. A release comes only after the end of the worker.
struct Checked {
    world: Arc<World>,
    workspaces: AgentWorkspaces,
}

#[async_trait]
impl Workspaces for Checked {
    async fn admit(&self, offer: &Offer, prompt: &str) -> Result<Work, Declined> {
        self.workspaces.admit(offer, prompt).await
    }

    async fn release(&self, offer: &Offer) {
        let stored = self.world.stored().await.execution;
        let stopped = match stored.phase() {
            Phase::Ending(ending) => ending.open() == Open::Answer,
            Phase::Ended { .. } => true,
            Phase::Received
            | Phase::Claiming { .. }
            | Phase::Starting { .. }
            | Phase::Running { .. } => false,
        };
        assert!(stopped, "{stored:?}");
        let stage = &self.world.stage;
        if stage.is_up("agent") {
            stage.assert_gone();
        }
        self.workspaces.release(offer).await;
        note(stage, "released", "");
    }

    fn expect_release(&self, attempt: &AttemptId, soon: bool) {
        self.workspaces.expect_release(attempt, soon);
    }
}

impl Outbox for World {
    /// Different at every call, so that only stored bytes can be equal.
    fn encode(
        &self,
        execution: &Execution,
        _offer: &str,
        turn: Option<&Turn>,
        _no_turn: Option<&executions::NoTurn>,
        _cancel_reason: Option<&str>,
    ) -> Result<String, Unsealable> {
        let text = turn.map_or("", |turn| &turn.text);
        let now = SystemTime::UNIX_EPOCH.elapsed().unwrap().as_nanos();
        Ok(format!("{now} {:?} {text:?}", execution.report().unwrap()))
    }

    fn encode_closed(&self, _execution: &Execution, _offer: &str) -> String {
        unreachable!("no execution here is sealed")
    }

    fn ask(
        &self,
        _attempt: &AttemptId,
        _offer: &str,
        approval: ApprovalId,
        call: ToolCall,
    ) -> Result<(), Unsealable> {
        self.questions.send((approval, call)).unwrap();
        Ok(())
    }

    fn encode_message(
        &self,
        _attempt: &AttemptId,
        _offer: &str,
        _session: &SessionRef,
        _message: &MessageId,
        _body: &str,
    ) -> Option<String> {
        unreachable!("no offer here asks for a message")
    }

    fn send(&self, _attempt: &AttemptId, outgoing: Outgoing) {
        self.outgoing.send(outgoing).unwrap();
    }
}

/// Writes down every start of a session.
struct Counted {
    runtime: WorkerRuntime,
    stage: Stage,
    journal: SqliteJournal,
}

#[async_trait]
impl Runtime for Counted {
    fn descriptor(&self) -> &Descriptor {
        self.runtime.descriptor()
    }

    async fn probe(&self, launch: Launch) -> Result<Found, OpenError> {
        self.runtime.probe(launch).await
    }

    async fn start(&self, launch: Launch) -> Result<Session, OpenError> {
        let stored = self.journal.load(&attempt()).await.unwrap().unwrap();
        let phase = stored.execution.phase();
        assert!(matches!(phase, Phase::Starting { .. }), "{phase:?}");
        note(&self.stage, "starts", "");
        self.runtime.start(launch).await
    }
}

/// A device and its coordinator, until the execution has ended and nothing is left to do.
struct Device {
    world: Arc<World>,
    executions: Executions,
    outgoing: mpsc::UnboundedReceiver<Outgoing>,
    questions: mpsc::UnboundedReceiver<(ApprovalId, ToolCall)>,
    store: SqliteStore,
    writing: Arc<Mutex<()>>,
}

impl Device {
    async fn open(stage: &Stage, stop: &Stop) -> Self {
        let root = DeviceRoot::open(&stage.path("root")).unwrap();
        stop.at("locked", None).await;
        let homes = root.recover().await;
        stop.at("nobody left", None).await;
        let (sender, outgoing) = mpsc::unbounded_channel();
        let (asker, questions) = mpsc::unbounded_channel();
        let program = env!("CARGO_BIN_EXE_byok-worker-scripted");
        let world = Arc::new(World {
            stage: Stage(stage.0.clone()),
            journal: journal(stage),
            workers: homes.workers(program.into()),
            outgoing: sender,
            questions: asker,
        });
        let workspaces = AgentWorkspaces::new(&homes, world.clone());
        let stopping = Stopping {
            journal: journal(stage),
            stop: stop.clone(),
            writes: AtomicUsize::new(0),
        };
        let checked = Checked {
            world: world.clone(),
            workspaces,
        };
        let opened = Executions::open(homes, Arc::new(stopping), Arc::new(checked), world.clone());
        Self {
            world,
            executions: opened.await.unwrap(),
            outgoing,
            questions,
            store: SqliteStore::open(&stage.path("store")).unwrap(),
            writing: stop.writing.clone(),
        }
    }

    async fn play(mut self, prompt: &str) {
        let before = self.world.journal.load(&attempt()).await.unwrap();
        // Then the last device had it, and its locks died with it.
        let nothing_held = before.is_some_and(|entry| entry.execution.has_ended());
        self.submit(prompt).await;
        loop {
            tokio::select! {
                Some(outgoing) = self.outgoing.recv() => self.receive(outgoing, prompt).await,
                Some((approval, call)) = self.questions.recv() => self.asked(approval, call).await,
                () = sleep(Duration::from_millis(10)) => {
                    let ended = matches!(
                        self.world.stored().await.execution.phase(),
                        Phase::Ended { .. }
                    );
                    let released = !notes(&self.world.stage, "released").is_empty();
                    if ended && (released || nothing_held) {
                        // The last write may stand at its point, and then the device stays.
                        drop(self.writing.lock().await);
                        return;
                    }
                }
            }
        }
    }

    async fn submit(&self, prompt: &str) {
        let offered = offer(&self.store, &tenant(), attempt(), installation(), agent()).await;
        offered.unwrap();
        self.deliver(prompt).await;
    }

    /// Gives the device every message that it has not acknowledged.
    async fn deliver(&self, prompt: &str) {
        let stage = &self.world.stage;
        let after = notes(stage, "acknowledged").len() as u64;
        let mail = self
            .store
            .deliveries(&tenant(), &installation(), after, 9)
            .await;
        for delivery in mail.unwrap() {
            let Mail::Attempt(message) = delivery.mail else {
                unreachable!()
            };
            match message {
                attempt::Message::Offer { attempt, agent } => {
                    let offer = Offer {
                        attempt,
                        agent,
                        seals_input: false,
                        seals_output: false,
                    };
                    let offered = self.executions.offer(offer, prompt.into()).await;
                    offered.unwrap();
                    self.world.stored().await;
                }
                attempt::Message::Cancel { attempt, .. } => {
                    self.executions.cancel(&attempt, None).await.unwrap();
                    assert!(self.world.stored().await.report.is_some());
                }
            }
            note(stage, "acknowledged", "");
        }
    }

    async fn asked(&self, approval: ApprovalId, call: ToolCall) {
        let execution = self.world.stored().await.execution;
        assert!(
            execution.report().is_some()
                || matches!(execution.phase(), Phase::Running { approvals, .. } if approvals.contains(&approval))
        );
        assert_eq!(call.name, "write");
        let reason = "not today".into();
        let verdict = Verdict::Deny { reason };
        let attempt = attempt();
        let decided = self.executions.host_decided(&attempt, approval, verdict);
        decided.await.unwrap();
    }

    async fn receive(&self, outgoing: Outgoing, prompt: &str) {
        let stored = self.world.stored().await;
        let phase = stored.execution.phase();
        let ended = stored.execution.report().is_some();
        match outgoing {
            Outgoing::Event(_) => {}
            Outgoing::Execution { message, bytes, .. } => {
                match &message {
                    Message::Claim { .. } => assert_ne!(phase, &Phase::Received),
                    Message::Start => assert!(ended || matches!(phase, Phase::Running { .. })),
                    Message::Settle { .. } => {
                        assert_eq!(bytes, stored.report);
                        note(&self.world.stage, "reports", &bytes.unwrap());
                    }
                    Message::Say(_) => panic!("no agent said anything"),
                }
                let command = coordinator::command(message.clone(), installation()).unwrap();
                let answer = execute(&self.store, &tenant(), &attempt(), command).await;
                assert!(matches!(
                    answer,
                    Ok(_) | Err(ExecuteError::Refused(Refusal::AlreadySettled))
                ));
                match message {
                    Message::Claim { .. } => match answer {
                        Ok(_) => self.executions.claim_accepted(&attempt()),
                        Err(error) => self.executions.claim_refused(&attempt(), error.to_string()),
                    },
                    Message::Start if prompt == "endless" => {
                        let reason = "the user".into();
                        let cancel = attempt::Command::Cancel { reason };
                        let cancelled = execute(&self.store, &tenant(), &attempt(), cancel).await;
                        cancelled.unwrap();
                        self.deliver(prompt).await;
                    }
                    Message::Start | Message::Say(_) => {}
                    Message::Settle { .. } => self.executions.report_answered(&attempt()),
                }
            }
            Outgoing::TellHost { .. } | Outgoing::RefuseSteer { .. } => panic!("{outgoing:?}"),
        }
    }
}

// --- Kills --------------------------------------------------------------------------------------

/// Stops for ever at one point. Nothing that depends on it can follow then.
#[derive(Clone)]
struct Stop {
    stage: PathBuf,
    point: Option<String>,
    /// Held from the start of a write until it is past its point.
    writing: Arc<Mutex<()>>,
}

impl Stop {
    async fn at(&self, point: &str, writing: Option<&Execution>) {
        if self.point.as_deref() == Some(point) {
            let state = serde_json::to_string(&writing).unwrap();
            fs::write(self.stage.join("next"), state).unwrap();
            fs::rename(self.stage.join("next"), self.stage.join("stopped")).unwrap();
            std::future::pending::<()>().await;
        }
    }
}

struct Stopping {
    journal: SqliteJournal,
    stop: Stop,
    writes: AtomicUsize,
}

#[async_trait]
impl Journal for Stopping {
    async fn executions(&self) -> Result<Vec<Execution>, StoreError> {
        let read = self.journal.executions().await;
        self.stop.at("journal read", None).await;
        read
    }

    async fn load(&self, attempt: &AttemptId) -> Result<Option<Entry>, StoreError> {
        self.journal.load(attempt).await
    }

    async fn commit(&self, entry: &Entry) -> Result<(), StoreError> {
        let write = self.writes.fetch_add(1, Ordering::Relaxed) + 1;
        let _writing = self.stop.writing.lock().await;
        let writing = Some(&entry.execution);
        self.stop.at(&format!("{write} before"), writing).await;
        self.journal.commit(entry).await?;
        self.stop.at(&format!("{write} after"), writing).await;
        Ok(())
    }

    async fn remove(&self, attempts: &[AttemptId]) -> Result<(), StoreError> {
        self.journal.remove(attempts).await
    }

    async fn session_tools(&self, session: &str) -> Result<Option<Digest>, StoreError> {
        self.journal.session_tools(session).await
    }

    async fn keep_session_tools(&self, session: &str, tools: &Digest) -> Result<(), StoreError> {
        self.journal.keep_session_tools(session, tools).await
    }

    async fn preparations(
        &self,
    ) -> Result<Vec<byok_kernel::preparation::PreparationRecord>, StoreError> {
        self.journal.preparations().await
    }

    async fn load_preparation(
        &self,
        request_id: &str,
    ) -> Result<Option<byok_store::PreparationEntry>, StoreError> {
        self.journal.load_preparation(request_id).await
    }

    async fn load_preparation_by_reference(
        &self,
        reference: &str,
    ) -> Result<Option<byok_store::PreparationEntry>, StoreError> {
        self.journal.load_preparation_by_reference(reference).await
    }

    async fn commit_preparation(
        &self,
        entry: &byok_store::PreparationEntry,
    ) -> Result<(), StoreError> {
        self.journal.commit_preparation(entry).await
    }

    async fn remove_preparations(&self, request_ids: &[String]) -> Result<(), StoreError> {
        self.journal.remove_preparations(request_ids).await
    }

    async fn commit_with_preparation(
        &self,
        execution: &Entry,
        preparation: &byok_store::PreparationEntry,
    ) -> Result<(), StoreError> {
        self.journal
            .commit_with_preparation(execution, preparation)
            .await
    }
}

/// Not a test. This is where the started device enters the executable.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn device() {
    let (Some(directory), Ok(prompt)) = (std::env::var_os(STAGE), std::env::var(PROMPT)) else {
        return;
    };
    // A failed check in any task has to end the process.
    std::panic::set_hook(Box::new(|panic| {
        eprintln!("the device: {panic}");
        std::process::exit(101);
    }));
    let stage = Stage(directory.into());
    let stop = Stop {
        stage: stage.0.clone(),
        point: std::env::var(POINT).ok(),
        writing: Arc::default(),
    };
    let device = Device::open(&stage, &stop).await;
    if stop.point.as_deref() == Some(REFUSED) {
        play_refused(&stage, device, &prompt).await;
    } else {
        device.play(&prompt).await;
    }
}

/// Runs a device until it stops at the point, and kills it there, after its worker if there is one.
/// Returns the state that it was writing, if any, or `None` when it finished without coming to the
/// point.
fn run(stage: &Stage, prompt: &str, point: Option<&str>) -> Option<Option<Execution>> {
    let mut command = Command::new(std::env::current_exe().unwrap());
    command
        .args(["device", "--exact", "--nocapture"])
        .env(STAGE, &stage.0)
        .env(PROMPT, prompt)
        .stdin(Stdio::null())
        .stdout(Stdio::null());
    if let Some(point) = point {
        command.env(POINT, point);
    }
    let mut device = command.spawn().unwrap();
    let stopped = stage.path("stopped");
    let deadline = Instant::now() + LONG;
    while !stopped.exists() && device.try_wait().unwrap().is_none() {
        if Instant::now() > deadline {
            device.kill().unwrap();
            device.wait().unwrap();
            panic!("{prompt}, {point:?}: the device did not finish within {LONG:?}");
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    if stopped.exists() {
        let second = DeviceRoot::open(&stage.path("root"));
        assert!(matches!(second, Err(HomeError::Busy)), "{second:?}");
        let lives = stage.is_up("worker") && !stage.is_dead("worker");
        // It may just have ended by itself.
        if lives && !stage::try_kill(&stage.pid("worker")) {
            stage.until("the worker has ended", || stage.is_dead("worker"));
        }
    }
    // Nothing happens to one that has exited.
    let _ = device.kill();
    let status = device.wait().unwrap();
    let Ok(state) = fs::read_to_string(&stopped) else {
        assert!(status.success(), "{prompt}, {point:?}: {status}");
        return None;
    };
    fs::remove_file(stopped).unwrap();
    Some(serde_json::from_str(&state).unwrap())
}

/// Kills a device at every write, before and after it, and lets the next one finish. `first` is
/// where an earlier device was killed already.
async fn kill_everywhere(prompt: &str, first: Option<&str>) {
    for write in 1.. {
        for moment in ["before", "after"] {
            let directory = tempfile::tempdir().unwrap();
            let stage = Stage(stage::real(directory.path()));
            if let Some(first) = first {
                run(&stage, prompt, Some(first)).unwrap();
            }
            let point = format!("{write} {moment}");
            let Some(writing) = run(&stage, prompt, Some(&point)) else {
                assert!(write > 1 && moment == "before");
                return;
            };
            let killed = journal(&stage).load(&attempt()).await.unwrap();
            let state = killed.as_ref().map(|entry| &entry.execution);
            assert_eq!(state == writing.as_ref(), moment == "after", "{point}");
            assert_eq!(run(&stage, prompt, None), None);

            let ended = journal(&stage).load(&attempt()).await.unwrap().unwrap();
            let report = ended.execution.report().unwrap();
            eprintln!("{prompt}, {first:?}, {point}: {state:?} -> {report:?}");
            check(&stage, prompt, killed.as_ref(), &ended).await;
        }
    }
}

async fn check(stage: &Stage, prompt: &str, killed: Option<&Entry>, ended: &Entry) {
    let report = ended.execution.report().unwrap();
    let starts = notes(stage, "starts").len();
    match killed.map(|entry| entry.execution.phase()) {
        // Nothing had started, so the work is done now.
        None | Some(Phase::Received) => {
            assert_eq!(starts, 1);
            assert_eq!(*report == Report::Cancelled, prompt == "endless");
        }
        Some(Phase::Claiming { .. }) => {
            assert_eq!((starts, report), (0, &Report::Interrupted));
        }
        Some(Phase::Starting { .. } | Phase::Running { .. }) => {
            assert!(starts <= 1);
            assert_eq!(report, &Report::Interrupted);
        }
        // A stored end stays as it is, to the byte.
        Some(Phase::Ending(_) | Phase::Ended { .. }) => {
            let killed = killed.unwrap();
            assert!(starts <= 1);
            assert!(killed.report.is_some());
            assert_eq!(killed.report, ended.report);
            assert_eq!(killed.execution.report(), Some(report));
        }
    }
    if let Report::Completed = report {
        let bytes = ended.report.as_ref().unwrap();
        assert!(bytes.ends_with(r#" "not today""#), "{bytes}");
    }
    let left = fs::read_dir(stage.path("root").join("tmp"));
    let left = left.map_or(0, |left| left.count());
    // Windows can keep the files of a dead process for a moment.
    assert!(left == 0 || cfg!(windows), "{left} temporary directories");

    let reports = notes(stage, "reports");
    assert!(!reports.is_empty());
    assert!(
        reports
            .iter()
            .all(|sent| Some(sent) == ended.report.as_ref()),
        "{reports:?} but {:?}",
        ended.report
    );
    let store = SqliteStore::open(&stage.path("store")).unwrap();
    let attempt = store.load(&tenant(), &attempt()).await.unwrap().unwrap();
    let attempt::Phase::Settled { settlement } = attempt.value.phase() else {
        panic!("{attempt:?}")
    };
    let expected = coordinator::report(report.clone());
    match settlement {
        Settlement::Installation { report: got, .. } => assert_eq!(*got, expected),
        Settlement::Host { closed_by, .. } => {
            assert_eq!(closed_by, &Closing::Report(expected))
        }
        Settlement::Retired { .. } => panic!("{settlement:?}"),
    }
}

#[tokio::test]
async fn a_device_that_is_killed_at_any_write_of_a_task_repeats_no_work_and_loses_no_end() {
    kill_everywhere("tool", None).await;
}

#[tokio::test]
async fn a_device_that_is_killed_at_any_write_of_a_cancelled_task_repeats_no_work() {
    kill_everywhere("endless", None).await;
}

#[tokio::test]
async fn a_device_that_is_killed_again_at_any_write_of_its_recovery_loses_no_end() {
    kill_everywhere("endless", Some("4 after")).await;
}

#[tokio::test]
async fn a_device_that_is_killed_again_at_any_step_of_its_start_loses_no_end() {
    for step in STEPS {
        let directory = tempfile::tempdir().unwrap();
        let stage = Stage(stage::real(directory.path()));
        run(&stage, "endless", Some("4 after")).unwrap();
        let killed = journal(&stage).load(&attempt()).await.unwrap();
        assert_eq!(run(&stage, "endless", Some(step)), Some(None));
        // Windows ends it together with the first device.
        let alive = step == "locked" && !cfg!(windows);
        assert!(alive || stage.is_dead("agent"), "{step}");
        assert_eq!(run(&stage, "endless", None), None);
        let ended = journal(&stage).load(&attempt()).await.unwrap().unwrap();
        check(&stage, "endless", killed.as_ref(), &ended).await;
    }
}

// --- Failures -----------------------------------------------------------------------------------

/// Another connection makes every write fail once.
async fn play_refused(stage: &Stage, device: Device, prompt: &str) {
    let other = rusqlite::Connection::open(stage.path("journal")).unwrap();
    other
        .execute_batch(
            "CREATE TABLE allowed (writes INTEGER);
             INSERT INTO allowed VALUES (0);
             CREATE TRIGGER refuse BEFORE INSERT ON executions
             WHEN (SELECT writes FROM allowed) = 0 BEGIN SELECT RAISE(ABORT, 'no'); END;
             CREATE TRIGGER inserted AFTER INSERT ON executions
             BEGIN UPDATE allowed SET writes = 0; END;
             CREATE TRIGGER updated AFTER UPDATE ON executions
             BEGIN UPDATE allowed SET writes = 0; END;",
        )
        .unwrap();
    let mut trouble = device.executions.trouble();
    let playing = device.play(prompt);
    tokio::pin!(playing);
    loop {
        tokio::select! {
            () = &mut playing => return,
            changed = trouble.changed() => {
                changed.unwrap();
                assert_eq!(*trouble.borrow_and_update(), "no");
                note(stage, "refused", "");
                let allowed = other.execute("UPDATE allowed SET writes = 1", []);
                allowed.unwrap();
            }
        }
    }
}

/// [`World`] checks at every effect that its write is in the file.
#[tokio::test]
async fn nothing_happens_before_a_write_that_failed_has_succeeded() {
    let directory = tempfile::tempdir().unwrap();
    let stage = Stage(stage::real(directory.path()));
    assert_eq!(run(&stage, "tool", Some(REFUSED)), None);
    let ended = journal(&stage).load(&attempt()).await.unwrap().unwrap();
    check(&stage, "tool", None, &ended).await;
    // Offer, admission, claim, start, request, decision, completion, its answer, the stop.
    assert!(notes(&stage, "refused").len() >= 9);
}
