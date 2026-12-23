//! A device with its journal, real workers and a coordinator with a store of its own.
//!
//! The coordinator lives in the process of the device, but its state does not: like a real one, it
//! sends a message again until the device has acknowledged it.

#![allow(clippy::unwrap_used)]

mod stage;

use async_trait::async_trait;
use byok_device::executions::{
    Declined, Executions, Outbox, Outgoing, Unacknowledged, Work, Workspaces,
};
use byok_device::worker::Workers;
use byok_kernel::attempt::{self, Refusal, Report, Settlement};
use byok_kernel::device::{Execution, Message, Offer, Open, Phase, Verdict};
use byok_kernel::{AgentId, AttemptId, InstallationId, TenantId};
use byok_platform::process_tree::ProcessTrees;
use byok_runtime::testing::ScriptedRuntime;
use byok_runtime::{Descriptor, Launch, OpenError, Runtime, Session, StillRunning};
use byok_store::{
    AttemptStore, Entry, ExecuteError, Journal, SqliteJournal, SqliteStore, StoreError, execute,
    offer,
};
use stage::{LONG, STAGE, Stage};
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant, SystemTime};
use tokio::sync::mpsc;
use tokio::task::spawn_blocking;
use tokio::time::sleep;

const PROMPT: &str = "SCRIPTED_PROMPT";
/// Where the device stops for its killer: the number of a write, and `before` or `after`. With
/// [`REFUSED`] it does not stop, and every write fails once.
const POINT: &str = "SCRIPTED_POINT";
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

/// Adds a line that survives a kill.
fn note(stage: &Stage, file: &str, line: &str) {
    let path = stage.path(file);
    let mut file = OpenOptions::new().create(true).append(true).open(path);
    writeln!(file.as_mut().unwrap(), "{line}").unwrap();
}

fn notes(stage: &Stage, file: &str) -> Vec<String> {
    let notes = fs::read_to_string(stage.path(file)).unwrap_or_default();
    notes.lines().map(Into::into).collect()
}

fn journal(stage: &Stage) -> SqliteJournal {
    SqliteJournal::open(&stage.path("journal")).unwrap()
}

/// Everything that the executions of the device reach. Each call checks that the state which
/// causes it is already in the file, and reads it over a connection of its own.
struct World {
    stage: Stage,
    journal: SqliteJournal,
    /// Instead of the worker program.
    runtime: Option<Descriptor>,
    outgoing: mpsc::UnboundedSender<Outgoing>,
}

impl World {
    async fn stored(&self) -> Entry {
        self.journal.load(&attempt()).await.unwrap().unwrap()
    }
}

#[async_trait]
impl Workspaces for World {
    async fn admit(&self, offer: &Offer, prompt: &str) -> Result<Work, Declined> {
        let stored = self.stored().await;
        assert_eq!(stored.execution.offer(), offer);
        assert_eq!(stored.execution.phase(), &Phase::Received);
        let launch = self.stage.launch();
        let runtime: Box<dyn Runtime> = if let Some(descriptor) = &self.runtime {
            Box::new(ScriptedRuntime::new(descriptor.clone()))
        } else {
            let program = env!("CARGO_BIN_EXE_byok-worker-scripted");
            let workers = Workers::open(program.into(), &self.stage.path("records")).unwrap();
            let mut runtimes = workers.runtimes(launch.env.clone()).await.unwrap();
            Box::new(runtimes.remove(0))
        };
        Ok(Work {
            runtime: Arc::new(Counted {
                runtime,
                stage: Stage(self.stage.0.clone()),
                journal: self.journal.clone(),
            }),
            launch,
            prompt: prompt.into(),
            host_approves: prompt == "tool",
        })
    }

    async fn end_orphans(&self) -> Result<(), StillRunning> {
        let trees = ProcessTrees::open(&self.stage.path("records")).unwrap();
        let ended = spawn_blocking(move || trees.end_orphans(LONG)).await;
        ended.unwrap().map_err(|e| StillRunning(e.to_string()))
    }

    async fn release(&self, _offer: &Offer) {
        let stored = self.stored().await.execution;
        let stopped = match stored.phase() {
            Phase::Ending(ending) => ending.open() == Open::Answer,
            Phase::Ended { .. } => true,
            Phase::Received
            | Phase::Claiming { .. }
            | Phase::Starting { .. }
            | Phase::Running { .. } => false,
        };
        assert!(stopped, "{stored:?}");
        if self.stage.is_up("agent") {
            self.stage.assert_gone();
        }
        note(&self.stage, "released", "");
    }
}

impl Outbox for World {
    /// Different at every call, so that only stored bytes can be equal.
    fn encode(&self, execution: &Execution, result: &str) -> String {
        let now = SystemTime::UNIX_EPOCH.elapsed().unwrap().as_nanos();
        format!("{now} {:?} {result:?}", execution.report().unwrap())
    }

    fn send(&self, _attempt: &AttemptId, outgoing: Outgoing) {
        self.outgoing.send(outgoing).unwrap();
    }
}

/// Writes down every start of a session.
struct Counted {
    runtime: Box<dyn Runtime>,
    stage: Stage,
    journal: SqliteJournal,
}

#[async_trait]
impl Runtime for Counted {
    fn descriptor(&self) -> &Descriptor {
        self.runtime.descriptor()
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
    store: SqliteStore,
}

impl Device {
    async fn open(stage: &Stage, journal: Arc<dyn Journal>, runtime: Option<Descriptor>) -> Self {
        let (sender, outgoing) = mpsc::unbounded_channel();
        let world = Arc::new(World {
            stage: Stage(stage.0.clone()),
            journal: self::journal(stage),
            runtime,
            outgoing: sender,
        });
        let opened = Executions::open(journal, world.clone(), world.clone()).await;
        Self {
            world,
            executions: opened.unwrap(),
            outgoing,
            store: SqliteStore::open(&stage.path("store")).unwrap(),
        }
    }

    async fn play(mut self, prompt: &str) {
        self.submit(prompt).await;
        loop {
            tokio::select! {
                Some(outgoing) = self.outgoing.recv() => self.receive(outgoing, prompt).await,
                () = sleep(Duration::from_millis(10)) => {
                    let ended = matches!(
                        self.world.stored().await.execution.phase(),
                        Phase::Ended { .. }
                    );
                    if ended && !notes(&self.world.stage, "released").is_empty() {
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
            match delivery.message {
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
                    self.executions.cancel(&attempt).await.unwrap();
                    assert!(self.world.stored().await.report.is_some());
                }
            }
            note(stage, "acknowledged", "");
        }
    }

    async fn receive(&self, outgoing: Outgoing, prompt: &str) {
        let stored = self.world.stored().await;
        let phase = stored.execution.phase();
        let ended = stored.execution.report().is_some();
        match outgoing {
            Outgoing::Execution { message, report } => {
                match &message {
                    Message::Claim { .. } => assert_ne!(phase, &Phase::Received),
                    Message::Start => assert!(ended || matches!(phase, Phase::Running { .. })),
                    Message::Settle { .. } => {
                        assert_eq!(report, stored.report);
                        note(&self.world.stage, "reports", &report.unwrap());
                    }
                }
                let command = message.clone().command(installation());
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
                    Message::Start => {}
                    Message::Settle { .. } => self.executions.report_answered(&attempt()),
                }
            }
            Outgoing::AskHost { approval, call, .. } => {
                assert!(
                    ended
                        || matches!(phase, Phase::Running { approvals, .. } if approvals.contains(&approval))
                );
                assert_eq!(call.name, "write");
                let reason = "not today".into();
                let verdict = Verdict::Deny { reason };
                let decided = self
                    .executions
                    .host_decided(&attempt(), approval, verdict)
                    .await;
                decided.unwrap();
            }
            Outgoing::TellHost { .. } | Outgoing::RefuseSteer => panic!("{outgoing:?}"),
        }
    }
}

// --- Kills --------------------------------------------------------------------------------------

/// Stops for ever before or after one write. Nothing that depends on the write can follow then.
struct Stopping {
    journal: SqliteJournal,
    stage: Stage,
    point: Option<String>,
    writes: AtomicUsize,
}

impl Stopping {
    async fn at(&self, write: usize, moment: &str, entry: &Entry) {
        if self.point == Some(format!("{write} {moment}")) {
            let state = serde_json::to_string(&entry.execution).unwrap();
            fs::write(self.stage.path("next"), state).unwrap();
            fs::rename(self.stage.path("next"), self.stage.path("stopped")).unwrap();
            std::future::pending::<()>().await;
        }
    }
}

#[async_trait]
impl Journal for Stopping {
    async fn executions(&self) -> Result<Vec<Execution>, StoreError> {
        self.journal.executions().await
    }

    async fn load(&self, attempt: &AttemptId) -> Result<Option<Entry>, StoreError> {
        self.journal.load(attempt).await
    }

    async fn commit(&self, entry: &Entry) -> Result<(), StoreError> {
        let write = self.writes.fetch_add(1, Ordering::Relaxed) + 1;
        self.at(write, "before", entry).await;
        self.journal.commit(entry).await?;
        self.at(write, "after", entry).await;
        Ok(())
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
    let journal = Arc::new(Stopping {
        journal: journal(&stage),
        stage: Stage(stage.0.clone()),
        point: std::env::var(POINT).ok(),
        writes: AtomicUsize::new(0),
    });
    let refused = journal.point.as_deref() == Some(REFUSED);
    let device = Device::open(&stage, journal, None).await;
    if refused {
        play_refused(&stage, device, &prompt).await;
    } else {
        device.play(&prompt).await;
    }
}

/// Runs a device until it stops at the point, and kills it there. Returns the state that it was
/// writing, or `None` when it finished without coming to the point.
fn run(stage: &Stage, prompt: &str, point: Option<&str>) -> Option<Execution> {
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
            let stage = Stage(directory.path().to_owned());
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
            assert_eq!(state == Some(&writing), moment == "after", "{point}");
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
    if let Report::Completed { .. } = report {
        let bytes = ended.report.as_ref().unwrap();
        assert!(bytes.ends_with(r#" "not today""#), "{bytes}");
    }

    let reports = notes(stage, "reports");
    assert!(!reports.is_empty());
    assert!(
        reports
            .iter()
            .all(|sent| Some(sent) == ended.report.as_ref())
    );
    let store = SqliteStore::open(&stage.path("store")).unwrap();
    let attempt = store.load(&tenant(), &attempt()).await.unwrap().unwrap();
    let attempt::Phase::Settled { settlement } = attempt.value.phase() else {
        panic!("{attempt:?}")
    };
    match settlement {
        Settlement::Installation { report: got, .. } => assert_eq!(got, report),
        Settlement::Host { late_report, .. } => assert_eq!(late_report.as_ref(), Some(report)),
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
    let stage = Stage(directory.path().to_owned());
    assert_eq!(run(&stage, "tool", Some(REFUSED)), None);
    let ended = journal(&stage).load(&attempt()).await.unwrap().unwrap();
    check(&stage, "tool", None, &ended).await;
    // Offer, admission, claim, start, request, decision, completion, its answer, the stop.
    assert!(notes(&stage, "refused").len() >= 9);
}

#[tokio::test]
async fn a_steer_that_the_runtime_does_not_take_is_not_acknowledged() {
    let directory = tempfile::tempdir().unwrap();
    let stage = Stage(directory.path().to_owned());
    // It says that it can steer, and then refuses.
    let runtime = Descriptor {
        steer: true,
        ..stage::descriptor()
    };
    let journal = Arc::new(journal(&stage));
    let mut device = Device::open(&stage, journal, Some(runtime)).await;
    device.submit("endless").await;
    loop {
        match device.outgoing.recv().await.unwrap() {
            Outgoing::Execution {
                message: Message::Start,
                ..
            } => break,
            outgoing @ (Outgoing::Execution { .. }
            | Outgoing::AskHost { .. }
            | Outgoing::TellHost { .. }
            | Outgoing::RefuseSteer) => device.receive(outgoing, "endless").await,
        }
    }
    let steered = device
        .executions
        .steer(&attempt(), false, "left".into())
        .await;
    assert_eq!(steered, Err(Unacknowledged));
}
