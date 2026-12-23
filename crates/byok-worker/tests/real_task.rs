//! One task through every part: a Host with its store, a device with its journal and its mailbox,
//! the worker program and an agent. The Host and the device talk in envelopes of wire v9, without
//! HTTP.
//!
//! A device that is killed is a process of its own, with the same Host in it. The state of the Host is
//! in a file.
//!
//! With the real Codex, whose absolute path is `BYOK_TEST_CODEX`:
//!
//! ```text
//! cargo test --package byok-worker --test real_task -- --ignored --test-threads=1
//! ```

#![allow(clippy::unwrap_used, clippy::wildcard_enum_match_arm)]

#[path = "stage/real.rs"]
mod real;
#[path = "../../byok-store/tests/contract/register.rs"]
mod register;
mod stage;

use async_trait::async_trait;
use byok_device::executions::{
    Declined, Executions, Outbox, Outgoing, Turn, Unacknowledged, Unsealable, Work,
};
use byok_device::home::DeviceRoot;
use byok_device::mailbox::{Answer, Connection, Incoming, Lost, Post, Receiver, Transport};
use byok_device::worker::Workers;
use byok_device::workspaces::{Admission, AgentWorkspaces, Place};
use byok_host::runs::Runs;
use byok_kernel::attempt::{self, Refusal, Report, Settlement};
use byok_kernel::device::{self, Execution, Message, Phase};
use byok_kernel::run::{self, Conclusion, Home, Retry, Submission};
use byok_kernel::{AgentId, AttemptId, Digest, Executor, InstallationId, RunId, TenantId};
use byok_runtime::{Launch, Runtime};
use byok_store::runs::{RunError, RunStore};
use byok_store::{
    Applied, AttemptStore, Entry, Journal, Mailbox, SqliteJournal, SqliteMailbox, SqliteStore,
};
use byok_wire::v9::common::{AgentRef, ClaimedExecutor, HarnessId, Uuid};
use byok_wire::v9::http::{
    Body, EventsPollQuery, EventsPollResponse, MessagesSendRequest, MessagesSendResponse,
};
use byok_wire::v9::lifecycle::{Cancel, Claim, Started};
use byok_wire::v9::offer::{ExecutionTarget, HarnessSelection, Instruction, Offer};
use byok_wire::v9::terminal::{
    AgentEvidence, Complete, Fail, PlainComplete, PlainFail, Recovery, RecoveryKind,
};
use byok_wire::v9::{Count, Envelope, FailureReason, Header, MessageType, Payload};
use real::{CODEX, Rig};
use serde::{Deserialize, Serialize};
use serde_json::json;
use sha2::{Digest as _, Sha256};
use stage::{LONG, PROMPTS, STAGE, Stage, note, notes};
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::time::{Instant, sleep, timeout};

const HOLD: Duration = Duration::from_secs(50);
const AGENT: &str = "agent-1";
/// The device stops for its killer when it has stored the end of a task.
const STOPS: &str = "REAL_TASK_STOPS";

fn tenant() -> TenantId {
    TenantId::new("tenant-1").unwrap()
}

fn installation() -> InstallationId {
    InstallationId::new("installation-1").unwrap()
}

fn run_id(id: &str) -> RunId {
    RunId::new(id).unwrap()
}

fn only_attempt(run: &str) -> AttemptId {
    AttemptId::new(format!("{run}.1")).unwrap()
}

fn frame(id: String, attempt: &AttemptId, seq: Option<u64>, payload: &Payload) -> String {
    let header = Header {
        id,
        ts: "2026-01-01T00:00:00Z".into(),
        task_id: Some(attempt.to_string()),
        session_ref: None,
        seq: seq.map(|seq| seq.try_into().unwrap()),
    };
    Envelope::new(header, payload).unwrap().encode().unwrap()
}

/// The one agent of the test, as the device finds it.
#[derive(Clone, Serialize, Deserialize)]
struct Agent {
    runtime: String,
    worker: PathBuf,
    executable: Option<PathBuf>,
    env: BTreeMap<String, String>,
}

impl Agent {
    fn new(runtime: &str, worker: PathBuf, launch: Launch) -> Self {
        let text = |text: std::ffi::OsString| text.into_string().unwrap();
        let env = launch.env.into_iter();
        Self {
            runtime: runtime.into(),
            worker,
            executable: launch.executable,
            env: env.map(|(name, value)| (text(name), text(value))).collect(),
        }
    }
}

// --- The Host -----------------------------------------------------------------------------------

struct Host {
    store: SqliteStore,
    runs: Runs,
    /// The payloads of the results, by their digests.
    results: Mutex<BTreeMap<Digest, String>>,
    /// Every report, as it came.
    reports: Mutex<Vec<String>>,
}

impl Host {
    fn open(stage: &Stage) -> Self {
        let store = SqliteStore::open(&stage.path("store")).unwrap();
        Self {
            runs: Runs::new(Arc::new(store.clone())),
            store,
            results: Mutex::default(),
            reports: Mutex::default(),
        }
    }

    async fn submit(&self, run: &str, runtime: &str, prompt: &str) {
        register::register(&self.store, &tenant(), &installation()).await;
        let offer = json!({
            "instruction": prompt,
            "agentRef": {"agentId": AGENT, "profileRevision": "7"},
            "session": {"mode": "fresh"},
            "target": {
                "lane": "harness",
                "harnessId": runtime,
                "selection": {"mode": "device-default"},
            },
            "egressPolicy": {
                "policyRevision": "default-v1",
                "activity": {
                    "delivery": "latest-value",
                    "maxCoalesceMs": 250,
                    "maxEventBytes": 262_144,
                },
                "reliable": {
                    "maxPendingEventsPerAgent": 256,
                    "maxPendingBytesPerAgent": 4_194_304,
                    "maxPendingBytesPerTenant": 16_777_216,
                },
                "transfers": {
                    "workspace": "disabled",
                    "transcript": "disabled",
                    "artifact": "disabled",
                },
            },
        });
        let submission = Submission {
            id: run_id(run),
            installation: installation(),
            agent: AgentId::new(AGENT).unwrap(),
            home: Home::Writer,
            wait: 60_000,
            retry: Retry::default(),
        };
        let offer = Payload::decode(MessageType::TaskOffer, &offer.to_string()).unwrap();
        let tenant = tenant();
        let submitted = self.runs.submit(&tenant, submission, offer.encode(), 0);
        submitted.await.unwrap();
    }

    async fn mail(&self, after: u64) -> Vec<(u64, String)> {
        let (tenant, installation) = (tenant(), installation());
        let page = self.store.deliveries(&tenant, &installation, after, 50);
        let mut mail = Vec::new();
        for delivery in page.await.unwrap() {
            let (attempt, payload) = match delivery.message {
                attempt::Message::Offer { attempt, .. } => {
                    let request = self.runs.request(&tenant, &attempt).await;
                    let request = request.unwrap().unwrap();
                    let offer = Payload::decode(MessageType::TaskOffer, &request).unwrap();
                    (attempt, offer)
                }
                attempt::Message::Cancel { attempt, reason } => {
                    let reason = Some(reason);
                    (attempt, Payload::from(Cancel { reason }))
                }
            };
            // The same in every poll.
            let id = format!("00000000-0000-4000-8000-{:012x}", delivery.seq);
            mail.push((
                delivery.seq,
                frame(id, &attempt, Some(delivery.seq), &payload),
            ));
        }
        mail
    }

    async fn receive(&self, text: &str) -> &'static str {
        let envelope = Envelope::decode(text).unwrap();
        let attempt = AttemptId::new(envelope.task_id().unwrap()).unwrap();
        let by = installation();
        let payload = envelope.typed().unwrap();
        if !matches!(payload, Payload::TaskClaim(_) | Payload::TaskStarted(_)) {
            self.reports.lock().unwrap().push(text.into());
        }
        let command = match payload {
            Payload::TaskClaim(claim) => {
                assert_eq!(claim.device_id, by.as_str());
                attempt::Command::Claim {
                    by,
                    executor: Executor::new(claim.executor.id.as_str()).unwrap(),
                }
            }
            Payload::TaskStarted(_) => attempt::Command::Start { by },
            Payload::TaskComplete(complete) => {
                let Complete::Plain(complete) = *complete else {
                    panic!("nothing is sealed")
                };
                let payload = envelope.payload();
                let digest = Sha256::digest(payload);
                let digest: String = digest.iter().map(|byte| format!("{byte:02x}")).collect();
                let result = Digest::new(format!("sha256:{digest}")).unwrap();
                let mut results = self.results.lock().unwrap();
                results.insert(result.clone(), payload.into());
                attempt::Command::Settle {
                    by,
                    executor: Some(Executor::new(complete.executor.id.as_str()).unwrap()),
                    report: Report::Completed { result },
                }
            }
            Payload::TaskFail(fail) => {
                let Fail::Plain(fail) = *fail else {
                    panic!("nothing is sealed")
                };
                let recovery = fail.recovery.as_ref();
                let recovery = recovery.unwrap_or_else(|| panic!("{fail:?}"));
                let offers = self.mail(0).await.into_iter();
                let mut offers = offers.map(|(_, text)| Envelope::decode(&text).unwrap());
                let of_attempt = |offer: &Envelope| offer.task_id() == Some(attempt.as_str());
                let offer = offers.find(of_attempt).unwrap();
                assert_eq!(recovery.offer_id.as_str(), offer.id());
                let Payload::TaskOffer(offer) = offer.typed().unwrap() else {
                    panic!("{offer:?}")
                };
                let agent = Some(offer.terms().agent_ref.clone());
                assert_eq!(fail.evidence.agent_ref, agent);
                let executor = fail.executor.unwrap();
                attempt::Command::Settle {
                    by,
                    executor: Some(Executor::new(executor.id.as_str()).unwrap()),
                    report: Report::Interrupted,
                }
            }
            other => panic!("{other:?}"),
        };
        match self.runs.report(&tenant(), &attempt, command, 0).await {
            Ok(Applied::Committed) => r#""outcome":"accepted""#,
            Ok(Applied::Replayed) => r#""outcome":"duplicate""#,
            Err(RunError::Refused(run::Refusal::Attempt(Refusal::AlreadySettled))) => {
                r#""outcome":"rejected","reason":"state_conflict""#
            }
            Err(error) => panic!("{error}"),
        }
    }

    async fn phase(&self, run: &str) -> run::Phase {
        let run = self.runs.get(&tenant(), &run_id(run)).await;
        run.unwrap().unwrap().phase().clone()
    }

    async fn attempt(&self, run: &str) -> attempt::Phase {
        let attempt = self.store.load(&tenant(), &only_attempt(run)).await;
        attempt.unwrap().unwrap().value.phase().clone()
    }

    async fn has_open_run(&self) -> bool {
        let open = self.store.open_run(&tenant(), &installation()).await;
        open.unwrap().is_some()
    }

    /// The Host has what the agent said.
    async fn assert_completed(&self, run: &str, answer: &str) {
        let phase = self.phase(run).await;
        let run::Phase::Ended {
            conclusion: Conclusion::Completed { result },
        } = &phase
        else {
            panic!("{phase:?}")
        };
        let payload = self.results.lock().unwrap()[result].clone();
        let complete = Payload::decode(MessageType::TaskComplete, &payload).unwrap();
        let Payload::TaskComplete(complete) = complete else {
            unreachable!()
        };
        let Complete::Plain(complete) = *complete else {
            panic!("nothing is sealed")
        };
        assert_eq!(complete.summary, answer);
        assert!(!complete.session_ref.is_empty());
    }
}

#[async_trait]
impl Transport for Host {
    async fn connect(&self, _cursor: Count) -> Result<(), Lost> {
        Ok(())
    }

    async fn events(&self, query: EventsPollQuery) -> Result<EventsPollResponse, Lost> {
        let after = query.after_seq.or(query.cursor);
        let after = after.map_or(0, |after| after.get() as u64);
        let deadline = Instant::now() + HOLD;
        loop {
            let mail = self.mail(after).await;
            if !mail.is_empty() || Instant::now() > deadline {
                let last = mail.last().map_or(after, |(seq, _)| *seq);
                let events: Vec<String> = mail.into_iter().map(|(_, text)| text).collect();
                let page = format!(
                    r#"{{"events":[{}],"cursor":{last},"ingress":{{"activityMaxEvents":50,"activityMaxBytes":65536}}}}"#,
                    events.join(",")
                );
                return Ok(EventsPollResponse::decode(&page).unwrap());
            }
            sleep(Duration::from_millis(20)).await;
        }
    }

    async fn messages(&self, request: &MessagesSendRequest) -> Result<MessagesSendResponse, Lost> {
        let mut outcomes = Vec::new();
        for entry in request.messages() {
            let id = Envelope::decode(entry.text()).unwrap().id().to_owned();
            let outcome = self.receive(entry.text()).await;
            outcomes.push(format!(r#"{{"id":"{id}",{outcome}}}"#));
        }
        let answer = format!(r#"{{"accepted":0,"outcomes":[{}]}}"#, outcomes.join(","));
        Ok(MessagesSendResponse::decode(&answer).unwrap())
    }
}

// --- The device ---------------------------------------------------------------------------------

fn declined(reason: impl ToString) -> Declined {
    Declined::Unable {
        reason: reason.to_string(),
        retryable: false,
    }
}

/// Runs a plain text with one agent. Whoever else comes is declined.
struct OneAgent {
    stage: PathBuf,
    agent: Agent,
    workers: Workers,
    /// Checks that nobody uses the home.
    is_free: fn(&Stage),
}

#[async_trait]
impl Admission for OneAgent {
    async fn admit(
        &self,
        offer: &device::Offer,
        content: &str,
        place: &Place,
    ) -> Result<Work, Declined> {
        let stage = Stage(self.stage.clone());
        (self.is_free)(&stage);
        note(&stage, "admitted", offer.attempt.as_str());
        let (_, offer) = read(content);
        let Offer::Plain(offer) = offer else {
            return Err(declined("the task is sealed"));
        };
        let Some(Instruction::Text(prompt)) = &offer.instruction else {
            return Err(declined("the task has no text"));
        };
        let ExecutionTarget::Harness(target) = &offer.terms.target else {
            return Err(declined("the task names no agent"));
        };
        if target.selection != (HarnessSelection::DeviceDefault {}) {
            return Err(declined("the task names a model"));
        }
        let env = self.agent.env.iter();
        let env = env.map(|(name, value)| (name.into(), value.into()));
        let launch = Launch {
            executable: self.agent.executable.clone(),
            ..place.launch(env.collect())
        };
        let runtimes = self.workers.runtimes(launch.env.clone()).await;
        let mut runtimes = runtimes.map_err(declined)?.into_iter();
        let runtime = runtimes
            .find(|runtime| runtime.descriptor().id.as_str() == target.harness_id.as_str())
            .ok_or_else(|| declined("this device does not have the agent"))?;
        Ok(Work {
            runtime: Arc::new(runtime),
            launch,
            prompt: prompt.clone(),
            host_approves: false,
        })
    }
}

/// The stored content of an offer is its whole envelope: a report names the message and the
/// revision of the agent.
fn read(content: &str) -> (Envelope, Offer) {
    let envelope = Envelope::decode(content).unwrap();
    let Payload::TaskOffer(offer) = envelope.typed().unwrap() else {
        panic!("only an offer is stored")
    };
    (envelope, *offer)
}

struct Sender {
    stage: PathBuf,
    stops: bool,
    /// The envelopes of the offers. A claim names the revision of the agent, also one that is sent
    /// again after a restart.
    offers: Arc<Mutex<BTreeMap<AttemptId, String>>>,
    post: Post,
}

impl Sender {
    fn agent_ref(&self, attempt: &AttemptId) -> AgentRef {
        let (_, offer) = read(&self.offers.lock().unwrap()[attempt]);
        offer.terms().agent_ref.clone()
    }
}

fn claimed(executor: &Executor) -> ClaimedExecutor {
    ClaimedExecutor {
        id: HarnessId::new(executor.as_str()).unwrap(),
    }
}

fn from_device(attempt: &AttemptId, payload: impl Into<Payload>) -> String {
    let id = uuid::Uuid::new_v4().to_string();
    frame(id, attempt, None, &payload.into())
}

impl Outbox for Sender {
    fn encode(
        &self,
        execution: &Execution,
        content: &str,
        turn: Option<&Turn>,
    ) -> Result<String, Unsealable> {
        let attempt = &execution.offer().attempt;
        let Phase::Ending(ending) = execution.phase() else {
            panic!("{execution:?}")
        };
        let (envelope, offer) = read(content);
        let executor = claimed(ending.executor().unwrap());
        let evidence = AgentEvidence {
            agent_ref: Some(offer.terms().agent_ref.clone()),
            home_projection: None,
            memory_change: None,
            resident_memory_over_limit: None,
        };
        Ok(match execution.report().unwrap() {
            Report::Completed { .. } => {
                let turn = turn.unwrap();
                let complete = Complete::Plain(PlainComplete {
                    executor,
                    summary: turn.text.clone(),
                    final_message: None,
                    session_ref: turn.session.0.clone(),
                    artifact_refs: None,
                    document: None,
                    usage: None,
                    prepared_observation: None,
                    evidence,
                });
                from_device(attempt, complete)
            }
            Report::Interrupted => {
                let recovery = Recovery {
                    kind: RecoveryKind::DaemonInterrupted,
                    offer_id: Uuid::new(envelope.id()).unwrap(),
                };
                let fail = Fail::Plain(PlainFail {
                    recovery: Some(recovery),
                    executor: Some(executor),
                    reason: FailureReason::new("the device was interrupted"),
                    retryable: Some(false),
                    failure: None,
                    usage: None,
                    prepared_observation: None,
                    evidence,
                });
                from_device(attempt, fail)
            }
            other => panic!("{other:?}"),
        })
    }

    fn send(&self, attempt: &AttemptId, outgoing: Outgoing) {
        let Outgoing::Execution { message, report } = outgoing else {
            panic!("{outgoing:?}")
        };
        if self.stops && report.is_some() {
            fs::write(self.stage.join("stopped"), "").unwrap();
            loop {
                std::thread::park();
            }
        }
        let message = match message {
            Message::Claim { executor } => from_device(
                attempt,
                Claim {
                    device_id: installation().to_string(),
                    agent_ref: Some(self.agent_ref(attempt)),
                    executor: claimed(&executor),
                    capabilities: None,
                    admission: None,
                },
            ),
            Message::Start => from_device(attempt, Started {}),
            Message::Settle { .. } => report.unwrap(),
        };
        self.post.send(message).unwrap();
    }
}

struct Device {
    executions: Executions,
    offers: Arc<Mutex<BTreeMap<AttemptId, String>>>,
}

#[async_trait]
impl Receiver for Device {
    async fn take(&self, message: Incoming) -> Result<(), Unacknowledged> {
        let Incoming::Message { envelope, payload } = message else {
            panic!("{message:?}")
        };
        let attempt = AttemptId::new(envelope.task_id().unwrap()).unwrap();
        match payload {
            Payload::TaskOffer(offer) => {
                let offer = device::Offer {
                    attempt,
                    agent: AgentId::new(offer.terms().agent_ref.agent_id.as_str()).unwrap(),
                    seals_input: false,
                    seals_output: false,
                };
                let content = envelope.encode().unwrap();
                {
                    let mut offers = self.offers.lock().unwrap();
                    offers.insert(offer.attempt.clone(), content.clone());
                }
                self.executions.offer(offer, content).await
            }
            Payload::TaskCancel(_) => self.executions.cancel(&attempt).await,
            other => panic!("{other:?}"),
        }
    }

    fn answered(&self, message: &Envelope, answer: Answer) {
        let attempt = AttemptId::new(message.task_id().unwrap()).unwrap();
        match (message.message_type(), answer) {
            (MessageType::TaskClaim, Answer::Accepted) => self.executions.claim_accepted(&attempt),
            (MessageType::TaskClaim, Answer::Rejected(reason)) => {
                let reason = format!("{reason:?}");
                self.executions.claim_refused(&attempt, reason);
            }
            (MessageType::TaskStarted, _) => {}
            _ => self.executions.report_answered(&attempt),
        }
    }
}

/// Runs a device until every run of the Host has ended, and nothing is left to do here.
async fn play(stage: &Stage, agent: Agent, host: &Host, is_free: fn(&Stage), stops: bool) {
    let root = DeviceRoot::open(&stage.path("root")).unwrap();
    let homes = root.recover().await;
    let mailbox = SqliteMailbox::open(&stage.path("mailbox")).unwrap();
    let journal = journal(stage);
    let (post, connection) = Connection::open(Arc::new(mailbox.clone())).await.unwrap();
    let admission = Arc::new(OneAgent {
        stage: stage.0.clone(),
        workers: homes.workers(agent.worker.clone()),
        agent,
        is_free,
    });
    let workspaces = Arc::new(AgentWorkspaces::new(&homes, admission));
    let mut offers = BTreeMap::new();
    for execution in journal.executions().await.unwrap() {
        let attempt = execution.offer().attempt.clone();
        let entry = journal.load(&attempt).await.unwrap().unwrap();
        offers.insert(attempt, entry.offer);
    }
    let offers = Arc::new(Mutex::new(offers));
    let sender = Arc::new(Sender {
        stage: stage.0.clone(),
        stops,
        offers: offers.clone(),
        post,
    });
    let executions = Executions::open(homes, Arc::new(journal.clone()), workspaces, sender).await;
    let device = Arc::new(Device {
        executions: executions.unwrap(),
        offers,
    });
    let finished = async {
        loop {
            sleep(Duration::from_millis(50)).await;
            let executions = journal.executions().await.unwrap();
            let ended = |execution: &Execution| matches!(execution.phase(), Phase::Ended { .. });
            let waiting = mailbox.waiting(&BTreeSet::new(), 9, 9999).await.unwrap();
            if !host.has_open_run().await && executions.iter().all(ended) && waiting.is_empty() {
                return;
            }
        }
    };
    let playing = async {
        tokio::select! {
            halt = connection.run(host, device) => panic!("{halt:?}"),
            () = finished => {}
        }
    };
    if timeout(LONG, playing).await.is_err() {
        panic!("the device hangs: {:?}", journal.executions().await);
    }
}

fn journal(stage: &Stage) -> SqliteJournal {
    SqliteJournal::open(&stage.path("journal")).unwrap()
}

/// Not a test. This is where the started device enters the executable.
#[tokio::test(flavor = "multi_thread")]
async fn device() {
    let Some(directory) = std::env::var_os(STAGE) else {
        return;
    };
    // A failed check in any task has to end the process.
    std::panic::set_hook(Box::new(|panic| {
        eprintln!("the device: {panic}");
        std::process::exit(101);
    }));
    let stage = Stage(directory.into());
    let agent = fs::read_to_string(stage.path("agent.json")).unwrap();
    let agent = serde_json::from_str(&agent).unwrap();
    let stops = std::env::var_os(STOPS).is_some();
    play(&stage, agent, &Host::open(&stage), |_| {}, stops).await;
}

fn start(stage: &Stage, agent: &Agent, stops: bool) -> Child {
    let agent = serde_json::to_string(agent).unwrap();
    fs::write(stage.path("agent.json"), agent).unwrap();
    let mut command = Command::new(std::env::current_exe().unwrap());
    command
        .args(["device", "--exact", "--nocapture"])
        .env(STAGE, &stage.0)
        .stdin(Stdio::null())
        .stdout(Stdio::null());
    if stops {
        command.env(STOPS, "");
    }
    command.spawn().unwrap()
}

fn kill(mut device: Child) {
    assert!(device.try_wait().unwrap().is_none(), "the device has ended");
    device.kill().unwrap();
    device.wait().unwrap();
}

// --- The checks ---------------------------------------------------------------------------------

const RUN: &str = "run-1";
const NEXT: &str = "run-2";

async fn completes(stage: &Stage, agent: Agent, prompt: &str, answer: &str) {
    let host = Host::open(stage);
    host.submit(RUN, &agent.runtime, prompt).await;
    play(stage, agent, &host, |_| {}, false).await;
    host.assert_completed(RUN, answer).await;
}

/// The device is killed while its agent works. `is_free` runs before the next task gets the home.
async fn interrupts(
    stage: &Stage,
    agent: Agent,
    [endless, short]: [&str; 2],
    answer: &str,
    works: impl Fn() -> bool,
    is_free: fn(&Stage),
) {
    let host = Host::open(stage);
    host.submit(RUN, &agent.runtime, endless).await;
    let device = start(stage, &agent, false);
    let deadline = Instant::now() + LONG;
    while !(works() && matches!(host.attempt(RUN).await, attempt::Phase::Running { .. })) {
        assert!(Instant::now() < deadline, "the agent does not work");
        sleep(Duration::from_millis(5)).await;
    }
    kill(device);

    host.submit(NEXT, &agent.runtime, short).await;
    play(stage, agent, &host, is_free, false).await;
    let settled = host.attempt(RUN).await;
    assert!(
        matches!(
            &settled,
            attempt::Phase::Settled {
                settlement: Settlement::Installation {
                    report: Report::Interrupted,
                    ..
                }
            }
        ),
        "{settled:?}"
    );
    let phase = host.phase(RUN).await;
    let failed = matches!(
        phase,
        run::Phase::Ended {
            conclusion: Conclusion::Failed { .. }
        }
    );
    assert!(failed, "{phase:?}");
    host.assert_completed(NEXT, answer).await;
    // Nothing ran twice.
    let attempts = [RUN, NEXT].map(|run| only_attempt(run).to_string());
    assert_eq!(notes(stage, "admitted"), attempts);
}

/// The device is killed when the end is in the journal, and nothing has left for the Host.
async fn delivers_a_stored_end(stage: &Stage, agent: Agent, prompt: &str, answer: &str) {
    let host = Host::open(stage);
    host.submit(RUN, &agent.runtime, prompt).await;
    let device = start(stage, &agent, true);
    let stopped = stage.path("stopped");
    stage.until("the end is stored", || stopped.exists());
    kill(device);
    let stored = journal(stage).load(&only_attempt(RUN)).await;
    let Some(Entry {
        report: Some(report),
        ..
    }) = stored.unwrap()
    else {
        panic!("the journal has no report")
    };
    assert!(host.has_open_run().await);

    play(stage, agent, &host, |_| {}, false).await;
    assert_eq!(*host.reports.lock().unwrap(), [report]);
    host.assert_completed(RUN, answer).await;
    assert_eq!(notes(stage, "admitted"), [only_attempt(RUN).to_string()]);
}

/// The agent is a process that never ends by itself.
mod scripted {
    use super::*;

    fn agent(stage: &Stage) -> Agent {
        let worker = env!("CARGO_BIN_EXE_byok-worker-scripted").into();
        Agent::new("scripted", worker, stage.launch())
    }

    fn stage() -> (tempfile::TempDir, Stage) {
        let directory = tempfile::tempdir().unwrap();
        let stage = Stage(stage::real(directory.path()));
        (directory, stage)
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_task_comes_back_to_the_host() {
        let (_directory, stage) = stage();
        completes(&stage, agent(&stage), "hello", "hello").await;
        stage.assert_gone();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_device_that_is_killed_at_work_reports_it_and_frees_the_home() {
        let (_directory, stage) = stage();
        let prompts = [PROMPTS.endless, PROMPTS.short];
        let works = || stage.is_up("agent");
        let agent = agent(&stage);
        let gone = Stage::assert_gone;
        interrupts(&stage, agent, prompts, PROMPTS.short, works, gone).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_stored_end_reaches_the_host_once_after_a_kill() {
        let (_directory, stage) = stage();
        delivers_a_stored_end(&stage, agent(&stage), "hello", "hello").await;
    }
}

#[cfg(unix)]
mod codex {
    use super::*;
    use crate::real::processes;

    fn rig() -> (Rig, Agent) {
        let rig = Rig::new(&CODEX);
        let agent = Agent::new(CODEX.id, rig.program(), rig.launch());
        (rig, agent)
    }

    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "needs the path of a real Codex in BYOK_TEST_CODEX"]
    async fn a_task_comes_back_to_the_host() {
        let (rig, agent) = rig();
        completes(&rig.stage, agent, "[[say hi]]", "hi").await;
        assert_eq!(rig.model.asked().len(), 1);
    }

    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "needs the path of a real Codex in BYOK_TEST_CODEX"]
    async fn a_device_that_is_killed_at_work_reports_it_and_frees_the_home() {
        let (rig, agent) = rig();
        let works = || {
            if rig.model.asked().is_empty() {
                return false;
            }
            for pid in [rig.worker(), rig.agent_process()] {
                note(&rig.stage, "pids", &pid);
            }
            true
        };
        let gone = |stage: &Stage| {
            for pid in notes(stage, "pids") {
                assert_eq!(processes::args_and_env(&pid), "", "{pid} still runs");
            }
        };
        let prompts = ["[[endless]]", "[[say hi]]"];
        interrupts(&rig.stage, agent, prompts, "hi", works, gone).await;
        assert!(!notes(&rig.stage, "pids").is_empty());
        assert_eq!(rig.model.asked().len(), 2);
    }

    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "needs the path of a real Codex in BYOK_TEST_CODEX"]
    async fn a_stored_end_reaches_the_host_once_after_a_kill() {
        let (rig, agent) = rig();
        delivers_a_stored_end(&rig.stage, agent, "[[say hi]]", "hi").await;
        assert_eq!(rig.model.asked().len(), 1);
    }
}
