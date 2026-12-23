//! One task through every part: a Host with its store, a device with its journal and its mailbox,
//! the worker program and an agent. The Host and the device talk in envelopes of wire v9, without
//! HTTP.
//!
//! With the real Codex, whose absolute path is `BYOK_TEST_CODEX`:
//!
//! ```text
//! cargo test --package byok-worker --test real_task -- --ignored
//! ```

#![allow(clippy::unwrap_used, clippy::wildcard_enum_match_arm)]

#[path = "stage/real.rs"]
mod real;
#[path = "../../byok-store/tests/contract/register.rs"]
mod register;
mod stage;

use async_trait::async_trait;
use byok_device::executions::{
    Declined, Executions, Outbox, Outgoing, Turn, Unacknowledged, Unsealable, Work, Workspaces,
};
use byok_device::home::{Access, DeviceRoot, HomeWriter};
use byok_device::mailbox::{Answer, Connection, Incoming, Lost, Post, Receiver, Transport};
use byok_device::worker::Workers;
use byok_host::runs::Runs;
use byok_kernel::attempt::{self, Refusal, Report};
use byok_kernel::device::{self, Execution, Message, Phase};
use byok_kernel::run::{self, Conclusion, Home, Retry, Submission};
use byok_kernel::{AgentId, AttemptId, Digest, Executor, InstallationId, RunId, TenantId};
use byok_platform::process_tree::ProcessTrees;
use byok_runtime::{Launch, Runtime, StillRunning};
use byok_store::runs::RunError;
use byok_store::{
    Applied, AttemptStore, Journal, Mailbox, SqliteJournal, SqliteMailbox, SqliteStore,
};
use byok_wire::v9::common::{AgentRef, ClaimedExecutor, HarnessId};
use byok_wire::v9::http::{
    Body, EventsPollQuery, EventsPollResponse, MessagesSendRequest, MessagesSendResponse,
};
use byok_wire::v9::lifecycle::{Cancel, Claim, Started};
use byok_wire::v9::offer::{ExecutionTarget, HarnessSelection, Instruction, Offer};
use byok_wire::v9::terminal::{AgentEvidence, Complete, PlainComplete};
use byok_wire::v9::{Count, Envelope, Header, MessageType, Payload};
use real::{CODEX, Rig};
use serde_json::json;
use sha2::{Digest as _, Sha256};
use stage::{LONG, Stage};
use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsString;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::task::spawn_blocking;
use tokio::time::{Instant, sleep, timeout};

const HOLD: Duration = Duration::from_secs(50);
const AGENT: &str = "agent-1";

fn tenant() -> TenantId {
    TenantId::new("tenant-1").unwrap()
}

fn installation() -> InstallationId {
    InstallationId::new("installation-1").unwrap()
}

fn run_id() -> RunId {
    RunId::new("run-1").unwrap()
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
struct Agent {
    runtime: &'static str,
    worker: PathBuf,
    executable: Option<PathBuf>,
    env: BTreeMap<OsString, OsString>,
}

// --- The Host -----------------------------------------------------------------------------------

struct Host {
    store: SqliteStore,
    runs: Runs,
    /// The payloads of the results, by their digests.
    results: Mutex<BTreeMap<Digest, String>>,
}

impl Host {
    fn open(stage: &Stage) -> Self {
        let store = SqliteStore::open(&stage.path("store")).unwrap();
        Self {
            runs: Runs::new(Arc::new(store.clone())),
            store,
            results: Mutex::default(),
        }
    }

    async fn submit(&self, runtime: &str, prompt: &str) {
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
            id: run_id(),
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
        let command = match envelope.typed().unwrap() {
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

    async fn phase(&self) -> run::Phase {
        let run = self.runs.get(&tenant(), &run_id()).await.unwrap().unwrap();
        run.phase().clone()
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

/// What an execution holds here.
struct Held {
    agent: AgentRef,
    home: HomeWriter,
}

struct World {
    stage: Stage,
    root: DeviceRoot,
    agent: Agent,
    held: Mutex<BTreeMap<AttemptId, Held>>,
    post: Post,
}

fn declined(reason: impl ToString) -> Declined {
    Declined::Unable {
        reason: reason.to_string(),
        retryable: false,
    }
}

impl World {
    fn agent_ref(&self, attempt: &AttemptId) -> AgentRef {
        self.held.lock().unwrap()[attempt].agent.clone()
    }

    async fn work(&self, offer: Offer) -> Result<Work, Declined> {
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
        let launch = Launch {
            cwd: self.stage.path("root/agents").join(AGENT),
            env: self.agent.env.clone(),
            executable: self.agent.executable.clone(),
            ..self.stage.launch()
        };
        let workers = Workers::open(self.agent.worker.clone(), &self.stage.path("records"));
        let workers = workers.map_err(declined)?;
        let runtimes = workers.runtimes(launch.env.clone());
        let mut runtimes = runtimes.await.map_err(declined)?.into_iter();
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

#[async_trait]
impl Workspaces for World {
    async fn admit(&self, offer: &device::Offer, content: &str) -> Result<Work, Declined> {
        let envelope = Envelope::decode(content).unwrap();
        let Payload::TaskOffer(content) = envelope.typed().unwrap() else {
            panic!("only an offer is stored")
        };
        let mut home = self
            .root
            .acquire(offer.agent.as_str(), Access::Writer)
            .map_err(declined)?;
        let agent = content.terms().agent_ref.clone();
        let work = self.work(*content).await;
        if work.is_ok() {
            let held = Held { agent, home };
            let mut all = self.held.lock().unwrap();
            all.insert(offer.attempt.clone(), held);
        } else {
            home.release();
        }
        work
    }

    async fn end_orphans(&self) -> Result<(), StillRunning> {
        let trees = ProcessTrees::open(&self.stage.path("records")).unwrap();
        let ended = spawn_blocking(move || trees.end_orphans(LONG)).await;
        ended.unwrap().map_err(|e| StillRunning(e.to_string()))
    }

    async fn release(&self, offer: &device::Offer) {
        if let Some(held) = self.held.lock().unwrap().get_mut(&offer.attempt) {
            held.home.release();
        }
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

impl Outbox for World {
    fn encode(
        &self,
        execution: &Execution,
        _offer: &str,
        turn: Option<&Turn>,
    ) -> Result<String, Unsealable> {
        let attempt = &execution.offer().attempt;
        let Phase::Ending(ending) = execution.phase() else {
            panic!("{execution:?}")
        };
        let evidence = AgentEvidence {
            agent_ref: Some(self.agent_ref(attempt)),
            home_projection: None,
            memory_change: None,
            resident_memory_over_limit: None,
        };
        match execution.report().unwrap() {
            Report::Completed { .. } => {
                let turn = turn.unwrap();
                let complete = Complete::Plain(PlainComplete {
                    executor: claimed(ending.executor().unwrap()),
                    summary: turn.text.clone(),
                    final_message: None,
                    session_ref: turn.session.0.clone(),
                    artifact_refs: None,
                    document: None,
                    usage: None,
                    prepared_observation: None,
                    evidence,
                });
                Ok(from_device(attempt, complete))
            }
            other => panic!("{other:?}"),
        }
    }

    fn send(&self, attempt: &AttemptId, outgoing: Outgoing) {
        let Outgoing::Execution { message, report } = outgoing else {
            panic!("{outgoing:?}")
        };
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

/// Runs a device until the run of the Host has ended, and nothing is left to do here.
async fn device(stage: &Stage, agent: Agent, host: &Host) {
    let root = DeviceRoot::open(&stage.path("root")).unwrap();
    let mailbox = SqliteMailbox::open(&stage.path("mailbox")).unwrap();
    let journal = SqliteJournal::open(&stage.path("journal")).unwrap();
    let (post, connection) = Connection::open(Arc::new(mailbox.clone())).await.unwrap();
    let world = Arc::new(World {
        stage: Stage(stage.0.clone()),
        root,
        agent,
        held: Mutex::default(),
        post,
    });
    world.end_orphans().await.unwrap();
    let executions = Executions::open(Arc::new(journal.clone()), world.clone(), world).await;
    let device = Arc::new(Device {
        executions: executions.unwrap(),
    });
    let finished = async {
        loop {
            sleep(Duration::from_millis(50)).await;
            let executions = journal.executions().await.unwrap();
            let ended = |execution: &Execution| matches!(execution.phase(), Phase::Ended { .. });
            let waiting = mailbox.waiting(&BTreeSet::new(), 9, 9999).await.unwrap();
            let run = host.phase().await;
            if matches!(run, run::Phase::Ended { .. })
                && executions.iter().all(ended)
                && waiting.is_empty()
            {
                return;
            }
        }
    };
    tokio::select! {
        halt = connection.run(host, device) => panic!("{halt:?}"),
        () = finished => {}
    }
}

// --- The checks ---------------------------------------------------------------------------------

/// The Host has what the agent said.
async fn completes(stage: &Stage, agent: Agent, prompt: &str, answer: &str) {
    let host = Host::open(stage);
    host.submit(agent.runtime, prompt).await;
    let running = device(stage, agent, &host);
    if timeout(LONG, running).await.is_err() {
        panic!("the device hangs, and the run is {:?}", host.phase().await);
    }
    let run::Phase::Ended {
        conclusion: Conclusion::Completed { result },
    } = host.phase().await
    else {
        panic!("{:?}", host.phase().await)
    };
    let payload = host.results.lock().unwrap()[&result].clone();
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

#[tokio::test(flavor = "multi_thread")]
async fn a_task_of_a_scripted_agent_comes_back_to_the_host() {
    let directory = tempfile::tempdir().unwrap();
    let stage = Stage(stage::real(directory.path()));
    let agent = Agent {
        runtime: "scripted",
        worker: env!("CARGO_BIN_EXE_byok-worker-scripted").into(),
        executable: None,
        env: stage.launch().env,
    };
    completes(&stage, agent, "hello", "hello").await;
    stage.assert_gone();
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs the path of a real Codex in BYOK_TEST_CODEX"]
async fn a_task_of_codex_comes_back_to_the_host() {
    let rig = Rig::new(&CODEX);
    let launch = rig.launch();
    let agent = Agent {
        runtime: CODEX.id,
        worker: rig.program(),
        executable: launch.executable,
        env: launch.env,
    };
    completes(&rig.stage, agent, "[[say hi]]", "hi").await;
    assert_eq!(rig.model.asked().len(), 1);
}
