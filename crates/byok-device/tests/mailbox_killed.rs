//! A device with its journal and its mailbox. It is a process of its own, and the test kills it at
//! every write and at every request, before and after them.
//!
//! The Host lives in the process of the device, but its state does not. It decides with the rules
//! of the coordinator and stores with `SqliteStore`. The messages are v9 envelopes. Only their
//! frames are complete: the payloads carry what the kernel says.

#![allow(clippy::unwrap_used, clippy::wildcard_enum_match_arm)]

#[path = "../../byok-kernel/tests/coordinator/mod.rs"]
mod coordinator;

use async_trait::async_trait;
use byok_device::executions::{
    self, Declined, Executions, Outbox, Outgoing, Steer, Turn, Unacknowledged, Unsealable, Work,
    Workspaces,
};
use byok_device::home::DeviceRoot;
use byok_device::mailbox::{Answer, Connection, Incoming, Lost, Post, Receiver, Transport};
use byok_kernel::attempt::{self, Closing, Refusal, Settlement};
use byok_kernel::device::{Execution, Message, Offer, Phase, Report};
use byok_kernel::{
    AgentId, ApprovalId, AttemptId, Digest, Executor, InstallationId, MessageId, TenantId,
};
use byok_runtime::testing::ScriptedRuntime;
use byok_runtime::{Descriptor, Launch, Runtime, SessionRef, ToolCall};
use byok_store::{
    AttemptStore, Entry, ExecuteError, Journal, Letter, Mail, Mailbox, SqliteJournal,
    SqliteMailbox, SqliteStore, StoreError, Waiting, execute, offer,
};
use byok_wire::v9::http::{
    Body, EventsPollQuery, EventsPollResponse, MessagesSendRequest, MessagesSendResponse,
};
use byok_wire::v9::{Count, Envelope, MessageType, Payload};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};
use tokio::time::sleep;

const STAGE: &str = "MAILBOX_STAGE";
const PROMPT: &str = "MAILBOX_PROMPT";
/// Where the device stops for its killer: what it does, the number of that, and `before` or
/// `after`.
const POINT: &str = "MAILBOX_POINT";
const KINDS: [&str; 4] = ["journal", "mailbox", "poll", "request"];

const LONG: Duration = Duration::from_secs(300);
const HOLD: Duration = Duration::from_secs(50);
/// This progress makes the Host refuse the whole request.
const POISON: &str = "poison";
/// The agent asks for a tool. The Host never answers that, and cancels the task.
const TOOL: &str = "tool";
/// The task owes the Host a message.
const REPLY: &str = "reply";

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

fn executor() -> Executor {
    Executor::new("scripted").unwrap()
}

/// The files of one test.
#[derive(Clone)]
struct Stage(PathBuf);

impl Stage {
    fn path(&self, name: &str) -> PathBuf {
        self.0.join(name)
    }

    /// Adds a line that survives a kill. It goes out in one write, so that no kill leaves a part.
    fn note(&self, file: &str, line: &str) {
        let path = self.path(file);
        let mut file = OpenOptions::new().create(true).append(true).open(path);
        let line = format!("{line}\n");
        file.as_mut().unwrap().write_all(line.as_bytes()).unwrap();
    }

    fn notes(&self, file: &str) -> Vec<String> {
        let notes = fs::read_to_string(self.path(file)).unwrap_or_default();
        notes.lines().map(Into::into).collect()
    }

    fn journal(&self) -> SqliteJournal {
        SqliteJournal::open(&self.path("journal")).unwrap()
    }

    fn mailbox(&self) -> SqliteMailbox {
        SqliteMailbox::open(&self.path("mailbox")).unwrap()
    }
}

/// Every envelope gets an id that no process has used.
fn frame(name: &str, seq: Option<u64>, payload: &str) -> String {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    let next = NEXT.fetch_add(1, Ordering::Relaxed);
    let process = std::process::id();
    let seq = seq.map_or(String::new(), |seq| format!(r#""seq":{seq},"#));
    format!(
        r#"{{"v":9,"id":"{process:08x}-0000-4000-8000-{next:012x}","ts":"2026-01-01T00:00:00Z","type":"{name}","task_id":"{}",{seq}"payload":{payload}}}"#,
        attempt().as_str()
    )
}

// --- Kills --------------------------------------------------------------------------------------

/// Stops for ever at one point. Nothing that depends on it can follow then.
struct Stopping {
    stage: Stage,
    point: Option<String>,
    counts: [AtomicUsize; KINDS.len()],
}

impl Stopping {
    async fn around<T>(&self, kind: &str, action: impl Future<Output = T>) -> T {
        let index = KINDS.iter().position(|known| *known == kind).unwrap();
        let count = self.counts[index].fetch_add(1, Ordering::Relaxed) + 1;
        self.at(&format!("{kind} {count} before")).await;
        let done = action.await;
        self.at(&format!("{kind} {count} after")).await;
        done
    }

    async fn at(&self, point: &str) {
        if self.point.as_deref() == Some(point) {
            fs::write(self.stage.path("stopped"), "").unwrap();
            std::future::pending::<()>().await;
        }
    }
}

struct Stored<S> {
    store: S,
    stopping: Arc<Stopping>,
}

#[async_trait]
impl Journal for Stored<SqliteJournal> {
    async fn executions(&self) -> Result<Vec<Execution>, StoreError> {
        self.store.executions().await
    }

    async fn load(&self, attempt: &AttemptId) -> Result<Option<Entry>, StoreError> {
        self.store.load(attempt).await
    }

    async fn commit(&self, entry: &Entry) -> Result<(), StoreError> {
        let commit = self.store.commit(entry);
        self.stopping.around("journal", commit).await
    }

    async fn remove(&self, attempts: &[AttemptId]) -> Result<(), StoreError> {
        self.store.remove(attempts).await
    }

    async fn session_tools(&self, session: &str) -> Result<Option<Digest>, StoreError> {
        self.store.session_tools(session).await
    }

    async fn keep_session_tools(&self, session: &str, tools: &Digest) -> Result<(), StoreError> {
        self.store.keep_session_tools(session, tools).await
    }

    async fn preparations(
        &self,
    ) -> Result<Vec<byok_kernel::preparation::PreparationRecord>, StoreError> {
        self.store.preparations().await
    }

    async fn load_preparation(
        &self,
        request_id: &str,
    ) -> Result<Option<byok_store::PreparationEntry>, StoreError> {
        self.store.load_preparation(request_id).await
    }

    async fn load_preparation_by_reference(
        &self,
        reference: &str,
    ) -> Result<Option<byok_store::PreparationEntry>, StoreError> {
        self.store.load_preparation_by_reference(reference).await
    }

    async fn commit_preparation(
        &self,
        entry: &byok_store::PreparationEntry,
    ) -> Result<(), StoreError> {
        self.store.commit_preparation(entry).await
    }

    async fn remove_preparations(&self, request_ids: &[String]) -> Result<(), StoreError> {
        self.store.remove_preparations(request_ids).await
    }

    async fn commit_with_preparation(
        &self,
        execution: &Entry,
        preparation: &byok_store::PreparationEntry,
    ) -> Result<(), StoreError> {
        let commit = self.store.commit_with_preparation(execution, preparation);
        self.stopping.around("journal", commit).await
    }
}

#[async_trait]
impl Mailbox for Stored<SqliteMailbox> {
    async fn cursor(&self) -> Result<u64, StoreError> {
        self.store.cursor().await
    }

    async fn commit(
        &self,
        letters: &[Letter],
        cursor: Option<u64>,
        most_droppable: u64,
    ) -> Result<usize, StoreError> {
        let commit = self.store.commit(letters, cursor, most_droppable);
        self.stopping.around("mailbox", commit).await
    }

    async fn waiting(
        &self,
        held: &BTreeSet<String>,
        count: usize,
        bytes: usize,
    ) -> Result<Vec<Waiting>, StoreError> {
        self.store.waiting(held, count, bytes).await
    }

    async fn remove(&self, positions: &[u64]) -> Result<(), StoreError> {
        let remove = self.store.remove(positions);
        self.stopping.around("mailbox", remove).await
    }
}

// --- The Host -----------------------------------------------------------------------------------

/// Its mail is the offer, then a steer and a cancellation once the task has started.
struct Host {
    stage: Stage,
    store: SqliteStore,
    journal: SqliteJournal,
    prompt: String,
    stopping: Arc<Stopping>,
}

impl Host {
    /// The offer is message 1. The steer is message 2, and the kernel does not know it, so its
    /// second message is message 3.
    async fn mail(&self) -> BTreeMap<u64, String> {
        let (tenant, installation) = (tenant(), installation());
        let deliveries = self.store.deliveries(&tenant, &installation, 0, 9);
        let mut mail = BTreeMap::new();
        for delivery in deliveries.await.unwrap() {
            let (seq, name) = match delivery.mail {
                // An offer that is as small as this is no v9 offer. See `Device::take`.
                Mail::Attempt(attempt::Message::Offer { .. }) => (1, "task.offer"),
                Mail::Attempt(attempt::Message::Cancel { .. }) => (3, "task.cancel"),
                Mail::Row { .. } => unreachable!(),
            };
            mail.insert(seq, frame(name, Some(seq), r#"{"reason":"the user"}"#));
        }
        // The product has taken the message, so the Host says so in message 3.
        if let Some(message) = self.stage.notes("taken").first() {
            let id: Value = serde_json::from_str(message).unwrap();
            let disposition = json!({
                "agentRef": { "agentId": "agent-1", "profileRevision": "1" },
                "sessionRef": "s", "contract": "c", "messageId": id, "cursor": 1,
                "contentHash": format!("sha256:{}", "0".repeat(64)),
                "outcome": "accepted", "receiptId": id,
            });
            let name = "agent.message.disposition";
            mail.insert(3, frame(name, Some(3), &disposition.to_string()));
        }
        if !self.stage.notes("steered").is_empty() {
            let steer = r#"{"text":"left"}"#;
            mail.insert(2, frame("task.steer", Some(2), steer));
        }
        mail
    }

    async fn poll(&self, query: EventsPollQuery) -> EventsPollResponse {
        let cursor = query.cursor.unwrap().get() as u64;
        let after = query.after_seq.map_or(cursor, |after| after.get() as u64);
        if cursor > 0 {
            // The device acknowledges only what it has stored.
            let entry = self.journal.load(&attempt()).await.unwrap().unwrap();
            assert!(cursor < 3 || self.prompt == REPLY || entry.report.is_some());
            self.stage.note("acknowledged", &cursor.to_string());
        }
        let deadline = tokio::time::Instant::now() + HOLD;
        loop {
            let mut mail = self.mail().await.split_off(&(after + 1));
            let last = mail.last_key_value().map_or(after, |(seq, _)| *seq);
            if last > after || tokio::time::Instant::now() > deadline {
                let events: Vec<String> = std::mem::take(&mut mail).into_values().collect();
                let page = format!(
                    r#"{{"events":[{}],"cursor":{last},"ingress":{{"activityMaxEvents":50,"activityMaxBytes":65536}}}}"#,
                    events.join(",")
                );
                return EventsPollResponse::decode(&page).unwrap();
            }
            sleep(Duration::from_millis(20)).await;
        }
    }

    async fn receive(&self, request: &MessagesSendRequest) -> Result<MessagesSendResponse, Lost> {
        let texts = request.messages().iter().map(|entry| entry.text());
        if texts.clone().any(|text| text.contains(POISON)) {
            return Err(Lost::Refused("a message cannot be read".into()));
        }
        let mut outcomes = Vec::new();
        for text in texts {
            let envelope = Envelope::decode(text).unwrap();
            let outcome = self.apply(&envelope, text).await;
            outcomes.push(format!(r#"{{"id":"{}",{outcome}}}"#, envelope.id()));
        }
        let answer = format!(r#"{{"accepted":0,"outcomes":[{}]}}"#, outcomes.join(","));
        Ok(MessagesSendResponse::decode(&answer).unwrap())
    }

    async fn apply(&self, envelope: &Envelope, text: &str) -> &'static str {
        let accepted = r#""outcome":"accepted""#;
        let message = match envelope.message_type() {
            MessageType::TaskClaim => Message::Claim {
                executor: executor(),
            },
            MessageType::TaskStarted => Message::Start,
            MessageType::TaskAwaitApproval => return accepted,
            MessageType::TaskProgress => {
                self.stage.note("progress", text);
                return accepted;
            }
            MessageType::AgentMessagePublish => {
                self.stage.note("reports", text);
                let taken = self.stage.notes("taken");
                let is_over = {
                    let attempt = self.store.load(&tenant(), &attempt()).await;
                    let attempt = attempt.unwrap().unwrap().value;
                    matches!(attempt.phase(), attempt::Phase::Settled { .. })
                };
                if taken.is_empty() && !is_over {
                    self.stage.note("taken", envelope.payload());
                } else if taken != [envelope.payload()] {
                    return r#""outcome":"rejected","reason":"state_conflict""#;
                }
                return accepted;
            }
            MessageType::TaskSteerRefused => {
                self.stage.note("refusals", text);
                return accepted;
            }
            // Every report has this type here.
            _ => {
                self.stage.note("reports", text);
                let (executor, report) = serde_json::from_str(envelope.payload()).unwrap();
                let executor: Option<Executor> = executor;
                Message::Settle {
                    executor,
                    report,
                    sealed: false,
                }
            }
        };
        let command = coordinator::command(message, installation()).unwrap();
        match execute(&self.store, &tenant(), &attempt(), command).await {
            Ok(_) if envelope.message_type() == MessageType::TaskStarted => {
                self.stage.note("steered", "");
                if self.prompt == TOOL {
                    let reason = "the user".into();
                    let cancel = attempt::Command::Cancel { reason };
                    execute(&self.store, &tenant(), &attempt(), cancel)
                        .await
                        .unwrap();
                }
                accepted
            }
            Ok(_) => accepted,
            // A repetition can be late. Nothing ever comes before what it needs.
            Err(ExecuteError::Refused(Refusal::AlreadySettled | Refusal::Cancelled)) => {
                r#""outcome":"rejected","reason":"state_conflict""#
            }
            Err(error) => panic!("{error}"),
        }
    }
}

#[async_trait]
impl Transport for Host {
    async fn connect(&self, _cursor: Count) -> Result<(), Lost> {
        Ok(())
    }

    async fn events(&self, query: EventsPollQuery) -> Result<EventsPollResponse, Lost> {
        let poll = self.poll(query);
        Ok(self.stopping.around("poll", poll).await)
    }

    async fn messages(&self, request: &MessagesSendRequest) -> Result<MessagesSendResponse, Lost> {
        let receive = self.receive(request);
        self.stopping.around("request", receive).await
    }
}

// --- The device ---------------------------------------------------------------------------------

struct World {
    stage: Stage,
    post: Post,
}

#[async_trait]
impl Workspaces for World {
    async fn admit(&self, _offer: &Offer, prompt: &str) -> Result<Work, Declined> {
        Ok(Work {
            images: None,
            runtime: Arc::new(ScriptedRuntime::new(Descriptor {
                tool_gate: true,
                mcp_servers: true,
                ..ScriptedRuntime::plain().descriptor().clone()
            })),
            launch: Launch {
                cwd: self.stage.0.clone(),
                scratch: self.stage.path("scratch"),
                state: self.stage.path("state"),
                env: BTreeMap::new(),
                executable: None,
                model: None,
                effort: None,
                temperature: None,
                instructions: None,
                provider: None,
                subscription: false,
                resume: None,
                provider_key: None,
                mcp_servers: Vec::new(),
                tool_gate: None,
                file_scope: None,
                read_only: false,
                without_asking: false,
                images: false,
                skills: Vec::new(),
                search: None,
                search_keys: byok_runtime::SearchKeys::default(),
                prepared: None,
            },
            prompt: prompt.into(),
            host_approves: prompt == TOOL,
            time_limit: None,
            result: None,
            tools: None,
            message: (prompt == REPLY).then_some(100),
            memory: None,
            prepared_pin: None,
        })
    }

    async fn release(&self, _offer: &Offer) {}

    fn expect_release(&self, _attempt: &AttemptId, _soon: bool) {}
}

impl Outbox for World {
    /// Different at every call, so that only stored bytes can be equal.
    fn encode(
        &self,
        execution: &Execution,
        _offer: &str,
        _turn: Option<&Turn>,
        _no_turn: Option<&executions::NoTurn>,
        _cancel_reason: Option<&str>,
    ) -> Result<String, Unsealable> {
        let executor = match execution.phase() {
            Phase::Ending(ending) => ending.executor().cloned(),
            Phase::Received
            | Phase::Claiming { .. }
            | Phase::Starting { .. }
            | Phase::Running { .. }
            | Phase::Ended { .. } => None,
        };
        let payload = serde_json::to_string(&(executor, execution.report().unwrap())).unwrap();
        Ok(frame("task.complete", None, &payload))
    }

    fn encode_closed(&self, _execution: &Execution, _offer: &str) -> String {
        unreachable!("no execution here is sealed")
    }

    fn ask(
        &self,
        _attempt: &AttemptId,
        _offer: &str,
        _approval: ApprovalId,
        _call: ToolCall,
    ) -> Result<(), Unsealable> {
        self.post
            .send(frame("task.await_approval", None, "{}"))
            .unwrap();
        Ok(())
    }

    /// As different as the reports.
    fn encode_message(
        &self,
        _attempt: &AttemptId,
        _offer: &str,
        _session: &SessionRef,
        message: &MessageId,
        _body: &str,
    ) -> Option<String> {
        let payload = json!(message.as_str()).to_string();
        Some(frame("agent.message.publish", None, &payload))
    }

    fn send(&self, _attempt: &AttemptId, outgoing: Outgoing) {
        let messages = match outgoing {
            Outgoing::Execution {
                message: Message::Claim { .. },
                ..
            } => vec![frame("task.claim", None, "{}")],
            Outgoing::Execution {
                message: Message::Start,
                ..
            } => vec![
                frame("task.started", None, "{}"),
                frame("task.progress", None, "{}"),
                frame("task.progress", None, &format!("{POISON:?}")),
            ],
            Outgoing::Execution {
                message: Message::Say(_) | Message::Settle { .. },
                bytes,
                ..
            } => vec![bytes.unwrap()],
            Outgoing::RefuseSteer { .. } => vec![frame("task.steer_refused", None, "{}")],
            Outgoing::Event(_) => vec![],
            Outgoing::TellHost { .. } => panic!("{outgoing:?}"),
        };
        for message in messages {
            self.post.send(message).unwrap();
        }
    }
}

struct Device {
    executions: Executions,
    prompt: String,
}

#[async_trait]
impl Receiver for Device {
    async fn take(&self, message: Incoming) -> Result<(), Unacknowledged> {
        match message {
            Incoming::Message { envelope, payload } => match payload {
                Payload::TaskCancel(_) => self.executions.cancel(&attempt(), None).await,
                Payload::TaskSteer(_) => {
                    let steer = Steer {
                        message: envelope.id().into(),
                        sealed: None,
                        text: "left".into(),
                        images: None,
                    };
                    self.executions.steer(&attempt(), steer).await
                }
                Payload::AgentMessageDisposition(decided) => {
                    let message = decided.identity.message_id.as_str();
                    let message = MessageId::new(message).unwrap();
                    let attempt = attempt();
                    let decided = self
                        .executions
                        .message_decided(&attempt, Some(message), true);
                    decided.await
                }
                other => panic!("{other:?}"),
            },
            Incoming::Unreadable { message_type, .. } => {
                assert_eq!(message_type, MessageType::TaskOffer);
                let offer = Offer {
                    attempt: attempt(),
                    agent: agent(),
                    seals_input: false,
                    seals_output: false,
                };
                self.executions.offer(offer, self.prompt.clone()).await
            }
        }
    }

    fn answered(&self, message: &Envelope, answer: Answer) {
        match message.message_type() {
            MessageType::TaskClaim if answer == Answer::Accepted => {
                self.executions.claim_accepted(&attempt());
            }
            MessageType::TaskClaim => self.executions.claim_refused(&attempt(), "late".into()),
            // The Host has the report, or settled the task without it.
            MessageType::TaskComplete => self.executions.report_answered(&attempt()),
            _ => {}
        }
    }
}

/// Not a test. This is where the started device enters the executable. Its time is virtual, so
/// that no pause costs any.
#[tokio::test(start_paused = true)]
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
    let stopping = Arc::new(Stopping {
        stage: stage.clone(),
        point: std::env::var(POINT).ok(),
        counts: Default::default(),
    });
    let store = SqliteStore::open(&stage.path("store")).unwrap();
    offer(&store, &tenant(), attempt(), installation(), agent())
        .await
        .unwrap();
    let host = Host {
        stage: stage.clone(),
        store,
        journal: stage.journal(),
        prompt: prompt.clone(),
        stopping: stopping.clone(),
    };
    let mailbox = Stored {
        store: stage.mailbox(),
        stopping: stopping.clone(),
    };
    let journal = Stored {
        store: stage.journal(),
        stopping,
    };
    let (post, connection) = Connection::open(Arc::new(mailbox)).await.unwrap();
    let root = DeviceRoot::open(&stage.0.canonicalize().unwrap().join("root")).unwrap();
    let homes = root.recover().await;
    let world = Arc::new(World {
        stage: stage.clone(),
        post,
    });
    let executions = Executions::open(homes, Arc::new(journal), world.clone(), world).await;
    let device = Arc::new(Device {
        executions: executions.unwrap(),
        prompt,
    });
    tokio::select! {
        halt = connection.run(&host, device) => panic!("{halt:?}"),
        () = finished(&stage, &host) => {}
    }
}

async fn finished(stage: &Stage, host: &Host) {
    let (journal, mailbox) = (stage.journal(), stage.mailbox());
    loop {
        sleep(Duration::from_millis(100)).await;
        let entry = journal.load(&attempt()).await.unwrap();
        let ended = matches!(
            entry.as_ref().map(|entry| entry.execution.phase()),
            Some(Phase::Ended { .. })
        );
        let last = host.mail().await.into_keys().next_back();
        let waiting = mailbox.waiting(&BTreeSet::new(), 9, 9999).await.unwrap();
        if ended && last == Some(mailbox.cursor().await.unwrap()) && waiting.is_empty() {
            return;
        }
    }
}

// --- The checks ---------------------------------------------------------------------------------

/// Runs a device until it stops at the point, and kills it there. Returns whether it came there.
fn run(stage: &Stage, prompt: &str, point: Option<&str>) -> bool {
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
            panic!("{prompt}, {point:?}: the device hangs");
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    // Nothing happens to one that has exited.
    let _ = device.kill();
    let status = device.wait().unwrap();
    if !stopped.exists() {
        assert!(status.success(), "{prompt}, {point:?}: {status}");
        return false;
    }
    fs::remove_file(stopped).unwrap();
    true
}

/// Kills a device at every point, and lets the next one finish. `first` is where an earlier device
/// was killed already.
async fn kill_everywhere(prompt: &str, first: Option<&str>) {
    for kind in KINDS {
        let mut points = 0;
        'counts: for count in 1.. {
            for moment in ["before", "after"] {
                let directory = tempfile::tempdir().unwrap();
                let stage = Stage(directory.path().to_owned());
                if let Some(first) = first {
                    assert!(run(&stage, prompt, Some(first)));
                }
                let point = format!("{kind} {count} {moment}");
                if !run(&stage, prompt, Some(&point)) {
                    break 'counts;
                }
                points += 1;
                let killed = stage.journal().load(&attempt()).await.unwrap();
                let cursor = stage.mailbox().cursor().await.unwrap();
                assert!(cursor == 0 || killed.is_some());
                assert!(!run(&stage, prompt, None));
                let report = check(&stage, prompt, killed.as_ref()).await;
                let phase = killed.map(|entry| entry.execution.phase().clone());
                eprintln!("{prompt}, {first:?}, {point}: {phase:?}, {cursor} -> {report:?}");
            }
        }
        assert!(points > 0, "{kind}");
        eprintln!("{prompt}, {first:?}: {points} kills at {kind}");
    }
}

async fn check(stage: &Stage, prompt: &str, killed: Option<&Entry>) -> Report {
    let ended = stage.journal().load(&attempt()).await.unwrap().unwrap();
    let report = ended.execution.report().unwrap().clone();

    // The Host got one report, and always the same bytes.
    let stored = ended.report.unwrap();
    if let Some(killed) = killed.and_then(|entry| entry.report.as_ref()) {
        assert_eq!(killed, &stored);
    }
    let (messages, reports): (Vec<_>, Vec<_>) = stage
        .notes("reports")
        .into_iter()
        .partition(|sent| sent.contains("agent.message.publish"));
    assert!(!reports.is_empty());
    assert!(reports.iter().all(|sent| *sent == stored), "{reports:?}");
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

    // What the agent said reached the product, always as the same bytes.
    if let Some(killed) = killed.and_then(|entry| entry.message.as_ref()) {
        assert_eq!(Some(killed), ended.message.as_ref());
    }
    assert!(
        messages
            .iter()
            .all(|sent| Some(sent) == ended.message.as_ref())
    );
    let taken = stage.notes("taken").len();
    assert_eq!(taken, usize::from(ended.message.is_some()), "{report:?}");
    if prompt == REPLY && report == Report::Completed {
        assert_eq!(taken, 1);
    }

    // Neither the acknowledged messages nor the answers to them are lost.
    assert!(stage.notes("acknowledged").is_sorted());
    let steered = !stage.notes("steered").is_empty();
    let refusals: BTreeSet<String> = stage.notes("refusals").into_iter().collect();
    assert_eq!(!refusals.is_empty(), steered, "{refusals:?}");
    // Only the good progress arrives.
    assert!(
        stage
            .notes("progress")
            .iter()
            .all(|text| !text.contains(POISON))
    );
    report
}

#[tokio::test]
async fn a_device_that_is_killed_anywhere_loses_no_message_and_no_end() {
    kill_everywhere("hello", None).await;
}

#[tokio::test]
async fn a_device_that_is_killed_anywhere_in_a_cancelled_task_loses_no_message_and_no_end() {
    kill_everywhere(TOOL, None).await;
}

#[tokio::test]
async fn a_device_that_is_killed_anywhere_gives_the_host_the_message_of_its_agent_once() {
    kill_everywhere(REPLY, None).await;
}

#[tokio::test]
async fn a_device_that_is_killed_again_in_its_recovery_loses_no_message_and_no_end() {
    kill_everywhere(TOOL, Some("mailbox 3 after")).await;
}
