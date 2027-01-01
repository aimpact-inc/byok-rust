//! Carries out what [`byok_kernel::device`] decides about the executions of an installation.
//!
//! A task per execution takes one input at a time. It decides, writes the next state to the journal
//! and only then carries out the effects. A write that fails is repeated until it succeeds, before
//! the task looks at the next input. So no later fact overtakes one that is not stored yet.
//!
//! The task keeps what does not survive a restart: the launch, and the worker with the tool calls
//! that wait. While an execution has neither, it lives in the journal alone.

mod message;
mod servers;

use crate::blobs::BlobError;
pub use crate::brains::Refusal;
use crate::gateway::{Gateway, Index, Limits, McpObservations, Serving};
use crate::home::Homes;
use crate::images::Images;
use crate::mailbox::pause;
use crate::memory::{AgentMemory, Unusable};
use crate::restart::{RestartNeeded, Stuck};
use crate::toolsets::{StdioTaskTools, TaskRight, TaskTools};
use async_trait::async_trait;
use byok_brain::{
    Brain, Control, ControlError, Descriptor, Event, Evidence, FailureClass, Launch, OpenError,
    ProviderKey, SearchKeys, Session, SessionRef, StillRunning, ToolCall, ToolGate, ToolText,
    TurnEnd, UserInput, Verdict, open_unless,
};
use byok_kernel::device::{
    self, Decision, Effect, Ending, Execution, Input, Message, NotSteered, Offer, OpenFault, Phase,
    decide,
};
use byok_kernel::{ApprovalId, AttemptId, Digest, MessageId};
use byok_store::{Entry, Journal, PreparationEntry, StoreError};
use byok_wire::v10::ResultContract;
use byok_wire::v10::common::{InputImages, Uuid};
use byok_wire::v10::http::EventsPollQuery;
use byok_wire::v10::terminal::{BrainFailure, MemoryChange, ResultDocument, TaskFailure};
pub(crate) use message::SendMessage;
use servers::Servers;
use std::collections::{BTreeMap, VecDeque};
use std::fmt;
use std::path::PathBuf;
use std::pin::pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};
use std::time::Duration;
use tokio::sync::{Notify, OnceCell, mpsc, oneshot, watch};
use tokio::time::{Instant, sleep};

/// How many executions the journal keeps, although they have ended. An offer that comes again must
/// find its execution, or its work is done twice.
///
/// Only an offer after the cursor of the mailbox can come again, and the mailbox reads at most
/// [`EventsPollQuery::MAX_AHEAD`] messages past its cursor. So the execution of such an offer, and
/// every one stored after it, belongs to a message less than that far before the cursor or after it.
const REMEMBERED: usize = 2 * EventsPollQuery::MAX_AHEAD as usize;

/// The pause before a failed write or stop is repeated.
const AGAIN: Duration = Duration::from_millis(500);

/// Decides what runs here, and holds the workspaces. A device uses
/// [`AgentWorkspaces`](crate::workspaces::AgentWorkspaces).
#[async_trait]
pub trait Workspaces: Send + Sync {
    /// Checks that this device can run the offer, and locks its workspace. After a restart the
    /// same offer can come again. After an error nothing is held.
    async fn admit(&self, offer: &Offer, content: &str) -> Result<Work, Declined>;

    /// The execution works in this session, and a later one may go on with it.
    async fn session_opened(&self, _attempt: &AttemptId, _session: &SessionRef) {}

    /// Whether the report has to wait for the end of every process of the execution, because it says
    /// what a reader of the home did to the memory of its agent.
    fn watches_memory(&self, _attempt: &AttemptId) -> bool {
        false
    }

    /// What the report says about the memory of the agent.
    async fn memory_evidence(&self, _attempt: &AttemptId) -> MemoryEvidence {
        MemoryEvidence::default()
    }

    /// Releases what the execution holds, if anything. The call can be repeated, also after a
    /// restart. An execution can end while [`Workspaces::admit`] still runs for it: then this comes
    /// at once, and again after an `Ok`.
    async fn release(&self, offer: &Offer);

    /// `true` once the report of an execution is fixed, before it is sent: the Host may offer the
    /// next work for the same workspace as soon as it has the report. `false` when the worker did
    /// not end at the first try or an execution is stuck, so that nobody waits for it. That is final:
    /// a stuck execution can still get its report.
    fn expect_release(&self, attempt: &AttemptId, soon: bool);
}

/// What admission decided to run.
pub struct Work {
    /// A cancellation waits for the end of its start, see [`Brain::start_unless`].
    pub brain: Arc<dyn Brain>,
    pub launch: Launch,
    pub prompt: String,
    /// Every tool call waits for the Host. This replaces [`Launch::tool_gate`].
    pub host_approves: bool,
    /// With `host_approves`, the brain still decides about its own tools, under the rules of its
    /// user, and gets no gate. The Host approves the calls of [`Self::tools`].
    pub own_rules: bool,
    /// `None` when the model sees no images.
    pub images: Option<Images>,
    /// The execution fails when it is not over this long after its start.
    pub time_limit: Option<Duration>,
    /// The execution completes only with a result that follows it. The agent gets a tool to submit
    /// one, beside [`Launch::mcp_servers`].
    pub result: Option<ResultContract>,
    /// Of the product. The agent gets them like that tool, until the report is fixed.
    pub tools: Option<TaskTools>,
    /// The task owes the Host a message of at most so many bytes, and completes only when the Host
    /// has accepted it. The agent gets a tool to send it.
    pub message: Option<usize>,
    /// A new session begins with it, and the agent gets its tools. [`AgentWorkspaces`] sets it.
    ///
    /// [`AgentWorkspaces`]: crate::workspaces::AgentWorkspaces
    pub memory: Option<Arc<AgentMemory>>,
    /// Preparation record pinned atomically with the offer's claim (`ADR-0015` Decision 5).
    pub prepared_pin: Option<PreparationEntry>,
}

pub(crate) fn prepared_tool_surface(
    tools: Option<&TaskTools>,
    read_only: bool,
) -> Result<(Vec<String>, Digest), OpenError> {
    Servers::tool_surface(tools, read_only)
}

impl Work {
    async fn close_tools(&mut self) {
        if let Some(tools) = self.tools.take() {
            tools.close().await;
        }
    }
}

impl fmt::Debug for Work {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Work")
            .field("brain", self.brain.descriptor())
            .field("host_approves", &self.host_approves)
            .field("own_rules", &self.own_rules)
            .finish_non_exhaustive()
    }
}

/// What a claim can say of its admission.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Admitted {
    pub brain: Descriptor,
    /// See [`Work::host_approves`].
    pub host_approves: bool,
    /// From the start of the admission to its end, with the wait for the home of the agent.
    pub took: Duration,
}

/// Why this device does not run an offer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Declined {
    Unable(Refusal),
    /// The offer seals something, and this device cannot open its input or seal its output. The Host
    /// gets a fixed code, because a reason would have to be sealed too.
    Unopenable(OpenFault),
    /// Nobody can say yet, because the Host did not answer. The offer is asked about again, and until
    /// then it is neither claimed nor declined. The journal has it, also after a restart.
    NotYet,
}

/// Why an execution ended without a turn, beside the reason that its report has.
#[derive(Clone, Debug, PartialEq)]
pub enum NoTurn {
    /// The admission said no.
    Declined(Refusal),
    /// It was claimed, and then its agent could not start.
    NotStarted(TaskFailure),
}

/// Why a report has no bytes. Another report takes its place, and nothing of this one is sent or
/// stored.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum Unsealable {
    /// The device has no key that it may still seal with.
    #[error("no key to seal with")]
    Key,
    /// There is a key, but this report has no sealed form: it is too long, for example.
    #[error("the report has no sealed form")]
    Report,
    /// No request to the Host has room for the report, sealed or not.
    #[error("the report is too long")]
    TooLong,
}

/// An execution whose events have more bytes than this fails. Somebody pays for an agent that never
/// stops talking, and the device holds all of its text until the end. The same as in the TypeScript
/// SDK (`task-runner/constants.ts:10`).
pub const MOST_OUTPUT_BYTES: usize = 64 * 1024 * 1024;

/// No more than this of a tool value counts, because the Host sees no more of it.
const MOST_COUNTED_BYTES: usize = 64 * 1024;

/// The reason of the failure that takes the place of an [`Unsealable::Report`].
pub const REPORT_UNSEALABLE: &str = "terminal_result_unsealable";

/// The reason of the failure that takes the place of an [`Unsealable::TooLong`].
pub const REPORT_TOO_LONG: &str = "terminal_result_too_large";

/// The reason of the failure when the Host refuses the message that the task owes it.
pub const MESSAGE_REFUSED: &str = "the Host refused the message of the agent";

/// How the reason begins when a turn ends without the result that [`Work::result`] asks for.
pub const RESULT_NOT_SUBMITTED: &str = "result_not_submitted";

/// How many steps of its usage a report has room for.
pub const MOST_USAGES: usize = 256;

/// What the agent did for an execution until its report was fixed.
#[derive(Clone, Debug, PartialEq)]
pub struct Turn {
    /// Provider-reported identity covering this complete turn, when the brain confirmed one.
    pub response_model: Option<byok_brain::ResponseModel>,
    pub session: SessionRef,
    /// Everything that the agent said. Only a completed execution has a whole answer here.
    pub text: String,
    /// The part of it after the last tool call, which is the answer without the talk on the way.
    pub reply: String,
    /// Each [`Event::Usage`] in its order, up to [`MOST_USAGES`].
    pub usages: Vec<Usage>,
    /// The last one of all, which the list may no longer hold.
    pub last_usage: Option<Usage>,
    /// The list has not all of them.
    pub more_usages: bool,
    /// See [`Descriptor::usage_per_request`].
    pub usage_per_request: bool,
    /// When the device began to start the agent.
    pub began: Instant,
    /// Why the turn failed. `None` when it did not, or when the device ended it.
    pub failure: Option<FailureClass>,
    /// See [`Workspaces::memory_evidence`]. Empty too when a cancellation or the limit of time ended
    /// the turn, because that report does not require proof of the end of the agent.
    pub memory: MemoryEvidence,
    /// A completed execution has it when [`Work::result`] asks for one.
    pub document: Option<ResultDocument>,
    /// Latest provider rate-limit snapshot emitted during this turn.
    pub last_rate_limits: Option<byok_brain::RateLimits>,
    /// `(body_sha256, initial_prompt_tokens, max_prompt_tokens)` for prepared executions (`ADR-0015`).
    pub prepared_observation: Option<(String, u64, u64)>,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct MemoryEvidence {
    /// Since the admission. Only a reader of the home has it.
    pub change: Option<MemoryChange>,
    /// The size of a `MEMORY.md` that a writer left too large for the next session.
    pub over_limit: Option<u64>,
}

/// An [`Event::Usage`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Usage {
    pub input_tokens: Option<u64>,
    pub output_tokens: Option<u64>,
    pub cache_read_tokens: Option<u64>,
    pub cache_write_tokens: Option<u64>,
}

/// Where messages to the coordinator go. No call may wait for the coordinator.
pub trait Outbox: Send + Sync {
    /// Makes the bytes of the report that `execution` has. A timeout may be encoded again with
    /// final usage before the first send. All deliveries replay identical stored bytes.
    /// `offer` is the stored content of the offer: a report is sealed for the terms in it, and
    /// after a restart nobody else has them. `turn` is `None` when no session was opened since the
    /// device started. A completed execution always has one. `cancel_reason` is that of the cancellation
    /// that fixed the report.
    ///
    /// When the execution seals its output, these bytes are sealed. After an error it gets another
    /// report.
    fn encode(
        &self,
        execution: &Execution,
        offer: &str,
        turn: Option<&Turn>,
        no_turn: Option<&NoTurn>,
        cancel_reason: Option<&str>,
    ) -> Result<String, Unsealable>;

    /// Makes the bytes of a report that is no more than a closed code. In an execution that seals its
    /// output they are not sealed, so this gets nothing of the agent and needs no key.
    fn encode_closed(&self, execution: &Execution, offer: &str) -> String;

    /// Asks the Host whether the agent may make a call. After an error the Host does not know the
    /// question, and the agent may not. `offer` is as in [`Self::encode`].
    fn ask(
        &self,
        attempt: &AttemptId,
        offer: &str,
        approval: ApprovalId,
        call: ToolCall,
    ) -> Result<(), Unsealable>;

    /// Makes the bytes of a message that the agent has for the Host. They are stored, so this
    /// happens once. `offer` is the stored content of the offer, which asks for the message. `None`
    /// when the Host cannot take it, for example because the brain gave its session a name that
    /// is too long.
    fn encode_message(
        &self,
        attempt: &AttemptId,
        offer: &str,
        session: &SessionRef,
        message: &MessageId,
        body: &str,
    ) -> Option<String>;

    /// Delivers in order, and repeats until the coordinator answers. Whatever a message of the
    /// coordinator causes to be sent comes here before that message is acknowledged.
    fn send(&self, attempt: &AttemptId, outgoing: Outgoing);
}

#[derive(Clone, Debug, PartialEq)]
pub enum Outgoing {
    Execution {
        message: Message,
        /// The stored content of the offer.
        offer: String,
        /// The stored bytes of a [`Message::Say`] or [`Message::Settle`].
        bytes: Option<String>,
        /// With a [`Message::Claim`], unless it goes out again after the start of the work or of
        /// the device.
        admitted: Option<Admitted>,
    },
    /// What the agent does. The first one can come before the [`Message::Start`], and the last one
    /// after the report. It may be lost.
    Event(Event),
    TellHost {
        approval: ApprovalId,
        allowed: bool,
    },
    RefuseSteer {
        /// [`Steer::message`].
        message: String,
        /// [`Steer::sealed`].
        sealed: Option<Uuid>,
        cause: NotSteered,
    },
}

/// Text for a running turn.
#[derive(Clone, Debug, PartialEq)]
pub struct Steer {
    /// The id of the message that brought it.
    pub message: String,
    /// The id of a steer that came sealed.
    pub sealed: Option<Uuid>,
    pub text: String,
    pub images: Option<InputImages>,
}

/// The message has not taken effect, or nobody knows. The coordinator must send it again.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("the message is not acknowledged")]
pub struct Unacknowledged;

/// Local evidence about the worker of a particular attempt, independent of its result.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WorkerCleanup {
    /// No stop has been requested, the evidence expired, or a restart is needed.
    Unknown,
    /// The kernel revoked the tools. The worker or its workspace may still be held.
    Pending,
    /// The kernel accepted the stop proof and the workspace has been returned.
    Reclaimed,
}

/// The executions of one installation. The methods take what the coordinator says.
///
/// [`Self::offer`], [`Self::cancel`], [`Self::steer`], [`Self::host_decided`] and
/// [`Self::message_decided`] put the message into the queue of its execution when they are polled for
/// the first time, before they wait for anything. So the messages keep the order of these first
/// polls, and a call that is dropped after its first poll still takes effect.
#[derive(Clone)]
pub struct Executions(Arc<Shared>);

impl fmt::Debug for Executions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Executions").finish_non_exhaustive()
    }
}

async fn authorize_gateway_tool(at: &At, call: &ToolCall) -> Verdict {
    let tools = lock(&at.shared.parts)
        .active
        .get(&at.attempt)
        .and_then(|active| active.tools.upgrade());
    let Some(tools) = tools else {
        return execution_ended();
    };
    tools.request(call, Caller::ProductMcp).await
}

impl Executions {
    /// Observe one attempt on this installation. Subscribe after it starts or when its report
    /// arrives. Read the initial value before waiting for changes. A closed channel retains its
    /// last value. No result, session reference or thread action can establish reclamation.
    ///
    /// Fresh lookups after a restart or eviction return Unknown. A remote Host has no such
    /// evidence. Never carry a subscription across attempts of the same thread.
    pub fn worker_cleanup(&self, attempt: &AttemptId) -> watch::Receiver<WorkerCleanup> {
        let parts = lock(&self.0.parts);
        if let Some(sender) = parts.cleanup.get(attempt) {
            return sender.subscribe();
        }
        let status = if parts.reclaimed.contains(attempt) {
            WorkerCleanup::Reclaimed
        } else {
            WorkerCleanup::Unknown
        };
        watch::channel(status).1
    }

    /// Reads this installation's toolset results for a live attempt. The index starts
    /// when the worker is requested and is removed on revocation. Nothing is journaled.
    pub fn mcp_observations(&self, attempt: &AttemptId) -> Option<McpObservations> {
        let index = lock(&self.0.parts)
            .active
            .get(attempt)?
            .observations
            .clone();
        Some(index.snapshot())
    }

    /// Ask the Host about one authenticated product MCP call without taking over native tools.
    /// The caller must verify the attempt and supply a redacted description. Dropping the wait
    /// withdraws this request, including when it has not reached the head of the queue.
    pub async fn request_mcp_approval(&self, attempt: &AttemptId, summary: &str) -> Verdict {
        const NAME: &str = "MCP";
        if summary.trim().is_empty()
            || summary.len() > crate::tasks::MOST_SUMMARY_BYTES - NAME.len() - 1
        {
            return Verdict::Deny {
                reason: "invalid MCP approval summary".into(),
            };
        }
        let tools = lock(&self.0.parts)
            .active
            .get(attempt)
            .and_then(|active| active.tools.upgrade());
        let Some(tools) = tools else {
            return execution_ended();
        };
        let call = ToolCall {
            name: NAME.into(),
            arguments: summary.into(),
        };
        tools.request(&call, Caller::ProductMcp).await
    }

    /// Recovers every execution of the journal, before anything else can reach it. Nothing is
    /// recovered when one of them cannot be read.
    ///
    /// `homes` proves that no worker of these executions is left, and that no other device uses the
    /// journal, which belongs to the same root.
    pub async fn open(
        homes: Homes,
        journal: Arc<dyn Journal>,
        workspaces: Arc<dyn Workspaces>,
        outbox: Arc<dyn Outbox>,
    ) -> Result<Self, StoreError> {
        let stored = journal.executions().await?;
        let old = forgettable(&stored, REMEMBERED);
        if !old.is_empty() {
            journal.remove(&old).await?;
        }
        let shared = Arc::new(Shared {
            homes,
            journal,
            workspaces,
            outbox,
            gateway: OnceCell::new(),
            parts: Mutex::default(),
            part_ended: Notify::new(),
            stops: watch::Sender::new(false),
            trouble: watch::Sender::default(),
        });
        // Nothing is held for one that has ended, because this process is new.
        for execution in stored.iter().filter(|execution| !execution.has_ended()) {
            shared.give(&execution.offer().attempt, Given::from(Input::Recover));
        }
        Ok(Self(shared))
    }

    /// Ends the work of every execution, because the device stops. When it returns, no worker is
    /// left but those of [`Homes::restart_needed`], not even one that an admission asked, and the
    /// outbox has the reports. It waits for a worker that is not proven ended yet, so limit the time.
    ///
    /// From its first poll on no offer is taken, so the Host keeps it. An offer without a claim stays
    /// in the journal for the next start.
    pub async fn stop(&self) {
        let shared = &self.0;
        shared.stops.send_replace(true);
        loop {
            let mut ended = pin!(shared.part_ended.notified());
            ended.as_mut().enable();
            let is_stuck = |attempt: &AttemptId| shared.homes.restart().is_stuck(attempt);
            if lock(&shared.parts).are_over(is_stuck) {
                return;
            }
            ended.await;
        }
    }

    /// The latest reason why a write or a stop has to be repeated. Every failure is a change. What
    /// is not tried again is in [`Homes::restart_needed`].
    pub fn trouble(&self) -> watch::Receiver<String> {
        self.0.trouble.subscribe()
    }

    /// `content` is stored for [`Workspaces::admit`]. Nothing that must not be in a file may be in
    /// it.
    ///
    /// Queued by its first poll, see [`Executions`].
    pub async fn offer(&self, offer: Offer, content: String) -> Result<(), Unacknowledged> {
        let attempt = offer.attempt.clone();
        let given = Given {
            content,
            ..Input::Offer(offer).into()
        };
        self.message(&attempt, given).await
    }

    /// Queued by its first poll, see [`Executions`].
    /// The report repeats the reason.
    pub async fn cancel(
        &self,
        attempt: &AttemptId,
        reason: Option<String>,
    ) -> Result<(), Unacknowledged> {
        let given = Given {
            cancel_reason: reason,
            ..Input::Cancel.into()
        };
        self.message(attempt, given).await
    }

    /// A steer that the brain takes or refuses is acknowledged then, not at the end of the turn.
    ///
    /// Queued by its first poll, see [`Executions`].
    pub async fn steer(&self, attempt: &AttemptId, steer: Steer) -> Result<(), Unacknowledged> {
        let sealed = steer.sealed.is_some();
        let given = Given {
            steer: Some(steer),
            ..Input::Steer { sealed }.into()
        };
        self.message(attempt, given).await
    }

    /// Queued by its first poll, see [`Executions`].
    pub async fn host_decided(
        &self,
        attempt: &AttemptId,
        approval: ApprovalId,
        verdict: device::Verdict,
    ) -> Result<(), Unacknowledged> {
        let input = Input::HostDecided { approval, verdict };
        self.message(attempt, input.into()).await
    }

    /// What the Host did with a message of the agent. See [`Input::MessageDecided`].
    ///
    /// Queued by its first poll, see [`Executions`].
    pub async fn message_decided(
        &self,
        attempt: &AttemptId,
        message: Option<MessageId>,
        accepted: bool,
    ) -> Result<(), Unacknowledged> {
        let input = Input::MessageDecided { message, accepted };
        self.message(attempt, input.into()).await
    }

    pub fn claim_accepted(&self, attempt: &AttemptId) {
        self.0.give(attempt, Input::ClaimAccepted.into());
    }

    pub fn claim_refused(&self, attempt: &AttemptId, reason: String) {
        self.0.give(attempt, Input::ClaimRefused { reason }.into());
    }

    /// See [`Input::ReportAnswered`] for the refusals that are not an answer.
    pub fn report_answered(&self, attempt: &AttemptId) {
        self.0.give(attempt, Input::ReportAnswered.into());
    }

    /// See [`Input::ReportTooEarly`].
    pub fn report_too_early(&self, attempt: &AttemptId) {
        self.0.give(attempt, Input::ReportTooEarly.into());
    }

    async fn message(&self, attempt: &AttemptId, given: Given) -> Result<(), Unacknowledged> {
        let (acknowledge, acknowledged) = oneshot::channel();
        let given = Given {
            acknowledge: Some(acknowledge),
            ..given
        };
        self.0.give(attempt, given);
        acknowledged.await.map_err(|_| Unacknowledged)
    }
}

/// The ended ones among the executions that are older than the last `remembered`.
fn forgettable(stored: &[Execution], remembered: usize) -> Vec<AttemptId> {
    let old = &stored[..stored.len().saturating_sub(remembered)];
    let ended = old.iter().filter(|execution| execution.has_ended());
    ended
        .map(|execution| execution.offer().attempt.clone())
        .collect()
}

/// An input, and what the rules do not see of it.
struct Given {
    input: Input,
    /// With [`Input::Offer`].
    content: String,
    /// With [`Input::Steer`].
    steer: Option<Steer>,
    /// With [`Input::Admitted`], and how long that took.
    work: Option<(Work, Duration)>,
    /// Only the time limit asks the event reader for final accounting before encoding.
    drain: Option<watch::Sender<bool>>,
    /// With an [`Input::Fail`] before the first turn.
    no_turn: Option<NoTurn>,
    /// With [`Input::Cancel`].
    cancel_reason: Option<String>,
    /// With [`Input::Say`].
    body: Option<String>,
    /// Dropped when the message has to come again, or when the agent may not say anything.
    acknowledge: Option<oneshot::Sender<()>>,
}

impl From<Input> for Given {
    fn from(input: Input) -> Self {
        Self {
            input,
            content: String::new(),
            steer: None,
            work: None,
            drain: None,
            no_turn: None,
            cancel_reason: None,
            body: None,
            acknowledge: None,
        }
    }
}

fn fail(reason: impl Into<String>, retryable: bool) -> Given {
    let reason = reason.into();
    Input::Fail { reason, retryable }.into()
}

/// After the claim. The next try of a content that is not what the offer says gets the same one.
fn no_image(error: &BlobError) -> Given {
    let reason = format!("an input image cannot be read: {error}");
    let invalid = matches!(error, BlobError::Mismatch | BlobError::TooLong(_));
    let failure = TaskFailure::Brain(BrainFailure::InvalidRequest);
    Given {
        no_turn: invalid.then_some(NoTurn::NotStarted(failure)),
        ..fail(reason, !invalid)
    }
}

/// After the claim too. The same memory keeps every new session from its start until somebody changes
/// it, for example in a task whose offer has `agentMemory: "none"`.
fn no_memory(error: &Unusable) -> Given {
    let refusal = error.start_refusal();
    Given {
        no_turn: refusal.map(|refusal| NoTurn::NotStarted(TaskFailure::MemoryStart(refusal))),
        ..fail(
            format!("the task cannot start with `MEMORY.md`: {error}"),
            refusal.is_none(),
        )
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Returns when it is `true`, or when nobody can say so any more.
async fn until(is_true: &mut watch::Receiver<bool>) {
    let _ = is_true.wait_for(|is_true| *is_true).await;
}

/// What of the executions runs, or can still start something.
#[derive(Default)]
struct Parts {
    active: BTreeMap<AttemptId, Active>,
    cleanup: BTreeMap<AttemptId, watch::Sender<WorkerCleanup>>,
    reclaimed: VecDeque<AttemptId>,
    /// At most one for an execution. It removes itself under the lock, when nothing waits.
    tasks: BTreeMap<AttemptId, mpsc::UnboundedSender<Given>>,
    /// How many admissions go on. The task of an execution does not wait for its own.
    admissions: usize,
}

struct Active {
    observations: Index,
    // Tools owns an At, which holds this installation.
    tools: Weak<Tools>,
}

impl Parts {
    /// A stuck execution ends only with this process.
    fn are_over(&self, is_stuck: impl Fn(&AttemptId) -> bool) -> bool {
        self.tasks.keys().all(is_stuck) && self.admissions == 0
    }
}

/// Counts an admission until it is dropped, also by a panic.
struct Admitting(Arc<Shared>);

impl Admitting {
    fn new(shared: &Arc<Shared>) -> Self {
        lock(&shared.parts).admissions += 1;
        Self(shared.clone())
    }
}

impl Drop for Admitting {
    fn drop(&mut self) {
        lock(&self.0.parts).admissions -= 1;
        self.0.part_ended.notify_waiters();
    }
}

struct Shared {
    /// Keeps the lock of the device for as long as a worker may live.
    homes: Homes,
    journal: Arc<dyn Journal>,
    workspaces: Arc<dyn Workspaces>,
    outbox: Arc<dyn Outbox>,
    /// Opened for the first execution that needs it.
    gateway: OnceCell<Gateway>,
    parts: Mutex<Parts>,
    part_ended: Notify,
    /// Becomes `true` once, in [`Executions::stop`].
    stops: watch::Sender<bool>,
    trouble: watch::Sender<String>,
}

impl Shared {
    /// The queue has no bound of its own: a worker gives few facts, and everything else waits for
    /// an answer.
    fn give(self: &Arc<Self>, attempt: &AttemptId, given: Given) {
        let mut parts = lock(&self.parts);
        let begins = matches!(given.input, Input::Offer(_) | Input::Admitted(_));
        if begins && *self.stops.borrow() {
            return;
        }
        let task = parts.tasks.entry(attempt.clone()).or_insert_with(|| {
            let (task, inputs) = mpsc::unbounded_channel();
            let at = At {
                shared: self.clone(),
                attempt: attempt.clone(),
            };
            at.spawn(at.clone().run(inputs));
            task
        });
        // This fails only after a panic of the task, and then nothing is acknowledged.
        let _ = task.send(given);
    }

    /// Refuses to resume a session whose tools have changed: its whole history would cost the full
    /// price again. The Host hears it before the claim and can begin another session.
    async fn same_tools(&self, at: &At, work: &Work) -> Result<(), Declined> {
        let Some(session) = &work.launch.resume else {
            return Ok(());
        };
        let began_with = loop {
            match self.journal.session_tools(&session.0).await {
                Ok(tools) => break tools,
                Err(error) => self.again(error).await,
            }
        };
        let refusal = match Servers::new(at, work).digest() {
            Ok(tools) if tools == began_with => return Ok(()),
            Ok(_) => Refusal::lost_session("the session began with other tools"),
            Err(error) => Refusal {
                reason: error.to_string(),
                code: None,
                cause: None,
                retryable: false,
            },
        };
        Err(Declined::Unable(refusal))
    }

    async fn serve(
        &self,
        servers: &Servers,
        of_served: Option<Arc<dyn ToolGate>>,
        key: Option<&ProviderKey>,
        search_keys: &SearchKeys,
    ) -> Result<Vec<Serving>, OpenError> {
        if servers.is_empty() {
            return Ok(Vec::new());
        }
        let open = || Gateway::open_in(&self.homes, Limits::default());
        let gateway = self.gateway.get_or_try_init(open).await;
        let gateway = gateway.map_err(|error| OpenError::Failed(error.to_string()))?;
        let servings = servers.open(gateway, of_served.as_ref())?;
        let key = key.map(ProviderKey::expose);
        let addresses = servings.iter().map(Serving::secret);
        servers.keep_back(
            key.into_iter()
                .chain(search_keys.secrets())
                .chain(addresses),
        );
        Ok(servings)
    }

    async fn commit(&self, entry: &Entry, pinned_preparation: Option<&PreparationEntry>) {
        while let Err(error) = match pinned_preparation {
            Some(preparation) => {
                self.journal
                    .commit_with_preparation(entry, preparation)
                    .await
            }
            None => self.journal.commit(entry).await,
        } {
            self.again(error).await;
        }
    }

    async fn again(&self, error: impl fmt::Display) {
        self.trouble.send_replace(error.to_string());
        sleep(AGAIN).await;
    }
}

/// One execution of the installation.
#[derive(Clone)]
struct At {
    shared: Arc<Shared>,
    attempt: AttemptId,
}

impl fmt::Debug for At {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.attempt.fmt(f)
    }
}

impl At {
    fn give(&self, given: Given) {
        self.shared.give(&self.attempt, given);
    }

    /// The execution stays as it is until the device restarts. Nothing is tried again, acknowledged
    /// or released in its place.
    fn stuck(&self, why: Stuck) {
        let observer = lock(&self.shared.parts).cleanup.remove(&self.attempt);
        if let Some(sender) = observer {
            sender.send_replace(WorkerCleanup::Unknown);
        }
        self.shared.workspaces.expect_release(&self.attempt, false);
        let attempt = self.attempt.clone();
        let cause = RestartNeeded::ExecutionStuck { attempt, why };
        self.shared.homes.restart().need(cause);
        self.shared.part_ended.notify_waiters();
    }

    /// Runs a part of the execution. Nobody waits for it, so this reports its panic.
    fn spawn(&self, part: impl Future<Output = ()> + Send + 'static) {
        let part = tokio::spawn(part);
        let at = self.clone();
        tokio::spawn(async move {
            if part.await.is_err() {
                at.stuck(Stuck::Panicked);
            }
        });
    }

    fn refuse_steer(&self, message: String, sealed: Option<Uuid>, cause: NotSteered) {
        let refusal = Outgoing::RefuseSteer {
            message,
            sealed,
            cause,
        };
        self.shared.outbox.send(&self.attempt, refusal);
    }

    async fn run(self, mut inputs: mpsc::UnboundedReceiver<Given>) {
        let entry = loop {
            match self.shared.journal.load(&self.attempt).await {
                Ok(entry) => break entry,
                Err(error) => self.shared.again(error).await,
            }
        };
        let mut task = Task {
            at: self,
            entry,
            work: None,
            worker: None,
        };
        let mut stops = task.at.shared.stops.subscribe();
        let mut is_told = false;
        loop {
            let is_working = task.work.is_some() || task.worker.is_some();
            let given = tokio::select! {
                biased;
                // First, because it can be the end of the work.
                given = inputs.recv() => match given {
                    Some(given) => given,
                    None => return,
                },
                () = until(&mut stops), if is_working && !is_told => {
                    is_told = true;
                    // An agent that was started may have done something.
                    fail("the device was stopped", task.worker.is_none())
                }
            };
            task.take(given).await;
            if task.work.is_none() && task.worker.is_none() {
                let mut parts = lock(&task.at.shared.parts);
                if inputs.is_empty() {
                    parts.tasks.remove(&task.at.attempt);
                    task.at.shared.part_ended.notify_waiters();
                    return;
                }
            }
        }
    }
}

struct Task {
    at: At,
    /// What the journal holds.
    entry: Option<Entry>,
    /// Between the admission and the start.
    work: Option<(Work, Duration)>,
    /// Between the start and the proof that it ended.
    worker: Option<Worker>,
}

struct Worker {
    // Serving handles drain on turn completion, before the kernel asks for stop proof.
    stdio: Vec<Arc<StdioTaskTools>>,
    tools: Arc<Tools>,
    /// To the tools of the product.
    right: Option<TaskRight>,
    /// The report is fixed, so nothing more has to start.
    ended: watch::Sender<bool>,
    /// The Host accepted what the agent said.
    accepted: watch::Sender<bool>,
    started: watch::Receiver<Option<Started>>,
    steers: mpsc::UnboundedSender<Waiting>,
}

/// The other ends of a [`Worker`].
struct Reins {
    ended: watch::Receiver<bool>,
    accepted: watch::Receiver<bool>,
    started: watch::Sender<Option<Started>>,
    steers: mpsc::UnboundedReceiver<Waiting>,
    draining: watch::Receiver<bool>,
}

/// A steer, and how to acknowledge it.
type Waiting = (Steer, Option<oneshot::Sender<()>>);

/// Shared shutdown handle for all gateway servers opened by one execution so both normal completion
/// and `stop_worker` wait until every stdio MCP server process tree is proven ended.
#[derive(Clone, Default)]
struct OpenedServers(Arc<tokio::sync::Mutex<Vec<Serving>>>);

impl OpenedServers {
    fn new(served: Vec<Serving>) -> Self {
        Self(Arc::new(tokio::sync::Mutex::new(served)))
    }

    async fn close_all(&self) {
        let mut guard = self.0.lock().await;
        for serving in guard.drain(..) {
            serving.close().await;
        }
    }
}

#[derive(Clone)]
enum Started {
    Open(Arc<dyn Control>, Arc<Mutex<Turn>>, OpenedServers),
    /// The start failed, and nothing of it runs.
    Nothing,
    /// The start failed, and nothing in this process can prove that it left nothing behind.
    Unproven(StillRunning),
}

impl Worker {
    /// The time limit won the input queue. The event reader can still account for usage
    /// flushed on shutdown. A timeout here is never proof of cleanup for StopWorker.
    async fn drain_usage(&self, drain: watch::Sender<bool>, shared: &Shared, entry: &mut Entry) {
        let Some(Started::Open(control, turn, _)) = self.started.borrow().clone() else {
            return;
        };
        if drain.send(true).is_err() {
            return;
        }
        let _ = tokio::time::timeout(byok_brain::pipe::CLOSE_WITHIN, async {
            let _ = control.interrupt().await;
            let _ = control.close().await;
            drain.closed().await;
        })
        .await;

        // A crash before this commit replays the original timeout. No report has yet been
        // sent. If the final usage cannot be sealed, keep the already sealed report.
        let updated = {
            let turn = lock(&turn);
            if turn.last_usage.is_none() {
                return;
            }
            shared
                .outbox
                .encode(&entry.execution, &entry.offer, Some(&turn), None, None)
        };
        match updated {
            Ok(bytes) => {
                entry.report = Some(bytes);
                shared.commit(entry, None).await;
            }
            Err(error) => {
                shared
                    .trouble
                    .send_replace(format!("cannot encode final timeout usage: {error:?}"));
            }
        }
    }

    fn turn(&self) -> Option<Arc<Mutex<Turn>>> {
        match &*self.started.borrow() {
            Some(Started::Open(_, turn, _)) => Some(turn.clone()),
            Some(Started::Nothing | Started::Unproven(_)) | None => None,
        }
    }
}

impl Task {
    async fn take(&mut self, given: Given) {
        let Given {
            input,
            content,
            mut steer,
            mut work,
            mut drain,
            no_turn,
            cancel_reason,
            body,
            mut acknowledge,
        } = given;
        let message = match (&input, body) {
            (Input::Say(message), Some(body)) => match self.encode_message(message, &body) {
                Some(bytes) => Some(bytes),
                None => return,
            },
            _ => None,
        };
        let (decision, report) = self.decide(
            input,
            &content,
            no_turn.as_ref(),
            cancel_reason.as_deref(),
            &mut drain,
        );
        let effects = match decision {
            Decision::Commit { next, effects } => {
                let pinned = if matches!(next.phase(), Phase::Claiming { .. }) {
                    work.as_mut().and_then(|(w, _)| w.prepared_pin.take())
                } else {
                    None
                };
                self.persist(next, content, report, message, pinned).await;
                if work.is_some() {
                    self.work = work;
                }
                effects
            }
            Decision::Keep { effects } | Decision::Refuse { effects, .. } => {
                if let Some((mut unused, _)) = work {
                    unused.close_tools().await;
                }
                effects
            }
        };
        let at = &self.at;
        let shared = &at.shared;
        for effect in effects {
            match effect {
                // Done above, so that nothing here can run without it.
                Effect::Persist => {}
                Effect::Acknowledge => {
                    if let Some(acknowledge) = acknowledge.take() {
                        let _ = acknowledge.send(());
                    }
                }
                Effect::Admit => {
                    let Entry {
                        execution, offer, ..
                    } = self.stored();
                    let admission = admit(at.clone(), execution.offer().clone(), offer.clone());
                    let admitting = Admitting::new(shared);
                    at.spawn(async move {
                        admission.await;
                        drop(admitting);
                    });
                }
                Effect::Send(message) => {
                    let stored = self.stored();
                    let bytes = match &message {
                        Message::Settle { .. } => stored.report.clone(),
                        Message::Say(_) => stored.message.clone(),
                        Message::Claim { .. } | Message::Start => None,
                    };
                    let admitted = match &message {
                        Message::Claim { .. } => self.work.as_ref(),
                        Message::Say(_) | Message::Settle { .. } | Message::Start => None,
                    };
                    let admitted = admitted.map(|(work, took)| Admitted {
                        brain: Descriptor {
                            images: work.images.is_some(),
                            ..work.brain.descriptor().clone()
                        },
                        host_approves: work.host_approves,
                        took: *took,
                    });
                    let is_said = matches!(message, Message::Say(_));
                    let outgoing = Outgoing::Execution {
                        message,
                        offer: stored.offer.clone(),
                        bytes,
                        admitted,
                    };
                    shared.outbox.send(&at.attempt, outgoing);
                    // The agent waits for this. After a restart nobody does.
                    if is_said && let Some(acknowledge) = acknowledge.take() {
                        let _ = acknowledge.send(());
                    }
                }
                Effect::StartWorker => {
                    let Some((mut work, _)) = self.work.take() else {
                        unreachable!("a claim from before a restart is never started")
                    };
                    let servers = Servers::new(at, &work);
                    let (right, stdio) = work
                        .tools
                        .take()
                        .map(|tools| (Some(tools.right), tools.stdio))
                        .unwrap_or_default();
                    let tools = Arc::new(Tools {
                        at: at.clone(),
                        own: servers.own_tools(),
                        calls: Mutex::default(),
                    });
                    let mut parts = lock(&shared.parts);
                    parts.cleanup.insert(
                        at.attempt.clone(),
                        watch::Sender::new(WorkerCleanup::Unknown),
                    );
                    parts.active.insert(
                        at.attempt.clone(),
                        Active {
                            observations: servers.index.clone(),
                            tools: Arc::downgrade(&tools),
                        },
                    );
                    drop(parts);
                    let (sender, started) = watch::channel(None);
                    let (steers, queue) = mpsc::unbounded_channel();
                    let (ended, end) = watch::channel(false);
                    let (accepted, acceptance) = watch::channel(false);
                    let tools_of = tools.clone();
                    let (drain, draining) = watch::channel(false);
                    if let Some(limit) = work.time_limit {
                        at.spawn(end_after(at.clone(), limit, end.clone(), drain));
                    }
                    let reins = Reins {
                        draining,
                        ended: end,
                        accepted: acceptance,
                        started: sender,
                        steers: queue,
                    };
                    at.spawn(run_worker(at.clone(), work, tools_of, servers, reins));
                    self.worker = Some(Worker {
                        stdio,
                        tools,
                        right,
                        ended,
                        accepted,
                        started,
                        steers,
                    });
                }
                Effect::RevokeTools => {
                    let observer = {
                        let mut parts = lock(&shared.parts);
                        parts.active.remove(&at.attempt);
                        parts.cleanup.get(&at.attempt).cloned()
                    };
                    if let Some(sender) = observer {
                        sender.send_replace(WorkerCleanup::Pending);
                    }
                    shared.workspaces.expect_release(&at.attempt, true);
                    if let Some(worker) = &mut self.worker {
                        worker.right = None;
                        worker.ended.send_replace(true);
                        worker.tools.revoke();
                        if let Some(drain) = drain.take()
                            && let Some(entry) = self.entry.as_mut()
                        {
                            worker.drain_usage(drain, shared, entry).await;
                        }
                    }
                }
                Effect::StopWorker => {
                    let (started, stdio) = self
                        .worker
                        .as_ref()
                        .map(|worker| (Some(worker.started.clone()), worker.stdio.clone()))
                        .unwrap_or_default();
                    at.spawn(stop_worker(at.clone(), started, stdio));
                }
                Effect::ReleaseWorkspace => {
                    if let Some((mut work, _)) = self.work.take() {
                        work.close_tools().await;
                    }
                    self.worker = None;
                    let offer = self.stored().execution.offer();
                    shared.workspaces.release(offer).await;
                    let mut parts = lock(&shared.parts);
                    // Declines and recovered reports may release a workspace without a worker
                    // in this process. They do not establish a new observation.
                    if let Some(sender) = parts.cleanup.remove(&at.attempt) {
                        if parts.reclaimed.len() >= REMEMBERED {
                            parts.reclaimed.pop_front();
                        }
                        parts.reclaimed.push_back(at.attempt.clone());
                        drop(parts);
                        sender.send_replace(WorkerCleanup::Reclaimed);
                    }
                }
                Effect::AskHost { approval, .. } => {
                    let call = self.worker.as_ref().and_then(|w| w.tools.call(&approval));
                    if let Some(call) = call {
                        let offer = &self.stored().offer;
                        let asked = shared
                            .outbox
                            .ask(&at.attempt, offer, approval.clone(), call);
                        if let Err(error) = asked {
                            let reason = format!("the Host cannot be asked: {error}");
                            let verdict = device::Verdict::Deny { reason };
                            at.give(Input::HostDecided { approval, verdict }.into());
                        }
                    }
                }
                Effect::TellHost { approval, allowed } => {
                    let outgoing = Outgoing::TellHost { approval, allowed };
                    shared.outbox.send(&at.attempt, outgoing);
                }
                Effect::Answer { approval, verdict } => {
                    if let Some(worker) = &self.worker {
                        worker.tools.answer(&approval, verdict);
                    }
                }
                Effect::Steer => {
                    // The brain may take long to answer, and a cancellation must not wait for it.
                    // So whoever hands the steer over also acknowledges it.
                    if let (Some(worker), Some(steer)) = (&self.worker, steer.take()) {
                        let _ = worker.steers.send((steer, acknowledge.take()));
                    }
                }
                Effect::MessageDecided { accepted } => {
                    if !accepted {
                        // Nobody will read what the agent does now.
                        at.give(fail(MESSAGE_REFUSED, false));
                    } else if let Some(worker) = &self.worker {
                        worker.accepted.send_replace(true);
                    }
                }
                Effect::RefuseSteer(cause) => {
                    if let Some(Steer {
                        message, sealed, ..
                    }) = steer.take()
                    {
                        at.refuse_steer(message, sealed, cause);
                    }
                }
            }
        }
    }

    /// Decides, with the bytes of the report that the decision fixes. When it has none, the input has
    /// not happened, and the device gives a failure in its place.
    fn decide(
        &self,
        input: Input,
        content: &str,
        no_turn: Option<&NoTurn>,
        cancel_reason: Option<&str>,
        drain: &mut Option<watch::Sender<bool>>,
    ) -> (Decision, Option<String>) {
        let current = self.entry.as_ref().map(|entry| &entry.execution);
        let offer = self.entry.as_ref().map_or(content, |entry| &entry.offer);
        let outbox = &self.at.shared.outbox;
        let is_fixed = current.is_some_and(|current| current.report().is_some());
        let decision = decide(current, input);
        let turn = self.worker.as_ref().and_then(Worker::turn);
        let encode = |decision: &Decision, no_turn| match fixed(decision).filter(|_| !is_fixed) {
            Some((next, ending)) if next.offer().seals_output && !ending.is_sealed() => {
                Ok(Some(outbox.encode_closed(next, offer)))
            }
            Some((next, _)) => {
                let turn = turn.as_deref().map(lock);
                outbox
                    .encode(next, offer, turn.as_deref(), no_turn, cancel_reason)
                    .map(Some)
            }
            None => Ok(None),
        };
        let (reason, has_key) = match encode(&decision, no_turn) {
            Ok(report) => return (decision, report),
            Err(Unsealable::TooLong) => (REPORT_TOO_LONG, true),
            Err(Unsealable::Report) => (REPORT_UNSEALABLE, true),
            Err(Unsealable::Key) => (REPORT_UNSEALABLE, false),
        };
        // An encoding failure has its own terminal report, never a usage update.
        *drain = None;
        let (reason, retryable) = (reason.into(), false);
        let mut decision = decide(current, Input::Fail { reason, retryable });
        if has_key && let Ok(report) = encode(&decision, None) {
            return (decision, report);
        }
        // Only an execution that seals its output takes this input. The reason of any other one is
        // that of this device, and may go out as it is.
        if let instead @ Decision::Commit { .. } = decide(current, Input::Unsealable) {
            decision = instead;
        }
        let report = fixed(&decision).map(|(next, _)| outbox.encode_closed(next, offer));
        (decision, report)
    }

    /// `None` also when no agent runs any more.
    fn encode_message(&self, message: &MessageId, body: &str) -> Option<String> {
        let turn = self.worker.as_ref().and_then(Worker::turn)?;
        let session = lock(&turn).session.clone();
        let (outbox, attempt) = (&self.at.shared.outbox, &self.at.attempt);
        outbox.encode_message(attempt, &self.stored().offer, &session, message, body)
    }

    /// Returns when the next state is stored. Until then the input has not happened.
    async fn persist(
        &mut self,
        execution: Execution,
        content: String,
        report: Option<String>,
        message: Option<String>,
        pinned_preparation: Option<PreparationEntry>,
    ) {
        let shared = &self.at.shared;
        let entry = match self.entry.take() {
            // The bytes are made once: a write that failed may have reached the disk.
            Some(entry) => Entry {
                execution,
                report: entry.report.or(report),
                message: entry.message.or(message),
                ..entry
            },
            None => Entry {
                execution,
                offer: content,
                report,
                message,
            },
        };
        shared.commit(&entry, pinned_preparation.as_ref()).await;
        self.entry = Some(entry);
    }

    fn stored(&self) -> &Entry {
        let Some(entry) = &self.entry else {
            unreachable!("the kernel asks this only for an execution that it knows")
        };
        entry
    }
}

/// The execution whose report is fixed when this is stored.
fn fixed(decision: &Decision) -> Option<(&Execution, &Ending)> {
    let Decision::Commit { next, .. } = decision else {
        return None;
    };
    match next.phase() {
        Phase::Ending(ending) => Some((next, ending)),
        Phase::Received
        | Phase::Claiming { .. }
        | Phase::Starting { .. }
        | Phase::Running { .. }
        | Phase::Ended { .. } => None,
    }
}

/// Stands for the tools of all servers of a session, in the order in which it has them. `None` when it
/// has none.
fn of_session<'a>(digests: impl Iterator<Item = &'a Digest>) -> Option<Digest> {
    let digests: Vec<_> = digests.map(Digest::as_str).collect();
    Digest::new(digests.join(" ")).ok()
}

async fn admit(at: At, offer: Offer, content: String) {
    let start = Instant::now();
    let mut stops = at.shared.stops.subscribe();
    let mut tries = 0;
    let admitted = loop {
        match at.shared.workspaces.admit(&offer, &content).await {
            Err(Declined::NotYet) => {}
            // An error releases what the admission holds, because it ends the execution.
            Ok(mut work) => match at.shared.same_tools(&at, &work).await {
                Ok(()) => break Ok(work),
                Err(declined) => {
                    work.close_tools().await;
                    break Err(declined);
                }
            },
            Err(declined) => break Err(declined),
        }
        tokio::select! {
            // The next start asks again.
            () = until(&mut stops) => return,
            () = sleep(pause(tries)) => tries += 1,
        }
        let entry = at.shared.journal.load(&at.attempt).await;
        if matches!(entry, Ok(Some(entry)) if entry.execution.report().is_some()) {
            // Cancelled in the meantime.
            return;
        }
    };
    at.give(match admitted {
        Ok(work) => {
            let brain = work.brain.descriptor();
            let runner = device::Runner {
                executor: brain.id.clone(),
                steer: brain.steer,
            };
            Given {
                work: Some((work, start.elapsed())),
                ..Input::Admitted(runner).into()
            }
        }
        Err(Declined::Unable(refusal)) => {
            let given = fail(refusal.reason.clone(), refusal.retryable);
            Given {
                no_turn: Some(NoTurn::Declined(refusal)),
                ..given
            }
        }
        Err(Declined::Unopenable(fault)) if offer.seals_input || offer.seals_output => {
            Input::Unopenable(fault).into()
        }
        // The kernel refuses that input when nothing is sealed, and the Host would never hear.
        Err(Declined::Unopenable(fault)) => fail(fault.code(), false),
        Err(Declined::NotYet) => unreachable!("it was asked about again"),
    });
}

async fn end_after(
    at: At,
    limit: Duration,
    mut ended: watch::Receiver<bool>,
    drain: watch::Sender<bool>,
) {
    tokio::select! {
        () = until(&mut ended) => {}
        () = sleep(limit) => at.give(Given {
            drain: Some(drain),
            ..fail(format!("resource limit exceeded: maxDurationMs of {}", limit.as_millis()), false)
        }),
    }
}

/// Opens the session, runs its one turn and reports the end. [`stop_worker`] closes it.
async fn run_worker(at: At, work: Work, gate: Arc<Tools>, servers: Servers, reins: Reins) {
    let Reins {
        draining,
        mut ended,
        mut accepted,
        started,
        steers,
    } = reins;
    let Work {
        brain,
        mut launch,
        prompt,
        host_approves,
        own_rules,
        images,
        time_limit: _,
        result: _,
        tools: _,
        message: _,
        memory,
        prepared_pin: _,
    } = work;
    let is_prepared = launch.prepared.is_some();
    let prepared_digest = launch
        .prepared
        .as_ref()
        .map(|prepared| prepared.expected_request_body_sha256.clone());
    let prepared_context_tokens = launch
        .provider
        .as_ref()
        .map(|provider| provider.context_tokens);
    let began = Instant::now();
    let usage_per_request = brain.descriptor().usage_per_request;
    let mut of_served = None;
    if host_approves && own_rules {
        of_served = Some(Arc::new(Served(gate)) as Arc<dyn ToolGate>);
    } else if host_approves {
        launch.tool_gate = Some(gate);
    }
    let files = async {
        match &images {
            Some(images) => images.files(images.of_prompt.as_ref()).await,
            None => Ok(Vec::new()),
        }
    };
    let files = tokio::select! {
        biased;
        // Its report is fixed, so it hears of no failure.
        () = until(&mut ended) => Ok(Vec::new()),
        files = files => files,
    };
    let opening = match memory.filter(|_| launch.resume.is_none()) {
        Some(memory) => memory.opening().await.map(|opening| opening + "\n\n"),
        // A session that goes on has it already.
        None => Ok(String::new()),
    };
    let input = match (files, opening) {
        (Ok(images), Ok(opening)) => Ok(UserInput {
            text: opening + &prompt,
            images,
        }),
        (Err(error), _) => Err(Box::new(no_image(&error))),
        (_, Err(error)) => Err(Box::new(no_memory(&error))),
    };
    let prompt = match input {
        Ok(prompt) => prompt,
        Err(failed) => {
            servers.close().await;
            at.give(*failed);
            started.send_replace(Some(Started::Nothing));
            return;
        }
    };
    let opened = match at
        .shared
        .serve(
            &servers,
            of_served,
            launch.provider_key.as_ref(),
            &launch.search_keys,
        )
        .await
    {
        Ok(served) => {
            let addresses = served.iter().map(|serving| serving.address().clone());
            launch.mcp_servers.extend(addresses);
            match open_unless(&*brain, launch, ended.clone()).await {
                Ok(session) => Ok((session, served)),
                Err(error) => {
                    for serving in served {
                        serving.close().await;
                    }
                    Err(error)
                }
            }
        }
        Err(error) => {
            servers.close().await;
            Err(error)
        }
    };
    let (
        Session {
            control,
            mut events,
        },
        served,
    ) = match opened {
        Ok(opened) => opened,
        Err(error) => {
            at.give(fail(
                error.to_string(),
                matches!(error, OpenError::Unavailable(_) | OpenError::Failed(_)),
            ));
            started.send_replace(Some(match error {
                OpenError::StillRunning(error) => Started::Unproven(error),
                OpenError::Unsupported(_)
                | OpenError::Missing(_)
                | OpenError::NotResumable(_)
                | OpenError::Unavailable(_)
                | OpenError::Failed(_) => Started::Nothing,
            }));
            return;
        }
    };
    let session_tools_digest = of_session(served.iter().map(Serving::digest));
    let opened_servers = OpenedServers::new(served);
    let session = control.session_ref();
    at.shared
        .workspaces
        .session_opened(&at.attempt, &session)
        .await;
    let turn = Arc::new(Mutex::new(Turn {
        response_model: None,
        session,
        text: String::new(),
        reply: String::new(),
        usages: Vec::new(),
        last_usage: None,
        more_usages: false,
        usage_per_request,
        began,
        failure: None,
        memory: MemoryEvidence::default(),
        document: None,
        last_rate_limits: None,
        prepared_observation: None,
    }));
    started.send_replace(Some(Started::Open(
        control.clone(),
        turn.clone(),
        opened_servers.clone(),
    )));
    // The session opened too late. The agent must not begin, because that costs money.
    if *ended.borrow() {
        opened_servers.close_all().await;
        return;
    }
    // Before the agent reads the tools: later nobody knows what the session began with.
    if let Some(tools) = session_tools_digest {
        let session = control.session_ref();
        let journal = &at.shared.journal;
        while let Err(error) = journal.keep_session_tools(&session.0, &tools).await {
            at.shared.again(error).await;
            if *ended.borrow() {
                opened_servers.close_all().await;
                return;
            }
        }
    }
    if *draining.borrow() {
        return;
    }
    // Before the prompt: a turn can ask for an approval before its prompt has returned.
    at.give(Input::WorkerStarted.into());
    // From here on the agent may have done something, so no failure is retryable.
    if let Err(error) = control.prompt(prompt).await {
        opened_servers.close_all().await;
        return end_turn(&at, &*control, &turn, fail(error.to_string(), false)).await;
    }
    at.spawn(steer_in_order(
        at.clone(),
        control.clone(),
        images,
        steers,
        ended.clone(),
    ));

    let mut output = 0;
    let mut initial_prompt_tokens: Option<u64> = None;
    let mut max_prompt_tokens: u64 = 0;
    let mut missing_input_tokens = false;
    let mut response_model = None;
    let mut invalid_identity = false;
    let mut end = loop {
        let Some(event) = events.recv().await else {
            break None;
        };
        if *draining.borrow() {
            match event {
                Event::TurnEnded(_) => return,
                Event::Usage { .. } | Event::RateLimits(_) | Event::ResponseModel(_) => {}
                Event::Text { .. } | Event::ToolStarted { .. } | Event::ToolEnded { .. } => {
                    continue;
                }
            }
        }
        if response_model.is_some() && !matches!(event, Event::TurnEnded(_)) {
            invalid_identity = true;
        }
        output += weight(&event);
        if output > MOST_OUTPUT_BYTES {
            let reason =
                format!("resource limit exceeded: maxTaskOutputBytes of {MOST_OUTPUT_BYTES}");
            opened_servers.close_all().await;
            return end_turn(&at, &*control, &turn, fail(reason, false)).await;
        }
        match &event {
            Event::Text { delta } => {
                let mut turn = lock(&turn);
                turn.text.push_str(delta);
                turn.reply.push_str(delta);
            }
            Event::Usage {
                input_tokens,
                output_tokens,
                cache_read_tokens,
                cache_write_tokens,
            } => {
                match input_tokens {
                    Some(tokens) => {
                        if initial_prompt_tokens.is_none() {
                            initial_prompt_tokens = Some(*tokens);
                        }
                        max_prompt_tokens = max_prompt_tokens.max(*tokens);
                    }
                    None => missing_input_tokens = true,
                }
                let more = Usage {
                    input_tokens: *input_tokens,
                    output_tokens: *output_tokens,
                    cache_read_tokens: *cache_read_tokens,
                    cache_write_tokens: *cache_write_tokens,
                };
                let mut turn = lock(&turn);
                turn.last_usage = Some(more);
                if turn.usages.len() < MOST_USAGES {
                    turn.usages.push(more);
                } else {
                    turn.more_usages = true;
                }
            }
            Event::ResponseModel(model) => response_model = Some(model.clone()),
            Event::RateLimits(limits) => {
                lock(&turn).last_rate_limits = Some((**limits).clone());
            }
            Event::ToolStarted { .. } | Event::ToolEnded { .. } => lock(&turn).reply.clear(),
            Event::TurnEnded(_) => {}
        }
        let end = match &event {
            Event::TurnEnded(end) => Some(end.clone()),
            Event::Text { .. }
            | Event::ToolStarted { .. }
            | Event::ToolEnded { .. }
            | Event::Usage { .. }
            | Event::ResponseModel(_)
            | Event::RateLimits(_) => None,
        };
        // After the report the Host has no use for it.
        if !*ended.borrow() && !*draining.borrow() {
            at.shared.outbox.send(&at.attempt, Outgoing::Event(event));
        }
        if end.is_some() {
            break end;
        }
    };
    if *draining.borrow() {
        return;
    }
    drop(draining);
    opened_servers.close_all().await;
    if is_prepared {
        match &end {
            Some(TurnEnd::Completed) => {
                if missing_input_tokens || initial_prompt_tokens.is_none() {
                    end = Some(TurnEnd::Failed {
                        message: "usage_unavailable".into(),
                        evidence: Evidence::Structured,
                        class: FailureClass::Unknown,
                    });
                } else if let Some(initial) = initial_prompt_tokens {
                    lock(&turn).prepared_observation = prepared_digest
                        .clone()
                        .map(|digest| (digest, initial, max_prompt_tokens));
                    if prepared_context_tokens
                        .is_some_and(|context_tokens| max_prompt_tokens >= context_tokens)
                    {
                        end = Some(TurnEnd::Failed {
                            message: "context_overflow".into(),
                            evidence: Evidence::Structured,
                            class: FailureClass::InputTooLarge,
                        });
                    }
                }
            }
            Some(TurnEnd::Failed {
                class: FailureClass::InputTooLarge,
                evidence,
                ..
            }) => {
                if !missing_input_tokens && let Some(initial) = initial_prompt_tokens {
                    lock(&turn).prepared_observation = prepared_digest
                        .clone()
                        .map(|digest| (digest, initial, max_prompt_tokens));
                }
                end = Some(TurnEnd::Failed {
                    message: "context_overflow".into(),
                    evidence: *evidence,
                    class: FailureClass::InputTooLarge,
                });
            }
            Some(TurnEnd::Failed { .. } | TurnEnd::Interrupted) | None => {}
        }
    }
    let has_answered = matches!(end, Some(TurnEnd::Completed));
    if let (Some(TurnEnd::Completed), Some(submit)) = (&end, &servers.submit) {
        let document = submit.result();
        if document.is_none() {
            end = Some(TurnEnd::Failed {
                message: format!(
                    "{RESULT_NOT_SUBMITTED}: the turn ended without a result that follows the \
                     contract of the offer"
                ),
                evidence: Evidence::Structured,
                class: FailureClass::OutputSchema,
            });
        }
        lock(&turn).document = document;
    }
    // Also without the result: the user reads the answer, and learns from the report what is missing.
    if has_answered && let Some(message) = &servers.message {
        let answer = {
            let turn = lock(&turn);
            let has_reply = !turn.reply.trim().is_empty();
            (if has_reply { &turn.reply } else { &turn.text }).clone()
        };
        let sent = message.or(&answer).await;
        if matches!(end, Some(TurnEnd::Completed)) {
            match sent {
                Ok(()) => tokio::select! {
                    () = until(&mut accepted) => {}
                    // A refusal, among others. The report is fixed, so nobody needs this end.
                    () = until(&mut ended) => return,
                },
                Err(message) => {
                    end = Some(TurnEnd::Failed {
                        message,
                        evidence: Evidence::Structured,
                        class: FailureClass::Unknown,
                    });
                }
            }
        }
    }
    if matches!(end, Some(TurnEnd::Completed)) && !invalid_identity {
        let mut completed = lock(&turn);
        if !completed.more_usages {
            completed.response_model = response_model;
        }
    }
    lock(&turn).failure = match &end {
        Some(TurnEnd::Failed { class, .. }) => Some(class.clone()),
        None => Some(FailureClass::BrainExited),
        Some(TurnEnd::Completed | TurnEnd::Interrupted) => None,
    };
    let end = match end {
        Some(TurnEnd::Completed) => Input::Completed.into(),
        Some(TurnEnd::Failed { message, .. }) => fail(message, false),
        Some(TurnEnd::Interrupted) => fail("the turn was interrupted", false),
        None => fail("the session ended inside its turn", false),
    };
    end_turn(&at, &*control, &turn, end).await;
}

/// The report says what a reader did to the memory, so for such an execution it waits until no process
/// is left that could still write. [`stop_worker`] tries again when that is not proven.
async fn end_turn(at: &At, control: &dyn Control, turn: &Mutex<Turn>, end: Given) {
    let workspaces = &at.shared.workspaces;
    if !workspaces.watches_memory(&at.attempt) || control.close().await.is_ok() {
        let evidence = workspaces.memory_evidence(&at.attempt).await;
        lock(turn).memory = evidence;
    }
    at.give(end);
}

/// About as many bytes as the Host gets for the event.
fn weight(event: &Event) -> usize {
    /// For the names of its fields.
    const AROUND: usize = 64;
    let tool = |text: &Option<ToolText>| {
        let bytes = match text {
            Some(ToolText::Whole(text)) => text.len(),
            Some(ToolText::Cut { head, tail, .. }) => head.len() + tail.len(),
            None => 0,
        };
        bytes.min(MOST_COUNTED_BYTES)
    };
    AROUND
        + match event {
            Event::Text { delta } => delta.len(),
            Event::ToolStarted { input, .. } => tool(input),
            Event::ToolEnded { output, .. } => tool(output),
            Event::Usage { .. }
            | Event::RateLimits(_)
            | Event::ResponseModel(_)
            | Event::TurnEnded(_) => 0,
        }
}

/// Without a worker of this process there is none: [`Homes`] proves the end of the earlier ones.
async fn stop_worker(
    at: At,
    started: Option<watch::Receiver<Option<Started>>>,
    stdio: Vec<Arc<StdioTaskTools>>,
) {
    if let Some(mut started) = started {
        // Whoever drops a start gets no proof, so this waits for it.
        let started = started.wait_for(Option::is_some).await;
        match started.ok().and_then(|started| started.clone()) {
            Some(Started::Open(control, _, servers)) => {
                if let Err(error) = control.close().await {
                    at.shared.workspaces.expect_release(&at.attempt, false);
                    at.shared.again(error).await;
                    return at.give(Input::StopFailed.into());
                }
                servers.close_all().await;
            }
            Some(Started::Nothing) => {}
            Some(Started::Unproven(error)) => return at.stuck(Stuck::StartNotProven(error)),
            // The start panicked, which was reported then.
            None => return,
        }
    }
    for server in stdio {
        if let Err(error) = server.close_checked().await {
            return at.stuck(Stuck::StartNotProven(error));
        }
    }
    at.give(Input::WorkerStopped.into());
}

/// The images of a steer. While the Host does not answer, the steer waits.
async fn steered(
    images: &Images,
    shown: &InputImages,
    ended: &mut watch::Receiver<bool>,
) -> Result<Vec<PathBuf>, NotSteered> {
    let files = async {
        let mut tries = 0;
        loop {
            match images.files(Some(shown)).await {
                Err(BlobError::Unavailable(_)) => sleep(pause(tries)).await,
                files => return files.map_err(|_| NotSteered::Invalid),
            }
            tries += 1;
        }
    };
    tokio::select! {
        biased;
        () = until(ended) => Err(NotSteered::NotActive),
        files = files => files,
    }
}

/// Hands one steer after the other to the brain, until the worker is gone.
async fn steer_in_order(
    at: At,
    control: Arc<dyn Control>,
    images: Option<Images>,
    mut steers: mpsc::UnboundedReceiver<Waiting>,
    mut ended: watch::Receiver<bool>,
) {
    while let Some((steer, acknowledge)) = steers.recv().await {
        let Steer {
            message,
            sealed,
            text,
            images: shown,
        } = steer;
        let files = match (&images, &shown) {
            (_, None) => Ok(Vec::new()),
            (None, Some(_)) => Err(NotSteered::Unsupported),
            (Some(images), Some(shown)) => steered(images, shown, &mut ended).await,
        };
        let steered = match files {
            Ok(images) => control
                .steer(UserInput { text, images })
                .await
                .map_err(|error| match error {
                    ControlError::Unsupported => NotSteered::Unsupported,
                    ControlError::TooLong => NotSteered::TooLong,
                    ControlError::NotRunning | ControlError::Busy | ControlError::Closed => {
                        NotSteered::NotActive
                    }
                }),
            Err(cause) => Err(cause),
        };
        if let Err(cause) = steered {
            at.refuse_steer(message, sealed, cause);
        }
        if let Some(acknowledge) = acknowledge {
            let _ = acknowledge.send(());
        }
    }
}

/// The tool calls of a worker that wait for the Host.
#[derive(Debug)]
struct Tools {
    at: At,
    /// The tools that the device itself gives the agent, by name.
    own: Vec<&'static str>,
    calls: Mutex<Calls>,
}

#[derive(Debug, Default)]
struct Calls {
    revoked: bool,
    last: u64,
    waiting: BTreeMap<ApprovalId, (ToolCall, oneshot::Sender<Verdict>)>,
}

impl Tools {
    fn call(&self, approval: &ApprovalId) -> Option<ToolCall> {
        let calls = lock(&self.calls);
        calls.waiting.get(approval).map(|(call, _)| call.clone())
    }

    fn answer(&self, approval: &ApprovalId, verdict: device::Verdict) {
        if let Some((_, answer)) = lock(&self.calls).waiting.remove(approval) {
            let _ = answer.send(match verdict {
                device::Verdict::Allow => Verdict::Allow,
                device::Verdict::Deny { reason } => Verdict::Deny { reason },
            });
        }
    }

    /// Whoever waits is denied, because its sender is dropped.
    fn revoke(&self) {
        let mut calls = lock(&self.calls);
        calls.revoked = true;
        calls.waiting.clear();
    }
}

enum Caller {
    Brain,
    ProductMcp,
}

fn execution_ended() -> Verdict {
    Verdict::Deny {
        reason: "the execution has ended".into(),
    }
}

struct Withdraw<'a> {
    at: &'a At,
    approval: Option<ApprovalId>,
}

impl Drop for Withdraw<'_> {
    fn drop(&mut self) {
        if let Some(approval) = self.approval.take() {
            let verdict = device::Verdict::Deny {
                reason: "MCP approval withdrawn".into(),
            };
            self.at
                .give(Input::DeviceDecided { approval, verdict }.into());
        }
    }
}

impl Tools {
    async fn request(&self, call: &ToolCall, caller: Caller) -> Verdict {
        let (answer, answered) = oneshot::channel();
        let id = {
            let mut calls = lock(&self.calls);
            if calls.revoked {
                return execution_ended();
            }
            // Only the brain can call tools already granted by the offer.
            if matches!(caller, Caller::Brain) && self.own.contains(&&*call.name) {
                return Verdict::Allow;
            }
            calls.last += 1;
            let Ok(approval) = ApprovalId::new(calls.last.to_string()) else {
                unreachable!("a number is not empty")
            };
            calls
                .waiting
                .insert(approval.clone(), (call.clone(), answer));
            self.at
                .give(Input::ApprovalRequested(approval.clone()).into());
            approval
        };
        let mut withdraw = Withdraw {
            at: &self.at,
            approval: matches!(caller, Caller::ProductMcp).then_some(id),
        };
        let verdict = answered.await.unwrap_or_else(|_| execution_ended());
        withdraw.approval = None;
        verdict
    }
}

#[async_trait]
impl ToolGate for Tools {
    async fn authorize(&self, call: &ToolCall) -> Verdict {
        self.request(call, Caller::Brain).await
    }
}

/// Asks about the tools that the device serves when the brain has no gate. A question that nobody
/// waits for any more goes away.
#[derive(Debug)]
struct Served(Arc<Tools>);

#[async_trait]
impl ToolGate for Served {
    async fn authorize(&self, call: &ToolCall) -> Verdict {
        let caller = if self.0.own.contains(&&*call.name) {
            Caller::Brain
        } else {
            Caller::ProductMcp
        };
        self.0.request(call, caller).await
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use byok_kernel::AgentId;

    #[test]
    fn only_an_old_execution_that_has_ended_is_forgotten() {
        let stored = |id: &str, inputs: &[Input]| {
            let offer = Offer {
                attempt: AttemptId::new(id).unwrap(),
                agent: AgentId::new("agent").unwrap(),
                seals_input: false,
                seals_output: false,
            };
            let mut execution = None;
            for input in [&[Input::Offer(offer)], inputs].concat() {
                if let Decision::Commit { next, .. } = decide(execution.as_ref(), input) {
                    execution = Some(next);
                }
            }
            execution.unwrap()
        };
        let ended = [Input::Cancel, Input::WorkerStopped, Input::ReportAnswered];
        let stored = [
            stored("ended", &ended),
            stored("unanswered", &ended[..2]),
            stored("ended later", &ended),
            stored("open", &[]),
        ];
        let forgotten = |remembered| {
            let forgotten = forgettable(&stored, remembered).into_iter();
            forgotten.map(|id| id.to_string()).collect::<Vec<_>>()
        };
        assert_eq!(forgotten(1), ["ended", "ended later"]);
        assert_eq!(forgotten(2), ["ended"]);
        assert!(forgotten(9).is_empty());
    }
}
