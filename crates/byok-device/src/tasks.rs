//! The messages of wire v9 about tasks, in both directions: [`Tasks`] hands what the Host says to
//! the [`Executions`], and [`TaskOutbox`] says what the executions have to say.
//!
//! A [`Post`] comes from [`Connection::open`](crate::mailbox::Connection::open). With it the outbox is
//! made, with the outbox the executions, and with both the receiver of the connection.
//!
//! What this device cannot do gets a fixed answer:
//!
//! | From the Host | Answer |
//! | --- | --- |
//! | An offer that asks for something else than [`Assignment`] has | `task.decline` with a code, never retryable |
//! | An offer that seals `agent-message` or `memory-projection`, alone or beside others | `offer_capability_missing`; when it seals its output, `sealed_key_unavailable`, as from a device without keys |
//! | A sealed offer that does not open, or whose output could not be sealed | The code of its [`Refusal`](crate::sealed::Refusal). Without a [`Keyring`] this is every one. |
//! | A sealed steer that does not open, or came before | None. It is acknowledged, and has no effect. |
//! | A sealed offer or steer while the Host does not give the member data for it | None yet. The device tries again, after a pause that grows, and claims nothing until then. |
//! | An offer that breaks a rule of the wire | `invalid_request` |
//! | A steer with images | `steer_unsupported` |
//! | A steer that breaks a rule | `invalid_request` |
//! | A cancellation that breaks a rule | It cancels. |
//! | An approval or a rejection that breaks a rule | It denies the use of the tool. |
//! | `agent.home.projection`, `agent.input.preparation`, `agent.memory.intent.available`, `provider.provisioning.available` | Wire v9 has no refusal for them. They are not acknowledged, so the Host still has them for a device that can. |
//!
//! What the Host says about a report:
//!
//! | Outcome | What follows |
//! | --- | --- |
//! | accepted, `state_conflict` | The report is answered: this one, or an outcome before it. |
//! | `not_permitted`, for a cancellation | The Host never took the claim. The same goes out without the executor, once. |
//! | `not_permitted`, for another report | It may have come before its claim. Claim and report go out again after a pause that doubles, [`MOST_TRIES`] times, and then after a restart. |
//! | Any other refusal | The Host will never take these bytes. A report that says no more than that takes their place, once. |
//!
//! A task that seals its output says nothing of the agent in plain: every message about it passes
//! [`Keyring::protect`]. Progress and questions that cannot be sealed are not sent.
//!
//! The journal keeps the first report. So after a crash it goes out again, and gets its answer again.

mod offer;
mod progress;

pub use offer::Assignment;

use crate::connection::{Speaker, frame, now};
use crate::executions::{
    Declined, Executions, Outbox, Outgoing, Refusal, Steer, Turn, Unacknowledged, Unsealable,
};
use crate::mailbox::{Answer, Incoming, Post, Receiver, pause};
use crate::sealed::{Keyring, Membership, SealedTask, State};
use async_trait::async_trait;
use byok_kernel::attempt::Report;
use byok_kernel::device::{
    self, Execution, Message, NotSteered, Phase, SEALED_KEY_UNAVAILABLE, Verdict,
};
use byok_kernel::{AgentId, ApprovalId, AttemptId, Executor};
use byok_runtime::{FailureClass, ToolCall};
use byok_wire::v9::common::{
    AgentRef, ClaimedExecutor, HarnessId, NonEmpty, RuntimeId, RuntimeUnavailable, Timestamp,
    UtcMilliseconds, UtcTimestamp, Uuid,
};
use byok_wire::v9::http::{MessagesSendRequest, RefusalReason};
use byok_wire::v9::json::Json;
use byok_wire::v9::lifecycle::{
    ApprovalDecision, ApprovalResolved, ApprovalResolver, AwaitApproval, Claim, Decline,
    DeclineCode, DeclineDetails, PlainAwaitApproval, PlainDecline, SealedSteer, Started,
    Steer as WireSteer, SteerRefusalReason, SteerRefused,
};
use byok_wire::v9::offer::Offer;
use byok_wire::v9::sealed::SealedCategory;
use byok_wire::v9::terminal::{
    AgentEvidence, Cancelled, Complete, Fail, InferenceUsage, PlainCancelled, PlainComplete,
    PlainFail, Quota, Recovery, RecoveryKind, RuntimeFailure, TaskFailure, TokenCount,
};
use byok_wire::v9::{Checked, Envelope, FailureReason, MessageType, Payload};
use offer::Stored;
use progress::Streams;
use std::collections::HashMap;
use std::fmt;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use tokio::sync::watch;
use tokio::time::sleep;

/// What a device with [`Tasks`] can say of itself in a hello. The Host needs all of it for the offer
/// of a fresh session. This device sends no reliable egress, so every acknowledgement of it is one
/// too many, and is ignored.
pub const CAPABILITIES: [&str; 4] = [
    "agent-home-contract",
    "agent-egress-policy",
    "agent-egress-reliable-ack",
    "agent-egress-fresh-session",
];

/// The reason of the report that takes the place of one that the Host refused for ever.
pub const REPORT_REFUSED: &str = "terminal_refused_by_host";

/// How often a report that may be too early goes out again before the next start of the device. The
/// last pause is a minute.
pub const MOST_TRIES: u32 = 8;

/// What a device says of itself beside [`CAPABILITIES`] while it is a member. The
/// [`Membership`] announces it.
pub const SEALED_CAPABILITY: &str = "sealed-payload-v1";

const INTERRUPTED: &str = "daemon_interrupted";

/// Room for the rest of a request with one message.
const AROUND_MESSAGE: usize = 64;

/// How much of a tool call a person sees who has to approve it.
const MOST_SUMMARY_BYTES: usize = 4096;

/// Turns what the executions say into messages to the Host.
pub struct TaskOutbox {
    post: Post,
    speaker: Speaker,
    streams: Streams,
    members: Membership,
    trouble: watch::Sender<String>,
}

impl fmt::Debug for TaskOutbox {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TaskOutbox").finish_non_exhaustive()
    }
}

impl TaskOutbox {
    pub fn new(post: Post, speaker: Speaker) -> Self {
        Self {
            streams: Streams::new(post.clone(), speaker.clone(), Membership::default()),
            post,
            speaker,
            members: Membership::default(),
            trouble: watch::Sender::default(),
        }
    }

    /// Lets the device send and receive the content of sealed tasks. It is for a new outbox.
    pub fn with_keys(self, keys: impl Into<Membership>) -> Self {
        let members = keys.into();
        let (post, speaker) = (self.post.clone(), self.speaker.clone());
        Self {
            streams: Streams::new(post, speaker, members.clone()),
            members,
            ..self
        }
    }

    /// What the content that [`Tasks`] stores with an offer asks for. The admission calls it. A sealed
    /// offer is opened first, and declined when a rule of [`crate::sealed`] is against it.
    pub async fn assignment(&self, content: &str) -> Result<Assignment, Declined> {
        let Stored { task, offer, .. } = Stored::read(content);
        let members = self.members.now();
        let (Offer::Sealed(offer), State::Present(_) | State::Joining) = (offer, &members) else {
            return Assignment::read(content);
        };
        offer::supported(&offer)?;
        let State::Present(keys) = members else {
            return Err(Declined::NotYet);
        };
        let Ok(now) = UtcMilliseconds::new(now()) else {
            unreachable!("the clock is written in the form of the wire")
        };
        match keys.open_offer(task.clone(), &offer, &now).await {
            Ok((_, Offer::Plain(offer))) => Assignment::plain(offer.into_inner()),
            Ok((_, Offer::Sealed(_))) => unreachable!("an opened offer is plain"),
            Err(refusal) => {
                let task = task.as_str();
                self.say(format!("the offer of task {task} is not used: {refusal}"));
                Err(if refusal.why.is_passing() {
                    Declined::NotYet
                } else {
                    Declined::Unopenable(refusal.fault)
                })
            }
        }
    }

    /// The latest message that this device could not do anything with. Each one is a change.
    pub fn trouble(&self) -> watch::Receiver<String> {
        self.trouble.subscribe()
    }

    fn say(&self, trouble: impl Into<String>) {
        self.trouble.send_replace(trouble.into());
    }

    fn post(&self, task: &str, payload: impl Into<Payload>) {
        self.post_as(uuid::Uuid::new_v4().to_string(), task, payload);
    }

    fn post_as(&self, id: String, task: &str, payload: impl Into<Payload>) {
        let message = frame(id, Some(task.to_owned()), &payload.into());
        if let Err(error) = self.post.send(message) {
            unreachable!("an envelope that was just made can be read: {error}")
        }
    }

    fn payload(
        &self,
        execution: &Execution,
        report: &Report,
        stored: &Stored,
        turn: Option<&Turn>,
        refusal: Option<&Refusal>,
    ) -> Payload {
        let executor = match execution.phase() {
            Phase::Ending(ending) => ending.executor().map(claimed),
            Phase::Received
            | Phase::Claiming { .. }
            | Phase::Starting { .. }
            | Phase::Running { .. }
            | Phase::Ended { .. } => None,
        };
        let usage = executor.as_ref().zip(turn);
        let usage = usage.and_then(|(executor, turn)| self.usage(executor, turn));
        let evidence = evidence(Some(stored.offer.terms().agent_ref.clone()));
        let failed = |reason: &str, retryable, recovery| {
            let class = turn.and_then(|turn| turn.failure.clone());
            Payload::from(Fail::Plain(PlainFail {
                recovery,
                executor: executor.clone(),
                reason: FailureReason::new(reason),
                retryable: Some(retryable),
                failure: Some(failure(class)),
                usage: usage.clone(),
                prepared_observation: None,
                evidence: evidence.clone(),
            }))
        };
        match report {
            Report::Completed { .. } => {
                let (Some(turn), Some(executor)) = (turn, executor) else {
                    unreachable!("only a claimed execution with a turn completes")
                };
                let has_reply = !turn.reply.trim().is_empty();
                let complete = PlainComplete {
                    executor,
                    summary: turn.text.clone(),
                    final_message: has_reply.then(|| turn.reply.clone()),
                    session_ref: turn.session.0.clone(),
                    artifact_refs: None,
                    document: None,
                    usage,
                    prepared_observation: None,
                    evidence,
                };
                Complete::Plain(complete).into()
            }
            Report::Failed { reason, retryable } => failed(reason, *retryable, None),
            Report::Interrupted => {
                let recovery = Recovery {
                    kind: RecoveryKind::DaemonInterrupted,
                    offer_id: stored.id.clone(),
                };
                failed(INTERRUPTED, false, Some(recovery))
            }
            Report::Declined { reason, retryable } => {
                // A fault of the seal is its own code.
                let closed = || Refusal {
                    reason: reason.clone(),
                    code: closed_decline(reason),
                    cause: None,
                    retryable: *retryable,
                };
                let refusal = refusal.cloned().unwrap_or_else(closed);
                decline(refusal, evidence.agent_ref).into()
            }
            Report::Cancelled => cancelled(executor, usage, evidence.agent_ref).into(),
        }
    }

    /// Only for a runtime that wire v9 names.
    fn usage(&self, executor: &ClaimedExecutor, turn: &Turn) -> Option<InferenceUsage> {
        let usage = turn.usage?;
        let tokens = |tokens: Option<u64>| TokenCount::new(tokens?.try_into().ok()?).ok();
        Some(InferenceUsage {
            runtime: RuntimeId::new(executor.id.as_str()).ok()?,
            provider: None,
            model: None,
            prompt_tokens: tokens(usage.input_tokens),
            completion_tokens: tokens(usage.output_tokens),
            cached_input_tokens: tokens(usage.cache_read_tokens),
            reasoning_tokens: None,
            step_granularity: None,
            steps: None,
            steps_truncated: None,
            duration_ms: None,
            client_version: self.speaker.client_version.clone()?,
            reported_at: UtcMilliseconds::new(now()).ok()?,
        })
    }

    fn claim(&self, executor: &Executor, stored: &Stored) -> Claim {
        Claim {
            device_id: self.speaker.device_id.clone(),
            agent_ref: Some(stored.offer.terms().agent_ref.clone()),
            executor: claimed(executor),
            capabilities: None,
            admission: None,
        }
    }

    fn refuse_steer(&self, task: &str, message: &str, reason: SteerRefusalReason) {
        match Uuid::new(message) {
            Ok(steer_message_id) => {
                let refusal = SteerRefused {
                    steer_message_id,
                    reason,
                };
                self.post_as(refusal.envelope_id(), task, refusal);
            }
            Err(_) => self.say("a steer without an id cannot be refused"),
        }
    }
}

impl Outbox for TaskOutbox {
    fn encode(
        &self,
        execution: &Execution,
        offer: &str,
        turn: Option<&Turn>,
        refusal: Option<&Refusal>,
    ) -> Result<String, Unsealable> {
        let stored = Stored::read(offer);
        let Some(report) = execution.report() else {
            unreachable!("only a report is encoded")
        };
        let payload = self.payload(execution, report, &stored, turn, refusal);
        let payload = protect(
            self.members.keyring().as_deref(),
            stored.sealed_task().as_ref(),
            payload,
        )?;
        let message = report_frame(execution, &payload);
        if message.len() + AROUND_MESSAGE > MessagesSendRequest::MAX_BODY {
            return Err(Unsealable::TooLong);
        }
        Ok(message)
    }

    fn encode_closed(&self, execution: &Execution, offer: &str) -> String {
        let Some(report) = execution.report() else {
            unreachable!("only a report is encoded")
        };
        let payload = self.payload(execution, report, &Stored::read(offer), None, None);
        report_frame(execution, &payload)
    }

    fn ask(
        &self,
        attempt: &AttemptId,
        offer: &str,
        approval: ApprovalId,
        call: ToolCall,
    ) -> Result<(), Unsealable> {
        let Ok(approval_id) = NonEmpty::new(approval.as_str()) else {
            unreachable!("the id of an approval is not empty")
        };
        self.streams.flush(attempt);
        let ask = PlainAwaitApproval {
            summary: summary(&call),
            approval_id,
        };
        let task = Stored::read(offer).sealed_task();
        let ask = AwaitApproval::Plain(ask).into();
        let ask = protect(self.members.keyring().as_deref(), task.as_ref(), ask)?;
        self.post(attempt.as_str(), ask);
        Ok(())
    }

    fn send(&self, attempt: &AttemptId, outgoing: Outgoing) {
        let task = attempt.as_str();
        match outgoing {
            Outgoing::Event(event) => self.streams.push(attempt, event),
            Outgoing::Execution {
                message,
                offer,
                report,
            } => match message {
                Message::Claim { executor } => {
                    let stored = Stored::read(&offer);
                    let sealed = stored.sealed_task();
                    self.streams.open(attempt, stored.offer.terms(), sealed);
                    self.post(task, self.claim(&executor, &stored));
                }
                Message::Start => {
                    self.post(task, Started {});
                    self.streams.start(attempt);
                }
                Message::Settle { .. } => {
                    self.streams.close(attempt);
                    let sent = report.map(|report| self.post.send(report));
                    if !matches!(sent, Some(Ok(()))) {
                        // Written by another version of this device. The execution keeps it.
                        self.say(format!("the stored report of task {task} cannot be sent"));
                    }
                }
            },
            Outgoing::TellHost { approval, allowed } => {
                let Ok(at) = Timestamp::new(now()) else {
                    unreachable!("the clock is written in the form of the wire")
                };
                let resolved = ApprovalResolved {
                    approval_id: approval.as_str().to_owned(),
                    decision: if allowed {
                        ApprovalDecision::Approve
                    } else {
                        ApprovalDecision::Reject
                    },
                    resolved_by: ApprovalResolver::Local,
                    at,
                };
                self.post(task, resolved);
            }
            Outgoing::RefuseSteer { message, cause } => {
                let reason = match cause {
                    NotSteered::Unsupported => SteerRefusalReason::SteerUnsupported,
                    NotSteered::NotActive => SteerRefusalReason::TaskNotActive,
                    NotSteered::TooLong => SteerRefusalReason::InputTooLarge,
                };
                self.refuse_steer(task, &message, reason);
            }
        }
    }
}

/// The one place that a message with something of the agent passes on its way out. `task` is `None`
/// for a plain one.
fn protect(
    keys: Option<&Keyring>,
    task: Option<&SealedTask>,
    payload: Payload,
) -> Result<Payload, Unsealable> {
    match (task.filter(|task| task.seals_output()), keys) {
        (None, _) => Ok(payload),
        (Some(task), Some(keys)) => keys.protect(task, payload),
        (Some(_), None) => Err(Unsealable::Key),
    }
}

fn report_frame(execution: &Execution, payload: &Payload) -> String {
    let id = uuid::Uuid::new_v4().to_string();
    let task = execution.offer().attempt.as_str().to_owned();
    frame(id, Some(task), payload)
}

/// The codes that a sealed task may give as its reason.
fn closed_decline(reason: &str) -> Option<DeclineCode> {
    [
        DeclineCode::SealedKeyUnavailable,
        DeclineCode::SealedOpenFailed,
        DeclineCode::SealedContentMacMismatch,
        DeclineCode::SealingPolicyMismatch,
        DeclineCode::NativeSessionsUnsupported,
    ]
    .into_iter()
    .find(|code| code.as_str() == reason)
}

fn claimed(executor: &Executor) -> ClaimedExecutor {
    let Ok(id) = HarnessId::new(executor.as_str()) else {
        unreachable!("the id of a runtime is one of an executor: {executor:?}")
    };
    ClaimedExecutor { id }
}

fn evidence(agent_ref: Option<AgentRef>) -> AgentEvidence {
    AgentEvidence {
        agent_ref,
        home_projection: None,
        memory_change: None,
        resident_memory_over_limit: None,
    }
}

fn failure(class: Option<FailureClass>) -> TaskFailure {
    TaskFailure::Runtime(match class {
        Some(FailureClass::Quota { resets_at }) => {
            return TaskFailure::Quota(Quota {
                resets_at: resets_at.and_then(|at| UtcTimestamp::new(at).ok()),
                scope: None,
            });
        }
        Some(FailureClass::Auth) => RuntimeFailure::Auth,
        Some(FailureClass::RateLimited) => RuntimeFailure::RateLimited,
        Some(FailureClass::Billing) => RuntimeFailure::Billing,
        Some(FailureClass::ModelUnavailable) => RuntimeFailure::ModelUnavailable,
        Some(FailureClass::InputTooLarge) => RuntimeFailure::InputTooLarge,
        Some(FailureClass::InvalidRequest) => RuntimeFailure::InvalidRequest,
        Some(FailureClass::Overloaded) => RuntimeFailure::Overloaded,
        Some(FailureClass::Provider) => RuntimeFailure::Provider,
        Some(FailureClass::RuntimeExited) => RuntimeFailure::RuntimeExited,
        Some(FailureClass::LimitReached) => RuntimeFailure::LimitReached,
        Some(FailureClass::OutputSchema) => RuntimeFailure::OutputSchema,
        Some(FailureClass::Unknown) | None => RuntimeFailure::Unknown,
    })
}

fn decline(refusal: Refusal, agent_ref: Option<AgentRef>) -> Decline {
    let Refusal {
        reason,
        code,
        cause,
        retryable,
    } = refusal;
    let cause = cause.and_then(|cause| Checked::new(RuntimeUnavailable { cause, code: None }).ok());
    let decline = |code| {
        Checked::new(PlainDecline {
            reason: FailureReason::new(&reason),
            details: DeclineDetails {
                retryable: Some(retryable),
                agent_ref: agent_ref.clone(),
                code,
                runtime_unavailable: cause.clone(),
                admission: None,
            },
        })
    };
    // Some codes allow only one reason, or no second try. The reason says enough without them.
    let Ok(decline) = decline(code).or_else(|_| decline(None)) else {
        unreachable!("a reason needs no code")
    };
    Decline::Plain(decline)
}

fn cancelled(
    executor: Option<ClaimedExecutor>,
    usage: Option<InferenceUsage>,
    agent_ref: Option<AgentRef>,
) -> Cancelled {
    Cancelled::Plain(PlainCancelled {
        executor,
        reason: None,
        usage,
        evidence: evidence(agent_ref),
    })
}

fn summary(call: &ToolCall) -> String {
    let mut summary = format!("{} {}", call.name, call.arguments);
    summary.truncate(summary.floor_char_boundary(MOST_SUMMARY_BYTES));
    summary
}

/// What takes the place of a report that the Host will never take: the same outcome where it needs
/// no content, or else a failure. That is not retryable, because the agent has worked.
/// `None` when the refused one says no more than that already.
///
/// TypeScript does it only for a sealed report whose ciphertext lies in a blob
/// (`sealed-task.ts:470`), and the Host never hears of the end of any other task.
fn bare(refused: Payload) -> Option<Payload> {
    let failed = |executor, agent_ref, reason: &str, retryable| {
        Payload::from(Fail::Plain(PlainFail {
            recovery: None,
            executor,
            reason: FailureReason::new(reason),
            retryable: Some(retryable),
            failure: Some(failure(None)),
            usage: None,
            prepared_observation: None,
            evidence: evidence(agent_ref),
        }))
    };
    if let Payload::TaskComplete(refused) = refused {
        let (executor, evidence, reason) = match *refused {
            Complete::Plain(it) => (it.executor, it.evidence, REPORT_REFUSED),
            Complete::Sealed(it) => (it.executor, it.evidence, SEALED_KEY_UNAVAILABLE),
        };
        Some(failed(Some(executor), evidence.agent_ref, reason, false))
    } else if let Payload::TaskFail(refused) = refused {
        let (executor, evidence, reason, retryable) = match *refused {
            Fail::Plain(it) => {
                let known = [REPORT_REFUSED, SEALED_KEY_UNAVAILABLE, INTERRUPTED];
                if known.contains(&it.reason.as_str()) {
                    return None;
                }
                (it.executor, it.evidence, REPORT_REFUSED, it.retryable)
            }
            Fail::Sealed(it) => (it.executor, it.evidence, SEALED_KEY_UNAVAILABLE, None),
        };
        let retryable = retryable == Some(true);
        Some(failed(executor, evidence.agent_ref, reason, retryable))
    } else if let Payload::TaskDecline(refused) = refused {
        let (details, reason) = match *refused {
            Decline::Plain(it) => {
                let it = it.into_inner();
                let reason = it.reason.as_str();
                if reason == REPORT_REFUSED || closed_decline(reason).is_some() {
                    return None;
                }
                (it.details, REPORT_REFUSED)
            }
            Decline::Sealed(it) => (it.into_inner().details, SEALED_KEY_UNAVAILABLE),
        };
        let code = closed_decline(reason);
        let retryable = code.is_none() && details.retryable == Some(true);
        let refusal = Refusal {
            reason: reason.to_owned(),
            code,
            cause: None,
            retryable,
        };
        Some(decline(refusal, details.agent_ref).into())
    } else if let Payload::TaskCancelled(refused) = refused {
        let (executor, evidence) = match *refused {
            Cancelled::Plain(it) if it.usage.is_none() => return None,
            Cancelled::Plain(it) => (it.executor, it.evidence),
            Cancelled::Sealed(it) => (it.executor, it.evidence),
        };
        Some(cancelled(executor, None, evidence.agent_ref).into())
    } else {
        None
    }
}

/// Hands the messages of the Host to the executions.
pub struct Tasks {
    executions: Executions,
    outbox: Arc<TaskOutbox>,
    /// The reports that may be too early.
    early: Arc<Mutex<HashMap<AttemptId, Early>>>,
}

#[derive(Default)]
struct Early {
    tries: u32,
    /// The report goes out again after a pause that has begun.
    waits: bool,
}

impl fmt::Debug for Tasks {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Tasks").finish_non_exhaustive()
    }
}

/// An id from the envelope of a task message, which is never empty here.
fn attempt(task_id: Option<&str>) -> Option<AttemptId> {
    AttemptId::new(task_id?).ok()
}

impl Tasks {
    /// `outbox` is the one of `executions`.
    pub fn new(executions: Executions, outbox: Arc<TaskOutbox>) -> Self {
        Self {
            executions,
            outbox,
            early: Arc::default(),
        }
    }

    async fn message(&self, envelope: Envelope, payload: Payload) -> Result<(), Unacknowledged> {
        let name = envelope.message_type().as_str();
        let attempt = || {
            let Some(attempt) = attempt(envelope.task_id()) else {
                unreachable!("no message of a task is read without its id")
            };
            attempt
        };
        match payload {
            Payload::TaskOffer(offer) => {
                let agent_ref = &offer.terms().agent_ref;
                let Ok(agent) = AgentId::new(agent_ref.agent_id.as_str()) else {
                    unreachable!("the id of an agent is not empty")
                };
                let seals = |category| match &*offer {
                    Offer::Plain(_) => false,
                    Offer::Sealed(offer) => offer.sealing.categories.contains(category),
                };
                let offer = device::Offer {
                    attempt: attempt(),
                    agent,
                    seals_input: seals(SealedCategory::TaskInput),
                    seals_output: seals(SealedCategory::TaskOutput),
                };
                let Ok(content) = envelope.encode() else {
                    unreachable!("what was read can be written")
                };
                self.executions.offer(offer, content).await
            }
            Payload::TaskCancel(_) => self.executions.cancel(&attempt()).await,
            Payload::TaskSteer(steer) => {
                let (attempt, message) = (attempt(), envelope.id().to_owned());
                let steer = match *steer {
                    WireSteer::Sealed(steer) => {
                        return self.sealed_steer(&attempt, message, &steer).await;
                    }
                    WireSteer::Plain(steer) => steer,
                };
                if steer.images.is_some() {
                    let reason = SteerRefusalReason::SteerUnsupported;
                    self.outbox.refuse_steer(attempt.as_str(), &message, reason);
                    return Ok(());
                }
                let steer = Steer {
                    message,
                    sealed: false,
                    text: steer.text.as_str().to_owned(),
                };
                self.executions.steer(&attempt, steer).await
            }
            Payload::TaskApprove(approve) => {
                let approval = approve.approval_id.as_str();
                self.decided(&attempt(), approval, Verdict::Allow).await
            }
            Payload::TaskReject(reject) => {
                let reason = reject
                    .reason
                    .unwrap_or_else(|| "the Host refused it".into());
                let approval = reject.approval_id.as_str();
                self.decided(&attempt(), approval, Verdict::Deny { reason })
                    .await
            }
            // About messages that this device never sent.
            Payload::AgentEgressAck(_) | Payload::AgentMessageDisposition(_) => Ok(()),
            // The keyring asks for a package when a content needs it.
            Payload::E2eeKeyPackageAvailable(_)
                if !matches!(self.outbox.members.now(), State::Absent) =>
            {
                Ok(())
            }
            // A device without keys has no use for a package of them, and never has the capability
            // that lets a Host ask for content.
            Payload::E2eeKeyPackageAvailable(_) | Payload::AgentContentRead(_) => {
                self.outbox
                    .say(format!("this device does not support `{name}`"));
                Ok(())
            }
            Payload::AgentHomeProjection(_)
            | Payload::AgentInputPreparation(_)
            | Payload::ProviderProvisioningAvailable(_)
            | Payload::AgentMemoryIntentAvailable(_) => {
                let trouble = format!("`{name}` waits for a device that supports it");
                self.outbox.say(trouble);
                Err(Unacknowledged)
            }
            Payload::ConnHello(_)
            | Payload::TaskClaim(_)
            | Payload::TaskStarted(_)
            | Payload::TaskDecline(_)
            | Payload::TaskProgress(_)
            | Payload::TaskArtifact(_)
            | Payload::TaskAwaitApproval(_)
            | Payload::TaskComplete(_)
            | Payload::TaskFail(_)
            | Payload::TaskCancelled(_)
            | Payload::TaskApprovalResolved(_)
            | Payload::TaskSteerRefused(_)
            | Payload::AgentEgressReliable(_)
            | Payload::AgentMessageDraft(_)
            | Payload::AgentMessagePublish(_)
            | Payload::AgentContentReceipt(_) => {
                unreachable!("the mailbox gives only what a Host sends")
            }
        }
    }

    /// While the Host does not give the member data, this waits and tries again, and the steer is not
    /// acknowledged. Later steers of the task wait behind it.
    async fn sealed_steer(
        &self,
        attempt: &AttemptId,
        message: String,
        steer: &SealedSteer,
    ) -> Result<(), Unacknowledged> {
        let sealed_task = || {
            let task = self.outbox.streams.sealed_task(attempt);
            task.filter(|task| task.seals_input())
        };
        let task = sealed_task();
        let _turn = match &task {
            Some(task) => Some(task.steers_in_order().await),
            None => None,
        };
        let mut tries = 0;
        let (task, opened) = loop {
            let (Some(task), Some(keys)) = (sealed_task(), self.outbox.members.keyring()) else {
                // Nothing that reads a sealed text runs, and the kernel knows the answer to that.
                let steer = Steer {
                    message,
                    sealed: true,
                    text: String::new(),
                };
                return self.executions.steer(attempt, steer).await;
            };
            let refusal = match keys.open_steer(&task, steer).await {
                Ok(opened) => break (task, opened),
                Err(refusal) => refusal,
            };
            let name = attempt.as_str();
            let trouble = format!("a steer of task {name} is not used: {refusal}");
            self.outbox.say(trouble);
            if !refusal.why.is_passing() {
                return Ok(());
            }
            sleep(pause(tries)).await;
            tries += 1;
        };
        if opened.images.is_some() {
            let reason = SteerRefusalReason::SteerUnsupported;
            self.outbox.refuse_steer(attempt.as_str(), &message, reason);
            return Ok(());
        }
        let input = Steer {
            message,
            sealed: true,
            text: opened.text,
        };
        let taken = self.executions.steer(attempt, input).await;
        if taken.is_err() {
            // It comes again.
            task.forget_steer(&steer.steer_id);
        }
        taken
    }

    async fn decided(
        &self,
        attempt: &AttemptId,
        approval: &str,
        verdict: Verdict,
    ) -> Result<(), Unacknowledged> {
        let Ok(approval) = ApprovalId::new(approval) else {
            unreachable!("the id of an approval is not empty")
        };
        let decided = self.executions.host_decided(attempt, approval, verdict);
        decided.await
    }

    /// The Host sends the same bytes again, so this is the last word on them.
    async fn unreadable(
        &self,
        message_type: MessageType,
        task_id: Option<String>,
        reason: String,
        text: &str,
    ) -> Result<(), Unacknowledged> {
        let name = message_type.as_str();
        let trouble = format!("a message `{name}` cannot be read: {reason}");
        self.outbox.say(&*trouble);
        let Some(attempt) = attempt(task_id.as_deref()) else {
            return Ok(());
        };
        let task = attempt.as_str();
        let json = Json::parse(text).ok();
        if message_type == MessageType::TaskOffer {
            let payload = json.as_ref().and_then(|json| member(json, "payload"));
            // The Host takes a decline only in the name of the agent.
            let agent_ref = payload.and_then(|payload| {
                let agent = member(payload, "agentRef")?;
                Some(AgentRef {
                    agent_id: byok_wire::v9::common::AgentId::new(string(agent, "agentId")?)
                        .ok()?,
                    profile_revision: byok_wire::v9::common::AgentProfileRevision::new(string(
                        agent,
                        "profileRevision",
                    )?)
                    .ok()?,
                })
            });
            // What is wrong with a sealed offer is not said in plain.
            let is_sealed = payload.is_some_and(|it| member(it, "sealing").is_some());
            let (reason, code) = if is_sealed {
                (SEALED_KEY_UNAVAILABLE, DeclineCode::SealedKeyUnavailable)
            } else {
                (&*trouble, DeclineCode::InvalidRequest)
            };
            let refusal = Refusal {
                reason: reason.to_owned(),
                code: Some(code),
                cause: None,
                retryable: false,
            };
            let decline = decline(refusal, agent_ref);
            self.outbox.post(task, decline);
        } else if message_type == MessageType::TaskCancel {
            // Only its reason can be wrong, and the work has to stop.
            self.executions.cancel(&attempt).await?;
        } else if [MessageType::TaskApprove, MessageType::TaskReject].contains(&message_type) {
            // The agent waits for it. Nobody can say that this was a yes.
            let payload = json.as_ref().and_then(|json| member(json, "payload"));
            let approval = payload.and_then(|payload| string(payload, "approvalId"));
            if let Some(approval) = approval.filter(|approval| !approval.is_empty()) {
                let verdict = Verdict::Deny { reason: trouble };
                self.decided(&attempt, approval, verdict).await?;
            }
        } else if message_type == MessageType::TaskSteer {
            let id = json.as_ref().and_then(|json| string(json, "id"));
            if let (Some(id), Ok(reason)) = (id, SteerRefusalReason::new("invalid_request")) {
                self.outbox.refuse_steer(task, id, reason);
            }
        }
        Ok(())
    }

    /// The Host refused a report, perhaps because the claim before it was lost.
    fn too_early(&self, attempt: AttemptId) {
        let pause = {
            let mut early = lock(&self.early);
            let early = early.entry(attempt.clone()).or_default();
            if early.waits {
                return;
            }
            if early.tries == MOST_TRIES {
                let task = attempt.as_str();
                self.outbox.say(format!(
                    "the Host does not permit the report of task {task}; it goes out again after a restart"
                ));
                return;
            }
            early.waits = true;
            early.tries += 1;
            pause(early.tries - 1)
        };
        let (executions, all) = (self.executions.clone(), self.early.clone());
        tokio::spawn(async move {
            sleep(pause).await;
            if let Some(early) = lock(&all).get_mut(&attempt) {
                early.waits = false;
            }
            // When another delivery was accepted in the meantime, this has no effect.
            executions.report_too_early(&attempt);
        });
    }

    /// The Host takes the executor of a cancelled task only when it has taken its claim. A
    /// cancellation that was faster than the claim left the task without one, and the bytes of the
    /// report were fixed before the claim had its answer.
    fn never_claimed(&self, attempt: &AttemptId, refused: Cancelled) {
        let (executor, evidence) = match refused {
            Cancelled::Plain(it) => (it.executor, it.evidence),
            Cancelled::Sealed(it) => (it.executor, it.evidence),
        };
        let task = attempt.as_str();
        if executor.is_some() {
            self.outbox
                .post(task, cancelled(None, None, evidence.agent_ref));
        } else {
            self.outbox.say(format!(
                "the Host does not permit the end of the cancelled task {task}"
            ));
        }
    }

    fn report_answered(&self, attempt: AttemptId, message: &Envelope, answer: Answer) {
        match answer {
            Answer::Accepted | Answer::Rejected(RefusalReason::StateConflict) => {
                lock(&self.early).remove(&attempt);
                self.executions.report_answered(&attempt);
            }
            Answer::Rejected(RefusalReason::NotPermitted) => match message.typed() {
                Ok(Payload::TaskCancelled(refused)) => self.never_claimed(&attempt, *refused),
                _ => self.too_early(attempt),
            },
            Answer::Rejected(
                reason @ (RefusalReason::PayloadInvalid
                | RefusalReason::LimitExceeded
                | RefusalReason::Unsupported
                | RefusalReason::ProtocolVersionUnsupported
                | RefusalReason::TypeUnsupported
                | RefusalReason::Unknown),
            ) => {
                let (task, reason) = (attempt.as_str(), reason.as_str());
                self.outbox.say(format!(
                    "the Host refused the report of task {task}: {reason}"
                ));
                if let Some(bare) = message.typed().ok().and_then(bare) {
                    self.outbox.post(task, bare);
                }
            }
        }
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

fn member<'a>(json: &'a Json, name: &str) -> Option<&'a Json> {
    match json {
        Json::Object(object) => object.get(name),
        Json::Null | Json::Bool(_) | Json::Number(_) | Json::String(_) | Json::Array(_) => None,
    }
}

fn string<'a>(json: &'a Json, name: &str) -> Option<&'a str> {
    match member(json, name)? {
        Json::String(text) => Some(text),
        Json::Null | Json::Bool(_) | Json::Number(_) | Json::Array(_) | Json::Object(_) => None,
    }
}

#[async_trait]
impl Receiver for Tasks {
    async fn take(&self, message: Incoming) -> Result<(), Unacknowledged> {
        match message {
            Incoming::Message { envelope, payload } => self.message(envelope, payload).await,
            Incoming::Unreadable {
                message_type,
                task_id,
                reason,
                text,
            } => self.unreadable(message_type, task_id, reason, &text).await,
        }
    }

    fn answered(&self, message: &Envelope, answer: Answer) {
        let Some(attempt) = attempt(message.task_id()) else {
            return;
        };
        match (message.message_type(), answer) {
            (MessageType::TaskClaim, Answer::Accepted) => self.executions.claim_accepted(&attempt),
            (MessageType::TaskClaim, Answer::Rejected(reason)) => {
                let reason = format!("the Host refused the claim: {}", reason.as_str());
                self.executions.claim_refused(&attempt, reason);
            }
            (
                MessageType::TaskDecline
                | MessageType::TaskComplete
                | MessageType::TaskFail
                | MessageType::TaskCancelled,
                answer,
            ) => self.report_answered(attempt, message, answer),
            (MessageType::TaskProgress, Answer::Rejected(RefusalReason::TypeUnsupported)) => {
                self.outbox.streams.refused();
            }
            (MessageType::TaskAwaitApproval, Answer::Rejected(refusal)) => {
                // Nobody will decide it there, and the agent waits.
                let Ok(Payload::TaskAwaitApproval(ask)) = message.typed() else {
                    return;
                };
                let approval_id = match &*ask {
                    AwaitApproval::Plain(ask) => &ask.approval_id,
                    AwaitApproval::Sealed(ask) => &ask.approval_id,
                };
                let Ok(approval) = ApprovalId::new(approval_id.as_str()) else {
                    return;
                };
                let reason = format!("the Host does not take the question: {}", refusal.as_str());
                let executions = self.executions.clone();
                tokio::spawn(async move {
                    let denied = Verdict::Deny { reason };
                    let _ = executions.host_decided(&attempt, approval, denied).await;
                });
            }
            _ => {}
        }
    }
}
