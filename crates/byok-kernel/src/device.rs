//! The lifecycle of one execution on the installation, from the stored offer to the released
//! workspace.
//!
//! [`decide`] is the only transition function. It returns the next state and the effects that the
//! device must run, in order. [`Effect::Persist`] is always first: when it fails, the decision did
//! not happen and no later effect may run. When a crash cuts the later effects off,
//! [`Input::Recover`] asks again for those that are still due. It never starts a worker.

use crate::{AgentId, ApprovalId, AttemptId, Executor, MessageId};
use serde::{Deserialize, Serialize};

/// Approval requests of one execution that can wait behind the one that the Host sees.
pub const MAX_WAITING_APPROVALS: usize = 16;

/// The code for a scope key that the device does not have. It holds no content.
pub const SEALED_KEY_UNAVAILABLE: &str = "sealed_key_unavailable";

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Execution {
    #[serde(flatten)]
    offer: Offer,
    phase: Phase,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    said: Option<Said>,
}

/// The one message that the agent has for the Host while it works. Its content is stored with the
/// execution.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
struct Said {
    message: MessageId,
    /// `None` while the Host has not decided.
    accepted: Option<bool>,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Offer {
    pub attempt: AttemptId,
    pub agent: AgentId,
    /// The Host seals the instruction and every steer.
    pub seals_input: bool,
    /// This device seals reports and approval requests. It does not depend on `seals_input`.
    pub seals_output: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "phase", rename_all = "snake_case")]
pub enum Phase {
    /// The offer is stored. Admission decides whether this device can run it.
    Received,
    /// The claim is stored and the coordinator has not answered it. No worker exists.
    Claiming { runner: Runner },
    /// The coordinator accepted the claim. From here on a worker may exist.
    Starting { runner: Runner },
    Running {
        runner: Runner,
        /// The first one is with the Host. The others wait for it.
        approvals: Vec<ApprovalId>,
    },
    /// The report is fixed.
    Ending(Ending),
    /// The coordinator answered the report, and no process of the worker is left.
    Ended { report: Report },
}

/// How the execution ended, as this device tells the coordinator. The result of the work is not in
/// it: the device stores the encoded report beside the state and sends exactly those bytes. Only the
/// coordinator has a digest of the result, that of the bytes which arrived.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Report {
    Completed,
    Failed {
        reason: String,
        retryable: bool,
    },
    Declined {
        reason: String,
        retryable: bool,
    },
    Cancelled,
    /// The daemon restarted and cannot prove what the runtime did. Never retryable.
    Interrupted,
}

/// The runtime that admission chose.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Runner {
    pub executor: Executor,
    pub steer: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Ending {
    /// Absent when the execution ended before its claim.
    executor: Option<Executor>,
    report: Report,
    sealed: bool,
    open: Open,
}

/// What an ending execution still waits for.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Open {
    WorkerAndAnswer,
    /// The coordinator answered the report. The worker is not proven stopped.
    Worker,
    /// No process of the worker is left. The coordinator has not answered the report.
    Answer,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum Input {
    // Messages of the coordinator. Every decision about one contains `Effect::Acknowledge`.
    Offer(Offer),
    Cancel,
    /// The state holds no trace of a steer, so these rules cannot see a repetition. The inbox of
    /// the device gives each steer once, unless handing it to the runtime failed.
    Steer {
        sealed: bool,
    },
    HostDecided {
        approval: ApprovalId,
        verdict: Verdict,
    },
    /// The Host took the message of the agent, or refused it for ever. Without an id it is about the
    /// only message that the attempt has.
    MessageDecided {
        message: Option<MessageId>,
        accepted: bool,
    },

    // Answers of the coordinator to `Effect::Send`.
    ClaimAccepted,
    ClaimRefused {
        reason: String,
    },
    /// The coordinator accepted the report, or refused it with `AlreadySettled`. Every other
    /// refusal leaves the attempt open, so it is not this input:
    /// - One for a message that has not arrived yet is [`Input::ReportTooEarly`].
    /// - `WrongInstallation`, `ExecutorMismatch` and `AlreadyClaimed` do not happen between these
    ///   rules and [`crate::attempt`]. The device surfaces them as a defect and keeps the report.
    ReportAnswered,
    /// The coordinator refused the report, because it overtook a message that it needs. Those
    /// messages go out again before the report. The worker is left alone, because its stop is
    /// already on the way.
    ReportTooEarly,

    // Facts of the device.
    Admitted(Runner),
    /// Admission, the runtime, a limit, a shutdown, or a worker that died by itself ended the
    /// execution.
    Fail {
        reason: String,
        retryable: bool,
    },
    /// An offer that seals its input, its output or both cannot be used.
    Unopenable(OpenFault),
    /// The report of an execution that seals its output cannot be sealed. The device seals a report
    /// while it persists it, so it gives this input in place of the one whose persist failed.
    Unsealable,
    WorkerStarted,
    /// The agent has a message for the Host. The device persists its content with this decision.
    Say(MessageId),
    /// Not before the Host has accepted what the agent said.
    Completed,
    /// Proof that every process of the worker has ended, in answer to [`Effect::StopWorker`]. A
    /// worker that dies by itself is a [`Input::Fail`] first, and its end is proven after that.
    WorkerStopped,
    /// The proof failed. The device chooses the pace of the next try.
    StopFailed,
    ApprovalRequested(ApprovalId),
    /// A user of this device, a timeout, or a request that the runtime withdrew.
    DeviceDecided {
        approval: ApprovalId,
        verdict: Verdict,
    },
    /// The device restarted and loaded this state from its journal. No other input may come before
    /// this one is decided and persisted.
    Recover,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum OpenFault {
    /// The device has no key for the scope, or cannot seal the output later.
    KeyUnavailable,
    OpenFailed,
    ContentMismatch,
    PolicyMismatch,
}

impl OpenFault {
    pub fn code(self) -> &'static str {
        match self {
            Self::KeyUnavailable => SEALED_KEY_UNAVAILABLE,
            Self::OpenFailed => "sealed_open_failed",
            Self::ContentMismatch => "sealed_content_mac_mismatch",
            Self::PolicyMismatch => "sealing_policy_mismatch",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum Verdict {
    Allow,
    Deny { reason: String },
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum Effect {
    /// Write the next state durably, together with the encoded report when the decision fixes one.
    /// When this fails and the daemon lives on, the state is still the old one, and the device gives
    /// the same input again. While no report is fixed it may give [`Input::Fail`] instead, except
    /// for [`Input::Recover`], which can only be repeated.
    Persist,
    /// Let the coordinator drop the message that caused this decision. Whatever the decision sends
    /// comes before this.
    Acknowledge,
    /// Check that this device can run the offer, and lock its workspace. The result is
    /// [`Input::Admitted`], [`Input::Fail`] or [`Input::Unopenable`].
    Admit,
    /// Deliver in order, and repeat until the coordinator answers.
    Send(Message),
    /// The result is [`Input::WorkerStarted`] or [`Input::Fail`].
    StartWorker,
    /// Refuse every later tool call, and deny the approval requests that still wait.
    RevokeTools,
    /// Close the worker and prove that its process tree ended. This covers a start that is still in
    /// progress and, after a restart, what the previous daemon left behind. The result is
    /// [`Input::WorkerStopped`] or [`Input::StopFailed`].
    StopWorker,
    /// Release what this execution holds, if anything. Nothing of it runs any more.
    ReleaseWorkspace,
    AskHost {
        approval: ApprovalId,
        sealed: bool,
    },
    /// Tell the Host that this device decided the request that the Host sees. It carries no reason,
    /// because the message has no sealed form.
    TellHost {
        approval: ApprovalId,
        allowed: bool,
    },
    /// Answer the runtime.
    Answer {
        approval: ApprovalId,
        verdict: Verdict,
    },
    /// Hand the steer to the runtime. When the runtime refuses it, the device does what
    /// [`Effect::RefuseSteer`] says before it acknowledges the steer. While the runtime has not
    /// answered, there is no acknowledgement.
    Steer,
    /// Tell the coordinator that the steer did not reach the runtime.
    RefuseSteer(NotSteered),
    /// A turn that has ended waits for an acceptance before it completes. After a refusal the device
    /// gives [`Input::Fail`].
    MessageDecided {
        accepted: bool,
    },
}

/// Why a steer did not reach the runtime.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum NotSteered {
    /// The runtime cannot steer.
    Unsupported,
    /// No turn runs: not yet, not any more, or this device does not know the execution.
    NotActive,
    /// The runtime takes no text of this length. Only the runtime knows that, so no rule says it.
    TooLong,
    /// What the steer names is not what the coordinator says it is. No rule reads that either.
    Invalid,
}

/// A message to the coordinator.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum Message {
    Claim {
        executor: Executor,
    },
    Start,
    /// What the agent said. Every delivery has the same content, and the Host takes it once.
    Say(MessageId),
    Settle {
        executor: Option<Executor>,
        report: Report,
        /// `false` in an execution that seals its output means that the report is a closed code
        /// without content.
        sealed: bool,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Decision {
    /// The state changes. The first effect is [`Effect::Persist`].
    Commit {
        next: Execution,
        effects: Vec<Effect>,
    },
    /// The state already covers the input.
    Keep { effects: Vec<Effect> },
    /// The input does not fit the state. The effects answer whoever waits for it.
    Refuse {
        cause: Refusal,
        effects: Vec<Effect>,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, thiserror::Error)]
pub enum Refusal {
    #[error("this device does not know the execution")]
    Unknown,
    #[error("the execution has not been admitted")]
    NotAdmitted,
    #[error("the execution was already admitted")]
    AlreadyAdmitted,
    #[error("the claim was already accepted")]
    ClaimAccepted,
    #[error("the worker has not started")]
    NotStarted,
    #[error("the worker was not asked to stop")]
    NotStopping,
    #[error("no report was sent")]
    NotReported,
    #[error("the report of the execution is fixed")]
    ReportFixed,
    #[error("no approval request with this id waits for this decision")]
    NotWaiting,
    #[error("too many approval requests wait")]
    TooManyApprovals,
    #[error("the runtime cannot steer")]
    SteerUnsupported,
    #[error("the steer is not sealed like the input of the execution")]
    SteerSealing,
    #[error("the execution does not seal this content")]
    NotSealed,
    #[error("the agent has said something already")]
    AlreadySaid,
    #[error("the Host has not accepted what the agent said")]
    MessageOpen,
    #[error("the agent did not say this")]
    NotSaid,
}

impl Execution {
    pub fn offer(&self) -> &Offer {
        &self.offer
    }

    pub fn phase(&self) -> &Phase {
        &self.phase
    }

    /// The coordinator has answered the report, and nothing of the work is left.
    pub fn has_ended(&self) -> bool {
        matches!(self.phase, Phase::Ended { .. })
    }

    /// The report, once it is fixed. It never changes after that.
    pub fn report(&self) -> Option<&Report> {
        match &self.phase {
            Phase::Ending(ending) => Some(&ending.report),
            Phase::Ended { report } => Some(report),
            Phase::Received
            | Phase::Claiming { .. }
            | Phase::Starting { .. }
            | Phase::Running { .. } => None,
        }
    }

    fn claim(&self, runner: Runner) -> Decision {
        match &self.phase {
            Phase::Received => {
                let claim = Message::Claim {
                    executor: runner.executor.clone(),
                };
                self.commit(Phase::Claiming { runner }, [Effect::Send(claim)])
            }
            Phase::Claiming { .. } | Phase::Starting { .. } | Phase::Running { .. } => {
                refuse(Refusal::AlreadyAdmitted, [])
            }
            // The execution ended while admission was still at work, so nothing uses its lock.
            Phase::Ending(Ending {
                open: Open::Answer, ..
            })
            | Phase::Ended { .. } => refuse(Refusal::ReportFixed, [Effect::ReleaseWorkspace]),
            Phase::Ending(_) => refuse(Refusal::ReportFixed, []),
        }
    }

    fn claim_accepted(&self) -> Decision {
        match &self.phase {
            Phase::Received => refuse(Refusal::NotAdmitted, []),
            Phase::Claiming { runner } => self.commit(
                Phase::Starting {
                    runner: runner.clone(),
                },
                [Effect::StartWorker],
            ),
            Phase::Starting { .. } | Phase::Running { .. } => keep([]),
            Phase::Ending(_) | Phase::Ended { .. } => refuse(Refusal::ReportFixed, []),
        }
    }

    fn claim_refused(&self, reason: String) -> Decision {
        match &self.phase {
            Phase::Received => refuse(Refusal::NotAdmitted, []),
            Phase::Claiming { .. } => self.end(
                Report::Declined {
                    reason,
                    retryable: false,
                },
                self.offer.seals_output,
                [],
            ),
            Phase::Starting { .. } | Phase::Running { .. } => refuse(Refusal::ClaimAccepted, []),
            Phase::Ending(_) | Phase::Ended { .. } => refuse(Refusal::ReportFixed, []),
        }
    }

    fn worker_started(&self) -> Decision {
        match &self.phase {
            Phase::Starting { runner } => self.commit(
                Phase::Running {
                    runner: runner.clone(),
                    approvals: Vec::new(),
                },
                [Effect::Send(Message::Start)],
            ),
            Phase::Running { .. } => keep([]),
            Phase::Received | Phase::Claiming { .. } | Phase::Ending(_) | Phase::Ended { .. } => {
                refuse(self.not_running(), [])
            }
        }
    }

    fn fail(&self, reason: String, retryable: bool, sealed: bool) -> Decision {
        // The coordinator accepts a failure only from the holder of a claim.
        let report = if self.phase == Phase::Received {
            Report::Declined { reason, retryable }
        } else {
            Report::Failed { reason, retryable }
        };
        self.end(report, sealed, [])
    }

    fn unopenable(&self, fault: OpenFault) -> Decision {
        match &self.phase {
            _ if !self.offer.seals_input && !self.offer.seals_output => {
                refuse(Refusal::NotSealed, [])
            }
            Phase::Received => self.fail(fault.code().into(), false, false),
            Phase::Claiming { .. } | Phase::Starting { .. } | Phase::Running { .. } => {
                refuse(Refusal::AlreadyAdmitted, [])
            }
            Phase::Ending(_) | Phase::Ended { .. } => refuse(Refusal::ReportFixed, []),
        }
    }

    fn unsealable(&self) -> Decision {
        if self.offer.seals_output {
            self.fail(SEALED_KEY_UNAVAILABLE.into(), false, false)
        } else {
            refuse(Refusal::NotSealed, [])
        }
    }

    fn completed(&self) -> Decision {
        if !matches!(self.phase, Phase::Running { .. }) {
            return refuse(self.not_running(), []);
        }
        if self
            .said
            .as_ref()
            .is_some_and(|it| it.accepted != Some(true))
        {
            return refuse(Refusal::MessageOpen, []);
        }
        self.end(Report::Completed, self.offer.seals_output, [])
    }

    fn say(&self, message: MessageId) -> Decision {
        if !matches!(self.phase, Phase::Running { .. }) {
            return refuse(self.not_running(), []);
        }
        if self.said.is_some() {
            return refuse(Refusal::AlreadySaid, []);
        }
        let send = Effect::Send(Message::Say(message.clone()));
        self.commit_said(message, None, [send])
    }

    fn message_decided(&self, message: Option<&MessageId>, accepted: bool) -> Decision {
        match &self.said {
            Some(said) if message.is_none_or(|it| *it == said.message) => match said.accepted {
                None => self.commit_said(
                    said.message.clone(),
                    Some(accepted),
                    [Effect::MessageDecided { accepted }, Effect::Acknowledge],
                ),
                // The first decision counts.
                Some(_) => keep([Effect::Acknowledge]),
            },
            _ => refuse(Refusal::NotSaid, [Effect::Acknowledge]),
        }
    }

    fn commit_said<const N: usize>(
        &self,
        message: MessageId,
        accepted: Option<bool>,
        effects: [Effect; N],
    ) -> Decision {
        let next = Self {
            said: Some(Said { message, accepted }),
            ..self.clone()
        };
        commit(next, effects)
    }

    fn cancel(&self) -> Decision {
        if self.report().is_some() {
            keep([Effect::Acknowledge])
        } else {
            self.end(Report::Cancelled, false, [Effect::Acknowledge])
        }
    }

    /// Fixes the report. Every way to end an execution goes through here.
    /// `then` follows the report.
    fn end<const N: usize>(&self, report: Report, sealed: bool, then: [Effect; N]) -> Decision {
        let (executor, open) = match &self.phase {
            Phase::Received => (None, Open::Answer),
            Phase::Claiming { runner } => (Some(&runner.executor), Open::Answer),
            Phase::Starting { runner } | Phase::Running { runner, .. } => {
                (Some(&runner.executor), Open::WorkerAndAnswer)
            }
            Phase::Ending(_) | Phase::Ended { .. } => return refuse(Refusal::ReportFixed, []),
        };
        let ending = Ending {
            executor: executor.cloned(),
            report,
            sealed,
            open,
        };
        let mut effects = Vec::new();
        if open == Open::WorkerAndAnswer {
            effects.push(Effect::RevokeTools);
        }
        if ending.is_reported() {
            effects.push(Effect::Send(ending.settle()));
        }
        effects.extend(then);
        effects.push(ending.cleanup());
        self.commit(Phase::Ending(ending), effects)
    }

    fn worker_stopped(&self) -> Decision {
        match &self.phase {
            Phase::Received | Phase::Claiming { .. } => refuse(self.not_running(), []),
            Phase::Starting { .. } | Phase::Running { .. } => refuse(Refusal::NotStopping, []),
            Phase::Ending(ending) => match ending.open {
                Open::WorkerAndAnswer => {
                    let next = ending.with(Open::Answer);
                    let mut effects = Vec::new();
                    if !ending.is_reported() {
                        effects.push(Effect::Send(next.settle()));
                    }
                    effects.push(Effect::ReleaseWorkspace);
                    self.commit(Phase::Ending(next), effects)
                }
                Open::Worker => self.commit(ending.ended(), [Effect::ReleaseWorkspace]),
                Open::Answer => keep([]),
            },
            Phase::Ended { .. } => keep([]),
        }
    }

    fn stop_failed(&self) -> Decision {
        match &self.phase {
            Phase::Received | Phase::Claiming { .. } => refuse(self.not_running(), []),
            Phase::Starting { .. } | Phase::Running { .. } => refuse(Refusal::NotStopping, []),
            Phase::Ending(Ending {
                open: Open::WorkerAndAnswer | Open::Worker,
                ..
            }) => keep([Effect::StopWorker]),
            Phase::Ending(_) | Phase::Ended { .. } => keep([]),
        }
    }

    fn report_answered(&self) -> Decision {
        match &self.phase {
            Phase::Ending(ending) if ending.is_reported() => match ending.open {
                Open::WorkerAndAnswer => self.commit(Phase::Ending(ending.with(Open::Worker)), []),
                Open::Worker => keep([]),
                Open::Answer => self.commit(ending.ended(), []),
            },
            Phase::Ended { .. } => keep([]),
            Phase::Received
            | Phase::Claiming { .. }
            | Phase::Starting { .. }
            | Phase::Running { .. }
            | Phase::Ending(_) => refuse(Refusal::NotReported, []),
        }
    }

    fn report_too_early(&self) -> Decision {
        match &self.phase {
            Phase::Ending(ending) if ending.is_reported() => keep(self.resend(ending)),
            Phase::Ended { .. } => keep([]),
            Phase::Received
            | Phase::Claiming { .. }
            | Phase::Starting { .. }
            | Phase::Running { .. }
            | Phase::Ending(_) => refuse(Refusal::NotReported, []),
        }
    }

    fn steer(&self, sealed: bool) -> Decision {
        // The coordinator knows no reason code for this refusal, so it gets none.
        if sealed != self.offer.seals_input {
            return refuse(Refusal::SteerSealing, [Effect::Acknowledge]);
        }
        match &self.phase {
            Phase::Running { runner, .. } if runner.steer => {
                keep([Effect::Steer, Effect::Acknowledge])
            }
            Phase::Running { .. } => refuse(
                Refusal::SteerUnsupported,
                [
                    Effect::RefuseSteer(NotSteered::Unsupported),
                    Effect::Acknowledge,
                ],
            ),
            Phase::Received
            | Phase::Claiming { .. }
            | Phase::Starting { .. }
            | Phase::Ending(_)
            | Phase::Ended { .. } => refuse(
                self.not_running(),
                [
                    Effect::RefuseSteer(NotSteered::NotActive),
                    Effect::Acknowledge,
                ],
            ),
        }
    }

    fn approval_requested(&self, approval: ApprovalId) -> Decision {
        let Phase::Running { runner, approvals } = &self.phase else {
            return deny(self.not_running(), approval);
        };
        if approvals.contains(&approval) {
            return keep([]);
        }
        if approvals.len() > MAX_WAITING_APPROVALS {
            return deny(Refusal::TooManyApprovals, approval);
        }
        let mut next = approvals.clone();
        next.push(approval);
        let ask = approvals.is_empty().then(|| self.ask_host(&next));
        self.commit(
            Phase::Running {
                runner: runner.clone(),
                approvals: next,
            },
            ask.into_iter().flatten(),
        )
    }

    fn host_decided(&self, approval: &ApprovalId, verdict: Verdict) -> Decision {
        let Phase::Running { runner, approvals } = &self.phase else {
            return refuse(self.not_running(), [Effect::Acknowledge]);
        };
        // The Host can only decide the request that it sees.
        if approvals.first() != Some(approval) {
            return refuse(Refusal::NotWaiting, [Effect::Acknowledge]);
        }
        self.decided(runner, approvals, 0, verdict, None, [Effect::Acknowledge])
    }

    fn device_decided(&self, approval: &ApprovalId, verdict: Verdict) -> Decision {
        let Phase::Running { runner, approvals } = &self.phase else {
            return refuse(self.not_running(), []);
        };
        let Some(position) = approvals.iter().position(|waiting| waiting == approval) else {
            return refuse(Refusal::NotWaiting, []);
        };
        // The Host hears of the decision before the runtime goes on.
        let first = (position == 0).then(|| Effect::TellHost {
            approval: approval.clone(),
            allowed: verdict == Verdict::Allow,
        });
        self.decided(runner, approvals, position, verdict, first, [])
    }

    fn decided<const N: usize>(
        &self,
        runner: &Runner,
        approvals: &[ApprovalId],
        position: usize,
        verdict: Verdict,
        first: Option<Effect>,
        last: [Effect; N],
    ) -> Decision {
        let mut rest = approvals.to_vec();
        let approval = rest.remove(position);
        let mut effects = Vec::from_iter(first);
        effects.push(Effect::Answer { approval, verdict });
        if position == 0 {
            effects.extend(self.ask_host(&rest));
        }
        effects.extend(last);
        self.commit(
            Phase::Running {
                runner: runner.clone(),
                approvals: rest,
            },
            effects,
        )
    }

    fn ask_host(&self, approvals: &[ApprovalId]) -> Option<Effect> {
        approvals.first().map(|approval| Effect::AskHost {
            approval: approval.clone(),
            sealed: self.offer.seals_output,
        })
    }

    fn recover(&self) -> Decision {
        match &self.phase {
            Phase::Received => keep([Effect::Admit]),
            // In `Claiming` no worker started, but the workspace lock died with the daemon, and
            // the claim may already count.
            Phase::Claiming { .. } | Phase::Starting { .. } | Phase::Running { .. } => {
                let mut decision = self.end(Report::Interrupted, false, []);
                if let Decision::Commit { effects, .. } = &mut decision {
                    self.say_before_report(&Report::Interrupted, effects);
                }
                decision
            }
            Phase::Ending(ending) => {
                let mut effects = self.resend(ending);
                effects.push(ending.cleanup());
                keep(effects)
            }
            Phase::Ended { .. } => keep([Effect::ReleaseWorkspace]),
        }
    }

    fn resend(&self, ending: &Ending) -> Vec<Effect> {
        let mut effects = ending.resend();
        self.say_before_report(&ending.report, &mut effects);
        effects
    }

    /// The first delivery of the message may have been lost with the daemon, and the Host takes none
    /// after the report. Nobody waits for one of a cancelled task.
    fn say_before_report(&self, report: &Report, effects: &mut Vec<Effect>) {
        let is_report = |effect: &Effect| matches!(effect, Effect::Send(Message::Settle { .. }));
        if let Some(Said {
            message,
            accepted: None,
        }) = &self.said
            && *report != Report::Cancelled
            && let Some(position) = effects.iter().position(is_report)
        {
            effects.insert(position, Effect::Send(Message::Say(message.clone())));
        }
    }

    /// Why an input that needs a running worker does not fit.
    fn not_running(&self) -> Refusal {
        match &self.phase {
            Phase::Received => Refusal::NotAdmitted,
            Phase::Claiming { .. } | Phase::Starting { .. } | Phase::Running { .. } => {
                Refusal::NotStarted
            }
            Phase::Ending(_) | Phase::Ended { .. } => Refusal::ReportFixed,
        }
    }

    fn commit(&self, phase: Phase, effects: impl IntoIterator<Item = Effect>) -> Decision {
        let next = Self {
            phase,
            ..self.clone()
        };
        commit(next, effects)
    }
}

impl Ending {
    pub fn executor(&self) -> Option<&Executor> {
        self.executor.as_ref()
    }

    pub fn open(&self) -> Open {
        self.open
    }

    /// Whether the report has to leave the device sealed. In an execution that seals its output, a
    /// report that is not sealed is a closed code.
    pub fn is_sealed(&self) -> bool {
        self.sealed
    }

    /// A cancellation tells the coordinator that the work stopped, so it waits for the proof.
    fn is_reported(&self) -> bool {
        self.report != Report::Cancelled || self.open != Open::WorkerAndAnswer
    }

    fn settle(&self) -> Message {
        Message::Settle {
            executor: self.executor.clone(),
            report: self.report.clone(),
            sealed: self.sealed,
        }
    }

    /// The report, after the messages that it needs. Their first delivery may have been lost with
    /// the daemon, and the coordinator accepts a repetition. It is empty until the report may go out, and again
    /// after its answer.
    fn resend(&self) -> Vec<Effect> {
        if !self.is_reported() || self.open == Open::Worker {
            return Vec::new();
        }
        let claim = self
            .executor
            .clone()
            .map(|executor| Message::Claim { executor });
        let (claim, start) = match &self.report {
            Report::Completed => (claim, Some(Message::Start)),
            Report::Failed { .. } => (claim, None),
            Report::Declined { .. } | Report::Cancelled | Report::Interrupted => (None, None),
        };
        claim
            .into_iter()
            .chain(start)
            .chain([self.settle()])
            .map(Effect::Send)
            .collect()
    }

    fn cleanup(&self) -> Effect {
        match self.open {
            Open::WorkerAndAnswer | Open::Worker => Effect::StopWorker,
            Open::Answer => Effect::ReleaseWorkspace,
        }
    }

    fn with(&self, open: Open) -> Self {
        Self {
            open,
            ..self.clone()
        }
    }

    fn ended(&self) -> Phase {
        Phase::Ended {
            report: self.report.clone(),
        }
    }
}

/// Decides one input. This is the only transition function for executions. `None` is an execution
/// that this device has not stored.
pub fn decide(current: Option<&Execution>, input: Input) -> Decision {
    let Some(execution) = current else {
        return unknown(input);
    };
    match input {
        Input::Offer(_) => keep([Effect::Acknowledge]),
        Input::Cancel => execution.cancel(),
        Input::Steer { sealed } => execution.steer(sealed),
        Input::HostDecided { approval, verdict } => execution.host_decided(&approval, verdict),
        Input::MessageDecided { message, accepted } => {
            execution.message_decided(message.as_ref(), accepted)
        }
        Input::ClaimAccepted => execution.claim_accepted(),
        Input::ClaimRefused { reason } => execution.claim_refused(reason),
        Input::ReportAnswered => execution.report_answered(),
        Input::ReportTooEarly => execution.report_too_early(),
        Input::Admitted(runner) => execution.claim(runner),
        Input::Fail { reason, retryable } => {
            execution.fail(reason, retryable, execution.offer.seals_output)
        }
        Input::Unopenable(fault) => execution.unopenable(fault),
        Input::Unsealable => execution.unsealable(),
        Input::WorkerStarted => execution.worker_started(),
        Input::Say(message) => execution.say(message),
        Input::Completed => execution.completed(),
        Input::WorkerStopped => execution.worker_stopped(),
        Input::StopFailed => execution.stop_failed(),
        Input::ApprovalRequested(approval) => execution.approval_requested(approval),
        Input::DeviceDecided { approval, verdict } => execution.device_decided(&approval, verdict),
        Input::Recover => execution.recover(),
    }
}

fn unknown(input: Input) -> Decision {
    let cause = Refusal::Unknown;
    match input {
        Input::Offer(offer) => {
            let next = Execution {
                offer,
                phase: Phase::Received,
                said: None,
            };
            commit(next, [Effect::Acknowledge, Effect::Admit])
        }
        Input::Cancel | Input::HostDecided { .. } | Input::MessageDecided { .. } => {
            refuse(cause, [Effect::Acknowledge])
        }
        Input::Steer { .. } => refuse(
            cause,
            [
                Effect::RefuseSteer(NotSteered::NotActive),
                Effect::Acknowledge,
            ],
        ),
        Input::ApprovalRequested(approval) => deny(cause, approval),
        Input::ClaimAccepted
        | Input::ClaimRefused { .. }
        | Input::ReportAnswered
        | Input::ReportTooEarly
        | Input::Admitted(_)
        | Input::Fail { .. }
        | Input::Unopenable(_)
        | Input::Unsealable
        | Input::WorkerStarted
        | Input::Say(_)
        | Input::Completed
        | Input::WorkerStopped
        | Input::StopFailed
        | Input::DeviceDecided { .. }
        | Input::Recover => refuse(cause, []),
    }
}

fn commit(next: Execution, effects: impl IntoIterator<Item = Effect>) -> Decision {
    Decision::Commit {
        next,
        effects: [Effect::Persist].into_iter().chain(effects).collect(),
    }
}

fn keep(effects: impl Into<Vec<Effect>>) -> Decision {
    Decision::Keep {
        effects: effects.into(),
    }
}

fn refuse<const N: usize>(cause: Refusal, effects: [Effect; N]) -> Decision {
    Decision::Refuse {
        cause,
        effects: effects.into(),
    }
}

fn deny(cause: Refusal, approval: ApprovalId) -> Decision {
    let verdict = Verdict::Deny {
        reason: cause.to_string(),
    };
    refuse(cause, [Effect::Answer { approval, verdict }])
}
