//! The lifecycle of one dispatch, from offer to settlement.
//!
//! The phase is a sum type: an attempt that nobody claimed has no executor, and an attempt that
//! is still running has no outcome. The compiler rejects the combinations that the TypeScript SDK
//! had to police with optional fields.

use crate::{AgentId, AttemptId, Digest, Executor, InstallationId, RunId};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Attempt {
    id: AttemptId,
    /// The run that this attempt can end or repeat. No rule of this module reads it.
    #[serde(skip_serializing_if = "Option::is_none")]
    run: Option<RunId>,
    installation: InstallationId,
    agent: AgentId,
    phase: Phase,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "phase", rename_all = "snake_case")]
pub enum Phase {
    Offered,
    Claimed {
        executor: Executor,
    },
    Running {
        executor: Executor,
    },
    /// The Host cancelled. The outcome is already final, but the installation has not yet
    /// confirmed that the work stopped.
    Cancelling {
        executor: Option<Executor>,
        reason: String,
    },
    Settled {
        settlement: Settlement,
    },
}

/// What ended the attempt. The variant names the authority that decided.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "by", rename_all = "snake_case")]
pub enum Settlement {
    Installation {
        executor: Option<Executor>,
        report: Report,
    },
    /// A Host cancellation outranks what happens after it. `reason` stays the outcome.
    Host {
        executor: Option<Executor>,
        reason: String,
        closed_by: Closing,
    },
    /// The installation was revoked before it reported.
    Retired { cause: String },
}

/// What ended the wait for an installation after a cancellation. It is kept as evidence.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Closing {
    Report(Report),
    /// The installation was revoked before it reported.
    Retirement {
        cause: String,
    },
}

/// The terminal statement of an installation.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Report {
    Completed {
        result: Digest,
    },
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

/// The outcome that every reader sees. Once present it never changes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Outcome<'a> {
    Completed { result: &'a Digest },
    Failed { reason: &'a str, retryable: bool },
    Cancelled { reason: Option<&'a str> },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Command {
    Claim {
        by: InstallationId,
        executor: Executor,
    },
    Start {
        by: InstallationId,
    },
    Settle {
        by: InstallationId,
        /// The executor that the installation echoes. Absent before a claim, and always in a decline.
        executor: Option<Executor>,
        report: Report,
    },
    Cancel {
        reason: String,
    },
    Retire {
        cause: String,
    },
}

/// A message to the installation. It is stored in the same commit as the state.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Message {
    Offer { attempt: AttemptId, agent: AgentId },
    Cancel { attempt: AttemptId, reason: String },
}

impl Message {
    pub fn attempt(&self) -> &AttemptId {
        match self {
            Self::Offer { attempt, .. } | Self::Cancel { attempt, .. } => attempt,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Decision {
    Commit {
        next: Attempt,
        messages: Vec<Message>,
    },
    /// The command was already applied. Nothing is written.
    Replay,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum Refusal {
    #[error("the attempt was offered to another installation")]
    WrongInstallation,
    #[error("another executor holds the claim")]
    ExecutorMismatch,
    #[error("the attempt has not been claimed")]
    NotClaimed,
    #[error("a claimed attempt can be declined only after its cancellation")]
    AlreadyClaimed,
    #[error("the Host cancelled the attempt")]
    Cancelled,
    #[error("the attempt already has a different settlement")]
    AlreadySettled,
}

impl Attempt {
    /// The most commits that can follow an offer: claim, start, cancel, settle.
    pub const MAX_COMMITS: usize = 4;

    /// Creates an attempt together with its offer. Both must reach the store in one commit.
    pub fn offer(
        id: AttemptId,
        installation: InstallationId,
        agent: AgentId,
    ) -> (Self, Vec<Message>) {
        let message = Message::Offer {
            attempt: id.clone(),
            agent: agent.clone(),
        };
        let attempt = Self {
            id,
            run: None,
            installation,
            agent,
            phase: Phase::Offered,
        };
        (attempt, vec![message])
    }

    /// [`Self::offer`] for an attempt of a run.
    pub(crate) fn offer_of_run(
        run: RunId,
        id: AttemptId,
        installation: InstallationId,
        agent: AgentId,
    ) -> (Self, Vec<Message>) {
        let (attempt, messages) = Self::offer(id, installation, agent);
        let run = Some(run);
        (Self { run, ..attempt }, messages)
    }

    pub fn id(&self) -> &AttemptId {
        &self.id
    }

    pub fn run(&self) -> Option<&RunId> {
        self.run.as_ref()
    }

    pub fn installation(&self) -> &InstallationId {
        &self.installation
    }

    pub fn agent(&self) -> &AgentId {
        &self.agent
    }

    pub fn phase(&self) -> &Phase {
        &self.phase
    }

    pub fn outcome(&self) -> Option<Outcome<'_>> {
        match &self.phase {
            Phase::Offered | Phase::Claimed { .. } | Phase::Running { .. } => None,
            Phase::Cancelling { reason, .. } => Some(Outcome::Cancelled {
                reason: Some(reason),
            }),
            Phase::Settled { settlement } => Some(match settlement {
                Settlement::Host { reason, .. } => Outcome::Cancelled {
                    reason: Some(reason),
                },
                Settlement::Retired { cause } => Outcome::Cancelled {
                    reason: Some(cause),
                },
                Settlement::Installation { report, .. } => match report {
                    Report::Completed { result } => Outcome::Completed { result },
                    Report::Failed { reason, retryable }
                    | Report::Declined { reason, retryable } => Outcome::Failed {
                        reason,
                        retryable: *retryable,
                    },
                    Report::Cancelled => Outcome::Cancelled { reason: None },
                    Report::Interrupted => Outcome::Failed {
                        reason: "interrupted",
                        retryable: false,
                    },
                },
            }),
        }
    }

    /// Whether the installation may send what the claimed work makes. A cancellation does not end
    /// this, because the work goes on until the installation confirms that it stopped.
    pub fn admits_output(&self, by: &InstallationId) -> Result<(), Refusal> {
        self.addressed_to(by)?;
        match &self.phase {
            Phase::Claimed { .. }
            | Phase::Running { .. }
            | Phase::Cancelling {
                executor: Some(_), ..
            } => Ok(()),
            Phase::Offered | Phase::Cancelling { executor: None, .. } => Err(Refusal::NotClaimed),
            Phase::Settled { .. } => Err(Refusal::AlreadySettled),
        }
    }

    /// Whether the claimed work may ask the coordinator for something, such as a tool. A cancellation
    /// ends this at once.
    pub fn admits_calls(&self, by: &InstallationId) -> Result<(), Refusal> {
        self.admits_output(by)?;
        match &self.phase {
            Phase::Cancelling { .. } => Err(Refusal::Cancelled),
            Phase::Offered
            | Phase::Claimed { .. }
            | Phase::Running { .. }
            | Phase::Settled { .. } => Ok(()),
        }
    }

    /// Decides one command. This is the only transition function for attempts.
    pub fn decide(&self, command: Command) -> Result<Decision, Refusal> {
        match command {
            Command::Claim { by, executor } => self.claim(&by, executor),
            Command::Start { by } => self.start(&by),
            Command::Settle {
                by,
                executor,
                report,
            } => self.settle(&by, executor, report),
            Command::Cancel { reason } => self.cancel(reason),
            Command::Retire { cause } => self.retire(cause),
        }
    }

    fn claim(&self, by: &InstallationId, executor: Executor) -> Result<Decision, Refusal> {
        self.addressed_to(by)?;
        match &self.phase {
            Phase::Offered => Ok(self.commit(Phase::Claimed { executor })),
            Phase::Claimed { executor: holder } | Phase::Running { executor: holder } => {
                if *holder == executor {
                    Ok(Decision::Replay)
                } else {
                    Err(Refusal::ExecutorMismatch)
                }
            }
            Phase::Cancelling { .. } => Err(Refusal::Cancelled),
            Phase::Settled { .. } => Err(Refusal::AlreadySettled),
        }
    }

    fn start(&self, by: &InstallationId) -> Result<Decision, Refusal> {
        self.addressed_to(by)?;
        match &self.phase {
            Phase::Offered => Err(Refusal::NotClaimed),
            Phase::Claimed { executor } => Ok(self.commit(Phase::Running {
                executor: executor.clone(),
            })),
            Phase::Running { .. } => Ok(Decision::Replay),
            Phase::Cancelling { .. } => Err(Refusal::Cancelled),
            Phase::Settled { .. } => Err(Refusal::AlreadySettled),
        }
    }

    fn settle(
        &self,
        by: &InstallationId,
        executor: Option<Executor>,
        report: Report,
    ) -> Result<Decision, Refusal> {
        self.addressed_to(by)?;
        let settlement = match &self.phase {
            Phase::Offered => {
                // Work starts at the claim, so only these reports make sense before one.
                match report {
                    Report::Declined { .. } | Report::Cancelled | Report::Interrupted => {}
                    Report::Completed { .. } | Report::Failed { .. } => {
                        return Err(Refusal::NotClaimed);
                    }
                }
                // An interruption can name an executor whose claim never arrived. It proves no
                // ownership, so the settlement records none.
                Settlement::Installation {
                    executor: None,
                    report,
                }
            }
            // A completion proves that the work started, also when the Start was lost.
            Phase::Claimed { executor: holder } | Phase::Running { executor: holder } => {
                check_claim(Some(holder), executor.as_ref(), &report)?;
                if matches!(report, Report::Declined { .. }) {
                    return Err(Refusal::AlreadyClaimed);
                }
                Settlement::Installation { executor, report }
            }
            Phase::Cancelling {
                executor: holder,
                reason,
            } => {
                check_claim(holder.as_ref(), executor.as_ref(), &report)?;
                Settlement::Host {
                    executor: holder.clone(),
                    reason: reason.clone(),
                    closed_by: Closing::Report(report),
                }
            }
            Phase::Settled { settlement } => {
                let (holder, recorded) = match settlement {
                    Settlement::Installation { executor, report } => (executor, Some(report)),
                    Settlement::Host {
                        executor,
                        closed_by,
                        ..
                    } => match closed_by {
                        Closing::Report(report) => (executor, Some(report)),
                        Closing::Retirement { .. } => (executor, None),
                    },
                    Settlement::Retired { .. } => return Err(Refusal::AlreadySettled),
                };
                if recorded != Some(&report) {
                    return Err(Refusal::AlreadySettled);
                }
                check_claim(holder.as_ref(), executor.as_ref(), &report)?;
                return Ok(Decision::Replay);
            }
        };
        Ok(self.commit(Phase::Settled { settlement }))
    }

    fn cancel(&self, reason: String) -> Result<Decision, Refusal> {
        let executor = match &self.phase {
            Phase::Offered => None,
            Phase::Claimed { executor } | Phase::Running { executor } => Some(executor.clone()),
            Phase::Cancelling { .. }
            | Phase::Settled {
                settlement: Settlement::Host { .. },
            } => return Ok(Decision::Replay),
            Phase::Settled { .. } => return Err(Refusal::AlreadySettled),
        };
        Ok(Decision::Commit {
            messages: vec![Message::Cancel {
                attempt: self.id.clone(),
                reason: reason.clone(),
            }],
            next: self.with(Phase::Cancelling { executor, reason }),
        })
    }

    fn retire(&self, cause: String) -> Result<Decision, Refusal> {
        let settlement = match &self.phase {
            Phase::Offered | Phase::Claimed { .. } | Phase::Running { .. } => {
                Settlement::Retired { cause }
            }
            Phase::Cancelling { executor, reason } => Settlement::Host {
                executor: executor.clone(),
                reason: reason.clone(),
                closed_by: Closing::Retirement { cause },
            },
            // Revocation closes whatever is open; an attempt that ended needs nothing.
            Phase::Settled { .. } => return Ok(Decision::Replay),
        };
        Ok(self.commit(Phase::Settled { settlement }))
    }

    fn addressed_to(&self, by: &InstallationId) -> Result<(), Refusal> {
        if self.installation == *by {
            Ok(())
        } else {
            Err(Refusal::WrongInstallation)
        }
    }

    fn with(&self, phase: Phase) -> Self {
        Self {
            phase,
            ..self.clone()
        }
    }

    fn commit(&self, phase: Phase) -> Decision {
        Decision::Commit {
            next: self.with(phase),
            messages: Vec::new(),
        }
    }
}

fn check_claim(
    holder: Option<&Executor>,
    echoed: Option<&Executor>,
    report: &Report,
) -> Result<(), Refusal> {
    // Without a claim, an echoed executor is not evidence of ownership. A decline names none: its
    // installation started nothing, for example because a cancellation refused its repeated claim.
    if holder.is_none() || holder == echoed || matches!(report, Report::Declined { .. }) {
        Ok(())
    } else {
        Err(Refusal::ExecutorMismatch)
    }
}
