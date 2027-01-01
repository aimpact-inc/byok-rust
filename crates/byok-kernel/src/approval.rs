//! Rules for the Host's `0..=1` head tool approval of one attempt.
//!
//! Aligns with `crate::device` (`1` head + `MAX_WAITING_APPROVALS` queued locally on the device):
//! only `attempt::Phase::Running` produces tool approvals, only the head approval is visible to the
//! Host, and closing the head approval happens in the same commit that moves the attempt into
//! `Cancelling` or `Settled`.

use crate::ApprovalId;
use crate::attempt::{Attempt, Phase};
use serde::{Deserialize, Serialize};

/// How many previously settled approval ids stay remembered to recognize late `task.await_approval`
/// retries after a later approval took the head slot.
pub const MAX_SETTLED_HISTORY: usize = 128;

/// The Host's view of the head approval slot for one attempt.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum HeadApproval {
    #[default]
    Idle,
    Waiting {
        approval_id: ApprovalId,
    },
    Decided {
        approval_id: ApprovalId,
        verdict: Verdict,
    },
    Resolved {
        approval_id: ApprovalId,
        verdict: Verdict,
    },
    Closed,
}

impl HeadApproval {
    /// Returns the waiting approval id when the head slot awaits a decision.
    pub fn waiting_id(&self) -> Option<&ApprovalId> {
        match self {
            Self::Waiting { approval_id } => Some(approval_id),
            Self::Idle | Self::Decided { .. } | Self::Resolved { .. } | Self::Closed => None,
        }
    }

    /// Returns whether this attempt's approval window is permanently closed.
    pub fn is_closed(&self) -> bool {
        matches!(self, Self::Closed)
    }
}

/// The decision taken for one approval request.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "decision", rename_all = "snake_case")]
pub enum Verdict {
    Approve,
    Reject {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
    },
}

impl Verdict {
    pub fn is_approve(&self) -> bool {
        matches!(self, Self::Approve)
    }

    /// Wire v10 `task.approval_resolved` carries no rejection reason, so cross-authority comparison
    /// checks only approve vs reject.
    pub fn same_decision(&self, other: &Self) -> bool {
        self.is_approve() == other.is_approve()
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum Command {
    Await {
        approval_id: ApprovalId,
    },
    Decide {
        approval_id: ApprovalId,
        verdict: Verdict,
    },
    ResolveLocal {
        approval_id: ApprovalId,
        verdict: Verdict,
    },
    Close,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Decision {
    Commit {
        next: HeadApproval,
        send_verdict: bool,
    },
    Replay,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum Refusal {
    #[error("the attempt is not running")]
    AttemptNotRunning,
    #[error("the attempt is cancelling or settled")]
    AttemptClosed,
    #[error("the attempt is still active")]
    AttemptNotClosing,
    #[error("another approval is already waiting")]
    AlreadyWaiting,
    #[error("the approval is not the waiting head approval")]
    NotWaiting,
    #[error("the approval already has a different verdict")]
    Conflict,
    #[error("the head approval is closed")]
    Closed,
}

/// Whether the attempt has entered a phase that must close any head approval and refuse future ones.
pub fn should_close(attempt: &Attempt) -> bool {
    matches!(
        attempt.phase(),
        Phase::Cancelling { .. } | Phase::Settled { .. }
    )
}

/// Decides one command against the attempt's current phase and the head approval state.
pub fn decide(
    attempt: &Attempt,
    state: &HeadApproval,
    command: Command,
) -> Result<Decision, Refusal> {
    match command {
        Command::Close => close(attempt, state),
        Command::Await { approval_id } => {
            require_running(attempt)?;
            await_approval(state, approval_id)
        }
        Command::Decide {
            approval_id,
            verdict,
        } => {
            require_running(attempt)?;
            host_decide(state, approval_id, verdict)
        }
        Command::ResolveLocal {
            approval_id,
            verdict,
        } => {
            require_running(attempt)?;
            resolve_local(state, approval_id, verdict)
        }
    }
}

/// Like [`decide`], but also treats a repeated `Await` for a recently settled approval id as a
/// `Replay` even after a newer approval took the head slot.
pub fn decide_with_history(
    attempt: &Attempt,
    state: &HeadApproval,
    settled: &[ApprovalId],
    command: Command,
) -> Result<Decision, Refusal> {
    if let Command::Await { ref approval_id } = command
        && matches!(attempt.phase(), Phase::Running { .. })
        && !state.is_closed()
        && settled.contains(approval_id)
    {
        return Ok(Decision::Replay);
    }
    decide(attempt, state, command)
}

/// Records an approval id that just left the head slot into a bounded FIFO history.
pub fn remember_settled(
    history: &mut Vec<ApprovalId>,
    previous: &HeadApproval,
    next: &HeadApproval,
) {
    let finished = match (previous, next) {
        (
            HeadApproval::Decided { approval_id, .. } | HeadApproval::Resolved { approval_id, .. },
            HeadApproval::Waiting { approval_id: next },
        ) if approval_id != next => Some(approval_id),
        (
            HeadApproval::Idle
            | HeadApproval::Waiting { .. }
            | HeadApproval::Decided { .. }
            | HeadApproval::Resolved { .. }
            | HeadApproval::Closed,
            _,
        ) => None,
    };
    let Some(id) = finished else {
        return;
    };
    if history.contains(id) {
        return;
    }
    history.push(id.clone());
    if history.len() > MAX_SETTLED_HISTORY {
        let excess = history.len() - MAX_SETTLED_HISTORY;
        history.drain(..excess);
    }
}

fn require_running(attempt: &Attempt) -> Result<(), Refusal> {
    match attempt.phase() {
        Phase::Running { .. } => Ok(()),
        Phase::Offered | Phase::Claimed { .. } => Err(Refusal::AttemptNotRunning),
        Phase::Cancelling { .. } | Phase::Settled { .. } => Err(Refusal::AttemptClosed),
    }
}

fn close(attempt: &Attempt, state: &HeadApproval) -> Result<Decision, Refusal> {
    if !should_close(attempt) {
        return Err(Refusal::AttemptNotClosing);
    }
    match state {
        HeadApproval::Closed => Ok(Decision::Replay),
        HeadApproval::Idle
        | HeadApproval::Waiting { .. }
        | HeadApproval::Decided { .. }
        | HeadApproval::Resolved { .. } => Ok(Decision::Commit {
            next: HeadApproval::Closed,
            send_verdict: false,
        }),
    }
}

fn await_approval(state: &HeadApproval, approval_id: ApprovalId) -> Result<Decision, Refusal> {
    match state {
        HeadApproval::Idle => Ok(Decision::Commit {
            next: HeadApproval::Waiting { approval_id },
            send_verdict: false,
        }),
        HeadApproval::Waiting {
            approval_id: current,
        } => {
            if *current == approval_id {
                Ok(Decision::Replay)
            } else {
                Err(Refusal::AlreadyWaiting)
            }
        }
        HeadApproval::Decided {
            approval_id: current,
            ..
        }
        | HeadApproval::Resolved {
            approval_id: current,
            ..
        } => {
            if *current == approval_id {
                Ok(Decision::Replay)
            } else {
                Ok(Decision::Commit {
                    next: HeadApproval::Waiting { approval_id },
                    send_verdict: false,
                })
            }
        }
        HeadApproval::Closed => Err(Refusal::Closed),
    }
}

fn host_decide(
    state: &HeadApproval,
    approval_id: ApprovalId,
    verdict: Verdict,
) -> Result<Decision, Refusal> {
    match state {
        HeadApproval::Idle => Err(Refusal::NotWaiting),
        HeadApproval::Waiting {
            approval_id: current,
        } => {
            if *current == approval_id {
                Ok(Decision::Commit {
                    next: HeadApproval::Decided {
                        approval_id,
                        verdict,
                    },
                    send_verdict: true,
                })
            } else {
                Err(Refusal::NotWaiting)
            }
        }
        HeadApproval::Decided {
            approval_id: current,
            verdict: existing,
        } => {
            if *current != approval_id {
                Err(Refusal::NotWaiting)
            } else if *existing == verdict {
                Ok(Decision::Replay)
            } else {
                Err(Refusal::Conflict)
            }
        }
        HeadApproval::Resolved {
            approval_id: current,
            verdict: existing,
        } => {
            if *current != approval_id {
                Err(Refusal::NotWaiting)
            } else if existing.same_decision(&verdict) {
                Ok(Decision::Replay)
            } else {
                Err(Refusal::Conflict)
            }
        }
        HeadApproval::Closed => Err(Refusal::Closed),
    }
}

fn resolve_local(
    state: &HeadApproval,
    approval_id: ApprovalId,
    verdict: Verdict,
) -> Result<Decision, Refusal> {
    match state {
        HeadApproval::Idle => Err(Refusal::NotWaiting),
        HeadApproval::Waiting {
            approval_id: current,
        } => {
            if *current == approval_id {
                Ok(Decision::Commit {
                    next: HeadApproval::Resolved {
                        approval_id,
                        verdict,
                    },
                    send_verdict: false,
                })
            } else {
                Err(Refusal::NotWaiting)
            }
        }
        // The device already acted on its local decision, so a conflicting Host decision yields to
        // what actually executed on the device; the stale Host message is ignored by `Refusal::NotWaiting`.
        HeadApproval::Decided {
            approval_id: current,
            verdict: existing,
        } => {
            if *current != approval_id {
                Err(Refusal::NotWaiting)
            } else if existing.same_decision(&verdict) {
                Ok(Decision::Replay)
            } else {
                Ok(Decision::Commit {
                    next: HeadApproval::Resolved {
                        approval_id,
                        verdict,
                    },
                    send_verdict: false,
                })
            }
        }
        HeadApproval::Resolved {
            approval_id: current,
            verdict: existing,
        } => {
            if *current != approval_id {
                Err(Refusal::NotWaiting)
            } else if *existing == verdict {
                Ok(Decision::Replay)
            } else {
                Err(Refusal::Conflict)
            }
        }
        HeadApproval::Closed => Err(Refusal::Closed),
    }
}
