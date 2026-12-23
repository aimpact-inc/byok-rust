//! What a plain offer asks this device to do.

use crate::executions::{Declined, Refusal};
use crate::sealed::SealedTask;
use byok_kernel::device::OpenFault;
use byok_runtime::SessionRef;
use byok_wire::v9::common::{AgentRef, NonEmpty, Uuid};
use byok_wire::v9::lifecycle::DeclineCode;
use byok_wire::v9::offer::{
    AgentMemory, ExecutionTarget, Instruction, Offer, OfferTerms, PlainOffer, SealedOffer,
    SessionSelection, TaskLimits, TerminalProjection,
};
use byok_wire::v9::sealed::SealedCategory;
use byok_wire::v9::{Envelope, Payload};
use std::fmt;
use std::time::Duration;

/// A task that this device can take, as far as its offer says. Admission still has to find a
/// runtime for the target.
#[derive(Clone, PartialEq)]
pub struct Assignment {
    pub agent: AgentRef,
    pub instruction: String,
    /// Without it the task begins a session.
    pub resume: Option<SessionRef>,
    pub target: ExecutionTarget,
    /// For [`Work::time_limit`](crate::executions::Work::time_limit).
    pub time_limit: Option<Duration>,
}

/// Without the instruction, which belongs to the user.
impl fmt::Debug for Assignment {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Assignment")
            .field("agent", &self.agent)
            .field("resume", &self.resume)
            .field("target", &self.target)
            .field("time_limit", &self.time_limit)
            .finish_non_exhaustive()
    }
}

impl Assignment {
    /// Reads the content that [`Tasks`](super::Tasks) stores with an offer. Whatever this device
    /// cannot do is declined here, before a claim. This knows no keys, so it declines every sealed
    /// offer. [`TaskOutbox::assignment`](super::TaskOutbox::assignment) has them.
    pub fn read(content: &str) -> Result<Self, Declined> {
        match Stored::read(content).offer {
            Offer::Plain(offer) => Self::plain(offer.into_inner()),
            Offer::Sealed(offer) => {
                supported(&offer)?;
                Err(Declined::Unopenable(OpenFault::KeyUnavailable))
            }
        }
    }

    /// Names every field of an offer, so that a new one does not compile until somebody has decided
    /// about it.
    pub fn plain(offer: PlainOffer) -> Result<Self, Declined> {
        let PlainOffer {
            instruction,
            coordinator,
            terms,
        } = offer;
        let OfferTerms {
            agent_ref,
            session,
            images,
            preparation,
            agent_memory,
            agent_memory_commit,
            native_sessions,
            home_access,
            required_toolsets,
            required_skills,
            target,
            terminal_projection,
            limits,
            // Its limits hold for progress. The Host may read nothing here, whatever it allows.
            egress_policy: _,
            message_egress,
        } = terms;
        if native_sessions.is_some() {
            // The rules of the wire want this reason with this code.
            let code = DeclineCode::NativeSessionsUnsupported;
            let reason = code.as_str().to_owned();
            return Err(never(code, reason));
        }
        if preparation.is_some() {
            let code = DeclineCode::InputPreparationUnconfigured;
            return Err(never(code, "this device prepares no input"));
        }
        if coordinator.is_some() {
            let code = DeclineCode::CoordinatorUnsupported;
            return Err(never(code, "this device runs no coordinator"));
        }
        match agent_memory {
            // Without the tools for its memory a task runs as with `none`, and `IfAdmitted` asks for
            // just that.
            None
            | Some(
                AgentMemory::None | AgentMemory::ReadIfAdmitted | AgentMemory::ReadWriteIfAdmitted,
            ) => {}
            Some(AgentMemory::Read | AgentMemory::ReadWrite) => {
                let code = DeclineCode::AgentMemoryUnavailable;
                return Err(never(code, "this device has no memory for an agent"));
            }
        }
        if agent_memory_commit.is_some() {
            let code = DeclineCode::AgentMemoryCommitUnavailable;
            return Err(never(code, "this device has no memory for an agent"));
        }
        match terminal_projection {
            None | Some(TerminalProjection::None {}) => {}
            Some(TerminalProjection::ResultDocument { .. }) => {
                let code = DeclineCode::ResultContractUnknown;
                return Err(never(code, "this device returns no result document"));
            }
        }
        for (is_asked, what) in [
            (images.is_some(), "input images"),
            (home_access.is_some(), "readers of an agent home"),
            (required_toolsets.is_some(), "toolsets"),
            (required_skills.is_some(), "skills"),
            (message_egress.is_some(), "messages of an agent"),
        ] {
            if is_asked {
                return Err(missing(what));
            }
        }
        let instruction = match instruction {
            Some(Instruction::Text(text)) => text,
            Some(Instruction::Blob(_)) => {
                let code = DeclineCode::UnsupportedInput;
                return Err(never(code, "this device reads no instruction from a blob"));
            }
            None => unreachable!("only a prepared offer has no instruction"),
        };
        let limit = limits.and_then(|TaskLimits { max_duration_ms }| max_duration_ms);
        Ok(Self {
            agent: agent_ref,
            instruction,
            resume: match session {
                SessionSelection::Resume { session_ref } => {
                    Some(SessionRef(session_ref.as_str().to_owned()))
                }
                SessionSelection::Fresh {} => None,
            },
            target,
            time_limit: limit.map(|limit| Duration::from_millis(limit.get().unsigned_abs())),
        })
    }
}

/// Also when others stand beside them. A task must not run and then keep to itself what it was told to
/// send sealed.
pub(super) fn supported(offer: &SealedOffer) -> Result<(), Declined> {
    for (category, name) in [
        (SealedCategory::AgentMessage, "agent-message"),
        (SealedCategory::MemoryProjection, "memory-projection"),
    ] {
        if offer.sealing.categories.contains(category) {
            return Err(missing(format!("sealing of {name}")));
        }
    }
    Ok(())
}

fn never(code: DeclineCode, reason: impl Into<String>) -> Declined {
    Declined::Unable(Refusal {
        reason: reason.into(),
        code: Some(code),
        cause: None,
        retryable: false,
    })
}

fn missing(what: impl fmt::Display) -> Declined {
    let code = DeclineCode::OfferCapabilityMissing;
    never(code, format!("this device does not support {what}"))
}

/// The offer of an execution, as the journal keeps it.
pub(super) struct Stored {
    pub id: Uuid,
    pub task: NonEmpty,
    pub offer: Offer,
}

impl Stored {
    pub fn read(content: &str) -> Self {
        let envelope = Envelope::decode(content).ok();
        let stored = envelope.and_then(|envelope| {
            let id = Uuid::new(envelope.id()).ok()?;
            let task = NonEmpty::new(envelope.task_id()?).ok()?;
            match envelope.typed() {
                Ok(Payload::TaskOffer(offer)) => Some(Self {
                    id,
                    task,
                    offer: *offer,
                }),
                _ => None,
            }
        });
        let Some(stored) = stored else {
            unreachable!("only an offer that was read is stored")
        };
        stored
    }

    /// The terms under which the messages of the task are sealed.
    pub fn sealed_task(&self) -> Option<SealedTask> {
        match &self.offer {
            Offer::Plain(_) => None,
            Offer::Sealed(offer) => Some(SealedTask::new(self.task.clone(), offer)),
        }
    }
}
