//! What a plain offer asks this device to do.

use crate::executions::{Declined, Refusal};
use byok_kernel::device::OpenFault;
use byok_runtime::SessionRef;
use byok_wire::v9::common::{AgentRef, ToolsetId, Uuid};
use byok_wire::v9::lifecycle::DeclineCode;
use byok_wire::v9::offer::{
    AgentMemory, ExecutionTarget, Instruction, Offer, OfferTerms, PlainOffer, SessionSelection,
    TaskLimits, TerminalProjection,
};
use byok_wire::v9::sealed::SealedCategory;
use byok_wire::v9::{Envelope, Payload, ResultContract};
use std::fmt;
use std::time::Duration;

/// A task that this device can take, as far as its offer says. Admission still has to find a
/// runtime for the target.
#[derive(Clone, PartialEq)]
pub struct Assignment {
    pub agent: AgentRef,
    pub instruction: Instruction,
    /// Without it the task begins a session.
    pub resume: Option<SessionRef>,
    pub target: ExecutionTarget,
    /// The task works beside a writer of the same agent, and only reads its home.
    pub is_reader: bool,
    /// For [`Work::time_limit`](crate::executions::Work::time_limit).
    pub time_limit: Option<Duration>,
    /// The agent only reads and coordinates, for [`Launch::read_only`](byok_runtime::Launch::read_only).
    pub coordinator: bool,
    /// For [`Work::result`](crate::executions::Work::result).
    pub result: Option<ResultContract>,
    /// Whoever admits the task must have every one, or decline.
    pub toolsets: Vec<ToolsetId>,
    /// For [`Work::message`](crate::executions::Work::message).
    pub message: Option<usize>,
}

/// Without the instruction, which belongs to the user.
impl fmt::Debug for Assignment {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Assignment")
            .field("agent", &self.agent)
            .field("resume", &self.resume)
            .field("target", &self.target)
            .field("is_reader", &self.is_reader)
            .field("time_limit", &self.time_limit)
            .field("coordinator", &self.coordinator)
            .field("has_result", &self.result.is_some())
            .field("toolsets", &self.toolsets)
            .field("message", &self.message)
            .finish_non_exhaustive()
    }
}

impl Assignment {
    /// Reads the content that [`Tasks`](super::Tasks) stores with an offer. Whatever this device
    /// cannot do is declined here, before a claim.
    pub fn read(content: &str) -> Result<Self, Declined> {
        match Stored::read(content).offer {
            Offer::Plain(offer) => Self::plain(offer.into_inner()),
            Offer::Sealed(offer) => {
                let categories = &offer.sealing.categories;
                // Also when others stand beside them. A task must not run and then keep to itself
                // what it was told to send sealed.
                for (category, name) in [
                    (SealedCategory::AgentMessage, "agent-message"),
                    (SealedCategory::MemoryProjection, "memory-projection"),
                ] {
                    if categories.contains(category) {
                        return Err(missing(format!("sealing of {name}")));
                    }
                }
                // The place for the keys of the scope: the offer that they open goes to
                // `Self::plain`.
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
        let result = match terminal_projection {
            None | Some(TerminalProjection::None {}) => None,
            Some(TerminalProjection::ResultDocument { contract, schema }) => {
                let result = ResultContract::new(&contract, schema);
                let code = DeclineCode::ResultContractUnknown;
                Some(result.map_err(|unknown| never(code, unknown.to_string()))?)
            }
        };
        for (is_asked, what) in [
            (images.is_some(), "input images"),
            (required_skills.is_some(), "skills"),
        ] {
            if is_asked {
                return Err(missing(what));
            }
        }
        let is_reader = home_access.is_some();
        if is_reader && matches!(session, SessionSelection::Resume { .. }) {
            let code = DeclineCode::ReaderSessionUnavailable;
            return Err(never(code, "this device keeps no session of a reader"));
        }
        let Some(instruction) = instruction else {
            unreachable!("only a prepared offer has no instruction")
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
            is_reader,
            time_limit: limit.map(|limit| Duration::from_millis(limit.get().unsigned_abs())),
            coordinator: coordinator.is_some(),
            result,
            message: message_egress
                .map(|message| usize::try_from(message.max_bytes.get()).unwrap_or_default()),
            toolsets: required_toolsets.map_or_else(Vec::new, |ids| ids.to_vec()),
        })
    }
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
    pub offer: Offer,
}

impl Stored {
    pub fn read(content: &str) -> Self {
        let envelope = Envelope::decode(content).ok();
        let stored = envelope.and_then(|envelope| {
            let id = Uuid::new(envelope.id()).ok()?;
            match envelope.typed() {
                Ok(Payload::TaskOffer(offer)) => Some(Self { id, offer: *offer }),
                _ => None,
            }
        });
        let Some(stored) = stored else {
            unreachable!("only an offer that was read is stored")
        };
        stored
    }
}
