//! What a plain offer asks this device to do.

use crate::executions::{Declined, Refusal};
use crate::memory::MemoryAccess;
use crate::sealed::SealedTask;
use byok_kernel::device::OpenFault;
use byok_runtime::SessionRef;
use byok_wire::v9::common::{AgentRef, InputImages, NonEmpty, SkillId, ToolsetId, Uuid};
use byok_wire::v9::lifecycle::DeclineCode;
use byok_wire::v9::offer::{
    AgentMemory, ExecutionTarget, Instruction, Offer, OfferTerms, PlainOffer, PreparationBinding,
    SealedOffer, SessionSelection, TaskLimits, TerminalProjection,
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
    /// `None` only on prepared offers (`ADR-0015`).
    pub instruction: Option<Instruction>,
    /// Set on prepared offers (`ADR-0015`).
    pub preparation: Option<PreparationBinding>,
    /// Policy revision from `egressPolicy.policyRevision` (verified against prepared artifacts).
    pub policy_revision: Option<String>,
    /// Without it the task begins a session.
    pub resume: Option<SessionRef>,
    pub target: ExecutionTarget,
    /// The task works beside a writer of the same agent, and only reads its home.
    pub is_reader: bool,
    /// For [`Work::time_limit`](crate::executions::Work::time_limit).
    pub time_limit: Option<Duration>,
    /// The agent only reads and coordinates, for [`Launch::read_only`](byok_runtime::Launch::read_only).
    pub coordinator: bool,
    /// For [`Images::of_prompt`](crate::images::Images::of_prompt).
    pub images: Option<InputImages>,
    /// For [`Work::result`](crate::executions::Work::result).
    pub result: Option<ResultContract>,
    /// Whoever admits the task must have every one, or decline.
    pub toolsets: Vec<ToolsetId>,
    /// Whoever admits the task must have every local skill pinned and unchanged, or decline.
    pub skills: Vec<SkillId>,
    /// For [`Work::message`](crate::executions::Work::message).
    pub message: Option<usize>,
    /// For [`HomeUse::memory`](crate::workspaces::HomeUse::memory).
    pub memory: Option<MemoryAccess>,
    /// An agent that takes no tools cannot do the task without it. Otherwise it runs without memory.
    pub needs_memory: bool,
}

/// Without the instruction, which belongs to the user.
impl fmt::Debug for Assignment {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Assignment")
            .field("agent", &self.agent)
            .field("has_preparation", &self.preparation.is_some())
            .field("resume", &self.resume)
            .field("target", &self.target)
            .field("is_reader", &self.is_reader)
            .field("time_limit", &self.time_limit)
            .field("coordinator", &self.coordinator)
            .field("has_result", &self.result.is_some())
            .field("toolsets", &self.toolsets)
            .field("skills", &self.skills)
            .field("message", &self.message)
            .field("memory", &self.memory)
            .field("needs_memory", &self.needs_memory)
            .finish_non_exhaustive()
    }
}

impl Assignment {
    /// Reads the content that [`Tasks`](super::Tasks) stores with an offer. Whatever this device
    /// cannot do is declined here, before a claim. This knows no keys, so it declines every sealed
    /// offer. [`TaskOutbox::assignment`](super::TaskOutbox::assignment) has them.
    pub fn read(content: &str) -> Result<Self, Declined> {
        Self::read_with_preparations(content, false)
    }

    pub fn read_with_preparations(content: &str, has_preparations: bool) -> Result<Self, Declined> {
        match Stored::read(content).offer {
            Offer::Plain(offer) => {
                Self::plain_with_preparations(offer.into_inner(), has_preparations)
            }
            Offer::Sealed(offer) => {
                supported(&offer)?;
                Err(Declined::Unopenable(OpenFault::KeyUnavailable))
            }
        }
    }

    /// Names every field of an offer, so that a new one does not compile until somebody has decided
    /// about it.
    pub fn plain(offer: PlainOffer) -> Result<Self, Declined> {
        Self::plain_with_preparations(offer, false)
    }

    pub fn plain_with_preparations(
        offer: PlainOffer,
        has_preparations: bool,
    ) -> Result<Self, Declined> {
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
            egress_policy,
            message_egress,
        } = terms;
        if native_sessions.is_some() {
            // The rules of the wire want this reason with this code.
            let code = DeclineCode::NativeSessionsUnsupported;
            let reason = code.as_str().to_owned();
            return Err(never(code, reason));
        }
        if preparation.is_some() {
            if !has_preparations {
                let code = DeclineCode::InputPreparationUnconfigured;
                return Err(never(code, "this device prepares no input"));
            }
            if matches!(
                terminal_projection,
                Some(TerminalProjection::ResultDocument { .. })
            ) {
                return Err(never(
                    DeclineCode::PreparationResultSchemaMismatch,
                    "prepared offers do not support structured result documents",
                ));
            }
            if images.is_some() {
                return Err(never(
                    DeclineCode::UnsupportedInput,
                    "prepared offers do not support input images",
                ));
            }
            if !matches!(agent_memory, Some(AgentMemory::None)) {
                return Err(never(
                    DeclineCode::AgentMemoryMismatch,
                    "prepared offers require agentMemory to be none",
                ));
            }
            if matches!(session, SessionSelection::Resume { .. }) {
                return Err(never(
                    DeclineCode::InvalidRequest,
                    "prepared offers cannot resume an existing session",
                ));
            }
            if coordinator.is_some() {
                return Err(never(
                    DeclineCode::CoordinatorUnsupported,
                    "a prepared offer cannot run as a coordinator",
                ));
            }
            if instruction.is_some() {
                return Err(never(
                    DeclineCode::InvalidRequest,
                    "prepared offers must not carry an instruction",
                ));
            }
        }
        let is_reader = home_access.is_some();
        let memory = match agent_memory {
            Some(AgentMemory::None) => None,
            Some(AgentMemory::Read | AgentMemory::ReadIfAdmitted) => Some(MemoryAccess::Read),
            // A home has one writer at a time, and a reader runs beside it.
            Some(AgentMemory::ReadWrite | AgentMemory::ReadWriteIfAdmitted) if is_reader => {
                let code = DeclineCode::AgentMemorySelectionInvalid;
                return Err(never(code, "a reader of the home cannot change the memory"));
            }
            // The wire leaves it to the device then.
            None if is_reader => Some(MemoryAccess::Read),
            None | Some(AgentMemory::ReadWrite | AgentMemory::ReadWriteIfAdmitted) => {
                Some(MemoryAccess::ReadWrite)
            }
        };
        let needs_memory = matches!(
            agent_memory,
            Some(AgentMemory::Read | AgentMemory::ReadWrite)
        );
        if agent_memory_commit.is_some() {
            let code = DeclineCode::AgentMemoryCommitUnavailable;
            let reason = "this device keeps what a task saves, also when the task fails";
            return Err(never(code, reason));
        }
        let result = match terminal_projection {
            None | Some(TerminalProjection::None {}) => None,
            Some(TerminalProjection::ResultDocument { contract, schema }) => {
                let result = ResultContract::new(&contract, schema);
                let code = DeclineCode::ResultContractUnknown;
                Some(result.map_err(|unknown| never(code, unknown.to_string()))?)
            }
        };
        if preparation.is_none() && instruction.is_none() {
            unreachable!("only a prepared offer has no instruction")
        }
        let policy_revision = egress_policy
            .as_ref()
            .map(|policy| policy.policy_revision.as_str().to_owned());
        let limit = limits.and_then(|TaskLimits { max_duration_ms }| max_duration_ms);
        Ok(Self {
            agent: agent_ref,
            instruction,
            preparation,
            policy_revision,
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
            images,
            result,
            message: message_egress
                .map(|message| usize::try_from(message.max_bytes.get()).unwrap_or_default()),
            toolsets: required_toolsets.map_or_else(Vec::new, |ids| ids.to_vec()),
            skills: required_skills.map_or_else(Vec::new, |ids| ids.to_vec()),
            memory,
            needs_memory,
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
    if offer
        .sealing
        .categories
        .contains(SealedCategory::TaskOutput)
    {
        // The Host gets both beside the report, and neither has a sealed form here. It writes these
        // terms itself: nothing that the client sealed covers them.
        if offer.terms.message_egress.is_some() {
            return Err(missing(
                "a plain message of an agent whose output is sealed",
            ));
        }
        if offer.terms.required_toolsets.is_some() {
            return Err(missing(
                "tools of the Host for an agent whose output is sealed",
            ));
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
