//! Unified Outbox types and pure transition rules.
//!
//! Outbox rows store routing metadata, attention tier, state, and a strictly monotonic
//! commit-ordered `change_seq`. Business bodies stay in their owning rows (`Answer`, `Card`,
//! `Question`, `Thread`, and host approval rows).

use super::messaging::{Attention, Audience, BlockKind};
use crate::{BotId, CardId, PersonId, QuestionId, ThreadId, TurnId};
use byok_kernel::AttemptId;
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};

/// The business object an Outbox entry points at.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(tag = "subject", rename_all = "snake_case")]
pub enum Subject {
    Answer {
        turn: TurnId,
    },
    Question {
        question: QuestionId,
    },
    Card {
        card: CardId,
    },
    ToolApproval {
        attempt: AttemptId,
        approval_id: String,
    },
    Blocked {
        thread: ThreadId,
        root: TurnId,
        kind: BlockKind,
    },
    Failed {
        turn: TurnId,
    },
    Review {
        thread: ThreadId,
        result: TurnId,
    },
}

impl Subject {
    /// Deterministic, bounded storage key safe for Postgres btree indexes and NUL-free checks.
    /// Two distinct subjects produce distinct keys without delimiter ambiguity.
    pub fn key(&self) -> String {
        let (prefix, parts): (&str, Vec<&str>) = match self {
            Self::Answer { turn } => ("answer", vec![turn.as_str()]),
            Self::Question { question } => ("question", vec![question.as_str()]),
            Self::Card { card } => ("card", vec![card.as_str()]),
            Self::ToolApproval {
                attempt,
                approval_id,
            } => (
                "tool_approval",
                vec![attempt.as_str(), approval_id.as_str()],
            ),
            Self::Blocked { thread, root, kind } => (
                "blocked",
                vec![thread.as_str(), root.as_str(), kind.as_str()],
            ),
            Self::Failed { turn } => ("failed", vec![turn.as_str()]),
            Self::Review { thread, result } => ("review", vec![thread.as_str(), result.as_str()]),
        };
        let encoded = serde_json::to_string(&(prefix, parts)).expect("string tuple is JSON");
        let digest = Sha256::digest(encoded.as_bytes());
        let mut hex = String::with_capacity(32);
        for byte in &digest[..16] {
            use std::fmt::Write as _;
            let _ = write!(hex, "{byte:02x}");
        }
        format!("{prefix}/{hex}")
    }
}

/// Lifecycle state of an Outbox entry.
///
/// Delivery status, read status (`Seen`), and completion/cancellation (`Resolved`/`Superseded`)
/// are distinct facts and must never substitute for one another.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum OutboxState {
    Open,
    Seen,
    Deferred { until: u64 },
    Resolved,
    Superseded,
}

impl OutboxState {
    pub fn is_open(self) -> bool {
        matches!(self, Self::Open)
    }

    pub fn is_terminal(self) -> bool {
        matches!(self, Self::Resolved | Self::Superseded)
    }

    pub fn wake_at(self) -> Option<u64> {
        match self {
            Self::Deferred { until } => Some(until),
            Self::Open | Self::Seen | Self::Resolved | Self::Superseded => None,
        }
    }
}

/// Per-owner sequence counter locked until commit so `change_seq` is strictly commit-ordered.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct OutboxHead {
    pub owner: PersonId,
    /// Next sequence number to assign (starts at 1; highest committed seq is `next_seq - 1`).
    pub next_seq: u64,
}

impl OutboxHead {
    pub fn new(owner: PersonId) -> Self {
        Self { owner, next_seq: 1 }
    }

    pub fn highest_seq(&self) -> u64 {
        self.next_seq.saturating_sub(1)
    }

    pub fn allocate(&mut self) -> u64 {
        let seq = self.next_seq;
        self.next_seq = self.next_seq.saturating_add(1);
        seq
    }
}

/// A lightweight Unified Outbox index entry without duplicated business body.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct OutboxItem {
    pub subject: Subject,
    pub owner: PersonId,
    pub bot: BotId,
    pub thread: ThreadId,
    pub audience: Audience,
    pub attention: Attention,
    pub state: OutboxState,
    pub created_seq: u64,
    pub change_seq: u64,
    pub created_at: u64,
    pub updated_at: u64,
}

/// Metadata needed to open or reopen an Outbox entry.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OpenItem {
    pub subject: Subject,
    pub owner: PersonId,
    pub bot: BotId,
    pub thread: ThreadId,
    pub audience: Audience,
    pub attention: Attention,
}

/// Pure transition: creates a new `Open` entry for `L1`/`L2`, or returns `None` for `L0`.
pub fn open_item(spec: OpenItem, seq: u64, now: u64) -> Option<OutboxItem> {
    if spec.attention == Attention::L0 {
        return None;
    }
    Some(OutboxItem {
        subject: spec.subject,
        owner: spec.owner,
        bot: spec.bot,
        thread: spec.thread,
        audience: spec.audience,
        attention: spec.attention,
        state: OutboxState::Open,
        created_seq: seq,
        change_seq: seq,
        created_at: now,
        updated_at: now,
    })
}

/// What event drives an Outbox item transition.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OutboxEvent {
    /// Re-open a previously terminal item (e.g. a turn unblocked and blocked again with the same
    /// `(thread, root, kind)`). An already `Open` item stays unchanged.
    Open,
    /// User viewed the item (`Open -> Seen`). Never resolves or resurrects terminal items.
    MarkSeen,
    /// Postpone review until `until` (`Open | Seen | Deferred -> Deferred`).
    Defer { until: u64 },
    /// Deferred timer reached (`Deferred -> Open`).
    Wake,
    /// Work resolved or decision recorded (`Open | Seen | Deferred -> Resolved`).
    Resolve,
    /// Work cancelled, expired, or closed without resolving (`Open | Seen | Deferred -> Superseded`).
    Supersede,
}

/// Computes the next state for an existing item, or `None` when the event is a no-op.
pub fn next_state(current: OutboxState, event: OutboxEvent, now: u64) -> Option<OutboxState> {
    let next = match (current, event) {
        (OutboxState::Open, OutboxEvent::MarkSeen) => OutboxState::Seen,
        (
            OutboxState::Open | OutboxState::Seen | OutboxState::Deferred { .. },
            OutboxEvent::Defer { until },
        ) => OutboxState::Deferred { until },
        (OutboxState::Deferred { until }, OutboxEvent::Wake) if until <= now => OutboxState::Open,
        (
            OutboxState::Open | OutboxState::Seen | OutboxState::Deferred { .. },
            OutboxEvent::Resolve,
        ) => OutboxState::Resolved,
        (
            OutboxState::Open | OutboxState::Seen | OutboxState::Deferred { .. },
            OutboxEvent::Supersede,
        ) => OutboxState::Superseded,
        (OutboxState::Resolved | OutboxState::Superseded, OutboxEvent::Open) => OutboxState::Open,
        (
            OutboxState::Open
            | OutboxState::Seen
            | OutboxState::Deferred { .. }
            | OutboxState::Resolved
            | OutboxState::Superseded,
            _,
        ) => return None,
    };
    (next != current).then_some(next)
}

/// Applies an event to an item with a freshly allocated `change_seq`, or returns `None` if no-op.
pub fn transition(item: &OutboxItem, event: OutboxEvent, seq: u64, now: u64) -> Option<OutboxItem> {
    let state = next_state(item.state, event, now)?;
    Some(OutboxItem {
        state,
        change_seq: seq,
        updated_at: now,
        ..item.clone()
    })
}

/// Page returned by Unified Outbox cursor synchronization.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OutboxPage {
    pub items: Vec<OutboxItem>,
    /// Inclusive cursor of the highest returned `change_seq`, or the input cursor when empty.
    pub next_cursor: u64,
}

impl OutboxItem {
    /// Seen and deferred still carry work. Only final business decisions age out.
    pub(crate) fn archive_at(&self, keep: byok_kernel::retention::Keep) -> Option<u64> {
        self.state
            .is_terminal()
            .then(|| keep.after(self.updated_at))
    }
}
