use super::Refusal;
use crate::{BotId, ThreadId};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Bot {
    pub(super) id: BotId,
    pub(super) main: ThreadId,
    pub(super) standing: Standing,
    pub(super) mode: Mode,
    /// The last time when the owner stopped it.
    pub(super) stopped_at: Option<u64>,
}

/// What a Bot starts by itself, when neither a message nor an answer of the owner asks for it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Mode {
    Auto,
    /// It opens no threads. The end of its turn says what it would have opened.
    Observe,
}

/// Whether a Bot takes new work. When it stops, its work ends: see [`super::Command::Withdraw`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Standing {
    Active,
    /// The owner paused the Bot. It keeps its threads.
    Suspended,
    /// Final. A Bot that comes back is a new Bot.
    Archived,
}

impl Bot {
    pub fn id(&self) -> &BotId {
        &self.id
    }

    /// The thread that coordinates the others.
    pub fn main(&self) -> &ThreadId {
        &self.main
    }

    pub fn standing(&self) -> Standing {
        self.standing
    }

    pub fn mode(&self) -> Mode {
        self.mode
    }

    /// Whether the owner stopped the Bot after this time. What waited or ran then does not go on by
    /// itself, also when the Bot works again.
    pub(super) fn has_stopped_since(&self, time: u64) -> bool {
        self.standing != Standing::Active || self.stopped_at.is_some_and(|at| time <= at)
    }

    /// The time of what happens now. The clock of this Host can be behind the one that stopped the
    /// Bot, and what comes after the stop must not look older.
    pub(super) fn clock(&self, now: u64) -> u64 {
        let after = |at: u64| at.saturating_add(1);
        self.stopped_at.map_or(now, |at| now.max(after(at)))
    }

    pub(super) fn takes_work(&self) -> Result<(), Refusal> {
        match self.standing {
            Standing::Active => Ok(()),
            Standing::Suspended => Err(Refusal::BotSuspended),
            Standing::Archived => Err(Refusal::BotArchived),
        }
    }
}
