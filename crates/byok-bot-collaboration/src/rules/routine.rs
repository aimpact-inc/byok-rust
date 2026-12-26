//! Work that a Bot starts by itself at planned times.

use super::deed::Doing;
use super::work::WorkClass;
use super::{Authority, Mode, Origin, Refusal, Thread, Title, WhyNot};
use crate::{BotId, ThreadId, TurnId};
use byok_host::schedule::Schedule;
use serde::{Deserialize, Serialize};

/// Routines of one Bot that have not ended.
pub const OPEN_ROUTINES_MAX: usize = 8;
/// A start that comes later than this after its time says so.
const LATE_MS: u64 = 60_000;
/// Nobody wants a missed start that is older.
const MISSED_MS: u64 = 7 * 24 * 60 * 60 * 1000;

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Routine {
    /// Of its thread too.
    pub id: ThreadId,
    pub bot: BotId,
    pub created_at: u64,
    pub lifecycle: Lifecycle,
    pub schedule: Schedule,
    pub prompt: Prompt,
    /// The lowest of all whose words the prompt and the times are.
    pub authority: Authority,
    /// Elasticity class for turns started by this routine (defaults to `Maintenance`, never `Required`).
    #[serde(default = "WorkClass::maintenance")]
    pub work_class: WorkClass,
    /// When it starts next. `None` when it is paused or has ended.
    pub next: Option<u64>,
    /// The latest time that has passed.
    pub last: Option<Passed>,
}

/// What every start of a routine is asked: 1 to 500 characters that are not all blank.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct Prompt(String);

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("the prompt of a routine has 1 to 500 characters and is not blank")]
pub struct PromptError;

impl Prompt {
    pub const MAX_CHARS: usize = 500;

    pub fn new(value: impl Into<String>) -> Result<Self, PromptError> {
        let value = value.into();
        if value.trim().is_empty() || value.chars().count() > Self::MAX_CHARS {
            return Err(PromptError);
        }
        Ok(Self(value))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// The first line, as far as it fits.
    pub fn title(&self) -> Title {
        let line = self.0.trim().lines().next().unwrap_or_default();
        let title: String = line.chars().take(Title::MAX_CHARS).collect();
        Title::new(title).unwrap_or_else(|_| unreachable!("a prompt is not blank"))
    }
}

impl TryFrom<String> for Prompt {
    type Error = PromptError;

    fn try_from(value: String) -> Result<Self, PromptError> {
        Self::new(value)
    }
}

impl From<Prompt> for String {
    fn from(prompt: Prompt) -> Self {
        prompt.0
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Lifecycle {
    Active,
    /// It makes up for nothing that it misses.
    Paused,
    /// Final.
    Ended,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Passed {
    pub planned: u64,
    pub became: Became,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "became", rename_all = "snake_case")]
pub enum Became {
    Turn {
        turn: TurnId,
        is_late: bool,
    },
    /// It started nothing, for example because the Bot is paused.
    Nothing {
        why: String,
    },
}

/// A routine whose time has come.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Come {
    /// It starts for this time.
    Start(Start),
    /// All that it missed is too old.
    TooOld,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Start {
    pub planned: u64,
    pub is_late: bool,
}

/// The routines of a Bot that have not ended. Everybody who opens or ends one writes this row, so
/// two at the same time cannot go over [`OPEN_ROUTINES_MAX`].
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct OpenRoutines {
    pub bot: BotId,
    pub routines: Vec<ThreadId>,
}

/// It holds for the next start. What runs goes on as it began.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "edit", rename_all = "snake_case")]
pub enum Edit {
    Change {
        schedule: Option<Schedule>,
        prompt: Option<Prompt>,
    },
    Pause,
    /// From now on. What it missed is over.
    Resume,
    End,
}

impl OpenRoutines {
    pub fn none(bot: BotId) -> Self {
        Self {
            bot,
            routines: Vec::new(),
        }
    }

    /// With one more, when there is room.
    pub fn with(&self, id: &ThreadId) -> Option<Self> {
        let mut next = self.clone();
        next.routines.push(id.clone());
        (next.routines.len() <= OPEN_ROUTINES_MAX).then_some(next)
    }

    pub fn without(&self, id: &ThreadId) -> Self {
        let mut next = self.clone();
        next.routines.retain(|it| it != id);
        next
    }
}

impl Routine {
    pub fn new(
        id: ThreadId,
        bot: BotId,
        schedule: Schedule,
        prompt: Prompt,
        authority: Authority,
        work_class: WorkClass,
        now: u64,
    ) -> Self {
        Self {
            id,
            bot,
            created_at: now,
            lifecycle: Lifecycle::Active,
            next: schedule.next(now),
            schedule,
            prompt,
            authority,
            work_class,
            last: None,
        }
    }

    /// What to do now, if anything.
    pub fn come(&self, now: u64) -> Option<Come> {
        self.next.filter(|at| *at <= now)?;
        Some(self.missed(now).map_or(Come::TooOld, |planned| {
            let is_late = now - planned > LATE_MS;
            Come::Start(Start { planned, is_late })
        }))
    }

    /// After its time has come. What passed is over, and `became` says what it did.
    pub fn passed(&self, became: Option<(Start, Became)>, now: u64) -> Self {
        let mut next = self.clone();
        if let Some((Start { planned, .. }, became)) = became {
            next.last = Some(Passed { planned, became });
        }
        next.next = next.after(now);
        next
    }

    /// The next time. One that has passed never comes again, also when this clock is slow.
    fn after(&self, now: u64) -> Option<u64> {
        let last = self.last.as_ref().map_or(0, |last| last.planned);
        self.schedule.next(now.max(last))
    }

    /// The same when its thread took no turn.
    pub fn refused(&self, start: Start, why: Refusal, now: u64) -> Self {
        let became = Became::Nothing {
            why: why.to_string(),
        };
        let mut next = self.passed(Some((start, became)), now);
        // Such a Bot never comes back.
        if why == Refusal::BotArchived {
            next.lifecycle = Lifecycle::Ended;
            next.next = None;
        }
        next
    }

    /// The latest time that has come, when it is not too old.
    fn missed(&self, now: u64) -> Option<u64> {
        let oldest = now.saturating_sub(MISSED_MS);
        let mut time = self.next.filter(|at| *at >= oldest);
        if time.is_none() {
            time = self.schedule.next(oldest.saturating_sub(1));
        }
        let mut latest = None;
        while let Some(at) = time.filter(|at| *at <= now) {
            latest = Some(at);
            time = self.schedule.next(at);
        }
        latest
    }

    /// `authority` is that of whoever changes it.
    pub fn edited(&self, edit: &Edit, authority: Authority, now: u64) -> Result<Self, Refusal> {
        let mut next = self.clone();
        match (self.lifecycle, edit) {
            (Lifecycle::Ended, Edit::End) => return Ok(next),
            (Lifecycle::Ended, _) => return Err(Refusal::RoutineEnded),
            (_, Edit::Change { schedule, prompt }) => {
                if let Some(prompt) = prompt {
                    next.prompt.clone_from(prompt);
                }
                if let Some(schedule) = schedule {
                    next.schedule.clone_from(schedule);
                }
                if next == *self {
                    return Ok(next);
                }
                next.authority = self.authority.min(authority);
                if next.schedule == self.schedule {
                    return Ok(next);
                }
            }
            (_, Edit::Pause) => next.lifecycle = Lifecycle::Paused,
            (Lifecycle::Active, Edit::Resume) => return Ok(next),
            (Lifecycle::Paused, Edit::Resume) => next.lifecycle = Lifecycle::Active,
            (_, Edit::End) => next.lifecycle = Lifecycle::Ended,
        }
        // It does not start any more, and the owner can see that.
        if let Some(Come::Start(Start { planned, .. })) = self.come(now) {
            let why = "it was changed before it could start".into();
            let became = Became::Nothing { why };
            next.last = Some(Passed { planned, became });
        }
        next.next = match next.lifecycle {
            Lifecycle::Active => next.after(now),
            Lifecycle::Paused | Lifecycle::Ended => None,
        };
        Ok(next)
    }
}

/// What the deeds of one turn do with routines.
impl Doing<'_> {
    pub(super) fn plan(
        &mut self,
        id: &ThreadId,
        schedule: &Schedule,
        prompt: &Prompt,
    ) -> Result<Thread, WhyNot> {
        let (bot, turn) = (self.asking.bot, self.asking.turn);
        self.may_plan()?;
        let open = self.open_routines();
        let open = open.with(id).ok_or(WhyNot::TooManyRoutines)?;
        self.affordable(true)?;
        let routine = Routine::new(
            id.clone(),
            bot.id().clone(),
            schedule.clone(),
            prompt.clone(),
            turn.authority,
            WorkClass::Maintenance,
            self.now,
        );
        let (origin, title) = (Origin::Routine, prompt.title());
        let thread = Thread::new(id.clone(), bot.id().clone(), origin, title, None, self.now);
        self.routines.push(routine);
        self.open_routines = Some(open);
        Ok(thread)
    }

    pub(super) fn edit_routine(&mut self, id: &ThreadId, edit: &Edit) -> Result<(), WhyNot> {
        self.may_plan()?;
        let authority = self.asking.turn.authority;
        let mut all = self.routines.iter().chain(self.asking.reach.routines);
        let routine = all
            .find(|routine| routine.id == *id)
            .filter(|routine| routine.bot == *self.asking.bot.id())
            .ok_or(WhyNot::NoRoutine)?;
        let next = routine.edited(edit, authority, self.now);
        let next = next.map_err(|_| WhyNot::NoRoutine)?;
        if next.lifecycle == Lifecycle::Ended {
            self.open_routines = Some(self.open_routines().without(id));
        }
        self.routines.retain(|routine| routine.id != *id);
        self.routines.push(next);
        Ok(())
    }

    /// A Bot that only observes changes no plan by itself.
    fn may_plan(&self) -> Result<(), WhyNot> {
        let (bot, turn) = (self.asking.bot, self.asking.turn);
        if bot.mode() == Mode::Observe && !turn.is_asked_by_owner() {
            return Err(WhyNot::OnlyObserves);
        }
        Ok(())
    }

    fn open_routines(&self) -> OpenRoutines {
        let open = self.open_routines.as_ref();
        let open = open.or(self.asking.reach.open_routines).cloned();
        open.unwrap_or_else(|| OpenRoutines::none(self.asking.bot.id().clone()))
    }
}
