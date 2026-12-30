//! One thread: what waits in it, what runs, how the last turn ended and which session of the
//! runtime it continues.
//!
//! The row holds the open work of the thread and nothing of its history, so every command and
//! [`Thread::status`] need this one row, however long the conversation is.

use super::card::{CardEnd, Lost, NotRun, Step, stop};
use super::report::Untold;
use super::turn::{Authority, Ending, Failure, Quota, Source, Turn, TurnEnd};
use super::{
    ASKS_MAX, Ask, Bot, Effect, Full, Outcome, QuestionEnd, QuestionEnding, Refusal, Refused, Row,
};
use crate::{BotId, CardId, QuestionId, ThreadId, TurnId};
use byok_kernel::{InstallationId, RunId};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

/// Turns that can wait in one thread, together with the open asks: the end of an ask becomes a
/// turn. It bounds the rows of every command.
pub const QUEUE_MAX: usize = 64;
/// An idle thread that nobody shelved closes after this time.
pub const AUTO_CLOSE_MS: u64 = 7 * DAY_MS;
/// The owner is asked what to do with a result that stayed unread this long.
pub const REVIEW_AFTER_MS: u64 = 3 * DAY_MS;
const DAY_MS: u64 = 24 * 60 * 60 * 1000;

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Thread {
    pub(super) id: ThreadId,
    pub(super) bot: BotId,
    pub(super) origin: Origin,
    pub(super) title: Title,
    created_at: u64,
    /// Turns that were ever queued here. Retention removes turns, so they cannot be counted.
    turns: u64,
    /// The key of the model that the thread works with. The first run sets it when it is absent.
    /// The main thread has none: it uses the model that the owner chose for coordinating.
    provider: Option<String>,
    /// Why the Bot chose that model. Absent when it did not.
    provider_reason: Option<String>,
    /// The model that the thread would have, if it could have taken work.
    pub(super) replaces: Option<Replaced>,
    /// The account of the last run. The Host stays with it while it can take work, because another
    /// one cannot continue the session or use the cache of the vendor.
    account: Option<Account>,
    pub(super) state: State,
    running: Option<Running>,
    last: Option<Last>,
    /// Since when the thread can have been idle. A thread in which no turn has ended has no
    /// time.
    quiet_since: Option<u64>,
    cleared: Option<Cleared>,
    /// Each of them has work for its root here, and the limits of a root bound that.
    pub(super) untold: Vec<Untold>,
}

/// The owner picked a model for new threads of the Bot, and it could take no work when the thread got
/// its own.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Replaced {
    pub picked: String,
    pub reason: WhyReplaced,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WhyReplaced {
    /// The owner has to sign in again.
    ReauthRequired,
    ProviderExhausted,
    /// Every other reason, for example that the device does not have it.
    Unavailable,
}

/// Where the owner cleared the context the last time. Every message stays, and the Bot starts anew:
/// see [`Thread::remembers`].
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Cleared {
    pub at: u64,
    /// The position of the last turn before the mark.
    pub after: u64,
    /// Turns before the mark that the Bot answers in the new context: they had not started, or had
    /// to start again.
    pub waiting: Vec<TurnId>,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Origin {
    /// Each Bot has one from its creation. It coordinates the others and never closes.
    Main,
    Owner,
    /// The Bot opened it from another thread.
    Bot {
        opened_in: ThreadId,
    },
    /// It belongs to a routine and closes only after the routine ends.
    Routine,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
#[expect(clippy::large_enum_variant, reason = "a decision holds one thread")]
pub enum State {
    Open(Open),
    Closed { at: u64 },
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Open {
    /// The next turn is the first. Work of the owner stands before background work. Only a default
    /// answer in the main thread stands behind all that came before it, until the owner writes.
    queue: Vec<Queued>,
    /// In the order in which the Bot asked.
    asks: Vec<Ask>,
    session: SessionSlot,
    shelf: Option<Shelf>,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Queued {
    pub turn: TurnId,
    pub root: TurnId,
    pub since: u64,
    pub lane: Lane,
    /// Until when the owner's next message joins this turn.
    pub joins_until: Option<u64>,
    pub block: Option<Block>,
    /// How many of its runs a device did not start: 0 or 1.
    pub tries: u8,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub is_dream: bool,
}

/// Which work goes first. A lane goes ahead of the lanes below it. What runs is never interrupted.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Lane {
    /// The owner waits for it.
    Foreground,
    /// Nobody waits for it: a schedule or an event started it, or the main thread handed it out.
    Background,
}

/// Why the next turn cannot start until somebody acts. The Host tries again after a change.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "why", rename_all = "snake_case")]
pub enum Block {
    BudgetExhausted,
    /// The Host cannot make an offer, for example because the model is gone.
    NoOffer {
        reason: String,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Running {
    pub turn: TurnId,
    pub root: TurnId,
    pub lane: Lane,
    /// See [`Queued::tries`].
    pub tries: u8,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub is_dream: bool,
    pub run: RunId,
    pub since: u64,
    /// When the device took the run. Until then the run only waits for the device.
    pub claimed_at: Option<u64>,
    pub device: InstallationId,
    pub setup: Setup,
    pub session: Plan,
    /// The owner asked to stop it. The Host has the request.
    pub cancelling: bool,
}

/// What a session of a runtime depends on. A session continues only while all of it is the same.
/// Vendors charge the cached price only for a request that starts exactly like the one before.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Setup {
    pub provider: String,
    pub runtime: String,
    pub account: Account,
    /// Digest of everything that stands before the first message: the persona, the standing
    /// instructions, the tools with their schemas, and options that a vendor's cache depends on.
    /// What changes from turn to turn has no place there. It goes into the new message.
    pub opening: String,
    /// The runtime can continue a session in the mode that this thread needs. The main thread
    /// needs a mode that not every runtime can continue.
    pub can_resume: bool,
}

/// Which sign-in of the runtime pays.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Account {
    /// The one that the runtime uses by itself.
    Default,
    Named(String),
}

/// How a run gets its session.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "plan", rename_all = "snake_case")]
pub enum Plan {
    /// A new one. `reset` says why an earlier one does not continue.
    Fresh {
        reset: Option<Reset>,
    },
    Resume {
        session: String,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Reset {
    Cleared,
    Retarget,
    /// The session is on another device.
    DeviceChanged,
    Reopen,
    ResumeFailed,
    RuntimeChanged,
    AccountChanged,
    OpeningChanged,
}

/// Who holds the session of an open thread. A device keeps a session until [`Effect::Release`],
/// so each session has exactly one holder.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "held", rename_all = "snake_case")]
enum SessionSlot {
    None {
        reset: Option<Reset>,
    },
    Idle {
        device: InstallationId,
        setup: Setup,
        session: String,
    },
    /// The running turn has it and gives it back. A thread that was closed in between does not
    /// take it back.
    Lent,
}

/// How the last turn ended, and whether the owner has seen it.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Last {
    pub turn: TurnId,
    pub at: u64,
    pub ending: Ending,
    /// The turn with which the thread goes on by itself.
    pub next: Option<TurnId>,
    pub seen: bool,
    pub reset: Option<Reset>,
    /// Files of the Bot's memory that a worker changed although it may only read them.
    pub memory_changed: Vec<String>,
}

/// The owner's choice about a result that waits for review.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "shelf", rename_all = "snake_case")]
pub enum Shelf {
    /// No reminder and no automatic close, until the owner writes or resumes.
    Parked { result: TurnId },
    /// It holds for this result only.
    Later { result: TurnId, until: u64 },
}

/// 1 to 80 characters that are not all blank.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct Title(String);

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("a title has 1 to 80 characters and is not blank")]
pub struct TitleError;

impl Title {
    pub const MAX_CHARS: usize = 80;

    pub fn new(value: impl Into<String>) -> Result<Self, TitleError> {
        let value = value.into();
        if value.trim().is_empty() || value.chars().count() > Self::MAX_CHARS {
            return Err(TitleError);
        }
        Ok(Self(value))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl TryFrom<String> for Title {
    type Error = TitleError;
    fn try_from(value: String) -> Result<Self, TitleError> {
        Self::new(value)
    }
}

impl From<Title> for String {
    fn from(value: Title) -> Self {
        value.0
    }
}

/// Facts of this moment that no row holds.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Live {
    /// The running turn asks whether it may use a tool.
    pub approval: Option<String>,
    pub quota: QuotaNow,
    /// The next turn waits for a slot.
    pub full: Option<Full>,
    /// When the routine of the thread runs next.
    pub next_run_at: Option<u64>,
}

/// The quota of the thread's provider now.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum QuotaNow {
    #[default]
    Unread,
    Available,
    Exhausted(Quota),
}

/// What a thread shows. The first that holds in this order wins. No row stores it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Status {
    Resolved {
        closed_at: u64,
    },
    NeedsYou(Need),
    Working {
        turn: TurnId,
    },
    /// The action of an approved card has not ended.
    Acting {
        card: CardId,
    },
    Waiting {
        turn: TurnId,
        full: Option<Full>,
    },
    /// A result that the owner has not seen. The main thread shows [`Thread::unread`] instead.
    ReadyForReview {
        turn: TurnId,
    },
    Idle(Idle),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Need {
    Question { question: QuestionId },
    Card { card: CardId },
    Approval { approval: String },
    Blocked { turn: TurnId, block: Block },
    Quota(Quota),
    Failed { turn: TurnId, failure: Failure },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Idle {
    Scheduled { next_run_at: u64 },
    Note(String),
    Quiet,
}

/// A result that the owner can close, park or put off.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Review {
    pub result: TurnId,
    /// Absent for a parked thread.
    pub due: Option<u64>,
}

impl Thread {
    pub(super) fn new(
        id: ThreadId,
        bot: BotId,
        origin: Origin,
        title: Title,
        provider: Option<String>,
        now: u64,
    ) -> Self {
        Self {
            id,
            bot,
            origin,
            title,
            created_at: now,
            turns: 0,
            provider,
            provider_reason: None,
            replaces: None,
            account: None,
            state: State::Open(Open {
                queue: Vec::new(),
                asks: Vec::new(),
                session: SessionSlot::None { reset: None },
                shelf: None,
            }),
            running: None,
            last: None,
            quiet_since: None,
            cleared: None,
            untold: Vec::new(),
        }
    }

    pub fn id(&self) -> &ThreadId {
        &self.id
    }

    pub fn bot(&self) -> &BotId {
        &self.bot
    }

    pub fn origin(&self) -> &Origin {
        &self.origin
    }

    pub fn title(&self) -> &Title {
        &self.title
    }

    pub fn provider(&self) -> Option<&str> {
        self.provider.as_deref()
    }

    pub fn provider_reason(&self) -> Option<&str> {
        self.provider_reason.as_deref()
    }

    /// Which model of the owner this one replaces, and why. `None` once the Bot chose another one for
    /// the open thread, and when the owner named the model of the thread.
    pub fn replaces(&self) -> Option<&Replaced> {
        self.replaces.as_ref()
    }

    pub fn account(&self) -> Option<&Account> {
        self.account.as_ref()
    }

    pub fn created_at(&self) -> u64 {
        self.created_at
    }

    /// The turns that ever came here. The newest one has this [`Turn::ordinal`].
    pub fn turns(&self) -> u64 {
        self.turns
    }

    /// When a turn last came, began or ended here, or the thread closed.
    pub fn moved_at(&self) -> u64 {
        let closed = match &self.state {
            State::Closed { at } => Some(*at),
            State::Open(_) => None,
        };
        let running = self.running.as_ref().map(|running| running.since);
        let ended = self.last.as_ref().map(|last| last.at);
        let queued = self.queue().iter().map(|queued| queued.since);
        let times = queued.chain(closed).chain(running).chain(ended);
        times.fold(self.created_at, u64::max)
    }

    pub fn is_main(&self) -> bool {
        matches!(self.origin, Origin::Main)
    }

    pub fn is_open(&self) -> bool {
        matches!(self.state, State::Open(_))
    }

    pub fn running(&self) -> Option<&Running> {
        self.running.as_ref()
    }

    pub fn last(&self) -> Option<&Last> {
        self.last.as_ref()
    }

    pub fn queue(&self) -> &[Queued] {
        match &self.state {
            State::Open(open) => &open.queue,
            State::Closed { .. } => &[],
        }
    }

    pub fn asks(&self) -> &[Ask] {
        match &self.state {
            State::Open(open) => &open.asks,
            State::Closed { .. } => &[],
        }
    }

    /// The roots with results that the main thread has not heard of. A command that can end their
    /// work needs their rows.
    pub fn untold_roots(&self) -> BTreeSet<&TurnId> {
        self.untold.iter().map(|it| &it.root).collect()
    }

    /// When the first open question takes its default answer. While the Bot is stopped it does
    /// not, however late it is.
    pub fn question_due_at(&self) -> Option<u64> {
        let due = self.asks().iter().filter_map(|ask| match ask {
            Ask::Question { expires_at, .. } => *expires_at,
            Ask::Card { .. } => None,
        });
        due.min()
    }

    /// When the first [`Step`] of an open card is over.
    pub fn card_due_at(&self) -> Option<u64> {
        let due = self.asks().iter().filter_map(|ask| match ask {
            Ask::Card { step, .. } => Some(step.ends_at()),
            Ask::Question { .. } => None,
        });
        due.min()
    }

    /// The turn that starts next, when nothing runs. A store that has room for one more run takes
    /// the thread whose next turn is the smallest `(lane, since)`.
    pub fn next(&self) -> Option<&Queued> {
        match self.running {
            Some(_) => None,
            None => self.queue().first(),
        }
    }

    /// The turn that the owner's next message can join.
    pub fn joinable(&self, now: u64) -> Option<&TurnId> {
        let open = |queued: &&Queued| queued.joins_until.is_some_and(|until| now < until);
        self.queue().iter().find(open).map(|queued| &queued.turn)
    }

    pub fn status(&self, live: &Live) -> Status {
        let open = match &self.state {
            State::Closed { at } => return Status::Resolved { closed_at: *at },
            State::Open(open) => open,
        };
        let question = open.asks.iter().find_map(|ask| match ask {
            Ask::Question { question, .. } => Some(question.clone()),
            Ask::Card { .. } => None,
        });
        if let Some(question) = question {
            return Status::NeedsYou(Need::Question { question });
        }
        let card = |pending: bool| {
            open.asks.iter().find_map(|ask| match ask {
                Ask::Card { card, .. } if ask.is_pending() == pending => Some(card.clone()),
                Ask::Card { .. } | Ask::Question { .. } => None,
            })
        };
        if let Some(card) = card(true) {
            return Status::NeedsYou(Need::Card { card });
        }
        if let Some(approval) = &live.approval {
            return Status::NeedsYou(Need::Approval {
                approval: approval.clone(),
            });
        }
        let blocked = open.queue.iter().find_map(|queued| {
            let block = queued.block.clone()?;
            Some(Need::Blocked {
                turn: queued.turn.clone(),
                block,
            })
        });
        if let Some(need) = blocked {
            return Status::NeedsYou(need);
        }
        if let QuotaNow::Exhausted(quota) = &live.quota {
            return Status::NeedsYou(Need::Quota(quota.clone()));
        }
        if let Some(running) = &self.running {
            return Status::Working {
                turn: running.turn.clone(),
            };
        }
        if let Some(card) = card(false) {
            return Status::Acting { card };
        }
        if let Some(next) = open.queue.first() {
            return Status::Waiting {
                turn: next.turn.clone(),
                full: live.full,
            };
        }
        let idle = |note: Option<&String>| {
            Status::Idle(match (live.next_run_at, note) {
                (Some(next_run_at), _) => Idle::Scheduled { next_run_at },
                (None, Some(note)) => Idle::Note(note.clone()),
                (None, None) => Idle::Quiet,
            })
        };
        let Some(last) = &self.last else {
            return idle(None);
        };
        match &last.ending {
            Ending::Succeeded { .. } if !self.is_main() && !last.seen => Status::ReadyForReview {
                turn: last.turn.clone(),
            },
            Ending::Succeeded { note } => idle(note.as_ref()),
            Ending::Failed {
                failure: Failure::Quota(_),
            } if live.quota == QuotaNow::Available => idle(None),
            Ending::Failed {
                failure: Failure::Quota(quota),
            } => Status::NeedsYou(Need::Quota(quota.clone())),
            Ending::Failed { failure } => Status::NeedsYou(Need::Failed {
                turn: last.turn.clone(),
                failure: failure.clone(),
            }),
            Ending::Cancelled | Ending::Superseded => idle(None),
        }
    }

    /// Another thread than the main one works, waits for something, or needs the owner. A store
    /// counts these threads for each Bot, so nothing but the row decides it. The quota of now is
    /// not in the row: a thread without work is not active when its model has none, and one whose
    /// last turn failed for want of it is active until its next turn, even when it is back.
    pub fn is_active(&self) -> bool {
        if self.is_main() {
            return false;
        }
        match self.status(&Live::default()) {
            Status::NeedsYou(_)
            | Status::Working { .. }
            | Status::Acting { .. }
            | Status::Waiting { .. } => true,
            Status::Resolved { .. } | Status::ReadyForReview { .. } | Status::Idle(_) => false,
        }
    }

    /// The main thread has a result that the owner has not seen.
    pub fn unread(&self) -> bool {
        self.is_main() && self.last.as_ref().is_some_and(Last::is_unseen_result)
    }

    /// When the thread can close by itself, whatever the live facts are. A store finds idle
    /// threads by this time and then asks [`Self::closes_at`].
    pub fn may_close_at(&self) -> Option<u64> {
        // A quota that is available again ends the need of a thread that failed for it.
        self.closes_at(&Live {
            quota: QuotaNow::Available,
            ..Live::default()
        })
    }

    /// When the thread closes by itself.
    pub fn closes_at(&self, live: &Live) -> Option<u64> {
        let State::Open(open) = &self.state else {
            return None;
        };
        let parked = matches!(open.shelf, Some(Shelf::Parked { .. }));
        let idle = matches!(self.status(live), Status::Idle(_));
        if parked || !idle || !self.reviewable() {
            return None;
        }
        Some(self.quiet_since?.saturating_add(AUTO_CLOSE_MS))
    }

    /// The result that the owner is asked about.
    pub fn review(&self, live: &Live) -> Option<Review> {
        let State::Open(open) = &self.state else {
            return None;
        };
        if !self.reviewable() {
            return None;
        }
        if let Some(Shelf::Parked { result }) = &open.shelf {
            return Some(Review {
                result: result.clone(),
                due: None,
            });
        }
        let Status::ReadyForReview { turn } = self.status(live) else {
            return None;
        };
        let due = match &open.shelf {
            Some(Shelf::Later { result, until }) if *result == turn => *until,
            Some(_) | None => self.last.as_ref()?.at.saturating_add(REVIEW_AFTER_MS),
        };
        Some(Review {
            result: turn,
            due: Some(due),
        })
    }

    /// Threads that exist for one piece of work. The others stay as long as what they belong to.
    fn reviewable(&self) -> bool {
        match self.origin {
            Origin::Owner | Origin::Bot { .. } => true,
            Origin::Main | Origin::Routine => false,
        }
    }

    /// A routine starts each run the same way.
    fn keeps_session(&self) -> bool {
        !matches!(self.origin, Origin::Routine)
    }

    /// None in a closed thread, where nothing is asked.
    fn asks_mut(&mut self) -> Option<&mut Vec<Ask>> {
        self.open().ok().map(|open| &mut open.asks)
    }

    fn open(&mut self) -> Result<&mut Open, Refusal> {
        match &mut self.state {
            State::Open(open) => Ok(open),
            State::Closed { .. } => Err(Refusal::ThreadClosed),
        }
    }

    pub(super) fn belongs_to(&self, bot: &BotId) -> Result<(), Refusal> {
        if self.bot == *bot {
            Ok(())
        } else {
            Err(Refusal::WrongRow)
        }
    }

    /// Whether a new message has to wait for something. Blocked work does not count: it waits
    /// for the owner.
    pub(super) fn is_busy(&self) -> bool {
        self.running.is_some() || self.queue().iter().any(|queued| queued.block.is_none())
    }

    /// Takes the owner's message as a sign that the thread is in use again.
    pub(super) fn unshelve(&mut self) -> Result<(), Refusal> {
        self.open()?.shelf = None;
        Ok(())
    }

    /// Queues a new turn in its place.
    pub(super) fn add(&mut self, new: New, now: u64) -> Result<Turn, Refusal> {
        // An answer of the owner is a root of its own.
        let is_default = matches!(new.source, Source::Answer { .. }) && new.root != new.id;
        let is_dream = matches!(new.source, Source::Dream { .. });
        let queued = Queued {
            turn: new.id.clone(),
            root: new.root.clone(),
            since: now,
            lane: new.lane,
            joins_until: new.joins_until,
            block: None,
            tries: 0,
            is_dream,
        };
        let ordinal = self.enqueue(queued, is_default && self.is_main())?;
        Ok(Turn {
            id: new.id,
            thread: self.id.clone(),
            root: new.root,
            ordinal,
            authority: new.authority,
            audience: new.audience,
            work_class: new.work_class,
            source: new.source,
        })
    }

    /// Lets another model do the work from the next turn on. What waited for the old one can
    /// start again.
    pub(super) fn retarget(&mut self, provider: String, reason: String) {
        self.provider = Some(provider);
        self.provider_reason = Some(reason);
        self.replaces = None;
        if let State::Open(open) = &mut self.state {
            // A turn of the owner can wait in front of the blocked one.
            for queued in &mut open.queue {
                queued.block = None;
            }
        }
    }

    /// Puts a turn in its place, or at the end, and returns its position in the thread's history.
    fn enqueue(&mut self, queued: Queued, goes_last: bool) -> Result<u64, Refusal> {
        let open = self.open()?;
        if !open.has_room() {
            return Err(Refusal::QueueFull);
        }
        let queue = &mut open.queue;
        // Messages join the newest turn only, so that the conversation keeps its order.
        for other in queue.iter_mut() {
            other.joins_until = None;
        }
        let is_of_owner = queued.lane == Lane::Foreground && queued.root == queued.turn;
        if is_of_owner {
            // What went last before goes ahead of background work again.
            queue.sort_by_key(|other| other.lane);
        }
        let last = queue.iter().rposition(|other| other.lane <= queued.lane);
        let place = last.map_or(0, |last| last + 1);
        queue.insert(if goes_last { queue.len() } else { place }, queued);
        self.turns += 1;
        Ok(self.turns)
    }

    /// When the question gets its default answer, if it is open here and if it has one.
    pub(super) fn question(&self, id: &QuestionId) -> Option<Option<u64>> {
        self.asks().iter().find_map(|ask| match ask {
            Ask::Question {
                question,
                expires_at,
                ..
            } if question == id => Some(*expires_at),
            Ask::Question { .. } | Ask::Card { .. } => None,
        })
    }

    pub(super) fn card(&self, id: &CardId) -> Option<&Step> {
        self.asks().iter().find_map(|ask| match ask {
            Ask::Card { card, step, .. } if card == id => Some(step),
            Ask::Card { .. } | Ask::Question { .. } => None,
        })
    }

    /// Whether the thread has room for one more ask and for the turn that follows from it.
    pub(super) fn can_ask(&self) -> bool {
        match &self.state {
            State::Open(open) => open.asks.len() < ASKS_MAX && open.has_room(),
            State::Closed { .. } => false,
        }
    }

    /// The caller has checked [`Self::can_ask`].
    pub(super) fn ask(&mut self, ask: Ask) {
        if let Some(asks) = self.asks_mut() {
            asks.push(ask);
        }
    }

    pub(super) fn set_card(&mut self, id: &CardId, to: Step) {
        for ask in self.asks_mut().into_iter().flatten() {
            if let Ask::Card { card, step, .. } = ask
                && card == id
            {
                step.clone_from(&to);
            }
        }
    }

    pub(super) fn settle_card(&mut self, id: &CardId) {
        if let Some(asks) = self.asks_mut() {
            asks.retain(|ask| !matches!(ask, Ask::Card { card, .. } if card == id));
        }
    }

    pub(super) fn settle_question(&mut self, id: &QuestionId) {
        if let Some(asks) = self.asks_mut() {
            asks.retain(|ask| !matches!(ask, Ask::Question { question, .. } if question == id));
        }
    }

    /// The question stays open until the owner answers.
    pub(super) fn drop_default(&mut self, id: &QuestionId) {
        for ask in self.asks_mut().into_iter().flatten() {
            if let Ask::Question {
                question,
                expires_at,
                ..
            } = ask
                && question == id
            {
                *expires_at = None;
            }
        }
    }

    /// Drops the occurrence of a routine that still waits. A newer one takes its place. Work that
    /// another turn handed over stays: it is charged to the root of that turn, and an occurrence
    /// is its own root.
    pub(super) fn supersede(&mut self, now: u64) -> Result<Vec<Row>, Refusal> {
        if !matches!(self.origin, Origin::Routine) {
            return Ok(Vec::new());
        }
        let queue = &mut self.open()?.queue;
        let old = queue.extract_if(.., |queued| {
            queued.lane == Lane::Background && queued.root == queued.turn
        });
        Ok(old
            .map(|queued| end(queued.turn, Ending::Superseded, now))
            .collect())
    }

    /// Drops any nightly dreaming turn that still waits so an offline device never piles up
    /// multiple stale consolidation turns.
    pub(super) fn supersede_dream(&mut self, now: u64) -> Result<Vec<Row>, Refusal> {
        let queue = &mut self.open()?.queue;
        let next = queue.first().map(|queued| queued.turn.clone());
        let old = queue.extract_if(.., |queued| queued.is_dream);
        let rows: Vec<Row> = old
            .map(|queued| end(queued.turn, Ending::Superseded, now))
            .collect();
        if !rows.is_empty() {
            if queue.first().map(|queued| &queued.turn) != next.as_ref() {
                self.unblock();
            }
            self.stop_joining_when_idle();
        }
        Ok(rows)
    }

    /// Ends everything that waits. The last result stays: what never started has none.
    pub(super) fn drain(&mut self, now: u64) -> Result<Vec<Row>, Refusal> {
        self.drain_if(|_| true, now)
    }

    fn drain_if(&mut self, ends: impl Fn(&Queued) -> bool, now: u64) -> Result<Vec<Row>, Refusal> {
        let queue = &mut self.open()?.queue;
        let next = queue.first().map(|queued| queued.turn.clone());
        let ended = queue.extract_if(.., |queued| ends(queued));
        let rows: Vec<Row> = ended
            .map(|queued| end(queued.turn, Ending::Cancelled, now))
            .collect();
        if !rows.is_empty() {
            if queue.first().map(|queued| &queued.turn) != next.as_ref() {
                self.unblock();
            }
            self.stop_joining_when_idle();
            self.rest(now);
        }
        Ok(rows)
    }

    /// Notes which turn continues the one that just ended.
    pub(super) fn goes_on_in(&mut self, next: Option<TurnId>) {
        if let Some(last) = &mut self.last {
            last.next = next;
        }
    }

    // A stop races the handoff to a continuation. Cancelling it in the queue leaves
    // last.next intact, so the link alone does not say that work is still active.
    pub(super) fn cancel_target<'a>(&'a self, turn: &'a TurnId) -> &'a TurnId {
        self.last()
            .filter(|last| last.turn == *turn)
            .and_then(|last| last.next.as_ref())
            .filter(|id| {
                self.running().is_some_and(|running| &running.turn == *id)
                    || self.queue().iter().any(|queued| &queued.turn == *id)
            })
            .unwrap_or(turn)
    }

    /// Ends one turn that waits, and leaves the last result as it is. `None` when it does not
    /// wait here.
    pub(super) fn cancel_queued(&mut self, turn: &TurnId, now: u64) -> Option<Row> {
        let queue = &mut self.open().ok()?.queue;
        let place = queue.iter().position(|queued| queued.turn == *turn)?;
        queue.remove(place);
        if place == 0 {
            self.unblock();
        }
        self.stop_joining_when_idle();
        self.rest(now);
        Some(end(turn.clone(), Ending::Cancelled, now))
    }

    pub fn cleared(&self) -> Option<&Cleared> {
        self.cleared.as_ref()
    }

    /// Whether the Bot can be told about this turn of the thread, which has this
    /// [`Turn::ordinal`].
    pub fn remembers(&self, turn: &TurnId, ordinal: u64) -> bool {
        let kept = |mark: &Cleared| ordinal > mark.after || mark.waiting.contains(turn);
        self.cleared.as_ref().is_none_or(kept)
    }

    /// Forgets everything up to now. A running turn goes on, and nobody continues its session. `None`
    /// when there is nothing to forget.
    pub(super) fn clear(&mut self, now: u64) -> Result<Option<Vec<Effect>>, Refusal> {
        let mark = Cleared {
            at: now,
            after: self.turns,
            waiting: self
                .queue()
                .iter()
                .map(|queued| queued.turn.clone())
                .collect(),
        };
        let before = self.cleared.as_ref();
        let same = before.is_some_and(|it| (it.after, &it.waiting) == (mark.after, &mark.waiting));
        let open = self.open()?;
        if mark.after == 0 || (same && matches!(open.session, SessionSlot::None { .. })) {
            return Ok(None);
        }
        let reset = Some(Reset::Cleared);
        let session = std::mem::replace(&mut open.session, SessionSlot::None { reset });
        self.cleared = Some(mark);
        let released = match session {
            SessionSlot::Idle {
                device, session, ..
            } => Some(Effect::Release { device, session }),
            // The end of the running turn finds that nobody takes its session back.
            SessionSlot::None { .. } | SessionSlot::Lent => None,
        };
        Ok(Some(released.into_iter().collect()))
    }

    /// Ends everything from before the stop of the Bot: what waits, and the running turn in the same
    /// way as when the owner stops only that.
    pub(super) fn withdraw(&mut self, bot: &Bot, now: u64) -> (Vec<Row>, Vec<Effect>) {
        let old = |queued: &Queued| bot.has_stopped_since(queued.since);
        self.forget_stopped(bot);
        let ended = self.drain_if(old, now).unwrap_or_default();
        let running = self
            .running
            .as_ref()
            .filter(|running| bot.has_stopped_since(running.since))
            .map(|running| running.turn.clone());
        let cancelled = running.and_then(|turn| self.cancel_running(&turn));
        (ended, cancelled.into_iter().collect())
    }

    /// Asks the Host to stop the running turn. `None` when it does not run or the Host knows.
    pub(super) fn cancel_running(&mut self, turn: &TurnId) -> Option<Effect> {
        let running = self.running.as_mut()?;
        if running.turn != *turn || running.cancelling {
            return None;
        }
        running.cancelling = true;
        Some(Effect::CancelRun {
            run: running.run.clone(),
        })
    }

    /// Whether this changes the block of the next turn.
    pub(super) fn block(&mut self, block: Block) -> Result<bool, Refusal> {
        let next = self.open()?.queue.first_mut();
        let next = next.ok_or(Refusal::NothingToStart)?;
        let block = Some(block);
        let changed = next.block != block;
        next.block = block;
        // A blocked turn takes no more messages: a larger request does not fit better.
        next.joins_until = None;
        self.stop_joining_when_idle();
        Ok(changed)
    }

    /// Takes the block from the next turn, so that it is tried again. A turn that got the first
    /// place back needs this too: what blocked it can be over since another one went ahead of it.
    pub(crate) fn unblock(&mut self) {
        if let State::Open(open) = &mut self.state
            && let Some(next) = open.queue.first_mut()
        {
            next.block = None;
        }
    }

    /// Notes that the device took the run. `None` when it is not the one that waits for it.
    pub(super) fn claim(&mut self, run: &RunId, now: u64) -> Option<TurnId> {
        let running = self.running.as_mut()?;
        if running.run != *run || running.claimed_at.is_some() {
            return None;
        }
        running.claimed_at = Some(now);
        Some(running.root.clone())
    }

    /// Messages join a turn only while it waits for other work. Without any, it starts at once.
    fn stop_joining_when_idle(&mut self) {
        let State::Open(open) = &mut self.state else {
            return;
        };
        let waits = |other: &Queued| other.block.is_none() && other.joins_until.is_none();
        if self.running.is_none() && !open.queue.iter().any(waits) {
            for queued in &mut open.queue {
                queued.joins_until = None;
            }
        }
    }

    /// Starts the next turn. The caller has checked the Bot, the budget and the slots.
    pub(super) fn start(
        &mut self,
        run: RunId,
        setup: Setup,
        replaces: Option<Replaced>,
        device: InstallationId,
        now: u64,
    ) -> Result<Vec<Effect>, Refusal> {
        let keeps_session = self.keeps_session() && setup.can_resume;
        let is_main = self.is_main();
        let open = self.open()?;
        if open.queue.is_empty() {
            return Err(Refusal::NothingToStart);
        }
        let next = open.queue.remove(0);
        let mut effects = Vec::new();
        let session = if next.is_dream {
            // Dreaming runs in its own fresh session so the owner's live main session stays
            // untouched.
            Plan::Fresh { reset: None }
        } else {
            let free = SessionSlot::None { reset: None };
            let session = match std::mem::replace(&mut open.session, free) {
                SessionSlot::Idle {
                    device: holder,
                    setup: before,
                    session,
                } => {
                    let moved = (holder != device).then_some(Reset::DeviceChanged);
                    match before.reset_by(&setup).or(moved) {
                        None => Plan::Resume { session },
                        Some(reset) => {
                            effects.push(Effect::Release {
                                device: holder,
                                session,
                            });
                            Plan::Fresh { reset: Some(reset) }
                        }
                    }
                }
                SessionSlot::None { reset } => Plan::Fresh { reset },
                // Nothing runs, so no turn has the session.
                SessionSlot::Lent => Plan::Fresh { reset: None },
            };
            if keeps_session {
                open.session = SessionSlot::Lent;
            }
            session
        };
        if !is_main && self.provider.is_none() {
            self.provider = Some(setup.provider.clone());
            self.replaces = replaces;
        }
        if !next.is_dream {
            self.account = Some(setup.account.clone());
        }
        effects.push(Effect::StartRun {
            run: run.clone(),
            turn: next.turn.clone(),
            session: session.clone(),
        });
        self.running = Some(Running {
            turn: next.turn,
            root: next.root,
            lane: next.lane,
            tries: next.tries,
            is_dream: next.is_dream,
            run,
            since: now,
            claimed_at: None,
            device,
            setup,
            session,
            cancelling: false,
        });
        Ok(effects)
    }

    /// Puts the running turn back in front of its lane, because the device did not start its run.
    /// `None` when the turn must end instead: this happened once before, the owner stopped it, or
    /// the thread is closed. The queue can then be longer than its limit by this one turn.
    pub(super) fn take_back(
        &mut self,
        session_lost: bool,
        now: u64,
    ) -> Option<(Vec<Row>, Vec<Effect>)> {
        let State::Open(open) = &mut self.state else {
            return None;
        };
        let can_return = |running: &mut Running| running.tries == 0 && !running.cancelling;
        let running = self.running.take_if(can_return)?;
        let cleared = SessionSlot::None {
            reset: Some(Reset::Cleared),
        };
        if let Some(mark) = self.cleared.as_mut().filter(|_| open.session == cleared) {
            // The turn starts in the new context.
            mark.waiting.push(running.turn.clone());
        }
        let is_lent = open.session == SessionSlot::Lent;
        let mut effects = Vec::new();
        let session = match running.session {
            Plan::Fresh { reset } => SessionSlot::None { reset },
            Plan::Resume { session } if is_lent && !session_lost => SessionSlot::Idle {
                device: running.device,
                setup: running.setup,
                session,
            },
            Plan::Resume { session } => {
                let device = running.device;
                effects.push(Effect::Release { device, session });
                let reset = Some(Reset::ResumeFailed);
                SessionSlot::None { reset }
            }
        };
        if is_lent {
            open.session = session;
        }
        let is_occurrence = |lane, root: &TurnId, turn: &TurnId| {
            self.origin == Origin::Routine && lane == Lane::Background && root == turn
        };
        let waits = |other: &Queued| is_occurrence(other.lane, &other.root, &other.turn);
        let superseded = (is_occurrence(running.lane, &running.root, &running.turn)
            && open.queue.iter().any(waits))
            || (running.is_dream && open.queue.iter().any(|other| other.is_dream));
        let mut rows = Vec::new();
        if superseded {
            // A newer one took its place, as in [`Self::supersede`].
            rows.push(Row::TurnEnd(TurnEnd {
                turn: running.turn,
                at: now,
                ending: Ending::Superseded,
                claimed: running.claimed_at.is_some(),
                refused: Vec::new(),
                memory_changed: Vec::new(),
            }));
        } else {
            let mut queue = open.queue.iter();
            let behind = queue.position(|other| other.lane >= running.lane);
            let returned = Queued {
                turn: running.turn,
                root: running.root,
                since: running.since,
                lane: running.lane,
                joins_until: None,
                block: None,
                tries: running.tries + 1,
                is_dream: running.is_dream,
            };
            open.queue
                .insert(behind.unwrap_or(open.queue.len()), returned);
        }
        self.unblock();
        self.stop_joining_when_idle();
        Some((rows, effects))
    }

    /// Drops the session that the device of the running turn does not have any more, so that no
    /// later turn asks for it.
    pub(super) fn forget_session(&mut self) -> Option<Effect> {
        let running = self.running.as_mut()?;
        let Plan::Resume { session } = &running.session else {
            return None;
        };
        let session = session.clone();
        running.session = Plan::Fresh { reset: None };
        if let State::Open(open) = &mut self.state
            && open.session == SessionSlot::Lent
        {
            let reset = Some(Reset::ResumeFailed);
            open.session = SessionSlot::None { reset };
        }
        let device = running.device.clone();
        Some(Effect::Release { device, session })
    }

    /// Ends the running turn.
    pub(super) fn end(
        &mut self,
        outcome: Outcome,
        refused: Vec<Refused>,
        session: Option<String>,
        memory_changed: Vec<String>,
        now: u64,
    ) -> (Vec<Row>, Vec<Effect>) {
        let Some(running) = self.running.take() else {
            return (Vec::new(), Vec::new());
        };
        let claimed = running.claimed_at.is_some();
        let ending = match outcome {
            Outcome::Succeeded { note, .. } => Ending::Succeeded { note },
            Outcome::Failed(failure) => Ending::Failed { failure },
            Outcome::Cancelled => Ending::Cancelled,
        };
        let mut effects = Vec::new();
        let release = |session| Effect::Release {
            device: running.device.clone(),
            session,
        };
        if running.is_dream {
            effects.extend(session.map(release));
            self.unblock();
            self.stop_joining_when_idle();
            let row = Row::TurnEnd(TurnEnd {
                turn: running.turn,
                at: now,
                ending,
                claimed,
                refused,
                memory_changed,
            });
            return (vec![row], effects);
        }
        let (reset, resumed) = match running.session {
            Plan::Fresh { reset } => (reset, None),
            Plan::Resume { session } => (None, Some(session)),
        };
        // Only a turn that succeeded leaves a session that the next one can continue. After any
        // other end the thread keeps what it had before.
        let succeeded = matches!(ending, Ending::Succeeded { .. });
        let (held, dropped) = match (session, resumed) {
            (Some(new), old) if succeeded => (Some(new), old),
            (new, old) => (old, new),
        };
        effects.extend(dropped.filter(|it| Some(it) != held.as_ref()).map(release));
        match &mut self.state {
            State::Open(open) if open.session == SessionSlot::Lent => {
                open.session = match held {
                    Some(session) => SessionSlot::Idle {
                        device: running.device,
                        setup: running.setup,
                        session,
                    },
                    None => SessionSlot::None { reset: None },
                };
            }
            State::Open(_) | State::Closed { .. } => {
                effects.extend(held.map(release));
            }
        }
        self.unblock();
        self.stop_joining_when_idle();
        self.finish(running.turn.clone(), ending.clone(), now);
        if let Some(last) = &mut self.last {
            last.reset = reset;
            last.memory_changed.clone_from(&memory_changed);
        }
        let row = Row::TurnEnd(TurnEnd {
            turn: running.turn,
            at: now,
            ending,
            claimed,
            refused,
            memory_changed,
        });
        (vec![row], effects)
    }

    /// Closes the thread. What runs ends normally, and its session goes away with it. Nobody is
    /// asked any more: a card without a decision expires and an approved action is cancelled.
    pub(super) fn close(&mut self, now: u64) -> Result<(Vec<Row>, Vec<Effect>), Refusal> {
        let mut ended = self.drain(now)?;
        let state = std::mem::replace(&mut self.state, State::Closed { at: now });
        let State::Open(open) = state else {
            return Err(Refusal::ThreadClosed);
        };
        let mut effects = Vec::new();
        for ask in open.asks {
            match ask {
                Ask::Question { question, .. } => ended.push(Row::QuestionEnd(QuestionEnd {
                    question,
                    at: now,
                    ending: QuestionEnding::Closed,
                })),
                Ask::Card { card, step, .. } => {
                    let ending = step.cut(NotRun::Cancelled, Lost::Cancelled);
                    effects.extend(stop(&card, &ending));
                    ended.push(Row::CardEnd(CardEnd {
                        card,
                        at: now,
                        ending,
                    }));
                }
            }
        }
        if let SessionSlot::Idle {
            device, session, ..
        } = open.session
        {
            effects.push(Effect::Release { device, session });
        }
        Ok((ended, effects))
    }

    /// Opens the thread again with a new session. Nothing that the close ended comes back.
    pub(super) fn reopen(&mut self, now: u64) {
        let reset = self.keeps_session().then_some(Reset::Reopen);
        self.state = State::Open(Open {
            queue: Vec::new(),
            asks: Vec::new(),
            session: SessionSlot::None { reset },
            shelf: None,
        });
        if self.quiet_since.is_some() {
            self.rest(now);
        }
    }

    /// Marks a result as seen. Nothing changes when a newer turn has ended since.
    pub(super) fn view(&mut self, result: &TurnId, now: u64) -> bool {
        let was_ready = matches!(self.status(&Live::default()), Status::ReadyForReview { .. });
        let Some(last) = &mut self.last else {
            return false;
        };
        if last.turn != *result || last.seen {
            return false;
        }
        last.seen = true;
        if was_ready {
            self.rest(now);
        }
        true
    }

    pub(super) fn shelve(&mut self, shelf: Option<Shelf>, now: u64) -> Result<(), Refusal> {
        let resumed = shelf.is_none();
        self.open()?.shelf = shelf;
        if resumed {
            self.rest(now);
        }
        Ok(())
    }

    /// Starts the time to the automatic close again.
    fn rest(&mut self, now: u64) {
        self.quiet_since = self.quiet_since.max(Some(now));
    }

    fn finish(&mut self, turn: TurnId, ending: Ending, now: u64) {
        self.last = Some(Last {
            turn,
            at: now,
            ending,
            next: None,
            seen: false,
            reset: None,
            memory_changed: Vec::new(),
        });
        self.rest(now);
    }
}

/// A turn that is not in the thread yet.
pub(super) struct New {
    pub id: TurnId,
    pub root: TurnId,
    pub lane: Lane,
    pub authority: Authority,
    pub audience: super::messaging::Audience,
    pub work_class: super::work::WorkClass,
    pub source: Source,
    pub joins_until: Option<u64>,
}

impl Open {
    fn has_room(&self) -> bool {
        self.queue.len() + self.asks.len() < QUEUE_MAX
    }
}

impl Last {
    fn is_unseen_result(&self) -> bool {
        matches!(self.ending, Ending::Succeeded { .. }) && !self.seen
    }
}

impl Setup {
    /// Why a session that was made with this setup cannot continue with `now`.
    fn reset_by(&self, now: &Self) -> Option<Reset> {
        if self.provider != now.provider {
            Some(Reset::Retarget)
        } else if self.runtime != now.runtime || !now.can_resume {
            Some(Reset::RuntimeChanged)
        } else if self.account != now.account {
            Some(Reset::AccountChanged)
        } else if self.opening != now.opening {
            Some(Reset::OpeningChanged)
        } else {
            None
        }
    }
}

fn end(turn: TurnId, ending: Ending, at: u64) -> Row {
    Row::TurnEnd(TurnEnd {
        turn,
        at,
        ending,
        claimed: false,
        refused: Vec::new(),
        memory_changed: Vec::new(),
    })
}
