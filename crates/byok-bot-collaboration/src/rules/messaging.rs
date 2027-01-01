//! Talks over a chat platform: who is heard, what the owner is told, and one message on its way out.

use super::outbox::Subject;
use super::{Block, Ending, Proposal, Row, Thread, Turn};
use crate::{BotId, CardId, PersonId, QuestionId, ThreadId, TurnId};
use serde::{Deserialize, Serialize};
use std::fmt;

const MAX_ATTEMPTS: u32 = 3;
const PAUSE_MS: u64 = 1_000;
/// Nobody waits longer for the platform. The owner can send the message again.
const MAX_PAUSE_MS: u64 = 60_000;

/// Who sent a message, from authenticated data of the platform. A name or a text proves nothing.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Sender {
    /// The adapter knows which person of the product this account belongs to.
    Person(PersonId),
    /// A verified person addressed this bot in a group explicitly enabled by the product.
    Addressed(PersonId),
    /// The platform shows what this Host sent.
    Ourselves {
        delivery: String,
    },
    OtherBot,
    NotVerified,
}

/// Why a message starts nothing.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Unheard {
    /// Nobody could verify who sent it.
    NotVerified,
    NotTheOwner,
    /// Bots must not set each other off.
    FromBot,
    /// The group or message has not been admitted.
    InGroup,
}

/// A message that came in, without its text: that stands in the turn.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Received {
    /// The same platform message has the same key.
    pub key: String,
    pub thread: ThreadId,
    #[serde(rename = "channel")]
    pub platform: String,
    /// The id of the message on the platform.
    pub message: String,
    pub at: u64,
    pub became: Became,
}

/// The owner can see what became of every message of a person.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "became", content = "turn", rename_all = "snake_case")]
pub enum Became {
    /// It has not reached its thread. The platform delivers it again.
    Nothing,
    /// The turn that answers it.
    Turn(TurnId),
    Unheard(Unheard),
}

/// The latest messages in one conversation that started nothing. They have a row of their own, so
/// nobody else can change what the Host keeps of a message of the owner, or fill its store.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Strangers {
    pub thread: ThreadId,
    /// The oldest first.
    messages: Vec<Received>,
}

impl Strangers {
    pub const MAX: usize = 50;
    pub const KEPT_MS: u64 = 30 * 24 * 60 * 60 * 1000;

    pub fn none(thread: ThreadId) -> Self {
        let messages = Vec::new();
        Self { thread, messages }
    }

    /// With one more. One that comes again changes nothing.
    pub fn with(&self, message: Received, now: u64) -> Self {
        let mut next = self.recent(now);
        if !next.messages.iter().any(|known| known.key == message.key) {
            next.messages.push(message);
        }
        let more = next.messages.len().saturating_sub(Self::MAX);
        next.messages.drain(..more);
        next
    }

    /// Without those that are too old.
    pub fn recent(&self, now: u64) -> Self {
        let mut next = self.clone();
        let is_recent = |message: &Received| message.at.saturating_add(Self::KEPT_MS) > now;
        next.messages.retain(is_recent);
        next
    }

    /// When the next one is too old.
    pub fn forget_at(&self) -> Option<u64> {
        let oldest = self.messages.iter().map(|message| message.at).min();
        oldest.map(|at| at.saturating_add(Self::KEPT_MS))
    }

    pub fn messages(&self) -> &[Received] {
        &self.messages
    }
}

/// Only the owner of the Bot gives it work, directly or through an explicitly admitted mention.
pub fn hear(sender: &Sender, is_in_group: bool, owner: &PersonId) -> Result<(), Unheard> {
    match sender {
        Sender::NotVerified => Err(Unheard::NotVerified),
        Sender::Addressed(by) if is_in_group && by == owner => Ok(()),
        Sender::Addressed(_) => Err(Unheard::NotTheOwner),
        _ if is_in_group => Err(Unheard::InGroup),
        Sender::OtherBot | Sender::Ourselves { .. } => Err(Unheard::FromBot),
        Sender::Person(by) if by == owner => Ok(()),
        Sender::Person(_) => Err(Unheard::NotTheOwner),
    }
}

/// By which way a message leaves. It names the row that says whether the way is still open.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "by", content = "id", rename_all = "snake_case")]
pub enum Route {
    /// As the answer to the message of the owner with this key.
    Reply(String),
    /// To the address that the owner allowed, by the id of the permission.
    Push(String),
}

impl fmt::Display for Route {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Reply(id) => write!(f, "reply/{id}"),
            Self::Push(id) => write!(f, "push/{id}"),
        }
    }
}

/// The way of a new message, and why it is closed. `answer` says also whether the message of the
/// owner can still be answered. When it cannot, and he allowed no others, the new one waits closed
/// until he sends it again.
pub fn way_out(
    answer: Option<((Route, String), bool)>,
    push: Option<(Route, String)>,
) -> Option<((Route, String), Option<NoRoute>)> {
    match (answer, push) {
        (Some((way, true)), _) | (None, Some(way)) | (Some((_, false)), Some(way)) => {
            Some((way, None))
        }
        (Some((way, false)), None) => Some((way, Some(NoRoute::TooLate))),
        (None, None) => None,
    }
}

/// What the owner reads. The product writes the words around it, and the link to the thread.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "content", rename_all = "snake_case")]
pub enum Content {
    Answer {
        text: String,
    },
    Question {
        question: QuestionId,
        text: String,
    },
    Card {
        card: CardId,
        /// Words of the Bot. The card has the whole proposal.
        summary: String,
    },
    /// Another thread than the main one waits for the owner. What it asks stands in the thread.
    NeedsYou {
        thread: ThreadId,
        title: String,
        why: Waits,
    },
}

/// Orthogonal coordination context attached to an inbound turn or root.
///
/// Direct owner conversations default to [`Self::DirectOwner`]. Coordinated multi-Bot workflows
/// express whether the Bot is the final delivery owner via `is_lead` without introducing product
/// group or topic types into the SDK.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "audience", rename_all = "snake_case")]
pub enum Audience {
    #[default]
    DirectOwner,
    Coordinated {
        is_lead: bool,
    },
}

/// Importance tier of an outbound event, orthogonal to [`Audience`] and [`DeliveryPolicy`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Attention {
    /// Silent record: business row only; never enters Outbox, touches `bot.outbox_head`, or queues
    /// a `Delivery`.
    L0,
    /// Visible but non-urgent.
    L1,
    /// Demands owner attention or intervention.
    L2,
}

/// Whether and how a visible event leaves over a chat platform.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeliveryPolicy {
    InSessionReply,
    ProactivePush,
    RecordOnly,
}

/// Class of event being evaluated by [`attention`] and [`decide_output`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OutputKind {
    Answer,
    Dream,
    NeedsAttention,
}

/// Result of evaluating the three orthogonal output dimensions for one event.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct OutputDecision {
    pub attention: Attention,
    pub policy: DeliveryPolicy,
}

/// Determines the [`Attention`] tier for an event without touching I/O.
pub fn attention(audience: Audience, kind: OutputKind) -> Attention {
    match kind {
        OutputKind::Dream => Attention::L0,
        OutputKind::NeedsAttention => Attention::L2,
        OutputKind::Answer => match audience {
            Audience::DirectOwner | Audience::Coordinated { is_lead: true } => Attention::L1,
            Audience::Coordinated { is_lead: false } => Attention::L0,
        },
    }
}

/// Evaluates [`Audience`] × [`OutputKind`] × route availability per ADR-0021 §2.
///
/// `push_direct_answers` records whether the product enabled proactive completion pushes for
/// `DirectOwner` `L1` answers when no unexpired `Route::Reply` exists.
pub fn decide_output(
    audience: Audience,
    kind: OutputKind,
    has_reply: bool,
    has_push: bool,
    push_direct_answers: bool,
) -> OutputDecision {
    let attention = attention(audience, kind);
    let policy = match (attention, audience) {
        (Attention::L0, _) => DeliveryPolicy::RecordOnly,
        (Attention::L2, _) | (Attention::L1, Audience::Coordinated { is_lead: true }) => {
            if has_reply {
                DeliveryPolicy::InSessionReply
            } else if has_push {
                DeliveryPolicy::ProactivePush
            } else {
                DeliveryPolicy::RecordOnly
            }
        }
        (Attention::L1, Audience::DirectOwner) => {
            if has_reply {
                DeliveryPolicy::InSessionReply
            } else if has_push && push_direct_answers {
                DeliveryPolicy::ProactivePush
            } else {
                DeliveryPolicy::RecordOnly
            }
        }
        (Attention::L1, Audience::Coordinated { is_lead: false }) => DeliveryPolicy::RecordOnly,
    };
    OutputDecision { attention, policy }
}

/// Kind of thread block surfaced via [`Waits::Blocked`] and Outbox subjects.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BlockKind {
    BudgetExhausted,
    NoOffer,
}

impl BlockKind {
    pub fn of(block: &Block) -> Self {
        match block {
            Block::BudgetExhausted => Self::BudgetExhausted,
            Block::NoOffer { .. } => Self::NoOffer,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::BudgetExhausted => "budget_exhausted",
            Self::NoOffer => "no_offer",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Waits {
    Question,
    Card,
    ToolApproval,
    Blocked(BlockKind),
    Failed,
}

/// What a turn that ends has for the owner, each with a name. `text` is its answer, and `made` is
/// what the decision that ends it wrote.
pub fn contents(
    thread: &Thread,
    turn: &Turn,
    text: Option<&str>,
    made: &[Row],
) -> Vec<(String, Content)> {
    let has_succeeded = made.iter().any(|row| {
        matches!(row, Row::TurnEnd(end)
            if end.turn == turn.id && matches!(end.ending, Ending::Succeeded { .. }))
    });
    let has_failed = !turn.is_dream()
        && made.iter().any(|row| {
            matches!(row, Row::TurnEnd(end)
                if end.turn == turn.id && matches!(end.ending, Ending::Failed { .. }))
        });
    let after_thread = made.iter().find_map(|row| {
        if let Row::Thread(t) = row
            && t.id() == thread.id()
        {
            Some(t)
        } else {
            None
        }
    });
    let mut contents = Vec::new();
    let answer_attention = if turn.is_dream() {
        attention(turn.audience, OutputKind::Dream)
    } else {
        attention(turn.audience, OutputKind::Answer)
    };
    let text = text.filter(|text| {
        has_succeeded
            && thread.is_main()
            && answer_attention != Attention::L0
            && !text.trim().is_empty()
    });
    if let Some(text) = text {
        contents.push(("answer".to_owned(), Content::Answer { text: text.into() }));
    }
    if has_failed {
        contents.push((
            "failed".to_owned(),
            Content::NeedsYou {
                thread: thread.id().clone(),
                title: thread.title().as_str().into(),
                why: Waits::Failed,
            },
        ));
    }
    for row in made {
        let (id, why, content) = match row {
            Row::Question(question) => {
                let content = Content::Question {
                    question: question.id.clone(),
                    text: question.text.clone(),
                };
                (question.id.as_str(), Waits::Question, content)
            }
            Row::Card(card) => {
                if let Some(after) = after_thread
                    && after.asks().iter().any(|ask| {
                        matches!(ask, super::Ask::Card { card: id, .. } if *id == card.id && !ask.is_pending())
                    })
                {
                    continue;
                }
                let summary = match &card.proposal {
                    Proposal::Action(action) => &action.summary,
                    Proposal::Rule { reason, .. } => reason,
                };
                let content = Content::Card {
                    card: card.id.clone(),
                    summary: summary.clone(),
                };
                (card.id.as_str(), Waits::Card, content)
            }
            Row::Bot(_)
            | Row::Thread(_)
            | Row::Turn(_)
            | Row::TurnEnd(_)
            | Row::Root(_)
            | Row::Slots(_)
            | Row::QuestionEnd(_)
            | Row::CardEnd(_)
            | Row::Rule(_)
            | Row::Receipt(_)
            | Row::Reactions(_)
            | Row::Routine(_)
            | Row::OpenRoutines(_)
            | Row::WorkingState(_) => continue,
        };
        if thread.is_main() {
            contents.push((id.to_owned(), content));
        } else if !contents.iter().any(|(what, _)| what == "needs_you") {
            // The owner has to open the thread in any case, so one of these is enough.
            let content = Content::NeedsYou {
                thread: thread.id().clone(),
                title: thread.title().as_str().into(),
                why,
            };
            contents.push(("needs_you".into(), content));
        }
    }
    contents
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Delivery {
    /// The platform gets it as its idempotency key.
    pub id: String,
    pub bot: BotId,
    /// The turn that made it.
    pub turn: TurnId,
    pub created_at: u64,
    #[serde(rename = "channel")]
    pub platform: String,
    pub content: Content,
    /// The one that the owner sent again with this one.
    pub again: Option<String>,
    pub(crate) route: Route,
    pub(crate) state: State,
    pub(crate) attempts: u32,
    /// The owner sent it again. What becomes of this one is history.
    pub(crate) is_replaced: bool,
    /// When the underlying Outbox reminder was cancelled or resolved.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) superseded_at: Option<u64>,
    /// The host has committed its one best-effort retraction attempt.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    retract_started: bool,
    /// Outbox subject owning this delivery, so resolving it finds the affected reminders.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) subject: Option<Subject>,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub(crate) enum State {
    Waiting {
        at: u64,
    },
    /// After this time nobody sends it any more, and nobody knows whether it arrived.
    Sending {
        until: u64,
        /// Per-call token so only the Host call that started this attempt marks it unclear.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        claim: Option<String>,
    },
    Arrived {
        message: Option<String>,
    },
    Refused(Refused),
    /// Cancelled before acceptance. A `Waiting` delivery becomes `Superseded` immediately and is
    /// never sent; an in-flight `Sending` delivery converges here if the attempt fails.
    Superseded {
        at: u64,
    },
}

/// Why a message certainly did not arrive.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "why", rename_all = "snake_case")]
pub enum Refused {
    /// The platform did not take it. The owner reads `words`, which say what he can do.
    Platform { code: String, words: String },
    /// It got lost on the way each time. The owner can send it again.
    Lost,
    /// Too late for an answer to the message of the owner, and he has allowed no other messages.
    /// He can allow them and send it again.
    TooLate,
    /// The owner switched these messages off.
    SwitchedOff,
}

/// What the owner sees.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Shown<'a> {
    OnItsWay,
    Arrived,
    Refused(&'a Refused),
    /// Perhaps it did not arrive. The reason stands in the record of its action, because the owner
    /// can do the same in every case: look, and send it again.
    Unknown,
    Superseded,
}

/// Why one attempt certainly sent nothing.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "failed", rename_all = "snake_case")]
pub enum Failed {
    Platform {
        code: String,
        words: String,
        /// Whether to try again, and after how long.
        again: Option<u64>,
    },
    NotThere,
    NoRoute(NoRoute),
    Superseded,
}

/// Why the way of a message is closed.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NoRoute {
    TooLate,
    SwitchedOff,
}

impl From<NoRoute> for Refused {
    fn from(why: NoRoute) -> Self {
        match why {
            NoRoute::TooLate => Self::TooLate,
            NoRoute::SwitchedOff => Self::SwitchedOff,
        }
    }
}

impl Delivery {
    pub fn new(
        id: String,
        turn: &Turn,
        bot: BotId,
        content: Content,
        (route, platform): (Route, String),
        now: u64,
    ) -> Self {
        Self::new_for_turn(id, turn.id.clone(), bot, content, (route, platform), now)
    }

    pub fn new_for_turn(
        id: String,
        turn: TurnId,
        bot: BotId,
        content: Content,
        (route, platform): (Route, String),
        now: u64,
    ) -> Self {
        Self {
            id,
            bot,
            turn,
            created_at: now,
            platform,
            content,
            again: None,
            route,
            state: State::Waiting { at: now },
            attempts: 0,
            is_replaced: false,
            superseded_at: None,
            retract_started: false,
            subject: None,
        }
    }

    /// Binds this delivery to its Outbox subject for atomic cancellation lookup.
    pub fn with_subject(mut self, subject: Subject) -> Self {
        self.subject = Some(subject);
        self
    }

    /// The Outbox subject that owns this delivery, if any.
    pub fn subject(&self) -> Option<&Subject> {
        self.subject.as_ref()
    }

    /// Whether the reminder was superseded, including after the platform took the message.
    pub fn is_superseded(&self) -> bool {
        matches!(self.state, State::Superseded { .. }) || self.superseded_at.is_some()
    }

    pub(crate) fn can_cancel(&self) -> bool {
        !self.is_superseded() && (self.is_open() || matches!(self.state, State::Arrived { .. }))
    }

    /// Stops a waiting send, or records the cancellation so an accepted message can be retracted.
    pub fn cancel(&self, at: u64) -> Option<Self> {
        if !self.can_cancel() {
            return None;
        }
        let mut cancelled = self.clone();
        cancelled.superseded_at = Some(at);
        if matches!(self.state, State::Waiting { .. }) {
            cancelled.state = State::Superseded { at };
        }
        Some(cancelled)
    }

    pub(crate) fn retracts_at(&self) -> Option<u64> {
        if self.retract_started || self.message().is_none() {
            return None;
        }
        self.superseded_at
    }

    pub(crate) fn start_retraction(&self, now: u64) -> Option<Self> {
        self.retracts_at().filter(|at| *at <= now).map(|_| Self {
            retract_started: true,
            ..self.clone()
        })
    }

    /// The same content on another way. For the platform it is a new message.
    fn anew(&self, id: String, (route, platform): (Route, String), now: u64) -> Self {
        Self {
            id,
            created_at: now,
            platform,
            route,
            attempts: 0,
            is_replaced: false,
            superseded_at: None,
            retract_started: false,
            ..self.with(State::Waiting { at: now })
        }
    }

    /// The message is not lost with the time for an answer, when the owner allowed others: the
    /// old one and the new one. `None` when it is not waiting on a closed reply or was replaced
    /// before.
    pub fn instead(&self, id: String, push: (Route, String), now: u64) -> Option<(Self, Self)> {
        if self.state != State::Refused(Refused::TooLate) || self.is_replaced {
            return None;
        }
        let old = Self {
            is_replaced: true,
            ..self.clone()
        };
        Some((old, self.anew(id, push, now)))
    }

    /// The owner sends it again: the old one and the new one. `None` when it arrived, is on its
    /// way, or was sent again before.
    pub fn again(&self, id: String, way: (Route, String), now: u64) -> Option<(Self, Self)> {
        if !self.can_be_replaced(now) {
            return None;
        }
        let new = Self {
            again: Some(self.id.clone()),
            ..self.anew(id, way, now)
        };
        let old = Self {
            is_replaced: true,
            ..self.clone()
        };
        Some((old, new))
    }

    pub fn shown(&self, now: u64) -> Shown<'_> {
        match &self.state {
            State::Waiting { .. } => Shown::OnItsWay,
            State::Sending { until, .. } if now < *until => Shown::OnItsWay,
            State::Sending { .. } => Shown::Unknown,
            State::Arrived { .. } => Shown::Arrived,
            State::Refused(why) => Shown::Refused(why),
            State::Superseded { .. } => Shown::Superseded,
        }
    }

    /// The id of the message on the platform, when it told one.
    pub fn message(&self) -> Option<&str> {
        match &self.state {
            State::Arrived { message } => message.as_deref(),
            State::Waiting { .. }
            | State::Sending { .. }
            | State::Refused(_)
            | State::Superseded { .. } => None,
        }
    }

    /// It can still use its route.
    pub fn is_open(&self) -> bool {
        match self.state {
            State::Waiting { .. } => true,
            State::Sending { .. } => !self.is_replaced,
            State::Arrived { .. } | State::Refused(_) | State::Superseded { .. } => false,
        }
    }

    fn with(&self, state: State) -> Self {
        Self {
            state,
            ..self.clone()
        }
    }

    pub fn is_due(&self, now: u64) -> bool {
        self.waits_until().is_some_and(|at| at <= now)
    }

    /// The next attempt.
    pub fn sending(&self, until: u64) -> Self {
        Self {
            attempts: self.attempts + 1,
            ..self.with(State::Sending { until, claim: None })
        }
    }

    /// The next attempt, tagged so only this caller can mark its remaining window unclear.
    pub(crate) fn sending_claimed(&self, until: u64, claim: String) -> Self {
        Self {
            attempts: self.attempts + 1,
            ..self.with(State::Sending {
                until,
                claim: Some(claim),
            })
        }
    }

    /// Nobody sends this attempt any more. `None` when that is no news.
    pub fn unclear(&self, attempt: u32, now: u64) -> Option<Self> {
        let is_sending = matches!(self.state, State::Sending { until, .. } if until > now);
        let is_it = is_sending && self.attempts == attempt;
        is_it.then(|| {
            self.with(State::Sending {
                until: now,
                claim: None,
            })
        })
    }

    /// Marks this attempt unclear only if `claim` matches the caller that started it.
    pub(crate) fn unclear_claimed(&self, attempt: u32, claim: &str, now: u64) -> Option<Self> {
        let is_it = self.attempts == attempt
            && matches!(
                &self.state,
                State::Sending {
                    until,
                    claim: Some(held),
                } if *until > now && held == claim
            );
        is_it.then(|| {
            self.with(State::Sending {
                until: now,
                claim: None,
            })
        })
    }

    /// An attempt has ended. `None` when it does not count any more: an echo was faster, or
    /// another attempt runs.
    pub fn ended(
        &self,
        attempt: u32,
        end: Result<Option<String>, Failed>,
        now: u64,
    ) -> Option<Self> {
        let is_sending = matches!(self.state, State::Sending { .. });
        if !is_sending || self.attempts != attempt {
            return None;
        }
        let failed = match end {
            Ok(message) => return Some(self.with(State::Arrived { message })),
            // The new one is on its way.
            Err(_) if self.is_replaced => return None,
            // Marked cancelled while in flight: converge directly to Superseded without retrying.
            Err(_) if self.superseded_at.is_some() => {
                let at = self.superseded_at.unwrap_or(now);
                return Some(self.with(State::Superseded { at }));
            }
            Err(failed) => failed,
        };
        let (again, refused) = match failed {
            Failed::Platform { code, words, again } => (again, Refused::Platform { code, words }),
            Failed::NotThere => (Some(0), Refused::Lost),
            Failed::NoRoute(why) => (None, why.into()),
            Failed::Superseded => {
                let at = self.superseded_at.unwrap_or(now);
                return Some(self.with(State::Superseded { at }));
            }
        };
        let pause = again.map(|after| after.max(PAUSE_MS << (self.attempts.clamp(1, 8) - 1)));
        let pause = pause.filter(|pause| self.attempts < MAX_ATTEMPTS && *pause <= MAX_PAUSE_MS);
        Some(self.with(match pause {
            Some(pause) => State::Waiting {
                at: now.saturating_add(pause),
            },
            None => State::Refused(refused),
        }))
    }

    /// The platform shows the message. `None` when it cannot be this one, or that is no news.
    pub fn echoed(&self, message: &str) -> Option<Self> {
        let can_be_there = match &self.state {
            State::Waiting { .. } => self.attempts > 0,
            State::Sending { .. } => true,
            State::Arrived { message } => message.is_none(),
            State::Refused(_) | State::Superseded { .. } => false,
        };
        let message = Some(message.to_owned());
        can_be_there.then(|| self.with(State::Arrived { message }))
    }

    /// Its way is closed. Only one that waits finds that out.
    pub fn refused(&self, why: NoRoute) -> Self {
        self.with(State::Refused(why.into()))
    }

    /// The owner can send it again: it did not arrive, or nobody knows.
    pub fn can_be_replaced(&self, now: u64) -> bool {
        self.can_be_replaced_from().is_some_and(|from| from <= now)
    }

    /// From when [`Self::can_be_replaced`] says so, if nothing changes until then.
    pub(crate) fn can_be_replaced_from(&self) -> Option<u64> {
        match self.state {
            _ if self.is_replaced || self.superseded_at.is_some() => None,
            State::Refused(_) => Some(self.created_at),
            State::Sending { until, .. } => Some(until),
            State::Waiting { .. } | State::Arrived { .. } | State::Superseded { .. } => None,
        }
    }

    /// Whether the result of sending this delivery is known.
    pub fn is_settled(&self) -> bool {
        matches!(
            self.state,
            State::Arrived { .. } | State::Refused(_) | State::Superseded { .. }
        )
    }

    /// It waits for its first or next attempt.
    pub fn waits_until(&self) -> Option<u64> {
        match self.state {
            State::Waiting { at } => Some(at),
            State::Sending { .. }
            | State::Arrived { .. }
            | State::Refused(_)
            | State::Superseded { .. } => None,
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    fn base_delivery(state: State) -> Delivery {
        let mut delivery = Delivery::new_for_turn(
            "d-1".into(),
            TurnId::new("t-1").unwrap(),
            BotId::new("bot").unwrap(),
            Content::Answer {
                text: "hello".into(),
            },
            (Route::Reply("in".into()), "chat".into()),
            500,
        );
        delivery.state = state;
        delivery
    }

    #[test]
    fn exhaustive_retraction_and_cancellation_transitions() {
        // State::Sending carries no platform message ID by construction; message() is
        // Some(_) exclusively on State::Arrived { message: Some(_) }.
        let states = [
            State::Waiting { at: 500 },
            State::Sending {
                until: 5_000,
                claim: None,
            },
            State::Arrived { message: None },
            State::Arrived {
                message: Some("msg-1".into()),
            },
            State::Refused(Refused::Lost),
            State::Refused(Refused::TooLate),
            State::Refused(Refused::SwitchedOff),
            State::Refused(Refused::Platform {
                code: "err".into(),
                words: "failed".into(),
            }),
            State::Superseded { at: 1_000 },
        ];
        let mut saw_claimable = 0usize;
        let mut saw_waiting_cancel = 0usize;
        let mut saw_in_flight_cancel = 0usize;
        let mut saw_arrived_cancel = 0usize;

        for state in &states {
            for is_replaced in [false, true] {
                for superseded_at in [None, Some(1_000)] {
                    for retract_started in [false, true] {
                        for now in [999, 1_000, 1_001] {
                            let mut delivery = base_delivery(state.clone());
                            delivery.is_replaced = is_replaced;
                            delivery.superseded_at = superseded_at;
                            delivery.retract_started = retract_started;

                            let expected_superseded = matches!(state, State::Superseded { .. })
                                || superseded_at.is_some();
                            let expected_open = match state {
                                State::Waiting { .. } => true,
                                State::Sending { .. } => !is_replaced,
                                State::Arrived { .. }
                                | State::Refused(_)
                                | State::Superseded { .. } => false,
                            };
                            let expected_can_cancel = !expected_superseded
                                && (expected_open || matches!(state, State::Arrived { .. }));
                            let expected_message = match state {
                                State::Arrived { message } => message.as_deref(),
                                State::Waiting { .. }
                                | State::Sending { .. }
                                | State::Refused(_)
                                | State::Superseded { .. } => None,
                            };
                            let expected_retracts_at =
                                if retract_started || expected_message.is_none() {
                                    None
                                } else {
                                    superseded_at
                                };

                            assert_eq!(delivery.is_superseded(), expected_superseded);
                            assert_eq!(delivery.is_open(), expected_open);
                            assert_eq!(delivery.can_cancel(), expected_can_cancel);
                            assert_eq!(delivery.message(), expected_message);
                            assert_eq!(delivery.retracts_at(), expected_retracts_at);

                            match delivery.cancel(1_200) {
                                None => assert!(!expected_can_cancel),
                                Some(cancelled) => {
                                    assert!(expected_can_cancel);
                                    assert!(cancelled.is_superseded());
                                    assert!(!cancelled.can_cancel());
                                    assert_eq!(cancelled.superseded_at, Some(1_200));
                                    assert_eq!(cancelled.retract_started, retract_started);
                                    assert_eq!(cancelled.cancel(1_300), None);
                                    match state {
                                        State::Waiting { .. } => {
                                            saw_waiting_cancel += 1;
                                            assert_eq!(
                                                cancelled.state,
                                                State::Superseded { at: 1_200 }
                                            );
                                            assert_eq!(cancelled.retracts_at(), None);
                                        }
                                        State::Sending { .. } => {
                                            saw_in_flight_cancel += 1;
                                            assert_eq!(cancelled.state, *state);
                                            assert_eq!(cancelled.retracts_at(), None);
                                        }
                                        State::Arrived { message } => {
                                            saw_arrived_cancel += 1;
                                            assert_eq!(cancelled.state, *state);
                                            let expected = if retract_started || message.is_none() {
                                                None
                                            } else {
                                                Some(1_200)
                                            };
                                            assert_eq!(cancelled.retracts_at(), expected);
                                        }
                                        State::Refused(_) | State::Superseded { .. } => {
                                            panic!("cannot cancel {state:?}")
                                        }
                                    }
                                }
                            }

                            let expected_claim = expected_retracts_at.filter(|at| *at <= now);
                            match delivery.start_retraction(now) {
                                None => assert_eq!(expected_claim, None),
                                Some(claimed) => {
                                    saw_claimable += 1;
                                    assert_eq!(expected_claim, Some(1_000));
                                    assert!(claimed.retract_started);
                                    assert_eq!(claimed.retracts_at(), None);
                                    assert_eq!(claimed.start_retraction(now), None);
                                    assert_eq!(claimed.start_retraction(now + 1), None);
                                    assert_eq!(claimed.start_retraction(u64::MAX), None);
                                    assert_eq!(claimed.state, delivery.state);
                                    assert_eq!(claimed.superseded_at, delivery.superseded_at);
                                    assert_eq!(claimed.is_superseded(), delivery.is_superseded());
                                    assert_eq!(claimed.can_cancel(), delivery.can_cancel());
                                    assert_eq!(claimed.message(), delivery.message());
                                }
                            }
                        }
                    }
                }
            }
        }

        // Guard against vacuously skipped branches across the 9 * 2 * 2 * 2 * 3 = 216 cases.
        assert_eq!(saw_claimable, 4);
        assert_eq!(saw_waiting_cancel, 12);
        assert_eq!(saw_in_flight_cancel, 6);
        assert_eq!(saw_arrived_cancel, 24);
    }

    #[test]
    fn exhaustive_claimed_unclear_transitions() {
        let unclaimed = base_delivery(State::Waiting { at: 500 }).sending(5_000);
        assert_eq!(unclaimed.attempts, 1);
        assert_eq!(
            unclaimed.state,
            State::Sending {
                until: 5_000,
                claim: None,
            }
        );
        let unclaimed_json = serde_json::to_value(&unclaimed.state).unwrap();
        assert!(unclaimed_json.get("claim").is_none());
        assert_eq!(
            serde_json::from_value::<State>(unclaimed_json).unwrap(),
            unclaimed.state
        );

        let claimed = base_delivery(State::Waiting { at: 500 }).sending_claimed(5_000, "a".into());
        assert_eq!(claimed.attempts, 1);
        assert_eq!(
            claimed.state,
            State::Sending {
                until: 5_000,
                claim: Some("a".into()),
            }
        );
        let claimed_json = serde_json::to_value(&claimed.state).unwrap();
        assert_eq!(claimed_json["claim"], "a");
        assert_eq!(
            serde_json::from_value::<State>(claimed_json).unwrap(),
            claimed.state
        );

        let states = [
            State::Waiting { at: 500 },
            State::Sending {
                until: 5_000,
                claim: None,
            },
            State::Sending {
                until: 5_000,
                claim: Some("a".into()),
            },
            State::Sending {
                until: 5_000,
                claim: Some("b".into()),
            },
            State::Arrived { message: None },
            State::Refused(Refused::TooLate),
            State::Superseded { at: 1_000 },
        ];
        let mut matched = 0usize;
        for state in &states {
            for attempts in 0..=2 {
                for ask in 0..=2 {
                    for now in [4_999, 5_000, 5_001] {
                        let mut delivery = base_delivery(state.clone());
                        delivery.attempts = attempts;
                        let expected = attempts == ask
                            && now < 5_000
                            && matches!(state, State::Sending { claim: Some(held), .. } if held == "a");
                        let next = delivery.unclear_claimed(ask, "a", now);
                        assert_eq!(next.is_some(), expected);
                        if let Some(next) = next {
                            matched += 1;
                            assert_eq!(
                                next.state,
                                State::Sending {
                                    until: now,
                                    claim: None,
                                }
                            );
                            assert_eq!(next.shown(now), Shown::Unknown);
                            assert_eq!(next.unclear_claimed(ask, "a", now), None);
                        }
                    }
                }
            }
        }
        // 1 matching state (`claim: Some("a")`) * 3 matching (attempts == ask) * 1 now (< 5_000).
        assert_eq!(matched, 3);
    }
}
