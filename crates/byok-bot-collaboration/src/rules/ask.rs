//! What a Bot asks of the owner with the result of a turn, and the turn that brings the answer
//! back to the Bot.

use super::card::Step;
use super::messaging::Audience;
use super::thread::New;
use super::work::WorkClass;
use super::{
    Action, Answers, Authority, Bot, Card, Deed, Kind, Lane, Proposal, Question, Reach, Refusal,
    Root, Row, Rule, Source, Target, Thread, Turn,
};
use crate::{CardId, PersonId, QuestionId, ThreadId, TurnId};
use serde::{Deserialize, Serialize};

/// Questions and cards of one thread that can be open at the same time. It bounds the thread row.
pub const ASKS_MAX: usize = 16;

/// Something that the owner has not answered, or an action that has not ended. The thread row holds
/// where it stands. What was asked is in the row of the question or the card, which never changes.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "ask", rename_all = "snake_case")]
pub enum Ask {
    Question {
        question: QuestionId,
        /// Of [`About`], like that of a card.
        root: TurnId,
        /// When the default answer holds.
        expires_at: Option<u64>,
    },
    Card {
        card: CardId,
        root: TurnId,
        step: Step,
    },
}

impl Ask {
    /// The work that waits for this.
    pub fn root(&self) -> &TurnId {
        match self {
            Self::Question { root, .. } | Self::Card { root, .. } => root,
        }
    }

    /// The owner has to say something.
    pub fn is_pending(&self) -> bool {
        match self {
            Self::Question { .. } => true,
            Self::Card { step, .. } => matches!(step, Step::Pending { .. }),
        }
    }
}

/// Which turn asked, and whom.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct About {
    pub thread: ThreadId,
    pub turn: TurnId,
    /// The budget that pays for what follows.
    pub root: TurnId,
    /// Whether the main thread hears how the work ends. See [`Root`].
    pub of_main: bool,
    /// Of the turn that asked.
    pub authority: Authority,
    #[serde(default)]
    pub audience: Audience,
    #[serde(default = "WorkClass::required")]
    pub work_class: WorkClass,
    /// Only this person can answer.
    pub owner: PersonId,
}

/// What the Bot asks. The Host checked its form and gave it an id that is not in use.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum NewAsk {
    Question {
        id: QuestionId,
        text: String,
        answers: Answers,
    },
    /// The Bot wants to do something outside.
    Action {
        id: CardId,
        /// Of the action with its kind, account, summary and draft, as the owner's device computes
        /// it from what it shows.
        digest: String,
        action: Action,
    },
    /// The Bot asks the owner to allow an action on an account for good.
    Rule {
        id: CardId,
        digest: String,
        kind: Kind,
        target: Target,
        reason: String,
    },
}

/// Something that the Bot asked for or wanted to do, and that did not happen. The next turn of
/// the thread tells the Bot, so this says what it was.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Refused {
    pub wanted: Wanted,
    pub why: WhyNot,
}

/// What a refused request was about, in the words of the Bot.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "wanted", rename_all = "snake_case")]
pub enum Wanted {
    Question { text: String },
    Action { action: String, summary: String },
    Rule { action: String, reason: String },
    Deed(Deed),
    WorkingState { reason: String },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WhyNot {
    /// The owner stopped the Bot before the turn ended.
    BotStopped,
    /// The owner stopped the turn, which was done before the stop reached the device.
    TurnStopped,
    ThreadClosed,
    /// The main thread directs the others. It does not act itself and nobody directs it.
    MainThread,
    /// Only the main thread directs other threads.
    OnlyMain,
    /// The Bot only observes, and the owner did not ask for this.
    OnlyObserves,
    /// The Bot has no such thread.
    NoThread,
    /// The Bot has no such routine, or it has ended.
    NoRoutine,
    TooManyRoutines,
    /// It is not a message of the owner that this turn can use.
    NoMessage,
    /// The Bot cannot use this model now.
    NoProvider,
    /// The Bot has enough threads with open work.
    TooManyThreads,
    /// The root did this as often as it may.
    LimitReached,
    BudgetExhausted,
    QueueFull,
    /// The turn works on content from outside, and only the owner gives work.
    FromOutside,
    /// The owner has enough to answer in this thread.
    TooMany,
    /// The Host does not let this action be allowed for good.
    AlwaysAsk,
    /// The turn consolidates memory and may not open threads, change routines or ask the owner.
    DreamTurn,
    /// The `working_state` update exceeded the 4 KiB UTF-8 byte cap.
    WorkingStateTooLarge,
    /// The `working_state` update had an invalid structure or content.
    WorkingStateInvalid,
}

impl About {
    pub(super) fn is_in(&self, thread: &Thread) -> Result<(), Refusal> {
        if self.thread == *thread.id() {
            Ok(())
        } else {
            Err(Refusal::WrongRow)
        }
    }

    pub(super) fn asks(&self, person: &PersonId) -> Result<(), Refusal> {
        if self.owner == *person {
            Ok(())
        } else {
            Err(Refusal::NotTheOwner)
        }
    }
}

impl NewAsk {
    fn wanted(self) -> Wanted {
        match self {
            Self::Question { text, .. } => Wanted::Question { text },
            Self::Action { action, .. } => Wanted::Action {
                action: action.kind.action,
                summary: action.summary,
            },
            Self::Rule { kind, reason, .. } => Wanted::Rule {
                action: kind.action,
                reason,
            },
        }
    }
}

/// The turn that asks, and what decides whether it may.
pub(super) struct Asking<'a> {
    pub bot: &'a Bot,
    pub turn: &'a Turn,
    pub owner: &'a PersonId,
    pub rules: &'a [Rule],
    pub reach: &'a Reach<'a>,
}

impl Asking<'_> {
    /// Opens what can be asked. A refusal of one leaves the others and the result of the turn.
    pub(super) fn open(
        &self,
        thread: &mut Thread,
        root: &Root,
        asks: Vec<NewAsk>,
        now: u64,
    ) -> (Vec<Row>, Vec<Refused>) {
        let (mut rows, mut refused) = (Vec::new(), Vec::new());
        for new in asks {
            match self.check(thread, &new) {
                Ok(()) => rows.push(self.open_one(thread, root, new, now)),
                Err(why) => refused.push(Refused {
                    wanted: new.wanted(),
                    why,
                }),
            }
        }
        (rows, refused)
    }

    /// Why the owner does not want more work to follow from the running turn. Then no rule approves
    /// what it asks for, and no default answers it.
    pub(super) fn stopped(&self, thread: &Thread) -> Option<WhyNot> {
        let running = thread.running()?;
        if self.bot.has_stopped_since(running.since) {
            Some(WhyNot::BotStopped)
        } else {
            running.cancelling.then_some(WhyNot::TurnStopped)
        }
    }

    fn check(&self, thread: &Thread, new: &NewAsk) -> Result<(), WhyNot> {
        if self.bot.takes_work().is_err() {
            return Err(WhyNot::BotStopped);
        }
        if self.turn.is_dream() {
            return Err(WhyNot::DreamTurn);
        }
        if !thread.is_open() {
            return Err(WhyNot::ThreadClosed);
        }
        match new {
            NewAsk::Question { .. } => {}
            NewAsk::Action { .. } | NewAsk::Rule { .. } if thread.is_main() => {
                return Err(WhyNot::MainThread);
            }
            NewAsk::Action { .. } | NewAsk::Rule { .. }
                if self.turn.authority == Authority::Outside =>
            {
                return Err(WhyNot::FromOutside);
            }
            NewAsk::Rule { kind, .. } if !kind.repeatable => return Err(WhyNot::AlwaysAsk),
            NewAsk::Action { .. } | NewAsk::Rule { .. } => {}
        }
        if thread.can_ask() {
            Ok(())
        } else {
            Err(WhyNot::TooMany)
        }
    }

    fn open_one(&self, thread: &mut Thread, root: &Root, new: NewAsk, now: u64) -> Row {
        let about = About {
            thread: thread.id().clone(),
            turn: self.turn.id.clone(),
            root: root.id().clone(),
            of_main: root.of_main,
            authority: self.turn.authority,
            audience: self.turn.audience,
            work_class: self.turn.work_class,
            owner: self.owner.clone(),
        };
        let card = |id: CardId, digest: String, proposal: Proposal| Card {
            id,
            about: about.clone(),
            digest,
            proposal,
        };
        let waits = |card: CardId, step: Step| Ask::Card {
            card,
            root: root.id().clone(),
            step,
        };
        let (ask, row) = match new {
            NewAsk::Question { id, text, answers } => {
                let question = Question {
                    id: id.clone(),
                    about,
                    text,
                    answers,
                };
                // Nothing more starts by itself for a turn that the owner stopped, so only he can
                // answer.
                let default = question
                    .default()
                    .filter(|_| self.stopped(thread).is_none());
                let expires_at = default.map(|default| now.saturating_add(default.after_ms));
                let ask = Ask::Question {
                    question: id,
                    root: root.id().clone(),
                    expires_at,
                };
                (ask, Row::Question(question))
            }
            NewAsk::Action { id, digest, action } => {
                let covers = |rule: &&Rule| {
                    rule.covers(self.owner, self.bot.id(), &action.kind, &action.target)
                };
                // An owner who stopped the turn wants to see what it still asks for.
                let stopping = self.stopped(thread).is_some();
                let rule = self.rules.iter().find(covers).filter(|_| !stopping);
                let step = Step::new(rule, now);
                let row = Row::Card(card(id.clone(), digest, Proposal::Action(action)));
                (waits(id, step), row)
            }
            NewAsk::Rule {
                id,
                digest,
                kind,
                target,
                reason,
            } => {
                let step = Step::new(None, now);
                let proposal = Proposal::Rule {
                    kind,
                    target,
                    reason,
                };
                let row = Row::Card(card(id.clone(), digest, proposal));
                (waits(id, step), row)
            }
        };
        thread.ask(ask);
        row
    }
}

/// Queues the turn that tells the Bot how something it asked for ended. An open ask keeps a place
/// in the queue, so the turn always fits.
pub(super) fn follow(
    mut thread: Thread,
    about: &About,
    new: TurnId,
    source: Source,
    now: u64,
    rows: &mut Vec<Row>,
) -> Result<(), Refusal> {
    let new = New {
        id: new,
        root: about.root.clone(),
        lane: Lane::Foreground,
        authority: about.authority,
        audience: about.audience,
        work_class: about.work_class,
        source,
        joins_until: None,
    };
    rows.push(Row::Turn(thread.add(new, now)?));
    rows.push(Row::Thread(thread));
    Ok(())
}
