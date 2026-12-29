//! The rules of Bot collaboration.
//!
//! [`decide`] is the only transition function. A [`Command`] borrows the rows that it reads, so
//! its type says what a store has to load: a few rows, never a history. The answer holds the rows
//! to write and the effects to store in the same commit. A store that finds a newer version of a
//! row that the command read loads again and asks again.
//!
//! The time and every new identifier come in with the command.

mod ask;
mod bot;
mod budget;
mod card;
mod deed;
pub mod dream;
pub mod memory;
pub mod messaging;
pub mod outbox;
mod question;
mod quote;
mod report;
mod retention;
mod routine;
mod rule;
mod slots;
mod thread;
mod turn;
pub mod work;
pub mod working_state;

pub use ask::{ASKS_MAX, About, Ask, NewAsk, Refused, Wanted, WhyNot};
pub use bot::{Bot, Mode, Standing};
pub use budget::{Limits, Root, Spent, Usage};
pub use card::{
    APPROVAL_MS, Action, ActionOutcome, ActionReport, Approval, Approver, CARD_MS, Card, CardEnd,
    CardEnding, ERROR_MAX_CHARS, Gone, Later, Lost, NotRun, Offer, OfferError, OnCard, Proposal,
    Step, Verdict,
};
pub use deed::{
    ACTIVE_THREADS_MAX, CONTINUED_PER_ROOT, CONTINUED_PER_THREAD, Deed, FORWARDS_PER_TURN,
    MESSAGES_PER_ROOT, OPENED_PER_ROOT, REACTIONS_PER_MESSAGE, REACTIONS_PER_TURN, Reach, Reacted,
    Reactions,
};
pub use dream::{
    CompiledConsolidation, ConsolidationAction, ConsolidationOp, ConsolidationPlan,
    ConsolidationSnapshot, ConsolidationSnapshotFile, DistilledMemoryCandidate, PlanConflict,
    PlannedMemoryWrite, RollbackConflict, RollbackEntry, RollbackOutcome,
    VerbatimResidentCompaction, build_consolidation_plan, compile_consolidation_plan,
    plan_rollback,
};
pub use memory::{
    AnchorError, DedupDecision, MOST_RESIDENT_BYTES, MemoryEntryRef, MemoryOriginAnchor,
    MemoryPartition, MemoryScope, PromotionConfirmation, PromotionDecision, ReviewCandidate,
    ReviewCandidateKind, ScopeError, VerifiedOrigin, build_owner_anchor, can_auto_merge,
    can_promote, exact_dedup_key, origin_of, verify_owner_anchor,
};
pub use messaging::{
    Attention, Audience, BlockKind, DeliveryPolicy, OutputDecision, OutputKind, attention,
    decide_output,
};
pub use outbox::{OutboxEvent, OutboxHead, OutboxItem, OutboxPage, OutboxState, Subject};
pub use question::{
    AnswerOption, Answerer, Answers, Choices, ChoicesError, DefaultAnswer, OnQuestion, Question,
    QuestionEnd, QuestionEnding,
};
pub use quote::{Forwarded, Quote, Said};
pub use report::{REPORT_MS, Reports, Untold};
pub use retention::{Answer, Receipt};
pub use routine::{
    Became, Come, Edit, Lifecycle, OPEN_ROUTINES_MAX, OpenRoutines, Passed, Prompt, PromptError,
    Routine, Start,
};
pub use rule::{Kind, Rule, Scope, Target};
pub use slots::{Holder, Room, SLOTS_FOR_MAIN, Slots, SlotsOf, WORKERS_PER_BOT};
pub use thread::{
    AUTO_CLOSE_MS, Account, Block, Cleared, Idle, Lane, Last, Live, Need, Open, Origin, Plan,
    QUEUE_MAX, Queued, QuotaNow, REVIEW_AFTER_MS, Replaced, Reset, Review, Running, Setup, Shelf,
    State, Status, Thread, Title, TitleError, WhyReplaced,
};
pub use turn::{
    Authority, Coalesce, CoalesceError, Ending, Failure, Message, Quota, Source, Turn, TurnEnd,
};
pub use work::{
    AdmissionDenial, AdmissionInput, AuthDenial, CollaborationAdmission, NecessityDenial,
    WorkClass, check_admission, event_work_class, inherit_work_class,
};
pub use working_state::{
    MAX_WORKING_STATE_BYTES, WorkingState, WorkingStateError, WorkingStateInput, WorkingStateRow,
};

use crate::{BotId, CardId, PersonId, ThreadId, TurnId};
use ask::Asking;
use byok_kernel::{InstallationId, RunId};
use serde::{Deserialize, Serialize};
use thread::New;

/// How long "later" puts a result off.
pub const LATER_MS: u64 = 24 * 60 * 60 * 1000;

/// Whether a named provider can take work when opening a non-routine thread.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProviderAvailability {
    #[default]
    Available,
    ToolAuthorizationUnsupported,
    Unavailable,
}

#[derive(Clone, Debug)]
pub enum Command<'a> {
    /// Creates a Bot with its main thread.
    CreateBot {
        bot: BotId,
        main: ThreadId,
        title: Title,
    },
    SetStanding {
        bot: &'a Bot,
        standing: Standing,
    },
    /// Whether the Bot starts work by itself. What it only wanted to do before does not happen
    /// later.
    SetMode {
        bot: &'a Bot,
        mode: Mode,
    },
    OpenThread {
        bot: &'a Bot,
        id: ThreadId,
        /// The thread belongs to a routine, not to the owner.
        routine: bool,
        title: Title,
        provider: Option<String>,
        availability: ProviderAvailability,
    },
    /// The owner writes. The message joins a turn that waits, or gets the turn `new`.
    Send {
        bot: &'a Bot,
        thread: &'a Thread,
        /// The row of [`Thread::joinable`].
        joinable: Option<&'a Turn>,
        new: TurnId,
        sender: String,
        audience: Audience,
        message: Message,
        /// Without it, each message has its own turn.
        coalesce: Option<&'a Coalesce>,
    },
    /// The owner passes on what somebody said, to a thread of any Bot.
    Forward {
        bot: &'a Bot,
        thread: &'a Thread,
        new: TurnId,
        audience: Audience,
        what: Forwarded<'a>,
        note: Option<String>,
    },
    /// Something outside happened. The Host asks once for each event: see [`Request`].
    Trigger {
        bot: &'a Bot,
        thread: &'a Thread,
        new: TurnId,
        request: String,
        /// Of whoever set up a schedule, and [`Authority::Outside`] when the request holds content
        /// from outside.
        authority: Authority,
        audience: Audience,
        /// Elasticity class (defaults to [`WorkClass::Maintenance`] via [`event_work_class`]).
        work_class: WorkClass,
    },
    /// Nightly memory consolidation on the Bot's main thread.
    Dream {
        bot: &'a Bot,
        thread: &'a Thread,
        new: TurnId,
        request: String,
    },
    /// Tells the main thread what other threads did for this root, from [`Reports::due_at`] on. A turn
    /// that waits to tell about the same root takes the news too.
    Report {
        bot: &'a Bot,
        main: &'a Thread,
        root: &'a Root,
        /// The turn [`Root::told_in`], if it still waits in the main thread.
        waiting: Option<&'a Turn>,
        new: TurnId,
        /// Where the owner set nothing for the root.
        limits: &'a Limits,
    },
    /// Ends the work of a Bot that stopped: the turns that wait, and the running one. The Host asks
    /// once for each thread of [`Effect::WithdrawWork`]. A Bot that already works again keeps only
    /// what came after the stop.
    Withdraw {
        bot: &'a Bot,
        thread: &'a Thread,
    },
    /// Starts [`Thread::next`], which is `turn`. A queue never holds a run that waits for another:
    /// the turn waits here until there is room.
    Start {
        bot: &'a Bot,
        thread: &'a Thread,
        root: &'a Root,
        turn: TurnId,
        run: RunId,
        setup: Setup,
        /// For a thread that gets its model with this run.
        replaces: Option<Replaced>,
        room: Room<'a>,
        limits: &'a Limits,
    },
    /// A device took the run. Its time counts from now on.
    Claimed {
        thread: &'a Thread,
        /// Of [`Running::root`].
        root: &'a Root,
        run: RunId,
    },
    /// The Host cannot make an offer for [`Thread::next`].
    Block {
        thread: &'a Thread,
        /// Of [`Thread::untold_roots`], as in all that can end work without a result.
        roots: &'a [Root],
        turn: TurnId,
        reason: String,
    },
    /// The Host finished a run, after all its retries.
    End {
        bot: &'a Bot,
        thread: &'a Thread,
        root: &'a Root,
        workers: &'a Slots,
        /// Of [`Running::device`].
        device: &'a Slots,
        run: RunId,
        /// Of [`Running::turn`].
        turn: &'a Turn,
        /// Who has to answer what the Bot asks.
        owner: &'a PersonId,
        /// The rules of this owner for the actions that the Bot asks for: for each action and
        /// connection at most one for this Bot and one for all.
        rules: &'a [Rule],
        reach: &'a Reach<'a>,
        report: Report,
    },
    Card {
        bot: &'a Bot,
        thread: &'a Thread,
        card: &'a Card,
        /// Of [`About::root`], when [`Thread::untold_roots`] holds it.
        root: Option<&'a Root>,
        /// The turn that tells the Bot, if the card ends now.
        new: TurnId,
        step: OnCard<'a>,
    },
    Question {
        bot: &'a Bot,
        thread: &'a Thread,
        question: &'a Question,
        /// The turn that brings the answer to the Bot.
        new: TurnId,
        step: OnQuestion<'a>,
    },
    /// The owner allows an action for good, in the settings.
    Allow {
        /// The row of this person, scope, action and connection.
        rule: Option<&'a Rule>,
        /// It becomes the owner of the rule. The rule covers only the Bots of this person.
        by: PersonId,
        scope: Scope,
        kind: &'a Kind,
        target: &'a Target,
    },
    /// The owner wants to be asked again. What the owner approved on a card stays approved. What
    /// the rule approved does not start any more.
    Revoke {
        rule: &'a Rule,
        by: PersonId,
    },
    CancelTurn {
        thread: &'a Thread,
        roots: &'a [Root],
        turn: TurnId,
        /// The immutable end of `turn` itself, never that of its continuation.
        end: Option<&'a TurnEnd>,
    },
    CloseThread {
        thread: &'a Thread,
        roots: &'a [Root],
        /// The routine of the thread has not ended.
        routine_active: bool,
    },
    /// Closes a thread whose [`Thread::closes_at`] has come.
    CloseIdleThread {
        thread: &'a Thread,
        live: &'a Live,
    },
    ReopenThread {
        thread: &'a Thread,
    },
    /// The owner clears the context of the main thread. The other threads and all messages stay.
    ClearContext {
        thread: &'a Thread,
    },
    RenameThread {
        thread: &'a Thread,
        title: Title,
    },
    /// The owner saw this result.
    ViewThread {
        thread: &'a Thread,
        result: TurnId,
    },
    /// The owner decides about the result that [`Thread::review`] names.
    ReviewThread {
        thread: &'a Thread,
        live: &'a Live,
        result: TurnId,
        choice: Choice,
    },
    /// Sets the owner's limits for one root.
    SetLimits {
        root: &'a Root,
        limits: Limits,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Choice {
    Close,
    Park,
    Later,
    Resume,
}

/// What the Host says about a run that ended.
#[derive(Clone, Debug, PartialEq, Eq)]
#[expect(
    clippy::large_enum_variant,
    reason = "one report carries one turn outcome"
)]
pub enum Report {
    /// The device did not start the run, and with a new offer it may. The turn waits again, once.
    NotStarted {
        /// The device does not have the session any more that the run continues.
        session_lost: bool,
    },
    Ended {
        outcome: Outcome,
        /// The session in which the run worked, also when it failed.
        session: Option<String>,
        /// Absent when the run never worked.
        used: Option<Usage>,
        memory_changed: Vec<String>,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Outcome {
    Succeeded {
        note: Option<String>,
        asks: Vec<NewAsk>,
        deeds: Vec<Deed>,
        working_state: Option<WorkingStateInput>,
    },
    Failed(Failure),
    Cancelled,
}

/// What a turn waits for.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Full {
    Bot,
    Device,
    /// Another run writes in the home of the Bot.
    Home,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "row", rename_all = "snake_case")]
#[expect(clippy::large_enum_variant, reason = "a decision holds one thread")]
pub enum Row {
    Bot(Bot),
    Thread(Thread),
    Turn(Turn),
    TurnEnd(TurnEnd),
    Reactions(Reactions),
    Routine(Routine),
    OpenRoutines(OpenRoutines),
    Root(Root),
    Slots(Slots),
    Question(Question),
    QuestionEnd(QuestionEnd),
    Card(Card),
    CardEnd(CardEnd),
    Rule(Rule),
    Receipt(Receipt),
    WorkingState(WorkingStateRow),
}

/// Work outside of these rows. It is stored in the same commit and done at least once.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "effect", rename_all = "snake_case")]
pub enum Effect {
    StartRun {
        run: RunId,
        turn: TurnId,
        session: Plan,
    },
    CancelRun {
        run: RunId,
    },
    /// Whoever carries out the action should stop, if it still can.
    StopAction {
        card: CardId,
    },
    /// No turn will use this session again. The device can remove it with its working directory.
    Release {
        device: InstallationId,
        session: String,
    },
    /// The Bot stopped. The Host sends [`Command::Withdraw`] for each of its threads that has work.
    WithdrawWork {
        bot: BotId,
    },
    /// The root may have room again. The Host starts the turns that [`Block::BudgetExhausted`]
    /// keeps back.
    RetryBlocked {
        root: TurnId,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Decision {
    Commit {
        rows: Vec<Row>,
        effects: Vec<Effect>,
        reply: Reply,
    },
    /// The command has nothing left to change. Nothing is written.
    Unchanged(Reply),
}

/// A cancellation names the turn the owner saw, even if its continuation was stopped.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TurnCancelResult {
    pub turn_id: TurnId,
    #[serde(flatten)]
    pub result: CancelOutcome,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "result", rename_all = "snake_case")]
pub enum CancelOutcome {
    /// The cancellation committed. The device may still be stopping.
    Cancelled,
    CancelPending,
    AlreadySettled {
        conclusion: String,
    },
}

impl CancelOutcome {
    fn settled(ending: &Ending) -> Self {
        let conclusion = match ending {
            Ending::Succeeded { .. } => "succeeded",
            Ending::Failed {
                failure: Failure::Declined,
            } => "declined",
            Ending::Failed {
                failure: Failure::Expired,
            } => "expired",
            Ending::Failed {
                failure: Failure::Quota(_) | Failure::Run { .. } | Failure::NoResult,
            } => "failed",
            Ending::Cancelled => "cancelled",
            Ending::Superseded => "superseded",
        };
        Self::AlreadySettled {
            conclusion: conclusion.into(),
        }
    }
}

/// What the caller learns. A repeated request gets the same.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "reply", content = "id", rename_all = "snake_case")]
pub enum Reply {
    Done,
    Cancel(TurnCancelResult),
    Thread(ThreadId),
    /// The turn that answers the message. Several messages can get the same.
    Turn(TurnId),
    /// The caller, and nobody else, now carries out the action of the card. It is a reply and not
    /// an effect, because an effect can arrive twice and an action outside must not. When the
    /// caller dies, the action has an unknown end: [`OnCard::Lose`].
    Act {
        card: CardId,
        until: u64,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum Refusal {
    #[error("the Bot is suspended")]
    BotSuspended,
    #[error("the Bot is archived")]
    BotArchived,
    #[error("the thread is closed")]
    ThreadClosed,
    #[error("the main thread does not allow this")]
    MainThread,
    #[error("only the main thread allows this")]
    OnlyMain,
    #[error("the routine of the thread has not ended")]
    RoutineActive,
    #[error("the routine has ended")]
    RoutineEnded,
    #[error("too many turns wait in the thread")]
    QueueFull,
    #[error("a turn of the thread already runs")]
    ThreadBusy,
    #[error("nobody said this")]
    NoMessage,
    #[error("no turn waits, or another one is next")]
    NothingToStart,
    #[error("no slot is free")]
    NoSlot(Full),
    #[error("the root has used up its budget")]
    BudgetExhausted,
    #[error("it is not time for this yet")]
    NotDue,
    #[error("the owner is not asked about this result now")]
    NotForReview,
    #[error("the owner is asked, and this is somebody else")]
    NotTheOwner,
    #[error("the card is not the one that was shown")]
    CardDiffers,
    #[error("the card was decided in another way")]
    AlreadyDecided,
    #[error("the question has another answer")]
    AlreadyAnswered,
    #[error("the time to decide is over")]
    TooLate,
    #[error("the question does not take this answer")]
    InvalidAnswer,
    #[error("the action of the card cannot start or end now")]
    CardNotReady,
    #[error("somebody else carries out the action")]
    ClaimedByAnother,
    #[error("the owner has to be asked about this every time")]
    AlwaysAsk,
    #[error("the selected provider is not available")]
    ProviderUnavailable,
    #[error("the user on this device does not let agents run without asking")]
    ToolAuthorizationUnsupported,
    #[error("the request was already used for something else")]
    RequestReused,
    /// It was carried out. See [`Receipt::forget`].
    #[error("the request is so old that its answer is forgotten")]
    RequestExpired,
    /// The caller loaded a row that the command is not about.
    #[error("the rows do not belong together")]
    WrongRow,
}

/// The identity that the caller gives to a request, so that sending it again changes nothing.
#[derive(Clone, Copy, Debug)]
pub struct Request<'a> {
    /// Unique within the tenant: the key of a client, of an inbound message or of an event.
    pub key: &'a str,
    /// Digest of everything that decides what the request does.
    pub digest: &'a str,
    /// The receipt that the store has for the key.
    pub receipt: Option<&'a Receipt>,
}

/// Decides a request that may arrive more than once. A refusal leaves no receipt, so the same
/// request can succeed later.
pub fn decide_once(
    request: Request<'_>,
    command: Command<'_>,
    now: u64,
) -> Result<Decision, Refusal> {
    if let Some(receipt) = request.receipt {
        if receipt.key != request.key {
            return Err(Refusal::WrongRow);
        }
        let answer = receipt.answer.as_ref().ok_or(Refusal::RequestExpired)?;
        if answer.digest != request.digest {
            return Err(Refusal::RequestReused);
        }
        return Ok(Decision::Unchanged(answer.reply.clone()));
    }
    let (mut rows, effects, reply) = match decide(command, now)? {
        Decision::Commit {
            rows,
            effects,
            reply,
        } => (rows, effects, reply),
        Decision::Unchanged(reply) => (Vec::new(), Vec::new(), reply),
    };
    let again = match &reply {
        // A repeated request must not carry out the action again.
        Reply::Act { .. } => Reply::Done,
        Reply::Done | Reply::Thread(_) | Reply::Turn(_) | Reply::Cancel(_) => reply.clone(),
    };
    let receipt = Receipt::new(request.key, request.digest, again, now);
    rows.push(Row::Receipt(receipt));
    Ok(Decision::Commit {
        rows,
        effects,
        reply,
    })
}

impl<'a> Command<'a> {
    fn bot(&self) -> Option<&'a Bot> {
        match self {
            Self::SetStanding { bot, .. }
            | Self::SetMode { bot, .. }
            | Self::OpenThread { bot, .. }
            | Self::Send { bot, .. }
            | Self::Forward { bot, .. }
            | Self::Trigger { bot, .. }
            | Self::Dream { bot, .. }
            | Self::Report { bot, .. }
            | Self::Withdraw { bot, .. }
            | Self::Start { bot, .. }
            | Self::End { bot, .. }
            | Self::Card { bot, .. }
            | Self::Question { bot, .. } => Some(bot),
            Self::CreateBot { .. }
            | Self::Claimed { .. }
            | Self::Block { .. }
            | Self::Allow { .. }
            | Self::Revoke { .. }
            | Self::CancelTurn { .. }
            | Self::CloseThread { .. }
            | Self::CloseIdleThread { .. }
            | Self::ReopenThread { .. }
            | Self::ClearContext { .. }
            | Self::RenameThread { .. }
            | Self::ViewThread { .. }
            | Self::ReviewThread { .. }
            | Self::SetLimits { .. } => None,
        }
    }
}

/// Decides one command.
pub fn decide(command: Command<'_>, now: u64) -> Result<Decision, Refusal> {
    let now = command.bot().map_or(now, |bot| bot.clock(now));
    match command {
        Command::CreateBot { bot, main, title } => {
            let thread = Thread::new(main, bot.clone(), Origin::Main, title, None, now);
            let reply = Reply::Thread(thread.id.clone());
            let bot = Bot {
                id: bot,
                main: thread.id.clone(),
                standing: Standing::Active,
                mode: Mode::Auto,
                stopped_at: None,
            };
            Ok(commit(vec![Row::Bot(bot), Row::Thread(thread)], reply))
        }
        Command::SetStanding { bot, standing } => {
            if bot.standing == standing {
                return Ok(Decision::Unchanged(Reply::Done));
            }
            if bot.standing == Standing::Archived {
                return Err(Refusal::BotArchived);
            }
            let mut next = bot.clone();
            next.standing = standing;
            let bot = next.id.clone();
            let stops = next.takes_work().is_err();
            if stops {
                next.stopped_at = Some(now);
            }
            Ok(Decision::Commit {
                rows: vec![Row::Bot(next)],
                effects: stops
                    .then_some(Effect::WithdrawWork { bot })
                    .into_iter()
                    .collect(),
                reply: Reply::Done,
            })
        }
        Command::SetMode { bot, mode } => {
            if bot.mode == mode {
                return Ok(Decision::Unchanged(Reply::Done));
            }
            if bot.standing == Standing::Archived {
                return Err(Refusal::BotArchived);
            }
            let mut next = bot.clone();
            next.mode = mode;
            Ok(commit(vec![Row::Bot(next)], Reply::Done))
        }
        Command::OpenThread {
            bot,
            id,
            routine,
            title,
            provider,
            availability,
        } => {
            bot.takes_work()?;
            if !routine && provider.is_some() {
                match availability {
                    ProviderAvailability::Available => {}
                    ProviderAvailability::ToolAuthorizationUnsupported => {
                        return Err(Refusal::ToolAuthorizationUnsupported);
                    }
                    ProviderAvailability::Unavailable => {
                        return Err(Refusal::ProviderUnavailable);
                    }
                }
            }
            let origin = if routine {
                Origin::Routine
            } else {
                Origin::Owner
            };
            let thread = Thread::new(id.clone(), bot.id.clone(), origin, title, provider, now);
            Ok(commit(vec![Row::Thread(thread)], Reply::Thread(id)))
        }
        Command::Send {
            bot,
            thread,
            joinable,
            new,
            sender,
            audience,
            message,
            coalesce,
        } => {
            thread.belongs_to(&bot.id)?;
            bot.takes_work()?;
            let mut next = thread.clone();
            next.unshelve()?;
            let old = |id: &&TurnId| {
                let mut queue = thread.queue().iter();
                queue.any(|it| it.turn == **id && bot.has_stopped_since(it.since))
            };
            let waiting = thread.joinable(now).filter(|id| !old(id));
            if let (Some(coalesce), Some(id)) = (coalesce, waiting) {
                let turn = joinable.ok_or(Refusal::WrongRow)?;
                turn.is(id)?;
                if let Some(joined) = turn.join(&sender, audience, &message, coalesce) {
                    let reply = Reply::Turn(joined.id.clone());
                    return Ok(commit(vec![Row::Thread(next), Row::Turn(joined)], reply));
                }
            }
            let window = coalesce.filter(|_| thread.is_busy());
            let authority = message.authority();
            let messages = vec![message];
            let new = New {
                root: new.clone(),
                id: new,
                lane: Lane::Foreground,
                authority,
                audience,
                work_class: WorkClass::Required,
                source: Source::Owner { sender, messages },
                joins_until: window.map(|coalesce| now.saturating_add(coalesce.window_ms())),
            };
            new_root(next, new, now, Vec::new())
        }
        Command::Forward {
            bot,
            thread,
            new,
            audience,
            what,
            note,
        } => quote::forward(bot, thread, new, audience, what, note, now),
        Command::Report {
            bot,
            main,
            root,
            waiting,
            new,
            limits,
        } => report::report(bot, main, root, waiting, new, limits, now),
        Command::Trigger {
            bot,
            thread,
            new,
            request,
            authority,
            audience,
            work_class,
        } => {
            thread.belongs_to(&bot.id)?;
            bot.takes_work()?;
            let mut next = thread.clone();
            let superseded = next.supersede(now)?;
            let new = New {
                root: new.clone(),
                id: new,
                lane: Lane::Background,
                authority,
                audience,
                work_class,
                source: Source::Event { request },
                joins_until: None,
            };
            new_root(next, new, now, superseded)
        }
        Command::Dream {
            bot,
            thread,
            new,
            request,
        } => {
            thread.belongs_to(&bot.id)?;
            if !thread.is_main() {
                return Err(Refusal::WrongRow);
            }
            bot.takes_work()?;
            let mut next = thread.clone();
            let superseded = next.supersede_dream(now)?;
            let new = New {
                root: new.clone(),
                id: new,
                lane: Lane::Background,
                authority: Authority::Bot,
                audience: Audience::DirectOwner,
                work_class: WorkClass::Maintenance,
                source: Source::Dream { request },
                joins_until: None,
            };
            new_root(next, new, now, superseded)
        }
        Command::Withdraw { bot, thread } => {
            thread.belongs_to(&bot.id)?;
            Ok(withdraw(bot, thread.clone(), now))
        }
        Command::Start {
            bot,
            thread,
            root,
            turn,
            run,
            setup,
            replaces,
            room,
            limits,
        } => {
            thread.belongs_to(&bot.id)?;
            let Room {
                workers, device, ..
            } = room;
            workers.is(&SlotsOf::Bot(bot.id.clone()))?;
            let SlotsOf::Device(installation) = device.of() else {
                return Err(Refusal::WrongRow);
            };
            if thread.running().is_some() {
                return Err(Refusal::ThreadBusy);
            }
            let head = thread.next().filter(|next| next.turn == turn);
            let head = head.ok_or(Refusal::NothingToStart)?;
            root.is(&head.root)?;
            let mut next = thread.clone();
            if bot.has_stopped_since(head.since) {
                return Ok(withdraw(bot, next, now));
            }
            let main = thread.is_main();
            let full = room.full(main);
            if let (Some(full), None) = (full, &head.block) {
                return Err(Refusal::NoSlot(full));
            }
            if root.exhausted(limits, now) {
                let roots = std::slice::from_ref(root);
                return block(next, roots, Block::BudgetExhausted, now);
            }
            if full.is_some() {
                next.unblock();
                // What blocked the turn is over. Now it waits for a slot like any other, and so
                // whoever frees one finds it.
                return Ok(commit(vec![Row::Thread(next)], Reply::Done));
            }
            let effects = next.start(run, setup, replaces, installation.clone(), now)?;
            let mut rows = vec![Row::Thread(next), Row::Slots(device.with(thread))];
            if !main {
                rows.push(Row::Slots(workers.with(thread)));
            }
            Ok(Decision::Commit {
                rows,
                effects,
                reply: Reply::Done,
            })
        }
        Command::Claimed { thread, root, run } => {
            let mut next = thread.clone();
            let Some(charged) = next.claim(&run, now) else {
                return Ok(Decision::Unchanged(Reply::Done));
            };
            root.is(&charged)?;
            let rows = vec![Row::Thread(next), Row::Root(root.claimed(run, now))];
            Ok(commit(rows, Reply::Done))
        }
        Command::Block {
            thread,
            roots,
            turn,
            reason,
        } => {
            if thread.next().is_none_or(|next| next.turn != turn) {
                return Err(Refusal::NothingToStart);
            }
            block(thread.clone(), roots, Block::NoOffer { reason }, now)
        }
        Command::End {
            bot,
            thread,
            root,
            workers,
            device,
            run,
            turn,
            owner,
            rules,
            reach,
            report,
        } => {
            thread.belongs_to(&bot.id)?;
            let Some(running) = thread.running().filter(|running| running.run == run) else {
                return Ok(Decision::Unchanged(Reply::Done));
            };
            root.is(&running.root)?;
            turn.is(&running.turn)?;
            workers.is(&SlotsOf::Bot(bot.id.clone()))?;
            device.is(&SlotsOf::Device(running.device.clone()))?;
            let mut free = vec![Row::Slots(device.without(&thread.id))];
            if !thread.is_main() {
                free.push(Row::Slots(workers.without(&thread.id)));
            }
            let asking = Asking {
                bot,
                turn,
                owner,
                rules,
                reach,
            };
            end(&asking, thread.clone(), root, free, &run, report, now)
        }
        Command::Card {
            bot,
            thread,
            card,
            root,
            new,
            step,
        } => card::decide(bot, thread, card, root, new, step, now),
        Command::Question {
            bot,
            thread,
            question,
            new,
            step,
        } => question::decide(bot, thread, question, new, step, now),
        Command::Allow {
            rule,
            by,
            scope,
            kind,
            target,
        } => {
            let row = Rule::allow(rule, &by, scope, kind, target, now)?;
            Ok(commit_or_nothing(row))
        }
        Command::Revoke { rule, by } => Ok(commit_or_nothing(rule.revoke(&by, now)?)),
        Command::CancelTurn {
            thread,
            roots,
            turn,
            end,
        } => {
            let target = thread.cancel_target(&turn);
            let reply = |result| {
                Reply::Cancel(TurnCancelResult {
                    turn_id: turn.clone(),
                    result,
                })
            };
            let mut next = thread.clone();
            let mut rows: Vec<Row> = next.cancel_queued(target, now).into_iter().collect();
            let effects: Vec<Effect> = next.cancel_running(target).into_iter().collect();
            if rows.is_empty() && effects.is_empty() {
                let result = if thread
                    .running()
                    .is_some_and(|r| r.turn == *target && r.cancelling)
                {
                    CancelOutcome::CancelPending
                } else {
                    let known = end.filter(|e| e.turn == turn).ok_or(Refusal::WrongRow)?;
                    CancelOutcome::settled(&known.ending)
                };
                return Ok(Decision::Unchanged(reply(result)));
            }
            rows.extend(report::tell(&mut next, roots, now)?);
            rows.push(Row::Thread(next));
            Ok(Decision::Commit {
                rows,
                effects,
                reply: reply(CancelOutcome::Cancelled),
            })
        }
        Command::CloseThread {
            thread,
            roots,
            routine_active,
        } => match thread.origin {
            Origin::Main => Err(Refusal::MainThread),
            Origin::Routine if routine_active => Err(Refusal::RoutineActive),
            Origin::Owner | Origin::Bot { .. } | Origin::Routine => close(thread, roots, now),
        },
        Command::CloseIdleThread { thread, live } => {
            match thread.closes_at(live).filter(|at| *at <= now) {
                Some(_) => close(thread, &[], now),
                None => Err(Refusal::NotDue),
            }
        }
        Command::ReopenThread { thread } => {
            if thread.is_open() {
                return Ok(Decision::Unchanged(Reply::Done));
            }
            let mut next = thread.clone();
            next.reopen(now);
            Ok(commit(vec![Row::Thread(next)], Reply::Done))
        }
        Command::ClearContext { thread } => {
            if !thread.is_main() {
                return Err(Refusal::OnlyMain);
            }
            let mut next = thread.clone();
            let Some(effects) = next.clear(now)? else {
                return Ok(Decision::Unchanged(Reply::Done));
            };
            let cleared = WorkingStateRow {
                thread: thread.id().clone(),
                state: None,
            };
            Ok(Decision::Commit {
                rows: vec![Row::Thread(next), Row::WorkingState(cleared)],
                effects,
                reply: Reply::Done,
            })
        }
        Command::RenameThread { thread, title } => {
            if thread.is_main() {
                return Err(Refusal::MainThread);
            }
            let mut next = thread.clone();
            next.title = title;
            Ok(commit(vec![Row::Thread(next)], Reply::Done))
        }
        Command::ViewThread { thread, result } => {
            let mut next = thread.clone();
            if next.view(&result, now) {
                Ok(commit(vec![Row::Thread(next)], Reply::Done))
            } else {
                Ok(Decision::Unchanged(Reply::Done))
            }
        }
        Command::ReviewThread {
            thread,
            live,
            result,
            choice,
        } => {
            let review = thread.review(live).filter(|review| review.result == result);
            let review = review.ok_or(Refusal::NotForReview)?;
            let asked = match (choice, review.due) {
                (Choice::Resume, due) => due.is_none(),
                (Choice::Close | Choice::Park | Choice::Later, due) => {
                    due.is_some_and(|due| due <= now)
                }
            };
            if !asked {
                return Err(Refusal::NotForReview);
            }
            let shelf = match choice {
                Choice::Close => return close(thread, &[], now),
                Choice::Park => Some(Shelf::Parked { result }),
                Choice::Later => Some(Shelf::Later {
                    result,
                    until: now.saturating_add(LATER_MS),
                }),
                Choice::Resume => None,
            };
            let mut next = thread.clone();
            next.shelve(shelf, now)?;
            Ok(commit(vec![Row::Thread(next)], Reply::Done))
        }
        Command::SetLimits { root, limits } => Ok(Decision::Commit {
            rows: vec![Row::Root(root.with_limits(limits))],
            effects: vec![Effect::RetryBlocked {
                root: root.id().clone(),
            }],
            reply: Reply::Done,
        }),
    }
}

/// Queues a turn that starts a root of its own.
fn new_root(
    mut thread: Thread,
    new: New,
    now: u64,
    mut rows: Vec<Row>,
) -> Result<Decision, Refusal> {
    let audience = new.audience;
    let work_class = new.work_class;
    let turn = thread.add(new, now)?;
    let id = turn.id.clone();
    let root = Root::new_with_context(id.clone(), thread.is_main(), audience, work_class);
    rows.extend([Row::Thread(thread), Row::Turn(turn), Row::Root(root)]);
    Ok(commit(rows, Reply::Turn(id)))
}

fn withdraw(bot: &Bot, mut thread: Thread, now: u64) -> Decision {
    let untold = thread.untold.len();
    let (mut rows, effects) = thread.withdraw(bot, now);
    if rows.is_empty() && effects.is_empty() && thread.untold.len() == untold {
        return Decision::Unchanged(Reply::Done);
    }
    rows.push(Row::Thread(thread));
    Decision::Commit {
        rows,
        effects,
        reply: Reply::Done,
    }
}

fn block(mut thread: Thread, roots: &[Root], block: Block, now: u64) -> Result<Decision, Refusal> {
    Ok(if thread.block(block)? {
        let mut rows = report::tell(&mut thread, roots, now)?;
        rows.push(Row::Thread(thread));
        commit(rows, Reply::Done)
    } else {
        Decision::Unchanged(Reply::Done)
    })
}

fn end(
    asking: &Asking<'_>,
    mut thread: Thread,
    root: &Root,
    free: Vec<Row>,
    run: &RunId,
    report: Report,
    now: u64,
) -> Result<Decision, Refusal> {
    let mut effects = Vec::new();
    let (mut outcome, session, used, memory_changed) = match report {
        Report::NotStarted { session_lost } => {
            let is_stopped = |running: &Running| {
                running.cancelling || asking.bot.has_stopped_since(running.since)
            };
            if thread.running().is_some_and(is_stopped) {
                if session_lost {
                    effects.extend(thread.forget_session());
                }
                (Outcome::Cancelled, None, None, Vec::new())
            } else if let Some((mut rows, more)) = thread.take_back(session_lost, now) {
                let settled = root.settle(run, None, now);
                effects.extend(more);
                effects.extend(retry_blocked(root, &settled, now));
                rows.extend([Row::Thread(thread), Row::Root(settled)]);
                rows.extend(free);
                return Ok(Decision::Commit {
                    rows,
                    effects,
                    reply: Reply::Done,
                });
            } else {
                if session_lost {
                    effects.extend(thread.forget_session());
                }
                let outcome = Outcome::Failed(Failure::Declined);
                (outcome, None, None, Vec::new())
            }
        }
        Report::Ended {
            outcome,
            session,
            used,
            memory_changed,
        } => (outcome, session, used, memory_changed),
    };
    let mut settled = root.settle(run, used, now);
    effects.extend(retry_blocked(root, &settled, now));
    let (asks, deeds, working_state) = match &mut outcome {
        Outcome::Succeeded {
            asks,
            deeds,
            working_state,
            ..
        } => (
            std::mem::take(asks),
            std::mem::take(deeds),
            working_state.take(),
        ),
        Outcome::Failed(_) | Outcome::Cancelled => (Vec::new(), Vec::new(), None),
    };
    let stopped = asking.stopped(&thread);
    // The owner sees the answer of a turn that he stopped, and wants nothing more to come of it.
    let is_news = thread.is_open()
        && stopped.is_none()
        && matches!(outcome, Outcome::Succeeded { .. } | Outcome::Failed(_));
    let is_news = is_news || (!memory_changed.is_empty() && stopped != Some(WhyNot::BotStopped));
    let (asked, mut refused) = asking.open(&mut thread, &settled, asks, now);
    let (done, not_done) = asking.carry_out(&mut thread, &mut settled, deeds, now);
    refused.extend(not_done);
    let mut working_state_row = None;
    if let Some(input) = working_state
        && !asking.turn.is_dream()
        && stopped.is_none()
        && thread.remembers(&asking.turn.id, asking.turn.ordinal)
    {
        match input.into_state(asking.turn.id.clone(), now) {
            Ok(state) => {
                working_state_row = Some(Row::WorkingState(WorkingStateRow {
                    thread: thread.id().clone(),
                    state: Some(state),
                }));
            }
            Err(error) => refused.push(Refused {
                wanted: Wanted::WorkingState {
                    reason: error.reason,
                },
                why: error.why,
            }),
        }
    }
    let next = done.iter().find_map(|row| {
        if let Row::Turn(turn) = row
            && turn.thread == thread.id
        {
            Some(turn.id.clone())
        } else {
            None
        }
    });
    let (mut rows, more) = thread.end(outcome, refused, session, memory_changed, now);
    thread.goes_on_in(next);
    effects.extend(more);
    if settled.of_main && !thread.is_main() {
        if is_news {
            thread.keep_for_main(asking.turn, now);
        }
        if let Some(told) = thread.tell(&settled, Some(asking.bot), now) {
            settled = told;
        }
    }
    rows.extend(asked);
    rows.extend(done);
    rows.extend(working_state_row);
    rows.extend([Row::Thread(thread), Row::Root(settled)]);
    rows.extend(free);
    Ok(Decision::Commit {
        rows,
        effects,
        reply: Reply::Done,
    })
}

/// A run that ended can count for less than the time that passed since its device took it.
fn retry_blocked(before: &Root, after: &Root, now: u64) -> Option<Effect> {
    let root = after.id().clone();
    (after.spent(now).ms < before.spent(now).ms).then_some(Effect::RetryBlocked { root })
}

fn close(thread: &Thread, roots: &[Root], now: u64) -> Result<Decision, Refusal> {
    if !thread.is_open() {
        return Ok(Decision::Unchanged(Reply::Done));
    }
    let mut next = thread.clone();
    let (mut rows, effects) = next.close(now)?;
    rows.extend(report::tell(&mut next, roots, now)?);
    rows.push(Row::Thread(next));
    Ok(Decision::Commit {
        rows,
        effects,
        reply: Reply::Done,
    })
}

fn commit_or_nothing(row: Option<Row>) -> Decision {
    match row {
        Some(row) => commit(vec![row], Reply::Done),
        None => Decision::Unchanged(Reply::Done),
    }
}

fn commit(rows: Vec<Row>, reply: Reply) -> Decision {
    Decision::Commit {
        rows,
        effects: Vec::new(),
        reply,
    }
}
