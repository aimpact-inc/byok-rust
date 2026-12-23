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
mod question;
mod rule;
mod slots;
mod thread;
mod turn;

pub use ask::{ASKS_MAX, About, Ask, NewAsk, NoAsk, Refused};
pub use bot::{Bot, Standing};
pub use budget::{Limits, Root, Spent, Usage};
pub use card::{
    APPROVAL_MS, Action, ActionOutcome, ActionReport, Approval, Approver, CARD_MS, Card, CardEnd,
    CardEnding, ERROR_MAX_CHARS, Lost, NotRun, Offer, OfferError, OnCard, Proposal, Step, Verdict,
};
pub use question::{
    AnswerOption, Answerer, Answers, Choices, ChoicesError, DefaultAnswer, OnQuestion, Question,
    QuestionEnd, QuestionEnding,
};
pub use rule::{Kind, Rule, Scope};
pub use slots::{SLOTS_FOR_MAIN, Slots, SlotsOf, WORKERS_PER_BOT, full};
pub use thread::{
    AUTO_CLOSE_MS, Block, Idle, Lane, Last, Live, Need, Open, Origin, Plan, QUEUE_MAX, Queued,
    QuotaNow, REVIEW_AFTER_MS, Reset, Review, Running, Setup, Shelf, State, Status, Thread, Title,
    TitleError,
};
pub use turn::{
    Authority, Coalesce, CoalesceError, Ending, Failure, Message, Quota, Source, Turn, TurnEnd,
};

use crate::{BotId, CardId, PersonId, RunId, ThreadId, TurnId};
use ask::Asking;
use serde::{Deserialize, Serialize};

/// How long "later" puts a result off.
pub const LATER_MS: u64 = 24 * 60 * 60 * 1000;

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
    OpenThread {
        bot: &'a Bot,
        id: ThreadId,
        /// The thread belongs to a routine, not to the owner.
        routine: bool,
        title: Title,
        provider: Option<String>,
    },
    /// The owner writes. The message joins a turn that waits, or gets the turn `new`.
    Send {
        bot: &'a Bot,
        thread: &'a Thread,
        /// The row of [`Thread::joinable`].
        joinable: Option<&'a Turn>,
        new: TurnId,
        sender: String,
        message: Message,
        /// Without it, each message has its own turn.
        coalesce: Option<&'a Coalesce>,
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
    },
    /// Starts [`Thread::next`].
    Start {
        bot: &'a Bot,
        thread: &'a Thread,
        root: &'a Root,
        run: RunId,
        setup: Setup,
        /// The slots of the Bot and of the device that takes the run.
        workers: &'a Slots,
        device: &'a Slots,
        device_limit: usize,
        limits: &'a Limits,
    },
    /// The Host cannot make an offer for [`Thread::next`].
    Block {
        thread: &'a Thread,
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
        /// The owner's rules for the action that the Bot asks for: at most one for this Bot and
        /// one for all.
        rules: &'a [Rule],
        report: Report,
    },
    Card {
        thread: &'a Thread,
        card: &'a Card,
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
        /// The row of this scope and action.
        rule: Option<&'a Rule>,
        scope: Scope,
        kind: &'a Kind,
    },
    /// The owner wants to be asked again. What was approved before stays approved.
    Revoke {
        rule: &'a Rule,
    },
    CancelTurn {
        thread: &'a Thread,
        turn: TurnId,
    },
    CloseThread {
        thread: &'a Thread,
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
    /// Sets the owner's limits for one root. The Host then tries its blocked turns again.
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
pub enum Report {
    /// The device does not have the session any more, so nothing ran. The turn runs again as
    /// `retry` with a new session, unless it has no thread to return to.
    SessionLost { retry: RunId },
    Ended {
        outcome: Outcome,
        /// Absent when the run never worked.
        used: Option<Usage>,
        memory_changed: Vec<String>,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Outcome {
    Succeeded {
        note: Option<String>,
        /// The session that the next turn can continue.
        session: Option<String>,
        asks: Vec<NewAsk>,
    },
    Failed(Failure),
    Cancelled,
}

/// Which limit a turn waits for.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Full {
    Bot,
    Device,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "row", rename_all = "snake_case")]
#[expect(clippy::large_enum_variant, reason = "a decision holds one thread")]
pub enum Row {
    Bot(Bot),
    Thread(Thread),
    Turn(Turn),
    TurnEnd(TurnEnd),
    Root(Root),
    Slots(Slots),
    Question(Question),
    QuestionEnd(QuestionEnd),
    Card(Card),
    CardEnd(CardEnd),
    Rule(Rule),
    Receipt(Receipt),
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
    /// Whoever carries out the action should stop. Its result does not count any more.
    StopAction {
        card: CardId,
    },
    /// No turn will use this session again. The device can remove it with its working directory.
    Release {
        session: String,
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

/// What the caller learns. A repeated request gets the same.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "reply", content = "id", rename_all = "snake_case")]
pub enum Reply {
    Done,
    Thread(ThreadId),
    /// The turn that answers the message. Several messages can get the same.
    Turn(TurnId),
    /// The caller, and nobody else, now carries out the action of the card. It is a reply and not
    /// an effect, because an effect can arrive twice and an action outside must not. When the
    /// caller dies, the action has an unknown end: [`ActionReport::HostRestarted`].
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
    #[error("the routine of the thread has not ended")]
    RoutineActive,
    #[error("too many turns wait in the thread")]
    QueueFull,
    #[error("a turn of the thread already runs")]
    ThreadBusy,
    #[error("no turn waits, or another one is next")]
    NothingToStart,
    #[error("no slot is free")]
    NoSlot(Full),
    #[error("a run that did not continue a session cannot lose one")]
    NoSession,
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
    #[error("the owner has to be asked about this every time")]
    AlwaysAsk,
    #[error("the request was already used for something else")]
    RequestReused,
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

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Receipt {
    pub key: String,
    pub digest: String,
    pub reply: Reply,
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
        if receipt.digest != request.digest {
            return Err(Refusal::RequestReused);
        }
        return Ok(Decision::Unchanged(receipt.reply.clone()));
    }
    let (mut rows, effects, reply) = match decide(command, now)? {
        Decision::Commit {
            rows,
            effects,
            reply,
        } => (rows, effects, reply),
        Decision::Unchanged(reply) => (Vec::new(), Vec::new(), reply),
    };
    rows.push(Row::Receipt(Receipt {
        key: request.key.to_owned(),
        digest: request.digest.to_owned(),
        reply: match &reply {
            // A repeated request must not carry out the action again.
            Reply::Act { .. } => Reply::Done,
            Reply::Done | Reply::Thread(_) | Reply::Turn(_) => reply.clone(),
        },
    }));
    Ok(Decision::Commit {
        rows,
        effects,
        reply,
    })
}

/// Decides one command.
pub fn decide(command: Command<'_>, now: u64) -> Result<Decision, Refusal> {
    match command {
        Command::CreateBot { bot, main, title } => {
            let thread = Thread::new(main, bot.clone(), Origin::Main, title, None, now);
            let reply = Reply::Thread(thread.id.clone());
            let bot = Bot {
                id: bot,
                standing: Standing::Active,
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
            let id = bot.id.clone();
            Ok(commit(vec![Row::Bot(Bot { id, standing })], Reply::Done))
        }
        Command::OpenThread {
            bot,
            id,
            routine,
            title,
            provider,
        } => {
            bot.takes_work()?;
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
            message,
            coalesce,
        } => {
            thread.belongs_to(&bot.id)?;
            bot.takes_work()?;
            let mut next = thread.clone();
            next.unshelve()?;
            if let (Some(coalesce), Some(id)) = (coalesce, thread.joinable(now)) {
                let turn = joinable.ok_or(Refusal::WrongRow)?;
                turn.is(id)?;
                if let Some(joined) = turn.join(&sender, &message, coalesce) {
                    let reply = Reply::Turn(joined.id.clone());
                    return Ok(commit(vec![Row::Thread(next), Row::Turn(joined)], reply));
                }
            }
            let window = coalesce.filter(|_| thread.is_busy());
            let queued = Queued {
                turn: new.clone(),
                root: new,
                since: now,
                lane: Lane::Foreground,
                joins_until: window.map(|coalesce| now.saturating_add(coalesce.window_ms())),
                block: None,
            };
            let messages = vec![message];
            let source = Source::Owner { sender, messages };
            new_root(next, queued, Authority::Owner, source, Vec::new())
        }
        Command::Trigger {
            bot,
            thread,
            new,
            request,
            authority,
        } => {
            thread.belongs_to(&bot.id)?;
            bot.takes_work()?;
            let mut next = thread.clone();
            let superseded = next.supersede(now)?;
            let queued = Queued {
                turn: new.clone(),
                root: new,
                since: now,
                lane: Lane::Background,
                joins_until: None,
                block: None,
            };
            let source = Source::Event { request };
            new_root(next, queued, authority, source, superseded)
        }
        Command::Start {
            bot,
            thread,
            root,
            run,
            setup,
            workers,
            device,
            device_limit,
            limits,
        } => {
            thread.belongs_to(&bot.id)?;
            workers.is(&SlotsOf::Bot(bot.id.clone()))?;
            let SlotsOf::Device(installation) = device.of() else {
                return Err(Refusal::WrongRow);
            };
            if thread.running().is_some() {
                return Err(Refusal::ThreadBusy);
            }
            root.is(&thread.next().ok_or(Refusal::NothingToStart)?.root)?;
            let mut next = thread.clone();
            if bot.takes_work().is_err() {
                let mut rows = next.drain(now)?;
                rows.push(Row::Thread(next));
                return Ok(commit(rows, Reply::Done));
            }
            let main = thread.is_main();
            if let Some(full) = full(main, workers, device, device_limit) {
                return Err(Refusal::NoSlot(full));
            }
            if root.exhausted(limits, now) {
                return block(next, Block::BudgetExhausted);
            }
            let root = root.start(run.clone(), now);
            let effects = next.start(run, setup, installation.clone(), now)?;
            let mut rows = vec![
                Row::Thread(next),
                Row::Root(root),
                Row::Slots(device.with(&thread.id)),
            ];
            if !main {
                rows.push(Row::Slots(workers.with(&thread.id)));
            }
            Ok(Decision::Commit {
                rows,
                effects,
                reply: Reply::Done,
            })
        }
        Command::Block {
            thread,
            turn,
            reason,
        } => {
            if thread.next().is_none_or(|next| next.turn != turn) {
                return Err(Refusal::NothingToStart);
            }
            block(thread.clone(), Block::NoOffer { reason })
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
            };
            end(&asking, thread.clone(), root, free, &run, report, now)
        }
        Command::Card {
            thread,
            card,
            new,
            step,
        } => card::decide(thread, card, new, step, now),
        Command::Question {
            bot,
            thread,
            question,
            new,
            step,
        } => question::decide(bot, thread, question, new, step, now),
        Command::Allow { rule, scope, kind } => {
            let row = Rule::allow(rule, scope, kind, now)?;
            Ok(commit_or_nothing(row))
        }
        Command::Revoke { rule } => Ok(commit_or_nothing(rule.revoke(now))),
        Command::CancelTurn { thread, turn } => {
            let mut next = thread.clone();
            let mut rows: Vec<Row> = next.cancel_queued(&turn, now).into_iter().collect();
            let effects: Vec<Effect> = next.cancel_running(&turn).into_iter().collect();
            if rows.is_empty() && effects.is_empty() {
                return Ok(Decision::Unchanged(Reply::Done));
            }
            rows.push(Row::Thread(next));
            Ok(Decision::Commit {
                rows,
                effects,
                reply: Reply::Done,
            })
        }
        Command::CloseThread {
            thread,
            routine_active,
        } => match thread.origin {
            Origin::Main => Err(Refusal::MainThread),
            Origin::Routine if routine_active => Err(Refusal::RoutineActive),
            Origin::Owner | Origin::Bot { .. } | Origin::Routine => close(thread, now),
        },
        Command::CloseIdleThread { thread, live } => {
            match thread.closes_at(live).filter(|at| *at <= now) {
                Some(_) => close(thread, now),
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
                Choice::Close => return close(thread, now),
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
        Command::SetLimits { root, limits } => Ok(commit(
            vec![Row::Root(root.with_limits(limits))],
            Reply::Done,
        )),
    }
}

/// Queues a turn that starts a root of its own.
fn new_root(
    mut thread: Thread,
    queued: Queued,
    authority: Authority,
    source: Source,
    mut rows: Vec<Row>,
) -> Result<Decision, Refusal> {
    let id = queued.turn.clone();
    let turn = Turn {
        id: id.clone(),
        thread: thread.id.clone(),
        root: queued.root.clone(),
        ordinal: thread.enqueue(queued)?,
        authority,
        source,
    };
    rows.extend([
        Row::Thread(thread),
        Row::Turn(turn),
        Row::Root(Root::new(id.clone())),
    ]);
    Ok(commit(rows, Reply::Turn(id)))
}

fn block(mut thread: Thread, block: Block) -> Result<Decision, Refusal> {
    Ok(if thread.block(block)? {
        commit(vec![Row::Thread(thread)], Reply::Done)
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
    let (mut outcome, used, memory_changed) = match report {
        Report::SessionLost { retry } => {
            let running = thread.running().ok_or(Refusal::NoSession)?;
            if !matches!(running.session, Plan::Resume { .. }) {
                return Err(Refusal::NoSession);
            }
            let outcome = if running.cancelling {
                Outcome::Cancelled
            } else {
                Outcome::Failed(Failure::NotRun)
            };
            if asking.bot.takes_work().is_ok()
                && let Some(effects) = thread.restart(retry.clone(), now)
            {
                let root = root.settle(run, None, now).start(retry, now);
                return Ok(Decision::Commit {
                    rows: vec![Row::Thread(thread), Row::Root(root)],
                    effects,
                    reply: Reply::Done,
                });
            }
            (outcome, None, Vec::new())
        }
        Report::Ended {
            outcome,
            used,
            memory_changed,
        } => (outcome, used, memory_changed),
    };
    let asks = match &mut outcome {
        Outcome::Succeeded { asks, .. } => std::mem::take(asks),
        Outcome::Failed(_) | Outcome::Cancelled => Vec::new(),
    };
    let (asked, refused) = asking.open(&mut thread, asks, now);
    let (mut rows, effects) = thread.end(outcome, refused, memory_changed, now);
    rows.extend(asked);
    rows.extend([Row::Thread(thread), Row::Root(root.settle(run, used, now))]);
    rows.extend(free);
    Ok(Decision::Commit {
        rows,
        effects,
        reply: Reply::Done,
    })
}

fn close(thread: &Thread, now: u64) -> Result<Decision, Refusal> {
    if !thread.is_open() {
        return Ok(Decision::Unchanged(Reply::Done));
    }
    let mut next = thread.clone();
    let (mut rows, effects) = next.close(now)?;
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
