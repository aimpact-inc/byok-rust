//! What a Bot does by itself with the result of a turn, inside of its own threads.
//!
//! The main thread directs the others: it opens them, gives them work and chooses their models.
//! Every other thread can only go on with its own work. Threads never talk to each other, so work
//! cannot go around in a circle that nobody oversees.

use super::ask::Asking;
use super::thread::New;
use super::work::{WorkClass, inherit_work_class};
use super::{
    Authority, Edit, Lane, Limits, Mode, OpenRoutines, Origin, Prompt, Refused, Replaced, Root,
    Routine, Row, Source, Thread, Title, Turn, Wanted, WhyNot,
};
use crate::{ThreadId, TurnId};
use byok_host::schedule::Schedule;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// Threads that all work of one root opens.
pub const OPENED_PER_ROOT: usize = 4;
/// Messages that the main thread sends to other threads in all work of one root.
pub const MESSAGES_PER_ROOT: usize = 8;
/// Turns with which one thread goes on by itself in all work of one root.
pub const CONTINUED_PER_THREAD: usize = 4;
/// The same for all threads of the root.
pub const CONTINUED_PER_ROOT: usize = 16;
/// Threads of one Bot that have work or wait for the owner. A Bot opens no more then.
pub const ACTIVE_THREADS_MAX: usize = 16;

/// Messages that one turn passes on.
pub const FORWARDS_PER_TURN: usize = 4;
pub const REACTIONS_PER_TURN: usize = 3;
/// Different reactions of the Bot to one message.
pub const REACTIONS_PER_MESSAGE: usize = 8;

/// One thing to do. The Host checked its form and gave it identifiers that are not in use.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "deed", rename_all = "snake_case")]
pub enum Deed {
    /// Opens a thread for one piece of work, which is its first turn.
    Open {
        thread: ThreadId,
        turn: TurnId,
        title: Title,
        provider: String,
        /// Why this model.
        reason: String,
        request: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        work_class: Option<WorkClass>,
    },
    /// Gives a thread more work or more to know.
    Message {
        thread: ThreadId,
        turn: TurnId,
        text: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        work_class: Option<WorkClass>,
    },
    /// Passes on a message of the owner that this turn answers, in the owner's words.
    Forward {
        thread: ThreadId,
        turn: TurnId,
        message: String,
        note: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        work_class: Option<WorkClass>,
    },
    /// Answers a message of the owner in this thread with an emoji. The Host checked that it is
    /// one.
    React {
        /// The turn of the message.
        turn: TurnId,
        message: String,
        emoji: String,
    },
    /// Goes on in the same thread with another turn.
    Continue {
        turn: TurnId,
        request: String,
    },
    Rename {
        thread: ThreadId,
        title: Title,
    },
    /// Another model does the work of the thread from its next turn on.
    Retarget {
        thread: ThreadId,
        provider: String,
        reason: String,
    },
    /// Starts work at planned times, in a new thread.
    Plan {
        thread: ThreadId,
        schedule: Schedule,
        prompt: Prompt,
    },
    EditRoutine {
        thread: ThreadId,
        edit: Edit,
    },
}

/// What the deeds of one turn can touch and what limits them.
#[derive(Clone, Copy, Debug)]
pub struct Reach<'a> {
    /// The threads that the deeds name, as far as they exist.
    pub threads: &'a [Thread],
    /// The turns whose messages get a reaction, as far as they exist.
    pub reacted: &'a [Reacted],
    /// The routines that the deeds name, as far as they exist.
    pub routines: &'a [Routine],
    /// Of the Bot, when it ever had one.
    pub open_routines: Option<&'a OpenRoutines>,
    /// How many threads of the Bot satisfy [`Thread::is_active`].
    pub active: usize,
    /// The models that the Bot can use now.
    pub providers: &'a [String],
    /// The model that the owner picked, when it is not among them.
    pub replaces: Option<&'a Replaced>,
    /// Where the owner set nothing for the root.
    pub limits: &'a Limits,
}

/// A turn, and how the Bot reacted to its messages so far.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Reacted {
    pub turn: Turn,
    pub reactions: Option<Reactions>,
}

/// The reactions of the Bot to the messages of one turn, in the order in which it gave them.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Reactions {
    pub turn: TurnId,
    pub to: BTreeMap<String, Vec<String>>,
}

impl Turn {
    /// The owner said or answered something, and this turn works on just that.
    pub(super) fn is_asked_by_owner(&self) -> bool {
        // The default answer of a question stays in the root of the turn that asked.
        let own_root = self.root == self.id;
        match self.source {
            Source::Owner { .. } | Source::Answer { .. } => {
                own_root && self.authority == Authority::Owner
            }
            Source::Event { .. }
            | Source::Dream { .. }
            | Source::Action { .. }
            | Source::Bot { .. }
            | Source::Forward { .. }
            | Source::Reports { .. } => false,
        }
    }
}

impl Asking<'_> {
    /// Does what is allowed, in the given order. One refusal leaves the others and the result of
    /// the turn.
    pub(super) fn carry_out(
        &self,
        own: &mut Thread,
        root: &mut Root,
        deeds: Vec<Deed>,
        now: u64,
    ) -> (Vec<Row>, Vec<Refused>) {
        let mut doing = Doing {
            asking: self,
            root,
            now,
            woken: 0,
            forwards: 0,
            reacted: 0,
            changed: Vec::new(),
            turns: Vec::new(),
            reactions: Vec::new(),
            routines: Vec::new(),
            open_routines: None,
        };
        let mut refused = Vec::new();
        for deed in deeds {
            if let Err(why) = doing.one(own, &deed) {
                let wanted = Wanted::Deed(deed);
                refused.push(Refused { wanted, why });
            }
        }
        let threads = doing.changed.into_iter().map(Row::Thread);
        let turns = doing.turns.into_iter().map(Row::Turn);
        let reactions = doing.reactions.into_iter().map(Row::Reactions);
        let routines = doing.routines.into_iter().map(Row::Routine);
        let open_routines = doing.open_routines.into_iter().map(Row::OpenRoutines);
        let rows = threads.chain(turns).chain(reactions).chain(routines);
        (rows.chain(open_routines).collect(), refused)
    }
}

/// The work of [`Asking::carry_out`]. A deed sees what those before it changed.
pub(super) struct Doing<'a> {
    pub(super) asking: &'a Asking<'a>,
    root: &'a mut Root,
    pub(super) now: u64,
    /// Threads that had no work before.
    woken: usize,
    forwards: usize,
    reacted: usize,
    changed: Vec<Thread>,
    turns: Vec<Turn>,
    reactions: Vec<Reactions>,
    pub(super) routines: Vec<Routine>,
    pub(super) open_routines: Option<OpenRoutines>,
}

impl Doing<'_> {
    fn one(&mut self, own: &mut Thread, deed: &Deed) -> Result<(), WhyNot> {
        let Asking {
            bot, turn, reach, ..
        } = self.asking;
        if let Some(why) = self.asking.stopped(own) {
            return Err(why);
        }
        if turn.is_dream() {
            return Err(WhyNot::DreamTurn);
        }
        // Only the owner gives work. This stands before every deed, so a new one is refused too.
        if turn.authority == Authority::Outside {
            return Err(WhyNot::FromOutside);
        }
        if !own.is_open() {
            return Err(WhyNot::ThreadClosed);
        }
        match (deed, own.is_main()) {
            (Deed::Continue { .. }, true) => return Err(WhyNot::MainThread),
            (Deed::Continue { .. }, false) | (Deed::React { .. }, _) | (_, true) => {}
            (_, false) => return Err(WhyNot::OnlyMain),
        }
        let changed = match deed {
            Deed::Open {
                thread,
                turn: new,
                title,
                provider,
                reason,
                request,
                work_class,
            } => {
                if bot.mode() == Mode::Observe && !turn.is_asked_by_owner() {
                    return Err(WhyNot::OnlyObserves);
                }
                self.offered(provider)?;
                if reach.active + self.woken >= ACTIVE_THREADS_MAX {
                    return Err(WhyNot::TooManyThreads);
                }
                self.affordable(self.root.opened < OPENED_PER_ROOT)?;
                let origin = Origin::Bot {
                    opened_in: own.id().clone(),
                };
                let (id, bot) = (thread.clone(), bot.id().clone());
                let mut thread = Thread::new(id, bot, origin, title.clone(), None, self.now);
                thread.retarget(provider.clone(), reason.clone());
                thread.replaces = reach.replaces.cloned();
                let child_class = inherit_work_class(turn.work_class, *work_class);
                let new =
                    self.new_turn(new, request, turn.authority, Lane::Background, child_class);
                self.give(&mut thread, new)?;
                self.root.opened += 1;
                thread
            }
            Deed::Message {
                thread,
                turn: new,
                text,
                work_class,
            } => {
                let mut target = self.target(thread)?;
                self.affordable(self.root.messages < MESSAGES_PER_ROOT)?;
                // These are words of the Bot, whoever asked for them.
                let authority = turn.authority.min(Authority::Bot);
                let child_class = inherit_work_class(turn.work_class, *work_class);
                let new = self.new_turn(new, text, authority, Lane::Background, child_class);
                self.give(&mut target, new)?;
                self.root.messages += 1;
                target
            }
            Deed::Forward {
                thread,
                turn: new,
                message,
                note,
                work_class,
            } => {
                self.forwards += 1;
                if self.forwards > FORWARDS_PER_TURN {
                    return Err(WhyNot::LimitReached);
                }
                let quote = turn.quote(message).ok_or(WhyNot::NoMessage)?;
                let mut target = self.target(thread)?;
                // Saying it twice in one result is a slip and not a second request.
                let said = |turn: &Turn| {
                    turn.thread == *thread
                        && matches!(&turn.source, Source::Forward { quote: it, .. } if *it == quote)
                };
                if self.turns.iter().any(said) {
                    return Ok(());
                }
                self.affordable(true)?;
                let note = note.clone();
                let new = New {
                    id: new.clone(),
                    root: self.root.id().clone(),
                    lane: Lane::Background,
                    authority: quote.authority,
                    audience: self.root.audience(),
                    work_class: inherit_work_class(turn.work_class, *work_class),
                    source: Source::Forward { quote, note },
                    joins_until: None,
                };
                self.give(&mut target, new)?;
                target
            }
            Deed::React {
                turn: of,
                message,
                emoji,
            } => {
                self.reacted += 1;
                if self.reacted > REACTIONS_PER_TURN {
                    return Err(WhyNot::LimitReached);
                }
                return self.react(own.id(), of, message, emoji);
            }
            Deed::Continue { turn: new, request } => {
                // One turn has one next step.
                if self.turns.iter().any(|turn| turn.thread == *own.id()) {
                    return Err(WhyNot::LimitReached);
                }
                let here = self.root.continued.get(own.id()).copied().unwrap_or(0);
                let all: usize = self.root.continued.values().sum();
                self.affordable(here < CONTINUED_PER_THREAD && all < CONTINUED_PER_ROOT)?;
                let new = self.new_turn(
                    new,
                    request,
                    turn.authority,
                    Lane::Foreground,
                    turn.work_class,
                );
                self.give(own, new)?;
                self.root.continued.insert(own.id().clone(), here + 1);
                // The caller has this thread and writes it.
                return Ok(());
            }
            Deed::Rename { thread, title } => {
                let mut target = self.target(thread)?;
                target.title = title.clone();
                target
            }
            Deed::Retarget {
                thread,
                provider,
                reason,
            } => {
                let mut target = self.target(thread)?;
                self.offered(provider)?;
                target.retarget(provider.clone(), reason.clone());
                target
            }
            Deed::Plan {
                thread,
                schedule,
                prompt,
            } => self.plan(thread, schedule, prompt)?,
            Deed::EditRoutine { thread, edit } => return self.edit_routine(thread, edit),
        };
        self.changed.retain(|thread| thread.id() != changed.id());
        self.changed.push(changed);
        Ok(())
    }

    fn react(
        &mut self,
        own: &ThreadId,
        of: &TurnId,
        message: &str,
        emoji: &str,
    ) -> Result<(), WhyNot> {
        let heard = self.asking.reach.reacted;
        let heard = heard.iter().find(|heard| heard.turn.id == *of);
        let heard = heard
            .filter(|heard| heard.turn.thread == *own && heard.turn.quote(message).is_some())
            .ok_or(WhyNot::NoMessage)?;
        let done = self.reactions.iter().find(|row| row.turn == *of);
        let stored = heard.reactions.as_ref().filter(|row| row.turn == *of);
        let mut row = done.or(stored).cloned().unwrap_or(Reactions {
            turn: of.clone(),
            to: BTreeMap::new(),
        });
        let given = row.to.entry(message.to_owned()).or_default();
        if given.iter().any(|it| it == emoji) {
            return Ok(());
        }
        if given.len() >= REACTIONS_PER_MESSAGE {
            return Err(WhyNot::LimitReached);
        }
        given.push(emoji.to_owned());
        self.reactions.retain(|row| row.turn != *of);
        self.reactions.push(row);
        Ok(())
    }

    fn offered(&self, provider: &String) -> Result<(), WhyNot> {
        if self.asking.reach.providers.contains(provider) {
            Ok(())
        } else {
            Err(WhyNot::NoProvider)
        }
    }

    pub(super) fn affordable(&self, below_limit: bool) -> Result<(), WhyNot> {
        if !below_limit {
            Err(WhyNot::LimitReached)
        } else if self.root.exhausted(self.asking.reach.limits, self.now) {
            Err(WhyNot::BudgetExhausted)
        } else {
            Ok(())
        }
    }

    /// Another open thread of the Bot.
    fn target(&self, id: &ThreadId) -> Result<Thread, WhyNot> {
        let mut all = self.changed.iter().chain(self.asking.reach.threads);
        let thread = all
            .find(|thread| thread.id() == id)
            .filter(|thread| thread.bot() == self.asking.bot.id())
            .ok_or(WhyNot::NoThread)?;
        if thread.is_main() {
            Err(WhyNot::MainThread)
        } else if !thread.is_open() {
            Err(WhyNot::ThreadClosed)
        } else {
            Ok(thread.clone())
        }
    }

    fn new_turn(
        &self,
        id: &TurnId,
        request: &str,
        authority: Authority,
        lane: Lane,
        work_class: WorkClass,
    ) -> New {
        let by = self.asking.turn;
        New {
            id: id.clone(),
            root: self.root.id().clone(),
            lane,
            authority,
            audience: self.root.audience(),
            work_class,
            source: Source::Bot {
                thread: by.thread.clone(),
                turn: by.id.clone(),
                request: request.to_owned(),
            },
            joins_until: None,
        }
    }

    fn give(&mut self, to: &mut Thread, new: New) -> Result<(), WhyNot> {
        // The thread is open, so only its queue can refuse.
        let idle = !to.is_active();
        let turn = to.add(new, self.now).map_err(|_| WhyNot::QueueFull)?;
        self.woken += usize::from(idle);
        self.turns.push(turn);
        Ok(())
    }
}
