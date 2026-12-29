//! How the main thread hears about the work of the other threads.
//!
//! A thread keeps the results of work which the main thread handed out until it has nothing more to
//! do for the same root. Then it leaves a note in that root. After a short time one turn of the
//! main thread takes all notes of the root, so several threads that finish together cost one run.
//! Notes of different roots stay apart: each root pays for its own turn.

use super::thread::New;
use super::{
    Ask, Authority, Bot, Decision, Lane, Limits, Refusal, Reply, Root, Row, Source, Thread, Turn,
    commit,
};
use crate::{BotId, TurnId};
use serde::{Deserialize, Serialize};

/// From the first note until the main thread gets a turn.
pub const REPORT_MS: u64 = 3_000;

/// Turns of other threads that the main thread has not heard of.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Reports {
    pub bot: BotId,
    /// In the order in which they ended.
    pub turns: Vec<TurnId>,
    /// The lowest of the turns.
    pub authority: Authority,
    /// When the first of them ended.
    pub since: u64,
    /// When the main thread gets a turn.
    pub due_at: u64,
}

/// A result that waits in its thread while the thread goes on with work for the same root.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Untold {
    pub root: TurnId,
    pub turn: TurnId,
    pub authority: Authority,
    pub at: u64,
}

impl Thread {
    /// The turn that just ended left something for the main thread.
    pub(super) fn keep_for_main(&mut self, turn: &Turn, now: u64) {
        self.untold.push(Untold {
            root: turn.root.clone(),
            turn: turn.id.clone(),
            authority: turn.authority,
            at: now,
        });
    }

    /// The main thread does not hear of results from before a stop of the Bot.
    pub(super) fn forget_stopped(&mut self, bot: &Bot) {
        self.untold.retain(|it| !bot.has_stopped_since(it.at));
    }

    /// Moves the results of this root to its row, unless the thread still works for it. Work that
    /// waits for the owner is news too. `None` when there are none.
    pub(super) fn tell(&mut self, root: &Root, bot: Option<&Bot>, now: u64) -> Option<Root> {
        if self.works_for(root.id()) {
            return None;
        }
        let of_root = self.untold.extract_if(.., |it| it.root == *root.id());
        let told: Vec<Untold> = of_root
            .filter(|it| bot.is_none_or(|bot| !bot.has_stopped_since(it.at)))
            .collect();
        (!told.is_empty()).then(|| root.with_news(&self.bot, told, bot, now))
    }

    /// Whether the thread goes on for this root without the owner.
    pub(super) fn works_for(&self, root: &TurnId) -> bool {
        let asks = || self.asks().iter().filter(|ask| ask.root() == root);
        let queue = || self.queue().iter().filter(|queued| queued.root == *root);
        let needs_owner =
            asks().any(Ask::is_pending) || queue().any(|queued| queued.block.is_some());
        let running = self.running().is_some_and(|running| running.root == *root);
        let goes_on = running || asks().next().is_some() || queue().next().is_some();
        self.is_open() && goes_on && !needs_owner
    }
}

/// The rows of the roots for which the thread has nothing more to do now. `roots` holds at least
/// those of [`Thread::untold_roots`] whose work the command can end.
pub(super) fn tell(thread: &mut Thread, roots: &[Root], now: u64) -> Result<Vec<Row>, Refusal> {
    let mut rows = Vec::new();
    let ids = thread.untold_roots().into_iter().cloned();
    let ids: Vec<TurnId> = ids.filter(|id| !thread.works_for(id)).collect();
    for id in ids {
        let root = roots.iter().find(|root| *root.id() == id);
        let told = thread.tell(root.ok_or(Refusal::WrongRow)?, None, now);
        rows.extend(told.map(Row::Root));
    }
    Ok(rows)
}

impl Root {
    fn with_news(&self, of: &BotId, told: Vec<Untold>, bot: Option<&Bot>, now: u64) -> Self {
        let mut next = self.clone();
        // What came before a stop of the Bot does not go on by itself.
        next.reports
            .take_if(|reports| bot.is_some_and(|bot| bot.has_stopped_since(reports.since)));
        let reports = next.reports.get_or_insert_with(|| Reports {
            bot: of.clone(),
            turns: Vec::new(),
            authority: Authority::Owner,
            since: now,
            due_at: now.saturating_add(REPORT_MS),
        });
        for it in told {
            reports.turns.push(it.turn);
            reports.authority = reports.authority.min(it.authority);
            reports.since = reports.since.min(it.at);
        }
        next
    }

    /// The turn [`Self::told_in`] of the main thread, if it can still take news.
    pub fn takes_news(&self, bot: &Bot, main: &Thread) -> Option<&TurnId> {
        self.told_in.as_ref().filter(|id| {
            let mut queue = main.queue().iter();
            queue.any(|queued| queued.turn == **id && !bot.has_stopped_since(queued.since))
        })
    }
}

/// See [`super::Command::Report`].
pub(super) fn report(
    bot: &Bot,
    main: &Thread,
    root: &Root,
    waiting: Option<&Turn>,
    new: TurnId,
    limits: &Limits,
    now: u64,
) -> Result<Decision, Refusal> {
    main.belongs_to(bot.id())?;
    let reports = root.reports().ok_or(Refusal::NotDue)?;
    if !main.is_main() || reports.bot != *bot.id() {
        return Err(Refusal::WrongRow);
    }
    if now < reports.due_at {
        return Err(Refusal::NotDue);
    }
    let mut root = root.clone();
    root.reports = None;
    // The threads still show what they did.
    if bot.has_stopped_since(reports.since) {
        return Ok(commit(vec![Row::Root(root)], Reply::Done));
    }
    if root.exhausted(limits, now) {
        return Err(Refusal::BudgetExhausted);
    }
    if let Some(id) = root.takes_news(bot, main) {
        let mut turn = waiting.ok_or(Refusal::WrongRow)?.clone();
        turn.is(id)?;
        let Source::Reports { of } = &mut turn.source else {
            return Err(Refusal::WrongRow);
        };
        of.extend(reports.turns.iter().cloned());
        turn.authority = turn.authority.min(reports.authority);
        let reply = Reply::Turn(turn.id.clone());
        return Ok(commit(vec![Row::Turn(turn), Row::Root(root)], reply));
    }
    let mut main = main.clone();
    let new = New {
        id: new.clone(),
        root: root.id().clone(),
        lane: Lane::Foreground,
        authority: reports.authority,
        audience: root.audience(),
        work_class: root.work_class(),
        source: Source::Reports {
            of: reports.turns.clone(),
        },
        joins_until: None,
    };
    let turn = main.add(new, now)?;
    root.told_in = Some(turn.id.clone());
    let reply = Reply::Turn(turn.id.clone());
    let rows = vec![Row::Thread(main), Row::Turn(turn), Row::Root(root)];
    Ok(commit(rows, reply))
}
