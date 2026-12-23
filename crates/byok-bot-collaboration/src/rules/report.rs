//! How the main thread hears about the work of the other threads.
//!
//! A thread that ends work which the main thread handed out leaves a note in the root that paid for
//! it. After a short time one turn of the main thread takes all notes of the root, so several threads
//! that finish together cost one run. Notes of different roots stay apart: each root pays for its
//! own turn.

use super::thread::New;
use super::{
    Ask, Authority, Bot, Decision, Ending, Lane, Limits, Refusal, Reply, Root, Row, Source, Thread,
    Turn, commit,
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
}

impl Reports {
    /// When the main thread gets a turn.
    pub fn due_at(&self) -> u64 {
        self.since.saturating_add(REPORT_MS)
    }
}

impl Thread {
    /// Whether the turn that just ended leaves something for the main thread. The thread reports for
    /// a root when it has nothing more to do for it, or when that work waits for the owner. What it
    /// does for other roots does not matter.
    pub(super) fn has_news(&self, root: &TurnId) -> bool {
        let Some(last) = self.last().filter(|_| !self.is_main()) else {
            return false;
        };
        if !self.is_open() {
            return !last.memory_changed.is_empty();
        }
        let asks = || self.asks().iter().filter(|ask| ask.root() == root);
        let queue = || self.queue().iter().filter(|queued| queued.root == *root);
        let needs_owner =
            asks().any(Ask::is_pending) || queue().any(|queued| queued.block.is_some());
        let goes_on = asks().next().is_some() || queue().next().is_some();
        let result = matches!(
            last.ending,
            Ending::Succeeded { .. } | Ending::Failed { .. }
        );
        !last.memory_changed.is_empty() || needs_owner || (result && !goes_on)
    }
}

impl Root {
    pub(super) fn note(&mut self, bot: &Bot, turn: &Turn, now: u64) {
        // What came before a stop of the Bot does not go on by itself.
        self.reports
            .take_if(|reports| bot.has_stopped_since(reports.since));
        let reports = self.reports.get_or_insert_with(|| Reports {
            bot: bot.id().clone(),
            turns: Vec::new(),
            authority: turn.authority,
            since: now,
        });
        reports.turns.push(turn.id.clone());
        reports.authority = reports.authority.min(turn.authority);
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
    if now < reports.due_at() {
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
    let waits = |id: &&TurnId| {
        let mut queue = main.queue().iter();
        queue.any(|queued| queued.turn == **id && !bot.has_stopped_since(queued.since))
    };
    if let Some(id) = root.told_in.as_ref().filter(waits) {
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
