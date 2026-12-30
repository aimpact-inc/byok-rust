//! Which row of the store holds what, and what one command reads and writes.

use super::Error;
use crate::outbox::{ATTEMPT_ACTIVE, OWNER_OPEN, OWNER_SEQ, THREAD_ACTIVE};
use crate::rules::{
    ACTIVE_THREADS_MAX, About, ActionOutcome, ActionReport, Ask, Block, Bot, Card, CardEnd,
    CardEnding, Effect, Lane, Later, Live, OutboxItem, Plan, Question, QuestionEnd, Reactions,
    Receipt, Root, Row, Rule, Scope, Slots, SlotsOf, Status, Step, Subject, Thread, Turn, TurnEnd,
    WhyNot, WorkingStateRow,
};
use crate::{BotId, PersonId, ThreadId, TurnId};
use byok_host::runs::{Added, UnknownBlob};
use byok_kernel::run::Submission;
use byok_kernel::{AgentId, InstallationId, RunId, TenantId};
use byok_store::StoreError;
use byok_store::blob_rows::{self, Namer, names};
use byok_store::blobs::BlobId;
use byok_store::runs::{Place, RowChange, RowCheck, RunStore};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

pub(crate) trait Record: Serialize + DeserializeOwned {
    const AREA: &'static str;

    fn key(&self) -> String;

    fn places(&self) -> Vec<Place> {
        Vec::new()
    }

    fn wake(&self) -> Option<u64> {
        None
    }
}

/// The turn that a run works for. It is written with the run and never changes.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Work {
    pub run: RunId,
    pub thread: ThreadId,
    pub turn: TurnId,
    /// Who has to answer what the Bot asks with the result.
    pub owner: PersonId,
}

impl Work {
    pub(super) fn name(run: &RunId) -> Name {
        Name {
            area: Self::AREA,
            key: run.to_string(),
        }
    }
}

pub(super) struct Name {
    area: &'static str,
    pub key: String,
}

impl Name {
    pub fn is(&self, row: &RowChange) -> bool {
        row.area == self.area && row.key == self.key
    }
}

/// An effect until somebody carried it out, and after.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Outgoing {
    pub key: String,
    pub effect: Effect,
    pub waits_since: Option<u64>,
}

/// Which threads to look for. Each of these is an index: finding one thread costs the same,
/// however many there are.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Find<'a> {
    /// The main thread of a Bot, if its next turn can start.
    ReadyMain(&'a BotId),
    /// Other threads of a Bot whose next turn is in this lane and can start. The one that waits
    /// longest is first.
    Ready(&'a BotId, Lane),
    /// Threads of a Bot whose next turn is blocked, for example after its settings changed.
    Blocked(&'a BotId),
    /// The same for the turns that one root pays for, see [`Effect::RetryBlocked`].
    BlockedBy(&'a TurnId),
    /// Threads of a Bot with a turn that waits or runs, see [`Effect::WithdrawWork`].
    WithWork(&'a BotId),
    /// Threads of a Bot that count for [`ACTIVE_THREADS_MAX`].
    Active(&'a BotId),
    /// Open threads of a Bot beside the main one. The one that changed last is first, and its
    /// number says when: [`NEWEST_FIRST`] minus the time.
    Open(&'a BotId),
    /// Threads of a Bot beside the main one, also closed ones. The one that moved last is first,
    /// and its number says when: [`NEWEST_FIRST`] minus [`Thread::moved_at`].
    All(&'a BotId),
    /// Threads of a Bot that show [`Status::NeedsYou`], in the same order.
    NeedsYou(&'a BotId),
    /// Threads of a Bot with a result that the owner has not seen, in the same order. The main
    /// thread is never here.
    Unseen(&'a BotId),
    /// Results that the owner is asked about, by the time from which he is asked.
    Review,
    /// Threads with an approved action that has not started, by the time of the approval.
    Approved,
    /// Threads with an action that somebody carries out, by its deadline. A process that starts
    /// again finds the claims of the process that it replaces here.
    Acting,
}

/// A store keeps times as signed numbers.
pub const NEWEST_FIRST: u64 = i64::MAX as u64;

impl Find<'_> {
    pub(crate) fn index(&self) -> (&'static str, &str) {
        match self {
            Self::ReadyMain(bot) => ("ready.main", bot.as_str()),
            Self::Ready(bot, Lane::Foreground) => ("ready.foreground", bot.as_str()),
            Self::Ready(bot, Lane::Background) => ("ready.background", bot.as_str()),
            Self::Blocked(bot) => ("blocked", bot.as_str()),
            Self::BlockedBy(root) => ("blocked_by", root.as_str()),
            Self::WithWork(bot) => ("with_work", bot.as_str()),
            Self::Active(bot) => ("active", bot.as_str()),
            Self::Open(bot) => ("open", bot.as_str()),
            Self::All(bot) => ("all", bot.as_str()),
            Self::NeedsYou(bot) => ("needs_you", bot.as_str()),
            Self::Unseen(bot) => ("unseen", bot.as_str()),
            Self::Review => ("review", ""),
            Self::Approved => ("approved", ""),
            Self::Acting => ("acting", ""),
        }
    }

    fn at(&self, at: u64) -> Place {
        let (index, group) = self.index();
        Place {
            index: index.into(),
            group: group.into(),
            at,
        }
    }
}

impl Record for Bot {
    const AREA: &'static str = "bot";

    fn key(&self) -> String {
        self.id().to_string()
    }
}

impl Record for Thread {
    const AREA: &'static str = "bot.thread";

    fn key(&self) -> String {
        self.id().to_string()
    }

    fn places(&self) -> Vec<Place> {
        let bot = self.bot();
        let mut places = Vec::new();
        if self.running().is_some() || !self.queue().is_empty() {
            places.push(Find::WithWork(bot).at(self.created_at()));
        }
        if let Some(next) = self.next() {
            match &next.block {
                None if self.is_main() => places.push(Find::ReadyMain(bot).at(next.since)),
                None => places.push(Find::Ready(bot, next.lane).at(next.since)),
                Some(Block::BudgetExhausted | Block::NoOffer { .. }) => {
                    places.push(Find::Blocked(bot).at(next.since));
                    places.push(Find::BlockedBy(&next.root).at(next.since));
                }
            }
        }
        if self.is_open() && !self.is_main() {
            let changed = self.last().map_or(self.created_at(), |last| last.at);
            places.push(Find::Open(bot).at(NEWEST_FIRST.saturating_sub(changed)));
        }
        if self.is_active() {
            places.push(Find::Active(bot).at(self.created_at()));
        }
        let moved = NEWEST_FIRST.saturating_sub(self.moved_at());
        if !self.is_main() {
            places.push(Find::All(bot).at(moved));
        }
        match self.status(&Live::default()) {
            Status::NeedsYou(_) => places.push(Find::NeedsYou(bot).at(moved)),
            Status::ReadyForReview { .. } => places.push(Find::Unseen(bot).at(moved)),
            Status::Resolved { .. }
            | Status::Working { .. }
            | Status::Acting { .. }
            | Status::Waiting { .. }
            | Status::Idle(_) => {}
        }
        let review = self.review(&Live::default());
        if let Some(due) = review.and_then(|review| review.due) {
            places.push(Find::Review.at(due));
        }
        let steps = || {
            self.asks().iter().filter_map(|ask| match ask {
                Ask::Card { step, .. } => Some(step),
                Ask::Question { .. } => None,
            })
        };
        let approved = steps().filter_map(|step| match step {
            Step::Approved { approval } => Some(approval.at),
            Step::Pending { .. } | Step::Acting { .. } => None,
        });
        places.extend(approved.min().map(|at| Find::Approved.at(at)));
        let acting = steps().filter_map(|step| match step {
            Step::Acting { until, .. } => Some(*until),
            Step::Pending { .. } | Step::Approved { .. } => None,
        });
        places.extend(acting.min().map(|at| Find::Acting.at(at)));
        places
    }

    fn wake(&self) -> Option<u64> {
        times(self).min()
    }
}

/// When something may have to happen to a thread although nobody asks for it.
pub(super) fn times(thread: &Thread) -> impl Iterator<Item = u64> {
    deadlines(thread).chain(ready(thread))
}

/// Since when the next turn can start.
pub(super) fn ready(thread: &Thread) -> Option<u64> {
    let next = thread.next().filter(|next| next.block.is_none());
    next.map(|next| next.since)
}

/// The same without the start of the next turn.
pub(super) fn deadlines(thread: &Thread) -> impl Iterator<Item = u64> {
    let approved = thread.asks().iter().filter_map(|ask| match ask {
        Ask::Card {
            step: Step::Approved { approval },
            ..
        } => Some(approval.at),
        Ask::Card { .. } | Ask::Question { .. } => None,
    });
    let times = [
        thread.may_close_at(),
        thread.card_due_at(),
        thread.question_due_at(),
    ];
    times.into_iter().flatten().chain(approved)
}

/// Threads that wait for a slot, by what they wait for. It stands beside [`Record::places`] until
/// the thread changes.
pub(super) const WAITS: &str = "waits";
/// Device waiters that may use the reserved slots, in the same order as WAITS.
pub(super) const WAITS_MAIN: &str = "waits.main";
const PAUSE_MS: u64 = 60 * 1000;

/// Something came free that threads can wait for.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Freeing {
    /// See [`WAITS`].
    pub key: String,
    pub freed_at: Option<u64>,
    /// The blocked turns of this Bot can start now too.
    pub unblocks: Option<BotId>,
}

impl Record for Freeing {
    const AREA: &'static str = "bot.freed";

    fn key(&self) -> String {
        self.key.clone()
    }

    fn wake(&self) -> Option<u64> {
        self.freed_at
    }
}

pub(super) fn room_of(slots: &SlotsOf) -> String {
    slots_key(slots)
}

/// Whether whoever finds no slot on a device waits in this room.
pub(super) fn is_of_device(room: &str) -> bool {
    room.starts_with("device/")
}

/// The home that this run writes in.
pub(super) fn room_of_home(run: &Submission) -> String {
    format!("home/{}/{}", run.installation, run.agent)
}

/// Until the device has the introduction of the Bot.
pub(super) fn room_of_introduction(device: &InstallationId, agent: &AgentId) -> String {
    format!("introduction/{device}/{agent}")
}

/// The index of the cards and the questions of a turn.
pub(crate) const TURN: &str = "turn";

fn of_turn(about: &About) -> Vec<Place> {
    vec![Place {
        index: TURN.into(),
        group: about.turn.to_string(),
        at: 0,
    }]
}

impl Record for Card {
    const AREA: &'static str = "bot.card";

    fn key(&self) -> String {
        self.id.to_string()
    }

    fn places(&self) -> Vec<Place> {
        of_turn(&self.about)
    }
}

impl CardEnd {
    /// The index of the actions of a Bot of which nobody knows how they ended, the newest first.
    pub(crate) const UNCLEAR: &'static str = "unclear";

    fn is_unclear(&self) -> bool {
        let unknown = |outcome: &ActionOutcome| {
            matches!(
                outcome,
                // That nobody can find it out any more makes nothing clear.
                ActionOutcome::Unknown {
                    later: Later::Open
                        | Later::Learned {
                            report: ActionReport::NotFoundOut,
                            ..
                        },
                    ..
                }
            )
        };
        matches!(&self.ending, CardEnding::Approved { outcome, .. } if unknown(outcome))
    }
}

impl Record for CardEnd {
    const AREA: &'static str = "bot.card_end";

    fn key(&self) -> String {
        self.card.to_string()
    }
}

impl Record for Question {
    const AREA: &'static str = "bot.question";

    fn key(&self) -> String {
        self.id.to_string()
    }

    fn places(&self) -> Vec<Place> {
        of_turn(&self.about)
    }
}

impl Record for QuestionEnd {
    const AREA: &'static str = "bot.question_end";

    fn key(&self) -> String {
        self.question.to_string()
    }
}

impl Record for Reactions {
    const AREA: &'static str = "bot.reactions";

    fn key(&self) -> String {
        self.turn.to_string()
    }
}

impl Rule {
    /// The index of what a person allows now, the newest first.
    pub(crate) const OWNER: &'static str = "owner";
}

impl Record for Rule {
    const AREA: &'static str = "bot.rule";

    fn places(&self) -> Vec<Place> {
        let place = Place {
            index: Self::OWNER.into(),
            group: self.owner().to_string(),
            at: NEWEST_FIRST.saturating_sub(self.changed_at()),
        };
        self.is_allowed().then_some(place).into_iter().collect()
    }

    fn key(&self) -> String {
        rule_key(
            self.owner(),
            self.scope(),
            self.action(),
            self.target().connection(),
        )
    }
}

/// The parts can hold any character, so each is quoted.
pub(super) fn rule_key(
    owner: &PersonId,
    scope: &Scope,
    action: &str,
    connection: Option<&str>,
) -> String {
    let scope = match scope {
        Scope::Bot(bot) => format!("{:?}", bot.as_str()),
        Scope::All => "*".into(),
    };
    let connection = connection.map_or("-".into(), |id| format!("{id:?}"));
    format!("{:?}/{scope}/{action:?}/{connection}", owner.as_str())
}

impl Turn {
    /// The index of the turns of a thread, by [`Turn::ordinal`].
    pub(crate) const THREAD: &'static str = "thread";
}

impl Record for Turn {
    const AREA: &'static str = "bot.turn";

    fn key(&self) -> String {
        self.id.to_string()
    }

    fn places(&self) -> Vec<Place> {
        vec![Place {
            index: Self::THREAD.into(),
            group: self.thread.to_string(),
            at: self.ordinal,
        }]
    }
}

impl TurnEnd {
    /// The index of the turns of a Bot that only observes and wanted to do something, the newest
    /// first.
    pub(crate) const OBSERVED: &'static str = "observed";

    fn has_observed(&self) -> bool {
        let mut refused = self.refused.iter();
        refused.any(|refused| refused.why == WhyNot::OnlyObserves)
    }
}

impl Record for TurnEnd {
    const AREA: &'static str = "bot.turn_end";

    fn key(&self) -> String {
        self.turn.to_string()
    }
}

impl Record for Root {
    const AREA: &'static str = "bot.root";

    fn key(&self) -> String {
        self.id().to_string()
    }

    fn wake(&self) -> Option<u64> {
        self.reports().map(|reports| reports.due_at)
    }
}

impl Record for Slots {
    const AREA: &'static str = "bot.slots";

    fn key(&self) -> String {
        slots_key(self.of())
    }
}

impl Record for Receipt {
    const AREA: &'static str = "bot.receipt";

    fn key(&self) -> String {
        self.key.clone()
    }

    fn wake(&self) -> Option<u64> {
        self.answer.as_ref().map(|answer| answer.look_at)
    }
}

impl Record for Work {
    const AREA: &'static str = "bot.run";

    fn key(&self) -> String {
        self.run.to_string()
    }
}

impl Record for Outgoing {
    const AREA: &'static str = "bot.effect";

    fn key(&self) -> String {
        self.key.clone()
    }

    fn wake(&self) -> Option<u64> {
        self.waits_since
    }
}

impl Record for OutboxItem {
    const AREA: &'static str = "bot.outbox_item";

    fn key(&self) -> String {
        self.subject.key()
    }

    fn places(&self) -> Vec<Place> {
        let mut places = vec![Place {
            index: OWNER_SEQ.into(),
            group: self.owner.to_string(),
            at: self.change_seq,
        }];
        if self.state.is_open() {
            places.push(Place {
                index: OWNER_OPEN.into(),
                group: self.owner.to_string(),
                at: self.created_at,
            });
        }
        if !self.state.is_terminal() {
            places.push(Place {
                index: THREAD_ACTIVE.into(),
                group: self.thread.to_string(),
                at: self.created_at,
            });
            if let Subject::ToolApproval { attempt, .. } = &self.subject {
                places.push(Place {
                    index: ATTEMPT_ACTIVE.into(),
                    group: attempt.to_string(),
                    at: self.created_at,
                });
            }
        }
        places
    }

    fn wake(&self) -> Option<u64> {
        self.state.wake_at()
    }
}

impl Record for WorkingStateRow {
    const AREA: &'static str = "bot.working_state";

    fn key(&self) -> String {
        self.thread.to_string()
    }
}

fn slots_key(of: &SlotsOf) -> String {
    match of {
        SlotsOf::Bot(bot) => format!("bot/{bot}"),
        SlotsOf::Device(device) => format!("device/{device}"),
    }
}

pub(crate) fn decode<T: Record>(body: &str) -> Result<T, StoreError> {
    serde_json::from_str(body).map_err(|error| StoreError::Backend(error.into()))
}

/// A row and its revision.
pub(crate) async fn load<T: Record>(
    store: &dyn RunStore,
    tenant: &TenantId,
    key: &str,
) -> Result<(Option<T>, Option<u64>), StoreError> {
    match store.load_row(tenant, T::AREA, key).await? {
        Some(row) => Ok((Some(decode(&row.value)?), Some(row.revision))),
        None => Ok((None, None)),
    }
}

pub(crate) fn change<T: Record>(value: &T, expected: Option<u64>) -> Result<RowChange, StoreError> {
    Ok(RowChange {
        area: T::AREA.into(),
        key: value.key(),
        expected,
        body: serde_json::to_string(value).map_err(|error| StoreError::Backend(error.into()))?,
        places: value.places(),
        wake: value.wake(),
    })
}

/// A run that a decision starts.
pub(super) struct Begin {
    pub run: RunId,
    pub turn: TurnId,
    pub session: Plan,
}

/// The rows of one command, from the first read to the commit. Every row that it read must still
/// be the same then, written or not, so a command acts as if nothing else ran at the same time.
/// A row that was missing is not checked. The command creates it, or it takes effect before whoever
/// creates it at the same time: a turn that found no rule asks the owner, and one that found no
/// [`Slots`] starts nothing.
pub(super) struct Rows<'a> {
    store: &'a dyn RunStore,
    tenant: &'a TenantId,
    seen: BTreeMap<(&'static str, String), Option<u64>>,
    /// Names of new rows that exist already.
    taken: BTreeSet<(&'static str, String)>,
    written: Vec<RowChange>,
    /// Rows of a caller that must be unchanged too.
    basis: Vec<RowCheck>,
    beside: Vec<RowChange>,
    /// What the messages of the written turns name.
    images: BTreeSet<(TurnId, String)>,
}

impl<'a> Rows<'a> {
    pub fn new(store: &'a dyn RunStore, tenant: &'a TenantId) -> Self {
        Self {
            store,
            tenant,
            seen: BTreeMap::new(),
            taken: BTreeSet::new(),
            written: Vec::new(),
            basis: Vec::new(),
            beside: Vec::new(),
            images: BTreeSet::new(),
        }
    }

    pub fn depend_on(&mut self, basis: &[RowCheck]) {
        self.basis.extend_from_slice(basis);
    }

    /// Rows that no rule decides. They stand behind the decided ones, see [`Self::decided`].
    pub fn add(&mut self, rows: Vec<RowChange>) {
        self.beside.extend(rows);
    }

    pub async fn read<T: Record>(&mut self, key: &str) -> Result<Option<T>, StoreError> {
        let row = self.store.load_row(self.tenant, T::AREA, key).await?;
        let revision = row.as_ref().map(|row| row.revision);
        // When a row changed between two reads of it, the commit fails, as it must.
        self.seen
            .entry((T::AREA, key.to_owned()))
            .or_insert(revision);
        row.map(|row| decode(&row.value)).transpose()
    }

    pub async fn need<T: Record>(&mut self, key: &str) -> Result<T, Error> {
        self.read(key).await?.ok_or(Error::NotFound)
    }

    /// The row as this command left it.
    pub async fn slots(&mut self, of: SlotsOf) -> Result<Slots, StoreError> {
        let key = slots_key(&of);
        let is = |row: &&RowChange| row.area == Slots::AREA && row.key == key;
        if let Some(written) = self.written.iter().find(is) {
            return decode(&written.body);
        }
        let found = self.read(&key).await?;
        Ok(found.unwrap_or_else(|| Slots::new(of)))
    }

    /// The slots of the workers of a Bot. The main thread is none of them, so its commands do not
    /// depend on that row.
    pub async fn workers(&mut self, thread: &Thread) -> Result<Slots, StoreError> {
        let of = SlotsOf::Bot(thread.bot().clone());
        if thread.is_main() {
            return Ok(Slots::new(of));
        }
        self.slots(of).await
    }

    /// Threads of a Bot that are active, up to the most that a Bot can have. Nothing checks at the
    /// commit that no other became active: only a turn of the main thread reads this, one at a
    /// time, and what the owner starts meanwhile counts as started after it.
    pub async fn count_active(&self, bot: &BotId) -> Result<usize, StoreError> {
        let what = Find::Active(bot);
        let (index, group) = what.index();
        let limit = ACTIVE_THREADS_MAX as u32;
        let area = Thread::AREA;
        let found = self
            .store
            .places(self.tenant, area, index, group, None, limit);
        Ok(found.await?.len())
    }

    /// The command may create this row, so another one must not have the name.
    pub async fn new_row<T: Record>(&mut self, key: &str) -> Result<(), StoreError> {
        if self.read::<T>(key).await?.is_some() {
            self.taken.insert((T::AREA, key.to_owned()));
        }
        Ok(())
    }

    pub fn put<T: Record>(&mut self, value: &T) -> Result<(), Error> {
        let name = (T::AREA, value.key());
        let again = |row: &RowChange| row.area == name.0 && row.key == name.1;
        if self.taken.contains(&name) || self.written.iter().any(again) {
            return Err(Error::IdTaken);
        }
        let change = change(value, self.seen.get(&name).copied().flatten())?;
        self.written.push(change);
        Ok(())
    }

    /// Like [`Self::put`], for a row that this command may have written before.
    pub fn replace<T: Record>(&mut self, value: &T) -> Result<(), StoreError> {
        let key = value.key();
        let expected = self.seen.get(&(T::AREA, key.clone())).copied().flatten();
        self.written
            .retain(|row| row.area != T::AREA || row.key != key);
        self.written.push(change(value, expected)?);
        Ok(())
    }

    /// Lets a thread wait for a slot, without a time at which to try again.
    /// It is due again at `until` when nothing comes free. What is due now cannot happen now, or it
    /// would have happened before a start, so it is tried again after a pause.
    pub fn wait(
        &mut self,
        thread: &Thread,
        room: String,
        since: u64,
        until: Option<u64>,
        now: u64,
    ) -> Result<(), StoreError> {
        self.replace(thread)?;
        if let Some(row) = self.written.last_mut() {
            let later = |at| if at <= now { now + PAUSE_MS } else { at };
            row.wake = deadlines(thread).map(later).chain(until).min();
            let place = Place {
                index: WAITS.into(),
                group: room,
                at: since,
            };
            if thread.is_main() && is_of_device(&place.group) {
                row.places.push(Place {
                    index: WAITS_MAIN.into(),
                    ..place.clone()
                });
            }
            row.places.push(place);
        }
        Ok(())
    }

    /// Notes for the threads that wait that there may be a slot now: in one of the rows of
    /// [`Slots`] that this command wrote, or in one of these homes. The cost does not depend on
    /// how many threads wait.
    pub async fn tell_waiting(&mut self, homes: Vec<String>, now: u64) -> Result<(), StoreError> {
        let slots = self.written.iter().filter(|row| row.area == Slots::AREA);
        let rooms: Vec<String> = slots.map(|row| row.key.clone()).chain(homes).collect();
        for key in rooms {
            let area = Thread::AREA;
            let first = self.store.places(self.tenant, area, WAITS, &key, None, 1);
            if !first.await?.is_empty() {
                self.read::<Freeing>(&key).await?;
                let freed_at = Some(now);
                self.replace(&Freeing {
                    key,
                    freed_at,
                    unblocks: None,
                })?;
            }
        }
        Ok(())
    }

    /// Puts the last row in an index of a Bot, the newest first.
    fn list(&mut self, index: &str, bot: Option<&BotId>, at: u64) {
        if let (Some(row), Some(bot)) = (self.written.last_mut(), bot) {
            row.places.push(Place {
                index: index.into(),
                group: bot.to_string(),
                at: NEWEST_FIRST.saturating_sub(at),
            });
        }
    }

    /// Takes a decision about something in `thread`. The runs that it starts are for the caller, all
    /// other effects are rows.
    pub fn decided(
        &mut self,
        thread: Option<&Thread>,
        rows: Vec<Row>,
        effects: Vec<Effect>,
        now: u64,
    ) -> Result<Option<Begin>, Error> {
        // The end of a turn or of a card does not name its Bot, and what is learned about a card later
        // does not change its thread.
        let bot = thread.map(Thread::bot);
        for row in &rows {
            match row {
                Row::Bot(it) => self.put(it)?,
                Row::Thread(it) => self.put(it)?,
                Row::Turn(it) => {
                    self.put(it)?;
                    self.images.extend(it.images());
                }
                Row::TurnEnd(it) => {
                    self.put(it)?;
                    if it.has_observed() {
                        self.list(TurnEnd::OBSERVED, bot, it.at);
                    }
                }
                Row::Root(it) => self.put(it)?,
                Row::Slots(it) => self.put(it)?,
                Row::Receipt(it) => self.put(it)?,
                Row::Question(it) => self.put(it)?,
                Row::QuestionEnd(it) => self.put(it)?,
                Row::Card(it) => self.put(it)?,
                Row::CardEnd(it) => {
                    self.put(it)?;
                    if it.is_unclear() {
                        self.list(CardEnd::UNCLEAR, bot, it.at);
                    }
                }
                Row::Rule(it) => self.put(it)?,
                Row::Reactions(it) => self.put(it)?,
                Row::Routine(it) => self.put(it)?,
                Row::OpenRoutines(it) => self.put(it)?,
                Row::WorkingState(it) => {
                    // Never create a tombstone row when a thread had no WorkingState yet.
                    let key = (WorkingStateRow::AREA, it.key());
                    let exists = self.seen.get(&key).copied().flatten().is_some();
                    if it.state.is_some() || exists {
                        self.put(it)?;
                    }
                }
            }
        }
        // No other decision writes this revision of the row, so the name is unique.
        let cause = self.written.first().map(|row| {
            let revision = row.expected.map_or(1, |before| before + 1);
            (format!("{}/{revision}", row.area), row.key.clone())
        });
        let mut begin = None;
        for (number, effect) in effects.into_iter().enumerate() {
            if let Effect::StartRun { run, turn, session } = effect {
                begin = Some(Begin { run, turn, session });
                continue;
            }
            let Some((revision, row)) = &cause else {
                return Err(StoreError::Backend("an effect without a row".into()).into());
            };
            self.put(&Outgoing {
                key: format!("{revision}/{number}/{row}"),
                effect,
                waits_since: Some(now),
            })?;
        }
        Ok(begin)
    }

    /// What the commit writes, and what must be unchanged. `basis` holds rows of the caller.
    pub async fn finish(self, basis: &[RowCheck]) -> Result<Added, Error> {
        let mut written = self.written;
        written.extend(self.beside);
        let mut checks = self.basis;
        for (turn, image) in self.images {
            let Some(id) = BlobId::parse(&image) else {
                return Err(UnknownBlob(image).into());
            };
            let name = names(id, Namer::Turn(turn.as_str()));
            let named = self.store.load_row(self.tenant, &name.area, &name.key);
            // An earlier commit of this turn named it.
            if named.await?.is_none() {
                let found = blob_rows::find(self.store, self.tenant, id).await?;
                checks.push(found.ok_or(UnknownBlob(image))?.check);
                written.push(name);
            }
        }
        let read = self.seen.into_iter().filter_map(|((area, key), revision)| {
            Some(RowCheck {
                area: area.into(),
                key,
                revision: revision?,
            })
        });
        checks.extend_from_slice(basis);
        checks.extend(read);
        let is = |check: &RowCheck, row: &RowChange| check.area == row.area && check.key == row.key;
        checks.retain(|check| !written.iter().any(|row| is(check, row)));
        Ok(Added {
            checks,
            rows: written,
            work: Vec::new(),
        })
    }
}
