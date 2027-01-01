//! Bot collaboration in a store, one row for each Bot, thread and turn.
//!
//! [`Bots`] loads the rows that a command of [`rules`](crate::rules) reads, and commits the
//! decision once: its rows, its effects, the receipt of the request, and the run that starts or
//! ends. After a lost race it reads and decides again. Every method may be repeated after a lost
//! answer. The number of rows that it reads and writes does not depend on the history.
//!
//! Every step of a run goes through [`Bots::step`], also a run that no thread asked for: only there
//! a turn ends together with its run.

pub(crate) mod news;
mod retention;
pub(crate) mod rows;

pub use rows::{Find, NEWEST_FIRST};

use crate::outbox::{self, SyncInput};
use crate::rules::{
    self, ActionReport, Approver, Ask, Audience, Authority, Bot, Card, CardEnd, Choice, Coalesce,
    Command, Decision, Deed, Effect, Failure, Forwarded, Full, Gone, Kind, Limits, Live, Message,
    Mode, NewAsk, Offer, OnCard, OnQuestion, OpenRoutines, Outcome, Plan, Proposal,
    ProviderAvailability, Question, QuestionEnd, Reach, Reacted, Reactions, Receipt, Refusal,
    Replaced, Reply, Report, Room, Root, Routine, Row, Rule, Running, Scope, Setup, SlotsOf,
    Standing, Target, Thread, Title, Turn, TurnEnd, Usage, Verdict, WorkClass, WorkingStateRow,
    decide, decide_once,
};
use crate::{BotId, CardId, ClaimId, PersonId, QuestionId, ThreadId, TurnId};
use async_trait::async_trait;
use byok_host::extensions::StartError;
use byok_host::runs::{
    Added, Followed, Home as AgentHome, Join, Refused, Runs, Step, UnknownBlob, Work as NewRun,
};
use byok_kernel::attempt;
use byok_kernel::run::{self, Change, Conclusion, Home, Retry, Run, Submission};
use byok_kernel::{AgentId, InstallationId, Lane, RunId, TenantId};
use byok_store::runs::{
    self, JoinError, RowChange, RowCheck, RunError, RunStore, WakingRow, write_rows,
};
use byok_store::{Applied, StoreError};
use byok_wire::v10::PayloadError;
use byok_wire::v10::offer::{AgentMemory, Offer as WireOffer};
use news::News;
use rows::{
    Begin, Freeing, Outgoing, Record, Rows, Work, change, deadlines, decode, ready, room_of,
    room_of_home, rule_key,
};
use std::collections::BTreeSet;
use std::fmt;
use std::ops::Deref;
use std::slice::from_ref;
use std::sync::{Mutex, PoisonError};

/// Races that one call can lose. After that the caller repeats it.
const MAX_CONFLICTS: usize = 32;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("the Bot, the thread, the root or the run does not exist")]
    NotFound,
    #[error("the new id is already used for something else")]
    IdTaken,
    #[error("the id cannot name a queue of runs")]
    InvalidId,
    /// See [`Call::basis`].
    #[error("a row changed that the caller had read")]
    Outdated,
    #[error("no device takes the instructions of this Bot: {0}")]
    Unfit(#[from] PayloadError),
    #[error(transparent)]
    Refused(#[from] Refusal),
    #[error(transparent)]
    Run(#[from] run::Refusal),
    #[error(transparent)]
    Blob(#[from] UnknownBlob),
    #[error(transparent)]
    Action(#[from] StartError),
    #[error(transparent)]
    Store(#[from] StoreError),
}

impl From<Error> for StoreError {
    fn from(error: Error) -> Self {
        match error {
            Error::Store(error) => error,
            error @ (Error::NotFound
            | Error::IdTaken
            | Error::InvalidId
            | Error::Outdated
            | Error::Unfit(_)
            | Error::Refused(_)
            | Error::Run(_)
            | Error::Blob(_)
            | Error::Action(_)) => Self::Backend(error.into()),
        }
    }
}

/// One command that changes no run.
#[derive(Clone, Debug)]
pub struct Call {
    /// Without it, a repetition is a second command.
    pub request: Option<Request>,
    /// Rows of the caller that made it send this command, such as the settings that offer no model.
    /// When one of them has changed, the call fails with [`Error::Outdated`].
    pub basis: Vec<RowCheck>,
    /// Rows of the caller that are written with those of the command. A repetition and a refusal do
    /// not write them.
    pub beside: Vec<RowChange>,
    pub intent: Intent,
}

impl Call {
    /// A command of the Host itself, which repeats it until it has happened.
    pub fn of_host(intent: Intent) -> Self {
        Self {
            request: None,
            basis: Vec::new(),
            beside: Vec::new(),
            intent,
        }
    }
}

/// See [`rules::Request`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Request {
    pub key: String,
    /// Without the ids that the Host makes for this request: a repetition has others.
    pub digest: String,
}

/// A [`Command`] with the ids of its rows. The runs of a thread change with [`Bots::start`] and
/// [`follow`] instead, and an action starts with [`Bots::act`].
#[derive(Clone, Debug)]
pub enum Intent {
    CreateBot {
        bot: BotId,
        main: ThreadId,
        title: Title,
    },
    SetStanding {
        bot: BotId,
        standing: Standing,
    },
    SetMode {
        bot: BotId,
        mode: Mode,
    },
    OpenThread {
        bot: BotId,
        id: ThreadId,
        routine: bool,
        title: Title,
        provider: Option<String>,
        availability: ProviderAvailability,
    },
    Send {
        thread: ThreadId,
        new: TurnId,
        sender: String,
        audience: Audience,
        message: Message,
        coalesce: Option<Coalesce>,
    },
    Trigger {
        thread: ThreadId,
        new: TurnId,
        request: String,
        authority: Authority,
        audience: Audience,
        work_class: WorkClass,
    },
    Dream {
        thread: ThreadId,
        new: TurnId,
        request: String,
    },
    Forward {
        thread: ThreadId,
        new: TurnId,
        audience: Audience,
        what: PassOn,
        note: Option<String>,
    },
    /// See [`Command::Report`]. Without a waiting turn that takes the news, `new` is the turn that
    /// tells the main thread.
    Report {
        root: TurnId,
        new: TurnId,
        limits: Limits,
    },
    Withdraw {
        thread: ThreadId,
    },
    Block {
        thread: ThreadId,
        turn: TurnId,
        reason: String,
    },
    CancelTurn {
        thread: ThreadId,
        turn: TurnId,
    },
    CloseThread {
        thread: ThreadId,
        routine_active: bool,
    },
    CloseIdleThread {
        thread: ThreadId,
        live: Live,
    },
    ReopenThread {
        thread: ThreadId,
    },
    /// See [`Command::ClearContext`].
    ClearContext {
        thread: ThreadId,
    },
    RenameThread {
        thread: ThreadId,
        title: Title,
    },
    ViewThread {
        thread: ThreadId,
        result: TurnId,
    },
    ReviewThread {
        thread: ThreadId,
        live: Live,
        result: TurnId,
        choice: Choice,
    },
    SetLimits {
        root: TurnId,
        limits: Limits,
    },
    /// See [`OnCard::Decide`]. In all that follows, `new` is the turn that tells the Bot.
    DecideCard {
        card: CardId,
        new: TurnId,
        by: PersonId,
        shown: String,
        verdict: Verdict,
    },
    /// See [`OnCard::End`].
    EndAction {
        card: CardId,
        new: TurnId,
        report: ActionReport,
    },
    /// See [`OnCard::Lose`].
    LoseAction {
        card: CardId,
        new: TurnId,
        claim: ClaimId,
        why: Gone,
    },
    CancelAction {
        card: CardId,
        new: TurnId,
        by: PersonId,
    },
    ExpireCard {
        card: CardId,
        new: TurnId,
    },
    Answer {
        question: QuestionId,
        new: TurnId,
        by: PersonId,
        answer: String,
    },
    ExpireQuestion {
        question: QuestionId,
        new: TurnId,
    },
    Allow {
        by: PersonId,
        scope: Scope,
        kind: Kind,
        target: Target,
    },
    Revoke {
        by: PersonId,
        scope: Scope,
        action: String,
        connection: Option<String>,
    },
}

/// What the owner passes on, by the turn that said it. See [`Forwarded`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PassOn {
    Message {
        turn: TurnId,
        id: String,
    },
    Quote {
        turn: TurnId,
    },
    Reply {
        turn: TurnId,
        /// As the Host stored it.
        text: String,
    },
}

/// Claims the action of an approved card. See [`OnCard::Start`].
#[derive(Clone, Debug)]
pub struct Act {
    pub card: CardId,
    /// The turn that tells the Bot when the action cannot start.
    pub new: TurnId,
    /// Never used before.
    pub claim: ClaimId,
    pub offer: Option<Offer>,
}

/// The rows that say that an action has started, for the commit that starts it.
#[derive(Clone, Debug)]
pub struct Claim {
    pub rows: Vec<RowChange>,
    pub checks: Vec<RowCheck>,
}

/// What [`Loaded`] loads rows for.
#[derive(Clone, Copy)]
enum What<'a> {
    Intent(&'a Intent),
    Act(&'a Act),
}

/// Asks for a run of the next turn of a thread. See [`Command::Start`].
#[derive(Clone, Debug)]
pub struct Start {
    pub thread: ThreadId,
    pub turn: TurnId,
    /// A repetition names the same run.
    pub run: RunId,
    /// Who has to answer what the Bot asks with the result.
    pub owner: PersonId,
    pub setup: Setup,
    /// See [`Command::Start`].
    pub replaces: Option<Replaced>,
    pub device: InstallationId,
    pub device_limit: usize,
    /// They hold where the owner set nothing for the root.
    pub limits: Limits,
    /// See [`Submission::wait`].
    pub wait: u64,
    /// See [`Call::basis`].
    pub basis: Vec<RowCheck>,
    /// Rows of the caller that are written when the run starts.
    pub beside: Vec<RowChange>,
}

impl Start {
    fn is(&self, work: &Work) -> bool {
        work.thread == self.thread && work.turn == self.turn
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Started {
    /// The run of this call exists.
    Run,
    /// No slot is free. The thread is not due any more, and [`Bots::rooms`] tells when there may be
    /// one again.
    Waits(Full),
    /// The thread changed instead: its turn is blocked, or its Bot stopped.
    Nothing,
}

/// Like [`Started`], with the key of the very room where the thread waits.
pub(crate) enum Begun {
    Run,
    Waits { full: Full, room: String },
    Nothing,
}

impl From<Begun> for Started {
    fn from(begun: Begun) -> Self {
        match begun {
            Begun::Run => Self::Run,
            Begun::Waits { full, .. } => Self::Waits(full),
            Begun::Nothing => Self::Nothing,
        }
    }
}

/// There may be a free slot for threads that wait for one.
#[derive(Debug)]
pub struct Freed {
    pub row: WakingRow,
    revision: u64,
    /// See [`Freeing::unblocks`].
    pub(crate) unblocks: Option<BotId>,
}

impl Freed {
    /// Whether whoever finds no slot on this device waits here.
    pub(crate) fn is_device(&self) -> bool {
        rows::is_of_device(&self.row.key)
    }

    pub(crate) fn is(&self, room: &str) -> bool {
        self.row.key == room
    }
}

/// What a device said about a run that this step ends, as the Host understood it. How the run ended
/// is the business of the kernel. This adds what the kernel does not know.
#[derive(Clone, Debug)]
#[expect(clippy::large_enum_variant, reason = "a step has one")]
pub enum Heard {
    Ended {
        /// It counts for a run that completed. For one that failed, only a failure counts.
        outcome: Outcome,
        session: Option<String>,
        used: Option<Usage>,
        memory_changed: Vec<String>,
        /// What the agent said to a person.
        text: Option<String>,
        /// Requests that the Host cannot even give to the rules, and why, for the Bot.
        unfit: Vec<String>,
        offered: Offered,
    },
    /// See [`Report::NotStarted`]. It counts for a run that the device declined.
    NotStarted { session_lost: bool },
}

/// The run of a turn that ends with a step.
#[derive(Clone, Copy, Debug)]
pub struct Ended<'a> {
    pub step: Followed<'a>,
    pub bot: &'a Bot,
    pub thread: &'a Thread,
    pub running: &'a Running,
    pub turn: &'a Turn,
    pub conclusion: &'a Conclusion,
}

/// Whether a coordinated answer may still reach its owner when it commits.
#[derive(Clone, Debug)]
pub enum LeadAnswer {
    /// Include the product's revision-checked rows in the same commit as the answer.
    Publish(Vec<RowChange>),
    /// Keep the answer in the thread without publishing it to the Outbox or a chat platform.
    EvidenceOnly,
}

/// Understands what the device said at the end of a run.
#[async_trait]
pub trait Listener: Send + Sync {
    /// Re-evaluate delegated publication rights on each commit attempt.
    async fn lead_answer(
        &self,
        _ended: Ended<'_>,
        _made: &[Row],
    ) -> Result<LeadAnswer, StoreError> {
        Ok(LeadAnswer::Publish(Vec::new()))
    }

    /// Reads and changes nothing. `None` when the device said nothing.
    async fn heard(&self, ended: Ended<'_>) -> Result<Option<Heard>, StoreError>;

    /// More rows for the commit of the step, after the rules ended the turn with `made`. Like the
    /// other one, it can be called again for the same step, and an error stops the step.
    async fn beside(
        &self,
        ended: Ended<'_>,
        heard: Option<&Heard>,
        made: &[Row],
    ) -> Result<Vec<RowChange>, StoreError>;
}

/// What the Host lets a Bot do by itself with the result of a run. See [`Reach`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Offered {
    pub providers: Vec<String>,
    /// See [`Reach::replaces`].
    pub replaces: Option<Replaced>,
    /// They hold where the owner set nothing for the root.
    pub limits: Limits,
    /// See [`Call::basis`].
    pub basis: Vec<RowCheck>,
}

/// An effect that nobody has carried out yet.
#[derive(Debug)]
pub struct Pending {
    /// Its place in the order of [`Bots::effects`].
    pub row: WakingRow,
    /// An error is about this row alone. The others go on.
    pub effect: Result<Effect, StoreError>,
    revision: u64,
}

/// What a tenant has stored about its Bots.
#[derive(Clone)]
pub struct Reader {
    runs: Runs,
}

impl fmt::Debug for Reader {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Reader").finish_non_exhaustive()
    }
}

/// Changes it. Nobody asks here whose command it is: that is the business of
/// [`Turns::command`](crate::turns::Turns::command).
#[derive(Clone)]
pub struct Bots {
    reader: Reader,
}

impl Deref for Bots {
    type Target = Reader;

    fn deref(&self) -> &Reader {
        &self.reader
    }
}

impl fmt::Debug for Bots {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Bots").finish_non_exhaustive()
    }
}

impl Reader {
    pub(crate) fn store(&self) -> &dyn RunStore {
        self.runs.store()
    }

    pub(crate) async fn get<T: Record>(
        &self,
        tenant: &TenantId,
        key: &str,
    ) -> Result<Option<T>, StoreError> {
        let row = self.store().load_row(tenant, T::AREA, key).await?;
        row.map(|row| decode(&row.value)).transpose()
    }

    pub async fn bot(&self, tenant: &TenantId, id: &BotId) -> Result<Option<Bot>, StoreError> {
        self.get(tenant, id.as_str()).await
    }

    pub async fn thread(
        &self,
        tenant: &TenantId,
        id: &ThreadId,
    ) -> Result<Option<Thread>, StoreError> {
        self.get(tenant, id.as_str()).await
    }

    pub async fn turn(&self, tenant: &TenantId, id: &TurnId) -> Result<Option<Turn>, StoreError> {
        self.get(tenant, id.as_str()).await
    }

    /// How the Bot reacted to the messages of this turn.
    pub async fn reactions(
        &self,
        tenant: &TenantId,
        id: &TurnId,
    ) -> Result<Option<Reactions>, StoreError> {
        self.get(tenant, id.as_str()).await
    }

    /// `None` while the turn waits or runs.
    pub async fn turn_end(
        &self,
        tenant: &TenantId,
        id: &TurnId,
    ) -> Result<Option<TurnEnd>, StoreError> {
        self.get(tenant, id.as_str()).await
    }

    pub async fn root(&self, tenant: &TenantId, id: &TurnId) -> Result<Option<Root>, StoreError> {
        self.get(tenant, id.as_str()).await
    }

    pub async fn card(&self, tenant: &TenantId, id: &CardId) -> Result<Option<Card>, StoreError> {
        self.get(tenant, id.as_str()).await
    }

    /// `None` while the thread of the card lists it.
    pub async fn card_end(
        &self,
        tenant: &TenantId,
        id: &CardId,
    ) -> Result<Option<CardEnd>, StoreError> {
        self.get(tenant, id.as_str()).await
    }

    pub async fn question(
        &self,
        tenant: &TenantId,
        id: &QuestionId,
    ) -> Result<Option<Question>, StoreError> {
        self.get(tenant, id.as_str()).await
    }

    /// `None` while the thread of the question lists it.
    pub async fn question_end(
        &self,
        tenant: &TenantId,
        id: &QuestionId,
    ) -> Result<Option<QuestionEnd>, StoreError> {
        self.get(tenant, id.as_str()).await
    }

    pub async fn rule(
        &self,
        tenant: &TenantId,
        owner: &PersonId,
        scope: &Scope,
        action: &str,
        connection: Option<&str>,
    ) -> Result<Option<Rule>, StoreError> {
        let key = rule_key(owner, scope, action, connection);
        self.get(tenant, &key).await
    }

    /// Threads in the order of their index, after the last one of an earlier page. A thread that
    /// changed in between may be missing or come again.
    pub async fn find(
        &self,
        tenant: &TenantId,
        what: Find<'_>,
        after: Option<&(u64, ThreadId)>,
        limit: u32,
    ) -> Result<Vec<(u64, ThreadId)>, StoreError> {
        self.threads(tenant, what.index(), after, limit).await
    }

    async fn threads(
        &self,
        tenant: &TenantId,
        (index, group): (&str, &str),
        after: Option<&(u64, ThreadId)>,
        limit: u32,
    ) -> Result<Vec<(u64, ThreadId)>, StoreError> {
        let after = after.map(|(at, thread)| (*at, thread.to_string()));
        let found = self
            .store()
            .places(tenant, Thread::AREA, index, group, after.as_ref(), limit)
            .await?;
        let named = found.into_iter().map(|(at, key)| {
            let thread = ThreadId::new(key).map_err(|error| StoreError::Backend(error.into()))?;
            Ok((at, thread))
        });
        named.collect()
    }
}

impl Bots {
    /// The follower of these runs has to call [`follow`].
    pub fn new(runs: Runs) -> Self {
        Self {
            reader: Reader { runs },
        }
    }

    /// Threads of all tenants with something whose time has come, by that time. The key of a row is
    /// the id of the thread. It is one of four things: its next turn can start ([`Thread::next`], for
    /// [`Self::start`]), a card ([`Thread::card_due_at`], for
    /// [`Intent::ExpireCard`]), a question ([`Thread::question_due_at`], for
    /// [`Intent::ExpireQuestion`]) or the thread itself ([`Thread::closes_at`], for
    /// [`Intent::CloseIdleThread`]). A thread stays here until it is done or [`Self::postpone`] is
    /// called. The first row for all times says when to look again.
    pub async fn due(
        &self,
        until: u64,
        after: Option<&WakingRow>,
        limit: u32,
    ) -> Result<Vec<WakingRow>, StoreError> {
        self.store()
            .waking_rows(Thread::AREA, until, after, limit)
            .await
    }

    /// Looks at a thread again at `until`, because what is due cannot happen now: its Bot is
    /// stopped and takes no answer, or its [`Live`] facts keep it open. Times after `now` stay as
    /// they are. A thread whose next turn can start or waits for room is left untouched so it keeps
    /// its wait index and wake time. The next change of the thread makes all of them count again.
    pub async fn postpone(
        &self,
        tenant: &TenantId,
        id: &ThreadId,
        now: u64,
        until: u64,
    ) -> Result<(), Error> {
        self.wake_later(tenant, id.as_str(), |thread: &Thread| {
            if ready(thread).is_some() {
                return None;
            }
            Some(
                deadlines(thread)
                    .map(|at| if at <= now { until } else { at })
                    .min(),
            )
        })
        .await
    }

    /// Roots of all tenants with news for a main thread whose time has come, by that time, for
    /// [`Intent::Report`]. The key of a row is the id of the root. It stays here until the main
    /// thread is told or [`Self::postpone_reports`] is called.
    pub async fn reports_due(
        &self,
        until: u64,
        after: Option<&WakingRow>,
        limit: u32,
    ) -> Result<Vec<WakingRow>, StoreError> {
        self.store()
            .waking_rows(Root::AREA, until, after, limit)
            .await
    }

    /// Looks at a root again at `until`, because its budget is used up or the queue of the main
    /// thread is full. The next change of the root, for example new limits, makes
    /// it due again.
    pub async fn postpone_reports(
        &self,
        tenant: &TenantId,
        root: &TurnId,
        until: u64,
    ) -> Result<(), Error> {
        let later = |root: &Root| Some(root.reports().map(|_| until));
        self.wake_later(tenant, root.as_str(), later).await
    }

    async fn wake_later<T: Record>(
        &self,
        tenant: &TenantId,
        key: &str,
        wake: impl FnOnce(&T) -> Option<Option<u64>>,
    ) -> Result<(), Error> {
        let row = self.store().load_row(tenant, T::AREA, key).await?;
        let row = row.ok_or(Error::NotFound)?;
        let value: T = decode(&row.value)?;
        let Some(wake) = wake(&value) else {
            return Ok(());
        };
        let mut later = change(&value, Some(row.revision))?;
        later.wake = wake;
        match write_rows(self.store(), tenant, Vec::new(), vec![later]).await {
            // The row changed, which decides anew when it is due.
            Ok(()) | Err(StoreError::Conflict) => Ok(()),
            Err(error) => Err(error.into()),
        }
    }

    /// Effects of all tenants that wait to be carried out, the oldest first. [`Effect::StartRun`]
    /// is never here: its run is a part of the commit.
    pub async fn effects(
        &self,
        after: Option<&WakingRow>,
        limit: u32,
    ) -> Result<Vec<Pending>, StoreError> {
        let area = Outgoing::AREA;
        let mut effects = Vec::new();
        for row in self
            .store()
            .waking_rows(area, u64::MAX, after, limit)
            .await?
        {
            let found = self.store().load_row(&row.tenant, area, &row.key).await?;
            let Some(found) = found else { continue };
            let effect = match decode::<Outgoing>(&found.value) {
                // Somebody carried it out after the search.
                Ok(outgoing) if outgoing.waits_since.is_none() => continue,
                Ok(outgoing) => Ok(outgoing.effect),
                Err(error) => Err(error),
            };
            effects.push(Pending {
                row,
                effect,
                revision: found.revision,
            });
        }
        Ok(effects)
    }

    /// Notes that an effect was carried out. Until then [`Self::effects`] lists it, also one that
    /// cannot be read, for which this does nothing.
    pub async fn done(&self, pending: &Pending) -> Result<(), StoreError> {
        let Ok(effect) = &pending.effect else {
            return Ok(());
        };
        let done = Outgoing {
            key: pending.row.key.clone(),
            effect: effect.clone(),
            waits_since: None,
        };
        let row = change(&done, Some(pending.revision))?;
        match write_rows(self.store(), &pending.row.tenant, Vec::new(), vec![row]).await {
            // Nothing else changes this row, so somebody else has noted it.
            Ok(()) | Err(StoreError::Conflict) => Ok(()),
            Err(error) => Err(error),
        }
    }

    /// What came free in all tenants while threads could wait for it.
    pub async fn rooms(
        &self,
        after: Option<&WakingRow>,
        limit: u32,
    ) -> Result<Vec<Freed>, StoreError> {
        let mut rooms = Vec::new();
        let area = Freeing::AREA;
        for row in self
            .store()
            .waking_rows(area, u64::MAX, after, limit)
            .await?
        {
            let found = self.store().load_row(&row.tenant, area, &row.key).await?;
            let Some(found) = found else { continue };
            rooms.push(Freed {
                row,
                revision: found.revision,
                unblocks: decode::<Freeing>(&found.value)?.unblocks,
            });
        }
        Ok(rooms)
    }

    /// Threads that wait for this. The one that waits longest is first.
    pub async fn waiting(
        &self,
        freed: &Freed,
        after: Option<&(u64, ThreadId)>,
        limit: u32,
    ) -> Result<Vec<(u64, ThreadId)>, StoreError> {
        let of = (rows::WAITS, freed.row.key.as_str());
        self.threads(&freed.row.tenant, of, after, limit).await
    }

    pub(crate) async fn waiting_mains(
        &self,
        freed: &Freed,
        after: Option<&(u64, ThreadId)>,
        limit: u32,
    ) -> Result<Vec<(u64, ThreadId)>, StoreError> {
        let of = (rows::WAITS_MAIN, freed.row.key.as_str());
        self.threads(&freed.row.tenant, of, after, limit).await
    }

    /// Notes that a [`Self::start`] of the waiting threads was tried, up to one that still waits
    /// for this. A slot that came free since then is not forgotten.
    pub async fn used(&self, freed: &Freed) -> Result<(), StoreError> {
        let room = Freeing {
            key: freed.row.key.clone(),
            freed_at: None,
            unblocks: None,
        };
        let row = change(&room, Some(freed.revision))?;
        match write_rows(self.store(), &freed.row.tenant, Vec::new(), vec![row]).await {
            Ok(()) | Err(StoreError::Conflict) => Ok(()),
            Err(error) => Err(error),
        }
    }

    /// Lets the next turn of a thread wait until a device has the introduction of its Bot, and at
    /// most until `until`. [`Error::Outdated`] when the device answered in the meantime.
    pub async fn wait_for(
        &self,
        tenant: &TenantId,
        thread: &ThreadId,
        introduction: (&AgentHome, RowCheck),
        until: u64,
        now: u64,
    ) -> Result<(), Error> {
        let (home, check) = introduction;
        let room = rows::room_of_introduction(home.installation(), home.agent());
        for _ in 0..MAX_CONFLICTS {
            let mut rows = Rows::new(self.store(), tenant);
            let before: Thread = rows.need(thread.as_str()).await?;
            let (since, was_blocked) = before
                .next()
                .map(|next| (next.since, next.block.is_some()))
                .ok_or(Refusal::NothingToStart)?;
            still(self.store(), tenant, from_ref(&check)).await?;
            let mut after = before.clone();
            after.unblock();
            if was_blocked {
                let outbox_rows = outbox::sync_decision(SyncInput {
                    store: self.store(),
                    tenant,
                    intent: None,
                    before_thread: Some(&before),
                    made: &[rules::Row::Thread(after.clone())],
                    now,
                })
                .await?;
                rows.add(outbox_rows);
            }
            rows.wait(&after, room.clone(), since, Some(until), now)?;
            if self
                .write(tenant, rows.finish(from_ref(&check)).await?)
                .await?
            {
                return Ok(());
            }
        }
        Err(StoreError::Conflict.into())
    }

    pub async fn execute(&self, tenant: &TenantId, call: &Call, now: u64) -> Result<Reply, Error> {
        let Call {
            request,
            basis,
            beside,
            intent,
        } = call;
        let what = What::Intent(intent);
        for _ in 0..MAX_CONFLICTS {
            let mut rows = Rows::new(self.store(), tenant);
            let loaded = Loaded::of(&mut rows, what, now).await?;
            // This is the last read. Whoever answered the same request wrote its receipt together
            // with the rows above, so what it changed there never looks like somebody else's work.
            let receipt = match request {
                Some(request) => rows.read::<Receipt>(&request.key).await?,
                None => None,
            };
            if receipt.is_none() {
                still(self.store(), tenant, basis).await?;
            }
            let command = loaded.command(what)?;
            let decision = match request {
                Some(Request { key, digest }) => {
                    let receipt = receipt.as_ref();
                    let request = rules::Request {
                        key,
                        digest,
                        receipt,
                    };
                    decide_once(request, command, now)?
                }
                None => decide(command, now)?,
            };
            let (changed, effects, reply) = match decision {
                Decision::Commit {
                    rows,
                    effects,
                    reply,
                } => (rows, effects, reply),
                Decision::Unchanged(reply) => return Ok(reply),
            };
            rows.add(untold(self.store(), tenant, &loaded, &changed).await?);
            let outbox_rows = outbox::sync_decision(SyncInput {
                store: self.store(),
                tenant,
                intent: Some(intent),
                before_thread: loaded.thread.as_ref(),
                made: &changed,
                now,
            })
            .await?;
            rows.add(outbox_rows);
            rows.decided(loaded.thread.as_ref(), changed, effects, now)?;
            rows.add(beside.clone());
            if self.write(tenant, rows.finish(basis).await?).await? {
                return Ok(reply);
            }
        }
        Err(StoreError::Conflict.into())
    }

    /// Prepares the claim of an action. Whoever writes the rows of it carries the action out, and
    /// nobody else ever does. `None` when the action cannot start: its card has ended here.
    ///
    /// After a [`StoreError`] of the commit the claim may have been written: read the thread, and
    /// when its [`Step::Acting`](rules::Step::Acting) has this claim, the action is this caller's.
    pub async fn claim(
        &self,
        tenant: &TenantId,
        act: &Act,
        now: u64,
    ) -> Result<Option<Claim>, Error> {
        for _ in 0..MAX_CONFLICTS {
            let mut rows = Rows::new(self.store(), tenant);
            let what = What::Act(act);
            let loaded = Loaded::of(&mut rows, what, now).await?;
            let (changed, effects, reply) = match decide(loaded.command(what)?, now)? {
                Decision::Commit {
                    rows,
                    effects,
                    reply,
                } => (rows, effects, reply),
                Decision::Unchanged(_) => return Ok(None),
            };
            rows.add(untold(self.store(), tenant, &loaded, &changed).await?);
            let outbox_rows = outbox::sync_decision(SyncInput {
                store: self.store(),
                tenant,
                intent: None,
                before_thread: loaded.thread.as_ref(),
                made: &changed,
                now,
            })
            .await?;
            rows.add(outbox_rows);
            rows.decided(loaded.thread.as_ref(), changed, effects, now)?;
            let Added { checks, rows, .. } = rows.finish(&[]).await?;
            if matches!(reply, Reply::Act { .. }) {
                return Ok(Some(Claim { rows, checks }));
            }
            match write_rows(self.store(), tenant, checks, rows).await {
                Ok(()) => return Ok(None),
                Err(StoreError::Conflict) => {}
                Err(error) => return Err(error.into()),
            }
        }
        Err(StoreError::Conflict.into())
    }

    /// Starts the next turn of a thread in the commit that submits its run. A refusal writes
    /// nothing, and a turn without room takes no slot and stays in [`Self::find`]. `offer` makes the
    /// content of the run, once it is certain which session the run gets. For a turn from outside it
    /// has to be one for a coordinator that cannot change the memory.
    pub async fn start(
        &self,
        tenant: &TenantId,
        start: &Start,
        offer: &(dyn Fn(&Plan) -> Result<WireOffer, StoreError> + Send + Sync),
        now: u64,
    ) -> Result<Started, Error> {
        self.begin(tenant, start, offer, now).await.map(Into::into)
    }

    pub(crate) async fn begin(
        &self,
        tenant: &TenantId,
        start: &Start,
        offer: &(dyn Fn(&Plan) -> Result<WireOffer, StoreError> + Send + Sync),
        now: u64,
    ) -> Result<Begun, Error> {
        let started = self.try_start(tenant, start, offer, now).await;
        if let Err(Error::IdTaken | Error::Refused(Refusal::ThreadBusy)) = started {
            // Another Host can have made this very start after the reads.
            let work = self.get::<Work>(tenant, start.run.as_str()).await?;
            if work.is_some_and(|work| start.is(&work)) {
                return Ok(Begun::Run);
            }
        }
        started
    }

    async fn try_start(
        &self,
        tenant: &TenantId,
        start: &Start,
        offer: &(dyn Fn(&Plan) -> Result<WireOffer, StoreError> + Send + Sync),
        now: u64,
    ) -> Result<Begun, Error> {
        for _ in 0..MAX_CONFLICTS {
            let mut rows = Rows::new(self.store(), tenant);
            let thread: Thread = rows.need(start.thread.as_str()).await?;
            // The run is read after its thread: see the receipt in `execute`.
            if let Some(work) = rows.read::<Work>(start.run.as_str()).await? {
                return if start.is(&work) {
                    Ok(Begun::Run)
                } else {
                    Err(Error::IdTaken)
                };
            }
            still(self.store(), tenant, &start.basis).await?;
            let turn: Turn = rows.need(start.turn.as_str()).await?;
            let Some(next) = thread.next() else {
                return Err(match thread.running() {
                    Some(_) => Refusal::ThreadBusy.into(),
                    None => Refusal::NothingToStart.into(),
                });
            };
            let bot: Bot = rows.need(thread.bot().as_str()).await?;
            let root: Root = rows.need(next.root.as_str()).await?;
            let workers = rows.workers(&thread).await?;
            let device = rows.slots(SlotsOf::Device(start.device.clone())).await?;
            let writes = writes_home(&thread, &turn);
            let submission = submission(&thread, start, writes)?;
            let queue = self.store().queue(tenant, &submission.queue_key()).await?;
            let queue_taken = queue.is_some_and(|queue| queue.value.holder.is_some());
            if queue_taken && !writes {
                // Somebody else submitted a run for this thread.
                return Err(Refusal::ThreadBusy.into());
            }
            let command = Command::Start {
                bot: &bot,
                thread: &thread,
                root: &root,
                turn: start.turn.clone(),
                run: start.run.clone(),
                setup: start.setup.clone(),
                replaces: start.replaces.clone(),
                room: Room {
                    workers: &workers,
                    device: &device,
                    device_limit: start.device_limit,
                    home_taken: queue_taken,
                },
                limits: &start.limits,
            };
            let (changed, effects) = match decide(command, now) {
                Ok(Decision::Commit { rows, effects, .. }) => (rows, effects),
                Ok(Decision::Unchanged(_)) => return Ok(Begun::Nothing),
                Err(Refusal::NoSlot(full)) => {
                    // Whoever frees a slot writes one of these rows, so he sees this thread, or
                    // this commit fails.
                    rows.replace(&device)?;
                    let room = match full {
                        Full::Device => room_of(device.of()),
                        Full::Bot => {
                            rows.replace(&workers)?;
                            room_of(workers.of())
                        }
                        Full::Home => room_of_home(&submission),
                    };
                    rows.wait(&thread, room.clone(), next.since, None, now)?;
                    if self.write(tenant, rows.finish(&[]).await?).await? {
                        return Ok(Begun::Waits { full, room });
                    }
                    continue;
                }
                Err(refusal) => return Err(refusal.into()),
            };
            let outbox_rows = outbox::sync_decision(SyncInput {
                store: self.store(),
                tenant,
                intent: None,
                before_thread: Some(&thread),
                made: &changed,
                now,
            })
            .await?;
            rows.add(outbox_rows);
            let Some(begin) = rows.decided(Some(&thread), changed, effects, now)? else {
                if self.write(tenant, rows.finish(&start.basis).await?).await? {
                    return Ok(Begun::Nothing);
                }
                continue;
            };
            let offer = offer(&begin.session)?;
            if turn.is_from_outside() && !changes_nothing(&offer) {
                let why = "a turn from outside needs the offer of a coordinator that cannot change the memory";
                return Err(StoreError::Backend(why.into()).into());
            }
            rows.put(&begin.work(&thread, &start.owner))?;
            rows.add(start.beside.clone());
            let join = Prepared(Mutex::new(Some(rows.finish(&start.basis).await?)));
            let step = Step::Submit(Box::new(new_run(submission, offer)));
            match self.runs.apply(tenant, step, now, &join).await {
                Ok(Applied::Committed) => return Ok(Begun::Run),
                // The run exists without a turn, so it is not one of a thread.
                Ok(Applied::Replayed) | Err(RunError::IdReused) => return Err(Error::IdTaken),
                Err(RunError::JoinRefused(Refused::Join(Outrun))) => {}
                Err(RunError::JoinRefused(Refused::Blob(unknown))) => return Err(unknown.into()),
                Err(RunError::JoinRefused(Refused::SealedRetry)) => {
                    return Err(StoreError::Backend(
                        "a task-bound sealed offer cannot be retried".into(),
                    )
                    .into());
                }
                Err(RunError::NotFound) => return Err(Error::NotFound),
                Err(RunError::Refused(refusal)) => return Err(refusal.into()),
                Err(RunError::Store(error)) => return Err(error.into()),
            }
        }
        Err(StoreError::Conflict.into())
    }

    /// `false` after a lost race.
    async fn write(&self, tenant: &TenantId, joined: Added) -> Result<bool, StoreError> {
        match write_rows(self.store(), tenant, joined.checks, joined.rows).await {
            Ok(()) => Ok(true),
            Err(StoreError::Conflict) => Ok(false),
            Err(error) => Err(error),
        }
    }
}

/// The row that wakes whoever waits for the introduction, for the commit of the answer of the device.
/// It is there also when nobody waits, because somebody can start to wait just now.
pub(crate) async fn introduced(
    store: &dyn RunStore,
    tenant: &TenantId,
    home: &AgentHome,
    now: u64,
) -> Result<Vec<RowChange>, StoreError> {
    let bot =
        BotId::new(home.agent().as_str()).map_err(|error| StoreError::Backend(error.into()))?;
    let mut rows = Rows::new(store, tenant);
    let key = rows::room_of_introduction(home.installation(), home.agent());
    rows.read::<Freeing>(&key).await?;
    rows.replace(&Freeing {
        key,
        freed_at: Some(now),
        unblocks: home.is_there().then_some(bot),
    })?;
    Ok(rows.finish(&[]).await?.rows)
}

/// The rows that change when somebody learned how the action of a card ended. `None` when there is
/// nothing to change. `new` is the turn that tells the Bot, unless the card had ended before or the
/// Bot was stopped. Then the next message of the thread does.
pub(crate) async fn end_of_action(
    store: &dyn RunStore,
    tenant: &TenantId,
    card: &CardId,
    new: &TurnId,
    report: ActionReport,
    now: u64,
) -> Result<Option<Vec<RowChange>>, Error> {
    let mut rows = Rows::new(store, tenant);
    let intent = Intent::EndAction {
        card: card.clone(),
        new: new.clone(),
        report,
    };
    let what = What::Intent(&intent);
    let loaded = Loaded::of(&mut rows, what, now).await?;
    let Decision::Commit {
        rows: changed,
        effects,
        ..
    } = decide(loaded.command(what)?, now)?
    else {
        return Ok(None);
    };
    rows.add(untold(store, tenant, &loaded, &changed).await?);
    let outbox_rows = outbox::sync_decision(SyncInput {
        store,
        tenant,
        intent: Some(&intent),
        before_thread: loaded.thread.as_ref(),
        made: &changed,
        now,
    })
    .await?;
    rows.add(outbox_rows);
    rows.decided(loaded.thread.as_ref(), changed, effects, now)?;
    Ok(Some(rows.finish(&[]).await?.rows))
}

/// Keeps what a decision ends without a word to the Bot for the next message of the thread.
async fn untold(
    store: &dyn RunStore,
    tenant: &TenantId,
    loaded: &Loaded,
    made: &[rules::Row],
) -> Result<Vec<RowChange>, StoreError> {
    let Some(thread) = &loaded.thread else {
        return Ok(Vec::new());
    };
    let kept = News::after(store, tenant, thread.id(), &[], news::untold(made));
    Ok(kept.await?.into_iter().collect())
}

/// The rows of a caller are as it read them.
async fn still(store: &dyn RunStore, tenant: &TenantId, basis: &[RowCheck]) -> Result<(), Error> {
    for check in basis {
        let row = store.load_row(tenant, &check.area, &check.key).await?;
        if row.is_none_or(|row| row.revision != check.revision) {
            return Err(Error::Outdated);
        }
    }
    Ok(())
}

/// The rows that a command is about.
#[derive(Default)]
struct Loaded {
    bot: Option<Bot>,
    thread: Option<Thread>,
    joinable: Option<Turn>,
    /// The turn that a forward names, and for its reply the end and the thread.
    said: Option<Turn>,
    said_end: Option<TurnEnd>,
    cancel_end: Option<TurnEnd>,
    said_in: Option<Thread>,
    root: Option<Root>,
    /// Of [`Thread::untold_roots`].
    roots: Vec<Root>,
    card: Option<Card>,
    card_end: Option<CardEnd>,
    question: Option<Question>,
    question_end: Option<QuestionEnd>,
    rule: Option<Rule>,
}

impl Loaded {
    async fn of(rows: &mut Rows<'_>, what: What<'_>, now: u64) -> Result<Self, Error> {
        let mut loaded = Self::default();
        let intent = match what {
            What::Intent(intent) => intent,
            What::Act(act) => {
                loaded.with_card(rows, &act.card, &act.new).await?;
                loaded.with_approving_rule(rows).await?;
                return Ok(loaded);
            }
        };
        match intent {
            Intent::CreateBot { bot, main, .. } => {
                agent(bot)?;
                queue(main)?;
                rows.new_row::<Bot>(bot.as_str()).await?;
                rows.new_row::<Thread>(main.as_str()).await?;
            }
            Intent::SetStanding { bot, .. } | Intent::SetMode { bot, .. } => {
                loaded.bot = rows.read(bot.as_str()).await?;
            }
            Intent::OpenThread { bot, id, .. } => {
                queue(id)?;
                loaded.bot = rows.read(bot.as_str()).await?;
                rows.new_row::<Thread>(id.as_str()).await?;
            }
            Intent::Send {
                thread,
                new,
                coalesce,
                ..
            } => {
                loaded.with_bot(rows, thread).await?;
                rows.new_row::<Turn>(new.as_str()).await?;
                let thread = loaded.thread.as_ref().filter(|_| coalesce.is_some());
                if let Some(turn) = thread.and_then(|thread| thread.joinable(now)) {
                    loaded.joinable = rows.read(turn.as_str()).await?;
                }
            }
            Intent::Trigger { thread, new, .. } | Intent::Dream { thread, new, .. } => {
                loaded.with_bot(rows, thread).await?;
                rows.new_row::<Turn>(new.as_str()).await?;
            }
            Intent::Forward {
                thread, new, what, ..
            } => {
                loaded.with_bot(rows, thread).await?;
                rows.new_row::<Turn>(new.as_str()).await?;
                match what {
                    PassOn::Message { turn, .. } | PassOn::Quote { turn } => {
                        loaded.said = Some(rows.need(turn.as_str()).await?);
                    }
                    PassOn::Reply { turn, .. } => {
                        let said: Turn = rows.need(turn.as_str()).await?;
                        loaded.said_end = Some(rows.need(turn.as_str()).await?);
                        loaded.said_in = Some(rows.need(said.thread.as_str()).await?);
                        loaded.said = Some(said);
                    }
                }
            }
            Intent::Report { root, new, .. } => {
                let root: Root = rows.need(root.as_str()).await?;
                let reports = root.reports().ok_or(Refusal::NotDue)?;
                let bot: Bot = rows.need(reports.bot.as_str()).await?;
                let main: Thread = rows.need(bot.main().as_str()).await?;
                match root.takes_news(&bot, &main) {
                    Some(id) => loaded.joinable = rows.read(id.as_str()).await?,
                    None => rows.new_row::<Turn>(new.as_str()).await?,
                }
                loaded.bot = Some(bot);
                loaded.thread = Some(main);
                loaded.root = Some(root);
            }
            Intent::Withdraw { thread } => loaded.with_bot(rows, thread).await?,
            Intent::Block { thread, .. }
            | Intent::CancelTurn { thread, .. }
            | Intent::CloseThread { thread, .. } => {
                let thread: Thread = rows.need(thread.as_str()).await?;
                if let Intent::CancelTurn { turn, .. } = intent {
                    let known: Turn = rows.need(turn.as_str()).await?;
                    if known.thread != *thread.id() {
                        return Err(Error::NotFound);
                    }
                    loaded.cancel_end = rows.read(turn.as_str()).await?;
                }
                for root in thread.untold_roots() {
                    loaded.roots.push(rows.need(root.as_str()).await?);
                }
                loaded.thread = Some(thread);
            }
            Intent::ClearContext { thread } => {
                loaded.thread = rows.read(thread.as_str()).await?;
                rows.read::<WorkingStateRow>(thread.as_str()).await?;
            }
            Intent::CloseIdleThread { thread, .. }
            | Intent::ReopenThread { thread }
            | Intent::RenameThread { thread, .. }
            | Intent::ViewThread { thread, .. }
            | Intent::ReviewThread { thread, .. } => {
                loaded.thread = rows.read(thread.as_str()).await?;
            }
            Intent::SetLimits { root, .. } => loaded.root = rows.read(root.as_str()).await?,
            Intent::DecideCard {
                card,
                new,
                by,
                verdict,
                ..
            } => {
                loaded.with_card(rows, card, new).await?;
                loaded.with_rule_of(rows, by, *verdict).await?;
                loaded.with_card_end(rows, card).await?;
            }
            Intent::EndAction { card, new, .. } => {
                loaded.with_card(rows, card, new).await?;
                loaded.with_card_end(rows, card).await?;
            }
            Intent::LoseAction { card, new, .. }
            | Intent::CancelAction { card, new, .. }
            | Intent::ExpireCard { card, new } => loaded.with_card(rows, card, new).await?,
            Intent::Answer { question, new, .. } => {
                loaded.with_question(rows, question, new).await?;
                let is =
                    |ask: &Ask| matches!(ask, Ask::Question { question: it, .. } if it == question);
                if !loaded.lists(is) {
                    loaded.question_end = rows.read(question.as_str()).await?;
                }
            }
            Intent::ExpireQuestion { question, new } => {
                loaded.with_question(rows, question, new).await?;
            }
            Intent::Allow {
                by,
                scope,
                kind,
                target,
            } => {
                let key = rule_key(by, scope, &kind.action, target.connection());
                loaded.rule = rows.read(&key).await?;
            }
            Intent::Revoke {
                by,
                scope,
                action,
                connection,
            } => {
                let key = rule_key(by, scope, action, connection.as_deref());
                loaded.rule = rows.read(&key).await?;
            }
        }
        Ok(loaded)
    }

    fn lists(&self, is: impl Fn(&Ask) -> bool) -> bool {
        self.thread
            .as_ref()
            .is_some_and(|it| it.asks().iter().any(is))
    }

    async fn with_card(
        &mut self,
        rows: &mut Rows<'_>,
        card: &CardId,
        new: &TurnId,
    ) -> Result<(), Error> {
        let card: Card = rows.need(card.as_str()).await?;
        self.with_bot(rows, &card.about.thread).await?;
        if self
            .thread
            .as_ref()
            .is_some_and(|thread| thread.untold_roots().contains(&card.about.root))
        {
            self.root = Some(rows.need(card.about.root.as_str()).await?);
        }
        self.card = Some(card);
        Ok(rows.new_row::<Turn>(new.as_str()).await?)
    }

    /// The end of the card, unless its thread still lists it.
    async fn with_card_end(&mut self, rows: &mut Rows<'_>, card: &CardId) -> Result<(), Error> {
        if !self.lists(|ask| matches!(ask, Ask::Card { card: it, .. } if it == card)) {
            self.card_end = rows.read(card.as_str()).await?;
        }
        Ok(())
    }

    async fn with_question(
        &mut self,
        rows: &mut Rows<'_>,
        question: &QuestionId,
        new: &TurnId,
    ) -> Result<(), Error> {
        let question: Question = rows.need(question.as_str()).await?;
        self.with_bot(rows, &question.about.thread).await?;
        self.question = Some(question);
        rows.new_row::<Turn>(new.as_str()).await?;
        // The answer of the owner starts a root of its own.
        Ok(rows.new_row::<Root>(new.as_str()).await?)
    }

    /// The rule that this verdict can write.
    async fn with_rule_of(
        &mut self,
        rows: &mut Rows<'_>,
        by: &PersonId,
        verdict: Verdict,
    ) -> Result<(), Error> {
        let (Some(card), Some(bot)) = (&self.card, &self.bot) else {
            return Ok(());
        };
        let (kind, target) = match (verdict, &card.proposal) {
            (Verdict::Approve, Proposal::Rule { kind, target, .. }) => (kind, target),
            (Verdict::ApproveAlways, Proposal::Action(action)) => (&action.kind, &action.target),
            (Verdict::Approve | Verdict::Reject, Proposal::Action(_))
            | (Verdict::ApproveAlways | Verdict::Reject, Proposal::Rule { .. }) => return Ok(()),
        };
        let scope = Scope::Bot(bot.id().clone());
        let key = rule_key(by, &scope, &kind.action, target.connection());
        self.rule = rows.read(&key).await?;
        Ok(())
    }

    /// The rule that approved the card, when a rule did.
    async fn with_approving_rule(&mut self, rows: &mut Rows<'_>) -> Result<(), Error> {
        let (Some(card), Some(thread)) = (&self.card, &self.thread) else {
            return Ok(());
        };
        let scope = thread.asks().iter().find_map(|ask| match ask {
            Ask::Card {
                card: it,
                step: rules::Step::Approved { approval },
                ..
            } if *it == card.id => match &approval.by {
                Approver::Rule(scope) => Some(scope),
                Approver::Owner => None,
            },
            Ask::Card { .. } | Ask::Question { .. } => None,
        });
        if let (Some(scope), Proposal::Action(action)) = (scope, &card.proposal) {
            let connection = action.target.connection();
            let key = rule_key(&card.about.owner, scope, &action.kind.action, connection);
            self.rule = rows.read(&key).await?;
        }
        Ok(())
    }

    async fn with_bot(&mut self, rows: &mut Rows<'_>, thread: &ThreadId) -> Result<(), Error> {
        let thread: Thread = rows.need(thread.as_str()).await?;
        self.bot = rows.read(thread.bot().as_str()).await?;
        self.thread = Some(thread);
        Ok(())
    }

    fn command<'a>(&'a self, what: What<'a>) -> Result<Command<'a>, Error> {
        let the_bot = || self.bot.as_ref().ok_or(Error::NotFound);
        let the_thread = || self.thread.as_ref().ok_or(Error::NotFound);
        let on_card = |new: &TurnId, step| {
            Ok(Command::Card {
                bot: the_bot()?,
                thread: the_thread()?,
                card: self.card.as_ref().ok_or(Error::NotFound)?,
                root: self.root.as_ref(),
                new: new.clone(),
                step,
            })
        };
        let on_question = |new: &TurnId, step| {
            Ok(Command::Question {
                bot: the_bot()?,
                thread: the_thread()?,
                question: self.question.as_ref().ok_or(Error::NotFound)?,
                new: new.clone(),
                step,
            })
        };
        let intent = match what {
            What::Intent(intent) => intent,
            What::Act(act) => {
                let start = OnCard::Start {
                    claim: act.claim.clone(),
                    offer: act.offer.as_ref(),
                    rule: self.rule.as_ref(),
                };
                return on_card(&act.new, start);
            }
        };
        Ok(match intent {
            Intent::CreateBot { bot, main, title } => Command::CreateBot {
                bot: bot.clone(),
                main: main.clone(),
                title: title.clone(),
            },
            Intent::SetStanding { standing, .. } => Command::SetStanding {
                bot: the_bot()?,
                standing: *standing,
            },
            Intent::SetMode { mode, .. } => Command::SetMode {
                bot: the_bot()?,
                mode: *mode,
            },
            Intent::OpenThread {
                id,
                routine,
                title,
                provider,
                availability,
                ..
            } => Command::OpenThread {
                bot: the_bot()?,
                id: id.clone(),
                routine: *routine,
                title: title.clone(),
                provider: provider.clone(),
                availability: *availability,
            },
            Intent::Send {
                new,
                sender,
                audience,
                message,
                coalesce,
                ..
            } => Command::Send {
                bot: the_bot()?,
                thread: the_thread()?,
                joinable: self.joinable.as_ref(),
                new: new.clone(),
                sender: sender.clone(),
                audience: *audience,
                message: message.clone(),
                coalesce: coalesce.as_ref(),
            },
            Intent::Trigger {
                new,
                request,
                authority,
                audience,
                work_class,
                ..
            } => Command::Trigger {
                bot: the_bot()?,
                thread: the_thread()?,
                new: new.clone(),
                request: request.clone(),
                authority: *authority,
                audience: *audience,
                work_class: *work_class,
            },
            Intent::Dream { new, request, .. } => Command::Dream {
                bot: the_bot()?,
                thread: the_thread()?,
                new: new.clone(),
                request: request.clone(),
            },
            Intent::Forward {
                new,
                audience,
                what,
                note,
                ..
            } => {
                let turn = self.said.as_ref().ok_or(Error::NotFound)?;
                let what = match what {
                    PassOn::Message { id, .. } => Forwarded::Message { turn, id },
                    PassOn::Quote { .. } => Forwarded::Quote { turn },
                    PassOn::Reply { text, .. } => Forwarded::Reply {
                        thread: self.said_in.as_ref().ok_or(Error::NotFound)?,
                        turn,
                        end: self.said_end.as_ref().ok_or(Error::NotFound)?,
                        text: text.clone(),
                    },
                };
                Command::Forward {
                    bot: the_bot()?,
                    thread: the_thread()?,
                    new: new.clone(),
                    audience: *audience,
                    what,
                    note: note.clone(),
                }
            }
            Intent::Report { new, limits, .. } => Command::Report {
                bot: the_bot()?,
                main: the_thread()?,
                root: self.root.as_ref().ok_or(Error::NotFound)?,
                waiting: self.joinable.as_ref(),
                new: new.clone(),
                limits,
            },
            Intent::Withdraw { .. } => Command::Withdraw {
                bot: the_bot()?,
                thread: the_thread()?,
            },
            Intent::Block { turn, reason, .. } => Command::Block {
                roots: &self.roots,
                thread: the_thread()?,
                turn: turn.clone(),
                reason: reason.clone(),
            },
            Intent::CancelTurn { turn, .. } => Command::CancelTurn {
                end: self.cancel_end.as_ref(),
                roots: &self.roots,
                thread: the_thread()?,
                turn: turn.clone(),
            },
            Intent::CloseThread { routine_active, .. } => Command::CloseThread {
                roots: &self.roots,
                thread: the_thread()?,
                routine_active: *routine_active,
            },
            Intent::CloseIdleThread { live, .. } => Command::CloseIdleThread {
                thread: the_thread()?,
                live,
            },
            Intent::ReopenThread { .. } => Command::ReopenThread {
                thread: the_thread()?,
            },
            Intent::ClearContext { .. } => Command::ClearContext {
                thread: the_thread()?,
            },
            Intent::RenameThread { title, .. } => Command::RenameThread {
                thread: the_thread()?,
                title: title.clone(),
            },
            Intent::ViewThread { result, .. } => Command::ViewThread {
                thread: the_thread()?,
                result: result.clone(),
            },
            Intent::ReviewThread {
                live,
                result,
                choice,
                ..
            } => Command::ReviewThread {
                thread: the_thread()?,
                live,
                result: result.clone(),
                choice: *choice,
            },
            Intent::SetLimits { limits, .. } => Command::SetLimits {
                root: self.root.as_ref().ok_or(Error::NotFound)?,
                limits: *limits,
            },
            Intent::DecideCard {
                new,
                by,
                shown,
                verdict,
                ..
            } => {
                let decide = OnCard::Decide {
                    by: by.clone(),
                    shown: shown.clone(),
                    verdict: *verdict,
                    rule: self.rule.as_ref(),
                    end: self.card_end.as_ref(),
                };
                return on_card(new, decide);
            }
            Intent::EndAction { new, report, .. } => {
                let (report, end) = (report.clone(), self.card_end.as_ref());
                return on_card(new, OnCard::End { report, end });
            }
            Intent::LoseAction {
                new, claim, why, ..
            } => {
                let (claim, why) = (claim.clone(), *why);
                return on_card(new, OnCard::Lose { claim, why });
            }
            Intent::CancelAction { new, by, .. } => {
                return on_card(new, OnCard::Cancel { by: by.clone() });
            }
            Intent::ExpireCard { new, .. } => return on_card(new, OnCard::Expire),
            Intent::Answer {
                new, by, answer, ..
            } => {
                let answer = OnQuestion::Answer {
                    by: by.clone(),
                    answer: answer.clone(),
                    end: self.question_end.as_ref(),
                };
                return on_question(new, answer);
            }
            Intent::ExpireQuestion { new, .. } => return on_question(new, OnQuestion::Expire),
            Intent::Allow {
                by,
                scope,
                kind,
                target,
            } => Command::Allow {
                rule: self.rule.as_ref(),
                by: by.clone(),
                scope: scope.clone(),
                kind,
                target,
            },
            Intent::Revoke { by, .. } => Command::Revoke {
                rule: self.rule.as_ref().ok_or(Error::NotFound)?,
                by: by.clone(),
            },
        })
    }
}

pub(crate) fn agent(bot: &BotId) -> Result<AgentId, Error> {
    AgentId::new(bot.as_str()).map_err(|_| Error::InvalidId)
}

/// The queue of the runs of a thread that only read the home.
fn queue(thread: &ThreadId) -> Result<Lane, Error> {
    Lane::new(thread.as_str()).map_err(|_| Error::InvalidId)
}

/// Whether the run of this turn takes the home of the Bot for itself. The other threads read it side
/// by side. A device takes the tools away only from a run that has the home, so a turn from outside
/// takes it in every thread.
fn writes_home(thread: &Thread, turn: &Turn) -> bool {
    thread.is_main() || turn.is_from_outside()
}

/// Whether a device lets the agent of this offer change nothing. A writer that says nothing about the
/// memory can change it.
fn changes_nothing(offer: &WireOffer) -> bool {
    let reads = matches!(
        offer.terms().agent_memory,
        Some(AgentMemory::None | AgentMemory::Read | AgentMemory::ReadIfAdmitted)
    );
    reads && matches!(offer, WireOffer::Plain(offer) if offer.coordinator.is_some())
}

/// Whoever only reads the home does so in a lane of its thread, and the queue does not repeat it: a
/// device that has no room for a reader means that the slots were counted wrong, and that does not
/// pass by waiting.
fn submission(thread: &Thread, start: &Start, writes: bool) -> Result<Submission, Error> {
    let (home, retry) = if writes {
        (Home::Writer, Retry::default())
    } else {
        let (lane, delays, failures) = (queue(thread.id())?, Vec::new(), false);
        (Home::Reader { lane }, Retry { delays, failures })
    };
    Ok(Submission {
        id: start.run.clone(),
        installation: start.device.clone(),
        agent: agent(thread.bot())?,
        home,
        wait: start.wait,
        retry,
    })
}

fn new_run(submission: Submission, offer: WireOffer) -> NewRun {
    NewRun {
        run: submission.id,
        installation: submission.installation,
        offer,
        home: submission.home,
        wait: submission.wait,
        retry: submission.retry,
    }
}

impl Begin {
    fn work(&self, thread: &Thread, owner: &PersonId) -> Work {
        Work {
            run: self.run.clone(),
            thread: thread.id().clone(),
            turn: self.turn.clone(),
            owner: owner.clone(),
        }
    }
}

/// The rows of a start, decided before its run was submitted. They fit only once: after a lost
/// race, or when another run took the queue in the meantime, the caller decides again.
struct Prepared(Mutex<Option<Added>>);

struct Outrun;

#[async_trait]
impl Join for Prepared {
    type Refusal = Outrun;

    async fn join(&self, change: &Change) -> Result<Added, JoinError<Outrun>> {
        let rows = self.0.lock().unwrap_or_else(PoisonError::into_inner).take();
        let waits = change.runs.iter().any(|run| run.queued_at().is_some());
        rows.filter(|_| !waits).ok_or(JoinError::Refused(Outrun))
    }
}

/// Tells the rest what happened to a run, whoever changed it: its thread, or the slots of its
/// device when no thread has it. A [`Follower`](byok_host::runs::Follower) calls this for every
/// step.
pub async fn follow(step: Followed<'_>, listener: &dyn Listener) -> Result<Added, Error> {
    for _ in 0..MAX_CONFLICTS {
        match (Follow { step, listener }).follow().await {
            // Something changed that the listener had read.
            Err(Error::Outdated) => {}
            done => return done,
        }
    }
    Err(StoreError::Conflict.into())
}

struct Follow<'a> {
    step: Followed<'a>,
    listener: &'a dyn Listener,
}

impl Follow<'_> {
    async fn follow(&self) -> Result<Added, Error> {
        let Followed {
            store,
            tenant,
            step,
            change,
            added,
            ..
        } = self.step;
        let mut rows = Rows::new(store, tenant);
        // The kernel accepted the claim, or this would not be asked.
        let claims = matches!(step, runs::Step::Report(_, attempt::Command::Claim { .. }));
        let mut of_thread = None;
        let mut others = Vec::new();
        for run in &change.runs {
            let work = Work::name(run.id());
            // A start writes this row in the same commit.
            if added.rows.iter().any(|row| work.is(row)) {
                continue;
            }
            match rows.read::<Work>(&work.key).await? {
                Some(work) if claims || run.conclusion().is_some() => {
                    // One step tells something about one run. The other one of a change can only
                    // be the next in the queue, which just starts.
                    of_thread.get_or_insert((run, work));
                }
                Some(_) => {}
                None => others.push(run),
            }
        }
        if let Some((run, of)) = of_thread {
            self.turn(&mut rows, run, &of).await?;
        }
        for run in &others {
            hold(&mut rows, run).await?;
        }
        if change.runs.iter().any(|run| run.conclusion().is_some()) {
            let homes = change
                .runs
                .iter()
                .filter(|run| run.conclusion().is_some())
                .map(Run::submission)
                .filter(|run| matches!(run.home, Home::Writer))
                .map(room_of_home);
            rows.tell_waiting(homes.collect(), self.step.now).await?;
        }
        rows.finish(&[]).await
    }

    /// Tells a thread about its run.
    async fn turn(&self, rows: &mut Rows<'_>, run: &Run, work: &Work) -> Result<(), Error> {
        let Followed {
            store, tenant, now, ..
        } = self.step;
        let thread: Thread = rows.need(work.thread.as_str()).await?;
        let Some(running) = thread.running().filter(|it| it.run == *run.id()) else {
            return Ok(());
        };
        let root: Root = rows.need(running.root.as_str()).await?;
        let Some(conclusion) = run.conclusion() else {
            let command = Command::Claimed {
                thread: &thread,
                root: &root,
                run: work.run.clone(),
            };
            let decision = decide(command, now)?;
            return put(rows, &thread, decision, now);
        };
        let bot: Bot = rows.need(thread.bot().as_str()).await?;
        let turn: Turn = rows.need(running.turn.as_str()).await?;
        let workers = rows.workers(&thread).await?;
        let device = rows.slots(SlotsOf::Device(running.device.clone())).await?;
        let ended = Ended {
            step: self.step,
            bot: &bot,
            thread: &thread,
            running,
            turn: &turn,
            conclusion,
        };
        let heard = self.listener.heard(ended).await?;
        let heard = heard.as_ref();
        let report = report(conclusion, heard, running);
        let rules = asked(rows, &report, &work.owner, bot.id()).await?;
        let nothing = Offered {
            providers: Vec::new(),
            replaces: None,
            limits: Limits::DEFAULT,
            basis: Vec::new(),
        };
        let offered = match heard {
            Some(Heard::Ended { offered, .. }) => offered,
            Some(Heard::NotStarted { .. }) | None => &nothing,
        };
        let touched = Touched::by(rows, &report, &thread).await?;
        // Only what the Bot does by itself depends on these rows, and the end of a run must not
        // fail for more.
        if !touched.nothing {
            still(store, tenant, &offered.basis).await?;
            rows.depend_on(&offered.basis);
        }
        let reach = Reach {
            threads: &touched.threads,
            reacted: &touched.reacted,
            routines: &touched.routines,
            open_routines: touched.open_routines.as_ref(),
            active: touched.active,
            providers: &offered.providers,
            replaces: offered.replaces.as_ref(),
            limits: &offered.limits,
        };
        if matches!(
            &report,
            Report::Ended {
                outcome: Outcome::Succeeded {
                    working_state: Some(_),
                    ..
                },
                ..
            }
        ) {
            rows.read::<WorkingStateRow>(thread.id().as_str()).await?;
        }
        let command = Command::End {
            bot: &bot,
            thread: &thread,
            root: &root,
            workers: &workers,
            device: &device,
            run: work.run.clone(),
            turn: &turn,
            owner: &work.owner,
            rules: &rules,
            reach: &reach,
            report,
        };
        let decision = decide(command, now)?;
        if let Decision::Commit { rows: made, .. } = &decision
            && made.iter().any(|row| matches!(row, Row::TurnEnd(_)))
        {
            let text = match heard {
                Some(Heard::Ended { text, .. }) => text.as_deref(),
                Some(Heard::NotStarted { .. }) | None => None,
            };
            // Only the output projection can lose lead status. The recorded request, answer,
            // and the authority of any actions remain those of the original turn.
            let mut output = std::borrow::Cow::Borrowed(&turn);
            if thread.is_main()
                && matches!(turn.audience, Audience::Coordinated { is_lead: true })
                && text.is_some_and(|t| !t.trim().is_empty())
                && made.iter().any(|row| {
                    matches!(row, Row::TurnEnd(end)
                    if end.turn == turn.id && matches!(end.ending, rules::Ending::Succeeded { .. }))
                })
            {
                match self.listener.lead_answer(ended, made).await? {
                    LeadAnswer::Publish(changes) => rows.add(changes),
                    LeadAnswer::EvidenceOnly => {
                        output.to_mut().audience = Audience::Coordinated { is_lead: false };
                    }
                }
            }
            let turn = output.as_ref();
            rows.add(
                self.listener
                    .beside(Ended { turn, ..ended }, heard, made)
                    .await?,
            );
            let outbox_rows = outbox::sync_turn_end(outbox::TurnEndSync {
                store,
                tenant,
                before_thread: &thread,
                turn,
                owner: &work.owner,
                text,
                made,
                now,
            })
            .await?;
            rows.add(outbox_rows);
        }
        put(rows, &thread, decision, now)
    }
}

/// Lets a run without a thread take the room of its device while it is there. It never waits for
/// room: the product decides when it submits one.
async fn hold(rows: &mut Rows<'_>, run: &Run) -> Result<(), Error> {
    let offered = run.attempts().next().is_some();
    if !offered && run.conclusion().is_none() {
        return Ok(());
    }
    let device = run.submission().installation.clone();
    // The end of a turn can have changed the same row.
    let slots = rows.slots(SlotsOf::Device(device)).await?;
    let next = if run.conclusion().is_some() {
        Some(slots.free(run.id().clone()))
    } else {
        slots.take(run.id().clone(), usize::MAX)
    };
    // The end always writes the row, see `Rows::wait`.
    match next {
        Some(next) if next != slots || run.conclusion().is_some() => Ok(rows.replace(&next)?),
        Some(_) | None => Ok(()),
    }
}

/// The end of a run starts no other one.
fn put(rows: &mut Rows<'_>, thread: &Thread, decision: Decision, now: u64) -> Result<(), Error> {
    if let Decision::Commit {
        rows: changed,
        effects,
        ..
    } = decision
    {
        rows.decided(Some(thread), changed, effects, now)?;
    }
    Ok(())
}

/// What the Bot does by itself with a result can change these.
struct Touched {
    nothing: bool,
    threads: Vec<Thread>,
    reacted: Vec<Reacted>,
    routines: Vec<Routine>,
    open_routines: Option<OpenRoutines>,
    /// No more than [`ACTIVE_THREADS_MAX`](rules::ACTIVE_THREADS_MAX) are counted.
    active: usize,
}

impl Touched {
    async fn by(rows: &mut Rows<'_>, report: &Report, own: &Thread) -> Result<Self, Error> {
        let deeds = match report {
            Report::Ended {
                outcome: Outcome::Succeeded { deeds, .. },
                ..
            } => &deeds[..],
            Report::Ended { .. } | Report::NotStarted { .. } => &[],
        };
        let (mut named, mut to, mut opens) = (BTreeSet::new(), BTreeSet::new(), false);
        let (mut edited, mut plans) = (BTreeSet::new(), false);
        for deed in deeds {
            match deed {
                Deed::Open { thread, turn, .. } => {
                    queue(thread)?;
                    rows.new_row::<Thread>(thread.as_str()).await?;
                    rows.new_row::<Turn>(turn.as_str()).await?;
                    opens = true;
                }
                Deed::Message { thread, turn, .. } | Deed::Forward { thread, turn, .. } => {
                    rows.new_row::<Turn>(turn.as_str()).await?;
                    named.insert(thread);
                }
                Deed::React { turn, .. } => _ = to.insert(turn),
                Deed::Continue { turn, .. } => rows.new_row::<Turn>(turn.as_str()).await?,
                Deed::Rename { thread, .. } | Deed::Retarget { thread, .. } => {
                    named.insert(thread);
                }
                Deed::Plan { thread, .. } => {
                    queue(thread)?;
                    rows.new_row::<Thread>(thread.as_str()).await?;
                    rows.new_row::<Routine>(thread.as_str()).await?;
                    plans = true;
                }
                Deed::EditRoutine { thread, .. } => {
                    edited.insert(thread);
                }
            }
        }
        let mut routines = Vec::new();
        for id in &edited {
            routines.extend(rows.read(id.as_str()).await?);
        }
        let open_routines = if plans || !edited.is_empty() {
            rows.read(own.bot().as_str()).await?
        } else {
            None
        };
        let mut threads = Vec::new();
        for id in named {
            if id == own.id() {
                threads.push(own.clone());
            } else {
                threads.extend(rows.read(id.as_str()).await?);
            }
        }
        let mut reacted = Vec::new();
        for id in to {
            if let Some(turn) = rows.read(id.as_str()).await? {
                let reactions = rows.read(id.as_str()).await?;
                reacted.push(Reacted { turn, reactions });
            }
        }
        let active = if opens {
            rows.count_active(own.bot()).await?
        } else {
            0
        };
        Ok(Self {
            nothing: deeds.is_empty(),
            threads,
            reacted,
            routines,
            open_routines,
            active,
        })
    }
}

/// Looks up what a result asks for: the new names, and the rules for its actions.
async fn asked(
    rows: &mut Rows<'_>,
    report: &Report,
    owner: &PersonId,
    bot: &BotId,
) -> Result<Vec<Rule>, StoreError> {
    let mut rules = Vec::new();
    let Report::Ended {
        outcome: Outcome::Succeeded { asks, .. },
        ..
    } = report
    else {
        return Ok(rules);
    };
    let mut actions = BTreeSet::new();
    for ask in asks {
        match ask {
            NewAsk::Question { id, .. } => rows.new_row::<Question>(id.as_str()).await?,
            NewAsk::Rule { id, .. } => rows.new_row::<Card>(id.as_str()).await?,
            NewAsk::Action { id, action, .. } => {
                rows.new_row::<Card>(id.as_str()).await?;
                actions.insert((action.kind.action.as_str(), action.target.connection()));
            }
        }
    }
    for (action, connection) in actions {
        for scope in [Scope::Bot(bot.clone()), Scope::All] {
            rules.extend(
                rows.read(&rule_key(owner, &scope, action, connection))
                    .await?,
            );
        }
    }
    Ok(rules)
}

/// What the end of a run means for its turn.
fn report(conclusion: &Conclusion, heard: Option<&Heard>, running: &Running) -> Report {
    let (mut said, mut session, mut used, mut memory_changed) = (None, None, None, Vec::new());
    match heard.cloned() {
        Some(Heard::NotStarted { session_lost }) => {
            if matches!(conclusion, Conclusion::Declined { .. }) {
                return Report::NotStarted { session_lost };
            }
        }
        Some(Heard::Ended {
            outcome,
            session: of,
            used: usage,
            memory_changed: files,
            text: _,
            unfit: _,
            offered: _,
        }) => (said, session, used, memory_changed) = (Some(outcome), of, usage, files),
        None => {}
    }
    let outcome = match conclusion {
        Conclusion::Completed { .. } => said.unwrap_or(Outcome::Failed(Failure::NoResult)),
        Conclusion::Failed { reason } => match said {
            Some(Outcome::Failed(failure)) => Outcome::Failed(failure),
            Some(Outcome::Succeeded { .. } | Outcome::Cancelled) | None => {
                Outcome::Failed(Failure::Run {
                    class: "unknown".into(),
                    reason: Some(reason.clone()),
                })
            }
        },
        Conclusion::Declined { .. } => Outcome::Failed(Failure::Declined),
        Conclusion::Expired => Outcome::Failed(Failure::Expired),
        Conclusion::Cancelled { .. } => Outcome::Cancelled,
    };
    // A device that worked and did not say how much still used the time.
    let worked = running.claimed_at.map(|_| Usage {
        ms: None,
        tokens: 0,
    });
    Report::Ended {
        outcome,
        session,
        used: used.or(worked),
        memory_changed,
    }
}
