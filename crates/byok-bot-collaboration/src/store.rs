//! Bot collaboration in a store, one row for each Bot, thread and turn.
//!
//! [`Bots`] loads the rows that a command of [`rules`](crate::rules) reads, and commits the
//! decision once: its rows, its effects, the receipt of the request, and the run that starts or
//! ends. After a lost race it reads and decides again. Every method may be repeated after a lost
//! answer. The number of rows that it reads and writes does not depend on the history.
//!
//! Every step of a run goes through [`Bots::step`], also a run that no thread asked for: only there
//! a turn ends together with its run.

mod rows;

pub use rows::Find;

use crate::rules::{
    self, Authority, Bot, Choice, Coalesce, Command, Decision, Effect, Failure, Limits, Live,
    Message, Outcome, Plan, Receipt, Refusal, Reply, Report, Room, Root, Running, Setup, SlotsOf,
    Standing, Thread, Title, Turn, TurnEnd, Usage, decide, decide_once,
};
use crate::{BotId, PersonId, ThreadId, TurnId};
use async_trait::async_trait;
use byok_kernel::attempt;
use byok_kernel::run::{self, Change, Conclusion, Home, Retry, Run, Submission};
use byok_kernel::{AgentId, InstallationId, Lane, RunId, TenantId};
use byok_store::runs::{
    Join, JoinError, Joined, RowCheck, RunError, RunStore, Step, WakingRow, apply, write_rows,
};
use byok_store::{Applied, StoreError};
use rows::{Begin, Outgoing, Record, Rows, Work, change, decode};
use std::fmt;
use std::sync::{Arc, Mutex, PoisonError};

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
    #[error(transparent)]
    Refused(#[from] Refusal),
    #[error(transparent)]
    Run(#[from] run::Refusal),
    #[error(transparent)]
    Store(#[from] StoreError),
}

impl From<RunError<Self>> for Error {
    fn from(error: RunError<Self>) -> Self {
        match error {
            RunError::NotFound => Self::NotFound,
            RunError::IdReused => Self::IdTaken,
            RunError::Refused(refusal) => refusal.into(),
            RunError::JoinRefused(error) => error,
            RunError::Store(error) => error.into(),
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
    pub intent: Intent,
}

/// See [`rules::Request`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Request {
    pub key: String,
    /// Without the ids that the Host makes for this request: a repetition has others.
    pub digest: String,
}

/// A [`Command`] with the ids of its rows. The runs of a thread change with [`Bots::start`] and
/// [`Bots::step`] instead.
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
    OpenThread {
        bot: BotId,
        id: ThreadId,
        routine: bool,
        title: Title,
        provider: Option<String>,
    },
    Send {
        thread: ThreadId,
        new: TurnId,
        sender: String,
        message: Message,
        coalesce: Option<Coalesce>,
    },
    Trigger {
        thread: ThreadId,
        new: TurnId,
        request: String,
        authority: Authority,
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
    pub device: InstallationId,
    pub device_limit: usize,
    /// They hold where the owner set nothing for the root.
    pub limits: Limits,
    /// See [`Submission::wait`].
    pub wait: u64,
    /// See [`Call::basis`].
    pub basis: Vec<RowCheck>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Started {
    /// The run of this call exists.
    Run,
    /// The thread changed instead: its turn is blocked or waits for a slot, or its Bot stopped.
    Nothing,
}

/// What a device said about a run that this step ends, as the Host understood it. How the run ended
/// is the business of the kernel. This adds what the kernel does not know.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Heard {
    Ended {
        /// It counts for a run that completed. For one that failed, only a failure counts.
        outcome: Outcome,
        session: Option<String>,
        used: Option<Usage>,
        memory_changed: Vec<String>,
    },
    /// The device declined because it does not have the session any more. The turn runs again, with
    /// a new session, as this run.
    SessionLost {
        retry: RunId,
        /// The content of the new run. It has to tell what the lost session knew.
        request: String,
        wait: u64,
    },
}

/// An effect that nobody has carried out yet.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Pending {
    /// Its place in the order of [`Bots::effects`].
    pub row: WakingRow,
    pub effect: Effect,
    revision: u64,
}

#[derive(Clone)]
pub struct Bots {
    store: Arc<dyn RunStore>,
}

impl fmt::Debug for Bots {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Bots").finish_non_exhaustive()
    }
}

impl Bots {
    pub fn new(store: Arc<dyn RunStore>) -> Self {
        Self { store }
    }

    async fn get<T: Record>(&self, tenant: &TenantId, key: &str) -> Result<Option<T>, StoreError> {
        let row = self.store.load_row(tenant, T::AREA, key).await?;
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

    /// Threads in the order of their index, after the last one of an earlier page. A thread that
    /// changed in between may be missing or come again.
    pub async fn find(
        &self,
        tenant: &TenantId,
        what: Find<'_>,
        after: Option<&(u64, ThreadId)>,
        limit: u32,
    ) -> Result<Vec<(u64, ThreadId)>, StoreError> {
        let (index, group) = what.index();
        let after = after.map(|(at, thread)| (*at, thread.to_string()));
        let found = self
            .store
            .places(tenant, Thread::AREA, index, group, after.as_ref(), limit)
            .await?;
        let named = found.into_iter().map(|(at, key)| {
            let thread = ThreadId::new(key).map_err(|error| StoreError::Backend(error.into()))?;
            Ok((at, thread))
        });
        named.collect()
    }

    /// Threads of all tenants that can close by themselves, by their time. The key of a row is the
    /// id of the thread. Whether one closes now depends also on [`Live`], so a thread stays here
    /// until [`Intent::CloseIdleThread`] closes it or it gets work.
    pub async fn closing(
        &self,
        until: u64,
        after: Option<&WakingRow>,
        limit: u32,
    ) -> Result<Vec<WakingRow>, StoreError> {
        self.store
            .waking_rows(Thread::AREA, until, after, limit)
            .await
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
        for row in self.store.waking_rows(area, u64::MAX, after, limit).await? {
            let found = self.store.load_row(&row.tenant, area, &row.key).await?;
            let Some(found) = found else { continue };
            let Outgoing {
                effect,
                waits_since,
                ..
            } = decode(&found.value)?;
            if waits_since.is_some() {
                effects.push(Pending {
                    row,
                    effect,
                    revision: found.revision,
                });
            }
        }
        Ok(effects)
    }

    /// Notes that an effect was carried out. Until then [`Self::effects`] lists it.
    pub async fn done(&self, pending: &Pending) -> Result<(), StoreError> {
        let done = Outgoing {
            key: pending.row.key.clone(),
            effect: pending.effect.clone(),
            waits_since: None,
        };
        let row = change(&done, Some(pending.revision))?;
        match write_rows(&*self.store, &pending.row.tenant, Vec::new(), vec![row]).await {
            // Nothing else changes this row, so somebody else has noted it.
            Ok(()) | Err(StoreError::Conflict) => Ok(()),
            Err(error) => Err(error),
        }
    }

    pub async fn execute(&self, tenant: &TenantId, call: &Call, now: u64) -> Result<Reply, Error> {
        for _ in 0..MAX_CONFLICTS {
            let mut rows = Rows::new(&*self.store, tenant);
            let loaded = Loaded::of(&mut rows, &call.intent, now).await?;
            // This is the last read. Whoever answered the same request wrote its receipt together
            // with the rows above, so what it changed there never looks like somebody else's work.
            let receipt = match &call.request {
                Some(request) => rows.read::<Receipt>(&request.key).await?,
                None => None,
            };
            if receipt.is_none() {
                if loaded.taken {
                    return Err(Error::IdTaken);
                }
                self.still(tenant, &call.basis).await?;
            }
            let command = loaded.command(&call.intent)?;
            let decision = match &call.request {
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
            rows.decided(changed, effects, now)?;
            if self.write(tenant, rows.finish(&call.basis)).await? {
                return Ok(reply);
            }
        }
        Err(StoreError::Conflict.into())
    }

    /// Starts the next turn of a thread in the commit that submits its run. A refusal writes
    /// nothing, so a turn without room takes no slot and stays in [`Self::find`]. `request` makes
    /// the content of the run, once it is certain which session the run gets.
    pub async fn start(
        &self,
        tenant: &TenantId,
        start: &Start,
        request: &(dyn Fn(&Plan) -> String + Send + Sync),
        now: u64,
    ) -> Result<Started, Error> {
        for _ in 0..MAX_CONFLICTS {
            let mut rows = Rows::new(&*self.store, tenant);
            let thread: Thread = rows.need(start.thread.as_str()).await?;
            // The run is read after its thread: see the receipt in `execute`.
            if let Some(work) = rows.read::<Work>(start.run.as_str()).await? {
                let same = work.thread == start.thread && work.turn == start.turn;
                return if same {
                    Ok(Started::Run)
                } else {
                    Err(Error::IdTaken)
                };
            }
            self.still(tenant, &start.basis).await?;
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
            let submission = submission(&thread, &start.device, &start.run, start.wait)?;
            let queue = self.store.queue(tenant, &submission.queue_key()).await?;
            let queue_taken = queue.is_some_and(|queue| queue.value.holder.is_some());
            if queue_taken && !thread.is_main() {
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
                room: Room {
                    workers: &workers,
                    device: &device,
                    device_limit: start.device_limit,
                    home_taken: queue_taken,
                },
                limits: &start.limits,
            };
            let Decision::Commit {
                rows: changed,
                effects,
                ..
            } = decide(command, now)?
            else {
                return Ok(Started::Nothing);
            };
            let Some(begin) = rows.decided(changed, effects, now)? else {
                if self.write(tenant, rows.finish(&start.basis)).await? {
                    return Ok(Started::Nothing);
                }
                continue;
            };
            let request = request(&begin.session);
            rows.put(&begin.work(&thread, &start.owner))?;
            let join = Prepared(Mutex::new(Some(rows.finish(&start.basis))));
            let step = Step::Submit(submission, request);
            match apply(&*self.store, tenant, step, now, &join).await {
                Ok(Applied::Committed) => return Ok(Started::Run),
                // The run exists without a turn, so it is not one of a thread.
                Ok(Applied::Replayed) | Err(RunError::IdReused) => return Err(Error::IdTaken),
                Err(RunError::JoinRefused(Outrun)) => {}
                Err(RunError::NotFound) => return Err(Error::NotFound),
                Err(RunError::Refused(refusal)) => return Err(refusal.into()),
                Err(RunError::Store(error)) => return Err(error.into()),
            }
        }
        Err(StoreError::Conflict.into())
    }

    /// Takes one step of any run, together with what follows from it for the turn of the run.
    /// `heard` counts only when this step ends the run. A step that submits belongs to a product;
    /// the runs of threads come from [`Self::start`].
    pub async fn step(
        &self,
        tenant: &TenantId,
        step: Step,
        heard: Option<Heard>,
        now: u64,
    ) -> Result<Applied, Error> {
        let join = Follow {
            store: &*self.store,
            tenant,
            claims: matches!(step, Step::Report(_, attempt::Command::Claim { .. })),
            heard,
            now,
        };
        Ok(apply(&*self.store, tenant, step, now, &join).await?)
    }

    async fn still(&self, tenant: &TenantId, basis: &[RowCheck]) -> Result<(), Error> {
        for check in basis {
            let row = self.store.load_row(tenant, &check.area, &check.key).await?;
            if row.is_none_or(|row| row.revision != check.revision) {
                return Err(Error::Outdated);
            }
        }
        Ok(())
    }

    /// `false` after a lost race.
    async fn write(&self, tenant: &TenantId, joined: Joined) -> Result<bool, StoreError> {
        match write_rows(&*self.store, tenant, joined.checks, joined.rows).await {
            Ok(()) => Ok(true),
            Err(StoreError::Conflict) => Ok(false),
            Err(error) => Err(error),
        }
    }
}

/// The rows that an [`Intent`] is about.
#[derive(Default)]
struct Loaded {
    bot: Option<Bot>,
    thread: Option<Thread>,
    joinable: Option<Turn>,
    root: Option<Root>,
    /// A row with the new id exists.
    taken: bool,
}

impl Loaded {
    async fn of(rows: &mut Rows<'_>, intent: &Intent, now: u64) -> Result<Self, Error> {
        let mut loaded = Self::default();
        match intent {
            Intent::CreateBot { bot, main, .. } => {
                queue(main)?;
                loaded.taken = rows.read::<Bot>(bot.as_str()).await?.is_some()
                    || rows.read::<Thread>(main.as_str()).await?.is_some();
            }
            Intent::SetStanding { bot, .. } => loaded.bot = rows.read(bot.as_str()).await?,
            Intent::OpenThread { bot, id, .. } => {
                queue(id)?;
                loaded.bot = rows.read(bot.as_str()).await?;
                loaded.taken = rows.read::<Thread>(id.as_str()).await?.is_some();
            }
            Intent::Send {
                thread,
                new,
                coalesce,
                ..
            } => {
                loaded.with_bot(rows, thread).await?;
                loaded.taken = rows.read::<Turn>(new.as_str()).await?.is_some();
                let thread = loaded.thread.as_ref().filter(|_| coalesce.is_some());
                if let Some(turn) = thread.and_then(|thread| thread.joinable(now)) {
                    loaded.joinable = rows.read(turn.as_str()).await?;
                }
            }
            Intent::Trigger { thread, new, .. } => {
                loaded.with_bot(rows, thread).await?;
                loaded.taken = rows.read::<Turn>(new.as_str()).await?.is_some();
            }
            Intent::Withdraw { thread } => loaded.with_bot(rows, thread).await?,
            Intent::Block { thread, .. }
            | Intent::CancelTurn { thread, .. }
            | Intent::CloseThread { thread, .. }
            | Intent::CloseIdleThread { thread, .. }
            | Intent::ReopenThread { thread }
            | Intent::RenameThread { thread, .. }
            | Intent::ViewThread { thread, .. }
            | Intent::ReviewThread { thread, .. } => {
                loaded.thread = rows.read(thread.as_str()).await?;
            }
            Intent::SetLimits { root, .. } => loaded.root = rows.read(root.as_str()).await?,
        }
        Ok(loaded)
    }

    async fn with_bot(&mut self, rows: &mut Rows<'_>, thread: &ThreadId) -> Result<(), Error> {
        let thread: Thread = rows.need(thread.as_str()).await?;
        self.bot = rows.read(thread.bot().as_str()).await?;
        self.thread = Some(thread);
        Ok(())
    }

    fn command<'a>(&'a self, intent: &'a Intent) -> Result<Command<'a>, Error> {
        let the_bot = || self.bot.as_ref().ok_or(Error::NotFound);
        let the_thread = || self.thread.as_ref().ok_or(Error::NotFound);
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
            Intent::OpenThread {
                id,
                routine,
                title,
                provider,
                ..
            } => Command::OpenThread {
                bot: the_bot()?,
                id: id.clone(),
                routine: *routine,
                title: title.clone(),
                provider: provider.clone(),
            },
            Intent::Send {
                new,
                sender,
                message,
                coalesce,
                ..
            } => Command::Send {
                bot: the_bot()?,
                thread: the_thread()?,
                joinable: self.joinable.as_ref(),
                new: new.clone(),
                sender: sender.clone(),
                message: message.clone(),
                coalesce: coalesce.as_ref(),
            },
            Intent::Trigger {
                new,
                request,
                authority,
                ..
            } => Command::Trigger {
                bot: the_bot()?,
                thread: the_thread()?,
                new: new.clone(),
                request: request.clone(),
                authority: *authority,
            },
            Intent::Withdraw { .. } => Command::Withdraw {
                bot: the_bot()?,
                thread: the_thread()?,
            },
            Intent::Block { turn, reason, .. } => Command::Block {
                thread: the_thread()?,
                turn: turn.clone(),
                reason: reason.clone(),
            },
            Intent::CancelTurn { turn, .. } => Command::CancelTurn {
                thread: the_thread()?,
                turn: turn.clone(),
            },
            Intent::CloseThread { routine_active, .. } => Command::CloseThread {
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
        })
    }
}

/// The queue of the runs of a thread that only read the home.
fn queue(thread: &ThreadId) -> Result<Lane, Error> {
    Lane::new(thread.as_str()).map_err(|_| Error::InvalidId)
}

/// The main thread writes in the home of its Bot. The others only read it, each in a lane of its
/// own, and the queue does not repeat them: a device that has no room for a reader means that the
/// slots were counted wrong, and that does not pass by waiting.
fn submission(
    thread: &Thread,
    device: &InstallationId,
    run: &RunId,
    wait: u64,
) -> Result<Submission, Error> {
    let (home, retry) = if thread.is_main() {
        (Home::Writer, Retry::default())
    } else {
        let (lane, delays, failures) = (queue(thread.id())?, Vec::new(), false);
        (Home::Reader { lane }, Retry { delays, failures })
    };
    Ok(Submission {
        id: run.clone(),
        installation: device.clone(),
        agent: AgentId::new(thread.bot().as_str()).map_err(|_| Error::InvalidId)?,
        home,
        wait,
        retry,
    })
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
struct Prepared(Mutex<Option<Joined>>);

struct Outrun;

#[async_trait]
impl Join for Prepared {
    type Refusal = Outrun;

    async fn join(&self, change: &Change) -> Result<Joined, JoinError<Outrun>> {
        let rows = self.0.lock().unwrap_or_else(PoisonError::into_inner).take();
        let waits = change.runs.iter().any(|run| run.queued_at().is_some());
        rows.filter(|_| !waits).ok_or(JoinError::Refused(Outrun))
    }
}

/// Tells a thread what happened to its run.
struct Follow<'a> {
    store: &'a dyn RunStore,
    tenant: &'a TenantId,
    /// The step is the claim of an attempt. The kernel accepted it, or this would not be asked.
    claims: bool,
    heard: Option<Heard>,
    now: u64,
}

#[async_trait]
impl Join for Follow<'_> {
    type Refusal = Error;

    async fn join(&self, change: &Change) -> Result<Joined, JoinError<Error>> {
        self.follow(change).await.map_err(JoinError::Refused)
    }
}

impl Follow<'_> {
    async fn follow(&self, change: &Change) -> Result<Joined, Error> {
        let told = |run: &&Run| self.claims || run.conclusion().is_some();
        // The other run of a change can only be the next one in the queue, which just starts.
        let Some(run) = change.runs.iter().find(told) else {
            return Ok(Joined::default());
        };
        let mut rows = Rows::new(self.store, self.tenant);
        let Some(work) = rows.read::<Work>(run.id().as_str()).await? else {
            return Ok(Joined::default());
        };
        let thread: Thread = rows.need(work.thread.as_str()).await?;
        let Some(running) = thread.running().filter(|it| it.run == *run.id()) else {
            return Ok(Joined::default());
        };
        let root: Root = rows.need(running.root.as_str()).await?;
        let Some(conclusion) = run.conclusion() else {
            let command = Command::Claimed {
                thread: &thread,
                root: &root,
                run: work.run.clone(),
            };
            return self.finish(rows, &thread, &work.owner, decide(command, self.now)?);
        };
        let bot: Bot = rows.need(thread.bot().as_str()).await?;
        let turn: Turn = rows.need(running.turn.as_str()).await?;
        let workers = rows.workers(&thread).await?;
        let device = rows.slots(SlotsOf::Device(running.device.clone())).await?;
        let command = Command::End {
            bot: &bot,
            thread: &thread,
            root: &root,
            workers: &workers,
            device: &device,
            run: work.run.clone(),
            turn: &turn,
            owner: &work.owner,
            rules: &[],
            report: report(conclusion, self.heard.as_ref(), running),
        };
        self.finish(rows, &thread, &work.owner, decide(command, self.now)?)
    }

    fn finish(
        &self,
        mut rows: Rows<'_>,
        thread: &Thread,
        owner: &PersonId,
        decision: Decision,
    ) -> Result<Joined, Error> {
        let Decision::Commit {
            rows: changed,
            effects,
            ..
        } = decision
        else {
            return Ok(Joined::default());
        };
        let begin = rows.decided(changed, effects, self.now)?;
        let mut submissions = Vec::new();
        if let (Some(begin), Some(Heard::SessionLost { request, wait, .. }), Some(running)) =
            (begin, &self.heard, thread.running())
        {
            rows.put(&begin.work(thread, owner))?;
            let submission = submission(thread, &running.device, &begin.run, *wait)?;
            submissions.push((submission, request.clone()));
        }
        Ok(Joined {
            submissions,
            ..rows.finish(&[])
        })
    }
}

/// What the end of a run means for its turn.
fn report(conclusion: &Conclusion, heard: Option<&Heard>, running: &Running) -> Report {
    let (mut said, mut session, mut used, mut memory_changed) = (None, None, None, Vec::new());
    match heard.cloned() {
        Some(Heard::SessionLost { retry, .. }) => {
            let declined = matches!(conclusion, Conclusion::Declined { .. });
            if declined && matches!(running.session, Plan::Resume { .. }) {
                return Report::SessionLost { retry };
            }
        }
        Some(Heard::Ended {
            outcome,
            session: of,
            used: usage,
            memory_changed: files,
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
