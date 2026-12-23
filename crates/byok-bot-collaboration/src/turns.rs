//! Runs the turns of Bots: from a message of the owner to the answer in its thread.
//!
//! [`Turns::runs`] is what the rest of a Host has to use for every run, also for those that belong
//! to no Bot. A run that ends there ends its turn in the same commit, whoever ended it.
//!
//! The product owns the clock, as with [`Runs`]: it calls [`Turns::advance`] at
//! [`Turns::next_wake`], and after a pause when something failed. Everything that waits to be done
//! is a row with a time, so a new process goes on where another one died.

mod ear;

pub use ear::{Answer, Profile};

use crate::content::{self, Model, message, name};
use crate::rules::{
    Account, Ask, Coalesce, Effect, Ending, Full, Limits, Live, Message, Plan, QuotaNow, Refusal,
    Reply, Setup, Source, Thread, Title, Turn,
};
use crate::store::rows::change;
use crate::store::{Bots, Call, Error, Find, Intent, Request, Start, Started};
use crate::{BotId, PersonId, ThreadId, TurnId};
use async_trait::async_trait;
use byok_host::runs::Runs;
use byok_kernel::{InstallationId, RunId, TenantId};
use byok_store::StoreError;
use byok_store::blobs::BlobStore;
use byok_store::runs::{RowCheck, RunError, RunStore, WakingRow, write_rows};
use byok_wire::v9::UniqueList;
use byok_wire::v9::common::ToolsetId;
use byok_wire::v9::offer::{EgressPolicy, ExecutionTarget};
use ear::{Context, Ear, Told};
use std::fmt;
use std::sync::{Arc, Mutex, PoisonError};

const PAGE: u32 = 64;
/// How long something waits that cannot happen now for a reason that no row tells.
const LATER_MS: u64 = 60 * 60 * 1000;

/// What a product decides about its Bots.
#[async_trait]
pub trait Product: Send + Sync {
    /// Where the next turn of a thread runs. [`Thread::provider`] is the model that the thread
    /// keeps, and [`Thread::account`] the sign-in that can go on with its session.
    async fn place(&self, tenant: &TenantId, thread: &Thread) -> Result<Placed, StoreError>;

    /// What a Bot can choose from when it gives work to a thread.
    async fn choice(&self, tenant: &TenantId, bot: &BotId) -> Result<Choice, StoreError>;
}

#[derive(Clone, Debug)]
pub enum Placed {
    At(Box<Place>),
    /// The owner has to change something first, and `reason` tells him what. After the change the
    /// product calls [`Turns::retry`].
    Nowhere {
        reason: String,
        /// See [`Call::basis`].
        basis: Vec<RowCheck>,
    },
}

#[derive(Clone, Debug)]
pub struct Place {
    pub device: InstallationId,
    pub device_limit: usize,
    pub provider: String,
    pub runtime: String,
    pub account: Account,
    /// See [`Setup::can_resume`].
    pub can_resume: bool,
    pub target: ExecutionTarget,
    pub toolsets: Option<UniqueList<ToolsetId, 1, 17>>,
    /// See [`Opening::tools_version`].
    pub tools_version: String,
    pub egress: EgressPolicy,
    pub limits: Limits,
    /// How long the device has to take the run.
    pub wait: u64,
    /// See [`Call::basis`].
    pub basis: Vec<RowCheck>,
}

#[derive(Clone, Debug, Default)]
pub struct Choice {
    pub models: Vec<Model>,
    /// They hold where the owner set nothing for the root.
    pub limits: Option<Limits>,
    /// See [`Call::basis`].
    pub basis: Vec<RowCheck>,
}

/// One thing that failed. It stays due.
#[derive(Debug, thiserror::Error)]
#[error("{what} of tenant {tenant}: {error}")]
pub struct Trouble {
    pub tenant: TenantId,
    pub what: String,
    pub error: Error,
}

#[derive(Clone)]
pub struct Turns {
    bots: Bots,
    runs: Runs,
    product: Arc<dyn Product>,
}

impl fmt::Debug for Turns {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Turns").finish_non_exhaustive()
    }
}

impl Turns {
    pub fn new(
        store: Arc<dyn RunStore>,
        blobs: Arc<dyn BlobStore>,
        product: Arc<dyn Product>,
    ) -> Self {
        let ear = Ear {
            product: product.clone(),
        };
        let runs = Runs::new(store, blobs, Arc::new(ear));
        Self {
            bots: Bots::new(runs.clone()),
            runs,
            product,
        }
    }

    pub fn runs(&self) -> &Runs {
        &self.runs
    }

    pub fn bots(&self) -> &Bots {
        &self.bots
    }

    /// Makes a Bot with its main thread. Repeating the call is safe.
    pub async fn create(
        &self,
        tenant: &TenantId,
        profile: &Profile,
        main: ThreadId,
        title: Title,
        now: u64,
    ) -> Result<(), Error> {
        // A crash after this leaves a profile that nothing uses, and a repetition goes on.
        match self.profile(tenant, &profile.bot).await? {
            Some(found) if found == *profile => {}
            Some(_) => return Err(Error::IdTaken),
            None => {
                let row = change(profile, None)?;
                let written = write_rows(self.runs.store(), tenant, Vec::new(), vec![row]);
                written.await?;
            }
        }
        let bot = profile.bot.clone();
        let key = format!("create/{bot}");
        let request = Request {
            digest: key.clone(),
            key,
        };
        let call = Call {
            request: Some(request),
            basis: Vec::new(),
            intent: Intent::CreateBot { bot, main, title },
        };
        self.bots.execute(tenant, &call, now).await?;
        Ok(())
    }

    pub async fn profile(
        &self,
        tenant: &TenantId,
        bot: &BotId,
    ) -> Result<Option<Profile>, StoreError> {
        self.bots.get(tenant, bot.as_str()).await
    }

    /// Takes a message of `by`, whom the Host has verified. Only the owner talks with a Bot.
    pub async fn say(
        &self,
        tenant: &TenantId,
        by: &PersonId,
        said: Said,
        now: u64,
    ) -> Result<Reply, Error> {
        let thread = self.bots.thread(tenant, &said.thread).await?;
        let thread = thread.ok_or(Error::NotFound)?;
        let profile = self.profile(tenant, thread.bot()).await?;
        // The owner of a Bot never changes, so nothing has to be checked at the commit.
        if profile.ok_or(Error::NotFound)?.owner != *by {
            return Err(Refusal::NotTheOwner.into());
        }
        let call = Call {
            request: Some(said.request),
            basis: Vec::new(),
            intent: Intent::Send {
                thread: said.thread,
                new: said.new,
                sender: by.to_string(),
                message: said.message,
                coalesce: Some(said.coalesce),
            },
        };
        self.bots.execute(tenant, &call, now).await
    }

    /// What was answered in a thread, the newest first.
    pub async fn answers(
        &self,
        tenant: &TenantId,
        thread: &ThreadId,
        limit: u32,
    ) -> Result<Vec<Answer>, StoreError> {
        ear::answers(self.runs.store(), tenant, thread, limit).await
    }

    /// The first time at which [`Self::advance`] has something to do. It can lie in the past.
    pub async fn next_wake(&self) -> Result<Option<u64>, StoreError> {
        let first = |rows: Vec<WakingRow>| rows.first().map(|row| row.at);
        let effects = self.bots.effects(None, 1).await?;
        let rooms = self.bots.rooms(None, 1).await?;
        let times = [
            self.runs.next_wake().await?,
            first(self.bots.due(u64::MAX, None, 1).await?),
            effects.first().map(|effect| effect.row.at),
            rooms.first().map(|room| room.row.at),
        ];
        Ok(times.into_iter().flatten().min())
    }

    /// Does what waits to be done, in all tenants. One thing that fails stops no other one.
    pub async fn advance(&self, now: u64) -> Result<Vec<Trouble>, StoreError> {
        let mut failed = Vec::new();
        for (due, error) in self.runs.advance(now).await? {
            failed.push(Trouble {
                tenant: due.tenant,
                what: format!("run {}", due.run),
                error: run_error(error),
            });
        }
        self.deliver(now, &mut failed).await?;
        self.fill_rooms(now, &mut failed).await?;
        self.wake_threads(now, &mut failed).await?;
        Ok(failed)
    }

    async fn deliver(&self, now: u64, failed: &mut Vec<Trouble>) -> Result<(), StoreError> {
        let mut last = None;
        loop {
            let page = self.bots.effects(last.as_ref(), PAGE).await?;
            let Some(end) = page.last() else {
                return Ok(());
            };
            last = Some(end.row.clone());
            for pending in page {
                let tenant = pending.row.tenant.clone();
                let mut done = Ok(());
                if let Ok(effect) = &pending.effect {
                    done = self.carry_out(&tenant, effect, now).await;
                    if done.is_ok() {
                        done = self.bots.done(&pending).await.map_err(Error::from);
                    }
                }
                if let Err(error) = done.and(pending.effect.map_err(Error::from)) {
                    failed.push(Trouble {
                        tenant,
                        what: format!("effect {}", pending.row.key),
                        error,
                    });
                }
            }
        }
    }

    /// Repeating it changes nothing.
    async fn carry_out(&self, tenant: &TenantId, effect: &Effect, now: u64) -> Result<(), Error> {
        match effect {
            Effect::CancelRun { run } => {
                let reason = "cancelled by the owner".into();
                match self.runs.cancel(tenant, run, reason, now).await {
                    // It has ended already, or it never was.
                    Ok(_) | Err(RunError::NotFound | RunError::Refused(_)) => Ok(()),
                    Err(error) => Err(run_error(error)),
                }
            }
            Effect::WithdrawWork { bot } => {
                let threads = self.threads(tenant, Find::WithWork(bot)).await?;
                for thread in threads {
                    match self.tell(tenant, Intent::Withdraw { thread }, now).await {
                        // It has no work any more.
                        Ok(_) | Err(Error::Refused(_)) => {}
                        Err(error) => return Err(error),
                    }
                }
                Ok(())
            }
            Effect::RetryBlocked { root } => {
                let threads = self.threads(tenant, Find::BlockedBy(root)).await?;
                for thread in threads {
                    self.start(tenant, &thread, now).await?;
                }
                Ok(())
            }
            // Wire v9 has no message for it, and a device removes old sessions by itself.
            Effect::Release { .. }
            // An action runs in the call that claimed it, which finds out at its end.
            | Effect::StopAction { .. }
            // It is a part of the commit and never comes here.
            | Effect::StartRun { .. } => Ok(()),
        }
    }

    async fn threads(
        &self,
        tenant: &TenantId,
        what: Find<'_>,
    ) -> Result<Vec<ThreadId>, StoreError> {
        let mut all = Vec::new();
        let mut last = None;
        loop {
            let page = self.bots.find(tenant, what, last.as_ref(), PAGE).await?;
            last = page.last().cloned();
            if last.is_none() {
                return Ok(all);
            }
            all.extend(page.into_iter().map(|(_, thread)| thread));
        }
    }

    async fn tell(&self, tenant: &TenantId, intent: Intent, now: u64) -> Result<Reply, Error> {
        let call = Call {
            request: None,
            basis: Vec::new(),
            intent,
        };
        self.bots.execute(tenant, &call, now).await
    }

    /// Gives free slots to the threads that wait for them, in the order in which they wait.
    async fn fill_rooms(&self, now: u64, failed: &mut Vec<Trouble>) -> Result<(), StoreError> {
        let mut last_room = None;
        loop {
            let rooms = self.bots.rooms(last_room.as_ref(), PAGE).await?;
            let Some(end) = rooms.last() else {
                return Ok(());
            };
            last_room = Some(end.row.clone());
            for room in rooms {
                let tenant = &room.row.tenant;
                let mut last = None;
                'room: loop {
                    let page = self.bots.waiting(&room, last.as_ref(), PAGE).await?;
                    last = page.last().cloned();
                    if last.is_none() {
                        break;
                    }
                    for (_, thread) in page {
                        match self.start(tenant, &thread, now).await {
                            // The device or the Bot is full again. A thread that waits for the
                            // home is the only one of its Bot that does.
                            Ok(Some(Full::Device | Full::Bot)) => break 'room,
                            Ok(Some(Full::Home) | None) => {}
                            Err(error) => failed.push(Trouble {
                                tenant: tenant.clone(),
                                what: format!("thread {thread}"),
                                error,
                            }),
                        }
                    }
                }
                self.bots.used(&room).await?;
            }
        }
    }

    async fn wake_threads(&self, now: u64, failed: &mut Vec<Trouble>) -> Result<(), StoreError> {
        let mut last = None;
        loop {
            let page = self.bots.due(now, last.as_ref(), PAGE).await?;
            last = page.last().cloned();
            if last.is_none() {
                return Ok(());
            }
            for row in page {
                if let Err(error) = self.wake(&row.tenant, &row.key, now).await {
                    failed.push(Trouble {
                        tenant: row.tenant,
                        what: format!("thread {}", row.key),
                        error,
                    });
                }
            }
        }
    }

    async fn wake(&self, tenant: &TenantId, thread: &str, now: u64) -> Result<(), Error> {
        let id = ThreadId::new(thread).map_err(|error| StoreError::Backend(error.into()))?;
        let Some(thread) = self.bots.thread(tenant, &id).await? else {
            return Ok(());
        };
        let mut waits = false;
        for ask in thread.asks() {
            let intent = match ask {
                Ask::Card { card, step } if step.ends_at() <= now => Intent::ExpireCard {
                    card: card.clone(),
                    new: new_turn(card.as_str())?,
                },
                Ask::Question {
                    question,
                    expires_at: Some(at),
                } if *at <= now => Intent::ExpireQuestion {
                    question: question.clone(),
                    new: new_turn(question.as_str())?,
                },
                Ask::Card { .. } | Ask::Question { .. } => continue,
            };
            waits |= self.expire(tenant, intent, now).await?;
        }
        let live = Live {
            quota: QuotaNow::Available,
            ..Live::default()
        };
        if thread.closes_at(&live).is_some_and(|at| at <= now) {
            let thread = id.clone();
            waits |= self
                .expire(tenant, Intent::CloseIdleThread { thread, live }, now)
                .await?;
        }
        if thread.next().is_some_and(|next| next.block.is_none()) {
            self.start(tenant, &id, now).await?;
        }
        if waits {
            let later = now.saturating_add(LATER_MS);
            self.bots.postpone(tenant, &id, now, later).await?;
        }
        Ok(())
    }

    /// `true` when it cannot happen now, for example because the Bot is stopped.
    async fn expire(&self, tenant: &TenantId, intent: Intent, now: u64) -> Result<bool, Error> {
        match self.tell(tenant, intent, now).await {
            Ok(_) => Ok(false),
            Err(Error::Refused(_)) => Ok(true),
            Err(error) => Err(error),
        }
    }

    /// Tries the blocked turns of a Bot again, after its owner changed something for them.
    pub async fn retry(&self, tenant: &TenantId, bot: &BotId, now: u64) -> Result<(), Error> {
        for thread in self.threads(tenant, Find::Blocked(bot)).await? {
            self.start(tenant, &thread, now).await?;
        }
        Ok(())
    }

    /// Starts the next turn of a thread, or lets it wait or blocks it. Says for what it waits.
    async fn start(
        &self,
        tenant: &TenantId,
        id: &ThreadId,
        now: u64,
    ) -> Result<Option<Full>, Error> {
        match self.try_start(tenant, id, now).await {
            // Somebody else changed the thread or the settings. What is left to do is still due.
            Err(
                Error::Outdated | Error::Refused(Refusal::ThreadBusy | Refusal::NothingToStart),
            ) => Ok(None),
            done => done,
        }
    }

    async fn try_start(
        &self,
        tenant: &TenantId,
        id: &ThreadId,
        now: u64,
    ) -> Result<Option<Full>, Error> {
        let store = self.runs.store();
        let thread = self.bots.thread(tenant, id).await?;
        let thread = thread.ok_or(Error::NotFound)?;
        let Some(next) = thread.next() else {
            return Ok(None);
        };
        let turn = self.bots.turn(tenant, &next.turn).await?;
        let turn = turn.ok_or(Error::NotFound)?;
        let context = Context::load(store, tenant, &thread, &turn).await?;
        let block = async |reason: String, basis| {
            let intent = Intent::Block {
                thread: id.clone(),
                turn: turn.id.clone(),
                reason,
            };
            let call = Call {
                request: None,
                basis,
                intent,
            };
            self.bots.execute(tenant, &call, now).await?;
            Ok(None)
        };
        let Some(request) = context.request.clone().filter(|_| !has_images(&turn)) else {
            let reason = "this version of the Host cannot give this request to an agent";
            return block(reason.into(), Vec::new()).await;
        };
        let place = match self.product.place(tenant, &thread).await? {
            Placed::At(place) => *place,
            Placed::Nowhere { reason, basis } => return block(reason, basis).await,
        };
        let opening = context.opening(&place.target, &place.toolsets, place.tools_version);
        let envelope = context.envelope(place.egress)?;
        let digest = opening.digest(&envelope).map_err(backend)?;
        let (mut beside, mut state, mut knows) = (Vec::new(), None, false);
        if thread.is_main() {
            let now_state = ear::state(store, &*self.product, tenant, thread.bot()).await?;
            let told = Told {
                thread: id.clone(),
                turn: turn.id.clone(),
                state: content::digest_of(&now_state),
            };
            let (before, revision) = ear::load::<Told>(store, tenant, id.as_str()).await?;
            // Only a turn that ended well has certainly read its message.
            knows = before.is_some_and(|before| {
                let read = thread.last().is_some_and(|last| {
                    last.turn == before.turn && matches!(last.ending, Ending::Succeeded { .. })
                });
                read && before.state == told.state
            });
            beside.push(change(&told, revision)?);
            state = Some(now_state);
        }
        let start = Start {
            thread: id.clone(),
            turn: turn.id.clone(),
            run: RunId::new(name(turn.id.as_str(), "run", 0)).map_err(backend)?,
            owner: context.profile.owner.clone(),
            setup: Setup {
                provider: place.provider,
                runtime: place.runtime,
                account: place.account,
                opening: digest,
                can_resume: place.can_resume,
            },
            device: place.device,
            device_limit: place.device_limit,
            limits: place.limits,
            wait: place.wait,
            basis: place.basis,
            beside,
        };
        // Trying again would not help, so the owner has to know.
        let unfit = Mutex::new(None);
        let offer = |plan: &Plan| {
            let fresh = matches!(plan, Plan::Fresh { .. });
            let state = state.as_ref().filter(|_| fresh || !knows);
            let text = message(&request, state, &context.refused);
            let offer = opening.offer(plan, &context.earlier, &text, &envelope);
            offer.map_err(|error| {
                *unfit.lock().unwrap_or_else(PoisonError::into_inner) = Some(error.to_string());
                backend(error)
            })
        };
        let started = self.bots.start(tenant, &start, &offer, now).await;
        if let Some(reason) = unfit.into_inner().unwrap_or_else(PoisonError::into_inner) {
            return block(reason, start.basis).await;
        }
        match started? {
            Started::Waits(full) => Ok(Some(full)),
            Started::Run | Started::Nothing => Ok(None),
        }
    }
}

fn backend(error: impl std::error::Error + Send + Sync + 'static) -> StoreError {
    StoreError::Backend(error.into())
}

fn run_error(error: RunError) -> Error {
    match error {
        RunError::NotFound => Error::NotFound,
        RunError::IdReused => Error::IdTaken,
        RunError::Refused(refusal) => refusal.into(),
        RunError::JoinRefused(never) => match never {},
        RunError::Store(error) => error.into(),
    }
}

fn new_turn(ends: &str) -> Result<TurnId, StoreError> {
    TurnId::new(name(ends, "end", 0)).map_err(backend)
}

fn has_images(turn: &Turn) -> bool {
    match &turn.source {
        Source::Owner { messages, .. } => messages.iter().any(|it| !it.images.is_empty()),
        Source::Event { .. }
        | Source::Bot { .. }
        | Source::Answer { .. }
        | Source::Action { .. } => false,
    }
}

/// A message of a person.
#[derive(Clone, Debug)]
pub struct Said {
    pub thread: ThreadId,
    /// The turn that answers it, unless it joins another one.
    pub new: TurnId,
    pub message: Message,
    pub request: Request,
    pub coalesce: Coalesce,
}
