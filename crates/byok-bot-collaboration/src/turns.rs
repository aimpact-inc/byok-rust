//! Runs the turns of Bots: from a message of the owner to the answer in its thread.
//!
//! [`Turns::runs`] is what the rest of a Host has to use for every run, also for those that belong
//! to no Bot. A run that ends there ends its turn in the same commit, whoever ended it.
//!
//! The product owns the clock, as with [`Runs`]: it calls [`Turns::advance`] at
//! [`Turns::next_wake`], and after a pause when something failed. Everything that waits to be done
//! is a row with a time, so a new process goes on where another one died. [`Turns::actions`] have a
//! clock of their own, because a look at another system can take half a minute.

mod acts;
mod ear;

pub use acts::Approved;
pub use ear::{Answer, Profile};

use crate::content::{self, Account, Model, name};
use crate::routine;
use crate::rules::{
    Account as SignIn, Ask, Coalesce, Effect, Ending, Limits, Live, Message, Plan,
    ProviderAvailability, QuotaNow, Refusal, Replaced, Reply, Scope, Setup, Step, Thread, Title,
    Turn,
};
use crate::store::rows::{Record as _, change, load};
use crate::store::{
    Begun, Bots, Call, Error, Find, Intent, PassOn, Pending, Reader, Request, Start, agent,
};
use crate::{BotId, PersonId, ThreadId, TurnId};
use acts::{Cards, Stops};
use async_trait::async_trait;
use byok_host::extensions::{Actions, Registry};
use byok_host::http::Environment;
use byok_host::runs::{Home, HomeError, Runs, fits};
use byok_kernel::retention::Keep;
use byok_kernel::{InstallationId, RunId, TenantId};
use byok_store::StoreError;
use byok_store::actions::ActionStore;
use byok_store::blobs::BlobStore;
use byok_store::runs::{RowCheck, RunError, RunStore, WakingRow, write_rows};
use byok_wire::v9::UniqueList;
use byok_wire::v9::common::{SkillId, ToolsetId};
use byok_wire::v9::offer::{EgressPolicy, ExecutionTarget};
use ear::{Context, Ear, Told};
use std::collections::BTreeSet;
use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex, PoisonError};

const PAGE: u32 = 64;
const MAX_OUTDATED: usize = 4;
/// How long whoever takes an approved card has for the claim of its action.
const TAKE_MS: u64 = 60 * 1000;
/// [`Actions`] look for the end of an action themselves when its time is over. That end is worth more
/// than a card that says that nobody knows.
const GRACE_MS: u64 = 60 * 1000;
/// The pause before a device gets an introduction again that it refused. It ends a loop with a device
/// that refuses every one.
const ASK_AGAIN_MS: u64 = 60 * 1000;
const DAY_MS: u64 = 24 * 60 * 60 * 1000;
/// How long something waits that cannot happen now for a reason that no row tells.
const LATER_MS: u64 = 60 * 60 * 1000;

/// What a product decides about its Bots.
#[async_trait]
pub trait Product: Send + Sync {
    /// Whether this particular main-thread placement may use the same tools as a task.
    /// Opt in only after the owner authorizes the selected executor for this role.
    /// Device consent and tool approvals still apply. Dreams and outside input stay read-only.
    fn main_uses_task_tools(&self, _place: &Place) -> bool {
        false
    }

    /// Whether the main thread is told of this other thread of its Bot: that it is there, what it
    /// is about and how its last turn ended. Say no where that must not come into an answer of the
    /// main thread. It keeps a thread out of the state of the Host and refuses nothing.
    fn main_hears_of(&self, _thread: &ThreadId) -> bool {
        true
    }

    /// Require one message in addition to the result document. The product must
    /// install its consumer when constructing Turns. Dreams never publish messages.
    async fn message_egress(
        &self,
        _tenant: &TenantId,
        _thread: &Thread,
        _turn: &Turn,
    ) -> Result<Option<byok_wire::v9::offer::MessageEgress>, StoreError> {
        Ok(None)
    }

    /// Select a scheduled dream's template and optional completed history together. `after`
    /// is the last turn covered by a successful dream, not the last one offered.
    async fn dream_placement(
        &self,
        tenant: &TenantId,
        thread: &Thread,
        _after: Option<&TurnId>,
    ) -> Result<crate::dream::DreamPlacement, StoreError> {
        self.place(tenant, thread).await.map(Into::into)
    }

    /// Called before publishing a successful coordinated main-thread answer. Products with
    /// mutable assignments return their conditional writes or withhold the answer. No external
    /// effects here: a write conflict repeats this decision against the latest assignment.
    async fn lead_answer(
        &self,
        _ended: crate::store::Ended<'_>,
        _made: &[crate::rules::Row],
    ) -> Result<crate::store::LeadAnswer, StoreError> {
        Ok(crate::store::LeadAnswer::Publish(Vec::new()))
    }

    /// Where the next turn of a thread runs. [`Thread::provider`] is the model that the thread
    /// keeps, and [`Thread::account`] the sign-in that can go on with its session.
    async fn place(&self, tenant: &TenantId, thread: &Thread) -> Result<Placed, StoreError>;

    /// What a new thread of a Bot can work with. The Bot chooses from it when it opens the thread.
    async fn choice(&self, tenant: &TenantId, bot: &BotId) -> Result<Choice, StoreError>;

    /// Restrictions and current draft choices for this Bot and turn. Include mutable
    /// catalog revisions in [`Place::basis`] when they must still hold at commit.
    async fn outcome_offer(
        &self,
        _tenant: &TenantId,
        _thread: &Thread,
        _turn: &Turn,
    ) -> Result<Option<content::OutcomeOffer>, StoreError> {
        Ok(None)
    }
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
    pub device_limit: DeviceLimit,
    pub provider: String,
    pub runtime: String,
    pub account: SignIn,
    /// See [`Setup::can_resume`].
    pub can_resume: bool,
    pub target: ExecutionTarget,
    pub toolsets: Option<UniqueList<ToolsetId, 1, 17>>,
    /// Required local skills projected into the execution workspace; changes start a fresh session.
    pub skills: Option<UniqueList<SkillId, 1, 16>>,
    /// See [`Opening::tools_version`](crate::content::Opening::tools_version).
    pub tools_version: String,
    /// The registered actions that the Bot can propose. A change of them starts a new session.
    pub actions: Vec<String>,
    pub egress: EgressPolicy,
    pub limits: Limits,
    /// How long the device has to take the introduction of the Bot, and then the run.
    pub wait: u64,
    /// See [`Call::basis`].
    pub basis: Vec<RowCheck>,
}

/// How many runs of Bots a device takes at once.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DeviceLimit(usize);

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error(
    "a device takes at least 2 runs of Bots at once, not {0}: one place is kept for main threads"
)]
pub struct TooFew(pub usize);

impl DeviceLimit {
    /// With less than two no other thread than the main one would ever start.
    pub fn new(limit: usize) -> Result<Self, TooFew> {
        if limit < 2 {
            return Err(TooFew(limit));
        }
        Ok(Self(limit))
    }
}

#[derive(Clone, Debug, Default)]
pub struct Choice {
    pub models: Vec<Model>,
    /// Models withheld because this device's tool-authorization policy blocks unattended runs.
    pub withheld: Vec<String>,
    /// The model that the owner picked for new threads, when it can take no work and so is not among
    /// `models`. A thread that gets its model now shows the owner this for as long as it keeps it.
    pub replaces: Option<Replaced>,
    /// Where the actions of the Bot can happen.
    pub accounts: Vec<Account>,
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

/// What is left after [`Turns::advance`].
#[derive(Debug, Default)]
#[must_use]
pub struct Round {
    pub failed: Vec<Trouble>,
    /// Give each one to [`Turns::act`] in a task of its own. One that nobody takes comes again
    /// after a minute.
    pub approved: Vec<Approved>,
}

/// What a Host puts together.
#[derive(Clone)]
pub struct Parts {
    pub store: Arc<dyn RunStore>,
    /// The same store.
    pub actions: Arc<dyn ActionStore>,
    pub blobs: Arc<dyn BlobStore>,
    pub registry: Arc<Registry>,
    pub environment: Arc<dyn Environment>,
    pub product: Arc<dyn Product>,
    /// How long a repeated request gets its first answer.
    pub keep: Keep,
}

impl fmt::Debug for Parts {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Parts").finish_non_exhaustive()
    }
}

#[derive(Clone)]
pub struct Turns {
    bots: Bots,
    runs: Runs,
    actions: Actions,
    product: Arc<dyn Product>,
    stops: Stops,
    keep: Keep,
    /// When this process cleans up again.
    clean_at: Arc<AtomicU64>,
}

impl fmt::Debug for Turns {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Turns").finish_non_exhaustive()
    }
}

impl Turns {
    pub fn new(parts: Parts) -> Self {
        Self::build(parts, None)
    }

    /// Both the HTTP application and the Bot writer must use [`Self::runs`].
    pub fn new_with_agent_messages(
        parts: Parts,
        consumer: Arc<dyn byok_host::runs::AgentMessageConsumer>,
    ) -> Self {
        Self::build(parts, Some(consumer))
    }

    fn build(
        parts: Parts,
        consumer: Option<Arc<dyn byok_host::runs::AgentMessageConsumer>>,
    ) -> Self {
        let Parts {
            store,
            actions,
            blobs,
            registry,
            environment,
            product,
            keep,
        } = parts;
        let ear = Ear {
            product: product.clone(),
            registry: registry.clone(),
        };
        let cards = Cards {
            store: store.clone(),
            environment: environment.clone(),
        };
        let mut runs = Runs::new(store, blobs, Arc::new(ear));
        if let Some(consumer) = consumer {
            runs = runs.with_agent_messages(consumer);
        }
        Self {
            bots: Bots::new(runs.clone()),
            runs,
            actions: Actions {
                registry,
                store: actions,
                environment,
                asker: Arc::new(cards),
            },
            product,
            stops: Stops::default(),
            keep,
            clean_at: Arc::default(),
        }
    }

    pub fn runs(&self) -> &Runs {
        &self.runs
    }

    pub fn bots(&self) -> &Reader {
        &self.bots
    }

    /// [`Actions::advance`] has to be called at [`Actions::next_wake`].
    pub fn actions(&self) -> &Actions {
        &self.actions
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
        fits(&introduction(profile))?;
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
        let key = format!("host/create/{bot}");
        let request = Request {
            digest: key.clone(),
            key,
        };
        let call = Call {
            request: Some(request),
            ..Call::of_host(Intent::CreateBot { bot, main, title })
        };
        self.bots.execute(tenant, &call, now).await?;
        Ok(())
    }

    /// Gives a Bot another name or other instructions. The next turn of each thread waits until the
    /// device has them, and starts a new session. Only its owner can do it, and he stays the owner.
    pub async fn describe(
        &self,
        tenant: &TenantId,
        by: &PersonId,
        profile: &Profile,
    ) -> Result<(), Error> {
        let store = self.runs.store();
        let (found, revision) = load::<Profile>(store, tenant, profile.bot.as_str()).await?;
        if found.is_none_or(|found| found.owner != *by) {
            return Err(Error::NotFound);
        }
        if profile.owner != *by {
            return Err(Refusal::NotTheOwner.into());
        }
        fits(&introduction(profile))?;
        write_rows(store, tenant, Vec::new(), vec![change(profile, revision)?]).await?;
        Ok(())
    }

    pub async fn profile(
        &self,
        tenant: &TenantId,
        bot: &BotId,
    ) -> Result<Option<Profile>, StoreError> {
        self.bots.get(tenant, bot.as_str()).await
    }

    /// Takes a message of `by`, whom the Host has verified.
    pub async fn say(
        &self,
        tenant: &TenantId,
        by: &PersonId,
        said: Said,
        now: u64,
    ) -> Result<Reply, Error> {
        self.say_with_audience(tenant, by, said, crate::rules::Audience::DirectOwner, now)
            .await
    }

    /// Takes a message of `by` with an explicit [`Audience`](crate::rules::Audience).
    pub async fn say_with_audience(
        &self,
        tenant: &TenantId,
        by: &PersonId,
        said: Said,
        audience: crate::rules::Audience,
        now: u64,
    ) -> Result<Reply, Error> {
        let call = Call {
            request: Some(said.request),
            basis: Vec::new(),
            beside: Vec::new(),
            intent: Intent::Send {
                thread: said.thread,
                new: said.new,
                sender: by.to_string(),
                audience,
                message: said.message,
                coalesce: Some(said.coalesce),
            },
        };
        self.command(tenant, by, &call, now).await
    }

    /// Cancels the turn returned by [`Self::say`]. Coalesced messages share one turn.
    /// A new call observes progress since the last one without repeating the stop.
    pub async fn cancel_turn(
        &self,
        tenant: &TenantId,
        by: &PersonId,
        turn: &TurnId,
        now: u64,
    ) -> Result<crate::rules::TurnCancelResult, Error> {
        let known = self.bots.turn(tenant, turn).await?.ok_or(Error::NotFound)?;
        let call = Call::of_host(Intent::CancelTurn {
            thread: known.thread,
            turn: turn.clone(),
        });
        let Reply::Cancel(receipt) = self.command(tenant, by, &call, now).await? else {
            unreachable!("a keyless cancel always returns its cancellation receipt")
        };
        Ok(receipt)
    }

    /// Carries out a command of `by`, whom the Host has verified. Only the owner of a Bot has a say
    /// in it, and what belongs to the Host is refused for everybody. The key of a [`Request`] is his:
    /// the same key of another person is another request.
    pub async fn command(
        &self,
        tenant: &TenantId,
        by: &PersonId,
        call: &Call,
        now: u64,
    ) -> Result<Reply, Error> {
        // The owner of a Bot never changes, and neither does the Bot of a thread, so nothing has
        // to be checked at the commit.
        let owner = match self.about(tenant, &call.intent, by).await? {
            Of::Nobody => None,
            Of::Person => Some(by.clone()),
            Of::Thread(thread) => {
                let thread = self.bots.thread(tenant, &thread).await?;
                let thread = thread.ok_or(Error::NotFound)?;
                self.owner(tenant, thread.bot()).await?
            }
            Of::Bot(bot) => self.owner(tenant, &bot).await?,
        };
        match owner {
            Some(owner) if owner == *by => {}
            // Nobody else learns that it exists.
            Some(_) => return Err(Error::NotFound),
            None => return Err(Refusal::NotTheOwner.into()),
        }
        let mut call = call.clone();
        if let Some(request) = &mut call.request {
            request.key = format!("person/{:?}/{}", by.as_str(), request.key);
        }
        if let Intent::Forward { what, .. } = &mut call.intent {
            *what = self.passed_on(tenant, by, what).await?;
        }
        if let Intent::OpenThread {
            bot,
            routine: false,
            provider: Some(provider),
            availability,
            ..
        } = &mut call.intent
        {
            let choice = self.product.choice(tenant, bot).await?;
            call.basis.extend(choice.basis);
            *availability = if choice.models.iter().any(|model| model.id == *provider) {
                ProviderAvailability::Available
            } else if choice.withheld.iter().any(|id| id == provider) {
                ProviderAvailability::ToolAuthorizationUnsupported
            } else {
                ProviderAvailability::Unavailable
            };
        }
        if let Intent::CloseThread {
            thread,
            routine_active,
        } = &mut call.intent
        {
            // A routine that has ended never goes on, so nothing has to be checked at the commit.
            *routine_active = routine::is_active(self.runs.store(), tenant, thread).await?;
        }
        self.bots.execute(tenant, &call, now).await
    }

    /// What `by` passes on, from a Bot that is his too, in the words that the Host has stored.
    async fn passed_on(
        &self,
        tenant: &TenantId,
        by: &PersonId,
        what: &PassOn,
    ) -> Result<PassOn, Error> {
        let (PassOn::Message { turn, .. } | PassOn::Quote { turn } | PassOn::Reply { turn, .. }) =
            what;
        let said = self.bots.turn(tenant, turn).await?.ok_or(Error::NotFound)?;
        let thread = self.bots.thread(tenant, &said.thread).await?;
        let bot = thread.ok_or(Error::NotFound)?.bot().clone();
        if self.owner(tenant, &bot).await?.as_ref() != Some(by) {
            return Err(Error::NotFound);
        }
        if !matches!(what, PassOn::Reply { .. }) {
            return Ok(what.clone());
        }
        let answer = self.bots.get::<Answer>(tenant, turn.as_str()).await?;
        Ok(PassOn::Reply {
            turn: turn.clone(),
            text: answer.ok_or(Error::NotFound)?.text,
        })
    }

    async fn owner(&self, tenant: &TenantId, bot: &BotId) -> Result<Option<PersonId>, Error> {
        let profile = self.profile(tenant, bot).await?;
        Ok(Some(profile.ok_or(Error::NotFound)?.owner))
    }

    /// Whose word counts for this. A command that names somebody else counts for nobody.
    async fn about(
        &self,
        tenant: &TenantId,
        intent: &Intent,
        person: &PersonId,
    ) -> Result<Of, Error> {
        Ok(match intent {
            Intent::Send { thread, sender, .. } if sender == person.as_str() => {
                Of::Thread(thread.clone())
            }
            Intent::Forward { thread, .. }
            | Intent::CancelTurn { thread, .. }
            | Intent::ClearContext { thread }
            | Intent::CloseThread { thread, .. }
            | Intent::ReopenThread { thread }
            | Intent::RenameThread { thread, .. }
            | Intent::ViewThread { thread, .. }
            | Intent::ReviewThread { thread, .. } => Of::Thread(thread.clone()),
            Intent::SetStanding { bot, .. }
            | Intent::SetMode { bot, .. }
            | Intent::OpenThread { bot, .. } => Of::Bot(bot.clone()),
            Intent::SetLimits { root, .. } => {
                let turn = self.bots.turn(tenant, root).await?;
                Of::Thread(turn.ok_or(Error::NotFound)?.thread)
            }
            Intent::DecideCard { card, by, .. } | Intent::CancelAction { card, by, .. }
                if by == person =>
            {
                let card = self.bots.card(tenant, card).await?;
                Of::Thread(card.ok_or(Error::NotFound)?.about.thread)
            }
            Intent::Answer { question, by, .. } if by == person => {
                let question = self.bots.question(tenant, question).await?;
                Of::Thread(question.ok_or(Error::NotFound)?.about.thread)
            }
            Intent::Allow { by, scope, .. } | Intent::Revoke { by, scope, .. } if by == person => {
                match scope {
                    Scope::Bot(bot) => Of::Bot(bot.clone()),
                    Scope::All => Of::Person,
                }
            }
            // Of somebody else.
            Intent::Send { .. }
            | Intent::DecideCard { .. }
            | Intent::CancelAction { .. }
            | Intent::Answer { .. }
            | Intent::Allow { .. }
            | Intent::Revoke { .. }
            // Of the Host.
            | Intent::CreateBot { .. }
            | Intent::Trigger { .. }
            | Intent::Dream { .. }
            | Intent::Report { .. }
            | Intent::Withdraw { .. }
            | Intent::Block { .. }
            | Intent::CloseIdleThread { .. }
            | Intent::EndAction { .. }
            | Intent::LoseAction { .. }
            | Intent::ExpireCard { .. }
            | Intent::ExpireQuestion { .. } => Of::Nobody,
        })
    }

    /// What was answered in a thread, the newest first, for `by`, whom the Host has verified.
    pub async fn answers(
        &self,
        tenant: &TenantId,
        by: &PersonId,
        thread: &ThreadId,
        limit: u32,
    ) -> Result<Vec<Answer>, Error> {
        let found = self.bots.thread(tenant, thread).await?;
        let bot = found.ok_or(Error::NotFound)?.bot().clone();
        if self.owner(tenant, &bot).await?.as_ref() != Some(by) {
            return Err(Error::NotFound);
        }
        Ok(ear::answers(self.runs.store(), tenant, thread, limit).await?)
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
            first(self.bots.reports_due(u64::MAX, None, 1).await?),
            first(
                self.runs
                    .store()
                    .waking_rows(crate::rules::OutboxItem::AREA, u64::MAX, None, 1)
                    .await?,
            ),
            crate::outbox::next_archive(self.runs.store()).await?,
            Some(self.clean_at.load(Relaxed)),
        ];
        Ok(times.into_iter().flatten().min())
    }

    /// Does what waits to be done, in all tenants. One thing that fails stops no other one.
    pub async fn advance(&self, now: u64) -> Result<Round, StoreError> {
        let Round {
            mut failed,
            mut approved,
        } = Round::default();
        for (due, error) in self.runs.advance(now).await? {
            failed.push(Trouble {
                tenant: due.tenant,
                what: format!("run {}", due.run),
                error: run_error(error),
            });
        }
        self.deliver(now, &mut failed).await?;
        self.report(now, &mut failed).await?;
        self.fill_rooms(now, &mut failed).await?;
        self.wake_threads(now, &mut failed, &mut approved).await?;
        for (row, error) in crate::outbox::advance_store(self.runs.store(), self.keep, now).await? {
            failed.push(Trouble {
                tenant: row.tenant,
                what: format!("outbox item {}", row.key),
                error: error.into(),
            });
        }
        self.clean(now, &mut failed).await?;
        Ok(Round { failed, approved })
    }

    async fn clean(&self, now: u64, failed: &mut Vec<Trouble>) -> Result<(), StoreError> {
        if now < self.clean_at.load(Relaxed) {
            return Ok(());
        }
        let mut last = None;
        loop {
            let cleaned = self.bots.clean(self.keep, now, last.as_ref(), PAGE).await?;
            failed.extend(cleaned.failed.into_iter().map(|(row, error)| Trouble {
                tenant: row.tenant,
                what: format!("answer to the request {}", row.key),
                error: error.into(),
            }));
            last = cleaned.next;
            if last.is_none() {
                break;
            }
        }
        let mut last = None;
        loop {
            let cleaned = self.runs.clean(self.keep, now, last.as_ref(), PAGE).await?;
            failed.extend(cleaned.failed.into_iter().map(|(due, error)| Trouble {
                tenant: due.tenant,
                what: format!("content of the run {}", due.run),
                error: error.into(),
            }));
            last = cleaned.next;
            if last.is_none() {
                break;
            }
        }
        // Also those that nothing names after this.
        let mut last = None;
        loop {
            let cleaned = self.runs.clean_blobs(now, last.as_ref(), PAGE).await?;
            failed.extend(cleaned.failed.into_iter().map(|(row, error)| Trouble {
                tenant: row.tenant,
                what: format!("content {}", row.key),
                error: error.into(),
            }));
            last = cleaned.next;
            if last.is_none() {
                break;
            }
        }
        self.clean_at.store(now.saturating_add(DAY_MS), Relaxed);
        Ok(())
    }

    /// Gives the main threads their turns about what other threads did.
    async fn report(&self, now: u64, failed: &mut Vec<Trouble>) -> Result<(), StoreError> {
        let mut last = None;
        loop {
            let page = self.bots.reports_due(now, last.as_ref(), PAGE).await?;
            last = page.last().cloned();
            if last.is_none() {
                return Ok(());
            }
            for row in page {
                if let Err(error) = self.report_root(&row, now).await {
                    failed.push(Trouble {
                        tenant: row.tenant,
                        what: format!("news of the root {}", row.key),
                        error,
                    });
                }
            }
        }
    }

    async fn report_root(&self, row: &WakingRow, now: u64) -> Result<(), Error> {
        let tenant = &row.tenant;
        let root = TurnId::new(row.key.as_str()).map_err(backend)?;
        let found = self.bots.root(tenant, &root).await?;
        let Some(bot) = found.and_then(|root| root.reports().map(|it| it.bot.clone())) else {
            return Ok(());
        };
        let choice = self.product.choice(tenant, &bot).await?;
        let new = name(root.as_str(), &format!("report at {}", row.at), 0);
        let intent = Intent::Report {
            root: root.clone(),
            new: TurnId::new(new).map_err(backend)?,
            limits: choice.limits.unwrap_or(Limits::DEFAULT),
        };
        match self.tell(tenant, intent, now).await {
            Ok(_) => Ok(()),
            // Another Host was faster, or it is not possible now.
            Err(Error::Refused(_)) => {
                let until = now.saturating_add(LATER_MS);
                self.bots.postpone_reports(tenant, &root, until).await
            }
            Err(error) => Err(error),
        }
    }

    /// One effect can bring others, and all of them happen in this call: the runs of a Bot that was
    /// stopped end at once.
    async fn deliver(&self, now: u64, failed: &mut Vec<Trouble>) -> Result<(), StoreError> {
        let mut broken = BTreeSet::new();
        loop {
            let (mut last, mut is_quiet) = (None, true);
            loop {
                let page = self.bots.effects(last.as_ref(), PAGE).await?;
                let Some(end) = page.last() else { break };
                last = Some(end.row.clone());
                for pending in page {
                    let row = (pending.row.tenant.clone(), pending.row.key.clone());
                    if broken.contains(&row) {
                        continue;
                    }
                    if let Err(error) = self.deliver_one(pending, now).await {
                        failed.push(Trouble {
                            tenant: row.0.clone(),
                            what: format!("effect {}", row.1),
                            error,
                        });
                        broken.insert(row);
                    } else {
                        is_quiet = false;
                    }
                }
            }
            if is_quiet {
                return Ok(());
            }
        }
    }

    async fn deliver_one(&self, pending: Pending, now: u64) -> Result<(), Error> {
        if let Ok(effect) = &pending.effect {
            self.carry_out(&pending.row.tenant, effect, now).await?;
            self.bots.done(&pending).await?;
        }
        pending.effect?;
        Ok(())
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
                let mut done = Ok(());
                // A thread that cannot stop now does not keep the others at work.
                for thread in self.threads(tenant, Find::WithWork(bot)).await? {
                    match self.tell(tenant, Intent::Withdraw { thread }, now).await {
                        // It has no work any more.
                        Ok(_) | Err(Error::Refused(_)) => {}
                        Err(error) => done = Err(error),
                    }
                }
                done
            }
            Effect::RetryBlocked { root } => {
                let mut done = Ok(());
                for thread in self.threads(tenant, Find::BlockedBy(root)).await? {
                    done = done.and(self.start(tenant, &thread, now).await.map(drop));
                }
                done
            }
            Effect::StopAction { card } => {
                self.stops.stop(tenant, card);
                Ok(())
            }
            // Wire v9 has no message for it, and a device removes old sessions by itself.
            Effect::Release { .. }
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
        self.bots.execute(tenant, &Call::of_host(intent), now).await
    }

    /// On a device, serve waiting main threads before workers can fill the last slot.
    /// Within each class the longest wait wins, including across pages.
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
                let mut is_used = true;
                let mut mains = room.is_device();
                'room: loop {
                    let page = if mains {
                        self.bots.waiting_mains(&room, last.as_ref(), PAGE).await?
                    } else {
                        self.bots.waiting(&room, last.as_ref(), PAGE).await?
                    };
                    last = page.last().cloned();
                    if last.is_none() {
                        if mains {
                            mains = false;
                            continue;
                        }
                        break;
                    }
                    for (_, thread) in page {
                        match self.start(tenant, &thread, now).await {
                            Ok(Waits::For(waited)) if room.is(&waited) => break 'room,
                            // Who waits for something else says nothing about the others here.
                            Ok(Waits::For(_) | Waits::ForDevice | Waits::No) => {}
                            Err(error) => {
                                is_used = false;
                                failed.push(Trouble {
                                    tenant: tenant.clone(),
                                    what: format!("thread {thread}"),
                                    error,
                                });
                            }
                        }
                    }
                }
                if let Some(bot) = &room.unblocks
                    && let Err(error) = self.retry(tenant, bot, now).await
                {
                    is_used = false;
                    failed.push(Trouble {
                        tenant: tenant.clone(),
                        what: format!("blocked turns of {bot}"),
                        error,
                    });
                }
                // A thread that waits has nothing else that wakes it.
                if is_used {
                    self.bots.used(&room).await?;
                }
            }
        }
    }

    async fn wake_threads(
        &self,
        now: u64,
        failed: &mut Vec<Trouble>,
        approved: &mut Vec<Approved>,
    ) -> Result<(), StoreError> {
        let mut last = None;
        loop {
            let page = self.bots.due(now, last.as_ref(), PAGE).await?;
            last = page.last().cloned();
            if last.is_none() {
                return Ok(());
            }
            for row in page {
                if let Err(error) = self.wake(&row.tenant, &row.key, now, approved).await {
                    failed.push(Trouble {
                        tenant: row.tenant,
                        what: format!("thread {}", row.key),
                        error,
                    });
                }
            }
        }
    }

    async fn wake(
        &self,
        tenant: &TenantId,
        thread: &str,
        now: u64,
        approved: &mut Vec<Approved>,
    ) -> Result<(), Error> {
        let id = ThreadId::new(thread).map_err(|error| StoreError::Backend(error.into()))?;
        let Some(thread) = self.bots.thread(tenant, &id).await? else {
            return Ok(());
        };
        let mut again = None::<u64>;
        let mut look_again = |at: u64| again = Some(again.map_or(at, |first| first.min(at)));
        let later = now.saturating_add(LATER_MS);
        for ask in thread.asks() {
            let intent = match ask {
                Ask::Card {
                    card,
                    step: Step::Acting { until, .. },
                    ..
                } if *until <= now && now < until.saturating_add(GRACE_MS) => {
                    look_again(until.saturating_add(GRACE_MS));
                    continue;
                }
                Ask::Card {
                    card,
                    step: step @ Step::Approved { .. },
                    ..
                } if now < step.ends_at() => {
                    approved.push(Approved {
                        tenant: tenant.clone(),
                        card: card.clone(),
                    });
                    look_again(now.saturating_add(TAKE_MS));
                    continue;
                }
                Ask::Card { card, step, .. } if step.ends_at() <= now => Intent::ExpireCard {
                    card: card.clone(),
                    new: new_turn(card.as_str())?,
                },
                Ask::Question {
                    question,
                    expires_at: Some(at),
                    ..
                } if *at <= now => Intent::ExpireQuestion {
                    question: question.clone(),
                    new: new_turn(question.as_str())?,
                },
                Ask::Card { .. } | Ask::Question { .. } => continue,
            };
            if self.expire(tenant, intent, now).await? {
                look_again(later);
            }
        }
        let live = Live {
            quota: QuotaNow::Available,
            ..Live::default()
        };
        if thread.closes_at(&live).is_some_and(|at| at <= now) {
            let thread = id.clone();
            let close = Intent::CloseIdleThread { thread, live };
            if self.expire(tenant, close, now).await? {
                look_again(later);
            }
        }
        let mut waits = Waits::No;
        if thread.next().is_some_and(|next| next.block.is_none()) {
            waits = self.start(tenant, &id, now).await?;
        }
        // A thread that waits is due again by itself, and would lose its place.
        if let (Some(at), Waits::No) = (again, waits) {
            self.bots.postpone(tenant, &id, now, at).await?;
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

    /// Starts the next turn of a thread, or lets it wait or blocks it.
    async fn start(&self, tenant: &TenantId, id: &ThreadId, now: u64) -> Result<Waits, Error> {
        for _ in 0..MAX_OUTDATED {
            match self.try_start(tenant, id, now).await {
                // The settings of the product changed, so it has to say again where the turn runs.
                Err(Error::Outdated) => {}
                // Somebody else changed the thread. What is left to do is still due.
                Err(Error::Refused(Refusal::ThreadBusy | Refusal::NothingToStart)) => {
                    return Ok(Waits::No);
                }
                done => return done,
            }
        }
        Err(Error::Outdated)
    }

    async fn try_start(&self, tenant: &TenantId, id: &ThreadId, now: u64) -> Result<Waits, Error> {
        let store = self.runs.store();
        let (thread, thread_revision) = load::<Thread>(store, tenant, id.as_str()).await?;
        let (Some(thread), Some(thread_revision)) = (thread, thread_revision) else {
            return Err(Error::NotFound);
        };
        let Some(next) = thread.next() else {
            return Ok(Waits::No);
        };
        let (turn, revision) = load::<Turn>(store, tenant, next.turn.as_str()).await?;
        let (Some(turn), Some(turn_revision)) = (turn, revision) else {
            return Err(Error::NotFound);
        };
        let context = Context::load(store, tenant, &thread, &turn).await?;
        // The turn waits for the owner. A night does not: nobody has to act for it, so it ends.
        let block = async |reason: String, mut basis: Vec<RowCheck>| {
            let thread = id.clone();
            let call = if turn.is_dream() {
                // Another Host can have started it, and a cancellation would stop that run.
                basis.retain(|row| row.area != Thread::AREA || row.key != id.as_str());
                basis.push(RowCheck {
                    area: Thread::AREA.into(),
                    key: id.to_string(),
                    revision: thread_revision,
                });
                let turn = turn.id.clone();
                let skipped = crate::dream::without_place(store, tenant, &turn).await?;
                Call {
                    basis,
                    beside: skipped.into_iter().collect(),
                    ..Call::of_host(Intent::CancelTurn { thread, turn })
                }
            } else {
                let turn = turn.id.clone();
                Call {
                    basis,
                    ..Call::of_host(Intent::Block {
                        thread,
                        turn,
                        reason,
                    })
                }
            };
            self.bots.execute(tenant, &call, now).await?;
            Ok(Waits::No)
        };
        let Some(mut request) = context
            .request
            .clone()
            .filter(|_| turn.images().next().is_none())
        else {
            let reason = "this version of the Host cannot give this request to an agent";
            return block(reason.into(), Vec::new()).await;
        };
        let (placement, dream) = if turn.is_dream() {
            crate::dream::placement(
                &*self.product,
                store,
                tenant,
                &thread,
                &turn.id,
                &mut request,
            )
            .await?
        } else {
            (self.product.place(tenant, &thread).await?, None)
        };
        let place = match placement {
            Placed::At(place) => *place,
            Placed::Nowhere { reason, basis } => return block(reason, basis).await,
        };
        let has_task_tools = !turn.is_from_outside()
            && (!thread.is_main() || !turn.is_dream() && self.product.main_uses_task_tools(&place));
        let mut basis = place.basis;
        let replaces = if thread.is_main() || thread.provider().is_some() {
            None
        } else {
            let choice = self.product.choice(tenant, thread.bot()).await?;
            basis.extend(choice.basis);
            choice.replaces
        };
        // Another message can join the turn until it starts, and the agent has to read it.
        basis.push(RowCheck {
            area: Turn::AREA.into(),
            key: turn.id.to_string(),
            revision: turn_revision,
        });
        // A clear or other change to the thread during placement invalidates the prepared context.
        basis.push(RowCheck {
            area: Thread::AREA.into(),
            key: id.to_string(),
            revision: thread_revision,
        });
        // The owner can describe the Bot anew while the product looks for a place.
        basis.push(context.profile_is.clone());
        let registry = &self.actions.registry;
        let actions = match ear::proposable(registry, &place.actions) {
            Ok(actions) => actions,
            Err(error) => return block(error.to_string(), basis).await,
        };
        let to = (&place.device, place.wait);
        let introduced = self.introduce(tenant, &thread, to, &context.profile, now);
        let introduced = match introduced.await {
            Err(Error::Store(StoreError::NotRegistered)) => Introduced::Never(NOT_PAIRED.into()),
            introduced => introduced?,
        };
        let home = match introduced {
            Introduced::There(home, is_the_newest) => {
                basis.push(is_the_newest);
                home
            }
            Introduced::Waits => return Ok(Waits::ForDevice),
            Introduced::Never(reason) => return block(reason, basis).await,
        };
        let tools_version = place.tools_version;
        let opening = context.opening(
            &turn,
            &place.target,
            &place.toolsets,
            &place.skills,
            tools_version,
            actions,
        );
        let policy = self.product.outcome_offer(tenant, &thread, &turn).await?;
        let mut opening = match opening.freeze(policy.as_ref()) {
            Ok(opening) => opening,
            Err(error) => return block(error.to_string(), basis).await,
        };
        opening.has_task_tools = has_task_tools;
        if !turn.is_dream() {
            opening.message_egress = self.product.message_egress(tenant, &thread, &turn).await?;
        }
        let state = ear::state(store, &*self.product, tenant, &thread, &opening.actions).await?;
        let told = context.told(id, &turn.id, state.as_ref(), &opening.actions);
        let (before, revision) = load::<Told>(store, tenant, id.as_str()).await?;
        // Only a turn that ended well has certainly read its message.
        let knows = before.is_some_and(|before| {
            let read = thread.last().is_some_and(|last| {
                last.turn == before.turn && matches!(last.ending, Ending::Succeeded { .. })
            });
            read && before.state == told.state
        });
        let envelope = ear::envelope(&home, place.egress)?;
        let digest = match opening.digest(&envelope) {
            Ok(digest) => digest,
            Err(error) => return block(error.to_string(), basis).await,
        };
        let start = Start {
            thread: id.clone(),
            turn: turn.id.clone(),
            run: RunId::new(name(turn.id.as_str(), "run", next.tries.into())).map_err(backend)?,
            owner: context.profile.owner.clone(),
            setup: Setup {
                provider: place.provider,
                runtime: place.runtime,
                account: place.account,
                opening: digest,
                can_resume: place.can_resume && !ear::may_have_broken(&thread),
            },
            replaces,
            device: place.device,
            device_limit: place.device_limit.0,
            limits: place.limits,
            wait: place.wait,
            basis,
            beside: std::iter::once(change(&told, revision)?)
                .chain(dream)
                .collect(),
        };
        // Trying again would not help, so the owner has to know.
        let unfit = Mutex::new(None);
        let offer = |plan: &Plan| {
            let fresh = matches!(plan, Plan::Fresh { .. });
            let state = state.as_ref().filter(|_| fresh || !knows);
            let text = context.message(&request, state);
            let offer = opening.offer(
                plan,
                &context.earlier,
                context.working_state.as_ref(),
                &text,
                &envelope,
            );
            offer.map_err(|error| {
                *unfit.lock().unwrap_or_else(PoisonError::into_inner) = Some(error.to_string());
                backend(error)
            })
        };
        let started = self.bots.begin(tenant, &start, &offer, now).await;
        if let Some(reason) = unfit.into_inner().unwrap_or_else(PoisonError::into_inner) {
            return block(reason, start.basis).await;
        }
        // The device can have the introduction from before it was revoked.
        if let Err(Error::Store(StoreError::NotRegistered)) = started {
            return block(NOT_PAIRED.into(), start.basis).await;
        }
        match started? {
            Begun::Waits { room, .. } => Ok(Waits::For(room)),
            Begun::Run | Begun::Nothing => Ok(Waits::No),
        }
    }
}

/// Only the owner or the product can pair the device again or name another one.
const NOT_PAIRED: &str = "the device of this Bot is not paired with the Host any more";

/// For what a turn waits after its start was tried.
enum Waits {
    /// The key of the room.
    For(String),
    /// It does not have the introduction of the Bot yet.
    ForDevice,
    No,
}

/// Whether a device has the introduction of a Bot.
enum Introduced {
    There(Home, RowCheck),
    /// Its answer wakes the thread.
    Waits,
    /// Why not, for the owner.
    Never(String),
}

impl Turns {
    async fn introduce(
        &self,
        tenant: &TenantId,
        thread: &Thread,
        (device, wait): (&InstallationId, u64),
        profile: &Profile,
        now: u64,
    ) -> Result<Introduced, Error> {
        let Some(next) = thread.next() else {
            return Err(Refusal::NothingToStart.into());
        };
        let text = introduction(profile);
        let agent = agent(&profile.bot)?;
        let before = Home::load(self.runs.store(), tenant, device, &agent).await?;
        if let Some((home, _)) = before
            && home.text() == text
            && home
                .refused_at()
                .is_some_and(|at| now < at.saturating_add(ASK_AGAIN_MS))
        {
            let reason = "the device does not take the instructions of this Bot";
            return Ok(Introduced::Never(reason.into()));
        }
        let given = self.runs.give_home(tenant, device, &agent, &text, now);
        let (home, check) = match given.await {
            Ok(given) => given,
            Err(why @ (HomeError::Unfit(_) | HomeError::Unable)) => {
                return Ok(Introduced::Never(why.to_string()));
            }
            Err(HomeError::Store(error)) => return Err(error.into()),
        };
        let Some(asked) = home.waits_since() else {
            return Ok(Introduced::There(home, check));
        };
        let until = asked.max(next.since).saturating_add(wait);
        if until <= now {
            let reason = "the device did not say in time that it has the instructions of this Bot";
            return Ok(Introduced::Never(reason.into()));
        }
        let waits = self
            .bots
            .wait_for(tenant, thread.id(), (&home, check), until, now);
        waits.await?;
        Ok(Introduced::Waits)
    }
}

fn introduction(profile: &Profile) -> String {
    content::introduction(&profile.name, &profile.instructions)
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

/// Whose word counts for a command.
enum Of {
    /// Only the Host does this.
    Nobody,
    /// Whoever asks, because it is about himself.
    Person,
    Bot(BotId),
    Thread(ThreadId),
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
