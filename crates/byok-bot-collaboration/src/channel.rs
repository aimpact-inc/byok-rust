//! Talks with the owner of a Bot over a channel, such as a chat platform.
//!
//! What goes out is a [`Delivery`]: it is queued in the commit that ends its turn, and each attempt
//! to send it is one action of [`Actions`]. So an attempt is never repeated, and one without an
//! answer is looked up. Only when it certainly did not arrive is there another attempt, with a key
//! of its own.
//!
//! What comes in starts a turn only when the owner sent it, and the adapter of the platform has to
//! verify who sent it. The product owns the clock: [`Channels::due`] lists what has to be sent, and
//! each needs a task of its own, because [`Channels::send`] waits for the platform.

mod delivery;
mod out;
mod route;

pub use delivery::{Content, Delivery, Refused, Shown, Waits};
pub use out::{ended, queue, send_action};
pub use route::{Allowed, Became, Received, Reply, Token, Unheard};

use crate::content::name;
use crate::rules::{Coalesce, Message, Thread};
use crate::store::rows::{Record, change};
use crate::store::{Error as BotError, Find, Request};
use crate::table::{self, backend, load};
use crate::turns::{Said, Turns};
use crate::{BotId, PersonId, ThreadId, TurnId, rules};
use async_trait::async_trait;
use byok_host::extensions::{Actions, Progress, Request as ActionRequest, StartError};
use byok_kernel::TenantId;
use byok_store::StoreError;
use byok_store::runs::{RowChange, RowCheck, RunStore, WakingRow};
use delivery::State;
use out::{Attempt, after, allowed, pushed, way};
use route::{Push, Route};
use std::fmt;
use std::sync::Arc;

/// The name of the action that sends. No Bot can propose it.
pub const SEND: &str = "channel/send";
/// How long the platform has to take a message.
pub const SEND_MS: u64 = 15_000;

const PAGE: u32 = 64;
const MAX_CONFLICTS: usize = 32;

/// The adapter of the chat platforms. It verifies and translates; the Host decides.
#[async_trait]
pub trait Channel: Send + Sync {
    /// Sends one message. Whoever is not sure whether it arrived says [`Sent::Unknown`]. It is
    /// dropped after [`SEND_MS`].
    async fn send(&self, message: Outgoing<'_>) -> Sent;

    /// Whether the platform has the delivery with this id. The answer has to be certain, because
    /// one that is not there is sent again.
    async fn find(&self, tenant: &TenantId, channel: &str, delivery: &str) -> Found;
}

#[derive(Clone, Copy, Debug)]
pub struct Outgoing<'a> {
    pub tenant: &'a TenantId,
    /// The same in every attempt, so it can be the idempotency key of the platform.
    pub delivery: &'a str,
    pub channel: &'a str,
    pub to: To<'a>,
    pub content: &'a Content,
}

#[derive(Clone, Copy, Debug)]
pub enum To<'a> {
    /// An answer to this message of the platform.
    Reply { message: &'a str, token: &'a Token },
    /// Where the owner allowed messages.
    Push { target: &'a str },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Sent {
    Taken {
        /// The id of the message on the platform.
        message: String,
    },
    /// The platform certainly did not take it.
    Refused {
        code: String,
        /// Why, and what the owner can do, in words for him.
        words: String,
        /// Whether to try again, and after how many milliseconds at the earliest.
        again: Option<u64>,
    },
    /// It may have arrived. The reason is for whoever looks into a problem.
    Unknown { why: String },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Found {
    There,
    NotThere,
    /// Also for a platform that cannot tell.
    Unknown,
}

/// A message that came in over a channel.
#[derive(Clone, Debug)]
pub struct Incoming {
    pub channel: String,
    /// The id of the message on the platform. It can be unique only within its conversation.
    pub message: String,
    /// The main thread of the Bot in whose conversation it stands.
    pub thread: ThreadId,
    /// It stands in a group, and this is the id of the group.
    pub group: Option<String>,
    pub sender: Sender,
    pub text: String,
    /// With what it can be answered.
    pub reply: Option<Reply>,
}

/// Who sent a message, from authenticated data of the platform. A name or a text proves nothing.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Sender {
    /// The adapter knows which person of the product this account belongs to.
    Person(PersonId),
    /// The platform shows what this Host sent.
    Ourselves {
        delivery: String,
    },
    OtherBot,
    NotVerified,
}

/// What became of a message that came in.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Heard {
    Turn(TurnId),
    Unheard(Unheard),
    /// `false` when it is about no delivery that can have arrived this way.
    Echo {
        is_known: bool,
    },
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("there is no such Bot, thread or message")]
    NotFound,
    #[error("only the owner of the Bot can do this")]
    NotTheOwner,
    #[error("only a message that did not arrive, or perhaps not, can be sent again")]
    NotAgain,
    #[error("the owner has to allow messages first")]
    NoRoute,
    #[error(transparent)]
    Start(#[from] StartError),
    #[error(transparent)]
    Bot(#[from] BotError),
    #[error(transparent)]
    Store(#[from] StoreError),
}

/// A delivery whose time has come. See [`Channels::send`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Due {
    pub tenant: TenantId,
    pub delivery: String,
}

/// `actions` has [`send_action`] in its registry, and its asker calls [`ended`].
#[derive(Clone)]
pub struct Channels {
    store: Arc<dyn RunStore>,
    actions: Actions,
}

impl fmt::Debug for Channels {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Channels").finish_non_exhaustive()
    }
}

impl Channels {
    pub fn new(store: Arc<dyn RunStore>, actions: Actions) -> Self {
        Self { store, actions }
    }

    fn now(&self) -> u64 {
        self.actions.environment.now()
    }

    async fn load<T: Record>(
        &self,
        tenant: &TenantId,
        key: &str,
    ) -> Result<Option<(T, u64)>, StoreError> {
        load(&*self.store, tenant, key).await
    }

    async fn write(
        &self,
        tenant: &TenantId,
        checks: Vec<RowCheck>,
        rows: Vec<RowChange>,
    ) -> Result<bool, StoreError> {
        table::write(&*self.store, tenant, checks, rows).await
    }

    async fn of_owner(&self, tenant: &TenantId, bot: &BotId, by: &PersonId) -> Result<(), Error> {
        match table::owner(&*self.store, tenant, bot).await? {
            None => Err(Error::NotFound),
            Some(owner) if owner == *by => Ok(()),
            Some(_) => Err(Error::NotTheOwner),
        }
    }

    /// Takes a message that came in. A message that the platform delivers again gets the same
    /// answer and starts nothing.
    pub async fn receive(
        &self,
        turns: &Turns,
        tenant: &TenantId,
        incoming: Incoming,
        coalesce: Coalesce,
    ) -> Result<Heard, Error> {
        if let (Sender::Ourselves { delivery }, None) = (&incoming.sender, &incoming.group) {
            let is_known = self.echoed(tenant, &incoming, delivery).await?;
            return Ok(Heard::Echo { is_known });
        }
        let now = self.now();
        let thread = self
            .load::<Thread>(tenant, incoming.thread.as_str())
            .await?;
        let thread = thread.map(|(thread, _)| thread);
        let thread = thread.filter(Thread::is_main).ok_or(Error::NotFound)?;
        let mut unheard = None;
        let mut person = None;
        match (&incoming.sender, &incoming.group) {
            (Sender::NotVerified, _) => unheard = Some(Unheard::NotVerified),
            (_, Some(_)) => return Ok(Heard::Unheard(Unheard::InGroup)),
            (Sender::OtherBot | Sender::Ourselves { .. }, None) => {
                return Ok(Heard::Unheard(Unheard::FromBot));
            }
            (Sender::Person(by), None) => match self.of_owner(tenant, thread.bot(), by).await {
                Ok(()) => person = Some(by),
                Err(Error::NotTheOwner) => unheard = Some(Unheard::NotTheOwner),
                Err(error) => return Err(error),
            },
        }
        let conversation = incoming.group.as_deref().unwrap_or_default();
        let platform = format!("{}/{conversation}/{}", incoming.channel, incoming.message);
        let key = name(incoming.thread.as_str(), &platform, 0);
        let mut received = Received {
            key: key.clone(),
            thread: incoming.thread.clone(),
            channel: incoming.channel,
            message: incoming.message,
            at: now,
            became: unheard.map_or(Became::Nothing, Became::Unheard),
            reply: incoming.reply.filter(|_| person.is_some()),
            check_at: u64::MAX,
        };
        let row = self.load::<Received>(tenant, &key).await?;
        if let Some((before, _)) = &row
            && let (Became::Turn(turn), Some(_)) = (&before.became, person)
        {
            return Ok(Heard::Turn(turn.clone()));
        }
        // It keeps the token with which it came first.
        let is_new = match &row {
            Some((before, _)) => matches!(before.became, Became::Unheard(_)) && person.is_some(),
            None => true,
        };
        if is_new {
            let expected = row.map(|(_, revision)| revision);
            // Another copy of the same message can be faster, and says the same.
            self.write(tenant, Vec::new(), vec![change(&received, expected)?])
                .await?;
        }
        let Some(by) = person else {
            let why = unheard.unwrap_or(Unheard::NotVerified);
            return Ok(Heard::Unheard(why));
        };
        let said = Said {
            thread: incoming.thread,
            new: TurnId::new(name(&key, "turn", 0)).map_err(backend)?,
            message: Message {
                id: key.clone(),
                text: incoming.text,
                images: Vec::new(),
                received_at: now,
            },
            request: Request {
                key: format!("channel/{key}"),
                digest: key.clone(),
            },
            coalesce,
        };
        let rules::Reply::Turn(turn) = turns.say(tenant, by, said, now).await? else {
            return Err(StoreError::Backend("a message got no turn".into()).into());
        };
        for _ in 0..MAX_CONFLICTS {
            let row = self.load::<Received>(tenant, &key).await?;
            let Some((row, revision)) = row else { break };
            received = Received {
                became: Became::Turn(turn.clone()),
                ..row
            };
            if row.became == received.became
                || self
                    .write(tenant, Vec::new(), vec![change(&received, Some(revision))?])
                    .await?
            {
                break;
            }
        }
        Ok(Heard::Turn(turn))
    }

    async fn echoed(
        &self,
        tenant: &TenantId,
        incoming: &Incoming,
        delivery: &str,
    ) -> Result<bool, StoreError> {
        let thread = self.load::<Thread>(tenant, incoming.thread.as_str());
        let Some((thread, _)) = thread.await? else {
            return Ok(false);
        };
        for _ in 0..MAX_CONFLICTS {
            let found = self.load::<Delivery>(tenant, delivery).await?;
            let found = found.filter(|(delivery, _)| {
                delivery.channel == incoming.channel && delivery.bot == *thread.bot()
            });
            let Some((delivery, revision)) = found else {
                return Ok(false);
            };
            let Some(next) = delivery.echoed(&incoming.message) else {
                return Ok(delivery.message() == Some(incoming.message.as_str()));
            };
            let rows = after(&*self.store, tenant, &next, revision, self.now()).await?;
            if self.write(tenant, Vec::new(), rows).await? {
                return Ok(true);
            }
        }
        Err(StoreError::Conflict)
    }

    /// Messages that came in for a thread, the newest first.
    pub async fn received(
        &self,
        tenant: &TenantId,
        thread: &ThreadId,
        limit: u32,
    ) -> Result<Vec<Received>, StoreError> {
        self.newest(tenant, "thread", thread.as_str(), limit).await
    }

    /// Messages of a Bot that went out or will, the newest first.
    pub async fn deliveries(
        &self,
        tenant: &TenantId,
        bot: &BotId,
        limit: u32,
    ) -> Result<Vec<Delivery>, StoreError> {
        self.newest(tenant, "bot", bot.as_str(), limit).await
    }

    async fn newest<T: Record>(
        &self,
        tenant: &TenantId,
        index: &str,
        group: &str,
        limit: u32,
    ) -> Result<Vec<T>, StoreError> {
        table::newest(&*self.store, tenant, index, group, limit).await
    }

    /// Where the Bot may write without a message that it answers.
    pub async fn allowed(
        &self,
        tenant: &TenantId,
        bot: &BotId,
    ) -> Result<Option<Allowed>, StoreError> {
        let allowed = allowed(&*self.store, tenant, bot).await?;
        Ok(allowed.map(|(allowed, _)| allowed))
    }

    /// Lets a Bot write to this address by itself. It takes the place of the one before.
    pub async fn allow(
        &self,
        tenant: &TenantId,
        by: &PersonId,
        bot: &BotId,
        channel: String,
        target: String,
    ) -> Result<(), Error> {
        self.switch(tenant, by, bot, Some((channel, target))).await
    }

    /// Takes that back. Nothing more goes out that way, also not what waits.
    pub async fn disallow(
        &self,
        tenant: &TenantId,
        by: &PersonId,
        bot: &BotId,
    ) -> Result<(), Error> {
        self.switch(tenant, by, bot, None).await
    }

    async fn switch(
        &self,
        tenant: &TenantId,
        by: &PersonId,
        bot: &BotId,
        to: Option<(String, String)>,
    ) -> Result<(), Error> {
        self.of_owner(tenant, bot, by).await?;
        for _ in 0..MAX_CONFLICTS {
            let row = self.load::<Push>(tenant, bot.as_str()).await?;
            let revision = row.as_ref().map(|(_, revision)| *revision);
            let before = row.and_then(|(push, _)| push.allowed);
            let is_same = match (&before, &to) {
                (Some(before), Some((channel, target))) => {
                    before.channel == *channel && before.target == *target
                }
                (None, None) => true,
                (Some(_), None) | (None, Some(_)) => false,
            };
            if !is_same {
                let count = revision.unwrap_or_default();
                let allowed = to.as_ref().map(|(channel, target)| Allowed {
                    id: name(bot.as_str(), &format!("push/{count}"), 0),
                    channel: channel.clone(),
                    target: target.clone(),
                    by: by.clone(),
                    at: self.now(),
                });
                let push = Push {
                    bot: bot.clone(),
                    allowed,
                };
                let row = change(&push, revision)?;
                if !self.write(tenant, Vec::new(), vec![row]).await? {
                    continue;
                }
            }
            if let Some(before) = before.filter(|_| !is_same) {
                self.withdraw(tenant, &Route::Push(before.id)).await?;
            }
            return Ok(());
        }
        Err(StoreError::Conflict.into())
    }

    /// The owner sees at once that what waited does not go out. Without this, [`Self::send`]
    /// refuses it when its time comes.
    async fn withdraw(&self, tenant: &TenantId, route: &Route) -> Result<(), StoreError> {
        let mut last = None;
        loop {
            let group = route.to_string();
            let page =
                self.store
                    .places(tenant, Delivery::AREA, "open", &group, last.as_ref(), PAGE);
            let page = page.await?;
            for (_, key) in &page {
                let found = self.load::<Delivery>(tenant, key).await?;
                let waits =
                    found.filter(|(delivery, _)| matches!(delivery.state, State::Waiting { .. }));
                if let Some((delivery, revision)) = waits {
                    let row = change(&delivery.refused(Refused::SwitchedOff), Some(revision))?;
                    self.write(tenant, Vec::new(), vec![row]).await?;
                }
            }
            last = page.into_iter().last();
            if last.is_none() {
                return Ok(());
            }
        }
    }

    /// Sends a message again that did not arrive, or perhaps not. It is a new one with a new id,
    /// so the owner can get both. Repeating the call gives the same one.
    pub async fn again(
        &self,
        tenant: &TenantId,
        by: &PersonId,
        delivery: &str,
    ) -> Result<String, Error> {
        for _ in 0..MAX_CONFLICTS {
            let found = self.load::<Delivery>(tenant, delivery).await?;
            let (old, revision) = found.ok_or(Error::NotFound)?;
            self.of_owner(tenant, &old.bot, by).await?;
            let id = name(&old.id, "again", 0);
            if old.is_replaced {
                return Ok(id);
            }
            let now = self.now();
            if !old.can_be_replaced(now) {
                return Err(Error::NotAgain);
            }
            let (route, channel, check) = match way(&*self.store, tenant, &old, now).await? {
                Ok(way) => (old.route.clone(), old.channel.clone(), way.check()),
                Err(_) => {
                    let allowed = allowed(&*self.store, tenant, &old.bot).await?;
                    let (allowed, check) = allowed.ok_or(Error::NoRoute)?;
                    let (route, channel) = pushed((allowed, check.clone()));
                    (route, channel, check)
                }
            };
            let new = Delivery {
                id: id.clone(),
                created_at: now,
                channel,
                route,
                state: State::Waiting { at: now },
                attempts: 0,
                again: Some(old.id.clone()),
                ..old.clone()
            };
            let old = Delivery {
                is_replaced: true,
                ..old
            };
            let rows = vec![change(&old, Some(revision))?, change(&new, None)?];
            if self.write(tenant, vec![check], rows).await? {
                return Ok(id);
            }
        }
        Err(StoreError::Conflict.into())
    }

    /// The first time at which there is something to send or to clean. It can lie in the past.
    pub async fn next_wake(&self) -> Result<Option<u64>, StoreError> {
        let mut first = None;
        for area in [Delivery::AREA, Received::AREA] {
            let rows = self.store.waking_rows(area, u64::MAX, None, 1).await?;
            first = first
                .into_iter()
                .chain(rows.first().map(|row| row.at))
                .min();
        }
        Ok(first)
    }

    /// What has to be sent now, in all tenants.
    pub async fn due(&self) -> Result<Vec<Due>, StoreError> {
        let rows = table::due(&*self.store, Delivery::AREA, self.now()).await?;
        let due = rows.into_iter().map(|row| Due {
            tenant: row.tenant,
            delivery: row.key,
        });
        Ok(due.collect())
    }

    /// Sends a message whose time has come, and returns when the platform has answered or its time
    /// is over. Repeating the call and dropping it are both safe.
    pub async fn send(&self, due: &Due) -> Result<(), Error> {
        let Due { tenant, delivery } = due;
        for _ in 0..MAX_CONFLICTS {
            let now = self.now();
            let found = self.load::<Delivery>(tenant, delivery).await?;
            let Some((row, revision)) = found.filter(|(row, _)| row.is_due(now)) else {
                return Ok(());
            };
            let check = match way(&*self.store, tenant, &row, now).await? {
                Ok(way) => way.check(),
                Err(why) => {
                    let next = row.refused(why.into());
                    let rows = after(&*self.store, tenant, &next, revision, now).await?;
                    if self.write(tenant, Vec::new(), rows).await? {
                        return Ok(());
                    }
                    continue;
                }
            };
            let next = row.sending(now.saturating_add(SEND_MS));
            let offered = self.actions.registry.action(SEND);
            let attempt = Attempt {
                delivery: delivery.clone(),
                attempt: next.attempts,
            };
            let request = ActionRequest {
                key: format!("send/{delivery}/{}", next.attempts),
                action: SEND.into(),
                contract: offered.map_err(StartError::from)?.contract().clone(),
                input: serde_json::to_string(&attempt).map_err(backend)?,
                connection: None,
            };
            let rows = vec![change(&next, Some(revision))?];
            let started = self.actions.start(tenant, request, rows, vec![check]);
            match started.await {
                Ok(Progress::Ended(_)) => return Ok(()),
                Ok(Progress::Open) => return Ok(self.unclear(tenant, &attempt).await?),
                // Also when it started and the store said so too late. Then it is not due.
                Err(StartError::Store(StoreError::Conflict)) => {}
                Err(error) => return Err(error.into()),
            }
        }
        Err(StoreError::Conflict.into())
    }

    /// The owner need not wait for the end of the time to see it.
    async fn unclear(&self, tenant: &TenantId, attempt: &Attempt) -> Result<(), StoreError> {
        let found = self.load::<Delivery>(tenant, &attempt.delivery).await?;
        let Some((row, revision)) = found else {
            return Ok(());
        };
        if let Some(next) = row.unclear(attempt.attempt, self.now()) {
            let row = change(&next, Some(revision))?;
            // Whoever was faster knows more.
            self.write(tenant, Vec::new(), vec![row]).await?;
        }
        Ok(())
    }

    /// Removes the tokens that nothing needs any more, in all tenants. One that fails stops no
    /// other one, and stays due.
    pub async fn advance(&self) -> Result<Vec<(WakingRow, StoreError)>, StoreError> {
        let mut failed = Vec::new();
        for row in table::due(&*self.store, Received::AREA, self.now()).await? {
            if let Err(error) = self.clean(&row.tenant, &row.key).await {
                failed.push((row, error));
            }
        }
        Ok(failed)
    }

    async fn clean(&self, tenant: &TenantId, key: &str) -> Result<(), StoreError> {
        let found = self.load::<Received>(tenant, key).await?;
        let Some((mut received, revision)) = found else {
            return Ok(());
        };
        let Some(reply) = &received.reply else {
            return Ok(());
        };
        if reply.expires_at > self.now() && self.is_needed(tenant, &received).await? {
            received.check_at = u64::MAX;
        } else {
            received.reply = None;
        }
        let row = change(&received, Some(revision))?;
        // After a lost race it is still due, or somebody else did it.
        self.write(tenant, Vec::new(), vec![row]).await?;
        Ok(())
    }

    async fn is_needed(&self, tenant: &TenantId, received: &Received) -> Result<bool, StoreError> {
        // What has not reached its thread comes again.
        let Became::Turn(root) = &received.became else {
            return Ok(true);
        };
        let thread = self.load::<Thread>(tenant, received.thread.as_str());
        let Some((thread, _)) = thread.await? else {
            return Ok(false);
        };
        // The threads come first: a turn that ends in between has queued its message then.
        let with_work = Find::WithWork(thread.bot());
        let (index, bot) = with_work.index();
        let mut last = None;
        loop {
            let page = self
                .store
                .places(tenant, Thread::AREA, index, bot, last.as_ref(), PAGE);
            let page = page.await?;
            for (_, key) in &page {
                let Some((thread, _)) = self.load::<Thread>(tenant, key).await? else {
                    continue;
                };
                let mut queued = thread.queue().iter().map(|queued| &queued.root);
                if thread
                    .running()
                    .is_some_and(|running| running.root == *root)
                    || queued.any(|it| it == root)
                {
                    return Ok(true);
                }
            }
            last = page.into_iter().last();
            if last.is_none() {
                break;
            }
        }
        let route = Route::Reply(received.key.clone()).to_string();
        let open = self
            .store
            .places(tenant, Delivery::AREA, "open", &route, None, 1);
        Ok(!open.await?.is_empty())
    }
}
