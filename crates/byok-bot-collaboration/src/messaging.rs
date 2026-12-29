//! Talks with the owner of a Bot over a chat platform.
//!
//! What goes out is a [`Delivery`]: it is queued in the commit that ends its turn, and each attempt
//! to send it is one action of [`Actions`]. So an attempt is never repeated, and one without an
//! answer is looked up. Only when it certainly did not arrive is there another attempt, with a key
//! of its own.
//!
//! What comes in starts a turn only when the owner sent it, and the adapter of the platform has to
//! verify who sent it. The product owns the clock: [`Messaging::due`] lists messages to send or
//! retract. Each needs a task of its own because [`Messaging::send`] waits for the platform.

mod out;
mod route;

pub use crate::rules::messaging::{
    Attention, Audience, Became, BlockKind, Content, Delivery, DeliveryPolicy, OutputDecision,
    OutputKind, Received, Refused, Sender, Shown, Strangers, Unheard, Waits, attention,
    decide_output,
};
pub(crate) use out::{SUBJECT_INDEX, UNDELIVERED, queue_subject_delivery};
pub use out::{ended, queue, send_action};
pub use route::{Allowed, Reply, Token};

use crate::content::name;
use crate::rules::messaging::{NoRoute, Route, hear};
use crate::rules::{Coalesce, Message, Root, Thread};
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
use out::{Attempt, after, allowed, pushed, way};
use route::{Kept, Push};
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

/// The name of the action that sends. No Bot can propose it.
pub const SEND: &str = "channel/send";
/// How long the platform has to take a message.
pub const SEND_MS: u64 = 15_000;

const PAGE: u32 = 64;
const MAX_CONFLICTS: usize = 32;
// Ensures per-call uniqueness within one process even when `Environment::fill_random` is constant.
static NEXT_CLAIM: AtomicU64 = AtomicU64::new(0);

/// The adapter of the chat platforms. It verifies and translates; the Host decides.
#[async_trait]
pub trait Platform: Send + Sync {
    /// Sends one message. Whoever is not sure whether it arrived says [`Sent::Unknown`]. It is
    /// dropped after [`SEND_MS`].
    async fn send(&self, message: Outgoing<'_>) -> Sent;

    /// Whether the platform has the delivery with this id. The answer has to be certain, because
    /// one that is not there is sent again.
    async fn find(&self, tenant: &TenantId, platform: &str, delivery: &str) -> Found;

    /// Whether the adapter supports retracting or marking handled an already-accepted message.
    fn supports_retract(&self, _platform: &str) -> bool {
        false
    }

    /// Best-effort retract/update for an already-accepted message. Returns `false` when the
    /// platform does not support it or retraction failed; message history is preserved either way.
    async fn retract(&self, _tenant: &TenantId, _platform: &str, _message_id: &str) -> bool {
        false
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Outgoing<'a> {
    pub tenant: &'a TenantId,
    /// The same in every attempt, so it can be the idempotency key of the platform.
    pub delivery: &'a str,
    pub platform: &'a str,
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

/// A message that came in from a chat platform.
#[derive(Clone, Debug)]
pub struct Incoming {
    pub platform: String,
    /// The id of the message on the platform. It can be unique only within its conversation.
    pub message: String,
    /// The main thread of the Bot in whose conversation it stands.
    pub thread: ThreadId,
    /// It stands in a group, and this is the id of the group.
    pub group: Option<String>,
    pub sender: Sender,
    /// The words of the sender himself, and nothing that he forwarded or quoted.
    pub text: String,
    /// Texts of others that came with it: a message that he forwarded, or one that he replied to.
    /// An adapter must never put them into `text`, because that is what the owner asks for. A
    /// message with only these starts a turn that can answer and ask, and nothing more.
    pub quoted: Vec<String>,
    /// With what it can be answered.
    pub reply: Option<Reply>,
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

/// A delivery whose time has come. See [`Messaging::send`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Due {
    pub tenant: TenantId,
    pub delivery: String,
}

/// `actions` has [`send_action`] in its registry, and its asker calls [`ended`].
#[derive(Clone)]
pub struct Messaging {
    store: Arc<dyn RunStore>,
    actions: Actions,
}

impl fmt::Debug for Messaging {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Messaging").finish_non_exhaustive()
    }
}

impl Messaging {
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
            Some(owner) if owner == *by => Ok(()),
            // Nobody else learns that it exists.
            Some(_) | None => Err(Error::NotFound),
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
        let owner = table::owner(&*self.store, tenant, thread.bot()).await?;
        let owner = owner.ok_or(Error::NotFound)?;
        let heard = hear(&incoming.sender, incoming.group.is_some(), &owner);
        if let Err(why @ (Unheard::InGroup | Unheard::FromBot)) = heard {
            return Ok(Heard::Unheard(why));
        }
        let conversation = incoming.group.as_deref().unwrap_or_default();
        let platform = format!("{}/{conversation}/{}", incoming.platform, incoming.message);
        let key = name(incoming.thread.as_str(), &platform, 0);
        let received = Received {
            key: key.clone(),
            thread: incoming.thread.clone(),
            platform: incoming.platform,
            message: incoming.message,
            at: now,
            became: heard.map_or_else(Became::Unheard, |()| Became::Nothing),
        };
        if let Err(why) = heard {
            self.keep_stranger(tenant, received, now).await?;
            return Ok(Heard::Unheard(why));
        }
        match self.load::<Kept>(tenant, &key).await? {
            Some((kept, _)) => {
                if let Became::Turn(turn) = kept.received.became {
                    return Ok(Heard::Turn(turn));
                }
            }
            None => {
                // Another copy of the owner can be faster, and says the same.
                let row = change(&Kept::new(received, incoming.reply), None)?;
                self.write(tenant, Vec::new(), vec![row]).await?;
            }
        }
        let said = Said {
            thread: incoming.thread,
            new: TurnId::new(name(&key, "turn", 0)).map_err(backend)?,
            message: Message {
                id: key.clone(),
                text: incoming.text,
                quoted: incoming.quoted,
                images: Vec::new(),
                received_at: now,
            },
            request: Request {
                key: format!("channel/{key}"),
                digest: key.clone(),
            },
            coalesce,
        };
        let rules::Reply::Turn(turn) = turns.say(tenant, &owner, said, now).await? else {
            return Err(StoreError::Backend("a message got no turn".into()).into());
        };
        for _ in 0..MAX_CONFLICTS {
            let row = self.load::<Kept>(tenant, &key).await?;
            let Some((mut kept, revision)) = row else {
                break;
            };
            let became = Became::Turn(turn.clone());
            if kept.received.became == became {
                break;
            }
            kept.received.became = became;
            let row = change(&kept, Some(revision))?;
            if self.write(tenant, Vec::new(), vec![row]).await? {
                break;
            }
        }
        Ok(Heard::Turn(turn))
    }

    async fn keep_stranger(
        &self,
        tenant: &TenantId,
        message: Received,
        now: u64,
    ) -> Result<(), StoreError> {
        let thread = message.thread.clone();
        for _ in 0..MAX_CONFLICTS {
            let row = self.load::<Strangers>(tenant, thread.as_str()).await?;
            let (before, revision) = match row {
                Some((before, revision)) => (before, Some(revision)),
                None => (Strangers::none(thread.clone()), None),
            };
            let next = before.with(message.clone(), now);
            if next == before {
                return Ok(());
            }
            let row = change(&next, revision)?;
            if self.write(tenant, Vec::new(), vec![row]).await? {
                return Ok(());
            }
        }
        Err(StoreError::Conflict)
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
                delivery.platform == incoming.platform && delivery.bot == *thread.bot()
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

    /// Messages that came in for a thread, the newest first. Of those that started nothing only the
    /// latest are kept, see [`Strangers`].
    pub async fn received(
        &self,
        tenant: &TenantId,
        thread: &ThreadId,
        limit: u32,
    ) -> Result<Vec<Received>, StoreError> {
        let kept = self.newest::<Kept>(tenant, "thread", thread.as_str(), limit);
        let kept = kept.await?.into_iter().map(|kept| kept.received);
        let strangers = self.load::<Strangers>(tenant, thread.as_str()).await?;
        let strangers = strangers.map(|(row, _)| row.recent(self.now()));
        let strangers = strangers.iter().flat_map(|row| row.messages()).cloned();
        let mut all: Vec<_> = kept.chain(strangers).collect();
        all.sort_by_key(|message| std::cmp::Reverse(message.at));
        all.truncate(limit as usize);
        Ok(all)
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
        platform: String,
        target: String,
    ) -> Result<(), Error> {
        self.switch(tenant, by, bot, Some((platform, target))).await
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
                (Some(before), Some((platform, target))) => {
                    before.platform == *platform && before.target == *target
                }
                (None, None) => true,
                (Some(_), None) | (None, Some(_)) => false,
            };
            if !is_same {
                let count = revision.unwrap_or_default();
                let allowed = to.as_ref().map(|(platform, target)| Allowed {
                    id: name(bot.as_str(), &format!("push/{count}"), 0),
                    platform: platform.clone(),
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
                let waits = found.filter(|(delivery, _)| delivery.waits_until().is_some());
                if let Some((delivery, revision)) = waits {
                    let row = change(&delivery.refused(NoRoute::SwitchedOff), Some(revision))?;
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
                return if self.load::<Delivery>(tenant, &id).await?.is_some() {
                    Ok(id)
                } else {
                    Err(Error::NotAgain)
                };
            }
            let now = self.now();
            if !old.can_be_replaced(now) {
                return Err(Error::NotAgain);
            }
            let (to, check) = match way(&*self.store, tenant, &old, now).await? {
                Ok(way) => ((old.route.clone(), old.platform.clone()), way.check()),
                Err(_) => {
                    let allowed = allowed(&*self.store, tenant, &old.bot).await?;
                    let (allowed, check) = allowed.ok_or(Error::NoRoute)?;
                    (pushed(allowed), check)
                }
            };
            let (old, new) = old.again(id.clone(), to, now).ok_or(Error::NotAgain)?;
            let rows = vec![change(&old, Some(revision))?, change(&new, None)?];
            if self.write(tenant, vec![check], rows).await? {
                return Ok(id);
            }
        }
        Err(StoreError::Conflict.into())
    }

    /// The first time at which there is something to send, retract or clean.
    pub async fn next_wake(&self) -> Result<Option<u64>, StoreError> {
        let mut first = None;
        for area in [Delivery::AREA, Kept::AREA, Strangers::AREA] {
            let rows = self.store.waking_rows(area, u64::MAX, None, 1).await?;
            first = first
                .into_iter()
                .chain(rows.first().map(|row| row.at))
                .min();
        }
        Ok(first)
    }

    /// What has to be sent or retracted now, in all tenants.
    pub async fn due(&self) -> Result<Vec<Due>, StoreError> {
        let rows = table::due(&*self.store, Delivery::AREA, self.now()).await?;
        let due = rows.into_iter().map(|row| Due {
            tenant: row.tenant,
            delivery: row.key,
        });
        Ok(due.collect())
    }

    /// Sends or retracts a message whose time has come. Repeating the call and dropping it are safe.
    pub async fn send(&self, due: &Due) -> Result<(), Error> {
        let Due { tenant, delivery } = due;
        for _ in 0..MAX_CONFLICTS {
            let now = self.now();
            let found = self.load::<Delivery>(tenant, delivery).await?;
            let Some((row, revision)) = found else {
                return Ok(());
            };
            let (next, key, retract, claim, checks) = if let Some(next) = row.start_retraction(now)
            {
                (next, format!("retract/{delivery}"), true, None, Vec::new())
            } else if row.is_due(now) {
                let check = match way(&*self.store, tenant, &row, now).await? {
                    Ok(way) => way.check(),
                    Err(why) => {
                        let next = row.refused(why);
                        let rows = after(&*self.store, tenant, &next, revision, now).await?;
                        if self.write(tenant, Vec::new(), rows).await? {
                            return Ok(());
                        }
                        continue;
                    }
                };
                let mut random = [0; 16];
                self.actions.environment.fill_random(&mut random);
                let seq = NEXT_CLAIM.fetch_add(1, Ordering::Relaxed);
                let claim = name(&format!("{random:?}"), &format!("send/{seq}"), 0);
                let next = row.sending_claimed(now.saturating_add(SEND_MS), claim.clone());
                let key = format!("send/{delivery}/{}", next.attempts);
                (next, key, false, Some(claim), vec![check])
            } else {
                return Ok(());
            };
            let offered = self.actions.registry.action(SEND);
            let attempt = Attempt {
                delivery: delivery.clone(),
                attempt: next.attempts,
                retract,
            };
            let request = ActionRequest {
                key,
                action: SEND.into(),
                contract: offered.map_err(StartError::from)?.contract().clone(),
                input: serde_json::to_string(&attempt).map_err(backend)?,
                connection: None,
            };
            let rows = vec![change(&next, Some(revision))?];
            let started = self.actions.start(tenant, request, rows, checks);
            match started.await {
                Ok(Progress::Ended(_)) => return Ok(()),
                Ok(Progress::Open) => {
                    if let Some(claim) = claim {
                        self.unclear(tenant, &attempt, &claim).await?;
                    }
                    return Ok(());
                }
                // Also when it started and the store said so too late. Then it is not due.
                Err(StartError::Store(StoreError::Conflict)) => {}
                Err(error) => return Err(error.into()),
            }
        }
        Err(StoreError::Conflict.into())
    }

    /// The owner need not wait for the end of the time to see it.
    async fn unclear(
        &self,
        tenant: &TenantId,
        attempt: &Attempt,
        claim: &str,
    ) -> Result<(), StoreError> {
        let found = self.load::<Delivery>(tenant, &attempt.delivery).await?;
        let Some((row, revision)) = found else {
            return Ok(());
        };
        if let Some(next) = row.unclear_claimed(attempt.attempt, claim, self.now()) {
            let row = change(&next, Some(revision))?;
            // Whoever was faster knows more.
            self.write(tenant, Vec::new(), vec![row]).await?;
        }
        Ok(())
    }

    /// Removes the tokens that nothing needs any more and old messages of strangers, in all tenants. One that fails stops no
    /// other one, and stays due.
    pub async fn advance(&self) -> Result<Vec<(WakingRow, StoreError)>, StoreError> {
        let mut failed = Vec::new();
        for row in table::due(&*self.store, Kept::AREA, self.now()).await? {
            if let Err(error) = self.clean(&row.tenant, &row.key).await {
                failed.push((row, error));
            }
        }
        for row in table::due(&*self.store, Strangers::AREA, self.now()).await? {
            if let Err(error) = self.clean_strangers(&row.tenant, &row.key).await {
                failed.push((row, error));
            }
        }
        Ok(failed)
    }

    async fn clean_strangers(&self, tenant: &TenantId, thread: &str) -> Result<(), StoreError> {
        let Some((row, revision)) = self.load::<Strangers>(tenant, thread).await? else {
            return Ok(());
        };
        let row = change(&row.recent(self.now()), Some(revision))?;
        // After a lost race it is still due, or somebody else did it.
        self.write(tenant, Vec::new(), vec![row]).await?;
        Ok(())
    }

    async fn clean(&self, tenant: &TenantId, key: &str) -> Result<(), StoreError> {
        let found = self.load::<Kept>(tenant, key).await?;
        let Some((mut kept, revision)) = found.filter(|(kept, _)| kept.has_token()) else {
            return Ok(());
        };
        // The work of other threads becomes news for the main thread, which changes the root.
        let root = match &kept.received.became {
            Became::Turn(root) => self.load::<Root>(tenant, root.as_str()).await?,
            Became::Nothing | Became::Unheard(_) => None,
        };
        let has_news = root
            .as_ref()
            .is_some_and(|(root, _)| root.reports().is_some());
        let is_open = kept.reply(self.now()).is_some();
        if is_open && (has_news || self.is_needed(tenant, &kept.received).await?) {
            kept.check_at = u64::MAX;
        } else {
            kept.forget();
        }
        let row = change(&kept, Some(revision))?;
        let checks = root
            .iter()
            .map(|(root, revision)| table::check(root, *revision));
        // After a lost race it is still due, or somebody else did it.
        self.write(tenant, checks.collect(), vec![row]).await?;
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
