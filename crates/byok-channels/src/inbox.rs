//! From a message of a platform to the Host.

use crate::address::Address;
use crate::http::Backoff;
use async_trait::async_trait;
use byok_bot_collaboration::messaging::{Error, Heard, Incoming, Messaging, Reply, Sender, Token};
use byok_bot_collaboration::rules::Coalesce;
use byok_bot_collaboration::store::Error as BotError;
use byok_bot_collaboration::turns::Turns;
use byok_bot_collaboration::{PersonId, ThreadId};
use byok_host::http::Environment;
use byok_kernel::TenantId;
use byok_store::StoreError;
use std::fmt;
use std::sync::Arc;

/// Neither platform ends the time for an answer. After a week the owner may have allowed another
/// address.
const REPLY_MS: u64 = 7 * 24 * 60 * 60 * 1000;

/// Who wrote to a bot, as the platform verified it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Account {
    pub platform: &'static str,
    /// The id of the bot that got the message.
    pub bot: String,
    /// The id of the person. Only this one says who it is.
    pub user: String,
    /// The person chose it and can change it. It is good for showing, and proves nothing.
    pub name: String,
    /// The chat of the two, as the target of
    /// [`Messaging::allow`](byok_bot_collaboration::messaging::Messaging::allow).
    pub address: String,
}

/// Where an account talks.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Seat {
    pub person: PersonId,
    /// The main thread of a Bot.
    pub thread: ThreadId,
}

/// What the product knows about the accounts.
#[async_trait]
pub trait Desk: Send + Sync {
    /// `None` for an account that nobody connected. Its message is dropped, and the product can
    /// offer the account to the owner. An error is asked again until there is an answer.
    async fn seat(
        &self,
        tenant: &TenantId,
        from: &Account,
    ) -> Result<Option<Seat>, Box<dyn std::error::Error + Send + Sync>>;

    /// Opt in per group address. Use a dedicated Bot and main thread for this group.
    /// Only a verified owner addressing that bot can start work there.
    async fn group_seat(
        &self,
        _tenant: &TenantId,
        _from: &Account,
    ) -> Result<Option<Seat>, Box<dyn std::error::Error + Send + Sync>> {
        Ok(None)
    }

    /// What became of a message. After a turn the product wakes its Host. An error is final: this
    /// message is lost, and its sender does not know.
    fn heard(&self, tenant: &TenantId, from: &Account, heard: Result<&Heard, &Error>);
}

/// Where the listeners put what they hear.
#[derive(Clone)]
pub struct Inbox {
    pub messaging: Messaging,
    pub turns: Turns,
    pub coalesce: Coalesce,
    pub desk: Arc<dyn Desk>,
    pub environment: Arc<dyn Environment>,
}

impl fmt::Debug for Inbox {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Inbox").finish_non_exhaustive()
    }
}

/// A direct message of a person.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Written {
    pub from: Account,
    /// From [`Address::message`].
    pub message: String,
    pub text: String,
    pub quoted: Vec<String>,
}

impl Written {
    /// `None` when there is nothing to read, such as a picture without a word.
    pub fn new(
        platform: &'static str,
        to: Address<'_>,
        (user, name): (String, String),
        id: &str,
        (text, mut quoted): (String, Vec<String>),
    ) -> Option<Self> {
        quoted.retain(|text| !text.trim().is_empty());
        let is_empty = text.trim().is_empty() && quoted.is_empty();
        (!is_empty).then(|| Self {
            from: Account {
                platform,
                bot: to.bot.into(),
                user,
                name,
                address: to.to_string(),
            },
            message: to.message(id),
            text,
            quoted,
        })
    }
}

impl Inbox {
    /// Returns when the Host has the message or will never take it, so whoever waits for this
    /// before the platform may forget the message loses none.
    pub(crate) async fn take(&self, tenant: &TenantId, written: Written) {
        self.deliver(tenant, written, false).await;
    }

    pub(crate) async fn deliver(&self, tenant: &TenantId, written: Written, group: bool) {
        let mut backoff = Backoff::default();
        let seat = loop {
            let assignment = if group {
                self.desk.group_seat(tenant, &written.from).await
            } else {
                self.desk.seat(tenant, &written.from).await
            };
            match assignment {
                Ok(Some(seat)) => break seat,
                Ok(None) => return,
                Err(_) => log::warn!("the product cannot say whose account wrote"),
            }
            backoff.wait().await;
        };
        let incoming = Incoming {
            platform: written.from.platform.into(),
            message: written.message,
            thread: seat.thread,
            group: group.then(|| written.from.address.clone()),
            sender: if group {
                Sender::Addressed(seat.person)
            } else {
                Sender::Person(seat.person)
            },
            text: written.text,
            quoted: written.quoted,
            reply: Some(Reply {
                token: Token(written.from.address.clone()),
                expires_at: self.environment.now().saturating_add(REPLY_MS),
            }),
        };
        backoff.reset();
        loop {
            let (turns, incoming) = (&self.turns, incoming.clone());
            let heard = self
                .messaging
                .receive(turns, tenant, incoming, self.coalesce);
            match heard.await {
                Err(error) if may_pass(&error) => {
                    log::warn!("a message of a chat platform cannot be stored now");
                }
                heard => return self.desk.heard(tenant, &written.from, heard.as_ref()),
            }
            backoff.wait().await;
        }
    }
}

/// Whether the same message can be taken later. One that never can must not hold up the others.
fn may_pass(error: &Error) -> bool {
    match error {
        Error::Store(error) | Error::Bot(BotError::Store(error)) => {
            !matches!(error, StoreError::Nul)
        }
        Error::Bot(error) => matches!(error, BotError::Outdated),
        Error::NotFound | Error::NotAgain | Error::NoRoute | Error::Start(_) => false,
    }
}
