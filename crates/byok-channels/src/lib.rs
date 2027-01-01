//! Chat connections for [`byok_bot_collaboration::messaging`].
//!
//! The product adds each connected [`Bot`] to the [`Channels`], which are the [`Platform`] of its
//! [`Messaging`](byok_bot_collaboration::messaging::Messaging), and gives [`Bot::listen`] a task.
//! Native Telegram and Discord listeners take direct messages. See [chat] for the other modes. The product says in [`Desk::seat`] whom an account belongs to, and
//! the Host decides the rest.
//!
//! The transports follow <https://github.com/yetone/alma>; see `NOTICE` of the repository.

mod address;
pub mod chat;
mod discord;
mod http;
mod inbox;
mod send;
mod telegram;
mod text;

pub use discord::Discord;
pub use http::{Http, InvalidProxy};
pub use inbox::{Account, Desk, Inbox, Seat};
pub use send::{Refusal, Words};
pub use telegram::Telegram;

use address::Address;
use async_trait::async_trait;
use byok_bot_collaboration::messaging::{Found, Outgoing, Platform, Sent, To};
use byok_kernel::TenantId;
use parking_lot::RwLock;
use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

/// Why a token gives no Bot.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum ConnectError {
    #[error("the platform does not know this token")]
    Unauthorized,
    #[error("the platform cannot be reached or gives no answer")]
    Unreachable,
}

/// Why nothing comes in any more. Listening again changes nothing until a person did something.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum Stopped {
    #[error("the platform does not know the token any more")]
    Unauthorized,
    /// Telegram gives the messages of a bot to one reader only.
    #[error("another program or a webhook reads the messages of this bot")]
    TakenOver,
    #[error("the platform closed the connection for good with code {0}")]
    Closed(u16),
}

/// The account of a bot on one platform.
#[derive(Clone, Debug)]
pub enum Bot {
    Telegram(Telegram),
    Discord(Discord),
}

impl From<Telegram> for Bot {
    fn from(bot: Telegram) -> Self {
        Self::Telegram(bot)
    }
}

impl From<Discord> for Bot {
    fn from(bot: Discord) -> Self {
        Self::Discord(bot)
    }
}

impl Bot {
    pub fn platform(&self) -> &'static str {
        match self {
            Self::Telegram(_) => telegram::PLATFORM,
            Self::Discord(_) => discord::PLATFORM,
        }
    }

    /// The id of the bot on its platform.
    pub fn id(&self) -> &str {
        match self {
            Self::Telegram(bot) => bot.id(),
            Self::Discord(bot) => bot.id(),
        }
    }

    /// The name under which a person finds it.
    pub fn name(&self) -> &str {
        match self {
            Self::Telegram(bot) => bot.name(),
            Self::Discord(bot) => bot.name(),
        }
    }

    /// Reads messages until that is impossible, and survives a lost connection. Whoever wants to
    /// stop drops it. One bot must have one listener.
    pub async fn listen(&self, tenant: &TenantId, inbox: &Inbox) -> Stopped {
        match self {
            Self::Telegram(bot) => bot.listen(tenant, inbox).await,
            Self::Discord(bot) => bot.listen(tenant, inbox).await,
        }
    }
}

/// The bots of all tenants. A message leaves only through a bot of its own tenant.
pub struct Channels {
    words: Arc<dyn Words>,
    chats: chat::Links,
    bots: RwLock<BTreeMap<(TenantId, &'static str, String), Bot>>,
}

impl fmt::Debug for Channels {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Channels").finish_non_exhaustive()
    }
}

impl Channels {
    pub fn new(words: Arc<dyn Words>) -> Self {
        let bots = RwLock::default();
        Self {
            words,
            bots,
            chats: Default::default(),
        }
    }

    /// Replaces the same bot with another token.
    pub fn add(&self, tenant: TenantId, bot: Bot) {
        let key = (tenant, bot.platform(), bot.id().to_owned());
        self.bots.write().insert(key, bot);
    }

    /// `false` when it was not there. Its listener is a task of the product.
    pub fn remove(&self, tenant: &TenantId, bot: &Bot) -> bool {
        let key = (tenant.clone(), bot.platform(), bot.id().to_owned());
        self.bots.write().remove(&key).is_some()
    }

    fn bot(&self, tenant: &TenantId, platform: &str, id: &str) -> Option<Bot> {
        let bots = self.bots.read();
        let mut bots = bots.iter();
        let found = bots.find(|((of, on, bot), _)| of == tenant && *on == platform && bot == id);
        found.map(|(_, bot)| bot.clone())
    }
}

#[async_trait]
impl Platform for Channels {
    async fn send(&self, message: Outgoing<'_>) -> Sent {
        let (address, answers) = match message.to {
            To::Reply { message, token } => (token.0.as_str(), address::last(message)),
            To::Push { target } => (target, None),
        };
        let media = match self.words.presentation(message.tenant, message.delivery) {
            chat::Presentation::Text => None,
            chat::Presentation::Approved {
                tenant,
                delivery,
                platform,
                target,
                media,
            } if &tenant == message.tenant
                && delivery == message.delivery
                && platform == message.platform
                && target == address
                && target.starts_with("chat/") =>
            {
                Some(media)
            }
            chat::Presentation::Denied | chat::Presentation::Approved { .. } => {
                return send::refused(
                    &*self.words,
                    "permission_denied",
                    Refusal::Other("permission_denied".into()),
                    None,
                );
            }
        };
        if address.starts_with("chat/") {
            return self.chats.send(&*self.words, message, address, media).await;
        }
        let bot = Address::parse(address)
            .and_then(|to| Some((self.bot(message.tenant, message.platform, to.bot)?, to)));
        let Some((bot, to)) = bot else {
            return send::refused(&*self.words, "not_connected", Refusal::NotConnected, None);
        };
        let text = self.words.content(message.content);
        send::send(&bot, &*self.words, to, answers, message.delivery, &text).await
    }

    /// Neither platform can look for a message by the id of its delivery.
    async fn find(&self, _: &TenantId, _: &str, _: &str) -> Found {
        Found::Unknown
    }
}
