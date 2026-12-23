//! Where a message goes: back to the one that it answers, or where the owner allowed it.

use crate::store::NEWEST_FIRST;
use crate::store::rows::Record;
use crate::{BotId, PersonId, ThreadId, TurnId};
use byok_store::runs::Place;
use serde::{Deserialize, Serialize};
use std::fmt;

/// A secret of the platform with which one message can be answered. It stands in the row of that
/// message until nothing can use it any more, and nowhere else.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Token(pub String);

impl fmt::Debug for Token {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Token")
    }
}

/// A message can be answered until then.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Reply {
    pub token: Token,
    pub expires_at: u64,
}

/// By which way a message leaves. It names the row that says whether the way is still open.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "by", content = "id", rename_all = "snake_case")]
pub(super) enum Route {
    /// The key of a [`Received`].
    Reply(String),
    /// The id of an [`Allowed`].
    Push(String),
}

impl fmt::Display for Route {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Reply(id) => write!(f, "reply/{id}"),
            Self::Push(id) => write!(f, "push/{id}"),
        }
    }
}

/// A message that came in, without its text: that stands in the turn.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Received {
    /// The same platform message has the same key.
    pub key: String,
    pub thread: ThreadId,
    pub channel: String,
    /// The id of the message on the platform.
    pub message: String,
    pub at: u64,
    pub became: Became,
    pub(super) reply: Option<Reply>,
    /// When to see whether anything still needs the token.
    pub(super) check_at: u64,
}

/// Every message of a person has a place where the owner can see what became of it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "became", content = "turn", rename_all = "snake_case")]
pub enum Became {
    /// It has not reached its thread. The platform delivers it again.
    Nothing,
    /// The turn that answers it.
    Turn(TurnId),
    Unheard(Unheard),
}

/// Why a message starts nothing.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Unheard {
    /// Nobody could verify who sent it.
    NotVerified,
    NotTheOwner,
    /// Bots must not set each other off.
    FromBot,
    /// Nobody can say yet who may talk with a Bot in a group.
    InGroup,
}

impl Record for Received {
    const AREA: &'static str = "bot.received";

    fn key(&self) -> String {
        self.key.clone()
    }

    fn places(&self) -> Vec<Place> {
        vec![Place {
            index: "thread".into(),
            group: self.thread.to_string(),
            at: NEWEST_FIRST.saturating_sub(self.at),
        }]
    }

    fn wake(&self) -> Option<u64> {
        let reply = self.reply.as_ref()?;
        Some(self.check_at.min(reply.expires_at))
    }
}

/// Where a Bot may write to the owner without a message that it answers. There is one row for each
/// Bot, and nothing in it unless the owner allowed it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Push {
    pub bot: BotId,
    pub allowed: Option<Allowed>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Allowed {
    /// A new permission has a new id, so what waited for an old one does not go out with it.
    pub id: String,
    pub channel: String,
    /// The address on the platform.
    pub target: String,
    pub by: PersonId,
    pub at: u64,
}

impl Record for Push {
    const AREA: &'static str = "bot.push";

    fn key(&self) -> String {
        self.bot.to_string()
    }
}
