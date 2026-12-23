//! Where a message goes: back to the one that it answers, or where the owner allowed it.

use crate::rules::channel::Unheard;
use crate::store::NEWEST_FIRST;
use crate::store::rows::Record;
use crate::{BotId, PersonId, ThreadId, TurnId};
use byok_store::runs::Place;
use serde::{Deserialize, Serialize};
use std::fmt;

/// A secret of the platform with which one message can be answered. It stands in the row of that
/// message until nothing can use it any more, and nowhere else.
#[derive(Clone, PartialEq, Eq)]
pub struct Token(pub String);

impl fmt::Debug for Token {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Token")
    }
}

/// A message can be answered until then.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Reply {
    pub token: Token,
    pub expires_at: u64,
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
}

/// The row of a message that came in.
#[derive(Clone, Serialize, Deserialize)]
pub(super) struct Kept {
    pub received: Received,
    /// Only this module turns it into a [`Reply`], and nothing else can be written out with it.
    reply: Option<Secret>,
    /// When to see whether anything still needs the token.
    pub check_at: u64,
}

#[derive(Clone, Serialize, Deserialize)]
struct Secret {
    token: String,
    expires_at: u64,
}

impl Kept {
    pub fn new(received: Received, reply: Option<Reply>) -> Self {
        Self {
            received,
            reply: reply.map(|reply| Secret {
                token: reply.token.0,
                expires_at: reply.expires_at,
            }),
            check_at: u64::MAX,
        }
    }

    pub fn has_reply(&self) -> bool {
        self.reply.is_some()
    }

    /// With what it can be answered at this time.
    pub fn reply(&self, now: u64) -> Option<Reply> {
        let secret = self.reply.as_ref()?;
        (secret.expires_at > now).then(|| Reply {
            token: Token(secret.token.clone()),
            expires_at: secret.expires_at,
        })
    }

    pub fn forget(&mut self) {
        self.reply = None;
    }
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

impl Record for Kept {
    const AREA: &'static str = "bot.received";

    fn key(&self) -> String {
        self.received.key.clone()
    }

    fn places(&self) -> Vec<Place> {
        vec![Place {
            index: "thread".into(),
            group: self.received.thread.to_string(),
            at: NEWEST_FIRST.saturating_sub(self.received.at),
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
