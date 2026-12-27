//! Where a message goes: back to the one that it answers, or where the owner allowed it.

use crate::rules::messaging::{Received, Strangers};
use crate::store::NEWEST_FIRST;
use crate::store::rows::Record;
use crate::{BotId, PersonId};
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

/// The row of a message of the owner.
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
    /// `None` when nothing needs it any more.
    token: Option<String>,
    expires_at: u64,
}

impl Kept {
    pub fn new(received: Received, reply: Option<Reply>) -> Self {
        Self {
            received,
            reply: reply.map(|reply| Secret {
                token: Some(reply.token.0),
                expires_at: reply.expires_at,
            }),
            check_at: u64::MAX,
        }
    }

    /// The platform gave something to answer it with, also when that is over.
    pub fn had_reply(&self) -> bool {
        self.reply.is_some()
    }

    pub fn has_token(&self) -> bool {
        self.reply.as_ref().is_some_and(|it| it.token.is_some())
    }

    /// With what it can be answered at this time.
    pub fn reply(&self, now: u64) -> Option<Reply> {
        let secret = self.reply.as_ref().filter(|it| it.expires_at > now)?;
        Some(Reply {
            token: Token(secret.token.clone()?),
            expires_at: secret.expires_at,
        })
    }

    pub fn forget(&mut self) {
        if let Some(secret) = &mut self.reply {
            secret.token = None;
        }
    }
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
        let reply = self.reply.as_ref().filter(|it| it.token.is_some())?;
        Some(self.check_at.min(reply.expires_at))
    }
}

impl Record for Strangers {
    const AREA: &'static str = "bot.strangers";

    fn key(&self) -> String {
        self.thread.to_string()
    }

    fn wake(&self) -> Option<u64> {
        self.forget_at()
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
    #[serde(rename = "channel")]
    pub platform: String,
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
