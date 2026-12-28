//! Passing on what somebody said, in the words of the one who said it.
//!
//! A quote is content and not a request of whoever passes it on. It keeps the authority of its
//! author, so passing something on never makes it weigh more.

use super::thread::New;
use super::{
    Authority, Bot, Decision, Ending, Lane, Message, Refusal, Source, Thread, Turn, TurnEnd,
    new_root,
};
use crate::{BotId, TurnId};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Quote {
    /// Where it was said first. A forward of a forward keeps this.
    pub turn: TurnId,
    /// Of what was said.
    pub authority: Authority,
    pub said: Said,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "said", rename_all = "snake_case")]
pub enum Said {
    /// By the owner. Always the whole message: a part of it can say the opposite.
    Message {
        message: Message,
    },
    Reply {
        bot: BotId,
        text: String,
    },
}

/// What the owner forwards.
#[derive(Clone, Debug)]
pub enum Forwarded<'a> {
    /// One message of the owner in this turn.
    Message { turn: &'a Turn, id: &'a str },
    /// What this turn quotes itself.
    Quote { turn: &'a Turn },
    /// The reply of the turn.
    Reply {
        /// The thread of the turn.
        thread: &'a Thread,
        turn: &'a Turn,
        end: &'a TurnEnd,
        /// As it is stored.
        text: String,
    },
}

impl Turn {
    /// A message of the owner in this turn.
    pub(super) fn quote(&self, id: &str) -> Option<Quote> {
        let Source::Owner { messages, .. } = &self.source else {
            return None;
        };
        let message = messages.iter().find(|message| message.id == id)?.clone();
        Some(Quote {
            turn: self.id.clone(),
            authority: self.authority,
            said: Said::Message { message },
        })
    }
}

impl Forwarded<'_> {
    fn quote(self) -> Result<Quote, Refusal> {
        match self {
            Self::Message { turn, id } => turn.quote(id).ok_or(Refusal::NoMessage),
            Self::Quote { turn } => match &turn.source {
                Source::Forward { quote, .. } => Ok(quote.clone()),
                Source::Owner { .. }
                | Source::Event { .. }
                | Source::Dream { .. }
                | Source::Bot { .. }
                | Source::Reports { .. }
                | Source::Answer { .. }
                | Source::Action { .. } => Err(Refusal::NoMessage),
            },
            Self::Reply {
                thread,
                turn,
                end,
                text,
            } => {
                turn.is(&end.turn)?;
                if turn.thread != *thread.id() {
                    return Err(Refusal::WrongRow);
                }
                let bot = thread.bot().clone();
                match end.ending {
                    Ending::Succeeded { .. } => Ok(Quote {
                        turn: turn.id.clone(),
                        authority: turn.authority.min(Authority::Bot),
                        said: Said::Reply { bot, text },
                    }),
                    Ending::Failed { .. } | Ending::Cancelled | Ending::Superseded => {
                        Err(Refusal::NoMessage)
                    }
                }
            }
        }
    }
}

/// The owner passes something on, as a new request with a budget of its own.
pub(super) fn forward(
    bot: &Bot,
    thread: &Thread,
    new: TurnId,
    audience: super::messaging::Audience,
    what: Forwarded<'_>,
    note: Option<String>,
    now: u64,
) -> Result<Decision, Refusal> {
    thread.belongs_to(bot.id())?;
    bot.takes_work()?;
    let quote = what.quote()?;
    let new = New {
        root: new.clone(),
        id: new,
        lane: Lane::Foreground,
        authority: quote.authority,
        audience,
        work_class: super::work::WorkClass::Required,
        source: Source::Forward { quote, note },
        joins_until: None,
    };
    new_root(thread.clone(), new, now, Vec::new())
}
