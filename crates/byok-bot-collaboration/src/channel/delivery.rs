//! One message on its way out, and what is known about it.

use super::route::Route;
use crate::store::NEWEST_FIRST;
use crate::store::rows::Record;
use crate::{BotId, CardId, QuestionId, ThreadId, TurnId};
use byok_store::runs::Place;
use serde::{Deserialize, Serialize};

const MAX_ATTEMPTS: u32 = 3;
const PAUSE_MS: u64 = 1_000;
/// Nobody waits longer for the platform. The owner can send the message again.
const MAX_PAUSE_MS: u64 = 60_000;

/// What the owner reads. The product writes the words around it, and the link to the thread.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "content", rename_all = "snake_case")]
pub enum Content {
    Answer {
        text: String,
    },
    Question {
        question: QuestionId,
        text: String,
    },
    Card {
        card: CardId,
        /// Words of the Bot. The card has the whole proposal.
        summary: String,
    },
    /// Another thread than the main one waits for the owner. What it asks stands in the thread.
    NeedsYou {
        thread: ThreadId,
        title: String,
        why: Waits,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Waits {
    Question,
    Card,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Delivery {
    /// The platform gets it as its idempotency key.
    pub id: String,
    pub bot: BotId,
    /// The turn that made it.
    pub turn: TurnId,
    pub created_at: u64,
    pub channel: String,
    pub content: Content,
    /// The one that the owner sent again with this one.
    pub again: Option<String>,
    pub(super) route: Route,
    pub(super) state: State,
    pub(super) attempts: u32,
    /// The owner sent it again. What becomes of this one is history.
    pub(super) is_replaced: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub(super) enum State {
    Waiting {
        at: u64,
    },
    /// After this time nobody sends it any more, and nobody knows whether it arrived.
    Sending {
        until: u64,
    },
    Arrived {
        message: Option<String>,
    },
    Refused(Refused),
}

/// Why a message certainly did not arrive.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "why", rename_all = "snake_case")]
pub enum Refused {
    /// The platform did not take it. The owner reads `words`, which say what he can do.
    Platform { code: String, words: String },
    /// It got lost on the way each time. The owner can send it again.
    Lost,
    /// Too late for an answer to the message of the owner, and he has allowed no other messages.
    /// He can allow them and send it again.
    TooLate,
    /// The owner switched these messages off.
    SwitchedOff,
}

/// What the owner sees.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Shown<'a> {
    OnItsWay,
    Arrived,
    Refused(&'a Refused),
    /// Perhaps it did not arrive. The reason stands in the record of its action, because the owner
    /// can do the same in every case: look, and send it again.
    Unknown,
}

/// Why one attempt certainly sent nothing.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "failed", rename_all = "snake_case")]
pub(super) enum Failed {
    Platform {
        code: String,
        words: String,
        /// Whether to try again, and after how long.
        again: Option<u64>,
    },
    NotThere,
    NoRoute(NoRoute),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum NoRoute {
    TooLate,
    SwitchedOff,
}

impl From<NoRoute> for Refused {
    fn from(why: NoRoute) -> Self {
        match why {
            NoRoute::TooLate => Self::TooLate,
            NoRoute::SwitchedOff => Self::SwitchedOff,
        }
    }
}

impl Record for Delivery {
    const AREA: &'static str = "bot.delivery";

    fn key(&self) -> String {
        self.id.clone()
    }

    fn places(&self) -> Vec<Place> {
        let place = |index: &str, group, at| Place {
            index: index.into(),
            group,
            at,
        };
        let newest_first = NEWEST_FIRST.saturating_sub(self.created_at);
        let mut places = vec![place("bot", self.bot.to_string(), newest_first)];
        if self.is_open() {
            places.push(place("open", self.route.to_string(), self.created_at));
        }
        places
    }

    fn wake(&self) -> Option<u64> {
        match self.state {
            State::Waiting { at } => Some(at),
            State::Sending { .. } | State::Arrived { .. } | State::Refused(_) => None,
        }
    }
}

impl Delivery {
    pub fn shown(&self, now: u64) -> Shown<'_> {
        match &self.state {
            State::Waiting { .. } => Shown::OnItsWay,
            State::Sending { until } if now < *until => Shown::OnItsWay,
            State::Sending { .. } => Shown::Unknown,
            State::Arrived { .. } => Shown::Arrived,
            State::Refused(why) => Shown::Refused(why),
        }
    }

    /// The id of the message on the platform, when it told one.
    pub fn message(&self) -> Option<&str> {
        match &self.state {
            State::Arrived { message } => message.as_deref(),
            State::Waiting { .. } | State::Sending { .. } | State::Refused(_) => None,
        }
    }

    /// It can still use its route.
    fn is_open(&self) -> bool {
        match self.state {
            State::Waiting { .. } => true,
            State::Sending { .. } => !self.is_replaced,
            State::Arrived { .. } | State::Refused(_) => false,
        }
    }

    fn with(&self, state: State) -> Self {
        Self {
            state,
            ..self.clone()
        }
    }

    pub(super) fn is_due(&self, now: u64) -> bool {
        matches!(self.state, State::Waiting { at } if at <= now)
    }

    /// The next attempt.
    pub(super) fn sending(&self, until: u64) -> Self {
        Self {
            attempts: self.attempts + 1,
            ..self.with(State::Sending { until })
        }
    }

    /// Nobody sends this attempt any more. `None` when that is no news.
    pub(super) fn unclear(&self, attempt: u32, now: u64) -> Option<Self> {
        let is_sending = matches!(self.state, State::Sending { until } if until > now);
        let is_it = is_sending && self.attempts == attempt;
        is_it.then(|| self.with(State::Sending { until: now }))
    }

    /// An attempt has ended. `None` when it does not count any more: an echo was faster, or
    /// another attempt runs.
    pub(super) fn ended(
        &self,
        attempt: u32,
        end: Result<Option<String>, Failed>,
        now: u64,
    ) -> Option<Self> {
        let is_sending = matches!(self.state, State::Sending { .. });
        if !is_sending || self.attempts != attempt {
            return None;
        }
        let failed = match end {
            Ok(message) => return Some(self.with(State::Arrived { message })),
            // The new one is on its way.
            Err(_) if self.is_replaced => return None,
            Err(failed) => failed,
        };
        let (again, refused) = match failed {
            Failed::Platform { code, words, again } => (again, Refused::Platform { code, words }),
            Failed::NotThere => (Some(0), Refused::Lost),
            Failed::NoRoute(why) => (None, why.into()),
        };
        let pause = again.map(|after| after.max(PAUSE_MS << (self.attempts.clamp(1, 8) - 1)));
        let pause = pause.filter(|pause| self.attempts < MAX_ATTEMPTS && *pause <= MAX_PAUSE_MS);
        Some(self.with(match pause {
            Some(pause) => State::Waiting {
                at: now.saturating_add(pause),
            },
            None => State::Refused(refused),
        }))
    }

    /// The platform shows the message. `None` when it cannot be this one, or that is no news.
    pub(super) fn echoed(&self, message: &str) -> Option<Self> {
        let can_be_there = match &self.state {
            State::Waiting { .. } => self.attempts > 0,
            State::Sending { .. } => true,
            State::Arrived { message } => message.is_none(),
            State::Refused(_) => false,
        };
        let message = Some(message.to_owned());
        can_be_there.then(|| self.with(State::Arrived { message }))
    }

    pub(super) fn refused(&self, why: Refused) -> Self {
        self.with(State::Refused(why))
    }

    /// The owner can send it again: it did not arrive, or nobody knows.
    pub(super) fn can_be_replaced(&self, now: u64) -> bool {
        matches!(self.shown(now), Shown::Refused(_) | Shown::Unknown)
    }
}
