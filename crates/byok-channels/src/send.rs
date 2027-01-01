//! One message of the Host on its way to a platform.

use crate::Bot;
use crate::address::Address;
use crate::http::{Answer, Lost};
use crate::text::split;
use byok_bot_collaboration::messaging::{Content, SEND_MS, Sent};
use std::time::Duration;
use tokio::time::{Instant, sleep};

/// The Host stops waiting after [`SEND_MS`]. Until then it has to know what happened.
const AT_MOST: Duration = Duration::from_millis(SEND_MS - 2_000);
const UNREACHABLE_MS: u64 = 5_000;

/// Why a platform did not take a message, for the words that the owner reads.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Refusal {
    /// The product removed the bot, or the address is not one of [`Account`](crate::Account).
    NotConnected,
    Unreachable,
    /// The token is not valid any more.
    Unauthorized,
    /// The person blocked the bot, or takes no messages from it.
    Blocked,
    Busy,
    /// Something else, in the words of the platform.
    Other(String),
}

/// The language of the product.
pub trait Words: Send + Sync {
    /// Resolve the durable delivery against the product's trusted permission record.
    /// Return Denied for missing or revoked grants on rich messages, including retries.
    fn presentation(
        &self,
        _tenant: &byok_kernel::TenantId,
        _delivery: &str,
    ) -> crate::chat::Presentation {
        crate::chat::Presentation::Text
    }

    /// What the owner reads. A question, a card or another thread needs a hint where to answer.
    /// It is sent as it is: Discord shows Markdown, Telegram shows plain text.
    fn content(&self, content: &Content) -> String;

    /// Why a message did not arrive, and what the owner can do.
    fn refused(&self, why: &Refusal) -> String;
}

/// What became of one part.
pub(crate) enum Posted {
    Taken(String),
    Refused {
        code: String,
        why: Refusal,
        again: Option<u64>,
    },
    Perhaps(String),
}

pub(crate) struct Part<'a> {
    pub to: Address<'a>,
    /// The message that it answers.
    pub answers: Option<&'a str>,
    pub delivery: &'a str,
    pub index: usize,
    pub text: &'a str,
    pub at_most: Duration,
}

pub(crate) fn refused(words: &dyn Words, code: &str, why: Refusal, again: Option<u64>) -> Sent {
    Sent::Refused {
        code: code.into(),
        words: words.refused(&why),
        again,
    }
}

/// Once a part arrived the message is not refused any more, because then the Host would send all
/// of it again.
pub(crate) async fn send(
    bot: &Bot,
    words: &dyn Words,
    to: Address<'_>,
    answers: Option<&str>,
    delivery: &str,
    text: &str,
) -> Sent {
    let until = Instant::now() + AT_MOST;
    let max = match bot {
        Bot::Telegram(_) => crate::telegram::MAX_TEXT,
        Bot::Discord(_) => crate::discord::MAX_TEXT,
    };
    let parts = split(text, max);
    let mut first = None;
    for (index, text) in parts.iter().enumerate() {
        let id = loop {
            let at_most = until.saturating_duration_since(Instant::now());
            let part = Part {
                to,
                answers: answers.filter(|_| index == 0),
                delivery,
                index,
                text,
                at_most,
            };
            let posted = match bot {
                Bot::Telegram(bot) => bot.post(part).await,
                Bot::Discord(bot) => bot.post(part).await,
            };
            let unknown = |why: &str| Sent::Unknown {
                why: format!("part {} of {}: {why}", index + 1, parts.len()),
            };
            match posted {
                Posted::Taken(id) => break id,
                Posted::Perhaps(why) => return unknown(&why),
                Posted::Refused { code, why, again } if first.is_none() => {
                    return refused(words, &code, why, again);
                }
                Posted::Refused { code, again, .. } => {
                    let pause = again.map(|ms| Duration::from_millis(ms.max(100)));
                    let left = until.saturating_duration_since(Instant::now());
                    match pause.filter(|pause| *pause < left) {
                        Some(pause) => sleep(pause).await,
                        None => return unknown(&code),
                    }
                }
            }
        };
        first.get_or_insert(id);
    }
    match first {
        Some(message) => Sent::Taken { message },
        None => refused(words, "empty", Refusal::Other("empty message".into()), None),
    }
}

/// `said` is the code of the platform and its description.
pub(crate) fn not_taken(answer: &Answer, said: (Option<i64>, &str), wait: Option<f64>) -> Posted {
    let status = answer.status;
    let code = said
        .0
        .map_or_else(|| status.to_string(), |code| code.to_string());
    let (why, again) = match status {
        401 => (Refusal::Unauthorized, None),
        403 => (Refusal::Blocked, None),
        429 => {
            let seconds = wait.or(answer.retry_after).unwrap_or(5.0);
            let ms = Duration::try_from_secs_f64(seconds).unwrap_or(Duration::from_secs(60));
            let ms = u64::try_from(ms.as_millis()).unwrap_or(u64::MAX);
            (Refusal::Busy, Some(ms.saturating_add(1)))
        }
        400..=499 if status != 408 => (Refusal::Other(said.1.into()), None),
        // The platform can have taken it before it failed.
        _ => return Posted::Perhaps(format!("status {status}")),
    };
    Posted::Refused { code, why, again }
}

impl From<Lost> for Posted {
    fn from(lost: Lost) -> Self {
        match lost {
            Lost::NotSent => Self::Refused {
                code: "unreachable".into(),
                why: Refusal::Unreachable,
                again: Some(UNREACHABLE_MS),
            },
            Lost::Perhaps(why) => Self::Perhaps(why.into()),
        }
    }
}
