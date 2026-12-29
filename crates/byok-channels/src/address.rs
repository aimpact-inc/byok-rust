//! A chat with one bot, as the text that the Host keeps. The Host does not know which bot a message
//! came to, so the text has to say it.

use std::fmt;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Address<'a> {
    pub bot: &'a str,
    pub chat: &'a str,
}

impl<'a> Address<'a> {
    /// Both ids are numbers. Anything else could reach another path of the API.
    pub fn parse(text: &'a str) -> Option<Self> {
        let (bot, chat) = text.split_once('/')?;
        (is_id(bot) && is_id(chat)).then_some(Self { bot, chat })
    }

    /// The id of a message. Telegram counts the messages of each chat on its own.
    pub fn message(&self, id: &str) -> String {
        format!("{self}/{id}")
    }
}

impl fmt::Display for Address<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}/{}", self.bot, self.chat)
    }
}

/// The id that the platform gave a message, from [`Address::message`].
pub(crate) fn last(message: &str) -> Option<&str> {
    message.rsplit('/').next().filter(|id| is_id(id))
}

pub(crate) fn is_id(text: &str) -> bool {
    let digits = text.strip_prefix('-').unwrap_or(text);
    !digits.is_empty() && digits.bytes().all(|byte| byte.is_ascii_digit())
}
