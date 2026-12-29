//! Telegram: <https://core.telegram.org/bots/api>.

use crate::address::Address;
use crate::http::{Answer, Backoff, Http, Lost, ask};
use crate::inbox::{Inbox, Written};
use crate::send::{Part, Posted, not_taken};
use crate::{ConnectError, Stopped};
use byok_kernel::TenantId;
use serde::Deserialize;
use serde_json::{Value, json};
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

pub(crate) const PLATFORM: &str = "telegram";
pub(crate) const MAX_TEXT: usize = 4096;
const API: &str = "https://api.telegram.org";
const HOLD_SECONDS: u64 = 25;
const ANSWER_IN: Duration = Duration::from_secs(10);
/// A poll of a process that just ended can still be open, and is in the way for a moment.
const MAX_CONFLICTS: u32 = 4;

/// A bot of Telegram. Its updates must not go to a webhook.
#[derive(Clone)]
pub struct Telegram(Arc<Inner>);

struct Inner {
    http: Http,
    /// With the token.
    base: String,
    id: String,
    name: String,
}

impl fmt::Debug for Telegram {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("Telegram").field(&self.0.id).finish()
    }
}

#[derive(Deserialize)]
struct User {
    id: i64,
    #[serde(default)]
    is_bot: bool,
    #[serde(default)]
    first_name: String,
    username: Option<String>,
}

#[derive(Deserialize)]
struct Chat {
    id: i64,
    #[serde(rename = "type")]
    kind: String,
}

#[derive(Deserialize)]
struct Quote {
    text: String,
}

#[derive(Deserialize)]
struct Quoted {
    text: Option<String>,
    caption: Option<String>,
}

#[derive(Deserialize)]
struct Message {
    message_id: i64,
    from: Option<User>,
    chat: Chat,
    text: Option<String>,
    caption: Option<String>,
    forward_origin: Option<Value>,
    /// The bot that wrote the text, when the person only picked it.
    via_bot: Option<Value>,
    reply_to_message: Option<Quoted>,
    quote: Option<Quote>,
}

impl Message {
    fn written(self, bot: &str) -> Option<Written> {
        let from = self.from.filter(|from| !from.is_bot)?;
        if self.chat.kind != "private" {
            return None;
        }
        let text = self.text.or(self.caption).unwrap_or_default();
        let answered = self.reply_to_message;
        let answered = answered.and_then(|message| message.text.or(message.caption));
        let answered = self.quote.map(|quote| quote.text).or(answered);
        let mut quoted: Vec<_> = answered.into_iter().collect();
        let is_own = self.forward_origin.is_none() && self.via_bot.is_none();
        let own = if is_own {
            text
        } else {
            quoted.push(text);
            String::new()
        };
        let chat = self.chat.id.to_string();
        let to = Address { bot, chat: &chat };
        let who = (
            from.id.to_string(),
            from.username.unwrap_or(from.first_name),
        );
        Written::new(
            PLATFORM,
            to,
            who,
            &self.message_id.to_string(),
            (own, quoted),
        )
    }
}

impl Telegram {
    pub async fn connect(http: &Http, token: &str) -> Result<Self, ConnectError> {
        Self::connect_at(http, API, token).await
    }

    /// With a Bot API server of one's own, such as `https://telegram.example.com`.
    pub async fn connect_at(http: &Http, api: &str, token: &str) -> Result<Self, ConnectError> {
        let is_token = |byte: u8| byte.is_ascii_alphanumeric() || b":-_".contains(&byte);
        if token.is_empty() || !token.bytes().all(is_token) {
            return Err(ConnectError::Unauthorized);
        }
        let mut bot = Inner {
            http: http.clone(),
            base: format!("{}/bot{token}", api.trim_end_matches('/')),
            id: String::new(),
            name: String::new(),
        };
        let answer = bot.call("getMe", &json!({}), ANSWER_IN).await;
        let answer = answer.map_err(|_| ConnectError::Unreachable)?;
        if matches!(answer.status, 401 | 404) {
            return Err(ConnectError::Unauthorized);
        }
        let me = User::deserialize(&answer.body["result"]);
        let me = me.map_err(|_| ConnectError::Unreachable)?;
        bot.id = me.id.to_string();
        bot.name = me.username.unwrap_or(me.first_name);
        Ok(Self(Arc::new(bot)))
    }

    pub(crate) fn id(&self) -> &str {
        &self.0.id
    }

    pub(crate) fn name(&self) -> &str {
        &self.0.name
    }

    /// Telegram keeps an update until a poll asks for a later one. So the poll that follows waits
    /// for the Host, and a process that dies finds the update again.
    pub(crate) async fn listen(&self, tenant: &TenantId, inbox: &Inbox) -> Stopped {
        let mut offset = None;
        let mut conflicts = 0;
        let mut backoff = Backoff::default();
        loop {
            let mut body = json!({"timeout": HOLD_SECONDS, "allowed_updates": ["message"]});
            if let Some(offset) = offset {
                body["offset"] = json!(offset);
            }
            let at_most = Duration::from_secs(HOLD_SECONDS) + ANSWER_IN;
            let answer = self.0.call("getUpdates", &body, at_most).await;
            let status = answer.as_ref().map_or(0, |answer| answer.status);
            conflicts = if status == 409 { conflicts + 1 } else { 0 };
            let updates = match &answer {
                Ok(answer) if status == 200 => answer.body["result"].as_array(),
                _ if matches!(status, 401 | 404) => return Stopped::Unauthorized,
                _ if conflicts == MAX_CONFLICTS => return Stopped::TakenOver,
                Ok(_) | Err(_) => None,
            };
            let Some(updates) = updates else {
                log::warn!("Telegram gives no updates: status {status}");
                backoff.wait().await;
                continue;
            };
            backoff.reset();
            for update in updates {
                // One that this build cannot read is not worth all that come after it.
                let message = Message::deserialize(&update["message"]).ok();
                if let Some(written) = message.and_then(|it| it.written(&self.0.id)) {
                    inbox.take(tenant, written).await;
                }
                if let Some(id) = update["update_id"].as_i64() {
                    offset = Some(id + 1);
                }
            }
        }
    }

    pub(crate) async fn post(&self, part: Part<'_>) -> Posted {
        let mut body = json!({"chat_id": part.to.chat, "text": part.text});
        if let Some(id) = part.answers.and_then(|id| id.parse::<i64>().ok()) {
            body["reply_parameters"] =
                json!({"message_id": id, "allow_sending_without_reply": true});
        }
        let answer = match self.0.call("sendMessage", &body, part.at_most).await {
            Ok(answer) => answer,
            Err(lost) => return lost.into(),
        };
        if answer.status == 200 {
            return match answer.body["result"]["message_id"].as_i64() {
                Some(id) => Posted::Taken(part.to.message(&id.to_string())),
                None => Posted::Perhaps("an answer without a message".into()),
            };
        }
        let said = answer.body["description"].as_str().unwrap_or_default();
        let wait = answer.body["parameters"]["retry_after"].as_f64();
        not_taken(&answer, (None, said), wait)
    }
}

impl Inner {
    async fn call(&self, method: &str, body: &Value, at_most: Duration) -> Result<Answer, Lost> {
        let request = self.http.0.post(format!("{}/{method}", self.base));
        let request = request.header(reqwest::header::CONTENT_TYPE, "application/json");
        ask(request.body(body.to_string()), at_most).await
    }
}
