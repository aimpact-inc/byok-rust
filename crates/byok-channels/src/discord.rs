//! Discord: <https://docs.discord.com/developers>.

mod gateway;

use crate::address::{Address, is_id};
use crate::http::{Answer, Http, Lost, ask};
use crate::inbox::{Inbox, Written};
use crate::send::{Part, Posted, not_taken};
use crate::{ConnectError, Stopped};
use byok_kernel::TenantId;
use reqwest::Method;
use reqwest::header::{AUTHORIZATION, CONTENT_TYPE, HeaderValue, USER_AGENT};
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};
use std::fmt;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;

pub(crate) const PLATFORM: &str = "discord";
pub(crate) const MAX_TEXT: usize = 2000;
const API: &str = "https://discord.com/api/v10";
const ANSWER_IN: Duration = Duration::from_secs(10);
/// Discord can block other forms of this header. It asks for a URL in the first place, and takes a
/// name too.
const AGENT: &str = concat!(
    "DiscordBot (byok-channels, ",
    env!("CARGO_PKG_VERSION"),
    ")"
);
/// `nonce` takes 25 characters.
const NONCE: usize = 25;
/// Messages that wait for the Host. Only a flood while the store is away has more.
const MAX_WAITING: usize = 1024;

/// A bot of Discord. It needs no privileged intent, because it reads only direct messages.
///
/// Discord repeats what a short break of the connection missed. What people write while nobody
/// listens for longer, or before the process starts again, never comes in.
#[derive(Clone)]
pub struct Discord(Arc<Inner>);

struct Inner {
    http: Http,
    api: String,
    token: String,
    id: String,
    name: String,
}

impl fmt::Debug for Discord {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("Discord").field(&self.0.id).finish()
    }
}

#[derive(Deserialize)]
struct User {
    id: String,
    username: String,
    #[serde(default)]
    bot: bool,
}

#[derive(Deserialize)]
struct Quoted {
    #[serde(default)]
    content: String,
}

#[derive(Deserialize)]
struct Snapshot {
    message: Quoted,
}

#[derive(Deserialize)]
struct Message {
    id: String,
    channel_id: String,
    guild_id: Option<String>,
    author: User,
    webhook_id: Option<String>,
    #[serde(rename = "type")]
    kind: u8,
    #[serde(default)]
    content: String,
    referenced_message: Option<Quoted>,
    /// What the person forwarded.
    #[serde(default)]
    message_snapshots: Vec<Snapshot>,
}

impl Message {
    fn written(self, bot: &str) -> Option<Written> {
        const DEFAULT: u8 = 0;
        const REPLY: u8 = 19;
        let is_direct = self.guild_id.is_none();
        let is_person = !self.author.bot && self.webhook_id.is_none();
        if !is_direct || !is_person || !matches!(self.kind, DEFAULT | REPLY) {
            return None;
        }
        let forwarded = self.message_snapshots.into_iter().map(|it| it.message);
        let quoted = self.referenced_message.into_iter().chain(forwarded);
        let quoted = quoted.map(|it| it.content).collect();
        let to = Address {
            bot,
            chat: &self.channel_id,
        };
        let who = (self.author.id, self.author.username);
        Written::new(PLATFORM, to, who, &self.id, (self.content, quoted))
    }
}

impl Discord {
    pub async fn connect(http: &Http, token: &str) -> Result<Self, ConnectError> {
        Self::connect_at(http, API, token).await
    }

    /// At another address of the API, such as one behind a gateway.
    pub async fn connect_at(http: &Http, api: &str, token: &str) -> Result<Self, ConnectError> {
        let mut bot = Inner {
            http: http.clone(),
            api: api.trim_end_matches('/').into(),
            token: token.into(),
            id: String::new(),
            name: String::new(),
        };
        if token.is_empty() || bot.authorization().is_none() {
            return Err(ConnectError::Unauthorized);
        }
        let answer = bot.call(Method::GET, "/users/@me", None, ANSWER_IN).await;
        let answer = answer.map_err(|_| ConnectError::Unreachable)?;
        if answer.status == 401 {
            return Err(ConnectError::Unauthorized);
        }
        let me = User::deserialize(&answer.body).ok();
        let me = me.filter(|me| is_id(&me.id));
        let me = me.ok_or(ConnectError::Unreachable)?;
        (bot.id, bot.name) = (me.id, me.username);
        Ok(Self(Arc::new(bot)))
    }

    pub(crate) fn id(&self) -> &str {
        &self.0.id
    }

    pub(crate) fn name(&self) -> &str {
        &self.0.name
    }

    /// The Host can be slow, and the heartbeat must not wait for it.
    pub(crate) async fn listen(&self, tenant: &TenantId, inbox: &Inbox) -> Stopped {
        let (heard, mut waiting) = mpsc::channel::<Written>(MAX_WAITING);
        let take = async {
            while let Some(written) = waiting.recv().await {
                inbox.take(tenant, written).await;
            }
        };
        let read = async {
            let hear = |message: &Value| {
                let message = Message::deserialize(message).ok();
                if let Some(written) = message.and_then(|it| it.written(&self.0.id))
                    && heard.try_send(written).is_err()
                {
                    log::warn!("too many messages of Discord wait, and one is dropped");
                }
            };
            let stopped = gateway::listen(&self.0, &hear).await;
            // Lets `take` finish what waits.
            drop(heard);
            stopped
        };
        tokio::join!(read, take).0
    }

    pub(crate) async fn post(&self, part: Part<'_>) -> Posted {
        // The same part of the same delivery is one message, also when it is sent twice.
        let nonce = Sha256::digest(format!("{}/{}", part.delivery, part.index));
        let nonce = &base16ct::lower::encode_string(&nonce)[..NONCE];
        let mut body = json!({
            "content": part.text,
            "nonce": nonce,
            "enforce_nonce": true,
            // The words of an agent must not ring anybody.
            "allowed_mentions": {"parse": []},
        });
        if let Some(id) = part.answers {
            body["message_reference"] = json!({"message_id": id, "fail_if_not_exists": false});
        }
        let path = format!("/channels/{}/messages", part.to.chat);
        let answer = self.0.call(Method::POST, &path, Some(&body), part.at_most);
        let answer = match answer.await {
            Ok(answer) => answer,
            Err(lost) => return lost.into(),
        };
        if matches!(answer.status, 200 | 201) {
            return match answer.body["id"].as_str() {
                Some(id) => Posted::Taken(part.to.message(id)),
                None => Posted::Perhaps("an answer without a message".into()),
            };
        }
        let said = answer.body["message"].as_str().unwrap_or_default();
        let code = answer.body["code"].as_i64().filter(|code| *code != 0);
        not_taken(&answer, (code, said), answer.body["retry_after"].as_f64())
    }
}

impl Inner {
    /// `None` when the token cannot stand in a header.
    fn authorization(&self) -> Option<HeaderValue> {
        let mut value = HeaderValue::from_str(&format!("Bot {}", self.token)).ok()?;
        value.set_sensitive(true);
        Some(value)
    }

    async fn call(
        &self,
        method: Method,
        path: &str,
        body: Option<&Value>,
        at_most: Duration,
    ) -> Result<Answer, Lost> {
        let request = self.http.0.request(method, format!("{}{path}", self.api));
        let mut request = request.header(USER_AGENT, AGENT);
        if let Some(authorization) = self.authorization() {
            request = request.header(AUTHORIZATION, authorization);
        }
        if let Some(body) = body {
            request = request.header(CONTENT_TYPE, "application/json");
            request = request.body(body.to_string());
        }
        ask(request, at_most).await
    }
}
