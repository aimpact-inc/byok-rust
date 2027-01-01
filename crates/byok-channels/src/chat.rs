//! One optional Node transport per connection. The product owns the UI and credential vault.
//! Keep polling [Chat::next] until closure. Dropping the Chat stops the child.
use crate::{Account, Channels, Inbox, Refusal, Words, inbox::Written, send::refused, text::split};
use base16ct::lower::{decode_vec, encode_string};
use byok_bot_collaboration::messaging::{Outgoing, Sent, To};
use byok_kernel::TenantId;
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{collections::BTreeMap, fmt, io, path::Path, process::Stdio, sync::Arc};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    process::Command,
    sync::{mpsc, oneshot},
    task::JoinHandle,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum App {
    WeChat,
    WeCom,
    Feishu,
    DingTalk,
    Qq,
    Slack,
    Discord,
    Telegram,
    IMessage,
    Local,
}

impl App {
    pub const ALL: [Self; 10] = [
        Self::WeChat,
        Self::WeCom,
        Self::Feishu,
        Self::DingTalk,
        Self::Qq,
        Self::Slack,
        Self::Discord,
        Self::Telegram,
        Self::IMessage,
        Self::Local,
    ];

    pub fn supported(self) -> bool {
        self != Self::IMessage || cfg!(target_os = "macos")
    }

    pub fn platform(self) -> &'static str {
        match self {
            Self::WeChat => "wechat",
            Self::WeCom => "wecom",
            Self::Feishu => "feishu",
            Self::DingTalk => "dingtalk",
            Self::Qq => "qq",
            Self::Slack => "slack",
            Self::Discord => "discord",
            Self::Telegram => "telegram",
            Self::IMessage => "imessage",
            Self::Local => "local",
        }
    }
}

/// Save and Claim are for the authenticated owner's private console only.
#[derive(Deserialize)]
#[serde(tag = "kind", content = "data", rename_all = "snake_case")]
pub enum Event {
    Guide(Value),
    Setup(Value),
    Progress(Value),
    Save(Value),
    Claim(Value),
    Owner(String),
    Ready(Value),
    State(Value),
    Membership(Value),
    Answer(Value),
    Failed(String),
}
impl fmt::Debug for Event {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Event(..)")
    }
}

pub struct Chat {
    tenant: TenantId,
    app: App,
    input: mpsc::Sender<Value>,
    events: mpsc::Receiver<Event>,
    stop: oneshot::Sender<()>,
    task: JoinHandle<io::Result<()>>,
}
impl fmt::Debug for Chat {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Chat(..)")
    }
}
impl Chat {
    /// Stop and reap the transport before reconnecting the same account.
    pub async fn close(self) -> io::Result<()> {
        let _ = self.stop.send(());
        self.task.await.map_err(io::Error::other)?
    }

    async fn command(&self, kind: &str, data: Value) -> io::Result<()> {
        self.input
            .send(json!({"kind":kind,"data":data}))
            .await
            .map_err(|_| io::ErrorKind::BrokenPipe.into())
    }
    /// For QR use None. For local chat supply a stable, unique agent id.
    pub async fn start(
        &self,
        agent: &str,
        fields: Option<BTreeMap<String, String>>,
    ) -> io::Result<()> {
        let mut data = json!({"agent":agent});
        if let Some(fields) = fields {
            data["fields"] = json!(fields);
        }
        self.command("start", data).await
    }
    /// Only pass a Save event from this tenant, app and bot's trusted vault.
    pub async fn resume(&self, saved: Value) -> io::Result<()> {
        if saved["tenant"] != self.tenant.as_str()
            || saved["platform"] != self.app.platform()
            || self.app == App::Local
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "connection belongs to another tenant or platform",
            ));
        }
        self.command("start", json!({"saved":saved})).await
    }
    pub async fn code(&self, code: &str) -> io::Result<()> {
        self.command("code", json!(code)).await
    }
    pub async fn setup(&self, action: Option<&str>) -> io::Result<()> {
        self.command("setup", json!(action)).await
    }
    pub async fn post(&self, text: &str) -> io::Result<()> {
        self.command("post", json!(text)).await
    }
    pub async fn next(&mut self) -> Option<Event> {
        let mut event = self.events.recv().await?;
        if let Event::Save(grant) = &mut event {
            grant
                .as_object_mut()?
                .insert("tenant".into(), json!(self.tenant.as_str()));
        }
        Some(event)
    }
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Room {
    kind: String,
    platform_id: String,
}
fn destination(address: &str) -> Option<(&str, Room)> {
    let (bot, room) = address.strip_prefix("chat/")?.split_once('/')?;
    let chat = serde_json::from_slice(&decode_vec(room).ok()?).ok()?;
    Some((bot, chat))
}

impl Account {
    /// The provider room identifier for display. Authorize the full address, never this label alone.
    pub fn room_id(&self) -> Option<String> {
        let (_, room) = destination(&self.address)?;
        Some(room.platform_id)
    }
}

#[derive(Deserialize)]
struct Message {
    id: String,
    chat: Room,
    forwarded: bool,
    user: String,
    name: String,
    text: String,
}

struct Delivery {
    data: Value,
    result: oneshot::Sender<Value>,
}
type Key = (TenantId, String, String);
#[derive(Clone)]
struct Link {
    send: mpsc::Sender<Delivery>,
    max: usize,
}
#[derive(Default)]
pub(crate) struct Links(RwLock<BTreeMap<Key, Link>>);

impl Links {
    pub(crate) async fn send(&self, words: &dyn Words, out: Outgoing<'_>, address: &str) -> Sent {
        let missing = || refused(words, "not_connected", Refusal::NotConnected, None);
        let Some((bot, chat)) = destination(address) else {
            return missing();
        };
        let key = (out.tenant.clone(), out.platform.to_owned(), bot.to_owned());
        let Some(link) = self.0.read().get(&key).cloned() else {
            return missing();
        };
        let reply = match out.to {
            To::Push { .. } => None,
            To::Reply { message, .. } => {
                let Some(id) = message
                    .strip_prefix(address)
                    .and_then(|s| s.strip_prefix('/'))
                    .and_then(|s| decode_vec(s).ok())
                    .and_then(|s| String::from_utf8(s).ok())
                else {
                    return missing();
                };
                Some(id)
            }
        };
        let text = words.content(out.content);
        let mut first = None;
        for part in split(&text, link.max) {
            let mut data = json!({"chat":chat,"text":part});
            if first.is_none()
                && let Some(id) = &reply
            {
                data["replyTo"] = json!(id);
            }
            let (result, rx) = oneshot::channel();
            let unknown = || Sent::Unknown {
                why: "chat delivery not confirmed".into(),
            };
            if link.send.send(Delivery { data, result }).await.is_err() {
                return unknown();
            }
            let Ok(answer) = rx.await else {
                return unknown();
            };
            match answer["kind"].as_str() {
                Some("sent") => {
                    let Some(id) = answer["platformId"].as_str() else {
                        return unknown();
                    };
                    first.get_or_insert_with(|| {
                        format!("{address}/{}", encode_string(id.as_bytes()))
                    });
                }
                Some("failed") if first.is_none() => {
                    let code = answer["code"].as_str().unwrap_or("unknown");
                    if matches!(code, "network" | "unknown") {
                        return unknown();
                    }
                    return refused(
                        words,
                        code,
                        Refusal::Other(code.into()),
                        (code == "rate_limited").then_some(5000),
                    );
                }
                _ => return unknown(),
            }
        }
        first.map_or_else(missing, |message| Sent::Taken { message })
    }
}

struct Registration {
    channels: Arc<Channels>,
    key: Key,
    bot: String,
}
impl Drop for Registration {
    fn drop(&mut self) {
        self.channels.chats.0.write().remove(&self.key);
    }
}

impl Registration {
    fn connect(
        channels: &Arc<Channels>,
        tenant: &TenantId,
        platform: &str,
        data: &Value,
        send: mpsc::Sender<Delivery>,
    ) -> Result<Self, &'static str> {
        let bot = data["bot"]["id"]
            .as_str()
            .filter(|id| !id.is_empty())
            .ok_or("invalid_bot")?;
        let max = data["capabilities"]["maxTextLength"]
            .as_u64()
            .and_then(|n| usize::try_from(n).ok())
            .filter(|n| *n >= 2)
            .ok_or("invalid_limit")?;
        let key = (
            tenant.clone(),
            platform.to_owned(),
            encode_string(bot.as_bytes()),
        );
        let mut links = channels.chats.0.write();
        let std::collections::btree_map::Entry::Vacant(slot) = links.entry(key.clone()) else {
            return Err("already_connected");
        };
        slot.insert(Link { send, max });
        Ok(Self {
            channels: channels.clone(),
            key,
            bot: bot.into(),
        })
    }

    async fn receive(&self, inbox: &Inbox, platform: &'static str, message: Message) -> Option<()> {
        let group = match message.chat.kind.as_str() {
            "dm" => false,
            "group" | "thread" => true,
            _ => return None,
        };
        let bytes = serde_json::to_vec(&message.chat).ok()?;
        let address = format!("chat/{}/{}", self.key.2, encode_string(&bytes));
        let id = format!("{address}/{}", encode_string(message.id.as_bytes()));
        let from = Account {
            platform,
            bot: self.bot.clone(),
            user: message.user,
            name: message.name,
            address,
        };
        let (text, quoted) = if message.forwarded {
            (String::new(), vec![message.text])
        } else {
            (message.text, vec![])
        };
        let written = Written {
            from,
            message: id,
            text,
            quoted,
        };
        inbox.deliver(&self.key.0, written, group).await;
        Some(())
    }
}

enum Input {
    Command(Value),
    Delivery(Delivery),
    Frame(io::Result<Option<String>>),
}

impl Channels {
    /// Launch the installed bridge/main.mjs with Node 24+. Never put credentials in argv.
    pub fn open(
        self: &Arc<Self>,
        node: &Path,
        bridge: &Path,
        app: App,
        tenant: TenantId,
        inbox: Inbox,
    ) -> io::Result<Chat> {
        let platform = app.platform();
        // Platform transports must not inherit unrelated provider credentials or Node preload flags.
        let mut command = Command::new(node);
        command.env_clear();
        for name in [
            "HOME",
            "TMPDIR",
            "TEMP",
            "TMP",
            "LANG",
            "LC_ALL",
            "SystemRoot",
            "USERPROFILE",
            "LOCALAPPDATA",
            "APPDATA",
        ] {
            if let Some(value) = std::env::var_os(name) {
                command.env(name, value);
            }
        }
        let mut child = command
            .arg(bridge)
            .arg(platform)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .spawn()?;
        let mut stdin = child.stdin.take().ok_or(io::ErrorKind::BrokenPipe)?;
        let mut lines =
            BufReader::new(child.stdout.take().ok_or(io::ErrorKind::BrokenPipe)?).lines();
        let (input, mut commands) = mpsc::channel::<Value>(8);
        let (tx, events) = mpsc::channel(64);
        let (send, mut deliveries) = mpsc::channel::<Delivery>(8);
        let channels = self.clone();
        let scope = tenant.clone();
        let (stop, stopped) = oneshot::channel();
        let task = tokio::spawn(async move {
            let mut registration: Option<Registration> = None;
            let pump = async {
                let mut pending: Option<oneshot::Sender<Value>> = None;
                loop {
                    let next = tokio::select! {
                        Some(command) = commands.recv() => Input::Command(command),
                        Some(delivery) = deliveries.recv(), if pending.is_none() => Input::Delivery(delivery),
                        line = lines.next_line() => Input::Frame(line),
                    };
                    let command = match next {
                        Input::Command(command) => command,
                        Input::Delivery(delivery) => {
                            if delivery.result.is_closed() {
                                continue;
                            }
                            pending = Some(delivery.result);
                            json!({"kind":"send","data":delivery.data})
                        }
                        Input::Frame(line) => {
                            let Ok(Some(line)) = line else { break };
                            let Ok(mut frame) = serde_json::from_str::<Value>(&line) else {
                                break;
                            };
                            match frame["kind"].as_str() {
                                Some("sent") => {
                                    let Some(result) = pending.take() else { break };
                                    let _ = result.send(frame["data"].take());
                                }
                                Some("message") => {
                                    let Some(link) = &registration else { break };
                                    let Ok(message) =
                                        serde_json::from_value::<Message>(frame["data"].take())
                                    else {
                                        break;
                                    };
                                    if link.receive(&inbox, platform, message).await.is_none() {
                                        break;
                                    }
                                }
                                _ => {
                                    let Ok(event) = serde_json::from_value::<Event>(frame) else {
                                        break;
                                    };
                                    if let Event::Ready(data) = &event {
                                        match Registration::connect(
                                            &channels,
                                            &tenant,
                                            platform,
                                            data,
                                            send.clone(),
                                        ) {
                                            Ok(link) => registration = Some(link),
                                            Err(code) => {
                                                let _ = tx.send(Event::Failed(code.into())).await;
                                                break;
                                            }
                                        }
                                    }
                                    let failed = matches!(event, Event::Failed(_));
                                    if tx.send(event).await.is_err() || failed {
                                        break;
                                    }
                                }
                            }
                            continue;
                        }
                    };
                    if stdin
                        .write_all(format!("{command}\n").as_bytes())
                        .await
                        .is_err()
                    {
                        break;
                    }
                }
            };
            // Stop must also interrupt an in-flight inbox backoff or a full event queue.
            tokio::select! {
                biased;
                _ = stopped => (),
                () = pump => (),
            }
            if child.try_wait()?.is_none() {
                child.kill().await?;
            }
            drop(registration);
            Ok(())
        });
        Ok(Chat {
            stop,
            tenant: scope,
            app,
            input,
            events,
            task,
        })
    }
}
