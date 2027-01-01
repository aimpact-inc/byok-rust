//! One optional Node transport per connection. The product owns the UI and credential vault.
//! Keep polling [Chat::next] until closure. Dropping the Chat stops the child.
use crate::{Account, Channels, Inbox, Refusal, Words, inbox::Written, send::refused, text::split};
use base16ct::lower::{decode_vec, encode_string};
use byok_bot_collaboration::messaging::{Outgoing, Sent, To};
use byok_kernel::TenantId;
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    fmt, io,
    path::Path,
    process::Stdio,
    sync::{Arc, OnceLock},
};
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
    /// A private, verified owner's request. Respond after the binding is durable.
    #[serde(skip)]
    Switch(SwitchRequest),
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

/// The product owns the eligible roster and the binding. A request is scoped to
/// the authenticated direct chat, never a group, topic or forwarded message.
pub struct SwitchRequest {
    target: Option<String>,
    result: oneshot::Sender<(String, Vec<(String, String)>)>,
}

impl fmt::Debug for SwitchRequest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SwitchRequest(..)")
    }
}

impl SwitchRequest {
    /// Stable product Bot ID from the last menu. None asks for the menu only.
    pub fn target(&self) -> Option<&str> {
        self.target.as_deref()
    }

    /// Return the actual binding and active private (id, name) pairs, Main first.
    /// Recheck eligibility before saving. On failure retain the previous binding.
    pub fn respond(self, current_id: &str, bots: Vec<(String, String)>) {
        let _ = self.result.send((current_id.to_owned(), bots));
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

type MenuReceipt = Arc<OnceLock<tokio::time::Instant>>;

/// A product decision for one outbox entry. Copy the full target from the approval,
/// including the bot and room. Never construct a grant from chat or model text.
pub enum Presentation {
    Text,
    Denied,
    Approved {
        tenant: TenantId,
        delivery: String,
        platform: String,
        target: String,
        media: Media,
    },
}

pub enum Media {
    /// One named attachment, never a path. The smaller of 8 MiB and the adapter limit applies.
    File { name: String, bytes: Vec<u8> },
    /// Current progress for a reply. Drop the sender to finish with the outbox answer.
    /// Updates may coalesce and must finish within the Host send deadline.
    Live(tokio::sync::watch::Receiver<String>),
}

impl fmt::Debug for Presentation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Presentation(..)")
    }
}
impl fmt::Debug for Media {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Media(..)")
    }
}

enum Extra {
    Menu(Option<MenuReceipt>),
    Media(Media),
}

struct Delivery {
    file: Option<tempfile::TempDir>,
    progress: Option<tokio::sync::watch::Receiver<String>>,
    max: usize,

    menu: Option<MenuReceipt>,
    data: Value,
    result: oneshot::Sender<Value>,
}
type Key = (TenantId, String, String);
#[derive(Clone)]
struct Link {
    send: mpsc::Sender<Delivery>,
    max: usize,
    file_limit: usize,
}
#[derive(Default)]
pub(crate) struct Links(RwLock<BTreeMap<Key, Link>>);

impl Links {
    pub(crate) async fn send(
        &self,
        words: &dyn Words,
        out: Outgoing<'_>,
        address: &str,
        media: Option<Media>,
    ) -> Sent {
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
        link.deliver(
            words,
            address,
            chat,
            reply,
            words.content(out.content),
            media.map_or(Extra::Menu(None), Extra::Media),
        )
        .await
    }
}

async fn stage_file(
    name: String,
    bytes: Vec<u8>,
    limit: usize,
) -> Result<(tempfile::TempDir, Value), &'static str> {
    if limit == 0 {
        return Err("unsupported");
    }
    if bytes.len() > limit {
        return Err("too_large");
    }
    if bytes.is_empty()
        || name.is_empty()
        || name.len() > 128
        || name.starts_with('.')
        || name.ends_with(['.', ' '])
        || name.contains(['/', '\\', ':'])
        || name.chars().any(char::is_control)
    {
        return Err("invalid_attachment");
    }
    let staged = tokio::task::spawn_blocking(move || -> io::Result<_> {
        let mut builder = tempfile::Builder::new();
        #[cfg(unix)]
        builder.permissions(std::os::unix::fs::PermissionsExt::from_mode(0o700));
        let dir = builder.prefix("byok-upload-").tempdir()?;
        let path = dir.path().join(format!("upload-{name}"));
        let mut options = std::fs::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
        std::io::Write::write_all(&mut options.open(&path)?, &bytes)?;
        Ok((dir, json!([{"name":name,"path":path}])))
    })
    .await;
    let Ok(Ok((dir, files))) = staged else {
        return Err("attachment_unavailable");
    };

    Ok((dir, files))
}

impl Link {
    async fn deliver(
        &self,
        words: &dyn Words,
        address: &str,
        chat: Room,
        reply: Option<String>,
        text: String,
        extra: Extra,
    ) -> Sent {
        let reject = |code: &str| refused(words, code, Refusal::Other(code.into()), None);
        let mut file = None;
        let mut upload = None;
        let mut progress = None;
        let mut menu = None;
        match extra {
            Extra::Menu(receipt) => menu = receipt,
            Extra::Media(Media::File { name, bytes }) => {
                let (dir, files) = match stage_file(name, bytes, self.file_limit).await {
                    Ok(staged) => staged,
                    Err(code) => return reject(code),
                };
                file = Some(dir);
                upload = Some(files);
            }
            Extra::Media(Media::Live(rx)) => {
                if reply.is_none() || text.encode_utf16().count() > self.max {
                    return reject("invalid_live_reply");
                }
                progress = Some(rx);
            }
        }
        let mut first = None;
        let mut parts = split(&text, self.max);
        if parts.is_empty() && file.is_some() {
            parts.push("");
        }
        let mut parts = parts.into_iter().peekable();
        while let Some(part) = parts.next() {
            let mut data = json!({"chat":chat,"text":part});
            if let Some(files) = upload.take() {
                data["files"] = files;
            }
            if let Some(rx) = &mut progress {
                let initial = rx.borrow_and_update();
                if initial.is_empty() || initial.encode_utf16().count() > self.max {
                    return reject("invalid_progress");
                }
                data["initial"] = json!(&*initial);
            }
            if first.is_none()
                && let Some(id) = &reply
            {
                data["replyTo"] = json!(id);
            }
            let (result, rx) = oneshot::channel();
            let unknown = || Sent::Unknown {
                why: "chat delivery not confirmed".into(),
            };
            let receipt = if parts.peek().is_none() {
                menu.take()
            } else {
                None
            };
            if self
                .send
                .send(Delivery {
                    data,
                    file: file.take(),
                    progress: progress.take(),
                    max: self.max,
                    result,
                    menu: receipt,
                })
                .await
                .is_err()
            {
                return unknown();
            }
            let Ok(answer) = rx.await else {
                return unknown();
            };
            if !answer["textSent"].is_null()
                || answer["degraded"]
                    .as_array()
                    .is_some_and(|list| list.iter().any(|item| item == "files_dropped"))
            {
                return unknown();
            }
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
        first.map_or_else(
            || refused(words, "not_connected", Refusal::NotConnected, None),
            |message| Sent::Taken { message },
        )
    }
}

struct Menu {
    user: String,
    address: String,
    ids: Vec<String>,
    delivered: MenuReceipt,
}

struct Registration {
    menu: Option<Menu>,
    recent: std::collections::VecDeque<String>,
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
        let caps = &data["capabilities"];
        const LIMIT: u64 = 8 * 1024 * 1024;
        let file_limit = if caps["fileUpload"] == true {
            caps.get("maxFileBytes")
                .map_or(LIMIT, |v| v.as_u64().unwrap_or(0))
                .min(LIMIT)
        } else {
            0
        };
        slot.insert(Link {
            send,
            max,
            file_limit: file_limit.try_into().unwrap_or(0),
        });
        Ok(Self {
            menu: None,
            recent: Default::default(),
            channels: channels.clone(),
            key,
            bot: bot.into(),
        })
    }

    async fn switch(
        &mut self,
        tx: &mpsc::Sender<Event>,
        from: Account,
        room: Room,
        message: String,
        argument: &str,
    ) -> Option<()> {
        if self.recent.contains(&message) {
            return Some(());
        }
        if self.recent.len() >= 64 {
            self.recent.pop_front();
        }
        self.recent.push_back(message.clone());
        let target = self
            .menu
            .as_ref()
            .filter(|m| {
                m.user == from.user
                    && m.address == from.address
                    && m.delivered
                        .get()
                        .is_some_and(|at| at.elapsed() < std::time::Duration::from_secs(600))
            })
            .and_then(|m| {
                let n = argument.parse::<usize>().ok()?.checked_sub(1)?;
                m.ids.get(n).cloned()
            });
        let (result, response) = oneshot::channel();
        tx.send(Event::Switch(SwitchRequest {
            target: target.clone(),
            result,
        }))
        .await
        .ok()?;
        let mut receipt = None;
        let text = match response.await {
            Err(_) => "切换失败，请检查连接后再试。".to_owned(),
            Ok((current, bots)) => {
                let name = |s: &str| s.split_whitespace().collect::<Vec<_>>().join(" ");
                if let Some((_, label)) = bots
                    .iter()
                    .find(|(id, _)| id == &current && Some(id) == target.as_ref())
                {
                    format!("已切换到 {}。", name(label))
                } else if bots.is_empty() {
                    self.menu = None;
                    "暂无可用 Bot，请先在桌面创建。".to_owned()
                } else {
                    let mut lines = Vec::new();
                    if !argument.is_empty() {
                        lines.push("未切换，请按以下列表重新选择。".to_owned());
                    }
                    for (i, (id, label)) in bots.iter().enumerate() {
                        let main = if i == 0 { " [Main]" } else { "" };
                        let selected = if id == &current { " ✓" } else { "" };
                        lines.push(format!("{}. {}{main}{selected}", i + 1, name(label)));
                    }
                    lines.push("发送 /switch 编号 切换，例如 /switch 1".to_owned());
                    // Until the last part arrives, neither the old nor the replacement
                    // numbers are safe. A switch confirmation does not replace a menu.
                    let delivered = MenuReceipt::default();
                    receipt = Some(delivered.clone());
                    self.menu = Some(Menu {
                        user: from.user,
                        address: from.address.clone(),
                        ids: bots.into_iter().map(|(id, _)| id).collect(),
                        delivered,
                    });
                    lines.join("\n")
                }
            }
        };
        // The pump must keep reading send receipts. Never look the link up again
        // after a reconnect or retry a control reply with an unknown outcome.
        let link = self.channels.chats.0.read().get(&self.key)?.clone();
        let channels = self.channels.clone();
        tokio::spawn(async move {
            let _ = link
                .deliver(
                    &*channels.words,
                    &from.address,
                    room,
                    Some(message),
                    text,
                    Extra::Menu(receipt),
                )
                .await;
        });
        Some(())
    }

    async fn receive(
        &mut self,
        tx: &mpsc::Sender<Event>,
        inbox: &Inbox,
        platform: &'static str,
        message: Message,
    ) -> Option<()> {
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
        let text = message.text.trim();
        if let Some(rest) = text.strip_prefix("/switch")
            && (rest.is_empty() || rest.starts_with(char::is_whitespace))
        {
            if group
                || message.forwarded
                || !matches!(inbox.desk.seat(&self.key.0, &from).await, Ok(Some(_)))
            {
                return Some(());
            }
            return self
                .switch(tx, from, message.chat, message.id, rest.trim())
                .await;
        }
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
    Edit(Option<String>),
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
                let mut pending: Option<Delivery> = None;
                let mut editing = false;
                loop {
                    let next = tokio::select! {
                        update = async {
                            let item = pending.as_mut()?;
                            let progress = item.progress.as_mut()?;
                            tokio::select! {
                                _ = item.result.closed() => None,
                                changed = progress.changed() => {
                                    changed.ok()?;
                                    let update = progress.borrow_and_update();
                                    (!update.is_empty() && update.encode_utf16().count() <= item.max).then(|| update.clone())
                                }
                            }
                        }, if editing => Input::Edit(update),
                        Some(command) = commands.recv() => Input::Command(command),
                        Some(delivery) = deliveries.recv(), if pending.is_none() => Input::Delivery(delivery),
                        line = lines.next_line() => Input::Frame(line),
                    };
                    let command = match next {
                        Input::Command(command) => command,
                        Input::Edit(update) => {
                            editing = false;
                            json!({"kind":"edit","data":update})
                        }
                        Input::Delivery(mut delivery) => {
                            if delivery.result.is_closed() {
                                continue;
                            }
                            let data = delivery.data.take();
                            pending = Some(delivery);
                            json!({"kind":"send","data":data})
                        }
                        Input::Frame(line) => {
                            let Ok(Some(line)) = line else { break };
                            let Ok(mut frame) = serde_json::from_str::<Value>(&line) else {
                                break;
                            };
                            match frame["kind"].as_str() {
                                Some("editing") => {
                                    if editing
                                        || pending
                                            .as_ref()
                                            .is_none_or(|item| item.progress.is_none())
                                    {
                                        break;
                                    }
                                    editing = true;
                                }
                                Some("sent") => {
                                    editing = false;
                                    let Some(delivery) = pending.take() else {
                                        break;
                                    };
                                    let data = frame["data"].take();
                                    if let Some(menu) = delivery.menu
                                        && data["kind"] == "sent"
                                        && data["platformId"].is_string()
                                    {
                                        let _ = menu.set(tokio::time::Instant::now());
                                    }
                                    drop(delivery.file);
                                    let _ = delivery.result.send(data);
                                }
                                Some("message") => {
                                    let Some(link) = &mut registration else { break };
                                    let Ok(message) =
                                        serde_json::from_value::<Message>(frame["data"].take())
                                    else {
                                        break;
                                    };
                                    if link.receive(&tx, &inbox, platform, message).await.is_none()
                                    {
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
