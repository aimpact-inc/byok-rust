//! Talks with the owner of a Bot over a channel, such as a chat platform.
//!
//! What goes out is a [`Delivery`]: it is queued in the commit that ends its turn, and each attempt
//! to send it is one action of [`Actions`]. So an attempt is never repeated, and one without an
//! answer is looked up. Only when it certainly did not arrive is there another attempt, with a key
//! of its own.
//!
//! What comes in starts a turn only when the owner sent it, and the adapter of the platform has to
//! verify who sent it. The product owns the clock: [`Channels::due`] lists what has to be sent, and
//! each needs a task of its own, because [`Channels::send`] waits for the platform.

mod delivery;
mod route;

pub use delivery::{Content, Delivery, Refused, Shown, Waits};
pub use route::{Allowed, Became, Received, Reply, Token, Unheard};

use crate::content::name;
use crate::rules::{Coalesce, Ending, Message, Proposal, Row, Source, Thread, Turn};
use crate::store::rows::{Record, change};
use crate::store::{Error as BotError, Find, Request};
use crate::table::{self, backend, check, load};
use crate::turns::{Said, Turns};
use crate::{BotId, PersonId, ThreadId, TurnId, rules};
use async_trait::async_trait;
use byok_host::extensions::{
    Action, ActionDefinition, Actions, Call, Definition, Ending as ActionEnding, Outcome, Progress,
    Request as ActionRequest, StartError,
};
use byok_kernel::TenantId;
use byok_store::StoreError;
use byok_store::runs::{RowChange, RowCheck, RunStore, WakingRow};
use delivery::{Failed, NoRoute, State};
use route::{Push, Route};
use serde::{Deserialize, Serialize};
use std::fmt;
use std::sync::Arc;

/// The name of the action that sends. No Bot can propose it.
pub const SEND: &str = "channel/send";
/// How long the platform has to take a message.
pub const SEND_MS: u64 = 15_000;

const PAGE: u32 = 64;
const MAX_CONFLICTS: usize = 32;

/// The adapter of the chat platforms. It verifies and translates; the Host decides.
#[async_trait]
pub trait Channel: Send + Sync {
    /// Sends one message. Whoever is not sure whether it arrived says [`Sent::Unknown`]. It is
    /// dropped after [`SEND_MS`].
    async fn send(&self, message: Outgoing<'_>) -> Sent;

    /// Whether the platform has the delivery with this id. The answer has to be certain, because
    /// one that is not there is sent again.
    async fn find(&self, tenant: &TenantId, channel: &str, delivery: &str) -> Found;
}

#[derive(Clone, Copy, Debug)]
pub struct Outgoing<'a> {
    pub tenant: &'a TenantId,
    /// The same in every attempt, so it can be the idempotency key of the platform.
    pub delivery: &'a str,
    pub channel: &'a str,
    pub to: To<'a>,
    pub content: &'a Content,
}

#[derive(Clone, Copy, Debug)]
pub enum To<'a> {
    /// An answer to this message of the platform.
    Reply { message: &'a str, token: &'a Token },
    /// Where the owner allowed messages.
    Push { target: &'a str },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Sent {
    Taken {
        /// The id of the message on the platform.
        message: String,
    },
    /// The platform certainly did not take it.
    Refused {
        code: String,
        /// Why, and what the owner can do, in words for him.
        words: String,
        /// Whether to try again, and after how many milliseconds at the earliest.
        again: Option<u64>,
    },
    /// It may have arrived. The reason is for whoever looks into a problem.
    Unknown { why: String },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Found {
    There,
    NotThere,
    /// Also for a platform that cannot tell.
    Unknown,
}

/// A message that came in over a channel.
#[derive(Clone, Debug)]
pub struct Incoming {
    pub channel: String,
    /// The id of the message on the platform. It can be unique only within its conversation.
    pub message: String,
    /// The main thread of the Bot in whose conversation it stands.
    pub thread: ThreadId,
    /// It stands in a group, and this is the id of the group.
    pub group: Option<String>,
    pub sender: Sender,
    pub text: String,
    /// With what it can be answered.
    pub reply: Option<Reply>,
}

/// Who sent a message, from authenticated data of the platform. A name or a text proves nothing.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Sender {
    /// The adapter knows which person of the product this account belongs to.
    Person(PersonId),
    /// The platform shows what this Host sent.
    Ourselves {
        delivery: String,
    },
    OtherBot,
    NotVerified,
}

/// What became of a message that came in.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Heard {
    Turn(TurnId),
    Unheard(Unheard),
    /// `false` when it is about no delivery that can have arrived this way.
    Echo {
        is_known: bool,
    },
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("there is no such Bot, thread or message")]
    NotFound,
    #[error("only the owner of the Bot can do this")]
    NotTheOwner,
    #[error("only a message that did not arrive, or perhaps not, can be sent again")]
    NotAgain,
    #[error("the owner has to allow messages first")]
    NoRoute,
    #[error(transparent)]
    Start(#[from] StartError),
    #[error(transparent)]
    Bot(#[from] BotError),
    #[error(transparent)]
    Store(#[from] StoreError),
}

/// A delivery whose time has come. See [`Channels::send`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Due {
    pub tenant: TenantId,
    pub delivery: String,
}

#[derive(Serialize, Deserialize)]
struct Attempt {
    delivery: String,
    attempt: u32,
}

/// The row that keeps the answer to a message possible, as long as it is.
async fn answers(
    store: &dyn RunStore,
    tenant: &TenantId,
    root: &Turn,
) -> Result<Option<(Received, u64)>, StoreError> {
    let Source::Owner { messages, .. } = &root.source else {
        return Ok(None);
    };
    // The owner can have written here and in the app, and one answer is for all of it.
    for message in messages.iter().rev() {
        if let Some(found) = load::<Received>(store, tenant, &message.id).await? {
            return Ok(Some(found));
        }
    }
    Ok(None)
}

/// Queues what a turn that ends has for the owner, for the commit that ends it. `made` is what the
/// decision wrote. Without a way to the owner there is nothing, and he sees it in the app.
pub async fn queue(
    store: &dyn RunStore,
    tenant: &TenantId,
    thread: &Thread,
    turn: &Turn,
    text: Option<&str>,
    made: &[Row],
    now: u64,
) -> Result<Vec<RowChange>, StoreError> {
    let has_succeeded = made.iter().any(|row| {
        matches!(row, Row::TurnEnd(end)
            if end.turn == turn.id && matches!(end.ending, Ending::Succeeded { .. }))
    });
    let mut contents = Vec::new();
    let text = text.filter(|text| has_succeeded && thread.is_main() && !text.trim().is_empty());
    if let Some(text) = text {
        contents.push(("answer".to_owned(), Content::Answer { text: text.into() }));
    }
    for row in made {
        let (id, why, content) = match row {
            Row::Question(question) => {
                let content = Content::Question {
                    question: question.id.clone(),
                    text: question.text.clone(),
                };
                (question.id.as_str(), Waits::Question, content)
            }
            Row::Card(card) => {
                let summary = match &card.proposal {
                    Proposal::Action(action) => &action.summary,
                    Proposal::Rule { reason, .. } => reason,
                };
                let content = Content::Card {
                    card: card.id.clone(),
                    summary: summary.clone(),
                };
                (card.id.as_str(), Waits::Card, content)
            }
            Row::Bot(_)
            | Row::Thread(_)
            | Row::Turn(_)
            | Row::TurnEnd(_)
            | Row::Root(_)
            | Row::Slots(_)
            | Row::QuestionEnd(_)
            | Row::CardEnd(_)
            | Row::Rule(_)
            | Row::Receipt(_)
            | Row::Reactions(_) => continue,
        };
        if thread.is_main() {
            contents.push((id.to_owned(), content));
        } else if !contents.iter().any(|(what, _)| what == "needs_you") {
            // The owner has to open the thread in any case, so one of these is enough.
            let content = Content::NeedsYou {
                thread: thread.id().clone(),
                title: thread.title().as_str().into(),
                why,
            };
            contents.push(("needs_you".into(), content));
        }
    }
    let root = if turn.root == turn.id {
        Some(turn.clone())
    } else {
        load::<Turn>(store, tenant, turn.root.as_str())
            .await?
            .map(|(root, _)| root)
    };
    let received = match &root {
        Some(root) => answers(store, tenant, root).await?,
        None => None,
    };
    let mut rows = Vec::new();
    let reply = received.as_ref().and_then(|(received, _)| {
        let reply = received.reply.as_ref();
        let reply = reply.filter(|reply| reply.expires_at > now);
        reply.map(|_| (Route::Reply(received.key.clone()), received.channel.clone()))
    });
    let way = match reply {
        Some(way) => Some(way),
        None if contents.is_empty() => None,
        None => allowed(store, tenant, thread.bot()).await?.map(pushed),
    };
    if let Some((route, channel)) = way {
        for (what, content) in contents {
            let row = Delivery {
                id: name(turn.id.as_str(), &format!("{what}/{route}"), 0),
                bot: thread.bot().clone(),
                turn: turn.id.clone(),
                created_at: now,
                channel: channel.clone(),
                content,
                again: None,
                route: route.clone(),
                state: State::Waiting { at: now },
                attempts: 0,
                is_replaced: false,
            };
            rows.push(change(&row, None)?);
        }
    }
    // This can have been the last turn that needed the token.
    if let Some((received, revision)) = received {
        rows.extend(looked_at(received, revision, now)?);
    }
    Ok(rows)
}

fn pushed((allowed, _): (Allowed, RowCheck)) -> (Route, String) {
    (Route::Push(allowed.id), allowed.channel)
}

async fn allowed(
    store: &dyn RunStore,
    tenant: &TenantId,
    bot: &BotId,
) -> Result<Option<(Allowed, RowCheck)>, StoreError> {
    let push = load::<Push>(store, tenant, bot.as_str()).await?;
    Ok(push.and_then(|(push, revision)| {
        let check = check(&push, revision);
        push.allowed.map(|allowed| (allowed, check))
    }))
}

/// Lets [`Channels::advance`] see whether the token is still needed.
fn looked_at(received: Received, revision: u64, now: u64) -> Result<Option<RowChange>, StoreError> {
    if received.reply.is_none() || received.check_at <= now {
        return Ok(None);
    }
    let received = Received {
        check_at: now,
        ..received
    };
    change(&received, Some(revision)).map(Some)
}

/// Where a delivery goes now, and the row that has to stay as it is until it has started.
enum Way {
    Reply(Received, Reply, RowCheck),
    Push(Allowed, RowCheck),
}

impl Way {
    fn to(&self) -> To<'_> {
        match self {
            Self::Reply(received, reply, _) => To::Reply {
                message: &received.message,
                token: &reply.token,
            },
            Self::Push(allowed, _) => To::Push {
                target: &allowed.target,
            },
        }
    }

    fn check(self) -> RowCheck {
        match self {
            Self::Reply(_, _, check) | Self::Push(_, check) => check,
        }
    }
}

async fn way(
    store: &dyn RunStore,
    tenant: &TenantId,
    delivery: &Delivery,
    now: u64,
) -> Result<Result<Way, NoRoute>, StoreError> {
    match &delivery.route {
        Route::Reply(key) => {
            let received = load::<Received>(store, tenant, key).await?;
            let way = received.and_then(|(received, revision)| {
                let check = check(&received, revision);
                let reply = received.reply.clone();
                let reply = reply.filter(|reply| reply.expires_at > now)?;
                Some(Way::Reply(received, reply, check))
            });
            Ok(way.ok_or(NoRoute::TooLate))
        }
        Route::Push(id) => {
            let allowed = allowed(store, tenant, &delivery.bot).await?;
            let allowed = allowed.filter(|(allowed, _)| allowed.id == *id);
            let way = allowed.map(|(allowed, check)| Way::Push(allowed, check));
            Ok(way.ok_or(NoRoute::SwitchedOff))
        }
    }
}

/// The rows for the end of a request whose action is [`SEND`], for the commit of its receipt. The
/// [`Asker`](byok_host::extensions::Asker) of the Host has to call it.
pub async fn ended(
    store: &dyn RunStore,
    tenant: &TenantId,
    request: &ActionRequest,
    ending: &ActionEnding,
    now: u64,
) -> Result<Vec<RowChange>, StoreError> {
    let Attempt { delivery, attempt } = serde_json::from_str(&request.input).map_err(backend)?;
    let Some((delivery, revision)) = load::<Delivery>(store, tenant, &delivery).await? else {
        return Ok(Vec::new());
    };
    let end = match ending {
        ActionEnding::Done { receipt } => {
            Ok(Some(receipt.clone()).filter(|message| !message.is_empty()))
        }
        ActionEnding::NotDone { why } => Err(serde_json::from_str(why).map_err(backend)?),
        // It stays one that perhaps did not arrive.
        ActionEnding::Unknown => return Ok(Vec::new()),
    };
    let Some(next) = delivery.ended(attempt, end, now) else {
        return Ok(Vec::new());
    };
    after(store, tenant, &next, revision, now).await
}

/// The rows for the next state of a delivery, with what follows from it.
async fn after(
    store: &dyn RunStore,
    tenant: &TenantId,
    next: &Delivery,
    revision: u64,
    now: u64,
) -> Result<Vec<RowChange>, StoreError> {
    let mut rows = vec![change(next, Some(revision))?];
    if let Route::Reply(key) = &next.route
        && !matches!(next.state, State::Waiting { .. } | State::Sending { .. })
        && let Some((received, revision)) = load(store, tenant, key).await?
    {
        rows.extend(looked_at(received, revision, now)?);
    }
    // The message is not lost with the time for an answer, when the owner allowed others.
    if matches!(next.state, State::Refused(Refused::TooLate))
        && let Some((allowed, _)) = allowed(store, tenant, &next.bot).await?
    {
        let (route, channel) = pushed((allowed, check(next, revision)));
        let instead = Delivery {
            id: name(&next.id, &route.to_string(), 0),
            created_at: now,
            channel,
            route,
            state: State::Waiting { at: now },
            attempts: 0,
            ..next.clone()
        };
        if load::<Delivery>(store, tenant, &instead.id)
            .await?
            .is_none()
        {
            rows.push(change(&instead, None)?);
        }
    }
    Ok(rows)
}

/// The action that sends one attempt.
struct Attempts {
    store: Arc<dyn RunStore>,
    channel: Arc<dyn Channel>,
}

impl Attempts {
    async fn delivery(&self, call: &Call<'_>) -> Result<Delivery, String> {
        let attempt: Attempt = serde_json::from_str(call.input).map_err(|e| e.to_string())?;
        let found = load::<Delivery>(&*self.store, call.tenant, &attempt.delivery).await;
        let found = found.map_err(|error| error.to_string())?;
        let (delivery, _) = found.ok_or("the delivery is gone")?;
        Ok(delivery)
    }

    async fn try_run(&self, call: &Call<'_>) -> Result<Outcome, String> {
        // After an error nothing was sent, and the look finds that out.
        let delivery = self.delivery(call).await?;
        let way = way(&*self.store, call.tenant, &delivery, 0).await;
        let way = match way.map_err(|error| error.to_string())? {
            Ok(way) => way,
            Err(why) => return Ok(not_sent(&Failed::NoRoute(why))),
        };
        let sent = self.channel.send(Outgoing {
            tenant: call.tenant,
            delivery: &delivery.id,
            channel: &delivery.channel,
            to: way.to(),
            content: &delivery.content,
        });
        Ok(match sent.await {
            Sent::Taken { message } => Outcome::Done { receipt: message },
            Sent::Refused { code, words, again } => {
                not_sent(&Failed::Platform { code, words, again })
            }
            Sent::Unknown { why } => Outcome::Unknown { why },
        })
    }

    async fn try_find(&self, call: &Call<'_>) -> Result<Outcome, String> {
        let delivery = self.delivery(call).await?;
        if matches!(delivery.state, State::Arrived { .. }) {
            let receipt = delivery.message().unwrap_or_default().into();
            return Ok(Outcome::Done { receipt });
        }
        if delivery.is_replaced {
            let why = "the owner sent it again".into();
            return Ok(Outcome::Unknown { why });
        }
        let found = self
            .channel
            .find(call.tenant, &delivery.channel, &delivery.id);
        Ok(match found.await {
            Found::There => Outcome::Done {
                receipt: String::new(),
            },
            Found::NotThere => not_sent(&Failed::NotThere),
            Found::Unknown => Outcome::Unknown {
                why: "the platform does not tell".into(),
            },
        })
    }
}

/// [`ended`] reads it again.
fn not_sent(failed: &Failed) -> Outcome {
    match serde_json::to_string(failed) {
        Ok(why) => Outcome::NotDone { why },
        Err(error) => Outcome::Unknown {
            why: error.to_string(),
        },
    }
}

#[async_trait]
impl Action for Attempts {
    fn definition(&self) -> ActionDefinition {
        ActionDefinition {
            about: Definition {
                name: SEND.into(),
                description: "Sends one message to the owner of a Bot.".into(),
                input_schema: r#"{"type":"object"}"#.into(),
            },
            connector: None,
            repeatable: false,
            limit_ms: SEND_MS,
        }
    }

    fn check(&self, input: &str) -> Result<(), String> {
        let attempt = serde_json::from_str::<Attempt>(input);
        attempt.map(drop).map_err(|error| error.to_string())
    }

    async fn run(&self, call: Call<'_>) -> Outcome {
        let run = self.try_run(&call).await;
        run.unwrap_or_else(|why| Outcome::Unknown { why })
    }

    async fn find(&self, call: Call<'_>) -> Outcome {
        let found = self.try_find(&call).await;
        found.unwrap_or_else(|why| Outcome::Unknown { why })
    }
}

/// The action [`SEND`], for the registry of the product.
pub fn send_action(store: Arc<dyn RunStore>, channel: Arc<dyn Channel>) -> Box<dyn Action> {
    Box::new(Attempts { store, channel })
}

/// `actions` has [`send_action`] in its registry, and its asker calls [`ended`].
#[derive(Clone)]
pub struct Channels {
    store: Arc<dyn RunStore>,
    actions: Actions,
}

impl fmt::Debug for Channels {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Channels").finish_non_exhaustive()
    }
}

impl Channels {
    pub fn new(store: Arc<dyn RunStore>, actions: Actions) -> Self {
        Self { store, actions }
    }

    fn now(&self) -> u64 {
        self.actions.environment.now()
    }

    async fn load<T: Record>(
        &self,
        tenant: &TenantId,
        key: &str,
    ) -> Result<Option<(T, u64)>, StoreError> {
        load(&*self.store, tenant, key).await
    }

    async fn write(
        &self,
        tenant: &TenantId,
        checks: Vec<RowCheck>,
        rows: Vec<RowChange>,
    ) -> Result<bool, StoreError> {
        table::write(&*self.store, tenant, checks, rows).await
    }

    async fn of_owner(&self, tenant: &TenantId, bot: &BotId, by: &PersonId) -> Result<(), Error> {
        match table::owner(&*self.store, tenant, bot).await? {
            None => Err(Error::NotFound),
            Some(owner) if owner == *by => Ok(()),
            Some(_) => Err(Error::NotTheOwner),
        }
    }

    /// Takes a message that came in. A message that the platform delivers again gets the same
    /// answer and starts nothing.
    pub async fn receive(
        &self,
        turns: &Turns,
        tenant: &TenantId,
        incoming: Incoming,
        coalesce: Coalesce,
    ) -> Result<Heard, Error> {
        if let (Sender::Ourselves { delivery }, None) = (&incoming.sender, &incoming.group) {
            let is_known = self.echoed(tenant, &incoming, delivery).await?;
            return Ok(Heard::Echo { is_known });
        }
        let now = self.now();
        let thread = self
            .load::<Thread>(tenant, incoming.thread.as_str())
            .await?;
        let thread = thread.map(|(thread, _)| thread);
        let thread = thread.filter(Thread::is_main).ok_or(Error::NotFound)?;
        let mut unheard = None;
        let mut person = None;
        match (&incoming.sender, &incoming.group) {
            (Sender::NotVerified, _) => unheard = Some(Unheard::NotVerified),
            (_, Some(_)) => return Ok(Heard::Unheard(Unheard::InGroup)),
            (Sender::OtherBot | Sender::Ourselves { .. }, None) => {
                return Ok(Heard::Unheard(Unheard::FromBot));
            }
            (Sender::Person(by), None) => match self.of_owner(tenant, thread.bot(), by).await {
                Ok(()) => person = Some(by),
                Err(Error::NotTheOwner) => unheard = Some(Unheard::NotTheOwner),
                Err(error) => return Err(error),
            },
        }
        let conversation = incoming.group.as_deref().unwrap_or_default();
        let platform = format!("{}/{conversation}/{}", incoming.channel, incoming.message);
        let key = name(incoming.thread.as_str(), &platform, 0);
        let mut received = Received {
            key: key.clone(),
            thread: incoming.thread.clone(),
            channel: incoming.channel,
            message: incoming.message,
            at: now,
            became: unheard.map_or(Became::Nothing, Became::Unheard),
            reply: incoming.reply.filter(|_| person.is_some()),
            check_at: u64::MAX,
        };
        let row = self.load::<Received>(tenant, &key).await?;
        if let Some((before, _)) = &row
            && let (Became::Turn(turn), Some(_)) = (&before.became, person)
        {
            return Ok(Heard::Turn(turn.clone()));
        }
        // It keeps the token with which it came first.
        let is_new = match &row {
            Some((before, _)) => matches!(before.became, Became::Unheard(_)) && person.is_some(),
            None => true,
        };
        if is_new {
            let expected = row.map(|(_, revision)| revision);
            // Another copy of the same message can be faster, and says the same.
            self.write(tenant, Vec::new(), vec![change(&received, expected)?])
                .await?;
        }
        let Some(by) = person else {
            let why = unheard.unwrap_or(Unheard::NotVerified);
            return Ok(Heard::Unheard(why));
        };
        let said = Said {
            thread: incoming.thread,
            new: TurnId::new(name(&key, "turn", 0)).map_err(backend)?,
            message: Message {
                id: key.clone(),
                text: incoming.text,
                images: Vec::new(),
                received_at: now,
            },
            request: Request {
                key: format!("channel/{key}"),
                digest: key.clone(),
            },
            coalesce,
        };
        let rules::Reply::Turn(turn) = turns.say(tenant, by, said, now).await? else {
            return Err(StoreError::Backend("a message got no turn".into()).into());
        };
        for _ in 0..MAX_CONFLICTS {
            let row = self.load::<Received>(tenant, &key).await?;
            let Some((row, revision)) = row else { break };
            received = Received {
                became: Became::Turn(turn.clone()),
                ..row
            };
            if row.became == received.became
                || self
                    .write(tenant, Vec::new(), vec![change(&received, Some(revision))?])
                    .await?
            {
                break;
            }
        }
        Ok(Heard::Turn(turn))
    }

    async fn echoed(
        &self,
        tenant: &TenantId,
        incoming: &Incoming,
        delivery: &str,
    ) -> Result<bool, StoreError> {
        let thread = self.load::<Thread>(tenant, incoming.thread.as_str());
        let Some((thread, _)) = thread.await? else {
            return Ok(false);
        };
        for _ in 0..MAX_CONFLICTS {
            let found = self.load::<Delivery>(tenant, delivery).await?;
            let found = found.filter(|(delivery, _)| {
                delivery.channel == incoming.channel && delivery.bot == *thread.bot()
            });
            let Some((delivery, revision)) = found else {
                return Ok(false);
            };
            let Some(next) = delivery.echoed(&incoming.message) else {
                return Ok(delivery.message() == Some(incoming.message.as_str()));
            };
            let rows = after(&*self.store, tenant, &next, revision, self.now()).await?;
            if self.write(tenant, Vec::new(), rows).await? {
                return Ok(true);
            }
        }
        Err(StoreError::Conflict)
    }

    /// Messages that came in for a thread, the newest first.
    pub async fn received(
        &self,
        tenant: &TenantId,
        thread: &ThreadId,
        limit: u32,
    ) -> Result<Vec<Received>, StoreError> {
        self.newest(tenant, "thread", thread.as_str(), limit).await
    }

    /// Messages of a Bot that went out or will, the newest first.
    pub async fn deliveries(
        &self,
        tenant: &TenantId,
        bot: &BotId,
        limit: u32,
    ) -> Result<Vec<Delivery>, StoreError> {
        self.newest(tenant, "bot", bot.as_str(), limit).await
    }

    async fn newest<T: Record>(
        &self,
        tenant: &TenantId,
        index: &str,
        group: &str,
        limit: u32,
    ) -> Result<Vec<T>, StoreError> {
        table::newest(&*self.store, tenant, index, group, limit).await
    }

    /// Where the Bot may write without a message that it answers.
    pub async fn allowed(
        &self,
        tenant: &TenantId,
        bot: &BotId,
    ) -> Result<Option<Allowed>, StoreError> {
        let allowed = allowed(&*self.store, tenant, bot).await?;
        Ok(allowed.map(|(allowed, _)| allowed))
    }

    /// Lets a Bot write to this address by itself. It takes the place of the one before.
    pub async fn allow(
        &self,
        tenant: &TenantId,
        by: &PersonId,
        bot: &BotId,
        channel: String,
        target: String,
    ) -> Result<(), Error> {
        self.switch(tenant, by, bot, Some((channel, target))).await
    }

    /// Takes that back. Nothing more goes out that way, also not what waits.
    pub async fn disallow(
        &self,
        tenant: &TenantId,
        by: &PersonId,
        bot: &BotId,
    ) -> Result<(), Error> {
        self.switch(tenant, by, bot, None).await
    }

    async fn switch(
        &self,
        tenant: &TenantId,
        by: &PersonId,
        bot: &BotId,
        to: Option<(String, String)>,
    ) -> Result<(), Error> {
        self.of_owner(tenant, bot, by).await?;
        for _ in 0..MAX_CONFLICTS {
            let row = self.load::<Push>(tenant, bot.as_str()).await?;
            let revision = row.as_ref().map(|(_, revision)| *revision);
            let before = row.and_then(|(push, _)| push.allowed);
            let is_same = match (&before, &to) {
                (Some(before), Some((channel, target))) => {
                    before.channel == *channel && before.target == *target
                }
                (None, None) => true,
                (Some(_), None) | (None, Some(_)) => false,
            };
            if !is_same {
                let count = revision.unwrap_or_default();
                let allowed = to.as_ref().map(|(channel, target)| Allowed {
                    id: name(bot.as_str(), &format!("push/{count}"), 0),
                    channel: channel.clone(),
                    target: target.clone(),
                    by: by.clone(),
                    at: self.now(),
                });
                let push = Push {
                    bot: bot.clone(),
                    allowed,
                };
                let row = change(&push, revision)?;
                if !self.write(tenant, Vec::new(), vec![row]).await? {
                    continue;
                }
            }
            if let Some(before) = before.filter(|_| !is_same) {
                self.withdraw(tenant, &Route::Push(before.id)).await?;
            }
            return Ok(());
        }
        Err(StoreError::Conflict.into())
    }

    /// The owner sees at once that what waited does not go out. Without this, [`Self::send`]
    /// refuses it when its time comes.
    async fn withdraw(&self, tenant: &TenantId, route: &Route) -> Result<(), StoreError> {
        let mut last = None;
        loop {
            let group = route.to_string();
            let page =
                self.store
                    .places(tenant, Delivery::AREA, "open", &group, last.as_ref(), PAGE);
            let page = page.await?;
            for (_, key) in &page {
                let found = self.load::<Delivery>(tenant, key).await?;
                let waits =
                    found.filter(|(delivery, _)| matches!(delivery.state, State::Waiting { .. }));
                if let Some((delivery, revision)) = waits {
                    let row = change(&delivery.refused(Refused::SwitchedOff), Some(revision))?;
                    self.write(tenant, Vec::new(), vec![row]).await?;
                }
            }
            last = page.into_iter().last();
            if last.is_none() {
                return Ok(());
            }
        }
    }

    /// Sends a message again that did not arrive, or perhaps not. It is a new one with a new id,
    /// so the owner can get both. Repeating the call gives the same one.
    pub async fn again(
        &self,
        tenant: &TenantId,
        by: &PersonId,
        delivery: &str,
    ) -> Result<String, Error> {
        for _ in 0..MAX_CONFLICTS {
            let found = self.load::<Delivery>(tenant, delivery).await?;
            let (old, revision) = found.ok_or(Error::NotFound)?;
            self.of_owner(tenant, &old.bot, by).await?;
            let id = name(&old.id, "again", 0);
            if old.is_replaced {
                return Ok(id);
            }
            let now = self.now();
            if !old.can_be_replaced(now) {
                return Err(Error::NotAgain);
            }
            let (route, channel, check) = match way(&*self.store, tenant, &old, now).await? {
                Ok(way) => (old.route.clone(), old.channel.clone(), way.check()),
                Err(_) => {
                    let allowed = allowed(&*self.store, tenant, &old.bot).await?;
                    let (allowed, check) = allowed.ok_or(Error::NoRoute)?;
                    let (route, channel) = pushed((allowed, check.clone()));
                    (route, channel, check)
                }
            };
            let new = Delivery {
                id: id.clone(),
                created_at: now,
                channel,
                route,
                state: State::Waiting { at: now },
                attempts: 0,
                again: Some(old.id.clone()),
                ..old.clone()
            };
            let old = Delivery {
                is_replaced: true,
                ..old
            };
            let rows = vec![change(&old, Some(revision))?, change(&new, None)?];
            if self.write(tenant, vec![check], rows).await? {
                return Ok(id);
            }
        }
        Err(StoreError::Conflict.into())
    }

    /// The first time at which there is something to send or to clean. It can lie in the past.
    pub async fn next_wake(&self) -> Result<Option<u64>, StoreError> {
        let mut first = None;
        for area in [Delivery::AREA, Received::AREA] {
            let rows = self.store.waking_rows(area, u64::MAX, None, 1).await?;
            first = first
                .into_iter()
                .chain(rows.first().map(|row| row.at))
                .min();
        }
        Ok(first)
    }

    /// What has to be sent now, in all tenants.
    pub async fn due(&self) -> Result<Vec<Due>, StoreError> {
        let rows = table::due(&*self.store, Delivery::AREA, self.now()).await?;
        let due = rows.into_iter().map(|row| Due {
            tenant: row.tenant,
            delivery: row.key,
        });
        Ok(due.collect())
    }

    /// Sends a message whose time has come, and returns when the platform has answered or its time
    /// is over. Repeating the call and dropping it are both safe.
    pub async fn send(&self, due: &Due) -> Result<(), Error> {
        let Due { tenant, delivery } = due;
        for _ in 0..MAX_CONFLICTS {
            let now = self.now();
            let found = self.load::<Delivery>(tenant, delivery).await?;
            let Some((row, revision)) = found.filter(|(row, _)| row.is_due(now)) else {
                return Ok(());
            };
            let check = match way(&*self.store, tenant, &row, now).await? {
                Ok(way) => way.check(),
                Err(why) => {
                    let next = row.refused(why.into());
                    let rows = after(&*self.store, tenant, &next, revision, now).await?;
                    if self.write(tenant, Vec::new(), rows).await? {
                        return Ok(());
                    }
                    continue;
                }
            };
            let next = row.sending(now.saturating_add(SEND_MS));
            let offered = self.actions.registry.action(SEND);
            let attempt = Attempt {
                delivery: delivery.clone(),
                attempt: next.attempts,
            };
            let request = ActionRequest {
                key: format!("send/{delivery}/{}", next.attempts),
                action: SEND.into(),
                contract: offered.map_err(StartError::from)?.contract().clone(),
                input: serde_json::to_string(&attempt).map_err(backend)?,
                connection: None,
            };
            let rows = vec![change(&next, Some(revision))?];
            let started = self.actions.start(tenant, request, rows, vec![check]);
            match started.await {
                Ok(Progress::Ended(_)) => return Ok(()),
                Ok(Progress::Open) => return Ok(self.unclear(tenant, &attempt).await?),
                // Also when it started and the store said so too late. Then it is not due.
                Err(StartError::Store(StoreError::Conflict)) => {}
                Err(error) => return Err(error.into()),
            }
        }
        Err(StoreError::Conflict.into())
    }

    /// The owner need not wait for the end of the time to see it.
    async fn unclear(&self, tenant: &TenantId, attempt: &Attempt) -> Result<(), StoreError> {
        let found = self.load::<Delivery>(tenant, &attempt.delivery).await?;
        let Some((row, revision)) = found else {
            return Ok(());
        };
        if let Some(next) = row.unclear(attempt.attempt, self.now()) {
            let row = change(&next, Some(revision))?;
            // Whoever was faster knows more.
            self.write(tenant, Vec::new(), vec![row]).await?;
        }
        Ok(())
    }

    /// Removes the tokens that nothing needs any more, in all tenants. One that fails stops no
    /// other one, and stays due.
    pub async fn advance(&self) -> Result<Vec<(WakingRow, StoreError)>, StoreError> {
        let mut failed = Vec::new();
        for row in table::due(&*self.store, Received::AREA, self.now()).await? {
            if let Err(error) = self.clean(&row.tenant, &row.key).await {
                failed.push((row, error));
            }
        }
        Ok(failed)
    }

    async fn clean(&self, tenant: &TenantId, key: &str) -> Result<(), StoreError> {
        let found = self.load::<Received>(tenant, key).await?;
        let Some((mut received, revision)) = found else {
            return Ok(());
        };
        let Some(reply) = &received.reply else {
            return Ok(());
        };
        if reply.expires_at > self.now() && self.is_needed(tenant, &received).await? {
            received.check_at = u64::MAX;
        } else {
            received.reply = None;
        }
        let row = change(&received, Some(revision))?;
        // After a lost race it is still due, or somebody else did it.
        self.write(tenant, Vec::new(), vec![row]).await?;
        Ok(())
    }

    async fn is_needed(&self, tenant: &TenantId, received: &Received) -> Result<bool, StoreError> {
        // What has not reached its thread comes again.
        let Became::Turn(root) = &received.became else {
            return Ok(true);
        };
        let thread = self.load::<Thread>(tenant, received.thread.as_str());
        let Some((thread, _)) = thread.await? else {
            return Ok(false);
        };
        // The threads come first: a turn that ends in between has queued its message then.
        let with_work = Find::WithWork(thread.bot());
        let (index, bot) = with_work.index();
        let mut last = None;
        loop {
            let page = self
                .store
                .places(tenant, Thread::AREA, index, bot, last.as_ref(), PAGE);
            let page = page.await?;
            for (_, key) in &page {
                let Some((thread, _)) = self.load::<Thread>(tenant, key).await? else {
                    continue;
                };
                let mut queued = thread.queue().iter().map(|queued| &queued.root);
                if thread
                    .running()
                    .is_some_and(|running| running.root == *root)
                    || queued.any(|it| it == root)
                {
                    return Ok(true);
                }
            }
            last = page.into_iter().last();
            if last.is_none() {
                break;
            }
        }
        let route = Route::Reply(received.key.clone()).to_string();
        let open = self
            .store
            .places(tenant, Delivery::AREA, "open", &route, None, 1);
        Ok(!open.await?.is_empty())
    }
}
