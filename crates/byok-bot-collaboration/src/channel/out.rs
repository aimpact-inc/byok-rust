//! From the end of a turn to the answer of the platform.

use super::delivery::{Failed, NoRoute, State};
use super::route::{Push, Route};
use super::{
    Allowed, Channel, Content, Delivery, Found, Outgoing, Received, Refused, Reply, SEND, SEND_MS,
    Sent, To, Waits,
};
use crate::BotId;
use crate::content::name;
use crate::rules::{Ending, Proposal, Row, Source, Thread, Turn};
use crate::store::rows::change;
use crate::table::{backend, check, load};
use async_trait::async_trait;
use byok_host::extensions::{
    Action, ActionDefinition, Call, Definition, Ending as ActionEnding, Outcome,
    Request as ActionRequest,
};
use byok_kernel::TenantId;
use byok_store::StoreError;
use byok_store::runs::{RowChange, RowCheck, RunStore};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

#[derive(Serialize, Deserialize)]
pub(super) struct Attempt {
    pub delivery: String,
    pub attempt: u32,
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
            | Row::Reactions(_)
            | Row::Routine(_)
            | Row::OpenRoutines(_) => continue,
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

pub(super) fn pushed((allowed, _): (Allowed, RowCheck)) -> (Route, String) {
    (Route::Push(allowed.id), allowed.channel)
}

pub(super) async fn allowed(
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
pub(super) enum Way {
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

    pub fn check(self) -> RowCheck {
        match self {
            Self::Reply(_, _, check) | Self::Push(_, check) => check,
        }
    }
}

pub(super) async fn way(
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
pub(super) async fn after(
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
