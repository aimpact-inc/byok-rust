//! From the end of a turn to the answer of the platform.

use super::route::{Kept, Push};
use super::{
    Allowed, Delivery, Found, Outgoing, Platform, Received, Reply, SEND, SEND_MS, Sent, To, Token,
};
use crate::BotId;
use crate::TurnId;
use crate::content::name;
use crate::rules::messaging::{
    Attention, Audience, Content, DeliveryPolicy, Failed, NoRoute, OutputKind, Route, State,
    contents, decide_output, way_out,
};
use crate::rules::outbox::Subject;
use crate::rules::{Row, Source, Thread, Turn};
use crate::store::NEWEST_FIRST;
use crate::store::rows::{Record, change};
use crate::table::{backend, check, load};
use async_trait::async_trait;
use byok_host::extensions::{
    Action, ActionDefinition, Call, Credential, Definition, Ending as ActionEnding, Outcome,
    Request as ActionRequest,
};
use byok_kernel::TenantId;
use byok_store::StoreError;
use byok_store::runs::{Place, RowChange, RowCheck, RunStore};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

#[derive(Serialize, Deserialize)]
pub(super) struct Attempt {
    pub delivery: String,
    pub attempt: u32,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub retract: bool,
}

/// The row that keeps the answer to a message possible, as long as it is.
async fn answers(
    store: &dyn RunStore,
    tenant: &TenantId,
    root: &Turn,
) -> Result<Option<(Kept, u64)>, StoreError> {
    let Source::Owner { messages, .. } = &root.source else {
        return Ok(None);
    };
    // The owner can have written here and in the app, and one answer is for all of it.
    for message in messages.iter().rev() {
        if let Some(found) = load::<Kept>(store, tenant, &message.id).await? {
            return Ok(Some(found));
        }
    }
    Ok(None)
}

/// Queues what a turn that ends has for the owner, for the commit that ends it. `made` is what the
/// decision wrote. He sees all of it in the app too.
pub async fn queue(
    store: &dyn RunStore,
    tenant: &TenantId,
    thread: &Thread,
    turn: &Turn,
    text: Option<&str>,
    made: &[Row],
    now: u64,
) -> Result<Vec<RowChange>, StoreError> {
    let contents = contents(thread, turn, text, made);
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
    if !contents.is_empty() {
        let kept = received.as_ref().map(|(kept, _)| kept);
        let answer = kept.filter(|kept| kept.had_reply()).map(|kept| {
            let Received { key, platform, .. } = &kept.received;
            let way = (Route::Reply(key.clone()), platform.clone());
            (way, kept.reply(now).is_some())
        });
        let has_open_reply = answer.as_ref().is_some_and(|(_, open)| *open);
        let push = allowed(store, tenant, thread.bot()).await?;
        let push = push.map(|(allowed, _)| pushed(allowed));
        let has_push = push.is_some();
        if let Some((way, closed)) = way_out(answer, push) {
            for (what, content) in contents {
                let kind = match &content {
                    Content::Answer { .. } if turn.is_dream() => OutputKind::Dream,
                    Content::Answer { .. } => OutputKind::Answer,
                    Content::Question { .. } | Content::Card { .. } | Content::NeedsYou { .. } => {
                        OutputKind::NeedsAttention
                    }
                };
                // `Messaging::allow` is the owner's opt-in for proactive push on this Bot.
                let decision =
                    decide_output(turn.audience, kind, has_open_reply, has_push, has_push);
                if decision.attention == Attention::L0 {
                    continue;
                }
                if decision.policy == DeliveryPolicy::RecordOnly && closed.is_none() {
                    continue;
                }
                let id = name(turn.id.as_str(), &format!("{what}/{}", way.0), 0);
                let mut row =
                    Delivery::new(id, turn, thread.bot().clone(), content, way.clone(), now);
                if let Some(subject) = subject_for_content(turn, &row.content, made) {
                    row = row.with_subject(subject);
                }
                let row = match closed {
                    Some(why) => row.refused(why),
                    None => row,
                };
                rows.push(change(&row, None)?);
            }
        }
    }
    // This can have been the last turn that needed the token.
    if let Some((received, revision)) = received {
        rows.extend(looked_at(received, revision, now)?);
    }
    Ok(rows)
}

fn subject_for_content(turn: &Turn, content: &Content, made: &[Row]) -> Option<Subject> {
    match content {
        Content::Answer { .. } => Some(Subject::Answer {
            turn: turn.id.clone(),
        }),
        Content::Question { question, .. } => Some(Subject::Question {
            question: question.clone(),
        }),
        Content::Card { card, .. } => Some(Subject::Card { card: card.clone() }),
        Content::NeedsYou {
            why: super::Waits::Question,
            ..
        } => made.iter().find_map(|row| {
            if let Row::Question(q) = row {
                Some(Subject::Question {
                    question: q.id.clone(),
                })
            } else {
                None
            }
        }),
        Content::NeedsYou {
            why: super::Waits::Card,
            ..
        } => made.iter().find_map(|row| {
            if let Row::Card(c) = row {
                Some(Subject::Card { card: c.id.clone() })
            } else {
                None
            }
        }),
        Content::NeedsYou {
            why: super::Waits::Failed,
            ..
        } => Some(Subject::Failed {
            turn: turn.id.clone(),
        }),
        Content::NeedsYou {
            why: super::Waits::Blocked(_) | super::Waits::ToolApproval,
            ..
        } => None,
    }
}

/// Queues an idempotent `L2` delivery for a subject triggered outside turn end (`Blocked` or
/// `ToolApproval`). Returns `Ok(None)` when no route exists or the delivery already exists.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn queue_subject_delivery(
    store: &dyn RunStore,
    tenant: &TenantId,
    bot: &BotId,
    turn: &TurnId,
    root: &TurnId,
    audience: Audience,
    subject: &Subject,
    content: Content,
    now: u64,
) -> Result<Option<RowChange>, StoreError> {
    let root_turn = load::<Turn>(store, tenant, root.as_str())
        .await?
        .map(|(turn, _)| turn);
    let received = match &root_turn {
        Some(root_turn) => answers(store, tenant, root_turn).await?,
        None => None,
    };
    let kept = received.as_ref().map(|(kept, _)| kept);
    let answer = kept.filter(|kept| kept.had_reply()).map(|kept| {
        let Received { key, platform, .. } = &kept.received;
        let way = (Route::Reply(key.clone()), platform.clone());
        (way, kept.reply(now).is_some())
    });
    let has_open_reply = answer.as_ref().is_some_and(|(_, open)| *open);
    let push = allowed(store, tenant, bot).await?;
    let push = push.map(|(allowed, _)| pushed(allowed));
    let has_push = push.is_some();
    let decision = decide_output(
        audience,
        OutputKind::NeedsAttention,
        has_open_reply,
        has_push,
        has_push,
    );
    if decision.attention == Attention::L0 {
        return Ok(None);
    }
    let Some((way, closed)) = way_out(answer, push) else {
        return Ok(None);
    };
    if decision.policy == DeliveryPolicy::RecordOnly && closed.is_none() {
        return Ok(None);
    }
    let id = name(turn.as_str(), &format!("{}/{}", subject.key(), way.0), 0);
    if load::<Delivery>(store, tenant, &id).await?.is_some() {
        return Ok(None);
    }
    let row = Delivery::new_for_turn(id, turn.clone(), bot.clone(), content, way, now)
        .with_subject(subject.clone());
    let row = match closed {
        Some(why) => row.refused(why),
        None => row,
    };
    change(&row, None).map(Some)
}

pub(super) fn pushed(allowed: Allowed) -> (Route, String) {
    (Route::Push(allowed.id), allowed.platform)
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

/// Lets [`Messaging::advance`](super::Messaging::advance) see whether the token is still needed.
fn looked_at(mut kept: Kept, revision: u64, now: u64) -> Result<Option<RowChange>, StoreError> {
    if !kept.has_token() || kept.check_at <= now {
        return Ok(None);
    }
    kept.check_at = now;
    change(&kept, Some(revision)).map(Some)
}

/// Where a delivery goes now, and the row that has to stay as it is until it has started.
pub(super) enum Way {
    /// To this message of the platform.
    Reply(String, Reply, RowCheck),
    Push(Allowed, RowCheck),
}

impl Way {
    fn to(&self) -> To<'_> {
        match self {
            Self::Reply(message, reply, _) => To::Reply {
                message,
                token: &reply.token,
            },
            Self::Push(allowed, _) => To::Push {
                target: &allowed.target,
            },
        }
    }

    fn token(&self) -> Option<&Token> {
        match self {
            Self::Reply(_, reply, _) => Some(&reply.token),
            Self::Push(..) => None,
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
            let kept = load::<Kept>(store, tenant, key).await?;
            let way = kept.and_then(|(kept, revision)| {
                let reply = kept.reply(now)?;
                let check = check(&kept, revision);
                Some(Way::Reply(kept.received.message, reply, check))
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
    let Attempt {
        delivery,
        attempt,
        retract,
    } = serde_json::from_str(&request.input).map_err(backend)?;
    // Retraction does not change the fact that the platform accepted this delivery.
    if retract {
        return Ok(Vec::new());
    }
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
    let mut rows = Vec::new();
    let mut fallback = None;
    if let Some((allowed, _)) = allowed(store, tenant, &next.bot).await? {
        let push = pushed(allowed);
        let id = name(&next.id, &push.0.to_string(), 0);
        if let Some((replaced, instead)) = next.instead(id, push, now) {
            rows.push(change(&replaced, Some(revision))?);
            if load::<Delivery>(store, tenant, &instead.id)
                .await?
                .is_none()
            {
                fallback = Some(instead);
            }
        }
    }
    if rows.is_empty() {
        rows.push(change(next, Some(revision))?);
    }
    if let Route::Reply(key) = &next.route
        && next.is_settled()
        && let Some((received, revision)) = load(store, tenant, key).await?
    {
        rows.extend(looked_at(received, revision, now)?);
    }
    if let Some(instead) = fallback {
        rows.push(change(&instead, None)?);
    }
    Ok(rows)
}

/// The action that sends one attempt.
struct Attempts {
    store: Arc<dyn RunStore>,
    platform: Arc<dyn Platform>,
}

impl Attempts {
    async fn delivery(&self, call: &Call<'_>) -> Result<(Attempt, Delivery), String> {
        let attempt: Attempt = serde_json::from_str(call.input).map_err(|e| e.to_string())?;
        let found = load::<Delivery>(&*self.store, call.tenant, &attempt.delivery).await;
        let found = found.map_err(|error| error.to_string())?;
        let (delivery, _) = found.ok_or("the delivery is gone")?;
        Ok((attempt, delivery))
    }

    async fn try_run(&self, call: &Call<'_>) -> Result<Outcome, String> {
        let (attempt, delivery) = self.delivery(call).await?;
        if attempt.retract {
            return Ok(self.retract(call.tenant, &delivery).await);
        }
        if delivery.is_superseded() {
            return Ok(not_sent(&Failed::Superseded));
        }
        let way = way(&*self.store, call.tenant, &delivery, 0).await;
        let way = match way.map_err(|error| error.to_string())? {
            Ok(way) => way,
            Err(why) => return Ok(not_sent(&Failed::NoRoute(why))),
        };
        let sent = self.platform.send(Outgoing {
            tenant: call.tenant,
            delivery: &delivery.id,
            platform: &delivery.platform,
            to: way.to(),
            content: &delivery.content,
        });
        let sent = sent.await;
        // An adapter can quote its request, and all of this is stored.
        let token = way.token().map(|token| ("token".into(), token.0.clone()));
        let secret = Credential::new(token);
        Ok(match sent {
            Sent::Taken { message } => Outcome::Done {
                receipt: secret.hide(message),
            },
            Sent::Refused { code, words, again } => not_sent(&Failed::Platform {
                code: secret.hide(code),
                words: secret.hide(words),
                again,
            }),
            Sent::Unknown { why } => Outcome::Unknown {
                why: secret.hide(why),
            },
        })
    }

    async fn retract(&self, tenant: &TenantId, delivery: &Delivery) -> Outcome {
        let platform = &delivery.platform;
        if delivery.is_superseded()
            && let Some(message) = delivery.message()
            && self.platform.supports_retract(platform)
            && self.platform.retract(tenant, platform, message).await
        {
            Outcome::Done {
                receipt: String::new(),
            }
        } else {
            Outcome::NotDone {
                why: "the platform did not retract the message".into(),
            }
        }
    }

    async fn try_find(&self, call: &Call<'_>) -> Result<Outcome, String> {
        let (attempt, delivery) = self.delivery(call).await?;
        if attempt.retract {
            return Ok(Outcome::Unknown {
                why: "the platform does not report past retractions".into(),
            });
        }
        if matches!(delivery.state, State::Arrived { .. }) {
            let receipt = delivery.message().unwrap_or_default().into();
            return Ok(Outcome::Done { receipt });
        }
        if delivery.is_replaced {
            let why = "the owner sent it again".into();
            return Ok(Outcome::Unknown { why });
        }
        let found = self
            .platform
            .find(call.tenant, &delivery.platform, &delivery.id);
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
pub fn send_action(store: Arc<dyn RunStore>, platform: Arc<dyn Platform>) -> Box<dyn Action> {
    Box::new(Attempts { store, platform })
}

/// The index of what the owner can send again, by the time from which he can, the newest first.
pub const UNDELIVERED: &str = "undelivered";
/// The index of cancellable deliveries keyed by their Outbox subject key.
pub const SUBJECT_INDEX: &str = "subject";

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
        if self.can_cancel()
            && let Some(subject) = &self.subject
        {
            places.push(place(SUBJECT_INDEX, subject.key(), self.created_at));
        }
        if let Some(from) = self.can_be_replaced_from() {
            let newest_first = NEWEST_FIRST.saturating_sub(from);
            places.push(place(UNDELIVERED, self.bot.to_string(), newest_first));
        }
        places
    }

    fn wake(&self) -> Option<u64> {
        self.waits_until().or_else(|| self.retracts_at())
    }
}
