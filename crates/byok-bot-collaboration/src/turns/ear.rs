//! Hears how the runs of turns end, in the commit of the step that ends them.

use super::acts::kind;
use super::{Choice, Product, backend};
use crate::channel;
use crate::content::{
    self, Asked, Cause, Earlier, Envelope, HISTORY_TURNS, Opening, Proposable, Proposed,
    ProposedChange, Role, RoutineState, State, ThreadState, cut, message, name, read_answer,
};
use crate::rules::{
    Action, Bot, Card, Ending, Failure, Limits, Live, Need, NewAsk, OpenRoutines, Outcome, Plan,
    Quota, Routine, Row, Source, Status, Target, Thread, Turn, TurnEnd, Usage,
};
use crate::store::rows::{Record, change, decode};
use crate::store::{self, Ended, Find, Heard, Listener, NEWEST_FIRST, Offered};
use crate::{BotId, CardId, PersonId, ThreadId, TurnId};
use async_trait::async_trait;
use byok_host::extensions::{NotOffered, Registry};
use byok_host::runs::{Added, Followed, Follower, Home};
use byok_kernel::{RunId, TenantId};
use byok_store::StoreError;
use byok_store::runs::{Place as Index, RowChange, RowCheck, RunStore};
use byok_wire::v9::common::{AgentProfileRevision, RuntimeUnavailableCause, ToolsetId};
use byok_wire::v9::lifecycle::{Decline, DeclineCode, DeclineDetails};
use byok_wire::v9::offer::{EgressPolicy, ExecutionTarget, Offer};
use byok_wire::v9::terminal::{
    AgentEvidence, Cancelled, Complete, Fail, InferenceUsage, MemoryChange, RuntimeFailure,
    TaskFailure,
};
use byok_wire::v9::{MessageType, Payload, UniqueList};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::BTreeSet;
use std::sync::Arc;

/// Who a Bot is.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Profile {
    pub bot: BotId,
    /// The one person who talks with it, and who answers what it asks. It never changes.
    pub owner: PersonId,
    pub name: String,
    /// What the owner and the product always want from this Bot.
    pub instructions: String,
}

impl Profile {
    /// The index of the Bots of a person, by their ids.
    pub(crate) const OWNER: &'static str = "owner";
}

impl Record for Profile {
    const AREA: &'static str = "bot.profile";

    fn key(&self) -> String {
        self.bot.to_string()
    }

    fn places(&self) -> Vec<Index> {
        vec![Index {
            index: Self::OWNER.into(),
            group: self.owner.to_string(),
            at: 0,
        }]
    }
}

/// What a turn answered. A turn that failed can have one too, when its agent said something.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Answer {
    pub turn: TurnId,
    pub thread: ThreadId,
    /// See [`Turn::ordinal`].
    pub ordinal: u64,
    /// What the agent was asked, as it read it.
    pub request: String,
    pub text: String,
    /// The other threads that got work from it, for a line about each under the text.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub threads: Vec<ThreadId>,
    /// Proposals that never became a card, for the next message of the thread. The rules keep what
    /// they refused in [`TurnEnd::refused`].
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unfit: Vec<String>,
}

impl Record for Answer {
    const AREA: &'static str = "bot.answer";

    fn key(&self) -> String {
        self.turn.to_string()
    }

    fn places(&self) -> Vec<Index> {
        vec![Index {
            index: "thread".into(),
            group: self.thread.to_string(),
            at: NEWEST_FIRST.saturating_sub(self.ordinal),
        }]
    }
}

/// What a thread was told with the message of its newest turn.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) struct Told {
    pub thread: ThreadId,
    pub turn: TurnId,
    /// Digest of the [`State`].
    pub state: Option<String>,
    /// See [`News`].
    pub news: Vec<Item>,
    /// See [`Opening::actions`].
    pub actions: Vec<String>,
}

impl Record for Told {
    const AREA: &'static str = "bot.told";

    fn key(&self) -> String {
        self.thread.to_string()
    }
}

/// What a thread has to hear and no turn starts for. Each message of the thread tells it until a turn
/// ended well, because only such a turn has certainly read it.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) struct News {
    pub thread: ThreadId,
    pub items: Vec<Item>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Item {
    /// Its action got its end only after the Bot had heard that it is unknown.
    Card(CardId),
    /// The turn asked for something that the Host did not do.
    Refused(TurnId),
}

impl Record for News {
    const AREA: &'static str = "bot.news";

    fn key(&self) -> String {
        self.thread.to_string()
    }
}

impl News {
    /// Without what was read, and with what is new. `None` when nothing changes.
    pub async fn after(
        store: &dyn RunStore,
        tenant: &TenantId,
        thread: &ThreadId,
        read: &[Item],
        new: Option<Item>,
    ) -> Result<Option<RowChange>, StoreError> {
        let (news, revision) = load::<Self>(store, tenant, thread.as_str()).await?;
        let before = news.map(|news| news.items).unwrap_or_default();
        let mut items = before.clone();
        items.retain(|item| !read.contains(item));
        items.extend(new);
        // Old news is worth less than a short message.
        items.drain(..items.len().saturating_sub(MOST_NEWS));
        if items == before {
            return Ok(None);
        }
        let thread = thread.clone();
        change(&Self { thread, items }, revision).map(Some)
    }
}

const MOST_NEWS: usize = 16;

/// A row and its revision.
pub(super) async fn load<T: Record>(
    store: &dyn RunStore,
    tenant: &TenantId,
    key: &str,
) -> Result<(Option<T>, Option<u64>), StoreError> {
    match store.load_row(tenant, T::AREA, key).await? {
        Some(row) => Ok((Some(decode(&row.value)?), Some(row.revision))),
        None => Ok((None, None)),
    }
}

pub(super) async fn answers(
    store: &dyn RunStore,
    tenant: &TenantId,
    thread: &ThreadId,
    limit: u32,
) -> Result<Vec<Answer>, StoreError> {
    let found = store.places(tenant, Answer::AREA, "thread", thread.as_str(), None, limit);
    let mut answers = Vec::new();
    for (_, turn) in found.await? {
        answers.extend(load::<Answer>(store, tenant, &turn).await?.0);
    }
    Ok(answers)
}

/// What the message of a turn is made of.
pub(super) struct Context {
    pub profile: Profile,
    /// Nobody described the Bot anew since.
    pub profile_is: RowCheck,
    role: Role,
    /// `None` when this version cannot say it.
    pub request: Option<String>,
    /// All that the message tells of [`News`].
    items: Vec<Item>,
    refused: Vec<String>,
    news: Vec<String>,
    /// The oldest first.
    pub earlier: Vec<Earlier>,
}

impl Context {
    pub async fn load(
        store: &dyn RunStore,
        tenant: &TenantId,
        thread: &Thread,
        turn: &Turn,
    ) -> Result<Self, StoreError> {
        let loaded = load::<Profile>(store, tenant, thread.bot().as_str()).await?;
        let (Some(profile), Some(revision)) = loaded else {
            return Err(StoreError::Backend("a Bot without a profile".into()));
        };
        let profile_is = RowCheck {
            area: Profile::AREA.into(),
            key: Record::key(&profile),
            revision,
        };
        let cause = match &turn.source {
            Source::Answer { question } => {
                let (text, _) = load(store, tenant, question.as_str()).await?;
                let (end, _) = load(store, tenant, question.as_str()).await?;
                text.zip(end).map(|(text, end)| Cause::Answer(text, end))
            }
            Source::Action { card } => load_card(store, tenant, card).await?,
            Source::Owner { .. }
            | Source::Event { .. }
            | Source::Bot { .. }
            | Source::Reports { .. }
            | Source::Forward { .. } => None,
        };
        let mut earlier = answers(store, tenant, thread.id(), HISTORY_TURNS as u32 + 1).await?;
        earlier.retain(|answer| thread.remembers(&answer.turn, answer.ordinal));
        let (items, _) = load::<News>(store, tenant, thread.id().as_str()).await?;
        let items = items.map(|news| news.items).unwrap_or_default();
        let (mut refused, mut news) = (Vec::new(), Vec::new());
        for item in &items {
            if !remembers(store, tenant, thread, item).await? {
                continue;
            }
            match item {
                Item::Card(card) => {
                    if let Some(Cause::Card(card, end)) = load_card(store, tenant, card).await? {
                        news.extend(content::ended(&card, &end));
                    }
                }
                Item::Refused(turn) => {
                    let (end, _) = load::<TurnEnd>(store, tenant, turn.as_str()).await?;
                    let end = end.map(|end| end.refused).unwrap_or_default();
                    refused.extend(end.iter().map(content::data));
                    let (answer, _) = load::<Answer>(store, tenant, turn.as_str()).await?;
                    refused.extend(answer.into_iter().flat_map(|answer| answer.unfit));
                }
            }
        }
        let earlier = earlier.into_iter().rev().map(|answer| Earlier {
            request: answer.request,
            reply: answer.text,
        });
        Ok(Self {
            profile,
            profile_is,
            role: if thread.is_main() {
                Role::Main
            } else {
                Role::Worker
            },
            request: content::request(turn, cause.as_ref()),
            items,
            refused,
            news,
            earlier: earlier.collect(),
        })
    }

    pub fn message(&self, request: &str, state: Option<&State>) -> String {
        message(request, state, &self.refused, &self.news)
    }

    pub fn told(
        &self,
        thread: &ThreadId,
        turn: &TurnId,
        state: Option<&State>,
        actions: &[Proposable],
    ) -> Told {
        Told {
            thread: thread.clone(),
            turn: turn.clone(),
            state: state.map(content::digest_of),
            news: self.items.clone(),
            actions: actions.iter().map(|action| action.name.clone()).collect(),
        }
    }

    pub fn opening(
        &self,
        target: &ExecutionTarget,
        toolsets: &Option<UniqueList<ToolsetId, 1, 17>>,
        tools_version: String,
        actions: Vec<Proposable>,
    ) -> Opening {
        Opening {
            bot: self.profile.bot.clone(),
            role: self.role,
            target: target.clone(),
            toolsets: toolsets.clone(),
            tools_version,
            actions,
        }
    }
}

pub(super) fn envelope(home: &Home, egress: EgressPolicy) -> Result<Envelope, StoreError> {
    let revision = AgentProfileRevision::new(home.revision().to_string());
    Ok(Envelope {
        profile_revision: revision.map_err(backend)?,
        egress,
    })
}

/// Whether the owner has not cleared the context since then.
async fn remembers(
    store: &dyn RunStore,
    tenant: &TenantId,
    thread: &Thread,
    item: &Item,
) -> Result<bool, StoreError> {
    if thread.cleared().is_none() {
        return Ok(true);
    }
    let card = match item {
        Item::Card(card) => load::<Card>(store, tenant, card.as_str()).await?.0,
        Item::Refused(_) => None,
    };
    let turn = match (item, &card) {
        (Item::Refused(turn), _) => turn,
        (Item::Card(_), Some(card)) => &card.about.turn,
        (Item::Card(_), None) => return Ok(false),
    };
    let (turn, _) = load::<Turn>(store, tenant, turn.as_str()).await?;
    Ok(turn.is_some_and(|turn| thread.remembers(&turn.id, turn.ordinal)))
}

async fn load_card(
    store: &dyn RunStore,
    tenant: &TenantId,
    card: &CardId,
) -> Result<Option<Cause>, StoreError> {
    let (row, _) = load(store, tenant, card.as_str()).await?;
    let (end, _) = load(store, tenant, card.as_str()).await?;
    Ok(row.zip(end).map(|(row, end)| Cause::Card(row, end)))
}

/// Of these actions, in an order that does not depend on the caller.
pub(super) fn proposable(
    registry: &Registry,
    actions: &[String],
) -> Result<Vec<Proposable>, NotOffered> {
    let names: BTreeSet<_> = actions.iter().collect();
    let proposable = names.into_iter().map(|name| {
        // It is a tool of the Host, and what it sends has no card.
        if name == channel::SEND {
            return Err(NotOffered(name.clone()));
        }
        let definition = registry.action(name)?.definition();
        Ok(Proposable {
            name: name.clone(),
            description: definition.about.description.clone(),
            input_schema: definition.about.input_schema.clone(),
            has_account: definition.connector.is_some(),
            is_repeatable: definition.repeatable,
        })
    });
    proposable.collect()
}

/// Needs only what the step gives it, so [`Runs`](byok_host::runs::Runs) can have it.
pub(super) struct Ear {
    pub product: Arc<dyn Product>,
    pub registry: Arc<Registry>,
}

#[async_trait]
impl Follower for Ear {
    async fn follow(&self, step: Followed<'_>) -> Result<Added, StoreError> {
        Ok(store::follow(step, self).await?)
    }

    async fn home(
        &self,
        store: &dyn RunStore,
        tenant: &TenantId,
        home: &Home,
        now: u64,
    ) -> Result<Vec<RowChange>, StoreError> {
        store::introduced(store, tenant, home, now).await
    }
}

#[async_trait]
impl Listener for Ear {
    async fn heard(&self, ended: Ended<'_>) -> Result<Option<Heard>, StoreError> {
        match ended.step.said {
            Some(Payload::TaskComplete(complete)) => match &**complete {
                Complete::Plain(complete) => {
                    let offer = offer(&ended).await?;
                    let asked = read_answer(ended.turn, &offer, complete.document.as_ref());
                    let asked = asked.map_err(|unfit| {
                        Outcome::Failed(Failure::Run {
                            class: "output_schema".into(),
                            reason: Some(unfit.to_string()),
                        })
                    });
                    let text = complete.final_message.as_ref();
                    let text = text.unwrap_or(&complete.summary).clone();
                    let said = Said {
                        asked,
                        session: Some(complete.session_ref.clone()),
                        usage: complete.usage.as_ref(),
                        evidence: &complete.evidence,
                    };
                    self.told(&ended, said, Some(text)).await
                }
                // A Bot offers no sealed task, so nobody could read this.
                Complete::Sealed(_) => Ok(None),
            },
            Some(Payload::TaskFail(fail)) => {
                let (reason, failure, usage, evidence) = match &**fail {
                    Fail::Plain(fail) => (
                        Some(fail.reason.as_str().to_owned()),
                        &fail.failure,
                        &fail.usage,
                        &fail.evidence,
                    ),
                    Fail::Sealed(fail) => (None, &fail.failure, &fail.usage, &fail.evidence),
                };
                let said = Said {
                    asked: Err(Outcome::Failed(failed(failure.as_ref(), reason))),
                    session: None,
                    usage: usage.as_ref(),
                    evidence,
                };
                self.told(&ended, said, None).await
            }
            // What it used until then counts too.
            Some(Payload::TaskCancelled(cancelled)) => {
                let (usage, evidence) = match &**cancelled {
                    Cancelled::Plain(cancelled) => (&cancelled.usage, &cancelled.evidence),
                    Cancelled::Sealed(cancelled) => (&cancelled.usage, &cancelled.evidence),
                };
                let said = Said {
                    asked: Err(Outcome::Cancelled),
                    session: None,
                    usage: usage.as_ref(),
                    evidence,
                };
                self.told(&ended, said, None).await
            }
            Some(Payload::TaskDecline(decline)) if lost_session(&ended, details(decline)) => {
                self.again(&ended).await
            }
            Some(_) | None => Ok(None),
        }
    }

    async fn beside(
        &self,
        ended: Ended<'_>,
        heard: Option<&Heard>,
        made: &[Row],
    ) -> Result<Vec<RowChange>, StoreError> {
        let Followed { store, tenant, .. } = ended.step;
        let mut rows = Vec::new();
        if let Some(Heard::Ended { text, unfit, .. }) = heard
            && let Some(text) = text
        {
            let context = Context::load(store, tenant, ended.thread, ended.turn).await?;
            let own = &ended.turn.thread;
            let threads = made.iter().filter_map(|row| {
                let Row::Turn(turn) = row else { return None };
                (turn.thread != *own).then(|| turn.thread.clone())
            });
            let answer = Answer {
                turn: ended.turn.id.clone(),
                thread: own.clone(),
                ordinal: ended.turn.ordinal,
                request: context.request.unwrap_or_default(),
                text: text.clone(),
                threads: threads.collect::<BTreeSet<_>>().into_iter().collect(),
                unfit: unfit.clone(),
            };
            rows.push(change(&answer, None)?);
        }
        let mut read = Vec::new();
        let mut is_refused = matches!(heard, Some(Heard::Ended { unfit, .. }) if !unfit.is_empty());
        for row in made {
            if let Row::TurnEnd(end) = row
                && end.turn == ended.turn.id
            {
                is_refused |= !end.refused.is_empty();
                if matches!(end.ending, Ending::Succeeded { .. }) {
                    read = has_read(&ended).await?;
                }
            }
        }
        rows.extend(lost_home(&ended).await?);
        let refused = is_refused.then(|| Item::Refused(ended.turn.id.clone()));
        rows.extend(News::after(store, tenant, ended.thread.id(), &read, refused).await?);
        let text = match heard {
            Some(Heard::Ended { text, .. }) => text.as_deref(),
            Some(Heard::SessionLost { .. }) | None => None,
        };
        let (thread, turn, now) = (ended.thread, ended.turn, ended.step.now);
        rows.extend(channel::queue(store, tenant, thread, turn, text, made, now).await?);
        Ok(rows)
    }
}

struct Said<'a> {
    /// Or how the turn ends without a result.
    asked: Result<Asked, Outcome>,
    session: Option<String>,
    usage: Option<&'a InferenceUsage>,
    evidence: &'a AgentEvidence,
}

impl Ear {
    /// Makes a card of what the Bot proposes. The error is for the Bot.
    fn fit(&self, proposed: &Proposed, choice: &Choice) -> Result<NewAsk, String> {
        let offered = self.registry.action(&proposed.action);
        let offered = offered.map_err(|_| "the Host does not offer this action any more")?;
        let target = match (&offered.definition().connector, &proposed.account) {
            (None, _) => Target::NoAccount,
            (Some(_), None) => return Err("this action needs an `account`".into()),
            (Some(_), Some(id)) => {
                let accounts = &mut choice.accounts.iter();
                let account = accounts.find(|it| it.action == proposed.action && it.id == *id);
                let account = account.ok_or("this is no account of this action")?;
                Target::Connection {
                    id: account.id.clone(),
                    label: account.label.clone(),
                }
            }
        };
        let (id, kind) = (proposed.id.clone(), kind(offered));
        Ok(match &proposed.what {
            ProposedChange::Rule { reason } => NewAsk::Rule {
                id,
                digest: content::digest_of(&("rule", &kind, &target, reason)),
                kind,
                target,
                reason: reason.clone(),
            },
            ProposedChange::Action { summary, draft } => {
                offered.check(draft)?;
                NewAsk::Action {
                    id,
                    digest: content::digest_of(&("action", &kind, &target, summary, draft)),
                    action: Action {
                        kind,
                        target,
                        summary: summary.clone(),
                        draft: draft.clone(),
                    },
                }
            }
        })
    }

    /// The same turn with a new session, which gets the opening, the history and the state of
    /// the Host. What stood in the lost session is there no more. `None` when nobody can make the
    /// offer: an error here would keep the device from ever reporting the end of the run.
    async fn again(&self, ended: &Ended<'_>) -> Result<Option<Heard>, StoreError> {
        let Followed {
            store,
            tenant,
            change: step,
            ..
        } = ended.step;
        let before = offer(ended).await?;
        let terms = before.terms();
        let egress = terms.egress_policy.clone();
        let egress = egress.ok_or_else(|| StoreError::Backend("not an offer of a Bot".into()))?;
        // The device declines also when it got another introduction since the offer.
        let agent = store::agent(ended.bot.id())?;
        let home = Home::load(store, tenant, &ended.running.device, &agent).await?;
        let Some((home, _)) = home else {
            return Ok(None);
        };
        let context = Context::load(store, tenant, ended.thread, ended.turn).await?;
        let thread = ended.thread.id();
        let (told, revision) = load::<Told>(store, tenant, thread.as_str()).await?;
        let actions = told.map(|told| told.actions).unwrap_or_default();
        let Ok(actions) = proposable(&self.registry, &actions) else {
            return Ok(None);
        };
        let state = state(store, &*self.product, tenant, ended.thread, &actions).await?;
        let request = context.request.as_deref().unwrap_or_default();
        let message = context.message(request, state.as_ref());
        let told = context.told(thread, &ended.turn.id, state.as_ref(), &actions);
        let (target, toolsets) = (&terms.target, &terms.required_toolsets);
        let opening = context.opening(target, toolsets, String::new(), actions);
        let plan = Plan::Fresh { reset: None };
        let offer = opening.offer(&plan, &context.earlier, &message, &envelope(&home, egress)?);
        let Ok(offer) = offer else { return Ok(None) };
        let run = step.runs.iter().find(|run| *run.id() == ended.running.run);
        let wait = run.map_or(0, |run| run.submission().wait);
        Ok(Some(Heard::SessionLost {
            retry: RunId::new(name(ended.turn.id.as_str(), "run", 1)).map_err(backend)?,
            offer: Box::new(offer),
            wait,
            beside: vec![change(&told, revision)?],
        }))
    }

    async fn told(
        &self,
        ended: &Ended<'_>,
        said: Said<'_>,
        text: Option<String>,
    ) -> Result<Option<Heard>, StoreError> {
        let tenant = ended.step.tenant;
        let needs_choice = |asked: &Asked| !asked.deeds.is_empty() || !asked.proposals.is_empty();
        let choice = if said.asked.as_ref().is_ok_and(needs_choice) {
            self.product.choice(tenant, ended.bot.id()).await?
        } else {
            Choice::default()
        };
        let mut unfit = Vec::new();
        let outcome = match said.asked {
            Ok(asked) => {
                unfit.extend(asked.unfit);
                let mut asks: Vec<_> = asked.question.into_iter().collect();
                for proposed in asked.proposals {
                    match self.fit(&proposed, &choice) {
                        Ok(ask) => asks.push(ask),
                        Err(why) => unfit.push(content::data(&json!({
                            "action": proposed.action, "why": why,
                        }))),
                    }
                }
                Outcome::Succeeded {
                    note: asked.note,
                    asks,
                    deeds: asked.deeds,
                }
            }
            Err(outcome) => outcome,
        };
        let changed = match &said.evidence.memory_change {
            Some(MemoryChange::ReaderAttributed { paths }) => {
                paths.iter().map(|path| path.as_str().to_owned()).collect()
            }
            // Nobody can say that this turn did it.
            Some(
                MemoryChange::Unchanged {}
                | MemoryChange::Unattributed { .. }
                | MemoryChange::Unmeasured {},
            )
            | None => Vec::new(),
        };
        let heard = Heard::Ended {
            outcome,
            text,
            unfit,
            session: said.session,
            used: said.usage.map(usage),
            memory_changed: changed,
            offered: Offered {
                providers: choice.models.into_iter().map(|model| model.id).collect(),
                limits: choice.limits.unwrap_or(Limits::DEFAULT),
                basis: choice.basis,
            },
        };
        Ok(Some(heard))
    }
}

/// Makes the Host introduce the Bot again when the device did not give the introduction to this
/// run. The next turn has it then, in a new session.
async fn lost_home(ended: &Ended<'_>) -> Result<Option<RowChange>, StoreError> {
    let Followed {
        store, tenant, now, ..
    } = ended.step;
    let Some(Payload::TaskComplete(complete)) = ended.step.said else {
        return Ok(None);
    };
    let evidence = match &**complete {
        Complete::Plain(complete) => &complete.evidence,
        Complete::Sealed(complete) => &complete.evidence,
    };
    let agent = store::agent(ended.bot.id())?;
    let Some((home, check)) = Home::load(store, tenant, &ended.running.device, &agent).await?
    else {
        return Ok(None);
    };
    let offer = offer(ended).await?;
    let had = evidence.home_projection.as_ref();
    let lost = home.lost(tenant, &check, &offer.terms().agent_ref, had, now);
    lost.map_err(backend)
}

/// The news in the message of this turn.
async fn has_read(ended: &Ended<'_>) -> Result<Vec<Item>, StoreError> {
    let Followed { store, tenant, .. } = ended.step;
    let thread = ended.thread.id();
    let (told, _) = load::<Told>(store, tenant, thread.as_str()).await?;
    let told = told.filter(|told| told.turn == ended.turn.id);
    Ok(told.map(|told| told.news).unwrap_or_default())
}

/// What the run was offered.
async fn offer(ended: &Ended<'_>) -> Result<Offer, StoreError> {
    let Followed { store, tenant, .. } = ended.step;
    let request = store.request(tenant, &ended.running.run).await?;
    let request = request.ok_or_else(|| StoreError::Backend("a run without a request".into()))?;
    let payload = Payload::decode(MessageType::TaskOffer, &request).map_err(backend)?;
    let Payload::TaskOffer(offer) = payload else {
        return Err(StoreError::Backend(
            "a stored request is not an offer".into(),
        ));
    };
    Ok(*offer)
}

fn usage(usage: &InferenceUsage) -> Usage {
    Usage {
        ms: usage.duration_ms.map(|ms| ms.get().unsigned_abs()),
        tokens: usage.tokens().unwrap_or_default(),
    }
}

fn failed(failure: Option<&TaskFailure>, reason: Option<String>) -> Failure {
    let class = match failure {
        Some(TaskFailure::Quota(quota)) => {
            return Failure::Quota(Quota {
                resets_at: quota.resets_at.as_ref().map(|at| at.as_str().into()),
                scope: quota.scope.map(|scope| scope.as_str().into()),
            });
        }
        Some(TaskFailure::Runtime(class)) => class.as_str(),
        Some(TaskFailure::MemoryStart(class)) => class.as_str(),
        Some(TaskFailure::Unrecognized(failure)) => failure.class().as_str(),
        None => "unknown",
    };
    Failure::Run {
        class: class.into(),
        reason,
    }
}

fn details(decline: &Decline) -> &DeclineDetails {
    match decline {
        Decline::Plain(decline) => &decline.details,
        Decline::Sealed(decline) => &decline.details,
    }
}

/// The device cannot go on with the session of the run. It has no name of its own for an agent that
/// does not open an old session: that looks like an agent that does not start at all. A turn that is
/// declined with a new session too fails.
fn lost_session(ended: &Ended<'_>, details: &DeclineDetails) -> bool {
    let cause = details.runtime_unavailable.as_ref().map(|it| &it.cause);
    let is_lost = match &details.code {
        Some(DeclineCode::ReaderSessionUnavailable) => true,
        Some(DeclineCode::RuntimeUnavailable) => {
            matches!(cause, Some(RuntimeUnavailableCause::ProbeFailed))
        }
        // It has another introduction of the Bot than the session, or no such session.
        None => details.retryable == Some(false),
        Some(_) => false,
    };
    is_lost && matches!(ended.running.session, Plan::Resume { .. })
}

/// The last turn failed without a reason that the device knows. An agent that cannot open its old
/// session after the claim looks like this too, and then no later turn could go on with it.
pub(super) fn may_have_broken(thread: &Thread) -> bool {
    let ending = thread.last().map(|last| &last.ending);
    let Some(Ending::Failed {
        failure: Failure::Run { class, .. },
    }) = ending
    else {
        return false;
    };
    let unclear = [RuntimeFailure::Unknown, RuntimeFailure::RuntimeExited];
    unclear.iter().any(|it| it.as_str() == class)
}

/// Open threads that the main thread hears of.
const THREADS_SHOWN: u32 = 16;

/// What a thread has to know of the Host now, if there is anything.
pub(super) async fn state(
    store: &dyn RunStore,
    product: &dyn Product,
    tenant: &TenantId,
    thread: &Thread,
    actions: &[Proposable],
) -> Result<Option<State>, StoreError> {
    let bot = thread.bot();
    if !thread.is_main() {
        if !actions.iter().any(|action| action.has_account) {
            return Ok(None);
        }
        let mut accounts = product.choice(tenant, bot).await?.accounts;
        accounts.retain(|account| actions.iter().any(|action| action.name == account.action));
        return Ok(Some(State::Worker { accounts }));
    }
    let (row, _) = load::<Bot>(store, tenant, bot.as_str()).await?;
    let row = row.ok_or_else(|| StoreError::Backend("a thread without a Bot".into()))?;
    let mut threads = Vec::new();
    let what = Find::Open(bot);
    let (index, group) = what.index();
    let open = store.places(tenant, Thread::AREA, index, group, None, THREADS_SHOWN);
    for (_, id) in open.await? {
        if let (Some(thread), _) = load::<Thread>(store, tenant, &id).await? {
            threads.push(ThreadState {
                id: thread.id().clone(),
                title: thread.title().as_str().into(),
                status: status(&thread).into(),
                model: thread.provider().map(Into::into),
                last: last(store, tenant, &thread).await?,
            });
        }
    }
    let mut routines = Vec::new();
    let (open, _) = load::<OpenRoutines>(store, tenant, bot.as_str()).await?;
    for id in open.into_iter().flat_map(|open| open.routines) {
        if let (Some(routine), _) = load::<Routine>(store, tenant, id.as_str()).await? {
            routines.push(RoutineState {
                id: routine.id,
                schedule: routine.schedule,
                prompt: routine.prompt,
                status: routine.lifecycle,
            });
        }
    }
    // In an order that does not change when one of them does something.
    threads.sort_by(|a, b| a.id.cmp(&b.id));
    Ok(Some(State::Main {
        mode: row.mode(),
        threads,
        models: product.choice(tenant, bot).await?.models,
        routines,
    }))
}

/// Of each thread that the main one hears of.
const LAST_BYTES: usize = 400;

async fn last(
    store: &dyn RunStore,
    tenant: &TenantId,
    thread: &Thread,
) -> Result<Option<String>, StoreError> {
    let Some(last) = thread.last() else {
        return Ok(None);
    };
    if let Ending::Failed { failure } = &last.ending {
        return Ok(Some(cut(&content::data(failure), LAST_BYTES)));
    }
    let (answer, _) = load::<Answer>(store, tenant, last.turn.as_str()).await?;
    Ok(answer.map(|answer| cut(&answer.text, LAST_BYTES)))
}

fn status(thread: &Thread) -> &'static str {
    match thread.status(&Live::default()) {
        Status::Resolved { .. } => "closed",
        Status::NeedsYou(Need::Blocked { .. } | Need::Quota(_)) => "blocked",
        Status::NeedsYou(Need::Failed { .. }) => "failed",
        Status::NeedsYou(Need::Question { .. } | Need::Card { .. } | Need::Approval { .. }) => {
            "waits for the owner"
        }
        Status::Working { .. } | Status::Acting { .. } => "works",
        Status::Waiting { .. } => "has work that waits",
        Status::ReadyForReview { .. } => "done, the owner has not seen it",
        Status::Idle(_) => "idle",
    }
}
