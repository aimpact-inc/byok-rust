//! Hears how the runs of turns end, in the commit of the step that ends them.

use super::{Choice, Product, backend};
use crate::content::{
    self, Earlier, Envelope, HISTORY_TURNS, Opening, Role, State, ThreadState, message, name,
    read_answer,
};
use crate::rules::{
    Bot, Failure, Limits, Live, Need, Outcome, Plan, Quota, Refused, Source, Status, Thread, Turn,
    TurnEnd, Usage,
};
use crate::store::rows::{Record, change, decode};
use crate::store::{self, Ended, Find, Heard, Listener, NEWEST_FIRST, Offered};
use crate::{BotId, PersonId, ThreadId, TurnId};
use async_trait::async_trait;
use byok_host::runs::{Added, Followed, Follower};
use byok_kernel::{RunId, TenantId};
use byok_store::StoreError;
use byok_store::runs::{Place as Index, RowChange, RunStore};
use byok_wire::v9::common::{AgentProfileRevision, ToolsetId};
use byok_wire::v9::lifecycle::{Decline, DeclineCode, DeclineDetails};
use byok_wire::v9::offer::{EgressPolicy, ExecutionTarget, Offer};
use byok_wire::v9::terminal::{
    AgentEvidence, Complete, Fail, InferenceUsage, MemoryChange, TaskFailure,
};
use byok_wire::v9::{MessageType, Payload, UniqueList};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

/// Who a Bot is.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Profile {
    pub bot: BotId,
    /// The one person who talks with it, and who answers what it asks. It never changes.
    pub owner: PersonId,
    pub name: String,
    /// See [`Opening::instructions`].
    pub instructions: String,
}

impl Record for Profile {
    const AREA: &'static str = "bot.profile";

    fn key(&self) -> String {
        self.bot.to_string()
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

/// What the main thread was told about its Bot.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) struct Told {
    pub thread: ThreadId,
    pub turn: TurnId,
    /// Digest of the [`State`](crate::content::State).
    pub state: String,
}

impl Record for Told {
    const AREA: &'static str = "bot.told";

    fn key(&self) -> String {
        self.thread.to_string()
    }
}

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
    revision: u64,
    role: Role,
    /// `None` when this version cannot say it.
    pub request: Option<String>,
    pub refused: Vec<Refused>,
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
        let (profile, revision) = load(store, tenant, thread.bot().as_str()).await?;
        let (Some(profile), Some(revision)) = (profile, revision) else {
            return Err(StoreError::Backend("a Bot without a profile".into()));
        };
        let mut asked = None;
        if let Source::Answer { question } = &turn.source {
            let (text, _) = load(store, tenant, question.as_str()).await?;
            let (end, _) = load(store, tenant, question.as_str()).await?;
            asked = text.zip(end);
        }
        let asked = asked.as_ref().map(|(question, end)| (question, end));
        let mut refused = Vec::new();
        if let Some(last) = thread.last() {
            let (end, _) = load::<TurnEnd>(store, tenant, last.turn.as_str()).await?;
            refused = end.map(|end| end.refused).unwrap_or_default();
        }
        let earlier = answers(store, tenant, thread.id(), HISTORY_TURNS as u32 + 1).await?;
        let earlier = earlier.into_iter().rev().map(|answer| Earlier {
            request: answer.request,
            reply: answer.text,
        });
        Ok(Self {
            profile,
            revision,
            role: if thread.is_main() {
                Role::Main
            } else {
                Role::Worker
            },
            request: content::request(turn, asked),
            refused,
            earlier: earlier.collect(),
        })
    }

    pub fn opening(
        &self,
        target: &ExecutionTarget,
        toolsets: &Option<UniqueList<ToolsetId, 1, 17>>,
        tools_version: String,
    ) -> Opening {
        Opening {
            bot: self.profile.bot.clone(),
            role: self.role,
            name: self.profile.name.clone(),
            instructions: self.profile.instructions.clone(),
            target: target.clone(),
            toolsets: toolsets.clone(),
            tools_version,
        }
    }

    pub fn envelope(&self, egress: EgressPolicy) -> Result<Envelope, StoreError> {
        let revision = AgentProfileRevision::new(self.revision.to_string());
        Ok(Envelope {
            profile_revision: revision.map_err(backend)?,
            egress,
        })
    }
}

/// Needs only what the step gives it, so [`Runs`](byok_host::runs::Runs) can have it.
pub(super) struct Ear {
    pub product: Arc<dyn Product>,
}

#[async_trait]
impl Follower for Ear {
    async fn follow(&self, step: Followed<'_>) -> Result<Added, StoreError> {
        Ok(store::follow(step, self).await?)
    }
}

#[async_trait]
impl Listener for Ear {
    async fn heard(&self, ended: Ended<'_>) -> Result<(Option<Heard>, Vec<RowChange>), StoreError> {
        match ended.step.said {
            Some(Payload::TaskComplete(complete)) => match &**complete {
                Complete::Plain(complete) => {
                    let offer = offer(&ended).await?;
                    let answer = read_answer(&ended.turn.id, &offer, complete.document.as_ref());
                    let outcome = answer.unwrap_or_else(|unfit| {
                        Outcome::Failed(Failure::Run {
                            class: "output_schema".into(),
                            reason: Some(unfit.to_string()),
                        })
                    });
                    let text = complete.final_message.as_ref();
                    let text = text.unwrap_or(&complete.summary).clone();
                    let said = Said {
                        outcome,
                        session: Some(complete.session_ref.clone()),
                        usage: complete.usage.as_ref(),
                        evidence: &complete.evidence,
                    };
                    self.told(&ended, said, Some(text)).await
                }
                // A Bot offers no sealed task, so nobody could read this.
                Complete::Sealed(_) => Ok((None, Vec::new())),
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
                    outcome: Outcome::Failed(failed(failure.as_ref(), reason)),
                    session: None,
                    usage: usage.as_ref(),
                    evidence,
                };
                self.told(&ended, said, None).await
            }
            Some(Payload::TaskDecline(decline)) if lost_session(&ended, details(decline)) => {
                Ok((self.again(&ended).await?, Vec::new()))
            }
            Some(_) | None => Ok((None, Vec::new())),
        }
    }
}

struct Said<'a> {
    outcome: Outcome,
    session: Option<String>,
    usage: Option<&'a InferenceUsage>,
    evidence: &'a AgentEvidence,
}

impl Ear {
    /// The same turn with a new session, which gets the opening, the history and the state of
    /// the Host. What stood in the lost session is there no more. `None` when nobody can make the
    /// offer: an error here would keep the device from ever reporting the end of the run.
    async fn again(&self, ended: &Ended<'_>) -> Result<Option<Heard>, StoreError> {
        let Followed {
            store,
            tenant,
            change,
            ..
        } = ended.step;
        let before = offer(ended).await?;
        let terms = before.terms();
        let egress = terms.egress_policy.clone();
        let egress = egress.ok_or_else(|| StoreError::Backend("not an offer of a Bot".into()))?;
        let context = Context::load(store, tenant, ended.thread, ended.turn).await?;
        let state = if ended.thread.is_main() {
            Some(state(store, &*self.product, tenant, ended.bot.id()).await?)
        } else {
            None
        };
        let request = context.request.as_deref().unwrap_or_default();
        let message = message(request, state.as_ref(), &context.refused);
        let opening = context.opening(&terms.target, &terms.required_toolsets, String::new());
        let plan = Plan::Fresh { reset: None };
        let offer = opening.offer(
            &plan,
            &context.earlier,
            &message,
            &context.envelope(egress)?,
        );
        let Ok(offer) = offer else { return Ok(None) };
        let run = change
            .runs
            .iter()
            .find(|run| *run.id() == ended.running.run);
        let wait = run.map_or(0, |run| run.submission().wait);
        Ok(Some(Heard::SessionLost {
            retry: RunId::new(name(ended.turn.id.as_str(), "run", 1)).map_err(backend)?,
            offer: Box::new(offer),
            wait,
        }))
    }

    async fn told(
        &self,
        ended: &Ended<'_>,
        said: Said<'_>,
        text: Option<String>,
    ) -> Result<(Option<Heard>, Vec<RowChange>), StoreError> {
        let Followed { store, tenant, .. } = ended.step;
        let does = matches!(&said.outcome, Outcome::Succeeded { deeds, .. } if !deeds.is_empty());
        let choice = if does {
            self.product.choice(tenant, ended.bot.id()).await?
        } else {
            Choice::default()
        };
        let mut rows = Vec::new();
        if let Some(text) = text {
            let context = Context::load(store, tenant, ended.thread, ended.turn).await?;
            let answer = Answer {
                turn: ended.turn.id.clone(),
                thread: ended.turn.thread.clone(),
                ordinal: ended.turn.ordinal,
                request: context.request.unwrap_or_default(),
                text,
            };
            rows.push(change(&answer, None)?);
        }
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
            outcome: said.outcome,
            session: said.session,
            used: said.usage.map(usage),
            memory_changed: changed,
            offered: Offered {
                providers: choice.models.into_iter().map(|model| model.id).collect(),
                limits: choice.limits.unwrap_or(Limits::DEFAULT),
                basis: choice.basis,
            },
        };
        Ok((Some(heard), rows))
    }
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
    let tokens = [usage.prompt_tokens, usage.completion_tokens];
    let tokens = tokens.into_iter().flatten().map(|count| count.get());
    let number = |number: i64| u64::try_from(number).unwrap_or(0);
    Usage {
        ms: usage.duration_ms.map(|ms| number(ms.get())),
        tokens: number(tokens.sum()),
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

/// The device does not have the session that the run continues.
fn lost_session(ended: &Ended<'_>, details: &DeclineDetails) -> bool {
    matches!(ended.running.session, Plan::Resume { .. })
        && matches!(details.code, Some(DeclineCode::ReaderSessionUnavailable))
}

/// Open threads that the main thread hears of.
const THREADS_SHOWN: u32 = 16;

/// What the main thread knows about its Bot now.
pub(super) async fn state(
    store: &dyn RunStore,
    product: &dyn Product,
    tenant: &TenantId,
    bot: &BotId,
) -> Result<State, StoreError> {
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
            });
        }
    }
    // In an order that does not change when one of them does something.
    threads.sort_by(|a, b| a.id.cmp(&b.id));
    Ok(State {
        mode: row.mode(),
        threads,
        models: product.choice(tenant, bot).await?.models,
    })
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
