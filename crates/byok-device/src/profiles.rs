//! The standing instructions of each agent, as the Host projects them, and which session began with
//! which.
//!
//! The Host sends them as `agent.home.projection` and gets its answer by a request of its own. Their
//! place is a file of this device. The home has no copy, because an agent can write there.
//! A projection is taken at once, also while the agent works, and holds for the next session.

use crate::connection::Session;
use crate::executions::{Declined, Refusal};
use crate::http::{Ask, Request};
use crate::mailbox::Lost;
use async_trait::async_trait;
use byok_kernel::{AgentId, AttemptId};
use byok_runtime::{Descriptor, Found, Launch, OpenError, Runtime, Session as Opened};
use byok_store::{ProfileStore, StoreError};
use byok_wire::proof::canonical_json;
use byok_wire::v9::agent::HomeProjectionPush;
use byok_wire::v9::common::AgentRef;
use byok_wire::v9::http::{
    Body as _, HomeProjectionCompletion, HomeProjectionOutcome, HomeProjectionReadback,
};
use byok_wire::v9::terminal::HomeProjection;
use byok_wire::v9::{MessageType, Payload};
use serde::Deserialize;
use std::cmp::Ordering;
use std::collections::HashMap;
use std::fmt;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;
use tokio::sync::{self, watch};

/// The one content that this device can read.
const SCHEMA: &str = "bot-profile.v1";

const DEADLINE: Duration = Duration::from_secs(30);
/// It has the ids, and an agent id has no other bound than its message.
const MOST_ANSWER_BYTES: usize = 64 * 1024;

/// Where the Host hears what became of a projection.
#[async_trait]
pub trait Receipts: Send + Sync {
    /// Returns when the Host has stored it.
    async fn complete(&self, completion: &HomeProjectionCompletion) -> Result<(), ProjectionError>;
}

/// Why the Host does not know that this device has a projection. It has to come again, except after
/// [`Self::Refused`].
#[derive(Debug, thiserror::Error)]
pub enum ProjectionError {
    /// The Host will never take this answer.
    #[error("the Host refuses the answer to a projection: {0}")]
    Refused(String),
    #[error("the answer to a projection did not reach the Host: {0}")]
    Unavailable(String),
    #[error("this device cannot use a projection: {0}")]
    Content(&'static str),
    #[error("the profiles of this device cannot be used: {0}")]
    Store(#[from] StoreError),
    #[error("the stored profile of an agent was written by another version of this device")]
    Record,
}

/// See [`HttpTransport::profiles`](crate::connection::HttpTransport::profiles).
pub struct Profiles {
    store: Arc<dyn ProfileStore>,
    receipts: Arc<dyn Receipts>,
    /// Held from the reading of a profile to its replacement. The mailbox begins with its messages in
    /// their order, so an offer sees the projection that came before it.
    order: sync::Mutex<()>,
    /// What the executions of this process run with.
    used: Mutex<HashMap<AttemptId, HomeProjection>>,
}

impl fmt::Debug for Profiles {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Profiles").finish_non_exhaustive()
    }
}

/// What an offer runs with.
pub(crate) struct Brief<'a> {
    profiles: &'a Profiles,
    agent: AgentId,
    revision: String,
    stored: Option<HomeProjectionPush>,
    persona: Persona,
}

/// What the Host says that an agent is told.
#[derive(Default)]
struct Persona {
    text: String,
    /// Where the part begins that only this agent has, see `HomeText` of byok-host.
    own_from: Option<usize>,
}

impl Profiles {
    pub fn new(store: Arc<dyn ProfileStore>, receipts: Arc<dyn Receipts>) -> Self {
        Self {
            store,
            receipts,
            order: sync::Mutex::default(),
            used: Mutex::default(),
        }
    }

    fn used(&self) -> MutexGuard<'_, HashMap<AttemptId, HomeProjection>> {
        self.used.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Takes `agent.home.projection`. Returns when the projection is stored and the Host has the answer.
    ///
    /// The answer to the same request is always the same.
    pub async fn take(&self, push: HomeProjectionPush) -> Result<(), ProjectionError> {
        persona(&push)?;
        let outcome = {
            let _order = self.order.lock().await;
            self.apply(&push).await?
        };
        let completion = HomeProjectionCompletion {
            request_id: push.request_id,
            agent_ref: push.agent_ref,
            projection_hash: push.projection_hash,
            outcome,
        };
        self.receipts.complete(&completion).await
    }

    async fn apply(
        &self,
        push: &HomeProjectionPush,
    ) -> Result<HomeProjectionOutcome, ProjectionError> {
        let agent = agent(push.agent_ref.agent_id.as_str());
        if let Some(stored) = self.stored(&agent).await? {
            match order(push).cmp(&order(&stored)) {
                Ordering::Less => return Ok(HomeProjectionOutcome::Stale),
                Ordering::Equal if push.projection_hash != stored.projection_hash => {
                    return Ok(HomeProjectionOutcome::Conflict);
                }
                Ordering::Equal if push.request_id == stored.request_id => {
                    return Ok(HomeProjectionOutcome::Applied);
                }
                Ordering::Equal => return Ok(HomeProjectionOutcome::Idempotent),
                Ordering::Greater => {}
            }
        }
        let record = Payload::from(push.clone()).encode();
        self.store.put_profile(&agent, record).await?;
        Ok(HomeProjectionOutcome::Applied)
    }

    async fn stored(&self, agent: &AgentId) -> Result<Option<HomeProjectionPush>, ProjectionError> {
        let Some(record) = self.store.profile(agent).await? else {
            return Ok(None);
        };
        match Payload::decode(MessageType::AgentHomeProjection, &record) {
            Ok(Payload::AgentHomeProjection(push)) => Ok(Some(*push)),
            _ => Err(ProjectionError::Record),
        }
    }

    /// What an offer runs with, or why it cannot run. An agent that never got a projection has no
    /// instructions.
    /// An agent never works with the instructions of another revision.
    pub(crate) async fn brief(&self, agent_ref: &AgentRef) -> Result<Brief<'_>, Declined> {
        let agent = agent(agent_ref.agent_id.as_str());
        let revision = agent_ref.profile_revision.as_str().to_owned();
        let stored = {
            let _order = self.order.lock().await;
            self.stored(&agent).await
        };
        let stored = stored.map_err(|_| unreadable())?;
        if let Some(stored) = &stored
            && stored.agent_ref.profile_revision.as_str() != revision
        {
            let has = stored.agent_ref.profile_revision.as_str();
            let why = format!("the offer is for revision {revision} of the agent, not for {has}");
            // The projection that the offer means can be on its way.
            let is_older = revision
                .parse()
                .is_ok_and(|revision: i64| order(stored).0 < revision);
            return Err(declined(why, is_older));
        }
        let persona = stored.as_ref().map(persona).transpose();
        let persona = persona.map_err(|error| declined(error.to_string(), false))?;
        Ok(Brief {
            profiles: self,
            agent,
            revision,
            stored,
            persona: persona.unwrap_or_default(),
        })
    }

    /// The projection that `attempt` runs with, for its report.
    pub(crate) fn of(&self, attempt: &AttemptId) -> Option<HomeProjection> {
        self.used().get(attempt).cloned()
    }

    pub(crate) fn forget(&self, attempt: &AttemptId) {
        self.used().remove(attempt);
    }
}

impl Brief<'_> {
    /// Everything that the agent is told, for a launch whose runtime is not known. It is exactly what
    /// the Host sent, because a session goes on only with the instructions that it began with.
    pub fn instructions(&self) -> Option<String> {
        let text = &self.persona.text;
        (!text.is_empty()).then(|| text.clone())
    }

    /// Moves what only this agent has into the first message, for a runtime that never drops that.
    pub fn open(&self, launch: &mut Launch) {
        let Persona { text, own_from } = &self.persona;
        if let Some((shared, own)) = own_from.and_then(|at| text.split_at_checked(at)) {
            let part = |text: &str| (!text.is_empty()).then(|| text.to_owned());
            launch.instructions = part(shared.trim());
            launch.opening = part(own.trim());
        }
    }

    /// Makes `runtime` keep what its session begins with. A session that began with something else,
    /// or that nobody knows, is refused as lost: not every agent would notice, and the Host can begin
    /// another one at once.
    pub async fn bind(
        self,
        attempt: &AttemptId,
        runtime: Arc<dyn Runtime>,
        launch: &Launch,
    ) -> Result<Arc<dyn Runtime>, Declined> {
        let Self {
            profiles,
            agent,
            revision,
            stored,
            persona: _,
        } = self;
        let hash = stored
            .as_ref()
            .map(|stored| stored.projection_hash.as_str());
        let mut record = vec![
            Some(runtime.descriptor().id.as_str()),
            Some(&*revision),
            hash,
        ];
        // Codex keeps the permissions that its session began with, also after the user took them back.
        if launch.without_asking {
            record.push(Some("without_asking"));
        }
        let record = serde_json::json!(record).to_string();
        if let Some(session) = &launch.resume {
            let began = profiles.store.session(&agent, &session.0).await;
            let began = began.map_err(|_| unreadable())?;
            if began.is_none_or(|began| began != record) {
                let why = "the session did not begin on this device with this runtime, this profile of \
                           the agent and this choice of the user about questions";
                return Err(Declined::Unable(Refusal::lost_session(why)));
            }
        }
        if let Some(stored) = stored {
            let used = HomeProjection {
                profile_revision: stored.agent_ref.profile_revision,
                projection_hash: stored.projection_hash,
            };
            profiles.used().insert(attempt.clone(), used);
        }
        Ok(Arc::new(Recorded {
            runtime,
            store: profiles.store.clone(),
            agent,
            record,
        }))
    }
}

/// A runtime whose session is known before it gets its first prompt.
struct Recorded {
    runtime: Arc<dyn Runtime>,
    store: Arc<dyn ProfileStore>,
    agent: AgentId,
    record: String,
}

#[async_trait]
impl Runtime for Recorded {
    fn descriptor(&self) -> &Descriptor {
        self.runtime.descriptor()
    }

    async fn probe(&self, launch: Launch) -> Result<Found, OpenError> {
        self.runtime.probe(launch).await
    }

    async fn start(&self, launch: Launch) -> Result<Opened, OpenError> {
        let (_never, ended) = watch::channel(false);
        self.start_unless(launch, ended).await
    }

    async fn start_unless(
        &self,
        launch: Launch,
        ended: watch::Receiver<bool>,
    ) -> Result<Opened, OpenError> {
        let opened = self.runtime.start_unless(launch, ended).await?;
        let session = opened.control.session_ref();
        let put = self
            .store
            .put_session(&self.agent, &session.0, self.record.clone());
        if let Err(error) = put.await {
            opened.control.close().await?;
            let why = format!("the session cannot be stored: {error}");
            return Err(OpenError::Failed(why));
        }
        Ok(opened)
    }
}

/// Without the words of the store, which may name a path.
fn unreadable() -> Declined {
    declined(
        "the profiles of this device cannot be read".to_owned(),
        true,
    )
}

/// Wire v9 has no code for these, and TypeScript sends none.
fn declined(reason: String, retryable: bool) -> Declined {
    Declined::Unable(Refusal {
        reason,
        code: None,
        cause: None,
        retryable,
    })
}

fn agent(id: &str) -> AgentId {
    let Ok(agent) = AgentId::new(id) else {
        unreachable!("the id of an agent on the wire is not empty")
    };
    agent
}

/// The revision of the profile, and of its rendering by the Host.
fn order(push: &HomeProjectionPush) -> (i64, i64) {
    let Ok(profile) = push.agent_ref.profile_revision.as_str().parse() else {
        unreachable!("the revision of a projection is a number")
    };
    let rendering = push.host_revision.map_or(0, |revision| revision.get());
    (profile, rendering)
}

/// The instructions in a projection, whose content has to be the one that its hash names.
fn persona(push: &HomeProjectionPush) -> Result<Persona, ProjectionError> {
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Profile {
        schema_version: String,
        persona: String,
        shared_bytes: Option<usize>,
    }

    let refused = |why| Err(ProjectionError::Content(why));
    let Ok(content) = serde_json::from_str::<serde_json::Value>(&push.projection.json().to_text())
    else {
        unreachable!("the text of a JSON value is JSON")
    };
    let Ok(canonical) = canonical_json(&content) else {
        return refused("its content has a number that has no canonical form");
    };
    if push.projection_hash.as_str() != crate::blobs::digest(canonical.as_bytes()) {
        return refused("its hash is that of another content");
    }
    match serde_json::from_value(content) {
        Ok(Profile {
            schema_version,
            persona: text,
            shared_bytes: own_from,
        }) if schema_version == SCHEMA => {
            if own_from.is_some_and(|at| !text.is_char_boundary(at)) {
                return refused("its own part does not begin in the text");
            }
            Ok(Persona { text, own_from })
        }
        _ => refused("its content is no profile of a bot"),
    }
}

/// `PUT /byok/agent-home-projections/:requestId/completion`.
#[async_trait]
impl Receipts for Session {
    async fn complete(&self, completion: &HomeProjectionCompletion) -> Result<(), ProjectionError> {
        /// The code of a refusal.
        #[derive(Deserialize)]
        struct Refused {
            error: String,
        }

        let request = Request {
            path: &completion.path(),
            token: None,
            ask: Ask::Put(&completion.encode()),
            idempotency_key: None,
            deadline: DEADLINE,
            max_answer_bytes: MOST_ANSWER_BYTES,
        };
        let unavailable = |why: String| Err(ProjectionError::Unavailable(why));
        let answer = match self.ask(request).await {
            Ok(answer) => answer,
            Err(Lost::Refused(why) | Lost::Unavailable { reason: why, .. }) => {
                return unavailable(why);
            }
            Err(Lost::Halt(halt)) => return unavailable(format!("{halt:?}")),
        };
        if answer.status == 200 {
            let stored = HomeProjectionReadback::decode(&answer.body);
            if stored.is_ok_and(|stored| self.is_ours(completion, stored)) {
                return Ok(());
            }
            return unavailable("the Host did not say that it has it".to_owned());
        }
        let refused = serde_json::from_str::<Refused>(&answer.body);
        let code = refused.map(|refused| refused.error).unwrap_or_default();
        // Each is about this request, which comes back as it is. Any other answer can change.
        let is_final = matches!(
            (answer.status, &*code),
            (404, "agent_home_projection_request_not_found")
                | (422, "agent_home_projection_receipt_mismatch")
                | (409, "agent_home_projection_completion_conflict")
        );
        if is_final {
            return Err(ProjectionError::Refused(code));
        }
        unavailable(format!("the Host answered with status {}", answer.status))
    }
}

impl Session {
    fn is_ours(
        &self,
        completion: &HomeProjectionCompletion,
        stored: HomeProjectionReadback,
    ) -> bool {
        let ours = self.installation();
        let expected = HomeProjectionReadback {
            tenant_id: ours.tenant_id.as_str().to_owned(),
            device_id: ours.device_id.as_str().to_owned(),
            request_id: completion.request_id.clone(),
            agent_ref: completion.agent_ref.clone(),
            projection_hash: completion.projection_hash.clone(),
            status: completion.outcome.into(),
            completed_at: stored.completed_at.clone(),
        };
        stored == expected && stored.completed_at.is_some()
    }
}
