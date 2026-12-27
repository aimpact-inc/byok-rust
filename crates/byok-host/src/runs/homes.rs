//! What a device puts before every run of an agent: who the agent is, and what always holds for it.
//!
//! The text goes ahead of the runs, in a message of its own, so that no run carries it again and an
//! agent that shortens its conversation still has it. A run is only offered when the device has the
//! text, and it names the revision that it needs.

use super::{Runs, backend};
use crate::http::secret::{content_hash, uuid_of};
use byok_kernel::{AgentId, InstallationId, TenantId};
use byok_store::runs::{Place, RowChange, RowCheck, RunStore, tell, write_rows};
use byok_store::{StoreError, Versioned};
use byok_wire::v9::PayloadError;
use byok_wire::v9::agent::{HomeProjectionPush, OpaqueJson};
use byok_wire::v9::common::{self, AgentRef, ContentHash, HomeAgentRef, HomeProfileRevision, Uuid};
use byok_wire::v9::http::{HomeProjectionCompletion, HomeProjectionOutcome};
use byok_wire::v9::json::{Json, Number};
use byok_wire::v9::terminal::HomeProjection;
use serde::{Deserialize, Serialize};
use std::fmt;

pub(crate) const AREA: &str = "agent-homes";
/// The index that finds the texts of a device.
const BY_DEVICE: &str = "device";
const MAX_CONFLICTS: usize = 16;

/// What a device puts before every run of an agent.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HomeText {
    /// The same for every agent of the Host.
    pub shared: String,
    /// What only this agent has, such as its name. A model service reads the start of a request at a
    /// lower price when it knows it, so a runtime that can does not put this before the tools.
    pub own: String,
}

impl HomeText {
    fn whole(&self) -> String {
        let parts = [&*self.shared, &*self.own];
        let parts: Vec<_> = parts.into_iter().filter(|part| !part.is_empty()).collect();
        parts.join("\n\n")
    }

    /// Where the own part begins, with the empty line before it.
    fn shared_bytes(&self) -> Option<usize> {
        (!self.own.is_empty()).then_some(self.shared.len())
    }
}

/// The text of one agent on one installation, as the Host gave it last.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Home {
    installation: InstallationId,
    agent: AgentId,
    /// Grows with every message about this home. Also when the Host lost its rows, because it is
    /// never behind the clock.
    revision: u64,
    text: String,
    /// See [`HomeText::shared_bytes`]. A home of an earlier version has none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    shared_bytes: Option<usize>,
    sent_at: u64,
    answer: Option<Answer>,
    /// A run went without a text that the device had taken, and no run has shown since that the
    /// device uses one. A second time is no reason to send it again: each time costs a new session,
    /// and an old program never says what its runs had.
    is_doubtful: bool,
}

/// What the device did with the text.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Answer {
    taken: Taken,
    at: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Taken {
    Applied,
    /// It had this revision with this text already.
    Idempotent,
    /// It has a newer revision.
    Stale,
    /// It has this revision with another text.
    Conflict,
    /// It took the text, and a run began without it.
    Lost,
}

/// The flag of a hello.
const CAPABILITY: &str = "agent-home-projection";
/// One row for each installation, see [`Greeting`].
const GREETINGS: &str = "agent-home-devices";
const PREPARATION_CAPABILITY: &str = "agent-input-preparation-v9";

/// What the last hello of an installation said.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Greeting {
    pub(crate) takes_homes: bool,
    #[serde(default)]
    pub(crate) messages: bool,
    #[serde(default)]
    pub(crate) takes_preparations: bool,
}

impl From<HomeProjectionOutcome> for Taken {
    fn from(outcome: HomeProjectionOutcome) -> Self {
        match outcome {
            HomeProjectionOutcome::Applied => Self::Applied,
            HomeProjectionOutcome::Idempotent => Self::Idempotent,
            HomeProjectionOutcome::Stale => Self::Stale,
            HomeProjectionOutcome::Conflict => Self::Conflict,
        }
    }
}

/// Without the text, which belongs to the user.
impl fmt::Debug for Home {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Home")
            .field("installation", &self.installation)
            .field("agent", &self.agent)
            .field("revision", &self.revision)
            .field("answer", &self.answer)
            .finish_non_exhaustive()
    }
}

#[derive(Debug, thiserror::Error)]
pub enum HomeError {
    /// Nothing is sent. Another text can fit.
    #[error("no device takes this text: {0}")]
    Unfit(#[from] PayloadError),
    /// The program on the device does not know this message, and would never read a later one.
    #[error("the program on the device is too old for the text of an agent")]
    Unable,
    /// [`StoreError::NotRegistered`] when nobody receives messages for this installation.
    #[error(transparent)]
    Store(#[from] StoreError),
}

/// Why the answer of a device is not stored.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NotTaken {
    /// The Host never asked, or it asked again with another text.
    Unknown,
    /// The answer is about something else than the question.
    Mismatch,
    /// Another answer is stored.
    Answered,
}

impl Home {
    /// What an installation was given for an agent, and the check that nothing newer was given.
    pub async fn load(
        store: &dyn RunStore,
        tenant: &TenantId,
        installation: &InstallationId,
        agent: &AgentId,
    ) -> Result<Option<(Self, RowCheck)>, StoreError> {
        let key = key(installation, agent);
        let Some(row) = load(store, tenant, &key).await? else {
            return Ok(None);
        };
        let check = RowCheck {
            area: AREA.into(),
            key,
            revision: row.revision,
        };
        Ok(Some((row.value, check)))
    }

    pub fn installation(&self) -> &InstallationId {
        &self.installation
    }

    pub fn agent(&self) -> &AgentId {
        &self.agent
    }

    pub fn text(&self) -> &str {
        &self.text
    }

    pub fn is_text(&self, text: &HomeText) -> bool {
        self.text == text.whole()
    }

    /// The device puts the text before every run of the agent from now on.
    pub fn is_there(&self) -> bool {
        let answer = self.answer.map(|answer| answer.taken);
        matches!(answer, Some(Taken::Applied | Taken::Idempotent))
    }

    /// When the device said that it does not take the text.
    pub fn refused_at(&self) -> Option<u64> {
        let answer = self.answer?;
        matches!(answer.taken, Taken::Stale | Taken::Conflict).then_some(answer.at)
    }

    /// Since when the device owes an answer.
    pub fn waits_since(&self) -> Option<u64> {
        self.answer.is_none().then_some(self.sent_at)
    }

    /// What every offer of this agent names.
    pub fn revision(&self) -> u64 {
        self.revision
    }

    pub(crate) fn sent_at(&self) -> u64 {
        self.sent_at
    }

    /// The name of the question that the device answers.
    pub(crate) fn request(&self, tenant: &TenantId) -> String {
        uuid_of(&[
            "byok-agent-home-v1",
            tenant.as_str(),
            self.installation.as_str(),
            self.agent.as_str(),
            &self.revision.to_string(),
        ])
    }

    /// What the device reads.
    pub fn message(&self, tenant: &TenantId) -> Result<HomeProjectionPush, HomeError> {
        let projection = projection(&self.text, self.shared_bytes)?;
        Ok(HomeProjectionPush {
            request_id: Uuid::new(self.request(tenant))?,
            agent_ref: HomeAgentRef {
                agent_id: common::AgentId::new(self.agent.as_str())?,
                profile_revision: HomeProfileRevision::new(self.revision.to_string())?,
            },
            host_revision: None,
            projection_hash: ContentHash::new(content_hash(&projection.json().to_text()))?,
            projection,
        })
    }

    /// What the Host learns when a run completed. `offered` is the agent that its offer named, and
    /// `had` is the text that it had, as the device says. When it ran without this text, for example
    /// because the device lost its files, the next [`Runs::give_home`] sends it once more.
    pub fn after_run(
        &self,
        tenant: &TenantId,
        check: &RowCheck,
        offered: &AgentRef,
        had: Option<&HomeProjection>,
        now: u64,
    ) -> Result<Option<RowChange>, HomeError> {
        let own = self.message(tenant)?;
        let had = had.is_some_and(|had| {
            had.profile_revision == own.agent_ref.profile_revision
                && had.projection_hash == own.projection_hash
        });
        let is_of_run =
            offered.profile_revision.as_str() == own.agent_ref.profile_revision.as_str();
        // Nothing is new about a home whose doubt stands or falls as before.
        if had != self.is_doubtful || !is_of_run || !self.is_there() {
            return Ok(None);
        }
        let mut next = self.clone();
        next.is_doubtful = !had;
        if !had {
            next.answer = Some(Answer {
                taken: Taken::Lost,
                at: now,
            });
        }
        Ok(Some(next.row(Some(check.revision))?))
    }

    fn row(&self, expected: Option<u64>) -> Result<RowChange, StoreError> {
        Ok(RowChange {
            area: AREA.into(),
            key: key(&self.installation, &self.agent),
            expected,
            body: serde_json::to_string(self).map_err(backend)?,
            places: vec![Place {
                index: BY_DEVICE.into(),
                group: self.installation.to_string(),
                at: 0,
            }],
            ..RowChange::default()
        })
    }
}

/// Whether a device can take this text. A product asks before it stores what the text is made of.
pub fn fits(text: &HomeText) -> Result<(), PayloadError> {
    projection(&text.whole(), text.shared_bytes()).map(drop)
}

/// A device that does not know `sharedBytes` ignores it, because `persona` is the whole text.
fn projection(text: &str, shared: Option<usize>) -> Result<OpaqueJson<65_536>, PayloadError> {
    // The names stand in the order of canonical JSON, whose text the hash is about.
    let members = [("persona", text), ("schemaVersion", "bot-profile.v1")];
    let members = members.map(|(name, text)| (name.into(), Json::String(text.into())));
    let shared = shared.and_then(|bytes| Number::new(bytes as f64));
    let shared = shared.map(|bytes| ("sharedBytes".into(), Json::Number(bytes)));
    OpaqueJson::new(Json::Object(members.into_iter().chain(shared).collect()))
}

fn key(installation: &InstallationId, agent: &AgentId) -> String {
    uuid_of(&["byok-agent-home-v1", installation.as_str(), agent.as_str()])
}

async fn load(
    store: &dyn RunStore,
    tenant: &TenantId,
    key: &str,
) -> Result<Option<Versioned<Home>>, StoreError> {
    super::read_json(store, tenant, AREA, key).await
}

impl Runs {
    pub(crate) async fn load_home(
        &self,
        tenant: &TenantId,
        key: &str,
    ) -> Result<Option<Versioned<Home>>, StoreError> {
        load(&*self.store, tenant, key).await
    }

    /// Remembers what an installation can do, from each of its hellos.
    pub async fn greet(
        &self,
        tenant: &TenantId,
        installation: &InstallationId,
        capabilities: &[String],
    ) -> Result<(), StoreError> {
        let said = Greeting {
            messages: capabilities
                .iter()
                .any(|name| name == "agent-message-egress"),
            takes_homes: capabilities.iter().any(|name| name == CAPABILITY),
            takes_preparations: capabilities
                .iter()
                .any(|name| name == PREPARATION_CAPABILITY),
        };
        for _ in 0..MAX_CONFLICTS {
            let before = self.greeting(tenant, installation).await?;
            if before.as_ref().is_some_and(|before| before.value == said) {
                return Ok(());
            }
            let row = RowChange {
                area: GREETINGS.into(),
                key: installation.to_string(),
                expected: before.map(|before| before.revision),
                body: serde_json::to_string(&said).map_err(backend)?,
                ..RowChange::default()
            };
            match write_rows(&*self.store, tenant, Vec::new(), vec![row]).await {
                Ok(()) => return Ok(()),
                Err(StoreError::Conflict) => {}
                Err(error) => return Err(error),
            }
        }
        Err(StoreError::Conflict)
    }

    pub(crate) async fn greeting(
        &self,
        tenant: &TenantId,
        installation: &InstallationId,
    ) -> Result<Option<Versioned<Greeting>>, StoreError> {
        super::read_json(&*self.store, tenant, GREETINGS, installation.as_str()).await
    }

    /// Gives an installation the text of an agent. It changes nothing while the device has this text
    /// or owes the answer about it, so the caller may repeat it. A new text costs every thread of the
    /// agent its session, so one that differs only in where its own part begins is not new.
    pub async fn give_home(
        &self,
        tenant: &TenantId,
        installation: &InstallationId,
        agent: &AgentId,
        text: &HomeText,
        now: u64,
    ) -> Result<(Home, RowCheck), HomeError> {
        for _ in 0..MAX_CONFLICTS {
            let before = Home::load(&*self.store, tenant, installation, agent).await?;
            if let Some((home, check)) = &before
                && home.is_text(text)
                && (home.is_there() || home.answer.is_none())
            {
                return Ok((home.clone(), check.clone()));
            }
            // Before its first hello, nobody knows what the device can do.
            let greeting = self.greeting(tenant, installation).await?;
            if greeting.is_some_and(|greeting| !greeting.value.takes_homes) {
                return Err(HomeError::Unable);
            }
            let is_doubtful = before.as_ref().is_some_and(|(home, _)| home.is_doubtful);
            let last = before.as_ref().map_or(0, |(home, _)| home.revision);
            let home = Home {
                installation: installation.clone(),
                agent: agent.clone(),
                revision: now.max(last + 1),
                text: text.whole(),
                shared_bytes: text.shared_bytes(),
                sent_at: now,
                answer: None,
                is_doubtful,
            };
            home.message(tenant)?;
            let row = home.row(before.map(|(_, check)| check.revision))?;
            let version = home.request(tenant);
            match tell(&*self.store, tenant, installation, row, version).await {
                Ok(()) | Err(StoreError::Conflict) => {}
                Err(error) => return Err(error.into()),
            }
        }
        Err(StoreError::Conflict.into())
    }

    /// Removes the texts of a revoked installation, which gets no new ones. After an error, a
    /// repetition continues.
    pub(crate) async fn forget_homes(
        &self,
        tenant: &TenantId,
        installation: &InstallationId,
    ) -> Result<(), StoreError> {
        loop {
            let store = &*self.store;
            let device = installation.as_str();
            let page = store.places(tenant, AREA, BY_DEVICE, device, None, 1);
            let Some((_, key)) = page.await?.pop() else {
                return Ok(());
            };
            let home = self.load_home(tenant, &key).await?;
            let mut home = home.ok_or_else(|| StoreError::Backend("an index has no row".into()))?;
            home.value.text.clear();
            home.value.shared_bytes = None;
            let row = RowChange {
                places: Vec::new(),
                ..home.value.row(Some(home.revision))?
            };
            match write_rows(store, tenant, Vec::new(), vec![row]).await {
                // An answer of the device came in between.
                Ok(()) | Err(StoreError::Conflict) => {}
                Err(error) => return Err(error),
            }
        }
    }

    /// Stores what a device says about its question, and gives the time of its first answer. A
    /// repetition gets the same.
    pub async fn take_home(
        &self,
        tenant: &TenantId,
        installation: &InstallationId,
        said: &HomeProjectionCompletion,
        now: u64,
    ) -> Result<Result<u64, NotTaken>, StoreError> {
        let taken = Taken::from(said.outcome);
        let Ok(agent) = AgentId::new(said.agent_ref.agent_id.as_str()) else {
            return Ok(Err(NotTaken::Unknown));
        };
        let key = key(installation, &agent);
        for _ in 0..MAX_CONFLICTS {
            let row = self.load_home(tenant, &key).await?;
            let Some(row) = row.filter(|row| row.value.request(tenant) == said.request_id.as_str())
            else {
                return Ok(Err(NotTaken::Unknown));
            };
            let mut home = row.value;
            let asked = home.message(tenant).map_err(|error| match error {
                HomeError::Unfit(error) => backend(error),
                HomeError::Store(error) => error,
                error @ HomeError::Unable => backend(error),
            })?;
            if asked.agent_ref != said.agent_ref || asked.projection_hash != said.projection_hash {
                return Ok(Err(NotTaken::Mismatch));
            }
            if let Some(answer) = home.answer {
                let same = answer.taken == taken;
                return Ok(same.then_some(answer.at).ok_or(NotTaken::Answered));
            }
            home.answer = Some(Answer { taken, at: now });
            let mut rows = vec![home.row(Some(row.revision))?];
            let follower = self.follower.home(&*self.store, tenant, &home, now);
            rows.extend(follower.await?);
            match write_rows(&*self.store, tenant, Vec::new(), rows).await {
                Ok(()) => return Ok(Ok(now)),
                Err(StoreError::Conflict) => {}
                Err(error) => return Err(error),
            }
        }
        Err(StoreError::Conflict)
    }
}
