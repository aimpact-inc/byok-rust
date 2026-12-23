//! What a device puts before every run of an agent: who the agent is, and what always holds for it.
//!
//! The text goes ahead of the runs, in a message of its own, so that no run carries it again and an
//! agent that shortens its conversation still has it. A run is only offered when the device has the
//! text, and it names the revision that it needs.

use super::Runs;
use crate::http::secret::{content_hash, uuid_of};
use byok_kernel::{AgentId, InstallationId, TenantId};
use byok_store::runs::{RowChange, RowCheck, tell, write_rows};
use byok_store::{StoreError, Versioned};
use byok_wire::v9::PayloadError;
use byok_wire::v9::agent::{HomeProjectionPush, OpaqueJson};
use byok_wire::v9::common::{self, ContentHash, HomeAgentRef, HomeProfileRevision, Uuid};
use byok_wire::v9::http::{HomeProjectionCompletion, HomeProjectionOutcome};
use byok_wire::v9::json::Json;
use serde::{Deserialize, Serialize};
use std::fmt;

pub(crate) const AREA: &str = "agent-homes";
const MAX_CONFLICTS: usize = 16;

/// The text of one agent on one installation, as the Host gave it last.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Home {
    installation: InstallationId,
    agent: AgentId,
    /// Grows with every message about this home. Also when the Host lost its rows, because it is
    /// never behind the clock.
    revision: u64,
    text: String,
    sent_at: u64,
    answer: Option<Answer>,
}

/// What the device did with the text.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Answer {
    pub taken: Taken,
    pub at: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Taken {
    Applied,
    /// It had this revision with this text already.
    Idempotent,
    /// It has a newer revision.
    Stale,
    /// It has this revision with another text.
    Conflict,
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
    /// [`StoreError::NotRegistered`] when nobody receives messages for this installation.
    #[error(transparent)]
    Store(#[from] StoreError),
}

/// Why the answer of a device is not stored.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum NotTaken {
    /// The Host never asked, or it asked again with another text.
    Unknown,
    /// The answer is about something else than the question.
    Mismatch,
    /// Another answer is stored.
    Answered,
}

impl Home {
    pub fn installation(&self) -> &InstallationId {
        &self.installation
    }

    pub fn agent(&self) -> &AgentId {
        &self.agent
    }

    pub fn text(&self) -> &str {
        &self.text
    }

    /// The device puts the text before every run of the agent from now on.
    pub fn is_there(&self) -> bool {
        let answer = self.answer.map(|answer| answer.taken);
        matches!(answer, Some(Taken::Applied | Taken::Idempotent))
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

    pub(crate) fn answer(&self) -> Option<Answer> {
        self.answer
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

    pub(crate) fn message(&self, tenant: &TenantId) -> Result<HomeProjectionPush, HomeError> {
        // The names stand in the order of canonical JSON, whose text the hash is about.
        let projection = [
            ("persona", &*self.text),
            ("schemaVersion", "bot-profile.v1"),
        ];
        let projection = projection.map(|(name, text)| (name.into(), Json::String(text.into())));
        let projection = Json::Object(projection.into_iter().collect());
        Ok(HomeProjectionPush {
            request_id: Uuid::new(self.request(tenant))?,
            agent_ref: HomeAgentRef {
                agent_id: common::AgentId::new(self.agent.as_str())?,
                profile_revision: HomeProfileRevision::new(self.revision.to_string())?,
            },
            host_revision: None,
            projection_hash: ContentHash::new(content_hash(&projection.to_text()))?,
            projection: OpaqueJson::new(projection)?,
        })
    }

    fn row(&self, expected: Option<u64>) -> Result<RowChange, StoreError> {
        Ok(RowChange {
            area: AREA.into(),
            key: key(&self.installation, &self.agent),
            expected,
            body: serde_json::to_string(self).map_err(backend)?,
            ..RowChange::default()
        })
    }
}

fn key(installation: &InstallationId, agent: &AgentId) -> String {
    uuid_of(&["byok-agent-home-v1", installation.as_str(), agent.as_str()])
}

fn backend(error: impl std::error::Error + Send + Sync + 'static) -> StoreError {
    StoreError::Backend(error.into())
}

impl Runs {
    /// What an installation was given for an agent, and the check that nothing newer was given.
    pub async fn home(
        &self,
        tenant: &TenantId,
        installation: &InstallationId,
        agent: &AgentId,
    ) -> Result<Option<(Home, RowCheck)>, StoreError> {
        let key = key(installation, agent);
        let Some(row) = self.load_home(tenant, &key).await? else {
            return Ok(None);
        };
        let check = RowCheck {
            area: AREA.into(),
            key,
            revision: row.revision,
        };
        Ok(Some((row.value, check)))
    }

    pub(crate) async fn load_home(
        &self,
        tenant: &TenantId,
        key: &str,
    ) -> Result<Option<Versioned<Home>>, StoreError> {
        let Some(row) = self.store.load_row(tenant, AREA, key).await? else {
            return Ok(None);
        };
        Ok(Some(Versioned {
            revision: row.revision,
            value: serde_json::from_str(&row.value).map_err(backend)?,
        }))
    }

    /// Gives an installation the text of an agent. It changes nothing while the device has this text
    /// or owes the answer about it, so the caller may repeat it.
    pub async fn give_home(
        &self,
        tenant: &TenantId,
        installation: &InstallationId,
        agent: &AgentId,
        text: &str,
        now: u64,
    ) -> Result<(Home, RowCheck), HomeError> {
        for _ in 0..MAX_CONFLICTS {
            let before = self.home(tenant, installation, agent).await?;
            if let Some((home, check)) = &before
                && home.text == text
                && (home.is_there() || home.answer.is_none())
            {
                return Ok((home.clone(), check.clone()));
            }
            let last = before.as_ref().map_or(0, |(home, _)| home.revision);
            let home = Home {
                installation: installation.clone(),
                agent: agent.clone(),
                revision: now.max(last + 1),
                text: text.into(),
                sent_at: now,
                answer: None,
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

    /// Stores what a device says about its question. A repetition gets the same answer.
    pub(crate) async fn take_home(
        &self,
        tenant: &TenantId,
        installation: &InstallationId,
        said: &HomeProjectionCompletion,
        now: u64,
    ) -> Result<Result<Answer, NotTaken>, StoreError> {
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
            })?;
            if asked.agent_ref != said.agent_ref || asked.projection_hash != said.projection_hash {
                return Ok(Err(NotTaken::Mismatch));
            }
            if let Some(answer) = home.answer {
                let same = answer.taken == taken;
                return Ok(same.then_some(answer).ok_or(NotTaken::Answered));
            }
            let answer = Answer { taken, at: now };
            home.answer = Some(answer);
            let mut rows = vec![home.row(Some(row.revision))?];
            let follower = self.follower.home(&*self.store, tenant, &home, now);
            rows.extend(follower.await?);
            match write_rows(&*self.store, tenant, Vec::new(), rows).await {
                Ok(()) => return Ok(Ok(answer)),
                Err(StoreError::Conflict) => {}
                Err(error) => return Err(error),
            }
        }
        Err(StoreError::Conflict)
    }
}
