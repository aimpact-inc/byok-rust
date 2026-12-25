//! Persistence for kernel decisions.
//!
//! A store loads a state, and later commits the next state together with the messages of the same
//! decision, or nothing. It compares revisions and never looks at a phase. [`offer`] and
//! [`execute`] are the only ways to change an attempt that stands alone, and the functions of
//! [`runs`] the only ways to change a run and its attempts, so every backend gets the same rules.
//! What the Host does elsewhere is kept in [`actions`].
//!
//! An installation keeps its executions in a [`Journal`], and what it exchanges with its coordinator
//! in a [`Mailbox`]. A [`MemberStore`] holds the public part of its membership, and a
//! [`ProfileStore`] what it knows about its agents.
//!
//! Contents that are too large for a row are [`blobs`].

pub mod actions;
#[cfg(any(feature = "sqlite", feature = "postgres"))]
mod adapter;
pub mod blob_rows;
pub mod blobs;
pub mod devices;
#[cfg(feature = "files")]
mod file_blobs;
mod journal;
mod mailbox;
mod members;
#[cfg(feature = "postgres")]
mod postgres;
mod profiles;
pub mod runs;
#[cfg(feature = "sqlite")]
mod sqlite;
#[cfg(feature = "sqlite")]
mod sqlite_journal;
#[cfg(feature = "sqlite")]
mod sqlite_mailbox;
#[cfg(feature = "sqlite")]
mod sqlite_members;
#[cfg(feature = "sqlite")]
mod sqlite_profiles;
#[cfg(feature = "testing")]
pub mod testing;

#[cfg(feature = "files")]
pub use file_blobs::FileBlobs;
pub use journal::{Entry, Journal, PreparationEntry};
pub use mailbox::{Letter, Mailbox, Waiting};
pub use members::MemberStore;
#[cfg(feature = "postgres")]
pub use postgres::PostgresStore;
pub use profiles::ProfileStore;
#[cfg(feature = "sqlite")]
pub use sqlite::SqliteStore;
#[cfg(feature = "sqlite")]
pub use sqlite_journal::SqliteJournal;
#[cfg(feature = "sqlite")]
pub use sqlite_mailbox::SqliteMailbox;
#[cfg(feature = "sqlite")]
pub use sqlite_members::SqliteMemberStore;
#[cfg(feature = "sqlite")]
pub use sqlite_profiles::SqliteProfileStore;

use async_trait::async_trait;
use byok_kernel::attempt::{Attempt, Command, Decision, Message, Refusal};
use byok_kernel::{AgentId, AttemptId, InstallationId, TenantId};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Versioned<T> {
    pub revision: u64,
    pub value: T,
}

/// One decision, ready to be written. Only [`offer`] and [`execute`] build it.
#[derive(Clone, Debug)]
pub struct Change {
    attempt: Attempt,
    /// The revision that the decision was based on. `None` creates the attempt.
    expected: Option<u64>,
    messages: Vec<Message>,
}

impl Change {
    pub fn attempt(&self) -> &Attempt {
        &self.attempt
    }

    pub fn expected(&self) -> Option<u64> {
        self.expected
    }

    pub fn messages(&self) -> &[Message] {
        &self.messages
    }
}

/// What the Host says to an installation.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Mail {
    /// The content of an offer is the request of its run.
    Attempt(Message),
    /// About no attempt. The content is a row of another aggregate, which [`runs::tell`] wrote with
    /// this message and which may have changed since. The owner of the row knows by `version`.
    Row {
        area: String,
        key: String,
        version: String,
    },
}

impl Mail {
    #[cfg(any(feature = "sqlite", feature = "postgres"))]
    fn attempt(&self) -> Option<&AttemptId> {
        match self {
            Self::Attempt(message) => Some(message.attempt()),
            Self::Row { .. } => None,
        }
    }
}

/// A stored message. Sequence numbers of one installation start at 1 and grow by 1. The messages about
/// a run go with its content, see [`runs::forget`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Delivery {
    pub seq: u64,
    pub mail: Mail,
}

#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    #[error("the state changed after it was read")]
    Conflict,
    #[error("the store has format {found}, this build reads only {expected}")]
    Format { found: i64, expected: i64 },
    #[error("the file is not a byok store")]
    Foreign,
    #[error("the tenant has no such installation, or it was revoked")]
    NotRegistered,
    /// Nothing is written. A text of the change has a NUL byte, which Postgres cannot store. JSON
    /// escapes it, so a body of JSON has none.
    #[error("a stored text must not contain a NUL byte")]
    Nul,
    /// The answer to the commit got lost. Repeating the same command tells what became of it.
    #[error("the commit may have happened")]
    Uncertain(#[source] Box<dyn std::error::Error + Send + Sync>),
    #[error(transparent)]
    Backend(Box<dyn std::error::Error + Send + Sync>),
}

fn without_nul<'a>(texts: impl IntoIterator<Item = &'a str>) -> Result<(), StoreError> {
    if texts.into_iter().any(|text| text.contains('\0')) {
        return Err(StoreError::Nul);
    }
    Ok(())
}

#[async_trait]
pub trait AttemptStore: Send + Sync {
    async fn load(
        &self,
        tenant: &TenantId,
        id: &AttemptId,
    ) -> Result<Option<Versioned<Attempt>>, StoreError>;

    /// Writes the state and its messages in one durable transaction. After any error but
    /// [`StoreError::Uncertain`] nothing is written.
    /// Returns [`StoreError::Conflict`] when the stored revision differs from the expected one.
    async fn commit(&self, tenant: &TenantId, change: Change) -> Result<(), StoreError>;

    /// Messages with a sequence number above `after`, in order.
    async fn deliveries(
        &self,
        tenant: &TenantId,
        installation: &InstallationId,
        after: u64,
        limit: u32,
    ) -> Result<Vec<Delivery>, StoreError>;

    /// The highest sequence number that a message of this installation ever had, or 0.
    async fn last_seq(
        &self,
        tenant: &TenantId,
        installation: &InstallationId,
    ) -> Result<u64, StoreError>;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Applied {
    Committed,
    /// The command had already been applied.
    Replayed,
}

#[derive(Debug, thiserror::Error)]
pub enum ExecuteError {
    #[error("the attempt does not exist")]
    NotFound,
    #[error("the attempt id is already used for different work")]
    IdReused,
    #[error("the attempt belongs to a run, which `runs::report` changes with it")]
    OfRun,
    #[error(transparent)]
    Refused(#[from] Refusal),
    #[error(transparent)]
    Store(#[from] StoreError),
}

/// Creates an attempt and its offer. Repeating the same call is a replay.
pub async fn offer(
    store: &dyn AttemptStore,
    tenant: &TenantId,
    id: AttemptId,
    installation: InstallationId,
    agent: AgentId,
) -> Result<Applied, ExecuteError> {
    let (attempt, messages) = Attempt::offer(id, installation, agent);
    let change = Change {
        attempt: attempt.clone(),
        expected: None,
        messages,
    };
    match store.commit(tenant, change).await {
        Ok(()) => Ok(Applied::Committed),
        Err(StoreError::Conflict) => {
            let existing = store
                .load(tenant, attempt.id())
                .await?
                .ok_or(ExecuteError::NotFound)?
                .value;
            if existing.installation() == attempt.installation()
                && existing.agent() == attempt.agent()
            {
                Ok(Applied::Replayed)
            } else {
                Err(ExecuteError::IdReused)
            }
        }
        Err(error) => Err(error.into()),
    }
}

/// Applies one command. A lost race reloads and decides again. Other writers can win at most
/// [`Attempt::MAX_COMMITS`] times, so one more conflict means that the store contradicts itself.
pub async fn execute(
    store: &dyn AttemptStore,
    tenant: &TenantId,
    id: &AttemptId,
    command: Command,
) -> Result<Applied, ExecuteError> {
    for _ in 0..=Attempt::MAX_COMMITS {
        let current = store
            .load(tenant, id)
            .await?
            .ok_or(ExecuteError::NotFound)?;
        if current.value.run().is_some() {
            return Err(ExecuteError::OfRun);
        }
        let Decision::Commit { next, messages } = current.value.decide(command.clone())? else {
            return Ok(Applied::Replayed);
        };
        let change = Change {
            attempt: next,
            expected: Some(current.revision),
            messages,
        };
        match store.commit(tenant, change).await {
            Ok(()) => return Ok(Applied::Committed),
            Err(StoreError::Conflict) => {}
            Err(error) => return Err(error.into()),
        }
    }
    Err(StoreError::Conflict.into())
}
