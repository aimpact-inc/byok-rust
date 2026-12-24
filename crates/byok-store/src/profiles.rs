use crate::StoreError;
use async_trait::async_trait;
use byok_kernel::AgentId;

/// What an installation knows about its agents: the profile that the Host projected, and what each
/// session began with. It has one writer, and holds no rules.
#[async_trait]
pub trait ProfileStore: Send + Sync {
    /// `None` when the Host never projected one.
    async fn profile(&self, agent: &AgentId) -> Result<Option<String>, StoreError>;

    /// Replaces the profile in one durable transaction, and forgets the sessions of the agent: they
    /// began with another one. After an error the old profile counts.
    async fn put_profile(&self, agent: &AgentId, record: String) -> Result<(), StoreError>;

    /// What the session began with. `None` when it is not known.
    async fn session(&self, agent: &AgentId, session: &str) -> Result<Option<String>, StoreError>;

    /// Durable when it returns.
    async fn put_session(
        &self,
        agent: &AgentId,
        session: &str,
        record: String,
    ) -> Result<(), StoreError>;
}
