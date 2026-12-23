use crate::StoreError;
use async_trait::async_trait;

/// What an installation keeps of its membership beside its private keys. It has one writer.
#[async_trait]
pub trait MemberStore: Send + Sync {
    /// `None` when the installation was never approved as a member.
    async fn load(&self) -> Result<Option<String>, StoreError>;

    /// Replaces the record in one durable transaction. After an error the old one counts, but a disk
    /// that failed may still hold the new one.
    async fn save(&self, record: String) -> Result<(), StoreError>;
}
