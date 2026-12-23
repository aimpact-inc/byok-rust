//! Actions that the Host carries out elsewhere, such as a message that it sends, each with its
//! receipt.
//!
//! `byok_host::extensions` decides about them, and no store reads a body. One commit writes an
//! action together with the rows of whoever asked for it, so that neither can say something that
//! the other does not know.

use crate::runs::{RowChange, RowCheck, check_texts};
use crate::{StoreError, Versioned, without_nul};
use async_trait::async_trait;
use byok_kernel::TenantId;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ActionChange {
    pub key: String,
    /// The revision that the body was computed from. `None` creates the action.
    pub expected: Option<u64>,
    pub body: String,
    /// When somebody has to look what became of the action. `None` when its end is known.
    pub wake: Option<u64>,
    pub rows: Vec<RowChange>,
    pub checks: Vec<RowCheck>,
}

impl ActionChange {
    /// See [`StoreError::Nul`].
    #[cfg(any(feature = "postgres", feature = "sqlite"))]
    pub(crate) fn check_texts(&self) -> Result<(), StoreError> {
        without_nul([self.key.as_str(), self.body.as_str()])?;
        check_texts(&self.checks, &self.rows)
    }
}

/// An action whose [`ActionChange::wake`] has come.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DueAction {
    pub at: u64,
    pub tenant: TenantId,
    pub key: String,
}

/// Actions are never removed, because one that was forgotten would be carried out again.
#[async_trait]
pub trait ActionStore: Send + Sync {
    async fn load_action(
        &self,
        tenant: &TenantId,
        key: &str,
    ) -> Result<Option<Versioned<String>>, StoreError>;

    /// Writes the action and the rows in one durable transaction. After any error but
    /// [`StoreError::Uncertain`] nothing is written.
    /// Returns [`StoreError::Conflict`] when a stored revision differs from the expected one, or
    /// when the action or a row that it creates exists. A row of [`ActionChange::checks`] keeps
    /// its revision until the end of the transaction.
    async fn commit_action(
        &self,
        tenant: &TenantId,
        change: ActionChange,
    ) -> Result<(), StoreError>;

    /// Actions of all tenants whose time is not after `now`, in order, without those up to `after`.
    async fn due_actions(
        &self,
        now: u64,
        after: Option<&DueAction>,
        limit: u32,
    ) -> Result<Vec<DueAction>, StoreError>;

    /// The smallest [`ActionChange::wake`] over all tenants. It can lie in the past.
    async fn next_action(&self) -> Result<Option<u64>, StoreError>;
}
