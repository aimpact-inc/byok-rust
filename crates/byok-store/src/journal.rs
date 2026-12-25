use crate::StoreError;
use async_trait::async_trait;
use byok_kernel::device::Execution;
use byok_kernel::preparation::PreparationRecord;
use byok_kernel::{AttemptId, Digest};

/// One execution, with the content that a device needs to act on it after a restart.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Entry {
    pub execution: Execution,
    /// The offer as it arrived. Once it is stored, the coordinator may forget it.
    pub offer: String,
    /// The report as it is sent, since it was fixed. Every delivery repeats these bytes.
    pub report: Option<String>,
    /// What the agent said to the Host, as it is sent. Every delivery repeats these bytes.
    pub message: Option<String>,
}

/// One persisted `agent.input.preparation` record and its fixed Host completion payload.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PreparationEntry {
    pub record: PreparationRecord,
    /// Exact encoded completion body repeated on retries until the Host settles it.
    pub completion: String,
    /// Optional stored context snapshot (dropped after expiry/cleanup).
    pub context: Option<String>,
}

/// The executions and input preparations of one installation. It has one writer and holds no rules:
/// only `byok_kernel::device` and `byok_kernel::preparation` make states to write.
#[async_trait]
pub trait Journal: Send + Sync {
    /// Every execution, in the order in which they were first stored. One that cannot be read fails the call.
    async fn executions(&self) -> Result<Vec<Execution>, StoreError>;

    async fn load(&self, attempt: &AttemptId) -> Result<Option<Entry>, StoreError>;

    /// Replaces the entry of the attempt in one durable transaction. After an error the old entry
    /// counts, but a disk that failed may still hold the new one. The caller therefore repeats the
    /// same write, and does nothing else for the execution before that succeeds.
    async fn commit(&self, entry: &Entry) -> Result<(), StoreError>;

    /// Forgets executions. One that is gone already is no error.
    async fn remove(&self, attempts: &[AttemptId]) -> Result<(), StoreError>;

    /// What [`Self::keep_session_tools`] has stored for a session of an agent. It outlives the
    /// executions of the session.
    async fn session_tools(&self, session: &str) -> Result<Option<Digest>, StoreError>;

    /// Stores the digest of the tools that this device gives to a session. Nothing
    /// removes it before the pairing ends and the whole journal goes: the device never removes the
    /// home of an agent, so a Host can resume every session until then.
    async fn keep_session_tools(&self, session: &str, tools: &Digest) -> Result<(), StoreError>;

    /// Every preparation record in insertion order.
    async fn preparations(&self) -> Result<Vec<PreparationRecord>, StoreError>;

    async fn load_preparation(
        &self,
        request_id: &str,
    ) -> Result<Option<PreparationEntry>, StoreError>;

    async fn load_preparation_by_reference(
        &self,
        reference: &str,
    ) -> Result<Option<PreparationEntry>, StoreError>;

    async fn commit_preparation(&self, entry: &PreparationEntry) -> Result<(), StoreError>;

    async fn remove_preparations(&self, request_ids: &[String]) -> Result<(), StoreError>;

    /// Atomically commits an execution transition (e.g. claim) and the preparation record it pins.
    async fn commit_with_preparation(
        &self,
        execution: &Entry,
        preparation: &PreparationEntry,
    ) -> Result<(), StoreError>;
}
