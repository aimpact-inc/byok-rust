use crate::StoreError;
use async_trait::async_trait;
use std::collections::BTreeSet;

/// An encoded message to the coordinator.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Letter {
    /// The coordinator recognizes a repetition by it.
    pub id: String,
    /// Letters with the same lane stay in order.
    pub lane: String,
    /// May be lost. See [`Mailbox::commit`].
    pub droppable: bool,
    pub body: String,
}

/// A stored letter. A later letter has a higher position, and no position is used twice.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Waiting {
    pub position: u64,
    pub letter: Letter,
}

/// How far an installation has acknowledged the messages of its coordinator, and what it still has
/// to tell it. It has one writer and belongs to one installation at one coordinator, because the
/// sequence numbers of another one start again.
#[async_trait]
pub trait Mailbox: Send + Sync {
    /// The last acknowledged message, or 0.
    async fn cursor(&self) -> Result<u64, StoreError>;

    /// Appends the letters and moves the cursor in one durable transaction, or fails and does
    /// neither. The cursor never moves back. A letter whose id already waits is left out, so the
    /// first bytes stay.
    ///
    /// Afterwards at most `most_droppable` bytes of droppable letters wait. The oldest make room,
    /// and their number is returned.
    async fn commit(
        &self,
        letters: &[Letter],
        cursor: Option<u64>,
        most_droppable: u64,
    ) -> Result<usize, StoreError>;

    /// The first letters in order, without the lanes in `held`. There are at most `count` of them,
    /// with at most `bytes` in their bodies and one separator each. The first one always counts.
    async fn waiting(
        &self,
        held: &BTreeSet<String>,
        count: usize,
        bytes: usize,
    ) -> Result<Vec<Waiting>, StoreError>;

    /// Forgets letters. One that is gone already is no error.
    async fn remove(&self, positions: &[u64]) -> Result<(), StoreError>;
}
