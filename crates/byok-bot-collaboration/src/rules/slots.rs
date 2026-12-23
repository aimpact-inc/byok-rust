//! How many runs work at the same time.
//!
//! Who holds a slot is a row, and a start and an end write it. Two threads that take the last slot
//! at the same time therefore write the same row, and the store refuses the second.

use super::{Full, Refusal};
use crate::{BotId, ThreadId};
use byok_kernel::InstallationId;
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

/// Workers of one Bot that run at the same time. A device takes as many readers of one home.
pub const WORKERS_PER_BOT: usize = 8;
/// The slots of a device that only main threads use, so that a Bot always answers.
pub const SLOTS_FOR_MAIN: usize = 1;

/// The threads that run for one Bot or on one device. Its size is the limit at most.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Slots {
    of: SlotsOf,
    threads: BTreeSet<ThreadId>,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "of", content = "id", rename_all = "snake_case")]
pub enum SlotsOf {
    /// The workers of a Bot. Its main thread is not one of them.
    Bot(BotId),
    Device(InstallationId),
}

impl Slots {
    /// The row that is missing in the store before the first start.
    pub fn new(of: SlotsOf) -> Self {
        Self {
            of,
            threads: BTreeSet::new(),
        }
    }

    pub fn of(&self) -> &SlotsOf {
        &self.of
    }

    pub fn threads(&self) -> &BTreeSet<ThreadId> {
        &self.threads
    }

    pub(super) fn is(&self, of: &SlotsOf) -> Result<(), Refusal> {
        if self.of == *of {
            Ok(())
        } else {
            Err(Refusal::WrongRow)
        }
    }

    pub(super) fn with(&self, thread: &ThreadId) -> Self {
        let mut next = self.clone();
        next.threads.insert(thread.clone());
        next
    }

    pub(super) fn without(&self, thread: &ThreadId) -> Self {
        let mut next = self.clone();
        next.threads.remove(thread);
        next
    }
}

/// Which limit keeps a thread from starting.
pub fn full(main: bool, workers: &Slots, device: &Slots, device_limit: usize) -> Option<Full> {
    if !main && workers.threads.len() >= WORKERS_PER_BOT {
        return Some(Full::Bot);
    }
    let reserved = if main { 0 } else { SLOTS_FOR_MAIN };
    let limit = device_limit.saturating_sub(reserved);
    (device.threads.len() >= limit).then_some(Full::Device)
}
