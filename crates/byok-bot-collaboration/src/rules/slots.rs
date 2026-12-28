//! How many runs work at the same time.
//!
//! Who holds a slot is a row, and a start and an end write it. Two threads that take the last slot
//! at the same time therefore write the same row, and the store refuses the second.

use super::{Full, Refusal, Thread};
use crate::{BotId, ThreadId};
use byok_kernel::{InstallationId, RunId};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

/// Workers of one Bot that run at the same time. A device takes as many readers of one home.
pub const WORKERS_PER_BOT: usize = 8;
/// The slots of a device that only main threads use, so that a Bot always answers.
pub const SLOTS_FOR_MAIN: usize = 1;

/// What runs for one Bot or on one device. Its size is the limit at most.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Slots {
    of: SlotsOf,
    holders: BTreeSet<Holder>,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(tag = "by", content = "id", rename_all = "snake_case")]
pub enum Holder {
    /// A worker thread.
    Thread(ThreadId),
    /// A main thread already occupies one of the slots reserved for main threads.
    Main(ThreadId),
    /// A run that a product starts beside the Bots. It takes room of its device like any other.
    Run(RunId),
}

/// What a run of a thread needs before it can start.
#[derive(Clone, Copy, Debug)]
pub struct Room<'a> {
    /// The slots of the Bot and of the device that takes the run.
    pub workers: &'a Slots,
    pub device: &'a Slots,
    pub device_limit: usize,
    /// Another run writes in the home of the Bot. Only the main thread writes there too, so only
    /// that one waits for it.
    pub home_taken: bool,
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
            holders: BTreeSet::new(),
        }
    }

    pub fn of(&self) -> &SlotsOf {
        &self.of
    }

    pub fn holders(&self) -> &BTreeSet<Holder> {
        &self.holders
    }

    /// The row after a run of a product started on the device, or `None` when that has no room.
    pub fn take(&self, run: RunId, limit: usize) -> Option<Self> {
        self.has_room(false, limit).then(|| {
            let mut next = self.clone();
            next.holders.insert(Holder::Run(run));
            next
        })
    }

    /// The row after a run of a product ended.
    pub fn free(&self, run: RunId) -> Self {
        let mut next = self.clone();
        next.holders.remove(&Holder::Run(run));
        next
    }

    fn has_room(&self, main: bool, limit: usize) -> bool {
        if self.holders.len() >= limit {
            return false;
        }
        // Reserve capacity among non-main runs, regardless of which thread arrived first.
        main || self
            .holders
            .iter()
            .filter(|holder| !matches!(holder, Holder::Main(_)))
            .count()
            < limit.saturating_sub(SLOTS_FOR_MAIN)
    }

    pub(super) fn is(&self, of: &SlotsOf) -> Result<(), Refusal> {
        if self.of == *of {
            Ok(())
        } else {
            Err(Refusal::WrongRow)
        }
    }

    pub(super) fn with(&self, thread: &Thread) -> Self {
        let mut next = self.clone();
        next.holders.insert(if thread.is_main() {
            Holder::Main(thread.id().clone())
        } else {
            Holder::Thread(thread.id().clone())
        });
        next
    }

    pub(super) fn without(&self, thread: &ThreadId) -> Self {
        let mut next = self.clone();
        next.holders.retain(|holder| match holder {
            Holder::Main(id) | Holder::Thread(id) => id != thread,
            Holder::Run(_) => true,
        });
        next
    }
}

impl Room<'_> {
    /// What a thread waits for before it can start.
    pub fn full(&self, main: bool) -> Option<Full> {
        if main && self.home_taken {
            Some(Full::Home)
        } else if !main && self.workers.holders.len() >= WORKERS_PER_BOT {
            Some(Full::Bot)
        } else {
            (!self.device.has_room(main, self.device_limit)).then_some(Full::Device)
        }
    }
}
