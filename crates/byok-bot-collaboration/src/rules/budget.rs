//! What the work that follows from one request may use.
//!
//! The first turn of a request is its root. Every turn that work of the root causes is charged
//! to it, so a Bot cannot escape a limit by starting more turns.

use super::messaging::Audience;
use super::work::WorkClass;
use super::{Refusal, Reports};
use crate::{ThreadId, TurnId};
use byok_kernel::RunId;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::num::NonZeroU64;

/// The spending of one root.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Root {
    id: TurnId,
    /// The work came to the main thread, which hears how other threads end their part of it. It has
    /// no part in what the owner says to another thread, or in what a routine does.
    pub(super) of_main: bool,
    #[serde(default)]
    audience: Audience,
    #[serde(default = "WorkClass::required")]
    work_class: WorkClass,
    spent: Spent,
    /// When a device took each run that has not ended. A run counts from then on, not while it
    /// waits for its device.
    running: BTreeMap<RunId, u64>,
    /// The owner's own limits for this root.
    limits: Limits,
    /// Threads that work of the root opened, and messages that it sent to other threads.
    pub(super) opened: usize,
    pub(super) messages: usize,
    /// How often each thread went on by itself.
    pub(super) continued: BTreeMap<ThreadId, usize>,
    pub(super) reports: Option<Reports>,
    /// The last turn that told the main thread about this root.
    pub(super) told_in: Option<TurnId>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Spent {
    pub ms: u64,
    pub tokens: u64,
}

/// An axis without a value has no limit of its own.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Limits {
    pub ms: Option<NonZeroU64>,
    /// Zero is allowed: a product that shares one limit between roots gives a root what is left.
    pub tokens: Option<u64>,
}

impl Limits {
    /// Two hours of work and any number of tokens.
    pub const DEFAULT: Self = Self {
        ms: NonZeroU64::new(2 * 60 * 60 * 1000),
        tokens: None,
    };
}

/// What a run used. The Host reports it only for a run that worked.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Usage {
    /// Absent when the runtime does not measure it. The time since the device took the
    /// run counts then.
    pub ms: Option<u64>,
    pub tokens: u64,
}

impl Root {
    pub(super) fn new_with_context(
        id: TurnId,
        of_main: bool,
        audience: Audience,
        work_class: WorkClass,
    ) -> Self {
        Self {
            id,
            of_main,
            audience,
            work_class,
            spent: Spent::default(),
            running: BTreeMap::new(),
            limits: Limits::default(),
            opened: 0,
            messages: 0,
            continued: BTreeMap::new(),
            reports: None,
            told_in: None,
        }
    }

    pub fn id(&self) -> &TurnId {
        &self.id
    }

    pub fn audience(&self) -> Audience {
        self.audience
    }

    pub fn work_class(&self) -> WorkClass {
        self.work_class
    }

    /// What the main thread has not heard yet. See [`super::Command::Report`].
    pub fn reports(&self) -> Option<&Reports> {
        self.reports.as_ref()
    }

    pub fn told_in(&self) -> Option<&TurnId> {
        self.told_in.as_ref()
    }

    /// Everything used up to `now`, including the time of the runs that still work.
    pub fn spent(&self, now: u64) -> Spent {
        let running = self
            .running
            .values()
            .map(|start| now.saturating_sub(*start));
        Spent {
            ms: running.fold(self.spent.ms, u64::saturating_add),
            tokens: self.spent.tokens,
        }
    }

    /// Whether the root may start no more work. `default` holds where the owner set nothing.
    pub fn exhausted(&self, default: &Limits, now: u64) -> bool {
        let spent = self.spent(now);
        let ms = self.limits.ms.or(default.ms);
        let tokens = self.limits.tokens.or(default.tokens);
        ms.is_some_and(|limit| spent.ms >= limit.get())
            || tokens.is_some_and(|limit| spent.tokens >= limit)
    }

    pub(super) fn is(&self, id: &TurnId) -> Result<(), Refusal> {
        if self.id == *id {
            Ok(())
        } else {
            Err(Refusal::WrongRow)
        }
    }

    pub(super) fn with_limits(&self, limits: Limits) -> Self {
        Self {
            limits,
            ..self.clone()
        }
    }

    pub(super) fn claimed(&self, run: RunId, now: u64) -> Self {
        let mut next = self.clone();
        next.running.insert(run, now);
        next
    }

    pub(super) fn settle(&self, run: &RunId, usage: Option<Usage>, now: u64) -> Self {
        let mut next = self.clone();
        let claimed = next.running.remove(run);
        if let Some(usage) = usage {
            let measured = claimed.map(|at| now.saturating_sub(at));
            let ms = usage.ms.or(measured).unwrap_or(0);
            next.spent.ms = next.spent.ms.saturating_add(ms);
            next.spent.tokens = next.spent.tokens.saturating_add(usage.tokens);
        }
        next
    }
}
