//! Work classes, downward-only task-chain inheritance, and Host-side admission predicates.
//!
//! `Lane` orders the queue only; `WorkClass` controls elasticity and deferability. Main-thread
//! delegations (`Deed::Open`, `Deed::Message`, `Deed::Forward` in `deed.rs`) stay on
//! `Lane::Background` while keeping `parent.work_class` (unless explicitly lowered), so required
//! child work is never suspended as background fluff. Summary reports (`Source::Reports` in
//! `report.rs`) retain `root.work_class`.

use super::{Bot, Limits, Refusal, Root, Source, Thread, Turn};
use serde::{Deserialize, Serialize};

/// Importance-ordered elasticity class orthogonal to [`super::Lane`].
#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum WorkClass {
    /// Deferrable or droppable background work (for example optional pre-indexing).
    Backlog,
    /// Routine maintenance (opt-in Dream or scheduled housekeeping).
    Maintenance,
    /// Independent verification or cross-checking.
    Verification,
    /// Direct owner requests and their mandatory subtasks.
    #[default]
    Required,
}

impl WorkClass {
    pub(super) const fn required() -> Self {
        Self::Required
    }

    pub(super) const fn maintenance() -> Self {
        Self::Maintenance
    }
}

/// Downward-only inheritance: a child may lower its class from `parent`, never raise it.
pub fn inherit_work_class(parent: WorkClass, requested: Option<WorkClass>) -> WorkClass {
    requested.map_or(parent, |requested| parent.min(requested))
}

/// Event/routine class resolution: defaults to [`WorkClass::Maintenance`], never `Required`.
pub fn event_work_class(requested: Option<WorkClass>) -> WorkClass {
    requested.unwrap_or(WorkClass::Maintenance)
}

/// Class derived from a [`Source`] for legacy serialized turns that lack an explicit field.
pub(super) const fn default_for_source(source: &Source) -> WorkClass {
    match source {
        Source::Dream { .. } | Source::Event { .. } => WorkClass::Maintenance,
        Source::Owner { .. }
        | Source::Bot { .. }
        | Source::Forward { .. }
        | Source::Reports { .. }
        | Source::Answer { .. }
        | Source::Action { .. } => WorkClass::Required,
    }
}

/// Facts owned by `byok-bot-collaboration` / the product for `Authorization × Necessity × RootBudget`.
///
/// `Capacity` and `CostConstraint` are enforced separately at call time by `byok-device`.
#[derive(Clone, Copy, Debug)]
pub struct AdmissionInput<'a> {
    pub bot: &'a Bot,
    pub thread: &'a Thread,
    pub turn: &'a Turn,
    pub root: &'a Root,
    pub limits: &'a Limits,
    pub now: u64,
    /// Explicit user switch for nightly consolidation; surplus quota never flips this on.
    pub dream_enabled: bool,
    /// Whether product policy allows this turn to run on the intended pool/scope.
    pub product_authorized: bool,
    /// Whether the turn is still pending/runnable (not cancelled, superseded, or expired).
    pub turn_active: bool,
    /// Optional lower bound from elastic scheduling policy (`None` admits all classes).
    pub min_class: Option<WorkClass>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AuthDenial {
    BotSuspended,
    BotArchived,
    DreamDisabled,
    ProductDenied,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NecessityDenial {
    ThreadClosed,
    TurnNotActive,
    BelowMinClass,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "kind", content = "detail", rename_all = "snake_case")]
pub enum AdmissionDenial {
    Authorization(AuthDenial),
    Necessity(NecessityDenial),
    RootBudgetExhausted,
}

/// Independent outcome of the three collaboration-owned admission predicates.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct CollaborationAdmission {
    pub authorized: bool,
    pub necessary: bool,
    pub within_budget: bool,
    pub work_class: WorkClass,
    pub denial: Option<AdmissionDenial>,
}

impl CollaborationAdmission {
    pub fn is_admitted(&self) -> bool {
        self.authorized && self.necessary && self.within_budget
    }
}

/// Evaluates `Authorization × Necessity × RootBudget` without collapsing the three axes.
pub fn check_admission(input: AdmissionInput<'_>) -> CollaborationAdmission {
    let auth_denial = match input.bot.takes_work() {
        Err(Refusal::BotSuspended) => Some(AuthDenial::BotSuspended),
        Err(Refusal::BotArchived) => Some(AuthDenial::BotArchived),
        Err(_) => Some(AuthDenial::ProductDenied),
        Ok(()) if input.turn.is_dream() && !input.dream_enabled => Some(AuthDenial::DreamDisabled),
        Ok(()) if !input.product_authorized => Some(AuthDenial::ProductDenied),
        Ok(()) => None,
    };
    let necessity_denial = if !input.thread.is_open() {
        Some(NecessityDenial::ThreadClosed)
    } else if !input.turn_active {
        Some(NecessityDenial::TurnNotActive)
    } else if input
        .min_class
        .is_some_and(|min| input.turn.work_class < min)
    {
        Some(NecessityDenial::BelowMinClass)
    } else {
        None
    };
    let within_budget = !input.root.exhausted(input.limits, input.now);

    let denial = auth_denial
        .map(AdmissionDenial::Authorization)
        .or_else(|| necessity_denial.map(AdmissionDenial::Necessity))
        .or_else(|| (!within_budget).then_some(AdmissionDenial::RootBudgetExhausted));

    CollaborationAdmission {
        authorized: auth_denial.is_none(),
        necessary: necessity_denial.is_none(),
        within_budget,
        work_class: input.turn.work_class,
        denial,
    }
}
