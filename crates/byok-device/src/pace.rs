//! Device-side zero-extra-fee pre-call gating and weekly/monthly `PaceDrain` routing (`ADR-0023`).
//!
//! No vendor names, model names, or plan conversion formulas live in this module. Every cycle
//! duration, cycle limit, pace threshold, safety margin, cooldown duration, and hysteresis band
//! comes from [`PaceConfig`]. Local config cannot self-assert `OverageBilling::ConfirmedDisabled`;
//! overage billing status must come from authoritative provider evidence on
//! [`AccountCapacitySnapshot`]. Missing configuration or unknown/stale quota always fails closed.

use byok_platform::directory::{Directory, FileVersion, ReplaceError};
use byok_runtime::{AccountUsage, AccountUsageWindow, RateLimitWindow, RateLimits};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io::{self, ErrorKind, Read};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

const STATE_FILE_VERSION: u32 = 2;

/// Orthogonal elasticity class mirroring `WorkClass` in `byok-bot-collaboration`.
///
/// Ordered from most deferrable (`Backlog`) to most critical (`Required`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PaceClass {
    Backlog,
    Maintenance,
    Verification,
    Required,
}

/// Identifies one runtime/account slot managed by a device.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AccountKey {
    pub runtime: String,
    pub account_id: String,
}

impl AccountKey {
    pub fn new(runtime: impl Into<String>, account_id: impl Into<String>) -> Self {
        Self {
            runtime: runtime.into(),
            account_id: account_id.into(),
        }
    }
}

/// Whether a provider may bill requests past the included cycle quota.
///
/// `ConfirmedDisabled` may only come from authoritative provider evidence, never from local config.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OverageBilling {
    /// Confirmed disabled via authoritative provider settings.
    ConfirmedDisabled,
    /// Requests past quota may incur pay-as-you-go charges.
    Enabled,
    /// Unknown or unverified; treated as potentially billable (fail-closed).
    #[default]
    Unknown,
}

/// Exact integer cycle quota knowledge observed for one account (`ADR-0023` §4.3).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum QuotaKnowledge {
    Known {
        /// Remaining quota in the plan's smallest integer billing unit (same unit as reservations
        /// and safety margin).
        cycle_remaining: u64,
        cycle_reset_at: u64,
        observed_at: u64,
        max_age_ms: u64,
    },
    #[default]
    Unknown,
}

/// Instantaneous short-window valve state (RPM/TPM/5h burst). Never overrides the cycle axis.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ShortWindowState {
    #[default]
    Clear,
    Throttled {
        until: u64,
    },
}

/// Coarse stickiness bucket protecting prompt cache locality (`I12`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PaceBucket {
    Surplus,
    Normal,
    Tight,
    Blocked,
}

/// Why one account or candidate set could not pass the pre-call gate.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CostGateReason {
    Unavailable,
    Exhausted,
    Throttled,
    OverageUnknown,
    OverageEnabledWithoutHardCap,
    OverageBudgetExceeded,
    QuotaUnknown,
    QuotaStale,
    BelowMargin,
    NoEligibleZeroFeeAccount,
}

/// Per-account non-secret pace configuration in integer billing units (`ADR-0023` §4.6).
///
/// Denies unknown fields so local configuration cannot smuggle an authoritative `overageBilling`
/// claim such as `confirmed_disabled`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct AccountPaceConfig {
    pub cycle_duration_ms: u64,
    /// Total included quota for one cycle in integer billing units (must be > 0).
    pub cycle_limit: u64,
    pub quota_max_age_ms: u64,
    pub cooldown_ms: u64,
    /// Planning/sorting cost estimate in integer billing units; never proves a hard charge cap.
    pub estimated_request_cost: u64,
}

/// Policy knobs for one [`PaceClass`].
#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ClassPacePolicy {
    pub min_pace_ratio: f64,
    pub safety_margin: u64,
    #[serde(default)]
    pub allow_overage: bool,
    #[serde(default)]
    pub overage_covers_unknown_billing: bool,
    /// Most this class may spend on overage-capable accounts per quota cycle, across accounts.
    /// Each charge counts until the cycle it was spent in resets.
    #[serde(default)]
    pub authorized_overage_budget: Option<u64>,
}

/// Bucket boundaries and hysteresis dead-band for [`PaceDrain`] stickiness.
#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BucketThresholds {
    pub surplus_pace: f64,
    pub normal_pace: f64,
    pub hysteresis: f64,
    pub min_time_left_ratio: f64,
}

impl Default for BucketThresholds {
    fn default() -> Self {
        default_buckets()
    }
}

/// Non-secret device configuration driving [`PaceRouter`].
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PaceConfig {
    #[serde(default)]
    pub accounts: BTreeMap<String, BTreeMap<String, AccountPaceConfig>>,
    #[serde(default)]
    pub classes: BTreeMap<PaceClass, ClassPacePolicy>,
    #[serde(default)]
    pub buckets: BucketThresholds,
}

fn default_buckets() -> BucketThresholds {
    BucketThresholds {
        surplus_pace: 1.2,
        normal_pace: 0.8,
        hysteresis: 0.05,
        min_time_left_ratio: 0.01,
    }
}

#[derive(Debug, thiserror::Error)]
pub enum PaceConfigError {
    #[error("invalid pace config: {0}")]
    Invalid(&'static str),
    #[error(transparent)]
    Io(#[from] io::Error),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
}

impl PaceConfig {
    pub fn account(&self, key: &AccountKey) -> Option<&AccountPaceConfig> {
        self.accounts
            .get(&key.runtime)
            .and_then(|runtime| runtime.get(&key.account_id))
    }

    pub fn set_account(&mut self, key: AccountKey, config: AccountPaceConfig) {
        self.accounts
            .entry(key.runtime)
            .or_default()
            .insert(key.account_id, config);
    }

    pub fn validate(&self) -> Result<(), PaceConfigError> {
        let b = self.buckets;
        if !b.surplus_pace.is_finite()
            || !b.normal_pace.is_finite()
            || !b.hysteresis.is_finite()
            || !b.min_time_left_ratio.is_finite()
            || b.hysteresis < 0.0
            || b.normal_pace < 0.0
            || b.surplus_pace < b.normal_pace
            || b.min_time_left_ratio <= 0.0
            || b.min_time_left_ratio > 1.0
        {
            return Err(PaceConfigError::Invalid("bucket thresholds out of range"));
        }
        for accounts in self.accounts.values() {
            for cfg in accounts.values() {
                if cfg.cycle_duration_ms == 0 || cfg.cycle_limit == 0 {
                    return Err(PaceConfigError::Invalid("account pace config invalid"));
                }
            }
        }
        for policy in self.classes.values() {
            if !policy.min_pace_ratio.is_finite() || policy.min_pace_ratio < 0.0 {
                return Err(PaceConfigError::Invalid("class pace policy invalid"));
            }
        }
        Ok(())
    }

    pub fn load(path: &Path) -> Result<Self, PaceConfigError> {
        let raw = match fs::read_to_string(path) {
            Ok(raw) => raw,
            Err(error) if error.kind() == ErrorKind::NotFound => return Ok(Self::default()),
            Err(error) => return Err(error.into()),
        };
        let config: Self = serde_json::from_str(&raw)?;
        config.validate()?;
        Ok(config)
    }

    pub fn save(&self, path: &Path) -> Result<(), PaceConfigError> {
        self.validate()?;
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        let body = serde_json::to_string_pretty(self)?;
        fs::write(path, body)?;
        Ok(())
    }
}

/// Read-only capacity snapshot fed into [`PaceRouter`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AccountCapacitySnapshot {
    pub account: AccountKey,
    #[serde(default)]
    pub overage_billing: OverageBilling,
    #[serde(default)]
    pub quota: QuotaKnowledge,
    #[serde(default)]
    pub short_window: ShortWindowState,
    #[serde(default)]
    pub exhausted_until: Option<u64>,
    #[serde(default)]
    pub unavailable: bool,
}

impl AccountCapacitySnapshot {
    pub fn unknown(account: AccountKey) -> Self {
        Self {
            account,
            overage_billing: OverageBilling::Unknown,
            quota: QuotaKnowledge::Unknown,
            short_window: ShortWindowState::Clear,
            exhausted_until: None,
            unavailable: false,
        }
    }

    /// Projects a runtime [`AccountUsage`] probe using only declarative [`AccountPaceConfig`].
    ///
    /// Missing config, missing window duration match, or unparseable timestamps fall back to
    /// `Unknown` (fail-closed). `AccountUsage` carries no authoritative overage-billing proof, so
    /// `overage_billing` stays [`OverageBilling::Unknown`].
    pub fn from_usage(
        account: AccountKey,
        usage: &AccountUsage,
        config: Option<&AccountPaceConfig>,
        observed_at: u64,
    ) -> Self {
        let Some(cfg) = config else {
            return Self::unknown(account);
        };
        match usage {
            AccountUsage::Available {
                rate_limited,
                windows,
                ..
            } => {
                let quota = windows
                    .iter()
                    .find(|window| window.duration_ms == Some(cfg.cycle_duration_ms))
                    .and_then(|window| {
                        window_to_quota(window, cfg.cycle_limit, cfg.quota_max_age_ms, observed_at)
                    })
                    .unwrap_or(QuotaKnowledge::Unknown);
                let short_window = short_window_state(*rate_limited, windows, cfg, observed_at);
                Self {
                    account,
                    overage_billing: OverageBilling::Unknown,
                    quota,
                    short_window,
                    exhausted_until: None,
                    unavailable: false,
                }
            }
            AccountUsage::ReauthRequired { .. } | AccountUsage::Unavailable { .. } => Self {
                account,
                overage_billing: OverageBilling::Unknown,
                quota: QuotaKnowledge::Unknown,
                short_window: ShortWindowState::Clear,
                exhausted_until: None,
                unavailable: true,
            },
            AccountUsage::Unsupported { .. } => Self {
                account,
                overage_billing: OverageBilling::Unknown,
                quota: QuotaKnowledge::Unknown,
                short_window: ShortWindowState::Clear,
                exhausted_until: None,
                unavailable: false,
            },
        }
    }

    /// Projects non-secret response rate-limit headers (`pi-runtime#42`) into short-window state
    /// only (`ADR-0023` §4.5, §6.2).
    ///
    /// RPM/TPM/burst headers never prove cycle quota or overage billing, so `quota` always remains
    /// [`QuotaKnowledge::Unknown`] and `overage_billing` remains [`OverageBilling::Unknown`].
    pub fn from_rate_limits(
        account: AccountKey,
        limits: &RateLimits,
        config: Option<&AccountPaceConfig>,
        observed_at: u64,
    ) -> Self {
        let Some(cfg) = config else {
            return Self::unknown(account);
        };
        let short_window = rate_limits_short_window(limits, cfg, observed_at);
        Self {
            account,
            overage_billing: OverageBilling::Unknown,
            quota: QuotaKnowledge::Unknown,
            short_window,
            exhausted_until: None,
            unavailable: false,
        }
    }
}

fn rate_window_reset_ms(window: &RateLimitWindow, observed_at: u64) -> Option<u64> {
    if let Some(reset_at) = window.reset_at.as_deref()
        && let Some(parsed) = parse_rfc3339_ms(reset_at)
    {
        return Some(parsed);
    }
    let seconds = window.reset_after_seconds?;
    if !seconds.is_finite() || seconds < 0.0 {
        return None;
    }
    let delta_ms = (seconds * 1000.0).ceil();
    if !delta_ms.is_finite() || delta_ms > u64::MAX as f64 {
        return None;
    }
    Some(observed_at.saturating_add(delta_ms as u64))
}

fn rate_limits_short_window(
    limits: &RateLimits,
    cfg: &AccountPaceConfig,
    observed_at: u64,
) -> ShortWindowState {
    if let Some(seconds) = limits.retry_after_seconds
        && seconds.is_finite()
        && seconds > 0.0
    {
        let delta_ms = (seconds * 1000.0).ceil();
        let until = if delta_ms.is_finite() && delta_ms <= u64::MAX as f64 {
            observed_at.saturating_add(delta_ms as u64)
        } else {
            observed_at.saturating_add(cfg.cooldown_ms)
        };
        return ShortWindowState::Throttled { until };
    }
    let depleted_until = [
        &limits.requests,
        &limits.tokens,
        &limits.input_tokens,
        &limits.output_tokens,
        &limits.general,
    ]
    .into_iter()
    .filter_map(Option::as_ref)
    .filter(|window| window.remaining == Some(0))
    .map(|window| {
        rate_window_reset_ms(window, observed_at)
            .unwrap_or_else(|| observed_at.saturating_add(cfg.cooldown_ms))
    })
    .max();
    match depleted_until {
        Some(until) => ShortWindowState::Throttled { until },
        None => ShortWindowState::Clear,
    }
}

fn window_to_quota(
    window: &AccountUsageWindow,
    cycle_limit: u64,
    max_age_ms: u64,
    observed_at: u64,
) -> Option<QuotaKnowledge> {
    if cycle_limit == 0
        || !window.used_ratio.is_finite()
        || !(0.0..=1.0).contains(&window.used_ratio)
    {
        return None;
    }
    let cycle_reset_at = parse_rfc3339_ms(window.resets_at.as_deref()?)?;
    let remaining = ((1.0 - window.used_ratio).clamp(0.0, 1.0) * cycle_limit as f64).floor();
    let cycle_remaining = if !remaining.is_finite() || remaining <= 0.0 {
        0
    } else if remaining >= cycle_limit as f64 {
        cycle_limit
    } else {
        remaining as u64
    };
    Some(QuotaKnowledge::Known {
        cycle_remaining,
        cycle_reset_at,
        observed_at,
        max_age_ms,
    })
}

fn short_window_state(
    rate_limited: bool,
    windows: &[AccountUsageWindow],
    cfg: &AccountPaceConfig,
    observed_at: u64,
) -> ShortWindowState {
    if rate_limited {
        return ShortWindowState::Throttled {
            until: observed_at.saturating_add(cfg.cooldown_ms),
        };
    }
    let throttled_until = windows
        .iter()
        .filter(|window| {
            window
                .duration_ms
                .is_some_and(|duration| duration < cfg.cycle_duration_ms)
                && window.used_ratio.is_finite()
                && window.used_ratio >= 1.0
        })
        .filter_map(|window| window.resets_at.as_deref().and_then(parse_rfc3339_ms))
        .max();
    match throttled_until {
        Some(until) => ShortWindowState::Throttled { until },
        None => ShortWindowState::Clear,
    }
}

/// Authoritative proof that the provider caps the call's maximum charge and atomically accounts
/// for every concurrent consumer sharing the quota pool (`ADR-0023` §4.3).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HardCapProof {
    pub maximum_charge: u64,
    pub shared_pool_atomic: bool,
}

/// Request passed to [`PaceRouter::try_acquire`].
#[derive(Clone, Debug)]
pub struct RouteRequest {
    pub class: PaceClass,
    pub allowed_accounts: Vec<AccountKey>,
    pub previous_account: Option<AccountKey>,
    pub retarget: bool,
    pub allow_overage: Option<bool>,
    /// Sorting/planning estimate in integer billing units; never substitutes for [`Self::hard_cap`].
    pub estimated_cost: Option<u64>,
    /// Provider-enforced charge upper bound required for `Enabled` + `!allow_overage`.
    pub hard_cap: Option<HardCapProof>,
}

/// Inputs evaluated by [`gate_account`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct GateInput {
    pub reserved: u64,
    pub estimated_cost: u64,
    pub safety_margin: u64,
    pub allow_overage: bool,
    pub overage_covers_unknown_billing: bool,
    pub authorized_overage_budget: Option<u64>,
    pub overage_committed: u64,
    pub hard_cap: Option<HardCapProof>,
    pub now: u64,
}

/// Decision returned when every allowed account fails pre-call admission.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SelectionRefusal {
    pub reason: CostGateReason,
    pub rejected: BTreeMap<AccountKey, CostGateReason>,
}

/// Held in-flight quota reservation.
///
/// Call [`Self::abort_unsent`] when the request was definitively never sent, [`Self::settle`]
/// once with the actual charge after response, or [`Self::retain_unknown`] when the outcome is
/// unknown. Implicit drop has no caller timestamp. The next snapshot delivery for the account
/// (or reopening the router) establishes a boundary, and only a snapshot sampled strictly
/// after that boundary can reconcile the hold. Use `retain_unknown` for immediate anchoring.
#[derive(Debug)]
pub struct Reservation {
    state: Arc<Mutex<RouterState>>,
    id: u64,
    account: AccountKey,
    bucket: PaceBucket,
    reserved_cost: u64,
    reserved_at: u64,
    stuck_to_previous: bool,
    finalized: bool,
}

impl Reservation {
    pub fn account(&self) -> &AccountKey {
        &self.account
    }

    pub fn bucket(&self) -> PaceBucket {
        self.bucket
    }

    pub fn reserved_cost(&self) -> u64 {
        self.reserved_cost
    }

    pub fn kept_previous(&self) -> bool {
        self.stuck_to_previous
    }

    /// Releases the full reserved amount when the request was definitively never sent.
    ///
    /// If persisting the release fails on a durable router, keeps the hold as `RetainedUnknown` so
    /// memory never under-counts disk.
    pub fn abort_unsent(mut self) {
        self.finalized = true;
        let mut state = lock(&self.state);
        let (removed, empty) = match state.holds.get_mut(&self.account) {
            Some(entries) => (entries.remove(&self.id), entries.is_empty()),
            None => (None, false),
        };
        if empty {
            state.holds.remove(&self.account);
        }
        let current_obs = snapshot_observed_at(state.snapshots.get(&self.account));
        if let Some(mut entry) = removed
            && state.persist().is_err()
        {
            let prev_last = state
                .meta
                .get(&self.account)
                .map_or(0, |meta| meta.last_event_at);
            let anchor = self
                .reserved_at
                .max(current_obs.unwrap_or(0))
                .max(prev_last);
            entry.state = HoldState::RetainedUnknown {
                unknown_since: anchor,
            };
            state
                .meta
                .entry(self.account.clone())
                .or_default()
                .last_event_at = prev_last.max(anchor);
            state
                .holds
                .entry(self.account.clone())
                .or_default()
                .insert(self.id, entry);
        }
        let at = current_obs.map_or(self.reserved_at, |obs| obs.max(self.reserved_at));
        recompute_bucket(&mut state, &self.account, at);
    }

    /// Settles once with `actual_charge` anchored to `settled_at`.
    ///
    /// Cleared only when a later authoritative [`PaceRouter::update_snapshot`] arrives with
    /// `observed_at` strictly greater than the settlement anchor, preventing double deduction and
    /// blocking late pre-settlement samples.
    pub fn settle(mut self, actual_charge: u64, settled_at: u64) {
        self.finalized = true;
        let mut state = lock(&self.state);
        let current_obs = snapshot_observed_at(state.snapshots.get(&self.account));
        let anchor = settled_at
            .max(self.reserved_at)
            .max(current_obs.unwrap_or(0));
        let prev_last = state
            .meta
            .get(&self.account)
            .map_or(0, |meta| meta.last_event_at);
        state
            .meta
            .entry(self.account.clone())
            .or_default()
            .last_event_at = prev_last.max(anchor);
        if let Some(entries) = state.holds.get_mut(&self.account)
            && let Some(entry) = entries.get_mut(&self.id)
        {
            entry.amount = actual_charge;
            entry.state = HoldState::Settled { settled_at: anchor };
        }
        if state.persist().is_err()
            && actual_charge < self.reserved_cost
            && let Some(entries) = state.holds.get_mut(&self.account)
            && let Some(entry) = entries.get_mut(&self.id)
        {
            entry.amount = self.reserved_cost;
            entry.state = HoldState::RetainedUnknown {
                unknown_since: anchor,
            };
        }
        recompute_bucket(&mut state, &self.account, anchor);
    }

    /// Retains the full reserved amount when the provider outcome could not be confirmed.
    pub fn retain_unknown(mut self, unknown_at: u64) {
        self.finalized = true;
        let mut state = lock(&self.state);
        let current_obs = snapshot_observed_at(state.snapshots.get(&self.account));
        let anchor = unknown_at
            .max(self.reserved_at)
            .max(current_obs.unwrap_or(0));
        let prev_last = state
            .meta
            .get(&self.account)
            .map_or(0, |meta| meta.last_event_at);
        state
            .meta
            .entry(self.account.clone())
            .or_default()
            .last_event_at = prev_last.max(anchor);
        if let Some(entries) = state.holds.get_mut(&self.account)
            && let Some(entry) = entries.get_mut(&self.id)
        {
            entry.state = HoldState::RetainedUnknown {
                unknown_since: anchor,
            };
        }
        let _ = state.persist();
        recompute_bucket(&mut state, &self.account, anchor);
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        if self.finalized {
            return;
        }
        let mut state = lock(&self.state);
        if let Some(entry) = state
            .holds
            .get_mut(&self.account)
            .and_then(|entries| entries.get_mut(&self.id))
            && let HoldState::Active { dropped, .. } = &mut entry.state
        {
            *dropped = true;
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct AccountMeta {
    #[serde(default)]
    last_quota_observed_at: Option<u64>,
    #[serde(default)]
    stop_loss_at: Option<u64>,
    #[serde(default)]
    throttle_at: Option<u64>,
    #[serde(default)]
    last_event_at: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum HoldState {
    Active {
        reserved_at: u64,
        // Until we have a timestamp, keep the durable hold Active. A restart then
        // applies the same recovery boundary as for a process that exited mid-call.
        #[serde(skip)]
        dropped: bool,
    },
    Settled {
        settled_at: u64,
    },
    RetainedUnknown {
        unknown_since: u64,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct HoldEntry {
    amount: u64,
    class: PaceClass,
    /// Set when the hold draws on the class overage budget: when the account's cycle resets.
    overage_cycle_reset_at: Option<u64>,
    state: HoldState,
}

/// Overage charges already reconciled out of the holds, by the cycle reset that forgives them.
type SpentOverage = BTreeMap<(PaceClass, u64), u64>;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct StoredAccountMeta {
    account: AccountKey,
    #[serde(flatten)]
    meta: AccountMeta,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct StoredHold {
    id: u64,
    account: AccountKey,
    entry: HoldEntry,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct StoredSpentOverage {
    class: PaceClass,
    cycle_reset_at: u64,
    amount: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct StoredPaceState {
    version: u32,
    next_id: u64,
    #[serde(default)]
    snapshots: Vec<AccountCapacitySnapshot>,
    #[serde(default)]
    meta: Vec<StoredAccountMeta>,
    #[serde(default)]
    holds: Vec<StoredHold>,
    spent_overage: Vec<StoredSpentOverage>,
}

#[derive(Debug)]
struct StateStore {
    directory: Directory,
    file_name: PathBuf,
    version: Option<FileVersion>,
}

impl StateStore {
    fn open(path: &Path) -> Result<(Option<StoredPaceState>, Self), PaceConfigError> {
        let file_name = path
            .file_name()
            .filter(|name| !name.is_empty())
            .ok_or(PaceConfigError::Invalid("invalid pace state path"))?;
        let parent = match path.parent() {
            Some(parent) if !parent.as_os_str().is_empty() => parent.to_path_buf(),
            _ => std::env::current_dir()?,
        };
        let parent = if parent.is_absolute() {
            parent
        } else {
            std::env::current_dir()?.join(parent)
        };
        fs::create_dir_all(&parent)?;
        let directory = Directory::follow(&parent)?;
        let file_name = PathBuf::from(file_name);
        let mut file = match directory.open_file(&file_name) {
            Ok(file) => file,
            Err(error) if error.kind() == ErrorKind::NotFound => {
                return Ok((
                    None,
                    Self {
                        directory,
                        file_name,
                        version: None,
                    },
                ));
            }
            Err(error) => return Err(error.into()),
        };
        let version = FileVersion::of(&file)?;
        let mut raw = String::new();
        file.read_to_string(&mut raw)?;
        let parsed: StoredPaceState = serde_json::from_str(&raw)?;
        validate_stored_state(&parsed)?;
        Ok((
            Some(parsed),
            Self {
                directory,
                file_name,
                version: Some(version),
            },
        ))
    }

    fn save(&mut self, stored: &StoredPaceState) -> Result<(), PaceConfigError> {
        let mut bytes = serde_json::to_vec_pretty(stored)?;
        bytes.push(b'\n');
        self.directory
            .replace_file(&self.file_name, &bytes, self.version)
            .map_err(|error| match error {
                ReplaceError::Changed => {
                    PaceConfigError::Io(io::Error::other("pace state file changed concurrently"))
                }
                ReplaceError::Io(error) => PaceConfigError::Io(error),
            })?;
        let updated = self.directory.open_file(&self.file_name)?;
        self.version = Some(FileVersion::of(&updated)?);
        Ok(())
    }
}

fn validate_stored_state(parsed: &StoredPaceState) -> Result<(), PaceConfigError> {
    if parsed.version != STATE_FILE_VERSION || parsed.next_id == 0 {
        return Err(PaceConfigError::Invalid("invalid pace state file"));
    }
    let mut snapshot_keys = BTreeSet::new();
    for snapshot in &parsed.snapshots {
        if !snapshot_keys.insert(&snapshot.account) {
            return Err(PaceConfigError::Invalid("invalid pace state file"));
        }
    }
    let mut meta_keys = BTreeSet::new();
    for item in &parsed.meta {
        if !meta_keys.insert(&item.account) {
            return Err(PaceConfigError::Invalid("invalid pace state file"));
        }
    }
    let mut hold_ids = BTreeSet::new();
    for hold in &parsed.holds {
        if hold.id >= parsed.next_id || !hold_ids.insert(hold.id) {
            return Err(PaceConfigError::Invalid("invalid pace state file"));
        }
    }
    let mut spent_keys = BTreeSet::new();
    for spent in &parsed.spent_overage {
        if !spent_keys.insert((spent.class, spent.cycle_reset_at)) {
            return Err(PaceConfigError::Invalid("invalid pace state file"));
        }
    }
    Ok(())
}

#[derive(Debug)]
struct RouterState {
    config: PaceConfig,
    snapshots: BTreeMap<AccountKey, AccountCapacitySnapshot>,
    meta: BTreeMap<AccountKey, AccountMeta>,
    buckets: BTreeMap<AccountKey, PaceBucket>,
    holds: BTreeMap<AccountKey, BTreeMap<u64, HoldEntry>>,
    spent_overage: SpentOverage,
    next_id: u64,
    store: Option<StateStore>,
}

impl RouterState {
    fn to_stored(&self) -> StoredPaceState {
        let snapshots = self.snapshots.values().cloned().collect();
        let meta = self
            .meta
            .iter()
            .map(|(account, &meta)| StoredAccountMeta {
                account: account.clone(),
                meta,
            })
            .collect();
        let holds = self
            .holds
            .iter()
            .flat_map(|(account, entries)| {
                entries.iter().map(|(&id, &entry)| StoredHold {
                    id,
                    account: account.clone(),
                    entry,
                })
            })
            .collect();
        let spent_overage = self
            .spent_overage
            .iter()
            .map(|(&(class, cycle_reset_at), &amount)| StoredSpentOverage {
                class,
                cycle_reset_at,
                amount,
            })
            .collect();
        StoredPaceState {
            version: STATE_FILE_VERSION,
            next_id: self.next_id,
            snapshots,
            meta,
            holds,
            spent_overage,
        }
    }

    fn persist(&mut self) -> Result<(), PaceConfigError> {
        if self.store.is_none() {
            return Ok(());
        }
        let stored = self.to_stored();
        if let Some(store) = self.store.as_mut() {
            store.save(&stored)?;
        }
        Ok(())
    }
}

/// Thread-safe zero-extra-fee pre-call gate and `PaceDrain` selector with integer reservations.
#[derive(Clone, Debug)]
pub struct PaceRouter {
    state: Arc<Mutex<RouterState>>,
}

impl PaceRouter {
    pub fn new(config: PaceConfig) -> Result<Self, PaceConfigError> {
        config.validate()?;
        Ok(Self {
            state: Arc::new(Mutex::new(RouterState {
                config,
                snapshots: BTreeMap::new(),
                meta: BTreeMap::new(),
                buckets: BTreeMap::new(),
                holds: BTreeMap::new(),
                spent_overage: SpentOverage::new(),
                next_id: 1,
                store: None,
            })),
        })
    }

    /// Opens a durable [`PaceRouter`] backed by `state_path`, converting any persisted in-flight
    /// `Active` holds into `RetainedUnknown` so unconfirmed charges never become available after
    /// restart.
    pub fn open(
        config: PaceConfig,
        state_path: impl AsRef<Path>,
        now: u64,
    ) -> Result<Self, PaceConfigError> {
        config.validate()?;
        let (stored, store) = StateStore::open(state_path.as_ref())?;
        let mut snapshots = BTreeMap::new();
        let mut meta = BTreeMap::new();
        let mut holds: BTreeMap<AccountKey, BTreeMap<u64, HoldEntry>> = BTreeMap::new();
        let mut spent_overage = SpentOverage::new();
        let mut next_id = 1;
        let mut recovered_active = false;
        let has_stored = stored.is_some();

        if let Some(stored) = stored {
            next_id = stored.next_id;
            for spent in stored.spent_overage {
                spent_overage.insert((spent.class, spent.cycle_reset_at), spent.amount);
            }
            for snapshot in stored.snapshots {
                snapshots.insert(snapshot.account.clone(), snapshot);
            }
            for item in stored.meta {
                meta.insert(item.account, item.meta);
            }
            for hold in stored.holds {
                let mut entry = hold.entry;
                if let HoldState::Active { reserved_at, .. } = entry.state {
                    let current_obs = snapshot_observed_at(snapshots.get(&hold.account));
                    let account_meta = meta.entry(hold.account.clone()).or_default();
                    let unknown_since = now
                        .max(reserved_at)
                        .max(current_obs.unwrap_or(0))
                        .max(account_meta.last_event_at);
                    account_meta.last_event_at = account_meta.last_event_at.max(unknown_since);
                    entry.state = HoldState::RetainedUnknown { unknown_since };
                    recovered_active = true;
                }
                holds
                    .entry(hold.account)
                    .or_default()
                    .insert(hold.id, entry);
            }
        }

        let mut router_state = RouterState {
            config,
            snapshots,
            meta,
            buckets: BTreeMap::new(),
            holds,
            spent_overage,
            next_id,
            store: Some(store),
        };
        let accounts: BTreeSet<AccountKey> = router_state
            .snapshots
            .keys()
            .chain(router_state.holds.keys())
            .cloned()
            .collect();
        for account in accounts {
            recompute_bucket(&mut router_state, &account, now);
        }
        if has_stored && recovered_active {
            router_state.persist()?;
        }
        Ok(Self {
            state: Arc::new(Mutex::new(router_state)),
        })
    }

    /// Replaces the authoritative capacity snapshot for `snapshot.account` only when it satisfies
    /// monotonic observation, post-stop-loss, and post-exhaustion causal barriers, and reconciles
    /// settled or unknown-dropped holds whose anchor timestamp is strictly older than `observed_at`.
    ///
    /// Reconciled holds stop reducing the account's quota, which the newer snapshot already
    /// reflects. Those that drew on an overage budget stay charged to it until their cycle resets.
    pub fn update_snapshot(&self, mut snapshot: AccountCapacitySnapshot, now: u64) {
        let mut state = lock(&self.state);
        let account = snapshot.account.clone();
        let prev_snapshot = state.snapshots.get(&account).cloned();
        let prev_meta = state.meta.get(&account).copied().unwrap_or_default();
        let mut next_meta = prev_meta;
        next_meta.last_event_at = next_meta.last_event_at.max(now);
        if let QuotaKnowledge::Known { observed_at, .. } = snapshot.quota {
            next_meta.last_event_at = next_meta.last_event_at.max(observed_at);
        }

        // A probe in flight at Drop may finish after it. Its delivery time is the
        // first safe boundary in the caller's clock, never the probe's start time.
        if let Some(entries) = state.holds.get_mut(&account) {
            for entry in entries.values_mut() {
                if matches!(entry.state, HoldState::Active { dropped: true, .. }) {
                    entry.state = HoldState::RetainedUnknown {
                        unknown_since: next_meta.last_event_at,
                    };
                }
            }
        }

        match snapshot.quota {
            QuotaKnowledge::Unknown => {
                let merged_exhausted = max_opt(
                    prev_snapshot.as_ref().and_then(|s| s.exhausted_until),
                    snapshot.exhausted_until,
                );
                let prev_short = prev_snapshot
                    .as_ref()
                    .map_or(ShortWindowState::Clear, |s| s.short_window);
                snapshot.exhausted_until = merged_exhausted;
                snapshot.short_window = merge_short_window(
                    prev_short,
                    snapshot.short_window,
                    None,
                    prev_meta.throttle_at,
                );
                state.meta.insert(account.clone(), next_meta);
                state.snapshots.insert(account.clone(), snapshot);
            }
            QuotaKnowledge::Known {
                mut cycle_remaining,
                cycle_reset_at,
                observed_at,
                max_age_ms,
            } => {
                let merged_exhausted = max_opt(
                    prev_snapshot.as_ref().and_then(|s| s.exhausted_until),
                    snapshot.exhausted_until,
                );
                let prev_short = prev_snapshot
                    .as_ref()
                    .map_or(ShortWindowState::Clear, |s| s.short_window);
                let merged_short = merge_short_window(
                    prev_short,
                    snapshot.short_window,
                    Some(observed_at),
                    prev_meta.throttle_at,
                );
                if matches!(snapshot.short_window, ShortWindowState::Throttled { .. }) {
                    next_meta.throttle_at = max_opt(next_meta.throttle_at, Some(observed_at));
                }

                let not_out_of_order = next_meta
                    .last_quota_observed_at
                    .is_none_or(|prev| observed_at >= prev);
                let past_stop_loss = next_meta.stop_loss_at.is_none_or(|stop| observed_at > stop);
                let past_exhaustion = merged_exhausted.is_none_or(|until| observed_at >= until);

                if !(not_out_of_order && past_stop_loss && past_exhaustion) {
                    let mut kept = prev_snapshot
                        .unwrap_or_else(|| AccountCapacitySnapshot::unknown(account.clone()));
                    kept.unavailable = kept.unavailable || snapshot.unavailable;
                    kept.exhausted_until = merged_exhausted;
                    kept.short_window = merged_short;
                    state.meta.insert(account.clone(), next_meta);
                    state.snapshots.insert(account.clone(), kept);
                } else {
                    if next_meta.last_quota_observed_at == Some(observed_at)
                        && let Some(QuotaKnowledge::Known {
                            cycle_remaining: prev_rem,
                            cycle_reset_at: prev_reset,
                            ..
                        }) = prev_snapshot.as_ref().map(|s| s.quota)
                        && prev_reset == cycle_reset_at
                    {
                        cycle_remaining = cycle_remaining.min(prev_rem);
                    }
                    next_meta.last_quota_observed_at = Some(observed_at);
                    let exhausted_until = merged_exhausted.filter(|&until| observed_at < until);
                    let cycle = state
                        .config
                        .account(&account)
                        .map(|cfg| cfg.cycle_duration_ms);
                    let RouterState {
                        holds,
                        spent_overage,
                        ..
                    } = &mut *state;
                    if let Some(entries) = holds.get_mut(&account) {
                        entries.retain(|_, entry| {
                            let ended_at = match entry.state {
                                HoldState::Active { .. } => return true,
                                HoldState::Settled { settled_at } => settled_at,
                                HoldState::RetainedUnknown { unknown_since } => unknown_since,
                            };
                            if observed_at <= ended_at {
                                return true;
                            }
                            if let Some(reset_at) = entry.overage_cycle_reset_at {
                                let reset_at =
                                    reset_after(ended_at, reset_at, cycle_reset_at, cycle);
                                let spent =
                                    spent_overage.entry((entry.class, reset_at)).or_default();
                                *spent = spent.saturating_add(entry.amount);
                            }
                            false
                        });
                        if entries.is_empty() {
                            holds.remove(&account);
                        }
                    }
                    spent_overage.retain(|&(_, reset_at), _| now < reset_at);
                    snapshot.quota = QuotaKnowledge::Known {
                        cycle_remaining,
                        cycle_reset_at,
                        observed_at,
                        max_age_ms,
                    };
                    snapshot.exhausted_until = exhausted_until;
                    snapshot.short_window = merged_short;
                    state.meta.insert(account.clone(), next_meta);
                    state.snapshots.insert(account.clone(), snapshot);
                }
            }
        }
        recompute_bucket(&mut state, &account, now);
        let _ = state.persist();
    }

    /// Post-response stop-loss signal: immediately invalidates quota and halts further admissions
    /// for `account` until a strictly newer snapshot after `observed_at` (and after `reset_at` if
    /// provided) arrives.
    pub fn observe_overage_signal(
        &self,
        account: &AccountKey,
        reset_at: Option<u64>,
        observed_at: u64,
    ) {
        let mut state = lock(&self.state);
        let account_meta = state.meta.entry(account.clone()).or_default();
        account_meta.stop_loss_at = max_opt(account_meta.stop_loss_at, Some(observed_at));
        account_meta.last_event_at = account_meta.last_event_at.max(observed_at);
        let snapshot = state
            .snapshots
            .entry(account.clone())
            .or_insert_with(|| AccountCapacitySnapshot::unknown(account.clone()));
        snapshot.quota = QuotaKnowledge::Unknown;
        if let Some(until) = reset_at {
            snapshot.exhausted_until = max_opt(snapshot.exhausted_until, Some(until));
        }
        state.buckets.insert(account.clone(), PaceBucket::Blocked);
        let _ = state.persist();
    }

    pub fn observe_throttle(&self, account: &AccountKey, until: u64, observed_at: u64) {
        let mut state = lock(&self.state);
        let prev_throttle_at = state.meta.get(account).and_then(|meta| meta.throttle_at);
        let snapshot = state
            .snapshots
            .entry(account.clone())
            .or_insert_with(|| AccountCapacitySnapshot::unknown(account.clone()));
        snapshot.short_window = merge_short_window(
            snapshot.short_window,
            ShortWindowState::Throttled { until },
            Some(observed_at),
            prev_throttle_at,
        );
        let account_meta = state.meta.entry(account.clone()).or_default();
        account_meta.last_event_at = account_meta.last_event_at.max(observed_at);
        account_meta.throttle_at = max_opt(account_meta.throttle_at, Some(observed_at));
        state.buckets.insert(account.clone(), PaceBucket::Blocked);
        let _ = state.persist();
    }

    /// Updates only `short_window` from non-secret response rate-limit headers (`ADR-0023` §4.5,
    /// §6.2), preserving prior authoritative `quota`, `overage_billing`, `exhausted_until`,
    /// `unavailable`, and held reservations.
    pub fn observe_rate_limits(&self, account: &AccountKey, limits: &RateLimits, observed_at: u64) {
        let mut state = lock(&self.state);
        let incoming = AccountCapacitySnapshot::from_rate_limits(
            account.clone(),
            limits,
            state.config.account(account),
            observed_at,
        );
        let is_throttled = matches!(incoming.short_window, ShortWindowState::Throttled { .. });
        let prev_throttle_at = state.meta.get(account).and_then(|meta| meta.throttle_at);
        if let Some(existing) = state.snapshots.get_mut(account) {
            existing.short_window = merge_short_window(
                existing.short_window,
                incoming.short_window,
                Some(observed_at),
                prev_throttle_at,
            );
        } else {
            state.snapshots.insert(account.clone(), incoming);
        }
        let account_meta = state.meta.entry(account.clone()).or_default();
        account_meta.last_event_at = account_meta.last_event_at.max(observed_at);
        if is_throttled {
            account_meta.throttle_at = max_opt(account_meta.throttle_at, Some(observed_at));
        }
        recompute_bucket(&mut state, account, observed_at);
        let _ = state.persist();
    }

    pub fn bucket_of(&self, account: &AccountKey) -> Option<PaceBucket> {
        lock(&self.state).buckets.get(account).copied()
    }

    pub fn reserved_for(&self, account: &AccountKey) -> u64 {
        let state = lock(&self.state);
        reserved_sum(&state.holds, account)
    }

    /// Atomically evaluates all five device checks, reserves integer billing units in flight, and
    /// selects an account honoring `I12` bucketed stickiness.
    pub fn try_acquire(
        &self,
        request: &RouteRequest,
        now: u64,
    ) -> Result<Reservation, SelectionRefusal> {
        let mut state = lock(&self.state);
        let Some(policy) = state.config.classes.get(&request.class).copied() else {
            let rejected = request
                .allowed_accounts
                .iter()
                .map(|key| (key.clone(), CostGateReason::NoEligibleZeroFeeAccount))
                .collect();
            return Err(SelectionRefusal {
                reason: CostGateReason::NoEligibleZeroFeeAccount,
                rejected,
            });
        };
        let allow_overage = request.allow_overage.unwrap_or(policy.allow_overage);
        let overage_committed = overage_committed_sum(&state, request.class, now);
        let mut rejected = BTreeMap::new();
        let mut eligible = Vec::new();

        for account in &request.allowed_accounts {
            let snapshot = state
                .snapshots
                .get(account)
                .cloned()
                .unwrap_or_else(|| AccountCapacitySnapshot::unknown(account.clone()));
            let account_cfg = state.config.account(account);
            let reserved = reserved_sum(&state.holds, account);
            let Some(estimated_cost) = request
                .estimated_cost
                .or_else(|| account_cfg.map(|cfg| cfg.estimated_request_cost))
            else {
                rejected.insert(account.clone(), CostGateReason::QuotaUnknown);
                continue;
            };
            let charge = match gate_account(
                &snapshot,
                GateInput {
                    reserved,
                    estimated_cost,
                    safety_margin: policy.safety_margin,
                    allow_overage,
                    overage_covers_unknown_billing: policy.overage_covers_unknown_billing,
                    authorized_overage_budget: policy.authorized_overage_budget,
                    overage_committed,
                    hard_cap: request.hard_cap,
                    now,
                },
            ) {
                Ok(charge) => charge,
                Err(reason) => {
                    rejected.insert(account.clone(), reason);
                    continue;
                }
            };
            let previous_bucket = state.buckets.get(account).copied();
            let cycle_duration = account_cfg.map(|cfg| cfg.cycle_duration_ms);
            let cycle_limit = account_cfg.map(|cfg| cfg.cycle_limit);
            let Some((bucket, pace_ratio, reset_at)) = evaluate_pace(
                &snapshot,
                reserved,
                cycle_duration,
                cycle_limit,
                now,
                &state.config.buckets,
                previous_bucket,
            ) else {
                rejected.insert(account.clone(), CostGateReason::QuotaStale);
                continue;
            };
            if request.class != PaceClass::Required {
                if bucket == PaceBucket::Tight || bucket == PaceBucket::Blocked {
                    rejected.insert(account.clone(), CostGateReason::BelowMargin);
                    continue;
                }
                if policy.min_pace_ratio > 0.0 {
                    let Some(ratio) = pace_ratio else {
                        rejected.insert(account.clone(), CostGateReason::QuotaUnknown);
                        continue;
                    };
                    if ratio < policy.min_pace_ratio {
                        rejected.insert(account.clone(), CostGateReason::BelowMargin);
                        continue;
                    }
                }
            }
            let overage_cycle_reset_at = (allow_overage
                && snapshot.overage_billing != OverageBilling::ConfirmedDisabled)
                .then(|| reset_at.unwrap_or(u64::MAX));
            eligible.push((
                account.clone(),
                bucket,
                pace_ratio,
                reset_at,
                charge,
                overage_cycle_reset_at,
            ));
        }

        if eligible.is_empty() {
            let reason = if allow_overage {
                rejected
                    .values()
                    .copied()
                    .next()
                    .unwrap_or(CostGateReason::Unavailable)
            } else {
                CostGateReason::NoEligibleZeroFeeAccount
            };
            return Err(SelectionRefusal { reason, rejected });
        }

        let chosen_index = if !request.retarget
            && let Some(prev) = &request.previous_account
            && let Some(index) = eligible.iter().position(|(key, ..)| key == prev)
        {
            (index, true)
        } else {
            eligible.sort_by(|a, b| {
                a.1.cmp(&b.1)
                    .then_with(|| match (b.2, a.2) {
                        (Some(br), Some(ar)) => br.total_cmp(&ar),
                        (Some(_), None) => std::cmp::Ordering::Less,
                        (None, Some(_)) => std::cmp::Ordering::Greater,
                        (None, None) => std::cmp::Ordering::Equal,
                    })
                    .then_with(|| match (a.3, b.3) {
                        (Some(ar), Some(br)) => ar.cmp(&br),
                        (Some(_), None) => std::cmp::Ordering::Less,
                        (None, Some(_)) => std::cmp::Ordering::Greater,
                        (None, None) => std::cmp::Ordering::Equal,
                    })
                    .then_with(|| a.0.cmp(&b.0))
            });
            (0, false)
        };

        let (account, bucket, _, _, reserved_cost, overage_cycle_reset_at) =
            eligible[chosen_index.0].clone();
        let prev_bucket = state.buckets.insert(account.clone(), bucket);
        let prev_next_id = state.next_id;
        let prev_meta = state.meta.get(&account).copied();
        let id = state.next_id;
        state.next_id += 1;
        state.meta.entry(account.clone()).or_default().last_event_at =
            prev_meta.map_or(now, |meta| meta.last_event_at.max(now));
        state.holds.entry(account.clone()).or_default().insert(
            id,
            HoldEntry {
                amount: reserved_cost,
                class: request.class,
                overage_cycle_reset_at,
                state: HoldState::Active {
                    reserved_at: now,
                    dropped: false,
                },
            },
        );
        if state.persist().is_err() {
            if let Some(entries) = state.holds.get_mut(&account) {
                entries.remove(&id);
                if entries.is_empty() {
                    state.holds.remove(&account);
                }
            }
            state.next_id = prev_next_id;
            match prev_meta {
                Some(meta) => {
                    state.meta.insert(account.clone(), meta);
                }
                None => {
                    state.meta.remove(&account);
                }
            }
            match prev_bucket {
                Some(bucket) => {
                    state.buckets.insert(account.clone(), bucket);
                }
                None => {
                    state.buckets.remove(&account);
                }
            }
            rejected.insert(account, CostGateReason::Unavailable);
            return Err(SelectionRefusal {
                reason: CostGateReason::Unavailable,
                rejected,
            });
        }

        Ok(Reservation {
            state: Arc::clone(&self.state),
            id,
            account,
            bucket,
            reserved_cost,
            reserved_at: now,
            stuck_to_previous: chosen_index.1,
            finalized: false,
        })
    }
}

/// Pure 4-row pre-call gate implementing `ADR-0023` §4.3.
///
/// Returns the exact integer billing units that must be reserved on admission.
pub fn gate_account(
    snapshot: &AccountCapacitySnapshot,
    input: GateInput,
) -> Result<u64, CostGateReason> {
    // Row 1: capacity preconditions apply to every billing mode and authorization setting.
    if snapshot.unavailable {
        return Err(CostGateReason::Unavailable);
    }
    if snapshot
        .exhausted_until
        .is_some_and(|until| input.now < until)
    {
        return Err(CostGateReason::Exhausted);
    }
    if matches!(
        snapshot.short_window,
        ShortWindowState::Throttled { until } if input.now < until
    ) {
        return Err(CostGateReason::Throttled);
    }
    let QuotaKnowledge::Known {
        cycle_remaining,
        cycle_reset_at,
        observed_at,
        max_age_ms,
    } = snapshot.quota
    else {
        return Err(CostGateReason::QuotaUnknown);
    };
    if input.now < observed_at
        || cycle_reset_at <= input.now
        || input.now - observed_at > max_age_ms
    {
        return Err(CostGateReason::QuotaStale);
    }
    let effective = cycle_remaining
        .checked_sub(input.reserved)
        .ok_or(CostGateReason::BelowMargin)?;

    match (snapshot.overage_billing, input.allow_overage) {
        // Row 2: authoritative confirmation that overage billing is disabled.
        (OverageBilling::ConfirmedDisabled, _) => {
            check_margin(effective, input.estimated_cost, input.safety_margin)?;
            Ok(input.estimated_cost)
        }
        // Row 3 (no extra fee): requires an atomic provider-enforced hard cap proof.
        (OverageBilling::Enabled, false) => {
            let Some(cap) = input.hard_cap else {
                return Err(CostGateReason::OverageEnabledWithoutHardCap);
            };
            if !cap.shared_pool_atomic {
                return Err(CostGateReason::OverageEnabledWithoutHardCap);
            }
            check_margin(effective, cap.maximum_charge, input.safety_margin)?;
            Ok(cap.maximum_charge)
        }
        // Row 3 (overage authorized): requires valid capacity plus executable budget room.
        (OverageBilling::Enabled, true) => {
            let charge = input
                .hard_cap
                .map_or(input.estimated_cost, |cap| cap.maximum_charge);
            check_margin(effective, charge, input.safety_margin)?;
            check_overage_budget(
                input.authorized_overage_budget,
                input.overage_committed,
                charge,
            )?;
            Ok(charge)
        }
        // Row 4 (no extra fee): unknown billing fails closed.
        (OverageBilling::Unknown, false) => Err(CostGateReason::OverageUnknown),
        // Row 4 (overage authorized): must explicitly cover unknown billing and stay in budget.
        (OverageBilling::Unknown, true) => {
            if !input.overage_covers_unknown_billing {
                return Err(CostGateReason::OverageUnknown);
            }
            let charge = input
                .hard_cap
                .map_or(input.estimated_cost, |cap| cap.maximum_charge);
            check_margin(effective, charge, input.safety_margin)?;
            check_overage_budget(
                input.authorized_overage_budget,
                input.overage_committed,
                charge,
            )?;
            Ok(charge)
        }
    }
}

fn check_margin(effective: u64, charge: u64, safety_margin: u64) -> Result<(), CostGateReason> {
    let needed = charge
        .checked_add(safety_margin)
        .ok_or(CostGateReason::BelowMargin)?;
    if effective < needed {
        return Err(CostGateReason::BelowMargin);
    }
    Ok(())
}

fn check_overage_budget(
    authorized_budget: Option<u64>,
    committed: u64,
    charge: u64,
) -> Result<(), CostGateReason> {
    let Some(budget) = authorized_budget else {
        return Err(CostGateReason::OverageBudgetExceeded);
    };
    let next = committed
        .checked_add(charge)
        .ok_or(CostGateReason::OverageBudgetExceeded)?;
    if next > budget {
        return Err(CostGateReason::OverageBudgetExceeded);
    }
    Ok(())
}

fn max_opt(a: Option<u64>, b: Option<u64>) -> Option<u64> {
    match (a, b) {
        (Some(a), Some(b)) => Some(a.max(b)),
        (Some(a), None) => Some(a),
        (None, Some(b)) => Some(b),
        (None, None) => None,
    }
}

fn merge_short_window(
    existing: ShortWindowState,
    incoming: ShortWindowState,
    observed_at: Option<u64>,
    throttle_at: Option<u64>,
) -> ShortWindowState {
    let can_replace = |prev_until| {
        observed_at.is_some_and(|obs| obs >= prev_until && throttle_at.is_none_or(|at| obs > at))
    };
    match (existing, incoming) {
        (ShortWindowState::Clear, incoming) => incoming,
        (ShortWindowState::Throttled { until: prev_until }, ShortWindowState::Clear) => {
            if can_replace(prev_until) {
                ShortWindowState::Clear
            } else {
                ShortWindowState::Throttled { until: prev_until }
            }
        }
        (
            ShortWindowState::Throttled { until: prev_until },
            ShortWindowState::Throttled { until: next_until },
        ) => {
            if can_replace(prev_until) {
                ShortWindowState::Throttled { until: next_until }
            } else {
                ShortWindowState::Throttled {
                    until: prev_until.max(next_until),
                }
            }
        }
    }
}

fn snapshot_observed_at(snapshot: Option<&AccountCapacitySnapshot>) -> Option<u64> {
    match snapshot?.quota {
        QuotaKnowledge::Known { observed_at, .. } => Some(observed_at),
        QuotaKnowledge::Unknown => None,
    }
}

fn recompute_bucket(state: &mut RouterState, account: &AccountKey, now: u64) {
    let Some(snapshot) = state.snapshots.get(account) else {
        return;
    };
    let reserved = reserved_sum(&state.holds, account);
    let account_cfg = state.config.account(account);
    let cycle_duration = account_cfg.map(|cfg| cfg.cycle_duration_ms);
    let cycle_limit = account_cfg.map(|cfg| cfg.cycle_limit);
    let previous = state.buckets.get(account).copied();
    let next_bucket = compute_bucket(
        snapshot,
        reserved,
        cycle_duration,
        cycle_limit,
        now,
        &state.config.buckets,
        previous,
    )
    .map_or(PaceBucket::Blocked, |(bucket, _)| bucket);
    state.buckets.insert(account.clone(), next_bucket);
}

fn evaluate_pace(
    snapshot: &AccountCapacitySnapshot,
    reserved: u64,
    cycle_duration_ms: Option<u64>,
    cycle_limit: Option<u64>,
    now: u64,
    thresholds: &BucketThresholds,
    previous: Option<PaceBucket>,
) -> Option<(PaceBucket, Option<f64>, Option<u64>)> {
    let (bucket, pace_ratio) = compute_bucket(
        snapshot,
        reserved,
        cycle_duration_ms,
        cycle_limit,
        now,
        thresholds,
        previous,
    )?;
    let reset_at = match snapshot.quota {
        QuotaKnowledge::Known { cycle_reset_at, .. } => Some(cycle_reset_at),
        QuotaKnowledge::Unknown => None,
    };
    Some((bucket, pace_ratio, reset_at))
}

fn compute_bucket(
    snapshot: &AccountCapacitySnapshot,
    reserved: u64,
    cycle_duration_ms: Option<u64>,
    cycle_limit: Option<u64>,
    now: u64,
    thresholds: &BucketThresholds,
    previous: Option<PaceBucket>,
) -> Option<(PaceBucket, Option<f64>)> {
    if snapshot.unavailable
        || snapshot.exhausted_until.is_some_and(|until| now < until)
        || matches!(
            snapshot.short_window,
            ShortWindowState::Throttled { until } if now < until
        )
    {
        return Some((PaceBucket::Blocked, None));
    }
    match snapshot.quota {
        QuotaKnowledge::Unknown => Some((PaceBucket::Blocked, None)),
        QuotaKnowledge::Known {
            cycle_remaining,
            cycle_reset_at,
            observed_at,
            max_age_ms,
        } => {
            if now < observed_at || cycle_reset_at <= now || now - observed_at > max_age_ms {
                return Some((PaceBucket::Blocked, None));
            }
            let duration = cycle_duration_ms.filter(|&d| d > 0)?;
            let limit = cycle_limit.filter(|&l| l > 0)?;
            let remaining_after_reserved = cycle_remaining.saturating_sub(reserved);
            let remaining_fraction =
                (remaining_after_reserved as f64 / limit as f64).clamp(0.0, 1.0);
            let time_left_ratio = ((cycle_reset_at - now) as f64 / duration as f64)
                .clamp(thresholds.min_time_left_ratio, 1.0);
            let pace_ratio = remaining_fraction / time_left_ratio;
            let bucket = bucket_with_hysteresis(pace_ratio, thresholds, previous);
            Some((bucket, Some(pace_ratio)))
        }
    }
}

fn bucket_with_hysteresis(
    pace_ratio: f64,
    t: &BucketThresholds,
    previous: Option<PaceBucket>,
) -> PaceBucket {
    let h = t.hysteresis;
    match previous {
        Some(PaceBucket::Surplus) => {
            if pace_ratio >= t.surplus_pace - h {
                PaceBucket::Surplus
            } else if pace_ratio >= t.normal_pace - h {
                PaceBucket::Normal
            } else {
                PaceBucket::Tight
            }
        }
        Some(PaceBucket::Normal) => {
            if pace_ratio >= t.surplus_pace + h {
                PaceBucket::Surplus
            } else if pace_ratio >= t.normal_pace - h {
                PaceBucket::Normal
            } else {
                PaceBucket::Tight
            }
        }
        Some(PaceBucket::Tight) => {
            if pace_ratio >= t.surplus_pace + h {
                PaceBucket::Surplus
            } else if pace_ratio >= t.normal_pace + h {
                PaceBucket::Normal
            } else {
                PaceBucket::Tight
            }
        }
        Some(PaceBucket::Blocked) | None => {
            if pace_ratio >= t.surplus_pace {
                PaceBucket::Surplus
            } else if pace_ratio >= t.normal_pace {
                PaceBucket::Normal
            } else {
                PaceBucket::Tight
            }
        }
    }
}

fn reserved_sum(
    holds: &BTreeMap<AccountKey, BTreeMap<u64, HoldEntry>>,
    account: &AccountKey,
) -> u64 {
    holds.get(account).map_or(0, |entries| {
        entries
            .values()
            .fold(0u64, |acc, entry| acc.saturating_add(entry.amount))
    })
}

/// When the cycle ends that a call was billed to. Usually it ended before the reset that was known
/// when it began. One that outlived it belongs to a later cycle, which may be over too by the time
/// that the account is seen again: the resets between the two known ones are spread evenly.
fn reset_after(ended_at: u64, first_reset: u64, last_reset: u64, cycle: Option<u64>) -> u64 {
    if ended_at < first_reset {
        return first_reset;
    }
    let span = last_reset.saturating_sub(first_reset);
    let cycles = cycle.map_or(1, |cycle| {
        (span.saturating_add(cycle / 2) / cycle.max(1)).max(1)
    });
    let step = (span / cycles).max(1);
    let passed = (ended_at - first_reset) / step + 1;
    if passed >= cycles {
        last_reset
    } else {
        first_reset + step * passed
    }
}

fn overage_committed_sum(state: &RouterState, class: PaceClass, now: u64) -> u64 {
    let held = state
        .holds
        .values()
        .flat_map(BTreeMap::values)
        .filter(|entry| entry.class == class && entry.overage_cycle_reset_at.is_some())
        .map(|entry| entry.amount);
    let spent = state
        .spent_overage
        .iter()
        .filter(|&(&(spent_class, reset_at), _)| spent_class == class && now < reset_at)
        .map(|(_, &amount)| amount);
    held.chain(spent).fold(0, u64::saturating_add)
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Parses an RFC 3339 timestamp with `Z` or `±HH:MM` offset into Unix epoch milliseconds.
fn parse_rfc3339_ms(raw: &str) -> Option<u64> {
    let bytes = raw.as_bytes();
    if bytes.len() < 20
        || bytes[4] != b'-'
        || bytes[7] != b'-'
        || (bytes[10] != b'T' && bytes[10] != b't')
        || bytes[13] != b':'
        || bytes[16] != b':'
    {
        return None;
    }
    let year: i64 = parse_digits(&bytes[0..4])? as i64;
    let month: u32 = parse_digits(&bytes[5..7])? as u32;
    let day: u32 = parse_digits(&bytes[8..10])? as u32;
    let hour: u32 = parse_digits(&bytes[11..13])? as u32;
    let minute: u32 = parse_digits(&bytes[14..16])? as u32;
    let second: u32 = parse_digits(&bytes[17..19])? as u32;
    if !(1..=12).contains(&month)
        || day == 0
        || day > days_in_month(year, month)
        || hour > 23
        || minute > 59
        || second > 59
    {
        return None;
    }
    let mut index = 19;
    let mut millis: i64 = 0;
    if index < bytes.len() && bytes[index] == b'.' {
        index += 1;
        let start = index;
        let mut scale = 100i64;
        while index < bytes.len() && bytes[index].is_ascii_digit() {
            if scale > 0 {
                millis += i64::from(bytes[index] - b'0') * scale;
                scale /= 10;
            }
            index += 1;
        }
        if index == start {
            return None;
        }
    }
    let offset_secs: i64 = match bytes.get(index)? {
        b'Z' | b'z' if index + 1 == bytes.len() => 0,
        sign @ (b'+' | b'-') if index + 6 == bytes.len() && bytes[index + 3] == b':' => {
            let oh = parse_digits(&bytes[index + 1..index + 3])? as i64;
            let om = parse_digits(&bytes[index + 4..index + 6])? as i64;
            if oh > 23 || om > 59 {
                return None;
            }
            let total = oh * 3600 + om * 60;
            if *sign == b'+' { total } else { -total }
        }
        _ => return None,
    };
    let days = days_from_civil(year, month, day);
    let secs = days * 86_400 + i64::from(hour) * 3600 + i64::from(minute) * 60 + i64::from(second)
        - offset_secs;
    if secs < 0 {
        return None;
    }
    u64::try_from(secs.checked_mul(1000)?.checked_add(millis)?).ok()
}

fn parse_digits(bytes: &[u8]) -> Option<u64> {
    if bytes.is_empty() || !bytes.iter().all(u8::is_ascii_digit) {
        return None;
    }
    let mut value = 0u64;
    for &byte in bytes {
        value = value.checked_mul(10)?.checked_add(u64::from(byte - b'0'))?;
    }
    Some(value)
}

fn days_in_month(year: i64, month: u32) -> u32 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => {
            let leap = (year % 4 == 0 && year % 100 != 0) || (year % 400 == 0);
            if leap { 29 } else { 28 }
        }
        _ => 0,
    }
}

/// Howard Hinnant's civil-to-days conversion (days since 1970-01-01).
fn days_from_civil(year: i64, month: u32, day: u32) -> i64 {
    let y = year - i64::from(month <= 2);
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let m = i64::from(month);
    let d = i64::from(day);
    let doy = (153 * (m + if m > 2 { -3 } else { 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}
