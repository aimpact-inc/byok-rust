//! Device-side zero-extra-fee pre-call gating and weekly/monthly `PaceDrain` routing (`ADR-0023`).
//!
//! No vendor names, model names, or plan conversion formulas live in this module. Every cycle
//! duration, pace threshold, safety margin, cooldown duration, and hysteresis band comes from
//! [`PaceConfig`]. Missing account configuration or unknown/stale quota always fails closed when
//! overage billing is not confirmed disabled and `allow_overage` is `false`.

use byok_runtime::{AccountUsage, AccountUsageWindow, RateLimitWindow, RateLimits};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fs;
use std::io::{self, ErrorKind};
use std::path::Path;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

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

/// Normalized cycle quota knowledge observed for one account.
#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum QuotaKnowledge {
    Known {
        /// Remaining quota in normalized cycle units (same unit as `estimated_cost`).
        cycle_remaining: f64,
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
    QuotaUnknown,
    QuotaStale,
    BelowMargin,
    NoEligibleZeroFeeAccount,
}

/// Per-account non-secret pace configuration.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AccountPaceConfig {
    pub cycle_duration_ms: u64,
    #[serde(default)]
    pub overage_billing: OverageBilling,
    pub quota_max_age_ms: u64,
    pub cooldown_ms: u64,
    pub estimated_request_cost: f64,
}

/// Policy knobs for one [`PaceClass`].
#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ClassPacePolicy {
    pub min_pace_ratio: f64,
    pub safety_margin: f64,
    #[serde(default)]
    pub allow_overage: bool,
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
                if cfg.cycle_duration_ms == 0
                    || !cfg.estimated_request_cost.is_finite()
                    || cfg.estimated_request_cost < 0.0
                {
                    return Err(PaceConfigError::Invalid("account pace config invalid"));
                }
            }
        }
        for policy in self.classes.values() {
            if !policy.min_pace_ratio.is_finite()
                || policy.min_pace_ratio < 0.0
                || !policy.safety_margin.is_finite()
                || policy.safety_margin < 0.0
            {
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
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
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
    /// `Unknown` (fail-closed). No runtime names or label patterns are inspected.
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
                    .and_then(|window| window_to_quota(window, cfg.quota_max_age_ms, observed_at))
                    .unwrap_or(QuotaKnowledge::Unknown);
                let short_window = short_window_state(*rate_limited, windows, cfg, observed_at);
                Self {
                    account,
                    overage_billing: cfg.overage_billing,
                    quota,
                    short_window,
                    exhausted_until: None,
                    unavailable: false,
                }
            }
            AccountUsage::ReauthRequired { .. } | AccountUsage::Unavailable { .. } => Self {
                account,
                overage_billing: cfg.overage_billing,
                quota: QuotaKnowledge::Unknown,
                short_window: ShortWindowState::Clear,
                exhausted_until: None,
                unavailable: true,
            },
            AccountUsage::Unsupported { .. } => Self {
                account,
                overage_billing: cfg.overage_billing,
                quota: QuotaKnowledge::Unknown,
                short_window: ShortWindowState::Clear,
                exhausted_until: None,
                unavailable: false,
            },
        }
    }

    /// Projects non-secret response rate-limit headers (`pi-runtime#42`) using declarative
    /// [`AccountPaceConfig`]. Missing config or incomplete window data stays `Unknown`.
    pub fn from_rate_limits(
        account: AccountKey,
        limits: &RateLimits,
        config: Option<&AccountPaceConfig>,
        observed_at: u64,
    ) -> Self {
        let Some(cfg) = config else {
            return Self::unknown(account);
        };
        let quota = [&limits.tokens, &limits.requests, &limits.general]
            .into_iter()
            .filter_map(Option::as_ref)
            .find_map(|window| rate_window_to_quota(window, cfg.quota_max_age_ms, observed_at))
            .unwrap_or(QuotaKnowledge::Unknown);
        let short_window = rate_limits_short_window(limits, cfg, observed_at);
        Self {
            account,
            overage_billing: cfg.overage_billing,
            quota,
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

fn rate_window_to_quota(
    window: &RateLimitWindow,
    max_age_ms: u64,
    observed_at: u64,
) -> Option<QuotaKnowledge> {
    let limit = window.limit.filter(|&limit| limit > 0)?;
    let remaining = window.remaining?;
    let cycle_reset_at = rate_window_reset_ms(window, observed_at)?;
    Some(QuotaKnowledge::Known {
        cycle_remaining: (remaining as f64 / limit as f64).clamp(0.0, 1.0),
        cycle_reset_at,
        observed_at,
        max_age_ms,
    })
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
    max_age_ms: u64,
    observed_at: u64,
) -> Option<QuotaKnowledge> {
    if !window.used_ratio.is_finite() || !(0.0..=1.0).contains(&window.used_ratio) {
        return None;
    }
    let cycle_reset_at = parse_rfc3339_ms(window.resets_at.as_deref()?)?;
    Some(QuotaKnowledge::Known {
        cycle_remaining: (1.0 - window.used_ratio).clamp(0.0, 1.0),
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

/// Request passed to [`PaceRouter::try_acquire`].
#[derive(Clone, Debug)]
pub struct RouteRequest {
    pub class: PaceClass,
    pub allowed_accounts: Vec<AccountKey>,
    pub previous_account: Option<AccountKey>,
    pub retarget: bool,
    pub allow_overage: Option<bool>,
    pub estimated_cost: Option<f64>,
}

/// Decision returned when every allowed account fails pre-call admission.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SelectionRefusal {
    pub reason: CostGateReason,
    pub rejected: BTreeMap<AccountKey, CostGateReason>,
}

/// Held in-flight quota reservation; releases automatically when dropped.
#[derive(Debug)]
pub struct Reservation {
    state: Arc<Mutex<RouterState>>,
    id: u64,
    account: AccountKey,
    bucket: PaceBucket,
    reserved_cost: f64,
    stuck_to_previous: bool,
}

impl Reservation {
    pub fn account(&self) -> &AccountKey {
        &self.account
    }

    pub fn bucket(&self) -> PaceBucket {
        self.bucket
    }

    pub fn reserved_cost(&self) -> f64 {
        self.reserved_cost
    }

    pub fn kept_previous(&self) -> bool {
        self.stuck_to_previous
    }

    pub fn release(self) {
        drop(self);
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        let mut state = lock(&self.state);
        if let Some(entries) = state.in_flight.get_mut(&self.account) {
            entries.remove(&self.id);
            if entries.is_empty() {
                state.in_flight.remove(&self.account);
            }
        }
    }
}

#[derive(Debug)]
struct RouterState {
    config: PaceConfig,
    snapshots: BTreeMap<AccountKey, AccountCapacitySnapshot>,
    buckets: BTreeMap<AccountKey, PaceBucket>,
    in_flight: BTreeMap<AccountKey, BTreeMap<u64, f64>>,
    next_id: u64,
}

/// Thread-safe zero-extra-fee pre-call gate and `PaceDrain` selector with in-flight reservations.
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
                buckets: BTreeMap::new(),
                in_flight: BTreeMap::new(),
                next_id: 1,
            })),
        })
    }

    pub fn update_snapshot(&self, snapshot: AccountCapacitySnapshot, now: u64) {
        let mut state = lock(&self.state);
        let account = snapshot.account.clone();
        let reserved = reserved_sum(&state.in_flight, &account);
        let cycle_duration = state
            .config
            .account(&account)
            .map(|cfg| cfg.cycle_duration_ms);
        let previous = state.buckets.get(&account).copied();
        let next_bucket = compute_bucket(
            &snapshot,
            reserved,
            cycle_duration,
            now,
            &state.config.buckets,
            previous,
        )
        .map_or(PaceBucket::Blocked, |(bucket, _)| bucket);
        state.buckets.insert(account.clone(), next_bucket);
        state.snapshots.insert(account, snapshot);
    }

    /// Post-response stop-loss signal: immediately halts further admissions for `account`.
    pub fn observe_overage_signal(&self, account: &AccountKey, reset_at: Option<u64>) {
        let mut state = lock(&self.state);
        let snapshot = state
            .snapshots
            .entry(account.clone())
            .or_insert_with(|| AccountCapacitySnapshot::unknown(account.clone()));
        if reset_at.is_some() {
            snapshot.exhausted_until = reset_at;
        } else {
            snapshot.quota = QuotaKnowledge::Unknown;
        }
        state.buckets.insert(account.clone(), PaceBucket::Blocked);
    }

    pub fn observe_throttle(&self, account: &AccountKey, until: u64) {
        let mut state = lock(&self.state);
        let snapshot = state
            .snapshots
            .entry(account.clone())
            .or_insert_with(|| AccountCapacitySnapshot::unknown(account.clone()));
        snapshot.short_window = ShortWindowState::Throttled { until };
    }

    /// Updates capacity and bucket state from non-secret response rate-limit headers.
    pub fn observe_rate_limits(&self, account: &AccountKey, limits: &RateLimits, observed_at: u64) {
        let mut state = lock(&self.state);
        let mut snapshot = AccountCapacitySnapshot::from_rate_limits(
            account.clone(),
            limits,
            state.config.account(account),
            observed_at,
        );
        if let Some(prev) = state.snapshots.get(account)
            && prev
                .exhausted_until
                .is_some_and(|until| observed_at < until)
        {
            snapshot.exhausted_until = prev.exhausted_until;
        }
        let reserved = reserved_sum(&state.in_flight, account);
        let cycle_duration = state
            .config
            .account(account)
            .map(|cfg| cfg.cycle_duration_ms);
        let previous = state.buckets.get(account).copied();
        let next_bucket = compute_bucket(
            &snapshot,
            reserved,
            cycle_duration,
            observed_at,
            &state.config.buckets,
            previous,
        )
        .map_or(PaceBucket::Blocked, |(bucket, _)| bucket);
        state.buckets.insert(account.clone(), next_bucket);
        state.snapshots.insert(account.clone(), snapshot);
    }

    pub fn bucket_of(&self, account: &AccountKey) -> Option<PaceBucket> {
        lock(&self.state).buckets.get(account).copied()
    }

    pub fn reserved_for(&self, account: &AccountKey) -> f64 {
        let state = lock(&self.state);
        reserved_sum(&state.in_flight, account)
    }

    /// Atomically evaluates all five device checks, reserves estimated cost in flight, and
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
        let mut rejected = BTreeMap::new();
        let mut eligible = Vec::new();

        for account in &request.allowed_accounts {
            let snapshot = state
                .snapshots
                .get(account)
                .cloned()
                .unwrap_or_else(|| AccountCapacitySnapshot::unknown(account.clone()));
            let account_cfg = state.config.account(account);
            let reserved = reserved_sum(&state.in_flight, account);
            let estimated_cost = request
                .estimated_cost
                .or_else(|| account_cfg.map(|cfg| cfg.estimated_request_cost))
                .unwrap_or(f64::INFINITY);
            if !estimated_cost.is_finite() || estimated_cost < 0.0 {
                rejected.insert(account.clone(), CostGateReason::QuotaUnknown);
                continue;
            }
            if let Err(reason) = gate_account(
                &snapshot,
                reserved,
                estimated_cost,
                policy.safety_margin,
                allow_overage,
                now,
            ) {
                rejected.insert(account.clone(), reason);
                continue;
            }
            let previous_bucket = state.buckets.get(account).copied();
            let cycle_duration = account_cfg.map(|cfg| cfg.cycle_duration_ms);
            let Some((bucket, pace_ratio, reset_at)) = evaluate_pace(
                &snapshot,
                reserved,
                cycle_duration,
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
            eligible.push((
                account.clone(),
                bucket,
                pace_ratio,
                reset_at,
                estimated_cost,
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

        let (account, bucket, _, _, reserved_cost) = eligible[chosen_index.0].clone();
        state.buckets.insert(account.clone(), bucket);
        let id = state.next_id;
        state.next_id += 1;
        state
            .in_flight
            .entry(account.clone())
            .or_default()
            .insert(id, reserved_cost);

        Ok(Reservation {
            state: Arc::clone(&self.state),
            id,
            account,
            bucket,
            reserved_cost,
            stuck_to_previous: chosen_index.1,
        })
    }
}

/// Pure pre-call gate implementing ADR-0023 §4.3.
pub fn gate_account(
    snapshot: &AccountCapacitySnapshot,
    reserved: f64,
    estimated_cost: f64,
    safety_margin: f64,
    allow_overage: bool,
    now: u64,
) -> Result<(), CostGateReason> {
    if snapshot.unavailable {
        return Err(CostGateReason::Unavailable);
    }
    if snapshot.exhausted_until.is_some_and(|until| now < until) {
        return Err(CostGateReason::Exhausted);
    }
    if matches!(
        snapshot.short_window,
        ShortWindowState::Throttled { until } if now < until
    ) {
        return Err(CostGateReason::Throttled);
    }
    if allow_overage || snapshot.overage_billing == OverageBilling::ConfirmedDisabled {
        return Ok(());
    }
    match snapshot.quota {
        QuotaKnowledge::Unknown => Err(CostGateReason::QuotaUnknown),
        QuotaKnowledge::Known {
            cycle_remaining,
            cycle_reset_at,
            observed_at,
            max_age_ms,
        } => {
            if !cycle_remaining.is_finite()
                || cycle_remaining < 0.0
                || !reserved.is_finite()
                || reserved < 0.0
                || !estimated_cost.is_finite()
                || estimated_cost < 0.0
                || !safety_margin.is_finite()
                || safety_margin < 0.0
            {
                return Err(CostGateReason::QuotaUnknown);
            }
            if now < observed_at || cycle_reset_at <= now || now - observed_at > max_age_ms {
                return Err(CostGateReason::QuotaStale);
            }
            let effective = cycle_remaining - reserved;
            if effective < estimated_cost + safety_margin {
                return Err(CostGateReason::BelowMargin);
            }
            Ok(())
        }
    }
}

fn evaluate_pace(
    snapshot: &AccountCapacitySnapshot,
    reserved: f64,
    cycle_duration_ms: Option<u64>,
    now: u64,
    thresholds: &BucketThresholds,
    previous: Option<PaceBucket>,
) -> Option<(PaceBucket, Option<f64>, Option<u64>)> {
    let (bucket, pace_ratio) = compute_bucket(
        snapshot,
        reserved,
        cycle_duration_ms,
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
    reserved: f64,
    cycle_duration_ms: Option<u64>,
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
        QuotaKnowledge::Unknown => Some((PaceBucket::Normal, None)),
        QuotaKnowledge::Known {
            cycle_remaining,
            cycle_reset_at,
            observed_at,
            max_age_ms,
        } => {
            if !cycle_remaining.is_finite()
                || cycle_remaining < 0.0
                || now < observed_at
                || cycle_reset_at <= now
                || now - observed_at > max_age_ms
            {
                return Some((PaceBucket::Blocked, None));
            }
            let duration = cycle_duration_ms.filter(|&d| d > 0)?;
            let remaining = (cycle_remaining - reserved).clamp(0.0, 1.0);
            let time_left_ratio = ((cycle_reset_at - now) as f64 / duration as f64)
                .clamp(thresholds.min_time_left_ratio, 1.0);
            let pace_ratio = remaining / time_left_ratio;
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

fn reserved_sum(in_flight: &BTreeMap<AccountKey, BTreeMap<u64, f64>>, account: &AccountKey) -> f64 {
    in_flight
        .get(account)
        .map_or(0.0, |entries| entries.values().copied().sum())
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
