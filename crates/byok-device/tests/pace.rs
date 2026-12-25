//! Exhaustive tests for ADR-0023 zero-extra-fee pre-call gating and `PaceDrain` routing.
#![allow(clippy::unwrap_used)]

use byok_device::pace::{
    AccountCapacitySnapshot, AccountKey, AccountPaceConfig, BucketThresholds, ClassPacePolicy,
    CostGateReason, OverageBilling, PaceBucket, PaceClass, PaceConfig, PaceRouter, QuotaKnowledge,
    RouteRequest, ShortWindowState, gate_account,
};
use byok_runtime::{AccountUsage, AccountUsageWindow, RateLimitWindow, RateLimits};
use tempfile::TempDir;

const DAY_MS: u64 = 86_400_000;
const WEEK_MS: u64 = 7 * DAY_MS;
const NOW: u64 = 1_800_000_000_000;

fn key(id: &str) -> AccountKey {
    AccountKey::new("rt-a", id)
}

fn account_cfg(overage: OverageBilling) -> AccountPaceConfig {
    AccountPaceConfig {
        cycle_duration_ms: WEEK_MS,
        overage_billing: overage,
        quota_max_age_ms: 60_000,
        cooldown_ms: 30_000,
        estimated_request_cost: 0.10,
    }
}

fn base_config() -> PaceConfig {
    let mut cfg = PaceConfig {
        buckets: BucketThresholds {
            surplus_pace: 1.2,
            normal_pace: 0.8,
            hysteresis: 0.1,
            min_time_left_ratio: 0.01,
        },
        ..PaceConfig::default()
    };
    cfg.classes.insert(
        PaceClass::Required,
        ClassPacePolicy {
            min_pace_ratio: 0.0,
            safety_margin: 0.05,
            allow_overage: false,
        },
    );
    cfg.classes.insert(
        PaceClass::Verification,
        ClassPacePolicy {
            min_pace_ratio: 1.0,
            safety_margin: 0.10,
            allow_overage: false,
        },
    );
    cfg.classes.insert(
        PaceClass::Maintenance,
        ClassPacePolicy {
            min_pace_ratio: 1.2,
            safety_margin: 0.15,
            allow_overage: false,
        },
    );
    cfg.classes.insert(
        PaceClass::Backlog,
        ClassPacePolicy {
            min_pace_ratio: 1.4,
            safety_margin: 0.20,
            allow_overage: false,
        },
    );
    cfg
}

fn snapshot(
    id: &str,
    overage: OverageBilling,
    remaining: f64,
    reset_in_ms: u64,
    observed_at: u64,
) -> AccountCapacitySnapshot {
    AccountCapacitySnapshot {
        account: key(id),
        overage_billing: overage,
        quota: QuotaKnowledge::Known {
            cycle_remaining: remaining,
            cycle_reset_at: NOW + reset_in_ms,
            observed_at,
            max_age_ms: 60_000,
        },
        short_window: ShortWindowState::Clear,
        exhausted_until: None,
        unavailable: false,
    }
}

#[test]
fn zero_fee_gate_matrix_is_exhaustive_and_fail_closed() {
    let overages = [
        OverageBilling::ConfirmedDisabled,
        OverageBilling::Enabled,
        OverageBilling::Unknown,
    ];
    let quotas = [
        (
            "fresh_above",
            QuotaKnowledge::Known {
                cycle_remaining: 0.50,
                cycle_reset_at: NOW + DAY_MS,
                observed_at: NOW - 1_000,
                max_age_ms: 60_000,
            },
        ),
        (
            "fresh_below",
            QuotaKnowledge::Known {
                cycle_remaining: 0.14,
                cycle_reset_at: NOW + DAY_MS,
                observed_at: NOW - 1_000,
                max_age_ms: 60_000,
            },
        ),
        (
            "stale",
            QuotaKnowledge::Known {
                cycle_remaining: 0.90,
                cycle_reset_at: NOW + DAY_MS,
                observed_at: NOW - 120_000,
                max_age_ms: 60_000,
            },
        ),
        ("unknown", QuotaKnowledge::Unknown),
    ];
    for overage in overages {
        for (quota_name, quota) in quotas {
            for allow_overage in [false, true] {
                let snap = AccountCapacitySnapshot {
                    account: key("a"),
                    overage_billing: overage,
                    quota,
                    short_window: ShortWindowState::Clear,
                    exhausted_until: None,
                    unavailable: false,
                };
                let result = gate_account(&snap, 0.0, 0.10, 0.05, allow_overage, NOW);
                let expected = if allow_overage || overage == OverageBilling::ConfirmedDisabled {
                    Ok(())
                } else {
                    match quota_name {
                        "fresh_above" => Ok(()),
                        "fresh_below" => Err(CostGateReason::BelowMargin),
                        "stale" => Err(CostGateReason::QuotaStale),
                        "unknown" => Err(CostGateReason::QuotaUnknown),
                        _ => unreachable!(),
                    }
                };
                assert_eq!(
                    result, expected,
                    "overage={overage:?} quota={quota_name} allow_overage={allow_overage}"
                );
            }
        }
    }
}

#[test]
fn missing_account_config_fails_closed_on_usage_projection() {
    let usage = AccountUsage::Available {
        plan: None,
        email: None,
        display_name: None,
        rate_limited: false,
        windows: vec![AccountUsageWindow {
            label: "weekly".into(),
            used_ratio: 0.1,
            resets_at: Some("2027-01-20T00:00:00Z".into()),
            id: None,
            duration_ms: Some(WEEK_MS),
            scope: None,
        }],
        credits: None,
    };
    let snap = AccountCapacitySnapshot::from_usage(key("missing"), &usage, None, NOW);
    assert_eq!(snap.overage_billing, OverageBilling::Unknown);
    assert_eq!(snap.quota, QuotaKnowledge::Unknown);
    assert_eq!(
        gate_account(&snap, 0.0, 0.10, 0.05, false, NOW),
        Err(CostGateReason::QuotaUnknown)
    );
}

#[test]
fn concurrent_in_flight_reservation_allows_only_one_request_at_boundary() {
    let mut cfg = base_config();
    cfg.set_account(key("a"), account_cfg(OverageBilling::Enabled));
    let router = PaceRouter::new(cfg).unwrap();
    // Remaining 0.20, estimated 0.10, safety_margin 0.05 -> only 1 concurrent call fits.
    router.update_snapshot(
        snapshot("a", OverageBilling::Enabled, 0.20, 3 * DAY_MS, NOW),
        NOW,
    );

    let req = RouteRequest {
        class: PaceClass::Required,
        allowed_accounts: vec![key("a")],
        previous_account: None,
        retarget: false,
        allow_overage: None,
        estimated_cost: None,
    };
    let first = router.try_acquire(&req, NOW).unwrap();
    assert_eq!(first.account(), &key("a"));
    let second = router.try_acquire(&req, NOW).unwrap_err();
    assert_eq!(second.reason, CostGateReason::NoEligibleZeroFeeAccount);
    assert_eq!(
        second.rejected.get(&key("a")),
        Some(&CostGateReason::BelowMargin)
    );

    first.release();
    assert_eq!(router.reserved_for(&key("a")), 0.0);
    assert!(router.try_acquire(&req, NOW).is_ok());
}

#[test]
fn pace_drain_prefers_higher_pace_and_short_window_throttle_does_not_alter_cycle_axis() {
    let mut cfg = base_config();
    cfg.set_account(key("soon"), account_cfg(OverageBilling::Enabled));
    cfg.set_account(key("later"), account_cfg(OverageBilling::Enabled));
    cfg.set_account(key("tight"), account_cfg(OverageBilling::Enabled));
    let router = PaceRouter::new(cfg).unwrap();

    // `soon`: 0.60 left with 2/7 week left -> pace_ratio = 2.10 (Surplus)
    // `later`: 0.80 left with 5/7 week left -> pace_ratio = 1.12 (Normal)
    // `tight`: 0.20 left with 6/7 week left -> pace_ratio = 0.23 (Tight)
    router.update_snapshot(
        snapshot("soon", OverageBilling::Enabled, 0.60, 2 * DAY_MS, NOW),
        NOW,
    );
    router.update_snapshot(
        snapshot("later", OverageBilling::Enabled, 0.80, 5 * DAY_MS, NOW),
        NOW,
    );
    router.update_snapshot(
        snapshot("tight", OverageBilling::Enabled, 0.20, 6 * DAY_MS, NOW),
        NOW,
    );

    let req = RouteRequest {
        class: PaceClass::Maintenance,
        allowed_accounts: vec![key("tight"), key("later"), key("soon")],
        previous_account: None,
        retarget: false,
        allow_overage: None,
        estimated_cost: None,
    };
    let picked = router.try_acquire(&req, NOW).unwrap();
    assert_eq!(picked.account(), &key("soon"));
    assert_eq!(picked.bucket(), PaceBucket::Surplus);
    picked.release();

    // Temporarily throttle `soon`: elastic Maintenance must not fall through to `later` (1.12 < 1.2)
    // or `tight` even though their short windows are completely clear.
    router.observe_throttle(&key("soon"), NOW + 10_000);
    let refused = router.try_acquire(&req, NOW + 1_000).unwrap_err();
    assert_eq!(refused.reason, CostGateReason::NoEligibleZeroFeeAccount);
    assert_eq!(
        refused.rejected.get(&key("soon")),
        Some(&CostGateReason::Throttled)
    );
    assert_eq!(
        refused.rejected.get(&key("later")),
        Some(&CostGateReason::BelowMargin)
    );
    assert_eq!(
        refused.rejected.get(&key("tight")),
        Some(&CostGateReason::BelowMargin)
    );

    // Once the short window expires, `soon` is immediately eligible and still ranks first.
    let recovered = router.try_acquire(&req, NOW + 10_000).unwrap();
    assert_eq!(recovered.account(), &key("soon"));
}

#[test]
fn bucketed_stickiness_and_hysteresis_preserve_previous_account_for_i12() {
    let mut cfg = base_config();
    cfg.set_account(key("sticky"), account_cfg(OverageBilling::Enabled));
    cfg.set_account(key("richer"), account_cfg(OverageBilling::Enabled));
    let router = PaceRouter::new(cfg).unwrap();

    // `sticky`: 0.50 left, 0.50 week left -> pace_ratio = 1.0 (Normal).
    // `richer`: 0.90 left, 0.50 week left -> pace_ratio = 1.8 (Surplus).
    router.update_snapshot(
        snapshot("sticky", OverageBilling::Enabled, 0.50, WEEK_MS / 2, NOW),
        NOW,
    );
    router.update_snapshot(
        snapshot("richer", OverageBilling::Enabled, 0.90, WEEK_MS / 2, NOW),
        NOW,
    );

    let req = RouteRequest {
        class: PaceClass::Required,
        allowed_accounts: vec![key("sticky"), key("richer")],
        previous_account: Some(key("sticky")),
        retarget: false,
        allow_overage: None,
        estimated_cost: None,
    };
    let held = router.try_acquire(&req, NOW).unwrap();
    assert_eq!(held.account(), &key("sticky"));
    assert!(held.kept_previous());
    assert_eq!(held.bucket(), PaceBucket::Normal);
    held.release();

    // Minor dip into hysteresis band [0.8 - 0.1, 0.8) = [0.7, 0.8) keeps `sticky` in Normal.
    router.update_snapshot(
        snapshot("sticky", OverageBilling::Enabled, 0.37, WEEK_MS / 2, NOW),
        NOW,
    );
    assert_eq!(router.bucket_of(&key("sticky")), Some(PaceBucket::Normal));

    // Overage stop-loss immediately blocks `sticky` and switches to `richer`.
    router.observe_overage_signal(&key("sticky"), Some(NOW + DAY_MS));
    let switched = router.try_acquire(&req, NOW).unwrap();
    assert_eq!(switched.account(), &key("richer"));
    assert!(!switched.kept_previous());
}

#[test]
fn pace_config_round_trips_and_rejects_invalid_values() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("pace.json");
    let mut cfg = base_config();
    cfg.set_account(key("a"), account_cfg(OverageBilling::ConfirmedDisabled));
    cfg.save(&path).unwrap();
    assert_eq!(PaceConfig::load(&path).unwrap(), cfg);

    cfg.buckets.surplus_pace = 0.5;
    cfg.buckets.normal_pace = 0.8;
    assert!(cfg.validate().is_err());
}

#[test]
fn usage_projection_parses_rfc3339_and_short_window_limit() {
    let cfg = account_cfg(OverageBilling::Enabled);
    let usage = AccountUsage::Available {
        plan: None,
        email: None,
        display_name: None,
        rate_limited: false,
        windows: vec![
            AccountUsageWindow {
                label: "5h".into(),
                used_ratio: 1.0,
                resets_at: Some("2027-01-15T10:00:00+02:00".into()),
                id: None,
                duration_ms: Some(5 * 3_600_000),
                scope: None,
            },
            AccountUsageWindow {
                label: "weekly".into(),
                used_ratio: 0.25,
                resets_at: Some("2027-01-20T08:00:00.500Z".into()),
                id: None,
                duration_ms: Some(WEEK_MS),
                scope: None,
            },
        ],
        credits: None,
    };
    let snap = AccountCapacitySnapshot::from_usage(key("a"), &usage, Some(&cfg), NOW);
    assert_eq!(snap.overage_billing, OverageBilling::Enabled);
    match snap.quota {
        QuotaKnowledge::Known {
            cycle_remaining,
            observed_at,
            max_age_ms,
            ..
        } => {
            assert!((cycle_remaining - 0.75).abs() < 1e-9);
            assert_eq!(observed_at, NOW);
            assert_eq!(max_age_ms, 60_000);
        }
        QuotaKnowledge::Unknown => panic!("expected known quota"),
    }
    assert!(matches!(
        snap.short_window,
        ShortWindowState::Throttled { .. }
    ));
}

#[test]
fn rate_limits_projection_prioritizes_tokens_requests_then_general_and_fails_closed() {
    let cfg = account_cfg(OverageBilling::Enabled);
    let limits = RateLimits {
        general: Some(RateLimitWindow {
            limit: Some(100),
            remaining: Some(90),
            reset_at: Some("2027-01-20T08:00:00Z".into()),
            reset_after_seconds: None,
        }),
        requests: Some(RateLimitWindow {
            limit: Some(100),
            remaining: Some(50),
            reset_at: None,
            reset_after_seconds: Some(120.0),
        }),
        tokens: Some(RateLimitWindow {
            limit: Some(1_000),
            remaining: Some(250),
            reset_at: None,
            reset_after_seconds: Some(60.0),
        }),
        ..RateLimits::default()
    };

    // Missing config always fails closed to Unknown.
    let unconfigured = AccountCapacitySnapshot::from_rate_limits(key("a"), &limits, None, NOW);
    assert_eq!(unconfigured.quota, QuotaKnowledge::Unknown);
    assert_eq!(unconfigured.overage_billing, OverageBilling::Unknown);

    // Priority 1: tokens.
    let from_tokens = AccountCapacitySnapshot::from_rate_limits(key("a"), &limits, Some(&cfg), NOW);
    match from_tokens.quota {
        QuotaKnowledge::Known {
            cycle_remaining,
            cycle_reset_at,
            observed_at,
            max_age_ms,
        } => {
            assert!((cycle_remaining - 0.25).abs() < 1e-9);
            assert_eq!(cycle_reset_at, NOW + 60_000);
            assert_eq!(observed_at, NOW);
            assert_eq!(max_age_ms, 60_000);
        }
        QuotaKnowledge::Unknown => panic!("expected known quota from tokens"),
    }
    assert_eq!(from_tokens.short_window, ShortWindowState::Clear);

    // Priority 2: requests when tokens absent.
    let req_only = RateLimits {
        tokens: None,
        ..limits.clone()
    };
    let from_requests =
        AccountCapacitySnapshot::from_rate_limits(key("a"), &req_only, Some(&cfg), NOW);
    match from_requests.quota {
        QuotaKnowledge::Known {
            cycle_remaining,
            cycle_reset_at,
            ..
        } => {
            assert!((cycle_remaining - 0.50).abs() < 1e-9);
            assert_eq!(cycle_reset_at, NOW + 120_000);
        }
        QuotaKnowledge::Unknown => panic!("expected known quota from requests"),
    }

    // Priority 3: general when tokens and requests absent.
    let gen_only = RateLimits {
        tokens: None,
        requests: None,
        ..limits
    };
    let from_general =
        AccountCapacitySnapshot::from_rate_limits(key("a"), &gen_only, Some(&cfg), NOW);
    match from_general.quota {
        QuotaKnowledge::Known {
            cycle_remaining, ..
        } => assert!((cycle_remaining - 0.90).abs() < 1e-9),
        QuotaKnowledge::Unknown => panic!("expected known quota from general"),
    }
}

#[test]
fn rate_limits_throttle_on_retry_after_or_zero_remaining_and_preserve_exhausted_until() {
    let mut cfg = base_config();
    cfg.set_account(key("a"), account_cfg(OverageBilling::Enabled));
    let router = PaceRouter::new(cfg).unwrap();

    // `retry_after_seconds > 0` forces ShortWindowState::Throttled.
    let retry_after = RateLimits {
        tokens: Some(RateLimitWindow {
            limit: Some(1_000),
            remaining: Some(800),
            reset_at: None,
            reset_after_seconds: Some(300.0),
        }),
        retry_after_seconds: Some(12.5),
        ..RateLimits::default()
    };
    router.observe_rate_limits(&key("a"), &retry_after, NOW);
    let req = RouteRequest {
        class: PaceClass::Required,
        allowed_accounts: vec![key("a")],
        previous_account: None,
        retarget: false,
        allow_overage: None,
        estimated_cost: None,
    };
    let err = router.try_acquire(&req, NOW + 1_000).unwrap_err();
    assert_eq!(
        err.rejected.get(&key("a")),
        Some(&CostGateReason::Throttled)
    );
    assert!(router.try_acquire(&req, NOW + 12_500).is_ok());

    // `remaining == Some(0)` also throttles until the window reset.
    let depleted = RateLimits {
        requests: Some(RateLimitWindow {
            limit: Some(100),
            remaining: Some(0),
            reset_at: None,
            reset_after_seconds: Some(45.0),
        }),
        ..RateLimits::default()
    };
    router.observe_rate_limits(&key("a"), &depleted, NOW);
    let err = router.try_acquire(&req, NOW + 10_000).unwrap_err();
    assert_eq!(
        err.rejected.get(&key("a")),
        Some(&CostGateReason::Throttled)
    );

    // A future `exhausted_until` from an overage signal is preserved across rate-limit updates.
    router.observe_overage_signal(&key("a"), Some(NOW + DAY_MS));
    let healthy = RateLimits {
        tokens: Some(RateLimitWindow {
            limit: Some(1_000),
            remaining: Some(900),
            reset_at: None,
            reset_after_seconds: Some(3.0 * DAY_MS as f64 / 1000.0),
        }),
        ..RateLimits::default()
    };
    router.observe_rate_limits(&key("a"), &healthy, NOW + 500);
    let err = router.try_acquire(&req, NOW + 1_000).unwrap_err();
    assert_eq!(
        err.rejected.get(&key("a")),
        Some(&CostGateReason::Exhausted)
    );
}
