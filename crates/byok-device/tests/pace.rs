//! Exhaustive tests for ADR-0023 exact-integer zero-extra-fee pre-call gating and `PaceDrain`.
#![allow(clippy::unwrap_used)]

use byok_device::pace::{
    AccountCapacitySnapshot, AccountKey, AccountPaceConfig, BucketThresholds, ClassPacePolicy,
    CostGateReason, GateInput, HardCapProof, OverageBilling, PaceBucket, PaceClass, PaceConfig,
    PaceRouter, QuotaKnowledge, RouteRequest, ShortWindowState, gate_account,
};
use byok_runtime::{AccountUsage, AccountUsageWindow, RateLimitWindow, RateLimits};
use tempfile::TempDir;

const DAY_MS: u64 = 86_400_000;
const WEEK_MS: u64 = 7 * DAY_MS;
const NOW: u64 = 1_800_000_000_000;
const LIMIT: u64 = 1_000;

fn key(id: &str) -> AccountKey {
    AccountKey::new("rt-a", id)
}

fn account_cfg() -> AccountPaceConfig {
    AccountPaceConfig {
        cycle_duration_ms: WEEK_MS,
        cycle_limit: LIMIT,
        quota_max_age_ms: 60_000,
        cooldown_ms: 30_000,
        estimated_request_cost: 100,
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
            safety_margin: 50,
            allow_overage: false,
            overage_covers_unknown_billing: false,
        },
    );
    cfg.classes.insert(
        PaceClass::Verification,
        ClassPacePolicy {
            min_pace_ratio: 1.0,
            safety_margin: 100,
            allow_overage: false,
            overage_covers_unknown_billing: false,
        },
    );
    cfg.classes.insert(
        PaceClass::Maintenance,
        ClassPacePolicy {
            min_pace_ratio: 1.2,
            safety_margin: 150,
            allow_overage: false,
            overage_covers_unknown_billing: false,
        },
    );
    cfg.classes.insert(
        PaceClass::Backlog,
        ClassPacePolicy {
            min_pace_ratio: 1.4,
            safety_margin: 200,
            allow_overage: false,
            overage_covers_unknown_billing: false,
        },
    );
    cfg
}

fn snapshot(
    id: &str,
    overage: OverageBilling,
    remaining: u64,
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
fn zero_fee_gate_cartesian_matrix_covers_all_four_rows() {
    let overages = [
        OverageBilling::ConfirmedDisabled,
        OverageBilling::Enabled,
        OverageBilling::Unknown,
    ];
    let quotas = [
        (
            "fresh_above",
            QuotaKnowledge::Known {
                cycle_remaining: 500,
                cycle_reset_at: NOW + DAY_MS,
                observed_at: NOW - 1_000,
                max_age_ms: 60_000,
            },
        ),
        (
            "fresh_below",
            QuotaKnowledge::Known {
                cycle_remaining: 140,
                cycle_reset_at: NOW + DAY_MS,
                observed_at: NOW - 1_000,
                max_age_ms: 60_000,
            },
        ),
        (
            "stale",
            QuotaKnowledge::Known {
                cycle_remaining: 900,
                cycle_reset_at: NOW + DAY_MS,
                observed_at: NOW - 120_000,
                max_age_ms: 60_000,
            },
        ),
        (
            "reset_due",
            QuotaKnowledge::Known {
                cycle_remaining: 900,
                cycle_reset_at: NOW,
                observed_at: NOW - 1_000,
                max_age_ms: 60_000,
            },
        ),
        ("unknown", QuotaKnowledge::Unknown),
    ];
    let hard_caps = [
        None,
        Some(HardCapProof {
            maximum_charge: 120,
            shared_pool_atomic: false,
        }),
        Some(HardCapProof {
            maximum_charge: 120,
            shared_pool_atomic: true,
        }),
        Some(HardCapProof {
            maximum_charge: 460,
            shared_pool_atomic: true,
        }),
    ];

    for overage in overages {
        for (quota_name, quota) in quotas {
            for allow_overage in [false, true] {
                for covers_unknown in [false, true] {
                    for hard_cap in hard_caps {
                        let snap = AccountCapacitySnapshot {
                            account: key("a"),
                            overage_billing: overage,
                            quota,
                            short_window: ShortWindowState::Clear,
                            exhausted_until: None,
                            unavailable: false,
                        };
                        let result = gate_account(
                            &snap,
                            GateInput {
                                reserved: 0,
                                estimated_cost: 100,
                                safety_margin: 50,
                                allow_overage,
                                overage_covers_unknown_billing: covers_unknown,
                                hard_cap,
                                now: NOW,
                            },
                        );
                        let expected = match quota_name {
                            "unknown" | "stale" | "reset_due" => match overage {
                                OverageBilling::ConfirmedDisabled => Ok(0),
                                OverageBilling::Enabled if allow_overage => Ok(0),
                                OverageBilling::Unknown if allow_overage && covers_unknown => Ok(0),
                                OverageBilling::Enabled | OverageBilling::Unknown
                                    if quota_name == "unknown" =>
                                {
                                    Err(CostGateReason::QuotaUnknown)
                                }
                                OverageBilling::Enabled | OverageBilling::Unknown => {
                                    Err(CostGateReason::QuotaStale)
                                }
                            },
                            "fresh_below" | "fresh_above" => {
                                let remaining = if quota_name == "fresh_above" {
                                    500u64
                                } else {
                                    140u64
                                };
                                match (overage, allow_overage) {
                                    (OverageBilling::ConfirmedDisabled, _) => {
                                        if remaining >= 150 {
                                            Ok(100)
                                        } else {
                                            Err(CostGateReason::BelowMargin)
                                        }
                                    }
                                    (OverageBilling::Enabled, false) => match hard_cap {
                                        Some(cap) if cap.shared_pool_atomic => {
                                            if remaining >= cap.maximum_charge + 50 {
                                                Ok(cap.maximum_charge)
                                            } else {
                                                Err(CostGateReason::BelowMargin)
                                            }
                                        }
                                        Some(_) | None => {
                                            Err(CostGateReason::OverageEnabledWithoutHardCap)
                                        }
                                    },
                                    (OverageBilling::Enabled, true) => {
                                        let charge = hard_cap.map_or(100, |cap| cap.maximum_charge);
                                        if remaining < charge + 50 {
                                            Err(CostGateReason::BelowMargin)
                                        } else {
                                            Ok(charge)
                                        }
                                    }
                                    (OverageBilling::Unknown, false) => {
                                        Err(CostGateReason::OverageUnknown)
                                    }
                                    (OverageBilling::Unknown, true) => {
                                        if !covers_unknown {
                                            Err(CostGateReason::OverageUnknown)
                                        } else {
                                            let charge =
                                                hard_cap.map_or(100, |cap| cap.maximum_charge);
                                            if remaining < charge + 50 {
                                                Err(CostGateReason::BelowMargin)
                                            } else {
                                                Ok(charge)
                                            }
                                        }
                                    }
                                }
                            }
                            _ => unreachable!(),
                        };
                        assert_eq!(
                            result, expected,
                            "overage={overage:?} quota={quota_name} allow={allow_overage} covers={covers_unknown} cap={hard_cap:?}"
                        );
                    }
                }
            }
        }
    }
}

#[test]
fn ten_eight_two_case_rejects_without_atomic_hard_cap_proof() {
    let snap = snapshot("a", OverageBilling::Enabled, 10, DAY_MS, NOW);
    // Remaining 10, estimate 8, margin 2 -> 10 >= 8 + 2, still rejected without HardCapProof.
    let base_input = GateInput {
        reserved: 0,
        estimated_cost: 8,
        safety_margin: 2,
        allow_overage: false,
        overage_covers_unknown_billing: false,
        hard_cap: None,
        now: NOW,
    };
    assert_eq!(
        gate_account(&snap, base_input),
        Err(CostGateReason::OverageEnabledWithoutHardCap)
    );
    // Non-atomic pool proof is insufficient.
    assert_eq!(
        gate_account(
            &snap,
            GateInput {
                hard_cap: Some(HardCapProof {
                    maximum_charge: 8,
                    shared_pool_atomic: false,
                }),
                ..base_input
            }
        ),
        Err(CostGateReason::OverageEnabledWithoutHardCap)
    );
    // Atomic cap of 11 exceeds remaining 10 even though estimate 8 fit.
    assert_eq!(
        gate_account(
            &snap,
            GateInput {
                hard_cap: Some(HardCapProof {
                    maximum_charge: 11,
                    shared_pool_atomic: true,
                }),
                ..base_input
            }
        ),
        Err(CostGateReason::BelowMargin)
    );
    // Atomic cap of 8 fits exactly with margin 2 and reserves 8.
    assert_eq!(
        gate_account(
            &snap,
            GateInput {
                hard_cap: Some(HardCapProof {
                    maximum_charge: 8,
                    shared_pool_atomic: true,
                }),
                ..base_input
            }
        ),
        Ok(8)
    );
}

#[test]
fn row_one_capacity_preconditions_block_even_with_allow_overage_and_confirmed_disabled() {
    for overage in [
        OverageBilling::ConfirmedDisabled,
        OverageBilling::Enabled,
        OverageBilling::Unknown,
    ] {
        for (name, snap, expected) in [
            (
                "unavailable",
                AccountCapacitySnapshot {
                    unavailable: true,
                    ..snapshot("a", overage, 900, DAY_MS, NOW)
                },
                CostGateReason::Unavailable,
            ),
            (
                "exhausted",
                AccountCapacitySnapshot {
                    exhausted_until: Some(NOW + 5_000),
                    ..snapshot("a", overage, 900, DAY_MS, NOW)
                },
                CostGateReason::Exhausted,
            ),
            (
                "throttled",
                AccountCapacitySnapshot {
                    short_window: ShortWindowState::Throttled { until: NOW + 5_000 },
                    ..snapshot("a", overage, 900, DAY_MS, NOW)
                },
                CostGateReason::Throttled,
            ),
            (
                "depleted cycle despite stale telemetry",
                snapshot("a", overage, 0, DAY_MS, NOW - 60_001),
                CostGateReason::Exhausted,
            ),
            (
                "invalid future observation",
                snapshot("a", overage, 900, DAY_MS, NOW + 1),
                CostGateReason::QuotaStale,
            ),
        ] {
            let err = gate_account(
                &snap,
                GateInput {
                    reserved: 0,
                    estimated_cost: 100,
                    safety_margin: 50,
                    allow_overage: true,
                    overage_covers_unknown_billing: true,
                    hard_cap: Some(HardCapProof {
                        maximum_charge: 100,
                        shared_pool_atomic: true,
                    }),
                    now: NOW,
                },
            )
            .unwrap_err();
            assert_eq!(err, expected, "{overage:?} {name}");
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
        gate_account(
            &snap,
            GateInput {
                reserved: 0,
                estimated_cost: 100,
                safety_margin: 50,
                allow_overage: false,
                overage_covers_unknown_billing: false,
                hard_cap: None,
                now: NOW,
            },
        ),
        Err(CostGateReason::QuotaUnknown)
    );
}

#[test]
fn concurrent_in_flight_reservation_allows_only_one_request_at_boundary() {
    let mut cfg = base_config();
    cfg.set_account(key("a"), account_cfg());
    let router = PaceRouter::new(cfg).unwrap();
    // Remaining 200, cost 100, margin 50 -> only 1 concurrent call fits.
    router.update_snapshot(
        snapshot("a", OverageBilling::ConfirmedDisabled, 200, 3 * DAY_MS, NOW),
        NOW,
    );

    let req = RouteRequest {
        class: PaceClass::Required,
        allowed_accounts: vec![key("a")],
        previous_account: None,
        retarget: false,
        allow_overage: None,
        estimated_cost: None,
        hard_cap: None,
    };
    let first = router.try_acquire(&req, NOW).unwrap();
    assert_eq!(first.account(), &key("a"));
    assert_eq!(first.reserved_cost(), 100);
    let second = router.try_acquire(&req, NOW).unwrap_err();
    assert_eq!(second.reason, CostGateReason::NoEligibleZeroFeeAccount);
    assert_eq!(
        second.rejected.get(&key("a")),
        Some(&CostGateReason::BelowMargin)
    );

    first.abort_unsent();
    assert_eq!(router.reserved_for(&key("a")), 0);
    assert!(router.try_acquire(&req, NOW).is_ok());
}

#[test]
fn reservation_abort_settle_and_drop_unknown_reconcile_without_double_deduction() {
    let mut cfg = base_config();
    cfg.set_account(key("a"), account_cfg());
    let router = PaceRouter::new(cfg).unwrap();
    let req = RouteRequest {
        class: PaceClass::Required,
        allowed_accounts: vec![key("a")],
        previous_account: None,
        retarget: false,
        allow_overage: None,
        estimated_cost: None,
        hard_cap: Some(HardCapProof {
            maximum_charge: 120,
            shared_pool_atomic: true,
        }),
    };

    // Abort releases full reserved amount immediately.
    router.update_snapshot(
        snapshot("a", OverageBilling::Enabled, 500, 3 * DAY_MS, NOW),
        NOW,
    );
    let aborted = router.try_acquire(&req, NOW).unwrap();
    assert_eq!(aborted.reserved_cost(), 120);
    assert_eq!(router.reserved_for(&key("a")), 120);
    aborted.abort_unsent();
    assert_eq!(router.reserved_for(&key("a")), 0);

    // Settle replaces reserved 120 with actual 70, stays held for observed_at <= settled_at,
    // and clears automatically when observed_at > settled_at.
    let settled = router.try_acquire(&req, NOW).unwrap();
    settled.settle(70, NOW);
    assert_eq!(router.reserved_for(&key("a")), 70);
    router.update_snapshot(
        snapshot("a", OverageBilling::Enabled, 500, 3 * DAY_MS, NOW),
        NOW,
    );
    assert_eq!(router.reserved_for(&key("a")), 70);
    router.update_snapshot(
        snapshot("a", OverageBilling::Enabled, 430, 3 * DAY_MS, NOW + 1),
        NOW + 1,
    );
    assert_eq!(router.reserved_for(&key("a")), 0);

    // The first delivery after Drop establishes a boundary. A strictly newer sample reconciles it.
    let dropped = router.try_acquire(&req, NOW + 1).unwrap();
    assert_eq!(router.reserved_for(&key("a")), 120);
    drop(dropped);
    assert_eq!(router.reserved_for(&key("a")), 120);
    router.update_snapshot(
        snapshot("a", OverageBilling::Enabled, 430, 3 * DAY_MS, NOW + 1),
        NOW + 1,
    );
    assert_eq!(router.reserved_for(&key("a")), 120);
    router.update_snapshot(
        snapshot("a", OverageBilling::Enabled, 310, 3 * DAY_MS, NOW + 2),
        NOW + 2,
    );
    assert_eq!(router.reserved_for(&key("a")), 0);

    // Mid-flight snapshot does not clear an Active reservation; settle anchors to it so the next
    // snapshot reconciles cleanly without double-deducting.
    let inflight = router.try_acquire(&req, NOW + 2).unwrap();
    router.update_snapshot(
        snapshot("a", OverageBilling::Enabled, 310, 3 * DAY_MS, NOW + 5),
        NOW + 5,
    );
    assert_eq!(router.reserved_for(&key("a")), 120);
    inflight.settle(40, NOW + 5);
    assert_eq!(router.reserved_for(&key("a")), 40);
    router.update_snapshot(
        snapshot("a", OverageBilling::Enabled, 310, 3 * DAY_MS, NOW + 5),
        NOW + 5,
    );
    assert_eq!(router.reserved_for(&key("a")), 40);
    router.update_snapshot(
        snapshot("a", OverageBilling::Enabled, 270, 3 * DAY_MS, NOW + 6),
        NOW + 6,
    );
    assert_eq!(router.reserved_for(&key("a")), 0);
}

#[test]
fn authorized_overage_is_limited_only_by_the_quota() {
    let mut cfg = base_config();
    cfg.set_account(key("a"), account_cfg());
    cfg.classes.insert(
        PaceClass::Required,
        ClassPacePolicy {
            min_pace_ratio: 0.0,
            safety_margin: 50,
            allow_overage: true,
            overage_covers_unknown_billing: false,
        },
    );
    let router = PaceRouter::new(cfg).unwrap();
    let req = RouteRequest {
        class: PaceClass::Required,
        allowed_accounts: vec![key("a")],
        previous_account: None,
        retarget: false,
        allow_overage: None,
        estimated_cost: Some(100),
        hard_cap: None,
    };
    // Each new snapshot frees what is settled, however much was spent before.
    for at in [NOW, NOW + 10, NOW + 20] {
        router.update_snapshot(
            snapshot("a", OverageBilling::Enabled, 250, 3 * DAY_MS, at),
            at,
        );
        let first = router.try_acquire(&req, at + 1).unwrap();
        let second = router.try_acquire(&req, at + 1).unwrap();
        let third = router.try_acquire(&req, at + 1).unwrap_err();
        assert_eq!(
            third.rejected.get(&key("a")),
            Some(&CostGateReason::BelowMargin)
        );
        first.settle(100, at + 2);
        second.settle(100, at + 2);
    }
}

#[test]
fn pace_drain_prefers_higher_pace_and_short_window_throttle_does_not_alter_cycle_axis() {
    let mut cfg = base_config();
    cfg.set_account(key("soon"), account_cfg());
    cfg.set_account(key("later"), account_cfg());
    cfg.set_account(key("tight"), account_cfg());
    let router = PaceRouter::new(cfg).unwrap();

    // `soon`: 600/1000 left with 2/7 week left -> pace_ratio = 2.10 (Surplus)
    // `later`: 800/1000 left with 5/7 week left -> pace_ratio = 1.12 (Normal)
    // `tight`: 200/1000 left with 6/7 week left -> pace_ratio = 0.23 (Tight)
    router.update_snapshot(
        snapshot(
            "soon",
            OverageBilling::ConfirmedDisabled,
            600,
            2 * DAY_MS,
            NOW,
        ),
        NOW,
    );
    router.update_snapshot(
        snapshot(
            "later",
            OverageBilling::ConfirmedDisabled,
            800,
            5 * DAY_MS,
            NOW,
        ),
        NOW,
    );
    router.update_snapshot(
        snapshot(
            "tight",
            OverageBilling::ConfirmedDisabled,
            200,
            6 * DAY_MS,
            NOW,
        ),
        NOW,
    );

    let req = RouteRequest {
        class: PaceClass::Maintenance,
        allowed_accounts: vec![key("tight"), key("later"), key("soon")],
        previous_account: None,
        retarget: false,
        allow_overage: None,
        estimated_cost: None,
        hard_cap: None,
    };
    let picked = router.try_acquire(&req, NOW).unwrap();
    assert_eq!(picked.account(), &key("soon"));
    assert_eq!(picked.bucket(), PaceBucket::Surplus);
    picked.abort_unsent();

    router.observe_throttle(&key("soon"), NOW + 10_000, NOW);
    assert_eq!(router.bucket_of(&key("soon")), Some(PaceBucket::Blocked));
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

    let recovered = router.try_acquire(&req, NOW + 10_000).unwrap();
    assert_eq!(recovered.account(), &key("soon"));
}

#[test]
fn bucketed_stickiness_and_hysteresis_preserve_previous_account_for_i12() {
    let mut cfg = base_config();
    cfg.set_account(key("sticky"), account_cfg());
    cfg.set_account(key("richer"), account_cfg());
    let router = PaceRouter::new(cfg).unwrap();

    // `sticky`: 500/1000 left, 0.50 week left -> pace_ratio = 1.0 (Normal).
    // `richer`: 900/1000 left, 0.50 week left -> pace_ratio = 1.8 (Surplus).
    router.update_snapshot(
        snapshot(
            "sticky",
            OverageBilling::ConfirmedDisabled,
            500,
            WEEK_MS / 2,
            NOW,
        ),
        NOW,
    );
    router.update_snapshot(
        snapshot(
            "richer",
            OverageBilling::ConfirmedDisabled,
            900,
            WEEK_MS / 2,
            NOW,
        ),
        NOW,
    );

    let req = RouteRequest {
        class: PaceClass::Required,
        allowed_accounts: vec![key("sticky"), key("richer")],
        previous_account: Some(key("sticky")),
        retarget: false,
        allow_overage: None,
        estimated_cost: None,
        hard_cap: None,
    };
    let held = router.try_acquire(&req, NOW).unwrap();
    assert_eq!(held.account(), &key("sticky"));
    assert!(held.kept_previous());
    assert_eq!(held.bucket(), PaceBucket::Normal);
    held.abort_unsent();

    // Minor dip into hysteresis band [0.7, 0.8) keeps `sticky` in Normal.
    router.update_snapshot(
        snapshot(
            "sticky",
            OverageBilling::ConfirmedDisabled,
            370,
            WEEK_MS / 2,
            NOW,
        ),
        NOW,
    );
    assert_eq!(router.bucket_of(&key("sticky")), Some(PaceBucket::Normal));

    // Overage stop-loss immediately blocks `sticky` and switches to `richer`.
    router.observe_overage_signal(&key("sticky"), Some(NOW + DAY_MS), NOW);
    let switched = router.try_acquire(&req, NOW).unwrap();
    assert_eq!(switched.account(), &key("richer"));
    assert!(!switched.kept_previous());
}

#[test]
fn pace_config_round_trips_and_rejects_local_overage_billing_self_assertion() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("pace.json");
    let mut cfg = base_config();
    cfg.set_account(key("a"), account_cfg());
    cfg.save(&path).unwrap();
    assert_eq!(PaceConfig::load(&path).unwrap(), cfg);

    // Local config attempting to claim `overageBilling: "confirmed_disabled"` is rejected.
    let smuggled = r#"{
      "accounts": {
        "rt-a": {
          "a": {
            "cycleDurationMs": 604800000,
            "cycleLimit": 1000,
            "overageBilling": "confirmed_disabled",
            "quotaMaxAgeMs": 60000,
            "cooldownMs": 30000,
            "estimatedRequestCost": 100
          }
        }
      }
    }"#;
    std::fs::write(&path, smuggled).unwrap();
    assert!(PaceConfig::load(&path).is_err());

    let mut bad_limit = base_config();
    bad_limit.set_account(
        key("a"),
        AccountPaceConfig {
            cycle_limit: 0,
            ..account_cfg()
        },
    );
    assert!(bad_limit.validate().is_err());

    cfg.buckets.surplus_pace = 0.5;
    cfg.buckets.normal_pace = 0.8;
    assert!(cfg.validate().is_err());
}

#[test]
fn usage_projection_converts_ratio_to_floor_u64_and_stays_overage_unknown() {
    let cfg = account_cfg();
    let mut usage = AccountUsage::Available {
        plan: None,
        email: None,
        display_name: None,
        rate_limited: false,
        windows: vec![
            AccountUsageWindow {
                label: "5h".into(),
                used_ratio: 1.0,
                resets_at: Some("2027-01-15T11:00:00+02:00".into()),
                id: None,
                duration_ms: Some(5 * 3_600_000),
                scope: None,
            },
            AccountUsageWindow {
                label: "weekly".into(),
                used_ratio: 0.2512,
                resets_at: Some("2027-01-20T08:00:00.500Z".into()),
                id: None,
                duration_ms: Some(WEEK_MS),
                scope: None,
            },
        ],
        credits: None,
    };
    let snap = AccountCapacitySnapshot::from_usage(key("a"), &usage, Some(&cfg), NOW);
    assert_eq!(snap.overage_billing, OverageBilling::Unknown);
    assert_eq!(
        snap.quota,
        QuotaKnowledge::Known {
            cycle_remaining: 748,
            cycle_reset_at: match snap.quota {
                QuotaKnowledge::Known { cycle_reset_at, .. } => cycle_reset_at,
                QuotaKnowledge::Unknown => unreachable!(),
            },
            observed_at: NOW,
            max_age_ms: 60_000,
        }
    );
    assert!(matches!(
        snap.short_window,
        ShortWindowState::Throttled { .. }
    ));
    // A generic limit flag must not shorten the explicit reset when no cycle is configured.
    if let AccountUsage::Available { rate_limited, .. } = &mut usage {
        *rate_limited = true;
    }
    let unpaced = AccountCapacitySnapshot::from_usage(key("a"), &usage, None, NOW);
    assert_eq!(unpaced.short_window, snap.short_window);
}

#[test]
fn rate_limits_never_populate_cycle_quota_and_allow_zero_first_requests() {
    let mut cfg = base_config();
    cfg.set_account(key("a"), account_cfg());
    let router = PaceRouter::new(cfg).unwrap();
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

    let projected =
        AccountCapacitySnapshot::from_rate_limits(key("a"), &limits, Some(&account_cfg()), NOW);
    assert_eq!(projected.quota, QuotaKnowledge::Unknown);
    assert_eq!(projected.overage_billing, OverageBilling::Unknown);
    assert_eq!(projected.short_window, ShortWindowState::Clear);

    // RPM/TPM-only evidence yields zero admitted first requests.
    router.observe_rate_limits(&key("a"), &limits, NOW);
    assert_eq!(router.bucket_of(&key("a")), Some(PaceBucket::Blocked));
    let req = RouteRequest {
        class: PaceClass::Required,
        allowed_accounts: vec![key("a")],
        previous_account: None,
        retarget: false,
        allow_overage: None,
        estimated_cost: None,
        hard_cap: None,
    };
    let err = router.try_acquire(&req, NOW).unwrap_err();
    assert_eq!(
        err.rejected.get(&key("a")),
        Some(&CostGateReason::QuotaUnknown)
    );

    // Observing rate limits preserves prior authoritative cycle quota and overage billing while
    // updating only short_window throttling.
    router.update_snapshot(
        snapshot("a", OverageBilling::ConfirmedDisabled, 800, 3 * DAY_MS, NOW),
        NOW,
    );
    let throttled = RateLimits {
        retry_after_seconds: Some(12.5),
        ..limits
    };
    router.observe_rate_limits(&key("a"), &throttled, NOW + 100);
    let err = router.try_acquire(&req, NOW + 1_000).unwrap_err();
    assert_eq!(
        err.rejected.get(&key("a")),
        Some(&CostGateReason::Throttled)
    );
    // Once retry-after expires, the preserved authoritative cycle quota allows admission.
    let admitted = router.try_acquire(&req, NOW + 12_600).unwrap();
    assert_eq!(admitted.account(), &key("a"));
    admitted.abort_unsent();

    // A future `exhausted_until` is also preserved across rate-limit updates.
    router.observe_overage_signal(&key("a"), Some(NOW + DAY_MS), NOW + 200);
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

#[test]
fn stale_out_of_order_and_cross_stop_loss_snapshots_preserve_settlement_and_unknown_holds() {
    let mut cfg = base_config();
    cfg.set_account(key("a"), account_cfg());
    let router = PaceRouter::new(cfg.clone()).unwrap();
    let req = RouteRequest {
        class: PaceClass::Required,
        allowed_accounts: vec![key("a")],
        previous_account: None,
        retarget: false,
        allow_overage: Some(false),
        estimated_cost: None,
        hard_cap: Some(HardCapProof {
            maximum_charge: 120,
            shared_pool_atomic: true,
        }),
    };

    // Reproduce #352: snapshot collected at NOW+1 before settle/stop-loss at NOW+2 arrives late at NOW+3.
    router.update_snapshot(
        snapshot("a", OverageBilling::Enabled, 500, 3 * DAY_MS, NOW),
        NOW,
    );
    let res = router.try_acquire(&req, NOW).unwrap();
    let stale = snapshot("a", OverageBilling::Enabled, 500, 3 * DAY_MS, NOW + 1);
    res.settle(70, NOW + 2);
    router.observe_overage_signal(&key("a"), Some(NOW + 10_000), NOW + 2);
    assert_eq!(
        router
            .try_acquire(&req, NOW + 2)
            .unwrap_err()
            .rejected
            .get(&key("a")),
        Some(&CostGateReason::Exhausted)
    );

    router.update_snapshot(stale, NOW + 3);
    assert_eq!(router.reserved_for(&key("a")), 70);
    assert_eq!(
        router
            .try_acquire(&req, NOW + 4)
            .unwrap_err()
            .rejected
            .get(&key("a")),
        Some(&CostGateReason::Exhausted)
    );

    // After exhausted_until expires without a post-reset probe, pre-reset quota stays invalidated.
    assert_eq!(router.reserved_for(&key("a")), 70);
    assert_eq!(
        router
            .try_acquire(&req, NOW + 10_001)
            .unwrap_err()
            .rejected
            .get(&key("a")),
        Some(&CostGateReason::QuotaUnknown)
    );
    // A fresh post-reset snapshot reconciles the settled hold and admits again.
    router.update_snapshot(
        snapshot("a", OverageBilling::Enabled, 500, 3 * DAY_MS, NOW + 10_001),
        NOW + 10_001,
    );
    assert_eq!(router.reserved_for(&key("a")), 0);
    let post_reset = router.try_acquire(&req, NOW + 10_001).unwrap();
    post_reset.abort_unsent();

    // Stop-loss without reset_at also rejects pre-signal snapshots and accepts strictly newer ones.
    let router2 = PaceRouter::new(cfg.clone()).unwrap();
    router2.update_snapshot(
        snapshot("a", OverageBilling::Enabled, 500, 3 * DAY_MS, NOW),
        NOW,
    );
    let r2 = router2.try_acquire(&req, NOW).unwrap();
    r2.settle(70, NOW + 2);
    router2.observe_overage_signal(&key("a"), None, NOW + 2);
    router2.update_snapshot(
        snapshot("a", OverageBilling::Enabled, 500, 3 * DAY_MS, NOW + 1),
        NOW + 3,
    );
    assert_eq!(router2.reserved_for(&key("a")), 70);
    assert_eq!(
        router2
            .try_acquire(&req, NOW + 4)
            .unwrap_err()
            .rejected
            .get(&key("a")),
        Some(&CostGateReason::QuotaUnknown)
    );
    router2.update_snapshot(
        snapshot("a", OverageBilling::Enabled, 430, 3 * DAY_MS, NOW + 5),
        NOW + 5,
    );
    assert_eq!(router2.reserved_for(&key("a")), 0);

    // Out-of-order and duplicate same-millisecond snapshots never inflate remaining balance.
    router2.update_snapshot(
        snapshot("a", OverageBilling::Enabled, 500, 3 * DAY_MS, NOW + 1),
        NOW + 6,
    );
    router2.update_snapshot(
        snapshot("a", OverageBilling::Enabled, 500, 3 * DAY_MS, NOW + 5),
        NOW + 6,
    );
    // Remaining stays 430 (not 500): holding 270 leaves 160 < 120 + 50.
    let tight_req = RouteRequest {
        hard_cap: Some(HardCapProof {
            maximum_charge: 270,
            shared_pool_atomic: true,
        }),
        ..req.clone()
    };
    let held_270 = router2.try_acquire(&tight_req, NOW + 6).unwrap();
    assert_eq!(
        router2
            .try_acquire(&req, NOW + 6)
            .unwrap_err()
            .rejected
            .get(&key("a")),
        Some(&CostGateReason::BelowMargin)
    );
    held_270.abort_unsent();

    // retain_unknown survives pre-completion snapshots and rate-limit updates at full 120 (not estimate 100).
    let unknown_res = router2.try_acquire(&req, NOW + 6).unwrap();
    unknown_res.retain_unknown(NOW + 8);
    assert_eq!(router2.reserved_for(&key("a")), 120);
    router2.update_snapshot(
        snapshot("a", OverageBilling::Enabled, 430, 3 * DAY_MS, NOW + 7),
        NOW + 9,
    );
    let healthy_limits = RateLimits {
        tokens: Some(RateLimitWindow {
            limit: Some(1_000),
            remaining: Some(900),
            reset_at: None,
            reset_after_seconds: Some(3600.0),
        }),
        ..RateLimits::default()
    };
    router2.observe_rate_limits(&key("a"), &healthy_limits, NOW + 10);
    assert_eq!(router2.reserved_for(&key("a")), 120);
    router2.update_snapshot(
        snapshot("a", OverageBilling::Enabled, 310, 3 * DAY_MS, NOW + 11),
        NOW + 11,
    );
    assert_eq!(router2.reserved_for(&key("a")), 0);
}

#[test]
fn restart_preserves_unconfirmed_and_settled_holds_until_authoritative_reconciliation() {
    const CHILD: &str = "BYOK_PACE_TEST_CHILD_DIR";
    let mut cfg = base_config();
    cfg.set_account(key("a"), account_cfg());
    let req = RouteRequest {
        class: PaceClass::Required,
        allowed_accounts: vec![key("a")],
        previous_account: None,
        retarget: false,
        allow_overage: Some(false),
        estimated_cost: None,
        hard_cap: Some(HardCapProof {
            maximum_charge: 120,
            shared_pool_atomic: true,
        }),
    };

    if let Some(root) = std::env::var_os(CHILD) {
        let reserve = |file: &str| {
            let router =
                PaceRouter::open(cfg.clone(), std::path::Path::new(&root).join(file), NOW).unwrap();
            router.update_snapshot(
                snapshot("a", OverageBilling::Enabled, 260, 3 * DAY_MS, NOW),
                NOW,
            );
            let hold = router.try_acquire(&req, NOW).unwrap();
            assert_eq!(hold.reserved_cost(), 120);
            hold
        };
        drop(reserve("pace-state.json"));
        let _in_flight = reserve("pace-state-crashed.json");
        // Die abruptly without running the in-flight reservation's destructor.
        #[cfg(unix)]
        {
            let target = std::process::id().to_string();
            let status = std::process::Command::new("kill")
                .args(["-KILL", &target])
                .status()
                .unwrap();
            panic!("child unexpectedly survived SIGKILL: {status:?}");
        }
        #[cfg(not(unix))]
        std::process::exit(0);
    }
    let dir = TempDir::new().unwrap();
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "restart_preserves_unconfirmed_and_settled_holds_until_authoritative_reconciliation",
        ])
        .env(CHILD, dir.path())
        .status()
        .unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::process::ExitStatusExt;
        assert_eq!(status.signal(), Some(9), "status={status:?}");
    }
    #[cfg(not(unix))]
    assert!(status.success());
    let state_path = dir.path().join("pace-state.json");
    let crashed_path = dir.path().join("pace-state-crashed.json");
    let crashed = PaceRouter::open(cfg.clone(), &crashed_path, NOW + 5).unwrap();
    let dropped = PaceRouter::open(cfg.clone(), &state_path, NOW + 5).unwrap();
    let healthy_limits = RateLimits {
        requests: Some(RateLimitWindow {
            limit: Some(100),
            remaining: Some(99),
            reset_at: None,
            reset_after_seconds: Some(60.0),
        }),
        ..RateLimits::default()
    };
    for router in [&crashed, &dropped] {
        assert_eq!(router.reserved_for(&key("a")), 120);
        assert_eq!(
            router
                .try_acquire(&req, NOW + 5)
                .unwrap_err()
                .rejected
                .get(&key("a")),
            Some(&CostGateReason::BelowMargin)
        );

        // Neither an in-flight sample delivered late nor RPM/TPM headers reconcile the hold.
        router.update_snapshot(
            snapshot("a", OverageBilling::Enabled, 260, 3 * DAY_MS, NOW + 4),
            NOW + 6,
        );
        router.observe_rate_limits(&key("a"), &healthy_limits, NOW + 6);
        assert_eq!(router.reserved_for(&key("a")), 120);
        assert_eq!(
            router
                .try_acquire(&req, NOW + 6)
                .unwrap_err()
                .rejected
                .get(&key("a")),
            Some(&CostGateReason::BelowMargin)
        );
        router.update_snapshot(
            snapshot("a", OverageBilling::Enabled, 200, 3 * DAY_MS, NOW + 7),
            NOW + 7,
        );
        assert_eq!(router.reserved_for(&key("a")), 0);
        let ok = router.try_acquire(&req, NOW + 7).unwrap();
        ok.abort_unsent();
    }

    // Settled hold and stop-loss deadline persist across restart.
    let settled_path = dir.path().join("pace-state-settled.json");
    let before = PaceRouter::open(cfg.clone(), &settled_path, NOW).unwrap();
    before.update_snapshot(
        snapshot("a", OverageBilling::Enabled, 500, 3 * DAY_MS, NOW),
        NOW,
    );
    let r = before.try_acquire(&req, NOW).unwrap();
    r.settle(70, NOW + 2);
    before.observe_overage_signal(&key("a"), Some(NOW + 20_000), NOW + 2);
    drop(before);

    let after = PaceRouter::open(cfg.clone(), &settled_path, NOW + 3).unwrap();
    after.update_snapshot(
        snapshot("a", OverageBilling::Enabled, 500, 3 * DAY_MS, NOW + 1),
        NOW + 3,
    );
    assert_eq!(after.reserved_for(&key("a")), 70);
    assert_eq!(
        after
            .try_acquire(&req, NOW + 4)
            .unwrap_err()
            .rejected
            .get(&key("a")),
        Some(&CostGateReason::Exhausted)
    );

    // Corrupted state file fails closed.
    let bad_path = dir.path().join("pace-state-bad.json");
    std::fs::write(&bad_path, "{ not json").unwrap();
    assert!(PaceRouter::open(cfg, &bad_path, NOW).is_err());
}

#[test]
fn delayed_sample_taken_in_flight_must_not_clear_implicit_unknown() {
    let mut cfg = base_config();
    cfg.set_account(key("a"), account_cfg());
    let req = RouteRequest {
        class: PaceClass::Required,
        allowed_accounts: vec![key("a")],
        previous_account: None,
        retarget: false,
        allow_overage: Some(false),
        estimated_cost: None,
        hard_cap: Some(HardCapProof {
            maximum_charge: 120,
            shared_pool_atomic: true,
        }),
    };
    for explicit in [true, false] {
        let router = PaceRouter::new(cfg.clone()).unwrap();
        router.update_snapshot(
            snapshot("a", OverageBilling::Enabled, 200, 3 * DAY_MS, NOW),
            NOW,
        );
        let hold = router.try_acquire(&req, NOW).unwrap();
        let delayed = snapshot("a", OverageBilling::Enabled, 200, 3 * DAY_MS, NOW + 1);
        assert!(router.try_acquire(&req, NOW + 2).is_err());
        if explicit {
            hold.retain_unknown(NOW + 3)
        } else {
            drop(hold)
        }
        assert_eq!(router.reserved_for(&key("a")), 120);
        router.update_snapshot(delayed, NOW + 4);
        let held = router.reserved_for(&key("a"));
        let admitted = router.try_acquire(&req, NOW + 5).is_ok();
        assert_eq!((held, admitted), (120, false), "explicit={explicit}");

        // Both routes must accept the very next sample strictly past their own boundary.
        let boundary = if explicit { NOW + 3 } else { NOW + 4 };
        router.update_snapshot(
            snapshot("a", OverageBilling::Enabled, 200, 3 * DAY_MS, boundary),
            NOW + 6,
        );
        assert_eq!(router.reserved_for(&key("a")), 120);
        router.update_snapshot(
            snapshot("a", OverageBilling::Enabled, 200, 3 * DAY_MS, boundary + 1),
            NOW + 7,
        );
        assert_eq!(router.reserved_for(&key("a")), 0);
        router.try_acquire(&req, NOW + 8).unwrap().abort_unsent();
    }
}

#[test]
fn an_existing_in_flight_hold_survives_the_removal_of_spending_caps() {
    let defaults: ClassPacePolicy = serde_json::from_value(serde_json::json!({
        "minPaceRatio": 0.0, "safetyMargin": 0
    }))
    .unwrap();
    assert!(!defaults.allow_overage);
    assert!(!defaults.overage_covers_unknown_billing);
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("pace.json");
    let state = serde_json::json!({
        "version": 1, "nextId": 2,
        "holds": [{"id": 1, "account": key("a"), "entry": {
            "amount": 100, "class": "required", "usesOverageBudget": true,
            "state": {"kind": "active", "reserved_at": NOW}
        }}]
    });
    std::fs::write(&file, state.to_string()).unwrap();
    let router = PaceRouter::open(base_config(), &file, NOW + 1).unwrap();
    assert_eq!(router.reserved_for(&key("a")), 100);
    router.update_snapshot(
        snapshot("a", OverageBilling::Enabled, 900, WEEK_MS, NOW),
        NOW + 2,
    );
    assert_eq!(router.reserved_for(&key("a")), 100);
    router.update_snapshot(
        snapshot("a", OverageBilling::Enabled, 900, WEEK_MS, NOW + 3),
        NOW + 3,
    );
    assert_eq!(router.reserved_for(&key("a")), 0);
}

#[test]
fn eligible_accounts_without_telemetry_are_fallbacks_and_do_not_invent_holds() {
    let mut cfg = base_config();
    for name in ["measured", "unread", "stale"] {
        cfg.set_account(key(name), account_cfg());
    }
    let router = PaceRouter::new(cfg).unwrap();
    let mut unread = AccountCapacitySnapshot::unknown(key("unread"));
    unread.overage_billing = OverageBilling::ConfirmedDisabled;
    router.update_snapshot(unread, NOW);
    router.update_snapshot(
        snapshot(
            "stale",
            OverageBilling::ConfirmedDisabled,
            950,
            DAY_MS,
            NOW - 60_001,
        ),
        NOW,
    );
    router.update_snapshot(
        snapshot(
            "measured",
            OverageBilling::ConfirmedDisabled,
            500,
            WEEK_MS,
            NOW,
        ),
        NOW,
    );
    let mut req = RouteRequest {
        class: PaceClass::Required,
        allowed_accounts: vec![key("unread"), key("measured"), key("stale")],
        previous_account: None,
        retarget: false,
        allow_overage: None,
        estimated_cost: None,
        hard_cap: None,
    };
    let measured = router.try_acquire(&req, NOW).unwrap();
    assert_eq!(measured.account(), &key("measured"));
    measured.abort_unsent();
    router.observe_throttle(&key("measured"), NOW + 5_000, NOW);
    for name in ["unread", "stale"] {
        req.previous_account = Some(key(name));
        let selected = router.try_acquire(&req, NOW + 1).unwrap();
        assert_eq!(selected.account(), &key(name));
        assert_eq!(selected.reserved_cost(), 0);
        selected.retain_unknown(NOW + 2);
        assert_eq!(router.reserved_for(&key(name)), 0);
    }
}

#[test]
fn a_cold_start_needs_permission_for_unknown_billing_and_respects_provider_refusals() {
    let mut cfg = base_config();
    cfg.classes
        .get_mut(&PaceClass::Required)
        .unwrap()
        .overage_covers_unknown_billing = true;
    let router = PaceRouter::new(cfg).unwrap();
    let mut req = RouteRequest {
        class: PaceClass::Required,
        allowed_accounts: vec![key("cold")],
        previous_account: None,
        retarget: false,
        allow_overage: None,
        estimated_cost: None,
        hard_cap: None,
    };
    assert!(router.try_acquire(&req, NOW).is_err());
    req.allow_overage = Some(true);
    router.try_acquire(&req, NOW).unwrap().abort_unsent();
    router.observe_throttle(&key("cold"), NOW + 100, NOW);
    assert_eq!(
        router.try_acquire(&req, NOW + 1).unwrap_err().reason,
        CostGateReason::Throttled
    );
    router.try_acquire(&req, NOW + 100).unwrap().abort_unsent();
    router.update_snapshot(
        snapshot(
            "cold",
            OverageBilling::ConfirmedDisabled,
            0,
            DAY_MS,
            NOW + 101,
        ),
        NOW + 101,
    );
    assert_eq!(
        router.try_acquire(&req, NOW + 70_000).unwrap_err().reason,
        CostGateReason::Exhausted
    );
    router.update_snapshot(AccountCapacitySnapshot::unknown(key("cold")), NOW + 71_000);
    assert_eq!(
        router.try_acquire(&req, NOW + 72_000).unwrap_err().reason,
        CostGateReason::Exhausted
    );
    router
        .try_acquire(&req, NOW + DAY_MS)
        .unwrap()
        .abort_unsent();
}

#[test]
fn a_model_window_does_not_reduce_the_capacity_of_the_whole_account() {
    use byok_runtime::AccountUsageScope;
    for scope in [
        AccountUsageScope::Model { name: "a".into() },
        AccountUsageScope::Models {
            name: "group".into(),
        },
    ] {
        let full = AccountUsageWindow {
            label: "limited".into(),
            used_ratio: 1.0,
            resets_at: Some("2027-01-20T08:00:00Z".into()),
            id: None,
            duration_ms: Some(WEEK_MS),
            scope: Some(scope),
        };
        let usage = AccountUsage::Available {
            plan: None,
            email: None,
            display_name: None,
            rate_limited: false,
            credits: None,
            windows: vec![
                full.clone(),
                AccountUsageWindow {
                    duration_ms: None,
                    ..full.clone()
                },
                AccountUsageWindow {
                    scope: Some(AccountUsageScope::Account),
                    used_ratio: 0.5,
                    ..full
                },
            ],
        };
        let snapshot =
            AccountCapacitySnapshot::from_usage(key("a"), &usage, Some(&account_cfg()), NOW);
        assert!(matches!(
            snapshot.quota,
            QuotaKnowledge::Known {
                cycle_remaining: 500,
                ..
            }
        ));
        assert_eq!(snapshot.short_window, ShortWindowState::Clear);
    }
}

#[test]
fn depleted_account_windows_are_enforced_even_when_not_used_for_cycle_ranking() {
    let window = |used_ratio| AccountUsageWindow {
        label: "week".into(),
        used_ratio,
        resets_at: Some("2027-01-20T08:00:00Z".into()),
        id: None,
        duration_ms: Some(WEEK_MS),
        scope: None,
    };
    for windows in [vec![window(1.1)], vec![window(0.3), window(1.0)]] {
        let usage = AccountUsage::Available {
            plan: None,
            email: None,
            display_name: None,
            rate_limited: false,
            credits: None,
            windows,
        };
        let snap = AccountCapacitySnapshot::from_usage(key("a"), &usage, Some(&account_cfg()), NOW);
        assert!(matches!(snap.short_window, ShortWindowState::Throttled { until } if until > NOW));
    }
}

#[test]
fn a_known_hard_cap_is_reserved_even_without_a_cycle_ranking_config() {
    let router = PaceRouter::new(base_config()).unwrap();
    router.update_snapshot(
        snapshot("a", OverageBilling::Enabled, 150, DAY_MS, NOW),
        NOW,
    );
    let req = RouteRequest {
        class: PaceClass::Required,
        allowed_accounts: vec![key("a")],
        previous_account: None,
        retarget: false,
        allow_overage: None,
        estimated_cost: None,
        hard_cap: Some(HardCapProof {
            maximum_charge: 100,
            shared_pool_atomic: true,
        }),
    };
    let hold = router.try_acquire(&req, NOW).unwrap();
    assert_eq!(router.reserved_for(&key("a")), 100);
    assert_eq!(
        router.try_acquire(&req, NOW).unwrap_err().rejected[&key("a")],
        CostGateReason::BelowMargin
    );
    hold.abort_unsent();
    assert_eq!(router.reserved_for(&key("a")), 0);
}
