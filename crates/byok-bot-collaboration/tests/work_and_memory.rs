//! ADR-0023 (`WorkClass` inheritance and admission) and ADR-0025 (memory provenance anchors,
//! partition isolation, exact-only dedup, dry-run consolidation preview, and CAS rollback).
#![allow(clippy::unwrap_used)]

#[path = "../../byok-store/tests/contract/register.rs"]
mod register;
#[path = "support/stage.rs"]
mod stage;
mod support;

use byok_bot_collaboration::dream::{
    CompiledConsolidation, DistilledMemoryCandidate, Dream, Night, Nightly, PlannedMemoryWrite,
    VerbatimResidentCompaction, compile_consolidation_plan, preview_consolidation,
};
use byok_bot_collaboration::routine::New as NewRoutine;
use byok_bot_collaboration::rules::*;
use byok_bot_collaboration::{BotId, CardId, PersonId, QuestionId, ThreadId, TurnId};
use byok_host::schedule::Schedule;
use byok_kernel::{InstallationId, RunId, TenantId};
use serde_json::json;
use sha2::{Digest as _, Sha256};
use stage::{Stage, bot, main_thread, owner, tenant};
use std::collections::BTreeMap;

const NOW: u64 = 1_767_225_600_000;
const HOUR: u64 = 60 * 60 * 1000;
const DAY: u64 = 24 * HOUR;

fn tid(id: &str) -> ThreadId {
    ThreadId::new(id).unwrap()
}

fn turn_id(id: &str) -> TurnId {
    TurnId::new(id).unwrap()
}

fn title(s: &str) -> Title {
    Title::new(s).unwrap()
}

fn sha256(bytes: &[u8]) -> [u8; 32] {
    Sha256::digest(bytes).into()
}

fn partition(scope: MemoryScope) -> MemoryPartition {
    MemoryPartition {
        tenant: tenant(),
        bot_id: bot(),
        scope,
    }
}

fn confirmation(
    scope: MemoryScope,
    text: &str,
    anchor: &MemoryOriginAnchor,
) -> PromotionConfirmation {
    PromotionConfirmation {
        by: owner(),
        partition: partition(scope),
        text_sha256: sha256(text.as_bytes()),
        anchor: anchor.clone(),
    }
}

fn create_bot() -> (Bot, Thread) {
    let Decision::Commit { rows, .. } = decide(
        Command::CreateBot {
            bot: bot(),
            main: main_thread(),
            title: title("Main"),
        },
        NOW,
    )
    .unwrap() else {
        panic!("expected commit");
    };
    let mut b = None;
    let mut t = None;
    for row in rows {
        if let Row::Bot(row) = row {
            b = Some(row);
        } else if let Row::Thread(row) = row {
            t = Some(row);
        }
    }
    (b.unwrap(), t.unwrap())
}

fn open_worker(b: &Bot, id: &str) -> Thread {
    let Decision::Commit { rows, .. } = decide(
        Command::OpenThread {
            bot: b,
            id: tid(id),
            routine: false,
            title: title("Worker"),
            provider: Some("fast".into()),
            availability: ProviderAvailability::Available,
        },
        NOW,
    )
    .unwrap() else {
        panic!("expected commit");
    };
    rows.into_iter()
        .find_map(|row| {
            if let Row::Thread(thread) = row {
                Some(thread)
            } else {
                None
            }
        })
        .unwrap()
}

fn start_turn(b: &Bot, thread: &Thread, root: &Root, run: &str) -> (Thread, Slots, Slots) {
    let workers = Slots::new(SlotsOf::Bot(b.id().clone()));
    let device = Slots::new(SlotsOf::Device(InstallationId::new("dev").unwrap()));
    let next = thread.next().unwrap();
    let Decision::Commit { rows, .. } = decide(
        Command::Start {
            bot: b,
            thread,
            root,
            turn: next.turn.clone(),
            run: RunId::new(run).unwrap(),
            setup: Setup {
                provider: "fast".into(),
                runtime: "rt".into(),
                account: Account::Default,
                opening: "open-1".into(),
                can_resume: true,
            },
            replaces: None,
            room: Room {
                workers: &workers,
                device: &device,
                device_limit: 2,
                home_taken: false,
            },
            limits: &Limits::DEFAULT,
        },
        NOW,
    )
    .unwrap() else {
        panic!("expected commit");
    };
    let mut next_thread = None;
    let mut next_workers = workers;
    let mut next_device = device;
    for row in rows {
        if let Row::Thread(t) = row {
            next_thread = Some(t);
        } else if let Row::Slots(s) = row {
            if matches!(s.of(), SlotsOf::Bot(_)) {
                next_workers = s;
            } else {
                next_device = s;
            }
        }
    }
    (next_thread.unwrap(), next_workers, next_device)
}

fn extract_turn_root(rows: &[Row], id: &str) -> (Thread, Turn, Root) {
    let mut thread = None;
    let mut turn = None;
    let mut root = None;
    for row in rows {
        if let Row::Thread(t) = row {
            thread = Some(t.clone());
        } else if let Row::Turn(t) = row
            && t.id.as_str() == id
        {
            turn = Some(t.clone());
        } else if let Row::Root(r) = row
            && r.id().as_str() == id
        {
            root = Some(r.clone());
        }
    }
    (thread.unwrap(), turn.unwrap(), root.unwrap())
}

#[test]
fn work_class_inheritance_matrix_keeps_lane_background_and_caps_escalation() {
    let (b, main) = create_bot();
    let existing = open_worker(&b, "w-existing");

    // 1. Owner turn starts as Required / Foreground.
    let Decision::Commit { rows, .. } = decide(
        Command::Send {
            bot: &b,
            thread: &main,
            joinable: None,
            new: turn_id("t-owner"),
            sender: "owner".into(),
            audience: Audience::DirectOwner,
            message: Message {
                id: "m1".into(),
                text: "Ship the report".into(),
                quoted: Vec::new(),
                images: Vec::new(),
                received_at: NOW,
            },
            coalesce: None,
        },
        NOW,
    )
    .unwrap() else {
        panic!("expected commit");
    };
    let (main, owner_turn, owner_root) = extract_turn_root(&rows, "t-owner");
    assert_eq!(owner_turn.work_class, WorkClass::Required);
    assert_eq!(owner_root.work_class(), WorkClass::Required);
    assert_eq!(main.queue()[0].lane, Lane::Foreground);

    // End the Required main turn with default-inherit and explicit-downgrade deeds.
    let (main_running, workers, device) = start_turn(&b, &main, &owner_root, "r-owner");
    let providers = ["fast".to_owned()];
    let reach = Reach {
        threads: std::slice::from_ref(&existing),
        reacted: &[],
        routines: &[],
        open_routines: None,
        active: 0,
        providers: &providers,
        replaces: None,
        limits: &Limits::DEFAULT,
    };
    let deeds = vec![
        Deed::Open {
            thread: tid("w-inherit"),
            turn: turn_id("t-open-inherit"),
            title: title("Inherit"),
            provider: "fast".into(),
            reason: "needed".into(),
            request: "do work".into(),
            work_class: None,
        },
        Deed::Open {
            thread: tid("w-backlog"),
            turn: turn_id("t-open-backlog"),
            title: title("Backlog"),
            provider: "fast".into(),
            reason: "optional".into(),
            request: "index".into(),
            work_class: Some(WorkClass::Backlog),
        },
        Deed::Message {
            thread: tid("w-existing"),
            turn: turn_id("t-msg-inherit"),
            text: "follow up".into(),
            work_class: None,
        },
        Deed::Forward {
            thread: tid("w-existing"),
            turn: turn_id("t-fwd-verify"),
            message: "m1".into(),
            note: None,
            work_class: Some(WorkClass::Verification),
        },
    ];
    let Decision::Commit { rows, .. } = decide(
        Command::End {
            bot: &b,
            thread: &main_running,
            root: &owner_root,
            workers: &workers,
            device: &device,
            run: RunId::new("r-owner").unwrap(),
            turn: &owner_turn,
            owner: &owner(),
            rules: &[],
            reach: &reach,
            report: Report::Ended {
                outcome: Outcome::Succeeded {
                    note: None,
                    asks: Vec::new(),
                    deeds,
                    working_state: None,
                },
                session: Some("s1".into()),
                used: None,
                memory_changed: Vec::new(),
            },
        },
        NOW + 1,
    )
    .unwrap() else {
        panic!("expected commit");
    };
    let turns: BTreeMap<String, Turn> = rows
        .iter()
        .filter_map(|row| {
            if let Row::Turn(t) = row {
                Some((t.id.to_string(), t.clone()))
            } else {
                None
            }
        })
        .collect();
    let w_inherit = rows
        .iter()
        .find_map(|row| {
            if let Row::Thread(t) = row
                && t.id().as_str() == "w-inherit"
            {
                Some(t.clone())
            } else {
                None
            }
        })
        .unwrap();
    // Main-thread delegation keeps Lane::Background while retaining WorkClass::Required.
    assert_eq!(w_inherit.queue()[0].lane, Lane::Background);
    assert_eq!(turns["t-open-inherit"].work_class, WorkClass::Required);
    assert_eq!(turns["t-open-backlog"].work_class, WorkClass::Backlog);
    assert_eq!(turns["t-msg-inherit"].work_class, WorkClass::Required);
    assert_eq!(turns["t-fwd-verify"].work_class, WorkClass::Verification);

    // 2. Maintenance parent cannot escalate child deeds to Required or Verification.
    let (_, fresh_main) = create_bot();
    let Decision::Commit { rows, .. } = decide(
        Command::Trigger {
            bot: &b,
            thread: &fresh_main,
            new: turn_id("t-event"),
            request: "nightly check".into(),
            authority: Authority::Owner,
            audience: Audience::DirectOwner,
            work_class: event_work_class(None),
        },
        NOW,
    )
    .unwrap() else {
        panic!("expected commit");
    };
    let (ev_main, ev_turn, ev_root) = extract_turn_root(&rows, "t-event");
    assert_eq!(ev_turn.work_class, WorkClass::Maintenance);
    assert_eq!(ev_root.work_class(), WorkClass::Maintenance);
    let (ev_running, workers, device) = start_turn(&b, &ev_main, &ev_root, "r-event");
    let escalate_deeds = vec![
        Deed::Open {
            thread: tid("w-escalate"),
            turn: turn_id("t-esc-open"),
            title: title("Escalate"),
            provider: "fast".into(),
            reason: "try".into(),
            request: "sneaky".into(),
            work_class: Some(WorkClass::Required),
        },
        Deed::Message {
            thread: tid("w-existing"),
            turn: turn_id("t-esc-msg"),
            text: "try".into(),
            work_class: Some(WorkClass::Verification),
        },
    ];
    let Decision::Commit { rows, .. } = decide(
        Command::End {
            bot: &b,
            thread: &ev_running,
            root: &ev_root,
            workers: &workers,
            device: &device,
            run: RunId::new("r-event").unwrap(),
            turn: &ev_turn,
            owner: &owner(),
            rules: &[],
            reach: &reach,
            report: Report::Ended {
                outcome: Outcome::Succeeded {
                    note: None,
                    asks: Vec::new(),
                    deeds: escalate_deeds,
                    working_state: None,
                },
                session: Some("s2".into()),
                used: None,
                memory_changed: Vec::new(),
            },
        },
        NOW + 1,
    )
    .unwrap() else {
        panic!("expected commit");
    };
    for id in ["t-esc-open", "t-esc-msg"] {
        let child = rows
            .iter()
            .find_map(|row| {
                if let Row::Turn(t) = row
                    && t.id.as_str() == id
                {
                    Some(t)
                } else {
                    None
                }
            })
            .unwrap();
        assert_eq!(child.work_class, WorkClass::Maintenance, "{id}");
    }

    // 3. Continue, Source::Reports, Source::Answer, Source::Action, and Dream preserve rules.
    let worker_ver = open_worker(&b, "w-verify");
    let Decision::Commit { rows, .. } = decide(
        Command::Trigger {
            bot: &b,
            thread: &worker_ver,
            new: turn_id("t-ver"),
            request: "verify".into(),
            authority: Authority::Owner,
            audience: Audience::DirectOwner,
            work_class: WorkClass::Verification,
        },
        NOW,
    )
    .unwrap() else {
        panic!("expected commit");
    };
    let (w_ver, ver_turn, ver_root) = extract_turn_root(&rows, "t-ver");
    let (w_ver_running, workers, device) = start_turn(&b, &w_ver, &ver_root, "r-ver");
    let Decision::Commit { rows, .. } = decide(
        Command::End {
            bot: &b,
            thread: &w_ver_running,
            root: &ver_root,
            workers: &workers,
            device: &device,
            run: RunId::new("r-ver").unwrap(),
            turn: &ver_turn,
            owner: &owner(),
            rules: &[],
            reach: &reach,
            report: Report::Ended {
                outcome: Outcome::Succeeded {
                    note: None,
                    asks: vec![NewAsk::Question {
                        id: QuestionId::new("q-ver").unwrap(),
                        text: "Proceed?".into(),
                        answers: Answers::Text,
                    }],
                    deeds: vec![Deed::Continue {
                        turn: turn_id("t-cont"),
                        request: "step 2".into(),
                    }],
                    working_state: None,
                },
                session: Some("s3".into()),
                used: None,
                memory_changed: Vec::new(),
            },
        },
        NOW + 1,
    )
    .unwrap() else {
        panic!("expected commit");
    };
    let cont_turn = rows
        .iter()
        .find_map(|row| {
            if let Row::Turn(t) = row
                && t.id.as_str() == "t-cont"
            {
                Some(t.clone())
            } else {
                None
            }
        })
        .unwrap();
    let q_row = rows
        .iter()
        .find_map(|row| {
            if let Row::Question(q) = row {
                Some(q.clone())
            } else {
                None
            }
        })
        .unwrap();
    let w_after_q = rows
        .iter()
        .find_map(|row| {
            if let Row::Thread(t) = row {
                Some(t.clone())
            } else {
                None
            }
        })
        .unwrap();
    assert_eq!(cont_turn.work_class, WorkClass::Verification);
    assert_eq!(q_row.about.work_class, WorkClass::Verification);
    let Decision::Commit { rows, .. } = decide(
        Command::Question {
            bot: &b,
            thread: &w_after_q,
            question: &q_row,
            new: turn_id("t-ans"),
            step: OnQuestion::Answer {
                by: owner(),
                answer: "yes".into(),
                end: None,
            },
        },
        NOW + 2,
    )
    .unwrap() else {
        panic!("expected commit");
    };
    let (_, ans_turn, ans_root) = extract_turn_root(&rows, "t-ans");
    assert_eq!(ans_turn.work_class, WorkClass::Verification);
    assert_eq!(ans_root.work_class(), WorkClass::Verification);

    // Source::Action inherits card.about.work_class (Verification).
    let card = Card {
        id: CardId::new("c-ver").unwrap(),
        about: q_row.about.clone(),
        digest: "d".into(),
        proposal: Proposal::Action(Action {
            kind: Kind {
                action: "mail/send".into(),
                contract: "v1".into(),
                repeatable: true,
            },
            target: Target::Connection {
                id: "c1".into(),
                label: "Work Mail".into(),
            },
            summary: "send".into(),
            draft: "{}".into(),
        }),
    };
    let mut w_card = w_after_q.clone();
    let Decision::Commit { rows, .. } = decide(
        Command::End {
            bot: &b,
            thread: &start_turn(&b, &w_card, &ver_root, "r-card").0,
            root: &ver_root,
            workers: &workers,
            device: &device,
            run: RunId::new("r-card").unwrap(),
            turn: &cont_turn,
            owner: &owner(),
            rules: &[],
            reach: &reach,
            report: Report::Ended {
                outcome: Outcome::Succeeded {
                    note: None,
                    asks: vec![NewAsk::Action {
                        id: card.id.clone(),
                        digest: "d".into(),
                        action: match card.proposal.clone() {
                            Proposal::Action(action) => action,
                            Proposal::Rule { .. } => unreachable!(),
                        },
                    }],
                    deeds: Vec::new(),
                    working_state: None,
                },
                session: Some("s3".into()),
                used: None,
                memory_changed: Vec::new(),
            },
        },
        NOW + 3,
    )
    .unwrap() else {
        panic!("expected commit");
    };
    w_card = rows
        .iter()
        .find_map(|row| {
            if let Row::Thread(t) = row {
                Some(t.clone())
            } else {
                None
            }
        })
        .unwrap();
    let Decision::Commit { rows, .. } = decide(
        Command::Card {
            bot: &b,
            thread: &w_card,
            card: &card,
            root: None,
            new: turn_id("t-act-end"),
            step: OnCard::Decide {
                by: owner(),
                shown: "d".into(),
                verdict: Verdict::Reject,
                rule: None,
                end: None,
            },
        },
        NOW + 4,
    )
    .unwrap() else {
        panic!("expected commit");
    };
    let act_turn = rows
        .iter()
        .find_map(|row| {
            if let Row::Turn(t) = row
                && t.id.as_str() == "t-act-end"
            {
                Some(t)
            } else {
                None
            }
        })
        .unwrap();
    assert_eq!(act_turn.work_class, WorkClass::Verification);

    // Source::Reports keeps root.work_class (Required).
    let (w_rep, w_rep_turn, w_rep_root) = rows_thread(&b, &fresh_main, &existing, &reach);
    let (w_rep_run, workers2, device2) = start_turn(&b, &w_rep, &w_rep_root, "r-rep-child");
    let Decision::Commit { rows, .. } = decide(
        Command::End {
            bot: &b,
            thread: &w_rep_run,
            root: &w_rep_root,
            workers: &workers2,
            device: &device2,
            run: RunId::new("r-rep-child").unwrap(),
            turn: &w_rep_turn,
            owner: &owner(),
            rules: &[],
            reach: &reach,
            report: Report::Ended {
                outcome: Outcome::Succeeded {
                    note: None,
                    asks: Vec::new(),
                    deeds: Vec::new(),
                    working_state: None,
                },
                session: Some("s4".into()),
                used: None,
                memory_changed: Vec::new(),
            },
        },
        NOW + 5,
    )
    .unwrap() else {
        panic!("expected commit");
    };
    let rep_root = rows
        .iter()
        .find_map(|row| {
            if let Row::Root(r) = row {
                Some(r.clone())
            } else {
                None
            }
        })
        .unwrap();
    let Decision::Commit { rows, .. } = decide(
        Command::Report {
            bot: &b,
            main: &fresh_main,
            root: &rep_root,
            waiting: None,
            new: turn_id("t-reports"),
            limits: &Limits::DEFAULT,
        },
        NOW + 5 + REPORT_MS,
    )
    .unwrap() else {
        panic!("expected commit");
    };
    let rep_turn = rows
        .iter()
        .find_map(|row| {
            if let Row::Turn(t) = row
                && t.id.as_str() == "t-reports"
            {
                Some(t)
            } else {
                None
            }
        })
        .unwrap();
    assert_eq!(rep_turn.work_class, WorkClass::Required);

    // Dream is always Maintenance.
    let Decision::Commit { rows, .. } = decide(
        Command::Dream {
            bot: &b,
            thread: &fresh_main,
            new: turn_id("t-dream"),
            request: "consolidate".into(),
        },
        NOW,
    )
    .unwrap() else {
        panic!("expected commit");
    };
    let (_, dream_turn, dream_root) = extract_turn_root(&rows, "t-dream");
    assert_eq!(dream_turn.work_class, WorkClass::Maintenance);
    assert_eq!(dream_root.work_class(), WorkClass::Maintenance);

    // Legacy JSON without `work_class` defaults safely by source / Maintenance for Routine.
    let legacy_event: Turn = serde_json::from_value(json!({
        "id": "le", "thread": "main", "root": "le", "ordinal": 1,
        "authority": "owner", "source": { "from": "event", "request": "ping" }
    }))
    .unwrap();
    assert_eq!(legacy_event.work_class, WorkClass::Maintenance);
    let legacy_owner: Turn = serde_json::from_value(json!({
        "id": "lo", "thread": "main", "root": "lo", "ordinal": 1,
        "authority": "owner",
        "source": { "from": "owner", "sender": "owner", "messages": [] }
    }))
    .unwrap();
    assert_eq!(legacy_owner.work_class, WorkClass::Required);
    let legacy_dream: Turn = serde_json::from_value(json!({
        "id": "ld", "thread": "main", "root": "ld", "ordinal": 1,
        "authority": "bot", "source": { "from": "dream", "request": "sleep" }
    }))
    .unwrap();
    assert_eq!(legacy_dream.work_class, WorkClass::Maintenance);
    let legacy_routine: Routine = serde_json::from_value(json!({
        "id": "r-old", "bot": "bot", "created_at": 0, "lifecycle": "active",
        "schedule": { "minute": 0, "hour": 9, "tz": "UTC" },
        "prompt": "Report", "authority": "owner", "next": null, "last": null
    }))
    .unwrap();
    assert_eq!(legacy_routine.work_class, WorkClass::Maintenance);
}

fn rows_thread(
    b: &Bot,
    main: &Thread,
    existing: &Thread,
    reach: &Reach<'_>,
) -> (Thread, Turn, Root) {
    let Decision::Commit { rows, .. } = decide(
        Command::Send {
            bot: b,
            thread: main,
            joinable: None,
            new: turn_id("t-parent-rep"),
            sender: "owner".into(),
            audience: Audience::DirectOwner,
            message: Message {
                id: "mp".into(),
                text: "delegate".into(),
                quoted: Vec::new(),
                images: Vec::new(),
                received_at: NOW,
            },
            coalesce: None,
        },
        NOW,
    )
    .unwrap() else {
        panic!("expected commit");
    };
    let (m, parent_turn, parent_root) = extract_turn_root(&rows, "t-parent-rep");
    let (m_run, workers, device) = start_turn(b, &m, &parent_root, "r-parent-rep");
    let Decision::Commit { rows, .. } = decide(
        Command::End {
            bot: b,
            thread: &m_run,
            root: &parent_root,
            workers: &workers,
            device: &device,
            run: RunId::new("r-parent-rep").unwrap(),
            turn: &parent_turn,
            owner: &owner(),
            rules: &[],
            reach,
            report: Report::Ended {
                outcome: Outcome::Succeeded {
                    note: None,
                    asks: Vec::new(),
                    deeds: vec![Deed::Message {
                        thread: existing.id().clone(),
                        turn: turn_id("t-child-rep"),
                        text: "work".into(),
                        work_class: None,
                    }],
                    working_state: None,
                },
                session: Some("sp".into()),
                used: None,
                memory_changed: Vec::new(),
            },
        },
        NOW + 1,
    )
    .unwrap() else {
        panic!("expected commit");
    };
    let t = rows
        .iter()
        .find_map(|row| {
            if let Row::Thread(t) = row
                && t.id() == existing.id()
            {
                Some(t.clone())
            } else {
                None
            }
        })
        .unwrap();
    let child_turn = rows
        .iter()
        .find_map(|row| {
            if let Row::Turn(turn) = row
                && turn.id.as_str() == "t-child-rep"
            {
                Some(turn.clone())
            } else {
                None
            }
        })
        .unwrap();
    (t, child_turn, parent_root)
}

#[test]
fn admission_predicates_and_dream_opt_in() {
    let (b, main) = create_bot();
    let Decision::Commit { rows, .. } = decide(
        Command::Dream {
            bot: &b,
            thread: &main,
            new: turn_id("t-dream-adm"),
            request: "sleep".into(),
        },
        NOW,
    )
    .unwrap() else {
        panic!("expected commit");
    };
    let (main, dream_turn, dream_root) = extract_turn_root(&rows, "t-dream-adm");
    let dream = Dream::off(b.id().clone());
    assert!(!dream.is_enabled());
    assert_eq!(dream.come(NOW + DAY), None);

    let base = AdmissionInput {
        bot: &b,
        thread: &main,
        turn: &dream_turn,
        root: &dream_root,
        limits: &Limits::DEFAULT,
        now: NOW,
        dream_enabled: false,
        product_authorized: true,
        turn_active: true,
        min_class: None,
    };
    let denied_dream = check_admission(base);
    assert!(!denied_dream.is_admitted());
    assert_eq!(
        denied_dream.denial,
        Some(AdmissionDenial::Authorization(AuthDenial::DreamDisabled))
    );
    assert!(denied_dream.necessary && denied_dream.within_budget);

    let ok = check_admission(AdmissionInput {
        dream_enabled: true,
        ..base
    });
    assert!(ok.is_admitted());
    assert_eq!(ok.work_class, WorkClass::Maintenance);

    let below_min = check_admission(AdmissionInput {
        dream_enabled: true,
        min_class: Some(WorkClass::Verification),
        ..base
    });
    assert_eq!(
        below_min.denial,
        Some(AdmissionDenial::Necessity(NecessityDenial::BelowMinClass))
    );
    assert!(below_min.authorized && !below_min.necessary && below_min.within_budget);

    let exhausted_limits = Limits {
        ms: Limits::DEFAULT.ms,
        tokens: Some(0),
    };
    let no_budget = check_admission(AdmissionInput {
        dream_enabled: true,
        limits: &exhausted_limits,
        ..base
    });
    assert_eq!(no_budget.denial, Some(AdmissionDenial::RootBudgetExhausted));
    assert!(no_budget.authorized && no_budget.necessary && !no_budget.within_budget);

    let Decision::Commit { rows, .. } = decide(
        Command::SetStanding {
            bot: &b,
            standing: Standing::Suspended,
        },
        NOW,
    )
    .unwrap() else {
        panic!("expected commit");
    };
    let suspended = rows
        .into_iter()
        .find_map(|r| {
            if let Row::Bot(bot) = r {
                Some(bot)
            } else {
                None
            }
        })
        .unwrap();
    let suspended_adm = check_admission(AdmissionInput {
        bot: &suspended,
        dream_enabled: true,
        ..base
    });
    assert_eq!(
        suspended_adm.denial,
        Some(AdmissionDenial::Authorization(AuthDenial::BotSuspended))
    );
}

#[tokio::test]
async fn routine_owner_authority_event_cannot_impersonate_real_owner_anchor() {
    let stage = Stage::new(NOW).await;
    let schedule: Schedule =
        serde_json::from_value(json!({"minute": 0, "hour": 12, "tz": "UTC"})).unwrap();
    stage
        .routines()
        .create(
            &tenant(),
            &owner(),
            &NewRoutine {
                id: tid("r-auth"),
                bot: bot(),
                schedule,
                prompt: Prompt::new("Daily summary").unwrap(),
                work_class: None,
            },
            NOW,
        )
        .await
        .unwrap();
    let stored_routine = stage
        .routines()
        .get(&tenant(), &tid("r-auth"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored_routine.work_class, WorkClass::Maintenance);

    stage.set(NOW + 12 * HOUR);
    let failed = stage.routines().advance(NOW + 12 * HOUR).await.unwrap();
    assert!(failed.is_empty(), "{failed:?}");
    let last = stage
        .routines()
        .get(&tenant(), &tid("r-auth"))
        .await
        .unwrap()
        .unwrap()
        .last
        .unwrap();
    let Became::Turn {
        turn: event_tid, ..
    } = last.became
    else {
        panic!("{last:?}");
    };
    let event_turn = stage.turn(&event_tid).await;
    // Matches routine.rs:309: Event carries Authority::Owner, yet MUST NOT pass origin verification.
    assert_eq!(event_turn.authority, Authority::Owner);
    assert!(matches!(event_turn.source, Source::Event { .. }));
    assert_eq!(event_turn.work_class, WorkClass::Maintenance);

    assert_eq!(
        build_owner_anchor(tenant(), bot(), &event_turn, "m1", 0, 5),
        Err(AnchorError::NotOwnerSource)
    );
    let forged = MemoryOriginAnchor {
        tenant: tenant(),
        bot_id: bot(),
        thread_id: event_turn.thread.clone(),
        turn_id: event_turn.id.clone(),
        message_id: "m1".into(),
        sender: "owner".into(),
        origin: VerifiedOrigin::RealOwnerMessage,
        verbatim_quote: "Daily".into(),
        quote_start: 0,
        quote_end: 5,
        message_sha256: sha256(b"Daily summary"),
        recorded_at: NOW,
    };
    assert_eq!(
        verify_owner_anchor(&forged, &tenant(), &bot(), &event_turn),
        Err(AnchorError::NotOwnerSource)
    );
    assert_eq!(
        origin_of(Some(&forged), &tenant(), &bot(), &event_turn),
        VerifiedOrigin::NonOwnerOrQuoted
    );
    assert!(matches!(
        can_promote(
            &partition(MemoryScope::Global),
            "Daily",
            Some(&forged),
            &event_turn,
            &owner(),
            Some(&confirmation(MemoryScope::Global, "Daily", &forged)),
        ),
        PromotionDecision::UnverifiedCandidate(_)
    ));
}

#[test]
fn owner_anchor_rejects_quoted_text_and_tampering_and_accepts_verbatim_utf8_quote() {
    let text = "请记住：不要自动发布".to_owned();
    let quote = "不要自动发布";
    let start = text.find(quote).unwrap();
    let end = start + quote.len();
    let turn = Turn {
        id: turn_id("t-own"),
        thread: main_thread(),
        root: turn_id("t-own"),
        ordinal: 1,
        authority: Authority::Owner,
        audience: Audience::DirectOwner,
        work_class: WorkClass::Required,
        source: Source::Owner {
            sender: "owner".into(),
            messages: vec![Message {
                id: "m1".into(),
                text: text.clone(),
                quoted: vec!["允许自动发布".into()],
                images: Vec::new(),
                received_at: NOW + 42,
            }],
        },
    };

    // Invalid UTF-8 boundary inside Chinese text is rejected.
    assert_eq!(
        build_owner_anchor(tenant(), bot(), &turn, "m1", start + 1, end),
        Err(AnchorError::InvalidQuoteRange)
    );

    let anchor = build_owner_anchor(tenant(), bot(), &turn, "m1", start, end).unwrap();
    assert_eq!(anchor.verbatim_quote, quote);
    assert_eq!(anchor.origin, VerifiedOrigin::RealOwnerMessage);
    assert_eq!(
        verify_owner_anchor(&anchor, &tenant(), &bot(), &turn),
        Ok(())
    );
    assert_eq!(
        origin_of(Some(&anchor), &tenant(), &bot(), &turn),
        VerifiedOrigin::RealOwnerMessage
    );

    // Quote text coming from `message.quoted` instead of `message.text` fails verification.
    let quoted_spoof = MemoryOriginAnchor {
        verbatim_quote: "允许自动发布".into(),
        ..anchor.clone()
    };
    assert_eq!(
        verify_owner_anchor(&quoted_spoof, &tenant(), &bot(), &turn),
        Err(AnchorError::QuoteMismatch)
    );
    assert_eq!(
        origin_of(Some(&quoted_spoof), &tenant(), &bot(), &turn),
        VerifiedOrigin::NonOwnerOrQuoted
    );

    // Digest, timestamp, origin, and tenant/bot mismatches all fail closed.
    let mut bad_sha = anchor.clone();
    bad_sha.message_sha256[0] ^= 0xff;
    assert_eq!(
        verify_owner_anchor(&bad_sha, &tenant(), &bot(), &turn),
        Err(AnchorError::MessageDigestMismatch)
    );
    let bad_ts = MemoryOriginAnchor {
        recorded_at: NOW,
        ..anchor.clone()
    };
    assert_eq!(
        verify_owner_anchor(&bad_ts, &tenant(), &bot(), &turn),
        Err(AnchorError::TimestampMismatch)
    );
    let bad_origin = MemoryOriginAnchor {
        origin: VerifiedOrigin::NonOwnerOrQuoted,
        ..anchor.clone()
    };
    assert_eq!(
        verify_owner_anchor(&bad_origin, &tenant(), &bot(), &turn),
        Err(AnchorError::NotRealOwnerOrigin)
    );
    let other_bot = BotId::new("other").unwrap();
    assert_eq!(
        verify_owner_anchor(&anchor, &tenant(), &other_bot, &turn),
        Err(AnchorError::IdentityMismatch)
    );
}

/// Every scope, every kind of anchor and every way in which a confirmation can be about something
/// else. The quote "allow automatic release" stands in a message that says the opposite.
#[test]
fn nothing_is_promoted_without_the_confirmation_of_the_owner_for_this_very_entry() {
    let message = "不允许自动发布";
    let quote = "允许自动发布";
    let turn = Turn {
        id: turn_id("t-own"),
        thread: main_thread(),
        root: turn_id("t-own"),
        ordinal: 1,
        authority: Authority::Owner,
        audience: Audience::DirectOwner,
        work_class: WorkClass::Required,
        source: Source::Owner {
            sender: "owner".into(),
            messages: vec![Message {
                id: "m1".into(),
                text: message.into(),
                quoted: Vec::new(),
                images: Vec::new(),
                received_at: NOW,
            }],
        },
    };
    let start = message.find(quote).unwrap();
    let anchor = build_owner_anchor(tenant(), bot(), &turn, "m1", start, message.len()).unwrap();
    let forged = MemoryOriginAnchor {
        recorded_at: NOW + 1,
        ..anchor.clone()
    };
    let mut other_turn = turn.clone();
    other_turn.id = turn_id("t-other");
    other_turn.root = turn_id("t-other");
    other_turn.thread = tid("other");
    let Source::Owner { messages, .. } = &mut other_turn.source else {
        panic!("the owner wrote it");
    };
    messages[0].id = "m2".into();
    let whole_message = build_owner_anchor(tenant(), bot(), &turn, "m1", 0, message.len()).unwrap();
    let elsewhere_said =
        build_owner_anchor(tenant(), bot(), &other_turn, "m2", start, message.len()).unwrap();
    let scopes = [
        MemoryScope::Global,
        MemoryScope::project("repo-a").unwrap(),
        MemoryScope::ThreadLocal {
            thread_id: main_thread(),
        },
    ];
    for scope in &scopes {
        for (given_anchor, is_verified) in
            [(Some(&anchor), true), (Some(&forged), false), (None, false)]
        {
            let decide = |text: &str, confirmation: Option<&PromotionConfirmation>| {
                let partition = partition(scope.clone());
                can_promote(
                    &partition,
                    text,
                    given_anchor,
                    &turn,
                    &owner(),
                    confirmation,
                )
            };
            let is_durable = !matches!(scope, MemoryScope::ThreadLocal { .. });
            let good = confirmation(scope.clone(), quote, &anchor);
            assert!(matches!(
                decide(" ", Some(&confirmation(scope.clone(), " ", &anchor))),
                PromotionDecision::UnverifiedCandidate(_)
            ));
            if !is_verified || !is_durable {
                for confirmation in [None, Some(&good)] {
                    assert!(matches!(
                        decide(quote, confirmation),
                        PromotionDecision::UnverifiedCandidate(_)
                    ));
                }
                continue;
            }

            assert_eq!(decide(quote, None), PromotionDecision::NeedsConfirmation);
            assert_eq!(decide(quote, Some(&good)), PromotionDecision::Confirmed);
            // It was changed after the owner had seen it.
            assert_eq!(
                decide("允许自动发布。", Some(&good)),
                PromotionDecision::NeedsConfirmation
            );
            let mut others = vec![
                PromotionConfirmation {
                    by: PersonId::new("guest").unwrap(),
                    ..good.clone()
                },
                PromotionConfirmation {
                    partition: MemoryPartition {
                        bot_id: BotId::new("other").unwrap(),
                        ..partition(scope.clone())
                    },
                    ..good.clone()
                },
            ];
            let elsewhere = scopes.iter().filter(|other| *other != scope);
            others.extend(elsewhere.map(|other| confirmation(other.clone(), quote, &anchor)));
            // The same words in another message, for which the owner has not been asked.
            others.push(confirmation(scope.clone(), quote, &elsewhere_said));
            // Another part of the same message.
            others.push(confirmation(scope.clone(), quote, &whole_message));
            for other in &others {
                assert_eq!(
                    decide(quote, Some(other)),
                    PromotionDecision::NeedsConfirmation,
                    "{other:?}"
                );
            }
        }
    }
}

#[test]
fn partition_isolation_and_exact_dedup_never_merges_negations() {
    assert_eq!(MemoryScope::project(""), Err(ScopeError));
    assert_eq!(MemoryScope::project("../escape"), Err(ScopeError));
    assert_eq!(MemoryScope::project("a/b"), Err(ScopeError));
    assert_eq!(MemoryScope::project("a b"), Err(ScopeError));
    let scope_a = MemoryScope::project("repo-a").unwrap();
    let scope_b = MemoryScope::project("repo-b").unwrap();
    assert_eq!(scope_a.label(), "project:repo-a");
    assert_eq!(
        scope_a.notes_prefix().as_deref(),
        Some("notes/projects/repo-a/")
    );

    let t1 = tenant();
    let t2 = TenantId::new("other-tenant").unwrap();
    let b1 = bot();
    let b2 = BotId::new("other-bot").unwrap();

    let p_global = MemoryPartition {
        tenant: t1.clone(),
        bot_id: b1.clone(),
        scope: MemoryScope::Global,
    };
    let p_a = MemoryPartition {
        tenant: t1.clone(),
        bot_id: b1.clone(),
        scope: scope_a,
    };
    let p_b = MemoryPartition {
        tenant: t1.clone(),
        bot_id: b1.clone(),
        scope: scope_b,
    };
    let p_thread = MemoryPartition {
        tenant: t1.clone(),
        bot_id: b1.clone(),
        scope: MemoryScope::ThreadLocal {
            thread_id: tid("th1"),
        },
    };
    assert!(p_global.visible_in(&t1, &b1, None));
    assert!(p_a.visible_in(&t1, &b1, Some("repo-a")));
    assert!(!p_a.visible_in(&t1, &b1, Some("repo-b")));
    assert!(!p_a.visible_in(&t1, &b1, None));
    assert!(!p_global.visible_in(&t2, &b1, None));
    assert!(!p_global.visible_in(&t1, &b2, None));
    assert!(!p_thread.visible_in(&t1, &b1, Some("repo-a")));

    let mk = |partition: &MemoryPartition, path: &str, rev: &str, text: &str| MemoryEntryRef {
        partition: partition.clone(),
        path: path.into(),
        revision: rev.into(),
        text: text.into(),
        anchor: None,
        valid_from: None,
        valid_until: None,
    };

    // Identical text across projects stays separate.
    assert_eq!(
        can_auto_merge(
            &mk(&p_a, "notes/projects/repo-a/r.md", "r1", "use pnpm"),
            &mk(&p_b, "notes/projects/repo-b/r.md", "r2", "use pnpm"),
        ),
        DedupDecision::KeepSeparateDifferentPartition
    );

    // Negation pairs never share an exact dedup key or auto-merge.
    for (pos, neg) in [
        ("允许自动发布", "不允许自动发布"),
        ("用 pnpm", "不要用 pnpm"),
        ("allow auto-deploy", "do not allow auto-deploy"),
    ] {
        assert_ne!(exact_dedup_key(pos), exact_dedup_key(neg));
        assert_eq!(
            can_auto_merge(
                &mk(&p_a, "notes/projects/repo-a/1.md", "r1", pos),
                &mk(&p_a, "notes/projects/repo-a/2.md", "r2", neg),
            ),
            DedupDecision::KeepSeparateDifferentText
        );
    }

    // Byte-exact dedup preserves case, whitespace, fullwidth/halfwidth, and punctuation.
    assert_ne!(
        exact_dedup_key("  Use\tPNPM   now\n"),
        exact_dedup_key("ｕｓｅ pnpm　now")
    );
    assert_ne!(exact_dedup_key("Use pnpm"), exact_dedup_key("use pnpm"));
    assert_eq!(
        can_auto_merge(
            &mk(
                &p_a,
                "notes/projects/repo-a/1.md",
                "r1",
                "  Use\tPNPM  now "
            ),
            &mk(&p_a, "notes/projects/repo-a/2.md", "r2", "ｕｓｅ pnpm　now"),
        ),
        DedupDecision::KeepSeparateDifferentText
    );
    assert_eq!(
        can_auto_merge(
            &mk(&p_a, "notes/projects/repo-a/1.md", "r1", "Use pnpm"),
            &mk(&p_a, "notes/projects/repo-a/2.md", "r2", "Use pnpm"),
        ),
        DedupDecision::AutoMergeExact
    );

    // Disjoint validity intervals flag conflict instead of auto-merging.
    let mut e1 = mk(&p_a, "notes/projects/repo-a/1.md", "r1", "use pnpm");
    e1.valid_until = Some(100);
    let mut e2 = mk(&p_a, "notes/projects/repo-a/2.md", "r2", "use pnpm");
    e2.valid_from = Some(100);
    assert_eq!(can_auto_merge(&e1, &e2), DedupDecision::FlagConflict);
}

#[tokio::test]
async fn consolidation_preview_preserves_owner_anchors_and_cas_rollback_detects_edits() {
    // 1. Tightened DREAM_PROMPT surfaces safety constraints in live Dreaming turns.
    let mut stage = Stage::new(NOW).await;
    stage
        .dreaming()
        .enable(
            &tenant(),
            &owner(),
            &bot(),
            &Nightly::in_zone("UTC").unwrap(),
            NOW,
        )
        .await
        .unwrap();
    stage.set(NOW + 3 * HOUR);
    let failed = stage.dreaming().advance(NOW + 3 * HOUR).await.unwrap();
    assert!(failed.is_empty(), "{failed:?}");
    let work = stage.work().await;
    assert_eq!(work.len(), 1);
    assert!(work[0].text.contains("MEMORY.md") && work[0].text.contains("notes/"));
    assert!(work[0].text.contains("memory_recall") && !work[0].text.contains("memory_save"));
    assert!(work[0].text.contains("RealOwnerMessage"));
    assert!(work[0].text.contains("ReviewCandidate"));
    assert!(work[0].text.contains("UTF-8 byte-identical duplicates"));
    assert!(
        work[0]
            .text
            .contains("never reword one: report it for the owner to confirm")
    );

    // 2. Dry-run ConsolidationPlan keeps cross-partition and conflicted items blocked, preserves
    //    verified owner anchors, and flags oversized MEMORY.md (> 8 KiB UTF-8 bytes).
    let p_global = MemoryPartition {
        tenant: tenant(),
        bot_id: bot(),
        scope: MemoryScope::Global,
    };
    let p_other = MemoryPartition {
        tenant: tenant(),
        bot_id: bot(),
        scope: MemoryScope::project("other").unwrap(),
    };
    let owner_turn = Turn {
        id: turn_id("t-pref"),
        thread: main_thread(),
        root: turn_id("t-pref"),
        ordinal: 1,
        authority: Authority::Owner,
        audience: Audience::DirectOwner,
        work_class: WorkClass::Required,
        source: Source::Owner {
            sender: "owner".into(),
            messages: vec![Message {
                id: "m-pref".into(),
                text: "Use pnpm".into(),
                quoted: Vec::new(),
                images: Vec::new(),
                received_at: NOW,
            }],
        },
    };
    let owner_anchor = build_owner_anchor(tenant(), bot(), &owner_turn, "m-pref", 0, 8).unwrap();
    let entries = vec![
        MemoryEntryRef {
            partition: p_global.clone(),
            path: "notes/global/dup.md".into(),
            revision: "rev-dup".into(),
            text: "Use pnpm".into(),
            anchor: None,
            valid_from: None,
            valid_until: None,
        },
        MemoryEntryRef {
            partition: p_global.clone(),
            path: "notes/global/near.md".into(),
            revision: "rev-near".into(),
            text: "  use   PNPM ".into(),
            anchor: None,
            valid_from: None,
            valid_until: None,
        },
        MemoryEntryRef {
            partition: p_global.clone(),
            path: "notes/global/owner.md".into(),
            revision: "rev-owner".into(),
            text: "Use pnpm".into(),
            anchor: Some(owner_anchor.clone()),
            valid_from: None,
            valid_until: None,
        },
        MemoryEntryRef {
            partition: p_global.clone(),
            path: "notes/global/conflict-a.md".into(),
            revision: "rev-ca".into(),
            text: "prefer concise reports".into(),
            anchor: Some(owner_anchor.clone()),
            valid_from: None,
            valid_until: None,
        },
        MemoryEntryRef {
            partition: p_global.clone(),
            path: "notes/global/conflict-b.md".into(),
            revision: "rev-cb".into(),
            text: "prefer concise reports".into(),
            anchor: Some(MemoryOriginAnchor {
                origin: VerifiedOrigin::NonOwnerOrQuoted,
                ..owner_anchor.clone()
            }),
            valid_from: None,
            valid_until: None,
        },
        MemoryEntryRef {
            partition: p_other,
            path: "notes/projects/other/x.md".into(),
            revision: "rev-other".into(),
            text: "Use pnpm".into(),
            anchor: None,
            valid_from: None,
            valid_until: None,
        },
    ];
    let oversized_resident = "字".repeat(3000); // 9,000 UTF-8 bytes > 8,192
    let plan = preview_consolidation(
        Night::new("2026-01-01").unwrap(),
        &p_global,
        &entries,
        Some(("rev-mem", &oversized_resident)),
    );
    assert_eq!(plan.ops.len(), 2);
    let merge_op = plan
        .ops
        .iter()
        .find(|op| op.action == ConsolidationAction::MergeExact)
        .unwrap();
    assert_eq!(merge_op.path, "notes/global/dup.md");
    assert_eq!(merge_op.anchors, vec![owner_anchor]);
    assert!(
        plan.ops
            .iter()
            .any(|op| op.action == ConsolidationAction::CompactResident && op.path == "MEMORY.md")
    );
    assert_eq!(plan.blocked_candidates.len(), 3);
    assert!(plan.blocked_candidates.iter().any(|c| {
        c.kind == ReviewCandidateKind::NearDuplicate
            && c.entry_revisions.contains(&"rev-near".to_owned())
    }));
    assert!(plan.blocked_candidates.iter().any(|c| {
        c.kind == ReviewCandidateKind::PossibleConflict
            && c.entry_revisions.contains(&"rev-ca".to_owned())
    }));

    let mut revs = BTreeMap::from([
        ("notes/global/dup.md".into(), "rev-dup".into()),
        ("MEMORY.md".into(), "rev-mem".into()),
    ]);
    assert_eq!(plan.validate(&revs), Ok(()));
    revs.insert("notes/global/dup.md".into(), "rev-changed".into());
    let conflicts = plan.validate(&revs).unwrap_err();
    assert_eq!(conflicts.len(), 1);
    assert_eq!(conflicts[0].path, "notes/global/dup.md");

    // 3. Snapshot and CAS rollback restore clean files and refuse to overwrite user edits.
    let snap = ConsolidationSnapshot::capture(
        Night::new("2026-01-01").unwrap(),
        vec![
            ("notes/global/a.md".into(), "before-a".into()),
            ("notes/global/b.md".into(), "before-b".into()),
            ("notes/global/missing.md".into(), "before-c".into()),
        ],
    );
    let after_a = sha256(b"after-a");
    let after_b = sha256(b"after-b");
    let user_edit_b = sha256(b"user-edited-b");
    let rollback = plan_rollback(
        &snap,
        &[
            RollbackEntry {
                path: "notes/global/a.md".into(),
                current_revision: after_a,
                applied_after_sha256: after_a,
            },
            RollbackEntry {
                path: "notes/global/b.md".into(),
                current_revision: user_edit_b,
                applied_after_sha256: after_b,
            },
        ],
    );
    assert_eq!(rollback.restore.len(), 1);
    assert_eq!(rollback.restore[0].path, "notes/global/a.md");
    assert_eq!(rollback.restore[0].content, "before-a");
    assert_eq!(rollback.conflicts.len(), 2);
    assert_eq!(rollback.conflicts[0].path, "notes/global/b.md");
    assert_eq!(rollback.conflicts[0].actual_sha256, Some(user_edit_b));
    assert_eq!(rollback.conflicts[1].path, "notes/global/missing.md");
    assert_eq!(rollback.conflicts[1].actual_sha256, None);
}

#[test]
fn consolidation_plan_skips_empty_dedup_keys() {
    let partition = MemoryPartition {
        tenant: tenant(),
        bot_id: bot(),
        scope: MemoryScope::Global,
    };
    let blank_entries = vec![
        MemoryEntryRef {
            partition: partition.clone(),
            path: "notes/global/blank-a.md".into(),
            revision: "rev-a".into(),
            text: "   \t\n".into(),
            anchor: None,
            valid_from: None,
            valid_until: None,
        },
        MemoryEntryRef {
            partition: partition.clone(),
            path: "notes/global/blank-b.md".into(),
            revision: "rev-b".into(),
            text: "\u{3000} ".into(),
            anchor: None,
            valid_from: None,
            valid_until: None,
        },
    ];
    let plan = preview_consolidation(
        Night::new("2026-01-01").unwrap(),
        &partition,
        &blank_entries,
        None,
    );
    assert!(plan.ops.is_empty());
    assert!(plan.blocked_candidates.is_empty());
}

fn owner_turn_with(id: &str, msg_id: &str, text: &str, quoted: Vec<&str>, at: u64) -> Turn {
    Turn {
        id: turn_id(id),
        thread: main_thread(),
        root: turn_id(id),
        ordinal: 1,
        authority: Authority::Owner,
        audience: Audience::DirectOwner,
        work_class: WorkClass::Required,
        source: Source::Owner {
            sender: "owner".into(),
            messages: vec![Message {
                id: msg_id.into(),
                text: text.into(),
                quoted: quoted.into_iter().map(str::to_owned).collect(),
                images: Vec::new(),
                received_at: at,
            }],
        },
    }
}

#[test]
fn compile_consolidation_plan_orders_retains_before_deletes_and_blocks_unsafe_entries() {
    let p_global = partition(MemoryScope::Global);
    let p_other = partition(MemoryScope::project("other").unwrap());
    let owner_turn = owner_turn_with("t-keep", "m-keep", "Use pnpm", Vec::new(), NOW);
    let owner_anchor = build_owner_anchor(tenant(), bot(), &owner_turn, "m-keep", 0, 8).unwrap();

    // Exact dedup retains the RealOwnerMessage representative first, then deletes duplicates.
    // Negation pairs, near-duplicates, cross-project duplicates, and stale owner entries stay out.
    let entries = vec![
        MemoryEntryRef {
            partition: p_global.clone(),
            path: "notes/global/dup-unanchored.md".into(),
            revision: "rev-dup".into(),
            text: "Use pnpm".into(),
            anchor: None,
            valid_from: None,
            valid_until: None,
        },
        MemoryEntryRef {
            partition: p_global.clone(),
            path: "notes/global/owner-keep.md".into(),
            revision: "rev-owner".into(),
            text: "Use pnpm".into(),
            anchor: Some(owner_anchor.clone()),
            valid_from: None,
            valid_until: None,
        },
        MemoryEntryRef {
            partition: p_global.clone(),
            path: "notes/global/neg-pos.md".into(),
            revision: "rev-pos".into(),
            text: "允许自动发布".into(),
            anchor: None,
            valid_from: None,
            valid_until: None,
        },
        MemoryEntryRef {
            partition: p_global.clone(),
            path: "notes/global/neg-no.md".into(),
            revision: "rev-no".into(),
            text: "不允许自动发布".into(),
            anchor: Some(owner_anchor.clone()),
            valid_from: None,
            valid_until: Some(NOW.saturating_sub(1)),
        },
        MemoryEntryRef {
            partition: p_global.clone(),
            path: "notes/global/near.md".into(),
            revision: "rev-near".into(),
            text: "  use  PNPM ".into(),
            anchor: None,
            valid_from: None,
            valid_until: None,
        },
        MemoryEntryRef {
            partition: p_other.clone(),
            path: "notes/projects/other/same.md".into(),
            revision: "rev-other".into(),
            text: "Use pnpm".into(),
            anchor: None,
            valid_from: None,
            valid_until: None,
        },
        MemoryEntryRef {
            partition: p_global.clone(),
            path: "notes/global/conflict-a.md".into(),
            revision: "rev-ca".into(),
            text: "ship weekly".into(),
            anchor: Some(owner_anchor.clone()),
            valid_from: None,
            valid_until: Some(100),
        },
        MemoryEntryRef {
            partition: p_global.clone(),
            path: "notes/global/conflict-b.md".into(),
            revision: "rev-cb".into(),
            text: "ship weekly".into(),
            anchor: Some(owner_anchor),
            valid_from: Some(100),
            valid_until: None,
        },
    ];

    // Compaction moves lines verbatim from an oversized MEMORY.md into notes/global/details.md.
    let detail_line = "详细构建说明：".to_owned() + &"a".repeat(2900);
    let before_resident = format!("# Index\n{detail_line}\n{detail_line}\n{detail_line}\n");
    assert!(before_resident.len() > MOST_RESIDENT_BYTES);
    let compaction = VerbatimResidentCompaction {
        expected_resident_revision: "rev-mem".into(),
        before_resident,
        after_resident: "# Index\n".into(),
        target_path: "notes/global/details.md".into(),
        expected_target_revision: "rev-target".into(),
        before_target: String::new(),
        after_target: format!("{detail_line}\n"),
    };

    let compiled: CompiledConsolidation = compile_consolidation_plan(
        Night::new("2026-01-01").unwrap(),
        &p_global,
        &owner(),
        &entries,
        &[],
        Some(&compaction),
    );
    assert!(compiled.pending_confirmations.is_empty());
    assert_eq!(
        compiled.writes,
        vec![
            PlannedMemoryWrite {
                path: "notes/global/owner-keep.md".into(),
                expected_revision: "rev-owner".into(),
                content: "Use pnpm".into(),
            },
            PlannedMemoryWrite {
                path: "notes/global/details.md".into(),
                expected_revision: "rev-target".into(),
                content: format!("{detail_line}\n"),
            },
            PlannedMemoryWrite {
                path: "MEMORY.md".into(),
                expected_revision: "rev-mem".into(),
                content: "# Index\n".into(),
            },
            PlannedMemoryWrite {
                path: "notes/global/dup-unanchored.md".into(),
                expected_revision: "rev-dup".into(),
                content: String::new(),
            },
        ]
    );
    assert!(compiled.plan.blocked_candidates.len() >= 3);
}

#[test]
fn compile_consolidation_plan_gates_distilled_and_rejects_rewritten_compaction() {
    let p_global = partition(MemoryScope::Global);
    let p_other = partition(MemoryScope::project("repo-b").unwrap());

    // 1. Partial quote that drops the negation word: NeedsConfirmation when unconfirmed,
    //    allowed only with an exact PromotionConfirmation.
    let neg_text = "不允许自动发布";
    let partial = "允许自动发布";
    let neg_start = neg_text.find(partial).unwrap();
    let neg_turn = owner_turn_with("t-neg", "m-neg", neg_text, Vec::new(), NOW);
    let neg_anchor = build_owner_anchor(
        tenant(),
        bot(),
        &neg_turn,
        "m-neg",
        neg_start,
        neg_text.len(),
    )
    .unwrap();
    let unconfirmed = DistilledMemoryCandidate {
        partition: p_global.clone(),
        path: "notes/global/unconfirmed.md".into(),
        expected_revision: "rev-u".into(),
        content: partial.into(),
        anchor: Some(neg_anchor.clone()),
        turn: neg_turn.clone(),
        confirmation: None,
    };

    // 2. Quote taken from `message.quoted` (not `message.text`): UnverifiedCandidate.
    let quoted_turn = owner_turn_with("t-q", "m-q", "请看引用", vec!["永远用 npm"], NOW);
    let quoted_anchor = MemoryOriginAnchor {
        tenant: tenant(),
        bot_id: bot(),
        thread_id: main_thread(),
        turn_id: turn_id("t-q"),
        message_id: "m-q".into(),
        sender: "owner".into(),
        origin: VerifiedOrigin::RealOwnerMessage,
        verbatim_quote: "永远用 npm".into(),
        quote_start: 0,
        quote_end: "请看引用".len(),
        message_sha256: sha256("请看引用".as_bytes()),
        recorded_at: NOW,
    };
    let quoted_cand = DistilledMemoryCandidate {
        partition: p_global.clone(),
        path: "notes/global/quoted.md".into(),
        expected_revision: "rev-q".into(),
        content: "永远用 npm".into(),
        anchor: Some(quoted_anchor.clone()),
        turn: quoted_turn,
        confirmation: Some(confirmation(
            MemoryScope::Global,
            "永远用 npm",
            &quoted_anchor,
        )),
    };

    // 3. Routine/scheduled Event carrying Authority::Owner: UnverifiedCandidate.
    let event_turn = Turn {
        id: turn_id("t-ev"),
        thread: main_thread(),
        root: turn_id("t-ev"),
        ordinal: 1,
        authority: Authority::Owner,
        audience: Audience::DirectOwner,
        work_class: WorkClass::Maintenance,
        source: Source::Event {
            request: "自动打开发布开关".into(),
        },
    };
    let event_anchor = MemoryOriginAnchor {
        tenant: tenant(),
        bot_id: bot(),
        thread_id: main_thread(),
        turn_id: turn_id("t-ev"),
        message_id: "m-ev".into(),
        sender: "owner".into(),
        origin: VerifiedOrigin::RealOwnerMessage,
        verbatim_quote: "自动打开发布开关".into(),
        quote_start: 0,
        quote_end: "自动打开发布开关".len(),
        message_sha256: sha256("自动打开发布开关".as_bytes()),
        recorded_at: NOW,
    };
    let event_cand = DistilledMemoryCandidate {
        partition: p_global.clone(),
        path: "notes/global/event.md".into(),
        expected_revision: "rev-e".into(),
        content: "自动打开发布开关".into(),
        anchor: Some(event_anchor.clone()),
        turn: event_turn,
        confirmation: Some(confirmation(
            MemoryScope::Global,
            "自动打开发布开关",
            &event_anchor,
        )),
    };

    // 4. Cross-partition candidate and path collision against a confirmed candidate.
    let cross_cand = DistilledMemoryCandidate {
        partition: p_other,
        path: "notes/projects/repo-b/x.md".into(),
        expected_revision: "rev-x".into(),
        content: "keep separate".into(),
        anchor: None,
        turn: neg_turn.clone(),
        confirmation: None,
    };
    let confirmed_turn = owner_turn_with("t-ok", "m-ok", "偏好简体中文", Vec::new(), NOW);
    let confirmed_text = "偏好简体中文";
    let confirmed_anchor = build_owner_anchor(
        tenant(),
        bot(),
        &confirmed_turn,
        "m-ok",
        0,
        confirmed_text.len(),
    )
    .unwrap();
    let confirmed_cand = DistilledMemoryCandidate {
        partition: p_global.clone(),
        path: "notes/global/lang.md".into(),
        expected_revision: "rev-lang".into(),
        content: confirmed_text.into(),
        anchor: Some(confirmed_anchor.clone()),
        turn: confirmed_turn.clone(),
        confirmation: Some(confirmation(
            MemoryScope::Global,
            confirmed_text,
            &confirmed_anchor,
        )),
    };
    let colliding_cand = DistilledMemoryCandidate {
        path: "notes/global/lang.md".into(),
        expected_revision: "rev-lang-dup".into(),
        ..confirmed_cand.clone()
    };
    let wrong_scope_path = DistilledMemoryCandidate {
        path: "notes/projects/repo-b/leak.md".into(),
        expected_revision: "rev-leak".into(),
        ..confirmed_cand.clone()
    };

    // 5. Compaction that sneaks a reworded line must be rejected entirely.
    let rewritten = VerbatimResidentCompaction {
        expected_resident_revision: "rev-mem".into(),
        before_resident: "用 pnpm\n".into(),
        after_resident: "见 notes/global/rules.md\n".into(),
        target_path: "notes/global/rules.md".into(),
        expected_target_revision: "rev-t".into(),
        before_target: String::new(),
        after_target: "允许用 npm\n".into(),
    };

    let compiled = compile_consolidation_plan(
        Night::new("2026-01-01").unwrap(),
        &p_global,
        &owner(),
        &[],
        &[
            unconfirmed.clone(),
            quoted_cand,
            event_cand,
            cross_cand,
            confirmed_cand.clone(),
            colliding_cand,
            wrong_scope_path,
        ],
        Some(&rewritten),
    );
    assert_eq!(compiled.pending_confirmations, vec![unconfirmed]);
    assert_eq!(
        compiled.writes,
        vec![PlannedMemoryWrite {
            path: "notes/global/lang.md".into(),
            expected_revision: "rev-lang".into(),
            content: confirmed_text.into(),
        }]
    );
    assert_eq!(compiled.plan.blocked_candidates.len(), 7);

    // Oversized post-compaction MEMORY.md is also rejected.
    let oversized_after = VerbatimResidentCompaction {
        expected_resident_revision: "rev-mem".into(),
        before_resident: "x".repeat(MOST_RESIDENT_BYTES + 1),
        after_resident: "x".repeat(MOST_RESIDENT_BYTES + 1),
        target_path: "notes/global/rules.md".into(),
        expected_target_revision: "rev-t".into(),
        before_target: String::new(),
        after_target: "x".repeat(MOST_RESIDENT_BYTES + 1),
    };
    let still_big = compile_consolidation_plan(
        Night::new("2026-01-01").unwrap(),
        &p_global,
        &owner(),
        &[],
        &[],
        Some(&oversized_after),
    );
    assert!(still_big.writes.is_empty());
    assert_eq!(still_big.plan.blocked_candidates.len(), 1);
}

#[test]
fn compile_consolidation_plan_blocks_duplicate_paths_in_exact_merge_group() {
    let p_global = partition(MemoryScope::Global);
    let entries = vec![
        MemoryEntryRef {
            partition: p_global.clone(),
            path: "notes/global/same.md".into(),
            revision: "rev-1".into(),
            text: "Use pnpm".into(),
            anchor: None,
            valid_from: None,
            valid_until: None,
        },
        MemoryEntryRef {
            partition: p_global.clone(),
            path: "notes/global/same.md".into(),
            revision: "rev-2".into(),
            text: "Use pnpm".into(),
            anchor: None,
            valid_from: None,
            valid_until: None,
        },
    ];
    let compiled = compile_consolidation_plan(
        Night::new("2026-01-01").unwrap(),
        &p_global,
        &owner(),
        &entries,
        &[],
        None,
    );
    assert!(compiled.plan.ops.is_empty());
    assert!(compiled.writes.is_empty());
    assert_eq!(compiled.plan.blocked_candidates.len(), 1);
}

#[cfg(not(target_arch = "wasm32"))]
mod device_e2e {
    use super::*;
    use byok_bot_collaboration::dream::DreamOutcome;
    use byok_device::home::{Access, DeviceRoot};
    use byok_device::memory::{ConsolidationWrite, list_memory_files, memory_revision};
    use byok_platform::directory::Directory;
    use byok_wire::v9::offer::AgentMemory;
    use std::fs;
    use std::path::Path;

    fn snapshot_map(home: &Directory, home_path: &Path) -> BTreeMap<String, (String, String)> {
        list_memory_files(home, home_path)
            .unwrap()
            .into_iter()
            .map(|file| (file.path, (file.revision, file.content)))
            .collect()
    }

    #[tokio::test]
    async fn end_to_end_dream_gate_apply_and_cas_rollback() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().canonicalize().unwrap().join("device-root");
        let homes = DeviceRoot::open(&root).unwrap().recover().await;
        let mut writer = homes.acquire("bot", Access::Writer).unwrap();
        let home = writer.directory().unwrap();
        let home_path = writer.path().unwrap();

        let detail_line = "详细构建说明：".to_owned() + &"a".repeat(2900);
        let oversized_resident = format!("# Index\n{detail_line}\n{detail_line}\n{detail_line}\n");
        assert!(oversized_resident.len() > MOST_RESIDENT_BYTES);

        let seed_files = [
            ("MEMORY.md", oversized_resident.as_str()),
            ("notes/global/owner-keep.md", "Use pnpm"),
            ("notes/global/dup-unanchored.md", "Use pnpm"),
            ("notes/global/neg-pos.md", "允许自动发布"),
            ("notes/global/neg-no.md", "不允许自动发布"),
            ("notes/global/near.md", "  use  PNPM "),
            ("notes/projects/other/same.md", "Use pnpm"),
        ];
        for (rel, content) in seed_files {
            let full = home_path.join(rel);
            fs::create_dir_all(full.parent().unwrap()).unwrap();
            fs::write(full, content).unwrap();
        }
        let initial_files = snapshot_map(home, &home_path);

        // 1. Dream disabled by default: zero triggers, zero offers, zero file edits.
        let mut stage = Stage::new(NOW).await;
        assert!(
            !stage
                .dreaming()
                .get(&tenant(), &bot())
                .await
                .unwrap()
                .is_enabled()
        );
        let failed = stage.dreaming().advance(NOW + 3 * HOUR).await.unwrap();
        assert!(failed.is_empty(), "{failed:?}");
        assert!(stage.work().await.is_empty());
        assert_eq!(snapshot_map(home, &home_path), initial_files);

        // 2. Enabling Dream fires at most once per night with AgentMemory::Read, records report
        //    silently at L0, and leaves device files untouched until explicitly applied.
        stage
            .dreaming()
            .enable(
                &tenant(),
                &owner(),
                &bot(),
                &Nightly::in_zone("UTC").unwrap(),
                NOW,
            )
            .await
            .unwrap();
        stage.set(NOW + 3 * HOUR);
        for _ in 0..2 {
            let failed = stage.dreaming().advance(NOW + 3 * HOUR).await.unwrap();
            assert!(failed.is_empty(), "{failed:?}");
        }
        let mut offers = stage.work().await;
        assert_eq!(offers.len(), 1);
        let dream_offer = offers.remove(0);
        assert_eq!(dream_offer.terms.agent_memory, Some(AgentMemory::Read));
        let report_text = "Preview only: exact duplicate notes/global/dup-unanchored.md.";
        stage.claim(&dream_offer).await;
        stage.complete(&dream_offer, report_text).await;
        let record = stage
            .dreaming()
            .last_record(&tenant(), &bot())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(record.outcome, DreamOutcome::Succeeded);
        assert_eq!(record.report.as_deref(), Some(report_text));
        let delivery = decide_output(Audience::DirectOwner, OutputKind::Dream, true, true, true);
        assert_eq!(
            (delivery.attention, delivery.policy),
            (Attention::L0, DeliveryPolicy::RecordOnly)
        );
        assert_eq!(snapshot_map(home, &home_path), initial_files);

        // 3. Ordinary owner main turn keeps AgentMemory::ReadWrite (manual `memory_save` itself is
        //    verified in crates/byok-device/tests/memory.rs without adding a runtime dev-dep here).
        stage.say("t-normal", "save this directly").await;
        let mut normal_offers = stage.work().await;
        assert_eq!(normal_offers.len(), 1);
        assert_eq!(
            normal_offers.remove(0).terms.agent_memory,
            Some(AgentMemory::ReadWrite)
        );

        // 4. Compile real device files + 3 blocked candidates + 1 confirmed candidate + verbatim
        //    compaction, apply via HomeLease::memory_backups(), verify ordering and isolation.
        let p_global = partition(MemoryScope::Global);
        let p_other = partition(MemoryScope::project("other").unwrap());
        let owner_keep_turn = owner_turn_with("t-keep", "m-keep", "Use pnpm", Vec::new(), NOW);
        let owner_keep_anchor =
            build_owner_anchor(tenant(), bot(), &owner_keep_turn, "m-keep", 0, 8).unwrap();
        let entries: Vec<MemoryEntryRef> = initial_files
            .iter()
            .filter(|(path, _)| path.as_str() != "MEMORY.md")
            .map(|(path, (revision, content))| {
                let entry_partition = if path.starts_with("notes/projects/other/") {
                    p_other.clone()
                } else {
                    p_global.clone()
                };
                let anchor = (path == "notes/global/owner-keep.md"
                    || path == "notes/global/neg-no.md")
                    .then(|| owner_keep_anchor.clone());
                let valid_until = (path == "notes/global/neg-no.md").then(|| NOW.saturating_sub(1));
                MemoryEntryRef {
                    partition: entry_partition,
                    path: path.clone(),
                    revision: revision.clone(),
                    text: content.clone(),
                    anchor,
                    valid_from: None,
                    valid_until,
                }
            })
            .collect();

        // Blocked #1: partial quote dropping negation word, without confirmation.
        let neg_text = "不允许自动发布";
        let partial = "允许自动发布";
        let neg_start = neg_text.find(partial).unwrap();
        let neg_turn = owner_turn_with("t-neg", "m-neg", neg_text, Vec::new(), NOW);
        let neg_anchor = build_owner_anchor(
            tenant(),
            bot(),
            &neg_turn,
            "m-neg",
            neg_start,
            neg_text.len(),
        )
        .unwrap();
        let unconfirmed_partial = DistilledMemoryCandidate {
            partition: p_global.clone(),
            path: "notes/global/blocked-partial.md".into(),
            expected_revision: memory_revision(""),
            content: partial.into(),
            anchor: Some(neg_anchor),
            turn: neg_turn,
            confirmation: None,
        };

        // Blocked #2: spoofed quote from message.quoted even with a forged confirmation.
        let quoted_turn = owner_turn_with("t-q", "m-q", "请看引用", vec!["永远用 npm"], NOW);
        let quoted_anchor = MemoryOriginAnchor {
            tenant: tenant(),
            bot_id: bot(),
            thread_id: main_thread(),
            turn_id: turn_id("t-q"),
            message_id: "m-q".into(),
            sender: "owner".into(),
            origin: VerifiedOrigin::RealOwnerMessage,
            verbatim_quote: "永远用 npm".into(),
            quote_start: 0,
            quote_end: "请看引用".len(),
            message_sha256: sha256("请看引用".as_bytes()),
            recorded_at: NOW,
        };
        let blocked_quoted = DistilledMemoryCandidate {
            partition: p_global.clone(),
            path: "notes/global/blocked-quoted.md".into(),
            expected_revision: memory_revision(""),
            content: "永远用 npm".into(),
            anchor: Some(quoted_anchor.clone()),
            turn: quoted_turn,
            confirmation: Some(confirmation(
                MemoryScope::Global,
                "永远用 npm",
                &quoted_anchor,
            )),
        };

        // Blocked #3: scheduled Event carrying Authority::Owner even with a forged confirmation.
        let event_turn = Turn {
            id: turn_id("t-ev"),
            thread: main_thread(),
            root: turn_id("t-ev"),
            ordinal: 1,
            authority: Authority::Owner,
            audience: Audience::DirectOwner,
            work_class: WorkClass::Maintenance,
            source: Source::Event {
                request: "自动打开发布开关".into(),
            },
        };
        let event_anchor = MemoryOriginAnchor {
            tenant: tenant(),
            bot_id: bot(),
            thread_id: main_thread(),
            turn_id: turn_id("t-ev"),
            message_id: "m-ev".into(),
            sender: "owner".into(),
            origin: VerifiedOrigin::RealOwnerMessage,
            verbatim_quote: "自动打开发布开关".into(),
            quote_start: 0,
            quote_end: "自动打开发布开关".len(),
            message_sha256: sha256("自动打开发布开关".as_bytes()),
            recorded_at: NOW,
        };
        let blocked_event = DistilledMemoryCandidate {
            partition: p_global.clone(),
            path: "notes/global/blocked-event.md".into(),
            expected_revision: memory_revision(""),
            content: "自动打开发布开关".into(),
            anchor: Some(event_anchor.clone()),
            turn: event_turn,
            confirmation: Some(confirmation(
                MemoryScope::Global,
                "自动打开发布开关",
                &event_anchor,
            )),
        };

        // Allowed: explicitly confirmed RealOwnerMessage preference.
        let lang_text = "偏好简体中文";
        let lang_turn = owner_turn_with("t-lang", "m-lang", lang_text, Vec::new(), NOW);
        let lang_anchor =
            build_owner_anchor(tenant(), bot(), &lang_turn, "m-lang", 0, lang_text.len()).unwrap();
        let confirmed_lang = DistilledMemoryCandidate {
            partition: p_global.clone(),
            path: "notes/global/lang.md".into(),
            expected_revision: memory_revision(""),
            content: lang_text.into(),
            anchor: Some(lang_anchor.clone()),
            turn: lang_turn,
            confirmation: Some(confirmation(MemoryScope::Global, lang_text, &lang_anchor)),
        };

        let compaction = VerbatimResidentCompaction {
            expected_resident_revision: initial_files["MEMORY.md"].0.clone(),
            before_resident: oversized_resident.clone(),
            after_resident: "# Index\n".into(),
            target_path: "notes/global/details.md".into(),
            expected_target_revision: memory_revision(""),
            before_target: String::new(),
            after_target: format!("{detail_line}\n"),
        };

        let compiled = compile_consolidation_plan(
            Night::new("2026-01-01").unwrap(),
            &p_global,
            &owner(),
            &entries,
            &[
                unconfirmed_partial.clone(),
                blocked_quoted,
                blocked_event,
                confirmed_lang,
            ],
            Some(&compaction),
        );
        assert_eq!(compiled.pending_confirmations, vec![unconfirmed_partial]);
        assert!(!compiled.writes.iter().any(|w| {
            matches!(
                w.path.as_str(),
                "notes/global/blocked-partial.md"
                    | "notes/global/blocked-quoted.md"
                    | "notes/global/blocked-event.md"
            )
        }));

        let device_writes: Vec<ConsolidationWrite> = compiled
            .writes
            .iter()
            .map(|w| ConsolidationWrite {
                path: w.path.clone(),
                expected_revision: w.expected_revision.clone(),
                content: w.content.clone(),
            })
            .collect();
        let backups = writer.memory_backups().unwrap().unwrap();
        let apply_report = backups
            .apply_consolidation(home, &home_path, "2026-01-01", &device_writes)
            .unwrap();
        assert!(apply_report.conflict.is_none());
        assert!(apply_report.pending.is_empty());
        assert_eq!(
            apply_report.applied,
            vec![
                "notes/global/owner-keep.md",
                "notes/global/lang.md",
                "notes/global/details.md",
                "MEMORY.md",
                "notes/global/dup-unanchored.md",
            ]
        );

        let after_apply = snapshot_map(home, &home_path);
        assert_eq!(after_apply["MEMORY.md"].1, "# Index\n");
        assert_eq!(after_apply["notes/global/owner-keep.md"].1, "Use pnpm");
        assert_eq!(after_apply["notes/global/lang.md"].1, lang_text);
        assert_eq!(
            after_apply["notes/global/details.md"].1,
            format!("{detail_line}\n")
        );
        assert!(!after_apply.contains_key("notes/global/dup-unanchored.md"));
        for blocked in [
            "notes/global/blocked-partial.md",
            "notes/global/blocked-quoted.md",
            "notes/global/blocked-event.md",
        ] {
            assert!(!after_apply.contains_key(blocked), "{blocked}");
        }
        for untouched in [
            "notes/global/neg-pos.md",
            "notes/global/neg-no.md",
            "notes/global/near.md",
            "notes/projects/other/same.md",
        ] {
            assert_eq!(
                after_apply[untouched], initial_files[untouched],
                "{untouched}"
            );
        }

        // 5. CAS rollback restores matching files byte-exact, preserves user edits, and reports
        //    the edited file as a conflict.
        let manual_edit = "# Index\nmanual edit\n";
        fs::write(home_path.join("MEMORY.md"), manual_edit).unwrap();
        let rollback = backups
            .rollback_snapshot(home, &apply_report.snapshot_id, &BTreeMap::new())
            .unwrap();
        assert_eq!(rollback.conflicts.len(), 1);
        assert_eq!(rollback.conflicts[0].path, "MEMORY.md");
        assert_eq!(
            fs::read_to_string(home_path.join("MEMORY.md")).unwrap(),
            manual_edit
        );

        let after_rollback = snapshot_map(home, &home_path);
        assert_eq!(after_rollback["notes/global/owner-keep.md"].1, "Use pnpm");
        assert_eq!(
            after_rollback["notes/global/dup-unanchored.md"].1,
            "Use pnpm"
        );
        assert!(!after_rollback.contains_key("notes/global/lang.md"));
        assert!(!after_rollback.contains_key("notes/global/details.md"));
        for untouched in [
            "notes/global/neg-pos.md",
            "notes/global/neg-no.md",
            "notes/global/near.md",
            "notes/projects/other/same.md",
        ] {
            assert_eq!(
                after_rollback[untouched], initial_files[untouched],
                "{untouched}"
            );
        }
        writer.release();
    }
}
