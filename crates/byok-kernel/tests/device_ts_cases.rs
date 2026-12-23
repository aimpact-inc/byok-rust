//! Compares the device rules with the reducer of the TypeScript SDK, case by case. `ts/README.md`
//! says where the cases come from. The lists below name every place where the results differ on
//! purpose, and the test fails when an entry is missing or no longer needed.
#![allow(clippy::unwrap_used)]

use byok_kernel::attempt::Report;
use byok_kernel::device::{
    Decision, Effect, Execution, Input, Message, Offer, Phase, Runner, Verdict, decide,
};
use byok_kernel::{AgentId, ApprovalId, AttemptId, Digest, Executor};
use serde_json::Value;
use std::collections::BTreeMap;

const CASES: &str = include_str!("ts/reducer-cases.ndjson");

/// Events without a separate input here. Owners verify the behavior outside this comparison.
struct NotPorted {
    events: &'static [&'static str],
    count: usize,
    owner: &'static str,
    why: &'static str,
}

const NOT_PORTED: &[NotPorted] = &[
    NotPorted {
        events: &["admission.begin", "admission.stage", "admission.claimable"],
        count: 42,
        owner: "M2-3a",
        why: "The order of the checks belongs to admission. The rules get only its result, and store the \
              claim in the commit that ends admission.",
    },
    NotPorted {
        events: &[
            "startup.registered",
            "startup.transferred",
            "startup.disposed",
            "runtime.session_bound",
        ],
        count: 49,
        owner: "M2-3c",
        why: "They track which JavaScript object owns the session. `Starting` and `StopWorker` cover it.",
    },
    NotPorted {
        events: &[
            "terminal.evidence",
            "terminal.envelope_ready",
            "terminal.envelope_failed",
            "terminal.sent",
            "terminal.commit",
            "retry.finalization",
            "finish.completed",
        ],
        count: 93,
        owner: "M2-3a, M2-3b, M2-3c",
        why: "Encoding and storing the report is one `Persist`. The transport repeats the report, and \
              `StopFailed` or `Recover` asks for the stop again.",
    },
    NotPorted {
        events: &["approval.dispatch_next", "approval.stale"],
        count: 25,
        owner: "M2-2, M2-5",
        why: "The next request goes to the Host in the decision that makes room for it. A stale decision \
              is a `HostDecided` that names no waiting request.",
    },
    NotPorted {
        events: &["steer.failed"],
        count: 12,
        owner: "M2-3a",
        why: "It changes nothing. The device refuses the steer and acknowledges it.",
    },
    NotPorted {
        events: &[
            "message.accepted",
            "message.refused",
            "message.send_attempted",
        ],
        count: 37,
        owner: "M2-3d (unsupported offers only)",
        why: "The required Agent message is a product feature. The device reports `Completed` after it.",
    },
    NotPorted {
        events: &[
            "shutdown.stop_accepting",
            "shutdown.drain",
            "shutdown.completed",
        ],
        count: 38,
        owner: "M2-3c",
        why: "A shutdown concerns the device, not one execution. Each execution gets a `Fail`.",
    },
];

struct Difference {
    rows: &'static [&'static str],
    events: &'static [&'static str],
    phases: &'static [&'static str],
    /// Every result here, with the number of cases that have it.
    results: &'static [(usize, &'static str)],
    owner: &'static str,
    why: &'static str,
}

const FAILURES: &[&str] = &[
    "admission.declined",
    "claim.journal_failed",
    "resource.exceeded",
    "runtime.activation_failed",
    "runtime.prestart_failed",
    "runtime.run_failed",
    "runtime.start_failed",
    "stream.ended",
    "terminal.requested",
];

/// Three more differences fall outside a single reducer call and its counts:
/// - TS drops a repeated sealed steer by its id (`daemon/sealed-task.ts:224-252`). The device
///   inbox owns deduplication (M2-3b).
/// - TS drops the reason from `send.approval_resolved` on the wire. Here the effect has none
///   (M2-3d).
/// - On finish, TS drains the queue, then withdraws the dispatched approval. Only the latter
///   sends the Host a rejection (`task-runner/finish.ts:269-271,317-339`,
///   `reducer-approval-rows.ts:282-325`, `approvals.ts:172-176,417-420`). Rust ends the execution
///   without a separate `TellHost` for that request (M2-5, M2-3d).
const DIFFERENCES: &[Difference] = &[
    Difference {
        rows: &["X1"],
        events: &["cancel.received"],
        phases: &["none"],
        results: &[(2, "None None []")],
        owner: "M2-3b",
        why: "A cancellation that comes before its offer is acknowledged and forgotten. TS notes it \
              and declines the offer later. Here the offer is admitted, and the coordinator refuses \
              its claim (`Refusal::Cancelled` or `AlreadySettled` in `attempt.rs`).",
    },
    Difference {
        rows: &["X2", "X2a", "X2b", "X3", "X3b"],
        events: &["cancel.received"],
        phases: &["received", "admitting", "claiming", "claimed"],
        results: &[
            (
                7,
                r#"Ending Some(("cancelled", "", false)) [ReleaseWorkspace]"#,
            ),
            (4, r#"Ending Some(("cancelled", "", false)) []"#),
        ],
        owner: "M2-3a, M2-3b",
        why: "Stricter: a cancellation fixes the report `Cancelled` at once, in the commit that \
              allows its acknowledgement. TS remembers a flag, or declines.",
    },
    Difference {
        rows: &["C7", "C8"],
        events: &["runtime.start_failed", "runtime.activation_failed"],
        phases: &["claimed"],
        results: &[
            (1, r#"Ending Some(("failed", "bind failed", false)) []"#),
            (
                1,
                r#"Ending Some(("failed", "runtime activation failed", false)) []"#,
            ),
            (
                1,
                r#"Ending Some(("failed", "runtime start failed", false)) []"#,
            ),
            (1, r#"Ending Some(("failed", "spawn failed", true)) []"#),
            (1, r#"Ending Some(("failed", "stop", false)) []"#),
        ],
        owner: "M2-3c",
        why: "Stricter: a start that failed can leave processes behind, so the workspace waits for \
              the proof. TS releases it at once.",
    },
    Difference {
        rows: &["C7"],
        events: &["runtime.start_failed"],
        phases: &["claiming"],
        results: &[(
            1,
            r#"Ending Some(("declined", "runtime start failed", false)) [ReleaseWorkspace]"#,
        )],
        owner: "M2-3a",
        why: "Stricter: the coordinator refuses a failure from a device without a claim, so this is \
              a decline.",
    },
    Difference {
        rows: &["A7"],
        events: &["approval.decided"],
        phases: &["awaiting_approval"],
        results: &[(1, r#"Running([]) None [Answer("r1", false)]"#)],
        owner: "M2-5",
        why: "The runtime contract asks only for single tool calls, so a denial never ends the \
              execution.",
    },
    Difference {
        rows: &["A9"],
        events: &["approval.withdrawn"],
        phases: &["running"],
        results: &[(
            1,
            r#"Running([]) None [Tell("r1", false), Answer("r1", false)]"#,
        )],
        owner: "M2-5, M2-3d",
        why: "TS has a moment in which requests wait and none is with the Host. Here the first one \
              always is, so the Host hears that it was withdrawn.",
    },
    Difference {
        rows: &["T1"],
        events: &["turn.ended"],
        phases: &["running"],
        results: &[(1, r#"Ending Some(("completed", "", false)) []"#)],
        owner: "M2-3d (unsupported offers only)",
        why: "The required Agent message is not ported. See `NOT_PORTED`.",
    },
    Difference {
        rows: &["T10"],
        events: &["terminal.close"],
        phases: &["retiring"],
        results: &[
            (
                1,
                r#"Ending Some(("failed", "", false)) [ReleaseWorkspace]"#,
            ),
            (
                1,
                r#"Ending Some(("failed", "runtime exploded", true)) [ReleaseWorkspace]"#,
            ),
        ],
        owner: "M2-3a, M2-3c",
        why: "The report was stored before it was sent, so the workspace does not wait for a second \
              commit.",
    },
    Difference {
        rows: &["F-TURN"],
        events: &["turn.ended"],
        phases: &["awaiting_approval"],
        results: &[(1, r#"Ending Some(("completed", "", false)) []"#)],
        owner: "M2-5, M2-3d",
        why: "The runtime ended the turn, so it no longer waits for the approval. TS completes such \
              a task through T2.",
    },
    Difference {
        rows: &["F-CLAIM"],
        events: &["claim.journaled"],
        phases: &["received", "admitting"],
        results: &[(2, r#"Claiming None [Claim]"#)],
        owner: "M2-3a",
        why: "`Received` covers the three phases of TS before the claim is stored.",
    },
    Difference {
        rows: &["F-CLAIM"],
        events: &["claim.journaled"],
        phases: &["declined", "finished"],
        results: &[
            (
                1,
                r#"Ended Some(("failed", "left out", false)) [ReleaseWorkspace]"#,
            ),
            (
                1,
                r#"Ending Some(("declined", "cancelled before claim: stop", false)) [ReleaseWorkspace]"#,
            ),
            (
                1,
                r#"Ending Some(("declined", "cancelled before claim: wire cancel", false)) [ReleaseWorkspace]"#,
            ),
            (
                1,
                r#"Ending Some(("declined", "left out", false)) [ReleaseWorkspace]"#,
            ),
        ],
        owner: "M2-3c, M2-4",
        why: "Stricter: an admission that ends too late gives back the workspace that it locked.",
    },
    Difference {
        rows: &[
            "F-ADMISSION",
            "F-CLAIM",
            "F-RUNTIME",
            "F-TURN",
            "F-TERMINAL",
        ],
        events: FAILURES,
        phases: &[
            "received",
            "admitting",
            "claiming",
            "claimed",
            "running",
            "awaiting_approval",
        ],
        results: &[
            (
                19,
                r#"Ending Some(("declined", "", false)) [ReleaseWorkspace]"#,
            ),
            (24, r#"Ending Some(("failed", "", false)) []"#),
        ],
        owner: "M2-3a",
        why: "`Fail` is one input for nine events. TS accepts each event only where its own code can \
              send it, or only with the claim flags that these table cases leave out.",
    },
    Difference {
        rows: &["F-APPROVAL"],
        events: &["approval.requested"],
        phases: &["running", "awaiting_approval"],
        results: &[(2, r#"Running(["none"]) None [Ask("none")]"#)],
        owner: "M2-3d, M2-5",
        why: "The table event has no request id. Here a request cannot exist without one.",
    },
    Difference {
        rows: &["F-OFFER"],
        events: &["offer.received"],
        phases: &["none"],
        results: &[(1, r#"Received None []"#)],
        owner: "M2-3d",
        why: "The table event has no offer. Here an offer input cannot exist without one.",
    },
    Difference {
        rows: &["WRONG-TASK", "STALE-GENERATION"],
        events: &["cancel.received"],
        phases: &["running"],
        results: &[(2, r#"Ending Some(("cancelled", "", false)) []"#)],
        owner: "M2-3a, M2-3b",
        why: "The device loads the execution that an input names, so an input for another one cannot \
              arrive here.",
    },
];

/// What both sides can be asked: the state, the report, and the effects that take one step on both
/// sides.
#[derive(Debug, PartialEq, Eq)]
struct Observed {
    state: State,
    report: Option<(&'static str, String, bool)>,
    acts: Vec<Act>,
}

#[derive(Debug, PartialEq, Eq)]
enum State {
    None,
    /// Only TS has this state: no task, and a note that its offer was cancelled.
    CancelNoted,
    Received,
    Claiming,
    Starting,
    Running(Vec<String>),
    Ending,
    Ended,
}

#[derive(Debug, PartialEq, Eq)]
enum Act {
    Claim,
    Start,
    StartWorker,
    ReleaseWorkspace,
    Ask(String),
    Tell(String, bool),
    Answer(String, bool),
    Steer,
}

fn text<'a>(value: &'a Value, key: &str) -> Option<&'a str> {
    value[key].as_str()
}

fn is_true(value: &Value, key: &str) -> bool {
    value[key].as_bool().unwrap_or(false)
}

fn phase(task: &Value) -> &str {
    text(task, "phase").unwrap_or("none")
}

/// The waiting requests of a TS task by request id, first the one that is with the Host.
fn requests(task: &Value) -> Vec<String> {
    let approval = &task["approval"];
    let queue = approval["queue"].as_array().unwrap();
    approval
        .get("pending")
        .into_iter()
        .chain(queue)
        .map(|request| text(request, "requestId").unwrap().to_owned())
        .collect()
}

/// TS names a request by its own id, and after its dispatch by an approval id too.
fn request_id(task: &Value, value: &Value) -> String {
    if let Some(request) = text(value, "requestId") {
        return request.into();
    }
    let pending = &task["approval"]["pending"];
    match text(value, "approvalId") {
        Some(approval) if text(pending, "approvalId") == Some(approval) => {
            text(pending, "requestId").unwrap().into()
        }
        other => other.unwrap_or("none").into(),
    }
}

fn ts_report(terminal: &Value) -> Option<Report> {
    let reason = text(terminal, "reason").unwrap_or_default().to_owned();
    let retryable = is_true(terminal, "retryable");
    Some(match text(terminal, "kind")? {
        "complete" => Report::Completed { result: result() },
        "failed" => Report::Failed { reason, retryable },
        "declined" => Report::Declined { reason, retryable },
        "cancelled" => Report::Cancelled,
        other => panic!("unknown terminal {other}"),
    })
}

fn result() -> Digest {
    Digest::new("sha256:a").unwrap()
}

fn describe(report: &Report) -> (&'static str, String, bool) {
    match report {
        Report::Completed { .. } => ("completed", String::new(), false),
        Report::Failed { reason, retryable } => ("failed", reason.clone(), *retryable),
        Report::Declined { reason, retryable } => ("declined", reason.clone(), *retryable),
        Report::Cancelled => ("cancelled", String::new(), false),
        Report::Interrupted => ("interrupted", String::new(), false),
    }
}

fn observe_ts(case: &Value) -> Observed {
    let before = &case["snapshot"]["task"];
    let result = &case["result"];
    // The shutdown rows and T15 answer without a task. No other row does.
    let after = &result["task"];
    let state = match phase(after) {
        "none" if finished(&result["runner"]) => State::Ended,
        "none" if notes_cancel(&result["runner"]) => State::CancelNoted,
        "none" => State::None,
        "received" | "admitting" => State::Received,
        "claiming" if is_true(&after["claim"], "journaled") => State::Claiming,
        "claiming" => State::Received,
        "claimed" if waits_for_claim(case) => State::Claiming,
        "claimed" => State::Starting,
        "running" | "awaiting_approval" if ends(after) => State::Ending,
        "running" | "awaiting_approval" => State::Running(requests(after)),
        "terminalizing" | "retiring" | "declined" => State::Ending,
        "finished" => State::Ended,
        other => panic!("unknown phase {other}"),
    };
    let mut acts = Vec::new();
    for effect in result["effects"].as_array().unwrap() {
        let effect = &effect["effect"];
        let request = || request_id(before, effect);
        acts.push(match text(effect, "kind").unwrap() {
            "send.claim" => Act::Claim,
            "send.started" => Act::Start,
            "start.runtime" => Act::StartWorker,
            "release.lease" => Act::ReleaseWorkspace,
            "send.approval_request" => Act::Ask(request_id(after, effect)),
            // TS asks the Host in the event that this effect feeds back.
            "dispatch.next_approval" => match requests(after).first() {
                Some(next) => Act::Ask(next.clone()),
                None => continue,
            },
            "send.approval_resolved" => {
                Act::Tell(request(), text(effect, "decision") == Some("approve"))
            }
            "resolve.approval_promise" => Act::Answer(request(), is_true(effect, "approved")),
            "steer.session" => Act::Steer,
            _ => continue,
        });
    }
    Observed {
        state,
        report: ts_report(&after["terminal"]).as_ref().map(describe),
        acts,
    }
}

fn observe(before: Option<&Execution>, decision: &Decision) -> Observed {
    let (after, effects) = match decision {
        Decision::Commit { next, effects } => (Some(next), effects),
        Decision::Keep { effects } | Decision::Refuse { effects, .. } => (before, effects),
    };
    let state = match after.map(Execution::phase) {
        None => State::None,
        Some(Phase::Received) => State::Received,
        Some(Phase::Claiming { .. }) => State::Claiming,
        Some(Phase::Starting { .. }) => State::Starting,
        Some(Phase::Running { approvals, .. }) => {
            State::Running(approvals.iter().map(ToString::to_string).collect())
        }
        Some(Phase::Ending(_)) => State::Ending,
        Some(Phase::Ended { .. }) => State::Ended,
    };
    let allows = |verdict: &Verdict| *verdict == Verdict::Allow;
    let acts = effects
        .iter()
        .filter_map(|effect| match effect {
            Effect::Send(Message::Claim { .. }) => Some(Act::Claim),
            Effect::Send(Message::Start) => Some(Act::Start),
            Effect::StartWorker => Some(Act::StartWorker),
            Effect::ReleaseWorkspace => Some(Act::ReleaseWorkspace),
            Effect::AskHost { approval, .. } => Some(Act::Ask(approval.to_string())),
            Effect::TellHost { approval, allowed } => {
                Some(Act::Tell(approval.to_string(), *allowed))
            }
            Effect::Answer { approval, verdict } => {
                Some(Act::Answer(approval.to_string(), allows(verdict)))
            }
            Effect::Steer => Some(Act::Steer),
            Effect::Send(Message::Say(_)) | Effect::MessageDecided { .. } => {
                panic!("no agent said anything")
            }
            Effect::Persist
            | Effect::Acknowledge
            | Effect::Admit
            | Effect::Send(Message::Settle { .. })
            | Effect::RevokeTools
            | Effect::StopWorker
            | Effect::RefuseSteer(_) => None,
        })
        .collect();
    Observed {
        state,
        report: after.and_then(Execution::report).map(describe),
        acts,
    }
}

fn finished(runner: &Value) -> bool {
    !runner["finished"].as_array().unwrap().is_empty()
}

fn notes_cancel(runner: &Value) -> bool {
    !runner["pendingCancelled"].as_array().unwrap().is_empty()
}

/// TS starts the runtime after the accepted claim, but it has no phase for the time before.
fn waits_for_claim(case: &Value) -> bool {
    let event = text(&case["event"], "type").unwrap();
    ["claim.refused", "runtime.prestart_failed"].contains(&event)
}

/// Some TS cases hold a terminal or a cancellation in a phase that ends when it gets one.
fn ends(task: &Value) -> bool {
    task.get("terminal").is_some() || is_true(&task["cancel"], "requested")
}

/// Leads an execution to the state that stands for the TS snapshot.
fn state_before(case: &Value) -> Option<Execution> {
    let task = &case["snapshot"]["task"];
    let runner = Input::Admitted(Runner {
        executor: Executor::new("codex").unwrap(),
        steer: true,
    });
    let offer = Input::Offer(Offer {
        attempt: AttemptId::new("t1").unwrap(),
        agent: AgentId::new("agent-1").unwrap(),
        // TS compares the seal of a steer outside the reducer, so ST4 has a plain offer. The case
        // does not say which side the offer seals.
        seals_input: is_true(&task["offer"], "sealed") || is_true(&case["event"], "sealed"),
        seals_output: is_true(&task["offer"], "sealed"),
    });
    let fail = |report: Option<Report>| match report {
        Some(Report::Completed { result }) => Input::Completed { result },
        Some(Report::Cancelled) => Input::Cancel,
        Some(Report::Failed { reason, retryable } | Report::Declined { reason, retryable }) => {
            Input::Fail { reason, retryable }
        }
        // The table cases leave the terminal out.
        Some(Report::Interrupted) | None => Input::Fail {
            reason: "left out".into(),
            retryable: false,
        },
    };
    let report = ts_report(&task["terminal"]);
    let running = [
        offer.clone(),
        runner.clone(),
        Input::ClaimAccepted,
        Input::WorkerStarted,
    ];
    let inputs: Vec<Input> = match phase(task) {
        "none" if finished(&case["snapshot"]["runner"]) => running
            .into_iter()
            .chain([fail(None), Input::ReportAnswered, Input::WorkerStopped])
            .collect(),
        "none" => vec![],
        "claiming" if is_true(&task["claim"], "journaled") => vec![offer, runner],
        "received" | "admitting" | "claiming" => vec![offer],
        "claimed" if waits_for_claim(case) => vec![offer, runner],
        "claimed" if is_true(&task["cancel"], "requested") => {
            vec![offer, runner, Input::ClaimAccepted, Input::Cancel]
        }
        "claimed" => vec![offer, runner, Input::ClaimAccepted],
        "running" | "awaiting_approval" if ends(task) => running
            .into_iter()
            .chain([report.map_or(Input::Cancel, |report| fail(Some(report)))])
            .collect(),
        "running" | "awaiting_approval" => running
            .into_iter()
            .chain(
                requests(task)
                    .iter()
                    .map(|id| Input::ApprovalRequested(ApprovalId::new(id).unwrap())),
            )
            .collect(),
        "terminalizing" | "retiring" => running.into_iter().chain([fail(report)]).collect(),
        "declined" => vec![offer, fail(report)],
        "finished" => running
            .into_iter()
            .chain([fail(report), Input::ReportAnswered, Input::WorkerStopped])
            .collect(),
        other => panic!("unknown phase {other}"),
    };
    inputs.into_iter().fold(None, |state, input| {
        let Decision::Commit { next, .. } = decide(state.as_ref(), input.clone()) else {
            panic!("{input:?} did not change {state:?}");
        };
        Some(next)
    })
}

fn input(case: &Value) -> Input {
    let (task, event) = (&case["snapshot"]["task"], &case["event"]);
    let kind = text(event, "type").unwrap();
    // Where TS makes up a missing reason, the device has to do it.
    let reason = || {
        text(event, "reason")
            .or_else(|| text(&case["result"]["task"]["terminal"], "reason"))
            .unwrap_or_default()
            .to_owned()
    };
    let approval = || ApprovalId::new(request_id(task, event)).unwrap();
    match kind {
        "offer.received" => Input::Offer(Offer {
            attempt: AttemptId::new("t1").unwrap(),
            agent: AgentId::new("agent-1").unwrap(),
            seals_input: false,
            seals_output: false,
        }),
        "cancel.received" if text(event, "source") == Some("shutdown") => Input::Fail {
            reason: format!("daemon shutting down: {}", reason()),
            retryable: true,
        },
        "cancel.received" => Input::Cancel,
        "steer.received" => Input::Steer {
            sealed: is_true(event, "sealed"),
        },
        "claim.journaled" => Input::Admitted(Runner {
            executor: Executor::new("codex").unwrap(),
            steer: true,
        }),
        "claim.sent" => Input::ClaimAccepted,
        "claim.refused" => Input::ClaimRefused { reason: reason() },
        "runtime.started" => Input::WorkerStarted,
        "turn.ended" => Input::Completed { result: result() },
        "terminal.requested" if text(event, "kind") == Some("complete") => {
            Input::Completed { result: result() }
        }
        "terminal.close" if is_true(event, "ok") => Input::WorkerStopped,
        "terminal.close" => Input::StopFailed,
        "approval.requested" => Input::ApprovalRequested(approval()),
        "approval.decided" => {
            let verdict = if text(event, "decision") == Some("approve") {
                Verdict::Allow
            } else {
                Verdict::Deny { reason: reason() }
            };
            let approval = approval();
            if text(event, "origin") == Some("wire") {
                Input::HostDecided { approval, verdict }
            } else {
                Input::DeviceDecided { approval, verdict }
            }
        }
        "approval.withdrawn" => Input::DeviceDecided {
            approval: approval(),
            verdict: Verdict::Deny { reason: reason() },
        },
        failure if FAILURES.contains(&failure) => Input::Fail {
            reason: reason(),
            retryable: is_true(event, "retryable"),
        },
        other => panic!("{other} is neither compared nor listed"),
    }
}

#[test]
fn the_results_equal_the_typescript_reducer_except_where_listed() {
    let mut skipped = vec![0; NOT_PORTED.len()];
    let mut differing = vec![BTreeMap::new(); DIFFERENCES.len()];
    let mut equal = 0;
    let mut unexplained = Vec::new();
    for line in CASES.lines() {
        let case: Value = serde_json::from_str(line).unwrap();
        let event = text(&case["event"], "type").unwrap();
        if let Some(listed) = NOT_PORTED
            .iter()
            .position(|group| group.events.contains(&event))
        {
            skipped[listed] += 1;
            continue;
        }
        let before = state_before(&case);
        let input = input(&case);
        let decision = decide(before.as_ref(), input.clone());
        let mut expected = observe_ts(&case);
        let actual = observe(before.as_ref(), &decision);
        // A table case without a terminal got the report of `state_before`.
        if expected.report.is_none()
            && actual.report == before.as_ref().and_then(Execution::report).map(describe)
        {
            expected.report.clone_from(&actual.report);
        }
        // A cancellation has no reason here, because the coordinator already has it.
        if let Some(("cancelled", reason, _)) = &mut expected.report {
            reason.clear();
        }
        if expected == actual {
            equal += 1;
            continue;
        }
        let row = text(&case["result"], "rowId").unwrap();
        let phase = phase(&case["snapshot"]["task"]);
        match DIFFERENCES.iter().position(|difference| {
            difference.rows.contains(&row)
                && difference.events.contains(&event)
                && difference.phases.contains(&phase)
        }) {
            Some(listed) => {
                let result = format!("{:?} {:?} {:?}", actual.state, actual.report, actual.acts);
                *differing[listed].entry(result).or_insert(0) += 1;
            }
            None => unexplained.push(format!(
                "{row} {event} in {phase}\n  ts   {expected:?}\n  rust {actual:?}"
            )),
        }
    }
    assert!(unexplained.is_empty(), "{}", unexplained.join("\n"));
    assert_eq!(equal, 229, "matching cases");
    assert_eq!(
        differing.iter().flat_map(|d| d.values()).sum::<usize>(),
        79,
        "documented differences"
    );
    assert_eq!(
        skipped.iter().sum::<usize>(),
        296,
        "cases without a direct comparison"
    );
    for (count, group) in skipped.into_iter().zip(NOT_PORTED) {
        assert_eq!(count, group.count, "{}: {}", group.owner, group.why);
    }
    for (results, difference) in differing.iter().zip(DIFFERENCES) {
        let expected: BTreeMap<String, usize> = difference
            .results
            .iter()
            .map(|(count, result)| ((*result).to_owned(), *count))
            .collect();
        assert_eq!(
            *results, expected,
            "{}: {}",
            difference.owner, difference.why
        );
    }
}
