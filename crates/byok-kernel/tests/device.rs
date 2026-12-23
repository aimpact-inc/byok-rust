//! Checks the device rules over every reachable state and every input, not over chosen examples.
#![allow(clippy::unwrap_used)]

use byok_kernel::attempt::Report;
use byok_kernel::device::{
    Decision, Effect, Execution, Input, MAX_WAITING_APPROVALS, Message, NotSteered, Offer, Open,
    OpenFault, Phase, Refusal, Runner, SEALED_KEY_UNAVAILABLE, Verdict, decide,
};
use byok_kernel::{AgentId, ApprovalId, AttemptId, Digest, Executor, MessageId};
use std::collections::{HashSet, VecDeque};

type State = Option<Execution>;

fn approval(id: &str) -> ApprovalId {
    ApprovalId::new(id).unwrap()
}

fn message(id: &str) -> MessageId {
    MessageId::new(id).unwrap()
}

fn offer(seals_input: bool, seals_output: bool) -> Input {
    Input::Offer(Offer {
        attempt: AttemptId::new("attempt-1").unwrap(),
        agent: AgentId::new("agent-1").unwrap(),
        seals_input,
        seals_output,
    })
}

fn runner(executor: &str, steer: bool) -> Runner {
    Runner {
        executor: Executor::new(executor).unwrap(),
        steer,
    }
}

fn deny() -> Verdict {
    Verdict::Deny {
        reason: "no".into(),
    }
}

fn inputs() -> Vec<Input> {
    let mut all = vec![
        offer(false, false),
        offer(true, false),
        offer(false, true),
        offer(true, true),
        Input::Cancel,
        Input::Steer { sealed: false },
        Input::Steer { sealed: true },
        Input::ClaimAccepted,
        Input::ClaimRefused {
            reason: "taken".into(),
        },
        Input::ReportAnswered,
        Input::ReportTooEarly,
        Input::Admitted(runner("codex", true)),
        Input::Admitted(runner("pi", false)),
        Input::Fail {
            reason: "broken".into(),
            retryable: true,
        },
        Input::Unopenable(OpenFault::KeyUnavailable),
        Input::Unopenable(OpenFault::OpenFailed),
        Input::Unopenable(OpenFault::ContentMismatch),
        Input::Unopenable(OpenFault::PolicyMismatch),
        Input::Unsealable,
        Input::WorkerStarted,
        Input::Completed {
            result: Digest::new("sha256:a").unwrap(),
        },
        Input::Completed {
            result: Digest::new("sha256:b").unwrap(),
        },
        Input::WorkerStopped,
        Input::StopFailed,
        Input::Recover,
    ];
    for id in ["a", "b"] {
        all.push(Input::Say(message(id)));
        for accepted in [true, false] {
            all.push(Input::MessageDecided {
                message: message(id),
                accepted,
            });
        }
    }
    for id in ["a", "b", "c"] {
        all.push(Input::ApprovalRequested(approval(id)));
        for verdict in [Verdict::Allow, deny()] {
            all.push(Input::HostDecided {
                approval: approval(id),
                verdict: verdict.clone(),
            });
            all.push(Input::DeviceDecided {
                approval: approval(id),
                verdict,
            });
        }
    }
    all
}

fn effects(decision: &Decision) -> &[Effect] {
    match decision {
        Decision::Commit { effects, .. }
        | Decision::Keep { effects }
        | Decision::Refuse { effects, .. } => effects,
    }
}

fn after(before: &State, decision: &Decision) -> State {
    match decision {
        Decision::Commit { next, .. } => Some(next.clone()),
        Decision::Keep { .. } | Decision::Refuse { .. } => before.clone(),
    }
}

struct Edge {
    before: State,
    input: Input,
    decision: Decision,
    after: State,
}

/// Every reachable state with every input.
fn edges() -> Vec<Edge> {
    let mut seen = HashSet::from([None]);
    let mut queue = VecDeque::from([None]);
    let mut edges = Vec::new();
    while let Some(before) = queue.pop_front() {
        for input in inputs() {
            let decision = decide(before.as_ref(), input.clone());
            let after = after(&before, &decision);
            if seen.insert(after.clone()) {
                queue.push_back(after.clone());
            }
            edges.push(Edge {
                before: before.clone(),
                input,
                decision,
                after,
            });
        }
    }
    edges
}

/// How far an execution is. No input may lead back.
fn rank(state: &State) -> u8 {
    match state.as_ref().map(Execution::phase) {
        None => 0,
        Some(Phase::Received) => 1,
        Some(Phase::Claiming { .. }) => 2,
        Some(Phase::Starting { .. }) => 3,
        Some(Phase::Running { .. }) => 4,
        Some(Phase::Ending(ending)) => match ending.open() {
            Open::WorkerAndAnswer => 5,
            Open::Worker | Open::Answer => 6,
        },
        Some(Phase::Ended { .. }) => 7,
    }
}

fn is_host_message(input: &Input) -> bool {
    match input {
        Input::Offer(_)
        | Input::Cancel
        | Input::Steer { .. }
        | Input::HostDecided { .. }
        | Input::MessageDecided { .. } => true,
        Input::ClaimAccepted
        | Input::ClaimRefused { .. }
        | Input::ReportAnswered
        | Input::ReportTooEarly
        | Input::Admitted(_)
        | Input::Fail { .. }
        | Input::Unopenable(_)
        | Input::Unsealable
        | Input::WorkerStarted
        | Input::Say(_)
        | Input::Completed { .. }
        | Input::WorkerStopped
        | Input::StopFailed
        | Input::ApprovalRequested(_)
        | Input::DeviceDecided { .. }
        | Input::Recover => false,
    }
}

#[test]
fn a_change_is_persisted_before_every_other_effect() {
    for Edge {
        before,
        input,
        decision,
        after,
    } in edges()
    {
        let effects = effects(&decision);
        let persists: Vec<_> = (0..effects.len())
            .filter(|&index| effects[index] == Effect::Persist)
            .collect();
        let expected: &[usize] = if matches!(decision, Decision::Commit { .. }) {
            assert_ne!(before, after, "{input:?}");
            &[0]
        } else {
            &[]
        };
        assert_eq!(persists, expected, "{before:?} {input:?}");
    }
}

#[test]
fn every_message_of_the_coordinator_is_acknowledged_once_and_after_what_it_causes_to_be_sent() {
    for edge in edges() {
        let mut parts = effects(&edge.decision).split(|effect| *effect == Effect::Acknowledge);
        parts.next();
        let after: Vec<_> = parts.collect();
        assert!(!after.iter().copied().flatten().any(|effect| matches!(
            effect,
            Effect::Send(_)
                | Effect::AskHost { .. }
                | Effect::TellHost { .. }
                | Effect::RefuseSteer(_)
        )));
        assert_eq!(
            after.len(),
            usize::from(is_host_message(&edge.input)),
            "{:?} {:?}",
            edge.before,
            edge.input
        );
        // What the acknowledgement lets the coordinator forget is in the stored state.
        if matches!(edge.input, Input::Offer(_)) {
            assert!(edge.after.is_some());
        } else if edge.input == Input::Cancel {
            assert!(edge.after.is_none_or(|e| e.report().is_some()));
        }
    }
}

#[test]
fn an_execution_only_moves_forward_and_an_input_commits_once() {
    for edge in edges() {
        assert!(rank(&edge.before) <= rank(&edge.after), "{:?}", edge.input);
        if matches!(edge.decision, Decision::Commit { .. }) {
            let again = decide(edge.after.as_ref(), edge.input.clone());
            assert!(
                !matches!(again, Decision::Commit { .. }),
                "{:?} {:?}",
                edge.before,
                edge.input
            );
        }
    }
}

#[test]
fn a_worker_starts_only_from_an_accepted_claim() {
    for edge in edges() {
        if effects(&edge.decision).contains(&Effect::StartWorker) {
            assert_eq!(edge.input, Input::ClaimAccepted);
            assert_eq!((rank(&edge.before), rank(&edge.after)), (2, 3));
        }
    }
}

#[test]
fn every_state_recovers_without_a_second_start() {
    for edge in edges() {
        let (Input::Recover, Some(before)) = (&edge.input, &edge.before) else {
            continue;
        };
        let effects = effects(&edge.decision);
        assert!(!effects.contains(&Effect::StartWorker));
        match before.phase() {
            Phase::Received => assert_eq!(effects, [Effect::Admit]),
            Phase::Claiming { .. } | Phase::Starting { .. } | Phase::Running { .. } => {
                assert_eq!(edge.after.unwrap().report(), Some(&Report::Interrupted));
            }
            Phase::Ending(_) | Phase::Ended { .. } => {
                assert_eq!(edge.after.as_ref(), Some(before));
                let open = matches!(before.phase(), Phase::Ending(e) if e.open() != Open::Answer);
                assert_eq!(effects.contains(&Effect::StopWorker), open);
            }
        }
    }
}

#[test]
fn a_report_that_came_too_early_goes_out_again_and_nothing_else_happens() {
    for edge in edges() {
        if edge.input != Input::ReportTooEarly {
            continue;
        }
        let effects = effects(&edge.decision);
        assert!(!matches!(edge.decision, Decision::Commit { .. }));
        assert!(effects.iter().all(|e| matches!(e, Effect::Send(_))));
        // The report of a cancellation is sent when the worker has stopped.
        let sent = edge.before.as_ref().is_some_and(|before| {
            matches!(before.phase(), Phase::Ending(e) if e.open() == Open::Answer
                || (e.open() == Open::WorkerAndAnswer
                    && before.report() != Some(&Report::Cancelled)))
        });
        assert_eq!(!effects.is_empty(), sent, "{:?}", edge.before);
        if sent {
            let recovered = decide(edge.before.as_ref(), Input::Recover);
            assert!(self::effects(&recovered).starts_with(effects));
        }
    }
}

#[test]
fn a_steer_that_does_not_reach_the_runtime_is_refused_with_its_cause() {
    for edge in edges() {
        let Input::Steer { sealed } = edge.input else {
            continue;
        };
        let refused = effects(&edge.decision).iter().find_map(|effect| {
            if let Effect::RefuseSteer(cause) = effect {
                Some(*cause)
            } else {
                None
            }
        });
        let expected = match &edge.before {
            // The coordinator has no code for this refusal.
            Some(before) if before.offer().seals_input != sealed => None,
            Some(before) => match before.phase() {
                Phase::Running { runner, .. } => (!runner.steer).then_some(NotSteered::Unsupported),
                Phase::Received
                | Phase::Claiming { .. }
                | Phase::Starting { .. }
                | Phase::Ending(_)
                | Phase::Ended { .. } => Some(NotSteered::NotActive),
            },
            None => Some(NotSteered::NotActive),
        };
        assert_eq!(refused, expected, "{:?}", edge.before);
    }
}

#[test]
fn a_workspace_is_released_only_when_no_worker_can_run() {
    for edge in edges() {
        if effects(&edge.decision).contains(&Effect::ReleaseWorkspace) {
            let ended_before_start = rank(&edge.before) <= 2;
            let after = edge.after.as_ref().unwrap();
            let proven = matches!(after.phase(), Phase::Ended { .. })
                || matches!(after.phase(), Phase::Ending(e) if e.open() == Open::Answer);
            assert!(proven, "{:?} {:?}", edge.before, edge.input);
            let was_open = matches!(
                edge.before.as_ref().unwrap().phase(),
                Phase::Ending(e) if e.open() != Open::Answer
            );
            assert!(ended_before_start || !was_open || edge.input == Input::WorkerStopped);
        }
        if edge.input == Input::StopFailed {
            assert_eq!(edge.before, edge.after);
        }
    }
}

#[test]
fn the_end_of_a_started_execution_revokes_its_tools_and_then_stops_its_worker() {
    for edge in edges() {
        if matches!(rank(&edge.before), 3 | 4) && rank(&edge.after) > 4 {
            let effects = effects(&edge.decision);
            let revoked = effects.iter().position(|e| *e == Effect::RevokeTools);
            assert!(revoked.is_some());
            assert_eq!(effects.last(), Some(&Effect::StopWorker));
        }
    }
}

#[test]
fn a_report_is_fixed_once_and_sent_unchanged() {
    for edge in edges() {
        if let Some(report) = edge.before.as_ref().and_then(Execution::report) {
            assert_eq!(edge.after.as_ref().unwrap().report(), Some(report));
        }
        for effect in effects(&edge.decision) {
            if let Effect::Send(Message::Settle { report, .. }) = effect {
                assert_eq!(edge.after.as_ref().unwrap().report(), Some(report));
            }
        }
    }
}

#[test]
fn what_the_agent_said_is_sent_until_the_host_decides_and_a_completion_needs_its_consent() {
    let mut decided = HashSet::new();
    for edge in edges() {
        let said = |effect: &Effect| {
            if let Effect::Send(Message::Say(message)) = effect {
                Some(message.clone())
            } else {
                None
            }
        };
        let effects = effects(&edge.decision);
        let sent: Vec<_> = effects.iter().filter_map(said).collect();
        // Only the first message is ever sent, and before the report.
        assert!(sent.len() <= 1);
        if let Some(sent) = sent.first() {
            let open = decide(
                edge.after.as_ref(),
                Input::MessageDecided {
                    message: sent.clone(),
                    accepted: true,
                },
            );
            assert!(matches!(open, Decision::Commit { .. }), "it was decided");
            let settle = |e: &Effect| matches!(e, Effect::Send(Message::Settle { .. }));
            let last = effects.iter().position(settle);
            assert!(last.is_none_or(|last| said(&effects[last - 1]).is_some()));
        }
        if let Input::Say(message) = &edge.input {
            let is_new = matches!(edge.decision, Decision::Commit { .. });
            assert_eq!(sent, Vec::from_iter(is_new.then(|| message.clone())));
        } else if !matches!(edge.input, Input::Recover | Input::ReportTooEarly) {
            assert!(sent.is_empty(), "{:?}", edge.input);
        }
        if let (Input::MessageDecided { accepted, .. }, Decision::Commit { next, .. }) =
            (&edge.input, &edge.decision)
            && matches!(next.phase(), Phase::Running { .. })
        {
            let result = Digest::new("sha256:a").unwrap();
            let completed = decide(Some(next), Input::Completed { result });
            assert_eq!(matches!(completed, Decision::Commit { .. }), *accepted);
            let recovered = decide(Some(next), Input::Recover);
            assert!(self::effects(&recovered).iter().all(|e| said(e).is_none()));
            decided.insert(*accepted);
        }
    }
    assert_eq!(decided.len(), 2);
}

#[test]
fn a_cancellation_is_reported_only_after_the_work_stopped() {
    for edge in edges() {
        let cancelled = effects(&edge.decision).iter().any(|effect| {
            matches!(
                effect,
                Effect::Send(Message::Settle {
                    report: Report::Cancelled,
                    ..
                })
            )
        });
        if cancelled {
            let after = edge.after.unwrap();
            assert!(matches!(after.phase(), Phase::Ending(e) if e.open() == Open::Answer));
        }
    }
}

#[test]
fn sealed_content_never_leaves_or_enters_in_plaintext() {
    let codes = [
        SEALED_KEY_UNAVAILABLE,
        "sealed_open_failed",
        "sealed_content_mac_mismatch",
        "sealing_policy_mismatch",
    ];
    let mut offers = HashSet::new();
    for edge in edges() {
        let Some(after) = &edge.after else { continue };
        let Offer {
            seals_input,
            seals_output,
            ..
        } = *after.offer();
        offers.insert((seals_input, seals_output));
        if let Some(before) = &edge.before {
            assert_eq!(before.offer(), after.offer());
        }
        for effect in effects(&edge.decision) {
            // Every field is named, so that a new one has to be judged here.
            match effect {
                Effect::Send(Message::Settle {
                    executor: _,
                    report,
                    sealed,
                }) => {
                    let without_content = match report {
                        Report::Completed { result: _ } => false,
                        Report::Failed { reason, retryable }
                        | Report::Declined { reason, retryable } => {
                            codes.contains(&reason.as_str()) && !retryable
                        }
                        Report::Cancelled | Report::Interrupted => true,
                    };
                    assert_eq!(*sealed, seals_output && !without_content, "{report:?}");
                }
                Effect::AskHost {
                    approval: _,
                    sealed,
                } => assert_eq!(*sealed, seals_output),
                Effect::Steer => {
                    let sealed = seals_input;
                    assert_eq!(edge.input, Input::Steer { sealed });
                }
                // It is sealed for a category of its own, and no offer that has it is admitted.
                Effect::Send(Message::Say(_)) => {}
                // These leave the device, and hold no content.
                Effect::Send(Message::Claim { executor: _ } | Message::Start)
                | Effect::TellHost {
                    approval: _,
                    allowed: _,
                }
                | Effect::Acknowledge
                | Effect::RefuseSteer(_) => {}
                // These stay on the device.
                Effect::Persist
                | Effect::Admit
                | Effect::StartWorker
                | Effect::RevokeTools
                | Effect::StopWorker
                | Effect::ReleaseWorkspace
                | Effect::MessageDecided { accepted: _ }
                | Effect::Answer {
                    approval: _,
                    verdict: _,
                } => {}
            }
        }
        if let (Input::Steer { sealed }, Some(Phase::Running { runner, .. })) =
            (&edge.input, edge.before.as_ref().map(Execution::phase))
        {
            let applied = effects(&edge.decision).contains(&Effect::Steer);
            assert_eq!(applied, runner.steer && *sealed == seals_input);
        }
    }
    assert_eq!(offers.len(), 4);
}

#[test]
fn a_missing_key_ends_only_an_execution_that_needs_it() {
    let open = Input::Unopenable(OpenFault::KeyUnavailable);
    for (seals_input, seals_output) in [(false, false), (true, false), (false, true), (true, true)]
    {
        let stored = after(&None, &decide(None, offer(seals_input, seals_output)));
        for (input, needs_key) in [
            (open.clone(), seals_input || seals_output),
            (Input::Unsealable, seals_output),
        ] {
            let decision = decide(stored.as_ref(), input);
            if needs_key {
                let declined = Report::Declined {
                    reason: SEALED_KEY_UNAVAILABLE.into(),
                    retryable: false,
                };
                assert_eq!(after(&stored, &decision).unwrap().report(), Some(&declined));
            } else {
                let (cause, effects) = (Refusal::NotSealed, vec![]);
                assert_eq!(decision, Decision::Refuse { cause, effects });
            }
        }
    }
}

#[test]
fn the_host_sees_one_request_at_a_time_and_every_request_is_answered() {
    let waiting = |state: &State| match state.as_ref().map(Execution::phase) {
        Some(Phase::Running { approvals, .. }) => approvals.clone(),
        _ => Vec::new(),
    };
    for edge in edges() {
        let (before, after) = (waiting(&edge.before), waiting(&edge.after));
        let effects = effects(&edge.decision);
        let asked: Vec<_> = effects
            .iter()
            .filter_map(|effect| {
                if let Effect::AskHost { approval, .. } = effect {
                    Some(approval)
                } else {
                    None
                }
            })
            .collect();
        let expected = after.first().filter(|head| before.first() != Some(head));
        assert_eq!(asked, Vec::from_iter(expected), "{:?}", edge.input);

        let answered = |id: &ApprovalId| {
            effects
                .iter()
                .any(|e| matches!(e, Effect::Answer { approval, .. } if approval == id))
        };
        for id in before.iter().filter(|id| !after.contains(id)) {
            assert!(answered(id) || effects.contains(&Effect::RevokeTools));
        }
        if let Input::ApprovalRequested(id) = &edge.input {
            assert!(after.contains(id) || answered(id));
        }
        let told = effects.iter().any(|e| matches!(e, Effect::TellHost { .. }));
        let head_decided_here = matches!(&edge.input, Input::DeviceDecided { approval, .. }
            if before.first() == Some(approval));
        assert_eq!(told, head_decided_here);
    }
}

#[test]
fn waiting_requests_are_bounded() {
    let mut state = None;
    let mut feed = |input| {
        let decision = decide(state.as_ref(), input);
        state = after(&state, &decision);
        decision
    };
    feed(offer(false, false));
    feed(Input::Admitted(runner("codex", true)));
    feed(Input::ClaimAccepted);
    feed(Input::WorkerStarted);
    for number in 0..=MAX_WAITING_APPROVALS {
        let request = Input::ApprovalRequested(approval(&number.to_string()));
        assert!(matches!(feed(request), Decision::Commit { .. }));
    }
    let Decision::Refuse { cause, effects } = feed(Input::ApprovalRequested(approval("more")))
    else {
        panic!("the request was accepted");
    };
    assert_eq!(cause, Refusal::TooManyApprovals);
    assert!(matches!(
        effects.as_slice(),
        [Effect::Answer {
            verdict: Verdict::Deny { .. },
            ..
        }]
    ));
}

#[test]
fn every_state_survives_the_journal() {
    let states: HashSet<_> = edges().into_iter().filter_map(|edge| edge.after).collect();
    for state in states {
        let stored = serde_json::to_string(&state).unwrap();
        assert_eq!(serde_json::from_str::<Execution>(&stored).unwrap(), state);
    }
}

/// A journal outlives the version of the device that wrote it.
#[test]
fn the_journal_format_is_fixed() {
    fn step(before: &State, input: Input, phase: &str) -> State {
        let state = after(before, &decide(before.as_ref(), input));
        let stored = format!(
            r#"{{"attempt":"attempt-1","agent":"agent-1","seals_input":true,"seals_output":false,"phase":{phase}}}"#
        );
        assert_eq!(serde_json::to_string(&state).unwrap(), stored);
        assert_eq!(serde_json::from_str::<State>(&stored).unwrap(), state);
        state
    }

    let received = step(&None, offer(true, false), r#"{"phase":"received"}"#);
    let failure = || Input::Fail {
        reason: "broken".into(),
        retryable: true,
    };
    step(
        &received,
        failure(),
        r#"{"phase":"ending","executor":null,"report":{"kind":"declined","reason":"broken","retryable":true},"sealed":false,"open":"answer"}"#,
    );
    let claiming = step(
        &received,
        Input::Admitted(runner("codex", true)),
        r#"{"phase":"claiming","runner":{"executor":"codex","steer":true}}"#,
    );
    step(
        &claiming,
        Input::Recover,
        r#"{"phase":"ending","executor":"codex","report":{"kind":"interrupted"},"sealed":false,"open":"answer"}"#,
    );
    let starting = step(
        &claiming,
        Input::ClaimAccepted,
        r#"{"phase":"starting","runner":{"executor":"codex","steer":true}}"#,
    );
    step(
        &starting,
        Input::Cancel,
        r#"{"phase":"ending","executor":"codex","report":{"kind":"cancelled"},"sealed":false,"open":"worker_and_answer"}"#,
    );
    let running = step(
        &starting,
        Input::WorkerStarted,
        r#"{"phase":"running","runner":{"executor":"codex","steer":true},"approvals":[]}"#,
    );
    step(
        &running,
        Input::Completed {
            result: Digest::new("sha256:a").unwrap(),
        },
        r#"{"phase":"ending","executor":"codex","report":{"kind":"completed","result":"sha256:a"},"sealed":false,"open":"worker_and_answer"}"#,
    );
    let state = step(
        &running,
        Input::Say(message("a")),
        r#"{"phase":"running","runner":{"executor":"codex","steer":true},"approvals":[]},"said":{"message":"a","accepted":null}"#,
    );
    step(
        &state,
        Input::MessageDecided {
            message: message("a"),
            accepted: true,
        },
        r#"{"phase":"running","runner":{"executor":"codex","steer":true},"approvals":[]},"said":{"message":"a","accepted":true}"#,
    );
    let waiting = step(
        &running,
        Input::ApprovalRequested(approval("a")),
        r#"{"phase":"running","runner":{"executor":"codex","steer":true},"approvals":["a"]}"#,
    );
    let failed = step(
        &waiting,
        failure(),
        r#"{"phase":"ending","executor":"codex","report":{"kind":"failed","reason":"broken","retryable":true},"sealed":false,"open":"worker_and_answer"}"#,
    );
    let stopping = step(
        &failed,
        Input::ReportAnswered,
        r#"{"phase":"ending","executor":"codex","report":{"kind":"failed","reason":"broken","retryable":true},"sealed":false,"open":"worker"}"#,
    );
    step(
        &stopping,
        Input::WorkerStopped,
        r#"{"phase":"ended","report":{"kind":"failed","reason":"broken","retryable":true}}"#,
    );
}
