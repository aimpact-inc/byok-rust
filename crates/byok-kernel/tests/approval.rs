//! Exhaustive Cartesian-product tests for `byok_kernel::approval`.
#![allow(clippy::unwrap_used)]

use byok_kernel::approval::{
    Command, Decision, HeadApproval, MAX_SETTLED_HISTORY, Refusal, Verdict, decide,
    decide_with_history, remember_settled, should_close,
};
use byok_kernel::attempt::{self, Attempt, Phase};
use byok_kernel::{AgentId, ApprovalId, AttemptId, Digest, Executor, InstallationId};

fn id(text: &str) -> ApprovalId {
    ApprovalId::new(text).unwrap()
}

fn attempt_in(phase_name: &str) -> Attempt {
    let by = InstallationId::new("dev-1").unwrap();
    let executor = Executor::new("pi").unwrap();
    let (offered, _) = Attempt::offer(
        AttemptId::new("run-1.1").unwrap(),
        by.clone(),
        AgentId::new("agent-1").unwrap(),
    );
    let step = |attempt: Attempt, cmd| match attempt.decide(cmd).unwrap() {
        attempt::Decision::Commit { next, .. } => next,
        attempt::Decision::Replay => attempt,
    };
    let claimed = step(
        offered.clone(),
        attempt::Command::Claim {
            by: by.clone(),
            executor: executor.clone(),
        },
    );
    let running = step(claimed.clone(), attempt::Command::Start { by: by.clone() });
    let cancelling = step(
        running.clone(),
        attempt::Command::Cancel {
            reason: "stop".into(),
        },
    );
    let settled = step(
        running.clone(),
        attempt::Command::Settle {
            by,
            executor: Some(executor),
            report: attempt::Report::Completed {
                result: Digest::new(format!("sha256:{}", "a".repeat(64))).unwrap(),
            },
        },
    );
    match phase_name {
        "offered" => {
            assert!(matches!(offered.phase(), Phase::Offered));
            offered
        }
        "claimed" => {
            assert!(matches!(claimed.phase(), Phase::Claimed { .. }));
            claimed
        }
        "running" => {
            assert!(matches!(running.phase(), Phase::Running { .. }));
            running
        }
        "cancelling" => {
            assert!(matches!(cancelling.phase(), Phase::Cancelling { .. }));
            cancelling
        }
        "settled" => {
            assert!(matches!(settled.phase(), Phase::Settled { .. }));
            settled
        }
        other => panic!("unexpected phase {other}"),
    }
}

fn all_states() -> Vec<HeadApproval> {
    let a1 = id("a1");
    let verdicts = [
        Verdict::Approve,
        Verdict::Reject { reason: None },
        Verdict::Reject {
            reason: Some("policy".into()),
        },
    ];
    let mut states = vec![
        HeadApproval::Idle,
        HeadApproval::Waiting {
            approval_id: a1.clone(),
        },
        HeadApproval::Closed,
    ];
    for verdict in verdicts {
        states.push(HeadApproval::Decided {
            approval_id: a1.clone(),
            verdict: verdict.clone(),
        });
        states.push(HeadApproval::Resolved {
            approval_id: a1.clone(),
            verdict,
        });
    }
    states
}

fn all_commands() -> Vec<Command> {
    let mut commands = vec![Command::Close];
    for approval in [id("a1"), id("a2")] {
        commands.push(Command::Await {
            approval_id: approval.clone(),
        });
        for verdict in [
            Verdict::Approve,
            Verdict::Reject { reason: None },
            Verdict::Reject {
                reason: Some("policy".into()),
            },
            Verdict::Reject {
                reason: Some("other".into()),
            },
        ] {
            commands.push(Command::Decide {
                approval_id: approval.clone(),
                verdict: verdict.clone(),
            });
            commands.push(Command::ResolveLocal {
                approval_id: approval.clone(),
                verdict,
            });
        }
    }
    commands
}

#[test]
fn exhaustive_cartesian_product_of_phase_state_and_command() {
    let phases = ["offered", "claimed", "running", "cancelling", "settled"];
    let states = all_states();
    let commands = all_commands();
    let mut checked = 0usize;

    for phase_name in phases {
        let attempt = attempt_in(phase_name);
        let closing = matches!(
            attempt.phase(),
            Phase::Cancelling { .. } | Phase::Settled { .. }
        );
        let running = matches!(attempt.phase(), Phase::Running { .. });
        assert_eq!(should_close(&attempt), closing, "phase={phase_name}");

        for state in &states {
            for command in &commands {
                checked += 1;
                let got = decide(&attempt, state, command.clone());
                let expected = oracle(running, closing, state, command);
                assert_eq!(
                    got, expected,
                    "phase={phase_name} state={state:?} command={command:?}"
                );
            }
        }
    }

    assert_eq!(checked, 5 * 9 * 19);
}

fn oracle(
    running: bool,
    closing: bool,
    state: &HeadApproval,
    command: &Command,
) -> Result<Decision, Refusal> {
    match command {
        Command::Close => {
            if !closing {
                Err(Refusal::AttemptNotClosing)
            } else if matches!(state, HeadApproval::Closed) {
                Ok(Decision::Replay)
            } else {
                Ok(Decision::Commit {
                    next: HeadApproval::Closed,
                    send_verdict: false,
                })
            }
        }
        Command::Await { approval_id } => {
            if closing {
                return Err(Refusal::AttemptClosed);
            }
            if !running {
                return Err(Refusal::AttemptNotRunning);
            }
            match state {
                HeadApproval::Idle => Ok(Decision::Commit {
                    next: HeadApproval::Waiting {
                        approval_id: approval_id.clone(),
                    },
                    send_verdict: false,
                }),
                HeadApproval::Waiting { approval_id: cur } => {
                    if cur == approval_id {
                        Ok(Decision::Replay)
                    } else {
                        Err(Refusal::AlreadyWaiting)
                    }
                }
                HeadApproval::Decided {
                    approval_id: cur, ..
                }
                | HeadApproval::Resolved {
                    approval_id: cur, ..
                } => {
                    if cur == approval_id {
                        Ok(Decision::Replay)
                    } else {
                        Ok(Decision::Commit {
                            next: HeadApproval::Waiting {
                                approval_id: approval_id.clone(),
                            },
                            send_verdict: false,
                        })
                    }
                }
                HeadApproval::Closed => Err(Refusal::Closed),
            }
        }
        Command::Decide {
            approval_id,
            verdict,
        } => {
            if closing {
                return Err(Refusal::AttemptClosed);
            }
            if !running {
                return Err(Refusal::AttemptNotRunning);
            }
            match state {
                HeadApproval::Idle => Err(Refusal::NotWaiting),
                HeadApproval::Waiting { approval_id: cur } => {
                    if cur == approval_id {
                        Ok(Decision::Commit {
                            next: HeadApproval::Decided {
                                approval_id: approval_id.clone(),
                                verdict: verdict.clone(),
                            },
                            send_verdict: true,
                        })
                    } else {
                        Err(Refusal::NotWaiting)
                    }
                }
                HeadApproval::Decided {
                    approval_id: cur,
                    verdict: cur_v,
                } => {
                    if cur != approval_id {
                        Err(Refusal::NotWaiting)
                    } else if cur_v == verdict {
                        Ok(Decision::Replay)
                    } else {
                        Err(Refusal::Conflict)
                    }
                }
                HeadApproval::Resolved {
                    approval_id: cur,
                    verdict: cur_v,
                } => {
                    if cur != approval_id {
                        Err(Refusal::NotWaiting)
                    } else if cur_v.same_decision(verdict) {
                        Ok(Decision::Replay)
                    } else {
                        Err(Refusal::Conflict)
                    }
                }
                HeadApproval::Closed => Err(Refusal::Closed),
            }
        }
        Command::ResolveLocal {
            approval_id,
            verdict,
        } => {
            if closing {
                return Err(Refusal::AttemptClosed);
            }
            if !running {
                return Err(Refusal::AttemptNotRunning);
            }
            match state {
                HeadApproval::Idle => Err(Refusal::NotWaiting),
                HeadApproval::Waiting { approval_id: cur } => {
                    if cur == approval_id {
                        Ok(Decision::Commit {
                            next: HeadApproval::Resolved {
                                approval_id: approval_id.clone(),
                                verdict: verdict.clone(),
                            },
                            send_verdict: false,
                        })
                    } else {
                        Err(Refusal::NotWaiting)
                    }
                }
                HeadApproval::Decided {
                    approval_id: cur,
                    verdict: cur_v,
                } => {
                    if cur != approval_id {
                        Err(Refusal::NotWaiting)
                    } else if cur_v.same_decision(verdict) {
                        Ok(Decision::Replay)
                    } else {
                        Ok(Decision::Commit {
                            next: HeadApproval::Resolved {
                                approval_id: approval_id.clone(),
                                verdict: verdict.clone(),
                            },
                            send_verdict: false,
                        })
                    }
                }
                HeadApproval::Resolved {
                    approval_id: cur,
                    verdict: cur_v,
                } => {
                    if cur != approval_id {
                        Err(Refusal::NotWaiting)
                    } else if cur_v == verdict {
                        Ok(Decision::Replay)
                    } else {
                        Err(Refusal::Conflict)
                    }
                }
                HeadApproval::Closed => Err(Refusal::Closed),
            }
        }
    }
}

#[test]
fn settled_history_replays_late_await_and_stays_bounded() {
    let running = attempt_in("running");
    let cancelling = attempt_in("cancelling");
    let mut state = HeadApproval::Idle;
    let mut history = Vec::new();

    for index in 0..(MAX_SETTLED_HISTORY + 5) {
        let approval_id = id(&format!("a{index}"));
        let Decision::Commit { next, .. } = decide_with_history(
            &running,
            &state,
            &history,
            Command::Await {
                approval_id: approval_id.clone(),
            },
        )
        .unwrap() else {
            panic!("expected commit for {approval_id}");
        };
        remember_settled(&mut history, &state, &next);
        state = next;

        let cmd = if index % 2 == 0 {
            Command::Decide {
                approval_id: approval_id.clone(),
                verdict: Verdict::Approve,
            }
        } else {
            Command::ResolveLocal {
                approval_id: approval_id.clone(),
                verdict: Verdict::Reject { reason: None },
            }
        };
        let Decision::Commit { next, send_verdict } =
            decide_with_history(&running, &state, &history, cmd).unwrap()
        else {
            panic!("expected commit for verdict {approval_id}");
        };
        assert_eq!(send_verdict, index % 2 == 0);
        remember_settled(&mut history, &state, &next);
        state = next;
    }

    assert_eq!(history.len(), MAX_SETTLED_HISTORY);
    // The newest evicted-from-head id replays; an older evicted id is no longer in history.
    let recent = id(&format!("a{}", MAX_SETTLED_HISTORY));
    assert!(history.contains(&recent));
    let Decision::Commit { next, .. } = decide_with_history(
        &running,
        &state,
        &history,
        Command::Await {
            approval_id: id("latest"),
        },
    )
    .unwrap() else {
        panic!("expected commit for latest");
    };
    remember_settled(&mut history, &state, &next);
    state = next;
    assert_eq!(history.len(), MAX_SETTLED_HISTORY);
    assert_eq!(
        decide_with_history(
            &running,
            &state,
            &history,
            Command::Await {
                approval_id: recent,
            },
        ),
        Ok(Decision::Replay)
    );
    assert_eq!(
        decide_with_history(
            &running,
            &state,
            &history,
            Command::Await {
                approval_id: id("a0"),
            },
        ),
        Err(Refusal::AlreadyWaiting)
    );
    assert_eq!(
        decide_with_history(
            &cancelling,
            &state,
            &history,
            Command::Await {
                approval_id: id("latest"),
            },
        ),
        Err(Refusal::AttemptClosed)
    );
    assert_eq!(
        decide_with_history(
            &running,
            &HeadApproval::Closed,
            &history,
            Command::Await {
                approval_id: id("latest"),
            },
        ),
        Err(Refusal::Closed)
    );
}
