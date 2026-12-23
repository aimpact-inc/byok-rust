//! Checks the attempt rules over every reachable state, not over chosen examples.
#![allow(clippy::unwrap_used)]

use byok_kernel::attempt::{
    Attempt, Closing, Command, Decision, Message, Outcome, Phase, Refusal, Report, Settlement,
};
use byok_kernel::{AgentId, AttemptId, Digest, Executor, InstallationId};
use std::collections::{HashSet, VecDeque};

const HOME: &str = "installation-1";
const OTHER: &str = "installation-2";

fn installation(id: &str) -> InstallationId {
    InstallationId::new(id).unwrap()
}

fn executor(id: &str) -> Executor {
    Executor::new(id).unwrap()
}

fn offered() -> Attempt {
    Attempt::offer(
        AttemptId::new("attempt-1").unwrap(),
        installation(HOME),
        AgentId::new("agent-1").unwrap(),
    )
    .0
}

fn reports() -> Vec<Report> {
    let result = |digest: &str| Report::Completed {
        result: Digest::new(digest).unwrap(),
    };
    vec![
        result("sha256:a"),
        result("sha256:b"),
        Report::Failed {
            reason: "runtime".into(),
            retryable: true,
        },
        Report::Declined {
            reason: "busy".into(),
            retryable: true,
        },
        Report::Cancelled,
        Report::Interrupted,
    ]
}

fn commands() -> Vec<Command> {
    let mut all = vec![
        Command::Cancel {
            reason: "user".into(),
        },
        Command::Retire {
            cause: "revoked".into(),
        },
    ];
    for by in [HOME, OTHER] {
        all.push(Command::Start {
            by: installation(by),
        });
        for name in ["codex", "pi"] {
            all.push(Command::Claim {
                by: installation(by),
                executor: executor(name),
            });
        }
        for echoed in [None, Some("codex"), Some("pi")] {
            for report in reports() {
                all.push(Command::Settle {
                    by: installation(by),
                    executor: echoed.map(executor),
                    report,
                });
            }
        }
    }
    all
}

/// Every edge of the state graph: state before, command, committed state after.
fn edges() -> (HashSet<Attempt>, Vec<(Attempt, Command, Attempt)>) {
    let mut seen = HashSet::from([offered()]);
    let mut queue = VecDeque::from([offered()]);
    let mut edges = Vec::new();
    while let Some(state) = queue.pop_front() {
        for command in commands() {
            if let Ok(Decision::Commit { next, .. }) = state.decide(command.clone()) {
                if seen.insert(next.clone()) {
                    queue.push_back(next.clone());
                }
                edges.push((state.clone(), command, next));
            }
        }
    }
    (seen, edges)
}

fn claimed_by(attempt: &Attempt) -> Option<&Executor> {
    match attempt.phase() {
        Phase::Claimed { executor } | Phase::Running { executor } => Some(executor),
        Phase::Offered | Phase::Cancelling { .. } | Phase::Settled { .. } => None,
    }
}

#[test]
fn an_outcome_never_changes() {
    let (_, edges) = edges();
    for (before, command, after) in edges {
        if let Some(outcome) = before.outcome() {
            assert_eq!(after.outcome(), Some(outcome), "{command:?}");
        }
    }
}

#[test]
fn a_retirement_records_its_cause_also_during_a_cancellation() {
    let (states, _) = edges();
    let cause = String::from("revoked");
    for state in states {
        let retire = Command::Retire {
            cause: cause.clone(),
        };
        let Ok(Decision::Commit { next, .. }) = state.decide(retire) else {
            assert!(matches!(state.phase(), Phase::Settled { .. }), "{state:?}");
            continue;
        };
        let expected = match state.phase() {
            Phase::Cancelling { executor, reason } => Settlement::Host {
                executor: executor.clone(),
                reason: reason.clone(),
                closed_by: Closing::Retirement {
                    cause: cause.clone(),
                },
            },
            Phase::Offered
            | Phase::Claimed { .. }
            | Phase::Running { .. }
            | Phase::Settled { .. } => Settlement::Retired {
                cause: cause.clone(),
            },
        };
        assert_eq!(
            next.phase(),
            &Phase::Settled {
                settlement: expected
            }
        );
    }
}

#[test]
fn the_first_claim_keeps_the_attempt() {
    let (_, edges) = edges();
    for (before, command, after) in edges {
        if let (Some(holder), Some(next)) = (claimed_by(&before), claimed_by(&after)) {
            assert_eq!(holder, next, "{command:?}");
        }
    }
}

#[test]
fn only_a_claimed_attempt_completes_and_it_needs_no_start() {
    let (states, _) = edges();
    for state in states {
        for command in commands() {
            let Command::Settle {
                by,
                executor,
                report: report @ Report::Completed { .. },
            } = &command
            else {
                continue;
            };
            let by_holder = by == state.installation()
                && claimed_by(&state).is_some_and(|holder| executor.as_ref() == Some(holder));
            let completes = state.outcome().is_none()
                && matches!(state.decide(command.clone()), Ok(Decision::Commit { next, .. })
                    if matches!(next.outcome(), Some(Outcome::Completed { result })
                        if matches!(report, Report::Completed { result: sent } if sent == result)));
            assert_eq!(completes, by_holder, "{state:?} {command:?}");
        }
    }
}

#[test]
fn a_decline_ends_a_cancelled_attempt_without_naming_an_executor() {
    let (states, _) = edges();
    for state in states {
        let decline = |executor| Command::Settle {
            by: installation(HOME),
            executor,
            report: reports().remove(3),
        };
        let decided = state.decide(decline(None));
        assert_eq!(decided, state.decide(decline(Some(executor("pi")))));
        match state.phase() {
            Phase::Offered | Phase::Cancelling { .. } => {
                assert!(matches!(decided, Ok(Decision::Commit { .. })), "{state:?}");
            }
            Phase::Claimed { .. } | Phase::Running { .. } => {
                assert_eq!(decided, Err(Refusal::AlreadyClaimed));
            }
            Phase::Settled { .. } => {}
        }
    }
}

#[test]
fn applying_a_command_twice_writes_once() {
    let (_, edges) = edges();
    for (_, command, after) in edges {
        assert_eq!(after.decide(command), Ok(Decision::Replay));
    }
}

#[test]
fn replaying_a_report_requires_the_same_claim_as_its_first_delivery() {
    let (_, edges) = edges();
    for (before, applied, after) in edges {
        let recorded = match applied {
            Command::Settle { report, .. } => Some(report),
            Command::Retire { .. } => None,
            Command::Claim { .. } | Command::Start { .. } | Command::Cancel { .. } => continue,
        };
        for command in commands() {
            let Command::Settle {
                by, report: echoed, ..
            } = &command
            else {
                continue;
            };
            if by != before.installation() {
                continue;
            }
            let expected = if recorded.as_ref() == Some(echoed) {
                // Settlement must preserve which executors could have sent this report.
                before.decide(command.clone()).map(|_| Decision::Replay)
            } else {
                Err(Refusal::AlreadySettled)
            };
            assert_eq!(
                after.decide(command.clone()),
                expected,
                "{after:?} {command:?}"
            );
        }
    }
}

#[test]
fn the_longest_history_has_max_commits() {
    let (_, edges) = edges();
    let mut frontier = HashSet::from([offered()]);
    let mut commits = 0;
    loop {
        frontier = edges
            .iter()
            .filter(|(before, ..)| frontier.contains(before))
            .map(|(.., after)| after.clone())
            .collect();
        if frontier.is_empty() {
            break;
        }
        commits += 1;
        assert!(commits <= Attempt::MAX_COMMITS, "the phases form a cycle");
    }
    assert_eq!(commits, Attempt::MAX_COMMITS);
}

#[test]
fn another_installation_changes_nothing() {
    let (states, _) = edges();
    for state in states {
        for command in commands() {
            let foreign = match &command {
                Command::Claim { by, .. } | Command::Start { by } | Command::Settle { by, .. } => {
                    by.as_str() == OTHER
                }
                Command::Cancel { .. } | Command::Retire { .. } => false,
            };
            if foreign {
                assert_eq!(state.decide(command), Err(Refusal::WrongInstallation));
            }
        }
    }
}

#[test]
fn a_host_cancellation_outranks_a_later_completion_and_keeps_it_as_evidence() {
    let mut attempt = offered();
    let result = reports().remove(0);
    for command in [
        Command::Claim {
            by: installation(HOME),
            executor: executor("codex"),
        },
        Command::Start {
            by: installation(HOME),
        },
        Command::Cancel {
            reason: "user".into(),
        },
        Command::Settle {
            by: installation(HOME),
            executor: Some(executor("codex")),
            report: result.clone(),
        },
    ] {
        let Ok(Decision::Commit { next, messages }) = attempt.decide(command.clone()) else {
            panic!("{command:?} was not committed");
        };
        assert_eq!(
            messages.iter().any(|m| matches!(m, Message::Cancel { .. })),
            matches!(command, Command::Cancel { .. })
        );
        attempt = next;
    }
    assert_eq!(
        attempt.outcome(),
        Some(Outcome::Cancelled {
            reason: Some("user")
        })
    );
    assert!(format!("{:?}", attempt.phase()).contains("sha256:a"));
    assert!(matches!(result, Report::Completed { .. }));
}
