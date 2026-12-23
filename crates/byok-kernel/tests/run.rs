//! Checks the rules of runs and their queue over every reachable state of one queue.
#![allow(clippy::unwrap_used, clippy::wildcard_enum_match_arm)]

use byok_kernel::attempt::{self, Attempt, Message, Report, Settlement};
use byok_kernel::run::{
    Change, Command, Conclusion, Decision, Phase, Queue, Refusal, Retry, Run, State, Submission,
};
use byok_kernel::{AgentId, AttemptId, Digest, Executor, InstallationId, RunId};
use std::collections::{BTreeMap, HashSet, VecDeque};

const NAMES: [&str; 3] = ["a", "b", "c"];
/// The clock stops here. Every deadline and every retry of the runs below lies before it.
const END: u64 = 5;

fn installation() -> InstallationId {
    InstallationId::new("installation-1").unwrap()
}

fn submission(name: &str, failures: bool) -> Submission {
    Submission {
        id: RunId::new(name).unwrap(),
        installation: installation(),
        agent: AgentId::new("agent-1").unwrap(),
        wait: 3,
        retry: Retry {
            delays: vec![0, 1],
            failures,
        },
    }
}

/// What a store holds about one queue, without the outcome of a run that nobody reads any more.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
struct World {
    now: u64,
    queue: Queue,
    runs: BTreeMap<RunId, Run>,
    attempts: BTreeMap<AttemptId, Attempt>,
}

#[derive(Clone, Debug)]
enum Step {
    Tick,
    Submit(Submission),
    Decide(RunId, Command),
    Report(AttemptId, attempt::Command),
}

impl World {
    fn state<'a>(&'a self, run: &'a Run, attempt: Option<&AttemptId>) -> State<'a> {
        let mut waiting: Vec<_> = self.runs.values().collect();
        waiting.retain(|run| run.queued_at().is_some());
        waiting.sort_by_key(|run| run.queued_at());
        State {
            queue: &self.queue,
            run,
            attempt: attempt.map(|id| &self.attempts[id]),
            next: waiting.first().copied(),
        }
    }

    fn take(&self, step: &Step) -> Result<Decision, Refusal> {
        match step {
            Step::Tick => unreachable!("time is no command"),
            Step::Submit(submission) => {
                let change = Run::submit(submission.clone(), &self.queue, self.now);
                Ok(Decision::Commit(change.into()))
            }
            Step::Decide(id, command) => {
                let run = &self.runs[id];
                let attempt = run.attempt();
                self.state(run, attempt.as_ref())
                    .decide(command.clone(), self.now)
            }
            Step::Report(id, command) => {
                let run = &self.runs[self.attempts[id].run().unwrap()];
                self.state(run, Some(id)).report(command.clone(), self.now)
            }
        }
    }

    fn write(&self, change: Change) -> Self {
        let mut next = self.clone();
        // The revision of the queue guards its runs, so a change of one must name it.
        assert_eq!(change.queue.is_some(), !change.runs.is_empty());
        next.queue = change.queue.unwrap_or(next.queue);
        for run in change.runs {
            next.runs.insert(run.id().clone(), run);
        }
        if let Some(attempt) = change.attempt {
            let replaced = next.attempts.insert(attempt.id().clone(), attempt);
            assert!(replaced.is_some());
        }
        if let Some(attempt) = change.started {
            let replaced = next.attempts.insert(attempt.id().clone(), attempt);
            assert_eq!(replaced, None, "an attempt was started twice");
        }
        next
    }

    fn steps(&self, runs: usize, failures: bool) -> Vec<Step> {
        let mut steps = Vec::new();
        if self.now < END {
            steps.push(Step::Tick);
        }
        if let Some(name) = NAMES[..runs].get(self.runs.len()) {
            steps.push(Step::Submit(submission(name, failures)));
        }
        for id in self.runs.keys() {
            for command in [
                Command::Wake,
                Command::Cancel {
                    reason: "user".into(),
                },
                Command::Retire {
                    cause: "revoked".into(),
                },
            ] {
                steps.push(Step::Decide(id.clone(), command));
            }
        }
        for id in self.attempts.keys() {
            for command in reports() {
                steps.push(Step::Report(id.clone(), command));
            }
        }
        steps
    }
}

fn reports() -> Vec<attempt::Command> {
    let executor = Executor::new("codex").unwrap();
    let by = installation();
    let mut all = vec![
        attempt::Command::Claim {
            by: by.clone(),
            executor: executor.clone(),
        },
        attempt::Command::Start { by: by.clone() },
    ];
    let reason = || "reason".to_owned();
    for report in [
        Report::Completed {
            result: Digest::new("sha256:a").unwrap(),
        },
        Report::Failed {
            reason: reason(),
            retryable: true,
        },
        Report::Failed {
            reason: reason(),
            retryable: false,
        },
        Report::Declined {
            reason: reason(),
            retryable: true,
        },
        Report::Declined {
            reason: reason(),
            retryable: false,
        },
        Report::Cancelled,
        Report::Interrupted,
    ] {
        all.push(attempt::Command::Settle {
            by: by.clone(),
            executor: Some(executor.clone()),
            report,
        });
    }
    all
}

/// Calls `check` for every state and for every change that a store can see.
fn walk(runs: usize, failures: bool, check: impl Fn(&World, &Step, &Change, &World)) -> usize {
    let start = World::default();
    let mut seen = HashSet::from([start.clone()]);
    let mut queue = VecDeque::from([start]);
    while let Some(world) = queue.pop_front() {
        invariants(&world);
        for step in world.steps(runs, failures) {
            let next = if matches!(step, Step::Tick) {
                World {
                    now: world.now + 1,
                    ..world.clone()
                }
            } else {
                match world.take(&step) {
                    Ok(Decision::Commit(change)) => {
                        let next = world.write((*change).clone());
                        check(&world, &step, &change, &next);
                        next
                    }
                    Ok(Decision::Replay) => continue,
                    Err(refusal) => {
                        assert_ne!(refusal, Refusal::AttemptMissing, "{step:?} in {world:#?}");
                        continue;
                    }
                }
            };
            if seen.insert(next.clone()) {
                queue.push_back(next);
            }
        }
    }
    seen.len()
}

/// One queue with two runs that repeat failures, and one with three that do not.
fn walk_all(check: impl Fn(&World, &Step, &Change, &World)) {
    for (runs, failures) in [(2, true), (3, false)] {
        let states = walk(runs, failures, &check);
        eprintln!("{runs} runs: {states} states");
    }
}

/// Whether the installation can still execute this attempt, now or after a claim.
fn can_execute(attempt: &Attempt) -> bool {
    match attempt.phase() {
        attempt::Phase::Offered
        | attempt::Phase::Claimed { .. }
        | attempt::Phase::Running { .. } => true,
        attempt::Phase::Cancelling { executor, .. } => executor.is_some(),
        attempt::Phase::Settled { .. } => false,
    }
}

fn invariants(world: &World) {
    let holding = |run: &&Run| !matches!(run.phase(), Phase::Queued | Phase::Ended { .. });
    let mut holders = world.runs.values().filter(holding);
    assert_eq!(holders.next().map(Run::id), world.queue.holder.as_ref());
    assert_eq!(holders.next(), None, "two runs hold the queue: {world:#?}");
    if world.queue.holder.is_none() {
        let lost = world.runs.values().find(|run| run.conclusion().is_none());
        assert_eq!(lost, None, "nothing will start this run");
    }

    let executing = world.attempts.values().filter(|a| can_execute(a));
    let expected = world.runs.values().find_map(Run::attempt);
    assert!(executing.map(Attempt::id).eq(expected.as_ref()));

    let mut known = Vec::new();
    for run in world.runs.values() {
        known.extend(run.attempts());
        assert!(run.attempts().count() <= 3, "{run:?}");
        // The phase repeats what the attempt says, or the run has a time to act on its own.
        let attempt = run.attempt().map(|id| world.attempts[&id].phase());
        let fits = match run.phase() {
            Phase::Queued | Phase::Waiting { .. } => run.wake().is_some(),
            Phase::Offered => {
                run.wake().is_some() && matches!(attempt, Some(attempt::Phase::Offered))
            }
            Phase::Working => matches!(
                attempt,
                Some(attempt::Phase::Claimed { .. } | attempt::Phase::Running { .. })
            ),
            Phase::Stopping => matches!(attempt, Some(attempt::Phase::Cancelling { .. })),
            Phase::Ended { .. } => attempt.is_none() && run.wake().is_none(),
        };
        assert!(fits, "{run:?} with {attempt:?}");
    }
    known.sort();
    assert!(world.attempts.keys().eq(&known), "{world:#?}");
}

#[test]
fn no_run_is_lost_and_one_attempt_at_a_time_can_execute() {
    walk_all(|_, _, _, _| {});
}

#[test]
fn a_conclusion_never_changes_and_agrees_with_the_latest_attempt() {
    walk_all(|before, step, _, after| {
        for (id, run) in &after.runs {
            let Some(conclusion) = run.conclusion() else {
                continue;
            };
            if let Some(earlier) = before.runs.get(id).and_then(Run::conclusion) {
                assert_eq!(earlier, conclusion, "{step:?}");
                continue;
            }
            let latest = run.attempts().last().map(|id| &after.attempts[&id]);
            let report = latest.and_then(|attempt| match attempt.phase() {
                attempt::Phase::Settled {
                    settlement: Settlement::Installation { report, .. },
                } => Some(report),
                _ => None,
            });
            let fits = match conclusion {
                Conclusion::Completed { .. } => matches!(report, Some(Report::Completed { .. })),
                Conclusion::Failed { .. } => {
                    matches!(report, Some(Report::Failed { .. } | Report::Interrupted))
                }
                Conclusion::Declined { .. } => matches!(report, Some(Report::Declined { .. })),
                // The Host, the clock or a revocation decided, or the installation stopped by
                // itself. A report can precede them only in a run that waited for a retry.
                Conclusion::Cancelled { .. } | Conclusion::Expired => {
                    !matches!(report, Some(Report::Completed { .. } | Report::Interrupted))
                }
            };
            assert!(fits, "{conclusion:?} after {report:?} by {step:?}");
        }
    });
}

#[test]
fn runs_start_in_the_order_of_their_submission() {
    walk_all(|before, step, _, after| {
        for (id, run) in &after.runs {
            let waited = before.runs.get(id).and_then(Run::queued_at);
            if let (Some(position), None) = (waited, run.conclusion())
                && run.queued_at().is_none()
            {
                let overtaken = after
                    .runs
                    .values()
                    .find(|other| other.queued_at().is_some_and(|other| other < position));
                assert_eq!(overtaken, None, "{step:?}");
            }
        }
    });
}

#[test]
fn an_attempt_starts_before_the_deadline_and_repeats_only_what_may_be_repeated() {
    walk_all(|before, step, change, _| {
        let Some(started) = &change.started else {
            return;
        };
        let run = change
            .runs
            .iter()
            .find(|run| run.phase() == &Phase::Offered);
        let run = run.unwrap();
        assert_eq!(run.attempt().as_ref(), Some(started.id()));
        assert!(before.now < run.wake().unwrap(), "{step:?}");
        assert!(matches!(
            change.messages.last(),
            Some(Message::Offer { .. })
        ));

        let earlier = run.attempts().filter(|id| id != started.id());
        for id in earlier {
            let ended = change.attempt.iter().find(|attempt| attempt.id() == &id);
            let attempt::Phase::Settled {
                settlement: Settlement::Installation { report, .. },
            } = ended.unwrap_or_else(|| &before.attempts[&id]).phase()
            else {
                panic!("{id} did not end by a report: {step:?}");
            };
            let failures = run.submission().retry.failures;
            let repeats = match report {
                Report::Declined { retryable, .. } => *retryable,
                Report::Failed { retryable, .. } => *retryable && failures,
                Report::Completed { .. } | Report::Cancelled | Report::Interrupted => false,
            };
            assert!(repeats, "{report:?}");
        }
    });
}

#[test]
fn a_retry_waits_for_its_delay_unless_the_deadline_comes_first() {
    let mut world = World::default();
    let apply = |world: &mut World, step: Step| match world.take(&step).unwrap() {
        Decision::Commit(change) => *world = world.write(*change),
        Decision::Replay => {}
    };
    let run = |world: &World| world.runs.values().next().unwrap().clone();
    let decline = |world: &World| {
        Step::Report(
            run(world).attempt().unwrap(),
            attempt::Command::Settle {
                by: installation(),
                executor: None,
                report: Report::Declined {
                    reason: "busy".into(),
                    retryable: true,
                },
            },
        )
    };
    let wake = Step::Decide(RunId::new("a").unwrap(), Command::Wake);
    let mut submission = submission("a", false);
    submission.wait = 100;
    submission.retry.delays = vec![10, 20, 70];
    apply(&mut world, Step::Submit(submission));
    for (due, attempts) in [(10, 2), (30, 3)] {
        let next = decline(&world);
        apply(&mut world, next);
        assert_eq!(run(&world).phase(), &Phase::Waiting { until: due });
        world.now = due - 1;
        apply(&mut world, wake.clone());
        assert_eq!(run(&world).attempts().count(), attempts - 1);
        world.now = due;
        apply(&mut world, wake.clone());
        assert_eq!(run(&world).attempts().count(), attempts);
    }
    // The third delay ends at the deadline, so waiting for it would be of no use.
    let last = decline(&world);
    apply(&mut world, last);
    let reason = "busy".into();
    assert_eq!(
        run(&world).conclusion(),
        Some(&Conclusion::Declined { reason })
    );
}

#[test]
fn applying_a_command_twice_changes_nothing_more() {
    walk_all(|_, step, _, after| {
        if matches!(step, Step::Submit(_)) {
            return; // The store recognizes a repeated submission.
        }
        match after.take(step) {
            Ok(Decision::Replay) | Err(_) => {}
            Ok(Decision::Commit(change)) => panic!("{step:?} commits again: {change:?}"),
        }
    });
}
