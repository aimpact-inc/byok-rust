//! Checks the rules of runs and their queue over every reachable state of one queue.
//!
//! Covered: three runs in one queue, submitted at any time, up to the end of the clock, with every
//! command in every state. The walk is over states, not over sequences. It forgets a run that
//! ended, with its attempts, because no later decision about the queue reads them. Before that, it
//! gives every command to them once more.
//!
//! Not covered: several queues, because a decision reads one and never looks at its key; other lengths of times and delays;
//! and the text of reasons, which the rules only pass on. `attempt.rs` checks the attempt alone.
#![allow(clippy::unwrap_used, clippy::wildcard_enum_match_arm)]

use byok_kernel::attempt::{self, Attempt, Message, Report, Settlement};
use byok_kernel::run::{
    Change, Command, Conclusion, Decision, Home, Phase, Queue, Refusal, Retry, Run, State,
    Submission,
};
use byok_kernel::{AgentId, AttemptId, Digest, Executor, InstallationId, RunId};
use std::collections::{BTreeMap, HashSet, VecDeque};
use std::io::Write;

/// The runs in the order of their submission, and whether they repeat a failure.
const RUNS: [(&str, bool); 3] = [("a", true), ("b", false), ("c", true)];
/// The clock stops here. A run that is submitted at the start can pass its deadline and still find
/// the queue taken.
const END: u64 = 5;

fn installation() -> InstallationId {
    InstallationId::new("installation-1").unwrap()
}

fn submission(name: &str, failures: bool) -> Submission {
    Submission {
        id: RunId::new(name).unwrap(),
        installation: installation(),
        agent: AgentId::new("agent-1").unwrap(),
        home: Home::Writer,
        wait: 3,
        retry: Retry {
            delays: vec![0, 1],
            failures,
        },
    }
}

/// What a store holds about one queue.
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
                let change = Run::submit(submission.clone(), &self.queue, self.now)?;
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

    fn steps(&self) -> Vec<Step> {
        let mut steps = Vec::new();
        if self.now < END {
            steps.push(Step::Tick);
        }
        let submitted = usize::try_from(self.queue.last).unwrap();
        if let Some((name, failures)) = RUNS.get(submitted) {
            steps.push(Step::Submit(submission(name, *failures)));
        }
        steps.extend(self.runs.keys().flat_map(commands));
        steps.extend(self.attempts.keys().flat_map(reports));
        steps
    }

    /// Whether the run still waits for this attempt.
    fn awaits(&self, attempt: &AttemptId) -> bool {
        self.runs
            .values()
            .any(|run| run.attempt().as_ref() == Some(attempt))
    }

    /// Drops what no later decision about the queue reads.
    fn forget(mut self) -> Self {
        self.runs.retain(|_, run| run.conclusion().is_none());
        let live: Vec<_> = self.runs.values().filter_map(Run::attempt).collect();
        self.attempts.retain(|id, _| live.contains(id));
        self
    }
}

fn commands(run: &RunId) -> Vec<Step> {
    let reason = || "reason".to_owned();
    [
        Command::Wake,
        Command::Cancel { reason: reason() },
        Command::Retire { cause: reason() },
    ]
    .map(|command| Step::Decide(run.clone(), command))
    .into()
}

fn reports(attempt: &AttemptId) -> Vec<Step> {
    let executor = |name: &str| Executor::new(name).unwrap();
    let by = installation();
    let stranger = InstallationId::new("installation-2").unwrap();
    let mut all = vec![attempt::Command::Start { by: by.clone() }];
    for (by, name) in [(&by, "codex"), (&by, "claude"), (&stranger, "codex")] {
        all.push(attempt::Command::Claim {
            by: by.clone(),
            executor: executor(name),
        });
    }
    let reason = || "reason".to_owned();
    let mut settle = |executor: Option<Executor>, report| {
        all.push(attempt::Command::Settle {
            by: by.clone(),
            executor,
            report,
        });
    };
    for retryable in [true, false] {
        let failed = Report::Failed {
            reason: reason(),
            retryable,
        };
        let declined = Report::Declined {
            reason: reason(),
            retryable,
        };
        settle(Some(executor("codex")), failed);
        settle(None, declined.clone());
        settle(Some(executor("codex")), declined);
    }
    let result = Digest::new("sha256:a").unwrap();
    settle(Some(executor("codex")), Report::Completed { result });
    settle(Some(executor("codex")), Report::Interrupted);
    settle(Some(executor("codex")), Report::Cancelled);
    settle(None, Report::Cancelled);
    all.into_iter()
        .map(|command| Step::Report(attempt.clone(), command))
        .collect()
}

/// How often the walk came to each phase, conclusion and refusal.
#[derive(Default)]
struct Reached(BTreeMap<String, usize>);

impl Reached {
    fn phase(&mut self, run: &Run) {
        let name = match run.phase() {
            Phase::Queued => "queued",
            Phase::Waiting { .. } => "waiting",
            Phase::Offered => "offered",
            Phase::Working => "working",
            Phase::Stopping => "stopping",
            Phase::Ended { conclusion } => match conclusion {
                Conclusion::Completed { .. } => "ended: completed",
                Conclusion::Failed { .. } => "ended: failed",
                Conclusion::Declined { .. } => "ended: declined",
                Conclusion::Cancelled { .. } => "ended: cancelled",
                Conclusion::Expired => "ended: expired",
            },
        };
        *self.0.entry(name.into()).or_default() += 1;
    }

    fn refusal(&mut self, refusal: Refusal) {
        *self.0.entry(format!("{refusal:?}")).or_default() += 1;
    }
}

#[test]
fn every_reachable_state_keeps_the_rules() {
    let start = World::default();
    let mut reached = Reached::default();
    let mut transitions = 0;
    let mut seen = HashSet::from([start.clone()]);
    let mut queue = VecDeque::from([start]);
    while let Some(world) = queue.pop_front() {
        for run in world.runs.values() {
            reached.phase(run);
        }
        for step in world.steps() {
            transitions += 1;
            let next = if matches!(step, Step::Tick) {
                World {
                    now: world.now + 1,
                    ..world.clone()
                }
            } else {
                match world.take(&step) {
                    Ok(Decision::Commit(change)) => {
                        let after = world.write((*change).clone());
                        invariants(&after);
                        ends_as_its_attempt_did(&step, &after);
                        overtakes_nobody(&world, &step, &after);
                        starts_only_what_may_start(&world, &step, &change, &after);
                        does_nothing_twice(&step, &after);
                        nothing_follows_an_end(&after, &mut reached);
                        after.forget()
                    }
                    Ok(Decision::Replay) => continue,
                    Err(refusal) => {
                        reached.refusal(refusal);
                        continue;
                    }
                }
            };
            if seen.insert(next.clone()) {
                queue.push_back(next);
            }
        }
    }

    // A store that lost an attempt is the only way to this refusal, so no walk can find it.
    let mut world = World::default();
    let change = world.take(&Step::Submit(submission("a", false))).unwrap();
    if let Decision::Commit(change) = change {
        world = world.write(*change);
    }
    let run = world.runs.values().next().unwrap();
    let missing = world
        .state(run, None)
        .decide(Command::Retire { cause: "x".into() }, 0);
    reached.refusal(missing.unwrap_err());
    // The times of the walk are small.
    let mut long = submission("b", false);
    long.wait = u64::try_from(i64::MAX).unwrap() - 6;
    assert!(Run::submit(long.clone(), &world.queue, 6).is_ok());
    for (now, wait) in [(7, long.wait), (1, u64::MAX)] {
        long.wait = wait;
        reached.refusal(Run::submit(long.clone(), &world.queue, now).unwrap_err());
    }

    // The test harness does not hide what goes to the stream itself.
    let Reached(reached) = reached;
    let states = seen.len();
    let mut out = std::io::stderr();
    writeln!(out, "{states} states, {transitions} steps: {reached:?}").unwrap();
    assert!(reached.keys().eq([
        "Attempt(AlreadyClaimed)",
        "Attempt(AlreadySettled)",
        "Attempt(Cancelled)",
        "Attempt(ExecutorMismatch)",
        "Attempt(NotClaimed)",
        "Attempt(WrongInstallation)",
        "AttemptMissing",
        "Ended",
        "WaitTooLong",
        "ended: cancelled",
        "ended: completed",
        "ended: declined",
        "ended: expired",
        "ended: failed",
        "offered",
        "queued",
        "stopping",
        "waiting",
        "working",
    ]));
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

/// No run is lost, and at most one attempt can execute.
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

    for run in world.runs.values() {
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
}

fn ends_as_its_attempt_did(step: &Step, after: &World) {
    for run in after.runs.values() {
        let Some(conclusion) = run.conclusion() else {
            continue;
        };
        // A run that waited for a retry ends without an attempt in this world.
        let latest = run.attempts().last().and_then(|id| after.attempts.get(&id));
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
            // The Host, the clock or a revocation decided, or the installation stopped by itself.
            Conclusion::Cancelled { .. } => matches!(report, None | Some(Report::Cancelled)),
            Conclusion::Expired => report.is_none(),
        };
        assert!(fits, "{conclusion:?} after {report:?} by {step:?}");
    }
}

fn overtakes_nobody(before: &World, step: &Step, after: &World) {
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
}

fn starts_only_what_may_start(before: &World, step: &Step, change: &Change, after: &World) {
    if let Some(started) = &change.started {
        let run = &after.runs[started.run().unwrap()];
        let earlier = before.runs.get(run.id());
        let earlier = earlier.map_or(0, |run| run.attempts().count());
        assert_eq!(run.attempts().count(), earlier + 1, "{step:?}");
        assert_eq!(run.attempts().last().as_ref(), Some(started.id()));
        assert_eq!(run.phase(), &Phase::Offered);
        assert!(before.now < run.wake().unwrap(), "{step:?}");
        let last = change.messages.last();
        assert!(matches!(last, Some(Message::Offer { .. })));
    }

    // A run that goes on after its attempt settled repeats it.
    let Some(ended) = &change.attempt else { return };
    let run = &after.runs[ended.run().unwrap()];
    if run.conclusion().is_none() && !after.awaits(ended.id()) {
        let attempt::Phase::Settled {
            settlement: Settlement::Installation { report, .. },
        } = ended.phase()
        else {
            panic!("{ended:?} did not end by a report: {step:?}");
        };
        let repeats = match report {
            Report::Declined { retryable, .. } => *retryable,
            Report::Failed { retryable, .. } => *retryable && run.submission().retry.failures,
            Report::Completed { .. } | Report::Cancelled | Report::Interrupted => false,
        };
        assert!(repeats, "{report:?}");
    }
}

fn does_nothing_twice(step: &Step, after: &World) {
    if matches!(step, Step::Submit(_)) {
        return; // The store recognizes a repeated submission.
    }
    if let Ok(Decision::Commit(change)) = after.take(step) {
        panic!("{step:?} commits again: {change:?}");
    }
}

/// Neither a command to a run that ended nor a report about an attempt that is over changes a run.
fn nothing_follows_an_end(world: &World, reached: &mut Reached) {
    let ended = world.runs.values().filter(|run| run.conclusion().is_some());
    let mut steps = Vec::new();
    for run in ended {
        reached.phase(run);
        steps.extend(commands(run.id()));
    }
    let over = world.attempts.keys().filter(|id| !world.awaits(id));
    steps.extend(over.flat_map(reports));
    for step in steps {
        match world.take(&step) {
            Ok(Decision::Commit(change)) => {
                assert_eq!((&change.queue, &change.started), (&None, &None), "{step:?}");
                // The attempt settled, so this ends.
                nothing_follows_an_end(&world.write(*change), reached);
            }
            Ok(Decision::Replay) => {}
            Err(refusal) => reached.refusal(refusal),
        }
    }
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

/// The answer to the claim of `a` was lost, and the Host cancelled. The installation claims again,
/// is refused, and declines without the name of an executor.
#[test]
fn a_cancellation_after_a_lost_claim_answer_frees_the_queue() {
    let mut world = World::default();
    let run = |name| RunId::new(name).unwrap();
    let first = AttemptId::new("a.1").unwrap();
    let report = |command| Step::Report(first.clone(), command);
    let claim = || attempt::Command::Claim {
        by: installation(),
        executor: Executor::new("codex").unwrap(),
    };
    let decline = attempt::Command::Settle {
        by: installation(),
        executor: None,
        report: Report::Declined {
            reason: "claim refused".into(),
            retryable: false,
        },
    };
    let reason = || "user".to_owned();
    for (step, accepted) in [
        (Step::Submit(submission("a", false)), true),
        (Step::Submit(submission("b", false)), true),
        (report(claim()), true),
        (
            Step::Decide(run("a"), Command::Cancel { reason: reason() }),
            true,
        ),
        (report(claim()), false),
        (report(decline), true),
    ] {
        match world.take(&step) {
            Ok(Decision::Commit(change)) if accepted => world = world.write(*change),
            other => assert!(!accepted && other.is_err(), "{step:?}: {other:?}"),
        }
        invariants(&world);
    }
    let cancelled = Conclusion::Cancelled {
        reason: Some(reason()),
    };
    assert_eq!(world.runs[&run("a")].conclusion(), Some(&cancelled));
    assert_eq!(world.runs[&run("b")].phase(), &Phase::Offered);
}
