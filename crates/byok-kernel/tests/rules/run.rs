//! Exports the rules of a run and its queue as `rules/run.json`.

use crate::{CommandRow, FORMAT, Head, add, document, json, lines, state_lines};
use byok_kernel::attempt::{self, Attempt, Message, Report};
use byok_kernel::retention::Keep;
use byok_kernel::run::{
    Change, Command, Conclusion, Decision, Home, Phase, Queue, Refusal, Retry, Run, State,
    Submission,
};
use byok_kernel::{AgentId, Digest, Executor, InstallationId, RunId};
use serde::Serialize;
use std::collections::HashSet;

/// Both runs are submitted at this time.
const SUBMITTED: u64 = 10;
/// Every command comes at every one of these times. `run-1` has its deadline at 14, `run-2` at 15,
/// and the second retry waits for 1. So there is a time before, at and after each limit.
const TIMES: [u64; 6] = [11, 12, 13, 14, 15, 16];
const WAITS: [u64; 2] = [4, 5];

const LEFT_OUT: [&str; 8] = [
    "States: `walked` counts all that the walk found. Here are those with an answer of a new kind; rules/README.md says what a kind is.",
    "Values: only equality matters for ids, and only the order of times. Reasons are only passed on.",
    "What a report does to its attempt: attempt.json has all of it. Here is one report of each kind.",
    "Which run is `next`: the store finds the queued run with the lowest position. So one is enough here.",
    "The run that holds the queue in front of a queued one. No rule reads it.",
    "Which queue a run gets: runs with the same installation, agent and home share one. No transition reads that.",
    "A submission that repeats an id. The store compares it with the stored one.",
    "Atomicity: the store compares the revision of the queue and commits the whole change.",
];

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Limits {
    /// A string, because JavaScript has no number for it.
    max_time: String,
}

/// What the rules read when they decide about `run`.
#[derive(Clone, PartialEq, Eq, Hash)]
struct View {
    queue: Queue,
    run: Run,
    /// The latest attempt, or an earlier one that a late report is about.
    attempt: Option<Attempt>,
    next: Option<Run>,
}

#[derive(Serialize)]
struct StateRow<'a> {
    queue: QueueRow<'a>,
    run: &'a Run,
    attempt: Option<&'a Attempt>,
    next: Option<&'a Run>,
    wake: Option<u64>,
}

#[derive(Clone, PartialEq, Serialize)]
struct QueueRow<'a> {
    holder: Option<&'a RunId>,
    last: u64,
}

impl<'a> From<&'a Queue> for QueueRow<'a> {
    fn from(Queue { holder, last }: &'a Queue) -> Self {
        Self {
            holder: holder.as_ref(),
            last: *last,
        }
    }
}

enum Step {
    Decide(Command),
    Report(attempt::Command),
}

#[derive(Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum StepRow<'a> {
    Wake,
    Cancel { reason: &'a str },
    Retire { cause: &'a str },
    Report { command: CommandRow<'a> },
}

impl<'a> From<&'a Step> for StepRow<'a> {
    fn from(step: &'a Step) -> Self {
        match step {
            Step::Decide(Command::Wake) => Self::Wake,
            Step::Decide(Command::Cancel { reason }) => Self::Cancel { reason },
            Step::Decide(Command::Retire { cause }) => Self::Retire { cause },
            Step::Report(command) => Self::Report {
                command: command.into(),
            },
        }
    }
}

/// What a transition writes to a run. [`written`] checks that the rest stays.
#[derive(PartialEq, Serialize)]
struct RunRow {
    id: RunId,
    attempts: usize,
    phase: Phase,
    /// `now`, so that rows that differ only in the time are one.
    ended: Option<&'static str>,
}

#[derive(PartialEq, Serialize)]
struct Written {
    holder: Option<RunId>,
    last: u64,
}

#[derive(PartialEq, Serialize)]
#[serde(tag = "decision", rename_all = "snake_case")]
enum Decided {
    Commit {
        queue: Option<Written>,
        runs: Vec<RunRow>,
        attempt: Option<attempt::Phase>,
        started: Option<Attempt>,
        messages: Vec<Message>,
    },
    Replay,
    Refuse {
        refusal: String,
    },
}

/// The times at which a state answers in this way.
#[derive(PartialEq, Serialize)]
struct At {
    now: Vec<u64>,
    #[serde(flatten)]
    decided: Decided,
}

#[derive(Serialize)]
struct SubmissionRow<'a> {
    before: QueueRow<'a>,
    now: u64,
    wait: String,
    #[serde(flatten)]
    decided: Decided,
}

#[derive(Serialize)]
struct ForgetRow<'a> {
    ended: Option<u64>,
    forgotten: Option<&'a Digest>,
    now: u64,
    keep: u64,
    content: &'a Digest,
    /// The new value of `forgotten`, or `null` when nothing is written.
    writes: Option<&'a Digest>,
}

fn run_id(id: &str) -> RunId {
    RunId::new(id).unwrap()
}

fn digest(digest: &str) -> Digest {
    Digest::new(digest).unwrap()
}

fn submission(id: &str, wait: u64, failures: bool) -> Submission {
    Submission {
        id: run_id(id),
        installation: InstallationId::new("installation-1").unwrap(),
        agent: AgentId::new("agent-1").unwrap(),
        home: Home::Writer,
        wait,
        retry: Retry {
            // The first retry starts in the commit that ends the first attempt.
            delays: vec![0, 1],
            failures,
        },
    }
}

fn steps() -> Vec<Step> {
    let installation = |id: &str| InstallationId::new(id).unwrap();
    let executor = |id: &str| Executor::new(id).unwrap();
    let mut steps = vec![
        Step::Decide(Command::Wake),
        Step::Decide(Command::Cancel {
            reason: "cancel-a".into(),
        }),
        Step::Decide(Command::Cancel {
            reason: "cancel-b".into(),
        }),
        Step::Decide(Command::Retire {
            cause: "retire-a".into(),
        }),
    ];
    for by in ["installation-1", "installation-2"] {
        steps.push(Step::Report(attempt::Command::Claim {
            by: installation(by),
            executor: executor("executor-a"),
        }));
    }
    steps.push(Step::Report(attempt::Command::Start {
        by: installation("installation-1"),
    }));
    let mut settle = |echoed: Option<&str>, report| {
        steps.push(Step::Report(attempt::Command::Settle {
            by: installation("installation-1"),
            executor: echoed.map(executor),
            report,
        }));
    };
    for echoed in ["executor-a", "executor-b"] {
        let result = digest("digest-a");
        settle(Some(echoed), Report::Completed { result });
    }
    for retryable in [true, false] {
        let reason = String::from("reason-a");
        settle(Some("executor-a"), Report::Failed { reason, retryable });
        let reason = String::from("reason-a");
        settle(None, Report::Declined { reason, retryable });
    }
    settle(Some("executor-a"), Report::Cancelled);
    settle(Some("executor-a"), Report::Interrupted);
    steps
}

impl View {
    /// `next` is a run that was submitted to the same queue.
    fn submitted(run: Submission, queue: &Queue, next: Option<Submission>) -> Self {
        let first = Run::submit(run, queue, SUBMITTED).unwrap();
        let mut view = Self {
            queue: first.queue.unwrap(),
            run: first.runs[0].clone(),
            attempt: first.started,
            next: None,
        };
        if let Some(next) = next {
            let second = Run::submit(next, &view.queue, SUBMITTED).unwrap();
            view.queue = second.queue.unwrap();
            view.next = Some(second.runs[0].clone());
        }
        view
    }

    /// Whether the run no longer waits for this attempt and started another one.
    fn is_late(&self) -> bool {
        let latest = self.run.attempts().last();
        self.attempt
            .as_ref()
            .is_some_and(|attempt| Some(attempt.id()) != latest.as_ref())
    }

    fn take(&self, step: &Step, now: u64) -> Result<Decision, Refusal> {
        let state = |attempt| State {
            queue: &self.queue,
            run: &self.run,
            attempt,
            next: self.next.as_ref(),
        };
        let attempt = self.attempt.as_ref();
        match step {
            Step::Decide(command) => {
                let awaited = attempt.filter(|_| self.run.attempt().is_some());
                state(awaited).decide(command.clone(), now)
            }
            Step::Report(command) => state(attempt).report(command.clone(), now),
        }
    }

    /// Everything that a later decision can be about.
    fn after(&self, change: &Change) -> Vec<Self> {
        let new = |run: &Run| change.runs.iter().find(|new| new.id() == run.id());
        let started = |run: &Run| {
            let of_run = |attempt: &&Attempt| attempt.run() == Some(run.id());
            change.started.as_ref().filter(of_run).cloned()
        };
        let queue = change.queue.as_ref().unwrap_or(&self.queue);
        let run = new(&self.run).unwrap_or(&self.run);
        let successor = self.next.as_ref().and_then(new);
        let ended = Self {
            queue: queue.clone(),
            run: run.clone(),
            attempt: change.attempt.as_ref().or(self.attempt.as_ref()).cloned(),
            next: self.next.clone().filter(|_| successor.is_none()),
        };
        let mut views = Vec::new();
        if let Some(attempt) = started(run) {
            views.push(Self {
                attempt: Some(attempt),
                ..ended.clone()
            });
        }
        views.push(ended);
        if let Some(run) = successor.filter(|successor| successor.id() != run.id()) {
            views.push(Self {
                queue: queue.clone(),
                run: run.clone(),
                attempt: started(run),
                next: None,
            });
        }
        views
    }

    fn row(&self) -> StateRow<'_> {
        StateRow {
            queue: (&self.queue).into(),
            run: &self.run,
            attempt: self.attempt.as_ref(),
            next: self.next.as_ref(),
            wake: self.run.wake(),
        }
    }
}

fn written(before: &Run, after: &Run, now: u64) -> RunRow {
    let kept = |run: &Run| {
        let mut stored = serde_json::to_value(run).unwrap();
        for changes in ["attempts", "phase", "ended"] {
            stored[changes].take();
        }
        stored
    };
    assert_eq!(kept(before), kept(after));
    new_row(after, now)
}

fn new_row(run: &Run, now: u64) -> RunRow {
    RunRow {
        id: run.id().clone(),
        attempts: run.attempts().count(),
        phase: run.phase().clone(),
        ended: run.ended().map(|ended| {
            assert_eq!(ended, now);
            "now"
        }),
    }
}

fn commit(change: &Change, row: impl Fn(&Run) -> RunRow) -> Decided {
    // Every field is named, so that a new one has to be exported.
    let Change {
        queue,
        runs,
        attempt,
        started,
        messages,
    } = change;
    Decided::Commit {
        queue: queue
            .clone()
            .map(|Queue { holder, last }| Written { holder, last }),
        runs: runs.iter().map(row).collect(),
        attempt: attempt.as_ref().map(|attempt| attempt.phase().clone()),
        started: started.clone(),
        messages: messages.clone(),
    }
}

fn refuse(refusal: Refusal) -> Decided {
    let refusal = match refusal {
        // The names of the two lists differ, so the inner one is enough.
        Refusal::Attempt(refusal) => format!("{refusal:?}"),
        Refusal::Ended | Refusal::AttemptMissing | Refusal::WaitTooLong => format!("{refusal:?}"),
    };
    Decided::Refuse { refusal }
}

fn decided(view: &View, taken: Result<Decision, Refusal>, now: u64) -> Decided {
    match taken {
        Ok(Decision::Commit(change)) => commit(&change, |run| {
            let known = [Some(&view.run), view.next.as_ref()];
            let mut known = known.into_iter().flatten();
            written(
                known.find(|known| known.id() == run.id()).unwrap(),
                run,
                now,
            )
        }),
        Ok(Decision::Replay) => Decided::Replay,
        Err(refusal) => refuse(refusal),
    }
}

/// Where and when an answer is given. The same answer at two places is of two kinds.
fn place(view: &View, now: u64) -> String {
    let deadline = |run: &Run| now.cmp(&(run.submitted() + run.submission().wait));
    let own = deadline(&view.run);
    let next = view.next.as_ref().map(deadline);
    let retry = &view.run.submission().retry;
    let used = view.run.attempts().count();
    // After an attempt that nobody claimed, `failures` does not matter. Neither does either of them
    // for the run behind this one.
    let retry = match (view.run.phase(), next) {
        (Phase::Offered, None) => (used, true),
        (Phase::Working, None) if retry.failures => (used, true),
        (Phase::Working, None) => (0, false),
        _ => (0, true),
    };
    let phase = match view.run.phase() {
        Phase::Queued => "queued",
        Phase::Waiting { until } => {
            return format!("waiting {:?} {own:?} {next:?}", now.cmp(until));
        }
        Phase::Offered => "offered",
        Phase::Working => "working",
        Phase::Stopping => "stopping",
        Phase::Ended { conclusion } => match conclusion {
            Conclusion::Completed { .. } => return "completed".into(),
            Conclusion::Failed { .. } => return "failed".into(),
            Conclusion::Declined { .. } => return "declined".into(),
            Conclusion::Cancelled { .. } => return "cancelled".into(),
            Conclusion::Expired => return "expired".into(),
        },
    };
    format!("{phase} {own:?} {next:?} {retry:?}")
}

/// The answer without its numbers and without what the rules only pass on.
fn kind(decided: &Decided) -> String {
    json(decided)
        .replace(char::is_numeric, "#")
        .replace("cancel-b", "cancel-a")
}

/// What one state answers, command by command.
struct Table {
    view: View,
    is_new: bool,
    on: Vec<Vec<At>>,
}

fn walk(steps: &[Step]) -> Vec<Table> {
    let free = Queue {
        holder: None,
        last: 4,
    };
    let held = Queue {
        holder: Some(run_id("run-0")),
        ..free.clone()
    };
    let [first, second] = WAITS;
    let run = || submission("run-1", first, true);
    let alone = View::submitted(run(), &free, None);
    let mut queued = View::submitted(run(), &held, None);
    queued.next = Some(queued.run.clone());
    let starts = [
        alone.clone(),
        View::submitted(run(), &free, Some(submission("run-2", second, false))),
        queued,
        View::submitted(submission("run-1", 0, true), &free, None),
        // Only a store that lost the attempt has this one.
        View {
            attempt: None,
            ..alone
        },
    ];
    let table = |view| Table {
        view,
        is_new: false,
        on: steps.iter().map(|_| Vec::new()).collect(),
    };
    let mut seen = HashSet::from(starts.clone());
    let mut tables = Vec::from(starts.map(table));
    let mut kinds = HashSet::new();
    // A state gets the commands of the time at which it was found and of all later ones.
    for now in TIMES {
        let mut at = 0;
        while at < tables.len() {
            for (index, step) in steps.iter().enumerate() {
                let Table { view, is_new, on } = &mut tables[at];
                if view.is_late() && matches!(step, Step::Decide(_)) {
                    continue; // These read the latest attempt.
                }
                let taken = view.take(step, now);
                let after = match &taken {
                    Ok(Decision::Commit(change)) => view.after(change),
                    Ok(Decision::Replay) | Err(_) => Vec::new(),
                };
                let decided = decided(view, taken, now);
                *is_new |= match (&view.attempt, view.run.attempt()) {
                    // attempt.json shows which report a settled attempt takes again.
                    (Some(_), None) => {
                        let is_report = matches!(step, Step::Report(_));
                        let command = if is_report { steps.len() } else { index };
                        kinds.insert((place(view, now), command, kind(&decided)))
                    }
                    _ => kinds.insert((place(view, now), index, kind(&decided))),
                };
                match on[index].iter_mut().find(|at| at.decided == decided) {
                    Some(at) => at.now.push(now),
                    None => on[index].push(At {
                        now: vec![now],
                        decided,
                    }),
                }
                for view in after {
                    if seen.insert(view.clone()) {
                        tables.push(table(view));
                    }
                }
            }
            at += 1;
        }
    }
    tables
}

fn submissions() -> String {
    let limit = u64::try_from(i64::MAX).unwrap() - SUBMITTED;
    let queue = |holder: Option<&str>, last| Queue {
        holder: holder.map(run_id),
        last,
    };
    let cases = [
        (queue(None, 0), WAITS[0]),
        (queue(None, 4), WAITS[0]),
        (queue(Some("run-0"), 4), WAITS[0]),
        (queue(None, 4), 0),
        (queue(Some("run-0"), 4), 0),
        (queue(None, 4), limit),
        (queue(None, 4), limit + 1),
        (queue(None, 4), u64::MAX),
    ];
    lines(cases.iter().map(|(before, wait)| {
        let submission = submission("run-1", *wait, true);
        let decided = match Run::submit(submission.clone(), before, SUBMITTED) {
            Ok(change) => commit(&change, |run| {
                // The row does not repeat these.
                let stored = serde_json::to_value(run).unwrap();
                assert_eq!(stored["position"], change.queue.as_ref().unwrap().last);
                assert_eq!(
                    (run.submission(), run.submitted()),
                    (&submission, SUBMITTED)
                );
                assert_eq!(run.forgotten(), None);
                new_row(run, SUBMITTED)
            }),
            Err(refusal) => refuse(refusal),
        };
        json(&SubmissionRow {
            before: before.into(),
            now: SUBMITTED,
            wait: wait.to_string(),
            decided,
        })
    }))
}

fn forgets() -> String {
    let queue = Queue::default();
    let open = View::submitted(submission("run-1", WAITS[0], true), &queue, None);
    let cancel = Step::Decide(Command::Cancel {
        reason: "cancel-a".into(),
    });
    let Ok(Decision::Commit(change)) = open.take(&cancel, TIMES[0]) else {
        panic!("a run that waits can be cancelled");
    };
    let ended = change.runs[0].clone();
    let (first, second) = (digest("digest-a"), digest("digest-b"));
    let over = Keep::DEFAULT.after(TIMES[0]);
    let forgotten = ended.forget(first.clone(), Keep::DEFAULT, over).unwrap();
    let cases = [
        (&open.run, over + 1, &first),
        (&ended, over - 1, &first),
        (&ended, over, &first),
        (&ended, over + 1, &first),
        (&forgotten, over + 1, &second),
    ];
    lines(cases.into_iter().map(|(run, now, content)| {
        let after = run.forget(content.clone(), Keep::DEFAULT, now);
        if let Some(after) = &after {
            let kept = |run: &Run| {
                let mut stored = serde_json::to_value(run).unwrap();
                stored["forgotten"].take();
                stored
            };
            assert_eq!(kept(run), kept(after));
        }
        json(&ForgetRow {
            ended: run.ended(),
            forgotten: run.forgotten(),
            now,
            keep: Keep::DEFAULT.after(0),
            content,
            writes: after.as_ref().and_then(Run::forgotten),
        })
    }))
}

pub fn export() -> String {
    let steps = steps();
    let tables = walk(&steps);
    let head = Head {
        format: FORMAT,
        source: "byok-kernel run::{Run, State}, exported by crates/byok-kernel/tests/rules/run.rs",
        left_out: &LEFT_OUT,
        limits: Limits {
            max_time: i64::MAX.to_string(),
        },
    };
    let walked = tables.len().to_string();
    let states = tables
        .into_iter()
        .filter(|table| table.is_new)
        .map(|table| {
            let mut groups = Vec::new();
            for (command, answers) in table.on.into_iter().enumerate() {
                for answer in answers {
                    add(&mut groups, answer, command);
                }
            }
            state_lines(&table.view.row(), &groups)
        });
    document(
        &head,
        &[
            ("walked", walked),
            ("times", json(&TIMES)),
            ("submission", json(&submission("run-1", WAITS[0], true))),
            ("submissions", submissions()),
            ("forgets", forgets()),
            (
                "commands",
                lines(steps.iter().map(|step| json(&StepRow::from(step)))),
            ),
            ("states", lines(states)),
        ],
    )
}
