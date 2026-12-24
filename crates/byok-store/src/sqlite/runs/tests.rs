//! Checks that need the connection of the store: what a command costs, and what a kill leaves.
#![allow(clippy::unwrap_used, clippy::wildcard_enum_match_arm)]

use super::SqliteStore;
use crate::runs::{RunError, RunStore, execute, forget, report, submit};
use crate::testing::{self, Meter, Work, dump};
use crate::{Applied, AttemptStore};
use byok_kernel::attempt::{self, Report};
use byok_kernel::retention::Keep;
use byok_kernel::run::{Command, Home, Retry, Submission};
use byok_kernel::{AgentId, AttemptId, Digest, Executor, InstallationId, Lane, RunId, TenantId};
use std::io::Write;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use tempfile::TempDir;
use tokio::task::JoinSet;

const FILE: &str = "byok.sqlite";

fn tenant() -> TenantId {
    TenantId::new("tenant-1").unwrap()
}

fn installation() -> InstallationId {
    InstallationId::new("installation-1").unwrap()
}

/// Opens the store, with the installation in it.
fn open(path: &Path) -> SqliteStore {
    let store = SqliteStore::open(path).unwrap();
    let connection = store.database.connection.lock().unwrap();
    let register = "INSERT INTO devices (installation, tenant, product, name, public_key)
                    VALUES ('installation-1', 'tenant-1', '', '', ''),
                           ('installation-2', 'tenant-1', '', '', '') ON CONFLICT DO NOTHING";
    connection.execute(register, []).unwrap();
    drop(connection);
    store
}

/// What happens to a run or an attempt, and when.
#[derive(Clone, Debug)]
enum Step {
    Submit(String),
    Execute(String, Command),
    Report(String, attempt::Command),
    Forget(String),
}

fn request(id: &str) -> Submission {
    Submission {
        id: RunId::new(id).unwrap(),
        installation: installation(),
        agent: AgentId::new("agent-1").unwrap(),
        home: Home::Writer,
        wait: 1_000_000,
        retry: Retry {
            delays: vec![10],
            failures: true,
        },
    }
}

async fn take(store: &SqliteStore, step: Step, now: u64) -> Result<Applied, RunError> {
    let tenant = tenant();
    match step {
        Step::Submit(id) => submit(store, &tenant, request(&id), "content".into(), now).await,
        Step::Execute(id, command) => {
            execute(store, &tenant, &RunId::new(id).unwrap(), command, now).await
        }
        Step::Report(id, command) => {
            report(store, &tenant, &AttemptId::new(id).unwrap(), command, now).await
        }
        Step::Forget(id) => {
            let id = RunId::new(id).unwrap();
            let had = store.request(&tenant, &id).await?;
            forget(store, &tenant, &id, Keep::DEFAULT, now).await?;
            let is_gone = store.request(&tenant, &id).await? != had;
            Ok(if is_gone {
                Applied::Committed
            } else {
                Applied::Replayed
            })
        }
    }
}

fn submission(id: &str) -> Step {
    Step::Submit(id.into())
}

fn cancel(id: &str) -> Step {
    let reason = "user".into();
    Step::Execute(id.into(), Command::Cancel { reason })
}

fn wake(id: &str) -> Step {
    Step::Execute(id.into(), Command::Wake)
}

fn executor() -> Executor {
    Executor::new("codex").unwrap()
}

fn claim(id: &str) -> Step {
    let (by, executor) = (installation(), executor());
    Step::Report(id.into(), attempt::Command::Claim { by, executor })
}

fn start(id: &str) -> Step {
    Step::Report(id.into(), attempt::Command::Start { by: installation() })
}

fn settle(id: &str, report: Report) -> Step {
    let settle = attempt::Command::Settle {
        by: installation(),
        executor: Some(executor()),
        report,
    };
    Step::Report(id.into(), settle)
}

fn failed() -> Report {
    Report::Failed {
        reason: "overloaded".into(),
        retryable: true,
    }
}

fn completed() -> Report {
    Report::Completed {
        result: Digest::new("sha256:a").unwrap(),
    }
}

/// This one has lanes of readers only.
fn readers() -> InstallationId {
    InstallationId::new("installation-2").unwrap()
}

/// Everything of a [`past`] ended before the period that is over at this time.
const WEEK: u64 = 8 * 24 * 60 * 60 * 1000;

/// How much the store has seen.
#[derive(Clone, Copy)]
struct Past {
    /// Runs that ended, each after a retry.
    ended: usize,
    /// Runs of one queue that are open. The first one was offered.
    queued: usize,
    /// Lanes of readers on both installations. Only the last one of [`readers`] holds a run.
    lanes: usize,
}

async fn past(path: &Path, before: Past) {
    let Past {
        ended,
        queued,
        lanes,
    } = before;
    let store = open(path);
    testing::relax(&store);
    for number in 0..ended {
        let (first, second) = (format!("old-{number}.1"), format!("old-{number}.2"));
        let steps = [
            submission(&format!("old-{number}")),
            claim(&first),
            settle(&first, failed()),
            wake(&format!("old-{number}")),
            claim(&second),
            start(&second),
            settle(&second, completed()),
        ];
        for (index, step) in steps.into_iter().enumerate() {
            let now = if index < 3 { 0 } else { 10 };
            assert_eq!(take(&store, step, now).await.unwrap(), Applied::Committed);
        }
    }
    for number in 0..queued {
        let step = submission(&format!("queued-{number}"));
        take(&store, step, 20).await.unwrap();
    }
    for number in 0..lanes {
        for installation in [installation(), readers()] {
            let id = format!("{installation}-{number:03}");
            let last = number + 1 == lanes && installation == readers();
            let mut submission = request(&id);
            submission.installation = installation;
            submission.home = Home::Reader {
                lane: Lane::new(&id).unwrap(),
            };
            submit(&store, &tenant(), submission, "content".into(), 20)
                .await
                .unwrap();
            if !last {
                take(&store, cancel(&id), 20).await.unwrap();
            }
        }
    }
}

/// Every command once, on an Agent with this past.
async fn costs(before: Past) -> Vec<(String, Work)> {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join(FILE);
    past(&path, before).await;
    let meter = Meter::new(SqliteStore::open(&path).unwrap());
    let mut costs = Vec::new();
    let steps = [
        (submission("new"), 100),
        (submission("new"), 100),
        (submission("old-0"), 100),
        (claim("queued-0.1"), 100),
        (start("queued-0.1"), 100),
        (settle("queued-0.1", failed()), 100),
        (wake("queued-0"), 110),
        (claim("queued-0.2"), 110),
        (start("queued-0.2"), 110),
        (settle("queued-0.2", completed()), 110),
        (settle("queued-0.2", completed()), 110),
        (cancel("queued-2"), 110),
        (cancel("queued-1"), 110),
        (claim("queued-3.1"), 110),
        (cancel("queued-3"), 110),
        (settle("queued-3.1", Report::Cancelled), 110),
        // The deadline of the runs that wait has passed.
        (wake("queued-4"), 2_000_000),
        (Step::Forget("old-0".into()), WEEK),
        (submission("old-0"), WEEK),
    ];
    for (step, now) in steps {
        let name = format!("{step:?}");
        let (work, result) = meter.measure(take(meter.store(), step, now)).await;
        result.unwrap();
        costs.push((name, work));
    }
    let store = meter.store();
    let (work, due) = meter.measure(store.due(2_000_000, None, 2)).await;
    assert_eq!(due.unwrap().len(), 2);
    costs.push(("due".into(), work));
    let (work, ended) = meter.measure(store.ended(WEEK, None, 2)).await;
    assert_eq!(ended.unwrap().len(), 2);
    costs.push(("ended".into(), work));
    let (work, next) = meter.measure(store.next_wake()).await;
    assert_eq!(next.unwrap(), Some(1_000_020));
    costs.push(("next_wake".into(), work));
    let (tenant, installation) = (tenant(), installation());
    for of in [&installation, &readers()] {
        let (work, open) = meter.measure(store.open_run(&tenant, of)).await;
        assert!(open.unwrap().is_some());
        costs.push((format!("open_run {of}"), work));
    }
    let (work, mail) = meter
        .measure(store.deliveries(&tenant, &installation, 10, 5))
        .await;
    assert_eq!(mail.unwrap().len(), 5);
    costs.push(("deliveries".into(), work));
    costs
}

#[tokio::test]
async fn no_command_costs_more_after_ten_times_the_past() {
    let little = Past {
        ended: 20,
        queued: 10,
        lanes: 5,
    };
    let short = costs(little).await;
    for (name, work) in &short {
        eprintln!("{work:?} {name}");
        assert_eq!(work.scanned, 0, "{name}");
    }
    let most = |count: fn(&Work) -> u64| short.iter().map(|(_, work)| count(work)).max();
    let written = most(|work| work.rows_written).unwrap();
    let returned = most(|work| work.rows_returned.into()).unwrap();
    // The test harness does not hide what goes to the stream itself.
    let mut out = std::io::stderr();
    writeln!(
        out,
        "one command: at most {written} rows written, {returned} returned"
    )
    .unwrap();
    let ended = Past {
        ended: 200,
        ..little
    };
    let queued = Past {
        queued: 100,
        ..little
    };
    let lanes = Past {
        lanes: 50,
        ..little
    };
    for (more, before) in [("ended", ended), ("queued", queued), ("lanes", lanes)] {
        for (short, long) in short.iter().zip(costs(before).await) {
            assert_eq!(short, &long, "with ten times more: {more}");
        }
    }
}

/// Covers a retry, a successor, a cancellation before and after a claim, and a clean-up.
fn story() -> Vec<(Step, u64)> {
    vec![
        (submission("a"), 0),
        (submission("b"), 0),
        (submission("c"), 0),
        (claim("a.1"), 1),
        (start("a.1"), 2),
        (settle("a.1", failed()), 100),
        (wake("a"), 110),
        (claim("a.2"), 111),
        (start("a.2"), 112),
        (settle("a.2", completed()), 120),
        (cancel("b"), 130),
        (claim("c.1"), 140),
        (cancel("c"), 150),
        (settle("c.1", Report::Cancelled), 160),
        (Step::Forget("a".into()), WEEK),
        (Step::Forget("c".into()), WEEK),
    ]
}

async fn victim(path: &Path, point: usize) {
    let store = open(path);
    testing::relax(&store);
    testing::stop_at_write(&store, point);
    for (step, now) in story() {
        take(&store, step, now).await.unwrap();
    }
}

/// Kills a process at one write and goes on after it. `None` when the process came to its end.
async fn kill(test: &str, point: usize, states: &[Vec<String>]) -> Option<usize> {
    let complete = states.last().unwrap();
    let dir = TempDir::new().unwrap();
    let path = dir.path().join(FILE);
    if !testing::kill_at_write(test, dir.path(), point) {
        assert_eq!(&dump(&path), complete);
        return None;
    }
    // Each step is there as a whole or not at all.
    let left = dump(&path);
    let reached = states.iter().position(|state| state == &left);
    let reached = reached.unwrap_or_else(|| panic!("half a step at write {point}: {left:#?}"));
    // Nobody knows which answers were lost, so everything is said again.
    let store = SqliteStore::open(&path).unwrap();
    testing::relax(&store);
    for (step, now) in story() {
        match take(&store, step, now).await {
            Ok(_) | Err(RunError::Refused(_)) => {}
            Err(error) => panic!("write {point}: {error}"),
        }
    }
    assert_eq!(&dump(&path), complete, "after a kill at write {point}");
    Some(reached)
}

/// It stops at each statement and not only at each commit, so it also shows that half a
/// transaction is undone. The tests of the crates above rely on that.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_kill_at_any_write_loses_no_run_and_repeats_no_attempt() {
    if let Some(point) = testing::point() {
        return victim(Path::new(FILE), point).await;
    }

    // The states between two steps, without any kill.
    let dir = TempDir::new().unwrap();
    let path = dir.path().join(FILE);
    let store = open(&path);
    let mut states = vec![dump(&path)];
    for (step, now) in story() {
        assert_eq!(take(&store, step, now).await.unwrap(), Applied::Committed);
        states.push(dump(&path));
    }

    let module = module_path!().split_once("::").unwrap().1;
    let this = format!("{module}::a_kill_at_any_write_loses_no_run_and_repeats_no_attempt");
    let shared = Arc::new((this, states, AtomicUsize::new(0)));
    let mut killers = JoinSet::new();
    for _ in 0..8 {
        let shared = shared.clone();
        killers.spawn(async move {
            let (this, states, next) = &*shared;
            let mut reached = vec![0; states.len()];
            while let Some(state) = kill(this, next.fetch_add(1, Ordering::Relaxed), states).await {
                reached[state] += 1;
            }
            reached
        });
    }
    let mut reached = vec![0; shared.1.len()];
    for part in killers.join_all().await {
        for (sum, count) in reached.iter_mut().zip(part) {
            *sum += count;
        }
    }
    let mut out = std::io::stderr();
    writeln!(out, "kills that left each state: {reached:?}").unwrap();
    // More than the two around its commit.
    let inside = reached[..reached.len() - 1].iter();
    assert!(inside.copied().all(|count| count > 2), "{reached:?}");
    assert!(reached.last() > Some(&0), "{reached:?}");
}
