//! Who holds a home while executions come, end and break off. The test process is the device.

#![allow(clippy::unwrap_used)]

mod desk;
mod stage;

use byok_device::executions::{Declined, Workspaces};
use byok_kernel::attempt::Report;
use byok_kernel::device::Message;
use byok_wire::v9::lifecycle::DeclineCode;
use desk::{DECLINE, Desk, SILENT, WAIT, attempt, offer};
use stage::{LONG, PROMPTS, Stage};
use std::time::{Duration, Instant};
use tempfile::TempDir;
use tokio::time::{sleep, timeout};

fn stage() -> (TempDir, Stage) {
    let directory = tempfile::tempdir().unwrap();
    let stage = Stage(stage::real(directory.path()));
    (directory, stage)
}

async fn device(stage: &Stage) -> Desk {
    let homes = desk::root(stage).recover().await;
    Desk::open(stage, homes).await
}

fn assert_busy(report: &Report) {
    assert!(
        matches!(report, Report::Declined { reason, retryable: true } if reason.contains("busy")),
        "{report:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_end_of_an_execution_touches_no_other_one() {
    let (_directory, stage) = stage();
    let mut device = device(&stage).await;
    device.offer("a1", "a", PROMPTS.endless).await;
    device.until_started("a1").await;
    device.offer("b1", "b", PROMPTS.endless).await;
    device.until_started("b1").await;
    device.offer("a2", "a", PROMPTS.endless).await;
    assert_busy(&device.report("a2").await);

    device
        .executions
        .cancel(&attempt("a1"), None)
        .await
        .unwrap();
    assert_eq!(device.report("a1").await, Report::Cancelled);
    desk::of(&stage, "a1").assert_gone();
    // As soon as the Host has the report.
    device.offer("a3", "a", PROMPTS.endless).await;
    device.until_started("a3").await;
    assert!(!desk::of(&stage, "b1").is_dead("agent"));

    // The end of the first one comes again. It must not free the home of its successor.
    device.workspaces.release(&offer("a1", "a")).await;
    device
        .executions
        .cancel(&attempt("a1"), None)
        .await
        .unwrap();
    device.offer("a4", "a", PROMPTS.endless).await;
    assert_busy(&device.report("a4").await);
    assert!(!desk::of(&stage, "a3").is_dead("agent"));
    assert!(device.restart.borrow().is_empty());

    for id in ["a3", "b1"] {
        device.executions.cancel(&attempt(id), None).await.unwrap();
        assert_eq!(device.report(id).await, Report::Cancelled);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cancellation_does_not_wait_for_a_start_that_hangs() {
    let (_directory, stage) = stage();
    let mut device = device(&stage).await;
    device.offer("1", "a", SILENT).await;
    let hanging = desk::of(&stage, "1");
    let claimed = device.next().await;
    assert!(matches!(claimed.1, Message::Claim { .. }), "{claimed:?}");
    while !hanging.is_up("worker") {
        sleep(Duration::from_millis(5)).await;
    }
    assert!(!hanging.is_dead("worker"));
    let cancelled = Instant::now();
    device.executions.cancel(&attempt("1"), None).await.unwrap();
    assert_eq!(device.report("1").await, Report::Cancelled);
    assert!(cancelled.elapsed() < LONG / 6, "{:?}", cancelled.elapsed());
    if cfg!(windows) {
        hanging.until("the worker is gone", || hanging.is_dead("worker"));
    }
    assert!(hanging.is_dead("worker"));
}

/// The agent takes a while to end after its report, and the Host does not wait for that.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_next_work_waits_for_a_home_whose_work_is_reported() {
    let (_directory, stage) = stage();
    let mut device = device(&stage).await;
    device.offer("1", "a", PROMPTS.short).await;
    for id in 1..4 {
        let report = device.report(&id.to_string()).await;
        assert!(matches!(report, Report::Completed { .. }), "{report:?}");
        let next = (id + 1).to_string();
        device.offer(&next, "a", PROMPTS.short).await;
    }
    device.report("4").await;
}

/// A home is free again when its worker does not end at the first try, only for those that wait.
#[tokio::test]
async fn nobody_waits_for_a_home_whose_worker_does_not_end() {
    let (_directory, stage) = stage();
    let device = device(&stage).await;
    let (first, second) = (offer("1", "a"), offer("2", "a"));
    device.workspaces.admit(&first, "").await.unwrap();
    device.workspaces.expect_release(&first.attempt, true);
    let not_ending = async {
        tokio::task::yield_now().await;
        device.workspaces.expect_release(&first.attempt, false);
    };
    let (declined, ()) = tokio::join!(device.workspaces.admit(&second, ""), not_ending);
    let busy = |declined: Declined| {
        let Declined::Unable(refusal) = declined else {
            panic!("{declined:?}")
        };
        assert!(refusal.retryable);
        assert_eq!(refusal.code, Some(DeclineCode::AgentHomeWriterBusy));
    };
    busy(declined.unwrap_err());
    // A start that panicked is cancelled later, and gets its report then.
    device.workspaces.expect_release(&first.attempt, true);
    let declined = timeout(LONG, device.workspaces.admit(&second, "")).await;
    busy(declined.unwrap().unwrap_err());
    device.workspaces.release(&first).await;
    device.workspaces.admit(&second, "").await.unwrap();
    device.workspaces.release(&second).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_admission_that_ends_too_late_or_declines_keeps_nothing() {
    let (_directory, stage) = stage();
    let mut device = device(&stage).await;
    for prompt in [WAIT, DECLINE] {
        device.offer(prompt, "a", prompt).await;
        let admitting = timeout(LONG, device.admitting.recv()).await.unwrap();
        assert_eq!(admitting.unwrap().as_str(), prompt);
        device
            .executions
            .cancel(&attempt(prompt), None)
            .await
            .unwrap();
        assert_eq!(device.report(prompt).await, Report::Cancelled);
        // The release has overtaken the admission, which still uses the home.
        let next = format!("after {prompt}");
        device.offer(&next, "a", PROMPTS.short).await;
        assert_busy(&device.report(&next).await);

        device.gate.add_permits(1);
        let free = async {
            for id in 0.. {
                let next = format!("{id} after {prompt}");
                device.offer(&next, "a", PROMPTS.short).await;
                if let Report::Completed { .. } = device.report(&next).await {
                    break;
                }
                sleep(Duration::from_millis(10)).await;
            }
        };
        timeout(LONG, free).await.expect("the home is not free");
        while device.admitting.try_recv().is_ok() {}
    }
    assert!(device.restart.borrow().is_empty());
}

/// Windows has no records, and there the kernel ends a tree that nobody holds.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_lost_worker_that_is_not_proven_ended_asks_for_a_restart() {
    use byok_device::restart::RestartNeeded;
    use std::fs;
    let (_directory, stage) = stage();
    let homes = desk::root(&stage).recover().await;
    let mut restart = homes.restart_needed();
    let workers = homes.workers(env!("CARGO_BIN_EXE_byok-worker-scripted").into());
    let lost = desk::of(&stage, "lost");
    fs::create_dir(&lost.0).unwrap();
    let launch = lost.launch();
    let runtimes = workers.runtimes(launch.env.clone()).await.unwrap();
    let session = byok_runtime::open(&runtimes[0], launch).await.unwrap();
    // Nobody can say any more whom the worker had started.
    stage::freeze(&lost.pid("worker"));
    let agent = format!(".{}.", lost.pid("agent"));
    let mut records = desk::records(&stage);
    records.retain(|path| desk::name(path).contains(&agent));
    fs::write(&records[0], "seen").unwrap();
    drop(session);

    let needed = timeout(LONG, restart.wait_for(|needed| !needed.is_empty())).await;
    let needed = needed.expect("nobody is told").unwrap().clone();
    assert!(
        matches!(&needed[..], [RestartNeeded::WorkerLost(why)] if why.to_string().contains("damaged")),
        "{needed:?}"
    );
    lost.until_gone();
    // Everything else goes on.
    let mut device = Desk::open(&stage, homes).await;
    device.offer("1", "a", PROMPTS.short).await;
    let report = device.report("1").await;
    assert!(matches!(report, Report::Completed { .. }), "{report:?}");
}
