//! What the next start does with a home after the worker and then the device were killed. The
//! devices are processes of their own. `journal.rs` kills them at every write.

#![allow(clippy::unwrap_used)]

mod desk;
mod stage;

use byok_device::home::{DeviceRoot, HomeError};
use byok_kernel::attempt::Report;
use desk::Desk;
use stage::{PROMPTS, STAGE, Stage};
use std::fs;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::thread::sleep;
use std::time::Duration;
use tempfile::TempDir;

const ATTEMPT: &str = "SCRIPTED_ATTEMPT";
const PROMPT: &str = "SCRIPTED_PROMPT";
const AGENT: &str = "agent-1";

/// Not a test. This is where the started device enters the executable. It ends after its attempt, or
/// waits after its recovery when it has no prompt.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn device() {
    let (Some(directory), Ok(attempt)) = (std::env::var_os(STAGE), std::env::var(ATTEMPT)) else {
        return;
    };
    std::panic::set_hook(Box::new(|panic| {
        eprintln!("the device: {panic}");
        std::process::exit(101);
    }));
    let stage = Stage(directory.into());
    let root = desk::root(&stage);
    let mut orphans = root.orphans();
    let recovering = root.recover();
    tokio::pin!(recovering);
    let homes = loop {
        tokio::select! {
            homes = &mut recovering => break homes,
            changed = orphans.changed() => {
                changed.unwrap();
                if let Some(why) = &*orphans.borrow_and_update() {
                    fs::write(stage.path("why.next"), why.to_string()).unwrap();
                    fs::rename(stage.path("why.next"), stage.path("why")).unwrap();
                }
            }
        }
    };
    assert_eq!(*orphans.borrow(), None);
    let old = desk::of(&stage, "killed");
    eprintln!(
        "PROBE {attempt}: recovered, old agent dead {}, old worker dead {}",
        old.is_dead("agent"),
        old.is_dead("worker")
    );
    // Before the first offer.
    let left = desk::scratches(&stage);
    assert!(left.is_empty(), "{left:?}");
    let prompt = std::env::var(PROMPT).unwrap();
    if prompt.is_empty() {
        return std::future::pending().await;
    }
    let mut device = Desk::open(&stage, homes).await;
    device.offer(&attempt, AGENT, &prompt).await;
    let mut open = vec![attempt];
    if stage.path("open").exists() {
        open.push(fs::read_to_string(stage.path("open")).unwrap());
    }
    let who = attempt_name();
    while !open.is_empty() {
        eprintln!("PROBE {who}: waits for the reports of {open:?}");
        let (attempt, message) = device.next().await;
        eprintln!("PROBE {who}: {} {message:?}", attempt.as_str());
        if let byok_kernel::device::Message::Settle { report, .. } = message {
            open.retain(|id| id != attempt.as_str());
            let report = serde_json::to_string(&report).unwrap();
            fs::write(desk::of(&stage, attempt.as_str()).path("report"), report).unwrap();
        }
    }
    // The report does not wait for the end of the worker.
    stage.until("no worker is left", || desk::records(&stage).is_empty());
}

fn attempt_name() -> String {
    std::env::var(ATTEMPT).unwrap()
}

/// The device as it is on main. A silent one is killed after 20 seconds.
#[test]
#[allow(clippy::zombie_processes)]
fn probe() {
    let (mut silent, mut both) = (0, 0);
    for round in 0..40 {
        let (_directory, stage) = killed();
        let answered = desk::of(&stage, "killed").path("report").exists();
        let mut device = start(&stage, "next", PROMPTS.short);
        let began = std::time::Instant::now();
        let mut end = None;
        while end.is_none() && began.elapsed() < Duration::from_secs(20) {
            sleep(Duration::from_millis(20));
            end = device.try_wait().unwrap();
        }
        let hangs = end.is_none();
        if hangs {
            device.kill().unwrap();
            device.wait().unwrap();
        }
        silent += usize::from(hangs);
        both += usize::from(hangs && answered);
        eprintln!(
            "PROBE round {round}: first device had its report answered {answered}, next one hangs {hangs}, {end:?}"
        );
    }
    eprintln!("PROBE 40 rounds, {silent} silent, {both} of them after an answered report");
}

fn start(stage: &Stage, attempt: &str, prompt: &str) -> Child {
    let mut command = Command::new(std::env::current_exe().unwrap());
    command
        .args(["device", "--exact", "--nocapture"])
        .env(STAGE, &stage.0)
        .env(ATTEMPT, attempt)
        .env(PROMPT, prompt)
        .stdin(Stdio::null())
        .stdout(Stdio::null());
    command.spawn().unwrap()
}

/// A stage on which first the worker and then the device was killed, while the agent worked.
fn killed() -> (TempDir, Stage) {
    let directory = tempfile::tempdir().unwrap();
    let stage = Stage(stage::real(directory.path()));
    let mut device = start(&stage, "killed", PROMPTS.endless);
    let killed = desk::of(&stage, "killed");
    stage.until("the agent is up", || killed.is_up("agent"));
    // It must not see that its worker is gone.
    stage::freeze(&device.id().to_string());
    let busy = DeviceRoot::open(&stage.path("root"));
    assert!(matches!(busy, Err(HomeError::Busy)), "{busy:?}");
    killed.kill_worker();
    device.kill().unwrap();
    device.wait().unwrap();
    fs::write(stage.path("open"), "killed").unwrap();
    (directory, stage)
}

fn check(stage: &Stage) {
    let report = |attempt| -> Report {
        let report = fs::read_to_string(desk::of(stage, attempt).path("report"));
        serde_json::from_str(&report.unwrap()).unwrap()
    };
    let killed = report("killed");
    // Nobody freezes the device on Windows, so it may have stored the end of its worker.
    let failed = cfg!(windows) && matches!(killed, Report::Failed { .. });
    assert!(failed || killed == Report::Interrupted, "{killed:?}");
    assert!(matches!(report("next"), Report::Completed { .. }));
    desk::of(stage, "killed").assert_gone();
}

/// The admission of the device checks that nobody of the last attempt lives.
#[test]
fn the_next_start_ends_the_agent_before_its_home_is_used_again() {
    let (_directory, stage) = killed();
    let agent = desk::of(&stage, "killed");
    assert!(cfg!(windows) || !agent.is_dead("agent"));
    assert_eq!(desk::scratches(&stage).len(), 1);
    // The next one is killed while it ends the agent, at a moment that differs.
    for delay in [0, 20, 40, 80] {
        let mut device = start(&stage, "next", "");
        sleep(Duration::from_millis(delay));
        device.kill().unwrap();
        device.wait().unwrap();
    }
    let mut device = start(&stage, "next", PROMPTS.short);
    assert!(device.wait().unwrap().success());
    check(&stage);
    assert_eq!(desk::records(&stage), Vec::<PathBuf>::new());
}

/// Nobody of an earlier boot lives, so what its records say must not hold anything up.
#[test]
fn a_reboot_ends_everything_that_the_records_name() {
    let (_directory, stage) = killed();
    if !cfg!(windows) {
        stage::kill(&desk::of(&stage, "killed").pid("agent"));
        let records = desk::records(&stage);
        assert!(!records.is_empty());
        for path in records {
            let (_, rest) = desk::name(&path).split_once('.').unwrap();
            let earlier = format!("01234567-89ab-cdef-0123-456789abcdef.{rest}");
            fs::write(&path, "seen").unwrap();
            fs::rename(&path, path.with_file_name(earlier)).unwrap();
        }
    }
    let mut device = start(&stage, "next", PROMPTS.short);
    assert!(device.wait().unwrap().success());
    check(&stage);
    assert_eq!(desk::records(&stage), Vec::<PathBuf>::new());
}

/// Windows has no records, and there the kernel has ended everything.
#[cfg(unix)]
#[test]
fn an_offer_waits_while_an_orphan_is_not_proven_ended() {
    let (_directory, stage) = killed();
    let aside = stage.path("aside");
    fs::create_dir(&aside).unwrap();
    let records = desk::records(&stage);
    for path in &records {
        fs::rename(path, aside.join(desk::name(path))).unwrap();
        // The system refuses to read it as a file.
        fs::create_dir(path).unwrap();
    }
    let mut device = start(&stage, "next", PROMPTS.short);
    stage.until("the device says why it waits", || {
        stage.path("why").exists()
    });
    let why = fs::read_to_string(stage.path("why")).unwrap();
    assert!(why.contains("cannot be read"), "{why}");
    sleep(Duration::from_secs(3));
    assert!(device.try_wait().unwrap().is_none());
    assert!(!desk::of(&stage, "next").0.exists());

    for path in &records {
        fs::remove_dir(path).unwrap();
        fs::rename(aside.join(desk::name(path)), path).unwrap();
    }
    assert!(device.wait().unwrap().success());
    check(&stage);
}
