//! The device is a process of its own, and the test kills it. The test process owns no tree here: it
//! would have to start whatever leaves its session through `ProcessTrees`.

#![allow(clippy::unwrap_used)]

mod stage;

use byok_device::worker::Workers;
use byok_runtime::open;
use stage::{LONG, STAGE, Stage};
use std::process::{Command, Stdio};

/// Not a test. This is where the started device enters the executable.
#[tokio::test]
async fn device() {
    let Some(directory) = std::env::var_os(STAGE) else {
        return;
    };
    let stage = Stage(directory.into());
    let program = env!("CARGO_BIN_EXE_byok-worker-scripted");
    let workers = Workers::open(program.into(), &stage.path("records")).unwrap();
    let launch = stage.launch();
    let runtimes = workers.runtimes(launch.env.clone()).await.unwrap();
    let mut session = open(&runtimes[0], launch).await.unwrap();
    session.control.prompt("endless".into()).await.unwrap();
    session.events.recv().await.unwrap();
    stage.appear("device");
    // Nobody reads the events any more.
    tokio::time::sleep(LONG * 4).await;
}

#[test]
fn a_worker_and_its_agent_end_when_the_device_is_killed() {
    let directory = tempfile::tempdir().unwrap();
    let stage = Stage(directory.path().to_owned());
    let mut device = Command::new(std::env::current_exe().unwrap())
        .args(["device", "--exact", "--nocapture"])
        .env(STAGE, directory.path())
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .spawn()
        .unwrap();
    stage.until("the device is up", || stage.is_up("device"));
    assert!(!stage.is_dead("worker") && !stage.is_dead("agent"));

    device.kill().unwrap();
    device.wait().unwrap();
    stage.until_gone();
}
