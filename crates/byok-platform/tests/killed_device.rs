//! The device is a process of its own, and the test kills it. The test process owns no tree here: it
//! would have to start whatever leaves its session through `ProcessTrees`.

#![allow(clippy::unwrap_used)]

mod actors;

use actors::{AGENT, LONG, stage, system, with};

#[test]
fn a_worker_ends_its_agent_when_the_device_is_killed() {
    let (_directory, stage) = stage();
    let mut device = stage.start("device");
    stage.play(&with(&["device", "worker"]));

    device.kill().unwrap();
    device.wait().unwrap();
    stage.until_gone(&with(&["device", "worker"]));
}

#[test]
fn the_next_start_ends_what_a_killed_device_and_worker_leave() {
    let (_directory, stage) = stage();
    let mut device = stage.start("device");
    stage.play(&with(&["device", "worker"]));

    stage.until_recorded(&AGENT[1..3]);
    stage.until_recorded(&["server"]);
    // A frozen worker cannot react to the death of the device.
    let worker = stage.pid("worker");
    system::freeze(worker);
    device.kill().unwrap();
    device.wait().unwrap();
    system::kill(worker);
    stage.trees().end_orphans(LONG).unwrap();
    stage.assert_gone(&with(&["device", "worker"]));
    assert!(stage.records().is_empty());
}
