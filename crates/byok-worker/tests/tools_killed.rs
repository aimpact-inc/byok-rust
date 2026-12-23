//! The caller of a command is a process of its own, and the test kills it. The test process owns no
//! tree of its own here, see `killed_device`.

#![allow(clippy::unwrap_used)]

mod stage;
mod tool_stage;

use byok_platform::process_tree::ProcessTrees;
use stage::{LONG, STAGE, Stage};
use std::fs;

#[test]
fn a_command_ends_when_its_caller_is_killed() {
    let directory = tempfile::tempdir().unwrap();
    let stage = Stage(directory.path().canonicalize().unwrap());
    let mut caller = tool_stage::start("caller")
        .env(STAGE, &stage.0)
        .stdout(std::process::Stdio::null())
        .spawn()
        .unwrap();
    stage.until("the child is up", || stage.is_up("child"));
    // What the caller has not written down is lost with it. Windows needs no record.
    let pid = fs::read_to_string(stage.path("child.pid")).unwrap();
    stage.until("the child is recorded", || {
        cfg!(windows)
            || fs::read_dir(stage.path("records")).unwrap().any(|entry| {
                fs::read_to_string(entry.unwrap().path())
                    .is_ok_and(|text| text.contains(&format!("seen {pid} ")))
            })
    });
    assert!(!stage.is_dead("parent") && !stage.is_dead("child"));

    caller.kill().unwrap();
    caller.wait().unwrap();
    // As the device does before it uses the workspace again.
    let trees = ProcessTrees::open(&stage.path("records")).unwrap();
    trees.end_orphans(LONG).unwrap();
    let gone = || stage.is_dead("parent") && stage.is_dead("child");
    if cfg!(windows) {
        stage.until("the command is gone", gone);
    }
    assert!(gone(), "a process of the command still runs");
}

#[test]
fn actor() {
    tool_stage::enter();
}
