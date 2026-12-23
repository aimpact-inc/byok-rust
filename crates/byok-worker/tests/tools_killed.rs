//! The caller of a command is a process of its own, and the test kills it. The test process owns no
//! tree of its own here, see `killed_device`.

#![allow(clippy::unwrap_used)]

mod stage;
mod tool_stage;

use byok_platform::process_tree::ProcessTrees;
use stage::{LONG, STAGE, Stage};
use std::fs;

#[test]
fn commands_and_what_they_left_behind_end_when_their_caller_is_killed() {
    let directory = tempfile::tempdir().unwrap();
    let stage = Stage(directory.path().to_owned());
    let mut caller = tool_stage::start("caller")
        .env(STAGE, &stage.0)
        .stdout(std::process::Stdio::null())
        .spawn()
        .unwrap();
    let actors = ["server", "parent", "child"];
    stage.until("the actors are up", || {
        actors.iter().all(|actor| stage.is_up(actor))
    });
    // What the caller has not written down is lost with it. Windows needs no record.
    for actor in actors {
        let pid = fs::read_to_string(stage.path(&format!("{actor}.pid"))).unwrap();
        stage.until("the actor is recorded", || {
            cfg!(windows)
                || fs::read_dir(stage.path("records")).unwrap().any(|entry| {
                    fs::read_to_string(entry.unwrap().path())
                        .is_ok_and(|text| text.contains(&format!("seen {pid} ")))
                })
        });
        assert!(!stage.is_dead(actor), "{actor}");
    }

    caller.kill().unwrap();
    caller.wait().unwrap();
    // As the device does before it uses the workspace again.
    let trees = ProcessTrees::open(&stage.path("records")).unwrap();
    trees.end_orphans(LONG).unwrap();
    let gone = || actors.iter().all(|actor| stage.is_dead(actor));
    if cfg!(windows) {
        stage.until("the command is gone", gone);
    }
    assert!(gone(), "a process of the command still runs");
}

#[test]
fn actor() {
    tool_stage::enter();
}
