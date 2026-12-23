//! The test process owns the trees.

#![allow(clippy::unwrap_used)]

mod actors;

use actors::{AGENT, CROWD, LONG, stage, system, with};
use byok_platform::process_tree::{Pipes, SpawnError};
use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::path::Path;
use std::time::{Duration, Instant};

fn lines(stream: impl Read + Send + 'static) -> impl Iterator<Item = String> {
    BufReader::new(stream)
        .lines()
        .map(Result::unwrap)
        .filter(|line| line.starts_with('@'))
}

#[test]
fn a_root_gets_what_was_passed_and_nothing_else() {
    let (_directory, stage) = stage();
    let root = stage.root("mirror", false);
    let expected: Vec<String> = root
        .env
        .iter()
        .map(|(name, value)| format!("@env {name:?} {value:?}"))
        .collect();
    let (mut tree, pipes) = stage.trees().spawn(root).unwrap();
    let Pipes {
        mut stdin,
        stdout,
        stderr,
    } = pipes;

    let mut stdout = lines(stdout);
    let mut env: Vec<String> = stdout.by_ref().take(expected.len()).collect();
    env.sort();
    assert_eq!(env, expected);
    let cwd = stdout.next().unwrap();
    let cwd = cwd.strip_prefix("@cwd ").expect("no other variable");
    // macOS puts the directory behind a symbolic link.
    let real = |path: &Path| fs::canonicalize(path).unwrap();
    assert_eq!(real(cwd.as_ref()), real(&stage.0));
    assert_eq!(lines(stderr).next().unwrap(), "@error");
    writeln!(stdin, "hello").unwrap();
    assert_eq!(stdout.next().unwrap(), "@echo hello");

    drop(stdin);
    stage.until("the mirror exits", || stage.is_dead("mirror"));
    let mut status = None;
    while status.is_none() {
        status = tree.try_wait().unwrap();
    }
    assert!(status.unwrap().success());
    tree.end(LONG).unwrap();
    assert!(stage.records().is_empty());
}

#[test]
fn end_takes_the_whole_tree_and_never_claims_it_too_early() {
    let (_directory, stage) = stage();
    let (mut tree, _pipes) = stage.trees().spawn(stage.root("agent", true)).unwrap();
    stage.play(&AGENT);

    tree.end(Duration::ZERO).unwrap_err();
    tree.end(LONG).unwrap();
    stage.assert_gone(&AGENT);
    tree.end(Duration::ZERO).unwrap();
    assert!(stage.records().is_empty());
}

#[test]
fn what_outlives_the_root_still_belongs_to_the_tree() {
    let (_directory, stage) = stage();
    let (mut tree, pipes) = stage.trees().spawn(stage.root("agent", false)).unwrap();
    stage.play(&AGENT);

    drop(pipes);
    stage.until("the agent exits", || stage.is_dead("agent"));
    assert!(!stage.is_dead("tool"));
    tree.end(LONG).unwrap();
    stage.assert_gone(&AGENT);
}

/// The agent sees its input close and exits, so nothing leads from the worker to the tools.
#[test]
fn a_device_ends_what_a_killed_worker_leaves() {
    let (_directory, stage) = stage();
    let (mut worker, _pipes) = stage.trees().spawn(stage.root("worker", false)).unwrap();
    stage.play(&with(&["worker"]));

    system::kill(worker.id());
    stage.until("the worker is gone", || stage.is_dead("worker"));
    worker.end(LONG).unwrap();
    stage.assert_gone(&with(&["worker"]));
    assert!(stage.records().is_empty());
}

#[test]
fn a_tree_of_a_living_owner_is_not_an_orphan() {
    let (_directory, stage) = stage();
    let (tree, mut pipes) = stage.trees().spawn(stage.root("mirror", false)).unwrap();

    stage.trees().end_orphans(LONG).unwrap();
    writeln!(pipes.stdin, "alive").unwrap();
    assert!(lines(pipes.stdout).any(|line| line == "@echo alive"));
    drop(tree);
    stage.until_gone(&["mirror"]);
}

#[test]
fn a_program_that_cannot_start_leaves_nothing() {
    let (_directory, stage) = stage();
    for program in [stage.path("missing"), Path::new("relative").to_owned()] {
        let mut root = stage.root("mirror", false);
        root.program = program;
        let error = stage.trees().spawn(root).unwrap_err();
        assert!(matches!(error, SpawnError::Start(_)), "{error}");
        assert!(stage.records().is_empty());
    }
}

#[cfg(unix)]
#[test]
fn a_tree_that_starts_many_processes_does_not_hold_up_the_others() {
    let (_directory, stage) = stage();
    let (mut busy, _pipes) = stage.trees().spawn(stage.root("busy", false)).unwrap();
    stage.until_up(&["busy"]);
    let begin = Instant::now();
    for number in 0..20 {
        let root = stage.root(&format!("idle-{number}"), false);
        let (mut idle, _pipes) = stage.trees().spawn(root).unwrap();
        idle.end(LONG).unwrap();
    }
    let took = begin.elapsed();
    busy.end(LONG).unwrap();
    // On a busy machine it took 28 seconds when they had to be lucky, and 3 when they take turns.
    assert!(took < Duration::from_secs(10), "{took:?}");
}

/// Nobody waits until the daemons were seen. On macOS the creators stay zombies until the end,
/// because an owner can lose the daemon of one that is collected at once, see `process_tree`.
#[test]
fn end_finds_daemons_whose_creator_exited_at_once() {
    let (_directory, stage) = stage();
    let names: Vec<String> = (0..CROWD)
        .flat_map(|number| [format!("starter-{number}"), format!("daemon-{number}")])
        .collect();
    let names: Vec<&str> = names.iter().map(String::as_str).collect();
    let (mut tree, _pipes) = stage.trees().spawn(stage.root("crowd", false)).unwrap();
    stage.until_up(&names);

    tree.end(LONG).unwrap();
    stage.assert_gone(&["crowd"]);
    stage.assert_gone(&names);
}

/// The creator is the root, so its death leaves nobody of the tree but the daemon.
#[test]
fn end_finds_the_daemon_of_a_root_that_exited_at_once() {
    for _ in 0..CROWD {
        let (_directory, stage) = stage();
        let (mut tree, _pipes) = stage.trees().spawn(stage.root("starter-0", false)).unwrap();
        stage.until_up(&["daemon-0"]);
        stage.until_gone(&["starter-0"]);

        tree.end(LONG).unwrap();
        stage.assert_gone(&["daemon-0"]);
    }
}

#[test]
fn a_worker_ends_one_of_its_trees_and_leaves_the_other_alone() {
    let (_directory, stage) = stage();
    let (mut worker, _pipes) = stage.trees().spawn(stage.root("couple", false)).unwrap();
    stage.until_up(&["couple"]);
    stage.until_gone(&["couple"]);
    let status = loop {
        if let Some(status) = worker.try_wait().unwrap() {
            break status;
        }
        std::thread::yield_now();
    };
    let panic = fs::read_to_string(stage.path("couple.panic")).unwrap_or_default();
    assert!(status.success(), "{panic}");
    worker.end(LONG).unwrap();
}

/// Without its record nobody can say who else belonged to the tree, but what is known still ends.
#[cfg(unix)]
#[test]
fn a_damaged_record_prevents_the_proof_and_not_the_end() {
    let (_directory, stage) = stage();
    let (mut worker, _pipes) = stage.trees().spawn(stage.root("worker", false)).unwrap();
    stage.play(&with(&["worker"]));
    system::kill(worker.id());
    stage.until_gone(&["worker"]);
    let agent = format!(".{}.", stage.pid("agent"));
    for path in stage.records() {
        let name = path.file_name().unwrap().to_str().unwrap();
        if name.contains(&agent) && name.ends_with(".tree") {
            fs::write(path, "seen").unwrap();
        }
    }

    worker.end(LONG).unwrap_err();
    stage.assert_gone(&with(&["worker"]));
}
