//! Real processes. The test executable starts itself again in the role of a device, a worker, an
//! agent or a tool.
//!
//! Every actor holds a lock on a file of its own until it dies. The system releases the lock, so a
//! free lock proves the death without a process number.

// An agent does not wait for the tools that it starts.
#![allow(clippy::unwrap_used, clippy::zombie_processes)]

use byok_platform::process_tree::{Pipes, ProcessTrees, Root, SpawnError};
use std::collections::BTreeMap;
use std::ffi::OsString;
use std::fs::{self, File};
use std::io::{BufRead, BufReader, Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::thread::sleep;
use std::time::{Duration, Instant};
use tempfile::TempDir;

/// macOS can hold up a new executable, and the files it opens, for many seconds.
const LONG: Duration = Duration::from_secs(60);
const STEP: Duration = Duration::from_millis(5);
/// An actor that a failed test leaves behind ends itself.
const LIFETIME: Duration = Duration::from_secs(240);

const ROLE: &str = "ACTOR_ROLE";
const STAGE: &str = "ACTOR_STAGE";
const STUBBORN: &str = "ACTOR_STUBBORN";

/// Everything below an agent.
const AGENT: [&str; 5] = ["agent", "child", "tool", "shell", "server"];

// --- Actors -------------------------------------------------------------------------------------

/// Not a test. This is where a started actor enters the executable.
#[test]
fn actor() {
    let Ok(role) = std::env::var(ROLE) else {
        return;
    };
    let stage = Stage(std::env::var_os(STAGE).unwrap().into());
    // Most actors have no output that somebody reads.
    let panicked = stage.path(&format!("{role}.panic"));
    std::panic::set_hook(Box::new(move |panic| {
        let _ = fs::write(&panicked, panic.to_string());
    }));
    std::thread::spawn(|| {
        sleep(LIFETIME);
        std::process::exit(3);
    });
    if ["tool", "shell"].contains(&role.as_str()) {
        system::leave_session();
    }
    stage.appear(&role);
    match role.as_str() {
        "device" => {
            let _worker = stage.trees().spawn(stage.root("worker", false)).unwrap();
            forever();
        }
        "worker" => {
            let stubborn = std::env::var_os(STUBBORN).is_some();
            let (mut agent, _pipes) = stage.trees().spawn(stage.root("agent", stubborn)).unwrap();
            until_stdin_closes();
            agent.end(LONG).unwrap();
        }
        "agent" => {
            for role in ["child", "tool", "shell"] {
                stage.start(role);
            }
            until_stdin_closes();
            if std::env::var_os(STUBBORN).is_some() {
                forever();
            }
        }
        // Its server becomes an orphan in a session that is not the agent's.
        "shell" => {
            stage.start("server");
            stage.until("the shell may leave", || stage.path("leave").exists());
        }
        "mirror" => {
            for (name, value) in std::env::vars_os() {
                println!("@env {name:?} {value:?}");
            }
            println!("@cwd {}", std::env::current_dir().unwrap().display());
            eprintln!("@error");
            for line in std::io::stdin().lines() {
                println!("@echo {}", line.unwrap());
            }
        }
        _ => forever(),
    }
    std::process::exit(0);
}

fn forever() -> ! {
    loop {
        std::thread::park();
    }
}

fn until_stdin_closes() {
    let _ = std::io::stdin().read_to_end(&mut Vec::new());
}

#[cfg(unix)]
#[allow(unsafe_code)]
mod system {
    pub fn leave_session() {
        // SAFETY: `setsid` takes no argument.
        assert!(unsafe { libc::setsid() } > 0);
    }

    pub fn freeze(pid: u32) {
        signal(pid, libc::SIGSTOP);
    }

    pub fn kill(pid: u32) {
        signal(pid, libc::SIGKILL);
    }

    fn signal(pid: u32, signal: libc::c_int) {
        // SAFETY: `kill` takes no pointer. The process was started by this test and still runs.
        assert_eq!(unsafe { libc::kill(pid.cast_signed(), signal) }, 0);
    }
}

#[cfg(windows)]
#[allow(unsafe_code)]
mod system {
    use windows_sys::Win32::Foundation::CloseHandle;
    use windows_sys::Win32::System::Threading::{OpenProcess, PROCESS_TERMINATE, TerminateProcess};

    /// Windows has no sessions to leave.
    pub fn leave_session() {}

    /// The kernel kills a worker together with its device, so it needs no help to be too slow.
    pub fn freeze(_pid: u32) {}

    pub fn kill(pid: u32) {
        // SAFETY: the calls take no pointer, and the handle is used only when it is valid.
        unsafe {
            let process = OpenProcess(PROCESS_TERMINATE, 0, pid);
            if !process.is_null() {
                TerminateProcess(process, 9);
                CloseHandle(process);
            }
        }
    }
}

// --- The stage: one directory for each test -----------------------------------------------------

struct Stage(PathBuf);

impl Stage {
    fn path(&self, name: &str) -> PathBuf {
        self.0.join(name)
    }

    fn trees(&self) -> ProcessTrees {
        ProcessTrees::open(&self.path("trees")).unwrap()
    }

    fn records(&self) -> Vec<PathBuf> {
        fs::read_dir(self.path("trees"))
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .collect()
    }

    fn root(&self, role: &str, stubborn: bool) -> Root {
        let mut env = BTreeMap::from([
            (OsString::from(ROLE), OsString::from(role)),
            (STAGE.into(), self.0.clone().into()),
        ]);
        if stubborn {
            env.insert(STUBBORN.into(), "1".into());
        }
        Root {
            program: std::env::current_exe().unwrap(),
            args: ["actor", "--exact", "--nocapture"]
                .map(OsString::from)
                .into(),
            env,
            cwd: self.0.clone(),
        }
    }

    /// Starts an actor that this process does not own as a tree.
    fn start(&self, role: &str) -> Child {
        let root = self.root(role, false);
        Command::new(root.program)
            .args(root.args)
            .envs(root.env)
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap()
    }

    /// Called by the actor itself.
    fn appear(&self, role: &str) {
        let file = File::create(self.path(role)).unwrap();
        file.lock().unwrap();
        std::mem::forget(file);
        let next = self.path(&format!("{role}.next"));
        fs::write(&next, std::process::id().to_string()).unwrap();
        fs::rename(next, self.path(&format!("{role}.up"))).unwrap();
    }

    fn pid(&self, role: &str) -> u32 {
        let text = fs::read_to_string(self.path(&format!("{role}.up"))).unwrap();
        text.parse().unwrap()
    }

    fn is_up(&self, role: &str) -> bool {
        self.path(&format!("{role}.up")).exists()
    }

    fn is_dead(&self, role: &str) -> bool {
        self.is_up(role) && File::open(self.path(role)).unwrap().try_lock().is_ok()
    }

    /// Waits for the actors, and then lets the shell leave its server alone.
    fn play(&self, roles: &[&str]) {
        self.until("every actor is up", || {
            roles.iter().all(|role| self.is_up(role))
        });
        self.until_recorded("shell");
        File::create(self.path("leave")).unwrap();
        self.until("the shell is gone", || self.is_dead("shell"));
        self.until_recorded("server");
        for role in roles.iter().filter(|role| **role != "shell") {
            assert!(!self.is_dead(role), "{role} ended too early");
        }
    }

    /// Records tell what an owner has seen. Windows needs none.
    fn until_recorded(&self, role: &str) {
        if cfg!(unix) {
            let line = format!("\nseen {} ", self.pid(role));
            self.until("the owner has seen the actor", || {
                self.records().iter().any(|path| {
                    // The other files are not complete yet.
                    path.extension() == Some("tree".as_ref())
                        && fs::read_to_string(path).is_ok_and(|text| text.contains(&line))
                })
            });
        }
    }

    /// The proof has been given, so nothing may be left at this moment. Only Windows releases the
    /// locks of a dead process later.
    fn assert_gone(&self, roles: &[&str]) {
        if cfg!(windows) {
            self.until_gone(roles);
        }
        for role in roles {
            assert!(self.is_dead(role), "{role} still runs");
        }
    }

    fn until(&self, what: &str, condition: impl Fn() -> bool) {
        let deadline = Instant::now() + LONG;
        while !condition() {
            if Instant::now() >= deadline {
                let mut told = String::new();
                for entry in fs::read_dir(&self.0).unwrap() {
                    let path = entry.unwrap().path();
                    told += &format!("\n{}", path.file_name().unwrap().display());
                    if path.extension() == Some("panic".as_ref()) {
                        told += &format!(": {}", fs::read_to_string(path).unwrap());
                    }
                }
                panic!("timed out before {what}. The stage holds:{told}");
            }
            sleep(STEP);
        }
    }

    fn until_gone(&self, roles: &[&str]) {
        self.until("every actor is gone", || {
            roles.iter().all(|role| self.is_dead(role))
        });
    }
}

fn stage() -> (TempDir, Stage) {
    let directory = tempfile::tempdir().unwrap();
    let stage = Stage(directory.path().to_owned());
    (directory, stage)
}

fn with(more: &[&'static str]) -> Vec<&'static str> {
    [more, &AGENT].concat()
}

// --- Tests --------------------------------------------------------------------------------------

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
