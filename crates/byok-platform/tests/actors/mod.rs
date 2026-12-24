//! The test executables start themselves again in the role of a device, a worker, an agent or a tool.
//!
//! Every actor holds a lock on a file of its own until it dies. The system releases the lock, so a
//! free lock proves the death without a process number.

// An agent does not wait for the tools that it starts. No test uses everything.
#![allow(clippy::unwrap_used, clippy::zombie_processes, dead_code)]

use byok_platform::process_tree::{ProcessTrees, Root};
use std::collections::BTreeMap;
use std::ffi::OsString;
use std::fs::{self, File};
use std::io::Read;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::thread::sleep;
use std::time::{Duration, Instant};
use tempfile::TempDir;

/// macOS can hold up a new executable, and the files it opens, for many seconds.
pub const LONG: Duration = Duration::from_secs(60);
const STEP: Duration = Duration::from_millis(5);
/// An actor that a failed test leaves behind ends itself.
const LIFETIME: Duration = Duration::from_secs(240);

const ROLE: &str = "ACTOR_ROLE";
const STAGE: &str = "ACTOR_STAGE";
const STUBBORN: &str = "ACTOR_STUBBORN";

/// How many daemons a crowd starts.
pub const CROWD: usize = 20;

/// Everything below an agent.
pub const AGENT: [&str; 5] = ["agent", "child", "tool", "shell", "server"];

// --- Actors -------------------------------------------------------------------------------------

/// Not a test. This is where a started actor enters the executable. A role may end in a number, as
/// in `daemon-7`.
#[test]
fn actor() {
    let Ok(name) = std::env::var(ROLE) else {
        return;
    };
    let (role, number) = name.split_once('-').unwrap_or((&name, ""));
    let stage = Stage(std::env::var_os(STAGE).unwrap().into());
    // Most actors have no output that somebody reads.
    let panicked = stage.path(&format!("{name}.panic"));
    std::panic::set_hook(Box::new(move |panic| {
        let _ = fs::write(&panicked, panic.to_string());
    }));
    std::thread::spawn(|| {
        sleep(LIFETIME);
        std::process::exit(3);
    });
    if ["tool", "shell"].contains(&role) {
        system::leave_session();
    }
    stage.appear(&name);
    match role {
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
        }
        "crowd" => {
            let mut starters: Vec<Child> = (0..CROWD)
                .map(|number| stage.start(&format!("starter-{number}")))
                .collect();
            // Like a shell, so that nothing is left of a starter. On macOS that is a race which an
            // owner can lose, see `process_tree`. There the starters stay in the process table.
            if !cfg!(target_os = "macos") {
                for starter in &mut starters {
                    starter.wait().unwrap();
                }
            }
            forever();
        }
        // A build does the same: many commands at once, and each of them is short.
        #[cfg(unix)]
        "busy" => {
            for _ in 0..8 {
                let mut shell = Command::new("/bin/sh");
                shell.args(["-c", "while :; do /bin/sleep 0.01; done"]);
                shell.stdin(Stdio::null()).spawn().unwrap();
            }
            forever();
        }
        "starter" => system::start_daemon(&mut stage.command(&format!("daemon-{number}"))),
        // Owns two trees. The root of one of them dies and leaves a daemon.
        "couple" => {
            let trees = stage.trees();
            let (mut first, _pipes) = trees.spawn(stage.root("holder", false)).unwrap();
            let (mut second, _pipes) = trees.spawn(stage.root("starter-0", false)).unwrap();
            stage.until_up(&["holder", "daemon-0"]);
            stage.until_gone(&["starter-0"]);
            first.end(LONG).unwrap();
            stage.assert_gone(&["holder"]);
            assert!(!stage.is_dead("daemon-0"), "it belongs to the other tree");
            assert!(!second.is_gone(), "the daemon belongs to it");
            system::kill(stage.pid("daemon-0"));
            stage.until("the tree is gone", || second.is_gone());
            stage.assert_gone(&["daemon-0"]);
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
pub mod system {
    use std::os::unix::process::CommandExt;
    use std::process::Command;

    pub fn leave_session() {
        // SAFETY: `setsid` takes no argument.
        assert!(unsafe { libc::setsid() } > 0);
    }

    /// As `daemon(3)`: fork, exit at once, and let the child leave the session.
    pub fn start_daemon(command: &mut Command) {
        // SAFETY: the forked child calls only `setsid` before `exec`.
        unsafe {
            command.pre_exec(|| match libc::fork() {
                0 if libc::setsid() > 0 => Ok(()),
                1.. => libc::_exit(0),
                _ => Err(std::io::Error::last_os_error()),
            })
        };
        panic!("{}", command.exec());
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
pub mod system {
    use windows_sys::Win32::Foundation::CloseHandle;
    use windows_sys::Win32::System::Threading::{OpenProcess, PROCESS_TERMINATE, TerminateProcess};

    /// Windows has no sessions to leave.
    pub fn leave_session() {}

    pub fn start_daemon(command: &mut std::process::Command) {
        command.spawn().unwrap();
    }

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

pub struct Stage(pub PathBuf);

impl Stage {
    pub fn path(&self, name: &str) -> PathBuf {
        self.0.join(name)
    }

    pub fn trees(&self) -> ProcessTrees {
        ProcessTrees::open(&self.path("trees")).unwrap()
    }

    pub fn records(&self) -> Vec<PathBuf> {
        fs::read_dir(self.path("trees"))
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .collect()
    }

    pub fn root(&self, role: &str, stubborn: bool) -> Root {
        let mut env = BTreeMap::from([
            (OsString::from(ROLE), OsString::from(role)),
            (STAGE.into(), self.0.clone().into()),
        ]);
        if stubborn {
            env.insert(STUBBORN.into(), "1".into());
        }
        Root {
            program: std::env::current_exe().unwrap(),
            args: ["actors::actor", "--exact", "--nocapture"]
                .map(OsString::from)
                .into(),
            env,
            cwd: self.0.clone(),
        }
    }

    /// Starts an actor that this process does not own as a tree.
    pub fn start(&self, role: &str) -> Child {
        self.command(role).stdin(Stdio::piped()).spawn().unwrap()
    }

    fn command(&self, role: &str) -> Command {
        let root = self.root(role, false);
        let mut command = Command::new(root.program);
        command
            .args(root.args)
            .envs(root.env)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        command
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

    pub fn pid(&self, role: &str) -> u32 {
        let text = fs::read_to_string(self.path(&format!("{role}.up"))).unwrap();
        text.parse().unwrap()
    }

    pub fn is_up(&self, role: &str) -> bool {
        self.path(&format!("{role}.up")).exists()
    }

    pub fn is_dead(&self, role: &str) -> bool {
        self.is_up(role) && File::open(self.path(role)).unwrap().try_lock().is_ok()
    }

    /// Waits until the shell has left its server alone, and for nothing that an owner does.
    pub fn play(&self, roles: &[&str]) {
        self.until_up(roles);
        self.until_gone(&["shell"]);
        for role in roles.iter().filter(|role| **role != "shell") {
            assert!(!self.is_dead(role), "{role} ended too early");
        }
    }

    pub fn until_up(&self, roles: &[&str]) {
        self.until("every actor is up", || {
            roles.iter().all(|role| self.is_up(role))
        });
    }

    /// What the owners have not written down is lost when they die together. Windows writes nothing.
    pub fn until_recorded(&self, roles: &[&str]) {
        if cfg!(windows) {
            return;
        }
        for role in roles {
            let start = format!("seen {} ", self.pid(role));
            self.until("the owner has recorded the actor", || {
                self.records().iter().any(|path| {
                    // The other files are not complete yet.
                    path.extension() == Some("tree".as_ref())
                        && fs::read_to_string(path)
                            .is_ok_and(|text| text.lines().any(|line| line.starts_with(&start)))
                })
            });
        }
    }

    /// The proof has been given, so nothing may be left at this moment. Only Windows releases the
    /// locks of a dead process later.
    pub fn assert_gone(&self, roles: &[&str]) {
        if cfg!(windows) {
            self.until_gone(roles);
        }
        for role in roles {
            assert!(self.is_dead(role), "{role} still runs");
        }
    }

    pub fn until(&self, what: &str, mut condition: impl FnMut() -> bool) {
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

    pub fn until_gone(&self, roles: &[&str]) {
        self.until("every actor is gone", || {
            roles.iter().all(|role| self.is_dead(role))
        });
    }
}

pub fn stage() -> (TempDir, Stage) {
    let directory = tempfile::tempdir().unwrap();
    let stage = Stage(directory.path().to_owned());
    (directory, stage)
}

pub fn with(more: &[&'static str]) -> Vec<&'static str> {
    [more, &AGENT].concat()
}
