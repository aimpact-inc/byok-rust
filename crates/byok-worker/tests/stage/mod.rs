//! One directory for each test. The worker, its agent and the tests all use it.
//!
//! Every actor holds a lock on a file of its own until it dies. The system releases the lock, so a
//! free lock proves the death without a process number.

// Every executable that includes this uses another part.
#![allow(clippy::unwrap_used, dead_code)]

pub mod model;

use byok_runtime::testing::{Prompts, ScriptedRuntime};
use byok_runtime::{Descriptor, Launch, Runtime, UserInput};
use std::collections::BTreeMap;
use std::ffi::OsString;
use std::fs::{self, File, OpenOptions};
use std::io::{ErrorKind, Write};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

pub const STAGE: &str = "SCRIPTED_STAGE";
/// Makes `byok-worker-scripted` serve the unpinned pi driver for fake-pi tests.
pub const FAKE_PI: &str = "SCRIPTED_PI";
/// Makes the worker break the protocol, see `scripted`.
pub const BREAK: &str = "SCRIPTED_BREAK";
/// Makes the worker and its agent put the value everywhere that a key must not go.
pub const LEAK: &str = "SCRIPTED_LEAK";

/// Makes the worker open no session, after its agent is up.
pub const HOLD: &str = "SCRIPTED_HOLD";
/// Makes the driver hold its end of the events for ever.
pub const KEEP: &str = "SCRIPTED_KEEP";
/// The file that the worker makes when it ends by itself.
pub const DONE: &str = "worker.done";

/// The file with the frames that the fake pi has read.
pub const HEARD: &str = "pi.heard";
/// The file with the instructions of each start of the fake pi.
pub const INSTRUCTIONS: &str = "pi.instructions";

/// macOS can hold up a new executable for more than a minute.
pub const LONG: Duration = Duration::from_secs(180);

pub const PROMPTS: Prompts = Prompts {
    short: "hello",
    endless: "endless",
};

/// A device root must not be reached through a link, and macOS puts the temporary directory behind
/// one. Windows can name it in its short form, as `RUNNER~1`, and Claude Code writes to no such path.
pub fn real(path: &Path) -> PathBuf {
    let path = path.canonicalize().unwrap();
    // Not every program takes the prefix that Windows adds here.
    match path.to_str().unwrap().strip_prefix(r"\\?\") {
        Some(path) => path.into(),
        None => path,
    }
}

pub struct Stage(pub PathBuf);

impl Stage {
    pub fn path(&self, name: &str) -> PathBuf {
        self.0.join(name)
    }

    pub fn launch(&self) -> Launch {
        for name in ["workspace", "scratch", "state", "tmp"] {
            fs::create_dir_all(self.path(name)).unwrap();
        }
        Launch {
            cwd: self.path("workspace"),
            scratch: self.path("scratch"),
            state: self.path("state"),
            env: self.env(),
            executable: None,
            model: None,
            effort: None,
            temperature: None,
            instructions: None,
            provider: None,
            subscription: false,
            resume: None,
            provider_key: None,
            mcp_servers: Vec::new(),
            tool_gate: None,
            file_scope: None,
            read_only: false,
            without_asking: false,
            images: false,
            skills: Vec::new(),
            search: None,
            search_keys: byok_runtime::SearchKeys::default(),
            prepared: None,
        }
    }

    pub fn env(&self) -> BTreeMap<OsString, OsString> {
        let mut env = BTreeMap::from([(STAGE.into(), self.0.clone().into())]);
        // What goes to the temporary directory of the system is also found on the stage.
        for name in ["TMPDIR", "TEMP", "TMP"] {
            env.insert(name.into(), self.path("tmp").into());
        }
        env
    }

    /// An input with an image of `side` pixels.
    pub fn picture(&self, text: &str, side: u32) -> UserInput {
        let path = self.path("picture.png");
        image::RgbImage::from_fn(side, side, |x, y| image::Rgb([x as u8, y as u8, 7]))
            .save(&path)
            .unwrap();
        UserInput {
            text: text.into(),
            images: vec![path],
        }
    }

    /// Called by the actor itself.
    pub fn appear(&self, actor: &str) {
        let file = File::create(self.path(actor)).unwrap();
        file.lock().unwrap();
        std::mem::forget(file);
        let mut seen: Vec<String> = std::env::vars_os()
            // Every macOS program that links CoreFoundation sets this for itself.
            .filter(|(name, _)| name != "__CF_USER_TEXT_ENCODING")
            .map(|(name, value)| format!("{name:?}={value:?}"))
            .collect();
        seen.sort();
        fs::write(self.path(&format!("{actor}.env")), seen.join("\n")).unwrap();
        let args: Vec<_> = std::env::args_os().collect();
        fs::write(self.path(&format!("{actor}.args")), format!("{args:?}")).unwrap();
        let next = self.path(&format!("{actor}.next"));
        fs::write(&next, std::process::id().to_string()).unwrap();
        fs::rename(next, self.path(&format!("{actor}.pid"))).unwrap();
    }

    pub fn is_up(&self, actor: &str) -> bool {
        self.path(&format!("{actor}.pid")).exists()
    }

    pub fn is_dead(&self, actor: &str) -> bool {
        self.is_up(actor) && File::open(self.path(actor)).unwrap().try_lock().is_ok()
    }

    pub fn until(&self, what: &str, condition: impl Fn() -> bool) {
        let deadline = Instant::now() + LONG;
        while !condition() {
            assert!(Instant::now() < deadline, "timed out before {what}");
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    pub fn until_gone(&self) {
        self.until("the worker and its agent are gone", || {
            self.is_dead("worker") && self.is_dead("agent")
        });
    }

    /// `close` has given its proof, so nothing may be left at this moment. Only Windows releases
    /// the locks of a dead process later.
    pub fn assert_gone(&self) {
        if cfg!(windows) {
            self.until_gone();
        }
        assert!(self.is_dead("worker"), "the worker still runs");
        assert!(self.is_dead("agent"), "the agent still runs");
    }

    pub fn pid(&self, actor: &str) -> String {
        fs::read_to_string(self.path(&format!("{actor}.pid"))).unwrap()
    }

    /// Names every file below the stage that holds `marker`.
    pub fn files_with(&self, marker: &str) -> Vec<String> {
        fn search(root: &Path, directory: &Path, marker: &str, found: &mut Vec<String>) {
            let entries = match fs::read_dir(directory) {
                // An owner of records and an agent replace and remove files at any time.
                Err(error) if error.kind() == ErrorKind::NotFound => return,
                entries => entries.unwrap(),
            };
            for entry in entries {
                let path = entry.unwrap().path();
                let name = path.strip_prefix(root).unwrap().to_str().unwrap();
                assert!(!name.contains(marker), "{name}");
                // Empty, and Windows lets nobody read a file that is locked.
                if ["worker", "agent"].contains(&name) {
                    continue;
                }
                let kind = fs::symlink_metadata(&path);
                if kind.as_ref().is_ok_and(|kind| kind.is_dir()) {
                    search(root, &path, marker, found);
                    continue;
                }
                if !kind.is_ok_and(|kind| kind.is_file()) {
                    continue;
                }
                let bytes = match fs::read(&path) {
                    Err(error) if error.kind() == ErrorKind::NotFound => continue,
                    bytes => bytes.unwrap(),
                };
                let holds =
                    |bytes: &[u8]| bytes.windows(marker.len()).any(|w| w == marker.as_bytes());
                if holds(&bytes) {
                    found.push(name.replace('\\', "/"));
                }
            }
        }
        let mut found = Vec::new();
        search(&self.0, &self.0, marker, &mut found);
        found.sort();
        found
    }

    /// Kills the worker. The agent stays, because nobody tells it.
    pub fn kill_worker(&self) {
        kill(&self.pid("worker"));
    }
}

pub fn kill(pid: &str) {
    assert!(try_kill(pid));
}

/// `false` when nobody has this id any more.
pub fn try_kill(pid: &str) -> bool {
    if cfg!(windows) {
        runs("taskkill", &["/F", "/PID", pid])
    } else {
        runs("kill", &["-9", pid])
    }
}

/// A frozen process does nothing about the death of others. Windows needs no such help: the kernel
/// kills a worker together with its device.
pub fn freeze(pid: &str) {
    if !cfg!(windows) {
        assert!(runs("kill", &["-STOP", pid]));
    }
}

fn runs(program: &str, args: &[&str]) -> bool {
    let status = std::process::Command::new(program).args(args).status();
    status.unwrap().success()
}

/// Adds a line that survives a kill. One write, or a kill could leave a part of the line.
pub fn note(stage: &Stage, file: &str, line: &str) {
    let path = stage.path(file);
    let mut file = OpenOptions::new().create(true).append(true).open(path);
    let line = format!("{line}\n");
    file.as_mut().unwrap().write_all(line.as_bytes()).unwrap();
}

pub fn notes(stage: &Stage, file: &str) -> Vec<String> {
    let notes = fs::read_to_string(stage.path(file)).unwrap_or_default();
    notes.lines().map(Into::into).collect()
}

pub fn descriptor() -> Descriptor {
    Descriptor {
        tool_gate: true,
        provider_key: true,
        images: true,
        skills: true,
        ..ScriptedRuntime::plain().descriptor().clone()
    }
}
