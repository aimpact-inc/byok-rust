//! One directory for each test. The worker, its agent and the tests all use it.
//!
//! Every actor holds a lock on a file of its own until it dies. The system releases the lock, so a
//! free lock proves the death without a process number.

// Every executable that includes this uses another part.
#![allow(clippy::unwrap_used, dead_code)]

use byok_runtime::testing::{Prompts, ScriptedRuntime};
use byok_runtime::{Descriptor, Launch, Runtime};
use std::collections::BTreeMap;
use std::ffi::OsString;
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

pub const STAGE: &str = "SCRIPTED_STAGE";
/// Makes the worker break the protocol, see `scripted`.
pub const BREAK: &str = "SCRIPTED_BREAK";
/// Makes the worker and its agent put the value everywhere that a key must not go.
pub const LEAK: &str = "SCRIPTED_LEAK";

/// macOS can hold up a new executable for more than a minute.
pub const LONG: Duration = Duration::from_secs(180);

pub const PROMPTS: Prompts = Prompts {
    short: "hello",
    endless: "endless",
};

/// A device root must not be reached through a link, and macOS puts the temporary directory behind
/// one.
pub fn real(path: &Path) -> PathBuf {
    if cfg!(windows) {
        path.to_owned()
    } else {
        path.canonicalize().unwrap()
    }
}

pub struct Stage(pub PathBuf);

impl Stage {
    pub fn path(&self, name: &str) -> PathBuf {
        self.0.join(name)
    }

    pub fn launch(&self) -> Launch {
        for name in ["workspace", "scratch", "tmp"] {
            fs::create_dir_all(self.path(name)).unwrap();
        }
        Launch {
            cwd: self.path("workspace"),
            scratch: self.path("scratch"),
            env: self.env(),
            executable: None,
            model: None,
            resume: None,
            provider_key: None,
            mcp_servers: Vec::new(),
            tool_gate: None,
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

    /// Called by the actor itself.
    pub fn appear(&self, actor: &str) {
        let file = File::create(self.path(actor)).unwrap();
        file.lock().unwrap();
        std::mem::forget(file);
        let mut seen: Vec<String> = std::env::vars_os()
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

    /// Kills the worker. The agent stays, because nobody tells it.
    pub fn kill_worker(&self) {
        kill(&self.pid("worker"));
    }
}

pub fn kill(pid: &str) {
    if cfg!(windows) {
        run("taskkill", &["/F", "/PID", pid]);
    } else {
        run("kill", &["-9", pid]);
    }
}

/// A frozen process does nothing about the death of others. Windows needs no such help: the kernel
/// kills a worker together with its device.
pub fn freeze(pid: &str) {
    if !cfg!(windows) {
        run("kill", &["-STOP", pid]);
    }
}

fn run(program: &str, args: &[&str]) {
    let status = std::process::Command::new(program).args(args).status();
    assert!(status.unwrap().success());
}

pub fn descriptor() -> Descriptor {
    Descriptor {
        tool_gate: true,
        provider_key: true,
        ..ScriptedRuntime::plain().descriptor().clone()
    }
}
