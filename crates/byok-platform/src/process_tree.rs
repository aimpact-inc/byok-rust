//! Process trees that can be proven ended.
//!
//! [`OwnedTree::end`] returns `Ok` only when every process of the tree is gone.
//!
//! **Windows.** The root starts suspended, joins a kill-on-close Job and only then runs. The
//! kernel puts every descendant into the Job, counts them, and kills them when the owner dies.
//!
//! **Linux and macOS.** The root leads a session of its own and is recorded in a directory before
//! it runs. A process belongs to the tree when its parent or its session does. No kernel object
//! holds the tree, so there are two limits:
//!
//! - When an owner is SIGKILLed, its trees keep running until somebody ends them: the owner's own
//!   owner through [`OwnedTree::end`], or the next start through [`ProcessTrees::end_orphans`].
//! - A process that entered a session of its own is known by its ancestors. If they all exit before
//!   this module looks, it is lost. On Linux the root adopts such a process, so this can only
//!   happen within [`LOOK_EVERY`] before the root itself dies. macOS has no adoption; there the
//!   module looks after every fork. After the death of an owner only the looks count that it had
//!   written to the directory.

#[cfg(unix)]
mod posix;
#[cfg(windows)]
mod windows;

#[cfg(unix)]
use posix as sys;
#[cfg(windows)]
use windows as sys;

use std::collections::BTreeMap;
use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStderr, ChildStdin, ChildStdout, Command, ExitStatus, Stdio};
use std::time::{Duration, Instant};
use std::{fmt, io};

/// The longest time between two looks at a running tree on Linux and macOS.
pub const LOOK_EVERY: Duration = Duration::from_secs(1);

const POLL: Duration = Duration::from_millis(5);
const DROP_WITHIN: Duration = Duration::from_secs(2);

/// The program at the root of a tree.
pub struct Root {
    /// Absolute, because each system searches for a relative program in a different place.
    pub program: PathBuf,
    pub args: Vec<OsString>,
    /// The complete environment. Nothing is added to it.
    pub env: BTreeMap<OsString, OsString>,
    pub cwd: PathBuf,
}

/// Arguments and environment can hold secrets of the user, so they are left out.
impl fmt::Debug for Root {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Root")
            .field("program", &self.program)
            .field("cwd", &self.cwd)
            .finish_non_exhaustive()
    }
}

/// The owner's ends of the standard streams of a root.
#[derive(Debug)]
pub struct Pipes {
    pub stdin: ChildStdin,
    pub stdout: ChildStdout,
    pub stderr: ChildStderr,
}

/// No process is left behind when a spawn fails.
#[derive(Debug, thiserror::Error)]
pub enum SpawnError {
    #[error("the program did not start: {0}")]
    Start(#[source] io::Error),
    #[error("the process tree could not be owned: {0}")]
    Own(#[source] io::Error),
}

/// At least one process may still run.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("the process tree is not proven ended: {0}")]
pub struct NotProven(String);

/// Starts process trees and ends those that a dead owner left behind.
#[derive(Debug)]
pub struct ProcessTrees(sys::Trees);

impl ProcessTrees {
    /// `records` is a directory on this machine. A device and its workers must use the same one,
    /// or a device cannot find what a killed worker had started. Windows writes nothing to it.
    pub fn open(records: &Path) -> io::Result<Self> {
        std::fs::create_dir_all(records)?;
        Ok(Self(sys::Trees::open(records)))
    }

    pub fn spawn(&self, root: Root) -> Result<(OwnedTree, Pipes), SpawnError> {
        if !root.program.is_absolute() {
            return Err(SpawnError::Start(io::Error::new(
                io::ErrorKind::InvalidInput,
                "the program path is not absolute",
            )));
        }
        let mut command = Command::new(root.program);
        command
            .args(root.args)
            .env_clear()
            .envs(root.env)
            .current_dir(root.cwd)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        let (mut child, tree) = self.0.spawn(command)?;
        let (Some(stdin), Some(stdout), Some(stderr)) =
            (child.stdin.take(), child.stdout.take(), child.stderr.take())
        else {
            unreachable!("the three streams are piped")
        };
        let tree = OwnedTree {
            child,
            tree,
            ended: false,
        };
        Ok((
            tree,
            Pipes {
                stdin,
                stdout,
                stderr,
            },
        ))
    }

    /// Ends every recorded tree whose owner is dead, with the trees that those trees own. Call it
    /// at start, before a workspace is used again. Trees of living owners are left alone.
    ///
    /// On Windows the kernel has already terminated them when their owner died.
    pub fn end_orphans(&self, within: Duration) -> Result<(), NotProven> {
        self.0.end_orphans(Instant::now() + within)
    }
}

/// A running tree. Dropping it ends it too, but nobody learns whether that worked.
#[derive(Debug)]
#[must_use = "dropping a tree ends it"]
pub struct OwnedTree {
    child: Child,
    tree: sys::Tree,
    ended: bool,
}

impl OwnedTree {
    /// The process id of the root.
    pub fn id(&self) -> u32 {
        self.child.id()
    }

    /// The exit status of the root. Other processes of the tree may outlive it.
    pub fn try_wait(&mut self) -> io::Result<Option<ExitStatus>> {
        self.child.try_wait()
    }

    /// Kills the tree without asking. `Ok` proves that every process of it is gone. After an error
    /// the call can be repeated.
    pub fn end(&mut self, within: Duration) -> Result<(), NotProven> {
        if !self.ended {
            self.tree.end(&mut self.child, Instant::now() + within)?;
            self.ended = true;
        }
        Ok(())
    }
}

impl Drop for OwnedTree {
    fn drop(&mut self) {
        // After a failure the record stays, or the Job closes with this value.
        let _ = self.end(DROP_WITHIN);
    }
}
