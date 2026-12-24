//! Process trees that can be proven ended.
//!
//! **Windows.** The root starts suspended, joins a kill-on-close Job and only then runs. The
//! kernel puts every descendant into the Job, counts them, and kills them when the owner dies. `Ok`
//! means that every process of the tree is gone.
//!
//! **Linux and macOS.** `Ok` means that every process is gone that was observed or is still linked
//! to the tree. No kernel object holds a tree. The root leads a session of its own and is recorded
//! in a directory before it runs. A process belongs to the tree when its parent does, when its
//! session does, or, on macOS, when the process that created it did. This module looks at least
//! every [`LOOK_EVERY`], and on macOS also after every fork.
//!
//! What can escape there:
//!
//! - macOS: a process that left its session, if no look saw its creator run after the last `exec`
//!   of that creator. A look takes about a millisecond, but a busy machine can delay it. A daemon
//!   whose creator only forks and exits is therefore sometimes lost.
//! - Linux: nothing while an owner lives, because the root adopts what is below it, and the owner
//!   adopts what is below a dead root. If two trees of one owner can have created an orphan, it is
//!   spared, and both are not proven ended before the owner ends both.
//! - Both, after an owner was SIGKILLed: its trees keep running until somebody ends them. That is
//!   the owner's own owner through [`OwnedTree::end`], or, when that one died too, the next start
//!   through [`ProcessTrees::end_orphans`]. The next start only knows the looks that were written.
//!   What left its session since the last one can be missing, and until that start the survivors
//!   go on and can start more. If the owner died while it ended a tree, members can stay stopped
//!   until then.
//! - Linux with `hidepid`: a process that runs as another user cannot be seen.
//!
//! **Everywhere.** Work that is handed to a service of the system (launchd, `systemd-run`, docker,
//! Task Scheduler) is not part of the tree.
//!
//! **A process that owns trees must start everything that leaves its session through
//! [`ProcessTrees`].** On Linux any other such child is taken for an orphan of a tree: it can be
//! killed, and its exit status is lost. That includes what an ordinary command leaves behind, such
//! as a detached `git maintenance`.

#[cfg(unix)]
mod posix;
#[cfg(windows)]
mod windows;

#[cfg(unix)]
use posix as sys;
#[cfg(windows)]
use windows as sys;

use crate::output::Output;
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
    /// The directory belongs to this module: keep no other files there.
    ///
    /// On Linux this changes the whole process, for good: it adopts every orphan below it
    /// (`PR_SET_CHILD_SUBREAPER`). While it owns a tree, adopted processes of other sessions are
    /// collected when they end. One in the session of this process cannot be told from a child
    /// that somebody waits for, so it stays a zombie until this process exits.
    pub fn open(records: &Path) -> io::Result<Self> {
        std::fs::create_dir_all(records)?;
        sys::Trees::open(records).map(Self)
    }

    pub fn spawn(&self, root: Root) -> Result<(OwnedTree, Pipes), SpawnError> {
        let mut tree = self.start(root, Stdio::piped())?;
        let child = &mut tree.child;
        let (Some(stdin), Some(stdout), Some(stderr)) =
            (child.stdin.take(), child.stdout.take(), child.stderr.take())
        else {
            unreachable!("the three streams are piped")
        };
        let pipes = Pipes {
            stdin,
            stdout,
            stderr,
        };
        Ok((tree, pipes))
    }

    /// Nobody will send the root anything. Its input is the null device, because some programs take
    /// a pipe for their input even if it is closed: `rg word` would search that and not the files.
    pub fn spawn_without_input(&self, root: Root) -> Result<(OwnedTree, Output), SpawnError> {
        let mut tree = self.start(root, Stdio::null())?;
        let (Some(stdout), Some(stderr)) = (tree.child.stdout.take(), tree.child.stderr.take())
        else {
            unreachable!("both streams are piped")
        };
        Ok((tree, Output::new(stdout, stderr)))
    }

    fn start(&self, root: Root, stdin: Stdio) -> Result<OwnedTree, SpawnError> {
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
            .stdin(stdin)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        let (child, tree) = self.0.spawn(command)?;
        Ok(OwnedTree {
            child,
            tree,
            ended: false,
        })
    }

    /// Ends every recorded tree whose owner is dead, with the trees that those trees own. Call it
    /// at start, before a workspace is used again. Trees of living owners are left alone, and one
    /// that is exiting is waited for. If it has not ended in time, that is an error. A tree
    /// that cannot be proven ended does not hold up the others; the error names all of them.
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

    /// Whether nothing of the tree runs any more, with the proof that [`Self::end`] gives. This
    /// kills nothing. `false` can also mean that the proof is missing.
    pub fn is_gone(&mut self) -> bool {
        self.ended = self.ended || self.tree.is_gone(&mut self.child);
        self.ended
    }

    /// Kills the tree without asking.
    ///
    /// `Ok` means on Windows that every process of the tree is gone, and on Linux and macOS that
    /// every process is gone that was observed or is still linked to the tree. The [module](self)
    /// tells what can escape. After an error the call can be repeated. A file system that hangs can
    /// hold it up for longer than `within`.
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
