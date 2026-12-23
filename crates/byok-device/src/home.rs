//! One device per product root and one writer per Agent home.
//!
//! A start goes from type to type, so no step can come before its turn:
//!
//! 1. [`DeviceRoot::open`] takes the lock of the root. It proves that no other device lives. The
//!    agents of the last one may still run.
//! 2. [`DeviceRoot::recover`] returns when they are proven ended, and tries until then. Nothing else
//!    gives a [`Homes`].
//! 3. [`Executions::open`](crate::executions::Executions::open) takes the [`Homes`], reads the
//!    journal and recovers every execution. Before that nobody can take an offer, so the Host keeps
//!    it.

use crate::restart::{Restart, RestartNeeded};
use crate::worker::Workers;
use byok_platform::directory::{Directory, DirectoryId, DirectoryLock};
use byok_platform::process_tree::ProcessTrees;
use byok_runtime::StillRunning;
use byok_wire::v9::common::AgentId;
use std::collections::{HashMap, HashSet};
use std::fs::{self, TryLockError};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::watch;
use tokio::task::spawn_blocking;
use tokio::time::sleep;

const AGENTS: &str = "agents";
const STATE: &str = "state";
const PROCESSES: &str = "processes";
/// Short, because an agent may open a socket in there, and macOS allows 104 bytes for its path.
const SCRATCH: &str = "tmp";

/// How long one try to end the workers of the last start may take.
const END_WITHIN: Duration = Duration::from_secs(10);
/// The pause after the first try. It doubles up to a minute, because a try reads the process table
/// all the time.
const AGAIN: Duration = Duration::from_secs(1);
const LONGEST_PAUSE: Duration = Duration::from_secs(60);

#[derive(Debug, thiserror::Error)]
pub enum HomeError {
    /// Retry after the holder releases the root or home.
    #[error("the device root or Agent home is busy")]
    Busy,
    /// Another Agent owns this directory for the lifetime of the device.
    #[error("the home is already bound to another Agent")]
    Collision,
    #[error("the Agent id is not a portable directory name")]
    InvalidAgent,
    #[error("unsupported Agent home operation: {0:?}")]
    Unsupported(Access),
    #[error(transparent)]
    Io(#[from] io::Error),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Access {
    Writer,
    MemoryReader,
    MemoryCommit,
    Projection,
    RetentionCleanup,
}

/// The locked storage root of a device. Workers of its last start may still run.
#[derive(Debug)]
#[must_use]
pub struct DeviceRoot(Arc<Root>);

/// The homes of a device, after the workers of its last start were proven ended.
///
/// There is one for each start, and no clone. Whoever recovers the executions takes it, so nothing
/// takes a worker of this process for one of the last start.
#[derive(Debug)]
pub struct Homes(Arc<Root>);

/// Every active writer shares it, and with it the device lock.
#[derive(Debug)]
struct Root {
    path: PathBuf,
    directory: Directory,
    _lock: DirectoryLock,
    trees: Arc<ProcessTrees>,
    homes: Mutex<Registry>,
    scratches: AtomicU64,
    orphans: watch::Sender<Option<StillRunning>>,
    restart: Restart,
}

#[derive(Debug, Default)]
struct Registry {
    owners: HashMap<DirectoryId, AgentId>,
    writers: HashSet<AgentId>,
}

impl DeviceRoot {
    /// Opens or creates the product's absolute storage root and takes its lock without waiting.
    ///
    /// On Unix this device creates its directories for the user alone, also when others can read the
    /// root itself. Windows gives them the rights of the directory above, so the product has to
    /// choose a root that only the user can read, such as one in `%LOCALAPPDATA%`.
    ///
    /// The names `agents`, `state`, `processes` and `tmp` in it belong to this module.
    pub fn open(path: &Path) -> Result<Self, HomeError> {
        let directory = Directory::create(path)?;
        let lock = directory.try_lock().map_err(|error| match error {
            TryLockError::WouldBlock => HomeError::Busy,
            TryLockError::Error(error) => HomeError::Io(error),
        })?;
        // `ProcessTrees` would create it with the umask.
        directory.create_dir_all(Path::new(PROCESSES))?;
        Ok(Self(Arc::new(Root {
            path: path.to_owned(),
            directory,
            _lock: lock,
            trees: Arc::new(ProcessTrees::open(&path.join(PROCESSES))?),
            homes: Mutex::default(),
            scratches: AtomicU64::new(0),
            orphans: watch::Sender::default(),
            restart: Restart::default(),
        })))
    }

    pub(crate) fn path(&self) -> &Path {
        &self.0.path
    }

    /// Keeps the lock too.
    pub(crate) fn share(&self) -> Self {
        Self(self.0.clone())
    }

    /// Why [`Self::recover`] has not returned yet, after its first try. `None` when nothing holds it
    /// up. The user has to see this, because no work starts meanwhile: agents of the last run may
    /// still work, and the device tries again by itself. Restarting the computer always helps.
    pub fn orphans(&self) -> watch::Receiver<Option<StillRunning>> {
        self.0.orphans.subscribe()
    }

    /// Returns when no process is left of the workers that the last start had. Then it also removes
    /// their temporary directories.
    pub async fn recover(self) -> Homes {
        let mut pause = AGAIN;
        loop {
            let root = self.0.clone();
            let ended = spawn_blocking(move || root.trees.end_orphans(END_WITHIN)).await;
            let error = match ended {
                Ok(Ok(())) => break,
                Ok(Err(error)) => error.to_string(),
                Err(panic) => panic.to_string(),
            };
            self.0.orphans.send_replace(Some(StillRunning(error)));
            sleep(pause).await;
            pause = LONGEST_PAUSE.min(pause * 2);
        }
        self.0.orphans.send_replace(None);
        let scratch = self.0.path.join(SCRATCH);
        // What stays costs only space, and the next start tries again.
        let _ = spawn_blocking(move || fs::remove_dir_all(scratch)).await;
        Homes(self.0)
    }
}

impl Homes {
    /// Starts the worker program `program`, an absolute path. The next start ends what a kill of
    /// this device leaves of these workers.
    pub fn workers(&self, program: PathBuf) -> Workers {
        let root = &self.0;
        let records = root.path.join(PROCESSES);
        Workers::new(program, records, root.trees.clone(), root.restart.clone())
    }

    /// What this process cannot clear up any more. Empty while nothing is wrong.
    pub fn restart_needed(&self) -> watch::Receiver<Vec<RestartNeeded>> {
        self.0.restart.needed()
    }

    pub(crate) fn restart(&self) -> &Restart {
        &self.0.restart
    }

    pub(crate) fn share(&self) -> Self {
        Self(self.0.clone())
    }

    /// Only the SDK chooses the location, always `agents/<agentId>` beneath this root.
    pub fn acquire(&self, agent_id: &str, access: Access) -> Result<HomeWriter, HomeError> {
        if access != Access::Writer {
            return Err(HomeError::Unsupported(access));
        }
        let agent = AgentId::new(agent_id).map_err(|_| HomeError::InvalidAgent)?;
        let root = &self.0;
        let mut homes = root.homes.lock().expect("home registry poisoned");
        // Even if the home moved, a second writer must not create a replacement.
        if homes.writers.contains(&agent) {
            return Err(HomeError::Busy);
        }
        let directory = root
            .directory
            .create_dir_all(&Path::new(AGENTS).join(agent.as_str()))?;
        // Releasing a writer never transfers its files to a different Agent, even on
        // case-insensitive volumes or after a rename.
        let owner = homes
            .owners
            .entry(directory.id()?)
            .or_insert_with(|| agent.clone());
        if owner != &agent {
            return Err(HomeError::Collision);
        }
        homes.writers.insert(agent.clone());
        Ok(HomeWriter(Some(Held {
            root: root.clone(),
            agent,
            directory,
        })))
    }

    /// A new directory for the temporary files of one execution. The next start removes it when
    /// nobody has done so.
    pub(crate) fn scratch(&self) -> io::Result<PathBuf> {
        let root = &self.0;
        loop {
            let number = root.scratches.fetch_add(1, Ordering::Relaxed);
            let name = Path::new(SCRATCH).join(number.to_string());
            let path = root.path.join(&name);
            // One of the last start can be left, when it could not be removed.
            if !path.try_exists()? {
                root.directory.create_dir_all(&name)?;
                return Ok(path);
            }
        }
    }
}

#[derive(Debug)]
struct Held {
    root: Arc<Root>,
    agent: AgentId,
    directory: Directory,
}

/// Dropping a writer without releasing it reserves the home and keeps the device lock
/// until process exit. A dropped task cannot prove its worker has stopped. Then
/// [`Homes::restart_needed`] says so, and the other homes stay in use.
#[derive(Debug)]
#[must_use]
pub struct HomeWriter(Option<Held>);

impl HomeWriter {
    /// Where the runtimes keep what the next session of the agent needs. `None` after a release.
    pub(crate) fn state(&self) -> Option<io::Result<PathBuf>> {
        let held = self.0.as_ref()?;
        let name = Path::new(STATE).join(held.agent.as_str());
        let made = held.root.directory.create_dir_all(&name);
        Some(made.map(|_| held.root.path.join(name)))
    }

    /// The pinned directory, available only until release.
    pub fn directory(&self) -> Option<&Directory> {
        self.0.as_ref().map(|held| &held.directory)
    }

    /// Where the home was when it was acquired, for a process that starts in it.
    pub fn path(&self) -> Option<PathBuf> {
        let held = self.0.as_ref()?;
        Some(held.root.path.join(AGENTS).join(held.agent.as_str()))
    }

    /// Call only after the worker is proven stopped. Repeating this cannot release a later writer.
    pub fn release(&mut self) {
        if let Some(held) = self.0.take() {
            held.root
                .homes
                .lock()
                .expect("home registry poisoned")
                .writers
                .remove(&held.agent);
        }
    }
}

impl Drop for HomeWriter {
    fn drop(&mut self) {
        if let Some(held) = self.0.take() {
            let agent = held.agent;
            held.root.restart.need(RestartNeeded::HomeLost { agent });
            // Recovery skips trees whose owner is still alive. Intentionally retain one
            // root reference so reopening the device in this process cannot bypass I8.
            std::mem::forget(held.root);
        }
    }
}
