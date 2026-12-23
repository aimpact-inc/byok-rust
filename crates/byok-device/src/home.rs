//! One device per product root and one writer per Agent home.
//!
//! Take the [`DeviceRoot`] lock first, then call
//! [`ProcessTrees::end_orphans`](byok_platform::process_tree::ProcessTrees::end_orphans) and
//! finish recovery **before** reusing any workspace. Taking the lock only proves that another
//! device no longer holds it. Its agents may still be alive.

use byok_platform::directory::{Directory, DirectoryId, DirectoryLock};
use byok_wire::v9::common::AgentId;
use std::collections::{HashMap, HashSet};
use std::fs::TryLockError;
use std::io;
use std::path::Path;
use std::sync::{Arc, Mutex};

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

/// A clone shares the device lock, including the clone held by each active writer.
#[derive(Clone, Debug)]
pub struct DeviceRoot(Arc<Root>);

#[derive(Debug)]
struct Root {
    directory: Directory,
    _lock: DirectoryLock,
    homes: Mutex<Homes>,
}

#[derive(Debug, Default)]
struct Homes {
    owners: HashMap<DirectoryId, AgentId>,
    writers: HashSet<AgentId>,
}

impl DeviceRoot {
    /// Opens or creates the product's absolute storage root and takes its lock without waiting.
    pub fn open(path: &Path) -> Result<Self, HomeError> {
        let directory = Directory::create(path)?;
        let lock = directory.try_lock().map_err(|error| match error {
            TryLockError::WouldBlock => HomeError::Busy,
            TryLockError::Error(error) => HomeError::Io(error),
        })?;
        Ok(Self(Arc::new(Root {
            directory,
            _lock: lock,
            homes: Mutex::default(),
        })))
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
            .create_dir_all(&Path::new("agents").join(agent.as_str()))?;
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
}

#[derive(Debug)]
struct Held {
    root: Arc<Root>,
    agent: AgentId,
    directory: Directory,
}

/// Dropping a writer without releasing it reserves the home and keeps the device lock
/// until process exit. A dropped task cannot prove its worker has stopped.
#[derive(Debug)]
#[must_use]
pub struct HomeWriter(Option<Held>);

impl HomeWriter {
    /// The pinned directory, available only until release.
    pub fn directory(&self) -> Option<&Directory> {
        self.0.as_ref().map(|held| &held.directory)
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
            // Recovery skips trees whose owner is still alive. Intentionally retain one
            // root reference so reopening the device in this process cannot bypass I8.
            std::mem::forget(held.root);
        }
    }
}
