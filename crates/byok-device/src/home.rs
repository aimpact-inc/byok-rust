//! One device per product root, and one writer per Agent home beside a few readers.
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
//!
//! All homes of one start belong to one tenant, and lie in `agents/<agentId>`. The first use of a home
//! sets those of another tenant apart.

mod tenants;

use crate::memory::{self, AgentMemory, Fingerprint, MemoryAccess, MemoryBackupStore, MemoryIndex};
use crate::restart::{Restart, RestartNeeded};
use crate::worker::Workers;
use byok_platform::directory::{Directory, DirectoryId, DirectoryLock, FileVersion};
use byok_platform::process_tree::ProcessTrees;
use byok_runtime::StillRunning;
use byok_wire::v9::common::AgentId;
use byok_wire::v9::terminal::MemoryChange;
use std::collections::{HashMap, HashSet};
use std::fs::{self, TryLockError};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, SystemTime};
pub(crate) use tenants::Tenant;
use tokio::sync::watch;
use tokio::task::spawn_blocking;
use tokio::time::sleep;

const AGENTS: &str = "agents";
const STATE: &str = "state";
const PROCESSES: &str = "processes";
/// Short, because an agent may open a socket in there, and macOS allows 104 bytes for its path.
const SCRATCH: &str = "tmp";
/// In characters of Windows, whose programs take 260 for a path and 258 for the directory that they
/// start in. The directory of a reader needs about 90 below the root.
const LONGEST_ROOT: usize = 160;

/// In a home. Each reader has a directory of its own there, below the files that it reads.
const RUNS: &str = ".byok/runs";
/// In a home too, so that it goes with the files that it is made from. It is no part of the memory.
const MEMORY_INDEX: &str = ".byok/memory-index";
/// Under `state/<agentId>`, outside the agent home so snapshots never affect `MemoryChange` or recall.
const MEMORY_BACKUPS: &str = "memory-backups";
/// The session of each of these directories, in a file of the same name. It is not in the home, so
/// that no agent changes it by accident.
const READERS: &str = "readers";
/// Everything in the root that belongs to the home of an agent, and so to one tenant.
const HOMES: [&str; 3] = [AGENTS, STATE, READERS];
/// The limits of the TypeScript SDK (`task-runner/constants.ts`, `agent-home-readers.ts:21`).
const MOST_READERS: usize = 8;
const MOST_RUNS: usize = 32;
const LONGEST_KEPT: Duration = Duration::from_secs(7 * 24 * 60 * 60);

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
    /// The device was paired with another tenant after this start had begun to use the homes, or
    /// they have a tenant and the device has no pairing. Another start helps after a new pairing.
    #[error(
        "the homes belong to another tenant than the one that the device is paired with. Start the \
         device again"
    )]
    OtherTenant,
    #[error("the Agent id is not a portable directory name")]
    InvalidAgent,
    #[error("the task id is not a portable directory name")]
    InvalidRun,
    /// Nobody here had it as a reader, or its directory is gone.
    #[error("the session of the reader is not here")]
    NoSession,
    #[error("unsupported Agent home operation: {0:?}")]
    Unsupported(Access),
    #[error(transparent)]
    Io(#[from] io::Error),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Access {
    Writer,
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

/// Everybody who holds a home shares it, and with it the device lock.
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
    /// How many writers each home has had, with the present one.
    written: HashMap<AgentId, u64>,
    /// The directories of the readers.
    readers: HashMap<AgentId, HashSet<String>>,
    /// The one that the device is paired with now.
    paired: Option<Tenant>,
    /// The one of this start. It stays, because the work of a pairing can outlast it.
    tenant: Option<Tenant>,
    /// The homes of [`Self::tenant`] are in place.
    is_settled: bool,
}

impl Registry {
    fn written(&self, agent: &AgentId) -> u64 {
        self.written.get(agent).copied().unwrap_or_default()
    }

    /// The only place that decides whose homes this start gives out.
    fn settle(&mut self, root: &Directory) -> Result<(), HomeError> {
        if self.tenant.is_none() {
            self.tenant.clone_from(&self.paired);
        }
        if self.tenant != self.paired {
            return Err(HomeError::OtherTenant);
        }
        let Some(tenant) = &self.tenant else {
            // A root without any pairing has homes of nobody.
            return if tenants::is_marked(root)? {
                Err(HomeError::OtherTenant)
            } else {
                Ok(())
            };
        };
        if !self.is_settled {
            // Somebody took a home before the first pairing.
            if !self.writers.is_empty() || self.readers.values().any(|runs| !runs.is_empty()) {
                return Err(HomeError::Busy);
            }
            tenants::settle(root, tenant)?;
            self.is_settled = true;
        }
        Ok(())
    }

    /// Releasing a home never transfers its files to a different Agent, even on case-insensitive
    /// volumes or after a rename.
    fn bind(&mut self, root: &Root, agent: &AgentId) -> Result<Directory, HomeError> {
        let home = Path::new(AGENTS).join(agent.as_str());
        let directory = root.directory.create_dir_all(&home)?;
        let owner = self.owners.entry(directory.id()?);
        if owner.or_insert_with(|| agent.clone()) != agent {
            return Err(HomeError::Collision);
        }
        Ok(directory)
    }
}

impl Root {
    fn registry(&self) -> MutexGuard<'_, Registry> {
        self.homes.lock().expect("home registry poisoned")
    }

    /// The registry for somebody who looks for a home, with the homes of the present tenant in place.
    fn homes(&self) -> Result<MutexGuard<'_, Registry>, HomeError> {
        let mut homes = self.registry();
        homes.settle(&self.directory)?;
        Ok(homes)
    }

    /// The directory of the reader that had `session` last.
    fn run_of(&self, agent: &AgentId, session: &str) -> Option<String> {
        let runs = Path::new(AGENTS).join(agent.as_str()).join(RUNS);
        let runs = self.directory.open_dir(&runs).ok()?;
        let sessions = self.path.join(READERS).join(agent.as_str());
        let mut entries = fs::read_dir(sessions).ok()?.flatten();
        let entry = entries.find(|entry| {
            let found = fs::read(entry.path());
            found.is_ok_and(|found| found == session.as_bytes())
                && runs.open_dir(Path::new(&entry.file_name())).is_ok()
        });
        entry?.file_name().into_string().ok()
    }

    /// Removes the directories of readers that nobody needs any more. What stays costs only space.
    ///
    /// An agent can put a link in the place of any directory in its home. So only the names come
    /// from a path, and the removal happens outside of the home.
    fn remove_old_runs(&self, agent: &AgentId, home: &Directory, path: &Path) {
        let names = |path| {
            let entries = fs::read_dir(path).into_iter().flatten().flatten();
            entries.map(|entry| PathBuf::from(entry.file_name()))
        };
        let Ok(runs) = home.open_dir(Path::new(RUNS)) else {
            return;
        };
        let used = |name: &Path| runs.open_dir(name)?.as_file().metadata()?.modified();
        let mut all: Vec<_> = names(path.join(RUNS))
            .filter_map(|name| Some((used(&name).ok()?, name)))
            .collect();
        all.sort();
        let surplus = all.len().saturating_sub(MOST_RUNS);
        let old = all.into_iter().enumerate().filter(|(index, (used, _))| {
            let age = SystemTime::now().duration_since(*used).unwrap_or_default();
            *index < surplus || age > LONGEST_KEPT
        });
        for (_, (_, name)) in old {
            let Ok((aside, place)) = self.scratch() else {
                return;
            };
            {
                let homes = self.registry();
                let active = homes.readers.get(agent);
                if !active.is_some_and(|active| active.contains(&*name.to_string_lossy())) {
                    let _ = runs.move_to(&name, &aside, &name);
                }
            }
            // It takes a while, so it is not under the lock.
            let _ = fs::remove_dir_all(place);
        }
        let sessions = self.path.join(READERS).join(agent.as_str());
        for name in names(sessions.clone()) {
            let run = runs.open_dir(&name);
            if run.is_err_and(|error| error.kind() == io::ErrorKind::NotFound) {
                let _ = fs::remove_file(sessions.join(name));
            }
        }
    }

    /// See [`Homes::scratch`].
    fn scratch(&self) -> io::Result<(Directory, PathBuf)> {
        loop {
            let number = self.scratches.fetch_add(1, Ordering::Relaxed);
            let name = Path::new(SCRATCH).join(number.to_string());
            let path = self.path.join(&name);
            // One of the last start can be left, when it could not be removed.
            if !path.try_exists()? {
                return Ok((self.directory.create_dir_all(&name)?, path));
            }
        }
    }
}

impl DeviceRoot {
    /// Opens or creates the product's absolute storage root and takes its lock without waiting.
    ///
    /// On Unix this device creates its directories for the user alone, also when others can read the
    /// root itself. Windows gives them the rights of the directory above, so the product has to
    /// choose a root that only the user can read, such as one in `%LOCALAPPDATA%`.
    ///
    /// `path` can have any spelling. The agents get the one that every program takes.
    ///
    /// The names `agents`, `state`, `readers`, `processes`, `tmp`, `homes-tenant` and `other-tenants`
    /// in it belong to this module.
    pub fn open(path: &Path) -> Result<Self, HomeError> {
        let directory = Directory::create(path)?;
        let lock = directory.try_lock().map_err(|error| match error {
            TryLockError::WouldBlock => HomeError::Busy,
            TryLockError::Error(error) => HomeError::Io(error),
        })?;
        // `ProcessTrees` would create it with the umask.
        directory.create_dir_all(Path::new(PROCESSES))?;
        let path = Directory::full_path(path)?;
        if cfg!(windows) && path.to_string_lossy().encode_utf16().count() > LONGEST_ROOT {
            let why = format!(
                "its path has more than {LONGEST_ROOT} characters, so programs could not open what \
                 agents write below it"
            );
            return Err(io::Error::new(io::ErrorKind::InvalidInput, why).into());
        }
        Ok(Self(Arc::new(Root {
            directory,
            _lock: lock,
            trees: Arc::new(ProcessTrees::open(&path.join(PROCESSES))?),
            path,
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

    /// Call it before the pairing with `last` goes, so that the next tenant does not get its homes.
    pub(crate) fn keep_homes(&self, last: Option<&Tenant>) -> io::Result<()> {
        // The lock keeps it apart from a start that puts homes in place.
        let _homes = self.0.registry();
        tenants::keep(&self.0.directory, last)
    }

    /// The device is paired with this tenant now, or with none.
    pub(crate) fn set_tenant(&self, tenant: Option<Tenant>) {
        self.0.registry().paired = tenant;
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
    pub(crate) fn device_root(&self) -> DeviceRoot {
        DeviceRoot(self.0.clone())
    }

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

    pub(crate) fn trees(&self) -> Arc<ProcessTrees> {
        self.0.trees.clone()
    }

    pub(crate) fn share(&self) -> Self {
        Self(self.0.clone())
    }

    /// Decides for which tenant this start works, and puts its homes in place. Everything that looks
    /// for a home does it too, so an error here is only a delay.
    pub(crate) fn settle(&self) -> Result<(), HomeError> {
        self.0.homes().map(drop)
    }

    /// Only the SDK chooses the location, always `agents/<agentId>` beneath this root. It holds the
    /// home that the agent has for the tenant of the present pairing.
    pub fn acquire(&self, agent_id: &str, access: Access) -> Result<HomeLease, HomeError> {
        if access != Access::Writer {
            return Err(HomeError::Unsupported(access));
        }
        let agent = AgentId::new(agent_id).map_err(|_| HomeError::InvalidAgent)?;
        let root = &self.0;
        let mut homes = root.homes()?;
        // Even if the home moved, a second writer must not create a replacement.
        if homes.writers.contains(&agent) {
            return Err(HomeError::Busy);
        }
        let directory = homes.bind(root, &agent)?;
        homes.writers.insert(agent.clone());
        *homes.written.entry(agent.clone()).or_default() += 1;
        Ok(HomeLease(Some(Held {
            root: root.clone(),
            agent,
            directory: Arc::new(directory),
            reader: None,
        })))
    }

    /// A home for work that only reads its files, beside the writer and other readers. It runs in a
    /// directory of its own that is named after `run` and stays afterwards. A `session` of an
    /// earlier reader goes on in the directory of that one.
    ///
    /// Nothing here keeps the reader from writing into the home, see [`HomeLease::changes`].
    pub fn read(
        &self,
        agent_id: &str,
        run: &str,
        session: Option<&str>,
    ) -> Result<HomeLease, HomeError> {
        let agent = AgentId::new(agent_id).map_err(|_| HomeError::InvalidAgent)?;
        let is_portable = |byte: u8| byte.is_ascii_alphanumeric() || b"._-".contains(&byte);
        let starts = run.starts_with(|first: char| first.is_ascii_alphanumeric());
        if !starts || run.len() > 128 || !run.bytes().all(is_portable) || run.ends_with('.') {
            return Err(HomeError::InvalidRun);
        }
        let root = &self.0;
        let mut homes = root.homes()?;
        // Under the lock, or the directory could go before it is in use.
        let earlier =
            session.map(|session| root.run_of(&agent, session).ok_or(HomeError::NoSession));
        let earlier = earlier.transpose()?;
        let run = earlier.as_deref().unwrap_or(run);
        let active = homes.readers.get(&agent);
        if active.is_some_and(|active| active.len() == MOST_READERS || active.contains(run)) {
            return Err(HomeError::Busy);
        }
        let directory = homes.bind(root, &agent)?;
        let used = directory.create_dir_all(&Path::new(RUNS).join(run))?;
        // The directory is as old as its last use.
        let _ = used.as_file().set_modified(SystemTime::now());
        let has_writer = homes.writers.contains(&agent);
        let written = homes.written(&agent) - u64::from(has_writer);
        let active = homes.readers.entry(agent.clone()).or_default();
        active.insert(run.to_owned());
        drop(homes);

        let mut lease = HomeLease(Some(Held {
            root: root.clone(),
            agent,
            directory: Arc::new(directory),
            reader: None,
        }));
        let (Some(home), Some(held)) = (lease.path(), &mut lease.0) else {
            unreachable!("the home was just acquired")
        };
        held.root
            .remove_old_runs(&held.agent, &held.directory, &home);
        held.reader = Some(Reader {
            run: run.to_owned(),
            before: Fingerprint::of(&held.directory, &home).map(Arc::new),
            written,
        });
        Ok(lease)
    }

    /// Whether a reader had the session. No writer goes on with it, because its files are elsewhere.
    pub fn is_of_reader(&self, agent_id: &str, session: &str) -> bool {
        let agent = AgentId::new(agent_id).ok();
        self.settle().is_ok() && agent.is_some_and(|agent| self.0.run_of(&agent, session).is_some())
    }

    /// A new directory for the temporary files of one execution. The next start removes it when
    /// nobody has done so.
    pub(crate) fn scratch(&self) -> io::Result<PathBuf> {
        self.0.scratch().map(|(_, path)| path)
    }
}

#[derive(Debug)]
struct Held {
    root: Arc<Root>,
    agent: AgentId,
    directory: Arc<Directory>,
    reader: Option<Reader>,
}

#[derive(Debug)]
struct Reader {
    run: String,
    before: Option<Arc<Fingerprint>>,
    /// How many writers the home had before this reader.
    written: u64,
}

/// See [`HomeLease::changes`].
#[derive(Debug)]
pub(crate) struct Changes {
    root: Arc<Root>,
    agent: AgentId,
    directory: Arc<Directory>,
    path: PathBuf,
    before: Option<Arc<Fingerprint>>,
    written: u64,
}

impl Changes {
    /// Reads the files, so this takes a while.
    pub fn now(&self) -> MemoryChange {
        let after = Fingerprint::of(&self.directory, &self.path);
        let homes = self.root.registry();
        let had_writer = homes.written(&self.agent) > self.written;
        memory::change(self.before.as_deref(), after.as_ref(), had_writer)
    }
}

/// Dropping it without releasing it reserves the home and keeps the device lock
/// until process exit. A dropped task cannot prove its worker has stopped. Then
/// [`Homes::restart_needed`] says so, and the other homes stay in use.
#[derive(Debug)]
#[must_use]
pub struct HomeLease(Option<Held>);

impl HomeLease {
    /// Where the runtimes keep what the next session of the agent needs. `None` after a release.
    pub(crate) fn state(&self) -> Option<io::Result<PathBuf>> {
        let held = self.0.as_ref()?;
        let name = Path::new(STATE).join(held.agent.as_str());
        let made = held.root.directory.create_dir_all(&name);
        Some(made.map(|_| held.root.path.join(name)))
    }

    /// Local consolidation backup store under `state/<agentId>/memory-backups`, outside
    /// `agents/<agentId>`. Returns `None` for reader leases or after release.
    pub fn memory_backups(&self) -> Option<io::Result<MemoryBackupStore>> {
        let held = self.0.as_ref().filter(|held| held.reader.is_none())?;
        let name = Path::new(STATE)
            .join(held.agent.as_str())
            .join(MEMORY_BACKUPS);
        let made = held.root.directory.create_dir_all(&name);
        Some(made.map(|_| MemoryBackupStore::new(held.root.path.join(name))))
    }

    /// The pinned directory, available only until release.
    pub fn directory(&self) -> Option<&Directory> {
        self.0.as_ref().map(|held| &*held.directory)
    }

    /// Where the home was when it was acquired, for a process that starts in it.
    pub fn path(&self) -> Option<PathBuf> {
        let held = self.0.as_ref()?;
        Some(held.root.path.join(AGENTS).join(held.agent.as_str()))
    }

    /// Where a reader works, below the home. `None` for a writer, which works in the home.
    pub fn run_path(&self) -> Option<PathBuf> {
        let reader = self.0.as_ref()?.reader.as_ref()?;
        Some(self.path()?.join(RUNS).join(&reader.run))
    }

    /// What to call so that a later reader can go on with `session`, see [`Homes::read`]. It waits
    /// for the disk. `None` for a writer.
    pub fn remember(&self, session: &str) -> Option<impl FnOnce() -> io::Result<()> + use<>> {
        let held = self.0.as_ref()?;
        let run = PathBuf::from(&held.reader.as_ref()?.run);
        let sessions = Path::new(READERS).join(held.agent.as_str());
        let (root, session) = (held.root.clone(), session.to_owned());
        Some(move || {
            let sessions = root.directory.create_dir_all(&sessions)?;
            let old = match sessions.open_file(&run) {
                Ok(old) => Some(FileVersion::of(&old)?),
                Err(error) if error.kind() == io::ErrorKind::NotFound => None,
                Err(error) => return Err(error),
            };
            let replaced = sessions.replace_file(&run, session.as_bytes(), old);
            replaced.map_err(io::Error::other)
        })
    }

    /// The memory of the agent, for a task that holds this home and works in `project`.
    pub(crate) fn memory(
        &self,
        access: MemoryAccess,
        project: Option<String>,
    ) -> Option<AgentMemory> {
        let held = self.0.as_ref()?;
        let path = self.path()?;
        // The index lies with the files that it is made from, so it needs no tenant to tell whose they
        // are.
        let index = MemoryIndex::new(path.join(MEMORY_INDEX), "", held.agent.as_str());
        let home = held.directory.clone();
        Some(AgentMemory::new(home, path, access, index, project))
    }

    /// The size of a `MEMORY.md` that this writer leaves too large for the next session.
    pub(crate) fn over_limit(&self) -> Option<impl FnOnce() -> Option<u64> + use<>> {
        let held = self.0.as_ref().filter(|held| held.reader.is_none())?;
        let home = held.directory.clone();
        Some(move || memory::over_limit(&home))
    }

    /// Tells how the memory of the agent has changed since this reader came. `None` for a writer.
    pub(crate) fn changes(&self) -> Option<Changes> {
        let path = self.path()?;
        let held = self.0.as_ref()?;
        let reader = held.reader.as_ref()?;
        Some(Changes {
            root: held.root.clone(),
            agent: held.agent.clone(),
            directory: held.directory.clone(),
            path,
            before: reader.before.clone(),
            written: reader.written,
        })
    }

    /// Like [`Self::release`], when no work has started here. Then a reader need not take this writer
    /// for the source of a change.
    pub fn release_unused(&mut self) {
        if let Some(held) = self.0.as_ref().filter(|held| held.reader.is_none()) {
            let mut homes = held.root.registry();
            if let Some(written) = homes.written.get_mut(&held.agent) {
                *written -= 1;
            }
        }
        self.release();
    }

    /// Call only after the worker is proven stopped. Repeating this cannot release a later one.
    pub fn release(&mut self) {
        let Some(held) = self.0.take() else {
            return;
        };
        let mut homes = held.root.registry();
        match held.reader {
            None => {
                homes.writers.remove(&held.agent);
            }
            Some(reader) => {
                if let Some(readers) = homes.readers.get_mut(&held.agent) {
                    readers.remove(&reader.run);
                }
            }
        }
    }
}

impl Drop for HomeLease {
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
