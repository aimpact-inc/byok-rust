//! What an execution holds on this device: the home of its agent and a temporary directory.

use crate::executions::{Declined, MemoryEvidence, Refusal, Work, Workspaces};
use crate::home::{Access, HomeError, HomeLease, Homes};
use crate::memory::{AgentMemory, MemoryAccess};
use async_trait::async_trait;
use byok_kernel::device::Offer;
use byok_kernel::{AgentId, AttemptId};
use byok_runtime::{Launch, SessionRef};
use byok_wire::v9::lifecycle::DeclineCode;
use byok_wire::v9::terminal::MemoryChange;
use std::collections::{BTreeMap, HashMap};
use std::ffi::OsString;
use std::fmt;
use std::io::ErrorKind;
use std::path::PathBuf;
use std::pin::pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use tokio::sync::Notify;
use tokio::task::spawn_blocking;

/// Decides whether this device runs an offer, and with what.
#[async_trait]
pub trait Admission: Send + Sync {
    /// What the offer needs of the home of its agent. After an error the home was never held.
    async fn home_use(&self, _content: &str) -> Result<HomeUse, Declined> {
        Ok(HomeUse::default())
    }

    /// `place` belongs to the offer. After an error, and after an execution that ended meanwhile, it
    /// goes to somebody else, so nothing that this started may still run in it when it returns.
    async fn admit(&self, offer: &Offer, content: &str, place: &Place) -> Result<Work, Declined>;
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct HomeUse {
    /// The work only reads the home, beside its writer.
    pub is_reader: bool,
    pub resume: Option<SessionRef>,
    /// What the work may do with the memory in the home. It becomes [`Work::memory`].
    pub memory: Option<MemoryAccess>,
    /// The project that the work belongs to: the name of its directory below `notes/projects/` in the
    /// memory. A search of the memory finds the files of this one beside those for all projects, and
    /// without it only the latter. Only the product knows it, so [`TaskAdmission`] leaves it empty. A
    /// product with projects puts its own [`Admission`] around that one and sets it. Never take it
    /// from what the model says.
    ///
    /// [`TaskAdmission`]: crate::admission::TaskAdmission
    pub project: Option<String>,
}

/// Where an execution runs.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Place {
    /// The directory that the agent starts in: its home, or that of the reader below the home.
    pub home: PathBuf,
    /// The home that a reader reads. Nothing here keeps it from writing there.
    pub reads: Option<PathBuf>,
    /// Empty, and removed after the execution.
    pub scratch: PathBuf,
    /// Belongs to the agent like its home, see [`Launch::state`].
    pub state: PathBuf,
}

impl Place {
    /// A launch in this place that asks for nothing else. `env` is the environment of the agent.
    pub fn launch(&self, env: BTreeMap<OsString, OsString>) -> Launch {
        Launch {
            cwd: self.home.clone(),
            scratch: self.scratch.clone(),
            state: self.state.clone(),
            env,
            executable: None,
            model: None,
            effort: None,
            instructions: None,
            subscription: false,
            provider: None,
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
}

/// Gives each execution the home of its agent, and no other writer until its worker has ended. A few
/// readers can work beside the writer.
///
/// An offer for a home in use is declined, and can come again. It waits only while the execution
/// that holds the home has its report already, because its worker is about to end.
pub struct AgentWorkspaces {
    homes: Homes,
    admission: Arc<dyn Admission>,
    held: Mutex<HashMap<AttemptId, Held>>,
    /// A home was released, or its release is not expected any more.
    changed: Notify,
}

impl fmt::Debug for AgentWorkspaces {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AgentWorkspaces")
            .field("held", &self.held)
            .finish_non_exhaustive()
    }
}

#[derive(Debug)]
struct Held {
    agent: AgentId,
    /// `None` until somebody says it. After `false` the home can still become free, but nobody waits
    /// for it any more.
    ending: Option<bool>,
    home: HomeLease,
    memory: Option<Arc<AgentMemory>>,
    place: Place,
}

impl Held {
    fn new(homes: &Homes, agent: AgentId, run: &str, needs: &HomeUse) -> Result<Self, HomeError> {
        let session = needs.resume.as_ref().map(|session| &*session.0);
        let mut home = if needs.is_reader {
            homes.read(agent.as_str(), run, session)?
        } else if session.is_some_and(|session| homes.is_of_reader(agent.as_str(), session)) {
            return Err(HomeError::NoSession);
        } else {
            homes.acquire(agent.as_str(), Access::Writer)?
        };
        let run = home.run_path();
        match (home.path(), home.state(), homes.scratch()) {
            (Some(path), Some(Ok(state)), Ok(scratch)) => {
                let (cwd, reads) = match run {
                    Some(run) => (run, Some(path)),
                    None => (path, None),
                };
                let place = Place {
                    home: cwd,
                    reads,
                    scratch,
                    state,
                };
                let memory = needs
                    .memory
                    .and_then(|access| home.memory(access, needs.project.clone()));
                Ok(Self {
                    agent,
                    ending: None,
                    memory: memory.map(Arc::new),
                    home,
                    place,
                })
            }
            (_, _, Err(error)) | (_, Some(Err(error)), _) => {
                home.release_unused();
                Err(error.into())
            }
            (None, ..) | (_, None, _) => unreachable!("the home was just acquired"),
        }
    }

    async fn release(mut self, changed: &Notify) {
        self.home.release();
        changed.notify_waiters();
        let scratch = self.place.scratch;
        // What stays costs only space, and the next start removes it.
        let _ = spawn_blocking(move || std::fs::remove_dir_all(scratch)).await;
    }
}

impl AgentWorkspaces {
    /// The homes are those of the tenant that the device is paired with now, also when it is paired
    /// again later. [`HomeError::OtherTenant`] then declines what still comes.
    pub fn new(homes: &Homes, admission: Arc<dyn Admission>) -> Self {
        // A product may look at the files itself. After an error every offer tries again.
        let _ = homes.settle();
        Self {
            homes: homes.share(),
            admission,
            held: Mutex::default(),
            changed: Notify::new(),
        }
    }

    fn held(&self) -> MutexGuard<'_, HashMap<AttemptId, Held>> {
        self.held.lock().unwrap_or_else(PoisonError::into_inner)
    }

    async fn hold(&self, offer: &Offer, needs: HomeUse) -> Result<Held, Declined> {
        let is_reader = needs.is_reader;
        let agent = &offer.agent;
        loop {
            let mut changed = pin!(self.changed.notified());
            changed.as_mut().enable();
            let ending = |held: &Held| {
                held.ending == Some(true)
                    && held.agent == *agent
                    && held.place.reads.is_some() == is_reader
            };
            let soon_free = self.held().values().any(ending);
            let (homes, agent) = (self.homes.share(), agent.clone());
            let (run, needs) = (offer.attempt.clone(), needs.clone());
            let held = move || Held::new(&homes, agent, run.as_str(), &needs);
            let error = match spawn_blocking(held).await {
                Ok(Ok(held)) => return Ok(held),
                Ok(Err(HomeError::Busy)) if soon_free => {
                    changed.await;
                    continue;
                }
                Ok(Err(error)) => error,
                Err(panic) => HomeError::Io(panic.into()),
            };
            let code = match (&error, is_reader) {
                (HomeError::Busy, true) => Some(DeclineCode::AgentHomeReaderBusy),
                (HomeError::Busy, false) => Some(DeclineCode::AgentHomeWriterBusy),
                (HomeError::NoSession, true) => Some(DeclineCode::ReaderSessionUnavailable),
                _ => None,
            };
            return Err(Declined::Unable(Refusal {
                code,
                cause: None,
                reason: error.to_string(),
                retryable: match &error {
                    HomeError::Busy | HomeError::OtherTenant => true,
                    // Only the user can say whose homes these are, see `home/tenants.rs`.
                    HomeError::Io(error) => !matches!(
                        error.kind(),
                        ErrorKind::InvalidData | ErrorKind::AlreadyExists
                    ),
                    HomeError::Collision
                    | HomeError::InvalidAgent
                    | HomeError::InvalidRun
                    | HomeError::NoSession
                    | HomeError::Unsupported(_) => false,
                },
            }));
        }
    }
}

#[async_trait]
impl Workspaces for AgentWorkspaces {
    async fn admit(&self, offer: &Offer, content: &str) -> Result<Work, Declined> {
        let needs = self.admission.home_use(content).await?;
        let mut held = self.hold(offer, needs).await?;
        // Not in the map before the end: a release that comes meanwhile must not free the home.
        match self.admission.admit(offer, content, &held.place).await {
            Ok(work) => {
                // An offer that cannot do without it was refused by the admission.
                let memory = held.memory.clone();
                let memory = memory.filter(|_| work.runtime.descriptor().mcp_servers);
                self.held().insert(offer.attempt.clone(), held);
                Ok(Work { memory, ..work })
            }
            Err(declined) => {
                held.home.release_unused();
                held.release(&self.changed).await;
                Err(declined)
            }
        }
    }

    async fn session_opened(&self, attempt: &AttemptId, session: &SessionRef) {
        let held = self
            .held()
            .get(attempt)
            .map(|held| held.home.remember(&session.0));
        if let Some(remember) = held.flatten() {
            // Without it the Host hears later that the session is not here, and begins another one.
            let _ = spawn_blocking(remember).await;
        }
    }

    fn watches_memory(&self, attempt: &AttemptId) -> bool {
        let held = self.held();
        held.get(attempt)
            .is_some_and(|held| held.place.reads.is_some())
    }

    async fn memory_evidence(&self, attempt: &AttemptId) -> MemoryEvidence {
        let (changes, over_limit) = match self.held().get(attempt) {
            Some(held) => (held.home.changes(), held.home.over_limit()),
            None => return MemoryEvidence::default(),
        };
        let is_reader = changes.is_some();
        let evidence = spawn_blocking(move || MemoryEvidence {
            change: changes.map(|changes| changes.now()),
            over_limit: over_limit.and_then(|over_limit| over_limit()),
        });
        evidence.await.unwrap_or_else(|_| MemoryEvidence {
            change: is_reader.then_some(MemoryChange::Unmeasured {}),
            over_limit: None,
        })
    }

    async fn release(&self, offer: &Offer) {
        // An offer that comes meanwhile finds this execution here, and waits for its home.
        let memory = self
            .held()
            .get(&offer.attempt)
            .map(|held| held.memory.clone());
        if let Some(memory) = memory.flatten() {
            memory.give_back().await;
        }
        let held = self.held().remove(&offer.attempt);
        if let Some(held) = held {
            held.release(&self.changed).await;
        }
    }

    fn expect_release(&self, attempt: &AttemptId, soon: bool) {
        if let Some(held) = self.held().get_mut(attempt) {
            held.ending = Some(soon && held.ending != Some(false));
        }
        self.changed.notify_waiters();
    }
}
