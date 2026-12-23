//! What an execution holds on this device: the home of its agent and a temporary directory.

use crate::executions::{Declined, Refusal, Work, Workspaces};
use crate::home::{Access, HomeError, HomeWriter, Homes};
use async_trait::async_trait;
use byok_kernel::device::Offer;
use byok_kernel::{AgentId, AttemptId};
use byok_runtime::Launch;
use byok_wire::v9::lifecycle::DeclineCode;
use std::collections::{BTreeMap, HashMap};
use std::ffi::OsString;
use std::fmt;
use std::path::PathBuf;
use std::pin::pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use tokio::sync::Notify;
use tokio::task::spawn_blocking;

/// Decides whether this device runs an offer, and with what.
#[async_trait]
pub trait Admission: Send + Sync {
    /// `place` belongs to the offer. After an error, and after an execution that ended meanwhile, it
    /// goes to somebody else, so nothing that this started may still run in it when it returns.
    async fn admit(&self, offer: &Offer, content: &str, place: &Place) -> Result<Work, Declined>;
}

/// Where an execution runs.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Place {
    pub home: PathBuf,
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
            images: false,
        }
    }
}

/// Gives each execution the home of its agent, and nobody else until its worker has ended.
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
    home: HomeWriter,
    place: Place,
}

impl Held {
    fn new(homes: &Homes, agent: AgentId) -> Result<Self, HomeError> {
        let mut home = homes.acquire(agent.as_str(), Access::Writer)?;
        match (home.path(), home.state(), homes.scratch()) {
            (Some(path), Some(Ok(state)), Ok(scratch)) => {
                let place = Place {
                    home: path,
                    scratch,
                    state,
                };
                Ok(Self {
                    agent,
                    ending: None,
                    home,
                    place,
                })
            }
            (_, _, Err(error)) | (_, Some(Err(error)), _) => {
                home.release();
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
    pub fn new(homes: &Homes, admission: Arc<dyn Admission>) -> Self {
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

    async fn hold(&self, agent: &AgentId) -> Result<Held, Declined> {
        loop {
            let mut changed = pin!(self.changed.notified());
            changed.as_mut().enable();
            let ending = |held: &Held| held.ending == Some(true) && held.agent == *agent;
            let soon_free = self.held().values().any(ending);
            let (homes, agent) = (self.homes.share(), agent.clone());
            let error = match spawn_blocking(move || Held::new(&homes, agent)).await {
                Ok(Ok(held)) => return Ok(held),
                Ok(Err(HomeError::Busy)) if soon_free => {
                    changed.await;
                    continue;
                }
                Ok(Err(error)) => error,
                Err(panic) => HomeError::Io(panic.into()),
            };
            return Err(Declined::Unable(Refusal {
                code: matches!(error, HomeError::Busy).then_some(DeclineCode::AgentHomeWriterBusy),
                cause: None,
                reason: error.to_string(),
                retryable: match error {
                    HomeError::Busy | HomeError::Io(_) => true,
                    HomeError::Collision | HomeError::InvalidAgent | HomeError::Unsupported(_) => {
                        false
                    }
                },
            }));
        }
    }
}

#[async_trait]
impl Workspaces for AgentWorkspaces {
    async fn admit(&self, offer: &Offer, content: &str) -> Result<Work, Declined> {
        let held = self.hold(&offer.agent).await?;
        // Not in the map before the end: a release that comes meanwhile must not free the home.
        match self.admission.admit(offer, content, &held.place).await {
            Ok(work) => {
                self.held().insert(offer.attempt.clone(), held);
                Ok(work)
            }
            Err(declined) => {
                held.release(&self.changed).await;
                Err(declined)
            }
        }
    }

    async fn release(&self, offer: &Offer) {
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
