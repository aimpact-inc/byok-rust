//! Short-lived statements that a product's own service can check: "this is the installation", and
//! "this is a tool of that task". They let the program of a product, and its tools, call the product
//! without a credential of their own.
//!
//! Nobody asks for one from outside: there is no socket, file or variable that leads here, so a
//! program beside the device, or the shell of an agent, cannot speak as either of them. A tool gets
//! its [`ToolAssertions`] from the device, which filled in the task, the agent and the toolset.
//!
//! An assertion that went out cannot be called back, and is valid for [`LIFETIME`]. Whoever takes it
//! has to look at the installation and the task at that moment, and take each `jti` once.

use crate::connection::time;
use crate::http::Client;
use crate::identity::{Identity, IdentityError, Installation, StoredPairing};
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use byok_kernel::AttemptId;
use byok_wire::proof::{
    AgentRef, Claims, DeviceAssertionClaims, Envelope, TaskAssertionClaims, Valid, is_audience,
};
use byok_wire::v10::common::ToolsetId;
use std::collections::BTreeSet;
use std::fmt;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, SystemTime};

/// Nobody who checks one allows for a clock that is ahead or behind.
pub const LIFETIME: Duration = Duration::from_secs(120);

#[derive(Debug, thiserror::Error)]
pub enum AssertionError {
    /// Says nothing about the audiences that there are.
    #[error("this device makes no assertion for that audience")]
    Audience,
    #[error("the task of this tool is over")]
    TaskOver,
    /// The device has paired again. The task belongs to the installation that it was before.
    #[error("the task of this tool belongs to an earlier pairing")]
    OtherPairing,
    #[error(transparent)]
    Identity(#[from] IdentityError),
}

/// An audience that no service could check, or one that is there twice, as after a slip of the pen.
#[derive(Debug, thiserror::Error)]
#[error("`{0}` is no audience, or is there twice")]
pub struct BadAudience(String);

/// Speaks for the installation. It belongs to the program of the product, never to an agent.
#[derive(Clone)]
pub struct Assertions(Arc<Inner>);

struct Inner {
    identity: Arc<Identity>,
    audiences: BTreeSet<String>,
}

impl fmt::Debug for Assertions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Assertions")
            .field("audiences", &self.0.audiences)
            .finish_non_exhaustive()
    }
}

impl Assertions {
    /// The program names every audience, and each counts only as it stands here. Without one there
    /// are no assertions.
    pub fn new(
        identity: Arc<Identity>,
        audiences: impl IntoIterator<Item = String>,
    ) -> Result<Self, BadAudience> {
        let mut all = BTreeSet::new();
        for audience in audiences {
            if !is_audience(&audience) || all.contains(&audience) {
                return Err(BadAudience(audience));
            }
            all.insert(audience);
        }
        Ok(Self(Arc::new(Inner {
            identity,
            audiences: all,
        })))
    }

    pub(crate) fn knows(&self, audience: &str) -> bool {
        self.0.audiences.contains(audience)
    }

    /// To the Host that can check them.
    pub(crate) fn client(&self) -> &Client {
        self.0.identity.client()
    }

    /// Every request needs a new one, also when it repeats another.
    pub fn device(
        &self,
        audience: &str,
    ) -> Result<Envelope<DeviceAssertionClaims>, AssertionError> {
        self.sign(audience, None, |claims| claims)
    }

    /// For the tools of one task, which belongs to the installation of this moment. `agent` is the
    /// one that the offer named.
    pub fn for_task(
        &self,
        task: &AttemptId,
        agent: AgentRef,
    ) -> Result<TaskAssertions, AssertionError> {
        let installation = self.0.identity.installation();
        Ok(TaskAssertions(Arc::new(Task {
            assertions: self.clone(),
            installation: installation.ok_or(IdentityError::Unpaired)?,
            id: task.as_str().to_owned(),
            agent,
            is_over: Mutex::new(false),
        })))
    }

    fn sign<C: Claims>(
        &self,
        audience: &str,
        only_as: Option<&Installation>,
        claims: impl FnOnce(DeviceAssertionClaims) -> C,
    ) -> Result<Envelope<C>, AssertionError> {
        if !self.knows(audience) {
            return Err(AssertionError::Audience);
        }
        let mut id = [0; 16];
        getrandom::fill(&mut id).map_err(|_| IdentityError::Random)?;
        let now = SystemTime::now();
        self.0.identity.sign(|pairing: &StoredPairing| {
            if only_as.is_some_and(|only| *only != pairing.installation) {
                return Err(AssertionError::OtherPairing);
            }
            let claims = Valid::new(claims(DeviceAssertionClaims {
                version: 1,
                issuer: pairing.origin.clone(),
                product_id: pairing.product_id.clone(),
                device_id: pairing.installation.device_id.as_str().to_owned(),
                audience: audience.to_owned(),
                jti: URL_SAFE_NO_PAD.encode(id),
                issued_at: time(now),
                expires_at: time(now + LIFETIME),
            }));
            Ok(claims.map_err(IdentityError::from)?)
        })
    }
}

/// The right of one task to assertions. Dropping it ends that right for every tool of the task, so
/// whoever holds it drops it as soon as the task is cancelled or has its result. Nothing is signed
/// any more when the drop returns.
#[derive(Debug)]
pub struct TaskAssertions(Arc<Task>);

#[derive(Debug)]
struct Task {
    assertions: Assertions,
    installation: Installation,
    id: String,
    agent: AgentRef,
    /// Whoever signs holds it until the signature is there.
    is_over: Mutex<bool>,
}

impl Task {
    fn is_over(&self) -> MutexGuard<'_, bool> {
        self.is_over.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl Drop for TaskAssertions {
    fn drop(&mut self) {
        *self.0.is_over() = true;
    }
}

impl TaskAssertions {
    pub fn toolset(&self, id: ToolsetId) -> ToolAssertions {
        ToolAssertions {
            task: self.0.clone(),
            toolset: id,
        }
    }
}

/// Speaks for one toolset of one task, for as long as its [`TaskAssertions`] lives.
#[derive(Clone, Debug)]
pub struct ToolAssertions {
    task: Arc<Task>,
    toolset: ToolsetId,
}

impl ToolAssertions {
    pub fn toolset(&self) -> &ToolsetId {
        &self.toolset
    }

    /// Every request needs a new one, also when it repeats another.
    pub fn issue(&self, audience: &str) -> Result<Envelope<TaskAssertionClaims>, AssertionError> {
        let task = &self.task;
        let is_over = task.is_over();
        if *is_over {
            return Err(AssertionError::TaskOver);
        }
        let only_as = Some(&task.installation);
        task.assertions
            .sign(audience, only_as, |device| TaskAssertionClaims {
                version: device.version,
                issuer: device.issuer,
                product_id: device.product_id,
                device_id: device.device_id,
                audience: device.audience,
                jti: device.jti,
                issued_at: device.issued_at,
                expires_at: device.expires_at,
                task_id: task.id.clone(),
                agent_ref: task.agent.clone(),
                toolset_id: self.toolset.as_str().to_owned(),
            })
    }
}
