//! Joins what an offer asks for with what this device can run.

use crate::executions::{Declined, Work};
use crate::runtimes::Runtimes;
use crate::tasks::Assignment;
use crate::workspaces::{Admission, Place};
use async_trait::async_trait;
use byok_kernel::device::Offer;
use std::collections::BTreeMap;
use std::ffi::OsString;
use std::fmt;

/// Takes every task that the device can do.
pub struct TaskAdmission {
    runtimes: Runtimes,
    env: BTreeMap<OsString, OsString>,
    host_approves: bool,
}

impl TaskAdmission {
    /// `env` is the environment of every agent. With `host_approves` the Host decides about each
    /// use of a tool, and a runtime that cannot wait for it takes no task.
    pub fn new(runtimes: Runtimes, env: BTreeMap<OsString, OsString>, host_approves: bool) -> Self {
        Self {
            runtimes,
            env,
            host_approves,
        }
    }
}

/// Without the environment, which holds secrets of the user.
impl fmt::Debug for TaskAdmission {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TaskAdmission")
            .field("runtimes", &self.runtimes)
            .field("host_approves", &self.host_approves)
            .finish_non_exhaustive()
    }
}

#[async_trait]
impl Admission for TaskAdmission {
    async fn admit(&self, _offer: &Offer, content: &str, place: &Place) -> Result<Work, Declined> {
        let Assignment {
            agent: _,
            instruction,
            resume,
            target,
            time_limit,
            coordinator,
        } = Assignment::read(content)?;
        let mut launch = place.launch(self.env.clone());
        launch.resume = resume;
        launch.read_only = coordinator;
        let chosen = self.runtimes.choose(&target, launch, self.host_approves);
        let chosen = chosen.await.map_err(Declined::Unable)?;
        Ok(Work {
            runtime: chosen.runtime,
            launch: chosen.launch,
            prompt: instruction,
            host_approves: self.host_approves,
            time_limit,
        })
    }
}
