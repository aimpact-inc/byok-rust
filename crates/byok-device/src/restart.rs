//! What only a new start of the device clears up.

use byok_kernel::AttemptId;
use byok_runtime::StillRunning;
use byok_wire::v9::common::AgentId;
use tokio::sync::watch;

/// Something that this process cannot prove any more. It keeps what it holds until the process has
/// ended and the device has started again. Nothing else is held up.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RestartNeeded {
    /// A writer was dropped before its worker was proven ended. The home stays reserved.
    HomeLost { agent: AgentId },
    /// Nobody holds this worker any more, and it is not proven ended.
    WorkerLost(StillRunning),
    /// The execution may stay as it is, and its home with it.
    ExecutionStuck { attempt: AttemptId, why: Stuck },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Stuck {
    /// A part of it. The message of the panic can hold content of the user, so it is not here.
    Panicked,
    /// The start failed and may have left something behind.
    StartNotProven(StillRunning),
}

#[derive(Clone, Debug, Default)]
pub(crate) struct Restart(watch::Sender<Vec<RestartNeeded>>);

impl Restart {
    pub(crate) fn need(&self, cause: RestartNeeded) {
        self.0.send_modify(|causes| causes.push(cause));
    }

    pub(crate) fn is_stuck(&self, execution: &AttemptId) -> bool {
        let is_it = |cause: &RestartNeeded| matches!(cause, RestartNeeded::ExecutionStuck { attempt, .. } if attempt == execution);
        self.0.borrow().iter().any(is_it)
    }

    pub(crate) fn needed(&self) -> watch::Receiver<Vec<RestartNeeded>> {
        self.0.subscribe()
    }
}
