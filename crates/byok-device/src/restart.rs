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
    /// The execution stays as it is, and so does its home: a part of it panicked, or its start
    /// failed and may have left something behind.
    ExecutionStuck { attempt: AttemptId, reason: String },
}

#[derive(Clone, Debug, Default)]
pub(crate) struct Restart(watch::Sender<Vec<RestartNeeded>>);

impl Restart {
    pub(crate) fn need(&self, cause: RestartNeeded) {
        self.0.send_modify(|causes| causes.push(cause));
    }

    pub(crate) fn needed(&self) -> watch::Receiver<Vec<RestartNeeded>> {
        self.0.subscribe()
    }
}
