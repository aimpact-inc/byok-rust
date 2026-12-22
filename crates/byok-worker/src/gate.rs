use async_trait::async_trait;
use byok_runtime::pipe::{PipeError, ToDevice};
use byok_runtime::{ToolCall, ToolGate, Verdict};
use std::collections::BTreeMap;
use std::sync::{Mutex, MutexGuard, PoisonError};
use tokio::sync::{mpsc, oneshot};

/// Asks the gate of the device. Without an answer the call is denied.
#[derive(Debug)]
pub(crate) struct PipeGate {
    out: mpsc::Sender<ToDevice>,
    asked: Mutex<Asked>,
}

#[derive(Debug, Default)]
struct Asked {
    count: u64,
    waiting: BTreeMap<u64, oneshot::Sender<Verdict>>,
    /// Nobody will answer any more.
    alone: bool,
}

impl PipeGate {
    pub(crate) fn new(out: mpsc::Sender<ToDevice>) -> Self {
        Self {
            out,
            asked: Mutex::default(),
        }
    }

    fn asked(&self) -> MutexGuard<'_, Asked> {
        self.asked.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(crate) fn answer(&self, id: u64, verdict: Verdict) -> Result<(), PipeError> {
        let waiting = self.asked().waiting.remove(&id);
        let waiting = waiting.ok_or(PipeError::Unexpected("nobody asked for this verdict"))?;
        // The driver may have given up the call.
        let _ = waiting.send(verdict);
        Ok(())
    }

    pub(crate) fn deny_all(&self) {
        let mut asked = self.asked();
        asked.alone = true;
        asked.waiting.clear();
    }

    async fn ask(&self, call: &ToolCall) -> Option<Verdict> {
        let (answer, verdict) = oneshot::channel();
        let id = {
            let mut asked = self.asked();
            if asked.alone {
                return None;
            }
            asked.count += 1;
            let id = asked.count;
            asked.waiting.insert(id, answer);
            id
        };
        let call = call.clone();
        self.out.send(ToDevice::Ask { id, call }).await.ok()?;
        verdict.await.ok()
    }
}

#[async_trait]
impl ToolGate for PipeGate {
    async fn authorize(&self, call: &ToolCall) -> Verdict {
        self.ask(call).await.unwrap_or_else(|| Verdict::Deny {
            reason: "the device did not answer".into(),
        })
    }
}
