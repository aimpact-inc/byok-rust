use crate::redact::Redactor;
use async_trait::async_trait;
use byok_runtime::pipe::{PipeError, QUESTIONS, ToDevice};
use byok_runtime::{ToolCall, ToolGate, Verdict};
use std::collections::BTreeMap;
use std::fmt;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot};

/// The questions to the gate of the device.
#[derive(Debug)]
pub(crate) struct PipeGate {
    out: mpsc::Sender<ToDevice>,
    places: Arc<Semaphore>,
    asked: Mutex<Asked>,
}

#[derive(Debug, Default)]
struct Asked {
    count: u64,
    /// A question keeps its place until the device answers it, even when the driver has given up the
    /// call, because the device still counts it.
    waiting: BTreeMap<u64, (oneshot::Sender<Verdict>, OwnedSemaphorePermit)>,
    /// Nobody will answer any more.
    alone: bool,
}

impl PipeGate {
    pub(crate) fn new(out: mpsc::Sender<ToDevice>) -> Self {
        Self {
            out,
            places: Arc::new(Semaphore::new(QUESTIONS)),
            asked: Mutex::default(),
        }
    }

    fn asked(&self) -> MutexGuard<'_, Asked> {
        self.asked.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(crate) fn answer(&self, id: u64, verdict: Verdict) -> Result<(), PipeError> {
        let waiting = self.asked().waiting.remove(&id);
        let (waiting, _place) =
            waiting.ok_or(PipeError::Unexpected("nobody asked for this verdict"))?;
        // The driver may have given up the call.
        let _ = waiting.send(verdict);
        Ok(())
    }

    pub(crate) fn deny_all(&self) {
        let mut asked = self.asked();
        asked.alone = true;
        asked.waiting.clear();
    }

    async fn ask(&self, call: ToolCall) -> Option<Verdict> {
        let place = self.places.clone().acquire_owned().await.ok()?;
        let (answer, verdict) = oneshot::channel();
        let id = {
            let mut asked = self.asked();
            if asked.alone {
                return None;
            }
            asked.count += 1;
            let id = asked.count;
            asked.waiting.insert(id, (answer, place));
            id
        };
        self.out.send(ToDevice::Ask { id, call }).await.ok()?;
        verdict.await.ok()
    }
}

/// Asks the gate of the device. Without an answer the call is denied.
pub(crate) struct DeviceGate {
    pub(crate) questions: Arc<PipeGate>,
    pub(crate) redactor: Redactor,
}

impl fmt::Debug for DeviceGate {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DeviceGate").finish_non_exhaustive()
    }
}

#[async_trait]
impl ToolGate for DeviceGate {
    async fn authorize(&self, call: &ToolCall) -> Verdict {
        // Only the question. The driver runs the call as the model wrote it.
        let call = ToolCall {
            name: self.redactor.text(call.name.clone()),
            arguments: self.redactor.text(call.arguments.clone()),
        };
        let verdict = self.questions.ask(call).await;
        verdict.unwrap_or_else(|| Verdict::Deny {
            reason: "the device did not answer".into(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use byok_runtime::ProviderKey;
    use std::time::Duration;
    use tokio::time::timeout;

    async fn asked(asked: &mut mpsc::Receiver<ToDevice>) -> (u64, ToolCall) {
        let frame = timeout(Duration::from_secs(60), asked.recv()).await;
        let Some(ToDevice::Ask { id, call }) = frame.expect("nobody asks") else {
            panic!("another frame");
        };
        (id, call)
    }

    #[tokio::test]
    async fn the_device_never_has_more_questions_than_it_takes_and_never_sees_the_key() {
        let (out, mut frames) = mpsc::channel(QUESTIONS * 2);
        let questions = Arc::new(PipeGate::new(out));
        let gate = Arc::new(DeviceGate {
            questions: questions.clone(),
            redactor: Redactor::new(Some(&ProviderKey::new("sk-1".into())), &[]),
        });
        let calls: Vec<_> = (0..QUESTIONS + 2)
            .map(|_| {
                let gate = gate.clone();
                let call = ToolCall {
                    name: "write".into(),
                    arguments: r#"{"text":"sk-1"}"#.into(),
                };
                tokio::spawn(async move { gate.authorize(&call).await })
            })
            .collect();
        let mut ids = Vec::new();
        for _ in 0..QUESTIONS {
            let (id, call) = asked(&mut frames).await;
            assert_eq!(call.arguments, r#"{"text":"[redacted]"}"#);
            ids.push(id);
        }
        // The driver gives up a call, which the device does not know.
        calls[0].abort();
        while !calls[0].is_finished() {
            tokio::task::yield_now().await;
        }
        tokio::task::yield_now().await;
        assert!(frames.try_recv().is_err(), "one question too many");

        for id in [ids[0], ids[1]] {
            questions.answer(id, Verdict::Allow).unwrap();
            asked(&mut frames).await;
        }
        questions.deny_all();
        for call in calls.into_iter().skip(2) {
            let verdict = timeout(Duration::from_secs(60), call).await.unwrap();
            assert!(matches!(verdict.unwrap(), Verdict::Deny { .. }));
        }
    }
}
