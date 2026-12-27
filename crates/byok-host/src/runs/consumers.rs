//! The transport can open before the application that reads its wakes and messages.
//! Waiting is cancellable, and closing releases every waiter without accepting work.
use super::{AgentMessageConsumer, AgentMessageDecision, AgentMessageInput};
use async_trait::async_trait;
use byok_store::StoreError;
use byok_store::runs::Due;
use std::collections::BTreeMap;
use std::future::poll_fn;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Poll, Waker};

#[async_trait]
pub trait ServerConsumers: AgentMessageConsumer {
    async fn wake(&self, due: &Due) -> Result<(), StoreError>;
}

#[derive(Default)]
struct Binding {
    consumer: Option<Arc<dyn ServerConsumers>>,
    closed: bool,
    next: u64,
    waiting: BTreeMap<u64, Waker>,
}

/// Construct one per Host startup. Share it with [`super::Runs::with_agent_messages`]
/// and the product timer, bind once, and close before awaiting shutdown.
#[derive(Default)]
pub struct LateServerConsumers(Mutex<Binding>);

impl std::fmt::Debug for LateServerConsumers {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LateServerConsumers")
            .finish_non_exhaustive()
    }
}

struct Waiting<'a>(&'a LateServerConsumers, u64);

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        self.0.state().waiting.remove(&self.1);
    }
}

impl LateServerConsumers {
    fn state(&self) -> MutexGuard<'_, Binding> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub fn bind(&self, consumer: Arc<dyn ServerConsumers>) -> Result<(), StoreError> {
        let waiting = {
            let mut state = self.state();
            if state.closed || state.consumer.is_some() {
                return Err(StoreError::Backend(
                    "consumers already bound or closed".into(),
                ));
            }
            state.consumer = Some(consumer);
            std::mem::take(&mut state.waiting)
        };
        for waker in waiting.into_values() {
            waker.wake();
        }
        Ok(())
    }

    /// Already running consumers own their work. New and unbound calls fail for retry.
    pub fn close(&self) {
        let (old, waiting) = {
            let mut state = self.state();
            state.closed = true;
            (state.consumer.take(), std::mem::take(&mut state.waiting))
        };
        drop(old);
        for waker in waiting.into_values() {
            waker.wake();
        }
    }

    async fn ready(&self) -> Result<Arc<dyn ServerConsumers>, StoreError> {
        let mut waiter = None;
        poll_fn(|cx| {
            let mut state = self.state();
            if state.closed {
                return Poll::Ready(Err(StoreError::Backend(
                    "Host closed before delivery".into(),
                )));
            }
            if let Some(consumer) = &state.consumer {
                return Poll::Ready(Ok(consumer.clone()));
            }
            let id = waiter.get_or_insert_with(|| {
                state.next += 1;
                Waiting(self, state.next)
            });
            state.waiting.insert(id.1, cx.waker().clone());
            Poll::Pending
        })
        .await
    }
}

#[async_trait]
impl AgentMessageConsumer for LateServerConsumers {
    async fn consume(
        &self,
        input: AgentMessageInput<'_>,
    ) -> Result<AgentMessageDecision, StoreError> {
        self.ready().await?.consume(input).await
    }
}

#[async_trait]
impl ServerConsumers for LateServerConsumers {
    async fn wake(&self, due: &Due) -> Result<(), StoreError> {
        self.ready().await?.wake(due).await
    }
}
