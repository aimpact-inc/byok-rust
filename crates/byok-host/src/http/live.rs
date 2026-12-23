//! What an agent does right now, for a product that looks at it.
//!
//! `task.progress` is not stored. A message goes to the [`Watch`]es of its run in the process that
//! the device sent it to, and is gone when there are none. A process that hears nothing from the
//! device still shows every state of the run, at most [`LOOK_MS`] late, but no progress. A
//! deployment with several processes sends the devices and the product of one tenant to the same
//! one if it wants progress.

use super::answer::{Answer, Chunks, Stop, events, internal, refuse};
use super::{App, Environment, Failure, Login};
use async_trait::async_trait;
use byok_kernel::run::Run;
use byok_kernel::{AttemptId, RunId, TenantId};
use byok_store::StoreError;
use byok_store::runs::{News, RunStore};
use byok_wire::v9::Payload;
use byok_wire::v9::lifecycle::Progress;
use bytes::Bytes;
use http::request::Parts;
use http::{Response, StatusCode};
use percent_encoding::percent_decode_str;
use serde_json::json;
use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::future::poll_fn;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Poll, Waker};

/// What one slow reader may keep in memory, as bytes of the wire.
const WAITING_BYTES: usize = 1024 * 1024;
/// How long a change of the run by another process can stay unseen.
const LOOK_MS: u64 = 5_000;
/// How long a stream goes on after the product ended its login.
const LOGIN_MS: u64 = 30_000;
/// After so long without a message, and at most [`LOOK_MS`] more, a stream sends a comment. A proxy
/// can cut a connection that it thinks is dead.
const BEAT_MS: u64 = 15_000;

/// The runs that somebody looks at in this process.
#[derive(Clone, Default)]
pub struct Live(Arc<Mutex<Watched>>);

type Watched = HashMap<(TenantId, RunId), Vec<Arc<Mutex<Waiting>>>>;

/// What one reader has not taken yet.
#[derive(Default)]
struct Waiting {
    messages: VecDeque<(usize, Arc<Step>)>,
    bytes: usize,
    missed: u64,
    /// The device numbers its messages from 1 in every attempt, and repeats one after a lost
    /// answer.
    last: Option<(AttemptId, i64)>,
    /// The run may have another state.
    changed: bool,
    waker: Option<Waker>,
}

/// One `task.progress`.
#[derive(Clone, Debug, PartialEq)]
pub struct Step {
    pub attempt: AttemptId,
    /// This application cannot open a sealed one.
    pub progress: Progress,
}

impl Step {
    fn number(&self) -> i64 {
        match &self.progress {
            Progress::Plain(plain) => plain.seq.get(),
            Progress::Sealed(sealed) => sealed.seq.get(),
        }
    }
}

/// No change of these can panic halfway.
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl fmt::Debug for Live {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Live").finish_non_exhaustive()
    }
}

impl Live {
    fn tell(&self, tenant: &TenantId, run: &RunId, mut news: impl FnMut(&mut Waiting)) {
        let watched = lock(&self.0);
        for waiting in watched
            .get(&(tenant.clone(), run.clone()))
            .into_iter()
            .flatten()
        {
            let mut waiting = lock(waiting);
            news(&mut waiting);
            if let Some(waker) = waiting.waker.take() {
                waker.wake();
            }
        }
    }

    pub(super) fn changed(&self, tenant: &TenantId, run: &RunId) {
        self.tell(tenant, run, |waiting| waiting.changed = true);
    }

    /// `size` is the length of the message on the wire.
    pub(super) fn step(&self, tenant: &TenantId, run: &RunId, step: Step, size: usize) {
        let step = Arc::new(step);
        self.tell(tenant, run, |waiting| waiting.push(size, &step));
    }
}

impl Waiting {
    fn push(&mut self, size: usize, step: &Arc<Step>) {
        let number = step.number();
        if let Some((attempt, last)) = &self.last
            && *attempt == step.attempt
            && number <= *last
        {
            return;
        }
        self.last = Some((step.attempt.clone(), number));
        self.messages.push_back((size, step.clone()));
        self.bytes += size;
        while self.bytes > WAITING_BYTES
            && let Some((size, _)) = self.messages.pop_front()
        {
            self.bytes -= size;
            self.missed += 1;
        }
    }

    fn pop(&mut self) -> Option<Seen> {
        if self.missed > 0 {
            return Some(Seen::Missed(std::mem::take(&mut self.missed)));
        }
        let (size, step) = self.messages.pop_front()?;
        self.bytes -= size;
        Some(Seen::Step(step))
    }
}

/// What a [`Watch`] shows.
#[derive(Clone, Debug, PartialEq)]
pub enum Seen {
    /// The stored state: first of all, and after each change. One that lasted only a moment can be
    /// left out. The end of the run comes after all of its progress, and nothing follows it.
    Run(Box<Run>),
    Step(Arc<Step>),
    /// So many older messages were dropped here, because the reader is slower than the device.
    Missed(u64),
}

/// The state of one run and what its agent does, until the run ends. After an interruption, a new
/// one starts with the stored state and goes on from there.
pub struct Watch {
    store: Arc<dyn RunStore>,
    environment: Arc<dyn Environment>,
    live: Live,
    key: (TenantId, RunId),
    waiting: Arc<Mutex<Waiting>>,
    /// The last state that was read.
    run: Run,
    shown: Shown,
    /// The first of them to end tells that the last read is out of date.
    stale: Option<[News; 2]>,
}

enum Turn {
    Seen(Seen),
    Quiet,
    End,
}

#[derive(Clone, Copy, PartialEq)]
enum Shown {
    /// The first state is still to come, and goes before every message.
    Nothing,
    /// The messages that came before the last read go before its state.
    Before,
    Last,
}

impl fmt::Debug for Watch {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("Watch").field(&self.key).finish()
    }
}

impl Drop for Watch {
    fn drop(&mut self) {
        let mut watched = lock(&self.live.0);
        if let Some(watches) = watched.get_mut(&self.key) {
            watches.retain(|waiting| !Arc::ptr_eq(waiting, &self.waiting));
            if watches.is_empty() {
                watched.remove(&self.key);
            }
        }
    }
}

impl Watch {
    /// Nothing after the end of the run. The caller may drop a call that waits, and call again.
    pub async fn next(&mut self) -> Result<Option<Seen>, StoreError> {
        loop {
            match self.turn().await? {
                Turn::Seen(seen) => return Ok(Some(seen)),
                Turn::Quiet => {}
                Turn::End => return Ok(None),
            }
        }
    }

    /// One look or one wait of at most [`LOOK_MS`].
    async fn turn(&mut self) -> Result<Turn, StoreError> {
        if self.shown == Shown::Last && self.run.conclusion().is_some() {
            return Ok(Turn::End);
        }
        if self.shown != Shown::Nothing
            && let Some(seen) = lock(&self.waiting).pop()
        {
            return Ok(Turn::Seen(seen));
        }
        if self.shown != Shown::Last {
            self.shown = Shown::Last;
            return Ok(Turn::Seen(Seen::Run(Box::new(self.run.clone()))));
        }
        if self.stale.is_some() {
            self.wait().await;
        } else {
            self.look().await?;
        }
        Ok(Turn::Quiet)
    }

    async fn look(&mut self) -> Result<(), StoreError> {
        let (tenant, run) = &self.key;
        // The order matters: news after the read must end the wait.
        lock(&self.waiting).changed = false;
        let installation = &self.run.submission().installation;
        let news = self.store.listen(tenant, installation).await?;
        let read = self.store.load_run(tenant, run).await?;
        if let Some(run) = read.filter(|run| *run != self.run) {
            self.run = run;
            self.shown = Shown::Before;
        }
        let environment = self.environment.clone();
        let sleep = Box::pin(async move { environment.sleep(LOOK_MS).await });
        self.stale = Some([news, sleep]);
        Ok(())
    }

    /// Ends with a message, or when the state must be read again.
    async fn wait(&mut self) {
        let (waiting, stale) = (&self.waiting, &mut self.stale);
        poll_fn(|context| {
            let mut waiting = lock(waiting);
            waiting.waker = Some(context.waker().clone());
            let arrived = waiting.missed > 0 || !waiting.messages.is_empty();
            let changed = waiting.changed;
            drop(waiting);
            let old = changed
                || stale.as_mut().is_none_or(|[news, sleep]| {
                    news.as_mut().poll(context).is_ready()
                        || sleep.as_mut().poll(context).is_ready()
                });
            if old {
                *stale = None;
            }
            if old || arrived {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        })
        .await;
    }
}

impl App {
    /// Looks at a run of this tenant, if there is one.
    pub async fn watch(&self, tenant: &TenantId, run: &RunId) -> Result<Option<Watch>, StoreError> {
        let Some(run) = self.runs.store.load_run(tenant, run).await? else {
            return Ok(None);
        };
        let key = (tenant.clone(), run.id().clone());
        let waiting = Arc::<Mutex<Waiting>>::default();
        let mut watched = lock(&self.live.0);
        watched
            .entry(key.clone())
            .or_default()
            .push(waiting.clone());
        drop(watched);
        Ok(Some(Watch {
            store: self.runs.store.clone(),
            environment: self.environment.clone(),
            live: self.live.clone(),
            key,
            waiting,
            run,
            shown: Shown::Nothing,
            stale: None,
        }))
    }

    /// `GET /byok/host/live?run=<id>`: a [`Watch`] as server-sent events. A browser connects again
    /// on its own, so the page closes its `EventSource` when `phase` is `ended`.
    pub(super) async fn live(&self, parts: &Parts) -> Result<Response<Answer>, Stop> {
        let owner = self.owner(parts).await?;
        let missing = || refuse(StatusCode::NOT_FOUND, "not found");
        let query = parts.uri.query().unwrap_or_default();
        let run = query.split('&').find_map(|pair| pair.strip_prefix("run="));
        let run = run.and_then(|run| percent_decode_str(run).decode_utf8().ok());
        let run = run.and_then(|run| RunId::new(run).ok());
        let run = run.ok_or_else(missing)?;
        let watch = self.watch(&owner.tenant, &run).await.map_err(internal)?;
        let stream = Stream {
            watch: watch.ok_or_else(missing)?,
            request: parts.clone(),
            login: self.login.clone(),
            checked: self.environment.now(),
            sent: self.environment.now(),
        };
        Ok(events(stream, self.environment.clone()))
    }
}

struct Stream {
    watch: Watch,
    request: Parts,
    login: Arc<dyn Login>,
    /// When the login was still good.
    checked: u64,
    /// When the last bytes went out.
    sent: u64,
}

#[async_trait]
impl Chunks for Stream {
    async fn next(&mut self) -> Result<Option<Bytes>, Failure> {
        let seen = loop {
            let turn = self.watch.turn().await?;
            let now = self.watch.environment.now();
            if now >= self.checked + LOGIN_MS {
                let owner = self.login.owner(&self.request).await?;
                if owner.is_none_or(|owner| owner.tenant != self.watch.key.0) {
                    return Ok(None);
                }
                self.checked = now;
            }
            match turn {
                Turn::Seen(seen) => {
                    self.sent = now;
                    break seen;
                }
                Turn::Quiet if now >= self.sent + BEAT_MS => {
                    self.sent = now;
                    return Ok(Some(Bytes::from_static(b":\n\n")));
                }
                Turn::Quiet => {}
                Turn::End => return Ok(None),
            }
        };
        let (kind, data) = match seen {
            Seen::Run(run) => {
                let mut state = serde_json::to_value(run.phase())?;
                state["attempt"] = json!(run.attempts().last());
                ("run", state.to_string())
            }
            Seen::Step(step) => {
                let progress = Payload::from(step.progress.clone()).encode();
                let attempt = json!(step.attempt);
                let data = format!(r#"{{"attempt":{attempt},"progress":{progress}}}"#);
                ("progress", data)
            }
            Seen::Missed(messages) => ("missed", json!({ "messages": messages }).to_string()),
        };
        Ok(Some(format!("event: {kind}\ndata: {data}\n\n").into()))
    }
}
