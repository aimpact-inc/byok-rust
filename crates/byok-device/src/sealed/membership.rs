//! Whether this device is a member now. That can change while it runs.

use super::custody::{Custody, MemberError};
use super::http::HttpMembers;
use super::keyring::Keyring;
use crate::connection::HttpTransport;
use std::fmt;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use tokio::sync::watch;

/// What the tasks of this device ask for the keys of a sealed content.
#[derive(Clone, Default)]
pub struct Membership(Arc<Shared>);

#[derive(Default)]
struct Shared {
    state: Mutex<State>,
    trouble: watch::Sender<String>,
}

impl From<State> for Membership {
    fn from(state: State) -> Self {
        Self(Arc::new(Shared {
            state: Mutex::new(state),
            trouble: watch::Sender::default(),
        }))
    }
}

#[derive(Clone, Default)]
pub(crate) enum State {
    /// This device opens nothing.
    #[default]
    Absent,
    /// Nobody can say yet. A sealed content waits.
    Joining,
    Present(Arc<Keyring>),
}

impl fmt::Debug for Membership {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match *self.state() {
            State::Absent => "Membership(absent)",
            State::Joining => "Membership(joining)",
            State::Present(_) => "Membership(present)",
        })
    }
}

impl From<Arc<Keyring>> for Membership {
    fn from(keys: Arc<Keyring>) -> Self {
        State::Present(keys).into()
    }
}

impl Membership {
    /// For a device that calls [`Self::run`]. Offers can come before that has an answer.
    pub fn joining() -> Self {
        State::Joining.into()
    }

    /// Why this device still cannot say whether it is a member. Each one is a change.
    pub fn trouble(&self) -> watch::Receiver<String> {
        self.0.trouble.subscribe()
    }

    /// Makes this device a member again, or for the first time after [`Custody::begin`], and announces
    /// what it can do from then on. It runs beside the connection, waits for the Host as long as that
    /// takes, and returns why this device is no member, or not any more.
    pub async fn run(&self, custody: Custody, transport: Arc<HttpTransport>) -> MemberError {
        *self.state() = State::Joining;
        let host = HttpMembers(transport.session());
        let member = match custody.join(&host, &self.0.trouble).await {
            Ok(member) => member,
            Err(why) => {
                *self.state() = State::Absent;
                return why;
            }
        };
        let keys = Arc::new(Keyring::new(custody, Box::new(host), member));
        *self.state() = State::Present(keys.clone());
        transport.announce_sealed(true);
        // The keyring stays: it refuses everything from now on, and says why.
        let why = keys.lost().await;
        transport.announce_sealed(false);
        why
    }

    pub(crate) fn now(&self) -> State {
        self.state().clone()
    }

    pub(crate) fn keyring(&self) -> Option<Arc<Keyring>> {
        match self.now() {
            State::Present(keys) => Some(keys),
            State::Absent | State::Joining => None,
        }
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.0.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}
