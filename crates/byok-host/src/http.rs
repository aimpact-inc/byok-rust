//! The HTTP application of a coordinator, for devices of wire v9 and for the product.
//!
//! [`App::handle`] takes a request and returns an answer. It opens no socket, starts no task and
//! reads no clock, so the same code runs behind hyper and in a Cloudflare Worker. The server in
//! front of it terminates TLS, limits the time and the rate of requests, and writes logs.
//!
//! The tenant of a request is the one of its principal: the row of the device, or what the
//! [`Login`] of the product says. No body, path or header names a tenant. What another tenant owns
//! gets the answer of what does not exist.

mod answer;
mod auth;
mod events;
mod host;
mod messages;
mod secret;

pub use answer::Answer;
pub use host::IssuedCode;

use crate::http::answer::{Stop, read, refuse};
use ::http::{Method, Request, Response, StatusCode, header, request::Parts};
use async_trait::async_trait;
use byok_kernel::attempt::Command;
use byok_kernel::{AttemptId, Digest, InstallationId, TenantId};
use byok_store::devices::DeviceStore;
use byok_store::{Applied, AttemptStore, ExecuteError};
use byok_wire::v9::offer::Offer;
use http_body::Body;
use std::error::Error;
use std::fmt;
use std::sync::Arc;

/// An internal error. The client never sees its text.
pub type Failure = Box<dyn Error + Send + Sync>;

/// What a request of the product may act on.
#[derive(Clone, Debug)]
pub struct Owner {
    pub tenant: TenantId,
    pub product: String,
}

/// The login of the product, which this crate does not have.
#[async_trait]
pub trait Login: Send + Sync {
    /// Who sent the request, by what the product verified itself. `None` refuses it. A login that
    /// a browser sends on its own, such as a cookie, must also refuse a request of another site.
    async fn owner(&self, request: &Parts) -> Result<Option<Owner>, Failure>;
}

#[derive(Debug)]
pub struct Offered {
    pub offer: Offer,
    /// When it was made, in milliseconds since the Unix epoch.
    pub at: u64,
}

/// The contents of the work, which the state of an attempt does not hold.
#[async_trait]
pub trait Work: Send + Sync {
    /// What was offered as this attempt, equal at every call: a device refuses a message that it
    /// knows with other bytes.
    async fn offer(
        &self,
        tenant: &TenantId,
        attempt: &AttemptId,
    ) -> Result<Option<Offered>, Failure>;

    /// Keeps the payload of a `task.complete` under its digest. The commit that names the digest
    /// comes after it, and may still fail.
    async fn keep(
        &self,
        tenant: &TenantId,
        attempt: &AttemptId,
        digest: &Digest,
        payload: &str,
    ) -> Result<(), Failure>;
}

/// What the platform must provide. `wasm32-unknown-unknown` has none of it.
#[async_trait]
pub trait Environment: Send + Sync {
    /// Milliseconds since the Unix epoch.
    fn now(&self) -> u64;

    /// From the secure random source of the platform.
    fn fill_random(&self, bytes: &mut [u8]);

    /// Returns when the installation may have a new message, and after `at_most` milliseconds at
    /// the latest. A hint that gets lost delays a message and loses nothing.
    async fn wait(&self, tenant: &TenantId, installation: &InstallationId, at_most: u64);

    /// The request that caused it got a 500.
    fn failed(&self, failure: &Failure);
}

#[derive(Clone, Debug)]
pub struct Settings {
    pub access_token_seconds: u32,
    /// How long an empty poll stays open. The TypeScript client has no limit for it, but a proxy
    /// in front of the application can have one.
    pub hold_ms: u64,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            access_token_seconds: 60 * 60,
            hold_ms: 50_000,
        }
    }
}

#[derive(Clone)]
pub struct App {
    pub attempts: Arc<dyn AttemptStore>,
    pub devices: Arc<dyn DeviceStore>,
    pub work: Arc<dyn Work>,
    pub login: Arc<dyn Login>,
    pub environment: Arc<dyn Environment>,
    pub settings: Settings,
}

impl fmt::Debug for App {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("App")
            .field("settings", &self.settings)
            .finish_non_exhaustive()
    }
}

/// Every body but a batch of messages.
const SMALL_BODY: usize = 16 * 1024;

impl App {
    pub async fn handle<B: Body>(&self, request: Request<B>) -> Response<Answer> {
        let (mut parts, body) = request.into_parts();
        // The login of the product reads these parts, and may print them.
        for name in [header::AUTHORIZATION, header::COOKIE] {
            if let header::Entry::Occupied(mut entry) = parts.headers.entry(name) {
                entry.iter_mut().for_each(|value| value.set_sensitive(true));
            }
        }
        match self.route(&parts, body).await {
            Ok(answer) | Err(Stop::Refused(answer)) => answer,
            Err(Stop::Failed(failure)) => {
                self.environment.failed(&failure);
                refuse(StatusCode::INTERNAL_SERVER_ERROR, "internal error")
            }
        }
    }

    async fn route<B: Body>(&self, parts: &Parts, body: B) -> Result<Response<Answer>, Stop> {
        // The paths are fixed, so a `match` is the whole router.
        match (&parts.method, parts.uri.path()) {
            (&Method::POST, "/byok/pair") => self.pair(&read(body, SMALL_BODY).await?).await,
            (&Method::POST, "/byok/challenge") => {
                self.challenge(&read(body, SMALL_BODY).await?).await
            }
            (&Method::POST, "/byok/token") => self.token(&read(body, SMALL_BODY).await?).await,
            (&Method::GET, "/byok/events") => self.events(parts).await,
            (&Method::POST, "/byok/messages") => self.messages(parts, body).await,
            (&Method::POST, "/byok/host/pairing-codes") => self.issue_code(parts).await,
            (&Method::POST, "/byok/host/revocations") => self.revoke_device(parts, body).await,
            _ => Err(refuse(StatusCode::NOT_FOUND, "not found").into()),
        }
    }

    /// Every change of an attempt goes through here.
    async fn apply(
        &self,
        tenant: &TenantId,
        attempt: &AttemptId,
        command: Command,
    ) -> Result<Applied, ExecuteError> {
        byok_store::execute(&*self.attempts, tenant, attempt, command).await
    }
}
