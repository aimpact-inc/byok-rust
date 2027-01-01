//! The HTTP application of a coordinator, for devices of wire v10 and for the product.
//!
//! [`App::handle`] takes a request and returns an answer. It opens no socket, starts no task and
//! reads no clock, so the same code runs behind hyper and in a Cloudflare Worker. The server in
//! front of it terminates TLS, limits the time and the rate of requests, and writes logs. It gives
//! each request its [`Source`], or limits `/byok/pair` itself: a wrong guess counts against the
//! pairing code that it hits, so without a limit anybody can use up the codes of others.
//!
//! The server also owns the timer. When it starts and then every few seconds, it calls
//! [`App::finish_revocations`] and [`Runs::advance`].
//!
//! The tenant of a request is the one of its principal: the row of the device, or what the
//! [`Login`] of the product says. The address of a blob names its device, under a signature of this
//! application. No body, path or header names a tenant. What another tenant owns
//! gets the answer of what does not exist.

mod answer;
mod auth;
mod blobs;
mod events;
mod homes;
mod host;
mod limits;
mod live;
mod members;
mod messages;
mod preparations;
pub(crate) mod secret;
mod tool_calls;

pub use answer::Answer;
pub use blobs::AddressKey;
pub use host::IssuedCode;
pub use limits::{Source, Usage};
pub use live::{Live, Seen, Step, Watch};
pub use tool_calls::{Accounts, ToolCalls};

use crate::http::answer::{Stop, read, refuse};
use crate::http::limits::Attempt;
use crate::runs::Runs;
use ::http::{Method, Request, Response, StatusCode, header, request::Parts};
use async_trait::async_trait;
use byok_kernel::{AttemptId, Digest, TenantId};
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

/// The contents of the results, of which an attempt holds only the digest.
#[async_trait]
pub trait Results: Send + Sync {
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

    /// Returns after `at_most` milliseconds at the latest. Every return makes a waiting poll read
    /// again, so a shorter sleep finds earlier what [`RunStore::listen`](byok_store::runs::RunStore::listen) cannot hear: the commit of
    /// another process.
    async fn sleep(&self, at_most: u64);

    /// The request that caused it got a 500, or the answer broke off. It also hears
    /// of a report that counts although it names a blob that is not here, and of a toolset that an
    /// offer names and the [`Registry`](crate::extensions::Registry) cannot give.
    fn failed(&self, failure: &Failure);
}

#[derive(Clone, Debug)]
pub struct Settings {
    pub access_token_seconds: u32,
    /// How long an empty poll stays open. The TypeScript client has no limit for it, but a proxy
    /// in front of the application can have one.
    pub hold_ms: u64,
    /// Of one [`Source`], with right and wrong codes.
    pub pairings_per_minute: u32,
    /// Of one [`Source`]. Devices behind one address share them, and each needs one per access
    /// token.
    pub logins_per_minute: u32,
    /// At once. The TypeScript device does not repeat an upload that is refused.
    pub uploads_per_device: u32,
    /// At once, over HTTP.
    pub watches_per_tenant: u32,
    /// Process-wide byte cap for in-memory progress snapshots replayed to reconnecting watches.
    pub live_snapshot_bytes: usize,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            access_token_seconds: 60 * 60,
            hold_ms: 50_000,
            pairings_per_minute: 10,
            logins_per_minute: 60,
            uploads_per_device: 32,
            watches_per_tenant: 100,
            live_snapshot_bytes: Live::DEFAULT_SNAPSHOT_BYTES,
        }
    }
}

#[derive(Clone)]
pub struct App {
    /// With them come the database, which also has the devices, and the blobs.
    pub runs: Runs,
    pub results: Arc<dyn Results>,
    pub address_key: AddressKey,
    pub live: Live,
    pub usage: Usage,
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

/// Every body but a list, such as a batch of messages.
const SMALL_BODY: usize = 16 * 1024;

impl App {
    pub async fn handle<B: Body>(&self, request: Request<B>) -> Response<Answer> {
        self.live
            .set_snapshot_bytes(self.settings.live_snapshot_bytes);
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
        // Only a few paths have a part that changes. `blob` answers every other one.
        match (&parts.method, parts.uri.path()) {
            (&Method::POST, "/byok/pair") => {
                self.attempt(parts, Attempt::Pairing)?;
                self.pair(&read(body, SMALL_BODY).await?).await
            }
            (&Method::POST, "/byok/challenge") => {
                self.attempt(parts, Attempt::Login)?;
                self.challenge(&read(body, SMALL_BODY).await?).await
            }
            (&Method::POST, "/byok/token") => {
                self.attempt(parts, Attempt::Login)?;
                self.token(&read(body, SMALL_BODY).await?).await
            }
            (&Method::GET, "/byok/events") => self.events(parts).await,
            (&Method::POST, "/byok/messages") => self.messages(parts, body).await,
            (&Method::POST, "/byok/host/pairing-codes") => self.issue_code(parts).await,
            (&Method::POST, "/byok/host/revocations") => self.revoke_device(parts, body).await,
            (&Method::GET, "/byok/host/live") => self.live(parts).await,
            (&Method::POST, "/byok/blobs") => self.create_blob(parts, body).await,
            (&Method::PUT, path) if path.starts_with(homes::PATH) => {
                self.home_taken(parts, body).await
            }
            (&Method::PUT, path) if path.starts_with(preparations::PATH) => {
                self.preparation_taken(parts, body).await
            }
            (&Method::GET, path) if path.starts_with(preparations::PATH) => {
                self.preparation_status(parts).await
            }
            (_, path) if members::serves(path) => self.members(parts, body).await,
            _ => self.blob(parts, body).await,
        }
    }
}
