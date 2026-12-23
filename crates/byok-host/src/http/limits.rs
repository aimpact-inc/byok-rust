//! How much one client may take of this process. Every process counts for itself.

use super::answer::{Answer, Stop, refuse};
use super::{App, Settings};
use http::request::Parts;
use http::{Response, StatusCode, header};
use std::collections::HashMap;
use std::net::{IpAddr, Ipv6Addr};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

const MINUTE_MS: u64 = 60_000;

/// The address that a request came from. The server in front of the application puts it into the
/// extensions of the request, from its connection or from a proxy that it trusts, and never from a
/// header that a client can write. Without it, that server has to limit the requests itself.
#[derive(Clone, Copy, Debug)]
pub struct Source(pub IpAddr);

impl Source {
    /// Whoever has one address of IPv6 has the whole network of 64 bits.
    fn owner(self) -> IpAddr {
        match self.0.to_canonical() {
            IpAddr::V6(address) => IpAddr::V6(Ipv6Addr::from_bits(address.to_bits() & (!0 << 64))),
            address => address,
        }
    }
}

/// What needs no credential, and so is limited by the source.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub(super) enum Attempt {
    Pairing,
    Login,
}

/// What stays open for a while.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub(super) enum Open {
    /// Of one device.
    Uploads,
    /// Of one tenant.
    Watches,
}

#[derive(Clone, Default)]
pub struct Usage {
    minute: Arc<Mutex<Minute>>,
    open: Arc<Mutex<HashMap<(Open, String), u32>>>,
}

#[derive(Default)]
struct Minute {
    start: u64,
    attempts: HashMap<(Attempt, IpAddr), u32>,
}

/// No change of what this application holds in a lock can panic halfway.
pub(super) fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// One open thing, until it is dropped.
pub(super) struct Place {
    usage: Usage,
    key: (Open, String),
}

impl Drop for Place {
    fn drop(&mut self) {
        let mut open = lock(&self.usage.open);
        if let Some(count) = open.get_mut(&self.key) {
            *count -= 1;
            if *count == 0 {
                open.remove(&self.key);
            }
        }
    }
}

impl std::fmt::Debug for Usage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Usage").finish_non_exhaustive()
    }
}

fn too_many(why: &'static str) -> Response<Answer> {
    refuse(StatusCode::TOO_MANY_REQUESTS, why)
}

impl App {
    /// Counts an attempt of the source of this request.
    pub(super) fn attempt(&self, parts: &Parts, attempt: Attempt) -> Result<(), Stop> {
        let Some(source) = parts.extensions.get::<Source>() else {
            return Ok(());
        };
        let Settings {
            pairings_per_minute,
            logins_per_minute,
            ..
        } = self.settings;
        let limit = match attempt {
            Attempt::Pairing => pairings_per_minute,
            // One login asks for a challenge and then for a token.
            Attempt::Login => logins_per_minute.saturating_mul(2),
        };
        let now = self.environment.now();
        let mut minute = lock(&self.usage.minute);
        let end = minute.start + MINUTE_MS;
        if !(minute.start..end).contains(&now) {
            // This also keeps the map small.
            *minute = Minute {
                start: now,
                attempts: HashMap::new(),
            };
        }
        let left = (minute.start + MINUTE_MS - now).div_ceil(1000);
        let count = minute
            .attempts
            .entry((attempt, source.owner()))
            .or_default();
        if *count < limit {
            *count += 1;
            return Ok(());
        }
        let mut answer = too_many("too many attempts");
        answer
            .headers_mut()
            .insert(header::RETRY_AFTER, left.into());
        Err(answer.into())
    }

    /// Takes one of the places of this device or tenant.
    pub(super) fn place(&self, kind: Open, of: &str) -> Result<Place, Stop> {
        let (limit, why) = match kind {
            Open::Uploads => (self.settings.uploads_per_device, "too many uploads"),
            Open::Watches => (self.settings.watches_per_tenant, "too many streams"),
        };
        let key = (kind, of.to_owned());
        let mut open = lock(&self.usage.open);
        let count = open.get(&key).copied().unwrap_or_default();
        if count >= limit {
            return Err(too_many(why).into());
        }
        open.insert(key.clone(), count + 1);
        drop(open);
        Ok(Place {
            usage: self.usage.clone(),
            key,
        })
    }
}
