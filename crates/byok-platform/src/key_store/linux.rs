//! Two stores, and whoever opens one says which. Neither ever stands in for the other.

mod bus;
mod key_file;
mod secret_service;

use super::KeyStoreError;
use key_file::KeyFile;
use secret_service::SecretService;
use std::io::{self, Read};
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::time::{Duration, Instant};
use zeroize::Zeroizing;

type Result<T, E = KeyStoreError> = std::result::Result<T, E>;

/// For one call, whatever it has to wait for. The bus may have to start the service first.
const LIMIT: Duration = Duration::from_secs(15);
const POLL: Duration = Duration::from_millis(5);

#[derive(Debug)]
pub(super) enum Store {
    Service(SecretService),
    File(KeyFile),
}

impl Store {
    pub fn open() -> Result<Self> {
        SecretService::open().map(Self::Service)
    }

    pub fn open_file(path: &Path) -> Result<Self> {
        KeyFile::open(path).map(Self::File)
    }

    pub fn read(&self, name: &str) -> Result<Option<Vec<u8>>> {
        let secret = match self {
            Self::Service(service) => service.read(name)?,
            Self::File(file) => file.read(name)?,
        };
        Ok(secret.map(|mut secret| std::mem::take(&mut *secret)))
    }

    pub fn write(&self, name: &str, secret: &[u8]) -> Result<()> {
        match self {
            Self::Service(service) => service.write(name, secret),
            Self::File(file) => file.write(name, secret),
        }
    }

    pub fn delete(&self, name: &str) -> Result<()> {
        match self {
            Self::Service(service) => service.delete(name),
            Self::File(file) => file.delete(name),
        }
    }
}

pub(super) fn delete_scoped_generic_passwords(_service: &str) -> Result<usize> {
    Ok(0)
}

fn system(error: io::Error) -> KeyStoreError {
    KeyStoreError::System(error.raw_os_error().unwrap_or(libc::EIO))
}

fn remaining(deadline: Instant) -> Result<Duration> {
    match deadline.saturating_duration_since(Instant::now()) {
        Duration::ZERO => Err(KeyStoreError::TimedOut),
        left => Ok(left),
    }
}

/// What has arrived, or 0 at the end.
fn receive(mut from: &UnixStream, buffer: &mut [u8], deadline: Instant) -> Result<usize> {
    loop {
        from.set_read_timeout(Some(remaining(deadline)?))
            .map_err(system)?;
        match from.read(buffer) {
            Ok(length) => return Ok(length),
            Err(error)
                if matches!(
                    error.kind(),
                    io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
                ) => {}
            Err(error) => return Err(system(error)),
        }
    }
}

/// Both stores hold text: `secret-tool` takes no other bytes, and shows where a value ends only by a
/// line break. Nothing here grows, because that would leave a copy behind.
fn hex(bytes: &[u8]) -> Zeroizing<String> {
    let mut text = Zeroizing::new(String::with_capacity(2 * bytes.len()));
    for byte in bytes {
        for digit in [byte >> 4, byte & 15] {
            text.push(char::from(b"0123456789abcdef"[usize::from(digit)]));
        }
    }
    text
}

/// `None` for anything that [`hex`] does not write for at least one byte.
fn unhex(text: &[u8]) -> Option<Zeroizing<Vec<u8>>> {
    let digit = |byte: u8| match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        _ => None,
    };
    let (pairs, rest) = text.as_chunks::<2>();
    if pairs.is_empty() || !rest.is_empty() {
        return None;
    }
    let mut bytes = Zeroizing::new(Vec::with_capacity(pairs.len()));
    for &[high, low] in pairs {
        bytes.push((digit(high)? << 4) | digit(low)?);
    }
    Some(bytes)
}
