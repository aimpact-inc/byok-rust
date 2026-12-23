//! One question to the session bus: is the default keyring locked?
//!
//! `secret-tool` cannot ask it. It would ask the service to unlock the keyring, and that opens a
//! dialog.

use super::{Result, receive};
use crate::key_store::KeyStoreError;
use std::io::Write;
use std::os::linux::net::SocketAddrExt;
use std::os::unix::net::{SocketAddr, UnixStream};
use std::time::Instant;

pub(super) const NO_BUS: KeyStoreError = KeyStoreError::Unavailable(
    "no session bus: set DBUS_SESSION_BUS_ADDRESS or XDG_RUNTIME_DIR, or name a key file",
);
const NO_SERVICE: KeyStoreError =
    KeyStoreError::Unavailable("no program on the session bus offers the Secret Service");
const NO_KEYRING: KeyStoreError =
    KeyStoreError::Unavailable("the Secret Service has no default keyring yet");
const UNKNOWN_ANSWER: KeyStoreError =
    KeyStoreError::Unavailable("the session bus gave an answer that this version does not know");

const BUS: &str = "org.freedesktop.DBus";
const SERVICE: &str = "org.freedesktop.secrets";

const ENDIAN: u8 = if cfg!(target_endian = "big") {
    b'B'
} else {
    b'l'
};
const METHOD_CALL: u8 = 1;
const METHOD_RETURN: u8 = 2;
const ERROR: u8 = 3;
/// The answers here have some hundred bytes.
const MAX_MESSAGE: usize = 64 * 1024;

#[derive(Debug)]
pub(super) struct Bus {
    socket: SocketAddr,
    /// The same socket, for another program.
    pub address: String,
}

impl Bus {
    /// Only a socket counts. Other addresses would start a program, or a bus that nobody else uses.
    pub fn of_session() -> Result<Self> {
        let variable = |name| std::env::var(name).ok().filter(|value| !value.is_empty());
        let address = variable("DBUS_SESSION_BUS_ADDRESS").or_else(|| {
            variable("XDG_RUNTIME_DIR").map(|directory| format!("unix:path={directory}/bus"))
        });
        address
            .and_then(|addresses| addresses.split(';').find_map(Self::at))
            .ok_or(NO_BUS)
    }

    pub fn at(address: &str) -> Option<Self> {
        let socket = address
            .strip_prefix("unix:")?
            .split(',')
            .filter_map(|option| option.split_once('='))
            .find_map(|(key, value)| match key {
                "path" => SocketAddr::from_pathname(value).ok(),
                "abstract" => SocketAddr::from_abstract_name(value).ok(),
                _ => None,
            })?;
        Some(Self {
            socket,
            address: address.to_owned(),
        })
    }

    pub fn default_keyring_is_locked(&self, deadline: Instant) -> Result<bool> {
        let stream = UnixStream::connect_addr(&self.socket).map_err(|_| NO_BUS)?;
        let mut bus = Connection { stream, deadline };
        bus.authenticate()?;
        bus.call([BUS, "/org/freedesktop/DBus", BUS, "Hello"], &[])?;
        let service = "org.freedesktop.Secret.Service";
        let target = [SERVICE, "/org/freedesktop/secrets", service, "ReadAlias"];
        let path = bus.call(target, &["default"])?;
        // A length, the path and a NUL.
        let path = path.get(4..path.len().saturating_sub(1));
        let path = path.and_then(|path| std::str::from_utf8(path).ok());
        let path = path.ok_or(UNKNOWN_ANSWER)?;
        if path == "/" {
            return Err(NO_KEYRING);
        }
        let target = [SERVICE, path, "org.freedesktop.DBus.Properties", "Get"];
        let locked = bus.call(target, &["org.freedesktop.Secret.Collection", "Locked"])?;
        // A variant with the signature `b`, and a boolean of four bytes.
        match locked.as_slice() {
            [1, b'b', 0, _, value @ ..] if value.len() == 4 => Ok(value != [0; 4]),
            _ => Err(UNKNOWN_ANSWER),
        }
    }
}

struct Connection {
    stream: UnixStream,
    deadline: Instant,
}

impl Connection {
    fn send(&mut self, bytes: &[u8]) -> Result<()> {
        self.stream.write_all(bytes).map_err(|_| NO_BUS)
    }

    fn read(&mut self, buffer: &mut [u8]) -> Result<()> {
        let mut filled = 0;
        while filled < buffer.len() {
            match receive(&self.stream, &mut buffer[filled..], self.deadline)? {
                0 => return Err(NO_BUS),
                length => filled += length,
            }
        }
        Ok(())
    }

    #[allow(unsafe_code)]
    fn authenticate(&mut self) -> Result<()> {
        // SAFETY: the call takes nothing and cannot fail.
        let user = unsafe { libc::geteuid() }.to_string();
        let user = super::hex(user.as_bytes());
        self.send(format!("\0AUTH EXTERNAL {user}\r\n").as_bytes())?;
        let mut answer = Vec::new();
        while answer.last() != Some(&b'\n') && answer.len() < MAX_MESSAGE {
            let mut byte = [0];
            self.read(&mut byte)?;
            answer.push(byte[0]);
        }
        if !answer.starts_with(b"OK ") {
            return Err(NO_BUS);
        }
        self.send(b"BEGIN\r\n")
    }

    /// The body of the answer. There is one call at a time, so the next answer belongs to it.
    fn call(&mut self, target: [&str; 4], arguments: &[&str]) -> Result<Vec<u8>> {
        self.send(&method_call(target, arguments))?;
        loop {
            let mut start = [0; 16];
            self.read(&mut start)?;
            let length = |at: usize| {
                let bytes = [start[at], start[at + 1], start[at + 2], start[at + 3]];
                u32::from_ne_bytes(bytes) as usize
            };
            let (body, fields) = (length(4), length(12));
            if start[0] != ENDIAN || body > MAX_MESSAGE || fields > MAX_MESSAGE {
                return Err(UNKNOWN_ANSWER);
            }
            let fields = fields.next_multiple_of(8);
            let mut rest = vec![0; fields + body];
            self.read(&mut rest)?;
            match start[1] {
                METHOD_RETURN => return Ok(rest.split_off(fields)),
                ERROR => return Err(NO_SERVICE),
                // Such as the signal that tells this connection its name.
                _ => {}
            }
        }
    }
}

/// `target` is the name on the bus, the path, the interface and the method. Every argument is a
/// string.
fn method_call([destination, path, interface, method]: [&str; 4], arguments: &[&str]) -> Vec<u8> {
    let mut body = Vec::new();
    for argument in arguments {
        string(&mut body, argument);
    }
    let mut fields = Vec::new();
    for (code, kind, value) in [
        (1, b'o', path),
        (2, b's', interface),
        (3, b's', method),
        (6, b's', destination),
    ] {
        fields.resize(fields.len().next_multiple_of(8), 0);
        fields.extend([code, 1, kind, 0]);
        string(&mut fields, value);
    }
    if !arguments.is_empty() {
        fields.resize(fields.len().next_multiple_of(8), 0);
        fields.extend([8, 1, b'g', 0, arguments.len() as u8]);
        fields.resize(fields.len() + arguments.len(), b's');
        fields.push(0);
    }
    let mut message = vec![ENDIAN, METHOD_CALL, 0, 1];
    message.extend((body.len() as u32).to_ne_bytes());
    // The serial. No two calls are under way at once, so one number does for all.
    message.extend(1_u32.to_ne_bytes());
    message.extend((fields.len() as u32).to_ne_bytes());
    message.extend(fields);
    message.resize(message.len().next_multiple_of(8), 0);
    message.extend(body);
    message
}

fn string(into: &mut Vec<u8>, text: &str) {
    into.resize(into.len().next_multiple_of(4), 0);
    into.extend((text.len() as u32).to_ne_bytes());
    into.extend(text.as_bytes());
    into.push(0);
}
