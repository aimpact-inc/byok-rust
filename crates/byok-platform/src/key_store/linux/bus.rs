//! One question to the session bus: is the default keyring locked?
//!
//! `secret-tool` cannot ask it. It would ask the service to unlock the keyring, and that opens a
//! dialog.

use super::{Result, receive};
use crate::key_store::KeyStoreError;
use std::ffi::OsStr;
use std::io::Write;
use std::os::linux::net::SocketAddrExt;
use std::os::unix::ffi::OsStrExt;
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
    /// In the order in which they are to be tried.
    sockets: Vec<SocketAddr>,
    /// The same sockets, for another program, which takes the first that answers too.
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
            .and_then(|addresses| Self::at(&addresses))
            .ok_or(NO_BUS)
    }

    pub fn at(addresses: &str) -> Option<Self> {
        let (sockets, addresses): (Vec<_>, Vec<_>) = addresses
            .split(';')
            .filter_map(|address| Some((socket(address)?, address)))
            .unzip();
        (!sockets.is_empty()).then(|| Self {
            sockets,
            address: addresses.join(";"),
        })
    }

    pub fn default_keyring_is_locked(&self, deadline: Instant) -> Result<bool> {
        let mut sockets = self.sockets.iter();
        let stream = sockets.find_map(|socket| UnixStream::connect_addr(socket).ok());
        let stream = stream.ok_or(NO_BUS)?;
        let mut bus = Connection { stream, deadline };
        bus.authenticate()?;
        bus.call([BUS, "/org/freedesktop/DBus", BUS, "Hello"], &[])?;
        // gnome-keyring may answer the first call of a connection before it has registered the
        // connection, and then knows no keyring. That call registers it, so a second one gets the
        // truth: https://gitlab.gnome.org/GNOME/gnome-keyring/-/merge_requests/112
        let mut path = bus.default_keyring()?;
        if path == "/" {
            path = bus.default_keyring()?;
            #[allow(clippy::print_stderr)]
            if path != "/" {
                eprintln!("PROBE first answer was wrong, second is {path}");
            }
        }
        if path == "/" {
            return Err(NO_KEYRING);
        }
        let target = [SERVICE, &path, "org.freedesktop.DBus.Properties", "Get"];
        let locked = bus.call(target, &["org.freedesktop.Secret.Collection", "Locked"])?;
        // A variant with the signature `b`, and a boolean of four bytes.
        match locked.as_slice() {
            [1, b'b', 0, _, value @ ..] if value.len() == 4 => Ok(value != [0; 4]),
            _ => Err(UNKNOWN_ANSWER),
        }
    }
}

fn socket(address: &str) -> Option<SocketAddr> {
    let mut options = address.strip_prefix("unix:")?.split(',');
    options.find_map(|option| match option.split_once('=')? {
        ("path", value) => SocketAddr::from_pathname(OsStr::from_bytes(&unescaped(value)?)).ok(),
        ("abstract", value) => SocketAddr::from_abstract_name(unescaped(value)?).ok(),
        _ => None,
    })
}

/// An address holds most characters as `%` and two hexadecimal digits.
fn unescaped(value: &str) -> Option<Vec<u8>> {
    let mut bytes = value.bytes();
    let mut plain = Vec::new();
    while let Some(byte) = bytes.next() {
        plain.push(if byte == b'%' {
            let mut digit = || char::from(bytes.next()?).to_digit(16);
            (digit()? * 16 + digit()?) as u8
        } else {
            byte
        });
    }
    Some(plain)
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
        self.send(format!("\0AUTH EXTERNAL {}\r\n", *user).as_bytes())?;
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

    /// The path of the default keyring, or `/`.
    fn default_keyring(&mut self) -> Result<String> {
        let service = "org.freedesktop.Secret.Service";
        let target = [SERVICE, "/org/freedesktop/secrets", service, "ReadAlias"];
        let mut path = self.call(target, &["default"])?;
        // A length, the path and a NUL.
        path.pop();
        let path = path.get(4..).ok_or(UNKNOWN_ANSWER)?;
        String::from_utf8(path.to_vec()).map_err(|_| UNKNOWN_ANSWER)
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Read;
    use std::os::unix::net::UnixListener;
    use std::thread;
    use std::time::Duration;

    /// What a bus with these answers to `ReadAlias` leads to, and how often it was asked.
    fn ask(keyrings: &[&str]) -> (Result<bool>, usize) {
        let directory = tempfile::tempdir().unwrap();
        let place = directory.path().join("bus");
        let listener = UnixListener::bind(&place).unwrap();
        let mut answers = b"OK 0\r\n".to_vec();
        let mut answer = |body: &[u8]| {
            answers.extend([ENDIAN, METHOD_RETURN, 0, 1]);
            for number in [body.len() as u32, 1, 0] {
                answers.extend(number.to_ne_bytes());
            }
            answers.extend(body);
        };
        answer(&[]);
        for keyring in keyrings {
            let mut body = Vec::new();
            string(&mut body, keyring);
            answer(&body);
        }
        if keyrings.last() != Some(&"/") {
            answer(&[1, b'b', 0, 0, 0, 0, 0, 0]);
        }
        let service = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            stream.write_all(&answers).unwrap();
            let mut calls = Vec::new();
            stream.read_to_end(&mut calls).unwrap();
            calls.windows(9).filter(|part| part == b"ReadAlias").count()
        });
        let bus = Bus::at(&format!("unix:path={}", place.display())).unwrap();
        let locked = bus.default_keyring_is_locked(Instant::now() + Duration::from_secs(10));
        (locked, service.join().unwrap())
    }

    #[test]
    fn a_missing_default_keyring_is_asked_for_twice() {
        assert_eq!(ask(&["/collection"]), (Ok(false), 1));
        assert_eq!(ask(&["/", "/collection"]), (Ok(false), 2));
        assert_eq!(ask(&["/", "/"]), (Err(NO_KEYRING), 2));
    }
}
