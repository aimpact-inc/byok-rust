//! The Secret Service of the desktop, through the program `secret-tool`.
//!
//! A call that `secret-tool` makes can open a dialog, and then waits for a person, as soon as it
//! meets a locked keyring. So this asks for the lock first, and reads with `search`, which never
//! unlocks. If the keyring is locked just then, the time limit ends the wait.

use super::bus::Bus;
use super::{LIMIT, POLL, Result, hex, receive, remaining, system, unhex};
use crate::key_store::KeyStoreError;
use std::io::{self, Write};
use std::net::Shutdown;
use std::os::fd::OwnedFd;
use std::os::unix::net::UnixStream;
use std::os::unix::process::CommandExt;
use std::path::PathBuf;
use std::process::{Child, Command, ExitStatus, Stdio};
use std::thread;
use std::time::{Duration, Instant};

/// Every distribution that packs it puts it here. A search path could name another program, and this
/// one gets the secrets.
const PROGRAM: &str = "/usr/bin/secret-tool";
const NOT_INSTALLED: KeyStoreError = KeyStoreError::Unavailable(
    "/usr/bin/secret-tool is missing: install libsecret-tools, or name a key file",
);
/// Its message could quote anything, so nobody gets to see it.
const FAILED: KeyStoreError = KeyStoreError::Unavailable("secret-tool reported an error");
/// A killed process ends at once unless the kernel holds it.
const END_WITHIN: Duration = Duration::from_secs(2);

#[derive(Debug)]
pub struct SecretService {
    program: PathBuf,
    bus: Bus,
    limit: Duration,
}

impl SecretService {
    /// A locked keyring is no error yet: somebody may unlock it before the first use.
    pub fn open() -> Result<Self> {
        let service = Self {
            program: PROGRAM.into(),
            bus: Bus::of_session()?,
            limit: LIMIT,
        };
        if !service.program.is_file() {
            return Err(NOT_INSTALLED);
        }
        let deadline = Instant::now() + service.limit;
        service.bus.default_keyring_is_locked(deadline)?;
        Ok(service)
    }

    pub fn read(&self, name: &str) -> Result<Option<Vec<u8>>> {
        let deadline = self.unlocked()?;
        self.lookup(name, deadline)
    }

    pub fn write(&self, name: &str, secret: &[u8]) -> Result<()> {
        let deadline = self.unlocked()?;
        self.store(name, secret, deadline)
    }

    pub fn delete(&self, name: &str) -> Result<()> {
        let deadline = self.unlocked()?;
        self.clear(name, deadline)
    }

    /// The deadline of the call that goes on.
    fn unlocked(&self) -> Result<Instant> {
        let deadline = Instant::now() + self.limit;
        if self.bus.default_keyring_is_locked(deadline)? {
            return Err(KeyStoreError::NeedsUser);
        }
        Ok(deadline)
    }

    fn lookup(&self, name: &str, deadline: Instant) -> Result<Option<Vec<u8>>> {
        match self.search(name, deadline)?.as_slice() {
            [] => Ok(None),
            [Item::Secret(text)] => unhex(text).map(Some).ok_or(KeyStoreError::Refused(
                "the entry is not one that this program wrote",
            )),
            [Item::Locked] => Err(KeyStoreError::NeedsUser),
            _ => Err(KeyStoreError::Refused("several entries have the same name")),
        }
    }

    fn store(&self, name: &str, secret: &[u8], deadline: Instant) -> Result<()> {
        let secret = hex(secret);
        self.run(&["store", "--label=byok"], name, &secret, deadline)?;
        Ok(())
    }

    /// Removes all of them if there are several.
    fn clear(&self, name: &str, deadline: Instant) -> Result<()> {
        let items = self.search(name, deadline)?;
        if items.iter().any(|item| matches!(item, Item::Locked)) {
            return Err(KeyStoreError::NeedsUser);
        }
        if !items.is_empty() {
            self.run(&["clear"], name, "", deadline)?;
        }
        Ok(())
    }

    /// Every entry with this name, in every keyring. `lookup` would pick one of them.
    fn search(&self, name: &str, deadline: Instant) -> Result<Vec<Item>> {
        let output = self.run(&["search", "--all"], name, "", deadline)?;
        let output = String::from_utf8_lossy(&output);
        let mut lines = output.lines().peekable();
        let mut items = Vec::new();
        while let Some(line) = lines.next() {
            if line.starts_with("label = ") {
                items.push(Item::Locked);
            } else if let Some(secret) = line.strip_prefix("secret = ")
                && let Some(last) = items.last_mut()
            {
                let mut secret = secret.to_owned();
                // Another program may have written a secret of several lines.
                while let Some(more) = lines.next_if(|line| !line.starts_with("created = ")) {
                    secret = format!("{secret}\n{more}");
                }
                *last = Item::Secret(secret);
            }
        }
        Ok(items)
    }

    /// The output of a run that succeeded.
    fn run(&self, action: &[&str], name: &str, input: &str, deadline: Instant) -> Result<Vec<u8>> {
        let (mut ours, theirs) = UnixStream::pair().map_err(system)?;
        // All of the input is there before the program is. If it could end early because this
        // process dies, `store` would keep the part that it got.
        ours.set_write_timeout(Some(remaining(deadline)?))
            .and_then(|()| ours.write_all(input.as_bytes()))
            .and_then(|()| ours.shutdown(Shutdown::Write))
            .map_err(system)?;
        let mut child = self.start(action, name, theirs).map_err(|error| {
            if error.kind() == io::ErrorKind::NotFound {
                NOT_INSTALLED
            } else {
                system(error)
            }
        })?;
        let finished = finish(&ours, &mut child, deadline);
        if finished.is_err() {
            let _ = child.kill();
            let _ = wait(&mut child, Instant::now() + END_WITHIN);
        }
        let (status, output) = finished?;
        if status.success() {
            Ok(output)
        } else {
            Err(FAILED)
        }
    }

    /// The program starts no other, so its exit status proves that nothing of it is left. Therefore
    /// it needs no [`ProcessTrees`](crate::process_tree::ProcessTrees).
    #[allow(unsafe_code)]
    fn start(&self, action: &[&str], name: &str, theirs: UnixStream) -> io::Result<Child> {
        let theirs = OwnedFd::from(theirs);
        let mut command = Command::new(&self.program);
        command
            .args(action)
            .args(["--", "service", name, "account", "byok"])
            .env_clear()
            .env("DBUS_SESSION_BUS_ADDRESS", &self.bus.address)
            // Otherwise a program in a sandbox of Snap could get a file in place of the service.
            .env("SECRET_BACKEND", "service")
            // The name may have any character.
            .env("LC_ALL", "C.UTF-8")
            .current_dir("/")
            .stdin(theirs.try_clone()?)
            .stdout(theirs)
            .stderr(Stdio::null());
        let owner = std::process::id();
        // A program that outlives its owner could still write when the next process has begun.
        // Linux watches the thread that starts it, and that one waits for its end.
        // SAFETY: the closure makes only async-signal-safe system calls and does not allocate.
        unsafe {
            command.pre_exec(move || {
                if libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGKILL) < 0 {
                    return Err(io::Error::last_os_error());
                }
                // The owner may have died before that call.
                if libc::getppid().cast_unsigned() != owner {
                    return Err(io::Error::from_raw_os_error(libc::ESRCH));
                }
                Ok(())
            });
        }
        command.spawn()
    }
}

enum Item {
    Locked,
    Secret(String),
}

fn finish(
    ours: &UnixStream,
    child: &mut Child,
    deadline: Instant,
) -> Result<(ExitStatus, Vec<u8>)> {
    let mut output = Vec::new();
    let mut buffer = [0; 4096];
    loop {
        match receive(ours, &mut buffer, deadline)? {
            0 => return Ok((wait(child, deadline)?, output)),
            length => output.extend_from_slice(&buffer[..length]),
        }
    }
}

fn wait(child: &mut Child, deadline: Instant) -> Result<ExitStatus> {
    loop {
        if let Some(status) = child.try_wait().map_err(system)? {
            return Ok(status);
        }
        remaining(deadline)?;
        thread::sleep(POLL);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::os::unix::net::UnixListener;
    use tempfile::TempDir;

    /// A service whose program is this shell script. `$DIR` in it is the directory of the test.
    fn with(script: &str) -> (TempDir, SecretService) {
        let directory = tempfile::tempdir().unwrap();
        let place = directory.path().display().to_string();
        let program = directory.path().join("secret-tool");
        let script = script.replace("$DIR", &place);
        // Another process writes it. A child that a test starts just then would inherit the open
        // file, and the kernel runs no program that somebody has open for writing.
        let write = "printf '#!/bin/sh\n%s\n' \"$1\" > \"$2\" && chmod 700 \"$2\"";
        let written = Command::new("/bin/sh")
            .args(["-c", write, "sh", &script])
            .arg(&program)
            .status();
        assert!(written.unwrap().success());
        let service = SecretService {
            program,
            bus: Bus::at(&format!("unix:path={place}/bus,guid=0")).unwrap(),
            limit: Duration::from_millis(500),
        };
        (directory, service)
    }

    fn soon() -> Instant {
        Instant::now() + Duration::from_secs(10)
    }

    /// What `secret-tool search --all` prints for an entry, without the times.
    fn entry(secret: &str) -> String {
        format!("[/1]\\nlabel = byok\\n{secret}created = x\\nmodified = x\\n")
    }

    #[test]
    fn a_missing_program_is_told() {
        let (directory, service) = with("");
        fs::remove_file(directory.path().join("secret-tool")).unwrap();
        assert_eq!(service.lookup("name", soon()), Err(NOT_INSTALLED));
    }

    #[test]
    fn a_missing_bus_is_told_and_a_silent_one_is_not_waited_for() {
        let (directory, service) = with("");
        assert_eq!(service.read("name"), Err(super::super::bus::NO_BUS));
        let _silent = UnixListener::bind(directory.path().join("bus")).unwrap();
        assert_eq!(service.write("name", b"x"), Err(KeyStoreError::TimedOut));
        for address in ["", "autolaunch:", "unixexec:path=/bin/sh", "tcp:host=x"] {
            assert!(Bus::at(address).is_none(), "{address}");
        }
    }

    #[test]
    fn only_one_readable_entry_is_a_secret() {
        let (locked, mine) = (entry(""), entry("secret = 6869\\n"));
        for (output, expected) in [
            (String::new(), Ok(None)),
            (mine.clone(), Ok(Some(b"hi".to_vec()))),
            (locked.clone(), Err(KeyStoreError::NeedsUser)),
        ] {
            let (_directory, service) = with(&format!("printf '{output}'"));
            assert_eq!(service.lookup("name", soon()), expected);
        }
        let foreign = ["", "6869f", "hello", "6869\\nmore"]
            .map(|secret| entry(&format!("secret = {secret}\\n")));
        let several = [format!("{mine}{mine}"), format!("{mine}{locked}")];
        for output in foreign.iter().chain(&several) {
            let (_directory, service) = with(&format!("printf '{output}'"));
            let found = service.lookup("name", soon());
            assert!(
                matches!(found, Err(KeyStoreError::Refused(_))),
                "{output}: {found:?}"
            );
        }
        // To remove a locked one would open a dialog.
        let (_directory, service) = with(&format!("printf '{locked}'"));
        let removed = service.clear("name", soon());
        assert_eq!(removed, Err(KeyStoreError::NeedsUser));
    }

    #[test]
    fn a_secret_goes_in_by_standard_input_only() {
        let script = "printf '%s\\n' \"$@\" > $DIR/seen; env >> $DIR/seen; cat > $DIR/input";
        let (directory, service) = with(script);
        service.store("--a name", b"\0secret\n", soon()).unwrap();
        let read = |name| fs::read_to_string(directory.path().join(name)).unwrap();
        let secret = hex(b"\0secret\n");
        assert_eq!(read("input"), secret);
        let seen = read("seen");
        assert!(seen.contains("--\nservice\n--a name\n") && !seen.contains(&secret));
        // The shell adds PWD and the like, but nothing comes from this process.
        assert!(!seen.contains("CARGO"), "{seen}");

        let (_directory, service) = with("cat; echo secret >&2; exit 1");
        assert_eq!(service.store("name", b"secret", soon()), Err(FAILED));
    }

    #[test]
    fn a_program_that_hangs_is_ended() {
        let (directory, service) = with("echo $$ > $DIR/pid; exec sleep 60");
        let ended = || {
            let pid = fs::read_to_string(directory.path().join("pid")).unwrap();
            !PathBuf::from(format!("/proc/{}", pid.trim())).exists()
        };
        let deadline = Instant::now() + Duration::from_secs(2);
        let written = service.store("name", b"secret", deadline);
        assert_eq!(written, Err(KeyStoreError::TimedOut));
        assert!(ended());
    }

    /// The end of the thread that started it stands in for the end of the process.
    #[test]
    fn a_program_ends_with_its_owner() {
        let (_directory, service) = with("exec sleep 60");
        let (_ours, theirs) = UnixStream::pair().unwrap();
        let mut child = thread::scope(|scope| {
            let start = || service.start(&["search"], "name", theirs).unwrap();
            scope.spawn(start).join().unwrap()
        });
        assert!(!wait(&mut child, soon()).unwrap().success());
    }
}
