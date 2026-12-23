//! The two stores of Linux. The Secret Service is the real one, on a bus and in a home directory of
//! the test, and needs the packages `dbus-daemon`, `gnome-keyring` and `libsecret-tools`.

use super::{Stage, outlives_its_writer, survives_killed_writers};
use byok_platform::key_store::{KeyStore, KeyStoreError};
use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::os::unix::fs::{DirBuilderExt, PermissionsExt, symlink};
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};
use tempfile::TempDir;

const BUS: &str = "DBUS_SESSION_BUS_ADDRESS";
const ROUNDS: u8 = 40;

/// A bus without any service file, so nothing starts on it that the test does not start.
const CONFIGURATION: &str = r#"<busconfig>
  <type>session</type>
  <listen>unix:dir=DIR</listen>
  <policy context="default">
    <allow send_destination="*" eavesdrop="true"/>
    <allow eavesdrop="true"/>
    <allow own="*"/>
  </policy>
</busconfig>"#;

pub struct Session {
    bus: Child,
    address: String,
    keyring: Option<Child>,
}

impl Session {
    fn start(directory: &Path) -> Self {
        let configuration = directory.join("bus.conf");
        let text = CONFIGURATION.replace("DIR", directory.to_str().unwrap());
        fs::write(&configuration, text).unwrap();
        let mut bus = Command::new("dbus-daemon")
            .args(["--nofork", "--print-address", "--config-file"])
            .arg(configuration)
            .env("HOME", directory)
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let mut address = String::new();
        BufReader::new(bus.stdout.take().unwrap())
            .read_line(&mut address)
            .unwrap();
        Self {
            bus,
            address: address.trim().to_owned(),
            keyring: None,
        }
    }

    /// Hides the bus of whoever runs the test.
    pub fn pass(session: Option<&Self>, command: &mut Command) {
        command.env_remove(BUS).env_remove("XDG_RUNTIME_DIR");
        if let Some(session) = session {
            command.env(BUS, &session.address);
        }
    }

    fn stop_keyring(&mut self) {
        if let Some(mut keyring) = self.keyring.take() {
            keyring.kill().unwrap();
            keyring.wait().unwrap();
        }
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        self.stop_keyring();
        self.bus.kill().unwrap();
        self.bus.wait().unwrap();
    }
}

impl Stage {
    fn with_bus() -> Self {
        let mut stage = Self::new();
        stage.session = Some(Session::start(stage.directory.path()));
        stage
    }

    /// Starts the keyring daemon, as a login does with the password, or as it is before one.
    fn start_keyring(&mut self, unlock: bool) {
        let home = self.directory.path();
        let session = self.session.as_mut().unwrap();
        session.stop_keyring();
        let runtime = home.join("run");
        let _ = fs::DirBuilder::new().mode(0o700).create(&runtime);
        let mut keyring = Command::new("gnome-keyring-daemon")
            .args(["--foreground", "--components=secrets"])
            .args(unlock.then_some("--unlock"))
            .env_remove("XDG_DATA_HOME")
            .env("HOME", home)
            .env("XDG_RUNTIME_DIR", runtime)
            .env(BUS, &session.address)
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .spawn()
            .unwrap();
        keyring.stdin.take().unwrap().write_all(b"test").unwrap();
        session.keyring = Some(keyring);
    }

    /// Runs a role until the keyring daemon is there.
    fn until(&self, role: &str) {
        let deadline = Instant::now() + Duration::from_secs(20);
        while !self.start(role).wait().unwrap().success() {
            assert!(Instant::now() < deadline, "{role}");
            thread::sleep(Duration::from_millis(100));
        }
    }
}

pub fn private_directory() -> TempDir {
    let mode = PermissionsExt::from_mode(0o700);
    tempfile::Builder::new()
        .permissions(mode)
        .tempdir()
        .unwrap()
}

pub fn open(file: &Path) -> Result<KeyStore, KeyStoreError> {
    if std::env::var_os(BUS).is_some() {
        KeyStore::open()
    } else {
        KeyStore::open_file(file)
    }
}

/// The roles that only Linux has.
pub fn act(role: &str, name: &str) -> bool {
    let unavailable = |part: &str| {
        let error = KeyStore::open().unwrap_err();
        assert!(matches!(error, KeyStoreError::Unavailable(text) if text.contains(part)));
    };
    match role {
        "find the keyring" => drop(KeyStore::open().unwrap()),
        "probe" => {
            for _ in 0..5000 {
                drop(KeyStore::open().unwrap());
            }
        }
        "miss the bus" => unavailable("no session bus"),
        "miss the service" => unavailable("no program on the session bus"),
        "miss the keyring" => unavailable("no default keyring"),
        "find it locked" => {
            let store = KeyStore::open().unwrap();
            assert_eq!(store.read(name), Err(KeyStoreError::NeedsUser));
            assert_eq!(store.write(name, b"x"), Err(KeyStoreError::NeedsUser));
            assert_eq!(store.delete(name), Err(KeyStoreError::NeedsUser));
        }
        _ => return false,
    }
    true
}

#[test]
fn without_a_bus_nothing_falls_back_to_a_file() {
    let stage = Stage::new();
    stage.run("miss the bus");
    assert_eq!(fs::read_dir(stage.directory.path()).unwrap().count(), 0);
}

#[test]
#[ignore = "needs gnome-keyring"]
fn a_secret_in_the_secret_service_outlives_the_process_that_wrote_it() {
    let mut stage = Stage::with_bus();
    stage.start_keyring(true);
    stage.until("find the keyring");
    outlives_its_writer(&stage);
}

#[test]
#[ignore = "needs gnome-keyring"]
fn a_killed_writer_leaves_a_whole_secret_in_the_secret_service() {
    let mut stage = Stage::with_bus();
    stage.start_keyring(true);
    stage.until("find the keyring");
    survives_killed_writers(&stage);
}

#[test]
#[ignore = "needs gnome-keyring"]
fn a_secret_service_that_is_missing_empty_or_locked_is_an_error() {
    let mut stage = Stage::with_bus();
    stage.run("miss the service");
    stage.start_keyring(false);
    stage.until("miss the keyring");
    stage.start_keyring(true);
    stage.until("find the keyring");
    stage.run("use");
    stage.start_keyring(false);
    stage.until("find it locked");
    // It was not lost, and the locked store did not change it.
    stage.start_keyring(true);
    stage.until("find the keyring");
    stage.run("read");
}

#[test]
fn a_key_file_that_somebody_else_could_use_is_refused() {
    let base = private_directory();
    let base = base.path().canonicalize().unwrap();
    let mode = |path: &Path, mode| {
        fs::set_permissions(path, PermissionsExt::from_mode(mode)).unwrap();
    };
    let refused = |path: &Path| {
        let result = KeyStore::open_file(path).map(drop);
        assert!(
            matches!(result, Err(KeyStoreError::Refused(_))),
            "{path:?}: {result:?}"
        );
    };
    let keys = base.join("keys");
    KeyStore::open_file(&keys)
        .unwrap()
        .write("name", b"secret")
        .unwrap();
    let content = fs::read(&keys).unwrap();
    assert_eq!(
        fs::metadata(&keys).unwrap().permissions().mode() & 0o7777,
        0o600
    );

    for shared in [0o640, 0o604, 0o620] {
        mode(&keys, shared);
        refused(&keys);
    }
    mode(&keys, 0o600);
    mode(&base, 0o750);
    refused(&keys);
    mode(&base, 0o700);

    symlink(&keys, base.join("link")).unwrap();
    symlink(&base, base.join("above")).unwrap();
    fs::write(base.join("other"), "a text of the user").unwrap();
    mode(&base.join("other"), 0o600);
    for path in ["link", "above/keys", "above", "other", "../keys"] {
        refused(&base.join(path));
    }
    refused(&base);
    refused(Path::new("keys"));
    // Of the system.
    refused(Path::new("/etc/passwd"));

    let missing = KeyStore::open_file(&base.join("missing/keys"));
    assert!(matches!(missing, Err(KeyStoreError::Unavailable(_))));
    assert_eq!(fs::read(&keys).unwrap(), content);
    assert_eq!(fs::read(base.join("other")).unwrap(), b"a text of the user");
}

#[test]
fn what_a_killed_writer_left_goes_with_the_next_change() {
    let directory = private_directory();
    let base = directory.path().canonicalize().unwrap();
    let (keys, left) = (base.join("keys"), base.join(".keys.tmp"));
    let store = KeyStore::open_file(&keys).unwrap();
    let delete = || store.delete("absent").unwrap();
    let write = || store.write("name", b"secret").unwrap();
    // The first one finds no key file.
    for change in [&delete as &dyn Fn(), &write, &delete, &write] {
        fs::write(&left, "secrets").unwrap();
        change();
        assert!(!left.exists());
    }
    assert_eq!(store.read("name").unwrap().unwrap(), b"secret");
}

#[test]
fn two_writers_of_one_key_file_lose_nothing() {
    let directory = private_directory();
    let keys = directory.path().canonicalize().unwrap().join("keys");
    let names = ["one", "two", "three"];
    // Each has an open file of its own, as a process has.
    thread::scope(|scope| {
        for name in names {
            let store = KeyStore::open_file(&keys).unwrap();
            scope.spawn(move || {
                for round in 1..=ROUNDS {
                    store.write(name, &[round]).unwrap();
                    assert_eq!(store.read(name).unwrap().unwrap(), [round]);
                }
            });
        }
    });
    let store = KeyStore::open_file(&keys).unwrap();
    for name in names {
        assert_eq!(store.read(name).unwrap().unwrap(), [ROUNDS]);
        store.delete(name).unwrap();
        assert_eq!(store.read(name).unwrap(), None);
    }
    assert_eq!(fs::read_dir(directory.path()).unwrap().count(), 1);
}

#[test]
#[ignore = "temporary"]
fn probe() {
    let mut stage = Stage::with_bus();
    stage.start_keyring(true);
    stage.until("find the keyring");
    let mut openers: Vec<_> = (0..4).map(|_| stage.start("probe")).collect();
    let mut kills = 0;
    while openers
        .iter_mut()
        .any(|one| one.try_wait().unwrap().is_none())
    {
        let mut writer = stage.start("write for ever");
        thread::sleep(Duration::from_millis(30 + kills % 40));
        writer.kill().unwrap();
        writer.wait().unwrap();
        kills += 1;
    }
    let good = openers.iter_mut().all(|one| one.wait().unwrap().success());
    eprintln!("PROBE 20000 opens, {kills} killed writers, all good: {good}");
    assert!(good);
}

#[test]
#[ignore = "temporary"]
fn probe_killed_writers() {
    for _ in 0..100 {
        a_killed_writer_leaves_a_whole_secret_in_the_secret_service();
    }
    eprintln!("PROBE the test of the killed writer passed 100 times");
}
