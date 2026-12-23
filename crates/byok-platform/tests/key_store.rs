//! The key store of the system, used by a process of its own.
//!
//! On macOS that process gets a keychain file and a home directory of the test, and on Linux a key
//! file or a session bus of the test. So nothing here can touch the secrets of the person who runs
//! it.

#![allow(clippy::unwrap_used)]

use byok_platform::key_store::{KeyStore, KeyStoreError, MAX_SECRET_BYTES};
use std::io::{BufRead, BufReader};
use std::process::{Child, Command, Stdio};
use std::time::Duration;
use tempfile::TempDir;

#[cfg(target_os = "linux")]
#[path = "key_store/linux.rs"]
mod linux;

const ROLE: &str = "KEY_STORE_ROLE";
const PLACE: &str = "KEY_STORE_PLACE";
const NAME: &str = "KEY_STORE_NAME";

struct Stage {
    directory: TempDir,
    name: String,
    /// Without one, Linux uses a key file.
    #[cfg(target_os = "linux")]
    session: Option<linux::Session>,
}

impl Stage {
    fn new() -> Self {
        #[cfg(not(target_os = "linux"))]
        let directory = tempfile::tempdir().unwrap();
        #[cfg(target_os = "linux")]
        let directory = linux::private_directory();
        let name = format!(
            "byok-test-{}",
            directory.path().file_name().unwrap().display()
        );
        let stage = Self {
            directory,
            name,
            #[cfg(target_os = "linux")]
            session: None,
        };
        #[cfg(target_os = "macos")]
        stage.security(&["create-keychain", "-p", "test"]);
        stage
    }

    /// Runs `/usr/bin/security` on the keychain of this stage.
    #[cfg(target_os = "macos")]
    fn security(&self, arguments: &[&str]) {
        let status = Command::new("/usr/bin/security")
            .args(arguments)
            .arg(self.directory.path().join("test.keychain-db"))
            .env("HOME", self.directory.path())
            .status()
            .unwrap();
        assert!(status.success());
    }

    fn start(&self, role: &str) -> Child {
        let mut command = Command::new(std::env::current_exe().unwrap());
        #[cfg(target_os = "linux")]
        linux::Session::pass(self.session.as_ref(), &mut command);
        command
            .args(["actor", "--exact", "--nocapture"])
            .env(ROLE, role)
            .env(PLACE, self.directory.path())
            .env(NAME, &self.name)
            .env("HOME", self.directory.path())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap()
    }

    fn run(&self, role: &str) {
        let output = self.start(role).wait_with_output().unwrap();
        let text = String::from_utf8_lossy(&output.stdout);
        assert!(output.status.success(), "{role}: {text}");
    }
}

impl Drop for Stage {
    /// The Credential Manager has no file that goes with the directory.
    fn drop(&mut self) {
        let _ = self.start("delete").wait();
    }
}

/// Not a test. This is where a started process enters the executable.
#[test]
fn actor() {
    let Ok(role) = std::env::var(ROLE) else {
        return;
    };
    let name = std::env::var(NAME).unwrap();
    let place = std::path::PathBuf::from(std::env::var_os(PLACE).unwrap());
    #[cfg(target_os = "macos")]
    let open = |file: &str| KeyStore::open_keychain(&place.join(file));
    #[cfg(windows)]
    let open = |_: &str| {
        assert!(place.exists());
        KeyStore::open()
    };
    #[cfg(target_os = "linux")]
    let open = |file: &str| -> Result<KeyStore, KeyStoreError> { linux::open(&place.join(file)) };
    #[cfg(target_os = "linux")]
    if linux::act(&role, &name) {
        std::process::exit(0);
    }
    let store = open("test.keychain-db").unwrap();
    let longest = vec![0xFF; MAX_SECRET_BYTES];
    match role.as_str() {
        "use" => {
            assert_eq!(store.read(&name).unwrap(), None);
            store.delete(&name).unwrap();
            for secret in [b"first".as_slice(), &longest, b"\0second\n"] {
                store.write(&name, secret).unwrap();
                assert_eq!(store.read(&name).unwrap().unwrap(), secret);
            }
            assert_eq!(store.read(&format!("{name}-other")).unwrap(), None);
            let too_long = [longest.as_slice(), b"x"].concat();
            for secret in [too_long.as_slice(), b""] {
                assert_eq!(store.write(&name, secret), Err(KeyStoreError::Length));
            }
            assert_eq!(store.read("a\0b"), Err(KeyStoreError::Name));
        }
        "read" => assert_eq!(store.read(&name).unwrap().unwrap(), b"\0second\n"),
        "delete" => {
            store.delete(&name).unwrap();
            assert_eq!(store.read(&name).unwrap(), None);
        }
        "write for ever" => {
            store.write(&name, &[0; 2000]).unwrap();
            println!("@writing");
            for byte in (0..=u8::MAX).cycle() {
                store.write(&name, &[byte; 2000]).unwrap();
            }
        }
        "read a whole one" => {
            let secret = store.read(&name).unwrap().unwrap();
            assert_eq!(secret, [secret[0]; 2000]);
        }
        #[cfg(target_os = "macos")]
        "refuse" => {
            assert_eq!(store.write(&name, b"x"), Err(KeyStoreError::NeedsUser));
        }
        #[cfg(target_os = "macos")]
        "miss" => {
            let missing = open("missing.keychain-db");
            assert!(matches!(missing, Err(KeyStoreError::Unavailable(_))));
        }
        _ => unreachable!(),
    }
    std::process::exit(0);
}

#[test]
fn a_secret_outlives_the_process_that_wrote_it() {
    outlives_its_writer(&Stage::new());
}

fn outlives_its_writer(stage: &Stage) {
    for role in ["use", "read", "delete"] {
        stage.run(role);
    }
}

#[test]
fn a_killed_writer_leaves_a_whole_secret() {
    survives_killed_writers(&Stage::new());
}

fn survives_killed_writers(stage: &Stage) {
    for round in 0..8 {
        let mut writer = stage.start("write for ever");
        let output = BufReader::new(writer.stdout.take().unwrap());
        assert!(
            output
                .lines()
                .any(|line| line.unwrap().ends_with("@writing"))
        );
        std::thread::sleep(Duration::from_millis(7 * round));
        writer.kill().unwrap();
        writer.wait().unwrap();
        stage.run("read a whole one");
    }
}

#[cfg(target_os = "macos")]
#[test]
fn a_keychain_that_does_not_exist_is_an_error() {
    Stage::new().run("miss");
}

/// Only in CI: if this fails, a dialog opens on the screen of whoever runs it.
#[cfg(target_os = "macos")]
#[test]
fn a_locked_keychain_is_an_error_and_opens_no_dialog() {
    if std::env::var_os("CI").is_none() {
        return;
    }
    let stage = Stage::new();
    stage.security(&["lock-keychain"]);
    stage.run("refuse");
    stage.security(&["unlock-keychain", "-p", "test"]);
}
