//! A device root on disk, and the process that pairs in it and stops where the test says.

use crate::host::PRODUCT;
use byok_device::identity::{Identity, IdentityError, Secrets, Settings};
use byok_platform::key_store::KeyStoreError;
use byok_wire::v9::http::DeviceName;
use std::fs;
use std::io::{BufRead, BufReader, ErrorKind};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use tempfile::TempDir;

const PLACE: &str = "IDENTITY_PLACE";
const URL: &str = "IDENTITY_URL";
const CODE: &str = "IDENTITY_CODE";
const STOP: &str = "IDENTITY_STOP";

/// Stands in for the key store of the system, because every system runs these tests and one process
/// has to find what another one wrote. `byok-platform` tests the real ones.
pub struct Files {
    directory: PathBuf,
    /// The process stops here for ever. Each write has an even number before it and an odd one after.
    stop: Option<usize>,
    passed: AtomicUsize,
}

impl Files {
    fn pass(&self) {
        if self.stop == Some(self.passed.fetch_add(1, Ordering::Relaxed)) {
            println!("@stopped");
            loop {
                std::thread::park();
            }
        }
    }
}

impl Secrets for Files {
    fn read(&self, name: &str) -> Result<Option<Vec<u8>>, KeyStoreError> {
        match fs::read(self.directory.join(name)) {
            Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
            bytes => Ok(Some(bytes.unwrap())),
        }
    }

    fn write(&self, name: &str, secret: &[u8]) -> Result<(), KeyStoreError> {
        self.pass();
        let next = self.directory.join("next");
        fs::write(&next, secret).unwrap();
        fs::rename(next, self.directory.join(name)).unwrap();
        self.pass();
        Ok(())
    }

    fn delete(&self, name: &str) -> Result<(), KeyStoreError> {
        let _ = fs::remove_file(self.directory.join(name));
        Ok(())
    }
}

fn open(place: &Path, url: &str, stop: Option<usize>) -> Result<Identity, IdentityError> {
    let settings = Settings {
        server_url: url.to_owned(),
        product_id: PRODUCT.to_owned(),
        device_name: DeviceName::new("test \"device\"").unwrap(),
    };
    let secrets = Files {
        directory: place.join("secrets"),
        stop,
        passed: AtomicUsize::new(0),
    };
    Identity::open(&place.join("root"), settings, Box::new(secrets))
}

pub struct Device(TempDir);

impl Device {
    pub fn new() -> Self {
        let directory = tempfile::tempdir().unwrap();
        fs::create_dir(directory.path().join("secrets")).unwrap();
        Self(directory)
    }

    /// The system may name its temporary directory through a link.
    fn place(&self) -> PathBuf {
        self.0.path().canonicalize().unwrap()
    }

    pub fn root(&self) -> PathBuf {
        self.place().join("root")
    }

    pub fn open(&self, url: &str) -> Identity {
        open(&self.place(), url, None).unwrap()
    }

    /// Everything that the key store holds.
    pub fn stored(&self) -> Vec<String> {
        fs::read_dir(self.place().join("secrets"))
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .filter(|path| !path.ends_with("next"))
            .map(|path| fs::read_to_string(path).unwrap())
            .collect()
    }

    /// Pairs in a process of its own. `stop` counts as in [`Files`].
    pub fn pair_elsewhere(&self, url: &str, code: &str, stop: Option<usize>) -> Child {
        let mut command = Command::new(std::env::current_exe().unwrap());
        command
            .args(["device::actor", "--exact", "--nocapture"])
            .env(PLACE, self.place())
            .env(URL, url)
            .env(CODE, code)
            .stdout(Stdio::piped());
        if let Some(stop) = stop {
            command.env(STOP, stop.to_string());
        }
        command.spawn().unwrap()
    }
}

pub fn until_stopped(process: &mut Child) {
    let output = BufReader::new(process.stdout.take().unwrap());
    let mut lines = output.lines().map(Result::unwrap);
    assert!(lines.any(|line| line.ends_with("@stopped")));
}

/// Not a test. This is where a started process enters the executable.
#[test]
fn actor() {
    let Some(place) = std::env::var_os(PLACE) else {
        return;
    };
    let text = |name| std::env::var(name).unwrap();
    let stop = std::env::var(STOP).ok().map(|stop| stop.parse().unwrap());
    let identity = open(Path::new(&place), &text(URL), stop).unwrap();
    identity.pair(&text(CODE)).unwrap();
    std::process::exit(0);
}

/// An empty key store that takes nothing.
pub struct Nothing;

impl Secrets for Nothing {
    fn read(&self, _: &str) -> Result<Option<Vec<u8>>, KeyStoreError> {
        Ok(None)
    }

    fn write(&self, _: &str, _: &[u8]) -> Result<(), KeyStoreError> {
        Err(KeyStoreError::NeedsUser)
    }

    fn delete(&self, _: &str) -> Result<(), KeyStoreError> {
        Ok(())
    }
}
