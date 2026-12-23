//! A device root on disk, and the process that pairs in it and stops where the test says.

use crate::host::PRODUCT;
use byok_device::home::{DeviceRoot, HomeError};
use byok_device::identity::{Identity, IdentityError, Secrets, Settings};
use byok_platform::key_store::KeyStoreError;
use byok_wire::v9::http::DeviceName;
use std::fs;
use std::io::{BufRead, BufReader, ErrorKind};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};
use tempfile::TempDir;

const PLACE: &str = "IDENTITY_PLACE";
const URL: &str = "IDENTITY_URL";
const CODE: &str = "IDENTITY_CODE";
const STOP: &str = "IDENTITY_STOP";

/// Stands in for the key store of the system, because every system runs these tests and one process
/// has to find what another one wrote. `byok-platform` tests the real ones.
pub struct Files {
    directory: PathBuf,
    fault: Option<Fault>,
    passed: AtomicUsize,
}

/// Each write has an even number before it and an odd one after.
#[derive(Clone, Copy)]
pub enum Fault {
    /// The process stops here for ever.
    Stop(usize),
    /// The write that begins here fails.
    Fail(usize),
}

impl Files {
    fn pass(&self) -> Result<(), KeyStoreError> {
        let here = self.passed.fetch_add(1, Ordering::Relaxed);
        match self.fault {
            Some(Fault::Stop(at)) if at == here => {
                println!("@stopped");
                loop {
                    std::thread::park();
                }
            }
            Some(Fault::Fail(at)) if at == here => Err(KeyStoreError::NeedsUser),
            _ => Ok(()),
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
        self.pass()?;
        let next = self.directory.join("next");
        fs::write(&next, secret).unwrap();
        fs::rename(next, self.directory.join(name)).unwrap();
        self.pass()
    }

    fn delete(&self, name: &str) -> Result<(), KeyStoreError> {
        let _ = fs::remove_file(self.directory.join(name));
        Ok(())
    }
}

pub fn settings(url: &str) -> Settings {
    Settings {
        server_url: url.to_owned(),
        product_id: PRODUCT.to_owned(),
        device_name: DeviceName::new("test \"device\"").unwrap(),
    }
}

fn open(place: &Path, url: &str, fault: Option<Fault>) -> Result<Identity, IdentityError> {
    let settings = settings(url);
    Identity::open(&lock(place), settings, Box::new(files(place, fault)))
}

/// A task of the identity before can hold the lock for a moment after its answer.
fn lock(place: &Path) -> DeviceRoot {
    let start = Instant::now();
    loop {
        match DeviceRoot::open(&place.join("root")) {
            Err(HomeError::Busy) if start.elapsed() < Duration::from_secs(60) => {
                std::thread::sleep(Duration::from_millis(5));
            }
            root => break root.unwrap(),
        }
    }
}

fn files(place: &Path, fault: Option<Fault>) -> Files {
    Files {
        directory: place.join("secrets"),
        fault,
        passed: AtomicUsize::new(0),
    }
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

    pub fn lock(&self) -> DeviceRoot {
        lock(&self.place())
    }

    pub fn secrets(&self) -> Files {
        files(&self.place(), None)
    }

    pub fn secrets_with(&self, fault: Fault) -> Files {
        files(&self.place(), Some(fault))
    }

    pub fn open(&self, url: &str) -> Identity {
        open(&self.place(), url, None).unwrap()
    }

    pub fn open_with(&self, url: &str, fault: Fault) -> Identity {
        open(&self.place(), url, Some(fault)).unwrap()
    }

    fn entries(&self) -> Vec<PathBuf> {
        fs::read_dir(self.place().join("secrets"))
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .filter(|path| !path.ends_with("next"))
            .collect()
    }

    /// Everything that the key store holds.
    pub fn stored(&self) -> Vec<String> {
        let read = |path| fs::read_to_string(path).unwrap();
        self.entries().into_iter().map(read).collect()
    }

    pub fn damage_the_entry(&self) {
        let [entry] = self.entries().try_into().unwrap();
        fs::write(entry, "damaged").unwrap();
    }

    /// Pairs in a process of its own. `stop` counts as in [`Fault`].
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
#[tokio::test]
async fn actor() {
    let Some(place) = std::env::var_os(PLACE) else {
        return;
    };
    let text = |name| std::env::var(name).unwrap();
    let stop = std::env::var(STOP).ok();
    let stop = stop.map(|stop| Fault::Stop(stop.parse().unwrap()));
    let identity = open(Path::new(&place), &text(URL), stop).unwrap();
    identity.pair(&text(CODE)).await.unwrap();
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
