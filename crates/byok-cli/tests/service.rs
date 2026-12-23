//! The shipped program as a service of systemd. It registers a service for whoever runs the test, so
//! only a machine that ends with it may run it.

#![cfg(target_os = "linux")]
#![allow(clippy::unwrap_used)]

#[path = "../../byok-host/tests/support/mod.rs"]
mod support;

use std::fs;
use std::os::unix::fs::{PermissionsExt as _, symlink};
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};
use support::PRODUCT;
use support::server::Coordinator;
use tempfile::TempDir;

const NAME: &str = "byok-test-in-ci";

struct Service {
    place: TempDir,
}

impl Service {
    fn root(&self) -> PathBuf {
        self.place.path().join("a root")
    }

    fn byok(&self, arguments: &[&str]) -> (i32, String) {
        let input = self.place.path().join("code");
        let link = self.place.path().join("byok");
        // An update would move it.
        let _ = symlink(env!("CARGO_BIN_EXE_byok"), &link);
        let output = Command::new(link)
            .arg("--root")
            .arg(self.root())
            .arg("--key-file")
            .arg(self.place.path().join("keys"))
            .args(arguments)
            .stdin(fs::File::open(input).map_or_else(|_| Stdio::null(), Stdio::from))
            .output()
            .unwrap();
        let text = [output.stdout, output.stderr].concat();
        let text = String::from_utf8(text).unwrap();
        (output.status.code().unwrap(), text)
    }

    fn service(&self, action: &str) -> String {
        let (exit, text) = self.byok(&["service", "--name", NAME, action]);
        assert_eq!(exit, 0, "{action}: {text}{}", self.log());
        text
    }

    fn log(&self) -> String {
        fs::read_to_string(self.root().join("service.log")).unwrap_or_default()
    }

    async fn until(&self, what: &str, is_so: impl Fn() -> bool) {
        let deadline = Instant::now() + Duration::from_secs(60);
        while !is_so() {
            let status = self.service("status");
            assert!(Instant::now() < deadline, "{what}: {status}{}", self.log());
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }

    /// The device has started for the `count`th time.
    async fn until_running(&self, count: usize) -> String {
        let runs = || self.log().matches(" running with ").count() == count;
        self.until("the device runs", runs).await;
        let status = self.service("status");
        let process = status.split_once("Running as process ").unwrap().1;
        process.split_once('.').unwrap().0.to_owned()
    }
}

impl Drop for Service {
    fn drop(&mut self) {
        let _ = self.byok(&["service", "--name", NAME, "uninstall"]);
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "registers a service of the user, see the job `service` of ci.yml"]
async fn systemd_keeps_the_device_running_until_it_may_rest() {
    let coordinator = Coordinator::start().await;
    let place = tempfile::tempdir().unwrap();
    fs::set_permissions(place.path(), fs::Permissions::from_mode(0o700)).unwrap();
    let service = Service { place };

    let install = ["service", "--name", NAME, "install"];
    let (exit, text) = service.byok(&install);
    assert_eq!(exit, 3, "{text}");
    assert!(service.service("status").contains("Not installed"));
    let code = coordinator.host.code("a").await;
    fs::write(service.place.path().join("code"), code).unwrap();
    let (exit, text) = service.byok(&["pair", &coordinator.server, "--product", PRODUCT]);
    assert_eq!(exit, 0, "{text}");

    // systemd knows the name already, from a file that is not ours.
    let foreign = PathBuf::from(std::env::var_os("HOME").unwrap());
    let foreign = foreign.join(".local/share/systemd/user");
    fs::create_dir_all(&foreign).unwrap();
    let foreign = foreign.join(format!("{NAME}.service"));
    fs::write(&foreign, "[Service]\nExecStart=/bin/sleep 600\n").unwrap();
    let (exit, text) = service.byok(&install);
    fs::remove_file(&foreign).unwrap();
    assert_eq!(exit, 1, "{text}");
    assert!(text.contains("is not from byok"), "{text}");
    let reload = ["--user", "daemon-reload"];
    assert!(
        Command::new("systemctl")
            .args(reload)
            .status()
            .unwrap()
            .success()
    );

    service.service("install");
    let unit = ["--user", "show", "--property=ExecStart", NAME];
    let unit = Command::new("systemctl").args(unit).output().unwrap();
    let unit = String::from_utf8(unit.stdout).unwrap();
    let link = service.place.path().join("byok");
    assert!(unit.contains(link.to_str().unwrap()), "{unit}");
    let first = service.until_running(1).await;
    let killed = Command::new("kill").args(["-KILL", &first]).status();
    assert!(killed.unwrap().success());
    let second = service.until_running(2).await;
    assert_ne!(first, second);
    // The next one waits, and a person does not have to.
    let killed = Command::new("kill").args(["-KILL", &second]).status();
    assert!(killed.unwrap().success());
    let waits = || service.service("status").contains("It waits");
    service.until("the device waits", waits).await;
    service.service("start");
    let third = service.until_running(3).await;
    // It keeps the one that runs.
    service.service("start");
    assert_eq!(service.until_running(3).await, third);

    service.service("stop");
    assert!(service.log().contains(" stopping"), "{}", service.log());
    assert!(service.service("status").contains("Stopped"));
    service.service("restart");
    service.until_running(4).await;

    // Another start would not pair it again.
    service.service("stop");
    let (exit, text) = service.byok(&["unpair"]);
    assert_eq!(exit, 0, "{text}");
    service.service("start");
    let rests = || service.log().contains("the service stays stopped");
    service.until("the device gives up", rests).await;
    let stopped = || service.service("status").contains("Stopped");
    service.until("systemd lets it rest", stopped).await;
    tokio::time::sleep(Duration::from_secs(12)).await;
    assert!(stopped(), "{}", service.log());

    service.service("uninstall");
    assert!(service.service("status").contains("Not installed"));
    service.service("uninstall");
}
