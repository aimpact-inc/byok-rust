//! The program as a process, against a Host over a real socket of this machine.

#![allow(clippy::unwrap_used)]

#[path = "../../byok-host/tests/support/mod.rs"]
mod support;

use byok_device::connection::files;
use byok_device::identity::{Installation, StoredPairing};
use byok_store::{Letter, Mailbox as _, SqliteMailbox};
use byok_wire::v10::http::{DeviceId, TenantId};
use std::fs;
use std::path::PathBuf;
use std::process::Stdio;
use support::PRODUCT;
use support::server::Coordinator;
use tempfile::TempDir;
use tokio::io::AsyncWriteExt as _;
use tokio::process::Command;

struct Machine(TempDir);

struct Said {
    exit: i32,
    text: String,
}

impl Machine {
    fn new() -> Self {
        let directory = tempfile::tempdir().unwrap();
        fs::create_dir(directory.path().join("keys")).unwrap();
        Self(directory)
    }

    /// The system may name its temporary directory through a link.
    fn path(&self, name: &str) -> PathBuf {
        self.0.path().canonicalize().unwrap().join(name)
    }

    fn command(&self) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_byok-with-files"));
        command.env("BYOK_TEST_KEYS", self.path("keys"));
        command.arg("--root").arg(self.path("root"));
        command
    }

    async fn byok(&self, arguments: &[&str], input: &str) -> Said {
        run(self.command().args(arguments), input).await
    }

    async fn with_another_store(&self, arguments: &[&str], input: &str) -> Said {
        let elsewhere = self.path("elsewhere");
        fs::create_dir_all(&elsewhere).unwrap();
        let mut command = self.command();
        command.args(arguments).env("BYOK_TEST_KEYS", elsewhere);
        run(&mut command, input).await
    }

    async fn pair(&self, host: &str, code: &str) -> Said {
        let arguments = ["pair", host, "--product", PRODUCT, "--name", "box"];
        self.byok(&arguments, &format!("{code}\n")).await
    }

    fn stored(&self) -> Vec<String> {
        let entries = fs::read_dir(self.path("keys")).unwrap();
        entries
            .map(|entry| fs::read_to_string(entry.unwrap().path()).unwrap())
            .collect()
    }
}

async fn run(command: &mut Command, input: &str) -> Said {
    let mut process = command
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    // A process that never asks may be gone already.
    let mut stdin = process.stdin.take().unwrap();
    let _ = stdin.write_all(input.as_bytes()).await;
    drop(stdin);
    let output = process.wait_with_output().await.unwrap();
    let text = [output.stdout, output.stderr].concat();
    Said {
        exit: output.status.code().unwrap(),
        text: String::from_utf8(text).unwrap(),
    }
}

/// A server that takes no connection.
async fn nobody() -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    format!("http://{}", listener.local_addr().unwrap())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_device_pairs_shows_it_and_forgets_it() {
    let (coordinator, machine) = (Coordinator::start().await, Machine::new());
    let status = machine.byok(&["status"], "").await;
    assert_eq!(status.exit, 3, "{}", status.text);
    assert!(!machine.path("root").exists(), "a look leaves nothing");

    let code = coordinator.host.code("a").await;
    let paired = machine.pair(&coordinator.server, &code).await;
    assert_eq!(paired.exit, 0, "{}", paired.text);
    let status = machine.byok(&["status"], "").await;
    assert_eq!(status.exit, 0, "{}", status.text);
    let [stored] = machine.stored().try_into().unwrap();
    let stored: serde_json::Value = serde_json::from_str(&stored).unwrap();
    let enrollment = &stored["enrollment"];
    for shown in [&coordinator.server, PRODUCT] {
        assert!(status.text.contains(shown), "{}", status.text);
    }
    for said in [&paired, &status] {
        for shown in [&enrollment["tenantId"], &enrollment["deviceId"]] {
            assert!(said.text.contains(shown.as_str().unwrap()), "{}", said.text);
        }
        assert!(!said.text.contains(&code));
        assert!(!said.text.contains(enrollment["key"].as_str().unwrap()));
    }

    // Another code changes nothing when the Host does not know it.
    let refused = machine.pair(&coordinator.server, "WRONG-CODE").await;
    assert_eq!(refused.exit, 4, "{}", refused.text);
    assert!(!refused.text.contains("WRONG-CODE"));
    assert_eq!(machine.byok(&["status"], "").await.text, status.text);

    // Another key store does not have it, and must not say that it is gone.
    assert_eq!(machine.with_another_store(&["unpair"], "").await.exit, 3);
    assert_eq!(machine.byok(&["status"], "").await.exit, 0);

    // A pairing of another key store ends without the files of this one: its agents would do their
    // tasks again.
    let id = |name: &str| enrollment[name].as_str().unwrap().to_owned();
    let pairing = StoredPairing {
        origin: id("origin"),
        product_id: PRODUCT.to_owned(),
        installation: Installation {
            tenant_id: TenantId::new(id("tenantId")).unwrap(),
            device_id: DeviceId::new(id("deviceId")).unwrap(),
        },
    };
    let files = files(&pairing).map(|name| machine.path("root").join(name));
    for file in &files {
        fs::write(file, "").unwrap();
    }
    let elsewhere = ["pair", &nobody().await, "--product", PRODUCT];
    let begun = machine.with_another_store(&elsewhere, "CODE").await;
    assert_eq!(begun.exit, 5, "{}", begun.text);
    let given_up = machine.with_another_store(&["unpair"], "").await;
    assert_eq!(given_up.exit, 0, "{}", given_up.text);
    assert!(given_up.text.contains("journal-*"), "{}", given_up.text);
    assert!(files.iter().all(|file| file.exists()));

    fs::remove_file(&files[0]).unwrap();
    let mailbox = SqliteMailbox::open(&files[0]).unwrap();
    let letter = |id: &str, droppable| Letter {
        id: id.into(),
        lane: "a".into(),
        droppable,
        body: "{}".into(),
    };
    let letters = [letter("report", false), letter("progress", true)];
    mailbox.commit(&letters, None, 8).await.unwrap();
    drop(mailbox);
    let unpaired = machine.byok(&["unpair"], "").await;
    assert!(
        unpaired.text.contains("never got 1 report"),
        "{}",
        unpaired.text
    );
    assert_eq!(unpaired.exit, 0, "{}", unpaired.text);
    assert!(!unpaired.text.contains("journal-*"), "{}", unpaired.text);
    assert!(!files.iter().any(|file| file.exists()));
    assert_eq!(machine.stored(), Vec::<String>::new());
    assert_eq!(machine.byok(&["status"], "").await.exit, 3);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_wrong_address_does_not_lose_the_code() {
    let (coordinator, machine) = (Coordinator::start().await, Machine::new());
    let (nobody, code) = (nobody().await, coordinator.host.code("a").await);
    let lost = machine.pair(&nobody, &code).await;
    assert_eq!(lost.exit, 5, "{}", lost.text);
    let status = machine.byok(&["status"], "").await;
    assert_eq!(status.exit, 3);
    assert!(status.text.contains(&nobody), "{}", status.text);

    let elsewhere = machine.pair(&coordinator.server, &code).await;
    assert_eq!(elsewhere.exit, 1);
    assert!(elsewhere.text.contains(&nobody), "{}", elsewhere.text);
    let arguments = ["pair", &coordinator.server, "--product", PRODUCT];
    let arguments = [&arguments[..], &["--abandon-other"]].concat();
    let paired = machine.byok(&arguments, &code).await;
    assert_eq!(paired.exit, 0, "{}", paired.text);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_code_is_never_an_argument_and_never_repeated() {
    let machine = Machine::new();
    let host = ["pair", "https://host.example", "--product", PRODUCT];
    for wrong in [&["SECRET"][..], &["--code", "SECRET"], &["--code=SECRET"]] {
        let said = machine.byok(&[&host[..], wrong].concat(), "").await;
        assert_eq!(said.exit, 2);
        assert!(!said.text.contains("SECRET"), "{}", said.text);
        assert!(said.text.contains("pairing code"), "{}", said.text);
    }
    let empty = machine.byok(&host, "\n").await;
    assert_eq!(empty.exit, 2, "{}", empty.text);
    // Before the Host is asked, so the code is still good.
    let e2ee = [&host[..], &["--e2ee"]].concat();
    for wrong in ["CODE", "CODE.SECRET"] {
        let said = machine.byok(&e2ee, wrong).await;
        assert_eq!(said.exit, 2, "{}", said.text);
        assert!(!said.text.contains(wrong), "{}", said.text);
        assert_eq!(machine.stored(), Vec::<String>::new());
    }
}

/// The real program, because the one of the tests has it open. It refuses before it opens the key
/// store of whoever runs this.
#[tokio::test(flavor = "multi_thread")]
async fn a_release_does_not_pair_for_sealed_tasks_yet() {
    let machine = Machine::new();
    let mut command = Command::new(env!("CARGO_BIN_EXE_byok"));
    command.arg("--root").arg(machine.path("root"));
    command.args([
        "pair",
        "https://host.example",
        "--product",
        PRODUCT,
        "--e2ee",
    ]);
    let said = run(&mut command, "CODE.SECRET").await;
    assert_eq!(said.exit, 2, "{}", said.text);
    assert!(said.text.contains("not open yet"), "{}", said.text);
    assert!(!machine.path("root").exists());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_config_file_answers_what_the_command_leaves_out() {
    let (coordinator, machine) = (Coordinator::start().await, Machine::new());
    let file = machine.path("config.toml");
    let config = async |text: &str, arguments: &[&str], input: &str| {
        fs::write(&file, text).unwrap();
        let mut command = Command::new(env!("CARGO_BIN_EXE_byok-with-files"));
        command.env("BYOK_TEST_KEYS", machine.path("keys"));
        command.arg("--config").arg(&file).args(arguments);
        run(&mut command, input).await
    };
    let root = machine.path("root");
    let place = |host: &str| format!("root = {root:?}\nhost = {host:?}\nproduct = {PRODUCT:?}\n");
    let own = place(&coordinator.server);
    let code = coordinator.host.code("a").await;
    let paired = config(&own, &["pair"], &code).await;
    assert_eq!(paired.exit, 0, "{}", paired.text);
    assert_eq!(config(&own, &["status"], "").await.exit, 0);
    let other_root = machine.path("other");
    let other_root = ["status", "--root", other_root.to_str().unwrap()];
    assert_eq!(config(&own, &other_root, "").await.exit, 3);

    // Another start would not pair it, so the service manager has to let it rest, and only the log
    // knows why.
    #[cfg(unix)]
    {
        let new = tempfile::tempdir_in(machine.path("")).unwrap();
        for wrong in [&own, "rot = 'x'"] {
            let service = [
                "run",
                "--as-service",
                "--root",
                new.path().to_str().unwrap(),
            ];
            let service = config(wrong, &service, "").await;
            assert_eq!(service.exit, 0, "{}", service.text);
        }
        let service = ["run", "--as-service", "--of-another-version", "--root"];
        let service = [&service[..], &[new.path().to_str().unwrap()]].concat();
        assert_eq!(config(&own, &service, "").await.exit, 0);
        let homeless = config(&place("https://a.example"), &["run", "--as-service"], "").await;
        assert_eq!(homeless.exit, 2, "{}", homeless.text);
        let log = fs::read_to_string(new.path().join("service.log")).unwrap();
        let lines = log.lines().map(|line| line.split_once("Z ").unwrap().1);
        let lines: Vec<_> = lines.collect();
        assert!(lines[0].contains("not paired"), "{log}");
        assert!(lines[1].contains("stays stopped"), "{log}");
        assert!(lines[2].contains("unknown field `rot`"), "{log}");
        assert!(lines[4].contains("service install"), "{log}");
        assert!(!new.path().join("service-starts").exists());
    }

    let other = config(&place("https://other.example"), &["run"], "").await;
    assert_eq!(other.exit, 3, "{}", other.text);
    assert!(other.text.contains("https://other.example"));
    for (wrong, why) in [
        ("rot = 'x'", "unknown field `rot`"),
        ("product = ['sk-test-1111']\n", "line 1: "),
        ("agents = 'sk-test-1111'", "a value has the wrong type"),
        ("root = 'root'", "not an absolute path"),
        ("agents = []", "names none"),
    ] {
        let refused = config(wrong, &["status"], "").await;
        assert_eq!(refused.exit, 2, "{}", refused.text);
        assert!(refused.text.contains(why), "{}", refused.text);
        assert!(!refused.text.contains("sk-test"), "{}", refused.text);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_profile_of_a_model_service_is_set_shown_and_removed() {
    const KEY: &str = "sk-test-1111";
    let machine = Machine::new();
    let arguments = [
        ["provider", "set"],
        ["mine", "--protocol"],
        ["anthropic-messages", "--model"],
        ["test-model", "--context-tokens"],
        ["100000", "--output-tokens"],
        ["1000", "--url"],
    ];
    let arguments = arguments.concat();
    let set = async |url: &str, more: &[&str], input: &str| {
        let arguments = [&arguments[..], &[url], more].concat();
        machine.byok(&arguments, input).await
    };
    let service = "https://api.example";
    let missing = set(service, &[], "").await;
    assert_eq!(missing.exit, 2, "{}", missing.text);
    let made = set(service, &["--images"], KEY).await;
    assert_eq!(made.exit, 0, "{}", made.text);
    assert!(made.text.contains("sha256:"), "{}", made.text);
    let shown = machine.byok(&["provider", "list"], "").await;
    assert_eq!(shown.text, made.text);
    assert!(!made.text.contains(KEY));
    assert!(machine.stored()[0].contains(KEY));

    // The key does not follow to another service.
    let moved = set("https://other.example", &["--keep-key"], "").await;
    assert_eq!(moved.exit, 2, "{}", moved.text);
    let kept = set(service, &["--keep-key"], "").await;
    assert_eq!(kept.exit, 0, "{}", kept.text);
    assert!(!kept.text.contains("key store"), "{}", kept.text);
    assert!(machine.stored()[0].contains(KEY));

    let remove = ["provider", "remove", "mine"];
    let absent = machine.with_another_store(&remove, "").await;
    assert_eq!(absent.exit, 1, "{}", absent.text);
    // What another key store gets and loses again changes nothing here, and `set` says so.
    let here = machine.byok(&["provider", "list"], "").await;
    let other = [&arguments[..], &[service]].concat();
    let other = machine.with_another_store(&other, "sk-test-2222").await;
    assert_eq!(other.exit, 0, "{}", other.text);
    let keys = format!("{:?}", machine.path("keys"));
    assert!(other.text.contains(&keys), "{}", other.text);
    let removed = machine.with_another_store(&remove, "").await;
    assert_eq!(removed.exit, 0, "{}", removed.text);
    assert!(removed.text.contains(&keys), "{}", removed.text);
    let again = machine.with_another_store(&remove, "").await;
    assert_eq!(again.exit, 1, "{}", again.text);
    assert!(again.text.contains(&keys), "{}", again.text);
    let left = machine.byok(&["provider", "list"], "").await;
    assert_eq!(left.text, here.text);
    assert!(machine.stored()[0].contains(KEY));
    let removed = machine.byok(&remove, "").await;
    assert_eq!(removed.exit, 0, "{}", removed.text);
    assert_eq!(machine.stored(), Vec::<String>::new());
    assert_eq!(machine.byok(&["provider", "list"], "").await.text, "");
}

/// The shipped program. The other systems have no file for the keys, and there a test would write to
/// the key store of whoever runs it.
#[cfg(target_os = "linux")]
#[tokio::test(flavor = "multi_thread")]
async fn a_server_without_a_desktop_uses_only_the_file_that_the_operator_names() {
    use std::os::unix::fs::PermissionsExt as _;

    let (coordinator, machine) = (Coordinator::start().await, Machine::new());
    let private = fs::Permissions::from_mode(0o700);
    fs::set_permissions(machine.path("keys"), private).unwrap();
    let byok = || {
        let mut command = Command::new(env!("CARGO_BIN_EXE_byok"));
        command
            .env_clear()
            .env("HOME", machine.path(""))
            .env("XDG_RUNTIME_DIR", machine.path("no-bus"));
        command
    };
    let none = run(byok().arg("status"), "").await;
    assert_eq!(none.exit, 1, "{}", none.text);
    assert!(none.text.contains("--key-file"), "{}", none.text);

    let file = machine.path("keys/file");
    let code = coordinator.host.code("a").await;
    let pair = ["pair", &coordinator.server, "--product", PRODUCT];
    let paired = run(byok().args(pair).arg("--key-file").arg(&file), &code).await;
    assert_eq!(paired.exit, 0, "{}", paired.text);
    let status = run(byok().arg("status").arg("--key-file").arg(&file), "").await;
    assert_eq!(status.exit, 0, "{}", status.text);
}

#[tokio::test(flavor = "multi_thread")]
async fn web_search_is_configured_shown_and_cleared_without_leaking_keys() {
    const SEARCH_KEY: &str = "tvly-cli-test-1234";
    let machine = Machine::new();
    let set = machine
        .byok(
            &[
                "search",
                "tool",
                "--provider",
                "tavily",
                "--count",
                "4",
                "--direct",
            ],
            &format!("{SEARCH_KEY}\n"),
        )
        .await;
    assert_eq!(set.exit, 0, "{}", set.text);
    assert!(set.text.contains("tavily"), "{}", set.text);
    assert!(!set.text.contains(SEARCH_KEY), "{}", set.text);

    let status = machine.byok(&["search", "status"], "").await;
    assert_eq!(status.exit, 0, "{}", status.text);
    assert_eq!(status.text, set.text);
    let json_status = machine.byok(&["search", "status", "--json"], "").await;
    assert_eq!(json_status.exit, 0, "{}", json_status.text);
    assert!(
        !json_status.text.contains(SEARCH_KEY),
        "{}",
        json_status.text
    );

    let moved = machine
        .byok(
            &[
                "search",
                "tool",
                "--provider",
                "tavily",
                "--endpoint",
                "https://other.example/search",
                "--direct",
                "--keep-key",
            ],
            "",
        )
        .await;
    assert_eq!(moved.exit, 2, "{}", moved.text);

    let kept = machine
        .byok(
            &[
                "search",
                "tool",
                "--provider",
                "tavily",
                "--count",
                "6",
                "--direct",
                "--keep-key",
            ],
            "",
        )
        .await;
    assert_eq!(kept.exit, 0, "{}", kept.text);
    assert!(kept.text.contains("Count:    6"), "{}", kept.text);
    assert!(!kept.text.contains(SEARCH_KEY), "{}", kept.text);

    let index = fs::read_to_string(machine.path("root/web-search")).unwrap();
    assert!(!index.contains(SEARCH_KEY), "{index}");

    let cleared = machine.byok(&["search", "clear"], "").await;
    assert_eq!(cleared.exit, 0, "{}", cleared.text);
    assert_eq!(machine.stored(), Vec::<String>::new());
}
