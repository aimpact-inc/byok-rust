//! Two Host processes on one Postgres database, under load, while one of them is killed again and
//! again. Needs the server that the tests of `byok-store` describe:
//! `BYOK_POSTGRES_URL=postgresql://postgres@127.0.0.1:5433/postgres cargo test --package byok-host
//! --test two_hosts -- --ignored`.
//! Set `BYOK_TEST_WORKERD` to a workerd executable to drive the same test through a local Worker.
#![allow(clippy::unwrap_used)]

mod support;

use async_trait::async_trait;
use byok_host::http::{Environment, Failure, Results, Settings};
use byok_host::runs::Runs;
use byok_kernel::run::{Conclusion, Home, Retry};
use byok_kernel::{AttemptId, Digest, TenantId};
use byok_store::runs::RunError;
use byok_store::{FileBlobs, PostgresStore, StoreError};
use serde_json::{Value, json};
use std::collections::BTreeSet;
use std::fs;
use std::io::Read as _;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use support::server::{Machine, serve};
use support::{BLOBS, Device, Host, attempt, message, offer_payload, run_id, tenant, work};
use tempfile::TempDir;
use tokio::io::{AsyncBufReadExt as _, AsyncReadExt as _, AsyncWriteExt as _, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinSet;
use tokio_postgres::{Config, NoTls};

const DEVICES: usize = 4;
const RUNS: usize = 60;
/// The runs of one device wait in so many queues.
const AGENTS: usize = 5;

const DATABASE: &str = "BYOK_TEST_HOST_DATABASE";
const STAGE: &str = "BYOK_TEST_HOST_STAGE";
const ADDRESS: &str = "BYOK_TEST_HOST_ADDRESS";

/// The contents of the results, in a directory that the Hosts share.
struct Files(PathBuf);

impl Files {
    fn path(&self, attempt: &AttemptId, digest: &Digest) -> PathBuf {
        self.0.join(format!("{attempt}-{}", digest.as_str()))
    }
}

#[async_trait]
impl Results for Files {
    async fn keep(
        &self,
        _: &TenantId,
        attempt: &AttemptId,
        digest: &Digest,
        payload: &str,
    ) -> Result<(), Failure> {
        static NUMBER: AtomicUsize = AtomicUsize::new(0);
        let number = NUMBER.fetch_add(1, SeqCst);
        let part = self.0.join(format!("part-{}-{number}", std::process::id()));
        fs::write(&part, payload)?;
        fs::rename(part, self.path(attempt, digest))?;
        Ok(())
    }
}

/// An error is no reason to stop, because the device asks again.
struct Loaded;

#[async_trait]
impl Environment for Loaded {
    fn now(&self) -> u64 {
        Machine.now()
    }

    fn fill_random(&self, bytes: &mut [u8]) {
        Machine.fill_random(bytes);
    }

    async fn sleep(&self, at_most: u64) {
        Machine.sleep(at_most).await;
    }

    fn failed(&self, failure: &Failure) {
        eprintln!("a Host failed: {failure}");
    }
}

async fn host(url: &str, stage: &Path) -> Host {
    let store = PostgresStore::connect(url, NoTls, 8).await.unwrap();
    let mut host = Host::new();
    let blobs = FileBlobs::open(&host.dir.path().join("no-blobs"), BLOBS).unwrap();
    host.app.runs = Runs::alone(Arc::new(store), Arc::new(blobs));
    host.app.results = Arc::new(Files(stage.join("results")));
    host.app.environment = Arc::new(Loaded);
    host.app.settings = Settings {
        access_token_seconds: 3_600,
        hold_ms: 1_000,
        ..Settings::default()
    };
    host
}

/// Answers on a new port.
async fn open(host: &Host) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    let app = host.app.clone();
    tokio::spawn(serve(
        listener,
        app,
        Arc::default(),
        Arc::default(),
        Arc::default(),
        Arc::default(),
    ));
    address
}

fn run_name(device: usize, number: usize) -> String {
    format!("{device}-{number}")
}

/// Every Host submits every run, as a product does that repeats a request.
async fn submit_all(host: &Host, stage: &Path) {
    let devices = fs::read_to_string(stage.join("devices")).unwrap();
    let mut submitting = JoinSet::new();
    for (device, id) in devices.lines().enumerate() {
        let (runs, id) = (host.app.runs.clone(), id.to_owned());
        submitting.spawn(async move {
            for number in 0..RUNS {
                let mut offer = offer_payload(&format!("agent-{}", number % AGENTS));
                offer["target"] = json!({ "lane": "auto" });
                loop {
                    let name = run_name(device, number);
                    let work = work(&name, &id, &offer, Home::Writer, Retry::default());
                    match runs.submit(&tenant("a"), work, Machine.now()).await {
                        Ok(_) => break,
                        Err(RunError::Store(StoreError::Conflict | StoreError::Uncertain(_))) => {}
                        Err(error) => panic!("{error:?}"),
                    }
                }
            }
        });
    }
    submitting.join_all().await;
}

/// The Host of the next test that gets killed. Alone it does nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs BYOK_POSTGRES_URL"]
async fn another_host() {
    let Ok(url) = std::env::var(DATABASE) else {
        return;
    };
    // It ends with the test, whatever becomes of that one.
    std::thread::spawn(|| {
        _ = std::io::stdin().read(&mut [0]);
        std::process::exit(0);
    });
    let stage = PathBuf::from(std::env::var_os(STAGE).unwrap());
    let host = host(&url, &stage).await;
    let part = stage.join("address");
    fs::write(&part, open(&host).await).unwrap();
    fs::rename(part, std::env::var_os(ADDRESS).unwrap()).unwrap();
    submit_all(&host, &stage).await;
    std::future::pending::<()>().await;
}

async fn start_another(url: &str, stage: &Path, number: usize) -> (Child, String) {
    let file = stage.join(format!("address-{number}"));
    let mut process = Command::new(std::env::current_exe().unwrap())
        .args(["another_host", "--exact", "--ignored", "--nocapture"])
        .env(DATABASE, url)
        .env(STAGE, stage)
        .env(ADDRESS, &file)
        // A killed one leaves its files behind.
        .env("TMPDIR", stage)
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .spawn()
        .unwrap();
    loop {
        if let Ok(address) = fs::read_to_string(&file) {
            return (process, address);
        }
        assert!(process.try_wait().unwrap().is_none(), "it ended");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// The addressed socket belongs to workerd when testing the forwarder. Keep its process
/// alive as long as the test can send requests to it.
struct Endpoint {
    address: String,
    worker: Option<tokio::process::Child>,
}

impl Endpoint {
    async fn open(native: String) -> Self {
        let Some(workerd) = std::env::var_os("BYOK_TEST_WORKERD") else {
            return Self {
                address: native,
                worker: None,
            };
        };
        let config =
            Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/salesko-forwarder.capnp");
        let mut worker = tokio::process::Command::new(workerd)
            .arg("serve")
            .args(["--control-fd", "1", "--external-addr"])
            .arg(format!("native={native}"))
            .arg(config)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let mut ready = String::new();
        tokio::time::timeout(
            Duration::from_secs(10),
            BufReader::new(worker.stdout.take().unwrap()).read_line(&mut ready),
        )
        .await
        .expect("workerd must announce its socket")
        .unwrap();
        let socket: Value = serde_json::from_str(&ready).expect("workerd socket announcement");
        assert_eq!(socket["event"], "listen");
        assert_eq!(socket["socket"], "front");
        let port = socket["port"].as_u64().and_then(|n| u16::try_from(n).ok());
        let port = port.filter(|&port| port > 0).expect("workerd port");
        Self {
            address: format!("127.0.0.1:{port}"),
            worker: Some(worker),
        }
    }
}

/// The way of the devices to the two Hosts.
struct Network {
    addresses: [Mutex<String>; 2],
    /// Requests without an answer yet.
    open: [AtomicUsize; 2],
    lost: AtomicUsize,
    failed: AtomicUsize,
    ended: AtomicUsize,
}

impl Network {
    /// Asks one Host after the other until one answers, as a device does.
    async fn ask(&self, first: usize, device: &Device, line: &str, body: &str) -> Value {
        for host in [first, 1 - first].into_iter().cycle() {
            let address = self.addresses[host].lock().unwrap().clone();
            self.open[host].fetch_add(1, SeqCst);
            let answer = exchange(&address, device, line, body).await;
            self.open[host].fetch_sub(1, SeqCst);
            match answer {
                Ok(answer) if answer.starts_with("HTTP/1.1 200 ") => {
                    let (_, body) = answer.split_once("\r\n\r\n").unwrap();
                    if let Ok(body) = serde_json::from_str(body) {
                        return body;
                    }
                    self.lost.fetch_add(1, SeqCst);
                }
                Ok(answer) if answer.is_empty() => _ = self.lost.fetch_add(1, SeqCst),
                Ok(answer) => {
                    let failed = ["HTTP/1.1 500 ", "HTTP/1.1 502 ", "HTTP/1.1 503 "];
                    let failed = failed.iter().any(|status| answer.starts_with(status));
                    assert!(failed, "{line}: {answer}");
                    self.failed.fetch_add(1, SeqCst);
                }
                Err(_) => {}
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        unreachable!("the cycle has no end")
    }

    /// What became of one message, with the reason.
    async fn report(&self, first: usize, device: &Device, message: Value) -> String {
        let body = json!({ "messages": [message] }).to_string();
        let answer = self.ask(first, device, "POST /byok/messages", &body).await;
        let outcome = &answer["outcomes"][0];
        let reason = outcome["reason"].as_str().unwrap_or("-");
        format!("{} {reason}", outcome["outcome"].as_str().unwrap())
    }
}

/// The whole answer, or less when the Host was killed.
async fn exchange(
    address: &str,
    device: &Device,
    line: &str,
    body: &str,
) -> std::io::Result<String> {
    let mut stream = TcpStream::connect(address).await?;
    let request = format!(
        "{line} HTTP/1.1\r\nHost: {address}\r\nAuthorization: Bearer {}\r\n\
         Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
        device.token,
        body.len(),
    );
    let mut answer = String::new();
    // After an error the answer is as far as it came.
    if stream.write_all(request.as_bytes()).await.is_ok() {
        _ = stream.read_to_string(&mut answer).await;
    }
    Ok(answer)
}

/// Which of two messages the Hosts took. They took one and refused the other.
fn taken(outcomes: [String; 2]) -> usize {
    let taken = outcomes
        .each_ref()
        .map(|outcome| ["accepted -", "duplicate -"].contains(&outcome.as_str()));
    let refused = |outcome: &str| outcome.starts_with("rejected ");
    match taken {
        [true, false] if refused(&outcomes[1]) => 0,
        [false, true] if refused(&outcomes[0]) => 1,
        _ => panic!("{outcomes:?}"),
    }
}

/// Two runtimes of the device claim the task at once, each at another Host. The winner then says
/// two different things at once. Returns what the Hosts took.
async fn execute(network: Arc<Network>, device: Arc<Device>, offer: Value) -> (String, String) {
    let task = offer["task_id"].as_str().unwrap();
    let agent = &offer["payload"]["agentRef"];
    let runtimes = ["pi", "codex"];
    let claim = |number: usize| {
        let runtime = json!({ "id": runtimes[number] });
        let payload = json!({ "deviceId": device.id, "agentRef": agent, "executor": runtime });
        message(1 + number as u8, "task.claim", task, payload)
    };
    let (first, second) = tokio::join!(
        network.report(0, &device, claim(0)),
        network.report(1, &device, claim(1)),
    );
    let runtime = json!({ "id": runtimes[taken([first, second])] });
    let summaries = ["one", "two"];
    let complete = |number: usize| {
        let payload = json!({
            "summary": summaries[number], "sessionRef": "session",
            "agentRef": agent, "executor": runtime,
        });
        message(3 + number as u8, "task.complete", task, payload)
    };
    let (first, second) = tokio::join!(
        network.report(0, &device, complete(0)),
        network.report(1, &device, complete(1)),
    );
    let summary = summaries[taken([first, second])];
    network.ended.fetch_add(1, SeqCst);
    (task.to_owned(), summary.to_owned())
}

/// Reads all messages, and does the work of each at once.
async fn live(network: Arc<Network>, device: Arc<Device>) -> Vec<(String, String)> {
    let mut offered = BTreeSet::new();
    let mut working = JoinSet::new();
    let mut host = 0;
    while offered.len() < RUNS {
        let line = format!("GET /byok/events?cursor={}", offered.len());
        let page = network.ask(host, &device, &line, "").await;
        host = 1 - host;
        for offer in page["events"].as_array().unwrap() {
            assert_eq!(offer["type"], "task.offer");
            assert!(offered.insert(offer["task_id"].to_string()), "{offer}");
            assert_eq!(offer["seq"], offered.len());
            working.spawn(execute(network.clone(), device.clone(), offer.clone()));
        }
    }
    working.join_all().await
}

async fn database() -> String {
    let server = std::env::var("BYOK_POSTGRES_URL").expect("BYOK_POSTGRES_URL names a server");
    let config: Config = server.parse().unwrap();
    let (control, connection) = config.connect(NoTls).await.unwrap();
    tokio::spawn(connection);
    let name = "byok_test_two_hosts";
    let drop = format!("DROP DATABASE IF EXISTS {name} WITH (FORCE)");
    control.execute(&drop, &[]).await.unwrap();
    let create = format!("CREATE DATABASE {name}");
    control.execute(&create, &[]).await.unwrap();
    let end = server.rfind('/').expect("the URL ends with /<database>");
    format!("{}/{name}?sslmode=disable", &server[..end])
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs BYOK_POSTGRES_URL"]
async fn a_host_that_is_killed_under_load_loses_nothing_and_repeats_nothing() {
    let stage = TempDir::new().unwrap();
    let stage = stage.path();
    fs::create_dir(stage.join("results")).unwrap();
    let url = database().await;
    let host = host(&url, stage).await;
    let mut devices = Vec::new();
    for seed in 1..=DEVICES {
        devices.push(Arc::new(host.pair("a", seed as u8).await));
    }
    let ids: Vec<_> = devices.iter().map(|device| device.id.as_str()).collect();
    fs::write(stage.join("devices"), ids.join("\n")).unwrap();

    let (mut other, address) = start_another(&url, stage, 0).await;
    let first = Endpoint::open(open(&host).await).await;
    let mut second = Endpoint::open(address).await;
    let network = Arc::new(Network {
        addresses: [first.address.clone().into(), second.address.clone().into()],
        open: Default::default(),
        lost: Default::default(),
        failed: Default::default(),
        ended: Default::default(),
    });
    let mut living = JoinSet::new();
    for device in &devices {
        living.spawn(live(network.clone(), device.clone()));
    }
    let killing = async {
        submit_all(&host, stage).await;
        let mut kills = 0;
        // Not while only the polls wait at it.
        let busy = || network.open[1].load(SeqCst) > DEVICES;
        'kills: loop {
            while network.ended.load(SeqCst) < (kills + 1) * DEVICES * RUNS / 4 || !busy() {
                if network.ended.load(SeqCst) == DEVICES * RUNS {
                    break 'kills;
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            kills += 1;
            other.kill().unwrap();
            other.wait().unwrap();
            let address;
            (other, address) = start_another(&url, stage, kills).await;
            second = Endpoint::open(address).await;
            *network.addresses[1].lock().unwrap() = second.address.clone();
        }
        (kills, living.join_all().await)
    };
    let taken = tokio::time::timeout(Duration::from_secs(120), killing).await;
    let (kills, taken) = taken.unwrap_or_else(|_| panic!("{} ended", network.ended.load(SeqCst)));
    other.kill().unwrap();
    other.wait().unwrap();

    let results = Files(stage.join("results"));
    let store = host.app.runs.store();
    let tasks: BTreeSet<_> = taken.iter().flatten().map(|(task, _)| task).collect();
    assert_eq!(tasks.len(), DEVICES * RUNS);
    for (task, summary) in taken.iter().flatten() {
        let run = task.strip_suffix(".1").expect("one attempt was enough");
        let ended = store.load_run(&tenant("a"), &run_id(run)).await.unwrap();
        let ended = ended.unwrap();
        let Some(Conclusion::Completed { result }) = ended.conclusion() else {
            panic!("{ended:?}");
        };
        let content = fs::read_to_string(results.path(&attempt(task), result)).unwrap();
        let content: Value = serde_json::from_str(&content).unwrap();
        assert_eq!(content["summary"], summary.as_str(), "{task}");
    }
    for device in &devices {
        let id = byok_kernel::InstallationId::new(device.id.as_str()).unwrap();
        let sent = store.deliveries(&tenant("a"), &id, 0, 1_000).await;
        assert_eq!(sent.unwrap().len(), RUNS);
    }
    assert!(kills > 0, "it was too fast for this test");
    eprintln!(
        "{} tasks over {}, {kills} Hosts killed, {} answers lost, {} requests failed",
        tasks.len(),
        if first.worker.is_some() {
            "workerd"
        } else {
            "direct HTTP"
        },
        network.lost.load(SeqCst),
        network.failed.load(SeqCst)
    );
}
