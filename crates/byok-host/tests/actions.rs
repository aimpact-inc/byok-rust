//! An action that writes elsewhere, over a real store. Its answer gets lost, and the Host is
//! killed at every write.
#![allow(clippy::unwrap_used)]

mod support;

use async_trait::async_trait;
use byok_host::extensions::{
    Action, ActionDefinition, Actions, Asker, Call, Definition, Ending, GIVE_UP_MS, Nobody,
    Outcome, Progress, Registry, Request, StartError,
};
use byok_host::http::{Environment, Failure};
use byok_kernel::TenantId;
use byok_store::actions::{ActionChange, ActionStore, DueAction};
use byok_store::runs::{RowChange, RowCheck, RunStore, write_rows};
use byok_store::{SqliteStore, StoreError, Versioned};
use std::fs::{self, OpenOptions};
use std::future::pending;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU32, AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime};
use support::{START, TestClock};
use tempfile::TempDir;

const INPUT: &str = r#"{"text":"The quote is ready."}"#;

fn tenant() -> TenantId {
    TenantId::new("a").unwrap()
}

/// How the other system behaves.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Line {
    Good,
    /// It does the work and never answers.
    Mute,
}

/// Sends a message to another system, which is a file with one line for each message.
struct Send {
    system: PathBuf,
    line: Line,
    /// So many looks cannot reach the system.
    blind: AtomicU32,
    description: &'static str,
    stopping: Arc<Stopping>,
}

impl Send {
    fn sent(&self) -> Vec<String> {
        let sent = fs::read_to_string(&self.system).unwrap_or_default();
        sent.lines().map(Into::into).collect()
    }
}

#[async_trait]
impl Action for Send {
    fn definition(&self) -> ActionDefinition {
        ActionDefinition {
            about: Definition {
                name: "crm/send".into(),
                description: self.description.into(),
                input_schema: r#"{"type":"object"}"#.into(),
            },
            connector: None,
            repeatable: true,
            limit_ms: 1_000,
        }
    }

    fn check(&self, input: &str) -> Result<(), String> {
        let is_known = input.contains("text");
        is_known.then_some(()).ok_or_else(|| "no text".into())
    }

    async fn run(&self, call: Call<'_>) -> Outcome {
        let write = async {
            let mut system = OpenOptions::new();
            let system = system.create(true).append(true).open(&self.system);
            let line = format!("{} {} {}\n", call.tenant, call.id, call.input);
            // In one write, so that no kill leaves a part.
            system.unwrap().write_all(line.as_bytes()).unwrap();
        };
        self.stopping.around("system", write).await;
        if self.line == Line::Mute {
            pending::<()>().await;
        }
        let receipt = call.id.into();
        Outcome::Done { receipt }
    }

    async fn find(&self, call: Call<'_>) -> Outcome {
        let blind = |left: u32| left.checked_sub(1);
        if self.blind.try_update(SeqCst, SeqCst, blind).is_ok() {
            let why = "no connection".into();
            return Outcome::Unknown { why };
        }
        if self.sent().iter().any(|line| line.contains(call.id)) {
            let receipt = call.id.into();
            Outcome::Done { receipt }
        } else {
            // A file has no message on its way.
            let why = "it was not sent".into();
            Outcome::NotDone { why }
        }
    }
}

/// A card that shows how its action stands.
struct Cards {
    store: SqliteStore,
    /// So many ends cannot be written.
    failing: AtomicU32,
}

fn card(expected: Option<u64>, body: String) -> RowChange {
    RowChange {
        area: "cards".into(),
        key: "card-1".into(),
        expected,
        body,
        ..RowChange::default()
    }
}

impl Cards {
    fn new(store: SqliteStore) -> Self {
        let failing = 0.into();
        Self { store, failing }
    }

    async fn shown(&self) -> Option<Versioned<String>> {
        let row = self.store.load_row(&tenant(), "cards", "card-1").await;
        row.unwrap()
    }
}

#[async_trait]
impl Asker for Cards {
    async fn ended(
        &self,
        _: &TenantId,
        request: &Request,
        ending: &Ending,
    ) -> Result<Vec<RowChange>, StoreError> {
        assert_eq!(request.key, "card-1");
        let fails = |left: u32| left.checked_sub(1);
        if self.failing.try_update(SeqCst, SeqCst, fails).is_ok() {
            return Err(StoreError::Backend("no card".into()));
        }
        let shown = self.shown().await.unwrap();
        assert_eq!(shown.value, "acting", "it ends once");
        Ok(vec![card(Some(shown.revision), format!("{ending:?}"))])
    }
}

struct Host {
    actions: Actions,
    store: SqliteStore,
    clock: Arc<TestClock>,
    dir: TempDir,
}

impl Host {
    fn new(line: Line, blind: u32) -> Self {
        let dir = TempDir::new().unwrap();
        let store = SqliteStore::open(&dir.path().join("store")).unwrap();
        let clock = Arc::new(TestClock {
            now: START.into(),
            meanwhile: Mutex::default(),
            failures: Mutex::default(),
        });
        let actions = Actions {
            registry: Arc::default(),
            store: Arc::new(store.clone()),
            environment: clock.clone(),
            asker: Arc::new(Cards::new(store.clone())),
        };
        let mut host = Self {
            actions,
            store,
            clock,
            dir,
        };
        host.offer(line, blind, "Sends a message.");
        host
    }

    /// Another version of the product starts.
    fn offer(&mut self, line: Line, blind: u32, description: &'static str) {
        let mut registry = Registry::default();
        let send = Send {
            system: self.dir.path().join("system"),
            line,
            blind: blind.into(),
            description,
            stopping: Arc::default(),
        };
        registry.add_action(Box::new(send)).unwrap();
        self.actions.registry = Arc::new(registry);
    }

    fn sent(&self) -> usize {
        let sent = fs::read_to_string(self.dir.path().join("system"));
        sent.unwrap_or_default().lines().count()
    }

    async fn start(&self) -> Result<Progress, StartError> {
        let request = request(&self.actions.registry);
        self.actions
            .start(&tenant(), request, acting(), vec![])
            .await
    }

    async fn shown(&self) -> String {
        let shown = Cards::new(self.store.clone()).shown().await;
        shown.map_or(String::new(), |shown| shown.value)
    }

    /// Lets the time come at which there is something to do.
    async fn advance(&self) -> bool {
        let wake = self.actions.next_wake().await.unwrap();
        let Some(wake) = wake else { return false };
        self.clock.now.fetch_max(wake, SeqCst);
        assert!(self.actions.advance().await.unwrap().is_empty());
        true
    }
}

fn request(registry: &Registry) -> Request {
    let offered = registry.action("crm/send").unwrap();
    offered.check(INPUT).unwrap();
    Request {
        key: "card-1".into(),
        action: "crm/send".into(),
        contract: offered.contract().clone(),
        input: INPUT.into(),
        connection: None,
    }
}

fn acting() -> Vec<RowChange> {
    vec![card(None, "acting".into())]
}

#[tokio::test]
async fn an_action_whose_answer_was_lost_is_found_and_not_repeated() {
    let host = Host::new(Line::Mute, 0);
    let first = host.start().await.unwrap();
    let Progress::Ended(ending @ Ending::Done { .. }) = &first else {
        panic!("{first:?}")
    };
    assert_eq!(host.start().await.unwrap(), first);
    assert_eq!(host.sent(), 1);
    assert_eq!(host.shown().await, format!("{ending:?}"));
    assert!(!host.advance().await);

    let mut other = request(&host.actions.registry);
    other.input = r#"{"text":"Something else."}"#.into();
    let reused = host.actions.start(&tenant(), other, vec![], vec![]).await;
    assert!(matches!(reused, Err(StartError::KeyReused)), "{reused:?}");
}

#[tokio::test]
async fn the_reason_of_the_one_who_sent_it_stands_before_that_of_a_look_at_the_same_moment() {
    for (blind, ends) in [(0, true), (u32::MAX, false)] {
        let host = Host::new(Line::Mute, blind);
        let (clock, actions) = (host.clock.clone(), host.actions.clone());
        let look = Box::pin(async move {
            let wake = actions.next_wake().await.unwrap().unwrap();
            clock.now.store(wake, SeqCst);
            assert!(actions.advance().await.unwrap().is_empty());
        });
        *host.clock.meanwhile.lock().unwrap() = Some((usize::MAX, look));
        let progress = host.start().await.unwrap();
        assert_eq!(matches!(progress, Progress::Ended(_)), ends);
        let stored = host.store.load_action(&tenant(), "card-1").await;
        let stored = stored.unwrap().unwrap().value;
        assert!(
            stored.contains(r#""unclear":"it ran out of time""#),
            "{stored}"
        );
        assert_eq!(host.sent(), 1);
    }
}

#[tokio::test]
async fn an_unknown_end_stays_open_until_a_look_finds_it() {
    let host = Host::new(Line::Mute, 3);
    for _ in 0..2 {
        assert_eq!(host.start().await.unwrap(), Progress::Open);
    }
    assert_eq!(host.shown().await, "acting");
    let mut looks = 0;
    while host.advance().await {
        looks += 1;
    }
    assert_eq!((looks, host.sent()), (3, 1));
    assert!(host.shown().await.starts_with("Done"));
}

#[tokio::test]
async fn an_end_that_nobody_finds_out_is_unknown_and_not_repeated() {
    let host = Host::new(Line::Mute, u32::MAX);
    host.start().await.unwrap();
    let mut looks = 0;
    while host.advance().await {
        looks += 1;
    }
    assert!((20..50).contains(&looks), "{looks}");
    assert!(host.clock.now() >= START + GIVE_UP_MS);
    assert_eq!(host.shown().await, "Unknown");
    let ended = Progress::Ended(Ending::Unknown);
    assert_eq!(host.start().await.unwrap(), ended);
    assert_eq!(host.sent(), 1);
}

#[tokio::test]
async fn a_host_that_was_away_looks_more_than_once_before_it_gives_up() {
    let host = Host::new(Line::Mute, 9);
    host.start().await.unwrap();
    host.clock.now.fetch_add(3 * GIVE_UP_MS, SeqCst);
    // One look came with the start. The network is not there yet for the next eight.
    for _ in 0..8 {
        assert!(host.advance().await);
        assert_eq!(host.shown().await, "acting");
    }
    assert!(host.advance().await);
    assert!(host.shown().await.starts_with("Done"));

    let host = Host::new(Line::Mute, u32::MAX);
    host.start().await.unwrap();
    host.clock.now.fetch_add(3 * GIVE_UP_MS, SeqCst);
    let mut looks = 0;
    while host.advance().await {
        looks += 1;
    }
    assert_eq!((looks, host.shown().await.as_str()), (10, "Unknown"));
}

#[tokio::test]
async fn a_host_that_always_looks_late_gives_up_too() {
    let host = Host::new(Line::Mute, u32::MAX);
    host.start().await.unwrap();
    let mut looks = 1;
    while let Some(wake) = host.actions.next_wake().await.unwrap() {
        host.clock.now.store(wake + 11 * 60_000, SeqCst);
        assert!(host.actions.advance().await.unwrap().is_empty());
        looks += 1;
        assert!(looks <= 150, "it never gives up");
    }
    assert!(host.clock.now() >= START + GIVE_UP_MS);
    assert_eq!(host.shown().await, "Unknown");
}

#[tokio::test]
async fn a_receipt_is_kept_while_its_asker_fails() {
    let mut host = Host::new(Line::Good, 0);
    host.actions.asker = Arc::new(Cards {
        store: host.store.clone(),
        failing: 3.into(),
    });
    let failed = host.start().await.unwrap_err();
    assert_eq!(failed.to_string(), "no card");
    let known = host.start().await.unwrap();
    assert!(matches!(known, Progress::Ended(Ending::Done { .. })));
    // Nobody could look any more, and nobody has to.
    host.actions.registry = Arc::default();
    for _ in 0..2 {
        let wake = host.actions.next_wake().await.unwrap().unwrap();
        assert!(wake > host.clock.now());
        host.clock.now.store(wake, SeqCst);
        let failed = host.actions.advance().await.unwrap();
        assert_eq!(failed.len(), 1);
        assert_eq!(host.shown().await, "acting");
    }
    assert!(host.advance().await);
    assert!(host.shown().await.starts_with("Done"));
    assert!(!host.advance().await);
    assert_eq!(host.sent(), 1);
    assert!(host.clock.failures.lock().unwrap().is_empty());
}

#[tokio::test]
async fn an_approval_holds_only_for_what_was_approved() {
    let mut host = Host::new(Line::Mute, 1);
    let approved = request(&host.actions.registry);
    host.offer(Line::Mute, 1, "Sends a message to everybody.");
    let started = host
        .actions
        .start(&tenant(), approved, acting(), vec![])
        .await;
    assert!(matches!(started, Err(StartError::ContractChanged)));
    let mut gone = request(&host.actions.registry);
    gone.action = "crm/gone".into();
    let started = host.actions.start(&tenant(), gone, acting(), vec![]).await;
    assert!(matches!(started, Err(StartError::NotOffered(_))));
    assert_eq!((host.sent(), host.shown().await), (0, String::new()));

    // What was started before the product changed still gets its receipt.
    assert_eq!(host.start().await.unwrap(), Progress::Open);
    host.actions.registry = Arc::default();
    assert!(host.advance().await);
    assert_eq!(host.shown().await, "acting");
    host.offer(Line::Good, 0, "Sends a message to nobody.");
    assert!(host.advance().await);
    assert!(host.shown().await.starts_with("Done"));
    assert_eq!(host.sent(), 1);
}

#[tokio::test]
async fn an_asker_that_changed_its_mind_sends_nothing() {
    let host = Host::new(Line::Good, 0);
    let rows = vec![card(Some(1), "acting".into())];
    let request = request(&host.actions.registry);
    let started = host.actions.start(&tenant(), request, rows, vec![]).await;
    assert!(matches!(
        started,
        Err(StartError::Store(StoreError::Conflict))
    ));
    assert_eq!(host.sent(), 0);
}

#[tokio::test]
async fn a_rule_that_was_taken_back_starts_nothing() {
    let host = Host::new(Line::Good, 0);
    let write = async |expected, body: &str| {
        let rule = RowChange {
            key: "rule".into(),
            ..card(expected, body.into())
        };
        let written = write_rows(&host.store, &tenant(), vec![], vec![rule]).await;
        written.unwrap();
    };
    let start = async |revision| {
        let rule = RowCheck {
            area: "cards".into(),
            key: "rule".into(),
            revision,
        };
        let (tenant, request) = (tenant(), request(&host.actions.registry));
        let started = host.actions.start(&tenant, request, acting(), vec![rule]);
        started.await
    };
    write(None, "allowed").await;
    write(Some(1), "taken back").await;
    let refused = start(1).await;
    assert!(matches!(
        refused,
        Err(StartError::Store(StoreError::Conflict))
    ));
    assert_eq!((host.sent(), host.shown().await), (0, String::new()));

    write(Some(2), "allowed again").await;
    let ended = start(3).await.unwrap();
    assert!(matches!(ended, Progress::Ended(Ending::Done { .. })));
    // It has started, so what became of the rule since then does not matter.
    write(Some(3), "taken back").await;
    assert_eq!(start(3).await.unwrap(), ended);
    assert_eq!(host.sent(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_requests_send_once() {
    let mut host = Host::new(Line::Good, 0);
    host.actions.asker = Arc::new(Nobody);
    let start = |_| {
        let (actions, request) = (host.actions.clone(), request(&host.actions.registry));
        tokio::spawn(async move { actions.start(&tenant(), request, vec![], vec![]).await })
    };
    let starts: Vec<_> = (0..8).map(start).collect();
    for start in starts {
        start.await.unwrap().unwrap();
    }
    assert_eq!(host.sent(), 1);
    let ended = host.start().await.unwrap();
    assert!(matches!(ended, Progress::Ended(Ending::Done { .. })));
}

#[test]
fn an_action_that_cannot_work_is_not_registered() {
    struct Bad(&'static str, &'static str, u64);
    #[async_trait]
    impl Action for Bad {
        fn definition(&self) -> ActionDefinition {
            ActionDefinition {
                about: Definition {
                    name: self.0.into(),
                    description: String::new(),
                    input_schema: self.1.into(),
                },
                connector: None,
                repeatable: false,
                limit_ms: self.2,
            }
        }
        fn check(&self, _: &str) -> Result<(), String> {
            Ok(())
        }
        async fn run(&self, _: Call<'_>) -> Outcome {
            unreachable!()
        }
        async fn find(&self, _: Call<'_>) -> Outcome {
            unreachable!()
        }
    }
    let object = r#"{"type":"object"}"#;
    let mut registry = Registry::default();
    registry
        .add_action(Box::new(Bad("a", object, 1_000)))
        .unwrap();
    for bad in [
        Bad("a", object, 1_000),
        Bad("", object, 1_000),
        Bad("b", "{}", 1_000),
        Bad("b", object, 999),
        Bad("b", object, 900_001),
    ] {
        assert!(registry.add_action(Box::new(bad)).is_err());
    }
}

// --- Kills --------------------------------------------------------------------------------------

const STAGE: &str = "ACTIONS_STAGE";
const MUTE: &str = "ACTIONS_MUTE";
/// Where the Host stops for its killer: what it writes, the number of that, and `before` or
/// `after`.
const POINT: &str = "ACTIONS_POINT";
const KINDS: [&str; 2] = ["store", "system"];

/// Stops for ever at one point. Nothing that depends on it can follow then.
#[derive(Default)]
struct Stopping {
    /// The point, and the file that says that it was reached.
    point: Option<(String, PathBuf)>,
    counts: [AtomicUsize; KINDS.len()],
}

impl Stopping {
    async fn around<T>(&self, kind: &str, write: impl Future<Output = T>) -> T {
        let index = KINDS.iter().position(|known| *known == kind).unwrap();
        let count = self.counts[index].fetch_add(1, SeqCst) + 1;
        self.at(&format!("{kind} {count} before"));
        let done = write.await;
        self.at(&format!("{kind} {count} after"));
        done
    }

    fn at(&self, reached: &str) {
        if let Some((point, stopped)) = &self.point
            && point == reached
        {
            fs::write(stopped, "").unwrap();
            // The thread, because the action is dropped when its time is over.
            loop {
                std::thread::park();
            }
        }
    }
}

struct Stored {
    store: SqliteStore,
    stopping: Arc<Stopping>,
}

#[async_trait]
impl ActionStore for Stored {
    async fn load_action(
        &self,
        tenant: &TenantId,
        key: &str,
    ) -> Result<Option<Versioned<String>>, StoreError> {
        self.store.load_action(tenant, key).await
    }

    async fn commit_action(
        &self,
        tenant: &TenantId,
        change: ActionChange,
    ) -> Result<(), StoreError> {
        let commit = self.store.commit_action(tenant, change);
        self.stopping.around("store", commit).await
    }

    async fn due_actions(
        &self,
        now: u64,
        after: Option<&DueAction>,
        limit: u32,
    ) -> Result<Vec<DueAction>, StoreError> {
        self.store.due_actions(now, after, limit).await
    }

    async fn next_action(&self) -> Result<Option<u64>, StoreError> {
        self.store.next_action().await
    }
}

struct RealTime;

#[async_trait]
impl Environment for RealTime {
    fn now(&self) -> u64 {
        let now = SystemTime::now().duration_since(SystemTime::UNIX_EPOCH);
        now.unwrap().as_millis() as u64
    }

    fn fill_random(&self, _: &mut [u8]) {
        unreachable!("an action has no secret")
    }

    async fn sleep(&self, at_most: u64) {
        tokio::time::sleep(Duration::from_millis(at_most)).await;
    }

    fn failed(&self, failure: &Failure) {
        eprintln!("{failure}");
    }
}

/// The Host that is killed. The product repeats its request after every start, and then the Host
/// looks for what is still open.
#[tokio::test]
async fn host() {
    let Some(stage) = std::env::var_os(STAGE).map(PathBuf::from) else {
        return;
    };
    let point = std::env::var(POINT).ok();
    let stopping = Arc::new(Stopping {
        point: point.map(|point| (point, stage.join("stopped"))),
        ..Stopping::default()
    });
    let mute = std::env::var_os(MUTE).is_some();
    let send = Send {
        system: stage.join("system"),
        line: if mute { Line::Mute } else { Line::Good },
        blind: 0.into(),
        description: "Sends a message.",
        stopping: stopping.clone(),
    };
    let mut registry = Registry::default();
    registry.add_action(Box::new(send)).unwrap();
    let store = SqliteStore::open(&stage.join("store")).unwrap();
    let request = request(&registry);
    let actions = Actions {
        registry: Arc::new(registry),
        store: Arc::new(Stored {
            store: store.clone(),
            stopping,
        }),
        environment: Arc::new(RealTime),
        asker: Arc::new(Cards::new(store)),
    };
    let started = actions.start(&tenant(), request, acting(), vec![]).await;
    started.unwrap();
    while actions.next_wake().await.unwrap().is_some() {
        assert!(actions.advance().await.unwrap().is_empty());
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Runs a Host until it stops at the point, and kills it there. Returns whether it came there.
fn run(stage: &Path, mute: bool, point: Option<&str>) -> bool {
    let mut command = Command::new(std::env::current_exe().unwrap());
    command
        .args(["host", "--exact", "--nocapture"])
        .env(STAGE, stage)
        .stdin(Stdio::null())
        .stdout(Stdio::null());
    if mute {
        command.env(MUTE, "");
    }
    if let Some(point) = point {
        command.env(POINT, point);
    }
    let mut host = command.spawn().unwrap();
    let stopped = stage.join("stopped");
    let deadline = Instant::now() + Duration::from_secs(300);
    while !stopped.exists() && host.try_wait().unwrap().is_none() {
        if Instant::now() > deadline {
            host.kill().unwrap();
            panic!("{point:?}: the Host hangs");
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    // Nothing happens to one that has exited.
    let _ = host.kill();
    let status = host.wait().unwrap();
    if !stopped.exists() {
        assert!(status.success(), "{point:?}: {status}");
        return false;
    }
    fs::remove_file(stopped).unwrap();
    true
}

/// Kills a Host at every point, and lets the next one finish. `first` is where an earlier Host was
/// killed already.
async fn kill_everywhere(mute: bool, first: Option<&str>) -> Vec<String> {
    let mut points = Vec::new();
    for kind in KINDS {
        'counts: for count in 1.. {
            for moment in ["before", "after"] {
                let directory = TempDir::new().unwrap();
                let stage = directory.path();
                if let Some(first) = first {
                    assert!(run(stage, mute, Some(first)));
                }
                let point = format!("{kind} {count} {moment}");
                if !run(stage, mute, Some(&point)) {
                    break 'counts;
                }
                assert!(!run(stage, mute, None));
                let ending = check(stage).await;
                eprintln!("{first:?}, {point}: {ending}");
                points.push(point);
            }
        }
    }
    points
}

/// The card and the receipt say the same, and it is what the other system says.
async fn check(stage: &Path) -> String {
    let store = SqliteStore::open(&stage.join("store")).unwrap();
    let shown = Cards::new(store.clone()).shown().await.unwrap().value;
    let stored = store.load_action(&tenant(), "card-1").await;
    let stored = stored.unwrap().unwrap().value;
    let sent = fs::read_to_string(stage.join("system")).unwrap_or_default();
    let sent: Vec<&str> = sent.lines().collect();
    match sent[..] {
        [] => {
            assert!(shown.starts_with("NotDone"), "{shown}");
            assert!(stored.contains("not_done"), "{stored}");
        }
        [line] => {
            let id = line.split(' ').nth(1).unwrap();
            let done = Ending::Done { receipt: id.into() };
            assert_eq!(shown, format!("{done:?}"));
            assert!(stored.contains(id), "{stored}");
        }
        _ => panic!("sent more than once: {sent:?}"),
    }
    shown
}

#[tokio::test]
async fn a_host_that_is_killed_at_any_write_sends_once_and_keeps_the_receipt() {
    let all = [
        "store 1 before",
        "store 1 after",
        "store 2 before",
        "store 2 after",
        "system 1 before",
        "system 1 after",
    ];
    assert_eq!(kill_everywhere(false, None).await, all);
    assert_eq!(kill_everywhere(true, None).await, all);
}

#[tokio::test]
async fn a_host_that_is_killed_again_while_it_recovers_sends_once() {
    // The message is out and its receipt is lost. All that is left to write is the receipt.
    let points = kill_everywhere(false, Some("system 1 after")).await;
    assert_eq!(points, ["store 1 before", "store 1 after"]);
}
