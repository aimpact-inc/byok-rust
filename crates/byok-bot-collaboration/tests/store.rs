//! Bots in a real SQLite file: what a kill leaves, what a command costs, and who wins a race.
#![allow(clippy::unwrap_used)]

#[path = "../../byok-store/tests/contract/register.rs"]
mod register;

use byok_bot_collaboration::rules::*;
use byok_bot_collaboration::store::{
    Bots, Call, Error, Find, Heard, Intent, Request, Start, Started,
};
use byok_bot_collaboration::{BotId, PersonId, ThreadId, TurnId};
use byok_kernel::attempt::{self, Message as Mail, Report as Told};
use byok_kernel::run::{self, Home, Retry, Submission};
use byok_kernel::{AgentId, AttemptId, Digest, Executor, InstallationId, RunId, TenantId};
use byok_store::runs::{RowCheck, RunStore, Step};
use byok_store::testing::{self, Meter, Work, dump};
use byok_store::{AttemptStore, SqliteStore};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use tempfile::TempDir;
use tokio::task::JoinSet;

const FILE: &str = "byok.sqlite";
const WAIT: u64 = 1_000;

fn tenant() -> TenantId {
    TenantId::new("tenant").unwrap()
}

fn device() -> InstallationId {
    InstallationId::new("device").unwrap()
}

fn bot() -> BotId {
    BotId::new("bot").unwrap()
}

fn thread(id: &str) -> ThreadId {
    ThreadId::new(id).unwrap()
}

fn turn(id: &str) -> TurnId {
    TurnId::new(id).unwrap()
}

fn run_id(id: &str) -> RunId {
    RunId::new(id).unwrap()
}

/// None of these tests is about a loss of power, so the disk may be slow.
async fn open(path: &Path) -> (Arc<SqliteStore>, Bots) {
    let store = Arc::new(SqliteStore::open(path).unwrap());
    testing::relax(&store);
    register::register(&*store, &tenant(), &device()).await;
    (store.clone(), Bots::new(store))
}

/// One thing that a Host does. Each of them commits once.
#[derive(Clone, Debug)]
enum Do {
    Call(Option<&'static str>, Intent),
    Start(Start),
    Report(&'static str, attempt::Command, Option<Heard>),
    Execute(&'static str, run::Command),
    /// Notes that the oldest effect was carried out.
    Done,
}

fn create() -> Do {
    let (bot, main, title) = (bot(), thread("main"), Title::new("Main").unwrap());
    Do::Call(Some("create"), Intent::CreateBot { bot, main, title })
}

fn opens(id: &str) -> Intent {
    Intent::OpenThread {
        bot: bot(),
        id: thread(id),
        routine: false,
        title: Title::new("Work").unwrap(),
        provider: None,
    }
}

fn send(to: &str, new: &str) -> Intent {
    Intent::Send {
        thread: thread(to),
        new: turn(new),
        sender: "owner".into(),
        message: Message {
            id: new.into(),
            text: "text".into(),
            images: Vec::new(),
            received_at: 0,
        },
        coalesce: Some(Coalesce::new(10_000, 8, 1024, 32_768).unwrap()),
    }
}

fn start(of: &str, next: &str, run: &str) -> Start {
    Start {
        thread: thread(of),
        turn: turn(next),
        run: run_id(run),
        owner: PersonId::new("owner").unwrap(),
        setup: Setup {
            provider: "provider".into(),
            runtime: "codex".into(),
            account: Account::Default,
            opening: "opening".into(),
            can_resume: true,
        },
        device: device(),
        device_limit: 16,
        limits: Limits::DEFAULT,
        wait: WAIT,
        basis: Vec::new(),
    }
}

fn claim(attempt: &'static str) -> Do {
    let command = attempt::Command::Claim {
        by: device(),
        executor: Executor::new("codex").unwrap(),
    };
    Do::Report(attempt, command, None)
}

fn settle(attempt: &'static str, report: Told, heard: Heard) -> Do {
    let claimed = !matches!(report, Told::Declined { .. });
    let command = attempt::Command::Settle {
        by: device(),
        executor: claimed.then(|| Executor::new("codex").unwrap()),
        report,
    };
    Do::Report(attempt, command, Some(heard))
}

fn complete(attempt: &'static str, session: &str) -> Do {
    let result = Digest::new("sha256:a").unwrap();
    let heard = Heard::Ended {
        outcome: Outcome::Succeeded {
            note: None,
            asks: Vec::new(),
        },
        session: Some(session.into()),
        used: None,
        memory_changed: Vec::new(),
    };
    settle(attempt, Told::Completed { result }, heard)
}

fn standing(key: &'static str, standing: Standing) -> Do {
    Do::Call(
        Some(key),
        Intent::SetStanding {
            bot: bot(),
            standing,
        },
    )
}

async fn call(bots: &Bots, key: Option<&str>, intent: Intent, now: u64) -> Result<Reply, Error> {
    let request = key.map(|key| Request {
        key: key.into(),
        digest: key.into(),
    });
    let call = Call {
        request,
        basis: Vec::new(),
        intent,
    };
    bots.execute(&tenant(), &call, now).await
}

async fn begin(bots: &Bots, start: &Start, now: u64) -> Result<Started, Error> {
    let request = |plan: &Plan| format!("{plan:?}");
    bots.start(&tenant(), start, &request, now).await
}

async fn act(bots: &Bots, what: Do, now: u64) -> Result<(), Error> {
    match what {
        Do::Call(key, intent) => _ = call(bots, key, intent, now).await?,
        Do::Start(start) => assert_eq!(begin(bots, &start, now).await?, Started::Run),
        Do::Report(id, command, heard) => {
            let step = Step::Report(AttemptId::new(id).unwrap(), command);
            bots.step(&tenant(), step, heard, now).await?;
        }
        Do::Execute(id, command) => {
            let step = Step::Execute(run_id(id), command);
            bots.step(&tenant(), step, None, now).await?;
        }
        Do::Done => {
            let effects = bots.effects(None, 1).await?;
            bots.done(&effects[0]).await?;
        }
    }
    Ok(())
}

/// Covers a message that joins, a resumed session, one that got lost, a Bot that stops while one
/// run waits for its device and another works, a cancellation, a deadline and a close.
fn story() -> Vec<Do> {
    let cancel = run::Command::Cancel {
        reason: "stopped".into(),
    };
    let lost = Heard::SessionLost {
        retry: run_id("r5"),
        request: "everything".into(),
        wait: WAIT,
    };
    let declined = Told::Declined {
        reason: "no session".into(),
        retryable: false,
    };
    let event = Intent::Trigger {
        thread: thread("work"),
        new: turn("t6"),
        request: "event".into(),
        authority: Authority::Owner,
    };
    let (main, work) = (thread("main"), thread("work"));
    vec![
        create(),
        Do::Call(Some("open"), opens("work")),
        Do::Call(Some("m1"), send("main", "t1")),
        Do::Start(start("main", "t1", "r1")),
        claim("r1.1"),
        Do::Call(Some("m2"), send("main", "t2")),
        Do::Call(Some("m3"), send("main", "unused")),
        complete("r1.1", "s0"),
        Do::Start(start("main", "t2", "r2")),
        Do::Call(Some("m4"), send("work", "t3")),
        Do::Start(start("work", "t3", "r3")),
        claim("r3.1"),
        complete("r3.1", "s1"),
        Do::Call(Some("m5"), send("work", "t4")),
        Do::Start(start("work", "t4", "r4")),
        settle("r4.1", declined, lost),
        Do::Done,
        claim("r5.1"),
        standing("stop", Standing::Suspended),
        Do::Call(None, Intent::Withdraw { thread: main }),
        Do::Execute("r2", cancel),
        Do::Done,
        Do::Done,
        complete("r5.1", "s2"),
        standing("go", Standing::Active),
        Do::Call(Some("m6"), send("main", "t5")),
        Do::Call(
            None,
            Intent::CancelTurn {
                thread: thread("main"),
                turn: turn("t5"),
            },
        ),
        Do::Call(Some("event"), event),
        Do::Start(start("work", "t6", "r6")),
        Do::Execute("r6", run::Command::Wake),
        Do::Call(
            None,
            Intent::CloseThread {
                thread: work,
                routine_active: false,
            },
        ),
        Do::Done,
    ]
}

/// The run r6 passes its deadline.
fn time(step: usize, what: &Do) -> u64 {
    let now = u64::try_from(step).unwrap();
    match what {
        Do::Execute(_, run::Command::Wake) => now + WAIT,
        Do::Call(..) | Do::Start(_) | Do::Report(..) | Do::Execute(..) | Do::Done => now,
    }
}

async fn victim(point: usize) {
    let (store, bots) = open(Path::new(FILE)).await;
    testing::stop_at_write(&store, point);
    for (step, what) in story().into_iter().enumerate() {
        let now = time(step, &what);
        act(&bots, what, now).await.unwrap();
    }
}

/// Kills a process at one write and goes on after it. `None` when the process came to its end.
async fn kill(test: &str, point: usize, states: &[Vec<String>]) -> Option<usize> {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join(FILE);
    if !testing::kill_at_write(test, dir.path(), point) {
        assert_eq!(&dump(&path), states.last().unwrap());
        return None;
    }
    let left = dump(&path);
    let reached = states.iter().position(|state| state == &left);
    let reached = reached.unwrap_or_else(|| panic!("half a step at write {point}: {left:#?}"));
    let (_, bots) = open(&path).await;
    // Nobody knows which answers were lost, so everything is said again. None of it counts twice.
    for (step, what) in story().into_iter().enumerate() {
        let now = time(step, &what);
        if step >= reached {
            act(&bots, what, now).await.unwrap();
        } else if !matches!(what, Do::Done) {
            match act(&bots, what, now).await {
                Ok(()) | Err(Error::Run(_)) => {}
                Err(error) => panic!("write {point}, step {step} again: {error}"),
            }
            assert_eq!(dump(&path), left, "write {point}, step {step} again");
        }
    }
    assert_eq!(&dump(&path), states.last().unwrap(), "after write {point}");
    Some(reached)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_kill_at_any_write_loses_no_turn_and_repeats_none() {
    const TEST: &str = "a_kill_at_any_write_loses_no_turn_and_repeats_none";
    if let Some(point) = testing::point() {
        return victim(point).await;
    }
    let dir = TempDir::new().unwrap();
    let path = dir.path().join(FILE);
    let (store, bots) = open(&path).await;
    let mut states = vec![dump(&path)];
    for (step, what) in story().into_iter().enumerate() {
        let (name, now) = (format!("{what:?}"), time(step, &what));
        act(&bots, what, now).await.unwrap();
        let state = dump(&path);
        assert_ne!(&state, states.last().unwrap(), "{name}");
        states.push(state);
    }

    // What the story leaves.
    let mut endings = Vec::new();
    for id in ["t1", "t2", "t3", "t4", "t5", "t6"] {
        let end = bots.turn_end(&tenant(), &turn(id)).await.unwrap();
        endings.push(end.unwrap().ending);
    }
    let succeeded = Ending::Succeeded { note: None };
    let expired = Ending::Failed {
        failure: Failure::Expired,
    };
    assert_eq!(
        endings,
        [
            succeeded.clone(),
            Ending::Cancelled,
            succeeded.clone(),
            succeeded,
            Ending::Cancelled,
            expired
        ]
    );
    assert_eq!(bots.turn(&tenant(), &turn("unused")).await.unwrap(), None);
    let mail = store.deliveries(&tenant(), &device(), 0, 100).await;
    let offers = mail
        .unwrap()
        .into_iter()
        .filter_map(|mail| match mail.message {
            Mail::Offer { attempt, .. } => Some(attempt.to_string()),
            Mail::Cancel { .. } => None,
        });
    let runs = ["r1.1", "r2.1", "r3.1", "r4.1", "r5.1", "r6.1"];
    assert_eq!(offers.collect::<Vec<_>>(), runs);
    let resumed = store.request(&tenant(), &run_id("r4")).await.unwrap();
    assert!(resumed.unwrap().contains("s1"));
    assert_eq!(bots.effects(None, 9).await.unwrap(), []);

    let states = Arc::new(states);
    let next = Arc::new(AtomicUsize::new(0));
    let mut killers = JoinSet::new();
    for _ in 0..4 {
        let (states, next) = (states.clone(), next.clone());
        killers.spawn(async move {
            let mut reached = Vec::new();
            while let Some(state) = kill(TEST, next.fetch_add(1, Ordering::Relaxed), &states).await
            {
                reached.push(state);
            }
            reached
        });
    }
    let reached = killers.join_all().await.concat();
    for state in 0..states.len() {
        assert!(reached.contains(&state), "no kill left state {state}");
    }
}

/// Every command and every search once, on a Bot with a past of this size.
async fn costs(past: usize) -> Vec<(String, Work)> {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join(FILE);
    let (store, bots) = open(&path).await;
    act(&bots, create(), 0).await.unwrap();
    let say = async |intent| _ = call(&bots, None, intent, 1).await.unwrap();
    say(opens("old")).await;
    for number in 0..past {
        let old = format!("old-{number:03}");
        say(send("old", &old)).await;
        begin(&bots, &start("old", &old, &old), 1).await.unwrap();
        let step = Step::Execute(run_id(&old), run::Command::Cancel { reason: "x".into() });
        bots.step(&tenant(), step, None, 1).await.unwrap();
        for kind in ["ready", "blocked", "idle"] {
            let id = format!("{kind}-{number:03}");
            say(opens(&id)).await;
            say(send(&id, &id)).await;
            let (thread, turn) = (thread(&id), turn(&id));
            match kind {
                "blocked" => {
                    let reason = "no model".into();
                    say(Intent::Block {
                        thread,
                        turn,
                        reason,
                    })
                    .await;
                }
                "idle" => say(Intent::CancelTurn { thread, turn }).await,
                _ => {}
            }
        }
        let (root, limits) = (turn("blocked-000"), Limits::DEFAULT);
        say(Intent::SetLimits { root, limits }).await;
        act(&bots, Do::Done, 1).await.unwrap();
    }
    drop((store, bots));

    let meter = Meter::new(SqliteStore::open(&path).unwrap());
    let bots = Bots::new(Arc::new(meter.store().clone()));
    let mut costs = Vec::new();
    let idle = CLOSES;
    let limits = Limits::DEFAULT;
    let steps = [
        (Do::Call(Some("open"), opens("new")), 10),
        (Do::Call(Some("send"), send("old", "t1")), 10),
        (Do::Call(Some("send"), send("old", "t1")), 10),
        (Do::Start(start("old", "t1", "r1")), 10),
        (Do::Start(start("old", "t1", "r1")), 10),
        (claim("r1.1"), 10),
        (Do::Call(None, send("old", "t2")), 10),
        (complete("r1.1", "s1"), 10),
        (Do::Start(start("old", "t2", "r2")), 10),
        (claim("r2.1"), 10),
        (complete("r2.1", "s2"), 10),
        (Do::Call(None, send("main", "t3")), 10),
        (Do::Start(start("main", "t3", "r3")), 10),
        (
            Do::Call(
                None,
                Intent::CancelTurn {
                    thread: thread("main"),
                    turn: turn("t3"),
                },
            ),
            10,
        ),
        (
            Do::Execute("r3", run::Command::Cancel { reason: "x".into() }),
            10,
        ),
        (
            Do::Call(
                None,
                Intent::Block {
                    thread: thread("ready-000"),
                    turn: turn("ready-000"),
                    reason: "no model".into(),
                },
            ),
            10,
        ),
        (
            Do::Call(
                None,
                Intent::SetLimits {
                    root: turn("ready-000"),
                    limits,
                },
            ),
            10,
        ),
        (standing("stop", Standing::Suspended), 10),
        (
            Do::Call(
                None,
                Intent::Withdraw {
                    thread: thread("ready-001"),
                },
            ),
            10,
        ),
        (
            Do::Call(
                None,
                Intent::CloseIdleThread {
                    thread: thread("idle-000"),
                    live: Live::default(),
                },
            ),
            idle,
        ),
    ];
    for (what, now) in steps {
        let name = format!("{what:?}");
        let (work, result) = meter.measure(act(&bots, what, now)).await;
        result.unwrap();
        costs.push((name, work));
    }
    let (bot, blocker) = (bot(), turn("blocked-001"));
    for (what, count) in [
        (Find::Ready(&bot, Lane::Foreground), 2),
        (Find::Blocked(&bot), 2),
        (Find::BlockedBy(&blocker), 1),
        (Find::WithWork(&bot), 2),
        (Find::Review, 1),
    ] {
        let (work, found) = meter.measure(bots.find(&tenant(), what, None, 2)).await;
        assert_eq!(found.unwrap().len(), count, "{what:?}");
        costs.push((format!("{what:?}"), work));
    }
    let (work, found) = meter.measure(bots.closing(idle, None, 2)).await;
    assert_eq!(found.unwrap().len(), 2);
    costs.push(("closing".into(), work));
    let (work, found) = meter.measure(bots.effects(None, 2)).await;
    assert_eq!(found.unwrap().len(), 2);
    costs.push(("effects".into(), work));
    costs
}

const CLOSES: u64 = 1 + AUTO_CLOSE_MS;

#[tokio::test]
async fn no_command_costs_more_after_ten_times_the_past() {
    let short = costs(10).await;
    for ((name, work), (_, long)) in short.iter().zip(costs(100).await) {
        eprintln!("{work:?} {name}");
        assert_eq!(work.scanned, 0, "{name}");
        assert_eq!(*work, long, "{name}");
    }
}

/// A run that a product submits beside the Bots. It writes in the home of the Bot.
fn writer(id: &str) -> Step {
    let submission = Submission {
        id: run_id(id),
        installation: device(),
        agent: AgentId::new(bot().as_str()).unwrap(),
        home: Home::Writer,
        wait: WAIT,
        retry: Retry::default(),
    };
    Step::Submit(submission, "routine".into())
}

fn cancelled(id: &str) -> Step {
    let reason = "x".into();
    Step::Execute(run_id(id), run::Command::Cancel { reason })
}

#[tokio::test]
async fn the_main_thread_waits_in_its_thread_while_another_run_writes_in_the_home() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join(FILE);
    let (_, bots) = open(&path).await;
    let what = [create(), Do::Call(None, send("main", "t1"))];
    for what in what {
        act(&bots, what, 0).await.unwrap();
    }
    bots.step(&tenant(), writer("other"), None, 1)
        .await
        .unwrap();

    let before = dump(&path);
    let first = start("main", "t1", "r1");
    let refused = begin(&bots, &first, 2).await;
    let no_home = matches!(refused, Err(Error::Refused(Refusal::NoSlot(Full::Home))));
    assert!(no_home, "{refused:?}");
    // It takes no slot, has no run and does not show as working.
    assert_eq!(dump(&path), before);
    let main = bots.thread(&tenant(), &thread("main")).await.unwrap();
    let status = main.unwrap().status(&Live::default());
    assert!(matches!(status, Status::Waiting { .. }), "{status:?}");

    bots.step(&tenant(), cancelled("other"), None, 3)
        .await
        .unwrap();
    let bot = bot();
    let ready = bots.find(&tenant(), Find::ReadyMain(&bot), None, 1).await;
    assert_eq!(ready.unwrap(), [(0, thread("main"))]);
    assert_eq!(begin(&bots, &first, 4).await.unwrap(), Started::Run);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_main_thread_that_races_another_writer_never_waits_as_a_run() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join(FILE);
    let (store, bots) = open(&path).await;
    let (_, others) = open(&path).await;
    act(&bots, create(), 0).await.unwrap();
    let mut won = 0;
    for round in 0..40 {
        let (mine, other) = (format!("r{round}"), format!("other-{round}"));
        let next = format!("t{round}");
        call(&bots, None, send("main", &next), 1).await.unwrap();
        let start = start("main", &next, &mine);
        let tenant = tenant();
        let submit = async {
            // The writer comes at another moment of the start in each round.
            tokio::time::sleep(Duration::from_micros(round % 10 * 300)).await;
            others.step(&tenant, writer(&other), None, 1).await
        };
        let (started, submitted) = tokio::join!(begin(&bots, &start, 1), submit);
        submitted.unwrap();
        let run = store.load_run(&tenant, &run_id(&mine)).await.unwrap();
        match started {
            Ok(Started::Run) => {
                won += 1;
                assert_eq!(run.unwrap().queued_at(), None);
                bots.step(&tenant, cancelled(&mine), None, 1).await.unwrap();
            }
            Err(Error::Refused(Refusal::NoSlot(Full::Home))) => {
                assert_eq!(run, None);
                let (thread, turn) = (thread("main"), turn(&next));
                let cancel = Intent::CancelTurn { thread, turn };
                call(&bots, None, cancel, 1).await.unwrap();
            }
            other => panic!("{other:?}"),
        }
        bots.step(&tenant, cancelled(&other), None, 1)
            .await
            .unwrap();
    }
    eprintln!("the main thread won {won} of 40 races");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_starts_share_the_slots_of_a_device() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join(FILE);
    let (_, bots) = open(&path).await;
    act(&bots, create(), 0).await.unwrap();
    let mut starts = JoinSet::new();
    for number in 0..8 {
        let id = format!("w{number}");
        call(&bots, None, opens(&id), 0).await.unwrap();
        call(&bots, None, send(&id, &id), 0).await.unwrap();
        let start = Start {
            device_limit: 4,
            ..start(&id, &id, &id)
        };
        let (_, bots) = open(&path).await;
        starts.spawn(async move { begin(&bots, &start, 1).await });
    }
    let mut started = 0;
    for result in starts.join_all().await {
        match result {
            Ok(Started::Run) => started += 1,
            Err(Error::Refused(Refusal::NoSlot(Full::Device))) => {}
            other => panic!("{other:?}"),
        }
    }
    // One slot stays for main threads.
    assert_eq!(started, 3);
    let bot = bot();
    let ready = Find::Ready(&bot, Lane::Foreground);
    assert_eq!(bots.find(&tenant(), ready, None, 9).await.unwrap().len(), 5);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_bot_that_stops_leaves_no_run_that_waits_for_its_device() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join(FILE);
    let (_, bots) = open(&path).await;
    let (_, others) = open(&path).await;
    act(&bots, create(), 0).await.unwrap();
    call(&bots, None, opens("work"), 0).await.unwrap();
    for round in 0..40 {
        let id = format!("t{round}");
        call(&bots, None, send("work", &id), 1).await.unwrap();
        let start = start("work", &id, &id);
        let stop = async {
            let standing = Standing::Suspended;
            let stop = Intent::SetStanding {
                bot: bot(),
                standing,
            };
            call(&others, None, stop, 1).await.unwrap();
            // As the Host carries out the effect: only the threads that have work now.
            let bot = bot();
            let work = others.find(&tenant(), Find::WithWork(&bot), None, 9).await;
            for (_, thread) in work.unwrap() {
                let withdraw = Intent::Withdraw { thread };
                call(&others, None, withdraw, 1).await.unwrap();
            }
        };
        let (started, ()) = tokio::join!(begin(&bots, &start, 1), stop);
        let work = bots.thread(&tenant(), &thread("work")).await.unwrap();
        let work = work.unwrap();
        if let Some(running) = work.running() {
            assert!(running.cancelling, "round {round}: {started:?}");
            bots.step(&tenant(), cancelled(&id), None, 1).await.unwrap();
        }
        let end = bots.turn_end(&tenant(), &turn(&id)).await.unwrap();
        assert_eq!(end.unwrap().ending, Ending::Cancelled);
        let standing = Standing::Active;
        let resume = Intent::SetStanding {
            bot: bot(),
            standing,
        };
        call(&bots, None, resume, 1).await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_request_has_one_effect_and_one_answer() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join(FILE);
    let (_, bots) = open(&path).await;
    act(&bots, create(), 0).await.unwrap();
    let mut calls = JoinSet::new();
    for number in 0..8 {
        let (_, bots) = open(&path).await;
        // Every repetition brings a new id.
        let send = send("main", &format!("t{number}"));
        calls.spawn(async move { call(&bots, Some("m"), send, 1).await.unwrap() });
    }
    let replies = calls.join_all().await;
    assert!(replies.iter().all(|reply| *reply == replies[0]));
    let main = bots.thread(&tenant(), &thread("main")).await.unwrap();
    let main = main.unwrap();
    assert_eq!(main.queue().len(), 1);
    assert_eq!(replies[0], Reply::Turn(main.queue()[0].turn.clone()));

    // Another request cannot take the key, and a new command cannot take an id that is in use.
    let other = Call {
        request: Some(Request {
            key: "m".into(),
            digest: "other".into(),
        }),
        basis: Vec::new(),
        intent: send("main", "t9"),
    };
    let reused = bots.execute(&tenant(), &other, 2).await;
    let reused = matches!(reused, Err(Error::Refused(Refusal::RequestReused)));
    assert!(reused);
    let taken = main.queue()[0].turn.as_str();
    let taken = call(&bots, None, send("main", taken), 2).await;
    assert!(matches!(taken, Err(Error::IdTaken)), "{taken:?}");
}

#[tokio::test]
async fn a_command_fails_when_what_its_caller_read_has_changed() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join(FILE);
    let (store, bots) = open(&path).await;
    for what in [create(), Do::Call(None, send("main", "t1"))] {
        act(&bots, what, 0).await.unwrap();
    }
    let settings = |expected| byok_store::runs::RowChange {
        area: "settings".into(),
        key: "bot".into(),
        expected,
        ..Default::default()
    };
    let write = async |expected| {
        let rows = vec![settings(expected)];
        byok_store::runs::write_rows(&*store, &tenant(), Vec::new(), rows)
            .await
            .unwrap();
    };
    write(None).await;
    let basis = vec![RowCheck {
        area: "settings".into(),
        key: "bot".into(),
        revision: 1,
    }];
    let block = Call {
        request: None,
        basis,
        intent: Intent::Block {
            thread: thread("main"),
            turn: turn("t1"),
            reason: "no model".into(),
        },
    };
    write(Some(1)).await;
    let outdated = bots.execute(&tenant(), &block, 1).await;
    assert!(matches!(outdated, Err(Error::Outdated)), "{outdated:?}");
    let main = bots.thread(&tenant(), &thread("main")).await.unwrap();
    assert_eq!(main.unwrap().queue()[0].block, None);
}
