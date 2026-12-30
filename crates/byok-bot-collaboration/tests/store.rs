//! Bots in a real SQLite file: what a kill leaves, what a command costs, and who wins a race.
#![allow(clippy::unwrap_used)]

#[path = "../../byok-store/tests/contract/register.rs"]
mod register;
mod support;

use async_trait::async_trait;
use byok_bot_collaboration::rules::*;
use byok_bot_collaboration::store::{
    self, Act, Bots, Call, Claim, Ended, Error, Find, Heard, Intent, Listener, Offered, PassOn,
    Request, Start, Started,
};
use byok_bot_collaboration::{BotId, CardId, ClaimId, PersonId, QuestionId, ThreadId, TurnId};
use byok_host::runs::{self, Added, Alone, Followed, Follower, Runs, UnknownBlob, Work as NewRun};
use byok_kernel::attempt::{self, Message as Mail, Report as Told};
use byok_kernel::run::{self, Home, Retry, Submission};
use byok_kernel::{AgentId, AttemptId, Digest, Executor, InstallationId, RunId, TenantId};
use byok_store::blobs::{BlobId, BlobStore as _, Limits as Room};
use byok_store::runs::{RowChange, RowCheck, RunError, RunStore, Step, write_rows};
use byok_store::testing::{self, Meter, Work, dump};
use byok_store::{
    Applied, AttemptStore, FileBlobs, Mail as Letter, SqliteStore, StoreError, blob_rows,
};
use byok_wire::v9::offer::{AgentMemory, Offer as WireOffer};
use byok_wire::v9::{Checked, True};
use std::ops::Deref;
use std::path::Path;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use support::NoBlobs;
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

/// Hears what the test says.
#[derive(Clone, Default)]
struct Script(Arc<Mutex<Option<Heard>>>);

#[async_trait]
impl Listener for Script {
    async fn heard(&self, _: Ended<'_>) -> Result<Option<Heard>, StoreError> {
        Ok(self.0.lock().unwrap().clone())
    }

    async fn beside(
        &self,
        _: Ended<'_>,
        _: Option<&Heard>,
        _: &[Row],
    ) -> Result<Vec<RowChange>, StoreError> {
        Ok(Vec::new())
    }
}

#[async_trait]
impl Follower for Script {
    async fn follow(&self, step: Followed<'_>) -> Result<Added, StoreError> {
        Ok(store::follow(step, self).await?)
    }
}

struct Host {
    bots: Bots,
    runs: Runs,
    script: Script,
}

impl Deref for Host {
    type Target = Bots;
    fn deref(&self) -> &Bots {
        &self.bots
    }
}

impl Host {
    fn new(store: Arc<SqliteStore>) -> Self {
        let script = Script::default();
        let runs = Runs::new(store, Arc::new(NoBlobs), Arc::new(script.clone()));
        Self {
            bots: Bots::new(runs.clone()),
            runs,
            script,
        }
    }

    /// Whether the action is the caller's now.
    async fn act(&self, act: &Act, now: u64) -> Result<bool, Error> {
        loop {
            let claim = self.bots.claim(&tenant(), act, now).await?;
            let Some(Claim { rows, checks }) = claim else {
                return Ok(false);
            };
            match write_rows(self.runs.store(), &tenant(), checks, rows).await {
                Ok(()) => return Ok(true),
                Err(StoreError::Conflict) => {}
                Err(error) => return Err(error.into()),
            }
        }
    }

    /// Takes any step of any run, as the rest of a Host does.
    async fn step(&self, step: Step, heard: Option<Heard>, now: u64) -> Result<Applied, Error> {
        *self.script.0.lock().unwrap() = heard;
        let tenant = tenant();
        let error = match step {
            Step::Report(attempt, command) => {
                let done = self.runs.report(&tenant, &attempt, command, None, now);
                match done.await {
                    Ok(applied) => return Ok(applied),
                    Err(RunError::Refused(refusal)) => return Err(refusal.into()),
                    Err(RunError::Store(error)) => error,
                    Err(error) => panic!("{error}"),
                }
            }
            Step::Execute(run, command) => {
                let step = runs::Step::Execute(run, command);
                match self.runs.apply(&tenant, step, now, &Alone).await {
                    Ok(applied) => return Ok(applied),
                    Err(RunError::Refused(refusal)) => return Err(refusal.into()),
                    Err(RunError::Store(error)) => error,
                    Err(error) => panic!("{error:?}"),
                }
            }
            Step::Submit(submission, text) => {
                let work = NewRun {
                    run: submission.id,
                    installation: submission.installation,
                    offer: support::offer(&text, "model", "policy"),
                    home: submission.home,
                    wait: submission.wait,
                    retry: submission.retry,
                };
                return Ok(self.runs.submit(&tenant, work, now).await.unwrap());
            }
        };
        if let StoreError::Backend(error) = error {
            return Err(*error.downcast::<Error>().unwrap());
        }
        Err(error.into())
    }
}

/// None of these tests is about a loss of power, so the disk may be slow.
async fn open(path: &Path) -> (Arc<SqliteStore>, Host) {
    let store = Arc::new(SqliteStore::open(path).unwrap());
    testing::relax(&store);
    register::register(&*store, &tenant(), &device()).await;
    (store.clone(), Host::new(store))
}

/// One thing that a Host does. Each of them commits once.
#[derive(Clone, Debug)]
enum Do {
    Call(Option<&'static str>, Intent),
    Start(Start),
    Report(&'static str, attempt::Command, Option<Heard>),
    Execute(&'static str, run::Command),
    Act(Act),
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
        availability: ProviderAvailability::Available,
    }
}

fn send(to: &str, new: &str) -> Intent {
    Intent::Send {
        thread: thread(to),
        new: turn(new),
        sender: "owner".into(),
        audience: Audience::DirectOwner,
        message: Message {
            id: new.into(),
            text: "text".into(),
            quoted: Vec::new(),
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
        owner: owner(),
        setup: Setup {
            provider: "provider".into(),
            runtime: "codex".into(),
            account: Account::Default,
            opening: "opening".into(),
            can_resume: true,
        },
        replaces: None,
        device: device(),
        device_limit: 16,
        limits: Limits::DEFAULT,
        wait: WAIT,
        basis: Vec::new(),
        beside: Vec::new(),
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
    ask(attempt, session, Vec::new())
}

fn owner() -> PersonId {
    PersonId::new("owner").unwrap()
}

fn card(id: &str) -> CardId {
    CardId::new(id).unwrap()
}

fn kind() -> Kind {
    Kind {
        action: "mail.send".into(),
        contract: "v1".into(),
        repeatable: true,
    }
}

fn target() -> Target {
    Target::Connection {
        id: "mailbox".into(),
        label: "me@example.org".into(),
    }
}

fn action(id: &str) -> NewAsk {
    NewAsk::Action {
        id: card(id),
        digest: id.into(),
        action: Action {
            kind: kind(),
            target: target(),
            summary: "summary".into(),
            draft: "{}".into(),
        },
    }
}

const DEFAULT_AFTER: u64 = Choices::DEFAULT_AFTER_MIN_MS;

fn question(id: &str) -> NewAsk {
    let option = |id: &str| AnswerOption {
        id: id.into(),
        label: id.into(),
        consequence: None,
    };
    let default = DefaultAnswer {
        option: "yes".into(),
        after_ms: DEFAULT_AFTER,
    };
    let options = vec![option("yes"), option("no")];
    let choices = Choices::new(options, "yes".into(), false, Some(default));
    NewAsk::Question {
        id: QuestionId::new(id).unwrap(),
        text: "Go on?".into(),
        answers: Answers::Choice(choices.unwrap()),
    }
}

fn decides(id: &str, new: &str, verdict: Verdict) -> Intent {
    Intent::DecideCard {
        card: card(id),
        new: turn(new),
        by: owner(),
        shown: id.into(),
        verdict,
    }
}

fn starts(id: &str, new: &str, claim: &str) -> Act {
    Act {
        card: card(id),
        new: turn(new),
        claim: ClaimId::new(claim).unwrap(),
        offer: Some(Offer::new(kind(), 60_000).unwrap()),
    }
}

fn acted(id: &str, new: &str) -> Intent {
    Intent::EndAction {
        card: card(id),
        new: turn(new),
        report: ActionReport::Done { result: None },
    }
}

fn offered() -> Offered {
    Offered {
        providers: vec!["provider".into()],
        replaces: None,
        limits: Limits::DEFAULT,
        basis: Vec::new(),
    }
}

/// Completes a run whose result asks the owner for something.
fn ask(attempt: &'static str, session: &str, asks: Vec<NewAsk>) -> Do {
    result(attempt, session, asks, Vec::new())
}

fn result(attempt: &'static str, session: &str, asks: Vec<NewAsk>, deeds: Vec<Deed>) -> Do {
    let result = Digest::new("sha256:a").unwrap();
    let heard = Heard::Ended {
        outcome: Outcome::Succeeded {
            note: None,
            asks,
            deeds,
            working_state: None,
        },
        session: Some(session.into()),
        used: None,
        text: None,
        unfit: Vec::new(),
        memory_changed: Vec::new(),
        offered: offered(),
    };
    settle(attempt, Told::Completed { result }, heard)
}

/// The main thread opens another one.
fn hands_out(to: &str, new: &str) -> Deed {
    Deed::Open {
        thread: thread(to),
        turn: turn(new),
        title: Title::new("Work").unwrap(),
        provider: "provider".into(),
        reason: "reason".into(),
        request: "request".into(),
        work_class: None,
    }
}

fn tells(to: &str, new: &str) -> Deed {
    let (thread, turn, text) = (thread(to), turn(new), "text".into());
    Deed::Message {
        thread,
        turn,
        text,
        work_class: None,
    }
}

fn forwards(to: &str, new: &str, message: &str) -> Deed {
    Deed::Forward {
        thread: thread(to),
        turn: turn(new),
        message: message.into(),
        note: None,
        work_class: None,
    }
}

/// A message has the id of its turn here.
fn reacts(to: &str, emoji: &str) -> Deed {
    Deed::React {
        turn: turn(to),
        message: to.into(),
        emoji: emoji.into(),
    }
}

/// The owner sends the reply of this turn to the main thread.
fn passes_on(said: &str, new: &str) -> Intent {
    Intent::Forward {
        thread: thread("main"),
        new: turn(new),
        audience: Audience::DirectOwner,
        what: PassOn::Reply {
            turn: turn(said),
            text: "Done".into(),
        },
        note: Some("Look".into()),
    }
}

fn news(root: &str, new: &str) -> Intent {
    Intent::Report {
        root: turn(root),
        new: turn(new),
        limits: Limits::DEFAULT,
    }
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

async fn call(bots: &Host, key: Option<&str>, intent: Intent, now: u64) -> Result<Reply, Error> {
    let request = key.map(|key| Request {
        key: key.into(),
        digest: key.into(),
    });
    let call = Call {
        request,
        ..Call::of_host(intent)
    };
    bots.execute(&tenant(), &call, now).await
}

async fn begin(bots: &Host, start: &Start, now: u64) -> Result<Started, Error> {
    let request = |plan: &Plan| Ok(support::offer(&format!("{plan:?}"), "model", "policy"));
    bots.start(&tenant(), start, &request, now).await
}

async fn act(bots: &Host, what: Do, now: u64) -> Result<(), Error> {
    match what {
        Do::Call(key, intent) => _ = call(bots, key, intent, now).await?,
        Do::Start(start) => assert_eq!(begin(bots, &start, now).await?, Started::Run),
        Do::Report(id, command, heard) => {
            let step = Step::Report(AttemptId::new(id).unwrap(), command);
            bots.step(step, heard, now).await?;
        }
        Do::Execute(id, command) => {
            let step = Step::Execute(run_id(id), command);
            bots.step(step, None, now).await?;
        }
        Do::Act(act) => {
            assert!(bots.act(&act, now).await?);
        }
        Do::Done => {
            let effects = bots.effects(None, 1).await?;
            bots.done(&effects[0]).await?;
        }
    }
    Ok(())
}

/// Covers a message that joins, work that the main thread hands out, a resumed session, one
/// that got lost, a Bot that stops while one run waits for its device and another works, a
/// cleared context, a cancellation, a deadline, an action that the owner approves, an answer
/// and a close.
fn story() -> Vec<Do> {
    let cancel = run::Command::Cancel {
        reason: "stopped".into(),
    };
    let lost = Heard::NotStarted { session_lost: true };
    let declined = Told::Declined {
        reason: "no session".into(),
        retryable: false,
    };
    let event = Intent::Trigger {
        thread: thread("work"),
        new: turn("t6"),
        request: "event".into(),
        authority: Authority::Owner,
        audience: Audience::DirectOwner,
        work_class: WorkClass::Maintenance,
    };
    let (main, work) = (thread("main"), thread("work"));
    vec![
        create(),
        Do::Call(Some("open"), opens("work")),
        Do::Call(Some("aside"), opens("aside")),
        Do::Call(Some("m1"), send("main", "t1")),
        Do::Start(start("main", "t1", "r1")),
        claim("r1.1"),
        Do::Call(Some("m2"), send("main", "t2")),
        Do::Call(Some("m3"), send("main", "unused")),
        result(
            "r1.1",
            "s0",
            Vec::new(),
            vec![hands_out("side", "b1"), tells("aside", "b2")],
        ),
        Do::Start(start("main", "t2", "r2")),
        Do::Start(start("aside", "b2", "rb")),
        claim("rb.1"),
        complete("rb.1", "sb"),
        Do::Call(None, news("t1", "n1")),
        Do::Call(Some("m4"), send("work", "t3")),
        Do::Start(start("work", "t3", "r3")),
        claim("r3.1"),
        complete("r3.1", "s1"),
        Do::Call(Some("m5"), send("work", "t4")),
        Do::Start(start("work", "t4", "r4")),
        settle("r4.1", declined, lost),
        Do::Done,
        Do::Start(start("work", "t4", "r5")),
        claim("r5.1"),
        standing("stop", Standing::Suspended),
        Do::Call(None, Intent::Withdraw { thread: main }),
        Do::Execute("r2", cancel),
        Do::Done,
        Do::Done,
        complete("r5.1", "s2"),
        standing("go", Standing::Active),
        Do::Call(
            Some("clear"),
            Intent::ClearContext {
                thread: thread("main"),
            },
        ),
        Do::Done,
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
        Do::Call(Some("m7"), send("work", "t7")),
        Do::Start(start("work", "t7", "r7")),
        claim("r7.1"),
        ask("r7.1", "s2", vec![action("c1"), question("q1")]),
        Do::Call(Some("approve"), decides("c1", "a1", Verdict::ApproveAlways)),
        Do::Act(starts("c1", "a1", "claim")),
        Do::Call(Some("acted"), acted("c1", "a1")),
        Do::Call(
            Some("answer"),
            Intent::Answer {
                question: QuestionId::new("q1").unwrap(),
                new: turn("a2"),
                by: owner(),
                answer: "no".into(),
            },
        ),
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
        Do::Call(_, Intent::Report { .. }) => now + REPORT_MS,
        Do::Call(..) | Do::Start(_) | Do::Report(..) | Do::Execute(..) | Do::Act(_) | Do::Done => {
            now
        }
    }
}

async fn victim(point: usize) {
    let (store, bots) = open(Path::new(FILE)).await;
    testing::stop_at_commit(&store, point);
    for (step, what) in story().into_iter().enumerate() {
        let now = time(step, &what);
        act(&bots, what, now).await.unwrap();
    }
}

/// Kills a process at one commit and goes on after it. `None` when the process came to its end.
async fn kill(test: &str, point: usize, states: &[Vec<String>]) -> Option<usize> {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join(FILE);
    if !testing::kill_at_write(test, dir.path(), point) {
        assert_eq!(&dump(&path), states.last().unwrap());
        return None;
    }
    let left = dump(&path);
    let reached = states.iter().position(|state| state == &left);
    let reached = reached.unwrap_or_else(|| panic!("half a step at commit {point}: {left:#?}"));
    let (_, bots) = open(&path).await;
    // Nobody knows which answers were lost, so everything is said again. None of it counts twice.
    for (step, what) in story().into_iter().enumerate() {
        let now = time(step, &what);
        if step >= reached {
            act(&bots, what, now).await.unwrap();
        } else if !matches!(what, Do::Done) {
            let acts = matches!(what, Do::Act(_));
            let tells = matches!(what, Do::Call(_, Intent::Report { .. }));
            match act(&bots, what, now).await {
                // An action is claimed once, whoever asks.
                Err(Error::Refused(Refusal::CardNotReady)) if acts => {}
                Err(Error::Refused(Refusal::NotDue)) if tells => {}
                Ok(()) | Err(Error::Run(_)) if !acts => {}
                Ok(()) => panic!("commit {point}: the action was given out again"),
                Err(error) => panic!("commit {point}, step {step} again: {error}"),
            }
            assert_eq!(dump(&path), left, "commit {point}, step {step} again");
        }
    }
    assert_eq!(&dump(&path), states.last().unwrap(), "after commit {point}");
    Some(reached)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_kill_at_any_commit_loses_no_turn_and_repeats_none() {
    const TEST: &str = "a_kill_at_any_commit_loses_no_turn_and_repeats_none";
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
    for id in ["t1", "t2", "t3", "t4", "t5", "t6", "t7", "a1", "a2"] {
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
            succeeded.clone(),
            Ending::Cancelled,
            expired,
            succeeded,
            Ending::Cancelled,
            Ending::Cancelled,
        ]
    );
    let end = bots.card_end(&tenant(), &card("c1")).await.unwrap();
    let done = ActionOutcome::Done { result: None };
    assert!(matches!(end.unwrap().ending, CardEnding::Approved { outcome, .. } if outcome == done));
    let scope = Scope::Bot(bot());
    let account = target();
    let (action, on) = (&kind().action, account.connection());
    let rule = bots.rule(&tenant(), &owner(), &scope, action, on).await;
    assert!(rule.unwrap().unwrap().is_allowed());
    assert_eq!(bots.turn(&tenant(), &turn("unused")).await.unwrap(), None);
    let mail = store.deliveries(&tenant(), &device(), 0, 100).await;
    let offers = mail
        .unwrap()
        .into_iter()
        .filter_map(|mail| match mail.mail {
            Letter::Attempt(Mail::Offer { attempt, .. }) => Some(attempt.to_string()),
            Letter::Attempt(Mail::Cancel { .. }) | Letter::Row { .. } => None,
        });
    let runs = [
        "r1.1", "r2.1", "rb.1", "r3.1", "r4.1", "r5.1", "r6.1", "r7.1",
    ];
    assert_eq!(offers.collect::<Vec<_>>(), runs);
    let resumed = store.request(&tenant(), &run_id("r4")).await.unwrap();
    assert!(resumed.unwrap().contains("s1"));
    assert!(bots.effects(None, 9).await.unwrap().is_empty());

    let states = Arc::new(states);
    let next = Arc::new(AtomicUsize::new(0));
    let mut killers = JoinSet::new();
    for _ in 0..8 {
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
    // Each step commits once, and a kill comes before or after that.
    assert_eq!(reached.len(), 2 * story().len());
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
        bots.step(step, None, 1).await.unwrap();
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
        let mut kind = kind();
        kind.action = format!("action-{number:03}");
        let (by, scope) = (owner(), Scope::All);
        let target = target();
        say(Intent::Allow {
            by,
            scope,
            kind,
            target,
        })
        .await;
        act(&bots, Do::Done, 1).await.unwrap();
    }
    drop((store, bots));

    let meter = Meter::new(SqliteStore::open(&path).unwrap());
    let bots = Host::new(Arc::new(meter.store().clone()));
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
        (ask("r2.1", "s2", vec![action("c1"), question("q1")]), 10),
        (
            Do::Call(None, decides("c1", "a1", Verdict::ApproveAlways)),
            10,
        ),
        (Do::Act(starts("c1", "a1", "claim")), 10),
        (Do::Call(None, acted("c1", "a1")), 10),
        (Do::Call(None, send("main", "t0")), 10),
        (Do::Start(start("main", "t0", "r0")), 10),
        (claim("r0.1"), 10),
        (
            result("r0.1", "s0", Vec::new(), {
                vec![
                    hands_out("side", "b1"),
                    tells("idle-001", "b2"),
                    forwards("ready-000", "b3", "t0"),
                    reacts("t0", "1"),
                ]
            }),
            10,
        ),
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
        (Do::Call(None, passes_on("t0", "f1")), 10),
        (Do::Start(start("idle-001", "b2", "rb")), 10),
        (claim("rb.1"), 10),
        (complete("rb.1", "sb"), 10),
        (Do::Call(None, news("t0", "n1")), 10 + REPORT_MS),
        (
            Do::Call(
                None,
                Intent::ClearContext {
                    thread: thread("main"),
                },
            ),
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
        (Find::Active(&bot), 2),
        (Find::Review, 1),
        (Find::Approved, 0),
        (Find::Acting, 0),
    ] {
        let (work, found) = meter.measure(bots.find(&tenant(), what, None, 2)).await;
        assert_eq!(found.unwrap().len(), count, "{what:?}");
        costs.push((format!("{what:?}"), work));
    }
    let (work, found) = meter.measure(bots.due(idle, None, 2)).await;
    assert_eq!(found.unwrap().len(), 2);
    costs.push(("due".into(), work));
    let (work, found) = meter.measure(bots.reports_due(idle, None, 2)).await;
    assert_eq!(found.unwrap().len(), 0);
    costs.push(("reports due".into(), work));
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
    let (store, bots) = open(&path).await;
    let what = [create(), Do::Call(None, send("main", "t1"))];
    for what in what {
        act(&bots, what, 0).await.unwrap();
    }
    bots.step(writer("other"), None, 1).await.unwrap();

    let slots = async || {
        let row = store
            .load_row(&tenant(), "bot.slots", "device/device")
            .await;
        row.unwrap().unwrap().value
    };
    let before = slots().await;
    let first = start("main", "t1", "r1");
    let waits = begin(&bots, &first, 2).await.unwrap();
    assert_eq!(waits, Started::Waits(Full::Home));
    // It takes no slot, has no run and does not show as working. Nobody tries again before
    // something changes.
    assert_eq!(slots().await, before);
    let run = store.load_run(&tenant(), &run_id("r1")).await;
    assert_eq!(run.unwrap(), None);
    assert_eq!(bots.due(u64::MAX, None, 9).await.unwrap(), []);
    assert!(bots.rooms(None, 9).await.unwrap().is_empty());
    let main = bots.thread(&tenant(), &thread("main")).await.unwrap();
    let status = main.unwrap().status(&Live::default());
    assert!(matches!(status, Status::Waiting { .. }), "{status:?}");

    bots.step(cancelled("other"), None, 3).await.unwrap();
    let rooms = bots.rooms(None, 9).await.unwrap();
    let waiting = bots.waiting(&rooms[0], None, 9).await;
    assert_eq!(waiting.unwrap(), [(0, thread("main"))]);
    bots.used(&rooms[0]).await.unwrap();
    assert!(bots.rooms(None, 9).await.unwrap().is_empty());
    assert_eq!(begin(&bots, &first, 4).await.unwrap(), Started::Run);
}

#[tokio::test]
async fn a_turn_from_outside_starts_only_with_an_offer_that_changes_nothing() {
    let dir = TempDir::new().unwrap();
    let bots = working(&dir.path().join(FILE)).await;
    let event = Intent::Trigger {
        thread: thread("main"),
        new: turn("outside"),
        request: "event".into(),
        authority: Authority::Outside,
        audience: Audience::DirectOwner,
        work_class: WorkClass::Maintenance,
    };
    call(&bots, None, event, 1).await.unwrap();
    let start = start("main", "outside", "r9");
    let begin = async |coordinator: Option<True>, memory: Option<AgentMemory>| {
        let offer = |_: &Plan| {
            let WireOffer::Plain(offer) = support::offer("x", "model", "policy") else {
                panic!()
            };
            let mut offer = (*offer).clone();
            offer.coordinator = coordinator;
            offer.terms.agent_memory = memory;
            Ok(WireOffer::Plain(Checked::new(offer).unwrap()))
        };
        bots.start(&tenant(), &start, &offer, 2).await
    };
    let (read, write) = (Some(AgentMemory::Read), Some(AgentMemory::ReadWrite));
    for (coordinator, memory) in [(None, read), (Some(True), None), (Some(True), write)] {
        assert!(begin(coordinator, memory).await.is_err(), "{memory:?}");
    }
    // The device reads the last one as read-only memory, or as none.
    let optional = Some(AgentMemory::ReadIfAdmitted);
    assert_eq!(begin(Some(True), optional).await.unwrap(), Started::Run);
}

#[tokio::test]
async fn a_run_of_a_product_takes_room_of_its_device_until_it_ends() {
    let dir = TempDir::new().unwrap();
    let bots = working(&dir.path().join(FILE)).await;
    let first = Start {
        // One slot stays for main threads.
        device_limit: 2,
        ..start("work", "t1", "r1")
    };
    bots.step(writer("other"), None, 1).await.unwrap();
    // This one waits behind the other one and needs no room yet.
    bots.step(writer("next"), None, 1).await.unwrap();
    for ends in ["other", "next"] {
        let waits = begin(&bots, &first, 2).await.unwrap();
        assert_eq!(waits, Started::Waits(Full::Device));
        bots.step(cancelled(ends), None, 3).await.unwrap();
    }
    assert_eq!(begin(&bots, &first, 4).await.unwrap(), Started::Run);
}

#[tokio::test]
async fn a_slot_that_comes_free_while_a_thread_begins_to_wait_is_not_missed() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join(FILE);
    let bots = working(&path).await;
    bots.step(writer("other"), None, 1).await.unwrap();
    let first = Start {
        device_limit: 2,
        ..start("work", "t1", "r1")
    };
    let mut waiters = JoinSet::new();
    let (_, other) = open(&path).await;
    waiters.spawn(async move { begin(&other, &first, 2).await.unwrap() });
    bots.step(cancelled("other"), None, 2).await.unwrap();
    let started = waiters.join_next().await.unwrap().unwrap();
    // Either it saw the free slot, or somebody will tell it.
    let told = !bots.rooms(None, 9).await.unwrap().is_empty();
    assert_eq!(told, started == Started::Waits(Full::Device), "{started:?}");
}

/// Starts a turn while another connection does something between the reads and the commit: the
/// content of the run is asked for exactly there.
async fn outrun(
    path: &Path,
    start: &Start,
    other: impl Fn(Host) -> Pin<Box<dyn Future<Output = ()>>> + Send + Sync,
) -> Result<Started, Error> {
    let (_, bots) = open(path).await;
    let asked = AtomicUsize::new(0);
    let request = |_: &Plan| {
        if asked.fetch_add(1, Ordering::Relaxed) == 0 {
            std::thread::scope(|scope| {
                let other = scope.spawn(|| {
                    let runtime = tokio::runtime::Builder::new_current_thread().build();
                    runtime.unwrap().block_on(async {
                        let (_, bots) = open(path).await;
                        other(bots).await;
                    });
                });
                other.join().unwrap();
            });
        }
        Ok(support::offer("", "model", "policy"))
    };
    let result = bots.start(&tenant(), start, &request, 1).await;
    assert_eq!(asked.into_inner(), 1);
    result
}

#[tokio::test]
async fn a_main_thread_that_another_writer_outruns_never_waits_as_a_run() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join(FILE);
    let (store, bots) = open(&path).await;
    for what in [create(), Do::Call(None, send("main", "t1"))] {
        act(&bots, what, 0).await.unwrap();
    }
    let first = start("main", "t1", "r1");
    let lost = outrun(&path, &first, |bots| {
        Box::pin(async move {
            bots.step(writer("other"), None, 1).await.unwrap();
        })
    });
    let lost = lost.await;
    assert_eq!(lost.unwrap(), Started::Waits(Full::Home));
    let run = store.load_run(&tenant(), &run_id("r1")).await;
    assert_eq!(run.unwrap(), None);
    let main = bots.thread(&tenant(), &thread("main")).await.unwrap();
    assert_eq!(main.unwrap().queue().len(), 1);
}

#[tokio::test]
async fn a_queued_home_run_that_expires_without_an_attempt_writes_device_slots_and_wakes_main() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join(FILE);
    let (store, bots) = open(&path).await;
    for what in [create(), Do::Call(None, send("main", "t1"))] {
        act(&bots, what, 0).await.unwrap();
    }
    bots.step(writer("r1"), None, 1).await.unwrap();
    bots.step(writer("r2"), None, 1).await.unwrap();
    let r2_before = store
        .load_run(&tenant(), &run_id("r2"))
        .await
        .unwrap()
        .unwrap();
    assert!(r2_before.attempts().next().is_none());

    // r2 expires without an attempt while main waits on the home; hold must still write
    // SlotsOf::Device so concurrent waiters conflict and existing waiters wake.
    let expire_at = 1 + WAIT;
    let first = start("main", "t1", "main-run");
    assert_eq!(
        begin(&bots, &first, 2).await.unwrap(),
        Started::Waits(Full::Home)
    );
    let before_rev = store
        .load_row(&tenant(), "bot.slots", "device/device")
        .await
        .unwrap()
        .map(|row| row.revision);
    let wake = Step::Execute(run_id("r2"), run::Command::Wake);
    bots.step(wake, None, expire_at).await.unwrap();
    let r2 = store
        .load_run(&tenant(), &run_id("r2"))
        .await
        .unwrap()
        .unwrap();
    assert!(r2.attempts().next().is_none());
    assert_eq!(r2.conclusion(), Some(&run::Conclusion::Expired));
    let after_rev = store
        .load_row(&tenant(), "bot.slots", "device/device")
        .await
        .unwrap()
        .unwrap()
        .revision;
    assert!(
        before_rev.is_none_or(|before| after_rev > before),
        "expected SlotsOf::Device write: before={before_rev:?} after={after_rev}"
    );
    let rooms = bots.rooms(None, 9).await.unwrap();
    assert!(!rooms.is_empty(), "expected waiting main thread wake room");
    for room in &rooms {
        bots.used(room).await.unwrap();
    }

    bots.step(cancelled("r1"), None, expire_at).await.unwrap();
    let mut started = None;
    for _ in 0..16 {
        let rooms = bots.rooms(None, 9).await.unwrap();
        if rooms.is_empty() {
            break;
        }
        for room in &rooms {
            bots.used(room).await.unwrap();
        }
        let outcome = begin(&bots, &first, expire_at).await.unwrap();
        if outcome == Started::Run {
            started = Some(outcome);
            break;
        }
    }
    assert_eq!(started, Some(Started::Run));
}

#[tokio::test]
async fn two_hosts_that_make_the_same_start_both_find_their_run() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join(FILE);
    let bots = working(&path).await;
    let first = start("work", "t1", "r1");
    let same = first.clone();
    let both = outrun(&path, &first, move |bots| {
        let same = same.clone();
        Box::pin(async move {
            assert_eq!(begin(&bots, &same, 1).await.unwrap(), Started::Run);
        })
    });
    assert_eq!(both.await.unwrap(), Started::Run);
    let another = start("work", "t1", "r2");
    let busy = begin(&bots, &another, 2).await;
    let busy = matches!(busy, Err(Error::Refused(Refusal::ThreadBusy)));
    assert!(busy);
}

#[tokio::test]
async fn a_bot_that_stops_during_a_start_starts_nothing() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join(FILE);
    let (store, bots) = open(&path).await;
    let what = [
        create(),
        Do::Call(None, opens("work")),
        Do::Call(None, send("work", "t1")),
    ];
    for what in what {
        act(&bots, what, 0).await.unwrap();
    }
    let first = start("work", "t1", "r1");
    let outrun = outrun(&path, &first, |bots| {
        Box::pin(async move {
            act(&bots, standing("stop", Standing::Suspended), 1)
                .await
                .unwrap();
        })
    });
    assert_eq!(outrun.await.unwrap(), Started::Nothing);
    let run = store.load_run(&tenant(), &run_id("r1")).await;
    assert_eq!(run.unwrap(), None);
    let end = bots.turn_end(&tenant(), &turn("t1")).await.unwrap();
    assert_eq!(end.unwrap().ending, Ending::Cancelled);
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
            Ok(Started::Waits(Full::Device)) => {}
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
        ..Call::of_host(send("main", "t9"))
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
    let settings = |expected| RowChange {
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
        basis,
        ..Call::of_host(Intent::Block {
            thread: thread("main"),
            turn: turn("t1"),
            reason: "no model".into(),
        })
    };
    write(Some(1)).await;
    let outdated = bots.execute(&tenant(), &block, 1).await;
    assert!(matches!(outdated, Err(Error::Outdated)), "{outdated:?}");
    let main = bots.thread(&tenant(), &thread("main")).await.unwrap();
    assert_eq!(main.unwrap().queue()[0].block, None);

    // The end of a run depends on such rows only when the Bot does something by itself.
    for what in [Do::Start(start("main", "t1", "r1")), claim("r1.1")] {
        act(&bots, what, 1).await.unwrap();
    }
    let end = |deeds| {
        let mut end = result("r1.1", "s", Vec::new(), deeds);
        if let Do::Report(_, _, Some(Heard::Ended { offered, .. })) = &mut end {
            offered.basis.clone_from(&block.basis);
        }
        end
    };
    let outdated = act(&bots, end(vec![hands_out("side", "b1")]), 2).await;
    let outdated = matches!(outdated, Err(Error::Store(StoreError::Conflict)));
    assert!(outdated);
    act(&bots, end(Vec::new()), 2).await.unwrap();
}

/// Runs one turn of the thread `work` to its end.
async fn answer(bots: &Host, id: &'static str, attempt: &'static str, asks: Vec<NewAsk>) {
    let steps = [
        Do::Start(start("work", id, id)),
        claim(attempt),
        ask(attempt, "session", asks),
    ];
    for what in steps {
        act(bots, what, 1).await.unwrap();
    }
}

async fn working(path: &Path) -> Host {
    let (_, bots) = open(path).await;
    act(&bots, create(), 0).await.unwrap();
    call(&bots, None, opens("work"), 0).await.unwrap();
    call(&bots, None, send("work", "t1"), 0).await.unwrap();
    bots
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_caller_carries_an_action_out_and_a_rule_holds_until_it_is_taken_back() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join(FILE);
    let bots = working(&path).await;
    answer(&bots, "t1", "t1.1", vec![action("c1")]).await;
    let approve = decides("c1", "a1", Verdict::ApproveAlways);
    call(&bots, None, approve, 2).await.unwrap();
    let ready = bots.find(&tenant(), Find::Approved, None, 9).await;
    assert_eq!(ready.unwrap(), [(2, thread("work"))]);

    let mut callers = JoinSet::new();
    for number in 0..8 {
        let (_, bots) = open(&path).await;
        let claim = starts("c1", "a1", &format!("claim-{number}"));
        callers.spawn(async move { bots.act(&claim, 3).await });
    }
    let mut given = 0;
    for result in callers.join_all().await {
        match result {
            Ok(true) => given += 1,
            Err(Error::Refused(Refusal::CardNotReady)) => {}
            other => panic!("{other:?}"),
        }
    }
    assert_eq!(given, 1);
    let acting = bots.find(&tenant(), Find::Acting, None, 9).await;
    assert_eq!(acting.unwrap(), [(60_003, thread("work"))]);

    // The rule approves the next action by itself, but not after the owner took it back.
    call(&bots, None, send("work", "t2"), 4).await.unwrap();
    answer(&bots, "t2", "t2.1", vec![action("c2")]).await;
    let ready = bots.find(&tenant(), Find::Approved, None, 9).await;
    assert_eq!(ready.unwrap().len(), 1);
    let (by, scope, action) = (owner(), Scope::Bot(bot()), kind().action);
    let revoke = Intent::Revoke {
        by,
        scope,
        action,
        connection: target().connection().map(str::to_owned),
    };
    call(&bots, None, revoke, 5).await.unwrap();
    assert!(!bots.act(&starts("c2", "a2", "late"), 6).await.unwrap());
    let end = bots.card_end(&tenant(), &card("c2")).await.unwrap();
    let why = NotRun::RuleRevoked;
    let revoked = ActionOutcome::NotRun { why };
    assert!(
        matches!(end.unwrap().ending, CardEnding::Approved { outcome, .. } if outcome == revoked)
    );
}

#[tokio::test]
async fn a_card_that_ended_as_unknown_takes_the_first_late_report() {
    let dir = TempDir::new().unwrap();
    let bots = working(&dir.path().join(FILE)).await;
    answer(&bots, "t1", "t1.1", vec![action("c1")]).await;
    let approve = decides("c1", "a1", Verdict::Approve);
    call(&bots, None, approve, 2).await.unwrap();
    assert!(bots.act(&starts("c1", "a1", "claim"), 3).await.unwrap());
    let expire = Intent::ExpireCard {
        card: card("c1"),
        new: turn("a1"),
    };
    call(&bots, None, expire, 60_003).await.unwrap();
    let waiting = bots.thread(&tenant(), &thread("work")).await.unwrap();
    let not_found_out = Intent::EndAction {
        card: card("c1"),
        new: turn("a3"),
        report: ActionReport::NotFoundOut,
    };
    for (report, at) in [(acted("c1", "a2"), 70_000), (not_found_out, 80_000)] {
        call(&bots, None, report, at).await.unwrap();
        let end = bots.card_end(&tenant(), &card("c1")).await.unwrap();
        let CardEnding::Approved { outcome, .. } = end.unwrap().ending else {
            panic!()
        };
        let report = ActionReport::Done { result: None };
        let later = Later::Learned { at: 70_000, report };
        let why = Lost::Deadline;
        assert_eq!(outcome, ActionOutcome::Unknown { why, later });
    }
    let after = bots.thread(&tenant(), &thread("work")).await.unwrap();
    assert_eq!(after, waiting);
}

#[tokio::test]
async fn an_action_stays_unclear_when_nobody_can_find_out_any_more_how_it_ended() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join(FILE);
    let bots = working(&path).await;
    answer(&bots, "t1", "t1.1", vec![action("c1"), action("c2")]).await;
    let not_found_out = |id: &str| Intent::EndAction {
        card: card(id),
        new: turn(&format!("late {id}")),
        report: ActionReport::NotFoundOut,
    };
    for id in ["c1", "c2"] {
        let new = format!("ends {id}");
        let approve = decides(id, &new, Verdict::Approve);
        call(&bots, None, approve, 2).await.unwrap();
        assert!(bots.act(&starts(id, &new, id), 3).await.unwrap());
    }
    // Nobody waits for the first one any more when that is known. For the second somebody does.
    let expire = Intent::ExpireCard {
        card: card("c1"),
        new: turn("ends c1"),
    };
    call(&bots, None, expire, 60_003).await.unwrap();
    call(&bots, None, not_found_out("c1"), 80_000)
        .await
        .unwrap();
    call(&bots, None, not_found_out("c2"), 90_000)
        .await
        .unwrap();
    let store = SqliteStore::open(&path).unwrap();
    let tenant = tenant();
    let listed = store.places(&tenant, "bot.card_end", "unclear", "bot", None, 9);
    let ids: Vec<_> = listed
        .await
        .unwrap()
        .into_iter()
        .map(|(_, id)| id)
        .collect();
    assert_eq!(ids, ["c2", "c1"]);
}

#[tokio::test]
async fn a_question_that_is_put_off_delays_nothing_else_and_waits_after_a_stop() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join(FILE);
    let bots = working(&path).await;
    answer(&bots, "t1", "t1.1", vec![question("q1"), action("c1")]).await;
    let first = async || {
        let due = bots.due(u64::MAX, None, 9).await.unwrap();
        due.iter().map(|row| row.at).collect::<Vec<_>>()
    };
    let now = 1 + DEFAULT_AFTER;
    assert_eq!(first().await, [now]);
    let expire = Intent::ExpireQuestion {
        question: QuestionId::new("q1").unwrap(),
        new: turn("a1"),
    };
    let work = thread("work");
    bots.postpone(&tenant(), &work, now, now + 5).await.unwrap();
    assert_eq!(first().await, [now + 5]);
    // The card ends at its own time.
    let later = now + 2 * CARD_MS;
    bots.postpone(&tenant(), &work, now, later).await.unwrap();
    assert_eq!(first().await, [1 + CARD_MS]);

    for (key, to) in [("stop", Standing::Suspended), ("go", Standing::Active)] {
        act(&bots, standing(key, to), now).await.unwrap();
    }
    let reply = call(&bots, None, expire, now).await.unwrap();
    assert_eq!(reply, Reply::Done);
    // It has no time any more, and the owner can still answer it.
    assert_eq!(first().await, [1 + CARD_MS]);
    let row = bots.thread(&tenant(), &work).await.unwrap().unwrap();
    assert_eq!((row.asks().len(), row.question_due_at()), (2, None));
}

/// Runs one turn of the main thread to its end.
async fn directs(
    bots: &Host,
    id: &'static str,
    attempt: &'static str,
    deeds: Vec<Deed>,
) -> Vec<WhyNot> {
    let steps = [
        Do::Call(None, send("main", id)),
        Do::Start(start("main", id, id)),
        claim(attempt),
        result(attempt, "session", Vec::new(), deeds),
    ];
    for what in steps {
        act(bots, what, 1).await.unwrap();
    }
    let end = bots.turn_end(&tenant(), &turn(id)).await.unwrap().unwrap();
    end.refused.iter().map(|refused| refused.why).collect()
}

#[tokio::test]
async fn the_main_thread_hands_out_work_while_few_threads_are_active() {
    let dir = TempDir::new().unwrap();
    let (_, bots) = open(&dir.path().join(FILE)).await;
    act(&bots, create(), 0).await.unwrap();
    // Those without work do not count.
    call(&bots, None, opens("idle"), 0).await.unwrap();
    for number in 0..ACTIVE_THREADS_MAX - 1 {
        let id = format!("w{number}");
        call(&bots, None, opens(&id), 0).await.unwrap();
        call(&bots, None, send(&id, &id), 0).await.unwrap();
    }
    let deeds = vec![hands_out("side", "b1"), hands_out("late", "b2")];
    let refused = directs(&bots, "m1", "m1.1", deeds).await;
    assert_eq!(refused, [WhyNot::TooManyThreads]);
    let side = bots.thread(&tenant(), &thread("side")).await.unwrap();
    assert_eq!(side.unwrap().queue()[0].turn, turn("b1"));
    assert_eq!(bots.turn(&tenant(), &turn("b2")).await.unwrap(), None);

    // A thread that ends its work makes room.
    let (thread_id, turn_id) = (thread("w0"), turn("w0"));
    let cancel = Intent::CancelTurn {
        thread: thread_id,
        turn: turn_id,
    };
    call(&bots, None, cancel, 1).await.unwrap();
    let rename = Deed::Rename {
        thread: thread("idle"),
        title: Title::new("Later").unwrap(),
    };
    let deeds = vec![
        hands_out("late", "b2"),
        tells("late", "b3"),
        tells("nobody", "b4"),
        tells("main", "b5"),
        rename,
    ];
    let refused = directs(&bots, "m2", "m2.1", deeds).await;
    assert_eq!(refused, [WhyNot::NoThread, WhyNot::MainThread]);
    let late = bots.thread(&tenant(), &thread("late")).await.unwrap();
    assert_eq!(late.unwrap().queue().len(), 2);
    let idle = bots.thread(&tenant(), &thread("idle")).await.unwrap();
    assert_eq!(idle.unwrap().title().as_str(), "Later");
}

/// The stop and the result read the same rows. Whichever comes second sees the other.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stop_beside_a_result_leaves_no_work_that_starts_later() {
    let mut came_first = 0;
    for turn_only in [true, false].repeat(12) {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join(FILE);
        let bots = working(&path).await;
        act(&bots, Do::Start(start("work", "t1", "r1")), 1)
            .await
            .unwrap();
        act(&bots, claim("r1.1"), 1).await.unwrap();
        let goes_on = Deed::Continue {
            turn: turn("t2"),
            request: "next".into(),
        };
        let stop = if turn_only {
            Do::Call(
                None,
                Intent::CancelTurn {
                    thread: thread("work"),
                    turn: turn("t1"),
                },
            )
        } else {
            standing("stop", Standing::Suspended)
        };
        let mut both = JoinSet::new();
        for what in [result("r1.1", "s1", Vec::new(), vec![goes_on]), stop] {
            let (_, bots) = open(&path).await;
            both.spawn(async move { act(&bots, what, 2).await.unwrap() });
        }
        both.join_all().await;
        if !turn_only {
            // The Bot works again before anybody ended its work.
            act(&bots, standing("go", Standing::Active), 3)
                .await
                .unwrap();
            let withdraw = Intent::Withdraw {
                thread: thread("work"),
            };
            call(&bots, None, withdraw, 3).await.unwrap();
        }
        let end = async |id| bots.turn_end(&tenant(), &turn(id)).await.unwrap();
        let first = end("t1").await.unwrap();
        assert_eq!(first.ending, Ending::Succeeded { note: None });
        let why = if turn_only {
            WhyNot::TurnStopped
        } else {
            WhyNot::BotStopped
        };
        match (first.refused.as_slice(), end("t2").await) {
            ([refused], None) => {
                assert_eq!(refused.why, why);
                came_first += 1;
            }
            ([], Some(next)) => assert_eq!(next.ending, Ending::Cancelled),
            other => panic!("{other:?}"),
        }
        let row = bots.thread(&tenant(), &thread("work")).await.unwrap();
        assert!(row.unwrap().queue().is_empty());
    }
    eprintln!("the stop came first {came_first} times of 24");
}

#[tokio::test]
async fn what_was_said_goes_on_in_its_words_and_gets_reactions() {
    let dir = TempDir::new().unwrap();
    let (_, bots) = open(&dir.path().join(FILE)).await;
    act(&bots, create(), 0).await.unwrap();
    call(&bots, None, opens("work"), 0).await.unwrap();
    let deeds = vec![
        forwards("work", "b1", "m1"),
        forwards("work", "b2", "other"),
        reacts("m1", "1"),
        reacts("nobody", "1"),
    ];
    let refused = directs(&bots, "m1", "m1.1", deeds).await;
    assert_eq!(refused, [WhyNot::NoMessage; 2]);
    let deeds = vec![reacts("m1", "2"), reacts("m2", "1")];
    assert_eq!(directs(&bots, "m2", "m2.1", deeds).await, []);
    let given = bots.reactions(&tenant(), &turn("m1")).await.unwrap();
    assert_eq!(given.unwrap().to["m1"], ["1", "2"]);

    call(&bots, None, passes_on("m1", "f1"), 1).await.unwrap();
    let turn_of = async |id| bots.turn(&tenant(), &turn(id)).await.unwrap().unwrap();
    let (by_bot, by_owner) = (turn_of("b1").await, turn_of("f1").await);
    assert_eq!((&by_bot.root, &by_owner.root), (&turn("m1"), &turn("f1")));
    assert_eq!(by_owner.authority, Authority::Bot);
    let missing = call(&bots, None, passes_on("f1", "f2"), 1).await;
    assert!(matches!(missing, Err(Error::NotFound)), "{missing:?}");
}

#[tokio::test]
async fn threads_that_end_together_cost_the_main_thread_one_turn() {
    let dir = TempDir::new().unwrap();
    let (_, bots) = open(&dir.path().join(FILE)).await;
    act(&bots, create(), 0).await.unwrap();
    let deeds = vec![hands_out("a", "a1"), hands_out("b", "b1")];
    assert_eq!(directs(&bots, "m1", "m1.1", deeds).await, []);
    let ends = async |of: &'static str, id: &'static str, attempt: &'static str| {
        for what in [
            Do::Start(start(of, id, id)),
            claim(attempt),
            complete(attempt, of),
        ] {
            act(&bots, what, 1).await.unwrap();
        }
    };
    let due = async |at| {
        let rows = bots.reports_due(at, None, 9).await.unwrap();
        rows.into_iter().map(|row| row.key).collect::<Vec<_>>()
    };
    ends("a", "a1", "a1.1").await;
    let at = 1 + REPORT_MS;
    assert_eq!(due(at - 1).await, [""; 0]);
    assert_eq!(due(at).await, ["m1"]);
    let reply = call(&bots, None, news("m1", "n1"), at).await.unwrap();
    assert_eq!(reply, Reply::Turn(turn("n1")));
    assert_eq!(due(u64::MAX).await, [""; 0]);

    // The turn has not started, so it takes what comes later.
    ends("b", "b1", "b1.1").await;
    bots.postpone_reports(&tenant(), &turn("m1"), at + 5)
        .await
        .unwrap();
    assert_eq!(due(at).await, [""; 0]);
    let reply = call(&bots, None, news("m1", "n2"), at + 5).await.unwrap();
    assert_eq!(reply, Reply::Turn(turn("n1")));
    let told = bots.turn(&tenant(), &turn("n1")).await.unwrap().unwrap();
    let of = vec![turn("a1"), turn("b1")];
    assert_eq!(told.source, Source::Reports { of });
    let main = bots.thread(&tenant(), &thread("main")).await.unwrap();
    assert_eq!(main.unwrap().queue().len(), 1);
}

/// The owner cancels the second of two turns that the main thread handed to one thread.
#[tokio::test]
async fn a_result_is_told_when_the_work_after_it_is_cancelled() {
    let dir = TempDir::new().unwrap();
    let (_, bots) = open(&dir.path().join(FILE)).await;
    act(&bots, create(), 0).await.unwrap();
    let deeds = vec![hands_out("a", "a1"), tells("a", "a2")];
    assert_eq!(directs(&bots, "m1", "m1.1", deeds).await, []);
    for what in [
        Do::Start(start("a", "a1", "a1")),
        claim("a1.1"),
        complete("a1.1", "a"),
    ] {
        act(&bots, what, 1).await.unwrap();
    }
    assert_eq!(bots.reports_due(u64::MAX, None, 9).await.unwrap().len(), 0);
    let cancel = Intent::CancelTurn {
        thread: thread("a"),
        turn: turn("a2"),
    };
    call(&bots, None, cancel, 2).await.unwrap();
    let at = 2 + REPORT_MS;
    call(&bots, None, news("m1", "n1"), at).await.unwrap();
    let told = bots.turn(&tenant(), &turn("n1")).await.unwrap().unwrap();
    assert_eq!(
        told.source,
        Source::Reports {
            of: vec![turn("a1")]
        }
    );
}

#[tokio::test]
async fn one_effect_that_nobody_can_read_does_not_hide_the_others() {
    let dir = TempDir::new().unwrap();
    let (store, bots) = open(&dir.path().join(FILE)).await;
    act(&bots, create(), 0).await.unwrap();
    let broken = RowChange {
        area: "bot.effect".into(),
        key: "broken".into(),
        body: "?".into(),
        wake: Some(0),
        ..Default::default()
    };
    let other = TenantId::new("other").unwrap();
    byok_store::runs::write_rows(&*store, &other, Vec::new(), vec![broken])
        .await
        .unwrap();
    act(&bots, standing("stop", Standing::Suspended), 1)
        .await
        .unwrap();
    let effects = bots.effects(None, 9).await.unwrap();
    assert!(effects[0].effect.is_err());
    let stops = matches!(effects[1].effect, Ok(Effect::WithdrawWork { .. }));
    assert!(stops, "{effects:?}");
}

#[tokio::test]
async fn a_result_cannot_ask_under_a_name_that_is_in_use() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join(FILE);
    let bots = working(&path).await;
    answer(&bots, "t1", "t1.1", vec![action("c1")]).await;
    call(&bots, None, send("work", "t2"), 1).await.unwrap();
    for what in [Do::Start(start("work", "t2", "t2")), claim("t2.1")] {
        act(&bots, what, 1).await.unwrap();
    }
    let before = dump(&path);
    let taken = act(&bots, ask("t2.1", "s", vec![action("c1")]), 1).await;
    assert!(matches!(taken, Err(Error::IdTaken)), "{taken:?}");
    assert_eq!(dump(&path), before);
}

#[tokio::test]
async fn a_stored_message_keeps_its_images() {
    let dir = TempDir::new().unwrap();
    let (store, bots) = open(&dir.path().join(FILE)).await;
    let room = Room {
        blob: 1 << 20,
        tenant: 1 << 20,
        uploads: 1,
    };
    let blobs = FileBlobs::open(&dir.path().join("blobs"), room).unwrap();
    for image in [b"one", b"two", b"not"] {
        blob_rows::put(&*store, &blobs, &tenant(), image, 5)
            .await
            .unwrap();
    }
    let id = |image: &[u8]| BlobId::of(image).to_string();
    let shows = |new: &str, images: Vec<String>| {
        let mut send = send("main", new);
        if let Intent::Send { message, .. } = &mut send {
            message.images = images;
        }
        send
    };
    act(&bots, create(), 0).await.unwrap();
    for (number, unknown) in [id(b"else"), "image-1".into()].into_iter().enumerate() {
        let send = shows(&format!("bad{number}"), vec![unknown.clone()]);
        let refused = call(&bots, None, send, 0).await;
        assert!(matches!(refused, Err(Error::Blob(UnknownBlob(image))) if image == unknown));
    }
    let first = shows("t1", vec![id(b"one"), id(b"one")]);
    call(&bots, None, first, 0).await.unwrap();
    let start = Do::Start(start("main", "t1", "r1"));
    act(&bots, start, 1).await.unwrap();
    // The second of these joins the turn of the first.
    for (new, images) in [
        ("t2", vec![id(b"one")]),
        ("t3", vec![id(b"one"), id(b"two")]),
    ] {
        call(&bots, None, shows(new, images), 2).await.unwrap();
    }
    assert_eq!(bots.turn(&tenant(), &turn("t3")).await.unwrap(), None);

    call(&bots, None, opens("side"), 2).await.unwrap();
    let quote = Intent::Forward {
        thread: thread("side"),
        new: turn("f1"),
        audience: Audience::DirectOwner,
        what: PassOn::Message {
            turn: turn("t1"),
            id: "t1".into(),
        },
        note: None,
    };
    call(&bots, None, quote, 2).await.unwrap();
    let (tenant, one) = (tenant(), BlobId::of(b"one").hex());
    let names = store.places(&tenant, "blob-uses", "blob", &one, None, 9);
    let turns = names.await.unwrap().into_iter().map(|(_, key)| key);
    let turns: Vec<String> = turns
        .filter_map(|key| Some(key.split('/').nth(1)?.to_owned()))
        .collect();
    assert_eq!(turns, ["f1", "t1", "t2"]);

    let page = blob_rows::clean(&*store, &blobs, 5, None, 9).await;
    assert!(page.unwrap().failed.is_empty());
    for (image, stays) in [(b"one", true), (b"two", true), (b"not", false)] {
        let size = blobs.size(&tenant, BlobId::of(image)).await.unwrap();
        assert_eq!(size.is_some(), stays, "{image:?}");
    }
}
