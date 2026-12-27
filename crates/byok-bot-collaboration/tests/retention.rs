//! What the clean-up of a Bot forgets, in a real SQLite file. The names in brackets are the cases of
//! the TypeScript version, in `retention-vectors.test-support.ts`.
#![allow(clippy::unwrap_used)]

#[path = "../../byok-store/tests/contract/register.rs"]
mod register;
mod support;

use byok_bot_collaboration::rules::*;
use byok_bot_collaboration::store::{Bots, Call, Error, Intent, Request, Start, Started};
use byok_bot_collaboration::{BotId, PersonId, ThreadId, TurnId};
use byok_kernel::retention::{Keep, TooShort};
use byok_kernel::{InstallationId, RunId, TenantId};
use byok_store::runs::{RowChange, WakingRow, write_rows};
use byok_store::testing::{self, Meter, Work, dump};
use byok_store::{SqliteStore, StoreError};
use std::path::Path;
use std::sync::Arc;
use tempfile::TempDir;

const FILE: &str = "byok.sqlite";
const DAY: u64 = 24 * 60 * 60 * 1000;
const WEEK: u64 = 7 * DAY;

fn tenant() -> TenantId {
    TenantId::new("tenant").unwrap()
}

fn turn(id: &str) -> TurnId {
    TurnId::new(id).unwrap()
}

fn main_thread() -> ThreadId {
    ThreadId::new("main").unwrap()
}

fn device() -> InstallationId {
    InstallationId::new("device").unwrap()
}

/// A Bot whose main thread is empty.
async fn open(path: &Path) -> (Arc<SqliteStore>, Bots) {
    let store = Arc::new(SqliteStore::open(path).unwrap());
    testing::relax(&store);
    register::register(&*store, &tenant(), &device()).await;
    let bots = support::bots(store.clone());
    let create = Intent::CreateBot {
        bot: BotId::new("bot").unwrap(),
        main: main_thread(),
        title: Title::new("Main").unwrap(),
    };
    request(&bots, "create", create, 0).await.unwrap();
    (store, bots)
}

async fn request(bots: &Bots, key: &str, intent: Intent, now: u64) -> Result<Reply, Error> {
    let call = Call {
        request: Some(Request {
            key: key.into(),
            digest: key.into(),
        }),
        ..Call::of_host(intent)
    };
    bots.execute(&tenant(), &call, now).await
}

fn send(new: &str) -> Intent {
    Intent::Send {
        thread: main_thread(),
        new: turn(new),
        sender: "owner".into(),
        audience: byok_bot_collaboration::rules::Audience::DirectOwner,
        message: Message {
            id: new.into(),
            text: new.into(),
            quoted: Vec::new(),
            images: Vec::new(),
            received_at: 0,
        },
        coalesce: Some(
            Coalesce::new(
                Coalesce::WINDOW_MS,
                Coalesce::MAX_MESSAGES,
                Coalesce::MAX_BYTES,
                1 << 20,
            )
            .unwrap(),
        ),
    }
}

/// Keeps the thread busy, so that messages wait in one turn.
async fn work(bots: &Bots) {
    request(bots, "work", send("work"), 0).await.unwrap();
    let start = Start {
        thread: main_thread(),
        turn: turn("work"),
        run: RunId::new("run").unwrap(),
        owner: PersonId::new("owner").unwrap(),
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
        wait: WEEK,
        basis: Vec::new(),
        beside: Vec::new(),
    };
    let started = bots
        .start(
            &tenant(),
            &start,
            &|_| Ok(support::offer("request", "model", "policy")),
            0,
        )
        .await;
    assert_eq!(started.unwrap(), Started::Run);
}

fn cancel(id: &str) -> Intent {
    Intent::CancelTurn {
        thread: main_thread(),
        turn: turn(id),
    }
}

/// Every page of a clean-up. Nothing fails.
async fn clean(bots: &Bots, keep: Keep, now: u64) {
    let mut after: Option<WakingRow> = None;
    loop {
        let page = bots.clean(keep, now, after.as_ref(), 2).await.unwrap();
        assert!(page.failed.is_empty(), "{:?}", page.failed);
        after = page.next;
        if after.is_none() {
            return;
        }
    }
}

fn is_expired(answer: &Result<Reply, Error>) -> bool {
    matches!(answer, Err(Error::Refused(Refusal::RequestExpired)))
}

/// ["replays a moved command record, and refuses a retired Turn id at admission until the end",
/// "refuses the id of a retired batch member when it returns as a Turn", "keeps the record of a
/// command whose root is still in the state" and "refuses a short retention"]
#[tokio::test]
async fn a_late_repetition_gets_its_answer_for_a_week_and_never_acts_again() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join(FILE);
    let (_, bots) = open(&path).await;
    work(&bots).await;
    // The second message joins the turn of the first one.
    for key in ["m1", "m2"] {
        let reply = request(&bots, key, send(key), 1).await.unwrap();
        assert_eq!(reply, Reply::Turn(turn("m1")));
    }
    let stands = |standing| Intent::SetStanding {
        bot: BotId::new("bot").unwrap(),
        standing,
    };
    let (stop, go) = (stands(Standing::Suspended), stands(Standing::Active));

    // The turn waits for two weeks, so both requests still need their answer.
    let keep = Keep::DEFAULT;
    clean(&bots, keep, 1 + WEEK).await;
    clean(&bots, keep, 2 * WEEK).await;
    for key in ["m1", "m2"] {
        let again = request(&bots, key, send("other"), 2 * WEEK).await.unwrap();
        assert_eq!(again, Reply::Turn(turn("m1")));
    }
    let end = 2 * WEEK + DAY;
    let receipt = request(&bots, "cancel", cancel("m1"), end).await.unwrap();
    assert_eq!(
        receipt,
        Reply::Cancel(TurnCancelResult {
            turn_id: turn("m1"),
            result: CancelOutcome::Cancelled
        })
    );
    let before = dump(&path);
    assert_eq!(
        request(&bots, "cancel", cancel("m1"), end + 1)
            .await
            .unwrap(),
        receipt
    );
    assert_eq!(dump(&path), before);
    request(&bots, "stop", stop.clone(), end).await.unwrap();
    request(&bots, "go", go, end).await.unwrap();

    // A product that keeps answers for longer.
    let longer = Keep::from_ms(WEEK + DAY).unwrap();
    assert_eq!(Keep::from_ms(WEEK - 1), Err(TooShort));
    for (keep, now) in [
        (keep, end + WEEK - 1),
        (longer, end + WEEK),
        (longer, end + WEEK + DAY - 1),
    ] {
        clean(&bots, keep, now).await;
        for key in ["m1", "m2"] {
            let again = request(&bots, key, send("other"), now).await.unwrap();
            assert_eq!(again, Reply::Turn(turn("m1")));
        }
    }

    let late = end + WEEK + DAY;
    for now in [late, 100 * late] {
        clean(&bots, longer, now).await;
        let left = dump(&path);
        for key in ["m1", "m2"] {
            let again = request(&bots, key, send("other"), now).await;
            assert!(is_expired(&again), "{again:?}");
        }
        // Without its receipt, this one would stop the Bot again.
        let again = request(&bots, "stop", stop.clone(), now).await;
        assert!(is_expired(&again), "{again:?}");
        assert_eq!(dump(&path), left);
    }
    // What the owner wrote stays, and how it ended.
    let kept = bots.turn(&tenant(), &turn("m1")).await.unwrap().unwrap();
    let Source::Owner { messages, .. } = kept.source else {
        panic!("{kept:?}")
    };
    assert_eq!(messages.len(), 2);
    let kept = bots.turn_end(&tenant(), &turn("m1")).await.unwrap();
    assert_eq!(kept.unwrap().ending, Ending::Cancelled);
}

/// Requests whose answers can go, those whose turn still waits, and new ones.
async fn past(bots: &Bots, count: usize) {
    for number in 0..count {
        let (old, new) = (format!("old-{number:03}"), format!("new-{number:03}"));
        request(bots, &old, send(&old), 1).await.unwrap();
        let end = format!("cancel-{number:03}");
        request(bots, &end, cancel(&old), 1).await.unwrap();
        request(bots, &new, send(&new), WEEK).await.unwrap();
        let end = format!("late-{number:03}");
        request(bots, &end, cancel(&new), WEEK).await.unwrap();
    }
    request(bots, "waits", send("waits"), 1).await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_kill_at_any_commit_of_a_clean_up_loses_nothing_that_was_not_due() {
    const TEST: &str = "a_kill_at_any_commit_of_a_clean_up_loses_nothing_that_was_not_due";
    const NOW: u64 = 1 + WEEK;
    if let Some(point) = testing::point() {
        let store = SqliteStore::open(Path::new(FILE)).unwrap();
        testing::relax(&store);
        testing::stop_at_commit(&store, point);
        return clean(&support::bots(Arc::new(store)), Keep::DEFAULT, NOW).await;
    }
    let prepared = TempDir::new().unwrap();
    let path = prepared.path().join(FILE);
    let (store, bots) = open(&path).await;
    past(&bots, 2).await;
    let before = dump(&path);
    drop((store, bots));
    let copy = || {
        let dir = TempDir::new().unwrap();
        for entry in std::fs::read_dir(prepared.path()).unwrap() {
            let entry = entry.unwrap();
            std::fs::copy(entry.path(), dir.path().join(entry.file_name())).unwrap();
        }
        dir
    };
    let again = async |path: &Path| {
        let bots = support::bots(Arc::new(SqliteStore::open(path).unwrap()));
        clean(&bots, Keep::DEFAULT, NOW).await;
    };
    let whole = copy();
    again(&whole.path().join(FILE)).await;
    let after = dump(&whole.path().join(FILE));
    // The Bot, both old messages and both cancellations. One turn waits, and gets a later time.
    let changed = before.iter().zip(&after).filter(|(old, new)| old != new);
    assert_eq!((before.len(), changed.count()), (after.len(), 6));

    let mut stopped = 0;
    for point in 0.. {
        let dir = copy();
        let path = dir.path().join(FILE);
        let killed = testing::kill_at_write(TEST, dir.path(), point);
        // Each row is as it was or as it has to be.
        for (row, (old, new)) in dump(&path).iter().zip(before.iter().zip(&after)) {
            assert!(row == old || row == new, "commit {point}: {row}");
        }
        again(&path).await;
        assert_eq!(dump(&path), after, "after commit {point}");
        if !killed {
            break;
        }
        stopped += 1;
    }
    // Each of the six rows has a transaction of its own.
    assert_eq!(stopped, 6 * 2);
}

/// The cost of one page, and of a message that comes in between.
async fn costs(count: usize) -> [Work; 2] {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join(FILE);
    let (store, bots) = open(&path).await;
    past(&bots, count).await;
    drop((store, bots));
    let meter = Meter::new(SqliteStore::open(&path).unwrap());
    let bots = support::bots(Arc::new(meter.store().clone()));
    let page = bots.clean(Keep::DEFAULT, 1 + WEEK, None, 5);
    let (page, cleaned) = meter.measure(page).await;
    assert!(cleaned.unwrap().next.is_some());
    let (message, sent) = meter
        .measure(request(&bots, "now", send("now"), 1 + WEEK))
        .await;
    sent.unwrap();
    [page, message]
}

#[tokio::test]
async fn a_page_of_a_clean_up_costs_the_same_after_any_past() {
    let short = costs(10).await;
    let long = costs(100).await;
    eprintln!("{short:?}");
    assert_eq!(short, long);
    assert_eq!((short[0].scanned, short[0].rows_written), (0, 5));
}

#[tokio::test]
async fn a_receipt_that_nobody_can_read_stays_and_does_not_hide_the_others() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join(FILE);
    let (store, bots) = open(&path).await;
    let broken = RowChange {
        area: "bot.receipt".into(),
        key: "broken".into(),
        body: "{}".into(),
        wake: Some(0),
        ..RowChange::default()
    };
    write_rows(&*store, &tenant(), Vec::new(), vec![broken])
        .await
        .unwrap();
    let first = bots.clean(Keep::DEFAULT, WEEK, None, 1).await.unwrap();
    let [(row, StoreError::Backend(_))] = &first.failed[..] else {
        panic!("{first:?}")
    };
    assert_eq!(row.key, "broken");
    let after = first.next.as_ref();
    let second = bots.clean(Keep::DEFAULT, WEEK, after, 9).await.unwrap();
    assert!(second.failed.is_empty() && second.next.is_none());
    let again = Intent::CreateBot {
        bot: BotId::new("bot").unwrap(),
        main: main_thread(),
        title: Title::new("Main").unwrap(),
    };
    assert!(is_expired(&request(&bots, "create", again, WEEK).await));
}
