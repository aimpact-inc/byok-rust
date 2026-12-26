//! What an interface reads: the right rows, only for the owner, and at the same cost after a long
//! past.
#![allow(clippy::unwrap_used)]

#[path = "../../byok-store/tests/contract/register.rs"]
mod register;
#[path = "support/stage.rs"]
mod stage;
mod support;

use byok_bot_collaboration::routine::New;
use byok_bot_collaboration::rules::*;
use byok_bot_collaboration::store::{Bots, Call, Error, Intent, Request};
use byok_bot_collaboration::turns::Said;
use byok_bot_collaboration::views::{
    Known, Listed, Located, Page, TurnView, Views, WORDS_MAX, Which,
};
use byok_bot_collaboration::{PersonId, ThreadId, TurnId};
use byok_host::schedule::Schedule;
use byok_store::testing::{Meter, Work as Cost};
use serde_json::json;
use stage::{Stage, bot, main_thread, owner, tenant};
use std::slice;

const NOW: u64 = 1_767_225_600_000;

fn id(name: &str) -> ThreadId {
    ThreadId::new(name).unwrap()
}

fn turn(name: &str) -> TurnId {
    TurnId::new(name).unwrap()
}

fn stranger() -> PersonId {
    PersonId::new("other").unwrap()
}

fn views(stage: &Stage) -> Views {
    Views::new(stage.store())
}

async fn command(stage: &Stage, intent: Intent) {
    let (host, tenant) = (stage.host(), tenant());
    let call = Call::of_host(intent);
    let done = host.command(&tenant, &owner(), &call, stage.now()).await;
    done.unwrap();
}

async fn routine(stage: &Stage, name: &str) {
    let schedule = json!({"minute": 0, "hour": 12, "tz": "UTC"});
    let new = New {
        id: id(name),
        bot: bot(),
        schedule: serde_json::from_value::<Schedule>(schedule).unwrap(),
        prompt: Prompt::new("Report").unwrap(),
        work_class: None,
    };
    let (routines, now) = (stage.routines(), stage.now());
    let made = routines.create(&tenant(), &owner(), &new, now).await;
    made.unwrap();
}

async fn open(stage: &Stage, name: &str) {
    let intent = Intent::OpenThread {
        bot: bot(),
        id: id(name),
        routine: false,
        title: Title::new(name).unwrap(),
        provider: None,
        availability: ProviderAvailability::Available,
    };
    command(stage, intent).await;
}

async fn close(stage: &Stage, name: &str) {
    let intent = Intent::CloseThread {
        thread: id(name),
        routine_active: false,
    };
    command(stage, intent).await;
}

async fn say(stage: &Stage, thread: &ThreadId, name: &str) {
    let said = Said {
        thread: thread.clone(),
        new: turn(name),
        message: Message {
            id: name.into(),
            text: format!("ask {name}"),
            quoted: Vec::new(),
            images: Vec::new(),
            received_at: stage.now(),
        },
        request: Request {
            key: name.into(),
            digest: name.into(),
        },
        coalesce: Coalesce::new(10_000, 8, 1024, 32_768).unwrap(),
    };
    let (host, tenant) = (stage.host(), tenant());
    let reply = host.say(&tenant, &owner(), said, stage.now()).await;
    assert_eq!(reply.unwrap(), Reply::Turn(turn(name)));
}

/// The owner writes, and the Bot answers a second later.
async fn talk(stage: &mut Stage, thread: &ThreadId, name: &str, answer: &str) {
    say(stage, thread, name).await;
    let work = stage.work().await.remove(0);
    stage.claim(&work).await;
    stage.pass(1000);
    stage.complete(&work, answer).await;
}

#[tokio::test]
async fn a_list_shows_what_moved_last_first() {
    let mut stage = Stage::new(NOW).await;
    let (tenant, owner) = (tenant(), owner());
    routine(&stage, "routine").await;
    stage.pass(1);
    for name in ["closed", "answered", "quiet"] {
        open(&stage, name).await;
        stage.pass(1);
    }
    talk(&mut stage, &id("answered"), "a1", "done").await;
    close(&stage, "closed").await;
    talk(&mut stage, &main_thread(), "m1", &"ü".repeat(300)).await;
    say(&stage, &main_thread(), "m2").await;

    let views = views(&stage);
    let bots = views.bots(&tenant, &owner, NOW, None, 9).await.unwrap();
    assert_eq!((bots.items.len(), bots.next), (1, None));
    let shown = &bots.items[0];
    assert_eq!(shown.profile.name, "Ada");
    assert_eq!(shown.main.thread.id(), &main_thread());
    assert_eq!(shown.main.words, Some("ü".repeat(WORDS_MAX)));
    assert!(matches!(shown.main.status, Status::Waiting { .. }));
    let latest = shown.latest.as_ref().unwrap();
    assert_eq!((&latest.turn.id, &latest.end), (&turn("m2"), &None));
    assert!(shown.has_work && !shown.needs_you);

    let first = views
        .threads(&tenant, &owner, (&bot(), Listed::All), None, 2)
        .await;
    let first = first.unwrap();
    let after = first.next.as_ref();
    let rest = views
        .threads(&tenant, &owner, (&bot(), Listed::All), after, 2)
        .await;
    let rest = rest.unwrap();
    assert_eq!(rest.next, None);
    let mut seen = Vec::new();
    for shown in first.items.into_iter().chain(rest.items) {
        seen.push((shown.thread.id().to_string(), shown.status, shown.words));
    }
    let listed = (&bot(), Listed::Unseen);
    let unseen = views.threads(&tenant, &owner, listed, None, 9).await;
    let unseen = unseen.unwrap().items;
    assert_eq!((unseen.len(), unseen[0].thread.id()), (1, &id("answered")));
    assert!(shown.has_results);
    let routines = views.routines(&tenant, &owner, &bot(), None, 9).await;
    let shown = &routines.unwrap().items[0];
    assert_eq!(shown.routine.id, id("routine"));
    assert!(matches!(shown.thread.status, Status::Idle(_)));
    let noon = NOW + 12 * 60 * 60 * 1000;
    let expected = [
        // It closed in the millisecond in which the answer came, so its name decides.
        (
            "answered",
            Status::ReadyForReview { turn: turn("a1") },
            Some("done"),
        ),
        (
            "closed",
            Status::Resolved {
                closed_at: NOW + 1004,
            },
            None,
        ),
        ("quiet", Status::Idle(Idle::Quiet), None),
        (
            "routine",
            Status::Idle(Idle::Scheduled { next_run_at: noon }),
            None,
        ),
    ];
    let expected = expected.map(|(name, status, words)| {
        let words = words.map(ToOwned::to_owned);
        (name.to_owned(), status, words)
    });
    assert_eq!(seen, expected);
}

#[tokio::test]
async fn a_bot_that_needs_its_owner_says_so() {
    let mut stage = Stage::new(NOW).await;
    say(&stage, &main_thread(), "m1").await;
    let work = stage.work().await.remove(0);
    let views = views(&stage);
    let (tenant, owner) = (tenant(), owner());

    let shown = views.thread(&tenant, &owner, &main_thread()).await.unwrap();
    assert_eq!(shown.status, Status::Working { turn: turn("m1") });
    let attempt = views.attempt(&tenant, &owner, &main_thread()).await;
    let attempt = attempt.unwrap().unwrap();
    for known in [Known::Attempt(&attempt), Known::Turn(&turn("m1"))] {
        let found = views.locate(&tenant, &owner, known).await.unwrap();
        let expected = Located {
            bot: bot(),
            thread: main_thread(),
            turn: turn("m1"),
        };
        assert_eq!(found, expected);
    }

    stage.claim(&work).await;
    let question = json!({"ask_user": {"question": "Which one?", "answerKind": "text"}});
    stage.complete_with(&work, "", question).await;
    let bots = views.bots(&tenant, &owner, NOW, None, 9).await.unwrap();
    let shown = &bots.items[0];
    assert!(shown.needs_you && !shown.has_work);
    let status = &shown.main.status;
    let asks = matches!(status, Status::NeedsYou(Need::Question { .. }));
    assert!(asks, "{status:?}");
    let attempt = views.attempt(&tenant, &owner, &main_thread()).await;
    assert_eq!(attempt.unwrap(), None);
    let listed = (&bot(), Listed::NeedsYou);
    let threads = views.threads(&tenant, &owner, listed, None, 9).await;
    assert_eq!(threads.unwrap().items, slice::from_ref(&shown.main));
    let latest = shown.latest.as_ref().unwrap();
    assert_eq!(latest.questions[0].question.text, "Which one?");
    assert_eq!((&latest.questions[0].end, latest.cards.len()), (&None, 0));
}

/// Work of a Bot by itself, which wants to open a thread.
async fn wants_a_thread(stage: &mut Stage, name: &str) {
    let intent = Intent::Trigger {
        thread: main_thread(),
        new: turn(name),
        request: "It is time.".into(),
        authority: Authority::Owner,
        audience: byok_bot_collaboration::rules::Audience::DirectOwner,
        work_class: byok_bot_collaboration::rules::WorkClass::Maintenance,
    };
    // The Host does this itself.
    let bots = Bots::new(stage.host().runs().clone());
    let call = Call::of_host(intent);
    let done = bots.execute(&tenant(), &call, stage.now()).await;
    done.unwrap();
    let work = stage.work().await.remove(0);
    stage.claim(&work).await;
    let document = json!({"open_thread": [{
        "localId": "a", "title": "Work", "request": "do it", "provider": "fast", "reason": "fast",
    }]});
    stage.complete_with(&work, "", document).await;
}

async fn set_mode(stage: &Stage, mode: Mode) {
    command(stage, Intent::SetMode { bot: bot(), mode }).await;
}

#[tokio::test]
async fn what_an_observing_bot_would_have_done_is_listed() {
    let mut stage = Stage::new(NOW).await;
    set_mode(&stage, Mode::Observe).await;
    for name in ["one", "two"] {
        wants_a_thread(&mut stage, name).await;
        stage.pass(1);
    }
    let page = views(&stage)
        .observed(&tenant(), &owner(), &bot(), None, 9)
        .await;
    let items = page.unwrap().items;
    let turns: Vec<_> = items.iter().map(|shown| shown.turn.id.as_str()).collect();
    assert_eq!(turns, ["two", "one"]);
    let refused = &items[0].end.as_ref().unwrap().refused[0];
    assert_eq!(refused.why, WhyNot::OnlyObserves);
    assert!(matches!(refused.wanted, Wanted::Deed(Deed::Open { .. })));
}

fn kind(action: &str) -> Kind {
    Kind {
        action: action.into(),
        contract: "1".into(),
        repeatable: true,
    }
}

async fn allow(stage: &Stage, action: &str) {
    let intent = Intent::Allow {
        by: owner(),
        scope: Scope::Bot(bot()),
        kind: kind(action),
        target: Target::NoAccount,
    };
    command(stage, intent).await;
}

async fn revoke(stage: &Stage, action: &str) {
    let intent = Intent::Revoke {
        by: owner(),
        scope: Scope::Bot(bot()),
        action: action.into(),
        connection: None,
    };
    command(stage, intent).await;
}

#[tokio::test]
async fn only_rules_that_hold_are_listed() {
    let stage = Stage::new(NOW).await;
    for action in ["old", "new", "gone"] {
        allow(&stage, action).await;
        stage.pass(1);
    }
    revoke(&stage, "gone").await;
    let views = views(&stage);
    for (person, expected) in [(owner(), vec!["new", "old"]), (stranger(), vec![])] {
        let rules = views.rules(&tenant(), &person, None, 9).await.unwrap();
        let actions: Vec<_> = rules.items.iter().map(Rule::action).collect();
        assert_eq!(actions, expected);
    }
}

fn ordinals(page: &Page<TurnView, Which>) -> Vec<u64> {
    page.items.iter().map(|shown| shown.turn.ordinal).collect()
}

#[tokio::test]
async fn a_thread_can_be_read_in_both_directions() {
    let mut stage = Stage::new(NOW).await;
    let (tenant, owner, main) = (tenant(), owner(), main_thread());
    let views = views(&stage);
    let read = async |which, limit| {
        let page = views.turns(&tenant, &owner, &main, which, limit).await;
        page.unwrap()
    };
    for which in [Which::Newest, Which::Before(3), Which::After(0)] {
        let page = read(which, 2).await;
        assert_eq!((ordinals(&page), page.next), (vec![], None));
    }
    for number in 1..=5 {
        let name = format!("m{number}");
        talk(&mut stage, &main, &name, &format!("answer {number}")).await;
    }
    for (which, limit, expected, next) in [
        (Which::Newest, 2, vec![4, 5], Some(Which::Before(4))),
        (Which::Before(4), 2, vec![2, 3], Some(Which::Before(2))),
        (Which::Before(2), 2, vec![1], None),
        (Which::Before(1), 2, vec![], None),
        (Which::Before(u64::MAX), 9, vec![1, 2, 3, 4, 5], None),
        (Which::After(0), 2, vec![1, 2], Some(Which::After(2))),
        (Which::After(3), 2, vec![4, 5], None),
        (Which::After(u64::MAX), 2, vec![], None),
    ] {
        let page = read(which, limit).await;
        assert_eq!((ordinals(&page), page.next), (expected, next), "{which:?}");
    }
    let shown = read(Which::Newest, 1).await.items.remove(0);
    assert_eq!(shown.answer.unwrap().text, "answer 5");
    assert!(matches!(
        shown.end.unwrap().ending,
        Ending::Succeeded { .. }
    ));
}

#[tokio::test]
async fn nobody_but_the_owner_sees_anything() {
    let mut stage = Stage::new(NOW).await;
    say(&stage, &main_thread(), "m1").await;
    stage.work().await;
    let views = views(&stage);
    let (tenant, main) = (tenant(), main_thread());
    let attempt = views.attempt(&tenant, &owner(), &main).await;
    let attempt = attempt.unwrap().unwrap();

    let other = stranger();
    let bots = views.bots(&tenant, &other, NOW, None, 9).await.unwrap();
    assert_eq!(bots.items, []);
    let refused = [
        views.thread(&tenant, &other, &main).await.err(),
        views
            .threads(&tenant, &other, (&bot(), Listed::All), None, 9)
            .await
            .err(),
        views
            .turns(&tenant, &other, &main, Which::Newest, 9)
            .await
            .err(),
        views.attempt(&tenant, &other, &main).await.err(),
        views
            .locate(&tenant, &other, Known::Turn(&turn("m1")))
            .await
            .err(),
        views
            .locate(&tenant, &other, Known::Attempt(&attempt))
            .await
            .err(),
        views.routines(&tenant, &other, &bot(), None, 9).await.err(),
        views.observed(&tenant, &other, &bot(), None, 9).await.err(),
        views
            .unclear(&tenant, &other, &bot(), NOW, None, 9)
            .await
            .err(),
        views
            .undelivered(&tenant, &other, &bot(), NOW, None, 9)
            .await
            .err(),
    ];
    for refused in refused {
        assert!(matches!(refused, Some(Error::NotFound)), "{refused:?}");
    }
}

/// What each read costs after so many turns and closed threads.
async fn costs(past: usize) -> Vec<(&'static str, Cost)> {
    let mut stage = Stage::new(NOW).await;
    let main = main_thread();
    for number in 0..past {
        let name = format!("t{number}");
        open(&stage, &name).await;
        talk(&mut stage, &id(&name), &format!("{name}-1"), "done").await;
        close(&stage, &name).await;
        talk(&mut stage, &main, &format!("m{number}"), "done").await;
        routine(&stage, &format!("r{number}")).await;
        let (tenant, id) = (tenant(), id(&format!("r{number}")));
        let (routines, now) = (stage.routines(), stage.now());
        let ended = routines.edit(&tenant, &owner(), &id, &Edit::End, now).await;
        ended.unwrap();
        allow(&stage, &name).await;
        if number > 1 {
            revoke(&stage, &name).await;
        }
        set_mode(&stage, Mode::Observe).await;
        wants_a_thread(&mut stage, &format!("o{number}")).await;
        set_mode(&stage, Mode::Auto).await;
    }
    say(&stage, &main, "last").await;
    stage.work().await;
    let store = stage.store();
    let meter = Meter::new((*store).clone());
    let views = Views::new(store);
    let (tenant, owner) = (tenant(), owner());
    let (bots, found) = meter
        .measure(views.bots(&tenant, &owner, NOW, None, 2))
        .await;
    assert_eq!(found.unwrap().items.len(), 1);
    let bot = bot();
    let threads = views.threads(&tenant, &owner, (&bot, Listed::All), None, 2);
    let (threads, found) = meter.measure(threads).await;
    assert_eq!(found.unwrap().items.len(), 2);
    let mut costs = vec![("bots", bots), ("threads", threads)];
    for (what, which) in [
        ("newest turns", Which::Newest),
        ("older turns", Which::Before(3)),
        ("newer turns", Which::After(1)),
    ] {
        let turns = views.turns(&tenant, &owner, &main, which, 2);
        let (turns, found) = meter.measure(turns).await;
        assert_eq!(found.unwrap().items.len(), 2, "{what}");
        costs.push((what, turns));
    }
    let routines = views.routines(&tenant, &owner, &bot, None, 2);
    let (routines, found) = meter.measure(routines).await;
    assert_eq!(found.unwrap().items.len(), 2);
    let (rules, found) = meter.measure(views.rules(&tenant, &owner, None, 2)).await;
    assert_eq!(found.unwrap().items.len(), 2);
    let observed = views.observed(&tenant, &owner, &bot, None, 2);
    let (observed, found) = meter.measure(observed).await;
    assert_eq!(found.unwrap().items.len(), 2);
    costs.extend([
        ("routines", routines),
        ("rules", rules),
        ("observed", observed),
    ]);
    let unclear = views.unclear(&tenant, &owner, &bot, NOW, None, 2);
    let (unclear, found) = meter.measure(unclear).await;
    assert_eq!(found.unwrap().items, []);
    let undelivered = views.undelivered(&tenant, &owner, &bot, NOW, None, 2);
    let (undelivered, found) = meter.measure(undelivered).await;
    assert_eq!(found.unwrap().items, []);
    costs.extend([("unclear", unclear), ("undelivered", undelivered)]);
    let attempt = views.attempt(&tenant, &owner, &main);
    let (cost, attempt) = meter.measure(attempt).await;
    costs.push(("attempt", cost));
    let attempt = attempt.unwrap().unwrap();
    let locate = views.locate(&tenant, &owner, Known::Attempt(&attempt));
    let (cost, found) = meter.measure(locate).await;
    found.unwrap();
    costs.push(("locate", cost));
    costs
}

#[tokio::test]
async fn no_read_costs_more_after_ten_times_the_past() {
    let short = costs(3).await;
    for ((name, cost), (_, long)) in short.iter().zip(costs(30).await) {
        eprintln!("{cost:?} {name}");
        assert_eq!((cost.scanned, cost.rows_written), (0, 0), "{name}");
        assert_eq!(*cost, long, "{name}");
    }
}
