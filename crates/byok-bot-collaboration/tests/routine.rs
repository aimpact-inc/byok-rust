//! Turns that start at planned times: the cases of the TypeScript SDK (`routine-vectors`,
//! `routines.test`) on the rows of this Host, and what is decided differently here.
#![allow(clippy::unwrap_used)]

#[path = "../../byok-store/tests/contract/register.rs"]
mod register;
#[path = "support/stage.rs"]
mod stage;
mod support;

use byok_bot_collaboration::routine::{Error, New};
use byok_bot_collaboration::rules::*;
use byok_bot_collaboration::store::{self, Bots, Call, Intent};
use byok_bot_collaboration::{PersonId, ThreadId, TurnId};
use byok_host::schedule::Schedule;
use serde_json::{Value, json};
use stage::{Stage, bot, main_thread, owner, tenant};

const DAY: u64 = 24 * 60 * 60 * 1000;
const HOUR: u64 = 60 * 60 * 1000;
/// 1 January 2026, 0:00 in UTC.
const NOW: u64 = 1_767_225_600_000;
/// The first start of [`daily`].
const FIRST: u64 = NOW + 12 * HOUR;

fn schedule(fields: Value) -> Schedule {
    serde_json::from_value(fields).unwrap()
}

fn daily() -> Schedule {
    schedule(json!({"minute": 0, "hour": 12, "tz": "UTC"}))
}

fn id(name: &str) -> ThreadId {
    ThreadId::new(name).unwrap()
}

fn new(name: &str) -> New {
    New {
        id: id(name),
        bot: bot(),
        schedule: daily(),
        prompt: Prompt::new("Daily report\nShort.").unwrap(),
        work_class: None,
    }
}

/// A Host with one routine.
async fn stage() -> Stage {
    let stage = Stage::new(NOW).await;
    let routines = stage.routines();
    let (tenant, new) = (tenant(), new("r"));
    let made = routines.create(&tenant, &owner(), &new, NOW).await;
    made.unwrap();
    stage
}

async fn routine(stage: &Stage) -> Routine {
    let routine = stage.routines().get(&tenant(), &id("r")).await;
    routine.unwrap().unwrap()
}

async fn edit(stage: &Stage, edit: Edit) -> Result<(), Error> {
    let routines = stage.routines();
    let (tenant, id, now) = (tenant(), id("r"), stage.now());
    routines.edit(&tenant, &owner(), &id, &edit, now).await
}

fn prompt(text: &str) -> Edit {
    Edit::Change {
        schedule: None,
        prompt: Some(Prompt::new(text).unwrap()),
    }
}

fn at(schedule: Schedule) -> Edit {
    Edit::Change {
        schedule: Some(schedule),
        prompt: None,
    }
}

async fn start_at(stage: &Stage, now: u64) {
    stage.set(now);
    // A second Host, or a repetition, starts nothing more.
    for _ in 0..2 {
        let failed = stage.routines().advance(now).await.unwrap();
        assert!(failed.is_empty(), "{failed:?}");
    }
}

/// The turn of the latest start, whether it was late, and its planned time.
async fn started(stage: &Stage) -> (TurnId, bool, u64) {
    let last = routine(stage).await.last.unwrap();
    let Became::Turn { turn, is_late } = last.became else {
        panic!("{last:?}")
    };
    (turn, is_late, last.planned)
}

async fn request(stage: &Stage, turn: &TurnId) -> String {
    let Source::Event { request } = stage.turn(turn).await.source else {
        panic!()
    };
    request
}

#[tokio::test]
async fn a_time_starts_once_and_says_when_it_is_late() {
    let mut stage = stage().await;
    let before = routine(&stage).await;
    assert_eq!(before.next, Some(FIRST));
    assert_eq!(stage.routines().next_wake().await.unwrap(), Some(FIRST));
    start_at(&stage, FIRST - 1).await;
    assert_eq!(routine(&stage).await, before);

    start_at(&stage, FIRST + 60_000).await;
    let (turn, is_late, planned) = started(&stage).await;
    assert_eq!((is_late, planned), (false, FIRST));
    assert_eq!(request(&stage, &turn).await, "Daily report\nShort.");
    assert_eq!(stage.turn(&turn).await.authority, Authority::Owner);
    assert_eq!(routine(&stage).await.next, Some(FIRST + DAY));
    let work = stage.work().await.remove(0);
    stage.claim(&work).await;
    stage.complete(&work, "report").await;
    let ending = stage.ending(&turn).await;
    assert!(matches!(ending, Some(Ending::Succeeded { .. })));

    start_at(&stage, FIRST + DAY + 60_001).await;
    let (turn, is_late, planned) = started(&stage).await;
    assert_eq!((is_late, planned), (true, FIRST + DAY));
    let request = request(&stage, &turn).await;
    assert!(request.contains("2026-01-02 12:00 UTC"), "{request}");
}

#[tokio::test]
async fn after_a_time_without_the_host_only_the_latest_start_of_seven_days_is_made_up_for() {
    let stage = stage().await;
    let back = FIRST + 30 * DAY + HOUR;
    start_at(&stage, back).await;
    let (_, is_late, planned) = started(&stage).await;
    assert_eq!((is_late, planned), (true, FIRST + 30 * DAY));
    assert_eq!(routine(&stage).await.next, Some(FIRST + 31 * DAY));

    // Once a month, and the time was more than seven days ago.
    let monthly = json!({"minute": 0, "hour": 12, "dayOfMonth": 1, "tz": "UTC"});
    edit(&stage, at(schedule(monthly))).await.unwrap();
    let february = routine(&stage).await.next.unwrap();
    let last = routine(&stage).await.last;
    start_at(&stage, february + 7 * DAY + 1).await;
    let after = routine(&stage).await;
    assert_eq!(after.last, last);
    assert_eq!(after.next, Some(february + 28 * DAY));
    start_at(&stage, february + 28 * DAY + 7 * DAY).await;
    assert_eq!(started(&stage).await.2, february + 28 * DAY);
}

#[tokio::test]
async fn a_new_start_takes_the_place_of_one_that_waits_and_never_of_one_that_runs() {
    let mut stage = stage().await;
    let mut turns = Vec::new();
    for day in 0..3 {
        start_at(&stage, FIRST + day * DAY).await;
        turns.push(started(&stage).await.0);
        if day == 0 {
            let work = stage.work().await.remove(0);
            stage.claim(&work).await;
        }
    }
    assert_eq!(stage.ending(&turns[0]).await, None);
    assert_eq!(stage.ending(&turns[1]).await, Some(Ending::Superseded));
    assert_eq!(stage.ending(&turns[2]).await, None);
}

#[tokio::test]
async fn a_change_holds_for_the_next_start_and_not_for_the_open_one() {
    let mut stage = stage().await;
    start_at(&stage, FIRST).await;
    let (open, ..) = started(&stage).await;
    let work = stage.work().await.remove(0);
    stage.claim(&work).await;
    edit(&stage, prompt("Version 2")).await.unwrap();
    assert_eq!(routine(&stage).await.next, Some(FIRST + DAY));
    let evening = schedule(json!({"minute": 0, "hour": 20, "tz": "UTC"}));
    edit(&stage, at(evening)).await.unwrap();
    assert_eq!(routine(&stage).await.next, Some(FIRST + 8 * HOUR));
    assert_eq!(request(&stage, &open).await, "Daily report\nShort.");
    assert_eq!(stage.ending(&open).await, None);
    start_at(&stage, FIRST + 8 * HOUR).await;
    let (turn, ..) = started(&stage).await;
    assert_eq!(request(&stage, &turn).await, "Version 2");
    stage.complete(&work, "report").await;
    assert!(stage.ending(&open).await.is_some());

    for text in ["", " \n", &"x".repeat(501)] {
        assert_eq!(Prompt::new(text), Err(PromptError));
    }
}

#[tokio::test]
async fn a_paused_routine_makes_up_for_nothing() {
    let stage = stage().await;
    edit(&stage, Edit::Pause).await.unwrap();
    assert_eq!(routine(&stage).await.next, None);
    let back = FIRST + 3 * DAY + HOUR;
    start_at(&stage, back).await;
    edit(&stage, Edit::Resume).await.unwrap();
    start_at(&stage, back).await;
    let after = routine(&stage).await;
    assert_eq!((after.last, after.next), (None, Some(FIRST + 4 * DAY)));
}

#[tokio::test]
async fn a_routine_that_ended_starts_no_more_and_lets_its_thread_close() {
    let mut stage = stage().await;
    start_at(&stage, FIRST).await;
    let (open, ..) = started(&stage).await;
    let work = stage.work().await.remove(0);
    stage.claim(&work).await;
    let close = async || {
        let call = Call::of_host(Intent::CloseThread {
            thread: id("r"),
            routine_active: false,
        });
        let host = stage.host();
        host.command(&tenant(), &owner(), &call, stage.now()).await
    };
    let refused = close().await;
    assert!(matches!(
        refused,
        Err(store::Error::Refused(Refusal::RoutineActive))
    ));
    for _ in 0..2 {
        edit(&stage, Edit::End).await.unwrap();
    }
    start_at(&stage, FIRST + 2 * DAY).await;
    assert_eq!(started(&stage).await.0, open);
    assert_eq!(stage.ending(&open).await, None);
    let refused = edit(&stage, Edit::Resume).await;
    assert!(matches!(
        refused,
        Err(Error::Bot(store::Error::Refused(Refusal::RoutineEnded)))
    ));
    close().await.unwrap();
}

#[tokio::test]
async fn only_the_owner_makes_and_changes_routines_and_a_bot_has_at_most_eight() {
    let stage = stage().await;
    let routines = stage.routines();
    let other = PersonId::new("other").unwrap();
    let refused = routines.create(&tenant(), &other, &new("x"), NOW).await;
    assert!(matches!(refused, Err(Error::NotFound)));
    let (tenant, id) = (tenant(), id("r"));
    let refused = routines.edit(&tenant, &other, &id, &Edit::Pause, NOW).await;
    assert!(matches!(refused, Err(Error::NotFound)));
    for number in 1..8 {
        let new = new(&format!("r{number}"));
        routines.create(&tenant, &owner(), &new, NOW).await.unwrap();
    }
    let ninth = new("r8");
    let refused = routines.create(&tenant, &owner(), &ninth, NOW).await;
    assert!(matches!(refused, Err(Error::TooMany)));
    // A repetition is no ninth one, and the same id for something else is refused.
    routines
        .create(&tenant, &owner(), &new("r7"), NOW + 1)
        .await
        .unwrap();
    let mut changed = new("r7");
    changed.prompt = Prompt::new("else").unwrap();
    let refused = routines.create(&tenant, &owner(), &changed, NOW).await;
    assert!(matches!(refused, Err(Error::IdTaken)));
    let mut taken = new("x");
    taken.id = main_thread();
    edit(&stage, Edit::End).await.unwrap();
    let refused = routines.create(&tenant, &owner(), &taken, NOW).await;
    assert!(matches!(refused, Err(Error::IdTaken)));
    routines
        .create(&tenant, &owner(), &ninth, NOW)
        .await
        .unwrap();
    let all = routines.list(&tenant, &bot(), 99).await.unwrap();
    assert_eq!(all.len(), 9);
}

#[tokio::test]
async fn a_bot_that_is_paused_starts_nothing_and_one_that_is_archived_never_again() {
    let stage = stage().await;
    let stand = async |standing| {
        let call = Call::of_host(Intent::SetStanding {
            bot: bot(),
            standing,
        });
        let host = stage.host();
        Bots::new(host.runs().clone())
            .execute(&tenant(), &call, stage.now())
            .await
            .unwrap();
    };
    stand(Standing::Suspended).await;
    start_at(&stage, FIRST).await;
    let after = routine(&stage).await;
    assert!(matches!(after.last.unwrap().became, Became::Nothing { .. }));
    assert_eq!(after.next, Some(FIRST + DAY));
    stand(Standing::Active).await;
    start_at(&stage, FIRST + DAY).await;
    started(&stage).await;
    stand(Standing::Archived).await;
    start_at(&stage, FIRST + 2 * DAY).await;
    let after = routine(&stage).await;
    assert_eq!((after.lifecycle, after.next), (Lifecycle::Ended, None));
}

/// The owner says something in the main thread, and the Bot answers with this document.
async fn answer(stage: &mut Stage, message: &str, document: Value) -> (TurnId, String) {
    let turn = stage.say(message, message).await;
    let work = stage.work().await.remove(0);
    stage.claim(&work).await;
    stage.complete_with(&work, "ok", document).await;
    (turn, work.text)
}

async fn refused(stage: &Stage, turn: &TurnId) -> Vec<WhyNot> {
    let end = stage.host().bots().turn_end(&tenant(), turn).await;
    let refused = end.unwrap().unwrap().refused;
    refused.into_iter().map(|refused| refused.why).collect()
}

#[tokio::test]
async fn a_bot_plans_changes_and_ends_routines_from_its_main_thread() {
    let mut stage = Stage::new(NOW).await;
    let plan = |prompt: &str| {
        json!({"create_routine": [{
            "localId": "a", "prompt": prompt,
            "schedule": {"minute": 0, "hour": 12, "tz": "UTC"},
        }]})
    };
    let list = async |stage: &Stage| {
        let all = stage.routines().list(&tenant(), &bot(), 99).await;
        all.unwrap()
    };
    let (turn, _) = answer(&mut stage, "plan", plan("Report")).await;
    assert_eq!(refused(&stage, &turn).await, []);
    let made = list(&stage).await.remove(0);
    assert_eq!((made.next, made.authority), (Some(FIRST), Authority::Owner));
    let thread = stage.host().bots().thread(&tenant(), &made.id).await;
    let thread = thread.unwrap().unwrap();
    assert_eq!(
        (thread.origin(), thread.title().as_str()),
        (&Origin::Routine, "Report")
    );

    let change = json!({"update_routine": [{
        "routineId": made.id, "schedule": {"minute": 30, "hour": 12, "tz": "UTC"},
    }]});
    let (turn, text) = answer(&mut stage, "change", change).await;
    assert!(
        text.contains(made.id.as_str()) && text.contains("Report"),
        "{text}"
    );
    assert_eq!(refused(&stage, &turn).await, []);
    let changed = list(&stage).await.remove(0);
    assert_eq!(changed.next, Some(FIRST + HOUR / 2));
    assert_eq!(changed.prompt, made.prompt);
    start_at(&stage, FIRST + HOUR / 2).await;
    let work = stage.work().await.remove(0);
    assert!(work.text.contains("Report"), "{}", work.text);

    for number in 1..8 {
        answer(&mut stage, &format!("m{number}"), plan("Report")).await;
    }
    let (turn, _) = answer(&mut stage, "ninth", plan("Report")).await;
    assert_eq!(refused(&stage, &turn).await, [WhyNot::TooManyRoutines]);
    // Ending one makes room in the same answer.
    let mut both = plan("Report");
    both["cancel_routine"] = json!([{"routineId": made.id}]);
    let (turn, _) = answer(&mut stage, "both", both.clone()).await;
    assert_eq!(refused(&stage, &turn).await, []);
    let ended = stage.routines().get(&tenant(), &made.id).await;
    assert_eq!(ended.unwrap().unwrap().next, None);
    assert_eq!(list(&stage).await.len(), 9);
    let change = json!({"update_routine": [{"routineId": made.id, "prompt": "Again"}]});
    let (turn, _) = answer(&mut stage, "again", change).await;
    assert_eq!(refused(&stage, &turn).await, [WhyNot::NoRoutine]);
}
