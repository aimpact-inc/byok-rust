//! Nightly memory consolidation ("dreaming") end-to-end with SQLite persistence, Host restarts,
//! and real wire v9 offers.
#![allow(clippy::unwrap_used)]

#[path = "../../byok-store/tests/contract/register.rs"]
mod register;
#[path = "support/stage.rs"]
mod stage;
mod support;

use byok_bot_collaboration::content::DREAM_PROMPT;
use byok_bot_collaboration::dream::{Became, Dream, Error, Nightly};
use byok_bot_collaboration::rules::*;
use byok_bot_collaboration::store::{self, Bots, Call, Intent, Request};
use byok_bot_collaboration::turns::Profile;
use byok_bot_collaboration::{BotId, PersonId, ThreadId, TurnId};
use byok_wire::v9::offer::AgentMemory;
use stage::{Stage, bot, main_thread, owner, tenant};

const MINUTE: u64 = 60 * 1000;
const HOUR: u64 = 60 * MINUTE;
const DAY: u64 = 24 * HOUR;
/// 2026-01-01 00:00:00 UTC.
const NOW: u64 = 1_767_225_600_000;
/// 2026-01-01 03:00:00 UTC (first default nightly wake).
const FIRST: u64 = NOW + 3 * HOUR;

fn nightly_utc(hour: i8, minute: i8) -> Nightly {
    Nightly::new(hour, minute, "UTC").unwrap()
}

fn default_utc() -> Nightly {
    Nightly::in_zone("UTC").unwrap()
}

async fn dream(stage: &Stage) -> Dream {
    stage.dreaming().get(&tenant(), &bot()).await.unwrap()
}

async fn advance_dream(stage: &Stage, now: u64) {
    stage.set(now);
    // Calling advance twice (or from two Hosts) starts nothing extra.
    for _ in 0..2 {
        let failed = stage.dreaming().advance(now).await.unwrap();
        assert!(failed.is_empty(), "{failed:?}");
    }
}

async fn main_turns(stage: &Stage) -> u64 {
    stage
        .host()
        .bots()
        .thread(&tenant(), &main_thread())
        .await
        .unwrap()
        .unwrap()
        .turns()
}

async fn request_of(stage: &Stage, turn: &TurnId) -> String {
    let Source::Event { request } = stage.turn(turn).await.source else {
        panic!("expected event turn")
    };
    request
}

fn started_turn(dream: &Dream) -> (TurnId, String, bool) {
    let last = dream.last().unwrap();
    let Became::Turn { turn, is_late } = &last.became else {
        panic!("expected turn, got {last:?}")
    };
    (turn.clone(), last.night.as_str().to_owned(), *is_late)
}

#[tokio::test]
async fn disabled_by_default_never_triggers_or_calls_a_model() {
    let mut stage = Stage::new(NOW).await;
    let initial = dream(&stage).await;
    assert!(!initial.is_enabled());
    assert_eq!(initial.schedule(), None);
    assert_eq!(initial.next(), None);
    assert_eq!(initial.last(), None);
    assert_eq!(stage.dreaming().next_wake().await.unwrap(), None);

    // Advance across multiple nights without enabling: zero turns, zero model offers.
    for day in 0..3 {
        let at = FIRST + day * DAY;
        advance_dream(&stage, at).await;
        assert!(stage.work().await.is_empty());
        assert_eq!(main_turns(&stage).await, 0);
        assert_eq!(dream(&stage).await, initial);
    }

    // Reopening the Host from disk keeps dreaming disabled.
    let reopened = Stage::at(
        stage.dir(),
        std::sync::Arc::new(NoopChannel),
        FIRST + 3 * DAY,
    );
    assert!(!dream(&reopened).await.is_enabled());
    assert_eq!(reopened.dreaming().next_wake().await.unwrap(), None);
    advance_dream(&reopened, FIRST + 3 * DAY).await;
    assert_eq!(main_turns(&reopened).await, 0);

    // Disabling while already off is an idempotent no-op for the owner.
    let still_off = stage
        .dreaming()
        .disable(&tenant(), &owner(), &bot())
        .await
        .unwrap();
    assert_eq!(still_off, initial);
}

#[tokio::test]
async fn enabled_triggers_once_per_night_with_read_write_memory_and_host_restart_does_not_repeat() {
    let mut stage = Stage::new(NOW).await;
    let enabled = stage
        .dreaming()
        .enable(&tenant(), &owner(), &bot(), &default_utc(), NOW)
        .await
        .unwrap();
    assert!(enabled.is_enabled());
    assert_eq!(enabled.next(), Some(FIRST));
    assert_eq!(stage.dreaming().next_wake().await.unwrap(), Some(FIRST));

    // Before the scheduled night time: does not trigger.
    advance_dream(&stage, FIRST - 1).await;
    assert!(stage.work().await.is_empty());
    assert_eq!(main_turns(&stage).await, 0);

    // Night 1 triggers once on the main thread with read-write memory access.
    advance_dream(&stage, FIRST).await;
    let after_n1 = dream(&stage).await;
    let (turn1, night1, is_late1) = started_turn(&after_n1);
    assert_eq!((night1.as_str(), is_late1), ("2026-01-01", false));
    assert_eq!(after_n1.next(), Some(FIRST + DAY));
    assert_eq!(main_turns(&stage).await, 1);

    let turn_row = stage.turn(&turn1).await;
    assert_eq!(turn_row.thread, main_thread());
    assert_eq!(turn_row.authority, Authority::Bot);
    let req1 = request_of(&stage, &turn1).await;
    assert_eq!(req1, DREAM_PROMPT);
    assert!(req1.contains("MEMORY.md") && req1.contains("notes/"));
    assert!(req1.contains("memory_recall") && req1.contains("memory_save"));

    let mut work = stage.work().await;
    assert_eq!(work.len(), 1);
    let run1 = work.remove(0);
    assert_eq!(run1.terms.agent_memory, Some(AgentMemory::ReadWrite));
    assert_eq!(run1.terms.home_access, None);
    assert_eq!(run1.terms.native_sessions, None);
    assert!(run1.text.contains("# Request that the Bot planned"));
    assert!(run1.text.contains(DREAM_PROMPT));

    stage.claim(&run1).await;
    stage.complete(&run1, "Consolidated MEMORY.md.").await;
    assert!(matches!(
        stage.ending(&turn1).await,
        Some(Ending::Succeeded { .. })
    ));

    // Restart the Host (fresh Stage + freshly opened SQLite store) on the SAME night at several
    // timestamps: must NEVER trigger a second dreaming turn for 2026-01-01.
    for probe in [FIRST, FIRST + MINUTE, FIRST + 5 * HOUR, FIRST + DAY - 1] {
        let restarted = Stage::at(stage.dir(), std::sync::Arc::new(NoopChannel), probe);
        assert_eq!(
            restarted.dreaming().next_wake().await.unwrap(),
            Some(FIRST + DAY)
        );
        advance_dream(&restarted, probe).await;
        assert_eq!(main_turns(&restarted).await, 1);
        assert_eq!(dream(&restarted).await, after_n1);
    }
    stage.set(FIRST + DAY - 1);
    assert!(stage.work().await.is_empty());

    // Night 2 triggers once cleanly after restart.
    let restarted = Stage::at(stage.dir(), std::sync::Arc::new(NoopChannel), FIRST + DAY);
    advance_dream(&restarted, FIRST + DAY).await;
    let after_n2 = dream(&restarted).await;
    let (turn2, night2, is_late2) = started_turn(&after_n2);
    assert_eq!((night2.as_str(), is_late2), ("2026-01-02", false));
    assert_ne!(turn2, turn1);
    assert_eq!(after_n2.next(), Some(FIRST + 2 * DAY));
    assert_eq!(main_turns(&restarted).await, 2);

    stage.set(FIRST + DAY);
    let mut work2 = stage.work().await;
    assert_eq!(work2.len(), 1);
    let run2 = work2.remove(0);
    assert_eq!(run2.terms.agent_memory, Some(AgentMemory::ReadWrite));
    stage.claim(&run2).await;
    stage.complete(&run2, "No memory changes needed.").await;
    assert!(matches!(
        stage.ending(&turn2).await,
        Some(Ending::Succeeded { .. })
    ));
}

#[tokio::test]
async fn host_restart_after_trigger_commit_before_dispatch_runs_turn_once() {
    let mut stage = Stage::new(NOW).await;
    stage
        .dreaming()
        .enable(&tenant(), &owner(), &bot(), &default_utc(), NOW)
        .await
        .unwrap();

    // Commit the dreaming turn at FIRST, then "crash" before Turns::advance dispatches the run.
    let failed = stage.dreaming().advance(FIRST).await.unwrap();
    assert!(failed.is_empty());
    assert_eq!(main_turns(&stage).await, 1);

    // Reopen store in a brand new Host process at the same timestamp.
    let restarted = Stage::at(stage.dir(), std::sync::Arc::new(NoopChannel), FIRST);
    advance_dream(&restarted, FIRST).await;
    assert_eq!(main_turns(&restarted).await, 1);

    // Dispatching produces exactly one offer.
    stage.set(FIRST);
    let work = stage.work().await;
    assert_eq!(work.len(), 1);
    assert_eq!(work[0].terms.agent_memory, Some(AgentMemory::ReadWrite));
}

#[tokio::test]
async fn disabling_stops_immediately_and_same_night_reenable_never_doubles() {
    let mut stage = Stage::new(NOW).await;
    stage
        .dreaming()
        .enable(&tenant(), &owner(), &bot(), &default_utc(), NOW)
        .await
        .unwrap();

    // Disable AFTER FIRST already became due (before advance ran): must stop immediately.
    stage.set(FIRST + 5 * MINUTE);
    let disabled = stage
        .dreaming()
        .disable(&tenant(), &owner(), &bot())
        .await
        .unwrap();
    assert!(!disabled.is_enabled());
    assert_eq!(disabled.next(), None);
    assert_eq!(stage.dreaming().next_wake().await.unwrap(), None);
    advance_dream(&stage, FIRST + 5 * MINUTE).await;
    assert_eq!(main_turns(&stage).await, 0);
    assert!(stage.work().await.is_empty());

    // Re-enable after FIRST passed: schedules next night (does not replay missed night while off).
    let reenabled = stage
        .dreaming()
        .enable(
            &tenant(),
            &owner(),
            &bot(),
            &default_utc(),
            FIRST + 10 * MINUTE,
        )
        .await
        .unwrap();
    assert_eq!(reenabled.next(), Some(FIRST + DAY));
    advance_dream(&stage, FIRST + 10 * MINUTE).await;
    assert_eq!(main_turns(&stage).await, 0);

    // Night 2 triggers once.
    advance_dream(&stage, FIRST + DAY).await;
    assert_eq!(main_turns(&stage).await, 1);
    let work = stage.work().await.remove(0);
    stage.claim(&work).await;
    stage.complete(&work, "ok").await;

    // Disable and re-enable on the SAME night (2026-01-02) with a later time (05:00 UTC):
    // must NOT trigger a second time on 2026-01-02.
    stage
        .dreaming()
        .disable(&tenant(), &owner(), &bot())
        .await
        .unwrap();
    let later_same_night = FIRST + DAY + 30 * MINUTE;
    let shifted = stage
        .dreaming()
        .enable(
            &tenant(),
            &owner(),
            &bot(),
            &nightly_utc(5, 0),
            later_same_night,
        )
        .await
        .unwrap();
    assert_eq!(shifted.next(), Some(FIRST + 2 * DAY + 2 * HOUR));
    advance_dream(&stage, FIRST + DAY + 2 * HOUR).await;
    assert_eq!(main_turns(&stage).await, 1);
    assert!(stage.work().await.is_empty());

    // Disable again before night 3: stops triggering across all subsequent nights.
    stage
        .dreaming()
        .disable(&tenant(), &owner(), &bot())
        .await
        .unwrap();
    assert_eq!(stage.dreaming().next_wake().await.unwrap(), None);
    for day in 2..5 {
        advance_dream(&stage, FIRST + day * DAY + 2 * HOUR).await;
    }
    assert_eq!(main_turns(&stage).await, 1);
    assert!(stage.work().await.is_empty());

    // Re-enable later on night 5 before 05:00 -> triggers once on night 5.
    let night5_before = FIRST + 4 * DAY + HOUR;
    stage
        .dreaming()
        .enable(
            &tenant(),
            &owner(),
            &bot(),
            &nightly_utc(5, 0),
            night5_before,
        )
        .await
        .unwrap();
    advance_dream(&stage, FIRST + 4 * DAY + 2 * HOUR).await;
    assert_eq!(main_turns(&stage).await, 2);
    let (_, night, _) = started_turn(&dream(&stage).await);
    assert_eq!(night, "2026-01-05");
}

#[tokio::test]
async fn offline_across_multiple_nights_triggers_only_the_latest_night_once() {
    let mut stage = Stage::new(NOW).await;
    stage
        .dreaming()
        .enable(&tenant(), &owner(), &bot(), &default_utc(), NOW)
        .await
        .unwrap();

    let back = FIRST + 10 * DAY + 2 * HOUR;
    advance_dream(&stage, back).await;
    let after = dream(&stage).await;
    let (turn, night, is_late) = started_turn(&after);
    assert_eq!((night.as_str(), is_late), ("2026-01-11", true));
    assert_eq!(after.next(), Some(FIRST + 11 * DAY));
    assert_eq!(main_turns(&stage).await, 1);

    let req = request_of(&stage, &turn).await;
    assert!(req.contains("2026-01-11 03:00 UTC"), "{req}");

    let work = stage.work().await;
    assert_eq!(work.len(), 1);
}

#[tokio::test]
async fn ownership_bot_standing_and_multi_bot_isolation() {
    let mut stage = Stage::new(NOW).await;
    let other_person = PersonId::new("other").unwrap();
    let other_bot = BotId::new("bot2").unwrap();
    let other_main = ThreadId::new("main2").unwrap();

    // Create a second Bot whose dreaming stays off by default.
    let profile2 = Profile {
        bot: other_bot.clone(),
        owner: owner(),
        name: "Grace".into(),
        instructions: "Be brief.".into(),
    };
    stage
        .host()
        .create(
            &tenant(),
            &profile2,
            other_main.clone(),
            Title::new("Main").unwrap(),
            NOW,
        )
        .await
        .unwrap();

    // Non-owner cannot enable or disable.
    assert!(matches!(
        stage
            .dreaming()
            .enable(&tenant(), &other_person, &bot(), &default_utc(), NOW)
            .await,
        Err(Error::NotFound)
    ));
    assert!(matches!(
        stage
            .dreaming()
            .disable(&tenant(), &other_person, &bot())
            .await,
        Err(Error::NotFound)
    ));
    // Unknown Bot returns NotFound.
    assert!(matches!(
        stage
            .dreaming()
            .enable(
                &tenant(),
                &owner(),
                &BotId::new("missing").unwrap(),
                &default_utc(),
                NOW
            )
            .await,
        Err(Error::NotFound)
    ));

    // Enable only on `bot`; `bot2` remains disabled.
    stage
        .dreaming()
        .enable(&tenant(), &owner(), &bot(), &default_utc(), NOW)
        .await
        .unwrap();

    async fn set_standing(stage: &Stage, standing: Standing) {
        let call = Call::of_host(Intent::SetStanding {
            bot: bot(),
            standing,
        });
        Bots::new(stage.host().runs().clone())
            .execute(&tenant(), &call, stage.now())
            .await
            .unwrap();
    }

    // Suspended Bot skips the night with Became::Nothing and calls no model.
    set_standing(&stage, Standing::Suspended).await;
    advance_dream(&stage, FIRST).await;
    let after_suspended = dream(&stage).await;
    assert!(after_suspended.is_enabled());
    assert_eq!(after_suspended.next(), Some(FIRST + DAY));
    assert!(matches!(
        after_suspended.last().unwrap().became,
        Became::Nothing { .. }
    ));
    assert_eq!(main_turns(&stage).await, 0);
    assert!(stage.work().await.is_empty());

    // Active again on Night 2: `bot` triggers once; `bot2` stays at 0 turns.
    set_standing(&stage, Standing::Active).await;
    advance_dream(&stage, FIRST + DAY).await;
    assert_eq!(main_turns(&stage).await, 1);
    let bot2_turns = stage
        .host()
        .bots()
        .thread(&tenant(), &other_main)
        .await
        .unwrap()
        .unwrap()
        .turns();
    assert_eq!(bot2_turns, 0);
    let work = stage.work().await.remove(0);
    stage.claim(&work).await;
    stage.complete(&work, "done").await;

    // Archived Bot disables dreaming permanently on due night and refuses re-enable.
    set_standing(&stage, Standing::Archived).await;
    advance_dream(&stage, FIRST + 2 * DAY).await;
    let after_archived = dream(&stage).await;
    assert!(!after_archived.is_enabled());
    assert_eq!(after_archived.next(), None);
    assert_eq!(stage.dreaming().next_wake().await.unwrap(), None);
    assert_eq!(main_turns(&stage).await, 1);

    let refused = stage
        .dreaming()
        .enable(&tenant(), &owner(), &bot(), &default_utc(), FIRST + 3 * DAY)
        .await;
    assert!(matches!(
        refused,
        Err(Error::Bot(store::Error::Refused(Refusal::BotArchived)))
    ));
}

#[tokio::test]
async fn preexisting_per_night_receipt_prevents_duplicate_turn_and_advances_row() {
    let stage = Stage::new(NOW).await;
    let enabled = stage
        .dreaming()
        .enable(&tenant(), &owner(), &bot(), &default_utc(), NOW)
        .await
        .unwrap();
    let schedule = default_utc();
    let night = schedule.night(FIRST).unwrap();
    let key = enabled.request_key(&schedule, &night);

    // Pre-seed a receipt for the exact per-night key (simulating a prior commit for this night).
    let bots = Bots::new(stage.host().runs().clone());
    let digest = {
        // Use the same intent & matching request key/digest as Dreaming::trigger would produce.
        let value = serde_json::to_string(&(&bot(), schedule.tz(), &night)).unwrap();
        let encoded = serde_json::to_string(&[value]).unwrap();
        use sha2::{Digest as _, Sha256};
        Sha256::digest(encoded)
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>()
    };
    let seeded_turn = TurnId::new("preseeded").unwrap();
    let call = Call {
        request: Some(Request { key, digest }),
        ..Call::of_host(Intent::Trigger {
            thread: main_thread(),
            new: seeded_turn.clone(),
            request: "prior".into(),
            authority: Authority::Bot,
        })
    };
    bots.execute(&tenant(), &call, FIRST).await.unwrap();
    assert_eq!(main_turns(&stage).await, 1);

    // Dreaming::advance must NOT create a second turn, and must still advance its wake time to the
    // following night so the waking index does not stay stuck.
    advance_dream(&stage, FIRST).await;
    assert_eq!(main_turns(&stage).await, 1);
    let after = dream(&stage).await;
    assert_eq!(after.next(), Some(FIRST + DAY));
    let (recorded_turn, recorded_night, _) = started_turn(&after);
    assert_eq!(
        (recorded_turn, recorded_night.as_str()),
        (seeded_turn, "2026-01-01")
    );
    assert_eq!(
        stage.dreaming().next_wake().await.unwrap(),
        Some(FIRST + DAY)
    );
}

struct NoopChannel;

#[async_trait::async_trait]
impl byok_bot_collaboration::channel::Channel for NoopChannel {
    async fn send(
        &self,
        _: byok_bot_collaboration::channel::Outgoing<'_>,
    ) -> byok_bot_collaboration::channel::Sent {
        unreachable!()
    }

    async fn find(
        &self,
        _: &byok_kernel::TenantId,
        _: &str,
        _: &str,
    ) -> byok_bot_collaboration::channel::Found {
        unreachable!()
    }
}
