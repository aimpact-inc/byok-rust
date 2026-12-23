//! Compares the rules with those of the TypeScript SDK, case by case. `ts/README.md` says where
//! the cases come from. The lists below name every case without a rule here and every place where
//! the results differ on purpose. The test fails when an entry is missing or no longer needed.
#![allow(clippy::unwrap_used, clippy::wildcard_enum_match_arm)]

use byok_bot_collaboration::rules::*;
use byok_bot_collaboration::{ThreadId, TurnId};
use byok_kernel::{InstallationId, RunId};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU64;

const CASES: &str = include_str!("ts/rule-cases.ndjson");

/// Cases without a rule here: why, how many, and where the behavior belongs.
const NOT_PORTED: &[(&str, usize, &str)] = &[
    (
        "turns that a Bot starts, and reports",
        77,
        "third slice of B-1",
    ),
    (
        "turns that a card or a question starts",
        7,
        "second slice of B-1",
    ),
    ("status of cards and questions", 4, "second slice of B-1"),
    ("a turn charged to another root", 3, "third slice of B-1"),
    ("an offer that cannot be written", 1, "B-3"),
    ("a sealed routine, whose offer the Host makes", 2, "B-3"),
    ("too many images in one message", 1, "B-3, at the border"),
    ("a turn that ended before", 2, "`Command::End` finds no run"),
    ("a turn id that exists", 4, "`decide_once`"),
    ("a turn that does not wait", 3, "`Command::Start` took it"),
    ("a run that holds its slot", 1, "`Refusal::ThreadBusy`"),
    ("a run that starts twice", 1, "`Refusal::ThreadBusy`"),
    ("cost limits", 4, "dropped: nothing reports a cost"),
    (
        "a message with the authority of a Bot",
        2,
        "dropped: no command makes one",
    ),
];

struct Difference {
    rule: &'static str,
    /// The number of cases, the result in TS and the result here.
    results: &'static [(usize, &'static str, &'static str)],
    why: &'static str,
}

const DIFFERENCES: &[Difference] = &[
    Difference {
        rule: "sealDueBatches",
        results: &[
            (1, r#"["key_changed"]"#, r#"["open"]"#),
            (1, r#"["open", "key_changed"]"#, r#"["open", "open"]"#),
        ],
        why: "A changed model or profile of the Bot does not end the time in which messages join. \
              The turn starts later with the setup of that moment, so its messages share it.",
    },
    Difference {
        rule: "admitUserInput",
        results: &[
            (1, "own 1 true", "earlier 2 true"),
            (1, "own 1 true", "earlier 3 true"),
            (1, "earlier 0 true", "earlier 0 false"),
        ],
        why: "The first is the changed setup again. In the second, TS counts the text that frames \
              the messages for the agent; here only the messages count. In the third, TS leaves a \
              batch open that waits for nothing until its next sync; here the end of the run closed \
              it.",
    },
    Difference {
        rule: "admitDeviceSlot",
        results: &[(
            1,
            "A device concurrency limit is a positive safe integer",
            "false",
        )],
        why: "A device without slots takes no run. The Host checks its configuration when it reads it.",
    },
];

#[test]
fn the_rules_agree_with_the_typescript_sdk_except_where_listed() {
    let mut matches = 0;
    let mut not_ported: BTreeMap<&str, usize> = BTreeMap::new();
    let mut differences: BTreeMap<(String, String, String), usize> = BTreeMap::new();
    for line in CASES.lines() {
        let case: Value = serde_json::from_str(line).unwrap();
        match compare(&case) {
            Err(why) => *not_ported.entry(why).or_default() += 1,
            Ok((ts, here)) if ts == here => matches += 1,
            Ok((ts, here)) => {
                let key = (text(&case["rule"]).to_owned(), ts, here);
                *differences.entry(key).or_default() += 1;
            }
        }
    }
    let listed = NOT_PORTED.iter().map(|(what, count, _)| (*what, *count));
    assert_eq!(not_ported, listed.collect());
    let listed = DIFFERENCES.iter().flat_map(|difference| {
        assert!(!difference.why.is_empty());
        difference.results.iter().map(|(count, ts, here)| {
            let rule = difference.rule.to_owned();
            ((rule, (*ts).to_owned(), (*here).to_owned()), *count)
        })
    });
    assert_eq!(differences, listed.collect());
    assert_eq!(matches, 413);
}

/// The two results in the same words, or why there is nothing to compare.
fn compare(case: &Value) -> Result<(String, String), &'static str> {
    match text(&case["rule"]) {
        "threadStatus" => status(case),
        "closeThread" => Ok(close(case)),
        "reopenThread" => Ok(reopen(case)),
        "renameThread" => Ok(rename(
            case,
            &case["args"]["rest"][0],
            &case["args"]["thread"],
        )),
        "markThreadViewed" => Ok(view(case)),
        "autoCloseDue" => Ok(due(case)),
        "autoCloseIdleThreads" => Ok(close_idle(case)),
        "recordThreadSession" => Ok(late_session(case)),
        "retryDeclinedResume" => Ok(lost_session(case)),
        "addTurn" => add_turn(case),
        "syncTurn" => sync(case),
        "userFirst" => user_first(case),
        "admitDeviceSlot" => slot(case),
        "coalescePolicy" => Ok(policy(case)),
        "admitUserInput" => send(case),
        "sealDueBatches" => Ok(seal_due(case)),
        "sealAtBoundary" => Ok(seal_at_boundary(case)),
        "sealBatchForCancel" => Ok(cancel_batch(case)),
        "commitCommand" => Ok(command(case)),
        rule => budget(rule, case),
    }
}

// Reading the rows of TS.

#[track_caller]
fn text(value: &Value) -> &str {
    value.as_str().unwrap()
}

#[track_caller]
fn number(value: &Value) -> u64 {
    value.as_f64().unwrap() as u64
}

fn rows(table: &Value) -> impl Iterator<Item = &Value> {
    table.as_object().into_iter().flat_map(|rows| rows.values())
}

fn turn_id(id: &str) -> TurnId {
    TurnId::new(id).unwrap()
}

fn bot(standing: Standing) -> Bot {
    serde_json::from_value(json!({ "id": "bot", "standing": standing })).unwrap()
}

/// Work that nobody waits for: `isAutonomous` in `rules/priority.ts`.
fn autonomous(turn: &Value) -> bool {
    let sources = [
        "routine",
        "watch",
        "thread_open",
        "thread_message",
        "forward",
    ];
    sources.contains(&text(&turn["source"]))
}

/// The thread row that the tables of TS stand for.
fn thread(state: &Value, id: &str, facts: &Value) -> Thread {
    // Some cases of TS name a thread that their state does not hold.
    let missing = json!({ "title": "T", "origin": "main", "createdAt": 0, "lastTurnOrdinal": 0 });
    let row = &state["threads"][id];
    let row = if row.is_null() { &missing } else { row };
    let of = |table: &str| {
        rows(&state[table])
            .filter(|row| row["threadId"] == id)
            .collect()
    };
    let turns: Vec<&Value> = of("turns");
    let batches: Vec<&Value> = of("inputBatches");
    let open = turns.iter().filter(|turn| turn["conclusion"].is_null());
    let (running, mut waiting): (Vec<&Value>, Vec<&Value>) =
        open.partition(|turn| facts["submitted"][text(&turn["id"])] == true);
    waiting.sort_by_key(|turn| (autonomous(turn), number(&turn["ordinal"])));
    let mut queue: Vec<Value> = waiting.iter().map(|turn| queued(turn)).collect();
    let collecting = batches.iter().filter(|batch| batch["state"] == "open");
    // Here a turn gets its place in the thread with its first message, in TS with its last.
    let turns_so_far = number(&row["lastTurnOrdinal"]) + collecting.clone().count() as u64;
    queue.extend(collecting.map(|batch| {
        json!({ "turn": batch["id"], "root": batch["id"], "since": batch["openedAt"],
            "lane": "foreground", "joins_until": batch["sealAt"], "block": null })
    }));
    let setup = &row["session"]["provider"];
    let setup = json!({ "provider": if setup.is_null() { &row["provider"] } else { setup },
        "runtime": "runtime", "account": "default", "opening": "1" });
    let session = &row["session"]["sessionRef"];
    let running = running.first().map(|turn| {
        let mut setup = setup.clone();
        setup["provider"] = json!("provider");
        let plan = match session {
            Value::Null => json!({ "plan": "fresh", "reset": null }),
            session => json!({ "plan": "resume", "session": session }),
        };
        json!({ "turn": turn["id"], "root": turn["root"], "run": turn["id"], "since": 0,
            "claimed_at": 0, "device": "device", "setup": setup, "session": plan, "cancelling": false })
    });
    let slot = match (&running, session) {
        (Some(_), _) if row["reopened"] != true => json!({ "held": "lent" }),
        (_, Value::Null) => json!({ "held": "none", "reset": null }),
        (_, session) => {
            json!({ "held": "idle", "device": "device", "setup": setup, "session": session })
        }
    };
    let last = turns.iter().filter(|turn| !turn["conclusion"].is_null());
    let last = last.max_by_key(|turn| turn["endSeq"].as_u64()).copied();
    let viewed = state["threadViews"][id]["owner"].as_u64().unwrap_or(0);
    let quiet_since = last.map(|last| {
        let at = last["endedAt"].as_u64().unwrap_or(0);
        at.max(row["idleFrom"].as_u64().unwrap_or(0))
    });
    let state = match &row["closedAt"] {
        Value::Null => {
            json!({ "state": "open", "queue": queue, "session": slot, "shelf": null })
        }
        at => json!({ "state": "closed", "at": at }),
    };
    let origin = match text(&row["origin"]) {
        "bot" => json!({ "kind": "bot", "opened_in": "parent" }),
        // A thread that belongs to something else, like that of a routine.
        "watch" => json!({ "kind": "routine" }),
        origin => json!({ "kind": origin }),
    };
    let row = json!({
        "id": id, "bot": "bot", "origin": origin, "title": row["title"],
        "created_at": row["createdAt"], "turns": turns_so_far,
        "provider": row["provider"], "state": state, "running": running,
        "last": last.map(|last| ended(last, viewed)), "quiet_since": quiet_since,
    });
    serde_json::from_value(row).unwrap()
}

fn queued(turn: &Value) -> Value {
    let lane = if autonomous(turn) {
        "background"
    } else {
        "foreground"
    };
    let block = turn["blockedReason"].as_str();
    let block = block.map(|reason| json!({ "why": "no_offer", "reason": reason }));
    json!({ "turn": turn["id"], "root": turn["root"], "since": 0, "lane": lane,
        "joins_until": null, "block": block })
}

fn ended(turn: &Value, viewed: u64) -> Value {
    json!({ "turn": turn["id"], "at": turn["endedAt"].as_u64().unwrap_or(0),
        "ending": ending(turn), "seen": turn["endSeq"].as_u64().unwrap_or(0) <= viewed,
        "reset": turn["sessionReset"],
        "memory_changed": turn["memoryWarning"].as_array().cloned().unwrap_or_default() })
}

fn ending(turn: &Value) -> Ending {
    let string = |value: &Value| value.as_str().map(str::to_owned);
    let failure = &turn["failure"];
    let late = turn["cancelReason"] == "expired";
    match text(&turn["conclusion"]) {
        "succeeded" => Ending::Succeeded {
            note: string(&turn["statusNote"]),
        },
        "cancelled" if !late => Ending::Cancelled,
        "cancelled" | "expired" => Ending::Failed {
            failure: Failure::Expired,
        },
        "failed" if failure["class"] == "quota" => Ending::Failed {
            failure: Failure::Quota(Quota {
                resets_at: string(&failure["resetsAt"]),
                scope: string(&failure["scope"]),
            }),
        },
        "failed" if !failure.is_null() => Ending::Failed {
            failure: Failure::Run {
                class: text(&failure["class"]).to_owned(),
                reason: string(&failure["reason"]),
            },
        },
        "failed" => Ending::Failed {
            failure: Failure::NoResult,
        },
        other => panic!("{other}"),
    }
}

fn message(input: &Value, at: u64) -> Message {
    let images = input["images"].as_array().into_iter().flatten();
    Message {
        id: text(&input["key"]).to_owned(),
        text: text(&input["request"]).to_owned(),
        images: images.map(Value::to_string).collect(),
        received_at: at,
    }
}

/// The turn that an open batch of TS stands for.
fn batch_turn(state: &Value, batch: &Value) -> Turn {
    let inputs = batch["inputIds"].as_array().unwrap().iter();
    let inputs: Vec<&Value> = inputs.map(|id| &state["inputs"][text(id)]).collect();
    let messages = inputs
        .iter()
        .map(|input| message(input, number(&input["receivedAt"])));
    let id = turn_id(text(&batch["id"]));
    Turn {
        id: id.clone(),
        thread: ThreadId::new(text(&batch["threadId"])).unwrap(),
        root: id,
        ordinal: 1,
        authority: Authority::Owner,
        source: Source::Owner {
            sender: text(&inputs.first().unwrap()["sender"]).to_owned(),
            messages: messages.collect(),
        },
    }
}

fn coalesce(policy: &Value) -> Option<Coalesce> {
    let size = |name: &str| number(&policy[name]) as usize;
    policy.is_object().then(|| {
        let window = number(&policy["windowMs"]);
        Coalesce::new(window, size("maxItems"), size("maxBytes"), usize::MAX).unwrap()
    })
}

// Applying a decision.

#[derive(Default)]
struct Applied {
    thread: Option<Thread>,
    turn: Option<Turn>,
    root: Option<Root>,
    ends: Vec<TurnEnd>,
    effects: Vec<Effect>,
}

fn apply(decision: Decision) -> Applied {
    let mut outcome = Applied::default();
    let Decision::Commit { rows, effects, .. } = decision else {
        return outcome;
    };
    outcome.effects = effects;
    for row in rows {
        match row {
            Row::Thread(thread) => outcome.thread = Some(thread),
            Row::Turn(turn) => outcome.turn = Some(turn),
            Row::TurnEnd(end) => outcome.ends.push(end),
            Row::Root(root) => outcome.root = Some(root),
            Row::Bot(_) | Row::Slots(_) | Row::Receipt(_) => {}
        }
    }
    outcome
}

fn refused(refusal: Refusal) -> String {
    match refusal {
        Refusal::ThreadClosed => "thread_closed".into(),
        Refusal::MainThread => "main_thread".into(),
        Refusal::RoutineActive => "routine_open".into(),
        Refusal::RequestReused => "Input identity conflict".into(),
        other => format!("{other:?}"),
    }
}

fn released(effects: &[Effect]) -> Vec<&str> {
    let released = effects.iter().filter_map(|effect| match effect {
        Effect::Release { session, .. } => Some(session.as_str()),
        Effect::StartRun { .. }
        | Effect::CancelRun { .. }
        | Effect::WithdrawWork { .. }
        | Effect::RetryBlocked { .. } => None,
    });
    released.collect()
}

// Threads.

fn status(case: &Value) -> Result<(String, String), &'static str> {
    let (row, facts, result) = (
        &case["args"]["thread"],
        &case["args"]["facts"],
        &case["result"],
    );
    let reason = &result["reason"];
    if ["card", "question", "action"]
        .iter()
        .any(|kind| reason["kind"] == *kind)
    {
        return Err("status of cards and questions");
    }
    let id = text(&row["id"]);
    let list = |value: &Value| value.as_array().cloned().unwrap_or_default();
    let mut turns: BTreeMap<String, Value> = BTreeMap::new();
    for (place, mut turn) in list(&facts["turns"]).into_iter().enumerate() {
        turn["threadId"] = json!(id);
        turn["source"] = json!("user");
        turn["root"] = turn["id"].clone();
        turn["ordinal"] = json!(place);
        turns.insert(text(&turn["id"]).to_owned(), turn);
    }
    let running = facts["running"].as_str();
    if let Some(running) = running {
        let turn = json!({ "id": running, "threadId": id, "source": "user", "root": running,
            "ordinal": 0 });
        turns.insert(running.to_owned(), turn);
    }
    let mut batches = json!({});
    if let Some(batch) = facts["batch"].as_object() {
        batches["b"] = json!({ "id": batch["id"], "threadId": id, "state": "open",
            "openedAt": 0, "sealAt": batch["sealAt"] });
    }
    let state = json!({ "threads": { id: row }, "turns": turns, "inputBatches": batches,
        "threadViews": { id: { "owner": facts["lastViewedSeq"] } } });
    let submitted = running.map(|id| json!({ id: true })).unwrap_or_default();
    let thread = thread(&state, id, &json!({ "submitted": submitted }));
    let quota = &facts["providerExhausted"];
    let string = |value: &Value| value.as_str().map(str::to_owned);
    let live = Live {
        approval: None,
        quota: match quota {
            Value::Null => QuotaNow::Unread,
            quota => QuotaNow::Exhausted(Quota {
                resets_at: string(&quota["resetsAt"]),
                scope: string(&quota["scope"]),
            }),
        },
        full: match facts["concurrencyFull"]["scope"].as_str() {
            Some("bot") => Some(Full::Bot),
            Some(_) => Some(Full::Device),
            None => None,
        },
        next_run_at: facts["nextRunAt"].as_u64(),
    };
    let turn = |value: &Value| string(value).unwrap_or_default();
    let mut ts = match reason["kind"].as_str() {
        None => format!("idle {:?}", string(&result["note"])),
        Some("closed") => format!("closed {}", reason["closedAt"]),
        Some("scheduled") => format!("scheduled {}", reason["nextRunAt"]),
        Some("reply") => format!("reply {}", turn(&reason["turnId"])),
        Some("running") => format!("running {}", turn(&reason["turnId"])),
        Some("batch") => format!("waiting {}", turn(&reason["batchId"])),
        Some("queued") => format!("waiting {}", turn(&reason["turnId"])),
        Some("concurrency_full") => format!("waiting {} Bot", turn(&reason["turnId"])),
        Some("blocked") => format!("blocked {}", text(&reason["reason"])),
        Some("provider_exhausted") => {
            format!(
                "quota {:?} {:?}",
                string(&reason["resetsAt"]),
                string(&reason["scope"])
            )
        }
        Some("failed") => {
            let (class, why) = (string(&reason["failureClass"]), string(&reason["reason"]));
            format!("failed {} {class:?} {why:?}", turn(&reason["turnId"]))
        }
        Some(other) => panic!("{other}"),
    };
    let mut here = match thread.status(&live) {
        Status::Resolved { closed_at } => format!("closed {closed_at}"),
        Status::Working { turn } => format!("running {turn}"),
        Status::Waiting { turn, full: None } => format!("waiting {turn}"),
        Status::Waiting {
            turn,
            full: Some(full),
        } => format!("waiting {turn} {full:?}"),
        Status::ReadyForReview { turn } => format!("reply {turn}"),
        Status::Idle(Idle::Scheduled { next_run_at }) => format!("scheduled {next_run_at}"),
        Status::Idle(Idle::Note(note)) => format!("idle {:?}", Some(note)),
        Status::Idle(Idle::Quiet) => "idle None".into(),
        Status::NeedsYou(Need::Blocked {
            block: Block::NoOffer { reason },
            ..
        }) => format!("blocked {reason}"),
        Status::NeedsYou(Need::Quota(quota)) => {
            format!("quota {:?} {:?}", quota.resets_at, quota.scope)
        }
        Status::NeedsYou(Need::Failed {
            turn,
            failure: Failure::Run { class, reason },
        }) => format!("failed {turn} {:?} {reason:?}", Some(class)),
        Status::NeedsYou(Need::Failed { turn, .. }) => format!("failed {turn} None None"),
        Status::NeedsYou(other) => format!("{other:?}"),
    };
    if thread.is_open() {
        let paths = list(&result["memoryWarning"]["paths"]);
        let reset = string(&result["sessionReset"]["reason"]);
        ts += &format!(" {} {paths:?} {reset:?}", result["unread"] == true);
        let last = thread.last();
        let paths = last
            .map(|last| last.memory_changed.clone())
            .unwrap_or_default();
        let paths: Vec<Value> = paths.into_iter().map(Value::from).collect();
        let reset = last.and_then(|last| last.reset).map(|reset| json!(reset));
        let reset = reset.as_ref().and_then(string);
        here += &format!(" {} {paths:?} {reset:?}", thread.unread());
    }
    Ok((ts, here))
}

fn close(case: &Value) -> (String, String) {
    let (args, before, after) = (&case["args"], &case["before"], &case["after"]);
    let id = text(&args["thread"]);
    let row = thread(before, id, &args["facts"]);
    let ts = match case["error"].as_str() {
        Some(error) => error.to_owned(),
        None => {
            let mut turns: BTreeSet<&str> = rows(&after["turns"])
                .filter(|turn| before["turns"][text(&turn["id"])]["conclusion"].is_null())
                .filter(|turn| turn["conclusion"] == "cancelled")
                .map(|turn| text(&turn["id"]))
                .collect();
            // An offer that is not on its way yet ends in a later step of the Host.
            turns.extend(
                case["result"]["cancel"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(text),
            );
            // An open batch has no turn yet and never gets one.
            let batches = rows(&after["inputBatches"]).filter(|batch| {
                before["inputBatches"][text(&batch["id"])]["state"] != batch["state"]
            });
            turns.extend(batches.map(|batch| text(&batch["id"])));
            let sessions = rows(&after["threadCleanups"])
                .filter(|row| before["threadCleanups"][text(&row["id"])].is_null())
                .filter(|row| row["status"] == "ready")
                .filter_map(|row| row["session"]["sessionRef"].as_str());
            let at = after["threads"][id]["closedAt"].as_u64();
            format!("{at:?} {turns:?} {:?}", sessions.collect::<Vec<_>>())
        }
    };
    let command = Command::CloseThread {
        thread: &row,
        routine_active: args["routineOpen"] == true,
    };
    let here = match decide(command, number(&args["now"])) {
        Err(refusal) => refused(refusal),
        Ok(decision) => {
            let outcome = apply(decision);
            let turns: BTreeSet<&str> = outcome.ends.iter().map(|end| end.turn.as_str()).collect();
            let sessions = released(&outcome.effects);
            let at = closed_at(outcome.thread.as_ref().unwrap_or(&row));
            format!("{at:?} {turns:?} {sessions:?}")
        }
    };
    (ts, here)
}

fn closed_at(thread: &Thread) -> Option<u64> {
    match thread.status(&Live::default()) {
        Status::Resolved { closed_at } => Some(closed_at),
        Status::NeedsYou(_)
        | Status::Working { .. }
        | Status::Waiting { .. }
        | Status::ReadyForReview { .. }
        | Status::Idle(_) => None,
    }
}

fn reopen(case: &Value) -> (String, String) {
    let id = text(&case["args"]["thread"]);
    // What the close left behind still runs.
    let turns = rows(&case["before"]["turns"]);
    let submitted: BTreeMap<&str, bool> = turns.map(|turn| (text(&turn["id"]), true)).collect();
    let facts = json!({ "submitted": submitted });
    let row = thread(&case["before"], id, &facts);
    let command = Command::ReopenThread { thread: &row };
    let outcome = apply(decide(command, number(&case["args"]["rest"][0])).unwrap());
    let after = thread(&case["after"], id, &facts);
    let changed = case["before"] != case["after"];
    let say = |changed: bool, row: &Thread| {
        let live = Live::default();
        format!("{changed} {} {:?}", row.is_open(), row.closes_at(&live))
    };
    let here = outcome.thread.as_ref();
    (
        say(changed, &after),
        say(here.is_some(), here.unwrap_or(&row)),
    )
}

fn rename(case: &Value, title: &Value, id: &Value) -> (String, String) {
    let ts = match case["error"].as_str() {
        Some("thread_not_found") => "no row".into(),
        Some(error) => error.to_owned(),
        None => text(&case["after"]["threads"][text(id)]["title"]).to_owned(),
    };
    if case["before"]["threads"][text(id)].is_null() {
        return (ts, "no row".into());
    }
    let row = thread(&case["before"], text(id), &Value::Null);
    let here = match Title::new(text(title)) {
        Err(_) => "invalid_title".into(),
        Ok(title) => match decide(
            Command::RenameThread {
                thread: &row,
                title,
            },
            0,
        ) {
            Ok(decision) => apply(decision).thread.unwrap().title().as_str().to_owned(),
            Err(refusal) => refused(refusal),
        },
    };
    (ts, here)
}

fn view(case: &Value) -> (String, String) {
    let id = text(&case["args"]["thread"]);
    let row = thread(&case["before"], id, &Value::Null);
    let after = thread(&case["after"], id, &Value::Null);
    let live = Live::default();
    let result = row.last().map(|last| last.turn.clone());
    let command = |result| Command::ViewThread {
        thread: &row,
        result,
    };
    let seen = result.and_then(|result| apply(decide(command(result), 0).unwrap()).thread);
    let here = seen.as_ref().unwrap_or(&row).status(&live);
    (format!("{:?}", after.status(&live)), format!("{here:?}"))
}

fn due(case: &Value) -> (String, String) {
    let state = &case["before"];
    let threads = rows(&state["threads"]).map(|row| thread(state, text(&row["id"]), &Value::Null));
    let live = Live::default();
    let mut due: Vec<u64> = threads
        .filter_map(|thread| thread.closes_at(&live))
        .collect();
    due.sort_unstable();
    let ts: Vec<u64> = case["result"]
        .as_array()
        .unwrap()
        .iter()
        .map(number)
        .collect();
    (format!("{ts:?}"), format!("{due:?}"))
}

fn close_idle(case: &Value) -> (String, String) {
    let (state, args) = (&case["before"], &case["args"]);
    let live = Live::default();
    let closed = rows(&state["threads"]).filter(|row| {
        let thread = &thread(state, text(&row["id"]), &args["facts"]);
        let command = Command::CloseIdleThread {
            thread,
            live: &live,
        };
        decide(command, number(&args["now"])).is_ok()
    });
    let closed: BTreeSet<&str> = closed.map(|row| text(&row["id"])).collect();
    let ts = case["result"]["closed"].as_array().unwrap().iter();
    let ts: BTreeSet<&str> = ts.map(text).collect();
    (format!("{ts:?}"), format!("{closed:?}"))
}

fn running(case: &Value) -> Thread {
    let state = &case["before"];
    let turn = text(&case["args"]["turn"]);
    let id = text(&state["turns"][turn]["threadId"]);
    thread(state, id, &json!({ "submitted": { turn: true } }))
}

fn root(state: &Value, id: &str) -> Root {
    let budget = &state["budgets"][id];
    let active = budget["active"].as_object().cloned().unwrap_or_default();
    let started = |(run, row): (String, Value)| (run, row["startedAt"].clone());
    let running: BTreeMap<String, Value> = active.into_iter().map(started).collect();
    let policy = &budget["policy"];
    let root = json!({
        "id": id, "running": running,
        "spent": { "ms": budget["spentDurationMs"].as_u64().unwrap_or(0),
            "tokens": budget["spentTokens"].as_u64().unwrap_or(0) },
        "limits": { "ms": policy["maxDurationMs"], "tokens": policy["maxTokens"] },
    });
    serde_json::from_value(root).unwrap()
}

/// The run of a thread that closed in the meantime leaves a session.
fn late_session(case: &Value) -> (String, String) {
    let row = running(case);
    let session = &case["args"]["session"]["sessionRef"];
    let run = row.running().unwrap();
    let command = Command::End {
        bot: &bot(Standing::Active),
        thread: &row,
        root: &root(&Value::Null, run.root.as_str()),
        workers: &slots(&[])[0],
        device: &slots(&["t"])[1],
        run: run.run.clone(),
        report: Report::Ended {
            outcome: Outcome::Succeeded { note: None },
            session: session.as_str().map(str::to_owned),
            used: None,
            memory_changed: Vec::new(),
        },
    };
    let outcome = apply(decide(command, 20).unwrap());
    let kept = rows(&case["after"]["threadCleanups"]);
    let kept: Vec<&str> = kept
        .filter_map(|row| row["session"]["sessionRef"].as_str())
        .collect();
    (
        format!("{kept:?}"),
        format!("{:?}", released(&outcome.effects)),
    )
}

/// The device lost the session of a thread that was closed and opened again in the meantime.
fn lost_session(case: &Value) -> (String, String) {
    let mut row = serde_json::to_value(running(case)).unwrap();
    row["running"]["session"] = json!({ "plan": "resume", "session": "s" });
    let row: Thread = serde_json::from_value(row).unwrap();
    let run = row.running().unwrap();
    let command = Command::End {
        bot: &bot(Standing::Active),
        thread: &row,
        root: &root(&Value::Null, run.root.as_str()),
        workers: &slots(&[])[0],
        device: &slots(&["t"])[1],
        run: run.run.clone(),
        report: Report::SessionLost {
            retry: RunId::new("retry").unwrap(),
        },
    };
    let outcome = apply(decide(command, 20).unwrap());
    let retried = outcome.thread.unwrap().running().is_some();
    (case["result"].to_string(), retried.to_string())
}

// Turns.

fn add_turn(case: &Value) -> Result<(String, String), &'static str> {
    let (turn, state) = (&case["args"], &case["before"]);
    let (id, thread_id) = (text(&turn["id"]), text(&turn["threadId"]));
    if !state["turns"][id].is_null() {
        return Err("a turn id that exists");
    }
    if case["error"]
        .as_str()
        .is_some_and(|error| error.starts_with('['))
    {
        return Err("too many images in one message");
    }
    if ["user", "routine"].contains(&text(&turn["source"])) && turn["root"] != id {
        return Err("a turn charged to another root");
    }
    let row = thread(state, thread_id, &Value::Null);
    let bot = bot(Standing::Active);
    let command = match text(&turn["source"]) {
        "user" => Command::Send {
            bot: &bot,
            thread: &row,
            joinable: None,
            new: turn_id(id),
            sender: "owner".into(),
            message: Message {
                id: id.to_owned(),
                text: text(&turn["request"]).to_owned(),
                images: Vec::new(),
                received_at: 0,
            },
            coalesce: None,
        },
        "routine" => Command::Trigger {
            bot: &bot,
            thread: &row,
            new: turn_id(id),
            request: text(&turn["request"]).to_owned(),
            authority: Authority::Owner,
        },
        "answer" | "action_result" => return Err("turns that a card or a question starts"),
        _ => return Err("turns that a Bot starts, and reports"),
    };
    let here = match decide(command, 0) {
        Err(refusal) => refused(refusal),
        Ok(decision) => {
            let outcome = apply(decision);
            let (turn, thread) = (outcome.turn.unwrap(), outcome.thread.unwrap());
            assert!(thread.queue().iter().any(|queued| queued.turn == turn.id));
            format!("{} {}", turn.ordinal, turn.root)
        }
    };
    let added = &case["after"]["turns"][id];
    let ts = match case["error"].as_str() {
        Some(error) => error.to_owned(),
        None => format!("{} {}", added["ordinal"], text(&added["root"])),
    };
    Ok((ts, here))
}

fn sync(case: &Value) -> Result<(String, String), &'static str> {
    let (args, before) = (&case["args"], &case["before"]);
    let id = text(&args["turn"]);
    let (facts, now) = (&args["facts"], number(&args["now"]));
    let turn = &before["turns"][id];
    if !turn["conclusion"].is_null() {
        return Err("a turn that ended before");
    }
    if !turn["sealedRoutine"].is_null() && args["active"] == true {
        return Err("a sealed routine, whose offer the Host makes");
    }
    if case["after"]["turns"][id]["conclusion"].is_null() {
        return Err("an offer that cannot be written");
    }
    let conclusion = &facts["intent"][id]["conclusion"];
    let row = running(case);
    let root = root(before, text(&turn["root"]));
    let ended = &case["after"]["turns"][id];
    let ts = format!("{:?}", ending(ended));
    let outcome = if !conclusion.is_null() || !facts["retired"][id].is_null() {
        let mut said = turn.clone();
        said["conclusion"] = json!(conclusion.as_str().unwrap_or("failed"));
        said["failure"] = facts["failure"][id].clone();
        let outcome = match ending(&said) {
            Ending::Failed { failure } => Outcome::Failed(failure),
            Ending::Succeeded { .. } | Ending::Cancelled | Ending::Superseded => unreachable!(),
        };
        let command = Command::End {
            bot: &bot(Standing::Active),
            thread: &row,
            root: &root,
            workers: &slots(&[])[0],
            device: &slots(&["t"])[1],
            run: row.running().unwrap().run.clone(),
            report: Report::Ended {
                outcome,
                session: None,
                used: None,
                memory_changed: Vec::new(),
            },
        };
        apply(decide(command, now).unwrap())
    } else {
        assert_eq!(args["active"], false);
        let row = thread(before, text(&turn["threadId"]), &Value::Null);
        apply(
            decide(
                start(&bot(Standing::Suspended), &row, &root, &slots(&[])),
                now,
            )
            .unwrap(),
        )
    };
    let end = outcome
        .ends
        .iter()
        .find(|end| end.turn.as_str() == id)
        .unwrap();
    assert_eq!(end.at, number(&ended["endedAt"]));
    Ok((ts, format!("{:?}", end.ending)))
}

/// The slots of the Bot and of its device, with these threads on the device.
fn slots(device: &[&str]) -> [Slots; 2] {
    let installation = InstallationId::new("device").unwrap();
    let mut row = serde_json::to_value(Slots::new(SlotsOf::Device(installation))).unwrap();
    row["holders"] = device
        .iter()
        .map(|id| json!({ "by": "thread", "id": id }))
        .collect();
    let workers = Slots::new(SlotsOf::Bot(bot(Standing::Active).id().clone()));
    [workers, serde_json::from_value(row).unwrap()]
}

fn start<'a>(
    bot: &'a Bot,
    thread: &'a Thread,
    root: &'a Root,
    slots: &'a [Slots; 2],
) -> Command<'a> {
    Command::Start {
        bot,
        thread,
        root,
        turn: thread.next().unwrap().turn.clone(),
        run: RunId::new("run").unwrap(),
        setup: Setup {
            provider: "provider".into(),
            runtime: "runtime".into(),
            account: Account::Default,
            opening: "1".into(),
        },
        room: Room {
            workers: &slots[0],
            device: &slots[1],
            device_limit: 16,
            home_taken: false,
        },
        limits: &Limits::DEFAULT,
    }
}

// Priority.

fn user_first(case: &Value) -> Result<(String, String), &'static str> {
    let args = case["args"].as_array().unwrap();
    let list = |value: &Value| value.as_array().cloned().unwrap_or_default();
    let (intents, new, background) = (list(&args[0]), &args[1], list(&args[2]));
    let Some(new) = intents.iter().find(|row| row["id"] == *new) else {
        return Err("a turn that does not wait");
    };
    if new["phase"] != "queued" || number(&new["attempts"]) > 0 {
        return Err("a turn that does not wait");
    }
    let assigned: BTreeMap<&str, u64> = case["result"]["assignments"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|row| (text(&row["id"]), number(&row["sequence"])))
        .collect();
    let waiting = |row: &&Value| row["phase"] == "queued" && row["agent"] == new["agent"];
    let mut ts: Vec<&str> = intents
        .iter()
        .filter(waiting)
        .map(|row| text(&row["id"]))
        .collect();
    ts.sort_by_key(|id| {
        let row = intents.iter().find(|row| row["id"] == *id).unwrap();
        assigned
            .get(id)
            .copied()
            .unwrap_or_else(|| number(&row["sequence"]))
    });
    let state = json!({ "threads": { "t": { "botId": "bot", "createdAt": 0, "title": "T",
        "lastTurnOrdinal": 0, "origin": "owner", "state": "open" } } });
    let mut row = thread(&state, "t", &Value::Null);
    for intent in intents.iter().filter(waiting) {
        let (bot, new) = (bot(Standing::Active), turn_id(text(&intent["id"])));
        let command = if background.contains(&intent["id"]) {
            Command::Trigger {
                bot: &bot,
                thread: &row,
                new,
                request: String::new(),
                authority: Authority::Owner,
            }
        } else {
            let input = json!({ "key": "k", "request": "" });
            Command::Send {
                bot: &bot,
                thread: &row,
                joinable: None,
                new,
                sender: "owner".into(),
                message: message(&input, 0),
                coalesce: None,
            }
        };
        row = apply(decide(command, 0).unwrap()).thread.unwrap();
    }
    let here: Vec<&str> = row
        .queue()
        .iter()
        .map(|queued| queued.turn.as_str())
        .collect();
    Ok((format!("{ts:?}"), format!("{here:?}")))
}

fn slot(case: &Value) -> Result<(String, String), &'static str> {
    let args = case["args"].as_array().unwrap();
    let (intent, limit) = (&args[0], number(&args[2]));
    if intent["occupies"] == true {
        return Err("a run that holds its slot");
    }
    let others = args[1].as_array().unwrap().iter();
    let same =
        others.filter(|row| row["occupies"] == true && row["deviceId"] == intent["deviceId"]);
    let others: Vec<&str> = same.map(|row| text(&row["id"])).collect();
    let [workers, device] = slots(&others);
    let ts = match case["error"].as_str() {
        Some(error) => error.to_owned(),
        None => case["result"].to_string(),
    };
    let main = intent["main"] == true;
    let room = Room {
        workers: &workers,
        device: &device,
        device_limit: limit as usize,
        home_taken: false,
    };
    Ok((ts, room.full(main).is_none().to_string()))
}

// Coalescing.

fn policy(case: &Value) -> (String, String) {
    let given = &case["args"][0];
    let value = |name: &str, default: u64| match &given[name] {
        Value::Null => Some(default),
        value => value.as_u64(),
    };
    let window = value("windowMs", Coalesce::WINDOW_MS);
    let items = value("maxItems", Coalesce::MAX_MESSAGES as u64).unwrap() as usize;
    let bytes = value("maxBytes", Coalesce::MAX_BYTES as u64).unwrap() as usize;
    let context = number(&case["args"][1]) as usize;
    // A fraction of a millisecond has no value of the type.
    let policy = window.map(|window| Coalesce::new(window, items, bytes, context));
    let here = policy.is_some_and(|policy| policy.is_ok());
    (case["error"].is_null().to_string(), here.to_string())
}

/// What one more message does: `(turn, messages, whether more can join)`.
type Sent = (Thread, String, usize, bool);

fn send_one(
    state: &Value,
    row: &Thread,
    input: &Value,
    policy: Option<&Coalesce>,
    now: u64,
    earlier: &Value,
) -> Result<Sent, Refusal> {
    let batches = rows(&state["inputBatches"]);
    let joinable = row.joinable(now).and_then(|turn| {
        let mut batches = batches.filter(|batch| batch["id"] == turn.as_str());
        batches.next().map(|batch| batch_turn(state, batch))
    });
    let known = &state["inputs"][text(&input["id"])];
    let known = if known.is_null() { earlier } else { known };
    let digest = |input: &Value| input["request"].to_string();
    let receipt = (!known.is_null()).then(|| Receipt {
        key: text(&input["key"]).to_owned(),
        digest: digest(known),
        reply: Reply::Turn(turn_id(
            known["batchId"].as_str().unwrap_or(text(&input["id"])),
        )),
    });
    let request = Request {
        key: text(&input["key"]),
        digest: &digest(input),
        receipt: receipt.as_ref(),
    };
    let command = Command::Send {
        bot: &bot(Standing::Active),
        thread: row,
        joinable: joinable.as_ref(),
        new: turn_id(text(&input["id"])),
        sender: text(&input["sender"]).to_owned(),
        message: message(input, now),
        coalesce: policy,
    };
    let decision = decide_once(request, command, now)?;
    let (Decision::Commit { reply, .. } | Decision::Unchanged(reply)) = &decision;
    let Reply::Turn(turn) = reply.clone() else {
        panic!("{reply:?}")
    };
    let outcome = apply(decision);
    let row = outcome.thread.unwrap_or_else(|| row.clone());
    let messages = match outcome.turn.map(|turn| turn.source) {
        Some(Source::Owner { messages, .. }) => messages.len(),
        Some(Source::Event { .. }) | None => 0,
    };
    let more = row.joinable(now) == Some(&turn);
    Ok((row, turn.to_string(), messages, more))
}

/// The thread in which `busy` says whether something runs.
fn thread_with(state: &Value, id: &str, busy: bool) -> Thread {
    let mut row = serde_json::to_value(thread(state, id, &Value::Null)).unwrap();
    // TS tells the rule that the Bot is busy. Here a turn runs, and the others wait behind it.
    let queue = row["state"]["queue"].as_array_mut().unwrap();
    queue.retain(|queued| !queued["joins_until"].is_null());
    row["running"] = json!({ "turn": "busy", "root": "busy", "run": "busy", "since": 0, "claimed_at": 0,
        "device": "device", "setup": { "provider": "p", "runtime": "r", "account": "default", "opening": "1" },
        "session": { "plan": "fresh", "reset": null }, "cancelling": false });
    let row: Thread = serde_json::from_value(row).unwrap();
    if busy {
        return row;
    }
    let command = Command::End {
        bot: &bot(Standing::Active),
        thread: &row,
        root: &root(&Value::Null, "busy"),
        workers: &slots(&[])[0],
        device: &slots(&["t"])[1],
        run: RunId::new("busy").unwrap(),
        report: Report::Ended {
            outcome: Outcome::Cancelled,
            session: None,
            used: None,
            memory_changed: Vec::new(),
        },
    };
    apply(decide(command, 0).unwrap()).thread.unwrap()
}

fn send(case: &Value) -> Result<(String, String), &'static str> {
    let (args, before, after) = (&case["args"], &case["before"], &case["after"]);
    let (input, now) = (&args["input"], number(&args["now"]));
    let id = text(&input["id"]);
    // The turn that an earlier request with the same key made.
    let earlier = &args["given"]["turn"];
    let from_bot = |input: &Value| input["authority"] == "bot";
    let collecting = |input: &&Value| {
        let batch = input["batchId"].as_str().unwrap_or_default();
        before["inputBatches"][batch]["state"] == "open"
    };
    if from_bot(input) || rows(&before["inputs"]).filter(collecting).any(from_bot) {
        return Err("a message with the authority of a Bot");
    }
    // A repeated request comes without the facts of the Bot.
    let busy = args["given"]["bot"]["busy"] != false;
    let name = |turn: &str| if turn == id { "own" } else { "earlier" };
    let ts = match case["error"].as_str() {
        Some(error) => error.to_owned(),
        None => {
            let target = text(&case["result"]["id"]);
            let batch = &after["inputBatches"][target];
            let replay = !before["inputs"][id].is_null() || !earlier.is_null();
            let members = batch["inputIds"].as_array().map_or(1, Vec::len);
            let messages = if replay { 0 } else { members };
            let more = batch["state"] == "open" && now < number(&batch["sealAt"]);
            format!("{} {messages} {more}", name(target))
        }
    };
    let row = thread_with(before, text(&input["threadId"]), busy);
    let policy = coalesce(&args["policy"]);
    let sent = send_one(before, &row, input, policy.as_ref(), now, earlier);
    if let (Ok(sent), Some(target)) = (&sent, case["result"]["id"].as_str()) {
        assert!(
            target == id || [id, target].contains(&sent.1.as_str()),
            "{case}"
        );
    }
    let here = match sent {
        Err(refusal) => refused(refusal),
        Ok((_, turn, messages, more)) => format!("{} {messages} {more}", name(&turn)),
    };
    Ok((ts, here))
}

/// Whether one more short message would join each batch that is open.
fn joins(state: &Value, row: &Thread, batch: &Value, policy: Option<&Coalesce>, now: u64) -> bool {
    let first = &state["inputs"][text(&batch["inputIds"][0])];
    let probe = json!({ "id": "probe", "key": "probe", "request": "", "sender": first["sender"] });
    let sent = send_one(state, row, &probe, policy, now, &Value::Null).unwrap();
    batch["id"] == sent.1
}

fn open_batches(state: &Value) -> Vec<&Value> {
    let batches = rows(&state["inputBatches"]);
    batches.filter(|batch| batch["state"] == "open").collect()
}

fn seal_due(case: &Value) -> (String, String) {
    let (args, before) = (&case["args"], &case["before"]);
    let (policy, now) = (coalesce(&args["policy"]), number(&args["now"]));
    let mut ts = Vec::new();
    let mut here = Vec::new();
    for batch in open_batches(before) {
        let after = &case["after"]["inputBatches"][text(&batch["id"])];
        ts.push(match after["sealReason"].as_str() {
            Some(reason) => reason.to_owned(),
            None => "open".to_owned(),
        });
        let facts = &args["bots"][text(&batch["id"])];
        let row = thread_with(before, text(&batch["threadId"]), facts["busy"] == true);
        // Work for an archived Bot is refused before the queue is read.
        let open = facts["archived"] != true && joins(before, &row, batch, policy.as_ref(), now);
        here.push(if open { "open" } else { "sealed" });
    }
    let kinds = ["idle", "window", "policy_off", "archived"];
    let same = ts.iter().map(|reason| match reason.as_str() {
        reason if kinds.contains(&reason) => "sealed".to_owned(),
        reason => reason.to_owned(),
    });
    (
        format!("{:?}", same.collect::<Vec<_>>()),
        format!("{here:?}"),
    )
}

fn seal_at_boundary(case: &Value) -> (String, String) {
    let (args, before) = (&case["args"], &case["before"]);
    let policy = Coalesce::new(60_000, 16, 8192, usize::MAX).unwrap();
    let (mut ts, mut here) = (Vec::new(), Vec::new());
    for batch in open_batches(before) {
        let after = &case["after"]["inputBatches"][text(&batch["id"])];
        ts.push(after["state"] == "open");
        let mut row = thread_with(before, text(&batch["threadId"]), true);
        if batch["threadId"] == args["thread"] {
            let command = Command::Trigger {
                bot: &bot(Standing::Active),
                thread: &row,
                new: turn_id("event"),
                request: String::new(),
                authority: Authority::Owner,
            };
            row = apply(decide(command, 1300).unwrap()).thread.unwrap();
        }
        here.push(joins(before, &row, batch, Some(&policy), 1300));
    }
    (format!("{ts:?}"), format!("{here:?}"))
}

/// A cancel can name a turn, or a message that the turn took.
fn cancel_batch(case: &Value) -> (String, String) {
    let (args, before) = (&case["args"], &case["before"]);
    let ts = format!(
        "{} {}",
        text(&case["result"]["id"]),
        open_batches(&case["after"]).len()
    );
    // The receipt of a message names its turn.
    let input = &before["inputs"][text(&args["id"])];
    let turn = input["batchId"].as_str().unwrap_or(text(&args["id"]));
    let left = open_batches(before).into_iter().filter(|batch| {
        let row = thread_with(before, text(&batch["threadId"]), true);
        let command = Command::CancelTurn {
            thread: &row,
            turn: turn_id(turn),
        };
        let row = apply(decide(command, 1300).unwrap()).thread.unwrap_or(row);
        row.joinable(1300).is_some()
    });
    (ts, format!("{turn} {}", left.count()))
}

// Commands.

fn command(case: &Value) -> (String, String) {
    let (state, args) = (&case["before"], &case["args"]);
    let command = &args["command"];
    let ended = |state: &Value, id: &str| state["turns"][id]["conclusion"].to_string();
    match text(&command["kind"]) {
        "rename_thread" => rename(case, &command["title"], &command["threadId"]),
        "cancel_turn" => {
            let id = text(&command["turnId"]);
            let row = text(&state["turns"][id]["threadId"]);
            let row = thread(state, row, &Value::Null);
            let command = Command::CancelTurn {
                thread: &row,
                turn: turn_id(id),
            };
            let end = apply(decide(command, 0).unwrap()).ends.remove(0);
            assert_eq!(end.ending, Ending::Cancelled);
            (ended(&case["after"], id), "\"cancelled\"".into())
        }
        "input" => {
            let ts = match case["error"].as_str() {
                Some(error) => error.to_owned(),
                None => text(&case["result"]["disposition"]["value"]).to_owned(),
            };
            let row = thread(state, text(&command["threadId"]), &Value::Null);
            let mut input = command.clone();
            input["id"] = json!(if case["error"].is_null() { &ts } else { "new" });
            let sent = send_one(
                state,
                &row,
                &input,
                None,
                number(&args["now"]),
                &Value::Null,
            );
            (ts, sent.map_or_else(refused, |sent| sent.1))
        }
        kind => panic!("{kind}"),
    }
}

// Budgets.

fn budget(rule: &str, case: &Value) -> Result<(String, String), &'static str> {
    let (args, before) = (&case["args"], &case["before"]);
    if rule == "rootBudgetPolicy" {
        return budget_policy(&args[0], case);
    }
    let id = text(&args["root"]);
    let row = root(before, id);
    let rest = &args["rest"];
    let after = || root(&case["after"], id);
    match rule {
        "rootBudgetExhausted" => {
            let policy = &rest[0];
            if !policy["maxCost"].is_null() {
                return Err("cost limits");
            }
            let limits = match policy {
                Value::Null => Limits::default(),
                policy => Limits {
                    ms: policy["maxDurationMs"].as_u64().and_then(NonZeroU64::new),
                    tokens: policy["maxTokens"].as_u64(),
                },
            };
            let here = row.exhausted(&limits, number(&rest[1]));
            Ok((case["result"].to_string(), here.to_string()))
        }
        "rootBudgetSpent" => {
            let spent = row.spent(number(&rest[0]));
            let ts = format!(
                "{} {}",
                case["result"]["durationMs"], case["result"]["tokens"]
            );
            Ok((ts, format!("{} {}", spent.ms, spent.tokens)))
        }
        "reserveRootBudget" => {
            let budget = &before["budgets"][id];
            if !budget["active"][text(&rest[0])].is_null() {
                return Err("a run that starts twice");
            }
            let state = json!({ "threads": { "t": { "title": "T", "origin": "owner",
                "createdAt": 0, "lastTurnOrdinal": 1 } } });
            let mut thread = serde_json::to_value(thread_with(&state, "t", true)).unwrap();
            thread["running"]["run"] = rest[0].clone();
            thread["running"]["root"] = json!(id);
            thread["running"]["claimed_at"] = Value::Null;
            let command = Command::Claimed {
                thread: &serde_json::from_value(thread).unwrap(),
                root: &row,
                run: RunId::new(text(&rest[0])).unwrap(),
            };
            let here = apply(decide(command, number(&rest[1])).unwrap()).root;
            Ok((format!("{:?}", after()), format!("{:?}", here.unwrap())))
        }
        "releaseRootBudget" | "settleRootBudget" => {
            let run = text(&rest[0]);
            let used = (rule == "settleRootBudget").then(|| Usage {
                ms: rest[1]["durationMs"].as_u64(),
                tokens: rest[1]["tokens"].as_u64().unwrap_or(0),
            });
            let mut thread = serde_json::to_value(thread_with(
                &json!({ "threads": { "t": { "title": "T", "origin": "owner", "createdAt": 0,
                    "lastTurnOrdinal": 1 } } }),
                "t",
                true,
            ))
            .unwrap();
            // A run that was settled before does not run any more.
            if before["budgets"][id]["active"][run].is_null() {
                thread["running"] = Value::Null;
            } else {
                thread["running"]["run"] = json!(run);
                thread["running"]["root"] = json!(id);
            }
            let thread: Thread = serde_json::from_value(thread).unwrap();
            let command = Command::End {
                bot: &bot(Standing::Active),
                thread: &thread,
                root: &row,
                workers: &slots(&[])[0],
                device: &slots(&["t"])[1],
                run: RunId::new(run).unwrap(),
                report: Report::Ended {
                    outcome: Outcome::Cancelled,
                    session: None,
                    used,
                    memory_changed: Vec::new(),
                },
            };
            let here = apply(decide(command, 0).unwrap()).root.unwrap_or(row);
            Ok((format!("{:?}", after()), format!("{here:?}")))
        }
        other => panic!("{other}"),
    }
}

fn budget_policy(given: &Value, case: &Value) -> Result<(String, String), &'static str> {
    if !given["maxCost"].is_null() {
        return Err("cost limits");
    }
    let ms = |policy: &Value| policy["maxDurationMs"].as_u64();
    let here = match ms(given) {
        None => Limits::DEFAULT.ms.map(NonZeroU64::get),
        // The type has no zero.
        Some(given) => NonZeroU64::new(given).map(NonZeroU64::get),
    };
    Ok((format!("{:?}", ms(&case["result"])), format!("{here:?}")))
}
