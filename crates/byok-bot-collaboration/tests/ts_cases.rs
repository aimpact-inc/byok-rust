//! Compares the rules with those of the TypeScript SDK, case by case. `ts/README.md` says where
//! the cases come from. The lists below name every case without a rule here and every place where
//! the results differ on purpose. The test fails when an entry is missing or no longer needed.
#![allow(clippy::unwrap_used, clippy::wildcard_enum_match_arm)]

use byok_bot_collaboration::rules::*;
use byok_bot_collaboration::{CardId, ClaimId, PersonId, QuestionId, ThreadId, TurnId};
use byok_kernel::{InstallationId, RunId};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU64;
use std::slice::from_ref;

const CASES: &str = include_str!("ts/rule-cases.ndjson");

/// For the turns that touch no other thread.
const NOTHING: Reach<'static> = Reach {
    threads: &[],
    reacted: &[],
    routines: &[],
    open_routines: None,
    active: 0,
    providers: &[],
    replaces: None,
    limits: &Limits::DEFAULT,
};

/// Cases without a rule here: why, how many, and where the behavior belongs.
const NOT_PORTED: &[(&str, usize, &str)] = &[
    (
        "news for a message of the owner",
        2,
        "a message is its own root, so it never has news",
    ),
    (
        "a result that the owner saw before it ended",
        1,
        "every result is new when its run ends",
    ),
    (
        "a result that is applied twice",
        2,
        "`Command::End` finds no run",
    ),
    ("an emoji that is not one", 13, "B-3, at the border"),
    (
        "a reply that does not match its digest",
        2,
        "the text of a reply comes from the store",
    ),
    ("a card without a row", 1, "a command names a row"),
    (
        "a turn charged to another root",
        3,
        "a test of TS adds it by hand; no command makes one",
    ),
    ("an offer that cannot be written", 1, "B-3"),
    ("a sealed routine, whose offer the Host makes", 2, "B-3"),
    ("too many images in one message", 1, "B-3, at the border"),
    ("a turn that ended before", 2, "`Command::End` finds no run"),
    ("a turn id that exists", 4, "`decide_once`"),
    ("a turn that does not wait", 3, "`Command::Start` took it"),
    ("a run that holds its slot", 1, "`Refusal::ThreadBusy`"),
    ("a run that starts twice", 1, "`Refusal::ThreadBusy`"),
    ("cost limits", 5, "dropped: nothing reports a cost"),
    (
        "a message with the authority of a Bot",
        4,
        "`admitUserInput` takes text that the Host wrote, and no command here does. \
         `Command::Send` holds only the words of a person",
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
        rule: "closeThread",
        results: &[(3, "is the last result", "leaves the last result")],
        why: "Intended (owner, 2026-12-23): a turn that never started has no result, so its end \
              does not hide a reply that the owner has not seen.",
    },
    Difference {
        rule: "commitCommand",
        results: &[(
            1,
            "\"cancelled\" is the last result",
            "\"cancelled\" leaves the last result",
        )],
        why: "The same, for one turn that the owner cancels.",
    },
    Difference {
        rule: "applyTurnOutcome",
        results: &[(1, "[]", "[\"no bot_stopped\"]")],
        why: "TS writes a line for the audit. Here the end of the turn says what was not asked.",
    },
    Difference {
        rule: "applyBotForward",
        results: &[(2, "no second turn", "a second turn")],
        why: "TS never forwards the same message to the same thread again. Here only one result \
              cannot do it twice, and the end of a run is applied once.",
    },
    Difference {
        rule: "ownerForward",
        results: &[(1, "no second turn", "a second turn")],
        why: "A repeated request gets its receipt from `decide_once`. A new request is a new turn, \
              so a new note of the owner is not lost.",
    },
    Difference {
        rule: "recordThreadTurnReport",
        results: &[(
            1,
            "rootA: told of e1 e2 e3 (bot)",
            "rootA: told of e1 e2 (bot), waits: e3",
        )],
        why: "A turn that still waits takes the news three seconds later. The end of a run then does \
              not have to read the main thread.",
    },
    Difference {
        rule: "settleCardRun",
        results: &[
            (1, "unknown: deadline", "done: {\"sent\":true}"),
            (1, "unknown: deadline", "unknown, then done"),
            (1, "unknown: cancelled", "unknown, then done"),
            (1, "unknown: restart", "unknown, then done"),
        ],
        why: "Intended (owner, 2026-12-23): what somebody learns about an action is never too late. \
              It ends a card that still waits for it, and an unknown end takes it once.",
    },
    Difference {
        rule: "retryDeclinedResume",
        results: &[(1, "false", "true")],
        why: "A thread that was closed and opened again is open. The run did not start, so the turn \
              waits there again and the request is not lost.",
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
    assert_eq!(matches, 745);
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
        "commitCommand" => command(case),
        "applyTurnOutcome" => Ok(ask(case)),
        "expireCards" | "expireCardRuns" | "reportCardDecisions" => Ok(cards(case)),
        "startCardRun" | "endCardRun" | "settleCardCall" | "settleCardRun" => one_card(case),
        "expireQuestions" => Ok(expire_questions(case)),
        "questionDue" => Ok(questions_due(case)),
        "recordQuestionAnswer" => Ok(answer(case, &case["args"], &case["args"]["question"])),
        "applyOpenThread"
        | "applyMessageThread"
        | "applyContinueThread"
        | "applyRetitleThread"
        | "applyRetargetThread"
        | "applyBotForward"
        | "applyBotReact" => deeds(case),
        "ownerForward" => owner_forward(case),
        "recordThreadTurnReport" => note(case),
        "flushThreadReports" => Ok(tell(case)),
        "consumeRootReports" => Err("news for a message of the owner"),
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

fn each(list: &Value) -> impl Iterator<Item = &Value> {
    list.as_array().into_iter().flatten()
}

fn turn_id(id: &str) -> TurnId {
    TurnId::new(id).unwrap()
}

fn bot(standing: Standing) -> Bot {
    serde_json::from_value(
        json!({ "id": "bot", "main": "main", "standing": standing, "mode": "auto" }),
    )
    .unwrap()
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
            "lane": "foreground", "joins_until": batch["sealAt"], "block": null, "tries": 0 })
    }));
    let setup = &row["session"]["provider"];
    let setup = json!({ "provider": if setup.is_null() { &row["provider"] } else { setup },
        "runtime": "runtime", "account": "default", "opening": "1",
        "can_resume": true });
    let session = &row["session"]["sessionRef"];
    let running = running.first().map(|turn| {
        let mut setup = setup.clone();
        setup["provider"] = json!("provider");
        let plan = match session {
            Value::Null => json!({ "plan": "fresh", "reset": null }),
            session => json!({ "plan": "resume", "session": session }),
        };
        json!({ "turn": turn["id"], "root": turn["root"], "run": turn["id"], "since": 0,
            "claimed_at": 0, "device": "device", "setup": setup, "session": plan, "cancelling": false,
            "lane": "foreground", "tries": 0 })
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
        Value::Null if row["state"] != "closed" => {
            json!({ "state": "open", "queue": queue, "asks": asks(state, id), "session": slot,
                "shelf": null })
        }
        at => json!({ "state": "closed", "at": at.as_u64().unwrap_or(0) }),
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
        "provider": row["provider"], "provider_reason": row["reason"],
        "replaces": row["providerFallback"], "state": state, "running": running,
        "last": last.map(|last| ended(last, viewed)), "quiet_since": quiet_since, "untold": [],
    });
    serde_json::from_value(row).unwrap()
}

/// What waits for the owner in a thread, and the actions that have not ended.
fn asks(state: &Value, thread: &str) -> Vec<Value> {
    let here = |row: &&Value| state["turns"][text(&row["turnId"])]["threadId"] == thread;
    let questions = rows(&state["questions"])
        .filter(here)
        .filter(|question| question["answer"].is_null() && question["closed"] != true)
        .map(|question| {
            json!({ "ask": "question", "root": "r", "question": question["id"],
                "expires_at": question["expiresAt"] })
        });
    let cards = rows(&state["cards"]).filter(here).filter_map(|card| {
        let approval = json!({ "by": "owner", "at": card["decidedAt"].as_u64().unwrap_or(0) });
        let settled = !card["result"].is_null() || !card["error"].is_null();
        let step = match text(&card["state"]) {
            "pending" => json!({ "step": "pending", "expires_at": card["expiresAt"] }),
            "confirmed" if settled => return None,
            "confirmed" if card["run"].is_null() => {
                json!({ "step": "approved", "approval": approval })
            }
            "confirmed" => json!({ "step": "acting", "approval": approval, "claim": "claim",
                "until": card["run"]["deadlineAt"] }),
            _ => return None,
        };
        Some(json!({ "ask": "card", "root": "r", "card": card["id"], "step": step }))
    });
    questions.chain(cards).collect()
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
        "joins_until": null, "block": block, "tries": 0 })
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
        quoted: Vec::new(),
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
        audience: Audience::DirectOwner,
        work_class: WorkClass::Required,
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
    questions: Vec<Question>,
    question_ends: Vec<QuestionEnd>,
    cards: Vec<Card>,
    card_ends: Vec<CardEnd>,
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
            Row::Question(question) => outcome.questions.push(question),
            Row::QuestionEnd(end) => outcome.question_ends.push(end),
            Row::Card(card) => outcome.cards.push(card),
            Row::CardEnd(end) => outcome.card_ends.push(end),
            Row::Bot(_)
            | Row::Slots(_)
            | Row::Rule(_)
            | Row::Reactions(_)
            | Row::Routine(_)
            | Row::OpenRoutines(_)
            | Row::Receipt(_)
            | Row::WorkingState(_) => {}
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
        _ => None,
    });
    released.collect()
}

// Threads.

/// Whether the last result of a thread is one of these turns, which never started.
fn last_of(last: Option<&Last>, cancelled: &[&str]) -> &'static str {
    let is_cancelled = last.is_some_and(|last| cancelled.contains(&last.turn.as_str()));
    if is_cancelled {
        "is the last result"
    } else {
        "leaves the last result"
    }
}

fn with_asks(thread: &Thread, asks: &[Value]) -> Thread {
    let mut row = serde_json::to_value(thread).unwrap();
    if thread.is_open() {
        row["state"]["asks"] = json!(asks);
    }
    serde_json::from_value(row).unwrap()
}

/// The model that the owner picked, and why the thread has another one.
fn replaced(fallback: &Value) -> Option<Replaced> {
    serde_json::from_value(fallback.clone()).unwrap()
}

fn status(case: &Value) -> Result<(String, String), &'static str> {
    let (row, facts, result) = (
        &case["args"]["thread"],
        &case["args"]["facts"],
        &case["result"],
    );
    let reason = &result["reason"];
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
    let asks = list(&facts["questions"])
        .into_iter()
        .map(|id| json!({ "ask": "question", "root": "r", "question": id, "expires_at": null }));
    let step = json!({ "step": "pending", "expires_at": 0 });
    let pending = list(&facts["cards"])
        .into_iter()
        .map(|id| json!({ "ask": "card", "root": "r", "card": id, "step": step }));
    let step = json!({ "step": "approved", "approval": { "by": "owner", "at": 0 } });
    let actions = list(&facts["actions"])
        .into_iter()
        .map(|id| json!({ "ask": "card", "root": "r", "card": id, "step": step }));
    let asks: Vec<Value> = actions.chain(pending).chain(asks).collect();
    let thread = with_asks(&thread, &asks);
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
        Some("question") => format!("question {}", turn(&reason["questionId"])),
        Some("card") => format!("card {}", turn(&reason["cardId"])),
        Some("action") => format!("action {}", turn(&reason["cardId"])),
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
        Status::Acting { card } => format!("action {card}"),
        Status::NeedsYou(Need::Question { question }) => format!("question {question}"),
        Status::NeedsYou(Need::Card { card }) => format!("card {card}"),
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
    ts += &format!(" {:?}", replaced(&result["providerFallback"]).as_ref());
    here += &format!(" {:?}", thread.replaces());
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
            let asked = |row: &&Value| after["turns"][text(&row["turnId"])]["threadId"] == id;
            let cards = rows(&after["cards"]).filter(asked).filter(|card| {
                let before = &before["cards"][text(&card["id"])];
                before["state"] != card["state"] || before["error"] != card["error"]
            });
            let questions = rows(&after["questions"])
                .filter(asked)
                .filter(|question| question["closed"] == true)
                .filter(|row| before["questions"][text(&row["id"])]["closed"].is_null());
            let cards: Vec<_> = cards.map(|card| (text(&card["id"]), say(card))).collect();
            let questions: Vec<_> = questions.map(|row| text(&row["id"])).collect();
            let sessions: Vec<_> = sessions.collect();
            format!("{at:?} {turns:?} {sessions:?} {cards:?} {questions:?}")
        }
    };
    let command = Command::CloseThread {
        roots: &[],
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
            let cards = outcome.card_ends.iter();
            let mut cards: Vec<_> = cards
                .map(|end| (end.card.as_str(), say_end(&end.ending)))
                .collect();
            cards.sort();
            let questions = outcome.question_ends.iter();
            let questions: Vec<_> = questions.map(|end| end.question.as_str()).collect();
            let here = format!("{at:?} {turns:?} {sessions:?} {cards:?} {questions:?}");
            if ts == here {
                // All of this is the same, so say what the close does to the last result.
                let turns: Vec<&str> = turns.into_iter().collect();
                let after = thread(after, id, &args["facts"]);
                let last = outcome.thread.as_ref().unwrap_or(&row).last();
                let (ts, here) = (last_of(after.last(), &turns), last_of(last, &turns));
                return (ts.into(), here.into());
            }
            here
        }
    };
    (ts, here)
}

fn closed_at(thread: &Thread) -> Option<u64> {
    match thread.status(&Live::default()) {
        Status::Resolved { closed_at } => Some(closed_at),
        _ => None,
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
        "id": id, "of_main": true, "running": running,
        "spent": { "ms": budget["spentDurationMs"].as_u64().unwrap_or(0),
            "tokens": budget["spentTokens"].as_u64().unwrap_or(0) },
        "limits": { "ms": policy["maxDurationMs"], "tokens": policy["maxTokens"] },
        "opened": budget["thread"].as_u64().unwrap_or(0),
        "messages": budget["threadMessage"].as_u64().unwrap_or(0),
        "continued": continued(budget),
    });
    serde_json::from_value(root).unwrap()
}

/// How often each thread went on by itself. TS counts the whole root beside this, and some tests set
/// only that.
fn continued(budget: &Value) -> BTreeMap<String, u64> {
    let threads = budget["threadContinuations"].as_object();
    let count = |(id, times): (&String, &Value)| (id.clone(), number(times));
    let mut each: BTreeMap<String, u64> = threads.into_iter().flatten().map(count).collect();
    let all = budget["continuation"].as_u64().unwrap_or(0);
    let rest = all.saturating_sub(each.values().sum());
    if rest > 0 {
        each.insert("others".into(), rest);
    }
    each
}

fn owner() -> PersonId {
    PersonId::new("owner").unwrap()
}

/// The row of a turn that runs, in the thread `t` of root `r`.
fn asking(id: &str) -> Turn {
    let row = json!({ "id": id, "thread": "t", "root": "r", "ordinal": 1, "authority": "owner",
        "source": { "from": "event", "request": "" } });
    serde_json::from_value(row).unwrap()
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
        turn: &asking(run.turn.as_str()),
        owner: &owner(),
        rules: &[],
        reach: &NOTHING,
        report: Report::Ended {
            outcome: Outcome::Succeeded {
                note: None,
                asks: Vec::new(),
                deeds: Vec::new(),
                working_state: None,
            },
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
        turn: &asking(run.turn.as_str()),
        owner: &owner(),
        rules: &[],
        reach: &NOTHING,
        report: Report::NotStarted { session_lost: true },
    };
    let outcome = apply(decide(command, 20).unwrap());
    let retried = outcome.thread.unwrap().next().is_some();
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
            audience: Audience::DirectOwner,
            message: Message {
                id: id.to_owned(),
                text: text(&turn["request"]).to_owned(),
                quoted: Vec::new(),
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
            audience: Audience::DirectOwner,
            work_class: WorkClass::Maintenance,
        },
        "answer" | "action_result" => return Ok(follow_up(case, &row)),
        "thread_open" | "thread_message" | "continuation" | "forward" => {
            return Ok(handed(case, &row));
        }
        _ => return Ok(told(case, &row)),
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
            turn: &asking(id),
            owner: &owner(),
            rules: &[],
            reach: &NOTHING,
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
            can_resume: true,
        },
        replaces: None,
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
                audience: Audience::DirectOwner,
                work_class: WorkClass::Maintenance,
            }
        } else {
            let input = json!({ "key": "k", "request": "" });
            Command::Send {
                bot: &bot,
                thread: &row,
                joinable: None,
                new,
                sender: "owner".into(),
                audience: Audience::DirectOwner,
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

/// The limits that hold, with the default of each one that is not given, or the one that is refused.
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
    let here = match window.map(|window| Coalesce::new(window, items, bytes, context)) {
        Some(Ok(policy)) => format!("{policy:?}"),
        Some(Err(error)) => error.to_string(),
        // A fraction of a millisecond has no value of the type.
        None => "window_ms is out of range".into(),
    };
    let ts = match case["error"].as_str() {
        // Written out, because `Coalesce` cannot hold a value beyond the limits.
        None => format!(
            "Coalesce {{ window_ms: {}, max_messages: {}, max_bytes: {} }}",
            case["result"]["windowMs"], case["result"]["maxItems"], case["result"]["maxBytes"]
        ),
        Some(error) => {
            let names = [
                ("windowMs", "window_ms"),
                ("maxItems", "max_messages"),
                ("maxBytes", "max_bytes"),
            ];
            let refused = |(name, _): &&(&str, &str)| error.contains(name);
            let (_, name) = names.iter().find(refused).unwrap();
            format!("{name} is out of range")
        }
    };
    (ts, here)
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
        answer: Some(Answer {
            digest: digest(known),
            reply: Reply::Turn(turn_id(
                known["batchId"].as_str().unwrap_or(text(&input["id"])),
            )),
            at: now,
            look_at: now + 1,
        }),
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
        audience: Audience::DirectOwner,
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
        _ => 0,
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
        "device": "device", "setup": { "provider": "p", "runtime": "r", "account": "default", "opening": "1",
        "can_resume": true },
        "session": { "plan": "fresh", "reset": null }, "cancelling": false,
            "lane": "foreground", "tries": 0 });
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
        turn: &asking("busy"),
        owner: &owner(),
        rules: &[],
        reach: &NOTHING,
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
                audience: Audience::DirectOwner,
                work_class: WorkClass::Maintenance,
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
            end: None,
            roots: &[],
            thread: &row,
            turn: turn_id(turn),
        };
        let row = apply(decide(command, 1300).unwrap()).thread.unwrap_or(row);
        row.joinable(1300).is_some()
    });
    (ts, format!("{turn} {}", left.count()))
}

// Commands.

fn command(case: &Value) -> Result<(String, String), &'static str> {
    let (state, args) = (&case["before"], &case["args"]);
    let command = &args["command"];
    let ended = |state: &Value, id: &str| state["turns"][id]["conclusion"].to_string();
    Ok(match text(&command["kind"]) {
        "rename_thread" => rename(case, &command["title"], &command["threadId"]),
        "cancel_turn" => {
            let id = text(&command["turnId"]);
            let row = text(&state["turns"][id]["threadId"]);
            let row = thread(state, row, &Value::Null);
            let command = Command::CancelTurn {
                end: None,
                roots: &[],
                thread: &row,
                turn: turn_id(id),
            };
            let outcome = apply(decide(command, 0).unwrap());
            assert_eq!(outcome.ends[0].ending, Ending::Cancelled);
            let last = outcome.thread.unwrap();
            let here = last_of(last.last(), &[id]);
            let after = thread(&case["after"], last.id().as_str(), &Value::Null);
            let ts = ended(&case["after"], id);
            (
                format!("{ts} {}", last_of(after.last(), &[id])),
                format!("\"cancelled\" {here}"),
            )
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
        "decide" | "cancel_card" => decide_card(case, command),
        "answer" => answer(case, command, &command["questionId"]),
        kind => panic!("{kind}"),
    })
}

// Cards.

fn text_or(value: &Value) -> &str {
    value.as_str().unwrap_or_default()
}

/// Where a card of TS stands.
fn say(card: &Value) -> String {
    let (error, result) = (&card["error"], &card["result"]);
    match text(&card["state"]) {
        "confirmed" if !card["runEnd"].is_null() => format!("unknown: {}", text(&card["runEnd"])),
        "confirmed" if text_or(error) == "Cancelled by the owner before the connector started" => {
            "not run: cancelled".into()
        }
        "confirmed" if text_or(error).starts_with("The Host no longer offers") => {
            "not run: not_offered".into()
        }
        "confirmed" if !error.is_null() => format!("failed: {}", text(error)),
        "confirmed" if !result.is_null() => format!("done: {result}"),
        "confirmed" if card["run"].is_null() => {
            format!(
                "approved by {}",
                card["confirmedBy"].as_str().unwrap_or("owner")
            )
        }
        "confirmed" => format!("acting until {}", card["run"]["deadlineAt"]),
        state => state.to_owned(),
    }
}

fn say_step(step: &Step) -> String {
    match step {
        Step::Pending { .. } => "pending".into(),
        Step::Approved { approval } => match approval.by {
            Approver::Owner => "approved by owner".into(),
            Approver::Rule(_) => "approved by rule".into(),
        },
        Step::Acting { until, .. } => format!("acting until {until}"),
    }
}

fn say_end(ending: &CardEnding) -> String {
    let word = |value: Value| text(&value).to_owned();
    match ending {
        CardEnding::Rejected => "rejected".into(),
        CardEnding::Expired => "expired".into(),
        CardEnding::Approved { outcome, .. } => match outcome {
            ActionOutcome::Done { result } => format!("done: {}", result.as_ref().unwrap()),
            ActionOutcome::Failed { error } => format!("failed: {error}"),
            ActionOutcome::NotRun { why } => format!("not run: {}", word(json!(why))),
            ActionOutcome::Unknown {
                later:
                    Later::Learned {
                        report: ActionReport::Done { .. },
                        ..
                    },
                ..
            } => "unknown, then done".into(),
            ActionOutcome::Unknown { why, .. } => match why {
                Lost::HostRestarted => "unknown: restart".into(),
                why => format!("unknown: {}", word(json!(why))),
            },
        },
    }
}

/// The rows of one card, with the state that holds its thread and its turn.
struct Asked {
    thread: Thread,
    card: Card,
    end: Option<CardEnd>,
}

impl Asked {
    fn new(state: &Value, card: &Value) -> Self {
        let turn = &state["turns"][text(&card["turnId"])];
        let id = text(&turn["threadId"]);
        let action = &card["action"];
        let row = json!({ "id": card["id"], "digest": "digest",
            "about": { "thread": id, "turn": turn["id"], "root": turn["root"],
                "authority": turn["authority"], "owner": "owner", "of_main": true },
            "proposal": { "proposal": "action", "summary": action["summary"],
                "draft": action["draft"].to_string(),
                "target": Target::NoAccount,
                "kind": { "action": action["action"], "contract": "1", "repeatable": true } } });
        let approval = json!({ "by": "owner", "at": 0 });
        let ending = match say(card).split(':').next().unwrap() {
            "pending" | "acting until" => None,
            ended @ ("rejected" | "expired") => Some(json!({ "ending": ended })),
            "unknown" => Some(json!({ "ending": "approved", "approval": approval,
                "outcome": { "outcome": "unknown", "why": "deadline",
                    "later": { "later": "open" } } })),
            _ if card["result"].is_null() && card["error"].is_null() => None,
            _ => Some(json!({ "ending": "approved", "approval": approval,
                "outcome": { "outcome": "done", "result": "" } })),
        };
        let end = ending.map(|ending| json!({ "card": card["id"], "at": 0, "ending": ending }));
        Self {
            thread: thread(state, id, &Value::Null),
            card: serde_json::from_value(row).unwrap(),
            end: end.map(|end| serde_json::from_value(end).unwrap()),
        }
    }

    fn ask(&self, step: OnCard<'_>, now: u64) -> Result<Applied, Refusal> {
        let command = Command::Card {
            bot: &bot(Standing::Active),
            thread: &self.thread,
            card: &self.card,
            root: None,
            new: turn_id("new"),
            step,
        };
        decide(command, now).map(apply)
    }

    /// Where the card stands after a step, and the turn that the step queued.
    fn after(&self, outcome: &Applied) -> (Option<String>, Option<String>) {
        let thread = outcome.thread.as_ref().unwrap_or(&self.thread);
        let step = thread.asks().iter().find_map(|ask| match ask {
            Ask::Card { card, step, .. } if *card == self.card.id => Some(say_step(step)),
            _ => None,
        });
        let end = outcome.card_ends.first().map(|end| say_end(&end.ending));
        let turn = outcome.turn.as_ref();
        let turn = turn.map(|turn| format!("{} {}", turn.root, text(&json!(turn.authority))));
        (end.or(step), turn)
    }
}

/// The report that leads to where a card of TS stands.
fn report(card: &Value) -> ActionReport {
    match card["error"].as_str() {
        Some(error) => ActionReport::Failed {
            error: error.to_owned(),
        },
        None => ActionReport::Done {
            result: Some(card["result"].to_string()),
        },
    }
}

/// A step of the sync, for all cards. TS queues the turn that tells the Bot in a later step than
/// the end of the card. Here the end queues it, so this looks at the end again.
fn cards(case: &Value) -> (String, String) {
    let (state, after) = (&case["before"], &case["after"]);
    let reports = case["rule"] == "reportCardDecisions";
    let (mut ts, mut here) = (Vec::new(), Vec::new());
    for card in rows(&state["cards"]) {
        let id = text(&card["id"]);
        let later = &after["cards"][id];
        if !reports {
            let asked = Asked::new(state, card);
            let outcome = asked.ask(OnCard::Expire, number(&case["args"][0]));
            // TS has one step for cards that wait and one for actions that run.
            let of_step = (case["rule"] == "expireCards") == (card["state"] == "pending");
            let outcome = outcome.ok().filter(|_| of_step).unwrap_or_default();
            ts.push(say(later));
            here.push(asked.after(&outcome).0.unwrap_or_else(|| say(card)));
            continue;
        }
        let new: Vec<String> = rows(&after["turns"])
            .filter(|turn| state["turns"][text(&turn["id"])].is_null())
            .map(|turn| format!("{} {}", text(&turn["root"]), text(&turn["authority"])))
            .collect();
        ts.push(new.join(","));
        // The card before its end, and the end again.
        let mut open = card.clone();
        for field in ["result", "error", "runEnd"] {
            open[field] = Value::Null;
        }
        let (step, now) = match say(card).split(':').next().unwrap() {
            _ if card["decisionReported"] == true => {
                here.push(String::new());
                continue;
            }
            "rejected" => {
                open["state"] = json!("pending");
                open["expiresAt"] = json!(u64::MAX);
                let step = OnCard::Decide {
                    by: owner(),
                    shown: "digest".into(),
                    verdict: Verdict::Reject,
                    rule: None,
                    end: None,
                };
                (step, 1000)
            }
            "expired" => {
                open["state"] = json!("pending");
                (OnCard::Expire, number(&card["expiresAt"]))
            }
            "done" | "failed" | "unknown" | "not run" => {
                open["run"] = json!({ "deadlineAt": u64::MAX });
                let report = report(card);
                (OnCard::End { report, end: None }, 1000)
            }
            _ => {
                here.push(String::new());
                continue;
            }
        };
        let mut state = state.clone();
        state["cards"][id] = open.clone();
        let asked = Asked::new(&state, &open);
        let outcome = asked.ask(step, now).unwrap_or_default();
        here.push(asked.after(&outcome).1.unwrap_or_default());
    }
    (format!("{ts:?}"), format!("{here:?}"))
}

fn claim() -> ClaimId {
    ClaimId::new("claim").unwrap()
}

/// A step of one card, without the state around it.
fn one_card(case: &Value) -> Result<(String, String), &'static str> {
    let (card, args) = (&case["before"]["card"], &case["args"]);
    if card.is_null() {
        return Err("a card without a row");
    }
    let mut state = json!({ "threads": { "t": { "title": "T", "origin": "owner", "createdAt": 0,
        "lastTurnOrdinal": 1 } }, "turns": {}, "cards": {} });
    let turn = text(&card["turnId"]);
    state["turns"][turn] = json!({ "id": turn, "threadId": "t", "root": turn, "source": "user",
        "authority": "owner", "ordinal": 1, "conclusion": "succeeded" });
    state["cards"][text(&card["id"])] = card.clone();
    let asked = Asked::new(&state, card);
    let end = asked.end.as_ref();
    let after = &case["after"]["card"];
    let outcome = match text(&case["rule"]) {
        "startCardRun" => {
            let Proposal::Action(action) = &asked.card.proposal else {
                panic!("{case}")
            };
            let offer = Offer::new(action.kind.clone(), number(&args[1])).unwrap();
            let step = OnCard::Start {
                claim: claim(),
                offer: Some(&offer),
                rule: None,
            };
            asked.ask(step, number(&args[0]))
        }
        "endCardRun" => {
            assert_eq!(args[0], "restart");
            let why = Gone::HostRestarted;
            asked.ask(
                OnCard::Lose {
                    claim: claim(),
                    why,
                },
                0,
            )
        }
        "settleCardCall" if card["run"].is_null() => {
            let step = OnCard::Start {
                claim: claim(),
                offer: None,
                rule: None,
            };
            asked.ask(step, 0)
        }
        "settleCardCall" => {
            let report = report(after);
            asked.ask(OnCard::End { report, end }, 0)
        }
        _ => {
            let report = report(&args[0]);
            asked.ask(OnCard::End { report, end }, number(&args[1]))
        }
    };
    let here = match outcome {
        Err(Refusal::CardNotReady) => say(card),
        outcome => asked
            .after(&outcome.unwrap())
            .0
            .unwrap_or_else(|| say(card)),
    };
    Ok((say(after), here))
}

fn decide_card(case: &Value, command: &Value) -> (String, String) {
    let (state, now) = (&case["before"], number(&case["args"]["now"]));
    let id = text(&command["cardId"]);
    let card = &state["cards"][id];
    let asked = Asked::new(state, card);
    let step = if command["kind"] == "decide" {
        OnCard::Decide {
            by: owner(),
            shown: "digest".into(),
            verdict: if command["decision"] == "confirmed" {
                Verdict::Approve
            } else {
                Verdict::Reject
            },
            rule: None,
            end: asked.end.as_ref(),
        }
    } else {
        OnCard::Cancel { by: owner() }
    };
    let accepted = case["result"]["disposition"]["outcome"] == "accepted";
    let ts = format!("{accepted} {}", say(&case["after"]["cards"][id]));
    let outcome = asked.ask(step, now);
    let accepted = outcome.is_ok();
    // The time of the card is over. TS expires it with the refusal, here its own command does.
    let outcome = match outcome {
        Err(Refusal::TooLate) if asked.end.is_none() => asked.ask(OnCard::Expire, now),
        outcome => outcome,
    };
    let place = asked.after(&outcome.unwrap_or_default()).0;
    let place = place.unwrap_or_else(|| say(card));
    (ts, format!("{accepted} {place}"))
}

/// The turn that TS adds for an answer or for the end of a card.
fn follow_up(case: &Value, row: &Thread) -> (String, String) {
    let turn = &case["args"];
    let (id, thread) = (text(&turn["id"]), row.id().as_str());
    let about = json!({ "thread": thread, "turn": "asked", "root": turn["root"],
        "authority": turn["authority"], "owner": "owner", "of_main": true });
    let active = bot(Standing::Active);
    let decision = if turn["source"] == "answer" {
        let value = json!({ "answerKind": "single_choice", "recommended": "yes", "undoable": true,
            "options": [{ "id": "yes", "label": "Yes" }, { "id": "no", "label": "No" }],
            "expires": { "default": "yes", "minutes": 10 } });
        let question = Question {
            id: QuestionId::new("q").unwrap(),
            about: serde_json::from_value(about).unwrap(),
            text: String::new(),
            answers: answers(&value).unwrap(),
        };
        // `isOwnerAnswer` in `rules/turn.ts`: only the default stays in the root of the question.
        let is_default = turn["root"] != id;
        let ask = json!({ "ask": "question", "root": "r", "question": "q",
            "expires_at": if is_default { 0 } else { 1 } });
        let answer = OnQuestion::Answer {
            by: owner(),
            answer: "yes".into(),
            end: None,
        };
        let command = Command::Question {
            bot: &active,
            thread: &with_asks(row, &[ask]),
            question: &question,
            new: turn_id(id),
            step: if is_default {
                OnQuestion::Expire
            } else {
                answer
            },
        };
        decide(command, 0)
    } else {
        let step = json!({ "step": "acting", "claim": "claim", "until": 1, "approval": { "by": "owner", "at": 0 } });
        let ask = json!({ "ask": "card", "root": "r", "card": "c", "step": step });
        let card = json!({ "id": "c", "about": about, "digest": "", "proposal": {
            "proposal": "action", "summary": "", "draft": "{}", "target": Target::NoAccount,
            "kind": { "action": "a", "contract": "1", "repeatable": false } } });
        let command = Command::Card {
            bot: &active,
            thread: &with_asks(row, &[ask]),
            card: &serde_json::from_value(card).unwrap(),
            root: None,
            new: turn_id(id),
            step: OnCard::End {
                report: ActionReport::Done { result: None },
                end: None,
            },
        };
        decide(command, 0)
    };
    let here = match decision {
        Err(refusal) => refused(refusal),
        Ok(decision) => {
            let turn = apply(decision).turn.unwrap();
            format!("{} {}", turn.ordinal, turn.root)
        }
    };
    let ts = match case["error"].as_str() {
        Some(error) => error.to_owned(),
        None => {
            let added = &case["after"]["turns"][id];
            format!("{} {}", added["ordinal"], text(&added["root"]))
        }
    };
    (ts, here)
}

// Questions.

fn answers(value: &Value) -> Option<Answers> {
    if value["answerKind"] != "single_choice" {
        return Some(Answers::Text);
    }
    let options = value["options"].as_array().unwrap().iter();
    let options = options.map(|option| AnswerOption {
        id: text(&option["id"]).to_owned(),
        label: text(&option["label"]).to_owned(),
        consequence: option["consequence"].as_str().map(str::to_owned),
    });
    let default = value["expires"].as_object().map(|expires| DefaultAnswer {
        option: text(&expires["default"]).to_owned(),
        after_ms: number(&expires["minutes"]) * 60_000,
    });
    // The type has no question without these two.
    let recommended = value["recommended"].as_str()?.to_owned();
    let undoable = value["undoable"].as_bool()?;
    Choices::new(options.collect(), recommended, undoable, default)
        .ok()
        .map(Answers::Choice)
}

/// Asks about one question of a state, and says how it stands afterwards.
fn question(
    state: &Value,
    row: &Value,
    active: bool,
    step: impl FnOnce(Option<&QuestionEnd>) -> (OnQuestion<'_>, u64),
) -> Result<String, Refusal> {
    let turn = &state["turns"][text(&row["turnId"])];
    let id = text(&turn["threadId"]);
    let about = json!({ "thread": id, "turn": turn["id"], "root": turn["root"],
        "authority": turn["authority"], "owner": "owner", "of_main": true });
    let question = Question {
        id: QuestionId::new(text(&row["id"])).unwrap(),
        about: serde_json::from_value(about).unwrap(),
        text: text(&row["value"]["question"]).to_owned(),
        answers: answers(&row["value"]).unwrap(),
    };
    let end = row["answer"].as_str().map(|answer| QuestionEnd {
        question: question.id.clone(),
        at: 0,
        ending: QuestionEnding::Answered {
            answer: answer.to_owned(),
            by: Answerer::Owner,
        },
    });
    let standing = if active {
        Standing::Active
    } else {
        Standing::Suspended
    };
    let (step, now) = step(end.as_ref());
    let command = Command::Question {
        bot: &bot(standing),
        thread: &thread(state, id, &Value::Null),
        question: &question,
        new: turn_id("new"),
        step,
    };
    let outcome = apply(decide(command, now)?);
    let Some(end) = outcome.question_ends.first() else {
        return Ok("no change".into());
    };
    let QuestionEnding::Answered { answer, by } = &end.ending else {
        panic!("{end:?}")
    };
    let by = match by {
        Answerer::Owner => "owner",
        Answerer::Default => "expiry",
    };
    let turn = outcome.turn.unwrap();
    let root = if turn.root == turn.id { "own" } else { "same" };
    let authority = json!(turn.authority);
    Ok(format!(
        "{answer} by {by}, {root} root, {}",
        text(&authority)
    ))
}

/// How a question of TS changed.
fn answered(case: &Value, id: &str) -> String {
    let (before, after) = (&case["before"], &case["after"]);
    let row = &after["questions"][id];
    if row["answer"] == before["questions"][id]["answer"] {
        return "no change".into();
    }
    let new = |turn: &&Value| {
        before["turns"][text(&turn["id"])].is_null()
            && turn["source"] == "answer"
            && turn["threadId"] == after["turns"][text(&row["turnId"])]["threadId"]
    };
    let turn = rows(&after["turns"]).find(new).unwrap();
    let root = if turn["root"] == turn["id"] {
        "own"
    } else {
        "same"
    };
    let (answer, by) = (text(&row["answer"]), text(&row["answeredBy"]));
    format!(
        "{answer} by {by}, {root} root, {}",
        text(&turn["authority"])
    )
}

fn answer(case: &Value, args: &Value, id: &Value) -> (String, String) {
    let row = &case["before"]["questions"][text(id)];
    let ts = match case["error"].as_str() {
        Some(_) => "refused".into(),
        None => answered(case, text(id)),
    };
    let now = number(&case["args"]["now"]);
    let here = question(&case["before"], row, true, |end| {
        let answer = text(&args["answer"]).to_owned();
        let by = owner();
        (OnQuestion::Answer { by, answer, end }, now)
    });
    (ts, here.unwrap_or_else(|_| "refused".into()))
}

fn is_active(case: &Value, question: &Value) -> bool {
    let turn = &case["before"]["turns"][text(&question["turnId"])];
    let active = case["args"]["active"].as_array().unwrap();
    active.contains(&turn["botId"])
}

fn expire_questions(case: &Value) -> (String, String) {
    let now = number(&case["args"]["now"]);
    let (mut ts, mut here) = (Vec::new(), Vec::new());
    for row in rows(&case["before"]["questions"]) {
        ts.push(answered(case, text(&row["id"])));
        let active = is_active(case, row);
        let ended = question(&case["before"], row, active, |_| (OnQuestion::Expire, now));
        here.push(ended.unwrap_or_else(|_| "no change".into()));
    }
    let changed = |list: Vec<String>| -> Vec<String> {
        list.into_iter().filter(|row| row != "no change").collect()
    };
    (format!("{:?}", changed(ts)), format!("{:?}", changed(here)))
}

fn questions_due(case: &Value) -> (String, String) {
    let state = &case["before"];
    let mut here = Vec::new();
    for row in rows(&state["questions"]).filter(|row| is_active(case, row)) {
        let mut state = state.clone();
        state["cards"] = json!({});
        state["questions"] = json!({ text(&row["id"]): row });
        let thread = text(&state["turns"][text(&row["turnId"])]["threadId"]).to_owned();
        here.extend(self::thread(&state, &thread, &Value::Null).question_due_at());
    }
    let mut ts: Vec<u64> = case["result"]
        .as_array()
        .unwrap()
        .iter()
        .map(number)
        .collect();
    ts.sort_unstable();
    here.sort_unstable();
    (format!("{ts:?}"), format!("{here:?}"))
}

// What a turn asks.

fn ask(case: &Value) -> (String, String) {
    let (args, before, after) = (&case["args"], &case["before"], &case["after"]);
    let id = text(&args["turn"]);
    let turn = &before["turns"][id];
    let new = |table: &'static str| {
        rows(&after[table]).filter(move |row| before[table][text(&row["id"])].is_null())
    };
    let mut ts: Vec<String> = Vec::new();
    ts.extend(new("questions").map(|row| format!("question {:?}", row["expiresAt"].as_u64())));
    ts.extend(new("cards").map(|row| format!("{} {}", text(&row["action"]["action"]), say(row))));
    let refused = rows(&after["rejected"]).filter(|row| {
        let kinds = ["ask_user", "confirmable_action", "propose_rule"];
        kinds.contains(&text(&row["action"]))
    });
    ts.extend(refused.map(|row| {
        let main = text(&row["reason"]).starts_with("Coordinator main Turn");
        format!(
            "no {}",
            if main {
                "main_thread"
            } else {
                text(&row["reason"])
            }
        )
    }));
    ts.sort();
    let ts = match case["error"].as_str() {
        Some(_) => "not valid".to_owned(),
        None => format!("{ts:?}"),
    };

    let mut asks = Vec::new();
    let kind = |action: &Value| Kind {
        action: text(action).to_owned(),
        contract: "1".into(),
        repeatable: true,
    };
    if !args["ask_user"].is_null() {
        let Some(answers) = answers(&args["ask_user"]) else {
            return (ts, "not valid".into());
        };
        asks.push(NewAsk::Question {
            id: QuestionId::new("question").unwrap(),
            text: text(&args["ask_user"]["question"]).to_owned(),
            answers,
        });
    }
    for (place, action) in args["confirmable_action"]
        .as_array()
        .into_iter()
        .flatten()
        .enumerate()
    {
        asks.push(NewAsk::Action {
            id: CardId::new(format!("card {place}")).unwrap(),
            digest: "digest".into(),
            action: Action {
                kind: kind(&action["action"]),
                target: Target::NoAccount,
                summary: text(&action["summary"]).to_owned(),
                draft: action["draft"].to_string(),
            },
        });
    }
    let proposal = &args["propose_rule"];
    if !proposal.is_null() {
        asks.push(NewAsk::Rule {
            id: CardId::new("rule").unwrap(),
            digest: "digest".into(),
            kind: kind(&proposal["action"]),
            target: Target::NoAccount,
            reason: text(&proposal["reason"]).to_owned(),
        });
    }
    // The rule of TS that the Host found covers any action, so that the test sees who asks for it.
    let mut rules: Vec<Rule> = Vec::new();
    if !args["rule"].is_null() {
        let actions = [
            &args["confirmable_action"][0]["action"],
            &proposal["action"],
        ];
        for action in actions.into_iter().filter(|action| !action.is_null()) {
            let row = json!({ "owner": owner(), "scope": "all", "action": action, "allowed": "1",
                "target": Target::NoAccount, "changed_at": 0 });
            rules.push(serde_json::from_value(row).unwrap());
        }
    }
    let row = thread(
        before,
        text(&turn["threadId"]),
        &json!({ "submitted": { id: true } }),
    );
    let mut asking = asking(id);
    asking.authority = serde_json::from_value(turn["authority"].clone()).unwrap();
    let standing = if args["active"] == true {
        Standing::Active
    } else {
        Standing::Archived
    };
    let command = Command::End {
        bot: &bot(standing),
        thread: &row,
        root: &root(&Value::Null, text(&turn["root"])),
        workers: &slots(&[])[0],
        device: &slots(&["t"])[1],
        run: RunId::new(id).unwrap(),
        turn: &asking,
        owner: &owner(),
        rules: &rules,
        reach: &NOTHING,
        report: Report::Ended {
            outcome: Outcome::Succeeded {
                note: None,
                asks,
                deeds: Vec::new(),
                working_state: None,
            },
            session: None,
            used: None,
            memory_changed: Vec::new(),
        },
    };
    let outcome = apply(decide(command, number(&args["now"])).unwrap());
    let thread = outcome.thread.unwrap();
    let mut here: Vec<String> = Vec::new();
    for ask in thread.asks() {
        here.push(match ask {
            Ask::Question { expires_at, .. } => format!("question {expires_at:?}"),
            Ask::Card { card, step, .. } => {
                let card = outcome.cards.iter().find(|row| row.id == *card).unwrap();
                let action = match &card.proposal {
                    Proposal::Action(action) => action.kind.action.as_str(),
                    Proposal::Rule { .. } => "propose_rule",
                };
                format!("{action} {}", say_step(step))
            }
        });
    }
    let refused = outcome.ends.iter().flat_map(|end| &end.refused);
    here.extend(refused.map(|refused| format!("no {}", text(&json!(refused.why)))));
    here.sort();
    (ts, format!("{here:?}"))
}

// What a turn does by itself.

/// The end of the turn `by`, which runs in `own`, with these deeds.
fn end_with(
    (bot, own, by): (&Bot, &Thread, &Turn),
    root: &Root,
    reach: &Reach<'_>,
    deeds: Vec<Deed>,
    now: u64,
) -> Vec<Row> {
    let command = Command::End {
        bot,
        thread: own,
        root,
        workers: &slots(&[])[0],
        device: &slots(&["t"])[1],
        run: own.running().unwrap().run.clone(),
        turn: by,
        owner: &owner(),
        rules: &[],
        reach,
        report: Report::Ended {
            outcome: Outcome::Succeeded {
                note: None,
                asks: Vec::new(),
                deeds,
                working_state: None,
            },
            session: None,
            used: None,
            memory_changed: Vec::new(),
        },
    };
    match decide(command, now).unwrap() {
        Decision::Commit { rows, .. } => rows,
        Decision::Unchanged(_) => panic!(),
    }
}

/// The same thread with this turn running in it.
fn runs(thread: &Thread, by: &Turn) -> Thread {
    let mut row = serde_json::to_value(thread).unwrap();
    row["running"] = json!({ "turn": by.id, "root": by.root, "run": by.id, "since": 0,
        "claimed_at": 0, "device": "device", "setup": { "provider": "p", "runtime": "r",
            "account": "default", "opening": "1", "can_resume": true },
        "session": { "plan": "fresh", "reset": null }, "cancelling": false,
            "lane": "foreground", "tries": 0 });
    serde_json::from_value(row).unwrap()
}

/// A turn that another turn puts into a thread. TS adds it by hand, so only its place counts.
fn handed(case: &Value, row: &Thread) -> (String, String) {
    let turn = &case["args"];
    let mut to = serde_json::to_value(row).unwrap();
    to["origin"] = json!({ "kind": "owner" });
    let to: Thread = serde_json::from_value(to).unwrap();
    let mut by = asking("by");
    by.root = turn_id(text(&turn["root"]));
    let root = root(&Value::Null, by.root.as_str());
    let (new, request) = (
        turn_id(text(&turn["id"])),
        text(&turn["request"]).to_owned(),
    );
    let (own, deed) = if turn["source"] == "continuation" {
        (runs(&to, &by), Deed::Continue { turn: new, request })
    } else {
        let main = json!({ "threads": { "main": { "title": "T", "origin": "main", "createdAt": 0,
            "lastTurnOrdinal": 1 } } });
        let thread_id = to.id().clone();
        let deed = if turn["source"] == "forward" {
            let message = json!({ "id": "by", "text": request, "quoted": [], "images": [], "received_at": 0 });
            by.source = serde_json::from_value(json!({ "from": "owner", "sender": "owner",
                "messages": [message] }))
            .unwrap();
            Deed::Forward {
                thread: thread_id,
                turn: new,
                message: "by".into(),
                note: None,
                work_class: None,
            }
        } else {
            Deed::Message {
                thread: thread_id,
                turn: new,
                text: request,
                work_class: None,
            }
        };
        (runs(&thread(&main, "main", &Value::Null), &by), deed)
    };
    let reach = Reach {
        threads: from_ref(&to),
        ..NOTHING
    };
    let bot = bot(Standing::Active);
    let rows = end_with((&bot, &own, &by), &root, &reach, vec![deed], 0);
    let turn = rows.into_iter().find_map(|row| match row {
        Row::Turn(turn) => Some(turn),
        _ => None,
    });
    let turn = turn.unwrap();
    let added = &case["after"]["turns"][turn.id.as_str()];
    (
        format!("{} {}", added["ordinal"], text(&added["root"])),
        format!("{} {}", turn.ordinal, turn.root),
    )
}

fn deeds(case: &Value) -> Result<(String, String), &'static str> {
    let (args, before, after) = (&case["args"], &case["before"], &case["after"]);
    let (turn, rule) = (&args["turn"], text(&case["rule"]));
    if !args["budget"]["maxCost"].is_null() {
        return Err("cost limits");
    }
    if after["notes"]
        .as_array()
        .unwrap()
        .contains(&json!("invalid_emoji"))
    {
        return Err("an emoji that is not one");
    }
    let new_turns: Vec<&Value> = rows(&after["turns"]).collect();
    let starts = ["applyOpenThread", "applyMessageThread"].contains(&rule);
    if starts && new_turns.is_empty() && after["notes"][0] == "ok" {
        return Err("a result that is applied twice");
    }
    let said: Vec<&Value> = each(&args["said"]).collect();
    let by_said = said.iter().find(|row| row["id"] == turn["id"]);
    let by = Turn {
        id: turn_id(text(&turn["id"])),
        thread: ThreadId::new(text(&turn["threadId"])).unwrap(),
        root: turn_id(text(&turn["root"])),
        ordinal: 1,
        authority: serde_json::from_value(turn["authority"].clone()).unwrap(),
        audience: Audience::DirectOwner,
        work_class: WorkClass::Required,
        source: match text(&turn["source"]) {
            _ if by_said.is_some() => Ok(who_said(by_said.unwrap())),
            "user" => serde_json::from_value(json!({ "from": "owner", "sender": "owner",
                "messages": [] })),
            "answer" => serde_json::from_value(json!({ "from": "answer", "question": "q" })),
            _ => serde_json::from_value(json!({ "from": "bot", "thread": "t", "turn": "t",
                "request": "" })),
        }
        .unwrap(),
    };
    let threads: Vec<Thread> = rows(&before["threads"])
        .map(|row| {
            let mut thread = thread(before, text(&row["id"]), &Value::Null);
            if row["botId"] != turn["botId"] {
                let mut other = serde_json::to_value(&thread).unwrap();
                other["bot"] = row["botId"].clone();
                thread = serde_json::from_value(other).unwrap();
            }
            thread
        })
        .collect();
    let own = threads.iter().find(|row| *row.id() == by.thread).unwrap();
    let given = |state: &Value, id: &str| {
        let to = state["reactions"].get(id)?.clone();
        serde_json::from_value(json!({ "turn": id, "to": to })).unwrap()
    };
    let reacted: Vec<Reacted> = said
        .iter()
        .map(|row| Reacted {
            turn: Turn {
                id: turn_id(text(&row["id"])),
                thread: ThreadId::new(text(&row["threadId"])).unwrap(),
                source: who_said(row),
                ..by.clone()
            },
            reactions: given(before, text(&row["id"])),
        })
        .collect();
    let budgets = |state: &Value| json!({ "budgets": { by.root.as_str(): state["budget"] } });
    let root = |state: &Value| self::root(&budgets(state), by.root.as_str());
    let policy = &args["budget"];
    let limits = match policy {
        Value::Null => Limits::DEFAULT,
        policy => Limits {
            ms: policy["maxDurationMs"].as_u64().and_then(NonZeroU64::new),
            tokens: policy["maxTokens"].as_u64(),
        },
    };
    let providers = args["providers"].as_array().unwrap().iter();
    let providers: Vec<String> = providers.map(|key| text(key).to_owned()).collect();
    // The case has the answer of the Host about the picked model only in the thread that got it.
    let opened = after["threads"].as_object().unwrap().iter();
    let mut opened = opened.filter(|(id, _)| before["threads"][id.as_str()].is_null());
    let replaces = opened.find_map(|(_, row)| replaced(&row["providerFallback"]));
    let reach = Reach {
        threads: &threads,
        reacted: &reacted,
        routines: &[],
        open_routines: None,
        active: number(&args["active"]) as usize,
        providers: &providers,
        replaces: replaces.as_ref(),
        limits: &limits,
    };
    let items = args["items"].as_array().unwrap();
    let deeds: Vec<Option<Deed>> = (0..)
        .zip(items)
        .map(|(n, item)| deed(rule, n, item, &said))
        .collect();
    let bot = json!({ "id": "bot", "main": "main", "standing": "active",
        "mode": args["autonomy"].as_str().unwrap_or("auto") });
    let bot = serde_json::from_value(bot).unwrap();
    let given = deeds.iter().flatten().cloned().collect();
    let now = args["now"].as_u64().unwrap_or(0);
    let done = end_with(
        (&bot, &runs(own, &by), &by),
        &root(before),
        &reach,
        given,
        now,
    );

    if rule == "applyBotForward" && after["notes"] == json!(["ok"]) && new_turns.is_empty() {
        let again = done.iter().any(|row| matches!(row, Row::Turn(_)));
        let here = if again { "a second turn" } else { "none" };
        return Ok(("no second turn".into(), here.into()));
    }

    let mut here = Vec::new();
    let refused = done.iter().find_map(|row| match row {
        Row::TurnEnd(end) => Some(&end.refused),
        _ => None,
    });
    for deed in &deeds {
        let why = refused
            .unwrap()
            .iter()
            .find_map(|refused| match &refused.wanted {
                Wanted::Deed(not_done) => (Some(not_done) == deed.as_ref()).then_some(refused.why),
                _ => None,
            });
        here.push(match (deed, why) {
            (None, _) => "not_valid".to_owned(),
            (Some(_), None) => "ok".to_owned(),
            (Some(_), Some(why)) => text(&json!(why)).to_owned(),
        });
    }
    let mut ts: Vec<String> = after["notes"]
        .as_array()
        .unwrap()
        .iter()
        .map(not_done)
        .collect();
    let known = |id: &str| {
        if before["threads"][id].is_null() {
            "new"
        } else {
            id
        }
        .to_owned()
    };
    let mut turns: Vec<String> = Vec::new();
    for row in &done {
        match row {
            Row::Turn(turn) => {
                let request = match &turn.source {
                    Source::Bot { request, .. } => request.clone(),
                    Source::Forward { quote, note } => passed_on(quote, note.as_deref()),
                    _ => panic!("{turn:?}"),
                };
                let (place, root) = (known(turn.thread.as_str()), &turn.root);
                let authority = text(&json!(turn.authority)).to_owned();
                turns.push(format!(
                    "{place} {} {root} {authority} {request}",
                    turn.ordinal
                ));
            }
            Row::Thread(row) => {
                turns.push(shown(known(row.id().as_str()), row));
            }
            Row::Root(row) => {
                // The cases of `recordThreadTurnReport` are about the news.
                let mut spent = json!(row);
                spent["reports"] = Value::Null;
                turns.push((spent == json!(root(after))).to_string());
            }
            _ => {}
        }
    }
    // The commit always writes the thread of the turn, and other threads only when they change.
    let written: BTreeSet<&str> = done
        .iter()
        .filter_map(|row| match row {
            Row::Thread(row) => Some(row.id().as_str()),
            _ => None,
        })
        .collect();
    let mut ts_rows: Vec<String> = new_turns
        .iter()
        .map(|turn| {
            let place = known(text(&turn["threadId"]));
            let (root, authority) = (text(&turn["root"]), text(&turn["authority"]));
            let request = match args["said"] {
                Value::Null => text(&turn["request"]).to_owned(),
                _ => framed(turn, &args["said"], items),
            };
            format!("{place} {} {root} {authority} {request}", turn["ordinal"])
        })
        .collect();
    for (id, row) in after["threads"].as_object().unwrap() {
        let place = known(id);
        if place == "new" || before["threads"][id] != *row || written.contains(id.as_str()) {
            ts_rows.push(shown(place, &thread(after, id, &Value::Null)));
        }
    }
    ts_rows.push("true".into());
    if rule == "applyBotReact" {
        let mut all = before["reactions"].clone();
        for row in &done {
            if let Row::Reactions(row) = row {
                all[row.turn.as_str()] = json!(row.to);
            }
        }
        let mut ts_all = after["reactions"].clone();
        // A crate of the workspace lets JSON keep the order in which its keys came.
        all.sort_all_objects();
        ts_all.sort_all_objects();
        turns.push(all.to_string());
        ts_rows.push(ts_all.to_string());
    }
    turns.sort();
    ts_rows.sort();
    here.extend(turns);
    ts.extend(ts_rows);
    Ok((format!("{ts:?}"), format!("{here:?}")))
}

// Reports to the main thread.

/// What the tables of a case say about one root.
struct News<'a> {
    waits: Vec<&'a Value>,
    /// The turn that told the main thread.
    told_in: Option<(&'a str, &'a Value)>,
}

fn news<'a>(state: &'a Value, root: &str) -> News<'a> {
    let of_root = |row: &&Value| row["root"] == root;
    let waits = each(&state["reports"]).filter(of_root);
    let turns = state["turns"].as_object().unwrap().iter();
    News {
        waits: waits.filter(|row| row["consumedBy"].is_null()).collect(),
        told_in: turns
            .map(|(id, turn)| (id.as_str(), turn))
            .find(|(_, turn)| turn["root"] == root),
    }
}

/// The root and the turn that told about it.
fn told_root(state: &Value, id: &str) -> (Root, Option<Turn>) {
    let news = news(state, id);
    let mut row = serde_json::to_value(root(&Value::Null, id)).unwrap();
    if let Some(first) = news.waits.first() {
        let authority = |row: &&Value| -> Authority {
            serde_json::from_value(row["authority"].clone()).unwrap()
        };
        row["reports"] = json!({ "bot": "bot",
            "turns": news.waits.iter().map(|row| &row["turnId"]).collect::<Vec<_>>(),
            "authority": news.waits.iter().map(authority).min(),
            "since": number(&first["createdAt"]),
            "due_at": number(&first["createdAt"]) + REPORT_MS });
    }
    let turn = news.told_in.map(|(id, turn)| {
        let of = each(&state["reports"]).filter(|row| row["consumedBy"] == id);
        let mut told = asking(id);
        told.root = turn_id(text(&turn["root"]));
        told.authority = serde_json::from_value(turn["authority"].clone()).unwrap();
        told.source = Source::Reports {
            of: of.map(|row| turn_id(text(&row["turnId"]))).collect(),
        };
        told
    });
    row["told_in"] = json!(turn.as_ref().map(|turn| &turn.id));
    (serde_json::from_value(row).unwrap(), turn)
}

fn say_news(root: &Root, told: Option<&Turn>) -> String {
    let list = |turns: &[TurnId]| {
        let turns = turns.iter().map(TurnId::as_str);
        turns.collect::<Vec<_>>().join(" ")
    };
    let told = told.map(|turn| match &turn.source {
        Source::Reports { of } => {
            let authority = json!(turn.authority);
            format!("told of {} ({})", list(of), text(&authority))
        }
        source => panic!("{source:?}"),
    });
    let waits = root
        .reports()
        .map(|it| format!("waits: {}", list(&it.turns)));
    let both: Vec<String> = told.into_iter().chain(waits).collect();
    format!("{}: {}", root.id(), both.join(", "))
}

fn main_thread() -> Thread {
    let state = json!({ "threads": { "main": { "title": "T", "origin": "main", "createdAt": 0,
        "lastTurnOrdinal": 1 } } });
    thread(&state, "main", &Value::Null)
}

fn note(case: &Value) -> Result<(String, String), &'static str> {
    let (args, ended) = (&case["args"], &case["args"]["turn"]);
    if args["status"] == "idle" && args["memory"].is_null() {
        return Err("a result that the owner saw before it ended");
    }
    let id = text(&ended["root"]);
    let (after, turn) = told_root(&case["after"], id);
    let ts = say_news(&after, turn.as_ref());

    let (root, turn) = told_root(&case["before"], id);
    let mut by = asking(text(&ended["id"]));
    by.root = root.id().clone();
    by.authority = serde_json::from_value(ended["authority"].clone()).unwrap();
    let mut own = serde_json::to_value(main_thread()).unwrap();
    own["origin"] = json!({ "kind": "owner" });
    let own = runs(&serde_json::from_value(own).unwrap(), &by);
    let outcome = if ended["conclusion"] == "succeeded" {
        Outcome::Succeeded {
            note: None,
            asks: Vec::new(),
            deeds: Vec::new(),
            working_state: None,
        }
    } else {
        Outcome::Failed(Failure::Declined)
    };
    let command = Command::End {
        bot: &bot(Standing::Active),
        thread: &own,
        root: &root,
        workers: &slots(&[])[0],
        device: &slots(&["t"])[1],
        run: own.running().unwrap().run.clone(),
        turn: &by,
        owner: &owner(),
        rules: &[],
        reach: &NOTHING,
        report: Report::Ended {
            outcome,
            session: None,
            used: None,
            memory_changed: each(&args["memory"]).map(|it| text(it).into()).collect(),
        },
    };
    let Decision::Commit { rows, .. } = decide(command, number(&args["now"])).unwrap() else {
        panic!()
    };
    let root = rows.iter().find_map(|row| match row {
        Row::Root(root) => Some(root),
        _ => None,
    });
    Ok((ts, say_news(root.unwrap(), turn.as_ref())))
}

/// Asks about every root with news.
fn tell(case: &Value) -> (String, String) {
    let roots: BTreeSet<&str> = each(&case["before"]["reports"])
        .map(|row| text(&row["root"]))
        .collect();
    let (mut ts, mut here) = (Vec::new(), Vec::new());
    for id in roots {
        let (after, turn) = told_root(&case["after"], id);
        ts.push(say_news(&after, turn.as_ref()));
        let (mut root, mut turn) = told_root(&case["before"], id);
        let main = main_thread();
        let command = Command::Report {
            bot: &bot(Standing::Active),
            main: &main,
            root: &root,
            waiting: None,
            new: turn_id("new"),
            limits: &Limits::DEFAULT,
        };
        match decide(command, number(&case["args"]["now"])) {
            Ok(decision) => {
                let Decision::Commit { rows, .. } = decision else {
                    panic!()
                };
                for row in rows {
                    match row {
                        Row::Turn(new) => turn = Some(new),
                        Row::Root(new) => root = new,
                        _ => {}
                    }
                }
            }
            Err(refusal) => assert_eq!(refusal, Refusal::NotDue),
        }
        here.push(say_news(&root, turn.as_ref()));
    }
    (ts.join("; "), here.join("; "))
}

/// The turn that TS adds to the main thread by hand.
fn told(case: &Value, main: &Thread) -> (String, String) {
    let turn = &case["args"];
    let mut root = serde_json::to_value(root(&Value::Null, text(&turn["root"]))).unwrap();
    root["reports"] = json!({ "bot": "bot", "turns": ["ended"], "authority": "owner", "since": 0,
        "due_at": REPORT_MS });
    let command = Command::Report {
        bot: &bot(Standing::Active),
        main,
        root: &serde_json::from_value(root).unwrap(),
        waiting: None,
        new: turn_id(text(&turn["id"])),
        limits: &Limits::DEFAULT,
    };
    let new = apply(decide(command, REPORT_MS).unwrap()).turn.unwrap();
    let added = &case["after"]["turns"][new.id.as_str()];
    (
        format!("{} {}", added["ordinal"], text(&added["root"])),
        format!("{} {}", new.ordinal, new.root),
    )
}

/// What the owner sees of a thread that a turn changed.
fn shown(place: String, thread: &Thread) -> String {
    let (title, provider) = (thread.title().as_str(), thread.provider());
    let by_bot = matches!(thread.origin(), Origin::Bot { .. });
    let reason = thread.provider_reason();
    let replaces = thread.replaces();
    format!("{place} {title} {provider:?} {reason:?} {replaces:?} {by_bot}")
}

/// The messages of a turn, or what it quotes.
fn who_said(row: &Value) -> Source {
    let source = match (text(&row["source"]), &row["forwardedFrom"]) {
        ("user", Value::Null) => {
            let messages = each(&row["messages"]).map(|message| {
                json!({ "id": message["id"], "text": message["text"], "quoted": [], "images": [],
                    "received_at": 0 })
            });
            json!({ "from": "owner", "sender": "owner", "messages": messages.collect::<Value>() })
        }
        (_, Value::Null) => json!({ "from": "event", "request": "" }),
        _ => json!({ "from": "forward", "note": null, "quote": { "turn": "t", "authority": "bot",
            "said": { "said": "reply", "bot": "bot", "text": "" } } }),
    };
    serde_json::from_value(source).unwrap()
}

fn passed_on(quote: &Quote, note: Option<&str>) -> String {
    let (what, text) = match &quote.said {
        Said::Message { message } => (message.id.as_str(), &message.text),
        Said::Reply { text, .. } => ("its reply", text),
    };
    format!("{} of {}: {text:?} {note:?}", what, quote.turn)
}

/// The same for a turn of TS, which has the texts in frames. Without one of them it says so.
fn framed(turn: &Value, said: &Value, items: &[Value]) -> String {
    let from = &turn["forwardedFrom"];
    let what = from["inputId"].as_str().unwrap_or("its reply");
    let messages = each(said).filter(|row| row["id"] == from["turnId"]);
    let messages = messages.flat_map(|row| each(&row["messages"]));
    let words = messages.filter(|message| message["id"] == from["inputId"]);
    let words: Vec<&str> = words.map(|message| text(&message["text"])).collect();
    let to = |item: &&Value| item["threadId"] == turn["threadId"];
    let note = items.iter().find(to).and_then(|item| item["note"].as_str());
    let body = |words: &str| text(&turn["request"]).contains(&format!("\n{words}\n---"));
    assert!(note.is_none_or(body) && words.iter().copied().all(body));
    format!(
        "{what} of {}: {:?} {note:?}",
        text(&from["turnId"]),
        words[0]
    )
}

/// The owner passes on a message, or the reply of a Bot.
fn owner_forward(case: &Value) -> Result<(String, String), &'static str> {
    let (args, after) = (&case["args"], &case["after"]);
    if case["error"] == "content_mismatch" {
        return Err("a reply that does not match its digest");
    }
    let (named, target) = (&args["quoted"][0], &args["target"]);
    let turn = |row: &Value, source: Source| Turn {
        id: turn_id(text(&row["id"])),
        thread: ThreadId::new(text(&row["threadId"])).unwrap(),
        source,
        ..asking("t")
    };
    let first = turn(named, who_said(named));
    let end = TurnEnd {
        turn: first.id.clone(),
        ending: Ending::Succeeded { note: None },
        at: 0,
        claimed: true,
        refused: Vec::new(),
        memory_changed: Vec::new(),
    };
    let main = json!({ "threads": { first.thread.as_str(): { "title": "T", "origin": "main",
        "createdAt": 0, "lastTurnOrdinal": 1 } } });
    let main = thread(&main, first.thread.as_str(), &Value::Null);
    let what = match args["ref"]["inputId"].as_str() {
        Some(id) => Forwarded::Message { turn: &first, id },
        None => Forwarded::Reply {
            thread: &main,
            turn: &first,
            end: &end,
            text: text(&target["body"]["text"]).to_owned(),
        },
    };
    let note = target["note"].as_str().map(str::to_owned);
    let to = thread(&case["before"], text(&target["threadId"]), &Value::Null);
    let command = Command::Forward {
        bot: &bot(Standing::Active),
        thread: &to,
        new: turn_id("new"),
        audience: Audience::DirectOwner,
        what,
        note,
    };
    let made = apply(decide(command, 0).unwrap()).turn.unwrap();
    let Source::Forward { quote, note } = &made.source else {
        panic!("{made:?}")
    };
    let authority = text(&json!(made.authority)).to_owned();
    let here = format!(
        "{} {} {authority} {}",
        made.ordinal,
        made.root == made.id,
        passed_on(quote, note.as_deref())
    );
    let ts = match rows(&after["turns"]).next() {
        None => return Ok(("no second turn".into(), "a second turn".into())),
        Some(turn) => {
            let request = match &target["body"]["text"] {
                Value::Null => framed(turn, &args["quoted"], from_ref(target)),
                body => {
                    assert!(text(&turn["request"]).contains(text(body)));
                    let from = text(&turn["forwardedFrom"]["turnId"]);
                    format!("its reply of {from}: {body} {:?}", target["note"].as_str())
                }
            };
            let own = turn["root"] == turn["id"];
            format!(
                "{} {own} {} {request}",
                turn["ordinal"],
                text(&turn["authority"])
            )
        }
    };
    Ok((ts, here))
}

fn deed(rule: &str, place: usize, item: &Value, said: &[&Value]) -> Option<Deed> {
    let (id, new) = (
        || ThreadId::new(text(&item["threadId"])).unwrap(),
        format!("new {place}"),
    );
    let string = |name: &str| text(&item[name]).to_owned();
    let title = || Title::new(text(&item["title"])).ok();
    let turn = turn_id(&new);
    Some(match rule {
        "applyOpenThread" => Deed::Open {
            thread: ThreadId::new(new).unwrap(),
            turn,
            title: title()?,
            provider: string("provider"),
            reason: string("reason"),
            request: string("request"),
            work_class: None,
        },
        "applyMessageThread" => Deed::Message {
            thread: id(),
            turn,
            text: string("text"),
            work_class: None,
        },
        "applyContinueThread" => Deed::Continue {
            turn,
            request: string("request"),
        },
        "applyRetitleThread" => Deed::Rename {
            thread: id(),
            title: title()?,
        },
        "applyBotForward" => Deed::Forward {
            thread: id(),
            turn,
            message: string("messageRef"),
            note: item["note"].as_str().map(str::to_owned),
            work_class: None,
        },
        "applyBotReact" => {
            let of = said.iter().find(|row| {
                each(&row["messages"]).any(|message| message["id"] == item["messageRef"])
            });
            Deed::React {
                turn: turn_id(of.map_or("nobody", |row| text(&row["id"]))),
                message: string("messageRef"),
                emoji: string("emoji"),
            }
        }
        _ => Deed::Retarget {
            thread: id(),
            provider: string("provider"),
            reason: string("reason"),
        },
    })
}

/// The words of TS for a deed that was not done, as the words here.
fn not_done(note: &Value) -> String {
    match text(note) {
        "observed" => "only_observes",
        "not_main_thread" => "only_main",
        "Coordinator main Turn cannot continue its thread" => "main_thread",
        "thread_bot_mismatch" => "no_thread",
        "provider_unavailable" => "no_provider",
        "bot_active_thread_limit" => "too_many_threads",
        "thread_budget_exhausted"
        | "thread_message_budget_exhausted"
        | "Continuation budget is 4"
        | "Root continuation budget is 16"
        | "forward_limit"
        | "reaction_limit" => "limit_reached",
        "not_forwardable" | "not_reactable" => "no_message",
        "thread_open" => "main_thread",
        "invalid_title" => "not_valid",
        same => same,
    }
    .to_owned()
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
                turn: &asking("busy"),
                owner: &owner(),
                rules: &[],
                reach: &NOTHING,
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
