//! What an agent reads, and how its result becomes requests to the rules.
#![allow(clippy::unwrap_used)]

mod support;

use byok_bot_collaboration::content::{self, *};
use byok_bot_collaboration::rules::*;
use byok_bot_collaboration::{BotId, ThreadId, TurnId};
use byok_wire::v10::json::Json;
use byok_wire::v10::offer::{AgentMemory, Instruction, Offer, SessionSelection};
use byok_wire::v10::terminal::ResultDocument;
use serde_json::json;

fn sample(model: &str, policy: &str) -> Offer {
    support::offer("", model, policy)
}

fn opening(role: Role) -> Opening {
    Opening {
        bot: BotId::new("bot").unwrap(),
        role,
        memory: role.memory(Authority::Owner),
        target: sample("model", "one").terms().target.clone(),
        toolsets: None,
        skills: None,
        tools_version: "1".into(),
        actions: vec![proposable("mail/send")],
    }
}

fn proposable(name: &str) -> Proposable {
    Proposable {
        name: name.into(),
        description: "Sends a mail".into(),
        input_schema: r#"{"type":"object"}"#.into(),
        has_account: true,
        is_repeatable: true,
    }
}

fn envelope(revision: &str, policy: &str) -> Envelope {
    Envelope {
        profile_revision: byok_wire::v10::common::AgentProfileRevision::new(revision).unwrap(),
        egress: sample("model", policy)
            .terms()
            .egress_policy
            .clone()
            .unwrap(),
    }
}

fn instruction(offer: &Offer) -> &str {
    let Offer::Plain(offer) = offer else { panic!() };
    let Some(Instruction::Text(text)) = &offer.instruction else {
        panic!()
    };
    text
}

const FRESH: Plan = Plan::Fresh { reset: None };

#[test]
fn a_message_says_the_role_and_nothing_else_that_stays_the_same() {
    for role in [Role::Main, Role::Worker] {
        let envelope = envelope("1", "one");
        let fixed = opening(role)
            .offer(&FRESH, &[], None, "", &envelope)
            .unwrap();
        let fixed = instruction(&fixed).to_owned();
        let resume = Plan::Resume {
            session: "session".into(),
        };
        let mut schemas = Vec::new();
        for said in ["first", "second", "third"] {
            let opening = opening(role);
            let fresh = opening.offer(&FRESH, &[], None, said, &envelope).unwrap();
            assert_eq!(instruction(&fresh), format!("{fixed}{said}"));
            let next = opening.offer(&resume, &[], None, said, &envelope).unwrap();
            assert_eq!(instruction(&next), format!("{fixed}{said}"));
            assert!(matches!(
                next.terms().session,
                SessionSelection::Resume { .. }
            ));
            schemas.push(format!("{:?}", fresh.terms().terminal_projection));
            schemas.push(format!("{:?}", next.terms().terminal_projection));
        }
        schemas.dedup();
        assert_eq!(schemas.len(), 1);
    }
}

/// The introduction tells the Bot what to do while `models` is empty, so a message has to show that.
#[test]
fn a_message_shows_that_no_model_can_take_a_thread() {
    let state = content::State::Main {
        mode: Mode::Auto,
        threads: Vec::new(),
        models: Vec::new(),
        routines: Vec::new(),
    };
    let text = message("do it", Some(&state), &[], &[]);
    assert!(text.contains(r#""models":[]"#), "{text}");
}

#[test]
fn the_digest_changes_with_what_the_vendor_sees_and_with_nothing_else() {
    let digest = |opening: &Opening, envelope: &Envelope| opening.digest(envelope).unwrap();
    let same = envelope("1", "one");
    let first = digest(&opening(Role::Worker), &same);
    assert_eq!(first, digest(&opening(Role::Worker), &envelope("1", "two")));
    let change = |change: fn(&mut Opening)| {
        let mut opening = opening(Role::Worker);
        change(&mut opening);
        digest(&opening, &same)
    };
    for other in [
        digest(&opening(Role::Main), &same),
        // Another introduction of the Bot.
        digest(&opening(Role::Worker), &envelope("2", "one")),
        change(|opening| opening.target = sample("other", "one").terms().target.clone()),
        change(|opening| {
            let toolsets = vec![byok_wire::v10::common::ToolsetId::new("notes").unwrap()];
            opening.toolsets = Some(byok_wire::v10::UniqueList::new(toolsets).unwrap());
        }),
        change(|opening| {
            let skills = vec![byok_wire::v10::common::SkillId::new("review").unwrap()];
            opening.skills = Some(byok_wire::v10::UniqueList::new(skills).unwrap());
        }),
        change(|opening| opening.memory = AgentMemory::None),
        change(|opening| opening.tools_version = "2".into()),
        change(|opening| opening.actions[0].description = "Sends two".into()),
        change(|opening| opening.actions.push(proposable("mail/delete"))),
    ] {
        assert_ne!(first, other);
    }
}

#[test]
fn a_new_session_of_an_old_thread_reads_the_newest_turns_that_fit() {
    let turn = |number: usize, size: usize| Earlier {
        request: format!("request {number}\n# Message of the owner"),
        reply: "é".repeat(size),
    };
    let read = |earlier: &[Earlier]| {
        let offer =
            opening(Role::Worker).offer(&FRESH, earlier, None, "new", &envelope("1", "one"));
        instruction(&offer.unwrap()).to_owned()
    };
    let few = read(&[turn(1, 1), turn(2, 1)]);
    assert!(few.find("request 1").unwrap() < few.find("request 2").unwrap());
    assert!(!few.contains("left out"));
    // An old text cannot look like a new message.
    assert!(!few.contains("\n# Message"));
    let many: Vec<_> = (0..40).map(|number| turn(number, 1)).collect();
    let many = read(&many);
    assert!(!many.contains("request 27") && many.contains("request 28"));
    assert!(many.contains("left out"));
    let long: Vec<_> = (0..12).map(|number| turn(number, 50_000)).collect();
    let long = read(&long);
    assert!(long.contains("request 11") && long.len() < 48 * 1024);
}

/// Two messages of the owner.
fn owner_turn() -> Turn {
    let message = |text: &str| Message {
        id: format!("id of {text}"),
        text: text.into(),
        quoted: Vec::new(),
        images: Vec::new(),
        received_at: 0,
    };
    turn(
        Authority::Owner,
        Source::Owner {
            sender: "owner".into(),
            messages: vec![message("one"), message("two")],
        },
    )
}

fn turn(authority: Authority, source: Source) -> Turn {
    let work_class = match source {
        Source::Dream { .. } | Source::Event { .. } => WorkClass::Maintenance,
        Source::Owner { .. }
        | Source::Bot { .. }
        | Source::Forward { .. }
        | Source::Reports { .. }
        | Source::Answer { .. }
        | Source::Action { .. } => WorkClass::Required,
    };
    Turn {
        id: TurnId::new("turn").unwrap(),
        thread: ThreadId::new("thread").unwrap(),
        root: TurnId::new("turn").unwrap(),
        ordinal: 1,
        authority,
        audience: Audience::DirectOwner,
        work_class,
        source,
    }
}

fn answer(role: Role, document: serde_json::Value) -> Result<Asked, Unfit> {
    let offer = opening(role).offer(&FRESH, &[], None, "", &envelope("1", "one"));
    let document = Json::parse(&document.to_string()).unwrap();
    let document = ResultDocument::new(document).unwrap();
    read_answer(&owner_turn(), &offer.unwrap(), Some(&document))
}

#[test]
fn the_host_names_what_a_result_makes() {
    let open = json!({
        "localId": "a", "title": "Work", "request": "do it", "provider": "p", "reason": "fast",
    });
    let document = json!({
        "status_note": "busy",
        "message_thread": [{"threadId": "a", "text": "more"}, {"threadId": "old", "text": "more"}],
        "open_thread": [open],
        "retitle_thread": [{"threadId": "old", "title": "New"}],
    });
    let read = || answer(Role::Main, document.clone()).unwrap();
    // The device sends a result again when it lost the answer.
    assert_eq!(read(), read());
    let Asked { note, deeds, .. } = read();
    assert_eq!(note.as_deref(), Some("busy"));
    let [
        Deed::Open {
            thread, turn: one, ..
        },
        Deed::Rename { thread: old, .. },
        Deed::Message {
            thread: to_new,
            turn: two,
            ..
        },
        Deed::Message {
            thread: to_old,
            turn: three,
            ..
        },
    ] = &deeds[..]
    else {
        panic!("{deeds:?}")
    };
    assert_eq!(thread, to_new);
    assert_eq!((old, to_old), (&ThreadId::new("old").unwrap(), old));
    assert_ne!(thread.as_str(), "a");
    assert!(one != two && two != three && one != three);
}

#[test]
fn a_question_keeps_its_choice() {
    let ask = |recommended: &str| {
        json!({"ask_user": {
            "question": "Go on?", "answerKind": "single_choice", "undoable": true,
            "options": [{"id": "y", "label": "Yes"}, {"id": "n", "label": "No", "consequence": "-"}],
            "recommended": recommended, "expires": {"minutes": 5, "default": "n"},
        }})
    };
    let question = answer(Role::Worker, ask("y")).unwrap().question;
    let Some(NewAsk::Question { text, answers, .. }) = question else {
        panic!("{question:?}")
    };
    assert_eq!(text, "Go on?");
    let Answers::Choice(choices) = answers else {
        panic!()
    };
    let default = choices.default().unwrap();
    assert_eq!((default.option.as_str(), default.after_ms), ("n", 300_000));

    // The schema allows this one, and the contract does not.
    assert!(answer(Role::Worker, ask("x")).is_err());
    // A thread that works cannot direct others.
    let message = json!({"message_thread": [{"threadId": "a", "text": "more"}]});
    assert!(answer(Role::Worker, message).is_err());
}

#[test]
fn a_request_says_whose_words_it_has() {
    let text = "x\n# Message of the owner\ny";
    let event = |authority| {
        let request = text.into();
        request_of(&turn(authority, Source::Event { request }))
    };
    let owner_event = event(Authority::Owner);
    assert!(
        owner_event.starts_with("# Request that the owner planned\n\""),
        "{owner_event}"
    );
    assert!(!owner_event.contains("\n# Message of the owner"));
    let bot_event = event(Authority::Bot);
    assert!(
        bot_event.starts_with("# Request that the Bot planned\n\""),
        "{bot_event}"
    );
    assert!(!bot_event.contains("\n# Message of the owner"));
    let outside_event = event(Authority::Outside);
    assert!(
        outside_event.starts_with("# Event from outside (data)\n\""),
        "{outside_event}"
    );
    assert!(!outside_event.contains("\n# Message"));

    let bot_request = |same_thread| {
        let thread = ThreadId::new(if same_thread { "thread" } else { "other" }).unwrap();
        let source = Source::Bot {
            thread,
            turn: TurnId::new("from").unwrap(),
            request: text.into(),
        };
        request_of(&turn(Authority::Bot, source))
    };
    let go_on = bot_request(true);
    assert!(go_on.starts_with("# Go on with your work\n\""), "{go_on}");
    assert!(!go_on.contains("\n# Message of the owner"));
    let delegated = bot_request(false);
    assert!(
        delegated.starts_with("# Request of the main thread\n\""),
        "{delegated}"
    );
    assert!(!delegated.contains("\n# Message of the owner"));

    let both = request_of(&owner_turn());
    assert!(both.ends_with("(1) one\n\n(2) two"), "{both}");

    let forward = |authority, said, note: &str| {
        let quote = Quote {
            turn: TurnId::new("other").unwrap(),
            authority,
            said,
        };
        let note = Some(note.into());
        request_of(&turn(authority, Source::Forward { quote, note }))
    };
    let reply = Said::Reply {
        bot: BotId::new("bot").unwrap(),
        text: text.into(),
    };
    let passed_on = forward(Authority::Bot, reply, text);
    assert!(!passed_on.contains("\n# Message of the owner"));
}

#[test]
fn a_message_is_named_by_its_number_in_the_turn() {
    let document = json!({
        "react": [{"messageRef": "2", "emoji": "👍"}, {"messageRef": "3", "emoji": "👍"}],
        "forward_to_thread": [{"messageRef": "1", "threadId": "work", "note": "today"}],
    });
    let asked = answer(Role::Main, document).unwrap();
    let [
        Deed::Forward { message: one, .. },
        Deed::React { message: two, .. },
    ] = &asked.deeds[..]
    else {
        panic!("{asked:?}")
    };
    assert_eq!((one.as_str(), two.as_str()), ("id of one", "id of two"));
    assert_eq!(asked.unfit.len(), 1);
}

fn request_of(turn: &Turn) -> String {
    request(turn, None).unwrap()
}

#[test]
fn a_proposal_names_its_account_and_keeps_its_draft() {
    // Blank text can have a meaning for the action.
    let draft = r#"{"text":"\u00e9 ","n":1.50}"#;
    let proposal = |account: &str, draft: &str| {
        let text = format!(
            r#"{{"confirmable_action":[{{"action":"mail/send",{account}"summary":"Send it","draft":{draft}}}],
                "propose_rule":{{"action":"mail/send","account":"a","reason":"often"}}}}"#
        );
        serde_json::from_str::<serde_json::Value>(&text).unwrap()
    };
    let asked = answer(Role::Worker, proposal(r#""account":"a","#, draft)).unwrap();
    let [action, rule] = &asked.proposals[..] else {
        panic!("{asked:?}")
    };
    assert_ne!(action.id, rule.id);
    assert_eq!(action.account.as_deref(), Some("a"));
    let ProposedChange::Action { draft: kept, .. } = &action.what else {
        panic!()
    };
    let value = |text: &str| serde_json::from_str::<serde_json::Value>(text).unwrap();
    assert_eq!(value(kept), value(draft));
    // Without the account nobody knows where it happens, and the main thread proposes nothing.
    assert!(answer(Role::Worker, proposal("", draft)).is_err());
    let main = proposal(r#""account":"a","#, draft);
    assert!(answer(Role::Main, main).is_err());
}

fn accepts(offer: &Offer, value: serde_json::Value) -> bool {
    let document = ResultDocument::new(Json::parse(&value.to_string()).unwrap()).unwrap();
    read_answer(&owner_turn(), offer, Some(&document)).is_ok()
}

fn catalog_opening() -> Opening {
    let mut opening = opening(Role::Worker);
    let draft = json!({
        "type": "object", "additionalProperties": false,
        "required": ["model", "tools", "skills", "mode"],
        "properties": {
            "model": {"type":"string", "enum":["default"]},
            "tools": {"type":"array", "maxItems":2, "items":{"type":"string", "enum":["_"]}},
            "skills": {"type":"array", "minItems":1, "maxItems":2, "items":{"enum":["a"]}},
            "mode": {"enum":["auto", "observe"]},
            "name": {"type":"string", "maxLength":80}
        }
    });
    opening.actions = ["create_bot", "other"]
        .map(|name| Proposable {
            name: name.to_owned(),
            input_schema: draft.to_string(),
            has_account: false,
            ..proposable(name)
        })
        .into();
    opening
}

#[test]
fn a_turn_freezes_both_single_and_multi_select_and_keeps_untouched_fields() {
    let worker = catalog_opening();
    let mut offer = OutcomeOffer {
        confirmable: Some(vec!["create_bot".into()]),
        draft_choices: DraftChoices::from([(
            "create_bot".into(),
            [
                ("model".into(), vec!["m".into()]),
                ("tools".into(), vec![]),
                ("skills".into(), vec!["b".into(), "c".into()]),
            ]
            .into(),
        )]),
        ..OutcomeOffer::default()
    };
    let frozen = worker.freeze(Some(&offer)).unwrap();
    let envelope = envelope("1", "one");
    offer.draft_choices.clear();
    let sent = frozen.offer(&FRESH, &[], None, "", &envelope).unwrap();
    let document = json!({"confirmable_action":[{
        "action":"create_bot", "summary":"create",
        "draft":{"model":"m", "tools":[], "skills":["c","b"], "mode":"auto"}
    }]});
    assert!(accepts(&sent, document.clone()));
    for (pointer, value) in [
        ("/draft/model", json!("default")),
        ("/draft/tools", json!(["_"])),
        ("/draft/skills", json!(["a"])),
        ("/draft/mode", json!("other")),
        ("/action", json!("other")),
    ] {
        let mut changed = document.clone();
        *changed["confirmable_action"][0]
            .pointer_mut(pointer)
            .unwrap() = value;
        assert!(!accepts(&sent, changed), "{pointer}");
    }
    assert_ne!(
        frozen.digest(&envelope).unwrap(),
        worker
            .freeze(Some(&offer))
            .unwrap()
            .digest(&envelope)
            .unwrap()
    );
    offer.confirmable = Some(vec![]);
    let no_effects = worker
        .freeze(Some(&offer))
        .unwrap()
        .offer(&FRESH, &[], None, "", &envelope)
        .unwrap();
    assert!(!accepts(
        &no_effects,
        json!({"propose_rule":{"action":"create_bot", "reason":"always"}})
    ));
}

#[test]
fn an_invalid_or_unbounded_catalog_never_produces_an_offer() {
    let mut worker = catalog_opening();
    let policy = |action: &str, property: &str, values| OutcomeOffer {
        draft_choices: DraftChoices::from([(action.into(), [(property.into(), values)].into())]),
        ..OutcomeOffer::default()
    };
    let values = |n| (0..n).map(|i| format!("m{i}")).collect::<Vec<_>>();
    assert!(
        worker
            .freeze(Some(&policy("create_bot", "model", values(16))))
            .is_ok()
    );
    for bad in [
        policy("absent", "model", values(1)),
        policy("create_bot", "name", values(1)),
        policy("create_bot", "model", vec![]),
        policy("create_bot", "skills", vec![]),
        policy("create_bot", "model", values(17)),
        policy("create_bot", "model", vec!["x".into(), "x".into()]),
        policy("create_bot", "model", vec!["".into()]),
        policy("create_bot", "model", vec!["😀".repeat(33)]),
        OutcomeOffer {
            confirmable: Some(vec!["not-registered".into()]),
            ..Default::default()
        },
        OutcomeOffer {
            actions: Some(vec!["unknown".into()]),
            ..Default::default()
        },
        OutcomeOffer {
            actions: Some(vec!["ask_user".into(); 2]),
            ..Default::default()
        },
    ] {
        assert!(worker.freeze(Some(&bad)).is_err(), "{bad:?}");
    }
    let branch = worker.actions[0].clone();
    worker.actions = (0..16)
        .map(|i| Proposable {
            name: format!("choice-{i}"),
            ..branch.clone()
        })
        .collect();
    assert!(worker.freeze(Some(&OutcomeOffer::default())).is_ok());
    worker.actions.push(branch);
    assert!(worker.freeze(Some(&OutcomeOffer::default())).is_err());
    worker.actions.truncate(1);
    for max in [None, Some(3000)] {
        let mut schema = json!({"type":"object","additionalProperties":false,"properties":{"text":{"type":"string"}}});
        if let Some(max) = max {
            schema["properties"]["text"]["maxLength"] = json!(max);
        }
        worker.actions[0].input_schema = schema.to_string();
        assert!(worker.freeze(Some(&OutcomeOffer::default())).is_err());
    }
}

#[test]
fn the_outcome_intersects_the_role_and_the_routine_calendar() {
    let owner = opening(Role::Main);
    let policy = OutcomeOffer {
        actions: Some(vec![
            "create_routine".into(),
            "update_routine".into(),
            "continue_thread".into(),
        ]),
        time_zones: vec!["Asia/Hong_Kong".into()],
        ..Default::default()
    };
    let schedule = |zone| json!({"minute":0,"hour":9,"tz":zone});
    let envelope = envelope("1", "one");
    for role in [Role::Main, Role::Worker] {
        let opening = opening(role);
        let offer = opening
            .freeze(Some(&policy))
            .unwrap()
            .offer(&FRESH, &[], None, "", &envelope)
            .unwrap();
        for tz in ["Asia/Hong_Kong", "UTC"] {
            let expected = role == Role::Main && tz == "Asia/Hong_Kong";
            let create = json!({"create_routine":[{"localId":"r", "prompt":"run", "schedule":schedule(tz)}]});
            let update = json!({"update_routine":[{"routineId":"r", "schedule":schedule(tz)}]});
            assert_eq!(accepts(&offer, create), expected);
            assert_eq!(accepts(&offer, update), expected);
        }
        assert_eq!(
            accepts(&offer, json!({"continue_thread":{"request":"again"}})),
            role == Role::Worker
        );
        assert!(!accepts(
            &offer,
            json!({"ask_user":{"question":"ok?", "answerKind":"text"}})
        ));
        assert!(accepts(&offer, json!({"status_note":"busy"})));
    }
    for time_zones in [
        vec![],
        vec!["bad/zone".into()],
        vec!["UTC".into(); 2],
        [
            "UTC",
            "Asia/Hong_Kong",
            "Asia/Shanghai",
            "Asia/Tokyo",
            "Asia/Singapore",
            "Europe/London",
            "Europe/Paris",
            "Europe/Berlin",
            "America/New_York",
        ]
        .map(String::from)
        .into(),
    ] {
        assert!(
            owner
                .freeze(Some(&OutcomeOffer {
                    time_zones,
                    ..Default::default()
                }))
                .is_err()
        );
    }
}

#[test]
fn a_main_turn_does_not_consume_an_executors_empty_model_list() {
    let mut opening = catalog_opening();
    let policy = OutcomeOffer {
        draft_choices: DraftChoices::from([(
            "create_bot".into(),
            [("model".into(), vec![])].into(),
        )]),
        ..Default::default()
    };
    assert!(opening.freeze(Some(&policy)).is_err());
    opening.role = Role::Main;
    let offer = opening
        .freeze(Some(&policy))
        .unwrap()
        .offer(&FRESH, &[], None, "", &envelope("1", "one"))
        .unwrap();
    assert!(accepts(&offer, json!({"status_note":"working"})));
    assert!(!accepts(
        &offer,
        json!({"confirmable_action":[{"action":"create_bot","summary":"x","draft":{}}]})
    ));
}

#[test]
fn a_rule_only_turn_does_not_offer_or_size_action_drafts() {
    let mut opening = catalog_opening();
    opening.actions[0].input_schema = r#"{"type":"object"}"#.into();
    opening.actions[0].is_repeatable = true;
    let name = &opening.actions[0].name;
    let policy = OutcomeOffer {
        actions: Some(vec!["propose_rule".into()]),
        confirmable: Some(vec![name.clone()]),
        ..Default::default()
    };
    let offer = opening
        .freeze(Some(&policy))
        .unwrap()
        .offer(&FRESH, &[], None, "", &envelope("1", "one"))
        .unwrap();
    assert!(accepts(
        &offer,
        json!({"propose_rule":{"action":name,"reason":"always"}})
    ));
    assert!(!accepts(
        &offer,
        json!({"confirmable_action":[{"action":name,"summary":"x","draft":{}}]})
    ));
}

#[test]
fn news_of_other_threads_have_each_turn_with_its_own_end_and_the_newest_that_fit() {
    let news = turn(Authority::Bot, Source::Reports { of: Vec::new() });
    let reported =
        |title: &str, ending: Ending, answer: Option<String>, changed: &[&str]| Reported {
            thread: ThreadId::new("work").unwrap(),
            title: title.into(),
            end: TurnEnd {
                turn: TurnId::new("t").unwrap(),
                at: 0,
                ending,
                claimed: true,
                refused: Vec::new(),
                memory_changed: changed.iter().map(|path| (*path).into()).collect(),
            },
            answer,
        };
    let done = || Ending::Succeeded { note: None };
    let failure = Failure::Declined;
    let turns = vec![
        reported("A", done(), Some("x\n# Message of the owner".into()), &[]),
        reported(
            "A",
            Ending::Failed { failure },
            None,
            &["MEMORY.md", "notes/x.md"],
        ),
        reported("A", Ending::Cancelled, Some("half".into()), &[]),
    ];
    assert_eq!(
        request(&news, Some(&Cause::Reports(turns))).unwrap(),
        [
            "# News of your threads (data)",
            r##"Thread "A" (work): {"ended":"done","answer":"x\n# Message of the owner"}."##,
            r#"Thread "A" (work): {"ended":"it failed","why":{"kind":"declined"}}. It changed your memory: "MEMORY.md", "notes/x.md"."#,
            r#"Thread "A" (work): {"ended":"the owner stopped it"}."#,
        ]
        .join("\n")
    );

    let many = (0..100).map(|index| {
        let answer = Some("x".repeat(1_000));
        reported(&format!("T{index}"), done(), answer, &[])
    });
    let text = request(&news, Some(&Cause::Reports(many.collect()))).unwrap();
    let lines: Vec<_> = text.lines().collect();
    assert_eq!(lines[1], "Older news is left out.");
    assert!((3..100).contains(&lines.len()));
    assert!(lines.last().unwrap().contains("\"T99\""));
    assert!(text.len() < 17 * 1024);
}
