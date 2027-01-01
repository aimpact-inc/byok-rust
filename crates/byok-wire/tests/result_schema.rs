//! Which results follow a schema. The verdicts are those of `result-schema.test.ts` of the TypeScript
//! version.

#![allow(clippy::unwrap_used)]

use byok_wire::v10::common::TerminalContract;
use byok_wire::v10::json::Json;
use byok_wire::v10::{Mismatch, ResultContract, ResultSchema, UnknownContract};

fn contract(name: &str, schema: &str) -> Result<ResultContract, UnknownContract> {
    let schema = ResultSchema::new(Json::parse(schema).unwrap()).unwrap();
    ResultContract::new(&TerminalContract::new(name).unwrap(), schema)
}

/// Of a product, so only the schema counts.
fn schema(text: &str) -> ResultContract {
    contract("report.v1", text).unwrap()
}

fn mismatches(schema: &ResultContract, result: &str) -> Vec<Mismatch> {
    let result = Json::parse(result).unwrap();
    let text = result.to_text();
    match schema.admit(result) {
        Ok(document) => {
            assert_eq!(document.json().to_text(), text);
            Vec::new()
        }
        Err(mismatches) => {
            assert!(!mismatches.is_empty());
            mismatches
        }
    }
}

#[test]
fn every_keyword_takes_what_follows_it_and_nothing_else() {
    for (rule, good, bad) in [
        (r#"{"type":"integer"}"#, "3", "3.5"),
        (r#"{"type":"integer"}"#, "3.0", "\"3\""),
        (r#"{"type":["string","null"]}"#, "null", "1"),
        (r#"{"type":"boolean"}"#, "true", "0"),
        (
            r#"{"properties":{"a":{"type":"string"}}}"#,
            r#"{"a":"x"}"#,
            r#"{"a":1}"#,
        ),
        (r#"{"required":["a"]}"#, r#"{"a":null}"#, "{}"),
        (
            r#"{"required":["constructor"]}"#,
            r#"{"constructor":1}"#,
            "{}",
        ),
        (
            r#"{"properties":{"a":{}},"additionalProperties":false}"#,
            r#"{"a":1}"#,
            r#"{"a":1,"b":2}"#,
        ),
        (r#"{"additionalProperties":false}"#, "{}", r#"{"b":2}"#),
        (r#"{"items":{"type":"number"}}"#, "[1,2]", r#"[1,"x"]"#),
        (
            r#"{"enum":["a",{"b":[1],"c":2}]}"#,
            r#"{"c":2,"b":[1]}"#,
            r#"{"b":[2]}"#,
        ),
        (
            r#"{"const":{"k":[1,"x"]}}"#,
            r#"{"k":[1.0,"x"]}"#,
            r#"{"k":["x",1]}"#,
        ),
        (
            r#"{"oneOf":[{"type":"string"},{"type":"number"}]}"#,
            "\"x\"",
            "true",
        ),
        (
            r#"{"oneOf":[{"type":"number"},{"type":"integer"}]}"#,
            "1.5",
            "1",
        ),
        (r#"{"minLength":2}"#, "\"ab\"", "\"\u{1f600}\""),
        (r#"{"maxLength":1}"#, "\"\u{1f600}\"", "\"ab\""),
        (r#"{"minItems":1}"#, "[1]", "[]"),
        (r#"{"maxItems":1}"#, "[1]", "[1,2]"),
        (r#"{"minimum":0}"#, "0", "-0.5"),
        (r#"{"maximum":10}"#, "10", "10.5"),
        // A keyword says nothing about a value of another type.
        (r#"{"minLength":2,"required":["a"],"minimum":3}"#, "[]", "2"),
    ] {
        let schema = schema(&format!(
            r#"{{"type":"object","properties":{{"value":{rule}}},"required":["value"]}}"#
        ));
        let wrapped = |value: &str| format!(r#"{{"value":{value}}}"#);
        assert_eq!(mismatches(&schema, &wrapped(good)), [], "{rule} {good}");
        let found = mismatches(&schema, &wrapped(bad));
        assert!(
            found[0].pointer.starts_with("/value"),
            "{rule} {bad}: {found:?}"
        );
    }
}

#[test]
fn a_mismatch_says_where_and_what() {
    let action = |kind: &str| {
        format!(
            r#"{{"properties":{{"kind":{{"const":"{kind}"}},"text":{{"type":"string"}}}},"required":["kind","text"]}}"#
        )
    };
    let schema = schema(&format!(
        r#"{{"type":"object","additionalProperties":false,"properties":{{"a/b~c":{{"oneOf":[{},{}]}}}}}}"#,
        action("say"),
        action("ask")
    ));
    let found = mismatches(&schema, r#"{"a/b~c":{"kind":"ask","text":1},"more":1}"#);
    let found: Vec<_> = found
        .iter()
        .map(|it| (&*it.pointer, &*it.problem))
        .collect();
    let expected = [
        ("/more", "the schema does not have it"),
        (
            "/a~1b~0c",
            "it follows none of the 2 schemas in `oneOf`, the closest:",
        ),
        ("/a~1b~0c/text", "it must be of type string"),
    ];
    assert_eq!(found, expected);
}

#[test]
fn a_result_and_the_list_of_its_mismatches_are_bounded() {
    let any = schema(r#"{"type":"object"}"#);
    let sized = |bytes: usize| format!(r#"{{"a":"{}"}}"#, "x".repeat(bytes - 8));
    assert_eq!(mismatches(&any, &sized(131_072)), []);
    assert_eq!(mismatches(&any, &sized(131_073)).len(), 1);
    let nested = |levels| format!(r#"{{"a":{}{}}}"#, "[".repeat(levels), "]".repeat(levels));
    assert_eq!(mismatches(&any, &nested(127)), []);
    assert_eq!(mismatches(&any, &nested(128)).len(), 1);

    let strings = schema(r#"{"type":"object","additionalProperties":false}"#);
    let names = (0..50).map(|at| format!(r#""{}{at}":1"#, "n".repeat(300)));
    let many = format!("{{{}}}", names.collect::<Vec<_>>().join(","));
    let found = mismatches(&strings, &many);
    assert_eq!(found.len(), 20);
    let is_cut = |text: &str| text.chars().count() == 128 && text.ends_with('…');
    assert!(found.iter().all(|it| is_cut(&it.pointer)));

    // A name that both sides know is in every pointer. Making one for each item would take minutes.
    let name = "é".repeat(7_000);
    let items = r#"{"oneOf":[{"type":"string"},{"type":"null"}]}"#;
    let list = schema(&format!(
        r#"{{"type":"object","required":["{name}!"],"properties":{{"{name}":{{"items":{items}}}}}}}"#
    ));
    for item in ["null", "1"] {
        let result = format!(r#"{{"{name}":[{}]}}"#, vec![item; 20_000].join(","));
        let found = mismatches(&list, &result);
        assert!(found.iter().any(|it| is_cut(&it.problem)), "{found:?}");
        // Each of these characters has more than one byte.
        let bytes: usize = found.iter().map(|it| it.to_string().len() + 1).sum();
        assert!(bytes <= 4_096, "{bytes}");
        assert_eq!(found.len() > 5, item == "1", "{found:?}");
    }
}

/// The verdicts are those of `botTurnOutcomeRuleIssues` of the TypeScript version.
#[test]
fn the_outcome_of_a_bot_turn_has_rules_beyond_its_schema() {
    const ANY: &str = r#"{"type":"object"}"#;
    let known = contract("bot-turn-outcome.v4", ANY).unwrap();
    for other in ["bot-turn-outcome.v3", "bot-turn-outcome.v5"] {
        assert!(contract(other, ANY).is_err(), "{other}");
    }
    let routine = |fields: &str| {
        let schedule = format!(r#"{{"minute":0,"hour":9,"tz":"Asia/Shanghai"{fields}}}"#);
        format!(r#"{{"create_routine":[{{"schedule":{schedule}}}]}}"#)
    };
    let react = |emoji: &str| format!(r#"{{"react":[{{"messageRef":"m","emoji":"{emoji}"}}]}}"#);
    let question =
        |rest: &str| format!(r#"{{"ask_user":{{"options":[{{"id":"a"}},{{"id":"b"}}],{rest}}}}}"#);
    for good in [
        r#"{"confirmable_action":[{"draft":{"text":" "}}]}"#.into(),
        r#"{"retitle_thread":[{"threadId":"a"},{"threadId":"b"}],"resolve_thread":[{"threadId":"a"}]}"#.into(),
        r#"{"react":[{"messageRef":"m","emoji":"👍"},{"messageRef":"n","emoji":"👍"}]}"#.into(),
        r#"{"update_routine":[{"routineId":"r","prompt":"x"}]}"#.into(),
        question(r#""recommended":"a","expires":{"default":"b"}"#),
        react("❤️"),
        react("👍🏽"),
        react("🇺🇸"),
        react("1️⃣"),
        react("👨‍👩‍👧‍👦"),
        react("🏽"),
        routine(""),
        routine(r#","daysOfWeek":["mon","fri"]"#),
        routine(r#","dayOfMonth":31"#),
        routine(r#","dayOfMonth":28,"month":2"#),
    ] {
        assert_eq!(mismatches(&known, &good), [], "{good}");
    }

    let schedule = "/create_routine/0/schedule";
    let emoji = "/react/0/emoji";
    for (bad, pointer) in [
        // U+FEFF is a space for JavaScript.
        ("{\"status_note\":\" \u{feff}\"}".into(), "/status_note"),
        (r#"{"confirmable_action":[{"draft":" ","summary":" "}]}"#.into(), "/confirmable_action/0/summary"),
        (r#"{"open_thread":[{"localId":"a"},{"localId":"b"},{"localId":"a"}]}"#.into(), "/open_thread/2/localId"),
        (r#"{"message_thread":[{"threadId":"a"},{"threadId":"a"}]}"#.into(), "/message_thread/1/threadId"),
        (r#"{"cancel_routine":[{"routineId":"a"},{"routineId":"a"}]}"#.into(), "/cancel_routine/1/routineId"),
        (r#"{"forward_to_thread":[{"messageRef":"m","threadId":"a"},{"messageRef":"m","threadId":"a","note":"x"}]}"#.into(), "/forward_to_thread/1"),
        (r#"{"react":[{"messageRef":"m","emoji":"👍"},{"messageRef":"m","emoji":"👍"}]}"#.into(), "/react/1"),
        (r#"{"update_routine":[{"routineId":"r"}]}"#.into(), "/update_routine/0"),
        (r#"{"ask_user":{"options":[{"id":"a"},{"id":"a"}]}}"#.into(), "/ask_user/options/1/id"),
        (question(r#""recommended":"c""#), "/ask_user/recommended"),
        (question(r#""expires":{"default":"c"}"#), "/ask_user/expires/default"),
        (react("a"), emoji),
        (react("1"), emoji),
        (react("❤"), emoji),
        (react("👍👎"), emoji),
        (react("👍 "), emoji),
        // It is one, but too long.
        (react("👩🏻‍❤️‍💋‍👨🏽"), emoji),
        (routine(r#","daysOfWeek":["mon"],"dayOfMonth":1"#), schedule),
        (routine(r#","daysOfWeek":["mon","mon"]"#), schedule),
        (routine(r#","month":2"#), schedule),
        (routine(r#","dayOfMonth":31,"month":4"#), schedule),
        (routine(r#","dayOfMonth":29,"month":2"#), schedule),
        (routine(r#","dayOfMonth":1.5"#), schedule),
        (routine(r#","cron":"0 9 * * *""#), schedule),
        (routine("").replace("Asia/Shanghai", "Mars/Phobos"), schedule),
        (routine("").replace("Asia/Shanghai", "Factory"), schedule),
    ] {
        let found = mismatches(&known, &bad);
        assert_eq!(found.len(), 1, "{bad}: {found:?}");
        assert_eq!(found[0].pointer, pointer, "{found:?}");
        assert_eq!(mismatches(&schema(ANY), &bad), [], "another contract has no such rule");
    }
}
