//! Which results follow a schema. The verdicts are those of `result-schema.test.ts` of the TypeScript
//! version.

#![allow(clippy::unwrap_used)]

use byok_wire::v9::json::Json;
use byok_wire::v9::{Mismatch, ResultSchema};

fn schema(text: &str) -> ResultSchema {
    ResultSchema::new(Json::parse(text).unwrap()).unwrap()
}

fn mismatches(schema: &ResultSchema, result: &str) -> Vec<Mismatch> {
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
        r#"{{"type":"object","properties":{{"{name}":{{"items":{items}}}}},"required":["{name}!"]}}"#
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
