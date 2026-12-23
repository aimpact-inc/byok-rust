//! The schema of the result of a turn.
//!
//! A runtime can show it as the definition of a tool, which stands before the whole history. So it
//! is the same in every turn of a role: identifiers are plain text, and the rules say whether they
//! name something.

use super::Role;
use byok_wire::v9::json::Json;

/// What a model can do for each kind in one result.
const ITEMS: usize = 4;

pub(super) fn of(role: Role) -> Json {
    let kinds = match role {
        Role::Main => vec![
            ("ask_user", ask_user()),
            (
                "open_thread",
                list(&[
                    ("localId", text(24)),
                    ("title", text(80)),
                    ("request", text(1000)),
                    ("provider", text(160)),
                    ("reason", text(80)),
                ]),
            ),
            (
                "message_thread",
                list(&[("threadId", text(160)), ("text", text(1000))]),
            ),
            (
                "retitle_thread",
                list(&[("threadId", text(160)), ("title", text(80))]),
            ),
            (
                "retarget_thread",
                list(&[
                    ("threadId", text(160)),
                    ("provider", text(160)),
                    ("reason", text(80)),
                ]),
            ),
            ("status_note", text(120)),
        ],
        Role::Worker => vec![
            ("continue_thread", closed(&[("request", text(1000))], &[])),
            ("ask_user", ask_user()),
            ("status_note", text(120)),
        ],
    };
    let about = "Requests to the Host. Leave out what you do not request.";
    let schema = format!(
        r#"{{"type":"object","additionalProperties":false,"description":"{about}","properties":{{{}}}}}"#,
        members(&kinds)
    );
    Json::parse(&schema).expect("the schema is JSON")
}

fn members(members: &[(&str, String)]) -> String {
    let members = members
        .iter()
        .map(|(name, value)| format!(r#""{name}":{value}"#));
    members.collect::<Vec<_>>().join(",")
}

fn text(max: usize) -> String {
    format!(r#"{{"type":"string","minLength":1,"maxLength":{max}}}"#)
}

fn closed(required: &[(&str, String)], optional: &[(&str, String)]) -> String {
    let names: Vec<_> = required
        .iter()
        .map(|(name, _)| format!(r#""{name}""#))
        .collect();
    format!(
        r#"{{"type":"object","additionalProperties":false,"required":[{}],"properties":{{{}}}}}"#,
        names.join(","),
        members(&[required, optional].concat())
    )
}

fn list(required: &[(&str, String)]) -> String {
    let item = closed(required, &[]);
    format!(r#"{{"type":"array","minItems":1,"maxItems":{ITEMS},"items":{item}}}"#)
}

fn ask_user() -> String {
    let kind = |kind: &str| ("answerKind", format!(r#"{{"const":"{kind}"}}"#));
    let option = closed(
        &[("id", text(24)), ("label", text(80))],
        &[("consequence", text(200))],
    );
    let options = format!(r#"{{"type":"array","minItems":2,"maxItems":6,"items":{option}}}"#);
    // From five minutes to seven days.
    let minutes = r#"{"type":"integer","minimum":5,"maximum":10080}"#.into();
    let any = closed(&[("question", text(400)), kind("text")], &[]);
    let choice = closed(
        &[
            ("question", text(400)),
            kind("single_choice"),
            ("options", options),
            ("recommended", text(24)),
            ("undoable", r#"{"type":"boolean"}"#.into()),
        ],
        &[(
            "expires",
            closed(&[("minutes", minutes), ("default", text(24))], &[]),
        )],
    );
    format!(r#"{{"oneOf":[{any},{choice}]}}"#)
}
