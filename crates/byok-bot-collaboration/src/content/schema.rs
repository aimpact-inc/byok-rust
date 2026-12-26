//! The schema of the result of a turn.
//!
//! A runtime can show it as the definition of a tool, which stands before the whole history. So it
//! is frozen before computing the session digest. A changed catalog starts another session.

use super::quoted;
use super::{OfferError, OutcomeOffer, Proposable, Role};
use crate::rules::Prompt;
use byok_wire::v9::ResultSchema;
use byok_wire::v9::json::Json;

/// What a model can do for each kind in one result.
const ITEMS: usize = 4;

pub(super) const CONFIRM: &str = "confirmable_action";
pub(super) const RULE: &str = "propose_rule";

fn is_action(name: &str) -> bool {
    !matches!(name, "working_state" | "status_note")
}

fn fields(role: Role, zones: Option<&[String]>) -> Vec<(&'static str, String)> {
    match role {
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
                "forward_to_thread",
                items(&closed(
                    &[("messageRef", text(4)), ("threadId", text(160))],
                    &[("note", text(300))],
                )),
            ),
            ("react", react()),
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
            (
                "create_routine",
                up_to(
                    1,
                    &closed(
                        &[
                            ("localId", text(24)),
                            ("schedule", schedule(zones)),
                            ("prompt", text(Prompt::MAX_CHARS)),
                        ],
                        &[],
                    ),
                ),
            ),
            (
                "update_routine",
                up_to(
                    1,
                    &closed(
                        &[("routineId", text(160))],
                        &[
                            ("schedule", schedule(zones)),
                            ("prompt", text(Prompt::MAX_CHARS)),
                        ],
                    ),
                ),
            ),
            (
                "cancel_routine",
                up_to(2, &closed(&[("routineId", text(160))], &[])),
            ),
            ("status_note", text(120)),
            ("working_state", working_state()),
        ],
        Role::Worker => vec![
            ("continue_thread", closed(&[("request", text(1000))], &[])),
            ("ask_user", ask_user()),
            ("react", react()),
            ("status_note", text(120)),
            ("working_state", working_state()),
        ],
    }
}

pub(super) fn of(
    role: Role,
    actions: &[Proposable],
    policy: Option<&OutcomeOffer>,
) -> Result<ResultSchema, OfferError> {
    let mut kinds = fields(role, policy.map(|offer| offer.time_zones.as_slice()));
    if role == Role::Worker && !actions.is_empty() {
        kinds.extend(proposals(actions));
    }
    if let Some(offer) = policy
        && let Some(names) = &offer.actions
    {
        let other = fields(
            match role {
                Role::Main => Role::Worker,
                Role::Worker => Role::Main,
            },
            None,
        );
        for name in names {
            if !is_action(name)
                || !(matches!(name.as_str(), CONFIRM | RULE)
                    || kinds.iter().chain(&other).any(|(kind, _)| kind == name))
            {
                return Err(OfferError::InvalidOutcome(format!(
                    "unknown turn action {name}"
                )));
            }
        }
        kinds.retain(|(name, _)| !is_action(name) || offer.allows(name));
    }
    let about = "Requests to the Host. Leave out what you do not request.";
    let schema = format!(
        r#"{{"type":"object","additionalProperties":false,"description":"{about}","properties":{{{}}}}}"#,
        members(&kinds)
    );
    Ok(ResultSchema::new(Json::parse(&schema)?)?)
}

/// Every action has a branch of its own, because each has its own draft.
fn proposals(actions: &[Proposable]) -> Vec<(&'static str, String)> {
    let account = || ("account", text(160));
    let branches = actions.iter().map(|action| {
        let mut fields = vec![("action", constant(&action.name))];
        fields.extend(action.has_account.then(account));
        fields.push(("summary", text(500)));
        fields.push(("draft", action.input_schema.clone()));
        let description = quoted(&action.description);
        closed(&fields, &[]).replacen('{', &format!(r#"{{"description":{description},"#), 1)
    });
    let branches = branches.collect::<Vec<_>>().join(",");
    let list = format!(
        r#"{{"type":"array","minItems":1,"maxItems":{ITEMS},"items":{{"oneOf":[{branches}]}}}}"#
    );
    let mut kinds = vec![(CONFIRM, list)];
    let repeatable = actions.iter().filter(|action| action.is_repeatable);
    let rules = repeatable.map(|action| {
        let mut fields = vec![("action", constant(&action.name))];
        fields.extend(action.has_account.then(account));
        fields.push(("reason", text(500)));
        closed(&fields, &[])
    });
    let rules: Vec<_> = rules.collect();
    if !rules.is_empty() {
        kinds.push((RULE, format!(r#"{{"oneOf":[{}]}}"#, rules.join(","))));
    }
    kinds
}

fn constant(value: &str) -> String {
    format!(r#"{{"const":{}}}"#, quoted(value))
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
    items(&closed(required, &[]))
}

fn react() -> String {
    list(&[("messageRef", text(4)), ("emoji", text(32))])
}

fn items(item: &str) -> String {
    up_to(ITEMS, item)
}

fn up_to(most: usize, item: &str) -> String {
    format!(r#"{{"type":"array","minItems":1,"maxItems":{most},"items":{item}}}"#)
}

/// The fields of a [`Schedule`](byok_host::schedule::Schedule), which knows what fits together.
fn schedule(zones: Option<&[String]>) -> String {
    let number = |from, to| format!(r#"{{"type":"integer","minimum":{from},"maximum":{to}}}"#);
    let days = r#"{"enum":["mon","tue","wed","thu","fri","sat","sun"]}"#;
    closed(
        &[
            ("minute", number(0, 59)),
            ("hour", number(0, 23)),
            (
                "tz",
                zones.map_or_else(
                    || text(64),
                    |zones| serde_json::json!({"enum":zones}).to_string(),
                ),
            ),
        ],
        &[
            ("daysOfWeek", up_to(7, days)),
            ("dayOfMonth", number(1, 31)),
            ("month", number(1, 12)),
        ],
    )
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

fn working_state() -> String {
    let entries = r#"{"type":"array","maxItems":32,"items":{"type":"string","minLength":1,"maxLength":1024}}"#.to_owned();
    closed(
        &[("goal", text(512))],
        &[
            ("completed", entries.clone()),
            ("pending", entries.clone()),
            ("constraints", entries.clone()),
            ("artifacts", entries),
        ],
    )
}
