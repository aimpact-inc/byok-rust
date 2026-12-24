//! What a schema cannot say about the outcome of a Bot turn.
//!
//! One broken rule makes the Host refuse the whole outcome, after the turn is paid. A device that knows
//! the rules can tell the model while it can still correct the outcome.
//!
//! The Host makes the schema, and it can leave kinds out. A part that is not there breaks no rule, and
//! neither does one of another shape, which the schema has allowed.

use super::super::json::{Json, Object};
use super::admit::{At, Found};
use super::is_set_of;
use crate::scalar::is_js_space;
use emojis::UnicodeVersion;
use std::collections::HashSet;
use std::hash::Hash;

pub(super) const CONTRACT: &str = "bot-turn-outcome.v4";
pub(super) const EVERY_VERSION: &str = "bot-turn-outcome.";

/// The contract allows no longer reaction.
const MAX_EMOJI_BYTES: usize = 32;
/// A Host on Node 24 refuses an emoji that is newer.
const UNICODE: UnicodeVersion = UnicodeVersion::new(17, 0);
/// Of a common year.
const DAYS: [f64; 12] = [
    31.0, 28.0, 31.0, 30.0, 31.0, 30.0, 31.0, 31.0, 30.0, 31.0, 30.0, 31.0,
];
const WEEKDAYS: [&str; 7] = ["mon", "tue", "wed", "thu", "fri", "sat", "sun"];

pub(super) fn check(outcome: &Json, found: &mut Found) {
    let root = At::Root;
    no_blank_text(outcome, &root, true, found);
    let Json::Object(outcome) = outcome else {
        return;
    };
    if let Some(Json::Object(question)) = outcome.get("ask_user") {
        question_for_a_person(question, &At::Member(&root, "ask_user"), found);
    }
    // Two orders for one thing contradict each other, and the Host could keep only one. Two new threads
    // with one name could not be told apart by the rest of the outcome.
    for (kind, name) in [
        ("open_thread", "localId"),
        ("message_thread", "threadId"),
        ("resolve_thread", "threadId"),
        ("retitle_thread", "threadId"),
        ("retarget_thread", "threadId"),
        ("cancel_routine", "routineId"),
    ] {
        let kind_at = At::Member(&root, kind);
        let ids = items(outcome, kind).map(|(index, item)| (index, text(item, name)));
        repeats(ids, found, |found, index| {
            let item = At::Item(&kind_at, index);
            found.add(&At::Member(&item, name), || {
                "an earlier item has the same".into()
            });
        });
    }
    // The same message or reaction twice is noise for whoever gets it.
    for (kind, other) in [("forward_to_thread", "threadId"), ("react", "emoji")] {
        let kind_at = At::Member(&root, kind);
        let pairs = items(outcome, kind)
            .map(|(index, item)| (index, text(item, "messageRef").zip(text(item, other))));
        repeats(pairs, found, |found, index| {
            found.add(&At::Item(&kind_at, index), || {
                format!("an earlier item has the same `messageRef` and `{other}`")
            });
        });
    }
    let react = At::Member(&root, "react");
    for (index, item) in items(outcome, "react") {
        if text(item, "emoji").is_some_and(|emoji| !is_reaction(emoji)) {
            found.add(&At::Member(&At::Item(&react, index), "emoji"), || {
                format!("it must be one emoji of at most {MAX_EMOJI_BYTES} bytes")
            });
        }
    }
    let update = At::Member(&root, "update_routine");
    for (index, item) in items(outcome, "update_routine") {
        // A person would be asked to confirm a change that changes nothing.
        if item.get("schedule").is_none() && item.get("prompt").is_none() {
            found.add(&At::Item(&update, index), || {
                "it must have `schedule` or `prompt`".into()
            });
        }
    }
    for kind in ["create_routine", "update_routine"] {
        let kind_at = At::Member(&root, kind);
        for (index, item) in items(outcome, kind) {
            let Some(Json::Object(schedule)) = item.get("schedule") else {
                continue;
            };
            if let Err(problem) = check_schedule(schedule) {
                let item = At::Item(&kind_at, index);
                found.add(&At::Member(&item, "schedule"), || problem);
            }
        }
    }
}

/// `minLength` takes spaces for text, and a person would see an empty message, title or button.
fn no_blank_text(value: &Json, at: &At<'_>, is_outcome: bool, found: &mut Found) {
    match value {
        Json::String(text) if text.chars().all(is_js_space) => {
            found.add(at, || "it is blank".into());
        }
        Json::Array(items) => {
            for (index, item) in items.iter().enumerate() {
                no_blank_text(item, &At::Item(at, index), false, found);
            }
        }
        Json::Object(object) => {
            for (name, value) in object.iter() {
                if is_outcome && name == "confirmable_action" {
                    drafts(value, &At::Member(at, name), found);
                } else {
                    no_blank_text(value, &At::Member(at, name), false, found);
                }
            }
        }
        Json::Null | Json::Bool(_) | Json::Number(_) | Json::String(_) => {}
    }
}

/// The fields of a draft belong to the product, where blank text can have a meaning.
fn drafts(actions: &Json, at: &At<'_>, found: &mut Found) {
    let Json::Array(actions) = actions else {
        return no_blank_text(actions, at, false, found);
    };
    for (index, action) in actions.iter().enumerate() {
        let at = At::Item(at, index);
        let Json::Object(action) = action else {
            no_blank_text(action, &at, false, found);
            continue;
        };
        for (name, value) in action.iter().filter(|(name, _)| *name != "draft") {
            no_blank_text(value, &At::Member(&at, name), false, found);
        }
    }
}

/// An answer names an option by its id. So an id must mean one option, and what is recommended or
/// taken when nobody answers must be one.
fn question_for_a_person(question: &Object, at: &At<'_>, found: &mut Found) {
    let Some(Json::Array(_)) = question.get("options") else {
        return;
    };
    let options = At::Member(at, "options");
    let ids = || items(question, "options").map(|(index, option)| (index, text(option, "id")));
    repeats(ids(), found, |found, index| {
        let option = At::Item(&options, index);
        found.add(&At::Member(&option, "id"), || {
            "an earlier option has the same".into()
        });
    });
    let is_option = |id: &str| ids().any(|(_, option)| option == Some(id));
    let problem = || "it must be the id of an option".into();
    if text(question, "recommended").is_some_and(|id| !is_option(id)) {
        found.add(&At::Member(at, "recommended"), problem);
    }
    if let Some(Json::Object(expires)) = question.get("expires")
        && text(expires, "default").is_some_and(|id| !is_option(id))
    {
        found.add(&At::Member(&At::Member(at, "expires"), "default"), problem);
    }
}

/// Clients show a reaction as one picture.
fn is_reaction(text: &str) -> bool {
    // The table also finds an emoji by a shorter spelling, which not every client shows as a picture.
    let is_emoji = emojis::get(text)
        .is_some_and(|emoji| emoji.as_str() == text && emoji.unicode_version() <= UNICODE);
    text.len() <= MAX_EMOJI_BYTES && (is_emoji || is_part(text))
}

/// Skin tones and hair stand alone too, and the table does not have them.
fn is_part(text: &str) -> bool {
    let mut characters = text.chars();
    let part = characters.next();
    matches!(
        part,
        Some('\u{1f3fb}'..='\u{1f3ff}' | '\u{1f9b0}'..='\u{1f9b3}')
    ) && characters.next().is_none()
}

/// A routine that never runs looks like one that is broken, and nobody is told. The Host looks 368 days
/// ahead for the next run.
fn check_schedule(schedule: &Object) -> Result<(), String> {
    const FIELDS: [&str; 6] = ["minute", "hour", "daysOfWeek", "dayOfMonth", "month", "tz"];
    if schedule.iter().any(|(name, _)| !FIELDS.contains(&name)) {
        return Err(format!("it can only have {}", FIELDS.join(", ")));
    }
    let number = |name: &str, first: f64, last: f64| match schedule.get(name) {
        Some(Json::Number(number))
            if number.get().fract() == 0.0 && (first..=last).contains(&number.get()) =>
        {
            Ok(number.get())
        }
        _ => Err(format!(
            "`{name}` must be an integer from {first} to {last}"
        )),
    };
    number("minute", 0.0, 59.0)?;
    number("hour", 0.0, 23.0)?;
    if !text(schedule, "tz").is_some_and(is_time_zone) {
        return Err("`tz` must be the name of an IANA time zone".into());
    }
    let has = |name| schedule.get(name).is_some();
    if has("daysOfWeek") && has("dayOfMonth") {
        return Err("`daysOfWeek` and `dayOfMonth` exclude each other".into());
    }
    if has("month") && !has("dayOfMonth") {
        return Err("`month` needs `dayOfMonth`".into());
    }
    if let Some(days) = schedule.get("daysOfWeek")
        && !is_set_of(days, is_weekday, 1)
    {
        let days = WEEKDAYS.join(", ");
        return Err(format!("`daysOfWeek` must have some of {days}, each once"));
    }
    if !has("dayOfMonth") {
        return Ok(());
    }
    let day = number("dayOfMonth", 1.0, 31.0)?;
    if !has("month") {
        return Ok(());
    }
    let month = number("month", 1.0, 12.0)?;
    if day > DAYS[month as usize - 1] {
        return Err(if (month, day) == (2.0, 29.0) {
            "29 February can be 8 years away, and a routine must run within 368 days".into()
        } else {
            format!("month {month} has no day {day}")
        });
    }
    Ok(())
}

fn is_weekday(day: &Json) -> bool {
    matches!(day, Json::String(day) if WEEKDAYS.contains(&day.as_str()))
}

fn is_time_zone(name: &str) -> bool {
    // `Factory` stands for a machine whose zone nobody has set.
    jiff_tzdb::get(name).is_some() && !name.eq_ignore_ascii_case("Factory")
}

fn items<'a>(outcome: &'a Object, kind: &str) -> impl Iterator<Item = (usize, &'a Object)> {
    let list = match outcome.get(kind) {
        Some(Json::Array(list)) => &list[..],
        _ => &[],
    };
    let objects = list.iter().enumerate();
    objects.filter_map(|(index, item)| {
        if let Json::Object(item) = item {
            Some((index, item))
        } else {
            None
        }
    })
}

fn text<'a>(object: &'a Object, name: &str) -> Option<&'a str> {
    match object.get(name) {
        Some(Json::String(text)) => Some(text),
        _ => None,
    }
}

/// Tells the index of each value that an earlier one has too.
fn repeats<T: Eq + Hash>(
    values: impl Iterator<Item = (usize, Option<T>)>,
    found: &mut Found,
    tell: impl Fn(&mut Found, usize),
) {
    let mut seen = HashSet::new();
    for (index, value) in values {
        if value.is_some_and(|value| !seen.insert(value)) {
            tell(found, index);
        }
    }
}
