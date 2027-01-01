//! Product policy applied once, before the session digest and the task offer are made.

use super::{OfferError, Proposable, Role};
use byok_host::schedule::{Fields, Schedule};
use byok_wire::v10::ResultSchema;
use byok_wire::v10::json::{Json, Number, Object};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};

/// Maximum number of distinct values replacing one draft enum.
pub const DRAFT_CHOICE_VALUES_MAX: usize = 16;
const CONFIRMABLE_MAX: usize = 16;
const MAX_DRAFT_BYTES: usize = 16 * 1024;

/// A single Bot's catalog, by registered action and then top-level draft property.
/// Only an array that permits zero items can receive an empty list.
pub type DraftChoices = BTreeMap<String, BTreeMap<String, Vec<String>>>;

/// Restrictions on one turn. The Host still owns the action schemas and deadlines.
/// A list can remove a capability but cannot grant one missing from the role or place.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OutcomeOffer {
    /// Names from the result contract, e.g. `ask_user`. None keeps all actions of the role.
    /// Neither `status_note` nor `working_state` is an action.
    pub actions: Option<Vec<String>>,
    /// Allowed IANA names for both creating and updating routines.
    pub time_zones: Vec<String>,
    /// Subset of [`super::Opening::actions`]. None keeps all, an empty list removes them all.
    pub confirmable: Option<Vec<String>>,
    pub draft_choices: DraftChoices,
}

impl Default for OutcomeOffer {
    fn default() -> Self {
        Self {
            actions: None,
            time_zones: vec!["UTC".into(), "America/New_York".into()],
            confirmable: None,
            draft_choices: DraftChoices::new(),
        }
    }
}

fn invalid(message: impl Into<String>) -> OfferError {
    OfferError::InvalidOutcome(message.into())
}

fn distinct(values: &[String]) -> bool {
    let mut seen = BTreeSet::new();
    values.iter().all(|v| !v.is_empty() && seen.insert(v))
}

impl OutcomeOffer {
    pub(super) fn allows(&self, name: &str) -> bool {
        self.actions
            .as_ref()
            .is_none_or(|actions| actions.iter().any(|a| a == name))
    }

    pub(super) fn narrow(
        &self,
        role: Role,
        available: &[Proposable],
    ) -> Result<Vec<Proposable>, OfferError> {
        if let Some(names) = &self.actions
            && !distinct(names)
        {
            return Err(invalid("action names must be nonempty and distinct"));
        }
        if !(1..=8).contains(&self.time_zones.len()) || !distinct(&self.time_zones) {
            return Err(invalid("expected 1 to 8 distinct time zones"));
        }
        for tz in &self.time_zones {
            Schedule::try_from(Fields {
                minute: 0,
                hour: 0,
                days_of_week: None,
                day_of_month: None,
                month: None,
                tz: tz.clone(),
            })
            .map_err(|error| invalid(error.to_string()))?;
        }
        if let Some(names) = &self.confirmable {
            if names.len() > CONFIRMABLE_MAX || !distinct(names) {
                return Err(invalid("expected at most 16 distinct confirmable actions"));
            }
            for name in names {
                if !available.iter().any(|a| &a.name == name) {
                    return Err(invalid(format!(
                        "no registered branch for {name} in this opening"
                    )));
                }
            }
        }
        // Only an executor offering confirmation submits a draft. A shared
        // catalog can be empty while a coordinator or a rule-only turn runs.
        let offers_drafts = role == Role::Worker && self.allows(super::schema::CONFIRM);
        if !offers_drafts && (role != Role::Worker || !self.allows(super::schema::RULE)) {
            return Ok(Vec::new());
        }
        let mut actions = Vec::new();
        for source in available {
            if self
                .confirmable
                .as_ref()
                .is_some_and(|names| !names.contains(&source.name))
            {
                continue;
            }
            if source.name.is_empty()
                || source.name == super::schema::RULE
                || actions.len() == CONFIRMABLE_MAX
                || actions.iter().any(|a: &Proposable| a.name == source.name)
            {
                return Err(invalid(format!(
                    "invalid confirmable branch {}",
                    source.name
                )));
            }
            let mut action = source.clone();
            if offers_drafts {
                action.input_schema = draft(source, self.draft_choices.get(&source.name))?;
            }
            actions.push(action);
        }
        if offers_drafts
            && let Some(name) = self
                .draft_choices
                .keys()
                .find(|name| !actions.iter().any(|a| &a.name == *name))
        {
            return Err(invalid(format!("no offered draft for {name}")));
        }
        Ok(actions)
    }
}

fn draft(
    action: &Proposable,
    choices: Option<&BTreeMap<String, Vec<String>>>,
) -> Result<String, OfferError> {
    let mut schema: Value = serde_json::from_str(&action.input_schema)?;
    for (name, values) in choices.into_iter().flatten() {
        let bad = || invalid(format!("invalid draft choices for {}.{name}", action.name));
        if values.len() > DRAFT_CHOICE_VALUES_MAX
            || !distinct(values)
            || values.iter().any(|value| value.encode_utf16().count() > 64)
        {
            return Err(bad());
        }
        let base = schema
            .get_mut("properties")
            .and_then(|p| p.get_mut(name))
            .ok_or_else(bad)?;
        let string_enum = |v: &Value| {
            v.get("type").is_none_or(|kind| kind == "string")
                && v.get("enum")
                    .and_then(Value::as_array)
                    .is_some_and(|e| !e.is_empty() && e.iter().all(Value::is_string))
        };
        if string_enum(base) && !values.is_empty() {
            base["enum"] = json!(values);
        } else if base["type"] == "array" && string_enum(&base["items"]) {
            if values.is_empty() {
                if base
                    .get("minItems")
                    .is_some_and(|min| min.as_f64() != Some(0.0))
                {
                    return Err(bad());
                }
                let items = base["items"].as_object_mut().ok_or_else(bad)?;
                items.remove("enum");
                items.insert("type".into(), json!("string"));
                base["maxItems"] = json!(0);
            } else {
                base["items"]["enum"] = json!(values);
            }
        } else {
            return Err(bad());
        }
    }
    let text = schema.to_string();
    let checked = ResultSchema::new(Json::parse(&text)?)?;
    if bound(checked.json()).is_none_or(|bytes| bytes > MAX_DRAFT_BYTES) {
        return Err(invalid(format!(
            "the draft for {} must fit in 16 KiB",
            action.name
        )));
    }
    Ok(text)
}

/// An intersection is no larger than its tightest bound. Every branch of a union
/// needs a bound. Size is that of a possible answer, not of the schema itself.
fn bound(schema: &Json) -> Option<usize> {
    let Json::Object(fields) = schema else {
        return None;
    };
    let size = |value: &Json| value.to_text().len();
    let constant = fields.get("const").map(size);
    let enumeration = match fields.get("enum") {
        Some(Json::Array(values)) => values.iter().map(size).max(),
        _ => None,
    };
    let branches = match fields.get("oneOf") {
        Some(Json::Array(variants)) => largest(variants.iter().map(bound)),
        _ => None,
    };
    let typed = match fields.get("type") {
        Some(Json::Array(types)) => largest(types.iter().map(|t| type_bound(fields, t))),
        Some(kind) => type_bound(fields, kind),
        None => None,
    };
    [constant, enumeration, branches, typed]
        .into_iter()
        .flatten()
        .min()
}

fn largest(mut bounds: impl Iterator<Item = Option<usize>>) -> Option<usize> {
    bounds.try_fold(0, |max, bytes| Some(max.max(bytes?)))
}

fn type_bound(schema: &Object, kind: &Json) -> Option<usize> {
    let Json::String(kind) = kind else {
        return None;
    };
    let number = |name: &str| match schema.get(name) {
        Some(Json::Number(n)) => Some(n.get()),
        _ => None,
    };
    match kind.as_str() {
        "null" => Some(4),
        "boolean" => Some(5),
        "number" => Some(25),
        "integer" => {
            let (Some(lo), Some(hi)) = (number("minimum"), number("maximum")) else {
                return Some(24);
            };
            if lo.abs().max(hi.abs()) >= 1e21 {
                return Some(24);
            }
            let width = |v| Number::new(v).map(|n| Json::Number(n).to_text().len());
            Some(width(lo.ceil())?.max(width(hi.floor())?))
        }
        "string" => (number("maxLength")? as usize)
            .checked_mul(6)?
            .checked_add(2),
        "array" => {
            let count = number("maxItems")? as usize;
            if count == 0 {
                return Some(2);
            }
            let item = bound(schema.get("items")?)?;
            item.checked_add(1)?.checked_mul(count)?.checked_add(1)
        }
        "object" if schema.get("additionalProperties") == Some(&Json::Bool(false)) => {
            let Some(Json::Object(fields)) = schema.get("properties") else {
                return Some(2);
            };
            let mut total = 2usize;
            for (index, (name, child)) in fields.iter().enumerate() {
                let overhead = super::quoted(name).len() + 1 + usize::from(index != 0);
                total = total.checked_add(overhead)?.checked_add(bound(child)?)?;
            }
            Some(total)
        }
        _ => None,
    }
}
