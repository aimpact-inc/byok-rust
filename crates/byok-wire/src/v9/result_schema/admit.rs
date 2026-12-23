//! Compares a result with the schema of its offer. [`super::ResultSchema::new`] has admitted the schema, so
//! nothing here looks for mistakes in it.

use super::super::json::Json;
use super::super::terminal::ResultDocument;
use super::{MAX_JSON_DEPTH, ResultSchema, pointer_to};
use std::fmt;

/// Less than a terminal may carry, which also holds results of another origin.
const MAX_BYTES: usize = 131_072;
/// More would not help a model to correct its result.
const MAX_MISMATCHES: usize = 20;
/// Of all mismatches, as a model reads them.
const MAX_LIST_BYTES: usize = 4_096;
/// A schema and a model write names of any length.
const MAX_CHARACTERS: usize = 128;

/// One place where a result does not follow its schema. Longer texts than 128 characters are cut.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Mismatch {
    /// A JSON Pointer into the result.
    pub pointer: String,
    pub problem: String,
}

impl fmt::Display for Mismatch {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:?}: {}", self.pointer, self.problem)
    }
}

impl ResultSchema {
    /// Looks for more only when the result follows the schema, so `rules` can rely on it. The error is
    /// never empty.
    pub(super) fn admit(
        &self,
        result: Json,
        rules: impl FnOnce(&Json, &mut Found),
    ) -> Result<ResultDocument, Vec<Mismatch>> {
        let mut found = Found::new(false);
        if result.to_text().len() > MAX_BYTES {
            found.add(&At::Root, || format!("it has more than {MAX_BYTES} bytes"));
        } else if result.deeper_than(MAX_JSON_DEPTH) {
            found.add(&At::Root, || {
                format!("it nests JSON deeper than {MAX_JSON_DEPTH} levels")
            });
        } else {
            compare(&self.0, &result, &At::Root, &mut found);
            if found.mismatches.is_empty() {
                rules(&result, &mut found);
            }
        }
        if found.mismatches.is_empty() {
            let document = ResultDocument::new(result);
            return document.map_err(|error| {
                found.add(&At::Root, || error.to_string());
                found.mismatches
            });
        }
        Err(found.mismatches)
    }
}

/// A place in the result. Its pointer is only made for a mismatch.
pub(super) enum At<'a> {
    Root,
    Member(&'a At<'a>, &'a str),
    Item(&'a At<'a>, usize),
}

impl At<'_> {
    fn pointer(&self) -> String {
        match self {
            Self::Root => String::new(),
            Self::Member(parent, name) => pointer_to(&parent.pointer(), name),
            Self::Item(parent, index) => pointer_to(&parent.pointer(), &index.to_string()),
        }
    }
}

pub(super) struct Found {
    mismatches: Vec<Mismatch>,
    bytes: usize,
    /// Nothing more is taken, so nobody has to look for it.
    is_full: bool,
    /// Only whether there is a mismatch counts.
    is_yes_or_no: bool,
}

impl Found {
    fn new(is_yes_or_no: bool) -> Self {
        Self {
            mismatches: Vec::new(),
            bytes: 0,
            is_full: false,
            is_yes_or_no,
        }
    }

    pub(super) fn add(&mut self, at: &At<'_>, problem: impl FnOnce() -> String) {
        if self.is_full || self.is_yes_or_no {
            self.is_full = true;
            return;
        }
        self.push(Mismatch {
            pointer: cut(at.pointer()),
            problem: cut(problem()),
        });
    }

    fn push(&mut self, mismatch: Mismatch) {
        self.bytes += mismatch.to_string().len() + 1;
        if self.bytes <= MAX_LIST_BYTES && self.mismatches.len() < MAX_MISMATCHES {
            self.mismatches.push(mismatch);
        }
        self.is_full = self.bytes >= MAX_LIST_BYTES || self.mismatches.len() == MAX_MISMATCHES;
    }
}

fn cut(text: String) -> String {
    if text.chars().nth(MAX_CHARACTERS).is_none() {
        return text;
    }
    text.chars().take(MAX_CHARACTERS - 1).chain(['…']).collect()
}

fn follows(schema: &Json, value: &Json) -> bool {
    let mut found = Found::new(true);
    compare(schema, value, &At::Root, &mut found);
    !found.is_full
}

fn compare(schema: &Json, value: &Json, at: &At<'_>, found: &mut Found) {
    let Json::Object(schema) = schema else {
        unreachable!("an admitted subschema is an object")
    };
    for (keyword, rule) in schema.iter() {
        if found.is_full {
            return;
        }
        match (keyword, rule, value) {
            ("type", Json::String(name), _) if !is_a(value, name) => {
                found.add(at, || format!("it must be of type {name}"));
            }
            ("type", Json::Array(names), _) => {
                let fits = |name: &Json| matches!(name, Json::String(name) if is_a(value, name));
                if !names.iter().any(fits) {
                    let names = rule.to_text();
                    found.add(at, || format!("it must be of one of the types {names}"));
                }
            }
            ("properties", Json::Object(properties), Json::Object(value)) => {
                for (name, schema) in properties.iter() {
                    if found.is_full {
                        return;
                    }
                    if let Some(value) = value.get(name) {
                        compare(schema, value, &At::Member(at, name), found);
                    }
                }
            }
            ("required", Json::Array(names), Json::Object(value)) => {
                for name in names {
                    if found.is_full {
                        return;
                    }
                    if matches!(name, Json::String(name) if value.get(name).is_none()) {
                        found.add(at, || format!("it must have {}", name.to_text()));
                    }
                }
            }
            ("additionalProperties", _, Json::Object(value)) => {
                let is_known = |name| match schema.get("properties") {
                    Some(Json::Object(properties)) => properties.get(name).is_some(),
                    _ => false,
                };
                for (name, _) in value.iter().filter(|(name, _)| !is_known(name)) {
                    if found.is_full {
                        return;
                    }
                    found.add(&At::Member(at, name), || {
                        "the schema does not have it".into()
                    });
                }
            }
            ("items", _, Json::Array(items)) => {
                for (index, item) in items.iter().enumerate() {
                    if found.is_full {
                        return;
                    }
                    compare(rule, item, &At::Item(at, index), found);
                }
            }
            ("enum", Json::Array(values), _) if !values.contains(value) => {
                found.add(at, || "it is not one of the values in `enum`".into());
            }
            ("const", _, _) if rule != value => {
                found.add(at, || "it is not the value of `const`".into())
            }
            ("oneOf", Json::Array(schemas), _) => one_of(schemas, value, at, found),
            ("minLength", Json::Number(limit), Json::String(text))
                if (text.chars().count() as f64) < limit.get() =>
            {
                let limit = rule.to_text();
                found.add(at, || format!("it has fewer than {limit} characters"));
            }
            ("maxLength", Json::Number(limit), Json::String(text))
                if text.chars().count() as f64 > limit.get() =>
            {
                let limit = rule.to_text();
                found.add(at, || format!("it has more than {limit} characters"));
            }
            ("minItems", Json::Number(limit), Json::Array(items))
                if (items.len() as f64) < limit.get() =>
            {
                found.add(at, || format!("it has fewer than {} items", rule.to_text()));
            }
            ("maxItems", Json::Number(limit), Json::Array(items))
                if items.len() as f64 > limit.get() =>
            {
                found.add(at, || format!("it has more than {} items", rule.to_text()));
            }
            ("minimum", Json::Number(limit), Json::Number(value)) if value.get() < limit.get() => {
                found.add(at, || format!("it is less than {}", rule.to_text()));
            }
            ("maximum", Json::Number(limit), Json::Number(value)) if value.get() > limit.get() => {
                found.add(at, || format!("it is more than {}", rule.to_text()));
            }
            // The rule holds, says nothing about a value of this type, or is a description.
            _ => {}
        }
    }
}

fn one_of(schemas: &[Json], value: &Json, at: &At<'_>, found: &mut Found) {
    let matches = schemas.iter().filter(|schema| follows(schema, value));
    let matches = matches.count();
    let all = schemas.len();
    if matches > 1 {
        found.add(at, || {
            format!("it follows {matches} of the {all} schemas in `oneOf`, not one")
        });
    } else if matches == 0 {
        found.add(at, || {
            format!("it follows none of the {all} schemas in `oneOf`, the closest:")
        });
        if found.is_full {
            return;
        }
        let mismatches = schemas.iter().map(|schema| {
            let mut found = Found::new(false);
            compare(schema, value, at, &mut found);
            found.mismatches
        });
        let closest = mismatches.min_by_key(Vec::len);
        for mismatch in closest.into_iter().flatten() {
            found.push(mismatch);
        }
    }
}

fn is_a(value: &Json, name: &str) -> bool {
    match value {
        Json::Null => name == "null",
        Json::Bool(_) => name == "boolean",
        Json::Number(number) => {
            name == "number" || name == "integer" && number.get().fract() == 0.0
        }
        Json::String(_) => name == "string",
        Json::Array(_) => name == "array",
        Json::Object(_) => name == "object",
    }
}
