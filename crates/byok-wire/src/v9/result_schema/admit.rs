//! Compares a result with the schema of its offer. [`ResultSchema::new`] has admitted the schema, so
//! nothing here looks for mistakes in it.

use super::super::json::Json;
use super::super::terminal::ResultDocument;
use super::{MAX_JSON_DEPTH, ResultSchema, pointer_to};

/// Less than a terminal may carry, which also holds results of another origin.
const MAX_BYTES: usize = 131_072;
/// More would not help a model to correct its result.
const MAX_MISMATCHES: usize = 20;
/// A model writes the names in a pointer, so they can have any length.
const MAX_POINTER: usize = 128;

/// One place where a result does not follow its schema.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Mismatch {
    /// A JSON Pointer into the result, cut after 128 characters.
    pub pointer: String,
    pub problem: String,
}

impl ResultSchema {
    /// The result, when it follows the schema. The error is never empty.
    pub fn admit(&self, result: Json) -> Result<ResultDocument, Vec<Mismatch>> {
        let mut found = Vec::new();
        if result.to_text().len() > MAX_BYTES {
            add(
                &mut found,
                "",
                format!("it has more than {MAX_BYTES} bytes"),
            );
        } else if result.deeper_than(MAX_JSON_DEPTH) {
            let problem = format!("it nests JSON deeper than {MAX_JSON_DEPTH} levels");
            add(&mut found, "", problem);
        } else {
            compare(&self.0, &result, "", &mut found);
        }
        if !found.is_empty() {
            return Err(found);
        }
        ResultDocument::new(result).map_err(|error| {
            let pointer = String::new();
            let problem = error.to_string();
            vec![Mismatch { pointer, problem }]
        })
    }
}

fn add(found: &mut Vec<Mismatch>, at: &str, problem: impl Into<String>) {
    if found.len() < MAX_MISMATCHES {
        found.push(Mismatch {
            pointer: at.chars().take(MAX_POINTER).collect(),
            problem: problem.into(),
        });
    }
}

fn compare(schema: &Json, value: &Json, at: &str, found: &mut Vec<Mismatch>) {
    let Json::Object(schema) = schema else {
        unreachable!("an admitted subschema is an object")
    };
    for (keyword, rule) in schema.iter() {
        if found.len() == MAX_MISMATCHES {
            return;
        }
        match (keyword, rule, value) {
            ("type", Json::String(name), _) if !is_a(value, name) => {
                add(found, at, format!("it must be of type {name}"));
            }
            ("type", Json::Array(names), _) => {
                let fits = |name: &Json| matches!(name, Json::String(name) if is_a(value, name));
                if !names.iter().any(fits) {
                    let names = rule.to_text();
                    add(found, at, format!("it must be of one of the types {names}"));
                }
            }
            ("properties", Json::Object(properties), Json::Object(value)) => {
                for (name, schema) in properties.iter() {
                    if let Some(value) = value.get(name) {
                        compare(schema, value, &pointer_to(at, name), found);
                    }
                }
            }
            ("required", Json::Array(names), Json::Object(value)) => {
                for name in names {
                    if matches!(name, Json::String(name) if value.get(name).is_none()) {
                        add(found, at, format!("it must have {}", name.to_text()));
                    }
                }
            }
            ("additionalProperties", _, Json::Object(value)) => {
                let is_known = |name| match schema.get("properties") {
                    Some(Json::Object(properties)) => properties.get(name).is_some(),
                    _ => false,
                };
                for (name, _) in value.iter().filter(|(name, _)| !is_known(name)) {
                    add(found, &pointer_to(at, name), "the schema does not have it");
                }
            }
            ("items", _, Json::Array(items)) => {
                for (index, item) in items.iter().enumerate() {
                    compare(rule, item, &pointer_to(at, &index.to_string()), found);
                }
            }
            ("enum", Json::Array(values), _) if !values.contains(value) => {
                add(found, at, "it is not one of the values in `enum`");
            }
            ("const", _, _) if rule != value => add(found, at, "it is not the value of `const`"),
            ("oneOf", Json::Array(schemas), _) => one_of(schemas, value, at, found),
            ("minLength", Json::Number(limit), Json::String(text))
                if (text.chars().count() as f64) < limit.get() =>
            {
                let limit = rule.to_text();
                add(found, at, format!("it has fewer than {limit} characters"));
            }
            ("maxLength", Json::Number(limit), Json::String(text))
                if text.chars().count() as f64 > limit.get() =>
            {
                let limit = rule.to_text();
                add(found, at, format!("it has more than {limit} characters"));
            }
            ("minItems", Json::Number(limit), Json::Array(items))
                if (items.len() as f64) < limit.get() =>
            {
                add(
                    found,
                    at,
                    format!("it has fewer than {} items", rule.to_text()),
                );
            }
            ("maxItems", Json::Number(limit), Json::Array(items))
                if items.len() as f64 > limit.get() =>
            {
                add(
                    found,
                    at,
                    format!("it has more than {} items", rule.to_text()),
                );
            }
            ("minimum", Json::Number(limit), Json::Number(value)) if value.get() < limit.get() => {
                add(found, at, format!("it is less than {}", rule.to_text()));
            }
            ("maximum", Json::Number(limit), Json::Number(value)) if value.get() > limit.get() => {
                add(found, at, format!("it is more than {}", rule.to_text()));
            }
            // The rule holds, says nothing about a value of this type, or is a description.
            _ => {}
        }
    }
}

fn one_of(schemas: &[Json], value: &Json, at: &str, found: &mut Vec<Mismatch>) {
    let mut closest: Option<Vec<Mismatch>> = None;
    let mut matches = 0;
    for schema in schemas {
        let mut mismatches = Vec::new();
        compare(schema, value, at, &mut mismatches);
        if mismatches.is_empty() {
            matches += 1;
        } else if closest
            .as_ref()
            .is_none_or(|closest| mismatches.len() < closest.len())
        {
            closest = Some(mismatches);
        }
    }
    let all = schemas.len();
    if matches > 1 {
        let problem = format!("it follows {matches} of the {all} schemas in `oneOf`, not one");
        add(found, at, problem);
    } else if matches == 0 {
        let problem = format!("it follows none of the {all} schemas in `oneOf`, the closest:");
        add(found, at, problem);
        for Mismatch { pointer, problem } in closest.into_iter().flatten() {
            add(found, &pointer, problem);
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
