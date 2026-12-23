//! The subset of JSON Schema that an offer may freeze for its result.

use super::json::Json;
use super::schema::{Result, Rule, Wire};
use std::collections::HashSet;

const MAX_BYTES: usize = 32_768;
/// Nesting of JSON containers.
const MAX_JSON_DEPTH: usize = 128;
/// Nesting of subschemas below the root.
const MAX_SCHEMA_DEPTH: usize = 32;

const TYPES: [&str; 7] = [
    "object", "array", "string", "number", "integer", "boolean", "null",
];

/// A result schema that every party admitted. It keeps the received key order, because the size
/// limit and the comparison of two offers use the `JSON.stringify` text.
#[derive(Clone, Debug, PartialEq)]
pub struct ResultSchema(Json);

impl ResultSchema {
    pub fn new(schema: Json) -> Result<Self, super::schema::PayloadError> {
        if schema.to_text().len() > MAX_BYTES {
            return Err(Rule::Bytes(MAX_BYTES).into());
        }
        if deeper_than(&schema, MAX_JSON_DEPTH) {
            return Err(refuse("", "it nests JSON deeper than 128 levels").into());
        }
        check(&schema, "", 0)?;
        Ok(Self(schema))
    }

    pub fn json(&self) -> &Json {
        &self.0
    }
}

impl Wire for ResultSchema {
    fn read(json: Json) -> Result<Self> {
        Self::new(json)
    }

    fn write(&self) -> Json {
        self.0.clone()
    }
}

pub(super) fn deeper_than(json: &Json, levels: usize) -> bool {
    let children: Vec<&Json> = match json {
        Json::Array(items) => items.iter().collect(),
        Json::Object(object) => object.iter().map(|(_, value)| value).collect(),
        Json::Null | Json::Bool(_) | Json::Number(_) | Json::String(_) => return false,
    };
    levels == 0
        || children
            .into_iter()
            .any(|child| deeper_than(child, levels - 1))
}

fn refuse(pointer: &str, problem: &'static str) -> Rule {
    Rule::ResultSchema {
        pointer: pointer.to_owned(),
        problem,
    }
}

fn pointer_to(base: &str, token: &str) -> String {
    format!("{base}/{}", token.replace('~', "~0").replace('/', "~1"))
}

fn check(node: &Json, pointer: &str, depth: usize) -> Result<(), Rule> {
    let Json::Object(node) = node else {
        return Err(refuse(pointer, "a subschema must be an object"));
    };
    if depth > MAX_SCHEMA_DEPTH {
        return Err(refuse(pointer, "subschemas nest deeper than 32 levels"));
    }
    if depth == 0 && node.get("type") != Some(&Json::String("object".into())) {
        return Err(refuse("/type", "the root type must be `object`"));
    }
    for (keyword, value) in node.iter() {
        let at = pointer_to(pointer, keyword);
        check_keyword(keyword, value, &at, depth)?;
    }
    Ok(())
}

fn check_keyword(keyword: &str, value: &Json, at: &str, depth: usize) -> Result<(), Rule> {
    let require = |valid: bool, problem| {
        if valid {
            Ok(())
        } else {
            Err(refuse(at, problem))
        }
    };
    match keyword {
        "type" => require(
            is_type(value) || is_set_of(value, is_type, 1),
            "it must be a type name or a list of unique type names",
        ),
        "properties" => {
            let Json::Object(properties) = value else {
                return Err(refuse(at, "it must be an object of subschemas"));
            };
            properties
                .iter()
                .try_for_each(|(name, schema)| check(schema, &pointer_to(at, name), depth + 1))
        }
        "required" => require(
            is_set_of(value, |name| matches!(name, Json::String(_)), 0),
            "it must be a list of unique property names",
        ),
        "additionalProperties" => require(*value == Json::Bool(false), "only `false` is allowed"),
        "items" => check(value, at, depth + 1),
        "enum" => require(
            matches!(value, Json::Array(items) if !items.is_empty()),
            "it must be a list with an item",
        ),
        "oneOf" => {
            let Json::Array(schemas) = value else {
                return Err(refuse(at, "it must be a list with a subschema"));
            };
            require(!schemas.is_empty(), "it must be a list with a subschema")?;
            schemas.iter().enumerate().try_for_each(|(index, schema)| {
                check(schema, &pointer_to(at, &index.to_string()), depth + 1)
            })
        }
        "minLength" | "maxLength" | "minItems" | "maxItems" => require(
            super::schema::Count::read(value.clone()).is_ok(),
            "it must be a non-negative integer",
        ),
        "minimum" | "maximum" => require(matches!(value, Json::Number(_)), "it must be a number"),
        "description" => require(matches!(value, Json::String(_)), "it must be a string"),
        "const" => Ok(()),
        _ => Err(refuse(at, "the keyword is outside the subset")),
    }
}

fn is_type(value: &Json) -> bool {
    matches!(value, Json::String(name) if TYPES.contains(&name.as_str()))
}

/// Whether `value` is a list of at least `minimum` distinct strings that `admits` accepts.
fn is_set_of(value: &Json, admits: fn(&Json) -> bool, minimum: usize) -> bool {
    let Json::Array(items) = value else {
        return false;
    };
    let mut names = HashSet::new();
    items.len() >= minimum
        && items.iter().all(|item| {
            admits(item) && matches!(item, Json::String(name) if names.insert(name.as_str()))
        })
}
