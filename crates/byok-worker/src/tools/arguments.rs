//! The arguments of a call, with the mistakes put right that models are known to make.

use serde_json::{Map, Value, json};

/// Of a text in the arguments that a refused call shows again.
const MOST_OF_A_TEXT: usize = 200;
const MOST_OF_A_REFUSAL: usize = 8 * 1024;

/// Returns arguments that match the schema, or what the model is told.
pub(super) fn checked(tool: &str, schema: &Value, arguments: Value) -> Result<Value, String> {
    let received = if tool == "edit" {
        with_edits(arguments)
    } else {
        arguments
    };
    let (mut value, mut errors) = (received.clone(), Vec::new());
    fit(&mut value, schema, "", &mut errors);
    if errors.is_empty() {
        return Ok(value);
    }
    let mut received = received;
    shorten_texts(&mut received);
    let mut refusal = format!(
        "Validation failed for tool \"{tool}\":\n{}\n\nReceived arguments:\n{received:#}",
        errors.join("\n")
    );
    shorten(&mut refusal, MOST_OF_A_REFUSAL);
    Err(refusal)
}

/// The model has just written the arguments, and every token of them would be paid for again.
fn shorten_texts(value: &mut Value) {
    match value {
        Value::String(text) => shorten(text, MOST_OF_A_TEXT),
        Value::Array(items) => items.iter_mut().for_each(shorten_texts),
        Value::Object(fields) => fields.values_mut().for_each(shorten_texts),
        Value::Null | Value::Bool(_) | Value::Number(_) => {}
    }
}

fn shorten(text: &mut String, most: usize) {
    if text.len() > most {
        let left_out = text.split_off(text.floor_char_boundary(most));
        text.push_str(&format!("… ({} more bytes)", left_out.len()));
    }
}

#[test]
fn a_refused_call_shows_only_the_start_of_what_it_got() {
    let schema = json!({ "type": "object", "required": ["path"], "properties": {} });
    let long = "é".repeat(500_000);
    let texts = json!({ "content": long, "paht": "a" });
    let refusal = checked("write", &schema, texts).unwrap_err();
    assert!(refusal.contains("é… (999800 more bytes)") && refusal.contains("\"paht\": \"a\""));
    let many = json!({ "content": vec!["a"; 100_000] });
    let refusal = checked("write", &schema, many).unwrap_err();
    assert!(refusal.contains("path: missing") && refusal.len() < 9 * 1024);
}

/// Some models send `edits` as a JSON string, or a single edit in place of the array, or the fields
/// of the edit beside `path`.
fn with_edits(mut arguments: Value) -> Value {
    let Some(fields) = arguments.as_object_mut() else {
        return arguments;
    };
    let is_edit = |value: &Value| value["oldText"].is_string() && value["newText"].is_string();
    let edits = fields.get("edits");
    let parsed = match edits.and_then(Value::as_str) {
        Some(text) => serde_json::from_str(text).ok(),
        None => edits.filter(|edits| is_edit(edits)).cloned(),
    };
    match parsed {
        Some(edits @ Value::Array(_)) => _ = fields.insert("edits".into(), edits),
        Some(edit) if is_edit(&edit) => _ = fields.insert("edits".into(), json!([edit])),
        _ => {}
    }
    let texts = ["oldText", "newText"].map(|name| fields.get(name).cloned());
    if let [Some(old @ Value::String(_)), Some(new @ Value::String(_))] = texts {
        fields.remove("oldText");
        fields.remove("newText");
        let edits = fields.entry("edits").or_insert_with(|| json!([]));
        if !edits.is_array() {
            *edits = json!([]);
        }
        if let Some(edits) = edits.as_array_mut() {
            edits.push(json!({ "oldText": old, "newText": new }));
        }
    }
    arguments
}

/// Converts `value` to the type that the schema asks for, as far as its meaning is plain.
fn fit(value: &mut Value, schema: &Value, at: &str, errors: &mut Vec<String>) {
    let wanted = schema["type"].as_str().unwrap_or_default();
    let converted = match (wanted, &*value) {
        ("string", Value::Number(number)) => Some(number.to_string().into()),
        ("string", Value::Bool(truth)) => Some(truth.to_string().into()),
        ("number", Value::String(text)) => {
            let number = text.trim().parse::<f64>().ok();
            number.filter(|number| number.is_finite()).map(Value::from)
        }
        ("array", other) if !other.is_array() => Some(json!([other])),
        _ => None,
    };
    if let Some(converted) = converted {
        *value = converted;
    }
    let below = |name: &str| match at {
        "" => name.to_owned(),
        at => format!("{at}.{name}"),
    };
    match (wanted, value) {
        ("object", Value::Object(fields)) => fit_fields(fields, schema, &below, errors),
        ("array", Value::Array(items)) => {
            for (index, item) in items.iter_mut().enumerate() {
                fit(item, &schema["items"], &below(&index.to_string()), errors);
            }
        }
        ("string", Value::String(_)) | ("number", Value::Number(_)) => {}
        (_, other) => {
            let at = if at.is_empty() { "root" } else { at };
            errors.push(format!("  - {at}: expected {wanted}, got {}", kind(other)));
        }
    }
}

fn fit_fields(
    fields: &mut Map<String, Value>,
    schema: &Value,
    below: &dyn Fn(&str) -> String,
    errors: &mut Vec<String>,
) {
    let required: Vec<&str> = schema["required"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .collect();
    for name in &required {
        match fields.get_mut(*name) {
            Some(value) => fit(value, &schema["properties"][name], &below(name), errors),
            None => errors.push(format!("  - {}: missing", below(name))),
        }
    }
    for (name, schema) in schema["properties"].as_object().into_iter().flatten() {
        if required.contains(&name.as_str()) {
            continue;
        }
        // For a model that is "not given".
        if fields.get(name).is_some_and(Value::is_null) {
            fields.remove(name);
        }
        if let Some(value) = fields.get_mut(name) {
            fit(value, schema, &below(name), errors);
        }
    }
}

fn kind(value: &Value) -> &'static str {
    match value {
        Value::Null => "null",
        Value::Bool(_) => "boolean",
        Value::Number(_) => "number",
        Value::String(_) => "string",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
    }
}
