//! Shared MCP protocol helpers used by local stdio and remote Streamable HTTP MCP clients.

use serde_json::Value;
use std::time::Duration;

pub(super) const MAX_TOOLS: usize = 128;
pub(super) const MAX_PAGES: usize = 128;
pub(super) const MAX_SERVER_NAME_LEN: usize = 56;
pub(super) const HANDSHAKE_CAP: Duration = Duration::from_secs(30);

pub(crate) fn validate_server_name(name: &str) -> Result<(), String> {
    let is_plain = |byte: u8| byte.is_ascii_alphanumeric() || b"_-".contains(&byte);
    if name.is_empty() || name.len() > MAX_SERVER_NAME_LEN || !name.bytes().all(is_plain) {
        return Err(format!("invalid MCP server name `{name}`"));
    }
    Ok(())
}

pub(super) fn format_call_result(
    kind: &str,
    mut result: Value,
) -> Result<super::ToolAnswer, String> {
    let Some(object) = result.as_object() else {
        return Err(format!(
            "the {kind} MCP server returned an invalid tools/call result"
        ));
    };
    let is_error = match object.get("isError") {
        Some(Value::Bool(flag)) => *flag,
        None => false,
        Some(_) => {
            return Err(format!(
                "the {kind} MCP server returned an invalid isError flag"
            ));
        }
    };
    if object
        .get("content")
        .is_some_and(|content| !content.is_array())
        || (!object.contains_key("content") && !object.contains_key("structuredContent"))
    {
        return Err(format!(
            "the {kind} MCP server returned an invalid tools/call result"
        ));
    }
    let mut parts = Vec::new();
    if let Some(content) = object.get("content").and_then(Value::as_array) {
        for item in content {
            match item.get("type").and_then(Value::as_str) {
                Some("text") => {
                    if let Some(text) = item.get("text").and_then(Value::as_str) {
                        parts.push(text.to_owned());
                    }
                }
                Some("resource") => {
                    if let Some(text) = item
                        .get("resource")
                        .and_then(|res| res.get("text"))
                        .and_then(Value::as_str)
                    {
                        parts.push(text.to_owned());
                    } else if let Ok(text) = serde_json::to_string(item) {
                        parts.push(text);
                    }
                }
                Some(_) | None => {
                    if let Ok(text) = serde_json::to_string(item) {
                        parts.push(text);
                    }
                }
            }
        }
    }
    if parts.is_empty()
        && let Some(structured) = object.get("structuredContent")
        && !structured.is_null()
        && let Ok(text) = serde_json::to_string(structured)
    {
        parts.push(text);
    }
    let text = parts.join("\n");
    if is_error {
        Err(if text.is_empty() {
            "the tool returned an error".into()
        } else {
            text
        })
    } else {
        let structured_content = match result.get_mut("structuredContent").map(Value::take) {
            Some(Value::Object(data)) => Some(data),
            Some(_) => {
                return Err(format!(
                    "the {kind} MCP server returned invalid structuredContent"
                ));
            }
            None => None,
        };
        Ok(super::ToolAnswer {
            text,
            structured_content,
        })
    }
}
