//! Bounded incremental Server-Sent Events (SSE) parser for MCP Streamable HTTP responses.

use reqwest::Response;
use serde_json::Value;

/// Result of parsing a single JSON-RPC message targeting `expected_id`.
pub(super) enum JsonRpcOutcome {
    Result(Value),
    RpcError(String),
    Ignore,
}

/// Reads an HTTP `text/event-stream` response until a JSON-RPC response matching `expected_id`
/// arrives, enforcing `byte_limit` across the entire response stream.
pub(super) async fn read_sse_response(
    response: &mut Response,
    expected_id: u64,
    byte_limit: usize,
) -> Result<Result<Value, String>, SseError> {
    let mut total_bytes = 0usize;
    let mut parser = SseParser::default();

    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|error| SseError::Transport(format_reqwest_error(error)))?
    {
        total_bytes = total_bytes.saturating_add(chunk.len());
        if total_bytes > byte_limit {
            return Err(SseError::LimitExceeded(byte_limit));
        }
        if let Some(outcome) = parser.feed(&chunk, expected_id)? {
            return Ok(outcome);
        }
    }

    Err(SseError::Protocol(format!(
        "SSE stream ended without a JSON-RPC response for request {expected_id}"
    )))
}

#[derive(Debug)]
pub(super) enum SseError {
    Transport(String),
    Protocol(String),
    LimitExceeded(usize),
}

pub(super) fn parse_jsonrpc_message(
    value: Value,
    expected_id: u64,
    allow_non_response: bool,
) -> Result<JsonRpcOutcome, String> {
    let Some(object) = value.as_object() else {
        return Err("remote MCP server sent a non-object JSON-RPC payload".into());
    };
    if let Some(version) = object.get("jsonrpc").and_then(Value::as_str)
        && version != "2.0"
    {
        return Err(format!("unsupported jsonrpc version `{version}`"));
    }
    let id = object.get("id");
    let method = object.get("method").and_then(Value::as_str);
    match (id, method) {
        // Server notification (e.g. notifications/progress, notifications/tools/list_changed).
        // Ignored per I12: open sessions keep their original tool list.
        (None, _) if allow_non_response => Ok(JsonRpcOutcome::Ignore),
        // Server-to-client request on the SSE stream: ignored here because we advertise no
        // client capabilities (roots/sampling/elicitation).
        (Some(_), Some(_)) if allow_non_response => Ok(JsonRpcOutcome::Ignore),
        (Some(resp_id), None) => {
            if resp_id.as_u64() != Some(expected_id) {
                return if allow_non_response {
                    Ok(JsonRpcOutcome::Ignore)
                } else {
                    Err(format!(
                        "JSON-RPC response id mismatch (expected {expected_id})"
                    ))
                };
            }
            if let Some(error) = object.get("error").filter(|value| !value.is_null()) {
                let code = error.get("code").and_then(Value::as_i64).unwrap_or(-32603);
                let msg = error
                    .get("message")
                    .and_then(Value::as_str)
                    .unwrap_or("unknown JSON-RPC error");
                Ok(JsonRpcOutcome::RpcError(format!(
                    "JSON-RPC error {code}: {msg}"
                )))
            } else if let Some(result) = object.get("result") {
                Ok(JsonRpcOutcome::Result(result.clone()))
            } else {
                Err("JSON-RPC response contained neither result nor error".into())
            }
        }
        (None, _) | (Some(_), Some(_)) => {
            Err("expected a JSON-RPC response object, received notification or request".into())
        }
    }
}

pub(super) fn format_reqwest_error(error: reqwest::Error) -> String {
    use std::error::Error as _;
    let error = error.without_url();
    let mut text = error.to_string();
    let mut cause = error.source();
    while let Some(inner) = cause {
        text += &format!(": {inner}");
        cause = inner.source();
    }
    text
}

#[derive(Default)]
struct SseParser {
    line_buf: Vec<u8>,
    saw_cr: bool,
    first_line_done: bool,
    event_type: Option<String>,
    data_buf: String,
    has_data: bool,
}

impl SseParser {
    fn feed(
        &mut self,
        chunk: &[u8],
        expected_id: u64,
    ) -> Result<Option<Result<Value, String>>, SseError> {
        for &byte in chunk {
            if self.saw_cr {
                self.saw_cr = false;
                if byte == b'\n' {
                    continue;
                }
            }
            match byte {
                b'\r' => {
                    self.saw_cr = true;
                    if let Some(found) = self.finish_line(expected_id)? {
                        return Ok(Some(found));
                    }
                }
                b'\n' => {
                    if let Some(found) = self.finish_line(expected_id)? {
                        return Ok(Some(found));
                    }
                }
                other => self.line_buf.push(other),
            }
        }
        Ok(None)
    }

    fn finish_line(&mut self, expected_id: u64) -> Result<Option<Result<Value, String>>, SseError> {
        if self.line_buf.is_empty() {
            self.first_line_done = true;
            return self.dispatch_event(expected_id);
        }
        let raw_line = std::str::from_utf8(&self.line_buf)
            .map_err(|_| SseError::Protocol("SSE stream contained invalid UTF-8".into()))?;
        let line = if !self.first_line_done {
            self.first_line_done = true;
            raw_line.strip_prefix('\u{FEFF}').unwrap_or(raw_line)
        } else {
            raw_line
        };
        if !line.starts_with(':') {
            let (field, raw_value) = match line.split_once(':') {
                Some((field, value)) => (field, value.strip_prefix(' ').unwrap_or(value)),
                None => (line, ""),
            };
            match field {
                "data" => {
                    if self.has_data {
                        self.data_buf.push('\n');
                    }
                    self.data_buf.push_str(raw_value);
                    self.has_data = true;
                }
                "event" => {
                    self.event_type = Some(raw_value.to_owned());
                }
                // `id`, `retry`, and unknown fields are ignored per WHATWG SSE.
                _ => {}
            }
        }
        self.line_buf.clear();
        Ok(None)
    }

    fn dispatch_event(
        &mut self,
        expected_id: u64,
    ) -> Result<Option<Result<Value, String>>, SseError> {
        let event_type = self.event_type.take();
        let has_data = self.has_data;
        self.has_data = false;
        let data = std::mem::take(&mut self.data_buf);
        if !has_data || data.trim().is_empty() {
            return Ok(None);
        }
        let is_message = event_type
            .as_deref()
            .is_none_or(|kind| kind.is_empty() || kind == "message");
        if !is_message {
            return Ok(None);
        }
        let value: Value = serde_json::from_str(&data).map_err(|error| {
            SseError::Protocol(format!("SSE event contained invalid JSON-RPC: {error}"))
        })?;
        match parse_jsonrpc_message(value, expected_id, true).map_err(SseError::Protocol)? {
            JsonRpcOutcome::Result(result) => Ok(Some(Ok(result))),
            JsonRpcOutcome::RpcError(message) => Ok(Some(Err(message))),
            JsonRpcOutcome::Ignore => Ok(None),
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn sse_parser_strips_bom_split_across_chunks_and_ignores_null_error() {
        let mut parser = SseParser::default();
        assert!(parser.feed(&[0xEF], 1).unwrap().is_none());
        assert!(parser.feed(&[0xBB], 1).unwrap().is_none());
        let body =
            b"\xBFdata: {\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{\"ok\":true},\"error\":null}\n\n";
        let outcome = parser.feed(body, 1).unwrap().unwrap().unwrap();
        assert_eq!(outcome, json!({"ok": true}));
    }
}
