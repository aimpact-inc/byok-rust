//! The checks on a raw HTTP/1.1 head, before a body, an upgrade, a key operation or the store.
//!
//! Between the phone and this listener stands a tunnel that this crate does not control. Two servers
//! that read one head differently let a request hide inside another, so everything ambiguous is
//! refused: repeated or conflicting lengths, paths that are not canonical, and what only a browser sends.

use std::collections::HashMap;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use tokio::io::AsyncBufReadExt;
use url::Url;

use crate::framing::read_bounded_line;

const SEC_WEBSOCKET_KEY_BYTES: usize = 16;

/// Parsed raw HTTP/1.1 request head preserving exact header order and duplicates.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RawHttpRequest {
    pub method: String,
    pub target: String,
    pub version: String,
    /// Lowercased header names paired with exact raw values (duplicates preserved).
    pub headers: Vec<(String, String)>,
}

/// Validates HTTP framing hygiene on every request and WebSocket upgrade.
/// Returns the validated canonical pathname or an HTTP status code.
pub fn check_http_framing(
    request: &RawHttpRequest,
    max_body_bytes: usize,
    is_upgrade: bool,
) -> Result<String, u16> {
    if request.version != "HTTP/1.1" && request.version != "HTTP/1.0" {
        return Err(400);
    }

    let raw_url = request.target.as_str();
    if raw_url.is_empty()
        || !raw_url.starts_with('/')
        || raw_url.starts_with("//")
        || raw_url.contains('\\')
        || raw_url.bytes().any(|b| b <= 0x1f || b == 0x7f)
    {
        return Err(400);
    }

    let raw_path = raw_url.split('?').next().unwrap_or(raw_url);
    if raw_url.contains('#') || raw_url.contains('?') {
        return Err(404);
    }
    let lower_path = raw_path.to_ascii_lowercase();
    if lower_path.contains("%2f") || lower_path.contains("%5c") || lower_path.contains("%2e") {
        return Err(404);
    }
    let parsed = Url::parse(&format!("http://127.0.0.1{raw_url}")).map_err(|_| 400u16)?;
    if parsed.path() != raw_path || parsed.query().is_some() || parsed.fragment().is_some() {
        return Err(404);
    }

    let mut hosts = 0usize;
    let mut content_length_count = 0usize;
    let mut content_length_raw: Option<&str> = None;
    let mut has_transfer_encoding = false;
    let mut sec_fetch_headers: HashMap<&str, &str> = HashMap::new();

    for (raw_name, value) in &request.headers {
        let name = raw_name.as_str();
        if name.is_empty() || !name.bytes().all(is_token_byte) {
            return Err(400);
        }
        if value.bytes().any(|b| b < 0x20 && b != b'\t' || b == 0x7f) {
            return Err(400);
        }

        if name.eq_ignore_ascii_case("host") {
            hosts += 1;
            let trimmed = value.trim();
            if hosts != 1
                || trimmed.is_empty()
                || trimmed
                    .bytes()
                    .any(|b| b.is_ascii_whitespace() || b <= 0x1f || b == 0x7f)
            {
                return Err(400);
            }
        } else if name.eq_ignore_ascii_case("cookie")
            || name.eq_ignore_ascii_case("origin")
            || name.eq_ignore_ascii_case("access-control-request-method")
            || name.eq_ignore_ascii_case("access-control-request-headers")
        {
            return Err(403);
        } else if name.to_ascii_lowercase().starts_with("sec-fetch-") {
            let key_static: &str = match name.to_ascii_lowercase().as_str() {
                "sec-fetch-mode" => "sec-fetch-mode",
                _ => return Err(403),
            };
            if sec_fetch_headers.insert(key_static, value.trim()).is_some() {
                return Err(403);
            }
        } else if name.eq_ignore_ascii_case("content-length") {
            content_length_count += 1;
            content_length_raw = Some(value.trim());
        } else if name.eq_ignore_ascii_case("transfer-encoding") {
            // `chunked` once, and only where the version knows it.
            if has_transfer_encoding
                || request.version != "HTTP/1.1"
                || !value.trim().eq_ignore_ascii_case("chunked")
            {
                return Err(400);
            }
            has_transfer_encoding = true;
        }
    }

    if hosts != 1 {
        return Err(400);
    }

    for (name, value) in sec_fetch_headers {
        // Native fetch sends `sec-fetch-mode: cors`; native WebSocket sends `sec-fetch-mode: websocket`,
        // without Origin or other browser `sec-fetch-*` headers.
        let allowed = (!is_upgrade && name == "sec-fetch-mode" && value == "cors")
            || (is_upgrade && name == "sec-fetch-mode" && value == "websocket");
        if !allowed {
            return Err(403);
        }
    }

    if request.method == "OPTIONS" {
        return Err(403);
    }

    if content_length_count > 1 || (content_length_count > 0 && has_transfer_encoding) {
        return Err(400);
    }

    let body_forbidden = is_upgrade || request.method == "GET" || request.method == "HEAD";
    if let Some(raw_len) = content_length_raw {
        if raw_len.is_empty() || !raw_len.bytes().all(|b| b.is_ascii_digit()) {
            return Err(400);
        }
        let len: u64 = raw_len.parse().map_err(|_| 400u16)?;
        if body_forbidden && len > 0 {
            return Err(400);
        }
        if len > max_body_bytes as u64 {
            return Err(413);
        }
    } else if body_forbidden && has_transfer_encoding {
        return Err(400);
    }

    Ok(parsed.path().to_owned())
}

/// A byte that RFC 9110 allows in the name of a header.
fn is_token_byte(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&byte)
}

/// Validates RFC 6455 WebSocket upgrade headers.
/// Returns the trimmed canonical `Sec-WebSocket-Key` on success.
pub fn validate_ws_upgrade_headers(headers: &[(String, String)]) -> Option<String> {
    let mut upgrade: Option<&str> = None;
    let mut connection_tokens: Vec<String> = Vec::new();
    let mut version: Option<&str> = None;
    let mut key: Option<&str> = None;

    for (name, value) in headers {
        if name.eq_ignore_ascii_case("upgrade") {
            if upgrade.is_some() {
                return None;
            }
            upgrade = Some(value.as_str());
        } else if name.eq_ignore_ascii_case("connection") {
            for part in value.split(',') {
                let tok = part.trim().to_ascii_lowercase();
                if !tok.is_empty() {
                    connection_tokens.push(tok);
                }
            }
        } else if name.eq_ignore_ascii_case("sec-websocket-version") {
            if version.is_some() {
                return None;
            }
            version = Some(value.as_str());
        } else if name.eq_ignore_ascii_case("sec-websocket-key") {
            if key.is_some() {
                return None;
            }
            key = Some(value.as_str());
        }
    }

    if !upgrade?.trim().eq_ignore_ascii_case("websocket") {
        return None;
    }
    if version?.trim() != "13" {
        return None;
    }
    if !connection_tokens.iter().any(|t| t == "upgrade") {
        return None;
    }
    let trimmed_key = key?.trim();
    let decoded = STANDARD.decode(trimmed_key).ok()?;
    if decoded.len() != SEC_WEBSOCKET_KEY_BYTES || STANDARD.encode(&decoded) != trimmed_key {
        return None;
    }
    Some(trimmed_key.to_owned())
}

/// Helper checking whether a header list requests a WebSocket upgrade.
pub(crate) fn is_upgrade_request(headers: &[(String, String)]) -> bool {
    headers
        .iter()
        .any(|(name, value)| name.eq_ignore_ascii_case("upgrade") && !value.trim().is_empty())
}

/// Reads an HTTP/1.1 request head from `reader` with strict byte limit.
/// Returns `Ok(None)` on clean EOF before any bytes are read.
pub(crate) async fn read_http_head<R: AsyncBufReadExt + Unpin>(
    reader: &mut R,
    max_head_bytes: usize,
) -> Result<Option<RawHttpRequest>, u16> {
    let mut total = 0usize;
    let mut line = String::new();
    let n = read_bounded_line(reader, &mut line, max_head_bytes, &mut total).await?;
    if n == 0 {
        return Ok(None);
    }
    // A line that ends in a bare LF is one line here and may be half of one in the tunnel.
    let req_line = line.strip_suffix("\r\n").ok_or(400u16)?;
    let mut parts = req_line.split(' ');
    let method = parts
        .next()
        .filter(|s| !s.is_empty())
        .ok_or(400u16)?
        .to_owned();
    let target = parts
        .next()
        .filter(|s| !s.is_empty())
        .ok_or(400u16)?
        .to_owned();
    let version = parts
        .next()
        .filter(|s| !s.is_empty())
        .ok_or(400u16)?
        .to_owned();
    if parts.next().is_some() {
        return Err(400);
    }
    if !method.bytes().all(|b| b.is_ascii_uppercase() || b == b'-') {
        return Err(400);
    }

    let mut headers = Vec::new();
    loop {
        line.clear();
        let n = read_bounded_line(reader, &mut line, max_head_bytes, &mut total).await?;
        if n == 0 {
            return Err(400);
        }
        if line == "\r\n" {
            break;
        }
        let header_line = line.strip_suffix("\r\n").ok_or(400u16)?;
        let (raw_name, raw_value) = header_line.split_once(':').ok_or(400u16)?;
        headers.push((
            raw_name.to_ascii_lowercase(),
            raw_value.trim_matches(|c| c == ' ' || c == '\t').to_owned(),
        ));
    }

    Ok(Some(RawHttpRequest {
        method,
        target,
        version,
        headers,
    }))
}
