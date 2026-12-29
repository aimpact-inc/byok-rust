//! Reading HTTP/1.1 with a limit on every length, for both sides.

use tokio::io::{AsyncBufReadExt, AsyncReadExt, BufReader};

/// The route that redeems a pairing QR code.
pub const MOBILE_REMOTE_PAIR_PATH: &str = "/remote/v1/pair";
/// The route of the encrypted WebSocket.
pub const MOBILE_REMOTE_WS_PATH: &str = "/remote/v1/ws";

pub(crate) const DEFAULT_MAX_HEAD_BYTES: usize = 16 * 1024;
pub(crate) const DEFAULT_MAX_PAIR_BODY_BYTES: usize = 64 * 1024;
/// All lines with the size of a chunk together, in one body.
const MAX_CHUNK_LINES_BYTES: usize = 16 * 1024;

pub(crate) async fn read_bounded_line<R: AsyncBufReadExt + Unpin>(
    reader: &mut R,
    buf: &mut String,
    max_total: usize,
    total: &mut usize,
) -> Result<usize, u16> {
    let mut raw = Vec::new();
    loop {
        let available = reader.fill_buf().await.map_err(|_| 400u16)?;
        if available.is_empty() {
            break;
        }
        if let Some(pos) = available.iter().position(|&b| b == b'\n') {
            let take = pos + 1;
            *total = total.checked_add(take).ok_or(431u16)?;
            if *total > max_total {
                return Err(431);
            }
            raw.extend_from_slice(&available[..take]);
            reader.consume(take);
            break;
        }
        let take = available.len();
        *total = total.checked_add(take).ok_or(431u16)?;
        if *total > max_total {
            return Err(431);
        }
        raw.extend_from_slice(available);
        reader.consume(take);
    }
    if raw.is_empty() {
        return Ok(0);
    }
    let text = String::from_utf8(raw).map_err(|_| 400u16)?;
    let len = text.len();
    buf.push_str(&text);
    Ok(len)
}

/// Reads a bounded HTTP body respecting `Content-Length` or canonical `Transfer-Encoding: chunked`.
/// The host refuses duplicate or conflicting lengths before it calls this.
pub(crate) async fn read_bounded_body<R: AsyncReadExt + Unpin>(
    reader: &mut BufReader<R>,
    headers: &[(String, String)],
    max_body_bytes: usize,
) -> Result<Vec<u8>, u16> {
    let mut transfer_encoding: Option<&str> = None;
    let mut content_length: Option<usize> = None;
    for (name, value) in headers {
        if name.eq_ignore_ascii_case("transfer-encoding") {
            if transfer_encoding.is_some() {
                return Err(400);
            }
            transfer_encoding = Some(value.trim());
        } else if name.eq_ignore_ascii_case("content-length") {
            let len: u64 = value.trim().parse().map_err(|_| 400u16)?;
            if len > max_body_bytes as u64 {
                return Err(413);
            }
            content_length = Some(usize::try_from(len).map_err(|_| 413u16)?);
        }
    }

    if let Some(te) = transfer_encoding {
        if !te.eq_ignore_ascii_case("chunked") {
            return Err(400);
        }
        return read_chunked_body(reader, max_body_bytes).await;
    }

    let len = content_length.unwrap_or(0);
    let mut body = vec![0u8; len];
    if len > 0 {
        reader.read_exact(&mut body).await.map_err(|_| 400u16)?;
    }
    Ok(body)
}

async fn read_chunked_body<R: AsyncBufReadExt + AsyncReadExt + Unpin>(
    reader: &mut R,
    max_body_bytes: usize,
) -> Result<Vec<u8>, u16> {
    let mut out = Vec::new();
    let mut line = String::new();
    let mut meta_bytes = 0usize;
    loop {
        line.clear();
        let n =
            read_bounded_line(reader, &mut line, MAX_CHUNK_LINES_BYTES, &mut meta_bytes).await?;
        if n == 0 {
            return Err(400);
        }
        let size_str = line
            .strip_suffix("\r\n")
            .ok_or(400u16)?
            .split(';')
            .next()
            .unwrap_or("");
        // `from_str_radix` also takes a sign.
        if !size_str.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(400);
        }
        let size = usize::from_str_radix(size_str, 16).map_err(|_| 400u16)?;
        if size == 0 {
            // Require terminating empty line (reject unexpected trailer complexity).
            line.clear();
            let tail = read_bounded_line(reader, &mut line, MAX_CHUNK_LINES_BYTES, &mut meta_bytes)
                .await?;
            if tail == 0 || line != "\r\n" {
                return Err(400);
            }
            break;
        }
        let next_len = out.len().checked_add(size).ok_or(413u16)?;
        if next_len > max_body_bytes {
            return Err(413);
        }
        let start = out.len();
        out.resize(next_len, 0);
        reader
            .read_exact(&mut out[start..next_len])
            .await
            .map_err(|_| 400u16)?;
        let mut crlf = [0u8; 2];
        reader.read_exact(&mut crlf).await.map_err(|_| 400u16)?;
        if crlf != *b"\r\n" {
            return Err(400);
        }
    }
    Ok(out)
}
