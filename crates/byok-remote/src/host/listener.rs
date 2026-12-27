//! The HTTP/1.1 surface of the loopback listener: one route for pairing, one for the WebSocket.
//!
//! A tunnel forwards everybody on the internet from `127.0.0.1` and rewrites `Host`, so neither of
//! them says who is calling. Only the pairing secret and the handshake of the direct channel do.

use std::io;
use std::sync::Arc;
use std::time::Duration;

use futures_util::StreamExt;
use tokio::io::{AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::tungstenite::handshake::derive_accept_key;
use tokio_tungstenite::tungstenite::protocol::{Role, WebSocketConfig};

use super::rate_limit::RateLimitResult;
use super::request::{
    RawHttpRequest, check_http_framing, is_upgrade_request, read_http_head,
    validate_ws_upgrade_headers,
};
use super::service::{PairAnswer, SharedState, WsCountGuard};
use super::session::{run_host_session, stopped};
use crate::framing::{MOBILE_REMOTE_PAIR_PATH, MOBILE_REMOTE_WS_PATH, read_bounded_body};
use crate::scheduler::HeartbeatTracker;

const ACCEPT_RETRY_DELAY: Duration = Duration::from_millis(100);

/// Which socket a connection came in on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Surface {
    Loopback,
    /// Open to the local network, without TLS. It takes phones that are paired already, so it has no
    /// pairing route.
    Direct,
}

pub(crate) async fn accept_loop(
    listener: TcpListener,
    surface: Surface,
    shared: Arc<SharedState>,
    mut shutdown: watch::Receiver<bool>,
) {
    let connections = shutdown.clone();
    loop {
        tokio::select! {
            biased;
            () = stopped(&mut shutdown) => break,
            accepted = listener.accept() => {
                let Ok((stream, _)) = accepted else {
                    // One lost connection or a moment without file handles must not end the listener.
                    tokio::time::sleep(ACCEPT_RETRY_DELAY).await;
                    continue;
                };
                let shared = Arc::clone(&shared);
                let shutdown = connections.clone();
                tokio::spawn(async move {
                    let _ = handle_connection(stream, surface, shared, shutdown).await;
                });
            }
        }
    }
}

async fn handle_connection(
    stream: TcpStream,
    surface: Surface,
    shared: Arc<SharedState>,
    shutdown: watch::Receiver<bool>,
) -> io::Result<()> {
    let mut reader = BufReader::new(stream);
    let head = match tokio::time::timeout(
        shared.config.head_timeout,
        read_http_head(&mut reader, shared.config.max_head_bytes),
    )
    .await
    {
        Ok(Ok(Some(head))) => head,
        Ok(Ok(None)) => return Ok(()),
        Ok(Err(status)) => return write_empty(reader.get_mut(), status, &[]).await,
        Err(_) => return write_empty(reader.get_mut(), 408, &[]).await,
    };

    let upgrade = is_upgrade_request(&head.headers);
    let max_body = if upgrade {
        0
    } else {
        shared.config.max_pair_body_bytes
    };
    let path = match check_http_framing(&head, max_body, upgrade) {
        Ok(path) => path,
        Err(status) => return write_empty(reader.get_mut(), status, &[]).await,
    };

    if path == MOBILE_REMOTE_WS_PATH {
        if head.method != "GET" {
            return write_empty(reader.get_mut(), 405, &[("Allow", "GET")]).await;
        }
        if !upgrade {
            return write_empty(reader.get_mut(), 426, &[("Upgrade", "websocket")]).await;
        }
        return handle_ws_upgrade(reader, &head, shared, shutdown).await;
    }
    if path != MOBILE_REMOTE_PAIR_PATH || surface != Surface::Loopback || upgrade {
        return write_empty(reader.get_mut(), 404, &[]).await;
    }
    if head.method != "POST" {
        return write_empty(reader.get_mut(), 405, &[("Allow", "POST")]).await;
    }

    if let Err(refused) = shared.admit_pairing() {
        return write_pair_answer(reader.get_mut(), &refused).await;
    }
    let body = match tokio::time::timeout(
        shared.config.head_timeout,
        read_bounded_body(
            &mut reader,
            &head.headers,
            shared.config.max_pair_body_bytes,
        ),
    )
    .await
    {
        Ok(Ok(body)) => body,
        Ok(Err(status)) => return write_empty(reader.get_mut(), status, &[]).await,
        Err(_) => return write_empty(reader.get_mut(), 408, &[]).await,
    };
    let answer = match std::str::from_utf8(&body) {
        Ok(request) => shared.redeem_pairing(request),
        Err(_) => PairAnswer::refused(400, "invalid_json"),
    };
    write_pair_answer(reader.get_mut(), &answer).await
}

async fn handle_ws_upgrade(
    mut reader: BufReader<TcpStream>,
    head: &RawHttpRequest,
    shared: Arc<SharedState>,
    shutdown_rx: watch::Receiver<bool>,
) -> io::Result<()> {
    let Some(ws_key) = validate_ws_upgrade_headers(&head.headers) else {
        return write_empty(reader.get_mut(), 400, &[]).await;
    };
    if let RateLimitResult::Limited {
        retry_after_seconds,
        ..
    } = shared.limiters.consume_handshake_upgrade()
    {
        let retry = retry_after_seconds.to_string();
        return write_empty(reader.get_mut(), 429, &[("Retry-After", retry.as_str())]).await;
    }
    let Some(count_guard) = WsCountGuard::try_acquire(&shared) else {
        return write_empty(reader.get_mut(), 429, &[("Retry-After", "1")]).await;
    };
    let accept = derive_accept_key(ws_key.as_bytes());
    let mut stream = reader.into_inner();
    let response = format!(
        "HTTP/1.1 101 Switching Protocols\r\n\
         Upgrade: websocket\r\n\
         Connection: Upgrade\r\n\
         Sec-WebSocket-Accept: {accept}\r\n\
         Cache-Control: no-store\r\n\r\n"
    );
    stream.write_all(response.as_bytes()).await?;
    stream.flush().await?;

    let mut ws_cfg = WebSocketConfig::default();
    ws_cfg.max_message_size = Some(shared.config.max_handshake_ws_bytes);
    ws_cfg.max_frame_size = Some(shared.config.max_handshake_ws_bytes);
    let ws = WebSocketStream::from_raw_socket(stream, Role::Server, Some(ws_cfg)).await;
    let (sink, stream) = ws.split();
    run_host_session(
        sink,
        stream,
        shared,
        count_guard,
        shutdown_rx,
        HeartbeatTracker::default(),
    )
    .await;
    Ok(())
}

async fn write_empty(
    stream: &mut TcpStream,
    status: u16,
    extra: &[(&str, &str)],
) -> io::Result<()> {
    write_response(stream, status, extra, "").await
}

async fn write_pair_answer(stream: &mut TcpStream, answer: &PairAnswer) -> io::Result<()> {
    let retry_after = answer.retry_after_secs.map(|seconds| seconds.to_string());
    let mut headers = vec![("Content-Type", "application/json; charset=utf-8")];
    if let Some(seconds) = &retry_after {
        headers.push(("Retry-After", seconds));
    }
    write_response(stream, answer.status, &headers, &answer.body).await
}

async fn write_response(
    stream: &mut TcpStream,
    status: u16,
    headers: &[(&str, &str)],
    body: &str,
) -> io::Result<()> {
    let mut response = format!(
        "HTTP/1.1 {status} {}\r\n\
         Cache-Control: no-store\r\n\
         X-Content-Type-Options: nosniff\r\n\
         Connection: close\r\n\
         Content-Length: {}\r\n",
        status_reason(status),
        body.len()
    );
    for (name, value) in headers {
        response.push_str(&format!("{name}: {value}\r\n"));
    }
    response.push_str("\r\n");
    response.push_str(body);
    stream.write_all(response.as_bytes()).await?;
    stream.flush().await
}

fn status_reason(status: u16) -> &'static str {
    match status {
        200 => "OK",
        400 => "Bad Request",
        403 => "Forbidden",
        404 => "Not Found",
        405 => "Method Not Allowed",
        408 => "Request Timeout",
        409 => "Conflict",
        410 => "Gone",
        413 => "Payload Too Large",
        426 => "Upgrade Required",
        429 => "Too Many Requests",
        431 => "Request Header Fields Too Large",
        500 => "Internal Server Error",
        503 => "Service Unavailable",
        _ => "Error",
    }
}
