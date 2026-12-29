//! The connection over which Discord says what happens. One is enough for direct messages.

use super::{AGENT, ANSWER_IN, Inner};
use crate::Stopped;
use crate::http::Backoff;
use futures_util::{SinkExt as _, StreamExt as _};
use reqwest::Method;
use reqwest::header::{
    CONNECTION, SEC_WEBSOCKET_ACCEPT, SEC_WEBSOCKET_KEY, SEC_WEBSOCKET_VERSION, UPGRADE, USER_AGENT,
};
use serde::Deserialize;
use serde_json::{Value, json};
use std::time::Duration;
use tokio::time::{Instant, sleep, sleep_until, timeout};
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::tungstenite::handshake::client::generate_key;
use tokio_tungstenite::tungstenite::handshake::derive_accept_key;
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
use tokio_tungstenite::tungstenite::protocol::{CloseFrame, Role};
use tokio_tungstenite::tungstenite::{Message, Utf8Bytes};

const DIRECT_MESSAGES: u64 = 1 << 12;
const OPEN_IN: Duration = Duration::from_secs(30);
const HELLO_IN: Duration = Duration::from_secs(60);
/// From the hello to the first event.
const READY_IN: Duration = Duration::from_secs(30);
/// Discord takes one new session in this time.
const BETWEEN_SESSIONS: Duration = Duration::from_secs(5);
/// About two minutes. Discord forgets a session after a few.
const MAX_UNOPENED: u32 = 7;
/// 1000 and 1001 would end the session.
const RESUME_LATER: u16 = 4200;

const DISPATCH: u8 = 0;
const HEARTBEAT: u8 = 1;
const IDENTIFY: u8 = 2;
const RESUME: u8 = 6;
const RECONNECT: u8 = 7;
const INVALID_SESSION: u8 = 9;
const HELLO: u8 = 10;
const HEARTBEAT_ACK: u8 = 11;

type Socket = WebSocketStream<reqwest::Upgraded>;

#[derive(Deserialize)]
struct Frame {
    op: u8,
    #[serde(default)]
    d: Value,
    s: Option<u64>,
    t: Option<String>,
}

/// What Discord needs to go on where a connection ended.
struct Session {
    id: String,
    url: String,
    seq: u64,
}

/// What follows the end of a connection.
enum Next {
    /// With the session, when there is one.
    Resume,
    Fresh,
    Stop(Stopped),
}

/// Until Discord wants no more connections.
pub(super) async fn listen(bot: &Inner, hear: &(dyn Fn(&Value) + Sync)) -> Stopped {
    let mut session = None;
    let mut backoff = Backoff::default();
    let mut identified: Option<Instant> = None;
    let mut unopened = 0;
    loop {
        let url = match &session {
            Some(Session { url, .. }) => Some(url.clone()),
            None => {
                if let Some(at) = identified {
                    sleep_until(at + BETWEEN_SESSIONS).await;
                }
                match address(bot).await {
                    Ok(url) => url,
                    Err(stopped) => return stopped,
                }
            }
        };
        let socket = match &url {
            Some(url) => timeout(OPEN_IN, open(bot, url)).await.ok().flatten(),
            None => None,
        };
        if let Some(socket) = socket {
            unopened = 0;
            if session.is_none() {
                identified = Some(Instant::now());
            }
            let was = session.as_ref().map(|session| session.seq);
            match talk(bot, socket, &mut session, hear).await {
                Next::Stop(stopped) => return stopped,
                Next::Fresh => session = None,
                Next::Resume => {}
            }
            // It brought something, so this is not one failure after the other.
            if session
                .as_ref()
                .is_some_and(|it| was.is_none_or(|was| it.seq > was))
            {
                backoff.reset();
            }
        } else {
            // A computer that wakes up has no network for a moment, and the session still knows
            // what was missed. But its address can also be gone.
            unopened += 1;
            if unopened == MAX_UNOPENED {
                session = None;
            }
        }
        log::info!("the connection to Discord ended and is made again");
        backoff.wait().await;
    }
}

/// Where a new session begins. `None` when Discord does not say it now.
async fn address(bot: &Inner) -> Result<Option<String>, Stopped> {
    #[derive(Deserialize)]
    struct Start {
        remaining: u64,
        reset_after: u64,
    }
    #[derive(Deserialize)]
    struct Gateway {
        url: String,
        session_start_limit: Start,
    }
    let Ok(answer) = bot.call(Method::GET, "/gateway/bot", None, ANSWER_IN).await else {
        return Ok(None);
    };
    if answer.status == 401 {
        return Err(Stopped::Unauthorized);
    }
    let Ok(gateway) = Gateway::deserialize(&answer.body) else {
        return Ok(None);
    };
    // Discord takes the token away from a bot that starts more sessions than this.
    if gateway.session_start_limit.remaining == 0 {
        log::warn!("Discord allows no new session of this bot for a while");
        sleep(Duration::from_millis(
            gateway.session_start_limit.reset_after,
        ))
        .await;
    }
    Ok(Some(gateway.url))
}

/// Through the client of the other requests, so that both take the same proxy.
async fn open(bot: &Inner, url: &str) -> Option<Socket> {
    let (scheme, rest) = url.split_once("://")?;
    let scheme = match scheme {
        "wss" => "https",
        // The token must not leave in the clear, except to where the requests go in the clear.
        "ws" if bot.api.starts_with("http://") => "http",
        _ => return None,
    };
    let mut url = url::Url::parse(&format!("{scheme}://{rest}")).ok()?;
    url.set_query(Some("v=10&encoding=json"));
    let key = generate_key();
    let request = bot.http.0.get(url).header(USER_AGENT, AGENT);
    let request = request
        .header(CONNECTION, "Upgrade")
        .header(UPGRADE, "websocket")
        .header(SEC_WEBSOCKET_VERSION, "13")
        .header(SEC_WEBSOCKET_KEY, &key);
    let answer = request.send().await.ok()?;
    let accept = answer.headers().get(SEC_WEBSOCKET_ACCEPT)?;
    if answer.status().as_u16() != 101 || accept != derive_accept_key(key.as_bytes()).as_str() {
        return None;
    }
    let stream = answer.upgrade().await.ok()?;
    Some(WebSocketStream::from_raw_socket(stream, Role::Client, None).await)
}

async fn say(socket: &mut Socket, op: u8, d: Value) -> bool {
    let text = json!({"op": op, "d": d}).to_string();
    let sent = timeout(ANSWER_IN, socket.send(Message::text(text))).await;
    matches!(sent, Ok(Ok(())))
}

async fn leave(socket: &mut Socket) {
    let frame = CloseFrame {
        code: CloseCode::from(RESUME_LATER),
        reason: Utf8Bytes::default(),
    };
    let _ = timeout(Duration::from_secs(1), socket.close(Some(frame))).await;
}

/// The next frame, or what follows when there is none.
async fn next(socket: &mut Socket) -> Result<Frame, Next> {
    loop {
        match socket.next().await {
            Some(Ok(Message::Text(text))) => {
                if let Ok(frame) = serde_json::from_str(&text) {
                    return Ok(frame);
                }
            }
            Some(Ok(Message::Close(frame))) => {
                return Err(closed(frame.map(|frame| frame.code.into())));
            }
            Some(Ok(
                Message::Binary(_) | Message::Ping(_) | Message::Pong(_) | Message::Frame(_),
            )) => {}
            Some(Err(_)) | None => return Err(Next::Resume),
        }
    }
}

fn closed(code: Option<u16>) -> Next {
    match code {
        Some(4004) => Next::Stop(Stopped::Unauthorized),
        Some(code @ 4010..=4014) => Next::Stop(Stopped::Closed(code)),
        Some(1000 | 4003 | 4005 | 4007 | 4008) => Next::Fresh,
        Some(_) | None => Next::Resume,
    }
}

async fn talk(
    bot: &Inner,
    mut socket: Socket,
    session: &mut Option<Session>,
    hear: &(dyn Fn(&Value) + Sync),
) -> Next {
    let every = match timeout(HELLO_IN, next(&mut socket)).await {
        Ok(Ok(frame)) if frame.op == HELLO => frame.d["heartbeat_interval"].as_u64(),
        Ok(Err(next)) => return next,
        Ok(Ok(_)) | Err(_) => None,
    };
    let Some(every) = every.filter(|every| *every > 0) else {
        return Next::Resume;
    };
    let every = Duration::from_millis(every);
    let is_said = match session {
        Some(Session { id, seq, .. }) => {
            let resume = json!({"token": bot.token, "session_id": id, "seq": seq});
            say(&mut socket, RESUME, resume).await
        }
        None => {
            let (os, name) = (std::env::consts::OS, env!("CARGO_PKG_NAME"));
            let identify = json!({
                "token": bot.token,
                "intents": DIRECT_MESSAGES,
                "properties": {"os": os, "browser": name, "device": name},
            });
            say(&mut socket, IDENTIFY, identify).await
        }
    };
    if !is_said {
        return Next::Resume;
    }
    // Many bots come back at the same time after a failure of Discord.
    let share = f64::from(getrandom::u32().unwrap_or_default()) / f64::from(u32::MAX);
    let mut beat_at = Instant::now() + every.mul_f64(share);
    let mut ready_by = Some(Instant::now() + READY_IN);
    let mut is_answered = true;
    loop {
        let frame = tokio::select! {
            frame = next(&mut socket) => frame,
            () = sleep_until(beat_at) => {
                // Nobody is there any more, although the connection looks open.
                if !is_answered || !beat(&mut socket, session.as_ref()).await {
                    leave(&mut socket).await;
                    return Next::Resume;
                }
                is_answered = false;
                beat_at = Instant::now() + every;
                continue;
            }
            () = sleep_until(ready_by.unwrap_or(beat_at)), if ready_by.is_some() => {
                leave(&mut socket).await;
                return Next::Fresh;
            }
        };
        let Frame { op, d, s, t } = match frame {
            Ok(frame) => frame,
            Err(next) => return next,
        };
        match op {
            DISPATCH => {
                ready_by = None;
                match t.as_deref() {
                    Some("READY") => {
                        let text = |name: &str| d[name].as_str().map(str::to_owned);
                        *session = text("session_id")
                            .zip(text("resume_gateway_url"))
                            .map(|(id, url)| Session { id, url, seq: 0 });
                    }
                    Some("MESSAGE_CREATE") => hear(&d),
                    _ => {}
                }
                if let (Some(session), Some(seq)) = (session.as_mut(), s) {
                    session.seq = session.seq.max(seq);
                }
            }
            HEARTBEAT => {
                if !beat(&mut socket, session.as_ref()).await {
                    return Next::Resume;
                }
            }
            HEARTBEAT_ACK => is_answered = true,
            RECONNECT => {
                leave(&mut socket).await;
                return Next::Resume;
            }
            INVALID_SESSION => {
                leave(&mut socket).await;
                return match d.as_bool() {
                    Some(true) => Next::Resume,
                    Some(false) | None => Next::Fresh,
                };
            }
            _ => {}
        }
    }
}

async fn beat(socket: &mut Socket, session: Option<&Session>) -> bool {
    say(socket, HEARTBEAT, json!(session.map(|session| session.seq))).await
}
