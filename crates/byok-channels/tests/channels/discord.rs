//! Discord, as a program on this computer that speaks its API and its gateway.

use crate::fake::{Fake, soon};
use crate::world::World;
use byok_bot_collaboration::messaging::Sent;
use byok_channels::{Discord, Http, Stopped};
use futures_util::{SinkExt as _, StreamExt as _};
use serde_json::{Value, json};
use tokio::net::TcpStream;
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::protocol::CloseFrame;

const HOUR: u64 = 3_600_000;

async fn world() -> World {
    let fake = Fake::new().await;
    fake.json(
        "/users/@me",
        200,
        json!({"id": "42", "username": "ada", "bot": true}),
    );
    let http = Http::new(None).unwrap();
    let bot = Discord::connect_at(&http, &fake.url, "secret")
        .await
        .unwrap();
    World::new(fake, bot.into()).await
}

/// One connection of the gateway, from the side of Discord.
struct Line {
    path: String,
    socket: WebSocketStream<TcpStream>,
}

impl World {
    /// Lets the bot begin a new session.
    fn open(&self) {
        let url = self.fake.url.replace("http://", "ws://");
        let limit = json!({"total": 1000, "remaining": 9, "reset_after": 0, "max_concurrency": 1});
        let gateway = json!({"url": url, "shards": 1, "session_start_limit": limit});
        self.fake.json("/gateway/bot", 200, gateway);
    }

    async fn line(&mut self, beat_ms: u64) -> Line {
        let (path, socket) = self.fake.socket().await;
        let mut line = Line { path, socket };
        line.say(json!({"op": 10, "d": {"heartbeat_interval": beat_ms}}))
            .await;
        line
    }

    fn ready(&self) -> Value {
        let url = format!("{}/resume", self.fake.url.replace("http://", "ws://"));
        let ready = json!({"session_id": "s1", "resume_gateway_url": url});
        json!({"op": 0, "t": "READY", "s": 1, "d": ready})
    }
}

impl Line {
    async fn say(&mut self, frame: Value) {
        self.socket
            .send(Message::text(frame.to_string()))
            .await
            .unwrap();
    }

    /// The next frame that is no heartbeat, or the code with which the bot closes.
    async fn hears(&mut self) -> Result<Value, u16> {
        loop {
            match soon(self.socket.next()).await.unwrap().unwrap() {
                Message::Text(text) => {
                    let frame: Value = serde_json::from_str(&text).unwrap();
                    if frame["op"] != 1 {
                        return Ok(frame);
                    }
                }
                Message::Close(frame) => return Err(frame.unwrap().code.into()),
                other => panic!("{other:?}"),
            }
        }
    }

    async fn close(mut self, code: u16) {
        let reason = "".into();
        let frame = CloseFrame {
            code: code.into(),
            reason,
        };
        self.socket.close(Some(frame)).await.unwrap();
    }
}

fn written(seq: u64, more: Value) -> Value {
    let mut message = json!({
        "id": "5", "channel_id": "70", "type": 0, "content": "Hello",
        "author": {"id": "7", "username": "eve"},
    });
    let more = more.as_object().unwrap().clone();
    message.as_object_mut().unwrap().extend(more);
    json!({"op": 0, "t": "MESSAGE_CREATE", "s": seq, "d": message})
}

#[tokio::test]
async fn a_session_goes_on_after_a_break() {
    let mut world = world().await;
    world.open();
    let listener = world.listen();
    let mut line = world.line(HOUR).await;
    let identify = line.hears().await.unwrap();
    // Direct messages only, which needs no permission of Discord.
    assert_eq!(
        (&identify["op"], &identify["d"]["intents"]),
        (&json!(2), &json!(4096))
    );
    line.say(world.ready()).await;
    line.say(written(2, json!({"id": "1", "guild_id": "3"})))
        .await;
    line.say(written(
        3,
        json!({"id": "2", "author": {"id": "42", "username": "ada", "bot": true}}),
    ))
    .await;
    line.say(written(4, json!({}))).await;
    let turn = world.turn().await;
    line.close(4000).await;

    let mut line = world.line(HOUR).await;
    assert!(line.path.starts_with("/resume?"), "{}", line.path);
    let resume = json!({"token": "secret", "session_id": "s1", "seq": 4});
    assert_eq!(line.hears().await.unwrap(), json!({"op": 6, "d": resume}));
    line.say(written(4, json!({}))).await;
    assert_eq!(world.turn().await, turn);
    let snapshot = json!({"message": {"content": "Forwarded words"}});
    let forwarded = json!({"id": "6", "content": "", "message_snapshots": [snapshot]});
    line.say(written(5, forwarded)).await;
    world.turn().await;

    world.fake.json("/messages", 200, json!({"id": "9"}));
    let read = world.answer("Good day @everyone").await;
    assert!(read.contains("Hello"), "{read}");
    let sent = world.fake.asked("/messages").await;
    assert_eq!(sent.path, "/channels/70/messages");
    assert_eq!(sent.body["content"], "Good day @everyone");
    assert_eq!(sent.body["allowed_mentions"], json!({"parse": []}));
    listener.abort();
}

#[tokio::test]
async fn a_dead_connection_is_left_and_a_lost_session_begins_again() {
    let mut world = world().await;
    world.open();
    let listener = world.listen();
    let mut line = world.line(100).await;
    line.hears().await.unwrap();
    line.say(world.ready()).await;
    // Nobody confirms a heartbeat. 1000 would end the session.
    assert_eq!(line.hears().await, Err(4200));

    let mut line = world.line(HOUR).await;
    assert_eq!(line.hears().await.unwrap()["op"], 6);
    world.open();
    line.say(json!({"op": 9, "d": false})).await;
    let mut line = world.line(HOUR).await;
    assert_eq!(line.hears().await.unwrap()["op"], 2);

    // The session timed out, which Discord says with this code.
    line.say(world.ready()).await;
    world.open();
    line.close(4009).await;
    let mut line = world.line(HOUR).await;
    assert_eq!(line.hears().await.unwrap()["op"], 2);
    listener.abort();
}

#[tokio::test]
async fn a_listener_ends_when_only_a_person_can_help() {
    for (code, stopped) in [(4004, Stopped::Unauthorized), (4014, Stopped::Closed(4014))] {
        let mut world = world().await;
        world.open();
        let listener = world.listen();
        let mut line = world.line(HOUR).await;
        line.hears().await.unwrap();
        line.close(code).await;
        assert_eq!(soon(listener).await.unwrap(), stopped);
    }
}

#[tokio::test]
async fn the_same_delivery_is_one_message_of_discord() {
    let mut world = world().await;
    let mut nonces = Vec::new();
    for delivery in ["a", "a", "b"] {
        world.fake.json("/messages", 200, json!({"id": "9"}));
        let sent = world
            .send_as(&crate::stage::tenant(), delivery, "text")
            .await;
        let message = "42/70/9".to_owned();
        assert_eq!(sent, Sent::Taken { message });
        let body = world.fake.asked("/messages").await.body;
        assert_eq!(body["enforce_nonce"], true);
        nonces.push(body["nonce"].as_str().unwrap().to_owned());
    }
    assert!(nonces[0] == nonces[1] && nonces[1] != nonces[2] && nonces[0].len() <= 25);

    let busy = json!({"message": "slow down", "retry_after": 0.5, "global": false});
    world.fake.json("/messages", 429, busy);
    let Sent::Refused { again, .. } = world.send("text").await else {
        panic!()
    };
    assert_eq!(again, Some(501));
    world.fake.json(
        "/messages",
        403,
        json!({"code": 50007, "message": "Cannot send"}),
    );
    let Sent::Refused { code, again, .. } = world.send("text").await else {
        panic!()
    };
    assert_eq!((&*code, again), ("50007", None));
}
