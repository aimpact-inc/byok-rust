//! Telegram, as a program on this computer that speaks its Bot API.

use crate::fake::{Fake, Say, soon};
use crate::world::World;
use byok_bot_collaboration::messaging::Sent;
use byok_bot_collaboration::rules::Authority;
use byok_channels::{ConnectError, Http, Stopped, Telegram};
use byok_kernel::TenantId;
use serde_json::{Value, json};

const TOKEN: &str = "42:secret";

async fn world() -> World {
    let mut fake = Fake::new().await;
    let me = json!({"id": 42, "is_bot": true, "first_name": "Ada", "username": "ada_bot"});
    fake.json("/getMe", 200, json!({"ok": true, "result": me}));
    let http = Http::new(None).unwrap();
    let bot = Telegram::connect_at(&http, &fake.url, TOKEN).await.unwrap();
    assert_eq!(fake.asked("/getMe").await.path, "/bot42:secret/getMe");
    World::new(fake, bot.into()).await
}

/// From the owner, in the chat of the two.
fn update(id: i64, more: Value) -> Value {
    let mut message = json!({
        "message_id": id, "date": 1,
        "from": {"id": 7, "is_bot": false, "first_name": "Eve"},
        "chat": {"id": 70, "type": "private"},
    });
    let more = more.as_object().unwrap().clone();
    message.as_object_mut().unwrap().extend(more);
    json!({"update_id": 100 + id, "message": message})
}

fn updates(all: &[Value]) -> Value {
    json!({"ok": true, "result": all})
}

fn taken(id: i64) -> Value {
    json!({"ok": true, "result": {"message_id": id}})
}

#[tokio::test]
async fn a_message_of_the_owner_gets_one_answer() {
    let mut world = world().await;
    let hello = update(5, json!({"text": "Hello"}));
    world
        .fake
        .json("/getUpdates", 200, updates(std::slice::from_ref(&hello)));
    // A process that died before it said so gets it again.
    world.fake.json("/getUpdates", 200, updates(&[hello]));
    let listener = world.listen();
    let turn = world.turn().await;
    assert_eq!(world.turn().await, turn);
    let mut offsets = Vec::new();
    for _ in 0..3 {
        offsets.push(world.fake.asked("/getUpdates").await.body["offset"].clone());
    }
    assert_eq!(offsets, [Value::Null, json!(106), json!(106)]);

    world.fake.json("/sendMessage", 200, taken(6));
    world.answer("Good day").await;
    let sent = world.fake.asked("/sendMessage").await.body;
    assert_eq!(
        (
            &sent["chat_id"],
            &sent["text"],
            &sent["reply_parameters"]["message_id"]
        ),
        (&json!("70"), &json!("Good day"), &json!(5))
    );
    assert!(!world.fake.is_asked());
    listener.abort();
}

#[tokio::test]
async fn an_update_is_confirmed_only_when_the_host_has_it() {
    let mut world = world().await;
    *world.product.failures.lock().unwrap() = 1;
    let hello = update(5, json!({"text": "Hello"}));
    world.fake.json("/getUpdates", 200, updates(&[hello]));
    let listener = world.listen();
    world.fake.asked("/getUpdates").await;
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    assert!(!world.fake.is_asked());
    world.turn().await;
    let next = world.fake.asked("/getUpdates").await;
    assert_eq!(next.body["offset"], json!(106));
    listener.abort();
}

#[tokio::test]
async fn only_the_own_words_of_a_known_person_are_a_request() {
    let mut world = world().await;
    let stranger = json!({"id": 8, "is_bot": false, "first_name": "Mallory"});
    world.fake.json(
        "/getUpdates",
        200,
        updates(&[
            json!({"update_id": 100, "message": {"new": "form"}}),
            update(
                1,
                json!({"text": "In a group", "chat": {"id": -5, "type": "group"}}),
            ),
            update(2, json!({"text": "A stranger", "from": stranger})),
            update(
                3,
                json!({"text": "Forwarded words", "forward_origin": {"type": "user"}}),
            ),
            update(4, json!({"text": "Picked words", "via_bot": {"id": 9}})),
            update(
                5,
                json!({
                    "text": "What is this?",
                    "reply_to_message": {"message_id": 1, "text": "The whole message"},
                    "quote": {"text": "Quoted words"},
                }),
            ),
        ]),
    );
    let listener = world.listen();
    let first = world.turn().await;
    for _ in 0..2 {
        world.turn().await;
    }
    let turn = world.stage.turn(&first).await;
    // Nobody asked for what stands in it, so it can cause no action.
    assert_eq!(turn.authority, Authority::Outside);
    let mut read = String::new();
    while !read.contains("What is this?") {
        for work in world.stage.work().await {
            read.push_str(&work.text);
            world.stage.claim(&work).await;
            world.stage.complete(&work, "Yes").await;
        }
    }
    assert!(
        read.contains("Quoted words") && read.contains("Picked words"),
        "{read}"
    );
    assert!(
        !read.contains("In a group") && !read.contains("A stranger"),
        "{read}"
    );
    let strangers = world.product.strangers.lock().unwrap().clone();
    assert_eq!(strangers.len(), 1);
    assert_eq!((&*strangers[0].user, &*strangers[0].name), ("8", "Mallory"));
    listener.abort();
}

#[tokio::test]
async fn an_outcome_is_certain_or_said_to_be_unknown() {
    let world = world().await;
    let refused = |code: &str, words: &str, again| Sent::Refused {
        code: code.into(),
        words: words.into(),
        again,
    };
    let fail = |status, more: Value| {
        let mut body = json!({"ok": false, "error_code": status, "description": "Bad"});
        body.as_object_mut()
            .unwrap()
            .extend(more.as_object().unwrap().clone());
        world.fake.json("/sendMessage", status, body);
    };
    fail(429, json!({"parameters": {"retry_after": 3}}));
    assert_eq!(world.send("a").await, refused("429", "Busy", Some(3001)));
    fail(403, json!({}));
    assert_eq!(world.send("a").await, refused("403", "Blocked", None));
    fail(400, json!({}));
    assert_eq!(
        world.send("a").await,
        refused("400", "Other(\"Bad\")", None)
    );
    fail(502, json!({}));
    assert!(matches!(world.send("a").await, Sent::Unknown { .. }));

    world.fake.say("/sendMessage", Say::Break);
    let Sent::Unknown { why } = world.send("a").await else {
        panic!()
    };
    assert!(!why.contains("secret"), "{why}");

    let other = TenantId::new("other").unwrap();
    let sent = world.send_as(&other, "delivery", "a").await;
    assert_eq!(sent, refused("not_connected", "NotConnected", None));
}

#[tokio::test]
async fn a_long_text_arrives_in_parts() {
    let mut world = world().await;
    let (one, two) = ("😀 ".repeat(1300), "b".repeat(4000));
    let text = format!("{one}\n{two}");
    world.fake.json("/sendMessage", 200, taken(6));
    // A short pause between the parts is no reason to give up.
    let busy = json!({"ok": false, "parameters": {"retry_after": 0}});
    world.fake.json("/sendMessage", 429, busy);
    world.fake.json("/sendMessage", 200, taken(7));
    let message = "42/70/6".to_owned();
    assert_eq!(world.send(&text).await, Sent::Taken { message });
    let mut parts = Vec::new();
    for _ in 0..3 {
        parts.push(world.fake.asked("/sendMessage").await.body["text"].clone());
    }
    assert_eq!(parts, [one.trim_end(), &two, &two]);

    // The first part is there, so nobody may send all of it again.
    world.fake.json("/sendMessage", 200, taken(8));
    world.fake.json("/sendMessage", 400, json!({"ok": false}));
    assert!(matches!(world.send(&text).await, Sent::Unknown { .. }));
}

#[tokio::test]
async fn a_platform_that_nobody_reaches_certainly_took_nothing() {
    let mut fake = Fake::new().await;
    fake.json(
        "/getMe",
        200,
        json!({"ok": true, "result": {"id": 42, "first_name": "Ada"}}),
    );
    let http = Http::new(None).unwrap();
    let (closed, port) = {
        let front = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        (front.local_addr().unwrap(), front)
    };
    // It answers once, and is gone after that.
    let backend = fake.url.trim_start_matches("http://").to_owned();
    let once = tokio::spawn(async move {
        let (mut from, _) = port.accept().await.unwrap();
        drop(port);
        let mut to = tokio::net::TcpStream::connect(backend).await.unwrap();
        let _ = tokio::io::copy_bidirectional(&mut from, &mut to).await;
    });
    let api = format!("http://{closed}");
    let bot = Telegram::connect_at(&http, &api, TOKEN).await.unwrap();
    fake.asked("/getMe").await;
    once.await.unwrap();
    let world = World::new(fake, bot.into()).await;
    let sent = world.send("a").await;
    let Sent::Refused { code, again, .. } = sent else {
        panic!("{sent:?}")
    };
    assert_eq!((&*code, again), ("unreachable", Some(5_000)));
}

#[tokio::test]
async fn a_listener_ends_when_only_a_person_can_help() {
    let revoked = world().await;
    let no = json!({"ok": false});
    revoked.fake.json("/getUpdates", 401, no.clone());
    assert_eq!(soon(revoked.listen()).await.unwrap(), Stopped::Unauthorized);
    revoked.fake.json("/getMe", 401, no.clone());
    let http = Http::new(None).unwrap();
    let again = Telegram::connect_at(&http, &revoked.fake.url, TOKEN).await;
    assert_eq!(again.unwrap_err(), ConnectError::Unauthorized);

    let shared = world().await;
    for _ in 0..4 {
        shared.fake.json("/getUpdates", 409, no.clone());
    }
    assert_eq!(soon(shared.listen()).await.unwrap(), Stopped::TakenOver);
}
