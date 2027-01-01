//! Each platform as a program on this computer that speaks its protocol, and a real Host behind.
#![allow(clippy::unwrap_used, clippy::wildcard_enum_match_arm)]

mod discord;
mod fake;
#[path = "../../../byok-store/tests/contract/register.rs"]
mod register;
#[path = "../../../byok-bot-collaboration/tests/support/stage.rs"]
mod stage;
#[path = "../../../byok-bot-collaboration/tests/support/mod.rs"]
mod support;
mod telegram;
mod world;

#[tokio::test]
#[ignore = "requires Node 24 and the installed channel adapters"]
async fn local_chat_round_trip() {
    use byok_bot_collaboration::{messaging::Heard, rules::Coalesce};
    use byok_channels::{
        Channels, Inbox,
        chat::{App, Event},
    };
    use fake::{Plain, Product, soon};
    use std::{path::PathBuf, sync::Arc};
    let channels = Arc::new(Channels::new(Arc::new(Plain)));
    let mut stage = stage::Stage::with(channels.clone(), world::NOW).await;
    let (desk, mut heard) = Product::new();
    let inbox = Inbox {
        messaging: stage.messaging(),
        turns: stage.host(),
        coalesce: Coalesce::new(10_000, 8, 1024, 32_768).unwrap(),
        desk,
        environment: Arc::new(stage.clock.clone()),
    };
    let (node, bridge) = if let Some(root) = std::env::var_os("BYOK_TEST_CHANNEL_BUNDLE") {
        let root = PathBuf::from(root);
        (
            root.join(if cfg!(windows) { "node.exe" } else { "node" }),
            root.join("main.mjs"),
        )
    } else {
        let output = std::process::Command::new("node")
            .args(["-p", "process.execPath"])
            .output()
            .unwrap();
        assert!(output.status.success());
        (
            PathBuf::from(String::from_utf8(output.stdout).unwrap().trim()),
            PathBuf::from("bridge/main.mjs"),
        )
    };
    let open = |app| {
        channels
            .open(&node, &bridge, app, stage::tenant(), inbox.clone())
            .unwrap()
    };
    for app in App::ALL {
        let mut connection = open(app);
        let guide = soon(connection.next()).await;
        if app.supported() {
            assert!(matches!(guide, Some(Event::Guide(_))), "{app:?}");
        } else {
            assert!(matches!(guide, Some(Event::Failed(reason)) if reason == "unsupported"));
        }
        soon(connection.close()).await.unwrap();
    }
    let mut chat = open(App::Local);
    assert!(matches!(soon(chat.next()).await, Some(Event::Guide(_))));
    chat.start("bot/甲", None).await.unwrap();
    assert!(matches!(soon(chat.next()).await, Some(Event::Ready(_))));
    assert!(matches!(soon(chat.next()).await,Some(Event::Owner(id)) if id=="owner"));
    chat.post("hello").await.unwrap();
    assert!(matches!(soon(heard.recv()).await, Some(Ok(Heard::Turn(_)))));
    let work = stage.work().await.remove(0);
    assert!(work.text.ends_with("# Message of the owner\nhello"));
    stage.claim(&work).await;
    stage.complete(&work, "world").await;
    let messaging = stage.messaging();
    for due in messaging.due().await.unwrap() {
        soon(messaging.send(&due)).await.unwrap();
    }
    assert!(
        matches!(soon(chat.next()).await,Some(Event::Answer(message)) if message["text"]=="world" && message["chat"]["platformId"]=="owner")
    );
    let main = ("bot/甲".to_owned(), "Main Bot".to_owned());
    let second = ("other".to_owned(), "Research".to_owned());
    let third = ("third".to_owned(), "Notes".to_owned());
    for (command, target, current, roster, expected) in [
        (
            "/switch",
            None,
            "bot/甲",
            vec![main.clone(), second.clone()],
            "2. Research",
        ),
        // A changed order cannot redirect the number the user just saw.
        (
            "/switch 2",
            Some("other"),
            "other",
            vec![main.clone(), third.clone(), second.clone()],
            "已切换到 Research",
        ),
        // The same displayed list remains valid for switching back.
        (
            "/switch 1",
            Some("bot/甲"),
            "bot/甲",
            vec![main.clone(), second.clone()],
            "已切换到 Main Bot",
        ),
        (
            "/switch 0",
            None,
            "bot/甲",
            vec![main.clone(), second.clone()],
            "未切换",
        ),
        // The product rejected a stale binding and kept the previous Bot.
        (
            "/switch 2",
            Some("other"),
            "bot/甲",
            vec![main.clone(), third.clone()],
            "未切换",
        ),
    ] {
        chat.post(command).await.unwrap();
        let Some(Event::Switch(request)) = soon(chat.next()).await else {
            panic!("the command must be handled before the model");
        };
        assert_eq!(request.target(), target);
        request.respond(current, roster);
        let Some(Event::Answer(answer)) = soon(chat.next()).await else {
            panic!("missing reply");
        };
        assert!(answer["text"].as_str().unwrap().contains(expected));
    }
    assert!(heard.try_recv().is_err());
    soon(chat.close()).await.unwrap();
    let mut again = open(App::Local);
    again.start("bot/甲", None).await.unwrap();
    assert!(matches!(soon(again.next()).await, Some(Event::Guide(_))));
    assert!(matches!(soon(again.next()).await, Some(Event::Ready(_))));
    assert!(matches!(soon(again.next()).await, Some(Event::Owner(_))));
    again.post("/switch 2").await.unwrap();
    let Some(Event::Switch(request)) = soon(again.next()).await else {
        panic!("missing command");
    };
    assert_eq!(request.target(), None);
    // Closing must interrupt a request even if its product has not replied.
    soon(again.close()).await.unwrap();

    // A provider rejects the list and then the owner tries a number. Do not
    // authorize a Bot from the unseen list, even when the transport stays open.
    let dir = tempfile::tempdir().unwrap();
    let refused = dir.path().join("refused.mjs");
    std::fs::write(
        &refused,
        r#"
import {createInterface} from 'node:readline';
const emit=(kind,data)=>console.log(JSON.stringify({kind,data}));
const post=(id,text)=>emit("message",{id,chat:{kind:"dm",platformId:"owner"},
    user:"owner",name:"",forwarded:false,text});
emit("ready",{bot:{id:"bot"},capabilities:{maxTextLength:1000}});
post("first","/switch");
for await (const line of createInterface({input:process.stdin})) {
  if (JSON.parse(line).kind==="send") {
    emit("sent",{kind:"failed",code:"rate_limited"});
    post("second","/switch 2");
  }
}
"#,
    )
    .unwrap();
    let mut denied = channels
        .open(&node, &refused, App::Local, stage::tenant(), inbox)
        .unwrap();
    assert!(matches!(soon(denied.next()).await, Some(Event::Ready(_))));
    let Some(Event::Switch(list)) = soon(denied.next()).await else {
        panic!("missing menu request");
    };
    list.respond("bot/甲", vec![main, second]);
    let Some(Event::Switch(choice)) = soon(denied.next()).await else {
        panic!("missing choice");
    };
    assert_eq!(choice.target(), None);
    soon(denied.close()).await.unwrap();
}
