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

#[tokio::test]
#[ignore = "requires Node 24"]
async fn rich_delivery_stays_on_the_approved_room_and_never_replays_partial_output() {
    use base16ct::lower::encode_string;
    use byok_bot_collaboration::{
        messaging::{Content, Outgoing, Platform, Sent, To, Token},
        rules::Coalesce,
    };
    use byok_channels::{
        Channels, Inbox, Refusal, Words,
        chat::{App, Event, Media, Presentation},
    };
    use fake::{Plain, Product, soon};
    use std::{path::PathBuf, sync::Arc};

    struct Reports {
        target: String,
        updates: tokio::sync::watch::Receiver<String>,
    }
    impl Words for Reports {
        fn content(&self, content: &Content) -> String {
            Plain.content(content)
        }
        fn refused(&self, why: &Refusal) -> String {
            Plain.refused(why)
        }
        fn presentation(&self, _: &byok_kernel::TenantId, delivery: &str) -> Presentation {
            let media = match delivery {
                "live" => Media::Live(self.updates.clone()),
                "long" => return Presentation::Text,
                "denied" => return Presentation::Denied,
                _ => Media::File {
                    name: if delivery == "path" {
                        "../x"
                    } else {
                        "plot.png"
                    }
                    .into(),
                    bytes: vec![7; if delivery == "big" { 5 } else { 4 }],
                },
            };
            Presentation::Approved {
                tenant: stage::tenant(),
                delivery: delivery.into(),
                platform: "telegram".into(),
                target: self.target.clone(),
                media,
            }
        }
    }
    let target = format!(
        "chat/626f74/{}",
        encode_string(br#"{"kind":"group","platformId":"room"}"#)
    );
    let (tx, updates) = tokio::sync::watch::channel("1".to_owned());
    let channels = Arc::new(Channels::new(Arc::new(Reports {
        target: target.clone(),
        updates,
    })));
    let stage = stage::Stage::with(channels.clone(), world::NOW).await;
    let (desk, _) = Product::new();
    let inbox = Inbox {
        messaging: stage.messaging(),
        turns: stage.host(),
        coalesce: Coalesce::new(10000, 8, 1024, 32768).unwrap(),
        desk,
        environment: Arc::new(stage.clock.clone()),
    };
    let dir = tempfile::tempdir().unwrap();
    let script = dir.path().join("adapter.mjs");
    std::fs::write(
        &script,
        r#"
import {createInterface} from "node:readline";
import {readFileSync} from "node:fs";
import assert from "node:assert/strict";
import {pathToFileURL} from "node:url";
const {session} = await import(pathToFileURL(process.cwd()+"/bridge/session.mjs"));
const emit=(kind,data)=>console.log(JSON.stringify({kind,data}));
const adapter={platform:"telegram",connect:async()=>({
  bot:{id:"bot"},capabilities:()=>({maxTextLength:4,fileUpload:true,maxFileBytes:4}),
  async send({chat,text,files}) {
    assert.equal(chat.platformId,"room");
    if (files) {
      assert.equal(files[0].name,"plot.png");
      assert.deepEqual([...readFileSync(files[0].path)],[7,7,7,7]);
      emit("answer",files[0].path);
      if (text==="part") return {kind:"failed",code:"rate_limited",textSent:{platformId:"x"}};
      if (text==="drop") return {kind:"sent",platformId:"x",degraded:["files_dropped"]};
    } else emit("answer",text);
    return text==="end"?{kind:"failed",code:"rate_limited"}:{kind:"sent",platformId:"x"};
  },
  async startLive(chat,{initial,replyTo}) {
    assert.equal(chat.platformId,"room"); assert.equal(replyTo,"m");
    emit("answer",initial);
    return { update:async text=>emit("answer",text),finish:async text=>{
      emit("answer",text);return {kind:"sent",platformId:"final"};
    }};
  }
})};
const {command}=session(adapter,emit);
await command({kind:"start",data:{saved:{platform:"telegram",ownerId:"owner"}}});
for await(const line of createInterface({input:process.stdin})) await command(JSON.parse(line));
"#,
    )
    .unwrap();
    let output = std::process::Command::new("node")
        .args(["-p", "process.execPath"])
        .output()
        .unwrap();
    let node = PathBuf::from(String::from_utf8(output.stdout).unwrap().trim());
    let mut chat = channels
        .open(&node, &script, App::Telegram, stage::tenant(), inbox)
        .unwrap();
    assert!(matches!(soon(chat.next()).await, Some(Event::Guide(_))));
    assert!(matches!(soon(chat.next()).await, Some(Event::Ready(_))));
    assert!(matches!(soon(chat.next()).await, Some(Event::Owner(_))));
    let send = |id: &'static str, text: &'static str, address: String| {
        let channels = channels.clone();
        async move {
            channels
                .send(Outgoing {
                    tenant: &stage::tenant(),
                    delivery: id,
                    platform: "telegram",
                    to: To::Reply {
                        message: &format!("{address}/6d"),
                        token: &Token(address),
                    },
                    content: &Content::Answer { text: text.into() },
                })
                .await
        }
    };
    for id in ["denied", "big", "path", "other"] {
        let room = if id == "other" {
            target.replace("726f6f6d", "726f6f32")
        } else {
            target.clone()
        };
        assert!(matches!(
            soon(send(id, "x", room)).await,
            Sent::Refused { .. }
        ));
    }
    for text in ["ok", "part", "drop"] {
        let result = soon(send(text, text, target.clone())).await;
        if text == "ok" {
            assert!(matches!(result, Sent::Taken { .. }));
        } else {
            assert!(matches!(result, Sent::Unknown { .. }));
        }
        let Some(Event::Answer(path)) = soon(chat.next()).await else {
            panic!()
        };
        assert!(!std::path::Path::new(path.as_str().unwrap()).exists());
    }
    assert!(matches!(
        soon(send("long", "🙂🙂end", target.clone())).await,
        Sent::Unknown { .. }
    ));
    for part in ["🙂🙂", "end"] {
        assert!(matches!(soon(chat.next()).await,Some(Event::Answer(value)) if value==part));
    }
    let result = tokio::spawn(send("live", "done", target));
    assert!(matches!(soon(chat.next()).await,Some(Event::Answer(value)) if value=="1"));
    tx.send("2".into()).unwrap();
    assert!(matches!(soon(chat.next()).await,Some(Event::Answer(value)) if value=="2"));
    drop(tx);
    assert!(matches!(soon(chat.next()).await,Some(Event::Answer(value)) if value=="done"));
    assert!(matches!(soon(result).await.unwrap(), Sent::Taken { .. }));
    soon(chat.close()).await.unwrap();
}
