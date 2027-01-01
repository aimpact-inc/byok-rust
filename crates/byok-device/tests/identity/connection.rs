//! The requests of the mailbox, and what it hears about every answer.

use crate::device::Device;
use crate::host::{Host, PRODUCT};
use byok_device::connection::{HttpTransport, Introduction, remove_files};
use byok_device::identity::{Identity, stored};
use byok_device::mailbox::{Connection, Halt, Lost, Transport};
use byok_device::profiles::Profiles;
use byok_device::tasks::TaskOutbox;
use byok_store::SqliteMailbox;
use byok_wire::v10::conn::Inventory;
use byok_wire::v10::http::{Entry, EventsPollQuery, MessagesSendRequest};
use byok_wire::v10::{Count, List};
use serde_json::{Value, json};
use std::fs;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

fn introduction() -> Introduction {
    Introduction {
        capabilities: List::new(vec![]).unwrap(),
        client_version: None,
        harnesses: Inventory::new(vec![]).unwrap(),
        brain_unavailable: None,
        configured_toolsets: None,
    }
}

pub fn transport(identity: &Arc<Identity>) -> HttpTransport {
    HttpTransport::new(identity.clone(), introduction()).unwrap()
}

/// An outbox without a connection. `directory` keeps its mailbox.
pub async fn outbox(
    transport: &HttpTransport,
    directory: &Path,
    profiles: Arc<Profiles>,
) -> Arc<TaskOutbox> {
    let store = SqliteMailbox::open(&directory.join("mailbox")).unwrap();
    let (post, _) = Connection::open(Arc::new(store)).await.unwrap();
    Arc::new(TaskOutbox::new(post, transport.speaker(), None, profiles))
}

fn count(seq: i64) -> Count {
    Count::new(seq).unwrap()
}

fn query() -> EventsPollQuery {
    EventsPollQuery {
        cursor: Some(count(7)),
        after_seq: Some(count(9)),
    }
}

fn message() -> MessagesSendRequest {
    let text = r#"{"v":10,"id":"00000000-0000-4000-8000-000000000001"}"#;
    MessagesSendRequest::new(vec![Entry::new(text).unwrap()]).unwrap()
}

/// `refused`, `halted`, or `later` with the pause in seconds.
fn kind(lost: &Lost) -> String {
    match lost {
        Lost::Refused(_) => "refused".to_owned(),
        Lost::Halt(halt) => format!("{halt:?}"),
        Lost::Unavailable { retry_after, .. } => {
            let pause = retry_after.map_or(0, |pause| pause.as_secs());
            format!("later {pause}")
        }
    }
}

fn error(code: &str) -> String {
    json!({ "error": code }).to_string()
}

pub async fn paired(host: &Host, device: &Device) -> Arc<Identity> {
    let identity = Arc::new(device.open(&host.url));
    identity.pair(&host.code()).await.unwrap();
    identity
}

#[tokio::test]
async fn every_answer_of_the_host_has_one_meaning() {
    let (host, device) = (Host::start(), Device::new());
    let transport = transport(&paired(&host, &device).await);
    host.state().headers = "retry-after: 7\r\n".to_owned();

    let page =
        r#"{"events":[],"cursor":9,"ingress":{"activityMaxEvents":50,"activityMaxBytes":65536}}"#;
    let outcomes = r#"{"accepted":0,"outcomes":[]}"#;
    host.state().forced = vec![(200, page.to_owned()), (200, outcomes.to_owned())];
    assert_eq!(transport.events(query()).await.unwrap().cursor.get(), 9);
    let (first, bearer) = host.state().last.clone();
    assert_eq!(first, "GET /byok/events?cursor=7&afterSeq=9 HTTP/1.1\r\n");
    assert_eq!(bearer, "Bearer secret-token-0");
    transport.messages(&message()).await.unwrap();
    assert_eq!(host.state().last.0, "POST /byok/messages HTTP/1.1\r\n");

    // The status, the body, and what a hello hears when it hears something else.
    let hello_refused = "HelloRefused";
    for (status, body, expected, hello) in [
        (409, error("storage_entitlement_missing"), "later 7", None),
        (429, error("rate limit exceeded"), "later 7", None),
        (507, error("storage_quota_exceeded"), "later 7", None),
        (503, "<html>".to_owned(), "later 7", None),
        (302, String::new(), "later 7", None),
        (
            409,
            json!({ "error": "cursor_too_old", "recoverableFrom": 12 }).to_string(),
            "CursorTooOld",
            None,
        ),
        (409, error("cursor_too_old"), "refused", None),
        // The page of a gateway, longer than any answer to a report.
        (502, "x".repeat(300 * 1024), "later 7", None),
        (
            409,
            error("cursor exceeds delivered watermark"),
            "refused",
            None,
        ),
        (
            400,
            error("invalid message batch"),
            "refused",
            Some(hello_refused),
        ),
        (404, String::new(), "refused", None),
        (403, "<html>".to_owned(), "refused", None),
        (413, error("request body too large"), "refused", None),
        (500, error("internal error"), "refused", None),
        // A server that does not speak the protocol.
        (200, "<html>".to_owned(), "refused", None),
    ] {
        host.state().forced = vec![(status, body); 3];
        let poll = transport.events(query()).await.unwrap_err();
        assert_eq!(kind(&poll), expected, "poll {status}");
        let report = transport.messages(&message()).await.unwrap_err();
        assert_eq!(kind(&report), expected, "report {status}");
        let heard = kind(&transport.connect(count(0)).await.unwrap_err());
        let hello = hello.unwrap_or(expected);
        assert!(heard.starts_with(hello), "hello {status}: {heard}");
    }
    // The refusal says what the Host said.
    host.state().forced = vec![(409, error("cursor exceeds delivered watermark"))];
    let refused = transport.events(query()).await.unwrap_err();
    assert!(format!("{refused:?}").contains("409 cursor exceeds"));
}

#[tokio::test]
async fn a_pause_can_also_be_a_date() {
    let (host, device) = (Host::start(), Device::new());
    let transport = transport(&paired(&host, &device).await);
    for (header, expected) in [
        ("Fri, 31 Dec 9999 23:59:59 GMT", true),
        ("Sun, 06 Nov 1994 08:49:37 GMT", false),
        ("soon", false),
    ] {
        host.state().headers = format!("retry-after: {header}\r\n");
        host.state().forced = vec![(429, String::new())];
        let lost = transport.events(query()).await.unwrap_err();
        let Lost::Unavailable { retry_after, .. } = lost else {
            panic!("{lost:?}")
        };
        let pause = retry_after.unwrap_or_default();
        assert_eq!(pause > Duration::from_secs(1), expected, "{header}");
    }
}

#[tokio::test]
async fn the_hello_names_the_device_and_a_host_can_refuse_it() {
    let (host, device) = (Host::start(), Device::new());
    let identity = paired(&host, &device).await;
    let transport = transport(&identity);
    // The Host of this test puts the id of the message in place of `ID`.
    let answer = |id: &str, outcome: Value, limits: Value| {
        let mut answer = json!({ "accepted": 0, "outcomes": [outcome] });
        answer["outcomes"][0]["id"] = json!(id);
        if !limits.is_null() {
            answer["ingress"] = limits;
        }
        (200, answer.to_string())
    };
    let accepted = json!({ "outcome": "accepted" });
    let limits = json!({ "activityMaxEvents": 5, "activityMaxBytes": 1000 });
    let another = "00000000-0000-4000-8000-000000000001";
    host.state().forced = vec![
        answer(another, accepted.clone(), limits.clone()),
        answer("ID", accepted.clone(), Value::Null),
        answer("ID", accepted, limits),
        answer(
            "ID",
            json!({ "outcome": "rejected", "reason": "protocol_version_unsupported" }),
            Value::Null,
        ),
    ];
    let speaker = transport.speaker();
    for _ in 0..2 {
        let lost = transport.connect(count(5)).await.unwrap_err();
        assert_eq!(kind(&lost), "refused");
        assert!(speaker.ingress.borrow().is_none());
    }
    transport.connect(count(5)).await.unwrap();
    let limits = speaker.ingress.borrow().clone().unwrap();
    assert_eq!(limits.activity_max_events.get(), 5);
    let hello = host.state().body["messages"][0].clone();
    assert_eq!(hello["type"], "conn.hello");
    let id = identity.installation().unwrap().device_id;
    let expected = json!({
        "protocolVersions": [10],
        "capabilities": [],
        "deviceId": id.as_str(),
        "productId": PRODUCT,
        "harnesses": [],
        "cursor": 5,
    });
    assert_eq!(hello["payload"], expected);

    let refused = Halt::HelloRefused("protocol_version_unsupported".to_owned());
    let heard = transport.connect(count(5)).await;
    assert_eq!(heard, Err(Lost::Halt(refused)));
}

#[tokio::test]
async fn a_changed_introduction_ends_the_poll_and_is_in_the_next_hello() {
    let (host, device) = (Host::start(), Device::new());
    let transport = transport(&paired(&host, &device).await);
    host.state().holds = true;
    let (_, lost) = tokio::join!(
        async {
            // The Host has the poll, and holds it.
            while !host.state().last.0.starts_with("GET /byok/events") {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            let changed = Introduction {
                capabilities: List::new(vec!["agent-home-contract".to_owned()]).unwrap(),
                ..introduction()
            };
            transport.introduce(changed);
        },
        transport.events(query())
    );
    assert_eq!(kind(&lost.unwrap_err()), "later 0");
    host.state().forced = vec![(200, String::new())];
    transport.connect(count(0)).await.unwrap_err();
    let hello = host.state().body["messages"][0]["payload"].clone();
    assert_eq!(hello["capabilities"], json!(["agent-home-contract"]));
}

#[tokio::test]
async fn a_refused_token_is_renewed_once_and_a_revocation_ends_everything() {
    let (host, device) = (Host::start(), Device::new());
    let identity = paired(&host, &device).await;
    let transport = transport(&identity);
    let page =
        r#"{"events":[],"cursor":9,"ingress":{"activityMaxEvents":50,"activityMaxBytes":65536}}"#;

    // The Host answers with its own renewal between the two.
    host.state().unauthorized = 1;
    host.state().page = Some(page.to_owned());
    transport.events(query()).await.unwrap();
    assert_eq!(host.state().last.1, "Bearer secret-token-1");

    // Something in between refuses every token. That is no revocation.
    host.state().unauthorized = 2;
    let lost = transport.events(query()).await.unwrap_err();
    assert_eq!(kind(&lost), "later 0");
    transport.events(query()).await.unwrap();

    host.state().devices.clear();
    host.state().unauthorized = 1;
    let revoked = Err(Lost::Halt(Halt::Revoked));
    assert_eq!(transport.connect(count(0)).await, revoked);
    let requests = host.state().requests;
    assert_eq!(transport.connect(count(0)).await, revoked);
    assert_eq!(host.state().requests, requests, "it asks nobody any more");
}

#[tokio::test]
async fn an_installation_is_not_used_at_another_host_or_after_another_pairing() {
    let (host, other, device) = (Host::start(), Host::start(), Device::new());
    let identity = paired(&host, &device).await;
    let first = transport(&identity);
    let file = first.mailbox_file();
    let root = device.root();
    let before = stored(&root, &device.secrets()).unwrap().paired.unwrap();

    identity.pair(&host.code()).await.unwrap();
    let requests = host.state().requests;
    let lost = first.connect(count(0)).await.unwrap_err();
    assert!(matches!(lost, Lost::Halt(Halt::Identity(_))), "{lost:?}");
    assert_eq!(host.state().requests, requests);
    let second = transport(&identity);
    assert_ne!(second.mailbox_file(), file);
    let directory = tempfile::tempdir().unwrap();
    let put = |name: &str| fs::write(directory.path().join(name), "").unwrap();
    let old = [
        first.mailbox_file(),
        first.journal_file(),
        first.profiles_file(),
    ];
    old.iter().for_each(|name| put(name));
    old.iter().for_each(|name| put(&format!("{name}-wal")));
    let mut kept = [
        second.mailbox_file(),
        second.journal_file(),
        second.profiles_file(),
        second.mailbox_file() + "-shm",
        "mailbox-notes.sqlite".to_owned(),
    ];
    kept.iter().for_each(|name| put(name));
    remove_files(directory.path(), &before).unwrap();
    let files = fs::read_dir(directory.path()).unwrap();
    let mut left: Vec<_> = files
        .map(|file| file.unwrap().file_name().into_string().unwrap())
        .collect();
    left.sort();
    kept.sort();
    assert_eq!(left, kept);
    let file = second.mailbox_file();
    drop((first, second, identity));

    let identity = Arc::new(device.open(&other.url));
    let elsewhere = transport(&identity);
    assert_ne!(elsewhere.mailbox_file(), file);
    let lost = elsewhere.connect(count(0)).await.unwrap_err();
    assert!(matches!(lost, Lost::Halt(Halt::Identity(_))), "{lost:?}");
    assert_eq!(other.state().requests, 0);
    drop((elsewhere, identity));

    let identity = Arc::new(device.open(&host.url));
    assert_eq!(transport(&identity).mailbox_file(), file);
}

#[tokio::test]
async fn the_tools_of_the_product_are_announced_only_to_a_host_that_declares_them() {
    let (host, device) = (Host::start(), Device::new());
    let names = |names: &[&str]| List::new(names.iter().map(|&name| name.into()).collect());
    let introduction = Introduction {
        capabilities: names(&["agent-home-contract", "host-mcp-task-context"]).unwrap(),
        ..introduction()
    };
    let identity = paired(&host, &device).await;
    let transport = HttpTransport::new(identity, introduction).unwrap();
    let declares = |schema: &str, name: &str| {
        let declaration = json!({
            "schema": schema, "version": 1, "capabilities": ["events.longpoll", name],
        });
        (200, declaration.to_string())
    };
    let known = "byok-capabilities-v1";
    for (declaration, is_announced) in [
        (declares(known, "host-mcp-task-context"), true),
        (declares(known, "blobs.presigned"), false),
        (declares("another", "host-mcp-task-context"), false),
        ((404, String::new()), false),
    ] {
        // The second answer is for the hello, which goes out in each case.
        host.state().forced = vec![declaration.clone(), (200, String::new())];
        transport.connect(count(0)).await.unwrap_err();
        let hello = host.state().body["messages"][0].clone();
        assert_eq!(hello["type"], "conn.hello");
        let said = hello["payload"]["capabilities"].as_array().unwrap().len();
        assert_eq!(said, 1 + usize::from(is_announced), "{declaration:?}");
    }
}
