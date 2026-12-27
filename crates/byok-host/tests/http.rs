//! The application as a device, another tenant and an attacker see it.
#![allow(clippy::unwrap_used)]

mod support;

use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD as BASE64URL;
use byok_host::http::{Owner, Source};
use byok_host::runs::{HomeError, HomeText};
use byok_kernel::retention::Keep;
use byok_kernel::run::{Conclusion, Home, Phase, Retry};
use byok_kernel::{AgentId, InstallationId, Lane};
use bytes::Bytes;
use http::{Method, Request, StatusCode};
use http_body::{Body, Frame, SizeHint};
use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};
use std::convert::Infallible;
use std::future::poll_fn;
use std::pin::{Pin, pin};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::task::{Context, Poll};
use support::{Device, Host, PRODUCT, START, message, run_id, submit, tenant, text};

const MINUTE: u64 = 60_000;

fn claim(number: u8, task: &str, device: &Device) -> Value {
    message(number, "task.claim", task, json!({ "deviceId": device.id }))
}

fn started(number: u8, task: &str) -> Value {
    message(number, "task.started", task, json!({}))
}

fn complete(number: u8, task: &str) -> Value {
    let payload = json!({ "summary": "done", "sessionRef": "session-1" });
    message(number, "task.complete", task, payload)
}

fn hello(number: u8, device: &Device) -> Value {
    json!({
        "v": 9,
        "id": format!("00000000-0000-4000-8000-{number:012}"),
        "ts": "2027-01-15T08:00:00.000Z",
        "type": "conn.hello",
        "payload": {
            "protocolVersions": [9],
            "capabilities": [],
            "deviceId": device.id,
            "productId": PRODUCT,
            "harnesses": [],
        },
    })
}

#[tokio::test]
async fn a_device_gets_its_task_and_reports_the_terminal() {
    let host = Host::new();
    let device = host.pair("a", 1).await;
    host.offer("a", "task", &device.id).await;

    let (status, page) = host.poll(&device, "cursor=0").await;
    assert_eq!(status, StatusCode::OK);
    let body: Value = serde_json::from_str(&page).unwrap();
    let offer = &body["events"][0];
    assert_eq!(body["cursor"], 1);
    assert_eq!(
        (&offer["seq"], &offer["task_id"]),
        (&json!(1), &json!("task.1"))
    );
    assert_eq!(offer["payload"], support::offer_payload("agent"));

    let (_, body) = host.report(&device, &[hello(1, &device)]).await;
    assert_eq!(
        (&body["accepted"], &body["rejected"]),
        (&json!(1), &json!(0))
    );
    assert_eq!(body["ingress"]["activityMaxEvents"], 50);
    let complete = complete(4, "task.1");
    let reports = [
        claim(2, "task.1", &device),
        started(3, "task.1"),
        complete.clone(),
    ];
    for report in &reports {
        // The client sends a report again when it lost the answer.
        for expected in ["accepted", "duplicate"] {
            let (_, body) = host.report(&device, std::slice::from_ref(report)).await;
            let outcome = json!({ "id": report["id"], "outcome": expected });
            assert_eq!(
                (&body["accepted"], &body["outcomes"]),
                (&json!(1), &json!([outcome]))
            );
        }
    }
    let content = complete["payload"].to_string();
    let kept = host.contents.kept.lock().unwrap().clone();
    assert_eq!(kept[0].1, content);
    let digest = kept[0].0.as_str().to_owned();
    assert!(host.outcome("a", "task.1").await.unwrap().contains(&digest));

    // A device refuses a message that it knows with other bytes.
    host.advance(MINUTE);
    assert_eq!(host.poll(&device, "cursor=0").await.1, page);
}

#[tokio::test]
async fn a_cancelled_offer_is_not_delivered_and_its_cancellation_is() {
    let host = Host::new();
    let device = host.pair("a", 1).await;
    host.offer("a", "task", &device.id).await;
    let reason = "not needed".to_owned();
    let runs = &host.app.runs;
    runs.cancel(&tenant("a"), &run_id("task"), reason, START)
        .await
        .unwrap();

    let (_, page) = host.poll(&device, "cursor=0").await;
    let page: Value = serde_json::from_str(&page).unwrap();
    assert_eq!(page["cursor"], 2);
    assert_eq!(page["events"].as_array().unwrap().len(), 1);
    assert_eq!(page["events"][0]["type"], "task.cancel");
    assert_eq!(
        page["events"][0]["payload"],
        json!({ "reason": "not needed" })
    );
}

#[tokio::test]
async fn a_device_can_go_on_after_its_old_work_was_forgotten() {
    let host = Host::new();
    let device = host.pair("a", 1).await;
    for run in ["done", "withdrawn", "open"] {
        host.offer("a", run, &device.id).await;
    }
    for report in [claim(1, "done.1", &device), complete(2, "done.1")] {
        assert_eq!(host.outcome_of(&device, report).await, "accepted -");
    }
    let runs = &host.app.runs;
    runs.cancel(&tenant("a"), &run_id("withdrawn"), "".into(), START)
        .await
        .unwrap();
    let late = Keep::DEFAULT.after(START);
    let page = runs.clean(Keep::DEFAULT, late, None, 1).await.unwrap();
    assert!(page.failed.is_empty() && page.next.is_some());
    let page = runs.clean(Keep::DEFAULT, late, page.next.as_ref(), 9).await;
    assert_eq!(page.unwrap().next, None);

    // Its position is that of a message that is gone.
    for query in ["cursor=0", "cursor=1", "cursor=3"] {
        let (status, page) = host.poll(&device, query).await;
        let page: Value = serde_json::from_str(&page).unwrap();
        assert_eq!((status, &page["cursor"]), (StatusCode::OK, &json!(4)));
        assert_eq!(page["events"][0]["task_id"], "open.1");
        assert_eq!(page["events"].as_array().unwrap().len(), 1);
    }
    for (report, expected) in [
        (complete(3, "done.1"), "duplicate -"),
        (claim(4, "done.1", &device), "rejected state_conflict"),
        (claim(5, "withdrawn.1", &device), "rejected state_conflict"),
        (complete(6, "withdrawn.1"), "rejected state_conflict"),
    ] {
        assert_eq!(host.outcome_of(&device, report).await, expected);
    }
}

#[tokio::test]
async fn an_empty_poll_ends_after_its_time_and_a_wrong_position_is_refused() {
    let host = Host::new();
    let device = host.pair("a", 1).await;
    let (status, page) = host.poll(&device, "cursor=0").await;
    let page: Value = serde_json::from_str(&page).unwrap();
    assert_eq!(
        (status, &page["events"], &page["cursor"]),
        (StatusCode::OK, &json!([]), &json!(0))
    );
    assert_eq!(
        host.clock.now.load(SeqCst),
        START + host.app.settings.hold_ms
    );

    assert_eq!(host.poll(&device, "cursor=1").await.0, StatusCode::CONFLICT);
    assert_eq!(
        host.poll(&device, "cursor=x").await.0,
        StatusCode::BAD_REQUEST
    );
}

#[tokio::test]
async fn a_pairing_code_makes_one_device() {
    let host = Host::new();
    let code = host.code("a").await;
    let mut device = Device::new(1);
    let (status, first) = host.post("/byok/pair", device.pairing(&code)).await;
    assert_eq!((status, &first["tenantId"]), (StatusCode::OK, &json!("a")));
    device.accept(&first);

    // The client repeats its request when it lost the answer.
    let (status, again) = host.post("/byok/pair", device.pairing(&code)).await;
    assert_eq!(
        (status, &again["deviceId"]),
        (StatusCode::OK, &first["deviceId"])
    );
    assert_ne!(again["accessToken"], first["accessToken"]);

    let used = host.post("/byok/pair", Device::new(2).pairing(&code)).await;
    for (name, value) in [("deviceName", "other"), ("machineId", &"a".repeat(64))] {
        let mut other = device.pairing(&code);
        other[name] = json!(value);
        assert_eq!(host.post("/byok/pair", other).await, used, "{name}");
    }
    let unknown = host
        .post("/byok/pair", Device::new(2).pairing("22222222222"))
        .await;
    let expected = json!({ "error": "invalid pairing code", "code": "pairing_code_invalid" });
    assert_eq!(used, (StatusCode::UNAUTHORIZED, expected));
    assert_eq!(unknown, used);

    let late = host.code("a").await;
    host.advance(10 * MINUTE);
    assert_eq!(
        host.post("/byok/pair", Device::new(2).pairing(&late)).await,
        used
    );
}

#[tokio::test]
async fn a_pairing_code_allows_few_wrong_tries() {
    let host = Host::new();
    let outdated = |code: &str| {
        let mut device = Device::new(3);
        device.machine = Some("a".repeat(64));
        device.expected = Some("A".repeat(43));
        device.pairing(code)
    };
    let guess = |code: &str| Device::new(3).pairing(&format!("{}00000000", &code[..4]));
    for (tries, expected) in [(4, StatusCode::OK), (5, StatusCode::UNAUTHORIZED)] {
        for (wrong, refused) in [
            (&guess as &dyn Fn(&str) -> Value, StatusCode::UNAUTHORIZED),
            (&outdated, StatusCode::CONFLICT),
        ] {
            let code = host.code("a").await;
            for _ in 0..tries {
                assert_eq!(host.post("/byok/pair", wrong(&code)).await.0, refused);
            }
            let (status, _) = host.post("/byok/pair", Device::new(3).pairing(&code)).await;
            assert_eq!(status, expected, "after {tries} times {refused}");
        }
    }
}

#[tokio::test]
async fn a_key_that_proves_nothing_is_refused_before_the_code_is_used() {
    let host = Host::new();
    let code = host.code("a").await;
    let first = |byte: u8| {
        let mut key = [0; 32];
        key[0] = byte;
        BASE64URL.encode(key)
    };
    // The neutral element accepts signatures of everybody, and 2 is no point of the curve.
    for key in [first(1), first(2), BASE64URL.encode([9; 31]), "?".into()] {
        let mut pairing = Device::new(1).pairing(&code);
        pairing["devicePublicKey"] = json!(key);
        let (status, _) = host.post("/byok/pair", pairing).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{key}");
    }
    let (status, _) = host.post("/byok/pair", Device::new(1).pairing(&code)).await;
    assert_eq!(status, StatusCode::OK);
}

#[tokio::test]
async fn a_product_id_has_a_limit() {
    let host = Host::new();
    for (length, accepted) in [(64, true), (65, false)] {
        let owner = Owner {
            tenant: tenant("a"),
            product: "p".repeat(length),
        };
        let issued = host.app.issue_pairing_code(owner).await;
        assert_eq!(issued.is_ok(), accepted, "{length}");
    }
}

#[tokio::test]
async fn a_machine_replaces_its_device_only_when_it_knows_the_current_one() {
    let host = Host::new();
    let mut device = Device::new(1);
    device.machine = Some("a".repeat(64));
    let (_, body) = host
        .post("/byok/pair", device.pairing(&host.code("a").await))
        .await;
    device.accept(&body);
    host.offer("a", "task", &device.id).await;

    let mut next = Device::new(2);
    next.machine.clone_from(&device.machine);
    let code = host.code("a").await;
    let (status, body) = host.post("/byok/pair", next.pairing(&code)).await;
    assert_eq!(
        (status, &body["code"]),
        (StatusCode::CONFLICT, &json!("pairing_superseded"))
    );
    assert_eq!(host.poll(&device, "cursor=0").await.0, StatusCode::OK);

    next.expected = Some(body["currentDeviceDigest"].as_str().unwrap().to_owned());
    let (status, body) = host.post("/byok/pair", next.pairing(&code)).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        host.poll(&device, "cursor=0").await.0,
        StatusCode::UNAUTHORIZED
    );
    let outcome = host.outcome("a", "task.1").await.unwrap();
    assert!(outcome.contains("device_superseded"), "{outcome}");
}

#[tokio::test]
async fn an_access_token_expires_and_a_signed_nonce_gets_one_more() {
    let host = Host::new();
    let mut device = host.pair("a", 1).await;
    host.advance(60 * MINUTE);
    assert_eq!(host.poll(&device, "").await.0, StatusCode::UNAUTHORIZED);

    let nonce = async || {
        let body = json!({ "deviceId": device.id });
        let (status, body) = host.post("/byok/challenge", body).await;
        assert_eq!(status, StatusCode::OK);
        body["nonce"].as_str().unwrap().to_owned()
    };
    let refused = (StatusCode::UNAUTHORIZED, json!({ "error": "unauthorized" }));
    let first = nonce().await;
    let forger = Device {
        id: device.id.clone(),
        ..Device::new(9)
    };
    assert_eq!(
        host.post("/byok/token", forger.signed(&first)).await,
        refused
    );
    let neighbor = host.pair("a", 2).await;
    assert_eq!(
        host.post("/byok/token", neighbor.signed(&first)).await,
        refused
    );
    // Neither used up the nonce, and its own device does.
    let (status, renewed) = host.post("/byok/token", device.signed(&first)).await;
    assert_eq!(
        (status, &renewed["expiresIn"]),
        (StatusCode::OK, &json!(3600))
    );
    assert_eq!(
        host.post("/byok/token", device.signed(&first)).await,
        refused
    );
    let late = nonce().await;
    host.advance(5 * MINUTE);
    assert_eq!(
        host.post("/byok/token", device.signed(&late)).await,
        refused
    );

    device.token = renewed["accessToken"].as_str().unwrap().to_owned();
    assert_eq!(host.poll(&device, "").await.0, StatusCode::OK);
}

#[tokio::test]
async fn a_revocation_ends_a_waiting_poll_and_the_open_work() {
    let host = Host::new();
    let device = host.pair("a", 1).await;
    host.offer("a", "task", &device.id).await;
    let app = host.app.clone();
    let installation = InstallationId::new(&*device.id).unwrap();
    let revoke = Box::pin(async move {
        assert!(app.revoke(&tenant("a"), &installation).await.unwrap());
    });
    *host.clock.meanwhile.lock().unwrap() = Some((usize::MAX, revoke));

    assert_eq!(
        host.poll(&device, "cursor=1").await.0,
        StatusCode::UNAUTHORIZED
    );
    let (status, _) = host.report(&device, &[claim(1, "task.1", &device)]).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    let outcome = host.outcome("a", "task.1").await.unwrap();
    assert!(outcome.contains("device_revoked"), "{outcome}");

    // With this code the client stops, and does not try to renew.
    let expected = json!({ "error": "unknown or revoked device", "code": "device_not_registered" });
    let challenge = json!({ "deviceId": device.id });
    for (path, body) in [
        ("/byok/challenge", challenge),
        ("/byok/token", device.signed("x")),
    ] {
        let answer = host.post(path, body).await;
        assert_eq!(answer, (StatusCode::UNAUTHORIZED, expected.clone()));
    }
}

#[tokio::test]
async fn work_that_a_dead_pairing_left_open_is_closed_later() {
    let host = Host::new();
    let mut device = Device::new(1);
    device.machine = Some("a".repeat(64));
    let pairing = device.pairing(&host.code("a").await);
    let (_, body) = host.post("/byok/pair", pairing).await;
    device.accept(&body);
    host.offer("a", "task", &device.id).await;
    let mut next = Device::new(2);
    next.machine.clone_from(&device.machine);
    let code = host.code("a").await;
    let (_, body) = host.post("/byok/pair", next.pairing(&code)).await;
    next.expected = Some(body["currentDeviceDigest"].as_str().unwrap().to_owned());

    // The request is dropped as soon as the commit that replaces the device is in the file.
    let file = host.file();
    let replaced = || {
        let sql = "SELECT count(*) FROM devices WHERE revoked IS NOT NULL";
        file.query_row(sql, [], |row| row.get(0)) == Ok(1)
    };
    let pairing = next.pairing(&code);
    let request = Request::post("/byok/pair").body(pairing.to_string());
    {
        let mut request = pin!(host.app.handle(request.unwrap()));
        poll_fn(|context| {
            assert!(request.as_mut().poll(context).is_pending());
            if replaced() {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        })
        .await;
    }
    assert_eq!(
        host.poll(&device, "").await.0,
        StatusCode::UNAUTHORIZED,
        "it has no access any more"
    );
    // The client repeats its request, and that finds no former device.
    assert_eq!(host.post("/byok/pair", pairing).await.0, StatusCode::OK);
    assert_eq!(host.phase("a", "task").await, Phase::Offered);

    // Until the work is closed, the store remembers that it has to be.
    let stop = "CREATE TRIGGER stop BEFORE UPDATE ON runs
                BEGIN SELECT RAISE(ABORT, 'stopped'); END;";
    file.execute_batch(stop).unwrap();
    assert_eq!(host.app.finish_revocations().await.unwrap().len(), 1);
    assert_eq!(host.app.runs.store().revocations().await.unwrap().len(), 1);
    file.execute_batch("DROP TRIGGER stop").unwrap();
    assert!(host.app.finish_revocations().await.unwrap().is_empty());
    let reason = Some("device_superseded".into());
    let conclusion = Conclusion::Cancelled { reason };
    assert_eq!(host.phase("a", "task").await, Phase::Ended { conclusion });
    assert_eq!(host.app.runs.store().revocations().await.unwrap(), []);
}

/// Something happens between two steps of a poll, wherever that is.
#[tokio::test]
async fn news_at_any_moment_ends_a_waiting_poll() {
    for (revoked, expected) in [(false, StatusCode::OK), (true, StatusCode::UNAUTHORIZED)] {
        for looks in 0..8 {
            let host = Host::new();
            let device = host.pair("a", 1).await;
            let (app, id) = (host.app.clone(), device.id.clone());
            let news = Box::pin(async move {
                if revoked {
                    let installation = InstallationId::new(id).unwrap();
                    assert!(app.revoke(&tenant("a"), &installation).await.unwrap());
                } else {
                    submit(&app, "a", "task", &id, Retry::default()).await;
                }
            });
            *host.clock.meanwhile.lock().unwrap() = Some((looks, news));

            let (status, page) = host.poll(&device, "cursor=0").await;
            assert_eq!(status, expected, "after {looks} looks");
            assert_eq!(page.contains("task.offer"), !revoked);
            assert!(host.clock.meanwhile.lock().unwrap().is_none());
            let now = host.clock.now.load(SeqCst);
            assert_eq!(now, START, "after {looks} looks, the poll slept");
        }
    }
}

#[tokio::test]
async fn a_run_that_reads_the_home_is_offered_beside_its_writer() {
    let host = Host::new();
    let device = host.pair("a", 1).await;
    host.offer("a", "writer", &device.id).await;
    let lane = Lane::new("thread").unwrap();
    let home = Home::Reader { lane };
    let retry = Retry::default();
    support::submit_as(&host.app, "a", "reader", &device.id, home, retry).await;
    let (_, page) = host.poll(&device, "cursor=0").await;
    let page: Value = serde_json::from_str(&page).unwrap();
    let access = |index: usize| &page["events"][index]["payload"]["homeAccess"];
    assert_eq!(
        (access(0), access(1)),
        (&Value::Null, &json!("memory-reader"))
    );
}

/// The last text that a device was given: the number of its message, and the message.
async fn given(host: &Host, device: &Device, after: u64) -> Option<(u64, Value)> {
    let (status, body) = host.poll(device, &format!("cursor={after}")).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let body: Value = serde_json::from_str(&body).unwrap();
    let event = body["events"].as_array().unwrap().last()?.clone();
    assert_eq!(event["type"], "agent.home.projection");
    assert_eq!(event["task_id"], Value::Null);
    Some((body["cursor"].as_u64().unwrap(), event["payload"].clone()))
}

async fn answers(
    host: &Host,
    device: &Device,
    question: &Value,
    outcome: &str,
) -> (StatusCode, Value) {
    let id = question["requestId"].as_str().unwrap();
    let path = format!("/byok/agent-home-projections/{id}/completion");
    let mut body = question.clone();
    body.as_object_mut().unwrap().remove("projection");
    body["outcome"] = outcome.into();
    let request = device.request(Method::PUT, &path);
    host.send(request.body(body.to_string()).unwrap()).await
}

fn shared(text: &str) -> HomeText {
    HomeText {
        shared: text.into(),
        own: String::new(),
    }
}

/// The whole text stays where every device looks for it.
#[tokio::test]
async fn a_device_hears_where_the_own_part_of_a_text_begins() {
    let host = Host::new();
    let device = host.pair("a", 1).await;
    let installation = InstallationId::new(device.id.as_str()).unwrap();
    let agent = AgentId::new("agent").unwrap();
    let text = |shared: &str, own: &str| HomeText {
        shared: shared.into(),
        own: own.into(),
    };
    let give = async |text: &HomeText| {
        let now = host.app.environment.now();
        let tenant = tenant("a");
        let runs = &host.app.runs;
        let given = runs.give_home(&tenant, &installation, &agent, text, now);
        given.await.unwrap().0
    };
    let first = give(&text("Größe zählt.", "You are Ada.")).await;
    let (_, question) = given(&host, &device, 0).await.unwrap();
    let projection = json!({
        "persona": "Größe zählt.\n\nYou are Ada.",
        "schemaVersion": "bot-profile.v1",
        "sharedBytes": 15,
    });
    assert_eq!(question["projection"], projection);
    // A new revision would cost every thread its session.
    let split_elsewhere = give(&text("Größe zählt.\n\nYou are Ada.", "")).await;
    assert_eq!(split_elsewhere, first);
}

#[tokio::test]
async fn a_device_gets_the_text_of_an_agent_and_says_what_it_did() {
    let host = Host::new();
    let [device, other] = [host.pair("a", 1).await, host.pair("a", 2).await];
    let installation = InstallationId::new(device.id.as_str()).unwrap();
    let agent = AgentId::new("agent").unwrap();
    let give = async |text: &str| {
        let now = host.app.environment.now();
        let runs = &host.app.runs;
        let tenant = tenant("a");
        let text = shared(text);
        let given = runs.give_home(&tenant, &installation, &agent, &text, now);
        given.await.unwrap().0
    };
    let first = give(r#"Be "short"."#).await;
    assert!(!first.is_there());
    assert_eq!(give(r#"Be "short"."#).await, first);
    let (seq, question) = given(&host, &device, 0).await.unwrap();
    assert_eq!(seq, 1);
    // The hash of the canonical JSON, computed by another program.
    assert_eq!(
        question["projectionHash"],
        "sha256:ff06ba2bf6fb0896f6cf70fe4633f399632436f82a38988212547c805b47284d"
    );
    let projection = json!({"schemaVersion": "bot-profile.v1", "persona": r#"Be "short"."#});
    assert_eq!(question["projection"], projection);
    let revision = question["agentRef"]["profileRevision"].as_str().unwrap();
    assert_eq!(revision, first.revision().to_string());

    let mut wrong = question.clone();
    wrong["projectionHash"] = format!("sha256:{}", "0".repeat(64)).into();
    for (device, question, outcome, status) in [
        (&other, &question, "applied", StatusCode::NOT_FOUND),
        (&device, &wrong, "applied", StatusCode::UNPROCESSABLE_ENTITY),
        (&device, &question, "applied", StatusCode::OK),
        (&device, &question, "applied", StatusCode::OK),
        (&device, &question, "idempotent", StatusCode::CONFLICT),
    ] {
        let (found, body) = answers(&host, device, question, outcome).await;
        assert_eq!(found, status, "{body}");
        if status == StatusCode::OK {
            assert_eq!(body["status"], "applied");
        }
    }
    let there = give(r#"Be "short"."#).await;
    assert!(there.is_there());
    assert_eq!(there.revision(), first.revision());
    assert_eq!(given(&host, &device, 0).await, None);

    // A newer text takes the place of one that nobody read, and a refused one goes out again.
    give("Be long.").await;
    let last = give("Be kind.").await;
    let (seq, question) = given(&host, &device, 1).await.unwrap();
    assert_eq!(seq, 3);
    assert_eq!(question["projection"]["persona"], "Be kind.");
    answers(&host, &device, &question, "stale").await;
    let again = give("Be kind.").await;
    assert!(!again.is_there());
    assert!(again.revision() > last.revision());
    assert_eq!(given(&host, &device, 3).await.unwrap().0, 4);

    // A program that does not know the message would never read what comes after it.
    let tenant = tenant("a");
    for (number, capabilities, takes) in [
        (1, json!([]), false),
        (2, json!(["agent-home-projection"]), true),
    ] {
        let mut hello = hello(number, &device);
        hello["payload"]["capabilities"] = capabilities;
        assert_eq!(host.outcome_of(&device, hello).await, "accepted -");
        let runs = &host.app.runs;
        let text = shared("Be new.");
        let given = runs.give_home(&tenant, &installation, &agent, &text, START);
        match given.await {
            Ok(_) => assert!(takes),
            Err(error) => assert!(!takes && matches!(error, HomeError::Unable), "{error}"),
        }
    }
    give("Be kind.").await;

    // The texts of a revoked device go, and those of another one stay.
    let kept = InstallationId::new(other.id.as_str()).unwrap();
    let agents = ["agent", "agent-2"].map(|agent| AgentId::new(agent).unwrap());
    for (installation, agent) in [(&installation, &agents[1]), (&kept, &agents[0])] {
        let runs = &host.app.runs;
        let text = shared("Be kind.");
        let given = runs.give_home(&tenant, installation, agent, &text, START);
        given.await.unwrap();
    }
    let texts = || -> i64 {
        let sql = "SELECT count(*) FROM extension_rows WHERE body LIKE '%Be kind.%'";
        host.file().query_row(sql, [], |row| row.get(0)).unwrap()
    };
    assert_eq!(texts(), 3);
    assert!(host.app.revoke(&tenant, &installation).await.unwrap());
    assert_eq!(texts(), 1);
}

#[tokio::test]
async fn a_failure_that_may_be_repeated_brings_the_next_attempt() {
    let host = Host::new();
    let device = host.pair("a", 1).await;
    let retry = Retry {
        delays: vec![MINUTE],
        failures: true,
    };
    submit(&host.app, "a", "task", &device.id, retry).await;
    let offers = async |query: &str| {
        let (_, page) = host.poll(&device, query).await;
        let page: Value = serde_json::from_str(&page).unwrap();
        page["events"].as_array().unwrap().clone()
    };
    let first = offers("cursor=0").await;
    // Without `retryable`, a failure may be repeated.
    let failure = message(3, "task.fail", "task.1", json!({ "reason": "overloaded" }));
    for report in [claim(1, "task.1", &device), started(2, "task.1"), failure] {
        assert_eq!(host.outcome_of(&device, report).await, "accepted -");
    }
    let until = START + MINUTE;
    assert_eq!(host.phase("a", "task").await, Phase::Waiting { until });
    assert_eq!(host.app.runs.next_wake().await.unwrap(), Some(until));

    host.advance(MINUTE);
    assert!(host.app.runs.advance(until).await.unwrap().is_empty());
    let second = offers("cursor=1").await;
    assert_eq!(second.len(), 1);
    assert_eq!(second[0]["task_id"], "task.2");
    assert_ne!(second[0]["id"], first[0]["id"]);
    assert_eq!(second[0]["payload"], first[0]["payload"]);
    for (report, expected) in [
        (complete(4, "task.1"), "rejected state_conflict"),
        (claim(5, "task.2", &device), "accepted -"),
        // The device restarted, and its start got lost.
        (complete(6, "task.2"), "accepted -"),
    ] {
        assert_eq!(host.outcome_of(&device, report).await, expected);
    }
    let result = host.contents.kept.lock().unwrap()[0].0.clone();
    let conclusion = Conclusion::Completed { result };
    assert_eq!(host.phase("a", "task").await, Phase::Ended { conclusion });
}

#[tokio::test]
async fn a_decline_is_repeated_when_the_device_says_so() {
    let host = Host::new();
    let device = host.pair("a", 1).await;
    for (run, retryable, repeats) in [
        ("yes", json!(true), true),
        ("no", json!(false), false),
        ("absent", Value::Null, false),
    ] {
        host.offer("a", run, &device.id).await;
        let mut payload = json!({ "reason": "no runtime", "code": "runtime_unavailable" });
        payload["executor"] = Value::Null;
        if !retryable.is_null() {
            payload["retryable"] = retryable;
        }
        let decline = message(1, "task.decline", &format!("{run}.1"), payload);
        assert_eq!(host.outcome_of(&device, decline).await, "accepted -");
        let phase = host.phase("a", run).await;
        let waits = matches!(phase, Phase::Waiting { .. });
        assert_eq!(waits, repeats, "{run}: {phase:?}");
        if waits {
            // It holds the queue, and the next case needs it.
            let runs = &host.app.runs;
            let reason = "next case".to_owned();
            runs.cancel(&tenant("a"), &run_id(run), reason, START)
                .await
                .unwrap();
        }
    }
}

#[tokio::test]
async fn another_tenant_cannot_tell_whether_a_target_exists() {
    let host = Host::new();
    let owner = host.pair("a", 1).await;
    let other = host.pair("b", 2).await;
    host.offer("a", "task", &owner.id).await;

    let reports = |task: &str| {
        [
            claim(1, task, &other),
            started(2, task),
            complete(3, task),
            message(4, "task.fail", task, json!({ "reason": "x" })),
            message(5, "task.decline", task, json!({ "reason": "x" })),
            message(6, "task.cancelled", task, json!({})),
        ]
    };
    let existing = host.report(&other, &reports("task.1")).await;
    assert_eq!(existing, host.report(&other, &reports("missing")).await);
    assert_eq!(existing.1["accepted"], 0);
    for outcome in existing.1["outcomes"].as_array().unwrap() {
        assert_eq!(outcome["reason"], "not_permitted");
    }
    // Two devices of one tenant are as far apart.
    let neighbor = host.pair("a", 3).await;
    let existing = host.report(&neighbor, &reports("task.1")).await;
    assert_eq!(existing, host.report(&neighbor, &reports("missing")).await);

    let (_, page) = host.poll(&other, "cursor=0").await;
    assert!(!page.contains("task.1"));
    let revoke = async |id: &str| {
        let body = json!({ "deviceId": id, "tenant": "a" });
        assert_eq!(
            host.product("b", "/byok/host/revocations", body).await.0,
            StatusCode::BAD_REQUEST,
            "a body names no tenant"
        );
        host.product("b", "/byok/host/revocations", json!({ "deviceId": id }))
            .await
    };
    let existing = revoke(&owner.id).await;
    assert_eq!(existing.0, StatusCode::NOT_FOUND);
    assert_eq!(existing, revoke("dev_missing").await);

    assert_eq!(host.outcome("a", "task.1").await, None);
    assert_eq!(
        host.outcome_of(&owner, claim(7, "task.1", &owner)).await,
        "accepted -"
    );
}

#[tokio::test]
async fn the_product_acts_for_the_tenant_of_its_session() {
    let host = Host::new();
    let path = "/byok/host/pairing-codes";
    let request = Request::post(path).body(String::new()).unwrap();
    assert_eq!(host.send(request).await.0, StatusCode::UNAUTHORIZED);

    let (status, body) = host.product("a", path, json!({})).await;
    assert_eq!(status, StatusCode::OK);
    let mut device = Device::new(1);
    let pairing = device.pairing(body["pairingCode"].as_str().unwrap());
    let (_, body) = host.post("/byok/pair", pairing).await;
    assert_eq!(body["tenantId"], "a");
    device.accept(&body);

    let body = json!({ "deviceId": device.id });
    let (status, _) = host.product("a", "/byok/host/revocations", body).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(host.poll(&device, "").await.0, StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn every_report_is_checked_against_the_offer() {
    let host = Host::new();
    let device = host.pair("a", 1).await;
    host.offer("a", "task", &device.id).await;
    let with = |mut message: Value, name: &str, value: Value| {
        message[name] = value;
        message
    };
    let other_agent = json!({ "agentId": "agent", "profileRevision": "2" });
    let claim_as = |name: &str, value: Value| {
        let mut claim = claim(1, "task.1", &device);
        claim["payload"][name] = value;
        claim
    };
    let recovery = |id: &str| {
        let recovery = json!({ "kind": "daemon_interrupted", "offerId": id });
        let payload = json!({
            "reason": "daemon_interrupted", "retryable": false, "recovery": recovery,
        });
        message(6, "task.fail", "task.1", payload)
    };
    let (_, page) = host.poll(&device, "cursor=0").await;
    let page: Value = serde_json::from_str(&page).unwrap();
    let offer_id = page["events"][0]["id"].as_str().unwrap();

    let hello = hello(1, &device);
    let mut other_product = hello.clone();
    other_product["payload"]["productId"] = json!("other");
    let mut other_version = hello.clone();
    other_version["payload"]["protocolVersions"] = json!([8]);
    let progress = message(
        5,
        "task.progress",
        "task.1",
        json!({ "seq": 1, "events": [] }),
    );
    for (sent, expected) in [
        (other_product, "rejected not_permitted"),
        (other_version, "rejected protocol_version_unsupported"),
        (
            with(hello.clone(), "v", json!(8)),
            "rejected protocol_version_unsupported",
        ),
        (
            with(hello.clone(), "type", json!("task.new")),
            "rejected type_unsupported",
        ),
        (
            with(hello, "payload", json!({})),
            "rejected payload_invalid",
        ),
        (page["events"][0].clone(), "rejected unsupported"),
        (progress, "rejected not_permitted"),
        (claim_as("agentRef", other_agent), "rejected not_permitted"),
        (
            claim_as("executor", json!({ "id": "codex" })),
            "rejected not_permitted",
        ),
        (
            claim_as("deviceId", json!("dev_other")),
            "rejected not_permitted",
        ),
        (
            recovery("00000000-0000-4000-8000-000000000099"),
            "rejected not_permitted",
        ),
        (started(2, "task.1"), "rejected not_permitted"),
        (claim(1, "task.1", &device), "accepted -"),
        (recovery(offer_id), "accepted -"),
        (complete(3, "task.1"), "rejected state_conflict"),
    ] {
        assert_eq!(
            host.outcome_of(&device, sent.clone()).await,
            expected,
            "{sent}"
        );
    }
    assert!(host.contents.kept.lock().unwrap().is_empty());
    let outcome = host.outcome("a", "task.1").await.unwrap();
    assert!(outcome.contains("interrupted"), "{outcome}");
}

/// Sends chunks of 1 KiB and counts them.
struct Endless {
    sent: Arc<AtomicUsize>,
    declared: Option<u64>,
}

impl Body for Endless {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        self: Pin<&mut Self>,
        _: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Infallible>>> {
        self.sent.fetch_add(1, SeqCst);
        Poll::Ready(Some(Ok(Frame::data(Bytes::from_static(&[b' '; 1024])))))
    }

    fn size_hint(&self) -> SizeHint {
        self.declared
            .map_or_else(SizeHint::default, SizeHint::with_exact)
    }
}

#[tokio::test]
async fn a_body_is_read_up_to_its_limit() {
    let host = Host::new();
    let device = host.pair("a", 1).await;
    let send = async |path: &str, declared| {
        let sent = Arc::new(AtomicUsize::new(0));
        let body = Endless {
            sent: sent.clone(),
            declared,
        };
        let request = device.request(Method::POST, path).body(body).unwrap();
        let (status, _) = text(host.app.handle(request).await);
        assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
        sent.load(SeqCst)
    };
    for (path, kib) in [
        ("/byok/pair", 16),
        ("/byok/token", 16),
        ("/byok/messages", 2048),
    ] {
        assert_eq!(send(path, None).await, kib + 1, "{path}");
        assert_eq!(send(path, Some(1 << 30)).await, 0, "{path}");
    }
    // Without a credential the batch is not read at all.
    let sent = Arc::new(AtomicUsize::new(0));
    let body = Endless {
        sent: sent.clone(),
        declared: None,
    };
    let request = Request::post("/byok/messages").body(body).unwrap();
    let (status, _) = text(host.app.handle(request).await);
    assert_eq!((status, sent.load(SeqCst)), (StatusCode::UNAUTHORIZED, 0));
}

#[tokio::test]
async fn no_secret_is_stored_or_printed() {
    let host = Host::new();
    let owner = Owner {
        tenant: tenant("a"),
        product: PRODUCT.into(),
    };
    let issued = host.app.issue_pairing_code(owner).await.unwrap();
    let printed = format!("{issued:?}");
    let mut device = Device::new(1);
    let body = device.pairing(&issued.code).to_string();
    let request = Request::post("/byok/pair").body(body).unwrap();
    let answer = host.app.handle(request).await;
    let printed = printed + &format!("{answer:?} {:?}", host.app);
    let (_, body) = text(answer);
    device.accept(&serde_json::from_str(&body).unwrap());

    // An offer whose content is missing: the client learns nothing about the cause.
    host.offer("a", "task", &device.id).await;
    host.file().execute("DELETE FROM requests", []).unwrap();
    let (status, body) = host.poll(&device, "cursor=0").await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(body, r#"{"error":"internal error"}"#);
    let failures = host.clock.failures.lock().unwrap().join("\n");
    assert!(failures.contains("no stored offer"), "{failures}");

    let printed = printed + &failures;
    let mut files = Vec::new();
    for file in std::fs::read_dir(host.dir.path()).unwrap() {
        let path = file.unwrap().path();
        // The directory of the blobs is empty here.
        if path.is_file() {
            files.extend(std::fs::read(path).unwrap());
        }
    }
    for secret in [&issued.code, &device.token] {
        assert!(!printed.contains(secret.as_str()));
        assert!(
            !files
                .windows(secret.len())
                .any(|part| part == secret.as_bytes())
        );
    }
    assert!(
        files
            .windows(32)
            .any(|part| part == Sha256::digest(&device.token).as_slice())
    );
}

#[tokio::test]
async fn one_source_has_few_attempts_in_a_minute() {
    let host = Host::new();
    let ask = async |path: &str, source: &str| {
        let mut request = Request::post(path).body(String::new()).unwrap();
        let source = Source(source.parse().unwrap());
        request.extensions_mut().insert(source);
        host.app.handle(request).await
    };
    for (path, allowed) in [("/byok/pair", 10), ("/byok/challenge", 120)] {
        for number in 0..allowed {
            // One client can have all of these.
            let answer = ask(path, &format!("2001:db8::{number:x}")).await;
            assert_eq!(answer.status(), StatusCode::BAD_REQUEST);
        }
        let refused = ask(path, "2001:db8::ffff").await;
        assert_eq!(refused.status(), StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(refused.headers()["retry-after"], "60");
        let other = ask(path, "2001:db8:0:1::1").await;
        assert_eq!(other.status(), StatusCode::BAD_REQUEST);
    }
    let token = ask("/byok/token", "2001:db8::1").await;
    assert_eq!(token.status(), StatusCode::TOO_MANY_REQUESTS);
    host.advance(MINUTE);
    let later = ask("/byok/pair", "2001:db8::1").await;
    assert_eq!(later.status(), StatusCode::BAD_REQUEST);
}

/// Whatever the wire takes, the kernel takes, and nothing longer.
#[test]
fn ids_have_the_lengths_of_the_wire() {
    use byok_kernel::{AgentId, Digest, Executor, TenantId};
    use byok_wire::v9::{common, http};
    macro_rules! same {
        ($kernel:ty, $wire:ty, $longest:expr) => {
            for (text, fits) in [($longest, true), (format!("{}a", $longest), false)] {
                assert_eq!(<$wire>::new(text.clone()).is_ok(), fits, "{text}");
                assert_eq!(<$kernel>::new(text.clone()).is_ok(), fits, "{text}");
            }
        };
    }
    // The clef is two code units of UTF-16 and four bytes, and `é` is one unit and two bytes.
    same!(TenantId, http::TenantId, "\u{1d11e}".repeat(100));
    same!(TenantId, http::TenantId, "é".repeat(200));
    same!(InstallationId, http::DeviceId, "é".repeat(64));
    same!(AgentId, common::AgentId, "é".repeat(80));
    same!(Executor, common::HarnessId, "a".repeat(128));
    let hash = format!("sha256:{}", "0".repeat(64));
    same!(Digest, common::ContentHash, hash.clone());
}

mod agent_messages {
    use super::*;
    use byok_host::runs::{
        AgentMessageConsumer, AgentMessageDecision, AgentMessageInput, LateServerConsumers, Runs,
        ServerConsumers,
    };
    use byok_store::{FileBlobs, SqliteStore, StoreError, runs::Due};
    use byok_wire::v9::agent::{Disposition, ReasonCode};
    use std::io::Write;
    use std::process::{Command, Stdio};
    use support::{attempt, offer_payload, submit_offer};

    struct Consumer(AtomicUsize);

    #[async_trait::async_trait]
    impl AgentMessageConsumer for Consumer {
        async fn consume(
            &self,
            input: AgentMessageInput<'_>,
        ) -> Result<AgentMessageDecision, StoreError> {
            assert_eq!(input.tenant.as_str(), "a");
            assert_eq!(input.attempt.as_str(), "chat.1");
            assert_eq!(input.run.as_str(), "chat");
            assert!(!format!("{input:?}").contains(input.payload.body.as_str()));
            self.0.fetch_add(1, SeqCst);
            let outcome = match input.payload.body.as_str() {
                "no" => Disposition::Refused,
                "wait" => Disposition::Held,
                "exit" if std::env::var_os("BYOK_TEST_MESSAGE_DB").is_some() => {
                    std::process::exit(42)
                }
                _ => Disposition::Accepted,
            };
            Ok(AgentMessageDecision {
                outcome,
                reason_code: (outcome == Disposition::Refused)
                    .then(|| ReasonCode::new("denied").unwrap()),
            })
        }
    }

    #[async_trait::async_trait]
    impl ServerConsumers for Consumer {
        async fn wake(&self, due: &Due) -> Result<(), StoreError> {
            assert_eq!(due.run.as_str(), "chat");
            self.0.fetch_add(1, SeqCst);
            Ok(())
        }
    }

    fn publish(body: &str) -> Value {
        let mut frame = message(
            4,
            "agent.message.publish",
            "chat.1",
            json!({
                "executor":null, "sessionRef":"session-1", "contract":"conversation-turn/v1", "cursor":1,
                "contentType":"text/markdown", "body":body, "byteCount":body.len(),
                "contentHash":byok_store::blobs::BlobId::of(body.as_bytes()).to_string(),
            }),
        );
        frame["payload"]["messageId"] = frame["id"].clone();
        frame
    }

    async fn open(consumer: Arc<dyn AgentMessageConsumer>) -> (Host, Device) {
        let mut host = Host::new();
        host.app.runs = host.app.runs.clone().with_agent_messages(consumer);
        let device = host.pair("a", 1).await;
        let mut hello = hello(1, &device);
        hello["payload"]["capabilities"] = json!(["agent-message-egress"]);
        assert_eq!(host.outcome_of(&device, hello).await, "accepted -");
        let mut offer = offer_payload("agent");
        offer["session"] = json!({"mode":"resume","sessionRef":"session-1"});
        offer["messageEgress"] = json!({"mode":"required","contract":"conversation-turn/v1","contentType":"text/markdown","maxBytes":32});
        submit_offer(&host.app, "a", "chat", &device.id, &offer)
            .await
            .unwrap();
        assert_eq!(
            host.outcome_of(&device, claim(2, "chat.1", &device)).await,
            "accepted -"
        );
        assert_eq!(
            host.outcome_of(&device, started(3, "chat.1")).await,
            "accepted -"
        );
        (host, device)
    }

    #[tokio::test]
    async fn one_frozen_publish_and_one_durable_disposition() {
        for (text, outcome) in [
            ("你好", "accepted"),
            ("direct", "accepted"),
            ("wait", "held"),
            ("no", "refused"),
        ] {
            let consumer = Arc::new(Consumer(AtomicUsize::new(0)));
            let (host, device) = open(consumer.clone()).await;
            let owner = tenant("a");
            let id = attempt("chat.1");
            let by = InstallationId::new(&device.id).unwrap();
            let runs = &host.app.runs;
            let agent = runs
                .offer(&owner, &id)
                .await
                .unwrap()
                .unwrap()
                .terms()
                .agent_ref
                .clone();
            let frame = publish(text);
            assert_eq!(
                host.outcome_of(&device, complete(5, "chat.1")).await,
                "rejected state_conflict"
            );
            for (key, bad) in [
                ("sessionRef", "other"),
                ("contract", "other"),
                ("contentType", "text/plain"),
            ] {
                let mut other = frame.clone();
                other["payload"][key] = bad.into();
                assert_eq!(
                    host.outcome_of(&device, other).await,
                    "rejected not_permitted"
                );
            }
            let mut forged = frame.clone();
            forged["payload"]["contentHash"] = publish("other")["payload"]["contentHash"].clone();
            assert_eq!(
                host.outcome_of(&device, forged).await,
                "rejected payload_invalid"
            );
            assert_eq!(
                host.outcome_of(&device, publish(&"a".repeat(33))).await,
                "rejected limit_exceeded"
            );
            assert_eq!(host.outcome_of(&device, frame.clone()).await, "accepted -");
            assert_eq!(
                host.outcome_of(&device, publish("changed")).await,
                "rejected state_conflict"
            );
            let (status, page) = host.poll(&device, "cursor=1").await;
            assert_eq!(status, StatusCode::OK);
            let polled: Value = serde_json::from_str(&page).unwrap();
            let event = &polled["events"][0];
            assert_eq!(event["type"], "agent.message.disposition");
            assert_eq!(event["payload"]["outcome"], outcome);
            assert_eq!(
                event["payload"]["contentHash"],
                frame["payload"]["contentHash"]
            );
            assert_eq!(event["payload"]["messageId"], frame["id"]);
            assert_eq!(polled["cursor"], 2);
            assert!(
                runs.agent_message(&tenant("b"), &by, &id, &agent)
                    .await
                    .unwrap()
                    .is_none()
            );
            let saved = runs
                .agent_message(&owner, &by, &id, &agent)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(saved.payload.body.as_str(), text);
            assert_eq!(saved.disposition.unwrap().outcome.as_str(), outcome);
            let expected = if outcome == "accepted" {
                "accepted -"
            } else {
                "rejected state_conflict"
            };
            assert_eq!(
                host.outcome_of(&device, complete(5, "chat.1")).await,
                expected
            );
            assert_eq!(host.outcome_of(&device, frame).await, "duplicate -");
            assert_eq!(host.poll(&device, "cursor=1").await.1, page);
            assert_eq!(consumer.0.load(SeqCst), 1);
            if outcome == "accepted" {
                if text == "direct" {
                    byok_store::runs::forget(
                        runs.store(),
                        &owner,
                        &run_id("chat"),
                        Keep::DEFAULT,
                        Keep::DEFAULT.after(START),
                    )
                    .await
                    .unwrap();
                } else {
                    let cleaned = runs
                        .clean(Keep::DEFAULT, Keep::DEFAULT.after(START), None, 8)
                        .await
                        .unwrap();
                    assert!(cleaned.failed.is_empty());
                }
                assert!(
                    runs.agent_message(&owner, &by, &id, &agent)
                        .await
                        .unwrap()
                        .is_none()
                );
                assert!(
                    runs.store()
                        .load_row(&owner, "agent-messages", id.as_str())
                        .await
                        .unwrap()
                        .unwrap()
                        .value
                        .is_empty()
                );
            }
        }
    }

    #[tokio::test]
    async fn late_binding_delivers_waiters_once_and_close_releases_unbound_calls() {
        for bind in [true, false] {
            let late = Arc::new(LateServerConsumers::default());
            let (host, device) = open(late.clone()).await;
            let due = Due {
                tenant: tenant("a"),
                run: run_id("chat"),
                at: START,
            };
            let consumer = Arc::new(Consumer(AtomicUsize::new(0)));
            let mut wake = pin!(late.wake(&due));
            let frame = [publish("ready")];
            let mut delivery = pin!(host.report(&device, &frame));
            let by = InstallationId::new(&device.id).unwrap();
            let id = attempt("chat.1");
            let agent = host
                .app
                .runs
                .offer(&due.tenant, &id)
                .await
                .unwrap()
                .unwrap()
                .terms()
                .agent_ref
                .clone();
            let reserved = async {
                while host
                    .app
                    .runs
                    .agent_message(&due.tenant, &by, &id, &agent)
                    .await
                    .unwrap()
                    .is_none()
                {
                    tokio::task::yield_now().await;
                }
            };
            tokio::select! {
                biased;
                _ = &mut wake => panic!("wake did not wait"),
                _ = &mut delivery => panic!("publish did not wait"),
                _ = reserved => {}
            }
            if bind {
                late.bind(consumer.clone()).unwrap()
            } else {
                late.close()
            }
            assert!(late.bind(consumer.clone()).is_err());
            assert_eq!(wake.await.is_ok(), bind);
            assert_eq!(delivery.await.0.is_success(), bind);
            assert_eq!(consumer.0.load(SeqCst), if bind { 2 } else { 0 });
            late.close();
            assert!(late.wake(&due).await.is_err());
        }
    }

    #[tokio::test]
    async fn a_host_exit_in_the_consumer_keeps_the_reservation_for_exact_retry() {
        const ROOT: &str = "BYOK_TEST_MESSAGE_DB";
        let consumer = Arc::new(Consumer(AtomicUsize::new(0)));
        if let Some(root) = std::env::var_os(ROOT) {
            let path = std::path::PathBuf::from(root);
            let mut host = Host::new();
            host.app.runs = Runs::alone(
                Arc::new(SqliteStore::open(&path.join("byok.sqlite")).unwrap()),
                Arc::new(FileBlobs::open(&path.join("blobs"), support::BLOBS).unwrap()),
            )
            .with_agent_messages(consumer);
            let mut device = Device::new(1);
            (device.id, device.token) = serde_json::from_reader(std::io::stdin()).unwrap();
            let response = host.report(&device, &[publish("exit")]).await;
            panic!("consumer did not exit: {:?}", response.0);
        }
        let (host, device) = open(consumer.clone()).await;
        let dir = host.dir;
        drop(host.app);
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "agent_messages::a_host_exit_in_the_consumer_keeps_the_reservation_for_exact_retry",
            ])
            .env(ROOT, dir.path())
            .env("TMPDIR", dir.path())
            .stdin(Stdio::piped())
            .spawn()
            .unwrap();
        child
            .stdin
            .take()
            .unwrap()
            .write_all(json!([device.id, device.token]).to_string().as_bytes())
            .unwrap();
        assert_eq!(child.wait().unwrap().code(), Some(42));
        let mut host = Host::new();
        host.app.runs = Runs::alone(
            Arc::new(SqliteStore::open(&dir.path().join("byok.sqlite")).unwrap()),
            Arc::new(FileBlobs::open(&dir.path().join("blobs"), support::BLOBS).unwrap()),
        )
        .with_agent_messages(consumer.clone());
        let id = attempt("chat.1");
        let agent = host
            .app
            .runs
            .offer(&tenant("a"), &id)
            .await
            .unwrap()
            .unwrap()
            .terms()
            .agent_ref
            .clone();
        let saved = host
            .app
            .runs
            .agent_message(
                &tenant("a"),
                &InstallationId::new(&device.id).unwrap(),
                &id,
                &agent,
            )
            .await
            .unwrap()
            .unwrap();
        assert!(saved.disposition.is_none());
        assert_eq!(
            host.outcome_of(&device, publish("changed")).await,
            "rejected state_conflict"
        );
        assert_eq!(
            host.outcome_of(&device, hello(6, &device)).await,
            "accepted -"
        );
        assert_eq!(
            host.outcome_of(&device, publish("exit")).await,
            "rejected not_permitted"
        );
        assert_eq!(consumer.0.load(SeqCst), 0);
        let mut restored = hello(7, &device);
        restored["payload"]["capabilities"] = json!(["agent-message-egress"]);
        assert_eq!(host.outcome_of(&device, restored).await, "accepted -");
        assert_eq!(
            host.outcome_of(&device, publish("exit")).await,
            "accepted -"
        );
        assert_eq!(consumer.0.load(SeqCst), 1);
    }
}
