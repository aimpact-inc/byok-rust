//! The application as a device, another tenant and an attacker see it.
#![allow(clippy::unwrap_used)]

mod support;

use byok_host::http::Owner;
use byok_kernel::InstallationId;
use byok_wire::proof::{DEVICE_PROOF_HEADER, DeviceProofClaims, DeviceSigningKey, Envelope, Valid};
use bytes::Bytes;
use http::{Method, Request, StatusCode};
use http_body::{Body, Frame, SizeHint};
use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};
use std::convert::Infallible;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::task::{Context, Poll};
use support::{Device, Host, PRODUCT, START, message, tenant, text};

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
    host.offer("a", "task-1", &device.id).await;

    let (status, page) = host.poll(&device, "cursor=0").await;
    assert_eq!(status, StatusCode::OK);
    let body: Value = serde_json::from_str(&page).unwrap();
    let offer = &body["events"][0];
    assert_eq!(body["cursor"], 1);
    assert_eq!(
        (&offer["seq"], &offer["task_id"]),
        (&json!(1), &json!("task-1"))
    );
    assert_eq!(offer["payload"], support::offer_payload("agent"));

    let (_, body) = host.report(&device, &[hello(1, &device)]).await;
    assert_eq!(
        (&body["accepted"], &body["rejected"]),
        (&json!(1), &json!(0))
    );
    assert_eq!(body["ingress"]["activityMaxEvents"], 50);
    let complete = complete(4, "task-1");
    let reports = [
        claim(2, "task-1", &device),
        started(3, "task-1"),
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
    assert!(host.outcome("a", "task-1").await.unwrap().contains(&digest));

    // A device refuses a message that it knows with other bytes.
    host.advance(MINUTE);
    assert_eq!(host.poll(&device, "cursor=0").await.1, page);
}

#[tokio::test]
async fn a_cancelled_offer_is_not_delivered_and_its_cancellation_is() {
    let host = Host::new();
    let device = host.pair("a", 1).await;
    host.offer("a", "task-1", &device.id).await;
    let reason = "not needed".to_owned();
    let cancel = byok_kernel::attempt::Command::Cancel { reason };
    byok_store::execute(
        &*host.app.attempts,
        &tenant("a"),
        &support::attempt("task-1"),
        cancel,
    )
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
    for (tries, expected) in [(4, StatusCode::OK), (5, StatusCode::UNAUTHORIZED)] {
        let code = host.code("a").await;
        for _ in 0..tries {
            let guess = format!("{}00000000", &code[..4]);
            let (status, _) = host
                .post("/byok/pair", Device::new(3).pairing(&guess))
                .await;
            assert_eq!(status, StatusCode::UNAUTHORIZED);
        }
        let (status, _) = host.post("/byok/pair", Device::new(3).pairing(&code)).await;
        assert_eq!(status, expected, "after {tries} wrong tries");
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
    host.offer("a", "task-1", &device.id).await;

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
    let outcome = host.outcome("a", "task-1").await.unwrap();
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
    // The wrong signature did not use up the nonce, and the right one does.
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
    host.offer("a", "task-1", &device.id).await;
    let app = host.app.clone();
    let installation = InstallationId::new(&*device.id).unwrap();
    *host.clock.meanwhile.lock().unwrap() = Some(Box::pin(async move {
        assert!(app.revoke(&tenant("a"), &installation).await.unwrap());
    }));

    assert_eq!(
        host.poll(&device, "cursor=1").await.0,
        StatusCode::UNAUTHORIZED
    );
    let (status, _) = host.report(&device, &[claim(1, "task-1", &device)]).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    let outcome = host.outcome("a", "task-1").await.unwrap();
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
async fn a_revocation_that_was_interrupted_is_finished_later() {
    let host = Host::new();
    let device = host.pair("a", 1).await;
    host.offer("a", "task-1", &device.id).await;
    let revocation = byok_store::devices::Revocation {
        tenant: tenant("a"),
        installation: InstallationId::new(&*device.id).unwrap(),
        cause: "device_revoked".into(),
    };
    assert!(host.app.devices.revoke(&revocation).await.unwrap());
    assert_eq!(host.outcome("a", "task-1").await, None);

    host.app.finish_revocations().await.unwrap();
    assert!(host.outcome("a", "task-1").await.is_some());
    assert_eq!(host.app.devices.revocations().await.unwrap(), []);
}

#[tokio::test]
async fn another_tenant_cannot_tell_whether_a_target_exists() {
    let host = Host::new();
    let owner = host.pair("a", 1).await;
    let other = host.pair("b", 2).await;
    host.offer("a", "task-1", &owner.id).await;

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
    let existing = host.report(&other, &reports("task-1")).await;
    assert_eq!(existing, host.report(&other, &reports("missing")).await);
    assert_eq!(existing.1["accepted"], 0);
    for outcome in existing.1["outcomes"].as_array().unwrap() {
        assert_eq!(outcome["reason"], "not_permitted");
    }
    // Two devices of one tenant are as far apart.
    let neighbor = host.pair("a", 3).await;
    let existing = host.report(&neighbor, &reports("task-1")).await;
    assert_eq!(existing, host.report(&neighbor, &reports("missing")).await);

    let (_, page) = host.poll(&other, "cursor=0").await;
    assert!(!page.contains("task-1"));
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

    assert_eq!(host.outcome("a", "task-1").await, None);
    assert_eq!(
        host.outcome_of(&owner, claim(7, "task-1", &owner)).await,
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
    host.offer("a", "task-1", &device.id).await;
    let with = |mut message: Value, name: &str, value: Value| {
        message[name] = value;
        message
    };
    let other_agent = json!({ "agentId": "agent", "profileRevision": "2" });
    let claim_as = |name: &str, value: Value| {
        let mut claim = claim(1, "task-1", &device);
        claim["payload"][name] = value;
        claim
    };
    let recovery = |id: &str| {
        let recovery = json!({ "kind": "daemon_interrupted", "offerId": id });
        let payload = json!({
            "reason": "daemon_interrupted", "retryable": false, "recovery": recovery,
        });
        message(6, "task.fail", "task-1", payload)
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
        "task-1",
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
        (progress, "rejected type_unsupported"),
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
        (started(2, "task-1"), "rejected not_permitted"),
        (claim(1, "task-1", &device), "accepted -"),
        (complete(3, "task-1"), "rejected state_conflict"),
        (recovery(offer_id), "accepted -"),
        (complete(3, "task-1"), "rejected state_conflict"),
    ] {
        assert_eq!(
            host.outcome_of(&device, sent.clone()).await,
            expected,
            "{sent}"
        );
    }
    assert!(host.contents.kept.lock().unwrap().is_empty());
    let outcome = host.outcome("a", "task-1").await.unwrap();
    assert!(outcome.contains("interrupted"), "{outcome}");
}

#[tokio::test]
async fn a_device_proof_is_good_for_one_request() {
    let host = Host::new();
    let device = host.pair("a", 1).await;
    let body = b"body";
    let claims = |request: &str| {
        let hash = Sha256::digest(body);
        let hash = hash
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>();
        DeviceProofClaims {
            version: 1,
            tenant_id: "a".into(),
            product_id: PRODUCT.into(),
            device_id: device.id.clone(),
            key_id: "identity".into(),
            key_epoch: 0,
            request_id: request.into(),
            operation: "records.write".into(),
            resource: "record-1".into(),
            method: Some("POST".into()),
            path: Some("/product/records?x=1".into()),
            operation_id: None,
            body_sha256: format!("sha256:{hash}"),
            body_size: 4,
            // The time of the clock.
            issued_at: "2027-01-15T08:00:00.000Z".into(),
            expires_at: None,
            nonce: None,
        }
    };
    let verify = async |claims: DeviceProofClaims, seed: [u8; 32], path: &str, body: &[u8]| {
        let key = DeviceSigningKey::from_seed(&seed);
        let proof = Envelope::sign(Valid::new(claims).unwrap(), &key).unwrap();
        let request = Request::post(path)
            .header(DEVICE_PROOF_HEADER, proof.encode_header().unwrap())
            .body(())
            .unwrap();
        let (parts, ()) = request.into_parts();
        let verified = host
            .app
            .verify_proof(&parts, body, "records.write", "record-1")
            .await;
        verified
            .unwrap()
            .map(|device| device.installation.to_string())
    };
    let path = "/product/records?x=1";
    let signed_by_another = verify(claims("1"), [9; 32], path, body).await;
    assert_eq!(signed_by_another, None);
    assert_eq!(
        verify(claims("1"), device.seed, "/product/records", body).await,
        None
    );
    assert_eq!(verify(claims("1"), device.seed, path, b"other").await, None);
    // None of the refusals used up the id.
    assert_eq!(
        verify(claims("1"), device.seed, path, body).await,
        Some(device.id.clone())
    );
    assert_eq!(verify(claims("1"), device.seed, path, body).await, None);

    host.advance(MINUTE);
    assert_eq!(verify(claims("1"), device.seed, path, body).await, None);
    assert_eq!(
        verify(claims("2"), device.seed, path, body).await,
        Some(device.id.clone())
    );
    host.advance(1);
    assert_eq!(verify(claims("3"), device.seed, path, body).await, None);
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
    host.offer("a", "task-1", &device.id).await;
    host.contents.offers.lock().unwrap().clear();
    let (status, body) = host.poll(&device, "cursor=0").await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(body, r#"{"error":"internal error"}"#);
    let failures = host.clock.failures.lock().unwrap().join("\n");
    assert!(failures.contains("no stored offer"), "{failures}");

    let printed = printed + &failures;
    let mut files = Vec::new();
    for file in std::fs::read_dir(host.dir.path()).unwrap() {
        files.extend(std::fs::read(file.unwrap().path()).unwrap());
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
