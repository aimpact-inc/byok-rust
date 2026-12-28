#![allow(clippy::unwrap_used)]

mod support;

use std::collections::HashMap;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use byok_remote::{
    ActiveTransportRoute, ClientError, DirectRoute, FenceError, FilePhoneStore, HostKeyError,
    HostKeyMaterial, InMemoryPhoneStore, LanDirectConfig, ListenerConfig, ListenerError,
    MOBILE_REMOTE_PAIR_PATH, MOBILE_REMOTE_WS_PATH, MobileAdmissionLimiterOptions,
    MobileRemoteService, PairedPhoneStore, PhoneBridge, PhoneClient, PhoneCommitCoordinator,
    PhoneConnection, PhoneConnectionOptions, PhoneInbound, PhoneRevokedError, PhoneStoreError,
    RemoteEndpoint, RevocationStore, RouteKind, SessionRevokeHook, StoredPhonePairing,
    TokenBucketConfig, connect_managed, connect_managed_with_options, generate_phone_keypair,
    now_unix_ms, pair_with_host, phones_path, resolve_paired_endpoint, resolve_pairing_endpoint,
    revocations_path,
};
use byok_wire::direct_channel::{PairingSecret, PhoneKeys, PhoneStatus, QrPayload};
use byok_wire::hpke::P256PublicKey;
use serde_json::{Value, json};
use support::{Host, Product, SlowStore, host, host_keys, host_with, pair, soon};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Barrier;

fn new_phone_keys() -> Arc<PhoneKeys> {
    generate_phone_keypair().1
}

fn new_public_key() -> P256PublicKey {
    generate_phone_keypair().0.public_key()
}

struct RecordingHook {
    wiped: AtomicBool,
    revoked_at: AtomicU64,
}

impl RecordingHook {
    fn new() -> Self {
        Self {
            wiped: AtomicBool::new(false),
            revoked_at: AtomicU64::new(0),
        }
    }
}

impl SessionRevokeHook for RecordingHook {
    fn on_revoked(&self, revoked_at_ms: u64) {
        self.wiped.store(true, Ordering::SeqCst);
        self.revoked_at.store(revoked_at_ms, Ordering::SeqCst);
    }
}

async fn raw_http_send(port: u16, request: &str) -> String {
    let mut stream = TcpStream::connect((Ipv4Addr::LOCALHOST, port))
        .await
        .unwrap();
    stream.write_all(request.as_bytes()).await.unwrap();
    stream.flush().await.unwrap();
    let mut buf = Vec::new();
    let _ = tokio::time::timeout(Duration::from_secs(2), stream.read_to_end(&mut buf)).await;
    String::from_utf8_lossy(&buf).into_owned()
}

fn hex_encode_bytes(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        use std::fmt::Write as _;
        let _ = write!(out, "{b:02x}");
    }
    out
}

#[tokio::test]
async fn fence_linearizes_write_before_revoke_and_rejects_after() {
    let dir = tempfile::tempdir().unwrap();
    let store = RevocationStore::open(dir.path()).unwrap();
    let coord = PhoneCommitCoordinator::new();
    let phone = new_phone_keys();
    let phone_id = phone.id().to_string();
    let hook = Arc::new(RecordingHook::new());
    let _reg = coord
        .register_session(&phone_id, Arc::clone(&hook) as Arc<dyn SessionRevokeHook>)
        .unwrap();

    // Case A: write enters critical section before revocation -> revoke drains write first.
    let entered = Arc::new(Barrier::new(2));
    let release = Arc::new(Barrier::new(2));
    let write_finished = Arc::new(AtomicBool::new(false));
    let revoke_finished = Arc::new(AtomicBool::new(false));

    let c1 = coord.clone();
    let pid1 = phone_id.clone();
    let entered1 = Arc::clone(&entered);
    let release1 = Arc::clone(&release);
    let wf1 = Arc::clone(&write_finished);
    let write_task = tokio::spawn(async move {
        c1.run_write(&pid1, || async move {
            entered1.wait().await;
            release1.wait().await;
            tokio::time::sleep(Duration::from_millis(25)).await;
            wf1.store(true, Ordering::SeqCst);
            "committed"
        })
        .await
    });

    entered.wait().await;
    // This write already waits for the first when the revocation comes.
    let waiting = tokio::spawn({
        let (coord, phone_id) = (coord.clone(), phone_id.clone());
        async move { coord.run_write_sync(&phone_id, || ()).await }
    });
    tokio::time::sleep(Duration::from_millis(15)).await;
    let c2 = coord.clone();
    let s2 = store.clone();
    let pid2 = phone_id.clone();
    let rf2 = Arc::clone(&revoke_finished);
    let wf2 = Arc::clone(&write_finished);
    let revoke_task = tokio::spawn(async move {
        let rec = c2
            .begin_revocation(&s2, &pid2, 1_700_000_000_000, None, || {})
            .await
            .unwrap();
        // When begin_revocation returns, the in-flight write MUST already be finished!
        assert!(wf2.load(Ordering::SeqCst));
        rf2.store(true, Ordering::SeqCst);
        rec
    });

    // Give revoke task time to set the memory fence and block on critical mutex.
    tokio::time::sleep(Duration::from_millis(15)).await;
    assert!(coord.is_fenced(&phone_id));
    assert!(!revoke_finished.load(Ordering::SeqCst));

    // A second write arriving after fence is set MUST fail closed immediately.
    let late_ran = Arc::new(AtomicBool::new(false));
    let late_flag = Arc::clone(&late_ran);
    let late_res = coord
        .run_write_sync(&phone_id, || {
            late_flag.store(true, Ordering::SeqCst);
        })
        .await;
    assert_eq!(late_res, Err(PhoneRevokedError));
    assert!(!late_ran.load(Ordering::SeqCst));

    release.wait().await;
    assert_eq!(write_task.await.unwrap(), Ok("committed"));
    assert_eq!(waiting.await.unwrap(), Err(PhoneRevokedError));
    let rec = revoke_task.await.unwrap();
    assert_eq!(rec.phone_id, phone_id);
    assert!(hook.wiped.load(Ordering::SeqCst));
    assert_eq!(hook.revoked_at.load(Ordering::SeqCst), 1_700_000_000_000);

    // Deterministic stress loop across fresh phone IDs.
    for _ in 0..40 {
        let p = new_phone_keys().id().to_string();
        let barrier = Arc::new(Barrier::new(2));
        let wrote = Arc::new(AtomicBool::new(false));
        let revoked_done = Arc::new(AtomicBool::new(false));

        let cw = coord.clone();
        let pw = p.clone();
        let bw = Arc::clone(&barrier);
        let ww = Arc::clone(&wrote);
        let rd_w = Arc::clone(&revoked_done);
        let tw = tokio::spawn(async move {
            bw.wait().await;
            cw.run_write_sync(&pw, || {
                assert!(
                    !rd_w.load(Ordering::SeqCst),
                    "write ran after revoke returned"
                );
                ww.store(true, Ordering::SeqCst);
            })
            .await
        });

        let cr = coord.clone();
        let sr = store.clone();
        let pr = p.clone();
        let br = Arc::clone(&barrier);
        let rd_r = Arc::clone(&revoked_done);
        let tr = tokio::spawn(async move {
            br.wait().await;
            cr.begin_revocation(&sr, &pr, 1_700_000_000_001, None, || {})
                .await
                .unwrap();
            rd_r.store(true, Ordering::SeqCst);
        });

        let (wr, rr) = tokio::join!(tw, tr);
        rr.unwrap();
        match wr.unwrap() {
            Ok(()) => assert!(wrote.load(Ordering::SeqCst)),
            Err(PhoneRevokedError) => assert!(!wrote.load(Ordering::SeqCst)),
        }
    }
}

#[test]
fn revocation_ledger_permissions_0600_and_damaged_fails_closed() {
    let dir = tempfile::tempdir().unwrap();
    let store = RevocationStore::open(dir.path()).unwrap();
    let phone = new_phone_keys();
    let pid = phone.id().to_string();
    let pub_key = new_public_key();

    store.record_revocation(&pid, 1234, Some(&pub_key)).unwrap();
    let path = revocations_path(dir.path());
    assert!(path.starts_with(dir.path().join("remote")));
    assert!(!path.starts_with(dir.path().join("host")));

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;

        let file_mode = std::fs::metadata(&path).unwrap().permissions().mode() & 0o777;
        assert_eq!(
            file_mode, 0o600,
            "revocations.json must be 0600, got {file_mode:o}"
        );
        let dir_mode = std::fs::metadata(path.parent().unwrap())
            .unwrap()
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(
            dir_mode, 0o700,
            "remote/ dir must be 0700, got {dir_mode:o}"
        );
    }

    // Damaged JSON must fail closed.
    std::fs::write(&path, "{corrupt json").unwrap();
    assert!(matches!(
        RevocationStore::open(dir.path()),
        Err(FenceError::LedgerDamaged { .. })
    ));

    #[cfg(unix)]
    {
        // Symlink in place of revocations.json must fail closed.
        let target = dir.path().join("other.json");
        std::fs::write(
            &target,
            r#"{"schemaVersion":1,"generation":0,"revocations":[]}"#,
        )
        .unwrap();
        std::fs::remove_file(&path).unwrap();
        std::os::unix::fs::symlink(&target, &path).unwrap();
        assert!(matches!(
            RevocationStore::open(dir.path()),
            Err(FenceError::LedgerDamaged { .. })
        ));
    }
}

#[tokio::test]
async fn snapshot_restore_does_not_resurrect_revoked_phone() {
    let root = tempfile::tempdir().unwrap();
    let host_keys = host_keys();
    let phone_keys = new_phone_keys();
    let phone_id = phone_keys.id();
    let phone_id_str = phone_id.to_string();

    let store = Arc::new(InMemoryPhoneStore::new());
    let svc = MobileRemoteService::new(
        root.path(),
        Arc::clone(&host_keys),
        RevocationStore::open(root.path()).unwrap(),
        Arc::clone(&store) as Arc<dyn PairedPhoneStore>,
        Arc::new(Product::default()),
        ListenerConfig::default(),
    );
    let addr = svc.enable().await.unwrap();
    let pairing = svc.start_pairing("https://example.ts.net").unwrap();
    let qr = QrPayload::decode(&pairing.qr_uri).unwrap();
    let endpoint = RemoteEndpoint::LoopbackWs { port: addr.port() };
    let _paired = pair_with_host(&endpoint, &qr, &phone_keys, "Alice Phone", now_unix_ms())
        .await
        .unwrap();

    // Snapshot the app's paired-phone store (simulating an S1 backup of `<root>/host/`).
    let snapshot_records = store.list();
    assert_eq!(snapshot_records.len(), 1);

    // Revoke phone -> persisted under `<root>/remote/revocations.json` outside `<root>/host/`.
    svc.revoke_phone(&phone_id_str).await.unwrap();
    assert!(store.list().is_empty());
    svc.disable().await;

    // Simulate restoring the older backup snapshot that still contained the revoked phone.
    let restored_store = Arc::new(InMemoryPhoneStore::new());
    for rec in snapshot_records {
        restored_store.insert(rec).unwrap();
    }
    assert_eq!(restored_store.list().len(), 1);

    let restarted = MobileRemoteService::new(
        root.path(),
        host_keys,
        RevocationStore::open(root.path()).unwrap(),
        Arc::clone(&restored_store) as Arc<dyn PairedPhoneStore>,
        Arc::new(Product::default()),
        ListenerConfig::default(),
    );

    // Startup MUST prune the resurrected row and fence the phone.
    assert!(restored_store.list().is_empty());
    assert!(restarted.coordinator().is_fenced(&phone_id_str));
    let status = restarted
        .revocations()
        .phone_status(&phone_id, Some(new_public_key()));
    assert!(matches!(status, PhoneStatus::Revoked { .. }));
}

#[tokio::test]
async fn nothing_listens_before_enable_or_after_the_service_is_gone() {
    let dir = tempfile::tempdir().unwrap();
    let svc = host(dir.path()).service;
    let view = svc.view();
    assert!(!view.enabled && !view.listening && view.port.is_none());
    assert!(matches!(
        svc.start_pairing("https://tunnel.example"),
        Err(ListenerError::Disabled)
    ));

    let addr = svc.enable().await.unwrap();
    assert_eq!(addr.ip(), IpAddr::V4(Ipv4Addr::LOCALHOST));
    drop(TcpStream::connect(addr).await.unwrap());

    // An app that ends without `disable` must not leave the port open.
    drop(svc);
    soon(async {
        while TcpStream::connect(addr).await.is_ok() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
}

#[tokio::test]
async fn pairing_qr_survives_429_flood_and_inactive_returns_404() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(AtomicU64::new(1_700_000_000_000));
    let now = Arc::clone(&clock);
    let config = ListenerConfig {
        limiters: MobileAdmissionLimiterOptions {
            pairing: Some(TokenBucketConfig {
                messages_per_second: 1.0,
                burst: 2.0,
                max_tracked_keys: 1,
            }),
            ..MobileAdmissionLimiterOptions::default()
        },
        now: Arc::new(move || now.load(Ordering::SeqCst)),
        ..ListenerConfig::default()
    };
    let svc = host_with(dir.path(), host_keys(), config).service;
    let addr = svc.enable().await.unwrap();

    // No active QR -> 404.
    let resp = raw_http_send(
        addr.port(),
        &format!(
            "POST {MOBILE_REMOTE_PAIR_PATH} HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{{}}",
            addr.port()
        ),
    )
    .await;
    assert!(resp.starts_with("HTTP/1.1 404"), "resp={resp}");

    // Start pairing QR, exhaust burst with junk attempts, verify 429 + Retry-After, QR stays active!
    let pairing = svc.start_pairing("https://tunnel.example").unwrap();
    let mut saw_429 = false;
    for _ in 0..5 {
        let r = raw_http_send(
            addr.port(),
            &format!(
                "POST {MOBILE_REMOTE_PAIR_PATH} HTTP/1.1\r\nHost: tunnel.example\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{{}}"
            ),
        )
        .await;
        if r.starts_with("HTTP/1.1 429") {
            assert!(r.contains("Retry-After:"));
            saw_429 = true;
        }
    }
    assert!(saw_429, "expected 429 under pairing flood");
    assert!(svc.has_active_pairing(), "QR must survive 429 flood");

    clock.fetch_add(2_000, Ordering::SeqCst);
    let qr = QrPayload::decode(&pairing.qr_uri).unwrap();
    let phone = new_phone_keys();
    let paired = pair_with_host(
        &RemoteEndpoint::LoopbackWs { port: addr.port() },
        &qr,
        &phone,
        "Surviving Phone",
        clock.load(Ordering::SeqCst),
    )
    .await
    .unwrap();
    assert_eq!(paired.phone_id(), phone.id());
}

#[tokio::test]
async fn http_framing_smuggling_and_bad_upgrades_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let svc = host(dir.path()).service;
    let addr = svc.enable().await.unwrap();

    for (label, req, expected_prefix) in [
        (
            "cl+te",
            format!(
                "POST {MOBILE_REMOTE_PAIR_PATH} HTTP/1.1\r\nHost: x\r\nContent-Length: 2\r\nTransfer-Encoding: chunked\r\n\r\n{{}}"
            ),
            "HTTP/1.1 400",
        ),
        (
            "dup_cl",
            format!(
                "POST {MOBILE_REMOTE_PAIR_PATH} HTTP/1.1\r\nHost: x\r\nContent-Length: 2\r\nContent-Length: 2\r\n\r\n{{}}"
            ),
            "HTTP/1.1 400",
        ),
        (
            "dup_host",
            format!(
                "POST {MOBILE_REMOTE_PAIR_PATH} HTTP/1.1\r\nHost: a\r\nHost: b\r\nContent-Length: 0\r\n\r\n"
            ),
            "HTTP/1.1 400",
        ),
        (
            "header_name_outside_ascii",
            format!(
                "GET {MOBILE_REMOTE_WS_PATH} HTTP/1.1\r\nHost: x\r\naaaaaaaaa\u{e9}: 1\r\n\r\n"
            ),
            "HTTP/1.1 400",
        ),
        (
            "bare_lf",
            format!("GET {MOBILE_REMOTE_WS_PATH} HTTP/1.1\r\nHost: x\nX-Hidden: 1\r\n\r\n"),
            "HTTP/1.1 400",
        ),
        (
            "te_in_http_1_0",
            format!(
                "POST {MOBILE_REMOTE_PAIR_PATH} HTTP/1.0\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n"
            ),
            "HTTP/1.1 400",
        ),
        (
            "data_before_the_upgrade",
            format!(
                "GET {MOBILE_REMOTE_WS_PATH} HTTP/1.1\r\nHost: x\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\nearly"
            ),
            "HTTP/1.1 400",
        ),
        (
            "cookie_forbidden",
            format!(
                "POST {MOBILE_REMOTE_PAIR_PATH} HTTP/1.1\r\nHost: x\r\nCookie: sid=abc\r\nContent-Length: 0\r\n\r\n"
            ),
            "HTTP/1.1 403",
        ),
        (
            "origin_forbidden",
            format!(
                "POST {MOBILE_REMOTE_PAIR_PATH} HTTP/1.1\r\nHost: x\r\nOrigin: https://evil.example\r\nContent-Length: 0\r\n\r\n"
            ),
            "HTTP/1.1 403",
        ),
        (
            "dot_segment",
            "POST /remote/v1/../v1/pair HTTP/1.1\r\nHost: x\r\nContent-Length: 0\r\n\r\n"
                .to_owned(),
            "HTTP/1.1 404",
        ),
        (
            "query_string",
            format!(
                "POST {MOBILE_REMOTE_PAIR_PATH}?foo=1 HTTP/1.1\r\nHost: x\r\nContent-Length: 0\r\n\r\n"
            ),
            "HTTP/1.1 404",
        ),
        (
            "h2c_upgrade",
            format!(
                "GET {MOBILE_REMOTE_WS_PATH} HTTP/1.1\r\nHost: x\r\nUpgrade: h2c\r\nConnection: Upgrade\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n"
            ),
            "HTTP/1.1 400",
        ),
        (
            "bad_ws_upgrade",
            format!(
                "GET {MOBILE_REMOTE_WS_PATH} HTTP/1.1\r\nHost: x\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Version: 12\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n"
            ),
            "HTTP/1.1 400",
        ),
    ] {
        let resp = raw_http_send(addr.port(), &req).await;
        assert!(
            resp.starts_with(expected_prefix),
            "{label}: expected {expected_prefix}, got {resp}"
        );
    }
}

/// `usize::from_str_radix` takes a sign, and a tunnel may read the same line in another way.
#[tokio::test]
async fn a_chunk_size_has_only_hex_digits() {
    let dir = tempfile::tempdir().unwrap();
    let svc = host(dir.path()).service;
    let port = svc.enable().await.unwrap().port();
    svc.start_pairing("https://tunnel.example").unwrap();
    for (size, status) in [
        ("2\r\n", 403),
        ("+2\r\n", 400),
        (" 2\r\n", 400),
        ("\r\n", 400),
        ("2\n", 400),
    ] {
        let request = format!(
            "POST {MOBILE_REMOTE_PAIR_PATH} HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n{size}{{}}\r\n0\r\n\r\n"
        );
        let answer = raw_http_send(port, &request).await;
        assert!(
            answer.starts_with(&format!("HTTP/1.1 {status} ")),
            "{size:?}: {answer}"
        );
    }
}

/// The route is open to everybody on the internet while a QR code is shown.
#[tokio::test]
async fn a_request_that_does_not_end_loses_the_connection() {
    let dir = tempfile::tempdir().unwrap();
    let config = ListenerConfig {
        head_timeout: Duration::from_millis(200),
        ..ListenerConfig::default()
    };
    let svc = host_with(dir.path(), host_keys(), config).service;
    let addr = svc.enable().await.unwrap();
    svc.start_pairing("https://tunnel.example").unwrap();

    let head = format!("POST {MOBILE_REMOTE_PAIR_PATH} HTTP/1.1\r\nHost: x\r\n");
    let without_body = format!("{head}Content-Length: 10\r\n\r\n");
    for request in [head, without_body] {
        let mut stream = TcpStream::connect(addr).await.unwrap();
        stream.write_all(request.as_bytes()).await.unwrap();
        let mut answer = String::new();
        soon(stream.read_to_string(&mut answer)).await.unwrap();
        assert!(answer.starts_with("HTTP/1.1 408"), "{answer}");
    }
    assert!(svc.has_active_pairing());
}

#[tokio::test]
async fn encrypted_ws_round_trip_push_and_revocation_notice() {
    // Reject cleartext schemes on RemoteEndpoint::from_wss_url.
    assert!(RemoteEndpoint::from_wss_url("ws://example.ts.net").is_err());
    assert!(RemoteEndpoint::from_wss_url("http://example.ts.net").is_err());
    assert!(RemoteEndpoint::from_wss_url("https://user:pass@example.ts.net").is_err());
    assert!(RemoteEndpoint::from_wss_url("wss://example.ts.net").is_ok());

    let dir = tempfile::tempdir().unwrap();
    let bridge = Arc::new(Product::default());
    let store = Arc::new(InMemoryPhoneStore::new());
    let svc = MobileRemoteService::new(
        dir.path(),
        host_keys(),
        RevocationStore::open(dir.path()).unwrap(),
        Arc::clone(&store) as Arc<dyn PairedPhoneStore>,
        Arc::clone(&bridge) as Arc<dyn PhoneBridge>,
        ListenerConfig::default(),
    );
    let addr = svc.enable().await.unwrap();
    let endpoint = RemoteEndpoint::LoopbackWs { port: addr.port() };

    let pairing = svc.start_pairing("https://tunnel.example").unwrap();
    let qr = QrPayload::decode(&pairing.qr_uri).unwrap();
    let phone_keys = new_phone_keys();
    let paired = pair_with_host(&endpoint, &qr, &phone_keys, "iPhone 16", now_unix_ms())
        .await
        .unwrap();

    // QR is single-use: second redemption fails closed.
    let second = pair_with_host(&endpoint, &qr, &new_phone_keys(), "Attacker", now_unix_ms()).await;
    assert!(second.is_err());

    let mut client = PhoneClient::connect(&endpoint, &paired, Arc::clone(&phone_keys), false)
        .await
        .unwrap();
    assert!(client.is_active());

    let status = client.call("status", json!({})).await.unwrap();
    assert_eq!(status["ok"], true);
    assert_eq!(status["result"]["state"], "running");

    // What the product refuses gets the answer of the product, and does not run.
    let refused = client.call("bot.save", json!({})).await.unwrap();
    assert_eq!(refused["code"], "remote_method_forbidden");
    assert_eq!(*bridge.calls.lock(), ["status"]);

    // The phone never sees the event that the product keeps from it.
    let tx = svc.event_sender();
    tx.send(json!({ "event": "watch.auth", "verificationUrl": "https://login.example" }));
    tx.send(json!({ "kind": "changed", "seq": 9 }));
    let inbound = tokio::time::timeout(Duration::from_secs(2), client.next_inbound())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        inbound,
        PhoneInbound::Event(json!({ "kind": "changed", "seq": 9 }))
    );

    // Desktop revocation pushes a Host-authenticated signed RevocationNotice mid-session.
    let phone_id_str = phone_keys.id().to_string();
    svc.revoke_phone(&phone_id_str).await.unwrap();
    let revoked = tokio::time::timeout(Duration::from_secs(2), client.next_inbound())
        .await
        .unwrap()
        .unwrap();
    assert!(
        matches!(revoked, PhoneInbound::Revoked { .. }),
        "got {revoked:?}"
    );

    // Reconnecting with the revoked phone gets a Host-authenticated RevocationNotice.
    let reconnect = PhoneClient::connect(&endpoint, &paired, Arc::clone(&phone_keys), true).await;
    assert!(matches!(reconnect, Err(ClientError::Revoked { .. })));

    // Unknown phone gets generic rejection (never learns revocation status).
    let unknown_keys = new_phone_keys();
    let mut forged_paired_json: HashMap<String, Value> =
        serde_json::from_str(&serde_json::to_string(&paired).unwrap()).unwrap();
    forged_paired_json.insert(
        "phoneId".to_owned(),
        Value::String(unknown_keys.id().to_string()),
    );
    let forged_paired =
        serde_json::from_value(Value::Object(forged_paired_json.into_iter().collect())).unwrap();
    let unknown_conn = PhoneClient::connect(&endpoint, &forged_paired, unknown_keys, false).await;
    assert!(!matches!(unknown_conn, Err(ClientError::Revoked { .. })));
    assert!(unknown_conn.is_err());

    svc.disable().await;
}

#[tokio::test]
async fn pair_with_host_decodes_chunked_response_without_waiting_for_eof() {
    let dir = tempfile::tempdir().unwrap();
    let bridge = Arc::new(Product::default());
    let store = Arc::new(InMemoryPhoneStore::new());
    let svc = MobileRemoteService::new(
        dir.path(),
        host_keys(),
        RevocationStore::open(dir.path()).unwrap(),
        Arc::clone(&store) as Arc<dyn PairedPhoneStore>,
        Arc::clone(&bridge) as Arc<dyn PhoneBridge>,
        ListenerConfig::default(),
    );
    let host_addr = svc.enable().await.unwrap();
    let pairing = svc.start_pairing("https://chunked-tunnel.example").unwrap();
    let qr = QrPayload::decode(&pairing.qr_uri).unwrap();

    // Reverse proxy accepting POST /remote/v1/pair, verifying User-Agent, forwarding to the Host,
    // and returning Transfer-Encoding: chunked while keeping the TCP socket open.
    let proxy = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
        .await
        .unwrap();
    let proxy_port = proxy.local_addr().unwrap().port();
    let hold_open = Arc::new(tokio::sync::Notify::new());
    let hold_open_srv = Arc::clone(&hold_open);
    let proxy_task = tokio::spawn(async move {
        let (mut client_sock, _) = proxy.accept().await.unwrap();
        let mut req_buf = Vec::new();
        let mut tmp_buf = [0u8; 4096];
        let mut content_len = 0usize;
        let head_end = loop {
            let n = client_sock.read(&mut tmp_buf).await.unwrap();
            assert!(n > 0);
            req_buf.extend_from_slice(&tmp_buf[..n]);
            if let Some(pos) = req_buf.windows(4).position(|w| w == b"\r\n\r\n") {
                let head = std::str::from_utf8(&req_buf[..pos]).unwrap();
                assert!(
                    head.to_ascii_lowercase()
                        .contains("user-agent: bokiremote/"),
                    "missing User-Agent header: {head}"
                );
                for line in head.lines().skip(1) {
                    if let Some((k, v)) = line.split_once(':')
                        && k.trim().eq_ignore_ascii_case("content-length")
                    {
                        content_len = v.trim().parse().unwrap();
                    }
                }
                break pos + 4;
            }
        };
        while req_buf.len() < head_end + content_len {
            let n = client_sock.read(&mut tmp_buf).await.unwrap();
            assert!(n > 0);
            req_buf.extend_from_slice(&tmp_buf[..n]);
        }
        let req_body = &req_buf[head_end..head_end + content_len];

        let mut upstream = TcpStream::connect(host_addr).await.unwrap();
        let fwd = format!(
            "POST /remote/v1/pair HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            host_addr.port(),
            req_body.len()
        );
        upstream.write_all(fwd.as_bytes()).await.unwrap();
        upstream.write_all(req_body).await.unwrap();
        upstream.flush().await.unwrap();
        let mut up_resp = Vec::new();
        upstream.read_to_end(&mut up_resp).await.unwrap();
        let split = up_resp.windows(4).position(|w| w == b"\r\n\r\n").unwrap();
        let body = &up_resp[split + 4..];
        let mid = body.len() / 2;
        let chunked = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nTransfer-Encoding: chunked\r\nConnection: keep-alive\r\n\r\n{:x}\r\n{}\r\n{:x}\r\n{}\r\n0\r\n\r\n",
            mid,
            std::str::from_utf8(&body[..mid]).unwrap(),
            body.len() - mid,
            std::str::from_utf8(&body[mid..]).unwrap(),
        );
        client_sock.write_all(chunked.as_bytes()).await.unwrap();
        client_sock.flush().await.unwrap();
        hold_open_srv.notified().await;
    });

    let phone_keys = new_phone_keys();
    let endpoint = RemoteEndpoint::LoopbackWs { port: proxy_port };
    let paired = tokio::time::timeout(
        Duration::from_secs(2),
        pair_with_host(
            &endpoint,
            &qr,
            &phone_keys,
            "Chunked Test Phone",
            now_unix_ms(),
        ),
    )
    .await
    .expect("chunked pair must return without waiting for EOF")
    .expect("chunked pair succeeds");
    let direct_endpoint = RemoteEndpoint::LoopbackWs {
        port: host_addr.port(),
    };
    let client = PhoneClient::connect(&direct_endpoint, &paired, Arc::clone(&phone_keys), false)
        .await
        .expect("paired credentials authenticate against Host");
    assert!(client.is_active());
    client.close().await;

    hold_open.notify_one();
    proxy_task.await.unwrap();
    svc.disable().await;
}

#[test]
fn origin_gate_and_stored_pairing_round_trip() {
    let host_keys = host_keys();
    let secret = PairingSecret::from_bytes([7u8; 16]);
    let qr = QrPayload::new(
        "https://tunnel.example",
        host_keys.identity().clone(),
        secret,
    )
    .unwrap();

    // Empty input uses pinned QR host URL.
    assert_eq!(
        resolve_pairing_endpoint("", &qr, false).unwrap(),
        RemoteEndpoint::from_wss_url("https://tunnel.example").unwrap()
    );
    // Exact origin match succeeds (`wss://` and trailing slash canonicalize equally).
    assert_eq!(
        resolve_pairing_endpoint("wss://tunnel.example/", &qr, false).unwrap(),
        RemoteEndpoint::from_wss_url("https://tunnel.example").unwrap()
    );
    // Wrong HTTPS origin fails closed with OriginMismatch.
    assert!(matches!(
        resolve_pairing_endpoint("https://evil.example", &qr, true),
        Err(ClientError::OriginMismatch { .. })
    ));
    // Cleartext loopback allowed ONLY when `allow_loopback_override` is true.
    assert!(matches!(
        resolve_pairing_endpoint("http://127.0.0.1:48210", &qr, false),
        Err(ClientError::InvalidEndpoint)
    ));
    assert_eq!(
        resolve_pairing_endpoint("http://127.0.0.1:48210", &qr, true).unwrap(),
        RemoteEndpoint::LoopbackWs { port: 48210 }
    );
    // LAN IP rejected even when loopback override is enabled.
    assert!(matches!(
        resolve_pairing_endpoint("http://192.168.1.10:48210", &qr, true),
        Err(ClientError::InvalidEndpoint)
    ));

    // StoredPhonePairing round-trip preserves signing identity and loopback override.
    let (signing, keys) = generate_phone_keypair();
    let mut rng = support::rng();
    let (_req, mut pending) = byok_wire::direct_channel::PendingPairing::start(
        &qr,
        &keys,
        "Test",
        now_unix_ms(),
        &mut rng,
    )
    .unwrap();
    let now = now_unix_ms();
    let req_msg = byok_wire::direct_channel::redeem(
        &_req,
        &host_keys,
        &qr,
        now + 60_000,
        serde_json::Map::new(),
        now,
    )
    .unwrap();
    let confirm = req_msg.confirm(now).unwrap();
    let paired = pending.finish(&confirm).unwrap();

    assert_eq!(
        resolve_paired_endpoint(Some("http://127.0.0.1:48210"), &paired, true).unwrap(),
        RemoteEndpoint::LoopbackWs { port: 48210 }
    );
    let stored = StoredPhonePairing::new(
        &signing,
        paired.clone(),
        Some("http://127.0.0.1:48210".to_owned()),
    );
    let json = stored.to_json_zeroizing().unwrap();
    let (restored_keys, restored_paired, restored_override) =
        StoredPhonePairing::from_json(&json).unwrap();
    assert_eq!(restored_keys.id(), keys.id());
    assert_eq!(restored_paired.host_url(), paired.host_url());
    assert_eq!(restored_override.as_deref(), Some("http://127.0.0.1:48210"));
}

#[tokio::test]
async fn managed_connection_multiplexes_call_and_revocation_without_deadlock() {
    let dir = tempfile::tempdir().unwrap();
    let bridge = Arc::new(Product::default());
    let store = Arc::new(InMemoryPhoneStore::new());
    let svc = MobileRemoteService::new(
        dir.path(),
        host_keys(),
        RevocationStore::open(dir.path()).unwrap(),
        Arc::clone(&store) as Arc<dyn PairedPhoneStore>,
        Arc::clone(&bridge) as Arc<dyn PhoneBridge>,
        ListenerConfig::default(),
    );
    let addr = svc.enable().await.unwrap();
    let pairing = svc.start_pairing("https://managed.example").unwrap();
    let qr = QrPayload::decode(&pairing.qr_uri).unwrap();
    let endpoint = RemoteEndpoint::LoopbackWs { port: addr.port() };
    let (_sk, phone_keys) = generate_phone_keypair();
    let paired = pair_with_host(&endpoint, &qr, &phone_keys, "Managed Phone", now_unix_ms())
        .await
        .unwrap();

    let (conn, mut rx) = connect_managed(&endpoint, &paired, Arc::clone(&phone_keys), true)
        .await
        .unwrap();
    let status = conn.call("status", json!({})).await.unwrap();
    assert_eq!(status["ok"], true);

    svc.event_sender()
        .send(json!({ "kind": "changed", "seq": 1 }));
    let ev = tokio::time::timeout(Duration::from_secs(2), rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        ev,
        PhoneInbound::Event(json!({ "kind": "changed", "seq": 1 }))
    );

    let phone_id = phone_keys.id().to_string();
    svc.revoke_phone(&phone_id).await.unwrap();
    let revoked = tokio::time::timeout(Duration::from_secs(2), rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(revoked, PhoneInbound::Revoked { .. }));
    assert!(conn.call("status", json!({})).await.is_err());

    svc.disable().await;
}

#[tokio::test]
async fn file_phone_store_and_host_keys_survive_service_restart() {
    let dir = tempfile::tempdir().unwrap();
    let (host_mat, _sign_key, host_keys) = HostKeyMaterial::generate().unwrap();
    let saved_raw = *host_mat.as_bytes();
    let expected_host_key_id = host_keys.identity().id();

    let revocations = RevocationStore::open(dir.path()).unwrap();
    let phone_store = Arc::new(FilePhoneStore::open(dir.path(), &revocations).unwrap());
    assert_eq!(phone_store.path(), phones_path(dir.path()));

    let bridge = Arc::new(Product::default());
    let svc = MobileRemoteService::new(
        dir.path(),
        Arc::clone(&host_keys),
        revocations.clone(),
        Arc::clone(&phone_store) as Arc<dyn PairedPhoneStore>,
        Arc::clone(&bridge) as Arc<dyn PhoneBridge>,
        ListenerConfig::default(),
    );
    let addr = svc.enable().await.unwrap();
    let pairing = svc.start_pairing("https://persist.example").unwrap();
    let qr = QrPayload::decode(&pairing.qr_uri).unwrap();
    let endpoint = RemoteEndpoint::LoopbackWs { port: addr.port() };
    let phone_keys = new_phone_keys();
    let phone_id = phone_keys.id().to_string();
    let paired = pair_with_host(
        &endpoint,
        &qr,
        &phone_keys,
        "Persisted Phone",
        now_unix_ms(),
    )
    .await
    .unwrap();

    // First WS connection triggers `touch_seen` and persists `lastSeenAtMs`.
    let mut client = PhoneClient::connect(&endpoint, &paired, Arc::clone(&phone_keys), false)
        .await
        .unwrap();
    let status = client.call("status", json!({})).await.unwrap();
    assert_eq!(status["ok"], true);
    client.close().await;

    let first_seen = phone_store.get(&phone_id).unwrap().last_seen_at_ms.unwrap();
    // `touch_seen` must remain monotonic.
    phone_store.touch_seen(&phone_id, first_seen.saturating_sub(5));
    assert_eq!(
        phone_store.get(&phone_id).unwrap().last_seen_at_ms,
        Some(first_seen)
    );
    let bumped = first_seen.saturating_add(1_000);
    phone_store.touch_seen(&phone_id, bumped);
    assert_eq!(
        phone_store.get(&phone_id).unwrap().last_seen_at_ms,
        Some(bumped)
    );

    let on_disk = std::fs::read_to_string(phones_path(dir.path())).unwrap();
    let parsed: Value = serde_json::from_str(&on_disk).unwrap();
    assert_eq!(parsed["schemaVersion"], 1);
    assert_eq!(parsed["phones"].as_array().unwrap().len(), 1);
    assert!(!on_disk.contains(&hex_encode_bytes(&saved_raw[..32])));
    assert!(!on_disk.contains(&hex_encode_bytes(&saved_raw[32..])));

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let dir_mode = std::fs::metadata(dir.path().join("remote"))
            .unwrap()
            .permissions()
            .mode()
            & 0o777;
        let file_mode = std::fs::metadata(phones_path(dir.path()))
            .unwrap()
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(dir_mode, 0o700);
        assert_eq!(file_mode, 0o600);
    }

    svc.disable().await;
    drop(svc);
    drop(phone_store);
    drop(revocations);

    // Re-open on the exact same root with restored HostKeyMaterial and FilePhoneStore.
    let (_restored_mat, _restored_sign, restored_keys) =
        HostKeyMaterial::from_bytes(&saved_raw).unwrap();
    assert_eq!(restored_keys.identity().id(), expected_host_key_id);

    let revocations2 = RevocationStore::open(dir.path()).unwrap();
    let phone_store2 = Arc::new(FilePhoneStore::open(dir.path(), &revocations2).unwrap());
    let loaded = phone_store2.get(&phone_id).unwrap();
    assert_eq!(loaded.label, "Persisted Phone");
    assert_eq!(loaded.last_seen_at_ms, Some(bumped));

    let svc2 = MobileRemoteService::new(
        dir.path(),
        restored_keys,
        revocations2.clone(),
        Arc::clone(&phone_store2) as Arc<dyn PairedPhoneStore>,
        Arc::clone(&bridge) as Arc<dyn PhoneBridge>,
        ListenerConfig::default(),
    );
    assert_eq!(svc2.host_keys().identity().id(), expected_host_key_id);
    let addr2 = svc2.enable().await.unwrap();
    let endpoint2 = RemoteEndpoint::LoopbackWs { port: addr2.port() };

    let mut client2 = PhoneClient::connect(&endpoint2, &paired, Arc::clone(&phone_keys), false)
        .await
        .unwrap();
    let status2 = client2.call("status", json!({})).await.unwrap();
    assert_eq!(status2["ok"], true);
    client2.close().await;
    svc2.disable().await;
}

#[tokio::test]
async fn file_phone_store_revocation_dominates_across_restart() {
    let dir = tempfile::tempdir().unwrap();
    let (host_mat, _sign_key, host_keys) = HostKeyMaterial::generate().unwrap();
    let saved_raw = *host_mat.as_bytes();

    let revocations = RevocationStore::open(dir.path()).unwrap();
    let phone_store = Arc::new(FilePhoneStore::open(dir.path(), &revocations).unwrap());
    let bridge = Arc::new(Product::default());
    let svc = MobileRemoteService::new(
        dir.path(),
        Arc::clone(&host_keys),
        revocations.clone(),
        Arc::clone(&phone_store) as Arc<dyn PairedPhoneStore>,
        Arc::clone(&bridge) as Arc<dyn PhoneBridge>,
        ListenerConfig::default(),
    );
    let addr = svc.enable().await.unwrap();
    let pairing = svc.start_pairing("https://revoke-persist.example").unwrap();
    let qr = QrPayload::decode(&pairing.qr_uri).unwrap();
    let endpoint = RemoteEndpoint::LoopbackWs { port: addr.port() };
    let phone_keys = new_phone_keys();
    let phone_id = phone_keys.id().to_string();
    let paired = pair_with_host(&endpoint, &qr, &phone_keys, "Doomed Phone", now_unix_ms())
        .await
        .unwrap();

    // Snapshot phones.json before revocation to simulate backup rollback.
    let stale_record = phone_store.get(&phone_id).unwrap();
    let stale_snapshot = std::fs::read(phones_path(dir.path())).unwrap();

    svc.revoke_phone(&phone_id).await.unwrap();
    assert!(phone_store.get(&phone_id).is_none());

    // Inserting a revoked phone into FilePhoneStore via the shared ledger fails closed.
    let insert_err = phone_store.insert(stale_record).unwrap_err();
    assert!(insert_err.contains("revoked"));

    svc.disable().await;
    drop(svc);
    drop(phone_store);
    drop(revocations);

    // Roll back stale phones.json snapshot onto disk.
    std::fs::write(phones_path(dir.path()), &stale_snapshot).unwrap();

    let revocations2 = RevocationStore::open(dir.path()).unwrap();
    let phone_store2 = Arc::new(FilePhoneStore::open(dir.path(), &revocations2).unwrap());
    assert!(phone_store2.list().is_empty());

    let cleaned: Value =
        serde_json::from_str(&std::fs::read_to_string(phones_path(dir.path())).unwrap()).unwrap();
    assert_eq!(cleaned["phones"], json!([]));

    let (_mat2, _sk2, host_keys2) = HostKeyMaterial::from_bytes(&saved_raw).unwrap();
    let svc2 = MobileRemoteService::new(
        dir.path(),
        host_keys2,
        revocations2.clone(),
        Arc::clone(&phone_store2) as Arc<dyn PairedPhoneStore>,
        Arc::clone(&bridge) as Arc<dyn PhoneBridge>,
        ListenerConfig::default(),
    );
    let addr2 = svc2.enable().await.unwrap();
    let endpoint2 = RemoteEndpoint::LoopbackWs { port: addr2.port() };
    let err = PhoneClient::connect(&endpoint2, &paired, Arc::clone(&phone_keys), false)
        .await
        .err()
        .unwrap();
    assert!(matches!(err, ClientError::Revoked { .. }));
    svc2.disable().await;
}

#[test]
fn file_phone_store_fails_closed_on_corrupt_symlink_and_invalid_entries() {
    let (phone_signing, phone_keys) = generate_phone_keypair();
    let phone_id = phone_keys.id().to_string();
    let pub_hex = hex_encode_bytes(&phone_signing.public_key().to_bytes());
    let (other_signing, _other_keys) = generate_phone_keypair();
    let other_pub_hex = hex_encode_bytes(&other_signing.public_key().to_bytes());

    let bad_payloads = [
        "{not-json".to_owned(),
        json!({ "schemaVersion": 2, "phones": [] }).to_string(),
        json!({ "schemaVersion": 1, "phones": [], "extra": true }).to_string(),
        json!({
            "schemaVersion": 1,
            "phones": [{
                "phoneId": phone_id,
                "label": "A",
                "signingKeyHex": pub_hex,
                "pairedAtMs": 1000,
                "lastSeenAtMs": null,
                "unexpected": 1
            }]
        })
        .to_string(),
        json!({
            "schemaVersion": 1,
            "phones": [
                {
                    "phoneId": phone_id,
                    "label": "A",
                    "signingKeyHex": pub_hex,
                    "pairedAtMs": 1000,
                    "lastSeenAtMs": null
                },
                {
                    "phoneId": phone_id,
                    "label": "B",
                    "signingKeyHex": pub_hex,
                    "pairedAtMs": 2000,
                    "lastSeenAtMs": null
                }
            ]
        })
        .to_string(),
        json!({
            "schemaVersion": 1,
            "phones": [{
                "phoneId": "bad-phone-id",
                "label": "A",
                "signingKeyHex": pub_hex,
                "pairedAtMs": 1000,
                "lastSeenAtMs": null
            }]
        })
        .to_string(),
        json!({
            "schemaVersion": 1,
            "phones": [{
                "phoneId": phone_id,
                "label": "Mismatched Key",
                "signingKeyHex": other_pub_hex,
                "pairedAtMs": 1000,
                "lastSeenAtMs": null
            }]
        })
        .to_string(),
    ];

    for payload in bad_payloads {
        let dir = tempfile::tempdir().unwrap();
        let remote_dir = dir.path().join("remote");
        std::fs::create_dir_all(&remote_dir).unwrap();
        std::fs::write(phones_path(dir.path()), payload).unwrap();
        let revocations = RevocationStore::open(dir.path()).unwrap();
        let err = FilePhoneStore::open(dir.path(), &revocations).unwrap_err();
        assert!(matches!(err, PhoneStoreError::Damaged { .. }));
    }

    // Directory in place of phones.json fails closed as non-regular file.
    {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(phones_path(dir.path())).unwrap();
        let revocations = RevocationStore::open(dir.path()).unwrap();
        let err = FilePhoneStore::open(dir.path(), &revocations).unwrap_err();
        assert!(matches!(err, PhoneStoreError::Damaged { .. }));
    }

    #[cfg(unix)]
    {
        // Symlinked phones.json fails closed.
        let dir = tempfile::tempdir().unwrap();
        let remote_dir = dir.path().join("remote");
        std::fs::create_dir_all(&remote_dir).unwrap();
        let target = dir.path().join("real-phones.json");
        std::fs::write(
            &target,
            json!({ "schemaVersion": 1, "phones": [] }).to_string(),
        )
        .unwrap();
        std::os::unix::fs::symlink(&target, phones_path(dir.path())).unwrap();
        let revocations = RevocationStore::open(dir.path()).unwrap();
        let err = FilePhoneStore::open(dir.path(), &revocations).unwrap_err();
        assert!(matches!(err, PhoneStoreError::Damaged { .. }));

        // Symlinked remote/ directory fails closed.
        let dir2 = tempfile::tempdir().unwrap();
        let real_remote = dir2.path().join("real-remote");
        std::fs::create_dir_all(&real_remote).unwrap();
        std::os::unix::fs::symlink(&real_remote, dir2.path().join("remote")).unwrap();
        let revocations2 = RevocationStore::open(dir2.path());
        assert!(revocations2.is_err());
        let empty_revocations_dir = tempfile::tempdir().unwrap();
        let revocations3 = RevocationStore::open(empty_revocations_dir.path()).unwrap();
        let err2 = FilePhoneStore::open(dir2.path(), &revocations3).unwrap_err();
        assert!(matches!(err2, PhoneStoreError::Damaged { .. }));
    }
}

#[test]
fn host_key_material_validation_and_redacted_debug() {
    for bad_len in [0usize, 32, 63, 65] {
        let buf = vec![1u8; bad_len];
        let err = HostKeyMaterial::from_bytes(&buf).unwrap_err();
        assert_eq!(
            err,
            HostKeyError::InvalidLength {
                expected: 64,
                actual: bad_len
            }
        );
    }

    let (mat, sign_key, host_keys) = HostKeyMaterial::generate().unwrap();
    let raw = *mat.as_bytes();

    // Zero signing scalar rejected.
    let mut zero_sign = raw;
    zero_sign[..32].fill(0);
    assert!(matches!(
        HostKeyMaterial::from_bytes(&zero_sign),
        Err(HostKeyError::InvalidSigningKey(_))
    ));

    // Zero KEM scalar rejected.
    let mut zero_kem = raw;
    zero_kem[32..].fill(0);
    assert!(matches!(
        HostKeyMaterial::from_bytes(&zero_kem),
        Err(HostKeyError::InvalidKemKey(_))
    ));

    // Equal signing and KEM keys rejected.
    let mut equal = [0u8; 64];
    equal[..32].copy_from_slice(&raw[..32]);
    equal[32..].copy_from_slice(&raw[..32]);
    assert!(matches!(
        HostKeyMaterial::from_bytes(&equal),
        Err(HostKeyError::InvalidHostKeys(_))
    ));

    // Valid round-trip preserves exact HostKeyId and signing public key.
    let (mat2, sign_key2, host_keys2) = HostKeyMaterial::from_bytes(&raw).unwrap();
    assert_eq!(host_keys2.identity().id(), host_keys.identity().id());
    assert_eq!(sign_key2.public_key(), sign_key.public_key());
    assert_eq!(mat2.as_bytes(), &raw);

    // Debug output redacts all secret key bytes.
    let dbg = format!("{mat2:?}");
    assert!(dbg.contains("[REDACTED]"));
    assert!(!dbg.contains(&hex_encode_bytes(&raw[..8])));
    assert!(!dbg.contains(&hex_encode_bytes(&raw[32..40])));
}

/// Less than one answer to `thread.report`, and much more than a few heartbeats.
const REPORT_BYTES: usize = 20_000;

/// Forwards to the port, and counts the bytes on their way to the phone.
async fn counting_tunnel(to: u16) -> (u16, Arc<AtomicUsize>) {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let carried = Arc::new(AtomicUsize::new(0));
    let count = Arc::clone(&carried);
    tokio::spawn(async move {
        while let Ok((phone, _)) = listener.accept().await {
            let host = TcpStream::connect((Ipv4Addr::LOCALHOST, to)).await.unwrap();
            let (mut from_phone, mut to_phone) = phone.into_split();
            let (mut from_host, mut to_host) = host.into_split();
            tokio::spawn(async move { tokio::io::copy(&mut from_phone, &mut to_host).await });
            let count = Arc::clone(&count);
            tokio::spawn(async move {
                let mut part = [0; 4096];
                while let Ok(read @ 1..) = from_host.read(&mut part).await {
                    count.fetch_add(read, Ordering::SeqCst);
                    to_phone.write_all(&part[..read]).await.unwrap();
                }
            });
        }
    });
    (port, carried)
}

/// How much of a large answer came through the tunnel.
async fn report_through(connection: &PhoneConnection, carried: &AtomicUsize) -> usize {
    let before = carried.load(Ordering::SeqCst);
    let report = soon(connection.call("thread.report", json!({}))).await;
    assert_eq!(report.unwrap()["ok"], true);
    carried.load(Ordering::SeqCst) - before
}

#[tokio::test]
async fn a_direct_route_takes_the_calls_between_two_of_them_and_gives_them_back() {
    // Default OFF.
    assert!(!LanDirectConfig::default().enabled);

    let dir = tempfile::tempdir().unwrap();
    let host_keys = host_keys();
    let bridge = Arc::new(Product::default());
    let svc = MobileRemoteService::new(
        dir.path(),
        host_keys,
        RevocationStore::open(dir.path()).unwrap(),
        Arc::new(InMemoryPhoneStore::new()),
        Arc::clone(&bridge) as Arc<dyn PhoneBridge>,
        ListenerConfig::default(),
    );

    let tunnel_addr = svc.enable().await.unwrap();
    assert!(svc.lan_direct_routes().is_empty());

    // Opt-in with manual userspace Tailnet IP (`100.64.10.20:49152`).
    let direct_addr = svc
        .enable_lan_direct(LanDirectConfig {
            enabled: true,
            preferred_port: 0,
            manual_tailnet_addr: Some("100.64.10.20:49152".to_owned()),
        })
        .await
        .unwrap()
        .expect("direct listener binds when enabled");
    assert!(
        svc.lan_direct_routes()
            .iter()
            .any(|r| r.addr == "100.64.10.20:49152" && r.kind == RouteKind::Tailnet)
    );

    let pairing = svc.start_pairing("https://tunnel.example").unwrap();
    let qr = QrPayload::decode(&pairing.qr_uri).unwrap();
    // Direct listener MUST reject `/remote/v1/pair` with `404` (WS-only), also while a QR code
    // is shown.
    let mut sock = TcpStream::connect((Ipv4Addr::LOCALHOST, direct_addr.port()))
        .await
        .unwrap();
    let req = format!(
        "POST {MOBILE_REMOTE_PAIR_PATH} HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{{}}",
        direct_addr.port()
    );
    sock.write_all(req.as_bytes()).await.unwrap();
    let mut resp = String::new();
    sock.read_to_string(&mut resp).await.unwrap();
    assert!(resp.starts_with("HTTP/1.1 404 "), "got: {resp}");

    // Pair over loopback tunnel and connect with fast heartbeat & loopback direct enabled.
    let endpoint = RemoteEndpoint::LoopbackWs {
        port: tunnel_addr.port(),
    };
    let (_pk, phone_keys) = generate_phone_keypair();
    let paired = pair_with_host(&endpoint, &qr, &phone_keys, "Direct Phone", now_unix_ms())
        .await
        .unwrap();

    // Clear routes first so initial route stays TunnelOrRelay.
    svc.push_direct_routes(Vec::new());
    let (tunnel_port, carried) = counting_tunnel(tunnel_addr.port()).await;
    let (conn, _rx) = connect_managed_with_options(
        &RemoteEndpoint::LoopbackWs { port: tunnel_port },
        &paired,
        Arc::clone(&phone_keys),
        true,
        PhoneConnectionOptions {
            heartbeat_interval: Duration::from_millis(200),
            heartbeat_timeout: Duration::from_millis(600),
            direct_probe_timeout: Duration::from_secs(2),
            enable_direct_upgrade: true,
            allow_loopback_direct: true,
        },
    )
    .await
    .unwrap();
    let mut route_rx = conn.subscribe_route();
    assert_eq!(conn.active_route(), ActiveTransportRoute::TunnelOrRelay);

    // Hold one RPC in flight to prove hot-swap waits for the idle window (`in_flight_rpcs == 0`).
    let (entered, release) = bridge.hold_next_call();
    let call_conn = conn.clone();
    let in_flight = tokio::spawn(async move { call_conn.call("status", json!({})).await });
    entered.notified().await;

    let direct_sock = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), direct_addr.port());
    svc.push_direct_routes(vec![DirectRoute {
        addr: direct_sock.to_string(),
        kind: RouteKind::Tailnet,
    }]);
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(
        conn.active_route(),
        ActiveTransportRoute::TunnelOrRelay,
        "must not hot-swap while an RPC is in flight"
    );

    release.notify_one();
    assert_eq!(in_flight.await.unwrap().unwrap()["ok"], true);

    tokio::time::timeout(Duration::from_secs(2), async {
        while *route_rx.borrow() != ActiveTransportRoute::TailnetDirect(direct_sock) {
            route_rx.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
    assert!(report_through(&conn, &carried).await < REPORT_BYTES);

    // Drop Direct listener -> seamless fallback to TunnelOrRelay; RPCs continue working.
    svc.disable_lan_direct().await;
    tokio::time::timeout(Duration::from_secs(2), async {
        while *route_rx.borrow() != ActiveTransportRoute::TunnelOrRelay {
            route_rx.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
    assert!(report_through(&conn, &carried).await >= REPORT_BYTES);

    // Also verify LAN route maps to ActiveTransportRoute::LanDirect.
    let lan_addr = svc
        .enable_lan_direct(LanDirectConfig {
            enabled: true,
            preferred_port: 0,
            manual_tailnet_addr: None,
        })
        .await
        .unwrap()
        .unwrap();
    let lan_sock = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), lan_addr.port());
    svc.push_direct_routes(vec![DirectRoute {
        addr: lan_sock.to_string(),
        kind: RouteKind::Lan,
    }]);
    tokio::time::timeout(Duration::from_secs(2), async {
        while !matches!(*route_rx.borrow(), ActiveTransportRoute::LanDirect(s) if s.port() == lan_addr.port()) {
            route_rx.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
    assert_eq!(conn.call("status", json!({})).await.unwrap()["ok"], true);

    conn.close();
    svc.disable().await;
}

#[tokio::test]
async fn revocation_waits_for_a_write_that_runs_and_not_for_a_read() {
    for (method, waits) in [("thread.send", true), ("status", false)] {
        let dir = tempfile::tempdir().unwrap();
        let Host {
            service, product, ..
        } = host(dir.path());
        let service = Arc::new(service);
        let port = service.enable().await.unwrap().port();
        let endpoint = RemoteEndpoint::LoopbackWs { port };
        let phone = pair(&service, &endpoint).await;
        let (connection, _inbound) =
            connect_managed(&endpoint, &phone.paired, Arc::clone(&phone.keys), true)
                .await
                .unwrap();

        let (entered, release) = product.hold_next_call();
        let call = tokio::spawn(async move { connection.call(method, json!({ "n": 1 })).await });
        soon(entered.notified()).await;

        let id = phone.keys.id().to_string();
        let mut revoking = tokio::spawn({
            let service = Arc::clone(&service);
            let id = id.clone();
            async move { service.revoke_phone(&id).await }
        });
        let early = tokio::time::timeout(Duration::from_millis(300), &mut revoking).await;
        assert_eq!(early.is_err(), waits, "{method}");
        // An app that ends now must not start again with the phone paired.
        let on_disk = RevocationStore::open(dir.path()).unwrap();
        assert!(on_disk.is_revoked(&id), "{method}");
        release.notify_one();
        match early {
            Ok(revoked) => {
                revoked.unwrap().unwrap();
            }
            Err(_) => {
                soon(revoking).await.unwrap().unwrap();
                assert_eq!(product.written.lock().len(), 1);
            }
        }
        // Even the result of a call that ran is no longer for this phone.
        assert!(soon(call).await.unwrap().is_err(), "{method}");
    }
}

#[test]
fn a_relay_room_is_an_endpoint_only_for_its_own_host() {
    let host_keys = host_keys();
    let host_key_id = host_keys.identity().id().to_string();
    let secret = PairingSecret::from_bytes([9u8; 16]);
    let qr_url = format!("https://relay.example/relay/v1/room/{host_key_id}");
    let qr = QrPayload::new(&qr_url, host_keys.identity().clone(), secret).unwrap();
    assert_eq!(
        resolve_pairing_endpoint("", &qr, false).unwrap(),
        RemoteEndpoint::from_wss_url(&qr_url).unwrap()
    );
    assert_eq!(
        resolve_pairing_endpoint(
            &format!("http://127.0.0.1:8787/relay/v1/room/{host_key_id}"),
            &qr,
            true
        )
        .unwrap(),
        RemoteEndpoint::LoopbackRelay {
            port: 8787,
            room_path: format!("/relay/v1/room/{host_key_id}"),
        }
    );
    assert!(matches!(
        resolve_pairing_endpoint(
            &format!("http://127.0.0.1:8787/relay/v1/room/{host_key_id}"),
            &qr,
            false
        ),
        Err(ClientError::InvalidEndpoint)
    ));
    assert!(matches!(
        resolve_pairing_endpoint("http://127.0.0.1:8787/relay/v1/room/wrong", &qr, true),
        Err(ClientError::InvalidEndpoint)
    ));
    assert!(matches!(
        resolve_pairing_endpoint("http://192.168.1.5:8787/relay/v1/room/wrong", &qr, true),
        Err(ClientError::InvalidEndpoint)
    ));
    let loopback_qr_url = format!("http://127.0.0.1:8787/relay/v1/room/{host_key_id}");
    assert!(
        QrPayload::new(
            &loopback_qr_url,
            host_keys.identity().clone(),
            PairingSecret::from_bytes([10u8; 16]),
        )
        .is_err(),
        "the QR URIs must remain strictly HTTPS"
    );
}

/// The first write of a phone runs and the second waits for it.
#[tokio::test]
async fn a_write_that_waits_never_runs_after_revocation_or_disable() {
    for revoke in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let Host {
            service, product, ..
        } = host(dir.path());
        let port = service.enable().await.unwrap().port();
        let endpoint = RemoteEndpoint::LoopbackWs { port };
        let phone = pair(&service, &endpoint).await;
        let (connection, _inbound) =
            connect_managed(&endpoint, &phone.paired, Arc::clone(&phone.keys), true)
                .await
                .unwrap();
        let (entered, release) = product.hold_next_call();
        let calls: Vec<_> = (1..=2)
            .map(|n| {
                let connection = connection.clone();
                tokio::spawn(async move { connection.call("thread.send", json!({ "n": n })).await })
            })
            .collect();
        soon(entered.notified()).await;
        soon(async {
            while product.calls.lock().len() < 2 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await;

        let id = phone.keys.id().to_string();
        if revoke {
            let let_it_end = async {
                tokio::time::sleep(Duration::from_millis(50)).await;
                release.notify_one();
            };
            soon(async { tokio::join!(service.revoke_phone(&id), let_it_end) })
                .await
                .0
                .unwrap();
        } else {
            soon(service.disable()).await;
            release.notify_one();
        }
        for call in calls {
            assert!(soon(call).await.unwrap().is_err());
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
        let written: Vec<_> = product
            .written
            .lock()
            .iter()
            .map(|p| p["n"].clone())
            .collect();
        assert_eq!(written, [1], "revoke: {revoke}");
    }
}

#[tokio::test]
async fn a_revoked_phone_that_reads_nothing_does_not_keep_its_place() {
    let dir = tempfile::tempdir().unwrap();
    let config = ListenerConfig {
        max_total_ws: 1,
        ..ListenerConfig::default()
    };
    let service = host_with(dir.path(), host_keys(), config).service;
    let port = service.enable().await.unwrap().port();
    let endpoint = RemoteEndpoint::LoopbackWs { port };
    let first = pair(&service, &endpoint).await;
    let second = pair(&service, &endpoint).await;
    let mut deaf = PhoneClient::connect(&endpoint, &first.paired, Arc::clone(&first.keys), true)
        .await
        .unwrap();
    // Asks for more than the sockets hold, and reads none of it.
    for _ in 0..12 {
        let call = deaf.call("large", json!({ "bytes": 1_900_000 }));
        assert!(tokio::time::timeout(Duration::ZERO, call).await.is_err());
    }
    tokio::time::sleep(Duration::from_millis(300)).await;

    soon(service.revoke_phone(&first.keys.id().to_string()))
        .await
        .unwrap();
    // The place is free a moment after the last goodbye.
    let mut client = soon(async {
        loop {
            let keys = Arc::clone(&second.keys);
            match PhoneClient::connect(&endpoint, &second.paired, keys, true).await {
                Ok(client) => break client,
                Err(_) => tokio::time::sleep(Duration::from_millis(50)).await,
            }
        }
    })
    .await;
    assert_eq!(client.call("status", json!({})).await.unwrap()["ok"], true);
}

#[tokio::test]
async fn a_call_without_a_possible_answer_ends() {
    let dir = tempfile::tempdir().unwrap();
    let service = host(dir.path()).service;
    let port = service.enable().await.unwrap().port();
    let endpoint = RemoteEndpoint::LoopbackWs { port };
    let phone = pair(&service, &endpoint).await;
    for (method, params) in [
        // An answer is at most 2 MiB.
        ("large", json!({ "bytes": 2 * 1024 * 1024 + 1 })),
        ("status", json!({ "panic": true })),
        ("thread.send", json!({ "panic": true })),
    ] {
        let (connection, _inbound) =
            connect_managed(&endpoint, &phone.paired, Arc::clone(&phone.keys), true)
                .await
                .unwrap();
        let answer = soon(connection.call(method, params)).await;
        assert!(matches!(answer, Err(ClientError::Closed)), "{answer:?}");
    }
}

#[tokio::test]
async fn a_client_sends_large_requests_and_goes_on_after_a_call_it_gave_up() {
    let dir = tempfile::tempdir().unwrap();
    let Host {
        service, product, ..
    } = host(dir.path());
    let port = service.enable().await.unwrap().port();
    let endpoint = RemoteEndpoint::LoopbackWs { port };
    let phone = pair(&service, &endpoint).await;
    let mut client = PhoneClient::connect(&endpoint, &phone.paired, Arc::clone(&phone.keys), true)
        .await
        .unwrap();
    let text = "x".repeat(1_500_000);
    let sent = soon(client.call("thread.send", json!({ "text": text }))).await;
    assert_eq!(sent.unwrap()["ok"], true);
    assert_eq!(product.written.lock()[0]["text"], text);

    let (_entered, release) = product.hold_next_call();
    let late = client.call("thread.send", json!({}));
    assert!(
        tokio::time::timeout(Duration::from_millis(100), late)
            .await
            .is_err()
    );
    release.notify_one();
    let next = soon(client.call("status", json!({}))).await.unwrap();
    assert_eq!(next["result"]["state"], "running");

    let (connection, _inbound) =
        connect_managed(&endpoint, &phone.paired, Arc::clone(&phone.keys), true)
            .await
            .unwrap();
    let sent = soon(connection.call("thread.send", json!({ "text": text }))).await;
    assert_eq!(sent.unwrap()["ok"], true);
}

#[tokio::test]
async fn the_direct_way_in_works_alone_and_only_for_paired_phones() {
    let dir = tempfile::tempdir().unwrap();
    let service = host(dir.path()).service;
    let port = service.enable().await.unwrap().port();
    let phone = pair(&service, &RemoteEndpoint::LoopbackWs { port }).await;
    let other = pair(&service, &RemoteEndpoint::LoopbackWs { port }).await;
    let direct = service
        .enable_lan_direct(LanDirectConfig {
            enabled: true,
            ..LanDirectConfig::default()
        })
        .await
        .unwrap()
        .unwrap();
    service.disable_loopback().await;
    let endpoint = RemoteEndpoint::LoopbackWs {
        port: direct.port(),
    };
    let keys = Arc::clone(&phone.keys);
    let mut client = PhoneClient::connect(&endpoint, &phone.paired, keys, true)
        .await
        .unwrap();
    assert_eq!(client.call("status", json!({})).await.unwrap()["ok"], true);
    let mut others = PhoneClient::connect(&endpoint, &other.paired, other.keys, true)
        .await
        .unwrap();

    // It knows everything of a paired phone except its key.
    let stranger = new_phone_keys();
    let mut forged = serde_json::to_value(&phone.paired).unwrap();
    forged["phoneId"] = json!(stranger.id().to_string());
    let forged = serde_json::from_value(forged).unwrap();
    let refused = PhoneClient::connect(&endpoint, &forged, stranger, false).await;
    assert!(refused.is_err_and(|error| !matches!(error, ClientError::Revoked { .. })));

    let phone_id = phone.keys.id().to_string();
    service.revoke_phone(&phone_id).await.unwrap();
    let told = soon(client.next_inbound()).await.unwrap();
    assert!(matches!(told, PhoneInbound::Revoked { .. }), "{told:?}");
    let refused = PhoneClient::connect(&endpoint, &phone.paired, phone.keys, true).await;
    assert!(matches!(refused, Err(ClientError::Revoked { .. })));
    // The session of another phone goes on.
    assert_eq!(others.call("status", json!({})).await.unwrap()["ok"], true);
}

#[tokio::test]
async fn disable_ends_the_qr_code_and_connections_that_ask_for_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let service = host(dir.path()).service;
    let addr = service.enable().await.unwrap();
    let pairing = service.start_pairing("https://tunnel.example").unwrap();
    assert!(!format!("{:?}", service.view()).contains(&pairing.qr_uri));
    let mut silent = TcpStream::connect(addr).await.unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;

    service.disable_loopback().await;
    // It is closed, well before the ten seconds that a request has.
    let mut rest = Vec::new();
    let _ = soon(silent.read_to_end(&mut rest)).await;
    assert!(rest.is_empty());
    service.enable().await.unwrap();
    assert!(!service.has_active_pairing());
}

#[tokio::test]
async fn a_qr_code_ends_after_its_time() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(AtomicU64::new(now_unix_ms()));
    let config = ListenerConfig {
        now: {
            let clock = Arc::clone(&clock);
            Arc::new(move || clock.load(Ordering::SeqCst))
        },
        ..ListenerConfig::default()
    };
    let service = host_with(dir.path(), host_keys(), config).service;
    let port = service.enable().await.unwrap().port();
    let pairing = service.start_pairing("https://tunnel.example").unwrap();
    let qr = QrPayload::decode(&pairing.qr_uri).unwrap();
    clock.store(pairing.expires_at_ms + 1, Ordering::SeqCst);
    let endpoint = RemoteEndpoint::LoopbackWs { port };
    let late = pair_with_host(&endpoint, &qr, &new_phone_keys(), "Late", now_unix_ms()).await;
    assert!(
        matches!(late, Err(ClientError::PairingHttpStatus { status: 404 })),
        "{late:?}"
    );
    assert!(service.view().phones.is_empty());
}

fn slow_host(root: &std::path::Path) -> (MobileRemoteService, Arc<SlowStore>) {
    let store = Arc::new(SlowStore::new(Duration::from_millis(100)));
    let service = MobileRemoteService::new(
        root,
        host_keys(),
        RevocationStore::open(root).unwrap(),
        Arc::clone(&store) as Arc<dyn PairedPhoneStore>,
        Arc::new(Product::default()),
        ListenerConfig::default(),
    );
    (service, store)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn of_all_phones_that_scan_one_qr_code_one_pairs() {
    let dir = tempfile::tempdir().unwrap();
    let (service, store) = slow_host(dir.path());
    let port = service.enable().await.unwrap().port();
    let endpoint = RemoteEndpoint::LoopbackWs { port };
    let pairing = service.start_pairing("https://tunnel.example").unwrap();
    let qr = QrPayload::decode(&pairing.qr_uri).unwrap();
    let phones: Vec<_> = (0..5)
        .map(|_| {
            let (endpoint, qr) = (endpoint.clone(), qr.clone());
            tokio::spawn(async move {
                pair_with_host(&endpoint, &qr, &new_phone_keys(), "Phone", now_unix_ms()).await
            })
        })
        .collect();
    let mut paired = 0;
    for phone in phones {
        paired += usize::from(soon(phone).await.unwrap().is_ok());
    }
    assert_eq!(paired, 1);
    assert_eq!(store.list().len(), 1);
}

/// A phone that is paired scans a new code at the moment the user revokes it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_pairing_does_not_bring_back_a_phone_that_is_being_revoked() {
    let dir = tempfile::tempdir().unwrap();
    let (service, store) = slow_host(dir.path());
    let port = service.enable().await.unwrap().port();
    let endpoint = RemoteEndpoint::LoopbackWs { port };
    let phone = pair(&service, &endpoint).await;
    soon(store.inserting.notified()).await;

    let pairing = service.start_pairing("https://tunnel.example").unwrap();
    let qr = QrPayload::decode(&pairing.qr_uri).unwrap();
    let keys = Arc::clone(&phone.keys);
    let again =
        tokio::spawn(
            async move { pair_with_host(&endpoint, &qr, &keys, "Again", now_unix_ms()).await },
        );
    soon(store.inserting.notified()).await;
    soon(service.revoke_phone(&phone.keys.id().to_string()))
        .await
        .unwrap();
    let _ = soon(again).await.unwrap();
    assert!(store.list().is_empty());
}

#[tokio::test]
async fn one_message_costs_one_token() {
    let dir = tempfile::tempdir().unwrap();
    let config = ListenerConfig {
        limiters: MobileAdmissionLimiterOptions {
            authenticated_frames: Some(TokenBucketConfig {
                messages_per_second: 0.001,
                burst: 2.0,
                max_tracked_keys: 8,
            }),
            ..MobileAdmissionLimiterOptions::default()
        },
        ..ListenerConfig::default()
    };
    let service = host_with(dir.path(), host_keys(), config).service;
    let port = service.enable().await.unwrap().port();
    let endpoint = RemoteEndpoint::LoopbackWs { port };
    let phone = pair(&service, &endpoint).await;
    let mut client = PhoneClient::connect(&endpoint, &phone.paired, phone.keys, true)
        .await
        .unwrap();
    for allowed in [true, true, false] {
        let answer = soon(client.call("status", json!({}))).await;
        assert_eq!(answer.is_ok(), allowed, "{answer:?}");
    }
}

#[tokio::test]
async fn phone_reconnects_after_abrupt_drop_and_stops_on_revocation() {
    let dir = tempfile::tempdir().unwrap();
    let host = host(dir.path());
    let service = host.service;
    let port = service.enable().await.unwrap().port();
    let endpoint = RemoteEndpoint::LoopbackWs { port };
    let phone = pair(&service, &endpoint).await;
    let phone_id = phone.keys.id().to_string();

    let mut client = PhoneClient::connect(&endpoint, &phone.paired, Arc::clone(&phone.keys), false)
        .await
        .unwrap();
    assert_eq!(
        soon(client.call("status", json!({}))).await.unwrap()["ok"],
        true
    );
    let tx = service.event_sender();
    tx.send(json!({ "kind": "changed", "seq": 1 }));
    assert_eq!(
        soon(client.next_inbound()).await.unwrap(),
        PhoneInbound::Event(json!({ "kind": "changed", "seq": 1 }))
    );

    // Drop the client transport abruptly without sending a WebSocket close frame.
    drop(client);

    // Events emitted while the phone is offline must not block the host or leak into reconnect.
    tx.send(json!({ "kind": "changed", "seq": 2 }));

    let mut reconnected = soon(PhoneClient::connect(
        &endpoint,
        &phone.paired,
        Arc::clone(&phone.keys),
        false,
    ))
    .await
    .unwrap();
    assert!(reconnected.is_active());
    assert_eq!(
        soon(reconnected.call("status", json!({}))).await.unwrap()["ok"],
        true
    );
    assert_eq!(
        soon(reconnected.call("thread.send", json!({ "marker": "after-reconnect" })))
            .await
            .unwrap()["ok"],
        true
    );

    tx.send(json!({ "kind": "changed", "seq": 3 }));
    assert_eq!(
        soon(reconnected.next_inbound()).await.unwrap(),
        PhoneInbound::Event(json!({ "kind": "changed", "seq": 3 }))
    );

    let revoked = service.revoke_phone(&phone_id).await.unwrap();
    let noticed = soon(reconnected.next_inbound()).await.unwrap();
    assert!(
        matches!(noticed, PhoneInbound::Revoked { revoked_at_ms } if revoked_at_ms == revoked.revoked_at_ms),
        "expected revocation notice after reconnect, got {noticed:?}"
    );
    assert!(!reconnected.is_active());

    let refused = soon(PhoneClient::connect(
        &endpoint,
        &phone.paired,
        Arc::clone(&phone.keys),
        true,
    ))
    .await;
    assert!(
        matches!(refused, Err(ClientError::Revoked { revoked_at_ms }) if revoked_at_ms == revoked.revoked_at_ms),
        "expected revoked refusal after reconnect, got {refused:?}"
    );
    assert_eq!(
        host.product.written.lock().as_slice(),
        &[json!({ "marker": "after-reconnect" })]
    );
    service.disable().await;
}
