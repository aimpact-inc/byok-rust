#![allow(clippy::unwrap_used)]

mod support;

use std::collections::HashMap;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use byok_remote::{
    ActiveTransportRoute, ClientError, DirectRoute, FenceError, FilePhoneStore, HostKeyError,
    HostKeyMaterial, InMemoryPhoneStore, LanDirectConfig, ListenerConfig, ListenerError,
    MOBILE_REMOTE_PAIR_PATH, MOBILE_REMOTE_WS_PATH, MobileAdmissionLimiterOptions,
    MobileRemoteService, PairedPhoneStore, PhoneBridge, PhoneClient, PhoneCommitCoordinator,
    PhoneConnectionOptions, PhoneInbound, PhoneRevokedError, PhoneStoreError, RemoteEndpoint,
    RevocationStore, RouteKind, SessionRevokeHook, StoredPhonePairing, TokenBucketConfig,
    connect_managed, connect_managed_with_options, generate_phone_keypair, now_unix_ms,
    pair_with_host, phones_path, resolve_paired_endpoint, resolve_pairing_endpoint,
    revocations_path,
};
use byok_wire::direct_channel::{PairingSecret, PhoneKeys, PhoneStatus, QrPayload};
use byok_wire::hpke::P256PublicKey;
use serde_json::{Value, json};
use support::{Host, Product, host, host_keys, host_with, pair, soon};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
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
        Arc::clone(&store) as Arc<dyn PairedPhoneStore>,
        Arc::new(Product::default()),
        ListenerConfig::default(),
    )
    .unwrap();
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
        Arc::clone(&restored_store) as Arc<dyn PairedPhoneStore>,
        Arc::new(Product::default()),
        ListenerConfig::default(),
    )
    .unwrap();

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

/// The route is open to everybody on the internet while a QR code is shown.
#[tokio::test]
async fn a_pairing_request_without_its_body_loses_the_connection() {
    let dir = tempfile::tempdir().unwrap();
    let config = ListenerConfig {
        head_timeout: Duration::from_millis(200),
        ..ListenerConfig::default()
    };
    let svc = host_with(dir.path(), host_keys(), config).service;
    let addr = svc.enable().await.unwrap();
    svc.start_pairing("https://tunnel.example").unwrap();

    let mut stream = TcpStream::connect(addr).await.unwrap();
    let head =
        format!("POST {MOBILE_REMOTE_PAIR_PATH} HTTP/1.1\r\nHost: x\r\nContent-Length: 10\r\n\r\n");
    stream.write_all(head.as_bytes()).await.unwrap();
    let mut answer = String::new();
    soon(stream.read_to_string(&mut answer)).await.unwrap();
    assert!(answer.starts_with("HTTP/1.1 408"), "{answer}");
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
        Arc::clone(&store) as Arc<dyn PairedPhoneStore>,
        Arc::clone(&bridge) as Arc<dyn PhoneBridge>,
        ListenerConfig::default(),
    )
    .unwrap();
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
        Arc::clone(&store) as Arc<dyn PairedPhoneStore>,
        Arc::clone(&bridge) as Arc<dyn PhoneBridge>,
        ListenerConfig::default(),
    )
    .unwrap();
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
        Err(ClientError::InvalidEndpoint(_))
    ));
    assert_eq!(
        resolve_pairing_endpoint("http://127.0.0.1:48210", &qr, true).unwrap(),
        RemoteEndpoint::LoopbackWs { port: 48210 }
    );
    // LAN IP rejected even when loopback override is enabled.
    assert!(matches!(
        resolve_pairing_endpoint("http://192.168.1.10:48210", &qr, true),
        Err(ClientError::InvalidEndpoint(_))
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
        Arc::clone(&store) as Arc<dyn PairedPhoneStore>,
        Arc::clone(&bridge) as Arc<dyn PhoneBridge>,
        ListenerConfig::default(),
    )
    .unwrap();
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
        Arc::clone(&phone_store) as Arc<dyn PairedPhoneStore>,
        Arc::clone(&bridge) as Arc<dyn PhoneBridge>,
        ListenerConfig::default(),
    )
    .unwrap();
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
        Arc::clone(&phone_store2) as Arc<dyn PairedPhoneStore>,
        Arc::clone(&bridge) as Arc<dyn PhoneBridge>,
        ListenerConfig::default(),
    )
    .unwrap();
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
        Arc::clone(&phone_store) as Arc<dyn PairedPhoneStore>,
        Arc::clone(&bridge) as Arc<dyn PhoneBridge>,
        ListenerConfig::default(),
    )
    .unwrap();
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
    let live_revocations = RevocationStore::open(dir.path()).unwrap();
    let guarded_store = FilePhoneStore::open(dir.path(), &live_revocations).unwrap();
    let insert_err = guarded_store.insert(stale_record).unwrap_err();
    assert!(insert_err.contains("revoked"));

    svc.disable().await;
    drop(svc);
    drop(phone_store);
    drop(revocations);
    drop(guarded_store);
    drop(live_revocations);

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
        Arc::clone(&phone_store2) as Arc<dyn PairedPhoneStore>,
        Arc::clone(&bridge) as Arc<dyn PhoneBridge>,
        ListenerConfig::default(),
    )
    .unwrap();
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
        Arc::new(InMemoryPhoneStore::new()),
        Arc::clone(&bridge) as Arc<dyn PhoneBridge>,
        ListenerConfig::default(),
    )
    .unwrap();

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

    // Direct listener MUST reject `/remote/v1/pair` with `404` (WS-only).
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
    let pairing = svc.start_pairing("https://tunnel.example").unwrap();
    let qr = QrPayload::decode(&pairing.qr_uri).unwrap();
    let endpoint = RemoteEndpoint::LoopbackWs {
        port: tunnel_addr.port(),
    };
    let (_pk, phone_keys) = generate_phone_keypair();
    let paired = pair_with_host(&endpoint, &qr, &phone_keys, "Direct Phone", now_unix_ms())
        .await
        .unwrap();

    // Clear routes first so initial route stays TunnelOrRelay.
    svc.push_direct_routes(Vec::new());
    let (conn, _rx) = connect_managed_with_options(
        &endpoint,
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
    assert_eq!(conn.call("status", json!({})).await.unwrap()["ok"], true);

    // Drop Direct listener -> seamless fallback to TunnelOrRelay; RPCs continue working.
    svc.disable_lan_direct().await;
    tokio::time::timeout(Duration::from_secs(2), async {
        while *route_rx.borrow() != ActiveTransportRoute::TunnelOrRelay {
            route_rx.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
    assert_eq!(conn.call("status", json!({})).await.unwrap()["ok"], true);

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
        release.notify_one();
        if early.is_err() {
            soon(revoking).await.unwrap().unwrap();
            assert_eq!(product.written.lock().len(), 1);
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
        Err(ClientError::InvalidEndpoint(_))
    ));
    assert!(matches!(
        resolve_pairing_endpoint("http://127.0.0.1:8787/relay/v1/room/wrong", &qr, true),
        Err(ClientError::InvalidEndpoint(_))
    ));
    assert!(matches!(
        resolve_pairing_endpoint("http://192.168.1.5:8787/relay/v1/room/wrong", &qr, true),
        Err(ClientError::InvalidEndpoint(_))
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
