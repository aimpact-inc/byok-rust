//! Real subprocess `SIGKILL` durability test for phone revocation across loopback and LAN direct.

#![allow(clippy::unwrap_used)]

mod support;

use std::net::Ipv4Addr;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use byok_remote::{
    ClientError, FilePhoneStore, HostKeyMaterial, LanDirectConfig, ListenerConfig,
    MobileRemoteService, PairedPhoneRecord, PairedPhoneStore, PhoneBridge, PhoneClient,
    PhoneInbound, PhoneRevokedError, RemoteEndpoint, RevocationStore, generate_phone_keypair,
    now_unix_ms, pair_with_host, phones_path,
};
use byok_wire::direct_channel::{PairedHost, PhoneKeys, QrPayload};
use serde_json::{Value, json};
use support::{Product, soon};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};

const ENV_ROOT: &str = "BYOK_REMOTE_CRASH_ROOT";
const ENV_HOST_KEY: &str = "BYOK_REMOTE_CRASH_HOST_KEY";
const ENV_CTRL: &str = "BYOK_REMOTE_CRASH_CTRL";
const CHILD_TEST: &str = "host_process";

struct ChildGuard(Option<Child>);

impl Drop for ChildGuard {
    fn drop(&mut self) {
        if let Some(mut child) = self.0.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

async fn send_line(writer: &mut (impl AsyncWriteExt + Unpin), line: &str) {
    writer.write_all(line.as_bytes()).await.unwrap();
    writer.write_all(b"\n").await.unwrap();
    writer.flush().await.unwrap();
}

async fn send_json(writer: &mut (impl AsyncWriteExt + Unpin), value: &Value) {
    send_line(writer, &value.to_string()).await;
}

async fn recv_json(reader: &mut BufReader<impl tokio::io::AsyncRead + Unpin>) -> Value {
    let mut line = String::new();
    let n = soon(reader.read_line(&mut line)).await.unwrap();
    assert!(n > 0, "control stream closed unexpectedly");
    serde_json::from_str(line.trim()).expect("child control message must be valid JSON")
}

fn reopen_service(
    root: &Path,
    host_key_bytes: &[u8],
) -> (
    RevocationStore,
    Arc<FilePhoneStore>,
    Arc<Product>,
    MobileRemoteService,
) {
    let (_, _, host_keys) = HostKeyMaterial::from_bytes(host_key_bytes).unwrap();
    let revocations = RevocationStore::open(root).unwrap();
    let phone_store = Arc::new(FilePhoneStore::open(root, &revocations).unwrap());
    let bridge = Arc::new(Product::default());
    let service = MobileRemoteService::new(
        root,
        host_keys,
        revocations.clone(),
        Arc::clone(&phone_store) as Arc<dyn PairedPhoneStore>,
        Arc::clone(&bridge) as Arc<dyn PhoneBridge>,
        ListenerConfig::default(),
    );
    (revocations, phone_store, bridge, service)
}

async fn assert_revoked_on_both(
    loopback: &RemoteEndpoint,
    direct: &RemoteEndpoint,
    paired: &PairedHost,
    keys: &Arc<PhoneKeys>,
    expected_revoked_at_ms: u64,
    label: &str,
) {
    let lb_err = soon(PhoneClient::connect(
        loopback,
        paired,
        Arc::clone(keys),
        false,
    ))
    .await
    .expect_err("revoked phone must be rejected on loopback");
    assert!(
        matches!(lb_err, ClientError::Revoked { revoked_at_ms } if revoked_at_ms == expected_revoked_at_ms),
        "{label} loopback expected Revoked({expected_revoked_at_ms}), got {lb_err:?}"
    );

    let direct_err = soon(PhoneClient::connect(direct, paired, Arc::clone(keys), true))
        .await
        .expect_err("revoked phone must be rejected on LAN direct");
    assert!(
        matches!(direct_err, ClientError::Revoked { revoked_at_ms } if revoked_at_ms == expected_revoked_at_ms),
        "{label} direct expected Revoked({expected_revoked_at_ms}), got {direct_err:?}"
    );
}

/// Child entry point spawned by `revocation_survives_sigkill_across_loopback_and_direct`.
/// Returns immediately during normal `cargo test` runs when env vars are unset.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn host_process() {
    let (Some(root), Some(key_path), Some(ctrl_addr)) = (
        std::env::var_os(ENV_ROOT),
        std::env::var_os(ENV_HOST_KEY),
        std::env::var_os(ENV_CTRL),
    ) else {
        return;
    };
    let root = Path::new(&root);
    let host_key_bytes = std::fs::read(key_path).unwrap();
    let ctrl_addr = ctrl_addr.to_str().unwrap();
    let ctrl = TcpStream::connect(ctrl_addr).await.unwrap();
    let (ctrl_rx, mut ctrl_tx) = ctrl.into_split();
    let mut ctrl_rx = BufReader::new(ctrl_rx);

    let (_revocations, _phone_store, bridge, service) = reopen_service(root, &host_key_bytes);

    let loopback = service.enable().await.unwrap();
    let direct = service
        .enable_lan_direct(LanDirectConfig {
            enabled: true,
            ..LanDirectConfig::default()
        })
        .await
        .unwrap()
        .unwrap();

    send_json(
        &mut ctrl_tx,
        &json!({
            "event": "ready",
            "loopbackPort": loopback.port(),
            "directPort": direct.port(),
        }),
    )
    .await;

    let mut line = String::new();
    loop {
        line.clear();
        if ctrl_rx.read_line(&mut line).await.unwrap() == 0 {
            break;
        }
        let cmd = line.trim();
        if let Some(host_url) = cmd.strip_prefix("pair ") {
            let pairing = service.start_pairing(host_url).unwrap();
            send_json(
                &mut ctrl_tx,
                &json!({
                    "event": "qr",
                    "qrUri": pairing.qr_uri,
                }),
            )
            .await;
        } else if let Some(phone_id) = cmd.strip_prefix("revoke ") {
            let record = service.revoke_phone(phone_id).await.unwrap();
            let executed = AtomicBool::new(false);
            let write_attempt = service
                .coordinator()
                .run_write(phone_id, || async {
                    executed.store(true, Ordering::SeqCst);
                })
                .await;
            let blocked_write =
                matches!(write_attempt, Err(PhoneRevokedError)) && !executed.load(Ordering::SeqCst);
            send_json(
                &mut ctrl_tx,
                &json!({
                    "event": "revoked",
                    "revokedAtMs": record.revoked_at_ms,
                    "writes": bridge.written.lock().len(),
                    "blockedWrite": blocked_write,
                }),
            )
            .await;
        } else if cmd == "stats" {
            send_json(
                &mut ctrl_tx,
                &json!({
                    "event": "stats",
                    "writes": bridge.written.lock().len(),
                }),
            )
            .await;
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn revocation_survives_sigkill_across_loopback_and_direct() {
    let storage_dir = tempfile::tempdir().unwrap();
    let coord_dir = tempfile::tempdir().unwrap();
    let (host_mat, _, _) = HostKeyMaterial::generate().unwrap();
    let host_key_bytes = *host_mat.as_bytes();
    let host_key_path = coord_dir.path().join("host-key.bin");
    std::fs::write(&host_key_path, host_key_bytes).unwrap();

    let ctrl_listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let ctrl_addr = ctrl_listener.local_addr().unwrap();

    let child = Command::new(std::env::current_exe().unwrap())
        .args([CHILD_TEST, "--exact"])
        .env(ENV_ROOT, storage_dir.path())
        .env(ENV_HOST_KEY, &host_key_path)
        .env(ENV_CTRL, ctrl_addr.to_string())
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::inherit())
        .spawn()
        .unwrap();
    let mut child_guard = ChildGuard(Some(child));

    let (ctrl, _) = soon(ctrl_listener.accept()).await.unwrap();
    let (ctrl_rx, mut ctrl_tx) = ctrl.into_split();
    let mut ctrl_rx = BufReader::new(ctrl_rx);

    let ready = recv_json(&mut ctrl_rx).await;
    assert_eq!(ready["event"], "ready");
    let loopback1 = RemoteEndpoint::LoopbackWs {
        port: u16::try_from(ready["loopbackPort"].as_u64().unwrap()).unwrap(),
    };
    let direct1 = RemoteEndpoint::LoopbackWs {
        port: u16::try_from(ready["directPort"].as_u64().unwrap()).unwrap(),
    };

    // Pair phone A and phone B against the live child host process.
    send_line(&mut ctrl_tx, "pair https://crash-test.example").await;
    let qr_a_msg = recv_json(&mut ctrl_rx).await;
    let qr_a = QrPayload::decode(qr_a_msg["qrUri"].as_str().unwrap()).unwrap();
    let (_, keys_a) = generate_phone_keypair();
    let phone_a_id = keys_a.id().to_string();
    let paired_a = soon(pair_with_host(
        &loopback1,
        &qr_a,
        &keys_a,
        "Phone A",
        now_unix_ms(),
    ))
    .await
    .unwrap();

    send_line(&mut ctrl_tx, "pair https://crash-test.example").await;
    let qr_b_msg = recv_json(&mut ctrl_rx).await;
    let qr_b = QrPayload::decode(qr_b_msg["qrUri"].as_str().unwrap()).unwrap();
    let (_, keys_b) = generate_phone_keypair();
    let phone_b_id = keys_b.id().to_string();
    let paired_b = soon(pair_with_host(
        &loopback1,
        &qr_b,
        &keys_b,
        "Phone B",
        now_unix_ms(),
    ))
    .await
    .unwrap();

    // Capture the pre-revocation phones.json snapshot directly from disk.
    let stale_phones_bytes = std::fs::read(phones_path(storage_dir.path())).unwrap();
    let stale_phones_json: Value = serde_json::from_slice(&stale_phones_bytes).unwrap();
    let stale_phones = stale_phones_json["phones"].as_array().unwrap();
    assert_eq!(stale_phones.len(), 2);
    let stale_phone_a: PairedPhoneRecord = serde_json::from_value(
        stale_phones
            .iter()
            .find(|entry| entry["phoneId"] == phone_a_id)
            .unwrap()
            .clone(),
    )
    .unwrap();

    // Establish active sessions on loopback and LAN direct before revocation.
    let mut client_a_loopback = soon(PhoneClient::connect(
        &loopback1,
        &paired_a,
        Arc::clone(&keys_a),
        false,
    ))
    .await
    .unwrap();
    let write_a =
        soon(client_a_loopback.call("thread.send", json!({ "marker": "before-revoke-a" })))
            .await
            .unwrap();
    assert_eq!(write_a["ok"], true);

    let mut client_a_direct = soon(PhoneClient::connect(
        &direct1,
        &paired_a,
        Arc::clone(&keys_a),
        true,
    ))
    .await
    .unwrap();
    assert_eq!(
        soon(client_a_direct.call("status", json!({})))
            .await
            .unwrap()["ok"],
        true
    );

    let mut client_b_direct = soon(PhoneClient::connect(
        &direct1,
        &paired_b,
        Arc::clone(&keys_b),
        true,
    ))
    .await
    .unwrap();
    assert_eq!(
        soon(client_b_direct.call("status", json!({})))
            .await
            .unwrap()["ok"],
        true
    );

    // Revoke phone A in the child host.
    send_line(&mut ctrl_tx, &format!("revoke {phone_a_id}")).await;
    let revoked_msg = recv_json(&mut ctrl_rx).await;
    assert_eq!(revoked_msg["event"], "revoked");
    let revoked_at_ms = revoked_msg["revokedAtMs"].as_u64().unwrap();
    assert_eq!(revoked_msg["writes"], 1);
    assert_eq!(revoked_msg["blockedWrite"], true);

    let noticed_lb = soon(client_a_loopback.next_inbound()).await.unwrap();
    assert!(
        matches!(noticed_lb, PhoneInbound::Revoked { revoked_at_ms: ts } if ts == revoked_at_ms),
        "loopback revocation notice mismatch: {noticed_lb:?}"
    );
    let noticed_direct = soon(client_a_direct.next_inbound()).await.unwrap();
    assert!(
        matches!(noticed_direct, PhoneInbound::Revoked { revoked_at_ms: ts } if ts == revoked_at_ms),
        "direct revocation notice mismatch: {noticed_direct:?}"
    );

    assert_revoked_on_both(
        &loopback1,
        &direct1,
        &paired_a,
        &keys_a,
        revoked_at_ms,
        "pre-kill",
    )
    .await;
    assert_eq!(
        soon(client_b_direct.call("status", json!({})))
            .await
            .unwrap()["ok"],
        true
    );

    send_line(&mut ctrl_tx, "stats").await;
    let stats_msg = recv_json(&mut ctrl_rx).await;
    assert_eq!(
        stats_msg["writes"], 1,
        "zero post-revocation writes in child"
    );

    // Hard-kill the live child host process with SIGKILL and confirm death.
    let mut child = child_guard.0.take().unwrap();
    child.kill().unwrap();
    let exit_status = child.wait().unwrap();
    drop(ctrl_tx);
    drop(ctrl_rx);
    assert!(!exit_status.success());
    #[cfg(unix)]
    {
        use std::os::unix::process::ExitStatusExt;
        assert_eq!(exit_status.signal(), Some(9), "expected SIGKILL");
    }

    let dropped_b = soon(client_b_direct.next_inbound()).await;
    assert!(
        matches!(dropped_b, Ok(PhoneInbound::Closed) | Err(_)),
        "expected phone B socket to drop after host SIGKILL, got {dropped_b:?}"
    );

    // Reopen directly on the untouched post-SIGKILL storage directory.
    let (revocations2, phone_store2, bridge2, service2) =
        reopen_service(storage_dir.path(), &host_key_bytes);
    assert!(revocations2.is_revoked(&phone_a_id));
    assert_eq!(
        revocations2.get(&phone_a_id).unwrap().revoked_at_ms,
        revoked_at_ms
    );
    assert!(!revocations2.is_revoked(&phone_b_id));
    assert!(phone_store2.get(&phone_a_id).is_none());
    assert!(phone_store2.get(&phone_b_id).is_some());
    assert!(
        phone_store2
            .insert(stale_phone_a)
            .unwrap_err()
            .contains("revoked")
    );

    let loopback2 = RemoteEndpoint::LoopbackWs {
        port: service2.enable().await.unwrap().port(),
    };
    let direct2 = RemoteEndpoint::LoopbackWs {
        port: service2
            .enable_lan_direct(LanDirectConfig {
                enabled: true,
                ..LanDirectConfig::default()
            })
            .await
            .unwrap()
            .unwrap()
            .port(),
    };

    assert_revoked_on_both(
        &loopback2,
        &direct2,
        &paired_a,
        &keys_a,
        revoked_at_ms,
        "post-kill",
    )
    .await;
    let executed_after_kill = AtomicBool::new(false);
    let post_kill_write = service2
        .coordinator()
        .run_write(&phone_a_id, || async {
            executed_after_kill.store(true, Ordering::SeqCst);
        })
        .await;
    assert!(matches!(post_kill_write, Err(PhoneRevokedError)));
    assert!(!executed_after_kill.load(Ordering::SeqCst));
    assert!(bridge2.calls.lock().is_empty());
    assert!(bridge2.written.lock().is_empty());

    // Phone B remains functional on both loopback and LAN direct after reopen.
    let mut client_b_lb2 = soon(PhoneClient::connect(
        &loopback2,
        &paired_b,
        Arc::clone(&keys_b),
        false,
    ))
    .await
    .unwrap();
    assert_eq!(
        soon(client_b_lb2.call("status", json!({}))).await.unwrap()["ok"],
        true
    );
    assert_eq!(
        soon(client_b_lb2.call("thread.send", json!({ "marker": "after-kill-b" })))
            .await
            .unwrap()["ok"],
        true
    );
    client_b_lb2.close().await;

    let mut client_b_direct2 = soon(PhoneClient::connect(
        &direct2,
        &paired_b,
        Arc::clone(&keys_b),
        true,
    ))
    .await
    .unwrap();
    assert_eq!(
        soon(client_b_direct2.call("status", json!({})))
            .await
            .unwrap()["ok"],
        true
    );
    service2
        .event_sender()
        .send(json!({ "kind": "changed", "seq": 42 }));
    assert_eq!(
        soon(client_b_direct2.next_inbound()).await.unwrap(),
        PhoneInbound::Event(json!({ "kind": "changed", "seq": 42 }))
    );
    client_b_direct2.close().await;
    assert_eq!(
        bridge2.written.lock().as_slice(),
        &[json!({ "marker": "after-kill-b" })]
    );

    service2.disable().await;
    drop(service2);
    drop(phone_store2);
    drop(revocations2);

    // Roll back phones.json to the pre-revocation snapshot and reopen again: phone A stays purged.
    std::fs::write(phones_path(storage_dir.path()), &stale_phones_bytes).unwrap();
    let (_revocations3, phone_store3, bridge3, service3) =
        reopen_service(storage_dir.path(), &host_key_bytes);
    assert!(phone_store3.get(&phone_a_id).is_none());
    assert!(phone_store3.get(&phone_b_id).is_some());
    let cleaned_phones: Value =
        serde_json::from_str(&std::fs::read_to_string(phones_path(storage_dir.path())).unwrap())
            .unwrap();
    let remaining_ids: Vec<&str> = cleaned_phones["phones"]
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| entry["phoneId"].as_str().unwrap())
        .collect();
    assert_eq!(remaining_ids, [phone_b_id.as_str()]);

    let loopback3 = RemoteEndpoint::LoopbackWs {
        port: service3.enable().await.unwrap().port(),
    };
    let direct3 = RemoteEndpoint::LoopbackWs {
        port: service3
            .enable_lan_direct(LanDirectConfig {
                enabled: true,
                ..LanDirectConfig::default()
            })
            .await
            .unwrap()
            .unwrap()
            .port(),
    };

    assert_revoked_on_both(
        &loopback3,
        &direct3,
        &paired_a,
        &keys_a,
        revoked_at_ms,
        "post-rollback",
    )
    .await;
    assert!(bridge3.calls.lock().is_empty());
    assert!(bridge3.written.lock().is_empty());

    let mut client_b_lb3 = soon(PhoneClient::connect(
        &loopback3,
        &paired_b,
        Arc::clone(&keys_b),
        false,
    ))
    .await
    .unwrap();
    assert_eq!(
        soon(client_b_lb3.call("status", json!({}))).await.unwrap()["ok"],
        true
    );
    client_b_lb3.close().await;

    let mut client_b_direct3 = soon(PhoneClient::connect(
        &direct3,
        &paired_b,
        Arc::clone(&keys_b),
        true,
    ))
    .await
    .unwrap();
    assert_eq!(
        soon(client_b_direct3.call("status", json!({})))
            .await
            .unwrap()["ok"],
        true
    );
    client_b_direct3.close().await;
    service3.disable().await;
}
