//! The host's connection to a relay, and a phone that pairs and calls through the room.
//!
//! The relay here is only as much of one as the contract in `byok-relay-wire` asks for.

#![allow(clippy::unwrap_used)]

mod support;

use std::collections::HashMap;
use std::net::Ipv4Addr;
use std::sync::Arc;

use byok_relay_wire::{
    CLOSE_CODE_SUPERSEDED, CLOSE_CODE_UNAUTHORIZED_HOST, FrameKind, HostHello, HostReady,
    HostToRelayMessage, RELAY_PROTOCOL_VERSION, RelayToHostMessage, decode_base64url,
    encode_base64url, room_path, verify_host_hello,
};
use byok_remote::{
    HostKeyMaterial, InMemoryPhoneStore, ListenerConfig, MOBILE_REMOTE_PAIR_PATH,
    MobileRemoteService, PairedPhoneStore, PhoneBridge, PhoneInbound, RelayConfig,
    RelayConnectionState, RemoteEndpoint, connect_managed, now_unix_ms,
};
use futures_util::{SinkExt, StreamExt};
use parking_lot::Mutex;
use serde_json::json;
use support::{Product, pair, soon};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, oneshot, watch};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::protocol::CloseFrame;

type PairAnswer = oneshot::Sender<(u16, String)>;

/// One room with one host at a time.
#[derive(Clone, Default)]
struct Relay {
    host: Arc<Mutex<Option<mpsc::UnboundedSender<Message>>>>,
    phones: Arc<Mutex<HashMap<String, mpsc::UnboundedSender<Message>>>>,
    pairings: Arc<Mutex<HashMap<String, PairAnswer>>>,
    /// How many times a host has said hello.
    hellos: Arc<Mutex<usize>>,
    /// Turns every host away.
    closed: bool,
}

impl Relay {
    async fn start(self, host_key_id: String) -> u16 {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                tokio::spawn(self.clone().serve(stream, host_key_id.clone()));
            }
        });
        port
    }

    async fn serve(self, mut stream: TcpStream, host_key_id: String) {
        let mut start = [0; 512];
        let read = stream.peek(&mut start).await.unwrap();
        let start = String::from_utf8_lossy(&start[..read]).into_owned();
        let path = start.split(' ').nth(1).unwrap().to_owned();
        let room = room_path(&host_key_id);
        if start.starts_with("POST") {
            assert_eq!(path, format!("{room}{MOBILE_REMOTE_PAIR_PATH}"));
            return self.pair(&mut stream).await;
        }
        let socket = tokio_tungstenite::accept_async(stream).await.unwrap();
        if path == format!("{room}/host") {
            self.host(socket, &host_key_id).await;
        } else {
            self.phone(socket).await;
        }
    }

    fn to_host(&self, message: &RelayToHostMessage) {
        let text = serde_json::to_string(message).unwrap();
        let host = self.host.lock().clone().expect("a host");
        let _ = host.send(Message::Text(text.into()));
    }

    fn close_host(&self, code: u16) {
        let host = self.host.lock().take().expect("a host");
        let _ = host.send(close(code));
    }

    async fn pair(self, stream: &mut TcpStream) {
        let mut request = Vec::new();
        let body = loop {
            let mut part = [0; 4096];
            let read = stream.read(&mut part).await.unwrap();
            request.extend_from_slice(&part[..read]);
            let text = std::str::from_utf8(&request).unwrap();
            let Some((head, body)) = text.split_once("\r\n\r\n") else {
                continue;
            };
            let length = head
                .lines()
                .find_map(|l| l.strip_prefix("Content-Length: "));
            if body.len() == length.unwrap().parse::<usize>().unwrap() {
                break body.to_owned();
            }
        };
        let (answer_tx, answer) = oneshot::channel();
        self.pairings.lock().insert("r1".to_owned(), answer_tx);
        let req_id = "r1".to_owned();
        self.to_host(&RelayToHostMessage::PairRequest { req_id, body });
        let (status, body) = answer.await.unwrap();
        let answer = format!(
            "HTTP/1.1 {status} Answer\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        );
        stream.write_all(answer.as_bytes()).await.unwrap();
    }

    async fn host(
        self,
        mut socket: tokio_tungstenite::WebSocketStream<TcpStream>,
        host_key_id: &str,
    ) {
        let hello = socket.next().await.unwrap().unwrap().into_text().unwrap();
        let hello: HostHello = serde_json::from_str(&hello).unwrap();
        verify_host_hello(&hello, host_key_id, now_unix_ms()).unwrap();
        *self.hellos.lock() += 1;
        if self.closed {
            let _ = socket.send(close(CLOSE_CODE_UNAUTHORIZED_HOST)).await;
            return;
        }
        let ready = HostReady {
            version: RELAY_PROTOCOL_VERSION,
            host_key_id: host_key_id.to_owned(),
            superseded_previous: false,
        };
        let ready = serde_json::to_string(&ready).unwrap();
        socket.send(Message::Text(ready.into())).await.unwrap();

        let (tx, mut rx) = mpsc::unbounded_channel();
        *self.host.lock() = Some(tx);
        let (mut sink, mut stream) = socket.split();
        tokio::spawn(async move {
            while let Some(message) = rx.recv().await {
                let _ = sink.send(message).await;
            }
        });
        while let Some(Ok(message)) = stream.next().await {
            let Message::Text(text) = message else {
                continue;
            };
            let to_phone = |conn_id: &str, message| {
                if let Some(phone) = self.phones.lock().get(conn_id) {
                    let _ = phone.send(message);
                }
            };
            match serde_json::from_str(&text).unwrap() {
                HostToRelayMessage::PairResponse {
                    req_id,
                    status,
                    body,
                    ..
                } => {
                    let answer = self.pairings.lock().remove(&req_id).unwrap();
                    let _ = answer.send((status, body));
                }
                HostToRelayMessage::Frame {
                    conn_id,
                    kind,
                    data,
                } => to_phone(
                    &conn_id,
                    match kind {
                        FrameKind::Text => Message::Text(data.into()),
                        FrameKind::Binary => {
                            Message::Binary(decode_base64url(&data).unwrap().into())
                        }
                    },
                ),
                HostToRelayMessage::PhoneClose { conn_id, code, .. } => {
                    to_phone(&conn_id, close(code));
                }
                HostToRelayMessage::WakeRegister { .. }
                | HostToRelayMessage::Ping { .. }
                | HostToRelayMessage::Pong { .. } => {}
            }
        }
    }

    async fn phone(self, socket: tokio_tungstenite::WebSocketStream<TcpStream>) {
        let conn_id = "c1".to_owned();
        let (tx, mut rx) = mpsc::unbounded_channel();
        self.phones.lock().insert(conn_id.clone(), tx);
        let (mut sink, mut stream) = socket.split();
        tokio::spawn(async move {
            while let Some(message) = rx.recv().await {
                let _ = sink.send(message).await;
            }
        });
        self.to_host(&RelayToHostMessage::PhoneOpen {
            conn_id: conn_id.clone(),
        });
        while let Some(Ok(message)) = stream.next().await {
            let (kind, data) = match message {
                Message::Text(text) => (FrameKind::Text, text.to_string()),
                Message::Binary(bytes) => (FrameKind::Binary, encode_base64url(&bytes)),
                Message::Ping(_) | Message::Pong(_) | Message::Close(_) | Message::Frame(_) => {
                    continue;
                }
            };
            self.to_host(&RelayToHostMessage::Frame {
                conn_id: conn_id.clone(),
                kind,
                data,
            });
        }
    }
}

fn close(code: u16) -> Message {
    Message::Close(Some(CloseFrame {
        code: code.into(),
        reason: "".into(),
    }))
}

async fn until(
    state: &mut watch::Receiver<RelayConnectionState>,
    wanted: impl Fn(&RelayConnectionState) -> bool,
) {
    soon(state.wait_for(wanted)).await.unwrap();
}

fn connected(state: &RelayConnectionState) -> bool {
    matches!(state, RelayConnectionState::Connected { .. })
}

struct Setup {
    service: MobileRemoteService,
    state: watch::Receiver<RelayConnectionState>,
    relay: Relay,
    endpoint: RemoteEndpoint,
    _root: tempfile::TempDir,
}

async fn setup(relay: Relay) -> Setup {
    let root = tempfile::tempdir().unwrap();
    let (_, sign_key, keys) = HostKeyMaterial::generate().unwrap();
    let host_key_id = keys.identity().id().to_string();
    let port = relay.clone().start(host_key_id.clone()).await;
    let service = MobileRemoteService::new(
        root.path(),
        keys,
        Arc::new(InMemoryPhoneStore::new()) as Arc<dyn PairedPhoneStore>,
        Arc::new(Product::default()) as Arc<dyn PhoneBridge>,
        ListenerConfig::default(),
    )
    .unwrap();
    let mut config = RelayConfig::new(format!("http://127.0.0.1:{port}"), sign_key);
    config.allow_loopback_relay = true;
    let state = service.enable_relay(config).await.unwrap();
    Setup {
        service,
        state,
        relay,
        endpoint: RemoteEndpoint::LoopbackRelay {
            port,
            room_path: room_path(&host_key_id),
        },
        _root: root,
    }
}

#[tokio::test]
async fn a_phone_pairs_calls_and_is_revoked_through_the_relay() {
    let mut on = setup(Relay::default()).await;
    until(&mut on.state, connected).await;

    let phone = pair(&on.service, &on.endpoint).await;
    let (connection, mut inbound) =
        connect_managed(&on.endpoint, &phone.paired, Arc::clone(&phone.keys), true)
            .await
            .unwrap();
    let status = soon(connection.call("status", json!({}))).await.unwrap();
    assert_eq!(status["ok"], true);

    // Larger than one chunk.
    let report = soon(connection.call("thread.report", json!({})))
        .await
        .unwrap();
    let items = report["result"]["items"].as_array().unwrap();
    assert_eq!(items.len(), 600);
    assert_eq!(items[599]["ref"], format!("b-0599-{}", "x".repeat(40)));

    on.service
        .event_sender()
        .send(json!({ "kind": "changed", "seq": 42 }));
    assert_eq!(
        soon(inbound.recv()).await.unwrap(),
        PhoneInbound::Event(json!({ "kind": "changed", "seq": 42 }))
    );

    on.service
        .revoke_phone(&phone.keys.id().to_string())
        .await
        .unwrap();
    assert!(matches!(
        soon(inbound.recv()).await.unwrap(),
        PhoneInbound::Revoked { .. }
    ));

    on.service.disable_relay().await;
    assert_eq!(on.service.relay_state(), RelayConnectionState::Disabled);
}

#[tokio::test]
async fn a_host_that_lost_its_room_comes_back_only_when_it_is_told_to() {
    let mut on = setup(Relay::default()).await;
    until(&mut on.state, connected).await;
    on.relay.close_host(CLOSE_CODE_SUPERSEDED);
    until(&mut on.state, |s| *s == RelayConnectionState::Superseded).await;

    // Three times the delay of a normal reconnection.
    tokio::time::sleep(std::time::Duration::from_millis(600)).await;
    assert_eq!(*on.relay.hellos.lock(), 1);
    assert_eq!(on.service.relay_state(), RelayConnectionState::Superseded);

    on.service.resume_relay().unwrap();
    until(&mut on.state, connected).await;
    assert_eq!(*on.relay.hellos.lock(), 2);

    // Any other loss is a bad network, and the host comes back by itself.
    on.relay.close_host(1012);
    until(&mut on.state, |s| !connected(s)).await;
    until(&mut on.state, connected).await;
    assert_eq!(*on.relay.hellos.lock(), 3);
}

#[tokio::test]
async fn a_host_that_the_relay_refuses_does_not_ask_again() {
    let mut on = setup(Relay {
        closed: true,
        ..Relay::default()
    })
    .await;
    until(
        &mut on.state,
        |s| matches!(s, RelayConnectionState::Offline { reason } if reason == "unauthorized_host"),
    )
    .await;
    tokio::time::sleep(std::time::Duration::from_millis(600)).await;
    assert_eq!(*on.relay.hellos.lock(), 1);
}
