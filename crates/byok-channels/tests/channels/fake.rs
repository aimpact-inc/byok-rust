//! A platform on this computer: it answers what the test says, and shows what it was asked.

use byok_bot_collaboration::messaging::{Content, Error, Heard};
use byok_channels::{Account, Desk, Refusal, Seat, Words};
use byok_kernel::TenantId;
use serde_json::Value;
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::tungstenite::handshake::derive_accept_key;
use tokio_tungstenite::tungstenite::protocol::Role;

use crate::stage::{main_thread, owner};

#[derive(Clone, Debug)]
pub enum Say {
    Json(u16, Value),
    /// Reads the request and breaks the connection.
    Break,
}

#[derive(Clone, Debug)]
pub struct Asked {
    pub path: String,
    pub body: Value,
}

type Script = Arc<Mutex<VecDeque<(&'static str, Say)>>>;

pub struct Fake {
    pub url: String,
    script: Script,
    asked: mpsc::UnboundedReceiver<Asked>,
    sockets: mpsc::UnboundedReceiver<(String, WebSocketStream<TcpStream>)>,
}

impl Fake {
    pub async fn new() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let script = Script::default();
        let (tell, asked) = mpsc::unbounded_channel();
        let (give, sockets) = mpsc::unbounded_channel();
        let answers = script.clone();
        tokio::spawn(async move {
            loop {
                let (stream, _) = listener.accept().await.unwrap();
                let (tell, give) = (tell.clone(), give.clone());
                tokio::spawn(serve(stream, answers.clone(), tell, give));
            }
        });
        Self {
            url,
            script,
            asked,
            sockets,
        }
    }

    /// The next answer to a path that ends like this. Without one, a request stays open.
    pub fn say(&self, path: &'static str, say: Say) {
        self.script.lock().unwrap().push_back((path, say));
    }

    pub fn json(&self, path: &'static str, status: u16, body: Value) {
        self.say(path, Say::Json(status, body));
    }

    pub async fn asked(&mut self, path: &str) -> Asked {
        loop {
            let asked = soon(self.asked.recv()).await.unwrap();
            if asked.path.ends_with(path) {
                return asked;
            }
        }
    }

    pub fn is_asked(&mut self) -> bool {
        self.asked.try_recv().is_ok()
    }

    pub async fn socket(&mut self) -> (String, WebSocketStream<TcpStream>) {
        soon(self.sockets.recv()).await.unwrap()
    }
}

pub async fn soon<T>(what: impl Future<Output = T>) -> T {
    let what = tokio::time::timeout(Duration::from_secs(20), what);
    what.await.expect("it takes too long")
}

async fn serve(
    mut stream: TcpStream,
    script: Script,
    tell: mpsc::UnboundedSender<Asked>,
    give: mpsc::UnboundedSender<(String, WebSocketStream<TcpStream>)>,
) {
    let mut head = Vec::new();
    while !head.ends_with(b"\r\n\r\n") {
        let Ok(byte) = stream.read_u8().await else {
            return;
        };
        head.push(byte);
    }
    let head = String::from_utf8(head).unwrap();
    let path = head.split(' ').nth(1).unwrap().to_owned();
    let header = |name: &str| {
        let mut lines = head.lines().filter_map(|line| line.split_once(": "));
        let found = lines.find(|(key, _)| key.eq_ignore_ascii_case(name));
        found.map(|(_, value)| value.to_owned())
    };
    if let Some(key) = header("sec-websocket-key") {
        let accept = derive_accept_key(key.as_bytes());
        let answer = format!(
            "HTTP/1.1 101 Switching Protocols\r\nconnection: upgrade\r\nupgrade: websocket\r\n\
             sec-websocket-accept: {accept}\r\n\r\n"
        );
        stream.write_all(answer.as_bytes()).await.unwrap();
        let socket = WebSocketStream::from_raw_socket(stream, Role::Server, None).await;
        let _ = give.send((path, socket));
        return;
    }
    let length = header("content-length").map_or(0, |length| length.parse().unwrap());
    let mut body = vec![0; length];
    stream.read_exact(&mut body).await.unwrap();
    let body = serde_json::from_slice(&body).unwrap_or_default();
    let say = {
        let mut script = script.lock().unwrap();
        let at = script.iter().position(|(end, _)| path.ends_with(end));
        at.and_then(|at| script.remove(at))
    };
    let _ = tell.send(Asked { path, body });
    match say {
        Some((_, Say::Json(status, body))) => {
            let body = body.to_string();
            let length = body.len();
            let answer = format!(
                "HTTP/1.1 {status} Status\r\ncontent-length: {length}\r\nconnection: close\r\n\r\n{body}"
            );
            let _ = stream.write_all(answer.as_bytes()).await;
        }
        Some((_, Say::Break)) => {}
        None => std::future::pending().await,
    }
}

/// Knows the user `7` as the owner.
pub struct Product {
    pub heard: mpsc::UnboundedSender<Result<Heard, String>>,
    pub strangers: Mutex<Vec<Account>>,
    /// How often it cannot say who somebody is.
    pub failures: Mutex<u32>,
}

impl Product {
    pub fn new() -> (Arc<Self>, mpsc::UnboundedReceiver<Result<Heard, String>>) {
        let (heard, results) = mpsc::unbounded_channel();
        let product = Self {
            heard,
            strangers: Mutex::default(),
            failures: Mutex::default(),
        };
        (Arc::new(product), results)
    }
}

#[async_trait::async_trait]
impl Desk for Product {
    async fn seat(
        &self,
        _: &TenantId,
        from: &Account,
    ) -> Result<Option<Seat>, Box<dyn std::error::Error + Send + Sync>> {
        let mut failures = self.failures.lock().unwrap();
        if *failures > 0 {
            *failures -= 1;
            return Err("the disk is away".into());
        }
        if from.user != "7" && !(from.platform == "local" && from.user == "owner") {
            self.strangers.lock().unwrap().push(from.clone());
            return Ok(None);
        }
        if from.platform == "local" {
            assert_eq!(from.room_id().as_deref(), Some("owner"));
        }
        let (person, thread) = (owner(), main_thread());
        Ok(Some(Seat { person, thread }))
    }

    fn heard(&self, _: &TenantId, _: &Account, heard: Result<&Heard, &Error>) {
        let heard = heard.cloned().map_err(ToString::to_string);
        self.heard.send(heard).unwrap();
    }
}

pub struct Plain;

impl Words for Plain {
    fn content(&self, content: &Content) -> String {
        match content {
            Content::Answer { text } => text.clone(),
            Content::Question { .. } | Content::Card { .. } | Content::NeedsYou { .. } => {
                "Look into the app.".into()
            }
        }
    }

    fn refused(&self, why: &Refusal) -> String {
        format!("{why:?}")
    }
}
