//! A Host with one tenant, on a port of this machine. It follows section 6 of the protocol document
//! of the TypeScript SDK. `the_typescript_server_agrees` runs against the real one.

use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD as BASE64URL;
use ed25519_dalek::{Signature, VerifyingKey};
use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};
use std::collections::{HashMap, HashSet};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::mpsc::Sender;
use std::sync::{Arc, Mutex, MutexGuard};

pub const PRODUCT: &str = "product";
pub const TENANT: &str = "tenant";
/// Of the product. It has only the answers of [`State::forced`], and is silent without one.
pub const SERVICE: &str = "/product/tools";

#[derive(Default)]
pub struct State {
    /// The device that a used code registered, with what the request must repeat.
    pub codes: HashMap<String, Option<(String, Value)>>,
    /// The registered devices, with their public keys and machines.
    pub devices: Vec<(String, String, Value)>,
    pub registrations: usize,
    pub requests: usize,
    /// Answers that go out in place of the next ones. `ID` stands for the id of the first message.
    pub forced: Vec<(u16, String)>,
    /// The bodies that came to [`SERVICE`].
    pub calls: Vec<Value>,
    /// Every answer has these headers, each with its line end.
    pub headers: String,
    pub token_seconds: u64,
    /// Every token that was issued.
    pub tokens: Vec<String>,
    /// The first line of the last request, and its `authorization`.
    pub last: (String, String),
    /// The body of the last request.
    pub body: Value,
    /// How many of the next polls and reports get a 401.
    pub unauthorized: usize,
    /// The answer to a poll.
    pub page: Option<String>,
    /// A poll gets no answer.
    pub holds: bool,
    /// The tenant of the next pairings, when it is not [`TENANT`].
    pub tenant: Option<&'static str>,
    nonces: HashSet<String>,
    /// Where the next pairing stops for ever: before or after the registration.
    pub stop: Option<(Stop, Sender<()>)>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Stop {
    BeforeRegistration,
    BeforeAnswer,
}

#[derive(Clone)]
pub struct Host {
    pub url: String,
    state: Arc<Mutex<State>>,
}

impl Host {
    pub fn start() -> Self {
        Self::serving(Arc::new(Mutex::new(State {
            token_seconds: 3600,
            ..State::default()
        })))
    }

    fn serving(state: Arc<Mutex<State>>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let host = Self {
            url: format!("http://{}", listener.local_addr().unwrap()),
            state,
        };
        let serving = host.clone();
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let host = serving.clone();
                std::thread::spawn(move || host.serve(stream.unwrap()));
            }
        });
        host
    }

    pub fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap()
    }

    pub fn code(&self) -> String {
        let mut state = self.state();
        let code = format!("secret-code-{}", state.codes.len());
        state.codes.insert(code.clone(), None);
        code
    }

    pub fn device_ids(&self) -> Vec<String> {
        let state = self.state();
        state
            .devices
            .iter()
            .map(|device| device.0.clone())
            .collect()
    }

    fn serve(&self, mut stream: TcpStream) {
        let mut reader = BufReader::new(stream.try_clone().unwrap());
        let mut first = String::new();
        // A killed process may leave a connection without a request.
        if reader.read_line(&mut first).unwrap_or(0) == 0 {
            return;
        }
        let (mut length, mut bearer) = (0, String::new());
        loop {
            let mut line = String::new();
            reader.read_line(&mut line).unwrap();
            let Some((name, value)) = line.trim().split_once(':') else {
                break;
            };
            match name {
                "content-length" => length = value.trim().parse().unwrap(),
                "authorization" => value.trim().clone_into(&mut bearer),
                _ => {}
            }
        }
        let mut body = vec![0; length];
        reader.read_exact(&mut body).unwrap();
        let body = serde_json::from_slice(&body).unwrap_or(Value::Null);
        {
            let mut state = self.state();
            state.last = (first.clone(), bearer);
            state.body = Value::clone(&body);
        }
        let path = first.split(' ').nth(1).unwrap();
        let Some((status, text)) = self.answer(path, &body) else {
            // Keeps the connection open and says nothing.
            loop {
                std::thread::park();
            }
        };
        let length = text.len();
        let headers = self.state().headers.clone();
        let _ = write!(
            stream,
            "HTTP/1.1 {status} X\r\ncontent-length: {length}\r\n{headers}connection: close\r\n\r\n{text}"
        );
    }

    fn answer(&self, path: &str, body: &Value) -> Option<(u16, String)> {
        let mut state = self.state();
        state.requests += 1;
        if path == SERVICE {
            state.calls.push(body.clone());
            if state.forced.is_empty() {
                return None;
            }
        }
        if !state.forced.is_empty() {
            let (status, text) = state.forced.remove(0);
            let id = body["messages"][0]["id"].as_str().unwrap_or("ID");
            return Some((status, text.replace("\"ID\"", &format!("{id:?}"))));
        }
        if path.starts_with("/byok/events") || path == "/byok/messages" {
            if state.unauthorized > 0 {
                state.unauthorized -= 1;
                return Some((401, json!({"error": "unauthorized"}).to_string()));
            }
            let held = state.holds && path != "/byok/messages";
            return (!held).then(|| (200, state.page.clone().unwrap_or_default()));
        }
        if path == "/byok/pair" {
            let stop = state.stop.take();
            let reached = |at: Stop| {
                let stop = stop.as_ref().filter(|stop| stop.0 == at);
                stop.is_some_and(|stop| stop.1.send(()).is_ok())
            };
            if reached(Stop::BeforeRegistration) {
                return None;
            }
            let answer = state.pair(body);
            return (!reached(Stop::BeforeAnswer)).then_some(answer);
        }
        Some(state.renew(path, body))
    }
}

pub fn digest(device_id: &str) -> String {
    let text = json!(["byok-pair-device-v1", TENANT, PRODUCT, device_id]).to_string();
    BASE64URL.encode(Sha256::digest(text))
}

impl State {
    fn pair(&mut self, body: &Value) -> (u16, String) {
        let mut binding = body.clone();
        binding
            .as_object_mut()
            .unwrap()
            .remove("expectedDeviceDigest");
        let code = body["pairingCode"].as_str().unwrap();
        let invalid = json!({"error": "invalid pairing code", "code": "pairing_code_invalid"});
        let id = match self.codes.get(code) {
            Some(Some((id, same))) if *same == binding && self.knows(id) => id.clone(),
            Some(None) => {
                let machine = body["machineId"].clone();
                let same_machine =
                    |device: &(String, String, Value)| !machine.is_null() && device.2 == machine;
                let current = self.devices.iter().find(|device| same_machine(device));
                let current = current.map(|device| digest(&device.0));
                if !machine.is_null() && json!(current) != body["expectedDeviceDigest"] {
                    let superseded = json!({
                        "error": "pairing superseded",
                        "code": "pairing_superseded",
                        "currentDeviceDigest": current,
                    });
                    return (409, superseded.to_string());
                }
                self.registrations += 1;
                let id = format!("device-{}", self.registrations);
                let key = body["devicePublicKey"].as_str().unwrap().to_owned();
                self.devices.retain(|device| !same_machine(device));
                self.devices.push((id.clone(), key, machine));
                self.codes
                    .insert(code.to_owned(), Some((id.clone(), binding)));
                id
            }
            _ => return (401, invalid.to_string()),
        };
        let answer = json!({
            "deviceId": id,
            "tenantId": self.tenant.unwrap_or(TENANT),
            "accessToken": self.token(),
            "expiresIn": self.token_seconds,
        });
        (200, answer.to_string())
    }

    fn renew(&mut self, path: &str, body: &Value) -> (u16, String) {
        let id = body["deviceId"].as_str().unwrap();
        let Some(device) = self.devices.iter().find(|device| device.0 == id) else {
            let unknown =
                json!({"error": "unknown or revoked device", "code": "device_not_registered"});
            return (401, unknown.to_string());
        };
        if path == "/byok/challenge" {
            let nonce = format!("nonce-{}", self.requests);
            self.nonces.insert(nonce.clone());
            return (200, json!({"nonce": nonce}).to_string());
        }
        assert_eq!(path, "/byok/token");
        let key = BASE64URL.decode(&device.1).unwrap();
        let key = VerifyingKey::from_bytes(&key.try_into().unwrap()).unwrap();
        let signature = BASE64URL
            .decode(body["signature"].as_str().unwrap())
            .unwrap();
        let nonce = body["nonce"].as_str().unwrap();
        key.verify_strict(
            format!("byok-nonce-v1\n{nonce}").as_bytes(),
            &Signature::from_slice(&signature).unwrap(),
        )
        .unwrap();
        assert!(self.nonces.remove(nonce), "a nonce works once");
        let answer = json!({"accessToken": self.token(), "expiresIn": self.token_seconds});
        (200, answer.to_string())
    }

    fn knows(&self, id: &str) -> bool {
        self.devices.iter().any(|device| device.0 == id)
    }

    fn token(&mut self) -> String {
        let token = format!("secret-token-{}", self.tokens.len());
        self.tokens.push(token.clone());
        token
    }
}
