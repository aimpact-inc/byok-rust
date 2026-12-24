//! The application over HTTP, with the clock of this machine.

use super::Host;
use async_trait::async_trait;
use byok_host::http::{Answer, App, Environment, Failure, Settings};
use http_body::Body;
use hyper::body::{Frame, Incoming, SizeHint};
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use serde_json::{Value, json};
use std::convert::Infallible;
use std::future::poll_fn;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::{TcpListener, TcpStream};

/// The clock of this machine. A message comes in time only because the store tells of it.
pub struct Machine;

#[async_trait]
impl Environment for Machine {
    fn now(&self) -> u64 {
        let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
        now.as_millis().try_into().unwrap()
    }

    fn fill_random(&self, bytes: &mut [u8]) {
        getrandom::fill(bytes).unwrap();
    }

    async fn sleep(&self, at_most: u64) {
        tokio::time::sleep(Duration::from_millis(at_most)).await;
    }

    fn failed(&self, failure: &Failure) {
        panic!("internal error: {failure}");
    }
}

/// The path and the status of every answer, what became of each report after a claim, and the
/// answer for each message about a task, with `hello <capabilities>` for every hello: `<type> <task> <outcome> <reason>`. The type of a
/// `task.cancelled` that names an executor ends in `+executor`.
pub type Log = Arc<Mutex<Vec<String>>>;

/// The last request with a hello.
pub type Hello = Arc<Mutex<Option<String>>>;

/// What the network does with the reports that follow a claim.
pub type Lost = Arc<AtomicBool>;

/// What the Host and the network do with the next request that carries a message of this type.
pub struct Turn {
    pub on: &'static str,
    pub network: Network,
    pub host: Pin<Box<dyn Future<Output = ()> + Send>>,
}

pub enum Network {
    /// The Host acts first and then reads the request.
    Delivers,
    /// The Host reads the request, acts, and its answer gets lost.
    LosesTheAnswer,
    /// The Host acts but never sees the request, and the device is told that all is accepted.
    Accepts,
}

pub type Turns = Arc<Mutex<Option<Turn>>>;

async fn text(mut body: Incoming) -> String {
    let mut text = Vec::new();
    while let Some(frame) = poll_fn(|context| Pin::new(&mut body).poll_frame(context)).await {
        if let Ok(data) = frame.unwrap().into_data() {
            text.extend_from_slice(&data);
        }
    }
    String::from_utf8(text).unwrap()
}

/// An answer as the application made it, or one whose text this server read or wrote.
enum Reply {
    App(Answer),
    Text(String),
}

impl Body for Reply {
    type Data = <Answer as Body>::Data;
    type Error = Failure;

    fn poll_frame(
        self: Pin<&mut Self>,
        context: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Failure>>> {
        match self.get_mut() {
            Self::App(answer) => Pin::new(answer).poll_frame(context),
            Self::Text(text) => {
                let frame = Pin::new(text).poll_frame(context);
                frame.map(|frame| frame.map(|frame| frame.map_err(|never| match never {})))
            }
        }
    }

    fn size_hint(&self) -> SizeHint {
        match self {
            Self::App(answer) => answer.size_hint(),
            Self::Text(text) => text.size_hint(),
        }
    }
}

fn answered(status: http::StatusCode, body: String) -> http::Response<Reply> {
    let mut answer = http::Response::new(Reply::Text(body));
    *answer.status_mut() = status;
    answer
}

/// The answer of the application, and its text for the messages of a device. A blob passes through.
async fn handle(app: &App, request: http::Request<String>) -> (http::Response<Reply>, String) {
    if request.uri().path() == super::TOOLS {
        let host = request.headers()[http::header::HOST].to_str().unwrap();
        let tools = super::tool_calls(app, &format!("http://{host}"));
        let answer = tools.handle(request).await;
        return (answer.map(Reply::App), String::new());
    }
    let messages = request.uri().path() == "/byok/messages";
    let answer = app.handle(request).await;
    if messages {
        let (status, body) = super::text(answer);
        (answered(status, body.clone()), body)
    } else {
        (answer.map(Reply::App), String::new())
    }
}

pub async fn serve(
    listener: TcpListener,
    app: App,
    log: Log,
    lost: Lost,
    turns: Turns,
    hello: Hello,
) {
    loop {
        let (stream, _) = listener.accept().await.unwrap();
        let (app, log, lost, turns) = (app.clone(), log.clone(), lost.clone(), turns.clone());
        let hello = hello.clone();
        let service = service_fn(move |request: http::Request<Incoming>| {
            let (app, log, lost, turns) = (app.clone(), log.clone(), lost.clone(), turns.clone());
            let hello = hello.clone();
            async move {
                let line = format!("{} {}", request.method(), request.uri().path());
                if request.method() == http::Method::PUT {
                    // The bytes of a blob, as they come.
                    let answer = app.handle(request).await;
                    let line = format!("{line} {}", answer.status().as_u16());
                    log.lock().unwrap().push(line);
                    return Ok::<_, Infallible>(answer.map(Reply::App));
                }
                let (parts, body) = request.into_parts();
                let body = text(body).await;
                if body.contains("conn.hello") {
                    *hello.lock().unwrap() = Some(body.clone());
                }
                let mut follows = vec!["task.started", "task.progress", "task.complete"];
                follows.retain(|kind| body.contains(kind));
                let lost = lost.load(SeqCst) && !follows.is_empty();
                let fate = if lost { "lost" } else { "arrived" };
                let reports = follows.iter().map(|kind| format!("{kind} {fate}"));
                log.lock().unwrap().extend(reports);
                let unavailable = http::StatusCode::SERVICE_UNAVAILABLE;
                if lost {
                    return Ok(answered(unavailable, String::new()));
                }
                let batch: Value = serde_json::from_str(&body).unwrap_or_default();
                let sent = batch["messages"].as_array().cloned().unwrap_or_default();
                let turn = turns
                    .lock()
                    .unwrap()
                    .take_if(|turn| sent.iter().any(|message| message["type"] == turn.on));
                let request = http::Request::from_parts(parts, body);
                let (answer, told) = match turn {
                    None => handle(&app, request).await,
                    Some(Turn { network, host, .. }) => match network {
                        Network::Delivers => {
                            host.await;
                            handle(&app, request).await
                        }
                        Network::LosesTheAnswer => {
                            handle(&app, request).await;
                            host.await;
                            (answered(unavailable, String::new()), String::new())
                        }
                        Network::Accepts => {
                            host.await;
                            let outcomes: Vec<Value> = sent
                                .iter()
                                .map(|message| json!({"id": message["id"], "outcome": "accepted"}))
                                .collect();
                            let body = json!({
                                "accepted": outcomes.len(),
                                "rejected": 0,
                                "outcomes": outcomes,
                            });
                            let body = body.to_string();
                            (answered(http::StatusCode::OK, body.clone()), body)
                        }
                    },
                };
                let answers: Value = serde_json::from_str(&told).unwrap_or_default();
                for message in &sent {
                    if message["type"] == "conn.hello" {
                        let said = message["payload"]["capabilities"].as_array().unwrap();
                        let said: Vec<_> = said.iter().filter_map(Value::as_str).collect();
                        log.lock()
                            .unwrap()
                            .push(format!("hello {}", said.join(",")));
                    }
                    let Some(task) = message["task_id"].as_str() else {
                        continue;
                    };
                    let mut kind = message["type"].as_str().unwrap_or_default().to_owned();
                    if kind == "task.cancelled" && message["payload"]["executor"].is_object() {
                        kind.push_str("+executor");
                    }
                    let outcomes = answers["outcomes"].as_array();
                    let outcome = outcomes
                        .into_iter()
                        .flatten()
                        .find(|outcome| outcome["id"] == message["id"]);
                    let outcome = outcome.map_or_else(
                        || "unanswered -".to_owned(),
                        |outcome| {
                            let reason = outcome["reason"].as_str().unwrap_or("-");
                            format!("{} {reason}", outcome["outcome"].as_str().unwrap())
                        },
                    );
                    log.lock().unwrap().push(format!("{kind} {task} {outcome}"));
                }
                log.lock()
                    .unwrap()
                    .push(format!("{line} {}", answer.status().as_u16()));
                Ok(answer)
            }
        });
        tokio::spawn(
            hyper::server::conn::http1::Builder::new()
                .serve_connection(TokioIo::new(stream), service),
        );
    }
}

/// The application behind a real socket of this machine. A token lives two seconds after
/// [`Coordinator::start`].
pub struct Coordinator {
    pub host: Host,
    pub server: String,
    pub log: Log,
    pub lost: Lost,
    pub turns: Turns,
    pub hello: Hello,
}

impl Coordinator {
    pub async fn start() -> Self {
        Self::start_with(2).await
    }

    pub async fn start_with(access_token_seconds: u32) -> Self {
        let settings = Settings {
            access_token_seconds,
            hold_ms: 1_000,
            ..Settings::default()
        };
        let clock = Host::new().clock;
        Self::serving(Host::with(Arc::new(Machine), clock, settings)).await
    }

    pub async fn serving(host: Host) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let server = format!("http://{}", listener.local_addr().unwrap());
        let (log, lost, turns) = (Log::default(), Lost::default(), Turns::default());
        let hello = Hello::default();
        let app = host.app.clone();
        tokio::spawn(serve(
            listener,
            app,
            log.clone(),
            lost.clone(),
            turns.clone(),
            hello.clone(),
        ));
        Self {
            host,
            server,
            log,
            lost,
            turns,
            hello,
        }
    }

    /// Everything that the product reads about a run until its end.
    pub async fn live(&self, session: &str, run: &str) -> String {
        let address = self.server.strip_prefix("http://").unwrap();
        let mut stream = TcpStream::connect(address).await.unwrap();
        let request = format!(
            "GET /byok/host/live?run={run} HTTP/1.1\r\nHost: {address}\r\n\
             Cookie: {session}\r\nConnection: close\r\n\r\n"
        );
        stream.write_all(request.as_bytes()).await.unwrap();
        let mut answer = String::new();
        stream.read_to_string(&mut answer).await.unwrap();
        answer
    }

    pub fn logged(&self, line: &str) -> bool {
        self.log.lock().unwrap().iter().any(|entry| entry == line)
    }

    pub async fn completed(&self, attempt: &str) {
        let outcome = async {
            loop {
                if let Some(outcome) = self.host.outcome("a", attempt).await {
                    return outcome;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        };
        let outcome = tokio::time::timeout(Duration::from_secs(20), outcome).await;
        let outcome = outcome.unwrap_or_else(|_| panic!("{:#?}", self.log.lock().unwrap()));
        assert!(outcome.starts_with("Completed"), "{outcome}");
    }
}
