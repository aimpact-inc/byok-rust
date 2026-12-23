//! The application over HTTP, with the clock of this machine.

use super::Host;
use async_trait::async_trait;
use byok_host::http::{Answer, App, Environment, Failure, Settings};
use http_body::Body as _;
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use std::convert::Infallible;
use std::future::poll_fn;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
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

/// The path and the status of every answer, and what became of each report after a claim.
pub type Log = Arc<Mutex<Vec<String>>>;

/// What the network does with the reports that follow a claim.
pub type Lost = Arc<AtomicBool>;

async fn text(mut body: Incoming) -> String {
    let mut text = Vec::new();
    while let Some(frame) = poll_fn(|context| Pin::new(&mut body).poll_frame(context)).await {
        if let Ok(data) = frame.unwrap().into_data() {
            text.extend_from_slice(&data);
        }
    }
    String::from_utf8(text).unwrap()
}

async fn serve(listener: TcpListener, app: App, log: Log, lost: Lost) {
    loop {
        let (stream, _) = listener.accept().await.unwrap();
        let (app, log, lost) = (app.clone(), log.clone(), lost.clone());
        let service = service_fn(move |request: http::Request<Incoming>| {
            let (app, log, lost) = (app.clone(), log.clone(), lost.clone());
            async move {
                let line = format!("{} {}", request.method(), request.uri().path());
                if request.method() == http::Method::PUT {
                    // The bytes of a blob, as they come.
                    let answer = app.handle(request).await;
                    let line = format!("{line} {}", answer.status().as_u16());
                    log.lock().unwrap().push(line);
                    return Ok::<_, Infallible>(answer);
                }
                let (parts, body) = request.into_parts();
                let body = text(body).await;
                let mut follows = vec!["task.started", "task.progress", "task.complete"];
                follows.retain(|kind| body.contains(kind));
                let lost = lost.load(SeqCst) && !follows.is_empty();
                let fate = if lost { "lost" } else { "arrived" };
                let reports = follows.iter().map(|kind| format!("{kind} {fate}"));
                log.lock().unwrap().extend(reports);
                if lost {
                    let mut answer = http::Response::new(Answer::default());
                    *answer.status_mut() = http::StatusCode::SERVICE_UNAVAILABLE;
                    return Ok(answer);
                }
                let answer = app.handle(http::Request::from_parts(parts, body)).await;
                let line = format!("{line} {}", answer.status().as_u16());
                log.lock().unwrap().push(line);
                Ok(answer)
            }
        });
        tokio::spawn(
            hyper::server::conn::http1::Builder::new()
                .serve_connection(TokioIo::new(stream), service),
        );
    }
}

/// The application behind a real socket of this machine. A token lives two seconds.
pub struct Coordinator {
    pub host: Host,
    pub server: String,
    pub log: Log,
    pub lost: Lost,
}

impl Coordinator {
    pub async fn start() -> Self {
        let settings = Settings {
            access_token_seconds: 2,
            hold_ms: 1_000,
        };
        let clock = Host::new().clock;
        let host = Host::with(Arc::new(Machine), clock, settings);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let server = format!("http://{}", listener.local_addr().unwrap());
        let (log, lost) = (Log::default(), Lost::default());
        tokio::spawn(serve(listener, host.app.clone(), log.clone(), lost.clone()));
        Self {
            host,
            server,
            log,
            lost,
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
