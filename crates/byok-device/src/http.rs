//! Requests to the Host. Every one goes to the same origin.

use byok_wire::v9::http::SecretText;
use reqwest::header::HeaderValue;
use reqwest::redirect::Policy;
use reqwest::{Method, Response};
use std::error::Error as _;
use std::fmt;
use std::time::{Duration, SystemTime};
use url::{Host, Url};

#[derive(Debug, thiserror::Error)]
pub enum HttpError {
    #[error("the server URL {0}")]
    ServerUrl(&'static str),
    /// The server may or may not have acted on the request.
    #[error("no answer from the server: {0}")]
    Network(String),
    /// The server has acted on the request.
    #[error("the answer of the server {0}")]
    Answer(&'static str),
}

/// A body is JSON.
#[derive(Clone, Copy)]
pub enum Ask<'a> {
    Get,
    Post(&'a str),
    Put(&'a str),
}

impl fmt::Debug for Ask<'_> {
    /// The body may hold secrets.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Get => "Get",
            Self::Post(_) => "Post(..)",
            Self::Put(_) => "Put(..)",
        })
    }
}

/// An address that the Host gives for a content is no part of this. See [`Client::download`].
#[derive(Clone, Copy)]
pub struct Request<'a> {
    /// From the root of the origin, with the query string when there is one.
    pub path: &'a str,
    pub token: Option<&'a SecretText>,
    pub ask: Ask<'a>,
    /// The Host does the same thing once, however often it is asked with one key.
    pub idempotency_key: Option<&'a str>,
    /// From the name lookup to the last byte of the answer.
    pub deadline: Duration,
    pub max_answer_bytes: usize,
}

impl fmt::Debug for Request<'_> {
    /// The body may hold secrets.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Request")
            .field("path", &self.path)
            .finish_non_exhaustive()
    }
}

/// Any status, with a text or with bytes.
pub struct Answer<Body = String> {
    pub status: u16,
    /// The pause that the server asks for.
    pub retry_after: Option<Duration>,
    /// Empty when the status is no success and the body cannot be read.
    pub body: Body,
}

impl<Body> fmt::Debug for Answer<Body> {
    /// The body may hold secrets.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Answer")
            .field("status", &self.status)
            .finish_non_exhaustive()
    }
}

#[derive(Clone, Debug)]
pub struct Client {
    client: reqwest::Client,
    origin: Url,
}

impl Client {
    /// Only the origin of the URL counts.
    pub fn new(server_url: &str) -> Result<Self, HttpError> {
        let refused = |why| Err(HttpError::ServerUrl(why));
        // No error quotes the URL, which may hold a password.
        let Ok(url) = Url::parse(server_url) else {
            return refused("is not a URL");
        };
        if !url.username().is_empty() || url.password().is_some() {
            return refused("must not contain a user name or a password");
        }
        let is_local = match url.host() {
            Some(Host::Domain(name)) => name == "localhost",
            Some(Host::Ipv4(address)) => address.is_loopback(),
            Some(Host::Ipv6(address)) => address.is_loopback(),
            None => false,
        };
        // The pairing code and the token must not cross a network in the clear.
        if url.scheme() != "https" && !(url.scheme() == "http" && is_local) {
            return refused("must use https, or http on this machine");
        }
        // A redirect would hand the pairing code to another server.
        let mut client = reqwest::Client::builder().redirect(Policy::none());
        if is_local {
            // Another machine cannot reach this one under a loopback address.
            client = client.no_proxy();
        }
        let client = client.build().map_err(network)?;
        let origin = url.join("/").expect("an http URL has a root");
        Ok(Self { client, origin })
    }

    /// The scheme, the host and the port, in the one form that a browser gives them.
    pub fn origin(&self) -> String {
        self.origin.origin().ascii_serialization()
    }

    /// To drop the future ends the connection, and with it a long poll.
    pub async fn send(&self, request: &Request<'_>) -> Result<Answer, HttpError> {
        self.converse(request, None).await
    }

    /// With one more header, a name and its value.
    pub(crate) async fn send_with(
        &self,
        request: &Request<'_>,
        header: (&str, &str),
    ) -> Result<Answer, HttpError> {
        self.converse(request, Some(header)).await
    }

    async fn converse(
        &self,
        request: &Request<'_>,
        header: Option<(&str, &str)>,
    ) -> Result<Answer, HttpError> {
        let conversation = async {
            let response = self.start(request, header).await.map_err(network)?;
            read(response, request.max_answer_bytes, text).await
        };
        within(request.deadline, conversation).await
    }

    /// Reads from an address that the Host gave, which may be of another server. It is relative to
    /// the Host otherwise.
    pub async fn download(
        &self,
        address: &SecretText,
        deadline: Duration,
        max_answer_bytes: usize,
    ) -> Result<Answer<Vec<u8>>, HttpError> {
        let url = self.address(address)?;
        let conversation = async {
            let response = self.client.get(url).send().await.map_err(network)?;
            read(response, max_answer_bytes, Ok).await
        };
        within(deadline, conversation).await
    }

    /// Writes to such an address. The answer is only its status.
    pub async fn upload(
        &self,
        address: &SecretText,
        content_type: &str,
        content: Vec<u8>,
        deadline: Duration,
    ) -> Result<u16, HttpError> {
        let request = self.client.put(self.address(address)?);
        let request = request.header("content-type", content_type).body(content);
        let conversation = async {
            let response = request.send().await.map_err(network)?;
            Ok(response.status().as_u16())
        };
        within(deadline, conversation).await
    }

    fn address(&self, address: &SecretText) -> Result<Url, HttpError> {
        let url = self.origin.join(address.expose()).ok();
        // The content must not cross a network in the clear, and no other service of this machine
        // is for the Host.
        let allowed = |url: &Url| url.origin() == self.origin.origin() || url.scheme() == "https";
        let refused = "of a content must be of the server or use https";
        url.filter(allowed).ok_or(HttpError::ServerUrl(refused))
    }

    async fn start(
        &self,
        request: &Request<'_>,
        header: Option<(&str, &str)>,
    ) -> reqwest::Result<Response> {
        let mut url = self.origin.clone();
        let (path, query) = match request.path.split_once('?') {
            Some((path, query)) => (path, Some(query)),
            None => (request.path, None),
        };
        url.set_path(path);
        url.set_query(query);
        let (method, body) = match request.ask {
            Ask::Get => (Method::GET, None),
            Ask::Post(body) => (Method::POST, Some(body)),
            Ask::Put(body) => (Method::PUT, Some(body)),
        };
        let mut builder = self.client.request(method, url);
        if let Some(body) = body {
            builder = builder
                .header("content-type", "application/json")
                .body(body.to_owned());
        }
        if let Some(token) = request.token {
            builder = builder.bearer_auth(token.expose());
        }
        if let Some(key) = request.idempotency_key {
            builder = builder.header("idempotency-key", key);
        }
        if let Some((name, value)) = header {
            builder = builder.header(name, value);
        }
        builder.send().await
    }
}

async fn within<T>(
    deadline: Duration,
    conversation: impl Future<Output = Result<T, HttpError>>,
) -> Result<T, HttpError> {
    tokio::time::timeout(deadline, conversation)
        .await
        .unwrap_or_else(|_| Err(HttpError::Network("it took too long".to_owned())))
}

fn text(bytes: Vec<u8>) -> Result<String, HttpError> {
    String::from_utf8(bytes).map_err(|_| HttpError::Answer("is not text"))
}

async fn read<Body: Default>(
    mut response: Response,
    limit: usize,
    form: impl FnOnce(Vec<u8>) -> Result<Body, HttpError>,
) -> Result<Answer<Body>, HttpError> {
    let status = response.status().as_u16();
    let succeeded = response.status().is_success();
    let retry_after = response.headers().get("retry-after").and_then(pause);
    let body = match read_bytes(&mut response, limit).await.and_then(form) {
        Ok(body) => body,
        // The status says enough without the page of a gateway.
        Err(_) if !succeeded => Body::default(),
        Err(error) => return Err(error),
    };
    Ok(Answer {
        status,
        retry_after,
        body,
    })
}

async fn read_bytes(response: &mut Response, limit: usize) -> Result<Vec<u8>, HttpError> {
    let mut bytes = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(network)? {
        if bytes.len() + chunk.len() > limit {
            return Err(HttpError::Answer("is too long"));
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}

/// Seconds, or a date by the clock of this machine. Anything else names no pause.
fn pause(value: &HeaderValue) -> Option<Duration> {
    let value = value.to_str().ok()?.trim();
    if let Ok(seconds) = value.parse() {
        return Some(Duration::from_secs(seconds));
    }
    let date = httpdate::parse_http_date(value).ok()?;
    // A date that is over names no pause.
    Some(date.duration_since(SystemTime::now()).unwrap_or_default())
}

/// With the causes, because the outer error only says that the request failed.
fn network(error: reqwest::Error) -> HttpError {
    let error = error.without_url();
    let mut text = error.to_string();
    let mut cause = error.source();
    while let Some(error) = cause {
        text += &format!(": {error}");
        cause = error.source();
    }
    HttpError::Network(text)
}
