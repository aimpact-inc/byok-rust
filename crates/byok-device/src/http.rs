//! Requests to the Host. Every one goes to the same origin.

use byok_wire::v10::http::SecretText;
use bytes::Bytes;
use http::header::{HeaderMap, HeaderName, HeaderValue};
use http::{Method, StatusCode, Uri, header};
use http_body::Body;
use http_body_util::combinators::UnsyncBoxBody;
use http_body_util::{BodyExt as _, Full};
use reqwest::Response;
use reqwest::redirect::Policy;
use std::error::Error as _;
use std::fmt;
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, SystemTime};
use url::{Host, Url};

/// The virtual origin used by [`Client::in_process`].
pub const IN_PROCESS_ORIGIN: &str = "https://byok.internal";

type BoxBody = UnsyncBoxBody<Bytes, HttpError>;
type InProcessFuture = Pin<Box<dyn Future<Output = http::Response<BoxBody>> + Send>>;
type InProcessHandler = dyn Fn(http::Request<Full<Bytes>>) -> InProcessFuture + Send + Sync;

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

#[derive(Clone)]
enum Transport {
    Network(reqwest::Client),
    InProcess {
        handler: Arc<InProcessHandler>,
        external_https: Option<reqwest::Client>,
    },
}

impl fmt::Debug for Transport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Network(client) => f.debug_tuple("Network").field(client).finish(),
            Self::InProcess { external_https, .. } => f
                .debug_struct("InProcess")
                .field("external_https", external_https)
                .finish_non_exhaustive(),
        }
    }
}

enum Route<'a> {
    Network(&'a reqwest::Client),
    InProcess(&'a InProcessHandler),
}

enum ReplyBody {
    Network(Response),
    InProcess(BoxBody),
}

impl ReplyBody {
    async fn next_chunk(&mut self) -> Result<Option<Bytes>, HttpError> {
        match self {
            Self::Network(response) => response.chunk().await.map_err(network),
            Self::InProcess(body) => {
                while let Some(frame) = body.frame().await {
                    let frame = frame?;
                    if let Ok(data) = frame.into_data() {
                        return Ok(Some(data));
                    }
                }
                Ok(None)
            }
        }
    }
}

struct Reply {
    status: StatusCode,
    retry_after: Option<Duration>,
    body: ReplyBody,
}

impl Reply {
    fn from_network(response: Response) -> Self {
        let status = response.status();
        let retry_after = response.headers().get(header::RETRY_AFTER).and_then(pause);
        Self {
            status,
            retry_after,
            body: ReplyBody::Network(response),
        }
    }

    fn from_in_process(response: http::Response<BoxBody>) -> Self {
        let status = response.status();
        let retry_after = response.headers().get(header::RETRY_AFTER).and_then(pause);
        Self {
            status,
            retry_after,
            body: ReplyBody::InProcess(response.into_body()),
        }
    }
}

#[derive(Clone, Debug)]
pub struct Client {
    transport: Transport,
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
        Ok(Self {
            transport: Transport::Network(client),
            origin,
        })
    }

    /// Sends requests directly to an in-process handler at [`IN_PROCESS_ORIGIN`].
    ///
    /// External `https://` content addresses are refused until [`Self::with_external_https`] is
    /// called.
    pub fn in_process<F, Fut, B>(handler: F) -> Self
    where
        F: Fn(http::Request<Full<Bytes>>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = http::Response<B>> + Send + 'static,
        B: Body<Data = Bytes> + Send + 'static,
        B::Error: fmt::Display,
    {
        let handler: Arc<InProcessHandler> = Arc::new(move |request| {
            let future = handler(request);
            Box::pin(async move {
                let response = future.await;
                // Match hyper's stream-abort semantics: internal body error text stays on the Host.
                response.map(|body| {
                    body.map_err(|_| HttpError::Network("the response body failed".to_owned()))
                        .boxed_unsync()
                })
            })
        });
        let origin = Url::parse(IN_PROCESS_ORIGIN).expect("IN_PROCESS_ORIGIN is a valid https URL");
        Self {
            transport: Transport::InProcess {
                handler,
                external_https: None,
            },
            origin,
        }
    }

    /// Allows [`Self::download`] and [`Self::upload`] on an in-process client to reach external
    /// `https://` addresses, such as presigned object-storage URLs.
    ///
    /// A network client already permits external `https://` addresses and is returned unchanged.
    pub fn with_external_https(self) -> Result<Self, HttpError> {
        let transport = match self.transport {
            Transport::Network(client) => Transport::Network(client),
            Transport::InProcess { handler, .. } => {
                let client = reqwest::Client::builder()
                    .redirect(Policy::none())
                    .build()
                    .map_err(network)?;
                Transport::InProcess {
                    handler,
                    external_https: Some(client),
                }
            }
        };
        Ok(Self {
            transport,
            origin: self.origin,
        })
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
            let url = build_url(&self.origin, request.path);
            let (method, body) = match request.ask {
                Ask::Get => (Method::GET, None),
                Ask::Post(body) => (Method::POST, Some(Bytes::copy_from_slice(body.as_bytes()))),
                Ask::Put(body) => (Method::PUT, Some(Bytes::copy_from_slice(body.as_bytes()))),
            };
            let headers = request_headers(request, body.is_some(), header)?;
            let reply = self.dispatch(method, &url, headers, body).await?;
            read(reply, request.max_answer_bytes, text).await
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
            let reply = self
                .dispatch(Method::GET, &url, HeaderMap::new(), None)
                .await?;
            read(reply, max_answer_bytes, Ok).await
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
        let url = self.address(address)?;
        let mut headers = HeaderMap::new();
        let value = HeaderValue::from_str(content_type)
            .map_err(|_| HttpError::Network("invalid content-type header".to_owned()))?;
        headers.insert(header::CONTENT_TYPE, value);
        let conversation = async {
            let reply = self
                .dispatch(Method::PUT, &url, headers, Some(Bytes::from(content)))
                .await?;
            Ok(reply.status.as_u16())
        };
        within(deadline, conversation).await
    }

    fn address(&self, address: &SecretText) -> Result<Url, HttpError> {
        let url = self.origin.join(address.expose()).ok();
        // The content must not cross a network in the clear, and no other service of this machine
        // is for the Host.
        let allowed = |url: &Url| url.origin() == self.origin.origin() || url.scheme() == "https";
        let refused = "of a content must be of the server or use https";
        let url = url.filter(allowed).ok_or(HttpError::ServerUrl(refused))?;
        self.route(&url)?;
        Ok(url)
    }

    fn route(&self, url: &Url) -> Result<Route<'_>, HttpError> {
        match &self.transport {
            Transport::Network(client) => Ok(Route::Network(client)),
            Transport::InProcess {
                handler,
                external_https,
            } => {
                if url.origin() == self.origin.origin() {
                    Ok(Route::InProcess(handler.as_ref()))
                } else if let Some(client) = external_https {
                    Ok(Route::Network(client))
                } else {
                    Err(HttpError::ServerUrl(
                        "of a content outside the in-process host requires external https",
                    ))
                }
            }
        }
    }

    async fn dispatch(
        &self,
        method: Method,
        url: &Url,
        headers: HeaderMap,
        body: Option<Bytes>,
    ) -> Result<Reply, HttpError> {
        match self.route(url)? {
            Route::Network(client) => {
                let mut builder = client.request(method, url.clone()).headers(headers);
                if let Some(body) = body {
                    builder = builder.body(body);
                }
                let response = builder.send().await.map_err(network)?;
                Ok(Reply::from_network(response))
            }
            Route::InProcess(handler) => {
                let request = build_in_process_request(method, url, headers, body)?;
                let response = handler(request).await;
                Ok(Reply::from_in_process(response))
            }
        }
    }
}

fn build_url(origin: &Url, path_and_query: &str) -> Url {
    let mut url = origin.clone();
    let (path, query) = match path_and_query.split_once('?') {
        Some((path, query)) => (path, Some(query)),
        None => (path_and_query, None),
    };
    url.set_path(path);
    url.set_query(query);
    url
}

fn request_headers(
    request: &Request<'_>,
    has_json_body: bool,
    extra: Option<(&str, &str)>,
) -> Result<HeaderMap, HttpError> {
    let mut headers = HeaderMap::new();
    if has_json_body {
        headers.insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        );
    }
    if let Some(token) = request.token {
        let mut value = HeaderValue::from_str(&format!("Bearer {}", token.expose()))
            .map_err(|_| HttpError::Network("invalid authorization header".to_owned()))?;
        value.set_sensitive(true);
        headers.insert(header::AUTHORIZATION, value);
    }
    if let Some(key) = request.idempotency_key {
        let value = HeaderValue::from_str(key)
            .map_err(|_| HttpError::Network("invalid idempotency-key header".to_owned()))?;
        headers.insert("idempotency-key", value);
    }
    if let Some((name, value)) = extra {
        let name = HeaderName::from_bytes(name.as_bytes())
            .map_err(|_| HttpError::Network("invalid request header name".to_owned()))?;
        let value = HeaderValue::from_str(value)
            .map_err(|_| HttpError::Network("invalid request header value".to_owned()))?;
        headers.insert(name, value);
    }
    Ok(headers)
}

fn build_in_process_request(
    method: Method,
    url: &Url,
    mut headers: HeaderMap,
    body: Option<Bytes>,
) -> Result<http::Request<Full<Bytes>>, HttpError> {
    let target = match url.query() {
        Some(query) => format!("{}?{query}", url.path()),
        None => url.path().to_owned(),
    };
    let uri: Uri = target
        .parse()
        .map_err(|_| HttpError::Network("invalid request target".to_owned()))?;
    if !headers.contains_key(header::HOST)
        && let Some(host) = url.host_str()
    {
        let authority = match url.port() {
            Some(port) => format!("{host}:{port}"),
            None => host.to_owned(),
        };
        let value = HeaderValue::from_str(&authority)
            .map_err(|_| HttpError::Network("invalid host header".to_owned()))?;
        headers.insert(header::HOST, value);
    }
    let mut builder = http::Request::builder().method(method).uri(uri);
    if let Some(map) = builder.headers_mut() {
        *map = headers;
    }
    builder
        .body(Full::new(body.unwrap_or_default()))
        .map_err(|_| HttpError::Network("invalid request".to_owned()))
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

async fn read<Out: Default>(
    mut reply: Reply,
    limit: usize,
    form: impl FnOnce(Vec<u8>) -> Result<Out, HttpError>,
) -> Result<Answer<Out>, HttpError> {
    let status = reply.status.as_u16();
    let succeeded = reply.status.is_success();
    let retry_after = reply.retry_after;
    let body = match read_bytes(&mut reply.body, limit).await.and_then(form) {
        Ok(body) => body,
        // The status says enough without the page of a gateway.
        Err(_) if !succeeded => Out::default(),
        Err(error) => return Err(error),
    };
    Ok(Answer {
        status,
        retry_after,
        body,
    })
}

async fn read_bytes(body: &mut ReplyBody, limit: usize) -> Result<Vec<u8>, HttpError> {
    let mut bytes = Vec::new();
    while let Some(chunk) = body.next_chunk().await? {
        if chunk.len() > limit.saturating_sub(bytes.len()) {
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
