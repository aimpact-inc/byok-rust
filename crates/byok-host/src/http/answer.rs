//! Bodies: how much of one is read, and what an answer looks like.

use super::{Environment, Failure};
use async_trait::async_trait;
use byok_store::blobs::Reader;
use bytes::{BufMut, Bytes};
use http::{HeaderValue, Response, StatusCode, header};
use http_body::{Body, Frame, SizeHint};
use std::fmt;
use std::future::poll_fn;
use std::pin::{Pin, pin};
use std::sync::Arc;
use std::task::{Context, Poll, ready};

/// The body of an answer: JSON, or a stream. JSON can hold a token, so `Debug` hides it.
pub struct Answer(Content);

enum Content {
    Whole(Bytes),
    Stream {
        /// How many bytes are to come, if somebody knows.
        left: Option<u64>,
        next: Next,
    },
    Over,
}

/// Where the bytes of a stream come from, one piece after the other.
#[async_trait]
pub(super) trait Chunks: Send {
    /// Nothing at the end. No piece is empty.
    async fn next(&mut self) -> Result<Option<Bytes>, Failure>;
}

#[async_trait]
impl Chunks for Reader {
    async fn next(&mut self) -> Result<Option<Bytes>, Failure> {
        Ok(Reader::next(self).await?.map(Bytes::from))
    }
}

/// The next piece, and the source of the ones after it.
type Next = Pin<Box<dyn Future<Output = (Source, Result<Option<Bytes>, Failure>)> + Send>>;

struct Source {
    chunks: Box<dyn Chunks>,
    environment: Arc<dyn Environment>,
}

impl Source {
    fn next(mut self) -> Next {
        Box::pin(async move {
            let chunk = self.chunks.next().await;
            // The status is sent already, so nobody else would tell of it.
            if let Err(failure) = &chunk {
                self.environment.failed(failure);
            }
            (self, chunk)
        })
    }
}

impl Default for Answer {
    fn default() -> Self {
        Self(Content::Whole(Bytes::new()))
    }
}

impl fmt::Debug for Answer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.left() {
            Some(left) => write!(f, "Answer({left} bytes)"),
            None => f.write_str("Answer(..)"),
        }
    }
}

impl Answer {
    fn left(&self) -> Option<u64> {
        match &self.0 {
            Content::Whole(all) => Some(all.len() as u64),
            Content::Stream { left, .. } => *left,
            Content::Over => Some(0),
        }
    }
}

/// An error ends a blob before its declared length, so that no client takes a part for the whole.
impl Body for Answer {
    type Data = Bytes;
    type Error = Failure;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Failure>>> {
        let bytes = match &mut self.0 {
            Content::Whole(all) => Ok(Some(std::mem::take(all)).filter(|all| !all.is_empty())),
            Content::Stream { left, next } => {
                let (source, chunk) = ready!(next.as_mut().poll(context));
                if let (Some(left), Ok(Some(chunk))) = (left, &chunk) {
                    *left = left.saturating_sub(chunk.len() as u64);
                }
                *next = source.next();
                chunk
            }
            Content::Over => Ok(None),
        };
        if !matches!(bytes, Ok(Some(_))) {
            self.0 = Content::Over;
        }
        Poll::Ready(bytes.transpose().map(|bytes| bytes.map(Frame::data)))
    }

    fn is_end_stream(&self) -> bool {
        self.left() == Some(0)
    }

    fn size_hint(&self) -> SizeHint {
        self.left()
            .map_or_else(SizeHint::default, SizeHint::with_exact)
    }
}

/// Why a handler gave no regular answer.
pub(super) enum Stop {
    Refused(Response<Answer>),
    Failed(Failure),
}

impl From<Response<Answer>> for Stop {
    fn from(answer: Response<Answer>) -> Self {
        Self::Refused(answer)
    }
}

impl From<Failure> for Stop {
    fn from(failure: Failure) -> Self {
        Self::Failed(failure)
    }
}

/// An error that no input of a client causes.
pub(super) fn internal(error: impl Into<Failure>) -> Stop {
    Stop::Failed(error.into())
}

pub(super) fn json(status: StatusCode, body: String) -> Response<Answer> {
    let mut answer = Response::new(Answer(Content::Whole(body.into())));
    *answer.status_mut() = status;
    let headers = answer.headers_mut();
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    answer
}

pub(super) fn empty(status: StatusCode) -> Response<Answer> {
    let mut answer = Response::new(Answer::default());
    *answer.status_mut() = status;
    answer
}

fn stream(
    chunks: impl Chunks + 'static,
    left: Option<u64>,
    environment: Arc<dyn Environment>,
) -> Response<Answer> {
    let chunks = Box::new(chunks);
    let source = Source {
        chunks,
        environment,
    };
    let next = source.next();
    Response::new(Answer(Content::Stream { left, next }))
}

/// Server-sent events.
pub(super) fn events(
    chunks: impl Chunks + 'static,
    environment: Arc<dyn Environment>,
) -> Response<Answer> {
    let mut answer = stream(chunks, None, environment);
    let headers = answer.headers_mut();
    let kind = HeaderValue::from_static("text/event-stream");
    headers.insert(header::CONTENT_TYPE, kind);
    headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    answer
}

/// A browser must not take what a user or an agent made for a page of this server.
pub(super) fn blob(
    reader: Reader,
    content_type: &str,
    environment: Arc<dyn Environment>,
) -> Response<Answer> {
    let left = reader.size();
    let mut answer = stream(reader, Some(left), environment);
    let headers = answer.headers_mut();
    for (name, value) in [
        (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
        (header::CONTENT_DISPOSITION, "attachment"),
        (header::CACHE_CONTROL, "no-store"),
    ] {
        headers.insert(name, HeaderValue::from_static(value));
    }
    headers.insert(header::CONTENT_LENGTH, left.into());
    // The protocol takes any text as a type, and a header does not.
    if let Ok(content_type) = HeaderValue::from_str(content_type) {
        headers.insert(header::CONTENT_TYPE, content_type);
    }
    answer
}

pub(super) fn refuse(status: StatusCode, why: &'static str) -> Response<Answer> {
    json(status, serde_json::json!({ "error": why }).to_string())
}

/// One answer for every credential that is missing, wrong, expired or revoked.
pub(super) fn unauthorized() -> Response<Answer> {
    refuse(StatusCode::UNAUTHORIZED, "unauthorized")
}

/// Stops at the limit. The declared length refuses a body early, and the counting covers one that
/// declares none or a wrong one.
pub(super) async fn read<B: Body>(body: B, limit: usize) -> Result<String, Stop> {
    let too_large = || {
        Stop::from(refuse(
            StatusCode::PAYLOAD_TOO_LARGE,
            "request body too large",
        ))
    };
    let unreadable = || {
        let why = "the request body is not UTF-8 text";
        Stop::from(refuse(StatusCode::BAD_REQUEST, why))
    };
    let mut body = pin!(body);
    if body.size_hint().lower() > limit as u64 {
        return Err(too_large());
    }
    let mut text = Vec::new();
    while let Some(frame) = poll_fn(|context| body.as_mut().poll_frame(context)).await {
        let Ok(data) = frame.map_err(|_| unreadable())?.into_data() else {
            continue;
        };
        if bytes::Buf::remaining(&data) > limit - text.len() {
            return Err(too_large());
        }
        text.put(data);
    }
    String::from_utf8(text).map_err(|_| unreadable())
}
