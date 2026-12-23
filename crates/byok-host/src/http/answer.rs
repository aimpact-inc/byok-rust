//! Bodies: how much of one is read, and what an answer looks like.

use super::Failure;
use bytes::{BufMut, Bytes};
use http::{HeaderValue, Response, StatusCode, header};
use http_body::{Body, Frame, SizeHint};
use std::convert::Infallible;
use std::fmt;
use std::future::poll_fn;
use std::pin::{Pin, pin};
use std::task::{Context, Poll};

/// The JSON body of an answer. It can hold a token, so `Debug` hides it.
#[derive(Default)]
pub struct Answer(Bytes);

impl Answer {
    pub fn into_bytes(self) -> Bytes {
        self.0
    }
}

impl fmt::Debug for Answer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Answer({} bytes)", self.0.len())
    }
}

impl Body for Answer {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        _: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Infallible>>> {
        let all = std::mem::take(&mut self.0);
        Poll::Ready((!all.is_empty()).then_some(Ok(Frame::data(all))))
    }

    fn is_end_stream(&self) -> bool {
        self.0.is_empty()
    }

    fn size_hint(&self) -> SizeHint {
        SizeHint::with_exact(self.0.len() as u64)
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
    let mut answer = Response::new(Answer(body.into()));
    *answer.status_mut() = status;
    let headers = answer.headers_mut();
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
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
