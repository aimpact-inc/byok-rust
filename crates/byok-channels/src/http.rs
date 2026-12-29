//! The connection to the platforms.

use serde_json::Value;
use std::time::Duration;

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("this is not the URL of an HTTP proxy")]
pub struct InvalidProxy;

/// All bots can share one.
#[derive(Clone, Debug)]
pub struct Http(pub(crate) reqwest::Client);

impl Http {
    /// Without `proxy` it uses the one of the environment, such as `HTTPS_PROXY`.
    pub fn new(proxy: Option<&str>) -> Result<Self, InvalidProxy> {
        let mut client = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(10))
            // A redirect would take the token along.
            .redirect(reqwest::redirect::Policy::none())
            // A WebSocket begins as a request of HTTP/1.1.
            .http1_only();
        if let Some(proxy) = proxy {
            client = client.proxy(reqwest::Proxy::all(proxy).map_err(|_| InvalidProxy)?);
        }
        Ok(Self(client.build().map_err(|_| InvalidProxy)?))
    }
}

/// An answer of a platform. The body is `Null` when it is no JSON.
pub(crate) struct Answer {
    pub status: u16,
    pub retry_after: Option<f64>,
    pub body: Value,
}

/// No answer. The error of `reqwest` does not leave this module, because its URL has the token of
/// Telegram.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Lost {
    /// The platform certainly got nothing.
    NotSent,
    Perhaps(&'static str),
}

pub(crate) async fn ask(
    request: reqwest::RequestBuilder,
    at_most: Duration,
) -> Result<Answer, Lost> {
    let lost = |error: reqwest::Error| {
        if error.is_connect() || error.is_builder() {
            Lost::NotSent
        } else if error.is_timeout() {
            Lost::Perhaps("no answer in time")
        } else {
            Lost::Perhaps("the connection broke")
        }
    };
    let answer = request.timeout(at_most).send().await.map_err(lost)?;
    let status = answer.status().as_u16();
    let retry_after = answer.headers().get(reqwest::header::RETRY_AFTER);
    let retry_after = retry_after.and_then(|it| it.to_str().ok()?.parse().ok());
    let body = answer
        .bytes()
        .await
        .map_err(|_| Lost::Perhaps("the answer broke off"))?;
    Ok(Answer {
        status,
        retry_after,
        body: serde_json::from_slice(&body).unwrap_or_default(),
    })
}

/// Longer after each failure in a row.
#[derive(Debug, Default)]
pub(crate) struct Backoff(u32);

impl Backoff {
    pub fn reset(&mut self) {
        self.0 = 0;
    }

    pub async fn wait(&mut self) {
        let seconds = 1 << self.0.min(6);
        self.0 += 1;
        tokio::time::sleep(Duration::from_secs(seconds.min(60))).await;
    }
}
