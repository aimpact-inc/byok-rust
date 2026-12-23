//! Requests to the Host. Every one goes to the same origin.
//!
//! The client blocks its thread. A thread that waits in a long poll may be abandoned.

use crate::identity::AccessToken;
use std::fmt;
use std::time::Duration;
use url::{Host, Url};

#[derive(Debug, thiserror::Error)]
pub enum HttpError {
    #[error("the server URL {0}")]
    ServerUrl(&'static str),
    /// The server may or may not have acted on the request.
    #[error("no answer from the server: {0}")]
    Network(String),
}

/// A POST with a JSON body, or a GET without one.
#[derive(Clone, Copy)]
pub struct Request<'a> {
    /// From the root of the origin, with the query string when there is one.
    pub path: &'a str,
    pub token: Option<&'a AccessToken>,
    pub body: Option<&'a str>,
    /// From the name lookup to the last byte of the answer.
    pub deadline: Duration,
    pub max_answer_bytes: u64,
}

impl fmt::Debug for Request<'_> {
    /// The body may hold secrets.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Request")
            .field("path", &self.path)
            .finish_non_exhaustive()
    }
}

/// Any status.
pub struct Answer {
    pub status: u16,
    pub text: String,
}

impl fmt::Debug for Answer {
    /// The text may hold secrets.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Answer")
            .field("status", &self.status)
            .finish_non_exhaustive()
    }
}

#[derive(Clone, Debug)]
pub struct Client {
    agent: ureq::Agent,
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
        // The pairing code and the token must not cross a network in the clear.
        let is_local = match url.host() {
            Some(Host::Domain(name)) => name == "localhost" || name.ends_with(".localhost"),
            Some(Host::Ipv4(address)) => address.is_loopback(),
            Some(Host::Ipv6(address)) => address.is_loopback(),
            None => false,
        };
        if url.scheme() != "https" && !(url.scheme() == "http" && is_local) {
            return refused("must use https, or http on this machine");
        }
        let agent = ureq::Agent::config_builder()
            .http_status_as_error(false)
            // A redirect would hand the pairing code to another server.
            .max_redirects(0)
            // By default the environment names one, and requests to this machine would go there too.
            .proxy(None)
            .build()
            .new_agent();
        let origin = url.join("/").expect("an http URL has a root");
        Ok(Self { agent, origin })
    }

    pub fn send(&self, request: &Request<'_>) -> Result<Answer, HttpError> {
        let network = |error: ureq::Error| HttpError::Network(error.to_string());
        let mut head = ureq::http::Request::builder().uri(format!(
            "{}{}",
            self.origin,
            request.path.trim_start_matches('/')
        ));
        if let Some(token) = request.token {
            head = head.header("authorization", format!("Bearer {}", token.as_str()));
        }
        // The message of this error could quote the token.
        let malformed = |_| HttpError::Network("the request has no HTTP form".to_owned());
        let deadline = Some(request.deadline);
        let response = if let Some(body) = request.body {
            let head = head
                .method("POST")
                .header("content-type", "application/json");
            let request = head.body(body).map_err(malformed)?;
            let timed = self.agent.configure_request(request);
            self.agent.run(timed.timeout_global(deadline).build())
        } else {
            let request = head.body(()).map_err(malformed)?;
            let timed = self.agent.configure_request(request);
            self.agent.run(timed.timeout_global(deadline).build())
        };
        let mut response = response.map_err(network)?;
        let text = response
            .body_mut()
            .with_config()
            .limit(request.max_answer_bytes)
            .read_to_string()
            .map_err(network)?;
        Ok(Answer {
            status: response.status().as_u16(),
            text,
        })
    }
}
