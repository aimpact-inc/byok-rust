//! The three requests that work without an access token.

use super::entry::Seed;
use super::{IdentityError, Result};
use crate::http::{self, Ask, Client, Request};
use byok_wire::v10::Nullable;
use byok_wire::v10::http::{
    Body, ChallengeRequest, ChallengeResponse, DeviceDigest, DeviceId, DeviceNotRegisteredResponse,
    PairRequest, PairResponse, PairSupersededResponse, PairingCodeInvalidResponse, SecretText,
    TokenRequest, TokenResponse,
};
use std::time::Duration;

pub(super) const PAIR: &str = "/byok/pair";
const CHALLENGE: &str = "/byok/challenge";
pub(super) const TOKEN: &str = "/byok/token";

const DEADLINE: Duration = Duration::from_secs(15);
const MAX_ANSWER_BYTES: usize = 64 * 1024;

pub(super) struct Host(Client);

/// An answer that decides a pairing. After any other the Host may or may not have registered it.
pub(super) enum Paired {
    Registered(PairResponse),
    Superseded(Nullable<DeviceDigest>),
    CodeRejected,
}

pub(super) enum Renewed {
    Token(TokenResponse),
    /// The Host does not know the device, because it was revoked or replaced.
    NotRegistered,
    /// A 401 that does not say why. It may come from something between here and the Host.
    Refused,
}

struct Answer {
    path: &'static str,
    answer: http::Answer,
}

impl Answer {
    /// The body of a success. An error never quotes it.
    fn body<T: Body>(&self) -> Result<T> {
        let http::Answer {
            status,
            retry_after,
            body: ref text,
        } = self.answer;
        if !(200..300).contains(&status) {
            return Err(IdentityError::Status {
                path: self.path,
                status,
                retry_after,
            });
        }
        T::decode(text).map_err(|_| IdentityError::Answer(self.path))
    }

    fn refusal(&self) -> Option<Renewed> {
        if self.answer.status != 401 {
            return None;
        }
        let known = DeviceNotRegisteredResponse::decode(&self.answer.body).is_ok();
        Some(if known {
            Renewed::NotRegistered
        } else {
            Renewed::Refused
        })
    }
}

impl Host {
    pub fn new(client: Client) -> Self {
        Self(client)
    }

    pub fn client(&self) -> &Client {
        &self.0
    }

    pub fn origin(&self) -> String {
        self.0.origin()
    }

    pub async fn pair(&self, request: &PairRequest) -> Result<Paired> {
        let reply = self.post(PAIR, &request.encode()).await?;
        let answer = &reply.answer;
        // Any other 401 or 409 may come from something between here and the Host.
        if answer.status == 401 && PairingCodeInvalidResponse::decode(&answer.body).is_ok() {
            return Ok(Paired::CodeRejected);
        }
        if answer.status == 409
            && let Ok(superseded) = PairSupersededResponse::decode(&answer.body)
        {
            return Ok(Paired::Superseded(superseded.current_device_digest));
        }
        reply.body().map(Paired::Registered)
    }

    /// Proves the possession of the key, by a signature over the nonce of the Host.
    pub async fn renew(&self, device: &DeviceId, key: &Seed) -> Result<Renewed> {
        let device_id = device.as_str().to_owned();
        let challenge = ChallengeRequest {
            device_id: device_id.clone(),
        };
        let answer = self.post(CHALLENGE, &challenge.encode()).await?;
        if let Some(refusal) = answer.refusal() {
            return Ok(refusal);
        }
        let ChallengeResponse { nonce } = answer.body()?;
        let proof = TokenRequest {
            device_id,
            signature: SecretText::new(key.sign_nonce(&nonce)),
            nonce,
        };
        let answer = self.post(TOKEN, &proof.encode()).await?;
        if let Some(refusal) = answer.refusal() {
            return Ok(refusal);
        }
        answer.body().map(Renewed::Token)
    }

    async fn post(&self, path: &'static str, body: &str) -> Result<Answer> {
        let request = Request {
            path,
            token: None,
            ask: Ask::Post(body),
            deadline: DEADLINE,
            idempotency_key: None,
            max_answer_bytes: MAX_ANSWER_BYTES,
        };
        let answer = self.0.send(&request).await?;
        Ok(Answer { path, answer })
    }
}
