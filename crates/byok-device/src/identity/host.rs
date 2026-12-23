//! The three requests that work without an access token.

use super::entry::Seed;
use super::{IdentityError, Result};
use crate::http::{Client, Request};
use byok_wire::v9::Nullable;
use byok_wire::v9::http::{
    Body, ChallengeRequest, ChallengeResponse, DeviceDigest, DeviceId, PairRequest, PairResponse,
    PairSupersededResponse, PairingCodeInvalidResponse, TokenRequest, TokenResponse,
};
use serde::Deserialize;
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
    status: u16,
    text: String,
}

impl Answer {
    /// The body of a success. An error never quotes it.
    fn body<T: Body>(&self) -> Result<T> {
        if !(200..300).contains(&self.status) {
            return Err(IdentityError::Status {
                path: self.path,
                status: self.status,
            });
        }
        T::decode(&self.text).map_err(|_| IdentityError::Answer(self.path))
    }

    fn refusal(&self) -> Option<Renewed> {
        #[derive(Deserialize)]
        struct Refusal {
            #[serde(rename = "error")]
            _error: String,
            code: String,
        }
        if self.status != 401 {
            return None;
        }
        // Only this body means a revocation. Its text is for people.
        let known = serde_json::from_str(&self.text)
            .is_ok_and(|refusal: Refusal| refusal.code == "device_not_registered");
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

    pub fn origin(&self) -> String {
        self.0.origin()
    }

    pub async fn pair(&self, request: &PairRequest) -> Result<Paired> {
        let answer = self.post(PAIR, &request.encode()).await?;
        // Any other 401 or 409 may come from something between here and the Host.
        if answer.status == 401 && PairingCodeInvalidResponse::decode(&answer.text).is_ok() {
            return Ok(Paired::CodeRejected);
        }
        if answer.status == 409
            && let Ok(superseded) = PairSupersededResponse::decode(&answer.text)
        {
            return Ok(Paired::Superseded(superseded.current_device_digest));
        }
        answer.body().map(Paired::Registered)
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
            signature: key.sign_nonce(&nonce),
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
            body: Some(body),
            deadline: DEADLINE,
            max_answer_bytes: MAX_ANSWER_BYTES,
        };
        let answer = self.0.send(&request).await?;
        Ok(Answer {
            path,
            status: answer.status,
            text: answer.text,
        })
    }
}
