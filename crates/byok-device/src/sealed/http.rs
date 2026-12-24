//! The member data of the Host over HTTP. Nothing that comes back is trusted here.

use super::keyring::{MemberHost, NoData};
use crate::connection::{Session, now};
use crate::http::{Answer, Ask, HttpError, Request};
use crate::identity::{IdentityError, StoredPairing, hex};
use crate::mailbox::Lost;
use async_trait::async_trait;
use byok_wire::member::http::{
    CHAIN_PATH, ClientRelay, KEY_PACKAGES_PATH, MAX_READ_ENTRIES, MEMBER_KEY_PATH,
    PAIRING_MAC_PATH, REGISTER_OPERATION, Registration, read_list,
};
use byok_wire::member::{MAX_CHAIN_ENTRIES, MAX_CHAIN_ENTRY_BYTES};
use byok_wire::proof::{DEVICE_PROOF_HEADER, DEVICE_PROOF_KEY, DeviceProofClaims, Valid};
use byok_wire::v9::Positive;
use byok_wire::v9::common::NonEmpty;
use serde_json::Value;
use sha2::{Digest as _, Sha256};
use std::time::Duration;
use url::form_urlencoded;
use uuid::Uuid;

const DEADLINE: Duration = Duration::from_secs(60);
/// A page of the longest entries, each with its comma.
const MOST_CHAIN_BYTES: usize = MAX_READ_ENTRIES * (MAX_CHAIN_ENTRY_BYTES + 1) + 1024;
/// One key package or one MAC. A scope id takes up to 3 KiB of it when it is escaped.
const MOST_OBJECT_BYTES: usize = 8 * 1024;

/// Asks in the name of one installation.
#[derive(Clone, Debug)]
pub(super) struct HttpMembers(pub Session);

/// The body of a success, or why there is none.
fn given(path: &str, answer: Answer) -> Result<String, NoData> {
    let Answer {
        status, body: text, ..
    } = answer;
    if (200..300).contains(&status) {
        return Ok(text);
    }
    let body: Option<Value> = serde_json::from_str(&text).ok();
    let code = body.as_ref().and_then(|body| body["error"].as_str());
    // Only a text that can be a code goes into a log.
    let is_code = |code: &&str| {
        let known = |byte: u8| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_';
        code.len() <= 64 && code.bytes().all(known)
    };
    let code = code.filter(is_code).unwrap_or_default();
    let why = format!("{path} has status {status} {code}");
    let why = why.trim_end().to_owned();
    Err(match status {
        408 | 425 | 429 => NoData::Unreachable(why),
        400..500 => NoData::Refused(why),
        _ => NoData::Unreachable(why),
    })
}

fn unfit(path: &str) -> NoData {
    NoData::Unreachable(format!("{path} has an answer that does not fit"))
}

impl HttpMembers {
    async fn get(&self, target: &str, max_answer_bytes: usize) -> Result<Answer, NoData> {
        let request = Request {
            path: target,
            token: None,
            ask: Ask::Get,
            deadline: DEADLINE,
            idempotency_key: None,
            max_answer_bytes,
        };
        let answer = self.0.ask(request).await;
        answer.map_err(|lost| match lost {
            Lost::Unavailable { reason, .. } => NoData::Unreachable(reason),
            Lost::Refused(why) => NoData::Refused(why),
            Lost::Halt(halt) => NoData::Refused(format!("{halt:?}")),
        })
    }

    /// Gives the Host the first bundle of this device. The same one again brings another MAC.
    pub async fn register(&self, registration: &Registration) -> Result<(), NoData> {
        let body = registration.to_json();
        let refused = |error: &dyn ToString| NoData::Refused(error.to_string());
        let identity = self.0.identity();
        let proof = identity.sign(|pairing| {
            let StoredPairing {
                origin: _,
                product_id,
                installation,
            } = pairing;
            // The secret of this pairing says nothing about a later one.
            if installation != self.0.installation() {
                return Err(IdentityError::Unpaired);
            }
            Ok(Valid::new(DeviceProofClaims {
                version: 1,
                tenant_id: installation.tenant_id.as_str().to_owned(),
                product_id: product_id.clone(),
                device_id: installation.device_id.as_str().to_owned(),
                key_id: DEVICE_PROOF_KEY.0.to_owned(),
                key_epoch: DEVICE_PROOF_KEY.1,
                request_id: Uuid::new_v4().to_string(),
                operation: REGISTER_OPERATION.to_owned(),
                resource: MEMBER_KEY_PATH.to_owned(),
                method: Some("POST".to_owned()),
                path: Some(MEMBER_KEY_PATH.to_owned()),
                operation_id: None,
                body_sha256: format!("sha256:{}", hex(&Sha256::digest(&body))),
                body_size: body.len() as u64,
                issued_at: now(),
                expires_at: None,
                nonce: None,
            })?)
        });
        let proof = proof.map_err(|error: IdentityError| refused(&error))?;
        let proof = proof.encode_header().map_err(|error| refused(&error))?;
        let request = Request {
            path: MEMBER_KEY_PATH,
            token: None,
            ask: Ask::Post(&body),
            deadline: DEADLINE,
            idempotency_key: None,
            max_answer_bytes: MOST_OBJECT_BYTES,
        };
        let client = identity.client();
        let answer = client.send_with(&request, (DEVICE_PROOF_HEADER, &proof));
        let answer = answer.await.map_err(|error| match error {
            HttpError::Answer(_) => refused(&error),
            HttpError::Network(_) | HttpError::ServerUrl(_) => {
                NoData::Unreachable(error.to_string())
            }
        })?;
        let answer: Option<Value> = serde_json::from_str(&given(MEMBER_KEY_PATH, answer)?).ok();
        let member = answer.as_ref().and_then(|body| body["memberId"].as_str());
        if member == Some(registration.member.id().as_str()) {
            Ok(())
        } else {
            Err(unfit(MEMBER_KEY_PATH))
        }
    }

    /// What the client sent for this device. `None` until it did.
    pub async fn relay(&self) -> Result<Option<ClientRelay>, NoData> {
        let answer = self.get(PAIRING_MAC_PATH, MOST_OBJECT_BYTES).await?;
        if answer.status == 404 {
            return Ok(None);
        }
        let text = given(PAIRING_MAC_PATH, answer)?;
        // The Host may replace a relay that is no good.
        Ok(ClientRelay::from_json(&text))
    }
}

#[async_trait]
impl MemberHost for HttpMembers {
    async fn chain(&self, seq: i64) -> Result<Vec<String>, NoData> {
        let mut entries = Vec::new();
        loop {
            let after = seq + entries.len() as i64;
            let target = format!("{CHAIN_PATH}?afterSeq={after}&limit={MAX_READ_ENTRIES}");
            let text = given(CHAIN_PATH, self.get(&target, MOST_CHAIN_BYTES).await?)?;
            let page = read_list(&text, "entries").ok_or_else(|| unfit(CHAIN_PATH))?;
            let is_last = page.len() < MAX_READ_ENTRIES;
            entries.extend(page);
            if entries.len() > MAX_CHAIN_ENTRIES {
                return Err(NoData::Refused("the member chain has no end".to_owned()));
            }
            if is_last {
                return Ok(entries);
            }
        }
    }

    async fn key_package(
        &self,
        scope_id: &NonEmpty,
        epoch: Positive,
    ) -> Result<Option<String>, NoData> {
        let query = form_urlencoded::Serializer::new(String::new())
            .append_pair("scopeId", scope_id.as_str())
            .append_pair("epoch", &epoch.get().to_string())
            .finish();
        let target = format!("{KEY_PACKAGES_PATH}?{query}");
        let text = given(
            KEY_PACKAGES_PATH,
            self.get(&target, MOST_OBJECT_BYTES).await?,
        )?;
        let packages = read_list(&text, "packages").ok_or_else(|| unfit(KEY_PACKAGES_PATH))?;
        let mut packages = packages.into_iter();
        match (packages.next(), packages.next()) {
            (package, None) => Ok(package),
            _ => Err(NoData::Refused("one epoch has two key packages".to_owned())),
        }
    }
}
