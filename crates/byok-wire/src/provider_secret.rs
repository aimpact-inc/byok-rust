//! A provider API key, sealed to the long-lived key of one device. The coordinator relays the
//! request and cannot read the key in it.
//!
//! The authority is `packages/core/src/sealed-provider-secret.ts` of the TypeScript SDK, request
//! version 1. The crate reads no clock and no store. The device checks the time window, a repeated
//! request, the generation, the enrollment and the placement before it uses the secret.

use std::fmt;

use p256::elliptic_curve::rand_core::CryptoRng;
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{Map, Value, json};
use zeroize::Zeroizing;

use crate::base64url::{Base64, Bytes, encode};
use crate::canonical::{canonical_bytes, canonical_json};
use crate::crypto::{TAG_BYTES, sha256};
use crate::hpke::{self, P256PrivateKey, P256PublicKey};
use crate::object;
use crate::scalar::{content_hash, is_base64url, is_trimmed};
use crate::typed::{Version, positive, public_jwk, text};
use crate::v9::Positive;
use crate::v9::common::{ContentHash, UtcMilliseconds};

/// The longest secret, in UTF-8 bytes.
pub const MAX_SECRET_BYTES: usize = MAX_PADDED_BYTES - LENGTH_BYTES;

const SUITE: &str = "hpke-base.dhkem-p256-hkdf-sha256.hkdf-sha256.aes-128-gcm";
const INFO: &[u8] = b"byok-sdk.provider-secret.v1";
const KEY_ID_CHARS: usize = 22;
const LENGTH_BYTES: usize = 2;
const BLOCK_BYTES: usize = 256;
const MAX_PADDED_BYTES: usize = 4096;

/// No variant tells a value from the request.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum ProvisioningError {
    #[error("the provisioning request is not valid")]
    Request,
    #[error("the operation carries no secret")]
    NoSecret,
    #[error("a secret has 1 to {MAX_SECRET_BYTES} UTF-8 bytes")]
    SecretLength,
    #[error("the secret is sealed to another key")]
    NotAddressed,
    #[error("the sealed secret does not open")]
    Open,
    #[error("the claim of the sealing key is not valid")]
    Claim,
}

/// The first 22 characters of the hash of the key.
fn key_id(key: &P256PublicKey) -> String {
    let mut id = encode(&sha256(&[&key.to_bytes()]));
    id.truncate(KEY_ID_CHARS);
    id
}

/// What a device signs to register its sealing key.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SealingKeyClaim {
    pub epoch: Positive,
    pub key: P256PublicKey,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ClaimWire {
    version: Version<1>,
    key_id: String,
    #[serde(with = "positive")]
    epoch: Positive,
    #[serde(with = "public_jwk")]
    public_jwk: P256PublicKey,
}

impl SealingKeyClaim {
    /// Refuses a claim whose id is not the one of its key, before anyone seals to it.
    pub fn from_json(text: &str) -> Result<Self, ProvisioningError> {
        let claim: ClaimWire = object::from_str(text).map_err(|_| ProvisioningError::Claim)?;
        (claim.key_id == key_id(&claim.public_jwk))
            .then_some(Self {
                epoch: claim.epoch,
                key: claim.public_jwk,
            })
            .ok_or(ProvisioningError::Claim)
    }

    pub fn key_id(&self) -> String {
        key_id(&self.key)
    }

    /// The exact bytes of the proof body.
    pub fn canonical_json(&self) -> String {
        let claim = ClaimWire {
            version: Version,
            key_id: self.key_id(),
            epoch: self.epoch,
            public_jwk: self.key.clone(),
        };
        canonical_json(&to_value(&claim)).expect("text and safe integers")
    }
}

/// Whom the request is for and when. The sealed secret opens under these fields only.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ProvisioningHeader {
    pub tenant_id: String,
    pub device_id: String,
    pub agent_id: String,
    pub request_id: String,
    /// Rises with every request for one agent.
    #[serde(with = "positive")]
    pub operation_generation: Positive,
    /// The profile that the coordinator believes is current.
    #[serde(deserialize_with = "nullable_profile")]
    pub expected_profile: Option<ExpectedProfile>,
    pub expected_enrollment_revision: String,
    pub expected_placement_revision: String,
    #[serde(with = "text")]
    pub issued_at: UtcMilliseconds,
    #[serde(with = "text")]
    pub expires_at: UtcMilliseconds,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ExpectedProfile {
    pub profile_ref: String,
    pub profile_revision: String,
    #[serde(with = "text")]
    pub profile_hash: ContentHash,
}

/// The member must be there: only `null` says that no profile is expected.
fn nullable_profile<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<ExpectedProfile>, D::Error> {
    #[derive(Deserialize)]
    struct Profile(#[serde(deserialize_with = "object::object")] ExpectedProfile);

    Ok(Option::<Profile>::deserialize(deserializer)?.map(|Profile(profile)| profile))
}

/// The part that is not secret. Each operation has the fields that it acts on and no others.
#[derive(Clone, Debug, PartialEq)]
pub enum ProvisioningConfig {
    Configure(ModelConfig),
    UpdateModel(ModelConfig),
    ReplaceSecret(ProviderScope),
    Delete,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ModelConfig {
    pub provider_kind: String,
    pub model_id: String,
    /// Read by the device. Here it only needs one canonical form.
    pub pi_model: Map<String, Value>,
    pub capabilities: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ProviderScope {
    pub provider_kind: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Nothing {}

impl ProvisioningConfig {
    fn operation(&self) -> &'static str {
        match self {
            Self::Configure(_) => "configure",
            Self::UpdateModel(_) => "update_model",
            Self::ReplaceSecret(_) => "replace_secret",
            Self::Delete => "delete",
        }
    }

    fn has_secret(&self) -> bool {
        match self {
            Self::Configure(_) | Self::ReplaceSecret(_) => true,
            Self::UpdateModel(_) | Self::Delete => false,
        }
    }

    fn read(operation: &str, fields: Map<String, Value>) -> Option<Self> {
        let fields = Value::Object(fields);
        match operation {
            "configure" => object::object(fields).ok().map(Self::Configure),
            "update_model" => object::object(fields).ok().map(Self::UpdateModel),
            "replace_secret" => object::object(fields).ok().map(Self::ReplaceSecret),
            "delete" => object::object(fields).ok().map(|Nothing {}| Self::Delete),
            _ => None,
        }
    }

    fn is_valid(&self) -> bool {
        match self {
            Self::Configure(model) | Self::UpdateModel(model) => {
                let unique =
                    |(index, capability)| !model.capabilities[..index].contains(capability);
                is_slug(&model.provider_kind, &['-', '_'])
                    && is_name(&model.model_id, 160)
                    && model.capabilities.len() <= 8
                    && model.capabilities.iter().all(|item| is_slug(item, &['-']))
                    && model.capabilities.iter().enumerate().all(unique)
            }
            Self::ReplaceSecret(provider) => is_slug(&provider.provider_kind, &['-', '_']),
            Self::Delete => true,
        }
    }

    fn to_value(&self, agent_id: &str) -> Value {
        let mut value = match self {
            Self::Configure(model) | Self::UpdateModel(model) => to_value(model),
            Self::ReplaceSecret(provider) => to_value(provider),
            Self::Delete => json!({}),
        };
        value["operation"] = json!(self.operation());
        value["agentId"] = json!(agent_id);
        value
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct SealedSecret {
    suite: String,
    key_id: String,
    enc: Base64<{ hpke::PUBLIC_KEY_BYTES }>,
    ciphertext: Bytes,
}

/// A request that passed every rule: the header, the configuration and its digest fit together,
/// and a sealed secret is there exactly when the operation needs one.
#[derive(Clone, Debug, PartialEq)]
pub struct ProvisioningRequest {
    header: ProvisioningHeader,
    config: ProvisioningConfig,
    sealed: Option<SealedSecret>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RequestWire {
    #[serde(rename = "version")]
    _version: Version<1>,
    header: Map<String, Value>,
    config: Map<String, Value>,
    #[serde(default, deserialize_with = "sealed_secret")]
    sealed: Option<SealedSecret>,
}

fn sealed_secret<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<SealedSecret>, D::Error> {
    object::object(deserializer).map(Some)
}

impl ProvisioningRequest {
    /// `secret` is the key of the device and the API key for it. `configure` and `replace_secret`
    /// need it, and the others must have none.
    pub fn seal(
        header: ProvisioningHeader,
        config: ProvisioningConfig,
        secret: Option<(&P256PublicKey, &str)>,
        rng: &mut impl CryptoRng,
    ) -> Result<Self, ProvisioningError> {
        let mut request = Self {
            header,
            config,
            sealed: None,
        };
        if !request.is_valid() || secret.is_some() != request.config.has_secret() {
            return Err(ProvisioningError::Request);
        }
        if let Some((recipient, secret)) = secret {
            let key_id = key_id(recipient);
            let aad = request.aad(&key_id);
            let sealed = hpke::seal(recipient, INFO, &aad, &pad(secret)?, rng)
                .map_err(|_| ProvisioningError::Request)?;
            request.sealed = Some(SealedSecret {
                suite: SUITE.to_owned(),
                key_id,
                enc: Base64(sealed.enc),
                ciphertext: Bytes(sealed.ciphertext),
            });
        }
        Ok(request)
    }

    pub fn from_json(text: &str) -> Result<Self, ProvisioningError> {
        Self::read(text).ok_or(ProvisioningError::Request)
    }

    fn read(text: &str) -> Option<Self> {
        let mut wire: RequestWire = object::from_str(text).ok()?;
        let mut take = |from: Part, name: &str| {
            let members = match from {
                Part::Header => &mut wire.header,
                Part::Config => &mut wire.config,
            };
            match members.remove(name) {
                Some(Value::String(text)) => Some(text),
                _ => None,
            }
        };
        let digest = take(Part::Header, "configDigest")?;
        let operation = take(Part::Header, "operation")?;
        let same_operation = take(Part::Config, "operation")? == operation;
        let agent_id = take(Part::Config, "agentId")?;
        let request = Self {
            header: object::object(Value::Object(wire.header)).ok()?,
            config: ProvisioningConfig::read(&operation, wire.config)?,
            sealed: wire.sealed,
        };
        let sealed_fits = match &request.sealed {
            Some(sealed) => {
                request.config.has_secret()
                    && sealed.suite == SUITE
                    && sealed.key_id.len() == KEY_ID_CHARS
                    && is_base64url(&sealed.key_id)
                    && sealed.ciphertext.0.len() <= MAX_PADDED_BYTES + TAG_BYTES
            }
            None => !request.config.has_secret(),
        };
        let valid = same_operation
            && request.header.agent_id == agent_id
            && sealed_fits
            && request.is_valid()
            && request.config_digest() == digest;
        valid.then_some(request)
    }

    fn is_valid(&self) -> bool {
        let header = &self.header;
        let ids = [
            &header.tenant_id,
            &header.device_id,
            &header.agent_id,
            &header.request_id,
        ];
        let revisions = [
            &header.expected_enrollment_revision,
            &header.expected_placement_revision,
        ];
        ids.into_iter().all(|id| is_name(id, 200))
            && revisions.into_iter().all(|text| is_revision(text))
            && header.expected_profile.as_ref().is_none_or(|profile| {
                is_slug(&profile.profile_ref, &['-', '_'])
                    && is_profile_revision(&profile.profile_revision)
            })
            && self.config.is_valid()
            && canonical_json(&self.config.to_value("")).is_ok()
    }

    pub fn header(&self) -> &ProvisioningHeader {
        &self.header
    }

    pub fn config(&self) -> &ProvisioningConfig {
        &self.config
    }

    /// Names the whole request. A device compares it when it sees a `requestId` again.
    pub fn digest(&self) -> String {
        content_hash(&canonical_bytes(&self.to_value()))
    }

    pub fn to_json(&self) -> String {
        self.to_value().to_string()
    }

    fn to_value(&self) -> Value {
        let mut value = json!({
            "version": 1,
            "header": self.header_value(),
            "config": self.config.to_value(&self.header.agent_id),
        });
        if let Some(sealed) = &self.sealed {
            value["sealed"] = to_value(sealed);
        }
        value
    }

    fn config_digest(&self) -> String {
        content_hash(&canonical_bytes(
            &self.config.to_value(&self.header.agent_id),
        ))
    }

    fn header_value(&self) -> Value {
        let mut value = to_value(&self.header);
        value["operation"] = json!(self.config.operation());
        value["configDigest"] = json!(self.config_digest());
        value
    }

    fn aad(&self, key_id: &str) -> Vec<u8> {
        let mut value = self.header_value();
        value["v"] = json!(1);
        value["keyId"] = json!(key_id);
        canonical_bytes(&value)
    }

    /// Opens the API key with the sealing key of this device.
    pub fn open_secret(&self, key: &P256PrivateKey) -> Result<ProviderSecret, ProvisioningError> {
        let sealed = self.sealed.as_ref().ok_or(ProvisioningError::NoSecret)?;
        if sealed.key_id != key_id(&key.public_key()) {
            return Err(ProvisioningError::NotAddressed);
        }
        let padded = hpke::open(
            key,
            &sealed.enc.0,
            INFO,
            &self.aad(&sealed.key_id),
            &sealed.ciphertext.0,
        )
        .map_err(|_| ProvisioningError::Open)?;
        unpad(&padded)
            .map(|secret| ProviderSecret(Zeroizing::new(secret.to_owned())))
            .ok_or(ProvisioningError::Open)
    }
}

#[derive(Clone, Copy)]
enum Part {
    Header,
    Config,
}

/// An opened API key. It is wiped on drop, prints nothing and has no `Serialize`.
pub struct ProviderSecret(Zeroizing<String>);

impl ProviderSecret {
    /// For the credential store and the provider call of this device.
    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for ProviderSecret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ProviderSecret(..)")
    }
}

fn to_value(value: &impl Serialize) -> Value {
    serde_json::to_value(value).expect("every field has a JSON form")
}

/// `u16be(length) || secret || zeros` in blocks of 256 bytes, so a ciphertext does not tell the
/// length of the key.
fn pad(secret: &str) -> Result<Zeroizing<Vec<u8>>, ProvisioningError> {
    let length = u16::try_from(secret.len())
        .ok()
        .filter(|length| (1..=MAX_SECRET_BYTES).contains(&usize::from(*length)))
        .ok_or(ProvisioningError::SecretLength)?;
    let total = (LENGTH_BYTES + secret.len()).next_multiple_of(BLOCK_BYTES);
    let mut out = Zeroizing::new(Vec::with_capacity(total));
    out.extend_from_slice(&length.to_be_bytes());
    out.extend_from_slice(secret.as_bytes());
    out.resize(total, 0);
    Ok(out)
}

/// Takes the one padded form of a secret and nothing else.
fn unpad(padded: &[u8]) -> Option<&str> {
    let (length, rest) = padded.split_first_chunk::<LENGTH_BYTES>()?;
    let length = usize::from(u16::from_be_bytes(*length));
    let one_form = (1..=MAX_SECRET_BYTES).contains(&length)
        && (LENGTH_BYTES + length).next_multiple_of(BLOCK_BYTES) == padded.len();
    if !one_form {
        return None;
    }
    let (secret, padding) = rest.split_at(length);
    if padding.iter().any(|byte| *byte != 0) {
        return None;
    }
    std::str::from_utf8(secret).ok()
}

/// Text without control characters and outer spaces, at most `max` code points.
fn is_name(text: &str, max: usize) -> bool {
    (1..=max).contains(&text.chars().count())
        && is_trimmed(text)
        && !text.bytes().any(|byte| byte.is_ascii_control())
}

/// Up to 64 lowercase letters and digits in runs joined by single separators.
fn is_slug(text: &str, separators: &[char]) -> bool {
    text.len() <= 64
        && text.split(separators).all(|run| {
            !run.is_empty()
                && run
                    .bytes()
                    .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit())
        })
}

fn is_revision(text: &str) -> bool {
    (1..=128).contains(&text.len())
        && text
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b':' | b'-'))
}

/// A decimal number without leading zeros.
fn is_profile_revision(text: &str) -> bool {
    (1..=20).contains(&text.len())
        && text.bytes().all(|byte| byte.is_ascii_digit())
        && (text == "0" || !text.starts_with('0'))
}
