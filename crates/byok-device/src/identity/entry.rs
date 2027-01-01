//! What the key store holds of an installation, and the digests over its ids.

use super::{Installation, StoredPairing};
use crate::home::Tenant;
use base16ct::lower::encode_string as hex;
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD as BASE64URL;
use byok_wire::proof::DeviceSigningKey;
use byok_wire::v10::http::{Body, DeviceDigest, DeviceId, MachineId, PairRequest, TenantId};
use ed25519_dalek::{Signer as _, SigningKey};
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};
use zeroize::Zeroizing;

/// Separates a signature over a nonce from everything else that the key signs.
const NONCE_DOMAIN: &str = "byok-nonce-v1\n";

/// The secret of an Ed25519 key.
#[derive(Clone)]
pub(super) struct Seed(Zeroizing<[u8; 32]>);

impl Seed {
    /// `None` when the system gives no random numbers.
    pub fn generate() -> Option<Self> {
        let mut seed = Zeroizing::new([0; 32]);
        getrandom::fill(seed.as_mut_slice()).ok()?;
        Some(Self(seed))
    }

    pub fn signing_key(&self) -> DeviceSigningKey {
        DeviceSigningKey::from_seed(&self.0)
    }

    pub fn sign_nonce(&self, nonce: &str) -> String {
        let input = [NONCE_DOMAIN, nonce].concat();
        let signature = SigningKey::from_bytes(&self.0).sign(input.as_bytes());
        BASE64URL.encode(signature.to_bytes())
    }

    fn encode(&self) -> Zeroizing<String> {
        Zeroizing::new(BASE64URL.encode(self.0.as_slice()))
    }

    fn decode(text: &str) -> Option<Self> {
        let bytes = Zeroizing::new(BASE64URL.decode(text).ok()?);
        Some(Self(Zeroizing::new(bytes.as_slice().try_into().ok()?)))
    }
}

/// A pairing that the Host confirmed.
#[derive(Clone)]
pub(super) struct Enrollment {
    /// Where the Host last answered for it.
    pub origin: String,
    pub product_id: String,
    pub installation: Installation,
    pub key: Seed,
}

impl Enrollment {
    pub fn pairing(&self) -> StoredPairing {
        StoredPairing {
            origin: self.origin.clone(),
            product_id: self.product_id.clone(),
            installation: self.installation.clone(),
        }
    }
}

/// A pairing that the Host may or may not have seen. A retry sends exactly this request: the Host
/// knows it again by its code, its key, its name and its machine.
#[derive(Clone)]
pub(super) struct Attempt {
    /// The only place where the request may go.
    pub origin: String,
    /// The request holds only digests of it.
    pub product_id: String,
    pub key: Seed,
    pub request: PairRequest,
}

#[derive(Clone, Default)]
pub(super) struct Entry {
    pub enrollment: Option<Enrollment>,
    pub attempt: Option<Attempt>,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct StoredEntry {
    enrollment: Option<StoredEnrollment>,
    attempt: Option<StoredAttempt>,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct StoredEnrollment {
    origin: String,
    product_id: String,
    tenant_id: String,
    device_id: String,
    key: Zeroizing<String>,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct StoredAttempt {
    origin: String,
    product_id: String,
    key: Zeroizing<String>,
    /// The JSON text of the request. It holds the pairing code.
    request: Zeroizing<String>,
}

impl Entry {
    /// Of the pairing that is finished.
    pub fn tenant(&self) -> Option<Tenant> {
        let enrollment = self.enrollment.as_ref()?;
        Some(Tenant::of(&enrollment.pairing()))
    }

    pub fn encode(&self) -> Zeroizing<Vec<u8>> {
        let stored = StoredEntry {
            enrollment: self.enrollment.as_ref().map(|enrollment| StoredEnrollment {
                origin: enrollment.origin.clone(),
                product_id: enrollment.product_id.clone(),
                tenant_id: enrollment.installation.tenant_id.as_str().to_owned(),
                device_id: enrollment.installation.device_id.as_str().to_owned(),
                key: enrollment.key.encode(),
            }),
            attempt: self.attempt.as_ref().map(|attempt| StoredAttempt {
                origin: attempt.origin.clone(),
                product_id: attempt.product_id.clone(),
                key: attempt.key.encode(),
                request: Zeroizing::new(attempt.request.encode()),
            }),
        };
        Zeroizing::new(serde_json::to_vec(&stored).expect("strings always have a JSON form"))
    }

    /// `None` for anything that [`Self::encode`] does not write.
    pub fn decode(bytes: &[u8]) -> Option<Self> {
        let stored: StoredEntry = serde_json::from_slice(bytes).ok()?;
        let enrollment = |stored: StoredEnrollment| {
            Some(Enrollment {
                origin: stored.origin,
                product_id: stored.product_id,
                installation: Installation {
                    tenant_id: TenantId::new(stored.tenant_id).ok()?,
                    device_id: DeviceId::new(stored.device_id).ok()?,
                },
                key: Seed::decode(&stored.key)?,
            })
        };
        let attempt = |stored: StoredAttempt| {
            Some(Attempt {
                origin: stored.origin,
                product_id: stored.product_id,
                key: Seed::decode(&stored.key)?,
                request: PairRequest::decode(&stored.request).ok()?,
            })
        };
        Some(Self {
            enrollment: match stored.enrollment {
                Some(stored) => Some(enrollment(stored)?),
                None => None,
            },
            attempt: match stored.attempt {
                Some(stored) => Some(attempt(stored)?),
                None => None,
            },
        })
    }
}

/// How a pairing names the current device of a machine, `pairDeviceDigest` of the TypeScript SDK.
pub(super) fn device_digest(product_id: &str, device: &Installation) -> DeviceDigest {
    let fields = [
        "byok-pair-device-v1",
        device.tenant_id.as_str(),
        product_id,
        device.device_id.as_str(),
    ];
    let text = serde_json::to_vec(&fields).expect("strings always have a JSON form");
    DeviceDigest::new(BASE64URL.encode(Sha256::digest(text)))
        .expect("the text of 32 bytes is a digest")
}

/// The id of the machine as one product sees it. The id itself is sent to nobody.
pub(super) fn machine_digest(product_id: &str, machine_id: &str) -> MachineId {
    let digest = Sha256::digest(format!("{product_id}\n{machine_id}"));
    MachineId::new(hex(&digest)).expect("the text of 32 bytes is a digest")
}

/// Computed by `pairDeviceDigest` of `@byok-sdk/protocol` 0.57.0.
#[test]
fn the_digest_of_a_device_is_the_one_of_the_typescript_sdk() {
    let device = Installation {
        tenant_id: TenantId::new("tenant \"é\" \u{1F600}").unwrap(),
        device_id: DeviceId::new("dev_1").unwrap(),
    };
    assert_eq!(
        device_digest("product/\u{2028}", &device).as_str(),
        "XgHEYnrZkl4ZfH1KGd8ZCY0eNwbX1_QvzGUI4h3z9lM"
    );
}
