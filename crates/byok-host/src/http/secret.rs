//! Secrets that this side makes, and the digests of what it stores and signs for.

use super::Environment;
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD as BASE64URL;
use byok_store::devices::{Device, SecretHash};
use byok_wire::v9::json::Json;
use ed25519_dalek::{Signature, VerifyingKey};
use sha2::{Digest as _, Sha256};

/// Digits and letters without `0`, `1`, `I` and `O`. There are 32, so every one is as likely.
const CODE_ALPHABET: &[u8; 32] = b"23456789ABCDEFGHJKLMNPQRSTUVWXYZ";
const CODE_CHARS: usize = 12;
/// How much of a code finds its row. The rest has 40 bits, and a code allows few tries.
const CODE_ID_CHARS: usize = 4;

/// Separates a signature over a nonce from everything else that a device signs.
const NONCE_DOMAIN: &str = "byok-nonce-v1\n";

pub(super) fn random_text(environment: &dyn Environment) -> String {
    let mut bytes = [0; 32];
    environment.fill_random(&mut bytes);
    BASE64URL.encode(bytes)
}

pub(super) fn random_code(environment: &dyn Environment) -> String {
    let mut bytes = [0; CODE_CHARS];
    environment.fill_random(&mut bytes);
    let letters = bytes.map(|byte| char::from(CODE_ALPHABET[usize::from(byte % 32)]));
    letters.iter().collect()
}

/// `None` for a text that no code starts with.
pub(super) fn code_id(code: &str) -> Option<&str> {
    code.split_at_checked(CODE_ID_CHARS).map(|(id, _)| id)
}

pub(super) fn hash(secret: &str) -> SecretHash {
    SecretHash(Sha256::digest(secret).into())
}

/// The text of a content hash in wire v9.
pub(crate) fn content_hash(content: &str) -> String {
    let digest: [u8; 32] = Sha256::digest(content).into();
    digest.iter().fold("sha256:".to_owned(), |text, byte| {
        format!("{text}{byte:02x}")
    })
}

fn json_digest(fields: &[&str]) -> [u8; 32] {
    let fields = fields.iter().map(|field| Json::String((*field).to_owned()));
    Sha256::digest(Json::Array(fields.collect()).to_text()).into()
}

/// How a pairing names a device, `pairDeviceDigest` of the TypeScript SDK.
pub(super) fn device_digest(device: &Device) -> String {
    BASE64URL.encode(json_digest(&[
        "byok-pair-device-v1",
        device.tenant.as_str(),
        &device.product,
        device.installation.as_str(),
    ]))
}

/// A UUID that everybody who knows the fields computes again.
pub(super) fn uuid_of(fields: &[&str]) -> String {
    let digest = json_digest(fields);
    let mut bytes = [0; 16];
    bytes.copy_from_slice(&digest[..16]);
    uuid(bytes, 8)
}

pub(super) fn random_uuid(environment: &dyn Environment) -> String {
    let mut bytes = [0; 16];
    environment.fill_random(&mut bytes);
    uuid(bytes, 4)
}

fn uuid(bytes: [u8; 16], version: u128) -> String {
    let bits = u128::from_be_bytes(bytes) & !(0xf << 76) & !(0b11 << 62);
    let bits = bits | (version << 76) | (0b10 << 62);
    let hex = format!("{bits:032x}");
    let [a, b, c, d, e] = [0..8, 8..12, 12..16, 16..20, 20..32].map(|range| &hex[range]);
    format!("{a}-{b}-{c}-{d}-{e}")
}

/// An unpadded base64url Ed25519 key that a signature can be checked with.
pub(super) fn public_key(text: &str) -> Option<VerifyingKey> {
    let bytes: [u8; 32] = BASE64URL.decode(text).ok()?.try_into().ok()?;
    VerifyingKey::from_bytes(&bytes)
        .ok()
        .filter(|key| !key.is_weak())
}

pub(super) fn signed_nonce(public_key: &str, nonce: &str, signature: &str) -> bool {
    let signature = BASE64URL
        .decode(signature)
        .ok()
        .and_then(|bytes| Signature::from_slice(&bytes).ok());
    let input = [NONCE_DOMAIN, nonce].concat();
    match (self::public_key(public_key), signature) {
        (Some(key), Some(signature)) => key.verify_strict(input.as_bytes(), &signature).is_ok(),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use byok_kernel::{InstallationId, TenantId};

    /// Computed by `pairDeviceDigest` of `@byok-sdk/protocol` 0.57.0.
    #[test]
    fn the_digest_of_a_device_is_the_one_of_the_typescript_sdk() {
        let device = Device {
            tenant: TenantId::new("tenant \"a\"").unwrap(),
            product: "product/\u{2028}".into(),
            installation: InstallationId::new("dev_1").unwrap(),
            name: String::new(),
            public_key: String::new(),
            machine: None,
        };
        assert_eq!(
            device_digest(&device),
            "s2pgoYBNXX8hEZHSJQO9BxlgaD7xEozbv4aWLR2iVO4"
        );
    }
}
