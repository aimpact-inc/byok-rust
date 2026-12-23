//! A blob field of a sealed payload. It is sealed before the content that names it, under the same
//! key rule and with its own place in the associated data.

use p256::elliptic_curve::rand_core::CryptoRng;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use zeroize::Zeroizing;

use super::content::{open_frame, random, shared_aad};
use super::{OpenError, Opened, SealError, Sealer};
use crate::base64url::Base64;
use crate::canonical::canonical_bytes;
use crate::object;
use crate::padding::{pad, padded_length};
use crate::scalar::unsigned;

/// What the content carries beside the reference to the blob.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BlobSeal(Wire);

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Wire {
    salt: Base64<32>,
    nonce: Base64<12>,
    #[serde(deserialize_with = "unsigned")]
    padded_length: u64,
}

impl BlobSeal {
    pub fn from_json(text: &str) -> Result<Self, OpenError> {
        let wire: Wire = object::from_str(text).map_err(|_| OpenError::OpenFailed)?;
        let length = wire.padded_length;
        let legal = length > 0 && padded_length(length) == Some(length);
        legal.then_some(Self(wire)).ok_or(OpenError::OpenFailed)
    }

    pub fn to_json(&self) -> String {
        serde_json::to_string(&self.0).expect("every field has a JSON form")
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SealedBlob {
    pub seal: BlobSeal,
    /// The bytes to upload.
    pub ciphertext: Vec<u8>,
}

/// The data of a content has `contentMac` and never `fieldPath`, so neither opens as the other.
fn blob_aad(mut aad: Map<String, Value>, padded_length: u64, field_path: &str) -> Vec<u8> {
    aad.insert("paddedLength".to_owned(), json!(padded_length));
    aad.insert("fieldPath".to_owned(), json!(field_path));
    canonical_bytes(&Value::Object(aad))
}

/// An RFC 6901 pointer of field names and indexes, which needs no escape and so has one spelling.
fn is_field_path(text: &str) -> bool {
    let is_segment = |segment: &str| {
        let bytes = segment.as_bytes();
        match bytes.first() {
            Some(b'0') => bytes.len() == 1,
            Some(b'1'..=b'9') => bytes.iter().all(u8::is_ascii_digit),
            Some(first) => {
                first.is_ascii_alphabetic() && bytes.iter().all(u8::is_ascii_alphanumeric)
            }
            None => false,
        }
    };
    text.strip_prefix('/')
        .is_some_and(|path| path.split('/').all(is_segment))
}

impl Sealer<'_> {
    /// Seals the bytes of one blob. `self` is the sealer of the content that will name it, and
    /// `field_path` points to the reference in that content. A retry uses the same blob again.
    pub fn seal_blob(
        &self,
        field_path: &str,
        bytes: &[u8],
        max_bytes: usize,
        rng: &mut impl CryptoRng,
    ) -> Result<SealedBlob, SealError> {
        self.check()?;
        if !is_field_path(field_path) {
            return Err(SealError::FieldPath);
        }
        let frame = pad(bytes, max_bytes).map_err(|_| SealError::TooLarge)?;
        let (salt, nonce) = (random::<32>(rng), random::<12>(rng));
        let padded_length = u64::try_from(frame.len()).map_err(|_| SealError::TooLarge)?;
        let aad = shared_aad(
            self.category,
            &self.scope(),
            self.chain_head,
            self.sender.as_str(),
            self.binding,
        );
        let ciphertext = self
            .scope_key
            .cipher(&salt.0)
            .seal(&nonce.0, &blob_aad(aad, padded_length, field_path), &frame)
            .ok_or(SealError::TooLarge)?;
        Ok(SealedBlob {
            seal: BlobSeal(Wire {
                salt,
                nonce,
                padded_length,
            }),
            ciphertext,
        })
    }
}

impl Opened<'_> {
    /// Opens a blob that this content names. `field_path` is where the receiver found the
    /// reference. The caller checked the hash in the reference against `ciphertext`.
    pub fn open_blob(
        &self,
        field_path: &str,
        seal: &BlobSeal,
        ciphertext: &[u8],
        max_bytes: usize,
    ) -> Result<Zeroizing<Vec<u8>>, OpenError> {
        if !is_field_path(field_path) {
            return Err(OpenError::OpenFailed);
        }
        let Wire {
            salt,
            nonce,
            padded_length,
        } = &seal.0;
        let aad = shared_aad(
            self.fields.category,
            &self.fields.scope,
            &self.fields.chain_head,
            self.fields.sender.as_str(),
            self.opener.binding,
        );
        open_frame(
            self.opener.scope_key,
            salt,
            nonce,
            &blob_aad(aad, *padded_length, field_path),
            *padded_length,
            ciphertext,
            max_bytes,
        )
    }
}
