use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use super::{MemberError, MemberId};
use crate::base64url::Base64;
use crate::canonical::canonical_bytes;
use crate::crypto::{sign, signature_matches};
use crate::hpke::{P256PrivateKey, P256PublicKey};
use crate::object;
use crate::typed::{Version, optional_text, positive, public_jwk, text};
use crate::v10::Positive;
use crate::v10::common::NonEmpty;

const KEM_DOMAIN: &[u8] = b"byok-member-kem-v1\n";

/// The public half of a member. A value of this type was verified: the id belongs to the signing
/// key, and the member itself signed its KEM key and epoch.
#[derive(Clone, Debug, PartialEq)]
pub struct MemberBundle(Wire);

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Wire {
    v: Version<1>,
    #[serde(with = "text")]
    member_id: MemberId,
    #[serde(with = "public_jwk")]
    signing_public_jwk: P256PublicKey,
    #[serde(with = "public_jwk")]
    kem_public_jwk: P256PublicKey,
    #[serde(with = "positive")]
    kem_epoch: Positive,
    kem_sig: Base64<64>,
    #[serde(
        default,
        with = "optional_text",
        skip_serializing_if = "Option::is_none"
    )]
    device_id: Option<NonEmpty>,
}

/// Whether `signature` is the member's own over its KEM key and epoch. The fingerprint covers the
/// signing key alone, so without this a Host could swap the KEM key.
pub(super) fn verify_kem(
    signing_key: &P256PublicKey,
    kem_key: &P256PublicKey,
    kem_epoch: Positive,
    signature: &Base64<64>,
) -> bool {
    let statement = kem_statement(signing_key, kem_key, kem_epoch);
    // One key for both uses would let a KEM operation speak about the identity key.
    kem_key != signing_key && signature_matches(signing_key, &[KEM_DOMAIN, &statement], signature)
}

pub(super) fn sign_kem(
    signing_key: &P256PrivateKey,
    kem_key: &P256PublicKey,
    kem_epoch: Positive,
) -> Base64<64> {
    let statement = kem_statement(&signing_key.public_key(), kem_key, kem_epoch);
    sign(signing_key, &[KEM_DOMAIN, &statement])
}

fn kem_statement(
    signing_key: &P256PublicKey,
    kem_key: &P256PublicKey,
    kem_epoch: Positive,
) -> Vec<u8> {
    let (x, y) = public_jwk::coordinates(kem_key);
    canonical_bytes(&json!({
        "memberId": MemberId::of(signing_key).as_str(),
        "kemPublicKey": { "x": x, "y": y },
        "kemEpoch": kem_epoch.get(),
    }))
}

impl MemberBundle {
    /// The caller keeps the two keys apart.
    pub(super) fn create(
        signing_key: &P256PrivateKey,
        kem_key: &P256PublicKey,
        kem_epoch: Positive,
        device_id: Option<NonEmpty>,
    ) -> Self {
        let signing_public_jwk = signing_key.public_key();
        Self(Wire {
            v: Version,
            member_id: MemberId::of(&signing_public_jwk),
            signing_public_jwk,
            kem_public_jwk: kem_key.clone(),
            kem_epoch,
            kem_sig: sign_kem(signing_key, kem_key, kem_epoch),
            device_id,
        })
    }

    pub fn from_json(text: &str) -> Result<Self, MemberError> {
        let value = serde_json::from_str(text).map_err(|_| MemberError::Bundle)?;
        Self::from_value(value)
    }

    pub(super) fn from_value(value: Value) -> Result<Self, MemberError> {
        let wire: Wire = object::object(value).map_err(|_| MemberError::Bundle)?;
        let valid = MemberId::of(&wire.signing_public_jwk) == wire.member_id
            && verify_kem(
                &wire.signing_public_jwk,
                &wire.kem_public_jwk,
                wire.kem_epoch,
                &wire.kem_sig,
            );
        valid.then_some(Self(wire)).ok_or(MemberError::Bundle)
    }

    pub fn to_json(&self) -> String {
        self.to_value().to_string()
    }

    pub(super) fn to_value(&self) -> Value {
        serde_json::to_value(&self.0).expect("every field has a JSON form")
    }

    pub fn id(&self) -> &MemberId {
        &self.0.member_id
    }

    pub fn signing_key(&self) -> &P256PublicKey {
        &self.0.signing_public_jwk
    }

    pub fn kem_key(&self) -> &P256PublicKey {
        &self.0.kem_public_jwk
    }

    pub fn kem_epoch(&self) -> Positive {
        self.0.kem_epoch
    }

    /// The device of a device member. A client member has none.
    pub fn device_id(&self) -> Option<&str> {
        self.0.device_id.as_ref().map(NonEmpty::as_str)
    }

    /// The caller verified the signature of the new key.
    pub(super) fn rotate(
        &mut self,
        kem_key: P256PublicKey,
        kem_epoch: Positive,
        signature: Base64<64>,
    ) {
        self.0.kem_public_jwk = kem_key;
        self.0.kem_epoch = kem_epoch;
        self.0.kem_sig = signature;
    }
}
