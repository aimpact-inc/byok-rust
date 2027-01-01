//! The key of one scope epoch, and the package that carries it to one member.

use p256::elliptic_curve::rand_core::CryptoRng;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use zeroize::Zeroizing;

use crate::base64url::{Base64, encode};
use crate::canonical::canonical_bytes;
use crate::crypto::{Cipher, Kdf, Secret, mac, sign, signature_matches};
use crate::hpke::{self, P256PublicKey};
use crate::member::{KemKey, MemberBundle, MemberId, MemberKeys};
use crate::object;
use crate::typed::{Version, positive, text};
use crate::v10::Positive;
use crate::v10::common::NonEmpty;
use crate::v10::sealed::SealedKeyId;

pub const SCOPE_KEY_BYTES: usize = 32;

const KEY_ID: &[u8] = b"byok-scope-key-id-v1";
const KEY_ID_BYTES: usize = 16;
const CONTENT_KEY_INFO: &[u8] = b"byok-sdk.sealed.v1.enc";
const MAC_KEY_INFO: &[u8] = b"byok-sdk.sealed.v1.mac";
const PACKAGE_INFO: &[u8] = b"byok-sdk.scope-key.v2";
const PACKAGE_DOMAIN: &[u8] = b"byok-scope-key-package-v2\n";

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum PackageError {
    /// Malformed, or not the package that the caller asked for.
    #[error("the key package is not the expected one")]
    Invalid,
    #[error("the signature is not the sender's")]
    Signature,
    #[error("the key package does not open")]
    Open,
}

/// The key of one scope epoch. It is wiped on drop and prints nothing.
#[derive(Clone, Debug)]
pub struct ScopeKey(Secret<SCOPE_KEY_BYTES>);

impl ScopeKey {
    pub fn generate(rng: &mut impl CryptoRng) -> Self {
        let mut bytes = Zeroizing::new([0; SCOPE_KEY_BYTES]);
        rng.fill_bytes(bytes.as_mut_slice());
        Self(Secret::from(bytes))
    }

    /// Names the key without telling anything about it.
    pub fn id(&self) -> SealedKeyId {
        let id = encode(&mac(&self.0, &[KEY_ID]).0[..KEY_ID_BYTES]);
        SealedKeyId::new(id).expect("16 bytes have 22 characters")
    }

    /// The cipher of one content. Each content has its own salt, so each key encrypts once.
    pub(super) fn cipher(&self, salt: &[u8; 32]) -> Cipher {
        Cipher::new(&Kdf::new(salt, self.0.as_bytes()).derive(CONTENT_KEY_INFO))
    }

    pub(super) fn mac_key(&self) -> Secret<32> {
        Kdf::new(&[0; 32], self.0.as_bytes()).derive(MAC_KEY_INFO)
    }

    /// Wraps the key for one member. `scope` says what it is the key of.
    pub fn wrap(
        &self,
        scope: &ScopeEpoch,
        recipient: KemRecipient<'_>,
        sender: &MemberKeys,
        rng: &mut impl CryptoRng,
    ) -> Result<ScopeKeyPackage, PackageError> {
        let mut package = Wire {
            v: Version,
            tenant_id: scope.tenant_id.clone(),
            scope_id: scope.scope_id.clone(),
            epoch: scope.epoch,
            key_id: self.id(),
            recipient: recipient.member.clone(),
            sender: sender.id().clone(),
            enc: Base64([0; hpke::PUBLIC_KEY_BYTES]),
            ciphertext: Base64([0; WRAPPED_BYTES]),
            sig: Base64([0; 64]),
            recipient_kem_epoch: recipient.epoch,
        };
        let sealed = hpke::seal(
            recipient.key,
            PACKAGE_INFO,
            &package.aad(),
            self.0.as_bytes(),
            rng,
        )
        .map_err(|_| PackageError::Invalid)?;
        package.enc = Base64(sealed.enc);
        package.ciphertext = Base64(
            <[u8; WRAPPED_BYTES]>::try_from(sealed.ciphertext)
                .map_err(|_| PackageError::Invalid)?,
        );
        package.sig = sign(
            sender.signing_key(),
            &[PACKAGE_DOMAIN, &package.signing_input()],
        );
        Ok(ScopeKeyPackage(package))
    }
}

/// What a scope key is the key of.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScopeEpoch {
    pub tenant_id: NonEmpty,
    pub scope_id: NonEmpty,
    pub epoch: Positive,
}

/// The KEM key to wrap to: of a member of the verified chain, or this member's own next key.
#[derive(Clone, Copy, Debug)]
pub struct KemRecipient<'a> {
    pub member: &'a MemberId,
    pub key: &'a P256PublicKey,
    pub epoch: Positive,
}

impl<'a> From<&'a MemberBundle> for KemRecipient<'a> {
    fn from(member: &'a MemberBundle) -> Self {
        Self {
            member: member.id(),
            key: member.kem_key(),
            epoch: member.kem_epoch(),
        }
    }
}

const WRAPPED_BYTES: usize = SCOPE_KEY_BYTES + 16;

/// A scope key for one member, version 2. HPKE base mode does not say who sealed it, so the
/// sender signs the package.
#[derive(Clone, Debug, PartialEq)]
pub struct ScopeKeyPackage(Wire);

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Wire {
    v: Version<2>,
    #[serde(with = "text")]
    tenant_id: NonEmpty,
    #[serde(with = "text")]
    scope_id: NonEmpty,
    #[serde(with = "positive")]
    epoch: Positive,
    #[serde(with = "text")]
    key_id: SealedKeyId,
    #[serde(with = "text")]
    recipient: MemberId,
    #[serde(with = "text")]
    sender: MemberId,
    enc: Base64<{ hpke::PUBLIC_KEY_BYTES }>,
    ciphertext: Base64<WRAPPED_BYTES>,
    sig: Base64<64>,
    /// The epoch of the recipient key, so a package for a retired key is refused by name.
    #[serde(with = "positive")]
    recipient_kem_epoch: Positive,
}

impl Wire {
    fn without(&self, fields: &[&str]) -> Vec<u8> {
        let mut value = serde_json::to_value(self).expect("every field has a JSON form");
        if let Value::Object(members) = &mut value {
            members.retain(|name, _| !fields.contains(&name.as_str()));
        }
        canonical_bytes(&value)
    }

    fn aad(&self) -> Vec<u8> {
        self.without(&["enc", "ciphertext", "sig"])
    }

    fn signing_input(&self) -> Vec<u8> {
        self.without(&["sig"])
    }
}

impl ScopeKeyPackage {
    pub fn from_json(text: &str) -> Result<Self, PackageError> {
        object::from_str(text)
            .map(Self)
            .map_err(|_| PackageError::Invalid)
    }

    pub fn to_json(&self) -> String {
        serde_json::to_string(&self.0).expect("every field has a JSON form")
    }

    /// What the package says it is the key of. [`Self::open`] compares it.
    pub fn scope(&self) -> ScopeEpoch {
        ScopeEpoch {
            tenant_id: self.0.tenant_id.clone(),
            scope_id: self.0.scope_id.clone(),
            epoch: self.0.epoch,
        }
    }

    pub fn key_id(&self) -> &SealedKeyId {
        &self.0.key_id
    }

    pub fn recipient(&self) -> &MemberId {
        &self.0.recipient
    }

    /// Unverified: use it to look the sender up on the verified chain.
    pub fn sender(&self) -> &MemberId {
        &self.0.sender
    }

    pub fn recipient_kem_epoch(&self) -> Positive {
        self.0.recipient_kem_epoch
    }

    /// `scope` is what the caller asked the Host for, `kem` a key of `recipient`, and
    /// `sender_key` the signing key that the verified chain holds for the sender.
    pub fn open(
        &self,
        scope: &ScopeEpoch,
        recipient: &MemberId,
        kem: &KemKey,
        sender_key: &P256PublicKey,
    ) -> Result<ScopeKey, PackageError> {
        let package = &self.0;
        let expected = package.recipient == *recipient
            && package.recipient_kem_epoch == kem.epoch()
            && package.tenant_id == scope.tenant_id
            && package.scope_id == scope.scope_id
            && package.epoch == scope.epoch
            && package.sender == MemberId::of(sender_key);
        if !expected {
            return Err(PackageError::Invalid);
        }
        let input = package.signing_input();
        if !signature_matches(sender_key, &[PACKAGE_DOMAIN, &input], &package.sig) {
            return Err(PackageError::Signature);
        }
        let opened = hpke::open(
            kem.key(),
            &package.enc.0,
            PACKAGE_INFO,
            &package.aad(),
            &package.ciphertext.0,
        )
        .map_err(|_| PackageError::Open)?;
        let mut bytes = Zeroizing::new([0; SCOPE_KEY_BYTES]);
        if opened.len() != bytes.len() {
            return Err(PackageError::Open);
        }
        bytes.copy_from_slice(&opened);
        let key = ScopeKey(Secret::from(bytes));
        // A signed package can still name another key: its sender is faulty or hostile.
        if key.id() != package.key_id {
            return Err(PackageError::Open);
        }
        Ok(key)
    }
}
