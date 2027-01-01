//! One category of a payload as a ciphertext with a header that the Host may read.

use std::borrow::Cow;
use std::fmt;

use p256::elliptic_curve::rand_core::CryptoRng;
use serde_json::{Map, Value, json};
use zeroize::Zeroizing;

use super::{Binding, ScopeKey};
use crate::base64url::{Base64, Bytes, encode};
use crate::canonical::{canonical_bytes, canonical_content};
use crate::crypto::{TAG_BYTES, mac, sha256, sign, signature_matches};
use crate::member::{MemberBundle, MemberId, MemberKeys};
use crate::padding::{frame_length, pad, unpad};
use crate::scalar::{content_hash, digest_text};
use crate::v10::common::{ContentHash, NonEmpty};
use crate::v10::json::{Json, Object};
use crate::v10::sealed::{
    Ciphertext, CiphertextRef, ContentMac, INLINE_MAX_PADDED_BYTES, PaddedLength, SealedCategory,
    SealedChainHead, SealedFields, SealedNonce, SealedSalt, SealedScope, SealedSender,
    SealedSignature, SealedSuite,
};
use crate::v10::{Count, Int, Positive};

const VERSION: i64 = 2;
const MAC_DOMAIN: &str = "byok-content-mac-v1\n";
const SIGNATURE_DOMAIN: &[u8] = b"byok-sealed-content-v2\n";

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum SealError {
    #[error("the binding is not valid")]
    Binding,
    #[error("the task does not seal this category")]
    Category,
    #[error("the content has no fields or no canonical form")]
    Content,
    #[error("the content is over its limit")]
    TooLarge,
    #[error("the field path is not a pointer of field names and indexes")]
    FieldPath,
}

/// The four codes that a receiver may answer with. None of them tells what the content holds.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum OpenError {
    #[error("sealing_policy_mismatch")]
    PolicyMismatch,
    #[error("sealed_key_unavailable")]
    KeyUnavailable,
    #[error("sealed_open_failed")]
    OpenFailed,
    #[error("sealed_content_mac_mismatch")]
    ContentMacMismatch,
}

/// What one member seals one category of one write with.
#[derive(Clone, Copy, Debug)]
pub struct Sealer<'a> {
    pub scope_key: &'a ScopeKey,
    pub scope_id: &'a NonEmpty,
    /// The epoch of `scope_key`.
    pub epoch: Positive,
    /// The head of the chain that the sender verified.
    pub chain_head: &'a SealedChainHead,
    /// Names itself as the sender and signs the content.
    pub sender: &'a MemberKeys,
    pub category: SealedCategory,
    pub binding: &'a Binding,
}

/// A content that is ready for its message.
#[derive(Clone, Debug, PartialEq)]
pub enum SealedContent {
    Inline(SealedFields),
    /// Too long for a message: the ciphertext is uploaded first.
    Blob(PendingUpload),
}

#[derive(Clone, Debug, PartialEq)]
pub struct PendingUpload {
    fields: SealedFields,
    reference: CiphertextRef,
    ciphertext: Vec<u8>,
}

impl PendingUpload {
    pub fn ciphertext(&self) -> &[u8] {
        &self.ciphertext
    }

    /// Names the blob that holds [`PendingUpload::ciphertext`].
    pub fn finish(self, blob_id: String, content_type: String) -> SealedFields {
        SealedFields {
            ciphertext: Ciphertext::Blob(CiphertextRef {
                blob_id,
                content_type,
                ..self.reference
            }),
            ..self.fields
        }
    }
}

/// The associated data that a content and its blobs share.
pub(super) fn shared_aad(
    category: SealedCategory,
    scope: &SealedScope,
    chain_head: &SealedChainHead,
    sender: &str,
    binding: &Binding,
) -> Map<String, Value> {
    let mut aad = Map::new();
    for (name, value) in [
        ("v", json!(VERSION)),
        ("suite", json!(SealedSuite::HkdfSha256Aes256Gcm.as_str())),
        ("category", json!(category.as_str())),
        ("scopeId", json!(scope.id.as_str())),
        ("epoch", json!(scope.epoch.get())),
        ("keyId", json!(scope.key_id.as_str())),
        (
            "chainHead",
            json!({ "seq": chain_head.seq.get(), "hash": chain_head.hash.as_str() }),
        ),
        ("sender", json!(sender)),
    ] {
        aad.insert(name.to_owned(), value);
    }
    binding.put(&mut aad);
    aad
}

fn content_aad(fields: &SealedFields, binding: &Binding) -> Vec<u8> {
    let mut aad = shared_aad(
        fields.category,
        &fields.scope,
        &fields.chain_head,
        fields.sender.as_str(),
        binding,
    );
    aad.insert("paddedLength".to_owned(), json!(fields.padded_length.get()));
    aad.insert("contentMac".to_owned(), json!(fields.content_mac.as_str()));
    canonical_bytes(&Value::Object(aad))
}

/// What the sender signs after the domain. Everything after the associated data has a fixed length, so
/// the input splits in one way.
fn signing_input(aad: &[u8], salt: &Base64<32>, nonce: &Base64<12>, ciphertext: &[u8]) -> Vec<u8> {
    [aad, &salt.0, &nonce.0, &sha256(&[ciphertext])].concat()
}

/// Lets a Host compare two submissions of one write without a key. No part before the content
/// holds a line feed, so the input splits in one way.
fn content_mac(
    scope_key: &ScopeKey,
    category: SealedCategory,
    binding: &Binding,
    content: &str,
) -> ContentMac {
    let head = format!(
        "{MAC_DOMAIN}{}\n{}\n{}\n",
        category.as_str(),
        binding.family,
        binding.identity_json()
    );
    let tag = mac(&scope_key.mac_key(), &[head.as_bytes(), content.as_bytes()]);
    ContentMac::new(digest_text("hmac-sha256:", &tag.0)).expect("the text of a digest")
}

impl Sealer<'_> {
    /// Seals the fields that the category moves out of a payload. `max_bytes` is the limit of the
    /// message type for their canonical JSON. A retry sends the same result again: a second seal
    /// of one write is a different content for the Host.
    pub fn seal(
        &self,
        content: &Object,
        max_bytes: usize,
        rng: &mut impl CryptoRng,
    ) -> Result<SealedContent, SealError> {
        self.check()?;
        // A receiver parses the content, so what it would refuse is not sealed.
        if content.iter().next().is_none() || content.nests_too_deep() {
            return Err(SealError::Content);
        }
        let content = canonical_content(content).map_err(|_| SealError::Content)?;
        let frame = pad(content.as_bytes(), max_bytes).map_err(|_| SealError::TooLarge)?;
        let padded_length = i64::try_from(frame.len())
            .ok()
            .and_then(|length| PaddedLength::new(length).ok())
            .ok_or(SealError::TooLarge)?;
        let (salt, nonce) = (random::<32>(rng), random::<12>(rng));
        let mut fields = SealedFields {
            version: Int::new(VERSION).expect("this is the version"),
            suite: SealedSuite::HkdfSha256Aes256Gcm,
            category: self.category,
            scope: self.scope(),
            chain_head: self.chain_head.clone(),
            sender: SealedSender::new(self.sender.id().as_str()).expect("the form of a member id"),
            salt: SealedSalt::new(salt.to_string()).expect("32 bytes"),
            nonce: SealedNonce::new(nonce.to_string()).expect("12 bytes"),
            padded_length,
            content_mac: content_mac(self.scope_key, self.category, self.binding, &content),
            signature: SealedSignature::new(Base64([0; 64]).to_string()).expect("64 bytes"),
            ciphertext: Ciphertext::Inline(String::new()),
        };
        let aad = content_aad(&fields, self.binding);
        let ciphertext = self
            .scope_key
            .cipher(&salt.0)
            .seal(&nonce.0, &aad, &frame)
            .ok_or(SealError::TooLarge)?;
        let input = signing_input(&aad, &salt, &nonce, &ciphertext);
        let signature = sign(self.sender.signing_key(), &[SIGNATURE_DOMAIN, &input]);
        fields.signature = SealedSignature::new(signature.to_string()).expect("64 bytes");
        if frame.len() <= INLINE_MAX_PADDED_BYTES {
            fields.ciphertext = Ciphertext::Inline(encode(&ciphertext));
            return Ok(SealedContent::Inline(fields));
        }
        let size = i64::try_from(ciphertext.len()).map_err(|_| SealError::TooLarge)?;
        Ok(SealedContent::Blob(PendingUpload {
            fields,
            reference: CiphertextRef {
                blob_id: String::new(),
                content_hash: ContentHash::new(content_hash(&ciphertext))
                    .expect("the text of a digest"),
                size: Count::new(size).map_err(|_| SealError::TooLarge)?,
                content_type: String::new(),
            },
            ciphertext,
        }))
    }

    pub(super) fn check(&self) -> Result<(), SealError> {
        if !self.binding.is_valid() {
            return Err(SealError::Binding);
        }
        if !self.binding.categories.contains(&self.category) {
            return Err(SealError::Category);
        }
        Ok(())
    }

    pub(super) fn scope(&self) -> SealedScope {
        SealedScope {
            id: self.scope_id.clone(),
            epoch: self.epoch,
            key_id: self.scope_key.id(),
        }
    }
}

pub(super) fn random<const N: usize>(rng: &mut impl CryptoRng) -> Base64<N> {
    let mut bytes = [0; N];
    rng.fill_bytes(&mut bytes);
    Base64(bytes)
}

/// What the receiver of a content knows: the frozen policy of the task and its own binding.
#[derive(Clone, Copy, Debug)]
pub struct Opener<'a> {
    pub scope_id: &'a NonEmpty,
    /// The lowest epoch that the task accepts.
    pub min_epoch: Positive,
    pub binding: &'a Binding,
}

/// A content whose sender is certain, and that is not open yet. It is the only way to an [`Opened`].
#[derive(Clone, Debug)]
pub struct Verified<'a> {
    opener: Opener<'a>,
    fields: &'a SealedFields,
    sender: MemberId,
    aad: Vec<u8>,
    salt: Base64<32>,
    nonce: Base64<12>,
    ciphertext: Cow<'a, [u8]>,
}

/// An opened content that its sender signed. Its text is wiped on drop and prints nothing.
pub struct Opened<'a> {
    pub(super) opener: Opener<'a>,
    pub(super) scope_key: &'a ScopeKey,
    pub(super) fields: &'a SealedFields,
    sender: MemberId,
    content: Zeroizing<String>,
}

impl fmt::Debug for Opened<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Opened(..)")
    }
}

impl Opened<'_> {
    /// The canonical JSON text of the object with the moved fields.
    pub fn as_json(&self) -> &str {
        &self.content
    }

    /// The member that signed the content.
    pub fn sender(&self) -> &MemberId {
        &self.sender
    }
}

impl<'a> Opener<'a> {
    /// Checks that `sender` wrote the content for this place. It is the member that the verified
    /// chain has for the id in the header. The scope key is needed only after that.
    ///
    /// `downloaded` holds the ciphertext when the fields name a blob, and nothing when they carry it.
    pub fn verify(
        &self,
        fields: &'a SealedFields,
        sender: &MemberBundle,
        downloaded: Option<&'a [u8]>,
    ) -> Result<Verified<'a>, OpenError> {
        let allowed = self.binding.is_valid()
            && self.binding.categories.contains(&fields.category)
            && fields.scope.id == *self.scope_id
            && fields.scope.epoch >= self.min_epoch;
        if !allowed {
            return Err(OpenError::PolicyMismatch);
        }
        let ciphertext = match (&fields.ciphertext, downloaded) {
            (Ciphertext::Inline(text), None) => {
                Cow::Owned(Bytes::decode(text).ok_or(OpenError::OpenFailed)?.0)
            }
            (Ciphertext::Blob(_), Some(bytes)) => Cow::Borrowed(bytes),
            (Ciphertext::Inline(_), Some(_)) | (Ciphertext::Blob(_), None) => {
                return Err(OpenError::OpenFailed);
            }
        };
        let salt = Base64::decode(fields.salt.as_str()).ok_or(OpenError::OpenFailed)?;
        let nonce = Base64::decode(fields.nonce.as_str()).ok_or(OpenError::OpenFailed)?;
        let signature = Base64::decode(fields.signature.as_str()).ok_or(OpenError::OpenFailed)?;
        let aad = content_aad(fields, self.binding);
        let input = signing_input(&aad, &salt, &nonce, &ciphertext);
        let is_theirs = sender.id().as_str() == fields.sender.as_str()
            && signature_matches(
                sender.signing_key(),
                &[SIGNATURE_DOMAIN, &input],
                &signature,
            );
        if !is_theirs {
            return Err(OpenError::OpenFailed);
        }
        Ok(Verified {
            opener: *self,
            fields,
            sender: sender.id().clone(),
            aad,
            salt,
            nonce,
            ciphertext,
        })
    }
}

impl<'a> Verified<'a> {
    /// Opens the content as a whole or not at all. `scope_key` is the key that the receiver holds for
    /// the scope and epoch in the header.
    pub fn open(self, scope_key: &'a ScopeKey, max_bytes: usize) -> Result<Opened<'a>, OpenError> {
        let fields = self.fields;
        if scope_key.id() != fields.scope.key_id {
            return Err(OpenError::KeyUnavailable);
        }
        let content = open_frame(
            scope_key,
            &self.salt,
            &self.nonce,
            &self.aad,
            u64::try_from(fields.padded_length.get()).map_err(|_| OpenError::OpenFailed)?,
            &self.ciphertext,
            max_bytes,
        )?;
        let content = std::str::from_utf8(&content).map_err(|_| OpenError::OpenFailed)?;
        let content = Zeroizing::new(content.to_owned());
        if !is_canonical(&content) {
            return Err(OpenError::OpenFailed);
        }
        // The signature covers the MAC as a text. This checks that it is the one of the content.
        let binding = self.opener.binding;
        if content_mac(scope_key, fields.category, binding, &content) != fields.content_mac {
            return Err(OpenError::ContentMacMismatch);
        }
        Ok(Opened {
            opener: self.opener,
            scope_key,
            fields,
            sender: self.sender,
            content,
        })
    }
}

pub(super) fn open_frame(
    scope_key: &ScopeKey,
    salt: &Base64<32>,
    nonce: &Base64<12>,
    aad: &[u8],
    padded_length: u64,
    ciphertext: &[u8],
    max_bytes: usize,
) -> Result<Zeroizing<Vec<u8>>, OpenError> {
    let length = ciphertext
        .len()
        .checked_sub(TAG_BYTES)
        .ok_or(OpenError::OpenFailed)?;
    // The second check spares the decryption of a content that is over its limit anyway.
    let over_limit = frame_length(max_bytes).is_some_and(|longest| length > longest);
    if u64::try_from(length) != Ok(padded_length) || over_limit {
        return Err(OpenError::OpenFailed);
    }
    let frame = scope_key
        .cipher(&salt.0)
        .open(&nonce.0, aad, ciphertext)
        .ok_or(OpenError::OpenFailed)?;
    unpad(&frame, max_bytes)
        .map(|content| Zeroizing::new(content.to_vec()))
        .map_err(|_| OpenError::OpenFailed)
}

/// One content has one text, or two submissions of it would have two MACs.
fn is_canonical(text: &str) -> bool {
    let Ok(Json::Object(content)) = Json::parse(text) else {
        return false;
    };
    let canonical = content.iter().next().is_some()
        && canonical_content(&content).is_ok_and(|canonical| *canonical == *text);
    content.wipe();
    canonical
}
