//! The sealed member of a payload: its outer fields, which a Host reads without a key.
//!
//! This module checks the container only. It does not decrypt, and it verifies no MAC and no
//! signature.
//! TypeScript `isSealedTaskPlainOutput` (`SEALED_TASK_PLAIN_CODES`) is left to the Host and device.

use super::common::{ContentHash, NonEmpty, UtcMilliseconds};
use super::format::matches;
use super::json::{Json, Object};
use super::schema::{
    Check, Count, Fields, Int, List, PayloadError, Positive, Result, Rule, Wire, closed, member,
    put_member, record, text,
};
use crate::base64url::decoded_length;
use crate::padding::{frame_length, padded_length};
use crate::scalar::{is_base64url, is_digest};
use crate::sealed::is_category_list;

/// A longer padded frame travels as a blob.
pub(crate) const INLINE_MAX_PADDED_BYTES: usize = 256 * 1024;
const MAX_CONTENT_LENGTH: usize = 2 * 1024 * 1024;
const AEAD_TAG: i64 = 16;

closed! {
    /// The kinds of content that a task can seal, in canonical order.
    SealedCategory {
        TaskInput = "task-input",
        AgentMessage = "agent-message",
        TaskOutput = "task-output",
        MemoryProjection = "memory-projection",
    }
}

closed! {
    /// The key derivation and the cipher. Version 2 of the member has those of version 1.
    SealedSuite { HkdfSha256Aes256Gcm = "byok-sealed-v1.hkdf-sha256.aes-256-gcm", }
}

fn base64url(text: &str, bytes: usize) -> Result<(), Rule> {
    matches(
        decoded_length(text) == Some(bytes),
        "canonical unpadded base64url of the fixed length",
    )
}

/// The key identities are names, so their unused tail bits are not checked.
fn key_name(text: &str, characters: usize) -> Result<(), Rule> {
    let valid = text.len() == characters && is_base64url(text);
    matches(valid, "base64url characters of the fixed length")
}

text! {
    SealedKeyId = |text| key_name(text, 22);
    SealedSender = |text| key_name(text, 43);
    SealedSalt = |text| base64url(text, 32);
    SealedNonce = |text| base64url(text, 12);
    SealedSignature = |text| base64url(text, 64);
    ContentMac = |text| matches(is_digest(text, "hmac-sha256:"), "a lowercase `hmac-sha256:` digest");
}

/// The length of a padded frame. Only some lengths are legal, so that a length tells little.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PaddedLength(Positive);

impl PaddedLength {
    pub fn new(value: i64) -> Result<Self, PayloadError> {
        let length = Positive::new(value)?;
        let frame = u64::try_from(value).ok();
        let longest =
            frame_length(MAX_CONTENT_LENGTH).and_then(|length| u64::try_from(length).ok());
        let legal =
            frame >= Some(256) && frame <= longest && frame.and_then(padded_length) == frame;
        matches(legal, "a legal padded frame length")?;
        Ok(Self(length))
    }

    pub fn get(self) -> i64 {
        self.0.get()
    }
}

impl Wire for PaddedLength {
    fn read(json: Json) -> Result<Self> {
        Self::new(Positive::read(json)?.get())
    }

    fn write(&self) -> Json {
        self.0.write()
    }
}

record! {
    strict SealedScope {
        id: NonEmpty = "id",
        epoch: Positive = "epoch",
        key_id: SealedKeyId = "keyId",
    }
}

record! {
    strict SealedChainHead {
        seq: Positive = "seq",
        hash: ContentHash = "hash",
    }
}

record! {
    /// A ciphertext blob. A presigned URL is refused, because it is not part of the content.
    strict CiphertextRef {
        blob_id: String = "blobId",
        content_hash: ContentHash = "contentHash",
        size: Count = "size",
        content_type: String = "contentType",
    }
}

/// Where the ciphertext is. The padded length decides which form is legal.
#[derive(Clone, Debug, PartialEq)]
pub enum Ciphertext {
    Inline(String),
    Blob(CiphertextRef),
}

impl Fields for Ciphertext {
    fn take(object: &mut Object) -> Result<Self> {
        let inline: Option<String> = member(object, "ciphertext")?;
        let blob: Option<CiphertextRef> = member(object, "ciphertextRef")?;
        match (inline, blob) {
            (Some(text), None) => Ok(Self::Inline(text)),
            (None, Some(blob)) => Ok(Self::Blob(blob)),
            _ => Err(
                Rule::Relation("must have exactly one of `ciphertext` and `ciphertextRef`").into(),
            ),
        }
    }

    fn put(&self, object: &mut Object) {
        match self {
            Self::Inline(text) => put_member(object, "ciphertext", text),
            Self::Blob(blob) => put_member(object, "ciphertextRef", blob),
        }
    }
}

record! {
    /// The fields of a sealed member before its category and lengths are checked.
    strict SealedFields {
        version: Int<2, 2> = "v",
        suite: SealedSuite = "suite",
        category: SealedCategory = "category",
        scope: SealedScope = "scope",
        chain_head: SealedChainHead = "chainHead",
        sender: SealedSender = "sender",
        salt: SealedSalt = "salt",
        nonce: SealedNonce = "nonce",
        padded_length: PaddedLength = "paddedLength",
        content_mac: ContentMac = "contentMac",
        /// Of the sender, over the place of the content and everything else here, except the id and
        /// the type of a blob: its hash says which bytes it has.
        signature: SealedSignature = "sig",
        ciphertext: Ciphertext = ..,
    }
}

impl Check for SealedFields {
    fn check(&self) -> Result<(), PayloadError> {
        let padded = self.padded_length.get();
        let expected = padded + AEAD_TAG;
        let inline = padded <= INLINE_MAX_PADDED_BYTES as i64;
        match &self.ciphertext {
            Ciphertext::Inline(_) if !inline => Err(error(
                "ciphertextRef",
                "is required above 262144 padded bytes",
            )),
            Ciphertext::Blob(_) if inline => {
                Err(error("ciphertext", "is required up to 262144 padded bytes"))
            }
            Ciphertext::Inline(text)
                if decoded_length(text).and_then(|length| i64::try_from(length).ok())
                    != Some(expected) =>
            {
                Err(error(
                    "ciphertext",
                    "must be canonical base64url of the padded length and 16 bytes",
                ))
            }
            Ciphertext::Blob(blob) if blob.size.get() != expected => {
                Err(error("size", "must equal the padded length and 16 bytes").at("ciphertextRef"))
            }
            Ciphertext::Inline(_) | Ciphertext::Blob(_) => Ok(()),
        }
    }
}

pub(super) fn error(field: &str, relation: &'static str) -> PayloadError {
    PayloadError::from(Rule::Relation(relation)).at(field)
}

/// A message type fixes the category of its sealed member, so each category has its own type.
macro_rules! sealed_member {
    ($($(#[$meta:meta])* $name:ident = $category:ident;)+) => {$(
        $(#[$meta])*
        #[derive(Clone, Debug, PartialEq)]
        pub struct $name(SealedFields);

        impl $name {
            pub fn new(fields: SealedFields) -> Result<Self, PayloadError> {
                if fields.category != SealedCategory::$category {
                    return Err(PayloadError::from(Rule::Vocabulary).at("category"));
                }
                fields.check()?;
                Ok(Self(fields))
            }
        }

        impl std::ops::Deref for $name {
            type Target = SealedFields;
            fn deref(&self) -> &SealedFields {
                &self.0
            }
        }

        impl Wire for $name {
            fn read(json: Json) -> Result<Self> {
                Self::new(SealedFields::read(json)?)
            }

            fn write(&self) -> Json {
                self.0.write()
            }
        }
    )+};
}

sealed_member! {
    /// The sealed member of an offer or a steer.
    SealedInput = TaskInput;
    /// The sealed member of a message from the installation about its task.
    SealedOutput = TaskOutput;
    /// The sealed member of a message that the Agent wrote.
    SealedAgentMessage = AgentMessage;
}

record! {
    /// The frozen sealing policy of a task.
    strict TaskSealing {
        scope_id: NonEmpty = "scopeId",
        /// The epoch of the sealed input, and the lowest epoch that the task accepts.
        epoch: Positive = "epoch",
        categories: SealedCategories = "categories",
    }
}

/// Categories in canonical order without repetition.
#[derive(Clone, Debug, PartialEq)]
pub struct SealedCategories(List<SealedCategory, 1, 4>);

impl SealedCategories {
    pub fn new(categories: Vec<SealedCategory>) -> Result<Self, PayloadError> {
        let categories = List::new(categories)?;
        if !is_category_list(&categories) {
            return Err(Rule::Relation("must be unique and in canonical order").into());
        }
        if categories.contains(&SealedCategory::MemoryProjection)
            && !categories.contains(&SealedCategory::TaskOutput)
        {
            // A terminal carries the memory evidence inside its sealed output.
            return Err(Rule::Relation("needs `task-output` with `memory-projection`").into());
        }
        Ok(Self(categories))
    }

    /// In canonical order.
    pub fn as_slice(&self) -> &[SealedCategory] {
        &self.0
    }

    pub fn contains(&self, category: SealedCategory) -> bool {
        self.0.contains(&category)
    }
}

impl Wire for SealedCategories {
    fn read(json: Json) -> Result<Self> {
        Self::new(Vec::read(json)?)
    }

    fn write(&self) -> Json {
        self.0.write()
    }
}

record! {
    /// Names the sealed routine template that an offer carries. The AAD binds these fields.
    strict RoutineRef {
        routine_id: NonEmpty = "routineId",
        definition_version: Count = "definitionVersion",
        not_after: UtcMilliseconds = "notAfter",
    }
}
