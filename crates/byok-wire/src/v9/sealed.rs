//! The sealed member of a payload: its outer fields, which a Host reads without a key.
//!
//! This module checks the container only. It does not decrypt, and it does not verify a MAC.
//! TypeScript `isSealedTaskPlainOutput` (`SEALED_TASK_PLAIN_CODES`) is left to the Host and device.

use super::common::{ContentHash, NonEmpty, UtcMilliseconds};
use super::format::{base64url_length, is_digest, matches};
use super::json::{Json, Object};
use super::schema::{
    Check, Count, Fields, Int, List, PayloadError, Positive, Result, Rule, Wire, closed, member,
    put_member, record, text,
};

/// A longer padded frame travels as a blob.
const INLINE_MAX_PADDED_LENGTH: i64 = 256 * 1024;
const MAX_CONTENT_LENGTH: i64 = 2 * 1024 * 1024;
const FRAME_HEADER: i64 = 4;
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
    SealedSuite { HkdfSha256Aes256Gcm = "byok-sealed-v1.hkdf-sha256.aes-256-gcm", }
}

fn base64url(text: &str, bytes: usize) -> Result<(), Rule> {
    matches(
        base64url_length(text) == Some(bytes),
        "canonical unpadded base64url of the fixed length",
    )
}

/// The key identities are names, so their unused tail bits are not checked.
fn key_name(text: &str, characters: usize) -> Result<(), Rule> {
    let valid = text.len() == characters
        && text
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'));
    matches(valid, "base64url characters of the fixed length")
}

text! {
    SealedKeyId = |text| key_name(text, 22);
    SealedSender = |text| key_name(text, 43);
    SealedSalt = |text| base64url(text, 32);
    SealedNonce = |text| base64url(text, 12);
    ContentMac = |text| matches(is_digest(text, "hmac-sha256:"), "a lowercase `hmac-sha256:` digest");
}

/// The length of a padded frame. Only some lengths are legal, so that a length tells little.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PaddedLength(Positive);

impl PaddedLength {
    pub fn new(value: i64) -> Result<Self, PayloadError> {
        let length = Positive::new(value)?;
        let legal = (256..=padded_length(FRAME_HEADER + MAX_CONTENT_LENGTH)).contains(&value)
            && padded_length(value) == value;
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

/// The next multiple of 256 up to 16 KiB, and Padmé above.
fn padded_length(frame: i64) -> i64 {
    let step = if frame <= 16 * 1024 {
        256
    } else {
        let exponent = frame.ilog2();
        1 << (exponent - (exponent.ilog2() + 1))
    };
    (frame + step - 1) / step * step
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
        version: Int<1, 1> = "v",
        suite: SealedSuite = "suite",
        category: SealedCategory = "category",
        scope: SealedScope = "scope",
        chain_head: SealedChainHead = "chainHead",
        sender: SealedSender = "sender",
        salt: SealedSalt = "salt",
        nonce: SealedNonce = "nonce",
        padded_length: PaddedLength = "paddedLength",
        content_mac: ContentMac = "contentMac",
        ciphertext: Ciphertext = ..,
    }
}

impl Check for SealedFields {
    fn check(&self) -> Result<(), PayloadError> {
        let padded = self.padded_length.get();
        let expected = padded + AEAD_TAG;
        let inline = padded <= INLINE_MAX_PADDED_LENGTH;
        match &self.ciphertext {
            Ciphertext::Inline(_) if !inline => Err(error(
                "ciphertextRef",
                "is required above 262144 padded bytes",
            )),
            Ciphertext::Blob(_) if inline => {
                Err(error("ciphertext", "is required up to 262144 padded bytes"))
            }
            Ciphertext::Inline(text)
                if base64url_length(text).and_then(|length| i64::try_from(length).ok())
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
        if !categories
            .windows(2)
            .all(|pair| (pair[0] as u8) < (pair[1] as u8))
        {
            return Err(Rule::Relation("must be unique and in canonical order").into());
        }
        if categories.contains(&SealedCategory::MemoryProjection)
            && !categories.contains(&SealedCategory::TaskOutput)
        {
            // A terminal carries the memory evidence inside its sealed output.
            return Err(Rule::Relation("needs `task-output` with `memory-projection`").into());
        }
        List::new(categories).map(Self)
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
