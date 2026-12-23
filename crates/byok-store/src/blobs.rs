//! Contents under their digest, apart from the rows that name them.
//!
//! The id of a blob is the SHA-256 of its bytes, and whoever reads a blob gets these bytes or an
//! error. The types hold that for every backend: it returns [`Unchecked`] bytes, which only
//! [`read`] and [`Reader`] open, and it keeps an upload only against a [`Checked`], which only
//! [`Upload`] has.
//!
//! A blob belongs to a tenant. The same bytes in two tenants are two blobs, so that no tenant can
//! find out what another one has.
//!
//! Nothing here knows what names a blob. [`crate::blob_rows`] does, and removes what nothing names.

use async_trait::async_trait;
use byok_kernel::TenantId;
use sha2::{Digest as _, Sha256};
use std::collections::VecDeque;
use std::fmt;
use std::sync::Arc;

/// How much a transfer holds in memory.
pub const CHUNK: usize = 256 * 1024;

#[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct BlobId([u8; 32]);

impl BlobId {
    pub fn of(bytes: &[u8]) -> Self {
        Self(Sha256::digest(bytes).into())
    }

    /// Reads `sha256:` and 64 lowercase hexadecimal digits. No blob has a second name.
    pub fn parse(text: &str) -> Option<Self> {
        Self::from_hex(text.strip_prefix("sha256:")?)
    }

    /// Reads what [`Self::hex`] writes.
    pub fn from_hex(digits: &str) -> Option<Self> {
        let digits = digits.as_bytes();
        let mut id = [0; 32];
        if digits.len() != 2 * id.len() {
            return None;
        }
        let value = |digit: u8| match digit {
            b'0'..=b'9' => Some(digit - b'0'),
            b'a'..=b'f' => Some(digit - b'a' + 10),
            _ => None,
        };
        for (byte, [high, low]) in id.iter_mut().zip(digits.as_chunks().0) {
            *byte = value(*high)? << 4 | value(*low)?;
        }
        Some(Self(id))
    }

    /// The digits without the prefix, which is not a file name everywhere.
    pub fn hex(&self) -> String {
        self.0.iter().map(|byte| format!("{byte:02x}")).collect()
    }
}

impl fmt::Display for BlobId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "sha256:{}", self.hex())
    }
}

impl fmt::Debug for BlobId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}

#[derive(Debug, thiserror::Error)]
pub enum BlobError {
    #[error("a blob has at most {0} bytes here")]
    TooLarge(u64),
    #[error("the tenant has no room for the blob")]
    NoRoom,
    #[error("the tenant has too many uploads at once")]
    Busy,
    #[error("the bytes are not the declared ones")]
    Mismatch,
    /// Somebody exchanged or damaged them. The next upload of the blob repairs it.
    #[error("the stored bytes are not the ones that the digest names")]
    Corrupt,
    #[error(transparent)]
    Backend(Box<dyn std::error::Error + Send + Sync>),
}

/// How much a backend keeps, in bytes.
#[derive(Clone, Copy, Debug)]
pub struct Limits {
    pub blob: u64,
    /// All blobs of one tenant. An upload counts from its start.
    pub tenant: u64,
    /// How many uploads of one tenant may run at once.
    pub uploads: u32,
}

#[async_trait]
pub trait BlobStore: Send + Sync {
    /// Takes the room for an upload, or refuses it with [`BlobError::TooLarge`],
    /// [`BlobError::NoRoom`] or [`BlobError::Busy`]. A blob that is already here, or on its way in
    /// another upload, needs no more room.
    async fn stage(
        &self,
        tenant: &TenantId,
        id: BlobId,
        size: u64,
    ) -> Result<Box<dyn Stage>, BlobError>;

    /// Which copy of the bytes is here.
    async fn version(&self, tenant: &TenantId, id: BlobId) -> Result<Option<Version>, BlobError>;

    /// Removes this copy durably. One that was committed since then stays.
    async fn remove(
        &self,
        tenant: &TenantId,
        id: BlobId,
        version: Version,
    ) -> Result<(), BlobError>;

    /// The size of a blob that was committed.
    async fn size(&self, tenant: &TenantId, id: BlobId) -> Result<Option<u64>, BlobError>;

    /// The bytes from `offset`, and fewer than `length` only at the end of the blob.
    async fn load(
        &self,
        tenant: &TenantId,
        id: BlobId,
        offset: u64,
        length: usize,
    ) -> Result<Option<Unchecked>, BlobError>;
}

/// An upload inside of a backend. No reader sees it before the commit. Dropping it removes the
/// bytes and gives the room back.
#[async_trait]
pub trait Stage: Send {
    async fn append(&mut self, bytes: Vec<u8>) -> Result<(), BlobError>;

    /// Makes the blob durable and visible in one step. It replaces an older copy, which can be
    /// damaged.
    async fn commit(self: Box<Self>, checked: Checked) -> Result<(), BlobError>;
}

/// Every commit of an upload makes a new one, also when the bytes are the same.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Version(pub u64);

/// The staged bytes have the declared size and digest.
#[derive(Debug)]
pub struct Checked(());

/// Bytes that a backend found, before anybody compared them with the digest.
pub struct Unchecked(Vec<u8>);

impl Unchecked {
    pub fn new(bytes: Vec<u8>) -> Self {
        Self(bytes)
    }
}

impl fmt::Debug for Unchecked {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Unchecked({} bytes)", self.0.len())
    }
}

/// Bytes on their way into a store. Without [`Upload::finish`] nothing of them stays.
pub struct Upload {
    stage: Box<dyn Stage>,
    id: BlobId,
    left: u64,
    hash: Sha256,
    buffer: Vec<u8>,
}

impl fmt::Debug for Upload {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Upload")
            .field("id", &self.id)
            .field("left", &self.left)
            .finish_non_exhaustive()
    }
}

impl Upload {
    pub async fn begin(
        store: &dyn BlobStore,
        tenant: &TenantId,
        id: BlobId,
        size: u64,
    ) -> Result<Self, BlobError> {
        Ok(Self {
            stage: store.stage(tenant, id, size).await?,
            id,
            left: size,
            hash: Sha256::new(),
            buffer: Vec::new(),
        })
    }

    /// Fails as soon as there are more bytes than declared.
    pub async fn write(&mut self, mut bytes: &[u8]) -> Result<(), BlobError> {
        let left = self.left.checked_sub(bytes.len() as u64);
        self.left = left.ok_or(BlobError::Mismatch)?;
        self.hash.update(bytes);
        while !bytes.is_empty() {
            let (now, later) = bytes.split_at(bytes.len().min(CHUNK - self.buffer.len()));
            self.buffer.extend_from_slice(now);
            bytes = later;
            if self.buffer.len() == CHUNK {
                self.stage.append(std::mem::take(&mut self.buffer)).await?;
            }
        }
        Ok(())
    }

    /// Returns when the blob is durable.
    pub async fn finish(mut self) -> Result<(), BlobError> {
        if self.left > 0 || self.hash.finalize() != self.id.0 {
            return Err(BlobError::Mismatch);
        }
        if !self.buffer.is_empty() {
            self.stage.append(self.buffer).await?;
        }
        self.stage.commit(Checked(())).await
    }
}

/// Stores bytes that are in memory already.
pub async fn put(
    store: &dyn BlobStore,
    tenant: &TenantId,
    bytes: &[u8],
) -> Result<BlobId, BlobError> {
    let id = BlobId::of(bytes);
    let mut upload = Upload::begin(store, tenant, id, bytes.len() as u64).await?;
    upload.write(bytes).await?;
    upload.finish().await?;
    Ok(id)
}

/// Shows every chunk to `see` and then compares the whole with the digest. What `see` kept may
/// leave this module only after that.
async fn scan(
    store: &dyn BlobStore,
    tenant: &TenantId,
    id: BlobId,
    mut see: impl FnMut(&[u8]) -> Result<(), BlobError>,
) -> Result<bool, BlobError> {
    let mut hash = Sha256::new();
    let mut offset = 0;
    loop {
        let Some(Unchecked(chunk)) = store.load(tenant, id, offset, CHUNK).await? else {
            return Ok(false);
        };
        hash.update(&chunk);
        see(&chunk)?;
        offset += chunk.len() as u64;
        if chunk.len() < CHUNK {
            break;
        }
    }
    if hash.finalize() == id.0 {
        Ok(true)
    } else {
        Err(BlobError::Corrupt)
    }
}

/// The whole blob, or [`BlobError::TooLarge`] when it has more than `limit` bytes.
pub async fn read(
    store: &dyn BlobStore,
    tenant: &TenantId,
    id: BlobId,
    limit: usize,
) -> Result<Option<Vec<u8>>, BlobError> {
    let mut bytes = Vec::new();
    let found = scan(store, tenant, id, |chunk| {
        if chunk.len() > limit - bytes.len() {
            return Err(BlobError::TooLarge(limit as u64));
        }
        bytes.extend_from_slice(chunk);
        Ok(())
    });
    Ok(found.await?.then_some(bytes))
}

/// A blob in chunks, for one that is too large for the memory.
///
/// A digest of the whole says nothing about its first bytes. So [`Reader::open`] reads everything
/// once, compares it with the digest and remembers the digest of each chunk. [`Reader::next`]
/// compares each chunk again, because the bytes can change between the two.
pub struct Reader {
    store: Arc<dyn BlobStore>,
    tenant: TenantId,
    id: BlobId,
    size: u64,
    offset: u64,
    /// The digests of the chunks that were not handed out yet, the next one first.
    chunks: VecDeque<BlobId>,
}

impl fmt::Debug for Reader {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Reader")
            .field("id", &self.id)
            .field("size", &self.size)
            .finish_non_exhaustive()
    }
}

impl Reader {
    pub async fn open(
        store: Arc<dyn BlobStore>,
        tenant: &TenantId,
        id: BlobId,
    ) -> Result<Option<Self>, BlobError> {
        let (mut size, mut chunks) = (0, VecDeque::new());
        let found = scan(&*store, tenant, id, |chunk| {
            size += chunk.len() as u64;
            if !chunk.is_empty() {
                chunks.push_back(BlobId::of(chunk));
            }
            Ok(())
        });
        Ok(found.await?.then(|| Self {
            store,
            tenant: tenant.clone(),
            id,
            size,
            offset: 0,
            chunks,
        }))
    }

    pub fn size(&self) -> u64 {
        self.size
    }

    /// The next bytes, or nothing after the last ones. After an error, or when the caller dropped
    /// the call, the next call tries the same bytes again.
    pub async fn next(&mut self) -> Result<Option<Vec<u8>>, BlobError> {
        let Some(expected) = self.chunks.front() else {
            return Ok(None);
        };
        let chunk = self
            .store
            .load(&self.tenant, self.id, self.offset, CHUNK)
            .await?;
        match chunk {
            Some(Unchecked(chunk)) if BlobId::of(&chunk) == *expected => {
                self.chunks.pop_front();
                self.offset += chunk.len() as u64;
                Ok(Some(chunk))
            }
            _ => Err(BlobError::Corrupt),
        }
    }
}
