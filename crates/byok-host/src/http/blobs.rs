//! Contents that travel beside the messages: long instructions, images, and what a device made.
//!
//! The client declares a blob, puts its bytes to an address and calls `finalize`. To read one it
//! asks for an address first. It sends no token to an address, so an address carries a signature.
//! The signature covers the method and everything else in the address, which names the device. The
//! row of that device still decides at every request, so a revocation ends its addresses too.
//!
//! A device reads the blobs that its own offers name. [`App::submit`] records this in the commit
//! of the run.

use super::answer::{Answer, Stop, blob, empty, internal, json, read, refuse, unauthorized};
use super::{App, SMALL_BODY};
use async_trait::async_trait;
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD as BASE64URL;
use byok_kernel::run::Change;
use byok_kernel::{InstallationId, TenantId};
use byok_store::StoreError;
use byok_store::blobs::{BlobError, BlobId, Reader, Upload};
use byok_store::runs::{Join, Joined, RowChange, RunStore};
use byok_wire::v9::http::{
    BlobDownloadUrlResponse, Body, CreateBlobRequest, CreateBlobResponse, SecretText,
};
use byok_wire::v9::offer::{Instruction, Offer};
use byok_wire::v9::sealed::Ciphertext;
use bytes::Buf as _;
use hmac::{Hmac, KeyInit as _, Mac as _};
use http::request::Parts;
use http::{Method, Response, StatusCode};
use sha2::Sha256;
use std::fmt;
use std::future::poll_fn;
use std::pin::pin;
use std::sync::Arc;

const PATH: &str = "/byok/blobs/";
/// The TypeScript server uses the same time, and its client asks for an address right before it
/// needs one.
const ADDRESS_MS: u64 = 15 * 60_000;
const DOMAIN: &str = "byok-blob-address-v1";
const SIGNATURE: &str = "&sig=";

/// Signs the addresses of blobs. Every process that answers for the same devices needs the same
/// key. A new one ends the addresses that are open.
#[derive(Clone)]
pub struct AddressKey([u8; 32]);

impl AddressKey {
    /// Takes secret random bytes.
    pub fn new(secret: [u8; 32]) -> Self {
        Self(secret)
    }

    fn mac(&self, method: &Method, target: &str) -> Hmac<Sha256> {
        let mut mac = Hmac::new_from_slice(&self.0).expect("HMAC takes a key of any length");
        for part in [DOMAIN, "\n", method.as_str(), "\n", target] {
            mac.update(part.as_bytes());
        }
        mac
    }
}

impl fmt::Debug for AddressKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("AddressKey(..)")
    }
}

/// What an address allows: to read a blob, or to store one with this size.
struct Address {
    id: BlobId,
    device: InstallationId,
    until: u64,
    size: Option<u64>,
}

impl Address {
    fn method(&self) -> Method {
        self.size.map_or(Method::GET, |_| Method::PUT)
    }

    fn sign(&self, key: &AddressKey) -> SecretText {
        let Self {
            id, device, until, ..
        } = self;
        let mut target = format!("{PATH}{id}/content?device={device}&until={until}");
        if let Some(size) = self.size {
            target += &format!("&size={size}");
        }
        let signature = key.mac(&self.method(), &target).finalize().into_bytes();
        target += SIGNATURE;
        target += &BASE64URL.encode(signature);
        SecretText::new(target)
    }

    /// Reads nothing of an address before its signature is checked.
    fn verify(parts: &Parts, key: &AddressKey, now: u64) -> Option<Self> {
        let target = parts.uri.path_and_query()?.as_str();
        let (target, signature) = target.split_once(SIGNATURE)?;
        let signature = BASE64URL.decode(signature).ok()?;
        let mac = key.mac(&parts.method, target);
        mac.verify_slice(&signature).ok()?;

        let (path, query) = target.split_once('?')?;
        let value = |name: &str| {
            let mut pairs = query.split('&').filter_map(|pair| pair.split_once('='));
            pairs.find(|(key, _)| *key == name).map(|(_, value)| value)
        };
        let address = Self {
            id: BlobId::parse(path.strip_prefix(PATH)?.strip_suffix("/content")?)?,
            device: InstallationId::new(value("device")?).ok()?,
            until: value("until")?.parse().ok()?,
            size: value("size").map(str::parse).transpose().ok()?,
        };
        (now < address.until).then_some(address)
    }
}

impl From<BlobError> for Stop {
    fn from(error: BlobError) -> Self {
        let (status, why) = match error {
            BlobError::TooLarge(_) => (StatusCode::PAYLOAD_TOO_LARGE, "blob too large"),
            BlobError::NoRoom => (StatusCode::INSUFFICIENT_STORAGE, "storage_quota_exceeded"),
            BlobError::Mismatch => (
                StatusCode::UNPROCESSABLE_ENTITY,
                "storage_integrity_mismatch",
            ),
            BlobError::Corrupt | BlobError::Backend(_) => return internal(error),
        };
        refuse(status, why).into()
    }
}

/// One answer for a blob that does not exist, and for one that the device may not know of.
fn missing() -> Stop {
    refuse(StatusCode::NOT_FOUND, "blob not found").into()
}

/// The names of the blobs in an offer, as it writes them: the id, the digest and the size.
fn named(offer: &Offer) -> Vec<(&str, &str, i64)> {
    let mut named = Vec::new();
    if let Offer::Plain(plain) = offer
        && let Some(Instruction::Blob(blob)) = &plain.instruction
    {
        named.push(blob);
    }
    let images = offer.terms().images.iter().flat_map(|images| images.iter());
    named.extend(images.map(|image| &image.blob));
    let mut named: Vec<_> = named
        .into_iter()
        .map(|blob| (&*blob.blob_id, blob.content_hash.as_str(), blob.size.get()))
        .collect();
    if let Offer::Sealed(offer) = offer
        && let Some(sealed) = &offer.sealed
        && let Ciphertext::Blob(blob) = &sealed.ciphertext
    {
        named.push((&blob.blob_id, blob.content_hash.as_str(), blob.size.get()));
    }
    named
}

const READERS: &str = "blob-readers";

fn reader_key(device: &InstallationId, id: BlobId) -> String {
    format!("{device}/{}", id.hex())
}

/// Records with a new run that its device may read these blobs.
pub(super) struct Readers {
    pub store: Arc<dyn RunStore>,
    pub tenant: TenantId,
    pub device: InstallationId,
    pub blobs: Vec<BlobId>,
}

#[async_trait]
impl Join for Readers {
    async fn join(&self, _: &Change) -> Result<Joined, StoreError> {
        let mut joined = Joined::default();
        for id in &self.blobs {
            let key = reader_key(&self.device, *id);
            let row = self.store.load_row(&self.tenant, READERS, &key).await?;
            if row.is_none() {
                joined.rows.push(RowChange {
                    area: READERS.into(),
                    key,
                    expected: None,
                    body: String::new(),
                });
            }
        }
        Ok(joined)
    }
}

impl App {
    /// The blobs that an offer names, each once. `Err` has the name of one that the tenant does not
    /// have like this.
    pub(super) async fn blobs_of(
        &self,
        tenant: &TenantId,
        offer: &Offer,
    ) -> Result<Result<Vec<BlobId>, String>, BlobError> {
        let mut ids = Vec::new();
        for (name, hash, size) in named(offer) {
            let id = BlobId::parse(hash).filter(|_| name == hash);
            let stored = match id {
                Some(id) => self.blobs.size(tenant, id).await?,
                None => None,
            };
            let same = stored.is_some_and(|stored| u64::try_from(size) == Ok(stored));
            let Some(id) = id.filter(|_| same) else {
                return Ok(Err(name.to_owned()));
            };
            if !ids.contains(&id) {
                ids.push(id);
            }
        }
        Ok(Ok(ids))
    }

    /// The paths below [`PATH`].
    pub(super) async fn blob<B: http_body::Body>(
        &self,
        parts: &Parts,
        body: B,
    ) -> Result<Response<Answer>, Stop> {
        let path = parts.uri.path().strip_prefix(PATH);
        let (name, action) = path
            .and_then(|path| path.split_once('/'))
            .unwrap_or_default();
        match (&parts.method, action) {
            (&Method::GET, "url") => self.blob_address(parts, name).await,
            (&Method::POST, "finalize") => self.finalize_blob(parts, name).await,
            (&Method::PUT, "content") => self.receive_blob(parts, body).await,
            (&Method::GET, "content") => self.send_blob(parts).await,
            _ => Err(refuse(StatusCode::NOT_FOUND, "not found").into()),
        }
    }

    pub(super) async fn create_blob<B: http_body::Body>(
        &self,
        parts: &Parts,
        body: B,
    ) -> Result<Response<Answer>, Stop> {
        let device = self.authenticate(parts).await?;
        let malformed = || refuse(StatusCode::BAD_REQUEST, "invalid request body");
        let request = CreateBlobRequest::decode(&read(body, SMALL_BODY).await?);
        let request = request.map_err(|_| malformed())?;
        let id = BlobId::parse(request.content_hash.as_str()).ok_or_else(malformed)?;
        let size = u64::try_from(request.size.get()).map_err(internal)?;
        // The client hears of a limit before it sends the bytes. The upload itself takes the room
        // again, so nothing has to remember a declaration that no bytes followed.
        drop(Upload::begin(&*self.blobs, &device.tenant, id, size).await?);
        let body = CreateBlobResponse {
            blob_id: id.to_string(),
            upload_url: self.address(&device.installation, id, Some(size)),
        };
        Ok(json(StatusCode::OK, body.encode()))
    }

    fn address(&self, device: &InstallationId, id: BlobId, size: Option<u64>) -> SecretText {
        let address = Address {
            id,
            device: device.clone(),
            until: self.environment.now() + ADDRESS_MS,
            size,
        };
        address.sign(&self.address_key)
    }

    async fn blob_address(&self, parts: &Parts, name: &str) -> Result<Response<Answer>, Stop> {
        let device = self.authenticate(parts).await?;
        let id = blob_id(name)?;
        let key = reader_key(&device.installation, id);
        let row = self.store.load_row(&device.tenant, READERS, &key).await;
        row.map_err(internal)?.ok_or_else(missing)?;
        let size = self.blobs.size(&device.tenant, id).await?;
        size.ok_or_else(missing)?;
        let body = BlobDownloadUrlResponse {
            download_url: self.address(&device.installation, id, None),
        };
        Ok(json(StatusCode::OK, body.encode()))
    }

    /// The upload was already durable when it was answered, so this only confirms it.
    async fn finalize_blob(&self, parts: &Parts, name: &str) -> Result<Response<Answer>, Stop> {
        let device = self.authenticate(parts).await?;
        let size = self.blobs.size(&device.tenant, blob_id(name)?).await?;
        size.ok_or_else(missing)?;
        Ok(empty(StatusCode::NO_CONTENT))
    }

    /// The tenant of a request to an address, and what the address allows.
    async fn admit(&self, parts: &Parts) -> Result<(TenantId, Address), Stop> {
        let now = self.environment.now();
        let address = Address::verify(parts, &self.address_key, now).ok_or_else(unauthorized)?;
        let device = self.store.device(&address.device).await.map_err(internal)?;
        Ok((device.ok_or_else(unauthorized)?.tenant, address))
    }

    async fn receive_blob<B: http_body::Body>(
        &self,
        parts: &Parts,
        body: B,
    ) -> Result<Response<Answer>, Stop> {
        let (tenant, address) = self.admit(parts).await?;
        let size = address.size.ok_or_else(unauthorized)?;
        let mut body = pin!(body);
        if body.size_hint().lower() > size {
            return Err(BlobError::Mismatch.into());
        }
        let mut upload = Upload::begin(&*self.blobs, &tenant, address.id, size).await?;
        while let Some(frame) = poll_fn(|context| body.as_mut().poll_frame(context)).await {
            let interrupted = |_| refuse(StatusCode::BAD_REQUEST, "upload_aborted");
            let bytes = match frame.map_err(interrupted)?.into_data() {
                Ok(mut data) => data.copy_to_bytes(data.remaining()),
                Err(_) => continue,
            };
            upload.write(&bytes).await?;
        }
        upload.finish().await?;
        Ok(empty(StatusCode::NO_CONTENT))
    }

    async fn send_blob(&self, parts: &Parts) -> Result<Response<Answer>, Stop> {
        let (tenant, address) = self.admit(parts).await?;
        let reader = Reader::open(self.blobs.clone(), &tenant, address.id).await?;
        Ok(blob(reader.ok_or_else(missing)?))
    }
}

/// The TypeScript client escapes the colon in a path.
fn blob_id(name: &str) -> Result<BlobId, Stop> {
    BlobId::parse(&name.replacen("%3A", ":", 1)).ok_or_else(missing)
}
