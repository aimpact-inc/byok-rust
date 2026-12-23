//! Contents that travel beside the messages: long instructions, images, and what a device made.
//!
//! The client declares a blob, puts its bytes to an address and calls `finalize`. To read one it
//! asks for an address first. It sends no token to an address, so an address carries a signature
//! over its method, the tenant, the device, the blob, its size and the time when it ends. The row of
//! the device says which tenant that is, at every request, so a revocation ends the addresses too.
//!
//! A device reads the blobs that its own offers name. [`App::submit`] records this in the commit
//! of the run, with the content type that the offer gives.

use super::answer::{Answer, Stop, blob, empty, internal, json, read, refuse, unauthorized};
use super::{App, SMALL_BODY};
use async_trait::async_trait;
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD as BASE64URL;
use byok_kernel::run::Change;
use byok_kernel::{InstallationId, TenantId};
use byok_store::StoreError;
use byok_store::blobs::{BlobError, BlobId, Reader, Upload};
use byok_store::devices::Device;
use byok_store::runs::{Join, JoinError, Joined, RowChange};
use byok_wire::v9::common::InputImage;
use byok_wire::v9::http::{
    BlobDownloadUrlResponse, Body, CreateBlobRequest, CreateBlobResponse, SecretText,
};
use byok_wire::v9::offer::{Instruction, Offer};
use byok_wire::v9::sealed::Ciphertext;
use bytes::Buf as _;
use hmac::{Hmac, KeyInit as _, Mac as _};
use http::request::Parts;
use http::{Method, Response, StatusCode};
use http_body::Frame;
use sha2::Sha256;
use std::collections::BTreeMap;
use std::fmt;
use std::future::poll_fn;
use std::pin::{Pin, pin};
use std::task::Poll;

const PATH: &str = "/byok/blobs/";
/// The TypeScript server uses the same time, and its client asks for an address right before it
/// needs one.
const ADDRESS_MS: u64 = 15 * 60_000;
/// How long an upload may send nothing.
const IDLE_MS: u64 = 30_000;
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

    fn mac(&self, method: &Method, tenant: &TenantId, target: &str) -> Hmac<Sha256> {
        let mut mac = Hmac::new_from_slice(&self.0).expect("HMAC takes a key of any length");
        // A target has no line break, so the tenant can be any text at the end.
        for part in [DOMAIN, method.as_str(), target, tenant.as_str()] {
            mac.update(part.as_bytes());
            mac.update(b"\n");
        }
        mac
    }
}

impl fmt::Debug for AddressKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("AddressKey(..)")
    }
}

/// Where the bytes of a blob go to or come from.
struct Address {
    id: BlobId,
    device: InstallationId,
    size: u64,
    until: u64,
}

impl Address {
    fn sign(&self, key: &AddressKey, method: &Method, tenant: &TenantId) -> SecretText {
        let Self {
            id,
            device,
            size,
            until,
        } = self;
        let target = format!("{PATH}{id}/content?device={device}&size={size}&until={until}");
        let signature = key.mac(method, tenant, &target).finalize().into_bytes();
        SecretText::new(target + SIGNATURE + &BASE64URL.encode(signature))
    }

    /// Splits an address, of which nothing is proven yet, into itself and what proves it.
    fn read(target: &str) -> Option<(Self, &str, Vec<u8>)> {
        let (target, signature) = target.split_once(SIGNATURE)?;
        let (path, query) = target.split_once('?')?;
        let value = |name: &str| {
            let mut pairs = query.split('&').filter_map(|pair| pair.split_once('='));
            pairs.find(|(key, _)| *key == name).map(|(_, value)| value)
        };
        let address = Self {
            id: BlobId::parse(path.strip_prefix(PATH)?.strip_suffix("/content")?)?,
            device: InstallationId::new(value("device")?).ok()?,
            size: value("size")?.parse().ok()?,
            until: value("until")?.parse().ok()?,
        };
        Some((address, target, BASE64URL.decode(signature).ok()?))
    }
}

impl From<BlobError> for Stop {
    fn from(error: BlobError) -> Self {
        let (status, why) = match error {
            BlobError::TooLarge(_) => (StatusCode::PAYLOAD_TOO_LARGE, "blob too large"),
            BlobError::Busy => (StatusCode::TOO_MANY_REQUESTS, "too many uploads"),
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

/// The offer names a blob by another id than its digest, or one that the tenant does not have with
/// this size.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("the tenant has no such blob: {0:?}")]
pub struct UnknownBlob(pub String);

struct Named {
    size: u64,
    content_type: String,
}

/// The blobs that an offer names, each once.
fn named(offer: &Offer) -> Result<BTreeMap<BlobId, Named>, UnknownBlob> {
    let mut found = Vec::new();
    match offer {
        Offer::Plain(offer) => {
            if let Some(Instruction::Blob(blob)) = &offer.instruction {
                found.push((
                    &blob.blob_id,
                    &blob.content_hash,
                    blob.size,
                    &blob.content_type,
                ));
            }
        }
        Offer::Sealed(offer) => {
            if let Some(sealed) = &offer.sealed
                && let Ciphertext::Blob(blob) = &sealed.ciphertext
            {
                found.push((
                    &blob.blob_id,
                    &blob.content_hash,
                    blob.size,
                    &blob.content_type,
                ));
            }
        }
    }
    let images = offer.terms().images.iter().flat_map(|images| images.iter());
    found.extend(images.map(|InputImage { blob, .. }| {
        (
            &blob.blob_id,
            &blob.content_hash,
            blob.size,
            &blob.content_type,
        )
    }));
    let mut named = BTreeMap::new();
    for (name, hash, size, content_type) in found {
        let unknown = || UnknownBlob(name.clone());
        let id = BlobId::parse(name).filter(|_| *name == hash.as_str());
        let (id, size) = id.zip(size.get().try_into().ok()).ok_or_else(unknown)?;
        let blob = Named {
            size,
            content_type: content_type.clone(),
        };
        if named
            .insert(id, blob)
            .is_some_and(|other| other.size != size)
        {
            return Err(unknown());
        }
    }
    Ok(named)
}

const READERS: &str = "blob-readers";

fn reader_key(device: &InstallationId, id: BlobId) -> String {
    format!("{device}/{}", id.hex())
}

/// Lets a device read the blobs of a new run, from the commit of the run on.
pub(super) struct Readers<'a> {
    app: &'a App,
    tenant: &'a TenantId,
    device: InstallationId,
    blobs: BTreeMap<BlobId, Named>,
}

impl<'a> Readers<'a> {
    pub fn new(
        app: &'a App,
        tenant: &'a TenantId,
        device: &InstallationId,
        offer: &Offer,
    ) -> Result<Self, UnknownBlob> {
        Ok(Self {
            app,
            tenant,
            device: device.clone(),
            blobs: named(offer)?,
        })
    }
}

#[async_trait]
impl Join for Readers<'_> {
    type Refusal = UnknownBlob;

    async fn join(&self, _: &Change) -> Result<Joined, JoinError<UnknownBlob>> {
        let mut joined = Joined::default();
        for (id, Named { size, content_type }) in &self.blobs {
            let stored = self.app.blobs.size(self.tenant, *id).await;
            let stored = stored.map_err(|error| StoreError::Backend(error.into()))?;
            if stored != Some(*size) {
                return Err(JoinError::Refused(UnknownBlob(id.to_string())));
            }
            let key = reader_key(&self.device, *id);
            let row = self.app.store.load_row(self.tenant, READERS, &key).await?;
            if row.as_ref().map(|row| &row.value) != Some(content_type) {
                joined.rows.push(RowChange {
                    area: READERS.into(),
                    key,
                    expected: row.map(|row| row.revision),
                    body: content_type.clone(),
                    places: Vec::new(),
                    wake: None,
                });
            }
        }
        Ok(joined)
    }
}

impl App {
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
            upload_url: self.address(&device, &Method::PUT, id, size),
        };
        Ok(json(StatusCode::OK, body.encode()))
    }

    fn address(&self, device: &Device, method: &Method, id: BlobId, size: u64) -> SecretText {
        let address = Address {
            id,
            device: device.installation.clone(),
            size,
            until: self.environment.now() + ADDRESS_MS,
        };
        address.sign(&self.address_key, method, &device.tenant)
    }

    /// The content type of a blob that the device may read.
    async fn readable(&self, device: &Device, id: BlobId) -> Result<String, Stop> {
        let key = reader_key(&device.installation, id);
        let row = self.store.load_row(&device.tenant, READERS, &key).await;
        Ok(row.map_err(internal)?.ok_or_else(missing)?.value)
    }

    async fn blob_address(&self, parts: &Parts, name: &str) -> Result<Response<Answer>, Stop> {
        let device = self.authenticate(parts).await?;
        let id = blob_id(name)?;
        self.readable(&device, id).await?;
        let size = self.blobs.size(&device.tenant, id).await?;
        let size = size.ok_or_else(missing)?;
        let body = BlobDownloadUrlResponse {
            download_url: self.address(&device, &Method::GET, id, size),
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

    /// Who sent a request to an address. One answer for everything that is wrong with it.
    async fn admit(&self, parts: &Parts) -> Result<(Device, Address), Stop> {
        let target = parts.uri.path_and_query().map(|target| target.as_str());
        let (address, target, signature) =
            target.and_then(Address::read).ok_or_else(unauthorized)?;
        let device = self.store.device(&address.device).await.map_err(internal)?;
        let device = device.ok_or_else(unauthorized)?;
        let mac = self.address_key.mac(&parts.method, &device.tenant, target);
        if mac.verify_slice(&signature).is_err() || self.environment.now() >= address.until {
            return Err(unauthorized().into());
        }
        Ok((device, address))
    }

    async fn receive_blob<B: http_body::Body>(
        &self,
        parts: &Parts,
        body: B,
    ) -> Result<Response<Answer>, Stop> {
        let (device, Address { id, size, .. }) = self.admit(parts).await?;
        let mut body = pin!(body);
        if body.size_hint().lower() > size {
            return Err(BlobError::Mismatch.into());
        }
        let mut upload = Upload::begin(&*self.blobs, &device.tenant, id, size).await?;
        while let Some(frame) = self.next_frame(body.as_mut()).await? {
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

    /// The next frame. A client that sends nothing for [`IDLE_MS`] loses its place to another one.
    async fn next_frame<B: http_body::Body>(
        &self,
        mut body: Pin<&mut B>,
    ) -> Result<Option<Result<Frame<B::Data>, B::Error>>, Stop> {
        let mut idle = None;
        poll_fn(|context| {
            if let Poll::Ready(frame) = body.as_mut().poll_frame(context) {
                return Poll::Ready(Ok(frame));
            }
            let now = self.environment.now();
            let (until, sleep) =
                idle.get_or_insert_with(|| (now + IDLE_MS, self.environment.sleep(IDLE_MS)));
            while sleep.as_mut().poll(context).is_ready() {
                let now = self.environment.now();
                if now >= *until {
                    let answer = refuse(StatusCode::REQUEST_TIMEOUT, "upload timed out");
                    return Poll::Ready(Err(answer.into()));
                }
                *sleep = self.environment.sleep(*until - now);
            }
            Poll::Pending
        })
        .await
    }

    async fn send_blob(&self, parts: &Parts) -> Result<Response<Answer>, Stop> {
        let (device, Address { id, .. }) = self.admit(parts).await?;
        let content_type = self.readable(&device, id).await?;
        match Reader::open(self.blobs.clone(), &device.tenant, id).await {
            Ok(Some(reader)) => Ok(blob(reader, &content_type, self.environment.clone())),
            Ok(None) => Err(missing()),
            Err(BlobError::Corrupt) => {
                self.environment.failed(&BlobError::Corrupt.into());
                let why = "blob_corrupt";
                Ok(refuse(StatusCode::INTERNAL_SERVER_ERROR, why))
            }
            Err(error) => Err(error.into()),
        }
    }
}

/// The TypeScript client escapes the colon in a path.
fn blob_id(name: &str) -> Result<BlobId, Stop> {
    BlobId::parse(&name.replacen("%3A", ":", 1)).ok_or_else(missing)
}
