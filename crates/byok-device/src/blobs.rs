//! Contents that travel beside the messages. The Host stores them, and tells this device an address
//! for each.
//!
//! An address carries its own credential, so it gets no token, and no error names it.

use crate::connection::Session;
use crate::http::{Answer, HttpError, Request};
use crate::mailbox::Lost;
use async_trait::async_trait;
use byok_wire::v9::Count;
use byok_wire::v9::common::{BlobRef, ContentHash};
use byok_wire::v9::http::{
    BlobDownloadUrlResponse, Body as _, CreateBlobRequest, CreateBlobResponse,
};
use sha2::{Digest as _, Sha256};
use std::fmt::{self, Write as _};
use std::time::Duration;
use uuid::Uuid;

const ADDRESS_DEADLINE: Duration = Duration::from_secs(30);
const MOST_ADDRESS_BYTES: usize = 64 * 1024;
/// For the whole content, on a slow line.
const DEADLINE: Duration = Duration::from_secs(120);

/// Its text may go to the Host.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum BlobError {
    /// Another try can succeed.
    #[error("{0}")]
    Unavailable(String),
    #[error("the Host does not have it for this device")]
    Missing,
    #[error("it is longer than {0} bytes")]
    TooLong(usize),
    /// Other bytes than the reference promises. The next try gets the same ones.
    #[error("it is not what its reference says")]
    Mismatch,
}

/// The blobs of one installation. See
/// [`HttpTransport::blobs`](crate::connection::HttpTransport::blobs).
#[derive(Clone, Debug)]
pub struct Blobs(Session);

impl Blobs {
    pub(crate) fn new(session: Session) -> Self {
        Self(session)
    }

    /// Asks the Host in the name of this device. The answer is a success.
    async fn ask(
        &self,
        path: &str,
        body: Option<&str>,
        key: Option<&str>,
    ) -> Result<String, BlobError> {
        let request = Request {
            path,
            token: None,
            body,
            idempotency_key: key,
            deadline: ADDRESS_DEADLINE,
            max_answer_bytes: MOST_ADDRESS_BYTES,
        };
        let answer = self.0.ask(request).await.map_err(|lost| {
            BlobError::Unavailable(match lost {
                Lost::Refused(why) | Lost::Unavailable { reason: why, .. } => why,
                Lost::Halt(halt) => format!("this device has no connection: {halt:?}"),
            })
        })?;
        check(answer.status)?;
        Ok(answer.body)
    }
}

/// Where the contents are that the Host only names.
#[async_trait]
pub trait Download: fmt::Debug + Send + Sync {
    /// The bytes that `blob` names, checked against its size and its digest. `most` bounds the
    /// memory.
    ///
    /// The address in the reference itself is not used: it can be older than the message.
    async fn fetch(&self, blob: &BlobRef, most: usize) -> Result<Vec<u8>, BlobError>;
}

#[async_trait]
impl Download for Blobs {
    async fn fetch(&self, blob: &BlobRef, most: usize) -> Result<Vec<u8>, BlobError> {
        let size = usize::try_from(blob.size.get()).unwrap_or(usize::MAX);
        if size > most {
            return Err(BlobError::TooLong(most));
        }
        let path = format!("/byok/blobs/{}/url", segment(&blob.blob_id));
        let answer = self.ask(&path, None, None).await?;
        let address = BlobDownloadUrlResponse::decode(&answer);
        let Ok(BlobDownloadUrlResponse { download_url }) = address else {
            return Err(unavailable("the Host gave no address"));
        };
        let client = self.0.client();
        let content = client.download(&download_url, DEADLINE, size).await;
        let Answer { status, body, .. } = content.map_err(|error| match error {
            HttpError::Answer(_) => BlobError::Mismatch,
            HttpError::Network(_) | HttpError::ServerUrl(_) => {
                BlobError::Unavailable(error.to_string())
            }
        })?;
        check(status)?;
        if body.len() != size || digest(&body) != blob.content_hash.as_str() {
            return Err(BlobError::Mismatch);
        }
        Ok(body)
    }
}

/// Where a device puts what has no room in a message.
#[async_trait]
pub trait Upload: Send + Sync {
    async fn upload(&self, content: Vec<u8>, content_type: &str) -> Result<BlobRef, BlobError>;
}

#[async_trait]
impl Upload for Blobs {
    async fn upload(&self, content: Vec<u8>, content_type: &str) -> Result<BlobRef, BlobError> {
        let Ok(content_hash) = ContentHash::new(digest(&content)) else {
            unreachable!("a digest is written in the form of the wire")
        };
        let size = i64::try_from(content.len()).ok();
        let size = size.and_then(|size| Count::new(size).ok());
        let size = size.ok_or(BlobError::TooLong(content.len()))?;
        let request = CreateBlobRequest {
            size,
            content_type: content_type.to_owned(),
            content_hash: content_hash.clone(),
        };
        // The Host finds the declaration of an upload by this, so both requests have the same one.
        let key = format!("blob_{}", Uuid::new_v4());
        let request = request.encode();
        let created = self.ask("/byok/blobs", Some(&request), Some(&key)).await?;
        let Ok(CreateBlobResponse {
            blob_id,
            upload_url,
        }) = CreateBlobResponse::decode(&created)
        else {
            return Err(unavailable("the Host gave no address"));
        };
        let client = self.0.client();
        let status = client.upload(&upload_url, content_type, content, DEADLINE);
        let status = status.await;
        check(status.map_err(|error| BlobError::Unavailable(error.to_string()))?)?;
        let path = format!("/byok/blobs/{}/finalize", segment(&blob_id));
        self.ask(&path, Some(""), Some(&key)).await?;
        Ok(BlobRef {
            blob_id,
            content_hash,
            size,
            content_type: content_type.to_owned(),
            url: None,
        })
    }
}

fn digest(content: &[u8]) -> String {
    let mut digest = "sha256:".to_owned();
    for byte in Sha256::digest(content) {
        let _ = write!(digest, "{byte:02x}");
    }
    digest
}

fn check(status: u16) -> Result<(), BlobError> {
    match status {
        200..300 => Ok(()),
        404 => Err(BlobError::Missing),
        _ => Err(unavailable(&format!("the Host answered {status}"))),
    }
}

fn unavailable(why: &str) -> BlobError {
    BlobError::Unavailable(why.to_owned())
}

/// `text` as one part of a path.
fn segment(text: &str) -> String {
    let mut segment = String::new();
    for byte in text.bytes() {
        if byte.is_ascii_alphanumeric() || b"-_~.".contains(&byte) {
            segment.push(char::from(byte));
        } else {
            let _ = write!(segment, "%{byte:02X}");
        }
    }
    segment
}
