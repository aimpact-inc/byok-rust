//! Contents that travel beside the messages. The Host stores them, and tells this device an address
//! for each.
//!
//! An address carries its own credential, so it gets no token, and no error names it.

use crate::connection::Session;
use crate::http::{Answer, Ask, HttpError, Request};
use crate::mailbox::Lost;
use byok_wire::v9::common::BlobRef;
use byok_wire::v9::http::{BlobDownloadUrlResponse, Body as _};
use sha2::{Digest as _, Sha256};
use std::fmt::Write as _;
use std::time::Duration;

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

    /// The bytes that `blob` names, checked against its size and its digest. `most` bounds the
    /// memory.
    ///
    /// The address in the reference itself is not used: it can be older than the message.
    pub async fn fetch(&self, blob: &BlobRef, most: usize) -> Result<Vec<u8>, BlobError> {
        let size = usize::try_from(blob.size.get()).unwrap_or(usize::MAX);
        if size > most {
            return Err(BlobError::TooLong(most));
        }
        let path = format!("/byok/blobs/{}/url", segment(&blob.blob_id));
        let request = Request {
            path: &path,
            token: None,
            ask: Ask::Get,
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
        let address = BlobDownloadUrlResponse::decode(&answer.body);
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
        let mut digest = "sha256:".to_owned();
        for byte in Sha256::digest(&body) {
            let _ = write!(digest, "{byte:02x}");
        }
        if body.len() != size || digest != blob.content_hash.as_str() {
            return Err(BlobError::Mismatch);
        }
        Ok(body)
    }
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
