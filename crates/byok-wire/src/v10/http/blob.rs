//! The bodies around the transfer of a blob, which itself has no JSON.
//!
//! The client declares a blob, puts its bytes to the address that it gets, and asks for another
//! address to read them again. An address is absolute, or relative to the server. It carries its own
//! credential, so the client sends no token with it, and `Debug` does not print it.

use super::{Body, SecretText, parse};
use crate::v10::common::ContentHash;
use crate::v10::schema::{Count, PayloadError, Wire, record};

bodies!(
    CreateBlobRequest,
    CreateBlobResponse,
    BlobDownloadUrlResponse
);

record! {
    /// `POST /byok/blobs`.
    strip CreateBlobRequest {
        size: Count = "size",
        content_type: String = "contentType",
        content_hash: ContentHash = "contentHash",
    }
}

record! {
    strip CreateBlobResponse {
        blob_id: String = "blobId",
        upload_url: SecretText = "uploadUrl",
    }
}

record! {
    /// `GET /byok/blobs/:id/url`.
    strip BlobDownloadUrlResponse {
        download_url: SecretText = "downloadUrl",
    }
}
