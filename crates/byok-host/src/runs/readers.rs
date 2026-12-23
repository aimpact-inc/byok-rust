//! Which device may read which blob.
//!
//! The commit that creates a run writes one row for each blob that its offer names. The body of the
//! row is the content type that the offer gives.

use super::Runs;
use byok_kernel::{InstallationId, TenantId};
use byok_store::StoreError;
use byok_store::blobs::BlobId;
use byok_store::runs::{JoinError, RowChange};
use byok_wire::v9::common::{BlobRef, InputImage};
use byok_wire::v9::offer::{Instruction, Offer};
use byok_wire::v9::sealed::{Ciphertext, CiphertextRef};
use std::collections::BTreeMap;

const AREA: &str = "blob-readers";

fn key(device: &InstallationId, id: BlobId) -> String {
    format!("{device}/{}", id.hex())
}

/// A message names a blob by another id than its digest, or one that the tenant does not have with
/// this size.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("the tenant has no such blob: {0:?}")]
pub struct UnknownBlob(pub String);

/// What a message says about a blob.
pub(super) struct Reference<'a> {
    pub blob: &'a str,
    pub hash: &'a str,
    pub size: i64,
    pub content_type: &'a str,
}

impl<'a> From<&'a BlobRef> for Reference<'a> {
    fn from(blob: &'a BlobRef) -> Self {
        Self {
            blob: &blob.blob_id,
            hash: blob.content_hash.as_str(),
            size: blob.size.get(),
            content_type: &blob.content_type,
        }
    }
}

impl<'a> From<&'a CiphertextRef> for Reference<'a> {
    fn from(blob: &'a CiphertextRef) -> Self {
        Self {
            blob: &blob.blob_id,
            hash: blob.content_hash.as_str(),
            size: blob.size.get(),
            content_type: &blob.content_type,
        }
    }
}

/// The blobs that an offer names.
fn named(offer: &Offer) -> Vec<Reference<'_>> {
    let mut named = Vec::new();
    match offer {
        Offer::Plain(offer) => {
            if let Some(Instruction::Blob(blob)) = &offer.instruction {
                named.push(blob.into());
            }
        }
        Offer::Sealed(offer) => {
            if let Some(sealed) = &offer.sealed
                && let Ciphertext::Blob(blob) = &sealed.ciphertext
            {
                named.push(blob.into());
            }
        }
    }
    let images = offer.terms().images.iter().flat_map(|images| images.iter());
    named.extend(images.map(|InputImage { blob, .. }| Reference::from(blob)));
    named
}

/// The rows that a commit needs for its new runs.
#[derive(Default)]
pub(super) struct Readers(BTreeMap<String, RowChange>);

impl Readers {
    /// Fails when the tenant does not have a blob that the offer names.
    pub async fn admit(
        &mut self,
        runs: &Runs,
        tenant: &TenantId,
        device: &InstallationId,
        offer: &Offer,
    ) -> Result<(), JoinError<UnknownBlob>> {
        for blob in named(offer) {
            let id = runs.known(tenant, &blob).await?;
            let key = key(device, id);
            let row = runs.store.load_row(tenant, AREA, &key).await?;
            if row.as_ref().map(|row| &*row.value) != Some(blob.content_type) {
                let change = RowChange {
                    area: AREA.into(),
                    key: key.clone(),
                    expected: row.map(|row| row.revision),
                    body: blob.content_type.to_owned(),
                    places: Vec::new(),
                    wake: None,
                };
                self.0.insert(key, change);
            }
        }
        Ok(())
    }

    pub fn into_rows(self) -> impl Iterator<Item = RowChange> {
        self.0.into_values()
    }
}

impl Runs {
    /// The id of a blob that the tenant has as this reference says.
    pub(super) async fn known(
        &self,
        tenant: &TenantId,
        blob: &Reference<'_>,
    ) -> Result<BlobId, JoinError<UnknownBlob>> {
        let unknown = || JoinError::Refused(UnknownBlob(blob.blob.to_owned()));
        let id = BlobId::parse(blob.blob).filter(|_| blob.blob == blob.hash);
        let id = id.ok_or_else(unknown)?;
        let stored = self.blobs.size(tenant, id).await;
        let stored = stored.map_err(|error| StoreError::Backend(error.into()))?;
        if stored.is_some_and(|size| i64::try_from(size) == Ok(blob.size)) {
            Ok(id)
        } else {
            Err(unknown())
        }
    }

    /// The content type of a blob that the device may read.
    pub(crate) async fn readable(
        &self,
        tenant: &TenantId,
        device: &InstallationId,
        id: BlobId,
    ) -> Result<Option<String>, StoreError> {
        let row = self.store.load_row(tenant, AREA, &key(device, id)).await?;
        Ok(row.map(|row| row.value))
    }
}
