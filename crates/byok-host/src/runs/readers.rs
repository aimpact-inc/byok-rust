//! Which device may read which blob.
//!
//! The commit that creates a run writes one row for each blob that its offer names. The body of the
//! row is the content type that the offer gives.

use super::Runs;
use byok_kernel::{InstallationId, TenantId};
use byok_store::StoreError;
use byok_store::blobs::BlobId;
use byok_store::runs::{JoinError, RowChange};
use byok_wire::v9::common::InputImage;
use byok_wire::v9::offer::{Instruction, Offer};
use byok_wire::v9::sealed::Ciphertext;
use std::collections::BTreeMap;

const AREA: &str = "blob-readers";

fn key(device: &InstallationId, id: BlobId) -> String {
    format!("{device}/{}", id.hex())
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
        for (id, Named { size, content_type }) in named(offer).map_err(JoinError::Refused)? {
            let stored = runs.blobs.size(tenant, id).await;
            let stored = stored.map_err(|error| StoreError::Backend(error.into()))?;
            if stored != Some(size) {
                return Err(JoinError::Refused(UnknownBlob(id.to_string())));
            }
            let key = key(device, id);
            let row = runs.store.load_row(tenant, AREA, &key).await?;
            if row.as_ref().map(|row| &row.value) != Some(&content_type) {
                let change = RowChange {
                    area: AREA.into(),
                    key: key.clone(),
                    expected: row.map(|row| row.revision),
                    body: content_type,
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
