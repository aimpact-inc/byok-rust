//! Which device may read which blob, and which run names it.
//!
//! The commit that creates a run writes two rows for each blob that its offer names. One lets the
//! device read the blob, and its body is the content type that the offer gives. The other keeps the
//! blob, see [`byok_store::blob_rows`]. The commit that ends an attempt keeps what its report names.

use super::Runs;
use byok_kernel::attempt::Attempt;
use byok_kernel::run::Submission;
use byok_kernel::{AttemptId, InstallationId, TenantId};
use byok_store::StoreError;
use byok_store::blob_rows::{self, Namer, names};
use byok_store::blobs::BlobId;
use byok_store::runs::{JoinError, Joined, RowChange, RowCheck};
use byok_wire::v10::Payload;
use byok_wire::v10::common::{BlobRef, InputImage};
use byok_wire::v10::lifecycle::Decline;
use byok_wire::v10::offer::{Instruction, Offer};
use byok_wire::v10::sealed::{Ciphertext, CiphertextRef};
use byok_wire::v10::terminal::{Cancelled, Complete, Fail};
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

/// A report was accepted without a blob that it names. Its id is absent when it is no digest: such
/// a text comes from the device and belongs in no log.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("the report of attempt {attempt} names a blob that is not here: {blob:?}")]
pub(crate) struct Unkept {
    attempt: AttemptId,
    blob: Option<BlobId>,
}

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

/// The blobs that the last report of an attempt names. Whoever keeps the report needs them.
fn reported(said: &Payload) -> Vec<Reference<'_>> {
    if let Payload::TaskComplete(complete) = said
        && let Complete::Plain(plain) = &**complete
    {
        let refs = plain.artifact_refs.iter().flatten();
        return refs.map(Reference::from).collect();
    }
    let sealed = if let Payload::TaskComplete(complete) = said
        && let Complete::Sealed(complete) = &**complete
    {
        &complete.sealed
    } else if let Payload::TaskFail(fail) = said
        && let Fail::Sealed(fail) = &**fail
    {
        &fail.sealed
    } else if let Payload::TaskCancelled(cancelled) = said
        && let Cancelled::Sealed(cancelled) = &**cancelled
    {
        &cancelled.sealed
    } else if let Payload::TaskDecline(decline) = said
        && let Decline::Sealed(decline) = &**decline
    {
        &decline.sealed
    } else {
        return Vec::new();
    };
    match &sealed.ciphertext {
        Ciphertext::Blob(blob) => vec![blob.into()],
        Ciphertext::Inline(_) => Vec::new(),
    }
}

/// What a commit needs for the blobs that it names, by area and key.
#[derive(Default)]
pub(super) struct Readers {
    rows: BTreeMap<(String, String), RowChange>,
    checks: BTreeMap<BlobId, RowCheck>,
}

impl Readers {
    /// Fails when the tenant does not have a blob that the offer names.
    pub async fn admit(
        &mut self,
        runs: &Runs,
        tenant: &TenantId,
        submission: &Submission,
        offer: &Offer,
    ) -> Result<(), JoinError<UnknownBlob>> {
        if offer.terms().message_egress.is_some() {
            if !matches!(offer, Offer::Plain(_)) || runs.consumer.is_none() {
                return Err(StoreError::Backend(
                    "agent message egress needs a plain offer and a consumer".into(),
                )
                .into());
            }
            if !runs
                .greeting(tenant, &submission.installation)
                .await?
                .is_some_and(|g| g.value.messages)
            {
                return Err(StoreError::Backend(
                    "installation did not advertise agent-message-egress".into(),
                )
                .into());
            }
        }
        for blob in named(offer) {
            let (id, check) = runs.known(tenant, &blob).await?;
            // The first check holds, so a blob that changes between two offers is a lost race.
            self.checks.entry(id).or_insert(check);
            self.add(names(id, Namer::Offer(&submission.id)));
            let key = key(&submission.installation, id);
            let row = runs.store.load_row(tenant, AREA, &key).await?;
            if row.as_ref().map(|row| &*row.value) != Some(blob.content_type) {
                self.add(RowChange {
                    area: AREA.into(),
                    key,
                    expected: row.map(|row| row.revision),
                    body: blob.content_type.to_owned(),
                    places: Vec::new(),
                    wake: None,
                });
            }
        }
        Ok(())
    }

    /// Keeps the blobs of a report. One that the device does not have here was never its result, and
    /// the work counts without it.
    pub async fn keep(
        &mut self,
        runs: &Runs,
        tenant: &TenantId,
        attempt: &Attempt,
        said: &Payload,
    ) -> Result<(), StoreError> {
        let Some(run) = attempt.run() else {
            return Ok(());
        };
        for blob in reported(said) {
            let (id, check) = match runs.own(tenant, attempt.installation(), &blob).await {
                Ok(own) => own,
                Err(JoinError::Refused(_)) => continue,
                Err(JoinError::Store(error)) => return Err(error),
            };
            let name = names(id, Namer::Artifact(run));
            let there = runs.store.load_row(tenant, &name.area, &name.key).await?;
            if there.is_none() {
                self.checks.entry(id).or_insert(check);
                self.add(name);
            }
        }
        Ok(())
    }

    fn add(&mut self, row: RowChange) {
        self.rows.insert((row.area.clone(), row.key.clone()), row);
    }

    pub fn finish(self, joined: &mut Joined) {
        joined.checks.extend(self.checks.into_values());
        joined.rows.extend(self.rows.into_values());
    }
}

impl Runs {
    /// The id of a blob that the tenant has as this reference says, and what has to be unchanged
    /// when a commit names it.
    pub(super) async fn known(
        &self,
        tenant: &TenantId,
        blob: &Reference<'_>,
    ) -> Result<(BlobId, RowCheck), JoinError<UnknownBlob>> {
        let unknown = || JoinError::Refused(UnknownBlob(blob.blob.to_owned()));
        let id = BlobId::parse(blob.blob).filter(|_| blob.blob == blob.hash);
        let id = id.ok_or_else(unknown)?;
        let found = blob_rows::find(&*self.store, tenant, id).await?;
        let found = found.filter(|found| i64::try_from(found.size) == Ok(blob.size));
        Ok((id, found.ok_or_else(unknown)?.check))
    }

    /// What the commit of this report did not keep.
    pub(crate) async fn unkept(
        &self,
        tenant: &TenantId,
        attempt: &Attempt,
        said: &Payload,
    ) -> Result<Vec<Unkept>, StoreError> {
        let Some(run) = attempt.run() else {
            return Ok(Vec::new());
        };
        let mut unkept = Vec::new();
        for blob in reported(said) {
            let id = BlobId::parse(blob.blob);
            if let Some(id) = id {
                let name = names(id, Namer::Artifact(run));
                let kept = self.store.load_row(tenant, &name.area, &name.key).await?;
                if kept.is_some() {
                    continue;
                }
            }
            unkept.push(Unkept {
                attempt: attempt.id().clone(),
                blob: id,
            });
        }
        Ok(unkept)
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
