//! What the agent of a run made: one row for each `task.artifact`, in the order of their arrival.
//!
//! The rows of one run hang on a row that counts them. Every new one changes it, so two that arrive
//! together do not get the same number, and the count has a limit.

use super::Runs;
use super::readers::{Reference, UnknownBlob};
use byok_kernel::attempt::{Attempt, Refusal};
use byok_kernel::{AttemptId, InstallationId, RunId, TenantId};
use byok_store::blob_rows::{self, Namer, names};
use byok_store::blobs::BlobId;
use byok_store::runs::{JoinError, Place, RowChange, RowCheck, write_rows};
use byok_store::{Applied, StoreError};
use byok_wire::v10::lifecycle::Artifact;
use byok_wire::v10::sealed::Ciphertext;
use byok_wire::v10::{MessageType, Payload};

const AREA: &str = "artifacts";
const COUNTS: &str = "artifact-counts";
const OWNERS: &str = "blob-owners";
const BY_RUN: &str = "run";
const MAX_ARTIFACTS: u64 = 1_000;
/// Of one artifact as JSON. Its name, type and address have no limit of their own. There is room for
/// a sealed content of 256 KiB in base64, and for 64 KiB of text that needs 6 bytes for each.
const MAX_BYTES: usize = 512 * 1024;
/// Only artifacts of the same run compete, and one device sends them.
const MAX_CONFLICTS: usize = 32;

/// An artifact of a run.
#[derive(Clone, Debug, PartialEq)]
pub struct Made {
    /// Counts from 1 in every run.
    pub number: u64,
    pub attempt: AttemptId,
    /// This application cannot open a sealed one. The bytes of a blob are in [`Runs::blobs`]. Its
    /// `url` is only what the device says.
    pub artifact: Artifact,
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum NotKept {
    #[error(transparent)]
    Refused(#[from] Refusal),
    #[error("the message id is already used for a different artifact")]
    IdReused,
    #[error("the artifact is too large, or the run has too many")]
    TooMuch,
    #[error(transparent)]
    Blob(#[from] UnknownBlob),
    #[error(transparent)]
    Store(#[from] StoreError),
}

fn owner_key(device: &InstallationId, id: BlobId) -> String {
    format!("{device}/{}", id.hex())
}

fn blob(artifact: &Artifact) -> Option<Reference<'_>> {
    match artifact {
        Artifact::Plain(plain) => plain.blob_ref.as_ref().map(Reference::from),
        Artifact::Sealed(sealed) => match &sealed.sealed.ciphertext {
            Ciphertext::Blob(blob) => Some(blob.into()),
            Ciphertext::Inline(_) => None,
        },
    }
}

fn row(area: &str, key: String, expected: Option<u64>, body: String) -> RowChange {
    RowChange {
        area: area.into(),
        key,
        expected,
        body,
        places: Vec::new(),
        wake: None,
    }
}

impl Runs {
    /// The device sent the whole content of this blob, so it may name it. The bytes are durable.
    /// `false` when they have to come again, see [`blob_rows::arrived`].
    pub(crate) async fn uploaded(
        &self,
        tenant: &TenantId,
        device: &InstallationId,
        id: BlobId,
        size: u64,
        upload: &blob_rows::Expected,
    ) -> Result<bool, StoreError> {
        let key = owner_key(device, id);
        for _ in 0..MAX_CONFLICTS {
            let arrived = blob_rows::arrived(&*self.store, tenant, upload, size).await?;
            let Some(arrived) = arrived else {
                return Ok(false);
            };
            let mut rows = vec![arrived];
            if self.store.load_row(tenant, OWNERS, &key).await?.is_none() {
                rows.push(row(OWNERS, key.clone(), None, String::new()));
            }
            match write_rows(&*self.store, tenant, Vec::new(), rows).await {
                // The same upload, twice at once.
                Err(StoreError::Conflict) => {}
                written => return written.map(|()| true),
            }
        }
        Err(StoreError::Conflict)
    }

    /// Keeps what an attempt made, once per message. One that comes after the settlement is
    /// refused, unless it repeats a message that was kept before.
    pub(crate) async fn keep(
        &self,
        tenant: &TenantId,
        attempt: &Attempt,
        device: &InstallationId,
        message: &str,
        artifact: &Artifact,
    ) -> Result<Applied, NotKept> {
        let run = attempt.run().ok_or(Refusal::NotClaimed)?;
        let key = format!("{}/{message}", attempt.id());
        let body = Payload::from(artifact.clone()).encode();
        if body.len() > MAX_BYTES {
            return Err(NotKept::TooMuch);
        }
        for _ in 0..MAX_CONFLICTS {
            if let Some(kept) = self.store.load_row(tenant, AREA, &key).await? {
                return if kept.value == body {
                    Ok(Applied::Replayed)
                } else {
                    Err(NotKept::IdReused)
                };
            }
            // Nothing settles an attempt while its device waits for this answer, except a
            // revocation. One artifact more does no harm then.
            attempt.admits_output(device)?;
            let (mut rows, mut checks) = (Vec::new(), Vec::new());
            if let Some(blob) = blob(artifact) {
                let own = self.own(tenant, device, &blob).await;
                let (id, check) = own.map_err(|error| match error {
                    JoinError::Refused(unknown) => NotKept::Blob(unknown),
                    JoinError::Store(error) => NotKept::Store(error),
                })?;
                let name = names(id, Namer::Artifact(run));
                let there = self.store.load_row(tenant, &name.area, &name.key).await?;
                if there.is_none() {
                    rows.push(name);
                    checks.push(check);
                }
            }
            let count = self.store.load_row(tenant, COUNTS, run.as_str()).await?;
            let count = count.map(|count| count.revision);
            let number = count.map_or(1, |count| count + 1);
            if number > MAX_ARTIFACTS {
                return Err(NotKept::TooMuch);
            }
            rows.push(row(COUNTS, run.as_str().into(), count, String::new()));
            rows.push(RowChange {
                places: vec![Place {
                    index: BY_RUN.into(),
                    group: run.as_str().into(),
                    at: number,
                }],
                ..row(AREA, key.clone(), None, body.clone())
            });
            match write_rows(&*self.store, tenant, checks, rows).await {
                Err(StoreError::Conflict) => {}
                written => return Ok(written.map(|()| Applied::Committed)?),
            }
        }
        Err(StoreError::Conflict.into())
    }

    /// A blob that the device names, see [`Self::known`]. A digest alone gives no right to content:
    /// the device uploaded the blob, or it may read it.
    pub(super) async fn own(
        &self,
        tenant: &TenantId,
        device: &InstallationId,
        blob: &Reference<'_>,
    ) -> Result<(BlobId, RowCheck), JoinError<UnknownBlob>> {
        let (id, check) = self.known(tenant, blob).await?;
        let key = owner_key(device, id);
        let owned = self.store.load_row(tenant, OWNERS, &key).await?.is_some();
        if owned || self.readable(tenant, device, id).await?.is_some() {
            Ok((id, check))
        } else {
            Err(JoinError::Refused(UnknownBlob(blob.blob.to_owned())))
        }
    }

    /// What the agent of a run made, in the order of arrival, from the one after this number on.
    pub async fn artifacts(
        &self,
        tenant: &TenantId,
        run: &RunId,
        after: u64,
        limit: u32,
    ) -> Result<Vec<Made>, StoreError> {
        // No key is empty, so this is right before the next number.
        let after = (after.saturating_add(1), String::new());
        let places = self
            .store
            .places(tenant, AREA, BY_RUN, run.as_str(), Some(&after), limit);
        let mut all = Vec::new();
        for (number, key) in places.await? {
            let damaged = || StoreError::Backend(format!("damaged artifact {key}").into());
            let row = self.store.load_row(tenant, AREA, &key).await?;
            let row = row.ok_or_else(damaged)?;
            let (attempt, _) = key.rsplit_once('/').ok_or_else(damaged)?;
            let payload = Payload::decode(MessageType::TaskArtifact, &row.value);
            let Ok(Payload::TaskArtifact(artifact)) = payload else {
                return Err(damaged());
            };
            all.push(Made {
                number,
                attempt: AttemptId::new(attempt).map_err(|_| damaged())?,
                artifact: *artifact,
            });
        }
        Ok(all)
    }
}
