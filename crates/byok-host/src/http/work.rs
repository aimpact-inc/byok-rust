//! The work of an installation: what a run holds as an offer of wire v9, and back.

use super::App;
use super::answer::{Stop, internal};
use super::blobs::Readers;
use byok_kernel::run::{Retry, Submission};
use byok_kernel::{AgentId, AttemptId, InstallationId, RunId, TenantId};
use byok_store::blobs::BlobError;
use byok_store::runs::{RunError, Step, apply};
use byok_store::{Applied, StoreError};
use byok_wire::v9::offer::Offer;
use byok_wire::v9::{MessageType, Payload};

#[derive(Debug, thiserror::Error)]
pub enum SubmitError {
    /// The id is not the digest, the tenant has no such blob, or it has another size.
    #[error("the offer names the blob {0:?}, which the tenant does not have like this")]
    Blob(String),
    #[error(transparent)]
    Blobs(#[from] BlobError),
    #[error(transparent)]
    Run(#[from] RunError),
}

impl App {
    /// Accepts a request of a user for a device. Every attempt of the run offers the same content,
    /// and the queue is the one of the Agent that the offer names. `wait` and `retry` are the ones
    /// of [`Submission`]. The blobs that the offer names are in [`App::blobs`] already, and from the
    /// same commit on the device may read them.
    pub async fn submit(
        &self,
        tenant: &TenantId,
        run: RunId,
        installation: InstallationId,
        offer: Offer,
        wait: u64,
        retry: Retry,
    ) -> Result<Applied, SubmitError> {
        let blobs = self.blobs_of(tenant, &offer).await?;
        let readers = Readers {
            store: self.store.clone(),
            tenant: tenant.clone(),
            device: installation.clone(),
            blobs: blobs.map_err(SubmitError::Blob)?,
        };
        let submission = Submission {
            id: run,
            installation,
            agent: AgentId::new(offer.terms().agent_ref.agent_id.as_str())
                .map_err(|error| RunError::Store(StoreError::Backend(error.into())))?,
            wait,
            retry,
        };
        let request = Payload::from(offer).encode();
        let now = self.environment.now();
        let step = Step::Submit(submission, request);
        Ok(apply(&*self.store, tenant, step, now, &readers).await?)
    }

    /// What was offered as this attempt.
    pub(super) async fn offer(
        &self,
        tenant: &TenantId,
        attempt: &AttemptId,
    ) -> Result<Offer, Stop> {
        let request = self.runs().request(tenant, attempt).await;
        let request = request
            .map_err(internal)?
            .ok_or_else(|| internal("an attempt has no stored request"))?;
        let payload = Payload::decode(MessageType::TaskOffer, &request).map_err(internal)?;
        let Payload::TaskOffer(offer) = payload else {
            return Err(internal("a stored request is not an offer"));
        };
        Ok(*offer)
    }
}
