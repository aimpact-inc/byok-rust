//! The work of an installation: what a run holds as an offer of wire v9, and back.

use super::App;
use super::answer::{Stop, internal};
use byok_kernel::run::{Retry, Submission};
use byok_kernel::{AgentId, AttemptId, InstallationId, RunId, TenantId};
use byok_store::runs::RunError;
use byok_store::{Applied, StoreError};
use byok_wire::v9::offer::Offer;
use byok_wire::v9::{MessageType, Payload};

impl App {
    /// Accepts a request of a user for a device. Every attempt of the run offers the same content,
    /// and the queue is the one of the Agent that the offer names. `wait` and `retry` are the ones
    /// of [`Submission`].
    pub async fn submit(
        &self,
        tenant: &TenantId,
        run: RunId,
        installation: InstallationId,
        offer: Offer,
        wait: u64,
        retry: Retry,
    ) -> Result<Applied, RunError> {
        let submission = Submission {
            id: run,
            installation,
            agent: AgentId::new(offer.terms().agent_ref.agent_id.as_str())
                .map_err(|error| StoreError::Backend(error.into()))?,
            wait,
            retry,
        };
        let request = Payload::from(offer).encode();
        let now = self.environment.now();
        self.runs().submit(tenant, submission, request, now).await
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
