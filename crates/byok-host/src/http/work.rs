//! The work of an installation: what a run holds as an offer of wire v9, and back.

use super::App;
use super::answer::{Stop, internal};
use super::blobs::{Readers, UnknownBlob};
use byok_kernel::run::{Home, Retry, Submission};
use byok_kernel::{AgentId, AttemptId, InstallationId, RunId, TenantId};
use byok_store::runs::{RunError, Step, apply};
use byok_store::{Applied, StoreError};
use byok_wire::v9::offer::{HomeAccess, Offer};
use byok_wire::v9::{Checked, MessageType, Payload, PayloadError};

/// Not every offer can be one of a reader.
fn with_access(offer: Offer, access: Option<HomeAccess>) -> Result<Offer, PayloadError> {
    Ok(match offer {
        Offer::Plain(offer) => {
            let mut offer = offer.into_inner();
            offer.terms.home_access = access;
            Offer::Plain(Checked::new(offer)?)
        }
        Offer::Sealed(offer) => {
            let mut offer = offer.into_inner();
            offer.terms.home_access = access;
            Offer::Sealed(Checked::new(offer)?)
        }
    })
}

/// A request of a user for a device. All but the offer are the parts of a [`Submission`], whose
/// Agent is the one that the offer names.
#[derive(Clone, Debug)]
pub struct Work {
    pub run: RunId,
    pub installation: InstallationId,
    /// Its home access follows from `home`, whatever it was.
    pub offer: Offer,
    pub home: Home,
    pub wait: u64,
    pub retry: Retry,
}

impl App {
    /// Accepts work. Every attempt of the run offers the same content. The blobs that the offer names
    /// are in [`App::blobs`] already, and the commit of the run lets the device read them.
    pub async fn submit(
        &self,
        tenant: &TenantId,
        work: Work,
    ) -> Result<Applied, RunError<UnknownBlob>> {
        let Work {
            run,
            installation,
            offer,
            home,
            wait,
            retry,
        } = work;
        let access = match &home {
            Home::Writer => None,
            Home::Reader { .. } => Some(HomeAccess::MemoryReader),
        };
        let offer =
            with_access(offer, access).map_err(|error| StoreError::Backend(error.into()))?;
        let readers =
            Readers::new(self, tenant, &installation, &offer).map_err(RunError::JoinRefused)?;
        let submission = Submission {
            id: run,
            installation,
            agent: AgentId::new(offer.terms().agent_ref.agent_id.as_str())
                .map_err(|error| StoreError::Backend(error.into()))?,
            home,
            wait,
            retry,
        };
        let request = Payload::from(offer).encode();
        let now = self.environment.now();
        let step = Step::Submit(submission, request);
        apply(&*self.store, tenant, step, now, &readers).await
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
