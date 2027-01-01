//! The work of an installation: what a run holds as an offer of wire v10, and back.

use super::Runs;
use byok_kernel::run::{Home, Retry, Submission};
use byok_kernel::{AgentId, AttemptId, InstallationId, RunId, TenantId};
use byok_store::StoreError;
use byok_wire::v10::offer::{HomeAccess, Offer};
use byok_wire::v10::{Checked, MessageType, Payload, PayloadError};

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
///
/// A task-bound sealed offer ([`Offer::Sealed`] with `sealed.is_some()` and
/// `routine_ref.is_none()`) must seal its input for the first attempt's id
/// (`AttemptId::of_run(&run, 1)`), and `retry.delays` must be empty. The Host holds no key to
/// reseal it for a later attempt; a product that wants to try again must seal a new offer and
/// submit a new run.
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

/// A new run, ready for the store.
pub(super) struct Ready {
    pub submission: Submission,
    pub request: String,
    /// What `request` says.
    pub offer: Offer,
}

/// Why a [`Work`] cannot be turned into a [`Ready`] run.
pub(super) enum ReadyError {
    SealedRetry,
    Store(StoreError),
}

impl Work {
    pub(super) fn ready(self) -> Result<Ready, ReadyError> {
        let access = match &self.home {
            Home::Writer => None,
            Home::Reader { .. } => Some(HomeAccess::MemoryReader),
        };
        let offer = with_access(self.offer, access)
            .map_err(|error| ReadyError::Store(StoreError::Backend(error.into())))?;
        if !self.retry.delays.is_empty()
            && matches!(
                &offer,
                Offer::Sealed(sealed) if sealed.sealed.is_some() && sealed.routine_ref.is_none()
            )
        {
            return Err(ReadyError::SealedRetry);
        }
        let agent = AgentId::new(offer.terms().agent_ref.agent_id.as_str())
            .map_err(|error| ReadyError::Store(StoreError::Backend(error.into())))?;
        Ok(Ready {
            submission: Submission {
                id: self.run,
                installation: self.installation,
                agent,
                home: self.home,
                wait: self.wait,
                retry: self.retry,
            },
            request: Payload::from(offer.clone()).encode(),
            offer,
        })
    }
}

impl Runs {
    /// What was offered as this attempt. `None` when there is no such attempt, or when the run ended
    /// so long ago that [`Runs::clean`] removed it.
    pub async fn offer(
        &self,
        tenant: &TenantId,
        attempt: &AttemptId,
    ) -> Result<Option<Offer>, StoreError> {
        let attempt = self.store.load(tenant, attempt).await?;
        let Some(run) = attempt.as_ref().and_then(|attempt| attempt.value.run()) else {
            return Ok(None);
        };
        let Some(request) = self.store.request(tenant, run).await? else {
            let run = self.store.load_run(tenant, run).await?;
            return if run.is_some_and(|run| run.forgotten().is_some()) {
                Ok(None)
            } else {
                Err(StoreError::Backend("an attempt has no stored offer".into()))
            };
        };
        match Payload::decode(MessageType::TaskOffer, &request) {
            Ok(Payload::TaskOffer(offer)) => Ok(Some(*offer)),
            Ok(_) => Err(StoreError::Backend(
                "a stored request is not an offer".into(),
            )),
            Err(error) => Err(StoreError::Backend(error.into())),
        }
    }
}
