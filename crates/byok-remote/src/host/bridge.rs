//! What a product decides about the calls and events of a paired phone.

use std::future::Future;
use std::pin::Pin;

use byok_wire::direct_channel::PhoneId;
use serde_json::Value;

/// Whether a call changes something.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Access {
    Read,
    /// Runs one at a time for each phone, and never after the phone is revoked.
    Write,
}

/// JSON that the product has decided to show to a phone.
///
/// It is a type of its own so that the raw result of a host call does not compile where the
/// projection for the phone belongs.
#[derive(Clone, Debug, PartialEq)]
pub struct ForPhone(pub Value);

/// A call that the product lets the phone make.
pub struct AdmittedCall {
    pub access: Access,
    /// Not polled before the pairing is checked again, and for [`Access::Write`] not before the call
    /// holds the critical section of the phone. Its output goes to the phone as it is.
    pub run: Pin<Box<dyn Future<Output = ForPhone> + Send>>,
}

impl std::fmt::Debug for AdmittedCall {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AdmittedCall")
            .field("access", &self.access)
            .finish_non_exhaustive()
    }
}

/// The boundary between a product and its paired phones. The transport knows no method name.
///
/// Neither method has a default: a product that forgets its list of methods or the projection of its
/// events must not build.
pub trait PhoneBridge: Send + Sync + 'static {
    /// Decides on one call of an authenticated phone. The error is the answer to a call that is
    /// refused. This only parses and decides: everything with an effect belongs in
    /// [`AdmittedCall::run`].
    fn admit(
        &self,
        phone_id: &PhoneId,
        method: &str,
        params: Value,
    ) -> Result<AdmittedCall, ForPhone>;

    /// What a phone sees of a host event. `None` keeps the event from it.
    fn event(&self, event: &Value) -> Option<ForPhone>;
}
