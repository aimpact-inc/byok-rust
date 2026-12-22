//! The payload of every `task.*` message.

use super::MessageType;
use super::json::Json;
use super::lifecycle::{
    ApprovalResolved, Approve, Artifact, AwaitApproval, Cancel, Claim, Decline, Progress, Reject,
    Started, Steer, SteerRefused,
};
use super::offer::Offer;
use super::schema::{PayloadError, Rule, Wire};
use super::terminal::{Cancelled, Complete, Fail};

macro_rules! task_payloads {
    ($($variant:ident($payload:ty) = $message_type:ident;)+) => {
        /// A payload that passed every rule of its message type.
        #[derive(Clone, Debug, PartialEq)]
        pub enum TaskPayload {
            $($variant(Box<$payload>),)+
        }

        impl TaskPayload {
            pub fn message_type(&self) -> MessageType {
                match self { $(Self::$variant(_) => MessageType::$message_type,)+ }
            }

            /// `None` when `message_type` is not a `task.*` type.
            #[allow(clippy::wildcard_enum_match_arm)]
            pub(super) fn decode(
                message_type: MessageType,
                text: &str,
            ) -> Option<Result<Self, PayloadError>> {
                let json = || Json::parse(text).map_err(|error| Rule::Json(error.to_string()));
                let payload = match message_type {
                    $(MessageType::$message_type => json()
                        .map_err(PayloadError::from)
                        .and_then(Box::<$payload>::read)
                        .map(Self::$variant),)+
                    _ => return None,
                };
                Some(payload)
            }

            /// The bytes that a TypeScript sender makes of the same payload.
            pub fn encode(&self) -> String {
                match self { $(Self::$variant(payload) => payload.write(),)+ }.to_text()
            }
        }

        $(impl From<$payload> for TaskPayload {
            fn from(payload: $payload) -> Self {
                Self::$variant(Box::new(payload))
            }
        })+
    };
}

task_payloads! {
    Offer(Offer) = TaskOffer;
    Approve(Approve) = TaskApprove;
    Reject(Reject) = TaskReject;
    Cancel(Cancel) = TaskCancel;
    Steer(Steer) = TaskSteer;
    Claim(Claim) = TaskClaim;
    Started(Started) = TaskStarted;
    Decline(Decline) = TaskDecline;
    Progress(Progress) = TaskProgress;
    Artifact(Artifact) = TaskArtifact;
    AwaitApproval(AwaitApproval) = TaskAwaitApproval;
    Complete(Complete) = TaskComplete;
    Fail(Fail) = TaskFail;
    Cancelled(Cancelled) = TaskCancelled;
    ApprovalResolved(ApprovalResolved) = TaskApprovalResolved;
    SteerRefused(SteerRefused) = TaskSteerRefused;
}
