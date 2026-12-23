//! The payload of every message type.

use super::MessageType;
use super::agent::{
    ContentReadRequest, ContentReceipt, EgressAck, EgressReliable, HomeProjectionPush,
    MessageDisposition, MessageDraft, MessagePublish,
};
use super::conn::Hello;
use super::input_preparation::InputPreparation;
use super::json::Json;
use super::lifecycle::{
    ApprovalResolved, Approve, Artifact, AwaitApproval, Cancel, Claim, Decline, Progress, Reject,
    Started, Steer, SteerRefused,
};
use super::notice::{KeyPackageAvailable, MemoryIntentAvailable, ProvisioningAvailable};
use super::offer::Offer;
use super::schema::{Checked, PayloadError, Rule, Wire};
use super::terminal::{Cancelled, Complete, Fail};

macro_rules! payloads {
    ($($message_type:ident($payload:ty),)+) => {
        /// A payload that passed every rule of its message type.
        #[derive(Clone, Debug, PartialEq)]
        pub enum Payload {
            $($message_type(Box<$payload>),)+
        }

        impl Payload {
            pub fn message_type(&self) -> MessageType {
                match self { $(Self::$message_type(_) => MessageType::$message_type,)+ }
            }

            /// Reads a payload that was stored without its frame.
            pub fn decode(message_type: MessageType, text: &str) -> Result<Self, PayloadError> {
                let json = Json::parse(text).map_err(|error| Rule::Json(error.to_string()))?;
                Self::from_json(message_type, json)
            }

            pub(super) fn from_json(
                message_type: MessageType,
                json: Json,
            ) -> Result<Self, PayloadError> {
                match message_type {
                    $(MessageType::$message_type => {
                        Box::<$payload>::read(json).map(Self::$message_type)
                    })+
                }
            }

            /// The bytes that a TypeScript sender makes of the same payload.
            pub fn encode(&self) -> String {
                self.to_json().to_text()
            }

            pub(super) fn to_json(&self) -> Json {
                match self { $(Self::$message_type(payload) => payload.write(),)+ }
            }
        }

        $(impl From<$payload> for Payload {
            fn from(payload: $payload) -> Self {
                Self::$message_type(Box::new(payload))
            }
        })+
    };
}

payloads! {
    ConnHello(Hello),
    TaskOffer(Offer),
    AgentEgressAck(EgressAck),
    AgentMessageDisposition(MessageDisposition),
    AgentContentRead(ContentReadRequest),
    AgentHomeProjection(HomeProjectionPush),
    AgentInputPreparation(InputPreparation),
    ProviderProvisioningAvailable(ProvisioningAvailable),
    AgentMemoryIntentAvailable(MemoryIntentAvailable),
    TaskApprove(Approve),
    TaskReject(Reject),
    TaskCancel(Cancel),
    TaskSteer(Steer),
    E2eeKeyPackageAvailable(KeyPackageAvailable),
    TaskClaim(Claim),
    TaskStarted(Started),
    TaskDecline(Decline),
    TaskProgress(Progress),
    TaskArtifact(Artifact),
    TaskAwaitApproval(AwaitApproval),
    TaskComplete(Complete),
    TaskFail(Fail),
    TaskCancelled(Cancelled),
    TaskApprovalResolved(ApprovalResolved),
    TaskSteerRefused(SteerRefused),
    AgentEgressReliable(EgressReliable),
    AgentMessageDraft(MessageDraft),
    AgentMessagePublish(MessagePublish),
    AgentContentReceipt(Checked<ContentReceipt>),
}
