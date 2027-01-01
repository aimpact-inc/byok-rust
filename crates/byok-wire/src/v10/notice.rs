//! The notices from the server. A notice names what waits, and the installation fetches it under
//! its own authentication, so a mailbox row never holds the content.

use super::common::{HomeAgentRef, Uuid};
use super::format::length;
use super::schema::{Positive, record, text};

text! {
    ScopeId = |text| length(text, 1, 512);
}

record! {
    /// server -> installation: a provider provisioning request waits.
    strict ProvisioningAvailable {
        request_id: Uuid = "requestId",
    }
}

record! {
    /// server -> installation: an Agent memory intent waits.
    strict MemoryIntentAvailable {
        intent_id: Uuid = "intentId",
        agent_ref: HomeAgentRef = "agentRef",
    }
}

record! {
    /// server -> installation: a scope key package waits.
    strict KeyPackageAvailable {
        scope_id: ScopeId = "scopeId",
        epoch: Positive = "epoch",
    }
}
