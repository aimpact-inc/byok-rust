//! An offer of a product, and a store of blobs that it does not need.
#![allow(dead_code)] // Each test binary uses its own part.

use async_trait::async_trait;
use byok_bot_collaboration::store::Bots;
use byok_host::runs::{Home, Runs};
use byok_kernel::TenantId;
use byok_store::SqliteStore;
use byok_store::blobs::{BlobError, BlobId, BlobStore, Stage, Unchecked, Version};
use byok_wire::v10::http::{HomeProjectionCompletion, HomeProjectionOutcome};
use byok_wire::v10::offer::Offer;
use byok_wire::v10::{MessageType, Payload};
use serde_json::{Value, json};
use std::sync::Arc;

pub fn offer(instruction: &str, model: &str, policy: &str) -> Offer {
    let limit = json!(1024);
    let offer = json!({
        "instruction": instruction,
        "agentRef": {"agentId": "bot", "profileRevision": "1"},
        "session": {"mode": "fresh"},
        "target": {
            "lane": "harness",
            "harnessId": "codex",
            "selection": {"mode": "subscription", "modelId": model},
        },
        "egressPolicy": {
            "policyRevision": policy,
            "activity": {"delivery": "latest-value", "maxCoalesceMs": limit, "maxEventBytes": limit},
            "reliable": {
                "maxPendingEventsPerAgent": limit,
                "maxPendingBytesPerAgent": limit,
                "maxPendingBytesPerTenant": limit,
            },
            "transfers": {
                "workspace": "disabled", "transcript": "disabled", "artifact": "disabled",
            },
        },
    });
    let offer = Payload::decode(MessageType::TaskOffer, &offer.to_string()).unwrap();
    let Payload::TaskOffer(offer) = offer else {
        panic!()
    };
    *offer
}

/// A Bot whose runs end without a word to it.
pub fn bots(store: Arc<SqliteStore>) -> Bots {
    Bots::new(Runs::alone(store, Arc::new(NoBlobs)))
}

/// No offer of these tests names a blob.
pub struct NoBlobs;

#[async_trait]
impl BlobStore for NoBlobs {
    async fn stage(&self, _: &TenantId, _: BlobId, _: u64) -> Result<Box<dyn Stage>, BlobError> {
        unreachable!()
    }

    async fn version(&self, _: &TenantId, _: BlobId) -> Result<Option<Version>, BlobError> {
        unreachable!()
    }

    async fn remove(&self, _: &TenantId, _: BlobId, _: Version) -> Result<(), BlobError> {
        unreachable!()
    }

    async fn size(&self, _: &TenantId, _: BlobId) -> Result<Option<u64>, BlobError> {
        unreachable!()
    }

    async fn load(
        &self,
        _: &TenantId,
        _: BlobId,
        _: u64,
        _: usize,
    ) -> Result<Option<Unchecked>, BlobError> {
        unreachable!()
    }
}

/// What a device says about the introduction of a Bot.
pub fn answer(
    home: &Home,
    tenant: &TenantId,
    outcome: HomeProjectionOutcome,
) -> HomeProjectionCompletion {
    let asked = home.message(tenant).unwrap();
    HomeProjectionCompletion {
        request_id: asked.request_id,
        agent_ref: asked.agent_ref,
        projection_hash: asked.projection_hash,
        outcome,
    }
}

/// How a device says that a run had this introduction.
pub fn had(home: &Home, tenant: &TenantId) -> Value {
    let asked = home.message(tenant).unwrap();
    json!({
        "profileRevision": asked.agent_ref.profile_revision.as_str(),
        "projectionHash": asked.projection_hash.as_str(),
    })
}
