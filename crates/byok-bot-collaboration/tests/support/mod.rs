//! An offer of a product.

use byok_wire::v9::offer::Offer;
use byok_wire::v9::{MessageType, Payload};
use serde_json::json;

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
