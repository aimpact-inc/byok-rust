//! The gateway of the device with one tool, and one grant for it.

#![allow(clippy::unwrap_used)]

use async_trait::async_trait;
use byok_device::gateway::{Definition, Grant, GrantHolder, Listed, Permission, Tools};
use byok_runtime::ToolCall;
use serde_json::json;
use serde_json::value::to_raw_value;
use std::sync::Mutex;

pub const ANSWER: &str = "the gateway says 4711";
pub const REFUSAL: &str = "not permitted: the user said no";

pub struct Ask;

#[async_trait]
impl Tools for Ask {
    fn listed(&self) -> Listed {
        let ask = Definition {
            name: "ask".into(),
            description: "Asks the host".into(),
            input_schema: to_raw_value(&json!({"type": "object", "properties": {}})).unwrap(),
            only_reads: false,
            for_read_only: false,
            is_harmless: false,
        };
        Listed::new("host", vec![ask])
    }

    async fn call(&self, tool: &str, _: &str) -> Result<String, String> {
        assert_eq!(tool, "ask");
        Ok(ANSWER.into())
    }
}

/// `None` refuses.
pub struct OneGrant(pub Mutex<Option<(GrantHolder, Grant)>>);

impl OneGrant {
    pub fn new() -> Self {
        Self(Mutex::new(Some(Grant::new())))
    }

    pub fn revoke(&self) {
        *self.0.lock().unwrap() = None;
    }
}

#[async_trait]
impl Permission for OneGrant {
    async fn ask(&self, call: &ToolCall) -> Result<Grant, String> {
        assert_eq!(call.name, "mcp__host__ask");
        let held = self.0.lock().unwrap();
        let grant = held.as_ref().map(|(_, grant)| grant.clone());
        grant.ok_or_else(|| "the user said no".into())
    }
}
