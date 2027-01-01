//! What both sides know without the sealed bytes: who writes what to whom. The associated data
//! covers it, so the Host cannot move a content to another place.

use std::collections::BTreeMap;

use serde_json::{Map, Value, json};

use crate::canonical::canonical_json;
use crate::proof::AgentRef;
use crate::scalar::MAX_SAFE_INTEGER;
use crate::v10::common::{NonEmpty, UtcMilliseconds};
use crate::v10::sealed::SealedCategory;

const ROUTINE_TEMPLATE: &str = "routine.template";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SealedDirection {
    ServerToDaemon,
    DaemonToServer,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum IdentityValue {
    Text(NonEmpty),
    /// At most `Number.MAX_SAFE_INTEGER`.
    Number(u64),
}

/// Who may open the content.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Target {
    Device(NonEmpty),
    /// A template names no device, because the coordinator chooses one for each run. It expires.
    RoutineTemplate {
        not_after: UtcMilliseconds,
    },
}

/// The receiver fills this from its own state and the plain fields around the sealed member.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Binding {
    pub tenant_id: NonEmpty,
    /// The message type, such as `task.offer`, or `routine.template`.
    pub family: String,
    pub direction: SealedDirection,
    /// The fields that name this one write, such as `taskId`.
    pub identity: BTreeMap<String, IdentityValue>,
    pub target: Target,
    pub agent_ref: Option<AgentRef>,
    /// Every category that the task seals, in canonical order without repetition.
    pub categories: Vec<SealedCategory>,
}

impl Binding {
    pub(super) fn is_valid(&self) -> bool {
        let template = matches!(self.target, Target::RoutineTemplate { .. });
        is_family(&self.family)
            && !self.identity.is_empty()
            && self.identity.iter().all(|(field, value)| {
                is_identity_field(field)
                    && !matches!(value, IdentityValue::Number(number) if *number > MAX_SAFE_INTEGER)
            })
            && (self.family == ROUTINE_TEMPLATE) == template
            && self.agent_ref.as_ref().is_none_or(|agent| {
                !agent.agent_id.is_empty() && !agent.profile_revision.is_empty()
            })
            && is_category_list(&self.categories)
    }

    fn identity_value(&self) -> Value {
        let value = |value: &IdentityValue| match value {
            IdentityValue::Text(text) => json!(text.as_str()),
            IdentityValue::Number(number) => json!(number),
        };
        Value::Object(
            self.identity
                .iter()
                .map(|(field, item)| (field.clone(), value(item)))
                .collect(),
        )
    }

    /// The identity as the content MAC covers it. The binding was checked.
    pub(super) fn identity_json(&self) -> String {
        canonical_json(&self.identity_value()).expect("text and safe integers")
    }

    /// Adds the members of the associated data that this type owns.
    pub(super) fn put(&self, aad: &mut Map<String, Value>) {
        let (device_id, not_after) = match &self.target {
            Target::Device(device) => (json!(device.as_str()), Value::Null),
            Target::RoutineTemplate { not_after } => (Value::Null, json!(not_after.as_str())),
        };
        let direction = match self.direction {
            SealedDirection::ServerToDaemon => "server-to-daemon",
            SealedDirection::DaemonToServer => "daemon-to-server",
        };
        let agent_ref = self.agent_ref.as_ref().map(
            |agent| json!({ "agentId": agent.agent_id, "profileRevision": agent.profile_revision }),
        );
        let categories: Vec<_> = self.categories.iter().map(|item| item.as_str()).collect();
        for (name, value) in [
            ("tenantId", json!(self.tenant_id.as_str())),
            ("family", json!(self.family)),
            ("direction", json!(direction)),
            ("identity", self.identity_value()),
            ("deviceId", device_id),
            ("agentRef", json!(agent_ref)),
            ("categories", json!(categories)),
            ("notAfter", not_after),
        ] {
            aad.insert(name.to_owned(), value);
        }
    }
}

/// Lowercase words joined by dots, at least two. The content MAC puts a family between line
/// feeds, so no family may hold one.
fn is_family(text: &str) -> bool {
    text.contains('.')
        && text.split('.').all(|word| {
            word.starts_with(|first: char| first.is_ascii_lowercase())
                && word
                    .bytes()
                    .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_')
        })
}

fn is_identity_field(text: &str) -> bool {
    text.starts_with(|first: char| first.is_ascii_lowercase())
        && text.bytes().all(|byte| byte.is_ascii_alphanumeric())
}

/// At least one category, in canonical order without repetition, so a list has one form.
pub(crate) fn is_category_list(categories: &[SealedCategory]) -> bool {
    !categories.is_empty()
        && categories
            .windows(2)
            .all(|pair| (pair[0] as u8) < (pair[1] as u8))
}
