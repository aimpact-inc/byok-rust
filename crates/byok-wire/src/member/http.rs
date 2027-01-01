//! The HTTP bodies around the member data that a Host keeps, `e2ee-member.ts` of the TypeScript
//! protocol.
//!
//! A Host checks shapes only and verifies no chain: a member trusts nothing that the Host says, so
//! a check there would protect nobody.

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};

use super::MemberBundle;
use crate::base64url::Base64;
use crate::canonical::canonical_json;
use crate::object;
use crate::typed::{positive, text};
use crate::v10::Positive;
use crate::v10::common::ContentHash;
use crate::v10::sealed::SealedChainHead;

pub const MEMBER_KEY_PATH: &str = "/byok/e2ee/member-key";
pub const CHAIN_PATH: &str = "/byok/e2ee/chain";
pub const KEY_PACKAGES_PATH: &str = "/byok/e2ee/key-packages";
pub const PAIRING_MAC_PATH: &str = "/byok/e2ee/pairing-mac";

/// The operation in the device proof of each write. Its resource is the path.
pub const REGISTER_OPERATION: &str = "e2ee-member-key.register";
pub const APPEND_OPERATION: &str = "e2ee-member-chain.append";
pub const PUT_OPERATION: &str = "e2ee-scope-key-package.put";

pub const MAX_APPENDED_ENTRIES: usize = 64;
pub const MAX_READ_ENTRIES: usize = 256;
pub const MAX_PUT_PACKAGES: usize = 256;
/// In one page of the packages of a device.
pub const MAX_READ_PACKAGES: usize = 16;

/// How long both sides keep what belongs to one pairing.
pub const PAIRING_MS: u64 = 10 * 60_000;

/// The Host names a scope by at most 512 UTF-16 code units.
pub fn is_scope_id(text: &str) -> bool {
    (1..=512).contains(&text.encode_utf16().count())
}

fn bundle(member: Map<String, Value>, of_device: bool) -> Option<MemberBundle> {
    let member = MemberBundle::from_value(Value::Object(member)).ok()?;
    (member.device_id().is_some() == of_device).then_some(member)
}

/// What a device sends after its pairing: its first bundle and the MAC over it.
#[derive(Clone, Debug, PartialEq)]
pub struct Registration {
    pub member: MemberBundle,
    pub mac: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RegistrationBody {
    member: Map<String, Value>,
    mac: Base64<32>,
}

impl Registration {
    /// `None` for anything but the registration of a device.
    pub fn from_json(text: &str) -> Option<Self> {
        let body: RegistrationBody = object::from_str(text).ok()?;
        Some(Self {
            member: bundle(body.member, true)?,
            mac: body.mac.to_string(),
        })
    }

    pub fn to_json(&self) -> String {
        json!({ "member": self.member.to_value(), "mac": self.mac }).to_string()
    }
}

/// What the client sends back through the Host after it added the device.
#[derive(Clone, Debug, PartialEq)]
pub struct ClientRelay {
    pub client: MemberBundle,
    /// The chain head at the `add` of the device.
    pub head: SealedChainHead,
    pub mac: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct RelayBody {
    mac: Base64<32>,
    member: Map<String, Value>,
    #[serde(deserialize_with = "object::object")]
    chain_head: Head,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Head {
    #[serde(with = "positive")]
    seq: Positive,
    #[serde(with = "text")]
    hash: ContentHash,
}

impl ClientRelay {
    /// `None` for anything but the answer of a client.
    pub fn from_json(text: &str) -> Option<Self> {
        let body: RelayBody = object::from_str(text).ok()?;
        let Head { seq, hash } = body.chain_head;
        Some(Self {
            client: bundle(body.member, false)?,
            head: SealedChainHead { seq, hash },
            mac: body.mac.to_string(),
        })
    }

    pub fn to_json(&self) -> String {
        let head = Head {
            seq: self.head.seq,
            hash: self.head.hash.clone(),
        };
        json!({ "mac": self.mac, "member": self.client.to_value(), "chainHead": head }).to_string()
    }
}

/// The one list of a body, as the canonical JSON text of each item. `None` when there is another
/// member, or when the list is not there.
pub fn read_list(body: &str, field: &str) -> Option<Vec<String>> {
    let mut body: Map<String, Value> = serde_json::from_str(body).ok()?;
    let list = body.remove(field).filter(|_| body.is_empty())?;
    let Value::Array(items) = list else {
        return None;
    };
    items.iter().map(|item| canonical_json(item).ok()).collect()
}

/// The body that [`read_list`] reads. Every item is a JSON text.
pub fn write_list(field: &str, items: &[String]) -> String {
    format!("{{\"{field}\":[{}]}}", items.join(","))
}
