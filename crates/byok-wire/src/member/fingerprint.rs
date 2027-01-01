//! The number two people compare to approve a member without trusting the Host.

use serde_json::json;

use super::{MemberError, MemberId};
use crate::canonical::canonical_bytes;
use crate::crypto::sha256;
use crate::hpke::P256PublicKey;
use crate::typed::public_jwk;
use crate::v10::common::NonEmpty;

const DOMAIN: &[u8] = b"byok-member-fingerprint-v1\n";
const GROUPS: usize = 5;
const GROUP_BYTES: usize = 5;

/// 50 digits for two members of one tenant. Both sides get the same text in any order.
pub fn approval_code(
    tenant_id: &NonEmpty,
    first: &P256PublicKey,
    second: &P256PublicKey,
) -> Result<String, MemberError> {
    let mut keys = [first, second].map(|key| (MemberId::of(key), key));
    if keys[0].0 == keys[1].0 {
        return Err(MemberError::SameMember);
    }
    keys.sort_by(|(first, _), (second, _)| first.cmp(second));
    Ok(keys
        .iter()
        .flat_map(|(_, key)| groups(tenant_id, key))
        .collect::<Vec<_>>()
        .join(" "))
}

fn groups(tenant_id: &NonEmpty, signing_key: &P256PublicKey) -> Vec<String> {
    let (x, y) = public_jwk::coordinates(signing_key);
    let identity = canonical_bytes(&json!({
        "v": 1,
        "tenantId": tenant_id.as_str(),
        "signingKey": { "x": x, "y": y },
    }));
    sha256(&[DOMAIN, &identity])
        .as_chunks::<GROUP_BYTES>()
        .0
        .iter()
        .take(GROUPS)
        .map(|group| {
            let value = group
                .iter()
                .fold(0_u64, |value, byte| value << 8 | u64::from(*byte));
            format!("{:05}", value % 100_000)
        })
        .collect()
}
