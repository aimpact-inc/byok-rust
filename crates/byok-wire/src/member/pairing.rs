//! The secret that a user carries from the client to the device, and the two MACs under it. They
//! authenticate both bundles past the Host, which sees the pairing code but never the secret.

use p256::elliptic_curve::rand_core::CryptoRng;
use serde_json::{Value, json};
use zeroize::Zeroizing;

use super::{MemberBundle, MemberError};
use crate::base64url::Base64;
use crate::canonical::canonical_bytes;
use crate::crypto::{Secret, mac, mac_matches};
use crate::v10::common::NonEmpty;
use crate::v10::sealed::SealedChainHead;

const DEVICE_DOMAIN: &[u8] = b"byok-pairing-device-mac-v1\n";
const CLIENT_DOMAIN: &[u8] = b"byok-pairing-client-mac-v1\n";

const BYTES: usize = 16;
const TEXT_BYTES: usize = 26;
const BASE32: &[u8; 32] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZ234567";

/// The 128-bit verification secret of one pairing. It is wiped on drop and prints nothing.
#[derive(Debug)]
pub struct PairingVerification(Secret<BYTES>);

impl PairingVerification {
    pub fn generate(rng: &mut impl CryptoRng) -> Self {
        let mut bytes = Zeroizing::new([0; BYTES]);
        rng.fill_bytes(bytes.as_mut_slice());
        Self(Secret::from(bytes))
    }

    /// `<pairing code>.<secret>`, which the client shows and the user gives to the device.
    pub fn to_input(&self, pairing_code: &NonEmpty) -> Zeroizing<String> {
        let code = pairing_code.as_str();
        let mut out = Zeroizing::new(String::with_capacity(code.len() + 1 + TEXT_BYTES));
        out.push_str(code);
        out.push('.');
        let mut buffer = 0_u32;
        let mut bits = 0;
        for byte in self.0.as_bytes() {
            buffer = buffer << 8 | u32::from(*byte);
            bits += 8;
            while bits >= 5 {
                bits -= 5;
                out.push(char::from(BASE32[(buffer >> bits & 31) as usize]));
            }
        }
        out.push(char::from(BASE32[(buffer << (5 - bits) & 31) as usize]));
        out
    }

    /// Splits the input at its last dot. Only the pairing code may go to the Host.
    pub fn from_input(text: &str) -> Result<(NonEmpty, Self), MemberError> {
        let (code, secret) = text.rsplit_once('.').ok_or(MemberError::PairingInput)?;
        let code = NonEmpty::new(code).map_err(|_| MemberError::PairingInput)?;
        let secret = decode(secret).ok_or(MemberError::PairingInput)?;
        Ok((code, Self(Secret::from(secret))))
    }

    /// What a device sends: its own bundle, bound to the tenant and the device id in it.
    pub fn device_mac(
        &self,
        tenant_id: &NonEmpty,
        device: &MemberBundle,
    ) -> Result<String, MemberError> {
        let device_id = device.device_id().ok_or(MemberError::PairingSide)?;
        let input = device_input(tenant_id, device_id, device);
        Ok(mac(&self.0, &[DEVICE_DOMAIN, &input]).to_string())
    }

    /// `device_id` is the one that the caller expects. Compares in constant time.
    pub fn verify_device_mac(
        &self,
        tenant_id: &NonEmpty,
        device_id: &str,
        device: &MemberBundle,
        mac: &str,
    ) -> bool {
        device.device_id() == Some(device_id)
            && self.verify(
                DEVICE_DOMAIN,
                &device_input(tenant_id, device_id, device),
                mac,
            )
    }

    /// What a client sends: its own bundle and the chain head after it added the device.
    pub fn client_mac(
        &self,
        client: &MemberBundle,
        head: &SealedChainHead,
    ) -> Result<String, MemberError> {
        if client.device_id().is_some() {
            return Err(MemberError::PairingSide);
        }
        Ok(mac(&self.0, &[CLIENT_DOMAIN, &client_input(client, head)]).to_string())
    }

    /// Compares in constant time.
    pub fn verify_client_mac(
        &self,
        client: &MemberBundle,
        head: &SealedChainHead,
        mac: &str,
    ) -> bool {
        client.device_id().is_none() && self.verify(CLIENT_DOMAIN, &client_input(client, head), mac)
    }

    fn verify(&self, domain: &[u8], input: &[u8], mac: &str) -> bool {
        Base64::decode(mac).is_some_and(|mac| mac_matches(&self.0, &[domain, input], &mac))
    }
}

fn device_input(tenant_id: &NonEmpty, device_id: &str, device: &MemberBundle) -> Vec<u8> {
    let input: Value = json!({
        "tenantId": tenant_id.as_str(),
        "deviceId": device_id,
        "member": device.to_value(),
    });
    canonical_bytes(&input)
}

fn client_input(client: &MemberBundle, head: &SealedChainHead) -> Vec<u8> {
    canonical_bytes(&json!({
        "member": client.to_value(),
        "chainHead": { "seq": head.seq.get(), "hash": head.hash.as_str() },
    }))
}

/// A person may type the text, so lower case is taken. The two unused bits must be zero.
fn decode(text: &str) -> Option<Zeroizing<[u8; BYTES]>> {
    if text.len() != TEXT_BYTES {
        return None;
    }
    let mut out = Zeroizing::new([0; BYTES]);
    let mut slots = out.iter_mut();
    let mut buffer = 0_u32;
    let mut bits = 0;
    for byte in text.bytes() {
        let value = match byte.to_ascii_uppercase() {
            letter @ b'A'..=b'Z' => letter - b'A',
            digit @ b'2'..=b'7' => digit - b'2' + 26,
            _ => return None,
        };
        buffer = (buffer & 0xff) << 5 | u32::from(value);
        bits += 5;
        if bits >= 8 {
            bits -= 8;
            *slots.next()? = (buffer >> bits) as u8;
        }
    }
    (buffer & 0b11 == 0).then_some(out)
}
