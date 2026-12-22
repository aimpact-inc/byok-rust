//! Section 4 of the specification: the QR code, the sealed request and the signed confirmation.

use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use p256::elliptic_curve::rand_core::CryptoRng;
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, percent_decode_str, utf8_percent_encode};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use url::Url;
use zeroize::Zeroizing;

use super::crypto::{
    Cipher, Kdf, Secret, TAG_BYTES, length_prefix, sha256, sign, signature_matches,
};
use super::framing::{pad, unpad};
use super::keys::{HostIdentity, HostKeyId, HostKeys, PhoneId, PhoneKeys};
use super::wire::{
    Base64, Ciphertext, Message, Millis, PairingConfirmation, PairingIdentity, PairingReceipt,
    PairingRequest, Suite, TrustMode, V1, has_forbidden_key,
};
use super::{Error, SUITE, TRUST_MODE, VERSION};
use crate::hpke::{P256PrivateKey, P256PublicKey};
use crate::object;

/// How far the clocks of a phone and a host may be apart during pairing.
pub const MAX_CLOCK_SKEW_MS: u64 = 300_000;

const URI_PREFIX: &str = "byok-remote://v1/pair?";
/// 16 bytes as base64url without padding.
const SECRET_TEXT_BYTES: usize = 22;
const MAX_CONTENT_BYTES: usize = 16 * 1024;
const REQUEST_CIPHERTEXT_BYTES: std::ops::RangeInclusive<usize> =
    256 + TAG_BYTES..=MAX_CONTENT_BYTES + 1024;
const MAX_URL_UNITS: usize = 1024;
const MAX_LABEL_CHARS: usize = 128;
const MAX_LABEL_BYTES: usize = 256;

const POP_DOMAIN: &[u8] = b"byok-direct-pair-pop-v1\n";
const CONFIRM_AAD_DOMAIN: &[u8] = b"byok-direct-pair-confirm-aad-v1\n";
const CONFIRM_SIG_DOMAIN: &[u8] = b"byok-direct-pair-confirm-sig-v1\n";

/// What `encodeURIComponent` leaves as it is.
const URI_COMPONENT: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'_')
    .remove(b'.')
    .remove(b'!')
    .remove(b'~')
    .remove(b'*')
    .remove(b'\'')
    .remove(b'(')
    .remove(b')');

/// `\s` of JavaScript, which has the byte order mark and lacks U+0085.
fn is_js_whitespace(char: char) -> bool {
    (char.is_whitespace() && char != '\u{85}') || char == '\u{feff}'
}

/// Both sides must bind the same text, so the WHATWG form without a trailing slash is used.
fn normalize_url(raw: &str) -> Result<String, Error> {
    if raw.encode_utf16().count() > MAX_URL_UNITS
        || raw
            .chars()
            .any(|char| char.is_ascii_control() || is_js_whitespace(char))
    {
        return Err(Error::PairingInvalid);
    }
    let url = Url::parse(raw).map_err(|_| Error::PairingInvalid)?;
    let extra = [
        Some(url.username()),
        url.password(),
        url.query(),
        url.fragment(),
    ];
    if url.scheme() != "https" || extra.into_iter().flatten().any(|part| !part.is_empty()) {
        return Err(Error::PairingInvalid);
    }
    let path = url.path().trim_end_matches('/');
    Ok(format!("{}{path}", url.origin().ascii_serialization()))
}

fn normalize_label(raw: &str) -> Result<&str, Error> {
    let label = raw.trim_matches(is_js_whitespace);
    if label.is_empty()
        || label.chars().count() > MAX_LABEL_CHARS
        || label.len() > MAX_LABEL_BYTES
        || label.contains(|char: char| char.is_ascii_control())
    {
        return Err(Error::PairingInvalid);
    }
    Ok(label)
}

/// The single-use secret in a QR code. The host stores it until the code is used or expires.
#[derive(Clone, Debug)]
pub struct PairingSecret(Secret<16>);

impl PairingSecret {
    pub fn generate(rng: &mut impl CryptoRng) -> Self {
        let mut bytes = Zeroizing::new([0; 16]);
        rng.fill_bytes(bytes.as_mut_slice());
        Self::from_bytes(*bytes)
    }

    pub fn from_bytes(bytes: [u8; 16]) -> Self {
        Self(Secret::new(bytes))
    }

    pub fn as_bytes(&self) -> &[u8; 16] {
        self.0.as_bytes()
    }
}

/// The content of the QR code that a host shows.
#[derive(Clone, Debug)]
pub struct QrPayload {
    host_url: String,
    host: HostIdentity,
    secret: PairingSecret,
}

impl QrPayload {
    pub fn new(host_url: &str, host: HostIdentity, secret: PairingSecret) -> Result<Self, Error> {
        Ok(Self {
            host_url: normalize_url(host_url)?,
            host,
            secret,
        })
    }

    pub fn host_url(&self) -> &str {
        &self.host_url
    }

    pub fn host(&self) -> &HostIdentity {
        &self.host
    }

    /// The text of the code. It contains the pairing secret.
    pub fn to_uri(&self) -> Zeroizing<String> {
        let public = format!(
            "{URI_PREFIX}t={TRUST_MODE}&u={}&s={}&k={}&id={}&p=",
            utf8_percent_encode(&self.host_url, URI_COMPONENT),
            Base64(self.host.signing_key().to_bytes()),
            Base64(self.host.kem_key().to_bytes()),
            self.host.id(),
        );
        let mut secret = Zeroizing::new([0; SECRET_TEXT_BYTES]);
        URL_SAFE_NO_PAD
            .encode_slice(self.secret.as_bytes(), secret.as_mut_slice())
            .expect("the buffer has the length of the text");
        // The full size at once: a string that grows leaves its old memory behind.
        let mut uri = Zeroizing::new(String::with_capacity(public.len() + secret.len()));
        uri.push_str(&public);
        uri.extend(secret.iter().copied().map(char::from));
        uri
    }

    pub fn decode(uri: &str) -> Result<Self, Error> {
        let query = uri.strip_prefix(URI_PREFIX).ok_or(Error::PairingInvalid)?;
        if query
            .contains(|char: char| char == '#' || char.is_ascii_control() || is_js_whitespace(char))
        {
            return Err(Error::PairingInvalid);
        }
        let mut fields: [Option<Zeroizing<String>>; 6] = Default::default();
        for part in query.split('&') {
            let (key, value) = part.split_once('=').ok_or(Error::PairingInvalid)?;
            let field = ["t", "u", "s", "k", "id", "p"]
                .iter()
                .position(|known| *known == key)
                .and_then(|index| fields.get_mut(index))
                .ok_or(Error::PairingInvalid)?;
            if field.replace(decode_component(value)?).is_some() {
                return Err(Error::PairingInvalid);
            }
        }
        let [
            Some(mode),
            Some(url),
            Some(signing),
            Some(kem),
            Some(id),
            Some(secret),
        ] = fields
        else {
            return Err(Error::PairingInvalid);
        };
        if *mode != TRUST_MODE {
            return Err(Error::UnsupportedTrustMode);
        }
        let point = |text: &str| {
            Base64::<65>::decode(text)
                .and_then(|bytes| P256PublicKey::from_bytes(&bytes.0).ok())
                .ok_or(Error::PairingInvalid)
        };
        let host =
            HostIdentity::new(point(&signing)?, point(&kem)?).map_err(|_| Error::PairingInvalid)?;
        if Base64::decode(&id).map(HostKeyId) != Some(host.id()) {
            return Err(Error::PairingInvalid);
        }
        let secret = Base64::decode(&secret).ok_or(Error::PairingInvalid)?;
        Self::new(&url, host, PairingSecret::from_bytes(secret.0))
    }
}

/// `decodeURIComponent`: a stray `%` and invalid UTF-8 are errors.
fn decode_component(text: &str) -> Result<Zeroizing<String>, Error> {
    let well_formed = text.split('%').skip(1).all(|rest| {
        rest.as_bytes()
            .get(..2)
            .is_some_and(|digits| digits.iter().all(u8::is_ascii_hexdigit))
    });
    if !well_formed {
        return Err(Error::PairingInvalid);
    }
    percent_decode_str(text)
        .decode_utf8()
        .map(|decoded| Zeroizing::new(decoded.into_owned()))
        .map_err(|_| Error::PairingInvalid)
}

/// What both sides derive from the request that is on the wire and the secret that is not.
struct Exchange {
    aad: Vec<u8>,
    request: (Secret<32>, Secret<12>),
    response: (Secret<32>, Secret<12>),
}

impl Exchange {
    fn new(
        qr: &QrPayload,
        ours: &P256PrivateKey,
        theirs: &P256PublicKey,
        ephemeral: &P256PublicKey,
        nonce: &Base64<32>,
        issued_at: Millis,
    ) -> Self {
        let aad = [
            b"byok-direct-pair-aad-v1\n".as_slice(),
            &[VERSION],
            &length_prefix(SUITE.as_bytes()),
            SUITE.as_bytes(),
            &length_prefix(TRUST_MODE.as_bytes()),
            TRUST_MODE.as_bytes(),
            qr.host.id().as_bytes(),
            &length_prefix(qr.host_url.as_bytes()),
            qr.host_url.as_bytes(),
            &ephemeral.to_bytes(),
            &nonce.0,
            &issued_at.to_be_bytes(),
        ]
        .concat();
        let shared = ours.diffie_hellman(theirs);
        let mut ikm = Zeroizing::new([0; 48]);
        ikm[..32].copy_from_slice(shared.raw_secret_bytes());
        ikm[32..].copy_from_slice(qr.secret.as_bytes());
        let kdf = Kdf::new(&sha256(&[&aad]), ikm.as_slice());
        Self {
            aad,
            request: (
                kdf.derive(b"byok-direct-pair-req-key-v1"),
                kdf.derive(b"byok-direct-pair-req-nonce-v1"),
            ),
            response: (
                kdf.derive(b"byok-direct-pair-resp-key-v1"),
                kdf.derive(b"byok-direct-pair-resp-nonce-v1"),
            ),
        }
    }

    /// Binds the exchange to the phone. Both signatures cover it.
    fn binding(&self, qr: &QrPayload, phone: &P256PublicKey) -> [u8; 32] {
        sha256(&[
            b"byok-direct-pair-bind-v1\n",
            &self.aad,
            &sha256(&[b"byok-direct-pair-secret-v1\n", qr.secret.as_bytes()]),
            PhoneId::of(phone).as_bytes(),
            &phone.to_bytes(),
            &qr.host.signing_key().to_bytes(),
            &qr.host.kem_key().to_bytes(),
        ])
    }
}

/// The phone between its request and the confirmation of the host.
#[derive(Debug)]
pub struct PendingPairing {
    host_url: String,
    host: HostIdentity,
    phone: PhoneId,
    binding: [u8; 32],
    /// Taken by the confirmation that is accepted.
    response: Option<(Secret<32>, Secret<12>)>,
}

impl PendingPairing {
    /// Returns the request to send and the state that checks the answer.
    pub fn start(
        qr: &QrPayload,
        phone: &PhoneKeys,
        phone_label: &str,
        issued_at_ms: u64,
        rng: &mut impl CryptoRng,
    ) -> Result<(String, Self), Error> {
        if qr.host.uses(&phone.public) {
            return Err(Error::InvalidInput);
        }
        let phone_label = normalize_label(phone_label)?.to_owned();
        let issued_at = Millis::try_from(issued_at_ms)?;
        let ephemeral = P256PrivateKey::generate(rng);
        let ephemeral_public = ephemeral.public_key();
        let mut nonce = Base64([0; 32]);
        rng.fill_bytes(&mut nonce.0);

        let exchange = Exchange::new(
            qr,
            &ephemeral,
            qr.host.kem_key(),
            &ephemeral_public,
            &nonce,
            issued_at,
        );
        let binding = exchange.binding(qr, &phone.public);
        let content = to_json(&PairingIdentity {
            phone_sign_public_key: phone.public.clone(),
            phone_label,
            phone_pop_sig: sign(&phone.signing, &[POP_DOMAIN, &binding]),
        });
        let (key, iv) = &exchange.request;
        let ciphertext = Cipher::new(key).seal(
            iv.as_bytes(),
            &exchange.aad,
            &pad(&content, MAX_CONTENT_BYTES)?,
        )?;
        let request = Message::PairingRequest(PairingRequest {
            v: V1,
            suite: Suite::V1,
            trust_mode: TrustMode::QrPinned,
            host_key_id: qr.host.id(),
            phone_pair_eph_pub: ephemeral_public,
            client_pairing_nonce: nonce,
            issued_at_ms: issued_at,
            ciphertext: Ciphertext(ciphertext),
        });
        let pending = Self {
            host_url: qr.host_url.clone(),
            host: qr.host.clone(),
            phone: phone.id(),
            binding,
            response: Some(exchange.response),
        };
        Ok((request.encode(), pending))
    }

    /// Checks the confirmation. A bad one changes nothing, a good one is accepted once. Store the
    /// result only when this returns it.
    pub fn finish(&mut self, confirmation: &str) -> Result<PairedHost, Error> {
        let (key, iv) = self.response.as_ref().ok_or(Error::PairingInvalid)?;
        let Some(Message::PairingConfirmation(confirmation)) = Message::decode(confirmation) else {
            return Err(Error::PairingInvalid);
        };
        let ciphertext = &confirmation.ciphertext.0;
        let signed = [
            CONFIRM_SIG_DOMAIN,
            &self.binding,
            &sha256(&[ciphertext.as_slice()]),
        ];
        if confirmation.host_key_id != self.host.id()
            || !signature_matches(
                self.host.signing_key(),
                &signed,
                &confirmation.host_confirm_sig,
            )
        {
            return Err(Error::PairingInvalid);
        }
        let aad = [CONFIRM_AAD_DOMAIN, &self.binding].concat();
        let padded = Cipher::new(key)
            .open(iv.as_bytes(), &aad, ciphertext)
            .ok_or(Error::PairingInvalid)?;
        let content = unpad(&padded, MAX_CONTENT_BYTES).map_err(|_| Error::PairingInvalid)?;
        let receipt: PairingReceipt = from_json(content).ok_or(Error::PairingInvalid)?;
        if has_forbidden_key(&receipt.host_metadata) {
            return Err(Error::PairingInvalid);
        }
        self.response = None;
        Ok(PairedHost {
            v: V1,
            trust_mode: TrustMode::QrPinned,
            host_url: self.host_url.clone(),
            host: self.host.clone(),
            phone_id: self.phone,
            paired_at_ms: receipt.committed_at_ms,
            host_metadata: receipt.host_metadata,
        })
    }
}

/// What a phone keeps about a host. It holds no secret and can be stored as JSON.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PairedHost {
    v: V1,
    trust_mode: TrustMode,
    host_url: String,
    #[serde(flatten)]
    host: HostIdentity,
    phone_id: PhoneId,
    paired_at_ms: Millis,
    host_metadata: Map<String, Value>,
}

impl PairedHost {
    pub fn host_url(&self) -> &str {
        &self.host_url
    }

    pub fn host(&self) -> &HostIdentity {
        &self.host
    }

    pub fn phone_id(&self) -> PhoneId {
        self.phone_id
    }

    pub fn paired_at_ms(&self) -> u64 {
        self.paired_at_ms.get()
    }

    pub fn host_metadata(&self) -> &Map<String, Value> {
        &self.host_metadata
    }
}

/// A request that is authentic but not yet committed.
///
/// The caller now spends the pairing secret and stores the phone in one atomic write, and calls
/// `confirm` only if that write succeeded. The write is also what keeps the answer key from a
/// second use: a replayed request derives the same key.
#[derive(Debug)]
pub struct Redemption<'host> {
    host: &'host HostKeys,
    metadata: Map<String, Value>,
    phone_key: P256PublicKey,
    phone_label: String,
    binding: [u8; 32],
    response: (Secret<32>, Secret<12>),
}

/// Opens a pairing request on the host.
pub fn redeem<'host>(
    request: &str,
    host: &'host HostKeys,
    qr: &QrPayload,
    expires_at_ms: u64,
    host_metadata: Map<String, Value>,
    now_ms: u64,
) -> Result<Redemption<'host>, Error> {
    if qr.host != *host.identity() || has_forbidden_key(&host_metadata) {
        return Err(Error::InvalidInput);
    }
    let now = Millis::try_from(now_ms)?;
    // An answer that is too large or that the phone cannot read must fail here, before the commit
    // spends the secret. The parser of the phone limits the depth.
    let receipt = PairingReceipt {
        committed_at_ms: Millis::MAX,
        host_metadata,
    };
    let content = to_json(&receipt);
    pad(&content, MAX_CONTENT_BYTES)?;
    from_json::<PairingReceipt>(&content).ok_or(Error::InvalidInput)?;
    if now_ms > expires_at_ms {
        return Err(Error::PairingExpired);
    }

    let Some(Message::PairingRequest(request)) = Message::decode(request) else {
        return Err(Error::PairingInvalid);
    };
    let ciphertext = &request.ciphertext.0;
    if request.host_key_id != qr.host.id()
        || now.get().abs_diff(request.issued_at_ms.get()) > MAX_CLOCK_SKEW_MS
        || !REQUEST_CIPHERTEXT_BYTES.contains(&ciphertext.len())
    {
        return Err(Error::PairingInvalid);
    }
    let exchange = Exchange::new(
        qr,
        &host.kem,
        &request.phone_pair_eph_pub,
        &request.phone_pair_eph_pub,
        &request.client_pairing_nonce,
        request.issued_at_ms,
    );
    let (key, iv) = &exchange.request;
    let padded = Cipher::new(key)
        .open(iv.as_bytes(), &exchange.aad, ciphertext)
        .ok_or(Error::PairingInvalid)?;
    let content = unpad(&padded, MAX_CONTENT_BYTES).map_err(|_| Error::PairingInvalid)?;
    let phone: PairingIdentity = from_json(content).ok_or(Error::PairingInvalid)?;
    let phone_key = phone.phone_sign_public_key;
    let phone_label = normalize_label(&phone.phone_label)?.to_owned();
    let binding = exchange.binding(qr, &phone_key);
    if qr.host.uses(&phone_key)
        || !signature_matches(&phone_key, &[POP_DOMAIN, &binding], &phone.phone_pop_sig)
    {
        return Err(Error::PairingInvalid);
    }
    Ok(Redemption {
        host,
        metadata: receipt.host_metadata,
        phone_key,
        phone_label,
        binding,
        response: exchange.response,
    })
}

impl Redemption<'_> {
    pub fn phone_id(&self) -> PhoneId {
        PhoneId::of(&self.phone_key)
    }

    pub fn phone_key(&self) -> &P256PublicKey {
        &self.phone_key
    }

    pub fn phone_label(&self) -> &str {
        &self.phone_label
    }

    /// Returns the confirmation for the phone. Call it after the commit, never before.
    pub fn confirm(self, committed_at_ms: u64) -> Result<String, Error> {
        let content = to_json(&PairingReceipt {
            committed_at_ms: Millis::try_from(committed_at_ms)?,
            host_metadata: self.metadata,
        });
        let (key, iv) = &self.response;
        let ciphertext = Cipher::new(key).seal(
            iv.as_bytes(),
            &[CONFIRM_AAD_DOMAIN, &self.binding].concat(),
            &pad(&content, MAX_CONTENT_BYTES)?,
        )?;
        let signed = [
            CONFIRM_SIG_DOMAIN,
            &self.binding,
            &sha256(&[ciphertext.as_slice()]),
        ];
        let host_confirm_sig = sign(&self.host.signing, &signed);
        Ok(Message::PairingConfirmation(PairingConfirmation {
            v: V1,
            suite: Suite::V1,
            trust_mode: TrustMode::QrPinned,
            host_key_id: self.host.identity().id(),
            ciphertext: Ciphertext(ciphertext),
            host_confirm_sig,
        })
        .encode())
    }
}

fn to_json(value: &impl Serialize) -> Zeroizing<Vec<u8>> {
    Zeroizing::new(serde_json::to_vec(value).expect("every field has a JSON form"))
}

fn from_json<T: DeserializeOwned>(content: &[u8]) -> Option<T> {
    object::from_str(std::str::from_utf8(content).ok()?).ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sealed_content_that_is_an_array_is_refused() {
        assert!(from_json::<PairingReceipt>(br#"[1,{}]"#).is_none());
    }
}
