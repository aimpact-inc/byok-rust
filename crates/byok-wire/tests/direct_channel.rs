//! `direct-channel-v1.json` comes from the TypeScript SDK and is never edited here. The other
//! cases port its negative vectors (`support/direct-channel-negative-vectors.ts`).
#![allow(clippy::unwrap_used)]

mod support;

use std::sync::Arc;

use byok_wire::direct_channel::{
    ConfirmAnswer, DEFAULT_MAX_FRAMES_PER_KEY, Error, FenceResult, HelloAnswer, HostIdentity,
    HostKeys, HostSession, MAX_CHALLENGE_AGE_MS, MAX_CLOCK_SKEW_MS, MAX_PLAINTEXT_BYTES,
    MAX_WIRE_FRAME_BYTES, PairedHost, PairingSecret, PendingPairing, PhoneId, PhoneKeys,
    PhoneSession, PhoneStatus, QrPayload, ServerAnswer, redeem,
};
use byok_wire::hpke::{P256PrivateKey, P256PublicKey};
use serde_json::{Map, Value, json};
use support::{ScriptedRng, SeededRng, array, hex};

const GOLDEN: &str = include_str!("golden/direct-channel-v1.json");
const NOW: u64 = 1_765_600_000_000;
const URL: &str = "https://remote.example.test";

fn golden() -> Value {
    serde_json::from_str(GOLDEN).unwrap()
}

fn text(value: &Value) -> &str {
    value.as_str().unwrap()
}

fn decoded(base64: &Value) -> Vec<u8> {
    use base64::Engine as _;
    base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(text(base64))
        .unwrap()
}

fn jwk_private(jwk: &Value) -> P256PrivateKey {
    let key = P256PrivateKey::from_bytes(&decoded(&jwk["d"]).try_into().unwrap()).unwrap();
    let public = [vec![4], decoded(&jwk["x"]), decoded(&jwk["y"])].concat();
    assert_eq!(key.public_key().to_bytes()[..], public);
    key
}

fn host_keys(golden: &Value) -> Arc<HostKeys> {
    let record = &golden["hostIdentity"]["record"];
    let [signing, kem] = ["signingJwk", "kemJwk"].map(|name| jwk_private(&record[name]));
    Arc::new(HostKeys::new(signing, kem).unwrap())
}

fn phone_keys(golden: &Value) -> Arc<PhoneKeys> {
    let record = &golden["phoneIdentityRecord"]["record"];
    Arc::new(PhoneKeys::new(jwk_private(&record["signingJwk"])))
}

fn phone_key(golden: &Value) -> P256PublicKey {
    let hex_key = text(&golden["phoneIdentityRecord"]["phoneSignPublicKeyHex"]);
    P256PublicKey::from_bytes(&hex(hex_key)).unwrap()
}

/// `P256PrivateKey::generate` reads the scalar with the low byte first.
fn draw(jwk: &Value) -> Vec<u8> {
    decoded(&jwk["d"]).into_iter().rev().collect()
}

fn members(value: &Value) -> Map<String, Value> {
    value.as_object().unwrap().clone()
}

/// The message with one member replaced, or added.
fn with(message: &str, member: &str, value: Value) -> String {
    let mut message: Value = serde_json::from_str(message).unwrap();
    message[member] = value;
    message.to_string()
}

/// The message with another valid value of the same shape in one base64url member.
fn flipped(message: &str, member: &str) -> String {
    let parsed: Value = serde_json::from_str(message).unwrap();
    let old = text(&parsed[member]);
    let first = if old.starts_with('A') { "B" } else { "A" };
    with(message, member, json!(format!("{first}{}", &old[1..])))
}

#[test]
fn identities_match_the_golden_file() {
    let golden = golden();
    let identity = &golden["phoneIdentity"];
    let point = P256PublicKey::from_bytes(&hex(text(&identity["publicKeyHex"]))).unwrap();
    assert_eq!(
        PhoneId::of(&point).as_bytes()[..],
        hex(text(&identity["phoneIdHex"]))
    );
    assert_eq!(
        PhoneId::of(&point).to_string(),
        text(&identity["phoneIdB64u"])
    );
    let rejected = identity["rejectedPublicKeys"].as_array().unwrap();
    assert_eq!(rejected.len(), 7);
    for case in rejected {
        let parsed = P256PublicKey::from_bytes(&hex(text(&case["hex"])));
        assert!(parsed.is_err(), "{}", case["description"]);
    }

    let host = host_keys(&golden);
    assert_eq!(
        host.identity().id().to_string(),
        text(&golden["hostIdentity"]["hostKeyId"])
    );
    assert_eq!(
        phone_keys(&golden).id().to_string(),
        text(&golden["phoneIdentityRecord"]["phoneId"])
    );
    let one = P256PrivateKey::generate(&mut SeededRng(1, 0));
    assert_eq!(
        HostKeys::new(one.clone(), one).unwrap_err(),
        Error::InvalidInput
    );
}

#[test]
fn golden_pairing_works_from_both_sides() {
    let golden = golden();
    let pairing = &golden["pairing"];
    let (host, phone) = (host_keys(&golden), phone_keys(&golden));

    let qr = QrPayload::decode(text(&pairing["qrUri"])).unwrap();
    assert_eq!(qr.host_url(), text(&pairing["hostUrl"]));
    assert_eq!(qr.host(), host.identity());
    assert_eq!(*qr.to_uri(), text(&pairing["qrUri"]));

    let redeemed = redeem(
        &pairing["pairingRequest"].to_string(),
        &host,
        &qr,
        NOW + 600_000,
        members(&pairing["hostMetadata"]),
        NOW + 500,
    )
    .unwrap();
    assert_eq!(redeemed.phone_id(), phone.id());
    assert_eq!(redeemed.phone_key(), &phone_key(&golden));
    assert_eq!(redeemed.phone_label(), text(&pairing["phoneLabel"]));
    let committed_at = pairing["committedAtMs"].as_u64().unwrap();
    // An ECDSA signature may differ each time, so only the ciphertext can be compared.
    let confirmation: Value =
        serde_json::from_str(&redeemed.confirm(committed_at).unwrap()).unwrap();
    assert_eq!(
        confirmation["ciphertext"],
        pairing["pairingConfirmation"]["ciphertext"]
    );

    // With the randomness of the golden phone, the golden confirmation opens only if the response
    // key, its nonce and the binding hash are the golden ones.
    let mut rng = ScriptedRng::new(&[
        &draw(&pairing["phonePairEphJwk"]),
        &hex(text(&pairing["clientPairingNonceHex"])),
    ]);
    let label = text(&pairing["phoneLabel"]);
    let (request, mut pending) = PendingPairing::start(&qr, &phone, label, NOW, &mut rng).unwrap();
    let request: Value = serde_json::from_str(&request).unwrap();
    for member in ["hostKeyId", "phonePairEphPub", "clientPairingNonce"] {
        assert_eq!(request[member], pairing["pairingRequest"][member]);
    }
    let paired = pending
        .finish(&pairing["pairingConfirmation"].to_string())
        .unwrap();
    assert_eq!(paired.paired_at_ms(), committed_at);
    assert_eq!(paired.host_metadata(), &members(&pairing["hostMetadata"]));

    let stored = serde_json::to_string(&paired).unwrap();
    let loaded: PairedHost = serde_json::from_str(&stored).unwrap();
    assert_eq!(loaded.host(), host.identity());
    for (member, value) in [
        ("hostKeyId", json!(phone.id().to_string())),
        ("extra", json!(1)),
    ] {
        let changed = with(&stored, member, value);
        assert!(serde_json::from_str::<PairedHost>(&changed).is_err());
    }
}

#[test]
fn golden_handshake_and_frames_match_byte_for_byte() {
    let golden = golden();
    let vector = &golden["handshakeAndFraming"];
    let mut phone = PhoneSession::new(&paired(&golden), phone_keys(&golden)).unwrap();
    let nonce = |name: &str| hex(text(&vector[name]));

    let mut rng = ScriptedRng::new(&[&nonce("serverNonceHex")]);
    let (mut host, challenge) = HostSession::new(host_keys(&golden), NOW, &mut rng).unwrap();
    let mut rng = ScriptedRng::new(&[&draw(&vector["phoneEphJwk"]), &nonce("clientNonceHex")]);
    let hello = phone
        .receive_challenge(&challenge, false, &mut rng)
        .unwrap();
    host.receive_hello(&hello, NOW).unwrap();
    let mut rng = ScriptedRng::new(&[&draw(&vector["hostEphJwk"]), &nonce("sessionIdHex")]);
    let max_frames = u32::try_from(vector["maxFramesPerKey"].as_u64().unwrap()).unwrap();
    assert_eq!(max_frames, DEFAULT_MAX_FRAMES_PER_KEY);
    let answer = host
        .answer_hello(active(&golden), max_frames, &mut rng)
        .unwrap();
    let HelloAnswer::ServerHello(server_hello) = answer else {
        panic!("{answer:?}")
    };
    let ServerAnswer::Confirm(confirm) = phone.receive_answer(&server_hello).unwrap() else {
        panic!("revoked")
    };
    let session = host.receive_confirm(&confirm).unwrap();
    assert_eq!(session.as_bytes()[..], nonce("sessionIdHex"));
    let activate = activation(&mut host);
    phone.receive_activation(&activate).unwrap();

    // The MACs and the frames depend on every derived key and on the whole transcript.
    for (message, member, expected) in [
        (&server_hello, "serverKeyConfirm", "serverKeyConfirmHex"),
        (&confirm, "clientKeyConfirm", "clientKeyConfirmHex"),
        (&activate, "hostActivateMac", "hostActivateMacHex"),
    ] {
        let message: Value = serde_json::from_str(message).unwrap();
        assert_eq!(decoded(&message[member]), nonce(expected), "{member}");
    }
    let to_host = text(&vector["p2hPlaintext0Utf8"]).as_bytes();
    let to_phone = text(&vector["h2pPlaintext0Utf8"]).as_bytes();
    let (first, second) = (nonce("p2hWire0Hex"), nonce("h2pWire0Hex"));
    assert_eq!(phone.seal_frame(to_host).unwrap(), first);
    assert_eq!(host.seal_frame(to_phone).unwrap(), second);
    assert_eq!(host.open_frame(&first).unwrap(), to_host);
    assert_eq!(phone.open_frame(&second).unwrap(), to_phone);
}

fn active(golden: &Value) -> PhoneStatus {
    PhoneStatus::Active {
        signing_key: phone_key(golden),
    }
}

fn revoked(golden: &Value, key_is_stored: bool) -> PhoneStatus {
    PhoneStatus::Revoked {
        signing_key: key_is_stored.then(|| phone_key(golden)),
        revoked_at_ms: 900,
    }
}

fn qr(golden: &Value, seed: u64) -> QrPayload {
    let secret = PairingSecret::generate(&mut SeededRng(seed, 0));
    QrPayload::new(URL, host_keys(golden).identity().clone(), secret).unwrap()
}

fn paired(golden: &Value) -> PairedHost {
    let qr = qr(golden, 2);
    let phone = phone_keys(golden);
    let (request, mut pending) =
        PendingPairing::start(&qr, &phone, "Phone", NOW, &mut SeededRng(3, 0)).unwrap();
    assert!(!request.contains("phoneLabel"));
    let host = host_keys(golden);
    let redeemed = redeem(&request, &host, &qr, NOW, Map::new(), NOW).unwrap();
    pending.finish(&redeemed.confirm(NOW).unwrap()).unwrap()
}

#[test]
fn a_damaged_qr_code_is_refused() {
    let golden = golden();
    let uri = text(&golden["pairing"]["qrUri"]);
    let other = QrPayload::new(
        URL,
        HostKeys::new(
            P256PrivateKey::generate(&mut SeededRng(4, 0)),
            P256PrivateKey::generate(&mut SeededRng(5, 0)),
        )
        .unwrap()
        .identity()
        .clone(),
        PairingSecret::from_bytes([0; 16]),
    )
    .unwrap()
    .to_uri();
    let part = |uri: &str, key: &str| {
        let start = uri.find(&format!("&{key}=")).unwrap();
        let end = uri[start + 1..]
            .find('&')
            .map_or(uri.len(), |end| start + 1 + end);
        uri[start..end].to_owned()
    };
    let swap = |key: &str, new: &str| uri.replace(&part(uri, key), new);
    let cases = [
        ("scheme", uri.replace("byok-remote", "byok")),
        ("version", uri.replace("//v1", "//v2")),
        ("unknown key", format!("{uri}&x=1")),
        ("repeated key", format!("{uri}{}", part(uri, "p"))),
        ("missing key", swap("p", "")),
        ("fragment", format!("{uri}#")),
        ("whitespace", format!("{uri}\u{feff}")),
        ("short secret", swap("p", "&p=ABEiM0RVZneImaq7zN3u")),
        ("percent", swap("u", "&u=https%3A%2F%2Fa.test%2")),
        ("plain http", swap("u", "&u=http%3A%2F%2Fa.test")),
        ("user name", swap("u", "&u=https%3A%2F%2Fme%40a.test")),
        ("query", swap("u", "&u=https%3A%2F%2Fa.test%2F%3Fa%3D1")),
        ("host ID", swap("id", &part(&other, "id"))),
        ("signing key", swap("s", &part(&other, "s"))),
        (
            "one key twice",
            swap("k", &part(uri, "s").replace("&s=", "&k=")),
        ),
    ];
    for (name, damaged) in cases {
        assert_ne!(damaged, uri, "{name}");
        let result = QrPayload::decode(&damaged);
        assert_eq!(result.unwrap_err(), Error::PairingInvalid, "{name}");
    }
    let mode = uri.replace("t=qr-pinned", "t=member-chain");
    let result = QrPayload::decode(&mode);
    assert_eq!(result.unwrap_err(), Error::UnsupportedTrustMode);
}

#[test]
fn both_sides_bind_the_same_form_of_a_url() {
    let golden = golden();
    for (raw, normal) in [
        ("https://Remote.Example.test:443/", URL),
        (
            "https://remote.example.test/a/b//",
            "https://remote.example.test/a/b",
        ),
        (
            "https://bücher.test:8443",
            "https://xn--bcher-kva.test:8443",
        ),
    ] {
        let host = host_keys(&golden).identity().clone();
        let secret = PairingSecret::from_bytes([1; 16]);
        let qr = QrPayload::new(raw, host, secret).unwrap();
        assert_eq!(qr.host_url(), normal);
        assert_eq!(QrPayload::decode(&qr.to_uri()).unwrap().host_url(), normal);
    }
}

#[test]
fn a_pairing_request_that_is_not_exact_is_refused() {
    let golden = golden();
    let (host, phone) = (host_keys(&golden), phone_keys(&golden));
    let code = qr(&golden, 6);
    let start = |label: &str| {
        PendingPairing::start(&code, &phone, label, NOW, &mut SeededRng(7, 0))
            .map(|(request, _)| request)
    };
    let request = start(" My Phone ").unwrap();
    let try_redeem = |request: &str, code: &QrPayload, expires, now| {
        redeem(request, &host, code, expires, Map::new(), now)
            .map(|redeemed| redeemed.phone_label().to_owned())
    };
    assert_eq!(try_redeem(&request, &code, NOW, NOW).unwrap(), "My Phone");

    for member in ["phonePairEphPub", "clientPairingNonce", "ciphertext"] {
        let changed = flipped(&request, member);
        let result = try_redeem(&changed, &code, NOW, NOW);
        assert_eq!(result.unwrap_err(), Error::PairingInvalid, "{member}");
    }
    for (member, value) in [
        ("issuedAtMs", json!(NOW + 1)),
        ("issuedAtMs", json!(1_u64 << 53)),
        ("hostKeyId", json!(phone.id().to_string())),
        ("trustMode", json!("member-chain")),
        ("suite", json!("other")),
        ("v", json!(2)),
        ("type", json!("pairing_confirmation")),
        ("ciphertext", json!("AAAA")),
        ("extra", json!(1)),
    ] {
        let changed = with(&request, member, value);
        let result = try_redeem(&changed, &code, NOW, NOW);
        assert_eq!(result.unwrap_err(), Error::PairingInvalid, "{member}");
    }
    let other_code = qr(&golden, 8);
    for (code, expires, now, error) in [
        (&other_code, NOW, NOW, Error::PairingInvalid),
        (&code, NOW - 1, NOW, Error::PairingExpired),
        (
            &code,
            u64::MAX,
            NOW + MAX_CLOCK_SKEW_MS + 1,
            Error::PairingInvalid,
        ),
        (
            &code,
            NOW,
            NOW - MAX_CLOCK_SKEW_MS - 1,
            Error::PairingInvalid,
        ),
    ] {
        assert_eq!(try_redeem(&request, code, expires, now).unwrap_err(), error);
    }

    for label in ["", " \u{feff}", "a\nb", &"x".repeat(129), &"中".repeat(86)] {
        assert_eq!(start(label).unwrap_err(), Error::PairingInvalid);
    }
}

/// The values alone, in the order in which a derived reader takes them.
fn listed(object: &str, members: &[&str]) -> String {
    let object: Value = serde_json::from_str(object).unwrap();
    let values: Vec<_> = members.iter().map(|member| &object[member]).collect();
    json!(values).to_string()
}

#[test]
fn an_array_in_place_of_an_object_is_refused() {
    let golden = golden();
    let host = host_keys(&golden);
    let code = qr(&golden, 9);
    let phone = phone_keys(&golden);
    let (request, _) =
        PendingPairing::start(&code, &phone, "Phone", NOW, &mut SeededRng(10, 0)).unwrap();
    let request = listed(
        &request,
        &[
            "type",
            "v",
            "suite",
            "trustMode",
            "hostKeyId",
            "phonePairEphPub",
            "clientPairingNonce",
            "issuedAtMs",
            "ciphertext",
        ],
    );
    let result = redeem(&request, &host, &code, NOW, Map::new(), NOW);
    assert_eq!(result.map(|_| ()), Err(Error::PairingInvalid));
}

#[test]
fn an_identity_is_an_object() {
    let identity = serde_json::to_string(host_keys(&golden()).identity()).unwrap();
    let members = ["hostKeyId", "hostSignPublicKey", "hostKemPublicKey"];
    let listed = listed(&identity, &members);
    assert!(serde_json::from_str::<HostIdentity>(&listed).is_err());
}

#[test]
fn metadata_that_the_phone_would_refuse_fails_before_the_commit() {
    let golden = golden();
    let host = host_keys(&golden);
    let code = qr(&golden, 9);
    let phone = phone_keys(&golden);
    let (request, _) =
        PendingPairing::start(&code, &phone, "Phone", NOW, &mut SeededRng(10, 0)).unwrap();
    let deep = (0..127).fold(json!(1), |value, _| json!([value]));
    for (metadata, error) in [
        (json!({ "deep": deep }), Error::InvalidInput),
        (json!({"name": "x".repeat(20 * 1024)}), Error::TooLarge),
        (json!({"a": [{"constructor": 1}]}), Error::InvalidInput),
    ] {
        let result = redeem(&request, &host, &code, NOW, members(&metadata), NOW);
        assert_eq!(result.unwrap_err(), error);
    }
}

#[test]
fn a_confirmation_is_checked_and_accepted_once() {
    let golden = golden();
    let (host, phone) = (host_keys(&golden), phone_keys(&golden));
    let code = qr(&golden, 11);
    let (request, mut pending) =
        PendingPairing::start(&code, &phone, "Phone", NOW, &mut SeededRng(12, 0)).unwrap();
    let redeemed = redeem(&request, &host, &code, NOW, Map::new(), NOW).unwrap();
    let confirmation = redeemed.confirm(NOW).unwrap();
    for changed in [
        flipped(&confirmation, "ciphertext"),
        flipped(&confirmation, "hostConfirmSig"),
        with(&confirmation, "hostKeyId", json!(phone.id().to_string())),
    ] {
        assert_eq!(pending.finish(&changed).unwrap_err(), Error::PairingInvalid);
    }
    pending.finish(&confirmation).unwrap();
    let again = pending.finish(&confirmation);
    assert_eq!(again.unwrap_err(), Error::PairingInvalid);
}

/// Both sessions after the hello, which the host has received but not answered.
struct Hello {
    host: HostSession,
    phone: PhoneSession,
}

fn hello(golden: &Value, seed: u64, include_signing_key: bool) -> Hello {
    let rng = &mut SeededRng(seed, 0);
    let (mut host, challenge) = HostSession::new(host_keys(golden), NOW, rng).unwrap();
    let mut phone = PhoneSession::new(&paired(golden), phone_keys(golden)).unwrap();
    let message = phone
        .receive_challenge(&challenge, include_signing_key, rng)
        .unwrap();
    let claimed = host
        .receive_hello(&message, NOW + MAX_CHALLENGE_AGE_MS)
        .unwrap();
    assert_eq!(claimed, phone_keys(golden).id());
    Hello { host, phone }
}

fn server_hello(golden: &Value, host: &mut HostSession, max_frames: u32, seed: u64) -> String {
    let answer = host
        .answer_hello(active(golden), max_frames, &mut SeededRng(seed, 1000))
        .unwrap();
    let HelloAnswer::ServerHello(message) = answer else {
        panic!("{answer:?}")
    };
    message
}

fn confirm(phone: &mut PhoneSession, server_hello: &str) -> String {
    match phone.receive_answer(server_hello).unwrap() {
        ServerAnswer::Confirm(message) => message,
        ServerAnswer::Revoked { .. } => panic!("revoked"),
    }
}

fn activation(host: &mut HostSession) -> String {
    match host.activate(FenceResult::Registered).unwrap() {
        ConfirmAnswer::ServerActivate(message) => message,
        ConfirmAnswer::RevocationNotice(_) => panic!("revoked"),
    }
}

fn session(golden: &Value, seed: u64, max_frames: u32) -> (HostSession, PhoneSession) {
    let Hello {
        mut host,
        mut phone,
    } = hello(golden, seed, false);
    let message = server_hello(golden, &mut host, max_frames, seed);
    let confirm = confirm(&mut phone, &message);
    host.receive_confirm(&confirm).unwrap();
    phone.receive_activation(&activation(&mut host)).unwrap();
    (host, phone)
}

#[test]
fn a_hello_that_is_not_exact_closes_the_host_session() {
    let golden = golden();
    let status = || active(&golden);
    type Change<'a> = &'a dyn Fn(&str) -> String;
    let cases: [(&str, Change<'_>, u64); 7] = [
        ("nonce", &|hello| flipped(hello, "clientNonce"), 0),
        ("signature", &|hello| flipped(hello, "phoneAuthSig"), 0),
        (
            "ephemeral key",
            &|hello| {
                let other = P256PrivateKey::generate(&mut SeededRng(20, 0)).public_key();
                let key = decoded_text(&other.to_bytes());
                with(hello, "phoneEphPub", json!(key))
            },
            0,
        ),
        (
            "trust mode",
            &|hello| with(hello, "trustMode", json!("member-chain")),
            0,
        ),
        (
            "null key",
            &|hello| with(hello, "phoneSignPublicKey", Value::Null),
            0,
        ),
        (
            "another host",
            &|hello| {
                let id = phone_keys(&golden).id().to_string();
                with(hello, "hostKeyId", json!(id))
            },
            0,
        ),
        ("late", &str::to_owned, MAX_CHALLENGE_AGE_MS + 1),
    ];
    for (name, change, age) in cases {
        let rng = &mut SeededRng(21, 0);
        let (mut host, challenge) = HostSession::new(host_keys(&golden), NOW, rng).unwrap();
        let mut phone = PhoneSession::new(&paired(&golden), phone_keys(&golden)).unwrap();
        let message = phone.receive_challenge(&challenge, false, rng).unwrap();
        let result = host
            .receive_hello(&change(&message), NOW + age)
            .and_then(|_| host.answer_hello(status(), 1, rng));
        assert_eq!(result.unwrap_err(), Error::HandshakeRejected, "{name}");
        let retried = host.receive_hello(&message, NOW);
        assert_eq!(retried.unwrap_err(), Error::HandshakeRejected, "{name}");
    }
    // The answer to one challenge does not work for another.
    let rng = &mut SeededRng(22, 0);
    let mut phone = PhoneSession::new(&paired(&golden), phone_keys(&golden)).unwrap();
    let (_, challenge) = HostSession::new(host_keys(&golden), NOW, rng).unwrap();
    let message = phone.receive_challenge(&challenge, false, rng).unwrap();
    let (mut host, _) = HostSession::new(host_keys(&golden), NOW, rng).unwrap();
    host.receive_hello(&message, NOW).unwrap();
    let replayed = host.answer_hello(status(), 1, rng);
    assert_eq!(replayed.unwrap_err(), Error::HandshakeRejected);
}

fn decoded_text(bytes: &[u8]) -> String {
    use base64::Engine as _;
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes)
}

#[test]
fn only_a_phone_that_proves_its_key_learns_of_its_revocation() {
    let golden = golden();
    let rng = &mut SeededRng(23, 0);

    let mut host = hello(&golden, 24, true).host;
    let unknown = host.answer_hello(PhoneStatus::Unknown, 1, rng);
    let mut host = hello(&golden, 24, false).host;
    let no_key = host.answer_hello(revoked(&golden, false), 1, rng);
    let (mut host, challenge) = HostSession::new(host_keys(&golden), NOW, rng).unwrap();
    let mut phone = PhoneSession::new(&paired(&golden), phone_keys(&golden)).unwrap();
    let message = phone.receive_challenge(&challenge, true, rng).unwrap();
    host.receive_hello(&flipped(&message, "phoneAuthSig"), NOW)
        .unwrap();
    let no_proof = host.answer_hello(revoked(&golden, true), 1, rng);
    assert_eq!(unknown, Err(Error::HandshakeRejected));
    assert_eq!(unknown, no_key);
    assert_eq!(unknown, no_proof);

    for key_is_stored in [true, false] {
        let Hello {
            mut host,
            mut phone,
        } = hello(&golden, 25, !key_is_stored);
        let answer = host.answer_hello(revoked(&golden, key_is_stored), 1, rng);
        let Ok(HelloAnswer::RevocationNotice(notice)) = answer else {
            panic!("{answer:?}")
        };
        for changed in [
            flipped(&notice, "hostRevocationSig"),
            flipped(&notice, "serverNonce"),
            with(&notice, "revokedAtMs", json!(901)),
        ] {
            let result = phone.receive_answer(&changed);
            assert_eq!(result.unwrap_err(), Error::HandshakeRejected);
        }
        let expected = ServerAnswer::Revoked { revoked_at_ms: 900 };
        assert_eq!(phone.receive_answer(&notice).unwrap(), expected);
        assert_eq!(phone.receive_answer(&notice), Err(Error::NotActive));
    }
}

#[test]
fn no_frame_passes_before_the_activation() {
    let golden = golden();
    let Hello {
        mut host,
        mut phone,
    } = hello(&golden, 30, false);
    let hello = server_hello(&golden, &mut host, 2, 30);
    for member in [
        "sessionId",
        "serverNonce",
        "clientNonce",
        "hostAuthSig",
        "serverKeyConfirm",
        "phoneId",
        "hostKeyId",
    ] {
        let result = phone.receive_answer(&flipped(&hello, member));
        assert_eq!(result.unwrap_err(), Error::HandshakeRejected, "{member}");
    }
    let result = phone.receive_answer(&with(&hello, "maxFramesPerKey", json!(3)));
    assert_eq!(result.unwrap_err(), Error::HandshakeRejected);

    let confirm = confirm(&mut phone, &hello);
    assert_eq!(host.seal_frame(b"x").unwrap_err(), Error::NotActive);
    host.receive_confirm(&confirm).unwrap();
    assert_eq!(host.seal_frame(b"x").unwrap_err(), Error::NotActive);
    let activate = activation(&mut host);

    let early = host.seal_frame(b"early").unwrap();
    assert_eq!(phone.open_frame(&early).unwrap_err(), Error::NotActive);
    assert_eq!(phone.seal_frame(b"x").unwrap_err(), Error::NotActive);
    for member in ["hostActivateMac", "hostActivateSig", "sessionId"] {
        let result = phone.receive_activation(&flipped(&activate, member));
        assert_eq!(result.unwrap_err(), Error::HandshakeRejected, "{member}");
    }
    phone.receive_activation(&activate).unwrap();
    assert_eq!(phone.open_frame(&early).unwrap(), b"early");
}

#[test]
fn a_wrong_confirm_or_a_step_out_of_order_ends_the_host_session() {
    let golden = golden();
    for member in ["clientKeyConfirm", "sessionId"] {
        let Hello {
            mut host,
            mut phone,
        } = hello(&golden, 31, false);
        let hello = server_hello(&golden, &mut host, 1, 31);
        let confirm = confirm(&mut phone, &hello);
        let result = host.receive_confirm(&flipped(&confirm, member));
        assert_eq!(result.unwrap_err(), Error::HandshakeRejected);
        assert_eq!(
            host.receive_confirm(&confirm).unwrap_err(),
            Error::HandshakeRejected
        );
    }
    let mut host = hello(&golden, 32, false).host;
    server_hello(&golden, &mut host, 1, 32);
    let early = host.activate(FenceResult::Registered);
    assert_eq!(early.unwrap_err(), Error::HandshakeRejected);
    assert_eq!(host.revoke(1).unwrap_err(), Error::NotActive);
    for max_frames in [0, 1_048_577] {
        let mut host = hello(&golden, 33, false).host;
        let result = host.answer_hello(active(&golden), max_frames, &mut SeededRng(34, 0));
        assert_eq!(result.unwrap_err(), Error::InvalidInput);
    }
}

#[test]
fn a_frame_opens_once_in_order_and_in_its_direction() {
    let golden = golden();
    let (mut host, mut phone) = session(&golden, 40, 2);
    let first = phone.seal_frame(b"first").unwrap();
    let second = phone.seal_frame(b"second").unwrap();
    assert_eq!(
        phone.seal_frame(b"third").unwrap_err(),
        Error::FrameLimitReached
    );
    assert_eq!(phone.open_frame(&first).unwrap_err(), Error::DecryptFailed);
    assert_eq!(host.open_frame(&second).unwrap_err(), Error::OutOfOrder);

    // Every byte is covered: the header as associated data, the rest by the tag.
    for index in 0..first.len() {
        let mut changed = first.clone();
        changed[index] ^= 1;
        let error = host.open_frame(&changed).unwrap_err();
        // The sequence is compared before the tag, as in the TypeScript SDK.
        let expected: &[Error] = if (20..28).contains(&index) {
            &[Error::OutOfOrder, Error::FrameLimitReached]
        } else {
            &[Error::DecryptFailed]
        };
        assert!(expected.contains(&error), "byte {index}: {error:?}");
    }
    for length in [0, 31, 40, first.len() - 1] {
        let error = host.open_frame(&first[..length]).unwrap_err();
        assert_eq!(error, Error::DecryptFailed);
    }
    assert_eq!(host.open_frame(&first).unwrap(), b"first");
    assert_eq!(host.open_frame(&first).unwrap_err(), Error::Replayed);
    assert_eq!(host.open_frame(&second).unwrap(), b"second");

    let (mut other_host, _) = session(&golden, 41, 2);
    let error = other_host.open_frame(&first).unwrap_err();
    assert_eq!(error, Error::DecryptFailed);
}

#[test]
fn frames_are_padded_and_limited_in_size() {
    let golden = golden();
    let (mut host, mut phone) = session(&golden, 50, 16);
    for (content, padded) in [
        (0, 256),
        (252, 256),
        (253, 512),
        (16_380, 16_384),
        (16_381, 17_408),
        (MAX_PLAINTEXT_BYTES, 2_162_688),
    ] {
        let mut plaintext = vec![0x5a; content];
        plaintext
            .iter_mut()
            .last()
            .into_iter()
            .for_each(|last| *last = 0);
        let frame = phone.seal_frame(&plaintext).unwrap();
        assert_eq!(frame.len(), 32 + padded + 16);
        assert!(host.open_frame(&frame).unwrap() == plaintext, "{content}");
    }
    let too_long = vec![0; MAX_PLAINTEXT_BYTES + 1];
    assert_eq!(phone.seal_frame(&too_long).unwrap_err(), Error::TooLarge);
    let too_long = vec![0; MAX_WIRE_FRAME_BYTES + 1];
    assert_eq!(host.open_frame(&too_long).unwrap_err(), Error::TooLarge);
}

#[test]
fn a_revocation_ends_both_sides() {
    let golden = golden();
    let (mut host, mut phone) = session(&golden, 60, 4);
    let notice = host.revoke(2000).unwrap();
    assert!(!host.is_active());
    assert_eq!(host.seal_frame(b"x").unwrap_err(), Error::NotActive);
    let (_, mut other_phone) = session(&golden, 61, 4);
    let elsewhere = other_phone.receive_revocation(&notice);
    assert_eq!(elsewhere.unwrap_err(), Error::HandshakeRejected);
    assert_eq!(phone.receive_revocation(&notice).unwrap(), 2000);
    assert!(!phone.is_active());
    assert_eq!(phone.seal_frame(b"x").unwrap_err(), Error::NotActive);

    // The registration of the caller does not succeed: only a revocation gives a notice, and it
    // names the handshake.
    let revoked = FenceResult::Revoked {
        revoked_at_ms: 1234,
    };
    for fence in [revoked, FenceResult::Refused] {
        let Hello {
            mut host,
            mut phone,
        } = hello(&golden, 62, false);
        let hello = server_hello(&golden, &mut host, 4, 62);
        let confirm = confirm(&mut phone, &hello);
        host.receive_confirm(&confirm).unwrap();
        match host.activate(fence) {
            Ok(ConfirmAnswer::RevocationNotice(notice)) => {
                assert_eq!(fence, revoked);
                assert_eq!(phone.receive_revocation(&notice).unwrap(), 1234);
            }
            other => {
                assert_eq!(fence, FenceResult::Refused);
                assert_eq!(other, Err(Error::HandshakeRejected));
            }
        }
        assert_eq!(host.seal_frame(b"x").unwrap_err(), Error::NotActive);
        let again = host.activate(FenceResult::Registered);
        assert_eq!(again.unwrap_err(), Error::HandshakeRejected);
    }
}

#[test]
fn secrets_do_not_print() {
    let golden = golden();
    let secret = PairingSecret::from_bytes(array("00112233445566778899aabbccddeeff"));
    assert_eq!(format!("{secret:?}"), "PairingSecret(Secret(..))");
    let keys = format!("{:?}", phone_keys(&golden));
    assert!(keys.contains("signing: P256PrivateKey(..)"), "{keys}");
    let (host, _) = session(&golden, 70, 1);
    let printed = format!("{host:?}");
    assert!(printed.contains("cipher: Cipher(..), iv_prefix: Secret(..)"));
}
