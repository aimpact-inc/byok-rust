#![allow(clippy::unwrap_used)]

use byok_relay_wire::{
    AuthError, HOST_HELLO_MAX_CLOCK_SKEW_MS, HostHello, compute_host_key_id, decode_base64url,
    encode_base64url, host_ws_url, room_url, sign_host_hello, verify_host_hello,
};
use p256::SecretKey;
use p256::elliptic_curve::sec1::ToSec1Point as _;
use serde_json::{Value, json};

const GOLDEN: &str = include_str!("golden/host-hello-v1.json");
const NOW: u64 = 1_798_190_000_000;

fn public(scalar: [u8; 32]) -> [u8; 65] {
    let key = SecretKey::from_slice(&scalar).unwrap().public_key();
    key.to_sec1_point(false).as_bytes().try_into().unwrap()
}

#[test]
fn a_hello_that_another_implementation_signed_is_accepted_byte_for_byte() {
    let hello: HostHello = serde_json::from_str(GOLDEN).unwrap();
    let host = verify_host_hello(&hello, &hello.host_key_id, NOW).unwrap();
    assert_eq!(host.host_key_id, hello.host_key_id);
    assert_eq!(
        serde_json::to_value(&hello).unwrap(),
        serde_json::from_str::<Value>(GOLDEN).unwrap()
    );
}

#[test]
fn a_hello_is_good_for_one_room_one_instance_and_five_minutes() {
    let (sign, kem) = ([7; 32], public([9; 32]));
    let id = compute_host_key_id(&public(sign), &kem);
    let hello = sign_host_hello(&sign, &kem, "desktop-01", NOW).unwrap();
    assert_eq!(hello.host_key_id, id);

    let skew = HOST_HELLO_MAX_CLOCK_SKEW_MS;
    for (now, accepted) in [
        (NOW, true),
        (NOW + skew, true),
        (NOW - skew, true),
        (NOW + skew + 1, false),
        (NOW - skew - 1, false),
    ] {
        assert_eq!(verify_host_hello(&hello, &id, now).is_ok(), accepted);
    }

    let other = compute_host_key_id(&public([8; 32]), &kem);
    assert_eq!(
        verify_host_hello(&hello, &other, NOW),
        Err(AuthError::HostKeyIdMismatch)
    );
    let mut stolen = hello.clone();
    stolen.instance_id = "other-instance".to_owned();
    assert_eq!(
        verify_host_hello(&stolen, &id, NOW),
        Err(AuthError::SignatureVerificationFailed)
    );
    let mut forged = hello.clone();
    let mut signature = decode_base64url(&forged.signature).unwrap();
    signature[0] ^= 1;
    forged.signature = encode_base64url(&signature);
    assert!(verify_host_hello(&forged, &id, NOW).is_err());

    assert_eq!(
        sign_host_hello(&sign, &public(sign), "desktop-01", NOW),
        Err(AuthError::IdenticalHostKeys)
    );
    for instance in ["", "bad space", &"a".repeat(65)] {
        assert_eq!(
            sign_host_hello(&sign, &kem, instance, NOW),
            Err(AuthError::InvalidInstanceId)
        );
    }
    assert!(sign_host_hello(&sign, &kem, &"a".repeat(64), NOW).is_ok());
}

#[test]
fn another_type_or_an_unknown_member_is_no_hello() {
    let golden: Value = serde_json::from_str(GOLDEN).unwrap();
    for (name, value) in [("type", json!("other")), ("extra", json!(true))] {
        let mut changed = golden.clone();
        changed[name] = value;
        assert!(
            serde_json::from_value::<HostHello>(changed).is_err(),
            "{name}"
        );
    }
}

#[test]
fn a_room_url_keeps_the_scheme_and_takes_no_credentials() {
    let id = compute_host_key_id(&public([7; 32]), &public([9; 32]));
    assert_eq!(
        room_url("https://relay.example.com/", &id).unwrap(),
        format!("https://relay.example.com/relay/v1/room/{id}")
    );
    assert_eq!(
        host_ws_url("https://relay.example.com/", &id).unwrap(),
        format!("wss://relay.example.com/relay/v1/room/{id}/host")
    );
    assert_eq!(
        host_ws_url("http://127.0.0.1:8787", &id).unwrap(),
        format!("ws://127.0.0.1:8787/relay/v1/room/{id}/host")
    );
    for refused in [
        "ftp://relay.example.com",
        "https://user:pass@relay.example.com",
        "https://relay.example.com?x=1",
    ] {
        assert!(room_url(refused, &id).is_err(), "{refused}");
    }
}
