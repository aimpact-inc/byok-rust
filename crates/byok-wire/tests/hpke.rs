//! RFC 9180 A.3.1, rust-hpke and Project Wycheproof. `tests/golden/README.md` records the sources.
#![allow(clippy::unwrap_used)]

mod support;

use ::hpke::aead::AesGcm128;
use ::hpke::kdf::HkdfSha256;
use ::hpke::kem::DhP256HkdfSha256;
use ::hpke::{Deserializable as _, Kem, OpModeR, OpModeS, setup_receiver, setup_sender_with_rng};
use aes_gcm::aead::{Aead, KeyInit, Payload};
use aes_gcm::{Aes128Gcm, Aes256Gcm};
use byok_wire::hpke::{HpkeError, P256PrivateKey, P256PublicKey, open, seal};
use serde_json::Value;
use support::{ScriptedRng, SeededRng, array, hex};

const RFC: &str = include_str!("golden/rfc9180-a3-1-base.json");
const RUST_HPKE: &str = include_str!("golden/rust-hpke-interop-vectors.json");
const WYCHEPROOF_ECDH: &str = include_str!("golden/wycheproof-ecdh-secp256r1-ecpoint.json");
const WYCHEPROOF_AES_GCM: &str = include_str!("golden/wycheproof-aes-gcm.json");

fn field(value: &Value, name: &str) -> Vec<u8> {
    hex(value[name].as_str().unwrap())
}

fn private(value: &Value, name: &str) -> P256PrivateKey {
    P256PrivateKey::from_bytes(&array(value[name].as_str().unwrap())).unwrap()
}

#[test]
fn the_rfc_9180_vector_seals_and_opens() {
    let rfc: Value = serde_json::from_str(RFC).unwrap();
    let recipient = private(&rfc, "skRm");
    assert_eq!(recipient.public_key().to_bytes()[..], field(&rfc, "pkRm"));
    let info = field(&rfc, "info");
    let first = &rfc["encryptions"][0];
    let (aad, plaintext) = (field(first, "aad"), field(first, "pt"));

    let mut rng = ScriptedRng::new(&[&field(&rfc, "ikmE")]);
    let sealed = seal(&recipient.public_key(), &info, &aad, &plaintext, &mut rng).unwrap();
    assert_eq!(sealed.enc[..], field(&rfc, "enc"));
    assert_eq!(sealed.ciphertext, field(first, "ct"));
    let opened = open(&recipient, &sealed.enc, &info, &aad, &sealed.ciphertext).unwrap();
    assert_eq!(*opened, plaintext);
}

/// The crate exposes sequence 0 only, so the later sequences check the suite it is built on.
#[test]
fn every_rfc_9180_sequence_matches_the_suite() {
    type Suite = DhP256HkdfSha256;
    let rfc: Value = serde_json::from_str(RFC).unwrap();
    let info = field(&rfc, "info");
    let public = <Suite as Kem>::PublicKey::from_bytes(&field(&rfc, "pkRm")).unwrap();
    let private = <Suite as Kem>::PrivateKey::from_bytes(&field(&rfc, "skRm")).unwrap();
    let mut rng = ScriptedRng::new(&[&field(&rfc, "ikmE")]);
    let (enc, mut sender) = setup_sender_with_rng::<AesGcm128, HkdfSha256, Suite>(
        &OpModeS::Base,
        &public,
        &info,
        &mut rng,
    )
    .unwrap();
    let mut receiver =
        setup_receiver::<AesGcm128, HkdfSha256, Suite>(&OpModeR::Base, &private, &enc, &info)
            .unwrap();

    let vectors = rfc["encryptions"].as_array().unwrap();
    let last = vectors.last().unwrap()["sequence"].as_u64().unwrap();
    let mut checked = 0;
    for sequence in 0..=last {
        let vector = vectors.iter().find(|one| one["sequence"] == sequence);
        let (aad, plaintext) = vector.map_or_else(Default::default, |one| {
            (field(one, "aad"), field(one, "pt"))
        });
        let ciphertext = sender.seal(&plaintext, &aad).unwrap();
        assert_eq!(receiver.open(&ciphertext, &aad).unwrap(), plaintext);
        if let Some(vector) = vector {
            assert_eq!(ciphertext, field(vector, "ct"), "sequence {sequence}");
            checked += 1;
        }
    }
    assert_eq!((checked, vectors.len()), (6, 6));
}

#[test]
fn the_rust_hpke_vectors_open_and_every_change_fails() {
    let file: Value = serde_json::from_str(RUST_HPKE).unwrap();
    let vectors = file["vectors"].as_array().unwrap();
    assert_eq!(vectors.len(), 4);
    let stranger = P256PrivateKey::generate(&mut SeededRng(1, 0));
    for vector in vectors {
        let key = private(vector, "skRm");
        let [enc, info, aad, ciphertext] =
            ["enc", "info", "aad", "ct"].map(|name| field(vector, name));
        let opened = open(&key, &enc, &info, &aad, &ciphertext).unwrap();
        assert_eq!(*opened, field(vector, "pt"));

        let longer = |bytes: &[u8]| [bytes, &[1]].concat();
        let mut flipped = ciphertext.clone();
        flipped[0] ^= 1;
        let other_enc = stranger.public_key().to_bytes();
        for (change, result) in [
            ("ciphertext", open(&key, &enc, &info, &aad, &flipped)),
            ("aad", open(&key, &enc, &info, &longer(&aad), &ciphertext)),
            ("info", open(&key, &enc, &longer(&info), &aad, &ciphertext)),
            ("sender", open(&key, &other_enc, &info, &aad, &ciphertext)),
            ("recipient", open(&stranger, &enc, &info, &aad, &ciphertext)),
        ] {
            assert_eq!(result.unwrap_err(), HpkeError::Open, "{change}");
        }
        assert_eq!(
            open(&key, &enc, &info, &aad, &ciphertext[..15]).unwrap_err(),
            HpkeError::Truncated
        );
    }
}

#[test]
fn the_wycheproof_ecdh_points_agree() {
    let file: Value = serde_json::from_str(WYCHEPROOF_ECDH).unwrap();
    let recipient = P256PrivateKey::generate(&mut SeededRng(2, 0));
    let (mut valid, mut refused) = (0, 0);
    for test in file["testGroups"][0]["tests"].as_array().unwrap() {
        let id = &test["tcId"];
        let point = field(test, "public");
        let parsed = P256PublicKey::from_bytes(&point);
        if test["result"] == "valid" {
            // Wycheproof writes scalars as signed integers of any length.
            let scalar = field(test, "private");
            let digits = scalar.iter().position(|byte| *byte != 0).unwrap();
            let mut padded = [0; 32];
            padded[32 - (scalar.len() - digits)..].copy_from_slice(&scalar[digits..]);
            let public = p256::PublicKey::from_sec1_bytes(&parsed.unwrap().to_bytes()).unwrap();
            let shared = p256::SecretKey::from_slice(&padded)
                .unwrap()
                .diffie_hellman(&public);
            assert_eq!(shared.raw_secret_bytes()[..], field(test, "shared"), "{id}");
            valid += 1;
        } else {
            // The one "acceptable" point is compressed, which the suite refuses as well.
            assert_eq!(parsed.unwrap_err(), HpkeError::PublicKey, "{id}");
            let opened = open(&recipient, &point, b"", b"", &[0; 32]);
            assert_eq!(opened.unwrap_err(), HpkeError::PublicKey, "{id}");
            refused += 1;
        }
    }
    assert_eq!((valid, refused), (330, 25));
}

/// Both AES-GCM sizes in use: 128 in HPKE, 256 in the direct channel.
#[test]
fn the_wycheproof_aes_gcm_vectors_agree() {
    fn check<C: Aead + KeyInit>(group: &Value) -> (usize, usize) {
        let (mut valid, mut invalid) = (0, 0);
        for test in group["tests"].as_array().unwrap() {
            let [key, iv, aad, plaintext, ct, tag] =
                ["key", "iv", "aad", "msg", "ct", "tag"].map(|name| field(test, name));
            let cipher = C::new_from_slice(&key).unwrap();
            let nonce = iv.as_slice().try_into().unwrap();
            let sealed = [ct, tag].concat();
            let payload = Payload {
                msg: &sealed,
                aad: &aad,
            };
            let opened = cipher.decrypt(nonce, payload);
            if test["result"] == "valid" {
                assert_eq!(opened.unwrap(), plaintext, "{}", test["tcId"]);
                let payload = Payload {
                    msg: &plaintext,
                    aad: &aad,
                };
                assert_eq!(cipher.encrypt(nonce, payload).unwrap(), sealed);
                valid += 1;
            } else {
                assert!(opened.is_err(), "{}", test["tcId"]);
                invalid += 1;
            }
        }
        (valid, invalid)
    }

    let file: Value = serde_json::from_str(WYCHEPROOF_AES_GCM).unwrap();
    let group = |size: u64| {
        let mut groups =
            file["testGroups"].as_array().unwrap().iter().filter(|one| {
                one["keySize"] == size && one["ivSize"] == 96 && one["tagSize"] == 128
            });
        let group = groups.next().unwrap();
        assert!(groups.next().is_none());
        group
    };
    assert_eq!(check::<Aes128Gcm>(group(128)), (40, 27));
    assert_eq!(check::<Aes256Gcm>(group(256)), (39, 27));
}

#[test]
fn a_private_key_does_not_print() {
    let key = P256PrivateKey::generate(&mut SeededRng(3, 0));
    assert_eq!(format!("{key:?}"), "P256PrivateKey(..)");
}
