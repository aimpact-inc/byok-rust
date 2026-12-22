//! The golden files come from the TypeScript SDK and are never edited here. The signatures and the
//! header next to them were produced by Node's Ed25519 over those bytes, with the seed `07` x 32.
#![allow(clippy::unwrap_used)]

use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use byok_wire::proof::{
    Claims, DecodeError, DeviceAssertionClaims, DeviceKeyRow, DeviceProofClaims, DeviceSigningKey,
    Envelope, ExpectedBinding, HeaderError, ProofLimits, ProofRequest, TaskAssertionClaims, Valid,
    VerifyError, canonical_json,
};
use ed25519_dalek::{Signer as _, SigningKey};
use serde_json::{Value, json};

const PROOF: &str = include_str!("golden/device-proof-v1.canonical.json");
const DEVICE: &str = include_str!("golden/device-assertion-v1.canonical.json");
const TASK: &str = include_str!("golden/task-assertion-v1.canonical.json");

const SEED: [u8; 32] = [7; 32];
const PUBLIC_KEY: &str = "6kpsY-KcUgq-9VB7Ey7F-ZVHdq6-vnuSQh7qaRRG0iw";

const PROOF_SIGNATURES: [&str; 3] = [
    "f3ClBuuhBqdIb5c2rC2qkx5sAonZrQuX_8UfihwjvtGJJ86LjbaDh-B2zDdktKTqnFF58j4wGJszgdDPg-brCg",
    "1Tghi9xcKHgd4BMS_vkzH-cAJw0y-_4Ta3CeXmZA6KkcFe4MHqXJuuXhwXgNRRw8tyRDweKKKDc57I2VIfhMBA",
    "3XYPKBbhnPznduH5QA0qLqeJ0IT8wPA26opheMjiaDyvV52YNydqqHBEh0kGggFIpK8CdsB47WQjYPe4zVP_Cg",
];
const DEVICE_SIGNATURES: [&str; 2] = [
    "dBXRQuOQT5CNMc-bJoJTKa6eu8En-gq0arSdtaq-xT_wRX66zUBqtjrjhXBM85a4mBMK0pgT0Zwpb-Bl39oCDw",
    "j5KTrYTPU5rTQaw47O8PdUG04yZcLWicWN5Vfi4ytp_AK8H_IS5agN7mViY6kpcNRZZtgRWJpYglYZAaIMOcAA",
];
const TASK_SIGNATURES: [&str; 2] = [
    "8mWB0wnEg7M3RVlW3t5TI6ylrt8EULCk_AsFInaXeUfouHGJUxRxhiWRdYb2R9iNrf2FsBaPqqGOfXdFyVxzDw",
    "5O7l4quLWR253JOmhQJar6pwxkfZUZ5I4FQRrdRliJEb5fuP9Pvf4YWCxpLJFx7cIs_oMPXtlLFENMfozHrSCg",
];
/// Node's `base64url(JSON.stringify(envelope))` of the second proof case.
const PROOF_HEADER: &str = "eyJzY2hlbWEiOiJieW9rLWRldmljZS1wcm9vZi12MSIsImFsZ29yaXRobSI6ImVkMjU1MTkiLCJwcm90ZWN0ZWQiOnsidmVyc2lvbiI6MSwidGVuYW50SWQiOiJ0ZW5hbnQtYiIsInByb2R1Y3RJZCI6InByb2R1Y3QtYiIsImRldmljZUlkIjoiZGV2aWNlLTIiLCJrZXlJZCI6ImtleS0yIiwia2V5RXBvY2giOjcsInJlcXVlc3RJZCI6InJlcS0yIiwib3BlcmF0aW9uIjoic3RvcmFnZS5yZXNlcnZlIiwicmVzb3VyY2UiOiJyZXNlcnZhdGlvbi9yZXMtMSIsIm9wZXJhdGlvbklkIjoic3RvcmFnZS5jcmVhdGVSZXNlcnZhdGlvbiIsImJvZHlTaGEyNTYiOiJzaGEyNTY6Y2RjZGNkY2RjZGNkY2RjZGNkY2RjZGNkY2RjZGNkY2RjZGNkY2RjZGNkY2RjZGNkY2RjZGNkY2RjZGNkY2RjZCIsImJvZHlTaXplIjowLCJpc3N1ZWRBdCI6IjIwMjYtMDgtMDdUMTA6MDA6MDAuMDAwWiIsImV4cGlyZXNBdCI6IjIwMjYtMDgtMDdUMTA6MDU6MDAuMDAwWiIsIm5vbmNlIjoibi1hYmMifSwic2lnbmF0dXJlIjoiMVRnaGk5eGNLSGdkNEJNU192a3pILWNBSncweS1fNFRhM0NlWG1aQTZLa2NGZTRNSHFYSnV1WGh3WGdOUlJ3OHR5UkR3ZUtLS0RjNTdJMlZJZmhNQkEifQ";

/// 2026-08-12T04:45:00.000Z, the issue time of the assertion cases.
const ISSUED: i64 = 1_786_509_900_000;
/// 2026-08-07T10:00:00.000Z, the issue time of the proof cases.
const PROOF_ISSUED: i64 = 1_786_096_800_000;

fn key() -> DeviceSigningKey {
    DeviceSigningKey::from_seed(&SEED)
}

fn golden_claims(file: &str, case: usize) -> Value {
    serde_json::from_str::<Value>(file).unwrap()["cases"][case]["claims"].clone()
}

fn valid<C: Claims>(claims: &Value) -> Valid<C> {
    Valid::from_json(&claims.to_string()).unwrap()
}

fn signed<C: Claims>(claims: &Value) -> Envelope<C> {
    Envelope::sign(valid(claims), &key()).unwrap()
}

/// The envelope with other claims or signature, through the decoder as a peer would send it.
fn altered<C: Claims>(envelope: &Envelope<C>, pointer: &str, value: Value) -> Envelope<C> {
    let mut json: Value = serde_json::from_str(&envelope.encode().unwrap()).unwrap();
    *json.pointer_mut(pointer).unwrap() = value;
    Envelope::decode(&json.to_string()).unwrap()
}

fn flipped(signature: &str) -> String {
    let first = if signature.starts_with('A') { "B" } else { "A" };
    format!("{first}{}", &signature[1..])
}

fn reproduces<C: Claims>(file: &str, signatures: &[&str]) {
    let golden: Value = serde_json::from_str(file).unwrap();
    assert_eq!(golden["schema"], C::SCHEMA);
    assert_eq!(golden["domainPrefix"], C::DOMAIN_PREFIX);
    let cases = golden["cases"].as_array().unwrap();
    assert_eq!(cases.len(), signatures.len());
    for (case, signature) in cases.iter().zip(signatures) {
        let claims = valid::<C>(&case["claims"]);
        assert_eq!(claims.canonical_json().unwrap(), case["canonicalJson"]);
        let input = claims.signing_input().unwrap();
        assert_eq!(input, case["signingInputUtf8"].as_str().unwrap().as_bytes());
        let hex: String = input.iter().map(|byte| format!("{byte:02x}")).collect();
        assert_eq!(hex, case["signingInputHex"]);

        let envelope = Envelope::sign(claims, &key()).unwrap();
        assert_eq!(envelope.signature(), *signature);
        let text = envelope.encode().unwrap();
        assert_eq!(Envelope::<C>::decode(&text).unwrap(), envelope);
    }
}

#[test]
fn every_golden_case_matches_byte_for_byte() {
    assert_eq!(key().public_key(), PUBLIC_KEY);
    reproduces::<DeviceProofClaims>(PROOF, &PROOF_SIGNATURES);
    reproduces::<DeviceAssertionClaims>(DEVICE, &DEVICE_SIGNATURES);
    reproduces::<TaskAssertionClaims>(TASK, &TASK_SIGNATURES);
}

#[test]
fn the_proof_header_matches_the_typescript_value() {
    let envelope = signed::<DeviceProofClaims>(&golden_claims(PROOF, 1));
    assert_eq!(envelope.encode_header().unwrap(), PROOF_HEADER);
    assert_eq!(Envelope::decode_header(PROOF_HEADER).unwrap(), envelope);
    for header in ["", "e30=", "e", &"A".repeat(16 * 1024 + 1)] {
        let refused = Envelope::<DeviceProofClaims>::decode_header(header);
        assert!(matches!(refused, Err(DecodeError::Header)), "{header:.20}");
    }
    let mut claims = golden_claims(PROOF, 1);
    claims["resource"] = json!("r".repeat(16 * 1024));
    let refused = signed::<DeviceProofClaims>(&claims).encode_header();
    assert!(matches!(refused, Err(HeaderError::TooLong)), "{refused:?}");
}

#[test]
fn canonical_json_orders_by_utf16_and_admits_only_safe_integers() {
    // U+10000 is the surrogate pair D800 DC00, so it sorts before U+E000. In UTF-8 it sorts after.
    let value =
        json!({"\u{e000}": 1.0, "\u{10000}": -0.0, "a": [null, true, -9_007_199_254_740_991_i64]});
    assert_eq!(
        canonical_json(&value).unwrap(),
        "{\"a\":[null,true,-9007199254740991],\"\u{10000}\":0,\"\u{e000}\":1}"
    );
    assert_eq!(
        canonical_json(&json!("\u{8}\t\n\u{c}\r\u{1f}\"\\/\u{7f}\u{2028}")).unwrap(),
        "\"\\b\\t\\n\\f\\r\\u001f\\\"\\\\/\u{7f}\u{2028}\""
    );
    for refused in [
        json!(1.5),
        json!(9_007_199_254_740_992_u64),
        json!(-9_007_199_254_740_992_i64),
        json!(1e300),
    ] {
        assert!(
            canonical_json(&json!({ "a": refused })).is_err(),
            "{refused}"
        );
    }
}

/// Sets one claim, or removes it when `value` is `None`.
fn refusal<C: Claims>(base: &Value, pointer: &str, value: Option<Value>) -> Option<String> {
    let mut claims = base.clone();
    let (parent, name) = pointer.rsplit_once('/').unwrap();
    let parent = claims.pointer_mut(parent).unwrap().as_object_mut().unwrap();
    match value {
        Some(value) => parent.insert(name.to_owned(), value),
        None => parent.remove(name),
    };
    match Valid::<C>::from_json(&claims.to_string()) {
        Ok(_) => None,
        Err(DecodeError::Claim(error)) => Some(error.0.to_owned()),
        Err(DecodeError::Json(_)) => Some("json".to_owned()),
        Err(other) => panic!("{other}"),
    }
}

fn check_rules<C: Claims>(base: &Value, cases: &[(&str, Option<Value>, Option<&str>)]) {
    for (pointer, value, expected) in cases {
        assert_eq!(
            refusal::<C>(base, pointer, value.clone()).as_deref(),
            *expected,
            "{pointer} = {value:?}"
        );
    }
}

#[test]
fn proof_claims_follow_the_typescript_schema() {
    let base = golden_claims(PROOF, 0);
    let ok = None;
    check_rules::<DeviceProofClaims>(
        &base,
        &[
            ("/version", Some(json!(1.0)), ok),
            ("/version", Some(json!(2)), Some("version")),
            ("/tenantId", Some(json!("")), Some("tenantId")),
            ("/resource", Some(json!("")), Some("resource")),
            ("/keyEpoch", Some(json!(-1)), Some("json")),
            ("/bodySize", Some(json!(1.5)), Some("json")),
            (
                "/bodySize",
                Some(json!(9_007_199_254_740_992_u64)),
                Some("json"),
            ),
            ("/method", Some(json!("put")), Some("method")),
            ("/path", Some(json!("byok")), Some("path")),
            ("/path", None, Some("method and path")),
            ("/operationId", Some(json!("op")), Some("request binding")),
            ("/nonce", Some(json!("")), Some("nonce")),
            ("/nonce", Some(Value::Null), Some("json")),
            ("/extra", Some(json!(1)), Some("json")),
            (
                "/bodySha256",
                Some(json!(format!("sha256:{}", "AB".repeat(32)))),
                Some("bodySha256"),
            ),
            (
                "/issuedAt",
                Some(json!("2026-08-07T10:00:00+00:00")),
                Some("issuedAt"),
            ),
            (
                "/issuedAt",
                Some(json!("2026-08-07T10:00Z")),
                Some("issuedAt"),
            ),
            (
                "/issuedAt",
                Some(json!("2026-02-29T10:00:00Z")),
                Some("issuedAt"),
            ),
            (
                "/issuedAt",
                Some(json!("2026-08-07T24:00:00Z")),
                Some("issuedAt"),
            ),
            (
                "/issuedAt",
                Some(json!("2026-08-07T10:00:00.Z")),
                Some("issuedAt"),
            ),
            ("/expiresAt", Some(json!("soon")), Some("expiresAt")),
        ],
    );
    let mut bare = base;
    bare.as_object_mut().unwrap().remove("method");
    bare.as_object_mut().unwrap().remove("path");
    check_rules::<DeviceProofClaims>(&bare, &[("/nonce", None, Some("request binding"))]);
}

#[test]
fn assertion_claims_follow_the_typescript_schema() {
    let ok = None;
    let audience = Some("audience");
    let agent = Some("agentRef.agentId");
    let revision = Some("agentRef.profileRevision");
    let toolset = Some("toolsetId");
    check_rules::<DeviceAssertionClaims>(
        &golden_claims(DEVICE, 0),
        &[
            ("/issuer", Some(json!("")), Some("issuer")),
            ("/audience", Some(json!("a".repeat(256))), ok),
            ("/audience", Some(json!("a".repeat(257))), audience),
            // 86 code units, 258 bytes: the bound is in bytes.
            ("/audience", Some(json!("受".repeat(86))), audience),
            ("/jti", Some(json!("A".repeat(21))), Some("jti")),
            (
                "/jti",
                Some(json!(format!("{}=", "A".repeat(21)))),
                Some("jti"),
            ),
            ("/expiresAt", None, Some("json")),
            ("/taskId", Some(json!("task-1")), Some("json")),
        ],
    );
    check_rules::<TaskAssertionClaims>(
        &golden_claims(TASK, 0),
        &[
            ("/taskId", Some(json!("")), Some("taskId")),
            ("/agentRef/extra", Some(json!(1)), Some("json")),
            ("/agentRef/agentId", Some(json!("a".repeat(160))), ok),
            ("/agentRef/agentId", Some(json!("a".repeat(161))), agent),
            ("/agentRef/agentId", Some(json!("..")), agent),
            ("/agentRef/agentId", Some(json!("a/b")), agent),
            ("/agentRef/agentId", Some(json!("a.")), agent),
            ("/agentRef/agentId", Some(json!("a ")), agent),
            ("/agentRef/agentId", Some(json!("Con.txt")), agent),
            ("/agentRef/agentId", Some(json!("LPT9")), agent),
            ("/agentRef/agentId", Some(json!("com0")), ok),
            ("/agentRef/agentId", Some(json!("a\u{1}b")), agent),
            (
                "/agentRef/profileRevision",
                Some(json!("受".repeat(54))),
                revision,
            ),
            ("/agentRef/profileRevision", Some(json!("")), revision),
            ("/toolsetId", Some(json!("a".repeat(128))), ok),
            ("/toolsetId", Some(json!("a".repeat(129))), toolset),
            ("/toolsetId", Some(json!("Acme.read")), toolset),
            ("/toolsetId", Some(json!("acme.read.")), toolset),
            ("/toolsetId", Some(json!("acme..read")), toolset),
        ],
    );
}

#[test]
fn an_envelope_is_strict_about_its_kind_and_encoding() {
    let device = signed::<DeviceAssertionClaims>(&golden_claims(DEVICE, 0));
    let task = signed::<TaskAssertionClaims>(&golden_claims(TASK, 0));
    let text = device.encode().unwrap();
    let decode = |text: &str| Envelope::<DeviceAssertionClaims>::decode(text).unwrap_err();

    assert!(matches!(
        decode(&task.encode().unwrap()),
        DecodeError::Schema
    ));
    assert!(matches!(
        decode(&text.replace("\"ed25519\"", "\"rsa\"")),
        DecodeError::Algorithm
    ));
    assert!(matches!(
        decode(&text.replacen('{', "{\"extra\":1,", 1)),
        DecodeError::Json(_)
    ));
    let signature = device.signature();
    for broken in [&signature[..85], &format!("{}=", &signature[..85])] {
        let refused = decode(&text.replace(signature, broken));
        assert!(
            matches!(refused, DecodeError::SignatureEncoding),
            "{broken}"
        );
    }

    // TypeScript takes objects only; a derived struct would also read these arrays by position.
    let by_position = |object: &Value, names: &[&str]| -> Value {
        names.iter().map(|name| object[*name].clone()).collect()
    };
    let members = ["schema", "algorithm", "protected", "signature"];
    let envelope: Value = serde_json::from_str(&text).unwrap();
    let refused =
        Envelope::<DeviceAssertionClaims>::decode(&by_position(&envelope, &members).to_string());
    assert!(matches!(refused, Err(DecodeError::Json(_))), "{refused:?}");
    let proof = signed::<DeviceProofClaims>(&golden_claims(PROOF, 0));
    let proof: Value = serde_json::from_str(&proof.encode().unwrap()).unwrap();
    let header = URL_SAFE_NO_PAD.encode(by_position(&proof, &members).to_string());
    let refused = Envelope::<DeviceProofClaims>::decode_header(&header);
    assert!(matches!(refused, Err(DecodeError::Json(_))), "{refused:?}");
    let names = [
        "version",
        "issuer",
        "productId",
        "deviceId",
        "audience",
        "jti",
        "issuedAt",
        "expiresAt",
    ];
    let protected = by_position(&envelope["protected"], &names).to_string();
    let refused = Valid::<DeviceAssertionClaims>::from_json(&protected);
    assert!(matches!(refused, Err(DecodeError::Json(_))), "protected");
    let mut nested = golden_claims(TASK, 0);
    nested["agentRef"] = by_position(&nested["agentRef"], &["agentId", "profileRevision"]);
    let refused = Valid::<TaskAssertionClaims>::from_json(&nested.to_string());
    assert!(matches!(refused, Err(DecodeError::Json(_))), "agentRef");
}

fn row<'a>(tenant_id: &'a str, product_id: &'a str, device_id: &'a str) -> DeviceKeyRow<'a> {
    DeviceKeyRow {
        tenant_id,
        product_id,
        device_id,
        public_key: PUBLIC_KEY,
        proof_key_id: "key-1",
        proof_key_epoch: 3,
        revoked: false,
    }
}

const EXPECTED: ExpectedBinding<'static> = ExpectedBinding {
    issuer: "https://api.example.com",
    product_id: "product-a",
    audience: "salesko-api",
};

/// Keys that must never verify: wrong length, padding, not a point, and the identity point.
const MALFORMED_KEYS: [&str; 4] = [
    "abc",
    "6kpsY-KcUgq-9VB7Ey7F-ZVHdq6-vnuSQh7qaRRG0i=",
    "AgAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
    "AQAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
];

#[test]
fn an_assertion_verifies_only_under_its_row_deployment_and_window() {
    // The golden window is two minutes.
    let envelope = signed::<DeviceAssertionClaims>(&golden_claims(DEVICE, 0));
    let good = row("tenant-a", "product-a", "device-1");
    let at = |now| envelope.verify(&EXPECTED, &good, now, 300_000);
    assert_eq!(at(ISSUED), Ok(()));
    assert_eq!(at(ISSUED + 119_999), Ok(()));
    assert_eq!(at(ISSUED - 1), Err(VerifyError::NotYetValid));
    assert_eq!(at(ISSUED + 120_000), Err(VerifyError::Expired));

    let now = ISSUED + 1;
    for (row, error) in [
        (row(" t", "product-a", "device-1"), VerifyError::Tenant),
        (
            row("tenant-a", "product-b", "device-1"),
            VerifyError::Product,
        ),
        (
            row("tenant-a", "product-a", "device-2"),
            VerifyError::Device,
        ),
        (
            DeviceKeyRow {
                revoked: true,
                ..good
            },
            VerifyError::Revoked,
        ),
    ] {
        assert_eq!(envelope.verify(&EXPECTED, &row, now, 300_000), Err(error));
    }
    for public_key in MALFORMED_KEYS {
        let row = DeviceKeyRow { public_key, ..good };
        let refused = envelope.verify(&EXPECTED, &row, now, 300_000);
        assert_eq!(refused, Err(VerifyError::MalformedKey), "{public_key}");
    }
    let other = DeviceSigningKey::from_seed(&[8; 32]).public_key();
    let wrong_key = DeviceKeyRow {
        public_key: &other,
        ..good
    };
    assert_eq!(
        envelope.verify(&EXPECTED, &wrong_key, now, 300_000),
        Err(VerifyError::Signature)
    );

    for (expected, error) in [
        (
            ExpectedBinding {
                issuer: "https://b.example.com",
                ..EXPECTED
            },
            VerifyError::Issuer,
        ),
        (
            ExpectedBinding {
                product_id: "product-b",
                ..EXPECTED
            },
            VerifyError::Product,
        ),
        (
            ExpectedBinding {
                audience: "other",
                ..EXPECTED
            },
            VerifyError::Audience,
        ),
        (
            ExpectedBinding {
                audience: " salesko-api",
                ..EXPECTED
            },
            VerifyError::Expected,
        ),
    ] {
        assert_eq!(envelope.verify(&expected, &good, now, 300_000), Err(error));
    }
    for (limit, error) in [
        (0, VerifyError::Limits),
        (300_001, VerifyError::Limits),
        (119_999, VerifyError::Lifetime),
    ] {
        assert_eq!(envelope.verify(&EXPECTED, &good, now, limit), Err(error));
    }

    for (pointer, value) in [
        ("/protected/jti", json!("B".repeat(22))),
        ("/signature", json!(flipped(envelope.signature()))),
    ] {
        let tampered = altered(&envelope, pointer, value);
        let refused = tampered.verify(&EXPECTED, &good, now, 300_000);
        assert_eq!(refused, Err(VerifyError::Signature), "{pointer}");
    }
    let inverted = altered(
        &envelope,
        "/protected/expiresAt",
        json!("2026-08-12T04:45:00Z"),
    );
    assert_eq!(
        inverted.verify(&EXPECTED, &good, now, 300_000),
        Err(VerifyError::ExpiryOrder)
    );
    // Node's `Date.parse`, across a leap day, a year end and a March of a 400-year.
    for (issued_at, expires_at, millis) in [
        (
            "2024-02-29T23:59:59.9999Z",
            "2024-03-01T00:00:01Z",
            1_709_251_199_999,
        ),
        (
            "2027-01-01T00:00:00Z",
            "2027-01-01T00:00:01Z",
            1_798_761_600_000,
        ),
        (
            "2000-03-01T00:00:00.5Z",
            "2000-03-01T00:00:01Z",
            951_868_800_500,
        ),
    ] {
        let mut claims = golden_claims(DEVICE, 0);
        claims["issuedAt"] = json!(issued_at);
        claims["expiresAt"] = json!(expires_at);
        let envelope = signed::<DeviceAssertionClaims>(&claims);
        let at = |now| envelope.verify(&EXPECTED, &good, now, 300_000);
        assert_eq!(at(millis - 1), Err(VerifyError::NotYetValid), "{issued_at}");
        assert_eq!(at(millis), Ok(()), "{issued_at}");
    }
}

#[test]
fn a_task_assertion_signs_its_task_bindings() {
    let envelope = signed::<TaskAssertionClaims>(&golden_claims(TASK, 0));
    let good = row("tenant-a", "product-a", "device-1");
    let verify = |envelope: &Envelope<TaskAssertionClaims>, now| {
        envelope.verify(&EXPECTED, &good, now, 300_000)
    };
    assert_eq!(verify(&envelope, ISSUED), Ok(()));
    assert_eq!(
        verify(&envelope, ISSUED + 120_000),
        Err(VerifyError::Expired)
    );
    for (pointer, value) in [
        ("/protected/taskId", json!("task-2")),
        ("/protected/agentRef/profileRevision", json!("rev-2")),
        ("/protected/toolsetId", json!("salesko.propose.v1")),
    ] {
        let tampered = altered(&envelope, pointer, value);
        assert_eq!(
            verify(&tampered, ISSUED),
            Err(VerifyError::Signature),
            "{pointer}"
        );
    }
}

const BODY: &[u8] = b"{}";
const REQUEST: ProofRequest<'static> = ProofRequest {
    method: "PUT",
    path: "/byok/records/task.terminal/task-1",
    operation: "truth.write",
    resource: "task/task-1",
    body: BODY,
};

/// The first golden case, bound to a real body.
fn proof_claims() -> Value {
    let mut claims = golden_claims(PROOF, 0);
    claims["keyEpoch"] = json!(3);
    claims["bodySize"] = json!(2);
    claims["bodySha256"] =
        json!("sha256:44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a");
    claims
}

#[test]
fn a_proof_verifies_only_for_its_request_row_and_window() {
    let envelope = signed::<DeviceProofClaims>(&proof_claims());
    let good = row("tenant-a", "product-a", "device-1");
    let at = |now| envelope.verify(&REQUEST, &good, now, ProofLimits::default());
    assert_eq!(at(PROOF_ISSUED), Ok(()));
    assert_eq!(at(PROOF_ISSUED - 60_000), Ok(()));
    assert_eq!(at(PROOF_ISSUED + 60_000), Ok(()));
    assert_eq!(at(PROOF_ISSUED - 60_001), Err(VerifyError::NotYetValid));
    assert_eq!(at(PROOF_ISSUED + 60_001), Err(VerifyError::Expired));

    let verify = |request: &ProofRequest<'_>, row: &DeviceKeyRow<'_>| {
        envelope.verify(request, row, PROOF_ISSUED, ProofLimits::default())
    };
    for (request, error) in [
        (
            ProofRequest {
                operation: "o",
                ..REQUEST
            },
            VerifyError::Operation,
        ),
        (
            ProofRequest {
                resource: "r",
                ..REQUEST
            },
            VerifyError::Resource,
        ),
        (
            ProofRequest {
                method: "POST",
                ..REQUEST
            },
            VerifyError::Method,
        ),
        (
            ProofRequest {
                path: "/x",
                ..REQUEST
            },
            VerifyError::Path,
        ),
        (
            ProofRequest {
                body: b"{ }",
                ..REQUEST
            },
            VerifyError::BodySize,
        ),
        (
            ProofRequest {
                body: b"[]",
                ..REQUEST
            },
            VerifyError::BodyHash,
        ),
    ] {
        assert_eq!(verify(&request, &good), Err(error));
    }
    for (row, error) in [
        (
            row("tenant-b", "product-a", "device-1"),
            VerifyError::Tenant,
        ),
        (
            row("tenant-a", "product-b", "device-1"),
            VerifyError::Product,
        ),
        (
            row("tenant-a", "product-a", "device-2"),
            VerifyError::Device,
        ),
        (
            DeviceKeyRow {
                revoked: true,
                ..good
            },
            VerifyError::Revoked,
        ),
        (
            DeviceKeyRow {
                proof_key_id: "key-2",
                ..good
            },
            VerifyError::KeyId,
        ),
        (
            DeviceKeyRow {
                proof_key_epoch: 4,
                ..good
            },
            VerifyError::KeyEpoch,
        ),
        (
            DeviceKeyRow {
                public_key: MALFORMED_KEYS[0],
                ..good
            },
            VerifyError::MalformedKey,
        ),
    ] {
        assert_eq!(verify(&REQUEST, &row), Err(error));
    }

    let tampered = altered(&envelope, "/protected/requestId", json!("req-2"));
    assert_eq!(
        tampered.verify(&REQUEST, &good, PROOF_ISSUED, ProofLimits::default()),
        Err(VerifyError::Signature)
    );

    let by_operation_id = signed::<DeviceProofClaims>(&golden_claims(PROOF, 1));
    let request = ProofRequest {
        operation: "storage.reserve",
        resource: "reservation/res-1",
        ..REQUEST
    };
    assert_eq!(
        by_operation_id.verify(&request, &good, PROOF_ISSUED, ProofLimits::default()),
        Err(VerifyError::OperationId)
    );

    for limits in [
        ProofLimits {
            clock_skew_ms: 300_001,
            ..ProofLimits::default()
        },
        ProofLimits {
            max_lifetime_ms: 900_001,
            ..ProofLimits::default()
        },
    ] {
        let refused = envelope.verify(&REQUEST, &good, PROOF_ISSUED, limits);
        assert_eq!(refused, Err(VerifyError::Limits));
    }

    // Expiry, with the default five minutes of lifetime and one of skew.
    for (expires_at, now, expected) in [
        ("2026-08-07T10:00:00Z", PROOF_ISSUED + 60_000, Ok(())),
        (
            "2026-08-07T09:59:59Z",
            PROOF_ISSUED,
            Err(VerifyError::ExpiryOrder),
        ),
        (
            "2026-08-07T10:05:00.001Z",
            PROOF_ISSUED,
            Err(VerifyError::Lifetime),
        ),
        (
            "2026-08-07T10:00:00Z",
            PROOF_ISSUED + 60_001,
            Err(VerifyError::Expired),
        ),
    ] {
        let mut claims = proof_claims();
        claims["expiresAt"] = json!(expires_at);
        let limits = ProofLimits::default();
        let envelope = signed::<DeviceProofClaims>(&claims);
        assert_eq!(
            envelope.verify(&REQUEST, &good, now, limits),
            expected,
            "{expires_at}"
        );
    }
}

/// The signature over `claims` under another kind's domain prefix.
fn foreign<C: Claims>(envelope: &Envelope<C>, prefix: &str) -> Envelope<C> {
    let input = [prefix, &envelope.claims().canonical_json().unwrap()].concat();
    let signature = SigningKey::from_bytes(&SEED).sign(input.as_bytes());
    let text = URL_SAFE_NO_PAD.encode(signature.to_bytes());
    altered(envelope, "/signature", json!(text))
}

#[test]
fn a_signature_of_one_domain_fails_in_the_others() {
    let prefixes = [
        DeviceProofClaims::DOMAIN_PREFIX,
        DeviceAssertionClaims::DOMAIN_PREFIX,
        TaskAssertionClaims::DOMAIN_PREFIX,
    ];
    let proof = signed::<DeviceProofClaims>(&proof_claims());
    let device = signed::<DeviceAssertionClaims>(&golden_claims(DEVICE, 0));
    let task = signed::<TaskAssertionClaims>(&golden_claims(TASK, 0));
    let good = row("tenant-a", "product-a", "device-1");
    let limits = ProofLimits::default();
    for prefix in prefixes {
        let results = [
            (
                DeviceProofClaims::DOMAIN_PREFIX,
                foreign(&proof, prefix).verify(&REQUEST, &good, PROOF_ISSUED, limits),
            ),
            (
                DeviceAssertionClaims::DOMAIN_PREFIX,
                foreign(&device, prefix).verify(&EXPECTED, &good, ISSUED, 300_000),
            ),
            (
                TaskAssertionClaims::DOMAIN_PREFIX,
                foreign(&task, prefix).verify(&EXPECTED, &good, ISSUED, 300_000),
            ),
        ];
        for (own, result) in results {
            let expected = if own == prefix {
                Ok(())
            } else {
                Err(VerifyError::Signature)
            };
            assert_eq!(result, expected, "{prefix:?} as {own:?}");
        }
    }
}

#[test]
fn the_private_key_never_reaches_debug_output() {
    assert_eq!(format!("{:?}", key()), "DeviceSigningKey(..)");
}
