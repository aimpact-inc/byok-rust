//! Writes `tests/golden/sealed-content-v2.json`: the contents and blobs of the TypeScript vectors as
//! version 2, with the signature of the sender. `tests/golden/README.md` says how to run it.
//!
//! It takes every plaintext, salt, nonce and defect from the version 1 files, opens and seals with the
//! primitives alone, and calls the crate for canonical JSON only. So the tests compare two
//! implementations. ECDSA is deterministic here (RFC 6979), so every run writes the same bytes.
//! Every key is a test key that the version 1 files hold.

#![allow(clippy::unwrap_used)]

use std::collections::BTreeMap;

use aes_gcm::Aes256Gcm;
use aes_gcm::aead::{Aead as _, KeyInit as _, Payload};
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use byok_wire::proof::canonical_json;
use hkdf::Hkdf;
use p256::ecdsa::signature::Signer as _;
use p256::ecdsa::{Signature, SigningKey};
use serde_json::{Map, Value, json};
use sha2::{Digest as _, Sha256};

const PAYLOAD: &str = include_str!("../tests/golden/sealed-payload-v1.json");
const CASES: &str = include_str!("../tests/golden/sealed-cases-v1.json");

/// What a content is signed over: this, the associated data, the salt, the nonce and the SHA-256 of
/// the ciphertext.
const DOMAIN: &[u8] = b"byok-sealed-content-v2\n";

fn text(value: &Value) -> &str {
    value.as_str().unwrap()
}

fn unbase64(value: &Value) -> Vec<u8> {
    URL_SAFE_NO_PAD.decode(text(value)).unwrap()
}

fn unhex(value: &Value) -> Vec<u8> {
    let text = text(value);
    (0..text.len() / 2)
        .map(|index| u8::from_str_radix(&text[2 * index..][..2], 16).unwrap())
        .collect()
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn list(value: &Value) -> &Vec<Value> {
    value.as_array().unwrap()
}

/// `last` is `contentMac` for a content and `fieldPath` for a blob.
fn associated_data(
    version: i64,
    header: &Value,
    binding: &Value,
    padded_length: &Value,
    last: (&str, &Value),
) -> Vec<u8> {
    let mut data = binding.as_object().unwrap().clone();
    for (name, value) in [
        ("v", &json!(version)),
        ("suite", &header["suite"]),
        ("category", &header["category"]),
        ("scopeId", &header["scope"]["id"]),
        ("epoch", &header["scope"]["epoch"]),
        ("keyId", &header["scope"]["keyId"]),
        ("chainHead", &header["chainHead"]),
        ("sender", &header["sender"]),
        ("paddedLength", padded_length),
        last,
    ] {
        data.insert(name.to_owned(), value.clone());
    }
    canonical_json(&Value::Object(data)).unwrap().into_bytes()
}

struct Generator {
    /// By member id.
    signers: BTreeMap<String, SigningKey>,
}

impl Generator {
    fn cipher(key: &[u8], salt: &[u8]) -> Aes256Gcm {
        let mut derived = [0; 32];
        let kdf = Hkdf::<Sha256>::new(Some(salt), key);
        kdf.expand(b"byok-sdk.sealed.v1.enc", &mut derived).unwrap();
        Aes256Gcm::new(&derived.into())
    }

    /// The same frame under the associated data of version 2. A case whose header or binding is wrong
    /// on purpose does not open as version 1, and keeps its ciphertext.
    fn again(
        key: &[u8],
        (salt, nonce): (&[u8], &[u8]),
        old: &[u8],
        new: &[u8],
        ciphertext: Vec<u8>,
    ) -> Vec<u8> {
        let cipher = Self::cipher(key, salt);
        let nonce: [u8; 12] = nonce.try_into().unwrap();
        let sealed = Payload {
            msg: &ciphertext,
            aad: old,
        };
        match cipher.decrypt(&nonce.into(), sealed) {
            Ok(frame) => {
                let msg = &frame[..];
                let sealed = cipher.encrypt(&nonce.into(), Payload { msg, aad: new });
                sealed.unwrap()
            }
            Err(_) => ciphertext,
        }
    }

    /// A long frame is not in the version 1 file, which has only the digest of its ciphertext.
    fn long(key: &[u8], header: &Value, aad: &[u8], content: &[u8]) -> Vec<u8> {
        let mut frame = u32::try_from(content.len()).unwrap().to_be_bytes().to_vec();
        frame.extend(content);
        frame.resize(header["paddedLength"].as_u64().unwrap() as usize, 0);
        let nonce: [u8; 12] = unbase64(&header["nonce"]).try_into().unwrap();
        let msg = &frame[..];
        let cipher = Self::cipher(key, &unbase64(&header["salt"]));
        cipher.encrypt(&nonce.into(), Payload { msg, aad }).unwrap()
    }

    /// `ciphertext` is that of version 1, or the plaintext when the file has no ciphertext.
    fn content(
        &self,
        key: &[u8],
        case: &Value,
        ciphertext: Result<Vec<u8>, String>,
    ) -> (Value, Vec<u8>, Vec<u8>) {
        let (header, binding) = (&case["header"], &case["binding"]);
        let aad = |version| {
            let mac = ("contentMac", &header["contentMac"]);
            associated_data(version, header, binding, &header["paddedLength"], mac)
        };
        let (salt, nonce) = (unbase64(&header["salt"]), unbase64(&header["nonce"]));
        let new = aad(2);
        let ciphertext = match ciphertext {
            Ok(old) => Self::again(key, (&salt, &nonce), &aad(1), &new, old),
            Err(content) => Self::long(key, header, &new, content.as_bytes()),
        };
        let input = [&new, &salt, &nonce, &Sha256::digest(&ciphertext)[..]].concat();
        let mut header = header.clone();
        header["v"] = json!(2);
        header["sig"] = json!(self.sign(text(&header["sender"]), &[DOMAIN, &input].concat()));
        (header, ciphertext, input)
    }

    fn sign(&self, member: &str, message: &[u8]) -> String {
        let signature: Signature = self.signers[member].sign(message);
        URL_SAFE_NO_PAD.encode(signature.to_bytes())
    }

    fn blob(key: &[u8], outer: &Value, blob: &Value, decode: fn(&Value) -> Vec<u8>) -> Vec<u8> {
        let params = &blob["params"];
        let aad = |version| {
            let path = ("fieldPath", &blob["fieldPath"]);
            let (header, binding) = (&outer["header"], &outer["binding"]);
            associated_data(version, header, binding, &params["paddedLength"], path)
        };
        let (salt, nonce) = (unbase64(&params["salt"]), unbase64(&params["nonce"]));
        match blob.get("bytesLength") {
            Some(length) => {
                let bytes: Vec<u8> = (0..length.as_u64().unwrap())
                    .map(|index| (index * 31 + 7) as u8)
                    .collect();
                Self::long(key, params, &aad(2), &bytes)
            }
            None => {
                let old = decode(&blob["ciphertext"]);
                Self::again(key, (&salt, &nonce), &aad(1), &aad(2), old)
            }
        }
    }
}

fn put(case: &mut Value, header: Value, ciphertext: &[u8]) {
    case["header"] = header;
    if ciphertext.len() > 4096 {
        case["ciphertextSha256"] = json!(hex(&Sha256::digest(ciphertext)));
    } else {
        case["ciphertext"] = json!(URL_SAFE_NO_PAD.encode(ciphertext));
    }
}

fn main() {
    let payload: Value = serde_json::from_str(PAYLOAD).unwrap();
    let cases: Value = serde_json::from_str(CASES).unwrap();
    let mut generator = Generator {
        signers: BTreeMap::new(),
    };
    for member in list(&payload["members"]) {
        let key = SigningKey::from_slice(&unbase64(&member["signing"]["d"])).unwrap();
        let id = text(&member["memberId"]).to_owned();
        generator.signers.insert(id, key);
    }
    let record: Value = serde_json::from_str(text(&cases["records"]["client"])).unwrap();
    let client = SigningKey::from_slice(&unbase64(&record["signingJwk"]["d"])).unwrap();
    let id = text(&cases["contentBases"]["task"]["header"]["sender"]).to_owned();
    generator.signers.insert(id, client);

    let mut out: Vec<(&str, Vec<Value>)> = Vec::new();
    let key = unhex(&payload["scopeKey"]["key"]);
    for section in ["sealed", "craftedOpenFailures", "policyOpenFailures"] {
        let sealed = list(&payload[section]).iter().map(|case| {
            let old = match case.get("ciphertext") {
                Some(ciphertext) => Ok(unhex(ciphertext)),
                None => {
                    let fill = &case["plaintextFill"];
                    let run = text(&fill["unit"]).repeat(fill["count"].as_u64().unwrap() as usize);
                    Err(json!({ text(&fill["key"]): run }).to_string())
                }
            };
            let (header, ciphertext, input) = generator.content(&key, case, old);
            let mut case = case.clone();
            let members = case.as_object_mut().unwrap();
            for stale in ["aad", "macInput", "ciphertext", "ciphertextSha256"] {
                members.remove(stale);
            }
            put(&mut case, header, &ciphertext);
            if section == "sealed" {
                case["signed"] = json!(hex(&input));
            }
            case
        });
        out.push((section, sealed.collect()));
    }
    let blobs = list(&payload["blobs"]).iter().map(|blob| {
        let outer = list(&payload["sealed"]).iter();
        let outer = outer.clone().find(|case| case["name"] == blob["outer"]);
        let ciphertext = Generator::blob(&key, outer.unwrap(), blob, unhex);
        let mut blob = blob.clone();
        let members = blob.as_object_mut().unwrap();
        for stale in ["aad", "ciphertext", "ciphertextSha256"] {
            members.remove(stale);
        }
        blob["contentHash"] = json!(format!("sha256:{}", hex(&Sha256::digest(&ciphertext))));
        if ciphertext.len() <= 4096 {
            blob["ciphertext"] = json!(URL_SAFE_NO_PAD.encode(&ciphertext));
        }
        blob
    });
    out.push(("blobs", blobs.collect()));

    // The edits of the version 1 file apply to these too.
    let key = unhex(&cases["scopeKey"]);
    let bases = cases["contentBases"].as_object().unwrap();
    let mut new_bases = Map::new();
    for (name, base) in bases {
        let mut base = base.clone();
        let old = Ok(unbase64(&base["ciphertext"]));
        let (header, ciphertext, _) = generator.content(&key, &base, old);
        put(&mut base, header, &ciphertext);
        new_bases.insert(name.clone(), base);
    }
    let plaintexts = list(&cases["plaintexts"]).iter().map(|case| {
        let whole = json!({ "header": case["header"], "binding": bases["task"]["binding"] });
        let old = Ok(unbase64(&case["ciphertext"]));
        let (header, ciphertext, _) = generator.content(&key, &whole, old);
        let mut case = case.clone();
        put(&mut case, header, &ciphertext);
        case
    });
    out.push(("plaintexts", plaintexts.collect()));
    let mut blob = cases["blobBase"].clone();
    let ciphertext = Generator::blob(&key, &blob, &blob, unbase64);
    blob["header"] = new_bases["task"]["header"].clone();
    blob["contentHash"] = json!(format!("sha256:{}", hex(&Sha256::digest(&ciphertext))));
    blob["ciphertext"] = json!(URL_SAFE_NO_PAD.encode(&ciphertext));

    // Another member signs exactly what the client would have, and the client signs without the domain.
    let task = &bases["task"];
    let old = Ok(unbase64(&task["ciphertext"]));
    let (_, _, input) = generator.content(&key, task, old);
    let device = text(&list(&payload["members"])[1]["memberId"]);
    let own = text(&task["header"]["sender"]);
    let forged = [
        (
            "another member",
            generator.sign(device, &[DOMAIN, &input].concat()),
        ),
        ("no domain", generator.sign(own, &input)),
    ];
    let forged = forged.map(|(name, sig)| json!({ "name": name, "sig": sig }));
    out.push(("forgedSignatures", forged.to_vec()));

    let note = "Version 2 of the sealed content. Test values only. See README.md.";
    println!("{{\n\"note\": {},", json!(note));
    println!("\"contentBases\": {},", Value::Object(new_bases));
    println!("\"blobBase\": {blob},");
    let sections: Vec<_> = out
        .iter()
        .map(|(name, items)| {
            let items: Vec<_> = items.iter().map(Value::to_string).collect();
            format!("\"{name}\": [\n{}\n]", items.join(",\n"))
        })
        .collect();
    println!("{}\n}}", sections.join(",\n"));
}
