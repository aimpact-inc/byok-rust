//! Members, sealed contents and provider secrets against the vectors and verdicts of the
//! TypeScript SDK. The contents are its plaintexts and defects under version 2, which
//! `examples/sealed_vectors.rs` sealed.

#![allow(clippy::unwrap_used)]

mod support;

use std::collections::BTreeMap;
use std::sync::LazyLock;

use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use byok_wire::hpke::{P256PrivateKey, P256PublicKey};
use byok_wire::member::http::{ClientRelay, Registration};
use byok_wire::member::{
    AnchorError, ChainError, ChainFailure, Change, MAX_CHAIN_ENTRIES, MAX_CHAIN_ENTRY_BYTES,
    MemberBundle, MemberChain, MemberError, MemberKeys, PairingVerification, approval_code,
};
use byok_wire::proof::{AgentRef, canonical_json};
use byok_wire::provider_secret::{
    ModelConfig, ProvisioningConfig, ProvisioningError, ProvisioningHeader, ProvisioningRequest,
    SealingKeyClaim,
};
use byok_wire::sealed::{
    Binding, BlobSeal, IdentityValue, KemRecipient, OpenError, Opener, PackageError, ScopeEpoch,
    ScopeKey, ScopeKeyPackage, SealError, SealedContent, SealedDirection, Sealer, Target,
};
use byok_wire::v9::common::{ContentHash, NonEmpty, UtcMilliseconds};
use byok_wire::v9::json::{Json, Object};
use byok_wire::v9::sealed::{
    Ciphertext, ContentMac, PaddedLength, SealedCategories, SealedCategory, SealedChainHead,
    SealedFields, SealedKeyId, SealedNonce, SealedSalt, SealedScope, SealedSender, SealedSignature,
    SealedSuite,
};
use byok_wire::v9::{Int, Positive};
use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};
use support::{ScriptedRng, SeededRng, hex};

macro_rules! golden {
    ($($name:ident = $file:literal;)+) => {$(
        static $name: LazyLock<Value> = LazyLock::new(|| {
            serde_json::from_str(include_str!(concat!("golden/", $file))).unwrap()
        });
    )+};
}

golden! {
    PAYLOAD = "sealed-payload-v1.json";
    CONTENT = "sealed-content-v2.json";
    RULES = "member-rules-v1.json";
    PROVIDER = "provider-secret-v1.canonical.json";
    CASES = "sealed-cases-v1.json";
}

fn list(value: &Value) -> &Vec<Value> {
    value.as_array().unwrap()
}

fn text(value: &Value) -> &str {
    value.as_str().unwrap()
}

fn size(value: &Value) -> usize {
    usize::try_from(value.as_u64().unwrap()).unwrap()
}

fn unbase64(value: &Value) -> Vec<u8> {
    URL_SAFE_NO_PAD.decode(text(value)).unwrap()
}

fn non_empty(value: &str) -> NonEmpty {
    NonEmpty::new(value).unwrap()
}

fn positive(value: i64) -> Positive {
    Positive::new(value).unwrap()
}

fn named<'a>(items: &'a Value, name: &Value) -> &'a Value {
    list(items)
        .iter()
        .find(|item| item["name"] == *name)
        .unwrap()
}

fn public_key(jwk: &Value) -> P256PublicKey {
    P256PublicKey::from_bytes(&[vec![4], unbase64(&jwk["x"]), unbase64(&jwk["y"])].concat())
        .unwrap()
}

fn head(value: &Value) -> SealedChainHead {
    SealedChainHead {
        seq: positive(value["seq"].as_i64().unwrap()),
        hash: ContentHash::new(text(&value["hash"])).unwrap(),
    }
}

/// The keys of a member of the vectors, through the record text of a credential store.
fn vector_keys(member: &Value, tenant_id: &str, device_id: Option<&str>, epoch: i64) -> MemberKeys {
    let jwk = |key: &Value| {
        let mut key = key.clone();
        key["kty"] = json!("EC");
        key["crv"] = json!("P-256");
        key
    };
    let mut record = json!({
        "v": 1,
        "tenantId": tenant_id,
        "signingJwk": jwk(&member["signing"]),
        "kemEpoch": epoch,
        "kemJwk": jwk(&member["kem"]),
    });
    if let Some(device_id) = device_id {
        record["deviceId"] = json!(device_id);
    }
    MemberKeys::from_record(&canonical_json(&record).unwrap()).unwrap()
}

fn case_keys(name: &str) -> MemberKeys {
    MemberKeys::from_record(text(&CASES["records"][name])).unwrap()
}

/// The member of the vectors with this id.
fn member_keys(id: &Value) -> MemberKeys {
    let members = list(&PAYLOAD["members"]).iter();
    let mut keys = members.map(|member| vector_keys(member, "tenant-1", None, 1));
    let known = keys.find(|keys| keys.id().as_str() == *id);
    known.unwrap_or_else(|| {
        let mut keys = ["client", "device"].into_iter().map(case_keys);
        keys.find(|keys| keys.id().as_str() == *id).unwrap()
    })
}

fn scope_key(bytes: &Value) -> ScopeKey {
    ScopeKey::generate(&mut ScriptedRng::new(&[&hex(text(bytes))]))
}

/// `None` when a type of the crate already refuses the binding.
fn binding(value: &Value) -> Option<Binding> {
    let identity = value["identity"]
        .as_object()
        .unwrap()
        .iter()
        .map(|(field, value)| {
            let value = match value.as_str() {
                Some(text) => IdentityValue::Text(NonEmpty::new(text).ok()?),
                None => IdentityValue::Number(value.as_u64().unwrap()),
            };
            Some((field.clone(), value))
        })
        .collect::<Option<BTreeMap<_, _>>>()?;
    let target = match (&value["deviceId"], &value["notAfter"]) {
        (Value::String(device), Value::Null) => Target::Device(NonEmpty::new(device).ok()?),
        (Value::Null, Value::String(at)) => Target::RoutineTemplate {
            not_after: UtcMilliseconds::new(at).ok()?,
        },
        // `Target` has no value for both or for neither.
        _ => return None,
    };
    let agent_ref = value["agentRef"].as_object().map(|agent| AgentRef {
        agent_id: text(&agent["agentId"]).to_owned(),
        profile_revision: text(&agent["profileRevision"]).to_owned(),
    });
    let categories = list(&value["categories"])
        .iter()
        .map(|category| SealedCategory::new(text(category)).ok())
        .collect::<Option<_>>()?;
    Some(Binding {
        tenant_id: NonEmpty::new(text(&value["tenantId"])).ok()?,
        family: text(&value["family"]).to_owned(),
        direction: match text(&value["direction"]) {
            "server-to-daemon" => SealedDirection::ServerToDaemon,
            _ => SealedDirection::DaemonToServer,
        },
        identity,
        target,
        agent_ref,
        categories,
    })
}

fn fields(header: &Value, ciphertext: String) -> SealedFields {
    let scope = &header["scope"];
    SealedFields {
        version: Int::new(header["v"].as_i64().unwrap()).unwrap(),
        suite: SealedSuite::new(text(&header["suite"])).unwrap(),
        category: SealedCategory::new(text(&header["category"])).unwrap(),
        scope: SealedScope {
            id: non_empty(text(&scope["id"])),
            epoch: positive(scope["epoch"].as_i64().unwrap()),
            key_id: SealedKeyId::new(text(&scope["keyId"])).unwrap(),
        },
        chain_head: head(&header["chainHead"]),
        sender: SealedSender::new(text(&header["sender"])).unwrap(),
        salt: SealedSalt::new(text(&header["salt"])).unwrap(),
        nonce: SealedNonce::new(text(&header["nonce"])).unwrap(),
        padded_length: PaddedLength::new(header["paddedLength"].as_i64().unwrap()).unwrap(),
        content_mac: ContentMac::new(text(&header["contentMac"])).unwrap(),
        signature: SealedSignature::new(text(&header["sig"])).unwrap(),
        ciphertext: Ciphertext::Inline(ciphertext),
    }
}

fn verdict(name: &Value) -> OpenError {
    match text(name) {
        "sealing_policy_mismatch" => OpenError::PolicyMismatch,
        "sealed_key_unavailable" => OpenError::KeyUnavailable,
        "sealed_open_failed" => OpenError::OpenFailed,
        "sealed_content_mac_mismatch" => OpenError::ContentMacMismatch,
        other => panic!("{other}"),
    }
}

/// Opens `{ header, ciphertext, binding, sealing, maxContentLength }` and gives the content. The key
/// of the sender is the one of the member that the header names.
fn open(key: &ScopeKey, case: &Value) -> Result<String, OpenError> {
    let Some(binding) = binding(&case["binding"]) else {
        return Err(OpenError::PolicyMismatch);
    };
    let sealing = &case["sealing"];
    let opener = Opener {
        scope_id: &non_empty(text(&sealing["scopeId"])),
        min_epoch: positive(sealing["epoch"].as_i64().unwrap()),
        binding: &binding,
    };
    let sealed = fields(&case["header"], text(&case["ciphertext"]).to_owned());
    let sender = member_keys(&case["header"]["sender"]).bundle();
    opener
        .verify(&sealed, &sender, None)?
        .open(key, size(&case["maxContentLength"]))
        .map(|opened| opened.as_json().to_owned())
}

fn object(text: &str) -> Object {
    let Json::Object(object) = Json::parse(text).unwrap() else {
        panic!("not an object");
    };
    object
}

fn set(target: &mut Value, pointer: &str, value: &Value) {
    let (parent, name) = pointer.rsplit_once('/').unwrap();
    target.pointer_mut(parent).unwrap()[name] = value.clone();
}

fn plaintext(case: &Value) -> Value {
    match case.get("plaintextFill") {
        Some(fill) => {
            let run = text(&fill["unit"]).repeat(size(&fill["count"]));
            json!({ text(&fill["key"]): run })
        }
        None => case["plaintext"].clone(),
    }
}

fn sha256(bytes: &[u8]) -> ContentHash {
    let digest = Sha256::digest(bytes);
    let digest: String = digest.iter().map(|byte| format!("{byte:02x}")).collect();
    ContentHash::new(format!("sha256:{digest}")).unwrap()
}

// Contents -----------------------------------------------------------------

/// The signature covers the associated data and the ciphertext, so an equal one proves those too.
#[test]
fn contents_and_blobs_are_those_of_the_vectors() {
    let key = scope_key(&PAYLOAD["scopeKey"]["key"]);
    assert_eq!(key.id().as_str(), text(&PAYLOAD["scopeKey"]["keyId"]));
    for case in list(&CONTENT["sealed"]) {
        let binding = binding(&case["binding"]).unwrap();
        let scope_id = non_empty(text(&case["scope"]["id"]));
        let sender = member_keys(&case["header"]["sender"]);
        let sealer = Sealer {
            scope_key: &key,
            scope_id: &scope_id,
            epoch: positive(case["scope"]["epoch"].as_i64().unwrap()),
            chain_head: &head(&case["chainHead"]),
            sender: &sender,
            category: SealedCategory::new(text(&case["category"])).unwrap(),
            binding: &binding,
        };
        let content = plaintext(case).to_string();
        let max = size(&case["maxContentLength"]);
        let mut rng = ScriptedRng::new(&[&hex(text(&case["salt"])), &hex(text(&case["nonce"]))]);
        let SealedContent::Inline(sealed) = sealer.seal(&object(&content), max, &mut rng).unwrap()
        else {
            panic!("{}", case["name"]);
        };
        let Ciphertext::Inline(ciphertext) = &sealed.ciphertext else {
            panic!("{}", case["name"]);
        };
        if let Some(expected) = case.get("ciphertext") {
            assert_eq!(ciphertext, expected);
        }
        assert_eq!(sealed, fields(&case["header"], ciphertext.clone()));

        let opener = Opener {
            scope_id: &scope_id,
            min_epoch: positive(case["sealing"]["epoch"].as_i64().unwrap()),
            binding: &binding,
        };
        let verified = opener.verify(&sealed, &sender.bundle(), None).unwrap();
        let opened = verified.open(&key, max).unwrap();
        assert_eq!(object(opened.as_json()), object(&content));
        assert_eq!(opened.sender(), sender.id());

        for blob in list(&CONTENT["blobs"])
            .iter()
            .filter(|blob| blob["outer"] == case["name"])
        {
            let bytes = match blob.get("bytes") {
                Some(bytes) => hex(text(bytes)),
                None => (0..size(&blob["bytesLength"]))
                    .map(|index| ((index * 31 + 7) & 0xff) as u8)
                    .collect(),
            };
            let (path, max) = (text(&blob["fieldPath"]), size(&blob["maxContentLength"]));
            let mut rng =
                ScriptedRng::new(&[&hex(text(&blob["salt"])), &hex(text(&blob["nonce"]))]);
            let sealed = sealer.seal_blob(path, &bytes, max, &mut rng).unwrap();
            assert_eq!(sealed.content_hash.as_str(), text(&blob["contentHash"]));
            let params: Value = serde_json::from_str(&sealed.seal.to_json()).unwrap();
            assert_eq!(params, blob["params"]);
            let seal = BlobSeal::from_json(&blob["params"].to_string()).unwrap();
            let named = &sealed.content_hash;
            let reopened = opened.open_blob(path, &seal, named, &sealed.ciphertext, max);
            assert_eq!(*reopened.unwrap(), bytes);
        }
    }
    for case in ["craftedOpenFailures", "policyOpenFailures"]
        .iter()
        .flat_map(|name| list(&CONTENT[*name]))
    {
        let result = open(&key, case);
        assert_eq!(result, Err(verdict(&case["expect"])), "{}", case["name"]);
    }
}

#[test]
fn a_change_of_any_field_opens_nothing() {
    let key = scope_key(&CASES["scopeKey"]);
    for case in list(&CASES["contents"]) {
        let mut changed = CONTENT["contentBases"][text(&case["base"])].clone();
        set(&mut changed, text(&case["pointer"]), &case["value"]);
        let result = open(&key, &changed).map(|_| ());
        let expected = match text(&case["verdict"]) {
            "opened" => Ok(()),
            // In version 1 the receiver looked for this key. Now the signature is checked before.
            "sealed_key_unavailable" => Err(OpenError::OpenFailed),
            _ => Err(verdict(&case["verdict"])),
        };
        assert_eq!(result, expected, "{}", case["name"]);
    }
}

/// Everything but the signature is in order.
#[test]
fn only_the_signature_of_the_named_sender_over_this_content_opens_it() {
    let base = &CONTENT["contentBases"]["task"];
    let key = scope_key(&CASES["scopeKey"]);
    for forged in list(&CONTENT["forgedSignatures"]) {
        let mut changed = base.clone();
        changed["header"]["sig"] = forged["sig"].clone();
        let result = open(&key, &changed);
        assert_eq!(result, Err(OpenError::OpenFailed), "{}", forged["name"]);
    }

    let binding = binding(&base["binding"]).unwrap();
    let scope_id = non_empty("scope-1");
    let (client, device) = (case_keys("client"), case_keys("device"));
    let chain_head = head(&base["header"]["chainHead"]);
    let earlier = SealedChainHead {
        seq: positive(1),
        ..chain_head.clone()
    };
    let sealer = Sealer {
        scope_key: &key,
        scope_id: &scope_id,
        epoch: positive(2),
        chain_head: &chain_head,
        sender: &client,
        category: SealedCategory::TaskInput,
        binding: &binding,
    };
    let seal = |sealer: Sealer<'_>, content, salt: [u8; 32], nonce: [u8; 12]| {
        let mut rng = ScriptedRng::new(&[&salt, &nonce]);
        let sealed = sealer.seal(&object(content), 100, &mut rng);
        let SealedContent::Inline(sealed) = sealed.unwrap() else {
            panic!("a short content is inline");
        };
        sealed
    };
    let opener = Opener {
        scope_id: &scope_id,
        min_epoch: positive(2),
        binding: &binding,
    };
    let is_theirs = |sealed: &SealedFields, sender: &MemberKeys| {
        let verified = opener.verify(sealed, &sender.bundle(), None);
        verified.is_ok_and(|verified| verified.open(&key, 100).is_ok())
    };
    let (salt, nonce, content) = ([1; 32], [2; 12], r#"{"a":1}"#);
    let good = seal(sealer, content, salt, nonce);
    assert!(is_theirs(&good, &client));
    assert!(!is_theirs(&good, &device));
    let of_earlier = Sealer {
        chain_head: &earlier,
        ..sealer
    };
    for (change, mut sealed) in [
        ("header", seal(of_earlier, content, salt, nonce)),
        ("salt", seal(sealer, content, [3; 32], nonce)),
        ("nonce", seal(sealer, content, salt, [3; 12])),
        ("ciphertext", seal(sealer, r#"{"a":2}"#, salt, nonce)),
    ] {
        assert!(is_theirs(&sealed, &client), "{change}");
        sealed.signature = good.signature.clone();
        assert!(!is_theirs(&sealed, &client), "{change}");
    }
}

#[test]
fn a_content_has_one_canonical_text() {
    let key = scope_key(&CASES["scopeKey"]);
    for case in list(&CONTENT["plaintexts"]) {
        let mut sealed = CONTENT["contentBases"]["task"].clone();
        sealed["header"] = case["header"].clone();
        sealed["ciphertext"] = case["ciphertext"].clone();
        let result = open(&key, &sealed);
        // TypeScript takes these two. A Rust string holds no lone surrogate, and `Json` stops at
        // 130 levels.
        let own_limit = ["lone surrogate", "140 levels"].contains(&text(&case["name"]));
        if text(&case["verdict"]) == "opened" && !own_limit {
            assert_eq!(result.unwrap(), text(&case["content"]));
        } else {
            assert_eq!(result, Err(OpenError::OpenFailed), "{}", case["name"]);
        }
    }
}

/// Seals a content with the fields of a header, so that an opened content has them.
fn with_opened<T>(
    header: &Value,
    binding: &Binding,
    then: impl FnOnce(&byok_wire::sealed::Opened<'_>) -> T,
) -> T {
    let key = scope_key(&CASES["scopeKey"]);
    let scope_id = non_empty(text(&header["scope"]["id"]));
    let epoch = positive(header["scope"]["epoch"].as_i64().unwrap());
    let sender = member_keys(&header["sender"]);
    let sealer = Sealer {
        scope_key: &key,
        scope_id: &scope_id,
        epoch,
        chain_head: &head(&header["chainHead"]),
        sender: &sender,
        category: SealedCategory::new(text(&header["category"])).unwrap(),
        binding,
    };
    let content = sealer.seal(&object(r#"{"a":1}"#), 100, &mut SeededRng(1, 0));
    let SealedContent::Inline(sealed) = content.unwrap() else {
        panic!("a short content is inline");
    };
    let opener = Opener {
        scope_id: &scope_id,
        min_epoch: epoch,
        binding,
    };
    let verified = opener.verify(&sealed, &sender.bundle(), None).unwrap();
    then(&verified.open(&key, 100).unwrap())
}

#[test]
fn a_blob_opens_in_its_own_place_only() {
    let open = |blob: &Value, ciphertext: &[u8], named: &ContentHash| {
        let binding = binding(&blob["binding"]).unwrap();
        with_opened(&blob["header"], &binding, |opened| {
            opened.open_blob(
                text(&blob["fieldPath"]),
                &BlobSeal::from_json(&blob["params"].to_string())?,
                named,
                ciphertext,
                size(&blob["maxContentLength"]),
            )
        })
    };
    let base = &CONTENT["blobBase"];
    for case in list(&CASES["blobs"]) {
        let mut changed = base.clone();
        set(&mut changed, text(&case["pointer"]), &case["value"]);
        // The content names whatever is there, so only its place and its own bytes decide.
        let ciphertext = unbase64(&changed["ciphertext"]);
        let result = open(&changed, &ciphertext, &sha256(&ciphertext));
        if text(&case["verdict"]) == "opened" {
            assert_eq!(result.unwrap().as_slice(), b"blob bytes");
        } else {
            assert_eq!(result, Err(verdict(&case["verdict"])), "{}", case["name"]);
        }
    }
    // The signed content names another one.
    let result = open(base, &unbase64(&base["ciphertext"]), &sha256(b"another"));
    assert_eq!(result, Err(OpenError::OpenFailed));
}

#[test]
fn a_long_content_travels_as_a_blob() {
    let key = scope_key(&CASES["scopeKey"]);
    let base = &CASES["contentBases"]["task"];
    let binding = binding(&base["binding"]).unwrap();
    let scope_id = non_empty("scope-1");
    let sender = case_keys("client");
    let chain_head = head(&base["header"]["chainHead"]);
    let sealer = Sealer {
        scope_key: &key,
        scope_id: &scope_id,
        epoch: positive(2),
        chain_head: &chain_head,
        sender: &sender,
        category: SealedCategory::TaskInput,
        binding: &binding,
    };
    let max = 2 * 1024 * 1024;
    let seal = |length: usize, max| {
        // `{"a":""}` has 8 bytes and the length before it 4.
        let content = format!(r#"{{"a":"{}"}}"#, "x".repeat(length - 12));
        sealer.seal(&object(&content), max, &mut SeededRng(2, 0))
    };
    let inline = seal(256 * 1024, max).unwrap();
    assert!(matches!(inline, SealedContent::Inline(_)));
    let SealedContent::Blob(upload) = seal(256 * 1024 + 1, max).unwrap() else {
        panic!("over the inline limit");
    };
    let ciphertext = upload.ciphertext().to_vec();
    let sealed = upload.finish("blob-1".to_owned(), "application/octet-stream".to_owned());
    byok_wire::v9::sealed::SealedInput::new(sealed.clone()).unwrap();

    let opener = Opener {
        scope_id: &scope_id,
        min_epoch: positive(1),
        binding: &binding,
    };
    let sender = sender.bundle();
    let verified = opener.verify(&sealed, &sender, Some(&ciphertext));
    assert!(verified.unwrap().open(&key, max).is_ok());
    for downloaded in [None, Some(&ciphertext[1..])] {
        let result = opener.verify(&sealed, &sender, downloaded).map(|_| ());
        assert_eq!(result, Err(OpenError::OpenFailed));
    }

    assert!(matches!(seal(100, 87), Err(SealError::TooLarge)));
    // The header has no length for a frame of this size.
    let over = max + 128 * 1024;
    assert!(matches!(seal(over, over), Err(SealError::TooLarge)));
    let empty = sealer.seal(&Object::default(), max, &mut SeededRng(2, 0));
    assert_eq!(empty, Err(SealError::Content));
    let categories = vec![SealedCategory::TaskInput, SealedCategory::TaskOutput];
    let listed = SealedCategories::new(categories.clone()).unwrap();
    assert_eq!(listed.as_slice(), categories);
    // The receiver parses 130 levels. The content is the first of them.
    let nested = |levels| {
        let value = (1..levels).fold(Json::Null, |inner, _| Json::Array(vec![inner]));
        let content = Object::from_iter([("a".to_owned(), value)]);
        sealer.seal(&content, max, &mut SeededRng(2, 0))
    };
    let SealedContent::Inline(deepest) = nested(130).unwrap() else {
        panic!("a short content");
    };
    let verified = opener.verify(&deepest, &sender, None).unwrap();
    assert!(verified.open(&key, max).is_ok());
    assert_eq!(nested(131), Err(SealError::Content));
    let blob = sealer.seal_blob("a", b"", 1, &mut SeededRng(2, 0));
    assert_eq!(blob, Err(SealError::FieldPath));
    let unlisted = Sealer {
        category: SealedCategory::MemoryProjection,
        ..sealer
    };
    let result = unlisted.seal_blob("/a", b"", 1, &mut SeededRng(2, 0));
    assert_eq!(result, Err(SealError::Category));
}

// Key packages -------------------------------------------------------------

fn package_error(name: &Value) -> PackageError {
    match text(name) {
        "key_package_invalid" => PackageError::Invalid,
        "key_package_signature_invalid" => PackageError::Signature,
        "key_package_open_failed" => PackageError::Open,
        other => panic!("{other}"),
    }
}

#[test]
fn key_packages_open_as_in_the_vectors() {
    for case in list(&PAYLOAD["keyPackages"]) {
        let expected = &case["expected"];
        let recipient = named(&PAYLOAD["members"], &case["recipient"]);
        let epoch = case["recipientKemEpoch"].as_i64().unwrap_or(1);
        let recipient = vector_keys(recipient, "tenant-1", None, epoch);
        let sender = named(&PAYLOAD["members"], &case["sender"]);
        let scope = ScopeEpoch {
            tenant_id: non_empty(text(&expected["tenantId"])),
            scope_id: non_empty(text(&expected["scopeId"])),
            epoch: positive(expected["epoch"].as_i64().unwrap()),
        };
        let result = ScopeKeyPackage::from_json(&case["package"].to_string())
            .unwrap()
            .open(
                &scope,
                recipient.id(),
                recipient.kem(),
                &public_key(&sender["signing"]),
            )
            .map(|key| key.id().as_str().to_owned());
        if case["expect"] == "ok" {
            assert_eq!(result.unwrap(), text(&PAYLOAD["scopeKey"]["keyId"]));
        } else {
            assert_eq!(
                result,
                Err(package_error(&case["expect"])),
                "{}",
                case["name"]
            );
        }
    }
}

fn scope_epoch() -> ScopeEpoch {
    ScopeEpoch {
        tenant_id: non_empty("tenant-1"),
        scope_id: non_empty("scope-1"),
        epoch: positive(1),
    }
}

#[test]
fn a_key_package_that_breaks_one_rule_opens_nothing() {
    let (client, device) = (case_keys("client"), case_keys("device"));
    let key = scope_key(&CASES["scopeKey"]);
    let open = |text: &str| {
        ScopeKeyPackage::from_json(text)?
            .open(
                &scope_epoch(),
                device.id(),
                device.kem(),
                client.bundle().signing_key(),
            )
            .map(|key| key.id())
    };
    for case in list(&CASES["packages"]) {
        let expected = match case.get("failure") {
            Some(failure) => Err(package_error(failure)),
            None => Ok(key.id()),
        };
        assert_eq!(open(text(&case["text"])), expected, "{}", case["name"]);
    }
    let own = key
        .wrap(
            &scope_epoch(),
            KemRecipient::from(&device.bundle()),
            &client,
            &mut SeededRng(3, 0),
        )
        .unwrap();
    assert_eq!(open(&own.to_json()), Ok(key.id()));
}

// Members ------------------------------------------------------------------

#[test]
fn bundles_and_key_records_are_read_as_in_typescript() {
    for case in list(&CASES["bundles"]) {
        let result = MemberBundle::from_json(text(&case["text"]));
        assert_eq!(result.is_ok(), case["accepted"], "{}", case["name"]);
    }
    for case in list(&CASES["keyRecords"]) {
        let raw = text(&case["text"]);
        let result = MemberKeys::from_record(raw);
        // TypeScript refuses this one a step later, when it makes the bundle.
        let later = text(&case["name"]) == "one key for both uses";
        let accepted = case["accepted"] == true && !later;
        assert_eq!(result.is_ok(), accepted, "{}", case["name"]);
        if let Ok(keys) = result {
            assert_eq!(*keys.to_record(), raw);
        }
    }
}

#[test]
fn a_kem_rotation_resumes_and_finishes_once() {
    let mut rng = SeededRng(4, 0);
    let mut keys = MemberKeys::generate(non_empty("tenant-1"), None, &mut rng);
    let first = keys.kem().public_key();
    assert_eq!(
        keys.finish_kem_rotation(positive(2)),
        Err(MemberError::Rotation)
    );
    keys.finish_kem_rotation(positive(1)).unwrap();

    keys.begin_kem_rotation(&mut rng).unwrap();
    let mut keys = MemberKeys::from_record(&keys.to_record()).unwrap();
    let pending = keys.next_kem().unwrap().public_key();
    keys.begin_kem_rotation(&mut rng).unwrap();
    assert_eq!(keys.next_kem().unwrap().public_key(), pending);
    assert_eq!(
        keys.finish_kem_rotation(positive(1)),
        Err(MemberError::Rotation)
    );
    assert_eq!(keys.kem().public_key(), first);

    keys.finish_kem_rotation(positive(2)).unwrap();
    keys.finish_kem_rotation(positive(2)).unwrap();
    assert_eq!(keys.kem().epoch(), positive(2));
    assert_eq!(keys.kem().public_key(), pending);
    assert!(keys.next_kem().is_none());
}

#[test]
fn private_values_print_nothing() {
    let keys = case_keys("device");
    let input = text(&CASES["pairingInputs"][0]["text"]);
    let (_, pairing) = PairingVerification::from_input(input).unwrap();
    let key = scope_key(&CASES["scopeKey"]);
    assert!(
        !format!("{keys:?}").contains("[") && format!("{keys:?}").contains("P256PrivateKey(..)")
    );
    assert_eq!(format!("{pairing:?}"), "PairingVerification(Secret(..))");
    assert_eq!(format!("{key:?}"), "ScopeKey(Secret(..))");
}

fn chain_failure(name: &Value) -> ChainFailure {
    match text(name) {
        "member_chain_entry_invalid" => ChainFailure::Entry,
        "member_chain_link_invalid" => ChainFailure::Link,
        "member_chain_signer_invalid" => ChainFailure::Signer,
        "member_chain_signature_invalid" => ChainFailure::Signature,
        "member_chain_subject_invalid" => ChainFailure::Subject,
        other => panic!("{other}"),
    }
}

fn apply(chain: &MemberChain, entries: &[String]) -> Result<MemberChain, ChainError> {
    chain.apply(&entries.iter().map(String::as_str).collect::<Vec<_>>())
}

fn texts(entries: &Value) -> Vec<String> {
    list(entries)
        .iter()
        .map(|entry| {
            entry
                .as_str()
                .map_or_else(|| entry.to_string(), str::to_owned)
        })
        .collect()
}

fn vector_chain(sections: &[&str]) -> MemberChain {
    let empty = MemberChain::empty(non_empty(text(&RULES["tenantId"])));
    sections.iter().fold(empty, |chain, section| {
        apply(&chain, &texts(&RULES[*section]["entries"])).unwrap()
    })
}

#[test]
fn chains_are_those_of_the_vectors() {
    let hashes = |sections: &[&str]| {
        let last = list(&RULES[*sections.last().unwrap()]["hashes"]).last();
        text(last.unwrap()).to_owned()
    };
    for sections in [
        &["chain"][..],
        &["chain", "scopeSigners"],
        &["chain", "scopeSigners", "shred"],
    ] {
        let chain = vector_chain(sections);
        assert_eq!(chain.head().unwrap().hash.as_str(), hashes(sections));
    }
    for (sections, section) in [
        (&["chain", "scopeSigners"][..], "scopeSigners"),
        (&["chain", "scopeSigners", "shred"], "shred"),
    ] {
        let chain = vector_chain(sections);
        for case in list(&RULES[section]["cases"]) {
            let result = apply(&chain, &[case["entry"].to_string()]);
            if case["outcome"] == "ok" {
                let head = result.unwrap().head().unwrap().hash.clone();
                assert_eq!(head.as_str(), text(&case["hash"]));
            } else {
                let failure = result.unwrap_err().failure;
                assert_eq!(failure, chain_failure(&case["outcome"]), "{}", case["name"]);
            }
        }
    }
    let anchor = &RULES["chain"]["anchor"];
    let bundle = |name: &Value| {
        MemberBundle::from_json(&named(&RULES["members"], name)["bundle"].to_string()).unwrap()
    };
    let entries = texts(&RULES["chain"]["entries"]);
    let anchored = MemberChain::from_anchor(
        non_empty(text(&RULES["tenantId"])),
        &entries.iter().map(String::as_str).collect::<Vec<_>>(),
        &bundle(&anchor["self"]),
        bundle(&anchor["approver"]).signing_key(),
        None,
    )
    .unwrap();
    assert_eq!(
        anchored.anchor_seq.get(),
        anchor["anchorSeq"].as_i64().unwrap()
    );
}

#[test]
fn an_entry_that_breaks_one_rule_refuses_the_batch() {
    let empty = MemberChain::empty(non_empty("tenant-1"));
    for case in list(&CASES["chains"]) {
        let start = &CASES["chainStates"][text(&case["after"])];
        let start = apply(&empty, &texts(start)).unwrap();
        let result = apply(&start, &texts(&case["entries"]));
        if let Some(failure) = case.get("failure") {
            let expected = ChainError {
                index: size(&case["index"]),
                failure: chain_failure(failure),
            };
            assert_eq!(result.unwrap_err(), expected, "{}", case["name"]);
        } else {
            let chain = result.unwrap();
            assert_eq!(chain.head(), Some(&head(&case["head"])), "{}", case["name"]);
            let members: Vec<_> = chain.members().map(|member| member.id().as_str()).collect();
            assert_eq!(json!(members), case["members"]);
        }
    }
}

#[test]
fn a_member_trusts_a_chain_through_its_approver_only() {
    for case in list(&CASES["anchors"]) {
        let entries = texts(&case["entries"]);
        let head = case.get("authenticatedHead").map(head);
        let result = MemberChain::from_anchor(
            non_empty(text(&case["tenantId"])),
            &entries.iter().map(String::as_str).collect::<Vec<_>>(),
            &MemberBundle::from_json(&case["self"].to_string()).unwrap(),
            &public_key(&case["approver"]),
            head.as_ref(),
        );
        match case.get("failure") {
            None => {
                let seq = result.unwrap().anchor_seq.get();
                assert_eq!(Some(seq), case["anchorSeq"].as_i64());
            }
            Some(failure) => match (text(failure), result.unwrap_err()) {
                ("member_chain_anchor_missing", AnchorError::Missing)
                | ("member_chain_head_mismatch", AnchorError::HeadMismatch) => {}
                (_, AnchorError::Chain(error)) => {
                    assert_eq!(error.failure, chain_failure(failure), "{}", case["name"]);
                }
                (_, other) => panic!("{}: {other}", case["name"]),
            },
        }
    }
}

#[test]
fn own_entries_apply_and_the_limits_hold() {
    let (client, mut device) = (case_keys("client"), case_keys("device"));
    let (client_bundle, device_bundle) = (client.bundle(), device.bundle());
    let scope_id = non_empty("scope-1");
    let mut members = vec![client.id().clone(), device.id().clone()];
    members.sort();
    let chain = MemberChain::empty(non_empty("tenant-1"));
    let (genesis, chain) = chain.append(Change::Add(&client_bundle), &client).unwrap();
    let (_, chain) = chain.append(Change::Add(&device_bundle), &client).unwrap();
    let policy = Change::ScopePolicy {
        scope_id: &scope_id,
        categories: &[SealedCategory::TaskInput],
        members: &members,
    };
    let (_, chain) = chain.append(policy, &client).unwrap();
    device.begin_kem_rotation(&mut SeededRng(5, 0)).unwrap();
    let next = device.next_kem().unwrap();
    let (_, chain) = chain.append(Change::Rotate(next), &device).unwrap();
    assert_eq!(chain.member(device.id()).unwrap().kem_epoch(), positive(2));
    assert_eq!(chain.recipients("scope-1").count(), 2);
    let (_, chain) = chain.append(Change::Remove(device.id()), &client).unwrap();
    assert_eq!(chain.scope("scope-1").unwrap().members, members);
    let recipients: Vec<_> = chain.recipients("scope-1").map(MemberBundle::id).collect();
    assert_eq!(recipients, [client.id()]);
    let shred = Change::Shred {
        scope_id: &scope_id,
    };
    let (_, shredded) = chain.append(shred, &client).unwrap();
    assert!(shredded.scope("scope-1").is_none());
    assert_eq!(shredded.recipients("scope-1").count(), 0);

    // The entries are: two adds, the policy, a rotation, a removal and the shred.
    let head = shredded.head().unwrap();
    assert_eq!(shredded.hash_at(head.seq), Some(&head.hash));
    assert_eq!(
        shredded.hash_at(positive(5)),
        Some(&chain.head().unwrap().hash)
    );
    assert!(shredded.hash_at(positive(7)).is_none());
    assert!(shredded.scope_at("scope-1", positive(2)).is_none());
    let at_the_shred = shredded.scope_at("scope-1", head.seq).unwrap();
    assert_eq!(
        (at_the_shred.seq, &at_the_shred.members),
        (positive(3), &members)
    );
    assert!(shredded.scope_at("scope-1", positive(7)).is_none());
    // As in the keyring of the TypeScript device: a change counts only after the head of the content.
    assert!(shredded.lost_reader_since("scope-1", positive(4)));
    assert!(!shredded.lost_reader_since("scope-1", positive(5)));
    assert!(!shredded.lost_reader_since("scope-2", positive(4)));
    let narrowed = Change::ScopePolicy {
        scope_id: &scope_id,
        categories: &[SealedCategory::TaskOutput],
        members: &members[..1],
    };
    // `members` is sorted, so the signer is its first one, whoever that is.
    let signer = if members[0] == *client.id() {
        &client
    } else {
        &device
    };
    let two = MemberChain::empty(non_empty("tenant-1"));
    let (_, two) = two.append(Change::Add(&client_bundle), &client).unwrap();
    let (_, two) = two.append(Change::Add(&device_bundle), &client).unwrap();
    let (_, two) = two.append(policy, &client).unwrap();
    let (_, two) = two.append(narrowed, signer).unwrap();
    let at = |seq| {
        two.scope_at("scope-1", positive(seq))
            .unwrap()
            .members
            .len()
    };
    assert_eq!((at(3), at(4)), (2, 1));
    assert!(two.lost_reader_since("scope-1", positive(3)));
    assert!(!two.lost_reader_since("scope-1", positive(4)));
    let refused = shredded.append(policy, &client).unwrap_err();
    assert_eq!(refused.failure, ChainFailure::Subject);

    let long = format!(
        "{genesis}{}",
        " ".repeat(MAX_CHAIN_ENTRY_BYTES - genesis.len())
    );
    let empty = MemberChain::empty(non_empty("tenant-1"));
    assert!(empty.apply(&[&long]).is_ok());
    let failure = |entries: &[&str]| empty.apply(entries).unwrap_err();
    let too_long = ChainFailure::TooLong;
    assert_eq!(failure(&[&format!("{long} ")]).failure, too_long);
    let error = failure(&vec!["{}"; MAX_CHAIN_ENTRIES + 1]);
    assert_eq!((error.index, error.failure), (MAX_CHAIN_ENTRIES, too_long));
    let nested = format!("{}{}", r#"{"a":"#.repeat(200), "}".repeat(200));
    assert_eq!(failure(&[&nested]).failure, ChainFailure::Entry);
}

#[test]
fn approval_codes_are_those_of_the_vectors() {
    let key = |name: &Value| public_key(&named(&RULES["members"], name)["signing"]);
    for case in list(&RULES["approvalCodes"]) {
        let tenant_id = non_empty(text(&case["tenantId"]));
        let [first, second] = [0, 1].map(|index| key(&case["members"][index]));
        for (first, second) in [(&first, &second), (&second, &first)] {
            let code = approval_code(&tenant_id, first, second).unwrap();
            assert_eq!(code, text(&case["code"]));
        }
        let same = approval_code(&tenant_id, &first, &first);
        assert_eq!(same, Err(MemberError::SameMember));
    }
}

fn vectors_bundle(name: &Value) -> &'static Value {
    &named(&RULES["members"], name)["bundle"]
}

#[test]
fn pairing_verifies_both_bundles() {
    let vectors = &RULES["pairing"];
    let bundle = |name: &Value| MemberBundle::from_json(&vectors_bundle(name).to_string()).unwrap();
    let pairing = |hex_text: &Value| {
        PairingVerification::generate(&mut ScriptedRng::new(&[&hex(text(hex_text))]))
    };
    let (device, client) = (bundle(&vectors["device"]), bundle(&vectors["client"]));
    let secret = pairing(&vectors["pv"]);
    let device_mac = secret.device_mac(&non_empty(text(&RULES["tenantId"])), &device);
    assert_eq!(device_mac.unwrap(), text(&vectors["deviceMac"]));
    let client_mac = secret.client_mac(&client, &head(&vectors["chainHead"]));
    assert_eq!(client_mac.unwrap(), text(&vectors["clientMac"]));
    let (own, clients) = (
        json!({ "member": vectors_bundle(&vectors["device"]), "mac": vectors["deviceMac"] }),
        json!({
            "member": vectors_bundle(&vectors["client"]),
            "mac": vectors["clientMac"],
            "chainHead": vectors["chainHead"],
        }),
    );
    let same = |text: String, body: &Value| serde_json::from_str::<Value>(&text).unwrap() == *body;
    let registration = Registration::from_json(&own.to_string()).unwrap();
    assert!(same(registration.to_json(), &own));
    let relay = ClientRelay::from_json(&clients.to_string()).unwrap();
    assert!(same(relay.to_json(), &clients));
    assert_eq!(
        (relay.client, relay.head),
        (client.clone(), head(&vectors["chainHead"]))
    );
    // Each side has its own form.
    assert_eq!(ClientRelay::from_json(&own.to_string()), None);
    let mut client_as_device = clients.clone();
    client_as_device
        .as_object_mut()
        .unwrap()
        .remove("chainHead");
    assert_eq!(Registration::from_json(&client_as_device.to_string()), None);

    let wrong_side = secret.client_mac(&device, &head(&vectors["chainHead"]));
    assert_eq!(wrong_side, Err(MemberError::PairingSide));
    let wrong_side = secret.device_mac(&non_empty("tenant-1"), &client);
    assert_eq!(wrong_side, Err(MemberError::PairingSide));

    for case in list(&CASES["pairingInputs"]) {
        let input = text(&case["text"]);
        match (PairingVerification::from_input(input), case.get("pv")) {
            (Ok((code, secret)), Some(pv)) => {
                assert_eq!(code.as_str(), text(&case["pairingCode"]));
                let canonical = pairing(pv).to_input(&code);
                assert_eq!(secret.to_input(&code), canonical);
                assert!(canonical.eq_ignore_ascii_case(input));
            }
            (result, expected) => {
                assert_eq!(result.is_ok(), expected.is_some(), "{input}");
            }
        }
    }
    let secret = pairing(&CASES["pv"]);
    for case in list(&CASES["macs"]) {
        let member = MemberBundle::from_json(&case["member"].to_string()).unwrap();
        let mac = text(&case["mac"]);
        let accepted = match case.get("chainHead") {
            Some(chain_head) => secret.verify_client_mac(&member, &head(chain_head), mac),
            None => secret.verify_device_mac(
                &non_empty(text(&case["tenantId"])),
                text(&case["deviceId"]),
                &member,
                mac,
            ),
        };
        assert_eq!(accepted, case["accepted"], "{}", case["name"]);
    }
}

// Provider secrets ---------------------------------------------------------

fn sealing_key() -> P256PrivateKey {
    let bytes = unbase64(&CASES["sealingKey"]).try_into().unwrap();
    P256PrivateKey::from_bytes(&bytes).unwrap()
}

#[test]
fn a_provisioning_request_that_breaks_one_rule_gives_no_secret() {
    for case in list(&CASES["requests"]) {
        let name = &case["name"];
        let request = ProvisioningRequest::from_json(text(&case["text"]));
        let result = request
            .as_ref()
            .map_err(|error| *error)
            .and_then(|request| match request.open_secret(&sealing_key()) {
                Ok(secret) => Ok(Some(secret.expose().to_owned())),
                Err(ProvisioningError::NoSecret) => Ok(None),
                Err(error) => Err(error),
            });
        let expected = match case.get("failure").map(text) {
            None => Ok(case.get("secret").map(|secret| text(secret).to_owned())),
            Some("provider_provisioning_request_invalid") => Err(ProvisioningError::Request),
            Some(_) if name == "sealed to another key" => Err(ProvisioningError::NotAddressed),
            Some("sealed_secret_invalid" | "sealed_secret_open_failed") => {
                Err(ProvisioningError::Open)
            }
            Some(other) => panic!("{other}"),
        };
        assert_eq!(result, expected, "{name}");
        if let (Ok(request), Some(digest)) = (request, case.get("digest")) {
            assert_eq!(request.digest(), text(digest), "{name}");
        }
    }
}

#[test]
fn the_config_digest_and_the_claim_are_those_of_the_vectors() {
    let mut header = PROVIDER["header"].clone();
    for derived in ["operation", "configDigest"] {
        header.as_object_mut().unwrap().remove(derived);
    }
    let header: ProvisioningHeader = serde_json::from_value(header).unwrap();
    let mut config = PROVIDER["config"].clone();
    for derived in ["operation", "agentId"] {
        config.as_object_mut().unwrap().remove(derived);
    }
    let config: ModelConfig = serde_json::from_value(config).unwrap();
    let recipient = public_key(&PROVIDER["claim"]["publicJwk"]);
    let config = ProvisioningConfig::Configure(config);
    let seal = |secret: Option<(&P256PublicKey, &str)>| {
        let (header, config) = (header.clone(), config.clone());
        ProvisioningRequest::seal(header, config, secret, &mut SeededRng(6, 0))
    };
    let request = seal(Some((&recipient, "sk-test"))).unwrap();
    let written: Value = serde_json::from_str(&request.to_json()).unwrap();
    assert_eq!(written["header"], PROVIDER["header"]);
    assert_eq!(written["config"], PROVIDER["config"]);
    assert_eq!(written["sealed"]["keyId"], PROVIDER["keyId"]);
    assert_eq!(seal(None), Err(ProvisioningError::Request));
    for secret in ["", &"a".repeat(4095)] {
        let result = seal(Some((&recipient, secret)));
        assert_eq!(result, Err(ProvisioningError::SecretLength));
    }

    let claim = SealingKeyClaim::from_json(&PROVIDER["claim"].to_string()).unwrap();
    assert_eq!(claim.canonical_json(), text(&PROVIDER["claimBytes"]));
    for case in list(&CASES["claims"]) {
        let result = SealingKeyClaim::from_json(text(&case["text"]));
        let canonical = result.ok().map(|claim| claim.canonical_json());
        let expected = case.get("canonical").map(text);
        assert_eq!(canonical.as_deref(), expected, "{}", case["name"]);
    }
    // TypeScript finds this when it seals to the claim.
    let mut other = PROVIDER["claim"].clone();
    other["keyId"] = json!("A".repeat(22));
    let result = SealingKeyClaim::from_json(&other.to_string());
    assert_eq!(result, Err(ProvisioningError::Claim));
}
