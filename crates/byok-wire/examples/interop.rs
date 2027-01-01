//! The Rust side of the check that wire v10 is read in both directions. `interop/` drives it: one
//! JSON request per line on stdin, one JSON answer per line on stdout.
//!
//! An answer is `{"ok": …}`, or `{"err": "<type>::<variant>"}` when the crate refuses the input.
//! A request of the wrong shape ends the process, so it can never count as a refusal.
//! Every key here is a throwaway test key.

#![allow(clippy::unwrap_used)]

use std::collections::BTreeMap;
use std::convert::Infallible;
use std::io::{BufRead as _, Write as _};
use std::sync::Arc;

use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use byok_wire::direct_channel::{
    ConfirmAnswer, FenceResult, HelloAnswer, HostKeys, HostSession, PairingSecret, PendingPairing,
    PhoneKeys, PhoneSession, PhoneStatus, QrPayload, ServerAnswer, redeem,
};
use byok_wire::hpke::{self, P256PrivateKey, P256PublicKey};
use byok_wire::member::{
    Change, MemberBundle, MemberChain, MemberId, MemberKeys, PairingVerification, approval_code,
};
use byok_wire::proof::{
    AgentRef, Claims, DeviceAssertionClaims, DeviceKeyRow, DeviceProofClaims, DeviceSigningKey,
    Envelope as Signed, ExpectedBinding, ProofLimits, ProofRequest, TaskAssertionClaims, Valid,
    VerifyError,
};
use byok_wire::provider_secret::{
    ModelConfig, ProvisioningConfig, ProvisioningHeader, ProvisioningRequest,
};
use byok_wire::sealed::{
    Binding, IdentityValue, Opener, ScopeEpoch, ScopeKey, ScopeKeyPackage, SealedContent,
    SealedDirection, Sealer, Target,
};
use byok_wire::v10::common::{ContentHash, NonEmpty, Uuid};
use byok_wire::v10::json::Json;
use byok_wire::v10::lifecycle::{SealedSteer, Steer};
use byok_wire::v10::sealed::{SealedCategory, SealedChainHead, SealedInput};
use byok_wire::v10::{Envelope, Header, Payload, Positive};
use p256::elliptic_curve::rand_core::{TryCryptoRng, TryRng};
use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};

/// Bytes from the seed of the run, so that a failed run can be repeated on this side.
struct SeededRng {
    seed: Vec<u8>,
    block: u64,
}

/// The bytes that the script chose, to make a key that both sides know.
struct FixedRng(Vec<u8>);

macro_rules! rng {
    ($name:ident, |$this:ident, $out:ident| $fill:block) => {
        impl TryRng for $name {
            type Error = Infallible;

            fn try_next_u32(&mut self) -> Result<u32, Infallible> {
                let mut bytes = [0; 4];
                self.try_fill_bytes(&mut bytes)?;
                Ok(u32::from_le_bytes(bytes))
            }

            fn try_next_u64(&mut self) -> Result<u64, Infallible> {
                let mut bytes = [0; 8];
                self.try_fill_bytes(&mut bytes)?;
                Ok(u64::from_le_bytes(bytes))
            }

            fn try_fill_bytes(&mut self, $out: &mut [u8]) -> Result<(), Infallible> {
                let $this = self;
                $fill
                Ok(())
            }
        }

        impl TryCryptoRng for $name {}
    };
}

rng!(SeededRng, |rng, out| {
    for chunk in out.chunks_mut(32) {
        rng.block += 1;
        let block = Sha256::new()
            .chain_update(&rng.seed)
            .chain_update(rng.block.to_be_bytes())
            .finalize();
        chunk.copy_from_slice(&block[..chunk.len()]);
    }
});

rng!(FixedRng, |rng, out| {
    out.copy_from_slice(&rng.0);
});

/// What one side keeps between two requests.
#[derive(Default)]
struct State {
    hpke: Option<P256PrivateKey>,
    package_recipient: Option<MemberKeys>,
    provider: Option<P256PrivateKey>,
    host: Option<(Arc<HostKeys>, QrPayload)>,
    host_session: Option<HostSession>,
    pending: Option<PendingPairing>,
    phone: Option<Arc<PhoneKeys>>,
    phone_session: Option<PhoneSession>,
}

type Answer = Result<Value, String>;

fn refused<E: std::fmt::Debug>(kind: &str) -> impl Fn(E) -> String {
    move |error| format!("{kind}::{error:?}")
}

fn text<'a>(request: &'a Value, name: &str) -> &'a str {
    request[name].as_str().unwrap_or_else(|| panic!("`{name}`"))
}

fn number(request: &Value, name: &str) -> u64 {
    request[name].as_u64().unwrap_or_else(|| panic!("`{name}`"))
}

fn bytes(request: &Value, name: &str) -> Vec<u8> {
    URL_SAFE_NO_PAD.decode(text(request, name)).unwrap()
}

fn encode(bytes: &[u8]) -> String {
    URL_SAFE_NO_PAD.encode(bytes)
}

fn non_empty(value: &str) -> NonEmpty {
    NonEmpty::new(value).unwrap()
}

fn positive(value: &Value) -> Positive {
    Positive::new(value.as_i64().unwrap()).unwrap()
}

fn public_key(request: &Value, name: &str) -> P256PublicKey {
    P256PublicKey::from_bytes(&bytes(request, name)).unwrap()
}

fn chain_head(value: &Value) -> SealedChainHead {
    SealedChainHead {
        seq: positive(&value["seq"]),
        hash: ContentHash::new(text(value, "hash")).unwrap(),
    }
}

fn head_json(head: &SealedChainHead) -> Value {
    json!({ "seq": head.seq.get(), "hash": head.hash.as_str() })
}

fn bundle(value: &Value) -> Result<MemberBundle, String> {
    MemberBundle::from_json(&value.to_string()).map_err(refused("MemberError"))
}

fn parsed(text: &str) -> Value {
    serde_json::from_str(text).unwrap()
}

fn scope_key(request: &Value) -> ScopeKey {
    ScopeKey::generate(&mut FixedRng(bytes(request, "scopeKey")))
}

fn sign<C: Claims>(request: &Value, rng: &mut SeededRng) -> Answer {
    let mut seed = [0; 32];
    rng.try_fill_bytes(&mut seed).unwrap();
    let key = DeviceSigningKey::from_seed(&seed);
    let claims: C = serde_json::from_value(request["claims"].clone()).unwrap();
    let claims = Valid::new(claims).map_err(refused("ClaimError"))?;
    let envelope = Signed::sign(claims, &key).map_err(refused("CanonicalError"))?;
    Ok(json!({ "envelope": envelope.encode().unwrap(), "publicKey": key.public_key() }))
}

fn row(request: &Value) -> DeviceKeyRow<'_> {
    let row = &request["row"];
    DeviceKeyRow {
        tenant_id: text(row, "tenantId"),
        product_id: text(row, "productId"),
        device_id: text(row, "deviceId"),
        public_key: text(row, "publicKey"),
        proof_key_id: text(row, "keyId"),
        proof_key_epoch: number(row, "keyEpoch"),
        revoked: false,
    }
}

fn verify<C: Claims>(
    request: &Value,
    check: impl FnOnce(&Signed<C>) -> Result<(), VerifyError>,
) -> Answer {
    let envelope =
        Signed::<C>::decode(text(request, "envelope")).map_err(refused("DecodeError"))?;
    check(&envelope).map_err(refused("VerifyError"))?;
    Ok(json!({}))
}

fn expected(request: &Value) -> ExpectedBinding<'_> {
    let expected = &request["expected"];
    ExpectedBinding {
        issuer: text(expected, "issuer"),
        product_id: text(expected, "productId"),
        audience: text(expected, "audience"),
    }
}

/// A client adds itself and a device, sets the policy of a scope, the device rotates, and the
/// client removes it and shreds the scope: every operation of the chain.
fn write_chain(request: &Value, rng: &mut SeededRng) -> Answer {
    let tenant = non_empty(text(request, "tenantId"));
    let client = MemberKeys::generate(tenant.clone(), None, rng);
    let mut device = MemberKeys::generate(tenant.clone(), Some(non_empty("device-1")), rng);
    let scope_id = non_empty(text(request, "scopeId"));
    let mut members = vec![client.id().clone(), device.id().clone()];
    members.sort();

    let mut chain = MemberChain::empty(tenant);
    let mut entries = Vec::new();
    let mut append = |change: Change<'_>, signer: &MemberKeys| {
        let (entry, next) = chain
            .append(change, signer)
            .map_err(refused("ChainError"))?;
        entries.push(entry);
        chain = next;
        Ok::<_, String>(())
    };
    append(Change::Add(&client.bundle()), &client)?;
    append(Change::Add(&device.bundle()), &client)?;
    let policy = Change::ScopePolicy {
        scope_id: &scope_id,
        categories: &[SealedCategory::TaskInput, SealedCategory::TaskOutput],
        members: &members,
    };
    append(policy, &client)?;
    if text(request, "op") == "seal" {
        let envelope = seal(request, rng, &client, chain.head().unwrap())?;
        return Ok(json!({"entries": entries, "sender": client.id().as_str(), "sealed": envelope}));
    }
    device.begin_kem_rotation(rng).unwrap();
    append(Change::Rotate(device.next_kem().unwrap()), &device)?;
    append(Change::Remove(device.id()), &client)?;
    let shred = Change::Shred {
        scope_id: &scope_id,
    };
    append(shred, &client)?;
    let head = head_json(chain.head().unwrap());
    Ok(json!({ "entries": entries, "head": head }))
}

fn verified_chain(request: &Value) -> Result<MemberChain, String> {
    let entries: Vec<&str> = request["entries"]
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| entry.as_str().unwrap())
        .collect();
    MemberChain::empty(non_empty(text(request, "tenantId")))
        .apply(&entries)
        .map_err(refused("ChainError"))
}

fn apply_chain(request: &Value) -> Answer {
    let chain = verified_chain(request)?;
    let members: Vec<_> = chain.members().map(|member| member.id().as_str()).collect();
    Ok(json!({ "head": head_json(chain.head().unwrap()), "members": members }))
}

fn steer_binding(request: &Value) -> Binding {
    Binding {
        tenant_id: non_empty(text(request, "tenantId")),
        family: "task.steer".into(),
        direction: SealedDirection::ServerToDaemon,
        identity: BTreeMap::from(["taskId", "steerId"].map(|field| {
            (
                field.to_owned(),
                IdentityValue::Text(non_empty(text(request, field))),
            )
        })),
        target: Target::Device(non_empty("device-1")),
        agent_ref: Some(AgentRef {
            agent_id: "agent-1".into(),
            profile_revision: "3".into(),
        }),
        categories: vec![SealedCategory::TaskInput],
    }
}

fn seal(
    request: &Value,
    rng: &mut SeededRng,
    sender: &MemberKeys,
    head: &SealedChainHead,
) -> Answer {
    let binding = steer_binding(request);
    let Ok(Json::Object(content)) = Json::parse(text(request, "content")) else {
        panic!("`content` is not an object");
    };
    let sealer = Sealer {
        scope_key: &scope_key(request),
        scope_id: &non_empty(text(request, "scopeId")),
        epoch: positive(&request["epoch"]),
        chain_head: head,
        sender,
        category: SealedCategory::TaskInput,
        binding: &binding,
    };
    let max_bytes = usize::try_from(number(request, "maxBytes")).unwrap();
    let sealed = sealer
        .seal(&content, max_bytes, rng)
        .map_err(refused("SealError"))?;
    let (fields, blob) = match sealed {
        SealedContent::Inline(fields) => (fields, None),
        SealedContent::Blob(upload) => {
            let blob = encode(upload.ciphertext());
            let fields = upload.finish("blob-1".to_owned(), "application/octet-stream".to_owned());
            (fields, Some(blob))
        }
    };
    let steer = Steer::Sealed(SealedSteer {
        steer_id: Uuid::new(text(request, "steerId")).unwrap(),
        sealed: SealedInput::new(fields).map_err(refused("PayloadError"))?,
    });
    let header = Header {
        id: text(request, "messageId").to_owned(),
        ts: "2026-12-23T00:00:00.000Z".to_owned(),
        task_id: Some(text(request, "taskId").to_owned()),
        session_ref: None,
        seq: Some(1),
    };
    let envelope = Envelope::new(header, &Payload::from(steer)).map_err(refused("DecodeError"))?;
    Ok(json!({ "envelope": envelope.encode().unwrap(), "blob": blob }))
}

fn open(request: &Value) -> Answer {
    let envelope = Envelope::decode(text(request, "envelope")).map_err(refused("DecodeError"))?;
    assert_eq!(envelope.task_id(), Some(text(request, "taskId")));
    let payload = envelope.typed().map_err(refused("PayloadError"))?;
    let Payload::TaskSteer(steer) = payload else {
        panic!("not a steer");
    };
    let Steer::Sealed(steer) = *steer else {
        panic!("not a sealed steer");
    };
    let chain = verified_chain(request)?;
    let fields = &steer.sealed;
    let binding = steer_binding(request);
    assert_eq!(steer.steer_id.as_str(), text(request, "steerId"));
    assert_eq!(chain.head(), Some(&fields.chain_head));
    let policy = chain.scope(text(request, "scopeId")).unwrap();
    let id = MemberId::new(fields.sender.as_str()).unwrap();
    assert!(policy.members.contains(&id) && policy.categories.contains(&fields.category));
    let sender = chain.member(&id).unwrap();
    let blob = request["blob"].as_str().map(|_| bytes(request, "blob"));
    let opener = Opener {
        scope_id: &non_empty(text(request, "scopeId")),
        min_epoch: positive(&request["epoch"]),
        binding: &binding,
    };
    let verified = opener
        .verify(fields, sender, blob.as_deref())
        .map_err(refused("Verify"))?;
    // Negative cases omit the key entirely. Reaching this lookup must fail the test.
    let key = scope_key(request);
    let opened = verified
        .open(&key, usize::try_from(number(request, "maxBytes")).unwrap())
        .map_err(refused("OpenError"))?;
    Ok(json!({"content": opened.as_json(), "sender": opened.sender().as_str()}))
}

fn pairing_write(request: &Value, rng: &mut SeededRng) -> Answer {
    let tenant = non_empty(text(request, "tenantId"));
    let verification = PairingVerification::generate(rng);
    let client = MemberKeys::generate(tenant.clone(), None, rng).bundle();
    let device_id = non_empty(text(request, "deviceId"));
    let device = MemberKeys::generate(tenant.clone(), Some(device_id), rng).bundle();
    let head = chain_head(&request["chainHead"]);
    let input = verification.to_input(&non_empty(text(request, "pairingCode")));
    Ok(json!({
        "input": input.as_str(),
        "deviceBundle": parsed(&device.to_json()),
        "deviceMac": verification.device_mac(&tenant, &device).map_err(refused("MemberError"))?,
        "clientBundle": parsed(&client.to_json()),
        "clientMac": verification.client_mac(&client, &head).map_err(refused("MemberError"))?,
    }))
}

fn pairing_verify(request: &Value) -> Answer {
    let tenant = non_empty(text(request, "tenantId"));
    let (code, verification) =
        PairingVerification::from_input(text(request, "input")).map_err(refused("MemberError"))?;
    let device = verification.verify_device_mac(
        &tenant,
        text(request, "deviceId"),
        &bundle(&request["deviceBundle"])?,
        text(request, "deviceMac"),
    );
    let client = verification.verify_client_mac(
        &bundle(&request["clientBundle"])?,
        &chain_head(&request["chainHead"]),
        text(request, "clientMac"),
    );
    Ok(json!({ "pairingCode": code.as_str(), "device": device, "client": client }))
}

impl State {
    fn answer(&mut self, request: &Value, rng: &mut SeededRng) -> Answer {
        match text(request, "op") {
            "hpke_seal" => {
                let sealed = hpke::seal(
                    &public_key(request, "recipient"),
                    &bytes(request, "info"),
                    &bytes(request, "aad"),
                    &bytes(request, "plaintext"),
                    rng,
                )
                .map_err(refused("HpkeError"))?;
                Ok(json!({ "enc": encode(&sealed.enc), "ciphertext": encode(&sealed.ciphertext) }))
            }
            "hpke_recipient" => {
                let key = P256PrivateKey::generate(rng);
                let public = encode(&key.public_key().to_bytes());
                self.hpke = Some(key);
                Ok(json!({ "publicKey": public }))
            }
            "hpke_open" => {
                let plaintext = hpke::open(
                    self.hpke.as_ref().unwrap(),
                    &bytes(request, "enc"),
                    &bytes(request, "info"),
                    &bytes(request, "aad"),
                    &bytes(request, "ciphertext"),
                )
                .map_err(refused("HpkeError"))?;
                Ok(json!({ "plaintext": encode(&plaintext) }))
            }
            "proof_sign" => sign::<DeviceProofClaims>(request, rng),
            "proof_verify" => verify::<DeviceProofClaims>(request, |envelope| {
                let bound = &request["request"];
                let body = bytes(bound, "body");
                let bound = ProofRequest {
                    method: text(bound, "method"),
                    path: text(bound, "path"),
                    operation: text(bound, "operation"),
                    resource: text(bound, "resource"),
                    body: &body,
                };
                let now = i64::try_from(number(request, "nowMs")).unwrap();
                envelope.verify(&bound, &row(request), now, ProofLimits::default())
            }),
            "device_assertion_sign" => sign::<DeviceAssertionClaims>(request, rng),
            "device_assertion_verify" => verify::<DeviceAssertionClaims>(request, |envelope| {
                let now = i64::try_from(number(request, "nowMs")).unwrap();
                envelope.verify(&expected(request), &row(request), now, 300_000)
            }),
            "task_assertion_sign" => sign::<TaskAssertionClaims>(request, rng),
            "task_assertion_verify" => verify::<TaskAssertionClaims>(request, |envelope| {
                let now = i64::try_from(number(request, "nowMs")).unwrap();
                envelope.verify(&expected(request), &row(request), now, 300_000)
            }),
            "chain_write" | "seal" => write_chain(request, rng),
            "open" => open(request),
            "chain_apply" => apply_chain(request),
            "package_wrap" => {
                let scope = scope_epoch(&request["scope"]);
                let sender = MemberKeys::generate(scope.tenant_id.clone(), None, rng);
                let recipient = bundle(&request["recipient"])?;
                let package = scope_key(request)
                    .wrap(&scope, (&recipient).into(), &sender, rng)
                    .map_err(refused("PackageError"))?;
                Ok(json!({
                    "package": package.to_json(),
                    "sender": parsed(&sender.bundle().to_json()),
                }))
            }
            "package_recipient" => {
                let tenant = non_empty(text(request, "tenantId"));
                let keys = MemberKeys::generate(tenant, None, rng);
                let answer = json!({ "bundle": parsed(&keys.bundle().to_json()) });
                self.package_recipient = Some(keys);
                Ok(answer)
            }
            "package_open" => {
                let keys = self.package_recipient.as_ref().unwrap();
                let package = ScopeKeyPackage::from_json(text(request, "package"))
                    .map_err(refused("PackageError"))?;
                let key = package
                    .open(
                        &scope_epoch(&request["scope"]),
                        keys.id(),
                        keys.kem(),
                        bundle(&request["sender"])?.signing_key(),
                    )
                    .map_err(refused("PackageError"))?;
                Ok(json!({ "keyId": key.id().as_str() }))
            }
            "provider_seal" => {
                let header: ProvisioningHeader =
                    serde_json::from_value(request["header"].clone()).unwrap();
                let model: ModelConfig = serde_json::from_value(request["model"].clone()).unwrap();
                let recipient = public_key(request, "recipient");
                let sealed = ProvisioningRequest::seal(
                    header,
                    ProvisioningConfig::Configure(model),
                    Some((&recipient, text(request, "secret"))),
                    rng,
                )
                .map_err(refused("ProvisioningError"))?;
                Ok(json!({ "request": sealed.to_json() }))
            }
            "provider_recipient" => {
                let key = P256PrivateKey::generate(rng);
                let public = encode(&key.public_key().to_bytes());
                self.provider = Some(key);
                Ok(json!({ "publicKey": public }))
            }
            "provider_open" => {
                let opened = ProvisioningRequest::from_json(text(request, "request"))
                    .and_then(|sealed| sealed.open_secret(self.provider.as_ref().unwrap()))
                    .map_err(refused("ProvisioningError"))?;
                Ok(json!({ "secret": opened.expose() }))
            }
            "pairing_write" => pairing_write(request, rng),
            "pairing_verify" => pairing_verify(request),
            "approval_keys" => {
                let tenant = non_empty(text(request, "tenantId"));
                let first = P256PrivateKey::generate(rng).public_key();
                let second = P256PrivateKey::generate(rng).public_key();
                let code =
                    approval_code(&tenant, &first, &second).map_err(refused("MemberError"))?;
                Ok(json!({
                    "code": code,
                    "first": encode(&first.to_bytes()),
                    "second": encode(&second.to_bytes()),
                }))
            }
            "approval_code" => {
                let code = approval_code(
                    &non_empty(text(request, "tenantId")),
                    &public_key(request, "first"),
                    &public_key(request, "second"),
                )
                .map_err(refused("MemberError"))?;
                Ok(json!({ "code": code }))
            }
            _ => self.direct_channel(request, rng),
        }
    }

    fn direct_channel(&mut self, request: &Value, rng: &mut SeededRng) -> Answer {
        let failed = refused("direct_channel::Error");
        match text(request, "op") {
            "host_new" => {
                let keys =
                    HostKeys::new(P256PrivateKey::generate(rng), P256PrivateKey::generate(rng))
                        .map_err(&failed)?;
                let qr = QrPayload::new(
                    text(request, "url"),
                    keys.identity().clone(),
                    PairingSecret::generate(rng),
                )
                .map_err(&failed)?;
                let uri = qr.to_uri();
                self.host = Some((Arc::new(keys), qr));
                Ok(json!({ "uri": uri.as_str() }))
            }
            "host_redeem" => {
                let (keys, qr) = self.host.as_ref().unwrap();
                let now = number(request, "nowMs");
                let redemption = redeem(
                    text(request, "message"),
                    keys,
                    qr,
                    now + 60_000,
                    serde_json::Map::new(),
                    now,
                )
                .map_err(&failed)?;
                let phone_key = encode(&redemption.phone_key().to_bytes());
                let confirmation = redemption.confirm(now).map_err(&failed)?;
                Ok(json!({ "message": confirmation, "phoneKey": phone_key }))
            }
            "host_challenge" => {
                let keys = self.host.as_ref().unwrap().0.clone();
                let (session, challenge) =
                    HostSession::new(keys, number(request, "nowMs"), rng).map_err(&failed)?;
                self.host_session = Some(session);
                Ok(json!({ "message": challenge }))
            }
            "host_hello" => {
                let session = self.host_session.as_mut().unwrap();
                session
                    .receive_hello(text(request, "message"), number(request, "nowMs"))
                    .map_err(&failed)?;
                let status = PhoneStatus::Active {
                    signing_key: public_key(request, "phoneKey"),
                };
                let HelloAnswer::ServerHello(answer) =
                    session.answer_hello(status, 1024, rng).map_err(&failed)?
                else {
                    panic!("an active phone");
                };
                Ok(json!({ "message": answer }))
            }
            "host_confirm" => {
                let session = self.host_session.as_mut().unwrap();
                session
                    .receive_confirm(text(request, "message"))
                    .map_err(&failed)?;
                let ConfirmAnswer::ServerActivate(answer) =
                    session.activate(FenceResult::Registered).map_err(&failed)?
                else {
                    panic!("a registered session");
                };
                Ok(json!({ "message": answer }))
            }
            "phone_pair" => {
                let phone = Arc::new(PhoneKeys::new(P256PrivateKey::generate(rng)));
                let qr = QrPayload::decode(text(request, "uri")).map_err(&failed)?;
                let (message, pending) =
                    PendingPairing::start(&qr, &phone, "rust phone", number(request, "nowMs"), rng)
                        .map_err(&failed)?;
                self.phone = Some(phone);
                self.pending = Some(pending);
                Ok(json!({ "message": message }))
            }
            "phone_finish" => {
                let pending = self.pending.as_mut().unwrap();
                let host = pending.finish(text(request, "message")).map_err(&failed)?;
                let keys = self.phone.clone().unwrap();
                self.phone_session = Some(PhoneSession::new(&host, keys).map_err(&failed)?);
                Ok(json!({}))
            }
            "phone_challenge" => {
                let session = self.phone_session.as_mut().unwrap();
                let hello = session
                    .receive_challenge(text(request, "message"), false, rng)
                    .map_err(&failed)?;
                Ok(json!({ "message": hello }))
            }
            "phone_answer" => {
                let session = self.phone_session.as_mut().unwrap();
                let ServerAnswer::Confirm(confirm) = session
                    .receive_answer(text(request, "message"))
                    .map_err(&failed)?
                else {
                    panic!("not revoked");
                };
                Ok(json!({ "message": confirm }))
            }
            "phone_activation" => {
                let session = self.phone_session.as_mut().unwrap();
                session
                    .receive_activation(text(request, "message"))
                    .map_err(&failed)?;
                Ok(json!({}))
            }
            "frame_seal" => {
                let plaintext = bytes(request, "plaintext");
                let frame = match text(request, "role") {
                    "host" => self.host_session.as_mut().unwrap().seal_frame(&plaintext),
                    "phone" => self.phone_session.as_mut().unwrap().seal_frame(&plaintext),
                    other => panic!("role {other}"),
                }
                .map_err(&failed)?;
                Ok(json!({ "frame": encode(&frame) }))
            }
            "frame_open" => {
                let frame = bytes(request, "frame");
                let plaintext = match text(request, "role") {
                    "host" => self.host_session.as_mut().unwrap().open_frame(&frame),
                    "phone" => self.phone_session.as_mut().unwrap().open_frame(&frame),
                    other => panic!("role {other}"),
                }
                .map_err(&failed)?;
                Ok(json!({ "plaintext": encode(&plaintext) }))
            }
            other => panic!("unknown op {other}"),
        }
    }
}

fn scope_epoch(value: &Value) -> ScopeEpoch {
    ScopeEpoch {
        tenant_id: non_empty(text(value, "tenantId")),
        scope_id: non_empty(text(value, "scopeId")),
        epoch: positive(&value["epoch"]),
    }
}

fn main() {
    let seed = std::env::var("INTEROP_SEED").expect("INTEROP_SEED");
    let mut rng = SeededRng {
        seed: seed.into_bytes(),
        block: 0,
    };
    let mut state = State::default();
    let mut stdout = std::io::stdout().lock();
    for line in std::io::stdin().lock().lines() {
        let request: Value = serde_json::from_str(&line.unwrap()).unwrap();
        let answer = match state.answer(&request, &mut rng) {
            Ok(value) => json!({ "ok": value }),
            Err(error) => json!({ "err": error }),
        };
        writeln!(stdout, "{answer}").unwrap();
        stdout.flush().unwrap();
    }
}
