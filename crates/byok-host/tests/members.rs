//! What the members of a tenant leave at the Host, as a TypeScript device and the client of a user
//! see it. The statuses and codes are those of `e2ee-member-routes.test.ts` and
//! `e2ee-member-store.test.ts` of the TypeScript SDK.
#![allow(clippy::unwrap_used)]

mod support;

use byok_wire::member::http::{
    APPEND_OPERATION, CHAIN_PATH, ClientRelay, KEY_PACKAGES_PATH, MEMBER_KEY_PATH, PAIRING_MS,
    PUT_OPERATION, REGISTER_OPERATION, Registration, read_list, write_list,
};
use byok_wire::member::{Change, MemberBundle, MemberChain, MemberKeys, PairingVerification};
use byok_wire::proof::{
    DEVICE_PROOF_HEADER, DEVICE_PROOF_KEY, DeviceProofClaims, DeviceSigningKey, Envelope, Valid,
};
use byok_wire::sealed::{KemRecipient, ScopeEpoch, ScopeKey};
use byok_wire::v9::common::NonEmpty;
use byok_wire::v9::sealed::SealedCategory;
use byok_wire::v9::{Positive, date_time};
use getrandom::SysRng;
use getrandom::rand_core::UnwrapErr;
use http::{Method, Request, StatusCode, header};
use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};
use std::sync::atomic::Ordering::SeqCst;
use support::{Device, Host, PRODUCT, tenant};

const SCOPE: &str = "scope/é 1";
const SCOPE_QUERY: &str = "scopeId=scope%2F%C3%A9+1";

fn name(text: &str) -> NonEmpty {
    NonEmpty::new(text).unwrap()
}

fn number(value: i64) -> Positive {
    Positive::new(value).unwrap()
}

fn keys(owner: &str, device: Option<&str>) -> MemberKeys {
    MemberKeys::generate(name(owner), device.map(name), &mut UnwrapErr(SysRng))
}

fn package(key: &ScopeKey, epoch: i64, to: &MemberBundle, from: &MemberKeys) -> String {
    let scope = ScopeEpoch {
        tenant_id: name("a"),
        scope_id: name(SCOPE),
        epoch: number(epoch),
    };
    let wrapped = key.wrap(&scope, KemRecipient::from(to), from, &mut UnwrapErr(SysRng));
    wrapped.unwrap().to_json()
}

fn conflict(code: &str) -> (StatusCode, Value) {
    (StatusCode::CONFLICT, json!({ "error": code }))
}

fn invalid() -> (StatusCode, Value) {
    let body = json!({ "error": "coordination_input_invalid" });
    (StatusCode::BAD_REQUEST, body)
}

fn stored(body: Value) -> (StatusCode, Value) {
    (StatusCode::OK, body)
}

/// One request that a device signed.
#[derive(Clone)]
struct Signed {
    path: String,
    header: String,
    body: String,
}

impl Signed {
    fn new(host: &Host, device: &Device, id: &str, path: &str, body: &str) -> Self {
        let operation = match path {
            MEMBER_KEY_PATH => REGISTER_OPERATION,
            CHAIN_PATH => APPEND_OPERATION,
            _ => PUT_OPERATION,
        };
        let digest = Sha256::digest(body);
        let digest: String = digest.iter().map(|byte| format!("{byte:02x}")).collect();
        let claims = DeviceProofClaims {
            version: 1,
            tenant_id: "a".into(),
            product_id: PRODUCT.into(),
            device_id: device.id.clone(),
            key_id: DEVICE_PROOF_KEY.0.into(),
            key_epoch: DEVICE_PROOF_KEY.1,
            request_id: id.into(),
            operation: operation.into(),
            resource: path.into(),
            method: Some("POST".into()),
            path: Some(path.into()),
            operation_id: None,
            body_sha256: format!("sha256:{digest}"),
            body_size: body.len() as u64,
            issued_at: date_time(host.clock.now.load(SeqCst)),
            expires_at: None,
            nonce: None,
        };
        let key = DeviceSigningKey::from_seed(&device.key.to_bytes());
        let proof = Envelope::sign(Valid::new(claims).unwrap(), &key).unwrap();
        Self {
            path: path.into(),
            header: proof.encode_header().unwrap(),
            body: body.into(),
        }
    }

    async fn send(&self, host: &Host) -> (StatusCode, Value) {
        let request = Request::post(&self.path).header(DEVICE_PROOF_HEADER, &self.header);
        host.send(request.body(self.body.clone()).unwrap()).await
    }
}

async fn device_get(host: &Host, device: &Device, path: &str) -> (StatusCode, Value) {
    let request = device.request(Method::GET, path);
    host.send(request.body(String::new()).unwrap()).await
}

async fn product_get(host: &Host, session: &str, path: &str) -> (StatusCode, Value) {
    let request = Request::get(path).header(header::COOKIE, session);
    host.send(request.body(String::new()).unwrap()).await
}

/// The client of a user, and one device that registered its member.
struct Stage {
    host: Host,
    device: Device,
    member: MemberKeys,
    client: MemberKeys,
    chain: MemberChain,
    entries: Vec<String>,
}

impl Stage {
    async fn new() -> Self {
        let host = Host::new();
        let device = host.pair("a", 1).await;
        let member = keys("a", Some(&device.id));
        let stage = Self {
            host,
            device,
            member,
            client: keys("a", None),
            chain: MemberChain::empty(name("a")),
            entries: Vec::new(),
        };
        let body = stage.registration(&PairingVerification::generate(&mut UnwrapErr(SysRng)));
        let answer = stage.write("register", MEMBER_KEY_PATH, &body).await;
        let id = stage.member.id().as_str();
        assert_eq!(answer, stored(json!({ "memberId": id })));
        stage
    }

    fn registration(&self, pairing: &PairingVerification) -> String {
        let member = self.member.bundle();
        let mac = pairing.device_mac(&name("a"), &member).unwrap();
        Registration { member, mac }.to_json()
    }

    async fn write(&self, id: &str, path: &str, body: &str) -> (StatusCode, Value) {
        let signed = Signed::new(&self.host, &self.device, id, path, body);
        signed.send(&self.host).await
    }

    async fn product(&self, path: &str, body: &str) -> (StatusCode, Value) {
        let body = serde_json::from_str(body).unwrap();
        let path = format!("/byok/host/members/{path}");
        self.host.product("a", &path, body).await
    }

    fn change(&mut self, change: Change<'_>) {
        let (entry, chain) = self.chain.append(change, &self.client).unwrap();
        self.chain = chain;
        self.entries.push(entry);
    }

    fn entries(&self, from: usize) -> String {
        write_list("entries", &self.entries[from..])
    }

    /// The client and the device are on the chain and in the scope.
    async fn approved() -> Self {
        let mut stage = Self::new().await;
        let (client, member) = (stage.client.bundle(), stage.member.bundle());
        stage.change(Change::Add(&client));
        stage.change(Change::Add(&member));
        let mut members = [client.id().clone(), member.id().clone()];
        members.sort();
        stage.change(Change::ScopePolicy {
            scope_id: &name(SCOPE),
            categories: &[SealedCategory::TaskInput],
            members: &members,
        });
        let answer = stage.product("chain", &stage.entries(0)).await;
        assert_eq!(answer, stored(json!({ "appended": 3, "replayed": 0 })));
        stage
    }

    async fn own(&self, query: &str) -> (StatusCode, Value) {
        let path = format!("{KEY_PACKAGES_PATH}?{SCOPE_QUERY}&{query}");
        device_get(&self.host, &self.device, &path).await
    }
}

#[tokio::test]
async fn a_pairing_passes_through_the_host() {
    let mut stage = Stage::new().await;
    let (host, id) = (&stage.host, stage.device.id.clone());
    let pairing = PairingVerification::generate(&mut UnwrapErr(SysRng));
    // The same bundle again brings the MAC of another try.
    let answer = stage
        .write("again", MEMBER_KEY_PATH, &stage.registration(&pairing))
        .await;
    assert_eq!(answer.0, StatusCode::OK);
    let path = format!("/byok/host/members/registration?deviceId={id}");
    let (_, found) = product_get(host, "a", &path).await;
    let bundle = MemberBundle::from_json(&found["member"].to_string()).unwrap();
    let mac = found["deviceMac"].as_str().unwrap();
    assert!(pairing.verify_device_mac(&name("a"), &id, &bundle, mac));
    assert_eq!(product_get(host, "b", &path).await.0, StatusCode::NOT_FOUND);

    let missing = json!({ "error": "e2ee_pairing_mac_not_found" });
    let read = device_get(host, &stage.device, "/byok/e2ee/pairing-mac").await;
    assert_eq!(read, (StatusCode::NOT_FOUND, missing.clone()));
    let client = stage.client.bundle();
    stage.change(Change::Add(&client));
    stage.change(Change::Add(&bundle));
    let head = stage.chain.head().unwrap().clone();
    let mac = pairing.client_mac(&client, &head).unwrap();
    let relay = ClientRelay { client, head, mac };
    let mut body: Value = serde_json::from_str(&relay.to_json()).unwrap();
    body["deviceId"] = json!(id);
    let body = body.to_string();
    assert_eq!(
        stage.product("chain", &stage.entries(0)).await.0,
        StatusCode::OK
    );
    assert_eq!(stage.product("pairing-mac", &body).await.0, StatusCode::OK);

    let host = &stage.host;
    let read = || device_get(host, &stage.device, "/byok/e2ee/pairing-mac");
    let (_, relayed) = read().await;
    let relayed = ClientRelay::from_json(&relayed.to_string()).unwrap();
    assert!(pairing.verify_client_mac(&relayed.client, &relayed.head, &relayed.mac));
    let (_, page) = device_get(host, &stage.device, "/byok/e2ee/chain?afterSeq=1&limit=5").await;
    let page = read_list(&page.to_string(), "entries").unwrap();
    let first = MemberChain::empty(name("a"))
        .apply(&[&stage.entries[0]])
        .unwrap();
    let walked = first.apply(&[&page[0]]).unwrap();
    assert_eq!((page.len(), walked.head()), (1, stage.chain.head()));

    host.advance(PAIRING_MS);
    assert_eq!(read().await, (StatusCode::NOT_FOUND, missing));
    let (_, found) = product_get(host, "a", &path).await;
    assert_eq!(found.get("deviceMac"), None);
}

#[tokio::test]
async fn a_signature_serves_for_one_request() {
    let mut stage = Stage::new().await;
    let client = stage.client.bundle();
    stage.change(Change::Add(&client));
    let (host, device, body) = (&stage.host, &stage.device, stage.entries(0));
    let signed = Signed::new(host, device, "one", CHAIN_PATH, &body);
    // The second one lost the first answer.
    let appended = stored(json!({ "appended": 1, "replayed": 0 }));
    assert_eq!(signed.send(host).await, appended);
    assert_eq!(signed.send(host).await, appended);
    let other = stage
        .write(
            "one",
            MEMBER_KEY_PATH,
            &stage.registration(&PairingVerification::generate(&mut UnwrapErr(SysRng))),
        )
        .await;
    assert_eq!(other, conflict("proof_request_conflict"));
    let long = stage.write(&"x".repeat(121), CHAIN_PATH, &body).await;
    assert_eq!(long, conflict("proof_request_conflict"));

    let refused = (StatusCode::UNAUTHORIZED, json!({ "error": "unauthorized" }));
    let mut changed = Signed::new(host, device, "two", CHAIN_PATH, &body);
    changed.body.push(' ');
    let mut elsewhere = Signed::new(host, device, "two", CHAIN_PATH, &body);
    elsewhere.path = KEY_PACKAGES_PATH.into();
    let mut stranger = Device::new(9);
    stranger.id.clone_from(&device.id);
    let stranger = Signed::new(host, &stranger, "two", CHAIN_PATH, &body);
    for wrong in [changed, elsewhere, stranger] {
        assert_eq!(wrong.send(host).await, refused);
    }
    let bearer = device.request(Method::POST, CHAIN_PATH);
    assert_eq!(host.send(bearer.body(body).unwrap()).await, refused);
    host.advance(60_001);
    assert_eq!(signed.send(host).await, refused);
}

#[tokio::test]
async fn what_is_stored_never_changes() {
    let mut stage = Stage::approved().await;
    let first = stage.entries(0);
    let replay = stored(json!({ "appended": 0, "replayed": 3 }));
    assert_eq!(stage.product("chain", &first).await, replay);
    let other = keys("a", None).bundle();
    let stranger = keys("a", None);
    let (fork, _) = MemberChain::empty(name("a"))
        .append(Change::Add(&stranger.bundle()), &stranger)
        .unwrap();
    let taken = conflict("e2ee_member_chain_conflict");
    let fork = write_list("entries", &[fork]);
    assert_eq!(stage.product("chain", &fork).await, taken);
    stage.change(Change::Add(&other));
    stage.change(Change::Remove(other.id()));
    // Without the entry before it.
    assert_eq!(stage.product("chain", &stage.entries(4)).await, taken);
    let foreign = keys("b", None);
    let (foreign, _) = MemberChain::empty(name("b"))
        .append(Change::Add(&foreign.bundle()), &foreign)
        .unwrap();
    let foreign = write_list("entries", &[foreign]);
    for wrong in [&foreign, r#"{"entries":[]}"#, r#"{"entries":[{}]}"#] {
        assert_eq!(stage.product("chain", wrong).await, invalid());
    }

    let (key, other_key) = (
        ScopeKey::generate(&mut UnwrapErr(SysRng)),
        ScopeKey::generate(&mut UnwrapErr(SysRng)),
    );
    let (member, client) = (stage.member.bundle(), stage.client.bundle());
    let put = |packages: &[String]| write_list("packages", packages);
    let (own, clients) = (
        package(&key, 1, &member, &stage.client),
        package(&key, 1, &client, &stage.client),
    );
    let answer = stage
        .product("key-packages", &put(&[own.clone(), clients.clone()]))
        .await;
    let expected = json!({ "stored": 2, "skippedDeviceIds": [stage.device.id] });
    assert_eq!(answer, stored(expected));
    let twice = put(&[own.clone(), own.clone()]);
    assert_eq!(stage.product("key-packages", &twice).await, invalid());
    let wrong = put(&[package(&other_key, 1, &member, &stage.client)]);
    let refused = stage.write("put", KEY_PACKAGES_PATH, &wrong).await;
    assert_eq!(refused, conflict("e2ee_scope_key_conflict"));
    let second = package(&other_key, 2, &member, &stage.client);
    let answer = stage
        .write(
            "put",
            KEY_PACKAGES_PATH,
            &put(std::slice::from_ref(&second)),
        )
        .await;
    assert_eq!(answer.0, StatusCode::OK);

    let own: Value = serde_json::from_str(&own).unwrap();
    let second: Value = serde_json::from_str(&second).unwrap();
    // The one of the client is not for this device.
    assert_eq!(
        stage.own("epoch=1").await,
        stored(json!({ "packages": [own] }))
    );
    let page = json!({ "packages": [second], "scopeHeadEpoch": 2 });
    assert_eq!(stage.own("afterEpoch=1").await, stored(page));
    for wrong in [
        "",
        "epoch=1&afterEpoch=1",
        "epoch=1&epoch=1",
        "epoch=-1",
        "x=1",
    ] {
        assert_eq!(stage.own(wrong).await, invalid(), "{wrong}");
    }
    let path = format!("/byok/host/members/key-packages?{SCOPE_QUERY}&epoch=1");
    let (_, all) = product_get(&stage.host, "a", &path).await;
    assert_eq!(all["packages"].as_array().unwrap().len(), 2);
    let (_, none) = product_get(&stage.host, "b", &path).await;
    assert_eq!(none, json!({ "packages": [] }));
}

#[tokio::test]
async fn a_rotation_and_a_shred_end_what_was_wrapped_before() {
    let mut stage = Stage::approved().await;
    stage.product("chain", &stage.entries(0)).await;
    let key = ScopeKey::generate(&mut UnwrapErr(SysRng));
    let old = stage.member.bundle();
    let put = write_list("packages", &[package(&key, 1, &old, &stage.client)]);
    assert_eq!(stage.product("key-packages", &put).await.0, StatusCode::OK);

    stage
        .member
        .begin_kem_rotation(&mut UnwrapErr(SysRng))
        .unwrap();
    let rotate = Change::Rotate(stage.member.next_kem().unwrap());
    let (entry, chain) = stage.chain.append(rotate, &stage.member).unwrap();
    stage.chain = chain;
    let body = write_list("entries", &[entry]);
    assert_eq!(
        stage.write("rotate", CHAIN_PATH, &body).await.0,
        StatusCode::OK
    );
    let stale = write_list("packages", &[package(&key, 2, &old, &stage.client)]);
    assert_eq!(
        stage.product("key-packages", &stale).await,
        conflict("e2ee_scope_key_package_stale")
    );

    stage.entries.clear();
    let client = stage.client.bundle();
    let put = write_list("packages", &[package(&key, 3, &client, &stage.client)]);
    stage.change(Change::Shred {
        scope_id: &name(SCOPE),
    });
    // Whichever comes first, no package is left.
    let shred = stage.entries(0);
    let (shredded, raced) = tokio::join!(
        stage.product("chain", &shred),
        stage.product("key-packages", &put)
    );
    assert_eq!(shredded.0, StatusCode::OK);
    let late = conflict("e2ee_scope_shredded");
    assert!(raced.0 == StatusCode::OK || raced == late, "{raced:?}");
    assert_eq!(stage.product("key-packages", &put).await, late);
    let gone = json!({ "packages": [], "scopeHeadEpoch": null });
    assert_eq!(stage.own("afterEpoch=0").await, stored(gone));
    let path = format!("/byok/host/members/key-packages?{SCOPE_QUERY}&epoch=3");
    let (_, left) = product_get(&stage.host, "a", &path).await;
    assert_eq!(left, json!({ "packages": [] }));
}

#[tokio::test]
async fn a_member_belongs_to_one_device_until_that_is_revoked() {
    let mut stage = Stage::approved().await;
    let key = ScopeKey::generate(&mut UnwrapErr(SysRng));
    let member = stage.member.bundle();
    let put = write_list("packages", &[package(&key, 1, &member, &stage.client)]);
    assert_eq!(stage.product("key-packages", &put).await.0, StatusCode::OK);
    let second = stage.host.pair("a", 2).await;
    let path = format!("{KEY_PACKAGES_PATH}?{SCOPE_QUERY}&epoch=1");
    let unknown = conflict("e2ee_member_not_registered");
    assert_eq!(device_get(&stage.host, &second, &path).await, unknown);

    // A bundle that names another device than the one that signs.
    let pairing = PairingVerification::generate(&mut UnwrapErr(SysRng));
    let body = stage.registration(&pairing);
    let foreign = Signed::new(&stage.host, &second, "one", MEMBER_KEY_PATH, &body);
    assert_eq!(foreign.send(&stage.host).await, invalid());
    let former = std::mem::replace(&mut stage.member, keys("a", Some(&stage.device.id)));
    let body = stage.registration(&pairing);
    assert_eq!(
        stage.write("two", MEMBER_KEY_PATH, &body).await,
        conflict("e2ee_member_key_conflict")
    );

    let revoked = json!({ "deviceId": stage.device.id });
    let path = "/byok/host/revocations";
    let answer = stage.host.product("a", path, revoked).await;
    assert_eq!(answer.0, StatusCode::OK);
    let refused = stage.write("three", MEMBER_KEY_PATH, &body).await;
    assert_eq!(refused.0, StatusCode::UNAUTHORIZED);
    let recipient = former.id().as_str();
    let path =
        format!("/byok/host/members/key-packages?{SCOPE_QUERY}&afterEpoch=0&recipient={recipient}");
    let (_, left) = product_get(&stage.host, "a", &path).await;
    // The epoch itself stays, and with it its key id.
    assert_eq!(left, json!({ "packages": [], "scopeHeadEpoch": 1 }));
    let store = stage.host.app.runs.store();
    assert!(store.revocations().await.unwrap().is_empty());
    let device = byok_kernel::InstallationId::new(stage.device.id.as_str()).unwrap();
    assert_eq!(store.device(&device).await.unwrap(), None);
    let chain = store.load_row(&tenant("a"), "members", "chain").await;
    assert!(chain.unwrap().is_some());
}
