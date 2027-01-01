//! The client of a user. It reaches the Host through the product, and trusts it with nothing.

use super::Host;
use byok_wire::member::http::{ClientRelay, write_list};
use byok_wire::member::{Change, MemberBundle, MemberChain, MemberKeys, PairingVerification};
use byok_wire::proof::AgentRef;
use byok_wire::sealed::{
    Binding, IdentityValue, KemRecipient, Opener, ScopeEpoch, ScopeKey, SealedContent,
    SealedDirection, Sealer, Target,
};
use byok_wire::v10::common::NonEmpty;
use byok_wire::v10::json::{Json, Object};
use byok_wire::v10::offer::{Instruction, Offer, SealedOffer};
use byok_wire::v10::sealed::{
    SealedCategories, SealedCategory, SealedFields, SealedInput, TaskSealing,
};
use byok_wire::v10::{Checked, MessageType, Positive};
use getrandom::SysRng;
use getrandom::rand_core::UnwrapErr;
use http::{Request, StatusCode, header};
use serde_json::{Value, json};
use std::time::Duration;

const SCOPE: &str = "scope-1";
const BOTH: [SealedCategory; 2] = [SealedCategory::TaskInput, SealedCategory::TaskOutput];
const MOST: usize = 1 << 20;

fn name(text: &str) -> NonEmpty {
    NonEmpty::new(text).unwrap()
}

pub struct Client {
    owner: String,
    pub keys: MemberKeys,
    pub chain: MemberChain,
    /// Of epoch 1.
    key: ScopeKey,
}

impl Client {
    pub fn new(owner: &str) -> Self {
        let mut random = UnwrapErr(SysRng);
        Self {
            owner: owner.into(),
            keys: MemberKeys::generate(name(owner), None, &mut random),
            chain: MemberChain::empty(name(owner)),
            key: ScopeKey::generate(&mut random),
        }
    }

    async fn post(&self, host: &Host, path: &str, body: &str) {
        let path = format!("/byok/host/members/{path}");
        let body = serde_json::from_str(body).unwrap();
        let (status, answer) = host.product(&self.owner, &path, body).await;
        assert_eq!(status, StatusCode::OK, "{answer}");
    }

    pub async fn change(&mut self, host: &Host, change: Change<'_>) {
        let (entry, chain) = self.chain.append(change, &self.keys).unwrap();
        self.chain = chain;
        self.post(host, "chain", &write_list("entries", &[entry]))
            .await;
    }

    /// Waits until the device has registered, and checks that the user carried the secret to it.
    pub async fn device(
        &self,
        host: &Host,
        device: &str,
        pairing: &PairingVerification,
    ) -> MemberBundle {
        let registered = async {
            loop {
                let path = format!("/byok/host/members/registration?deviceId={device}");
                let request = Request::get(path).header(header::COOKIE, &self.owner);
                let (status, body) = host.send(request.body(String::new()).unwrap()).await;
                if status == StatusCode::OK {
                    return body;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        };
        let limit = Duration::from_secs(20);
        let body = tokio::time::timeout(limit, registered).await.unwrap();
        let bundle = MemberBundle::from_json(&body["member"].to_string()).unwrap();
        let mac = body["deviceMac"].as_str().unwrap();
        let tenant = name(&self.owner);
        assert!(pairing.verify_device_mac(&tenant, device, &bundle, mac));
        bundle
    }

    /// Tells the device that it is a member. Another secret than the user carried makes an answer
    /// that the device must not take.
    pub async fn relay(&self, host: &Host, device: &str, pairing: &PairingVerification) {
        let (client, head) = (self.keys.bundle(), self.chain.head().unwrap().clone());
        let mac = pairing.client_mac(&client, &head).unwrap();
        let relay = ClientRelay { client, head, mac };
        let mut body: Value = serde_json::from_str(&relay.to_json()).unwrap();
        body["deviceId"] = json!(device);
        self.post(host, "pairing-mac", &body.to_string()).await;
    }

    /// Makes the device a member that shares a scope with this client.
    pub async fn approve(&mut self, host: &Host, device: &str, pairing: &PairingVerification) {
        let bundle = self.device(host, device, pairing).await;
        let own = self.keys.bundle();
        self.change(host, Change::Add(&own)).await;
        self.change(host, Change::Add(&bundle)).await;
        self.relay(host, device, pairing).await;
        let mut members = [own.id().clone(), bundle.id().clone()];
        members.sort();
        let policy = Change::ScopePolicy {
            scope_id: &name(SCOPE),
            categories: &BOTH,
            members: &members,
        };
        self.change(host, policy).await;
        let scope = ScopeEpoch {
            tenant_id: name(&self.owner),
            scope_id: name(SCOPE),
            epoch: Positive::new(1).unwrap(),
        };
        let to = KemRecipient::from(&bundle);
        let package = self
            .key
            .wrap(&scope, to, &self.keys, &mut UnwrapErr(SysRng));
        let packages = write_list("packages", &[package.unwrap().to_json()]);
        self.post(host, "key-packages", &packages).await;
    }

    fn binding(&self, family: MessageType, task: &str, device: &str, agent: AgentRef) -> Binding {
        Binding {
            tenant_id: name(&self.owner),
            family: family.as_str().to_owned(),
            direction: if family == MessageType::TaskOffer {
                SealedDirection::ServerToDaemon
            } else {
                SealedDirection::DaemonToServer
            },
            identity: [("taskId".to_owned(), IdentityValue::Text(name(task)))].into(),
            target: Target::Device(name(device)),
            agent_ref: Some(agent),
            categories: BOTH.to_vec(),
        }
    }

    /// The same offer with its instruction sealed. `task` is the id of the attempt.
    pub fn seal(&self, task: &str, device: &str, offer: Offer) -> Offer {
        let Offer::Plain(plain) = offer else {
            panic!("it is sealed already")
        };
        let plain = plain.into_inner();
        let Some(Instruction::Text(instruction)) = plain.instruction else {
            panic!("no instruction to seal")
        };
        let binding = self.binding(MessageType::TaskOffer, task, device, agent(&plain.terms));
        let sealer = Sealer {
            scope_key: &self.key,
            scope_id: &name(SCOPE),
            epoch: Positive::new(1).unwrap(),
            chain_head: self.chain.head().unwrap(),
            sender: &self.keys,
            category: SealedCategory::TaskInput,
            binding: &binding,
        };
        let content = object(&json!({ "instruction": instruction }).to_string());
        let sealed = sealer.seal(&content, MOST, &mut UnwrapErr(SysRng));
        let SealedContent::Inline(sealed) = sealed.unwrap() else {
            panic!("a blob")
        };
        let sealed = SealedOffer {
            instruction: None,
            sealing: TaskSealing {
                scope_id: name(SCOPE),
                epoch: Positive::new(1).unwrap(),
                categories: SealedCategories::new(BOTH.to_vec()).unwrap(),
            },
            sealed: Some(SealedInput::new(sealed).unwrap()),
            routine_ref: None,
            terms: plain.terms,
        };
        Offer::Sealed(Checked::new(sealed).unwrap())
    }

    /// The content of a `task.complete`, which the device signed.
    pub fn open(&self, task: &str, device: &str, agent: AgentRef, sealed: &SealedFields) -> Value {
        let opener = Opener {
            scope_id: &name(SCOPE),
            min_epoch: Positive::new(1).unwrap(),
            binding: &self.binding(MessageType::TaskComplete, task, device, agent),
        };
        let mut members = self.chain.members();
        let device = members.find(|member| member.device_id() == Some(device));
        let verified = opener.verify(sealed, device.unwrap(), None).unwrap();
        let opened = verified.open(&self.key, MOST).unwrap();
        serde_json::from_str(opened.as_json()).unwrap()
    }
}

pub fn agent(terms: &byok_wire::v10::offer::OfferTerms) -> AgentRef {
    AgentRef {
        agent_id: terms.agent_ref.agent_id.as_str().to_owned(),
        profile_revision: terms.agent_ref.profile_revision.as_str().to_owned(),
    }
}

fn object(text: &str) -> Object {
    let Json::Object(object) = Json::parse(text).unwrap() else {
        panic!("not an object")
    };
    object
}

/// What the client shows, and the user types on the device.
pub fn secret() -> PairingVerification {
    PairingVerification::generate(&mut UnwrapErr(SysRng))
}

/// Whether a text is anywhere in what the Host stored.
pub fn has_stored(host: &Host, text: &str) -> bool {
    fn files(directory: &std::path::Path, found: &mut Vec<Vec<u8>>) {
        for entry in std::fs::read_dir(directory).unwrap() {
            let path = entry.unwrap().path();
            let name = path.file_name().unwrap().to_str().unwrap();
            // Windows lets nobody read what is locked. The lock of the blobs is empty, and the index of
            // SQLite over its log has no content.
            let is_lock = name == "lock" || name.ends_with("-shm");
            if path.is_dir() {
                files(&path, found);
            } else if !is_lock {
                found.push(std::fs::read(path).unwrap());
            }
        }
    }
    let mut found = Vec::new();
    files(host.dir.path(), &mut found);
    let kept = host.contents.kept.lock().unwrap().clone();
    found.extend(kept.into_iter().map(|(_, payload)| payload.into_bytes()));
    let text = text.as_bytes();
    found
        .iter()
        .any(|file| file.windows(text.len()).any(|part| part == text))
}
