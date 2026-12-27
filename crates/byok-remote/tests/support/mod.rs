//! A product with a few calls, and what every test needs to talk to a host.

// Each test file uses its own part of this.
#![allow(dead_code)]

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use byok_remote::{
    Access, AdmittedCall, ForPhone, HostKeyMaterial, InMemoryPhoneStore, ListenerConfig,
    MobileRemoteService, PairedPhoneStore, PhoneBridge, RemoteEndpoint, generate_phone_keypair,
    now_unix_ms, pair_with_host,
};
use byok_wire::direct_channel::{HostKeys, PairedHost, PhoneId, PhoneKeys, QrPayload};
use getrandom::SysRng;
use getrandom::rand_core::{CryptoRng, UnwrapErr};
use parking_lot::Mutex;
use serde_json::{Value, json};
use tokio::sync::Notify;

/// Holds the next call: the first says that the call runs, the second lets it end.
pub type Gate = (Arc<Notify>, Arc<Notify>);

#[derive(Default)]
pub struct Product {
    pub calls: Mutex<Vec<String>>,
    pub gate: Mutex<Option<Gate>>,
    pub written: Arc<Mutex<Vec<Value>>>,
}

impl Product {
    pub fn hold_next_call(&self) -> Gate {
        let gate: Gate = Default::default();
        *self.gate.lock() = Some(gate.clone());
        gate
    }
}

impl PhoneBridge for Product {
    fn admit(
        &self,
        _phone_id: &PhoneId,
        method: &str,
        params: Value,
    ) -> Result<AdmittedCall, ForPhone> {
        let (access, result) = match method {
            "status" => (Access::Read, json!({ "state": "running" })),
            "thread.report" => {
                let items: Vec<Value> = (0..600)
                    .map(|i| json!({ "ref": format!("b-{i:04}-{}", "x".repeat(40)) }))
                    .collect();
                (Access::Read, json!({ "items": items }))
            }
            "thread.send" => (Access::Write, json!({ "turnId": "turn-1" })),
            _ => {
                return Err(ForPhone(
                    json!({ "ok": false, "code": "remote_method_forbidden" }),
                ));
            }
        };
        self.calls.lock().push(method.to_owned());
        let gate = self.gate.lock().take();
        let written = (access == Access::Write).then(|| Arc::clone(&self.written));
        Ok(AdmittedCall {
            access,
            run: Box::pin(async move {
                if let Some((entered, release)) = gate {
                    entered.notify_one();
                    release.notified().await;
                }
                if let Some(written) = written {
                    written.lock().push(params);
                }
                ForPhone(json!({ "ok": true, "result": result }))
            }),
        })
    }

    fn event(&self, event: &Value) -> Option<ForPhone> {
        (event["kind"] == "changed")
            .then(|| ForPhone(json!({ "kind": "changed", "seq": event["seq"] })))
    }
}

pub fn host_keys() -> Arc<HostKeys> {
    HostKeyMaterial::generate().unwrap().2
}

pub struct Host {
    pub service: MobileRemoteService,
    pub product: Arc<Product>,
    pub phones: Arc<InMemoryPhoneStore>,
}

pub fn host_with(root: &Path, keys: Arc<HostKeys>, config: ListenerConfig) -> Host {
    let product = Arc::new(Product::default());
    let phones = Arc::new(InMemoryPhoneStore::new());
    let service = MobileRemoteService::new(
        root,
        keys,
        Arc::clone(&phones) as Arc<dyn PairedPhoneStore>,
        Arc::clone(&product) as Arc<dyn PhoneBridge>,
        config,
    )
    .unwrap();
    Host {
        service,
        product,
        phones,
    }
}

pub fn host(root: &Path) -> Host {
    host_with(root, host_keys(), ListenerConfig::default())
}

/// Pairs a new phone over an endpoint that reaches the host.
pub async fn pair(service: &MobileRemoteService, endpoint: &RemoteEndpoint) -> Phone {
    let pairing = service.start_pairing("https://tunnel.example").unwrap();
    let qr = QrPayload::decode(&pairing.qr_uri).unwrap();
    let (_, keys) = generate_phone_keypair();
    let paired = pair_with_host(endpoint, &qr, &keys, "Phone", now_unix_ms())
        .await
        .unwrap();
    Phone { keys, paired }
}

pub struct Phone {
    pub keys: Arc<PhoneKeys>,
    pub paired: PairedHost,
}

pub async fn soon<T>(future: impl Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(3), future)
        .await
        .expect("it takes too long")
}

pub fn rng() -> impl CryptoRng {
    UnwrapErr(SysRng)
}
