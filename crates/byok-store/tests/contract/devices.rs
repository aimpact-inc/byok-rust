//! Checks of a [`DeviceStore`] that hold for every backend. Each check gets an empty database, and
//! `open` returns an independent connection to it.

use byok_kernel::{InstallationId, TenantId};
use byok_store::devices::{
    AccessToken, Device, DeviceStore, Enrolled, Enrollment, PairingCode, Revocation, SecretHash,
};
use tokio::task::JoinSet;

const NOW: u64 = 1_000;
const LATER: u64 = 2_000;

fn installation(id: &str) -> InstallationId {
    InstallationId::new(id).unwrap()
}

async fn issue(store: &impl DeviceStore) {
    let code = PairingCode {
        id: "code".into(),
        secret: SecretHash([1; 32]),
        tenant: TenantId::new("a").unwrap(),
        product: "product".into(),
        tries: 5,
        expires_at: LATER,
    };
    assert!(store.issue_code(code.clone(), NOW).await.unwrap());
    assert!(!store.issue_code(code, NOW).await.unwrap());
}

fn token(number: u8) -> AccessToken {
    AccessToken {
        hash: SecretHash([number; 32]),
        expires_at: LATER,
    }
}

fn enrollment(number: u8) -> Enrollment {
    Enrollment {
        code: "code".into(),
        secret: SecretHash([1; 32]),
        installation: installation(&format!("device-{number}")),
        name: "device".into(),
        public_key: format!("key-{number}"),
        machine: None,
        expected: None,
        digest: |device: &Device| device.installation.to_string(),
        token: token(number),
    }
}

/// How many of eight independent writers a store lets succeed.
async fn winners<S, F>(open: impl AsyncFn() -> S, attempt: impl Fn(S, u8) -> F) -> usize
where
    F: Future<Output = bool> + Send + 'static,
{
    let mut writers = JoinSet::new();
    for number in 0..8 {
        writers.spawn(attempt(open().await, number));
    }
    let results = writers.join_all().await;
    results.into_iter().filter(|won| *won).count()
}

pub async fn single_use<S: DeviceStore + 'static>(open: impl AsyncFn() -> S) {
    let store = open().await;
    issue(&store).await;
    let enrolled = winners(&open, |store, number| async move {
        let enrolled = store.enroll(enrollment(number), NOW).await.unwrap();
        matches!(enrolled, Enrolled::Registered { .. })
    });
    assert_eq!(enrolled.await, 1);

    let mut device = None;
    for number in 0..8 {
        let id = installation(&format!("device-{number}"));
        device = device.or(store.device(&id).await.unwrap());
    }
    let id = device.unwrap().installation;
    store.add_nonce(&id, "nonce", LATER, NOW).await.unwrap();
    let redeemed = winners(&open, |store, number| {
        let (id, token) = (id.clone(), token(100 + number));
        async move { store.redeem_nonce(&id, "nonce", token, NOW).await.unwrap() }
    });
    assert_eq!(redeemed.await, 1);
}

pub async fn revocation_survives_reopen<S: DeviceStore>(open: impl AsyncFn() -> S) {
    let store = open().await;
    issue(&store).await;
    store.enroll(enrollment(1), NOW).await.unwrap();
    let id = installation("device-1");
    store.add_nonce(&id, "nonce", LATER, NOW).await.unwrap();
    let hash = SecretHash([1; 32]);
    assert!(store.token_holder(&hash, NOW).await.unwrap().is_some());
    let mut revocation = Revocation {
        tenant: TenantId::new("b").unwrap(),
        installation: id.clone(),
        cause: "revoked".into(),
    };
    assert!(!store.revoke(&revocation).await.unwrap());
    revocation.tenant = TenantId::new("a").unwrap();
    assert!(store.revoke(&revocation).await.unwrap());
    drop(store);

    let store = open().await;
    assert_eq!(store.device(&id).await.unwrap(), None);
    assert_eq!(store.token_holder(&hash, NOW).await.unwrap(), None);
    // A challenge that raced with the revocation.
    store.add_nonce(&id, "nonce", LATER, NOW).await.unwrap();
    let redeemed = store.redeem_nonce(&id, "nonce", token(2), NOW).await;
    assert!(!redeemed.unwrap());
    // The code made this device, and does not bring it back.
    let again = store.enroll(enrollment(1), NOW).await.unwrap();
    assert_eq!(again, Enrolled::CodeRefused);
    assert_eq!(store.revocations().await.unwrap(), [revocation.clone()]);
    store.forget(&revocation).await.unwrap();
    assert_eq!(store.revocations().await.unwrap(), []);
}

/// Two people pair the same machine at once, each with a code of their own.
pub async fn one_current_device<S: DeviceStore + 'static>(open: impl AsyncFn() -> S) {
    let store = open().await;
    let code = |number: u8| PairingCode {
        id: format!("code-{number}"),
        secret: SecretHash([1; 32]),
        tenant: TenantId::new("a").unwrap(),
        product: "product".into(),
        tries: 5,
        expires_at: LATER,
    };
    let mut current = None;
    for round in 0..10 {
        for number in 0..8 {
            assert!(
                store
                    .issue_code(code(round * 8 + number), NOW)
                    .await
                    .unwrap()
            );
        }
        let expected = current.clone();
        let enrolled = winners(&open, |store, number| {
            let number = round * 8 + number;
            let enrollment = Enrollment {
                code: format!("code-{number}"),
                machine: Some("machine".into()),
                expected: expected.clone(),
                ..enrollment(number)
            };
            async move {
                match store.enroll(enrollment, NOW).await.unwrap() {
                    Enrolled::Registered { superseded, .. } => {
                        assert_eq!(superseded.is_some(), round > 0);
                        true
                    }
                    Enrolled::Outdated { current } => {
                        assert!(current.is_some());
                        false
                    }
                    Enrolled::CodeRefused => panic!("the code was good"),
                }
            }
        });
        assert_eq!(enrolled.await, 1);
        let mut found = Vec::new();
        for number in 0..8 {
            let id = installation(&format!("device-{}", round * 8 + number));
            found.extend(store.device(&id).await.unwrap());
        }
        assert_eq!(found.len(), 1);
        current = Some(found.remove(0).installation.to_string());
    }
    assert_eq!(store.revocations().await.unwrap().len(), 9);
}
