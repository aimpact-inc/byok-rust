//! What a run needs before it can be submitted.

use byok_kernel::{InstallationId, TenantId};
use byok_store::blobs::BlobId;
use byok_store::devices::{
    AccessToken, DeviceStore, Enrolled, Enrollment, PairingCode, Revocation, SecretHash,
};

/// An installation belongs to one tenant. The tests use one name in several, so it leaves the
/// tenant that it had, whose runs stay.
pub async fn register(store: &dyn DeviceStore, tenant: &TenantId, installation: &InstallationId) {
    if let Some(former) = store.device(installation).await.unwrap() {
        if former.tenant == *tenant {
            return;
        }
        let revocation = Revocation {
            tenant: former.tenant,
            installation: former.installation,
            cause: "moved".into(),
        };
        assert!(store.revoke(&revocation).await.unwrap());
        store.forget(&revocation).await.unwrap();
    }
    let pair = format!("{tenant}/{installation}");
    let code = PairingCode {
        id: pair.clone(),
        secret: SecretHash([0; 32]),
        tenant: tenant.clone(),
        product: "product".into(),
        tries: 1,
        expires_at: 1,
    };
    assert!(store.issue_code(code, 0).await.unwrap());
    let digest = BlobId::of(pair.as_bytes()).hex();
    let token = *digest.as_bytes().first_chunk().unwrap();
    let enrollment = Enrollment {
        code: pair,
        secret: SecretHash([0; 32]),
        installation: installation.clone(),
        name: "device".into(),
        public_key: "key".into(),
        machine: None,
        expected: None,
        digest: |_| String::new(),
        token: AccessToken {
            hash: SecretHash(token),
            expires_at: 1,
        },
    };
    let enrolled = store.enroll(enrollment, 0).await.unwrap();
    assert!(matches!(enrolled, Enrolled::Registered { .. }));
}
