//! How an installation gets in, and how it is known afterwards.
//!
//! A pairing code of the product registers the public key of the device. The device then signs a
//! nonce whenever it needs a new access token. The row of the device is the authority at every
//! request, so a revocation takes effect at once, also for a poll that is waiting.

use super::answer::{Answer, Stop, internal, json, refuse, unauthorized};
use super::{App, secret};
use byok_kernel::attempt::{Command, Message};
use byok_kernel::{InstallationId, TenantId};
use byok_store::devices::{AccessToken, Device, Enrolled, Enrollment, Revocation};
use byok_store::{ExecuteError, StoreError};
use byok_wire::proof::{
    DEVICE_PROOF_HEADER, DeviceKeyRow, DeviceProofClaims, Envelope, ProofLimits, ProofRequest,
};
use byok_wire::v9::http::{
    Body, ChallengeRequest, ChallengeResponse, DeviceDigest, DeviceId, InvalidCodeCode,
    InvalidCodeError, PairRequest, PairResponse, PairSupersededResponse,
    PairingCodeInvalidResponse, SupersededCode, SupersededError, TenantId as WireTenantId,
    TokenRequest, TokenResponse,
};
use byok_wire::v9::{Nullable, Positive};
use http::request::Parts;
use http::{Response, StatusCode, header};

const NONCE_MS: u64 = 5 * 60_000;

/// A device has one key from its pairing to its revocation, which both sides name like this.
const PROOF_KEY_ID: &str = "identity";
const PROOF_KEY_EPOCH: u64 = 0;

/// The client gives up at once on this code. Without it, it renews and tries again.
fn not_registered() -> Response<Answer> {
    let body = serde_json::json!({
        "error": "unknown or revoked device",
        "code": "device_not_registered",
    });
    json(StatusCode::UNAUTHORIZED, body.to_string())
}

fn malformed() -> Stop {
    refuse(StatusCode::BAD_REQUEST, "invalid request body").into()
}

fn code_refused() -> Response<Answer> {
    let body = PairingCodeInvalidResponse {
        error: InvalidCodeError::Invalid,
        code: InvalidCodeCode::Invalid,
    };
    json(StatusCode::UNAUTHORIZED, body.encode())
}

impl App {
    pub(super) async fn pair(&self, body: &str) -> Result<Response<Answer>, Stop> {
        let request = PairRequest::decode(body).map_err(|_| malformed())?;
        // Refused here, because a device with another key could never renew its access.
        if secret::public_key(&request.device_public_key).is_none() {
            return Err(malformed());
        }
        let Some(code) = secret::code_id(&request.pairing_code) else {
            return Ok(code_refused());
        };
        let id = format!("dev_{}", secret::random_uuid(&*self.environment));
        let (access_token, token) = self.new_token();
        let enrollment = Enrollment {
            code: code.to_owned(),
            secret: secret::hash(&request.pairing_code),
            installation: InstallationId::new(id).map_err(internal)?,
            name: request.device_name.as_str().to_owned(),
            public_key: request.device_public_key,
            machine: request.machine_id.map(|id| id.as_str().to_owned()),
            expected: request
                .expected_device_digest
                .0
                .map(|digest| digest.as_str().to_owned()),
            digest: secret::device_digest,
            token,
        };
        let now = self.environment.now();
        match self
            .devices
            .enroll(enrollment, now)
            .await
            .map_err(internal)?
        {
            Enrolled::CodeRefused => Ok(code_refused()),
            Enrolled::Outdated { current } => {
                let current = current.map(DeviceDigest::new).transpose();
                let body = PairSupersededResponse {
                    error: SupersededError::Superseded,
                    code: SupersededCode::Superseded,
                    current_device_digest: Nullable(current.map_err(internal)?),
                };
                Ok(json(StatusCode::CONFLICT, body.encode()))
            }
            Enrolled::Registered { device, superseded } => {
                if let Some(former) = superseded
                    && let Err(error) = self.close(&former).await
                {
                    // The new device is registered. `finish_revocations` closes the rest.
                    self.environment.failed(&error.into());
                }
                let body = PairResponse {
                    device_id: DeviceId::new(device.installation.as_str()).map_err(internal)?,
                    access_token,
                    refresh_hint: None,
                    expires_in: self.token_seconds()?,
                    tenant_id: WireTenantId::new(device.tenant.as_str()).map_err(internal)?,
                };
                Ok(json(StatusCode::OK, body.encode()))
            }
        }
    }

    pub(super) async fn challenge(&self, body: &str) -> Result<Response<Answer>, Stop> {
        let request = ChallengeRequest::decode(body).map_err(|_| malformed())?;
        let Some(device) = self.registered(&request.device_id).await? else {
            return Ok(not_registered());
        };
        let nonce = secret::random_text(&*self.environment);
        let now = self.environment.now();
        self.devices
            .add_nonce(&device.installation, &nonce, now + NONCE_MS, now)
            .await
            .map_err(internal)?;
        let body = ChallengeResponse { nonce };
        Ok(json(StatusCode::OK, body.encode()))
    }

    pub(super) async fn token(&self, body: &str) -> Result<Response<Answer>, Stop> {
        let request = TokenRequest::decode(body).map_err(|_| malformed())?;
        let Some(device) = self.registered(&request.device_id).await? else {
            return Ok(not_registered());
        };
        // The signature comes first, so nobody else can use up the nonce of a device.
        if !secret::signed_nonce(&device.public_key, &request.nonce, &request.signature) {
            return Ok(unauthorized());
        }
        let (access_token, token) = self.new_token();
        let redeemed = self
            .devices
            .redeem_nonce(
                &device.installation,
                &request.nonce,
                token,
                self.environment.now(),
            )
            .await
            .map_err(internal)?;
        if !redeemed {
            return Ok(unauthorized());
        }
        let body = TokenResponse {
            access_token,
            expires_in: self.token_seconds()?,
        };
        Ok(json(StatusCode::OK, body.encode()))
    }

    async fn registered(&self, id: &str) -> Result<Option<Device>, Stop> {
        let Ok(id) = InstallationId::new(id) else {
            return Ok(None);
        };
        self.devices.device(&id).await.map_err(internal)
    }

    fn new_token(&self) -> (String, AccessToken) {
        let token = secret::random_text(&*self.environment);
        let lifetime = u64::from(self.settings.access_token_seconds) * 1000;
        let stored = AccessToken {
            hash: secret::hash(&token),
            expires_at: self.environment.now() + lifetime,
        };
        (token, stored)
    }

    fn token_seconds(&self) -> Result<Positive, Stop> {
        Positive::new(self.settings.access_token_seconds.into()).map_err(internal)
    }

    /// The device that the bearer token belongs to.
    pub(super) async fn authenticate(&self, request: &Parts) -> Result<Device, Stop> {
        let token = request
            .headers
            .get(header::AUTHORIZATION)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.split_once(' '))
            .filter(|(scheme, _)| scheme.eq_ignore_ascii_case("bearer"))
            .map(|(_, token)| secret::hash(token))
            .ok_or_else(unauthorized)?;
        let holder = self
            .devices
            .token_holder(&token, self.environment.now())
            .await;
        Ok(holder.map_err(internal)?.ok_or_else(unauthorized)?)
    }

    /// Checks the device proof of a request and uses it up. `None` stands for every refusal, so
    /// that a route has one answer for all of them.
    ///
    /// No route of this application needs a proof. A route of the product that does, passes the
    /// body as it arrived.
    pub async fn verify_proof(
        &self,
        request: &Parts,
        body: &[u8],
        operation: &str,
        resource: &str,
    ) -> Result<Option<Device>, StoreError> {
        let proof = request
            .headers
            .get(DEVICE_PROOF_HEADER)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| Envelope::<DeviceProofClaims>::decode_header(value).ok());
        let Some(proof) = proof else {
            return Ok(None);
        };
        let Ok(id) = InstallationId::new(proof.claims().device_id.as_str()) else {
            return Ok(None);
        };
        let Some(device) = self.devices.device(&id).await? else {
            return Ok(None);
        };
        let now = self.environment.now();
        let limits = ProofLimits::default();
        let verified = proof.verify(
            &ProofRequest {
                method: request.method.as_str(),
                path: request
                    .uri
                    .path_and_query()
                    .map_or("/", |path| path.as_str()),
                operation,
                resource,
                body,
            },
            &DeviceKeyRow {
                tenant_id: device.tenant.as_str(),
                product_id: &device.product,
                device_id: device.installation.as_str(),
                public_key: &device.public_key,
                proof_key_id: PROOF_KEY_ID,
                proof_key_epoch: PROOF_KEY_EPOCH,
                revoked: false,
            },
            i64::try_from(now).unwrap_or(i64::MAX),
            limits,
        );
        if verified.is_err() {
            return Ok(None);
        }
        // It may be issued up to one skew ahead of this clock, and is accepted up to one after it.
        let expires_at = now + 2 * limits.clock_skew_ms + 1;
        let fresh = self
            .devices
            .use_proof(&id, &proof.claims().request_id, expires_at, now)
            .await?;
        Ok(fresh.then_some(device))
    }

    /// Ends the access of a device and closes its open attempts. Returns `false` when the tenant
    /// has no such device. After an error, the same call finishes the work.
    pub async fn revoke(
        &self,
        tenant: &TenantId,
        installation: &InstallationId,
    ) -> Result<bool, ExecuteError> {
        let revocation = Revocation {
            tenant: tenant.clone(),
            installation: installation.clone(),
            cause: "device_revoked".into(),
        };
        let found = self.devices.revoke(&revocation).await?;
        if found {
            self.close(&revocation).await?;
        }
        Ok(found)
    }

    /// Closes what a crash or an error left open. A server calls it when it starts.
    pub async fn finish_revocations(&self) -> Result<(), ExecuteError> {
        for revocation in self.devices.revocations().await? {
            self.close(&revocation).await?;
        }
        Ok(())
    }

    async fn close(&self, revocation: &Revocation) -> Result<(), ExecuteError> {
        let Revocation {
            tenant,
            installation,
            cause,
        } = revocation;
        let mut after = 0;
        loop {
            let page = self
                .attempts
                .deliveries(tenant, installation, after, 256)
                .await?;
            let Some(last) = page.last() else { break };
            after = last.seq;
            for delivery in &page {
                if let Message::Offer { attempt, .. } = &delivery.message {
                    let cause = cause.clone();
                    self.apply(tenant, attempt, Command::Retire { cause })
                        .await?;
                }
            }
        }
        Ok(self.devices.forget(revocation).await?)
    }
}
