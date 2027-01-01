//! How an installation gets in, and how it is known afterwards.
//!
//! A pairing code of the product registers the public key of the device. The device then signs a
//! nonce whenever it needs a new access token. The row of the device is the authority at every
//! request, so a revocation takes effect at once, also for a poll that is waiting.

use super::answer::{Answer, Stop, internal, json, refuse, unauthorized};
use super::{App, secret};
use byok_kernel::{InstallationId, TenantId};
use byok_store::StoreError;
use byok_store::devices::{AccessToken, Device, Enrolled, Enrollment, Revocation};
use byok_store::runs::RunError;
use byok_wire::v10::http::{
    Body, ChallengeRequest, ChallengeResponse, DeviceDigest, DeviceId, DeviceNotRegisteredCode,
    DeviceNotRegisteredResponse, InvalidCodeCode, InvalidCodeError, PairRequest, PairResponse,
    PairSupersededResponse, PairingCodeInvalidResponse, SecretText, SupersededCode,
    SupersededError, TenantId as WireTenantId, TokenRequest, TokenResponse,
};
use byok_wire::v10::{Nullable, Positive};
use http::request::Parts;
use http::{Response, StatusCode, header};

const NONCE_MS: u64 = 5 * 60_000;

/// The client gives up at once on this code. Without it, it renews and tries again.
fn not_registered() -> Response<Answer> {
    let body = DeviceNotRegisteredResponse {
        error: "unknown or revoked device".into(),
        code: DeviceNotRegisteredCode::NotRegistered,
    };
    json(StatusCode::UNAUTHORIZED, body.encode())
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
        let Some(code) = secret::code_id(request.pairing_code.expose()) else {
            return Ok(code_refused());
        };
        let id = format!("dev_{}", secret::random_uuid(&*self.environment));
        let (access_token, token) = self.new_token();
        let enrollment = Enrollment {
            code: code.to_owned(),
            secret: secret::hash(request.pairing_code.expose()),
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
            .runs
            .store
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
        self.runs
            .store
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
        if !secret::signed_nonce(
            &device.public_key,
            &request.nonce,
            request.signature.expose(),
        ) {
            return Ok(unauthorized());
        }
        let (access_token, token) = self.new_token();
        let redeemed = self
            .runs
            .store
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
        self.runs.store.device(&id).await.map_err(internal)
    }

    fn new_token(&self) -> (SecretText, AccessToken) {
        let token = SecretText::new(secret::random_text(&*self.environment));
        let lifetime = u64::from(self.settings.access_token_seconds) * 1000;
        let stored = AccessToken {
            hash: secret::hash(token.expose()),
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
            .runs
            .store
            .token_holder(&token, self.environment.now())
            .await;
        Ok(holder.map_err(internal)?.ok_or_else(unauthorized)?)
    }

    /// Ends the access of a device, closes its open runs and removes the texts that it was given for
    /// its agents. Returns `false` when the tenant has no such device. After an error, the same call
    /// finishes the work.
    pub async fn revoke(
        &self,
        tenant: &TenantId,
        installation: &InstallationId,
    ) -> Result<bool, RunError> {
        let revocation = Revocation {
            tenant: tenant.clone(),
            installation: installation.clone(),
            cause: "device_revoked".into(),
        };
        let found = self.runs.store.revoke(&revocation).await?;
        if found {
            self.close(&revocation).await?;
        }
        Ok(found)
    }

    /// Closes what a revocation left open: a pairing whose client went away, a crash or an error. A
    /// server calls it when it starts and then on a timer, because nobody repeats such a request.
    /// One that fails stops no other one, and stays for the next call.
    pub async fn finish_revocations(&self) -> Result<Vec<(Revocation, RunError)>, StoreError> {
        let mut failed = Vec::new();
        for revocation in self.runs.store.revocations().await? {
            if let Err(error) = self.close(&revocation).await {
                failed.push((revocation, error));
            }
        }
        Ok(failed)
    }

    /// Takes one commit for each run and each text, so the record of the revocation goes last.
    async fn close(&self, revocation: &Revocation) -> Result<(), RunError> {
        let Revocation {
            tenant,
            installation,
            cause,
        } = revocation;
        let now = self.environment.now();
        self.runs.retire(tenant, installation, cause, now).await?;
        self.forget_member(tenant, installation).await?;
        self.runs.forget_homes(tenant, installation).await?;
        self.runs.forget_preparations(tenant, installation).await?;
        Ok(self.runs.store.forget(revocation).await?)
    }
}
