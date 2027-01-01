//! What the product asks for. The [`Login`](super::Login) says for which tenant.

use super::answer::{Answer, Stop, internal, json, read, refuse, unauthorized};
use super::{App, Failure, Owner, SMALL_BODY, secret};
use byok_kernel::InstallationId;
use byok_store::devices::PairingCode;
use byok_wire::v10::http::TenantId as WireTenantId;
use http::request::Parts;
use http::{Response, StatusCode};
use serde::Deserialize;
use std::fmt;

const CODE_MS: u64 = 10 * 60_000;
const CODE_TRIES: u32 = 5;
/// Every device keeps it, and every `conn.hello` repeats it.
const PRODUCT_CHARS: usize = 64;

/// A new pairing code. Whoever has it can add a device to the tenant.
pub struct IssuedCode {
    pub code: String,
    pub expires_at: u64,
}

impl fmt::Debug for IssuedCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IssuedCode")
            .field("expires_at", &self.expires_at)
            .finish_non_exhaustive()
    }
}

impl App {
    /// For a product that issues codes in its own process.
    pub async fn issue_pairing_code(&self, owner: Owner) -> Result<IssuedCode, Failure> {
        // A device could not read the answer to its pairing otherwise.
        WireTenantId::new(owner.tenant.as_str())?;
        if owner.product.chars().count() > PRODUCT_CHARS {
            return Err("a product id has at most 64 characters".into());
        }
        let now = self.environment.now();
        let expires_at = now + CODE_MS;
        loop {
            let code = secret::random_code(&*self.environment);
            let issued = PairingCode {
                id: secret::code_id(&code).unwrap_or_default().to_owned(),
                secret: secret::hash(&code),
                tenant: owner.tenant.clone(),
                product: owner.product.clone(),
                tries: CODE_TRIES,
                expires_at,
            };
            // There are 2^20 ids, so with few codes in use the next one is free.
            if self.runs.store.issue_code(issued, now).await? {
                return Ok(IssuedCode { code, expires_at });
            }
        }
    }

    pub(super) async fn issue_code(&self, parts: &Parts) -> Result<Response<Answer>, Stop> {
        let owner = self.owner(parts).await?;
        let IssuedCode { code, expires_at } = self.issue_pairing_code(owner).await?;
        let body = serde_json::json!({ "pairingCode": code, "expiresAt": expires_at });
        Ok(json(StatusCode::OK, body.to_string()))
    }

    pub(super) async fn revoke_device<B: http_body::Body>(
        &self,
        parts: &Parts,
        body: B,
    ) -> Result<Response<Answer>, Stop> {
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase", deny_unknown_fields)]
        struct Request {
            device_id: InstallationId,
        }
        let owner = self.owner(parts).await?;
        let Request { device_id } = serde_json::from_str(&read(body, SMALL_BODY).await?)
            .map_err(|_| refuse(StatusCode::BAD_REQUEST, "invalid request body"))?;
        if self
            .revoke(&owner.tenant, &device_id)
            .await
            .map_err(internal)?
        {
            Ok(json(StatusCode::OK, "{}".into()))
        } else {
            Ok(refuse(StatusCode::NOT_FOUND, "not found"))
        }
    }

    pub(super) async fn owner(&self, parts: &Parts) -> Result<Owner, Stop> {
        Ok(self.login.owner(parts).await?.ok_or_else(unauthorized)?)
    }
}
