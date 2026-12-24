//! `/byok/e2ee/...` for a device and `/byok/host/members/...` for the product, which speaks for the
//! client member of its user.
//!
//! A device signs each of its writes, and sends its access token with each read.

use super::answer::{Answer, Stop, internal, json, read, refuse, unauthorized};
use super::{App, SMALL_BODY};
use crate::members::{Members, MembersError, Refusal, Signed, Write, fit_together};
use byok_kernel::{InstallationId, TenantId};
use byok_store::StoreError;
use byok_wire::member::http::{
    APPEND_OPERATION, CHAIN_PATH, ClientRelay, KEY_PACKAGES_PATH, MAX_APPENDED_ENTRIES,
    MAX_PUT_PACKAGES, MAX_READ_ENTRIES, MEMBER_KEY_PATH, PAIRING_MAC_PATH, PUT_OPERATION,
    REGISTER_OPERATION, Registration, is_scope_id, read_list, write_list,
};
use byok_wire::member::{ChainEntry, MAX_CHAIN_ENTRY_BYTES};
use byok_wire::proof::{
    DEVICE_PROOF_HEADER, DEVICE_PROOF_KEY, DeviceKeyRow, DeviceProofClaims, Envelope, ProofLimits,
    ProofRequest,
};
use byok_wire::sealed::ScopeKeyPackage;
use http::request::Parts;
use http::{Method, Response, StatusCode};
use percent_encoding::percent_decode_str;
use serde_json::{Map, Value, json};
use std::collections::BTreeMap;

/// One full list of entries with what is around it.
const LIST_BODY: usize = MAX_APPENDED_ENTRIES * MAX_CHAIN_ENTRY_BYTES + 64 * 1024;
const REQUEST_ID_CHARS: usize = 120;
const MAX_NUMBER: i64 = (1 << 53) - 1;

pub(super) fn serves(path: &str) -> bool {
    path.starts_with("/byok/e2ee/") || path.starts_with("/byok/host/members/")
}

impl From<MembersError> for Stop {
    fn from(error: MembersError) -> Self {
        match error {
            MembersError::Refused(refusal) => refusal.into(),
            MembersError::Store(_) | MembersError::Unreadable(_) => internal(error),
        }
    }
}

impl From<Refusal> for Stop {
    fn from(refusal: Refusal) -> Self {
        let status = if refusal == Refusal::Invalid {
            StatusCode::BAD_REQUEST
        } else {
            StatusCode::CONFLICT
        };
        let body = json!({ "error": refusal.to_string() });
        json(status, body.to_string()).into()
    }
}

/// The parameters of a query. Every name may come once, and no unknown one.
struct Query(BTreeMap<String, String>);

impl Query {
    fn read(parts: &Parts, names: &[&str]) -> Result<Self, Refusal> {
        let mut query = BTreeMap::new();
        let text = parts.uri.query().unwrap_or_default();
        for pair in text.split('&').filter(|pair| !pair.is_empty()) {
            let (name, value) = pair.split_once('=').unwrap_or((pair, ""));
            let value = value.replace('+', " ");
            let value = percent_decode_str(&value).decode_utf8();
            let value = value.map_err(|_| Refusal::Invalid)?.into_owned();
            if !names.contains(&name) || query.insert(name.to_owned(), value).is_some() {
                return Err(Refusal::Invalid);
            }
        }
        Ok(Self(query))
    }

    fn text(&self, name: &str) -> Option<&str> {
        self.0.get(name).map(String::as_str)
    }

    fn number(&self, name: &str, least: i64) -> Result<Option<i64>, Refusal> {
        let Some(text) = self.text(name) else {
            return Ok(None);
        };
        let digits = text.bytes().all(|byte| byte.is_ascii_digit());
        let number = text.parse().ok().filter(|_| digits);
        let number = number.filter(|number| (least..=MAX_NUMBER).contains(number));
        number.map(Some).ok_or(Refusal::Invalid)
    }

    fn scope(&self) -> Result<&str, Refusal> {
        let scope = self.text("scopeId").filter(|scope| is_scope_id(scope));
        scope.ok_or(Refusal::Invalid)
    }
}

fn entries(body: &str) -> Result<Write, Refusal> {
    let list = read_list(body, "entries").ok_or(Refusal::Invalid)?;
    let entries: Result<Vec<_>, _> = list
        .iter()
        .map(|text| ChainEntry::from_json(text))
        .collect();
    let entries = entries.map_err(|_| Refusal::Invalid)?;
    let follow = |pair: &[ChainEntry]| pair[0].seq.get() + 1 == pair[1].seq.get();
    if (1..=MAX_APPENDED_ENTRIES).contains(&entries.len()) && entries.windows(2).all(follow) {
        Ok(Write::Append(entries))
    } else {
        Err(Refusal::Invalid)
    }
}

fn packages(body: &str) -> Result<Write, Refusal> {
    let list = read_list(body, "packages").ok_or(Refusal::Invalid)?;
    let packages: Result<Vec<_>, _> = list
        .iter()
        .map(|text| ScopeKeyPackage::from_json(text))
        .collect();
    let packages = packages.map_err(|_| Refusal::Invalid)?;
    if (1..=MAX_PUT_PACKAGES).contains(&packages.len()) && fit_together(&packages) {
        Ok(Write::Put(packages))
    } else {
        Err(Refusal::Invalid)
    }
}

fn registration(body: &str) -> Result<Write, Refusal> {
    let registration = Registration::from_json(body).ok_or(Refusal::Invalid)?;
    Ok(Write::Register(Box::new(registration)))
}

/// `{ deviceId, mac, member, chainHead }`.
fn relay(body: &str) -> Result<Write, Refusal> {
    let mut body: Map<String, Value> = serde_json::from_str(body).map_err(|_| Refusal::Invalid)?;
    let Some(Value::String(device)) = body.remove("deviceId") else {
        return Err(Refusal::Invalid);
    };
    let relay = ClientRelay::from_json(&Value::Object(body).to_string());
    let relay = Box::new(relay.ok_or(Refusal::Invalid)?);
    Ok(Write::Relay { device, relay })
}

fn good(body: String) -> Result<Response<Answer>, Stop> {
    Ok(json(StatusCode::OK, body))
}

impl App {
    fn member_rows(&self) -> Members {
        Members(self.runs.store.clone())
    }

    pub(super) async fn members<B: http_body::Body>(
        &self,
        parts: &Parts,
        body: B,
    ) -> Result<Response<Answer>, Stop> {
        let path = parts.uri.path();
        if path.starts_with("/byok/host/") {
            return self.members_of_product(parts, body).await;
        }
        match (&parts.method, path) {
            (&Method::POST, MEMBER_KEY_PATH) => {
                self.signed(parts, body, REGISTER_OPERATION, registration)
                    .await
            }
            (&Method::POST, CHAIN_PATH) => {
                self.signed(parts, body, APPEND_OPERATION, entries).await
            }
            (&Method::POST, KEY_PACKAGES_PATH) => {
                self.signed(parts, body, PUT_OPERATION, packages).await
            }
            (&Method::GET, CHAIN_PATH) => {
                let device = self.authenticate(parts).await?;
                self.chain(&device.tenant, parts).await
            }
            (&Method::GET, KEY_PACKAGES_PATH) => {
                let device = self.authenticate(parts).await?;
                let query = Query::read(parts, &["scopeId", "epoch", "afterEpoch"])?;
                query.scope()?;
                let id = device.installation.as_str();
                // A device sees only what is wrapped for it.
                let member = self.member_rows().member_of(&device.tenant, id).await?;
                self.key_packages(&device.tenant, &query, Some(&member))
                    .await
            }
            (&Method::GET, PAIRING_MAC_PATH) => {
                let device = self.authenticate(parts).await?;
                Query::read(parts, &[])?;
                let (rows, now) = (self.member_rows(), self.environment.now());
                let relay = rows.relay(&device.tenant, device.installation.as_str(), now);
                match relay.await? {
                    Some(relay) => good(relay),
                    None => Ok(refuse(StatusCode::NOT_FOUND, "e2ee_pairing_mac_not_found")),
                }
            }
            _ => Ok(refuse(StatusCode::NOT_FOUND, "not found")),
        }
    }

    /// The signature covers the body, so it comes with every write and serves for no other one.
    async fn signed<B: http_body::Body>(
        &self,
        parts: &Parts,
        body: B,
        operation: &str,
        decode: fn(&str) -> Result<Write, Refusal>,
    ) -> Result<Response<Answer>, Stop> {
        let body = read(body, LIST_BODY).await?;
        let header = parts.headers.get(DEVICE_PROOF_HEADER);
        let proof = header.and_then(|header| header.to_str().ok());
        let proof = proof.and_then(|text| Envelope::<DeviceProofClaims>::decode_header(text).ok());
        let proof = proof.ok_or_else(unauthorized)?;
        let claims = proof.claims();
        let id = InstallationId::new(claims.device_id.clone()).map_err(|_| unauthorized())?;
        let device = self.runs.store.device(&id).await.map_err(internal)?;
        let device = device.ok_or_else(unauthorized)?;
        let (proof_key_id, proof_key_epoch) = DEVICE_PROOF_KEY;
        let row = DeviceKeyRow {
            tenant_id: device.tenant.as_str(),
            product_id: &device.product,
            device_id: device.installation.as_str(),
            public_key: &device.public_key,
            proof_key_id,
            proof_key_epoch,
            revoked: false,
        };
        let path = parts.uri.path_and_query().map(|target| target.as_str());
        let request = ProofRequest {
            method: parts.method.as_str(),
            path: path.unwrap_or_default(),
            operation,
            resource: parts.uri.path(),
            body: body.as_bytes(),
        };
        let (now, limits) = (self.environment.now(), ProofLimits::default());
        proof
            .verify(&request, &row, now.cast_signed(), limits)
            .map_err(|_| unauthorized())?;
        if claims.request_id.encode_utf16().count() > REQUEST_ID_CHARS {
            return Err(Refusal::Request.into());
        }
        let write = decode(&body)?;
        if let Write::Register(registration) = &write
            && registration.member.device_id() != Some(device.installation.as_str())
        {
            return Err(Refusal::Invalid.into());
        }
        let signed = Signed {
            device: device.installation.as_str().to_owned(),
            request: claims.request_id.clone(),
            binding: format!("{operation} {}", claims.body_sha256),
            // It may be issued this much ahead of this clock, and is refused this much later.
            until: now + 2 * limits.clock_skew_ms + 1,
        };
        let rows = self.member_rows();
        good(
            rows.write(&device.tenant, &write, Some(&signed), now)
                .await?,
        )
    }

    async fn chain(&self, tenant: &TenantId, parts: &Parts) -> Result<Response<Answer>, Stop> {
        let query = Query::read(parts, &["afterSeq", "limit"])?;
        let after = query.number("afterSeq", 0)?.unwrap_or(0);
        let most = MAX_READ_ENTRIES as i64;
        let limit = query.number("limit", 1)?.unwrap_or(most);
        if limit > most {
            return Err(Refusal::Invalid.into());
        }
        let entries = self.member_rows().chain(tenant, after, limit).await?;
        good(write_list("entries", &entries))
    }

    /// The packages of one epoch, or a page of those that one member has after an epoch.
    async fn key_packages(
        &self,
        tenant: &TenantId,
        query: &Query,
        recipient: Option<&str>,
    ) -> Result<Response<Answer>, Stop> {
        let (rows, scope) = (self.member_rows(), query.scope()?);
        let epoch = query.number("epoch", 1)?;
        let after = query.number("afterEpoch", 0)?;
        match (epoch, after, recipient) {
            (Some(epoch), None, _) => {
                let packages = rows.packages(tenant, scope, epoch, recipient).await?;
                good(write_list("packages", &packages))
            }
            (None, Some(after), Some(member)) => {
                let page = rows.packages_after(tenant, scope, after, member).await?;
                let (packages, newest) = (page.0.join(","), json!(page.1));
                good(format!(
                    "{{\"packages\":[{packages}],\"scopeHeadEpoch\":{newest}}}"
                ))
            }
            _ => Err(Refusal::Invalid.into()),
        }
    }

    async fn members_of_product<B: http_body::Body>(
        &self,
        parts: &Parts,
        body: B,
    ) -> Result<Response<Answer>, Stop> {
        let tenant = self.owner(parts).await?.tenant;
        let (rows, now) = (self.member_rows(), self.environment.now());
        let missing = || refuse(StatusCode::NOT_FOUND, "not found");
        match (&parts.method, parts.uri.path()) {
            (&Method::GET, "/byok/host/members/chain") => self.chain(&tenant, parts).await,
            (&Method::POST, "/byok/host/members/chain") => {
                let write = entries(&read(body, LIST_BODY).await?)?;
                good(rows.write(&tenant, &write, None, now).await?)
            }
            (&Method::POST, "/byok/host/members/key-packages") => {
                let write = packages(&read(body, LIST_BODY).await?)?;
                good(rows.write(&tenant, &write, None, now).await?)
            }
            (&Method::GET, "/byok/host/members/key-packages") => {
                let names = ["scopeId", "epoch", "afterEpoch", "recipient"];
                let query = Query::read(parts, &names)?;
                self.key_packages(&tenant, &query, query.text("recipient"))
                    .await
            }
            (&Method::GET, "/byok/host/members/registration") => {
                let query = Query::read(parts, &["deviceId"])?;
                let device = query.text("deviceId").ok_or(Refusal::Invalid)?;
                self.own_device(&tenant, device).await?;
                let found = rows.registration(&tenant, device, now).await?;
                let (member, mac) = found.ok_or_else(missing)?;
                let mac = mac.map(|mac| format!(",\"deviceMac\":{}", json!(mac)));
                let mac = mac.unwrap_or_default();
                good(format!("{{\"member\":{member}{mac}}}"))
            }
            (&Method::POST, "/byok/host/members/pairing-mac") => {
                let write = relay(&read(body, SMALL_BODY).await?)?;
                if let Write::Relay { device, .. } = &write {
                    self.own_device(&tenant, device).await?;
                }
                good(rows.write(&tenant, &write, None, now).await?)
            }
            _ => Err(missing().into()),
        }
    }

    /// Refuses a device that this tenant does not have, or not any more.
    async fn own_device(&self, tenant: &TenantId, id: &str) -> Result<(), Stop> {
        let missing = || refuse(StatusCode::NOT_FOUND, "not found");
        let id = InstallationId::new(id).map_err(|_| missing())?;
        let device = self.runs.store.device(&id).await.map_err(internal)?;
        let device = device.filter(|device| device.tenant == *tenant);
        device.map(|_| ()).ok_or_else(|| missing().into())
    }

    /// Nobody wraps a key for a device that lost its access, and what was wrapped for it goes.
    pub(super) async fn forget_member(
        &self,
        tenant: &TenantId,
        installation: &InstallationId,
    ) -> Result<(), StoreError> {
        let (rows, device) = (self.member_rows(), installation.as_str().to_owned());
        let forgotten = async {
            match rows.member_of(tenant, &device).await {
                // Most devices never had one.
                Err(MembersError::Refused(_)) => return Ok(()),
                found => found.map(|_| ())?,
            }
            let write = Write::Forget { device };
            let now = self.environment.now();
            rows.write(tenant, &write, None, now).await.map(|_| ())
        };
        forgotten.await.map_err(|error| match error {
            MembersError::Store(error) => error,
            error @ (MembersError::Refused(_) | MembersError::Unreadable(_)) => {
                StoreError::Backend(error.into())
            }
        })
    }
}
