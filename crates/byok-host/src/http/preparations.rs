//! `PUT /byok/input-preparations/{requestId}/completion` and
//! `GET /byok/input-preparations/{requestId}?agentId=...&profileRevision=...`.

use super::answer::{Answer, Stop, internal, json, read, refuse};
use super::{App, SMALL_BODY};
use crate::runs::PreparationNotTaken;
use byok_wire::v10::common::{AgentId, AgentProfileRevision, AgentRef, Uuid};
use byok_wire::v10::http::{Body as _, InputPreparationCompletionRequest};
use http::request::Parts;
use http::{Response, StatusCode};
use percent_encoding::percent_decode_str;

pub(super) const PATH: &str = "/byok/input-preparations/";

impl App {
    pub(super) async fn preparation_taken<B: http_body::Body>(
        &self,
        parts: &Parts,
        body: B,
    ) -> Result<Response<Answer>, Stop> {
        let device = self.authenticate(parts).await?;
        let raw = read(body, SMALL_BODY).await?;
        let said = InputPreparationCompletionRequest::decode(&raw).map_err(|_| {
            refuse(
                StatusCode::UNPROCESSABLE_ENTITY,
                "invalid input preparation completion",
            )
        })?;
        if parts.uri.path() != said.path() {
            return Ok(mismatch());
        }
        let now = self.environment.now();
        let taken = self
            .runs
            .take_preparation(&device.tenant, &device.installation, &said, now);
        match taken.await.map_err(internal)? {
            Ok(readback) => Ok(json(StatusCode::OK, readback.encode())),
            Err(PreparationNotTaken::NotFound) => Ok(not_found()),
            Err(PreparationNotTaken::ReceiptMismatch) => Ok(mismatch()),
            Err(PreparationNotTaken::CompletionConflict) => Ok(refuse(
                StatusCode::CONFLICT,
                "input_preparation_completion_conflict",
            )),
        }
    }

    pub(super) async fn preparation_status(&self, parts: &Parts) -> Result<Response<Answer>, Stop> {
        let device = self.authenticate(parts).await?;
        let segment = parts.uri.path().strip_prefix(PATH).unwrap_or_default();
        if segment.is_empty() || segment.contains('/') {
            return Ok(invalid_request_id());
        }
        let request_id = Uuid::new(segment).map_err(|_| invalid_request_id())?;
        let agent_ref = parse_status_query(parts.uri.query().unwrap_or_default())?;
        let status = self
            .runs
            .preparation_status(
                &device.tenant,
                &device.installation,
                &request_id,
                &agent_ref,
            )
            .await
            .map_err(internal)?;
        match status {
            Some(readback) => Ok(json(StatusCode::OK, readback.encode())),
            None => Ok(not_found()),
        }
    }
}

fn parse_status_query(query: &str) -> Result<AgentRef, Stop> {
    let (mut agent_id, mut profile_revision) = (None, None);
    for pair in query.split('&').filter(|pair| !pair.is_empty()) {
        let Some((name, value)) = pair.split_once('=') else {
            return Err(invalid_query().into());
        };
        let decoded = percent_decode_str(value)
            .decode_utf8()
            .map_err(|_| invalid_query())?
            .into_owned();
        match name {
            "agentId" if agent_id.is_none() => agent_id = Some(decoded),
            "profileRevision" if profile_revision.is_none() => profile_revision = Some(decoded),
            _ => return Err(invalid_query().into()),
        }
    }
    let (Some(agent_id), Some(profile_revision)) = (agent_id, profile_revision) else {
        return Err(invalid_query().into());
    };
    Ok(AgentRef {
        agent_id: AgentId::new(&agent_id).map_err(|_| invalid_query())?,
        profile_revision: AgentProfileRevision::new(&profile_revision)
            .map_err(|_| invalid_query())?,
    })
}

fn not_found() -> Response<Answer> {
    refuse(StatusCode::NOT_FOUND, "input_preparation_request_not_found")
}

fn mismatch() -> Response<Answer> {
    refuse(
        StatusCode::UNPROCESSABLE_ENTITY,
        "input_preparation_receipt_mismatch",
    )
}

fn invalid_request_id() -> Response<Answer> {
    refuse(
        StatusCode::UNPROCESSABLE_ENTITY,
        "invalid input preparation request id",
    )
}

fn invalid_query() -> Response<Answer> {
    refuse(
        StatusCode::UNPROCESSABLE_ENTITY,
        "invalid input preparation status query",
    )
}
