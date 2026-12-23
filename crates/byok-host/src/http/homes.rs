//! `PUT /byok/agent-home-projections/{request}/completion`: what a device did with the text of
//! [`Runs::give_home`](crate::runs::Runs::give_home).

use super::App;
use super::answer::{Answer, Stop, internal, json, read, refuse};
use crate::runs::homes::NotTaken;
use byok_wire::v9::common::Timestamp;
use byok_wire::v9::date_time;
use byok_wire::v9::http::{Body, HomeProjectionCompletion, HomeProjectionReadback};
use http::request::Parts;
use http::{Response, StatusCode};

pub(super) const PATH: &str = "/byok/agent-home-projections/";

impl App {
    pub(super) async fn home_taken<B: http_body::Body>(
        &self,
        parts: &Parts,
        body: B,
    ) -> Result<Response<Answer>, Stop> {
        let device = self.authenticate(parts).await?;
        let said = read(body, HomeProjectionCompletion::MAX_BODY).await?;
        let said = HomeProjectionCompletion::decode(&said)
            .map_err(|_| refuse(StatusCode::BAD_REQUEST, "invalid completion"))?;
        if said.path() != parts.uri.path() {
            return Ok(mismatch());
        }
        let now = self.environment.now();
        let (tenant, installation) = (&device.tenant, &device.installation);
        let taken = self.runs.take_home(tenant, installation, &said, now);
        let answer = match taken.await.map_err(internal)? {
            Ok(answer) => answer,
            Err(NotTaken::Unknown) => {
                let why = "agent_home_projection_request_not_found";
                return Ok(refuse(StatusCode::NOT_FOUND, why));
            }
            Err(NotTaken::Mismatch) => return Ok(mismatch()),
            Err(NotTaken::Answered) => {
                let why = "agent_home_projection_completion_conflict";
                return Ok(refuse(StatusCode::CONFLICT, why));
            }
        };
        let completed_at = Timestamp::new(date_time(answer.at)).map_err(internal)?;
        let stored = HomeProjectionReadback {
            tenant_id: tenant.to_string(),
            device_id: installation.to_string(),
            request_id: said.request_id,
            agent_ref: said.agent_ref,
            projection_hash: said.projection_hash,
            status: said.outcome.into(),
            completed_at: Some(completed_at),
        };
        Ok(json(StatusCode::OK, stored.encode()))
    }
}

fn mismatch() -> Response<Answer> {
    let why = "agent_home_projection_receipt_mismatch";
    refuse(StatusCode::UNPROCESSABLE_ENTITY, why)
}
