//! What a device sends when an agent calls a tool of the product.
//!
//! The contract between the device and this service is in `docs/architecture.md`. The product chooses
//! the path, so it asks its own router for it, and gives the request to [`ToolCalls::handle`].

use super::answer::{Answer, Stop, internal, json, read, refuse};
use super::{Environment, Failure};
use crate::extensions::{Caller, Registry, ToolError, Tools};
use crate::runs::Runs;
use ::http::{Method, Request, Response, StatusCode};
use async_trait::async_trait;
use byok_kernel::attempt::Attempt;
use byok_kernel::{AgentId, AttemptId, InstallationId};
use byok_store::devices::Device;
use byok_wire::proof::{
    Claims as _, DEVICE_ASSERTION_MAX_TTL_MS, DeviceKeyRow, Envelope, ExpectedBinding,
    TaskAssertionClaims,
};
use byok_wire::v10::common::Uuid;
use http_body::Body;
use serde::Deserialize;
use serde_json::value::RawValue;
use std::fmt;
use std::sync::Arc;

/// The gateway of a device takes no longer call from an agent, and the assertion is short.
const CALL_BODY: usize = 5 * 1024 * 1024;

/// The accounts that the tools work with.
#[async_trait]
pub trait Accounts: Send + Sync {
    /// The connection for a toolset with a connector. Without one, the model reads that the user
    /// has to sign in.
    async fn connection(
        &self,
        caller: Caller<'_>,
        toolset: &str,
    ) -> Result<Option<String>, Failure>;
}

/// Runs the tools of the registry for the agents on the devices.
///
/// These tools change nothing. So a repeated call runs again, and no answer is stored under its
/// request id.
///
/// A body may have 5 MiB, and it is read before anybody knows who sent it, because the assertion is
/// in it. So the server in front has to limit how long a body may take, and how many requests of
/// one source it takes at once.
#[derive(Clone)]
pub struct ToolCalls {
    pub runs: Runs,
    pub registry: Arc<Registry>,
    pub accounts: Arc<dyn Accounts>,
    pub environment: Arc<dyn Environment>,
    /// The address of the Host that the devices are paired with.
    pub issuer: String,
    /// The one that the program on the device names for these toolsets.
    pub audience: String,
}

impl fmt::Debug for ToolCalls {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ToolCalls")
            .field("registry", &self.registry)
            .field("issuer", &self.issuer)
            .field("audience", &self.audience)
            .finish_non_exhaustive()
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Call<'a> {
    #[serde(borrow)]
    assertion: &'a RawValue,
    request_id: String,
    toolset: String,
    tool: String,
    #[serde(borrow)]
    input: &'a RawValue,
}

/// The same words for whatever is wrong with an assertion or its task, so that nobody learns what
/// exists here.
fn not_permitted() -> Stop {
    refuse(StatusCode::FORBIDDEN, "this task may not call this tool").into()
}

impl ToolCalls {
    pub async fn handle<B: Body>(&self, request: Request<B>) -> Response<Answer> {
        if request.method() != Method::POST {
            return refuse(StatusCode::METHOD_NOT_ALLOWED, "a call is a POST");
        }
        match self.answer(request.into_body()).await {
            Ok(answer) | Err(Stop::Refused(answer)) => answer,
            Err(Stop::Failed(failure)) => {
                self.environment.failed(&failure);
                refuse(StatusCode::INTERNAL_SERVER_ERROR, "internal error")
            }
        }
    }

    async fn answer<B: Body>(&self, body: B) -> Result<Response<Answer>, Stop> {
        let body = read(body, CALL_BODY).await?;
        let malformed = || Stop::from(refuse(StatusCode::BAD_REQUEST, "invalid tool call"));
        let call: Call<'_> = serde_json::from_str(&body).map_err(|_| malformed())?;
        if Uuid::new(&*call.request_id).is_err() || !call.input.get().starts_with('{') {
            return Err(malformed());
        }
        let assertion = Envelope::<TaskAssertionClaims>::decode(call.assertion.get());
        let assertion = assertion.map_err(|_| malformed())?;
        let claims = assertion.claims();

        let device = InstallationId::new(&*claims.device_id).map_err(|_| malformed())?;
        let device = self.runs.store().device(&device).await.map_err(internal)?;
        let device = device.ok_or_else(not_permitted)?;
        let expected = ExpectedBinding {
            issuer: &self.issuer,
            product_id: &device.product,
            audience: &self.audience,
        };
        let row = DeviceKeyRow {
            tenant_id: device.tenant.as_str(),
            product_id: &device.product,
            device_id: device.installation.as_str(),
            public_key: &device.public_key,
            // Of a proof, which this is not.
            proof_key_id: "",
            proof_key_epoch: 0,
            // The store finds no revoked device.
            revoked: false,
        };
        let now = self.environment.now();
        let verified = assertion.verify(
            &expected,
            &row,
            i64::try_from(now).map_err(internal)?,
            DEVICE_ASSERTION_MAX_TTL_MS,
        );
        verified.map_err(|_| not_permitted())?;

        let id = AttemptId::new(&*claims.task_id).map_err(|_| malformed())?;
        let attempt = self.at_work(&device, &id).await?;
        let run = attempt.run().ok_or_else(not_permitted)?;
        let offer = self.runs.offer(&device.tenant, &id).await;
        let offer = offer.map_err(internal)?.ok_or_else(not_permitted)?;
        let terms = offer.terms();
        let agent = &claims.agent_ref;
        let mut toolsets = terms.required_toolsets.iter().flat_map(|all| all.iter());
        let has_toolset = toolsets.any(|toolset| toolset.as_str() == call.toolset);
        let is_same = terms.agent_ref.agent_id.as_str() == agent.agent_id
            && terms.agent_ref.profile_revision.as_str() == agent.profile_revision
            && claims.toolset_id == call.toolset;
        if !(has_toolset && is_same) {
            return Err(not_permitted());
        }

        let caller = Caller {
            tenant: &device.tenant,
            agent: &AgentId::new(&*agent.agent_id).map_err(internal)?,
            run,
            attempt: &id,
        };
        let tools = self.tools(caller, &call.toolset).await?;

        // So late that a call that cannot run does not use its assertion up. A revocation that came
        // in the meantime wins, and so does a cancellation or an end.
        let word = format!("{} {}", TaskAssertionClaims::SCHEMA, claims.jti);
        let used = self
            .runs
            .store()
            .use_once(
                &device.installation,
                &word,
                now + DEVICE_ASSERTION_MAX_TTL_MS,
                now,
            )
            .await;
        if !used.map_err(internal)? {
            return Err(not_permitted());
        }
        self.at_work(&device, &id).await?;
        let answer = tools.call(caller, &call.toolset, &call.tool, call.input.get());
        let said = match answer.await {
            Ok(result) => serde_json::json!({ "result": result }),
            Err(error) => {
                if let ToolError::Failed(failure) = &error {
                    self.environment.failed(failure);
                }
                serde_json::json!({ "error": error.to_string() })
            }
        };
        Ok(json(StatusCode::OK, said.to_string()))
    }

    /// The attempt, if its device may still call a tool.
    async fn at_work(&self, device: &Device, id: &AttemptId) -> Result<Attempt, Stop> {
        let attempt = self.runs.store().load(&device.tenant, id).await;
        let attempt = attempt.map_err(internal)?.ok_or_else(not_permitted)?.value;
        let admitted = attempt.admits_calls(&device.installation);
        admitted.map_err(|_| not_permitted())?;
        Ok(attempt)
    }

    async fn tools(&self, caller: Caller<'_>, toolset: &str) -> Result<Tools, Stop> {
        let select = |connection: Option<&str>| {
            self.registry
                .tools(&[(toolset, connection)])
                .map_err(|error| {
                    // A mistake of the product. The device would repeat a call that got a 500.
                    self.environment.failed(&error.into());
                    let why = "the product does not offer this toolset";
                    Stop::from(refuse(StatusCode::NOT_FOUND, why))
                })
        };
        // The accounts know only the toolsets that there are.
        select(None)?;
        let connection = self.accounts.connection(caller, toolset).await;
        select(connection.map_err(Stop::Failed)?.as_deref())
    }
}
