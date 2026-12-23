//! The tool for the result of a task whose offer asks for a document.

use super::{Definition, Grant, GrantHolder, Permission, Tools};
use async_trait::async_trait;
use byok_runtime::{OpenError, ToolCall};
use byok_wire::v9::ResultSchema;
use byok_wire::v9::json::Json;
use byok_wire::v9::terminal::ResultDocument;
use serde_json::value::RawValue;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use tokio::task::spawn_blocking;

const TOOL: &str = "submit_result";
const DESCRIPTION: &str = "Submit the structured outcome of this execution, at most once. When the \
    schema accepts an empty outcome, not calling it records an empty outcome. An accepted outcome \
    does not mean that the execution succeeded.";

/// Every other contract belongs to a product, and its schema says everything.
const OWN_CONTRACTS: &str = "bot-turn-outcome.";
const ACCEPTED: &str = "the outcome is accepted";

/// Takes one result that follows the schema of the offer. It lives as long as the task and is lost
/// with it: only the terminal of the task is a durable result.
#[derive(Debug)]
pub struct SubmitResult {
    schema: Arc<ResultSchema>,
    state: Mutex<State>,
    grant: (GrantHolder, Grant),
}

#[derive(Debug)]
enum State {
    NotCalled,
    /// Every result so far was wrong.
    Refused,
    Accepted(ResultDocument),
}

impl SubmitResult {
    /// The name for [`super::Gateway::serve`].
    pub const SERVER: &str = "byokagentresult";

    /// `contract` and `schema` are those of the offer.
    ///
    /// # Errors
    ///
    /// For every contract of byok itself. It has rules that a schema cannot express, and the Host would
    /// refuse a result that breaks one, after the user paid for the turn. Nothing here knows them yet.
    pub fn new(contract: &str, schema: ResultSchema) -> Result<Self, OpenError> {
        if contract.starts_with(OWN_CONTRACTS) {
            let reason = format!("this device cannot check a result of the contract {contract}");
            return Err(OpenError::Failed(reason));
        }
        Ok(Self {
            schema: Arc::new(schema),
            state: Mutex::new(State::NotCalled),
            grant: Grant::new(),
        })
    }

    /// What the task has to report when its turn has completed. An agent that had nothing to submit
    /// has submitted `{}`, if the schema allows it. `None` when there is no result, and then the task
    /// has failed.
    ///
    /// Close the server first. A result that comes later is lost, although the agent was told that it
    /// is accepted.
    pub fn result(&self) -> Option<ResultDocument> {
        match &*self.state() {
            State::NotCalled => self
                .schema
                .admit(Json::Object([].into_iter().collect()))
                .ok(),
            State::Refused => None,
            State::Accepted(result) => Some(result.clone()),
        }
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[async_trait]
impl Tools for SubmitResult {
    fn definitions(&self) -> Vec<Definition> {
        let Ok(input_schema) = RawValue::from_string(self.schema.json().to_text()) else {
            unreachable!("the text of JSON is JSON")
        };
        vec![Definition {
            name: TOOL.into(),
            description: DESCRIPTION.into(),
            input_schema,
            only_reads: false,
            is_harmless: true,
        }]
    }

    /// An agent that lost its outcome must not look like one that has an empty one.
    fn needs_arguments(&self) -> bool {
        true
    }

    async fn call(&self, _: &str, arguments: &str) -> Result<String, String> {
        let (schema, arguments) = (self.schema.clone(), arguments.to_owned());
        // It can take long.
        let result = spawn_blocking(move || admit(&schema, &arguments)).await;
        let result = result.unwrap_or_else(|error| Err(error.to_string()));
        let mut state = self.state();
        match (&*state, result) {
            // Equal, but perhaps in another order: the bytes of the first one stay.
            (State::Accepted(first), Ok(result)) if *first == result => Ok(ACCEPTED.into()),
            (State::Accepted(_), Ok(_)) => {
                Err("an outcome was accepted already, and it cannot change".into())
            }
            (_, Ok(result)) => {
                *state = State::Accepted(result);
                Ok(ACCEPTED.into())
            }
            (before, Err(problems)) => {
                if !matches!(before, State::Accepted(_)) {
                    *state = State::Refused;
                }
                Err(format!(
                    "the outcome is not accepted, because it does not follow the schema: {problems}"
                ))
            }
        }
    }
}

fn admit(schema: &ResultSchema, arguments: &str) -> Result<ResultDocument, String> {
    let result = Json::parse(arguments).map_err(|error| error.to_string())?;
    schema.admit(result).map_err(|mismatches| {
        let lines = mismatches.iter().map(|mismatch| format!("\n{mismatch}"));
        lines.collect()
    })
}

/// The result goes to whoever sent the offer, so nobody else has to allow it.
#[async_trait]
impl Permission for SubmitResult {
    async fn ask(&self, _: &ToolCall) -> Result<Grant, String> {
        Ok(self.grant.1.clone())
    }
}
