//! The tool for the result of a task whose offer asks for a document.

use super::{Definition, Grant, GrantHolder, Listed, Permission, Tools};
use async_trait::async_trait;
use byok_runtime::ToolCall;
use byok_wire::v9::ResultContract;
use byok_wire::v9::json::Json;
use byok_wire::v9::terminal::ResultDocument;
use serde_json::value::RawValue;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use tokio::task::spawn_blocking;

const SERVER: &str = "byokagentresult";
const TOOL: &str = "submit_result";
const DESCRIPTION: &str = "Submit the structured outcome of this execution, at most once. When the \
    schema accepts an empty outcome, not calling it records an empty outcome. An accepted outcome \
    does not mean that the execution succeeded.";

const ACCEPTED: &str = "the outcome is accepted";

/// Takes one result that follows the contract and the schema of the offer. It lives as long as the
/// task and is lost with it: only the terminal of the task is a durable result.
#[derive(Debug)]
pub struct SubmitResult {
    contract: Arc<ResultContract>,
    state: Mutex<State>,
    grant: (GrantHolder, Grant),
}

#[derive(Debug)]
enum State {
    NotCalled,
    /// Every result so far was wrong, or did not get here.
    Refused,
    Accepted(ResultDocument),
}

impl SubmitResult {
    /// What an agent calls the tool.
    pub const NAME: &str = "mcp__byokagentresult__submit_result";

    pub fn new(contract: ResultContract) -> Self {
        Self {
            contract: Arc::new(contract),
            state: Mutex::new(State::NotCalled),
            grant: Grant::new(),
        }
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
                .contract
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
    fn listed(&self) -> Listed {
        let Ok(input_schema) = RawValue::from_string(self.contract.schema().json().to_text())
        else {
            unreachable!("the text of JSON is JSON")
        };
        let definition = Definition {
            name: TOOL.into(),
            description: DESCRIPTION.into(),
            input_schema,
            only_reads: false,
            is_harmless: true,
        };
        Listed::new(SERVER, vec![definition])
    }

    /// An agent that lost its outcome must not look like one that has an empty one.
    fn needs_arguments(&self) -> bool {
        true
    }

    /// The result is only the one of its own task.
    fn is_for_read_only(&self, _: &str) -> bool {
        true
    }

    fn attempted(&self) {
        let mut state = self.state();
        if matches!(&*state, State::NotCalled) {
            *state = State::Refused;
        }
    }

    async fn call(&self, _: &str, arguments: &str) -> Result<String, String> {
        let (contract, arguments) = (self.contract.clone(), arguments.to_owned());
        // It can take long.
        let result = spawn_blocking(move || admit(&contract, &arguments)).await;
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
                    "the outcome is not accepted, because it breaks its schema or a rule: {problems}"
                ))
            }
        }
    }
}

fn admit(contract: &ResultContract, arguments: &str) -> Result<ResultDocument, String> {
    let result = Json::parse(arguments).map_err(|error| error.to_string())?;
    contract.admit(result).map_err(|mismatches| {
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
