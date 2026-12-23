//! The tool for the result of a task whose offer asks for a document.

use super::{Definition, Grant, GrantHolder, Permission, Tools};
use async_trait::async_trait;
use byok_runtime::ToolCall;
use byok_wire::v9::ResultSchema;
use byok_wire::v9::json::Json;
use byok_wire::v9::terminal::ResultDocument;
use serde_json::value::RawValue;
use std::fmt::Write as _;
use std::sync::{Mutex, MutexGuard, PoisonError};

const TOOL: &str = "submit_result";
const DESCRIPTION: &str = "Submit the structured outcome of this execution, at most once. When the \
    schema accepts an empty outcome, not calling it records an empty outcome. An accepted outcome \
    does not mean that the execution succeeded.";

const ACCEPTED: &str = "the outcome is accepted";

/// Takes one result that follows the schema of the offer. It lives as long as the task and is lost
/// with it: only the terminal of the task is a durable result.
#[derive(Debug)]
pub struct SubmitResult {
    schema: ResultSchema,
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

    pub fn new(schema: ResultSchema) -> Self {
        Self {
            schema,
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
        }]
    }

    async fn call(&self, _: &str, arguments: &str) -> Result<String, String> {
        let result = Json::parse(arguments).map_err(|error| error.to_string());
        let result = result.and_then(|result| {
            self.schema.admit(result).map_err(|mismatches| {
                let mut text = String::new();
                for mismatch in mismatches {
                    let _ = write!(text, "\n{:?}: {}", mismatch.pointer, mismatch.problem);
                }
                text
            })
        });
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

/// The result goes to whoever sent the offer, so nobody else has to allow it.
#[async_trait]
impl Permission for SubmitResult {
    async fn ask(&self, _: &ToolCall) -> Result<Grant, String> {
        Ok(self.grant.1.clone())
    }
}
