//! The tool for the result of a task whose offer asks for a document.

use super::{Definition, Grant, GrantHolder, Listed, Permission, Tools};
use async_trait::async_trait;
use byok_brain::ToolCall;
use byok_wire::v10::ResultContract;
use byok_wire::v10::json::Json;
use byok_wire::v10::terminal::ResultDocument;
use serde::de::{Deserialize, Deserializer, Error as _, IgnoredAny, MapAccess, SeqAccess, Visitor};
use serde_json::value::RawValue;
use std::fmt;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use tokio::task::spawn_blocking;

const SERVER: &str = "byokagentresult";
const TOOL: &str = "submit_result";
/// For a contract that admits `{}`.
const OPTIONAL: &str = "Submit the structured outcome of this execution, at most once. When you have \
    nothing to submit, do not call this tool, just answer: that records an empty outcome. An accepted \
    outcome does not mean that the execution succeeded.";
/// For any other contract. Measure a small model before you make it stronger: with three texts that
/// said that the outcome is required, it called the tool less often.
const REQUIRED: &str = "Submit the structured outcome of this execution, at most once. When the \
    schema accepts an empty outcome, not calling it records an empty outcome. An accepted outcome \
    does not mean that the execution succeeded.";

const ACCEPTED: &str = "the outcome is accepted";
const IS_FINAL: &str = "an outcome was accepted already, and it cannot change";

const NO_OBJECT: &str = "the arguments must be a JSON object, so nothing was submitted. ";

/// What a refused agent has to do next. Without another attempt an agent that stops now has submitted
/// `{}`, if the contract admits it.
const STOP: &str = "When you have nothing to submit, do not call this tool again, just answer. \
    Otherwise call it once more with an object that follows its schema";
/// An attempt was made, so an agent that stops now fails its turn, also when it has nothing to submit.
const AGAIN_OPTIONAL: &str = "Call this tool once more: with {} when you have nothing to submit, \
    otherwise with an object that follows its schema";
const AGAIN_REQUIRED: &str = "Call this tool once more with an object that follows its schema";
const NOT_AGAIN: &str = "The outcome that was accepted before stays, and it cannot change";

/// Takes one result that follows the contract and the schema of the offer. It lives as long as the
/// task and is lost with it: only the terminal of the task is a durable result.
#[derive(Debug)]
pub struct SubmitResult {
    contract: Arc<ResultContract>,
    state: Mutex<State>,
    grant: (GrantHolder, Grant),
}

#[derive(Debug, Default)]
struct State {
    /// Calls that may have carried an outcome. Without an accepted one, that outcome is lost. A call
    /// counts when it arrives, and a refused one that [`Hollow`] can read takes back its own count,
    /// because it had nothing to lose.
    attempts: usize,
    accepted: Option<ResultDocument>,
}

impl SubmitResult {
    /// What an agent calls the tool.
    pub const NAME: &str = "mcp__byokagentresult__submit_result";

    pub fn new(contract: ResultContract) -> Self {
        Self {
            contract: Arc::new(contract),
            state: Mutex::default(),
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
        let state = self.state();
        match &state.accepted {
            None if state.attempts == 0 => self.empty(),
            accepted => accepted.clone(),
        }
    }

    /// The outcome of an agent that has nothing to submit, if the contract admits one.
    fn empty(&self) -> Option<ResultDocument> {
        let empty = Json::Object([].into_iter().collect());
        self.contract.admit(empty).ok()
    }

    /// Takes back the count of a refused call that had nothing to lose, and tells what to do next.
    fn next(&self, state: &mut State, is_hollow: bool) -> &'static str {
        if is_hollow {
            state.attempts = state.attempts.saturating_sub(1);
        }
        match (&state.accepted, self.empty()) {
            (Some(_), _) => NOT_AGAIN,
            (None, None) => AGAIN_REQUIRED,
            (None, Some(_)) if state.attempts == 0 => STOP,
            (None, Some(_)) => AGAIN_OPTIONAL,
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
            description: self.empty().map_or(REQUIRED, |_| OPTIONAL).into(),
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
        self.state().attempts += 1;
    }

    async fn call(&self, _: &str, arguments: &str) -> Result<String, String> {
        let is_hollow = serde_json::from_str::<Hollow>(arguments).is_ok();
        if !arguments.trim_start().starts_with('{') {
            let next = self.next(&mut self.state(), is_hollow);
            return Err(format!("{NO_OBJECT}{next}"));
        }
        let (contract, arguments) = (self.contract.clone(), arguments.to_owned());
        // It can take long.
        let result = spawn_blocking(move || admit(&contract, &arguments)).await;
        let result = result.unwrap_or_else(|error| Err(error.to_string()));
        let mut state = self.state();
        match (&state.accepted, result) {
            // Equal, but perhaps in another order: the bytes of the first one stay.
            (Some(first), Ok(result)) if *first == result => Ok(ACCEPTED.into()),
            (Some(_), Ok(_)) => Err(IS_FINAL.into()),
            (None, Ok(result)) => {
                state.accepted = Some(result);
                Ok(ACCEPTED.into())
            }
            (_, Err(problems)) => {
                let refusal = format!(
                    "the outcome is not accepted, because it breaks its schema or a rule: {problems}"
                );
                if is_hollow {
                    let next = self.next(&mut state, is_hollow);
                    return Err(format!("{refusal}\n{next}"));
                }
                // Also when the gateway has not counted it. No other call takes this back.
                state.attempts += 1;
                Err(refusal)
            }
        }
    }
}

/// Arguments without any content: `[]`, or an object with fields that are all `[]`. It reads the text
/// and not a parsed [`Json`], which would hide the first value of a repeated name.
struct Hollow;

impl<'de> Deserialize<'de> for Hollow {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_any(Self)
    }
}

impl<'de> Visitor<'de> for Hollow {
    type Value = Self;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("an empty array, or an object of empty arrays")
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut items: A) -> Result<Self, A::Error> {
        match items.next_element::<IgnoredAny>()? {
            None => Ok(self),
            Some(_) => Err(A::Error::invalid_length(1, &self)),
        }
    }

    fn visit_map<A: MapAccess<'de>>(self, mut fields: A) -> Result<Self, A::Error> {
        let mut has_fields = false;
        while fields
            .next_entry::<IgnoredAny, [IgnoredAny; 0]>()?
            .is_some()
        {
            has_fields = true;
        }
        // `{}` is an outcome, which the contract has to judge.
        has_fields
            .then_some(self)
            .ok_or_else(|| A::Error::invalid_length(0, &Self))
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
