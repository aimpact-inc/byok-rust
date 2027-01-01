use super::super::common::TerminalContract;
use super::super::json::Json;
use super::super::terminal::ResultDocument;
use super::{Mismatch, ResultSchema, bot_turn};

/// What a result must be: the contract and the schema that an offer names.
#[derive(Clone, Debug, PartialEq)]
pub struct ResultContract {
    schema: ResultSchema,
    /// Nobody else knows the rules of a contract of a product, so its schema has to say everything.
    is_bot_turn: bool,
}

/// This build does not know the rules of the contract, so it could take a result that the Host refuses
/// after the turn is paid.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("this version of byok does not know the result contract {0}")]
pub struct UnknownContract(String);

impl ResultContract {
    pub fn new(contract: &TerminalContract, schema: ResultSchema) -> Result<Self, UnknownContract> {
        let contract = contract.as_str();
        let is_bot_turn = contract == bot_turn::CONTRACT;
        if !is_bot_turn && contract.starts_with(bot_turn::EVERY_VERSION) {
            return Err(UnknownContract(contract.into()));
        }
        Ok(Self {
            schema,
            is_bot_turn,
        })
    }

    pub fn schema(&self) -> &ResultSchema {
        &self.schema
    }

    /// The result, when it follows the schema and the rules of the contract. The error is never empty.
    ///
    /// A large list against a large `oneOf` or `enum` can take a second.
    pub fn admit(&self, result: Json) -> Result<ResultDocument, Vec<Mismatch>> {
        self.schema.admit(result, |result, found| {
            if self.is_bot_turn {
                bot_turn::check(result, found);
            }
        })
    }
}
