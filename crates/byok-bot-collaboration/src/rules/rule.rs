//! What the owner allowed for good.

use super::{Refusal, Row};
use crate::{BotId, PersonId};
use serde::{Deserialize, Serialize};

/// One kind of action that the Host offers, as its registry describes it now.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Kind {
    pub action: String,
    /// Digest of what the action does and of the schema of its draft. An approval holds only for
    /// the contract that it was given for.
    pub contract: String,
    /// The owner may allow this action for good. False for what must be asked every time.
    pub repeatable: bool,
}

/// The owner's standing answer for one action. There is one row for each owner, scope and action.
/// It stays after the owner takes the answer back, so that both changes have a version.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Rule {
    /// Whose word it is. It holds only for actions that this person would be asked about.
    owner: PersonId,
    scope: Scope,
    action: String,
    /// The contract that the owner allowed. Absent after the owner took it back.
    allowed: Option<String>,
    changed_at: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Scope {
    Bot(BotId),
    /// Every Bot of the owner. Only the owner's settings make such a rule, never the proposal of a Bot.
    All,
}

impl Rule {
    pub fn owner(&self) -> &PersonId {
        &self.owner
    }

    pub fn scope(&self) -> &Scope {
        &self.scope
    }

    pub fn action(&self) -> &str {
        &self.action
    }

    pub fn is_allowed(&self) -> bool {
        self.allowed.is_some()
    }

    /// Whether this owner allowed exactly this kind of action for the Bot.
    pub(super) fn covers(&self, owner: &PersonId, bot: &BotId, kind: &Kind) -> bool {
        let scope = match &self.scope {
            Scope::Bot(of) => of == bot,
            Scope::All => true,
        };
        scope
            && self.owner == *owner
            && kind.repeatable
            && self.action == kind.action
            && self.allowed.as_ref() == Some(&kind.contract)
    }

    /// The row after the owner allowed the action. `None` when it says so already.
    pub(super) fn allow(
        rule: Option<&Self>,
        by: &PersonId,
        scope: Scope,
        kind: &Kind,
        now: u64,
    ) -> Result<Option<Row>, Refusal> {
        if !kind.repeatable {
            return Err(Refusal::AlwaysAsk);
        }
        if rule.is_some_and(|rule| {
            rule.owner != *by || rule.scope != scope || rule.action != kind.action
        }) {
            return Err(Refusal::WrongRow);
        }
        if rule.is_some_and(|rule| rule.allowed.as_ref() == Some(&kind.contract)) {
            return Ok(None);
        }
        Ok(Some(Row::Rule(Self {
            owner: by.clone(),
            scope,
            action: kind.action.clone(),
            allowed: Some(kind.contract.clone()),
            changed_at: now,
        })))
    }

    pub(super) fn revoke(&self, by: &PersonId, now: u64) -> Result<Option<Row>, Refusal> {
        if self.owner != *by {
            return Err(Refusal::NotTheOwner);
        }
        Ok(self.is_allowed().then(|| {
            Row::Rule(Self {
                allowed: None,
                changed_at: now,
                ..self.clone()
            })
        }))
    }
}
