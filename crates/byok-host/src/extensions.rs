//! What a product adds to the coordinator.
//!
//! The product fills one [`Registry`] when it starts, and nothing changes it afterwards. Adding
//! something here gives nobody the right to use it: a session gets what [`Registry::tools`] is
//! asked for.

mod actions;
mod connections;
mod tools;

pub use actions::{
    Action, ActionDefinition, Actions, Asker, Call, Ending, GIVE_UP_MS, Nobody, Offered, Outcome,
    Progress, Request, StartError,
};
pub use connections::{Connector, Credential, Unavailable};
pub use tools::{Caller, ListedToolset, Tool, ToolError, Tools};

use serde_json::value::RawValue;
use serde_json::{Map, Value};
use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;
use tools::Toolset;

/// What a model reads about a tool or an action. It must not hold what changes, such as a date or
/// the name of an account.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Definition {
    pub name: String,
    pub description: String,
    /// JSON Schema of an object. The model gets these bytes.
    pub input_schema: String,
}

/// The schema, when it is one of an object. A vendor refuses the whole request for any other.
fn object_schema(text: &str) -> Option<Box<RawValue>> {
    let schema: Map<String, Value> = serde_json::from_str(text).ok()?;
    let is_object = schema.get("type")? == "object";
    is_object.then(|| serde_json::from_str(text).ok())?
}

/// Why something cannot be registered. It is a mistake in the product, so it should stop its start.
#[derive(Debug, thiserror::Error)]
#[error("{name:?} cannot be registered: {why}")]
pub struct Unfit {
    pub name: String,
    pub why: &'static str,
}

fn unfit(name: &str, why: &'static str) -> Unfit {
    let name = name.to_owned();
    Unfit { name, why }
}

/// The Host does not offer it, or not any more.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("nothing is registered as {0:?}")]
pub struct NotOffered(pub String);

/// A connection was given to something that works with no account. Whoever chose it expects
/// something else, so it is not left out in silence.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("{0:?} works with no connection")]
pub struct NeedlessConnection(pub String);

/// Why a session cannot have the toolsets that it asks for.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum SelectError {
    #[error(transparent)]
    NotOffered(#[from] NotOffered),
    #[error(transparent)]
    NeedlessConnection(#[from] NeedlessConnection),
    #[error("{0:?} is asked for twice, with different connections")]
    TwoConnections(String),
}

#[derive(Default)]
pub struct Registry {
    connectors: BTreeMap<String, Arc<dyn Connector>>,
    toolsets: BTreeMap<String, Arc<Toolset>>,
    actions: BTreeMap<String, Offered>,
}

impl fmt::Debug for Registry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Registry")
            .field("connectors", &self.connectors.keys())
            .field("toolsets", &self.toolsets.keys())
            .field("actions", &self.actions.keys())
            .finish()
    }
}

impl Registry {
    /// Adds another system that connections lead to. It comes before the tools and actions that
    /// need it.
    pub fn add_connector(
        &mut self,
        name: &str,
        connector: Arc<dyn Connector>,
    ) -> Result<(), Unfit> {
        if name.is_empty() || self.connectors.contains_key(name) {
            return Err(unfit(name, "a connector needs a name of its own"));
        }
        self.connectors.insert(name.to_owned(), connector);
        Ok(())
    }

    /// The connector that `name` needs, if any.
    fn connector(
        &self,
        name: &str,
        needs: Option<&str>,
    ) -> Result<Option<Arc<dyn Connector>>, Unfit> {
        let Some(needs) = needs else { return Ok(None) };
        let connector = self.connectors.get(needs).cloned();
        let connector = connector.ok_or_else(|| unfit(name, "it needs an unknown connector"));
        connector.map(Some)
    }

    /// Adds tools that change nothing. An agent sees a toolset as one MCP server, and its tools as
    /// `mcp__<name>__<tool>`. With a connector, every session names the connection that they work
    /// with.
    pub fn add_toolset(
        &mut self,
        name: &str,
        connector: Option<&str>,
        tools: Vec<Box<dyn Tool>>,
    ) -> Result<(), Unfit> {
        // Codex writes `-` as `_`, so it would take two such toolsets for one.
        let plain = |name: &str| name.replace('-', "_");
        if self
            .toolsets
            .keys()
            .any(|known| plain(known) == plain(name))
        {
            let why = "there is a toolset with this name, or it differs only in - and _";
            return Err(unfit(name, why));
        }
        let connector = self.connector(name, connector)?;
        let toolset = Toolset::new(name, connector, tools)?;
        self.toolsets.insert(name.to_owned(), Arc::new(toolset));
        Ok(())
    }

    /// The tools of one session: the name of each toolset, with its connection if it needs one.
    /// Neither the order of the names nor that of the registration matters.
    pub fn tools(&self, toolsets: &[(&str, Option<&str>)]) -> Result<Tools, SelectError> {
        let mut found = BTreeMap::new();
        for (name, connection) in toolsets {
            let name = (*name).to_owned();
            let Some(toolset) = self.toolsets.get(&name) else {
                return Err(NotOffered(name).into());
            };
            if connection.is_some() && !toolset.has_connector() {
                return Err(NeedlessConnection(name).into());
            }
            let connection = connection.map(str::to_owned);
            let first = found.insert(name.clone(), (toolset.clone(), connection.clone()));
            if first.is_some_and(|(_, first)| first != connection) {
                return Err(SelectError::TwoConnections(name));
            }
        }
        Ok(Tools::new(found))
    }

    /// Adds an action that changes something. No agent can call it: it can only be proposed, and
    /// [`Actions::start`] carries it out once somebody confirmed it.
    pub fn add_action(&mut self, action: Box<dyn Action>) -> Result<(), Unfit> {
        let definition = action.definition();
        let name = definition.about.name.clone();
        let connector = self.connector(&name, definition.connector.as_deref())?;
        let offered = Offered::new(action, definition, connector)?;
        if self.actions.contains_key(&name) {
            return Err(unfit(&name, "there is an action with this name"));
        }
        self.actions.insert(name, offered);
        Ok(())
    }

    pub fn action(&self, name: &str) -> Result<&Offered, NotOffered> {
        let offered = self.actions.get(name);
        offered.ok_or_else(|| NotOffered(name.to_owned()))
    }
}
