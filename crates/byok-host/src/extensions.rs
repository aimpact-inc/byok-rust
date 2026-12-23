//! What a product adds to the coordinator.
//!
//! The product fills one [`Registry`] when it starts, and nothing changes it afterwards. Adding
//! something here gives nobody the right to use it: a session gets what [`Registry::tools`] is
//! asked for.

mod tools;

pub use tools::{Definition, Tool, ToolError, Tools};

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;
use tools::Toolset;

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

#[derive(Default)]
pub struct Registry {
    toolsets: BTreeMap<String, Arc<Toolset>>,
}

impl fmt::Debug for Registry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Registry")
            .field("toolsets", &self.toolsets.keys())
            .finish()
    }
}

impl Registry {
    /// Adds tools that change nothing. An agent sees a toolset as one MCP server, and its tools as
    /// `mcp__<name>__<tool>`.
    pub fn add_toolset(&mut self, name: &str, tools: Vec<Box<dyn Tool>>) -> Result<(), Unfit> {
        if self.toolsets.contains_key(name) {
            return Err(unfit(name, "there is a toolset with this name"));
        }
        let toolset = Toolset::new(name, tools)?;
        self.toolsets.insert(name.to_owned(), Arc::new(toolset));
        Ok(())
    }

    /// The tools of one session. Neither the order of the names nor that of the registration
    /// matters.
    pub fn tools(&self, toolsets: &[&str]) -> Result<Tools, NotOffered> {
        let found = toolsets.iter().map(|name| {
            let toolset = self.toolsets.get(*name);
            let toolset = toolset.ok_or_else(|| NotOffered((*name).to_owned()))?;
            Ok(((*name).to_owned(), toolset.clone()))
        });
        Ok(Tools::new(found.collect::<Result<_, _>>()?))
    }
}
