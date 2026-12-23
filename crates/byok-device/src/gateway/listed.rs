use super::{Definition, Listed};
use byok_kernel::Digest;
use byok_runtime::OpenError;
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use sha2::{Digest as _, Sha256};
use std::fmt::Write as _;

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Tool<'a> {
    name: &'a str,
    description: &'a str,
    input_schema: &'a RawValue,
    annotations: Hints,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Hints {
    read_only_hint: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    destructive_hint: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    open_world_hint: Option<bool>,
}

/// What decides about an agent that only reads, in a list that came from anywhere.
#[derive(Deserialize)]
struct Known {
    name: String,
    #[serde(default)]
    annotations: KnownHints,
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct KnownHints {
    read_only_hint: bool,
}

impl Listed {
    /// Of tools that nobody has listed yet.
    pub fn new(server: &str, mut definitions: Vec<Definition>) -> Self {
        // A product that keeps its tools in a hash map would name them in another order every time.
        definitions.sort_by(|a, b| a.name.cmp(&b.name));
        let tools = definitions.iter().map(|tool| Tool {
            name: &tool.name,
            description: &tool.description,
            input_schema: &tool.input_schema,
            annotations: Hints {
                read_only_hint: tool.only_reads,
                // Without them a client takes the worst for granted.
                destructive_hint: tool.is_harmless.then_some(false),
                open_world_hint: tool.is_harmless.then_some(false),
            },
        });
        let Ok(tools) = serde_json::to_string(&tools.collect::<Vec<_>>()) else {
            unreachable!("texts and flags are always JSON")
        };
        Self::of(server.into(), tools)
    }

    fn of(server: String, tools: String) -> Self {
        let mut digest = String::new();
        // No name has a space.
        for byte in Sha256::digest(format!("{server} {tools}")) {
            let _ = write!(digest, "{byte:02x}");
        }
        let Ok(digest) = Digest::new(digest) else {
            unreachable!("it is not empty")
        };
        Self {
            server,
            tools,
            digest,
        }
    }

    /// Only the tools that say of themselves that they only read, and those that are in `also`. What
    /// stays keeps its bytes.
    pub(super) fn for_read_only(self, also: impl Fn(&str) -> bool) -> Result<Self, OpenError> {
        let all: Vec<&RawValue> =
            serde_json::from_str(&self.tools).map_err(|error| self.no_list(&error))?;
        let mut kept = Vec::with_capacity(all.len());
        for tool in &all {
            let known: Known =
                serde_json::from_str(tool.get()).map_err(|error| self.no_list(&error))?;
            if known.annotations.read_only_hint || also(&known.name) {
                kept.push(tool.get());
            }
        }
        if kept.len() == all.len() {
            return Ok(self);
        }
        let kept = format!("[{}]", kept.join(","));
        Ok(Self::of(self.server, kept))
    }

    pub(super) fn no_list(&self, error: &serde_json::Error) -> OpenError {
        OpenError::Failed(format!("the tools of {} are no list: {error}", self.server))
    }
}
