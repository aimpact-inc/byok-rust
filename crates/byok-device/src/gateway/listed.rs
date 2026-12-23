use super::{Definition, Listed};
use byok_kernel::Digest;
use serde::Serialize;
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

impl Listed {
    /// Of tools that nobody has listed yet.
    pub fn new(server: &str, mut definitions: Vec<Definition>) -> Self {
        // A product that keeps its tools in a hash map would name them in another order every time.
        definitions.sort_by(|a, b| a.name.cmp(&b.name));
        let (tools, for_read_only) = (list(&definitions, false), list(&definitions, true));
        Self::of(server.into(), tools, for_read_only)
    }

    pub(super) fn of(server: String, tools: String, for_read_only: String) -> Self {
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
            for_read_only,
            digest,
        }
    }
}

fn list(definitions: &[Definition], read_only: bool) -> String {
    let tools = definitions
        .iter()
        .filter(|tool| !read_only || tool.only_reads || tool.for_read_only)
        .map(|tool| Tool {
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
    tools
}
