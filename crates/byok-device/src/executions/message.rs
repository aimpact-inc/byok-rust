//! The one message that a task owes the Host. Its agent sends it while it works. When it did not,
//! the device sends the agent's answer in its place.
//!
//! The journal has the message before anybody hears that it is sent, and every delivery repeats the
//! stored bytes. So the Host, which takes a message id once, gets it once.

use super::{At, Given, Input};
use crate::gateway::{Definition, Grant, GrantHolder, Listed, Permission, Tools};
use async_trait::async_trait;
use byok_kernel::MessageId;
use byok_runtime::ToolCall;
use serde::Deserialize;
use serde_json::value::RawValue;
use tokio::sync::{Mutex, oneshot};
use uuid::Uuid;

const SERVER: &str = "byokagentmessage";
const TOOL: &str = "send_agent_message";
const DESCRIPTION: &str = "Send the one message of this task that its user reads. It goes out at \
    once, and nothing can change it afterwards. Without it the user gets your final answer.";

pub(crate) struct SendMessage {
    at: At,
    most_bytes: usize,
    said: Mutex<Option<String>>,
    grant: (GrantHolder, Grant),
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Arguments {
    body: String,
}

impl SendMessage {
    /// What an agent calls the tool.
    pub const NAME: &str = "mcp__byokagentmessage__send_agent_message";

    pub(super) fn new(at: At, most_bytes: usize) -> Self {
        Self {
            at,
            most_bytes,
            said: Mutex::default(),
            grant: Grant::new(),
        }
    }

    /// Sends the answer of the agent, when it has not sent anything itself. Close the server first.
    pub async fn or(&self, answer: &str) -> Result<(), String> {
        if self.said.lock().await.is_some() {
            return Ok(());
        }
        let answer = answer.trim();
        if answer.is_empty() {
            return Err("the agent wrote no message for the Host, and no answer".into());
        }
        let sent = self.say(answer.to_owned()).await;
        sent.map_err(|why| format!("the answer of the agent cannot be its message: {why}"))
    }

    /// Returns when the journal has the message.
    async fn say(&self, body: String) -> Result<(), String> {
        let mut said = self.said.lock().await;
        if let Some(first) = &*said {
            return if *first == body {
                Ok(())
            } else {
                Err("a message was sent already, and it cannot change".into())
            };
        }
        if body.is_empty() || body.len() > self.most_bytes {
            return Err(format!(
                "a message has from 1 to {} bytes, and this one has {}",
                self.most_bytes,
                body.len()
            ));
        }
        let Ok(id) = MessageId::new(Uuid::new_v4().to_string()) else {
            unreachable!("a UUID is not empty")
        };
        // First, because the message goes out even when nobody waits for this call any more.
        *said = Some(body.clone());
        let (acknowledge, stored) = oneshot::channel();
        self.at.give(Given {
            body: Some(body),
            acknowledge: Some(acknowledge),
            ..Input::Say(id).into()
        });
        stored.await.map_err(|_| {
            *said = None;
            "the task is over, or the Host cannot take the message, so it was not sent".to_owned()
        })
    }
}

#[async_trait]
impl Tools for SendMessage {
    fn listed(&self) -> Listed {
        let schema = r#"{"type":"object","properties":{"body":{"type":"string","minLength":1}},"required":["body"],"additionalProperties":false}"#;
        let Ok(input_schema) = RawValue::from_string(schema.into()) else {
            unreachable!("the schema is JSON")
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

    /// The message is only the one of its own task.
    fn is_for_read_only(&self, _: &str) -> bool {
        true
    }

    async fn call(&self, _: &str, arguments: &str) -> Result<String, String> {
        let arguments: Arguments = serde_json::from_str(arguments).map_err(|error| {
            format!("the message is a text in `body`, and nothing else: {error}")
        })?;
        self.say(arguments.body).await?;
        Ok("the message is sent".into())
    }
}

/// The message goes to whoever sent the offer, and the offer asks for it.
#[async_trait]
impl Permission for SendMessage {
    async fn ask(&self, _: &ToolCall) -> Result<Grant, String> {
        Ok(self.grant.1.clone())
    }
}
