//! Keeps the provider key out of everything that the worker tells the device.
//!
//! An agent can pass on a message of the provider that quotes the key, and a model can read the key
//! from a file that the agent wrote. No driver can know every such way, so this is the one place
//! that all of them pass.

use byok_runtime::{Event, FailureClass, ProviderKey, ToolText, TurnEnd};

const REDACTED: &str = "[redacted]";

pub(crate) struct Redactor {
    key: Option<ProviderKey>,
    /// The end of the text so far, when the key may go on in the next piece.
    held: String,
}

impl Redactor {
    pub(crate) fn new(key: Option<ProviderKey>) -> Self {
        Self {
            key: key.filter(|key| !key.expose().is_empty()),
            held: String::new(),
        }
    }

    pub(crate) fn text(&self, text: String) -> String {
        match &self.key {
            Some(key) => text.replace(key.expose(), REDACTED),
            None => text,
        }
    }

    fn tool_text(&self, text: ToolText) -> ToolText {
        match text {
            ToolText::Whole(text) => ToolText::bounded(self.text(text)),
            ToolText::Cut { head, tail, total } => ToolText::Cut {
                head: self.text(head),
                tail: self.text(tail),
                total,
            },
        }
    }

    /// What the device may hear now.
    pub(crate) fn event(&mut self, event: Event) -> Vec<Event> {
        let event = match event {
            Event::Text { delta } => return self.piece(&delta).into_iter().collect(),
            Event::ToolStarted { call, name, input } => Event::ToolStarted {
                call: self.text(call),
                name: self.text(name),
                input: input.map(|input| self.tool_text(input)),
            },
            Event::ToolEnded {
                call,
                failed,
                output,
            } => Event::ToolEnded {
                call: self.text(call),
                failed,
                output: output.map(|output| self.tool_text(output)),
            },
            Event::TurnEnded(TurnEnd::Failed {
                message,
                evidence,
                mut class,
            }) => {
                if let FailureClass::Quota {
                    resets_at: Some(at),
                } = &mut class
                {
                    *at = self.text(std::mem::take(at));
                }
                Event::TurnEnded(TurnEnd::Failed {
                    message: self.text(message),
                    evidence,
                    class,
                })
            }
            Event::Usage { .. } | Event::TurnEnded(TurnEnd::Completed | TurnEnd::Interrupted) => {
                event
            }
        };
        self.rest().into_iter().chain([event]).collect()
    }

    /// A model writes the key in more than one piece.
    fn piece(&mut self, delta: &str) -> Option<Event> {
        let text = std::mem::take(&mut self.held) + delta;
        let mut text = self.text(text);
        if let Some(key) = &self.key {
            let starts = key.expose().char_indices().map(|(at, _)| at).skip(1);
            let begun = starts.filter(|at| text.ends_with(&key.expose()[..*at]));
            self.held = text.split_off(text.len() - begun.max().unwrap_or(0));
        }
        (!text.is_empty()).then_some(Event::Text { delta: text })
    }

    /// The text that is still held, when no more of it can come.
    pub(crate) fn rest(&mut self) -> Option<Event> {
        let delta = std::mem::take(&mut self.held);
        (!delta.is_empty()).then_some(Event::Text { delta })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use byok_runtime::{Evidence, MAX_TOOL_TEXT};

    fn told(delta: &str) -> Event {
        let delta = delta.into();
        Event::Text { delta }
    }

    fn failed(message: &str) -> Event {
        Event::TurnEnded(TurnEnd::Failed {
            message: message.into(),
            evidence: Evidence::Structured,
            class: FailureClass::Quota {
                resets_at: Some(message.into()),
            },
        })
    }

    #[test]
    fn the_key_leaves_in_no_event() {
        let mut redactor = Redactor::new(Some(ProviderKey::new("sk-1".into())));
        let mut heard = |events: Vec<Event>| -> Vec<Event> {
            let heard = events.into_iter().flat_map(|event| redactor.event(event));
            heard.collect()
        };
        assert_eq!(
            heard(vec![told("it is s"), told("k-"), told("1!")]),
            [told("it is "), told("[redacted]!")]
        );
        assert_eq!(
            heard(vec![told("a row"), told("s"), failed("bad key: sk-1.")]),
            [told("a row"), told("s"), failed("bad key: [redacted].")]
        );
    }

    #[test]
    fn no_part_of_the_key_is_left_where_a_long_output_is_cut() {
        let redactor = Redactor::new(Some(ProviderKey::new("sk-1".into())));
        let half = MAX_TOOL_TEXT / 2;
        let text = "é".repeat(half / 2 - 1) + "sk-1" + &"é".repeat(half);
        let cut = redactor.tool_text(ToolText::Whole(text));
        let ToolText::Cut { head, tail, total } = cut else {
            panic!("it is not cut");
        };
        assert!(head.ends_with("é[r") && !tail.contains('s'));
        assert_eq!((head.len(), tail.len()), (half, half));
        assert_eq!(total, half - 2 + REDACTED.len() + 2 * half);
    }
}
