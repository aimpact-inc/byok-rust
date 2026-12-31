//! Keeps the provider key and the addresses of the MCP servers out of everything that the worker
//! tells the device.
//!
//! An agent can pass on a message of the provider that quotes the key, and a model can read either
//! from a file that the agent wrote. No driver can know every such way, so this is the one place
//! that all of them pass.

use byok_runtime::{Event, FailureClass, McpServer, ProviderKey, SearchKeys, ToolText, TurnEnd};
use zeroize::Zeroizing;

const REDACTED: &str = "[redacted]";

pub(crate) struct Redactor {
    secrets: Vec<Zeroizing<String>>,
    /// The end of the text so far, when a secret may go on in the next piece.
    held: String,
}

impl Redactor {
    pub(crate) fn new(key: Option<&ProviderKey>, servers: &[McpServer]) -> Self {
        Self::with_search(key, &SearchKeys::default(), servers)
    }

    pub(crate) fn with_search(
        key: Option<&ProviderKey>,
        search_keys: &SearchKeys,
        servers: &[McpServer],
    ) -> Self {
        // Programs also write the path without the host, as in the first line of a request. The host
        // alone is no secret.
        let addresses = servers.iter().map(|server| {
            let host = server.url.find("://").map_or(0, |scheme| scheme + 3);
            let path = server.url[host..].find('/').map(|path| host + path);
            &server.url[path.unwrap_or(0)..]
        });
        // `curl -O` names a file after the last part. A short one is a word such as `mcp`.
        let last = servers.iter().filter_map(|server| {
            let (_, last) = server.url.rsplit_once('/')?;
            (last.len() >= 20).then_some(last)
        });
        let secrets = key
            .map(ProviderKey::expose)
            .into_iter()
            .chain(search_keys.secrets())
            .chain(addresses)
            .chain(last);
        let secrets = secrets.filter(|secret| !secret.is_empty());
        Self {
            secrets: secrets.map(str::to_owned).map(Zeroizing::new).collect(),
            held: String::new(),
        }
    }

    pub(crate) fn text(&self, text: String) -> String {
        let secrets = self.secrets.iter();
        secrets.fold(text, |text, secret| text.replace(secret.as_str(), REDACTED))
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
                    ..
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
            Event::ResponseModel(ref model)
                if self
                    .secrets
                    .iter()
                    .any(|secret| model.as_str().contains(secret.as_str())) =>
            {
                // A substituted string would be a false identity.
                return self.rest().into_iter().collect();
            }
            Event::ResponseModel(_)
            | Event::Usage { .. }
            | Event::RateLimits(_)
            | Event::TurnEnded(TurnEnd::Completed | TurnEnd::Interrupted) => event,
        };
        self.rest().into_iter().chain([event]).collect()
    }

    /// A model writes a secret in more than one piece.
    fn piece(&mut self, delta: &str) -> Option<Event> {
        let text = std::mem::take(&mut self.held) + delta;
        let mut text = self.text(text);
        let begun = self.secrets.iter().filter_map(|secret| {
            let starts = secret.char_indices().map(|(at, _)| at).skip(1);
            starts.filter(|at| text.ends_with(&secret[..*at])).max()
        });
        self.held = text.split_off(text.len() - begun.max().unwrap_or(0));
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

    const RANDOM: &str = "9f86d081884c7d659a2feaa0c55ad015";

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
                scope: None,
            },
        })
    }

    fn redactor() -> Redactor {
        let server = McpServer {
            name: "host".into(),
            url: "http://127.0.0.1:80/mcp/s3".into(),
        };
        let random = McpServer {
            name: "device".into(),
            url: format!("http://127.0.0.1:80/mcp/{RANDOM}"),
        };
        Redactor::new(Some(&ProviderKey::new("sk-1".into())), &[server, random])
    }

    #[test]
    fn no_secret_leaves_in_an_event() {
        let mut redactor = redactor();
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
        let reported = |name: &str| Event::ResponseModel(name.to_owned().try_into().unwrap());
        assert!(heard(vec![reported("id-sk-1")]).is_empty());
        assert_eq!(
            heard(vec![reported("served-model")]),
            [reported("served-model")]
        );
        let (start, end) = RANDOM.split_at(9);
        assert_eq!(
            heard(vec![
                told(&format!("saved {start}")),
                told(&format!("{end}."))
            ]),
            [told("saved "), told("[redacted].")]
        );
        // Without the host too, and one secret does not hide the start of the other.
        assert_eq!(
            heard(vec![
                told("http://127.0.0.1:80/m"),
                told("cp/s3 or GET /"),
                told("mcp/s3, sk")
            ]),
            [
                told("http://127.0.0.1:80"),
                told("[redacted] or GET "),
                told("[redacted], ")
            ]
        );
        assert_eq!(redactor.rest(), Some(told("sk")));
    }

    #[test]
    fn no_part_of_the_key_is_left_where_a_long_output_is_cut() {
        let redactor = redactor();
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

    #[test]
    fn search_keys_are_redacted_across_stream_chunks() {
        let mut search_keys = SearchKeys::default();
        search_keys.insert(
            "tavily".into(),
            vec![
                ProviderKey::new("tvly-alpha-123".into()),
                ProviderKey::new("tvly-beta-456".into()),
            ],
        );
        let mut redactor = Redactor::with_search(None, &search_keys, &[]);
        let heard: Vec<Event> = [
            told("first tvly-al"),
            told("pha-123 then tvly-"),
            told("beta-456!"),
        ]
        .into_iter()
        .flat_map(|event| redactor.event(event))
        .collect();
        assert_eq!(
            heard,
            [
                told("first "),
                told("[redacted] then "),
                told("[redacted]!"),
            ]
        );
        assert_eq!(redactor.rest(), None);
        assert_eq!(redactor.text("err tvly-beta-456".into()), "err [redacted]");
    }
}
