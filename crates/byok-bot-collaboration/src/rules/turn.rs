use super::messaging::Audience;
use super::work::WorkClass;
use super::{Quote, Refusal, Refused, Said};
use crate::{CardId, QuestionId, ThreadId, TurnId};
use serde::{Deserialize, Serialize};

/// What was asked for. It is written once, except that a turn of the owner that still waits can
/// take more messages. [`TurnEnd`] says how it ended.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(from = "TurnRaw")]
pub struct Turn {
    pub id: TurnId,
    pub thread: ThreadId,
    /// The turn whose request caused this one, and whose budget pays for it.
    pub root: TurnId,
    /// The position in the thread, from 1. It stays when older turns are removed.
    pub ordinal: u64,
    pub authority: Authority,
    #[serde(default)]
    pub audience: Audience,
    pub work_class: WorkClass,
    pub source: Source,
}

#[derive(Deserialize)]
struct TurnRaw {
    id: TurnId,
    thread: ThreadId,
    root: TurnId,
    ordinal: u64,
    authority: Authority,
    #[serde(default)]
    audience: Audience,
    work_class: Option<WorkClass>,
    source: Source,
}

impl From<TurnRaw> for Turn {
    fn from(raw: TurnRaw) -> Self {
        let work_class = raw
            .work_class
            .unwrap_or_else(|| super::work::default_for_source(&raw.source));
        Self {
            id: raw.id,
            thread: raw.thread,
            root: raw.root,
            ordinal: raw.ordinal,
            authority: raw.authority,
            audience: raw.audience,
            work_class,
            source: raw.source,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "from", rename_all = "snake_case")]
pub enum Source {
    /// Messages of one person, in the order of arrival, answered together.
    Owner {
        sender: String,
        messages: Vec<Message>,
    },
    /// Something outside the conversation happened: a schedule came due, or a product reports an
    /// event.
    Event { request: String },
    /// Nightly memory consolidation on the main thread. Never pushes to a chat platform, never polls the
    /// owner or opens threads/routines, and runs in its own fresh session.
    Dream { request: String },
    /// Another turn of the Bot asked for it. It opened this thread, gave it more work, or goes on
    /// with its own work when `thread` is this one.
    Bot {
        thread: ThreadId,
        turn: TurnId,
        request: String,
    },
    /// Something that was said elsewhere. The owner passed it on when the turn is its own root, and
    /// the main thread of the Bot otherwise.
    Forward {
        quote: Quote,
        /// Words of whoever passed it on. They weigh no more than the turn.
        note: Option<String>,
    },
    /// Other threads ended work for the same root: these turns, whose [`TurnEnd`] says how.
    Reports { of: Vec<TurnId> },
    /// A question of the Bot has its answer: see the [`QuestionEnd`](super::QuestionEnd).
    Answer { question: QuestionId },
    /// The owner refused an action, or the action ended: see the [`CardEnd`](super::CardEnd).
    Action { card: CardId },
}

/// Whose word a request carries. Work never has more authority than what caused it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Authority {
    /// Content that nobody here wrote. Such work can answer, and it can ask the owner. It cannot
    /// propose actions or do any [`Deed`](super::Deed).
    Outside,
    Bot,
    Owner,
}

/// One message of the owner.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Message {
    /// The name that a quote or a reaction uses.
    pub id: String,
    pub text: String,
    /// Words of somebody else that the owner sent along: what he forwarded, or what he replied to.
    /// They are data for the Bot and ask for nothing.
    pub quoted: Vec<String>,
    /// The ids of stored blobs. They stay as long as the message.
    pub images: Vec<String>,
    pub received_at: u64,
}

/// How a turn ended. It is written once.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct TurnEnd {
    pub turn: TurnId,
    pub at: u64,
    pub ending: Ending,
    /// Whether a device had claimed the run before the turn ended.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub claimed: bool,
    /// What the turn asked for and did not get.
    pub refused: Vec<Refused>,
    /// See [`Last::memory_changed`](super::Last::memory_changed).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub memory_changed: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "ending", rename_all = "snake_case")]
pub enum Ending {
    Succeeded {
        /// What the Bot says about the state of the thread.
        note: Option<String>,
    },
    Failed {
        failure: Failure,
    },
    /// The owner stopped it, closed its thread or stopped its Bot.
    Cancelled,
    /// A newer event took its place before it started.
    Superseded,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Failure {
    /// The account of the provider has no quota left.
    Quota(Quota),
    /// The device refused the run.
    Declined,
    /// No device took the run in time.
    Expired,
    /// The Host has no result of the run any more.
    NoResult,
    /// The run worked and failed.
    Run {
        class: String,
        reason: Option<String>,
    },
}

/// What a provider says about its exhausted quota, as the Host read it.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Quota {
    pub resets_at: Option<String>,
    pub scope: Option<String>,
}

/// When a message joins a turn that waits, so that several messages to a busy Bot get one reply.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Coalesce {
    window_ms: u64,
    max_messages: usize,
    max_bytes: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("{0} is out of range")]
pub struct CoalesceError(&'static str);

impl Coalesce {
    pub const WINDOW_MS: u64 = 10_000;
    pub const MAX_MESSAGES: usize = 8;
    pub const MAX_BYTES: usize = 8192;
    /// The images of one turn, as wire v10 allows them.
    pub const MAX_IMAGES: usize = 16;

    /// `context_bytes` is the space for everything that a turn reads. The messages of one turn
    /// take at most a quarter of it.
    pub fn new(
        window_ms: u64,
        max_messages: usize,
        max_bytes: usize,
        context_bytes: usize,
    ) -> Result<Self, CoalesceError> {
        if !(1_000..=60_000).contains(&window_ms) {
            return Err(CoalesceError("window_ms"));
        }
        if !(2..=16).contains(&max_messages) {
            return Err(CoalesceError("max_messages"));
        }
        if max_bytes < 1024 || max_bytes > context_bytes / 4 {
            return Err(CoalesceError("max_bytes"));
        }
        Ok(Self {
            window_ms,
            max_messages,
            max_bytes,
        })
    }

    pub(super) fn window_ms(&self) -> u64 {
        self.window_ms
    }
}

impl Message {
    /// Who sends on the words of somebody else, and says nothing himself, has asked for nothing.
    pub fn authority(&self) -> Authority {
        if self.text.trim().is_empty() && !self.quoted.is_empty() {
            Authority::Outside
        } else {
            Authority::Owner
        }
    }

    fn bytes(&self) -> usize {
        let quoted = self.quoted.iter().map(String::len);
        self.text.len() + quoted.sum::<usize>()
    }
}

impl Turn {
    pub fn is_dream(&self) -> bool {
        matches!(self.source, Source::Dream { .. })
    }

    /// It works on words that nobody here wrote. It can answer and ask the owner, and it changes
    /// nothing.
    pub(crate) fn is_from_outside(&self) -> bool {
        self.authority == Authority::Outside
    }

    /// The images that its messages name, or the message that it passes on.
    pub(crate) fn images(&self) -> impl Iterator<Item = (TurnId, String)> {
        let messages = match &self.source {
            Source::Owner { messages, .. } => &messages[..],
            Source::Forward { quote, .. } => match &quote.said {
                Said::Message { message } => std::slice::from_ref(message),
                Said::Reply { .. } => &[],
            },
            Source::Event { .. }
            | Source::Dream { .. }
            | Source::Bot { .. }
            | Source::Reports { .. }
            | Source::Answer { .. }
            | Source::Action { .. } => &[],
        };
        let images = messages.iter().flat_map(|message| &message.images);
        images.map(|image| (self.id.clone(), image.clone()))
    }

    /// This turn with one more message, or `None` when the message needs a turn of its own.
    pub(super) fn join(
        &self,
        from: &str,
        audience: Audience,
        message: &Message,
        limits: &Coalesce,
    ) -> Option<Self> {
        let Source::Owner { sender, messages } = &self.source else {
            return None;
        };
        let all = || messages.iter().chain([message]);
        let bytes: usize = all().map(Message::bytes).sum();
        let images: usize = all().map(|m| m.images.len()).sum();
        // Words that weigh nothing do not get weight from the company that they are in.
        if sender != from
            || self.audience != audience
            || message.authority() != self.authority
            || messages.len() >= limits.max_messages
            || bytes > limits.max_bytes
            || images > Coalesce::MAX_IMAGES
        {
            return None;
        }
        Some(Self {
            source: Source::Owner {
                sender: sender.clone(),
                messages: all().cloned().collect(),
            },
            ..self.clone()
        })
    }

    pub(super) fn is(&self, id: &TurnId) -> Result<(), Refusal> {
        if self.id == *id {
            Ok(())
        } else {
            Err(Refusal::WrongRow)
        }
    }
}
