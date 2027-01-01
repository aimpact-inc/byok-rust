use super::{Answer, Lost, Post, Receiver, Transport, Trouble, pause};
use byok_store::{Mailbox, Waiting};
use byok_wire::v10::http::{
    Entry, MessagesSendRequest, MessagesSendResponse, RefusalReason, SendOutcome,
};
use byok_wire::v10::{Envelope, MessageType};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::Arc;
use tokio::sync::Notify;
use tokio::time::{Instant, sleep_until};

const MOST_MESSAGES: usize = MessagesSendRequest::MAX_MESSAGES;
/// Without the frame around the messages.
const MOST_BYTES: usize = MessagesSendRequest::MAX_BODY - r#"{"messages":[]}"#.len();

pub(super) struct Outbox {
    /// Only for reading.
    store: Arc<dyn Mailbox>,
    post: Post,
    changed: Arc<Notify>,
    trouble: Trouble,
    /// Up to this position every message goes out in a request of its own.
    alone: u64,
    /// The lanes whose first message was refused alone.
    refused: BTreeMap<String, Refused>,
}

#[derive(Clone, Copy)]
struct Refused {
    tries: u32,
    until: Instant,
}

impl fmt::Debug for Outbox {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Outbox").finish_non_exhaustive()
    }
}

impl Outbox {
    pub fn new(
        store: Arc<dyn Mailbox>,
        post: Post,
        changed: Arc<Notify>,
        trouble: Trouble,
    ) -> Self {
        Self {
            store,
            post,
            changed,
            trouble,
            alone: 0,
            refused: BTreeMap::new(),
        }
    }

    /// Sends what waits until the Host cannot be reached. The future can be dropped at any point:
    /// a message goes out again until its answer is stored.
    pub async fn deliver(&mut self, transport: &dyn Transport, receiver: &dyn Receiver) -> Lost {
        loop {
            let now = Instant::now();
            let resting = |refused: &&Refused| refused.until > now;
            let next = self.refused.values().filter(resting).map(|r| r.until).min();
            let held: BTreeSet<String> = self
                .refused
                .iter()
                .filter(|(_, refused)| resting(refused))
                .map(|(lane, _)| lane.clone())
                .collect();
            let waiting = self.store.waiting(&held, MOST_MESSAGES, MOST_BYTES).await;
            let mut waiting = match waiting {
                Ok(waiting) => waiting,
                Err(error) => {
                    self.trouble.again(error).await;
                    continue;
                }
            };
            let Some(first) = waiting.first() else {
                tokio::select! {
                    () = self.changed.notified() => {}
                    () = sleep_until(next.unwrap_or(now)), if next.is_some() => {}
                }
                continue;
            };
            if first.position <= self.alone {
                waiting.truncate(1);
            }

            let reason = match transport.messages(&request(&waiting)).await {
                Ok(response) => match answers(&waiting, &response) {
                    Some(answers) => {
                        self.answered(&waiting, &answers, receiver).await;
                        continue;
                    }
                    None => "the answer of the Host does not fit the messages".to_owned(),
                },
                Err(Lost::Refused(reason)) => reason,
                Err(lost @ (Lost::Unavailable { .. } | Lost::Halt(_))) => return lost,
            };
            self.trouble.say(reason);
            self.refused(&waiting).await;
        }
    }

    async fn answered(&mut self, waiting: &[Waiting], answers: &[Answer], receiver: &dyn Receiver) {
        for Waiting { letter, .. } in waiting {
            self.refused.remove(&letter.lane);
        }
        let tell = || {
            for (Waiting { letter, .. }, answer) in waiting.iter().zip(answers) {
                match Envelope::decode(&letter.body) {
                    Ok(envelope) => {
                        if let Answer::Rejected(reason) = answer
                            && !is_late_start(&envelope, *reason)
                        {
                            let name = envelope.message_type().as_str();
                            let reason = reason.as_str();
                            self.trouble
                                .say(format!("the Host rejected a {name}: {reason}"));
                        }
                        receiver.answered(&envelope, *answer);
                    }
                    Err(error) => self.trouble.say(error),
                }
            }
        };
        self.post.remove(waiting, tell).await;
    }

    async fn refused(&mut self, waiting: &[Waiting]) {
        let [Waiting { letter, .. }] = waiting else {
            // Any of them can be the cause.
            self.alone = waiting.last().map_or(0, |last| last.position);
            return;
        };
        let tries = self
            .refused
            .get(&letter.lane)
            .map_or(0, |refused| refused.tries + 1);
        let until = Instant::now() + pause(tries);
        let refused = Refused { tries, until };
        self.refused.insert(letter.lane.clone(), refused);
        if letter.droppable {
            self.post.remove(waiting, || ()).await;
        }
    }
}

/// The Host cancelled or ended the task while the message was on its way. It says that itself, and the
/// report of the task follows.
fn is_late_start(message: &Envelope, reason: RefusalReason) -> bool {
    message.message_type() == MessageType::TaskStarted && reason == RefusalReason::StateConflict
}

fn request(waiting: &[Waiting]) -> MessagesSendRequest {
    let entries: Result<_, _> = waiting
        .iter()
        .map(|waiting| Entry::new(&waiting.letter.body))
        .collect();
    let Ok(request) = entries.and_then(MessagesSendRequest::new) else {
        unreachable!("only an envelope is stored, and not too many are read")
    };
    request
}

/// One answer for each message, or nothing.
fn answers(waiting: &[Waiting], response: &MessagesSendResponse) -> Option<Vec<Answer>> {
    let outcomes: BTreeMap<&str, Answer> = response
        .outcomes
        .iter()
        .map(|outcome| {
            let answer = match outcome.outcome {
                SendOutcome::Accepted | SendOutcome::Duplicate => Answer::Accepted,
                SendOutcome::Rejected => {
                    Answer::Rejected(outcome.reason.unwrap_or(RefusalReason::Unknown))
                }
            };
            (outcome.id.as_str(), answer)
        })
        .collect();
    let answers = waiting
        .iter()
        .map(|waiting| outcomes.get(&*waiting.letter.id).copied());
    answers.collect()
}
