use super::{Incoming, Lost, Post, Receiver, Transport, Trouble, count, pause};
use crate::executions::Unacknowledged;
use byok_wire::v10::http::{EventsPollQuery, EventsPollResponse};
use byok_wire::v10::{Direction, Envelope, MessageType, VERSION};
use serde::Deserialize;
use std::collections::BTreeMap;
use std::future::Future;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};
use std::time::Duration;
use tokio::task::{Id, JoinError, JoinSet};
use tokio::time::{Instant, sleep};

/// The pause after an empty page, for a Host that does not hold a poll.
const IDLE: Duration = Duration::from_millis(250);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Stage {
    Taking(Id),
    Taken,
    /// It holds the cursor until it is taken at another reading, or the Host withdraws it.
    Held,
}

#[derive(Debug)]
pub(super) struct Inbox {
    post: Post,
    trouble: Trouble,
    /// Stored. Everything up to here is taken.
    cursor: u64,
    /// The end of the last page. Everything between the cursor and here is in `seen`, except what
    /// the Host left out.
    read: u64,
    seen: BTreeMap<u64, Stage>,
    takes: JoinSet<(u64, Result<(), Unacknowledged>)>,
    /// When to go back to a held message, and how often that was in vain.
    again: Option<Instant>,
    tries: u32,
}

/// What orders a message, read before the rest of it. The rest can break any rule.
#[derive(Deserialize)]
struct Head {
    v: u64,
    #[serde(rename = "type")]
    name: String,
    seq: u64,
    #[serde(default)]
    task_id: Option<serde_json::Value>,
}

impl Head {
    fn read(text: &str) -> Option<Self> {
        // The derived form also reads an array.
        let object = text.starts_with('{');
        object.then(|| serde_json::from_str(text).ok()).flatten()
    }

    /// The type, when this version knows it and a Host may send it.
    fn message_type(&self) -> Option<MessageType> {
        let mut types = MessageType::ALL.iter().copied();
        types.find(|known| {
            self.v == VERSION
                && known.as_str() == self.name
                && known.direction() == Direction::ToInstallation
        })
    }
}

fn read(message_type: MessageType, head: &Head, text: &str) -> Incoming {
    let message = Envelope::decode(text)
        .map_err(|error| error.to_string())
        .and_then(|envelope| match envelope.typed() {
            Ok(payload) => Ok(Incoming::Message { envelope, payload }),
            Err(error) => Err(error.to_string()),
        });
    message.unwrap_or_else(|reason| Incoming::Unreadable {
        message_type,
        task_id: head
            .task_id
            .as_ref()
            .and_then(|id| id.as_str())
            .map(Into::into),
        reason,
        text: text.to_owned(),
    })
}

impl Inbox {
    pub fn new(cursor: u64, post: Post, trouble: Trouble) -> Self {
        Self {
            post,
            trouble,
            cursor,
            read: cursor,
            seen: BTreeMap::new(),
            takes: JoinSet::new(),
            again: None,
            tries: 0,
        }
    }

    pub fn cursor(&self) -> u64 {
        self.cursor
    }

    /// Polls until a request fails. The future can be dropped at any point: what the receiver has
    /// begun goes on, and the next call reads from the cursor.
    pub async fn receive(
        &mut self,
        transport: &dyn Transport,
        receiver: &Arc<dyn Receiver>,
    ) -> Lost {
        self.go_back();
        loop {
            let after = self.read.max(self.cursor);
            if after - self.cursor >= EventsPollQuery::MAX_AHEAD {
                self.trouble.say(format!(
                    "no message is read so far ahead of message {}",
                    self.cursor
                ));
                let holds = self.holds();
                self.rest(pause(self.tries)).await;
                // What the receiver still works on needs no second reading. When there is nothing
                // of that either, the Host left out everything since the last message.
                if holds || self.takes.is_empty() {
                    self.tries += 1;
                    self.go_back();
                }
                continue;
            }
            let query = EventsPollQuery {
                cursor: Some(count(self.cursor)),
                after_seq: (after > self.cursor).then(|| count(after)),
            };
            let mut poll = transport.events(query);
            let page = loop {
                tokio::select! {
                    page = &mut poll => break page,
                    Some(taken) = self.takes.join_next() => self.finish(taken).await,
                }
            };
            let page = match page {
                Ok(page) => page,
                Err(lost) => return lost,
            };
            let empty = page.events.is_empty();
            if let Err(reason) = self.take_page(after, &page, receiver) {
                return Lost::Refused(reason.into());
            }
            self.advance().await;
            if empty {
                self.rest(IDLE).await;
            }
            self.go_back_when_due();
        }
    }

    /// `after` is what was asked for. A page that contradicts itself has no effect, because nobody
    /// can say what an acknowledgement of it would cover.
    fn take_page(
        &mut self,
        after: u64,
        page: &EventsPollResponse,
        receiver: &Arc<dyn Receiver>,
    ) -> Result<(), &'static str> {
        let until = u64::try_from(page.cursor.get()).unwrap_or(0);
        if page.cursor.get() < 0 || until < after {
            return Err("the cursor of a page is before the one that was asked for");
        }
        let mut messages = BTreeMap::new();
        for entry in &page.events {
            let head = Head::read(entry.text()).ok_or("a message of a page has no type or seq")?;
            if head.seq > until {
                return Err("a message of a page is after its cursor");
            }
            // This puts them in order, and leaves out one that comes twice.
            messages.entry(head.seq).or_insert((head, entry));
        }

        // The page has everything up to its cursor. What is missing the Host does not want any more,
        // like the offer of a task that it cancelled.
        self.seen.retain(|seq, stage| {
            let missing = *seq > after && *seq <= until && !messages.contains_key(seq);
            *stage != Stage::Held || !missing
        });
        for (seq, (head, entry)) in messages.split_off(&(self.cursor + 1)) {
            if matches!(self.seen.get(&seq), Some(Stage::Taking(_) | Stage::Taken)) {
                continue;
            }
            let stage = if let Some(message_type) = head.message_type() {
                self.take(seq, read(message_type, &head, entry.text()), receiver)
            } else {
                self.trouble
                    .say(format!("message {seq} has a type that is not known here"));
                Stage::Held
            };
            self.seen.insert(seq, stage);
        }
        self.read = until;
        Ok(())
    }

    /// The first step of every call is done here, which keeps the calls in order.
    fn take(&mut self, seq: u64, message: Incoming, receiver: &Arc<dyn Receiver>) -> Stage {
        let receiver = receiver.clone();
        let mut taking = Box::pin(async move { (seq, receiver.take(message).await) });
        // Nothing is lost with this waker: whatever has to wait is polled again by its own task.
        match taking
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
        {
            Poll::Ready((seq, taken)) => self.judge(seq, taken),
            Poll::Pending => Stage::Taking(self.takes.spawn(taking).id()),
        }
    }

    async fn finish(&mut self, taken: Result<(u64, Result<(), Unacknowledged>), JoinError>) {
        match taken {
            Ok((seq, taken)) => {
                let stage = self.judge(seq, taken);
                self.seen.insert(seq, stage);
                self.advance().await;
            }
            Err(error) => {
                let mut stages = self.seen.values_mut();
                if let Some(stage) = stages.find(|stage| **stage == Stage::Taking(error.id())) {
                    *stage = Stage::Held;
                }
                self.trouble.say(error);
            }
        }
    }

    fn judge(&self, seq: u64, taken: Result<(), Unacknowledged>) -> Stage {
        if taken.is_ok() {
            return Stage::Taken;
        }
        self.trouble.say(format!("message {seq} was not taken"));
        Stage::Held
    }

    /// Moves the cursor over everything that is taken. It is stored before it counts here.
    async fn advance(&mut self) {
        let blocked = self
            .seen
            .iter()
            .find(|(_, stage)| **stage != Stage::Taken)
            .map_or(u64::MAX, |(seq, _)| *seq);
        let Some((&cursor, _)) = self.seen.range(..blocked).next_back() else {
            return;
        };
        self.post.acknowledge(cursor).await;
        self.cursor = cursor;
        self.seen = self.seen.split_off(&(cursor + 1));
    }

    fn holds(&self) -> bool {
        self.seen.values().any(|stage| *stage == Stage::Held)
    }

    fn go_back(&mut self) {
        self.read = self.cursor;
        self.again = None;
    }

    fn go_back_when_due(&mut self) {
        if !self.holds() {
            self.again = None;
            self.tries = 0;
            return;
        }
        let now = Instant::now();
        let again = *self.again.get_or_insert_with(|| now + pause(self.tries));
        if now >= again {
            self.tries += 1;
            self.go_back();
        }
    }

    /// Waits, and goes on with what the receiver has begun.
    async fn rest(&mut self, pause: Duration) {
        let pause = sleep(pause);
        tokio::pin!(pause);
        loop {
            tokio::select! {
                () = &mut pause => return,
                Some(taken) = self.takes.join_next() => self.finish(taken).await,
            }
        }
    }
}
