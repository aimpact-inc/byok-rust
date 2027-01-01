//! What an installation exchanges with its Host: it takes messages, acknowledges them, and delivers
//! its own.
//!
//! Messages of the Host:
//! - One counts as taken when the [`Receiver`] has made its effect durable. The cursor names the
//!   last message before which everything is taken. It is stored, and the next poll tells it to the
//!   Host. A device that dies in between gets the message again.
//! - Later messages are read and taken while an earlier one is not, up to
//!   [`EventsPollQuery::MAX_AHEAD`].
//! - A type that this version does not know is offered to nobody and holds the cursor. A later
//!   version of the device may know it.
//! - A known type that cannot be read goes to the receiver as [`Incoming::Unreadable`]. It holds
//!   the cursor until the receiver has answered for it.
//! - A held message is read again from time to time. When the Host has withdrawn it, nothing holds.
//!
//! Messages to the Host:
//! - They are stored before they are sent, and the stored bytes are sent until the Host answers.
//!   Those of one task stay in order. An answer ends a message, also when it is a rejection. Whoever
//!   sends it again after that has a new message.
//! - Only `task.progress` and `agent.message.draft` may be lost, because they are a live view of the
//!   work: the oldest when more than [`MOST_LIVE_BYTES`] wait, and one that the Host cannot take.
//!   Nothing is merged.
//! - When the Host refuses a request as a whole, its messages go out one by one. One that is refused
//!   alone holds back only its own task, and is sent again after a pause. When it may be lost, it
//!   is dropped, and the pause is all that it costs the messages behind it.

mod inbox;
mod outbox;

use crate::executions::Unacknowledged;
use async_trait::async_trait;
use byok_store::{Letter, Mailbox, StoreError, Waiting};
use byok_wire::v10::http::{
    EventsPollQuery, EventsPollResponse, MessagesSendRequest, MessagesSendResponse, RefusalReason,
};
use byok_wire::v10::{Count, DecodeError, Envelope, MessageType, Payload};
use inbox::Inbox;
use outbox::Outbox;
use std::collections::VecDeque;
use std::fmt;
use std::hash::{BuildHasher, RandomState};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{Notify, mpsc, oneshot, watch};
use tokio::time::{Instant, sleep};

/// How many bytes of messages that may be lost wait in the store while the Host is away. In memory
/// there are at most twice as many, while the store takes nothing.
pub const MOST_LIVE_BYTES: u64 = 8 * 1024 * 1024;

/// The pause before a failed write is repeated.
const AGAIN: Duration = Duration::from_millis(500);
/// The first pause after a failure of the Host. It doubles up to 64 seconds.
const PAUSE: Duration = Duration::from_secs(2);
/// A Host that names a longer pause has a mistake in its configuration.
const LONGEST_PAUSE: Duration = Duration::from_secs(60 * 60);

/// The requests to the Host, with a valid credential.
#[async_trait]
pub trait Transport: Send + Sync {
    /// Says hello. This comes before every other request of a session, and every failure ends a
    /// session.
    async fn connect(&self, cursor: Count) -> Result<(), Lost>;

    /// `GET /byok/events`. There is one at a time. The Host holds it while it has nothing.
    async fn events(&self, query: EventsPollQuery) -> Result<EventsPollResponse, Lost>;

    /// `POST /byok/messages`.
    async fn messages(&self, request: &MessagesSendRequest) -> Result<MessagesSendResponse, Lost>;
}

/// Why a request has no result.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Lost {
    /// The Host was not reached, or its answer does not depend on what the request says: a limit of
    /// rate or storage, a gateway without its server, a token that has to be renewed.
    Unavailable {
        reason: String,
        /// The Host asked for this pause.
        retry_after: Option<Duration>,
    },
    /// The Host answered the request as a whole, and what the request says may be the cause: any
    /// other 4xx, a 500, or an answer that cannot be read.
    Refused(String),
    Halt(Halt),
}

/// No later request can succeed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Halt {
    /// The Host gives no more work to this device, and takes no report from it.
    Revoked,
    /// The identity cannot speak for this device: it is not paired, or with another Host, or a new
    /// pairing has begun. The Host has not said that any work ends, so nobody settles it for this.
    Identity(String),
    /// The Host does not take the hello of this device: another product or wire version.
    HelloRefused(String),
    /// The Host has deleted messages that this device never acknowledged.
    CursorTooOld,
}

/// A message of the Host.
#[derive(Clone, Debug)]
pub enum Incoming {
    Message {
        envelope: Envelope,
        payload: Payload,
    },
    /// The type goes to a device, and the frame or the payload breaks a rule of wire v10. The Host
    /// sends the same bytes again, so waiting does not help: when somebody waits for an answer, the
    /// receiver gives one, and then acknowledges.
    Unreadable {
        message_type: MessageType,
        task_id: Option<String>,
        reason: String,
        /// What came, as JSON that is no valid message.
        text: String,
    },
}

/// Whoever acts on what the Host says.
#[async_trait]
pub trait Receiver: Send + Sync {
    /// Returns when the effect is durable. After a failure, a panic or a restart the same message
    /// can come again, but never while this call runs.
    ///
    /// The calls start in the order of the messages, and do not wait for each other. A receiver that
    /// waits before it hands a message on has to keep the messages of one task in order itself.
    async fn take(&self, message: Incoming) -> Result<(), Unacknowledged>;

    /// The Host answered a message of [`Post::send`]. An answer can come twice, because the message
    /// is forgotten only after this call. The same message can be sent again from here on, also
    /// within this call, and then the Host gets it again.
    fn answered(&self, message: &Envelope, answer: Answer);
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Answer {
    /// Now or at an earlier delivery.
    Accepted,
    Rejected(RefusalReason),
}

enum Write {
    Letter(Letter),
    Cursor(u64, oneshot::Sender<()>),
    Removal {
        positions: Vec<u64>,
        /// Fails when the receiver did not hear the answers. Then the letters stay.
        heard: oneshot::Receiver<()>,
        removed: oneshot::Sender<()>,
    },
}

/// Takes the messages to the Host.
///
/// Everything is written in the order in which it comes. So whatever was sent before a message of
/// the Host is acknowledged, is stored no later than the acknowledgement.
#[derive(Clone)]
pub struct Post(mpsc::UnboundedSender<Write>);

impl fmt::Debug for Post {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Post").finish_non_exhaustive()
    }
}

impl Post {
    /// Sends an encoded envelope, byte for byte. One with the id of a message that still waits is
    /// the same message, and changes nothing. No call waits for anything.
    pub fn send(&self, message: String) -> Result<(), DecodeError> {
        let envelope = Envelope::decode(&message)?;
        let id = envelope.id().to_owned();
        self.write(Write::Letter(Letter {
            lane: envelope.task_id().unwrap_or(&id).to_owned(),
            id,
            droppable: matches!(
                envelope.message_type(),
                MessageType::TaskProgress | MessageType::AgentMessageDraft
            ),
            body: message,
        }));
        Ok(())
    }

    /// Returns when the cursor is stored.
    async fn acknowledge(&self, cursor: u64) {
        let (sender, stored) = oneshot::channel();
        self.write(Write::Cursor(cursor, sender));
        if stored.await.is_err() {
            unreachable!("the writer lives as long as a post")
        }
    }

    /// Tells the receiver about the end of these letters, and returns when they are gone.
    ///
    /// The removal takes its place before `tell`, and is carried out after it. So a letter with the
    /// same id that `tell` causes is written after the removal, and stays.
    async fn remove(&self, letters: &[Waiting], tell: impl FnOnce()) {
        let (told, heard) = oneshot::channel();
        let (sender, removed) = oneshot::channel();
        self.write(Write::Removal {
            positions: letters.iter().map(|waiting| waiting.position).collect(),
            heard,
            removed: sender,
        });
        tell();
        // Without the writer there is nobody to tell, see `write`.
        let _ = told.send(());
        if removed.await.is_err() {
            unreachable!("the writer lives as long as a post")
        }
    }

    fn write(&self, write: Write) {
        // This fails only while the process ends, and then it is lost like after a kill.
        let _ = self.0.send(write);
    }
}

#[derive(Clone, Debug, Default)]
struct Trouble(watch::Sender<String>);

impl Trouble {
    fn say(&self, trouble: impl fmt::Display) {
        self.0.send_replace(trouble.to_string());
    }

    async fn again(&self, error: StoreError) {
        self.say(error);
        sleep(AGAIN).await;
    }
}

/// The exchange with one Host.
#[derive(Debug)]
pub struct Connection {
    inbox: Inbox,
    outbox: Outbox,
    trouble: Trouble,
}

impl Connection {
    /// Nothing reaches the Host before [`Connection::run`]. The caller makes sure that no other
    /// process uses the store.
    pub async fn open(store: Arc<dyn Mailbox>) -> Result<(Post, Self), StoreError> {
        let cursor = store.cursor().await?;
        let trouble = Trouble::default();
        let changed = Arc::new(Notify::new());
        let (sender, writes) = mpsc::unbounded_channel();
        let post = Post(sender);
        let writer = Writer {
            store: store.clone(),
            writes,
            next: VecDeque::new(),
            live_bytes: 0,
            dropped: 0,
            changed: changed.clone(),
            trouble: trouble.clone(),
        };
        tokio::spawn(writer.run());
        let connection = Self {
            inbox: Inbox::new(cursor, post.clone(), trouble.clone()),
            outbox: Outbox::new(store, post.clone(), changed, trouble.clone()),
            trouble,
        };
        Ok((post, connection))
    }

    /// The latest thing that went wrong. Every failure is a change.
    pub fn trouble(&self) -> watch::Receiver<String> {
        self.trouble.0.subscribe()
    }

    /// Runs until no later request can succeed. Dropping the future stops the exchange, with no
    /// other effect than a kill at the same moment.
    pub async fn run(mut self, transport: &dyn Transport, receiver: Arc<dyn Receiver>) -> Halt {
        let mut tries = 0;
        let mut paused = Duration::ZERO;
        loop {
            let begun = Instant::now();
            let lost = self.session(transport, &receiver).await;
            // One that ends at once does not show that the Host is well.
            if begun.elapsed() > paused {
                tries = 0;
            }
            paused = pause(tries);
            tries += 1;
            match lost {
                Lost::Halt(halt) => return halt,
                Lost::Refused(reason) => self.trouble.say(reason),
                Lost::Unavailable {
                    reason,
                    retry_after,
                } => {
                    self.trouble.say(reason);
                    let asked = retry_after.unwrap_or_default().min(LONGEST_PAUSE);
                    paused = paused.max(asked);
                }
            }
            sleep(paused).await;
        }
    }

    async fn session(&mut self, transport: &dyn Transport, receiver: &Arc<dyn Receiver>) -> Lost {
        if let Err(lost) = transport.connect(count(self.inbox.cursor())).await {
            return lost;
        }
        tokio::select! {
            lost = self.inbox.receive(transport, receiver) => lost,
            lost = self.outbox.deliver(transport, &**receiver) => lost,
        }
    }
}

/// The only writer of the store. It keeps the order in which the writes came, and repeats one that
/// fails.
struct Writer {
    store: Arc<dyn Mailbox>,
    writes: mpsc::UnboundedReceiver<Write>,
    /// What came while a write was going on.
    next: VecDeque<Write>,
    /// The droppable letters in `next`.
    live_bytes: u64,
    /// Since the last word about it.
    dropped: usize,
    changed: Arc<Notify>,
    trouble: Trouble,
}

/// What is written at once: letters and the cursor, and then a removal.
#[derive(Default)]
struct Batch {
    letters: Vec<Letter>,
    cursor: Option<u64>,
    acknowledged: Vec<oneshot::Sender<()>>,
    removal: Option<(Vec<u64>, oneshot::Receiver<()>, oneshot::Sender<()>)>,
}

impl Writer {
    async fn run(mut self) {
        loop {
            if self.next.is_empty() {
                let Some(write) = self.writes.recv().await else {
                    return;
                };
                self.keep(write);
            }
            while let Ok(write) = self.writes.try_recv() {
                self.keep(write);
            }
            let batch = self.batch();
            self.write(batch).await;
        }
    }

    /// The oldest live letters make room for a new one.
    fn keep(&mut self, write: Write) {
        self.live_bytes += live_bytes(&write);
        self.next.push_back(write);
        while self.live_bytes > MOST_LIVE_BYTES {
            let oldest = self.next.iter().position(|write| live_bytes(write) > 0);
            let Some(oldest) = oldest.and_then(|index| self.next.remove(index)) else {
                unreachable!("the bytes are those of live letters")
            };
            self.live_bytes -= live_bytes(&oldest);
            self.dropped += 1;
        }
    }

    fn batch(&mut self) -> Batch {
        let mut batch = Batch::default();
        while batch.removal.is_none()
            && let Some(write) = self.next.pop_front()
        {
            self.live_bytes -= live_bytes(&write);
            match write {
                Write::Letter(letter) => batch.letters.push(letter),
                Write::Cursor(seq, stored) => {
                    batch.cursor = batch.cursor.max(Some(seq));
                    batch.acknowledged.push(stored);
                }
                Write::Removal {
                    positions,
                    heard,
                    removed,
                } => batch.removal = Some((positions, heard, removed)),
            }
        }
        batch
    }

    async fn write(&mut self, batch: Batch) {
        let Batch {
            letters,
            cursor,
            acknowledged,
            removal,
        } = batch;
        let store = self.store.clone();
        if !letters.is_empty() || cursor.is_some() {
            let commit = || store.commit(&letters, cursor, MOST_LIVE_BYTES);
            self.dropped += self.until_written(commit).await;
        }
        let dropped = std::mem::take(&mut self.dropped);
        if dropped > 0 {
            self.trouble.say(format!(
                "{dropped} messages with progress or a draft were dropped, because too many wait"
            ));
        }
        if !letters.is_empty() {
            self.changed.notify_one();
        }
        for stored in acknowledged {
            let _ = stored.send(());
        }
        if let Some((positions, heard, removed)) = removal
            && heard.await.is_ok()
        {
            self.until_written(|| store.remove(&positions)).await;
            let _ = removed.send(());
        }
    }

    /// Repeats a write until it succeeds. In the meantime it goes on to take in what comes, because
    /// only `next` has a bound.
    async fn until_written<T, F>(&mut self, write: impl Fn() -> F) -> T
    where
        F: Future<Output = Result<T, StoreError>>,
    {
        let trouble = self.trouble.clone();
        let written = async {
            loop {
                match write().await {
                    Ok(written) => return written,
                    Err(error) => trouble.again(error).await,
                }
            }
        };
        tokio::pin!(written);
        loop {
            tokio::select! {
                written = &mut written => return written,
                Some(write) = self.writes.recv() => self.keep(write),
            }
        }
    }
}

fn live_bytes(write: &Write) -> u64 {
    match write {
        Write::Letter(letter) if letter.droppable => letter.body.len() as u64,
        Write::Letter(_) | Write::Cursor(..) | Write::Removal { .. } => 0,
    }
}

/// The pause after `tries` earlier failures. It differs by up to a fifth, so that the devices of a
/// Host that comes back do not all return at once.
pub(crate) fn pause(tries: u32) -> Duration {
    let spread = RandomState::new().hash_one(tries) % 401;
    PAUSE * 2u32.pow(tries.min(5)) * (800 + spread as u32) / 1000
}

/// Every sequence number was read from a page, whose cursor is a safe integer.
fn count(seq: u64) -> Count {
    let count = i64::try_from(seq).ok().and_then(|seq| Count::new(seq).ok());
    let Some(count) = count else {
        unreachable!("{seq} is no cursor of a page")
    };
    count
}
