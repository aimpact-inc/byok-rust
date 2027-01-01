//! A device against a Host in memory. Time is virtual, and the store is a real file whose every
//! operation fails once.

#![allow(clippy::unwrap_used)]

use async_trait::async_trait;
use byok_device::executions::Unacknowledged;
use byok_device::mailbox::{
    Answer, Connection, Halt, Incoming, Lost, MOST_LIVE_BYTES, Post, Receiver, Transport,
};
use byok_store::{Letter, Mailbox, SqliteMailbox, StoreError, Waiting};
use byok_wire::v10::http::{
    Body, EventsPollQuery, EventsPollResponse, MessagesSendRequest, MessagesSendResponse,
    RefusalReason,
};
use byok_wire::v10::{Count, Envelope, MessageType};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;
use tempfile::TempDir;
use tokio::sync::Notify;
use tokio::task::JoinHandle;
use tokio::time::{Instant, sleep, timeout};

const HOLD: Duration = Duration::from_secs(50);

fn frame(name: &str, id: u64, task: &str, seq: Option<u64>, payload: &str) -> String {
    let seq = seq.map_or(String::new(), |seq| format!(r#""seq":{seq},"#));
    format!(
        r#"{{"v":10,"id":"00000000-0000-4000-8000-{id:012}","ts":"2026-01-01T00:00:00Z","type":"{name}","task_id":"{task}",{seq}"payload":{payload}}}"#
    )
}

/// A message to the Host.
fn report(name: &str, id: u64, task: &str) -> String {
    // The payload is none of the business of a mailbox, and neither are its spaces.
    frame(name, id, task, None, r#"{ "any" : 1.0 }"#)
}

/// A message to the device.
fn approve(seq: u64) -> String {
    let payload = format!(r#"{{"approvalId":"{seq}"}}"#);
    frame("task.approve", seq, "task-1", Some(seq), &payload)
}

fn away() -> Lost {
    Lost::Unavailable {
        reason: "away".into(),
        retry_after: None,
    }
}

#[derive(Default)]
struct Host {
    state: Mutex<State>,
    changed: Notify,
    /// A poll is open.
    polling: AtomicBool,
}

#[derive(Default)]
struct State {
    mail: BTreeMap<u64, String>,
    /// Every page is out of order, and says things twice.
    scrambles: bool,
    /// Answers to the next polls, before those from the mail.
    pages: VecDeque<Result<String, Lost>>,
    connects: Vec<(u64, Instant)>,
    /// The cursor and the position of every poll.
    polls: Vec<(u64, u64)>,
    /// What becomes of the next requests: whether it is applied, and what the device hears.
    losses: VecDeque<(bool, Lost)>,
    /// The Host cannot take a request with a message of this id.
    chokes: BTreeSet<u64>,
    /// The Host rejects a message of this id.
    rejects: BTreeSet<u64>,
    requests: Vec<Vec<String>>,
    /// Without repetitions.
    received: Vec<String>,
}

struct Open<'a>(&'a AtomicBool);

impl Drop for Open<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Relaxed);
    }
}

fn number(id: &str) -> u64 {
    id[id.len() - 12..].parse().unwrap()
}

impl Host {
    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap()
    }

    fn post(&self, seq: u64, message: String) {
        self.state().mail.insert(seq, message);
        self.changed.notify_one();
    }

    fn page(&self, after: u64) -> Option<String> {
        let state = self.state();
        let mail: Vec<_> = state.mail.range(after + 1..).take(100).collect();
        let (cursor, _) = mail.last()?;
        let mut events: Vec<&str> = mail.iter().map(|(_, message)| &***message).collect();
        if state.scrambles {
            events.reverse();
            events.extend(events.clone());
            events.extend(state.mail.get(&after).map(|message| &**message));
        }
        Some(page(&events, &cursor.to_string()))
    }
}

fn page(events: &[&str], cursor: &str) -> String {
    format!(
        r#"{{"events":[{}],"cursor":{cursor},"ingress":{{"activityMaxEvents":50,"activityMaxBytes":65536}}}}"#,
        events.join(",")
    )
}

#[async_trait]
impl Transport for Host {
    async fn connect(&self, cursor: Count) -> Result<(), Lost> {
        let cursor = u64::try_from(cursor.get()).unwrap();
        self.state().connects.push((cursor, Instant::now()));
        Ok(())
    }

    async fn events(&self, query: EventsPollQuery) -> Result<EventsPollResponse, Lost> {
        assert!(!self.polling.swap(true, Ordering::Relaxed), "two polls");
        let _open = Open(&self.polling);
        let cursor = query.cursor.unwrap().get() as u64;
        let after = query.after_seq.map_or(cursor, |after| after.get() as u64);
        assert!(after >= cursor && after - cursor <= EventsPollQuery::MAX_AHEAD);
        let planned = {
            let mut state = self.state();
            state.polls.push((cursor, after));
            state.pages.pop_front()
        };
        let text = match planned {
            Some(planned) => planned?,
            None => loop {
                if let Some(page) = self.page(after) {
                    break page;
                }
                if timeout(HOLD, self.changed.notified()).await.is_err() {
                    break page(&[], &after.to_string());
                }
            },
        };
        Ok(EventsPollResponse::decode(&text).unwrap())
    }

    async fn messages(&self, request: &MessagesSendRequest) -> Result<MessagesSendResponse, Lost> {
        let messages: Vec<String> = request
            .messages()
            .iter()
            .map(|entry| entry.text().to_owned())
            .collect();
        let ids: Vec<String> = messages
            .iter()
            .map(|message| Envelope::decode(message).unwrap().id().to_owned())
            .collect();
        let mut state = self.state();
        state.requests.push(messages.clone());
        if ids.iter().any(|id| state.chokes.contains(&number(id))) {
            return Err(Lost::Refused("choked".into()));
        }
        let loss = state.losses.pop_front();
        if let Some((false, loss)) = loss {
            return Err(loss);
        }
        let mut outcomes = Vec::new();
        for (id, message) in ids.iter().zip(messages) {
            let outcome = if state.rejects.contains(&number(id)) {
                r#""rejected","reason":"payload_invalid""#
            } else if state.received.contains(&message) {
                r#""duplicate""#
            } else {
                state.received.push(message);
                r#""accepted""#
            };
            outcomes.push(format!(r#"{{"id":"{id}","outcome":{outcome}}}"#));
        }
        if let Some((_, loss)) = loss {
            return Err(loss);
        }
        let answer = format!(r#"{{"accepted":0,"outcomes":[{}]}}"#, outcomes.join(","));
        Ok(MessagesSendResponse::decode(&answer).unwrap())
    }
}

/// Every operation fails at first, and works when it is repeated.
struct Flaky {
    store: SqliteMailbox,
    fails: AtomicBool,
    /// Nothing can be written.
    full: AtomicBool,
    /// The bytes of the droppable letters that were written.
    live_bytes: AtomicU64,
    taker: Arc<Taker>,
}

impl Flaky {
    fn check(&self) -> Result<(), StoreError> {
        if self.fails.fetch_xor(true, Ordering::Relaxed) {
            return Err(StoreError::Backend("flaky".into()));
        }
        Ok(())
    }
}

#[async_trait]
impl Mailbox for Flaky {
    async fn cursor(&self) -> Result<u64, StoreError> {
        self.store.cursor().await
    }

    async fn commit(
        &self,
        letters: &[Letter],
        cursor: Option<u64>,
        most_droppable: u64,
    ) -> Result<usize, StoreError> {
        self.check()?;
        if self.full.load(Ordering::Relaxed) {
            return Err(StoreError::Backend("full".into()));
        }
        let live = letters.iter().filter(|letter| letter.droppable);
        let bytes = live.map(|letter| letter.body.len() as u64).sum();
        self.live_bytes.fetch_add(bytes, Ordering::Relaxed);
        self.store.commit(letters, cursor, most_droppable).await
    }

    async fn waiting(
        &self,
        held: &BTreeSet<String>,
        count: usize,
        bytes: usize,
    ) -> Result<Vec<Waiting>, StoreError> {
        self.check()?;
        self.store.waiting(held, count, bytes).await
    }

    async fn remove(&self, positions: &[u64]) -> Result<(), StoreError> {
        self.check()?;
        for Waiting { position, letter } in
            self.store.waiting(&BTreeSet::new(), 999, 1 << 30).await?
        {
            if positions.contains(&position) && !letter.droppable {
                let answers = self.taker.answers.lock().unwrap();
                let heard = answers.iter().any(|(id, _)| *id == number(&letter.id));
                assert!(heard, "removed before the receiver heard");
            }
        }
        self.store.remove(positions).await
    }
}

#[derive(Default)]
struct Taker {
    /// What was taken, by seq, in the order in which the calls ended.
    taken: Mutex<Vec<u64>>,
    /// How often each call began.
    begun: Mutex<BTreeMap<u64, usize>>,
    /// These calls wait until they are released.
    slow: Mutex<BTreeSet<u64>>,
    released: Notify,
    /// These calls fail so often.
    failing: Mutex<BTreeMap<u64, usize>>,
    /// These calls panic once.
    panicking: Mutex<BTreeSet<u64>>,
    unreadable: Mutex<Vec<(MessageType, Option<String>)>>,
    answers: Mutex<Vec<(u64, Answer)>>,
    /// Sent when the Host has rejected a message.
    again: Mutex<Option<(Post, String)>>,
}

#[async_trait]
impl Receiver for Taker {
    async fn take(&self, message: Incoming) -> Result<(), Unacknowledged> {
        let seq = match message {
            Incoming::Message { envelope, .. } => envelope.seq().unwrap() as u64,
            Incoming::Unreadable {
                message_type,
                task_id,
                ..
            } => {
                self.unreadable
                    .lock()
                    .unwrap()
                    .push((message_type, task_id));
                0
            }
        };
        *self.begun.lock().unwrap().entry(seq).or_default() += 1;
        while self.slow.lock().unwrap().contains(&seq) {
            self.released.notified().await;
        }
        let panics = self.panicking.lock().unwrap().remove(&seq);
        assert!(!panics, "planned");
        if let Some(times) = self.failing.lock().unwrap().get_mut(&seq)
            && *times > 0
        {
            *times -= 1;
            return Err(Unacknowledged);
        }
        self.taken.lock().unwrap().push(seq);
        Ok(())
    }

    fn answered(&self, message: &Envelope, answer: Answer) {
        if let (Answer::Rejected(_), Some((post, message))) = (answer, &*self.again.lock().unwrap())
        {
            post.send(message.clone()).unwrap();
            // Whatever does not wait for the end of this call happens now, also when it first fails.
            // The writer was woken on this thread, and runs on another one only after this hint.
            tokio::task::block_in_place(|| std::thread::sleep(Duration::from_secs(1)));
        }
        let answer = (number(message.id()), answer);
        self.answers.lock().unwrap().push(answer);
    }
}

struct Device {
    directory: TempDir,
    host: Arc<Host>,
    taker: Arc<Taker>,
    store: Arc<Flaky>,
    post: Post,
    running: JoinHandle<Halt>,
}

impl Device {
    async fn start(host: Host, taker: Taker) -> Self {
        let directory = tempfile::tempdir().unwrap();
        Self::start_in(directory, Arc::new(host), Arc::new(taker)).await
    }

    async fn start_in(directory: TempDir, host: Arc<Host>, taker: Arc<Taker>) -> Self {
        let store = SqliteMailbox::open(&directory.path().join("mailbox")).unwrap();
        let store = Arc::new(Flaky {
            store,
            fails: AtomicBool::new(true),
            full: AtomicBool::default(),
            live_bytes: AtomicU64::default(),
            taker: taker.clone(),
        });
        let (post, connection) = Connection::open(store.clone()).await.unwrap();
        let (transport, receiver) = (host.clone(), taker.clone());
        let running = tokio::spawn(async move { connection.run(&*transport, receiver).await });
        Self {
            directory,
            host,
            taker,
            store,
            post,
            running,
        }
    }

    async fn until(&self, what: &str, condition: impl Fn() -> bool) {
        let waited = timeout(HOLD * 40, async {
            while !condition() {
                sleep(Duration::from_millis(100)).await;
            }
        });
        assert!(waited.await.is_ok(), "timed out before {what}");
    }

    fn acknowledged(&self) -> u64 {
        let state = self.host.state();
        state.polls.last().map_or(0, |(cursor, _)| *cursor)
    }

    fn taken(&self) -> Vec<u64> {
        self.taker.taken.lock().unwrap().clone()
    }

    fn received(&self) -> Vec<String> {
        self.host.state().received.clone()
    }
}

#[tokio::test(start_paused = true)]
async fn messages_that_come_twice_in_disorder_or_over_a_broken_line_are_taken_once_and_in_order() {
    let host = Host::default();
    {
        let mut state = host.state();
        state.scrambles = true;
        state.mail = (1..=250).map(|seq| (seq, approve(seq))).collect();
    }
    let device = Device::start(host, Taker::default()).await;
    for round in 0..5 {
        device.host.state().pages.push_back(Err(away()));
        for seq in 251 + round * 10..261 + round * 10 {
            device.host.post(seq, approve(seq));
        }
        sleep(HOLD).await;
    }
    device
        .until("all is acknowledged", || device.acknowledged() == 300)
        .await;
    assert_eq!(device.taken(), (1..=300).collect::<Vec<_>>());
    // A session begins where the last one ended, and never before that.
    let connects = device.host.state().connects.clone();
    assert!(connects.len() > 5 && connects.is_sorted());

    // After a restart nothing comes again.
    let Device {
        directory,
        host,
        running,
        ..
    } = device;
    running.abort();
    let device = Device::start_in(directory, host, Arc::default()).await;
    device.host.post(301, approve(301));
    device
        .until("the last is acknowledged", || device.acknowledged() == 301)
        .await;
    assert_eq!(device.taken(), [301]);
}

#[tokio::test(start_paused = true)]
async fn a_type_that_is_not_known_holds_the_cursor_and_nothing_else() {
    let host = Host::default();
    let unknown = [
        // Of a later version, of another major version, and not for a device.
        frame("task.teleport", 2, "task-1", Some(2), "{}"),
        approve(3).replace(r#""v":10"#, r#""v":9"#),
        frame("task.claim", 4, "task-1", Some(4), "{}"),
    ];
    host.state().mail = BTreeMap::from([
        (1, approve(1)),
        (2, unknown[0].clone()),
        (3, unknown[1].clone()),
        (4, unknown[2].clone()),
        (5, approve(5)),
    ]);
    let device = Device::start(host, Taker::default()).await;
    sleep(HOLD * 5).await;
    device.host.post(6, approve(6));
    device
        .until("the later ones are taken", || device.taken() == [1, 5, 6])
        .await;
    sleep(HOLD * 5).await;
    assert_eq!(device.acknowledged(), 1);
    assert!(device.taker.unreadable.lock().unwrap().is_empty());
    // It is read again, but not all the time.
    assert!(device.host.state().polls.len() < 40);

    // The Host does not want them any more.
    device
        .host
        .state()
        .mail
        .retain(|seq, _| ![2, 3, 4].contains(seq));
    device
        .until("nothing holds", || device.acknowledged() == 6)
        .await;
    assert_eq!(device.taken(), [1, 5, 6]);
}

#[tokio::test(start_paused = true)]
async fn a_known_type_that_cannot_be_read_waits_for_the_answer_of_the_receiver() {
    let host = Host::default();
    host.state().mail = BTreeMap::from([
        (1, frame("task.approve", 1, "task-1", Some(1), "{}")),
        (2, approve(2).replace("2026-01-01", "yesterday")),
        (3, approve(3)),
    ]);
    let taker = Taker::default();
    // The first two calls for one that cannot be read.
    taker.failing.lock().unwrap().insert(0, 2);
    let device = Device::start(host, taker).await;
    device
        .until("all is acknowledged", || device.acknowledged() == 3)
        .await;
    assert_eq!(device.taken(), [3, 0, 0]);
    let unreadable = (MessageType::TaskApprove, Some("task-1".to_owned()));
    assert_eq!(
        *device.taker.unreadable.lock().unwrap(),
        vec![unreadable; 4]
    );
}

#[tokio::test(start_paused = true)]
async fn a_message_that_takes_long_does_not_stop_the_next_and_does_not_start_again() {
    let host = Host::default();
    host.state().mail = BTreeMap::from([(1, approve(1)), (2, approve(2)), (3, approve(3))]);
    let taker = Taker::default();
    taker.slow.lock().unwrap().insert(2);
    let device = Device::start(host, taker).await;
    device
        .until("the first is acknowledged", || device.acknowledged() == 1)
        .await;
    // A new session reads everything after the cursor again.
    device.host.state().losses.push_back((false, away()));
    device
        .post
        .send(report("task.started", 1, "task-1"))
        .unwrap();
    sleep(HOLD * 3).await;
    device.host.post(4, approve(4));
    device
        .until("the later ones are taken", || device.taken() == [1, 3, 4])
        .await;
    assert_eq!(device.acknowledged(), 1);
    assert_eq!(device.host.state().connects.len(), 2);
    assert!(device.host.state().polls.contains(&(1, 1)));

    device.taker.slow.lock().unwrap().clear();
    device.taker.released.notify_waiters();
    device
        .until("all is acknowledged", || device.acknowledged() == 4)
        .await;
    let begun = device.taker.begun.lock().unwrap().clone();
    assert_eq!(begun, (1..=4).map(|seq| (seq, 1)).collect());
}

#[tokio::test(start_paused = true)]
async fn a_page_that_contradicts_itself_has_no_effect() {
    let host = Host::default();
    let one = approve(1);
    let bad = [
        page(&[], "-1"),
        page(&[&one], "0"),
        page(&[&one, r#"["task.approve",2]"#], "2"),
        page(&[&one, r#"{"v":10,"type":"task.approve"}"#], "2"),
        page(&[&one, r#"{"v":10,"seq":2}"#], "2"),
        page(
            &[&one, &approve(2).replace(r#""seq":2"#, r#""seq":-2"#)],
            "2",
        ),
    ];
    host.state().pages = bad.iter().cloned().map(Ok).collect();
    host.state().mail.insert(7, approve(7));
    let device = Device::start(host, Taker::default()).await;
    device
        .until("a good page has come", || device.acknowledged() == 7)
        .await;
    assert_eq!(device.taken(), [7]);
    // Now the cursor of a page is before the one that the device has.
    let connects = device.host.state().connects.len();
    assert_eq!(connects, bad.len() + 1);
    let state = &device.host;
    state.state().pages.push_back(Ok(page(&[], "6")));
    state.post(8, approve(8));
    device
        .until("the cursor went on", || device.acknowledged() == 8)
        .await;
    device
        .until("the bad page has come", || {
            device.host.state().connects.len() == connects + 1
        })
        .await;
    assert_eq!(device.host.state().connects.last().unwrap().0, 8);
    assert_eq!(device.taken(), [7, 8]);
}

#[tokio::test(start_paused = true)]
async fn a_page_that_ends_far_after_its_last_message_does_not_end_the_polls() {
    let host = Host::default();
    let far = 2 + EventsPollQuery::MAX_AHEAD;
    let left_out = page(&[&approve(1)], &far.to_string());
    host.state().pages.push_back(Ok(left_out));
    let device = Device::start(host, Taker::default()).await;
    sleep(HOLD).await;
    device.host.post(far + 1, approve(far + 1));
    device
        .until("the next is acknowledged", || {
            device.acknowledged() == far + 1
        })
        .await;
    assert_eq!(device.taken(), [1, far + 1]);
}

#[tokio::test(start_paused = true)]
async fn the_device_reads_only_so_far_ahead_and_loses_nothing_there() {
    let last = EventsPollQuery::MAX_AHEAD + 500;
    let host = Host::default();
    host.state().mail = (1..=last).map(|seq| (seq, approve(seq))).collect();
    let taker = Taker::default();
    taker.slow.lock().unwrap().insert(1);
    // It comes again after that.
    taker.panicking.lock().unwrap().insert(1);
    let device = Device::start(host, taker).await;
    // The Host checks every poll.
    sleep(HOLD * 3).await;
    let taken = device.taken().len() as u64;
    assert!(
        (EventsPollQuery::MAX_AHEAD - 1..last - 1).contains(&taken),
        "{taken}"
    );

    device.taker.slow.lock().unwrap().clear();
    device.taker.released.notify_waiters();
    device
        .until("all is acknowledged", || device.acknowledged() == last)
        .await;
    let mut taken = device.taken();
    taken.sort_unstable();
    assert_eq!(taken, (1..=last).collect::<Vec<_>>());
}

#[tokio::test(start_paused = true)]
async fn a_message_to_the_host_goes_out_with_the_same_bytes_until_it_is_answered() {
    let host = Host::default();
    host.state().losses = VecDeque::from([
        (false, away()),
        // It arrived, and the device does not know.
        (true, away()),
        (true, Lost::Refused("not JSON".into())),
    ]);
    let device = Device::start(host, Taker::default()).await;
    let messages = [
        report("task.claim", 1, "task-1"),
        report("task.started", 2, "task-1"),
        report("task.claim", 3, "task-2"),
        report("task.progress", 4, "task-1"),
        report("task.complete", 5, "task-1"),
    ];
    for message in &messages {
        device.post.send(message.clone()).unwrap();
        // The same message in other words.
        device.post.send(message.replace("2026", "2027")).unwrap();
    }
    device
        .until("all is answered", || {
            device.taker.answers.lock().unwrap().len() == messages.len()
        })
        .await;
    assert_eq!(device.received(), messages);
    let requests = device.host.state().requests.clone();
    assert!(requests.len() > 3);
    assert!(
        requests
            .iter()
            .flatten()
            .all(|sent| messages.contains(sent))
    );

    sleep(HOLD * 3).await;
    assert_eq!(device.host.state().requests.len(), requests.len());
    let answers = device.taker.answers.lock().unwrap();
    assert!(
        answers
            .iter()
            .all(|(_, answer)| *answer == Answer::Accepted)
    );
}

#[tokio::test(start_paused = true)]
async fn a_live_message_that_the_host_cannot_take_does_not_hold_the_end_of_its_task() {
    // The Host says which message it cannot read, or only that it cannot take the request.
    for (live, whole) in [
        ("task.progress", false),
        ("task.progress", true),
        ("agent.message.draft", true),
    ] {
        let host = Host::default();
        let bad = BTreeSet::from([2]);
        if whole {
            host.state().chokes = bad;
        } else {
            host.state().rejects = bad;
        }
        let device = Device::start(host, Taker::default()).await;
        let messages = [
            report(live, 1, "task-1"),
            report(live, 2, "task-1"),
            report(live, 3, "task-1"),
            report("task.complete", 4, "task-1"),
            report("task.complete", 5, "task-2"),
        ];
        let begun = Instant::now();
        for message in &messages {
            device.post.send(message.clone()).unwrap();
        }
        device
            .until("the rest is received", || device.received().len() == 4)
            .await;
        assert!(begun.elapsed() < Duration::from_secs(10));
        let mut received = device.received();
        if whole {
            // The other task did not wait for the pause.
            assert_eq!(received.remove(1), messages[4]);
            received.push(messages[4].clone());
        }
        assert_eq!(received, [0, 2, 3, 4].map(|index| messages[index].clone()));
        sleep(HOLD).await;
        let answers = device.taker.answers.lock().unwrap().clone();
        let rejected = (2, Answer::Rejected(RefusalReason::PayloadInvalid));
        assert_eq!(answers.contains(&rejected), !whole);
    }
}

#[tokio::test(start_paused = true)]
async fn only_the_latest_live_messages_wait_for_the_host_and_for_the_disk() {
    for full in [false, true] {
        let device = Device::start(Host::default(), Taker::default()).await;
        device.host.state().losses = vec![(false, away()); 1000].into();
        device.store.full.store(full, Ordering::Relaxed);
        let mut messages = vec![report("task.started", 0, "task-1")];
        // Eight of them fit.
        let payload = format!(r#""{}""#, "x".repeat(MOST_LIVE_BYTES as usize / 8 - 1000));
        for id in 1..=20 {
            let name = ["task.progress", "agent.message.draft"][id as usize % 2];
            messages.push(frame(name, id, "task-1", None, &payload));
        }
        messages.push(report("task.complete", 21, "task-1"));
        for message in &messages {
            device.post.send(message.clone()).unwrap();
            sleep(Duration::from_secs(1)).await;
        }
        device.store.full.store(false, Ordering::Relaxed);
        device.host.state().losses.clear();
        device
            .until("the end is received", || {
                device.received().last() == messages.last()
            })
            .await;
        messages.drain(1..=12);
        assert!(device.received() == messages, "{full}");
        let live_bytes = device.store.live_bytes.load(Ordering::Relaxed);
        assert_eq!(live_bytes <= MOST_LIVE_BYTES, full);
    }
}

/// On two threads, because the receiver and the writer of the store work at the same time.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_message_that_the_receiver_sends_again_at_its_answer_goes_out_again() {
    let host = Host::default();
    host.state().rejects.insert(1);
    let device = Device::start(host, Taker::default()).await;
    let message = report("task.complete", 1, "task-1");
    *device.taker.again.lock().unwrap() = Some((device.post.clone(), message.clone()));
    device.post.send(message.clone()).unwrap();
    let waited = timeout(Duration::from_secs(60), async {
        device
            .until("it is rejected twice", || {
                device.host.state().requests.len() > 1
            })
            .await;
        device.host.state().rejects.clear();
        device
            .until("it is received", || !device.received().is_empty())
            .await;
    });
    waited.await.unwrap();
    assert_eq!(device.received(), [message]);
}

#[tokio::test(start_paused = true)]
async fn the_end_of_a_task_is_never_dropped_and_holds_only_its_own_task() {
    let host = Host::default();
    host.state().chokes.insert(1);
    let device = Device::start(host, Taker::default()).await;
    let end = report("task.complete", 1, "task-1");
    device.post.send(end.clone()).unwrap();
    let later = report("task.steer_refused", 2, "task-1");
    device.post.send(later.clone()).unwrap();
    let other = report("task.complete", 3, "task-2");
    device.post.send(other.clone()).unwrap();
    sleep(HOLD * 10).await;
    assert_eq!(device.received(), [&*other]);
    // The pauses grow, and the polls go on.
    let requests = device.host.state().requests.len();
    assert!((5..20).contains(&requests), "{requests}");
    assert_eq!(device.host.state().connects.len(), 1);

    device.host.state().chokes.clear();
    device
        .until("the Host has recovered", || device.received().len() == 3)
        .await;
    assert_eq!(device.received(), [other, end, later]);
}

#[tokio::test(start_paused = true)]
async fn a_revoked_device_sends_no_further_request() {
    let host = Host::default();
    let revoked = Lost::Halt(Halt::Revoked);
    host.state().pages = VecDeque::from([
        Err(Lost::Unavailable {
            reason: "slow down".into(),
            retry_after: Some(Duration::from_secs(600)),
        }),
        Err(revoked),
    ]);
    let device = Device::start(host, Taker::default()).await;
    assert_eq!(device.running.await.unwrap(), Halt::Revoked);
    let end = report("task.complete", 1, "task-1");
    device.post.send(end).unwrap();
    sleep(HOLD * 10).await;
    let state = device.host.state();
    assert_eq!((state.connects.len(), state.polls.len()), (2, 2));
    assert!(state.requests.is_empty());
    let [(_, first), (_, second)] = state.connects[..] else {
        panic!("{:?}", state.connects)
    };
    assert!(second - first >= Duration::from_secs(600));
}

#[tokio::test(start_paused = true)]
async fn the_pauses_of_a_host_that_stays_away_grow_up_to_a_bound() {
    let host = Host::default();
    host.state().pages = vec![Err(away()); 12].into();
    let device = Device::start(host, Taker::default()).await;
    device
        .until("the Host is back", || {
            device.host.state().connects.len() == 13
        })
        .await;
    let connects = device.host.state().connects.clone();
    let pauses: Vec<f64> = connects
        .windows(2)
        .map(|pair| (pair[1].1 - pair[0].1).as_secs_f64())
        .collect();
    for (tries, pause) in pauses.iter().enumerate() {
        let expected = 2.0 * f64::from(1 << tries.min(5));
        let near = expected * 0.79..expected * 1.21;
        assert!(near.contains(pause), "{tries}: {pause}");
    }
}
