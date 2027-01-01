//! Walks every state that a thread can reach with a few turns, runs and messages, and checks what
//! must hold in each of them. A second group of tests covers limits that the walk leaves out.
#![allow(clippy::unwrap_used, clippy::wildcard_enum_match_arm)]

use byok_bot_collaboration::rules::messaging::{
    self, Content, Delivery, Failed, NoRoute, Received, Refused, Route, Sender, Shown, Strangers,
    Unheard, hear,
};
use byok_bot_collaboration::rules::*;
use byok_bot_collaboration::{BotId, PersonId, ThreadId, TurnId};
use byok_host::schedule::Schedule;
use byok_kernel::{InstallationId, RunId};
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet, HashSet, VecDeque};
use std::num::NonZeroU64;

const NOW: u64 = 1_000;
const NOTHING: Reach<'static> = Reach {
    threads: &[],
    reacted: &[],
    routines: &[],
    open_routines: None,
    active: 0,
    providers: &[],
    replaces: None,
    limits: &Limits::DEFAULT,
};
const MAX_MESSAGES: usize = 3;

/// How far a walk goes.
#[derive(Clone, Copy)]
struct Bounds {
    turns: usize,
    runs: usize,
}

/// The rows of one thread, and what the outside world did for it.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct World {
    bot: Bot,
    thread: Thread,
    turns: BTreeMap<TurnId, Turn>,
    ends: BTreeMap<TurnId, TurnEnd>,
    roots: BTreeMap<TurnId, Root>,
    /// Of the Bot, of its device and of another device.
    slots: [Slots; 3],
    runs: usize,
    messages: usize,
    /// The run that works, with the session that it continues.
    working: Option<(RunId, Option<String>)>,
    /// Sessions that each device keeps.
    sessions: BTreeSet<(InstallationId, String)>,
    /// What started before the owner cleared the context, and the sessions that know of it.
    old: BTreeSet<TurnId>,
    old_sessions: BTreeSet<String>,
}

fn turn(id: &str) -> TurnId {
    TurnId::new(id).unwrap()
}

fn setup(opening: &str) -> Setup {
    Setup {
        provider: "provider".into(),
        brain: "brain".into(),
        account: Account::Default,
        opening: opening.into(),
        can_resume: opening != "no session",
    }
}

fn owner() -> PersonId {
    PersonId::new("owner").unwrap()
}

fn succeeded() -> Outcome {
    Outcome::Succeeded {
        note: None,
        asks: Vec::new(),
        deeds: Vec::new(),
        working_state: None,
    }
}

fn message(id: &str) -> Message {
    Message {
        id: id.into(),
        text: "text".into(),
        quoted: Vec::new(),
        images: Vec::new(),
        received_at: NOW,
    }
}

fn coalesce() -> Coalesce {
    Coalesce::new(10_000, 2, 1024, 32_768).unwrap()
}

const DEVICE_LIMIT: usize = 16;

fn room<'a>(workers: &'a Slots, device: &'a Slots, device_limit: usize) -> Room<'a> {
    Room {
        workers,
        device,
        device_limit,
        home_taken: false,
    }
}

fn installation(id: &str) -> InstallationId {
    InstallationId::new(id).unwrap()
}

/// The slots of the Bot and of two devices. These threads are in the first two.
fn slots(workers: &[&str], device: &[&str]) -> [Slots; 3] {
    let threads = |ids: &[&str]| -> Vec<ThreadId> {
        ids.iter().map(|id| ThreadId::new(*id).unwrap()).collect()
    };
    let row = |of: SlotsOf, ids: &[&str]| {
        let mut row = serde_json::to_value(Slots::new(of)).unwrap();
        let holders: Vec<Holder> = threads(ids).into_iter().map(Holder::Thread).collect();
        row["holders"] = serde_json::to_value(holders).unwrap();
        serde_json::from_value(row).unwrap()
    };
    [
        row(SlotsOf::Bot(BotId::new("bot").unwrap()), workers),
        row(SlotsOf::Device(installation("device")), device),
        row(SlotsOf::Device(installation("other")), &[]),
    ]
}

fn rows(decision: Decision) -> (Vec<Row>, Vec<Effect>, Reply) {
    match decision {
        Decision::Commit {
            rows,
            effects,
            reply,
        } => (rows, effects, reply),
        Decision::Unchanged(reply) => (Vec::new(), Vec::new(), reply),
    }
}

fn thread_in(rows: &[Row]) -> Option<&Thread> {
    rows.iter().find_map(|row| match row {
        Row::Thread(thread) => Some(thread),
        _ => None,
    })
}

fn new_bot() -> (Bot, Thread) {
    let command = Command::CreateBot {
        bot: BotId::new("bot").unwrap(),
        main: ThreadId::new("main").unwrap(),
        title: Title::new("Main").unwrap(),
    };
    let (rows, _, _) = rows(decide(command, NOW).unwrap());
    let [Row::Bot(bot), Row::Thread(main)] = rows.as_slice() else {
        panic!("{rows:?}")
    };
    (bot.clone(), main.clone())
}

fn new_thread(bot: &Bot, routine: bool) -> Thread {
    let command = Command::OpenThread {
        bot,
        id: ThreadId::new("thread").unwrap(),
        routine,
        title: Title::new("Work").unwrap(),
        provider: None,
        availability: ProviderAvailability::Available,
    };
    thread_in(&rows(decide(command, NOW).unwrap()).0)
        .unwrap()
        .clone()
}

impl World {
    /// Something stopped the Bot at this time.
    fn stopped_at(&self) -> Option<u64> {
        serde_json::to_value(&self.bot).unwrap()["stopped_at"].as_u64()
    }

    /// The owner takes a moment to let a stopped Bot work again.
    fn now(&self) -> u64 {
        self.stopped_at().map_or(NOW, |_| NOW + 1)
    }

    fn new(bot: Bot, thread: Thread) -> Self {
        Self {
            bot,
            thread,
            turns: BTreeMap::new(),
            ends: BTreeMap::new(),
            roots: BTreeMap::new(),
            slots: slots(&[], &[]),
            runs: 0,
            messages: 0,
            working: None,
            sessions: BTreeSet::new(),
            old: BTreeSet::new(),
            old_sessions: BTreeSet::new(),
        }
    }

    /// Everything that can happen now, with the time at which it happens.
    fn steps(&self, bounds: Bounds) -> Vec<(u64, Step)> {
        let now = self.now();
        let mut steps = vec![
            (now, Step::Clear),
            (now, Step::Close),
            (now + AUTO_CLOSE_MS, Step::CloseIdle),
            (now, Step::Reopen),
            (now, Step::Block),
            (now, Step::Withdraw),
        ];
        let standings = [Standing::Active, Standing::Suspended, Standing::Archived];
        // One pause shows what stays behind, and the walk with the most runs is long enough.
        let paused = |standing: &Standing| match standing {
            Standing::Active => bounds.runs > 2,
            Standing::Suspended | Standing::Archived => now > NOW,
        };
        let standings = standings.into_iter().filter(|standing| !paused(standing));
        steps.extend(standings.map(|standing| (now, Step::Standing(standing))));
        if self.turns.len() < bounds.turns {
            steps.push((now, Step::Trigger));
        }
        if self.turns.len() < bounds.turns && self.messages < MAX_MESSAGES {
            steps.push((now, Step::Send(false)));
            steps.push((now, Step::Send(true)));
        }
        if self.runs < bounds.runs {
            steps.push((now, Step::Start("1", 1)));
            steps.push((now, Step::Start("1", 2)));
            if self.thread.is_main() {
                steps.push((now, Step::Start("no session", 1)));
            }
        }
        steps.extend(
            self.turns
                .keys()
                .map(|turn| (now, Step::Cancel(turn.clone()))),
        );
        steps.extend(
            self.turns
                .keys()
                .map(|turn| (now, Step::View(turn.clone()))),
        );
        if let Some(last) = self.thread.last() {
            for choice in [Choice::Close, Choice::Park, Choice::Later, Choice::Resume] {
                let review = Step::Review(last.turn.clone(), choice);
                steps.push((now + REVIEW_AFTER_MS, review));
            }
        }
        if self.working.is_some() {
            steps.push((now, Step::Claimed));
            steps.push((now, Step::Declined(true)));
            steps.push((now, Step::Declined(false)));
            steps.push((now, Step::Succeed(true)));
            steps.push((now, Step::Succeed(false)));
            steps.push((now, Step::Fail));
            steps.push((now, Step::Stopped));
        }
        steps
    }

    fn decide(&self, step: &Step, now: u64) -> Result<Decision, Refusal> {
        let (bot, thread) = (&self.bot, &self.thread);
        let new = turn(&format!("t{}", self.turns.len()));
        let live = Live::default();
        let owner = owner();
        let coalesce = coalesce();
        let report = |report: Report| {
            let running = thread.running().unwrap();
            let on = SlotsOf::Device(running.device.clone());
            Command::End {
                bot,
                thread,
                root: &self.roots[&running.root],
                workers: &self.slots[0],
                device: self.slots.iter().find(|slots| *slots.of() == on).unwrap(),
                run: running.run.clone(),
                turn: &self.turns[&running.turn],
                owner: &owner,
                rules: &[],
                reach: &NOTHING,
                report,
            }
        };
        // The runs that the walk lets fail leave a session of their own.
        let ended = |outcome: Outcome, session: bool| {
            report(Report::Ended {
                outcome,
                session: session.then(|| format!("s{}", self.runs)),
                used: None,
                memory_changed: Vec::new(),
            })
        };
        let command = match step {
            Step::Standing(standing) => Command::SetStanding {
                bot,
                standing: *standing,
            },
            Step::Send(joins) => Command::Send {
                bot,
                thread,
                joinable: thread.joinable(now).map(|turn| &self.turns[turn]),
                new,
                sender: "owner".into(),
                audience: Audience::DirectOwner,
                message: message(&format!("m{}", self.messages)),
                coalesce: joins.then_some(&coalesce),
            },
            Step::Trigger => Command::Trigger {
                bot,
                thread,
                new,
                request: "event".into(),
                authority: Authority::Bot,
                audience: Audience::DirectOwner,
                work_class: WorkClass::Maintenance,
            },
            Step::Start(opening, device) => {
                let next = thread.next().ok_or(Refusal::NothingToStart)?;
                Command::Start {
                    bot,
                    thread,
                    root: &self.roots[&next.root],
                    turn: next.turn.clone(),
                    run: RunId::new(format!("r{}", self.runs)).unwrap(),
                    setup: setup(opening),
                    replaces: None,
                    room: room(&self.slots[0], &self.slots[*device], DEVICE_LIMIT),
                    limits: &Limits::DEFAULT,
                }
            }
            Step::Claimed => Command::Claimed {
                thread,
                root: &self.roots[&thread.running().unwrap().root],
                run: self.working.as_ref().unwrap().0.clone(),
            },
            Step::Block => Command::Block {
                roots: &[],
                thread,
                turn: thread.next().ok_or(Refusal::NothingToStart)?.turn.clone(),
                reason: "no model".into(),
            },
            Step::Declined(lost) => report(Report::NotStarted {
                session_lost: *lost,
            }),
            Step::Withdraw => Command::Withdraw { bot, thread },
            Step::Succeed(keeps) => ended(succeeded(), *keeps),
            Step::Fail => ended(Outcome::Failed(Failure::Expired), true),
            Step::Stopped => ended(Outcome::Cancelled, false),
            Step::Cancel(turn) => Command::CancelTurn {
                end: self.ends.get(turn),
                roots: &[],
                thread,
                turn: turn.clone(),
            },
            Step::Clear => Command::ClearContext { thread },
            Step::Close => Command::CloseThread {
                roots: &[],
                thread,
                routine_active: false,
            },
            Step::CloseIdle => Command::CloseIdleThread {
                thread,
                live: &live,
            },
            Step::Reopen => Command::ReopenThread { thread },
            Step::View(result) => Command::ViewThread {
                thread,
                result: result.clone(),
            },
            Step::Review(result, choice) => Command::ReviewThread {
                thread,
                live: &live,
                result: result.clone(),
                choice: *choice,
            },
        };
        decide(command, now)
    }

    /// The world after the commit. It fails when a row or an effect contradicts an earlier one.
    fn after(&self, step: &Step, decision: Decision) -> Self {
        let mut next = self.clone();
        let (rows, effects, _) = rows(decision);
        if !matches!(step, Step::Standing(_)) && !rows.is_empty() {
            // The version of this row orders all commands of the thread.
            assert!(thread_in(&rows).is_some(), "{step:?}");
        }
        assert!(rows.len() <= self.thread.queue().len() + 5, "{step:?}");
        if let Step::Succeed(true) | Step::Fail = step {
            let device = self.thread.running().unwrap().device.clone();
            next.sessions.insert((device, format!("s{}", self.runs)));
        }
        if matches!(step, Step::Clear) && !rows.is_empty() {
            let waits = |id: &TurnId| self.thread.queue().iter().any(|it| it.turn == *id);
            next.old = self.turns.keys().filter(|id| !waits(id)).cloned().collect();
            let kept = self.sessions.iter().map(|(_, session)| session.clone());
            let running = self.working.iter().map(|_| format!("s{}", self.runs));
            next.old_sessions = kept.chain(running).collect();
        }
        if matches!(step, Step::Send(_)) && !rows.is_empty() {
            next.messages += 1;
        }
        let ends = matches!(
            step,
            Step::Succeed(_) | Step::Fail | Step::Stopped | Step::Declined(_)
        );
        if ends {
            next.working = None;
        }
        let stopped = self.bot.standing() != Standing::Active;
        if matches!(step, Step::Send(_) | Step::Trigger) {
            assert!(!stopped, "{step:?}");
        }
        let ended_here = |row: &Row| matches!(row, Row::TurnEnd(_));
        assert!(ends || rows.iter().filter(|row| ended_here(row)).count() == 0 || cancels(step));
        if let (true, Some(thread)) = (ends, thread_in(&rows)) {
            // The thread shows the turn that ended, as something that the owner has not seen.
            let running = self.thread.running().unwrap();
            let end = rows.iter().find_map(|row| match row {
                Row::TurnEnd(end) => Some(end),
                _ => None,
            });
            let stopped = self.stopped_at().is_some_and(|at| running.since <= at);
            let is_declined = matches!(step, Step::Declined(_));
            let is_open = self.thread.is_open();
            let returns = is_declined && is_open && running.tries == 0;
            let returns = returns && !running.cancelling && !stopped;
            if let Some(end) = end.filter(|end| returns && end.ending == Ending::Superseded) {
                let newer = |queued: &Queued| queued.root == queued.turn;
                assert!(*thread.origin() == Origin::Routine && thread.queue().iter().any(newer));
                assert_eq!(end.turn, running.turn);
            } else if let Some(end) = end {
                assert!(!returns, "{step:?}");
                let last = thread.last().unwrap();
                assert_eq!((&last.turn, &end.turn), (&running.turn, &running.turn));
                assert_eq!(
                    (&last.ending, last.at, last.seen),
                    (&end.ending, end.at, false)
                );
                let reset = match (&running.session, step) {
                    (Plan::Fresh { reset }, _) => *reset,
                    (Plan::Resume { .. }, _) => None,
                };
                assert_eq!(last.reset, reset, "{step:?}");
            } else {
                assert!(returns, "{step:?}");
                // It is the first of its lane again, and starts in the context of now.
                let mut lane = thread.queue().iter().filter(|it| it.lane == running.lane);
                let back = lane.next().unwrap();
                assert_eq!((&back.turn, back.tries), (&running.turn, 1));
                next.old.remove(&running.turn);
            }
        }
        let result = |world: &Self| {
            let last = world.thread.last();
            last.map(|last| (last.turn.clone(), last.ending.clone()))
        };
        let before = result(self);
        for row in rows {
            match row {
                Row::Bot(bot) => next.bot = bot,
                Row::Thread(thread) => next.thread = thread,
                Row::Turn(turn) => {
                    // A message joins no turn that the stop ends.
                    let queue = self.thread.queue();
                    let joined = queue.iter().find(|queued| queued.turn == turn.id);
                    let ends = |since| self.stopped_at().is_some_and(|at| since <= at);
                    assert!(!joined.is_some_and(|it| ends(it.since)), "{step:?}");
                    assert!(!self.ends.contains_key(&turn.id), "{step:?}");
                    next.turns.insert(turn.id.clone(), turn);
                }
                Row::TurnEnd(end) => {
                    let was_claimed = self.thread.running().is_some_and(|running| {
                        running.turn == end.turn && running.claimed_at.is_some()
                    });
                    assert_eq!(end.claimed, was_claimed, "{step:?} {end:?}");
                    let json = serde_json::to_value(&end).unwrap();
                    assert_eq!(
                        json.get("claimed").and_then(serde_json::Value::as_bool),
                        was_claimed.then_some(true)
                    );
                    assert_eq!(serde_json::from_value::<TurnEnd>(json).unwrap(), end);
                    assert_eq!(next.ends.insert(end.turn.clone(), end), None, "{step:?}");
                }
                Row::Root(root) => {
                    next.roots.insert(root.id().clone(), root);
                }
                Row::Slots(slots) => {
                    let row = next.slots.iter_mut().find(|row| row.of() == slots.of());
                    *row.unwrap() = slots;
                }
                Row::WorkingState(ws) if matches!(step, Step::Clear) => {
                    assert_eq!(ws.state, None);
                }
                row => panic!("{step:?} {row:?}"),
            }
        }
        for effect in effects {
            match effect {
                Effect::StartRun { run, session, .. } => {
                    let session = match session {
                        Plan::Fresh { .. } => None,
                        Plan::Resume { session } => Some(session),
                    };
                    let old = session.as_ref().map(|it| self.old_sessions.contains(it));
                    assert_ne!(old, Some(true), "{step:?}");
                    next.runs += 1;
                    assert!(!stopped, "{step:?}");
                    // Nothing from before a stop starts.
                    let since = match self.thread.running() {
                        Some(running) => running.since,
                        None => self.thread.next().unwrap().since,
                    };
                    assert!(self.stopped_at().is_none_or(|at| since > at), "{step:?}");
                    assert_eq!(next.working.replace((run, session)), None, "{step:?}");
                }
                Effect::CancelRun { run } => {
                    assert_eq!(self.working.as_ref().map(|(run, _)| run), Some(&run));
                    assert!(!self.thread.running().unwrap().cancelling);
                }
                Effect::WithdrawWork { bot } => {
                    assert_eq!(&bot, self.bot.id());
                    assert_ne!(next.bot.standing(), Standing::Active);
                }
                Effect::Release { device, session } => {
                    let session = (device, session);
                    assert!(next.sessions.remove(&session), "{step:?} {session:?}");
                }
                Effect::RetryBlocked { root } => {
                    // The time of this run does not count, because it reports none.
                    let running = self.thread.running().unwrap();
                    assert_eq!(running.root, root);
                    assert!(running.claimed_at.is_some(), "{step:?}");
                }
                Effect::StopAction { .. } => panic!("{step:?}"),
            }
        }
        // What never ran has no result, so it hides none.
        assert!(ends || result(&next) == before, "{step:?}");
        next
    }

    fn check(&self) {
        let queue = self.thread.queue();
        assert!(queue.is_sorted_by_key(|queued| queued.lane), "{self:?}");
        assert!(self.thread.is_open() || queue.is_empty(), "{self:?}");
        // Each turn waits, runs or has ended.
        let running = self.thread.running();
        let mut turns: Vec<&TurnId> = queue.iter().map(|queued| &queued.turn).collect();
        turns.extend(running.map(|running| &running.turn));
        turns.extend(self.ends.keys());
        turns.sort();
        assert_eq!(turns, self.turns.keys().collect::<Vec<_>>(), "{self:?}");
        assert_eq!(
            running.map(|running| &running.run),
            self.working.as_ref().map(|(run, _)| run),
            "{self:?}"
        );
        for turn in self.turns.values() {
            let old = self.old.contains(&turn.id);
            assert_eq!(
                self.thread.remembers(&turn.id, turn.ordinal),
                !old,
                "{self:?}"
            );
        }
        // A thread holds its slots exactly as long as it runs.
        let holder = if self.thread.is_main() {
            Holder::Main(self.thread.id().clone())
        } else {
            Holder::Thread(self.thread.id().clone())
        };
        let holds = |slots: &Slots| slots.holders().contains(&holder);
        let [workers, devices @ ..] = &self.slots;
        for device in devices {
            let runs = |run: &Running| *device.of() == SlotsOf::Device(run.device.clone());
            assert_eq!(holds(device), running.is_some_and(runs), "{self:?}");
        }
        assert_eq!(holds(workers), running.is_some() && !self.thread.is_main());
        // A run counts for its root from the time when a device took it.
        for (id, root) in &self.roots {
            let claimed = running.filter(|running| running.root == *id);
            let claimed = claimed.and_then(|running| running.claimed_at);
            let works = claimed.map_or(0, |at| NOW + 2 - at);
            assert_eq!(root.spent(NOW + 2).ms, works, "{self:?}");
        }
        // Each session that a device keeps has one holder, so it is released once.
        let row = serde_json::to_value(&self.thread).unwrap();
        let slot = &row["state"]["session"];
        let idle = slot["session"].as_str().map(|session| {
            let device = installation(slot["device"].as_str().unwrap());
            (device, session.to_owned())
        });
        let resumed = self.working.as_ref().and_then(|(_, session)| {
            let device = running.unwrap().device.clone();
            Some((device, session.clone()?))
        });
        assert!(idle.is_none() || running.is_none(), "{self:?}");
        let held: BTreeSet<_> = idle.into_iter().chain(resumed).collect();
        assert_eq!(held, self.sessions, "{self:?}");
        // What an earlier run reports late changes nothing.
        if let Some(root) = self.roots.values().next() {
            let run = RunId::new("old").unwrap();
            let end = Command::End {
                bot: &self.bot,
                thread: &self.thread,
                root,
                workers: &self.slots[0],
                device: &self.slots[1],
                run: run.clone(),
                turn: self.turns.values().next().unwrap(),
                owner: &owner(),
                rules: &[],
                reach: &NOTHING,
                report: Report::Ended {
                    outcome: Outcome::Cancelled,
                    session: Some("old".into()),
                    used: None,
                    memory_changed: Vec::new(),
                },
            };
            let claimed = Command::Claimed {
                thread: &self.thread,
                root,
                run,
            };
            for command in [end, claimed] {
                assert_eq!(decide(command, NOW), Ok(Decision::Unchanged(Reply::Done)));
            }
        }
        // A routine runs its newest occurrence only, and a turn that waits for the owner takes no
        // more messages.
        let events = queue
            .iter()
            .filter(|queued| queued.lane == Lane::Background);
        assert!(*self.thread.origin() != Origin::Routine || events.count() <= 1);
        let blocked = |queued: &Queued| queued.block.is_some() && queued.joins_until.is_some();
        assert!(!queue.iter().any(blocked), "{self:?}");
        // Messages join only while something else keeps the thread busy.
        if let Some(joinable) = self.thread.joinable(self.now()) {
            let waits = |queued: &Queued| queued.block.is_none() && queued.turn != *joinable;
            assert!(running.is_some() || queue.iter().any(waits), "{self:?}");
        }
        assert_eq!(serde_json::from_value::<Thread>(row).unwrap(), self.thread);
    }
}

#[derive(Clone, Debug)]
enum Step {
    Standing(Standing),
    Withdraw,
    Send(bool),
    Trigger,
    /// With this opening, on the device with these slots.
    Start(&'static str, usize),
    Claimed,
    Block,
    /// The device did not start the run, and lost its session or not.
    Declined(bool),
    Succeed(bool),
    Fail,
    Stopped,
    Cancel(TurnId),
    Clear,
    Close,
    CloseIdle,
    Reopen,
    View(TurnId),
    Review(TurnId, Choice),
}

/// Whether a repeated step finds nothing to do. The others create something each time.
fn settles(step: &Step) -> bool {
    match step {
        Step::Standing(_)
        | Step::Withdraw
        | Step::Block
        | Step::Claimed
        | Step::Cancel(_)
        | Step::Clear
        | Step::Close
        | Step::Reopen
        | Step::View(_) => true,
        Step::Send(_)
        | Step::Trigger
        | Step::Start(..)
        | Step::Declined(_)
        | Step::Succeed(_)
        | Step::Fail
        | Step::Stopped
        | Step::CloseIdle
        | Step::Review(..) => false,
    }
}

/// Whether a step can end turns that never ran.
fn cancels(step: &Step) -> bool {
    match step {
        Step::Withdraw
        | Step::Trigger
        | Step::Start(..)
        | Step::Cancel(_)
        | Step::Close
        | Step::CloseIdle
        | Step::Review(_, Choice::Close) => true,
        Step::Standing(_)
        | Step::Send(_)
        | Step::Block
        | Step::Claimed
        | Step::Declined(_)
        | Step::Succeed(_)
        | Step::Fail
        | Step::Stopped
        | Step::Clear
        | Step::Reopen
        | Step::View(_)
        | Step::Review(..) => false,
    }
}

fn walk(start: World, bounds: Bounds) -> BTreeSet<&'static str> {
    let mut seen = HashSet::from([start.clone()]);
    let mut open = vec![start];
    let mut statuses = BTreeSet::new();
    while let Some(world) = open.pop() {
        world.check();
        statuses.insert(match world.thread.status(&Live::default()) {
            Status::Resolved { .. } => "resolved",
            Status::NeedsYou(_) => "needs you",
            Status::Working { .. } => "working",
            Status::Acting { .. } => "acting",
            Status::Waiting { .. } => "waiting",
            Status::ReadyForReview { .. } => "ready for review",
            Status::Idle(_) => "idle",
        });
        for (now, step) in world.steps(bounds) {
            let result = world.decide(&step, now);
            if let Step::Cancel(id) = &step {
                let running = world.thread.running().filter(|r| r.turn == *id);
                let settled = world.ends.get(id);
                let pending = running.is_some_and(|r| r.cancelling);
                let decision = result.as_ref().unwrap();
                let unchanged = matches!(decision, Decision::Unchanged(_));
                assert_eq!(unchanged, pending || settled.is_some());
                let (Decision::Commit { reply, .. } | Decision::Unchanged(reply)) = decision;
                let Reply::Cancel(receipt) = reply else {
                    panic!("{reply:?}")
                };
                assert_eq!(&receipt.turn_id, id);
                match &receipt.result {
                    CancelOutcome::Cancelled => assert!(!unchanged),
                    CancelOutcome::CancelPending => assert!(pending),
                    CancelOutcome::AlreadySettled { conclusion } => {
                        let expected = match &settled.unwrap().ending {
                            Ending::Cancelled => "cancelled",
                            Ending::Succeeded { .. } => "succeeded",
                            Ending::Superseded => "superseded",
                            Ending::Failed {
                                failure: Failure::Declined,
                            } => "declined",
                            Ending::Failed {
                                failure: Failure::Expired,
                            } => "expired",
                            Ending::Failed { .. } => "failed",
                        };
                        assert_eq!(conclusion, expected);
                    }
                }
            }
            let Ok(decision) = result else { continue };
            let next = world.after(&step, decision);
            if settles(&step) {
                let again = next.decide(&step, now);
                let quiet = matches!(again, Ok(Decision::Unchanged(_)) | Err(_));
                assert!(quiet || matches!(step, Step::Block), "{step:?} {world:?}");
            }
            if seen.insert(next.clone()) {
                open.push(next);
            }
        }
    }
    statuses
}

const EVERY_STATUS: [&str; 6] = [
    "idle",
    "needs you",
    "ready for review",
    "resolved",
    "waiting",
    "working",
];

/// Each walk is a test of its own, so that they run side by side.
fn walk_thread(routine: bool, turns: usize, runs: usize) {
    let (bot, _) = new_bot();
    let thread = new_thread(&bot, routine);
    let statuses = walk(World::new(bot, thread), Bounds { turns, runs });
    assert_eq!(statuses, BTreeSet::from(EVERY_STATUS));
}

/// Three runs reach a session that is lost after it was resumed.
#[test]
fn every_state_after_a_few_runs_keeps_the_rules() {
    walk_thread(false, 2, 3);
}

/// Three turns reach every order in the queue.
#[test]
fn every_state_of_a_queue_keeps_the_rules() {
    walk_thread(false, 3, 1);
}

#[test]
fn every_state_of_a_routine_keeps_the_rules() {
    walk_thread(true, 2, 2);
}

#[test]
fn every_state_of_the_main_thread_keeps_the_rules() {
    let (bot, main) = new_bot();
    let bounds = Bounds { turns: 2, runs: 2 };
    let statuses = walk(World::new(bot, main), bounds);
    let of_main = ["idle", "needs you", "waiting", "working"];
    assert_eq!(statuses, BTreeSet::from(of_main));
}

#[test]
fn the_main_thread_starts_anew_after_a_clear() {
    let (bot, main) = new_bot();
    let mut world = World::new(bot.clone(), main);
    let nothing = world.decide(&Step::Clear, NOW);
    assert_eq!(nothing, Ok(Decision::Unchanged(Reply::Done)));
    let first = [
        Step::Send(false),
        Step::Start("1", 1),
        Step::Succeed(true),
        Step::Send(false),
        Step::Clear,
        Step::Start("1", 1),
    ];
    for step in first {
        let decision = world.decide(&step, NOW).unwrap();
        if matches!(step, Step::Clear) {
            let (_, effects, _) = rows(decision.clone());
            assert!(matches!(effects[..], [Effect::Release { .. }]));
        }
        world = world.after(&step, decision);
    }
    let reset = Some(Reset::Cleared);
    let running = world.thread.running().unwrap();
    assert_eq!(running.session, Plan::Fresh { reset });
    // The message that waited belongs to the new context.
    assert!(!world.thread.remembers(&turn("t0"), 1));
    assert!(world.thread.remembers(&turn("t1"), 2));

    let world = World::new(bot.clone(), new_thread(&bot, false));
    assert_eq!(world.decide(&Step::Clear, NOW), Err(Refusal::OnlyMain));
}

#[test]
fn only_the_verified_owner_is_heard_directly_or_by_admitted_mention() {
    let person = |id: &str| Sender::Person(PersonId::new(id).unwrap());
    let ours = Sender::Ourselves {
        delivery: "d".into(),
    };
    for (sender, alone, in_group) in [
        (person("owner"), Ok(()), Err(Unheard::InGroup)),
        (
            Sender::Addressed(owner()),
            Err(Unheard::NotTheOwner),
            Ok(()),
        ),
        (
            Sender::Addressed(PersonId::new("other").unwrap()),
            Err(Unheard::NotTheOwner),
            Err(Unheard::NotTheOwner),
        ),
        (
            person("other"),
            Err(Unheard::NotTheOwner),
            Err(Unheard::InGroup),
        ),
        (
            Sender::OtherBot,
            Err(Unheard::FromBot),
            Err(Unheard::InGroup),
        ),
        (ours, Err(Unheard::FromBot), Err(Unheard::InGroup)),
        (
            Sender::NotVerified,
            Err(Unheard::NotVerified),
            Err(Unheard::NotVerified),
        ),
    ] {
        assert_eq!(hear(&sender, false, &owner()), alone, "{sender:?}");
        assert_eq!(hear(&sender, true, &owner()), in_group, "{sender:?}");
    }
}

#[test]
fn a_conversation_keeps_the_latest_strangers_for_thirty_days() {
    let message = |number: usize| Received {
        key: number.to_string(),
        thread: ThreadId::new("main").unwrap(),
        platform: "chat".into(),
        message: number.to_string(),
        at: number as u64,
        became: messaging::Became::Unheard(Unheard::NotVerified),
    };
    let mut row = Strangers::none(ThreadId::new("main").unwrap());
    assert_eq!(row.forget_at(), None);
    for number in 0..Strangers::MAX + 2 {
        row = row.with(message(number), number as u64);
        assert_eq!(row.with(message(number), number as u64), row, "twice");
        assert_eq!(row.messages().last(), Some(&message(number)));
        assert_eq!(row.messages().len(), (number + 1).min(Strangers::MAX));
    }
    let at = row.forget_at().unwrap();
    assert_eq!(at, 2 + Strangers::KEPT_MS);
    assert_eq!(row.recent(at - 1), row);
    assert_eq!(row.recent(at).messages().len(), Strangers::MAX - 1);
}

/// Everything that can happen to a message on its way out, from every state that it can reach.
#[test]
fn every_state_of_a_delivery_keeps_the_rules() {
    const LIMIT: u64 = 15_000;
    let platform = |again| Failed::Platform {
        code: "code".into(),
        words: "words".into(),
        again,
    };
    let ends = [
        Ok(Some("m".to_owned())),
        Ok(None),
        Err(platform(None)),
        Err(platform(Some(0))),
        Err(platform(Some(60_000))),
        Err(platform(Some(60_001))),
        Err(Failed::NotThere),
        Err(Failed::NoRoute(NoRoute::TooLate)),
        Err(Failed::NoRoute(NoRoute::SwitchedOff)),
    ];
    let (_, turn) = send(&world(), "a", "text", NOW);
    let content = Content::Answer {
        text: "text".into(),
    };
    let reply = (Route::Reply("in".into()), "chat".to_owned());
    let push = (Route::Push("allowed".into()), "chat".to_owned());
    let bot = BotId::new("bot").unwrap();
    let first = Delivery::new("d".into(), &turn, bot, content, reply, NOW);
    let mut seen = HashSet::new();
    let mut met = BTreeSet::new();
    // With the number of its attempts, and whether the owner sent it again.
    let mut open = VecDeque::from([(first, NOW, 0, false, 0)]);
    while let Some((row, now, tries, is_replaced, depth)) = open.pop_front() {
        if depth == 12 || !seen.insert((row.clone(), now)) {
            continue;
        }
        assert!(tries <= 3);
        let is_sending = !row.is_settled() && row.waits_until().is_none();
        let mut after = Vec::new();
        let mut then = |row, now, tries, is_replaced| {
            after.push((row, now, tries, is_replaced, depth + 1));
        };
        if is_sending && row.shown(now) == Shown::OnItsWay {
            then(row.clone(), now + LIMIT, tries, is_replaced);
        }
        if let Some(at) = row.waits_until().filter(|at| *at > now) {
            assert!(!row.is_due(now));
            then(row.clone(), at, tries, is_replaced);
        }
        if row.is_due(now) {
            assert!(!is_replaced, "the new one is on its way");
            let sending = row.sending(now + LIMIT);
            assert!(!sending.is_due(u64::MAX), "nobody else sends it");
            then(sending, now, tries + 1, is_replaced);
            for why in [NoRoute::TooLate, NoRoute::SwitchedOff] {
                let refused = row.refused(why);
                assert!(refused.is_settled());
                then(refused, now, tries, is_replaced);
            }
        }
        for attempt in 0..=4 {
            let counts = is_sending && attempt == tries;
            let is_new = counts && row.shown(now) == Shown::OnItsWay;
            let unclear = row.unclear(attempt, now);
            assert_eq!(unclear.is_some(), is_new);
            if let Some(unclear) = unclear {
                assert_eq!(unclear.shown(now), Shown::Unknown);
                then(unclear, now, tries, is_replaced);
            }
            for end in &ends {
                let next = row.ended(attempt, end.clone(), now);
                let Some(next) = next else {
                    assert!(!counts || (is_replaced && end.is_err()), "{row:?} {end:?}");
                    continue;
                };
                assert!(counts, "{row:?} {end:?}");
                assert_eq!(next.shown(now) == Shown::Arrived, end.is_ok());
                if let Some(at) = next.waits_until() {
                    // Only what certainly did not arrive goes out again, and later each time.
                    assert!(end.is_err() && tries < 3);
                    let pause = at - now;
                    assert!((1_000 << (tries - 1)..=60_000).contains(&pause));
                    met.insert("tried again");
                }
                then(next, now, tries, is_replaced);
            }
        }
        if let Some(echoed) = row.echoed("echo") {
            assert!(tries > 0, "it never went out");
            assert_eq!(echoed.message(), Some("echo"));
            assert!(row.message().is_none() && echoed.echoed("other").is_none());
            then(echoed, now, tries, is_replaced);
        }
        let is_lost = matches!(row.shown(now), Shown::Refused(_) | Shown::Unknown);
        let again = row.again("new".into(), push.clone(), now);
        assert_eq!(again.is_some(), is_lost && !is_replaced);
        if let Some((old, new)) = again {
            assert!(new.is_due(now) && new.again.as_ref() == Some(&row.id));
            assert_eq!(old.shown(now), row.shown(now));
            assert!(!old.is_open(), "it needs its way no more");
            then(old, now, tries, true);
            met.insert("sent again");
        }
        let instead = row.instead("push".into(), push.clone(), now);
        let is_too_late = row.shown(now) == Shown::Refused(&Refused::TooLate);
        assert_eq!(instead.is_some(), is_too_late && !is_replaced);
        if let Some((old, new)) = instead {
            assert!(new.is_due(now) && new.again.is_none());
            assert_eq!(old.shown(now), row.shown(now));
            assert!(!old.is_open() && !old.can_be_replaced(now));
            assert!(old.instead("push".into(), push.clone(), now).is_none());
            then(old, now, tries, true);
            met.insert("replaced by push");
        }
        if row.is_settled() {
            assert!(!row.is_open());
            met.insert("settled");
        }
        open.extend(after);
    }
    assert_eq!(
        met,
        BTreeSet::from(["replaced by push", "sent again", "settled", "tried again"])
    );
}

/// Everything that can happen to a routine, from every state that it can reach.
#[test]
fn every_state_of_the_plan_of_a_routine_keeps_the_rules() {
    const MINUTE: u64 = 60_000;
    const DAY: u64 = 24 * 60 * MINUTE;
    // 1 January 2026, 0:00 in UTC.
    let begin = 1_767_225_600_000;
    let daily = |hour: u8| -> Schedule {
        let schedule = json!({"minute": 0, "hour": hour, "tz": "UTC"});
        serde_json::from_value(schedule).unwrap()
    };
    let prompt = |text: &str| Prompt::new(text).unwrap();
    let change = |schedule, prompt| Edit::Change { schedule, prompt };
    let edits = [
        change(Some(daily(18)), None),
        change(None, Some(prompt("Other"))),
        change(None, None),
        Edit::Pause,
        Edit::Resume,
        Edit::End,
    ];
    let authorities = [Authority::Outside, Authority::Bot, Authority::Owner];
    let (id, bot) = (
        ThreadId::new("routine").unwrap(),
        BotId::new("bot").unwrap(),
    );
    let first = |authority| {
        let (id, bot) = (id.clone(), bot.clone());
        Routine::new(
            id,
            bot,
            daily(9),
            prompt("Report"),
            authority,
            WorkClass::Maintenance,
            begin,
        )
    };
    let mut seen = HashSet::new();
    let mut met = BTreeSet::new();
    // The shortest way to a state comes first.
    let mut open: VecDeque<_> = authorities.map(|by| (first(by), begin, 0)).into();
    while let Some((routine, now, depth)) = open.pop_front() {
        if !seen.insert((routine.clone(), now)) || depth == 4 {
            continue;
        }
        let is_active = routine.lifecycle == Lifecycle::Active;
        // Only an active one has a time, and it always has one.
        assert_eq!(routine.next.is_some(), is_active, "{routine:?}");
        // No time comes twice.
        if let (Some(next), Some(last)) = (routine.next, &routine.last) {
            assert!(next > last.planned, "{routine:?}");
        }
        let mut after = Vec::new();
        for ms in [MINUTE, DAY / 2, DAY, 8 * DAY] {
            after.push((routine.clone(), now + ms));
        }
        // The next one to look is another Host, whose clock is slow.
        after.push((routine.clone(), now - MINUTE));
        if let Some(next) = routine.next {
            after.push((routine.clone(), next.max(now)));
            after.push((routine.clone(), (next + MINUTE).max(now)));
        }
        for (edit, by) in edits
            .iter()
            .flat_map(|edit| authorities.map(|by| (edit, by)))
        {
            let next = match routine.edited(edit, by, now) {
                Ok(next) => next,
                Err(why) => {
                    assert_eq!(why, Refusal::RoutineEnded);
                    assert!(routine.lifecycle == Lifecycle::Ended && *edit != Edit::End);
                    met.insert("refused edit");
                    continue;
                }
            };
            assert_eq!(next.edited(edit, by, now).as_ref(), Ok(&next), "twice");
            let is_lost = next.next != routine.next && routine.come(now).is_some();
            if is_lost {
                let last = next.last.as_ref().unwrap();
                assert!(last.planned <= now && matches!(last.became, Became::Nothing { .. }));
                met.insert("changed too late");
            } else {
                assert_eq!(next.last, routine.last);
            }
            // Nobody gives the words of somebody else more weight, or his own words that of others.
            let has_new_words =
                (&next.schedule, &next.prompt) != (&routine.schedule, &routine.prompt);
            let most = if has_new_words { by } else { Authority::Owner };
            assert_eq!(next.authority, routine.authority.min(most));
            let lifecycle = match edit {
                Edit::Change { .. } => routine.lifecycle,
                Edit::Pause => Lifecycle::Paused,
                Edit::Resume => Lifecycle::Active,
                Edit::End => Lifecycle::Ended,
            };
            assert_eq!(next.lifecycle, lifecycle);
            if *edit == Edit::Resume && routine.lifecycle == Lifecycle::Paused {
                // What it missed is over.
                assert!(next.next.unwrap() > now);
                met.insert("resumed");
            }
            after.push((next, now));
        }
        let Some(come) = routine.come(now) else {
            assert!(routine.next.is_none_or(|at| at > now));
            open.extend(after.into_iter().map(|(next, now)| (next, now, depth + 1)));
            continue;
        };
        assert!(is_active && routine.next.unwrap() <= now);
        let passed = match come {
            Come::TooOld => unreachable!("a daily one always has a time in the last 7 days"),
            Come::Start(start) => {
                assert!((now - 7 * DAY..=now).contains(&start.planned));
                assert!(
                    routine.schedule.next(start.planned).unwrap() > now,
                    "the latest"
                );
                assert_eq!(start.is_late, now - start.planned > MINUTE);
                met.insert(if start.is_late { "late" } else { "in time" });
                // No time starts twice.
                let last = routine.last.as_ref();
                assert!(last.is_none_or(|last| last.planned < start.planned));
                let turn = Became::Turn {
                    turn: turn("turn"),
                    is_late: start.is_late,
                };
                let started = routine.passed(Some((start, turn)), now);
                let paused = routine.refused(start, Refusal::BotSuspended, now);
                assert_eq!(paused.lifecycle, Lifecycle::Active);
                let archived = routine.refused(start, Refusal::BotArchived, now);
                assert_eq!(archived.lifecycle, Lifecycle::Ended);
                for next in [&started, &paused, &archived] {
                    assert_eq!(next.last.as_ref().unwrap().planned, start.planned);
                    assert!(next.come(now).is_none());
                }
                [started, paused, archived]
            }
        };
        after.extend(passed.map(|next| (next, now)));
        open.extend(after.into_iter().map(|(next, now)| (next, now, depth + 1)));
    }
    let all = [
        "changed too late",
        "in time",
        "late",
        "refused edit",
        "resumed",
    ];
    assert_eq!(met, BTreeSet::from(all));
}

/// A date of the year is too old after a week, and then nothing starts.
#[test]
fn a_time_that_was_missed_long_ago_starts_nothing() {
    let day = 24 * 60 * 60 * 1000;
    let schedule = json!({"minute": 0, "hour": 0, "dayOfMonth": 2, "month": 1, "tz": "UTC"});
    let schedule: Schedule = serde_json::from_value(schedule).unwrap();
    let (id, bot) = (ThreadId::new("r").unwrap(), BotId::new("bot").unwrap());
    let prompt = Prompt::new("Report").unwrap();
    let begin = 1_767_225_600_000;
    let routine = Routine::new(
        id,
        bot,
        schedule,
        prompt,
        Authority::Owner,
        WorkClass::Maintenance,
        begin,
    );
    let at = routine.next.unwrap();
    assert_eq!(at, begin + day);
    assert!(matches!(routine.come(at + 7 * day), Some(Come::Start(_))));
    let now = at + 7 * day + 1;
    assert_eq!(routine.come(now), Some(Come::TooOld));
    let next = routine.passed(None, now);
    assert_eq!((next.next, next.last), (Some(at + 365 * day), None));
}

fn send(world: &World, new: &str, text: &str, now: u64) -> (Thread, Turn) {
    let mut message = message(new);
    message.text = text.into();
    let command = Command::Send {
        bot: &world.bot,
        thread: &world.thread,
        joinable: world.thread.joinable(now).map(|turn| &world.turns[turn]),
        new: turn(new),
        sender: "owner".into(),
        audience: Audience::DirectOwner,
        message,
        coalesce: None,
    };
    let (rows, _, _) = rows(decide(command, now).unwrap());
    let turn = rows.iter().find_map(|row| match row {
        Row::Turn(turn) => Some(turn.clone()),
        _ => None,
    });
    (thread_in(&rows).unwrap().clone(), turn.unwrap())
}

fn world() -> World {
    let (bot, _) = new_bot();
    let thread = new_thread(&bot, false);
    World::new(bot, thread)
}

#[test]
fn a_session_continues_only_with_the_same_setup() {
    let first = setup("1");
    let mut changed = [(); 7].map(|()| first.clone());
    changed[1].provider = "other".into();
    changed[2].brain = "other".into();
    changed[3].account = Account::Named("other".into());
    changed[4].opening = "other".into();
    changed[5].can_resume = false;
    let reasons = [
        None,
        Some(Reset::Retarget),
        Some(Reset::BrainChanged),
        Some(Reset::AccountChanged),
        Some(Reset::OpeningChanged),
        Some(Reset::BrainChanged),
        // The same setup on the other device.
        Some(Reset::DeviceChanged),
    ];
    for (setup, reset) in changed.into_iter().zip(reasons) {
        let on = usize::from(reset == Some(Reset::DeviceChanged)) + 1;
        let mut world = world();
        for step in [
            Step::Send(false),
            Step::Start("1", 1),
            Step::Succeed(true),
            Step::Send(false),
        ] {
            let decision = world.decide(&step, NOW).unwrap();
            world = world.after(&step, decision);
        }
        let command = Command::Start {
            bot: &world.bot,
            thread: &world.thread,
            root: &world.roots[&world.thread.next().unwrap().root],
            turn: turn("t1"),
            run: RunId::new("second").unwrap(),
            setup,
            replaces: None,
            room: room(&world.slots[0], &world.slots[on], DEVICE_LIMIT),
            limits: &Limits::DEFAULT,
        };
        let (rows, effects, _) = rows(decide(command, NOW).unwrap());
        let plan = thread_in(&rows).unwrap().running().unwrap().session.clone();
        let session = "s1".to_owned();
        match reset {
            None => assert_eq!(plan, Plan::Resume { session }),
            Some(_) => {
                assert_eq!(plan, Plan::Fresh { reset });
                let device = installation("device");
                assert_eq!(effects[0], Effect::Release { device, session });
            }
        }
    }
}

/// Starts the only turn of the thread `id`.
fn start(id: &str, slots: &[Slots; 3], limit: usize, limits: &Limits) -> Result<Decision, Refusal> {
    let mut world = world();
    let mut row = serde_json::to_value(&world.thread).unwrap();
    row["id"] = id.into();
    world.thread = serde_json::from_value(row).unwrap();
    let decision = world.decide(&Step::Send(false), NOW).unwrap();
    world = world.after(&Step::Send(false), decision);
    let command = Command::Start {
        bot: &world.bot,
        thread: &world.thread,
        root: &world.roots[&turn("t0")],
        turn: turn("t0"),
        run: RunId::new("run").unwrap(),
        setup: setup("1"),
        replaces: None,
        room: room(&slots[0], &slots[1], limit),
        limits,
    };
    decide(command, NOW)
}

#[test]
fn a_thread_waits_for_a_slot_and_for_its_budget() {
    let others: Vec<String> = (0..WORKERS_PER_BOT).map(|n| format!("w{n}")).collect();
    let others: Vec<&str> = others.iter().map(String::as_str).collect();
    let full_bot = slots(&others, &others);
    let refused = start("a", &full_bot, DEVICE_LIMIT, &Limits::DEFAULT);
    assert_eq!(refused, Err(Refusal::NoSlot(Full::Bot)));
    // The last slot of a device belongs to main threads. A run of the product takes one like any
    // other, and gives it back.
    let [workers, device, _] = slots(&[], &others);
    let run = RunId::new("product").unwrap();
    let limit = others.len() + 1;
    assert_eq!(device.take(run.clone(), limit), None);
    let taken = device.take(run.clone(), limit + 1).unwrap();
    assert_eq!(taken.holders().len(), limit);
    assert_eq!(room(&workers, &taken, limit).full(true), Some(Full::Device));
    assert_eq!(taken.free(run), device);
    assert_eq!(
        room(&workers, &device, limit).full(false),
        Some(Full::Device)
    );
    assert_eq!(room(&workers, &device, limit).full(true), None);
    // Whoever needs the home for itself waits for another run there, in every thread.
    let busy = Room {
        home_taken: true,
        ..room(&workers, &device, DEVICE_LIMIT)
    };
    assert_eq!(
        (busy.full(true), busy.full(false)),
        (Some(Full::Home), Some(Full::Home))
    );
    let none = Limits {
        ms: None,
        tokens: Some(0),
    };
    let decision = start("a", &slots(&[], &[]), DEVICE_LIMIT, &none).unwrap();
    let (rows, effects, _) = rows(decision);
    let blocked = Status::NeedsYou(Need::Blocked {
        turn: turn("t0"),
        block: Block::BudgetExhausted,
    });
    assert_eq!(thread_in(&rows).unwrap().status(&Live::default()), blocked);
    assert!(effects.is_empty());
}

/// Runs the next turn. A device takes it at `NOW`, and it ends at `now` with this usage.
fn a_turn(world: World, used: Option<Usage>, now: u64) -> (World, Vec<Effect>) {
    let mut world = world;
    for step in [Step::Start("1", 1), Step::Claimed] {
        let decision = world.decide(&step, NOW).unwrap();
        world = world.after(&step, decision);
    }
    let running = world.thread.running().unwrap();
    let command = Command::End {
        bot: &world.bot,
        thread: &world.thread,
        root: &world.roots[&running.root],
        workers: &world.slots[0],
        device: &world.slots[1],
        run: running.run.clone(),
        turn: &world.turns[&running.turn],
        owner: &owner(),
        rules: &[],
        reach: &NOTHING,
        report: Report::Ended {
            outcome: Outcome::Cancelled,
            session: None,
            used,
            memory_changed: Vec::new(),
        },
    };
    let decision = decide(command, now).unwrap();
    let (_, effects, _) = rows(decision.clone());
    (world.after(&Step::Stopped, decision), effects)
}

#[test]
fn a_run_costs_what_it_reports_or_the_time_since_a_device_took_it() {
    let usage = |ms| Some(Usage { ms, tokens: 3 });
    let retry = vec![Effect::RetryBlocked { root: turn("t0") }];
    for (used, spent, effects) in [
        (usage(None), (50, 3), Vec::new()),
        (usage(Some(60)), (60, 3), Vec::new()),
        // The root has more room than it seemed to have while the run worked.
        (usage(Some(20)), (20, 3), retry.clone()),
        (None, (0, 0), retry),
    ] {
        let mut world = world();
        let decision = world.decide(&Step::Send(false), NOW).unwrap();
        world = world.after(&Step::Send(false), decision);
        let (world, said) = a_turn(world, used, NOW + 50);
        let root = world.roots[&turn("t0")].spent(NOW + 100);
        assert_eq!((root.ms, root.tokens), spent);
        assert_eq!(said, effects);
    }
}

#[test]
fn a_blocked_turn_waits_for_a_slot_once_its_budget_is_raised() {
    let mut world = world();
    let decision = world.decide(&Step::Send(false), NOW).unwrap();
    world = world.after(&Step::Send(false), decision);
    let none = Limits {
        ms: None,
        tokens: Some(0),
    };
    let start = |world: &World, limits: &Limits, device_limit| {
        let command = Command::Start {
            bot: &world.bot,
            thread: &world.thread,
            root: &world.roots[&turn("t0")],
            turn: turn("t0"),
            run: RunId::new("run").unwrap(),
            setup: setup("1"),
            replaces: None,
            room: room(&world.slots[0], &world.slots[1], device_limit),
            limits,
        };
        decide(command, NOW)
    };
    let exhausted = start(&world, &none, DEVICE_LIMIT).unwrap();
    world = world.after(&Step::Block, exhausted);
    // The limit is raised, but the slots of the device are taken.
    let set = Command::SetLimits {
        root: &world.roots[&turn("t0")],
        limits: Limits::DEFAULT,
    };
    let (_, effects, _) = rows(decide(set, NOW).unwrap());
    assert_eq!(effects, [Effect::RetryBlocked { root: turn("t0") }]);
    let full = start(&world, &Limits::DEFAULT, 1).unwrap();
    world = world.after(&Step::Block, full);
    assert_eq!(world.thread.next().unwrap().block, None);
    let again = start(&world, &Limits::DEFAULT, 1);
    assert_eq!(again, Err(Refusal::NoSlot(Full::Device)));
}

/// Its budget can be raised while the other turn has the first place, and nobody tells it again.
#[test]
fn a_blocked_turn_is_tried_when_it_is_next_again() {
    let overtaken = [Step::Trigger, Step::Block, Step::Send(false)];
    let block = |steps: &[Step]| {
        let world = played(&[&overtaken, steps].concat());
        let next = world.thread.next().unwrap().clone();
        assert_eq!(next.turn, turn("t0"));
        next.block
    };
    assert_eq!(block(&[Step::Start("1", 1), Step::Succeed(false)]), None);
    assert_eq!(block(&[Step::Cancel(turn("t1"))]), None);
    let world = played(&[&overtaken[..], &[Step::Cancel(turn("t0"))]].concat());
    assert_eq!(world.thread.next().unwrap().turn, turn("t1"));
}

#[test]
fn a_turn_whose_run_did_not_start_runs_once_more() {
    let first = [Step::Send(false), Step::Start("1", 1), Step::Succeed(true)];
    let again = [Step::Send(false), Step::Start("1", 1)];
    let plan = |lost: bool| {
        let then = [Step::Declined(lost), Step::Start("1", 1)];
        let world = played(&[&first[..], &again, &then].concat());
        let running = world.thread.running().unwrap().clone();
        assert_eq!((running.turn, running.tries), (turn("t1"), 1));
        let ended = world.after(
            &Step::Declined(lost),
            world.decide(&Step::Declined(lost), NOW).unwrap(),
        );
        let failed = Ending::Failed {
            failure: Failure::Declined,
        };
        assert_eq!(ended.ends[&turn("t1")].ending, failed);
        running.session
    };
    let reset = Some(Reset::ResumeFailed);
    assert_eq!(plan(true), Plan::Fresh { reset });
    assert!(matches!(plan(false), Plan::Resume { .. }));
    // What the owner says goes before work that nobody waits for, also when that ran first.
    let steps = [Step::Trigger, Step::Start("1", 1), Step::Send(false)];
    let world = played(&[&steps[..], &[Step::Declined(false)]].concat());
    let order: Vec<_> = world.thread.queue().iter().map(|it| &it.turn).collect();
    assert_eq!(order, [&turn("t1"), &turn("t0")]);
}

#[test]
fn a_session_that_its_device_lost_is_not_asked_for_again() {
    let mut world = world();
    for step in [
        Step::Send(false),
        Step::Start("1", 1),
        Step::Succeed(true),
        Step::Send(false),
        Step::Start("1", 1),
        Step::Cancel(turn("t1")),
        Step::Declined(true),
        Step::Send(false),
        Step::Start("1", 1),
    ] {
        let decision = world.decide(&step, NOW).unwrap();
        world = world.after(&step, decision);
    }
    let reset = Some(Reset::ResumeFailed);
    let plan = &world.thread.running().unwrap().session;
    assert_eq!(*plan, Plan::Fresh { reset });
}

#[test]
fn the_main_reservation_is_consumed_in_any_start_order() {
    let ids = ["w0", "w1", "w2"];
    for before in 0..=ids.len() {
        let (bot, main) = new_bot();
        let mut world = World::new(bot, main);
        world.slots = slots(&[], &ids[..before]);
        for step in [Step::Send(false), Step::Start("1", 1)] {
            let decision = world.decide(&step, NOW).unwrap();
            world = world.after(&step, decision);
        }
        let [workers, device, _] = &world.slots;
        let mut device = device.clone();
        for filled in before + 1..=4 {
            let room = room(workers, &device, 4);
            let full = (filled == 4).then_some(Full::Device);
            assert_eq!(room.full(true), full);
            assert_eq!(room.full(false), full);
            let run = RunId::new(format!("product-{filled}")).unwrap();
            let taken = device.take(run, 4);
            if filled == 4 {
                assert!(taken.is_none());
            } else {
                device = taken.unwrap();
            }
        }
    }
}

#[test]
fn two_threads_cannot_both_take_the_last_slot() {
    let device = ["w0", "w1"];
    // One slot for workers is left on the device in the first case, and of the Bot in the second.
    let bot: Vec<String> = (1..WORKERS_PER_BOT).map(|n| format!("w{n}")).collect();
    let bot: Vec<&str> = bot.iter().map(String::as_str).collect();
    for (before, limit, last) in [
        (slots(&[], &device), 4, Full::Device),
        (slots(&bot, &bot), DEVICE_LIMIT, Full::Bot),
    ] {
        let written = |thread: &str| -> Vec<Slots> {
            let decision = start(thread, &before, limit, &Limits::DEFAULT).unwrap();
            let slots = rows(decision).0.into_iter().filter_map(|row| match row {
                Row::Slots(slots) => Some(slots),
                _ => None,
            });
            slots.collect()
        };
        // Both decide on the same rows and both write them, so a store that checks the revision
        // of what it writes takes one of the two commits.
        let (first, second) = (written("a"), written("b"));
        let of = |rows: &[Slots]| rows.iter().map(|row| row.of().clone()).collect::<Vec<_>>();
        assert_eq!(of(&first), of(&second));
        assert_eq!(first.len(), 2);
        // The other one decides again with the rows of the first.
        let [_, _, other] = slots(&[], &[]);
        let after = [first[1].clone(), first[0].clone(), other];
        let again = start("b", &after, limit, &Limits::DEFAULT);
        assert_eq!(again, Err(Refusal::NoSlot(last)));
    }
}

#[test]
fn a_full_queue_refuses_more_work() {
    let mut world = world();
    for place in 0..QUEUE_MAX {
        world.thread = send(&world, &format!("t{place}"), "text", NOW).0;
    }
    let command = Command::Trigger {
        bot: &world.bot,
        thread: &world.thread,
        new: turn("one more"),
        request: "event".into(),
        authority: Authority::Bot,
        audience: Audience::DirectOwner,
        work_class: WorkClass::Maintenance,
    };
    assert_eq!(decide(command, NOW), Err(Refusal::QueueFull));
}

#[test]
fn a_repeated_request_gets_the_first_reply() {
    let world = world();
    let ask = |digest, receipt| {
        let request = Request {
            key: "key",
            digest,
            receipt,
        };
        let command = Command::Trigger {
            bot: &world.bot,
            thread: &world.thread,
            new: turn("new"),
            request: "event".into(),
            authority: Authority::Bot,
            audience: Audience::DirectOwner,
            work_class: WorkClass::Maintenance,
        };
        decide_once(request, command, NOW)
    };
    let (rows, _, reply) = rows(ask("digest", None).unwrap());
    assert_eq!(reply, Reply::Turn(turn("new")));
    let Some(Row::Receipt(receipt)) = rows.last() else {
        panic!("{rows:?}")
    };
    assert_eq!(ask("digest", Some(receipt)), Ok(Decision::Unchanged(reply)));
    assert_eq!(ask("other", Some(receipt)), Err(Refusal::RequestReused));
    let of_another = Receipt {
        key: "another".into(),
        ..receipt.clone()
    };
    assert_eq!(ask("digest", Some(&of_another)), Err(Refusal::WrongRow));
}

#[test]
fn rows_that_do_not_belong_together_are_refused() {
    let steps = [Step::Send(false), Step::Start("1", 1)];
    let (waits, works) = (played(&steps[..1]), played(&steps));
    let bot: Bot = serde_json::from_value(
        serde_json::json!({ "id": "other", "main": "main", "standing": "active", "mode": "auto" }),
    )
    .unwrap();
    let other_root = {
        let mut row = serde_json::to_value(&waits.roots[&turn("t0")]).unwrap();
        row["id"] = "other".into();
        serde_json::from_value::<Root>(row).unwrap()
    };
    let trigger = |bot| Command::Trigger {
        bot,
        thread: &waits.thread,
        new: turn("new"),
        request: "event".into(),
        authority: Authority::Bot,
        audience: Audience::DirectOwner,
        work_class: WorkClass::Maintenance,
    };
    let start = |root, workers, device| Command::Start {
        bot: &waits.bot,
        thread: &waits.thread,
        root,
        turn: turn("t0"),
        run: RunId::new("run").unwrap(),
        setup: setup("1"),
        replaces: None,
        room: room(workers, device, DEVICE_LIMIT),
        limits: &Limits::DEFAULT,
    };
    let person = owner();
    let end = |root, workers, device| Command::End {
        bot: &works.bot,
        thread: &works.thread,
        root,
        workers,
        device,
        run: works.thread.running().unwrap().run.clone(),
        turn: &works.turns[&turn("t0")],
        owner: &person,
        rules: &[],
        reach: &NOTHING,
        report: Report::Ended {
            outcome: Outcome::Cancelled,
            session: None,
            used: None,
            memory_changed: Vec::new(),
        },
    };
    let root = &waits.roots[&turn("t0")];
    let [workers, device, other] = &works.slots;
    for command in [
        trigger(&bot),
        start(&other_root, workers, device),
        start(root, device, device),
        start(root, workers, workers),
        end(&other_root, workers, device),
        end(root, device, device),
        end(root, workers, other),
        Command::Claimed {
            thread: &works.thread,
            root: &other_root,
            run: works.thread.running().unwrap().run.clone(),
        },
    ] {
        let said = format!("{command:?}");
        assert_eq!(decide(command, NOW), Err(Refusal::WrongRow), "{said}");
    }
    // The queue changed since the Host prepared the offer for a turn of the same root.
    let mut late = start(root, workers, device);
    if let Command::Start { turn: offered, .. } = &mut late {
        *offered = turn("t1");
    }
    assert_eq!(decide(late, NOW), Err(Refusal::NothingToStart));
}

/// A thread of the owner after these steps, each at `NOW`.
fn played(steps: &[Step]) -> World {
    steps.iter().fold(world(), |world, step| {
        let decision = world.decide(step, NOW).unwrap();
        world.after(step, decision)
    })
}

#[test]
fn a_thread_keeps_its_session_unless_a_turn_makes_a_better_one() {
    let first = || [Step::Send(false), Step::Start("1", 1)];
    let resume = |session: &str| Plan::Resume {
        session: session.into(),
    };
    for (between, plan) in [
        (vec![Step::Succeed(true)], resume("s1")),
        // A first run that fails leaves nothing to continue.
        (vec![Step::Fail], Plan::Fresh { reset: None }),
        (
            vec![Step::Succeed(true), Step::Close, Step::Reopen],
            Plan::Fresh {
                reset: Some(Reset::Reopen),
            },
        ),
        // Later runs that fail, or that say nothing about a session, keep the one that worked.
        (
            [vec![Step::Succeed(true)], first().into(), vec![Step::Fail]].concat(),
            resume("s1"),
        ),
        (
            [
                vec![Step::Succeed(true)],
                first().into(),
                vec![Step::Succeed(false)],
            ]
            .concat(),
            resume("s1"),
        ),
    ] {
        let world = played(&[first().into(), between.clone(), first().into()].concat());
        assert_eq!(world.thread.running().unwrap().session, plan, "{between:?}");
        assert_eq!(world.thread.provider(), Some("provider"));
        assert_eq!(world.thread.account(), Some(&Account::Default));
    }
}

#[test]
fn a_bot_that_stops_ends_all_its_work() {
    let offered = [Step::Send(false), Step::Start("1", 1), Step::Send(false)];
    let stop = Step::Standing(Standing::Suspended);
    // A device can take the run before the stop or after it.
    for more in [
        vec![stop.clone()],
        vec![Step::Claimed, stop.clone()],
        vec![stop, Step::Claimed],
    ] {
        let world = played(&[&offered[..], &more, &[Step::Withdraw]].concat());
        assert!(world.thread.queue().is_empty());
        assert_eq!(world.ends.len(), 1);
        assert!(world.thread.running().unwrap().cancelling);
        let ended = world.after(&Step::Stopped, world.decide(&Step::Stopped, NOW).unwrap());
        assert_eq!(ended.thread.last().unwrap().ending, Ending::Cancelled);
        let open = Command::OpenThread {
            bot: &world.bot,
            id: ThreadId::new("new").unwrap(),
            routine: false,
            title: Title::new("New").unwrap(),
            provider: None,
            availability: ProviderAvailability::Available,
        };
        assert_eq!(decide(open, NOW), Err(Refusal::BotSuspended));
        for step in [Step::Send(false), Step::Trigger] {
            assert_eq!(world.decide(&step, NOW), Err(Refusal::BotSuspended));
        }
    }
    let archived = played(&[Step::Standing(Standing::Archived)]);
    let back = archived.decide(&Step::Standing(Standing::Active), NOW);
    assert_eq!(back, Err(Refusal::BotArchived));
}

/// Another Host stopped the Bot, and its clock is ahead.
#[test]
fn a_host_whose_clock_is_behind_loses_no_work_after_a_stop() {
    let standing = [Standing::Suspended, Standing::Active].map(Step::Standing);
    let mut world = played(&standing);
    for step in [Step::Send(false), Step::Start("1", 1), Step::Trigger] {
        world = world.after(&step, world.decide(&step, NOW - 5).unwrap());
    }
    for now in [NOW - 5, NOW + 5] {
        let left = world.decide(&Step::Withdraw, now);
        assert_eq!(left, Ok(Decision::Unchanged(Reply::Done)));
    }
}

#[test]
fn a_status_shows_what_matters_most() {
    // A turn that waits for the owner, and one of the owner that went ahead of it.
    let steps = [
        Step::Trigger,
        Step::Block,
        Step::Send(false),
        Step::Start("1", 1),
    ];
    let quota = || QuotaNow::Exhausted(Quota::default());
    let live = |approval: bool, quota: QuotaNow| Live {
        approval: approval.then(|| "tool".into()),
        quota,
        full: Some(Full::Bot),
        next_run_at: Some(9),
    };
    let blocked = || {
        Status::NeedsYou(Need::Blocked {
            turn: turn("t0"),
            block: Block::NoOffer {
                reason: "no model".into(),
            },
        })
    };
    let approval = Status::NeedsYou(Need::Approval {
        approval: "tool".into(),
    });
    let full = played(&steps);
    assert_eq!(full.thread.status(&live(true, quota())), approval);
    assert_eq!(full.thread.status(&live(false, quota())), blocked());
    let works = played(&steps[2..]);
    let exhausted = Status::NeedsYou(Need::Quota(Quota::default()));
    assert_eq!(works.thread.status(&live(false, quota())), exhausted);
    let working = Status::Working { turn: turn("t0") };
    let unread = || live(false, QuotaNow::Unread);
    assert_eq!(works.thread.status(&unread()), working);
    let waiting = Status::Waiting {
        turn: turn("t0"),
        full: Some(Full::Bot),
    };
    assert_eq!(played(&steps[2..3]).thread.status(&unread()), waiting);
    let done = played(&[&steps[2..], &[Step::Succeed(false)]].concat());
    let ready = Status::ReadyForReview { turn: turn("t0") };
    assert_eq!(done.thread.status(&unread()), ready);
    let idle = Status::Idle(Idle::Scheduled { next_run_at: 9 });
    assert_eq!(world().thread.status(&unread()), idle);
}

#[test]
fn a_result_is_reviewed_after_three_days_and_an_idle_thread_closes_after_seven() {
    let live = Live::default();
    let run = [Step::Send(false), Step::Start("1", 1), Step::Succeed(false)];
    let mut world = played(&run);
    let due = NOW + REVIEW_AFTER_MS;
    let review = |due| {
        Some(Review {
            result: turn("t0"),
            due,
        })
    };
    let choose = |choice| Step::Review(turn("t0"), choice);
    assert_eq!(world.thread.review(&live), review(Some(due)));
    assert_eq!(world.thread.closes_at(&live), None);
    let early = world.decide(&choose(Choice::Later), due - 1);
    assert_eq!(early, Err(Refusal::NotForReview));
    let mut play = |step: Step, now: u64| {
        let decision = world.decide(&step, now).unwrap();
        world = world.after(&step, decision);
        world.clone()
    };
    let later = play(choose(Choice::Later), due);
    assert_eq!(later.thread.review(&live), review(Some(due + LATER_MS)));
    let parked = play(choose(Choice::Park), due + LATER_MS);
    assert_eq!(parked.thread.review(&live), review(None));
    assert_eq!(parked.thread.closes_at(&live), None);
    let resumed = play(choose(Choice::Resume), due + LATER_MS);
    assert_eq!(resumed.thread.review(&live), review(Some(due)));
    let seen = play(Step::View(turn("t0")), due + LATER_MS);
    let closes = due + LATER_MS + AUTO_CLOSE_MS;
    assert_eq!(seen.thread.closes_at(&live), Some(closes));
    let early = seen.decide(&Step::CloseIdle, closes - 1);
    assert_eq!(early, Err(Refusal::NotDue));
    assert!(!play(Step::CloseIdle, closes).thread.is_open());
}

#[test]
fn a_store_finds_a_thread_that_failed_for_its_quota() {
    let world = played(&[Step::Send(false), Step::Start("1", 1)]);
    let running = world.thread.running().unwrap();
    let command = Command::End {
        bot: &world.bot,
        thread: &world.thread,
        root: &world.roots[&running.root],
        workers: &world.slots[0],
        device: &world.slots[1],
        run: running.run.clone(),
        turn: &world.turns[&running.turn],
        owner: &owner(),
        rules: &[],
        reach: &NOTHING,
        report: Report::Ended {
            outcome: Outcome::Failed(Failure::Quota(Quota::default())),
            session: None,
            used: None,
            memory_changed: Vec::new(),
        },
    };
    let (rows, _, _) = rows(decide(command, NOW).unwrap());
    let thread = thread_in(&rows).unwrap();
    assert_eq!(thread.closes_at(&Live::default()), None);
    assert_eq!(thread.may_close_at(), Some(NOW + AUTO_CLOSE_MS));
}

#[test]
fn the_owner_sets_the_limits_of_a_root() {
    let ms = |ms| Limits {
        ms: NonZeroU64::new(ms),
        tokens: None,
    };
    let tokens = |tokens| Limits {
        ms: None,
        tokens: Some(tokens),
    };
    let mut row = serde_json::to_value(&played(&[Step::Send(false)]).roots[&turn("t0")]).unwrap();
    row["spent"] = serde_json::json!({ "ms": 10, "tokens": 10 });
    let root: Root = serde_json::from_value(row).unwrap();
    for (own, default, exhausted) in [
        (Limits::default(), Limits::default(), false),
        (Limits::default(), ms(10), true),
        (Limits::default(), tokens(10), true),
        (Limits::default(), ms(11), false),
        // The owner's word counts for its axis only.
        (ms(11), ms(10), false),
        (ms(10), ms(11), true),
        (tokens(11), tokens(10), false),
        (tokens(11), ms(10), true),
    ] {
        let set = Command::SetLimits {
            root: &root,
            limits: own,
        };
        let (rows, _, _) = rows(decide(set, NOW).unwrap());
        let [Row::Root(set)] = rows.as_slice() else {
            panic!("{rows:?}")
        };
        assert_eq!(
            set.exhausted(&default, NOW),
            exhausted,
            "{own:?} {default:?}"
        );
        assert_eq!(set.spent(NOW), root.spent(NOW));
    }
}

#[test]
fn messages_that_do_not_fit_get_a_turn_of_their_own() {
    let world = played(&[Step::Send(false), Step::Start("1", 1), Step::Send(true)]);
    let with = |images: usize| Message {
        images: vec!["image".into(); images],
        ..message("m")
    };
    let long = Message {
        text: "x".repeat(1025),
        ..message("m")
    };
    let quoting = |text: &str, bytes| Message {
        text: text.into(),
        quoted: vec!["x".repeat(bytes)],
        ..message("m")
    };
    let most = Coalesce::MAX_IMAGES;
    for (sender, message, joins) in [
        ("owner", with(most), true),
        ("owner", with(most + 1), false),
        ("somebody", with(0), false),
        ("owner", long, false),
        ("owner", quoting("What is this?", 9), true),
        ("owner", quoting("What is this?", 1025), false),
        // It asks for nothing, so it does not come into a turn that may do everything.
        ("owner", quoting("", 9), false),
    ] {
        let command = Command::Send {
            bot: &world.bot,
            thread: &world.thread,
            joinable: world.thread.joinable(NOW).map(|turn| &world.turns[turn]),
            new: turn("new"),
            sender: sender.into(),
            audience: Audience::DirectOwner,
            message,
            coalesce: Some(&coalesce()),
        };
        let (_, _, reply) = rows(decide(command, NOW).unwrap());
        let turn = turn(if joins { "t1" } else { "new" });
        assert_eq!(reply, Reply::Turn(turn));
    }
}

#[test]
fn open_thread_checks_standing_before_provider_availability_and_keeps_no_receipt_on_refusal() {
    let (active, _) = new_bot();
    let suspended = match decide(
        Command::SetStanding {
            bot: &active,
            standing: Standing::Suspended,
        },
        NOW,
    )
    .unwrap()
    {
        Decision::Commit { rows, .. } => rows
            .into_iter()
            .find_map(|row| {
                if let Row::Bot(bot) = row {
                    Some(bot)
                } else {
                    None
                }
            })
            .unwrap(),
        Decision::Unchanged(_) => panic!("expected commit"),
    };

    let open = |bot, routine, provider: Option<&str>, availability| Command::OpenThread {
        bot,
        id: ThreadId::new("t-open").unwrap(),
        routine,
        title: Title::new("Work").unwrap(),
        provider: provider.map(str::to_owned),
        availability,
    };

    // Bot standing is checked before provider availability.
    for availability in [
        ProviderAvailability::ToolAuthorizationUnsupported,
        ProviderAvailability::Unavailable,
    ] {
        assert_eq!(
            decide(open(&suspended, false, Some("fast"), availability), NOW),
            Err(Refusal::BotSuspended)
        );
    }

    // Routine threads and unbound threads bypass named-provider availability checks.
    assert!(
        decide(
            open(
                &active,
                true,
                Some("fast"),
                ProviderAvailability::ToolAuthorizationUnsupported
            ),
            NOW
        )
        .is_ok()
    );
    assert!(
        decide(
            open(&active, false, None, ProviderAvailability::Unavailable),
            NOW
        )
        .is_ok()
    );

    // Refused named open leaves no receipt so the same request succeeds once available.
    let request = Request {
        key: "open-key",
        digest: "open-digest",
        receipt: None,
    };
    assert_eq!(
        decide_once(
            request,
            open(
                &active,
                false,
                Some("fast"),
                ProviderAvailability::ToolAuthorizationUnsupported
            ),
            NOW
        ),
        Err(Refusal::ToolAuthorizationUnsupported)
    );
    assert_eq!(
        decide_once(
            request,
            open(
                &active,
                false,
                Some("fast"),
                ProviderAvailability::Unavailable
            ),
            NOW
        ),
        Err(Refusal::ProviderUnavailable)
    );
    let Decision::Commit { rows, reply, .. } = decide_once(
        request,
        open(
            &active,
            false,
            Some("fast"),
            ProviderAvailability::Available,
        ),
        NOW,
    )
    .unwrap() else {
        panic!("expected commit");
    };
    assert_eq!(reply, Reply::Thread(ThreadId::new("t-open").unwrap()));
    assert!(rows.iter().any(|row| matches!(row, Row::Receipt(_))));
}

#[test]
fn turn_end_records_whether_a_cancelled_turn_was_claimed() {
    let find_end = |decision: Decision| {
        let (rows, _, _) = rows(decision);
        rows.into_iter()
            .find_map(|row| match row {
                Row::TurnEnd(end) => Some(end),
                _ => None,
            })
            .expect("expected TurnEnd row")
    };

    // Queued turn cancelled before Start.
    let queued = played(&[Step::Send(false)]);
    let end = find_end(queued.decide(&Step::Cancel(turn("t0")), NOW).unwrap());
    assert_eq!(end.ending, Ending::Cancelled);
    assert!(!end.claimed);

    // Offered (Start) turn ended as Cancelled before Claimed.
    let offered = played(&[Step::Send(false), Step::Start("1", 1)]);
    let end = find_end(offered.decide(&Step::Stopped, NOW).unwrap());
    assert_eq!(end.ending, Ending::Cancelled);
    assert!(!end.claimed);

    // Claimed (Start -> Claimed) turn ended as Cancelled.
    let claimed = played(&[Step::Send(false), Step::Start("1", 1), Step::Claimed]);
    let end = find_end(claimed.decide(&Step::Stopped, NOW).unwrap());
    assert_eq!(end.ending, Ending::Cancelled);
    assert!(end.claimed);

    // Legacy serialized TurnEnd rows omit "claimed" and default to false.
    let legacy: TurnEnd = serde_json::from_value(json!({
        "turn": "t0",
        "at": NOW,
        "ending": { "ending": "cancelled" },
        "refused": []
    }))
    .unwrap();
    assert!(!legacy.claimed);
    assert_eq!(legacy.ending, Ending::Cancelled);
}
