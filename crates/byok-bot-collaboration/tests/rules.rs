//! Walks every state that a thread can reach with a few turns, runs and messages, and checks what
//! must hold in each of them. A second group of tests covers limits that the walk leaves out.
#![allow(clippy::unwrap_used)]

use byok_bot_collaboration::rules::*;
use byok_bot_collaboration::{BotId, ThreadId, TurnId};
use byok_kernel::{InstallationId, RunId};
use std::collections::{BTreeMap, BTreeSet, HashSet};

const NOW: u64 = 1_000;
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
    ends: BTreeMap<TurnId, Ending>,
    roots: BTreeMap<TurnId, Root>,
    /// Of the Bot, of its device and of another device.
    slots: [Slots; 3],
    runs: usize,
    messages: usize,
    /// The run that works, with the session that it continues.
    working: Option<(RunId, Option<String>)>,
    /// Sessions that each device keeps.
    sessions: BTreeSet<(InstallationId, String)>,
}

fn turn(id: &str) -> TurnId {
    TurnId::new(id).unwrap()
}

fn setup(opening: &str) -> Setup {
    Setup {
        provider: "provider".into(),
        runtime: "runtime".into(),
        account: None,
        opening: opening.into(),
    }
}

fn message(id: &str) -> Message {
    Message {
        id: id.into(),
        text: "text".into(),
        images: Vec::new(),
        received_at: NOW,
    }
}

fn coalesce() -> Coalesce {
    Coalesce::new(10_000, 2, 1024, 32_768).unwrap()
}

const DEVICE_LIMIT: usize = 16;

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
        row["threads"] = serde_json::to_value(threads(ids)).unwrap();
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
        Row::Bot(_)
        | Row::Turn(_)
        | Row::TurnEnd(_)
        | Row::Root(_)
        | Row::Slots(_)
        | Row::Receipt(_) => None,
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
    };
    thread_in(&rows(decide(command, NOW).unwrap()).0)
        .unwrap()
        .clone()
}

impl World {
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
        }
    }

    /// Everything that can happen now, with the time at which it happens.
    fn steps(&self, bounds: Bounds) -> Vec<(u64, Step)> {
        let mut steps = vec![
            (NOW, Step::Close),
            (NOW + AUTO_CLOSE_MS, Step::CloseIdle),
            (NOW, Step::Reopen),
            (NOW, Step::Block),
        ];
        let standings = [Standing::Active, Standing::Suspended, Standing::Archived];
        steps.extend(standings.map(|standing| (NOW, Step::Standing(standing))));
        if self.turns.len() < bounds.turns {
            steps.push((NOW, Step::Trigger));
        }
        if self.turns.len() < bounds.turns && self.messages < MAX_MESSAGES {
            steps.push((NOW, Step::Send(false)));
            steps.push((NOW, Step::Send(true)));
        }
        if self.runs < bounds.runs {
            steps.push((NOW, Step::Start("1", 1)));
            steps.push((NOW, Step::Start("2", 1)));
            steps.push((NOW, Step::Start("1", 2)));
        }
        steps.extend(
            self.turns
                .keys()
                .map(|turn| (NOW, Step::Cancel(turn.clone()))),
        );
        steps.extend(
            self.turns
                .keys()
                .map(|turn| (NOW, Step::View(turn.clone()))),
        );
        if let Some(last) = self.thread.last() {
            for choice in [Choice::Close, Choice::Park, Choice::Later, Choice::Resume] {
                let review = Step::Review(last.turn.clone(), choice);
                steps.push((NOW + REVIEW_AFTER_MS, review));
            }
        }
        if self.working.is_some() {
            steps.push((NOW, Step::Claimed));
            steps.push((NOW, Step::Lost));
            steps.push((NOW, Step::Succeed(true)));
            steps.push((NOW, Step::Succeed(false)));
            steps.push((NOW, Step::Fail));
            steps.push((NOW, Step::Stopped));
        }
        steps
    }

    fn decide(&self, step: &Step, now: u64) -> Result<Decision, Refusal> {
        let (bot, thread) = (&self.bot, &self.thread);
        let new = turn(&format!("t{}", self.turns.len()));
        let retry = RunId::new(format!("r{}", self.runs)).unwrap();
        let live = Live::default();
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
                report,
            }
        };
        let ended = |outcome: Outcome| {
            report(Report::Ended {
                outcome,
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
                message: message(&format!("m{}", self.messages)),
                coalesce: joins.then_some(&coalesce),
            },
            Step::Trigger => Command::Trigger {
                bot,
                thread,
                new,
                request: "event".into(),
                authority: Authority::Bot,
            },
            Step::Start(opening, device) => {
                let next = thread.next().ok_or(Refusal::NothingToStart)?;
                Command::Start {
                    bot,
                    thread,
                    root: &self.roots[&next.root],
                    run: retry,
                    setup: setup(opening),
                    workers: &self.slots[0],
                    device: &self.slots[*device],
                    device_limit: DEVICE_LIMIT,
                    limits: &Limits::DEFAULT,
                }
            }
            Step::Claimed => Command::Claimed {
                thread,
                root: &self.roots[&thread.running().unwrap().root],
                run: self.working.as_ref().unwrap().0.clone(),
            },
            Step::Block => Command::Block {
                thread,
                turn: thread.next().ok_or(Refusal::NothingToStart)?.turn.clone(),
                reason: "no model".into(),
            },
            Step::Lost => report(Report::SessionLost { retry }),
            Step::Succeed(keeps) => ended(Outcome::Succeeded {
                note: None,
                session: keeps.then(|| format!("s{}", self.runs)),
            }),
            Step::Fail => ended(Outcome::Failed(Failure::NotRun)),
            Step::Stopped => ended(Outcome::Cancelled),
            Step::Cancel(turn) => Command::CancelTurn {
                thread,
                turn: turn.clone(),
            },
            Step::Close => Command::CloseThread {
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
        if let Step::Succeed(true) = step {
            let device = self.thread.running().unwrap().device.clone();
            next.sessions.insert((device, format!("s{}", self.runs)));
        }
        if matches!(step, Step::Send(_)) && !rows.is_empty() {
            next.messages += 1;
        }
        let ends = matches!(
            step,
            Step::Succeed(_) | Step::Fail | Step::Stopped | Step::Lost
        );
        if ends {
            next.working = None;
        }
        for row in rows {
            match row {
                Row::Bot(bot) => next.bot = bot,
                Row::Thread(thread) => next.thread = thread,
                Row::Turn(turn) => {
                    assert!(!self.ends.contains_key(&turn.id), "{step:?}");
                    next.turns.insert(turn.id.clone(), turn);
                }
                Row::TurnEnd(end) => {
                    assert_eq!(next.ends.insert(end.turn, end.ending), None, "{step:?}");
                }
                Row::Root(root) => {
                    next.roots.insert(root.id().clone(), root);
                }
                Row::Slots(slots) => {
                    let row = next.slots.iter_mut().find(|row| row.of() == slots.of());
                    *row.unwrap() = slots;
                }
                Row::Receipt(_) => panic!("only `decide_once` writes receipts"),
            }
        }
        for effect in effects {
            match effect {
                Effect::StartRun { run, session, .. } => {
                    let session = match session {
                        Plan::Fresh { .. } => None,
                        Plan::Resume { session } => Some(session),
                    };
                    next.runs += 1;
                    assert_eq!(next.working.replace((run, session)), None, "{step:?}");
                }
                Effect::CancelRun { run } => {
                    assert_eq!(self.working.as_ref().map(|(run, _)| run), Some(&run));
                    assert!(!self.thread.running().unwrap().cancelling);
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
            }
        }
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
        // A thread holds its slots exactly as long as it runs.
        let holds = |slots: &Slots| slots.threads().contains(self.thread.id());
        let [workers, devices @ ..] = &self.slots;
        for device in devices {
            let runs = |run: &Running| *device.of() == SlotsOf::Device(run.device.clone());
            assert_eq!(holds(device), running.is_some_and(runs), "{self:?}");
        }
        assert_eq!(holds(workers), running.is_some() && !self.thread.is_main());
        // A run counts for its root from the time when a device took it.
        for (id, root) in &self.roots {
            let works =
                running.is_some_and(|running| running.root == *id && running.claimed_at.is_some());
            assert_eq!(root.spent(NOW + 1).ms, u64::from(works), "{self:?}");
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
        // Messages join only while something else keeps the thread busy.
        if let Some(joinable) = self.thread.joinable(NOW) {
            let waits = |queued: &Queued| queued.block.is_none() && queued.turn != *joinable;
            assert!(running.is_some() || queue.iter().any(waits), "{self:?}");
        }
        assert_eq!(serde_json::from_value::<Thread>(row).unwrap(), self.thread);
    }
}

#[derive(Clone, Debug)]
enum Step {
    Standing(Standing),
    Send(bool),
    Trigger,
    /// With this opening, on the device with these slots.
    Start(&'static str, usize),
    Claimed,
    Block,
    Lost,
    Succeed(bool),
    Fail,
    Stopped,
    Cancel(TurnId),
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
        | Step::Block
        | Step::Claimed
        | Step::Cancel(_)
        | Step::Close
        | Step::Reopen
        | Step::View(_) => true,
        Step::Send(_)
        | Step::Trigger
        | Step::Start(..)
        | Step::Lost
        | Step::Succeed(_)
        | Step::Fail
        | Step::Stopped
        | Step::CloseIdle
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
            Status::Waiting { .. } => "waiting",
            Status::ReadyForReview { .. } => "ready for review",
            Status::Idle(_) => "idle",
        });
        for (now, step) in world.steps(bounds) {
            let Ok(decision) = world.decide(&step, now) else {
                continue;
            };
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

#[test]
fn every_reachable_state_of_a_thread_keeps_the_rules() {
    let (bot, main) = new_bot();
    let owner = new_thread(&bot, false);
    let routine = new_thread(&bot, true);
    let all = [
        "idle",
        "needs you",
        "ready for review",
        "resolved",
        "waiting",
        "working",
    ];
    let walked = |thread: &Thread, turns, runs| {
        let world = World::new(bot.clone(), thread.clone());
        walk(world, Bounds { turns, runs })
    };
    // Three runs reach a session that is lost after it was resumed. Three turns reach every order
    // in the queue.
    assert_eq!(walked(&owner, 2, 3), BTreeSet::from(all));
    assert_eq!(walked(&owner, 3, 1), BTreeSet::from(all));
    assert_eq!(walked(&routine, 2, 2), BTreeSet::from(all));
    let of_main = ["idle", "needs you", "waiting", "working"];
    assert_eq!(walked(&main, 2, 2), BTreeSet::from(of_main));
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
        message,
        coalesce: None,
    };
    let (rows, _, _) = rows(decide(command, now).unwrap());
    let turn = rows.iter().find_map(|row| match row {
        Row::Turn(turn) => Some(turn.clone()),
        Row::Bot(_)
        | Row::Thread(_)
        | Row::TurnEnd(_)
        | Row::Root(_)
        | Row::Slots(_)
        | Row::Receipt(_) => None,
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
    let mut changed = [(); 6].map(|()| first.clone());
    changed[1].provider = "other".into();
    changed[2].runtime = "other".into();
    changed[3].account = Some("other".into());
    changed[4].opening = "other".into();
    let reasons = [
        None,
        Some(Reset::Retarget),
        Some(Reset::RuntimeChanged),
        Some(Reset::AccountChanged),
        Some(Reset::OpeningChanged),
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
            run: RunId::new("second").unwrap(),
            setup,
            workers: &world.slots[0],
            device: &world.slots[on],
            device_limit: DEVICE_LIMIT,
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
        run: RunId::new("run").unwrap(),
        setup: setup("1"),
        workers: &slots[0],
        device: &slots[1],
        device_limit: limit,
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
    // The last slot of a device belongs to main threads.
    let [workers, device, _] = slots(&[], &others);
    assert_eq!(
        full(false, &workers, &device, others.len() + 1),
        Some(Full::Device)
    );
    assert_eq!(full(true, &workers, &device, others.len() + 1), None);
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
        report: Report::Ended {
            outcome: Outcome::Cancelled,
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
            run: RunId::new("run").unwrap(),
            setup: setup("1"),
            workers: &world.slots[0],
            device: &world.slots[1],
            device_limit,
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
        Step::Lost,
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
                Row::Bot(_)
                | Row::Thread(_)
                | Row::Turn(_)
                | Row::TurnEnd(_)
                | Row::Root(_)
                | Row::Receipt(_) => None,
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
}

#[test]
fn rows_that_do_not_belong_together_are_refused() {
    let world = world();
    let bot: Bot =
        serde_json::from_value(serde_json::json!({ "id": "other", "standing": "active" })).unwrap();
    let command = Command::Trigger {
        bot: &bot,
        thread: &world.thread,
        new: turn("new"),
        request: "event".into(),
        authority: Authority::Bot,
    };
    assert_eq!(decide(command, NOW), Err(Refusal::WrongRow));
}
