//! Walks every state that a few turns of a Bot can reach when they open threads, hand out work and
//! go on by themselves, and checks that nothing gets more authority or another budget on the way.
#![allow(clippy::unwrap_used, clippy::wildcard_enum_match_arm)]

use byok_bot_collaboration::rules::*;
use byok_bot_collaboration::{BotId, PersonId, ThreadId, TurnId};
use byok_host::schedule::Schedule;
use byok_kernel::{InstallationId, RunId};
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet, HashSet};

const NOW: u64 = 1_000;

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct World {
    bot: Bot,
    threads: BTreeMap<ThreadId, Thread>,
    turns: BTreeMap<TurnId, Turn>,
    ended: BTreeSet<TurnId>,
    roots: BTreeMap<TurnId, Root>,
    /// Results that the main thread has to hear of.
    owed: BTreeSet<TurnId>,
}

#[derive(Clone, Debug)]
enum Step {
    /// The owner writes to this thread.
    Say(ThreadId),
    /// A schedule that the owner made, or something from outside.
    Event(Authority),
    Mode(Mode),
    Stop,
    Close(ThreadId),
    Run(ThreadId),
    End(ThreadId, Vec<Deed>),
    /// The main thread hears what other threads did for this root.
    Report(TurnId),
    /// The owner stops a turn of this thread.
    Cancel(ThreadId, TurnId),
    /// The device stopped the turn that the owner cancelled.
    Stopped(ThreadId),
    Block(ThreadId),
    /// The next turn starts, but its root has no budget.
    Exhausted(ThreadId),
}

const NOTHING_LEFT: Limits = Limits {
    tokens: Some(0),
    ..Limits::DEFAULT
};

fn turn(id: &str) -> TurnId {
    TurnId::new(id).unwrap()
}

fn main_id() -> ThreadId {
    ThreadId::new("main").unwrap()
}

fn title(text: &str) -> Title {
    Title::new(text).unwrap()
}

/// A routine that the owner made.
fn planned() -> Routine {
    let schedule = json!({"minute": 0, "hour": 9, "tz": "UTC"});
    let schedule: Schedule = serde_json::from_value(schedule).unwrap();
    let (id, bot) = (
        ThreadId::new("planned").unwrap(),
        BotId::new("bot").unwrap(),
    );
    let prompt = Prompt::new("Report").unwrap();
    Routine::new(
        id,
        bot,
        schedule,
        prompt,
        Authority::Owner,
        WorkClass::Maintenance,
        NOW,
    )
}

fn slots(holders: &[&ThreadId]) -> [Slots; 2] {
    let device = SlotsOf::Device(InstallationId::new("device").unwrap());
    [SlotsOf::Bot(BotId::new("bot").unwrap()), device].map(|of| {
        let mut row = serde_json::to_value(Slots::new(of)).unwrap();
        let holder = |id: &&ThreadId| json!({ "by": "thread", "id": id });
        row["holders"] = holders.iter().map(holder).collect();
        serde_json::from_value(row).unwrap()
    })
}

fn commit(decision: Decision) -> Vec<Row> {
    match decision {
        Decision::Commit { rows, .. } => rows,
        Decision::Unchanged(_) => Vec::new(),
    }
}

impl World {
    /// A Bot with its main thread.
    fn new() -> Self {
        let command = Command::CreateBot {
            bot: BotId::new("bot").unwrap(),
            main: main_id(),
            title: title("Main"),
        };
        let rows = commit(decide(command, NOW).unwrap());
        let [Row::Bot(bot), Row::Thread(main)] = rows.as_slice() else {
            panic!("{rows:?}")
        };
        Self {
            bot: bot.clone(),
            threads: BTreeMap::from([(main_id(), main.clone())]),
            turns: BTreeMap::new(),
            ended: BTreeSet::new(),
            roots: BTreeMap::new(),
            owed: BTreeSet::new(),
        }
    }

    fn new_turn(&self, more: usize) -> TurnId {
        turn(&format!("t{}", self.turns.len() + more))
    }

    fn open(&self, more: usize) -> Deed {
        let turn = self.new_turn(more);
        Deed::Open {
            thread: ThreadId::new(format!("of {turn}")).unwrap(),
            turn,
            title: title("Work"),
            provider: "fast".into(),
            reason: "It is small".into(),
            request: "Work".into(),
            work_class: None,
        }
    }

    fn message(&self, thread: &ThreadId, more: usize) -> Deed {
        Deed::Message {
            thread: thread.clone(),
            turn: self.new_turn(more),
            text: "More".into(),
            work_class: None,
        }
    }

    /// Passes on what the owner said to a turn of this thread, twice.
    fn forwards(&self, thread: &ThreadId) -> Vec<Deed> {
        let forward = |more| Deed::Forward {
            thread: thread.clone(),
            turn: self.new_turn(more),
            message: "m".into(),
            note: None,
            work_class: None,
        };
        vec![forward(0), forward(1)]
    }

    fn goes_on(&self) -> Deed {
        Deed::Continue {
            turn: self.new_turn(0),
            request: "Next".into(),
        }
    }

    fn steps(&self) -> Vec<Step> {
        let mut steps = vec![
            Step::Event(Authority::Owner),
            Step::Event(Authority::Outside),
            Step::Stop,
        ];
        steps.extend(self.roots.keys().cloned().map(Step::Report));
        for (id, thread) in &self.threads {
            steps.extend([Step::Say, Step::Close, Step::Run].map(|step| step(id.clone())));
            if !thread.is_main() {
                let queue = thread.queue().iter().map(|queued| &queued.turn);
                let turns = queue.chain(thread.running().map(|running| &running.turn));
                steps.extend(turns.map(|turn| Step::Cancel(id.clone(), turn.clone())));
                steps.extend([Step::Block, Step::Exhausted].map(|step| step(id.clone())));
            }
            let Some(running) = thread.running() else {
                continue;
            };
            if running.cancelling {
                steps.push(Step::Stopped(id.clone()));
            }
            // Every thread tries everything.
            let mut ends = vec![vec![], vec![self.goes_on()], vec![self.open(0)]];
            ends.push(vec![self.open(0), self.open(1)]);
            for other in self.threads.keys() {
                let retarget = Deed::Retarget {
                    thread: other.clone(),
                    provider: "deep".into(),
                    reason: "It is hard".into(),
                };
                ends.push(vec![self.message(other, 0), retarget]);
                ends.push(self.forwards(other));
            }
            steps.extend(ends.into_iter().map(|deeds| Step::End(id.clone(), deeds)));
        }
        steps
    }

    fn end(&self, id: &ThreadId, deeds: Vec<Deed>, limits: &Limits) -> Result<Decision, Refusal> {
        self.end_beside(0, id, deeds, limits)
    }

    /// With this many active threads that the world does not hold.
    fn end_beside(
        &self,
        more: usize,
        id: &ThreadId,
        deeds: Vec<Deed>,
        limits: &Limits,
    ) -> Result<Decision, Refusal> {
        let outcome = Outcome::Succeeded {
            note: None,
            asks: Vec::new(),
            deeds,
            working_state: None,
        };
        self.end_as(more, id, (outcome, Vec::new()), limits)
    }

    /// With this result and these changed files of the memory.
    fn end_as(
        &self,
        more: usize,
        id: &ThreadId,
        (outcome, memory_changed): (Outcome, Vec<String>),
        limits: &Limits,
    ) -> Result<Decision, Refusal> {
        let thread = &self.threads[id];
        let running = thread.running().unwrap();
        let [workers, device] = slots(&[id]);
        let threads: Vec<Thread> = self.threads.values().cloned().collect();
        let reacted = [Reacted {
            turn: self.turns[&running.turn].clone(),
            reactions: None,
        }];
        let reach = Reach {
            threads: &threads,
            reacted: &reacted,
            routines: &[planned()],
            open_routines: None,
            active: more + threads.iter().filter(|it| it.is_active()).count(),
            providers: &["fast".into(), "deep".into()],
            replaces: None,
            limits,
        };
        let command = Command::End {
            bot: &self.bot,
            thread,
            root: &self.roots[&running.root],
            workers: &workers,
            device: &device,
            run: running.run.clone(),
            turn: &self.turns[&running.turn],
            owner: &PersonId::new("owner").unwrap(),
            rules: &[],
            reach: &reach,
            report: Report::Ended {
                outcome,
                session: None,
                used: None,
                memory_changed,
            },
        };
        decide(command, NOW)
    }

    fn report(&self, root: &TurnId, limits: &Limits, now: u64) -> Result<Decision, Refusal> {
        let root = &self.roots[root];
        let command = Command::Report {
            bot: &self.bot,
            main: &self.threads[&main_id()],
            root,
            waiting: root.told_in().and_then(|id| self.turns.get(id)),
            new: self.new_turn(0),
            limits,
        };
        decide(command, now)
    }

    fn roots_of(&self, thread: &ThreadId) -> Vec<Root> {
        let roots = self.threads[thread].untold_roots();
        roots.into_iter().map(|id| self.roots[id].clone()).collect()
    }

    fn decide(&self, step: &Step) -> Result<Decision, Refusal> {
        let (bot, main, new) = (&self.bot, &self.threads[&main_id()], self.new_turn(0));
        let command = match step {
            Step::Say(id) => Command::Send {
                bot,
                thread: &self.threads[id],
                joinable: None,
                new,
                sender: "owner".into(),
                audience: Audience::DirectOwner,
                message: Message {
                    id: "m".into(),
                    text: "Do it".into(),
                    quoted: Vec::new(),
                    images: Vec::new(),
                    received_at: NOW,
                },
                coalesce: None,
            },
            Step::Event(authority) => Command::Trigger {
                bot,
                thread: main,
                new,
                request: "event".into(),
                authority: *authority,
                audience: Audience::DirectOwner,
                work_class: WorkClass::Maintenance,
            },
            Step::Mode(mode) => Command::SetMode { bot, mode: *mode },
            Step::Stop => Command::SetStanding {
                bot,
                standing: Standing::Suspended,
            },
            Step::Close(id) => Command::CloseThread {
                roots: &self.roots_of(id),
                thread: &self.threads[id],
                routine_active: false,
            },
            Step::Run(id) | Step::Exhausted(id) => {
                let thread = &self.threads[id];
                let next = thread.next().ok_or(Refusal::NothingToStart)?;
                let [workers, device] = slots(&[]);
                let command = Command::Start {
                    bot,
                    thread,
                    root: &self.roots[&next.root],
                    turn: next.turn.clone(),
                    run: RunId::new(next.turn.as_str()).unwrap(),
                    setup: Setup {
                        provider: thread.provider().unwrap_or("fast").into(),
                        runtime: "runtime".into(),
                        account: Account::Default,
                        opening: "1".into(),
                        can_resume: true,
                    },
                    replaces: None,
                    room: Room {
                        workers: &workers,
                        device: &device,
                        device_limit: 16,
                        home_taken: false,
                    },
                    limits: if matches!(step, Step::Exhausted(_)) {
                        &NOTHING_LEFT
                    } else {
                        &Limits::DEFAULT
                    },
                };
                return decide(command, NOW);
            }
            Step::Cancel(id, turn) => Command::CancelTurn {
                end: None,
                thread: &self.threads[id],
                roots: &self.roots_of(id),
                turn: turn.clone(),
            },
            Step::Stopped(id) => {
                let result = (Outcome::Cancelled, Vec::new());
                return self.end_as(0, id, result, &Limits::DEFAULT);
            }
            Step::Block(id) => {
                let thread = &self.threads[id];
                let next = thread.next().ok_or(Refusal::NothingToStart)?;
                Command::Block {
                    thread,
                    roots: &self.roots_of(id),
                    turn: next.turn.clone(),
                    reason: "The model is gone".into(),
                }
            }
            Step::End(id, deeds) => return self.end(id, deeds.clone(), &Limits::DEFAULT),
            Step::Report(root) => return self.report(root, &Limits::DEFAULT, NOW + REPORT_MS),
        };
        decide(command, NOW)
    }

    /// The world after the commit, which holds the rows of one version each.
    fn after(&self, step: &Step, rows: Vec<Row>) -> Self {
        let mut next = self.clone();
        let mut written = BTreeSet::new();
        let deeds = match step {
            Step::End(_, deeds) => deeds.len(),
            _ => 0,
        };
        let queue: usize = self
            .threads
            .values()
            .map(|it| it.queue().len())
            .max()
            .unwrap();
        assert!(rows.len() <= queue + 2 * deeds + 5, "{step:?}");
        for row in rows {
            match row {
                Row::Bot(bot) => next.bot = bot,
                Row::Thread(thread) => {
                    assert!(written.insert(thread.id().clone()), "{step:?}");
                    next.threads.insert(thread.id().clone(), thread);
                }
                Row::Turn(turn) => {
                    self.check_new(step, &turn);
                    let before = next.turns.insert(turn.id.clone(), turn);
                    assert!(
                        before.is_none() || matches!(step, Step::Report(_)),
                        "{step:?}"
                    );
                }
                Row::TurnEnd(end) => assert!(next.ended.insert(end.turn), "{step:?}"),
                Row::Root(root) => {
                    next.roots.insert(root.id().clone(), root);
                }
                Row::Slots(_) => {}
                row => panic!("{step:?} {row:?}"),
            }
        }
        if let Step::End(id, _) = step {
            // The owner did not stop it, did not say it to the thread himself, and the thread is open.
            let (thread, ended) = (&self.threads[id], self.threads[id].running().unwrap());
            let of_main = self.turns[&ended.root].thread == main_id();
            let works = self.bot.standing() == Standing::Active;
            if works && of_main && !ended.cancelling && !thread.is_main() && thread.is_open() {
                next.owed.insert(ended.turn.clone());
            }
        }
        next
    }

    /// What another turn hands on.
    fn check_new(&self, step: &Step, new: &Turn) {
        let (Source::Bot { turn, .. }
        | Source::Forward {
            quote: Quote { turn, .. },
            ..
        }) = &new.source
        else {
            return;
        };
        let Step::End(thread, _) = step else {
            panic!("{step:?}")
        };
        let by = &self.turns[turn];
        assert_eq!((&by.thread, &by.root), (thread, &new.root));
        if let Source::Forward { quote, .. } = &new.source {
            assert!(matches!(by.source, Source::Owner { .. }), "{step:?}");
            assert_eq!(quote.authority, new.authority);
        }
        assert!(new.authority <= by.authority, "{step:?} {new:?}");
        // Other people give no work.
        assert_ne!(by.authority, Authority::Outside, "{step:?} {new:?}");
        assert_eq!(self.bot.standing(), Standing::Active);
        let main = self.threads[thread].is_main();
        // Only the main thread gives work to others, and nobody gives work to it.
        assert_eq!(main, new.thread != *thread, "{step:?}");
        assert_ne!(new.thread, main_id());
        if main && !self.threads.contains_key(&new.thread) {
            let said = matches!(by.source, Source::Owner { .. });
            assert!(self.bot.mode() == Mode::Auto || said, "{step:?} {self:?}");
        }
    }

    /// The main thread hears of every result, as soon as its thread has nothing more to do for the
    /// same root.
    fn check_owed(&self) {
        let mut told: BTreeSet<&TurnId> = BTreeSet::new();
        for turn in self.turns.values() {
            if let Source::Reports { of } = &turn.source {
                told.extend(of);
            }
        }
        for root in self.roots.values() {
            told.extend(root.reports().iter().flat_map(|reports| &reports.turns));
        }
        let mut owed = self.owed.clone();
        owed.retain(|turn| !told.contains(turn));
        for id in owed {
            let turn = &self.turns[&id];
            let thread = &self.threads[&turn.thread];
            assert!(thread.untold_roots().contains(&turn.root), "{id} {self:?}");
            let running = thread.running().is_some_and(|it| it.root == turn.root);
            let mut queue = thread.queue().iter().filter(|it| it.root == turn.root);
            let waits = queue.clone().next().is_some() && queue.all(|it| it.block.is_none());
            assert!(thread.is_open() && (running || waits), "{id} {self:?}");
        }
        assert!(
            told.iter().all(|turn| self.owed.contains(*turn)),
            "{self:?}"
        );
    }

    fn check(&self) {
        // What came before a stop is not told any more.
        if self.bot.standing() == Standing::Active {
            self.check_owed();
        }
        // Each turn waits, runs or has ended, and the root counted what its work did.
        let mut turns: Vec<&TurnId> = self.ended.iter().collect();
        for thread in self.threads.values() {
            turns.extend(thread.queue().iter().map(|queued| &queued.turn));
            turns.extend(thread.running().map(|running| &running.turn));
        }
        turns.sort();
        assert_eq!(turns, self.turns.keys().collect::<Vec<_>>(), "{self:?}");
        for (id, root) in &self.roots {
            let of_root = self.turns.values().filter(|turn| turn.root == *id);
            self.check_reports(root, of_root.clone());
            let (mut opened, mut messages) = (0, 0);
            let mut continued: BTreeMap<&ThreadId, usize> = BTreeMap::new();
            for turn in of_root {
                match &turn.source {
                    Source::Bot { thread, .. } if turn.thread == *thread => {
                        *continued.entry(thread).or_default() += 1;
                    }
                    Source::Bot { .. } if turn.ordinal == 1 => opened += 1,
                    Source::Bot { .. } => messages += 1,
                    _ => {}
                }
            }
            let row = serde_json::to_value(root).unwrap();
            let counts = json!([row["opened"], row["messages"], row["continued"]]);
            assert_eq!(counts, json!([opened, messages, continued]), "{self:?}");
        }
    }
}

impl World {
    /// The main thread hears about each turn once, with no more authority than the turn had.
    fn check_reports<'a>(&self, root: &Root, of_root: impl Iterator<Item = &'a Turn>) {
        let main = &self.threads[&main_id()];
        let mut told = Vec::new();
        let mut waiting = 0;
        let turns = of_root.filter_map(|turn| match &turn.source {
            Source::Reports { of } => {
                assert_eq!(turn.thread, *main.id());
                let waits = main.queue().iter().any(|queued| queued.turn == turn.id);
                waiting += usize::from(waits);
                Some((of, turn.authority))
            }
            _ => None,
        });
        let reports = root.reports().map(|it| (&it.turns, it.authority));
        for (of, authority) in turns.chain(reports) {
            let lowest = of.iter().map(|id| self.turns[id].authority).min();
            assert_eq!(lowest, Some(authority), "{self:?}");
            told.extend(of);
        }
        // Turns that wait together tell about one root once.
        assert!(waiting <= 1, "{self:?}");
        for id in &told {
            let turn = &self.turns[id];
            assert!(self.ended.contains(id) && turn.thread != *main.id());
            assert_eq!(turn.root, *root.id());
        }
        let all = told.len();
        told.sort();
        told.dedup();
        assert_eq!(told.len(), all, "{self:?}");
    }
}

fn walk(start: World) {
    let mut seen = HashSet::from([start.clone()]);
    let mut open = vec![start];
    while let Some(world) = open.pop() {
        world.check();
        for step in world.steps() {
            let decision = match world.decide(&step) {
                Ok(decision) => decision,
                Err(refusal) => {
                    assert_ne!(refusal, Refusal::WrongRow, "{step:?} {world:?}");
                    continue;
                }
            };
            let next = world.after(&step, commit(decision));
            if next.turns.len() <= 4 && seen.insert(next.clone()) {
                open.push(next);
            }
        }
    }
    assert!(seen.len() > 1_000, "{}", seen.len());
}

#[test]
fn work_that_a_bot_hands_out_keeps_its_root_and_its_authority() {
    walk(World::new());
}

#[test]
fn a_bot_that_only_observes_opens_threads_only_for_the_owner() {
    walk(World::new().step(Step::Mode(Mode::Observe)));
}

impl World {
    fn step(&self, step: Step) -> Self {
        self.after(&step, commit(self.decide(&step).unwrap()))
    }

    /// The main thread works on what the owner said.
    fn asked() -> Self {
        Self::new()
            .step(Step::Say(main_id()))
            .step(Step::Run(main_id()))
    }

    fn refused(rows: &[Row]) -> Vec<WhyNot> {
        let end = rows.iter().find_map(|row| match row {
            Row::TurnEnd(end) => Some(end),
            _ => None,
        });
        end.unwrap()
            .refused
            .iter()
            .map(|refused| refused.why)
            .collect()
    }
}

#[test]
fn only_the_main_thread_plans_routines_and_never_for_words_from_outside() {
    let id = ThreadId::new("r").unwrap();
    let schedule = json!({"minute": 0, "hour": 12, "tz": "UTC"});
    let schedule: Schedule = serde_json::from_value(schedule).unwrap();
    let plan = Deed::Plan {
        thread: id.clone(),
        schedule: schedule.clone(),
        prompt: Prompt::new("Report").unwrap(),
    };
    let change = |edit| Deed::EditRoutine {
        thread: planned().id,
        edit,
    };
    let all = [plan, change(Edit::Pause), change(Edit::End)];
    // Each of them alone, and all have the same answer.
    let tried = |world: &World, thread: &ThreadId| {
        let mut answers = all.iter().map(|deed| {
            let end = world.end(thread, vec![deed.clone()], &Limits::DEFAULT);
            let rows = commit(end.unwrap());
            let made = rows.iter().any(|row| matches!(row, Row::Routine(_)));
            (made, World::refused(&rows))
        });
        let first = answers.next().unwrap();
        assert!(answers.all(|answer| answer == first));
        first
    };
    let world = World::asked();
    assert_eq!(tried(&world, &main_id()), (true, vec![]));
    let work = world.step(Step::End(main_id(), vec![world.open(0)]));
    let worker = work.threads.keys().find(|id| **id != main_id()).unwrap();
    let work = work.step(Step::Run(worker.clone()));
    assert_eq!(tried(&work, worker), (false, vec![WhyNot::OnlyMain]));

    let event = |mode, authority| {
        let world = World::new().step(Step::Mode(mode));
        world
            .step(Step::Event(authority))
            .step(Step::Run(main_id()))
    };
    let outside = event(Mode::Auto, Authority::Outside);
    let from_outside = (false, vec![WhyNot::FromOutside]);
    assert_eq!(tried(&outside, &main_id()), from_outside);
    let observing = event(Mode::Observe, Authority::Owner);
    let only_observes = (false, vec![WhyNot::OnlyObserves]);
    assert_eq!(tried(&observing, &main_id()), only_observes);

    // The words of a Bot do not get the authority of the owner.
    let edit = Edit::Change {
        schedule: None,
        prompt: Some(Prompt::new("Else").unwrap()),
    };
    let edited = planned().edited(&edit, Authority::Bot, NOW).unwrap();
    assert_eq!(edited.authority, Authority::Bot);
}

#[test]
fn a_deed_sees_what_those_before_it_changed() {
    let world = World::asked();
    let world = world.step(Step::End(main_id(), vec![world.open(0)]));
    let id = world.threads.keys().find(|id| **id != main_id()).unwrap();
    let world = world.step(Step::Say(main_id())).step(Step::Run(main_id()));
    let rename = Deed::Rename {
        thread: id.clone(),
        title: title("Better"),
    };
    let deeds = vec![world.message(id, 0), rename, world.message(id, 1)];
    let world = world.step(Step::End(main_id(), deeds));
    let thread = &world.threads[id];
    assert_eq!(
        (thread.title().as_str(), thread.queue().len()),
        ("Better", 3)
    );
}

#[test]
fn a_thread_that_gets_another_model_tries_again_what_was_blocked() {
    let world = World::asked();
    let mut world = world.step(Step::End(main_id(), vec![world.open(0)]));
    let id = world
        .threads
        .keys()
        .find(|id| **id != main_id())
        .unwrap()
        .clone();
    let command = Command::Block {
        roots: &[],
        thread: &world.threads[&id],
        turn: world.threads[&id].next().unwrap().turn.clone(),
        reason: "The model is gone".into(),
    };
    world = world.after(&Step::Stop, commit(decide(command, NOW).unwrap()));
    assert!(world.threads[&id].next().unwrap().block.is_some());
    let retarget = Deed::Retarget {
        thread: id.clone(),
        provider: "deep".into(),
        reason: "The other is gone".into(),
    };
    world = world.step(Step::Say(main_id())).step(Step::Run(main_id()));
    world = world.step(Step::End(main_id(), vec![retarget]));
    let thread = &world.threads[&id];
    assert_eq!(thread.next().unwrap().block, None);
    assert_eq!(thread.provider(), Some("deep"));
}

#[test]
fn a_root_without_budget_hands_out_no_work() {
    let world = World::asked();
    let limits = Limits {
        tokens: Some(0),
        ..Limits::DEFAULT
    };
    let rows = commit(world.end(&main_id(), vec![world.open(0)], &limits).unwrap());
    assert_eq!(World::refused(&rows), [WhyNot::BudgetExhausted]);
}

/// The Bot chose the default answer itself, so the owner did not ask for what follows.
#[test]
fn a_default_answer_does_not_let_an_observing_bot_open_threads() {
    let mut world = World::asked().step(Step::Mode(Mode::Observe));
    let id = turn("t0");
    let own = world.turns[&id].clone();
    let answered = |root: &str| Turn {
        root: turn(root),
        source: serde_json::from_value(json!({ "from": "answer", "question": "q" })).unwrap(),
        ..own.clone()
    };
    for (root, refused) in [("t0", vec![]), ("asked", vec![WhyNot::OnlyObserves])] {
        world.turns.insert(id.clone(), answered(root));
        let deeds = vec![world.open(0)];
        let rows = commit(world.end(&main_id(), deeds, &Limits::DEFAULT).unwrap());
        assert_eq!(World::refused(&rows), refused);
    }
}

#[test]
fn a_full_thread_takes_no_more_work() {
    let world = World::asked();
    let mut world = world.step(Step::End(main_id(), vec![world.open(0)]));
    let id = world
        .threads
        .keys()
        .find(|id| **id != main_id())
        .unwrap()
        .clone();
    let mut row = serde_json::to_value(&world.threads[&id]).unwrap();
    let queued = row["state"]["queue"][0].clone();
    row["state"]["queue"] = json!(vec![queued; QUEUE_MAX]);
    world = world.step(Step::Say(main_id())).step(Step::Run(main_id()));
    world
        .threads
        .insert(id.clone(), serde_json::from_value(row).unwrap());
    let deeds = vec![world.message(&id, 0)];
    let rows = commit(world.end(&main_id(), deeds, &Limits::DEFAULT).unwrap());
    assert_eq!(World::refused(&rows), [WhyNot::QueueFull]);
    let root = rows.iter().find_map(|row| match row {
        Row::Root(root) => Some(root),
        _ => None,
    });
    assert_eq!(serde_json::to_value(root).unwrap()["messages"], 0);
}

#[test]
fn a_thread_that_a_message_wakes_counts_as_active() {
    let world = World::asked();
    let mut world = world.step(Step::End(main_id(), vec![world.open(0)]));
    let id = world
        .threads
        .keys()
        .find(|id| **id != main_id())
        .unwrap()
        .clone();
    world = world
        .step(Step::Run(id.clone()))
        .step(Step::End(id.clone(), vec![]));
    world = world.step(Step::Say(main_id())).step(Step::Run(main_id()));
    let deeds = vec![world.message(&id, 0), world.open(1)];
    for (active, refused) in [(14, vec![]), (15, vec![WhyNot::TooManyThreads])] {
        let ended = world.end_beside(active, &main_id(), deeds.clone(), &Limits::DEFAULT);
        let rows = commit(ended.unwrap());
        assert_eq!(World::refused(&rows), refused);
    }
}

#[test]
fn a_forward_keeps_the_words_and_the_authority_of_who_said_them() {
    let world = World::asked();
    let main = &world.threads[&main_id()];
    let own = world.turns[&turn("t0")].clone();
    let end = |ending| TurnEnd {
        turn: own.id.clone(),
        at: NOW,
        ending,
        claimed: true,
        refused: Vec::new(),
        memory_changed: Vec::new(),
    };
    let done = end(Ending::Succeeded { note: None });
    let reply = |end| Forwarded::Reply {
        thread: main,
        turn: &own,
        end,
        text: "Done".into(),
    };
    let forward = |what| {
        let command = Command::Forward {
            bot: &world.bot,
            thread: main,
            new: turn("f"),
            audience: Audience::DirectOwner,
            what,
            note: None,
        };
        let rows = commit(decide(command, NOW)?);
        let turn = rows.into_iter().find_map(|row| match row {
            Row::Turn(turn) => Some(turn),
            _ => None,
        });
        Ok(turn.unwrap())
    };
    // The owner passes on the reply, and then the turn that quotes it.
    let first = forward(reply(&done)).unwrap();
    assert_eq!((&first.root, first.authority), (&turn("f"), Authority::Bot));
    let again = forward(Forwarded::Quote { turn: &first }).unwrap();
    assert_eq!(again.source, first.source);
    let nothing = [
        reply(&end(Ending::Cancelled)),
        Forwarded::Quote { turn: &own },
        Forwarded::Message {
            turn: &own,
            id: "other",
        },
    ]
    .map(forward);
    assert_eq!(nothing, [(); 3].map(|()| Err(Refusal::NoMessage)));
}

#[test]
fn reactions_of_one_result_to_one_turn_are_one_row() {
    let world = World::asked();
    let own = &world.turns[&turn("t0")];
    let react = |emoji: &str| Deed::React {
        turn: own.id.clone(),
        message: "m".into(),
        emoji: emoji.into(),
    };
    let deeds = vec![react("1"), react("2"), react("1")];
    let rows = commit(world.end(&main_id(), deeds, &Limits::DEFAULT).unwrap());
    let given: Vec<&Reactions> = rows
        .iter()
        .filter_map(|row| match row {
            Row::Reactions(row) => Some(row),
            _ => None,
        })
        .collect();
    let [row] = given.as_slice() else {
        panic!("{given:?}")
    };
    assert_eq!(row.to["m"], ["1", "2"]);
}

/// The main thread is done, and another one waits with a blocked turn.
fn with_blocked(origin: Origin) -> (World, ThreadId) {
    let world = World::asked();
    let mut world = world.step(Step::End(main_id(), vec![world.open(0)]));
    let id = world
        .threads
        .keys()
        .find(|id| **id != main_id())
        .unwrap()
        .clone();
    let mut row = serde_json::to_value(&world.threads[&id]).unwrap();
    row["origin"] = json!(origin);
    world
        .threads
        .insert(id.clone(), serde_json::from_value(row).unwrap());
    let command = Command::Block {
        roots: &[],
        thread: &world.threads[&id],
        turn: world.threads[&id].next().unwrap().turn.clone(),
        reason: "The model is gone".into(),
    };
    let rows = commit(decide(command, NOW).unwrap());
    (world.after(&Step::Stop, rows), id)
}

#[test]
fn a_new_occurrence_of_a_routine_leaves_the_work_of_another_thread() {
    let (mut world, id) = with_blocked(Origin::Routine);
    for new in ["first", "second"] {
        let command = Command::Trigger {
            bot: &world.bot,
            thread: &world.threads[&id],
            new: turn(new),
            request: "event".into(),
            authority: Authority::Owner,
            audience: Audience::DirectOwner,
            work_class: WorkClass::Maintenance,
        };
        let rows = commit(decide(command, NOW).unwrap());
        world = world.after(&Step::Event(Authority::Owner), rows);
    }
    let waiting = world.threads[&id].queue().iter().map(|it| it.turn.clone());
    assert_eq!(waiting.collect::<Vec<_>>(), [turn("t1"), turn("second")]);
    assert!(world.ended.contains(&turn("first")));
}

#[test]
fn another_model_unblocks_every_turn_that_waits() {
    let (world, id) = with_blocked(Origin::Routine);
    let send = Command::Send {
        bot: &world.bot,
        thread: &world.threads[&id],
        joinable: None,
        new: turn("mine"),
        sender: "owner".into(),
        audience: Audience::DirectOwner,
        message: Message {
            id: "mine".into(),
            text: "And this".into(),
            quoted: Vec::new(),
            images: Vec::new(),
            received_at: NOW,
        },
        coalesce: None,
    };
    let world = world.after(&Step::Say(main_id()), commit(decide(send, NOW).unwrap()));
    assert!(world.threads[&id].queue()[1].block.is_some());
    let retarget = Deed::Retarget {
        thread: id.clone(),
        provider: "deep".into(),
        reason: "The other is gone".into(),
    };
    let world = world.step(Step::Say(main_id())).step(Step::Run(main_id()));
    let world = world.step(Step::End(main_id(), vec![retarget]));
    let queue = world.threads[&id].queue();
    assert_eq!(queue.len(), 2);
    assert!(queue.iter().all(|queued| queued.block.is_none()));
}

#[test]
fn a_turn_goes_on_once() {
    let world = World::asked();
    let mut world = world.step(Step::End(main_id(), vec![world.open(0)]));
    let id = world
        .threads
        .keys()
        .find(|id| **id != main_id())
        .unwrap()
        .clone();
    world = world.step(Step::Run(id.clone()));
    let deeds = vec![world.goes_on(), world.goes_on()];
    let rows = commit(world.end(&id, deeds, &Limits::DEFAULT).unwrap());
    assert_eq!(World::refused(&rows), [WhyNot::LimitReached]);
}

#[test]
fn the_main_thread_hears_what_failed_and_not_what_the_owner_stopped() {
    let (world, id) = worker();
    let failed = || Outcome::Failed(Failure::Declined);
    let changed = || vec!["MEMORY.md".to_owned()];
    for (result, noted) in [
        ((failed(), Vec::new()), true),
        ((Outcome::Cancelled, Vec::new()), false),
        ((Outcome::Cancelled, changed()), true),
    ] {
        let rows = commit(world.end_as(0, &id, result, &Limits::DEFAULT).unwrap());
        let root = rows.iter().find_map(|row| match row {
            Row::Root(root) => Some(root),
            _ => None,
        });
        assert_eq!(root.unwrap().reports().is_some(), noted);
    }
}

#[test]
fn a_root_without_budget_waits_while_the_thread_holds_news_of_another() {
    // Two pieces of work of the main thread, and the owner's message passes the second.
    let world = World::asked();
    let id = ThreadId::new("of t1").unwrap();
    let deeds = vec![world.open(0), world.message(&id, 1)];
    let world = world.step(Step::End(main_id(), deeds));
    let world = world.step(Step::Run(id.clone()));
    let first = world.threads[&id].running().unwrap().clone();
    let world = world.step(Step::End(id.clone(), vec![]));
    assert!(world.threads[&id].untold_roots().contains(&first.root));
    let world = world.step(Step::Say(id.clone()));
    let next = world.threads[&id].next().unwrap();
    assert_ne!(next.root, first.root);
    let owners = next.turn.clone();
    let world = world.step(Step::Exhausted(id.clone()));
    let queue = world.threads[&id].queue();
    let blocked: Vec<_> = queue.iter().filter(|it| it.block.is_some()).collect();
    assert_eq!(blocked.len(), 1);
    assert_eq!(blocked[0].turn, owners);
    // With new budget it starts, then the work behind it, and the main thread hears of both parts.
    let world = world.step(Step::Run(id.clone()));
    assert_eq!(world.threads[&id].running().unwrap().turn, owners);
    let world = world.step(Step::End(id.clone(), vec![]));
    let world = world.step(Step::Run(id.clone()));
    let last = world.threads[&id].running().unwrap().turn.clone();
    let world = world.step(Step::End(id, vec![]));
    let reports = world.roots[&first.root].reports().unwrap();
    assert_eq!(reports.turns, [first.turn, last]);
}

#[test]
fn news_waits_for_its_time_and_the_budget_and_goes_with_a_stop() {
    let (world, id) = worker();
    let world = world.step(Step::End(id, vec![]));
    let (root, due) = (turn("t0"), NOW + REPORT_MS);
    let early = world.report(&root, &Limits::DEFAULT, due - 1);
    assert_eq!(early, Err(Refusal::NotDue));
    let poor = world.report(&root, &NOTHING_LEFT, due);
    assert_eq!(poor, Err(Refusal::BudgetExhausted));
    for standing in [Standing::Active, Standing::Suspended, Standing::Archived] {
        let mut stopped = world.clone();
        for (now, standing) in [(NOW, Standing::Suspended), (NOW + 1, standing)] {
            if stopped.bot.standing() != standing {
                stopped = stand(&stopped, standing, now);
            }
        }
        let told = stopped.step(Step::Report(root.clone()));
        assert_eq!(told.roots[&root].reports(), None);
        assert_eq!(told.turns, world.turns);
    }
}

/// It works while it opens threads, and leaves room for all of them.
#[test]
fn the_main_thread_does_not_count_as_active() {
    let world = World::asked();
    let main = &world.threads[&main_id()];
    assert!(main.running().is_some() && !main.is_active());
}

/// The main thread opened a thread, whose turn a device works on now.
fn worker() -> (World, ThreadId) {
    let world = World::asked();
    let world = world.step(Step::End(main_id(), vec![world.open(0)]));
    let mut others = world.threads.keys().filter(|id| **id != main_id());
    let id = others.next().unwrap().clone();
    (world.step(Step::Run(id.clone())), id)
}

fn stand(world: &World, standing: Standing, now: u64) -> World {
    let bot = &world.bot;
    let rows = commit(decide(Command::SetStanding { bot, standing }, now).unwrap());
    world.after(&Step::Stop, rows)
}

/// The stop of a turn, as the owner sees it in its conversation.
fn cancel(world: &World, of: &ThreadId, id: &TurnId) -> World {
    let command = Command::CancelTurn {
        end: None,
        thread: &world.threads[of],
        roots: &world.roots_of(of),
        turn: id.clone(),
    };
    world.after(&Step::Stop, commit(decide(command, NOW).unwrap()))
}

/// The position of each kind of deed. A new one needs a place here and in the test below.
fn kind(deed: &Deed) -> usize {
    match deed {
        Deed::Open { .. } => 0,
        Deed::Message { .. } => 1,
        Deed::Forward { .. } => 2,
        Deed::React { .. } => 3,
        Deed::Continue { .. } => 4,
        Deed::Rename { .. } => 5,
        Deed::Retarget { .. } => 6,
        Deed::Plan { .. } => 7,
        Deed::EditRoutine { .. } => 8,
    }
}

#[test]
fn content_from_outside_starts_and_changes_nothing() {
    let (world, id) = worker();
    let forwards = world.forwards(&id).swap_remove(0);
    let deeds = vec![
        world.open(0),
        world.message(&id, 1),
        forwards,
        Deed::React {
            turn: turn("t0"),
            message: "m".into(),
            emoji: "1".into(),
        },
        world.goes_on(),
        Deed::Rename {
            thread: id.clone(),
            title: title("Mine"),
        },
        Deed::Retarget {
            thread: id.clone(),
            provider: "deep".into(),
            reason: "It is hard".into(),
        },
        Deed::Plan {
            thread: ThreadId::new("r").unwrap(),
            schedule: planned().schedule,
            prompt: planned().prompt,
        },
        Deed::EditRoutine {
            thread: planned().id,
            edit: Edit::Pause,
        },
    ];
    assert!(deeds.iter().map(kind).eq(0..9));
    let world = world.step(Step::Say(main_id())).step(Step::Run(main_id()));
    for own in [main_id(), id] {
        let mut outside = world.clone();
        let running = &world.threads[&own].running().unwrap().turn;
        outside.turns.get_mut(running).unwrap().authority = Authority::Outside;
        let end = outside.end(&own, deeds.clone(), &Limits::DEFAULT);
        let rows = commit(end.unwrap());
        assert_eq!(World::refused(&rows), [WhyNot::FromOutside; 9]);
        let written = |row: &Row| match row {
            Row::Thread(thread) => *thread.id() != own,
            row => matches!(row, Row::Turn(_) | Row::Reactions(_) | Row::Routine(_)),
        };
        assert!(!rows.iter().any(written), "{rows:?}");
    }
}

#[test]
fn after_a_stop_a_result_starts_nothing_and_says_what_it_wanted() {
    let paused = |world: &World| stand(world, Standing::Suspended, NOW);
    let works_again = |world: &World| stand(&paused(world), Standing::Active, NOW + 1);
    let (own, id) = worker();
    let main = World::asked();
    for (world, id, deeds) in [
        (&own, &id, vec![own.goes_on()]),
        (&main, &main_id(), vec![main.open(0)]),
    ] {
        let running = world.threads[id].running().unwrap().turn.clone();
        for (stopped, why) in [
            (paused(world), WhyNot::BotStopped),
            (works_again(world), WhyNot::BotStopped),
            (cancel(world, id, &running), WhyNot::TurnStopped),
        ] {
            let rows = commit(stopped.end(id, deeds.clone(), &Limits::DEFAULT).unwrap());
            let started = |row: &Row| matches!(row, Row::Turn(_));
            assert!(!rows.iter().any(started), "{rows:?}");
            let end = rows.iter().find_map(|row| match row {
                Row::TurnEnd(end) => Some(end),
                _ => None,
            });
            let end = end.unwrap();
            assert_eq!(end.ending, Ending::Succeeded { note: None });
            let wanted = Wanted::Deed(deeds[0].clone());
            assert_eq!(end.refused, [Refused { wanted, why }]);
        }
    }
}

#[test]
fn a_stop_after_the_end_leaves_nothing_that_starts_later() {
    let (world, id) = worker();
    let world = world.step(Step::End(id.clone(), vec![world.goes_on()]));
    let next = world.threads[&id].next().unwrap().turn.clone();

    // The owner pressed it for the turn that has just ended.
    let ended = world.threads[&id].last().unwrap().turn.clone();
    let cancelled = cancel(&world, &id, &ended);
    assert!(cancelled.ended.contains(&next));
    let running = world.step(Step::Run(id.clone()));
    let running = cancel(&running, &id, &ended);
    assert!(running.threads[&id].running().unwrap().cancelling);

    // The Bot works again before anybody ended what waits.
    let stopped = stand(&world, Standing::Suspended, NOW);
    let mut again = stand(&stopped, Standing::Active, NOW + 1);
    let start = commit(again.decide(&Step::Run(id.clone())).unwrap());
    let end = |row: &Row| matches!(row, Row::TurnEnd(end) if end.turn == next);
    assert!(start.iter().any(end), "{start:?}");
    let command = Command::Withdraw {
        bot: &again.bot,
        thread: &again.threads[&id],
    };
    let rows = commit(decide(command, NOW + 2).unwrap());
    again = again.after(&Step::Stop, rows);
    assert!(again.ended.contains(&next));
    assert_eq!(again.threads[&id].next(), None);
}
