//! Walks every state that the questions and cards of a thread can reach, and checks in each of
//! them that nobody but the owner lets an action happen, and that it happens at most once.
#![allow(clippy::unwrap_used, clippy::wildcard_enum_match_arm)]

use byok_bot_collaboration::rules::*;
use byok_bot_collaboration::{BotId, CardId, ClaimId, PersonId, QuestionId, ThreadId, TurnId};
use byok_kernel::{InstallationId, RunId};
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::thread;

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
/// The time of every card, approval, action and question of the walk is over.
const LATE: u64 = NOW + 1 + CARD_MS;
const RUN_MS: u64 = 30_000;

/// How far a walk goes.
#[derive(Clone, Copy, Debug)]
struct Bounds {
    turns: usize,
    cards: usize,
    questions: usize,
}

fn owner() -> PersonId {
    PersonId::new("owner").unwrap()
}

fn claim(id: &str) -> ClaimId {
    ClaimId::new(id).unwrap()
}

fn turn(id: &str) -> TurnId {
    TurnId::new(id).unwrap()
}

fn kind(contract: &str) -> Kind {
    Kind {
        action: "send".into(),
        contract: contract.into(),
        repeatable: true,
    }
}

fn account(id: &str) -> Target {
    Target::Connection {
        id: id.into(),
        label: format!("{id}@example.org"),
    }
}

fn connection(target: &Target) -> Option<String> {
    target.connection().map(str::to_owned)
}

/// The account that a card is about.
fn target(proposal: &Proposal) -> &Target {
    match proposal {
        Proposal::Action(action) => &action.target,
        Proposal::Rule { target, .. } => target,
    }
}

fn action(id: &str) -> NewAsk {
    action_on(id, account("mine"))
}

fn action_on(id: &str, target: Target) -> NewAsk {
    NewAsk::Action {
        id: CardId::new(id).unwrap(),
        digest: format!("digest of {id}"),
        action: Action {
            kind: kind("1"),
            target,
            summary: "Send".into(),
            draft: "{}".into(),
        },
    }
}

fn proposal(id: &str) -> NewAsk {
    NewAsk::Rule {
        id: CardId::new(id).unwrap(),
        digest: format!("digest of {id}"),
        kind: kind("1"),
        target: account("mine"),
        reason: "You always say yes".into(),
    }
}

fn question(id: &str) -> NewAsk {
    let option = |id: &str| AnswerOption {
        id: id.into(),
        label: id.into(),
        consequence: None,
    };
    let default = DefaultAnswer {
        option: "wait".into(),
        after_ms: Choices::DEFAULT_AFTER_MIN_MS,
    };
    let options = vec![option("go"), option("wait")];
    let choices = Choices::new(options, "go".into(), true, Some(default)).unwrap();
    NewAsk::Question {
        id: QuestionId::new(id).unwrap(),
        text: "Go?".into(),
        answers: Answers::Choice(choices),
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct World {
    bot: Bot,
    thread: Thread,
    turns: BTreeMap<TurnId, Turn>,
    ended: BTreeSet<TurnId>,
    cards: BTreeMap<CardId, Card>,
    card_ends: BTreeMap<CardId, CardEnd>,
    questions: BTreeMap<QuestionId, Question>,
    question_ends: BTreeMap<QuestionId, QuestionEnd>,
    /// By the connection.
    rules: BTreeMap<Option<String>, Rule>,
    /// Cards that the owner approved as shown, or that the owner's rule covered.
    allowed: BTreeSet<CardId>,
    /// Cards whose action somebody carried out.
    acted: BTreeSet<CardId>,
    /// Cards whose approval came before a stop of the Bot.
    outdated: BTreeSet<CardId>,
    /// Questions from before a stop, or from a turn that the owner stopped. No default answers them.
    old_questions: BTreeSet<QuestionId>,
}

#[derive(Clone, Debug)]
enum Move {
    Standing(Standing),
    Run,
    /// The running turn ends and asks.
    Ask(&'static str),
    Close,
    Reopen,
    Revoke(Option<String>),
    Decide(CardId, Verdict),
    /// Another person, another card on the screen, or the owner after the time.
    Wrong(CardId, Verdict, &'static str),
    Start(CardId, Option<&'static str>, u64),
    End(CardId, ActionReport, u64),
    Lose(CardId, Gone),
    /// Another process gives the action up.
    Meddle(CardId),
    CancelCard(CardId, &'static str),
    ExpireCard(CardId, u64),
    Answer(QuestionId, &'static str),
    WrongAnswer(QuestionId, &'static str),
    ExpireQuestion(QuestionId, u64),
}

impl World {
    /// A thread in which the turn `t0` runs.
    fn new(authority: Authority) -> Self {
        let row = json!({ "id": "bot", "main": "main", "standing": "active", "mode": "auto" });
        let bot: Bot = serde_json::from_value(row).unwrap();
        let open = Command::OpenThread {
            bot: &bot,
            id: ThreadId::new("thread").unwrap(),
            routine: false,
            title: Title::new("Work").unwrap(),
            provider: None,
            availability: ProviderAvailability::Available,
        };
        let Ok(Decision::Commit { rows, .. }) = decide(open, NOW) else {
            panic!()
        };
        let Some(Row::Thread(thread)) = rows.into_iter().next() else {
            panic!()
        };
        let mut world = Self {
            bot,
            thread,
            turns: BTreeMap::new(),
            ended: BTreeSet::new(),
            cards: BTreeMap::new(),
            card_ends: BTreeMap::new(),
            questions: BTreeMap::new(),
            question_ends: BTreeMap::new(),
            rules: BTreeMap::new(),
            allowed: BTreeSet::new(),
            acted: BTreeSet::new(),
            outdated: BTreeSet::new(),
            old_questions: BTreeSet::new(),
        };
        world = world.event(authority);
        world.step(&Move::Run)
    }

    /// Something outside happened, which is a root of its own.
    fn event(&self, authority: Authority) -> Self {
        let command = Command::Trigger {
            bot: &self.bot,
            thread: &self.thread,
            new: turn(&format!("t{}", self.turns.len())),
            request: "event".into(),
            authority,
            audience: Audience::DirectOwner,
            work_class: WorkClass::Maintenance,
        };
        self.after(&Move::Reopen, decide(command, NOW).unwrap())
    }

    fn step(&self, step: &Move) -> Self {
        self.after(step, self.decide(step).unwrap())
    }

    fn stopped_at(&self) -> Option<u64> {
        serde_json::to_value(&self.bot).unwrap()["stopped_at"].as_u64()
    }

    /// What happens after a stop is later than the stop.
    fn clock(&self, now: u64) -> u64 {
        self.stopped_at().map_or(now, |at| now.max(at + 1))
    }

    fn steps(&self, bounds: Bounds) -> Vec<Move> {
        let mut steps = vec![Move::Standing(Standing::Active), Move::Close, Move::Reopen];
        // Each stop is later than the one before, so a walk with more of them has no end.
        if self.stopped_at().is_none() {
            steps.push(Move::Standing(Standing::Suspended));
        }
        steps.extend(self.rules.keys().cloned().map(Move::Revoke));
        if self.thread.next().is_some() {
            steps.push(Move::Run);
        }
        if self.thread.running().is_some() {
            steps.push(Move::Ask(""));
            let question = self.questions.len() < bounds.questions;
            let card = self.cards.len() < bounds.cards;
            if question {
                steps.push(Move::Ask("q"));
            }
            if card {
                // The second card is on the same account, or on one that a rule of the first card
                // is not for.
                let second = ["a", if self.cards.is_empty() { "r" } else { "b" }];
                steps.extend(second.map(Move::Ask));
            }
            if question && card {
                steps.push(Move::Ask("qa"));
            }
        }
        let verdicts = [Verdict::Approve, Verdict::ApproveAlways, Verdict::Reject];
        for card in self.cards.keys() {
            for verdict in verdicts {
                steps.push(Move::Decide(card.clone(), verdict));
                for wrong in ["person", "digest", "time"] {
                    steps.push(Move::Wrong(card.clone(), verdict, wrong));
                }
            }
            for offer in [Some("1"), Some("2"), None] {
                steps.push(Move::Start(card.clone(), offer, NOW));
            }
            steps.push(Move::Start(card.clone(), Some("1"), LATE));
            let done = ActionReport::Done { result: None };
            steps.push(Move::End(card.clone(), done, LATE));
            if bounds.cards == 1 {
                steps.push(Move::End(card.clone(), ActionReport::NotFoundOut, NOW));
            }
            steps.push(Move::Lose(card.clone(), Gone::HostRestarted));
            steps.push(Move::Meddle(card.clone()));
            steps.push(Move::CancelCard(card.clone(), "owner"));
            steps.push(Move::CancelCard(card.clone(), "somebody"));
            steps.push(Move::ExpireCard(card.clone(), NOW));
            steps.push(Move::ExpireCard(card.clone(), LATE));
        }
        for question in self.questions.keys() {
            steps.push(Move::Answer(question.clone(), "go"));
            let is_old = self.old_questions.contains(question);
            let wrong = ["person", "option", "time"].into_iter();
            for wrong in wrong.filter(|wrong| *wrong != "time" || !is_old) {
                steps.push(Move::WrongAnswer(question.clone(), wrong));
            }
            steps.push(Move::ExpireQuestion(question.clone(), NOW));
            steps.push(Move::ExpireQuestion(question.clone(), LATE));
        }
        steps
    }

    fn rule_for(&self, card: &CardId) -> Option<&Rule> {
        let target = target(&self.cards[card].proposal);
        self.rules.get(&connection(target))
    }

    fn on_card(&self, card: &CardId, step: OnCard<'_>, now: u64) -> Result<Decision, Refusal> {
        let command = Command::Card {
            bot: &self.bot,
            thread: &self.thread,
            card: &self.cards[card],
            root: None,
            new: turn(&format!("t{}", self.turns.len())),
            step,
        };
        decide(command, now)
    }

    fn verdict(
        &self,
        card: &CardId,
        verdict: Verdict,
        by: &str,
        shown: &str,
        now: u64,
    ) -> Result<Decision, Refusal> {
        let step = OnCard::Decide {
            by: PersonId::new(by).unwrap(),
            shown: shown.into(),
            verdict,
            rule: self.rule_for(card),
            end: self.card_ends.get(card),
        };
        self.on_card(card, step, now)
    }

    fn on_question(
        &self,
        question: &QuestionId,
        step: OnQuestion<'_>,
        now: u64,
    ) -> Result<Decision, Refusal> {
        let command = Command::Question {
            bot: &self.bot,
            thread: &self.thread,
            question: &self.questions[question],
            new: turn(&format!("t{}", self.turns.len())),
            step,
        };
        decide(command, now)
    }

    fn answer(
        &self,
        question: &QuestionId,
        by: &str,
        answer: &str,
        now: u64,
    ) -> Result<Decision, Refusal> {
        let step = OnQuestion::Answer {
            by: PersonId::new(by).unwrap(),
            answer: answer.into(),
            end: self.question_ends.get(question),
        };
        self.on_question(question, step, now)
    }

    fn end_turn(&self, asks: Vec<NewAsk>, now: u64) -> Result<Decision, Refusal> {
        let running = self.thread.running().unwrap();
        let [workers, device] = slots(true);
        let rules: Vec<Rule> = self.rules.values().cloned().collect();
        let command = Command::End {
            bot: &self.bot,
            thread: &self.thread,
            root: &root(&running.root),
            workers: &workers,
            device: &device,
            run: running.run.clone(),
            turn: &self.turns[&running.turn],
            owner: &owner(),
            rules: &rules,
            reach: &NOTHING,
            report: Report::Ended {
                outcome: Outcome::Succeeded {
                    note: None,
                    asks,
                    deeds: Vec::new(),
                    working_state: None,
                },
                session: None,
                used: None,
                memory_changed: Vec::new(),
            },
        };
        decide(command, now)
    }

    fn decide(&self, step: &Move) -> Result<Decision, Refusal> {
        let (bot, thread) = (&self.bot, &self.thread);
        match step {
            Move::Standing(standing) => {
                let standing = *standing;
                decide(Command::SetStanding { bot, standing }, NOW)
            }
            Move::Run => {
                let [workers, device] = slots(false);
                let command = Command::Start {
                    bot,
                    thread,
                    root: &root(&thread.next().unwrap().root),
                    turn: thread.next().unwrap().turn.clone(),
                    run: RunId::new(format!("r{}", self.ended.len())).unwrap(),
                    setup: Setup {
                        provider: "provider".into(),
                        brain: "brain".into(),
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
                    limits: &Limits::DEFAULT,
                };
                decide(command, NOW)
            }
            Move::Ask(what) => {
                let id = format!("c{}", self.cards.len());
                let asks = what.chars().map(|ask| match ask {
                    'q' => question("q"),
                    'a' => action(&id),
                    'b' => action_on(&id, account("other")),
                    _ => proposal(&id),
                });
                self.end_turn(asks.collect(), NOW)
            }
            Move::Close => {
                let command = Command::CloseThread {
                    roots: &[],
                    thread,
                    routine_active: false,
                };
                decide(command, NOW)
            }
            Move::Reopen => decide(Command::ReopenThread { thread }, NOW),
            Move::Revoke(connection) => {
                let rule = &self.rules[connection];
                let by = owner();
                decide(Command::Revoke { rule, by }, NOW)
            }
            Move::Decide(card, verdict) => {
                let shown = &self.cards[card].digest;
                self.verdict(card, *verdict, "owner", shown, NOW)
            }
            Move::Wrong(card, verdict, wrong) => {
                let shown = &self.cards[card].digest;
                match *wrong {
                    "person" => self.verdict(card, *verdict, "somebody", shown, NOW),
                    "digest" => self.verdict(card, *verdict, "owner", "another", NOW),
                    _ => self.verdict(card, *verdict, "owner", shown, LATE),
                }
            }
            Move::Start(card, contract, now) => {
                let offer = contract.map(|contract| Offer::new(kind(contract), RUN_MS).unwrap());
                let offer = offer.as_ref();
                let rule = self.rule_for(card);
                let step = OnCard::Start {
                    claim: claim("mine"),
                    offer,
                    rule,
                };
                self.on_card(card, step, *now)
            }
            Move::End(card, report, now) => {
                let (report, end) = (report.clone(), self.card_ends.get(card));
                self.on_card(card, OnCard::End { report, end }, *now)
            }
            Move::Lose(card, why) => {
                let (claim, why) = (claim("mine"), *why);
                self.on_card(card, OnCard::Lose { claim, why }, NOW)
            }
            Move::Meddle(card) => {
                let (claim, why) = (claim("other"), Gone::HostRestarted);
                self.on_card(card, OnCard::Lose { claim, why }, NOW)
            }
            Move::CancelCard(card, by) => {
                let by = PersonId::new(*by).unwrap();
                self.on_card(card, OnCard::Cancel { by }, NOW)
            }
            Move::ExpireCard(card, now) => self.on_card(card, OnCard::Expire, *now),
            Move::Answer(question, answer) => self.answer(question, "owner", answer, NOW),
            Move::WrongAnswer(question, wrong) => match *wrong {
                "person" => self.answer(question, "somebody", "go", NOW),
                "option" => self.answer(question, "owner", "neither", NOW),
                _ => self.answer(question, "owner", "go", LATE),
            },
            Move::ExpireQuestion(question, now) => {
                self.on_question(question, OnQuestion::Expire, *now)
            }
        }
    }

    /// The world after the commit. It fails when a row contradicts an earlier one.
    fn after(&self, step: &Move, decision: Decision) -> Self {
        let mut next = self.clone();
        let Decision::Commit {
            rows,
            effects,
            reply,
        } = decision
        else {
            return next;
        };
        let asks = self.thread.asks().len() + ASKS_MAX;
        assert!(rows.len() <= self.thread.queue().len() + asks + 5);
        if let Move::Decide(card, Verdict::Approve | Verdict::ApproveAlways) = step {
            next.allowed.insert(card.clone());
        }
        if matches!(step, Move::Standing(Standing::Suspended)) {
            let approved = self.thread.asks().iter().filter_map(|ask| match ask {
                Ask::Card { card, step, .. } if !matches!(step, Step::Pending { .. }) => Some(card),
                _ => None,
            });
            next.outdated.extend(approved.cloned());
            next.old_questions.extend(self.questions.keys().cloned());
        }
        for row in rows {
            match row {
                Row::Bot(bot) => next.bot = bot,
                Row::Thread(thread) => next.thread = thread,
                Row::WorkingState(_) => {}
                Row::Turn(turn) => {
                    self.check_follow_up(step, &turn);
                    assert_eq!(next.turns.insert(turn.id.clone(), turn), None, "{step:?}");
                }
                Row::TurnEnd(end) => assert!(next.ended.insert(end.turn), "{step:?}"),
                Row::Card(card) => {
                    let covered = self.allows(&card.proposal);
                    if covered && matches!(card.proposal, Proposal::Action(_)) {
                        next.allowed.insert(card.id.clone());
                    }
                    assert_eq!(next.cards.insert(card.id.clone(), card), None, "{step:?}");
                }
                Row::CardEnd(end) => {
                    if let Some(old) = next.card_ends.insert(end.card.clone(), end.clone()) {
                        // Only what nobody knew changes, once, and nothing else with it.
                        let Move::End(_, report, at) = step else {
                            panic!("{step:?}")
                        };
                        let (mut learned, at) = (old, self.clock(*at));
                        let CardEnding::Approved { outcome, .. } = &mut learned.ending else {
                            panic!("{step:?}")
                        };
                        let ActionOutcome::Unknown { later, .. } = outcome else {
                            panic!("{step:?}")
                        };
                        assert_eq!(*later, Later::Open, "{step:?}");
                        let report = report.clone();
                        *later = Later::Learned { at, report };
                        assert_eq!(learned, end, "{step:?}");
                    }
                }
                Row::Question(question) => {
                    if !self.is_wanted() {
                        next.old_questions.insert(question.id.clone());
                    }
                    let old = next.questions.insert(question.id.clone(), question);
                    assert_eq!(old, None, "{step:?}");
                }
                Row::QuestionEnd(end) => {
                    let old = next.question_ends.insert(end.question.clone(), end);
                    assert_eq!(old, None, "{step:?}");
                }
                Row::Rule(rule) => {
                    // Only a word of the owner about this very card or rule changes a rule.
                    let asked = match step {
                        Move::Decide(card, verdict) => {
                            let proposal = &self.cards[card].proposal;
                            rule.target() == target(proposal)
                                && matches!(
                                    (verdict, proposal),
                                    (Verdict::Approve, Proposal::Rule { .. })
                                        | (Verdict::ApproveAlways, Proposal::Action(_))
                                )
                        }
                        Move::Revoke(of) => !rule.is_allowed() && connection(rule.target()) == *of,
                        _ => false,
                    };
                    assert!(asked, "{step:?} {rule:?}");
                    assert_eq!(*rule.scope(), Scope::Bot(self.bot.id().clone()));
                    assert_eq!(*rule.owner(), owner());
                    next.rules.insert(connection(rule.target()), rule);
                }
                Row::Root(root) => {
                    // An answer belongs to the work that asked.
                    let row = serde_json::to_value(&root).unwrap();
                    let answers = matches!(step, Move::Answer(..));
                    assert!(!answers || row["of_main"] == true, "{step:?}");
                }
                Row::Slots(_) | Row::Reactions(_) | Row::Routine(_) | Row::OpenRoutines(_) => {}
                Row::Receipt(_) => panic!("only `decide_once` writes receipts"),
            }
        }
        if let Reply::Act { card, .. } = reply {
            assert!(self.allowed.contains(&card), "{step:?} {self:?}");
            assert!(matches!(step, Move::Start(_, Some("1"), NOW)), "{step:?}");
            assert!(!self.outdated.contains(&card), "{step:?} {self:?}");
            assert_eq!(self.bot.standing(), Standing::Active);
            let by_rule = self.thread.asks().iter().any(|ask| {
                matches!(ask, Ask::Card { card: id, step: Step::Approved { approval }, .. }
                    if *id == card && approval.by != Approver::Owner)
            });
            assert!(!by_rule || self.allows(&self.cards[&card].proposal));
            assert!(next.acted.insert(card), "{step:?} {self:?}");
        }
        for effect in effects {
            if let Effect::StopAction { card } = effect {
                assert!(self.acted.contains(&card), "{step:?}");
                assert!(
                    matches!(step, Move::Close | Move::CancelCard(..)),
                    "{step:?}"
                );
            }
        }
        next
    }

    fn set_rule(&mut self, rule: serde_json::Value) {
        let rule: Rule = serde_json::from_value(rule).unwrap();
        self.rules.insert(connection(rule.target()), rule);
    }

    /// Whether the owner stopped neither the turn that runs, nor the Bot since that turn started.
    fn is_wanted(&self) -> bool {
        let bot = serde_json::to_value(&self.bot).unwrap();
        let running = self.thread.running();
        running.is_some_and(|turn| {
            !turn.cancelling && bot["stopped_at"].as_u64().is_none_or(|at| turn.since > at)
        })
    }

    /// Whether the owner allows the action on this very account for good.
    fn allows(&self, proposal: &Proposal) -> bool {
        let rule = self.rules.get(&connection(target(proposal)));
        rule.is_some_and(Rule::is_allowed)
    }

    /// What the turn that follows an ask carries.
    fn check_follow_up(&self, step: &Move, turn: &Turn) {
        let about = match &turn.source {
            Source::Action { card } => {
                // It would go on with work from before the stop.
                assert!(!self.outdated.contains(card), "{step:?} {self:?}");
                &self.cards[card].about
            }
            Source::Answer { question } => {
                let by_owner = matches!(step, Move::Answer(..));
                let is_old = self.old_questions.contains(question);
                assert!(by_owner || !is_old, "{step:?} {self:?}");
                &self.questions[question].about
            }
            _ => return,
        };
        if matches!(step, Move::Answer(..)) {
            assert_eq!(turn.authority, Authority::Owner);
            assert_eq!(turn.root, turn.id);
        } else {
            // Nobody but the owner can raise it, and the same budget pays.
            assert_eq!(turn.authority, about.authority, "{step:?}");
            assert_eq!(turn.root, about.root, "{step:?}");
        }
    }

    fn check(&self) {
        let (mut cards, mut questions) = (BTreeSet::new(), BTreeSet::new());
        let mut statuses = [None, None];
        for ask in self.thread.asks() {
            match ask {
                Ask::Card { card, step, .. } => {
                    assert!(cards.insert(card), "{self:?}");
                    let pending = matches!(step, Step::Pending { .. });
                    assert!(pending || self.allowed.contains(card), "{self:?}");
                    if pending {
                        statuses[1].get_or_insert(card.as_str());
                    }
                }
                Ask::Question { question, .. } => {
                    assert!(questions.insert(question), "{self:?}");
                    statuses[0].get_or_insert(question.as_str());
                }
            }
        }
        // Each card and question is open or has one end.
        let ended = |id: &CardId| self.card_ends.contains_key(id);
        assert!(!cards.iter().any(|id| ended(id)), "{self:?}");
        cards.extend(self.card_ends.keys());
        assert_eq!(cards, self.cards.keys().collect(), "{self:?}");
        let ended = |id: &QuestionId| self.question_ends.contains_key(id);
        assert!(!questions.iter().any(|id| ended(id)), "{self:?}");
        questions.extend(self.question_ends.keys());
        assert_eq!(questions, self.questions.keys().collect(), "{self:?}");
        // An end says that an action happened only if somebody carried it out.
        for (id, end) in &self.card_ends {
            let started = match &end.ending {
                CardEnding::Approved { outcome, .. } => {
                    let of_rule = matches!(self.cards[id].proposal, Proposal::Rule { .. });
                    assert!(self.allowed.contains(id), "{self:?}");
                    !of_rule && !matches!(outcome, ActionOutcome::NotRun { .. })
                }
                CardEnding::Rejected | CardEnding::Expired => false,
            };
            assert_eq!(started, self.acted.contains(id), "{self:?}");
        }
        // Each turn waits, runs or has ended.
        let queue = self.thread.queue().iter().map(|queued| &queued.turn);
        let running = self.thread.running().map(|running| &running.turn);
        let mut turns: Vec<&TurnId> = queue.chain(running).chain(&self.ended).collect();
        turns.sort();
        assert_eq!(turns, self.turns.keys().collect::<Vec<_>>(), "{self:?}");
        if self.thread.is_open() {
            let shown = match self.thread.status(&Live::default()) {
                Status::NeedsYou(Need::Question { question }) => [Some(question.to_string()), None],
                Status::NeedsYou(Need::Card { card }) => [None, Some(card.to_string())],
                _ => [None, None],
            };
            let first = match statuses {
                [Some(question), _] => [Some(question.to_owned()), None],
                [None, card] => [None, card.map(str::to_owned)],
            };
            assert_eq!(shown, first, "{self:?}");
        }
        let row = serde_json::to_value(&self.thread).unwrap();
        assert_eq!(serde_json::from_value::<Thread>(row).unwrap(), self.thread);
    }
}

fn root(id: &TurnId) -> Root {
    let row = json!({ "id": id, "of_main": true, "spent": { "ms": 0, "tokens": 0 }, "running": {},
        "limits": { "ms": null, "tokens": null }, "opened": 0, "messages": 0, "continued": {} });
    serde_json::from_value(row).unwrap()
}

/// The slots of the Bot and of its device, with the thread in them or not.
fn slots(taken: bool) -> [Slots; 2] {
    let device = SlotsOf::Device(InstallationId::new("device").unwrap());
    [SlotsOf::Bot(BotId::new("bot").unwrap()), device].map(|of| {
        let mut row = serde_json::to_value(Slots::new(of)).unwrap();
        if taken {
            row["holders"] = json!([{ "by": "thread", "id": "thread" }]);
        }
        serde_json::from_value(row).unwrap()
    })
}

/// Checks one state and each step from it, and returns where the steps lead.
fn after_each_step(world: &World, bounds: Bounds) -> Vec<World> {
    world.check();
    let mut after = Vec::new();
    for step in world.steps(bounds) {
        let decision = world.decide(&step);
        // What the wrong person says, or what the owner says about something else or too late,
        // changes nothing in any state.
        let wrong = match &step {
            Move::Wrong(..) | Move::WrongAnswer(..) | Move::Meddle(_) => true,
            Move::CancelCard(_, by) => *by != "owner",
            _ => false,
        };
        let Ok(decision) = decision else { continue };
        if wrong {
            let quiet = matches!(decision, Decision::Unchanged(_));
            let late = matches!(
                &step,
                Move::Wrong(_, _, "time") | Move::WrongAnswer(_, "time")
            );
            assert!(quiet && late, "{step:?} {world:?}");
            continue;
        }
        let next = world.after(&step, decision);
        if next.turns.len() <= bounds.turns && next != *world {
            after.push(next);
        }
    }
    after
}

/// Goes from all states of one distance to those of the next, on several threads.
fn walk(start: World, bounds: Bounds) -> usize {
    let mut seen = HashSet::from([start.clone()]);
    let mut open = vec![start];
    while !open.is_empty() {
        let part = open.len().div_ceil(8);
        let after: Vec<Vec<World>> = thread::scope(|scope| {
            let walk_part = |part: &[World]| {
                let after = part.iter().flat_map(|world| after_each_step(world, bounds));
                after.collect::<HashSet<_>>().into_iter().collect()
            };
            let walkers: Vec<_> = open
                .chunks(part)
                .map(|part| scope.spawn(move || walk_part(part)))
                .collect();
            let after = walkers.into_iter().map(|walker| walker.join().unwrap());
            after.collect()
        });
        open = after.into_iter().flatten().collect();
        open.retain(|world| seen.insert(world.clone()));
    }
    seen.len()
}

#[test]
fn an_action_happens_once_and_only_as_the_owner_approved_it() {
    let bounds = Bounds {
        turns: 3,
        cards: 1,
        questions: 1,
    };
    let states = walk(World::new(Authority::Bot), bounds);
    assert!(states > 10_000, "{states}");
}

/// The first card can make a rule that covers the second one.
#[test]
fn a_rule_comes_only_from_the_owner_and_ends_with_the_owners_word() {
    let bounds = Bounds {
        turns: 3,
        cards: 2,
        questions: 0,
    };
    let states = walk(World::new(Authority::Bot), bounds);
    assert!(states > 10_000, "{states}");
}

#[test]
fn content_from_outside_can_ask_but_not_act() {
    let world = World::new(Authority::Outside);
    let asks = vec![question("q"), action("a"), proposal("r")];
    let decision = world.end_turn(asks, NOW).unwrap();
    let Decision::Commit { rows, .. } = &decision else {
        panic!()
    };
    let refused = rows.iter().find_map(|row| match row {
        Row::TurnEnd(end) => Some(end.refused.clone()),
        _ => None,
    });
    let outside = |wanted| Refused {
        wanted,
        why: WhyNot::FromOutside,
    };
    let send = Wanted::Action {
        action: "send".into(),
        summary: "Send".into(),
    };
    let rule = Wanted::Rule {
        action: "send".into(),
        reason: "You always say yes".into(),
    };
    assert_eq!(refused.unwrap(), [outside(send), outside(rule)]);
    // The default answer, which the Bot chose itself, does not lift this.
    let world = world.after(&Move::Ask("q"), decision);
    let q = QuestionId::new("q").unwrap();
    // The owner can see where it comes from.
    assert_eq!(world.questions[&q].about.authority, Authority::Outside);
    let step = Move::ExpireQuestion(q, LATE);
    let world = world.after(&step, world.decide(&step).unwrap());
    let next = &world.turns[&world.thread.next().unwrap().turn];
    assert_eq!(next.authority, Authority::Outside);
}

#[test]
fn a_question_from_before_a_stop_waits_for_the_owner() {
    let q = QuestionId::new("q").unwrap();
    let world = World::new(Authority::Bot).step(&Move::Ask("q"));
    let world = world.step(&Move::Standing(Standing::Suspended));
    let world = world.step(&Move::Standing(Standing::Active));
    let turns = world.turns.len();
    let world = world.step(&Move::ExpireQuestion(q.clone(), LATE));
    assert_eq!((world.turns.len(), world.thread.asks().len()), (turns, 1));
    assert_eq!(world.thread.question_due_at(), None);
    let late = world.answer(&q, "owner", "go", LATE + 1).unwrap();
    let answered = world.after(&Move::Answer(q, "go"), late);
    assert_eq!(answered.turns.len(), turns + 1);
}

#[test]
fn a_default_answer_waits_its_turn_in_the_main_thread_until_the_owner_writes() {
    let order = |world: &World| -> Vec<String> {
        let queue = world.thread.queue().iter();
        queue.map(|queued| queued.turn.to_string()).collect()
    };
    let expired = |origin: &str| {
        let mut world = World::new(Authority::Bot);
        let mut row = serde_json::to_value(&world.thread).unwrap();
        row["origin"] = json!({ "kind": origin });
        world.thread = serde_json::from_value(row).unwrap();
        let world = world.event(Authority::Bot).step(&Move::Ask("q"));
        world.step(&Move::ExpireQuestion(QuestionId::new("q").unwrap(), LATE))
    };
    assert_eq!(order(&expired("owner")), ["t2", "t1"]);
    let world = expired("main");
    assert_eq!(order(&world), ["t1", "t2"]);
    // The news of another thread comes after it, and so it stays behind it.
    let mut told = serde_json::to_value(root(&turn("t0"))).unwrap();
    told["reports"] = json!({ "bot": "bot", "turns": ["w"], "authority": "bot", "since": NOW,
        "due_at": NOW });
    let told: Root = serde_json::from_value(told).unwrap();
    let report = Command::Report {
        bot: &world.bot,
        main: &world.thread,
        root: &told,
        waiting: None,
        new: turn("t3"),
        limits: &Limits::DEFAULT,
    };
    let world = world.after(&Move::Reopen, decide(report, LATE).unwrap());
    assert_eq!(order(&world), ["t1", "t2", "t3"]);
    let message = json!({ "id": "m", "text": "Now?", "quoted": [], "images": [],
        "received_at": LATE });
    let write = Command::Send {
        bot: &world.bot,
        thread: &world.thread,
        joinable: None,
        new: turn("t4"),
        sender: "owner".into(),
        audience: Audience::DirectOwner,
        message: serde_json::from_value(message).unwrap(),
        coalesce: None,
    };
    let world = world.after(&Move::Reopen, decide(write, LATE).unwrap());
    assert_eq!(order(&world), ["t2", "t3", "t4", "t1"]);
}

/// An approved action brings a turn of its own, and that one tells the main thread. The work of
/// another root does not wait for it.
#[test]
fn the_main_thread_hears_about_work_when_its_actions_ended() {
    let noted = |world: &World| {
        let Decision::Commit { rows, .. } = world.end_turn(vec![], NOW).unwrap() else {
            panic!()
        };
        let root = rows.iter().find_map(|row| match row {
            Row::Root(root) => Some(root.reports().is_some()),
            _ => None,
        });
        root.unwrap()
    };
    let card = CardId::new("c0").unwrap();
    let world = World::new(Authority::Bot).step(&Move::Ask("a"));
    let world = world.step(&Move::Decide(card.clone(), Verdict::Approve));
    let other = world.event(Authority::Bot).step(&Move::Run);
    assert!(noted(&other));
    // The same work goes on beside its action.
    let mut same = other.clone();
    let mut row = serde_json::to_value(&other.thread).unwrap();
    row["running"]["root"] = json!("t0");
    same.thread = serde_json::from_value(row).unwrap();
    same.turns.get_mut(&turn("t1")).unwrap().root = turn("t0");
    assert!(!noted(&same));

    let world = world.step(&Move::Start(card.clone(), Some("1"), NOW));
    let done = ActionReport::Done { result: None };
    let world = world.step(&Move::End(card, done, NOW)).step(&Move::Run);
    assert!(noted(&world));
}

/// The step of the only card after `t0` proposed an action of this kind under this rule.
fn proposed(world: &World, rule: serde_json::Value, kind: Kind) -> Step {
    let mut world = world.clone();
    world.set_rule(rule);
    let NewAsk::Action { id, digest, action } = action("a") else {
        panic!()
    };
    let action = Action { kind, ..action };
    let ask = NewAsk::Action { id, digest, action };
    let Decision::Commit { rows, .. } = world.end_turn(vec![ask], NOW).unwrap() else {
        panic!()
    };
    let thread = rows.iter().find_map(|row| match row {
        Row::Thread(thread) => Some(thread),
        _ => None,
    });
    match &thread.unwrap().asks()[0] {
        Ask::Card { step, .. } => step.clone(),
        ask => panic!("{ask:?}"),
    }
}

#[test]
fn a_rule_covers_only_what_the_owner_allowed() {
    let world = World::new(Authority::Bot);
    let of = |owner: &str, scope: serde_json::Value, action: &str, allowed: Option<&str>| {
        json!({ "owner": owner, "scope": scope, "action": action, "allowed": allowed,
            "target": account("mine"), "changed_at": 0 })
    };
    let rule = |scope, action, allowed| of("owner", scope, action, allowed);
    let mine = || json!({ "bot": "bot" });
    for (rule, by) in [
        (
            rule(mine(), "send", Some("1")),
            Scope::Bot(world.bot.id().clone()),
        ),
        (rule(json!("all"), "send", Some("1")), Scope::All),
    ] {
        let approval = Approval {
            by: Approver::Rule(by),
            at: NOW,
        };
        let at = proposed(&world, rule.clone(), kind("1"));
        assert_eq!(at, Step::Approved { approval });
        // The action means something else now, or the Host wants every one of them to be asked.
        let always_asked = Kind {
            repeatable: false,
            ..kind("1")
        };
        for kind in [kind("2"), always_asked] {
            let at = proposed(&world, rule.clone(), kind);
            assert!(matches!(at, Step::Pending { .. }), "{at:?}");
        }
        // The owner stopped the turn that asks.
        let mut stopped = world.clone();
        let mut row = serde_json::to_value(&world.thread).unwrap();
        row["running"]["cancelling"] = json!(true);
        stopped.thread = serde_json::from_value(row).unwrap();
        let at = proposed(&stopped, rule, kind("1"));
        assert!(matches!(at, Step::Pending { .. }), "{at:?}");
    }
    for rule in [
        of("somebody", mine(), "send", Some("1")),
        of("somebody", json!("all"), "send", Some("1")),
        rule(json!({ "bot": "other" }), "send", Some("1")),
        rule(mine(), "pay", Some("1")),
        rule(mine(), "send", None),
    ] {
        let at = proposed(&world, rule, kind("1"));
        assert!(matches!(at, Step::Pending { .. }), "{at:?}");
    }
}

#[test]
fn an_action_that_must_be_asked_every_time_does_not_start_by_rule() {
    let mut world = World::new(Authority::Bot);
    let rule = json!({ "owner": "owner", "scope": { "bot": "bot" }, "action": "send",
        "target": account("mine"), "allowed": "1", "changed_at": 0 });
    world.set_rule(rule);
    let decision = world.end_turn(vec![action("c0")], NOW).unwrap();
    let by_rule = world.after(&Move::Ask("a"), decision);
    world.rules.clear();
    let decision = world.end_turn(vec![action("c0")], NOW).unwrap();
    let pending = world.after(&Move::Ask("a"), decision);
    let approve = Move::Decide(CardId::new("c0").unwrap(), Verdict::Approve);
    let by_owner = pending.after(&approve, pending.decide(&approve).unwrap());
    // The Host changed the action after the approval.
    let kind = Kind {
        repeatable: false,
        ..kind("1")
    };
    let offer = Offer::new(kind, RUN_MS).unwrap();
    let start = |world: &World| {
        let step = OnCard::Start {
            claim: claim("mine"),
            offer: Some(&offer),
            rule: world.rules.values().next(),
        };
        let card = CardId::new("c0").unwrap();
        let Decision::Commit { rows, reply, .. } = world.on_card(&card, step, NOW).unwrap() else {
            panic!()
        };
        let end = rows.into_iter().find_map(|row| match row {
            Row::CardEnd(end) => Some(end.ending),
            _ => None,
        });
        (end, reply)
    };
    let (end, reply) = start(&by_rule);
    let Some(CardEnding::Approved { outcome, .. }) = end else {
        panic!("{end:?}")
    };
    let why = NotRun::RuleRevoked;
    assert_eq!(
        (outcome, reply),
        (ActionOutcome::NotRun { why }, Reply::Done)
    );
    assert!(matches!(start(&by_owner), (None, Reply::Act { .. })));
}

#[test]
fn only_the_person_who_made_a_rule_changes_it() {
    let row = json!({ "owner": "owner", "scope": "all", "action": "send", "allowed": "1",
        "target": account("mine"), "changed_at": 0 });
    let rule: Rule = serde_json::from_value(row).unwrap();
    let by = || PersonId::new("somebody").unwrap();
    let revoke = Command::Revoke {
        rule: &rule,
        by: by(),
    };
    assert_eq!(decide(revoke, NOW), Err(Refusal::NotTheOwner));
    let allow = Command::Allow {
        rule: Some(&rule),
        by: by(),
        scope: Scope::All,
        kind: &kind("2"),
        target: &account("mine"),
    };
    assert_eq!(decide(allow, NOW), Err(Refusal::WrongRow));
}

/// The id says which account it is. Its label can change, and says nothing about another one.
#[test]
fn a_rule_holds_for_one_account_whatever_it_is_called() {
    let world = World::new(Authority::Bot);
    let rule = |target: &Target| {
        json!({ "owner": "owner", "scope": "all", "action": "send", "target": target,
            "allowed": "1", "changed_at": 0 })
    };
    let named = |id: &str, label: &str| Target::Connection {
        id: id.into(),
        label: label.into(),
    };
    let mine = named("mine", "me");
    let covered = [mine.clone(), named("mine", "me at work")];
    let asked = [named("other", "me"), Target::NoAccount];
    let step = |allowed: &Target, target: &Target| {
        let mut world = world.clone();
        world.set_rule(rule(allowed));
        let decision = world.end_turn(vec![action_on("a", target.clone())], NOW);
        world
            .after(&Move::Ask("a"), decision.unwrap())
            .thread
            .asks()[0]
            .clone()
    };
    let is_asked = |ask: Ask| {
        matches!(
            ask,
            Ask::Card {
                step: Step::Pending { .. },
                ..
            }
        )
    };
    assert!(covered.iter().all(|target| !is_asked(step(&mine, target))));
    assert!(asked.iter().all(|target| is_asked(step(&mine, target))));
    assert!(is_asked(step(&Target::NoAccount, &mine)));
    assert!(!is_asked(step(&Target::NoAccount, &Target::NoAccount)));
}

/// What nobody knew at the deadline comes to the card later. The Bot worked on and is not woken.
#[test]
fn a_late_report_reaches_the_card_and_starts_no_turn() {
    let mut world = World::new(Authority::Bot);
    let card = CardId::new("c0").unwrap();
    for step in [
        Move::Ask("a"),
        Move::Decide(card.clone(), Verdict::Approve),
        Move::Start(card.clone(), Some("1"), NOW),
        Move::ExpireCard(card.clone(), LATE),
    ] {
        world = world.after(&step, world.decide(&step).unwrap());
    }
    let waiting = world.thread.queue().len();
    let failed = ActionReport::Failed {
        error: "x".repeat(ERROR_MAX_CHARS + 1),
    };
    let step = Move::End(card.clone(), failed, LATE + 1);
    let decision = world.decide(&step).unwrap();
    let Decision::Commit { rows, effects, .. } = &decision else {
        panic!()
    };
    let [Row::CardEnd(end)] = rows.as_slice() else {
        panic!("{rows:?}")
    };
    assert!(effects.is_empty());
    let CardEnding::Approved { outcome, .. } = &end.ending else {
        panic!("{end:?}")
    };
    let report = ActionReport::Failed {
        error: "x".repeat(ERROR_MAX_CHARS),
    };
    let later = Later::Learned {
        at: LATE + 1,
        report,
    };
    let why = Lost::Deadline;
    assert_eq!(*outcome, ActionOutcome::Unknown { why, later });
    assert_eq!(world.thread.queue().len(), waiting);
}

/// A question of a stopped Bot stays late. It does not hide the time of a card.
#[test]
fn questions_and_cards_have_times_of_their_own() {
    let world = World::new(Authority::Bot);
    let decision = world
        .end_turn(vec![question("q"), action("c0")], NOW)
        .unwrap();
    let world = world.after(&Move::Ask("qa"), decision);
    let due = |world: &World| (world.thread.question_due_at(), world.thread.card_due_at());
    let question_due = Some(NOW + Choices::DEFAULT_AFTER_MIN_MS);
    assert_eq!(due(&world), (question_due, Some(NOW + CARD_MS)));
    let card = CardId::new("c0").unwrap();
    let step = Move::Decide(card.clone(), Verdict::Approve);
    let world = world.after(&step, world.decide(&step).unwrap());
    assert_eq!(due(&world), (question_due, Some(NOW + APPROVAL_MS)));
    let step = Move::Start(card, Some("1"), NOW);
    let world = world.after(&step, world.decide(&step).unwrap());
    assert_eq!(due(&world), (question_due, Some(NOW + RUN_MS)));
}

#[test]
fn a_repeated_start_does_not_act_again() {
    let mut world = World::new(Authority::Bot);
    let card = CardId::new("c0").unwrap();
    for step in [Move::Ask("a"), Move::Decide(card.clone(), Verdict::Approve)] {
        let decision = world.decide(&step).unwrap();
        world = world.after(&step, decision);
    }
    let click = Move::Decide(card.clone(), Verdict::Approve);
    assert!(matches!(
        world.decide(&click),
        Ok(Decision::Unchanged(Reply::Done))
    ));
    let offer = Offer::new(kind("1"), RUN_MS).unwrap();
    let ask = |receipt| {
        let step = OnCard::Start {
            claim: claim("mine"),
            offer: Some(&offer),
            rule: None,
        };
        let command = Command::Card {
            bot: &world.bot,
            thread: &world.thread,
            card: &world.cards[&card],
            root: None,
            new: turn("new"),
            step,
        };
        let request = Request {
            key: "key",
            digest: "digest",
            receipt,
        };
        decide_once(request, command, NOW).unwrap()
    };
    let Decision::Commit { rows, reply, .. } = ask(None) else {
        panic!()
    };
    let until = NOW + RUN_MS;
    assert_eq!(
        reply,
        Reply::Act {
            card: card.clone(),
            until
        }
    );
    let Some(Row::Receipt(receipt)) = rows.last() else {
        panic!("{rows:?}")
    };
    assert_eq!(ask(Some(receipt)), Decision::Unchanged(Reply::Done));
}

#[test]
fn an_open_ask_keeps_a_place_for_its_answer() {
    let mut world = World::new(Authority::Bot);
    let asks = |count: usize| (0..count).map(|n| question(&format!("q{n}"))).collect();
    let decision = world.end_turn(asks(ASKS_MAX + 1), NOW).unwrap();
    let Decision::Commit { rows, .. } = &decision else {
        panic!()
    };
    let refused = rows.iter().find_map(|row| match row {
        Row::TurnEnd(end) => Some(end.refused.clone()),
        _ => None,
    });
    let wanted = Wanted::Question { text: "Go?".into() };
    let why = WhyNot::TooMany;
    assert_eq!(refused.unwrap(), [Refused { wanted, why }]);
    world = world.after(&Move::Ask("q"), decision);
    assert_eq!(world.thread.asks().len(), ASKS_MAX);
    let mut trigger = |id: String| {
        let command = Command::Trigger {
            bot: &world.bot,
            thread: &world.thread,
            new: turn(&id),
            request: "event".into(),
            authority: Authority::Bot,
            audience: Audience::DirectOwner,
            work_class: WorkClass::Maintenance,
        };
        let decision = decide(command, NOW)?;
        world = world.after(&Move::Reopen, decision);
        Ok(())
    };
    for place in ASKS_MAX..QUEUE_MAX {
        trigger(format!("e{place}")).unwrap();
    }
    assert_eq!(trigger("one more".into()), Err(Refusal::QueueFull));
    for question in world.questions.keys().cloned().collect::<Vec<_>>() {
        let step = Move::Answer(question, "go");
        let decision = world.decide(&step).unwrap();
        world = world.after(&step, decision);
    }
    assert_eq!(world.thread.queue().len(), QUEUE_MAX);
}

#[test]
fn silent_card_end_reports_post_stop_untold_root_and_requires_root_row() {
    let card_a = CardId::new("c0").unwrap();
    let card_b = CardId::new("c1").unwrap();
    let world = World::new(Authority::Bot);
    let decision = world
        .end_turn(vec![action("c0"), action("c1")], NOW)
        .unwrap();
    let world = world.after(&Move::Ask("a"), decision);
    let world = world
        .step(&Move::Decide(card_a.clone(), Verdict::Approve))
        .step(&Move::Start(card_a.clone(), Some("1"), NOW));

    // Stop and resume Bot after Card A was approved.
    let stop = Command::SetStanding {
        bot: &world.bot,
        standing: Standing::Suspended,
    };
    let Decision::Commit { rows, .. } = decide(stop, NOW + 10).unwrap() else {
        panic!()
    };
    let bot = rows
        .into_iter()
        .find_map(|row| match row {
            Row::Bot(bot) => Some(bot),
            _ => None,
        })
        .unwrap();
    let resume = Command::SetStanding {
        bot: &bot,
        standing: Standing::Active,
    };
    let Decision::Commit { rows, .. } = decide(resume, NOW + 20).unwrap() else {
        panic!()
    };
    let mut world = world;
    world.bot = rows
        .into_iter()
        .find_map(|row| match row {
            Row::Bot(bot) => Some(bot),
            _ => None,
        })
        .unwrap();

    // Reject Card B after resume, then finish its follow-up turn while Card A still acts.
    let world = world
        .step(&Move::Decide(card_b, Verdict::Reject))
        .step(&Move::Run);
    let Decision::Commit { rows, .. } = world.end_turn(vec![], NOW + 40).unwrap() else {
        panic!()
    };
    let mut thread = world.thread.clone();
    let mut root_t0 = root(&turn("t0"));
    for row in rows {
        match row {
            Row::Thread(next) => thread = next,
            Row::Root(next) => root_t0 = next,
            _ => {}
        }
    }
    assert!(thread.untold_roots().contains(&turn("t0")));
    assert!(root_t0.reports().is_none());

    let end_card = |root| {
        decide(
            Command::Card {
                bot: &world.bot,
                thread: &thread,
                card: &world.cards[&card_a],
                root,
                new: turn("unused"),
                step: OnCard::End {
                    report: ActionReport::Done { result: None },
                    end: None,
                },
            },
            NOW + 50,
        )
    };
    assert_eq!(end_card(None), Err(Refusal::WrongRow));
    let Decision::Commit { rows, .. } = end_card(Some(&root_t0)).unwrap() else {
        panic!()
    };
    let told = rows
        .into_iter()
        .find_map(|row| match row {
            Row::Root(root) => Some(root),
            _ => None,
        })
        .expect("silent card end must report post-stop untold root");
    let reports = told.reports().expect("root must carry reports");
    assert_eq!(reports.turns, [turn("t1")]);
}
