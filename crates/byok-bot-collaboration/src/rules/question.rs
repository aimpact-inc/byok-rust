//! Questions of a Bot to the owner.

use super::ask::{About, follow};
use super::{Authority, Bot, Decision, Refusal, Reply, Root, Row, Source, Thread, commit};
use crate::{PersonId, QuestionId, TurnId};
use serde::{Deserialize, Serialize};

/// What the Bot asked. It is written once. The thread row says whether it is open, and
/// [`QuestionEnd`] how it ended.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Question {
    pub id: QuestionId,
    pub about: About,
    pub text: String,
    pub answers: Answers,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "answers", rename_all = "snake_case")]
pub enum Answers {
    /// Any text that is not blank.
    Text,
    Choice(Choices),
}

/// Options of which the owner takes one.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Choices {
    options: Vec<AnswerOption>,
    recommended: String,
    /// The owner can take the choice back after it took effect.
    undoable: bool,
    default: Option<DefaultAnswer>,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct AnswerOption {
    pub id: String,
    pub label: String,
    pub consequence: Option<String>,
}

/// The option that holds when the owner does not answer in time.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct DefaultAnswer {
    pub option: String,
    pub after_ms: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("{0} is not valid")]
pub struct ChoicesError(&'static str);

impl Choices {
    pub const DEFAULT_AFTER_MIN_MS: u64 = 5 * 60 * 1000;
    pub const DEFAULT_AFTER_MAX_MS: u64 = 7 * 24 * 60 * 60 * 1000;

    pub fn new(
        options: Vec<AnswerOption>,
        recommended: String,
        undoable: bool,
        default: Option<DefaultAnswer>,
    ) -> Result<Self, ChoicesError> {
        let is_option = |id: &str| options.iter().any(|option| option.id == id);
        let mut ids: Vec<&str> = options.iter().map(|option| option.id.as_str()).collect();
        ids.sort_unstable();
        ids.dedup();
        if options.len() < 2 || ids.len() != options.len() {
            return Err(ChoicesError("options"));
        }
        if !is_option(&recommended) {
            return Err(ChoicesError("recommended"));
        }
        let after = Self::DEFAULT_AFTER_MIN_MS..=Self::DEFAULT_AFTER_MAX_MS;
        let fits = |default: &DefaultAnswer| {
            is_option(&default.option) && after.contains(&default.after_ms)
        };
        if !default.as_ref().is_none_or(fits) {
            return Err(ChoicesError("default"));
        }
        Ok(Self {
            options,
            recommended,
            undoable,
            default,
        })
    }

    pub fn options(&self) -> &[AnswerOption] {
        &self.options
    }

    pub fn recommended(&self) -> &str {
        &self.recommended
    }

    pub fn undoable(&self) -> bool {
        self.undoable
    }

    pub fn default(&self) -> Option<&DefaultAnswer> {
        self.default.as_ref()
    }
}

/// How a question ended. It is written once.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct QuestionEnd {
    pub question: QuestionId,
    pub at: u64,
    pub ending: QuestionEnding,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "ending", rename_all = "snake_case")]
pub enum QuestionEnding {
    Answered {
        /// The text, or the id of the option.
        answer: String,
        by: Answerer,
    },
    /// The thread closed first.
    Closed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Answerer {
    Owner,
    /// Nobody answered in time. The Bot chose this answer itself when it asked.
    Default,
}

#[derive(Clone, Debug)]
pub enum OnQuestion<'a> {
    Answer {
        by: PersonId,
        answer: String,
        /// The end of the question, when the thread does not list it any more.
        end: Option<&'a QuestionEnd>,
    },
    /// Takes the default when its time has come. A question from before a stop of the Bot waits for
    /// the owner instead.
    Expire,
}

impl Question {
    pub(super) fn default(&self) -> Option<&DefaultAnswer> {
        match &self.answers {
            Answers::Text => None,
            Answers::Choice(choices) => choices.default(),
        }
    }

    /// The Bot stopped after it asked. Work from before a stop does not go on by itself, so only the
    /// owner can still answer.
    fn is_from_before_a_stop(&self, bot: &Bot, expires_at: u64) -> bool {
        self.default().is_some_and(|default| {
            bot.has_stopped_since(expires_at.saturating_sub(default.after_ms))
        })
    }

    fn accepts(&self, answer: &str) -> bool {
        match &self.answers {
            Answers::Text => !answer.trim().is_empty(),
            Answers::Choice(choices) => choices.options.iter().any(|option| option.id == answer),
        }
    }
}

pub(super) fn decide(
    bot: &Bot,
    thread: &Thread,
    question: &Question,
    new: TurnId,
    step: OnQuestion<'_>,
    now: u64,
) -> Result<Decision, Refusal> {
    thread.belongs_to(&bot.id)?;
    question.about.is_in(thread)?;
    match step {
        OnQuestion::Answer { by, answer, end } => {
            question.about.asks(&by)?;
            let Some(expires_at) = thread.question(&question.id) else {
                let end = end.filter(|end| end.question == question.id);
                return match &end.ok_or(Refusal::WrongRow)?.ending {
                    QuestionEnding::Answered { answer: given, .. } if *given == answer => {
                        Ok(Decision::Unchanged(Reply::Done))
                    }
                    QuestionEnding::Answered { .. } => Err(Refusal::AlreadyAnswered),
                    QuestionEnding::Closed => Err(Refusal::ThreadClosed),
                };
            };
            let is_late = |at: &u64| *at <= now && !question.is_from_before_a_stop(bot, *at);
            if expires_at.as_ref().is_some_and(is_late) {
                return Err(Refusal::TooLate);
            }
            if !question.accepts(&answer) {
                return Err(Refusal::InvalidAnswer);
            }
            bot.takes_work()?;
            // The owner speaks, so the answer starts a root like any other message.
            let about = About {
                root: new.clone(),
                authority: Authority::Owner,
                ..question.about.clone()
            };
            let rows = vec![Row::Root(Root::new_with_context(
                new.clone(),
                about.of_main,
                about.audience,
                about.work_class,
            ))];
            let answer = (answer, Answerer::Owner);
            answered(thread, question, &about, new, answer, now, rows)
        }
        OnQuestion::Expire => {
            let expires_at = thread.question(&question.id).flatten();
            let expires_at = expires_at.filter(|at| *at <= now).ok_or(Refusal::NotDue)?;
            if question.is_from_before_a_stop(bot, expires_at) {
                let mut next = thread.clone();
                next.drop_default(&question.id);
                return Ok(commit(vec![Row::Thread(next)], Reply::Done));
            }
            let default = question.default().ok_or(Refusal::WrongRow)?;
            bot.takes_work()?;
            // The Bot chose the default itself. So the answer carries no more than the turn that
            // asked: the same authority and the same budget.
            let answer = (default.option.clone(), Answerer::Default);
            answered(
                thread,
                question,
                &question.about,
                new,
                answer,
                now,
                Vec::new(),
            )
        }
    }
}

fn answered(
    thread: &Thread,
    question: &Question,
    about: &About,
    new: TurnId,
    (answer, by): (String, Answerer),
    now: u64,
    mut rows: Vec<Row>,
) -> Result<Decision, Refusal> {
    let mut next = thread.clone();
    next.settle_question(&question.id);
    let id = question.id.clone();
    rows.push(Row::QuestionEnd(QuestionEnd {
        question: id.clone(),
        at: now,
        ending: QuestionEnding::Answered { answer, by },
    }));
    let source = Source::Answer { question: id };
    let reply = Reply::Turn(new.clone());
    follow(next, about, new, source, now, &mut rows)?;
    Ok(commit(rows, reply))
}
