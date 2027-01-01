//! What a turn answers, as the rules take it.

use super::{data, name};
use crate::rules::{
    AnswerOption, Answers, Choices, Deed, DefaultAnswer, Edit, Message, NewAsk, Prompt, Source,
    Title, Turn, WorkingStateInput,
};
use crate::{CardId, QuestionId, ThreadId, TurnId};
use byok_host::schedule::Schedule;
use byok_wire::v10::ResultContract;
use byok_wire::v10::offer::{Offer, TerminalProjection};
use byok_wire::v10::terminal::ResultDocument;
use serde::Deserialize;
use serde_json::json;
use serde_json::value::RawValue;
use std::collections::BTreeMap;

/// The result breaks the contract that its offer names. The turn failed, and its text stays.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("{0}")]
pub struct Unfit(String);

fn unfit(error: impl ToString) -> Unfit {
    Unfit(error.to_string())
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Requests {
    status_note: Option<String>,
    ask_user: Option<AskUser>,
    #[serde(default)]
    open_thread: Vec<OpenThread>,
    #[serde(default)]
    message_thread: Vec<MessageThread>,
    #[serde(default)]
    retitle_thread: Vec<RetitleThread>,
    #[serde(default)]
    retarget_thread: Vec<RetargetThread>,
    #[serde(default)]
    forward_to_thread: Vec<ForwardToThread>,
    #[serde(default)]
    react: Vec<React>,
    #[serde(default)]
    create_routine: Vec<CreateRoutine>,
    #[serde(default)]
    update_routine: Vec<UpdateRoutine>,
    #[serde(default)]
    cancel_routine: Vec<CancelRoutine>,
    continue_thread: Option<ContinueThread>,
    #[serde(default)]
    confirmable_action: Vec<ConfirmableAction>,
    propose_rule: Option<ProposeRule>,
    working_state: Option<WorkingStateInput>,
}

#[derive(Deserialize)]
struct ConfirmableAction {
    action: String,
    account: Option<String>,
    summary: String,
    draft: Box<RawValue>,
}

#[derive(Deserialize)]
struct ProposeRule {
    action: String,
    account: Option<String>,
    reason: String,
}

/// What a turn asked for.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Asked {
    pub note: Option<String>,
    pub question: Option<NewAsk>,
    pub proposals: Vec<Proposed>,
    pub deeds: Vec<Deed>,
    pub working_state: Option<WorkingStateInput>,
    /// Requests that name nothing, for the Bot.
    pub unfit: Vec<String>,
}

/// An action that the Bot wants, before the Host knows whether it fits.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Proposed {
    pub id: CardId,
    pub action: String,
    pub account: Option<String>,
    pub what: Proposal,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Proposal {
    /// The draft is JSON, as the owner sees it and as it is carried out.
    Action { summary: String, draft: String },
    /// To allow the action for good.
    Rule { reason: String },
}

#[derive(Deserialize)]
#[serde(tag = "answerKind", rename_all = "snake_case")]
enum AskUser {
    Text {
        question: String,
    },
    SingleChoice {
        question: String,
        options: Vec<AnswerOption>,
        recommended: String,
        undoable: bool,
        expires: Option<Expires>,
    },
}

#[derive(Deserialize)]
struct Expires {
    minutes: u64,
    default: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct OpenThread {
    local_id: String,
    title: String,
    request: String,
    provider: String,
    reason: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct CreateRoutine {
    local_id: String,
    schedule: Schedule,
    prompt: Prompt,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct UpdateRoutine {
    routine_id: String,
    schedule: Option<Schedule>,
    prompt: Option<Prompt>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct CancelRoutine {
    routine_id: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct MessageThread {
    thread_id: String,
    text: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RetitleThread {
    thread_id: String,
    title: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RetargetThread {
    thread_id: String,
    provider: String,
    reason: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ForwardToThread {
    message_ref: String,
    thread_id: String,
    note: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct React {
    message_ref: String,
    emoji: String,
}

#[derive(Deserialize)]
struct ContinueThread {
    request: String,
}

/// Reads the result of `turn` after a check against the contract of its own offer. Every new
/// identifier comes from the turn and the place in the result, so a second reading gives the same
/// ones, and a model cannot choose one.
pub fn read_answer(
    turn: &Turn,
    offer: &Offer,
    document: Option<&ResultDocument>,
) -> Result<Asked, Unfit> {
    let Some(document) = document else {
        return Ok(Asked::default());
    };
    let Some(TerminalProjection::ResultDocument { contract, schema }) =
        &offer.terms().terminal_projection
    else {
        return Err(Unfit("the offer asks for no result".into()));
    };
    let contract = ResultContract::new(contract, schema.clone()).map_err(unfit)?;
    let document = contract.admit(document.json().clone()).map_err(|found| {
        let found: Vec<String> = found.iter().map(ToString::to_string).collect();
        Unfit(found.join("; "))
    })?;
    let mut requests: Requests = serde_json::from_str(&document.json().to_text()).map_err(unfit)?;
    let question = requests.ask_user.take().map(|ask| question(&turn.id, ask));
    let mut unfit = Vec::new();
    Ok(Asked {
        note: requests.status_note.take(),
        question: question.transpose()?,
        proposals: proposals(&turn.id, &mut requests)?,
        working_state: requests.working_state.take(),
        deeds: deeds(turn, requests, &mut unfit)?,
        unfit,
    })
}

fn proposals(turn: &TurnId, requests: &mut Requests) -> Result<Vec<Proposed>, Unfit> {
    let id = |what, index| CardId::new(name(turn.as_str(), what, index)).map_err(unfit);
    let mut proposals = Vec::new();
    let actions = std::mem::take(&mut requests.confirmable_action);
    for (index, item) in actions.into_iter().enumerate() {
        proposals.push(Proposed {
            id: id("action", index)?,
            action: item.action,
            account: item.account,
            what: Proposal::Action {
                summary: item.summary,
                draft: item.draft.get().into(),
            },
        });
    }
    if let Some(rule) = requests.propose_rule.take() {
        proposals.push(Proposed {
            id: id("rule", 0)?,
            action: rule.action,
            account: rule.account,
            what: Proposal::Rule {
                reason: rule.reason,
            },
        });
    }
    Ok(proposals)
}

fn question(turn: &TurnId, ask: AskUser) -> Result<NewAsk, Unfit> {
    let id = QuestionId::new(name(turn.as_str(), "question", 0)).map_err(unfit)?;
    let (text, answers) = match ask {
        AskUser::Text { question } => (question, Answers::Text),
        AskUser::SingleChoice {
            question,
            options,
            recommended,
            undoable,
            expires,
        } => {
            let default = expires.map(|expires| DefaultAnswer {
                option: expires.default,
                after_ms: expires.minutes * 60_000,
            });
            let choices = Choices::new(options, recommended, undoable, default);
            (question, Answers::Choice(choices.map_err(unfit)?))
        }
    };
    Ok(NewAsk::Question { id, text, answers })
}

fn deeds(of: &Turn, requests: Requests, unfit_items: &mut Vec<String>) -> Result<Vec<Deed>, Unfit> {
    let turn = &of.id;
    let new_turn = |what: &str, index| TurnId::new(name(turn.as_str(), what, index)).map_err(unfit);
    let title = |title: String| Title::new(title).map_err(unfit);
    let mut opened = BTreeMap::new();
    let mut deeds = Vec::new();
    // A thread is there before something is done with it, and has its model before it has work.
    for (index, open) in requests.open_thread.into_iter().enumerate() {
        let thread = ThreadId::new(name(turn.as_str(), "thread", index)).map_err(unfit)?;
        opened.insert(open.local_id, thread.clone());
        deeds.push(Deed::Open {
            thread,
            turn: new_turn("open", index)?,
            title: title(open.title)?,
            provider: open.provider,
            reason: open.reason,
            request: open.request,
            work_class: None,
        });
    }
    let mut planned = Vec::new();
    for (index, item) in requests.create_routine.into_iter().enumerate() {
        let thread = ThreadId::new(name(turn.as_str(), "routine", index)).map_err(unfit)?;
        opened.insert(item.local_id, thread.clone());
        planned.push(Deed::Plan {
            thread,
            schedule: item.schedule,
            prompt: item.prompt,
        });
    }
    let updated = requests.update_routine.into_iter().map(|item| {
        let (schedule, prompt) = (item.schedule, item.prompt);
        (item.routine_id, Edit::Change { schedule, prompt })
    });
    let ended = requests.cancel_routine.into_iter();
    let ended = ended.map(|item| (item.routine_id, Edit::End));
    let named = |id: String| {
        if let Some(thread) = opened.get(&id) {
            return Ok(thread.clone());
        }
        // It becomes the key of a row, and not every database takes every character.
        if !id.bytes().all(|byte| byte.is_ascii_graphic()) {
            return Err(Unfit("an id is not one of the state of the Host".into()));
        }
        ThreadId::new(id).map_err(unfit)
    };
    // One that ends makes room for a new one.
    for (id, edit) in ended.chain(updated) {
        let thread = named(id)?;
        deeds.push(Deed::EditRoutine { thread, edit });
    }
    deeds.extend(planned);
    for item in requests.retitle_thread {
        deeds.push(Deed::Rename {
            thread: named(item.thread_id)?,
            title: title(item.title)?,
        });
    }
    for item in requests.retarget_thread {
        deeds.push(Deed::Retarget {
            thread: named(item.thread_id)?,
            provider: item.provider,
            reason: item.reason,
        });
    }
    let mut message = |number: String| {
        let found = message(of, &number).map(|message| message.id.clone());
        if found.is_none() {
            unfit_items.push(data(&json!({
                "messageRef": number, "why": "the owner sent no message with this number in this turn",
            })));
        }
        found
    };
    for (index, item) in requests.forward_to_thread.into_iter().enumerate() {
        if let Some(message) = message(item.message_ref) {
            deeds.push(Deed::Forward {
                thread: named(item.thread_id)?,
                turn: new_turn("forward", index)?,
                message,
                note: item.note,
                work_class: None,
            });
        }
    }
    for item in requests.react {
        if let Some(message) = message(item.message_ref) {
            deeds.push(Deed::React {
                turn: turn.clone(),
                message,
                emoji: item.emoji,
            });
        }
    }
    for (index, item) in requests.message_thread.into_iter().enumerate() {
        deeds.push(Deed::Message {
            thread: named(item.thread_id)?,
            turn: new_turn("message", index)?,
            text: item.text,
            work_class: None,
        });
    }
    if let Some(next) = requests.continue_thread {
        deeds.push(Deed::Continue {
            turn: new_turn("continue", 0)?,
            request: next.request,
        });
    }
    Ok(deeds)
}

/// A model names a message of its turn by the number that it has there.
fn message<'a>(turn: &'a Turn, number: &str) -> Option<&'a Message> {
    let Source::Owner { messages, .. } = &turn.source else {
        return None;
    };
    messages.get(number.parse::<usize>().ok()?.checked_sub(1)?)
}
