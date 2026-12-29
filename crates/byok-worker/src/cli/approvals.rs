//! The answers for an agent that asks its host before it acts.

use super::turns::Turns;
use crate::tools::Workspace;
use oar::{
    AnswerApprovalOutcome, ApprovalDecision, RawEvent, Record, RequestBody, RequestDirection,
    Session, Subscription, approval_of,
};
use std::sync::Arc;
use tokio::sync::mpsc;

/// The device itself asks for the tools of `servers`, so the agent may call them. It may also change
/// the files of its working directory. The rules of the user have decided about everything else before
/// the agent asks, and nobody is here to answer what they leave open.
pub(super) fn answer(
    session: &Session,
    turns: Arc<Turns>,
    servers: Vec<String>,
    workspace: Workspace,
) -> oar::Result<Subscription> {
    let (asked, mut questions) = mpsc::unbounded_channel();
    let subscription = session.subscribe(Some(&session.start()), move |record| {
        if let Some(question) = question(&record) {
            let _ = asked.send(question);
        }
    })?;
    let session = session.clone();
    // Ends with the subscription.
    tokio::spawn(async move {
        while let Some(Question { id, tool, about }) = questions.recv().await {
            let may = match (&*tool, about) {
                ("use_tool", Some(name)) => is_of(&servers, &name),
                ("write" | "search_replace", Some(path)) => workspace.may_change(&path),
                _ => false,
            };
            let decision = if may {
                ApprovalDecision::AllowOnce
            } else {
                turns.refuse(&tool);
                ApprovalDecision::Reject { reason: None }
            };
            let answered = session.answer_approval(&id, decision).await;
            if matches!(answered, AnswerApprovalOutcome::Rejected { .. }) {
                // Without an answer the turn would wait for ever.
                session.answer_approval(&id, ApprovalDecision::Cancel).await;
            }
        }
    });
    Ok(subscription)
}

struct Question {
    id: String,
    /// What the agent itself calls the tool.
    tool: String,
    /// The tool of an MCP server that it stands for, as `server__tool`, or the file that it changes.
    about: Option<String>,
}

fn question(record: &RawEvent) -> Option<Question> {
    let Record::Request {
        id,
        direction: RequestDirection::ToApp,
        body: RequestBody::Native { ty, native },
    } = &record.record
    else {
        return None;
    };
    approval_of(ty, native)?;
    let call = &native["toolCall"];
    // The model writes only the input, so it cannot pass one tool off as another.
    let tool = call["_meta"]["x.ai/tool"]["name"].as_str();
    let tool = tool.unwrap_or("a tool").to_owned();
    let field = match &*tool {
        "use_tool" => "tool_name",
        _ => "file_path",
    };
    let about = call["rawInput"][field].as_str().map(Into::into);
    Some(Question {
        id: id.clone(),
        tool,
        about,
    })
}

fn is_of(servers: &[String], tool: &str) -> bool {
    let mut servers = servers.iter();
    servers.any(|server| {
        let rest = tool.strip_prefix(&**server);
        rest.is_some_and(|rest| rest.starts_with("__"))
    })
}
