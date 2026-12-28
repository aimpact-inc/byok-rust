//! What one MCP server hears and answers. Every answer is one JSON body: without streams there is
//! nothing that a client could come back for, so a call ends with its connection.

use super::discovery::{self, Discovery};
use super::{Grant, Limits, Listed, Permission, Recorder, ToolAnswer, Tools};
use byok_runtime::{OpenError, ToolCall};
use http_body_util::{BodyExt as _, Full, LengthLimitError, Limited};
use hyper::body::{Bytes, Incoming};
use hyper::header::{ALLOW, CONTENT_TYPE, HeaderMap, HeaderValue, ORIGIN};
use hyper::{Method, Request, Response, StatusCode};
use serde::Deserialize;
use serde_json::value::RawValue;
use serde_json::{Value, json};
use std::collections::VecDeque;
use std::collections::hash_map::{Entry, HashMap};
use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use tokio::sync::{Notify, Semaphore};
use tokio::time::{sleep, timeout};

/// The versions of MCP with this transport, the preferred one first. In 2025-03-26 a server must take
/// several messages at once, which this one does not.
const PROTOCOLS: [&str; 2] = ["2025-11-25", "2025-06-18"];
const VERSION: &str = "mcp-protocol-version";
const CLIENT: &str = "mcp-session-id";
const NAME_LENGTH: usize = 64;
/// How many cancellations wait for a call that is still on its way.
const EARLY: usize = 64;

const INVALID_REQUEST: i32 = -32600;
const METHOD_NOT_FOUND: i32 = -32601;
const INVALID_PARAMS: i32 = -32602;

const DID_NOT_RUN: &str = "the tool did not run";
/// The model must not take an end from outside for one without effects.
const UNKNOWN: &str = "the tool was stopped while it ran, so its outcome is unknown";

pub(super) struct Server {
    name: String,
    recorder: Option<Recorder>,
    tools: Arc<dyn Tools>,
    permission: Arc<dyn Permission>,
    limits: Limits,
    /// The immutable public surface. Only the admitted inner names can reach `run`.
    list: String,
    names: Vec<String>,
    discovery: Option<Discovery>,
    session: Grant,
    places: Semaphore,
    calls: Mutex<Calls>,
    clients: AtomicU64,
}

#[derive(Default)]
struct Calls {
    running: HashMap<CallId, Arc<Notify>>,
    /// Requests come over several connections, so a call can arrive after its cancellation.
    cancelled_early: VecDeque<CallId>,
}

/// An agent can connect more than once, and each connection counts its requests from the start.
type CallId = (Option<HeaderValue>, String);

#[derive(Deserialize)]
struct Named {
    name: String,
}

#[derive(Deserialize)]
struct Message {
    /// A notification has none.
    id: Option<Value>,
    method: String,
    params: Option<Box<RawValue>>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Hello {
    protocol_version: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Cancelled {
    request_id: Value,
}

#[derive(Deserialize)]
struct Call {
    name: String,
    arguments: Option<Box<RawValue>>,
}

impl Message {
    fn params<'a, T: Deserialize<'a>>(&'a self) -> Option<T> {
        serde_json::from_str(self.params.as_ref()?.get()).ok()
    }
}

impl Server {
    pub(super) fn new(
        listed: &mut Listed,
        tools: Arc<dyn Tools>,
        permission: Arc<dyn Permission>,
        limits: Limits,
        session: Grant,
        recorder: Option<Recorder>,
        fold_mcp: bool,
    ) -> Result<Self, OpenError> {
        let name = &listed.server;
        let named: Result<Vec<Named>, _> = serde_json::from_str(&listed.tools);
        let named = named.map_err(|error| listed.no_list(&error))?;
        let names: Vec<_> = named.into_iter().map(|tool| tool.name).collect();
        for tool in &names {
            let full = full_name(name, tool);
            let is_plain = |byte: u8| byte.is_ascii_alphanumeric() || b"_-".contains(&byte);
            if name.is_empty()
                || tool.is_empty()
                || full.len() > NAME_LENGTH
                || !full.bytes().all(is_plain)
            {
                let reason = format!("no model can call a tool with the name {full}");
                return Err(OpenError::Failed(reason));
            }
        }
        if let Some(tool) = (1..names.len()).find(|at| names[..*at].contains(&names[*at])) {
            let full = full_name(name, &names[tool]);
            return Err(OpenError::Failed(format!("two tools have the name {full}")));
        }
        let discovery = if fold_mcp {
            let index = Discovery::new(&listed.tools).map_err(|error| listed.no_list(&error))?;
            *listed = discovery::surface(name)?;
            Some(index)
        } else {
            None
        };
        Ok(Self {
            name: listed.server.clone(),
            discovery,
            recorder,
            tools,
            permission,
            limits,
            list: format!(r#"{{"tools":{}}}"#, listed.tools),
            names,
            session,
            places: Semaphore::new(limits.calls as usize),
            calls: Mutex::default(),
            clients: AtomicU64::default(),
        })
    }

    /// Every call gives its place back when its tool has ended.
    pub(super) async fn idle(&self) {
        let _ = self.places.acquire_many(self.limits.calls).await;
    }

    /// Releases any resources owned by the backing tools (for example, a stdio MCP process tree).
    pub(super) async fn close_tools(&self) {
        self.tools.close().await;
    }

    fn calls(&self) -> MutexGuard<'_, Calls> {
        self.calls.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn cancel(&self, call: CallId) {
        let mut calls = self.calls();
        if let Some(running) = calls.running.get(&call) {
            running.notify_one();
        } else if call.0.is_some() {
            // A client never uses an id again, so this ends no other call. Without a name it could be
            // another client.
            if calls.cancelled_early.len() == EARLY {
                calls.cancelled_early.pop_front();
            }
            calls.cancelled_early.push_back(call);
        }
    }

    async fn hear(&self, client: Option<HeaderValue>, message: Message) -> Response<Full<Bytes>> {
        let Some(id) = &message.id else {
            let cancelled = message.params::<Cancelled>();
            let cancelled = cancelled.filter(|_| message.method == "notifications/cancelled");
            if let Some(Cancelled { request_id }) = cancelled {
                self.cancel((client, request_id.to_string()));
            }
            return empty(StatusCode::ACCEPTED);
        };
        match message.method.as_str() {
            "initialize" => {
                let asked = message
                    .params::<Hello>()
                    .map(|hello| hello.protocol_version);
                let version = PROTOCOLS
                    .into_iter()
                    .find(|known| asked.as_deref() == Some(*known));
                // The version is fixed, because an agent may show it to the model.
                let hello = json!({"protocolVersion": version.unwrap_or(PROTOCOLS[0]),
                    "capabilities": {"tools": {}},
                    "serverInfo": {"name": self.name, "version": "1"}});
                let mut response = result(id, hello);
                let client = self.clients.fetch_add(1, Ordering::Relaxed);
                response.headers_mut().insert(CLIENT, client.into());
                response
            }
            "ping" => result(id, "{}"),
            "tools/list" => result(id, &self.list),
            "tools/call" => {
                self.tools.attempted();
                let Some(call) = message.params() else {
                    return refusal(id, INVALID_PARAMS, "the call names no tool");
                };
                self.call((client, id.to_string()), id, call).await
            }
            _ => refusal(id, METHOD_NOT_FOUND, "there is no such method"),
        }
    }

    async fn call(&self, key: CallId, id: &Value, call: Call) -> Response<Full<Bytes>> {
        let (call, search) = match (&self.discovery, call.name.as_str()) {
            (None, _) => (call, None),
            (Some(index), discovery::SEARCH) => (call, Some(index)),
            (Some(_), discovery::CALL) => {
                let Some(inner) = call
                    .arguments
                    .filter(|raw| raw.get().starts_with('{'))
                    .and_then(|raw| serde_json::from_str::<discovery::Inner>(raw.get()).ok())
                else {
                    return refusal(id, INVALID_PARAMS, "expected a tool name and arguments");
                };
                (
                    Call {
                        name: inner.name,
                        arguments: Some(inner.arguments),
                    },
                    None,
                )
            }
            (Some(_), _) => return refusal(id, INVALID_PARAMS, "there is no such tool"),
        };
        if search.is_none() && !self.names.contains(&call.name) {
            return refusal(id, INVALID_PARAMS, "there is no such tool");
        }
        let arguments = call.arguments.as_ref().map(|arguments| arguments.get());
        let refuses_itself = self.tools.needs_arguments();
        let arguments = arguments.unwrap_or(if refuses_itself { "null" } else { "{}" });
        let is_object = arguments.starts_with('{');
        if !is_object && !refuses_itself {
            return refusal(id, INVALID_PARAMS, "the arguments must be a JSON object");
        }
        // Declared first, so given back last.
        let Ok(_place) = self.places.try_acquire() else {
            let calls = self.limits.calls;
            let reason = format!("{calls} calls run already, and {DID_NOT_RUN}");
            return told(id, &Err(reason));
        };
        let Some(running) = Running::start(self, key) else {
            return refusal(id, INVALID_REQUEST, "a call with this id is running");
        };
        let mut has_begun = false;
        let end = tokio::select! {
            biased;
            () = self.session.over() => "the session has ended",
            () = running.cancelled.notified() => return empty(StatusCode::ACCEPTED),
            () = sleep(self.limits.time) => "the time for a call is over",
            response = async {
                if let Some(index) = search {
                    let Some(matches) = index.search(arguments) else {
                        return refusal(id, INVALID_PARAMS, "invalid tool search query");
                    };
                    return self.fitting(id, None, &Ok(matches.into()));
                }
                let answer = self.run(&call.name, arguments, &mut has_begun).await;
                if let (false, Err(reason)) = (is_object, &answer) {
                    return refusal(id, INVALID_PARAMS, reason);
                }
                self.fitting(id, Some((&call.name, arguments)), &answer)
            } => return response,
        };
        let outcome = if has_begun { UNKNOWN } else { DID_NOT_RUN };
        told(id, &Err(format!("{end}, and {outcome}")))
    }

    async fn run(
        &self,
        tool: &str,
        arguments: &str,
        has_begun: &mut bool,
    ) -> Result<ToolAnswer, String> {
        let call = ToolCall {
            name: full_name(&self.name, tool),
            arguments: arguments.into(),
        };
        let grant = self.permission.ask(&call).await;
        let grant = grant.map_err(|reason| format!("not permitted: {reason}"))?;
        if grant.is_over() {
            return Err(format!("the permission was taken back, and {DID_NOT_RUN}"));
        }
        *has_begun = true;
        tokio::select! {
            biased;
            () = grant.over() => Err(format!("the permission was taken back, and {UNKNOWN}")),
            answer = self.tools.call_result(tool, arguments) => answer,
        }
    }

    /// An agent would end the connection to a server that says too much, and lose all its tools.
    fn fitting(
        &self,
        id: &Value,
        executed: Option<(&str, &str)>,
        answer: &Result<ToolAnswer, String>,
    ) -> Response<Full<Bytes>> {
        let limit = self.limits.answer_bytes;
        let body = tool_result(answer);
        if body.len() <= limit {
            if let (Some(recorder), Some((tool, arguments)), Ok(answer)) =
                (&self.recorder, executed, answer)
            {
                recorder.record(&self.name, tool, arguments, answer, body.len());
            }
            return result(id, body);
        }
        let reason = format!("the tool ran, but its answer has more than {limit} bytes");
        told(id, &Err(reason))
    }
}

/// A call that a client can cancel.
struct Running<'a> {
    server: &'a Server,
    call: CallId,
    cancelled: Arc<Notify>,
}

impl<'a> Running<'a> {
    fn start(server: &'a Server, call: CallId) -> Option<Self> {
        let mut calls = server.calls();
        let cancelled = match calls.running.entry(call.clone()) {
            Entry::Occupied(_) => return None,
            Entry::Vacant(free) => free.insert(Arc::<Notify>::default()).clone(),
        };
        if let Some(early) = calls
            .cancelled_early
            .iter()
            .position(|early| *early == call)
        {
            calls.cancelled_early.remove(early);
            cancelled.notify_one();
        }
        drop(calls);
        Some(Self {
            server,
            call,
            cancelled,
        })
    }
}

impl Drop for Running<'_> {
    fn drop(&mut self) {
        self.server.calls().running.remove(&self.call);
    }
}

fn full_name(server: &str, tool: &str) -> String {
    format!("mcp__{server}__{tool}")
}

/// No answer says why an address is wrong, and none repeats it.
pub(super) async fn answer(
    server: Option<Arc<Server>>,
    request: Request<Incoming>,
    limits: Limits,
) -> Response<Full<Bytes>> {
    let Some(server) = server else {
        return empty(StatusCode::NOT_FOUND);
    };
    let (head, body) = request.into_parts();
    // Only a browser sends it, and no agent is one: a web page has found the address.
    if head.headers.contains_key(ORIGIN) {
        return empty(StatusCode::FORBIDDEN);
    }
    if head.method != Method::POST {
        let mut response = empty(StatusCode::METHOD_NOT_ALLOWED);
        let allowed = HeaderValue::from_static("POST");
        response.headers_mut().insert(ALLOW, allowed);
        return response;
    }
    // A newer client tries its own version first, and takes this answer as a no.
    if !speaks_our_version(&head.headers) {
        return empty(StatusCode::BAD_REQUEST);
    }
    let body = Limited::new(body, limits.request_bytes).collect();
    let message = match timeout(limits.time, body).await {
        Ok(Ok(body)) => {
            serde_json::from_slice(&body.to_bytes()).map_err(|_| StatusCode::BAD_REQUEST)
        }
        Ok(Err(error)) if error.is::<LengthLimitError>() => Err(StatusCode::PAYLOAD_TOO_LARGE),
        Ok(Err(_)) => Err(StatusCode::BAD_REQUEST),
        Err(_) => Err(StatusCode::REQUEST_TIMEOUT),
    };
    match message {
        Ok(message) => {
            let client = head.headers.get(CLIENT).cloned();
            server.hear(client, message).await
        }
        Err(status) => {
            server.tools.attempted();
            empty(status)
        }
    }
}

fn speaks_our_version(headers: &HeaderMap) -> bool {
    let version = headers.get(VERSION);
    version.is_none_or(|version| PROTOCOLS.iter().any(|known| version == known))
}

fn empty(status: StatusCode) -> Response<Full<Bytes>> {
    let mut response = Response::new(Full::default());
    *response.status_mut() = status;
    response
}

fn reply(id: &Value, kind: &str, body: impl fmt::Display) -> Response<Full<Bytes>> {
    let body = format!(r#"{{"jsonrpc":"2.0","id":{id},"{kind}":{body}}}"#);
    let mut response = Response::new(Full::from(body));
    let json = HeaderValue::from_static("application/json");
    response.headers_mut().insert(CONTENT_TYPE, json);
    response
}

fn result(id: &Value, body: impl fmt::Display) -> Response<Full<Bytes>> {
    reply(id, "result", body)
}

/// The agent made a mistake, and not the model.
fn refusal(id: &Value, code: i32, message: &str) -> Response<Full<Bytes>> {
    reply(id, "error", json!({"code": code, "message": message}))
}

fn tool_result(answer: &Result<ToolAnswer, String>) -> String {
    let text = match answer {
        Ok(answer) => &answer.text,
        Err(reason) => reason,
    };
    let content = json!([{"type": "text", "text": text}]);
    let mut result = json!({"content": content, "isError": answer.is_err()});
    if let Ok(answer) = answer
        && let Some(data) = &answer.structured_content
    {
        result["structuredContent"] = Value::Object(data.clone());
    }
    result.to_string()
}

fn told(id: &Value, answer: &Result<ToolAnswer, String>) -> Response<Full<Bytes>> {
    result(id, tool_result(answer))
}
