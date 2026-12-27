//! Pairs the original request with the successful response at the point the gateway
//! accepts it. No runtime event, model text, or product-specific identifier is parsed.
use super::ToolAnswer;
use byok_wire::v9::common::ToolsetId;
use std::fmt;
use std::sync::{Arc, Mutex, PoisonError};

/// A completed toolset call. The serving session supplies both identities. The arguments
/// are the exact JSON object given to the tool. These values can contain private data.
#[derive(Clone)]
pub struct McpObservation {
    pub toolset_id: ToolsetId,
    pub server: String,
    pub tool: String,
    pub arguments: String,
    pub answer: ToolAnswer,
}

impl fmt::Debug for McpObservation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("McpObservation").finish_non_exhaustive()
    }
}

/// Successful toolset calls appear in completion order. A full index discards
/// all entries so that a reader never mistakes a partial history for complete evidence.
#[derive(Clone, Debug)]
pub enum McpObservations {
    Active(Vec<Arc<McpObservation>>),
    Incomplete,
}

// Each pair counts as one request and one result against the 1,000-event budget.
const MAX_CALLS: usize = 500;
const MAX_BYTES: usize = 4 * 1024 * 1024;

#[derive(Default)]
struct State {
    bytes: usize,
    calls: Vec<Arc<McpObservation>>,
}

#[derive(Clone)]
pub(crate) struct Index(Arc<Mutex<Option<State>>>);

impl Default for Index {
    fn default() -> Self {
        Self(Arc::new(Mutex::new(Some(State::default()))))
    }
}

impl Index {
    pub(crate) fn snapshot(&self) -> McpObservations {
        match &*self.0.lock().unwrap_or_else(PoisonError::into_inner) {
            Some(state) => McpObservations::Active(state.calls.clone()),
            None => McpObservations::Incomplete,
        }
    }

    pub(crate) fn bind(&self, toolset_id: ToolsetId) -> Recorder {
        Recorder {
            index: self.clone(),
            toolset_id,
        }
    }
}

#[derive(Clone)]
pub(crate) struct Recorder {
    index: Index,
    toolset_id: ToolsetId,
}

impl Recorder {
    pub(super) fn record(
        &self,
        server: &str,
        tool: &str,
        arguments: &str,
        answer: &ToolAnswer,
        body_bytes: usize,
    ) {
        let mut index = self.index.0.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(state) = index.as_mut() else { return };
        let bytes = self.toolset_id.as_str().len()
            + server.len()
            + tool.len()
            + arguments.len()
            + body_bytes;
        if state.calls.len() == MAX_CALLS || bytes > MAX_BYTES - state.bytes {
            *index = None;
            return;
        }
        state.bytes += bytes;
        state.calls.push(Arc::new(McpObservation {
            toolset_id: self.toolset_id.clone(),
            server: server.to_owned(),
            tool: tool.to_owned(),
            arguments: arguments.to_owned(),
            answer: answer.clone(),
        }));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn overflow_invalidates_the_entire_attempt_index() {
        let answer = ToolAnswer::from("result".to_owned());
        for count in [1, MAX_CALLS] {
            let index = Index::default();
            let recorder = index.bind(ToolsetId::new("example").expect("valid toolset"));
            for _ in 0..count {
                recorder.record("s", "t", "{}", &answer, 60);
            }
            assert!(
                matches!(index.snapshot(), McpObservations::Active(calls) if calls.len() == count)
            );
            let size = if count == 1 { MAX_BYTES } else { 60 };
            recorder.record("s", "t", "{}", &answer, size);
            recorder.record("s", "t", "{}", &answer, 60);
            assert!(matches!(index.snapshot(), McpObservations::Incomplete));
        }
    }
}
