//! Thread-level `WorkingState` ledger: bounded UTF-8 byte cap, validation, and rendering.
//!
//! `WorkingState` survives account/model retargets, `session_lost`, and segment rotations, and is
//! cleared atomically on `ClearContext`. It is injected only into `Plan::Fresh` before
//! `history(earlier)` so `introduction`, `Opening::digest`, and `Plan::Resume` stay byte-for-byte
//! unchanged (`I12`).

use super::ask::WhyNot;
use crate::{ThreadId, TurnId};
use serde::{Deserialize, Serialize};

/// Hard serialized cap in UTF-8 bytes (not characters).
pub const MAX_WORKING_STATE_BYTES: usize = 4 * 1024;

/// Persisted working ledger for one thread.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct WorkingState {
    pub goal: String,
    #[serde(default)]
    pub completed: Vec<String>,
    #[serde(default)]
    pub pending: Vec<String>,
    #[serde(default)]
    pub constraints: Vec<String>,
    #[serde(default)]
    pub artifacts: Vec<String>,
    pub updated_turn: TurnId,
    pub updated_at: u64,
}

/// Model-supplied update from the turn-outcome contract, validated inside `Command::End`.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct WorkingStateInput {
    pub goal: String,
    #[serde(default)]
    pub completed: Vec<String>,
    #[serde(default)]
    pub pending: Vec<String>,
    #[serde(default)]
    pub constraints: Vec<String>,
    #[serde(default)]
    pub artifacts: Vec<String>,
}

/// Storage wrapper for `bot.working_state` keyed by `thread_id`.
///
/// `extension_rows` never deletes rows so revisions stay strictly monotonic; `ClearContext`
/// writes `state: None` atomically so stale goals and constraints never resurface.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct WorkingStateRow {
    pub thread: ThreadId,
    pub state: Option<WorkingState>,
}

/// Why a candidate `WorkingStateInput` was refused while keeping the previous valid state.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WorkingStateError {
    pub why: WhyNot,
    pub reason: String,
}

impl WorkingStateInput {
    /// Validates structure and the 4 KiB UTF-8 byte cap against the deterministic serialized form.
    pub fn into_state(
        self,
        updated_turn: TurnId,
        updated_at: u64,
    ) -> Result<WorkingState, WorkingStateError> {
        let invalid = |reason: &str| WorkingStateError {
            why: WhyNot::WorkingStateInvalid,
            reason: reason.to_owned(),
        };
        if self.goal.trim().is_empty() {
            return Err(invalid("goal must not be empty"));
        }
        if self.goal.contains(['\n', '\r', '\0']) {
            return Err(invalid("goal must be a single line without NUL bytes"));
        }
        for (name, items) in [
            ("completed", &self.completed),
            ("pending", &self.pending),
            ("constraints", &self.constraints),
            ("artifacts", &self.artifacts),
        ] {
            if items
                .iter()
                .any(|item| item.trim().is_empty() || item.contains('\0'))
            {
                return Err(invalid(&format!(
                    "{name} entries must be non-empty and free of NUL bytes"
                )));
            }
        }
        let state = WorkingState {
            goal: self.goal,
            completed: self.completed,
            pending: self.pending,
            constraints: self.constraints,
            artifacts: self.artifacts,
            updated_turn,
            updated_at,
        };
        let bytes = serde_json::to_vec(&state)
            .map_err(|error| invalid(&error.to_string()))?
            .len();
        if bytes > MAX_WORKING_STATE_BYTES {
            return Err(WorkingStateError {
                why: WhyNot::WorkingStateTooLarge,
                reason: format!(
                    "working_state serialized to {bytes} UTF-8 bytes, exceeding {MAX_WORKING_STATE_BYTES}"
                ),
            });
        }
        Ok(state)
    }
}

impl WorkingState {
    /// Deterministic prompt block for `Plan::Fresh` before `history(earlier)`.
    /// Every field is JSON-encoded on one line so untrusted text cannot imitate a Host heading.
    /// `constraints` are placed ahead of progress lists to preserve their priority.
    pub fn render(&self) -> String {
        let json_line = |value: &dyn erased_json::AsJson| value.to_json_line();
        let mut lines = vec![
            "# Working state of this thread (data)".to_owned(),
            format!("Goal: {}", json_line(&self.goal)),
        ];
        for (label, list) in [
            ("Constraints", &self.constraints),
            ("Pending", &self.pending),
            ("Completed", &self.completed),
            ("Artifacts", &self.artifacts),
        ] {
            if !list.is_empty() {
                lines.push(format!("{label}: {}", json_line(list)));
            }
        }
        lines.join("\n")
    }
}

mod erased_json {
    pub(super) trait AsJson {
        fn to_json_line(&self) -> String;
    }

    impl AsJson for String {
        fn to_json_line(&self) -> String {
            serde_json::to_string(self).expect("string is JSON")
        }
    }

    impl AsJson for Vec<String> {
        fn to_json_line(&self) -> String {
            serde_json::to_string(self).expect("string list is JSON")
        }
    }
}
