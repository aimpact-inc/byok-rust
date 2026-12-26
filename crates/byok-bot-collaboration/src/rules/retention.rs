//! What a Bot forgets, and when.
//!
//! What the owner wrote or saw stays: messages, turns, cards, questions and how each of them ended.
//! Only the answer to a request goes. Its key stays for ever, so a repetition never acts again.

use super::{Reply, TurnEnd};
use crate::TurnId;
use byok_kernel::retention::Keep;
use serde::{Deserialize, Serialize};

/// What is left of a request that was carried out.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Receipt {
    pub key: String,
    /// `None` when it is forgotten.
    pub answer: Option<Answer>,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Answer {
    /// Of the request.
    pub digest: String,
    pub reply: Reply,
    /// When the request was carried out.
    pub at: u64,
    /// When to ask [`Receipt::forget`].
    pub look_at: u64,
}

impl Receipt {
    pub(super) fn new(key: &str, digest: &str, reply: Reply, now: u64) -> Self {
        Self {
            key: key.to_owned(),
            answer: Some(Answer {
                digest: digest.to_owned(),
                reply,
                at: now,
                look_at: Keep::DEFAULT.after(now),
            }),
        }
    }

    /// The turn whose [`TurnEnd`] the next decision needs.
    pub fn turn(&self) -> Option<&TurnId> {
        match &self.answer.as_ref()?.reply {
            Reply::Turn(turn) => Some(turn),
            Reply::Done | Reply::Thread(_) | Reply::Act { .. } | Reply::Cancel(_) => None,
        }
    }

    /// This receipt without its answer, or with a later time to look again. `None` when it is not
    /// time yet. An answer stays for `keep` after the request and after the end of its turn. `end` is
    /// that of [`Self::turn`].
    pub fn forget(&self, end: Option<&TurnEnd>, keep: Keep, now: u64) -> Option<Self> {
        let answer = self
            .answer
            .as_ref()
            .filter(|answer| answer.look_at <= now)?;
        let until = match (self.turn(), end) {
            (None, _) => keep.after(answer.at),
            (Some(turn), Some(end)) if end.turn == *turn => keep.after(answer.at.max(end.at)),
            // It waits or runs, and nobody knows for how long.
            (Some(_), _) => Keep::DEFAULT.after(now),
        };
        Some(Self {
            key: self.key.clone(),
            answer: (until > now).then(|| Answer {
                look_at: until,
                ..answer.clone()
            }),
        })
    }
}
