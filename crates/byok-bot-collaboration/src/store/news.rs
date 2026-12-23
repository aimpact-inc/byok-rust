//! What a Bot has to hear and no turn starts for.

use super::rows::{Record, change, load};
use crate::rules::{Row, Source};
use crate::{CardId, ThreadId, TurnId};
use byok_kernel::TenantId;
use byok_store::StoreError;
use byok_store::runs::{RowChange, RunStore};
use serde::{Deserialize, Serialize};

/// What a thread has to hear and no turn starts for. Each message of the thread tells it until a turn
/// ended well, because only such a turn has certainly read it.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct News {
    pub thread: ThreadId,
    pub items: Vec<Item>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Item {
    /// It ended and no turn told the Bot, for example because the Bot was stopped, or because the end
    /// of its action came after the Bot had heard that it is unknown.
    Card(CardId),
    /// The turn asked for something that the Host did not do.
    Refused(TurnId),
}

impl Record for News {
    const AREA: &'static str = "bot.news";

    fn key(&self) -> String {
        self.thread.to_string()
    }
}

impl News {
    /// Without what was read, and with what is new. `None` when nothing changes.
    pub async fn after(
        store: &dyn RunStore,
        tenant: &TenantId,
        thread: &ThreadId,
        read: &[Item],
        new: Vec<Item>,
    ) -> Result<Option<RowChange>, StoreError> {
        if read.is_empty() && new.is_empty() {
            return Ok(None);
        }
        let (news, revision) = load::<Self>(store, tenant, thread.as_str()).await?;
        let before = news.map(|news| news.items).unwrap_or_default();
        let mut items = before.clone();
        items.retain(|item| !read.contains(item));
        for item in new {
            if !items.contains(&item) {
                items.push(item);
            }
        }
        // Old news is worth less than a short message.
        items.drain(..items.len().saturating_sub(MOST_NEWS));
        if items == before {
            return Ok(None);
        }
        let thread = thread.clone();
        change(&Self { thread, items }, revision).map(Some)
    }
}

const MOST_NEWS: usize = 16;

/// The cards that a decision ends without a turn that tells the Bot.
pub(crate) fn untold(made: &[Row]) -> Vec<Item> {
    let is_told = |id: &CardId| {
        made.iter().any(|row| {
            matches!(row, Row::Turn(turn)
                if matches!(&turn.source, Source::Action { card } if card == id))
        })
    };
    let mut untold = Vec::new();
    for row in made {
        if let Row::CardEnd(end) = row
            && !is_told(&end.card)
        {
            untold.push(Item::Card(end.card.clone()));
        }
    }
    untold
}
