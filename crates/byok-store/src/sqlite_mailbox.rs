use crate::sqlite::{Database, Format};
use crate::{Letter, Mailbox, StoreError, Waiting};
use async_trait::async_trait;
use rusqlite::{TransactionBehavior, params};
use std::collections::BTreeSet;
use std::path::Path;
use std::sync::{Arc, Mutex, PoisonError};

const MAILBOX: Format = Format {
    // "byom" in ASCII.
    owner: 0x6279_6f6d,
    version: 1,
    // AUTOINCREMENT: the position of a letter that is gone never names a later one.
    schema: "
CREATE TABLE cursor (
    one INTEGER NOT NULL PRIMARY KEY CHECK (one = 1),
    seq INTEGER NOT NULL
) STRICT;
INSERT INTO cursor VALUES (1, 0);
CREATE TABLE outbox (
    position  INTEGER PRIMARY KEY AUTOINCREMENT,
    id        TEXT    NOT NULL UNIQUE,
    lane      TEXT    NOT NULL,
    droppable INTEGER NOT NULL,
    body      TEXT    NOT NULL
) STRICT;
",
};

/// The mailbox of an installation in a file of its own.
///
/// It is not in the file of the [`Journal`](crate::Journal), because no commit has to cover both. A
/// device that dies between the two gets a message of the coordinator again, and the journal knows
/// it. In the other direction the journal has the report, and gives it to the mailbox again.
#[derive(Clone, Debug)]
pub struct SqliteMailbox {
    database: Database,
    checked: Arc<Mutex<Option<Budget>>>,
}

#[derive(Clone, Copy, Debug)]
struct Budget {
    version: i64,
    bytes: u64,
}

impl SqliteMailbox {
    /// Opens or creates a mailbox. A file with another format or another owner is refused before
    /// anything is written to it.
    pub fn open(path: &Path) -> Result<Self, StoreError> {
        Ok(Self {
            database: Database::open(path, &MAILBOX)?,
            checked: Arc::default(),
        })
    }
}

#[async_trait]
impl Mailbox for SqliteMailbox {
    async fn cursor(&self) -> Result<u64, StoreError> {
        let read = self.database.run(|connection| {
            Ok(connection.query_row("SELECT seq FROM cursor", [], |row| row.get(0))?)
        });
        read.await
    }

    async fn commit(
        &self,
        letters: &[Letter],
        cursor: Option<u64>,
        most_droppable: u64,
    ) -> Result<usize, StoreError> {
        let letters = letters.to_vec();
        let checked = self.checked.clone();
        let write = self.database.run(move |connection| {
            let transaction =
                connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
            if !letters.is_empty() {
                let mut insert = transaction.prepare_cached(
                    "INSERT INTO outbox (id, lane, droppable, body) VALUES (?1, ?2, ?3, ?4)
                     ON CONFLICT (id) DO NOTHING",
                )?;
                for letter in &letters {
                    insert.execute(params![
                        letter.id,
                        letter.lane,
                        letter.droppable,
                        letter.body
                    ])?;
                }
            }
            // data_version changes on commits from other connections. Read it under
            // the writer lock and publish the bound only after a successful commit.
            let version = transaction.pragma_query_value(None, "data_version", |row| row.get(0))?;
            let mut checked = checked.lock().unwrap_or_else(PoisonError::into_inner);
            let fits = checked
                .is_some_and(|last| last.version == version && last.bytes <= most_droppable)
                && !letters.iter().any(|letter| letter.droppable);
            let dropped = if fits {
                0
            } else {
                transaction
                    .prepare_cached(
                        "DELETE FROM outbox WHERE droppable AND position <= (
                         SELECT max(position) FROM (
                             SELECT position, sum(octet_length(body))
                                 OVER (ORDER BY position DESC) AS bytes
                             FROM outbox WHERE droppable
                         ) WHERE bytes > ?1
                     )",
                    )?
                    .execute(params![most_droppable.min(i64::MAX as u64)])?
            };
            if let Some(cursor) = cursor {
                transaction.execute("UPDATE cursor SET seq = max(seq, ?1)", params![cursor])?;
            }
            transaction.commit()?;
            *checked = Some(Budget {
                version,
                bytes: most_droppable,
            });
            Ok(dropped)
        });
        write.await
    }

    async fn waiting(
        &self,
        held: &BTreeSet<String>,
        count: usize,
        bytes: usize,
    ) -> Result<Vec<Waiting>, StoreError> {
        let held = held.clone();
        let read = self.database.run(move |connection| {
            let mut statement = connection.prepare_cached(
                "SELECT position, id, lane, droppable, body FROM outbox ORDER BY position",
            )?;
            let mut rows = statement.query([])?;
            let mut waiting = Vec::new();
            let mut left = bytes;
            while waiting.len() < count
                && let Some(row) = rows.next()?
            {
                let lane: String = row.get("lane")?;
                if held.contains(&lane) {
                    continue;
                }
                let body: String = row.get("body")?;
                let Some(rest) = left.checked_sub(body.len() + 1).or_else(|| {
                    // Nobody can make it smaller, so it goes alone.
                    waiting.is_empty().then_some(0)
                }) else {
                    break;
                };
                left = rest;
                waiting.push(Waiting {
                    position: row.get("position")?,
                    letter: Letter {
                        id: row.get("id")?,
                        lane,
                        droppable: row.get("droppable")?,
                        body,
                    },
                });
            }
            Ok(waiting)
        });
        read.await
    }

    async fn remove(&self, positions: &[u64]) -> Result<(), StoreError> {
        let positions = positions.to_vec();
        let write = self.database.run(move |connection| {
            let transaction =
                connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
            {
                let mut remove =
                    transaction.prepare_cached("DELETE FROM outbox WHERE position = ?1")?;
                for position in positions {
                    remove.execute(params![position])?;
                }
            }
            transaction.commit()?;
            Ok(())
        });
        write.await
    }
}
