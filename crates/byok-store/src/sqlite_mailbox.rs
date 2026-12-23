use crate::sqlite::{Database, Format};
use crate::{Letter, Mailbox, StoreError, Waiting};
use async_trait::async_trait;
use rusqlite::{TransactionBehavior, params};
use std::collections::BTreeSet;
use std::path::Path;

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
}

impl SqliteMailbox {
    /// Opens or creates a mailbox. A file with another format or another owner is refused before
    /// anything is written to it.
    pub fn open(path: &Path) -> Result<Self, StoreError> {
        Ok(Self {
            database: Database::open(path, &MAILBOX)?,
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
        let write = self.database.run(move |connection| {
            let transaction =
                connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
            for letter in &letters {
                let Letter {
                    id,
                    lane,
                    droppable,
                    body,
                } = letter;
                transaction.execute(
                    "INSERT INTO outbox (id, lane, droppable, body) VALUES (?1, ?2, ?3, ?4)
                     ON CONFLICT (id) DO NOTHING",
                    params![id, lane, droppable, body],
                )?;
            }
            let dropped = if letters.iter().any(|letter| letter.droppable) {
                transaction.execute(
                    "DELETE FROM outbox WHERE droppable AND position <= (
                         SELECT max(position) FROM (
                             SELECT position, sum(octet_length(body))
                                 OVER (ORDER BY position DESC) AS bytes
                             FROM outbox WHERE droppable
                         ) WHERE bytes > ?1
                     )",
                    params![most_droppable],
                )?
            } else {
                0
            };
            if let Some(cursor) = cursor {
                transaction.execute("UPDATE cursor SET seq = max(seq, ?1)", params![cursor])?;
            }
            transaction.commit()?;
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
            for position in positions {
                transaction.execute("DELETE FROM outbox WHERE position = ?1", params![position])?;
            }
            transaction.commit()?;
            Ok(())
        });
        write.await
    }
}
