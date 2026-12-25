use crate::sqlite::{Database, Format};
use crate::{Entry, Journal, PreparationEntry, StoreError};
use async_trait::async_trait;
use byok_kernel::device::Execution;
use byok_kernel::preparation::PreparationRecord;
use byok_kernel::{AttemptId, Digest};
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use std::path::Path;

const JOURNAL: Format = Format {
    // "byoj" in ASCII.
    owner: 0x6279_6f6a,
    version: 4,
    schema: "
CREATE TABLE executions (
    attempt TEXT NOT NULL PRIMARY KEY,
    state   TEXT NOT NULL,
    offer   TEXT NOT NULL,
    report  TEXT,
    message TEXT
) STRICT;
CREATE TABLE sessions (
    session TEXT NOT NULL PRIMARY KEY,
    tools   TEXT NOT NULL
) STRICT;
CREATE TABLE preparations (
    request_id TEXT NOT NULL PRIMARY KEY,
    reference  TEXT,
    state      TEXT NOT NULL,
    completion TEXT NOT NULL,
    context    TEXT
) STRICT;
CREATE INDEX preparations_by_reference ON preparations (reference) WHERE reference IS NOT NULL;
",
};

fn upsert_execution(connection: &Connection, entry: &Entry) -> Result<(), StoreError> {
    let attempt = entry.execution.offer().attempt.as_str();
    let state = serde_json::to_string(&entry.execution)?;
    connection.execute(
        "INSERT INTO executions (attempt, state, offer, report, message)
         VALUES (?1, ?2, ?3, ?4, ?5)
         ON CONFLICT (attempt) DO UPDATE SET
             state = excluded.state, report = excluded.report, message = excluded.message",
        params![attempt, state, entry.offer, entry.report, entry.message],
    )?;
    Ok(())
}

fn upsert_preparation(connection: &Connection, entry: &PreparationEntry) -> Result<(), StoreError> {
    let state = serde_json::to_string(&entry.record)?;
    connection.execute(
        "INSERT INTO preparations (request_id, reference, state, completion, context)
         VALUES (?1, ?2, ?3, ?4, ?5)
         ON CONFLICT (request_id) DO UPDATE SET
             reference = excluded.reference,
             state = excluded.state,
             completion = excluded.completion,
             context = excluded.context",
        params![
            entry.record.request_id,
            entry.record.reference(),
            state,
            entry.completion,
            entry.context,
        ],
    )?;
    Ok(())
}

fn row_to_preparation(
    row: Option<(String, String, Option<String>)>,
) -> Result<Option<PreparationEntry>, StoreError> {
    row.map(|(state, completion, context)| {
        Ok(PreparationEntry {
            record: serde_json::from_str(&state)?,
            completion,
            context,
        })
    })
    .transpose()
}

/// The journal of an installation in a file of its own.
#[derive(Clone, Debug)]
pub struct SqliteJournal {
    database: Database,
}

impl SqliteJournal {
    /// Opens or creates a journal. A file with another format or another owner is refused before
    /// anything is written to it.
    pub fn open(path: &Path) -> Result<Self, StoreError> {
        Ok(Self {
            database: Database::open(path, &JOURNAL)?,
        })
    }
}

#[async_trait]
impl Journal for SqliteJournal {
    async fn executions(&self) -> Result<Vec<Execution>, StoreError> {
        let read = self.database.run(|connection| {
            let mut statement =
                connection.prepare("SELECT state FROM executions ORDER BY rowid")?;
            let states = statement.query_map([], |row| row.get::<_, String>(0))?;
            states
                .map(|state| Ok(serde_json::from_str(&state?)?))
                .collect()
        });
        read.await
    }

    async fn load(&self, attempt: &AttemptId) -> Result<Option<Entry>, StoreError> {
        let attempt = attempt.clone();
        let read = self.database.run(move |connection| {
            let row: Option<(String, String, Option<String>, Option<String>)> = connection
                .query_row(
                    "SELECT state, offer, report, message FROM executions WHERE attempt = ?1",
                    params![attempt.as_str()],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
                )
                .optional()?;
            row.map(|(state, offer, report, message)| {
                Ok(Entry {
                    execution: serde_json::from_str(&state)?,
                    offer,
                    report,
                    message,
                })
            })
            .transpose()
        });
        read.await
    }

    async fn commit(&self, entry: &Entry) -> Result<(), StoreError> {
        let entry = entry.clone();
        let write = self
            .database
            .run(move |connection| upsert_execution(connection, &entry));
        write.await
    }

    async fn remove(&self, attempts: &[AttemptId]) -> Result<(), StoreError> {
        let attempts = attempts.to_vec();
        let write = self.database.run(move |connection| {
            let transaction =
                connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
            for attempt in attempts {
                transaction.execute(
                    "DELETE FROM executions WHERE attempt = ?1",
                    params![attempt.as_str()],
                )?;
            }
            transaction.commit()?;
            Ok(())
        });
        write.await
    }

    async fn session_tools(&self, session: &str) -> Result<Option<Digest>, StoreError> {
        let session = session.to_owned();
        let read = self.database.run(move |connection| {
            let tools: Option<String> = connection
                .query_row(
                    "SELECT tools FROM sessions WHERE session = ?1",
                    params![session],
                    |row| row.get(0),
                )
                .optional()?;
            let tools = tools.map(Digest::new).transpose();
            tools.map_err(|error| StoreError::Backend(error.into()))
        });
        read.await
    }

    async fn keep_session_tools(&self, session: &str, tools: &Digest) -> Result<(), StoreError> {
        let (session, tools) = (session.to_owned(), tools.clone());
        let write = self.database.run(move |connection| {
            connection.execute(
                "INSERT INTO sessions (session, tools) VALUES (?1, ?2)
                 ON CONFLICT (session) DO UPDATE SET tools = excluded.tools",
                params![session, tools.as_str()],
            )?;
            Ok(())
        });
        write.await
    }

    async fn preparations(&self) -> Result<Vec<PreparationRecord>, StoreError> {
        let read = self.database.run(|connection| {
            let mut statement =
                connection.prepare("SELECT state FROM preparations ORDER BY rowid")?;
            let states = statement.query_map([], |row| row.get::<_, String>(0))?;
            states
                .map(|state| Ok(serde_json::from_str(&state?)?))
                .collect()
        });
        read.await
    }

    async fn load_preparation(
        &self,
        request_id: &str,
    ) -> Result<Option<PreparationEntry>, StoreError> {
        let request_id = request_id.to_owned();
        let read = self.database.run(move |connection| {
            let row: Option<(String, String, Option<String>)> = connection
                .query_row(
                    "SELECT state, completion, context FROM preparations WHERE request_id = ?1",
                    params![request_id],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                )
                .optional()?;
            row_to_preparation(row)
        });
        read.await
    }

    async fn load_preparation_by_reference(
        &self,
        reference: &str,
    ) -> Result<Option<PreparationEntry>, StoreError> {
        let reference = reference.to_owned();
        let read = self.database.run(move |connection| {
            let row: Option<(String, String, Option<String>)> = connection
                .query_row(
                    "SELECT state, completion, context FROM preparations WHERE reference = ?1",
                    params![reference],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                )
                .optional()?;
            row_to_preparation(row)
        });
        read.await
    }

    async fn commit_preparation(&self, entry: &PreparationEntry) -> Result<(), StoreError> {
        let entry = entry.clone();
        let write = self
            .database
            .run(move |connection| upsert_preparation(connection, &entry));
        write.await
    }

    async fn remove_preparations(&self, request_ids: &[String]) -> Result<(), StoreError> {
        let request_ids = request_ids.to_vec();
        let write = self.database.run(move |connection| {
            let transaction =
                connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
            for request_id in request_ids {
                transaction.execute(
                    "DELETE FROM preparations WHERE request_id = ?1",
                    params![request_id],
                )?;
            }
            transaction.commit()?;
            Ok(())
        });
        write.await
    }

    async fn commit_with_preparation(
        &self,
        execution: &Entry,
        preparation: &PreparationEntry,
    ) -> Result<(), StoreError> {
        let (execution, preparation) = (execution.clone(), preparation.clone());
        let write = self.database.run(move |connection| {
            let transaction =
                connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
            upsert_execution(&transaction, &execution)?;
            upsert_preparation(&transaction, &preparation)?;
            transaction.commit()?;
            Ok(())
        });
        write.await
    }
}
