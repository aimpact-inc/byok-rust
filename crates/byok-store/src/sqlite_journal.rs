use crate::sqlite::{Database, Format};
use crate::{Entry, Journal, StoreError};
use async_trait::async_trait;
use byok_kernel::device::Execution;
use byok_kernel::{AttemptId, Digest};
use rusqlite::{OptionalExtension, TransactionBehavior, params};
use std::path::Path;

const JOURNAL: Format = Format {
    // "byoj" in ASCII.
    owner: 0x6279_6f6a,
    version: 3,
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
",
};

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
        let write = self.database.run(move |connection| {
            let attempt = entry.execution.offer().attempt.as_str();
            let state = serde_json::to_string(&entry.execution)?;
            // One statement is one transaction.
            connection.execute(
                "INSERT INTO executions (attempt, state, offer, report, message)
                 VALUES (?1, ?2, ?3, ?4, ?5)
                 ON CONFLICT (attempt) DO UPDATE SET
                     state = excluded.state, report = excluded.report, message = excluded.message",
                params![attempt, state, entry.offer, entry.report, entry.message],
            )?;
            Ok(())
        });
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
}
