use crate::sqlite::{Database, Format};
use crate::{ProfileStore, StoreError};
use async_trait::async_trait;
use byok_kernel::AgentId;
use rusqlite::{OptionalExtension, TransactionBehavior, params};
use std::path::Path;

const PROFILES: Format = Format {
    // "byop" in ASCII.
    owner: 0x6279_6f70,
    version: 1,
    schema: "
CREATE TABLE profiles (
    agent  TEXT NOT NULL PRIMARY KEY,
    record TEXT NOT NULL
) STRICT;
CREATE TABLE sessions (
    agent   TEXT NOT NULL,
    session TEXT NOT NULL,
    record  TEXT NOT NULL,
    PRIMARY KEY (agent, session)
) STRICT, WITHOUT ROWID;
",
};

/// The profiles of an installation in a file of its own. It lies outside the homes, so no agent has
/// it in its workspace.
#[derive(Clone, Debug)]
pub struct SqliteProfileStore {
    database: Database,
}

impl SqliteProfileStore {
    /// Opens or creates the file. One with another format or another owner is refused before anything
    /// is written to it.
    pub fn open(path: &Path) -> Result<Self, StoreError> {
        Ok(Self {
            database: Database::open(path, &PROFILES)?,
        })
    }
}

#[async_trait]
impl ProfileStore for SqliteProfileStore {
    async fn profile(&self, agent: &AgentId) -> Result<Option<String>, StoreError> {
        let agent = agent.clone();
        let read = self.database.run(move |connection| {
            let query = "SELECT record FROM profiles WHERE agent = ?1";
            let record = connection.query_row(query, params![agent.as_str()], |row| row.get(0));
            Ok(record.optional()?)
        });
        read.await
    }

    async fn put_profile(&self, agent: &AgentId, record: String) -> Result<(), StoreError> {
        let agent = agent.clone();
        let write = self.database.run(move |connection| {
            let transaction =
                connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
            transaction.execute(
                "INSERT INTO profiles (agent, record) VALUES (?1, ?2)
                 ON CONFLICT (agent) DO UPDATE SET record = excluded.record",
                params![agent.as_str(), record],
            )?;
            transaction.execute(
                "DELETE FROM sessions WHERE agent = ?1",
                params![agent.as_str()],
            )?;
            transaction.commit()?;
            Ok(())
        });
        write.await
    }

    async fn session(&self, agent: &AgentId, session: &str) -> Result<Option<String>, StoreError> {
        let (agent, session) = (agent.clone(), session.to_owned());
        let read = self.database.run(move |connection| {
            let query = "SELECT record FROM sessions WHERE agent = ?1 AND session = ?2";
            let keys = params![agent.as_str(), session];
            let record = connection.query_row(query, keys, |row| row.get(0));
            Ok(record.optional()?)
        });
        read.await
    }

    async fn put_session(
        &self,
        agent: &AgentId,
        session: &str,
        record: String,
    ) -> Result<(), StoreError> {
        let (agent, session) = (agent.clone(), session.to_owned());
        let write = self.database.run(move |connection| {
            // One statement is one transaction.
            connection.execute(
                "INSERT INTO sessions (agent, session, record) VALUES (?1, ?2, ?3)
                 ON CONFLICT (agent, session) DO UPDATE SET record = excluded.record",
                params![agent.as_str(), session, record],
            )?;
            Ok(())
        });
        write.await
    }
}
