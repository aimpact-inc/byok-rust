use crate::sqlite::{Database, Format};
use crate::{MemberStore, StoreError};
use async_trait::async_trait;
use rusqlite::{OptionalExtension, params};
use std::path::Path;

const MEMBERS: Format = Format {
    // "byoe" in ASCII.
    owner: 0x6279_6f65,
    version: 1,
    schema: "
CREATE TABLE member (
    one    INTEGER NOT NULL PRIMARY KEY CHECK (one = 1),
    record TEXT    NOT NULL
) STRICT;
",
};

/// The membership of an installation in a file of its own, because no commit covers it together with
/// the journal or the mailbox.
#[derive(Clone, Debug)]
pub struct SqliteMemberStore {
    database: Database,
}

impl SqliteMemberStore {
    /// Opens or creates the file. One with another format or another owner is refused before anything
    /// is written to it.
    pub fn open(path: &Path) -> Result<Self, StoreError> {
        Ok(Self {
            database: Database::open(path, &MEMBERS)?,
        })
    }
}

#[async_trait]
impl MemberStore for SqliteMemberStore {
    async fn load(&self) -> Result<Option<String>, StoreError> {
        let read = self.database.run(|connection| {
            let record = connection
                .query_row("SELECT record FROM member", [], |row| row.get(0))
                .optional()?;
            Ok(record)
        });
        read.await
    }

    async fn save(&self, record: String) -> Result<(), StoreError> {
        let write = self.database.run(move |connection| {
            // One statement is one transaction.
            connection.execute(
                "INSERT INTO member (one, record) VALUES (1, ?1)
                 ON CONFLICT (one) DO UPDATE SET record = excluded.record",
                params![record],
            )?;
            Ok(())
        });
        write.await
    }
}
