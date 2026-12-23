//! Checks for whoever puts rows into this store: what a command costs, and what a kill leaves.
#![allow(clippy::unwrap_used, clippy::wildcard_enum_match_arm)]

use crate::SqliteStore;
use rusqlite::StatementStatus;
use rusqlite::trace::{TraceEvent, TraceEventCodes};
use rusqlite::types::Value;
use std::io::{Read, Write};
use std::path::Path;
use std::process::{Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// The statements of one call.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Work {
    pub statements: u32,
    pub rows_returned: u32,
    pub rows_written: u64,
    /// Steps of the SQLite machine. Every row that a statement visits costs at least one.
    pub steps: i32,
    /// Rows that a statement visited without an index, and rows that it sorted.
    pub scanned: i32,
}

#[derive(Clone, Debug)]
pub struct Meter {
    store: SqliteStore,
    work: Arc<Mutex<Work>>,
}

impl Meter {
    pub fn new(store: SqliteStore) -> Self {
        let work = Arc::<Mutex<Work>>::default();
        let counted = work.clone();
        let count = move |event: TraceEvent<'_>| {
            let mut work = counted.lock().unwrap();
            if let TraceEvent::Row(_) = event {
                work.rows_returned += 1;
            } else if let TraceEvent::Profile(statement, _) = event {
                work.statements += 1;
                work.steps += statement.get_status(StatementStatus::VmStep);
                work.scanned += statement.get_status(StatementStatus::FullscanStep);
                work.scanned += statement.get_status(StatementStatus::Sort);
            }
        };
        let mask = TraceEventCodes::SQLITE_TRACE_ROW | TraceEventCodes::SQLITE_TRACE_PROFILE;
        let mut connection = store.database.connection.lock().unwrap();
        connection.trace_v2(mask, Some(count)).unwrap();
        drop(connection);
        Self { store, work }
    }

    pub fn store(&self) -> &SqliteStore {
        &self.store
    }

    fn written(&self) -> u64 {
        let connection = self.store.database.connection.lock().unwrap();
        connection.total_changes()
    }

    pub async fn measure<T>(&self, call: impl Future<Output = T>) -> (Work, T) {
        *self.work.lock().unwrap() = Work::default();
        let before = self.written();
        let result = call.await;
        let mut work = *self.work.lock().unwrap();
        work.rows_written = self.written() - before;
        (work, result)
    }
}

/// Lets a store write without waiting for the disk, to prepare a long past.
pub fn relax(store: &SqliteStore) {
    let connection = store.database.connection.lock().unwrap();
    let relaxed = "PRAGMA synchronous = OFF";
    connection.execute_batch(relaxed).unwrap();
}

/// Every row of the store except the devices.
pub fn dump(path: &Path) -> Vec<String> {
    let store = SqliteStore::open(path).unwrap();
    let connection = store.database.connection.lock().unwrap();
    let mut rows = Vec::new();
    for table in [
        "attempts",
        "runs",
        "requests",
        "queues",
        "extension_rows",
        "extension_places",
        "streams",
        "mailbox",
    ] {
        let sql = format!("SELECT * FROM {table}");
        let mut statement = connection.prepare(&sql).unwrap();
        let columns = statement.column_count();
        let found = statement.query_map([], |row| {
            let values = (0..columns).map(|index| row.get::<_, Value>(index));
            Ok(format!("{table} {:?}", values.collect::<Vec<_>>()))
        });
        rows.extend(found.unwrap().map(Result::unwrap));
    }
    rows
}

const POINT: &str = "BYOK_STORE_KILL_POINT";
const REACHED: &str = "KILL_POINT_REACHED";

/// Set in a process that [`kill_at_write`] started. It has to call [`stop_at_write`] with it.
pub fn point() -> Option<usize> {
    let point = std::env::var(POINT).ok()?;
    Some(point.parse().unwrap())
}

/// Makes this process wait for its killer before or after the statement with this number. A
/// statement that only reads is not counted.
pub fn stop_at_write(store: &SqliteStore, point: usize) {
    let mut passed = 0;
    let stop = move |event: TraceEvent<'_>| {
        let sql = match &event {
            TraceEvent::Stmt(statement, _) | TraceEvent::Profile(statement, _) => statement.sql(),
            _ => return,
        };
        if sql.starts_with("SELECT") {
            return;
        }
        if passed == point {
            let mut out = std::io::stdout();
            writeln!(out, "{REACHED}").unwrap();
            out.flush().unwrap();
            std::thread::sleep(Duration::from_secs(600));
        }
        passed += 1;
    };
    let mask = TraceEventCodes::SQLITE_TRACE_STMT | TraceEventCodes::SQLITE_TRACE_PROFILE;
    let mut connection = store.database.connection.lock().unwrap();
    connection.trace_v2(mask, Some(stop)).unwrap();
}

/// Runs one test of this executable again, in a process of its own that works in `directory`, and
/// kills it at the point. `false` when the test ended before it came there.
pub fn kill_at_write(test: &str, directory: &Path, point: usize) -> bool {
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", test, "--nocapture"])
        .env(POINT, point.to_string())
        .current_dir(directory)
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut output = child.stdout.take().unwrap();
    let (mut text, mut buffer) = (Vec::new(), [0; 256]);
    let killed = loop {
        let count = output.read(&mut buffer).unwrap();
        text.extend_from_slice(&buffer[..count]);
        if String::from_utf8_lossy(&text).contains(REACHED) {
            child.kill().unwrap();
            break true;
        }
        if count == 0 {
            break false;
        }
    };
    let status = child.wait().unwrap();
    assert_ne!(killed, status.success(), "{status}");
    killed
}
