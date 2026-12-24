//! Who belongs to a tree.
//!
//! A process belongs to it when its parent does, when its session does, or, on macOS, when the
//! process that created it did. Three rules of the kernels make this safe:
//!
//! - Only a process itself can move into a new session, which is numbered after it. The root starts
//!   a session of its own, so a session with one member in it holds nobody else.
//! - A process number is not given away while a process or a session uses it.
//! - A unique id of macOS is never given away again, and a version only after 2^32 others.
//!
//! What is known about a member is kept for one look after the system last listed it. A process that
//! is gone creates nothing, so the first look without it already sees every child that it left. The
//! second one makes up for a table that is not read in one instant.

use super::system;
use crate::process_tree::LOOK_EVERY;
use std::collections::{HashMap, HashSet};
use std::io;
use std::time::Instant;

/// After a pause of this many looks, a number without a living witness may have been reused.
const TRUSTED_LOOKS: u32 = 5;

/// A process number is reused. Together with the start time it names one process of this boot.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub(super) struct Identity {
    pub pid: i32,
    pub start: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum State {
    Running,
    Stopped,
    Ended,
}

/// How macOS names one process. The version is new after each `exec`. Zero is no process.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct Mark {
    pub unique: u64,
    pub version: u32,
}

/// Unlike the parent, the creator stays when it dies. But an `exec` after that replaces its unique
/// id with the one of launchd and keeps only its version, as it was at the fork.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Lineage {
    pub own: Mark,
    pub creator: Mark,
}

/// One process in a table of the system.
#[derive(Clone, Copy, Debug)]
pub(super) struct Entry {
    pub id: Identity,
    pub parent: i32,
    pub session: Option<i32>,
    pub state: State,
    /// It is on its way out and may have closed its files. Linux tells this only about the main
    /// thread, and the others may go on.
    pub exiting: bool,
    pub lineage: Option<Lineage>,
}

impl Entry {
    /// Whether a root certainly takes in the orphans below it. The kernel gives them to a process
    /// while one of its threads is not exiting, and only the main thread is known here. So `false`
    /// means that nobody can tell: it may still adopt, or its orphans already go to the owner.
    pub(super) fn adopts(&self) -> bool {
        self.state != State::Ended && !self.exiting
    }
}

#[derive(Debug)]
pub(super) struct Table {
    entries: Vec<Entry>,
    by_pid: HashMap<i32, usize>,
}

impl Table {
    pub(super) fn read() -> io::Result<Self> {
        let table = Self::new(system::processes()?);
        if table.get(this_pid()).is_none() {
            return Err(io::Error::other(
                "the process table is not the one of this process",
            ));
        }
        Ok(table)
    }

    pub(super) fn new(mut entries: Vec<Entry>) -> Self {
        // Creators come before what they created, so one pass finds nearly every member.
        entries.sort_unstable_by_key(|entry| entry.id.start);
        let by_pid = entries
            .iter()
            .enumerate()
            .map(|(index, entry)| (entry.id.pid, index))
            .collect();
        Self { entries, by_pid }
    }

    pub(super) fn iter(&self) -> impl Iterator<Item = &Entry> {
        self.entries.iter()
    }

    pub(super) fn get(&self, pid: i32) -> Option<&Entry> {
        self.by_pid.get(&pid).map(|index| &self.entries[*index])
    }

    /// Whether the table holds every ancestor. One that ended while the table was read is missing,
    /// and then nothing shows where the process comes from.
    pub(super) fn has_ancestors(&self, entry: &Entry) -> bool {
        let mut parent = entry.parent;
        for _ in 0..self.entries.len() {
            if parent == 0 {
                return true;
            }
            let Some(entry) = self.get(parent) else {
                return false;
            };
            parent = entry.parent;
        }
        false
    }

    pub(super) fn runs(&self, id: Identity) -> bool {
        self.get(id.pid)
            .is_some_and(|entry| entry.id == id && entry.state != State::Ended)
    }

    /// See [`Entry::adopts`].
    pub(super) fn adopts(&self, id: Identity) -> bool {
        self.get(id.pid)
            .is_some_and(|entry| entry.id == id && entry.adopts())
    }
}

pub(super) fn this_pid() -> i32 {
    std::process::id().cast_signed()
}

/// What a record keeps about a member.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Seen {
    pub id: Identity,
    pub session: i32,
    pub mark: Mark,
}

impl Seen {
    /// The session that it is in, and the one that it may have started since.
    fn numbers(&self) -> [i32; 2] {
        [self.session, self.id.pid]
    }
}

/// The members of one tree, as of the last look.
#[derive(Debug)]
pub(super) struct Members {
    pub root: Identity,
    pub running: Vec<Entry>,
    /// Those that the system lists, dead or alive, and those that it listed at the look before.
    pub seen: Vec<Seen>,
    listed: HashSet<Identity>,
    numbers: HashSet<i32>,
    /// Sessions that a member was in, while nothing shows that they are still the same. Whoever is
    /// in there may be a stranger. It is neither killed nor taken as proof.
    pub doubtful: HashSet<i32>,
    looked: Option<Instant>,
}

/// The members in one table, before they are kept.
#[derive(Debug)]
pub(super) struct Found {
    root: Identity,
    known: HashSet<Identity>,
    uniques: HashSet<u64>,
    versions: HashSet<u32>,
    sessions: HashSet<i32>,
    pids: HashSet<i32>,
    doubtful: HashSet<i32>,
    trusted: bool,
}

impl Members {
    /// `root` has not run yet.
    pub(super) fn new(root: &Entry) -> Self {
        let mut members = Self::from_record(root.id, &[seen(root.id, root)]);
        members.running.push(*root);
        members.listed.insert(root.id);
        members.looked = Some(Instant::now());
        members
    }

    /// An unknown time has passed since the record was written.
    pub(super) fn from_record(root: Identity, seen: &[Seen]) -> Self {
        Self {
            root,
            running: Vec::new(),
            seen: seen.to_vec(),
            listed: HashSet::new(),
            numbers: seen
                .iter()
                .flat_map(Seen::numbers)
                .chain([root.pid])
                .collect(),
            doubtful: HashSet::new(),
            looked: None,
        }
    }

    /// Adds what a record tells. Nothing shows that its numbers are still the same.
    pub(super) fn learn(&mut self, seen: &[Seen]) {
        self.numbers.extend(seen.iter().flat_map(Seen::numbers));
        self.seen.extend_from_slice(seen);
        self.looked = None;
    }

    pub(super) fn find(&self, table: &Table) -> Found {
        let marks = || {
            let marks = self.seen.iter().map(|seen| seen.mark);
            marks.filter(|mark| *mark != Mark::default())
        };
        let mut found = Found {
            root: self.root,
            known: self
                .seen
                .iter()
                .map(|seen| seen.id)
                .chain([self.root])
                .collect(),
            uniques: marks().map(|mark| mark.unique).collect(),
            versions: marks().map(|mark| mark.version).collect(),
            sessions: HashSet::new(),
            pids: HashSet::new(),
            doubtful: self.doubtful.clone(),
            trusted: self
                .looked
                .is_some_and(|looked| looked.elapsed() < LOOK_EVERY * TRUSTED_LOOKS),
        };
        found.close(table);
        let mut more = false;
        for number in &self.numbers {
            // A process with this number that is not a member shows that the number was reused.
            if found.sessions.contains(number) || table.get(*number).is_some() {
                continue;
            }
            if found.trusted {
                more |= found.sessions.insert(*number);
            } else {
                found.doubtful.insert(*number);
            }
        }
        if more {
            found.close(table);
        }
        found
    }

    pub(super) fn keep(&mut self, table: &Table, found: Found) {
        let mut before: HashMap<Identity, Seen> =
            self.seen.drain(..).map(|seen| (seen.id, seen)).collect();
        let listed: Vec<&Entry> = table
            .iter()
            .filter(|entry| found.pids.contains(&entry.id.pid))
            .collect();
        self.numbers.clear();
        for entry in &listed {
            let mut seen = seen(self.root, entry);
            // The system tells less about a dead process.
            if let Some(before) = before.remove(&entry.id) {
                if entry.session.is_none() {
                    seen.session = before.session;
                }
                if entry.lineage.is_none() {
                    seen.mark = before.mark;
                }
            }
            self.numbers.extend(seen.numbers());
            self.seen.push(seen);
        }
        // Those that are not listed any more. At the first look, all that the record names.
        before.retain(|id, _| self.looked.is_none() || self.listed.contains(id));
        if found.trusted {
            // A process that is no member shows that its number was reused, also after it ended.
            self.numbers.extend(
                before.values().flat_map(Seen::numbers).filter(|number| {
                    found.sessions.contains(number) || table.get(*number).is_none()
                }),
            );
        }
        let mut gone: Vec<Seen> = before.into_values().collect();
        gone.sort_unstable_by_key(|seen| seen.id);
        self.seen.extend(gone);
        self.listed = listed.iter().map(|entry| entry.id).collect();
        self.running = listed
            .into_iter()
            .filter(|entry| entry.state != State::Ended)
            .copied()
            .collect();
        self.doubtful = found.doubtful;
        self.doubtful.retain(|session| {
            table.iter().any(|entry| {
                entry.state != State::Ended
                    && entry.session == Some(*session)
                    && !found.pids.contains(&entry.id.pid)
            })
        });
        self.looked = Some(Instant::now());
    }
}

impl Found {
    pub(super) fn holds(&self, pid: i32) -> bool {
        self.pids.contains(&pid)
    }

    /// Takes in an orphan that is not linked to the tree any more, with everything below it.
    pub(super) fn add(&mut self, table: &Table, orphan: &Entry) {
        self.known.insert(orphan.id);
        self.close(table);
    }

    fn close(&mut self, table: &Table) {
        loop {
            let before = self.pids.len();
            for entry in table.iter() {
                if !self.pids.contains(&entry.id.pid) && self.owns(entry) {
                    let seen = seen(self.root, entry);
                    self.pids.insert(entry.id.pid);
                    self.sessions.extend(seen.numbers());
                    if let Some(lineage) = entry.lineage {
                        self.uniques.insert(lineage.own.unique);
                        self.versions.insert(lineage.own.version);
                    }
                }
            }
            if self.pids.len() == before {
                return;
            }
        }
    }

    fn owns(&self, entry: &Entry) -> bool {
        self.known.contains(&entry.id)
            || self.pids.contains(&entry.parent)
            || entry
                .session
                .is_some_and(|session| self.sessions.contains(&session))
            || entry.lineage.is_some_and(|lineage| {
                self.uniques.contains(&lineage.creator.unique)
                    || self.versions.contains(&lineage.creator.version)
            })
    }
}

fn seen(root: Identity, entry: &Entry) -> Seen {
    let session = if entry.id == root {
        // Until the root has started its session it is in the one of its owner, which is not ours.
        root.pid
    } else {
        // macOS does not tell the session of a dead process. It matters only if it led one.
        entry.session.unwrap_or(entry.id.pid)
    };
    Seen {
        id: entry.id,
        session,
        mark: entry.lineage.map(|lineage| lineage.own).unwrap_or_default(),
    }
}
