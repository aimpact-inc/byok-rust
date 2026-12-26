use super::members::{Entry, Found, Identity, Members, Seen, State, Table, this_pid};
use super::records::{Record, Records, Unseen};
use super::system;
use crate::process_tree::NotProven;
use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::io;

/// One tree with the trees that its own processes own.
#[derive(Debug)]
pub(super) struct Tracked {
    pub records: Records,
    pub owner: Identity,
    pub members: Members,
    /// The members as they were last recorded.
    pub written: Vec<Seen>,
    /// Somebody has asked for the end of the tree.
    pub ending: bool,
    /// Nobody holds the tree any more.
    pub dropped: bool,
    /// An orphan runs that this tree or another one may have created.
    pub contested: bool,
    /// Processes that did not belong to the tree while its root still adopted everything.
    strangers: HashSet<Identity>,
    nested: Vec<Members>,
    /// The trees whose record does not tell their members, so that some may be missing.
    unseen: BTreeMap<Identity, Unseen>,
    /// Why the directory of the records could not be read at the last look.
    unread: Option<String>,
    before: BTreeSet<Identity>,
    stopped_before: bool,
    /// How many steps to the end in a row have found nothing of the tree.
    pub quiet: u32,
    /// The same for all looks, without the trees that its processes own.
    empty: u32,
    /// Monotonic table sequence when the tree entered `OWNED`, and the latest table applied to it.
    pub born_seq: u64,
    pub last_table_seq: u64,
}

impl Tracked {
    pub(super) fn new(records: Records, owner: Identity, members: Members) -> Self {
        Self {
            records,
            owner,
            written: members.seen.clone(),
            members,
            ending: false,
            dropped: false,
            contested: false,
            strangers: HashSet::new(),
            nested: Vec::new(),
            unseen: BTreeMap::new(),
            unread: None,
            before: BTreeSet::new(),
            stopped_before: false,
            quiet: 0,
            empty: 0,
            born_seq: 0,
            last_table_seq: 0,
        }
    }

    pub(super) fn orphan(records: Records, record: &Record) -> Self {
        let mut tree = Self::new(records, record.owner, tree_of(record));
        tree.note(record);
        tree
    }

    pub(super) fn root(&self) -> Identity {
        self.members.root
    }

    pub(super) fn keep(&mut self, table: &Table, found: Found) {
        if system::ADOPTS && table.adopts(self.root()) {
            self.strangers = table
                .iter()
                .filter(|entry| !found.holds(entry.id.pid) && table.has_ancestors(entry))
                .map(|entry| entry.id)
                .collect();
        }
        self.members.keep(table, found);
        let doubtful = self.contested || !self.members.doubtful.is_empty();
        self.empty = if self.members.running.is_empty() && !doubtful {
            self.empty + 1
        } else {
            0
        };
    }

    /// Whether an orphan that this process adopted can come from the tree. One that had nobody left
    /// at two looks creates nothing any more, also while its owner still holds it.
    pub(super) fn can_have_created(&self, table: &Table, orphan: &Entry) -> bool {
        self.empty < 2
            && !table.adopts(self.root())
            && orphan.id.start >= self.root().start
            && !self.strangers.contains(&orphan.id)
    }

    /// Whether a tree that a process of this one owned has recorded the orphan.
    pub(super) fn has_recorded(&self, orphan: &Entry) -> bool {
        self.records.all().is_ok_and(|recorded| {
            below(&[self.root()], &recorded)
                .iter()
                .any(|record| record.names(orphan.id, orphan.session))
        })
    }

    /// `true` proves that nothing of the tree runs. An error means that more looks are of no use now.
    ///
    /// `recorded` was read before the table, so what an owner added in between is found by the next
    /// look, and the proof needs two quiet ones.
    pub(super) fn is_gone(
        &mut self,
        table: &Table,
        recorded: &io::Result<Vec<Record>>,
    ) -> Result<bool, NotProven> {
        self.unread = None;
        let mut learned = false;
        match recorded {
            Ok(recorded) => {
                learned = self.read_again(recorded);
                let mut roots = vec![self.root()];
                roots.extend(self.nested.iter().map(|members| members.root));
                for record in below(&roots, recorded) {
                    self.nested.push(tree_of(record));
                    self.note(record);
                }
            }
            Err(error) => self.unread = Some(error.to_string()),
        }
        for members in &mut self.nested {
            let found = members.find(table);
            members.keep(table, found);
        }

        let running = self.running();
        if running.keys().any(|id| id.pid == this_pid()) {
            return Err(NotProven("this process belongs to the tree".into()));
        }
        let doubtful = self.contested || self.all().any(|members| !members.doubtful.is_empty());
        // Nobody has looked yet for what was just learned.
        if running.is_empty() && !doubtful && !learned {
            self.quiet += 1;
        } else {
            self.quiet = 0;
        }
        if self.quiet >= 2 && !self.unseen.is_empty() {
            return Err(self.problem());
        }
        Ok(self.quiet >= 2 && self.unread.is_none())
    }

    /// Does the next step to the end of the tree. `true` proves that it is reached. An error means
    /// that more steps are of no use now.
    ///
    /// First every member is stopped. A stopped process creates nothing, and its children stay
    /// linked to it. When two looks in a row see the same members, and all of them stopped, they are
    /// killed. A fork that was under way until then is found by the looks after the kill, because
    /// a member that is gone still counts at the next one.
    pub(super) fn advance(
        &mut self,
        table: &Table,
        recorded: &io::Result<Vec<Record>>,
        last: bool,
    ) -> Result<bool, NotProven> {
        if self.is_gone(table, recorded)? {
            return Ok(true);
        }
        let running = self.running();
        let same = running.keys().eq(&self.before);
        let stopped = running.values().all(|entry| entry.state == State::Stopped);
        if last || (same && stopped && self.stopped_before) {
            self.kill();
        } else {
            for (id, entry) in &running {
                if entry.state != State::Stopped {
                    signal(*id, libc::SIGSTOP);
                } else if same
                    && table.get(entry.parent).is_some_and(|parent| {
                        parent.state == State::Running && running.contains_key(&parent.id)
                    })
                {
                    // A parent inside `vfork` cannot stop before this child is gone.
                    signal(*id, libc::SIGKILL);
                }
            }
        }
        self.before = running.into_keys().collect();
        self.stopped_before = stopped;
        Ok(false)
    }

    /// Children go first. The death of a parent can make the system continue the stopped process
    /// groups of its children, and then they must not run any more.
    pub(super) fn kill(&self) {
        let running = self.running();
        let by_pid: BTreeMap<i32, &Entry> =
            running.iter().map(|(id, entry)| (id.pid, entry)).collect();
        let mut order: Vec<&Entry> = running.values().collect();
        order.sort_by_cached_key(|entry| {
            let ancestors =
                std::iter::successors(Some(*entry), |entry| by_pid.get(&entry.parent).copied());
            Reverse(ancestors.take(running.len()).count())
        });
        for entry in order {
            signal(entry.id, libc::SIGKILL);
        }
    }

    pub(super) fn problem(&self) -> NotProven {
        let mut text = format!(
            "still running: {:?}",
            self.running().keys().map(|id| id.pid).collect::<Vec<_>>()
        );
        let doubtful: BTreeSet<_> = self.all().flat_map(|members| &members.doubtful).collect();
        if !doubtful.is_empty() {
            text += &format!("; sessions that may have been reused: {doubtful:?}");
        }
        if self.contested {
            text += "; an orphan runs that may belong to another tree of this process";
        }
        for (root, unseen) in &self.unseen {
            text += &match unseen {
                Unseen::Damaged => format!("; the record of root {} is damaged", root.pid),
                Unseen::Unread(error) => {
                    format!("; the record of root {} cannot be read: {error}", root.pid)
                }
            };
        }
        if let Some(unread) = &self.unread {
            text += &format!("; {unread}");
        }
        NotProven(text)
    }

    /// Call it only after the end was proven.
    pub(super) fn forget(&self) {
        for members in &self.nested {
            for record in self.records.all().into_iter().flatten() {
                if record.root == members.root {
                    self.records.remove(record.owner, record.root);
                }
            }
        }
        self.records.remove(self.owner, self.root());
    }

    fn all(&self) -> impl Iterator<Item = &Members> {
        std::iter::once(&self.members).chain(&self.nested)
    }

    fn running(&self) -> BTreeMap<Identity, Entry> {
        self.all()
            .flat_map(|members| &members.running)
            .map(|entry| (entry.id, *entry))
            .collect()
    }

    fn note(&mut self, record: &Record) {
        if let Err(unseen) = &record.seen {
            self.unseen.insert(record.root, unseen.clone());
        }
    }

    /// Takes in what could not be read before. A record that is gone counts as read, because its
    /// owner removes it only after its tree was proven ended. Returns whether it learned something.
    fn read_again(&mut self, recorded: &[Record]) -> bool {
        let mut learned = false;
        self.unseen.retain(|root, unseen| {
            let Some(record) = recorded.iter().find(|record| record.root == *root) else {
                return false;
            };
            let (Unseen::Unread(_), Ok(seen)) = (&*unseen, &record.seen) else {
                return true;
            };
            let known = std::iter::once(&mut self.members).chain(&mut self.nested);
            for members in known.filter(|members| members.root == *root) {
                members.learn(seen);
                learned = true;
            }
            false
        });
        learned
    }
}

fn tree_of(record: &Record) -> Members {
    let seen = record.seen.as_deref().unwrap_or_default();
    Members::from_record(record.root, seen)
}

/// The records of all trees whose owner is in `roots` or in one of these trees.
fn below<'r>(roots: &[Identity], recorded: &'r [Record]) -> Vec<&'r Record> {
    let mut roots = roots.to_vec();
    let mut below = Vec::new();
    let mut index = 0;
    while index < roots.len() {
        for record in recorded {
            if record.owner == roots[index] && !roots.contains(&record.root) {
                roots.push(record.root);
                below.push(record);
            }
        }
        index += 1;
    }
    below
}

/// Checks the identity again, so that a number that was reused since the table was read is spared.
/// The next look decides whether the signal worked.
#[allow(unsafe_code)]
fn signal(id: Identity, signal: libc::c_int) {
    if let Ok(Some(entry)) = system::read(id.pid)
        && entry.id == id
    {
        // SAFETY: `kill` takes no pointer.
        unsafe { libc::kill(id.pid, signal) };
    }
}
