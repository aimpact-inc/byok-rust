//! A thread looks at all trees of this process together. See `members` for what it looks for and
//! `tracked` for how a tree ends.

#[cfg(target_os = "linux")]
mod linux;
#[cfg(target_os = "macos")]
mod macos;
mod members;
mod records;
mod tracked;

#[cfg(target_os = "linux")]
use linux as system;
#[cfg(target_os = "macos")]
use macos as system;

use super::{LOOK_EVERY, NotProven, POLL, SpawnError};
use members::{Entry, Found, Identity, Members, State, Table, this_pid};
use parking_lot::{Condvar, Mutex, MutexGuard};
use records::Records;
use std::collections::{BTreeSet, HashSet};
use std::io::{self, PipeReader, PipeWriter, Read, Write};
use std::os::fd::{AsRawFd, RawFd};
use std::os::unix::process::CommandExt;
use std::path::Path;
use std::process::{Child, Command};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread;
use std::time::Instant;
use tracked::Tracked;

/// The trees that this process owns and that are not proven ended. There is one set, because an
/// orphan is adopted by the process and not by one of its trees.
#[derive(Debug)]
struct Owned {
    trees: Vec<Tracked>,
    watch: Option<Arc<system::Watch>>,
    writes: bool,
}

static OWNED: Mutex<Owned> = Mutex::new(Owned {
    trees: Vec::new(),
    watch: None,
    writes: false,
});
/// A tree was added, or its members changed.
static CHANGED: Condvar = Condvar::new();
/// Held while a record is written or removed, so that no record comes back. Taken before [`OWNED`].
static RECORDS: Mutex<()> = Mutex::new(());
/// Monotonic sequence ordering lock-free process-table reads on systems without orphan adoption.
static TABLE_SEQ: AtomicU64 = AtomicU64::new(1);

impl Owned {
    fn tree(&mut self, root: Identity) -> Option<&mut Tracked> {
        self.trees.iter_mut().find(|tree| tree.root() == root)
    }

    fn remove(&mut self, root: Identity) -> Option<Tracked> {
        let index = self.trees.iter().position(|tree| tree.root() == root)?;
        Some(self.trees.swap_remove(index))
    }

    /// The threads never end. They sleep while there is no tree.
    fn watch(&mut self) -> io::Result<Arc<system::Watch>> {
        if !self.writes {
            thread::Builder::new()
                .name("byok-tree-records".into())
                .spawn(write_records)?;
            self.writes = true;
        }
        if let Some(watch) = &self.watch {
            return Ok(watch.clone());
        }
        let watch = Arc::new(system::Watch::new()?);
        let observed = watch.clone();
        thread::Builder::new()
            .name("byok-trees".into())
            .spawn(move || observe(&observed))?;
        self.watch = Some(watch.clone());
        Ok(watch)
    }

    fn table(&self) -> io::Result<Table> {
        self.steady(Table::read, system::read)
    }

    /// A table is not read in one instant. A root that adopts in it may have begun to exit since, and
    /// the same table can then show an orphan of it. So a root must still adopt afterwards, or the
    /// table is read again. That happens only when a root has begun to exit. An `exec` from another
    /// thread takes this back, so the same root can cause it again, but only with one more `exec`.
    fn steady(
        &self,
        mut table: impl FnMut() -> io::Result<Table>,
        mut read: impl FnMut(i32) -> io::Result<Option<Entry>>,
    ) -> io::Result<Table> {
        'read: loop {
            let table = table()?;
            if system::ADOPTS {
                for root in self.trees.iter().map(Tracked::root) {
                    if !table.adopts(root) {
                        continue;
                    }
                    let now = read(root.pid)?;
                    if !now.is_some_and(|entry| entry.id == root && entry.adopts()) {
                        continue 'read;
                    }
                }
            }
            return Ok(table);
        }
    }

    /// `table` comes from [`Self::table`].
    fn look(&mut self, table: &Table) {
        let mut found: Vec<_> = self
            .trees
            .iter()
            .map(|tree| tree.members.find(table))
            .collect();
        if system::ADOPTS
            && let Some(this) = table.get(this_pid())
        {
            self.assign_orphans(table, this, &mut found);
            self.collect_orphans(table, this);
        }
        for (tree, found) in self.trees.iter_mut().zip(found) {
            tree.keep(table, found);
        }
    }

    /// Whoever runs in another session as a child of this process was started through this module
    /// or was adopted. A root adopts what is below it until it exits, so an orphan that no tree
    /// knows comes from one whose root is exiting or dead.
    fn assign_orphans(&mut self, table: &Table, this: &Entry, found: &mut [Found]) {
        for tree in &mut self.trees {
            tree.contested = false;
        }
        for orphan in table.iter() {
            if orphan.parent != this.id.pid
                || orphan.session == this.session
                || orphan.state == State::Ended
                || found.iter().any(|found| found.holds(orphan.id.pid))
            {
                continue;
            }
            let mut from: Vec<usize> = (0..self.trees.len())
                .filter(|tree| self.trees[*tree].can_have_created(table, orphan))
                .collect();
            if from.len() > 1 {
                let recorded: Vec<usize> = from
                    .iter()
                    .copied()
                    .filter(|tree| self.trees[*tree].has_recorded(orphan))
                    .collect();
                if !recorded.is_empty() {
                    from = recorded;
                }
            }
            // If all of them are to end anyway, it does not matter which one it was.
            let known = from.len() == 1 || from.iter().all(|tree| self.trees[*tree].ending);
            for tree in from {
                if known {
                    found[tree].add(table, orphan);
                } else {
                    self.trees[tree].contested = true;
                }
            }
        }
    }

    /// Nobody else waits for an adopted process. The roots are left to whoever holds their tree.
    fn collect_orphans(&self, table: &Table, this: &Entry) {
        for entry in table.iter() {
            if entry.state == State::Ended
                && entry.parent == this.id.pid
                && entry.session != this.session
                && !self
                    .trees
                    .iter()
                    .any(|tree| tree.root() == entry.id && !tree.dropped)
            {
                collect(entry.id);
            }
        }
    }

    /// Goes on with trees that could not be ended before they were dropped.
    #[must_use]
    fn end_dropped(&mut self) -> Vec<Tracked> {
        let mut ended = Vec::new();
        let recorded: Vec<_> = self
            .trees
            .iter()
            .filter(|tree| tree.dropped)
            .map(|tree| (tree.root(), tree.records.all()))
            .collect();
        if recorded.is_empty() {
            return ended;
        }
        let Ok(table) = self.table() else {
            return ended;
        };
        self.look(&table);
        for (root, recorded) in recorded {
            if let Some(tree) = self.tree(root)
                && tree.advance(&table, &recorded, true) == Ok(true)
            {
                collect(root);
                ended.extend(self.remove(root));
            }
        }
        ended
    }
}

/// Keeps the members up to date while the owner does something else.
fn observe(watch: &system::Watch) {
    let mut watched = HashSet::new();
    loop {
        let (ended, to_watch) = if system::ADOPTS {
            let mut owned = OWNED.lock();
            while owned.trees.is_empty() {
                CHANGED.wait(&mut owned);
            }
            let mut to_watch = Vec::new();
            // Nobody can be told about an error here. The next look repeats the work, and `end`
            // reads the table itself.
            if let Ok(table) = owned.table() {
                owned.look(&table);
                let running: HashSet<Identity> = owned
                    .trees
                    .iter()
                    .flat_map(|tree| &tree.members.running)
                    .map(|entry| entry.id)
                    .collect();
                to_watch.extend(running.difference(&watched).copied());
                watched = running;
            }
            CHANGED.notify_all();
            let ended = owned.end_dropped();
            // A tree that starts many processes wakes this thread all the time. Whoever waits for the
            // lock gets it now, and not at some time between two looks.
            MutexGuard::unlock_fair(owned);
            (ended, to_watch)
        } else {
            {
                let mut owned = OWNED.lock();
                while owned.trees.is_empty() {
                    CHANGED.wait(&mut owned);
                }
            }
            // Without orphan adoption (macOS), trees are independent. Read the process table
            // outside `OWNED` so `spawn` and `end` never wait behind a busy tree's syscalls.
            let seq = TABLE_SEQ.fetch_add(1, Ordering::SeqCst);
            let table = Table::read();
            let (dropped, to_watch, skipped_new) = {
                let mut owned = OWNED.lock();
                let mut to_watch = Vec::new();
                let mut skipped_new = false;
                if let Ok(table) = &table {
                    for tree in &mut owned.trees {
                        if !tree.ending || tree.dropped {
                            if tree.born_seq > seq {
                                skipped_new = true;
                            } else if seq > tree.last_table_seq {
                                let found = tree.members.find(table);
                                tree.keep(table, found);
                                tree.last_table_seq = seq;
                            }
                        }
                    }
                    let running: HashSet<Identity> = owned
                        .trees
                        .iter()
                        .filter(|tree| !tree.ending || tree.dropped)
                        .flat_map(|tree| &tree.members.running)
                        .map(|entry| entry.id)
                        .collect();
                    to_watch.extend(running.difference(&watched).copied());
                    watched = running;
                }
                let dropped: Vec<_> = owned
                    .trees
                    .iter()
                    .filter(|tree| tree.dropped)
                    .map(|tree| (tree.root(), tree.records.clone()))
                    .collect();
                CHANGED.notify_all();
                MutexGuard::unlock_fair(owned);
                (dropped, to_watch, skipped_new)
            };
            // Register fork watches immediately before spending an extra table read on dropped
            // trees, so fast-exiting children (`agent` -> `shell` -> `server`) are not missed.
            let mut look_again = skipped_new;
            for id in to_watch {
                look_again |= watch.add(id.pid);
            }
            let ended = end_dropped_unlocked(dropped);
            ended.iter().for_each(forget);
            if !look_again {
                watch.wait();
            }
            continue;
        };
        ended.iter().for_each(forget);
        let mut look_again = false;
        for id in to_watch {
            look_again |= watch.add(id.pid);
        }
        if !look_again {
            watch.wait();
        }
    }
}

/// Applies an already-read process table (`!ADOPTS`) to every other live non-ending tree so
/// parallel `end()`/`is_gone()` polls help capture short-lived descendants without holding `OWNED`
/// during `Table::read()`.
fn keep_other_live(owned: &mut Owned, skip: Identity, table: &Table, seq: u64) {
    let mut updated = false;
    for tree in &mut owned.trees {
        if tree.root() != skip && !tree.ending && tree.born_seq <= seq && seq > tree.last_table_seq
        {
            let found = tree.members.find(table);
            tree.keep(table, found);
            tree.last_table_seq = seq;
            updated = true;
        }
    }
    if updated {
        CHANGED.notify_all();
    }
}

/// Advances dropped trees outside `OWNED` during the process-table read (`!ADOPTS`).
fn end_dropped_unlocked(dropped: Vec<(Identity, Records)>) -> Vec<Tracked> {
    if dropped.is_empty() {
        return Vec::new();
    }
    // Before the table, see `Tracked::advance`.
    let recorded: Vec<_> = dropped
        .into_iter()
        .map(|(root, records)| (root, records.all()))
        .collect();
    let seq = TABLE_SEQ.fetch_add(1, Ordering::SeqCst);
    let Ok(table) = Table::read() else {
        return Vec::new();
    };
    let mut owned = OWNED.lock();
    let mut ended = Vec::new();
    for (root, recorded) in recorded {
        if let Some(tree) = owned.tree(root)
            && tree.dropped
            && tree.born_seq <= seq
            && seq > tree.last_table_seq
        {
            let found = tree.members.find(&table);
            tree.keep(&table, found);
            tree.last_table_seq = seq;
            if tree.advance(&table, &recorded, true) == Ok(true) {
                collect(root);
                ended.extend(owned.remove(root));
            }
        }
    }
    MutexGuard::unlock_fair(owned);
    ended
}

/// A file system can hold up a write for seconds, so nothing else waits for one.
fn write_records() {
    loop {
        let changed: Vec<_> = {
            let mut owned = OWNED.lock();
            loop {
                let changed: Vec<_> = owned
                    .trees
                    .iter()
                    .filter(|tree| tree.members.seen != tree.written)
                    .map(|tree| {
                        let seen = tree.members.seen.clone();
                        (tree.records.clone(), tree.owner, tree.root(), seen)
                    })
                    .collect();
                if !changed.is_empty() {
                    break changed;
                }
                CHANGED.wait(&mut owned);
            }
        };
        for (records, owner, root, seen) in changed {
            let writing = RECORDS.lock();
            if OWNED.lock().tree(root).is_none() {
                continue;
            }
            let written = records.write(owner, root, &seen).is_ok();
            if written && let Some(tree) = OWNED.lock().tree(root) {
                tree.written = seen;
            }
            drop(writing);
            if !written {
                thread::sleep(LOOK_EVERY);
            }
        }
    }
}

/// Removes the records of a tree that has left [`OWNED`].
fn forget(tree: &Tracked) {
    let _writing = RECORDS.lock();
    tree.forget();
}

#[derive(Debug)]
pub(super) struct Trees {
    records: Records,
}

impl Trees {
    pub(super) fn open(records: &Path) -> io::Result<Self> {
        system::adopt_orphans()?;
        Ok(Self {
            records: Records::new(records, system::boot()?),
        })
    }

    /// The new process waits before it runs the program, until its record is written. If the owner
    /// dies first, the pipe closes and the process exits.
    #[allow(unsafe_code)]
    pub(super) fn spawn(&self, mut command: Command) -> Result<(Child, Tree), SpawnError> {
        /// Two waiting processes would hold each other's pipe open.
        static ONE_AT_A_TIME: Mutex<()> = Mutex::new(());
        let _one_at_a_time = ONE_AT_A_TIME.lock();

        let (mut pid, tell_pid) = io::pipe().map_err(SpawnError::Own)?;
        let (wait_for_go, mut go) = io::pipe().map_err(SpawnError::Own)?;
        let owners_end = go.as_raw_fd();
        // SAFETY: `enter` makes only async-signal-safe system calls and does not allocate.
        unsafe { command.pre_exec(move || enter(&tell_pid, &wait_for_go, owners_end)) };
        // `Command::spawn` returns only after the program has started, so another thread calls it.
        let starting = thread::Builder::new()
            .name("byok-spawn".into())
            .spawn(move || command.spawn())
            .map_err(SpawnError::Own)?;
        let started = || {
            starting
                .join()
                .unwrap_or_else(|_| Err(io::Error::other("the spawning thread panicked")))
        };

        let mut bytes = [0; 4];
        if pid.read_exact(&mut bytes).is_err() {
            drop(go);
            return Err(SpawnError::Start(started().err().unwrap_or_else(|| {
                io::Error::other("the process ended before it was recorded")
            })));
        }
        match self.own(i32::from_ne_bytes(bytes)) {
            Ok(tree) => {
                // A failure means that the process is already dead, which `started` reports.
                let _ = go.write_all(&[1]);
                drop(go);
                match started() {
                    Ok(child) => Ok((child, tree)),
                    Err(error) => {
                        tree.forget();
                        Err(SpawnError::Start(error))
                    }
                }
            }
            Err(error) => {
                drop(go);
                if let Ok(mut child) = started() {
                    let _ = child.wait();
                }
                Err(SpawnError::Own(error))
            }
        }
    }

    /// Records the waiting process and starts to observe it.
    fn own(&self, pid: i32) -> io::Result<Tree> {
        let root = read(pid)?;
        let owner = read(this_pid())?.id;
        let mut tracked = Tracked::new(self.records.clone(), owner, Members::new(&root));
        self.records.write(owner, root.id, &tracked.written)?;
        let watch = {
            let mut owned = OWNED.lock();
            let watch = match owned.watch() {
                Ok(watch) => watch,
                Err(error) => {
                    self.records.remove(owner, root.id);
                    return Err(error);
                }
            };
            let born = TABLE_SEQ.fetch_add(1, Ordering::SeqCst);
            tracked.born_seq = born;
            tracked.last_table_seq = born;
            owned.trees.push(tracked);
            CHANGED.notify_all();
            watch
        };
        watch.add(pid);
        Ok(Tree {
            records: self.records.clone(),
            root: root.id,
        })
    }

    /// Each tree is ended by itself, so one that cannot be proven does not hold up the others.
    pub(super) fn end_orphans(&self, deadline: Instant) -> Result<(), NotProven> {
        self.records.remove_other_boots().map_err(unknown)?;
        self.end_left(Table::read, deadline)
    }

    /// An owner that exits closes its files before it has ended, so its lock can already belong to
    /// the caller. But it may also go on without its main thread. So its trees are neither ended nor
    /// taken for gone, and it is looked at again until it has ended.
    fn end_left(
        &self,
        mut table: impl FnMut() -> io::Result<Table>,
        deadline: Instant,
    ) -> Result<(), NotProven> {
        loop {
            let recorded = self.records.all().map_err(unknown)?;
            let now = table().map_err(unknown)?;
            let mut orphans = Vec::new();
            let mut exiting = BTreeSet::new();
            for record in &recorded {
                if recorded.iter().any(|other| other.root == record.owner) {
                    // It ends with the tree of its owner.
                } else if !now.runs(record.owner) {
                    orphans.push(Tracked::orphan(self.records.clone(), record));
                } else if now.get(record.owner.pid).is_some_and(|owner| owner.exiting) {
                    exiting.insert(record.owner.pid);
                }
            }
            let ended = self.end_each(orphans, &mut table, deadline);
            if exiting.is_empty() {
                return ended;
            }
            let problem = format!("owners that have not ended yet: {exiting:?}");
            match ended {
                Err(NotProven(other)) => return Err(NotProven(format!("{other}; {problem}"))),
                Ok(()) if Instant::now() >= deadline => return Err(NotProven(problem)),
                Ok(()) => thread::sleep(POLL),
            }
        }
    }

    fn end_each(
        &self,
        mut orphans: Vec<Tracked>,
        table: &mut impl FnMut() -> io::Result<Table>,
        deadline: Instant,
    ) -> Result<(), NotProven> {
        let mut problems = Vec::new();
        while !orphans.is_empty() {
            let last = Instant::now() >= deadline;
            // Before the table, see `Tracked::advance`.
            let recorded = self.records.all();
            match table() {
                Ok(table) => orphans.retain_mut(|tree| {
                    let found = tree.members.find(&table);
                    tree.keep(&table, found);
                    match tree.advance(&table, &recorded, last) {
                        Ok(true) => tree.forget(),
                        Ok(false) if last => problems.push(tree.problem().0),
                        Ok(false) => return true,
                        Err(error) => problems.push(error.0),
                    }
                    false
                }),
                Err(error) if last => {
                    orphans.iter().for_each(Tracked::kill);
                    return Err(unknown(error));
                }
                Err(_) => {}
            }
            thread::sleep(POLL);
        }
        if problems.is_empty() {
            Ok(())
        } else {
            Err(NotProven(problems.join("; ")))
        }
    }
}

/// Runs in the new process, between `fork` and `exec`.
#[allow(unsafe_code)]
fn enter(tell_pid: &PipeWriter, go: &PipeReader, owners_end: RawFd) -> io::Result<()> {
    // SAFETY: the descriptor is this process's own copy. Nothing uses it before `exec`, and an open
    // copy would hide the death of the owner.
    unsafe { libc::close(owners_end) };
    let (mut tell_pid, mut go) = (tell_pid, go);
    // SAFETY: `getpid` cannot fail. `std::process::id` is not documented as safe at this point.
    let pid = unsafe { libc::getpid() };
    tell_pid.write_all(&pid.to_ne_bytes())?;
    go.read_exact(&mut [0])?;
    // SAFETY: `setsid` takes no argument.
    if unsafe { libc::setsid() } < 0 {
        return Err(io::Error::last_os_error());
    }
    system::adopt_orphans()
}

/// The state is in [`OWNED`].
#[derive(Debug)]
pub(super) struct Tree {
    records: Records,
    root: Identity,
}

impl Tree {
    pub(super) fn end(&mut self, child: &mut Child, deadline: Instant) -> Result<(), NotProven> {
        if !system::ADOPTS {
            let mut owned = OWNED.lock();
            if let Some(tree) = owned.tree(self.root) {
                tree.ending = true;
            }
        }
        loop {
            let last = Instant::now() >= deadline;
            // Before the table, see `Tracked::advance`.
            let recorded = self.records.all();
            if system::ADOPTS {
                let mut owned = OWNED.lock();
                let Some(tree) = owned.tree(self.root) else {
                    unreachable!("only `finish` and `forget` remove a tree")
                };
                tree.ending = true;
                match owned.table() {
                    Ok(table) => {
                        owned.look(&table);
                        if let Some(tree) = owned.tree(self.root) {
                            let ended = tree.advance(&table, &recorded, last)?;
                            if ended {
                                self.finish(owned, child);
                                return Ok(());
                            }
                            if last {
                                return Err(tree.problem());
                            }
                        }
                    }
                    Err(error) if last => {
                        owned.tree(self.root).iter().for_each(|tree| tree.kill());
                        return Err(unknown(error));
                    }
                    Err(_) => {}
                }
            } else {
                let seq = TABLE_SEQ.fetch_add(1, Ordering::SeqCst);
                let table = Table::read();
                let mut owned = OWNED.lock();
                if let Ok(table) = &table {
                    keep_other_live(&mut owned, self.root, table, seq);
                }
                let Some(tree) = owned.tree(self.root) else {
                    unreachable!("only `finish` and `forget` remove a tree")
                };
                tree.ending = true;
                match table {
                    Ok(table) => {
                        if seq > tree.last_table_seq {
                            let found = tree.members.find(&table);
                            tree.keep(&table, found);
                            tree.last_table_seq = seq;
                            let ended = tree.advance(&table, &recorded, last)?;
                            if ended {
                                self.finish(owned, child);
                                return Ok(());
                            }
                        }
                        if last {
                            return Err(tree.problem());
                        }
                    }
                    Err(error) if last => {
                        tree.kill();
                        return Err(unknown(error));
                    }
                    Err(_) => {}
                }
            }
            thread::sleep(POLL);
        }
    }

    pub(super) fn is_gone(&self, child: &mut Child) -> bool {
        let mut stale_retries = 0_u8;
        loop {
            // Before the table, see `Tracked::is_gone`.
            let recorded = self.records.all();
            if system::ADOPTS {
                let mut owned = OWNED.lock();
                let Ok(table) = owned.table() else {
                    return false;
                };
                owned.look(&table);
                let Some(tree) = owned.tree(self.root) else {
                    unreachable!("only `finish` and `forget` remove a tree")
                };
                match tree.is_gone(&table, &recorded) {
                    Ok(true) => {
                        self.finish(owned, child);
                        return true;
                    }
                    Ok(false) if tree.quiet == 1 => {}
                    Ok(false) | Err(_) => return false,
                }
            } else {
                let seq = TABLE_SEQ.fetch_add(1, Ordering::SeqCst);
                let Ok(table) = Table::read() else {
                    return false;
                };
                let mut owned = OWNED.lock();
                keep_other_live(&mut owned, self.root, &table, seq);
                let Some(tree) = owned.tree(self.root) else {
                    unreachable!("only `finish` and `forget` remove a tree")
                };
                if seq <= tree.last_table_seq {
                    stale_retries += 1;
                    if stale_retries >= 3 {
                        return false;
                    }
                    continue;
                }
                let found = tree.members.find(&table);
                tree.keep(&table, found);
                tree.last_table_seq = seq;
                match tree.is_gone(&table, &recorded) {
                    Ok(true) => {
                        self.finish(owned, child);
                        return true;
                    }
                    Ok(false) if tree.quiet == 1 => {}
                    Ok(false) | Err(_) => return false,
                }
            }
            thread::sleep(POLL);
        }
    }

    /// Call it only after the end was proven.
    fn finish(&self, mut owned: MutexGuard<'_, Owned>, child: &mut Child) {
        // It has ended, so this only collects the exit status. Before the tree is removed, or it
        // would be collected as an orphan.
        let _ = child.wait();
        let ended = owned.remove(self.root);
        drop(owned);
        ended.iter().for_each(forget);
    }

    /// For a root that never ran.
    fn forget(&self) {
        let tree = OWNED.lock().remove(self.root);
        tree.iter().for_each(forget);
    }
}

impl Drop for Tree {
    fn drop(&mut self) {
        if let Some(tree) = OWNED.lock().tree(self.root) {
            tree.ending = true;
            tree.dropped = true;
        }
    }
}

fn read(pid: i32) -> io::Result<Entry> {
    system::read(pid)?
        .ok_or_else(|| io::Error::other(format!("process {pid} is not in the process table")))
}

/// Collects a dead child of this process. A child keeps its number until then.
#[allow(unsafe_code)]
fn collect(id: Identity) {
    if read(id.pid).is_ok_and(|entry| entry.id == id && entry.parent == this_pid()) {
        // SAFETY: the status pointer may be null.
        unsafe { libc::waitpid(id.pid, std::ptr::null_mut(), libc::WNOHANG) };
    }
}

fn unknown(error: io::Error) -> NotProven {
    NotProven(error.to_string())
}

#[cfg(test)]
#[allow(unsafe_code)]
mod tests {
    use super::*;
    use members::{Lineage, Mark, Seen};
    use records::{Record, Unseen};
    use std::process::Stdio;
    use std::time::Duration;

    /// A shell that led a session, and the `sleep` that it left behind in it.
    fn abandoned_session() -> (Child, Identity, Identity) {
        let mut shell = Command::new("/bin/sh");
        shell
            .args(["-c", "sleep 60 >/dev/null & echo $!; read line"])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped());
        // SAFETY: `setsid` is async-signal-safe.
        unsafe {
            shell.pre_exec(|| {
                if libc::setsid() < 0 {
                    Err(io::Error::last_os_error())
                } else {
                    Ok(())
                }
            })
        };
        let mut shell = shell.spawn().unwrap();
        let mut line = String::new();
        io::BufRead::read_line(
            &mut io::BufReader::new(shell.stdout.take().unwrap()),
            &mut line,
        )
        .unwrap();
        let identity = |pid| read(pid).unwrap().id;
        let leader = identity(shell.id().cast_signed());
        let sleep = identity(line.trim().parse().unwrap());
        drop(shell.stdin.take());
        let deadline = Instant::now() + Duration::from_secs(20);
        while runs(leader) {
            assert!(Instant::now() < deadline, "the shell does not exit");
            thread::sleep(POLL);
        }
        (shell, leader, sleep)
    }

    fn runs(id: Identity) -> bool {
        Table::read().unwrap().runs(id)
    }

    /// The record of a tree whose owner is dead.
    fn record(records: &Records, root: Identity, seen: &[Identity]) {
        let owner = Identity { start: 0, ..root };
        let seen: Vec<_> = seen
            .iter()
            .map(|id| Seen {
                id: *id,
                session: root.pid,
                mark: Mark::default(),
            })
            .collect();
        records.write(owner, root, &seen).unwrap();
    }

    fn within(milliseconds: u64) -> Instant {
        Instant::now() + Duration::from_millis(milliseconds)
    }

    #[test]
    fn a_reused_process_number_is_spared() {
        let directory = tempfile::tempdir().unwrap();
        let trees = Trees::open(directory.path()).unwrap();
        let mut stranger = Command::new("/bin/sleep").arg("60").spawn().unwrap();
        let id = read(stranger.id().cast_signed()).unwrap().id;
        let reused = Identity {
            start: id.start - 1,
            ..id
        };
        record(&trees.records, reused, &[reused]);
        trees.end_orphans(within(20_000)).unwrap();
        assert_eq!(trees.records.all().unwrap(), []);
        assert!(runs(id));
        stranger.kill().unwrap();
        stranger.wait().unwrap();
    }

    /// The session number of one record is in use, but nothing shows that it is the same session.
    /// Another record is damaged, and one cannot be read for a while. The healthy tree next to them
    /// still ends.
    #[test]
    fn a_tree_in_doubt_is_spared_and_does_not_hold_up_the_others() {
        let directory = tempfile::tempdir().unwrap();
        let trees = Trees::open(directory.path()).unwrap();
        let (mut shell, leader, doubtful) = abandoned_session();
        // This frees its process number.
        shell.wait().unwrap();
        record(&trees.records, leader, &[]);
        let (mut healthy, healthy_leader, healthy_member) = abandoned_session();
        record(&trees.records, healthy_leader, &[healthy_member]);
        let (mut damaged, damaged_leader, damaged_member) = abandoned_session();
        record(&trees.records, damaged_leader, &[damaged_member]);
        for entry in std::fs::read_dir(directory.path()).unwrap() {
            let path = entry.unwrap().path();
            let root = format!("{}.{}.tree", damaged_leader.pid, damaged_leader.start);
            if path.to_str().unwrap().ends_with(&root) {
                std::fs::write(path, "seen 1").unwrap();
            }
        }
        // It says nothing before it can be read, and no number leads to this session.
        let (mut unread, unread_leader, unread_member) = abandoned_session();
        unread.wait().unwrap();
        record(&trees.records, unread_leader, &[unread_member]);
        let unreadable = std::fs::read_dir(directory.path())
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .find(|path| {
                let root = format!("{}.{}.tree", unread_leader.pid, unread_leader.start);
                path.to_str().unwrap().ends_with(&root)
            });
        let unreadable = unreadable.unwrap();
        std::fs::remove_file(&unreadable).unwrap();
        std::fs::create_dir(&unreadable).unwrap();
        let other_boot = "01234567-89AB-cdef-0123-456789abcdef.1.1.1.1";
        for name in [
            &format!("{other_boot}.tree"),
            &format!("{other_boot}.next"),
            "journal.sqlite",
        ] {
            std::fs::write(directory.path().join(name), "").unwrap();
        }

        let error = trees.end_orphans(within(3_000)).unwrap_err().to_string();
        assert!(
            error.contains(&format!("root {} is damaged", damaged_leader.pid)),
            "{error}"
        );
        assert!(
            error.contains(&format!("root {} cannot be read", unread_leader.pid)),
            "{error}"
        );
        assert!(runs(unread_member));
        assert!(error.contains(&format!("{{{}}}", leader.pid)), "{error}");
        assert!(runs(doubtful));
        assert!(!runs(healthy_member));
        // Its leader still has its number, so the session is known without the record.
        assert!(!runs(damaged_member));
        // The trees without a proof, and the file that is no record.
        assert_eq!(std::fs::read_dir(directory.path()).unwrap().count(), 4);
        assert!(directory.path().join("journal.sqlite").exists());

        record(&trees.records, leader, &[doubtful]);
        std::fs::remove_dir(&unreadable).unwrap();
        record(&trees.records, unread_leader, &[unread_member]);
        trees.end_orphans(within(20_000)).unwrap_err();
        assert!(!runs(doubtful));
        assert!(!runs(unread_member));
        healthy.wait().unwrap();
        damaged.wait().unwrap();
    }

    fn entry(pid: i32, start: u64, parent: i32, session: i32) -> Entry {
        Entry {
            id: Identity { pid, start },
            parent,
            session: Some(session),
            state: State::Running,
            exiting: false,
            lineage: None,
        }
    }

    fn look(members: &mut Members, entries: &[Entry]) -> Vec<i32> {
        let table = Table::new(entries.to_vec());
        let found = members.find(&table);
        members.keep(&table, found);
        members.running.iter().map(|entry| entry.id.pid).collect()
    }

    #[test]
    fn the_number_of_a_dead_member_is_not_trusted_after_it_was_reused() {
        let root = entry(10, 1, 2, 10);
        let member = entry(11, 2, 10, 10);
        let mut members = Members::new(&root);
        assert_eq!(look(&mut members, &[root, member]), [10, 11]);
        // It started a session, left a child there and died: the number is still good.
        let child = entry(12, 3, 1, 11);
        assert_eq!(look(&mut members, &[root, child]), [10, 12]);

        let mut members = Members::new(&root);
        look(&mut members, &[root, member]);
        let stranger = entry(11, 4, 1, 11);
        let strangers_child = entry(13, 5, 11, 11);
        assert_eq!(look(&mut members, &[root, stranger, strangers_child]), [10]);
        // The stranger ends and leaves its child in the session.
        assert_eq!(look(&mut members, &[root, strangers_child]), [10]);
    }

    #[test]
    fn the_trees_of_an_owner_that_exits_wait_until_it_has_ended() {
        let directory = tempfile::tempdir().unwrap();
        let trees = Trees::open(directory.path()).unwrap();
        // No process has these numbers.
        let owner = entry(i32::MAX - 1, 1, 1, i32::MAX - 1);
        let worker = entry(i32::MAX, 2, owner.id.pid, i32::MAX);
        let exiting = Entry {
            exiting: true,
            ..owner
        };
        trees.records.write(owner.id, worker.id, &[]).unwrap();
        // Reads the tables in turn, and then the last one again.
        let end = |tables: &[&[Entry]], deadline| {
            let mut tables = tables.iter().copied();
            let mut now = tables.next().unwrap();
            let read = || {
                let table = Table::new(now.to_vec());
                now = tables.next().unwrap_or(now);
                Ok(table)
            };
            let ended = trees.end_left(read, deadline);
            (ended.is_ok(), trees.records.all().unwrap().len())
        };
        assert_eq!(end(&[&[owner, worker]], within(20_000)), (true, 1));
        // It may still live, so it keeps even a tree of which nothing is left.
        assert_eq!(end(&[&[exiting]], within(100)), (false, 1));
        assert_eq!(end(&[&[exiting, worker], &[]], within(20_000)), (true, 0));
    }

    #[test]
    fn a_member_that_a_record_names_late_is_looked_for() {
        let directory = tempfile::tempdir().unwrap();
        let records = Records::new(directory.path(), "boot".into());
        let root = entry(10, 1, 2, 10);
        let mut known = Members::new(&root);
        look(&mut known, &[root, entry(11, 2, 10, 11)]);
        let record = |seen| Record {
            owner: entry(9, 1, 1, 9).id,
            root: root.id,
            seen,
        };
        let unread = record(Err(Unseen::Unread("busy".into())));
        let mut tree = Tracked::orphan(records, &unread);
        // Without the record nothing leads to the member.
        let table = Table::new(vec![entry(11, 2, 1, 11)]);
        let mut gone = |record: &Record| {
            let found = tree.members.find(&table);
            tree.keep(&table, found);
            let gone = tree.is_gone(&table, &Ok(vec![record.clone()]));
            (gone.unwrap(), tree.members.running.len())
        };
        assert_eq!(gone(&unread), (false, 0));
        let read = record(Ok(known.seen));
        assert_eq!(gone(&read), (false, 0));
        assert_eq!(gone(&read), (false, 1));
    }

    /// Where the system does not adopt, it tells the creator.
    #[test]
    fn a_creator_that_died_still_links_its_children() {
        let mark = |unique, version| Mark { unique, version };
        let with = |own, creator, entry| Entry {
            lineage: Some(Lineage { own, creator }),
            ..entry
        };
        let root = with(mark(100, 1), mark(9, 9), entry(10, 1, 2, 10));
        let creator = with(mark(101, 2), mark(100, 1), entry(11, 2, 10, 10));
        let daemon = with(mark(102, 3), mark(101, 2), entry(12, 3, 1, 12));
        let after_exec = with(mark(104, 5), mark(1, 2), entry(14, 3, 1, 14));
        let stranger = with(mark(103, 4), mark(1, 8), entry(13, 3, 1, 13));
        let all = [root, daemon, after_exec, stranger];
        let mut members = Members::new(&root);
        look(&mut members, &[root, creator]);
        assert_eq!(look(&mut members, &all), [10, 12, 14]);

        // The system tells nothing about a process that is exiting. The daemon was created while
        // that table was read, so it is missing there.
        let mut members = Members::new(&root);
        look(&mut members, &[root, creator]);
        let exiting = Entry {
            session: None,
            lineage: None,
            ..creator
        };
        look(&mut members, &[root, exiting]);
        assert_eq!(look(&mut members, &all), [10, 12, 14]);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn an_orphan_goes_to_the_only_tree_that_can_have_created_it() {
        let me = this_pid();
        let this = entry(me, 1, 0, 1);
        let alive = entry(me + 1, 2, me, me + 1);
        let dead = entry(me + 2, 3, me, me + 2);
        let orphan = entry(me + 3, 4, me, me + 3);
        let other = entry(me + 4, 5, me, me + 4);
        let directory = tempfile::tempdir().unwrap();
        let records = Records::new(directory.path(), "boot".into());
        let new = || Owned {
            trees: [&alive, &dead]
                .map(|root| Tracked::new(records.clone(), this.id, Members::new(root)))
                .into(),
            watch: None,
            writes: false,
        };
        // Reads the tables in turn until one is good. After each one the roots are as in `now`.
        let look_while = |owned: &mut Owned, tables: &[&[Entry]], now: &[Entry]| {
            let mut tables = tables.iter();
            let table = owned.steady(
                || Ok(Table::new(tables.next().unwrap().to_vec())),
                |pid| {
                    let mut roots = now.iter().chain([&alive, &dead]);
                    Ok(roots.find(|entry| entry.id.pid == pid).copied())
                },
            );
            owned.look(&table.unwrap());
            assert_eq!(tables.len(), 0);
            let trees = owned.trees.iter();
            trees
                .map(|tree| {
                    let running = tree.members.running.iter();
                    (running.map(|entry| entry.id.pid).collect(), tree.contested)
                })
                .collect::<Vec<(Vec<i32>, bool)>>()
        };
        let exits = |root| Entry {
            exiting: true,
            ..root
        };
        let ended = |root| Entry {
            state: State::Ended,
            ..root
        };
        let mut owned = new();
        let mut look = |entries: &[Entry]| look_while(&mut owned, &[entries], &[]);
        look(&[this, alive, dead]);
        // One root is dead. The other one would have adopted the orphan itself.
        assert_eq!(
            look(&[this, alive, orphan]),
            [(vec![alive.id.pid], false), (vec![orphan.id.pid], false)]
        );
        // Now both are dead, and nobody can tell where the second orphan comes from.
        assert_eq!(
            look(&[this, orphan, other]),
            [(vec![], true), (vec![orphan.id.pid], true)]
        );

        // A root that exits still runs, but may adopt nothing any more. What was there before it
        // began to exit does not come from it.
        let mut owned = new();
        let mut look = |entries: &[Entry]| look_while(&mut owned, &[entries], &[]);
        look(&[this, alive, dead, other]);
        assert_eq!(
            look(&[this, alive, exits(dead), orphan, other]),
            [
                (vec![alive.id.pid], false),
                (vec![dead.id.pid, orphan.id.pid], false)
            ]
        );
        assert_eq!(
            look(&[this, alive, orphan, other]),
            [(vec![alive.id.pid], false), (vec![orphan.id.pid], false)]
        );
        // The other root is dead, and nobody can tell which of the two it was.
        let mut owned = new();
        let mut look = |entries: &[Entry]| look_while(&mut owned, &[entries], &[]);
        look(&[this, alive, dead]);
        assert_eq!(
            look(&[this, exits(alive), orphan]),
            [(vec![alive.id.pid], true), (vec![], true)]
        );
        assert_eq!(look(&[this, orphan]), [(vec![], true), (vec![], true)]);

        // One tree has nobody left before the orphan of the other one appears.
        let mut owned = new();
        let mut look = |entries: &[Entry]| look_while(&mut owned, &[entries], &[]);
        look(&[this, alive, dead]);
        look(&[this, alive]);
        look(&[this, alive]);
        assert_eq!(
            look(&[this, orphan]),
            [(vec![orphan.id.pid], false), (vec![], false)]
        );

        // A root is read, creates the orphan and dies, and then the orphan is read.
        let mut owned = new();
        look_while(&mut owned, &[&[this, alive, dead]], &[]);
        let stale = [this, alive, dead, orphan];
        assert_eq!(
            look_while(
                &mut owned,
                &[&stale, &[this, alive, orphan]],
                &[ended(dead)]
            ),
            [(vec![alive.id.pid], false), (vec![orphan.id.pid], false)]
        );
        // The same when it has only begun to exit.
        let mut owned = new();
        look_while(&mut owned, &[&[this, alive, dead]], &[]);
        let now = exits(dead);
        assert_eq!(
            look_while(&mut owned, &[&stale, &[this, alive, now, orphan]], &[now]),
            [
                (vec![alive.id.pid], false),
                (vec![dead.id.pid, orphan.id.pid], false)
            ]
        );
        // The same while the other root is dead already and its tree is being ended.
        let mut owned = new();
        look_while(&mut owned, &[&[this, alive, dead]], &[]);
        owned.trees[1].ending = true;
        let stale = [this, alive, orphan];
        assert_eq!(
            look_while(&mut owned, &[&stale, &[this, orphan]], &[ended(alive)]),
            [(vec![], true), (vec![], true)]
        );
    }
}
