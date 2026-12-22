//! Membership rests on two kernel rules. Only a process itself can move into a new session, and
//! that session is numbered after it. A number is not given to a new process while a session still
//! uses it. The root starts its own session, so every session with one process of the tree in it
//! belongs to the tree as a whole.

#[cfg(target_os = "linux")]
mod linux;
#[cfg(target_os = "macos")]
mod macos;
mod records;

#[cfg(target_os = "linux")]
use linux as system;
#[cfg(target_os = "macos")]
use macos as system;

use super::{NotProven, POLL, SpawnError};
use records::{Record, Records};
use std::collections::HashSet;
use std::io::{self, PipeReader, PipeWriter, Read, Write};
use std::os::fd::{AsRawFd, RawFd};
use std::os::unix::process::CommandExt;
use std::path::Path;
use std::process::{Child, Command};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::thread;
use std::time::Instant;

/// A process number is reused. Together with the start time it names one process of this boot.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct Identity {
    pid: i32,
    start: u64,
}

/// One process in a table of the system.
#[derive(Clone, Copy, Debug)]
struct Entry {
    id: Identity,
    parent: i32,
    session: Option<i32>,
    running: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Seen {
    id: Identity,
    session: i32,
}

impl Seen {
    /// The sessions that belong to the tree because of this process: the one it is in, and the one
    /// that it may start.
    fn numbers(&self) -> [i32; 2] {
        [self.session, self.id.pid]
    }
}

fn table() -> io::Result<Vec<Entry>> {
    let table = system::table()?;
    let this = std::process::id();
    if table
        .iter()
        .any(|entry| entry.id.pid.cast_unsigned() == this)
    {
        Ok(table)
    } else {
        Err(io::Error::other(
            "the process table is not the one of this process",
        ))
    }
}

fn this_process() -> io::Result<Entry> {
    system::read(std::process::id().cast_signed())?
        .ok_or_else(|| io::Error::other("this process is not in the process table"))
}

/// What is known about the members of one tree.
#[derive(Debug)]
struct Members {
    root: Identity,
    /// The members that ran at the last look. The next look follows so soon that the number of a
    /// process or session in here cannot have been reused.
    seen: Vec<Seen>,
    /// Sessions that a record names while no recorded process of them is left. Whoever is in there
    /// may be a stranger, so it is neither killed nor taken as proof.
    doubtful: Vec<i32>,
}

impl Members {
    /// `root` may not have run yet.
    fn new(root: Identity) -> Self {
        let session = root.pid;
        Self {
            root,
            seen: vec![Seen { id: root, session }],
            doubtful: Vec::new(),
        }
    }

    fn from_record(record: &Record, table: &[Entry]) -> Self {
        let recorded: HashSet<_> = record
            .seen
            .iter()
            .map(|seen| seen.id)
            .chain([record.root])
            .collect();
        let mut members = Self {
            root: record.root,
            seen: Vec::new(),
            doubtful: Vec::new(),
        };
        for entry in table.iter().filter(|entry| recorded.contains(&entry.id)) {
            let seen = members.seen(entry);
            members.seen.push(seen);
        }
        let sessions: HashSet<_> = record
            .seen
            .iter()
            .flat_map(Seen::numbers)
            .chain([record.root.pid])
            .collect();
        members.doubtful = sessions
            .into_iter()
            .filter(|session| {
                !members.seen.iter().any(|seen| seen.numbers().contains(session))
                    // A leader that was not recorded proves that the number was reused.
                    && !table.iter().any(|entry| entry.id.pid == *session)
            })
            .collect();
        members
    }

    fn seen(&self, entry: &Entry) -> Seen {
        let session = if entry.id == self.root {
            // Until it has started its session it is in the one of its owner, which is not ours.
            self.root.pid
        } else {
            // macOS does not tell the session of a dead process. It matters only if it led one.
            entry.session.unwrap_or(entry.id.pid)
        };
        Seen {
            id: entry.id,
            session,
        }
    }

    /// Returns the members that run now.
    fn look(&mut self, table: &[Entry], adopted: &[Identity]) -> Vec<Identity> {
        let mut sessions: HashSet<i32> = self.seen.iter().flat_map(Seen::numbers).collect();
        let known: HashSet<Identity> = self
            .seen
            .iter()
            .map(|seen| seen.id)
            .chain(adopted.iter().copied())
            .collect();
        let mut members = Vec::new();
        let mut pids = HashSet::new();
        let mut others: Vec<&Entry> = table.iter().collect();
        loop {
            let before = others.len();
            others.retain(|entry| {
                let member = known.contains(&entry.id)
                    || pids.contains(&entry.parent)
                    || entry
                        .session
                        .is_some_and(|session| sessions.contains(&session));
                if member {
                    let seen = self.seen(entry);
                    pids.insert(entry.id.pid);
                    sessions.extend(seen.numbers());
                    if entry.running {
                        members.push(seen);
                    }
                }
                !member
            });
            if others.len() == before {
                break;
            }
        }
        self.seen = members;
        self.doubtful.retain(|session| {
            others
                .iter()
                .any(|entry| entry.running && entry.session == Some(*session))
        });
        self.seen.iter().map(|seen| seen.id).collect()
    }
}

#[derive(Debug)]
pub(super) struct Trees {
    records: Records,
}

impl Trees {
    pub(super) fn open(records: &Path) -> Self {
        Self {
            records: Records::new(records),
        }
    }

    /// The new process waits before it runs the program, until its record is written. If the owner
    /// dies first, the pipe closes and the process exits.
    #[allow(unsafe_code)]
    pub(super) fn spawn(&self, mut command: Command) -> Result<(Child, Tree), SpawnError> {
        /// Two waiting processes would hold each other's pipe open.
        static ONE_AT_A_TIME: Mutex<()> = Mutex::new(());
        let _one_at_a_time = lock(&ONE_AT_A_TIME);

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
        let root = system::read(pid)?
            .ok_or_else(|| io::Error::other("the new process is not in the process table"))?
            .id;
        let members = Members::new(root);
        let record = Record {
            boot: system::boot()?,
            owner: this_process()?.id,
            root,
            seen: members.seen.clone(),
        };
        let watch = system::Watch::new()?;
        self.records.write(&record)?;
        let tree = Tree {
            records: self.records.clone(),
            root,
            state: Arc::new(Mutex::new(State {
                members,
                record,
                observed: true,
            })),
        };
        let (state, records) = (tree.state.clone(), tree.records.clone());
        let observer = thread::Builder::new()
            .name("byok-process-tree".into())
            .spawn(move || observe(&state, &records, watch));
        if let Err(error) = observer {
            tree.forget();
            return Err(error);
        }
        Ok(tree)
    }

    pub(super) fn end_orphans(&self, deadline: Instant) -> Result<(), NotProven> {
        let recorded = self.records.all().map_err(unknown)?;
        let boot = system::boot().map_err(unknown)?;
        let table = table().map_err(unknown)?;
        let mut orphans = Vec::new();
        for record in recorded {
            if record.boot != boot {
                let _ = self.records.remove(record.root);
            } else if !table
                .iter()
                .any(|entry| entry.running && entry.id == record.owner)
            {
                orphans.push(Members::from_record(&record, &table));
            }
        }
        end(&self.records, &mut orphans, deadline)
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

#[derive(Debug)]
struct State {
    members: Members,
    /// As it was last written.
    record: Record,
    observed: bool,
}

#[derive(Debug)]
pub(super) struct Tree {
    records: Records,
    root: Identity,
    state: Arc<Mutex<State>>,
}

impl Tree {
    pub(super) fn end(&mut self, root: &mut Child, deadline: Instant) -> Result<(), NotProven> {
        let mut state = lock(&self.state);
        let members = std::mem::replace(&mut state.members, Members::new(self.root));
        let mut trees = vec![members];
        let result = end(&self.records, &mut trees, deadline);
        state.members = trees.swap_remove(0);
        result?;
        state.observed = false;
        // It has ended, so this only collects the exit status.
        let _ = root.wait();
        Ok(())
    }

    /// For a root that never ran.
    fn forget(&self) {
        lock(&self.state).observed = false;
        let _ = self.records.remove(self.root);
    }
}

impl Drop for Tree {
    fn drop(&mut self) {
        let mut state = lock(&self.state);
        if state.observed {
            state.observed = false;
            // The tree did not end, and `end` left its root stopped for a next try.
            signal(self.root, libc::SIGKILL);
        }
    }
}

/// Keeps the members and the record up to date while the owner does something else.
fn observe(state: &Mutex<State>, records: &Records, mut watch: system::Watch) {
    loop {
        let running = {
            let mut state = lock(state);
            if !state.observed {
                return;
            }
            // Nobody can be told about an error here. The next look repeats the work, and `end`
            // reads the table itself.
            if let Ok(table) = table() {
                state.members.look(&table, &[]);
                if state.members.seen != state.record.seen {
                    let mut record = state.record.clone();
                    record.seen.clone_from(&state.members.seen);
                    if records.write(&record).is_ok() {
                        state.record = record;
                    }
                }
            }
            state.members.seen.clone()
        };
        watch.wait(running.iter().map(|seen| seen.id));
    }
}

/// Kills everything in `trees` and in the trees that they own.
///
/// The roots are only stopped at first. They start nothing new, and on Linux they still adopt the
/// orphans below them, so nothing gets out of sight. They die when nobody else is left. Two reads
/// in a row must agree, because a process can fork while a table is read.
fn end(records: &Records, trees: &mut Vec<Members>, deadline: Instant) -> Result<(), NotProven> {
    let mut quiet = 0;
    loop {
        // Before the table: an owner that is dead in the table can add no record any more.
        let recorded = records.all().map_err(unknown)?;
        let table = table().map_err(unknown)?;
        let mut index = 0;
        while index < trees.len() {
            for record in &recorded {
                if record.owner == trees[index].root
                    && !trees.iter().any(|tree| tree.root == record.root)
                {
                    trees.push(Members::from_record(record, &table));
                }
            }
            index += 1;
        }

        let adopted = if system::ADOPTS {
            adopted(records, &table).map_err(unknown)?
        } else {
            Vec::new()
        };
        let mut running = HashSet::new();
        for tree in trees.iter_mut() {
            running.extend(tree.look(&table, &adopted));
        }
        let (roots, others): (Vec<_>, Vec<_>) = running
            .iter()
            .copied()
            .partition(|id| trees.iter().any(|tree| tree.root == *id));
        let doubtful = trees.iter().any(|tree| !tree.doubtful.is_empty());

        if others.is_empty() && !doubtful {
            quiet += 1;
        } else {
            quiet = 0;
        }
        if quiet >= 2 && roots.is_empty() {
            for tree in trees.iter() {
                let _ = records.remove(tree.root);
            }
            return Ok(());
        }
        if running
            .iter()
            .any(|id| id.pid.cast_unsigned() == std::process::id())
        {
            return Err(NotProven("this process belongs to the tree".into()));
        }
        for id in roots {
            signal(
                id,
                if quiet >= 2 {
                    libc::SIGKILL
                } else {
                    libc::SIGSTOP
                },
            );
        }
        for id in others {
            signal(id, libc::SIGKILL);
        }
        if Instant::now() >= deadline {
            let mut pids: Vec<_> = running.iter().map(|id| id.pid).collect();
            pids.sort_unstable();
            let doubt = if doubtful {
                ", and a recorded session holds processes that cannot be identified"
            } else {
                ""
            };
            return Err(NotProven(format!("still running: {pids:?}{doubt}")));
        }
        thread::sleep(POLL);
    }
}

/// The orphans that this process adopted when a root below it died. Only the root of a tree adopts,
/// and everything that it starts in another session is a tree of its own.
fn adopted(records: &Records, table: &[Entry]) -> io::Result<Vec<Identity>> {
    let this = this_process()?;
    // After the table: a root starts its session only when its record exists.
    let recorded = records.all()?;
    if !recorded.iter().any(|record| record.root == this.id) {
        return Ok(Vec::new());
    }
    Ok(table
        .iter()
        .filter(|entry| {
            entry.parent == this.id.pid
                && entry.session != this.session
                && !recorded.iter().any(|record| record.root == entry.id)
        })
        .map(|entry| entry.id)
        .collect())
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

fn unknown(error: io::Error) -> NotProven {
    NotProven(error.to_string())
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

#[cfg(test)]
#[allow(unsafe_code)]
mod tests {
    use super::*;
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
        let identity = |pid| system::read(pid).unwrap().unwrap().id;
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

    fn orphan(root: Identity) -> Record {
        Record {
            boot: system::boot().unwrap(),
            owner: root,
            root,
            seen: Vec::new(),
        }
    }

    fn runs(id: Identity) -> bool {
        table()
            .unwrap()
            .iter()
            .any(|entry| entry.id == id && entry.running)
    }

    #[test]
    fn a_reused_process_number_is_spared() {
        let directory = tempfile::tempdir().unwrap();
        let trees = Trees::open(directory.path());
        let mut stranger = Command::new("/bin/sleep").arg("60").spawn().unwrap();
        let id = system::read(stranger.id().cast_signed())
            .unwrap()
            .unwrap()
            .id;
        let reused = Identity {
            start: id.start - 1,
            ..id
        };
        trees.records.write(&orphan(reused)).unwrap();
        trees
            .end_orphans(Instant::now() + Duration::from_secs(20))
            .unwrap();
        assert_eq!(trees.records.all().unwrap(), []);
        assert!(runs(id));
        stranger.kill().unwrap();
        stranger.wait().unwrap();
    }

    /// The session number of the record is in use, but nothing shows that it is the same session.
    #[test]
    fn a_process_that_cannot_be_identified_is_spared_and_reported() {
        let directory = tempfile::tempdir().unwrap();
        let trees = Trees::open(directory.path());
        let (mut shell, leader, sleep) = abandoned_session();
        // This frees its process number.
        shell.wait().unwrap();
        let mut record = orphan(leader);
        trees.records.write(&record).unwrap();
        trees
            .end_orphans(Instant::now() + Duration::from_millis(50))
            .unwrap_err();
        assert!(runs(sleep));

        record.seen.push(Seen {
            id: sleep,
            session: leader.pid,
        });
        trees.records.write(&record).unwrap();
        trees
            .end_orphans(Instant::now() + Duration::from_secs(20))
            .unwrap();
        assert!(!runs(sleep));
        assert_eq!(trees.records.all().unwrap(), []);
    }

    #[test]
    fn a_dead_leader_still_names_its_session_until_it_is_collected() {
        let directory = tempfile::tempdir().unwrap();
        let trees = Trees::open(directory.path());
        let (mut shell, leader, sleep) = abandoned_session();
        trees.records.write(&orphan(leader)).unwrap();
        trees
            .end_orphans(Instant::now() + Duration::from_secs(20))
            .unwrap();
        assert!(!runs(sleep));
        shell.wait().unwrap();
    }
}
