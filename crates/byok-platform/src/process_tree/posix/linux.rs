use super::members::{Entry, Identity, State};
use crate::process_tree::LOOK_EVERY;
use std::{fs, io};

/// Roots and owners adopt the orphans below them.
pub(super) const ADOPTS: bool = true;

/// Makes this process adopt. The setting survives `exec`. Called also between `fork` and `exec`.
#[allow(unsafe_code)]
pub(super) fn adopt_orphans() -> io::Result<()> {
    let on: libc::c_ulong = 1;
    // SAFETY: this option takes one number and no pointer.
    if unsafe { libc::prctl(libc::PR_SET_CHILD_SUBREAPER, on) } < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

pub(super) fn boot() -> io::Result<String> {
    Ok(fs::read_to_string("/proc/sys/kernel/random/boot_id")?
        .trim()
        .to_owned())
}

/// `PF_EXITING` from `<linux/sched.h>`.
const EXITING: u32 = 0x4;

/// Every process that this user may see. A process that runs all the time is never left out.
pub(super) fn processes() -> io::Result<Vec<Entry>> {
    let mut table = Vec::new();
    for entry in fs::read_dir("/proc")? {
        let name = entry?.file_name();
        if let Some(pid) = name.to_str().and_then(|name| name.parse().ok())
            && let Some(entry) = read(pid)?
        {
            table.push(entry);
        }
    }
    Ok(table)
}

/// `None` when no such process exists, or when `hidepid` hides a process of another user.
pub(super) fn read(pid: i32) -> io::Result<Option<Entry>> {
    match fs::read(format!("/proc/{pid}/stat")) {
        Ok(stat) => parse(pid, &stat).map(Some).ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidData, "/proc has an unknown format")
        }),
        Err(error)
            if error.kind() == io::ErrorKind::NotFound
                || error.kind() == io::ErrorKind::PermissionDenied
                || error.raw_os_error() == Some(libc::ESRCH) =>
        {
            Ok(None)
        }
        Err(error) => Err(error),
    }
}

fn parse(pid: i32, stat: &[u8]) -> Option<Entry> {
    // The command name may hold spaces, parentheses and bytes that are not UTF-8.
    let name_end = stat.iter().rposition(|byte| *byte == b')')?;
    let fields: Vec<&str> = std::str::from_utf8(&stat[name_end + 1..])
        .ok()?
        .split_ascii_whitespace()
        .collect();
    let threads: u32 = fields.get(17)?.parse().ok()?;
    let flags: u32 = fields.get(6)?.parse().ok()?;
    let state = match *fields.first()? {
        // A main thread that exited before the others also reads as `Z`.
        "X" | "Z" if threads <= 1 => State::Ended,
        // Another thread may still complete a fork. The look after the kill sees that child.
        "T" | "t" => State::Stopped,
        _ => State::Running,
    };
    Some(Entry {
        id: Identity {
            pid,
            start: fields.get(19)?.parse().ok()?,
        },
        parent: fields.get(1)?.parse().ok()?,
        // The kernel gives -1 for a process that is just being collected.
        session: Some(fields.get(3)?.parse().ok()?).filter(|session| *session >= 0),
        state,
        exiting: flags & EXITING != 0,
        lineage: None,
    })
}

/// Linux reports forks of other processes only to root, so the trees are read at an interval.
#[derive(Debug)]
pub(super) struct Watch;

impl Watch {
    pub(super) fn new() -> io::Result<Self> {
        Ok(Self)
    }

    /// Returns whether to look again at once.
    pub(super) fn add(&self, _pid: i32) -> bool {
        false
    }

    pub(super) fn wait(&self) {
        std::thread::sleep(LOOK_EVERY);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_hostile_command_name_and_a_dead_main_thread_are_read_correctly() {
        let stat = |state: &str, session: i32, threads: u32| {
            format!(
                "7 (a) Z 1 (\u{fffd}) {state} 3 4 {session} 0 0 4194304 0 0 0 0 0 0 0 0 20 0 {threads} 0 99 0"
            )
        };
        let entry = parse(7, stat("S", 5, 1).as_bytes()).unwrap();
        assert_eq!(entry.id, Identity { pid: 7, start: 99 });
        assert_eq!((entry.parent, entry.session), (3, Some(5)));
        assert_eq!(entry.state, State::Running);
        for (state, threads, expected) in [
            ("Z", 1, State::Ended),
            ("Z", 2, State::Running),
            ("T", 2, State::Stopped),
        ] {
            let entry = parse(7, stat(state, 5, threads).as_bytes()).unwrap();
            assert_eq!(entry.state, expected);
        }
        assert!(!entry.exiting);
        // The same process while its main thread exits.
        let exiting = stat("S", 5, 2).replace(" 4194304 ", " 4194308 ");
        let exiting = parse(7, exiting.as_bytes()).unwrap();
        assert_eq!((exiting.state, exiting.exiting), (State::Running, true));
        let collected = parse(7, stat("X", -1, 0).as_bytes()).unwrap();
        assert_eq!(collected.session, None);
    }
}
