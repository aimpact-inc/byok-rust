#![allow(clippy::unwrap_used)]

use byok_platform::directory::{Directory, FileVersion, Kind, ReplaceError, links};
use std::fs;
use std::io::{Read, Write};
use std::ops::ControlFlow;
use std::path::Path;

#[test]
fn relative_lookups_reject_parents_and_roots_before_creating_anything() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().canonicalize().unwrap();
    let dir = Directory::open(&root).unwrap();
    for bad in [
        Path::new("../other"),
        Path::new("new/../note"),
        &root.join("absolute"),
    ] {
        assert!(dir.open_file(bad).is_err());
        assert!(dir.open_or_create_file(bad).is_err());
        assert!(dir.create_dir_all(bad).is_err());
    }
    assert_eq!(fs::read_dir(&root).unwrap().count(), 0);
}

#[test]
fn opening_an_existing_file_for_writing_preserves_its_bytes() {
    let temp = tempfile::tempdir().unwrap();
    let dir = Directory::open(&temp.path().canonicalize().unwrap()).unwrap();
    let note = Path::new("note");
    dir.open_or_create_file(note)
        .unwrap()
        .write_all(b"keep")
        .unwrap();
    let mut bytes = Vec::new();
    dir.open_or_create_file(note)
        .unwrap()
        .read_to_end(&mut bytes)
        .unwrap();
    assert_eq!(bytes, b"keep");
}

#[test]
fn a_link_in_the_last_component_is_not_a_regular_file() {
    let temp = tempfile::tempdir().unwrap();
    let base = temp.path().canonicalize().unwrap();
    let root = base.join("root");
    let dir = Directory::create(&root).unwrap();
    let outside = base.join("outside");
    fs::write(&outside, b"outside").unwrap();
    let link = root.join("link");
    #[cfg(unix)]
    std::os::unix::fs::symlink(&outside, &link).unwrap();
    #[cfg(windows)]
    std::os::windows::fs::symlink_file(&outside, &link).unwrap();
    let name = Path::new("link");
    assert!(dir.open_file(name).is_err());
    assert!(dir.open_or_create_file(name).is_err());
    assert_eq!(fs::read(outside).unwrap(), b"outside");
}

fn names(directory: &Path) -> Vec<std::ffi::OsString> {
    let mut names: Vec<_> = fs::read_dir(directory)
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .collect();
    names.sort();
    names
}

/// Returns the pinned directory `root`, and a file next to it that `root/link` leads to.
fn with_link(base: &Path) -> (Directory, std::path::PathBuf) {
    let dir = Directory::create(&base.join("root")).unwrap();
    let outside = base.join("outside");
    fs::write(&outside, b"outside").unwrap();
    let link = base.join("root/link");
    #[cfg(unix)]
    std::os::unix::fs::symlink(&outside, &link).unwrap();
    #[cfg(windows)]
    std::os::windows::fs::symlink_file(&outside, &link).unwrap();
    (dir, outside)
}

#[test]
fn the_names_are_those_of_the_open_directory() {
    let temp = tempfile::tempdir().unwrap();
    let base = temp.path().canonicalize().unwrap();
    let (dir, _) = with_link(&base);
    dir.create_dir_all(Path::new(".sub/deep")).unwrap();
    fs::rename(base.join("root"), base.join("moved")).unwrap();
    fs::create_dir_all(base.join("root/another")).unwrap();
    // The second list begins at the start again.
    for _ in 0..2 {
        let mut names = Vec::new();
        let each = |name| {
            names.push(name);
            ControlFlow::<()>::Continue(())
        };
        assert!(dir.each_name(each).unwrap().is_continue());
        names.sort();
        assert_eq!(names, [".sub", "link"]);
    }
    let mut count = 0;
    let stopped = dir.each_name(|_| {
        count += 1;
        ControlFlow::Break("enough")
    });
    assert_eq!((stopped.unwrap(), count), (ControlFlow::Break("enough"), 1));
}

#[test]
fn a_directory_that_is_reached_through_a_link_can_be_followed_once() {
    let temp = tempfile::tempdir().unwrap();
    let base = temp.path().canonicalize().unwrap();
    let (dir, _) = with_link(&base);
    dir.create_shared_dir_all(Path::new("sub")).unwrap();
    for (name, kind) in [("link", Kind::Link), ("sub", Kind::Directory)] {
        assert_eq!(dir.kind(Path::new(name)).unwrap(), kind);
    }
    assert!(dir.kind(Path::new("../outside")).is_err());
    let other = base.join("other");
    #[cfg(unix)]
    std::os::unix::fs::symlink(base.join("root"), &other).unwrap();
    #[cfg(windows)]
    std::os::windows::fs::symlink_dir(base.join("root"), &other).unwrap();
    assert!(Directory::open(&other).is_err());
    assert!(Directory::follow(&base.join("outside")).is_err());
    let followed = Directory::follow(&other).unwrap();
    assert_eq!(followed.id().unwrap(), dir.id().unwrap());
    followed
        .replace_file(Path::new("new"), b"new", None)
        .unwrap();
    assert_eq!(fs::read(base.join("root/new")).unwrap(), b"new");
    assert!(followed.open_file(Path::new("link")).is_err());
}

#[test]
fn replacing_a_file_leaves_its_other_names_and_every_link_alone() {
    let temp = tempfile::tempdir().unwrap();
    let base = temp.path().canonicalize().unwrap();
    let (dir, outside) = with_link(&base);
    let (link, hard) = (Path::new("link"), Path::new("hard"));
    assert!(dir.replace_file(link, b"new", None).is_err());
    assert!(dir.create_new_file(link).is_err());

    fs::hard_link(&outside, base.join("root/hard")).unwrap();
    let count = || links(&dir.open_file(hard).unwrap()).unwrap();
    let seen = FileVersion::of(&dir.open_file(hard).unwrap()).unwrap();
    assert_eq!(count(), 2);
    dir.replace_file(hard, b"new", Some(seen)).unwrap();
    dir.sync().unwrap();
    assert_eq!(count(), 1);
    assert_eq!(fs::read(base.join("root/hard")).unwrap(), b"new");
    assert_eq!(fs::read(&outside).unwrap(), b"outside");

    // The file is another one now, and a missing one is not there.
    for (name, seen) in [
        (hard, Some(seen)),
        (hard, None),
        (Path::new("gone"), Some(seen)),
    ] {
        let result = dir.replace_file(name, b"late", seen);
        assert!(matches!(result, Err(ReplaceError::Changed)), "{result:?}");
        if let Some(seen) = seen {
            let result = dir.remove_seen_file(name, seen);
            assert!(matches!(result, Err(ReplaceError::Changed)), "{result:?}");
        }
    }
    assert_eq!(fs::read(base.join("root/hard")).unwrap(), b"new");
    // No temporary file is left.
    assert_eq!(names(&base.join("root")), ["hard", "link"]);
}

#[test]
fn a_file_can_be_replaced_while_somebody_reads_it() {
    let temp = tempfile::tempdir().unwrap();
    let dir = Directory::open(&temp.path().canonicalize().unwrap()).unwrap();
    let note = Path::new("note");
    dir.replace_file(note, b"old", None).unwrap();
    let mut open = dir.open_file(note).unwrap();
    let seen = FileVersion::of(&open).unwrap();
    dir.replace_file(note, b"new", Some(seen)).unwrap();
    let mut bytes = Vec::new();
    open.read_to_end(&mut bytes).unwrap();
    assert_eq!(bytes, b"old");
}

/// The temporary file shows that the first look at the old file is over.
#[test]
fn a_change_while_the_new_file_is_written_is_kept() {
    let temp = tempfile::tempdir().unwrap();
    let base = temp.path().canonicalize().unwrap();
    let note = Path::new("note");
    let bytes = vec![b'a'; 32 * 1024 * 1024];
    let mut disturbed = false;
    for _ in 0..50 {
        fs::write(base.join(note), b"old").unwrap();
        let dir = Directory::open(&base).unwrap();
        let seen = FileVersion::of(&dir.open_file(note).unwrap()).unwrap();
        let replaced = std::thread::scope(|scope| {
            let replacing = scope.spawn(|| dir.replace_file(note, &bytes, Some(seen)));
            while !replacing.is_finished() && names(&base).len() == 1 {}
            let mut file = fs::OpenOptions::new().append(true).open(base.join(note));
            file.as_mut().unwrap().write_all(b" and theirs").unwrap();
            replacing.join().unwrap()
        });
        // The machine can be too slow, so that the change comes after the end.
        if replaced.is_err() {
            assert!(
                matches!(replaced, Err(ReplaceError::Changed)),
                "{replaced:?}"
            );
            assert_eq!(fs::read(base.join(note)).unwrap(), b"old and theirs");
            disturbed = true;
            break;
        }
    }
    assert!(disturbed);
}

#[cfg(unix)]
#[test]
fn a_replaced_file_keeps_its_mode_and_a_read_only_one_is_not_replaced() {
    use std::os::unix::fs::PermissionsExt;
    let temp = tempfile::tempdir().unwrap();
    let base = temp.path().canonicalize().unwrap();
    let dir = Directory::open(&base).unwrap();
    let tool = Path::new("tool");
    dir.replace_file(tool, b"1", None).unwrap();
    let mode = |mode| fs::set_permissions(base.join("tool"), PermissionsExt::from_mode(mode));
    let seen = || Some(FileVersion::of(&dir.open_file(tool).unwrap()).unwrap());
    mode(0o751).unwrap();
    dir.replace_file(tool, b"2", seen()).unwrap();
    let metadata = fs::metadata(base.join("tool")).unwrap();
    assert_eq!(metadata.permissions().mode() & 0o7777, 0o751);
    mode(0o444).unwrap();
    assert!(dir.replace_file(tool, b"3", seen()).is_err());
    assert_eq!(fs::read(base.join("tool")).unwrap(), b"2");
}

#[cfg(windows)]
#[test]
fn windows_names_with_another_meaning_are_refused() {
    let temp = tempfile::tempdir().unwrap();
    let dir = Directory::open(&temp.path().canonicalize().unwrap()).unwrap();
    for bad in [
        "C:foo", "a:b", "sub/a:b", r"\foo", "nul", "NUL.txt", "sub/con", "aux .c", "COM1",
        "lpt9.x", "COM¹", "conin$", "dot.", "space ",
    ] {
        assert!(dir.create_new_file(Path::new(bad)).is_err(), "{bad}");
        assert!(dir.create_dir_all(Path::new(bad)).is_err(), "{bad}");
    }
    assert!(names(temp.path()).is_empty());
    for good in ["console", "com10", "nul-1", "auxiliary.c"] {
        dir.create_new_file(Path::new(good)).unwrap();
    }
}

/// Another case or a short name leads to the same file. It must not become the name of the file.
#[test]
fn another_spelling_of_a_name_changes_the_same_file() {
    let temp = tempfile::tempdir().unwrap();
    let dir = Directory::open(&temp.path().canonicalize().unwrap()).unwrap();
    let name = Path::new("Long file name.text");
    dir.replace_file(name, b"old", None).unwrap();
    // Which of them exist depends on the volume.
    for other in ["LONG FILE NAME.TEXT", "LONGFI~1.TEX"].map(Path::new) {
        if let Ok(file) = dir.open_file(other) {
            let seen = FileVersion::of(&file).unwrap();
            dir.replace_file(other, b"new", Some(seen)).unwrap();
        }
        assert_eq!(names(temp.path()), [name.as_os_str()]);
    }
}
