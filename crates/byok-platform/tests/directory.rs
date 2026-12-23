#![allow(clippy::unwrap_used)]

use byok_platform::directory::{Directory, FileVersion, Kind, ReplaceError};
use std::fs;
use std::io::{Read, Write};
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
fn entries_tell_what_each_name_is_and_can_be_read_twice() {
    let temp = tempfile::tempdir().unwrap();
    let (dir, _) = with_link(&temp.path().canonicalize().unwrap());
    dir.create_shared_dir_all(Path::new("sub")).unwrap();
    // More than fits into one read of the system.
    let mut expected: Vec<(std::ffi::OsString, Kind)> =
        vec![("link".into(), Kind::Link), ("sub".into(), Kind::Directory)];
    for number in 0..1000 {
        let name = format!("file-{number:04}-with-a-longer-name");
        dir.create_new_file(Path::new(&name)).unwrap();
        expected.push((name.into(), Kind::File));
    }
    expected.sort_by(|a, b| a.0.cmp(&b.0));
    for _ in 0..2 {
        let mut found: Vec<(std::ffi::OsString, Kind)> = dir
            .entries()
            .unwrap()
            .map(|entry| entry.map(|entry| (entry.name, entry.kind)).unwrap())
            .collect();
        found.sort_by(|a, b| a.0.cmp(&b.0));
        assert!(found == expected);
    }
    for (name, kind) in [&expected[0], &expected[1000], &expected[1001]] {
        assert_eq!(dir.kind(Path::new(name)).unwrap(), *kind);
    }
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
    let seen = FileVersion::of(&dir.open_file(hard).unwrap()).unwrap();
    dir.replace_file(hard, b"new", Some(seen)).unwrap();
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
    }
    assert_eq!(fs::read(base.join("root/hard")).unwrap(), b"new");
    // No temporary file is left.
    assert_eq!(dir.entries().unwrap().count(), 2);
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

#[test]
fn names_can_be_moved_and_removed_only_below_the_directory() {
    let temp = tempfile::tempdir().unwrap();
    let base = temp.path().canonicalize().unwrap();
    let dir = Directory::create(&base.join("root")).unwrap();
    dir.create_shared_dir_all(Path::new("sub")).unwrap();
    dir.replace_file(Path::new("a"), b"a", None).unwrap();
    dir.replace_file(Path::new("sub/b"), b"b", None).unwrap();
    dir.rename(Path::new("a"), Path::new("sub/b")).unwrap();
    assert_eq!(fs::read(base.join("root/sub/b")).unwrap(), b"a");
    for outside in [Path::new("../out"), &base.join("out")] {
        assert!(dir.rename(Path::new("sub/b"), outside).is_err());
        assert!(dir.remove_file(outside).is_err());
    }
    assert!(dir.remove_file(Path::new("sub")).is_err());
    dir.remove_file(Path::new("sub/b")).unwrap();
    assert_eq!(fs::read_dir(base.join("root/sub")).unwrap().count(), 0);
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
        assert!(dir.rename(Path::new(bad), Path::new("x")).is_err(), "{bad}");
    }
    assert_eq!(dir.entries().unwrap().count(), 0);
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
        let names: Vec<_> = dir.entries().unwrap().map(|e| e.unwrap().name).collect();
        assert_eq!(names, [name.as_os_str()]);
    }
}
