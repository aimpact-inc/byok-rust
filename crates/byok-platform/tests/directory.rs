#![allow(clippy::unwrap_used)]

use byok_platform::directory::Directory;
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
