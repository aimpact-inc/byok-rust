#![allow(clippy::unwrap_used)]

use byok_store::{Letter, Mailbox, SqliteMailbox, StoreError};
use std::collections::BTreeSet;
use std::slice::from_ref;
use tempfile::TempDir;

fn open(directory: &TempDir) -> SqliteMailbox {
    SqliteMailbox::open(&directory.path().join("mailbox")).unwrap()
}

fn letter(id: &str, lane: &str, droppable: bool, body: &str) -> Letter {
    Letter {
        id: id.into(),
        lane: lane.into(),
        droppable,
        body: body.into(),
    }
}

async fn waiting(mailbox: &SqliteMailbox, held: &[&str], count: usize, bytes: usize) -> String {
    let held = held.iter().map(|lane| (*lane).to_owned()).collect();
    let waiting = mailbox.waiting(&held, count, bytes).await.unwrap();
    waiting
        .into_iter()
        .map(|waiting| waiting.letter.id)
        .collect()
}

#[tokio::test]
async fn letters_and_the_cursor_commit_together_or_not_at_all() {
    let directory = tempfile::tempdir().unwrap();
    let mailbox = open(&directory);
    assert_eq!(mailbox.cursor().await.unwrap(), 0);
    let a = letter("a", "one", false, "first");
    mailbox.commit(from_ref(&a), Some(5), 0).await.unwrap();

    let other = rusqlite::Connection::open(directory.path().join("mailbox")).unwrap();
    other
        .execute_batch(
            "CREATE TRIGGER stop BEFORE UPDATE ON cursor
             BEGIN SELECT RAISE(FAIL, 'stopped'); END;",
        )
        .unwrap();
    let b = letter("b", "one", false, "second");
    let refused = mailbox.commit(from_ref(&b), Some(6), 0).await.unwrap_err();
    assert_eq!(refused.to_string(), "stopped");
    // The connection that failed must not have left a transaction open.
    let reopened = open(&directory);
    assert_eq!(waiting(&reopened, &[], 9, 99).await, "a");
    assert_eq!(reopened.cursor().await.unwrap(), 5);

    other.execute_batch("DROP TRIGGER stop").unwrap();
    // The cursor does not go back, and the first bytes of a letter stay.
    let changed = letter("a", "two", true, "changed");
    mailbox
        .commit(&[b.clone(), changed], Some(4), 0)
        .await
        .unwrap();
    assert_eq!(reopened.cursor().await.unwrap(), 5);
    let held = BTreeSet::new();
    let stored = reopened.waiting(&held, 9, 99).await.unwrap();
    let positions: Vec<u64> = stored.iter().map(|waiting| waiting.position).collect();
    let letters: Vec<Letter> = stored.into_iter().map(|waiting| waiting.letter).collect();
    assert_eq!(letters, [a, b.clone()]);

    // A position that was removed names no later letter.
    mailbox.remove(&positions).await.unwrap();
    mailbox.commit(&[b], None, 0).await.unwrap();
    mailbox.remove(&positions).await.unwrap();
    assert_eq!(waiting(&mailbox, &[], 9, 99).await, "b");
}

#[tokio::test]
async fn a_reading_keeps_to_its_limits_and_leaves_out_what_is_held() {
    let directory = tempfile::tempdir().unwrap();
    let mailbox = open(&directory);
    let letters = [
        letter("a", "one", false, "12345678"),
        letter("b", "two", false, "123"),
        letter("c", "one", false, "123"),
        letter("d", "two", false, "123"),
    ];
    mailbox.commit(&letters, None, 0).await.unwrap();
    for (held, count, bytes, expected) in [
        (&[][..], 9, 99, "abcd"),
        (&[], 2, 99, "ab"),
        // Every letter takes one more byte than its body.
        (&[], 9, 13, "ab"),
        (&[], 9, 12, "a"),
        // The first one is too large, and goes alone.
        (&[], 9, 1, "a"),
        (&["one"], 9, 99, "bd"),
        (&["one", "two"], 9, 99, ""),
    ] {
        let read = waiting(&mailbox, held, count, bytes).await;
        assert_eq!(read, expected, "{held:?}, {count}, {bytes}");
    }
}

#[tokio::test]
async fn only_the_oldest_droppable_letters_make_room() {
    let directory = tempfile::tempdir().unwrap();
    let mailbox = open(&directory);
    let letters = [
        letter("a", "one", true, "1234"),
        letter("b", "one", false, "a long one that must stay"),
        letter("c", "two", true, "\u{e9}\u{e9}"),
        letter("d", "one", true, "1234"),
    ];
    assert_eq!(mailbox.commit(&letters, None, 12).await.unwrap(), 0);
    let e = letter("e", "one", true, "1");
    // Bytes count, and not characters.
    assert_eq!(mailbox.commit(&[e], None, 9).await.unwrap(), 1);
    assert_eq!(waiting(&mailbox, &[], 9, 99).await, "bcde");
    let f = letter("f", "one", true, "1234567890");
    assert_eq!(mailbox.commit(&[f], None, 9).await.unwrap(), 4);
    assert_eq!(waiting(&mailbox, &[], 9, 99).await, "b");
    mailbox.commit(&letters, None, 12).await.unwrap();
    assert_eq!(mailbox.commit(&[], Some(1), 4).await.unwrap(), 2);
    assert_eq!(waiting(&mailbox, &[], 9, 99).await, "bd");
    let other = open(&directory);
    other.commit(&letters, None, 12).await.unwrap();
    assert_eq!(mailbox.commit(&[], Some(2), 4).await.unwrap(), 2);
    assert_eq!(waiting(&mailbox, &[], 9, 99).await, "bc");
}

#[test]
fn a_mailbox_of_another_format_is_refused() {
    let directory = tempfile::tempdir().unwrap();
    drop(open(&directory));
    let path = directory.path().join("mailbox");
    rusqlite::Connection::open(&path)
        .unwrap()
        .pragma_update(None, "user_version", 2)
        .unwrap();
    let refused = SqliteMailbox::open(&path).unwrap_err();
    assert!(matches!(refused, StoreError::Format { found: 2, .. }));
}
