#![allow(clippy::unwrap_used)]

use byok_store::{MemberStore, SqliteMemberStore};

#[tokio::test]
async fn the_last_record_is_there_after_a_reopen() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("member");
    let store = SqliteMemberStore::open(&path).unwrap();
    assert_eq!(store.load().await.unwrap(), None);
    store.save("first".into()).await.unwrap();
    store.save("second".into()).await.unwrap();
    drop(store);
    let store = SqliteMemberStore::open(&path).unwrap();
    assert_eq!(store.load().await.unwrap().as_deref(), Some("second"));
}
