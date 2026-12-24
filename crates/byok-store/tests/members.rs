#![allow(clippy::unwrap_used)]

use byok_kernel::AgentId;
use byok_store::{MemberStore, ProfileStore, SqliteMemberStore, SqliteProfileStore};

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

#[tokio::test]
async fn a_new_profile_ends_the_sessions_of_its_agent() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("profiles");
    let store = SqliteProfileStore::open(&path).unwrap();
    let [one, other] = ["one", "other"].map(|id| AgentId::new(id).unwrap());
    assert_eq!(store.profile(&one).await.unwrap(), None);
    store.put_profile(&one, "first".into()).await.unwrap();
    for agent in [&one, &other] {
        store.put_session(agent, "s", "old".into()).await.unwrap();
        store.put_session(agent, "s", "new".into()).await.unwrap();
    }
    store.put_profile(&one, "second".into()).await.unwrap();
    drop(store);

    let store = SqliteProfileStore::open(&path).unwrap();
    let profile = store.profile(&one).await.unwrap();
    assert_eq!(profile.as_deref(), Some("second"));
    assert_eq!(store.session(&one, "s").await.unwrap(), None);
    let kept = store.session(&other, "s").await.unwrap();
    assert_eq!(kept.as_deref(), Some("new"));
}
