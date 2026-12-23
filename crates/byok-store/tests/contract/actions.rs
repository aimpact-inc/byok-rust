//! Checks of actions and their receipts. See the parent module for the rules of `open`.

use super::tenant;
use byok_store::StoreError;
use byok_store::actions::{ActionChange, ActionStore, DueAction};
use byok_store::runs::{RowChange, RunStore};

fn change(key: &str, expected: Option<u64>, body: &str, wake: Option<u64>) -> ActionChange {
    ActionChange {
        key: key.into(),
        expected,
        body: body.into(),
        wake,
        rows: vec![],
    }
}

fn card(expected: Option<u64>, body: &str) -> RowChange {
    RowChange {
        area: "cards".into(),
        key: "card-1".into(),
        expected,
        body: body.into(),
        wake: Some(9),
        ..RowChange::default()
    }
}

pub async fn one_commit_with_rows<S: ActionStore + RunStore>(open: impl AsyncFn() -> S) {
    let store = open().await;
    let (a, b) = (tenant("a"), tenant("b"));
    let mut begin = change("k", None, "open", Some(5));
    begin.rows = vec![card(None, "acting")];
    store.commit_action(&a, begin.clone()).await.unwrap();
    // The key, the revision of the action and the revision of a row: each stops the whole commit.
    let mut stale = change("k", Some(1), "ended", None);
    stale.rows = vec![card(Some(2), "ended")];
    let late = change("k", Some(2), "ended", None);
    begin.rows.clear();
    for lost in [begin, stale, late] {
        let lost = store.commit_action(&a, lost).await;
        assert!(matches!(lost, Err(StoreError::Conflict)), "{lost:?}");
    }
    let stored = open().await.load_action(&a, "k").await.unwrap().unwrap();
    assert_eq!((stored.revision, stored.value.as_str()), (1, "open"));

    let mut end = change("k", Some(1), "ended", None);
    end.rows = vec![card(Some(1), "ended")];
    store.commit_action(&a, end).await.unwrap();
    let stored = store.load_action(&a, "k").await.unwrap().unwrap();
    let row = store.load_row(&a, "cards", "card-1").await.unwrap();
    assert_eq!((stored.revision, stored.value.as_str()), (2, "ended"));
    assert_eq!(row.unwrap().value, "ended");
    let waking = store.waking_rows("cards", 9, None, 9).await.unwrap();
    assert_eq!(waking.len(), 1);
    assert_eq!(store.next_action().await.unwrap(), None);
    // The key belongs to one tenant.
    assert_eq!(store.load_action(&b, "k").await.unwrap(), None);
    let own = change("k", None, "open", None);
    store.commit_action(&b, own).await.unwrap();
}

pub async fn due_in_order<S: ActionStore>(open: impl AsyncFn() -> S) {
    let store = open().await;
    for (name, key, wake) in [
        ("b", "r", Some(5)),
        ("a", "s", Some(7)),
        ("a", "r", Some(5)),
        ("a", "t", Some(5)),
        ("a", "ended", None),
    ] {
        let change = change(key, None, "", wake);
        store.commit_action(&tenant(name), change).await.unwrap();
    }
    let mut found = Vec::new();
    let mut last: Option<DueAction> = None;
    loop {
        let page = store.due_actions(6, last.as_ref(), 2).await.unwrap();
        let Some(due) = page.last() else { break };
        last = Some(due.clone());
        found.extend(page.iter().map(|due| format!("{}{}", due.tenant, due.key)));
    }
    assert_eq!(found, ["ar", "at", "br"]);
    assert_eq!(store.next_action().await.unwrap(), Some(5));
}
