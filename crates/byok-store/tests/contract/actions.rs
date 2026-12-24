//! Checks of actions and their receipts. See the parent module for the rules of `open`.

use super::register::register;
use super::runs::submission;
use super::{installation, tenant};
use byok_kernel::RunId;
use byok_store::StoreError;
use byok_store::actions::{ActionChange, ActionStore, DueAction};
use byok_store::runs::{News, Place, RowChange, RowCheck, RunError, RunStore, submit, write_rows};

fn change(key: &str, expected: Option<u64>, body: &str, wake: Option<u64>) -> ActionChange {
    ActionChange {
        key: key.into(),
        expected,
        body: body.into(),
        wake,
        rows: vec![],
        checks: vec![],
    }
}

fn card(expected: Option<u64>, body: &str) -> RowChange {
    RowChange {
        area: "cards".into(),
        key: "card-1".into(),
        expected,
        body: body.into(),
        ..RowChange::default()
    }
}

/// Fails when the news does not come.
pub async fn told(news: News) {
    let limit = std::time::Duration::from_secs(20);
    tokio::time::timeout(limit, news).await.unwrap();
}

/// The writer and the reader are two processes, as far as the backend tells other processes.
pub async fn told_changes<S: ActionStore + RunStore>(open: impl AsyncFn() -> S) {
    let (writer, reader) = (open().await, open().await);
    let (a, b) = (tenant("a"), tenant("b"));
    register(&writer, &a, &installation()).await;
    let other = reader.listen_tenant(&b).await.unwrap();

    let news = reader.listen_tenant(&a).await.unwrap();
    write_rows(&writer, &a, vec![], vec![card(None, "new")])
        .await
        .unwrap();
    told(news).await;

    let news = reader.listen_tenant(&a).await.unwrap();
    let action = change("k", None, "open", None);
    writer.commit_action(&a, action).await.unwrap();
    told(news).await;

    let news = reader.listen_tenant(&a).await.unwrap();
    submit(&writer, &a, submission("r"), "".into(), 0)
        .await
        .unwrap();
    told(news).await;

    let short = std::time::Duration::from_millis(10);
    assert!(tokio::time::timeout(short, other).await.is_err());
}

pub async fn one_commit_with_rows<S: ActionStore + RunStore>(open: impl AsyncFn() -> S) {
    let store = open().await;
    let (a, b) = (tenant("a"), tenant("b"));
    let other = RowChange {
        key: "card-2".into(),
        ..card(None, "new")
    };
    let mut begin = change("k", None, "open", Some(5));
    begin.rows = vec![card(None, "acting")];
    store.commit_action(&a, begin.clone()).await.unwrap();
    // The key, the revision of the action, the revision of a row and the one of a row that was only
    // read, also when there is none: each stops the whole commit.
    let mut stale = change("k", Some(1), "ended", None);
    stale.rows = vec![card(Some(2), "ended")];
    let late = change("k", Some(2), "ended", None);
    begin.rows.clear();
    let check = |key: &str, revision| RowCheck {
        area: "cards".into(),
        key: key.into(),
        revision,
    };
    let read = |check| {
        let mut read = change("k", Some(1), "ended", None);
        read.rows = vec![other.clone()];
        read.checks = vec![check];
        read
    };
    let (changed, missing) = (read(check("card-1", 2)), read(check("card-2", 1)));
    for lost in [begin, stale, late, changed, missing] {
        let lost = store.commit_action(&a, lost).await;
        assert!(matches!(lost, Err(StoreError::Conflict)), "{lost:?}");
    }
    let stored = open().await.load_action(&a, "k").await.unwrap().unwrap();
    assert_eq!((stored.revision, stored.value.as_str()), (1, "open"));

    let mut end = change("k", Some(1), "ended", None);
    end.rows = vec![card(Some(1), "ended"), other];
    end.checks = vec![check("card-1", 1)];
    store.commit_action(&a, end).await.unwrap();
    let stored = store.load_action(&a, "k").await.unwrap().unwrap();
    let row = store.load_row(&a, "cards", "card-1").await.unwrap();
    assert_eq!((stored.revision, stored.value.as_str()), (2, "ended"));
    assert_eq!(row.unwrap().value, "ended");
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

/// Every text that a caller chooses, except in JSON. The ids refuse it themselves.
pub async fn no_nul<S: ActionStore + RunStore>(open: impl AsyncFn() -> S) {
    let store = open().await;
    let tenant = tenant("a");
    register(&store, &tenant, &installation()).await;
    let nul = || "a\0b".to_owned();
    assert!(RunId::new(nul()).is_err());

    let submitted = submit(&store, &tenant, submission("r"), nul(), 0).await;
    let refused = matches!(submitted, Err(RunError::Store(StoreError::Nul)));
    assert!(refused, "{submitted:?}");
    let id = RunId::new("r").unwrap();
    let run = store.load_run(&tenant, &id).await.unwrap();
    assert!(run.is_none());

    let card = || card(None, "new");
    let place = |index, group| RowChange {
        places: vec![Place {
            index,
            group,
            at: 1,
        }],
        ..card()
    };
    let rows = [
        RowChange {
            area: nul(),
            ..card()
        },
        RowChange {
            key: nul(),
            ..card()
        },
        RowChange {
            body: nul(),
            ..card()
        },
        place(nul(), "g".into()),
        place("i".into(), nul()),
    ];
    for row in rows {
        let written = write_rows(&store, &tenant, vec![], vec![row.clone()]).await;
        assert!(matches!(written, Err(StoreError::Nul)), "{written:?}");
        let mut action = change("k", None, "open", None);
        action.rows = vec![row];
        let written = store.commit_action(&tenant, action).await;
        assert!(matches!(written, Err(StoreError::Nul)), "{written:?}");
    }
    for action in [
        change("a\0b", None, "", None),
        change("k", None, "a\0b", None),
    ] {
        let written = store.commit_action(&tenant, action).await;
        assert!(matches!(written, Err(StoreError::Nul)), "{written:?}");
    }
    let stored = store.load_action(&tenant, "k").await.unwrap();
    assert!(stored.is_none());
}
