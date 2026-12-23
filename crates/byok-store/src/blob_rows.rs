//! Which blobs a tenant has, and what names them.
//!
//! The bytes are in a [`BlobStore`] and the names in a [`RunStore`], and no commit covers both. So
//! a row for each blob says whether it can be named, and only [`clean`] removes bytes:
//!
//! - Who names a blob puts [`Found::check`] and the row of [`names`] into one commit.
//! - An upload commits the row twice: before its bytes and after them. Until then nobody can name
//!   them.
//! - [`clean`] marks a blob that nothing names, looks for names again, and then removes the copy
//!   that it saw before the mark. A name that was committed before the mark is found. One that comes
//!   later fails at its check. An upload that comes later makes another copy.
//!
//! A process that dies in between leaves a row that is still due, so the next [`clean`] goes on.

use crate::blobs::{self, BlobError, BlobId, BlobStore};
use crate::runs::{Cleaned, Place, RowChange, RowCheck, RunStore, WakingRow, write_rows};
use crate::{StoreError, Versioned};
use byok_kernel::{RunId, TenantId};

const BLOBS: &str = "blobs";
const NAMES: &str = "blob-uses";
const BY_BLOB: &str = "blob";
const BY_RUN: &str = "run";
const PAGE: u32 = 64;
/// Whoever names or uploads the same blob at the same time can win a race.
const MAX_CONFLICTS: usize = 32;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum State {
    Absent,
    Here,
    /// Nothing names it, and its bytes may be gone.
    Leaving,
}

#[derive(Clone, Copy, Debug)]
struct Entry {
    state: State,
    size: u64,
    /// It stays until then, even when nothing names it.
    until: u64,
    /// How often [`clean`] marked it. After each mark the bytes may be gone.
    marks: u64,
}

impl Entry {
    fn parse(text: &str) -> Option<Self> {
        let mut words = text.split(' ');
        let state = match words.next()? {
            "absent" => State::Absent,
            "here" => State::Here,
            "leaving" => State::Leaving,
            _ => return None,
        };
        let mut number = || words.next()?.parse().ok();
        Some(Self {
            state,
            size: number()?,
            until: number()?,
            marks: number()?,
        })
    }

    /// `wake` is the time at which [`clean`] looks at the blob.
    fn row(&self, id: BlobId, expected: Option<u64>, wake: Option<u64>) -> RowChange {
        let state = match self.state {
            State::Absent => "absent",
            State::Here => "here",
            State::Leaving => "leaving",
        };
        RowChange {
            area: BLOBS.into(),
            key: id.hex(),
            expected,
            body: format!("{state} {} {} {}", self.size, self.until, self.marks),
            places: Vec::new(),
            wake,
        }
    }
}

async fn load(
    store: &dyn RunStore,
    tenant: &TenantId,
    id: BlobId,
) -> Result<Option<Versioned<Entry>>, StoreError> {
    let row = store.load_row(tenant, BLOBS, &id.hex()).await?;
    row.map(|row| {
        let damaged = || StoreError::Backend(format!("damaged row of blob {id}").into());
        Ok(Versioned {
            revision: row.revision,
            value: Entry::parse(&row.value).ok_or_else(damaged)?,
        })
    })
    .transpose()
}

/// A blob that can be named.
#[derive(Clone, Debug)]
pub struct Found {
    pub size: u64,
    /// Belongs into the commit that names the blob.
    pub check: RowCheck,
}

pub async fn find(
    store: &dyn RunStore,
    tenant: &TenantId,
    id: BlobId,
) -> Result<Option<Found>, StoreError> {
    let Some(entry) = load(store, tenant, id).await? else {
        return Ok(None);
    };
    let is_here = match entry.value.state {
        State::Absent => false,
        State::Here => true,
        // Such a name came before the mark, and the process that marked the blob died. Every other
        // clean-up finds the name before it removes the bytes.
        State::Leaving => is_named(store, tenant, id).await?,
    };
    Ok(is_here.then(|| Found {
        size: entry.value.size,
        check: RowCheck {
            area: BLOBS.into(),
            key: id.hex(),
            revision: entry.revision,
        },
    }))
}

async fn is_named(store: &dyn RunStore, tenant: &TenantId, id: BlobId) -> Result<bool, StoreError> {
    let hex = id.hex();
    let names = store.places(tenant, NAMES, BY_BLOB, &hex, None, 1);
    Ok(!names.await?.is_empty())
}

/// What names a blob, and for how long.
#[derive(Clone, Copy, Debug)]
pub enum Namer<'a> {
    /// The offer of a run, until the run is forgotten.
    Offer(&'a RunId),
    /// Something that a run made, for ever.
    Artifact(&'a RunId),
    /// A turn of a Bot with a message that somebody can still read, for ever.
    Turn(&'a str),
}

/// The row that keeps a blob. Naming it a second time is a [`StoreError::Conflict`].
pub fn names(id: BlobId, namer: Namer<'_>) -> RowChange {
    let (who, run) = match namer {
        Namer::Offer(run) => (format!("{run}/offer"), true),
        Namer::Artifact(run) => (format!("{run}/artifact"), true),
        Namer::Turn(turn) => (format!("{turn}/turn"), false),
    };
    let place = |index: &str, group: String| Place {
        index: index.into(),
        group,
        at: 0,
    };
    let mut places = vec![place(BY_BLOB, id.hex())];
    if run {
        places.push(place(BY_RUN, who.clone()));
    }
    RowChange {
        area: NAMES.into(),
        key: format!("{}/{who}", id.hex()),
        places,
        ..RowChange::default()
    }
}

/// The rows that end the names from the offer of a run. They let [`clean`] look at the blobs.
pub(crate) async fn release(
    store: &dyn RunStore,
    tenant: &TenantId,
    run: &RunId,
    now: u64,
) -> Result<Vec<RowChange>, StoreError> {
    let group = format!("{run}/offer");
    let (mut rows, mut after) = (Vec::new(), None);
    loop {
        let page = store
            .places(tenant, NAMES, BY_RUN, &group, after.as_ref(), PAGE)
            .await?;
        for (_, key) in &page {
            let id = key.split('/').next().and_then(BlobId::from_hex);
            let id = id.ok_or_else(|| StoreError::Backend(format!("damaged name {key}").into()))?;
            let Some(name) = store.load_row(tenant, NAMES, key).await? else {
                continue;
            };
            rows.push(RowChange {
                area: NAMES.into(),
                key: key.clone(),
                expected: Some(name.revision),
                ..RowChange::default()
            });
            if let Some(entry) = load(store, tenant, id).await? {
                let wake = entry.value.until.max(now);
                rows.push(entry.value.row(id, Some(entry.revision), Some(wake)));
            }
        }
        if page.len() < PAGE as usize {
            return Ok(rows);
        }
        after = page.into_iter().last();
    }
}

/// An upload whose row was committed before its bytes.
#[derive(Clone, Copy, Debug)]
pub struct Expected {
    id: BlobId,
    until: u64,
    marks: u64,
}

/// Commits the row before the bytes, so that [`clean`] finds them if nothing follows. It also keeps
/// a blob until this time that is already here.
pub async fn expect(
    store: &dyn RunStore,
    tenant: &TenantId,
    id: BlobId,
    until: u64,
) -> Result<Expected, StoreError> {
    for _ in 0..MAX_CONFLICTS {
        let entry = load(store, tenant, id).await?;
        let expected = entry.as_ref().map(|entry| entry.revision);
        let mut next = entry.map_or(
            Entry {
                state: State::Absent,
                size: 0,
                until,
                marks: 0,
            },
            |entry| entry.value,
        );
        next.until = next.until.max(until);
        let row = next.row(id, expected, Some(next.until));
        match write_rows(store, tenant, Vec::new(), vec![row]).await {
            Err(StoreError::Conflict) => {}
            Err(error) => return Err(error),
            Ok(()) => {
                let marks = next.marks;
                return Ok(Expected { id, until, marks });
            }
        }
    }
    Err(StoreError::Conflict)
}

/// The row that lets others name the blob, for a commit after its bytes are durable. After a
/// [`StoreError::Conflict`] the caller asks for it again. `None` when a clean-up may have removed
/// the bytes, because the clock jumped past their time: then they have to be stored again, from
/// [`expect`] on.
pub async fn arrived(
    store: &dyn RunStore,
    tenant: &TenantId,
    upload: &Expected,
    size: u64,
) -> Result<Option<RowChange>, StoreError> {
    let Expected { id, until, marks } = *upload;
    let entry = load(store, tenant, id).await?;
    Ok(entry
        .filter(|entry| entry.value.marks == marks)
        .map(|entry| {
            let next = Entry {
                state: State::Here,
                size,
                until: entry.value.until.max(until),
                marks,
            };
            next.row(id, Some(entry.revision), Some(next.until))
        }))
}

/// Stores bytes that are in memory already. Nothing removes them before `until`.
pub async fn put(
    store: &dyn RunStore,
    blobs: &dyn BlobStore,
    tenant: &TenantId,
    bytes: &[u8],
    until: u64,
) -> Result<BlobId, BlobError> {
    let backend = |error: StoreError| BlobError::Backend(error.into());
    let id = BlobId::of(bytes);
    let size = bytes.len() as u64;
    let mut stored = None;
    for _ in 0..MAX_CONFLICTS {
        let upload = match stored {
            Some(upload) => upload,
            None => {
                let upload = expect(store, tenant, id, until).await.map_err(backend)?;
                blobs::put(blobs, tenant, bytes).await?;
                *stored.insert(upload)
            }
        };
        let row = arrived(store, tenant, &upload, size).await;
        let Some(row) = row.map_err(backend)? else {
            stored = None;
            continue;
        };
        match write_rows(store, tenant, Vec::new(), vec![row]).await {
            Err(StoreError::Conflict) => {}
            written => return written.map(|()| id).map_err(backend),
        }
    }
    Err(backend(StoreError::Conflict))
}

/// Removes the blobs of all tenants that nothing names and whose time is over, `limit` at a time.
/// Each has short commits of its own, so others never wait for a page. After a crash, start again
/// from the beginning. Once a day is enough.
pub async fn clean(
    store: &dyn RunStore,
    blobs: &dyn BlobStore,
    now: u64,
    after: Option<&WakingRow>,
    limit: u32,
) -> Result<Cleaned<WakingRow>, StoreError> {
    let due = store.waking_rows(BLOBS, now, after, limit).await?;
    let is_full = due.len() == limit as usize;
    let next = due.last().filter(|_| is_full).cloned();
    let mut failed = Vec::new();
    for row in due {
        match clean_one(store, blobs, &row, now).await {
            // Somebody else changed the blob, and its row says when to look again.
            Ok(()) | Err(StoreError::Conflict) => {}
            Err(error) => failed.push((row, error)),
        }
    }
    Ok(Cleaned { next, failed })
}

async fn clean_one(
    store: &dyn RunStore,
    blobs: &dyn BlobStore,
    row: &WakingRow,
    now: u64,
) -> Result<(), StoreError> {
    let tenant = &row.tenant;
    let backend = |error: BlobError| StoreError::Backend(error.into());
    let id = BlobId::from_hex(&row.key);
    let id = id.ok_or_else(|| StoreError::Backend(format!("damaged key {}", row.key).into()))?;
    let Some(entry) = load(store, tenant, id).await? else {
        return Ok(());
    };
    if entry.value.until > now {
        return Ok(());
    }
    let mut next = entry.value;
    let write = async |next: Entry, expected, wake| {
        let row = next.row(id, Some(expected), wake);
        write_rows(store, tenant, Vec::new(), vec![row]).await
    };
    if entry.value.state == State::Here && is_named(store, tenant, id).await? {
        return write(next, entry.revision, None).await;
    }
    let version = blobs.version(tenant, id).await.map_err(backend)?;
    next.state = State::Leaving;
    next.marks += 1;
    write(next, entry.revision, Some(row.at)).await?;
    let marked = entry.revision + 1;
    if is_named(store, tenant, id).await? {
        next.state = State::Here;
        return write(next, marked, None).await;
    }
    if let Some(version) = version {
        blobs.remove(tenant, id, version).await.map_err(backend)?;
    }
    next.state = State::Absent;
    write(next, marked, None).await
}
