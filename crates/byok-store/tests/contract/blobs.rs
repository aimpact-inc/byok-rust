//! Checks shared by all backends of blobs. Each check gets an empty place. Every call to `open`
//! opens that same place, after the check has dropped what an earlier call returned.

use async_trait::async_trait;
use byok_kernel::TenantId;
use byok_store::blobs::{
    BlobError, BlobId, BlobStore, CHUNK, Limits, Reader, Stage, Unchecked, Upload, Version, put,
    read,
};
use std::sync::{Arc, Mutex};

const ROOMY: Limits = Limits {
    blob: 1 << 30,
    tenant: 1 << 40,
    uploads: 100,
};

type Store = Arc<dyn BlobStore>;

fn tenant(id: &str) -> TenantId {
    TenantId::new(id).unwrap()
}

/// No two chunks of it are equal.
fn bytes(length: usize) -> Vec<u8> {
    (0..length)
        .map(|at| (at % 251) as u8 ^ (at / CHUNK) as u8)
        .collect()
}

async fn stream(store: &Store, tenant: &TenantId, id: BlobId) -> Result<Vec<u8>, BlobError> {
    let mut reader = Reader::open(store.clone(), tenant, id).await?.unwrap();
    let mut all = Vec::new();
    while let Some(chunk) = reader.next().await? {
        assert!(!chunk.is_empty());
        all.extend(chunk);
    }
    assert_eq!(all.len() as u64, reader.size());
    Ok(all)
}

async fn is_missing(store: &Store, tenant: &TenantId, id: BlobId) -> bool {
    let whole = read(&**store, tenant, id, usize::MAX).await.unwrap();
    let reader = Reader::open(store.clone(), tenant, id).await.unwrap();
    let size = store.size(tenant, id).await.unwrap();
    assert_eq!(
        (whole.is_none(), reader.is_none()),
        (size.is_none(), size.is_none())
    );
    size.is_none()
}

pub async fn round_trip(open: impl AsyncFn(Limits) -> Store) {
    let tenant = tenant("a");
    let lengths = [0, 1, CHUNK - 1, CHUNK, CHUNK + 1, 3 * CHUNK];
    let store = open(ROOMY).await;
    for length in lengths {
        let bytes = bytes(length);
        let id = BlobId::of(&bytes);
        let mut upload = Upload::begin(&*store, &tenant, id, length as u64)
            .await
            .unwrap();
        // The pieces of a network fall anywhere.
        for piece in bytes.chunks(100_003) {
            upload.write(piece).await.unwrap();
        }
        assert!(is_missing(&store, &tenant, id).await);
        upload.finish().await.unwrap();
    }
    drop(store);
    let store = open(ROOMY).await;
    for length in lengths {
        let bytes = bytes(length);
        let id = BlobId::of(&bytes);
        assert_eq!(BlobId::parse(&id.to_string()), Some(id));
        assert_eq!(
            store.size(&tenant, id).await.unwrap(),
            Some(bytes.len() as u64)
        );
        let whole = read(&*store, &tenant, id, length).await.unwrap();
        assert!(whole.unwrap() == bytes);
        assert!(stream(&store, &tenant, id).await.unwrap() == bytes);
        if length > 0 {
            let short = read(&*store, &tenant, id, length - 1).await;
            assert!(matches!(short, Err(BlobError::TooLarge(_))));
        }
    }
}

/// `exchange` puts other bytes in the place of a blob, past the store.
pub async fn exchanged_content(
    open: impl AsyncFn(Limits) -> Store,
    exchange: impl AsyncFn(&TenantId, BlobId, &[u8]),
) {
    let tenant = tenant("a");
    let store = open(ROOMY).await;
    let good = bytes(2 * CHUNK + 5);
    let id = put(&*store, &tenant, &good).await.unwrap();
    let mut last = good.clone();
    *last.last_mut().unwrap() ^= 1;
    let longer = [good.clone(), vec![0]].concat();
    for bad in [&last, &longer, &good[..CHUNK].to_vec(), &Vec::new()] {
        exchange(&tenant, id, bad).await;
        let whole = read(&*store, &tenant, id, usize::MAX).await;
        assert!(matches!(whole, Err(BlobError::Corrupt)));
        let reader = Reader::open(store.clone(), &tenant, id).await;
        assert!(matches!(reader, Err(BlobError::Corrupt)));

        // The next upload repairs it.
        put(&*store, &tenant, &good).await.unwrap();
        assert!(stream(&store, &tenant, id).await.unwrap() == good);

        // This time after the reader compared the whole.
        let mut reader = Reader::open(store.clone(), &tenant, id)
            .await
            .unwrap()
            .unwrap();
        assert!(reader.next().await.unwrap().unwrap() == good[..CHUNK]);
        exchange(&tenant, id, bad).await;
        let mut handed = CHUNK;
        let error = loop {
            match reader.next().await {
                Ok(Some(chunk)) => {
                    assert!(chunk == good[handed..handed + chunk.len()]);
                    handed += chunk.len();
                }
                Ok(None) => panic!("the reader ended without an error"),
                Err(error) => break error,
            }
        };
        assert!(matches!(error, BlobError::Corrupt));
        put(&*store, &tenant, &good).await.unwrap();
    }
}

pub async fn wrong_uploads(open: impl AsyncFn(Limits) -> Store) {
    let tenant = tenant("a");
    let good = bytes(CHUNK + 5);
    let size = good.len() as u64;
    let id = BlobId::of(&good);
    // An upload that keeps its room would leave none for the next one.
    let limits = Limits {
        blob: size,
        tenant: size,
        uploads: 1,
    };
    let store = open(limits).await;
    let mut other = good.clone();
    other[0] ^= 1;
    let longer = [good.clone(), vec![0]].concat();
    for bad in [&other, &longer, &good[..CHUNK].to_vec()] {
        let mut upload = Upload::begin(&*store, &tenant, id, size).await.unwrap();
        let done = match upload.write(bad).await {
            Ok(()) => upload.finish().await,
            Err(error) => {
                drop(upload);
                Err(error)
            }
        };
        assert!(matches!(done, Err(BlobError::Mismatch)));
        assert!(is_missing(&store, &tenant, id).await);
    }
    put(&*store, &tenant, &good).await.unwrap();
}

pub async fn limits(open: impl AsyncFn(Limits) -> Store) {
    let limits = Limits {
        blob: 60,
        tenant: 100,
        uploads: 3,
    };
    let (a, b) = (tenant("a"), tenant("b"));
    let store = open(limits).await;
    let begin = async |store: &Store, tenant: &TenantId, bytes: &[u8]| {
        let id = BlobId::of(bytes);
        Upload::begin(&**store, tenant, id, bytes.len() as u64).await
    };
    let large = begin(&store, &a, &[0; 61]).await;
    assert!(matches!(large, Err(BlobError::TooLarge(60))));
    let huge = Upload::begin(&*store, &a, BlobId::of(b""), u64::MAX).await;
    assert!(matches!(huge, Err(BlobError::TooLarge(60))));

    // Two uploads that fit alone and not together.
    let mut first = begin(&store, &a, &[1; 60]).await.unwrap();
    let second = begin(&store, &a, &[2; 41]).await;
    assert!(matches!(second, Err(BlobError::NoRoom)));
    drop(begin(&store, &b, &[2; 60]).await.unwrap());
    first.write(&[1; 60]).await.unwrap();
    first.finish().await.unwrap();
    let second = begin(&store, &a, &[2; 41]).await;
    assert!(matches!(second, Err(BlobError::NoRoom)));

    // Uploads of the same new blob count once, and so does a repeated one.
    let mut twins = Vec::new();
    for _ in 0..3 {
        twins.push(begin(&store, &a, &[3; 20]).await.unwrap());
    }
    let fourth = begin(&store, &a, &[3; 20]).await;
    assert!(matches!(fourth, Err(BlobError::Busy)));
    drop(begin(&store, &b, &[3; 20]).await.unwrap());
    // One that ends without its bytes takes no room from the others.
    drop(twins.pop());
    for mut twin in twins {
        twin.write(&[3; 20]).await.unwrap();
        twin.finish().await.unwrap();
    }
    put(&*store, &a, &[4; 20]).await.unwrap();
    // The tenant is full now.
    put(&*store, &a, &[1; 60]).await.unwrap();
    assert!(matches!(
        begin(&store, &a, &[5]).await,
        Err(BlobError::NoRoom)
    ));
    drop(store);
    let store = open(limits).await;
    assert!(matches!(
        begin(&store, &a, &[5]).await,
        Err(BlobError::NoRoom)
    ));
    put(&*store, &b, &[5; 60]).await.unwrap();
}

/// `exchange` is the one of [`exchanged_content`].
pub async fn a_repair_counts_once(
    open: impl AsyncFn(Limits) -> Store,
    exchange: impl AsyncFn(&TenantId, BlobId, &[u8]),
) {
    let tenant = tenant("a");
    let limits = Limits {
        blob: 60,
        tenant: 100,
        uploads: 1,
    };
    let store = open(limits).await;
    let id = put(&*store, &tenant, &[1; 60]).await.unwrap();
    for damaged in [0, 90] {
        exchange(&tenant, id, &vec![1; damaged]).await;
        put(&*store, &tenant, &[1; 60]).await.unwrap();
    }
    put(&*store, &tenant, &[2; 40]).await.unwrap();
    let more = put(&*store, &tenant, &[3]).await;
    assert!(matches!(more, Err(BlobError::NoRoom)));
}

/// Only the copy that was looked at goes, and its room is free then.
pub async fn removal(open: impl AsyncFn(Limits) -> Store) {
    let limits = Limits {
        blob: 60,
        tenant: 100,
        uploads: 2,
    };
    let (owner, other) = (tenant("a"), tenant("b"));
    let first = open(limits).await;
    let id = put(&*first, &owner, &[1; 60]).await.unwrap();
    put(&*first, &other, &[1; 60]).await.unwrap();
    drop(first);
    let store = open(limits).await;
    let version = async || store.version(&owner, id).await.unwrap();
    let old = version().await.unwrap();
    // This upload began before the removal and ends after it.
    let mut open = Upload::begin(&*store, &owner, id, 60).await.unwrap();
    open.write(&[1; 60]).await.unwrap();
    put(&*store, &owner, &[1; 60]).await.unwrap();
    store.remove(&owner, id, old).await.unwrap();
    assert!(!is_missing(&store, &owner, id).await);

    let new = version().await.unwrap();
    store.remove(&owner, id, new).await.unwrap();
    assert!(is_missing(&store, &owner, id).await);
    assert_eq!(version().await, None);
    open.finish().await.unwrap();
    store.remove(&owner, id, new).await.unwrap();
    assert_eq!(stream(&store, &owner, id).await.unwrap(), [1; 60]);

    let last = version().await.unwrap();
    store.remove(&owner, id, last).await.unwrap();
    for filler in [2, 3] {
        put(&*store, &owner, &[filler; 50]).await.unwrap();
    }
    assert!(!is_missing(&store, &other, id).await);
}

/// A store whose next load does not come through.
struct Faulty {
    store: Store,
    fault: Mutex<Option<Fault>>,
}

#[derive(Clone, Copy)]
enum Fault {
    Error,
    Silence,
}

#[async_trait]
impl BlobStore for Faulty {
    async fn stage(
        &self,
        tenant: &TenantId,
        id: BlobId,
        size: u64,
    ) -> Result<Box<dyn Stage>, BlobError> {
        self.store.stage(tenant, id, size).await
    }

    async fn version(&self, tenant: &TenantId, id: BlobId) -> Result<Option<Version>, BlobError> {
        self.store.version(tenant, id).await
    }

    async fn remove(
        &self,
        tenant: &TenantId,
        id: BlobId,
        version: Version,
    ) -> Result<(), BlobError> {
        self.store.remove(tenant, id, version).await
    }

    async fn size(&self, tenant: &TenantId, id: BlobId) -> Result<Option<u64>, BlobError> {
        self.store.size(tenant, id).await
    }

    async fn load(
        &self,
        tenant: &TenantId,
        id: BlobId,
        offset: u64,
        length: usize,
    ) -> Result<Option<Unchecked>, BlobError> {
        let fault = self.fault.lock().unwrap().take();
        match fault {
            None => self.store.load(tenant, id, offset, length).await,
            Some(Fault::Error) => Err(BlobError::Backend("a load failed".into())),
            Some(Fault::Silence) => std::future::pending().await,
        }
    }
}

/// A part of a blob never looks like the whole.
pub async fn interrupted_reader(open: impl AsyncFn(Limits) -> Store) {
    let tenant = tenant("a");
    let good = bytes(2 * CHUNK + 5);
    let store = open(ROOMY).await;
    let id = put(&*store, &tenant, &good).await.unwrap();
    for fault in [Fault::Error, Fault::Silence] {
        let faulty = Arc::new(Faulty {
            store: store.clone(),
            fault: Mutex::default(),
        });
        let reader = Reader::open(faulty.clone(), &tenant, id).await;
        let mut reader = reader.unwrap().unwrap();
        let mut all = Vec::new();
        while all.len() < good.len() {
            *faulty.fault.lock().unwrap() = Some(fault);
            // Nobody waits for a load that is silent.
            tokio::select! {
                biased;
                next = reader.next() => {
                    assert!(matches!(next, Err(BlobError::Backend(_))));
                }
                () = std::future::ready(()) => {}
            }
            all.extend(reader.next().await.unwrap().unwrap());
        }
        assert!(all == good);
        assert!(reader.next().await.unwrap().is_none());
    }
}

pub async fn tenant_isolation(open: impl AsyncFn(Limits) -> Store) {
    let store = open(ROOMY).await;
    // Names that a file system could take for the same one, or for a way out.
    let tenants = ["a", "A", "..", "a/b", "a\\b", "é", "e\u{301}"].map(tenant);
    let shared = put(&*store, &tenants[0], b"shared").await.unwrap();
    for other in &tenants[1..] {
        assert!(is_missing(&store, other, shared).await, "{other}");
    }
    for owner in &tenants[1..] {
        put(&*store, owner, owner.as_str().as_bytes())
            .await
            .unwrap();
    }
    for owner in &tenants {
        for other in &tenants[1..] {
            let id = BlobId::of(other.as_str().as_bytes());
            assert_eq!(is_missing(&store, owner, id).await, owner != other);
        }
    }
}
