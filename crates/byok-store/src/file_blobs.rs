use crate::blobs::{BlobError, BlobId, BlobStore, Checked, Limits, Stage, Unchecked};
use async_trait::async_trait;
use byok_kernel::TenantId;
use std::collections::HashMap;
use std::fs::{self, File, OpenOptions, TryLockError};
use std::io::{self, Read as _, Seek as _, SeekFrom, Write as _};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

const STAGED: &str = "staged";
const TENANTS: &str = "tenants";
const PART: &str = "part";

/// Blobs as files: `tenants/<SHA-256 of the tenant id>/<hexadecimal digest>`.
///
/// An upload is a file in `staged` that gets its name after its bytes are durable, so a file with
/// a name is complete whenever the process dies. The files are the only record. This process reads
/// the sizes of a tenant once and then keeps them in memory. Therefore a directory belongs to one
/// process at a time.
#[derive(Clone, Debug)]
pub struct FileBlobs(Arc<Files>);

#[derive(Debug)]
struct Files {
    root: PathBuf,
    limits: Limits,
    lock: File,
    next: AtomicU64,
    /// By the directory of the tenant.
    rooms: Mutex<HashMap<PathBuf, Arc<Mutex<Room>>>>,
}

/// What a tenant uses.
#[derive(Debug, Default)]
struct Room {
    /// The directory was read.
    counted: bool,
    used: u64,
    uploads: u32,
    blobs: HashMap<BlobId, Share>,
}

/// What one blob counts, with all its uploads: the largest of the sizes.
#[derive(Debug, Default)]
struct Share {
    stored: Option<u64>,
    /// The largest size that a running upload declared.
    declared: u64,
    uploads: u32,
}

impl Share {
    fn size(&self) -> u64 {
        self.stored.unwrap_or(0).max(self.declared)
    }
}

impl Room {
    fn count(&mut self, tenant: &Path) -> io::Result<()> {
        let mut blobs = HashMap::new();
        let mut used = 0;
        for entry in fs::read_dir(tenant)? {
            let entry = entry?;
            let Some(id) = entry.file_name().to_str().and_then(BlobId::from_hex) else {
                continue;
            };
            let size = entry.metadata()?.len();
            let share = Share {
                stored: Some(size),
                ..Share::default()
            };
            blobs.insert(id, share);
            used += size;
        }
        (self.blobs, self.used, self.counted) = (blobs, used, true);
        Ok(())
    }

    fn begin(&mut self, id: BlobId, size: u64, limits: &Limits) -> Result<(), BlobError> {
        if self.uploads >= limits.uploads {
            return Err(BlobError::Busy);
        }
        let more = size.saturating_sub(self.blobs.get(&id).map_or(0, Share::size));
        let after = self.used.saturating_add(more);
        if more > 0 && after > limits.tenant {
            return Err(BlobError::NoRoom);
        }
        let share = self.blobs.entry(id).or_default();
        share.declared = share.declared.max(size);
        share.uploads += 1;
        self.used = after;
        self.uploads += 1;
        Ok(())
    }

    /// `stored` is the size of the blob if the upload was committed.
    fn end(&mut self, id: BlobId, stored: Option<u64>) {
        let Some(share) = self.blobs.get_mut(&id) else {
            return;
        };
        let before = share.size();
        share.stored = stored.or(share.stored);
        share.uploads -= 1;
        if share.uploads == 0 {
            share.declared = 0;
        }
        self.used = self.used - before + share.size();
        self.uploads -= 1;
        if share.uploads == 0 && share.stored.is_none() {
            self.blobs.remove(&id);
        }
    }
}

/// No change of a room can panic halfway.
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl Drop for Files {
    fn drop(&mut self) {
        // A child process that is just starting can still have the handle, and with it the lock.
        // When this process dies, the operating system releases it.
        let _ = self.lock.unlock();
    }
}

impl From<io::Error> for BlobError {
    fn from(error: io::Error) -> Self {
        Self::Backend(Box::new(error))
    }
}

/// `None` when there is no such file.
fn found<T>(result: io::Result<T>) -> io::Result<Option<T>> {
    match result {
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        result => result.map(Some),
    }
}

/// Makes the names in a directory durable. Windows has no such call, so there a loss of power can
/// take a new name back. The death of the process cannot.
fn sync_names(directory: &Path) -> io::Result<()> {
    #[cfg(unix)]
    File::open(directory)?.sync_all()?;
    #[cfg(not(unix))]
    let _ = directory;
    Ok(())
}

async fn blocking<T: Send + 'static>(
    work: impl FnOnce() -> Result<T, BlobError> + Send + 'static,
) -> Result<T, BlobError> {
    let done = tokio::task::spawn_blocking(work).await;
    done.map_err(|error| BlobError::Backend(Box::new(error)))?
}

impl FileBlobs {
    /// Opens or creates a directory of blobs, and removes what uploads left when a process died in
    /// them. It fails while another process has the directory. On Unix only the user can enter it.
    /// On Windows it has the rights of the directory above, which the caller chooses.
    pub fn open(root: &Path, limits: Limits) -> Result<Self, BlobError> {
        let root = &std::path::absolute(root)?;
        let new = |directory: &&Path| !directory.exists();
        let new: Vec<_> = root.ancestors().take_while(new).collect();
        fs::create_dir_all(root)?;
        for parent in new.into_iter().filter_map(Path::parent) {
            sync_names(parent)?;
        }
        #[cfg(unix)]
        fs::set_permissions(root, std::os::unix::fs::PermissionsExt::from_mode(0o700))?;
        let lock = File::create(root.join("lock"))?;
        lock.try_lock().map_err(|error| match error {
            TryLockError::Error(error) => error,
            TryLockError::WouldBlock => {
                let why = "another process has the directory of the blobs";
                io::Error::new(io::ErrorKind::ResourceBusy, why)
            }
        })?;
        for directory in [STAGED, TENANTS] {
            fs::create_dir_all(root.join(directory))?;
        }
        sync_names(root)?;
        for entry in fs::read_dir(root.join(STAGED))? {
            let path = entry?.path();
            if path.extension().is_some_and(|extension| extension == PART) {
                fs::remove_file(path)?;
            }
        }
        Ok(Self(Arc::new(Files {
            root: root.to_owned(),
            limits,
            lock,
            next: AtomicU64::new(0),
            rooms: Mutex::default(),
        })))
    }
}

impl Files {
    /// A tenant id is any text. Its digest is a name on every file system.
    fn tenant(&self, tenant: &TenantId) -> PathBuf {
        let name = BlobId::of(tenant.as_str().as_bytes()).hex();
        self.root.join(TENANTS).join(name)
    }

    fn blob(&self, tenant: &TenantId, id: BlobId) -> PathBuf {
        self.tenant(tenant).join(id.hex())
    }

    fn stage(self: Arc<Self>, tenant: PathBuf, id: BlobId, size: u64) -> Result<Staged, BlobError> {
        if size > self.limits.blob {
            return Err(BlobError::TooLarge(self.limits.blob));
        }
        let room = lock(&self.rooms).entry(tenant.clone()).or_default().clone();
        {
            // Other tenants do not wait for the count of this one.
            let mut room = lock(&room);
            if !room.counted {
                fs::create_dir_all(&tenant)?;
                sync_names(&self.root.join(TENANTS))?;
                room.count(&tenant)?;
            }
            room.begin(id, size, &self.limits)?;
        }
        let number = self.next.fetch_add(1, Ordering::Relaxed);
        // From here on, dropping it gives the room back.
        let mut staged = Staged {
            path: self.root.join(STAGED).join(format!("{number}.{PART}")),
            tenant,
            id,
            size,
            room,
            stored: false,
            file: None,
            _files: self,
        };
        let mut options = OpenOptions::new();
        staged.file = Some(options.write(true).create_new(true).open(&staged.path)?);
        Ok(staged)
    }
}

struct Staged {
    path: PathBuf,
    tenant: PathBuf,
    id: BlobId,
    size: u64,
    room: Arc<Mutex<Room>>,
    /// The file has its name.
    stored: bool,
    /// Missing while a write runs, so that a cancelled one ends the upload.
    file: Option<File>,
    /// Keeps the directory locked.
    _files: Arc<Files>,
}

impl Staged {
    fn file(&mut self) -> Result<File, BlobError> {
        let interrupted = || io::Error::other("a write of this upload was interrupted");
        Ok(self.file.take().ok_or_else(interrupted)?)
    }

    fn commit(mut self) -> Result<(), BlobError> {
        let file = self.file()?;
        file.sync_all()?;
        drop(file);
        fs::rename(&self.path, self.tenant.join(self.id.hex()))?;
        self.stored = true;
        Ok(sync_names(&self.tenant)?)
    }
}

impl Drop for Staged {
    fn drop(&mut self) {
        // Windows removes a name only after the file is closed.
        self.file = None;
        // After a commit the name is gone. After a failure the next start removes it.
        let _ = fs::remove_file(&self.path);
        let stored = self.stored.then_some(self.size);
        lock(&self.room).end(self.id, stored);
    }
}

#[async_trait]
impl Stage for Staged {
    async fn append(&mut self, bytes: Vec<u8>) -> Result<(), BlobError> {
        let mut file = self.file()?;
        let write = move || {
            file.write_all(&bytes)?;
            Ok(file)
        };
        self.file = Some(blocking(write).await?);
        Ok(())
    }

    async fn commit(self: Box<Self>, _: Checked) -> Result<(), BlobError> {
        blocking(move || (*self).commit()).await
    }
}

#[async_trait]
impl BlobStore for FileBlobs {
    async fn stage(
        &self,
        tenant: &TenantId,
        id: BlobId,
        size: u64,
    ) -> Result<Box<dyn Stage>, BlobError> {
        let files = self.0.clone();
        let tenant = files.tenant(tenant);
        let staged = blocking(move || files.stage(tenant, id, size)).await?;
        Ok(Box::new(staged))
    }

    async fn size(&self, tenant: &TenantId, id: BlobId) -> Result<Option<u64>, BlobError> {
        let path = self.0.blob(tenant, id);
        let size = move || Ok(found(fs::metadata(path))?.map(|file| file.len()));
        blocking(size).await
    }

    async fn load(
        &self,
        tenant: &TenantId,
        id: BlobId,
        offset: u64,
        length: usize,
    ) -> Result<Option<Unchecked>, BlobError> {
        let path = self.0.blob(tenant, id);
        let load = move || {
            let Some(mut file) = found(File::open(path))? else {
                return Ok(None);
            };
            file.seek(SeekFrom::Start(offset))?;
            let mut bytes = Vec::with_capacity(length);
            file.take(length as u64).read_to_end(&mut bytes)?;
            Ok(Some(Unchecked::new(bytes)))
        };
        blocking(load).await
    }
}
