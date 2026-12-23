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
/// a name is complete whenever the process dies. The files are the only record. What a tenant uses
/// is their sum, which this process counts once and then keeps in memory. Therefore a directory
/// belongs to one process at a time.
#[derive(Clone, Debug)]
pub struct FileBlobs(Arc<Files>);

#[derive(Debug)]
struct Files {
    root: PathBuf,
    limits: Limits,
    lock: File,
    next: AtomicU64,
    /// By the directory of the tenant. It includes the room of uploads.
    used: Mutex<HashMap<PathBuf, u64>>,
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
        fs::create_dir_all(root)?;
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
            used: Mutex::default(),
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

    fn used(&self) -> MutexGuard<'_, HashMap<PathBuf, u64>> {
        // No change of the sums can panic halfway.
        self.used.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn stage(self: Arc<Self>, tenant: PathBuf, id: BlobId, size: u64) -> Result<Staged, BlobError> {
        if size > self.limits.blob {
            return Err(BlobError::TooLarge(self.limits.blob));
        }
        let blob = tenant.join(id.hex());
        let room = {
            let mut all = self.used();
            let used = match all.get_mut(&tenant) {
                Some(used) => used,
                None => {
                    fs::create_dir_all(&tenant)?;
                    sync_names(&self.root.join(TENANTS))?;
                    let mut sum = 0;
                    for entry in fs::read_dir(&tenant)? {
                        sum += entry?.metadata()?.len();
                    }
                    all.entry(tenant.clone()).or_insert(sum)
                }
            };
            let room = if blob.try_exists()? { 0 } else { size };
            let after = used.checked_add(room);
            *used = after
                .filter(|after| room == 0 || *after <= self.limits.tenant)
                .ok_or(BlobError::NoRoom)?;
            room
        };
        let number = self.next.fetch_add(1, Ordering::Relaxed);
        // From here on, dropping it gives the room back.
        let mut staged = Staged {
            path: self.root.join(STAGED).join(format!("{number}.{PART}")),
            files: self,
            tenant,
            blob,
            size,
            room,
            file: None,
        };
        let mut options = OpenOptions::new();
        staged.file = Some(options.write(true).create_new(true).open(&staged.path)?);
        Ok(staged)
    }
}

struct Staged {
    files: Arc<Files>,
    path: PathBuf,
    tenant: PathBuf,
    blob: PathBuf,
    size: u64,
    /// What the upload holds of the room of its tenant.
    room: u64,
    /// Missing while a write runs, so that a cancelled one ends the upload.
    file: Option<File>,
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
        {
            let files = self.files.clone();
            let mut all = files.used();
            let before = found(fs::metadata(&self.blob))?.map_or(0, |file| file.len());
            fs::rename(&self.path, &self.blob)?;
            if let Some(used) = all.get_mut(&self.tenant) {
                *used = (*used + self.size).saturating_sub(self.room + before);
            }
            self.room = 0;
        }
        Ok(sync_names(&self.tenant)?)
    }
}

impl Drop for Staged {
    fn drop(&mut self) {
        // Windows removes a name only after the file is closed.
        self.file = None;
        // After a commit the name is gone. After a failure the next start removes it.
        let _ = fs::remove_file(&self.path);
        if let Some(used) = self.files.used().get_mut(&self.tenant) {
            *used = used.saturating_sub(self.room);
        }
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
