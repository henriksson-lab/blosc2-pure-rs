//! Where a frame is stored, and who else in this process uses it.

use super::{lock, State};
use crate::schunk::locks::resolve_symlink;
use crate::schunk::storage::ContiguousFrameStagingFile;
use std::collections::BTreeMap;
use std::fs::File;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant};

/// How long to wait for another process that is changing the same file.
const LOCK_TIMEOUT: Duration = Duration::from_secs(10);

/// Tells files apart.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum FileKey {
    /// Device and inode.
    Inode(u64, u64),
    /// Where the system has no such numbers.
    Path(PathBuf),
}

/// A file with a frame in it. All positions count from the start of the file.
pub trait Storage: Send + Sync + Sized {
    /// Fill `buf`. The end of the file is an error.
    fn read_at(&self, buf: &mut [u8], pos: u64) -> io::Result<()>;
    /// Write all of `buf`, with a single call to the system if it takes it.
    fn write_at(&self, buf: &[u8], pos: u64) -> io::Result<()>;
    fn size(&self) -> io::Result<u64>;
    fn set_size(&self, size: u64) -> io::Result<()>;
    /// Return when all that was written is on the disk.
    fn sync(&self) -> io::Result<()>;

    /// Keep other processes that ask for the lock from changing the file.
    fn lock(&self) -> io::Result<()> {
        Ok(())
    }
    fn unlock(&self) {}
    /// False if another file has taken the place of this one.
    fn is_current(&self) -> bool {
        true
    }
    /// The file that is there now.
    fn reopen(&self) -> io::Result<Self> {
        Err(io::ErrorKind::Unsupported.into())
    }
    /// Put a new file with `content` in the place of this one, all or nothing.
    fn replace(&self, content: &[u8], sync: bool) -> io::Result<Self> {
        let _ = (content, sync);
        Err(io::ErrorKind::Unsupported.into())
    }
    /// Handles with the same key know about each other. `None`: there are no others.
    fn key(&self) -> io::Result<Option<FileKey>> {
        Ok(None)
    }
}

/// A frame file on disk.
#[derive(Debug)]
pub struct DiskFile {
    file: File,
    path: PathBuf,
    writable: bool,
}

impl DiskFile {
    pub fn open(path: impl AsRef<Path>, writable: bool) -> io::Result<Self> {
        let path = path.as_ref();
        // Opening a FIFO would wait for a writer.
        if !std::fs::metadata(path)?.is_file() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "not a regular file",
            ));
        }
        let file = File::options().read(true).write(writable).open(path)?;
        Ok(Self {
            file,
            // The working directory can change later.
            path: std::path::absolute(path)?,
            writable,
        })
    }

    #[cfg(not(any(unix, windows)))]
    fn seek_lock() -> std::sync::MutexGuard<'static, ()> {
        static SEEK: Mutex<()> = Mutex::new(());
        lock(&SEEK)
    }
}

impl Storage for DiskFile {
    #[cfg(unix)]
    fn read_at(&self, buf: &mut [u8], pos: u64) -> io::Result<()> {
        std::os::unix::fs::FileExt::read_exact_at(&self.file, buf, pos)
    }

    #[cfg(windows)]
    fn read_at(&self, mut buf: &mut [u8], mut pos: u64) -> io::Result<()> {
        while !buf.is_empty() {
            match std::os::windows::fs::FileExt::seek_read(&self.file, buf, pos) {
                Ok(0) => return Err(io::ErrorKind::UnexpectedEof.into()),
                Ok(done) => {
                    buf = &mut buf[done..];
                    pos += done as u64;
                }
                Err(err) if err.kind() == io::ErrorKind::Interrupted => {}
                Err(err) => return Err(err),
            }
        }
        Ok(())
    }

    #[cfg(not(any(unix, windows)))]
    fn read_at(&self, buf: &mut [u8], pos: u64) -> io::Result<()> {
        use std::io::{Read, Seek};
        let _seek = Self::seek_lock();
        (&self.file).seek(io::SeekFrom::Start(pos))?;
        (&self.file).read_exact(buf)
    }

    #[cfg(unix)]
    fn write_at(&self, buf: &[u8], pos: u64) -> io::Result<()> {
        std::os::unix::fs::FileExt::write_all_at(&self.file, buf, pos)
    }

    #[cfg(windows)]
    fn write_at(&self, mut buf: &[u8], mut pos: u64) -> io::Result<()> {
        while !buf.is_empty() {
            match std::os::windows::fs::FileExt::seek_write(&self.file, buf, pos) {
                Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
                Ok(done) => {
                    buf = &buf[done..];
                    pos += done as u64;
                }
                Err(err) if err.kind() == io::ErrorKind::Interrupted => {}
                Err(err) => return Err(err),
            }
        }
        Ok(())
    }

    #[cfg(not(any(unix, windows)))]
    fn write_at(&self, buf: &[u8], pos: u64) -> io::Result<()> {
        use std::io::Seek;
        let _seek = Self::seek_lock();
        (&self.file).seek(io::SeekFrom::Start(pos))?;
        (&self.file).write_all(buf)
    }

    fn size(&self) -> io::Result<u64> {
        Ok(self.file.metadata()?.len())
    }

    fn set_size(&self, size: u64) -> io::Result<()> {
        self.file.set_len(size)
    }

    fn sync(&self) -> io::Result<()> {
        self.file.sync_data()
    }

    /// Only on Unix. A lock of Windows would keep others from reading, too.
    fn lock(&self) -> io::Result<()> {
        if !cfg!(unix) {
            return Ok(());
        }
        let deadline = Instant::now() + LOCK_TIMEOUT;
        loop {
            match self.file.try_lock() {
                Ok(()) => return Ok(()),
                Err(std::fs::TryLockError::WouldBlock) if Instant::now() < deadline => {
                    std::thread::sleep(Duration::from_millis(1));
                }
                Err(std::fs::TryLockError::WouldBlock) => {
                    return Err(io::Error::new(
                        io::ErrorKind::TimedOut,
                        "another process keeps the frame file locked",
                    ));
                }
                // Some network file systems have no locks.
                Err(std::fs::TryLockError::Error(_)) => return Ok(()),
            }
        }
    }

    fn unlock(&self) {
        if cfg!(unix) {
            let _ = self.file.unlock();
        }
    }

    fn is_current(&self) -> bool {
        let (Ok(own), Ok(there)) = (self.file.metadata(), std::fs::metadata(&self.path)) else {
            return false;
        };
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            (own.dev(), own.ino()) == (there.dev(), there.ino())
        }
        #[cfg(not(unix))]
        {
            own.created().ok() == there.created().ok()
                && own.len() == there.len()
                && own.modified().ok() == there.modified().ok()
        }
    }

    fn reopen(&self) -> io::Result<Self> {
        Self::open(&self.path, self.writable)
    }

    fn replace(&self, content: &[u8], sync: bool) -> io::Result<Self> {
        let target = resolve_symlink(&self.path);
        let (staging, mut file) = ContiguousFrameStagingFile::create(&target)?;
        file.write_all(content)?;
        if sync {
            file.sync_all()?;
        }
        drop(file);
        staging.publish(&target)?;
        #[cfg(unix)]
        if sync {
            // The new name is on the disk only after this.
            if let Some(parent) = target.parent() {
                File::open(parent)?.sync_all()?;
            }
        }
        self.reopen()
    }

    fn key(&self) -> io::Result<Option<FileKey>> {
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            let metadata = self.file.metadata()?;
            Ok(Some(FileKey::Inode(metadata.dev(), metadata.ino())))
        }
        #[cfg(not(unix))]
        {
            let path = std::fs::canonicalize(&self.path).unwrap_or_else(|_| self.path.clone());
            Ok(Some(FileKey::Path(path)))
        }
    }
}

/// What all handles of a frame in this process have in common. Its lock is held while one
/// of them changes the frame, or reads which version is there.
#[derive(Debug, Default)]
pub(super) struct Shared {
    pub state: Mutex<Option<State>>,
}

impl Shared {
    /// For the frame that starts at `base` in `store`.
    pub fn of<S: Storage>(store: &S, base: u64) -> io::Result<Arc<Self>> {
        static FRAMES: Mutex<BTreeMap<(FileKey, u64), Weak<Shared>>> = Mutex::new(BTreeMap::new());
        let Some(key) = store.key()? else {
            return Ok(Arc::default());
        };
        let mut frames = lock(&FRAMES);
        if let Some(shared) = frames.get(&(key.clone(), base)).and_then(Weak::upgrade) {
            return Ok(shared);
        }
        frames.retain(|_, shared| shared.strong_count() > 0);
        let shared = Arc::default();
        frames.insert((key, base), Arc::downgrade(&shared));
        Ok(shared)
    }
}

/// Gives the lock of the file back when dropped.
pub(super) struct FileLock<S: Storage>(Arc<S>);

impl<S: Storage> FileLock<S> {
    pub fn new(store: &Arc<S>) -> io::Result<Self> {
        store.lock()?;
        Ok(Self(store.clone()))
    }
}

impl<S: Storage> Drop for FileLock<S> {
    fn drop(&mut self) {
        self.0.unlock();
    }
}
