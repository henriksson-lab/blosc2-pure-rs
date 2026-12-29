//! Where a frame is stored, and who else in this process uses it.

use super::version::Mark;
use super::{lock, State};
use crate::error::Error;
use crate::schunk::frame_lock::{FrameLock, FrameLockGuard, StdioParams, LOCK_FAILED};
use crate::schunk::locks::resolve_symlink;
use crate::schunk::storage::ContiguousFrameStagingFile;
use std::collections::BTreeMap;
use std::fs::File;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant, SystemTime};

/// How long to wait for another process that is changing the same file.
const LOCK_TIMEOUT: Duration = Duration::from_secs(10);
/// Files that are written with this distance have different times, see [`Storage::settled`].
pub(super) const CLOCK_STEP: Duration = Duration::from_millis(20);

/// Tells files apart.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum FileKey {
    /// Device and inode, or on Windows the numbers of the volume and the file.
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

    /// The lock of [`FrameLock`], if locking is on. It is taken before anything else.
    fn lock_frame(&self, exclusive: bool) -> io::Result<Option<FrameLockGuard>> {
        let _ = exclusive;
        Ok(None)
    }
    /// Keep other processes that ask for the lock from changing the file.
    fn lock(&self) -> io::Result<()> {
        Ok(())
    }
    fn unlock(&self) {}
    /// False if another file has taken the place of this one.
    fn is_current(&self) -> bool {
        true
    }
    /// When it was written last, if any change since then would show another time. Times are
    /// not exact, so this is only known for a file that was not written just now.
    fn settled(&self) -> Option<SystemTime> {
        None
    }
    /// The file that is there now.
    fn reopen(&self) -> io::Result<Self> {
        Err(io::ErrorKind::Unsupported.into())
    }
    /// Whether the file has other names, too, which show its changes.
    fn has_other_links(&self) -> io::Result<bool> {
        Ok(false)
    }
    /// Put a new file with `content` in the place of this one, all or nothing. An error
    /// means that the old one is still there.
    fn replace(&self, content: &[u8], sync: bool) -> io::Result<Replaced<Self>> {
        let _ = (content, sync);
        Err(io::ErrorKind::Unsupported.into())
    }
    /// Handles with the same key know about each other. `None`: there are no others.
    fn key(&self) -> io::Result<Option<FileKey>> {
        Ok(None)
    }
}

/// The outcome if a new file is in place.
#[derive(Debug)]
pub struct Replaced<S> {
    /// The new file. An error means that it cannot be opened.
    pub store: io::Result<S>,
    /// The old file could come back if the power fails.
    pub not_synced: Option<io::Error>,
}

/// A file that is only in memory yet.
pub(super) struct Content<'a>(pub &'a [u8]);

impl Storage for Content<'_> {
    fn read_at(&self, buf: &mut [u8], pos: u64) -> io::Result<()> {
        let start = usize::try_from(pos).ok();
        let part = start.and_then(|start| self.0.get(start..)?.get(..buf.len()));
        buf.copy_from_slice(part.ok_or(io::ErrorKind::UnexpectedEof)?);
        Ok(())
    }

    fn write_at(&self, _buf: &[u8], _pos: u64) -> io::Result<()> {
        Err(io::ErrorKind::Unsupported.into())
    }

    fn size(&self) -> io::Result<u64> {
        Ok(self.0.len() as u64)
    }

    fn set_size(&self, _size: u64) -> io::Result<()> {
        Err(io::ErrorKind::Unsupported.into())
    }

    fn sync(&self) -> io::Result<()> {
        Ok(())
    }
}

/// A frame file on disk.
#[derive(Debug)]
pub struct DiskFile {
    file: File,
    path: PathBuf,
    writable: bool,
    frame_lock: Option<Arc<FrameLock>>,
}

impl DiskFile {
    pub fn open(path: impl AsRef<Path>, writable: bool) -> io::Result<Self> {
        Self::open_with(path, writable, StdioParams::default())
    }

    pub fn open_with(
        path: impl AsRef<Path>,
        writable: bool,
        params: StdioParams,
    ) -> io::Result<Self> {
        let path = path.as_ref();
        let frame_lock = match params.is_locking() {
            true => Some(FrameLock::new(path, false)?),
            false => None,
        };
        Self::open_locked(path, writable, frame_lock)
    }

    pub(super) fn open_locked(
        path: &Path,
        writable: bool,
        frame_lock: Option<Arc<FrameLock>>,
    ) -> io::Result<Self> {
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
            frame_lock,
        })
    }

    pub(super) fn is_writable(&self) -> bool {
        self.writable
    }

    /// The file that is in this place now, for writing.
    pub(super) fn for_writing(&self) -> io::Result<Self> {
        Self::open_locked(&self.path, true, self.frame_lock.clone())
    }

    pub(super) fn metadata(&self) -> io::Result<std::fs::Metadata> {
        self.file.metadata()
    }

    #[cfg(not(any(unix, windows)))]
    fn seek_lock() -> std::sync::MutexGuard<'static, ()> {
        static SEEK: Mutex<()> = Mutex::new(());
        lock(&SEEK)
    }
}

#[cfg(unix)]
pub(in crate::schunk) fn read_file_at(file: &File, buf: &mut [u8], pos: u64) -> io::Result<()> {
    std::os::unix::fs::FileExt::read_exact_at(file, buf, pos)
}

#[cfg(windows)]
pub(in crate::schunk) fn read_file_at(
    file: &File,
    mut buf: &mut [u8],
    mut pos: u64,
) -> io::Result<()> {
    while !buf.is_empty() {
        match std::os::windows::fs::FileExt::seek_read(file, buf, pos) {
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
pub(in crate::schunk) fn read_file_at(file: &File, buf: &mut [u8], pos: u64) -> io::Result<()> {
    use std::io::{Read, Seek};
    let _seek = DiskFile::seek_lock();
    let mut file = file;
    file.seek(io::SeekFrom::Start(pos))?;
    file.read_exact(buf)
}

impl Storage for DiskFile {
    fn read_at(&self, buf: &mut [u8], pos: u64) -> io::Result<()> {
        read_file_at(&self.file, buf, pos)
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

    fn lock_frame(&self, exclusive: bool) -> io::Result<Option<FrameLockGuard>> {
        let Some(lock) = &self.frame_lock else {
            return Ok(None);
        };
        match exclusive {
            true => lock.exclusive().map(Some),
            false => lock.shared().map(Some),
        }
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
                Err(std::fs::TryLockError::Error(err))
                    if err.kind() == io::ErrorKind::Interrupted => {}
                // Some network file systems have no locks. Without locking nothing keeps two
                // processes from changing a frame at once there, as always in C.
                Err(std::fs::TryLockError::Error(_)) if self.frame_lock.is_none() => {
                    return Ok(());
                }
                Err(std::fs::TryLockError::Error(err)) => {
                    let what = format!("{LOCK_FAILED}: {err}");
                    return Err(io::Error::new(err.kind(), Error::Lock(what.into())));
                }
            }
        }
    }

    fn unlock(&self) {
        if cfg!(unix) {
            let _ = self.file.unlock();
        }
    }

    fn settled(&self) -> Option<SystemTime> {
        let modified = self.file.metadata().ok()?.modified().ok()?;
        let age = SystemTime::now().duration_since(modified).ok()?;
        // The clock of the kernel moves every 10 ms at least, that of Windows every 16 ms. Some
        // file systems, such as FAT, only keep whole seconds, or every other one.
        let since_epoch = modified.duration_since(SystemTime::UNIX_EPOCH).ok()?;
        let step = match since_epoch.subsec_nanos() {
            0 => Duration::from_secs(2),
            _ => CLOCK_STEP,
        };
        (age > step).then_some(modified)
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
            #[cfg(windows)]
            if let (Some(own), Ok(there)) = (
                crate::schunk::locks::windows_file_id(&self.file),
                File::open(&self.path),
            ) {
                if crate::schunk::locks::windows_file_id(&there) != Some(own) {
                    return false;
                }
            }
            own.created().ok() == there.created().ok()
                && own.len() == there.len()
                && own.modified().ok() == there.modified().ok()
        }
    }

    fn reopen(&self) -> io::Result<Self> {
        // Somebody may hold the lock through this handle.
        Self::open_locked(&self.path, self.writable, self.frame_lock.clone())
    }

    fn has_other_links(&self) -> io::Result<bool> {
        #[cfg(unix)]
        return Ok(std::os::unix::fs::MetadataExt::nlink(&self.file.metadata()?) > 1);
        #[cfg(not(unix))]
        Ok(false)
    }

    /// Permissions stay, and the owner and group if this user may set them. Extended
    /// attributes and access control lists get lost.
    fn replace(&self, content: &[u8], sync: bool) -> io::Result<Replaced<Self>> {
        let target = resolve_symlink(&self.path);
        let (staging, mut file) = ContiguousFrameStagingFile::create(&target)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::{fchown, MetadataExt};
            let (old, new) = (self.file.metadata()?, file.metadata()?);
            if (old.uid(), old.gid()) != (new.uid(), new.gid()) {
                let is_same = fchown(&file, Some(old.uid()), Some(old.gid())).is_ok()
                    || fchown(&file, None, Some(old.gid())).is_ok();
                if is_same {
                    // Changing the owner can take permissions away.
                    let _ = file.set_permissions(old.permissions());
                }
            }
        }
        file.write_all(content)?;
        if sync {
            file.sync_all()?;
        }
        // Opened before it gets its name, since somebody can replace it again at once.
        // Other systems may not rename open files.
        #[cfg(unix)]
        let opened = Some(Self {
            file: File::options()
                .read(true)
                .write(self.writable)
                .open(staging.path())?,
            path: self.path.clone(),
            writable: self.writable,
            frame_lock: self.frame_lock.clone(),
        });
        #[cfg(not(unix))]
        let opened = None;
        drop(file);
        staging.publish(&target)?;
        #[allow(unused_mut)]
        let mut not_synced = None;
        #[cfg(unix)]
        if sync {
            // The new name is on the disk only after this.
            if let Some(parent) = target.parent() {
                let synced = File::open(parent).and_then(|parent| parent.sync_all());
                not_synced = synced.err();
            }
        }
        Ok(Replaced {
            store: opened.map_or_else(|| self.reopen(), Ok),
            not_synced,
        })
    }

    fn key(&self) -> io::Result<Option<FileKey>> {
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            let metadata = self.file.metadata()?;
            Ok(Some(FileKey::Inode(metadata.dev(), metadata.ino())))
        }
        #[cfg(windows)]
        if let Some((volume, number)) = crate::schunk::locks::windows_file_id(&self.file) {
            return Ok(Some(FileKey::Inode(volume, number)));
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
    /// Where to find the versions that this process knows to be in the file: the present
    /// one, and during a switch also the next one. If there is another one, somebody else
    /// changed the frame. Reading must not wait for `state`, which a long edit locks.
    marks: Mutex<Vec<Mark>>,
    /// What [`FrameLockGuard::seq`] was when `state` was last known to be in the file. With
    /// another number somebody else may have changed the frame, even if all bytes that we
    /// compare are the same again.
    seq: Mutex<Option<u64>>,
    /// Nobody else can use the frame.
    is_alone: bool,
}

impl Shared {
    /// For the frame that starts at `base` in `store`.
    pub fn of<S: Storage>(store: &S, base: u64) -> io::Result<Arc<Self>> {
        static FRAMES: Mutex<BTreeMap<(FileKey, u64), Weak<Shared>>> = Mutex::new(BTreeMap::new());
        let Some(key) = store.key()? else {
            return Ok(Arc::new(Self {
                is_alone: true,
                ..Self::default()
            }));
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

    pub fn is_alone(&self) -> bool {
        self.is_alone
    }

    /// Whether nobody else can have changed the frame since the last look at it, going by the
    /// lock. Without one this is true, and only the bytes tell.
    pub fn is_current(&self, guard: Option<&FrameLockGuard>) -> bool {
        let seq = *lock(&self.seq);
        guard.is_none_or(|guard| seq.is_some_and(|seq| guard.is_current(seq)))
    }

    /// Call this after a look at the frame that was under `guard`.
    pub fn has_looked(&self, guard: Option<&FrameLockGuard>) {
        if let Some(guard) = guard {
            *lock(&self.seq) = Some(guard.seq());
        }
    }

    /// This frame was just written in place of the one of `old`, under its lock.
    pub fn go_on_from(&self, old: &Self) {
        let seq = *lock(&old.seq);
        *lock(&self.seq) = seq;
    }

    pub fn set_marks(&self, marks: Vec<Mark>) {
        *lock(&self.marks) = marks;
    }

    /// Whether the file has a version that this process knows, so that nobody else can have
    /// used the space of the chunks in it, or of those that a [`super::Snapshot`] holds.
    pub fn has_known_version<S: Storage>(&self, store: &S, base: u64) -> bool {
        let marks = lock(&self.marks).clone();
        let read = |buf: &mut [u8], pos| store.read_at(buf, pos);
        marks.iter().any(|mark| mark.is_in(read, base))
    }
}

/// Gives the lock of the file back when dropped.
pub(in crate::schunk) struct FileLock<S: Storage>(Arc<S>);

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
