//! Identity, locks, and names of frame files and directories.

use super::*;
use crate::per_process::PerProcess;

/// When a file or directory was created, if that is known. Other processes can replace
/// it by a new one that gets its inode. Changing it in place, renaming it and changing
/// its permissions keep this time.
#[derive(Clone, Copy, Debug)]
pub(super) struct CreationTime(pub(super) Option<std::time::SystemTime>);

impl CreationTime {
    /// On Linux this is a part of `metadata` that needs no other system call.
    pub(super) fn of(metadata: &std::fs::Metadata) -> Self {
        // Elsewhere it may be the time of the last change, or be kept for a new file
        // of the same name.
        let is_reliable = cfg!(any(
            target_os = "linux",
            target_os = "android",
            target_os = "freebsd",
            target_vendor = "apple"
        ));
        Self(metadata.created().ok().filter(|_| is_reliable))
    }
}

/// Unknown times are equal to all others.
impl PartialEq for CreationTime {
    fn eq(&self, other: &Self) -> bool {
        match (self.0, other.0) {
            (Some(a), Some(b)) => a == b,
            _ => true,
        }
    }
}

/// Tells a frame file apart from other files and from later versions of it.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) struct FileIdentity {
    /// Device and inode, where there are such things.
    file: (u64, u64),
    created: CreationTime,
    pub(super) len: u64,
    modified: std::time::SystemTime,
    /// Writing in place would change what the other links show, too.
    pub(super) has_other_links: bool,
    /// Value in [`FRAME_FILE_WRITES`]. A new file can get the inode of a replaced
    /// one, and the time of files written shortly after each other is the same.
    writes: usize,
}

/// Counts what this process writes to frame files, by inode. Files that share a
/// counter only cause frames to be written as a whole more often.
static FRAME_FILE_WRITES: [AtomicUsize; 1 << 16] = [const { AtomicUsize::new(0) }; 1 << 16];

impl FileIdentity {
    pub(super) fn of(metadata: &std::fs::Metadata) -> Option<Self> {
        #[cfg(unix)]
        let has_other_links = std::os::unix::fs::MetadataExt::nlink(metadata) > 1;
        #[cfg(not(unix))]
        let has_other_links = false;
        let file = inode_of(metadata);
        Some(Self {
            file,
            created: CreationTime::of(metadata),
            len: metadata.len(),
            modified: metadata.modified().ok()?,
            has_other_links,
            writes: Self::writes_to(file.1).load(Ordering::SeqCst),
        })
    }

    /// Identity of a file that was just written, which outdates all earlier ones.
    pub(super) fn of_written(metadata: &std::fs::Metadata) -> Option<Self> {
        let identity = Self::of(metadata)?;
        let writes = Self::writes_to(identity.file.1).fetch_add(1, Ordering::SeqCst) + 1;
        Some(Self {
            // A link that was made meanwhile has to be noticed later.
            has_other_links: false,
            writes,
            ..identity
        })
    }

    /// Whether the file at `path` is still this one, with the same content. Writes that
    /// may have been to another file do not count.
    pub(super) fn is_at(&self, path: &Path) -> bool {
        let now = std::fs::metadata(path).ok().and_then(|m| Self::of(&m));
        now.is_some_and(|now| now.is_same_file(self))
    }

    /// [`Self::is_at`] for a file that was looked at already.
    pub(super) fn is_same_file(&self, other: &Self) -> bool {
        self.file == other.file
            && self.created == other.created
            && self.len == other.len
            && self.modified == other.modified
    }

    pub(super) fn modified(&self) -> std::time::SystemTime {
        self.modified
    }

    fn writes_to(inode: u64) -> &'static AtomicUsize {
        // File systems number files in groups, so many inodes only differ by a power of 2.
        let scattered = inode.wrapping_mul(0x9E37_79B9_7F4A_7C15);
        &FRAME_FILE_WRITES[(scattered >> 48) as usize]
    }
}

/// Files and directories that a [`LazySchunk`] was opened from, by [`frame_key`].
static WATCHED_FRAMES: PerProcess<Mutex<std::collections::BTreeMap<(u64, u64), Weak<FrameWatch>>>> =
    PerProcess::new(Mutex::default);

/// Shared by all [`LazySchunk`]s of one file or directory.
#[derive(Debug)]
struct FrameWatch {
    file: (u64, u64),
    /// Set once a new file has got the inode, so that it is another frame.
    is_gone: AtomicBool,
}

impl Drop for FrameWatch {
    fn drop(&mut self) {
        let mut watched = lock_recovering(WATCHED_FRAMES.get());
        if watched
            .get(&self.file)
            .is_some_and(|watch| watch.strong_count() == 0)
        {
            watched.remove(&self.file);
        }
    }
}

/// Tells whether a frame is still in the place where it was. Changing it in place
/// keeps the contiguous file or the sparse directory. For a file, [`frame_file::VersionPin`] takes
/// care of the chunks then. A directory can lose chunk files, but never gets one with a chunk ID
/// that was used before, see [`frame::change_sframe`]. Everything else that this crate
/// does puts a new file or directory there.
#[derive(Clone, Debug)]
pub(super) struct FrameVersion {
    watch: Arc<FrameWatch>,
    /// Not in `watch`, which does not notice when another process reuses the inode.
    pub(super) created: CreationTime,
    /// Without inodes any change counts, appended chunks as well.
    #[cfg(not(unix))]
    identity: Option<FileIdentity>,
}

impl FrameVersion {
    /// `metadata` of the contiguous file or sparse directory, while it cannot be
    /// replaced or is held open.
    pub(super) fn of(metadata: &std::fs::Metadata, path: &Path) -> Self {
        let file = frame_key(metadata, path);
        let mut watched = lock_recovering(WATCHED_FRAMES.get());
        let watch = watched.get(&file).and_then(Weak::upgrade);
        let watch = watch.unwrap_or_else(|| {
            let is_gone = AtomicBool::new(false);
            let watch = Arc::new(FrameWatch { file, is_gone });
            watched.insert(file, Arc::downgrade(&watch));
            watch
        });
        Self {
            watch,
            created: CreationTime::of(metadata),
            #[cfg(not(unix))]
            identity: FileIdentity::of(metadata),
        }
    }

    pub(super) fn check(&self, metadata: &std::fs::Metadata) -> Result<(), Error> {
        // Without inodes these are zeros.
        let inode = inode_of(metadata);
        let is_same = (cfg!(not(unix)) || inode == self.watch.file)
            && CreationTime::of(metadata) == self.created
            && !self.watch.is_gone.load(Ordering::SeqCst);
        #[cfg(not(unix))]
        let is_same = is_same
            && FileIdentity::of(metadata).map(|new| (new.len, new.modified))
                == self.identity.map(|old| (old.len, old.modified));
        match is_same {
            true => Ok(()),
            false => Err(FRAME_REWRITTEN),
        }
    }

    /// Note that a new file or directory is about to be put at `path`. If it has the
    /// inode of a watched one, that one does not exist any more. Without inodes, the one
    /// at `path` does not: its time and size alone could be those of the new one.
    pub(super) fn publish(metadata: &std::fs::Metadata, path: &Path) {
        let file = frame_key(metadata, path);
        let watch = lock_recovering(WATCHED_FRAMES.get()).remove(&file);
        if let Some(watch) = watch.and_then(|watch| watch.upgrade()) {
            watch.is_gone.store(true, Ordering::SeqCst);
        }
    }
}

pub(super) const FRAME_REWRITTEN: Error =
    Error::Changed("The frame was rewritten after it was opened, open it again");

/// Device and inode, or a hash of the path where there are no such things.
pub(super) fn frame_key(metadata: &std::fs::Metadata, path: &Path) -> (u64, u64) {
    match cfg!(unix) {
        true => inode_of(metadata),
        false => (0, path_hash(path)),
    }
}

/// Device and inode, or zeros where there are no such things.
pub(super) fn inode_of(metadata: &std::fs::Metadata) -> (u64, u64) {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        (metadata.dev(), metadata.ino())
    }
    #[cfg(not(unix))]
    {
        let _ = metadata;
        (0, 0)
    }
}

/// Numbers of the volume and the file, which no other file has while this one is open.
#[cfg(windows)]
pub(super) fn windows_file_id(file: &std::fs::File) -> Option<(u64, u64)> {
    use std::os::windows::io::{AsRawHandle, RawHandle};

    /// `BY_HANDLE_FILE_INFORMATION`
    #[repr(C)]
    #[derive(Default)]
    struct Information {
        attributes: u32,
        times: [u32; 6],
        volume: u32,
        size: [u32; 2],
        links: u32,
        index_high: u32,
        index_low: u32,
    }

    #[link(name = "kernel32")]
    extern "system" {
        fn GetFileInformationByHandle(file: RawHandle, information: *mut Information) -> i32;
    }

    let mut found = Information::default();
    // SAFETY: the handle is open, and `found` has the layout that the call fills.
    let is_ok = unsafe { GetFileInformationByHandle(file.as_raw_handle(), &mut found) } != 0;
    let number = u64::from(found.index_high) << 32 | u64::from(found.index_low);
    // Some file systems have no such numbers.
    (is_ok && number != 0 && number != u64::MAX).then_some((u64::from(found.volume), number))
}

/// Tells which file `path` is, where that can be known.
pub(super) fn file_id_at(path: &Path) -> std::io::Result<Option<(u64, u64)>> {
    #[cfg(windows)]
    return std::fs::File::open(path).map(|file| windows_file_id(&file));
    #[cfg(not(windows))]
    std::fs::metadata(path).map(|metadata| cfg!(unix).then(|| inode_of(&metadata)))
}

/// [`file_id_at`] for an open file.
pub(super) fn file_id(file: &std::fs::File) -> std::io::Result<Option<(u64, u64)>> {
    #[cfg(windows)]
    return Ok(windows_file_id(file));
    #[cfg(not(windows))]
    file.metadata()
        .map(|metadata| cfg!(unix).then(|| inode_of(&metadata)))
}

/// How long to wait while another process changes the same sparse frame. This includes
/// the time that other threads of this process wait for it.
pub(super) const SFRAME_LOCK_TIMEOUT: Duration =
    Duration::from_secs(if cfg!(test) { 1 } else { 10 });

/// A brief change by another process does not give an error, even if other threads took
/// all of that time.
const SFRAME_LOCK_MIN_TIMEOUT: Duration = Duration::from_millis(100);
pub(super) const FRAME_LOCKED: Error =
    Error::Lock(Cow::Borrowed("Another process keeps the frame locked"));
pub(super) const FRAME_CHANGED: Error =
    Error::Changed("Somebody else changed the frame; `refresh` goes on with its present version");
pub(super) const TOO_LARGE: Error = Error::CannotWrite(
    "This change needs a new file for the whole frame, which is too large for that",
);
pub(super) const HAS_LINKS: Error = Error::CannotWrite(
    "This change needs a new file for the frame, but the file has other hard links",
);
pub(super) const READ_ONLY: Error = Error::CannotWrite("No permission to change the frame");
pub(super) const NO_ROOM: Error = Error::CannotWrite(
    "Other data follow the frame in the file, and leave no room for this change",
);

/// Number of locks of each kind below.
const LOCKS: usize = 64;

/// Locks for contiguous frame files, chosen by inode. Whoever changes a file in
/// place writes; whoever reads its metadata, or a whole frame, reads. Replacing
/// a file needs none of these, since the old one stays as it is.
static FRAME_FILE_LOCKS: PerProcess<[RwLock<()>; LOCKS]> =
    PerProcess::new(|| [const { RwLock::new(()) }; LOCKS]);

/// Locks for changing a contiguous frame file while keeping what else is in it,
/// in place or by replacing it. They are taken before [`FRAME_FILE_LOCKS`].
static FRAME_FILE_WRITERS: PerProcess<[Mutex<()>; LOCKS]> =
    PerProcess::new(|| [const { Mutex::new(()) }; LOCKS]);

/// Index of the locks of a file.
fn frame_file_slot(file: &std::fs::File) -> usize {
    let identity = file.metadata().ok().and_then(|m| FileIdentity::of(&m));
    let inode = identity.map_or(0, |identity| identity.file.1);
    (inode % LOCKS as u64) as usize
}

/// Fail unless `metadata` is that of a regular file. Opening a FIFO waits for a writer,
/// maybe forever, and no frame can be read from other special files either, since
/// their size is not known.
fn check_is_regular_file(metadata: &std::fs::Metadata) -> std::io::Result<()> {
    match metadata.is_file() {
        true => Ok(()),
        false => Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "not a regular file",
        )),
    }
}

/// Open a file of a frame for reading, see [`check_is_regular_file`].
pub(super) fn open_frame_file(path: &Path) -> std::io::Result<std::fs::File> {
    check_is_regular_file(&std::fs::metadata(path)?)?;
    std::fs::File::open(path)
}

/// Open the frame file at `path` for a change that keeps what else is in it, and
/// keep other threads from making one until the guard is dropped.
///
/// The file may be replaced while this waits for the lock. A change to the old
/// one would be lost, so then the new one is opened.
pub(super) fn open_frame_file_for_change(
    path: &Path,
    options: &std::fs::OpenOptions,
) -> std::io::Result<(std::fs::File, MutexGuard<'static, ()>)> {
    for _ in 0..1000 {
        // It may not exist yet.
        if let Ok(metadata) = std::fs::metadata(path) {
            check_is_regular_file(&metadata)?;
        }
        let file = options.open(path)?;
        let guard = lock_recovering(&FRAME_FILE_WRITERS.get()[frame_file_slot(&file)]);
        let opened = file_id(&file)?;
        if file_id_at(path).is_ok_and(|now| now == opened) {
            return Ok((file, guard));
        }
    }
    Err(std::io::Error::other("frame file keeps being replaced"))
}

/// Keep others from reading `file` while it is changed in place.
pub(super) fn lock_frame_for_writing(file: &std::fs::File) -> RwLockWriteGuard<'static, ()> {
    FRAME_FILE_LOCKS.get()[frame_file_slot(file)]
        .write()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Keep `file` from being changed in place by another thread.
pub(super) fn lock_frame_for_reading(file: &std::fs::File) -> RwLockReadGuard<'static, ()> {
    FRAME_FILE_LOCKS.get()[frame_file_slot(file)]
        .read()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Locks for sparse frame directories, chosen by path since replacing one takes two
/// renames. Whoever replaces or adds files writes; whoever reads files, reads. No
/// codec, filter or other callback may run meanwhile.
static SFRAME_LOCKS: PerProcess<[RwLock<()>; LOCKS]> =
    PerProcess::new(|| [const { RwLock::new(()) }; LOCKS]);

/// Locks for whole changes of sparse frames, from reading what else is in the index
/// file on. They are taken before [`SFRAME_LOCKS`].
static SFRAME_WRITERS: PerProcess<[Mutex<()>; LOCKS]> =
    PerProcess::new(|| [const { Mutex::new(()) }; LOCKS]);

/// Index of the locks of a sparse frame directory. It is the same for all paths to
/// it, also while the directory is being replaced and does not exist.
pub(super) fn sframe_slot(dir: &Path) -> usize {
    (path_hash(dir) % LOCKS as u64) as usize
}

/// The same for all paths to a file or directory, whether it exists or not.
fn path_hash(path: &Path) -> u64 {
    use std::hash::{DefaultHasher, Hash, Hasher};
    let dir = resolve_sframe_dir(path);
    let resolved = match (dir.parent(), dir.file_name()) {
        (Some(parent), Some(name)) => {
            let parent = match parent.as_os_str().is_empty() {
                true => Path::new("."),
                false => parent,
            };
            std::fs::canonicalize(parent).map(|parent| parent.join(name))
        }
        _ => std::fs::canonicalize(&dir),
    };
    let mut hasher = DefaultHasher::new();
    resolved.unwrap_or(dir).hash(&mut hasher);
    hasher.finish()
}

/// Keep the files of a sparse frame from being changed by another thread.
pub(super) fn lock_sframe_for_reading(slot: usize) -> RwLockReadGuard<'static, ()> {
    SFRAME_LOCKS.get()[slot]
        .read()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Keep others from using the files of a sparse frame while they are changed.
pub(super) fn lock_sframe_for_writing(slot: usize) -> RwLockWriteGuard<'static, ()> {
    SFRAME_LOCKS.get()[slot]
        .write()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Whether `path` is a directory, even if it is just being replaced.
pub(super) fn is_frame_dir(path: &Path) -> bool {
    let is_dir = || std::fs::metadata(path).map(|metadata| metadata.is_dir());
    // It may be replaced once more just after waiting for it.
    for _ in 0..SFRAME_DIR_TRIES {
        let found = is_dir().or_else(|_| {
            let _lock = lock_sframe_for_reading(sframe_slot(path));
            is_dir()
        });
        match found {
            Ok(is_dir) => return is_dir,
            Err(err) if wait_for_sframe_dir(path, &err) => {}
            Err(_) => return false,
        }
    }
    is_dir().unwrap_or(false)
}

/// How often [`is_frame_dir`] waits for a directory that is there again and then not.
const SFRAME_DIR_TRIES: usize = 10;

/// How long to wait for a sparse frame directory that another process is replacing.
const SFRAME_REPLACE_WAIT: Duration = Duration::from_millis(200);

/// Whether the directory at `path`, which gave `err`, is missing only because another
/// process is replacing it: then its old version is next to it. A crash can leave that
/// one there too.
pub(super) fn is_sframe_being_replaced(path: &Path, err: &std::io::Error) -> bool {
    if err.kind() != std::io::ErrorKind::NotFound {
        return false;
    }
    let path = resolve_sframe_dir(path);
    let has_backup = |attempt| {
        #[cfg(test)]
        SFRAME_BACKUP_LOOKUPS.set(SFRAME_BACKUP_LOOKUPS.get() + 1);
        let backup = sframe_backup_path(&path, attempt);
        backup.join("chunks.b2frame").exists()
    };
    // Without the old version, the new one may have been put in place just now, and
    // even be replaced already.
    (0..SFRAME_BACKUP_LOOKUP_NAMES).any(has_backup) || path.exists() || has_backup(0)
}

/// How many names of old versions are looked for. Writers take the first free one, so
/// they only use another one if all of these are taken.
pub(super) const SFRAME_BACKUP_LOOKUP_NAMES: u32 = 8;

/// Where the old version of the sparse frame directory `target` is kept while it is
/// being replaced. The names are the same in all processes, so that finding one takes
/// no listing of the directory around it, which may hold very many files.
pub(super) fn sframe_backup_path(target: &Path, attempt: u32) -> PathBuf {
    target.with_file_name(hidden_name(target, "sframe", &format!("old.{attempt}")))
}

/// Wait a moment for a directory that [`is_sframe_being_replaced`]. Returns whether
/// there is something at `path` now. The caller must not hold any lock.
pub(super) fn wait_for_sframe_dir(path: &Path, err: &std::io::Error) -> bool {
    if !is_sframe_being_replaced(path, err) {
        return false;
    }
    let start = Instant::now();
    while !path.exists() {
        if start.elapsed() > SFRAME_REPLACE_WAIT {
            return false;
        }
        std::thread::sleep(Duration::from_millis(1));
    }
    true
}

#[cfg(test)]
thread_local! {
    /// Counts how often this thread looked for the old version of a sparse frame.
    pub(super) static SFRAME_BACKUP_LOOKUPS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// Acts like a file system that does not rename directories with open files.
    pub(super) static REFUSE_LOCKED_MOVES: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// Acts like Windows if another process has a file open in the directory.
    pub(super) static REFUSE_MOVES: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// Called after each step of [`frame::publish_sframe_change`], and of replacing a
    /// sparse frame, on this thread.
    pub(super) static AFTER_SFRAME_STEP: std::cell::RefCell<Option<Box<dyn FnMut(&str)>>> =
        const { std::cell::RefCell::new(None) };
    /// Called before this thread opens a chunk file of a sparse frame.
    pub(super) static BEFORE_SFRAME_CHUNK: std::cell::RefCell<Option<Box<dyn FnMut()>>> =
        const { std::cell::RefCell::new(None) };
}

/// Wait until no other thread changes the sparse frame. Returns also how long another
/// process may be waited for after that.
pub(super) fn lock_sframe_writers(slot: usize) -> (MutexGuard<'static, ()>, Duration) {
    let start = Instant::now();
    let guard = lock_recovering(&SFRAME_WRITERS.get()[slot]);
    let waited = TURN_WAIT.get() + start.elapsed();
    let left = SFRAME_LOCK_TIMEOUT.saturating_sub(waited);
    (guard, left.max(SFRAME_LOCK_MIN_TIMEOUT))
}

/// Tell a test that `step` of a change of a sparse frame is done.
pub(super) fn after_sframe_step(step: &str) {
    #[cfg(test)]
    AFTER_SFRAME_STEP.with_borrow_mut(|hook| hook.as_mut().map(|hook| hook(step)));
    let _ = step;
}

/// Open a chunk file of a sparse frame, and return its length too. Another process may
/// have replaced the directory.
pub(super) fn open_sframe_chunk(path: &Path) -> std::io::Result<(std::fs::File, u64)> {
    #[cfg(test)]
    BEFORE_SFRAME_CHUNK.with_borrow_mut(|hook| hook.as_mut().map(|hook| hook()));
    let metadata = std::fs::metadata(path)?;
    check_is_regular_file(&metadata)?;
    Ok((std::fs::File::open(path)?, metadata.len()))
}

/// Follow a symbolic link so that replacing its target keeps the link itself.
pub(super) fn resolve_symlink(path: &Path) -> PathBuf {
    // A trailing slash would hide the link and make renaming it fail.
    let path = path.components().as_path();
    match std::fs::symlink_metadata(path) {
        Ok(metadata) if metadata.file_type().is_symlink() => {
            std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf())
        }
        _ => path.to_path_buf(),
    }
}

/// Follow symbolic links like [`resolve_symlink`], even if the directory at the end
/// does not exist because it is just being replaced.
pub(super) fn resolve_sframe_dir(path: &Path) -> PathBuf {
    // A trailing slash would hide a link.
    let mut path = path.components().as_path().to_path_buf();
    for _ in 0..40 {
        let Ok(target) = std::fs::read_link(&path) else {
            break;
        };
        let target = target.components().as_path();
        path = path.with_file_name("").join(target);
    }
    path
}

/// Hidden name next to `target` for a file or directory that replaces it.
///
/// Long names are cut, since the suffix must still fit the usual limit of 255
/// bytes. Callers skip names that are taken, so cut names cannot clash.
pub(super) fn staging_name(target: &Path, fallback: &str, kind: &str, attempt: u32) -> String {
    let pid = std::process::id();
    hidden_name(target, fallback, &format!("{kind}.{pid}.{attempt}"))
}

/// The start of the name of `target` as a hidden name with `suffix`.
fn hidden_name(target: &Path, fallback: &str, suffix: &str) -> String {
    let name = target
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or(fallback);
    let mut len = name.len().min(200);
    while !name.is_char_boundary(len) {
        len -= 1;
    }
    format!(".{}.{suffix}", &name[..len])
}

/// Path of one chunk file inside a sparse frame directory.
pub(super) fn sframe_chunk_path(dir: &Path, chunk_id: u32) -> PathBuf {
    dir.join(format!("{chunk_id:08X}.chunk"))
}

pub(super) fn sframe_chunk_path_for_id(dir: &Path, chunk_id: u64) -> Result<PathBuf, Error> {
    let chunk_id = u32::try_from(chunk_id)
        .map_err(|_| Error::Frame("sparse chunk ID exceeds filename space"))?;
    Ok(sframe_chunk_path(dir, chunk_id))
}
