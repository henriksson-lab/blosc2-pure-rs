//! The file locks that C-Blosc2 uses since 3.2.0 (`BLOSC_LOCKING`).
//!
//! A frame `x.b2frame` has the lock file `x.b2frame.b2lock` next to it, a sparse directory
//! has `.b2lock` inside. Reading takes a shared lock on it, and changing an exclusive one:
//! `flock` of the file on Unix, `LockFileEx` of its first byte on Windows. Bytes 8 to 15 hold
//! a number that everybody adds 1 to who gets the exclusive lock. So a handle knows whether
//! somebody else may have changed the frame since it last looked.
//!
//! As in C:
//!
//! - Locking is off, unless [`StdioParams::locking`] or the environment variable
//!   `BLOSC_LOCKING` turns it on. It only protects from handles that use it as well.
//! - A lock is waited for without a limit. The system frees it when a process ends or is
//!   killed; the lock file stays, and is no sign of a lock.
//! - If the lock file cannot be opened or locked, the operation fails. On Linux, NFS turns
//!   `flock` into a lock of the server, which may work, but C does not support it.
//! - The name of the lock file comes from the path as it was given. Two processes that use
//!   different links to a file do not lock each other out.
//! - Each handle opens the lock file by itself, so handles in one process lock each other
//!   out, too. `flock` belongs to an open file: closing another handle does not free it, as
//!   it would with `fcntl`.
//!
//! Different from C:
//!
//! - A lock file that was removed or replaced while it was waited for is opened again.
//! - Who may only read the lock file can still get a shared lock.
//! - Where a thread would wait for itself, there is an error: if it changes a frame through
//!   one handle while it holds a lock through another one, or while it reads.
//!
//! The order is always: this lock, then locks inside of the process, then the lock of the
//! frame file or index file, which protects writers of this crate from each other even if
//! locking is off.
//!
//! Two threads or processes that lock two frames in opposite order wait for each other forever,
//! as in C. Take the locks of several frames always in the same order, for example of their
//! paths.
//!
//! A forked process has none of the locks of its parent. Guards that it inherits do nothing
//! there. (In C, a child that unlocks frees the lock of the parent.)
//!
//! WebAssembly has no file locks, so locking is always off there.

use super::locks::wait_for_sframe_dir;
use std::fs::File;
use std::io::{self, ErrorKind, Read, Seek};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::thread::ThreadId;
use std::time::Duration;

/// Name of the lock file in a sparse directory, and what is added to the name of a file.
pub(crate) const SUFFIX: &str = ".b2lock";
/// Errors about locks start with this.
pub(super) const LOCK_FAILED: &str = "Cannot lock the frame";
/// Where the number is in the lock file, behind the byte that is locked on Windows.
#[cfg(any(unix, windows))]
const SEQ_OFFSET: u64 = 8;

/// Parameters for frames in files, `blosc2_stdio_params` in C.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct StdioParams {
    /// Lock the frame against other processes and handles, see [`FrameLock`]. The
    /// environment variable `BLOSC_LOCKING` turns this on for all frames that are opened,
    /// unless it is empty or `0`.
    pub locking: bool,
}

impl StdioParams {
    /// Whether frames that are opened now are locked.
    pub fn is_locking(self) -> bool {
        cfg!(any(unix, windows))
            && (self.locking
                || std::env::var_os("BLOSC_LOCKING").is_some_and(|v| !v.is_empty() && v != "0"))
    }
}

/// The lock of one handle of a frame. Threads that share the handle share the lock: they can
/// read at the same time, and everything done through the handle while it has the exclusive
/// lock is covered by it.
///
/// Use this to do several things without others in between:
///
/// ```no_run
/// use blosc2_pure_rs::schunk::{Schunk, StdioParams};
///
/// let mut schunk = Schunk::open_with("data.b2frame", 0, StdioParams { locking: true })?;
/// let guard = schunk.lock()?;
/// schunk.refresh()?;
/// let nchunks = schunk.nchunks();
/// schunk.insert_buffer(nchunks / 2, &[1, 2, 3])?;
/// drop(guard);
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
#[derive(Debug)]
pub struct FrameLock {
    frame: PathBuf,
    is_sparse: bool,
    /// The lock file.
    path: PathBuf,
    state: Mutex<State>,
    is_free: Condvar,
}

#[derive(Debug, Default)]
struct State {
    /// Open from the first use on.
    file: Option<File>,
    is_writable: bool,
    /// Some thread waits for the system.
    is_waiting: bool,
    is_exclusive: bool,
    /// Threads that use the lock, once for each time.
    holders: Vec<ThreadId>,
    before: u64,
    seq: u64,
    /// Whose state this is, see [`State::after_fork`].
    process: u32,
}

impl State {
    /// A forked process shares the open lock file with its parent, and so the lock: using the
    /// file there would change or free what the parent has. Closing it does not.
    fn after_fork(&mut self) {
        let process = process_id();
        if self.process != process {
            *self = Self {
                process,
                ..Self::default()
            };
        }
    }
}

/// 0 where there are no processes.
fn process_id() -> u32 {
    #[cfg(any(unix, windows))]
    return std::process::id();
    #[cfg(not(any(unix, windows)))]
    0
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn failed(kind: ErrorKind, path: &Path, what: impl std::fmt::Display) -> io::Error {
    io::Error::new(
        kind,
        format!("{LOCK_FAILED} with {}: {what}", path.display()),
    )
}

/// A lock held in this process, to notice threads that would wait for themselves.
struct Held {
    file: (u64, u64),
    /// Else it may still wait for the system.
    has_it: bool,
    /// To be done just before the lock is given back, see [`before_release`].
    left: Vec<Box<dyn FnOnce() + Send>>,
    thread: ThreadId,
    is_exclusive: bool,
    /// Address of the [`FrameLock`].
    lock: usize,
    process: u32,
}

static HELD: Mutex<Vec<Held>> = Mutex::new(Vec::new());

impl FrameLock {
    /// The lock for a frame file, or for a sparse directory. This opens nothing yet.
    pub fn new(frame: impl AsRef<Path>, is_sparse: bool) -> io::Result<Arc<Self>> {
        // The working directory can change later.
        let frame = std::path::absolute(frame.as_ref())?;
        Ok(Arc::new(Self {
            path: sidecar_path(&frame, is_sparse),
            frame,
            is_sparse,
            state: Mutex::default(),
            is_free: Condvar::new(),
        }))
    }

    /// The lock file.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Whether some thread has this lock right now.
    pub(super) fn is_held(&self) -> bool {
        let state = lock(&self.state);
        state.process == process_id() && !state.holders.is_empty()
    }

    /// Keep others from changing the frame. Waits until nobody does.
    pub fn shared(self: &Arc<Self>) -> io::Result<FrameLockGuard> {
        self.guard(false)
    }

    /// Keep others from using the frame at all. Waits until nobody does. Readers do not queue
    /// behind this, as in C, so many of them can keep a writer waiting.
    pub fn exclusive(self: &Arc<Self>) -> io::Result<FrameLockGuard> {
        self.guard(true)
    }

    fn guard(self: &Arc<Self>, exclusive: bool) -> io::Result<FrameLockGuard> {
        let (before, seq) = self.acquire(exclusive)?;
        Ok(FrameLockGuard {
            lock: self.clone(),
            process: process_id(),
            thread: std::thread::current().id(),
            before,
            seq,
        })
    }

    /// Get the lock, or use it once more, until [`Self::release`]. Returns the number in the
    /// lock file from before and now.
    pub(super) fn acquire(&self, exclusive: bool) -> io::Result<(u64, u64)> {
        let thread = std::thread::current().id();
        let mut state = lock(&self.state);
        state.after_fork();
        while state.is_waiting || !state.holders.is_empty() {
            if !state.is_waiting {
                if state.is_exclusive || !exclusive {
                    state.holders.push(thread);
                    return Ok((state.before, state.seq));
                }
                if state.holders.contains(&thread) {
                    let what = "this thread is reading the frame";
                    return Err(failed(ErrorKind::Deadlock, &self.path, what));
                }
            }
            state = self
                .is_free
                .wait(state)
                .unwrap_or_else(|poisoned| poisoned.into_inner());
        }
        state.is_waiting = true;
        let file = state.file.take().map(|file| (file, state.is_writable));
        drop(state);
        let locked = self.lock_file(file, exclusive);
        state = lock(&self.state);
        state.is_waiting = false;
        let result = locked.map(|(file, is_writable, before)| {
            state.file = Some(file);
            state.is_writable = is_writable;
            state.is_exclusive = exclusive;
            state.before = before;
            state.seq = before.wrapping_add(u64::from(exclusive));
            state.holders.push(thread);
            (state.before, state.seq)
        });
        self.is_free.notify_all();
        result
    }

    /// Undo one [`Self::acquire`] of `thread`.
    fn release_for(&self, thread: ThreadId) {
        let mut state = lock(&self.state);
        state.after_fork();
        let last = state.holders.iter().rposition(|&holder| holder == thread);
        // C lets any thread do this.
        let last = last.or(state.holders.len().checked_sub(1));
        let Some(last) = last else { return };
        state.holders.swap_remove(last);
        if !state.holders.is_empty() {
            return;
        }
        loop {
            let mut held = lock(&HELD);
            let mut own = held.iter_mut().filter(|held| held.lock == self.address());
            let left = own.next().map(|held| std::mem::take(&mut held.left));
            let left = left.unwrap_or_default();
            if left.is_empty() {
                held.retain(|held| held.lock != self.address());
                break;
            }
            drop(held);
            left.into_iter().for_each(|left| left());
        }
        if let Some(file) = &state.file {
            if sys::unlock(file).is_err() {
                // Closing it does the same.
                state.file = None;
            }
        }
        self.is_free.notify_all();
    }

    /// For [`Held::lock`].
    fn address(&self) -> usize {
        self as *const Self as usize
    }

    pub(super) fn release(&self) {
        self.release_for(std::thread::current().id());
    }

    /// Returns the lock file, whether it can be written, and the number in it from before.
    fn lock_file(
        &self,
        mut file: Option<(File, bool)>,
        exclusive: bool,
    ) -> io::Result<(File, bool, u64)> {
        let error = |err: io::Error| failed(err.kind(), &self.path, err);
        for attempt in 0..1000 {
            if attempt > 0 && std::fs::symlink_metadata(&self.frame).is_err() {
                // Do not leave a lock file for a frame that was removed.
                return Err(failed(ErrorKind::NotFound, &self.path, "no frame"));
            }
            let opened = file
                .take()
                .filter(|(_, is_writable)| *is_writable || !exclusive);
            let (file, is_writable) = match opened.map_or_else(|| self.open(exclusive), Ok) {
                Err(err) if self.is_sparse && wait_for_sframe_dir(&self.frame, &err) => continue,
                opened => opened.map_err(error)?,
            };
            self.note(&file, exclusive).map_err(error)?;
            let locked = sys::lock(&file, exclusive).and_then(|()| {
                if !sys::is_at(&file, &self.path) {
                    return Ok(None);
                }
                let seq = sys::read_seq(&file)?;
                if exclusive {
                    sys::write_seq(&file, seq.wrapping_add(1))?;
                }
                Ok(Some(seq))
            });
            if let Ok(Some(seq)) = locked {
                let mut held = lock(&HELD);
                let own = held.iter_mut().filter(|held| held.lock == self.address());
                own.for_each(|held| held.has_it = true);
                return Ok((file, is_writable, seq));
            }
            lock(&HELD).retain(|held| held.lock != self.address());
            locked.map_err(error)?;
        }
        Err(failed(
            ErrorKind::Other,
            &self.path,
            "it keeps being replaced",
        ))
    }

    fn open(&self, exclusive: bool) -> io::Result<(File, bool)> {
        let mut options = File::options();
        options.read(true).write(true).create(true).truncate(false);
        match options.open(&self.path) {
            Ok(file) => Ok((file, true)),
            Err(err) => match File::open(&self.path) {
                Ok(file) if !exclusive => Ok((file, false)),
                _ => Err(err),
            },
        }
    }

    /// Remember that this thread is going to have the lock, unless it would never get it.
    fn note(&self, file: &File, is_exclusive: bool) -> io::Result<()> {
        if !cfg!(unix) {
            return Ok(());
        }
        let file = super::locks::inode_of(&file.metadata()?);
        let thread = std::thread::current().id();
        let process = process_id();
        let mut held = lock(&HELD);
        held.retain(|held| held.process == process);
        let is_in_the_way = |held: &Held| {
            held.file == file && held.thread == thread && (held.is_exclusive || is_exclusive)
        };
        if held.iter().any(is_in_the_way) {
            let what = "this thread has locked it through another handle";
            return Err(io::Error::new(ErrorKind::Deadlock, what));
        }
        held.push(Held {
            file,
            has_it: false,
            left: Vec::new(),
            thread,
            is_exclusive,
            lock: self.address(),
            process,
        });
        Ok(())
    }
}

/// Holds a [`FrameLock`] until it is dropped.
#[derive(Debug)]
pub struct FrameLockGuard {
    lock: Arc<FrameLock>,
    process: u32,
    thread: ThreadId,
    before: u64,
    seq: u64,
}

impl FrameLockGuard {
    /// Something to compare with later, see [`Self::is_current`].
    pub fn seq(&self) -> u64 {
        self.seq
    }

    /// Whether nobody else had the exclusive lock since some guard of this handle gave `seq`.
    pub fn is_current(&self, seq: u64) -> bool {
        seq == self.seq || seq == self.before
    }
}

impl Drop for FrameLockGuard {
    fn drop(&mut self) {
        // Not the lock that a forked process may have taken since then.
        if self.process == process_id() {
            self.lock.release_for(self.thread);
        }
    }
}

pub(crate) fn sidecar_path(frame: &Path, is_sparse: bool) -> PathBuf {
    match is_sparse {
        true => frame.join(SUFFIX),
        false => {
            let mut path = frame.as_os_str().to_owned();
            path.push(SUFFIX);
            path.into()
        }
    }
}

/// Keep others from changing the sparse frame in `dir`, if they use locks, without waiting:
/// `None` if somebody is changing it. For threads that may have the exclusive lock already.
pub(in crate::schunk) fn try_to_keep_writers_out(dir: &Path) -> Option<impl Drop> {
    struct Guard(Option<File>);
    impl Drop for Guard {
        fn drop(&mut self) {
            if let Some(file) = &self.0 {
                let _ = file.unlock();
            }
        }
    }
    let file = match File::open(dir.join(SUFFIX)) {
        // Nobody has used locks here.
        Err(err) if err.kind() == ErrorKind::NotFound => return Some(Guard(None)),
        file => file.ok()?,
    };
    let is_own = {
        let id = super::locks::inode_of(&file.metadata().ok()?);
        let thread = std::thread::current().id();
        let is_own = |held: &Held| {
            let is_here = held.process == process_id() && held.thread == thread;
            cfg!(unix) && held.is_exclusive && is_here && held.file == id
        };
        lock(&HELD).iter().any(is_own)
    };
    if is_own {
        return Some(Guard(None));
    }
    match file.try_lock_shared() {
        Ok(()) => Some(Guard(Some(file))),
        Err(std::fs::TryLockError::WouldBlock) => None,
        // Where there are no locks, others have none either.
        Err(std::fs::TryLockError::Error(_)) => Some(Guard(None)),
    }
}

/// If this process has the exclusive lock of the sparse frame in `dir`, do `left` before giving
/// it back, whatever thread that is. It must not take or give back such a lock. Otherwise this
/// returns `left`.
pub(in crate::schunk) fn before_release<F: FnOnce() + Send + 'static>(
    dir: &Path,
    left: F,
) -> Result<(), F> {
    let metadata = std::fs::metadata(dir.join(SUFFIX));
    // Elsewhere nobody notes who has it.
    let Some(metadata) = metadata.ok().filter(|_| cfg!(unix)) else {
        return Err(left);
    };
    let id = super::locks::inode_of(&metadata);
    let mut held = lock(&HELD);
    let holder = held.iter_mut().find(|held| {
        held.process == process_id() && held.is_exclusive && held.has_it && held.file == id
    });
    match holder {
        Some(holder) => {
            holder.left.push(Box::new(left));
            Ok(())
        }
        None => Err(left),
    }
}

/// Give the new directory of a sparse frame the same lock file as the one that it is going to
/// replace, as others may be waiting for that one. The caller has the exclusive lock, and
/// calls this before the new directory gets its name. The old directory keeps its link.
pub(in crate::schunk) fn share_sidecar(old_dir: &Path, new_dir: &Path) -> io::Result<()> {
    let link = std::fs::hard_link(old_dir.join(SUFFIX), new_dir.join(SUFFIX));
    match link {
        // There is none, or this was done before.
        Err(err) if matches!(err.kind(), ErrorKind::NotFound | ErrorKind::AlreadyExists) => Ok(()),
        link => link,
    }
}

/// Wait a moment until there is a frame at `path`, like C if locking is on: somebody may be
/// writing it just now. Tells whether it is a directory. Without this, a lock file would
/// appear next to files that are no frames.
pub(super) fn wait_for_frame(path: &Path, offset: u64) -> io::Result<bool> {
    let look = || {
        let metadata = std::fs::metadata(path)?;
        let is_dir = metadata.is_dir();
        let mut file = match is_dir {
            true => super::locks::open_frame_file(&path.join("chunks.b2frame"))?,
            false => super::locks::open_frame_file(path)?,
        };
        let mut start = [0; 11];
        file.seek(io::SeekFrom::Start(offset))?;
        file.read_exact(&mut start)?;
        match &start == b"\x9e\xa8b2frame\0\xd2" {
            true => Ok(is_dir),
            false => Err(io::Error::new(
                ErrorKind::InvalidData,
                "Invalid frame: no frame starts here",
            )),
        }
    };
    for _ in 0..49 {
        if let Ok(is_dir) = look() {
            return Ok(is_dir);
        }
        std::thread::sleep(Duration::from_millis(1));
    }
    look()
}

#[cfg(unix)]
mod sys {
    use super::*;
    use std::os::unix::fs::FileExt;

    /// `flock`, as in C.
    pub fn lock(file: &File, exclusive: bool) -> io::Result<()> {
        loop {
            let locked = match exclusive {
                true => file.lock(),
                false => file.lock_shared(),
            };
            match locked {
                Err(err) if err.kind() == ErrorKind::Interrupted => {}
                locked => return locked,
            }
        }
    }

    pub fn unlock(file: &File) -> io::Result<()> {
        file.unlock()
    }

    pub fn is_at(file: &File, path: &Path) -> bool {
        let id = crate::schunk::locks::inode_of;
        match (file.metadata(), std::fs::metadata(path)) {
            (Ok(own), Ok(there)) => id(&own) == id(&there),
            _ => false,
        }
    }

    /// 0 if the file is new.
    pub fn read_seq(file: &File) -> io::Result<u64> {
        let mut seq = [0; 8];
        match file.read_exact_at(&mut seq, SEQ_OFFSET) {
            Err(err) if err.kind() == ErrorKind::UnexpectedEof => Ok(0),
            read => read.map(|()| u64::from_ne_bytes(seq)),
        }
    }

    pub fn write_seq(file: &File, seq: u64) -> io::Result<()> {
        file.write_all_at(&seq.to_ne_bytes(), SEQ_OFFSET)
    }
}

#[cfg(windows)]
mod sys {
    use super::*;
    use std::os::windows::fs::FileExt;
    use std::os::windows::io::{AsRawHandle, RawHandle};

    #[repr(C)]
    struct Overlapped {
        internal: usize,
        internal_high: usize,
        offset: u32,
        offset_high: u32,
        event: RawHandle,
    }

    impl Overlapped {
        fn at_start() -> Self {
            Self {
                internal: 0,
                internal_high: 0,
                offset: 0,
                offset_high: 0,
                event: std::ptr::null_mut(),
            }
        }
    }

    #[link(name = "kernel32")]
    extern "system" {
        fn LockFileEx(
            file: RawHandle,
            flags: u32,
            reserved: u32,
            len_low: u32,
            len_high: u32,
            overlapped: *mut Overlapped,
        ) -> i32;
        fn UnlockFileEx(
            file: RawHandle,
            reserved: u32,
            len_low: u32,
            len_high: u32,
            overlapped: *mut Overlapped,
        ) -> i32;
    }

    const LOCKFILE_EXCLUSIVE_LOCK: u32 = 2;

    /// Only the first byte, as in C. The locks of the standard library cover the whole file.
    pub fn lock(file: &File, exclusive: bool) -> io::Result<()> {
        let flags = if exclusive {
            LOCKFILE_EXCLUSIVE_LOCK
        } else {
            0
        };
        let mut start = Overlapped::at_start();
        // SAFETY: the handle is open, and for such files the call returns only when it is done
        // with `start`.
        match unsafe { LockFileEx(file.as_raw_handle(), flags, 0, 1, 0, &mut start) } {
            0 => Err(io::Error::last_os_error()),
            _ => Ok(()),
        }
    }

    pub fn unlock(file: &File) -> io::Result<()> {
        let mut start = Overlapped::at_start();
        // SAFETY: as in `lock`.
        match unsafe { UnlockFileEx(file.as_raw_handle(), 0, 1, 0, &mut start) } {
            0 => Err(io::Error::last_os_error()),
            _ => Ok(()),
        }
    }

    /// There is no number for files here that can be compared.
    pub fn is_at(_: &File, _: &Path) -> bool {
        true
    }

    pub fn read_seq(file: &File) -> io::Result<u64> {
        let mut seq = [0; 8];
        match file.seek_read(&mut seq, SEQ_OFFSET)? {
            8 => Ok(u64::from_ne_bytes(seq)),
            _ => Ok(0),
        }
    }

    pub fn write_seq(file: &File, seq: u64) -> io::Result<()> {
        match file.seek_write(&seq.to_ne_bytes(), SEQ_OFFSET)? {
            8 => Ok(()),
            _ => Err(ErrorKind::WriteZero.into()),
        }
    }
}

#[cfg(not(any(unix, windows)))]
mod sys {
    use super::*;

    pub fn lock(_: &File, _: bool) -> io::Result<()> {
        Err(ErrorKind::Unsupported.into())
    }
    pub fn unlock(_: &File) -> io::Result<()> {
        Ok(())
    }
    pub fn is_at(_: &File, _: &Path) -> bool {
        true
    }
    pub fn read_seq(_: &File) -> io::Result<u64> {
        Ok(0)
    }
    pub fn write_seq(_: &File, _: u64) -> io::Result<()> {
        Ok(())
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::sync::mpsc;

    fn frame() -> (tempfile::TempDir, PathBuf) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("frame.b2frame");
        std::fs::write(&path, b"frame").unwrap();
        (dir, path)
    }

    /// Whether another thread gets the lock within a short time.
    fn is_locked_out(lock: &Arc<FrameLock>, exclusive: bool) -> bool {
        let (send, receive) = mpsc::channel();
        let lock = lock.clone();
        std::thread::spawn(move || {
            let guard = lock.guard(exclusive).unwrap();
            let _ = send.send(());
            drop(guard);
        });
        receive.recv_timeout(Duration::from_millis(100)).is_err()
    }

    #[test]
    fn handles_lock_each_other_out() {
        let (_dir, path) = frame();
        let [a, b] = [(); 2].map(|()| FrameLock::new(&path, false).unwrap());
        assert!(!a.path().exists());
        let guard = a.shared().unwrap();
        assert!(a.path().ends_with("frame.b2frame.b2lock") && a.path().exists());
        assert!(!is_locked_out(&b, false));
        assert!(is_locked_out(&b, true));
        assert!(is_locked_out(&a, true));
        drop(guard);
        let guard = a.exclusive().unwrap();
        // The same handle is covered, also in other threads.
        assert!(!is_locked_out(&a, false));
        assert!(is_locked_out(&b, false));
        drop(guard);
        assert!(!is_locked_out(&b, true));
    }

    #[test]
    fn closing_another_handle_keeps_the_lock() {
        let (_dir, path) = frame();
        let [a, b, c] = [(); 3].map(|()| FrameLock::new(&path, false).unwrap());
        drop(b.shared().unwrap());
        let _guard = a.exclusive().unwrap();
        drop(b);
        drop(File::open(a.path()).unwrap());
        assert!(is_locked_out(&c, false));
    }

    #[test]
    fn numbers_tell_who_changed_the_frame() {
        let (_dir, path) = frame();
        let [a, b] = [(); 2].map(|()| FrameLock::new(&path, false).unwrap());
        let mut known = a.shared().unwrap().seq();
        assert_eq!(known, 0);
        for _ in 0..3 {
            let guard = a.exclusive().unwrap();
            assert!(guard.is_current(known));
            known = guard.seq();
            // Nested guards know it, too.
            assert!(a.shared().unwrap().is_current(known));
            assert!(a.exclusive().unwrap().is_current(known));
        }
        assert_eq!(known, 3);
        drop(b.shared().unwrap());
        assert!(a.shared().unwrap().is_current(known));
        drop(b.exclusive().unwrap());
        assert!(!a.shared().unwrap().is_current(known));
        assert!(!a.exclusive().unwrap().is_current(known));
        let bytes = std::fs::read(a.path()).unwrap();
        assert_eq!(bytes, [&[0; 8][..], &5u64.to_ne_bytes()].concat());
    }

    #[test]
    fn threads_do_not_wait_for_themselves() {
        let (_dir, path) = frame();
        let [a, b] = [(); 2].map(|()| FrameLock::new(&path, false).unwrap());
        let is_deadlock = |result: io::Result<FrameLockGuard>| {
            let err = result.unwrap_err();
            err.kind() == ErrorKind::Deadlock && err.to_string().starts_with(LOCK_FAILED)
        };
        let guard = a.shared().unwrap();
        assert!(is_deadlock(a.exclusive()));
        assert!(is_deadlock(b.exclusive()));
        assert!(b.shared().is_ok());
        drop(guard);
        let guard = a.exclusive().unwrap();
        assert!(is_deadlock(b.shared()));
        assert!(is_deadlock(b.exclusive()));
        drop(guard);
        assert!(b.exclusive().is_ok());
    }

    #[test]
    fn a_replaced_lock_file_is_opened_again() {
        let (_dir, path) = frame();
        let [a, b] = [(); 2].map(|()| FrameLock::new(&path, false).unwrap());
        drop(a.exclusive().unwrap());
        std::fs::remove_file(a.path()).unwrap();
        let _guard = b.exclusive().unwrap();
        assert!(is_locked_out(&a, false));
        drop(_guard);
        // Without a frame there is nothing to lock.
        drop(a.exclusive().unwrap());
        std::fs::remove_file(a.path()).unwrap();
        std::fs::remove_file(&path).unwrap();
        assert_eq!(a.shared().unwrap_err().kind(), ErrorKind::NotFound);
        assert!(!a.path().exists());
    }

    #[test]
    fn readers_need_no_permission_to_write() {
        use std::os::unix::fs::PermissionsExt;
        let (_dir, path) = frame();
        let a = FrameLock::new(&path, false).unwrap();
        drop(a.exclusive().unwrap());
        let mode = std::fs::Permissions::from_mode(0o444);
        std::fs::set_permissions(a.path(), mode).unwrap();
        if File::options().write(true).open(a.path()).is_ok() {
            eprintln!("root may write everything, so this is not tested");
            return;
        }
        let b = FrameLock::new(&path, false).unwrap();
        let guard = b.shared().unwrap();
        assert!(guard.is_current(1));
        drop(guard);
        let err = b.exclusive().unwrap_err();
        assert_eq!(err.kind(), ErrorKind::PermissionDenied);
        // The other one opened it before.
        assert!(a.exclusive().is_ok());
    }

    #[test]
    fn a_new_directory_gets_the_same_lock_file() {
        let dir = tempfile::tempdir().unwrap();
        let [old, new] = ["old", "new"].map(|name| dir.path().join(name));
        for path in [&old, &new] {
            std::fs::create_dir(path).unwrap();
        }
        share_sidecar(&old, &new).unwrap();
        assert!(!new.join(SUFFIX).exists());
        let a = FrameLock::new(&old, true).unwrap();
        let guard = a.exclusive().unwrap();
        share_sidecar(&old, &new).unwrap();
        std::fs::rename(&old, dir.path().join("backup")).unwrap();
        std::fs::rename(&new, &old).unwrap();
        let b = FrameLock::new(&old, true).unwrap();
        assert!(is_locked_out(&b, false));
        drop(guard);
        assert!(a.shared().unwrap().is_current(1));
    }
}
