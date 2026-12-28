//! How a [`LazySchunk`] deals with others that change its frame, also in other processes.
//!
//! With locking on it follows them, as in C: each read holds the shared lock, and looks at the
//! frame again if somebody had the exclusive lock since. Without locking it stays with what it
//! was opened with. The header is compared after each read then, so that chunks whose place
//! was used again give an error, and not the data of another chunk.

use super::frame_file::Mark;
use super::frame_lock::{wait_for_frame, FrameLock, FrameLockGuard, StdioParams};
use super::*;
use std::fs::File;

/// What a [`LazySchunk`] was read from.
#[derive(Debug)]
pub(super) struct Watch {
    lock: Option<Arc<FrameLock>>,
    /// Of the frame in the file.
    offset: u64,
    /// Number of the lock at that time.
    seq: u64,
    /// Only for contiguous frames.
    file: Option<FileIdentity>,
    /// Only for contiguous frames.
    mark: Option<Mark>,
    /// Only for sparse frames.
    index: Option<IndexFile>,
    /// What others have changed the frame to.
    present: Mutex<Option<Arc<LazySchunk>>>,
}

impl Clone for Watch {
    fn clone(&self) -> Self {
        Self {
            lock: self.lock.clone(),
            offset: self.offset,
            seq: self.seq,
            file: self.file,
            mark: self.mark.clone(),
            index: self.index,
            present: Mutex::new(lock_recovering(&self.present).clone()),
        }
    }
}

/// The present state of a frame, which stays as it is while this exists, if locking is on.
/// Without locking it is the handle itself.
pub(super) struct Present<'a> {
    schunk: std::result::Result<&'a LazySchunk, Arc<LazySchunk>>,
    _guard: Option<FrameLockGuard>,
}

impl std::ops::Deref for Present<'_> {
    type Target = LazySchunk;

    fn deref(&self) -> &LazySchunk {
        match &self.schunk {
            Ok(schunk) => schunk,
            Err(schunk) => schunk,
        }
    }
}

const TRIES: usize = 50;

impl LazySchunk {
    /// Open the frame file or sparse directory at `path`, like `blosc2_schunk_open_offset_udio`
    /// of C. With locking on, reads always show the present state of the frame, but the public
    /// fields only change with [`Self::refresh`].
    pub fn open_with(
        path: impl AsRef<Path>,
        offset: u64,
        params: StdioParams,
    ) -> Result<Self, Error> {
        let path = normalized_path(path.as_ref());
        let path = path.as_ref();
        if !params.is_locking() {
            return Self::load(path, offset, None);
        }
        let is_sparse = wait_for_frame(path, offset).map_err(Error::io("Failed to open frame"))?;
        let lock = FrameLock::new(path, is_sparse).map_err(Error::lock)?;
        Self::load(path, offset, Some(lock))
    }

    fn load(path: &Path, offset: u64, lock: Option<Arc<FrameLock>>) -> Result<Self, Error> {
        let guard = lock.as_ref().map(FrameLock::shared).transpose();
        let guard = guard.map_err(Error::lock)?;
        let seq = guard.as_ref().map_or(0, FrameLockGuard::seq);
        let watch = |file, mark, index| {
            Some(Watch {
                lock: lock.clone(),
                offset,
                seq,
                file,
                mark,
                index,
                present: Mutex::default(),
            })
        };
        if is_frame_dir(path) {
            let mut schunk = frame::read_lazy_sframe_dir_at(path, offset)?;
            schunk.watch = watch(None, None, schunk.sframe_index);
            return Ok(schunk);
        }
        for _ in 0..TRIES {
            let file = open_frame_file(path);
            let file = file.map_err(Error::io("Failed to open frame file"))?;
            let before = Mark::read(&file, offset);
            let schunk = frame::read_lazy_frame_at(path, offset);
            let after = Mark::read(&file, offset);
            let metadata = file
                .metadata()
                .map_err(Error::io("Failed to stat frame file"))?;
            let is_same_file = |schunk: &Self| schunk.version.check(&metadata).is_ok();
            match schunk {
                Ok(mut schunk) if before == after && before.is_some() && is_same_file(&schunk) => {
                    schunk.watch = watch(FileIdentity::of(&metadata), before, None);
                    return Ok(schunk);
                }
                Err(err) if before == after => return Err(err),
                // Somebody changed it meanwhile, so the parts may not belong together.
                _ => std::thread::sleep(Duration::from_millis(1)),
            }
        }
        Err(Error::Changed("The frame keeps being changed"))
    }

    fn frame_lock_of_watch(&self) -> Option<(&Watch, &Arc<FrameLock>)> {
        let watch = self.watch.as_ref()?;
        Some((watch, watch.lock.as_ref()?))
    }

    /// The file that changes whenever the frame does.
    fn main_file(&self) -> Cow<'_, Path> {
        match self.sframe {
            true => self.path.join("chunks.b2frame").into(),
            false => self.path.as_path().into(),
        }
    }

    /// Whether this is what the frame holds now, while `guard` keeps others from changing it.
    /// Those that do not use the lock are noticed by the file.
    fn is_present(&self, guard: &FrameLockGuard) -> bool {
        let is_present = |watch: &Watch| {
            let file = watch.file.or(watch.index.map(|index| index.file));
            guard.is_current(watch.seq) && file.is_some_and(|file| file.is_at(&self.main_file()))
        };
        self.watch.as_ref().is_some_and(is_present)
    }

    /// Lock the frame for reading, if locking is on, and get its present state.
    pub(super) fn present(&self) -> Result<Present<'_>, Error> {
        let Some((watch, lock)) = self.frame_lock_of_watch() else {
            return Ok(Present {
                schunk: Ok(self),
                _guard: None,
            });
        };
        let guard = lock.shared().map_err(Error::lock)?;
        let schunk = if self.is_present(&guard) {
            Ok(self)
        } else {
            let mut present = lock_recovering(&watch.present);
            match &*present {
                Some(schunk) if schunk.is_present(&guard) => Err(schunk.clone()),
                _ => {
                    let now = Self::load(&self.path, watch.offset, Some(lock.clone()))?;
                    Err(present.insert(Arc::new(now)).clone())
                }
            }
        };
        Ok(Present {
            schunk,
            _guard: Some(guard),
        })
    }

    /// Read what others have changed in the frame since this was opened or refreshed, also
    /// the public fields. Tells whether there was anything. The parameters stay.
    ///
    /// This is `blosc2_schunk_refresh` of C, for readers of a frame that another process
    /// adds chunks to. It works with and without locking.
    pub fn refresh(&mut self) -> Result<bool, Error> {
        let offset = self.watch.as_ref().map_or(self.frame_offset, |w| w.offset);
        let lock = self.watch.as_ref().and_then(|watch| watch.lock.clone());
        let guard = lock.as_ref().map(FrameLock::shared).transpose();
        let guard = guard.map_err(Error::lock)?;
        let is_present = match (&guard, &self.watch) {
            (Some(guard), _) => self.is_present(guard),
            (None, None) => false,
            (None, Some(watch)) => match &watch.mark {
                Some(mark) => open_frame_file(&self.path).is_ok_and(|file| {
                    self.check_frame_file(&file).is_ok() && mark.is_in_file(&file, offset)
                }),
                None => {
                    let is_dir_same = std::fs::metadata(&self.path)
                        .is_ok_and(|dir| self.version.check(&dir).is_ok());
                    let is_at = |index: IndexFile| index.is_at(&self.main_file());
                    is_dir_same && watch.index.is_some_and(is_at)
                }
            },
        };
        if is_present {
            return Ok(false);
        }
        let mut now = match Self::load(&self.path, offset, lock) {
            // As in C: without a lock, somebody may be writing it. Try again the next time.
            Err(_) if guard.is_none() && self.path.exists() => return Ok(false),
            now => now?,
        };
        std::mem::swap(&mut now.cparams, &mut self.cparams);
        std::mem::swap(&mut now.dparams, &mut self.dparams);
        *self = now;
        Ok(true)
    }

    /// Whether [`Self::is_intact`] is needed after reading a chunk.
    pub(super) fn checks_reads(&self) -> bool {
        !self.sframe && self.frame_lock_of_watch().is_none()
    }

    /// Whether what was read from the frame `file` before this was still in its place, as
    /// far as one can tell from its header.
    pub(super) fn is_intact(&self, file: &File) -> bool {
        if !self.checks_reads() {
            return true;
        }
        let mark = self.watch.as_ref().and_then(|watch| watch.mark.as_ref());
        match (mark, &self.pin) {
            // After changes by this process, too.
            (_, Some(pin)) => pin.is_intact(file, self.frame_offset),
            (Some(mark), None) => mark.is_in_file(file, self.frame_offset),
            (None, None) => true,
        }
    }

    /// Read chunk `idx` from `file` with `read`, without a lock. If another process has changed
    /// the frame, this is an error if it uses this crate: there can be another chunk with the
    /// same size in the same place. After changes by C it is only one if the place is not the
    /// same any more, as C can also change chunks without a trace, see [`LazySchunk`].
    pub(super) fn read_checked<T>(
        &self,
        idx: usize,
        file: &File,
        read: impl Fn(&Self, &File) -> Result<T, Error>,
    ) -> Result<T, Error> {
        let place = |schunk: &Self| {
            let chunk = schunk.chunks.get(idx);
            chunk.map(|chunk| (chunk.offset, chunk.special, chunk.nbytes))
        };
        let result = read(self, file);
        if self.is_intact(file) {
            return result;
        }
        let watch = self.watch.as_ref().ok_or(FRAME_REWRITTEN)?;
        let mut present = lock_recovering(&watch.present).clone();
        for _ in 0..TRIES {
            let now = match present.take() {
                Some(now) => now,
                None => {
                    let now = Arc::new(Self::load(&self.path, watch.offset, None)?);
                    now.check_frame_file(file)?;
                    *lock_recovering(&watch.present) = Some(now.clone());
                    now
                }
            };
            if !now.is_intact(file) {
                continue;
            }
            let mark = now.watch.as_ref().and_then(|watch| watch.mark.as_ref());
            let is_ours = mark.is_some_and(|mark| mark.has_stamp(file, now.frame_offset));
            if is_ours || place(&now) != place(self) {
                return Err(FRAME_REWRITTEN);
            }
            let result = read(&now, file);
            if now.is_intact(file) {
                return result;
            }
        }
        Err(Error::Changed("The frame keeps being changed"))
    }
}

/// What the functions with C names for locks take: super-chunks and arrays, which may have a
/// frame that can be locked. They all have `lock()` and `refresh()` themselves, too.
pub trait LockableSchunk {
    /// The lock of this handle, or `None` if it has no frame on disk or locking is off.
    fn frame_lock(&self) -> Option<&Arc<FrameLock>>;
    /// Take over what others have changed in the frame. Tells whether there was anything.
    fn refresh_frame(&mut self) -> Result<bool, Error>;
}

/// For the `lock()` of all of them.
pub(crate) fn exclusive_lock(
    schunk: &impl LockableSchunk,
) -> Result<Option<FrameLockGuard>, Error> {
    let guard = schunk.frame_lock().map(|lock| lock.exclusive());
    guard.transpose().map_err(Error::lock)
}

impl LazySchunk {
    /// Keep others that use the lock from changing or reading the frame until the guard is
    /// dropped, to do several things as one, see [`FrameLock`]. Waits until nobody else uses
    /// the frame. `None` if locking is off or there is no frame on disk.
    pub fn lock(&self) -> Result<Option<FrameLockGuard>, Error> {
        exclusive_lock(self)
    }
}

impl LockableSchunk for LazySchunk {
    fn frame_lock(&self) -> Option<&Arc<FrameLock>> {
        self.frame_lock_of_watch().map(|(_, lock)| lock)
    }

    fn refresh_frame(&mut self) -> Result<bool, Error> {
        self.refresh()
    }
}
