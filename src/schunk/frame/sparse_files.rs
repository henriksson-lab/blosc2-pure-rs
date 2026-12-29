//! Chunks of an attached sparse frame, which stay in their files.
//!
//! A [`SparseFrame`] is one version of the frame: its index, and nothing else. Chunk files
//! are never overwritten, see [`change_sframe`]. A change removes the files that it replaced
//! once no older version in this process needs them any more, whatever handles use them.
//! Another process does not know who reads here. Then reading gives an error, never another
//! chunk.

use super::*;
use crate::compress::FIRST_READ;
use crate::per_process::PerProcess;
use crate::schunk::frame_lock::{before_release, try_to_keep_writers_out};
use std::collections::{BTreeMap, HashMap};

/// The directory of a sparse frame, shared by all its versions in this process.
#[derive(Debug)]
struct SparseDir {
    key: (u64, u64),
    created: CreationTime,
    /// Where it was found.
    path: PathBuf,
    /// While it is open, no other directory gets its inode. This also is a way to its files
    /// when another directory has its name.
    #[cfg(unix)]
    open: Option<std::fs::File>,
    state: Mutex<DirState>,
}

#[derive(Debug, Default)]
struct DirState {
    /// The version that was written or opened last.
    latest: Weak<Pin>,
    /// Index file of that version.
    index: Option<IndexFile>,
    versions: u64,
    /// The first version after the last change by somebody else.
    after_others: u64,
    /// Chunks of older versions, after this process has put another directory in place.
    /// `None` as long as it has not.
    saved: Option<HashMap<u64, ChunkBytes>>,
    /// Files that could not be removed because somebody else was changing the frame. The next
    /// one that removes files tries again, or the last one that uses the directory.
    waiting: Vec<OldFile>,
}

/// The chunk file of an older version.
#[derive(Clone, Copy, Debug)]
pub(super) struct OldFile {
    id: u64,
    file: FileIdentity,
    /// The last version that has it.
    version: u64,
    /// The one that made the change. After a fork, both have this, and only this one may
    /// remove files.
    process: u32,
}

/// The directories in use, by [`frame_key`].
static SPARSE_DIRS: PerProcess<Mutex<BTreeMap<(u64, u64), Weak<SparseDir>>>> =
    PerProcess::new(Mutex::default);

impl Drop for SparseDir {
    fn drop(&mut self) {
        let mut dirs = lock_recovering(SPARSE_DIRS.get());
        if dirs.get(&self.key).is_some_and(|d| d.strong_count() == 0) {
            dirs.remove(&self.key);
        }
        drop(dirs);
        let state = self.state.get_mut();
        let state = state.unwrap_or_else(|poisoned| poisoned.into_inner());
        let waiting = std::mem::take(&mut state.waiting);
        if !waiting.is_empty() {
            let rest = Self {
                key: self.key,
                created: self.created,
                path: std::mem::take(&mut self.path),
                #[cfg(unix)]
                open: self.open.take(),
                state: Mutex::new(std::mem::take(state)),
            };
            rest.remove_last(waiting);
        }
    }
}

/// `path` without links, and as it is also after a change of the working directory.
fn fixed_sframe_path(path: &Path) -> PathBuf {
    let path = resolve_sframe_dir(path);
    std::path::absolute(&path).unwrap_or(path)
}

impl SparseDir {
    /// The one at `path`, if this process uses it already.
    fn known(path: &Path) -> Option<Arc<Self>> {
        let metadata = std::fs::metadata(path).ok()?;
        let key = frame_key(&metadata, path);
        let known = lock_recovering(SPARSE_DIRS.get()).get(&key)?.upgrade()?;
        known.is(&metadata).then_some(known)
    }

    fn of(path: &Path) -> std::io::Result<Arc<Self>> {
        #[cfg(unix)]
        let open = std::fs::File::open(path).ok();
        #[cfg(unix)]
        let metadata = open
            .as_ref()
            .map_or_else(|| std::fs::metadata(path), |dir| dir.metadata())?;
        #[cfg(not(unix))]
        let metadata = std::fs::metadata(path)?;
        let key = frame_key(&metadata, path);
        let mut dirs = lock_recovering(SPARSE_DIRS.get());
        let known = dirs.get(&key).and_then(Weak::upgrade);
        if let Some(known) = known {
            if known.is(&metadata) {
                return Ok(known);
            }
            // Dropping it takes the lock.
            drop(dirs);
            drop(known);
            dirs = lock_recovering(SPARSE_DIRS.get());
        }
        let dir = Arc::new(Self {
            key,
            created: CreationTime::of(&metadata),
            path: path.to_path_buf(),
            #[cfg(unix)]
            open,
            state: Mutex::default(),
        });
        dirs.insert(key, Arc::downgrade(&dir));
        Ok(dir)
    }

    /// Whether `metadata`, which are of the same inode or path, are those of this one.
    fn is(&self, metadata: &std::fs::Metadata) -> bool {
        CreationTime::of(metadata) == self.created && lock_recovering(&self.state).saved.is_none()
    }

    fn is_at(&self, path: &Path) -> bool {
        std::fs::metadata(path).is_ok_and(|now| frame_key(&now, path) == self.key && self.is(&now))
    }

    /// Remove these chunk files, and those that waited before.
    fn remove(&self, files: Vec<OldFile>) {
        if files.is_empty() {
            return;
        }
        let waiting = std::mem::take(&mut lock_recovering(&self.state).waiting);
        let files = [files, waiting].concat();
        // Waiting here could be forever, as the caller can have any other lock.
        if let Err(Stayed::Locked(files) | Stayed::Unclear(files)) =
            self.try_to_remove(files, false)
        {
            lock_recovering(&self.state).waiting.extend(files);
        }
    }

    /// Remove chunk files, but never those of another directory that has the name now. C gives
    /// the largest ID to a new chunk again when it was removed, so the present index must not
    /// have the ID, and the file must still be the old one: C writes it before the index.
    /// Files that stay do not matter otherwise.
    ///
    /// With `is_locked`, the caller knows that nobody else is changing the frame.
    fn try_to_remove(&self, mut files: Vec<OldFile>, is_locked: bool) -> Result<(), Stayed> {
        let process = std::process::id();
        files.retain(|file| file.process == process);
        let (index, after_others) = {
            let state = lock_recovering(&self.state);
            if state.saved.is_some() || files.is_empty() {
                return Ok(());
            }
            (state.index, state.after_others)
        };
        let own = self.own_path();
        if own.is_none() && !self.is_at(&self.path) {
            return Ok(());
        }
        let dir = own.as_deref().unwrap_or(&self.path);
        let guard = match is_locked {
            true => None,
            false => match try_to_keep_writers_out(dir) {
                None => return Err(Stayed::Locked(files)),
                guard => guard,
            },
        };
        let used = index.and_then(|index| {
            let index_path = dir.join("chunks.b2frame");
            // This crate uses no ID again.
            let is_ours = files.iter().all(|file| file.version >= after_others);
            match is_ours && index.is_at(&index_path) {
                true => Some(Vec::new()),
                false => sframe_ids_at(dir, index.start()).ok(),
            }
        });
        let Some(used) = used else {
            return Err(Stayed::Unclear(files));
        };
        for old in files {
            if own.is_none() && !self.is_at(&self.path) {
                break;
            }
            let Ok(path) = sframe_chunk_path_for_id(dir, old.id) else {
                continue;
            };
            if used.binary_search(&old.id).is_err() && old.file.is_at(&path) {
                let _ = std::fs::remove_file(path);
                after_sframe_step("removed");
            }
        }
        drop(guard);
        Ok(())
    }

    /// A way to the files of the directory that does not depend on its name.
    fn own_path(&self) -> Option<PathBuf> {
        #[cfg(target_os = "linux")]
        {
            use std::os::fd::AsRawFd;
            let own = PathBuf::from(format!("/proc/self/fd/{}", self.open.as_ref()?.as_raw_fd()));
            let is_own = |metadata| inode_of(&metadata) == self.key;
            std::fs::metadata(&own).is_ok_and(is_own).then_some(own)
        }
        #[cfg(not(target_os = "linux"))]
        None
    }

    /// Nobody uses the directory any more, so the files that still wait have to go now. This
    /// waits for others like a change does. If this process has the lock itself, maybe this
    /// very thread, they go just before it gives that back.
    fn remove_last(self, mut files: Vec<OldFile>) {
        let dir = Arc::new(self);
        let place = dir.own_path().unwrap_or_else(|| dir.path.clone());
        let deadline = Instant::now() + SFRAME_LOCK_TIMEOUT;
        loop {
            match dir.try_to_remove(files, false) {
                Err(Stayed::Locked(locked)) => files = locked,
                _ => return,
            }
            let (own, left) = (dir.clone(), files.clone());
            let left = move || drop(own.try_to_remove(left, true));
            if before_release(&place, left).is_ok() || Instant::now() > deadline || !cfg!(unix) {
                return;
            }
            std::thread::sleep(Duration::from_millis(1));
        }
    }
}

/// Why chunk files are still there.
enum Stayed {
    /// Somebody else is changing the frame.
    Locked(Vec<OldFile>),
    /// The index cannot be read.
    Unclear(Vec<OldFile>),
}

/// Keeps the chunk files of a version, and of all later ones, as a later one can be the one
/// that still has a file.
#[derive(Debug)]
pub(super) struct Pin {
    dir: Arc<SparseDir>,
    path: PathBuf,
    /// Number of the version.
    version: u64,
    /// What the next version does not have, to be removed when nobody uses this one or an
    /// earlier one any more.
    next: Mutex<Option<Next>>,
}

#[derive(Debug)]
struct Next {
    removed: Vec<OldFile>,
    pin: Arc<Pin>,
}

impl Next {
    fn new(removed: Vec<OldFile>, pin: Arc<Pin>) -> Option<Self> {
        Some(Self { removed, pin })
    }
}

impl Drop for Pin {
    fn drop(&mut self) {
        let take = |pin: &mut Self| {
            let next = pin.next.get_mut();
            next.unwrap_or_else(|poisoned| poisoned.into_inner()).take()
        };
        // There can be very many, so this must not call itself for the next one.
        let mut next = take(self);
        while let Some(change) = next {
            self.dir.remove(change.removed);
            next = Arc::into_inner(change.pin).and_then(|mut pin| take(&mut pin));
        }
    }
}

impl Pin {
    /// For a version that was just read. The caller keeps this process from changing the
    /// frame meanwhile.
    pub(super) fn of_read(path: &Path, index: Option<IndexFile>) -> Result<Arc<Self>, Error> {
        let path = &fixed_sframe_path(path);
        let dir = SparseDir::of(path).map_err(Error::io("Failed to read sframe directory"))?;
        // Dropping it can take the lock.
        let latest;
        let mut state = lock_recovering(&dir.state);
        latest = state.latest.upgrade();
        if let Some(latest) = &latest {
            if index.is_some() && state.index == index {
                return Ok(latest.clone());
            }
        }
        let is_present = index.is_some_and(|index| index.is_at(&path.join("chunks.b2frame")));
        if !is_present {
            // Somebody else was faster, so this version is outdated already.
            return Ok(Arc::new(Self {
                dir: dir.clone(),
                path: path.to_path_buf(),
                version: 0,
                next: Mutex::default(),
            }));
        }
        Ok(Self::add(
            &dir,
            &mut state,
            latest.as_deref(),
            path,
            index,
            true,
        ))
    }

    /// For the version after this one.
    fn next(&self, removed: Vec<OldFile>, index: IndexFile) -> Arc<Self> {
        // Dropping it can take the lock.
        let latest;
        let mut state = lock_recovering(&self.dir.state);
        latest = state.latest.upgrade();
        let other = latest.as_deref().filter(|l| !std::ptr::eq(*l, self));
        let (path, index) = (&self.path, Some(index));
        let next = Self::add(&self.dir, &mut state, other, path, index, other.is_some());
        drop(state);
        *lock_recovering(&self.next) = Next::new(removed, next.clone());
        next
    }

    fn add(
        dir: &Arc<SparseDir>,
        state: &mut DirState,
        latest: Option<&Self>,
        path: &Path,
        index: Option<IndexFile>,
        is_after_others: bool,
    ) -> Arc<Self> {
        state.versions += 1;
        let pin = Arc::new(Self {
            dir: dir.clone(),
            path: path.to_path_buf(),
            version: state.versions,
            next: Mutex::default(),
        });
        if let Some(latest) = latest {
            *lock_recovering(&latest.next) = Next::new(Vec::new(), pin.clone());
        }
        if is_after_others {
            state.after_others = pin.version;
        }
        state.latest = Arc::downgrade(&pin);
        state.index = index;
        pin
    }
}

/// This process has moved the directory with the frame at `path` to `backup`, and is about to
/// remove it. Its versions keep the chunks if these are not too large together. Otherwise
/// reading them is an error from now on.
pub(super) fn save_sframe_chunks(dir: Option<OldSparseDir>, backup: &Path) {
    let Some(OldSparseDir(dir)) = dir else {
        return;
    };
    // Dropping an old version removes its files meanwhile. Nobody needs them.
    fn if_there<T>(result: std::io::Result<T>) -> std::io::Result<Option<T>> {
        match result {
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(None),
            result => result.map(Some),
        }
    }
    let read = || -> std::io::Result<HashMap<u64, ChunkBytes>> {
        let mut files = Vec::new();
        let mut size = 0;
        for entry in std::fs::read_dir(backup)? {
            let entry = entry?;
            let Some(metadata) = if_there(entry.metadata())? else {
                continue;
            };
            if let (Some(id), true) = (sframe_chunk_id(&entry.file_name()), metadata.is_file()) {
                size += metadata.len();
                files.push((id, entry.path()));
            }
            if size > frame_file::REWRITE_LIMIT {
                return Ok(HashMap::new());
            }
        }
        let mut chunks = HashMap::new();
        for (id, path) in files {
            if let Some(chunk) = if_there(std::fs::read(path))? {
                chunks.insert(id, ChunkBytes::from(chunk));
            }
        }
        Ok(chunks)
    };
    let saved = read().unwrap_or_default();
    lock_recovering(&dir.state).saved = Some(saved);
}

/// A directory that versions of a frame still use.
pub(super) struct OldSparseDir(Arc<SparseDir>);

impl OldSparseDir {
    pub(super) fn at(path: &Path) -> Option<Self> {
        let dir = SparseDir::known(path)?;
        let is_used = lock_recovering(&dir.state).latest.strong_count() > 0;
        is_used.then_some(Self(dir))
    }
}

/// A chunk of a [`SparseFrame`], to read parts of it.
pub(in crate::schunk) enum SparseChunk {
    File { file: std::fs::File, len: u64 },
    Saved(ChunkBytes),
}

impl SparseChunk {
    pub(in crate::schunk) fn len(&self) -> u64 {
        match self {
            Self::File { len, .. } => *len,
            Self::Saved(chunk) => chunk.len() as u64,
        }
    }

    pub(in crate::schunk) fn read_at(&self, buf: &mut [u8], pos: u64) -> std::io::Result<()> {
        match self {
            Self::File { file, .. } => frame_file::read_file_at(file, buf, pos),
            Self::Saved(chunk) => {
                let start = usize::try_from(pos).ok();
                let part = start.and_then(|start| chunk.get(start..)?.get(..buf.len()));
                buf.copy_from_slice(part.ok_or(std::io::ErrorKind::UnexpectedEof)?);
                Ok(())
            }
        }
    }
}

/// One version of an attached sparse frame.
#[derive(Debug)]
pub(in crate::schunk) struct SparseFrame {
    pub(in crate::schunk) stored: StoredFrame,
    /// Where the directory is, without links.
    pub(super) path: PathBuf,
    /// Where the frame starts in the index file.
    offset: u64,
    /// Several chunks can have the same file. Only other writers do that.
    pub(super) has_shared_files: bool,
    pin: Arc<Pin>,
    /// What [`FrameLockGuard::seq`] was when this was last known to be the present version,
    /// or [`NO_SEQ`].
    seq: AtomicU64,
}

const NO_SEQ: u64 = u64::MAX;

const READ_FAILED: &str = "Failed to read a chunk of the frame";

impl SparseFrame {
    fn new(stored: StoredFrame, path: PathBuf, offset: u64, pin: Arc<Pin>) -> Self {
        let mut ids: Vec<u64> = stored.ids().collect();
        let is_rising = ids.windows(2).all(|pair| pair[0] < pair[1]);
        let has_shared_files = !is_rising && {
            ids.sort();
            ids.windows(2).any(|pair| pair[0] == pair[1])
        };
        Self {
            stored,
            path,
            offset,
            has_shared_files,
            pin,
            seq: AtomicU64::new(NO_SEQ),
        }
    }

    /// Read the index of the frame at `offset` in the index file. Returns also a schunk with
    /// its metadata.
    pub(in crate::schunk) fn open(path: &Path, offset: u64) -> Result<(Self, Schunk), Error> {
        // This can call codecs of the user, so it must not be done under the lock.
        let decode = |bytes: &[u8], header_size: usize, trailer: usize| {
            // The kind of frame is checked already.
            let mut as_contiguous = bytes[..header_size].to_vec();
            as_contiguous[26] = 0;
            schunk_from_header(&as_contiguous, &bytes[trailer..])
        };
        let read = |index: SframeIndex<Schunk>, _: &FrameVersion| {
            after_sframe_step("read index");
            // It would only give errors for the chunks that are gone.
            if !has_sframe_chunks(path, offset, &index) {
                return Err(FRAME_REWRITTEN);
            }
            Self::of_index(path, offset, index)
        };
        read_sframe_at(path, offset, decode, read)
    }

    fn of_index(
        path: &Path,
        offset: u64,
        index: SframeIndex<Schunk>,
    ) -> Result<(Self, Schunk), Error> {
        let (header, tail) = index.bytes.split_at(index.header_size);
        let cbytes = i64::from_be_bytes(header[39..47].try_into().unwrap());
        // Else there is more in the index file than this frame.
        let file = index
            .file
            .map(|index| index.file)
            .filter(|file| offset == 0 && file.len == index.bytes.len() as u64);
        let mut stored = StoredFrame {
            file: file.filter(|_| !index.offsets.is_empty()),
            index: index.file,
            header: header.to_vec(),
            tail: tail.to_vec(),
            data_cbytes: cbytes as u64,
            is_sparse: true,
            offsets: index.offsets,
        };
        // C can add empty chunks at the end, which nobody sees after the first one.
        let empties =
            terminal_empty_offset_index(stored.offsets.len(), stored.nbytes(), stored.chunksize())?;
        if let Some(first) = empties {
            let is_one = first + 1 == stored.offsets.len()
                && special_type_from_offset(stored.offsets[first]).is_none();
            stored.offsets.truncate(first + usize::from(is_one));
        }
        // The pin can have another name, from before the directory was moved.
        let path = fixed_sframe_path(path);
        Ok((Self::new(stored, path, offset, index.pin), index.decoded))
    }

    /// What a change of this version made, without the chunk files `removed`. The caller
    /// keeps others in this process from reading the index file meanwhile.
    /// `trailer` is where the trailer starts in the tail.
    pub(super) fn next(
        &self,
        stored: StoredFrame,
        trailer: usize,
        removed: Vec<OldFile>,
        file: FileIdentity,
    ) -> Self {
        let index = IndexFile::new(file, self.offset, &stored.header, &stored.tail, trailer);
        Self {
            stored: StoredFrame {
                file: Some(file),
                index: Some(index),
                ..stored
            },
            path: self.path.clone(),
            offset: self.offset,
            has_shared_files: self.has_shared_files,
            pin: self.pin.next(removed, index),
            seq: AtomicU64::new(NO_SEQ),
        }
    }

    /// The chunk files with these IDs, before a change of this version that does not need them.
    pub(super) fn old_files(&self, ids: Vec<u64>) -> Vec<OldFile> {
        let old_file = |id| {
            let path = sframe_chunk_path_for_id(&self.path, id).ok()?;
            Some(OldFile {
                id,
                file: FileIdentity::of(&std::fs::symlink_metadata(path).ok()?)?,
                version: self.pin.version,
                process: std::process::id(),
            })
        };
        ids.into_iter().filter_map(old_file).collect()
    }

    /// Whether the frame at `path` still is this version, while `guard` keeps others from
    /// changing it.
    pub(in crate::schunk) fn is_present(
        &self,
        path: &Path,
        guard: Option<&FrameLockGuard>,
    ) -> bool {
        // The number in the lock file tells it without reading the index.
        let is_known = guard.is_some_and(|guard| guard.is_current(self.seq.load(Ordering::SeqCst)));
        let index = self.stored.index.filter(|_| is_known);
        let is_there = |index: IndexFile| index.file.is_at(&path.join("chunks.b2frame"));
        if index.is_some_and(is_there) && self.pin.dir.is_at(path) {
            return true;
        }
        let is_same = self.is_in(path);
        if let (true, Some(guard)) = (is_same, guard) {
            self.has_looked(guard);
        }
        is_same
    }

    /// Call this after reading or writing this version under `guard`.
    pub(in crate::schunk) fn has_looked(&self, guard: &FrameLockGuard) {
        self.seq.store(guard.seq(), Ordering::SeqCst);
    }

    /// Whether the directory at `path` is the one of this frame, and its index has the content
    /// of this version.
    pub(super) fn is_in(&self, path: &Path) -> bool {
        let index = self.stored.index;
        let is_there = |index: IndexFile| index.is_at(&path.join("chunks.b2frame"));
        self.pin.dir.is_at(path) && index.is_some_and(is_there)
    }

    /// Whether a chunk file that was read is the one of this version. `modified` is when it
    /// was written.
    fn is_own(&self, modified: std::io::Result<std::time::SystemTime>) -> bool {
        let index = std::fs::metadata(self.path.join("chunks.b2frame"));
        let Some(own) = self.stored.index else {
            return false;
        };
        let now = index.ok().and_then(|index| FileIdentity::of(&index));
        let is_index = |index: IndexFile| {
            let time = modified.as_ref().ok().copied();
            index.is_index_of(&self.path.join("chunks.b2frame"), now, time)
        };
        if is_index(own) {
            return true;
        }
        {
            let state = lock_recovering(&self.pin.dir.state);
            let is_after_others = self.pin.version >= state.after_others;
            let latest = state
                .index
                .filter(|_| state.saved.is_none() && is_after_others);
            drop(state);
            if latest.is_some_and(is_index) {
                return true;
            }
        }
        // Somebody else changed the frame. C uses the largest ID again when it was removed,
        // but such a file is not older than this index. Times are not exact, so the same
        // one does not tell.
        self.pin.dir.is_at(&self.path) && modified.is_ok_and(|time| time < own.file.modified())
    }

    fn saved(&self, id: u64) -> Option<Option<ChunkBytes>> {
        let state = lock_recovering(&self.pin.dir.state);
        state.saved.as_ref().map(|saved| saved.get(&id).cloned())
    }

    /// Read from the file with this chunk ID. `read` may be called more than once.
    pub(in crate::schunk) fn read_file<T>(
        &self,
        id: u64,
        read: impl Fn(&SparseChunk) -> Result<T, Error>,
    ) -> Result<T, Error> {
        let path = sframe_chunk_path_for_id(&self.path, id).map_err(|_| READ_FAILED)?;
        let mut lock = None;
        loop {
            match self.saved(id) {
                Some(Some(chunk)) => return read(&SparseChunk::Saved(chunk)),
                Some(None) => return Err(FRAME_CHANGED),
                None => {}
            }
            let result = open_sframe_chunk(&path).map(|(file, len)| {
                let modified = file.metadata().and_then(|metadata| metadata.modified());
                (read(&SparseChunk::File { file, len }), modified)
            });
            let (result, modified) = match result {
                Ok((result, modified)) => (result, modified),
                Err(err) => {
                    let what = match self.is_in(&self.path) {
                        true => Error::io(READ_FAILED)(err),
                        false => FRAME_CHANGED,
                    };
                    (Err(what), Err(std::io::ErrorKind::Other.into()))
                }
            };
            if modified.is_ok() && self.is_own(modified) {
                return result;
            }
            if lock.is_some() {
                return Err(result.err().unwrap_or(FRAME_CHANGED));
            }
            // This process may be replacing the directory just now.
            lock = Some(lock_sframe_for_reading(sframe_slot(&self.path)));
        }
    }

    fn header_in(&self, chunk: &SparseChunk) -> Result<ChunkHeader, Error> {
        let mut start = [0; BLOSC_EXTENDED_HEADER_LENGTH];
        let len = chunk.len().min(start.len() as u64) as usize;
        let start = &mut start[..len];
        chunk.read_at(start, 0).map_err(|_| READ_FAILED)?;
        self.check_header(start, chunk.len())
    }

    /// `start` are the first bytes of a chunk file with `len` bytes.
    fn check_header(&self, start: &[u8], len: u64) -> Result<ChunkHeader, Error> {
        const DAMAGED: Error = Error::Frame("damaged chunk");
        let start = &start[..start.len().min(BLOSC_EXTENDED_HEADER_LENGTH)];
        let header = read_frame_chunk_header(start).map_err(|_| DAMAGED)?;
        validate_embedded_chunk_header(&header, &self.stored.spec()).map_err(|_| DAMAGED)?;
        match header.cbytes as u64 > len {
            true => Err(Error::Frame("sparse chunk size mismatch")),
            false => Ok(header),
        }
    }

    /// The chunk that a mark in the index stands for.
    fn special_chunk(&self, idx: usize, mark: u64) -> Result<Vec<u8>, Error> {
        let stored = &self.stored;
        special_chunk_from_offset(
            mark,
            idx,
            stored.offsets.len(),
            stored.nbytes(),
            stored.chunksize(),
            stored.blocksize(),
            &stored.spec(),
        )
        .map_err(|_| Error::Frame("special chunk without a size"))
    }

    fn offset(&self, idx: usize) -> Result<u64, Error> {
        let offset = self.stored.offsets.get(idx);
        offset
            .copied()
            .ok_or(Error::OutOfRange("Chunk index out of range"))
    }
}

impl ChunkSource for SparseFrame {
    fn len(&self) -> usize {
        self.stored.offsets.len()
    }

    fn read(&self, idx: usize) -> Result<ChunkBytes, Error> {
        self.read_blocks(idx, None, &OneByOne)
            .map(StoredChunk::whole)
    }

    fn read_blocks(
        &self,
        idx: usize,
        mask_of: Option<&MaskOf<'_>>,
        reads: &dyn Reads,
    ) -> Result<StoredChunk<ChunkBytes>, Error> {
        let id = self.offset(idx)?;
        if special_type_from_offset(id).is_some() {
            let chunk = self.special_chunk(idx, id)?;
            return Ok(StoredChunk::Whole(chunk.into()));
        }
        let (chunksize, blocksize) = (self.stored.chunksize(), self.stored.blocksize());
        // The file has nothing else, but it can be damaged.
        let first = match mask_of {
            None => chunksize as u64 + BLOSC2_MAX_OVERHEAD as u64,
            Some(_) => (chunksize as u64 / blocksize.max(1) as u64 + 9) * 4,
        };
        let first = first.min(1 << if mask_of.is_some() { 16 } else { 31 });
        self.read_file(id, |file| {
            let read_at = |buf: &mut [u8], pos| file.read_at(buf, pos);
            let len = first.max(FIRST_READ as u64).min(file.len()) as usize;
            let mut head = Vec::new();
            head.try_reserve_exact(len)
                .map_err(|_| Error::OutOfMemory("Failed to allocate frame chunk"))?;
            head.resize(len, 0);
            reads
                .read(vec![(0, &mut head)], &read_at)
                .map_err(|_| READ_FAILED)?;
            let header = self.check_header(&head, file.len())?;
            let chunk = compress::read_chunk(head, &header, mask_of, |pieces| {
                let pieces = pieces.into_iter();
                let pieces = pieces.map(|(at, buf)| (at as u64, buf)).collect();
                reads.read(pieces, &read_at).map_err(|_| READ_FAILED)
            })?;
            Ok(match chunk {
                StoredChunk::Whole(chunk) => StoredChunk::Whole(checked_chunk(chunk)?),
                StoredChunk::Part(part) => StoredChunk::Part(part),
            })
        })
    }

    fn place(&self, idx: usize) -> Option<u64> {
        let id = self.stored.offsets.get(idx).copied();
        id.filter(|&id| special_type_from_offset(id).is_none())
    }

    fn read_header(&self, idx: usize) -> Result<ChunkHeader, Error> {
        let id = self.offset(idx)?;
        if special_type_from_offset(id).is_some() {
            return Ok(ChunkHeader::read(&self.special_chunk(idx, id)?)?);
        }
        let header = self.read_file(id, |file| self.header_in(file))?;
        usable_header(header)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::Cell;
    use std::rc::Rc;

    /// Old versions are dropped, and their files removed, while others keep their chunks.
    #[test]
    fn chunks_are_saved_while_files_are_removed() {
        const COUNT: u32 = 3000;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("frame");
        let mut schunk = Schunk::new(CParams::default(), DParams::default());
        schunk.append_buffer(b"data").unwrap();
        schunk.write_sparse_frame_dir(&path).unwrap();
        let _user = Schunk::open(path.to_str().unwrap()).unwrap();
        let used = SparseDir::known(&path).unwrap();
        for id in 3..COUNT {
            std::fs::write(sframe_chunk_path(&path, id), [id as u8; 32]).unwrap();
        }
        let old = OldSparseDir::at(&path);
        assert!(old.is_some());
        std::thread::scope(|scope| {
            scope.spawn(|| {
                // Not the order in which they are read.
                for id in (3..COUNT).rev().filter(|id| id % 3 > 0) {
                    std::fs::remove_file(sframe_chunk_path(&path, id)).unwrap();
                }
            });
            save_sframe_chunks(old, &path);
        });
        let state = lock_recovering(&used.state);
        let saved = state.saved.as_ref().unwrap();
        for id in (3..COUNT).step_by(3) {
            assert!(saved.contains_key(&u64::from(id)), "chunk {id} is lost");
        }
    }

    fn frame_with(first: u8, path: &Path) {
        let mut schunk = Schunk::new(CParams::default(), DParams::default());
        for chunk in first..first + 5 {
            schunk.append_buffer(&[chunk; 100].map(|b| b ^ 7)).unwrap();
        }
        schunk.write_sparse_frame_dir(path).unwrap();
    }

    /// C gives a new chunk the ID of the last one that was removed, and writes its file before
    /// the index.
    #[test]
    #[cfg_attr(not(unix), ignore = "small sparse frames are written again there")]
    fn old_chunk_files_are_not_removed_if_c_uses_the_id_again() {
        for (step, locking) in [(0, false), (1, false), (1, true), (2, false), (3, true)] {
            let dir = tempfile::tempdir().unwrap();
            let (path, other) = (dir.path().join("frame"), dir.path().join("other"));
            frame_with(0, &path);
            frame_with(10, &other);
            let index = |path: &Path| path.join("chunks.b2frame");
            let old_index = std::fs::read(index(&path)).unwrap();
            let mut schunk = Schunk::open_with(&path, 0, StdioParams { locking }).unwrap();
            let old = schunk.clone();
            schunk.update_buffer(4, &[1; 100]).unwrap();
            let file = sframe_chunk_path(&path, 4);
            assert!(file.exists());
            let copy = |from: PathBuf, to: PathBuf| {
                std::fs::write(to, std::fs::read(from).unwrap()).unwrap();
            };
            let new = sframe_chunk_path(&other, 4);
            match step {
                // Nobody did anything.
                0 => {
                    drop(old);
                    assert!(!file.exists());
                }
                1 => {
                    copy(new, file.clone());
                    copy(index(&other), index(&path));
                    drop(old);
                    assert!(file.exists());
                }
                // The index comes later.
                2 => {
                    std::fs::remove_file(&file).unwrap();
                    copy(new, file.clone());
                    drop(old);
                    assert!(file.exists());
                }
                // The old file is used again.
                _ => {
                    std::fs::write(index(&path), &old_index).unwrap();
                    drop(old);
                    assert!(file.exists());
                }
            }
        }
    }

    #[test]
    #[cfg_attr(not(unix), ignore = "small sparse frames are written again there")]
    fn old_chunk_files_wait_while_somebody_else_has_the_lock() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("frame");
        frame_with(0, &path);
        let locking = StdioParams { locking: true };
        let mut schunk = Schunk::open_with(&path, 0, locking).unwrap();
        let old = schunk.clone();
        schunk.update_buffer(4, &[1; 100]).unwrap();
        let file = sframe_chunk_path(&path, 4);
        let other = FrameLock::new(&path, true).unwrap();
        std::thread::scope(|scope| {
            let guard = scope.spawn(|| other.exclusive().unwrap()).join().unwrap();
            drop(old);
            assert!(file.exists());
            drop(guard);
        });
        schunk.update_buffer(3, &[1; 100]).unwrap();
        assert!(!file.exists());
        assert!(!sframe_chunk_path(&path, 3).exists());
    }

    fn chunk_files(path: &Path) -> usize {
        let files = std::fs::read_dir(path).unwrap();
        let names = files.map(|file| file.unwrap().file_name());
        names.filter(|name| sframe_chunk_id(name).is_some()).count()
    }

    /// Somebody has the lock while the last handles are dropped, one of them with an old
    /// version.
    #[cfg(unix)]
    #[test]
    fn old_chunk_files_go_after_the_last_handle() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("frame");
        frame_with(0, &path);
        let open = || {
            let mut schunk = Schunk::open_with(&path, 0, StdioParams { locking: true }).unwrap();
            let old = schunk.clone();
            schunk.update_buffer(4, &[1; 100]).unwrap();
            assert_eq!(chunk_files(&path), 6);
            (old, schunk)
        };
        // Another thread of this process, which goes on for longer than anybody waits.
        let handles = open();
        let lock = FrameLock::new(&path, true).unwrap();
        std::thread::scope(|scope| {
            let guard = scope.spawn(|| lock.exclusive().unwrap()).join().unwrap();
            let start = Instant::now();
            drop(handles);
            assert!(start.elapsed() < SFRAME_LOCK_TIMEOUT / 2);
            assert_eq!(chunk_files(&path), 6);
            drop(guard);
        });
        assert_eq!(chunk_files(&path), 5);
        // This thread.
        let handles = open();
        let guard = lock.exclusive().unwrap();
        drop(handles);
        drop(guard);
        assert_eq!(chunk_files(&path), 5);
        // Another process, as far as one can tell.
        let handles = open();
        let other = std::fs::File::open(path.join(".b2lock")).unwrap();
        other.lock().unwrap();
        std::thread::scope(|scope| {
            scope.spawn(|| {
                std::thread::sleep(Duration::from_millis(100));
                other.unlock().unwrap();
            });
            drop(handles);
        });
        assert_eq!(chunk_files(&path), 5);
        // It never ends.
        let handles = open();
        other.lock().unwrap();
        drop(handles);
        assert_eq!(chunk_files(&path), 6);
    }

    #[test]
    #[cfg_attr(not(unix), ignore = "small sparse frames are written again there")]
    fn old_chunk_files_go_with_a_handle_that_has_updates() {
        for (locking, has_clone) in [(false, false), (true, false), (true, true)] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("frame");
            frame_with(0, &path);
            let mut schunk = Schunk::open_with(&path, 0, StdioParams { locking }).unwrap();
            let old = has_clone.then(|| schunk.clone());
            schunk.begin_updates().unwrap();
            schunk.update_buffer(4, &[1; 100]).unwrap();
            let dir = SparseDir::known(&path).unwrap();
            // The file goes before others can have the lock.
            let has_lock = Rc::new(Cell::new(None));
            let (seen, lock) = (has_lock.clone(), path.join(".b2lock"));
            AFTER_SFRAME_STEP.set(Some(Box::new(move |step| {
                if step == "removed" {
                    let lock = std::fs::File::open(&lock);
                    seen.set(Some(lock.is_ok_and(|lock| lock.try_lock_shared().is_err())));
                }
            })));
            drop(schunk);
            AFTER_SFRAME_STEP.set(None);
            assert_eq!(has_lock.get(), (!has_clone).then_some(locking));
            drop(old);
            // Nothing is left for the last close.
            assert!(lock_recovering(&dir.state).waiting.is_empty());
            assert_eq!(chunk_files(&path), 5);
            let opened = Schunk::open(&path).unwrap();
            assert_eq!(opened.decompress_chunk(4).unwrap(), [1; 100]);
        }
    }
}
