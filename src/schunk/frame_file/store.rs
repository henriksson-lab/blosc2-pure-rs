//! [`FrameFile`] as what keeps the chunks of a super-chunk.

use super::storage::Storage;
use super::version::Presence;
use super::{lock, Compacted, DiskFile, Edit, FileLock, FrameError, FrameFile, Snapshot};
use crate::compress::{MaskOf, StoredChunk};
use crate::error::Error;
use crate::header::ChunkHeader;
use crate::schunk::change::{Change, ChunkBytes, StoreError};
use crate::schunk::contents::ChunkSource;
use crate::schunk::frame;
use crate::schunk::frame_lock::{FrameLock, LOCK_FAILED};
use crate::schunk::locks::FRAME_CHANGED;
use crate::schunk::read_ahead::Reads;
use std::borrow::Cow;
use std::ops::Range;
use std::path::Path;
use std::sync::{Arc, Mutex, MutexGuard};

impl From<FrameError> for StoreError {
    fn from(err: FrameError) -> Self {
        let invalid = |what| std::io::Error::new(std::io::ErrorKind::InvalidData, what);
        match err {
            // This tells if it is about a lock.
            FrameError::Io(err) => err.into(),
            FrameError::Changed => Self::Changed,
            FrameError::NoRoom => Self::NoRoom,
            FrameError::Unknown(err) | FrameError::NotSynced(err) => Self::Io(err),
            FrameError::Unfinished { .. } => Self::PartlyWritten,
            err => Self::Io(invalid(err.to_string())),
        }
    }
}

/// A contiguous frame that is changed in place. Its chunks are read from a [`Snapshot`].
#[derive(Debug)]
pub(in crate::schunk) struct FrameStore {
    /// Reading does not take this.
    frame: Mutex<FrameFile<DiskFile>>,
}

fn borrowed(chunks: &[(usize, ChunkBytes)]) -> Vec<(usize, Cow<'_, [u8]>)> {
    let chunks = chunks.iter();
    chunks
        .map(|(idx, chunk)| (*idx, Cow::Borrowed(&**chunk)))
        .collect()
}

impl FrameStore {
    /// Open the frame at byte `offset` of a file. The first change opens it for writing.
    /// `frame_lock` is taken for everything if locking is on.
    pub(in crate::schunk) fn open(
        path: &Path,
        offset: u64,
        frame_lock: Option<Arc<FrameLock>>,
    ) -> Result<Self, FrameError> {
        let file = DiskFile::open_locked(path, false, frame_lock)?;
        let frame = Mutex::new(FrameFile::with_storage(file, offset)?);
        Ok(Self { frame })
    }

    /// The version that was last seen or written here.
    pub(in crate::schunk) fn snapshot(&self) -> Snapshot<DiskFile> {
        lock(&self.frame).snapshot()
    }

    /// Whether the file still has the version `known`, or else a newer one.
    pub(in crate::schunk) fn refresh(
        &self,
        known: &Snapshot<DiskFile>,
    ) -> Result<Option<Snapshot<DiskFile>>, FrameError> {
        let mut frame = lock(&self.frame);
        frame.refresh()?;
        let is_same = Arc::ptr_eq(&frame.version, &known.version);
        Ok((!is_same).then(|| frame.snapshot()))
    }

    /// Change the version `old`, and return the new one.
    pub(in crate::schunk) fn change(
        &self,
        old: &Snapshot<DiskFile>,
        change: &Change<'_>,
        edit: &Edit<'_>,
    ) -> Result<Snapshot<DiskFile>, FrameError> {
        let mut frame = self.frame_to_change(old)?;
        let header = frame::build_header(&change.info, 0);
        let trailer = frame::build_trailer(&change.info);
        #[cfg(test)]
        if FAIL_AFTER_FIRST_CHUNK.take() {
            frame.commit(&Edit {
                replaced: edit.replaced[..1].to_vec(),
                ..Edit::default()
            })?;
            let error = Box::new(FrameError::NoRoom);
            return Err(FrameError::Unfinished { done: 1, error });
        }
        frame.commit_to(edit, Some(&(header, trailer)))?;
        Ok(frame.snapshot())
    }

    fn frame_to_change(
        &self,
        old: &Snapshot<DiskFile>,
    ) -> Result<MutexGuard<'_, FrameFile<DiskFile>>, FrameError> {
        let mut frame = lock(&self.frame);
        if !frame.store.is_writable() {
            let options = frame.options;
            *frame = FrameFile::with_storage(frame.store.for_writing()?, frame.base)?;
            frame.options = options;
        }
        match Arc::ptr_eq(&frame.version, &old.version) {
            true => Ok(frame),
            false => Err(FrameError::Changed),
        }
    }

    /// See [`FrameFile::compact`]. Also after an error there can be a new version, as this
    /// takes several steps.
    pub(in crate::schunk) fn compact(
        &self,
        old: &Snapshot<DiskFile>,
        max_bytes: u64,
    ) -> Result<(Snapshot<DiskFile>, Result<Compacted, FrameError>), FrameError> {
        let mut frame = self.frame_to_change(old)?;
        let _guard = frame.store.lock_frame(true)?;
        let result = frame.compact(max_bytes);
        Ok((frame.snapshot(), result))
    }

    /// See [`FrameFile::trim`].
    pub(in crate::schunk) fn trim(&self) {
        // The next edit does it otherwise.
        let _ = lock(&self.frame).trim();
    }
}

#[cfg(test)]
thread_local! {
    /// The next change stops after the first replaced chunk, like after a failed part.
    pub(in crate::schunk) static FAIL_AFTER_FIRST_CHUNK: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
}

/// The chunks of `change` for [`FrameStore::change`].
pub(in crate::schunk) fn edit_of<'a>(change: &Change<'a>) -> Edit<'a> {
    Edit {
        replaced: borrowed(&change.edit.replaced),
        deleted: change.edit.deleted.clone(),
        inserted: borrowed(&change.edit.inserted),
        order: change.edit.order.clone(),
        ..Edit::default()
    }
}

impl Snapshot<DiskFile> {
    pub(in crate::schunk) fn is_same_version(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.version, &other.version)
    }

    /// Metadata of the file, which may not have its name any more.
    pub(in crate::schunk) fn file_metadata(&self) -> std::io::Result<std::fs::Metadata> {
        self.store.metadata()
    }

    /// Whether the file is in its place and has this version.
    pub(in crate::schunk) fn is_present(&self) -> bool {
        use super::Storage;
        self.store.is_current()
            && !matches!(
                self.version.presence_in(&*self.store, self.base),
                Ok(Presence::No) | Err(_)
            )
    }

    /// Keep other processes that ask for the lock from changing the file.
    pub(in crate::schunk) fn lock_file(&self) -> std::io::Result<FileLock<DiskFile>> {
        FileLock::new(&self.store)
    }

    pub(in crate::schunk) fn has_other_links(&self) -> bool {
        use super::Storage;
        self.store.has_other_links().unwrap_or(false)
    }

    /// The first `nchunks()` offsets. There may be more for empty chunks at the end.
    pub(in crate::schunk) fn chunk_offsets(&self) -> &[u64] {
        &self.version.offsets[..self.nchunks()]
    }
}

fn read_error(err: FrameError) -> Error {
    match err {
        FrameError::Io(err) if err.to_string().starts_with(LOCK_FAILED) => Error::lock(err),
        FrameError::Io(err) => Error::io("Failed to read a chunk of the frame")(err),
        FrameError::Changed => FRAME_CHANGED,
        FrameError::Invalid(what) => Error::Invalid(what),
        _ => Error::Frame("damaged chunk"),
    }
}

impl ChunkSource for Snapshot<DiskFile> {
    fn len(&self) -> usize {
        self.nchunks()
    }

    fn read(&self, idx: usize) -> Result<ChunkBytes, Error> {
        frame::checked_chunk(self.read_chunk(idx).map_err(read_error)?)
    }

    fn read_blocks(
        &self,
        idx: usize,
        mask_of: Option<&MaskOf<'_>>,
        reads: &dyn Reads,
    ) -> Result<StoredChunk<ChunkBytes>, Error> {
        match self
            .read_chunk_blocks(idx, mask_of, reads)
            .map_err(read_error)?
        {
            StoredChunk::Whole(chunk) => frame::checked_chunk(chunk).map(StoredChunk::Whole),
            StoredChunk::Part(part) => Ok(StoredChunk::Part(part)),
        }
    }

    fn place(&self, idx: usize) -> Option<u64> {
        let place = self.version.offsets.get(idx);
        place.copied().filter(|place| place >> 63 == 0)
    }

    fn read_header(&self, idx: usize) -> Result<ChunkHeader, Error> {
        frame::usable_header(self.chunk_header(idx).map_err(read_error)?)
    }

    fn read_headers(&self, chunks: Range<usize>) -> Result<Vec<ChunkHeader>, Error> {
        let headers = self.chunk_headers(chunks).map_err(read_error)?;
        headers.into_iter().map(frame::usable_header).collect()
    }
}
