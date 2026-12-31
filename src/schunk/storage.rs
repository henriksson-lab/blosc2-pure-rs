//! Frames in files: opening, saving, and keeping an attached one up to date.

use super::*;
use frame_file::{edit_of, DiskFile, Edit, FrameError, FrameStore, Snapshot, REWRITE_LIMIT};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum FrameStorage {
    Contiguous,
    Sparse,
}

#[derive(Clone, Debug)]
pub(super) struct AttachedFrame {
    pub(super) path: PathBuf,
    pub(super) storage: FrameStorage,
    pub(super) offset: u64,
    /// `None` if locking is off.
    pub(super) lock: Option<Arc<FrameLock>>,
    /// Who may change the frame next.
    pub(super) turns: Arc<WriterTurns>,
}

impl AttachedFrame {
    pub(super) fn new(
        path: &Path,
        storage: FrameStorage,
        offset: u64,
        lock: Option<Arc<FrameLock>>,
    ) -> Self {
        Self {
            path: path.to_path_buf(),
            storage,
            offset,
            lock,
            turns: WriterTurns::of_file(path),
        }
    }
}

/// The frame that a schunk was read from, handed out again while it still holds
/// the same data.
#[derive(Clone, Debug)]
pub(super) struct BorrowedFrame {
    data: Arc<Vec<u8>>,
    /// Fixed-size and variable-length metalayers stored in the frame. The ones
    /// of the schunk are public, so they may be edited without telling us.
    metalayers: Arc<(Vec<Metalayer>, Vec<Metalayer>)>,
}

/// What a frame said that a schunk was read from. It holds until the first change.
#[derive(Debug)]
pub(super) struct ReadFrame {
    pub(super) offsets: Vec<u64>,
    /// Not known to the user if the frame was copied from a buffer.
    pub(super) frame_len: Option<u64>,
}

/// An attached frame as it was last written or read.
#[derive(Clone, Debug)]
pub(super) enum Stored {
    InPlace(ContiguousFrame),
    Sparse(Arc<frame::SparseFrame>),
}

impl Stored {
    /// Place of each chunk. Frames without data have none.
    pub(super) fn offsets(&self) -> &[u64] {
        match self {
            Self::InPlace(frame) => frame.snapshot.chunk_offsets(),
            Self::Sparse(frame) => &frame.stored.offsets,
        }
    }

    /// Where its chunks are read from.
    pub(super) fn source(&self) -> Arc<dyn ChunkSource> {
        match self {
            Self::InPlace(frame) => frame.source(),
            Self::Sparse(frame) => frame.clone(),
        }
    }

    pub(super) fn header_len(&self) -> usize {
        match self {
            Self::InPlace(frame) => frame.snapshot.header().len(),
            Self::Sparse(frame) => frame.stored.header.len(),
        }
    }

    /// Length of the frame, or of its index file if it is a sparse one.
    pub(super) fn frame_len(&self) -> u64 {
        match self {
            Self::InPlace(frame) => frame.snapshot.frame_len(),
            Self::Sparse(frame) => frame.stored.frame_len(),
        }
    }

    /// Size of the data section, with the free space in it.
    pub(super) fn data_cbytes(&self) -> u64 {
        match self {
            Self::InPlace(frame) => frame.snapshot.cbytes(),
            Self::Sparse(frame) => frame.stored.data_cbytes,
        }
    }
}

/// A contiguous frame file at one time. All chunks stay in it.
#[derive(Clone, Debug)]
pub(super) struct ContiguousFrame {
    store: Arc<FrameStore>,
    snapshot: Snapshot<DiskFile>,
    /// The same as `snapshot`.
    source: Arc<dyn ChunkSource>,
}

impl ContiguousFrame {
    pub(super) fn open(frame: &AttachedFrame) -> Result<Self, FrameError> {
        let lock = frame.lock.clone();
        let store = Arc::new(FrameStore::open(&frame.path, frame.offset, lock)?);
        let snapshot = store.snapshot();
        Ok(Self {
            store,
            source: Arc::new(snapshot.clone()),
            snapshot,
        })
    }

    fn with_snapshot(&self, snapshot: Snapshot<DiskFile>) -> Self {
        Self {
            store: self.store.clone(),
            source: Arc::new(snapshot.clone()),
            snapshot,
        }
    }

    /// Damage of single chunks is an error when they are read, but nothing can be at a
    /// place without room for a chunk.
    fn check_offsets(&self) -> Result<(), Error> {
        let end = self.snapshot.cbytes();
        let is_right = |&offset: &u64| {
            offset >> 63 != 0 || offset.saturating_add(BLOSC_EXTENDED_HEADER_LENGTH as u64) <= end
        };
        match self.snapshot.chunk_offsets().iter().all(is_right) {
            true => Ok(()),
            false => Err(Error::Frame("chunk offset out of bounds")),
        }
    }

    pub(super) fn source(&self) -> Arc<dyn ChunkSource> {
        self.source.clone()
    }

    /// See [`Schunk::compact`]. Also returns what the frame is now, whether or not this went
    /// well.
    pub(super) fn compact(
        &self,
        path: &Path,
        max_bytes: u64,
    ) -> Result<(Self, Result<Compacted, Error>), Error> {
        let compact = || {
            let mut options = std::fs::OpenOptions::new();
            let (file, _change) = open_frame_file_for_change(path, options.read(true))?;
            let _lock = lock_frame_for_writing(&file);
            let compacted = self.store.compact(&self.snapshot, max_bytes);
            let _ = std::fs::metadata(path).map(|m| FileIdentity::of_written(&m));
            compacted.map_err(StoreError::from)
        };
        let (snapshot, result) = compact().map_err(message_of)?;
        let result = result.map_err(|err| message_of(err.into()));
        Ok((self.with_snapshot(snapshot), result))
    }

    pub(super) fn is_same_version(&self, other: &Self) -> bool {
        self.snapshot.is_same_version(&other.snapshot)
    }

    /// What the file has now, or `None` if that is still the same.
    pub(super) fn refreshed(&self) -> Result<Option<Self>, Error> {
        let snapshot = self
            .store
            .refresh(&self.snapshot)
            .map_err(|err| match err {
                FrameError::Io(err) => Error::io("Failed to open the attached frame")(err),
                FrameError::Changed => FRAME_CHANGED,
                _ => Error::Changed("Somebody else changed the frame, and it cannot be read now"),
            })?;
        Ok(snapshot.map(|snapshot| self.with_snapshot(snapshot)))
    }

    /// Give back what only old chunks needed at the end of the file.
    pub(super) fn trim(&self) {
        self.store.trim();
    }
}

/// What is known about all chunks of a frame without reading them. Only the headers of the
/// first and last ones are looked at. Damaged ones are for whoever reads them, so the only
/// error is that somebody else changed the frame meanwhile.
fn totals_of(frame: &Stored) -> Result<Totals, Error> {
    let source = frame.source();
    let offsets = frame.offsets();
    let nchunks = source.len();
    let Some(last) = nchunks.checked_sub(1) else {
        return Ok(Totals::default());
    };
    let (frame_header, nbytes, chunksize) = match frame {
        Stored::InPlace(frame) => {
            let snapshot = &frame.snapshot;
            (snapshot.header(), snapshot.nbytes(), snapshot.chunksize())
        }
        Stored::Sparse(frame) => {
            let stored = &frame.stored;
            (&stored.header[..], stored.nbytes(), stored.chunksize())
        }
    };
    let is_stored = |idx: usize| offsets[idx] >> 63 == 0;
    let header = |idx: usize| match source.read_header(idx) {
        Err(err @ Error::Changed(_)) => Err(err),
        header => Ok(header.ok()),
    };
    let last_header = match is_stored(last) {
        true => header(last)?,
        false => None,
    };
    let last_stored = last_header.map(|header| header.nbytes.max(0) as usize);
    let left = nbytes - last as i64 * chunksize as i64;
    let left = usize::try_from(left).unwrap_or(0);
    let (regular_nbytes, last_nbytes) = match (chunksize, last_stored) {
        // C can move the smaller chunk away from the end.
        (1.., Some(found)) if found != left => (0, found),
        (1.., _) if nchunks == 1 => (left, left),
        (1.., _) => (chunksize, left),
        (0, Some(found)) if nchunks == 1 => (found, found),
        (0, found) => (0, found.unwrap_or(0)),
    };
    // C also sets the flag if only the sizes of the chunks differ.
    let has_flag = frame_header[25] & FRAME_VL_BLOCKS != 0;
    let vlblocks = has_flag && is_stored(0) && header(0)?.is_none_or(|header| header.vl_blocks());
    Ok(Totals {
        nchunks,
        nbytes,
        cbytes: frame.data_cbytes() as i64,
        regular_nbytes,
        last_nbytes,
        vlblocks,
    })
}

/// How a frame is laid out, and a sparse one as it was last written or read. Changes use
/// that to write only what is new, after checking that the files are still the same.
#[derive(Clone, Debug)]
pub(super) struct StoredFrame {
    /// `None` if the next change has to write all of it.
    pub(super) file: Option<FileIdentity>,
    /// The index file, to notice changes by others.
    pub(super) index: Option<IndexFile>,
    pub(super) header: Vec<u8>,
    /// Offsets chunk and trailer.
    pub(super) tail: Vec<u8>,
    /// Place of each chunk. Frames without data have none.
    pub(super) offsets: Vec<u64>,
    /// Size of all chunks.
    pub(super) data_cbytes: u64,
    pub(super) is_sparse: bool,
}

impl StoredFrame {
    /// Length of the frame, or of its index file if it is a sparse one.
    pub(super) fn frame_len(&self) -> u64 {
        let index_len = (self.header.len() + self.tail.len()) as u64;
        match self.is_sparse {
            true => index_len,
            false => index_len + self.data_cbytes,
        }
    }

    /// See [`FrameInfo::special_typesize`].
    pub(super) fn special_typesize(&self) -> usize {
        frame::special_offset_typesize(self.number_at(48), self.number_at(58))
    }

    /// The offsets that are places, or IDs of chunks.
    pub(super) fn ids(&self) -> impl Iterator<Item = u64> + '_ {
        let offsets = self.offsets.iter().copied();
        offsets.filter(|&offset| frame::special_type_from_offset(offset).is_none())
    }

    pub(super) fn nbytes(&self) -> i64 {
        i64::from_be_bytes(self.header[30..38].try_into().unwrap())
    }

    /// 0 for chunks of different sizes.
    pub(super) fn chunksize(&self) -> usize {
        self.number_at(58).max(0) as usize
    }

    pub(super) fn blocksize(&self) -> i32 {
        self.number_at(53)
    }

    pub(super) fn spec(&self) -> frame::FrameChunkSpec {
        frame::FrameChunkSpec {
            typesize: self.number_at(48),
        }
    }

    fn number_at(&self, at: usize) -> i32 {
        i32::from_be_bytes(self.header[at..at + 4].try_into().unwrap())
    }
}

/// Make a change of the attached `frame`. `old` is what is known about it, or `None` for a
/// new one.
pub(super) fn store_frame(
    frame: &AttachedFrame,
    old: Option<Stored>,
    change: &Change<'_>,
) -> Result<Stored, Error> {
    let written = validate_info(&change.info).map_err(StoreError::from);
    let written = written.and_then(|()| match (frame.storage, old) {
        (FrameStorage::Contiguous, Some(Stored::InPlace(old))) => {
            change_contiguous_frame(frame, &old, change).map(Stored::InPlace)
        }
        (FrameStorage::Contiguous, _) => {
            let parts = frame::FrameParts::new(change.info, change.chunks, Some(change.edit));
            replace_contiguous_frame(&parts, &frame.path, frame.offset)?;
            Ok(Stored::InPlace(ContiguousFrame::open(frame)?))
        }
        (FrameStorage::Sparse, old) => {
            let old = match &old {
                Some(Stored::Sparse(old)) => Some(&**old),
                _ => None,
            };
            let stored = frame::store_sframe(frame, old, change)?;
            // The caller has the exclusive lock already.
            if let Some(guard) = frame.lock.as_ref().and_then(|lock| lock.shared().ok()) {
                stored.has_looked(&guard);
            }
            Ok(Stored::Sparse(Arc::new(stored)))
        }
    });
    written.map_err(message_of)
}

fn message_of(err: StoreError) -> Error {
    match err {
        StoreError::Locked => FRAME_LOCKED,
        StoreError::Changed => FRAME_CHANGED,
        StoreError::NoRoom => NO_ROOM,
        StoreError::TooLarge => TOO_LARGE,
        StoreError::HasLinks => HAS_LINKS,
        StoreError::ReadOnly => READ_ONLY,
        StoreError::PartlyWritten => Error::PartlyWritten,
        StoreError::Other(err) => err,
        StoreError::Io(err) => Error::io("Failed to write attached frame")(err),
    }
}

/// Write only what is new, see [`frame_file`].
fn change_contiguous_frame(
    frame: &AttachedFrame,
    old: &ContiguousFrame,
    change: &Change<'_>,
) -> Result<ContiguousFrame, StoreError> {
    let snapshot = &old.snapshot;
    if snapshot.typesize() != change.info.cparams.typesize {
        return rewrite_contiguous_frame(frame, old, change);
    }
    let edit = if change.chunks.is_of(&old.source) {
        edit_of(change)
    } else {
        // Such as chunks without data, which only are in memory.
        let new = change.edit.chunks_after(change.chunks.len());
        let new = new.enumerate().map(|(idx, chunk)| {
            let chunk = change.chunks.edited_chunk(chunk);
            Ok((
                idx,
                Cow::Owned(chunk.map_err(StoreError::Other)?.into_vec()),
            ))
        });
        Edit {
            deleted: (0..snapshot.offsets().len()).collect(),
            inserted: new.collect::<Result<_, StoreError>>()?,
            ..Edit::default()
        }
    };
    let changed = {
        let mut options = std::fs::OpenOptions::new();
        let (file, _change) = open_frame_file_for_change(&frame.path, options.read(true))?;
        let _lock = lock_frame_for_writing(&file);
        let changed = old.store.change(snapshot, change, &edit);
        // The file can be another one now. After an error it can have another time.
        let _ = std::fs::metadata(&frame.path).map(|m| FileIdentity::of_written(&m));
        changed
    };
    match changed {
        Ok(snapshot) => Ok(old.with_snapshot(snapshot)),
        Err(FrameError::NotInPlace(_)) => rewrite_contiguous_frame(frame, old, change),
        Err(err) => Err(err.into()),
    }
}

/// Put a new file in the place of the old one, if it is small and could be written to.
fn rewrite_contiguous_frame(
    frame: &AttachedFrame,
    old: &ContiguousFrame,
    change: &Change<'_>,
) -> Result<ContiguousFrame, StoreError> {
    if old.snapshot.file_metadata()?.len() > REWRITE_LIMIT {
        return Err(StoreError::TooLarge);
    }
    if old.snapshot.has_other_links() {
        return Err(StoreError::HasLinks);
    }
    let parts = frame::FrameParts::new(change.info, change.chunks, Some(change.edit));
    {
        let mut options = std::fs::OpenOptions::new();
        // Not written to, but the directory alone must not decide who may change it.
        let options = options.read(true).write(true);
        let (mut source, _change) = open_frame_file_for_change(&frame.path, options)?;
        let _file_lock = old.snapshot.lock_file()?;
        if !old.snapshot.is_present() {
            return Err(StoreError::Changed);
        }
        let old_len = declared_frame_len(&mut source, frame.offset)?;
        let old_frame = Some((source, frame.offset, old_len));
        write_contiguous_frame_file(&parts, &frame.path, old_frame)?;
    }
    Ok(ContiguousFrame::open(frame)?)
}

/// Replace the frame at `offset` in `path` and keep everything around it.
///
/// The length of the old frame always comes from the file: the one we know may be
/// wrong when somebody else changed the frame. It and the surroundings are read from
/// one open file, which stays the same even if another writer replaces the file
/// meanwhile.
fn replace_contiguous_frame(
    parts: &frame::FrameParts<'_>,
    path: &Path,
    offset: u64,
) -> std::io::Result<(StoredFrame, Option<FileIdentity>)> {
    if offset == 0 && !path.try_exists()? {
        return write_contiguous_frame_file(parts, path, None);
    }
    let (mut source, _change) =
        open_frame_file_for_change(path, std::fs::OpenOptions::new().read(true).write(true))?;
    let old_frame_len = declared_frame_len(&mut source, offset)?;
    write_contiguous_frame_file(parts, path, Some((source, offset, old_frame_len)))
}

/// Write a frame to `path`. With `old_frame`, keep everything of that file
/// but the `(file, offset, length)` part that holds the old frame.
fn write_contiguous_frame_file(
    parts: &frame::FrameParts<'_>,
    path: &Path,
    old_frame: Option<(std::fs::File, u64, u64)>,
) -> std::io::Result<(StoredFrame, Option<FileIdentity>)> {
    let path = &resolve_symlink(path);
    let (stored, staging) = stage_contiguous_frame(parts, path, old_frame)?;
    Ok((stored, staging.publish(path)?))
}

/// The part of [`write_contiguous_frame_file`] that makes the new file, next to `path`.
fn stage_contiguous_frame(
    parts: &frame::FrameParts<'_>,
    path: &Path,
    old_frame: Option<(std::fs::File, u64, u64)>,
) -> std::io::Result<(StoredFrame, ContiguousFrameStagingFile)> {
    validate_info(&parts.info)?;
    let (staging, staging_file) = ContiguousFrameStagingFile::create(path)?;
    let mut writer = BufWriter::new(staging_file);
    let mut suffix = None;
    if let Some((mut source, offset, old_frame_len)) = old_frame {
        source.rewind()?;
        std::io::copy(&mut Read::by_ref(&mut source).take(offset), &mut writer)?;
        source.seek(SeekFrom::Start(offset + old_frame_len))?;
        suffix = Some(source);
    }
    let written = parts.write_to(&mut writer)?;
    if let Some(mut source) = suffix {
        std::io::copy(&mut source, &mut writer)?;
    }
    writer.flush()?;
    drop(writer.into_inner().map_err(|err| err.into_error())?);
    Ok((written, staging))
}

pub(super) struct ContiguousFrameStagingFile {
    path: PathBuf,
    cleanup: bool,
}

impl ContiguousFrameStagingFile {
    /// Create a new staging file next to `target`, taking over the permissions
    /// of the file it is going to replace.
    pub(super) fn create(target: &Path) -> std::io::Result<(Self, std::fs::File)> {
        let parent = target.parent().unwrap_or_else(|| Path::new("."));
        let old = std::fs::metadata(target).ok().filter(|m| m.is_file());
        let mut options = std::fs::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        if old.is_some() {
            // Nobody else may open it before it has the permissions of the old one.
            std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
        }
        for attempt in 0..1000u32 {
            let path = parent.join(staging_name(target, "frame", "tmp", attempt));
            let file = match options.open(&path) {
                Ok(file) => file,
                Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => continue,
                Err(err) => return Err(err),
            };
            let staging = Self {
                path,
                cleanup: true,
            };
            if let Some(old) = old {
                let _ = file.set_permissions(old.permissions());
            }
            return Ok((staging, file));
        }
        Err(std::io::Error::new(
            std::io::ErrorKind::AlreadyExists,
            "could not create unique contiguous frame staging file",
        ))
    }

    #[cfg(unix)]
    pub(super) fn path(&self) -> &Path {
        &self.path
    }

    /// Put the file in place. Returns its identity, which renaming does not change.
    pub(super) fn publish(mut self, target: &Path) -> std::io::Result<Option<FileIdentity>> {
        let metadata = std::fs::metadata(&self.path)?;
        let identity = FileIdentity::of_written(&metadata);
        FrameVersion::publish(&metadata, target);
        std::fs::rename(&self.path, target)?;
        if cfg!(not(unix)) {
            // For handles that got the old file since then.
            FrameVersion::publish(&metadata, target);
        }
        self.cleanup = false;
        Ok(identity)
    }
}

impl Drop for ContiguousFrameStagingFile {
    fn drop(&mut self) {
        if self.cleanup {
            let _ = std::fs::remove_file(&self.path);
        }
    }
}

/// Read parts of the frame at `offset` that must belong together. The caller keeps this
/// process from changing `file`, but another one can do so. It starts again then: each
/// change shows in the start of the header.
pub(super) fn read_unchanged_frame<T>(
    file: &mut std::fs::File,
    offset: u64,
    mut read: impl FnMut(&mut std::fs::File) -> Result<T, Error>,
) -> Result<T, Error> {
    let start = |file: &mut std::fs::File| {
        let mut start = [0; frame::FRAME_HEADER_MIN_LEN];
        let read = frame::read_exact_at(file, offset, &mut start, "");
        read.is_ok().then_some(start)
    };
    for attempt in 0..20 {
        std::thread::sleep(Duration::from_millis(attempt));
        let before = start(file);
        let result = read(file);
        if start(file) == before {
            return result;
        }
    }
    Err(Error::Changed("Another process keeps changing the frame"))
}

/// Length of the frame at `offset`. The file may be replaced at any time, so
/// whoever needs more of it has to go on with the same `file`.
pub(super) fn declared_frame_len(file: &mut std::fs::File, offset: u64) -> std::io::Result<u64> {
    let file_len = file.metadata()?.len();
    if offset > file_len {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "Frame offset beyond end of file",
        ));
    }
    let remaining = file_len - offset;
    let prefix_len = usize::try_from(remaining.min(frame::FRAME_HEADER_MIN_LEN as u64))
        .map_err(|_| std::io::Error::new(std::io::ErrorKind::InvalidData, "Frame too large"))?;
    let mut prefix = vec![0u8; prefix_len];
    frame::read_exact_at(file, offset, &mut prefix, "Failed to read frame")
        .map_err(std::io::Error::other)?;
    let frame_len = frame::declared_frame_size_prefix(&prefix).ok_or_else(|| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "Invalid frame: missing declared frame size",
        )
    })?;
    if frame_len < frame::FRAME_HEADER_MIN_LEN || frame_len as u64 > remaining {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "Invalid frame size",
        ));
    }
    Ok(frame_len as u64)
}

fn read_declared_frame_from_reader_at<R: Read + Seek>(
    reader: &mut R,
    offset: u64,
) -> Result<Vec<u8>, Error> {
    let end = reader
        .seek(SeekFrom::End(0))
        .map_err(Error::io("Failed to seek to frame end"))?;
    if offset > end {
        return Err(Error::Invalid("Frame offset beyond end of reader"));
    }
    let remaining = end - offset;
    reader
        .seek(SeekFrom::Start(offset))
        .map_err(Error::io("Failed to seek to frame"))?;
    let remaining_usize = usize::try_from(remaining)
        .map_err(|_| Error::TooLarge("Frame is too large for this platform"))?;
    let mut prefix = vec![0u8; remaining_usize.min(frame::FRAME_HEADER_MIN_LEN)];
    let mut read = 0usize;
    while read < prefix.len() {
        match reader
            .read(&mut prefix[read..])
            .map_err(Error::io("Failed to read frame"))?
        {
            0 => break,
            n => read += n,
        }
    }
    prefix.truncate(read);
    let frame_len = frame::declared_frame_size_prefix(&prefix)
        .ok_or(Error::Frame("missing declared frame size"))?;
    if frame_len > remaining_usize {
        return Err(Error::Frame("size"));
    }
    let mut frame_buf = prefix;
    resize_zeroed_fallible(&mut frame_buf, frame_len)?;
    if frame_len > read {
        reader
            .read_exact(&mut frame_buf[read..])
            .map_err(Error::io("Failed to read frame"))?;
    }
    Ok(frame_buf)
}

impl Schunk {
    /// Serialize to a contiguous frame in memory (b2frame format).
    ///
    /// This gives an error if chunks of an attached frame cannot be read, or if metalayers
    /// that were edited directly do not fit in a frame. See
    /// [`frame::write_frame_to_writer`] for frames that are too large for memory.
    pub fn to_contiguous_frame(&self) -> Result<Vec<u8>, Error> {
        Ok(frame::write_frame(self)?)
    }

    /// Return the C-style frame length estimate.
    ///
    /// Attached schunks report the current attached frame length. Unattached
    /// schunks match `blosc2_schunk_frame_len`: compressed data bytes plus the
    /// offsets table size.
    pub fn frame_len(&self) -> Result<i64, Error> {
        let known = match (&self.attached_frame, &self.read_from) {
            (Some(_), _) => self.stored_frame().map(|stored| stored.frame_len()),
            (None, Some(read)) if self.is_current() => read.frame_len,
            _ => None,
        };
        if let Some(frame_len) = known {
            return i64::try_from(frame_len).map_err(|_| Error::TooLarge("Frame too large"));
        }
        let offsets_len = self
            .nchunks()
            .checked_mul(std::mem::size_of::<i64>() as i64)
            .ok_or(Error::TooLarge("Frame too large"))?;
        let cbytes = match self.is_current() {
            true => self.cbytes,
            false => self.last_contents().totals().cbytes,
        };
        cbytes
            .checked_add(offsets_len)
            .ok_or(Error::TooLarge("Frame too large"))
    }

    /// Return the exact serialized contiguous frame length in bytes.
    pub fn serialized_frame_len(&self) -> Result<i64, Error> {
        let present = self.present()?;
        let schunk = present.get(self);
        let contents = schunk.last_contents();
        let layout = schunk.frame_parts(&contents).layout(false);
        let layout = layout.map_err(Error::io("Failed to read the chunks"))?;
        i64::try_from(layout.frame_len()).map_err(|_| Error::TooLarge("Frame too large"))
    }

    /// The frame this schunk was read from if it still holds the same data.
    pub(super) fn borrowed_contiguous_frame(&self) -> Option<&[u8]> {
        let borrowed = self.borrowed_frame.as_ref()?;
        let is_same = self.storage == FrameStorage::Contiguous
            && self.is_current()
            && borrowed.metalayers.0 == self.metalayers
            && borrowed.metalayers.1 == self.vlmetalayers;
        is_same.then_some(borrowed.data.as_slice())
    }

    /// Deserialize from a contiguous frame buffer.
    pub fn from_contiguous_frame(data: &[u8]) -> Result<Self, Error> {
        frame::read_frame(data)
    }

    /// Forget the length of the frame that this was read from.
    pub(super) fn detach_frame_metadata(&mut self) {
        let read = self.read_from.take().and_then(Arc::into_inner);
        self.read_from = read.map(|read| {
            Arc::new(ReadFrame {
                frame_len: None,
                ..read
            })
        });
    }

    /// Deserialize from an owned contiguous frame buffer and keep that buffer, so
    /// that [`blosc2_schunk_to_buffer`] can return it as long as nothing changes.
    pub fn from_owned_contiguous_frame(data: Vec<u8>) -> Result<Self, Error> {
        let mut schunk = frame::read_frame(&data)?;
        let metalayers = Arc::new((schunk.metalayers.clone(), schunk.vlmetalayers.clone()));
        schunk.borrowed_frame = Some(BorrowedFrame {
            data: Arc::new(data),
            metalayers,
        });
        Ok(schunk)
    }

    /// Write to a file in b2frame format.
    ///
    /// An existing file is replaced once the new one is complete, even if it is
    /// read-only. Other hard links to it keep the old content.
    ///
    /// Between [`Self::begin_updates`] and [`Self::end_updates`] it is an error to save a
    /// schunk over its own frame.
    pub fn to_file(&self, path: impl AsRef<Path>) -> Result<(), Error> {
        self.write_contiguous_frame_path(path).map(|_| ())
    }

    /// [`Self::to_file`] which returns the length of the frame.
    pub fn write_contiguous_frame_path(&self, path: impl AsRef<Path>) -> Result<i64, Error> {
        let path = normalized_path(path.as_ref());
        let target = &resolve_symlink(path.as_ref());
        let write = |schunk: &Self| {
            let contents = schunk.last_contents();
            stage_contiguous_frame(&schunk.frame_parts(&contents), target, None)
        };
        let publish = |(stored, staging): (_, ContiguousFrameStagingFile)| {
            staging.publish(target).map(|_| stored)
        };
        let stored: StoredFrame = self.replace_frame(path.as_ref(), false, write, publish)?;
        i64::try_from(stored.frame_len()).map_err(|_| Error::TooLarge("Frame too large"))
    }

    /// Append this schunk as a contiguous frame to `path`.
    ///
    /// Returns the byte offset where the frame starts.
    pub fn append_contiguous_frame_file(&self, path: impl AsRef<Path>) -> Result<u64, Error> {
        let path = normalized_path(path.as_ref());
        let path = path.as_ref();
        let own_lock = self.lock_of(path, false)?.filter(|(_, is_own)| *is_own);
        if own_lock.is_none() && self.frame_lock().is_some() {
            // The frame is written to another file first, so that not both are locked at once.
            let target = &resolve_symlink(path);
            let (staging, staged) = ContiguousFrameStagingFile::create(target)?;
            {
                let present = self.present_to_save()?;
                let schunk = present.get(self);
                let contents = schunk.last_contents();
                let mut writer = BufWriter::new(staged);
                let parts = schunk.frame_parts(&contents);
                validate_info(&parts.info)?;
                parts.write_to(&mut writer)?;
                writer.flush()?;
            }
            return self.append_to_file(path, |out| {
                let mut staged = std::fs::File::open(&staging.path)?;
                std::io::copy(&mut staged, out).map(|_| ())
            });
        }
        self.append_to_file(path, |out| {
            let present = self.present_to_save()?;
            let schunk = present.get(self);
            let contents = schunk.last_contents();
            schunk.frame_parts(&contents).write_to(out).map(|_| ())
        })
    }

    /// Append what `write` writes to a file with frames. Returns where it starts.
    fn append_to_file(
        &self,
        path: &Path,
        write_frame: impl FnOnce(&mut BufWriter<&std::fs::File>) -> std::io::Result<()>,
    ) -> Result<u64, Error> {
        validate_info(&self.frame_info())?;
        let _guard = self.lock_to_replace(path, false)?;
        let mut options = std::fs::OpenOptions::new();
        options.create(true).append(true).read(true);
        // Not while another thread changes a frame in the file.
        let (file, _change) = open_frame_file_for_change(path, &options)?;
        let _lock = lock_frame_for_writing(&file);
        let metadata = file.metadata()?;
        let offset = metadata.len();
        if offset == 0 {
            // It may just have been created.
            FrameVersion::publish(&metadata, path);
        }
        let write = || {
            let mut writer = BufWriter::new(&file);
            write_frame(&mut writer)?;
            writer.flush()
        };
        // Do not leave a part of the frame behind.
        let written = write().inspect_err(|_| {
            let _ = file.set_len(offset);
        });
        let _ = file.metadata().map(|m| FileIdentity::of_written(&m));
        written?;
        Ok(offset)
    }

    /// Write to a sparse frame directory.
    pub fn write_sparse_frame_dir(&self, path: impl AsRef<Path>) -> Result<(), Error> {
        let path = normalized_path(path.as_ref());
        Ok(frame::write_sframe_dir(self, path.as_ref())?)
    }

    /// Write this super-chunk using its current frame storage kind.
    pub fn save(&self, path: impl AsRef<Path>) -> Result<(), Error> {
        match self.storage {
            FrameStorage::Contiguous => self.write_contiguous_frame_path(path).map(|_| ()),
            FrameStorage::Sparse => self.write_sparse_frame_dir(path),
        }
    }

    /// Open a b2frame file or sparse frame directory.
    ///
    /// The chunks of a contiguous frame stay in the file and are read when they are used, so
    /// opening it takes only its index and metadata. Only if the chunks may have different
    /// sizes and C wrote them, their headers are read, too. A damaged chunk gives an error
    /// when it is used. Sparse frames are read into memory.
    ///
    /// Changes of the returned schunk are written to the file at once. If somebody else
    /// changed the frame meanwhile, like another process or another schunk of the same file,
    /// the change is made to what the file has now, see [`Self::refresh`]. Two processes
    /// should only write at the same time with file locking, see [`Self::open_with`]: one of
    /// them can get an error otherwise. Whatever else is in the file is kept.
    ///
    /// A contiguous frame is changed in place, see [`frame_file`]: only new chunks, the
    /// index and the metadata are written, where the present version of the frame has
    /// nothing. So the file has free space, which `cbytes` and [`Self::frame_len`]
    /// include, and which later changes use. If the process is killed or a write fails,
    /// the file has the frame from before or after the change. Only replacing more than
    /// 48 MB of chunks at once is done in parts, if they keep their size. After a power
    /// failure the file may not be readable.
    ///
    /// Up to 64 MB the file is written as a whole and then replaced if fixed metalayers are
    /// added, which is only possible without chunks, or if other data follow the frame and
    /// leave no room. In a larger file such changes give an error, and also if the file has
    /// other hard links, as these show all changes.
    ///
    /// A sparse frame directory is missing for a moment while it is replaced. Opening it
    /// waits for that, also if another process does it, and starts again if the
    /// directory was replaced meanwhile, so that all chunks belong together. This gives
    /// up with an error if it happens for more than about a second. Other programs, like
    /// C-Blosc2, may fail to open the directory in that moment. On systems other than
    /// Unix, a replacement is only noticed by the size and time of its index file.
    /// If a crash left the old version of a missing directory next to it, as
    /// `.name.old.0`, each attempt to open it takes about 0.2 seconds to fail.
    ///
    /// The files of chunks that were replaced or removed go when no handle in this process
    /// needs them any more. If another process has the [`FrameLock`] then, dropping the last
    /// handle can wait for up to 10 seconds, like a change. If that is not enough, the files
    /// stay in the directory, where they only take space.
    ///
    /// Changing a file or a directory without the permission to write to it is an error.
    ///
    /// After an operation that failed, C can leave a frame whose header describes
    /// fewer chunks than the file holds. Like C, this then shows what the header says,
    /// without an error, and the next change that rewrites the frame drops the rest.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, Error> {
        Self::open_with(path, 0, StdioParams::default())
    }

    /// Open the frame at `offset` in a b2frame file or in the index file of a sparse frame
    /// directory, like [`Self::open`].
    ///
    /// With locking on, see [`FrameLock`], other processes that use the lock can change the
    /// frame at the same time. Each change of the returned schunk is made to what is there
    /// then, and reading chunks gives those of the present frame. What does not read any, like
    /// [`Self::nchunks`] and the metalayers, shows the frame from the last change through
    /// this schunk or the last [`Self::refresh`].
    pub fn open_with(
        path: impl AsRef<Path>,
        offset: u64,
        params: StdioParams,
    ) -> Result<Self, Error> {
        let path = normalized_path(path.as_ref());
        let path = path.as_ref();
        let (is_sparse, lock) = match params.is_locking() {
            false => (is_frame_dir(path), None),
            true => {
                let is_sparse =
                    wait_for_frame(path, offset).map_err(Error::io("Failed to open frame"))?;
                let lock = FrameLock::new(path, is_sparse).map_err(Error::lock)?;
                (is_sparse, Some(lock))
            }
        };
        let storage = match is_sparse {
            true => FrameStorage::Sparse,
            false => FrameStorage::Contiguous,
        };
        Self::open_attached(AttachedFrame::new(path, storage, offset, lock))
    }

    fn open_attached(frame: AttachedFrame) -> Result<Self, Error> {
        let guard = frame.lock.as_ref().map(FrameLock::shared).transpose();
        let _guard = guard.map_err(Error::lock)?;
        let mut schunk = match frame.storage {
            FrameStorage::Contiguous => {
                let open = || {
                    let file = ContiguousFrame::open(&frame).map_err(|err| match err {
                        FrameError::Io(err) => Error::io("Failed to read file")(err),
                        FrameError::Corrupt(what) => Error::Frame(what),
                        FrameError::Changed => FRAME_CHANGED,
                        err => Error::io("Failed to read file")(std::io::Error::other(err)),
                    })?;
                    Self::from_contiguous_file(&file)
                };
                let mut tries = 1..=3;
                // Without locks, somebody else can change it meanwhile, or cut free space off.
                let is_changed = |err: &Error| match err {
                    Error::Changed(_) => true,
                    Error::Io { source, .. } => source.kind() == std::io::ErrorKind::UnexpectedEof,
                    _ => false,
                };
                loop {
                    match open() {
                        Err(err) if is_changed(&err) && tries.next().is_some() => {}
                        result => break result?,
                    }
                }
            }
            FrameStorage::Sparse => Self::from_sparse_dir(&frame)?,
        };
        schunk.storage = frame.storage;
        schunk.attached_frame = Some(frame);
        Ok(schunk)
    }

    /// Everything but the attached path. This reads no chunks.
    pub(super) fn from_contiguous_file(frame: &ContiguousFrame) -> Result<Self, Error> {
        let snapshot = &frame.snapshot;
        frame.check_offsets()?;
        let schunk = frame::schunk_from_header(snapshot.header(), snapshot.trailer())?;
        schunk.with_stored_frame(Stored::InPlace(frame.clone()))
    }

    /// The same for a sparse frame.
    pub(super) fn from_sparse_dir(frame: &AttachedFrame) -> Result<Self, Error> {
        let guard = frame.lock.as_ref().map(FrameLock::shared).transpose();
        let guard = guard.map_err(Error::lock)?;
        let mut tries = 1..=3;
        loop {
            let (stored, schunk) = frame::SparseFrame::open(&frame.path, frame.offset)?;
            if let Some(guard) = &guard {
                stored.has_looked(guard);
            }
            let result = schunk.with_stored_frame(Stored::Sparse(Arc::new(stored)));
            // Without locks, somebody else can take chunks away that this looks at.
            match result {
                Err(err) if err == FRAME_CHANGED && tries.next().is_some() => {}
                result => return result,
            }
        }
    }

    /// Add the chunks to what the metadata of a frame say. They stay where they are, and
    /// damaged ones are errors once they are used.
    fn with_stored_frame(mut self, stored: Stored) -> Result<Self, Error> {
        let source = stored.source();
        let has_chunksize = match &stored {
            Stored::InPlace(frame) => frame.snapshot.chunksize() > 0,
            Stored::Sparse(frame) => frame.stored.chunksize() > 0,
        };
        if !has_chunksize {
            // Without a size no version of the format has marks for chunks in the index.
            let marks = (0..source.len()).filter(|&idx| stored.offsets()[idx] >> 63 != 0);
            for idx in marks {
                source.read_header(idx)?;
            }
        }
        let contents = Contents::stored(source, totals_of(&stored)?);
        self.set_totals(contents.totals());
        self.backing = Backing::new(Arc::new(contents), Some(stored));
        Ok(self)
    }

    /// Open a b2frame file starting at `offset` bytes into `path`.
    ///
    /// This is useful for files containing multiple concatenated frames or an
    /// embedded frame preceded by an application-specific prefix. Changes are
    /// written back as described for [`Self::open`].
    pub fn open_frame_at(path: impl AsRef<Path>, offset: u64) -> Result<Self, Error> {
        Self::open_with(path, offset, StdioParams::default())
    }

    /// Open a contiguous frame from any reader/seek source at `offset`.
    ///
    /// This mirrors the common custom-I/O path in C-Blosc2 while keeping Rust's
    /// public API generic over `Read + Seek`.
    pub fn read_frame_from_reader_at<R: Read + Seek>(
        mut reader: R,
        offset: u64,
    ) -> Result<Self, Error> {
        reader
            .seek(SeekFrom::Start(offset))
            .map_err(Error::io("Failed to seek to frame"))?;
        let data = read_declared_frame_from_reader_at(&mut reader, offset)?;
        Self::from_contiguous_frame(&data)
    }

    /// Open a sparse frame directory.
    pub fn open_sparse_frame(path: impl AsRef<Path>) -> Result<Self, Error> {
        let path = normalized_path(path.as_ref());
        let path = path.as_ref();
        if is_frame_dir(path) {
            return Self::open_with(path, 0, StdioParams::default());
        }
        Self::open_attached(AttachedFrame::new(path, FrameStorage::Sparse, 0, None))
    }

    /// Open a b2frame file or sparse frame directory lazily, keeping compressed chunks on disk until read.
    pub fn open_lazy_frame(path: impl AsRef<Path>) -> Result<LazySchunk, Error> {
        LazySchunk::open_with(path, 0, StdioParams::default())
    }

    /// Open a contiguous frame lazily from `offset` bytes in a file.
    pub fn open_lazy_frame_at(path: impl AsRef<Path>, offset: u64) -> Result<LazySchunk, Error> {
        LazySchunk::open_with(path, offset, StdioParams::default())
    }

    /// Open a sparse frame directory lazily.
    pub fn open_lazy_sparse_frame(path: impl AsRef<Path>) -> Result<LazySchunk, Error> {
        let path = normalized_path(path.as_ref());
        let path = path.as_ref();
        if is_frame_dir(path) {
            return LazySchunk::open_with(path, 0, StdioParams::default());
        }
        frame::read_lazy_sframe_dir(path)
    }

    pub(crate) fn storage(&self) -> FrameStorage {
        self.storage
    }

    pub(crate) fn set_storage(&mut self, storage: FrameStorage) {
        self.storage = storage;
    }

    /// The lock to take for replacing the frame at `path`, if there is one and locking is on,
    /// and whether this schunk has the same frame.
    fn lock_of(
        &self,
        path: &Path,
        is_sparse: bool,
    ) -> std::io::Result<Option<(Arc<FrameLock>, bool)>> {
        let own = self.frame_on_disk().and_then(|frame| frame.lock.as_ref());
        if own.is_none() && !StdioParams::default().is_locking() || !path.exists() {
            return Ok(None);
        }
        let lock = FrameLock::new(path, is_sparse).map_err(Error::lock)?;
        Ok(match own.filter(|own| own.path() == lock.path()) {
            Some(own) => Some((own.clone(), true)),
            None => StdioParams::default().is_locking().then_some((lock, false)),
        })
    }

    fn lock_to_replace(
        &self,
        path: &Path,
        is_sparse: bool,
    ) -> std::io::Result<Option<FrameLockGuard>> {
        let lock = self.lock_of(path, is_sparse)?;
        lock.map(|(lock, _)| lock.exclusive()).transpose()
    }

    /// Put this schunk, as reading shows it, in the place of the frame at `path`. `write` makes
    /// the new file or directory next to it, and `publish` puts that in place.
    ///
    /// The frame of this schunk is only locked for the first step, and the other one only for
    /// the second. Two locks at once could wait for each other. If both are the same frame, it
    /// is locked all the time, so that no change by others is lost in between.
    pub(super) fn replace_frame<T, U>(
        &self,
        path: &Path,
        is_sparse: bool,
        write: impl FnOnce(&Self) -> std::io::Result<T>,
        publish: impl FnOnce(T) -> std::io::Result<U>,
    ) -> std::io::Result<U> {
        if self.has_open_updates() && self.is_own_frame(path) {
            // The next change could not go on with the new file.
            return Err(
                Error::NotAllowed("End the updates before saving over the attached frame").into(),
            );
        }
        let lock = self.lock_of(path, is_sparse)?;
        let own_guard = match lock {
            Some((lock, true)) => Some(lock.exclusive()?),
            _ => None,
        };
        let staged = {
            let present = self.present_to_save()?;
            write(present.get(self))?
        };
        let _guard = match own_guard {
            Some(guard) => Some(guard),
            None => self.lock_to_replace(path, is_sparse)?,
        };
        publish(staged)
    }

    fn is_own_frame(&self, path: &Path) -> bool {
        let own = self.frame_on_disk().map(|frame| frame.path.canonicalize());
        let own = own.and_then(Result::ok);
        own.is_some_and(|own| path.canonicalize().is_ok_and(|path| path == own))
    }

    /// The attached frame, or that of the viewed array.
    pub(super) fn frame_on_disk(&self) -> Option<&AttachedFrame> {
        let own = self.attached_frame.as_ref();
        own.or(self.view_parent_frame.as_ref())
    }

    /// Make this schunk a view of `parent`, writing through to its frame if any.
    pub(crate) fn set_view_parent(&mut self, parent: &Self) {
        self.view_parent_frame = parent.frame_on_disk().cloned();
    }

    pub(crate) fn is_view_of_attached_frame(&self) -> bool {
        self.view_parent_frame.is_some()
    }

    /// What a frame is made of, with the chunks from [`Self::last_contents`].
    pub(super) fn frame_parts<'a>(&'a self, contents: &'a Contents) -> frame::FrameParts<'a> {
        let info = self.metadata().frame_info(contents.totals());
        frame::FrameParts::new(info, contents, None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schunk::test_util::*;

    #[derive(Debug, PartialEq, Eq)]
    struct ChunkMutationState {
        chunks: Vec<ChunkBytes>,
        chunksize: usize,
        nbytes: i64,
        cbytes: i64,
        storage: FrameStorage,
        known_offsets: Option<Vec<u64>>,
        attached_frame: Option<PathBuf>,
        variable_chunks: bool,
        vlblocks: bool,
        decompressed: Vec<u8>,
    }

    fn chunk_mutation_state(schunk: &Schunk) -> ChunkMutationState {
        ChunkMutationState {
            chunks: schunk.stored_chunks(),
            chunksize: schunk.chunksize,
            nbytes: schunk.nbytes,
            cbytes: schunk.cbytes,
            storage: schunk.storage,
            known_offsets: schunk.known_offsets(),
            attached_frame: schunk.attached_frame.clone().map(|frame| frame.path),
            variable_chunks: schunk.variable_chunks,
            vlblocks: schunk.has_vlblocks(),
            decompressed: schunk.decompress_all().unwrap(),
        }
    }

    #[test]
    fn test_schunk_save_preserves_storage_kind() {
        let mut schunk = Schunk::new(
            CParams {
                typesize: 4,
                ..Default::default()
            },
            DParams::default(),
        );
        schunk.append_buffer(b"first chunk").unwrap();
        schunk.append_buffer(b"second chunk").unwrap();

        let dir = tempfile::tempdir().unwrap();
        let contiguous = dir.path().join("source.b2frame");
        schunk.to_file(contiguous.to_str().unwrap()).unwrap();
        let opened_contiguous = Schunk::open(contiguous.to_str().unwrap()).unwrap();
        let saved_contiguous = dir.path().join("saved.b2frame");
        opened_contiguous.save(&saved_contiguous).unwrap();
        assert!(saved_contiguous.is_file());
        assert_eq!(
            Schunk::open(saved_contiguous.to_str().unwrap())
                .unwrap()
                .decompress_all()
                .unwrap(),
            schunk.decompress_all().unwrap()
        );

        let sparse = dir.path().join("source.sframe");
        schunk.write_sparse_frame_dir(&sparse).unwrap();
        let opened_sparse = Schunk::open_sparse_frame(&sparse).unwrap();
        let saved_sparse = dir.path().join("saved.sframe");
        opened_sparse.save(&saved_sparse).unwrap();
        assert!(saved_sparse.is_dir());
        assert!(saved_sparse.join("chunks.b2frame").is_file());
        assert_eq!(
            Schunk::open_sparse_frame(&saved_sparse)
                .unwrap()
                .decompress_all()
                .unwrap(),
            schunk.decompress_all().unwrap()
        );
    }

    // The file system of macOS refuses such names.
    #[cfg(all(unix, not(target_os = "macos")))]
    #[test]
    fn test_schunk_save_preserves_non_utf8_contiguous_paths() {
        use std::ffi::OsString;
        use std::os::unix::ffi::OsStringExt;

        let mut schunk = Schunk::new(CParams::default(), DParams::default());
        schunk.append_buffer(b"payload").unwrap();
        schunk.set_storage(FrameStorage::Contiguous);

        let dir = tempfile::tempdir().unwrap();
        let path = dir
            .path()
            .join(OsString::from_vec(b"saved-\xff.b2frame".to_vec()));
        schunk.save(&path).unwrap();

        assert_eq!(
            Schunk::open_frame_at(&path, 0)
                .unwrap()
                .decompress_all()
                .unwrap(),
            b"payload"
        );
        assert!(path.is_file());
        assert!(!dir.path().join("saved-\u{fffd}.b2frame").exists());
    }

    #[test]
    fn test_attached_special_chunk_mutations_report_frame_cbytes_like_c() {
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let zeros = vec![0u8; 4096];

        let dir = tempfile::tempdir().unwrap();
        let cframe_path = dir.path().join("attached-special.b2frame");
        Schunk::new(cparams.clone(), DParams::default())
            .to_file(cframe_path.to_str().unwrap())
            .unwrap();
        let mut opened = Schunk::open(cframe_path.to_str().unwrap()).unwrap();
        opened.append_buffer(&zeros).unwrap();
        assert_eq!(
            ChunkHeader::read(&opened.stored_chunks()[0])
                .unwrap()
                .special_type(),
            BLOSC2_SPECIAL_ZERO
        );
        // No chunk is stored, but there is free space where the old trailer was.
        let frame = std::fs::read(&cframe_path).unwrap();
        let cbytes = i64::from_be_bytes(frame[39..47].try_into().unwrap());
        assert_eq!(opened.cbytes, cbytes);
        let offsets = frame_offsets_from_bytes(&frame, cbytes as usize);
        assert_eq!(
            offsets,
            [frame::encoded_special_offset(BLOSC2_SPECIAL_ZERO)]
        );
        assert_eq!(
            Schunk::open(cframe_path.to_str().unwrap())
                .unwrap()
                .decompress_all()
                .unwrap(),
            zeros
        );

        let sframe_path = dir.path().join("attached-special-sframe");
        Schunk::new(cparams, DParams::default())
            .write_sparse_frame_dir(&sframe_path)
            .unwrap();
        let mut opened = Schunk::open_sparse_frame(&sframe_path).unwrap();
        opened.append_buffer(&zeros).unwrap();
        assert_eq!(opened.cbytes, 0);
        assert!(!sframe_path.join("00000000.chunk").exists());
        let index = std::fs::read(sframe_path.join("chunks.b2frame")).unwrap();
        assert_eq!(i64::from_be_bytes(index[39..47].try_into().unwrap()), 0);
        assert_eq!(
            Schunk::open_sparse_frame(&sframe_path)
                .unwrap()
                .decompress_all()
                .unwrap(),
            zeros
        );
    }

    #[test]
    fn test_attached_contiguous_fill_repeatval_stores_every_chunk() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("repeatval-attached.b2frame");
        Schunk::new(
            CParams {
                typesize: 1,
                ..Default::default()
            },
            DParams::default(),
        )
        .to_file(path.to_str().unwrap())
        .unwrap();

        let mut opened = Schunk::open(path.to_str().unwrap()).unwrap();
        opened.fill_repeatval(10, &[7], 4).unwrap();

        let full_len = opened.stored_chunks()[0].len();
        let tail_len = opened.stored_chunks()[2].len();
        let frame = std::fs::read(&path).unwrap();
        let cbytes = i64::from_be_bytes(frame[39..47].try_into().unwrap()) as usize;
        let offsets = frame_offsets_from_bytes(&frame, cbytes);
        let first = offsets[0] as usize;
        assert_eq!(
            offsets[1..],
            [first + full_len, first + 2 * full_len].map(|at| at as u64)
        );
        assert!(cbytes >= first + 2 * full_len + tail_len);
        assert_eq!(
            Schunk::open(path.to_str().unwrap())
                .unwrap()
                .decompress_all()
                .unwrap(),
            vec![7u8; 10]
        );
    }

    #[test]
    fn test_attached_sparse_fill_repeatval_stores_every_chunk() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("repeatval-attached-sparse.b2frame");
        Schunk::new(
            CParams {
                typesize: 1,
                ..Default::default()
            },
            DParams::default(),
        )
        .write_sparse_frame_dir(&path)
        .unwrap();
        let mut opened = Schunk::open_sparse_frame(&path).unwrap();
        opened.fill_repeatval(10, &[7], 4).unwrap();

        assert!(path.join("00000000.chunk").is_file());
        assert!(path.join("00000001.chunk").is_file());
        assert!(path.join("00000002.chunk").is_file());

        let index = std::fs::read(path.join("chunks.b2frame")).unwrap();
        let cbytes = i64::from_be_bytes(index[39..47].try_into().unwrap()) as usize;
        assert_eq!(
            cbytes,
            opened
                .stored_chunks()
                .iter()
                .map(|c| c.len())
                .sum::<usize>()
        );
        assert_eq!(frame_offsets_from_bytes(&index, 0), vec![0, 1, 2]);
        assert_eq!(
            Schunk::open_sparse_frame(&path)
                .unwrap()
                .decompress_all()
                .unwrap(),
            vec![7u8; 10]
        );
        assert_eq!(
            Schunk::open_lazy_sparse_frame(&path)
                .unwrap()
                .decompress_all()
                .unwrap(),
            vec![7u8; 10]
        );
    }

    #[test]
    fn test_attached_contiguous_delete_preserves_data_section_cbytes() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("attached-delete-preserve.b2frame");
        let mut source = Schunk::new(CParams::default(), DParams::default());
        source.append_buffer(b"first-delete").unwrap();
        source.append_buffer(b"second-delete").unwrap();
        source.append_buffer(b"third-delete").unwrap();
        source.to_file(path.to_str().unwrap()).unwrap();

        let before = std::fs::read(&path).unwrap();
        let before_cbytes = i64::from_be_bytes(before[39..47].try_into().unwrap());
        let before_offsets = frame_offsets_from_bytes(&before, before_cbytes as usize);

        let mut opened = Schunk::open(path.to_str().unwrap()).unwrap();
        opened.delete_chunk(1).unwrap();

        let after = std::fs::read(&path).unwrap();
        let after_cbytes = i64::from_be_bytes(after[39..47].try_into().unwrap());
        // The free space counts, too.
        assert!(after_cbytes >= before_cbytes);
        assert_eq!(opened.cbytes, after_cbytes);
        assert_eq!(
            frame_offsets_from_bytes(&after, after_cbytes as usize),
            vec![before_offsets[0], before_offsets[2]]
        );
        assert_eq!(
            Schunk::open(path.to_str().unwrap())
                .unwrap()
                .decompress_all()
                .unwrap(),
            b"first-deletethird-delete"
        );
    }

    #[test]
    fn test_file_open_uses_declared_frame_size_with_trailing_bytes() {
        let mut schunk = Schunk::new(CParams::default(), DParams::default());
        schunk.append_buffer(b"first chunk").unwrap();
        schunk.append_buffer(b"second chunk").unwrap();

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("trailing.b2frame");
        let mut frame = schunk.to_contiguous_frame().unwrap();
        frame.extend_from_slice(b"trailing bytes after first frame");
        std::fs::write(&path, frame).unwrap();

        let eager = Schunk::open(path.to_str().unwrap()).unwrap();
        let lazy = Schunk::open_lazy_frame(&path).unwrap();
        assert_eq!(
            lazy.compressed_chunk_bytes(0).unwrap(),
            eager.chunk(0).unwrap()
        );
        let file_url = format!("file:///{}", path.display());
        let eager_from_url = Schunk::open(&file_url).unwrap();
        let lazy_from_url = Schunk::open_lazy_frame(&file_url).unwrap();
        assert_eq!(
            eager.decompress_all().unwrap(),
            schunk.decompress_all().unwrap()
        );
        assert_eq!(
            lazy.decompress_all().unwrap(),
            schunk.decompress_all().unwrap()
        );
        assert_eq!(
            eager_from_url.decompress_all().unwrap(),
            schunk.decompress_all().unwrap()
        );
        assert_eq!(
            lazy_from_url.decompress_all().unwrap(),
            schunk.decompress_all().unwrap()
        );
    }

    #[test]
    fn test_open_offset_reads_embedded_concatenated_frame() {
        let mut first = Schunk::new(CParams::default(), DParams::default());
        first.append_buffer(b"first frame").unwrap();
        let mut second = Schunk::new(CParams::default(), DParams::default());
        second.append_buffer(b"second frame").unwrap();

        let first_frame = first.to_contiguous_frame().unwrap();
        let second_offset = b"prefix".len() + first_frame.len();
        let mut file_data = b"prefix".to_vec();
        file_data.extend_from_slice(&first_frame);
        file_data.extend_from_slice(&second.to_contiguous_frame().unwrap());
        file_data.extend_from_slice(b"trailing bytes");

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("concatenated.b2frame");
        std::fs::write(&path, file_data).unwrap();

        let restored = Schunk::open_frame_at(&path, second_offset as u64).unwrap();
        let file_url = format!("file:///{}", path.display());
        let restored_from_url = Schunk::open_frame_at(&file_url, second_offset as u64).unwrap();
        assert_eq!(restored.decompress_all().unwrap(), b"second frame");
        assert_eq!(restored_from_url.decompress_all().unwrap(), b"second frame");
        let restored_from_reader = Schunk::read_frame_from_reader_at(
            std::io::Cursor::new(std::fs::read(&path).unwrap()),
            second_offset as u64,
        )
        .unwrap();
        assert_eq!(
            restored_from_reader.decompress_all().unwrap(),
            b"second frame"
        );
        assert!(Schunk::open_frame_at(&path, u64::MAX).is_err());

        let sframe = dir.path().join("offset-sframe.b2frame");
        second.write_sparse_frame_dir(&sframe).unwrap();
        let sparse_offset_zero = Schunk::open_frame_at(&sframe, 0).unwrap();
        assert_eq!(
            sparse_offset_zero.decompress_all().unwrap(),
            b"second frame"
        );
        let index_path = sframe.join("chunks.b2frame");
        let mut prefixed_index = b"prefix".to_vec();
        prefixed_index.extend_from_slice(&std::fs::read(&index_path).unwrap());
        std::fs::write(&index_path, prefixed_index).unwrap();
        let sparse_offset = Schunk::open_frame_at(&sframe, b"prefix".len() as u64).unwrap();
        assert_eq!(sparse_offset.decompress_all().unwrap(), b"second frame");
        let sparse_offset_c = blosc2_schunk_open_offset_c(&sframe, b"prefix".len() as i64);
        assert_eq!(sparse_offset_c.0, BLOSC2_ERROR_SUCCESS);
        assert_eq!(
            sparse_offset_c.1.unwrap().decompress_all().unwrap(),
            b"second frame"
        );
        let lazy_sparse_offset =
            Schunk::open_lazy_frame_at(&sframe, b"prefix".len() as u64).unwrap();
        assert_eq!(
            lazy_sparse_offset.decompress_chunk(0).unwrap(),
            b"second frame".to_vec()
        );
    }

    #[test]
    fn test_open_offset_mutations_persist_embedded_frame_and_preserve_suffix() {
        let mut target = Schunk::new(CParams::default(), DParams::default());
        target.append_buffer(b"target frame").unwrap();
        let mut following = Schunk::new(CParams::default(), DParams::default());
        following.append_buffer(b"following frame").unwrap();

        let prefix = b"application-prefix";
        let target_offset = prefix.len() as u64;
        let mut file_data = prefix.to_vec();
        file_data.extend_from_slice(&target.to_contiguous_frame().unwrap());
        file_data.extend_from_slice(&following.to_contiguous_frame().unwrap());

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("embedded-mutation.b2frame");
        std::fs::write(&path, file_data).unwrap();

        let mut opened = Schunk::open_frame_at(&path, target_offset).unwrap();
        opened.append_buffer(b"extra chunk").unwrap();

        let persisted = std::fs::read(&path).unwrap();
        assert_eq!(&persisted[..prefix.len()], prefix);
        let restored = Schunk::open_frame_at(&path, target_offset).unwrap();
        assert_eq!(
            restored.decompress_all().unwrap(),
            b"target frameextra chunk"
        );

        let following_offset = target_offset + restored.frame_len().unwrap() as u64;
        let restored_following = Schunk::open_frame_at(&path, following_offset).unwrap();
        assert_eq!(
            restored_following.decompress_all().unwrap(),
            b"following frame"
        );
    }

    #[test]
    fn test_open_lazy_offset_reads_embedded_concatenated_frame() {
        let mut first = Schunk::new(CParams::default(), DParams::default());
        first.append_buffer(b"first frame").unwrap();
        let mut second = Schunk::new(CParams::default(), DParams::default());
        second.append_buffer(b"second frame").unwrap();

        let first_frame = first.to_contiguous_frame().unwrap();
        let second_offset = b"prefix".len() + first_frame.len();
        let mut file_data = b"prefix".to_vec();
        file_data.extend_from_slice(&first_frame);
        file_data.extend_from_slice(&second.to_contiguous_frame().unwrap());
        file_data.extend_from_slice(b"trailing bytes");

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("concatenated-lazy.b2frame");
        std::fs::write(&path, file_data).unwrap();

        let lazy = Schunk::open_lazy_frame_at(&path, second_offset as u64).unwrap();
        assert_eq!(lazy.decompress_all().unwrap(), b"second frame");
        assert!(lazy.chunk_refs()[0].offset >= second_offset as u64);

        let file_url = format!("file:///{}", path.display());
        let lazy_from_url = Schunk::open_lazy_frame_at(&file_url, second_offset as u64).unwrap();
        assert_eq!(lazy_from_url.decompress_all().unwrap(), b"second frame");
        assert!(Schunk::open_lazy_frame_at(&path, u64::MAX).is_err());
    }

    #[test]
    fn test_append_file_returns_openable_frame_offsets() {
        let mut first = Schunk::new(CParams::default(), DParams::default());
        first.append_buffer(b"first appended").unwrap();
        let mut second = Schunk::new(CParams::default(), DParams::default());
        second.append_buffer(b"second appended").unwrap();

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("append.b2frame");
        let first_offset = first.append_contiguous_frame_file(&path).unwrap();
        let second_offset = second.append_contiguous_frame_file(&path).unwrap();

        assert_eq!(first_offset, 0);
        assert!(second_offset > first_offset);
        assert_eq!(
            Schunk::open_frame_at(&path, first_offset)
                .unwrap()
                .decompress_all()
                .unwrap(),
            b"first appended"
        );
        assert_eq!(
            Schunk::open_frame_at(&path, second_offset)
                .unwrap()
                .decompress_all()
                .unwrap(),
            b"second appended"
        );
    }

    #[test]
    fn test_opened_contiguous_frame_mutations_persist() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("attached.b2frame");
        frame_mutation_seed()
            .to_file(path.to_str().unwrap())
            .unwrap();

        let mut opened = Schunk::open(path.to_str().unwrap()).unwrap();
        mutate_opened_frame_schunk(&mut opened);

        assert_opened_frame_mutations_persisted(Schunk::open(path.to_str().unwrap()).unwrap());
    }

    #[test]
    #[cfg_attr(not(unix), ignore = "small sparse frames are written again there")]
    fn test_opened_sparse_offset_zero_frame_mutations_persist() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("attached-sparse-offset-zero.b2frame");
        frame_mutation_seed().write_sparse_frame_dir(&path).unwrap();

        let mut opened = Schunk::open_frame_at(&path, 0).unwrap();
        mutate_opened_frame_schunk(&mut opened);

        assert_opened_frame_mutations_persisted(Schunk::open_sparse_frame(&path).unwrap());
        assert!(path.join("chunks.b2frame").is_file());
        let index = std::fs::read(path.join("chunks.b2frame")).unwrap();
        assert_eq!(frame_offsets_from_bytes(&index, 0), vec![2, 4, 5, 3]);
        assert!(!path.join("00000000.chunk").exists());
        // An updated chunk gets a new file.
        assert!(!path.join("00000001.chunk").exists());
        assert!(path.join("00000002.chunk").is_file());
        assert!(path.join("00000003.chunk").is_file());
        assert!(path.join("00000004.chunk").is_file());
        assert!(path.join("00000005.chunk").is_file());
    }

    #[test]
    fn test_opened_sparse_nonzero_offset_frame_mutations_persist_and_preserve_index_bytes() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("attached-sparse-offset.b2frame");
        frame_mutation_seed().write_sparse_frame_dir(&path).unwrap();

        let index_path = path.join("chunks.b2frame");
        let prefix = b"sparse-index-prefix";
        let suffix = b"sparse-index-suffix";
        let original_index = std::fs::read(&index_path).unwrap();
        let mut embedded_index = prefix.to_vec();
        embedded_index.extend_from_slice(&original_index);
        embedded_index.extend_from_slice(suffix);
        std::fs::write(&index_path, embedded_index).unwrap();

        let offset = prefix.len() as u64;
        let mut opened = Schunk::open_frame_at(&path, offset).unwrap();
        mutate_opened_frame_schunk(&mut opened);

        let persisted_index = std::fs::read(&index_path).unwrap();
        assert_eq!(&persisted_index[..prefix.len()], prefix);
        assert!(persisted_index.ends_with(suffix));
        assert_opened_frame_mutations_persisted(Schunk::open_frame_at(&path, offset).unwrap());
        assert_eq!(
            frame_offsets_from_bytes(&persisted_index[prefix.len()..], 0),
            // It is always written as a whole.
            vec![0, 1, 2, 3]
        );
        assert!(path.join("00000000.chunk").is_file());
        assert!(path.join("00000001.chunk").is_file());
        assert!(path.join("00000002.chunk").is_file());
        assert!(path.join("00000003.chunk").is_file());
        assert!(!path.join("00000004.chunk").exists());
    }

    #[test]
    #[cfg_attr(not(unix), ignore = "small sparse frames are written again there")]
    fn test_opened_sparse_set_slice_gives_changed_chunks_new_ids() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("attached-sparse-set-slice.b2frame");
        let mut schunk = Schunk::new(
            CParams {
                typesize: 1,
                blocksize: 8,
                ..Default::default()
            },
            DParams::default(),
        );
        schunk.append_buffer(b"abcdefghijklmnop").unwrap();
        schunk.append_buffer(b"qrstuvwxyzABCDEF").unwrap();
        schunk.write_sparse_frame_dir(&path).unwrap();

        std::fs::rename(path.join("00000000.chunk"), path.join("00000003.chunk")).unwrap();
        std::fs::rename(path.join("00000001.chunk"), path.join("00000007.chunk")).unwrap();
        let index_path = path.join("chunks.b2frame");
        let index = std::fs::read(&index_path).unwrap();
        let header_size = i32::from_be_bytes(index[11..15].try_into().unwrap()) as usize;
        let frame_size = u64::from_be_bytes(index[16..24].try_into().unwrap()) as usize;
        let offsets_header = ChunkHeader::read(&index[header_size..]).unwrap();
        let old_offsets_end = header_size + offsets_header.cbytes as usize;
        let offsets_payload = [3u64, 7u64]
            .into_iter()
            .flat_map(u64::to_le_bytes)
            .collect::<Vec<_>>();
        let offsets_chunk = frame::build_offsets_chunk(&offsets_payload);
        let mut rewritten = index[..header_size].to_vec();
        rewritten.extend_from_slice(&offsets_chunk);
        rewritten.extend_from_slice(&index[old_offsets_end..frame_size]);
        let rewritten_len = rewritten.len() as u64;
        rewritten[16..24].copy_from_slice(&rewritten_len.to_be_bytes());
        std::fs::write(&index_path, rewritten).unwrap();

        let mut opened = Schunk::open_sparse_frame(&path).unwrap();
        assert_eq!(
            blosc2_frame_get_offsets(&opened),
            (BLOSC2_ERROR_SUCCESS, Some(vec![3, 7]))
        );
        opened.set_slice(12, b"01234567").unwrap();

        let index = std::fs::read(path.join("chunks.b2frame")).unwrap();
        assert_eq!(frame_offsets_from_bytes(&index, 0), vec![8, 9]);
        assert!(path.join("00000008.chunk").is_file());
        assert!(path.join("00000009.chunk").is_file());
        assert!(!path.join("00000003.chunk").exists());
        assert!(!path.join("00000007.chunk").exists());
        assert!(!path.join("00000000.chunk").exists());
        assert!(!path.join("00000001.chunk").exists());
        assert_eq!(
            Schunk::open_sparse_frame(&path)
                .unwrap()
                .decompress_all()
                .unwrap(),
            b"abcdefghijkl01234567uvwxyzABCDEF"
        );
    }

    #[test]
    fn test_attached_chunk_mutations_are_dropped_when_persistence_fails() {
        let raw_chunk = compress::compress_chunk(b"raw", &CParams::default()).unwrap();

        for storage in [FrameStorage::Contiguous, FrameStorage::Sparse] {
            let dir = tempfile::tempdir().unwrap();
            let missing_frame = dir.path().join("missing").join("attached.b2frame");

            let make_schunk = || {
                let mut schunk = Schunk::new(CParams::default(), DParams::default());
                schunk.append_buffer(b"alpha").unwrap();
                schunk.append_buffer(b"bravo").unwrap();
                schunk.attach(missing_frame.clone(), storage);
                let expected = chunk_mutation_state(&schunk);
                (schunk, expected)
            };

            let assert_unchanged_after_failure =
                |schunk: &Schunk, expected: &ChunkMutationState| {
                    assert_eq!(chunk_mutation_state(schunk), *expected);
                    assert_eq!(schunk.attached_frame.as_ref().unwrap().storage, storage);
                };

            let (mut schunk, expected) = make_schunk();
            assert!(schunk.append_buffer(b"charlie").is_err());
            assert_unchanged_after_failure(&schunk, &expected);

            let (mut schunk, expected) = make_schunk();
            assert!(schunk.append_chunk(&raw_chunk).is_err());
            assert_unchanged_after_failure(&schunk, &expected);

            let (mut schunk, expected) = make_schunk();
            assert!(schunk.insert_buffer(1, b"inserted").is_err());
            assert_unchanged_after_failure(&schunk, &expected);

            let (mut schunk, expected) = make_schunk();
            assert!(schunk.insert_chunk(1, &raw_chunk).is_err());
            assert_unchanged_after_failure(&schunk, &expected);

            let (mut schunk, expected) = make_schunk();
            assert!(schunk.update_buffer(0, b"updated").is_err());
            assert_unchanged_after_failure(&schunk, &expected);

            let (mut schunk, expected) = make_schunk();
            assert!(schunk.update_chunk(0, &raw_chunk).is_err());
            assert_unchanged_after_failure(&schunk, &expected);

            let (mut schunk, expected) = make_schunk();
            assert!(schunk.set_slice(1, b"Z").is_err());
            assert_unchanged_after_failure(&schunk, &expected);

            let (mut schunk, expected) = make_schunk();
            assert!(schunk.reorder_chunks(&[1, 0]).is_err());
            assert_unchanged_after_failure(&schunk, &expected);

            let (mut schunk, expected) = make_schunk();
            assert!(schunk.delete_chunk(0).is_err());
            assert_unchanged_after_failure(&schunk, &expected);

            let (mut schunk, expected) = make_schunk();
            assert_eq!(
                schunk.delete_chunk_c(0),
                i64::from(BLOSC2_ERROR_CHUNK_UPDATE)
            );
            assert_unchanged_after_failure(&schunk, &expected);
        }
    }

    #[test]
    fn test_attached_append_second_short_initial_frame_chunk_fails_like_c() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("attached-second-short.b2frame");
        let mut original = Schunk::new(
            CParams {
                typesize: 1,
                ..Default::default()
            },
            DParams::default(),
        );
        original.append_buffer(b"aaaa").unwrap();
        original.to_file(path.to_str().unwrap()).unwrap();
        let old_frame = std::fs::read(&path).unwrap();

        let mut declared_short_frame = old_frame.clone();
        declared_short_frame[58..62].copy_from_slice(&16i32.to_be_bytes());
        std::fs::write(&path, &declared_short_frame).unwrap();

        let mut opened = Schunk::open(path.to_str().unwrap()).unwrap();
        assert_eq!(opened.nbytes, 4);
        assert_eq!(opened.chunksize, 16);
        assert_eq!(
            opened.append_buffer(b"bbbb"),
            Err(Error::NotAllowed("Cannot append two short chunks to frame"))
        );
        assert_eq!(opened.nchunks(), 1);
        assert_eq!(opened.nbytes, 4);
        assert_eq!(opened.chunksize, 16);
        assert_eq!(opened.decompress_all().unwrap(), b"aaaa");
        assert_eq!(std::fs::read(&path).unwrap(), declared_short_frame);
        assert_eq!(
            Schunk::open(path.to_str().unwrap())
                .unwrap()
                .decompress_all()
                .unwrap(),
            b"aaaa"
        );

        let mut c_opened = Schunk::open(path.to_str().unwrap()).unwrap();
        assert_eq!(
            blosc2_schunk_append_buffer(&mut c_opened, b"cccc"),
            i64::from(BLOSC2_ERROR_CHUNK_APPEND)
        );
        assert_eq!(c_opened.nchunks(), 1);
        assert_eq!(c_opened.decompress_all().unwrap(), b"aaaa");
        assert_eq!(std::fs::read(&path).unwrap(), declared_short_frame);
    }

    #[test]
    fn test_attached_fixed_metalayer_c_mutations_are_dropped_when_flush_fails() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("attached-meta-add.b2frame");
        let mut original = Schunk::new(CParams::default(), DParams::default());
        original.add_metalayer("fixed", b"old").unwrap();
        original.append_buffer(b"payload").unwrap();
        original.to_file(path.to_str().unwrap()).unwrap();

        let mut opened = Schunk::open(path.to_str().unwrap()).unwrap();
        assert_eq!(
            opened.add_metalayer("new", b"meta"),
            Err(Error::NotAllowed(
                "Cannot add fixed metalayers to attached frame with chunks"
            ))
        );
        assert_eq!(opened.metalayer("new"), None);

        assert_eq!(opened.update_metalayer("fixed", b"new"), Ok(()));
        assert_eq!(opened.metalayer("fixed"), Some(&b"new"[..]));
        let restored = Schunk::open(path.to_str().unwrap()).unwrap();
        assert_eq!(restored.metalayer("fixed"), Some(&b"new"[..]));
        assert_eq!(restored.metalayer("new"), None);

        let missing_frame = dir.path().join("missing").join("attached.b2frame");
        let mut c_style = Schunk::new(CParams::default(), DParams::default());
        c_style.add_metalayer("fixed", b"old").unwrap();
        c_style.append_buffer(b"payload").unwrap();
        c_style.attach(missing_frame, FrameStorage::Contiguous);
        assert_eq!(
            blosc2_meta_add(&mut c_style, "new-c", b"meta"),
            BLOSC2_ERROR_FILE_OPEN
        );
        assert_eq!(c_style.metalayer("new-c"), None);

        assert_eq!(
            blosc2_meta_update(&mut c_style, "fixed", b"upd"),
            BLOSC2_ERROR_FILE_OPEN
        );
        assert_eq!(c_style.metalayer("fixed"), Some(&b"old"[..]));
    }

    #[test]
    fn test_attached_vlmetalayer_c_mutations_are_dropped_when_flush_fails() {
        let dir = tempfile::tempdir().unwrap();
        let missing_frame = dir.path().join("missing").join("attached.b2frame");
        let mut schunk = Schunk::new(CParams::default(), DParams::default());
        schunk.append_buffer(b"payload").unwrap();
        schunk.add_vlmetalayer("vl", b"old-vl").unwrap();
        schunk.attach(missing_frame, FrameStorage::Contiguous);

        assert_eq!(
            blosc2_vlmeta_add(&mut schunk, "new-vl", b"meta", None),
            BLOSC2_ERROR_FILE_OPEN
        );
        assert_eq!(schunk.vlmetalayer("new-vl"), None);

        assert_eq!(
            blosc2_vlmeta_update(&mut schunk, "vl", b"new-vl", None),
            BLOSC2_ERROR_FILE_OPEN
        );
        assert_eq!(schunk.vlmetalayer("vl"), Some(&b"old-vl"[..]));

        assert_eq!(
            blosc2_vlmeta_delete(&mut schunk, "vl"),
            BLOSC2_ERROR_FILE_OPEN
        );
        assert_eq!(schunk.vlmetalayer("vl"), Some(&b"old-vl"[..]));
    }

    #[test]
    fn test_attached_contiguous_chunk_failure_preserves_old_frame() {
        let dir = tempfile::tempdir().unwrap();
        let frame_path = dir.path().join("attached.b2frame");
        let mut original = Schunk::new(CParams::default(), DParams::default());
        original.append_buffer(b"persisted").unwrap();
        original.to_file(frame_path.to_str().unwrap()).unwrap();
        let old_frame = std::fs::read(&frame_path).unwrap();

        let mut schunk = original.clone();
        let invalid_name = "x".repeat(32);
        assert_eq!(
            blosc2_meta_add(&mut schunk, &invalid_name, b"x"),
            BLOSC2_ERROR_INVALID_PARAM
        );
        schunk.attach(frame_path.clone(), FrameStorage::Contiguous);
        let expected = chunk_mutation_state(&schunk);

        assert!(schunk.append_buffer(b"new").is_ok());

        assert_ne!(chunk_mutation_state(&schunk), expected);
        assert_ne!(std::fs::read(&frame_path).unwrap(), old_frame);
        let restored = Schunk::open(frame_path.to_str().unwrap()).unwrap();
        assert_eq!(restored.decompress_all().unwrap(), b"persistednew");
    }

    #[test]
    fn test_to_file_len_failure_preserves_old_frame() {
        let dir = tempfile::tempdir().unwrap();
        let frame_path = dir.path().join("atomic-to-file.b2frame");
        let mut original = Schunk::new(CParams::default(), DParams::default());
        original.append_buffer(b"persisted").unwrap();
        original.write_contiguous_frame_path(&frame_path).unwrap();
        let old_frame = std::fs::read(&frame_path).unwrap();

        for attempt in 0..1000u32 {
            std::fs::write(
                dir.path().join(format!(
                    ".atomic-to-file.b2frame.tmp.{}.{}",
                    std::process::id(),
                    attempt
                )),
                b"occupied",
            )
            .unwrap();
        }

        let mut replacement = Schunk::new(CParams::default(), DParams::default());
        replacement.append_buffer(b"replacement").unwrap();
        let err = replacement
            .write_contiguous_frame_path(&frame_path)
            .unwrap_err();
        assert_eq!(
            std::io::Error::from(err).kind(),
            std::io::ErrorKind::AlreadyExists
        );

        assert_eq!(std::fs::read(&frame_path).unwrap(), old_frame);
        let restored = Schunk::open_frame_at(&frame_path, 0).unwrap();
        assert_eq!(restored.decompress_all().unwrap(), b"persisted");
    }

    #[test]
    fn test_attached_mutations_keep_what_surrounds_the_frame() {
        type Mutation = fn(&mut Schunk) -> Result<(), Error>;
        let mutations: [Mutation; 6] = [
            |s| s.append_buffer(&mixed_data(4000)).map(|_| ()),
            |s| s.insert_buffer(0, &mixed_data(4000)).map(|_| ()),
            |s| s.update_buffer(0, &[7; 4000]).map(|_| ()),
            |s| s.delete_chunk(0).map(|_| ()),
            |s| s.set_slice(3, &[9; 8]),
            |s| s.add_vlmetalayer("vl", b"content"),
        ];
        let dir = tempfile::tempdir().unwrap();
        let mut schunk = schunk_with_typesize(1);
        schunk.append_buffer(&mixed_data(4000)).unwrap();
        schunk.append_buffer(&[5; 4000]).unwrap();
        let other = schunk.to_contiguous_frame().unwrap();

        for (idx, mutate) in mutations.iter().enumerate() {
            for before in [&b""[..], &other] {
                let offset = before.len() as u64;
                let path = dir.path().join(format!("file-{idx}-{offset}"));
                std::fs::write(&path, [before, &other, &other].concat()).unwrap();
                let sparse = dir.path().join(format!("sparse-{idx}-{offset}"));
                schunk.write_sparse_frame_dir(&sparse).unwrap();
                let index = sparse.join("chunks.b2frame");
                let own = std::fs::read(&index).unwrap();
                std::fs::write(&index, [before, &own, b"after"].concat()).unwrap();

                for (path, file, after) in
                    [(&path, &path, &other[..]), (&sparse, &index, &b"after"[..])]
                {
                    let mut opened = Schunk::open_frame_at(path, offset).unwrap();
                    // The second round starts from a frame written by the first.
                    for _ in 0..2 {
                        if mutate(&mut opened).is_err() {
                            assert!(opened.has_vlmetalayer("vl"));
                        }
                        let data = std::fs::read(file).unwrap();
                        assert!(data.starts_with(before), "{idx} {path:?}");
                        assert!(data.ends_with(after), "{idx} {path:?}");
                        let reopened = Schunk::open_frame_at(path, offset).unwrap();
                        assert_eq!(
                            data.len() as i64,
                            before.len() as i64
                                + reopened.frame_len().unwrap()
                                + after.len() as i64
                        );
                        assert_eq!(
                            reopened.decompress_all().unwrap(),
                            opened.decompress_all().unwrap()
                        );
                        if opened.nchunks() == 1 {
                            break;
                        }
                    }

                    // Somebody else damaged the frame: keep the file as it is.
                    let mut data = std::fs::read(file).unwrap();
                    data[offset as usize + 2] ^= 0xff;
                    std::fs::write(file, &data).unwrap();
                    assert!(opened.append_buffer(&mixed_data(4000)).is_err());
                    assert!(opened.delete_chunk(0).is_err());
                    assert_eq!(std::fs::read(file).unwrap(), data);
                }
            }
        }
    }

    #[test]
    fn test_attached_delete_survives_shrunk_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("shrunk.b2frame");
        let mut schunk = schunk_with_typesize(1);
        schunk.append_buffer(&mixed_data(4000)).unwrap();
        schunk.append_buffer(&mixed_data(4000)).unwrap();
        schunk.to_file(path.to_str().unwrap()).unwrap();
        let mut opened = Schunk::open(path.to_str().unwrap()).unwrap();
        let mut data = std::fs::read(&path).unwrap()[..30].to_vec();
        data[16..24].copy_from_slice(&30u64.to_be_bytes());
        std::fs::write(&path, &data).unwrap();
        assert!(opened.delete_chunk(0).is_err());
        assert_eq!(opened.nchunks(), 2);
        assert_eq!(std::fs::read(&path).unwrap(), data);
    }

    #[test]
    fn test_attached_delete_after_other_changes() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("frame.b2frame");
        let mut schunk = schunk_with_typesize(1);
        for value in 1..4u8 {
            schunk
                .append_buffer(&[&mixed_data(3999)[..], &[value]].concat())
                .unwrap();
        }
        let changes: [fn(&mut Schunk); 3] = [
            |_| {},
            |s| {
                s.update_chunk(2, &s.chunk(0).unwrap()).unwrap();
            },
            |s| {
                s.append_chunk(&s.chunk(0).unwrap()).unwrap();
            },
        ];
        for (idx, change) in changes.iter().enumerate() {
            schunk.to_file(path.to_str().unwrap()).unwrap();
            let old_len = schunk.serialized_frame_len().unwrap();
            let mut opened = Schunk::open(path.to_str().unwrap()).unwrap();
            change(&mut opened);
            opened.delete_chunk(1).unwrap();
            let memory: Vec<_> = (0..opened.nchunks())
                .map(|i| opened.decompress_chunk(i).unwrap())
                .collect();
            assert_eq!(chunks_on_disk(&path), memory, "{idx}");
            if idx == 0 {
                // As in C, an ordinary delete keeps the data of the chunk.
                let largest = opened.stored_chunks()[0].len() as i64;
                assert!(opened.frame_len().unwrap() > old_len - largest);
            }
        }
    }

    #[test]
    fn test_deleting_last_chunk_of_opened_frame_keeps_it_readable() {
        let dir = tempfile::tempdir().unwrap();
        for sparse in [false, true] {
            let path = dir.path().join(format!("emptied-{sparse}"));
            let mut schunk = schunk_with_typesize(4);
            schunk.append_buffer(&mixed_data(4000)).unwrap();
            schunk.add_vlmetalayer("vl", b"kept").unwrap();
            if sparse {
                schunk.write_sparse_frame_dir(&path).unwrap();
            } else {
                schunk.to_file(path.to_str().unwrap()).unwrap();
            }
            let mut opened = Schunk::open(path.to_str().unwrap()).unwrap();
            assert_eq!(opened.delete_chunk(0), Ok(0));
            assert_eq!(chunks_on_disk(&path), Vec::<Vec<u8>>::new());
            let mut reopened = Schunk::open(path.to_str().unwrap()).unwrap();
            assert_eq!(reopened.vlmetalayer("vl"), Some(&b"kept"[..]));
            reopened.append_buffer(&mixed_data(4000)).unwrap();
            assert_eq!(chunks_on_disk(&path), vec![mixed_data(4000)]);
        }
    }

    #[cfg(unix)]
    #[test]
    fn test_attached_rewrite_keeps_file_mode_and_symlink() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("private.b2frame");
        let link = dir.path().join("link.b2frame");
        let mut schunk = schunk_with_typesize(1);
        schunk.append_buffer(&mixed_data(4000)).unwrap();
        schunk.to_file(path.to_str().unwrap()).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        std::os::unix::fs::symlink(&path, &link).unwrap();

        let mut opened = Schunk::open(link.to_str().unwrap()).unwrap();
        opened.append_buffer(&mixed_data(4000)).unwrap();
        opened.delete_chunk(0).unwrap();
        opened.append_buffer(&mixed_data(3000)).unwrap();
        assert!(std::fs::symlink_metadata(&link).unwrap().is_symlink());
        assert_eq!(
            std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o600
        );
        assert_eq!(
            chunks_on_disk(&path),
            vec![mixed_data(4000), mixed_data(3000)]
        );
    }
}
