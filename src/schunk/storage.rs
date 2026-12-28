//! Frames in files: opening, saving, and keeping an attached one up to date.

use super::*;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum FrameStorage {
    Contiguous,
    Sparse,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct AttachedFrame {
    pub(super) path: PathBuf,
    pub(super) storage: FrameStorage,
    pub(super) offset: u64,
}

/// The frame that a schunk was read from, handed out again while it still holds
/// the same data. Chunks are always read from [`Schunk::chunks`].
#[derive(Clone, Debug)]
pub(super) struct BorrowedFrame {
    data: Arc<Vec<u8>>,
    /// Fixed-size and variable-length metalayers stored in the frame. The ones
    /// of the schunk are public, so they may be edited without telling us.
    metalayers: Arc<(Vec<Metalayer>, Vec<Metalayer>)>,
}

/// The attached frame as this schunk last wrote it, or read it if it is a sparse one,
/// see [`Schunk::append_in_place`] and [`frame::change_sframe`].
#[derive(Debug)]
pub(super) struct AppendState {
    pub(super) frame: AttachedFrame,
    pub(super) file: FileIdentity,
    pub(super) header: Vec<u8>,
    /// Offsets chunk and trailer.
    pub(super) tail: Vec<u8>,
    pub(super) offsets: Vec<u64>,
    pub(super) data_cbytes: u64,
    /// The frame was only read so far. Files that are missing since then are noticed at
    /// the first change, as this does not look at all of them each time.
    pub(super) is_only_read: bool,
    /// Fingerprints of the chunks, which are public and may be edited any time.
    pub(super) fingerprints: Vec<Fingerprint>,
}

/// Write chunk data and a new tail and header to the frame described by `state`.
///
/// Returns the new identity of the file, or `None`, without any change, if the
/// file is not exactly as `state` says or has something after the frame. After
/// an error the old header, tail and length are put back.
fn append_to_contiguous_frame(
    state: &AppendState,
    data: &[Cow<'_, [u8]>],
    header: &[u8],
    tail: &[u8],
) -> std::io::Result<Option<FileIdentity>> {
    let path = &state.frame.path;
    let mut options = std::fs::OpenOptions::new();
    options.read(true).write(true);
    let Ok((mut file, _change)) = open_frame_file_for_change(path, &options) else {
        return Ok(None);
    };
    let _lock = lock_frame_for_writing(&file);
    let unchanged = FileIdentity::of(&file.metadata()?) == Some(state.file);
    let header_start = state.frame.offset;
    let data_end = header_start + state.header.len() as u64 + state.data_cbytes;
    if !unchanged || data_end + state.tail.len() as u64 != state.file.len {
        return Ok(None);
    }
    for (start, expected) in [(header_start, &state.header), (data_end, &state.tail)] {
        let mut found = vec![0u8; expected.len()];
        file.seek(SeekFrom::Start(start))?;
        file.read_exact(&mut found)?;
        if found != *expected {
            return Ok(None);
        }
    }

    let mut write = || {
        file.seek(SeekFrom::Start(data_end))?;
        for chunk in data {
            file.write_all(chunk)?;
        }
        file.write_all(tail)?;
        let len = file.stream_position()?;
        if len < state.file.len {
            file.set_len(len)?;
        }
        // Last, since it makes the rest valid.
        file.seek(SeekFrom::Start(header_start))?;
        file.write_all(header)
    };
    if let Err(err) = write() {
        let mut undo = || {
            file.seek(SeekFrom::Start(data_end))?;
            file.write_all(&state.tail)?;
            file.set_len(state.file.len)?;
            file.seek(SeekFrom::Start(header_start))?;
            file.write_all(&state.header)
        };
        let undone = undo();
        let _ = file.metadata().map(|m| FileIdentity::of_written(&m));
        return Err(match undone {
            Ok(()) => err,
            Err(undo_err) => std::io::Error::new(
                err.kind(),
                format!("failed to append to frame: {err}; failed to restore it: {undo_err}"),
            ),
        });
    }
    // Without an identity the next append just rewrites the file.
    let identity = file
        .metadata()
        .ok()
        .and_then(|m| FileIdentity::of_written(&m));
    Ok(Some(identity.unwrap_or(state.file)))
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

    /// Put the file in place. Returns its identity, which renaming does not change.
    pub(super) fn publish(mut self, target: &Path) -> std::io::Result<Option<FileIdentity>> {
        let metadata = std::fs::metadata(&self.path)?;
        let identity = FileIdentity::of_written(&metadata);
        FrameVersion::publish(&metadata);
        std::fs::rename(&self.path, target)?;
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

pub(super) fn read_declared_frame_from_file(path: &Path, offset: u64) -> Result<Vec<u8>, String> {
    let mut file = open_frame_file(path).map_err(|e| format!("Failed to read file: {e}"))?;
    read_declared_frame(&mut file, offset)
}

fn read_declared_frame(file: &mut std::fs::File, offset: u64) -> Result<Vec<u8>, String> {
    let _lock = lock_frame_for_reading(file);
    read_declared_frame_locked(file, offset)
}

/// [`read_declared_frame`] for callers that hold a lock of the file already.
fn read_declared_frame_locked(file: &mut std::fs::File, offset: u64) -> Result<Vec<u8>, String> {
    let file_len = file
        .metadata()
        .map_err(|e| format!("Failed to read file metadata: {e}"))?
        .len();
    if offset > file_len {
        return Err("Frame offset beyond end of file".into());
    }
    let remaining = file_len - offset;
    let remaining_usize = usize::try_from(remaining)
        .map_err(|_| "Frame is too large for this platform".to_string())?;
    if remaining_usize == 0 {
        return Ok(Vec::new());
    }

    let prefix_len = remaining_usize.min(frame::FRAME_HEADER_MIN_LEN);
    let mut frame_buf = vec![0u8; prefix_len];
    read_lazy_exact_at(file, offset, &mut frame_buf, "Failed to read frame")?;
    let frame_len = frame::declared_frame_size_prefix(&frame_buf)
        .ok_or_else(|| "Invalid frame: missing declared frame size".to_string())?;
    if frame_len > remaining_usize {
        return Err("Invalid frame size".into());
    }
    resize_zeroed_fallible(&mut frame_buf, frame_len, "frame")?;
    if frame_len > prefix_len {
        read_lazy_exact_at(
            file,
            offset + prefix_len as u64,
            &mut frame_buf[prefix_len..],
            "Failed to read frame",
        )?;
    }
    Ok(frame_buf)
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
    read_lazy_exact_at(file, offset, &mut prefix, "Failed to read frame")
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
) -> Result<Vec<u8>, String> {
    let end = reader
        .seek(SeekFrom::End(0))
        .map_err(|e| format!("Failed to seek to frame end: {e}"))?;
    if offset > end {
        return Err("Frame offset beyond end of reader".into());
    }
    let remaining = end - offset;
    reader
        .seek(SeekFrom::Start(offset))
        .map_err(|e| format!("Failed to seek to frame: {e}"))?;
    let remaining_usize = usize::try_from(remaining)
        .map_err(|_| "Frame is too large for this platform".to_string())?;
    let mut prefix = vec![0u8; remaining_usize.min(frame::FRAME_HEADER_MIN_LEN)];
    let mut read = 0usize;
    while read < prefix.len() {
        match reader
            .read(&mut prefix[read..])
            .map_err(|e| format!("Failed to read frame: {e}"))?
        {
            0 => break,
            n => read += n,
        }
    }
    prefix.truncate(read);
    let frame_len = frame::declared_frame_size_prefix(&prefix)
        .ok_or_else(|| "Invalid frame: missing declared frame size".to_string())?;
    if frame_len > remaining_usize {
        return Err("Invalid frame size".into());
    }
    let mut frame_buf = prefix;
    resize_zeroed_fallible(&mut frame_buf, frame_len, "frame")?;
    if frame_len > read {
        reader
            .read_exact(&mut frame_buf[read..])
            .map_err(|e| format!("Failed to read frame: {e}"))?;
    }
    Ok(frame_buf)
}

impl Schunk {
    /// Add `new` chunks, and put `metadata` in place, by writing only what is new
    /// to the attached frame. A contiguous frame gets the chunks in place of the
    /// old offsets and trailer, which follow them again; the header is written
    /// last. A sparse one gets new chunk files and then another index file.
    ///
    /// Returns false, without any change, whenever the frame may not be exactly
    /// what this schunk last wrote or more of it has to change. The caller then
    /// replaces the whole frame. An error leaves everything as it was too.
    pub(super) fn append_in_place(
        &mut self,
        new: &mut Vec<Vec<u8>>,
        mut metadata: Option<FrameMetadata>,
    ) -> Result<bool, &'static str> {
        let Some(state) = self.append_state.take() else {
            return Ok(false);
        };
        // It may still tell which files of a sparse frame can stay.
        let is_sparse = state.frame.storage == FrameStorage::Sparse;
        let is_unchanged = self.attached_frame.as_ref() == Some(&state.frame)
            && self.storage == state.frame.storage
            && self.view_parent_frame.is_none()
            && !self.has_shared_chunks()
            && self.chunks.len() == state.fingerprints.len()
            && self
                .chunks
                .iter()
                .zip(&state.fingerprints)
                .all(|(chunk, &fingerprint)| chunk_fingerprint(chunk) == fingerprint);
        if !is_unchanged {
            self.append_state = is_sparse.then_some(state);
            return Ok(false);
        }

        let old_len = self.chunks.len();
        self.chunks.append(new);
        self.swap_metadata(&mut metadata);
        match self.write_appended_chunks(&state, old_len) {
            Ok(Some(state)) => {
                let header = &state.header;
                self.nbytes = i64::from_be_bytes(header[30..38].try_into().unwrap());
                self.cbytes = i64::from_be_bytes(header[39..47].try_into().unwrap());
                self.attached_frame_len =
                    Some(i64::from_be_bytes(header[16..24].try_into().unwrap()));
                self.frame_offsets =
                    (self.storage == FrameStorage::Sparse).then(|| state.offsets.clone());
                self.counted_chunks = self.chunks.len();
                // `write_appended_chunks` has checked it.
                self.regular_nbytes = self.chunksize;
                self.layout_changes += u64::from(self.chunks.len() != old_len);
                self.attached_file = Some(state.file);
                self.append_state = Some(state);
                Ok(true)
            }
            unwritten => {
                new.extend(self.chunks.drain(old_len..));
                self.swap_metadata(&mut metadata);
                self.append_state = is_sparse.then_some(state);
                unwritten.map(|_| false)
            }
        }
    }

    /// The part of [`Self::append_in_place`] that writes. `self.chunks` has the
    /// new chunks from `old_len` on already. Returns the state after the change.
    fn write_appended_chunks(
        &self,
        state: &AppendState,
        old_len: usize,
    ) -> Result<Option<AppendState>, &'static str> {
        // The chunk size must stay the same, or the old chunks may have to be
        // stored in another way. This follows `recompute_metadata_from_current_chunks`.
        let vlblocks = frame::has_vlblocks(self);
        let chunksize = match vlblocks {
            true => Ok(0),
            false => fixed_tail_chunksize(&self.chunks),
        };
        if vlblocks != self.vlblocks
            || chunksize != Ok(self.chunksize)
            || self.variable_chunks != (self.chunksize == 0)
            || state.header[58..62] != frame::derive_frame_chunksize(self).to_be_bytes()
            || state.header[48..52] != self.cparams.typesize.to_be_bytes()
            || validate_for_frame(self).is_err()
        {
            return Ok(None);
        }

        let sparse = state.frame.storage == FrameStorage::Sparse;
        let special_typesize =
            frame::special_offset_typesize(self, frame::derive_frame_chunksize(self));
        let mut next_id = state
            .offsets
            .iter()
            .filter(|&&offset| frame::special_type_from_offset(offset).is_none())
            .max()
            .map_or(0, |max_id| max_id + 1);
        let mut offsets = state.offsets.clone();
        let mut data_cbytes = state.data_cbytes;
        let mut data = Vec::new();
        for chunk in &self.chunks[old_len..] {
            if let Some(special) = frame::special_offset_for_chunk(chunk, special_typesize) {
                offsets.push(special);
                continue;
            }
            let stored = frame::stored_frame_chunk(chunk, special_typesize)
                .map_err(|_| "Failed to write attached frame")?
                .ok_or("Failed to write attached frame")?;
            offsets.push(if sparse { next_id } else { data_cbytes });
            next_id += 1;
            data_cbytes += stored.len() as u64;
            data.push(stored);
        }
        if sparse
            && (next_id > u64::from(u32::MAX) + 1 || !frame::sparse_ids_fit(&offsets, data_cbytes))
        {
            return Ok(None);
        }
        let (header, tail) = frame::header_and_tail(self, &offsets, data_cbytes, sparse);
        if header.len() != state.header.len() {
            return Ok(None);
        }
        let written = match sparse {
            true => frame::publish_sframe_change(
                state,
                offsets[old_len..]
                    .iter()
                    .filter(|&&offset| frame::special_type_from_offset(offset).is_none())
                    .copied()
                    .zip(&data),
                &header,
                &tail,
                &[],
                match state.is_only_read {
                    true => state
                        .offsets
                        .iter()
                        .filter(|&&offset| frame::special_type_from_offset(offset).is_none())
                        .copied()
                        .collect(),
                    false => std::collections::HashSet::new(),
                },
            ),
            false => append_to_contiguous_frame(state, &data, &header, &tail),
        };
        let Some(file) = written.map_err(sframe_write_error)? else {
            return Ok(None);
        };
        let mut fingerprints = state.fingerprints.clone();
        fingerprints.extend(self.chunks[old_len..].iter().map(|c| chunk_fingerprint(c)));
        Ok(Some(AppendState {
            frame: state.frame.clone(),
            file,
            header,
            tail,
            offsets,
            data_cbytes,
            is_only_read: false,
            fingerprints,
        }))
    }

    /// Let the next [`Self::append_in_place`] add to the attached frame, which
    /// was just written with the present chunks and metadata.
    pub(super) fn remember_for_append(&mut self) {
        if self.append_state.is_none() {
            self.append_state = self.new_append_state();
        }
    }

    fn new_append_state(&self) -> Option<AppendState> {
        let frame = self.attached_frame.clone()?;
        let file = self.attached_file?;
        let special_typesize =
            frame::special_offset_typesize(self, frame::derive_frame_chunksize(self));
        let mut data_cbytes = 0u64;
        let mut has_data = false;
        let mut offsets = Vec::with_capacity(self.chunks.len());
        for chunk in &self.chunks {
            has_data |= ChunkHeader::read(chunk).ok()?.nbytes != 0;
            let special = frame::special_offset_for_chunk(chunk, special_typesize);
            offsets.push(special.unwrap_or(data_cbytes));
            data_cbytes += frame::stored_frame_chunk_len(chunk, special_typesize) as u64;
        }
        // Frames without data have no chunks at all, whatever is in memory.
        if !has_data {
            return None;
        }
        let sparse = frame.storage == FrameStorage::Sparse;
        if sparse {
            offsets = self.frame_offsets.clone()?;
        }
        let (header, tail) = frame::header_and_tail(self, &offsets, data_cbytes, sparse);
        Some(AppendState {
            frame,
            file,
            header,
            tail,
            offsets,
            data_cbytes,
            is_only_read: false,
            fingerprints: self.chunks.iter().map(|c| chunk_fingerprint(c)).collect(),
        })
    }

    /// Serialize to a contiguous frame in memory (b2frame format).
    ///
    /// Methods of this type only accept metalayers and chunks that fit in a frame.
    /// If the public `metalayers`, `vlmetalayers` or `chunks` were edited directly,
    /// use [`frame::write_frame_to_writer`], which can also write to a `Vec`: it
    /// returns an error for names that are too long, for damaged chunks and for
    /// regular chunks mixed with VL-block ones, where this may panic or return an
    /// unreadable frame.
    pub fn to_contiguous_frame(&self) -> Vec<u8> {
        if self.needs_active_metadata_snapshot() {
            frame::write_frame(&self.active_metadata_snapshot())
        } else {
            frame::write_frame(self)
        }
    }

    /// Return the C-style frame length estimate.
    ///
    /// Attached schunks report the current attached frame length. Unattached
    /// schunks match `blosc2_schunk_frame_len`: compressed data bytes plus the
    /// offsets table size.
    pub fn frame_len(&self) -> Result<i64, &'static str> {
        if let Some(frame_len) = self.attached_frame_len {
            return Ok(frame_len);
        }
        if let Some(borrowed) = &self.borrowed_frame {
            return i64::try_from(borrowed.data.len()).map_err(|_| "Frame too large");
        }
        let offsets_len = self
            .nchunks()
            .checked_mul(std::mem::size_of::<i64>() as i64)
            .ok_or("Frame too large")?;
        self.cbytes
            .checked_add(offsets_len)
            .ok_or("Frame too large")
    }

    /// Return the exact serialized contiguous frame length in bytes.
    pub fn serialized_frame_len(&self) -> Result<i64, &'static str> {
        i64::try_from(self.to_contiguous_frame().len()).map_err(|_| "Frame too large")
    }

    /// The frame this schunk was read from if it still holds the same data.
    ///
    /// The chunks are public too, so finding out takes a comparison of all of
    /// them; that is still cheaper than writing a new frame.
    pub(super) fn borrowed_contiguous_frame(&self) -> Option<&[u8]> {
        if self.attached_frame.is_some() || self.storage != FrameStorage::Contiguous {
            return None;
        }
        let borrowed = self.borrowed_frame.as_ref()?;
        if borrowed.metalayers.0 != self.metalayers || borrowed.metalayers.1 != self.vlmetalayers {
            return None;
        }
        let frame = borrowed.data.as_slice();
        let header_size = i32::from_be_bytes(frame.get(11..15)?.try_into().ok()?);
        let data = frame.get(usize::try_from(header_size).ok()?..)?;
        (!self.has_shared_chunks() && self.frame_data_matches_chunks(data)).then_some(frame)
    }

    /// Deserialize from a contiguous frame buffer.
    pub fn from_contiguous_frame(data: &[u8]) -> Result<Self, String> {
        frame::read_frame(data)
    }

    pub(super) fn detach_frame_metadata(&mut self) {
        self.attached_frame_len = None;
    }

    /// Deserialize from an owned contiguous frame buffer and keep that buffer, so
    /// that [`blosc2_schunk_to_buffer`] can return it as long as nothing changes.
    pub fn from_owned_contiguous_frame(data: Vec<u8>) -> Result<Self, String> {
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
    pub fn to_file(&self, path: &str) -> std::io::Result<()> {
        self.write_contiguous_frame_file_len(path).map(|_| ())
    }

    /// Write to a file in b2frame format, returning the written frame length.
    pub fn write_contiguous_frame_file_len(&self, path: &str) -> std::io::Result<i64> {
        let path = normalize_urlpath(path);
        self.write_contiguous_frame_path(path)
    }

    /// Write to a file path in b2frame format, returning the written frame length.
    pub fn write_contiguous_frame_path(&self, path: impl AsRef<Path>) -> std::io::Result<i64> {
        let path = normalized_path(path.as_ref());
        self.write_attached_contiguous_frame(path.as_ref())
    }

    /// Append this schunk as a contiguous frame to `path`.
    ///
    /// Returns the byte offset where the frame starts.
    pub fn append_contiguous_frame_file(&self, path: impl AsRef<Path>) -> std::io::Result<u64> {
        validate_for_frame(self)?;
        let snapshot = self
            .needs_active_metadata_snapshot()
            .then(|| self.active_metadata_snapshot());
        let path = normalized_path(path.as_ref());
        let mut options = std::fs::OpenOptions::new();
        options.create(true).append(true).read(true);
        // Not while another thread changes a frame in the file.
        let (file, _change) = open_frame_file_for_change(path.as_ref(), &options)?;
        let _lock = lock_frame_for_writing(&file);
        let metadata = file.metadata()?;
        let offset = metadata.len();
        if offset == 0 {
            // It may just have been created.
            FrameVersion::publish(&metadata);
        }
        let write = || {
            let mut writer = BufWriter::new(&file);
            frame::write_frame_to_writer(snapshot.as_ref().unwrap_or(self), &mut writer)?;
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
    pub fn write_sparse_frame_dir(&self, path: impl AsRef<Path>) -> std::io::Result<()> {
        validate_for_frame(self)?;
        let path = normalized_path(path.as_ref());
        if self.needs_active_metadata_snapshot() {
            frame::write_sframe_dir(&self.active_metadata_snapshot(), path.as_ref())
        } else {
            frame::write_sframe_dir(self, path.as_ref())
        }
    }

    /// Write this super-chunk using its current frame storage kind.
    pub fn save(&self, path: impl AsRef<Path>) -> std::io::Result<()> {
        match self.storage {
            FrameStorage::Contiguous => self.write_contiguous_frame_path(path).map(|_| ()),
            FrameStorage::Sparse => self.write_sparse_frame_dir(path),
        }
    }

    /// Open a b2frame file or sparse frame directory.
    ///
    /// Changes of the returned schunk are written to the file at once. If the same
    /// file is opened more than once, whoever writes last wins: the frame then
    /// holds the chunks and metadata of that schunk. Whatever else is in the file
    /// is kept, except for changes made to it during the write.
    ///
    /// Changes replace the file at once, so it is always a complete frame. Only when
    /// chunks are appended repeatedly, and nothing follows the frame in the file,
    /// are they written in place, as C does, and so are changes of metalayers
    /// between such appends. A failed write is undone then too, but
    /// a crash or power loss in the middle of it can leave a file that cannot be
    /// read, and so can another process that writes the file meanwhile. One that opens
    /// it during an append can get an error; then try again.
    /// If undoing fails too, later changes may keep failing: the returned schunk is
    /// still as it was before the failed one, so save it with [`Self::to_file`].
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
    /// Replacing the file works even if it is read-only, as long as its directory
    /// can be written to. Other hard links to it keep the old frame; a file that has
    /// any is not written in place. A read-only sparse frame directory can only be
    /// replaced by its owner.
    ///
    /// After an operation that failed, C can leave a frame whose header describes
    /// fewer chunks than the file holds. Like C, this then shows what the header says,
    /// without an error, and the next change that rewrites the frame drops the rest.
    pub fn open(path: &str) -> Result<Self, String> {
        let path = normalize_urlpath(path);
        if is_frame_dir(Path::new(path)) {
            return Self::open_sparse_frame(Path::new(path));
        }
        let data = read_declared_frame_from_file(Path::new(path), 0)?;
        let mut schunk = Self::from_contiguous_frame(&data)?;
        schunk.attach_frame(PathBuf::from(path), FrameStorage::Contiguous);
        Ok(schunk)
    }

    /// Open a b2frame file starting at `offset` bytes into `path`.
    ///
    /// This is useful for files containing multiple concatenated frames or an
    /// embedded frame preceded by an application-specific prefix. Changes are
    /// written back as described for [`Self::open`].
    pub fn open_frame_at(path: impl AsRef<Path>, offset: u64) -> Result<Self, String> {
        let path = normalized_path(path.as_ref());
        if is_frame_dir(path.as_ref()) {
            let mut schunk = frame::read_sframe_dir_at(path.as_ref(), offset)?;
            let index_len = schunk
                .attached_frame_len
                .ok_or_else(|| "Sparse frame index length is unavailable".to_string())?;
            schunk.attach_frame_at(path.as_ref().to_path_buf(), FrameStorage::Sparse, offset);
            schunk.attached_frame_len = Some(index_len);
            return Ok(schunk);
        }
        let data = read_declared_frame_from_file(path.as_ref(), offset)?;
        let mut schunk = Self::from_contiguous_frame(&data)?;
        schunk.attached_frame_len =
            Some(i64::try_from(data.len()).map_err(|_| "Frame is too large for this platform")?);
        schunk.attach_frame_at(
            path.as_ref().to_path_buf(),
            FrameStorage::Contiguous,
            offset,
        );
        Ok(schunk)
    }

    /// Open a contiguous frame from any reader/seek source at `offset`.
    ///
    /// This mirrors the common custom-I/O path in C-Blosc2 while keeping Rust's
    /// public API generic over `Read + Seek`.
    pub fn read_frame_from_reader_at<R: Read + Seek>(
        mut reader: R,
        offset: u64,
    ) -> Result<Self, String> {
        reader
            .seek(SeekFrom::Start(offset))
            .map_err(|e| format!("Failed to seek to frame: {e}"))?;
        let data = read_declared_frame_from_reader_at(&mut reader, offset)?;
        Self::from_contiguous_frame(&data)
    }

    /// Open a sparse frame directory.
    pub fn open_sparse_frame(path: impl AsRef<Path>) -> Result<Self, String> {
        let path = normalized_path(path.as_ref());
        let mut schunk = frame::read_sframe_dir(path.as_ref())?;
        schunk.attach_frame(path.into_owned(), FrameStorage::Sparse);
        Ok(schunk)
    }

    /// Open a b2frame file or sparse frame directory lazily, keeping compressed chunks on disk until read.
    pub fn open_lazy_frame(path: impl AsRef<Path>) -> Result<LazySchunk, String> {
        let path = normalized_path(path.as_ref());
        if is_frame_dir(path.as_ref()) {
            return frame::read_lazy_sframe_dir(path.as_ref());
        }
        frame::read_lazy_frame(path.as_ref())
    }

    /// Open a contiguous frame lazily from `offset` bytes in a file.
    pub fn open_lazy_frame_at(path: impl AsRef<Path>, offset: u64) -> Result<LazySchunk, String> {
        let path = normalized_path(path.as_ref());
        if is_frame_dir(path.as_ref()) {
            return frame::read_lazy_sframe_dir_at(path.as_ref(), offset);
        }
        frame::read_lazy_frame_at(path.as_ref(), offset)
    }

    /// Open a sparse frame directory lazily.
    pub fn open_lazy_sparse_frame(path: impl AsRef<Path>) -> Result<LazySchunk, String> {
        let path = normalized_path(path.as_ref());
        frame::read_lazy_sframe_dir(path.as_ref())
    }

    pub(crate) fn storage(&self) -> FrameStorage {
        self.storage
    }

    pub(crate) fn set_storage(&mut self, storage: FrameStorage) {
        self.storage = storage;
    }

    pub(super) fn attach_frame(&mut self, path: PathBuf, storage: FrameStorage) {
        self.attach_frame_at(path, storage, 0);
    }

    fn attach_frame_at(&mut self, path: PathBuf, storage: FrameStorage, offset: u64) {
        self.storage = storage;
        self.attached_frame = Some(AttachedFrame {
            path,
            storage,
            offset,
        });
    }

    /// Make this schunk a view of `parent`, writing through to its frame if any.
    pub(crate) fn set_view_parent(&mut self, parent: &Self) {
        self.view_parent_frame = parent
            .attached_frame
            .as_ref()
            .or(parent.view_parent_frame.as_ref())
            .cloned();
    }

    pub(crate) fn is_view_of_attached_frame(&self) -> bool {
        self.view_parent_frame.is_some()
    }

    /// Store `chunks` in the frame of the array that this schunk is a view of.
    /// The frame is opened again, so that its own metadata is what is written.
    pub(super) fn persist_view_chunks(&self, chunks: &[Vec<u8>]) -> Result<(), &'static str> {
        let Some(frame) = &self.view_parent_frame else {
            return Ok(());
        };
        if chunks.len() != self.active_chunks_len() {
            return Err("Cannot add or remove chunks through a view of a file-backed array");
        }
        let mut parent = Self::open_frame_at(&frame.path, frame.offset)
            .map_err(|_| "Failed to open the frame of the viewed array")?;
        if parent.active_chunks_len() != chunks.len() {
            return Err("The frame of the viewed array has another number of chunks");
        }
        let mut offsets = parent.frame_offsets.clone();
        for (idx, offset) in offsets.iter_mut().flatten().enumerate() {
            let is_same = parent.chunks.get(idx) == chunks.get(idx);
            if !is_same && frame::special_type_from_offset(*offset).is_none() {
                *offset |= NEW_SPARSE_CHUNK;
            }
        }
        let (chunksize, variable_chunks) = (parent.chunksize, parent.variable_chunks);
        parent.commit_chunk_state_with_offsets_preserving_chunksize(
            chunks.to_vec(),
            offsets,
            chunksize,
            variable_chunks,
        )
    }

    /// Write the attached frame. `old` is what may be known about the present one.
    pub(super) fn persist_attached_frame(
        &mut self,
        old: Option<&AppendState>,
    ) -> Result<(), &'static str> {
        let unmark = |offsets: &mut Vec<u64>| {
            for offset in offsets {
                *offset = unmarked_sparse_offset(*offset);
            }
        };
        let Some(attached) = self.attached_frame.clone() else {
            self.frame_offsets.as_mut().map(unmark);
            return Ok(());
        };
        if let Some(old) = old.filter(|_| attached.storage == FrameStorage::Sparse) {
            let changed = frame::change_sframe(old, self).map_err(sframe_write_error)?;
            if let Some(state) = changed {
                self.attached_frame_len = Some((state.header.len() + state.tail.len()) as i64);
                self.attached_file = Some(state.file);
                self.frame_offsets = Some(state.offsets.clone());
                self.storage = attached.storage;
                self.cbytes = state.data_cbytes as i64;
                self.append_state = Some(state);
                return Ok(());
            }
        }
        match attached.storage {
            FrameStorage::Contiguous => {
                let (frame_len, file) = self
                    .write_attached_contiguous_frame_at(&attached.path, attached.offset)
                    .map_err(|_| "Failed to write attached frame")?;
                self.attached_frame_len = Some(frame_len);
                self.attached_file = file;
                self.frame_offsets = None;
            }
            FrameStorage::Sparse => {
                // All chunks get new files.
                self.frame_offsets.as_mut().map(unmark);
                // As the writer does, so that they stay equal to those in the frame.
                self.frame_offsets = Some(frame::sparse_offsets(self));
                let (index_len, file) = self
                    .write_attached_sparse_frame_at(&attached.path, attached.offset)
                    .map_err(sframe_write_error)?;
                self.attached_frame_len = Some(index_len);
                self.attached_file = file;
            }
        }
        self.storage = attached.storage;
        self.cbytes = frame::frame_data_cbytes(self);
        self.attached_frame = Some(attached);
        if self.storage == FrameStorage::Sparse {
            self.append_state = self.new_append_state();
        }
        Ok(())
    }

    fn write_attached_contiguous_frame(&self, path: &Path) -> std::io::Result<i64> {
        self.write_contiguous_frame_replacing(path, None)
            .map(|(frame_len, _)| frame_len)
    }

    /// Replace the frame at `offset` in `path` and keep everything around it.
    ///
    /// The length of the old frame always comes from the file: the cached one
    /// may be unknown, or stale when somebody else changed the frame. It and the
    /// surroundings are read from one open file, which stays the same even if
    /// another writer replaces the file meanwhile.
    pub(crate) fn write_attached_contiguous_frame_at(
        &self,
        path: &Path,
        offset: u64,
    ) -> std::io::Result<(i64, Option<FileIdentity>)> {
        if offset == 0 && !path.try_exists()? {
            return self.write_contiguous_frame_replacing(path, None);
        }
        let (mut source, _change) =
            open_frame_file_for_change(path, std::fs::OpenOptions::new().read(true))?;
        let old_frame_len = declared_frame_len(&mut source, offset)?;
        self.write_contiguous_frame_replacing(path, Some((source, offset, old_frame_len)))
    }

    /// Write a frame to `path`. With `old_frame`, keep everything of that file
    /// but the `(file, offset, length)` part that holds the old frame.
    fn write_contiguous_frame_replacing(
        &self,
        path: &Path,
        old_frame: Option<(std::fs::File, u64, u64)>,
    ) -> std::io::Result<(i64, Option<FileIdentity>)> {
        validate_for_frame(self)
            .map_err(|err| std::io::Error::new(std::io::ErrorKind::InvalidData, err))?;
        let path = &resolve_symlink(path);
        let (staging, staging_file) = ContiguousFrameStagingFile::create(path)?;
        let mut writer = BufWriter::new(staging_file);
        let mut suffix = None;
        if let Some((mut source, offset, old_frame_len)) = old_frame {
            source.rewind()?;
            std::io::copy(&mut Read::by_ref(&mut source).take(offset), &mut writer)?;
            source.seek(SeekFrom::Start(offset + old_frame_len))?;
            suffix = Some(source);
        }
        let frame_start = writer.stream_position()?;
        if self.needs_active_metadata_snapshot() {
            frame::write_frame_to_writer(&self.active_metadata_snapshot(), &mut writer)?;
        } else {
            frame::write_frame_to_writer(self, &mut writer)?;
        }
        let frame_end = writer.stream_position()?;
        let written_frame_len = frame_end.checked_sub(frame_start).ok_or_else(|| {
            std::io::Error::new(std::io::ErrorKind::InvalidData, "Frame too large")
        })?;
        if let Some(mut source) = suffix {
            std::io::copy(&mut source, &mut writer)?;
        }
        writer.flush()?;
        let file = writer.into_inner().map_err(|err| err.into_error())?;
        drop(file);
        let identity = staging.publish(path)?;
        i64::try_from(written_frame_len)
            .map(|frame_len| (frame_len, identity))
            .map_err(|_| std::io::Error::new(std::io::ErrorKind::InvalidData, "Frame too large"))
    }

    /// Whether the data section of a frame holds exactly the chunks of this
    /// schunk at `frame_offsets`, each one with a place of its own. Views and
    /// direct edits of `chunks` change the chunks in memory only.
    fn frame_data_matches_chunks(&self, data: &[u8]) -> bool {
        let Some(offsets) = &self.frame_offsets else {
            return false;
        };
        let special_typesize =
            frame::special_offset_typesize(self, frame::derive_frame_chunksize(self));
        let mut used = std::collections::HashSet::with_capacity(offsets.len());
        offsets.len() == self.chunks.len()
            && self.chunks.iter().zip(offsets).all(|(chunk, &offset)| {
                if frame::special_type_from_offset(offset).is_some() {
                    return frame::special_offset_for_chunk(chunk, special_typesize)
                        == Some(offset);
                }
                if !used.insert(offset) {
                    return false;
                }
                usize::try_from(offset)
                    .ok()
                    .and_then(|start| data.get(start..))
                    .is_some_and(|stored| stored.starts_with(frame::without_extra_bytes(chunk)))
            })
    }

    /// Write the attached frame without the deleted chunk but with its data.
    /// Returns false, without writing, if the file does not match this schunk.
    pub(super) fn write_attached_contiguous_delete_frame_at(
        &mut self,
        path: &Path,
        offset: u64,
    ) -> std::io::Result<bool> {
        validate_for_frame(self)
            .map_err(|err| std::io::Error::new(std::io::ErrorKind::InvalidData, err))?;
        let (mut source, _change) =
            open_frame_file_for_change(path, std::fs::OpenOptions::new().read(true))?;
        let old_frame = read_declared_frame_locked(&mut source, offset)
            .map_err(|err| std::io::Error::new(std::io::ErrorKind::InvalidData, err))?;
        if old_frame.len() < frame::FRAME_HEADER_MIN_LEN {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "Invalid frame size",
            ));
        }
        let old_header_size = i32::from_be_bytes(old_frame[11..15].try_into().unwrap()) as usize;
        let old_data_cbytes = i64::from_be_bytes(old_frame[39..47].try_into().unwrap());
        if old_data_cbytes < 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "Invalid frame cbytes",
            ));
        }
        let old_data_end = old_header_size
            .checked_add(old_data_cbytes as usize)
            .ok_or_else(|| {
                std::io::Error::new(std::io::ErrorKind::InvalidData, "Frame too large")
            })?;
        if old_data_end > old_frame.len() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "Invalid frame data section",
            ));
        }
        // The whole frame was read for copying its data, so this costs little.
        if !self.frame_data_matches_chunks(&old_frame[old_header_size..old_data_end]) {
            return Ok(false);
        }

        let chunksize = frame::derive_frame_chunksize(self);
        let mut header = frame::build_header(self, self.nbytes, old_data_cbytes, chunksize);
        if header.len() != old_header_size {
            return Ok(false);
        }
        let offsets_payload = self
            .frame_offsets
            .as_ref()
            .map_or_else(Vec::new, |offsets| frame::offsets_bytes(offsets));
        let offsets_chunk = if offsets_payload.is_empty() {
            Vec::new()
        } else {
            frame::build_offsets_chunk(&offsets_payload)
        };
        let trailer = frame::build_trailer(self);
        let new_frame_len = header
            .len()
            .checked_add(old_data_cbytes as usize)
            .and_then(|len| len.checked_add(offsets_chunk.len()))
            .and_then(|len| len.checked_add(trailer.len()))
            .ok_or_else(|| {
                std::io::Error::new(std::io::ErrorKind::InvalidData, "Frame too large")
            })?;
        header[16..24].copy_from_slice(&(new_frame_len as u64).to_be_bytes());

        let path = &resolve_symlink(path);
        let (staging, staging_file) = ContiguousFrameStagingFile::create(path)?;
        let mut writer = BufWriter::new(staging_file);
        source.seek(SeekFrom::Start(0))?;
        std::io::copy(
            &mut std::io::Read::by_ref(&mut source).take(offset),
            &mut writer,
        )?;
        writer.write_all(&header)?;
        writer.write_all(&old_frame[old_header_size..old_data_end])?;
        writer.write_all(&offsets_chunk)?;
        writer.write_all(&trailer)?;
        source.seek(SeekFrom::Start(offset + old_frame.len() as u64))?;
        std::io::copy(&mut source, &mut writer)?;
        drop(source);
        writer.flush()?;
        let file = writer.into_inner().map_err(|err| err.into_error())?;
        drop(file);
        staging.publish(path)?;
        self.attached_frame_len = Some(i64::try_from(new_frame_len).map_err(|_| {
            std::io::Error::new(std::io::ErrorKind::InvalidData, "Frame too large")
        })?);
        Ok(true)
    }

    pub(crate) fn write_attached_sparse_frame_at(
        &self,
        path: &Path,
        offset: u64,
    ) -> std::io::Result<(i64, Option<FileIdentity>)> {
        frame::write_sframe_dir_at(self, path, offset)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schunk::test_util::*;

    #[derive(Debug, PartialEq, Eq)]
    struct ChunkMutationState {
        chunks: Vec<Vec<u8>>,
        chunksize: usize,
        nbytes: i64,
        cbytes: i64,
        storage: FrameStorage,
        frame_offsets: Option<Vec<u64>>,
        attached_frame_len: Option<i64>,
        attached_frame: Option<AttachedFrame>,
        variable_chunks: bool,
        vlblocks: bool,
        decompressed: Vec<u8>,
    }

    fn chunk_mutation_state(schunk: &Schunk) -> ChunkMutationState {
        ChunkMutationState {
            chunks: schunk.compressed_chunks(),
            chunksize: schunk.chunksize,
            nbytes: schunk.nbytes,
            cbytes: schunk.cbytes,
            storage: schunk.storage,
            frame_offsets: schunk.frame_offsets.clone(),
            attached_frame_len: schunk.attached_frame_len,
            attached_frame: schunk.attached_frame.clone(),
            variable_chunks: schunk.variable_chunks,
            vlblocks: schunk.vlblocks,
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

    #[cfg(unix)]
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
            ChunkHeader::read(&opened.chunks[0]).unwrap().special_type(),
            BLOSC2_SPECIAL_ZERO
        );
        assert_eq!(opened.cbytes, 0);
        let frame = std::fs::read(&cframe_path).unwrap();
        assert_eq!(i64::from_be_bytes(frame[39..47].try_into().unwrap()), 0);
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

        let full_len = opened.chunks[0].len();
        let tail_len = opened.chunks[2].len();
        let frame = std::fs::read(&path).unwrap();
        let cbytes = i64::from_be_bytes(frame[39..47].try_into().unwrap()) as usize;
        assert_eq!(cbytes, 2 * full_len + tail_len);
        assert_eq!(
            frame_offsets_from_bytes(&frame, cbytes),
            vec![0, full_len as u64, 2 * full_len as u64]
        );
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
        assert_eq!(cbytes, opened.chunks.iter().map(Vec::len).sum::<usize>());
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
        assert_eq!(opened.cbytes, before_cbytes);

        let after = std::fs::read(&path).unwrap();
        let after_cbytes = i64::from_be_bytes(after[39..47].try_into().unwrap());
        assert_eq!(after_cbytes, before_cbytes);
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
        let mut frame = schunk.to_contiguous_frame();
        frame.extend_from_slice(b"trailing bytes after first frame");
        std::fs::write(&path, frame).unwrap();

        let eager = Schunk::open(path.to_str().unwrap()).unwrap();
        let lazy = Schunk::open_lazy_frame(&path).unwrap();
        assert_eq!(
            lazy.compressed_chunk_bytes(0).unwrap(),
            eager.compressed_chunk_bytes(0).unwrap()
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

        let first_frame = first.to_contiguous_frame();
        let second_offset = b"prefix".len() + first_frame.len();
        let mut file_data = b"prefix".to_vec();
        file_data.extend_from_slice(&first_frame);
        file_data.extend_from_slice(&second.to_contiguous_frame());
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
        file_data.extend_from_slice(&target.to_contiguous_frame());
        file_data.extend_from_slice(&following.to_contiguous_frame());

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

        let following_offset = target_offset + restored.to_contiguous_frame().len() as u64;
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

        let first_frame = first.to_contiguous_frame();
        let second_offset = b"prefix".len() + first_frame.len();
        let mut file_data = b"prefix".to_vec();
        file_data.extend_from_slice(&first_frame);
        file_data.extend_from_slice(&second.to_contiguous_frame());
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
            vec![2, 4, 1, 3]
        );
        assert!(!path.join("00000000.chunk").exists());
        assert!(path.join("00000001.chunk").is_file());
        assert!(path.join("00000002.chunk").is_file());
        assert!(path.join("00000003.chunk").is_file());
        assert!(path.join("00000004.chunk").is_file());
    }

    #[test]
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
                schunk.attach_frame(missing_frame.clone(), storage);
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
            assert!(schunk.update_chunk(0, b"updated").is_err());
            assert_unchanged_after_failure(&schunk, &expected);

            let (mut schunk, expected) = make_schunk();
            assert!(schunk.replace_compressed_chunk(0, &raw_chunk).is_err());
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
            Err("Cannot append two short chunks to frame")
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
            Err("Cannot add fixed metalayers to attached frame with chunks")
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
        c_style.attach_frame(missing_frame, FrameStorage::Contiguous);
        assert_eq!(
            blosc2_meta_add(&mut c_style, "new-c", b"meta"),
            BLOSC2_ERROR_FAILURE
        );
        assert_eq!(c_style.metalayer("new-c"), None);

        assert_eq!(
            blosc2_meta_update(&mut c_style, "fixed", b"upd"),
            BLOSC2_ERROR_FAILURE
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
        schunk.attach_frame(missing_frame, FrameStorage::Contiguous);

        assert_eq!(
            blosc2_vlmeta_add(&mut schunk, "new-vl", b"meta", None),
            BLOSC2_ERROR_FAILURE
        );
        assert_eq!(schunk.vlmetalayer("new-vl"), None);

        assert_eq!(
            blosc2_vlmeta_update(&mut schunk, "vl", b"new-vl", None),
            BLOSC2_ERROR_FAILURE
        );
        assert_eq!(schunk.vlmetalayer("vl"), Some(&b"old-vl"[..]));

        assert_eq!(
            blosc2_vlmeta_delete(&mut schunk, "vl"),
            BLOSC2_ERROR_FAILURE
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
        schunk.attach_frame(frame_path.clone(), FrameStorage::Contiguous);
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
        assert_eq!(err.kind(), std::io::ErrorKind::AlreadyExists);

        assert_eq!(std::fs::read(&frame_path).unwrap(), old_frame);
        let restored = Schunk::open_frame_at(&frame_path, 0).unwrap();
        assert_eq!(restored.decompress_all().unwrap(), b"persisted");
    }

    #[test]
    fn test_attached_mutations_keep_what_surrounds_the_frame() {
        type Mutation = fn(&mut Schunk) -> Result<(), &'static str>;
        let mutations: [Mutation; 6] = [
            |s| s.append_buffer(&mixed_data(4000)).map(|_| ()),
            |s| s.insert_buffer(0, &mixed_data(4000)).map(|_| ()),
            |s| s.update_chunk(0, &[7; 4000]).map(|_| ()),
            |s| s.delete_chunk(0).map(|_| ()),
            |s| s.set_slice(3, &[9; 8]),
            |s| s.add_vlmetalayer("vl", b"content"),
        ];
        let dir = tempfile::tempdir().unwrap();
        let mut schunk = schunk_with_typesize(1);
        schunk.append_buffer(&mixed_data(4000)).unwrap();
        schunk.append_buffer(&[5; 4000]).unwrap();
        let other = schunk.to_contiguous_frame();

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
    fn test_attached_delete_writes_chunks_changed_in_memory_only() {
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
            |s| s.chunks[2] = s.chunks[0].clone(),
            |s| s.chunks.push(s.chunks[0].clone()),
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
                let largest = opened.chunks[0].len() as i64;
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
