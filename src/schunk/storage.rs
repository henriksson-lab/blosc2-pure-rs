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

/// An attached frame as it was last written or read. Changes use it to write only what
/// is new, after checking that the file is still the same.
#[derive(Clone, Debug)]
pub(super) struct StoredFrame {
    /// `None` if the next change has to write all of it.
    pub(super) file: Option<FileIdentity>,
    pub(super) header: Vec<u8>,
    /// Offsets chunk and trailer.
    pub(super) tail: Vec<u8>,
    /// Place of each chunk. Frames without data have none.
    pub(super) offsets: Vec<u64>,
    pub(super) data_cbytes: u64,
    pub(super) is_sparse: bool,
    /// Chunks can be added to this contiguous frame without rewriting it. That is only
    /// done from the second time on.
    pub(super) is_appendable: bool,
    /// The frame was only read so far. The first append then looks for missing chunk
    /// files, later ones do not. Other changes always do.
    pub(super) is_only_read: bool,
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
        let number = |at: usize| i32::from_be_bytes(self.header[at..at + 4].try_into().unwrap());
        frame::special_offset_typesize(number(48), number(58))
    }

    /// Whether every chunk with data has a place of its own.
    fn has_unique_offsets(&self) -> bool {
        let mut seen = std::collections::HashSet::with_capacity(self.offsets.len());
        self.offsets
            .iter()
            .filter(|&&offset| frame::special_type_from_offset(offset).is_none())
            .all(|&offset| seen.insert(offset))
    }
}

/// Make a change of the attached `frame`. `old` is what is known about it.
///
/// Only new chunks are written if the frame allows that, otherwise all of it.
pub(super) fn store_frame(
    frame: &AttachedFrame,
    old: Option<&StoredFrame>,
    change: &Change<'_>,
    keeps_deleted_data: bool,
) -> Result<StoredFrame, &'static str> {
    let written = match frame.storage {
        FrameStorage::Contiguous => store_contiguous_frame(frame, old, change, keeps_deleted_data),
        FrameStorage::Sparse => frame::store_sframe(frame, old, change),
    };
    written.map_err(sframe_write_error)
}

fn store_contiguous_frame(
    frame: &AttachedFrame,
    old: Option<&StoredFrame>,
    change: &Change<'_>,
    keeps_deleted_data: bool,
) -> std::io::Result<StoredFrame> {
    let edit = change.edit;
    let only_appends = edit.only_appends(change.chunks.len());
    validate_info(&change.info)?;
    // Chunks that stay would have to be stored in another way if the typesize for
    // special ones changes.
    let usable = old.filter(|old| {
        old.offsets.len() == change.chunks.len()
            && change.info.nbytes > 0
            && old.special_typesize() == change.info.special_typesize()
    });
    if let Some((old, file)) = usable.and_then(|old| Some((old, old.file?))) {
        let changed = if only_appends && old.is_appendable {
            append_to_contiguous_frame(frame, old, file, change)?
        } else if keeps_deleted_data && old.has_unique_offsets() {
            delete_from_contiguous_frame(frame, old, file, change)?
        } else {
            None
        };
        if let Some(changed) = changed {
            return Ok(changed);
        }
    }
    let parts = frame::FrameParts::new(change.info, edit.chunks_after(change.chunks));
    let (mut stored, file) = replace_contiguous_frame(&parts, &frame.path, frame.offset)?;
    // Frames without data have no chunks at all, whatever is in memory.
    stored.file = file.filter(|_| change.info.nbytes > 0);
    stored.is_appendable = match edit.is_empty() {
        true => old.is_some_and(|old| old.is_appendable),
        false => only_appends,
    };
    Ok(stored)
}

/// Whether `file` still holds the frame `old`.
fn holds_stored_frame(
    file: &mut std::fs::File,
    frame_start: u64,
    old: &StoredFrame,
) -> std::io::Result<bool> {
    let data_end = frame_start + old.header.len() as u64 + old.data_cbytes;
    for (start, expected) in [(frame_start, &old.header), (data_end, &old.tail)] {
        let mut found = vec![0u8; expected.len()];
        file.seek(SeekFrom::Start(start))?;
        file.read_exact(&mut found)?;
        if found != *expected {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Write new chunks in place of the old offsets and trailer, which follow them again,
/// and then the header.
///
/// Returns `None`, without any change, if the file is not exactly as `old` says or has
/// something after the frame. After an error the old header, tail and length are put back.
fn append_to_contiguous_frame(
    frame: &AttachedFrame,
    old: &StoredFrame,
    old_file: FileIdentity,
    change: &Change<'_>,
) -> std::io::Result<Option<StoredFrame>> {
    let special_typesize = change.info.special_typesize();
    let mut offsets = old.offsets.clone();
    let mut data_cbytes = old.data_cbytes;
    let mut data = Vec::new();
    for (_, chunk) in &change.edit.inserted {
        if let Some(special) = frame::special_offset_for_chunk(chunk, special_typesize) {
            offsets.push(special);
            continue;
        }
        offsets.push(data_cbytes);
        if let Some(stored) = frame::stored_frame_chunk(chunk, special_typesize)? {
            data_cbytes += stored.len() as u64;
            data.push(stored);
        }
    }
    let (header, tail) = frame::header_and_tail(&change.info, &offsets, data_cbytes, false);
    if header.len() != old.header.len() {
        return Ok(None);
    }

    let mut options = std::fs::OpenOptions::new();
    options.read(true).write(true);
    let Ok((mut file, _change)) = open_frame_file_for_change(&frame.path, &options) else {
        return Ok(None);
    };
    let _lock = lock_frame_for_writing(&file);
    let unchanged = FileIdentity::of(&file.metadata()?) == Some(old_file);
    let header_start = frame.offset;
    let data_end = header_start + old.header.len() as u64 + old.data_cbytes;
    if !unchanged
        || data_end + old.tail.len() as u64 != old_file.len
        || !holds_stored_frame(&mut file, header_start, old)?
    {
        return Ok(None);
    }

    let mut write = || {
        file.seek(SeekFrom::Start(data_end))?;
        for chunk in &data {
            file.write_all(chunk)?;
        }
        file.write_all(&tail)?;
        let len = file.stream_position()?;
        if len < old_file.len {
            file.set_len(len)?;
        }
        // Last, since it makes the rest valid.
        file.seek(SeekFrom::Start(header_start))?;
        file.write_all(&header)
    };
    if let Err(err) = write() {
        let mut undo = || {
            file.seek(SeekFrom::Start(data_end))?;
            file.write_all(&old.tail)?;
            file.set_len(old_file.len)?;
            file.seek(SeekFrom::Start(header_start))?;
            file.write_all(&old.header)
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
    Ok(Some(StoredFrame {
        file: Some(identity.unwrap_or(old_file)),
        header,
        tail,
        offsets,
        data_cbytes,
        is_only_read: false,
        ..*old
    }))
}

/// Write the frame without the deleted chunks but with their data. Returns `None`,
/// without any change, if the file is not exactly as `old` says.
fn delete_from_contiguous_frame(
    frame: &AttachedFrame,
    old: &StoredFrame,
    old_file: FileIdentity,
    change: &Change<'_>,
) -> std::io::Result<Option<StoredFrame>> {
    let edit = change.edit;
    if !edit.replaced.is_empty() || !edit.inserted.is_empty() || edit.order.is_some() {
        return Ok(None);
    }
    let mut offsets = old.offsets.clone();
    edit.apply_to(&mut offsets, [], []);
    let (header, tail) = frame::header_and_tail(&change.info, &offsets, old.data_cbytes, false);
    if header.len() != old.header.len() {
        return Ok(None);
    }
    let (mut source, _change) =
        open_frame_file_for_change(&frame.path, std::fs::OpenOptions::new().read(true))?;
    if FileIdentity::of(&source.metadata()?) != Some(old_file)
        || !holds_stored_frame(&mut source, frame.offset, old)?
    {
        return Ok(None);
    }

    let path = &resolve_symlink(&frame.path);
    let (staging, staging_file) = ContiguousFrameStagingFile::create(path)?;
    let mut writer = BufWriter::new(staging_file);
    source.rewind()?;
    std::io::copy(
        &mut Read::by_ref(&mut source).take(frame.offset),
        &mut writer,
    )?;
    writer.write_all(&header)?;
    source.seek(SeekFrom::Current(old.header.len() as i64))?;
    let copied = std::io::copy(
        &mut Read::by_ref(&mut source).take(old.data_cbytes),
        &mut writer,
    )?;
    if copied != old.data_cbytes {
        return Err(std::io::ErrorKind::UnexpectedEof.into());
    }
    writer.write_all(&tail)?;
    source.seek(SeekFrom::Current(old.tail.len() as i64))?;
    std::io::copy(&mut source, &mut writer)?;
    drop(source);
    writer.flush()?;
    drop(writer.into_inner().map_err(|err| err.into_error())?);
    Ok(Some(StoredFrame {
        file: staging.publish(path)?,
        header,
        tail,
        offsets,
        data_cbytes: old.data_cbytes,
        is_sparse: false,
        is_appendable: false,
        is_only_read: false,
    }))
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
        open_frame_file_for_change(path, std::fs::OpenOptions::new().read(true))?;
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
    validate_info(&parts.info)?;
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
    let written = parts.write_to(&mut writer)?;
    if let Some(mut source) = suffix {
        std::io::copy(&mut source, &mut writer)?;
    }
    writer.flush()?;
    drop(writer.into_inner().map_err(|err| err.into_error())?);
    Ok((written, staging.publish(path)?))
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

/// Read the frame at `offset`, and tell which file it is from.
pub(super) fn read_declared_frame_from_file(
    path: &Path,
    offset: u64,
) -> Result<(Vec<u8>, Option<FileIdentity>), String> {
    let file = &mut open_frame_file(path).map_err(|e| format!("Failed to read file: {e}"))?;
    let _lock = lock_frame_for_reading(file);
    let metadata = file
        .metadata()
        .map_err(|e| format!("Failed to read file metadata: {e}"))?;
    // Before reading, so that changes by others meanwhile are noticed later.
    let identity = FileIdentity::of(&metadata);
    let file_len = metadata.len();
    if offset > file_len {
        return Err("Frame offset beyond end of file".into());
    }
    let remaining = file_len - offset;
    let remaining_usize = usize::try_from(remaining)
        .map_err(|_| "Frame is too large for this platform".to_string())?;
    if remaining_usize == 0 {
        return Ok((Vec::new(), identity));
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
    Ok((frame_buf, identity))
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
    /// Serialize to a contiguous frame in memory (b2frame format).
    ///
    /// Methods of this type only accept metalayers that fit in a frame. If the public
    /// `metalayers` or `vlmetalayers` were edited directly, use
    /// [`frame::write_frame_to_writer`], which can also write to a `Vec`: it returns an
    /// error for names that are too long, where this may panic or return an unreadable
    /// frame.
    pub fn to_contiguous_frame(&self) -> Vec<u8> {
        frame::write_frame(self)
    }

    /// Return the C-style frame length estimate.
    ///
    /// Attached schunks report the current attached frame length. Unattached
    /// schunks match `blosc2_schunk_frame_len`: compressed data bytes plus the
    /// offsets table size.
    pub fn frame_len(&self) -> Result<i64, &'static str> {
        let known = match (&self.attached_frame, &self.read_from) {
            (Some(_), _) => self.stored_frame().map(|stored| stored.frame_len()),
            (None, Some(read)) if self.is_current() => read.frame_len,
            _ => None,
        };
        if let Some(frame_len) = known {
            return i64::try_from(frame_len).map_err(|_| "Frame too large");
        }
        let offsets_len = self
            .nchunks()
            .checked_mul(std::mem::size_of::<i64>() as i64)
            .ok_or("Frame too large")?;
        let cbytes = match self.is_current() {
            true => self.cbytes,
            false => self.last_contents().totals().cbytes,
        };
        cbytes.checked_add(offsets_len).ok_or("Frame too large")
    }

    /// Return the exact serialized contiguous frame length in bytes.
    pub fn serialized_frame_len(&self) -> Result<i64, &'static str> {
        i64::try_from(self.to_contiguous_frame().len()).map_err(|_| "Frame too large")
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
    pub fn from_contiguous_frame(data: &[u8]) -> Result<Self, String> {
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
        let contents = self.last_contents();
        let (stored, _) =
            write_contiguous_frame_file(&self.frame_parts(&contents), path.as_ref(), None)?;
        i64::try_from(stored.frame_len())
            .map_err(|_| std::io::Error::new(std::io::ErrorKind::InvalidData, "Frame too large"))
    }

    /// Append this schunk as a contiguous frame to `path`.
    ///
    /// Returns the byte offset where the frame starts.
    pub fn append_contiguous_frame_file(&self, path: impl AsRef<Path>) -> std::io::Result<u64> {
        let contents = self.last_contents();
        let parts = self.frame_parts(&contents);
        validate_info(&parts.info)?;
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
            parts.write_to(&mut writer)?;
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
        let path = normalized_path(path.as_ref());
        frame::write_sframe_dir(self, path.as_ref())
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
        Self::open_contiguous_frame_at(Path::new(path), 0)
    }

    fn open_contiguous_frame_at(path: &Path, offset: u64) -> Result<Self, String> {
        let (data, file) = read_declared_frame_from_file(path, offset)?;
        let mut schunk = Self::from_contiguous_frame(&data)?;
        // The frame was checked, but C leaves any size in one without data.
        let header_len = i32::from_be_bytes(data[11..15].try_into().unwrap()) as usize;
        let data_cbytes = match schunk.nbytes > 0 {
            true => u64::from_be_bytes(data[39..47].try_into().unwrap()),
            false => 0,
        };
        let (header, rest) = data.split_at(header_len);
        let tail = rest.get(data_cbytes as usize..).unwrap_or_default();
        let offsets = schunk.read_from.take().map_or(Vec::new(), |read| {
            Arc::try_unwrap(read).map_or(Vec::new(), |read| read.offsets)
        });
        schunk.set_stored_frame(StoredFrame {
            file: file.filter(|_| schunk.nbytes > 0),
            header: header.to_vec(),
            tail: tail.to_vec(),
            offsets,
            data_cbytes,
            is_sparse: false,
            is_appendable: false,
            is_only_read: true,
        });
        schunk.attach_frame(path.to_path_buf(), FrameStorage::Contiguous, offset);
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
            return Self::open_sparse_frame_at(path.as_ref(), offset);
        }
        Self::open_contiguous_frame_at(path.as_ref(), offset)
    }

    fn open_sparse_frame_at(path: &Path, offset: u64) -> Result<Self, String> {
        let (mut schunk, stored) = frame::read_stored_sframe_at(path, offset)?;
        schunk.read_from = None;
        schunk.set_stored_frame(stored);
        schunk.attach_frame(path.to_path_buf(), FrameStorage::Sparse, offset);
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
        Self::open_sparse_frame_at(path.as_ref(), 0)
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

    pub(super) fn attach_frame(&mut self, path: PathBuf, storage: FrameStorage, offset: u64) {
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

    /// What a frame is made of, with the chunks from [`Self::last_contents`].
    pub(super) fn frame_parts<'a>(&'a self, contents: &'a Contents) -> frame::FrameParts<'a> {
        let info = self.metadata().frame_info(contents.totals());
        frame::FrameParts::new(info, contents.chunks().iter())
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
        attached_frame: Option<AttachedFrame>,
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
            attached_frame: schunk.attached_frame.clone(),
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
            ChunkHeader::read(&opened.stored_chunks()[0])
                .unwrap()
                .special_type(),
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

        let full_len = opened.stored_chunks()[0].len();
        let tail_len = opened.stored_chunks()[2].len();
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
        c_style.attach(missing_frame, FrameStorage::Contiguous);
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
        schunk.attach(missing_frame, FrameStorage::Contiguous);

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
                s.replace_compressed_chunk(2, &s.chunk(0).unwrap()).unwrap();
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
