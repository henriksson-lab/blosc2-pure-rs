//! What callers can ask about the file of an attached frame, and frames in their buffers.

use super::*;

/// Chunks of the index to look at for the end of a chunk, as in C-Blosc2.
const END_LOOKAHEAD: usize = 64;
const NO_FRAME_FILE: &str = "Only contiguous frames on disk have their chunks in one file";

impl Schunk {
    /// Place and length of a chunk in the file of an attached contiguous frame, for example
    /// to have the system read it ahead. The chunk itself is not read.
    ///
    /// The length goes to the next chunk. This is the compressed size if the chunks were
    /// written in order, otherwise it can be more. It is 0 for chunks that are only a mark
    /// in the index, such as zeros.
    pub fn chunk_range(&self, nchunk: usize) -> Result<(u64, u64), &'static str> {
        let frame = self.attached_frame.as_ref();
        let stored = frame.and_then(|frame| match frame.storage {
            FrameStorage::Contiguous => Some((frame.offset, self.stored_frame()?)),
            FrameStorage::Sparse => None,
        });
        let (frame_offset, stored) = stored.ok_or(NO_FRAME_FILE)?;
        let offsets = &stored.offsets;
        let &start = offsets.get(nchunk).ok_or("Chunk index out of range")?;
        let is_stored = |&offset: &u64| offset >> 63 == 0;
        let data = frame_offset + stored.header.len() as u64;
        if !is_stored(&start) {
            return Ok((data, 0));
        }
        let data_end = stored.data_cbytes;
        if start + BLOSC_EXTENDED_HEADER_LENGTH as u64 > data_end {
            return Err("The chunk is outside of the frame");
        }
        let mut following = offsets[nchunk + 1..].iter().take(END_LOOKAHEAD).copied();
        let next = following.find(is_stored);
        let end = next.filter(|&next| next > start && next < data_end);
        let mut nbytes = end.unwrap_or(data_end) - start;
        if self.chunksize > 0 {
            nbytes = nbytes.min((self.chunksize + BLOSC2_MAX_OVERHEAD) as u64);
        }
        Ok((data + start, nbytes))
    }

    /// Wait until everything that was written to an attached frame is on the disk, and
    /// return errors that the system only finds then, for example a full quota on a network
    /// file system. Nothing happens for schunks in memory.
    ///
    /// For a sparse frame this goes through the files of all chunks.
    pub fn flush(&self) -> std::io::Result<()> {
        let Some(frame) = &self.attached_frame else {
            return Ok(());
        };
        let path = resolve_symlink(&frame.path);
        if frame.storage == FrameStorage::Contiguous {
            sync_file(&path)?;
        } else {
            for entry in std::fs::read_dir(&path)? {
                let entry = entry?;
                if entry.file_type()?.is_file() {
                    match sync_file(&entry.path()) {
                        // Somebody else changed the frame meanwhile.
                        Err(err) if err.kind() == std::io::ErrorKind::NotFound => (),
                        synced => synced?,
                    }
                }
            }
            sync_dir(&path)?;
        }
        // The name of a new file.
        path.parent().map_or(Ok(()), sync_dir)
    }

    /// [`Self::to_contiguous_frame`] in a buffer from `alloc`, which gets the length of the
    /// frame. `Ok(None)` if it has no such buffer.
    pub fn to_contiguous_frame_in<'a>(
        &self,
        alloc: impl FnOnce(usize) -> Option<&'a mut [u8]>,
    ) -> std::io::Result<Option<&'a mut [u8]>> {
        let mut write_into = |len: usize, write: &dyn Fn(&mut &mut [u8]) -> std::io::Result<()>| {
            let Some(buffer) = alloc(len) else {
                return Ok(None);
            };
            let Some(frame) = buffer.get_mut(..len) else {
                return Err(std::io::ErrorKind::WriteZero.into());
            };
            write(&mut &mut *frame)?;
            Ok(Some(frame))
        };
        if let Some(frame) = self.borrowed_contiguous_frame() {
            return write_into(frame.len(), &|out| out.write_all(frame));
        }
        let contents = self.last_contents();
        let parts = self.frame_parts(&contents);
        validate_info(&parts.info)?;
        let len = usize::try_from(parts.layout(false).frame_len());
        let len = len.map_err(|_| std::io::ErrorKind::OutOfMemory)?;
        write_into(len, &|out| parts.write_to(out).map(|_| ()))
    }
}

fn sync_file(path: &Path) -> std::io::Result<()> {
    let mut options = std::fs::OpenOptions::new();
    // Windows only does this for files that are open for writing.
    options.read(true).write(cfg!(windows));
    match options.open(path) {
        // Then this schunk has not written it either.
        Err(err) if cfg!(windows) && err.kind() == std::io::ErrorKind::PermissionDenied => Ok(()),
        file => file?.sync_all(),
    }
}

/// Some systems cannot open directories, or not all of them.
fn sync_dir(path: &Path) -> std::io::Result<()> {
    let path = match path.as_os_str().is_empty() {
        true => Path::new("."),
        false => path,
    };
    match cfg!(unix).then(|| std::fs::File::open(path)) {
        Some(Ok(dir)) => match dir.sync_all() {
            Err(err) if err.kind() == std::io::ErrorKind::InvalidInput => Ok(()),
            synced => synced,
        },
        _ => Ok(()),
    }
}

/// C-style form of [`Schunk::chunk_range`].
pub fn blosc2_schunk_get_chunk_range(
    schunk: &Schunk,
    nchunk: i64,
    offset: &mut i64,
    nbytes: &mut i64,
) -> i32 {
    let range = usize::try_from(nchunk).ok().map(|n| schunk.chunk_range(n));
    let Some(Ok((start, len))) = range else {
        return BLOSC2_ERROR_INVALID_PARAM;
    };
    (*offset, *nbytes) = (start as i64, len as i64);
    BLOSC2_ERROR_SUCCESS
}

/// C-style form of [`Schunk::flush`].
pub fn blosc2_schunk_flush(schunk: &Schunk) -> i32 {
    schunk.flush().map_or_else(
        |err| schunk_file_write_error_code(&err),
        |()| BLOSC2_ERROR_SUCCESS,
    )
}

/// C-style form of [`Schunk::to_contiguous_frame_in`]. Returns the length of the frame.
pub fn blosc2_schunk_to_buffer_alloc<'a>(
    schunk: &Schunk,
    alloc: impl FnOnce(i64) -> Option<&'a mut [u8]>,
) -> i64 {
    match schunk.to_contiguous_frame_in(|len| alloc(len as i64)) {
        Ok(Some(frame)) => frame.len() as i64,
        Ok(None) => i64::from(BLOSC2_ERROR_MEMORY_ALLOC),
        Err(_) => i64::from(BLOSC2_ERROR_SCHUNK_COPY),
    }
}
