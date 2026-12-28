//! What callers can ask about the file of an attached frame, and frames in their buffers.

use super::*;

/// Chunks of the index to look at for the end of a chunk, as in C-Blosc2.
const END_LOOKAHEAD: usize = 64;
const NO_FRAME_FILE: Error =
    Error::NotAllowed("Only contiguous frames on disk have their chunks in one file");

impl Schunk {
    /// Place and length of a chunk in the file of an attached contiguous frame, for example
    /// to have the system read it ahead. The chunk itself is not read.
    ///
    /// The length goes to the next chunk. This is the compressed size if the chunks were
    /// written in order, otherwise it can be more. It is 0 for chunks that are only a mark
    /// in the index, such as zeros.
    pub fn chunk_range(&self, nchunk: usize) -> Result<(u64, u64), Error> {
        let frame = self.attached_frame.as_ref();
        let stored = frame.and_then(|frame| match frame.storage {
            FrameStorage::Contiguous => Some((frame.offset, self.stored_frame()?)),
            FrameStorage::Sparse => None,
        });
        let (frame_offset, stored) = stored.ok_or(NO_FRAME_FILE)?;
        let offsets = stored.offsets();
        let &start = offsets
            .get(nchunk)
            .ok_or(Error::OutOfRange("Chunk index out of range"))?;
        let is_stored = |&offset: &u64| offset >> 63 == 0;
        let data = frame_offset + stored.header_len() as u64;
        if !is_stored(&start) {
            return Ok((data, 0));
        }
        let data_end = stored.data_cbytes();
        if start + BLOSC_EXTENDED_HEADER_LENGTH as u64 > data_end {
            return Err(Error::Invalid("The chunk is outside of the frame"));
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
    /// For a sparse frame the first call goes through the files of all chunks, later ones
    /// only through those that are new since the last one.
    pub fn flush(&self) -> Result<(), Error> {
        let Some(frame) = &self.attached_frame else {
            return Ok(());
        };
        if self.has_waiting_updates() {
            return Err(Error::NotAllowed(
                "The changes since begin_updates are only written by end_updates",
            ));
        }
        let path = resolve_symlink(&frame.path);
        if frame.storage == FrameStorage::Contiguous {
            sync_file(&path)?;
        } else {
            self.flush_sparse_frame(&path)?;
        }
        // The name of a new file.
        Ok(path.parent().map_or(Ok(()), sync_dir)?)
    }

    fn flush_sparse_frame(&self, path: &Path) -> std::io::Result<()> {
        let metadata = std::fs::metadata(path)?;
        let dir = (inode_of(&metadata), CreationTime::of(&metadata));
        let stored = self.stored_frame();
        let offsets = stored.as_ref().map(|stored| stored.offsets());
        let ids = offsets.map(|offsets| {
            let ids = offsets.iter().copied();
            ids.filter(|&offset| frame::special_type_from_offset(offset).is_none())
        });
        let mut last = lock_recovering(&self.flushed);
        let flushed = last.take();
        // A new chunk gets a larger ID than all others, as long as the directory exists.
        let known = flushed.filter(|flushed| cfg!(unix) && flushed.dir == dir);
        let max_id = ids.clone().and_then(|ids| ids.max());
        match (known, ids) {
            (Some(known), Some(ids)) => {
                for id in ids.filter(|&id| known.max_id.is_none_or(|max| id > max)) {
                    let name = sframe_chunk_path_for_id(path, id);
                    sync_if_there(&name.map_err(std::io::Error::other)?)?;
                }
                sync_if_there(&path.join("chunks.b2frame"))?;
            }
            _ => {
                for entry in std::fs::read_dir(path)? {
                    let entry = entry?;
                    if entry.file_type()?.is_file() {
                        sync_if_there(&entry.path())?;
                    }
                }
            }
        }
        sync_dir(path)?;
        *last = offsets.map(|_| FlushedFrame { dir, max_id });
        Ok(())
    }

    /// [`Self::to_contiguous_frame`] in a buffer from `alloc`, which gets the length of the
    /// frame. `Ok(None)` if it has no such buffer.
    pub fn to_contiguous_frame_in<'a>(
        &self,
        alloc: impl FnOnce(usize) -> Option<&'a mut [u8]>,
    ) -> std::io::Result<Option<&'a mut [u8]>> {
        let write_into = |len: usize, write: &dyn Fn(&mut &mut [u8]) -> std::io::Result<()>| {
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
        let present = self.present_to_save()?;
        let schunk = present.get(self);
        let contents = schunk.last_contents();
        let parts = schunk.frame_parts(&contents);
        validate_info(&parts.info)?;
        let len = usize::try_from(parts.layout(false)?.frame_len());
        let len = len.map_err(|_| std::io::ErrorKind::OutOfMemory)?;
        write_into(len, &|out| parts.write_to(out).map(|_| ()))
    }
}

/// What the last [`Schunk::flush`] of a sparse frame left on the disk.
#[derive(Clone, Copy, Debug)]
pub(super) struct FlushedFrame {
    /// The frame gets a new directory when all of it is written.
    dir: ((u64, u64), CreationTime),
    /// The chunk files up to this ID. None are written a second time.
    max_id: Option<u64>,
}

/// Somebody else can change the frame meanwhile and remove files.
fn sync_if_there(path: &Path) -> std::io::Result<()> {
    match sync_file(path) {
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
        synced => synced,
    }
}

fn sync_file(path: &Path) -> std::io::Result<()> {
    let mut options = std::fs::OpenOptions::new();
    // Windows only does this for files that are open for writing.
    options.read(true).write(cfg!(windows));
    #[cfg(test)]
    SYNCED.with_borrow_mut(|files| files.push(path.to_path_buf()));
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
    schunk
        .flush()
        .map_or_else(schunk_file_write_error_code, |()| BLOSC2_ERROR_SUCCESS)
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

#[cfg(test)]
thread_local! {
    static SYNCED: std::cell::RefCell<Vec<PathBuf>> = const { std::cell::RefCell::new(Vec::new()) };
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;

    #[test]
    fn a_flush_of_a_sparse_frame_syncs_new_chunks_only() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("a.b2frame");
        let cparams = CParams {
            typesize: 1,
            ..Default::default()
        };
        let mut schunk = Schunk::new(cparams, DParams::default());
        let data = |nth: u8| (0..200u8).map(|i| i ^ nth).collect::<Vec<_>>();
        for nth in 0..10 {
            schunk.append_buffer(&data(nth)).unwrap();
        }
        schunk.write_sparse_frame_dir(&path).unwrap();
        let mut schunk = Schunk::open_sparse_frame(&path).unwrap();
        let synced = |schunk: &Schunk| {
            SYNCED.take();
            schunk.flush().unwrap();
            let names = SYNCED.take().into_iter();
            let mut ids: Vec<u64> = names
                .filter_map(|path| frame::sframe_chunk_id(path.file_name()?))
                .collect();
            ids.sort_unstable();
            ids
        };
        assert_eq!(synced(&schunk), (0..10).collect::<Vec<_>>());
        assert!(synced(&schunk).is_empty());
        schunk.append_buffer(&data(10)).unwrap();
        schunk.update_buffer(3, &data(77)).unwrap();
        assert_eq!(synced(&schunk), [10, 11]);
        // The largest ID goes, and is not used again.
        schunk.delete_chunk(3).unwrap();
        schunk.append_buffer(&data(12)).unwrap();
        let ids = synced(&schunk);
        assert!(!ids.is_empty() && ids.len() <= 2 && ids[0] > 11, "{ids:?}");

        // Another directory takes its place, with other files of the same names.
        let old = dir.path().join("old");
        std::fs::rename(&path, &old).unwrap();
        let content = Schunk::open_sparse_frame(&old).unwrap();
        content.write_sparse_frame_dir(&path).unwrap();
        assert_eq!(synced(&schunk).len(), 11);
    }
}
