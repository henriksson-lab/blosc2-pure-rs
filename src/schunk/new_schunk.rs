//! New schunks whose chunks come one by one, in memory or directly in a file.

use super::*;

/// How the frame of a new super-chunk is stored on disk, see [`Schunk::create`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Storage {
    /// One file, instead of a directory with a file for each chunk.
    pub contiguous: bool,
    pub params: StdioParams,
}

impl Storage {
    pub(crate) fn kind(self) -> FrameStorage {
        match self.contiguous {
            true => FrameStorage::Contiguous,
            false => FrameStorage::Sparse,
        }
    }
}

/// Where a new schunk goes if it is not in memory.
#[derive(Clone, Copy, Debug)]
pub(crate) struct NewFile<'a> {
    path: &'a Path,
    storage: Storage,
}

impl<'a> NewFile<'a> {
    /// `path` is a normalized one. There must be nothing yet.
    pub(crate) fn new(path: &'a Path, storage: Storage) -> Result<Self, Error> {
        match path.exists() {
            true => Err(DESTINATION_EXISTS),
            false => Ok(Self { path, storage }),
        }
    }

    /// Write a schunk that is in memory, and go on with the file.
    pub(crate) fn save(self, schunk: Schunk) -> Result<Schunk, Error> {
        match self.storage.contiguous {
            true => schunk.write_contiguous_frame_path(self.path).map(|_| ())?,
            false => schunk.write_sparse_frame_dir(self.path)?,
        }
        self.open(schunk)
    }

    /// The file, with the parameters that `schunk` was made with, like in C.
    fn open(self, schunk: Schunk) -> Result<Schunk, Error> {
        let mut opened = Schunk::open_with(self.path, 0, self.storage.params)?;
        opened.cparams = schunk.cparams;
        opened.dparams = schunk.dparams;
        Ok(opened)
    }
}

pub(crate) const DESTINATION_EXISTS: Error =
    Error::CannotWrite("There already is something at the path of the new frame");

/// Takes the chunks of a new schunk. With a file, no chunk stays in memory, and the file is
/// at its place only after [`Self::finish`].
pub(crate) struct SchunkBuilder<'a> {
    /// Gets its chunks at the end, in one change.
    schunk: Schunk,
    /// Empty if there is a file.
    chunks: Vec<ChunkBytes>,
    file: Option<(NewFile<'a>, FrameStream)>,
}

enum FrameStream {
    Contiguous(
        ContiguousFrameStagingFile,
        frame::FixedFrameStreamWriter<BufWriter<std::fs::File>>,
    ),
    Sparse(frame::SframeStreamWriter),
}

impl<'a> SchunkBuilder<'a> {
    /// `schunk` has the parameters and all metadata, but no chunks. In a file they all must
    /// have the same size, except for a smaller last one.
    pub(crate) fn new(schunk: Schunk, file: Option<NewFile<'a>>) -> Result<Self, Error> {
        let file = match file {
            None => None,
            Some(file) => {
                validate_info(&schunk.frame_info())?;
                let stream = match file.storage.kind() {
                    FrameStorage::Contiguous => {
                        let (staging, output) = ContiguousFrameStagingFile::create(file.path)?;
                        let output = BufWriter::new(output);
                        let stream = frame::FixedFrameStreamWriter::new(&schunk, output)?;
                        FrameStream::Contiguous(staging, stream)
                    }
                    FrameStorage::Sparse => {
                        FrameStream::Sparse(frame::SframeStreamWriter::new(&schunk, file.path)?)
                    }
                };
                Some((file, stream))
            }
        };
        Ok(Self {
            schunk,
            chunks: Vec::new(),
            file,
        })
    }

    /// Compresses the data of chunks for [`Self::append`].
    pub(crate) fn chunk_writer(&self) -> ChunkWriter {
        self.schunk.chunk_writer()
    }

    pub(crate) fn append(&mut self, chunk: ChunkBytes) -> Result<(), Error> {
        match &mut self.file {
            None => self.chunks.push(chunk),
            Some((_, FrameStream::Contiguous(_, stream))) => {
                stream.append_compressed_chunk(&chunk)?
            }
            Some((_, FrameStream::Sparse(stream))) => stream.append_compressed_chunk(&chunk)?,
        }
        Ok(())
    }

    /// The new schunk, attached to its file if there is one.
    pub(crate) fn finish(mut self) -> Result<Schunk, Error> {
        let Some((file, stream)) = self.file else {
            if !self.chunks.is_empty() {
                self.schunk.append_chunks(self.chunks)?;
            }
            return Ok(self.schunk);
        };
        match stream {
            FrameStream::Contiguous(staging, stream) => {
                let output = stream.finish()?.into_inner();
                drop(output.map_err(|err| err.into_error())?);
                staging.publish(file.path)?;
            }
            FrameStream::Sparse(stream) => stream.finish()?,
        }
        file.open(self.schunk)
    }
}

impl Schunk {
    /// Make a super-chunk without chunks in a new file or directory. Everything that is added
    /// to it is written there at once, see [`Self::open`]. There must be nothing at `path` yet.
    ///
    /// ```
    /// use blosc2_pure_rs::schunk::{Schunk, StdioParams, Storage};
    /// use blosc2_pure_rs::compress::{CParams, DParams};
    ///
    /// let dir = tempfile::tempdir()?;
    /// let path = dir.path().join("data.b2frame");
    /// let storage = Storage { contiguous: true, params: StdioParams::default() };
    /// let mut schunk = Schunk::create(&path, CParams::default(), DParams::default(), storage)?;
    /// schunk.append_buffer(b"some data")?;
    /// assert_eq!(Schunk::open_frame_at(&path, 0)?.decompress_all()?, b"some data");
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn create(
        path: impl AsRef<Path>,
        cparams: CParams,
        dparams: DParams,
        storage: Storage,
    ) -> Result<Self, Error> {
        let path = normalized_path(path.as_ref());
        let file = NewFile::new(path.as_ref(), storage)?;
        SchunkBuilder::new(Schunk::new(cparams, dparams), Some(file))?.finish()
    }
}

/// Compressed chunks that a change of a file holds in memory. Larger changes are done in
/// parts, each of which is complete in the file. With the last chunk, it should not come to
/// what [`frame_file`] would do in parts again.
const PART_BYTES: usize = 48 << 20;

#[cfg(test)]
thread_local! {
    /// Instead of [`PART_BYTES`], also in memory.
    pub(crate) static PART_BYTES_FOR_TEST: std::cell::Cell<Option<usize>> =
        const { std::cell::Cell::new(None) };
}

impl Schunk {
    /// Bytes of new compressed chunks after which a change is written. In memory they are
    /// not copied, so there is no reason to do a change in parts.
    pub(crate) fn part_bytes(&self) -> usize {
        #[cfg(test)]
        if let Some(bytes) = PART_BYTES_FOR_TEST.get() {
            return bytes;
        }
        match self.attached_frame.is_some() || self.is_view_of_attached_frame() {
            true => PART_BYTES,
            false => usize::MAX,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use frame_file::FAIL_AFTER_FIRST_CHUNK;

    const CHUNK: usize = 1 << 16;

    /// Data that cannot be compressed.
    fn noise(seed: u64, len: usize) -> Vec<u8> {
        let mut state = seed | 1;
        let mut next = || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state as u8
        };
        (0..len).map(|_| next()).collect()
    }

    fn open_new(path: &Path, data: &[u8]) -> Schunk {
        let mut schunk = Schunk::new(CParams::default(), DParams::default());
        for chunk in data.chunks(CHUNK) {
            schunk.append_buffer(chunk).unwrap();
        }
        schunk.write_contiguous_frame_path(path).unwrap();
        Schunk::open(path.to_str().unwrap()).unwrap()
    }

    #[test]
    fn a_large_change_needs_room_for_a_few_parts_only() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("frame");
        let mut schunk = open_new(&path, &noise(1, 100 * CHUNK));
        let size = std::fs::metadata(&path).unwrap().len();
        PART_BYTES_FOR_TEST.set(Some(4 * CHUNK));
        for seed in 2..5 {
            let new = noise(seed, 100 * CHUNK);
            schunk.set_slice(0, &new).unwrap();
            let grown = std::fs::metadata(&path).unwrap().len();
            assert!(grown < size + 12 * CHUNK as u64, "{size} {grown}");
            assert!(schunk.get_slice(0, new.len()).unwrap() == new);
        }
        PART_BYTES_FOR_TEST.set(None);
    }

    #[test]
    fn after_a_change_that_stopped_half_way_the_schunk_is_as_the_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("frame");
        let old = noise(1, 3 * CHUNK);
        let mut schunk = open_new(&path, &old);
        let new = noise(2, 3 * CHUNK);
        FAIL_AFTER_FIRST_CHUNK.set(true);
        assert_eq!(schunk.set_slice(0, &new), Err(Error::PartlyWritten));
        let expected = [&new[..CHUNK], &old[CHUNK..]].concat();
        let is_as_expected = |schunk: &Schunk| schunk.get_slice(0, old.len()).unwrap() == expected;
        assert!(is_as_expected(&schunk));
        assert!(is_as_expected(
            &Schunk::open(path.to_str().unwrap()).unwrap()
        ));

        // The handle goes on from there.
        schunk.append_buffer(&old[..CHUNK]).unwrap();
        assert!(is_as_expected(&schunk));
        schunk.set_slice(0, &new).unwrap();
        let saved = Schunk::open(path.to_str().unwrap()).unwrap();
        for schunk in [&schunk, &saved] {
            assert_eq!(schunk.nchunks(), 4);
            assert!(schunk.get_slice(0, new.len()).unwrap() == new);
        }
    }
}
