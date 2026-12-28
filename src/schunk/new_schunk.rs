//! New schunks whose chunks come one by one, in memory or directly in a file.

use super::*;

/// Where a new schunk goes if it is not in memory.
#[derive(Clone, Copy, Debug)]
pub(crate) struct NewFile<'a> {
    /// There must be nothing yet.
    pub(crate) path: &'a Path,
    pub(crate) storage: FrameStorage,
}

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

/// An error of the chunks, or of the file.
#[derive(Debug)]
pub(crate) enum BuildError {
    Data(&'static str),
    File(String),
}

impl From<&'static str> for BuildError {
    fn from(err: &'static str) -> Self {
        Self::Data(err)
    }
}

impl From<std::io::Error> for BuildError {
    fn from(err: std::io::Error) -> Self {
        Self::File(format!("Failed to write frame: {err}"))
    }
}

impl BuildError {
    /// The error of a schunk that is built in memory.
    pub(crate) fn in_memory(self) -> &'static str {
        match self {
            Self::Data(err) => err,
            Self::File(_) => "Failed to write frame",
        }
    }
}

impl<'a> SchunkBuilder<'a> {
    /// `schunk` has the parameters and all metadata, but no chunks. In a file they all must
    /// have the same size, except for a smaller last one.
    pub(crate) fn new(schunk: Schunk, file: Option<NewFile<'a>>) -> Result<Self, BuildError> {
        let file = match file {
            None => None,
            Some(file) => {
                validate_info(&schunk.frame_info())?;
                let stream = match file.storage {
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

    pub(crate) fn append(&mut self, chunk: ChunkBytes) -> Result<(), BuildError> {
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
    pub(crate) fn finish(mut self) -> Result<Schunk, BuildError> {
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
        let mut opened = Schunk::open_frame_at(file.path, 0).map_err(BuildError::File)?;
        // Like in C, it keeps working with the parameters that it was made with.
        opened.cparams = self.schunk.cparams;
        opened.dparams = self.schunk.dparams;
        Ok(opened)
    }
}

/// Compressed chunks that a change of a file holds in memory. Larger changes are done in
/// parts, each of which is complete in the file. With the last chunk, it should not come to
/// what [`frame_file`] would do in parts again.
const PART_BYTES: usize = 48 << 20;

/// A change that was done in parts failed after the first one.
pub(crate) const PARTLY_WRITTEN: &str = "Only a part of the change was written, then it failed";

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

    /// Whether one is a view of the other, or both are views.
    pub(crate) fn shares_chunks_with(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.backing, &other.backing)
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
        assert_eq!(schunk.set_slice(0, &new), Err(PARTLY_WRITTEN));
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
