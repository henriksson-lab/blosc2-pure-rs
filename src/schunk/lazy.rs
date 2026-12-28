//! [`LazySchunk`]: chunks that are read from the frame when they are used.

use super::*;
use crate::compress::FIRST_READ;
use frame_file::VersionPin;
use std::fs::File;

/// Reads the chunks for one call. It opens a contiguous frame only once.
struct LazyReader<'a> {
    /// The handle of the user, with the parameters.
    schunk: &'a LazySchunk,
    /// Its present state.
    now: &'a LazySchunk,
    file: OnceLock<File>,
    /// Whether no blocks can be left out, as for [`Fetcher`].
    needs_all: bool,
}

impl<'a> LazyReader<'a> {
    fn new(schunk: &'a LazySchunk, now: &'a LazySchunk) -> Self {
        let DParams {
            postfilter,
            block_maskout,
            ..
        } = &schunk.dparams;
        Self {
            schunk,
            now,
            file: OnceLock::new(),
            needs_all: postfilter.is_some() || block_maskout.is_some(),
        }
    }

    fn fetch(
        &self,
        idx: usize,
        mask_of: Option<&MaskOf<'_>>,
        reads: &dyn Reads,
    ) -> Result<StoredChunk<Vec<u8>>, String> {
        let mask_of = mask_of.filter(|_| !self.needs_all);
        self.now
            .read_blocks(idx, Vec::new(), &self.file, mask_of, reads)
    }

    /// Decompress a chunk with `dparams` from [`LazySchunk::lazy_dparams`], except for the
    /// blocks that `mask_of` sets.
    fn decode(
        &self,
        dparams: &mut DParams,
        idx: usize,
        chunk: &StoredChunk<Vec<u8>>,
        mask_of: Option<&MaskOf<'_>>,
    ) -> Result<ChunkBlocks, String> {
        let idx = idx as i64;
        let chunk = match chunk {
            StoredChunk::Part(part) => {
                self.schunk
                    .set_lazy_dparams_for_chunk(dparams, idx, part.head());
                return part.decompress(dparams).map_err(str::to_string);
            }
            StoredChunk::Whole(chunk) => chunk,
        };
        self.schunk.set_lazy_dparams_for_chunk(dparams, idx, chunk);
        if dparams.block_maskout.is_some() {
            // By the user, for whom masked blocks are zeros.
            return Ok(compress::decompress_chunk_with_dparams(chunk, dparams)?.into());
        }
        dparams.block_maskout = mask_of.and_then(|mask_of| mask_of(chunk));
        let result = compress::decompress_unmasked_blocks(chunk, dparams);
        dparams.block_maskout = None;
        result.map_err(str::to_string)
    }
}

/// File-backed reference to a compressed chunk in a frame.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LazyChunkRef {
    /// Absolute byte offset for contiguous frames, or chunk-file ID for sparse frames.
    pub offset: u64,
    /// Compressed chunk size in bytes.
    pub cbytes: usize,
    /// Uncompressed chunk size in bytes. It is 0 for special chunks in frames with
    /// variable-size chunks: C does not store their size, so they cannot be read.
    pub nbytes: usize,
    pub(super) special: Option<u8>,
    pub(super) unknown_size: bool,
}

/// The chunks of a [`LazySchunk`].
#[derive(Clone, Debug)]
pub(super) enum LazyChunks {
    /// All chunks were looked at when the frame was opened.
    Listed(Vec<LazyChunkRef>),
    /// The frame header says how large each chunk is, so that a stored chunk is only
    /// looked at when it is used.
    OnUse(Arc<LazyChunksOnUse>),
}

/// See [`LazyChunks::OnUse`].
#[derive(Debug)]
pub(super) struct LazyChunksOnUse {
    /// As stored: relative to the data section, or chunk-file IDs, or special ones.
    pub(super) offsets: Vec<u64>,
    /// Sorted offsets of the stored chunks of a contiguous frame, unless they are in
    /// this order anyway. A chunk has to end before the next one.
    pub(super) sorted: Option<Vec<u64>>,
    /// Compressed size of the stored chunks whose header was checked, else 0.
    pub(super) cbytes: Vec<AtomicU32>,
    /// Absolute start and end of the data section of a contiguous frame.
    pub(super) data: Option<(u64, u64)>,
    /// Uncompressed size of all chunks but the last one.
    pub(super) chunksize: usize,
    /// Uncompressed size of the last chunk.
    pub(super) last_nbytes: usize,
    /// For [`LazySchunk::chunk_refs`].
    pub(super) refs: OnceLock<Vec<LazyChunkRef>>,
}

impl LazyChunks {
    fn len(&self) -> usize {
        match self {
            Self::Listed(chunks) => chunks.len(),
            Self::OnUse(chunks) => chunks.offsets.len(),
        }
    }

    /// A chunk by index. Its `cbytes` is 0 if [`LazyChunksOnUse::check`] has to look
    /// at the chunk before it is read.
    pub(super) fn get(&self, idx: usize) -> Option<LazyChunkRef> {
        match self {
            Self::Listed(chunks) => chunks.get(idx).cloned(),
            Self::OnUse(chunks) => chunks.get(idx),
        }
    }
}

impl LazyChunksOnUse {
    pub(super) fn get(&self, idx: usize) -> Option<LazyChunkRef> {
        let offset = *self.offsets.get(idx)?;
        let nbytes = match idx + 1 == self.offsets.len() {
            true => self.last_nbytes,
            false => self.chunksize,
        };
        let special = frame::special_type_from_offset(offset);
        Some(LazyChunkRef {
            offset: match (special, self.data) {
                (None, Some((start, _))) => start + offset,
                _ => offset,
            },
            cbytes: match special {
                Some(_) => BLOSC_EXTENDED_HEADER_LENGTH,
                None => self.cbytes[idx].load(Ordering::Relaxed) as usize,
            },
            nbytes,
            special,
            unknown_size: false,
        })
    }

    /// Read the header of a stored chunk in `file`, check that the chunk is what the
    /// frame says, and complete `chunk`.
    pub(super) fn check(
        &self,
        idx: usize,
        chunk: &mut LazyChunkRef,
        file: &File,
    ) -> Result<(), String> {
        let (start, data_end, limit) = match self.data {
            Some((data_start, data_end)) => {
                let offset = self.offsets[idx];
                let next = match &self.sorted {
                    Some(sorted) => sorted.get(sorted.partition_point(|&other| other <= offset)),
                    None => self.offsets[idx + 1..]
                        .iter()
                        .find(|&&next| frame::special_type_from_offset(next).is_none()),
                };
                let limit = next.map_or(data_end, |next| data_start + next);
                (chunk.offset, data_end, limit)
            }
            None => {
                let file_len = file
                    .metadata()
                    .map_err(|e| format!("Failed to stat sparse frame chunk: {e}"))?
                    .len();
                (0, file_len, file_len)
            }
        };
        let cbytes = frame::check_regular_chunk_at(file, start, data_end, chunk.nbytes)?;
        if cbytes as u64 > data_end - start {
            return Err(match self.data {
                Some(_) => "Invalid frame: chunk extends past data section".into(),
                None => "Invalid frame: sparse chunk size mismatch".into(),
            });
        }
        if cbytes as u64 > limit - start {
            return Err("Invalid frame: chunk offsets partially overlap".into());
        }
        chunk.cbytes = cbytes;
        self.cbytes[idx].store(cbytes as u32, Ordering::Relaxed);
        Ok(())
    }
}

pub(super) const UNKNOWN_CHUNK_SIZE: &str =
    "Invalid frame: C did not store the size of this special chunk, so it cannot be read";

/// A file-backed super-chunk that loads compressed chunks on demand.
///
/// Opening a frame whose chunks all have the same uncompressed size, but for a smaller
/// last one, does not look at the chunks, as in C. A damaged one then gives an error
/// when it is used, and the others can still be read. Opening takes a look at every
/// chunk if they have different sizes or VL-blocks, if some share their bytes, or if
/// the last one is smaller and either a special one that is not stored or, after C
/// reordered the chunks, not the smaller one. If the file of a chunk in a sparse frame
/// was replaced by another chunk of the same uncompressed size, that may go unnoticed.
///
/// After an operation that failed, C can leave a frame whose header describes
/// fewer chunks than the file holds. Like C, readers then show what the header
/// says, without an error: chunks can be missing, or be others than expected.
///
/// Changes that other handles of this process make in place are not seen: a contiguous
/// frame keeps the old chunks for this handle. In a sparse one, only chunks that were
/// replaced or deleted are gone. Reading those gives an error, and so does reading any
/// stored chunk once the file or directory was replaced. Then open the frame again. On
/// systems other than Unix this is so after all changes.
///
/// If another process of this crate changed a contiguous frame, a chunk that is still in
/// its place can be read, and others give an error. [`Self::refresh`] goes on with the
/// present state. With locking on, see [`FrameLock`], reads show the present state anyway,
/// also after changes by C.
///
/// Without locking, another program can change a contiguous frame without a trace in its
/// header, by putting a chunk of the same size in the place of another one, as C does. That
/// goes unnoticed, and so may changes of a sparse one. If they replace the file
/// or directory, that is noticed too, on Unix by its inode and creation time. A new one
/// can get the inode of the old one. It then goes unnoticed if the file system has no
/// creation times, or if both were created within the same tick of its clock, which can
/// be some milliseconds.
#[derive(Clone, Debug)]
pub struct LazySchunk {
    /// Compression parameters recorded in the frame header.
    pub cparams: CParams,
    /// Decompression parameters recorded in the frame header.
    pub dparams: DParams,
    /// Uncompressed size for fixed-size chunks, or zero for variable chunks.
    pub chunksize: usize,
    /// Total uncompressed bytes across all chunks of known size.
    pub nbytes: i64,
    /// Total compressed bytes across all chunks.
    pub cbytes: i64,
    /// Fixed-size metadata layers stored in the frame header.
    pub metalayers: Vec<Metalayer>,
    /// Variable-length metadata layers stored in the frame trailer.
    pub vlmetalayers: Vec<Metalayer>,
    pub(super) path: PathBuf,
    pub(super) frame_offset: u64,
    pub(super) chunks: LazyChunks,
    /// Uncompressed size of all chunks, except for a last one that may be smaller, or 0.
    pub(super) regular_nbytes: usize,
    pub(super) sframe: bool,
    /// Index of the locks of a sparse frame.
    pub(super) sframe_slot: usize,
    /// The index file that a sparse frame was read from.
    pub(super) sframe_index: Option<IndexFile>,
    pub(super) version: FrameVersion,
    /// Keeps the chunks of a contiguous frame in the file while this process changes it.
    /// `None` if the frame is one that cannot be changed in place.
    pub(super) pin: Option<Arc<VersionPin>>,
    /// Notices changes by others, see [`follow`].
    pub(super) watch: Option<follow::Watch>,
}

/// Shared source for `blosc2_schunk_get_lazychunk`-style access.
///
/// In-memory [`Schunk`] values return their stored compressed chunk, while
/// file-backed [`LazySchunk`] values return a synthesized lazy chunk that
/// points back into the frame.
pub trait SchunkLazyChunkAccessor {
    /// Return `(chunk, needs_free)`, following the C accessor's ownership flag.
    fn lazychunk_for_c(&self, nchunk: i64) -> Result<(Vec<u8>, bool), String>;
}

impl SchunkLazyChunkAccessor for Schunk {
    fn lazychunk_for_c(&self, nchunk: i64) -> Result<(Vec<u8>, bool), String> {
        self.chunk(nchunk)
            .map(|chunk| (chunk.into_vec(), false))
            .map_err(str::to_string)
    }
}

impl SchunkLazyChunkAccessor for LazySchunk {
    fn lazychunk_for_c(&self, nchunk: i64) -> Result<(Vec<u8>, bool), String> {
        self.lazy_chunk(nchunk).map(|chunk| (chunk, true))
    }
}

impl LazySchunk {
    /// Number of chunks in the frame.
    pub fn nchunks(&self) -> i64 {
        self.chunks.len() as i64
    }

    /// Return lazy chunk references with file offsets and sizes.
    ///
    /// The first call may have to read the header of every chunk. Those that cannot be
    /// read or do not fit in the frame get a [`LazyChunkRef::cbytes`] of 0; reading
    /// such a chunk tells the reason. The result is kept, also for clones, so a size of
    /// 0 stays even if the chunk can be read later.
    pub fn chunk_refs(&self) -> &[LazyChunkRef] {
        let chunks = match &self.chunks {
            LazyChunks::Listed(chunks) => return chunks,
            LazyChunks::OnUse(chunks) => chunks,
        };
        chunks.refs.get_or_init(|| {
            let mut frame_file = self.open_reusable_frame_file().ok().flatten();
            (0..chunks.offsets.len())
                .filter_map(|idx| {
                    let mut chunk = chunks.get(idx)?;
                    if chunk.cbytes == 0 {
                        let _ = match &mut frame_file {
                            Some(file) => self
                                .check_frame_file(file)
                                .and_then(|()| chunks.check(idx, &mut chunk, file))
                                .and_then(|()| match self.is_intact(file) {
                                    true => Ok(()),
                                    false => Err(FRAME_REWRITTEN.into()),
                                }),
                            None => self
                                .open_chunk_file(&chunk)
                                .and_then(|file| chunks.check(idx, &mut chunk, &file)),
                        };
                    }
                    Some(chunk)
                })
                .collect()
        })
    }

    /// Look at the header of a chunk in `file`, unless that was done before.
    fn check_chunk(&self, idx: usize, chunk: &mut LazyChunkRef, file: &File) -> Result<(), String> {
        match &self.chunks {
            LazyChunks::OnUse(chunks) if chunk.cbytes == 0 => chunks.check(idx, chunk, file),
            _ => Ok(()),
        }
    }

    /// Decompress a chunk by index, reading only that compressed chunk from the frame file.
    pub fn decompress_chunk(&self, nchunk: i64) -> Result<Vec<u8>, String> {
        let now = self.present()?;
        let reader = LazyReader::new(self, &now);
        let nchunk = usize::try_from(nchunk).map_err(|_| "Chunk index out of range")?;
        let chunk = reader.fetch(nchunk, None, &OneByOne)?;
        let data = reader.decode(&mut self.lazy_dparams(&now), nchunk, &chunk, None)?;
        Ok(data.into_vec())
    }

    /// Return a compressed chunk by index, reading only that chunk from disk.
    pub fn compressed_chunk_bytes(&self, nchunk: i64) -> Result<Vec<u8>, String> {
        self.present()?
            .read_chunk_bytes(nchunk, Vec::new(), &OnceLock::new())
    }

    /// Read a compressed chunk into caller-owned storage, reusing its allocation.
    pub fn compressed_chunk_bytes_into<'a>(
        &self,
        nchunk: i64,
        chunk: &'a mut Vec<u8>,
    ) -> Result<&'a [u8], String> {
        self.compressed_chunk_bytes_into_with_file(nchunk, chunk, None)
    }

    /// Open a reusable frame file handle for sequential contiguous-frame reads.
    ///
    /// Sparse frames store each materialized chunk in a separate file, so they
    /// intentionally keep using per-chunk opens and return `None`.
    pub fn open_reusable_frame_file(&self) -> Result<Option<File>, String> {
        if self.sframe {
            return Ok(None);
        }
        open_frame_file(&self.path)
            .map(Some)
            .map_err(|e| format!("Failed to open frame file: {e}"))
    }

    /// Read a compressed chunk using a caller-owned frame file when possible.
    pub fn compressed_chunk_bytes_into_with_file<'a>(
        &self,
        nchunk: i64,
        chunk: &'a mut Vec<u8>,
        frame_file: Option<&mut File>,
    ) -> Result<&'a [u8], String> {
        let now = self.present()?;
        // When this follows a frame, the file may be an old one.
        let is_followed = !std::ptr::eq(&*now, self);
        let file = frame_file.filter(|file| !is_followed || now.check_frame_file(file).is_ok());
        let buf = std::mem::take(chunk);
        *chunk = match file {
            Some(file) => now.read_chunk_from(nchunk, buf, file)?,
            None => now.read_chunk_bytes(nchunk, buf, &OnceLock::new())?,
        };
        Ok(chunk)
    }

    pub fn lazy_chunk(&self, nchunk: i64) -> Result<Vec<u8>, String> {
        self.present()?.read_lazy_chunk(nchunk)
    }

    /// Decompress one VL-block from a chunk in this file-backed super-chunk.
    pub fn decompress_vlblock(&self, nchunk: i64, nblock: usize) -> Result<Vec<u8>, String> {
        let now = self.present()?;
        let chunk = now.read_chunk_bytes(nchunk, Vec::new(), &OnceLock::new())?;
        if !ChunkHeader::read(&chunk)
            .map_err(|err| err.to_string())?
            .vl_blocks()
        {
            return Err("Schunk does not contain VL-block chunks".into());
        }
        let mut dparams = self.lazy_dparams(&now);
        self.set_lazy_dparams_for_chunk(&mut dparams, nchunk, &chunk);
        compress::decompress_vl_block_with_dparams(&chunk, nblock, &dparams).map_err(str::to_string)
    }

    /// Return decompressed bytes spanning the whole super-chunk.
    pub fn decompress_all(&self) -> Result<Vec<u8>, String> {
        let now = self.present()?;
        let capacity = usize::try_from(now.nbytes).map_err(|_| "Invalid schunk nbytes")?;
        let mut out = output_with_capacity(capacity)?;
        let mut dparams = self.lazy_dparams(&now);
        let reader = LazyReader::new(self, &now);
        read_in_order(
            now.chunks.len(),
            |idx, reads| reader.fetch(idx, None, reads),
            |idx, chunk| {
                let data = reader.decode(&mut dparams, idx, &chunk, None)?;
                out.extend(data.into_vec());
                Ok::<_, String>(())
            },
        )?;
        Ok(out)
    }

    /// A chunk at or before the one that holds byte `start`, and where it begins.
    fn chunk_before(&self, start: usize) -> (usize, usize) {
        let idx = start.checked_div(self.regular_nbytes).unwrap_or(0);
        let idx = idx.min(self.chunks.len().saturating_sub(1));
        (idx, idx * self.regular_nbytes)
    }

    /// Read a byte slice by loading only the compressed chunks touched by the range.
    pub fn get_slice(&self, start: usize, len: usize) -> Result<Vec<u8>, String> {
        let now = self.present()?;
        let end = checked_slice_end(start, len, now.nbytes).map_err(str::to_string)?;
        if len == 0 {
            return Ok(Vec::new());
        }

        /// What the slice needs from a chunk.
        struct Part {
            idx: usize,
            nbytes: usize,
            range: std::ops::Range<usize>,
        }
        let mut parts = Vec::new();
        let (first, mut chunk_start) = now.chunk_before(start);
        for idx in first..now.chunks.len() {
            let chunk_ref = now.chunks.get(idx).ok_or("Chunk index out of range")?;
            if chunk_ref.unknown_size {
                // Where the following chunks start is unknown too.
                return Err(UNKNOWN_CHUNK_SIZE.into());
            }
            let nbytes = chunk_ref.nbytes;
            let chunk_end = chunk_start
                .checked_add(nbytes)
                .ok_or_else(|| "Slice offset overflow".to_string())?;
            if chunk_end > start && chunk_start < end {
                let range = start.saturating_sub(chunk_start)..end.min(chunk_end) - chunk_start;
                parts.push(Part { idx, nbytes, range });
            }
            if chunk_end >= end {
                break;
            }
            chunk_start = chunk_end;
        }

        let mut out = output_with_capacity(len)?;
        let mut dparams = self.lazy_dparams(&now);
        let reader = LazyReader::new(self, &now);
        read_in_order(
            parts.len(),
            |nth, reads| {
                let Part { idx, nbytes, range } = &parts[nth];
                let mask_of = |chunk: &[u8]| blocks_outside(chunk, range.clone());
                let is_part = range.len() < *nbytes;
                reader.fetch(*idx, is_part.then_some(&mask_of), reads)
            },
            |nth, chunk| {
                let Part { idx, nbytes, range } = &parts[nth];
                let mask_of = |chunk: &[u8]| blocks_outside(chunk, range.clone());
                let data = reader.decode(&mut dparams, *idx, &chunk, Some(&mask_of))?;
                if data.len() != *nbytes {
                    return Err("Lazy chunk uncompressed size mismatch".to_string());
                }
                out.extend_from_slice(data.get(range.clone())?);
                Ok(())
            },
        )?;
        Ok(out)
    }

    /// Read an item slice `[start, stop)` using `self.cparams.typesize`.
    pub fn get_slice_items(&self, start: usize, stop: usize) -> Result<Vec<u8>, String> {
        let (byte_start, byte_len) =
            item_slice_to_byte_range(start, stop, self.cparams.typesize as usize)
                .map_err(str::to_string)?;
        self.get_slice(byte_start, byte_len)
    }

    /// Read single items like [`Schunk::get_sparse_items`], loading only the chunks with them.
    pub fn get_sparse_items(&self, coords: &[i64]) -> Result<Vec<u8>, String> {
        let now = self.present()?;
        let items = SparseItems::new(coords, self.cparams.typesize)?;
        let (skipped, skipped_nbytes) =
            now.chunk_before(items.items.first().map_or(0, |&(pos, _)| pos));
        // The skipped chunks have no items, so they can count as a single one.
        let sizes = (skipped..now.chunks.len()).map(|idx| {
            let chunk_ref = now.chunks.get(idx).ok_or("Chunk index out of range")?;
            if chunk_ref.unknown_size {
                return Err(UNKNOWN_CHUNK_SIZE.to_string());
            }
            Ok(chunk_ref.nbytes)
        });
        let located = items.chunks_of_sizes(std::iter::once(Ok(skipped_nbytes)).chain(sizes))?;
        let nbytes = items.nbytes()?;
        let mut out = output_with_capacity(nbytes)?;
        out.resize(nbytes, 0);
        let mut dparams = self.lazy_dparams(&now);
        let reader = LazyReader::new(self, &now);
        let idx_of = |place: &SparseChunk| place.idx - 1 + skipped;
        read_in_order(
            located.len(),
            |nth, reads| {
                let place = &located[nth];
                let mask_of = |chunk: &[u8]| items.maskout(place, chunk);
                reader.fetch(idx_of(place), Some(&mask_of), reads)
            },
            |nth, chunk| {
                let place = &located[nth];
                let mask_of = |chunk: &[u8]| items.maskout(place, chunk);
                let data = reader.decode(&mut dparams, idx_of(place), &chunk, Some(&mask_of))?;
                items.place(place, &items.copy(place, &data)?, &mut out);
                Ok::<_, String>(())
            },
        )?;
        Ok(out)
    }

    /// Return the chunk index range touched by a byte slice without loading chunk payloads.
    pub fn chunk_range_for_byte_slice(
        &self,
        start: usize,
        len: usize,
    ) -> Result<std::ops::Range<usize>, String> {
        let now = self.present()?;
        let end = checked_slice_end(start, len, now.nbytes).map_err(str::to_string)?;
        if len == 0 {
            let mut offset = 0usize;
            for idx in 0..now.chunks.len() {
                let chunk_ref = now.chunks.get(idx).ok_or("Chunk index out of range")?;
                if start <= offset {
                    return Ok(idx..idx);
                }
                if chunk_ref.unknown_size {
                    return Err(UNKNOWN_CHUNK_SIZE.into());
                }
                offset = offset
                    .checked_add(chunk_ref.nbytes)
                    .ok_or_else(|| "Slice offset overflow".to_string())?;
            }
            return Ok(now.chunks.len()..now.chunks.len());
        }

        let mut first = None;
        let mut last = None;
        let (skipped, mut chunk_start) = now.chunk_before(start);
        for idx in skipped..now.chunks.len() {
            let chunk_ref = now.chunks.get(idx).ok_or("Chunk index out of range")?;
            if chunk_ref.unknown_size {
                // Where the following chunks start is unknown too.
                return Err(UNKNOWN_CHUNK_SIZE.into());
            }
            let chunk_end = chunk_start
                .checked_add(chunk_ref.nbytes)
                .ok_or_else(|| "Slice offset overflow".to_string())?;
            if chunk_end > start && chunk_start < end {
                first.get_or_insert(idx);
                last = Some(idx + 1);
            }
            if chunk_end >= end {
                break;
            }
            chunk_start = chunk_end;
        }

        Ok(first.unwrap_or(now.chunks.len())..last.unwrap_or(now.chunks.len()))
    }

    /// Open the file that holds a chunk, provided that the frame is still the one
    /// that was opened. The file stays as it is even if the frame is replaced then.
    fn open_chunk_file(&self, chunk_ref: &LazyChunkRef) -> Result<File, String> {
        if !self.sframe {
            let file = open_frame_file(&self.path)
                .map_err(|e| format!("Failed to open frame file: {e}"))?;
            self.check_frame_file(&file)?;
            return Ok(file);
        }
        let path = sframe_chunk_path_for_id(&self.path, chunk_ref.offset)?;
        let _lock = lock_sframe_for_reading(self.sframe_slot);
        let file = open_sframe_chunk(&path);
        // Last, since other processes do not wait for the lock.
        match std::fs::metadata(&self.path) {
            Ok(dir) => self.version.check(&dir)?,
            Err(err) if is_sframe_being_replaced(&self.path, &err) => {
                return Err(FRAME_REWRITTEN.into());
            }
            Err(_) => {}
        }
        // A change in place removes the files of chunks that are not used any more.
        if matches!(&file, Err(err) if err.kind() == std::io::ErrorKind::NotFound) {
            let index_path = self.path.join("chunks.b2frame");
            if self
                .sframe_index
                .is_some_and(|index| !index.is_at(&index_path))
            {
                return Err(FRAME_REWRITTEN.into());
            }
        }
        let (file, _) = file.map_err(|e| format!("Failed to open sparse frame chunk: {e}"))?;
        // C can use the ID of a removed chunk again. Then the file is newer than the index that
        // was read here, unless the clock stood still in between.
        if let Some(index) = &self.sframe_index {
            let modified = file.metadata().and_then(|metadata| metadata.modified());
            let modified = modified.ok();
            let is_own = || {
                let path = self.path.join("chunks.b2frame");
                let now = std::fs::metadata(&path).ok();
                index.is_index_of(&path, now.and_then(|now| FileIdentity::of(&now)), modified)
            };
            if modified.is_none_or(|time| time > index.file.modified()) && !is_own() {
                return Err(FRAME_REWRITTEN.into());
            }
        }
        Ok(file)
    }

    pub(super) fn check_frame_file(&self, file: &File) -> Result<(), String> {
        let metadata = file
            .metadata()
            .map_err(|e| format!("Failed to stat frame file: {e}"))?;
        self.version.check(&metadata)
    }

    /// Read a whole chunk, into `buf` if it is large enough. The file of a contiguous frame is
    /// opened only if `file` has none yet.
    fn read_chunk_bytes(
        &self,
        nchunk: i64,
        buf: Vec<u8>,
        file: &OnceLock<File>,
    ) -> Result<Vec<u8>, String> {
        let idx = usize::try_from(nchunk).map_err(|_| "Chunk index out of range")?;
        self.read_blocks(idx, buf, file, None, &OneByOne)
            .map(StoredChunk::whole)
    }

    /// The same with a file from the user.
    fn read_chunk_from(&self, nchunk: i64, buf: Vec<u8>, file: &File) -> Result<Vec<u8>, String> {
        let idx = usize::try_from(nchunk).map_err(|_| "Chunk index out of range")?;
        let chunk = self.chunks.get(idx).ok_or("Chunk index out of range")?;
        if self.sframe || chunk.special.is_some() {
            return self.read_chunk_bytes(nchunk, buf, &OnceLock::new());
        }
        self.read_stored_blocks(idx, buf, file, None, &OneByOne)
            .map(StoredChunk::whole)
    }

    /// Read a chunk. Blocks that `mask_of` sets may be missing.
    fn read_blocks(
        &self,
        idx: usize,
        buf: Vec<u8>,
        file: &OnceLock<File>,
        mask_of: Option<&MaskOf<'_>>,
        reads: &dyn Reads,
    ) -> Result<StoredChunk<Vec<u8>>, String> {
        let chunk_ref = self.chunks.get(idx).ok_or("Chunk index out of range")?;
        if chunk_ref.unknown_size {
            return Err(UNKNOWN_CHUNK_SIZE.into());
        }
        if let Some(special) = chunk_ref.special {
            let cparams = self.special_chunk_cparams();
            return synthetic_special_chunk_for_params(special, chunk_ref.nbytes, &cparams)
                .map(StoredChunk::Whole);
        }
        let own;
        let file = match file.get() {
            Some(file) => file,
            None if self.sframe => {
                own = self.open_chunk_file(&chunk_ref)?;
                &own
            }
            None => {
                let opened = self.open_chunk_file(&chunk_ref)?;
                file.get_or_init(|| opened)
            }
        };
        self.read_stored_blocks(idx, buf, file, mask_of, reads)
    }

    fn read_stored_blocks(
        &self,
        idx: usize,
        buf: Vec<u8>,
        file: &File,
        mask_of: Option<&MaskOf<'_>>,
        reads: &dyn Reads,
    ) -> Result<StoredChunk<Vec<u8>>, String> {
        if !self.sframe {
            self.check_frame_file(file)?;
        }
        let buf = Mutex::new(buf);
        let read = |now: &Self, file: &File| {
            let buf = std::mem::take(&mut *lock_recovering(&buf));
            now.read_unchecked_blocks(idx, buf, file, mask_of, reads)
        };
        match self.checks_reads() {
            true => self.read_checked(idx, file, read),
            false => read(self, file),
        }
    }

    /// See [`Self::read_checked`].
    fn read_unchecked_blocks(
        &self,
        idx: usize,
        mut head: Vec<u8>,
        file: &File,
        mask_of: Option<&MaskOf<'_>>,
        reads: &dyn Reads,
    ) -> Result<StoredChunk<Vec<u8>>, String> {
        let mut chunk_ref = self.chunks.get(idx).ok_or("Chunk index out of range")?;
        self.check_chunk(idx, &mut chunk_ref, file)?;
        let read_failed = |err| format!("Failed to read chunk: {err}");
        let start = if self.sframe { 0 } else { chunk_ref.offset };
        let nblocks = chunk_ref.nbytes / self.cparams.blocksize.max(1) as usize + 1;
        let first = match mask_of {
            Some(_) => (nblocks.min(1 << 14) * 4 + BLOSC_EXTENDED_HEADER_LENGTH).max(FIRST_READ),
            None => usize::MAX,
        };
        let read_at = |buf: &mut [u8], pos| frame_file::read_file_at(file, buf, pos);
        head.resize(first.min(chunk_ref.cbytes), 0);
        reads
            .read(vec![(start, &mut head)], &read_at)
            .map_err(read_failed)?;
        let header = ChunkHeader::read(&head)
            .map_err(|_| "Invalid frame: invalid chunk header".to_string())?;
        if header.cbytes as usize != chunk_ref.cbytes {
            return Err("Invalid frame: chunk size mismatch".into());
        }
        let chunk = compress::read_chunk(head, &header, mask_of, |pieces| {
            let pieces = pieces.into_iter();
            let pieces = pieces.map(|(at, buf)| (start + at as u64, buf)).collect();
            reads.read(pieces, &read_at).map_err(read_failed)
        })?;
        if let StoredChunk::Whole(chunk) = &chunk {
            compress::validate_chunk(chunk).map_err(|err| format!("Invalid frame: {err}"))?;
        }
        Ok(chunk)
    }

    /// Parameters for special chunks that only exist as offsets. Like C, take
    /// just the typesize and blocksize from the frame.
    fn special_chunk_cparams(&self) -> CParams {
        CParams {
            typesize: self.cparams.typesize,
            blocksize: self.cparams.blocksize,
            ..Default::default()
        }
    }

    fn read_lazy_chunk(&self, nchunk: i64) -> Result<Vec<u8>, String> {
        if nchunk < 0 {
            return Err("Chunk index out of range".into());
        }
        let chunk_ref = self
            .chunks
            .get(nchunk as usize)
            .ok_or_else(|| "Chunk index out of range".to_string())?;
        if chunk_ref.unknown_size {
            return Err(UNKNOWN_CHUNK_SIZE.into());
        }
        if let Some(special) = chunk_ref.special {
            let cparams = self.special_chunk_cparams();
            return synthetic_special_chunk_for_params(special, chunk_ref.nbytes, &cparams);
        }

        let file = self.open_chunk_file(&chunk_ref)?;
        if self.checks_reads() {
            return self.read_checked(nchunk as usize, &file, |now, file| {
                now.read_lazy_chunk_from(nchunk, file)
            });
        }
        self.read_lazy_chunk_from(nchunk, &file)
    }

    /// The part of [`Self::read_lazy_chunk`] for chunks that are stored.
    fn read_lazy_chunk_from(&self, nchunk: i64, file: &File) -> Result<Vec<u8>, String> {
        let mut chunk_ref = self
            .chunks
            .get(nchunk as usize)
            .ok_or("Chunk index out of range")?;
        self.check_chunk(nchunk as usize, &mut chunk_ref, file)?;
        let chunk_offset = if self.sframe { 0 } else { chunk_ref.offset };
        let mut header_buf = vec![0u8; chunk_ref.cbytes.min(BLOSC_EXTENDED_HEADER_LENGTH)];
        frame::read_exact_at(
            file,
            chunk_offset,
            &mut header_buf,
            if self.sframe {
                "Failed to read sparse frame chunk"
            } else {
                "Failed to read chunk"
            },
        )?;
        let header = ChunkHeader::read(&header_buf)
            .map_err(|_| "Invalid frame: invalid chunk header".to_string())?;
        let source_header_len = header.header_len();
        if header.cbytes < source_header_len as i32 || header.blocksize <= 0 {
            return Err("Invalid frame: invalid chunk header".into());
        }
        if header.cbytes as usize != chunk_ref.cbytes {
            return Err("Invalid frame: chunk size mismatch".into());
        }

        let special_type = header.special_type();
        if special_type == BLOSC2_SPECIAL_VALUE {
            // C copies only as many value bytes as the header typesize, which cuts
            // values above 255 bytes. The whole value makes the chunk decodable.
            let mut lazy = vec![0u8; chunk_ref.cbytes];
            frame::read_exact_at(
                file,
                chunk_offset,
                &mut lazy,
                if self.sframe {
                    "Failed to read sparse frame chunk"
                } else {
                    "Failed to read chunk"
                },
            )?;
            return Ok(lazy);
        }
        if special_type != BLOSC2_NO_SPECIAL {
            return Err("Invalid frame: invalid lazy chunk special type".into());
        }

        let nblocks = if header.vl_blocks() {
            usize::try_from(header.blocksize)
                .map_err(|_| "Invalid frame: invalid chunk block count".to_string())?
        } else {
            header.nblocks()
        };
        if nblocks == 0 || nblocks > i32::MAX as usize {
            return Err("Invalid frame: invalid chunk block count".into());
        }
        let bstarts_len = nblocks
            .checked_mul(std::mem::size_of::<i32>())
            .ok_or_else(|| "Invalid frame: lazy chunk size overflow".to_string())?;
        let lazy_header_len = BLOSC_EXTENDED_HEADER_LENGTH;
        let dict_section_len = if !header.memcpyed() && header.use_dict() {
            let dict_size_pos = source_header_len
                .checked_add(bstarts_len)
                .ok_or_else(|| "Invalid frame: lazy chunk size overflow".to_string())?;
            let dict_size_end = dict_size_pos
                .checked_add(4)
                .ok_or_else(|| "Invalid frame: lazy chunk size overflow".to_string())?;
            if dict_size_end > chunk_ref.cbytes {
                return Err("Invalid frame: lazy chunk extends past chunk".into());
            }
            let mut dict_size_bytes = [0u8; 4];
            frame::read_exact_at(
                file,
                chunk_offset
                    .checked_add(dict_size_pos as u64)
                    .ok_or_else(|| "Invalid frame: lazy chunk offset overflow".to_string())?,
                &mut dict_size_bytes,
                if self.sframe {
                    "Failed to read sparse frame chunk"
                } else {
                    "Failed to read chunk"
                },
            )?;
            let dict_size = i32::from_le_bytes(dict_size_bytes);
            if dict_size <= 0 || dict_size as usize > BLOSC2_MAXDICTSIZE {
                return Err("Invalid frame: invalid lazy chunk dictionary".into());
            }
            let section_len = 4usize
                .checked_add(dict_size as usize)
                .ok_or_else(|| "Invalid frame: lazy chunk size overflow".to_string())?;
            if dict_size_pos
                .checked_add(section_len)
                .is_none_or(|end| end > chunk_ref.cbytes)
            {
                return Err("Invalid frame: lazy chunk extends past chunk".into());
            }
            section_len
        } else {
            0
        };
        let trailer_offset = lazy_header_len
            .checked_add(bstarts_len)
            .and_then(|len| len.checked_add(dict_section_len))
            .ok_or_else(|| "Invalid frame: lazy chunk size overflow".to_string())?;
        let trailer_len = std::mem::size_of::<i32>()
            .checked_add(std::mem::size_of::<i64>())
            .and_then(|len| len.checked_add(bstarts_len))
            .ok_or_else(|| "Invalid frame: lazy chunk size overflow".to_string())?;
        let lazy_len = trailer_offset
            .checked_add(trailer_len)
            .ok_or_else(|| "Invalid frame: lazy chunk size overflow".to_string())?;
        if lazy_len > i32::MAX as usize {
            return Err("Invalid frame: lazy chunk too large".into());
        }

        let memcpyed = header.memcpyed();
        let streams_offset = if memcpyed {
            lazy_header_len
        } else {
            trailer_offset
        };
        let source_streams_offset = if memcpyed {
            source_header_len
        } else {
            source_header_len
                .checked_add(bstarts_len)
                .and_then(|len| len.checked_add(dict_section_len))
                .ok_or_else(|| "Invalid frame: lazy chunk size overflow".to_string())?
        };
        if source_streams_offset > chunk_ref.cbytes {
            return Err("Invalid frame: lazy chunk extends past chunk".into());
        }
        let mut lazy = vec![0u8; lazy_len];
        if header.is_extended() {
            frame::read_exact_at(
                file,
                chunk_offset,
                &mut lazy[..streams_offset],
                if self.sframe {
                    "Failed to read sparse frame chunk"
                } else {
                    "Failed to read chunk"
                },
            )?;
            lazy[BLOSC2_CHUNK_BLOSC2_FLAGS] |= BLOSC2_LAZY_CHUNK;
        } else {
            let mut lazy_header = header.clone();
            lazy_header.flags |= BLOSC_DOSHUFFLE | BLOSC_DOBITSHUFFLE;
            lazy_header.blosc2_flags |= BLOSC2_LAZY_CHUNK;
            lazy_header
                .try_write(&mut lazy[..BLOSC_EXTENDED_HEADER_LENGTH])
                .map_err(|_| "Invalid frame: invalid chunk header".to_string())?;
            if !memcpyed {
                let bstarts_start = chunk_offset
                    .checked_add(source_header_len as u64)
                    .ok_or_else(|| "Invalid frame: lazy chunk offset overflow".to_string())?;
                frame::read_exact_at(
                    file,
                    bstarts_start,
                    &mut lazy[lazy_header_len..lazy_header_len + bstarts_len],
                    if self.sframe {
                        "Failed to read sparse frame chunk"
                    } else {
                        "Failed to read chunk"
                    },
                )?;
                if dict_section_len > 0 {
                    let dict_source_start = bstarts_start
                        .checked_add(bstarts_len as u64)
                        .ok_or_else(|| "Invalid frame: lazy chunk offset overflow".to_string())?;
                    let dict_dest_start = lazy_header_len + bstarts_len;
                    frame::read_exact_at(
                        file,
                        dict_source_start,
                        &mut lazy[dict_dest_start..dict_dest_start + dict_section_len],
                        if self.sframe {
                            "Failed to read sparse frame chunk"
                        } else {
                            "Failed to read chunk"
                        },
                    )?;
                }
            }
        }

        if self.sframe {
            let chunk_id = chunk_ref.offset as u32 as i32;
            lazy[trailer_offset..trailer_offset + 4].copy_from_slice(&chunk_id.to_le_bytes());
            lazy[trailer_offset + 4..trailer_offset + 12]
                .copy_from_slice(&(chunk_ref.offset as i64).to_le_bytes());
        } else {
            let nchunk_i32 = i32::try_from(nchunk)
                .map_err(|_| "Invalid frame: chunk index out of range".to_string())?;
            let frame_relative_offset = chunk_ref
                .offset
                .checked_sub(self.frame_offset)
                .ok_or_else(|| "Invalid frame: chunk offset before frame".to_string())?;
            lazy[trailer_offset..trailer_offset + 4].copy_from_slice(&nchunk_i32.to_le_bytes());
            lazy[trailer_offset + 4..trailer_offset + 12]
                .copy_from_slice(&(frame_relative_offset as i64).to_le_bytes());
        }

        let block_csizes = if memcpyed {
            lazy_memcpy_block_csizes(&header, nblocks)?
        } else {
            lazy_compressed_block_csizes(
                &lazy[lazy_header_len..lazy_header_len + bstarts_len],
                source_header_len + bstarts_len..=header.cbytes as usize,
            )?
        };
        let mut csize_pos = lazy_len - bstarts_len;
        for csize in block_csizes {
            lazy[csize_pos..csize_pos + 4].copy_from_slice(&csize.to_le_bytes());
            csize_pos += 4;
        }
        Ok(lazy)
    }

    fn lazy_b2nd_metalayer(&self) -> Option<Vec<u8>> {
        self.metalayers
            .iter()
            .find(|layer| layer.name == "b2nd")
            .map(|layer| layer.content.clone())
            .or_else(|| self.cparams.b2nd_metalayer.clone())
            .or_else(|| self.dparams.b2nd_metalayer.clone())
    }

    /// Parameters for reading chunks, to be completed for every chunk by
    /// [`Self::set_lazy_dparams_for_chunk`]. The b2nd metalayer in them can be large.
    fn lazy_dparams(&self, now: &Self) -> DParams {
        let mut dparams = self.dparams.clone();
        dparams.b2nd_metalayer = now.lazy_b2nd_metalayer();
        dparams
    }

    fn set_lazy_dparams_for_chunk(&self, dparams: &mut DParams, nchunk: i64, chunk: &[u8]) {
        dparams.nchunk = nchunk;
        // BYTEDELTA with meta 0 takes its typesize from the schunk. The built-in
        // filters only check the handle for being non-null; user callbacks could
        // take it for a [`Schunk`], so they do not get one.
        if compress::chunk_uses_only_builtin_codecs_and_filters(chunk) {
            dparams.schunk = self as *const Self as usize;
            dparams.typesize = self.cparams.typesize;
        } else {
            dparams.schunk = self.dparams.schunk;
            dparams.typesize = self.dparams.typesize;
        }
        compress::use_typesize_of_chunk(dparams, chunk);
    }
}

fn lazy_memcpy_block_csizes(header: &ChunkHeader, nblocks: usize) -> Result<Vec<i32>, String> {
    let blocksize = usize::try_from(header.blocksize)
        .map_err(|_| "Invalid frame: invalid chunk blocksize".to_string())?;
    let nbytes = usize::try_from(header.nbytes)
        .map_err(|_| "Invalid frame: invalid chunk nbytes".to_string())?;
    if blocksize == 0 || nblocks == 0 {
        return Err("Invalid frame: invalid chunk block count".into());
    }
    let mut csizes = vec![
        i32::try_from(blocksize)
            .map_err(|_| "Invalid frame: chunk blocksize too large".to_string())?;
        nblocks
    ];
    let leftover = nbytes % blocksize;
    if leftover != 0 {
        csizes[nblocks - 1] = i32::try_from(leftover)
            .map_err(|_| "Invalid frame: chunk blocksize too large".to_string())?;
    }
    Ok(csizes)
}

/// Compressed sizes of blocks that start within `streams` of their chunk.
fn lazy_compressed_block_csizes(
    bstarts: &[u8],
    streams: std::ops::RangeInclusive<usize>,
) -> Result<Vec<i32>, String> {
    if bstarts.is_empty() || !bstarts.len().is_multiple_of(4) {
        return Err("Invalid frame: invalid block starts".into());
    }
    let mut starts = Vec::with_capacity(bstarts.len() / 4);
    for (idx, bytes) in bstarts.chunks_exact(4).enumerate() {
        let start = i32::from_le_bytes(bytes.try_into().unwrap());
        if start < 0 {
            return Err("Invalid frame: invalid block start".into());
        }
        let start =
            usize::try_from(start).map_err(|_| "Invalid frame: invalid block start".to_string())?;
        if !streams.contains(&start) {
            return Err("Invalid frame: block start out of range".into());
        }
        starts.push((start, idx));
    }
    let mut sorted = starts.clone();
    sorted.sort_by_key(|&(start, _)| start);
    let mut csizes = vec![0i32; starts.len()];
    for pos in 0..sorted.len() {
        let (start, idx) = sorted[pos];
        let end = sorted
            .get(pos + 1)
            .map(|&(next, _)| next)
            .unwrap_or(*streams.end());
        if end < start {
            return Err("Invalid frame: invalid block start order".into());
        }
        csizes[idx] = i32::try_from(end - start)
            .map_err(|_| "Invalid frame: block compressed size too large".to_string())?;
    }
    Ok(csizes)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schunk::test_util::*;
    use std::sync::atomic::{AtomicU64, Ordering as AtomicOrdering};

    static LAST_CONTEXT_BACKWARD_B2ND_LEN: AtomicU64 = AtomicU64::new(0);

    fn record_context_filter_b2nd(
        ctx: &mut crate::filters::FilterCallbackContext<'_>,
        input: &[u8],
        output: &mut [u8],
    ) -> i32 {
        if ctx.dparams.is_some() {
            let len = ctx.b2nd_metalayer.map_or(0, <[u8]>::len);
            LAST_CONTEXT_BACKWARD_B2ND_LEN.store(len as u64, AtomicOrdering::SeqCst);
        }
        output.copy_from_slice(input);
        crate::filters::PluginCallbackStatus::Success as i32
    }

    #[test]
    fn test_lazy_decompression_passes_b2nd_metalayer_to_context_filter() {
        let _guard = CONTEXT_FILTER_LOCK.lock().unwrap();
        const FILTER_ID: u8 = BLOSC2_USER_DEFINED_FILTERS_START + 84;
        let _ = crate::filters::register_context_filter(
            FILTER_ID,
            record_context_filter_b2nd,
            record_context_filter_b2nd,
        );
        LAST_CONTEXT_BACKWARD_B2ND_LEN.store(0, AtomicOrdering::SeqCst);

        let mut schunk = Schunk::new(
            CParams {
                compcode: BLOSC_LZ4,
                clevel: 5,
                typesize: 1,
                filters: [0, 0, 0, 0, 0, FILTER_ID],
                ..Default::default()
            },
            DParams {
                typesize: 1,
                ..Default::default()
            },
        );
        let b2nd_meta = b"lazy-b2nd-meta";
        schunk.add_metalayer("b2nd", b2nd_meta).unwrap();
        let data: Vec<u8> = (0..=255).cycle().take(4096).collect();
        schunk.append_buffer(&data).unwrap();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("lazy-b2nd-filter.b2frame");
        std::fs::write(&path, schunk.to_contiguous_frame().unwrap()).unwrap();
        let lazy = Schunk::open_lazy_frame(&path).unwrap();

        assert_eq!(lazy.decompress_chunk(0).unwrap(), data);
        assert_eq!(
            LAST_CONTEXT_BACKWARD_B2ND_LEN.load(AtomicOrdering::SeqCst),
            b2nd_meta.len() as u64
        );
    }

    #[test]
    fn test_lazy_special_offset_reports_frame_cbytes() {
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            splitmode: BLOSC_FORWARD_COMPAT_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let mut schunk = Schunk::new(cparams.clone(), DParams::default());
        schunk.append_buffer(&[1u8; 8]).unwrap();
        schunk.append_buffer(&[0u8; 8]).unwrap();

        let frame = schunk.to_contiguous_frame().unwrap();
        let header_size = i32::from_be_bytes(frame[11..15].try_into().unwrap()) as usize;
        let cbytes = i64::from_be_bytes(frame[39..47].try_into().unwrap()) as usize;
        let data_start = header_size;
        let data_end = data_start + cbytes;
        let offsets_header = ChunkHeader::read(&frame[data_end..]).unwrap();
        let offsets_end = data_end + offsets_header.cbytes as usize;
        let trailer = &frame[offsets_end..];

        let first_chunk_len = schunk.stored_chunks()[0].len();
        let mut offsets_payload = vec![0u8; 16];
        offsets_payload[..8].copy_from_slice(&0u64.to_le_bytes());
        offsets_payload[8..]
            .copy_from_slice(&frame::encoded_special_offset(BLOSC2_SPECIAL_ZERO).to_le_bytes());
        let offsets_chunk = {
            let cparams = CParams {
                compcode: BLOSC_BLOSCLZ,
                clevel: 5,
                typesize: 8,
                splitmode: BLOSC_FORWARD_COMPAT_SPLIT,
                filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
                ..Default::default()
            };
            compress::compress_chunk(&offsets_payload, &cparams).unwrap()
        };

        let mut special_frame = frame[..header_size].to_vec();
        let new_cbytes = first_chunk_len as i64;
        let new_frame_size = header_size + first_chunk_len + offsets_chunk.len() + trailer.len();
        special_frame[16..24].copy_from_slice(&(new_frame_size as u64).to_be_bytes());
        special_frame[39..47].copy_from_slice(&new_cbytes.to_be_bytes());
        special_frame.extend_from_slice(&frame[data_start..data_start + first_chunk_len]);
        special_frame.extend_from_slice(&offsets_chunk);
        special_frame.extend_from_slice(trailer);

        let eager = Schunk::from_contiguous_frame(&special_frame).unwrap();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("special-offset.b2frame");
        std::fs::write(&path, &special_frame).unwrap();
        let lazy = Schunk::open_lazy_frame(&path).unwrap();
        assert_eq!(lazy.chunk_refs()[1].cbytes, BLOSC_EXTENDED_HEADER_LENGTH);
        assert_eq!(lazy.cbytes, new_cbytes);
        assert_eq!(eager.cbytes, new_cbytes);
        assert_eq!(lazy.cbytes, eager.cbytes);
        assert_eq!(lazy.decompress_chunk(1).unwrap(), vec![0u8; 8]);
    }

    #[test]
    fn test_lazy_special_offset_ignores_unsupported_frame_filter() {
        let mut schunk = Schunk::new(
            CParams {
                typesize: 4,
                ..Default::default()
            },
            DParams::default(),
        );
        assert_eq!(
            blosc2_schunk_fill_special(&mut schunk, 4, BLOSC2_SPECIAL_ZERO, 16),
            1
        );
        let mut frame = schunk.to_contiguous_frame().unwrap();
        frame[71 + BLOSC2_MAX_FILTERS - 1] = BLOSC_FILTER_INT_TRUNC + 1;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("lazy-special-unsupported-filter.b2frame");
        std::fs::write(&path, &frame).unwrap();
        let lazy = Schunk::open_lazy_frame(&path).unwrap();
        assert!(lazy.compressed_chunk_bytes(0).is_ok());
        assert!(blosc2_schunk_get_lazychunk(&lazy, 0).0 > 0);
    }

    #[test]
    fn test_lazychunk_accessors_return_c_shaped_lazy_chunks() {
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            blocksize: 256,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0; BLOSC2_MAX_FILTERS],
            ..Default::default()
        };
        let data: Vec<u8> = (0..4096).map(|idx| (idx % 4) as u8).collect();
        let mut schunk = Schunk::new(cparams, DParams::default());
        schunk.append_buffer(&data).unwrap();
        let eager_chunk = schunk.chunk(0).unwrap().to_vec();
        let (eager_cbytes, eager_lazychunk) = blosc2_schunk_get_lazychunk(&schunk, 0);
        assert_eq!(eager_cbytes as usize, eager_chunk.len());
        assert_eq!(eager_lazychunk.unwrap(), eager_chunk);
        let (eager_cbytes_c, eager_lazychunk_c, eager_needs_free) =
            blosc2_schunk_get_lazychunk_c(&schunk, 0);
        assert_eq!(eager_cbytes_c as usize, eager_chunk.len());
        assert_eq!(eager_lazychunk_c.unwrap(), eager_chunk);
        assert!(!eager_needs_free);
        assert_eq!(
            blosc2_schunk_get_lazychunk(&schunk, -1).0,
            BLOSC2_ERROR_INVALID_PARAM
        );

        let dir = tempfile::tempdir().unwrap();
        let frame_path = dir.path().join("lazy-chunk.b2frame");
        schunk.to_file(frame_path.to_str().unwrap()).unwrap();
        let frame = std::fs::read(&frame_path).unwrap();
        let header_size = i32::from_be_bytes(frame[11..15].try_into().unwrap()) as usize;
        let lazy = Schunk::open_lazy_frame(&frame_path).unwrap();
        let full_cbytes = lazy.chunk_refs()[0].cbytes;
        let (lazy_cbytes, lazy_chunk) = blosc2_schunk_get_lazychunk(&lazy, 0);
        let lazy_chunk = lazy_chunk.unwrap();
        assert_eq!(lazy_cbytes as usize, lazy_chunk.len());
        let (lazy_cbytes_c, lazy_chunk_c, lazy_needs_free) =
            blosc2_schunk_get_lazychunk_c(&lazy, 0);
        assert_eq!(lazy_cbytes_c as usize, lazy_chunk.len());
        assert_eq!(lazy_chunk_c.unwrap(), lazy_chunk);
        assert!(lazy_needs_free);
        assert!(lazy_chunk.len() < full_cbytes);
        assert_eq!(
            i32::from_le_bytes(lazy_chunk[12..16].try_into().unwrap()) as usize,
            full_cbytes
        );
        assert_ne!(lazy_chunk[BLOSC2_CHUNK_BLOSC2_FLAGS] & BLOSC2_LAZY_CHUNK, 0);

        let header = ChunkHeader::read(&lazy_chunk).unwrap();
        assert!(!header.memcpyed());
        let nblocks = header.nblocks();
        assert!(nblocks > 1);
        let bstarts_len = nblocks * 4;
        let trailer_offset = BLOSC_EXTENDED_HEADER_LENGTH + bstarts_len;
        assert_eq!(lazy_chunk.len(), trailer_offset + 12 + bstarts_len);
        assert_eq!(
            i32::from_le_bytes(
                lazy_chunk[trailer_offset..trailer_offset + 4]
                    .try_into()
                    .unwrap()
            ),
            0
        );
        assert_eq!(
            i64::from_le_bytes(
                lazy_chunk[trailer_offset + 4..trailer_offset + 12]
                    .try_into()
                    .unwrap()
            ),
            header_size as i64
        );

        let sframe_path = dir.path().join("lazy-chunk.sframe");
        schunk.write_sparse_frame_dir(&sframe_path).unwrap();
        let lazy_sframe = Schunk::open_lazy_sparse_frame(&sframe_path).unwrap();
        let (s_lazy_cbytes, s_lazy_chunk) = blosc2_schunk_get_lazychunk(&lazy_sframe, 0);
        let s_lazy_chunk = s_lazy_chunk.unwrap();
        assert_eq!(s_lazy_cbytes as usize, s_lazy_chunk.len());
        assert_ne!(
            s_lazy_chunk[BLOSC2_CHUNK_BLOSC2_FLAGS] & BLOSC2_LAZY_CHUNK,
            0
        );
        let s_header = ChunkHeader::read(&s_lazy_chunk).unwrap();
        let s_trailer_offset = BLOSC_EXTENDED_HEADER_LENGTH + s_header.nblocks() * 4;
        assert_eq!(
            i32::from_le_bytes(
                s_lazy_chunk[s_trailer_offset..s_trailer_offset + 4]
                    .try_into()
                    .unwrap()
            ),
            lazy_sframe.chunk_refs()[0].offset as i32
        );
        assert_eq!(
            i64::from_le_bytes(
                s_lazy_chunk[s_trailer_offset + 4..s_trailer_offset + 12]
                    .try_into()
                    .unwrap()
            ),
            lazy_sframe.chunk_refs()[0].offset as i64
        );

        let memcpy_cparams = CParams {
            compcode: BLOSC_BLOSCLZ,
            clevel: 0,
            typesize: 1,
            blocksize: 128,
            filters: [0; BLOSC2_MAX_FILTERS],
            ..Default::default()
        };
        let mut memcpy_schunk = Schunk::new(memcpy_cparams, DParams::default());
        memcpy_schunk.append_buffer(&data[..300]).unwrap();
        let memcpy_path = dir.path().join("lazy-memcpy.b2frame");
        memcpy_schunk
            .to_file(memcpy_path.to_str().unwrap())
            .unwrap();
        let memcpy_lazy = Schunk::open_lazy_frame(&memcpy_path).unwrap();
        let (_, memcpy_lazy_chunk) = blosc2_schunk_get_lazychunk(&memcpy_lazy, 0);
        let memcpy_lazy_chunk = memcpy_lazy_chunk.unwrap();
        let memcpy_header = ChunkHeader::read(&memcpy_lazy_chunk).unwrap();
        assert!(memcpy_header.memcpyed());
        assert_ne!(
            memcpy_lazy_chunk[BLOSC2_CHUNK_BLOSC2_FLAGS] & BLOSC2_LAZY_CHUNK,
            0
        );
        let memcpy_nblocks = memcpy_header.nblocks();
        let memcpy_trailer_offset = BLOSC_EXTENDED_HEADER_LENGTH + memcpy_nblocks * 4;
        assert_eq!(
            memcpy_lazy_chunk.len(),
            memcpy_trailer_offset + 12 + memcpy_nblocks * 4
        );
        let memcpy_csizes = &memcpy_lazy_chunk
            [memcpy_lazy_chunk.len() - memcpy_nblocks * 4..memcpy_lazy_chunk.len()];
        assert_eq!(
            i32::from_le_bytes(memcpy_csizes[0..4].try_into().unwrap()),
            128
        );
        assert_eq!(
            i32::from_le_bytes(memcpy_csizes[8..12].try_into().unwrap()),
            44
        );

        let mut vl_schunk = Schunk::new(CParams::default(), DParams::default());
        let vl_blocks: [&[u8]; 3] = [b"red\0", b"green-green\0", b"blue-blue-blue\0"];
        vl_schunk.append_vlblocks(&vl_blocks).unwrap();
        let vl_path = dir.path().join("lazy-vl.b2frame");
        vl_schunk.to_file(vl_path.to_str().unwrap()).unwrap();
        let vl_lazy = Schunk::open_lazy_frame(&vl_path).unwrap();
        let (_, vl_lazy_chunk) = blosc2_schunk_get_lazychunk(&vl_lazy, 0);
        let vl_lazy_chunk = vl_lazy_chunk.unwrap();
        let vl_header = ChunkHeader::read(&vl_lazy_chunk).unwrap();
        assert!(vl_header.vl_blocks());
        assert_eq!(vl_header.blocksize as usize, vl_blocks.len());
        assert_ne!(
            vl_lazy_chunk[BLOSC2_CHUNK_BLOSC2_FLAGS] & BLOSC2_LAZY_CHUNK,
            0
        );
        let vl_nblocks = vl_header.blocksize as usize;
        assert_eq!(
            vl_lazy_chunk.len(),
            BLOSC_EXTENDED_HEADER_LENGTH + vl_nblocks * 8 + 12
        );
    }

    fn legacy_flags_for_test(header: &ChunkHeader) -> u8 {
        if header.memcpyed() {
            return BLOSC_MEMCPYED;
        }
        let mut flags = 0u8;
        if header.filters[BLOSC2_MAX_FILTERS - 1] == BLOSC_BITSHUFFLE {
            flags |= BLOSC_DOBITSHUFFLE;
        } else if header.filters[BLOSC2_MAX_FILTERS - 1] == BLOSC_SHUFFLE {
            flags |= BLOSC_DOSHUFFLE;
        }
        if header.filters[BLOSC2_MAX_FILTERS - 2] == BLOSC_DELTA {
            flags |= BLOSC_DODELTA;
        }
        if header.dont_split() {
            flags |= BLOSC_DONT_SPLIT;
        }
        flags | (header.compformat() << 5)
    }

    fn legacy_16_byte_chunk_for_test(chunk: &[u8]) -> Vec<u8> {
        let header = ChunkHeader::read(chunk).unwrap();
        assert!(header.is_extended());
        assert_eq!(header.special_type(), BLOSC2_NO_SPECIAL);
        assert!(!header.vl_blocks());
        let old_cbytes = header.cbytes as usize;
        let new_cbytes = old_cbytes - (BLOSC_EXTENDED_HEADER_LENGTH - BLOSC_MIN_HEADER_LENGTH);
        let mut legacy = vec![0u8; new_cbytes];
        legacy[BLOSC2_CHUNK_VERSION] = header.version;
        legacy[BLOSC2_CHUNK_VERSIONLZ] = header.versionlz;
        legacy[BLOSC2_CHUNK_FLAGS] = legacy_flags_for_test(&header);
        legacy[BLOSC2_CHUNK_TYPESIZE] = header.typesize;
        legacy[4..8].copy_from_slice(&header.nbytes.to_le_bytes());
        legacy[8..12].copy_from_slice(&header.blocksize.to_le_bytes());
        legacy[12..16].copy_from_slice(&(new_cbytes as i32).to_le_bytes());

        if header.memcpyed() {
            legacy[BLOSC_MIN_HEADER_LENGTH..]
                .copy_from_slice(&chunk[BLOSC_EXTENDED_HEADER_LENGTH..old_cbytes]);
            return legacy;
        }

        let nblocks = header.nblocks();
        let table_len = nblocks * 4;
        for block_idx in 0..nblocks {
            let old_pos = BLOSC_EXTENDED_HEADER_LENGTH + block_idx * 4;
            let old_bstart = i32::from_le_bytes(chunk[old_pos..old_pos + 4].try_into().unwrap());
            let new_bstart =
                old_bstart - (BLOSC_EXTENDED_HEADER_LENGTH - BLOSC_MIN_HEADER_LENGTH) as i32;
            let new_pos = BLOSC_MIN_HEADER_LENGTH + block_idx * 4;
            legacy[new_pos..new_pos + 4].copy_from_slice(&new_bstart.to_le_bytes());
        }
        let old_payload_start = BLOSC_EXTENDED_HEADER_LENGTH + table_len;
        let new_payload_start = BLOSC_MIN_HEADER_LENGTH + table_len;
        legacy[new_payload_start..].copy_from_slice(&chunk[old_payload_start..old_cbytes]);
        legacy
    }

    #[test]
    fn test_lazy_accessors_accept_embedded_legacy_16_byte_chunks() {
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            blocksize: 256,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0; BLOSC2_MAX_FILTERS],
            ..Default::default()
        };
        let compressed_data: Vec<u8> = (0..4096).map(|idx| (idx % 7) as u8).collect();
        let compressed = legacy_16_byte_chunk_for_test(
            &compress::compress_chunk(&compressed_data, &cparams).unwrap(),
        );

        let memcpy_cparams = CParams {
            clevel: 0,
            ..cparams.clone()
        };
        let memcpy_data: Vec<u8> = (0..300).map(|idx| idx as u8).collect();
        let memcpy = legacy_16_byte_chunk_for_test(
            &compress::compress_chunk(&memcpy_data, &memcpy_cparams).unwrap(),
        );
        assert_eq!(
            ChunkHeader::read(&compressed).unwrap().header_len(),
            BLOSC_MIN_HEADER_LENGTH
        );
        assert_eq!(
            ChunkHeader::read(&memcpy).unwrap().header_len(),
            BLOSC_MIN_HEADER_LENGTH
        );

        let mut schunk = Schunk::new(cparams, DParams::default());
        schunk.append_chunk(&compressed).unwrap();
        schunk.append_chunk(&memcpy).unwrap();

        let dir = tempfile::tempdir().unwrap();
        let frame_path = dir.path().join("legacy-lazy.b2frame");
        schunk.to_file(frame_path.to_str().unwrap()).unwrap();
        let lazy = Schunk::open_lazy_frame(&frame_path).unwrap();
        assert_eq!(lazy.decompress_chunk(0).unwrap(), compressed_data);
        assert_eq!(lazy.decompress_chunk(1).unwrap(), memcpy_data);

        let (_, lazy_compressed) = blosc2_schunk_get_lazychunk(&lazy, 0);
        let lazy_compressed = lazy_compressed.unwrap();
        let compressed_header = ChunkHeader::read(&lazy_compressed).unwrap();
        assert_eq!(compressed_header.header_len(), BLOSC_EXTENDED_HEADER_LENGTH);
        assert_ne!(
            lazy_compressed[BLOSC2_CHUNK_BLOSC2_FLAGS] & BLOSC2_LAZY_CHUNK,
            0
        );
        assert_eq!(compressed_header.cbytes as usize, compressed.len());
        let compressed_trailer = BLOSC_EXTENDED_HEADER_LENGTH + compressed_header.nblocks() * 4;
        assert_eq!(
            lazy_compressed.len(),
            compressed_trailer + 12 + compressed_header.nblocks() * 4
        );

        let (_, lazy_memcpy) = blosc2_schunk_get_lazychunk(&lazy, 1);
        let lazy_memcpy = lazy_memcpy.unwrap();
        let memcpy_header = ChunkHeader::read(&lazy_memcpy).unwrap();
        assert_eq!(memcpy_header.header_len(), BLOSC_EXTENDED_HEADER_LENGTH);
        assert_ne!(
            lazy_memcpy[BLOSC2_CHUNK_BLOSC2_FLAGS] & BLOSC2_LAZY_CHUNK,
            0
        );
        assert_eq!(memcpy_header.cbytes as usize, memcpy.len());
        let memcpy_trailer = BLOSC_EXTENDED_HEADER_LENGTH + memcpy_header.nblocks() * 4;
        assert_eq!(
            lazy_memcpy.len(),
            memcpy_trailer + 12 + memcpy_header.nblocks() * 4
        );

        let sframe_path = dir.path().join("legacy-lazy.sframe");
        schunk.write_sparse_frame_dir(&sframe_path).unwrap();
        let lazy_sframe = Schunk::open_lazy_sparse_frame(&sframe_path).unwrap();
        assert_eq!(lazy_sframe.decompress_chunk(0).unwrap(), compressed_data);
        assert_eq!(lazy_sframe.decompress_chunk(1).unwrap(), memcpy_data);
        assert_eq!(
            ChunkHeader::read(&blosc2_schunk_get_lazychunk(&lazy_sframe, 0).1.unwrap())
                .unwrap()
                .header_len(),
            BLOSC_EXTENDED_HEADER_LENGTH
        );
    }

    #[test]
    fn test_lazy_schunk_variable_chunks() {
        let cparams = CParams {
            compcode: BLOSC_ZSTD,
            clevel: 5,
            typesize: 1,
            splitmode: BLOSC_FORWARD_COMPAT_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let mut schunk = Schunk::new(cparams, DParams::default());
        schunk.append_buffer(b"alpha").unwrap();
        schunk.append_buffer(b"bravo-bravo").unwrap();
        schunk.append_buffer(b"charlie-charlie-charlie").unwrap();

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("lazy-variable.b2frame");
        schunk.to_file(path.to_str().unwrap()).unwrap();
        let lazy = Schunk::open_lazy_frame(&path).unwrap();
        assert_eq!(lazy.chunksize, 0);
        assert_eq!(
            lazy.decompress_all().unwrap(),
            b"alphabravo-bravocharlie-charlie-charlie"
        );
        assert_eq!(lazy.get_slice(3, 10).unwrap(), b"habravo-br");
        assert_eq!(lazy.chunk_range_for_byte_slice(3, 10).unwrap(), 0..2);
    }

    #[test]
    fn test_lazy_and_eager_rebuild_the_same_special_chunks() {
        for compcode in [BLOSC_BLOSCLZ, BLOSC_ZSTD] {
            let cparams = CParams {
                compcode,
                clevel: 1,
                ..Default::default()
            };
            let mut schunk = Schunk::new(cparams, DParams::default());
            for _ in 0..2 {
                schunk.append_buffer(&vec![0u8; 400_000]).unwrap();
            }
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("zeros.b2frame");
            schunk.to_file(path.to_str().unwrap()).unwrap();
            let eager = Schunk::open(path.to_str().unwrap()).unwrap();
            let lazy = Schunk::open_lazy_frame(&path).unwrap();
            // C rebuilds them with its default codec and level.
            let expected = compress::blosc2_chunk_zeros(400_000, 8).unwrap();
            assert_eq!(eager.chunk(0).unwrap(), expected);
            assert_eq!(lazy.compressed_chunk_bytes(0).unwrap(), expected);
            assert_eq!(lazy.lazy_chunk(0).unwrap(), expected);
        }
    }

    /// Write a frame of either kind that is filled with `value`.
    #[cfg(unix)]
    pub(super) fn write_filled_frame(path: &Path, value: u8, sparse: bool) {
        write_filled_sframe(&path.with_extension("sparse"), value, 3);
        let schunk = Schunk::open_sparse_frame(path.with_extension("sparse")).unwrap();
        match sparse {
            true => schunk.write_sparse_frame_dir(path).unwrap(),
            false => schunk.to_file(path.to_str().unwrap()).unwrap(),
        }
    }

    /// Other processes replace frames with plain file operations, as this does.
    #[cfg(unix)]
    #[test]
    fn lazy_frame_notices_another_one_with_the_same_inode() {
        for sparse in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let [path, source, new] = ["frame", "source", "new"].map(|n| dir.path().join(n));
            write_filled_frame(&path, 1, sparse);
            write_filled_frame(&source, 2, sparse);
            let schunk = Schunk::open_lazy_frame(&path).unwrap();
            let metadata = std::fs::metadata(&path).unwrap();

            // This does not depend on the file system.
            let mut version = FrameVersion::of(&metadata, &path);
            version.created = CreationTime(None);
            assert!(version.check(&metadata).is_ok());
            if let Some(created) = CreationTime::of(&metadata).0 {
                version.created = CreationTime(Some(created - Duration::from_secs(1)));
                assert!(version.check(&metadata).is_err());
            } else {
                eprintln!("no creation times here, so this is not tested");
                continue;
            }

            for _ in 0..20 {
                std::thread::sleep(Duration::from_millis(20));
                if sparse {
                    std::fs::create_dir(&new).unwrap();
                    for entry in std::fs::read_dir(&source).unwrap() {
                        let entry = entry.unwrap();
                        std::fs::copy(entry.path(), new.join(entry.file_name())).unwrap();
                    }
                    std::fs::remove_dir_all(&path).unwrap();
                } else {
                    std::fs::copy(&source, &new).unwrap();
                }
                std::fs::rename(&new, &path).unwrap();
                // With another inode, or with the same one.
                assert_eq!(schunk.decompress_chunk(0), Err(FRAME_REWRITTEN.into()));
                if inode_of(&std::fs::metadata(&path).unwrap()) == inode_of(&metadata) {
                    break;
                }
            }
            assert_eq!(sframe_filling(&path, HowToRead::Lazy), Ok((3, vec![2])));
        }
    }

    #[cfg(unix)]
    #[test]
    fn harmless_changes_do_not_make_a_frame_another_one() {
        use std::os::unix::fs::PermissionsExt;
        for sparse in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let [path, other] = ["frame", "other"].map(|name| dir.path().join(name));
            write_filled_frame(&path, 1, sparse);
            let mut schunk = Schunk::open(path.to_str().unwrap()).unwrap();
            // The first append rewrites the frame.
            schunk.append_buffer(&[1; 400]).unwrap();
            let index = match sparse {
                true => path.join("chunks.b2frame"),
                false => path.clone(),
            };
            let inode = || inode_of(&std::fs::metadata(&path).unwrap());
            let before = inode();
            let lazy = Schunk::open_lazy_frame(&path).unwrap();
            let check = |step: &str| {
                assert_eq!(inode(), before, "{step}");
                let data = lazy.decompress_all();
                assert_eq!(
                    data.map(|data| data.len()),
                    Ok(1600),
                    "{step}, sparse {sparse}"
                );
            };
            for step in 0..3 {
                std::thread::sleep(Duration::from_millis(20));
                schunk.append_buffer(&[1; 400]).unwrap();
                check("append");
                schunk
                    .add_vlmetalayer(&format!("vl{step}"), b"abc")
                    .unwrap();
                schunk.append_buffer(&[1; 400]).unwrap();
                check("metalayer and append");
                let mode = std::fs::Permissions::from_mode(0o600);
                std::fs::set_permissions(&index, mode).unwrap();
                schunk.append_buffer(&[1; 400]).unwrap();
                check("permissions of the file");
                if sparse {
                    let mode = std::fs::Permissions::from_mode(0o700);
                    std::fs::set_permissions(&path, mode).unwrap();
                    schunk.append_buffer(&[1; 400]).unwrap();
                    check("permissions of the directory");
                } else {
                    std::fs::copy(&path, &other).unwrap();
                    assert!(sframe_filling(&other, HowToRead::Lazy).is_ok());
                    check("copy");
                }
                let moved = dir.path().join("moved");
                std::fs::rename(&path, &moved).unwrap();
                std::fs::rename(&moved, &path).unwrap();
                check("renamed and back");
                schunk.append_buffer(&[1; 400]).unwrap();
                check("append after renaming");
            }
        }
    }

    #[cfg(unix)]
    #[test]
    fn lazy_chunk_of_a_frame_replaced_while_it_is_opened_is_an_error() {
        let dir = tempfile::tempdir().unwrap();
        let names = ["frame", "new", ".frame.old.0"];
        let paths = names.map(|name| dir.path().join(name));
        let [path, new, old] = paths.clone();
        write_filled_sframe(&path, 1, 3);
        write_filled_sframe(&new, 2, 3);
        let schunk = Schunk::open_lazy_frame(&path).unwrap();
        let swap = move |call| match call {
            0 => std::fs::rename(&path, &old).unwrap(),
            _ => std::fs::rename(&new, &path).unwrap(),
        };
        let read = || [0, 0].map(|idx| schunk.decompress_chunk(idx).err());
        let (errors, _) = with_chunk_hook(swap, read);
        assert_eq!(
            errors,
            [Some(FRAME_REWRITTEN.into()), Some(FRAME_REWRITTEN.into())]
        );
    }
}
