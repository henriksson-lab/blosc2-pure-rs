//! Super-chunks and the Blosc2 frame container format.
//!
//! A super-chunk ([`Schunk`]) is an ordered collection of independently
//! compressed chunks that share a single set of compression and
//! decompression parameters. It is the unit of data that Blosc2 reads from
//! and writes to a frame on disk:
//!
//! * Append, insert, update or delete chunks one at a time (or in bulk).
//! * Decompress an individual chunk, a contiguous byte range, or the whole
//!   super-chunk.
//! * Attach named fixed-size [`Metalayer`]s in the frame header and
//!   variable-length metalayers in the trailer.
//!
//! Serialization lives in the [`frame`] submodule. Two on-disk forms are
//! supported, both byte-compatible with C-Blosc2:
//!
//! * **Contiguous frame** — header, chunks, offsets index and trailer in
//!   one file or buffer ([`Schunk::to_contiguous_frame`], [`Schunk::from_contiguous_frame`]).
//! * **Sparse frame directory** — the header/offsets index in
//!   `chunks.b2frame` with one file per compressed chunk
//!   ([`Schunk::write_sparse_frame_dir`], [`Schunk::open_sparse_frame`]).
//!
//! [`LazySchunk`] gives random read access to a frame on disk without
//! decompressing or even loading every chunk up front.

use crate::codecs;
use crate::compress::{self, CParams, ChunkBlocks, DParams};
use crate::constants::*;
use crate::header::ChunkHeader;
use crate::utils::{normalize_urlpath, normalized_path};
use rayon::prelude::*;
use std::borrow::Cow;
use std::io::{BufWriter, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicUsize, Ordering};
use std::sync::{
    Arc, Condvar, Mutex, MutexGuard, OnceLock, RwLock, RwLockReadGuard, RwLockWriteGuard, Weak,
};
use std::time::{Duration, Instant};

/// Memory that opening a frame may spend on data that is not backed by bytes of
/// its own in the file: special chunks, chunks sharing one offset and expanded
/// VL-metalayers. It always admits one VL-metalayer of the maximum size.
const MAX_OPEN_EXPANSION: usize = i32::MAX as usize;

/// Set in the offset of a chunk that a change puts into a sparse frame, until it is
/// written. The other bits are the ID for a new directory. The present one gets another
/// file for this chunk, also if the old one seems to have the same content.
const NEW_SPARSE_CHUNK: u64 = 1 << 62;

/// The offset without the [`NEW_SPARSE_CHUNK`] mark.
fn unmarked_sparse_offset(offset: u64) -> u64 {
    match frame::special_type_from_offset(offset) {
        Some(_) => offset,
        None => offset & !NEW_SPARSE_CHUNK,
    }
}

/// Chooses offsets for chunks that one change puts into a sparse frame.
#[derive(Default)]
struct SparseChunkIds {
    /// Next unused chunk ID. Finding the first one takes a look at all offsets.
    next: Option<u64>,
}

impl SparseChunkIds {
    /// Offset for a new chunk, or for one that replaces the chunk at `old_offset`.
    /// `offsets` are the present ones, and must include the IDs from earlier calls.
    /// IDs are marked with [`NEW_SPARSE_CHUNK`].
    fn offset_for_chunk(
        &mut self,
        offsets: &[u64],
        chunk: &[u8],
        old_offset: Option<u64>,
    ) -> Option<u64> {
        // Whether the chunk can really be encoded as a special offset depends on
        // the resulting frame; `frame::normalized_sparse_offsets` settles that.
        if let Some(special) = frame::special_offset_for_chunk(chunk, 1) {
            return Some(special);
        }
        let is_id = |offset: &u64| frame::special_type_from_offset(*offset).is_none();
        if let Some(old_id) = old_offset.filter(is_id) {
            return Some(old_id | NEW_SPARSE_CHUNK);
        }
        let id = match self.next {
            Some(id) => id,
            None => offsets
                .iter()
                .copied()
                .filter(is_id)
                .map(unmarked_sparse_offset)
                .max()
                .map_or(Some(0), |max_id| max_id.checked_add(1))?,
        };
        self.next = Some(id.checked_add(1)?);
        Some(id | NEW_SPARSE_CHUNK)
    }
}

/// Lower bound for the memory needed per chunk on top of its compressed bytes.
const CHUNK_EXPANSION_COST: usize = 64;

/// Named fixed-size metadata stored in a super-chunk frame header.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Metalayer {
    pub name: String,
    pub content: Vec<u8>,
}

/// Compressed content of a VL-metalayer.
#[derive(Clone, Debug)]
struct EncodedVlMetalayer {
    bytes: Vec<u8>,
    /// Length and hash of the content that was compressed.
    source: (usize, u64),
}

#[cfg(test)]
thread_local! {
    /// Calls of [`EncodedVlMetalayer::fingerprint`] by this thread.
    static VLMETA_HASHES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// Chunks that [`Schunk::publish_direct_edits`] compared in this thread.
    static COMPARED_CHUNKS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

impl EncodedVlMetalayer {
    fn new(content: &[u8], bytes: Vec<u8>) -> Self {
        Self {
            bytes,
            source: Self::fingerprint(content),
        }
    }

    /// What `content` takes at most, compressed as in `encoded` or by default. Data that
    /// does not get smaller is stored behind a header, and too much of it not at all.
    fn size_bound(content: &[u8], encoded: Option<&Self>) -> usize {
        if content.len() > BLOSC2_MAX_BUFFERSIZE as usize {
            return usize::MAX;
        }
        let stored = content.len() + BLOSC2_MAX_OVERHEAD;
        encoded.map_or(stored, |encoded| stored.max(encoded.bytes.len()))
    }

    fn fingerprint(content: &[u8]) -> (usize, u64) {
        use std::hash::Hasher;
        #[cfg(test)]
        VLMETA_HASHES.set(VLMETA_HASHES.get() + 1);
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        hasher.write(content);
        (content.len(), hasher.finish())
    }
}

/// Borrowed view of a compressed chunk stored inside a [`Schunk`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CompressedChunkView<'a> {
    bytes: &'a [u8],
}

impl<'a> CompressedChunkView<'a> {
    /// Return the raw compressed chunk bytes.
    pub fn as_slice(&self) -> &'a [u8] {
        self.bytes
    }

    /// Return `(nbytes, cbytes, blocksize)` from the chunk header.
    pub fn sizes(&self) -> Result<(usize, usize, usize), &'static str> {
        compress::chunk_sizes(self.bytes)
    }
}

/// A super-chunk: a collection of compressed chunks with shared compression parameters.
///
/// Arrays that share chunks with B2ND views are written by one thread at a time. A
/// callback (prefilter, postfilter, codec) must therefore not wait for another
/// thread that writes to the array being changed: neither would ever finish. If
/// writes run in a rayon pool, a callback must not use rayon itself, since the
/// worker may pick up another write meanwhile, which then fails.
pub struct Schunk {
    /// Compression parameters used when adding or replacing chunks.
    pub cparams: CParams,
    /// Decompression parameters used when reading chunks.
    pub dparams: DParams,
    /// Compressed chunks stored in memory.
    ///
    /// Methods notice chunks that were edited here directly, and frames are always
    /// written with the right sizes. The totals `nbytes` and `cbytes` may however
    /// stay as they were before an edit that replaced a chunk by one of another
    /// size: small changes update them without looking at all chunks. For the same
    /// reason, slices can be read from or written to the wrong place after such an
    /// edit, unless it was the last chunk, or after edits that moved a smaller last
    /// chunk forward by removing and adding chunks. For another size, use
    /// [`Self::replace_compressed_chunk`] instead of an edit.
    ///
    /// While B2ND metadata views exist, this public vector is a compatibility
    /// snapshot: use [`Schunk`] chunk mutator methods instead of mutating it
    /// directly so sibling views can observe shared backing changes. The views get
    /// an edited chunk once a method reads it here, or changes anything. An edit is
    /// ignored if a sibling wrote the same chunk after this vector was last updated,
    /// even if that write left the chunk with the same bytes.
    pub chunks: Vec<Vec<u8>>,
    /// Uncompressed size of each chunk's data, or 0 if it varies.
    ///
    /// After deleting chunks, and with VL-blocks, this can differ from the value that
    /// the frame gives when it is opened again: a frame whose chunks could all be of
    /// one size, except for a smaller last one, may say so, and the other way round.
    /// Reading does not depend on it.
    pub chunksize: usize,
    /// Total uncompressed bytes across all chunks
    pub nbytes: i64,
    /// Total compressed bytes across all chunks
    pub cbytes: i64,
    /// Fixed-size metadata layers stored in the frame header.
    pub metalayers: Vec<Metalayer>,
    /// Variable-length metadata layers stored in the frame trailer.
    pub vlmetalayers: Vec<Metalayer>,
    /// Compressed VL-metalayers by index, used only while they still belong to
    /// the public layers; see [`Self::encoded_vlmetalayer`].
    vlmetalayer_encoded: Vec<Option<EncodedVlMetalayer>>,
    storage: FrameStorage,
    frame_offsets: Option<Vec<u64>>,
    attached_frame_len: Option<i64>,
    attached_frame: Option<AttachedFrame>,
    /// Frame of the array that this schunk is a B2ND view of. Chunks written
    /// through the view are stored there; its metadata is left alone.
    view_parent_frame: Option<AttachedFrame>,
    borrowed_frame: Option<BorrowedFrame>,
    variable_chunks: bool,
    vlblocks: bool,
    /// Set while B2ND views share the chunks. Locked before the backing itself.
    shared_chunks: Mutex<Option<SharedChunksHandle>>,
    /// Counts insertions, deletions and reorderings of chunks.
    layout_changes: u64,
    /// Number of chunks that the totals were computed for. It differs from the
    /// length of the public `chunks` after a direct push or removal.
    counted_chunks: usize,
    /// Uncompressed size that all counted chunks have, except for a last one that may
    /// be smaller, or 0 if that is not known to be so. The public `chunksize` can
    /// differ from it; see [`Self::regular_chunk_size`].
    regular_nbytes: usize,
    /// The file that the attached frame was last written to.
    attached_file: Option<FileIdentity>,
    /// Set while the attached frame can be changed without rewriting it: chunks can be
    /// added to a contiguous one, and any changes made to a sparse one.
    append_state: Option<AppendState>,
}

struct AttachedFrameAppendCheck {
    old_nbytes: i64,
    old_chunksize: usize,
    old_last_nbytes: usize,
    new_nbytes: usize,
}

impl Clone for Schunk {
    fn clone(&self) -> Self {
        if self.needs_active_metadata_snapshot() {
            self.active_metadata_snapshot()
        } else {
            self.detached_with_chunks(self.chunks.clone())
        }
    }
}

impl SharedChunksHandle {
    fn current_table(&self) -> Result<Arc<ChunkTable>, &'static str> {
        let shared = lock_recovering(&self.backing.state);
        if shared.outdated {
            return Err(VIEW_OUTDATED);
        }
        Ok(Arc::clone(&shared.table))
    }
}

impl Schunk {
    fn detached_with_chunks(&self, chunks: Vec<Vec<u8>>) -> Self {
        Self {
            cparams: self.cparams.clone(),
            dparams: self.dparams.clone(),
            chunks,
            chunksize: self.chunksize,
            nbytes: self.nbytes,
            cbytes: self.cbytes,
            metalayers: self.metalayers.clone(),
            vlmetalayers: self.vlmetalayers.clone(),
            vlmetalayer_encoded: self.vlmetalayer_encoded.clone(),
            storage: self.storage,
            frame_offsets: self.frame_offsets.clone(),
            attached_frame_len: self.attached_frame_len,
            attached_frame: None,
            view_parent_frame: None,
            borrowed_frame: None,
            variable_chunks: self.variable_chunks,
            vlblocks: self.vlblocks,
            shared_chunks: Mutex::new(None),
            layout_changes: 0,
            counted_chunks: self.counted_chunks,
            regular_nbytes: self.regular_nbytes,
            attached_file: None,
            append_state: None,
        }
    }
}

/// Compressed chunks, cheap to copy. Entries and tables are never changed in
/// place while shared, so equal pointers mean equal chunks.
type ChunkTable = Vec<Arc<Vec<u8>>>;

/// Chunks shared by an array and its views.
///
/// Only one of them changes chunks or the attached frame at a time; see
/// [`WriterClaim`]. Readers just take the current table and never wait for a writer.
struct SharedBacking {
    /// This lock only guards swapping the fields. Nothing is compressed,
    /// decompressed or written to disk while it is held.
    state: Mutex<SharedChunks>,
    writer_done: Condvar,
}

struct SharedChunks {
    table: Arc<ChunkTable>,
    /// The viewed array inserted, deleted or reordered chunks and left. `table`
    /// stays as it was before, but views must not be used any longer.
    outdated: bool,
    /// Writers take turns in the order of their tickets.
    next_ticket: u64,
    current_ticket: u64,
}

impl SharedChunks {
    fn is_being_written(&self) -> bool {
        self.current_ticket != self.next_ticket
    }
}

thread_local! {
    /// Number of [`WriterClaim`]s of this thread.
    static WRITER_CLAIMS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// The right to change shared chunks, given back on drop.
///
/// A thread with a claim never waits for another one, and neither do the worker
/// threads of this crate, which a writer may be waiting for. So writers cannot
/// wait for each other in a circle; callbacks that write get an error instead.
struct WriterClaim {
    backing: Arc<SharedBacking>,
}

impl WriterClaim {
    fn new(backing: Arc<SharedBacking>) -> Result<Self, &'static str> {
        let may_wait = WRITER_CLAIMS.get() == 0 && !compress::is_library_worker();
        let mut state = lock_recovering(&backing.state);
        if state.is_being_written() && !may_wait {
            return Err(BEING_CHANGED);
        }
        let ticket = state.next_ticket;
        state.next_ticket += 1;
        while state.current_ticket != ticket {
            state = backing
                .writer_done
                .wait(state)
                .unwrap_or_else(|poisoned| poisoned.into_inner());
        }
        drop(state);
        WRITER_CLAIMS.set(WRITER_CLAIMS.get() + 1);
        Ok(Self { backing })
    }
}

impl Drop for WriterClaim {
    fn drop(&mut self) {
        lock_recovering(&self.backing.state).current_ticket += 1;
        self.backing.writer_done.notify_all();
        WRITER_CLAIMS.set(WRITER_CLAIMS.get() - 1);
    }
}

/// Access of one schunk to [`SharedChunks`].
#[derive(Clone)]
struct SharedChunksHandle {
    backing: Arc<SharedBacking>,
    /// The chunks that [`Schunk::chunks`] was last known to be equal to. This
    /// tells apart direct edits of that vector and changes made by siblings.
    base: Arc<ChunkTable>,
    is_view: bool,
    /// Direct edits were published since the totals of the schunk were computed.
    edited: bool,
}

/// Shared backing taken out of a [`Schunk`] while its chunks are being changed.
pub(crate) struct DetachedChunks {
    handle: SharedChunksHandle,
    layout_changes: u64,
    _claim: WriterClaim,
}

const BEING_CHANGED: &str =
    "B2ND array is being changed: a callback cannot write to the array or its views";

const VIEW_OUTDATED: &str =
    "B2ND view is outdated: the viewed array changed its shape, or added, removed or reordered chunks";

/// Chunks of a schunk at one point in time.
pub(crate) struct ChunkSnapshot<'a> {
    schunk: &'a Schunk,
    /// `None` if the chunks were not shared; then only `schunk` holds them and
    /// nobody can change them during its borrow.
    shared: Option<SharedTable>,
}

/// Current shared chunks, and the ones that [`Schunk::chunks`] was last equal to.
struct SharedTable {
    table: Arc<ChunkTable>,
    base: Arc<ChunkTable>,
}

impl SharedTable {
    /// Whether no sibling has changed the chunk. The one in [`Schunk::chunks`] is then
    /// the same, or a direct edit that takes its place.
    fn is_own(&self, idx: usize) -> bool {
        match (self.table.get(idx), self.base.get(idx)) {
            (Some(current), Some(base)) => Arc::ptr_eq(current, base),
            _ => false,
        }
    }
}

/// Where a byte slice is in a [`ChunkSnapshot`].
struct LocatedSlice {
    start: usize,
    end: usize,
    /// The chunks that hold its bytes.
    chunks: std::ops::Range<usize>,
    /// Position of the first of them.
    first_start: usize,
}

impl ChunkSnapshot<'_> {
    pub(crate) fn len(&self) -> usize {
        self.shared
            .as_ref()
            .map_or(self.schunk.chunks.len(), |shared| shared.table.len())
    }

    /// Compressed bytes of a chunk.
    pub(crate) fn chunk(&self, idx: usize) -> Result<&[u8], &'static str> {
        let own = &self.schunk.chunks;
        match &self.shared {
            Some(shared) if own.len() != shared.base.len() || !shared.is_own(idx) => {
                shared.table.get(idx).map(|chunk| chunk.as_slice())
            }
            _ => own.get(idx).map(Vec::as_slice),
        }
        .ok_or("Chunk index out of range")
    }

    /// Reader for several chunks.
    pub(crate) fn reader(&self) -> ChunkReader<'_> {
        ChunkReader {
            chunks: self,
            dparams: self.dparams(0),
        }
    }

    /// Like [`Self::reader`], but without the user's postfilter.
    pub(crate) fn stored_reader(&self) -> ChunkReader<'_> {
        let mut reader = self.unmasked_reader();
        reader.dparams.postfilter = None;
        reader
    }

    /// Like [`Self::reader`], but with the blocks that the user masked out.
    /// Needed for all data that is going to be stored again.
    pub(crate) fn unmasked_reader(&self) -> ChunkReader<'_> {
        let mut reader = self.reader();
        reader.dparams.block_maskout = None;
        reader
    }

    /// Find a byte slice in one pass over the chunk headers. This adds up the
    /// sizes of the chunks instead of using [`Schunk::nbytes`], which does not
    /// follow writes through other views.
    fn locate_slice(&self, start: usize, len: usize) -> Result<LocatedSlice, &'static str> {
        let end = start.checked_add(len).ok_or("Slice range overflow")?;
        if let Some(slice) = self.locate_regular_slice(start, end) {
            return Ok(slice);
        }
        let mut first = None;
        let mut nbytes = 0usize;
        let mut idx = 0;
        while nbytes < end && idx < self.len() {
            let chunk_start = nbytes;
            nbytes = nbytes
                .checked_add(compress::chunk_sizes(self.chunk(idx)?)?.0)
                .ok_or("Slice offset overflow")?;
            if first.is_none() && nbytes > start {
                first = Some((idx, chunk_start));
            }
            idx += 1;
        }
        if end > nbytes {
            return Err("Slice range out of bounds");
        }
        let (first, first_start) = first.unwrap_or((idx, nbytes));
        Ok(LocatedSlice {
            start,
            end,
            chunks: first..idx,
            first_start,
        })
    }

    /// [`Self::locate_slice`] without looking at other chunks than those of the slice
    /// and the last one, if all have the same size.
    fn locate_regular_slice(&self, start: usize, end: usize) -> Option<LocatedSlice> {
        if self.shared.is_some() || start >= end {
            return None;
        }
        let size = self.schunk.regular_chunk_size()?;
        if i64::try_from(end).ok()? > self.schunk.nbytes {
            return None;
        }
        let chunks = start / size..end.div_ceil(size);
        for idx in chunks.clone() {
            // Direct edits may have changed the size.
            let is_last = idx + 1 == self.len();
            if !is_last && compress::chunk_sizes(self.chunk(idx).ok()?).ok()?.0 != size {
                return None;
            }
        }
        Some(LocatedSlice {
            start,
            end,
            first_start: chunks.start * size,
            chunks,
        })
    }

    /// Decompress the chunks of a slice found by [`Self::locate_slice`].
    fn read_slice(&self, slice: &LocatedSlice) -> Result<Vec<u8>, &'static str> {
        let &LocatedSlice { start, end, .. } = slice;
        let len = end - start;
        if len == 0 {
            return Ok(Vec::new());
        }
        let mut out = output_with_capacity(len)?;
        let mut reader = self.reader();
        let mut chunk_start = slice.first_start;
        for idx in slice.chunks.clone() {
            let (nbytes, _, _) = compress::chunk_sizes(self.chunk(idx)?)?;
            let chunk_end = chunk_start + nbytes;
            let local_start = start.saturating_sub(chunk_start);
            let local_end = end.min(chunk_end) - chunk_start;
            let chunk = reader.read_part(idx, local_start..local_end)?;
            if chunk.len() != nbytes {
                return Err("Chunk uncompressed size mismatch");
            }
            out.extend_from_slice(chunk.get(local_start..local_end)?);
            chunk_start = chunk_end;
        }
        if out.len() != len {
            return Err("Slice range out of bounds");
        }
        Ok(out)
    }

    /// Find the chunks that hold `items`. With `size`, all of them must have that size.
    fn locate_items(
        &self,
        items: &SparseItems,
        size: Option<usize>,
    ) -> Result<Vec<SparseChunk>, &'static str> {
        let nbytes = |idx| Ok::<_, &'static str>(compress::chunk_sizes(self.chunk(idx)?)?.0);
        if let Some(size) = size.filter(|&size| size > 0) {
            let chunks = items.chunks_of_size(size);
            for chunk in &chunks {
                if nbytes(chunk.idx)? != size {
                    return Err("Chunk uncompressed size mismatch");
                }
            }
            return Ok(chunks);
        }
        if self.shared.is_none() {
            if let Some(size) = self.schunk.regular_chunk_size() {
                let mut chunks = items.chunks_of_size(size);
                let mut is_regular = true;
                for chunk in &mut chunks {
                    if chunk.idx >= self.len() {
                        return Err(INVALID_COORDINATE);
                    }
                    chunk.nbytes = nbytes(chunk.idx)?;
                    // Direct edits may have changed the size.
                    is_regular &= chunk.nbytes == size || chunk.idx + 1 == self.len();
                }
                if is_regular {
                    return Ok(chunks);
                }
            }
        }
        items.chunks_of_sizes((0..self.len()).map(nbytes))
    }

    fn dparams(&self, idx: usize) -> DParams {
        let mut dparams = self.schunk.dparams.clone();
        dparams.nchunk = idx as i64;
        dparams.schunk = self.schunk as *const Schunk as usize;
        dparams.typesize = self.schunk.cparams.typesize;
        dparams.b2nd_metalayer = schunk_b2nd_metalayer(self.schunk);
        dparams
    }
}

/// Decompresses chunks one after another. The parameters are set up only once,
/// because the b2nd metalayer in them can be large and there can be millions of chunks.
#[derive(Clone)]
pub(crate) struct ChunkReader<'a> {
    chunks: &'a ChunkSnapshot<'a>,
    dparams: DParams,
}

impl ChunkReader<'_> {
    fn prepare(&mut self, idx: usize) -> Result<(), &'static str> {
        let chunk = self.chunks.chunk(idx)?;
        if self.chunks.shared.is_some() {
            self.chunks.schunk.publish_direct_edits(Some(idx), false);
        }
        self.dparams.nchunk = idx as i64;
        self.dparams.typesize = self.chunks.schunk.cparams.typesize;
        compress::use_typesize_of_chunk(&mut self.dparams, chunk);
        Ok(())
    }

    pub(crate) fn read(&mut self, idx: usize) -> Result<Vec<u8>, &'static str> {
        self.prepare(idx)?;
        compress::decompress_chunk_with_dparams(self.chunks.chunk(idx)?, &self.dparams)
    }

    fn read_into(&mut self, idx: usize, dest: &mut [u8]) -> Result<usize, &'static str> {
        self.prepare(idx)?;
        compress::decompress_chunk_into_with_dparams(self.chunks.chunk(idx)?, dest, &self.dparams)
    }

    /// Read a chunk of which only the bytes in `range` are needed.
    fn read_part(
        &mut self,
        idx: usize,
        range: std::ops::Range<usize>,
    ) -> Result<ChunkBlocks, &'static str> {
        if self.dparams.block_maskout.is_some() {
            // Set by the user, for whom masked blocks are zeros.
            return self.read(idx).map(ChunkBlocks::from);
        }
        let maskout = blocks_outside(self.chunks.chunk(idx)?, range);
        self.read_unmasked_blocks(idx, maskout)
    }

    fn read_unmasked_blocks(
        &mut self,
        idx: usize,
        maskout: Option<Vec<bool>>,
    ) -> Result<ChunkBlocks, &'static str> {
        self.prepare(idx)?;
        self.dparams.block_maskout = maskout;
        let chunk = self.chunks.chunk(idx)?;
        let result = compress::decompress_unmasked_blocks(chunk, &self.dparams);
        self.dparams.block_maskout = None;
        result
    }

    /// The items of one chunk, decompressing no other blocks than those that hold them.
    fn read_items(
        &mut self,
        items: &SparseItems,
        chunk: &SparseChunk,
    ) -> Result<Vec<u8>, &'static str> {
        let data = if self.dparams.block_maskout.is_some() {
            // As in `read_part`.
            self.read(chunk.idx)?.into()
        } else {
            let maskout = items.maskout(chunk, self.chunks.chunk(chunk.idx)?);
            self.read_unmasked_blocks(chunk.idx, maskout)?
        };
        items.copy(chunk, &data)
    }

    /// Read a chunk, except for the blocks set in `maskout`. All blocks are read if
    /// the chunk is divided in another way, since frames can hold such chunks.
    pub(crate) fn read_blocks(
        &mut self,
        idx: usize,
        maskout: Option<Vec<bool>>,
    ) -> Result<ChunkBlocks, &'static str> {
        let maskout = usable_maskout(self.chunks.chunk(idx)?, maskout)?;
        self.read_unmasked_blocks(idx, maskout)
    }
}

const INVALID_COORDINATE: &str = "Invalid item coordinate";

/// Single items to read, in the order in which they are stored.
struct SparseItems {
    /// First byte of each item, and its place in the output.
    items: Vec<(usize, usize)>,
    typesize: usize,
}

/// A chunk with some of the [`SparseItems`].
struct SparseChunk {
    idx: usize,
    /// Position of its first byte.
    start: usize,
    nbytes: usize,
    /// Its part of [`SparseItems::items`].
    items: std::ops::Range<usize>,
}

impl SparseItems {
    fn new(coords: &[i64], typesize: i32) -> Result<Self, &'static str> {
        let typesize = usize::try_from(typesize).unwrap_or(0);
        if typesize == 0 {
            return Err("Invalid typesize");
        }
        let mut items = Vec::new();
        items
            .try_reserve_exact(coords.len())
            .map_err(|_| "Output allocation failed")?;
        for (place, &coord) in coords.iter().enumerate() {
            let start = usize::try_from(coord)
                .ok()
                .and_then(|coord| coord.checked_mul(typesize))
                .filter(|start| start.checked_add(typesize).is_some())
                .ok_or(INVALID_COORDINATE)?;
            items.push((start, place));
        }
        items.sort_unstable();
        Ok(Self { items, typesize })
    }

    /// The chunks with these items if every chunk has `size` bytes.
    fn chunks_of_size(&self, size: usize) -> Vec<SparseChunk> {
        let mut chunks = Vec::new();
        let mut first = 0;
        while let Some(&(pos, _)) = self.items.get(first) {
            let idx = pos / size;
            let rest = &self.items[first..];
            let end = first + rest.partition_point(|&(pos, _)| pos / size == idx);
            chunks.push(SparseChunk {
                idx,
                start: idx * size,
                nbytes: size,
                items: first..end,
            });
            first = end;
        }
        chunks
    }

    /// The chunks with these items if the chunks have the sizes `nbytes`.
    fn chunks_of_sizes<E: From<&'static str>>(
        &self,
        nbytes: impl Iterator<Item = Result<usize, E>>,
    ) -> Result<Vec<SparseChunk>, E> {
        let mut chunks = Vec::new();
        let (mut first, mut start) = (0, 0usize);
        for (idx, nbytes) in nbytes.enumerate() {
            if first == self.items.len() {
                break;
            }
            let nbytes = nbytes?;
            let chunk_end = start.checked_add(nbytes).ok_or("Slice offset overflow")?;
            let rest = &self.items[first..];
            let end = first + rest.partition_point(|&(pos, _)| pos < chunk_end);
            if end > first {
                chunks.push(SparseChunk {
                    idx,
                    start,
                    nbytes,
                    items: first..end,
                });
            }
            (first, start) = (end, chunk_end);
        }
        if first < self.items.len() {
            return Err(INVALID_COORDINATE.into());
        }
        Ok(chunks)
    }

    /// Where the items of a chunk are in it.
    fn ranges<'a>(
        &'a self,
        chunk: &'a SparseChunk,
    ) -> impl Iterator<Item = std::ops::Range<usize>> + 'a {
        self.items[chunk.items.clone()].iter().map(|&(pos, _)| {
            let start = pos - chunk.start;
            start..start + self.typesize
        })
    }

    /// Mask for the blocks without such items, see [`blocks_outside`].
    fn maskout(&self, chunk: &SparseChunk, compressed: &[u8]) -> Option<Vec<bool>> {
        // The first item also tells whether this chunk is worth a mask.
        let mut maskout = blocks_outside(compressed, self.ranges(chunk).next()?)?;
        let blocksize = compress::chunk_sizes(compressed).ok()?.2;
        for range in self.ranges(chunk) {
            let last = (range.end - 1) / blocksize;
            // Items beyond the end are refused when they are copied.
            if let Some(blocks) = maskout.get_mut(range.start / blocksize..=last) {
                blocks.fill(false);
            }
        }
        Some(maskout)
    }

    /// The items of a chunk one after another.
    fn copy(&self, chunk: &SparseChunk, data: &ChunkBlocks) -> Result<Vec<u8>, &'static str> {
        if data.len() != chunk.nbytes {
            return Err("Chunk uncompressed size mismatch");
        }
        let mut out = output_with_capacity(chunk.items.len() * self.typesize)?;
        for range in self.ranges(chunk) {
            if range.end > chunk.nbytes {
                return Err("Item is not in a single chunk");
            }
            out.extend_from_slice(data.get(range)?);
        }
        Ok(out)
    }

    /// Put the items of a chunk where they belong in the output.
    fn place(&self, chunk: &SparseChunk, copied: &[u8], out: &mut [u8]) {
        let items = &self.items[chunk.items.clone()];
        for (&(_, place), item) in items.iter().zip(copied.chunks_exact(self.typesize)) {
            out[place * self.typesize..][..self.typesize].copy_from_slice(item);
        }
    }

    /// Size of all items in bytes.
    fn nbytes(&self) -> Result<usize, &'static str> {
        self.items
            .len()
            .checked_mul(self.typesize)
            .ok_or("Output allocation failed")
    }
}

/// `maskout` if `chunk` is divided into that many full blocks.
fn usable_maskout(
    chunk: &[u8],
    maskout: Option<Vec<bool>>,
) -> Result<Option<Vec<bool>>, &'static str> {
    let (nbytes, _, blocksize) = compress::chunk_sizes(chunk)?;
    // With VL blocks, the block size in the header is their number instead.
    let is_vl = ChunkHeader::read(chunk).is_ok_and(|header| header.vl_blocks());
    Ok(maskout.filter(|maskout| !is_vl && maskout.len().checked_mul(blocksize) == Some(nbytes)))
}

/// Mask for the blocks of a chunk that hold no byte of the non-empty `range`. `None` if
/// there are no such blocks, or if they had better be decoded as well.
fn blocks_outside(chunk: &[u8], range: std::ops::Range<usize>) -> Option<Vec<bool>> {
    // A small special chunk can claim very many blocks of a few bytes.
    const MIN_BLOCKSIZE: usize = 16;
    let (nbytes, _, blocksize) = compress::chunk_sizes(chunk).ok()?;
    // With VL blocks, the block size in the header is their number instead.
    if ChunkHeader::read(chunk).ok()?.vl_blocks()
        || blocksize < MIN_BLOCKSIZE
        || blocksize >= nbytes
    {
        return None;
    }
    let nblocks = nbytes.div_ceil(blocksize);
    let needed = range.start / blocksize..range.end.div_ceil(blocksize).min(nblocks);
    if needed.len() >= nblocks {
        return None;
    }
    let mut maskout = vec![true; nblocks];
    maskout.get_mut(needed)?.fill(false);
    Some(maskout)
}

/// Compresses chunks for a schunk one after another, see [`ChunkReader`].
pub(crate) struct ChunkWriter {
    cparams: CParams,
    /// `postfilter_user_data` for reading the chunks.
    decode_user_data: usize,
}

impl ChunkWriter {
    /// Compress `data` like [`Schunk::update_chunk`] would for chunk `nchunk`.
    pub(crate) fn compress(&mut self, nchunk: usize, data: &[u8]) -> Result<Vec<u8>, &'static str> {
        self.cparams.nchunk = nchunk as i64;
        compress::compress_schunk_chunk(data, &self.cparams, self.decode_user_data)
    }
}

/// Lock a value that is only replaced by plain assignments, so it is consistent
/// even if a panic poisoned the mutex.
fn lock_recovering<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn chunks_from_table(table: &ChunkTable) -> Vec<Vec<u8>> {
    table.iter().map(|chunk| chunk.to_vec()).collect()
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum FrameStorage {
    Contiguous,
    Sparse,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct AttachedFrame {
    path: PathBuf,
    storage: FrameStorage,
    offset: u64,
}

/// The frame that a schunk was read from, handed out again while it still holds
/// the same data. Chunks are always read from [`Schunk::chunks`].
#[derive(Clone, Debug)]
struct BorrowedFrame {
    data: Arc<Vec<u8>>,
    /// Fixed-size and variable-length metalayers stored in the frame. The ones
    /// of the schunk are public, so they may be edited without telling us.
    metalayers: Arc<(Vec<Metalayer>, Vec<Metalayer>)>,
}

/// When a file or directory was created, if that is known. Other processes can replace
/// it by a new one that gets its inode. Changing it in place, renaming it and changing
/// its permissions keep this time.
#[derive(Clone, Copy, Debug)]
struct CreationTime(Option<std::time::SystemTime>);

impl CreationTime {
    /// On Linux this is a part of `metadata` that needs no other system call.
    fn of(metadata: &std::fs::Metadata) -> Self {
        // Elsewhere it may be the time of the last change, or be kept for a new file
        // of the same name.
        let is_reliable = cfg!(any(
            target_os = "linux",
            target_os = "android",
            target_os = "freebsd",
            target_vendor = "apple"
        ));
        Self(metadata.created().ok().filter(|_| is_reliable))
    }
}

/// Unknown times are equal to all others.
impl PartialEq for CreationTime {
    fn eq(&self, other: &Self) -> bool {
        match (self.0, other.0) {
            (Some(a), Some(b)) => a == b,
            _ => true,
        }
    }
}

/// Tells a frame file apart from other files and from later versions of it.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) struct FileIdentity {
    /// Device and inode, where there are such things.
    file: (u64, u64),
    created: CreationTime,
    len: u64,
    modified: std::time::SystemTime,
    /// Writing in place would change what the other links show, too.
    has_other_links: bool,
    /// Value in [`FRAME_FILE_WRITES`]. A new file can get the inode of a replaced
    /// one, and the time of files written shortly after each other is the same.
    writes: usize,
}

/// Counts what this process writes to frame files, by inode. Files that share a
/// counter only cause frames to be written as a whole more often.
static FRAME_FILE_WRITES: [AtomicUsize; 1 << 16] = [const { AtomicUsize::new(0) }; 1 << 16];

impl FileIdentity {
    fn of(metadata: &std::fs::Metadata) -> Option<Self> {
        #[cfg(unix)]
        let has_other_links = std::os::unix::fs::MetadataExt::nlink(metadata) > 1;
        #[cfg(not(unix))]
        let has_other_links = false;
        let file = inode_of(metadata);
        Some(Self {
            file,
            created: CreationTime::of(metadata),
            len: metadata.len(),
            modified: metadata.modified().ok()?,
            has_other_links,
            writes: Self::writes_to(file.1).load(Ordering::SeqCst),
        })
    }

    /// Identity of a file that was just written, which outdates all earlier ones.
    fn of_written(metadata: &std::fs::Metadata) -> Option<Self> {
        let identity = Self::of(metadata)?;
        let writes = Self::writes_to(identity.file.1).fetch_add(1, Ordering::SeqCst) + 1;
        Some(Self {
            // A link that was made meanwhile has to be noticed later.
            has_other_links: false,
            writes,
            ..identity
        })
    }

    /// Whether the file at `path` is still this one, with the same content. Writes that
    /// may have been to another file do not count.
    fn is_at(&self, path: &Path) -> bool {
        let now = std::fs::metadata(path).ok().and_then(|m| Self::of(&m));
        now.is_some_and(|now| {
            now.file == self.file
                && now.created == self.created
                && now.len == self.len
                && now.modified == self.modified
        })
    }

    fn writes_to(inode: u64) -> &'static AtomicUsize {
        // File systems number files in groups, so many inodes only differ by a power of 2.
        let scattered = inode.wrapping_mul(0x9E37_79B9_7F4A_7C15);
        &FRAME_FILE_WRITES[(scattered >> 48) as usize]
    }
}

/// Files and directories that a [`LazySchunk`] was opened from, by device and inode.
static WATCHED_FRAMES: Mutex<std::collections::BTreeMap<(u64, u64), Weak<FrameWatch>>> =
    Mutex::new(std::collections::BTreeMap::new());

/// Shared by all [`LazySchunk`]s of one file or directory.
#[derive(Debug)]
struct FrameWatch {
    file: (u64, u64),
    /// Set once a new file has got the inode, so that it is another frame.
    is_gone: AtomicBool,
}

impl Drop for FrameWatch {
    fn drop(&mut self) {
        let mut watched = lock_recovering(&WATCHED_FRAMES);
        if watched
            .get(&self.file)
            .is_some_and(|watch| watch.strong_count() == 0)
        {
            watched.remove(&self.file);
        }
    }
}

/// Tells whether a frame is still in the place where it was. Changing it in place
/// keeps the contiguous file or the sparse directory. All chunks in a file stay where
/// they are then. A directory can lose chunk files, but never gets one with a chunk ID
/// that was used before, see [`frame::change_sframe`]. Everything else that this crate
/// does puts a new file or directory there.
#[derive(Clone, Debug)]
struct FrameVersion {
    watch: Arc<FrameWatch>,
    /// Not in `watch`, which does not notice when another process reuses the inode.
    created: CreationTime,
    /// Without inodes any change counts, appended chunks as well.
    #[cfg(not(unix))]
    identity: Option<FileIdentity>,
}

impl FrameVersion {
    /// `metadata` of the contiguous file or sparse directory, while it cannot be
    /// replaced or is held open.
    fn of(metadata: &std::fs::Metadata) -> Self {
        let file = inode_of(metadata);
        let mut watched = lock_recovering(&WATCHED_FRAMES);
        let watch = watched.get(&file).and_then(Weak::upgrade);
        let watch = watch.unwrap_or_else(|| {
            let is_gone = AtomicBool::new(false);
            let watch = Arc::new(FrameWatch { file, is_gone });
            watched.insert(file, Arc::downgrade(&watch));
            watch
        });
        Self {
            watch,
            created: CreationTime::of(metadata),
            #[cfg(not(unix))]
            identity: FileIdentity::of(metadata),
        }
    }

    fn check(&self, metadata: &std::fs::Metadata) -> Result<(), String> {
        let is_same = inode_of(metadata) == self.watch.file
            && CreationTime::of(metadata) == self.created
            && !self.watch.is_gone.load(Ordering::SeqCst);
        #[cfg(not(unix))]
        let is_same = is_same
            && FileIdentity::of(metadata).map(|new| (new.len, new.modified))
                == self.identity.map(|old| (old.len, old.modified));
        match is_same {
            true => Ok(()),
            false => Err(FRAME_REWRITTEN.into()),
        }
    }

    /// Note that a new file or directory is about to be put in place. If it has the
    /// inode of a watched one, that one does not exist any more.
    fn publish(metadata: &std::fs::Metadata) {
        if cfg!(unix) {
            let file = inode_of(metadata);
            let watch = lock_recovering(&WATCHED_FRAMES).remove(&file);
            if let Some(watch) = watch.and_then(|watch| watch.upgrade()) {
                watch.is_gone.store(true, Ordering::SeqCst);
            }
        }
    }
}

const FRAME_REWRITTEN: &str = "The frame was rewritten after it was opened, open it again";

/// Device and inode, or zeros where there are no such things.
fn inode_of(metadata: &std::fs::Metadata) -> (u64, u64) {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        (metadata.dev(), metadata.ino())
    }
    #[cfg(not(unix))]
    {
        let _ = metadata;
        (0, 0)
    }
}

/// The attached frame as this schunk last wrote it, or read it if it is a sparse one,
/// see [`Schunk::append_in_place`] and [`frame::change_sframe`].
#[derive(Debug)]
struct AppendState {
    frame: AttachedFrame,
    file: FileIdentity,
    header: Vec<u8>,
    /// Offsets chunk and trailer.
    tail: Vec<u8>,
    offsets: Vec<u64>,
    data_cbytes: u64,
    /// The frame was only read so far. Files that are missing since then are noticed at
    /// the first change, as this does not look at all of them each time.
    is_only_read: bool,
    /// Fingerprints of the chunks, which are public and may be edited any time.
    fingerprints: Vec<Fingerprint>,
}

/// Fixed-size metalayers, variable-length ones and the compressed latter.
type FrameMetadata = (
    Vec<Metalayer>,
    Vec<Metalayer>,
    Vec<Option<EncodedVlMetalayer>>,
);

/// How long to wait while another process changes the same sparse frame. This includes
/// the time that other threads of this process wait for it.
const SFRAME_LOCK_TIMEOUT: Duration = Duration::from_secs(if cfg!(test) { 1 } else { 10 });
/// A brief change by another process does not give an error, even if other threads took
/// all of that time.
const SFRAME_LOCK_MIN_TIMEOUT: Duration = Duration::from_millis(100);
const SFRAME_LOCKED: &str = "Another process keeps the sparse frame locked";

fn sframe_write_error(err: std::io::Error) -> &'static str {
    match err.kind() {
        std::io::ErrorKind::TimedOut => SFRAME_LOCKED,
        _ => "Failed to write attached frame",
    }
}

/// Hash for noticing edited chunks, see [`chunk_fingerprint`].
type Fingerprint = [u64; 2];

/// Random numbers for [`chunk_fingerprint`], other ones in every process.
struct FingerprintKeys {
    /// One for each word of a block.
    words: [u64; FINGERPRINT_BLOCK / 8],
    /// Where the polynomials are evaluated.
    points: Fingerprint,
}

/// Bytes that [`chunk_fingerprint`] first reduces to 16.
const FINGERPRINT_BLOCK: usize = 1024;

impl FingerprintKeys {
    fn get() -> &'static Self {
        static KEYS: std::sync::OnceLock<FingerprintKeys> = std::sync::OnceLock::new();
        KEYS.get_or_init(|| {
            use std::hash::BuildHasher;
            // The only source of random numbers in the standard library.
            let random = std::collections::hash_map::RandomState::new();
            Self {
                words: std::array::from_fn(|idx| random.hash_one(idx)),
                points: std::array::from_fn(|idx| random.hash_one((idx, "point")) >> 4),
            }
        })
    }

    /// The hash NH of UMAC and VMAC. For any two different blocks of the same size,
    /// at most one of 2^64 choices of the keys gives the same result.
    #[inline(always)]
    fn hash_block(&self, block: &[u8]) -> u128 {
        let word = |at: usize| u64::from_le_bytes(block[at..at + 8].try_into().unwrap());
        let mut sum = 0u128;
        let mut at = 0;
        // Without `zip`, which is not inlined in builds without LTO.
        while at + 16 <= block.len() {
            let left = word(at).wrapping_add(self.words[at / 8]);
            let right = word(at + 8).wrapping_add(self.words[at / 8 + 1]);
            sum = sum.wrapping_add(u128::from(left) * u128::from(right));
            at += 16;
        }
        sum
    }
}

/// Hash for noticing chunks that were edited directly. It is never stored.
///
/// The hashes of all blocks are the coefficients of a polynomial modulo the prime
/// 2^61 - 1, which is evaluated at two random points. So no edit goes unnoticed for more
/// than a tiny part of the keys, about one of 2^64, whatever is edited.
fn chunk_fingerprint(chunk: &[u8]) -> Fingerprint {
    #[cfg(test)]
    if SAME_FINGERPRINTS.get() {
        return [0; 2];
    }
    const PRIME: u64 = (1 << 61) - 1;
    let keys = FingerprintKeys::get();
    // Chunks of other lengths give polynomials with another first coefficient.
    let mut hash = [chunk.len() as u64; 2];
    let mut add = |block_hash: u128| {
        const PART: u64 = (1 << 43) - 1;
        let low = block_hash as u64;
        let middle = (block_hash >> 43) as u64;
        let high = (block_hash >> 86) as u64;
        for coefficient in [low & PART, middle & PART, high] {
            for (hash, point) in hash.iter_mut().zip(keys.points) {
                let product = u128::from(*hash) * u128::from(point) + u128::from(coefficient);
                let sum = (product as u64 & PRIME) + (product >> 61) as u64;
                *hash = if sum >= PRIME { sum - PRIME } else { sum };
            }
        }
    };
    let mut blocks = chunk.chunks_exact(FINGERPRINT_BLOCK);
    for block in &mut blocks {
        add(keys.hash_block(block));
    }
    let rest = blocks.remainder();
    if !rest.is_empty() {
        let mut padded = [0u8; FINGERPRINT_BLOCK];
        padded[..rest.len()].copy_from_slice(rest);
        add(keys.hash_block(&padded[..rest.len().next_multiple_of(16)]));
    }
    hash
}

/// Locks for contiguous frame files, chosen by inode. Whoever changes a file in
/// place writes; whoever reads its metadata, or a whole frame, reads. Replacing
/// a file needs none of these, since the old one stays as it is.
static FRAME_FILE_LOCKS: [RwLock<()>; 64] = [const { RwLock::new(()) }; 64];

/// Locks for changing a contiguous frame file while keeping what else is in it,
/// in place or by replacing it. They are taken before [`FRAME_FILE_LOCKS`].
static FRAME_FILE_WRITERS: [Mutex<()>; 64] = [const { Mutex::new(()) }; 64];

/// Index of the locks of a file.
fn frame_file_slot(file: &std::fs::File) -> usize {
    let identity = file.metadata().ok().and_then(|m| FileIdentity::of(&m));
    let inode = identity.map_or(0, |identity| identity.file.1);
    (inode % FRAME_FILE_LOCKS.len() as u64) as usize
}

/// Fail unless `metadata` is that of a regular file. Opening a FIFO waits for a writer,
/// maybe forever, and no frame can be read from other special files either, since
/// their size is not known.
fn check_is_regular_file(metadata: &std::fs::Metadata) -> std::io::Result<()> {
    match metadata.is_file() {
        true => Ok(()),
        false => Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "not a regular file",
        )),
    }
}

/// Open a file of a frame for reading, see [`check_is_regular_file`].
fn open_frame_file(path: &Path) -> std::io::Result<std::fs::File> {
    check_is_regular_file(&std::fs::metadata(path)?)?;
    std::fs::File::open(path)
}

/// Open the frame file at `path` for a change that keeps what else is in it, and
/// keep other threads from making one until the guard is dropped.
///
/// The file may be replaced while this waits for the lock. A change to the old
/// one would be lost, so then the new one is opened.
fn open_frame_file_for_change(
    path: &Path,
    options: &std::fs::OpenOptions,
) -> std::io::Result<(std::fs::File, MutexGuard<'static, ()>)> {
    for _ in 0..1000 {
        // It may not exist yet.
        if let Ok(metadata) = std::fs::metadata(path) {
            check_is_regular_file(&metadata)?;
        }
        let file = options.open(path)?;
        let guard = lock_recovering(&FRAME_FILE_WRITERS[frame_file_slot(&file)]);
        let id = |m: std::fs::Metadata| FileIdentity::of(&m).map(|identity| identity.file);
        let opened = id(file.metadata()?);
        if std::fs::metadata(path).is_ok_and(|metadata| id(metadata) == opened) {
            return Ok((file, guard));
        }
    }
    Err(std::io::Error::other("frame file keeps being replaced"))
}

/// Keep others from reading `file` while it is changed in place.
fn lock_frame_for_writing(file: &std::fs::File) -> RwLockWriteGuard<'static, ()> {
    FRAME_FILE_LOCKS[frame_file_slot(file)]
        .write()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Keep `file` from being changed in place by another thread.
fn lock_frame_for_reading(file: &std::fs::File) -> RwLockReadGuard<'static, ()> {
    FRAME_FILE_LOCKS[frame_file_slot(file)]
        .read()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Locks for sparse frame directories, chosen by path since replacing one takes two
/// renames. Whoever replaces or adds files writes; whoever reads files, reads. No
/// codec, filter or other callback may run meanwhile.
static SFRAME_LOCKS: [RwLock<()>; 64] = [const { RwLock::new(()) }; 64];

/// Locks for whole changes of sparse frames, from reading what else is in the index
/// file on. They are taken before [`SFRAME_LOCKS`].
static SFRAME_WRITERS: [Mutex<()>; 64] = [const { Mutex::new(()) }; 64];

/// Index of the locks of a sparse frame directory. It is the same for all paths to
/// it, also while the directory is being replaced and does not exist.
fn sframe_slot(dir: &Path) -> usize {
    use std::hash::{DefaultHasher, Hash, Hasher};
    let dir = resolve_sframe_dir(dir);
    let resolved = match (dir.parent(), dir.file_name()) {
        (Some(parent), Some(name)) => {
            let parent = match parent.as_os_str().is_empty() {
                true => Path::new("."),
                false => parent,
            };
            std::fs::canonicalize(parent).map(|parent| parent.join(name))
        }
        _ => std::fs::canonicalize(&dir),
    };
    let mut hasher = DefaultHasher::new();
    resolved.unwrap_or(dir).hash(&mut hasher);
    (hasher.finish() % SFRAME_LOCKS.len() as u64) as usize
}

/// Keep the files of a sparse frame from being changed by another thread.
fn lock_sframe_for_reading(slot: usize) -> RwLockReadGuard<'static, ()> {
    SFRAME_LOCKS[slot]
        .read()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Keep others from using the files of a sparse frame while they are changed.
fn lock_sframe_for_writing(slot: usize) -> RwLockWriteGuard<'static, ()> {
    SFRAME_LOCKS[slot]
        .write()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Whether `path` is a directory, even if it is just being replaced.
fn is_frame_dir(path: &Path) -> bool {
    let is_dir = || std::fs::metadata(path).map(|metadata| metadata.is_dir());
    // It may be replaced once more just after waiting for it.
    for _ in 0..SFRAME_DIR_TRIES {
        let found = is_dir().or_else(|_| {
            let _lock = lock_sframe_for_reading(sframe_slot(path));
            is_dir()
        });
        match found {
            Ok(is_dir) => return is_dir,
            Err(err) if wait_for_sframe_dir(path, &err) => {}
            Err(_) => return false,
        }
    }
    is_dir().unwrap_or(false)
}

/// How often [`is_frame_dir`] waits for a directory that is there again and then not.
const SFRAME_DIR_TRIES: usize = 10;

/// How long to wait for a sparse frame directory that another process is replacing.
const SFRAME_REPLACE_WAIT: Duration = Duration::from_millis(200);

/// Whether the directory at `path`, which gave `err`, is missing only because another
/// process is replacing it: then its old version is next to it. A crash can leave that
/// one there too.
fn is_sframe_being_replaced(path: &Path, err: &std::io::Error) -> bool {
    if err.kind() != std::io::ErrorKind::NotFound {
        return false;
    }
    let path = resolve_sframe_dir(path);
    let has_backup = |attempt| {
        #[cfg(test)]
        SFRAME_BACKUP_LOOKUPS.set(SFRAME_BACKUP_LOOKUPS.get() + 1);
        let backup = sframe_backup_path(&path, attempt);
        backup.join("chunks.b2frame").exists()
    };
    // Without the old version, the new one may have been put in place just now, and
    // even be replaced already.
    (0..SFRAME_BACKUP_LOOKUP_NAMES).any(has_backup) || path.exists() || has_backup(0)
}

/// How many names of old versions are looked for. Writers take the first free one, so
/// they only use another one if all of these are taken.
const SFRAME_BACKUP_LOOKUP_NAMES: u32 = 8;

/// Where the old version of the sparse frame directory `target` is kept while it is
/// being replaced. The names are the same in all processes, so that finding one takes
/// no listing of the directory around it, which may hold very many files.
fn sframe_backup_path(target: &Path, attempt: u32) -> PathBuf {
    target.with_file_name(hidden_name(target, "sframe", &format!("old.{attempt}")))
}

/// Wait a moment for a directory that [`is_sframe_being_replaced`]. Returns whether
/// there is something at `path` now. The caller must not hold any lock.
fn wait_for_sframe_dir(path: &Path, err: &std::io::Error) -> bool {
    if !is_sframe_being_replaced(path, err) {
        return false;
    }
    let start = Instant::now();
    while !path.exists() {
        if start.elapsed() > SFRAME_REPLACE_WAIT {
            return false;
        }
        std::thread::sleep(Duration::from_millis(1));
    }
    true
}

#[cfg(test)]
thread_local! {
    /// Counts how often this thread looked for the old version of a sparse frame.
    static SFRAME_BACKUP_LOOKUPS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// Makes all chunks look the same to [`chunk_fingerprint`] on this thread.
    static SAME_FINGERPRINTS: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// Acts like a file system that does not rename directories with open files.
    static REFUSE_LOCKED_MOVES: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// Called after each step of [`frame::publish_sframe_change`], and of replacing a
    /// sparse frame, on this thread.
    static AFTER_SFRAME_STEP: std::cell::RefCell<Option<Box<dyn FnMut(&str)>>> =
        const { std::cell::RefCell::new(None) };
    /// Called before this thread opens a chunk file of a sparse frame.
    static BEFORE_SFRAME_CHUNK: std::cell::RefCell<Option<Box<dyn FnMut()>>> =
        const { std::cell::RefCell::new(None) };
}

/// Wait until no other thread changes the sparse frame. Returns also how long another
/// process may be waited for after that.
fn lock_sframe_writers(slot: usize) -> (MutexGuard<'static, ()>, Duration) {
    let start = Instant::now();
    let guard = lock_recovering(&SFRAME_WRITERS[slot]);
    let left = SFRAME_LOCK_TIMEOUT.saturating_sub(start.elapsed());
    (guard, left.max(SFRAME_LOCK_MIN_TIMEOUT))
}

/// Tell a test that `step` of a change of a sparse frame is done.
fn after_sframe_step(step: &str) {
    #[cfg(test)]
    AFTER_SFRAME_STEP.with_borrow_mut(|hook| hook.as_mut().map(|hook| hook(step)));
    let _ = step;
}

/// Open a chunk file of a sparse frame, and return its length too. Another process may
/// have replaced the directory.
fn open_sframe_chunk(path: &Path) -> std::io::Result<(std::fs::File, u64)> {
    #[cfg(test)]
    BEFORE_SFRAME_CHUNK.with_borrow_mut(|hook| hook.as_mut().map(|hook| hook()));
    let metadata = std::fs::metadata(path)?;
    check_is_regular_file(&metadata)?;
    Ok((std::fs::File::open(path)?, metadata.len()))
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

/// Follow a symbolic link so that replacing its target keeps the link itself.
fn resolve_symlink(path: &Path) -> PathBuf {
    // A trailing slash would hide the link and make renaming it fail.
    let path = path.components().as_path();
    match std::fs::symlink_metadata(path) {
        Ok(metadata) if metadata.file_type().is_symlink() => {
            std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf())
        }
        _ => path.to_path_buf(),
    }
}

/// Follow symbolic links like [`resolve_symlink`], even if the directory at the end
/// does not exist because it is just being replaced.
fn resolve_sframe_dir(path: &Path) -> PathBuf {
    // A trailing slash would hide a link.
    let mut path = path.components().as_path().to_path_buf();
    for _ in 0..40 {
        let Ok(target) = std::fs::read_link(&path) else {
            break;
        };
        let target = target.components().as_path();
        path = path.with_file_name("").join(target);
    }
    path
}

/// Hidden name next to `target` for a file or directory that replaces it.
///
/// Long names are cut, since the suffix must still fit the usual limit of 255
/// bytes. Callers skip names that are taken, so cut names cannot clash.
fn staging_name(target: &Path, fallback: &str, kind: &str, attempt: u32) -> String {
    let pid = std::process::id();
    hidden_name(target, fallback, &format!("{kind}.{pid}.{attempt}"))
}

/// The start of the name of `target` as a hidden name with `suffix`.
fn hidden_name(target: &Path, fallback: &str, suffix: &str) -> String {
    let name = target
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or(fallback);
    let mut len = name.len().min(200);
    while !name.is_char_boundary(len) {
        len -= 1;
    }
    format!(".{}.{suffix}", &name[..len])
}

struct ContiguousFrameStagingFile {
    path: PathBuf,
    cleanup: bool,
}

impl ContiguousFrameStagingFile {
    /// Create a new staging file next to `target`, taking over the permissions
    /// of the file it is going to replace.
    fn create(target: &Path) -> std::io::Result<(Self, std::fs::File)> {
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
    fn publish(mut self, target: &Path) -> std::io::Result<Option<FileIdentity>> {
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
    special: Option<u8>,
    unknown_size: bool,
}

/// The chunks of a [`LazySchunk`].
#[derive(Clone, Debug)]
enum LazyChunks {
    /// All chunks were looked at when the frame was opened.
    Listed(Vec<LazyChunkRef>),
    /// The frame header says how large each chunk is, so that a stored chunk is only
    /// looked at when it is used.
    OnUse(Arc<LazyChunksOnUse>),
}

/// See [`LazyChunks::OnUse`].
#[derive(Debug)]
struct LazyChunksOnUse {
    /// As stored: relative to the data section, or chunk-file IDs, or special ones.
    offsets: Vec<u64>,
    /// Sorted offsets of the stored chunks of a contiguous frame, unless they are in
    /// this order anyway. A chunk has to end before the next one.
    sorted: Option<Vec<u64>>,
    /// Compressed size of the stored chunks whose header was checked, else 0.
    cbytes: Vec<AtomicU32>,
    /// Absolute start and end of the data section of a contiguous frame.
    data: Option<(u64, u64)>,
    /// Uncompressed size of all chunks but the last one.
    chunksize: usize,
    /// Uncompressed size of the last chunk.
    last_nbytes: usize,
    /// For [`LazySchunk::chunk_refs`].
    refs: OnceLock<Vec<LazyChunkRef>>,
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
    fn get(&self, idx: usize) -> Option<LazyChunkRef> {
        match self {
            Self::Listed(chunks) => chunks.get(idx).cloned(),
            Self::OnUse(chunks) => chunks.get(idx),
        }
    }
}

impl LazyChunksOnUse {
    fn get(&self, idx: usize) -> Option<LazyChunkRef> {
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
    fn check(
        &self,
        idx: usize,
        chunk: &mut LazyChunkRef,
        file: &mut std::fs::File,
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

const UNKNOWN_CHUNK_SIZE: &str =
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
/// Chunks that another handle of this process appends to the frame are not seen, and
/// neither are its changes of metalayers between such appends. After any other change
/// of the file or sparse directory, also of another frame in it, reading the stored
/// chunks gives an error; then open the frame again. The
/// same goes for appends that have to rewrite the frame, like the first one after
/// opening it, and on systems other than Unix for all appends.
///
/// Changes that other programs make in place may go unnoticed. If they replace the file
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
    path: PathBuf,
    frame_offset: u64,
    chunks: LazyChunks,
    /// Uncompressed size of all chunks, except for a last one that may be smaller, or 0.
    regular_nbytes: usize,
    sframe: bool,
    /// Index of the locks of a sparse frame.
    sframe_slot: usize,
    /// The index file that a sparse frame was read from.
    sframe_index: Option<FileIdentity>,
    version: FrameVersion,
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
        self.compressed_chunk_bytes_owned(nchunk)
            .map(|chunk| (chunk, false))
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
                                .and_then(|()| chunks.check(idx, &mut chunk, file)),
                            None => self
                                .open_chunk_file(&chunk)
                                .and_then(|mut file| chunks.check(idx, &mut chunk, &mut file)),
                        };
                    }
                    Some(chunk)
                })
                .collect()
        })
    }

    /// Look at the header of a chunk in `file`, unless that was done before.
    fn check_chunk(
        &self,
        idx: usize,
        chunk: &mut LazyChunkRef,
        file: &mut std::fs::File,
    ) -> Result<(), String> {
        match &self.chunks {
            LazyChunks::OnUse(chunks) if chunk.cbytes == 0 => chunks.check(idx, chunk, file),
            _ => Ok(()),
        }
    }

    /// Decompress a chunk by index, reading only that compressed chunk from the frame file.
    pub fn decompress_chunk(&self, nchunk: i64) -> Result<Vec<u8>, String> {
        self.decompress_chunk_with(nchunk, &mut self.lazy_dparams())
    }

    /// Decompress a chunk with `dparams` from [`Self::lazy_dparams`].
    fn decompress_chunk_with(&self, nchunk: i64, dparams: &mut DParams) -> Result<Vec<u8>, String> {
        let chunk = self.read_chunk_bytes(nchunk)?;
        self.set_lazy_dparams_for_chunk(dparams, nchunk, &chunk);
        compress::decompress_chunk_with_dparams(&chunk, dparams).map_err(str::to_string)
    }

    /// Return a compressed chunk by index, reading only that chunk from disk.
    pub fn compressed_chunk_bytes(&self, nchunk: i64) -> Result<Vec<u8>, String> {
        self.read_chunk_bytes(nchunk)
    }

    /// Read a compressed chunk into caller-owned storage, reusing its allocation.
    pub fn compressed_chunk_bytes_into<'a>(
        &self,
        nchunk: i64,
        chunk: &'a mut Vec<u8>,
    ) -> Result<&'a [u8], String> {
        self.read_chunk_bytes_into(nchunk, chunk)
    }

    /// Open a reusable frame file handle for sequential contiguous-frame reads.
    ///
    /// Sparse frames store each materialized chunk in a separate file, so they
    /// intentionally keep using per-chunk opens and return `None`.
    pub fn open_reusable_frame_file(&self) -> Result<Option<std::fs::File>, String> {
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
        frame_file: Option<&mut std::fs::File>,
    ) -> Result<&'a [u8], String> {
        self.read_chunk_bytes_into_with_file(nchunk, chunk, frame_file)
    }

    pub fn lazy_chunk(&self, nchunk: i64) -> Result<Vec<u8>, String> {
        self.read_lazy_chunk(nchunk)
    }

    /// Decompress one VL-block from a chunk in this file-backed super-chunk.
    pub fn decompress_vlblock(&self, nchunk: i64, nblock: usize) -> Result<Vec<u8>, String> {
        let chunk = self.read_chunk_bytes(nchunk)?;
        if !ChunkHeader::read(&chunk)
            .map_err(|err| err.to_string())?
            .vl_blocks()
        {
            return Err("Schunk does not contain VL-block chunks".into());
        }
        let mut dparams = self.lazy_dparams();
        self.set_lazy_dparams_for_chunk(&mut dparams, nchunk, &chunk);
        compress::decompress_vl_block_with_dparams(&chunk, nblock, &dparams).map_err(str::to_string)
    }

    /// Return decompressed bytes spanning the whole super-chunk.
    pub fn decompress_all(&self) -> Result<Vec<u8>, String> {
        let capacity = usize::try_from(self.nbytes).map_err(|_| "Invalid schunk nbytes")?;
        let mut out = output_with_capacity(capacity)?;
        let mut dparams = self.lazy_dparams();
        for idx in 0..self.chunks.len() {
            out.extend(self.decompress_chunk_with(idx as i64, &mut dparams)?);
        }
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
        let end = checked_slice_end(start, len, self.nbytes).map_err(str::to_string)?;
        if len == 0 {
            return Ok(Vec::new());
        }

        let mut out = output_with_capacity(len)?;
        let mut dparams = self.lazy_dparams();
        let is_masked = dparams.block_maskout.is_some();
        let (first, mut chunk_start) = self.chunk_before(start);
        for idx in first..self.chunks.len() {
            let chunk_ref = self.chunks.get(idx).ok_or("Chunk index out of range")?;
            if chunk_ref.unknown_size {
                // Where the following chunks start is unknown too.
                return Err(UNKNOWN_CHUNK_SIZE.into());
            }
            let chunk_end = chunk_start
                .checked_add(chunk_ref.nbytes)
                .ok_or_else(|| "Slice offset overflow".to_string())?;
            if chunk_end > start && chunk_start < end {
                let local_start = start.saturating_sub(chunk_start);
                let local_end = end.min(chunk_end) - chunk_start;
                let chunk = self.read_chunk_bytes(idx as i64)?;
                self.set_lazy_dparams_for_chunk(&mut dparams, idx as i64, &chunk);
                let chunk = if is_masked {
                    // By the user, for whom masked blocks are zeros.
                    compress::decompress_chunk_with_dparams(&chunk, &dparams)?.into()
                } else {
                    dparams.block_maskout = blocks_outside(&chunk, local_start..local_end);
                    compress::decompress_unmasked_blocks(&chunk, &dparams)?
                };
                if chunk.len() != chunk_ref.nbytes {
                    return Err("Lazy chunk uncompressed size mismatch".into());
                }
                out.extend_from_slice(chunk.get(local_start..local_end)?);
            }
            if chunk_end >= end {
                break;
            }
            chunk_start = chunk_end;
        }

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
        let items = SparseItems::new(coords, self.cparams.typesize)?;
        let (skipped, skipped_nbytes) =
            self.chunk_before(items.items.first().map_or(0, |&(pos, _)| pos));
        // The skipped chunks have no items, so they can count as a single one.
        let sizes = (skipped..self.chunks.len()).map(|idx| {
            let chunk_ref = self.chunks.get(idx).ok_or("Chunk index out of range")?;
            if chunk_ref.unknown_size {
                return Err(UNKNOWN_CHUNK_SIZE.to_string());
            }
            Ok(chunk_ref.nbytes)
        });
        let located = items.chunks_of_sizes(std::iter::once(Ok(skipped_nbytes)).chain(sizes))?;
        let nbytes = items.nbytes()?;
        let mut out = output_with_capacity(nbytes)?;
        out.resize(nbytes, 0);
        let mut dparams = self.lazy_dparams();
        let is_masked = dparams.block_maskout.is_some();
        for chunk in located {
            let idx = (chunk.idx - 1 + skipped) as i64;
            let compressed = self.read_chunk_bytes(idx)?;
            self.set_lazy_dparams_for_chunk(&mut dparams, idx, &compressed);
            let data = if is_masked {
                compress::decompress_chunk_with_dparams(&compressed, &dparams)?.into()
            } else {
                dparams.block_maskout = items.maskout(&chunk, &compressed);
                compress::decompress_unmasked_blocks(&compressed, &dparams)?
            };
            items.place(&chunk, &items.copy(&chunk, &data)?, &mut out);
        }
        Ok(out)
    }

    /// Return the chunk index range touched by a byte slice without loading chunk payloads.
    pub fn chunk_range_for_byte_slice(
        &self,
        start: usize,
        len: usize,
    ) -> Result<std::ops::Range<usize>, String> {
        let end = checked_slice_end(start, len, self.nbytes).map_err(str::to_string)?;
        if len == 0 {
            let mut offset = 0usize;
            for idx in 0..self.chunks.len() {
                let chunk_ref = self.chunks.get(idx).ok_or("Chunk index out of range")?;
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
            return Ok(self.chunks.len()..self.chunks.len());
        }

        let mut first = None;
        let mut last = None;
        let (skipped, mut chunk_start) = self.chunk_before(start);
        for idx in skipped..self.chunks.len() {
            let chunk_ref = self.chunks.get(idx).ok_or("Chunk index out of range")?;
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

        Ok(first.unwrap_or(self.chunks.len())..last.unwrap_or(self.chunks.len()))
    }

    /// Open the file that holds a chunk, provided that the frame is still the one
    /// that was opened. The file stays as it is even if the frame is replaced then.
    fn open_chunk_file(&self, chunk_ref: &LazyChunkRef) -> Result<std::fs::File, String> {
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
        file.map(|(file, _)| file)
            .map_err(|e| format!("Failed to open sparse frame chunk: {e}"))
    }

    fn check_frame_file(&self, file: &std::fs::File) -> Result<(), String> {
        let metadata = file
            .metadata()
            .map_err(|e| format!("Failed to stat frame file: {e}"))?;
        self.version.check(&metadata)
    }

    fn read_chunk_bytes(&self, nchunk: i64) -> Result<Vec<u8>, String> {
        let mut chunk = Vec::new();
        self.read_chunk_bytes_into(nchunk, &mut chunk)?;
        Ok(chunk)
    }

    fn read_chunk_bytes_into<'a>(
        &self,
        nchunk: i64,
        chunk: &'a mut Vec<u8>,
    ) -> Result<&'a [u8], String> {
        self.read_chunk_bytes_into_with_file(nchunk, chunk, None)
    }

    fn read_chunk_bytes_into_with_file<'a>(
        &self,
        nchunk: i64,
        chunk: &'a mut Vec<u8>,
        frame_file: Option<&mut std::fs::File>,
    ) -> Result<&'a [u8], String> {
        if nchunk < 0 {
            return Err("Chunk index out of range".into());
        }
        let mut chunk_ref = self
            .chunks
            .get(nchunk as usize)
            .ok_or_else(|| "Chunk index out of range".to_string())?;
        if chunk_ref.unknown_size {
            return Err(UNKNOWN_CHUNK_SIZE.into());
        }
        if let Some(special) = chunk_ref.special {
            let cparams = self.special_chunk_cparams();
            *chunk = synthetic_special_chunk_for_params(special, chunk_ref.nbytes, &cparams)?;
            return Ok(chunk);
        }
        use std::io::{Read, Seek, SeekFrom};
        if self.sframe {
            let mut file = self.open_chunk_file(&chunk_ref)?;
            self.check_chunk(nchunk as usize, &mut chunk_ref, &mut file)?;
            file.rewind()
                .map_err(|e| format!("Failed to read sparse frame chunk: {e}"))?;
            chunk.resize(chunk_ref.cbytes, 0);
            file.read_exact(chunk.as_mut_slice())
                .map_err(|e| format!("Failed to read sparse frame chunk: {e}"))?;
            compress::validate_chunk(&chunk).map_err(|err| format!("Invalid frame: {err}"))?;
            return Ok(chunk);
        }
        let mut owned_file;
        let file = if let Some(file) = frame_file {
            self.check_frame_file(file)?;
            file
        } else {
            owned_file = self.open_chunk_file(&chunk_ref)?;
            &mut owned_file
        };
        self.check_chunk(nchunk as usize, &mut chunk_ref, file)?;
        file.seek(SeekFrom::Start(chunk_ref.offset))
            .map_err(|e| format!("Failed to seek to chunk: {e}"))?;
        chunk.resize(chunk_ref.cbytes, 0);
        file.read_exact(chunk.as_mut_slice())
            .map_err(|e| format!("Failed to read chunk: {e}"))?;
        compress::validate_chunk(&chunk).map_err(|err| format!("Invalid frame: {err}"))?;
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
        let mut chunk_ref = self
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

        let mut file = self.open_chunk_file(&chunk_ref)?;
        self.check_chunk(nchunk as usize, &mut chunk_ref, &mut file)?;
        let chunk_offset = if self.sframe { 0 } else { chunk_ref.offset };
        let mut header_buf = vec![0u8; chunk_ref.cbytes.min(BLOSC_EXTENDED_HEADER_LENGTH)];
        read_lazy_exact_at(
            &mut file,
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
            read_lazy_exact_at(
                &mut file,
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
            read_lazy_exact_at(
                &mut file,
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
            read_lazy_exact_at(
                &mut file,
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
                read_lazy_exact_at(
                    &mut file,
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
                    read_lazy_exact_at(
                        &mut file,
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
                header.cbytes as usize,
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
    fn lazy_dparams(&self) -> DParams {
        let mut dparams = self.dparams.clone();
        dparams.b2nd_metalayer = self.lazy_b2nd_metalayer();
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

fn read_declared_frame_from_file(path: &Path, offset: u64) -> Result<Vec<u8>, String> {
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
fn declared_frame_len(file: &mut std::fs::File, offset: u64) -> std::io::Result<u64> {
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

/// Take `cost` bytes out of the budget for expanded data while opening a frame.
fn charge_open_expansion(left: &mut usize, cost: usize) -> Result<(), String> {
    *left = left
        .checked_sub(cost)
        .ok_or_else(|| "Frame expands to too much memory".to_string())?;
    Ok(())
}

/// Take a further use of a chunk that is stored once out of the budget of a lazy
/// reader. It is read from the file every time, which may cost much more than its
/// uncompressed size suggests. Constant arrays share small chunks, and hardly count.
fn charge_shared_lazy_chunk(left: &mut usize, chunk: &LazyChunkRef) -> Result<(), String> {
    charge_open_expansion(left, chunk.cbytes.saturating_sub(chunk.nbytes))
}

fn copy_fallible(src: &[u8]) -> Result<Vec<u8>, String> {
    let mut copy = Vec::new();
    copy.try_reserve_exact(src.len())
        .map_err(|_| "Failed to allocate frame chunk".to_string())?;
    copy.extend_from_slice(src);
    Ok(copy)
}

fn output_with_capacity(len: usize) -> Result<Vec<u8>, &'static str> {
    let mut out = Vec::new();
    out.try_reserve_exact(len)
        .map_err(|_| "Output allocation failed")?;
    Ok(out)
}

fn resize_zeroed_fallible(buf: &mut Vec<u8>, len: usize, what: &str) -> Result<(), String> {
    if len > buf.len() {
        buf.try_reserve_exact(len - buf.len())
            .map_err(|_| format!("Failed to allocate {what} buffer"))?;
    }
    buf.resize(len, 0);
    Ok(())
}

fn read_lazy_exact_at(
    file: &mut std::fs::File,
    offset: u64,
    buf: &mut [u8],
    context: &str,
) -> Result<(), String> {
    file.seek(SeekFrom::Start(offset))
        .map_err(|e| format!("{context}: seek failed: {e}"))?;
    file.read_exact(buf)
        .map_err(|e| format!("{context}: read failed: {e}"))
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

fn lazy_compressed_block_csizes(bstarts: &[u8], chunk_cbytes: usize) -> Result<Vec<i32>, String> {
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
        if start > chunk_cbytes {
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
            .unwrap_or(chunk_cbytes);
        if end < start {
            return Err("Invalid frame: invalid block start order".into());
        }
        csizes[idx] = i32::try_from(end - start)
            .map_err(|_| "Invalid frame: block compressed size too large".to_string())?;
    }
    Ok(csizes)
}

fn synthetic_special_chunk_for_params(
    special_type: u8,
    nbytes: usize,
    cparams: &CParams,
) -> Result<Vec<u8>, String> {
    if nbytes > i32::MAX as usize {
        return Err("Invalid frame: special chunk is too large".to_string());
    }
    let normalized_cparams = compress::normalized_cparams(cparams);
    let typesize = normalized_cparams.typesize as usize;
    if cparams.typesize <= 0 || cparams.blocksize < 0 {
        return Err("Invalid frame: invalid special chunk parameters".to_string());
    }
    if special_type == BLOSC2_SPECIAL_NAN && !nbytes.is_multiple_of(typesize) {
        return Err("Invalid frame: special chunk size is not a multiple of typesize".to_string());
    }
    let blocksize = compress::checked_blocksize(cparams, nbytes as i32)?;
    let mut chunk = vec![0u8; BLOSC_EXTENDED_HEADER_LENGTH];
    let header = ChunkHeader {
        version: BLOSC2_VERSION_FORMAT_STABLE,
        versionlz: BLOSC_BLOSCLZ_VERSION_FORMAT,
        flags: BLOSC_DOSHUFFLE | BLOSC_DOBITSHUFFLE,
        typesize: chunk_header_typesize(normalized_cparams.typesize),
        nbytes: nbytes as i32,
        blocksize,
        cbytes: BLOSC_EXTENDED_HEADER_LENGTH as i32,
        blosc2_flags: special_type << 4,
        ..Default::default()
    };
    header
        .try_write(&mut chunk)
        .map_err(|_| "Invalid frame: cannot build special chunk".to_string())?;
    Ok(chunk)
}

fn validate_compressed_chunk_for_schunk(
    schunk: &Schunk,
    chunk: &[u8],
    replacing: Option<usize>,
) -> Result<usize, &'static str> {
    let cbytes = validate_compressed_chunk_bytes(chunk)?;
    let chunk = &chunk[..cbytes];
    let header = ChunkHeader::read(chunk)?;
    let new_vl = header.vl_blocks();
    if schunk.known_layout().is_some() {
        return match new_vl == schunk.vlblocks {
            true => Ok(cbytes),
            false => Err("Cannot mix regular and VL-block chunks"),
        };
    }
    let active_chunks = schunk.active_chunks();
    let existing_vl = active_chunks
        .iter()
        .enumerate()
        .filter(|(idx, _)| Some(*idx) != replacing)
        .try_fold(None, |seen, (_, stored)| {
            let stored_vl = ChunkHeader::read(stored)?.vl_blocks();
            match seen {
                Some(prev) if prev != stored_vl => Err("Cannot mix regular and VL-block chunks"),
                Some(prev) => Ok(Some(prev)),
                None => Ok(Some(stored_vl)),
            }
        })?;

    if existing_vl.is_some_and(|existing_vl| existing_vl != new_vl) {
        return Err("Cannot mix regular and VL-block chunks");
    }
    Ok(cbytes)
}

fn validate_compressed_chunk_bytes(chunk: &[u8]) -> Result<usize, &'static str> {
    let (_, cbytes, _) = compress::chunk_sizes(chunk)?;
    if cbytes > chunk.len() {
        return Err("Chunk truncated");
    }
    compress::validate_chunk(&chunk[..cbytes])?;
    Ok(cbytes)
}

fn validate_attached_frame_append(check: AttachedFrameAppendCheck) -> Result<(), &'static str> {
    if check.old_chunksize > 0
        && check.new_nbytes < check.old_chunksize
        && check.old_last_nbytes < check.old_chunksize
        && check.old_nbytes < check.old_chunksize as i64
    {
        return Err("Cannot append two short chunks to frame");
    }
    Ok(())
}

fn schunk_cparams_raw_copy_compatible(src: &CParams, dst: &CParams) -> bool {
    src.compcode == dst.compcode
        && src.clevel == dst.clevel
        && src.typesize == dst.typesize
        && src.blocksize == dst.blocksize
        && src.use_dict == dst.use_dict
        && src.filters == dst.filters
        && src.filters_meta == dst.filters_meta
        && src.prefilter.is_none()
}

fn schunk_b2nd_metalayer(schunk: &Schunk) -> Option<Vec<u8>> {
    schunk
        .metalayer("b2nd")
        .map(<[u8]>::to_vec)
        .or_else(|| schunk.cparams.b2nd_metalayer.clone())
        .or_else(|| schunk.dparams.b2nd_metalayer.clone())
}

fn schunk_has_b2nd_slice_dispatch_metalayer(schunk: &Schunk) -> bool {
    schunk.metalayer("b2nd").is_some() || schunk.metalayer("caterva").is_some()
}

impl Schunk {
    /// Create a new empty super-chunk.
    pub fn new(cparams: CParams, dparams: DParams) -> Self {
        Schunk {
            cparams,
            dparams,
            chunks: Vec::new(),
            chunksize: 0,
            nbytes: 0,
            cbytes: 0,
            metalayers: Vec::new(),
            vlmetalayers: Vec::new(),
            vlmetalayer_encoded: Vec::new(),
            storage: FrameStorage::Contiguous,
            frame_offsets: None,
            attached_frame_len: None,
            attached_frame: None,
            view_parent_frame: None,
            borrowed_frame: None,
            variable_chunks: false,
            vlblocks: false,
            shared_chunks: Mutex::new(None),
            layout_changes: 0,
            counted_chunks: 0,
            regular_nbytes: 0,
            attached_file: None,
            append_state: None,
        }
    }

    /// Copy this schunk so that both keep using the same chunks.
    pub(crate) fn clone_with_shared_chunks(&self) -> Result<Self, &'static str> {
        self.publish_direct_edits(None, false);
        let mut handle = lock_recovering(&self.shared_chunks)
            .get_or_insert_with(|| {
                let table = Arc::new(self.chunks.iter().cloned().map(Arc::new).collect());
                SharedChunksHandle {
                    backing: Arc::new(SharedBacking {
                        state: Mutex::new(SharedChunks {
                            table: Arc::clone(&table),
                            outdated: false,
                            next_ticket: 0,
                            current_ticket: 0,
                        }),
                        writer_done: Condvar::new(),
                    }),
                    base: table,
                    is_view: false,
                    edited: false,
                }
            })
            .clone();
        let table = handle.current_table()?;
        let mut cloned = self.detached_with_chunks(chunks_from_table(&table));
        if handle.edited || !Arc::ptr_eq(&table, &handle.base) {
            let _ = cloned.recompute_metadata_from_current_chunks();
        }
        handle.base = table;
        handle.is_view = true;
        handle.edited = false;
        cloned.shared_chunks = Mutex::new(Some(handle));
        Ok(cloned)
    }

    fn shared_chunks_handle(&self) -> Option<SharedChunksHandle> {
        lock_recovering(&self.shared_chunks).clone()
    }

    /// Fail if this is a view of an array whose chunk layout changed since.
    pub(crate) fn check_not_outdated(&self) -> Result<(), &'static str> {
        match self.shared_chunks_handle() {
            Some(handle) => handle.current_table().map(|_| ()),
            None => Ok(()),
        }
    }

    fn has_shared_chunks(&self) -> bool {
        lock_recovering(&self.shared_chunks).is_some()
    }

    /// Share direct edits of the public chunk vector with the siblings. Finding
    /// them takes a comparison, of just chunk `only` if that is given.
    ///
    /// A chunk that a sibling changed as well keeps the version of the sibling.
    /// Added or removed chunks are not looked at while a sibling is writing;
    /// `is_writer` tells that this schunk itself holds the [`WriterClaim`].
    fn publish_direct_edits(&self, only: Option<usize>, is_writer: bool) {
        while let Some(seen) = self.shared_chunks_handle() {
            let same_len = self.chunks.len() == seen.base.len();
            let range = match only {
                _ if !same_len => 0..0,
                Some(idx) if idx < self.chunks.len() => idx..idx + 1,
                Some(_) => 0..0,
                None => 0..self.chunks.len(),
            };
            #[cfg(test)]
            COMPARED_CHUNKS.set(COMPARED_CHUNKS.get() + range.len());
            let edited: Vec<_> = range
                .filter(|&idx| *seen.base[idx] != self.chunks[idx])
                .map(|idx| (idx, Arc::new(self.chunks[idx].clone())))
                .collect();
            if same_len && edited.is_empty() {
                return;
            }

            let mut own = lock_recovering(&self.shared_chunks);
            let Some(handle) = own.as_mut() else {
                return;
            };
            if !Arc::ptr_eq(&handle.base, &seen.base) {
                // Another thread was faster.
                continue;
            }
            // Else `make_mut` below would copy the table.
            drop(seen);
            let mut shared = lock_recovering(&handle.backing.state);
            if shared.outdated {
                return;
            }
            if !same_len {
                if (shared.is_being_written() && !is_writer) || self.is_view_of_attached_frame() {
                    return;
                }
                // As if the chunks were added or removed by a method, unless
                // that would lose chunks written by a sibling.
                let current = shared.table.iter().zip(handle.base.iter());
                if current.into_iter().all(|(a, b)| Arc::ptr_eq(a, b)) {
                    shared.outdated = !handle.is_view;
                    drop(shared);
                    *own = None;
                }
                return;
            }
            for (idx, chunk) in edited {
                if Arc::ptr_eq(&shared.table[idx], &handle.base[idx]) {
                    Arc::make_mut(&mut shared.table)[idx] = Arc::clone(&chunk);
                    Arc::make_mut(&mut handle.base)[idx] = chunk;
                    handle.edited = true;
                }
            }
            return;
        }
    }

    /// Current shared chunks, or `None` when nothing is shared. Direct edits of
    /// chunk `only` are looked for like in [`Self::publish_direct_edits`].
    fn shared_table(&self, only: Option<usize>) -> Result<Option<SharedTable>, &'static str> {
        self.stop_sharing_if_alone();
        // A comparison of all chunks would cost more than most reads.
        self.publish_direct_edits(only.or(Some(usize::MAX)), false);
        self.shared_chunks_handle()
            .map(|handle| {
                Ok(SharedTable {
                    table: handle.current_table()?,
                    base: handle.base,
                })
            })
            .transpose()
    }

    /// Whether no other schunk or thread uses the shared chunks, and they are the ones
    /// in [`Self::chunks`]. New users copy the handle under the lock of `own`.
    fn is_sole_user(own: &mut Option<SharedChunksHandle>) -> bool {
        own.as_mut().is_some_and(|handle| {
            // Also sees all that a view wrote before it was dropped.
            let Some(backing) = Arc::get_mut(&mut handle.backing) else {
                return false;
            };
            let shared = backing.state.get_mut();
            let shared = shared.unwrap_or_else(|poisoned| poisoned.into_inner());
            !handle.edited && !shared.outdated && Arc::ptr_eq(&shared.table, &handle.base)
        })
    }

    /// Drop the shared chunks after the last view is gone. Direct edits from before
    /// that are looked for once more, and keep them until the next change.
    fn stop_sharing_if_alone(&self) {
        if !Self::is_sole_user(&mut lock_recovering(&self.shared_chunks)) {
            return;
        }
        self.publish_direct_edits(None, false);
        let mut own = lock_recovering(&self.shared_chunks);
        if Self::is_sole_user(&mut own) {
            *own = None;
        }
    }

    /// Check that the chunks still have the layout they had when this schunk
    /// became a view.
    pub(crate) fn sync_shared_chunks(&self) -> Result<(), &'static str> {
        self.shared_table(None).map(|_| ())
    }

    /// Bring the public chunk vector up to date with the shared chunks. If there
    /// are any, the caller must hold the [`WriterClaim`].
    fn sync_active_chunks_for_mutation(&mut self) -> Result<(), &'static str> {
        if !self.has_shared_chunks() {
            return Ok(());
        }
        self.publish_direct_edits(None, true);
        let Some(mut handle) = self.shared_chunks_handle() else {
            return self.recompute_metadata_from_current_chunks();
        };
        let table = handle.current_table()?;
        let mut changed = std::mem::take(&mut handle.edited);
        if self.chunks.len() != table.len() {
            self.chunks = chunks_from_table(&table);
            changed = true;
        } else {
            for (idx, chunk) in table.iter().enumerate() {
                if !Arc::ptr_eq(chunk, &handle.base[idx]) {
                    self.chunks[idx] = chunk.to_vec();
                    changed = true;
                }
            }
        }
        handle.base = table;
        self.shared_chunks = Mutex::new(Some(handle));
        if changed {
            self.recompute_metadata_from_current_chunks()?;
        }
        Ok(())
    }

    /// Start a change that siblings must not see before it is complete.
    ///
    /// Waits until no sibling is writing, loads the current shared chunks and
    /// detaches this schunk from the backing, so that the change works on private
    /// chunks without any lock. It ends with [`Self::publish_chunks`] or
    /// [`Self::reattach_chunks`], which must follow all writes to the frame.
    pub(crate) fn detach_chunks(&mut self) -> Result<Option<DetachedChunks>, &'static str> {
        // Without siblings there is nothing to share any more.
        let backing = lock_recovering(&self.shared_chunks)
            .as_ref()
            .filter(|handle| Arc::strong_count(&handle.backing) > 1)
            .map(|handle| Arc::clone(&handle.backing));
        let claim = backing.map(WriterClaim::new).transpose()?;
        self.sync_active_chunks_for_mutation()?;
        let handle = lock_recovering(&self.shared_chunks).take();
        Ok(handle.zip(claim).map(|(handle, claim)| DetachedChunks {
            handle,
            layout_changes: self.layout_changes,
            _claim: claim,
        }))
    }

    /// End a change started by [`Self::detach_chunks`] without publishing it.
    /// The chunks must be the same as before the change.
    pub(crate) fn reattach_chunks(&mut self, detached: Option<DetachedChunks>) {
        if let Some(detached) = detached {
            self.shared_chunks = Mutex::new(Some(detached.handle));
        }
    }

    /// End a change started by [`Self::detach_chunks`] and publish its chunks.
    ///
    /// After adding, removing or reordering chunks nothing is shared any more. A
    /// view becomes an array of its own; the views of any other array are outdated.
    pub(crate) fn publish_chunks(&mut self, detached: Option<DetachedChunks>) {
        let Some(mut detached) = detached else {
            return;
        };
        let handle = &mut detached.handle;
        if self.layout_changes != detached.layout_changes || self.chunks.len() != handle.base.len()
        {
            if !handle.is_view {
                lock_recovering(&handle.backing.state).outdated = true;
            }
            return;
        }
        let changed: Vec<_> = self
            .chunks
            .iter()
            .zip(handle.base.iter())
            .enumerate()
            .filter(|(_, (chunk, base))| ***base != **chunk)
            .map(|(idx, (chunk, _))| (idx, Arc::new(chunk.clone())))
            .collect();
        if !changed.is_empty() {
            let mut shared = lock_recovering(&handle.backing.state);
            // Other chunks may have got direct edits of a sibling meanwhile.
            let table = Arc::make_mut(&mut shared.table);
            let base = Arc::make_mut(&mut handle.base);
            for (idx, chunk) in changed {
                table[idx] = Arc::clone(&chunk);
                base[idx] = chunk;
            }
            // One table again, so that sharing can stop after the last view is gone.
            let mut pairs = table.iter().zip(base.iter());
            if pairs.all(|(current, base)| Arc::ptr_eq(current, base)) {
                handle.base = Arc::clone(&shared.table);
            }
        }
        self.reattach_chunks(Some(detached));
    }

    /// Run a chunk or frame mutation of a schunk with shared chunks.
    ///
    /// `mutation` must leave the chunks alone when it fails, which holds for
    /// everything that ends in one of the `commit_*` functions.
    fn mutate_shared<T>(
        &mut self,
        mutation: impl FnOnce(&mut Self) -> Result<T, &'static str>,
    ) -> Result<T, &'static str> {
        let detached = self.detach_chunks()?;
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| mutation(self)));
        match result {
            Ok(Ok(value)) => {
                self.publish_chunks(detached);
                Ok(value)
            }
            Ok(Err(err)) => {
                self.reattach_chunks(detached);
                Err(err)
            }
            Err(panic) => {
                self.reattach_chunks(detached);
                std::panic::resume_unwind(panic)
            }
        }
    }

    /// The chunks as they are now, for reading without a lock: a postfilter or
    /// another thread may use the same backing. They include all direct edits, but
    /// siblings only get those of chunk `only` and of the chunks that are read.
    pub(crate) fn chunk_snapshot(
        &self,
        only: Option<usize>,
    ) -> Result<ChunkSnapshot<'_>, &'static str> {
        Ok(ChunkSnapshot {
            schunk: self,
            shared: self.shared_table(only)?,
        })
    }

    /// Current chunks, copied only if they are not simply `self.chunks`.
    fn active_chunks(&self) -> Cow<'_, [Vec<u8>]> {
        self.publish_direct_edits(None, false);
        if let Some(handle) = self.shared_chunks_handle() {
            let table = Arc::clone(&lock_recovering(&handle.backing.state).table);
            return Cow::Owned(chunks_from_table(&table));
        }
        Cow::Borrowed(&self.chunks)
    }

    fn active_chunks_snapshot(&self) -> Vec<Vec<u8>> {
        self.active_chunks().into_owned()
    }

    fn active_chunks_len(&self) -> usize {
        // Only the length matters, so no chunk has to be compared.
        self.publish_direct_edits(Some(usize::MAX), false);
        self.shared_chunks_handle()
            .map_or(self.chunks.len(), |handle| handle.base.len())
    }

    /// Number of chunks.
    pub fn nchunks(&self) -> i64 {
        self.active_chunks_len() as i64
    }

    /// C-name-style accessor returning compression parameters by value.
    pub fn get_cparams(&self) -> CParams {
        let mut cparams = self.cparams.clone();
        cparams.schunk = self as *const Self as usize;
        cparams
    }

    /// C-name-style accessor returning decompression parameters by value.
    pub fn get_dparams(&self) -> DParams {
        let mut dparams = self.dparams.clone();
        dparams.schunk = self as *const Self as usize;
        dparams
    }

    /// Compress and append a data buffer as a new chunk.
    /// Returns the resulting number of chunks, matching the C API.
    pub fn append_buffer(&mut self, data: &[u8]) -> Result<i64, &'static str> {
        if self.has_shared_chunks() {
            return self.mutate_shared(|schunk| schunk.append_buffer(data));
        }
        self.sync_active_chunks_for_mutation()?;
        self.append_buffer_with(data, &mut self.chunk_writer())
    }

    /// [`Self::append_buffer`] with the [`Self::chunk_writer`] of a schunk that shares
    /// no chunks.
    pub(crate) fn append_buffer_with(
        &mut self,
        data: &[u8],
        writer: &mut ChunkWriter,
    ) -> Result<i64, &'static str> {
        if self.vlblocks {
            return Err("Cannot mix regular and VL-block chunks");
        }
        let chunk = writer.compress(self.active_chunks_len(), data)?;
        self.nbytes
            .checked_add(data.len() as i64)
            .ok_or("Schunk nbytes overflow")?;
        self.cbytes
            .checked_add(chunk.len() as i64)
            .ok_or("Schunk cbytes overflow")?;

        if self.can_append_memory_chunk_fast() {
            self.append_memory_chunk_fast(chunk)?;
            return Ok(self.active_chunks_len() as i64);
        }

        self.append_chunk_staged(chunk)
    }

    /// Append a checked chunk, to the attached frame as well if there is one.
    fn append_chunk_staged(&mut self, chunk: Vec<u8>) -> Result<i64, &'static str> {
        let mut new = vec![chunk];
        if self.append_in_place(&mut new, None)? {
            return Ok(self.active_chunks_len() as i64);
        }
        let chunk = new.pop().ok_or("Chunk index out of range")?;
        let persistent_offsets =
            self.persistent_offsets_after_insert(self.active_chunks_len(), &chunk);
        let force_variable_chunksize = self.append_forces_variable_chunksize(&chunk)?;
        let attached_append_check = self.attached_frame_append_check(&chunk)?;
        let mut chunks = self.active_chunks_snapshot();
        chunks.push(chunk);
        self.commit_chunk_state_with_offsets_forced_variable_and_append_check(
            chunks,
            None,
            persistent_offsets,
            force_variable_chunksize,
            attached_append_check,
        )?;
        self.remember_for_append();

        Ok(self.active_chunks_len() as i64)
    }

    /// Whether a chunk can be pushed without staging a copy of all chunks. The
    /// totals and flags have to describe `chunks`, which callers can edit.
    fn can_append_memory_chunk_fast(&self) -> bool {
        self.borrowed_frame.is_none()
            && !self.has_shared_chunks()
            && self.view_parent_frame.is_none()
            && self.attached_frame.is_none()
            && self.frame_offsets.is_none()
            && self.counted_chunks == self.chunks.len()
            && match self.chunks.last() {
                None => self.nbytes == 0 && self.cbytes == 0,
                Some(last) => {
                    self.cbytes > 0
                        && ChunkHeader::read(last)
                            .is_ok_and(|header| header.vl_blocks() == self.vlblocks)
                }
            }
    }

    fn append_memory_chunk_fast(&mut self, chunk: Vec<u8>) -> Result<(), &'static str> {
        let vlblocks = ChunkHeader::read(&chunk)?.vl_blocks();
        if !self.chunks.is_empty() && vlblocks != self.vlblocks {
            return Err("Cannot mix regular and VL-block chunks");
        }

        let (chunk_nbytes, chunk_cbytes, _) = compress::chunk_sizes(&chunk)?;
        let mut force_variable_chunksize = false;
        let mut regular_nbytes = chunk_nbytes;
        if let Some(last) = self.chunks.last() {
            let (last_nbytes, _, _) = compress::chunk_sizes(last)?;
            force_variable_chunksize = self.chunksize != 0
                && (last_nbytes < self.chunksize || chunk_nbytes > self.chunksize);
            let is_regular = (self.chunks.len() == 1 || last_nbytes == self.regular_nbytes)
                && chunk_nbytes <= last_nbytes;
            regular_nbytes = if is_regular { last_nbytes } else { 0 };
        }

        let nbytes = self
            .nbytes
            .checked_add(chunk_nbytes as i64)
            .ok_or("Schunk nbytes overflow")?;
        let cbytes = self
            .cbytes
            .checked_add(chunk_cbytes as i64)
            .ok_or("Schunk cbytes overflow")?;
        self.nbytes = nbytes;
        self.cbytes = cbytes;
        self.layout_changes += 1;
        self.attached_frame_len = None;
        self.chunks.push(chunk);
        self.counted_chunks = self.chunks.len();
        self.regular_nbytes = if vlblocks { 0 } else { regular_nbytes };

        self.vlblocks = vlblocks;
        if vlblocks {
            self.chunksize = 0;
            self.variable_chunks = true;
        } else if self.chunks.len() == 1 {
            self.chunksize = chunk_nbytes;
            self.variable_chunks = self.chunksize == 0;
        } else if force_variable_chunksize {
            self.chunksize = 0;
            self.variable_chunks = true;
        }

        Ok(())
    }

    /// Append an already-compressed chunk.
    ///
    /// The chunk is stored byte-for-byte after validating its Blosc header and
    /// regular/VL-block consistency with the existing super-chunk.
    pub fn append_chunk(&mut self, chunk: &[u8]) -> Result<i64, &'static str> {
        if self.has_shared_chunks() {
            return self.mutate_shared(|schunk| schunk.append_chunk(chunk));
        }
        if self.can_append_memory_chunk_fast() {
            let cbytes = validate_compressed_chunk_bytes(chunk)?;
            self.append_memory_chunk_fast(chunk[..cbytes].to_vec())?;
            return Ok(self.active_chunks_len() as i64);
        }
        let cbytes = validate_compressed_chunk_for_schunk(self, chunk, None)?;
        self.append_chunk_staged(chunk[..cbytes].to_vec())
    }

    /// Append an already-compressed chunk, transferring ownership of the
    /// supplied allocation after validation.
    pub fn append_compressed_chunk_owned(
        &mut self,
        mut chunk: Vec<u8>,
    ) -> Result<i64, &'static str> {
        if self.has_shared_chunks() {
            return self.append_chunk(&chunk);
        }
        if self.can_append_memory_chunk_fast() {
            let cbytes = validate_compressed_chunk_bytes(&chunk)?;
            chunk.truncate(cbytes);
            self.append_memory_chunk_fast(chunk)?;
            return Ok(self.active_chunks_len() as i64);
        }
        let cbytes = validate_compressed_chunk_for_schunk(self, &chunk, None)?;
        chunk.truncate(cbytes);
        self.append_chunk_staged(chunk)
    }

    /// C-style `blosc2_schunk_append_chunk` adapter.
    pub fn append_chunk_c(&mut self, chunk: &[u8], copy: bool) -> i64 {
        let _ = copy;
        self.append_chunk(chunk).unwrap_or_else(|err| {
            i64::from(schunk_chunk_mutation_error_code(
                err,
                BLOSC2_ERROR_CHUNK_APPEND,
            ))
        })
    }

    /// Compress and append multiple regular chunks, preserving input order.
    pub fn append_buffers(
        &mut self,
        buffers: &[&[u8]],
    ) -> Result<std::ops::Range<i64>, &'static str> {
        if self.has_shared_chunks() {
            return self.mutate_shared(|schunk| schunk.append_buffers(buffers));
        }
        self.sync_active_chunks_for_mutation()?;
        if self.vlblocks {
            return Err("Cannot mix regular and VL-block chunks");
        }
        if buffers.is_empty() {
            let idx = self.active_chunks_len() as i64;
            return Ok(idx..idx);
        }

        let start = self.active_chunks_len() as i64;
        let mut writer = self.chunk_writer();
        let chunks: Result<Vec<_>, _> = buffers
            .iter()
            .enumerate()
            .map(|(idx, buffer)| writer.compress(start as usize + idx, buffer))
            .collect();
        let mut chunks = chunks?;
        let add_nbytes = buffers.iter().try_fold(0i64, |acc, buffer| {
            acc.checked_add(buffer.len() as i64)
                .ok_or("Schunk nbytes overflow")
        })?;
        let add_cbytes = chunks.iter().try_fold(0i64, |acc, chunk| {
            acc.checked_add(chunk.len() as i64)
                .ok_or("Schunk cbytes overflow")
        })?;
        self.nbytes
            .checked_add(add_nbytes)
            .ok_or("Schunk nbytes overflow")?;
        self.cbytes
            .checked_add(add_cbytes)
            .ok_or("Schunk cbytes overflow")?;
        if self.append_in_place(&mut chunks, None)? {
            return Ok(start..self.active_chunks_len() as i64);
        }
        if self.can_append_memory_chunk_fast() {
            // Damaged chunks are found before any of them is added.
            for chunk in &chunks {
                ChunkHeader::read(chunk)?;
                compress::chunk_sizes(chunk)?;
            }
            compress::chunk_sizes(self.chunks.last().unwrap_or(&chunks[0]))?;
            for chunk in chunks {
                self.append_memory_chunk_fast(chunk)?;
            }
            return Ok(start..self.active_chunks_len() as i64);
        }
        let mut persistent_offsets = self.frame_offsets.as_ref().and_then(|offsets| {
            if self.storage != FrameStorage::Sparse || offsets.len() != self.active_chunks_len() {
                return None;
            }
            Some(offsets.clone())
        });
        let mut active_chunks = self.active_chunks_snapshot();
        let mut ids = SparseChunkIds::default();
        for chunk in chunks {
            if let Some(offsets) = persistent_offsets.as_mut() {
                let offset = ids
                    .offset_for_chunk(offsets, &chunk, None)
                    .ok_or("Sparse frame chunk ID overflow")?;
                offsets.push(offset);
            }
            active_chunks.push(chunk);
        }
        self.commit_chunk_state_with_offsets(active_chunks, None, persistent_offsets)?;
        self.remember_for_append();
        Ok(start..self.active_chunks_len() as i64)
    }

    /// Compress and append independent variable-length blocks as one VL-block chunk.
    /// Returns the resulting number of chunks, matching the C API.
    pub fn append_vlblocks(&mut self, blocks: &[&[u8]]) -> Result<i64, &'static str> {
        if self.has_shared_chunks() {
            return self.mutate_shared(|schunk| schunk.append_vlblocks(blocks));
        }
        self.sync_active_chunks_for_mutation()?;
        if self.active_chunks_len() != 0 && !self.vlblocks {
            return Err("Cannot mix regular and VL-block chunks");
        }
        let mut cparams = self.cparams.clone();
        cparams.nchunk = self.active_chunks_len() as i64;
        cparams.schunk = self as *const Self as usize;
        cparams.b2nd_metalayer = schunk_b2nd_metalayer(self);
        let chunk = compress::compress_vl_blocks(blocks, &cparams)?;
        if self.can_append_memory_chunk_fast() {
            self.append_memory_chunk_fast(chunk)?;
            return Ok(self.active_chunks_len() as i64);
        }
        let (chunk_nbytes, chunk_cbytes, _) = compress::chunk_sizes(&chunk)?;
        self.nbytes
            .checked_add(chunk_nbytes as i64)
            .ok_or("Schunk nbytes overflow")?;
        self.cbytes
            .checked_add(chunk_cbytes as i64)
            .ok_or("Schunk cbytes overflow")?;
        let mut new = vec![chunk];
        if self.append_in_place(&mut new, None)? {
            return Ok(self.active_chunks_len() as i64);
        }
        let chunk = new.pop().ok_or("Chunk index out of range")?;
        let persistent_offsets =
            self.persistent_offsets_after_insert(self.active_chunks_len(), &chunk);
        let mut chunks = self.active_chunks_snapshot();
        chunks.push(chunk);
        self.commit_chunk_state_with_offsets(chunks, None, persistent_offsets)?;
        self.remember_for_append();
        Ok(self.active_chunks_len() as i64)
    }

    /// Compress independent variable-length blocks and insert them as one
    /// VL-block chunk at `nchunk`.
    pub fn insert_vlblocks(&mut self, nchunk: i64, blocks: &[&[u8]]) -> Result<i64, &'static str> {
        if self.has_shared_chunks() {
            return self.mutate_shared(|schunk| schunk.insert_vlblocks(nchunk, blocks));
        }
        self.sync_active_chunks_for_mutation()?;
        let active_len = self.active_chunks_len();
        if active_len != 0 && !self.vlblocks {
            return Err("Cannot mix regular and VL-block chunks");
        }
        if nchunk < 0 || nchunk as usize > active_len {
            return Err("Chunk index out of range");
        }
        let idx = nchunk as usize;
        let mut cparams = self.cparams.clone();
        cparams.nchunk = nchunk;
        cparams.schunk = self as *const Self as usize;
        cparams.b2nd_metalayer = schunk_b2nd_metalayer(self);
        let chunk = compress::compress_vl_blocks(blocks, &cparams)?;
        let persistent_offsets = self.persistent_offsets_after_insert(idx, &chunk);
        self.commit_inserted_chunk(idx, chunk, persistent_offsets, false)?;
        Ok(self.active_chunks_len() as i64)
    }

    /// Compress independent variable-length blocks and replace VL-block chunk
    /// `nchunk` with the result.
    pub fn update_vlblocks(&mut self, nchunk: i64, blocks: &[&[u8]]) -> Result<i64, &'static str> {
        if self.has_shared_chunks() {
            return self.mutate_shared(|schunk| schunk.update_vlblocks(nchunk, blocks));
        }
        if !self.vlblocks {
            return Err("Schunk does not contain VL-block chunks");
        }
        if nchunk < 0 || nchunk as usize >= self.active_chunks_len() {
            return Err("Chunk index out of range");
        }
        let mut cparams = self.cparams.clone();
        cparams.nchunk = nchunk;
        cparams.schunk = self as *const Self as usize;
        cparams.b2nd_metalayer = schunk_b2nd_metalayer(self);
        let chunk = compress::compress_vl_blocks(blocks, &cparams)?;
        let persistent_offsets = self.persistent_offsets_after_update(nchunk as usize, &chunk);
        self.commit_replaced_chunk(nchunk as usize, chunk, persistent_offsets, false)?;
        Ok(self.active_chunks_len() as i64)
    }

    /// Decompress a chunk by index.
    /// Returns the decompressed data.
    pub fn decompress_chunk(&self, nchunk: i64) -> Result<Vec<u8>, &'static str> {
        if nchunk < 0 {
            return Err("Chunk index out of range");
        }
        let idx = nchunk as usize;
        self.chunk_snapshot(None)?.reader().read(idx)
    }

    /// Read a chunk with [`ChunkSnapshot::unmasked_reader`].
    fn decompress_unmasked(&self, idx: usize) -> Result<Vec<u8>, &'static str> {
        self.chunk_snapshot(None)?.unmasked_reader().read(idx)
    }

    /// Decompress one variable-length block from a VL-block chunk.
    pub fn decompress_vlblock(&self, nchunk: i64, nblock: usize) -> Result<Vec<u8>, &'static str> {
        let idx = usize::try_from(nchunk).unwrap_or(usize::MAX);
        let chunks = self.chunk_snapshot(Some(idx))?;
        let chunk = chunks.chunk(idx);
        // `vlblocks` does not follow writes through other views.
        let vlblocks = match chunk {
            Ok(chunk) => ChunkHeader::read(chunk)?.vl_blocks(),
            Err(_) => self.vlblocks,
        };
        if !vlblocks {
            return Err("Schunk does not contain VL-block chunks");
        }
        compress::decompress_vl_block_with_dparams(chunk?, nblock, &chunks.dparams(idx))
    }

    /// Borrow the raw compressed bytes for a chunk by index.
    pub fn compressed_chunk_bytes(&self, nchunk: i64) -> Result<&[u8], &'static str> {
        if nchunk < 0 {
            return Err("Chunk index out of range");
        }
        let idx = nchunk as usize;
        if let Some(shared) = self.shared_table(Some(idx))? {
            if idx >= shared.table.len() {
                return Err("Chunk index out of range");
            }
            if !shared.is_own(idx) {
                return Err("Chunk backing changed; borrow a fresh Schunk view");
            }
        }
        self.chunks
            .get(idx)
            .map(Vec::as_slice)
            .ok_or("Chunk index out of range")
    }

    /// Return an owned copy of the raw compressed bytes for a chunk by index.
    pub fn compressed_chunk_bytes_owned(&self, nchunk: i64) -> Result<Vec<u8>, &'static str> {
        if nchunk < 0 {
            return Err("Chunk index out of range");
        }
        match self.shared_table(Some(nchunk as usize))? {
            Some(shared) => shared
                .table
                .get(nchunk as usize)
                .map(|chunk| chunk.to_vec())
                .ok_or("Chunk index out of range"),
            None => self.compressed_chunk_bytes(nchunk).map(<[u8]>::to_vec),
        }
    }

    pub(crate) fn compressed_chunks(&self) -> Vec<Vec<u8>> {
        self.active_chunks_snapshot()
    }

    /// Borrow a view over the raw compressed bytes for a chunk by index.
    pub fn compressed_chunk_view(
        &self,
        nchunk: i64,
    ) -> Result<CompressedChunkView<'_>, &'static str> {
        Ok(CompressedChunkView {
            bytes: self.compressed_chunk_bytes(nchunk)?,
        })
    }

    /// Decompress a chunk by index into a caller-provided destination buffer.
    /// Returns the number of bytes written.
    pub fn decompress_chunk_into(
        &self,
        nchunk: i64,
        dest: &mut [u8],
    ) -> Result<usize, &'static str> {
        if nchunk < 0 {
            return Err("Chunk index out of range");
        }
        let idx = nchunk as usize;
        self.chunk_snapshot(None)?.reader().read_into(idx, dest)
    }

    /// Compress and insert a data buffer before `nchunk`.
    /// Returns the resulting number of chunks, matching the C API.
    pub fn insert_buffer(&mut self, nchunk: i64, data: &[u8]) -> Result<i64, &'static str> {
        if self.has_shared_chunks() {
            return self.mutate_shared(|schunk| schunk.insert_buffer(nchunk, data));
        }
        self.sync_active_chunks_for_mutation()?;
        if self.vlblocks {
            return Err("Cannot mix regular and VL-block chunks");
        }
        let active_len = self.active_chunks_len();
        if nchunk < 0 || nchunk as usize > active_len {
            return Err("Chunk index out of range");
        }

        let chunk = self.chunk_writer().compress(nchunk as usize, data)?;
        self.nbytes
            .checked_add(data.len() as i64)
            .ok_or("Schunk nbytes overflow")?;
        self.cbytes
            .checked_add(chunk.len() as i64)
            .ok_or("Schunk cbytes overflow")?;
        let persistent_offsets = self.persistent_offsets_after_insert(nchunk as usize, &chunk);
        let force_variable_chunksize =
            self.insert_forces_variable_chunksize(nchunk as usize, &chunk)?;
        self.commit_inserted_chunk(
            nchunk as usize,
            chunk,
            persistent_offsets,
            force_variable_chunksize,
        )?;

        Ok(self.active_chunks_len() as i64)
    }

    /// Insert an already-compressed chunk before `nchunk`.
    ///
    /// The chunk is stored byte-for-byte after validating its Blosc header and
    /// regular/VL-block consistency with the existing super-chunk.
    pub fn insert_chunk(&mut self, nchunk: i64, chunk: &[u8]) -> Result<i64, &'static str> {
        if self.has_shared_chunks() {
            return self.mutate_shared(|schunk| schunk.insert_chunk(nchunk, chunk));
        }
        let cbytes = validate_compressed_chunk_for_schunk(self, chunk, None)?;
        let chunk = &chunk[..cbytes];
        if nchunk < 0 || nchunk as usize > self.active_chunks_len() {
            return Err("Chunk index out of range");
        }
        let force_variable_chunksize =
            self.insert_forces_variable_chunksize(nchunk as usize, chunk)?;
        let persistent_offsets = self.persistent_offsets_after_insert(nchunk as usize, chunk);
        self.commit_inserted_chunk(
            nchunk as usize,
            chunk.to_vec(),
            persistent_offsets,
            force_variable_chunksize,
        )?;
        Ok(self.active_chunks_len() as i64)
    }

    /// Insert an already-compressed chunk before `nchunk`, transferring
    /// ownership of the supplied allocation after validation.
    pub fn insert_compressed_chunk_owned(
        &mut self,
        nchunk: i64,
        mut chunk: Vec<u8>,
    ) -> Result<i64, &'static str> {
        if self.has_shared_chunks() {
            return self.insert_chunk(nchunk, &chunk);
        }
        let cbytes = validate_compressed_chunk_for_schunk(self, &chunk, None)?;
        chunk.truncate(cbytes);
        if nchunk < 0 || nchunk as usize > self.active_chunks_len() {
            return Err("Chunk index out of range");
        }
        let force_variable_chunksize =
            self.insert_forces_variable_chunksize(nchunk as usize, &chunk)?;
        let persistent_offsets = self.persistent_offsets_after_insert(nchunk as usize, &chunk);
        self.commit_inserted_chunk(
            nchunk as usize,
            chunk,
            persistent_offsets,
            force_variable_chunksize,
        )?;
        Ok(self.active_chunks_len() as i64)
    }

    /// C-style `blosc2_schunk_insert_chunk` adapter.
    pub fn insert_chunk_c(&mut self, nchunk: i64, chunk: &[u8], copy: bool) -> i64 {
        let _ = copy;
        self.insert_chunk(nchunk, chunk).unwrap_or_else(|err| {
            i64::from(schunk_chunk_mutation_error_code(
                err,
                BLOSC2_ERROR_CHUNK_INSERT,
            ))
        })
    }

    /// Fill an empty super-chunk with zero, NaN, or uninitialized special chunks.
    ///
    /// `nitems` is measured in logical items of `self.cparams.typesize`.
    /// `chunksize` is measured in bytes and must be non-zero when `nitems` is
    /// non-zero.
    pub fn fill_special(
        &mut self,
        nitems: usize,
        special: u8,
        chunksize: usize,
    ) -> Result<i64, &'static str> {
        if self.has_shared_chunks() {
            return self.mutate_shared(|schunk| schunk.fill_special(nitems, special, chunksize));
        }
        if nitems == 0 {
            return Ok(0);
        }
        if self.active_chunks_len() != 0 || self.nbytes != 0 || self.cbytes != 0 {
            return Err("Can only fill an empty schunk");
        }
        if self.vlblocks {
            return Err("Cannot mix regular and VL-block chunks");
        }
        if !matches!(
            special,
            BLOSC2_SPECIAL_ZERO | BLOSC2_SPECIAL_NAN | BLOSC2_SPECIAL_UNINIT
        ) {
            return Err("Unsupported special value");
        }
        // Items use the real typesize; only the chunk header caps it to one byte.
        let typesize = usize::try_from(self.cparams.typesize).map_err(|_| "Invalid typesize")?;
        if typesize == 0 {
            return Err("Invalid typesize");
        }
        if chunksize == 0 {
            return Err("Invalid chunksize");
        }
        let chunkitems = chunksize / typesize;
        if chunkitems == 0 {
            return Err("Invalid chunksize");
        }
        let total_nbytes = nitems
            .checked_mul(typesize)
            .ok_or("Schunk nbytes overflow")?;
        let chunk_nbytes = chunkitems
            .checked_mul(typesize)
            .ok_or("Schunk nbytes overflow")?;
        if chunk_nbytes > BLOSC2_MAX_BUFFERSIZE as usize {
            return Err("Invalid chunksize");
        }
        let leftover_items = nitems % chunkitems;
        let nchunks = nitems / chunkitems + usize::from(leftover_items != 0);
        if nchunks > i32::MAX as usize {
            return Err("Too many chunks");
        }
        let mut chunks = Vec::with_capacity(nchunks);
        for idx in 0..nchunks {
            let start = idx * chunk_nbytes;
            let nbytes = (total_nbytes - start).min(chunk_nbytes);
            let chunk =
                compress::special_chunk_with_cparams_no_env(special, nbytes, &self.cparams, None)?;
            chunks.push(chunk);
        }
        if self.attached_frame.is_some() {
            // Like C, a frame keeps the requested size even for one short chunk.
            self.commit_chunk_state_with_offsets_preserving_chunksize(
                chunks,
                None,
                chunk_nbytes,
                false,
            )?;
            return Ok(self.active_chunks_len() as i64);
        }
        self.commit_chunk_state(chunks, Some(chunk_nbytes))?;
        Ok(self.active_chunks_len() as i64)
    }

    /// Fill an empty super-chunk with repeat-value special chunks.
    ///
    /// `nitems` is measured in logical items of `self.cparams.typesize`.
    /// `chunksize` is measured in bytes; pass `0` to use `self.chunksize`.
    pub fn fill_repeatval(
        &mut self,
        nitems: usize,
        value: &[u8],
        chunksize: usize,
    ) -> Result<i64, &'static str> {
        if self.has_shared_chunks() {
            return self.mutate_shared(|schunk| schunk.fill_repeatval(nitems, value, chunksize));
        }
        if self.active_chunks_len() != 0 || self.nbytes != 0 || self.cbytes != 0 {
            return Err("Can only fill an empty schunk");
        }
        if self.vlblocks {
            return Err("Cannot mix regular and VL-block chunks");
        }
        let typesize = usize::try_from(self.cparams.typesize).map_err(|_| "Invalid typesize")?;
        if typesize == 0 || value.len() != typesize {
            return Err("Invalid repeat value size");
        }
        let total_nbytes = nitems
            .checked_mul(typesize)
            .ok_or("Schunk nbytes overflow")?;
        let chunk_nbytes = if chunksize != 0 {
            chunksize
        } else if self.chunksize != 0 {
            self.chunksize
        } else {
            total_nbytes
        };
        if total_nbytes != 0
            && (chunk_nbytes == 0
                || chunk_nbytes > BLOSC2_MAX_BUFFERSIZE as usize
                || !chunk_nbytes.is_multiple_of(typesize))
        {
            return Err("Invalid chunksize");
        }
        let nchunks = if total_nbytes == 0 {
            0
        } else {
            total_nbytes.div_ceil(chunk_nbytes)
        };
        let mut chunks = Vec::with_capacity(nchunks);
        for idx in 0..nchunks {
            let start = idx * chunk_nbytes;
            let nbytes = (total_nbytes - start).min(chunk_nbytes);
            chunks.push(compress::special_chunk_with_cparams_no_env(
                BLOSC2_SPECIAL_VALUE,
                nbytes,
                &self.cparams,
                Some(value),
            )?);
        }
        self.commit_chunk_state(chunks, Some(chunk_nbytes))?;
        Ok(self.active_chunks_len() as i64)
    }

    /// Delete a chunk and return the resulting number of chunks, matching the C API.
    pub fn delete_chunk(&mut self, nchunk: i64) -> Result<i64, &'static str> {
        if self.has_shared_chunks() {
            return self.mutate_shared(|schunk| schunk.delete_chunk(nchunk));
        }
        if nchunk < 0 || nchunk as usize >= self.active_chunks_len() {
            return Err("Chunk index out of range");
        }
        let idx = nchunk as usize;
        let old_chunksize = self.chunksize;
        let old_variable_chunks = self.variable_chunks;
        let persistent_offsets = self.persistent_offsets_after_delete(idx);

        if self.has_only_own_chunks() && persistent_offsets.is_none() {
            if let Some(size) = self.known_layout() {
                let is_last = idx + 1 == self.chunks.len();
                if let Some(old) = self.sizes_in_layout(&self.chunks[idx], size, is_last) {
                    self.chunks.remove(idx);
                    self.set_totals((self.nbytes - old.0, self.cbytes - old.1));
                    self.layout_changes += 1;
                    return Ok(self.active_chunks_len() as i64);
                }
            }
            // The other chunks are moved, not copied.
            let mut chunks = std::mem::take(&mut self.chunks);
            let removed = chunks.remove(idx);
            let keep_chunksize = |staged: &mut Self| {
                staged.chunksize = old_chunksize;
                staged.variable_chunks = !staged.chunks.is_empty() && old_variable_chunks;
            };
            if let Err((err, mut chunks)) = self.commit_own_chunks(chunks, keep_chunksize) {
                chunks.insert(idx, removed);
                self.chunks = chunks;
                return Err(err);
            }
            return Ok(self.active_chunks_len() as i64);
        }

        let mut chunks = self.active_chunks_snapshot();
        chunks.remove(idx);
        // A frame without data has no offsets chunk, so it cannot keep the
        // payload of deleted chunks either and has to be rewritten instead.
        let has_data = chunks
            .iter()
            .any(|chunk| compress::chunk_sizes(chunk).map_or(true, |(nbytes, _, _)| nbytes != 0));
        if has_data
            && self.attached_frame.as_ref().is_some_and(|attached| {
                attached.storage == FrameStorage::Contiguous
                    && self
                        .frame_offsets
                        .as_ref()
                        .is_some_and(|offsets| offsets.len() == chunks.len() + 1)
            })
        {
            match self.commit_attached_contiguous_delete_preserving_data(idx, chunks)? {
                None => return Ok(self.active_chunks_len() as i64),
                Some(unsaved) => chunks = unsaved,
            }
        }
        self.commit_chunk_state_with_offsets_preserving_chunksize(
            chunks,
            persistent_offsets,
            old_chunksize,
            old_variable_chunks,
        )?;

        Ok(self.active_chunks_len() as i64)
    }

    /// C-style `blosc2_schunk_delete_chunk` adapter.
    pub fn delete_chunk_c(&mut self, nchunk: i64) -> i64 {
        match self.delete_chunk(nchunk) {
            Ok(nchunks) => nchunks,
            Err("Failed to write attached frame" | SFRAME_LOCKED) => {
                i64::from(BLOSC2_ERROR_CHUNK_UPDATE)
            }
            Err("Chunk index out of range") => i64::from(BLOSC2_ERROR_INVALID_PARAM),
            Err(_) => -1,
        }
    }

    /// Delete a chunk and return its decompressed data.
    pub fn delete_chunk_data(&mut self, nchunk: i64) -> Result<Vec<u8>, &'static str> {
        if self.has_shared_chunks() {
            return self.mutate_shared(|schunk| schunk.delete_chunk_data(nchunk));
        }
        let idx = usize::try_from(nchunk).map_err(|_| "Chunk index out of range")?;
        let data = self.decompress_unmasked(idx)?;
        self.delete_chunk(nchunk)?;
        Ok(data)
    }

    /// Replace a chunk with newly compressed data.
    pub fn update_chunk(&mut self, nchunk: i64, data: &[u8]) -> Result<i64, &'static str> {
        if self.has_shared_chunks() {
            return self.mutate_shared(|schunk| schunk.update_chunk(nchunk, data));
        }
        if self.vlblocks {
            return Err("Cannot update a VL-block schunk with regular chunks");
        }
        if nchunk < 0 || nchunk as usize >= self.active_chunks_len() {
            return Err("Chunk index out of range");
        }

        let idx = nchunk as usize;
        let chunk = self.chunk_writer().compress(nchunk as usize, data)?;
        let force_variable_chunksize = self.update_forces_variable_chunksize(idx, &chunk)?;
        let persistent_offsets = self.persistent_offsets_after_update(idx, &chunk);
        self.commit_replaced_chunk(idx, chunk, persistent_offsets, force_variable_chunksize)?;
        Ok(self.active_chunks_len() as i64)
    }

    /// Compressor for chunks of this schunk, which must not be moved meanwhile.
    pub(crate) fn chunk_writer(&self) -> ChunkWriter {
        let mut cparams = self.cparams.clone();
        cparams.schunk = self as *const Self as usize;
        cparams.b2nd_metalayer = schunk_b2nd_metalayer(self);
        ChunkWriter {
            cparams,
            decode_user_data: self.dparams.postfilter_user_data,
        }
    }

    /// Like [`Self::chunk_writer`], but without the user's prefilter.
    pub(crate) fn stored_chunk_writer(&self) -> ChunkWriter {
        let mut writer = self.chunk_writer();
        writer.cparams.prefilter = None;
        writer
    }

    /// Replace several chunks at once, writing an attached frame only once.
    /// An error leaves the chunks and the frame as they were.
    pub(crate) fn replace_chunks(
        &mut self,
        updates: Vec<(usize, Vec<u8>)>,
    ) -> Result<(), &'static str> {
        if self.vlblocks {
            return Err("Cannot update a VL-block schunk with regular chunks");
        }
        if updates.iter().any(|(idx, _)| *idx >= self.chunks.len()) {
            return Err("Chunk index out of range");
        }
        if let Some((nbytes, cbytes)) =
            self.totals_after_tail_change(&[], &None, &[], &[], &updates)?
        {
            for (idx, chunk) in updates {
                self.chunks[idx] = chunk;
            }
            self.nbytes = nbytes;
            self.cbytes = cbytes;
            self.attached_frame_len = None;
            return Ok(());
        }
        let mut offsets = match self.storage {
            FrameStorage::Sparse => self.frame_offsets.clone(),
            FrameStorage::Contiguous => None,
        };
        let mut force_variable_chunksize = false;
        let mut ids = SparseChunkIds::default();
        for (idx, chunk) in &updates {
            force_variable_chunksize |= self.update_forces_variable_chunksize(*idx, chunk)?;
            offsets = offsets.and_then(|mut offsets| {
                let old = *offsets.get(*idx)?;
                offsets[*idx] = ids.offset_for_chunk(&offsets, chunk, Some(old))?;
                Some(offsets)
            });
        }
        self.commit_replaced_chunks(updates, offsets, force_variable_chunksize)
    }

    /// Delete the chunks `deleted`, append `appended`, insert zero chunks so that
    /// they end up at the indexes `fresh`, then store the `replaced` chunks and
    /// the b2nd metalayer. Index lists are sorted; `fresh` and `replaced` count
    /// in the new order. All of it is one commit, or nothing when it fails.
    pub(crate) fn rearrange_chunks(
        &mut self,
        deleted: &[usize],
        appended: Option<Vec<u8>>,
        fresh: &[usize],
        zero_nbytes: usize,
        replaced: Vec<(usize, Vec<u8>)>,
        b2nd: &[u8],
    ) -> Result<(), &'static str> {
        let old_len = self.active_chunks_len();
        let new_len = (old_len + usize::from(appended.is_some()) + fresh.len())
            .checked_sub(deleted.len())
            .ok_or("Chunk index out of range")?;
        if deleted.last().is_some_and(|&idx| idx >= old_len)
            || fresh.last().is_some_and(|&idx| idx >= new_len)
            || replaced.iter().any(|&(idx, _)| idx >= new_len)
        {
            return Err("Chunk index out of range");
        }
        let layout_changed = !deleted.is_empty() || appended.is_some() || !fresh.is_empty();
        if self.vlblocks && (layout_changed || !replaced.is_empty()) {
            return Err("Cannot mix regular and VL-block chunks");
        }
        if self.view_parent_frame.is_some() {
            return Err("Cannot add or remove chunks through a view of a file-backed array");
        }
        let metalayers = self.metalayers_with_b2nd(b2nd)?;
        // Another shape makes views wrong even if the chunks stay: they would clear
        // the items that they take for padding.
        let shape_changed = self.metalayer("b2nd") != Some(b2nd);
        let layout_changes = self.layout_changes + u64::from(layout_changed || shape_changed);
        let zero = match fresh.is_empty() {
            true => Vec::new(),
            false => {
                synthetic_special_chunk_for_params(BLOSC2_SPECIAL_ZERO, zero_nbytes, &self.cparams)
                    .map_err(|_| "Invalid special zero chunk")?
            }
        };

        if let Some((nbytes, cbytes)) =
            self.totals_after_tail_change(deleted, &appended, fresh, &zero, &replaced)?
        {
            if old_len == 0 || self.regular_nbytes != self.chunksize {
                self.regular_nbytes = if old_len == 0 { self.chunksize } else { 0 };
            }
            let tail_fresh: Vec<_> = fresh.iter().map(|&idx| idx - old_len).collect();
            let tail = appended.into_iter().collect();
            self.chunks
                .extend(with_inserted(tail, &tail_fresh, || zero.clone()));
            for (idx, chunk) in replaced {
                self.chunks[idx] = chunk;
            }
            self.nbytes = nbytes;
            self.cbytes = cbytes;
            self.attached_frame_len = None;
            self.counted_chunks = self.chunks.len();
            self.metalayers = metalayers;
            self.layout_changes = layout_changes;
            return Ok(());
        }

        let only_appends = deleted.is_empty()
            && fresh.iter().all(|&idx| idx >= old_len)
            && replaced.iter().all(|&(idx, _)| idx >= old_len);
        if only_appends && self.append_state.is_some() {
            let fresh: Vec<_> = fresh.iter().map(|&idx| idx - old_len).collect();
            let appended = appended.iter().cloned().collect();
            let mut new = with_inserted(appended, &fresh, || zero.clone());
            for (idx, chunk) in &replaced {
                new[*idx - old_len] = chunk.clone();
            }
            let metadata = (
                metalayers.clone(),
                self.vlmetalayers.clone(),
                self.encoded_vlmetalayers(),
            );
            if self.append_in_place(&mut new, Some(metadata))? {
                self.layout_changes = layout_changes;
                return Ok(());
            }
        }

        // Sparse frames keep the files of the chunks that stay.
        let offsets = self
            .frame_offsets
            .as_ref()
            .filter(|offsets| self.storage == FrameStorage::Sparse && offsets.len() == old_len)
            .and_then(|old| {
                let mut offsets = without_indexes(old.clone(), deleted);
                let mut ids = SparseChunkIds::default();
                if let Some(chunk) = &appended {
                    offsets.push(ids.offset_for_chunk(&offsets, chunk, None)?);
                }
                if !fresh.is_empty() {
                    let zero = ids.offset_for_chunk(&offsets, &zero, None)?;
                    offsets = with_inserted(offsets, fresh, || zero);
                }
                for (idx, chunk) in &replaced {
                    let old = offsets[*idx];
                    offsets[*idx] = ids.offset_for_chunk(&offsets, chunk, Some(old))?;
                }
                Some(offsets)
            });

        if let Some(totals) =
            self.totals_after_rearranging(deleted, &appended, fresh, &zero, &replaced)
        {
            let mut chunks = without_indexes(std::mem::take(&mut self.chunks), deleted);
            chunks.extend(appended);
            self.chunks = with_inserted(chunks, fresh, || zero.clone());
            for (idx, chunk) in replaced {
                self.chunks[idx] = chunk;
            }
            self.set_totals(totals);
            self.set_known_chunksize(false);
            self.metalayers = metalayers;
            self.layout_changes = layout_changes;
            return Ok(());
        }

        // In memory the chunks are moved, not copied. Damaged ones, the only
        // reason for an error from there on, are found before.
        let in_memory = self.attached_frame.is_none();
        let chunks = if in_memory {
            let mut nbytes = 0i64;
            for chunk in self.chunks.iter().chain(&appended) {
                ChunkHeader::read(chunk)?;
                nbytes = nbytes
                    .checked_add(compress::chunk_sizes(chunk)?.0 as i64)
                    .ok_or("Schunk nbytes overflow")?;
            }
            i64::try_from(zero_nbytes)
                .ok()
                .and_then(|zero| zero.checked_mul(fresh.len() as i64))
                .and_then(|fresh| fresh.checked_add(nbytes))
                .ok_or("Schunk nbytes overflow")?;
            std::mem::take(&mut self.chunks)
        } else {
            self.active_chunks_snapshot()
        };
        let mut chunks = without_indexes(chunks, deleted);
        chunks.extend(appended);
        let mut chunks = with_inserted(chunks, fresh, || zero.clone());
        for (idx, chunk) in replaced {
            chunks[idx] = chunk;
        }

        let mut staged = self.detached_with_chunks(chunks);
        staged.metalayers = metalayers;
        staged.attached_frame = self.attached_frame.clone();
        staged.recompute_metadata_from_current_chunks()?;
        if staged.chunks.is_empty() {
            staged.chunksize = self.chunksize;
        }
        staged.frame_offsets =
            offsets.and_then(|offsets| frame::normalized_sparse_offsets(&staged, &offsets));
        staged.persist_attached_frame(self.append_state.as_ref())?;

        self.metalayers = std::mem::take(&mut staged.metalayers);
        self.adopt_staged_chunk_state(staged);
        self.layout_changes = layout_changes;
        if only_appends {
            self.remember_for_append();
        }
        Ok(())
    }

    /// `nbytes` and `cbytes` after a [`Self::rearrange_chunks`] if all chunks have the
    /// [`Self::known_layout`] size, before and after it. Then only the chunks that
    /// come, go or change need to be looked at.
    fn totals_after_rearranging(
        &self,
        deleted: &[usize],
        appended: &Option<Vec<u8>>,
        fresh: &[usize],
        zero: &[u8],
        replaced: &[(usize, Vec<u8>)],
    ) -> Option<(i64, i64)> {
        let size = self.known_layout().filter(|&size| size > 0)?;
        let cbytes_of = |chunk: &[u8]| Some(self.sizes_in_layout(chunk, size, false)?.1);
        cbytes_of(self.chunks.last()?)?;
        let added = fresh.len() + usize::from(appended.is_some());
        let new_len = (self.chunks.len() + added).checked_sub(deleted.len())?;
        if new_len == 0 || !replaced.windows(2).all(|pair| pair[0].0 < pair[1].0) {
            return None;
        }
        let appended_cbytes = match appended {
            Some(chunk) => cbytes_of(chunk)?,
            None => 0,
        };
        let zero_cbytes = match fresh.is_empty() {
            true => 0,
            false => cbytes_of(zero)?,
        };
        let mut cbytes = zero_cbytes
            .checked_mul(i64::try_from(fresh.len()).ok()?)?
            .checked_add(appended_cbytes)?
            .checked_add(self.cbytes)?;
        for &idx in deleted {
            cbytes = cbytes.checked_sub(cbytes_of(&self.chunks[idx])?)?;
        }
        for (idx, chunk) in replaced {
            let old = match fresh.binary_search(idx) {
                Ok(_) => zero_cbytes,
                Err(before) => {
                    let idx = index_before_deletion(deleted, idx - before);
                    match self.chunks.get(idx) {
                        Some(chunk) => cbytes_of(chunk)?,
                        None => appended_cbytes,
                    }
                }
            };
            cbytes = cbytes.checked_add(cbytes_of(chunk)?.checked_sub(old)?)?;
        }
        let nbytes = i64::try_from(new_len.checked_mul(size)?).ok()?;
        Some((nbytes, cbytes))
    }

    /// `nbytes` and `cbytes` after a [`Self::rearrange_chunks`] that only replaces
    /// chunks and adds some at the end, all of the regular size. Then the other
    /// chunks need not be looked at. `None` if the change is any other, or if this
    /// schunk is not a plain one in memory.
    fn totals_after_tail_change(
        &self,
        deleted: &[usize],
        appended: &Option<Vec<u8>>,
        fresh: &[usize],
        zero: &[u8],
        replaced: &[(usize, Vec<u8>)],
    ) -> Result<Option<(i64, i64)>, &'static str> {
        let old_len = self.chunks.len();
        if !deleted.is_empty()
            || fresh.first().is_some_and(|&idx| idx < old_len)
            || self.chunksize == 0
            || !self.can_append_memory_chunk_fast()
        {
            return Ok(None);
        }
        // Compressed size of a chunk of the regular size.
        let regular = |chunk: &[u8]| {
            let header = ChunkHeader::read(chunk)?;
            let (nbytes, cbytes, _) = compress::chunk_sizes(chunk)?;
            let is_regular = nbytes == self.chunksize && !header.vl_blocks();
            Ok::<_, &'static str>(is_regular.then_some(cbytes as i64))
        };
        let last = self.chunks.last().map(Vec::as_slice);
        let zero = (!fresh.is_empty()).then_some(zero);
        let mut sizes = [None; 3];
        for (size, chunk) in sizes.iter_mut().zip([last, appended.as_deref(), zero]) {
            if let Some(chunk) = chunk {
                *size = regular(chunk)?;
                if size.is_none() {
                    return Ok(None);
                }
            }
        }
        let [_, appended_cbytes, zero_cbytes] = sizes.map(|size| size.unwrap_or(0));
        let added = (fresh.len() + usize::from(appended.is_some())) as i64;
        let nbytes = added
            .checked_mul(self.chunksize as i64)
            .and_then(|added| added.checked_add(self.nbytes))
            .ok_or("Schunk nbytes overflow")?;
        let mut cbytes = zero_cbytes
            .checked_mul(fresh.len() as i64)
            .and_then(|fresh| fresh.checked_add(appended_cbytes))
            .and_then(|added| added.checked_add(self.cbytes))
            .ok_or("Schunk cbytes overflow")?;
        for (idx, chunk) in replaced {
            let Some(new) = regular(chunk)? else {
                return Ok(None);
            };
            let old = match self.chunks.get(*idx) {
                // A direct edit may have changed the size.
                Some(old) => match regular(old)? {
                    Some(old) => old,
                    None => return Ok(None),
                },
                None if fresh.binary_search(idx).is_ok() => zero_cbytes,
                None => appended_cbytes,
            };
            cbytes = cbytes
                .checked_add(new - old)
                .ok_or("Schunk cbytes overflow")?;
        }
        Ok(Some((nbytes, cbytes)))
    }

    /// The fixed metalayers with `content` in the b2nd one.
    fn metalayers_with_b2nd(&self, content: &[u8]) -> Result<Vec<Metalayer>, &'static str> {
        let mut metalayers = self.metalayers.clone();
        match metalayers.iter_mut().find(|layer| layer.name == "b2nd") {
            Some(layer) if content.len() > layer.content.len() => {
                return Err("Fixed-size metalayer cannot grow");
            }
            Some(layer) => layer.content[..content.len()].copy_from_slice(content),
            None if self.attached_frame.is_some() && self.active_chunks_len() > 0 => {
                return Err("Cannot add fixed metalayers to attached frame with chunks");
            }
            None => metalayers.push(Metalayer {
                name: "b2nd".to_string(),
                content: content.to_vec(),
            }),
        }
        validate_metalayers_encoded_size(
            metalayers
                .iter()
                .map(|layer| (layer.name.as_str(), layer.content.as_slice())),
        )?;
        Ok(metalayers)
    }

    /// Replace a chunk with an already-compressed chunk.
    ///
    /// The chunk is stored byte-for-byte after validating its Blosc header and
    /// regular/VL-block consistency with the existing super-chunk.
    pub fn replace_compressed_chunk(
        &mut self,
        nchunk: i64,
        chunk: &[u8],
    ) -> Result<i64, &'static str> {
        if self.has_shared_chunks() {
            return self.mutate_shared(|schunk| schunk.replace_compressed_chunk(nchunk, chunk));
        }
        let cbytes = validate_compressed_chunk_bytes(chunk)?;
        if nchunk < 0 || nchunk as usize >= self.active_chunks_len() {
            return Err("Chunk index out of range");
        }
        let cbytes = validate_compressed_chunk_for_schunk(self, chunk, Some(nchunk as usize))
            .map(|checked_cbytes| checked_cbytes.min(cbytes))?;
        let chunk = &chunk[..cbytes];
        let force_variable_chunksize =
            self.update_forces_variable_chunksize(nchunk as usize, chunk)?;
        let persistent_offsets = self.persistent_offsets_after_update(nchunk as usize, chunk);
        self.commit_replaced_chunk(
            nchunk as usize,
            chunk.to_vec(),
            persistent_offsets,
            force_variable_chunksize,
        )?;
        Ok(self.active_chunks_len() as i64)
    }

    /// Replace a chunk with an already-compressed chunk, transferring ownership
    /// of the supplied allocation after validation.
    pub fn replace_compressed_chunk_owned(
        &mut self,
        nchunk: i64,
        mut chunk: Vec<u8>,
    ) -> Result<i64, &'static str> {
        if self.has_shared_chunks() {
            return self.replace_compressed_chunk(nchunk, &chunk);
        }
        let cbytes = validate_compressed_chunk_bytes(&chunk)?;
        if nchunk < 0 || nchunk as usize >= self.active_chunks_len() {
            return Err("Chunk index out of range");
        }
        let cbytes = validate_compressed_chunk_for_schunk(self, &chunk, Some(nchunk as usize))
            .map(|checked_cbytes| checked_cbytes.min(cbytes))?;
        chunk.truncate(cbytes);
        let force_variable_chunksize =
            self.update_forces_variable_chunksize(nchunk as usize, &chunk)?;
        let persistent_offsets = self.persistent_offsets_after_update(nchunk as usize, &chunk);
        self.commit_replaced_chunk(
            nchunk as usize,
            chunk,
            persistent_offsets,
            force_variable_chunksize,
        )?;
        Ok(self.active_chunks_len() as i64)
    }

    /// C-style `blosc2_schunk_update_chunk` adapter.
    ///
    /// This safe slice adapter cannot take ownership of `chunk`, so `copy=false`
    /// stores an owned copy to preserve C API success semantics without tying
    /// schunk storage to borrowed memory.
    /// Use [`Schunk::replace_compressed_chunk_owned`] or
    /// [`blosc2_schunk_update_chunk_owned`] when ownership transfer is required.
    pub fn update_compressed_chunk_c(&mut self, nchunk: i64, chunk: &[u8], copy: bool) -> i64 {
        let _ = copy;
        self.replace_compressed_chunk(nchunk, chunk)
            .unwrap_or_else(|err| {
                i64::from(schunk_chunk_mutation_error_code(
                    err,
                    BLOSC2_ERROR_CHUNK_UPDATE,
                ))
            })
    }

    /// Deep-copy the super-chunk.
    pub fn copy_schunk(&self) -> Self {
        self.active_metadata_snapshot()
    }

    /// Deep-copy the super-chunk using destination compression and
    /// decompression parameters.
    pub fn copy_schunk_with_params(
        &self,
        cparams: CParams,
        dparams: DParams,
    ) -> Result<Self, &'static str> {
        self.copy_with_b2nd_metadata(cparams, dparams, None)
    }

    pub(crate) fn copy_with_b2nd_metadata(
        &self,
        mut cparams: CParams,
        dparams: DParams,
        b2nd: Option<Vec<u8>>,
    ) -> Result<Self, &'static str> {
        if cparams.blocksize == 0 {
            cparams.blocksize = self.cparams.blocksize;
        }
        let mut copied = Schunk::new(cparams, dparams);
        copied.metalayers = self.metalayers.clone();
        // Install the destination dtype before any plugin sees a recompressed block.
        if let Some(encoded) = b2nd {
            if let Some(idx) = copied.metalayer_index("b2nd") {
                copied.metalayers[idx].content = encoded.clone();
                validate_metalayers_encoded_size(
                    copied
                        .metalayers
                        .iter()
                        .map(|layer| (layer.name.as_str(), layer.content.as_slice())),
                )?;
            } else {
                copied.add_metalayer("b2nd", &encoded)?;
            }
            copied.cparams.b2nd_metalayer = Some(encoded.clone());
            copied.dparams.b2nd_metalayer = Some(encoded);
        }
        copied.vlmetalayers = self.vlmetalayers.clone();
        copied.vlmetalayer_encoded = vec![None; copied.vlmetalayers.len()];

        if self.vlblocks
            || (schunk_cparams_raw_copy_compatible(&self.cparams, &copied.cparams)
                && self.dparams.postfilter.is_none())
        {
            for chunk in self.active_chunks_snapshot() {
                copied.append_compressed_chunk_owned(chunk)?;
            }
        } else {
            let chunks = self.chunk_snapshot(None)?;
            let mut reader = chunks.unmasked_reader();
            let mut writer = copied.chunk_writer();
            for idx in 0..chunks.len() {
                copied.append_buffer_with(&reader.read(idx)?, &mut writer)?;
            }
        }
        if copied.chunks.is_empty() {
            // C needs the size to add chunks to a copy that was saved.
            copied.chunksize = self.chunksize;
        }

        Ok(copied)
    }

    /// Add a named fixed-size metalayer.
    pub fn add_metalayer(&mut self, name: &str, content: &[u8]) -> Result<(), &'static str> {
        self.add_metalayer_index(name, content).map(|_| ())
    }

    /// Add a fixed-size metalayer and return its frame-order index.
    pub fn add_metalayer_index(
        &mut self,
        name: &str,
        content: &[u8],
    ) -> Result<usize, &'static str> {
        validate_metalayer_name(name)?;
        if self.metalayers.iter().any(|layer| layer.name == name) {
            return Err("Metalayer already exists");
        }
        if self.attached_frame.is_some() && self.active_chunks_len() > 0 {
            return Err("Cannot add fixed metalayers to attached frame with chunks");
        }
        validate_metalayers_encoded_size(
            self.metalayers
                .iter()
                .map(|layer| (layer.name.as_str(), layer.content.as_slice()))
                .chain(std::iter::once((name, content))),
        )?;

        let mut metalayers = self.metalayers.clone();
        metalayers.push(Metalayer {
            name: name.to_string(),
            content: content.to_vec(),
        });
        let idx = metalayers.len() - 1;
        self.commit_metalayer_state(
            metalayers,
            self.vlmetalayers.clone(),
            self.encoded_vlmetalayers(),
        )?;
        Ok(idx)
    }

    /// Replace an existing fixed-size metalayer payload.
    pub fn update_metalayer(&mut self, name: &str, content: &[u8]) -> Result<(), &'static str> {
        self.update_metalayer_index(name, content).map(|_| ())
    }

    /// Replace a fixed-size metalayer payload and return its frame-order index.
    pub fn update_metalayer_index(
        &mut self,
        name: &str,
        content: &[u8],
    ) -> Result<usize, &'static str> {
        validate_metalayer_name(name)?;
        let pos = self
            .metalayers
            .iter()
            .position(|layer| layer.name == name)
            .ok_or("Metalayer does not exist")?;
        if content.len() > self.metalayers[pos].content.len() {
            return Err("Fixed-size metalayer cannot grow");
        }
        let mut metalayers = self.metalayers.clone();
        metalayers[pos].content[..content.len()].copy_from_slice(content);
        self.commit_metalayer_state(
            metalayers,
            self.vlmetalayers.clone(),
            self.encoded_vlmetalayers(),
        )?;
        Ok(pos)
    }

    /// Return a metalayer payload by name.
    pub fn metalayer(&self, name: &str) -> Option<&[u8]> {
        self.metalayers
            .iter()
            .find(|layer| layer.name == name)
            .map(|layer| layer.content.as_slice())
    }

    /// Return the frame-order index of a fixed-size metalayer by name.
    pub fn metalayer_index(&self, name: &str) -> Option<usize> {
        self.metalayers.iter().position(|layer| layer.name == name)
    }

    /// Return whether a fixed-size metalayer exists.
    pub fn has_metalayer(&self, name: &str) -> bool {
        self.metalayer_index(name).is_some()
    }

    /// Return fixed-size metalayer names in frame order.
    pub fn metalayer_names(&self) -> Vec<&str> {
        self.metalayers
            .iter()
            .map(|layer| layer.name.as_str())
            .collect()
    }

    /// Remove a metalayer by name and return its payload.
    pub fn remove_metalayer(&mut self, name: &str) -> Option<Vec<u8>> {
        self.try_remove_metalayer(name).ok().flatten()
    }

    /// Remove a metalayer by name and return its payload, preserving in-memory
    /// state if attached-frame persistence fails.
    pub fn try_remove_metalayer(&mut self, name: &str) -> Result<Option<Vec<u8>>, &'static str> {
        let pos = self.metalayers.iter().position(|layer| layer.name == name);
        let Some(pos) = pos else {
            return Ok(None);
        };
        let mut metalayers = self.metalayers.clone();
        let content = metalayers.remove(pos).content;
        self.commit_metalayer_state(
            metalayers,
            self.vlmetalayers.clone(),
            self.encoded_vlmetalayers(),
        )?;
        Ok(Some(content))
    }

    /// C-style fixed-size metalayer existence check: returns the frame-order
    /// index on success, or a negative `BLOSC2_ERROR_*` code.
    pub fn meta_exists_c(&self, name: &str) -> i32 {
        if validate_metalayer_name(name).is_err() {
            return BLOSC2_ERROR_INVALID_PARAM;
        }
        self.metalayer_index(name)
            .map(|idx| idx as i32)
            .unwrap_or(BLOSC2_ERROR_NOT_FOUND)
    }

    /// C-style fixed-size metalayer add: returns the new frame-order index, or
    /// a negative `BLOSC2_ERROR_*` code.
    pub fn meta_add_c(&mut self, name: &str, content: &[u8]) -> i32 {
        match self.add_metalayer_index_c(name, content) {
            Ok(idx) => idx as i32,
            Err(err) => metalayer_error_code(err),
        }
    }

    fn add_metalayer_index_c(&mut self, name: &str, content: &[u8]) -> Result<usize, &'static str> {
        validate_metalayer_name(name)?;
        if self.metalayers.iter().any(|layer| layer.name == name) {
            return Err("Metalayer already exists");
        }
        if self.metalayers.len() >= BLOSC2_MAX_METALAYERS {
            return Err("Too many metalayers");
        }
        validate_metalayers_encoded_size(
            self.metalayers
                .iter()
                .map(|layer| (layer.name.as_str(), layer.content.as_slice()))
                .chain(std::iter::once((name, content))),
        )?;

        let mut metalayers = self.metalayers.clone();
        metalayers.push(Metalayer {
            name: name.to_string(),
            content: content.to_vec(),
        });
        let idx = metalayers.len() - 1;
        self.commit_metalayer_state(
            metalayers,
            self.vlmetalayers.clone(),
            self.encoded_vlmetalayers(),
        )?;
        Ok(idx)
    }

    /// C-style fixed-size metalayer update: returns the existing frame-order
    /// index. Matching C-Blosc2, an oversized update returns the index and
    /// leaves the fixed-size payload unchanged.
    pub fn meta_update_c(&mut self, name: &str, content: &[u8]) -> i32 {
        if validate_metalayer_name(name).is_err() {
            return BLOSC2_ERROR_INVALID_PARAM;
        }
        let Some(pos) = self.metalayer_index(name) else {
            return BLOSC2_ERROR_NOT_FOUND;
        };
        if content.len() > self.metalayers[pos].content.len() {
            return pos as i32;
        }
        let mut metalayers = self.metalayers.clone();
        metalayers[pos].content[..content.len()].copy_from_slice(content);
        if let Err(err) = self.commit_metalayer_state(
            metalayers,
            self.vlmetalayers.clone(),
            self.encoded_vlmetalayers(),
        ) {
            return schunk_error_code(err);
        }
        pos as i32
    }

    /// C-style fixed-size metalayer delete: returns the remaining fixed
    /// metalayer count, or a negative `BLOSC2_ERROR_*` code.
    pub fn meta_delete_c(&mut self, name: &str) -> i32 {
        if validate_metalayer_name(name).is_err() {
            return BLOSC2_ERROR_INVALID_PARAM;
        }
        match self.try_remove_metalayer(name) {
            Ok(Some(_)) => self.metalayers.len() as i32,
            Ok(None) => BLOSC2_ERROR_NOT_FOUND,
            Err(err) => schunk_error_code(err),
        }
    }

    /// C-style fixed-size metalayer names query: returns `(count, names)`.
    pub fn meta_get_names_c(&self) -> (i32, Vec<&str>) {
        (self.metalayers.len() as i32, self.metalayer_names())
    }

    /// Add a named variable-length metalayer.
    pub fn add_vlmetalayer(&mut self, name: &str, content: &[u8]) -> Result<(), &'static str> {
        self.add_vlmetalayer_inner(name, content, None).map(|_| ())
    }

    /// Add a named variable-length metalayer and return its frame-order index.
    pub fn add_vlmetalayer_index(
        &mut self,
        name: &str,
        content: &[u8],
    ) -> Result<usize, &'static str> {
        self.add_vlmetalayer_inner(name, content, None)
    }

    /// Add a named variable-length metalayer compressed with explicit
    /// parameters when serialized into a frame.
    pub fn add_vlmetalayer_with_cparams(
        &mut self,
        name: &str,
        content: &[u8],
        cparams: CParams,
    ) -> Result<(), &'static str> {
        self.add_vlmetalayer_inner(name, content, Some(cparams))
            .map(|_| ())
    }

    fn add_vlmetalayer_inner(
        &mut self,
        name: &str,
        content: &[u8],
        cparams: Option<CParams>,
    ) -> Result<usize, &'static str> {
        validate_vlmetalayer_name(name)?;
        if self.vlmetalayers.iter().any(|layer| layer.name == name) {
            return Err("VL-metalayer already exists");
        }
        let encoded = match cparams {
            Some(params) => Some(EncodedVlMetalayer::new(
                content,
                compress_vlmetalayer_content_with_cparams(content, &params)?,
            )),
            None => None,
        };

        self.validate_vlmetalayer_addition(name, content)?;
        let mut vlmetalayers = self.vlmetalayers.clone();
        let mut vlmetalayer_encoded = self.encoded_vlmetalayers();
        vlmetalayers.push(Metalayer {
            name: name.to_string(),
            content: content.to_vec(),
        });
        vlmetalayer_encoded.push(encoded);
        let idx = vlmetalayers.len() - 1;
        self.commit_metalayer_state(self.metalayers.clone(), vlmetalayers, vlmetalayer_encoded)?;
        Ok(idx)
    }

    /// Check that one more VL-metalayer still fits the frame trailer, whose name
    /// index has a 16-bit size, and that its payload can be compressed.
    fn validate_vlmetalayer_addition(
        &self,
        name: &str,
        content: &[u8],
    ) -> Result<(), &'static str> {
        if content.len() > BLOSC2_MAX_BUFFERSIZE as usize {
            return Err("VL-metalayers too large");
        }
        validate_vlmetalayers_encoded_size_parts(
            self.vlmetalayers
                .iter()
                .map(|layer| (layer.name.as_str(), 0))
                .chain(std::iter::once((name, 0))),
        )
    }

    /// Check that the frame trailer can hold the VL-metalayers after an update.
    fn validate_vlmetalayer_update(
        &self,
        pos: usize,
        content: &[u8],
        encoded: Option<&EncodedVlMetalayer>,
    ) -> Result<(), &'static str> {
        let bounds = self.vlmetalayer_size_bounds().enumerate();
        let bounds = bounds.map(|(idx, layer)| match idx == pos {
            true => (layer.0, EncodedVlMetalayer::size_bound(content, encoded)),
            false => layer,
        });
        if validate_vlmetalayers_encoded_size_parts(bounds).is_ok() {
            return Ok(());
        }
        let encoded_len = encoded.map_or_else(
            || compress_vlmetalayer_content(content).map(|compressed| compressed.len()),
            |encoded| Ok(encoded.bytes.len()),
        )?;
        let sizes = self.vlmetalayer_encoded_sizes().enumerate();
        validate_vlmetalayers_encoded_size_parts(sizes.map(|(idx, layer)| match idx == pos {
            true => (layer.0, encoded_len),
            false => layer,
        }))
    }

    /// Upper bounds of [`Self::vlmetalayer_encoded_sizes`] that take no compression.
    fn vlmetalayer_size_bounds(&self) -> impl Iterator<Item = (&str, usize)> {
        self.vlmetalayers.iter().enumerate().map(|(idx, layer)| {
            let encoded = self.vlmetalayer_encoded.get(idx).and_then(Option::as_ref);
            let bound = EncodedVlMetalayer::size_bound(&layer.content, encoded);
            (layer.name.as_str(), bound)
        })
    }

    /// Replace an existing variable-length metalayer payload.
    pub fn update_vlmetalayer(&mut self, name: &str, content: &[u8]) -> Result<(), &'static str> {
        self.update_vlmetalayer_inner(name, content, None)
            .map(|_| ())
    }

    /// Replace an existing variable-length metalayer payload and return its
    /// frame-order index.
    pub fn update_vlmetalayer_index(
        &mut self,
        name: &str,
        content: &[u8],
    ) -> Result<usize, &'static str> {
        self.update_vlmetalayer_inner(name, content, None)
    }

    /// Replace an existing variable-length metalayer payload and compression
    /// parameters used when serialized into a frame.
    pub fn update_vlmetalayer_with_cparams(
        &mut self,
        name: &str,
        content: &[u8],
        cparams: CParams,
    ) -> Result<(), &'static str> {
        self.update_vlmetalayer_inner(name, content, Some(cparams))
            .map(|_| ())
    }

    fn update_vlmetalayer_inner(
        &mut self,
        name: &str,
        content: &[u8],
        cparams: Option<CParams>,
    ) -> Result<usize, &'static str> {
        validate_vlmetalayer_name(name)?;
        let pos = self
            .vlmetalayers
            .iter()
            .position(|layer| layer.name == name)
            .ok_or("VL-metalayer does not exist")?;
        let encoded = match cparams {
            Some(params) => Some(EncodedVlMetalayer::new(
                content,
                compress_vlmetalayer_content_with_cparams(content, &params)?,
            )),
            None => None,
        };
        self.validate_vlmetalayer_update(pos, content, encoded.as_ref())?;
        let mut vlmetalayers = self.vlmetalayers.clone();
        let mut vlmetalayer_encoded = self.encoded_vlmetalayers();
        vlmetalayers[pos].content.clear();
        vlmetalayers[pos].content.extend_from_slice(content);
        vlmetalayer_encoded[pos] = encoded;
        self.commit_metalayer_state(self.metalayers.clone(), vlmetalayers, vlmetalayer_encoded)?;
        Ok(pos)
    }

    /// Return a variable-length metalayer payload by name.
    pub fn vlmetalayer(&self, name: &str) -> Option<&[u8]> {
        self.vlmetalayers
            .iter()
            .find(|layer| layer.name == name)
            .map(|layer| layer.content.as_slice())
    }

    /// Return the frame-order index of a variable-length metalayer by name.
    pub fn vlmetalayer_index(&self, name: &str) -> Option<usize> {
        self.vlmetalayers
            .iter()
            .position(|layer| layer.name == name)
    }

    /// Return whether a variable-length metalayer exists.
    pub fn has_vlmetalayer(&self, name: &str) -> bool {
        self.vlmetalayer_index(name).is_some()
    }

    /// Remove a variable-length metalayer by name and return its payload.
    pub fn remove_vlmetalayer(&mut self, name: &str) -> Option<Vec<u8>> {
        self.try_remove_vlmetalayer(name).ok().flatten()
    }

    /// Remove a variable-length metalayer by name and return its payload,
    /// preserving in-memory state if attached-frame persistence fails.
    pub fn try_remove_vlmetalayer(&mut self, name: &str) -> Result<Option<Vec<u8>>, &'static str> {
        let pos = self
            .vlmetalayers
            .iter()
            .position(|layer| layer.name == name);
        let Some(pos) = pos else {
            return Ok(None);
        };
        let mut vlmetalayers = self.vlmetalayers.clone();
        let mut vlmetalayer_encoded = self.encoded_vlmetalayers();
        vlmetalayer_encoded.remove(pos);
        let content = vlmetalayers.remove(pos).content;
        self.commit_metalayer_state(self.metalayers.clone(), vlmetalayers, vlmetalayer_encoded)?;
        Ok(Some(content))
    }

    /// Return VL-metalayer names in frame order.
    pub fn vlmetalayer_names(&self) -> Vec<&str> {
        self.vlmetalayers
            .iter()
            .map(|layer| layer.name.as_str())
            .collect()
    }

    /// C-style variable-length metalayer existence check: returns the
    /// frame-order index on success, or a negative `BLOSC2_ERROR_*` code.
    pub fn vlmeta_exists_c(&self, name: &str) -> i32 {
        if validate_vlmetalayer_name(name).is_err() {
            return BLOSC2_ERROR_INVALID_PARAM;
        }
        self.vlmetalayer_index(name)
            .map(|idx| idx as i32)
            .unwrap_or(BLOSC2_ERROR_NOT_FOUND)
    }

    /// C-style variable-length metalayer add: returns the new frame-order
    /// index, or a negative `BLOSC2_ERROR_*` code.
    pub fn vlmeta_add_c(&mut self, name: &str, content: &[u8]) -> i32 {
        match self.add_vlmetalayer_index_c(name, content, None) {
            Ok(idx) => idx as i32,
            Err(err) => metalayer_error_code(err),
        }
    }

    fn add_vlmetalayer_index_c(
        &mut self,
        name: &str,
        content: &[u8],
        cparams: Option<CParams>,
    ) -> Result<usize, &'static str> {
        validate_vlmetalayer_name(name)?;
        if content.len() > BLOSC2_MAX_BUFFERSIZE as usize {
            return Err("VL-metalayer content too large");
        }
        if self.vlmetalayers.iter().any(|layer| layer.name == name) {
            return Err("VL-metalayer already exists");
        }
        if self.vlmetalayers.len() >= BLOSC2_MAX_VLMETALAYERS {
            return Err("Too many VL-metalayers");
        }
        let encoded = match cparams {
            Some(params) => Some(EncodedVlMetalayer::new(
                content,
                compress_vlmetalayer_content_with_cparams(content, &params)?,
            )),
            None => None,
        };
        self.validate_vlmetalayer_addition(name, content)?;
        let mut vlmetalayers = self.vlmetalayers.clone();
        let mut vlmetalayer_encoded = self.encoded_vlmetalayers();
        vlmetalayers.push(Metalayer {
            name: name.to_string(),
            content: content.to_vec(),
        });
        vlmetalayer_encoded.push(encoded);
        let idx = vlmetalayers.len() - 1;
        self.commit_metalayer_state(self.metalayers.clone(), vlmetalayers, vlmetalayer_encoded)?;
        Ok(idx)
    }

    /// C-style variable-length metalayer update: returns the existing
    /// frame-order index, or a negative `BLOSC2_ERROR_*` code.
    pub fn vlmeta_update_c(&mut self, name: &str, content: &[u8]) -> i32 {
        match self.update_vlmetalayer_index_c(name, content, None) {
            Ok(idx) => idx as i32,
            Err(err) => metalayer_error_code(err),
        }
    }

    fn update_vlmetalayer_index_c(
        &mut self,
        name: &str,
        content: &[u8],
        cparams: Option<CParams>,
    ) -> Result<usize, &'static str> {
        validate_vlmetalayer_name(name)?;
        if content.len() > BLOSC2_MAX_BUFFERSIZE as usize {
            return Err("VL-metalayer content too large");
        }
        let pos = self
            .vlmetalayers
            .iter()
            .position(|layer| layer.name == name)
            .ok_or("VL-metalayer does not exist")?;
        let encoded = match cparams {
            Some(params) => Some(EncodedVlMetalayer::new(
                content,
                compress_vlmetalayer_content_with_cparams(content, &params)?,
            )),
            None => None,
        };
        self.validate_vlmetalayer_update(pos, content, encoded.as_ref())?;

        let mut vlmetalayers = self.vlmetalayers.clone();
        let mut vlmetalayer_encoded = self.encoded_vlmetalayers();
        vlmetalayers[pos].content.clear();
        vlmetalayers[pos].content.extend_from_slice(content);
        vlmetalayer_encoded[pos] = encoded;
        self.commit_metalayer_state(self.metalayers.clone(), vlmetalayers, vlmetalayer_encoded)?;
        Ok(pos)
    }

    /// C-style variable-length metalayer delete: returns the remaining
    /// VL-metalayer count, or a negative `BLOSC2_ERROR_*` code.
    pub fn vlmeta_delete_c(&mut self, name: &str) -> i32 {
        if validate_vlmetalayer_name(name).is_err() {
            return BLOSC2_ERROR_INVALID_PARAM;
        }
        match self.try_remove_vlmetalayer(name) {
            Ok(Some(_)) => self.vlmetalayers.len() as i32,
            Ok(None) => BLOSC2_ERROR_NOT_FOUND,
            Err(err) => schunk_error_code(err),
        }
    }

    /// C-style variable-length metalayer names query: returns `(count, names)`.
    pub fn vlmeta_get_names_c(&self) -> (i32, Vec<&str>) {
        (self.vlmetalayers.len() as i32, self.vlmetalayer_names())
    }

    /// Copy the VL-metalayers to a new schunk in memory, which is useless after an error.
    pub(crate) fn copy_vlmetalayers_to(&self, dst: &mut Schunk) -> Result<(), &'static str> {
        for (idx, layer) in self.vlmetalayers.iter().enumerate() {
            let encoded = match self.encoded_vlmetalayer(idx) {
                Some(encoded) => encoded.clone(),
                None => {
                    if dst
                        .vlmetalayers
                        .iter()
                        .any(|other| other.name == layer.name)
                    {
                        return Err("VL-metalayer already exists");
                    }
                    let bytes = compress_vlmetalayer_content(&layer.content)?;
                    EncodedVlMetalayer::new(&layer.content, bytes)
                }
            };
            dst.vlmetalayers.push(layer.clone());
            dst.vlmetalayer_encoded.push(Some(encoded));
        }
        if dst.vlmetalayers.len() > BLOSC2_MAX_VLMETALAYERS {
            return Err("Too many VL-metalayers");
        }
        // This looks at the content of all layers, so only do it once.
        validate_vlmetalayers_encoded_size_parts(dst.vlmetalayer_encoded_sizes())
    }

    /// Compressed content of VL-metalayer `idx` if it is known. The layers are
    /// public, so they may have been edited, added or removed since.
    fn encoded_vlmetalayer(&self, idx: usize) -> Option<&EncodedVlMetalayer> {
        let content = &self.vlmetalayers.get(idx)?.content;
        let encoded = self.vlmetalayer_encoded.get(idx)?.as_ref()?;
        (encoded.source.0 == content.len()
            && encoded.source == EncodedVlMetalayer::fingerprint(content))
        .then_some(encoded)
    }

    /// [`Self::encoded_vlmetalayer`] of all layers.
    fn encoded_vlmetalayers(&self) -> Vec<Option<EncodedVlMetalayer>> {
        (0..self.vlmetalayers.len())
            .map(|idx| self.encoded_vlmetalayer(idx).cloned())
            .collect()
    }

    fn vlmetalayer_encoded_sizes(&self) -> impl Iterator<Item = (&str, usize)> {
        self.vlmetalayers.iter().enumerate().map(|(idx, layer)| {
            let len = self.encoded_vlmetalayer(idx).map_or_else(
                || {
                    compress_vlmetalayer_content(&layer.content)
                        .map(|compressed| compressed.len())
                        .unwrap_or(usize::MAX)
                },
                |encoded| encoded.bytes.len(),
            );
            (layer.name.as_str(), len)
        })
    }

    /// Return decompressed bytes spanning the whole super-chunk.
    pub fn decompress_all(&self) -> Result<Vec<u8>, &'static str> {
        let capacity = usize::try_from(self.nbytes).map_err(|_| "Invalid schunk nbytes")?;
        let chunks = self.chunk_snapshot(None)?;
        // A small damaged frame can claim an enormous size, so reserve it first.
        let mut out = output_with_capacity(capacity)?;
        if let Some((pool, _)) = compress::thread_pool_for_jobs(self.dparams.nthreads, chunks.len())
        {
            let mut reader = chunks.reader();
            reader.dparams.nthreads = 1;
            // One copy per thread that gets some work.
            let readers: Vec<Mutex<Option<ChunkReader<'_>>>> = (0..pool.current_num_threads())
                .map(|_| Mutex::new(None))
                .collect();
            // Hold only some of the chunks at a time beside the output.
            let batch = (4 * pool.current_num_threads()).max(chunks.len() / 16);
            for start in (0..chunks.len()).step_by(batch) {
                let end = chunks.len().min(start + batch);
                let decompressed: Vec<Vec<u8>> = pool.install(|| {
                    (start..end)
                        .into_par_iter()
                        .map(|idx| {
                            let own = rayon::current_thread_index().and_then(|id| readers.get(id));
                            match own.map(Mutex::try_lock) {
                                Some(Ok(mut own)) => {
                                    own.get_or_insert_with(|| reader.clone()).read(idx)
                                }
                                // A postfilter that uses rayon can get here again.
                                _ => reader.clone().read(idx),
                            }
                        })
                        .collect::<Result<_, _>>()
                })?;
                for chunk in decompressed {
                    out.extend(chunk);
                }
            }
            return Ok(out);
        }
        let mut reader = chunks.reader();
        for idx in 0..chunks.len() {
            out.extend(reader.read(idx)?);
        }
        Ok(out)
    }

    /// Read a byte slice spanning one or more chunks.
    pub fn get_slice(&self, start: usize, len: usize) -> Result<Vec<u8>, &'static str> {
        let chunks = self.chunk_snapshot(None)?;
        // Only headers are read before the bounds are known to be right.
        let slice = chunks.locate_slice(start, len)?;
        chunks.read_slice(&slice)
    }

    /// Read an item slice `[start, stop)` using `self.cparams.typesize`.
    pub fn get_slice_items(&self, start: usize, stop: usize) -> Result<Vec<u8>, &'static str> {
        let (byte_start, byte_len) =
            item_slice_to_byte_range(start, stop, self.cparams.typesize as usize)?;
        self.get_slice(byte_start, byte_len)
    }

    /// Read single items, one after another in the order of `coords`. These count items of
    /// `self.cparams.typesize` bytes; they can be unsorted, and repeated.
    ///
    /// Only the blocks with these items are decompressed.
    pub fn get_sparse_items(&self, coords: &[i64]) -> Result<Vec<u8>, &'static str> {
        let items = SparseItems::new(coords, self.cparams.typesize)?;
        let chunks = self.chunk_snapshot(None)?;
        let located = chunks.locate_items(&items, None)?;
        let nbytes = items.nbytes()?;
        let mut out = output_with_capacity(nbytes)?;
        out.resize(nbytes, 0);
        self.read_sparse(&items, &located, &chunks.reader(), &mut out)?;
        Ok(out)
    }

    /// [`Self::get_sparse_items`] of an array, for which all chunks must have `chunk_nbytes`.
    pub(crate) fn sparse_items_of_array(
        &self,
        coords: &[i64],
        chunk_nbytes: usize,
        out: &mut [u8],
    ) -> Result<(), &'static str> {
        let items = SparseItems::new(coords, self.cparams.typesize)?;
        let chunks = self.chunk_snapshot(None)?;
        let located = chunks.locate_items(&items, Some(chunk_nbytes))?;
        self.read_sparse(&items, &located, &chunks.unmasked_reader(), out)
    }

    /// Read `items` into `out`, which must have room for them.
    fn read_sparse(
        &self,
        items: &SparseItems,
        located: &[SparseChunk],
        reader: &ChunkReader<'_>,
        out: &mut [u8],
    ) -> Result<(), &'static str> {
        let out = out
            .get_mut(..items.nbytes()?)
            .ok_or("Sparse items destination too small")?;
        let mut reader = reader.clone();
        let pool = compress::thread_pool_for_jobs(self.dparams.nthreads, located.len());
        let Some((pool, _)) = pool else {
            for chunk in located {
                items.place(chunk, &reader.read_items(items, chunk)?, out);
            }
            return Ok(());
        };
        reader.dparams.nthreads = 1;
        // The copies are as large as the output, so hold only some of them.
        let batch = (4 * pool.current_num_threads()).max(located.len() / 16);
        for located in located.chunks(batch) {
            let copied: Vec<Vec<u8>> = pool.install(|| {
                located
                    .par_iter()
                    .map_init(
                        || reader.clone(),
                        |reader, chunk| reader.read_items(items, chunk),
                    )
                    .collect::<Result<_, _>>()
            })?;
            for (chunk, copied) in located.iter().zip(&copied) {
                items.place(chunk, copied, out);
            }
        }
        Ok(())
    }

    /// Overwrite a byte slice spanning one or more chunks.
    ///
    /// The replacement length defines the slice length; chunk boundaries and
    /// uncompressed chunk sizes are preserved.
    pub fn set_slice(&mut self, start: usize, data: &[u8]) -> Result<(), &'static str> {
        if self.has_shared_chunks() {
            return self.mutate_shared(|schunk| schunk.set_slice(start, data));
        }
        let chunks = self.chunk_snapshot(None)?;
        let slice = chunks.locate_slice(start, data.len())?;
        let end = slice.end;
        if data.is_empty() {
            return Ok(());
        }
        if self.vlblocks {
            return Err("Cannot set byte slices on VL-block chunks");
        }

        let mut reader = chunks.unmasked_reader();
        let mut writer = self.chunk_writer();
        let mut replacements = Vec::new();
        let mut replacement_pos = 0usize;
        let mut chunk_start = slice.first_start;

        for idx in slice.chunks {
            let chunk = chunks.chunk(idx)?;
            let (chunk_nbytes, _, _) = compress::chunk_sizes(chunk)?;
            let chunk_end = chunk_start
                .checked_add(chunk_nbytes)
                .ok_or("Slice offset overflow")?;
            if chunk_end > start && chunk_start < end {
                let local_start = start.saturating_sub(chunk_start);
                let local_end = end.min(chunk_end) - chunk_start;
                let copy_len = local_end - local_start;
                let replacement = &data[replacement_pos..replacement_pos + copy_len];
                replacement_pos += copy_len;

                writer.cparams.nchunk = idx as i64;
                if let Some(chunk) = compress::replace_aligned_blocks_with_user_data(
                    chunk,
                    local_start,
                    replacement,
                    &writer.cparams,
                    writer.decode_user_data,
                )? {
                    replacements.push((idx, chunk));
                } else {
                    let mut chunk_data = reader.read(idx)?;
                    chunk_data[local_start..local_end].copy_from_slice(replacement);
                    replacements.push((idx, writer.compress(idx, &chunk_data)?));
                }
            }
            if chunk_end >= end {
                break;
            }
            chunk_start = chunk_end;
        }

        if replacement_pos != data.len() {
            return Err("Slice range out of bounds");
        }

        let mut persistent_offsets = self.frame_offsets.as_ref().and_then(|offsets| {
            if self.storage != FrameStorage::Sparse || offsets.len() != chunks.len() {
                return None;
            }
            Some(offsets.clone())
        });
        if let Some(offsets) = persistent_offsets.as_mut() {
            let mut ids = SparseChunkIds::default();
            for (idx, chunk) in &replacements {
                let old_offset = offsets[*idx];
                offsets[*idx] = ids
                    .offset_for_chunk(offsets, chunk, Some(old_offset))
                    .ok_or("Sparse frame chunk ID overflow")?;
            }
        }
        self.commit_replaced_chunks(replacements, persistent_offsets, false)
    }

    /// Overwrite an item slice `[start, stop)` using `self.cparams.typesize`.
    pub fn set_slice_items(
        &mut self,
        start: usize,
        stop: usize,
        data: &[u8],
    ) -> Result<(), &'static str> {
        let (byte_start, byte_len) =
            item_slice_to_byte_range(start, stop, self.cparams.typesize as usize)?;
        if data.len() != byte_len {
            return Err("Slice data size does not match item range");
        }
        self.set_slice(byte_start, data)
    }

    /// Reorder chunks according to a permutation of current indices.
    pub fn reorder_chunks(&mut self, order: &[i64]) -> Result<(), &'static str> {
        if self.is_view_of_attached_frame() {
            return Err("Cannot reorder chunks through a view of a file-backed array");
        }
        if self.has_shared_chunks() {
            return self.mutate_shared(|schunk| schunk.reorder_chunks(order));
        }
        if order.len() != self.chunks.len() {
            return Err("Invalid chunk permutation");
        }
        let mut seen = vec![false; order.len()];
        for &idx in order {
            let seen = usize::try_from(idx).ok().and_then(|idx| seen.get_mut(idx));
            if seen.is_none_or(|seen| std::mem::replace(seen, true)) {
                return Err("Invalid chunk permutation");
            }
        }

        // The chunks are moved, not copied. Only a damaged one can give an error from here on.
        let reorder = |mut chunks: Vec<Vec<u8>>| -> Vec<_> {
            let take = |&idx: &i64| std::mem::take(&mut chunks[idx as usize]);
            order.iter().map(take).collect()
        };
        let persistent_offsets = self.persistent_offsets_after_reorder(order);
        if !self.has_only_own_chunks() || persistent_offsets.is_some() {
            let reordered = reorder(self.active_chunks_snapshot());
            self.commit_chunk_state_with_offsets(reordered, None, persistent_offsets)?;
            self.layout_changes += 1;
            return Ok(());
        }
        // This also counts chunks that were edited directly.
        let reordered = reorder(std::mem::take(&mut self.chunks));
        let mut staged = self.detached_with_chunks(reordered);
        staged.storage = self.storage;
        if let Err(err) = staged.recompute_metadata_from_current_chunks() {
            self.chunks = vec![Vec::new(); order.len()];
            for (&idx, chunk) in order.iter().zip(staged.chunks) {
                self.chunks[idx as usize] = chunk;
            }
            return Err(err);
        }
        self.adopt_staged_chunk_state(staged);
        self.layout_changes += 1;
        Ok(())
    }

    /// C-style `blosc2_schunk_reorder_offsets` adapter.
    pub fn reorder_offsets_c(&mut self, order: &[i64]) -> i32 {
        self.reorder_chunks(order)
            .map(|()| BLOSC2_ERROR_SUCCESS)
            .unwrap_or_else(schunk_error_code)
    }

    /// Return compressed chunk offsets relative to the frame data section.
    pub fn chunk_offsets(&self) -> Vec<u64> {
        self.publish_direct_edits(None, false);
        let table = self
            .shared_chunks_handle()
            .map(|handle| Arc::clone(&lock_recovering(&handle.backing.state).table));
        // Borrowed also from the shared table, since only their headers matter.
        let chunks: Vec<&[u8]> = match &table {
            Some(table) => table.iter().map(|chunk| chunk.as_slice()).collect(),
            None => self.chunks.iter().map(Vec::as_slice).collect(),
        };
        let mut offsets = Vec::with_capacity(chunks.len());
        let special_typesize = frame::special_offset_typesize(self, self.chunksize as i32);
        let mut offset = 0u64;
        for chunk in chunks {
            if let Some(special) = frame::special_offset_for_chunk(chunk, special_typesize) {
                offsets.push(special);
                continue;
            }
            offsets.push(offset);
            offset = offset
                .saturating_add(frame::stored_frame_chunk_len(chunk, special_typesize) as u64);
        }
        offsets
    }

    /// C-name-style frame offsets accessor. Like in C, offsets that stand for
    /// special chunks have the top bit set, so they are negative.
    pub fn frame_get_offsets(&self) -> Result<Vec<i64>, &'static str> {
        let offsets = match &self.frame_offsets {
            Some(offsets) if !self.has_shared_chunks() => offsets.clone(),
            _ => self.chunk_offsets(),
        };
        Ok(offsets.into_iter().map(|offset| offset as i64).collect())
    }

    /// Return the chunk indexes touched by the half-open byte slice `start..stop`.
    pub fn get_slice_nchunks(&self, start: usize, stop: usize) -> Result<Vec<i64>, &'static str> {
        if stop < start {
            return Err("Invalid slice bounds");
        }
        let range = self.chunk_range_for_byte_slice(start, stop - start)?;
        range
            .map(|idx| i64::try_from(idx).map_err(|_| "Chunk index too large"))
            .collect()
    }

    /// Return the chunk index range touched by a byte slice.
    pub fn chunk_range_for_byte_slice(
        &self,
        start: usize,
        len: usize,
    ) -> Result<std::ops::Range<usize>, &'static str> {
        let chunks = self.chunk_snapshot(None)?;
        let slice = chunks.locate_slice(start, len)?;
        if len > 0 {
            return Ok(slice.chunks);
        }
        let mut offset = 0usize;
        for idx in 0..chunks.len() {
            let (nbytes, _, _) = compress::chunk_sizes(chunks.chunk(idx)?)?;
            let next_offset = offset.checked_add(nbytes).ok_or("Slice offset overflow")?;
            if start == offset {
                return Ok(idx..idx);
            }
            if start < next_offset {
                return Ok(idx..idx + 1);
            }
            offset = next_offset;
        }
        Ok(chunks.len()..chunks.len())
    }

    fn recompute_metadata_from_current_chunks(&mut self) -> Result<(), &'static str> {
        self.frame_offsets = None;
        self.attached_frame_len = None;
        let mut nbytes = 0i64;
        let mut cbytes = 0i64;
        let mut vlblocks = false;

        for chunk in &self.chunks {
            let header = ChunkHeader::read(chunk)?;
            vlblocks |= header.vl_blocks();
            let (chunk_nbytes, chunk_cbytes, _) = compress::chunk_sizes(chunk)?;
            nbytes = nbytes
                .checked_add(chunk_nbytes as i64)
                .ok_or("Schunk nbytes overflow")?;
            cbytes = cbytes
                .checked_add(chunk_cbytes as i64)
                .ok_or("Schunk cbytes overflow")?;
        }

        self.nbytes = nbytes;
        self.cbytes = cbytes;
        self.counted_chunks = self.chunks.len();
        self.regular_nbytes = 0;
        if self.chunks.is_empty() {
            self.variable_chunks = false;
            self.vlblocks = false;
        } else if vlblocks {
            self.chunksize = 0;
            self.variable_chunks = true;
            self.vlblocks = true;
        } else {
            self.chunksize = fixed_tail_chunksize(&self.chunks)?;
            self.regular_nbytes = self.chunksize;
            self.variable_chunks = self.chunksize == 0;
            self.vlblocks = false;
        }
        Ok(())
    }

    fn commit_chunk_state(
        &mut self,
        chunks: Vec<Vec<u8>>,
        empty_chunksize: Option<usize>,
    ) -> Result<(), &'static str> {
        self.commit_chunk_state_with_offsets(chunks, empty_chunksize, None)
    }

    fn commit_chunk_state_with_offsets(
        &mut self,
        chunks: Vec<Vec<u8>>,
        empty_chunksize: Option<usize>,
        persistent_offsets: Option<Vec<u64>>,
    ) -> Result<(), &'static str> {
        self.commit_chunk_state_with_offsets_forced_variable(
            chunks,
            empty_chunksize,
            persistent_offsets,
            false,
        )
    }

    fn commit_chunk_state_with_offsets_forced_variable(
        &mut self,
        chunks: Vec<Vec<u8>>,
        empty_chunksize: Option<usize>,
        persistent_offsets: Option<Vec<u64>>,
        force_variable_chunksize: bool,
    ) -> Result<(), &'static str> {
        self.commit_chunk_state_with_offsets_forced_variable_and_append_check(
            chunks,
            empty_chunksize,
            persistent_offsets,
            force_variable_chunksize,
            None,
        )
    }

    fn commit_chunk_state_with_offsets_forced_variable_and_append_check(
        &mut self,
        chunks: Vec<Vec<u8>>,
        empty_chunksize: Option<usize>,
        persistent_offsets: Option<Vec<u64>>,
        force_variable_chunksize: bool,
        attached_append_check: Option<AttachedFrameAppendCheck>,
    ) -> Result<(), &'static str> {
        let mut staged = self.detached_with_chunks(chunks);
        staged.storage = self.storage;
        staged.attached_frame = self.attached_frame.clone();
        staged.recompute_metadata_from_current_chunks()?;
        if staged.chunks.is_empty() {
            if let Some(chunksize) = empty_chunksize {
                staged.chunksize = chunksize;
            }
        } else if force_variable_chunksize {
            staged.chunksize = 0;
            staged.variable_chunks = true;
        }
        staged.frame_offsets = persistent_offsets
            .and_then(|offsets| frame::normalized_sparse_offsets(&staged, &offsets));
        if let Some(check) = attached_append_check {
            validate_attached_frame_append(check)?;
        }
        self.persist_view_chunks(&staged.chunks)?;
        staged.persist_attached_frame(self.append_state.as_ref())?;
        self.adopt_staged_chunk_state(staged);
        Ok(())
    }

    fn commit_replaced_chunk(
        &mut self,
        idx: usize,
        chunk: Vec<u8>,
        persistent_offsets: Option<Vec<u64>>,
        force_variable_chunksize: bool,
    ) -> Result<(), &'static str> {
        self.commit_replaced_chunks(
            vec![(idx, chunk)],
            persistent_offsets,
            force_variable_chunksize,
        )
    }

    /// Whether nothing but `self.chunks` holds the chunks, so that they can be
    /// moved around and moved back after an error.
    fn has_only_own_chunks(&self) -> bool {
        self.attached_frame.is_none()
            && self.view_parent_frame.is_none()
            && !self.has_shared_chunks()
    }

    /// Uncompressed size of all chunks but the last one, which is not larger. `None` if
    /// they differ, or after a direct edit that is easily noticed.
    fn regular_chunk_size(&self) -> Option<usize> {
        let size = self.regular_nbytes;
        if size == 0 || self.counted_chunks != self.chunks.len() {
            return None;
        }
        let (last, others) = self.chunks.split_last()?;
        let last_nbytes = compress::chunk_sizes(last).ok()?.0;
        let nbytes = size.checked_mul(others.len())?.checked_add(last_nbytes)?;
        (last_nbytes <= size && i64::try_from(nbytes) == Ok(self.nbytes)).then_some(size)
    }

    /// The [`Self::regular_chunk_size`], or 0 for VL-block chunks, if a change can update
    /// the totals of this schunk without looking at the chunks that stay. That needs
    /// a plain one in memory, with some chunks.
    fn known_layout(&self) -> Option<usize> {
        if self.chunks.len() < 2 || !self.can_append_memory_chunk_fast() {
            return None;
        }
        match self.vlblocks {
            true => Some(0),
            false => self.regular_chunk_size(),
        }
    }

    /// Sizes of a chunk, `None` if it does not fit in the [`Self::known_layout`] `size`.
    fn sizes_in_layout(&self, chunk: &[u8], size: usize, is_last: bool) -> Option<(i64, i64)> {
        if ChunkHeader::read(chunk).ok()?.vl_blocks() != self.vlblocks {
            return None;
        }
        let (nbytes, cbytes, _) = compress::chunk_sizes(chunk).ok()?;
        let fits = self.vlblocks || nbytes == size || is_last && nbytes < size;
        fits.then_some((nbytes as i64, cbytes as i64))
    }

    /// Totals after replacing chunks, if the [`Self::known_layout`] stays the same.
    fn totals_after_updates(&self, updates: &[(usize, Vec<u8>)]) -> Option<(i64, i64)> {
        let size = self.known_layout()?;
        let mut totals = (self.nbytes, self.cbytes);
        for (idx, chunk) in updates {
            let is_last = idx + 1 == self.chunks.len();
            let old = self.sizes_in_layout(&self.chunks[*idx], size, is_last)?;
            let new = self.sizes_in_layout(chunk, size, is_last)?;
            totals.0 = totals.0.checked_add(new.0 - old.0)?;
            totals.1 = totals.1.checked_add(new.1 - old.1)?;
        }
        Some(totals)
    }

    /// Totals after inserting a chunk, if the [`Self::known_layout`] stays the same.
    fn totals_after_insert(&self, idx: usize, chunk: &[u8]) -> Option<(i64, i64)> {
        let size = self.known_layout()?;
        let is_last = idx == self.chunks.len();
        if is_last {
            self.sizes_in_layout(self.chunks.last()?, size, false)?;
        }
        let (nbytes, cbytes) = self.sizes_in_layout(chunk, size, is_last)?;
        Some((
            self.nbytes.checked_add(nbytes)?,
            self.cbytes.checked_add(cbytes)?,
        ))
    }

    /// Note a change of the chunks that kept the [`Self::known_layout`].
    fn set_totals(&mut self, (nbytes, cbytes): (i64, i64)) {
        self.nbytes = nbytes;
        self.cbytes = cbytes;
        self.counted_chunks = self.chunks.len();
        self.attached_frame_len = None;
    }

    /// Set what [`Self::recompute_metadata_from_current_chunks`] would find.
    fn set_known_chunksize(&mut self, force_variable_chunksize: bool) {
        self.chunksize = match force_variable_chunksize {
            true => 0,
            false => self.regular_nbytes,
        };
        self.variable_chunks = self.chunksize == 0;
    }

    /// Make `chunks`, taken out of `self.chunks` and with one added or removed,
    /// the new ones. `finish` can change the state computed for them. Gives the
    /// chunks back after an error.
    fn commit_own_chunks(
        &mut self,
        chunks: Vec<Vec<u8>>,
        finish: impl FnOnce(&mut Self),
    ) -> Result<(), (&'static str, Vec<Vec<u8>>)> {
        let mut staged = self.detached_with_chunks(chunks);
        if let Err(err) = staged.recompute_metadata_from_current_chunks() {
            return Err((err, staged.chunks));
        }
        finish(&mut staged);
        let layout_changes = self.layout_changes + 1;
        self.adopt_staged_chunk_state(staged);
        self.layout_changes = layout_changes;
        Ok(())
    }

    fn commit_inserted_chunk(
        &mut self,
        idx: usize,
        chunk: Vec<u8>,
        persistent_offsets: Option<Vec<u64>>,
        force_variable_chunksize: bool,
    ) -> Result<(), &'static str> {
        if !self.has_only_own_chunks() || persistent_offsets.is_some() {
            let mut chunks = self.active_chunks_snapshot();
            chunks.insert(idx, chunk);
            return self.commit_chunk_state_with_offsets_forced_variable(
                chunks,
                None,
                persistent_offsets,
                force_variable_chunksize,
            );
        }
        if let Some(totals) = self.totals_after_insert(idx, &chunk) {
            self.chunks.insert(idx, chunk);
            self.set_totals(totals);
            self.set_known_chunksize(force_variable_chunksize);
            self.layout_changes += 1;
            return Ok(());
        }
        let mut chunks = std::mem::take(&mut self.chunks);
        chunks.insert(idx, chunk);
        let force_variable = |staged: &mut Self| {
            if force_variable_chunksize {
                staged.chunksize = 0;
                staged.variable_chunks = true;
            }
        };
        self.commit_own_chunks(chunks, force_variable)
            .map_err(|(err, mut chunks)| {
                chunks.remove(idx);
                self.chunks = chunks;
                err
            })
    }

    /// Replace the given chunks. In memory this does not copy the other ones.
    fn commit_replaced_chunks(
        &mut self,
        updates: Vec<(usize, Vec<u8>)>,
        persistent_offsets: Option<Vec<u64>>,
        force_variable_chunksize: bool,
    ) -> Result<(), &'static str> {
        if updates.iter().any(|(idx, _)| *idx >= self.chunks.len()) {
            return Err("Chunk index out of range");
        }
        if self.attached_frame.is_some()
            || self.view_parent_frame.is_some()
            || persistent_offsets.is_some()
        {
            let mut chunks = self.active_chunks_snapshot();
            for (idx, chunk) in updates {
                chunks[idx] = chunk;
            }
            return self.commit_chunk_state_with_offsets_forced_variable(
                chunks,
                None,
                persistent_offsets,
                force_variable_chunksize,
            );
        }
        if let Some(totals) = self.totals_after_updates(&updates) {
            for (idx, chunk) in updates {
                self.chunks[idx] = chunk;
            }
            self.set_totals(totals);
            self.set_known_chunksize(force_variable_chunksize);
            return Ok(());
        }
        // The other chunks may have been edited directly, so take all headers.
        let chunks = std::mem::take(&mut self.chunks);
        let mut staged = self.detached_with_chunks(chunks);
        let mut replaced = Vec::with_capacity(updates.len());
        for (idx, chunk) in updates {
            replaced.push((idx, std::mem::replace(&mut staged.chunks[idx], chunk)));
        }
        if let Err(err) = staged.recompute_metadata_from_current_chunks() {
            for (idx, chunk) in replaced.into_iter().rev() {
                staged.chunks[idx] = chunk;
            }
            self.chunks = staged.chunks;
            return Err(err);
        }
        if force_variable_chunksize {
            staged.chunksize = 0;
            staged.variable_chunks = true;
        }
        // Not an added or removed chunk.
        let layout_changes = self.layout_changes;
        self.adopt_staged_chunk_state(staged);
        self.layout_changes = layout_changes;
        Ok(())
    }

    /// Take over the chunk state of a staged schunk that was already persisted.
    fn adopt_staged_chunk_state(&mut self, mut staged: Self) {
        debug_assert!(!self.has_shared_chunks());
        if staged.chunks.len() != self.chunks.len() {
            self.layout_changes += 1;
        }
        self.chunks = std::mem::take(&mut staged.chunks);
        self.borrowed_frame = None;
        self.chunksize = staged.chunksize;
        self.nbytes = staged.nbytes;
        self.cbytes = staged.cbytes;
        self.storage = staged.storage;
        self.frame_offsets = staged.frame_offsets;
        self.attached_frame_len = staged.attached_frame_len;
        self.attached_frame = staged.attached_frame;
        self.variable_chunks = staged.variable_chunks;
        self.vlblocks = staged.vlblocks;
        self.counted_chunks = staged.counted_chunks;
        self.regular_nbytes = staged.regular_nbytes;
        self.attached_file = staged.attached_file;
        self.append_state = staged.append_state;
    }

    /// Add `new` chunks, and put `metadata` in place, by writing only what is new
    /// to the attached frame. A contiguous frame gets the chunks in place of the
    /// old offsets and trailer, which follow them again; the header is written
    /// last. A sparse one gets new chunk files and then another index file.
    ///
    /// Returns false, without any change, whenever the frame may not be exactly
    /// what this schunk last wrote or more of it has to change. The caller then
    /// replaces the whole frame. An error leaves everything as it was too.
    fn append_in_place(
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

    fn swap_metadata(&mut self, metadata: &mut Option<FrameMetadata>) {
        if let Some((metalayers, vlmetalayers, encoded)) = metadata {
            std::mem::swap(&mut self.metalayers, metalayers);
            std::mem::swap(&mut self.vlmetalayers, vlmetalayers);
            std::mem::swap(&mut self.vlmetalayer_encoded, encoded);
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
    fn remember_for_append(&mut self) {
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

    fn commit_chunk_state_with_offsets_preserving_chunksize(
        &mut self,
        chunks: Vec<Vec<u8>>,
        persistent_offsets: Option<Vec<u64>>,
        chunksize: usize,
        variable_chunks: bool,
    ) -> Result<(), &'static str> {
        let mut staged = self.detached_with_chunks(chunks);
        staged.storage = self.storage;
        staged.attached_frame = self.attached_frame.clone();
        staged.recompute_metadata_from_current_chunks()?;
        staged.chunksize = chunksize;
        staged.variable_chunks = !staged.chunks.is_empty() && variable_chunks;
        staged.frame_offsets = persistent_offsets
            .and_then(|offsets| frame::normalized_sparse_offsets(&staged, &offsets));
        self.persist_view_chunks(&staged.chunks)?;
        staged.persist_attached_frame(self.append_state.as_ref())?;
        self.adopt_staged_chunk_state(staged);
        Ok(())
    }

    fn append_forces_variable_chunksize(&self, chunk: &[u8]) -> Result<bool, &'static str> {
        if self.chunksize == 0 || self.active_chunks_len() == 0 {
            return Ok(false);
        }
        let chunks = self.active_chunks();
        let Some(last) = chunks.last() else {
            return Ok(false);
        };
        let (last_nbytes, _, _) = compress::chunk_sizes(last)?;
        let (chunk_nbytes, _, _) = compress::chunk_sizes(chunk)?;
        Ok(last_nbytes < self.chunksize || chunk_nbytes > self.chunksize)
    }

    fn insert_forces_variable_chunksize(
        &self,
        idx: usize,
        chunk: &[u8],
    ) -> Result<bool, &'static str> {
        let active_len = self.active_chunks_len();
        if self.chunksize == 0 || active_len == 0 {
            return Ok(false);
        }
        let chunks = self.active_chunks();
        let Some(last) = chunks.last() else {
            return Ok(false);
        };
        let (last_nbytes, _, _) = compress::chunk_sizes(last)?;
        let (chunk_nbytes, _, _) = compress::chunk_sizes(chunk)?;
        Ok(last_nbytes < self.chunksize
            || chunk_nbytes > self.chunksize
            || (idx != active_len && chunk_nbytes != self.chunksize))
    }

    fn attached_frame_append_check(
        &self,
        chunk: &[u8],
    ) -> Result<Option<AttachedFrameAppendCheck>, &'static str> {
        if self.attached_frame.is_none() || self.active_chunks_len() == 0 || self.chunksize == 0 {
            return Ok(None);
        }
        let chunks = self.active_chunks();
        let Some(last) = chunks.last() else {
            return Ok(None);
        };
        let (old_last_nbytes, _, _) = compress::chunk_sizes(last)?;
        let (new_nbytes, _, _) = compress::chunk_sizes(chunk)?;
        Ok(Some(AttachedFrameAppendCheck {
            old_nbytes: self.nbytes,
            old_chunksize: self.chunksize,
            old_last_nbytes,
            new_nbytes,
        }))
    }

    fn update_forces_variable_chunksize(
        &self,
        idx: usize,
        chunk: &[u8],
    ) -> Result<bool, &'static str> {
        if self.chunksize == 0 {
            return Ok(false);
        }
        let (chunk_nbytes, _, _) = compress::chunk_sizes(chunk)?;
        Ok(chunk_nbytes > self.chunksize
            || (idx + 1 < self.active_chunks_len() && chunk_nbytes != self.chunksize))
    }

    /// Delete chunk `idx` by rewriting only the metadata of the attached frame,
    /// as C does. `chunks` are the remaining chunks; they are handed back when
    /// the frame does not hold exactly these and has to be written anew.
    fn commit_attached_contiguous_delete_preserving_data(
        &mut self,
        idx: usize,
        chunks: Vec<Vec<u8>>,
    ) -> Result<Option<Vec<Vec<u8>>>, &'static str> {
        let attached = self
            .attached_frame
            .clone()
            .ok_or("Failed to write attached frame")?;
        let mut offsets = self
            .frame_offsets
            .clone()
            .ok_or("Failed to write attached frame")?;
        if attached.storage != FrameStorage::Contiguous || idx >= offsets.len() {
            return Err("Failed to write attached frame");
        }
        offsets.remove(idx);

        let old_data_cbytes = self.cbytes;
        let old_chunksize = self.chunksize;
        let old_variable_chunks = self.variable_chunks;
        let mut staged = self.detached_with_chunks(chunks);
        staged.recompute_metadata_from_current_chunks()?;
        staged.chunksize = old_chunksize;
        staged.variable_chunks = !staged.chunks.is_empty() && old_variable_chunks;
        staged.cbytes = old_data_cbytes;
        staged.frame_offsets = Some(offsets);
        staged.attached_frame = Some(attached.clone());
        let saved = staged
            .write_attached_contiguous_delete_frame_at(&attached.path, attached.offset)
            .map_err(|_| "Failed to write attached frame")?;
        if !saved {
            return Ok(Some(staged.chunks));
        }

        self.adopt_staged_chunk_state(staged);
        Ok(None)
    }

    fn persistent_offsets_after_insert(&self, idx: usize, chunk: &[u8]) -> Option<Vec<u64>> {
        let offsets = self.frame_offsets.as_ref()?;
        if self.storage != FrameStorage::Sparse || offsets.len() != self.active_chunks_len() {
            return None;
        }
        let mut new_offsets = offsets.clone();
        new_offsets.insert(idx, self.next_sparse_offset_for_chunk(chunk, None)?);
        Some(new_offsets)
    }

    fn persistent_offsets_after_update(&self, idx: usize, chunk: &[u8]) -> Option<Vec<u64>> {
        let offsets = self.frame_offsets.as_ref()?;
        if self.storage != FrameStorage::Sparse || idx >= offsets.len() {
            return None;
        }
        let mut new_offsets = offsets.clone();
        let old_offset = new_offsets[idx];
        new_offsets[idx] = self.next_sparse_offset_for_chunk(chunk, Some(old_offset))?;
        Some(new_offsets)
    }

    fn persistent_offsets_after_delete(&self, idx: usize) -> Option<Vec<u64>> {
        let offsets = self.frame_offsets.as_ref()?;
        if self.storage != FrameStorage::Sparse || idx >= offsets.len() {
            return None;
        }
        let mut new_offsets = offsets.clone();
        new_offsets.remove(idx);
        Some(new_offsets)
    }

    fn persistent_offsets_after_reorder(&self, order: &[i64]) -> Option<Vec<u64>> {
        let offsets = self.frame_offsets.as_ref()?;
        if self.storage != FrameStorage::Sparse || offsets.len() != order.len() {
            return None;
        }
        let mut reordered = Vec::with_capacity(order.len());
        for &idx in order {
            let idx = usize::try_from(idx).ok()?;
            reordered.push(*offsets.get(idx)?);
        }
        Some(reordered)
    }

    fn next_sparse_offset_for_chunk(&self, chunk: &[u8], old_offset: Option<u64>) -> Option<u64> {
        SparseChunkIds::default().offset_for_chunk(self.frame_offsets.as_ref()?, chunk, old_offset)
    }

    fn active_metadata_snapshot(&self) -> Self {
        let mut snapshot = self.detached_with_chunks(self.active_chunks_snapshot());
        let _ = snapshot.recompute_metadata_from_current_chunks();
        snapshot
    }

    fn needs_active_metadata_snapshot(&self) -> bool {
        self.has_shared_chunks()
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
    fn borrowed_contiguous_frame(&self) -> Option<&[u8]> {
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

    fn detach_frame_metadata(&mut self) {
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

    fn attach_frame(&mut self, path: PathBuf, storage: FrameStorage) {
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
    fn persist_view_chunks(&self, chunks: &[Vec<u8>]) -> Result<(), &'static str> {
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
    fn persist_attached_frame(&mut self, old: Option<&AppendState>) -> Result<(), &'static str> {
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
    fn write_attached_contiguous_delete_frame_at(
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

    fn commit_metalayer_state(
        &mut self,
        metalayers: Vec<Metalayer>,
        vlmetalayers: Vec<Metalayer>,
        vlmetalayer_encoded: Vec<Option<EncodedVlMetalayer>>,
    ) -> Result<(), &'static str> {
        if self.is_view_of_attached_frame() {
            return Err("Cannot change metalayers through a view of a file-backed array");
        }
        if self.attached_frame.is_some() && self.has_shared_chunks() {
            // Views write to the same frame.
            return self.mutate_shared(|schunk| {
                schunk.commit_metalayer_state(metalayers, vlmetalayers, vlmetalayer_encoded)
            });
        }
        let Some(attached_frame) = self.attached_frame.clone() else {
            if self.borrowed_frame.is_some() {
                self.borrowed_frame = None;
                self.frame_offsets = None;
                // The frame also counted the data of chunks deleted from it. Small
                // changes only adjust the total from here on.
                let cbytes = self.chunks.iter().try_fold(0i64, |sum, chunk| {
                    sum.checked_add(compress::chunk_sizes(chunk).ok()?.1 as i64)
                });
                // Damaged chunks are reported by what needs them.
                self.cbytes = cbytes.unwrap_or(self.cbytes);
            }
            // The frame does not hold the new metalayers.
            self.attached_frame_len = None;
            self.metalayers = metalayers;
            self.vlmetalayers = vlmetalayers;
            self.vlmetalayer_encoded = vlmetalayer_encoded;
            return Ok(());
        };

        // Frames that are being appended to stay ready for that.
        let is_appending = self.append_state.is_some();
        if is_appending {
            let metadata = (
                metalayers.clone(),
                vlmetalayers.clone(),
                vlmetalayer_encoded.clone(),
            );
            if self.append_in_place(&mut Vec::new(), Some(metadata))? {
                return Ok(());
            }
        }

        let mut staged = self.clone();
        // The chunks are public, so the totals may be out of date.
        let mut nbytes = 0i64;
        for chunk in &staged.chunks {
            nbytes = nbytes
                .checked_add(compress::chunk_sizes(chunk)?.0 as i64)
                .ok_or("Schunk nbytes overflow")?;
        }
        if nbytes != staged.nbytes || staged.counted_chunks != staged.chunks.len() {
            staged.recompute_metadata_from_current_chunks()?;
        }
        staged.metalayers = metalayers.clone();
        staged.vlmetalayers = vlmetalayers.clone();
        staged.vlmetalayer_encoded = vlmetalayer_encoded.clone();
        staged.storage = self.storage;
        staged.attached_frame = Some(attached_frame);
        staged.persist_attached_frame(self.append_state.as_ref())?;

        self.metalayers = metalayers;
        self.vlmetalayers = vlmetalayers;
        self.vlmetalayer_encoded = vlmetalayer_encoded;
        self.chunksize = staged.chunksize;
        self.nbytes = staged.nbytes;
        self.variable_chunks = staged.variable_chunks;
        self.vlblocks = staged.vlblocks;
        self.counted_chunks = staged.counted_chunks;
        self.regular_nbytes = staged.regular_nbytes;
        self.cbytes = staged.cbytes;
        self.storage = staged.storage;
        self.frame_offsets = staged.frame_offsets;
        self.attached_frame_len = staged.attached_frame_len;
        self.attached_frame = staged.attached_frame;
        self.attached_file = staged.attached_file;
        self.append_state = staged.append_state;
        if is_appending {
            self.remember_for_append();
        }
        Ok(())
    }
}

/// C-name adapter for [`Schunk::append_chunk_c`].
///
/// A borrowed Rust slice cannot transfer ownership, so `copy=false` is modeled
/// by storing an owned copy. Use [`blosc2_schunk_append_chunk_owned`] for the
/// explicit Rust ownership-transfer path.
pub fn blosc2_schunk_append_chunk(schunk: &mut Schunk, chunk: &[u8], copy: bool) -> i64 {
    schunk.append_chunk_c(chunk, copy)
}

/// C-name owned-transfer adapter for [`Schunk::append_compressed_chunk_owned`].
///
/// This models C `copy=false` ownership transfer for callers that can pass a
/// Rust allocation into the schunk.
pub fn blosc2_schunk_append_chunk_owned(schunk: &mut Schunk, chunk: Vec<u8>) -> i64 {
    schunk
        .append_compressed_chunk_owned(chunk)
        .unwrap_or_else(|err| {
            i64::from(schunk_chunk_mutation_error_code(
                err,
                BLOSC2_ERROR_CHUNK_APPEND,
            ))
        })
}

/// C-style explicit-size adapter for [`Schunk::append_chunk_c`].
pub fn blosc2_schunk_append_chunk_c(
    schunk: &mut Schunk,
    chunk: &[u8],
    cbytes: i64,
    copy: bool,
) -> i64 {
    let chunk = match schunk_checked_buffer_prefix(chunk, cbytes) {
        Ok(chunk) => chunk,
        Err(code) => return i64::from(code),
    };
    blosc2_schunk_append_chunk(schunk, chunk, copy)
}

/// C-style constructor using defaults for omitted parameter blocks.
pub fn blosc2_schunk_new_c(
    cparams: Option<CParams>,
    dparams: Option<DParams>,
) -> (i32, Option<Schunk>) {
    (
        BLOSC2_ERROR_SUCCESS,
        Some(Schunk::new(
            cparams.unwrap_or_default(),
            dparams.unwrap_or_default(),
        )),
    )
}

/// Nullable lifecycle adapter for C API parity.
pub fn blosc2_schunk_free_c(_schunk: Option<Schunk>) -> i32 {
    BLOSC2_ERROR_SUCCESS
}

/// Rust-friendly alias for [`Schunk::from_contiguous_frame`].
pub fn blosc2_schunk_from_buffer_vec(frame: &[u8]) -> Result<Schunk, String> {
    Schunk::from_contiguous_frame(frame)
}

/// C-name adapter for [`Schunk::from_contiguous_frame`].
///
/// A borrowed Rust slice cannot transfer ownership like C `copy=false`, so
/// callers that need no-copy C ownership semantics must use
/// [`blosc2_schunk_from_buffer_owned`].
pub fn blosc2_schunk_from_buffer(frame: &[u8], len: i64, copy: bool) -> Result<Schunk, String> {
    if len < 0 {
        return Err("Invalid frame length".into());
    }
    let len = len as usize;
    if len > frame.len() {
        return Err("Invalid frame length".into());
    }
    let frame = &frame[..len];
    if let Some(frame_size) = frame::declared_frame_size(frame) {
        if frame_size != len {
            return Err("Invalid frame length".into());
        }
    }
    if copy {
        let mut schunk = Schunk::from_contiguous_frame(frame)?;
        schunk.detach_frame_metadata();
        Ok(schunk)
    } else {
        Err("copy=false requires owned frame buffer".into())
    }
}

/// C-name-style adapter for callers that can transfer frame buffer ownership.
pub fn blosc2_schunk_from_buffer_owned(
    mut frame: Vec<u8>,
    len: i64,
    copy: bool,
) -> Result<Schunk, String> {
    if len < 0 {
        return Err("Invalid frame length".into());
    }
    let len = len as usize;
    if len > frame.len() {
        return Err("Invalid frame length".into());
    }
    frame.truncate(len);
    if let Some(frame_size) = frame::declared_frame_size(&frame) {
        if frame_size != len {
            return Err("Invalid frame length".into());
        }
    }
    if copy {
        let mut schunk = Schunk::from_contiguous_frame(&frame)?;
        schunk.detach_frame_metadata();
        Ok(schunk)
    } else {
        Schunk::from_owned_contiguous_frame(frame)
    }
}

/// C-style status adapter for [`Schunk::from_contiguous_frame`].
pub fn blosc2_schunk_from_buffer_c(frame: &[u8], len: i64, copy: bool) -> (i32, Option<Schunk>) {
    if len < 0 {
        return (BLOSC2_ERROR_INVALID_PARAM, None);
    }
    match blosc2_schunk_from_buffer(frame, len, copy) {
        Ok(schunk) => (BLOSC2_ERROR_SUCCESS, Some(schunk)),
        Err(err) => (schunk_string_error_code(&err), None),
    }
}

/// C-style status adapter for [`blosc2_schunk_from_buffer_owned`].
pub fn blosc2_schunk_from_buffer_owned_c(
    frame: Vec<u8>,
    len: i64,
    copy: bool,
) -> (i32, Option<Schunk>) {
    if len < 0 {
        return (BLOSC2_ERROR_INVALID_PARAM, None);
    }
    match blosc2_schunk_from_buffer_owned(frame, len, copy) {
        Ok(schunk) => (BLOSC2_ERROR_SUCCESS, Some(schunk)),
        Err(err) => (schunk_string_error_code(&err), None),
    }
}

/// C-name adapter for lazy on-disk frame opening.
pub fn blosc2_schunk_open(path: &str) -> Result<LazySchunk, String> {
    Schunk::open_lazy_frame(path)
}

/// C-style status adapter for lazy on-disk frame opening.
pub fn blosc2_schunk_open_c(path: &str) -> (i32, Option<LazySchunk>) {
    match Schunk::open_lazy_frame(path) {
        Ok(schunk) => (BLOSC2_ERROR_SUCCESS, Some(schunk)),
        Err(err) => (schunk_string_error_code(&err), None),
    }
}

/// C-name adapter for lazy on-disk frame opening at an offset.
pub fn blosc2_schunk_open_offset(
    path: impl AsRef<Path>,
    offset: i64,
) -> Result<LazySchunk, String> {
    if offset < 0 {
        return Err("Invalid frame offset".into());
    }
    Schunk::open_lazy_frame_at(path, offset as u64)
}

/// C-style status adapter for lazy on-disk frame opening at an offset.
pub fn blosc2_schunk_open_offset_c(
    path: impl AsRef<Path>,
    offset: i64,
) -> (i32, Option<LazySchunk>) {
    let offset = match u64::try_from(offset) {
        Ok(offset) => offset,
        Err(_) => return (BLOSC2_ERROR_FILE_OPEN, None),
    };
    match Schunk::open_lazy_frame_at(path, offset) {
        Ok(schunk) => (BLOSC2_ERROR_SUCCESS, Some(schunk)),
        Err(err) => (schunk_string_error_code(&err), None),
    }
}

/// C-name-style lazy open helper for [`Schunk::open_lazy_frame`].
pub fn blosc2_schunk_open_lazy(path: impl AsRef<Path>) -> Result<LazySchunk, String> {
    Schunk::open_lazy_frame(path)
}

/// C-style status adapter for [`Schunk::open_lazy_frame`].
pub fn blosc2_schunk_open_lazy_c(path: impl AsRef<Path>) -> (i32, Option<LazySchunk>) {
    match Schunk::open_lazy_frame(path) {
        Ok(schunk) => (BLOSC2_ERROR_SUCCESS, Some(schunk)),
        Err(err) => (schunk_string_error_code(&err), None),
    }
}

/// C-name-style lazy offset open helper for [`Schunk::open_lazy_frame_at`].
pub fn blosc2_schunk_open_lazy_offset(
    path: impl AsRef<Path>,
    offset: i64,
) -> Result<LazySchunk, String> {
    if offset < 0 {
        return Err("Invalid frame offset".into());
    }
    Schunk::open_lazy_frame_at(path, offset as u64)
}

/// C-style status adapter for [`Schunk::open_lazy_frame_at`].
pub fn blosc2_schunk_open_lazy_offset_c(
    path: impl AsRef<Path>,
    offset: i64,
) -> (i32, Option<LazySchunk>) {
    let offset = match u64::try_from(offset) {
        Ok(offset) => offset,
        Err(_) => return (BLOSC2_ERROR_FILE_OPEN, None),
    };
    match Schunk::open_lazy_frame_at(path, offset) {
        Ok(schunk) => (BLOSC2_ERROR_SUCCESS, Some(schunk)),
        Err(err) => (schunk_string_error_code(&err), None),
    }
}

/// Rust-friendly alias for [`Schunk::to_contiguous_frame`].
pub fn blosc2_schunk_to_buffer_vec(schunk: &Schunk) -> Vec<u8> {
    schunk.to_contiguous_frame()
}

/// C-name adapter for [`Schunk::to_contiguous_frame`].
///
/// A schunk from [`Schunk::from_owned_contiguous_frame`] returns that frame
/// without a copy if nothing has changed. Unlike in C, finding that out compares
/// all chunks with the frame, so the time is linear in its size.
pub fn blosc2_schunk_to_buffer(schunk: &Schunk) -> (i64, Option<Cow<'_, [u8]>>, bool) {
    if validate_for_frame(schunk).is_err() {
        return (i64::from(BLOSC2_ERROR_INVALID_PARAM), None, false);
    }
    if let Some(frame) = schunk.borrowed_contiguous_frame() {
        return (
            i64::try_from(frame.len()).unwrap_or(i64::from(BLOSC2_ERROR_2GB_LIMIT)),
            Some(Cow::Borrowed(frame)),
            false,
        );
    }
    let frame = schunk.to_contiguous_frame();
    (
        i64::try_from(frame.len()).unwrap_or(i64::from(BLOSC2_ERROR_2GB_LIMIT)),
        Some(Cow::Owned(frame)),
        true,
    )
}

/// Check that chunks and metalayers can be written to a frame.
fn validate_for_frame(schunk: &Schunk) -> std::io::Result<()> {
    frame::validate_chunk_kinds(schunk)?;
    validate_c_frame_metalayers(schunk)
}

fn validate_c_frame_metalayers(schunk: &Schunk) -> std::io::Result<()> {
    if schunk.vlmetalayers.len() > BLOSC2_MAX_VLMETALAYERS {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "Too many VL-metalayers",
        ));
    }
    validate_metalayers_encoded_size(
        schunk
            .metalayers
            .iter()
            .map(|layer| (layer.name.as_str(), layer.content.as_slice())),
    )
    .and_then(|_| {
        validate_vlmetalayers_encoded_size_parts(schunk.vlmetalayer_size_bounds()).or_else(|_| {
            validate_vlmetalayers_encoded_size_parts(schunk.vlmetalayer_encoded_sizes())
        })
    })
    .map_err(|err| std::io::Error::new(std::io::ErrorKind::InvalidData, err))
}

fn schunk_file_write_error_code(err: &std::io::Error) -> i32 {
    match err.kind() {
        std::io::ErrorKind::NotFound | std::io::ErrorKind::PermissionDenied => {
            BLOSC2_ERROR_FILE_OPEN
        }
        std::io::ErrorKind::InvalidData => BLOSC2_ERROR_SCHUNK_COPY,
        _ => BLOSC2_ERROR_FILE_WRITE,
    }
}

/// C-name adapter for [`Schunk::write_contiguous_frame_file_len`].
pub fn blosc2_schunk_to_file(schunk: &Schunk, path: &str) -> i64 {
    schunk
        .write_contiguous_frame_file_len(path)
        .unwrap_or_else(|err| i64::from(schunk_file_write_error_code(&err)))
}

/// C-name adapter for [`Schunk::append_contiguous_frame_file`].
pub fn blosc2_schunk_append_file(schunk: &Schunk, path: impl AsRef<Path>) -> i64 {
    match schunk.append_contiguous_frame_file(path) {
        Ok(offset) => i64::try_from(offset).unwrap_or(i64::from(BLOSC2_ERROR_FILE_WRITE)),
        Err(err) => i64::from(schunk_file_write_error_code(&err)),
    }
}

/// C-name adapter for [`Schunk::copy_schunk_with_params`].
pub fn blosc2_schunk_copy(
    schunk: &Schunk,
    cparams: Option<CParams>,
    dparams: Option<DParams>,
) -> Result<Schunk, &'static str> {
    match (cparams, dparams) {
        (Some(cparams), Some(dparams)) => schunk.copy_schunk_with_params(cparams, dparams),
        (Some(cparams), None) => schunk.copy_schunk_with_params(cparams, schunk.dparams.clone()),
        (None, Some(dparams)) => schunk.copy_schunk_with_params(schunk.cparams.clone(), dparams),
        (None, None) => Ok(schunk.copy_schunk()),
    }
}

/// C-style status adapter for [`blosc2_schunk_copy`].
pub fn blosc2_schunk_copy_c(
    schunk: &Schunk,
    cparams: Option<CParams>,
    dparams: Option<DParams>,
) -> (i32, Option<Schunk>) {
    match blosc2_schunk_copy(schunk, cparams, dparams) {
        Ok(copy) => (BLOSC2_ERROR_SUCCESS, Some(copy)),
        Err(err) => (schunk_error_code(err), None),
    }
}

/// C-name adapter for [`Schunk::get_cparams`].
pub fn blosc2_schunk_get_cparams(schunk: &Schunk) -> CParams {
    schunk.get_cparams()
}

/// C-style status adapter for [`Schunk::get_cparams`].
pub fn blosc2_schunk_get_cparams_c(schunk: &Schunk) -> (i32, CParams) {
    (BLOSC2_ERROR_SUCCESS, schunk.get_cparams())
}

/// C-name adapter for [`Schunk::get_dparams`].
pub fn blosc2_schunk_get_dparams(schunk: &Schunk) -> DParams {
    schunk.get_dparams()
}

/// C-style status adapter for [`Schunk::get_dparams`].
pub fn blosc2_schunk_get_dparams_c(schunk: &Schunk) -> (i32, DParams) {
    (BLOSC2_ERROR_SUCCESS, schunk.get_dparams())
}

/// C-name adapter for [`Schunk::append_buffer`].
pub fn blosc2_schunk_append_buffer(schunk: &mut Schunk, data: &[u8]) -> i64 {
    schunk.append_buffer(data).unwrap_or_else(|err| {
        i64::from(schunk_chunk_mutation_error_code(
            err,
            BLOSC2_ERROR_CHUNK_APPEND,
        ))
    })
}

/// C-style explicit-length adapter for [`Schunk::append_buffer`].
pub fn blosc2_schunk_append_buffer_c(schunk: &mut Schunk, data: &[u8], nbytes: i64) -> i64 {
    let data = match schunk_checked_buffer_prefix(data, nbytes) {
        Ok(data) => data,
        Err(code) => return i64::from(code),
    };
    blosc2_schunk_append_buffer(schunk, data)
}

/// C-name adapter for [`Schunk::update_compressed_chunk_c`].
///
/// A borrowed Rust slice cannot transfer ownership, so `copy=false` is modeled
/// by storing an owned copy. Use [`blosc2_schunk_update_chunk_owned`] for the
/// explicit Rust ownership-transfer path.
pub fn blosc2_schunk_update_chunk(
    schunk: &mut Schunk,
    nchunk: i64,
    chunk: &[u8],
    copy: bool,
) -> i64 {
    schunk.update_compressed_chunk_c(nchunk, chunk, copy)
}

/// C-name owned-transfer adapter for [`Schunk::replace_compressed_chunk_owned`].
///
/// This is the Rust API that models C `copy=false` ownership transfer. The
/// borrowed-slice [`blosc2_schunk_update_chunk`] adapter copies for
/// `copy=false` because a `&[u8]` cannot be soundly transferred to the
/// schunk/free path.
pub fn blosc2_schunk_update_chunk_owned(schunk: &mut Schunk, nchunk: i64, chunk: Vec<u8>) -> i64 {
    schunk
        .replace_compressed_chunk_owned(nchunk, chunk)
        .unwrap_or_else(|err| {
            i64::from(schunk_chunk_mutation_error_code(
                err,
                BLOSC2_ERROR_CHUNK_UPDATE,
            ))
        })
}

/// C-style explicit-size adapter for [`Schunk::update_compressed_chunk_c`].
pub fn blosc2_schunk_update_chunk_c(
    schunk: &mut Schunk,
    nchunk: i64,
    chunk: &[u8],
    cbytes: i64,
    copy: bool,
) -> i64 {
    let chunk = match schunk_checked_buffer_prefix(chunk, cbytes) {
        Ok(chunk) => chunk,
        Err(code) => return i64::from(code),
    };
    blosc2_schunk_update_chunk(schunk, nchunk, chunk, copy)
}

/// C-name adapter for [`Schunk::insert_chunk_c`].
///
/// A borrowed Rust slice cannot transfer ownership, so `copy=false` is modeled
/// by storing an owned copy. Use [`blosc2_schunk_insert_chunk_owned`] for the
/// explicit Rust ownership-transfer path.
pub fn blosc2_schunk_insert_chunk(
    schunk: &mut Schunk,
    nchunk: i64,
    chunk: &[u8],
    copy: bool,
) -> i64 {
    schunk.insert_chunk_c(nchunk, chunk, copy)
}

/// C-name owned-transfer adapter for [`Schunk::insert_compressed_chunk_owned`].
///
/// This models C `copy=false` ownership transfer for callers that can pass a
/// Rust allocation into the schunk.
pub fn blosc2_schunk_insert_chunk_owned(schunk: &mut Schunk, nchunk: i64, chunk: Vec<u8>) -> i64 {
    schunk
        .insert_compressed_chunk_owned(nchunk, chunk)
        .unwrap_or_else(|err| {
            i64::from(schunk_chunk_mutation_error_code(
                err,
                BLOSC2_ERROR_CHUNK_INSERT,
            ))
        })
}

/// C-style explicit-size adapter for [`Schunk::insert_chunk_c`].
pub fn blosc2_schunk_insert_chunk_c(
    schunk: &mut Schunk,
    nchunk: i64,
    chunk: &[u8],
    cbytes: i64,
    copy: bool,
) -> i64 {
    let chunk = match schunk_checked_buffer_prefix(chunk, cbytes) {
        Ok(chunk) => chunk,
        Err(code) => return i64::from(code),
    };
    blosc2_schunk_insert_chunk(schunk, nchunk, chunk, copy)
}

/// C-name adapter for [`Schunk::insert_buffer`].
pub fn blosc2_schunk_insert_buffer(schunk: &mut Schunk, nchunk: i64, data: &[u8]) -> i64 {
    schunk
        .insert_buffer(nchunk, data)
        .unwrap_or_else(|err| i64::from(schunk_error_code(err)))
}

/// C-style explicit-length adapter for [`Schunk::insert_buffer`].
pub fn blosc2_schunk_insert_buffer_c(
    schunk: &mut Schunk,
    nchunk: i64,
    data: &[u8],
    nbytes: i64,
) -> i64 {
    let data = match schunk_checked_buffer_prefix(data, nbytes) {
        Ok(data) => data,
        Err(code) => return i64::from(code),
    };
    blosc2_schunk_insert_buffer(schunk, nchunk, data)
}

/// C-name adapter for [`Schunk::update_chunk`].
pub fn blosc2_schunk_update_buffer(schunk: &mut Schunk, nchunk: i64, data: &[u8]) -> i64 {
    schunk
        .update_chunk(nchunk, data)
        .unwrap_or_else(|err| i64::from(schunk_error_code(err)))
}

/// C-style explicit-length adapter for [`Schunk::update_chunk`].
pub fn blosc2_schunk_update_buffer_c(
    schunk: &mut Schunk,
    nchunk: i64,
    data: &[u8],
    nbytes: i64,
) -> i64 {
    let data = match schunk_checked_buffer_prefix(data, nbytes) {
        Ok(data) => data,
        Err(code) => return i64::from(code),
    };
    blosc2_schunk_update_buffer(schunk, nchunk, data)
}

/// C-style VL-block append adapter with explicit block count and sizes.
pub fn blosc2_schunk_append_vlblocks_c(
    schunk: &mut Schunk,
    blocks: &[&[u8]],
    block_sizes: &[i32],
    nblocks: i32,
) -> i64 {
    let sized_blocks = match checked_vlblock_prefixes(blocks, block_sizes, nblocks) {
        Ok(blocks) => blocks,
        Err(code) => return i64::from(code),
    };
    schunk
        .append_vlblocks(&sized_blocks)
        .unwrap_or_else(|err| i64::from(schunk_error_code(err)))
}

/// C-style VL-block insert adapter with explicit block count and sizes.
pub fn blosc2_schunk_insert_vlblocks_c(
    schunk: &mut Schunk,
    nchunk: i64,
    blocks: &[&[u8]],
    block_sizes: &[i32],
    nblocks: i32,
) -> i64 {
    let sized_blocks = match checked_vlblock_prefixes(blocks, block_sizes, nblocks) {
        Ok(blocks) => blocks,
        Err(code) => return i64::from(code),
    };
    schunk
        .insert_vlblocks(nchunk, &sized_blocks)
        .unwrap_or_else(|err| i64::from(schunk_error_code(err)))
}

/// C-style VL-block update adapter with explicit block count and sizes.
pub fn blosc2_schunk_update_vlblocks_c(
    schunk: &mut Schunk,
    nchunk: i64,
    blocks: &[&[u8]],
    block_sizes: &[i32],
    nblocks: i32,
) -> i64 {
    let sized_blocks = match checked_vlblock_prefixes(blocks, block_sizes, nblocks) {
        Ok(blocks) => blocks,
        Err(code) => return i64::from(code),
    };
    schunk
        .update_vlblocks(nchunk, &sized_blocks)
        .unwrap_or_else(|err| i64::from(schunk_error_code(err)))
}

fn checked_vlblock_prefixes<'a>(
    blocks: &'a [&'a [u8]],
    block_sizes: &[i32],
    nblocks: i32,
) -> Result<Vec<&'a [u8]>, i32> {
    let nblocks = match usize::try_from(nblocks) {
        Ok(nblocks) if nblocks <= blocks.len() => nblocks,
        _ => return Err(BLOSC2_ERROR_INVALID_PARAM),
    };
    if block_sizes.len() < nblocks {
        return Err(BLOSC2_ERROR_INVALID_PARAM);
    }
    let mut sized_blocks = Vec::with_capacity(nblocks);
    for (block, &declared_size) in blocks.iter().zip(block_sizes.iter()).take(nblocks) {
        let declared_size = match usize::try_from(declared_size) {
            Ok(size) => size,
            Err(_) => return Err(BLOSC2_ERROR_INVALID_PARAM),
        };
        if declared_size > block.len() {
            return Err(BLOSC2_ERROR_INVALID_PARAM);
        }
        sized_blocks.push(&block[..declared_size]);
    }
    Ok(sized_blocks)
}

/// C-style VL-block decompression adapter with signed index and destination size.
pub fn blosc2_schunk_decompress_vlblock_c(
    schunk: &Schunk,
    nchunk: i64,
    nblock: i32,
    dest: &mut [u8],
    destsize: i64,
) -> i32 {
    if nblock < 0 {
        return BLOSC2_ERROR_INVALID_PARAM;
    }
    let destsize = match schunk_checked_dest_len(dest.len(), destsize) {
        Ok(destsize) => destsize,
        Err(code) => return code,
    };
    match schunk.decompress_vlblock(nchunk, nblock as usize) {
        Ok(block) => {
            if destsize < block.len() {
                return BLOSC2_ERROR_WRITE_BUFFER;
            }
            dest[..block.len()].copy_from_slice(&block);
            i32::try_from(block.len()).unwrap_or(BLOSC2_ERROR_2GB_LIMIT)
        }
        Err(err) => schunk_error_code(err),
    }
}

fn schunk_checked_buffer_prefix(data: &[u8], nbytes: i64) -> Result<&[u8], i32> {
    let nbytes = usize::try_from(nbytes).map_err(|_| BLOSC2_ERROR_INVALID_PARAM)?;
    data.get(..nbytes).ok_or(BLOSC2_ERROR_INVALID_PARAM)
}

fn schunk_checked_dest_len(available: usize, nbytes: i64) -> Result<usize, i32> {
    let nbytes = usize::try_from(nbytes).map_err(|_| BLOSC2_ERROR_INVALID_PARAM)?;
    if nbytes > available {
        return Err(BLOSC2_ERROR_INVALID_PARAM);
    }
    Ok(nbytes)
}

/// C-name adapter for [`Schunk::delete_chunk_c`].
pub fn blosc2_schunk_delete_chunk(schunk: &mut Schunk, nchunk: i64) -> i64 {
    schunk.delete_chunk_c(nchunk)
}

/// C-name adapter for [`Schunk::compressed_chunk_bytes`].
pub fn blosc2_schunk_get_chunk(schunk: &Schunk, nchunk: i64) -> (i32, Option<Cow<'_, [u8]>>, bool) {
    let must_allocate = schunk.has_shared_chunks()
        || schunk.attached_frame.is_some()
        || schunk
            .borrowed_frame
            .as_ref()
            .is_some_and(|_| schunk.storage != FrameStorage::Contiguous);
    if must_allocate {
        return match schunk.compressed_chunk_bytes_owned(nchunk) {
            Ok(chunk) => (
                i32::try_from(chunk.len()).unwrap_or(BLOSC2_ERROR_2GB_LIMIT),
                Some(Cow::Owned(chunk)),
                true,
            ),
            Err("Chunk index out of range") => (BLOSC2_ERROR_INVALID_PARAM, None, false),
            Err(err) => (schunk_error_code(err), None, false),
        };
    }

    match schunk.compressed_chunk_bytes(nchunk) {
        Ok(chunk) => (
            i32::try_from(chunk.len()).unwrap_or(BLOSC2_ERROR_2GB_LIMIT),
            Some(Cow::Borrowed(chunk)),
            false,
        ),
        Err("Chunk index out of range") => (BLOSC2_ERROR_INVALID_PARAM, None, false),
        Err(err) => (schunk_error_code(err), None, false),
    }
}

/// Borrow-preserving C-style chunk accessor for in-memory [`Schunk`] values.
pub fn blosc2_schunk_get_chunk_ref(schunk: &Schunk, nchunk: i64) -> (i32, Option<&[u8]>, bool) {
    match schunk.compressed_chunk_bytes(nchunk) {
        Ok(chunk) => (
            i32::try_from(chunk.len()).unwrap_or(BLOSC2_ERROR_2GB_LIMIT),
            Some(chunk),
            false,
        ),
        Err("Chunk index out of range") => (BLOSC2_ERROR_INVALID_PARAM, None, false),
        Err(err) => (schunk_error_code(err), None, false),
    }
}

/// C-name-style lazy chunk accessor for [`Schunk`] and [`LazySchunk`].
pub fn blosc2_schunk_get_lazychunk<S: SchunkLazyChunkAccessor + ?Sized>(
    schunk: &S,
    nchunk: i64,
) -> (i32, Option<Vec<u8>>) {
    match schunk.lazychunk_for_c(nchunk) {
        Ok((chunk, _needs_free)) => (
            i32::try_from(chunk.len()).unwrap_or(BLOSC2_ERROR_2GB_LIMIT),
            Some(chunk),
        ),
        Err(err) if err == "Chunk index out of range" => (BLOSC2_ERROR_INVALID_PARAM, None),
        Err(err) => (schunk_string_error_code(&err), None),
    }
}

/// C-style lazy chunk accessor including ownership information.
pub fn blosc2_schunk_get_lazychunk_c<S: SchunkLazyChunkAccessor + ?Sized>(
    schunk: &S,
    nchunk: i64,
) -> (i32, Option<Vec<u8>>, bool) {
    match schunk.lazychunk_for_c(nchunk) {
        Ok((chunk, needs_free)) => (
            i32::try_from(chunk.len()).unwrap_or(BLOSC2_ERROR_2GB_LIMIT),
            Some(chunk),
            needs_free,
        ),
        Err(err) if err == "Chunk index out of range" => (BLOSC2_ERROR_INVALID_PARAM, None, false),
        Err(err) => (schunk_string_error_code(&err), None, false),
    }
}

/// C-name adapter for [`Schunk::decompress_chunk_into`].
///
/// An index past the end gives `BLOSC2_ERROR_INVALID_PARAM`; for frames in files C can
/// return another error code.
pub fn blosc2_schunk_decompress_chunk(schunk: &Schunk, nchunk: i64, dest: &mut [u8]) -> i32 {
    match schunk.decompress_chunk_into(nchunk, dest) {
        Ok(len) => i32::try_from(len).unwrap_or(BLOSC2_ERROR_2GB_LIMIT),
        Err("Chunk index out of range") => BLOSC2_ERROR_INVALID_PARAM,
        Err("Destination too small") if schunk_is_frame_backed(schunk) => BLOSC2_ERROR_WRITE_BUFFER,
        Err("Destination too small") => BLOSC2_ERROR_INVALID_PARAM,
        Err(err) => schunk_error_code(err),
    }
}

/// C-style adapter for [`Schunk::decompress_chunk_into`] with explicit destination size.
pub fn blosc2_schunk_decompress_chunk_c(
    schunk: &Schunk,
    nchunk: i64,
    dest: &mut [u8],
    destsize: i64,
) -> i32 {
    let destsize = match schunk_checked_dest_len(dest.len(), destsize) {
        Ok(destsize) => destsize,
        Err(code) => return code,
    };
    match schunk.decompress_chunk_into(nchunk, &mut dest[..destsize]) {
        Ok(len) => i32::try_from(len).unwrap_or(BLOSC2_ERROR_2GB_LIMIT),
        Err("Chunk index out of range") => BLOSC2_ERROR_INVALID_PARAM,
        Err("Destination too small") if schunk_is_frame_backed(schunk) => BLOSC2_ERROR_WRITE_BUFFER,
        Err("Destination too small") => BLOSC2_ERROR_INVALID_PARAM,
        Err(err) => schunk_error_code(err),
    }
}

fn schunk_is_frame_backed(schunk: &Schunk) -> bool {
    schunk.borrowed_frame.is_some() || schunk.attached_frame.is_some()
}

/// C-name-style VL-block accessor returning an owned block and its size.
pub fn blosc2_schunk_get_vlblock(
    schunk: &Schunk,
    nchunk: i64,
    nblock: i32,
) -> (i32, Option<Vec<u8>>, i32) {
    if nblock < 0 {
        return (BLOSC2_ERROR_INVALID_PARAM, None, 0);
    }
    match schunk.decompress_vlblock(nchunk, nblock as usize) {
        Ok(block) => {
            let len = match i32::try_from(block.len()) {
                Ok(len) => len,
                Err(_) => return (BLOSC2_ERROR_2GB_LIMIT, None, 0),
            };
            (len, Some(block), len)
        }
        Err(err) => (schunk_error_code(err), None, 0),
    }
}

/// C-name adapter for [`Schunk::reorder_offsets_c`].
pub fn blosc2_schunk_reorder_offsets(schunk: &mut Schunk, order: &[i64]) -> i32 {
    schunk.reorder_offsets_c(order)
}

/// C-name adapter for [`Schunk::frame_get_offsets`].
pub fn blosc2_schunk_frame_get_offsets(schunk: &Schunk) -> (i32, Option<Vec<i64>>) {
    if schunk.borrowed_frame.is_none() && schunk.attached_frame.is_none() {
        return (BLOSC2_ERROR_FAILURE, None);
    }
    match schunk.frame_get_offsets() {
        Ok(offsets) => (BLOSC2_ERROR_SUCCESS, Some(offsets)),
        Err(err) => (schunk_error_code(err), None),
    }
}

/// Exact C-name alias for [`Schunk::frame_get_offsets`].
pub fn blosc2_frame_get_offsets(schunk: &Schunk) -> (i32, Option<Vec<i64>>) {
    if schunk.frame_offsets.is_none()
        && schunk.borrowed_frame.is_none()
        && schunk.attached_frame.is_none()
    {
        return (BLOSC2_ERROR_FAILURE, None);
    }
    match schunk.frame_get_offsets() {
        Ok(offsets) => (BLOSC2_ERROR_SUCCESS, Some(offsets)),
        Err(err) => (schunk_error_code(err), None),
    }
}

/// C-name adapter for [`Schunk::frame_len`].
pub fn blosc2_schunk_frame_len(schunk: &Schunk) -> i64 {
    schunk
        .frame_len()
        .unwrap_or(i64::from(BLOSC2_ERROR_2GB_LIMIT))
}

fn schunk_c_slice_nchunks(schunk: &Schunk, start: usize, stop: usize) -> (i64, Option<Vec<i64>>) {
    if schunk.nchunks() == 0 {
        return (0, None);
    }
    if stop < start {
        return (i64::from(BLOSC2_ERROR_INVALID_PARAM), None);
    }
    if schunk.variable_chunks {
        return (i64::from(BLOSC2_ERROR_INVALID_PARAM), None);
    }
    let typesize = match usize::try_from(schunk.cparams.typesize) {
        Ok(typesize) if typesize > 0 => typesize,
        _ => return (i64::from(BLOSC2_ERROR_INVALID_PARAM), None),
    };
    if schunk.chunksize == 0 {
        return (i64::from(BLOSC2_ERROR_INVALID_PARAM), None);
    }

    let byte_start = match start.checked_mul(typesize) {
        Some(byte_start) => byte_start,
        None => return (i64::from(BLOSC2_ERROR_INVALID_PARAM), None),
    };
    let byte_stop = match stop.checked_mul(typesize) {
        Some(byte_stop) => byte_stop,
        None => return (i64::from(BLOSC2_ERROR_INVALID_PARAM), None),
    };
    let nchunk_start = byte_start / schunk.chunksize;
    let mut nchunk_stop = byte_stop / schunk.chunksize;
    if !byte_stop.is_multiple_of(schunk.chunksize) {
        nchunk_stop = match nchunk_stop.checked_add(1) {
            Some(nchunk_stop) => nchunk_stop,
            None => return (i64::from(BLOSC2_ERROR_2GB_LIMIT), None),
        };
    }
    let nchunks = match nchunk_stop.checked_sub(nchunk_start) {
        Some(nchunks) => nchunks,
        None => return (i64::from(BLOSC2_ERROR_2GB_LIMIT), None),
    };
    // Like C, count on after the last chunk, but not without a limit.
    if nchunks > i32::MAX as usize && nchunks as i64 > schunk.nchunks() {
        return (i64::from(BLOSC2_ERROR_2GB_LIMIT), None);
    }
    let mut chunks = Vec::new();
    if chunks.try_reserve_exact(nchunks).is_err() {
        return (i64::from(BLOSC2_ERROR_MEMORY_ALLOC), None);
    }
    for idx in nchunk_start..nchunk_stop {
        let idx = match i64::try_from(idx) {
            Ok(idx) => idx,
            Err(_) => return (i64::from(BLOSC2_ERROR_2GB_LIMIT), None),
        };
        chunks.push(idx);
    }
    (nchunks as i64, Some(chunks))
}

/// C-name adapter for [`Schunk::get_slice_nchunks`].
pub fn blosc2_schunk_get_slice_nchunks(
    schunk: &Schunk,
    start: usize,
    stop: usize,
) -> (i64, Option<Vec<i64>>) {
    schunk_c_slice_nchunks(schunk, start, stop)
}

/// C-style signed adapter for [`Schunk::get_slice_nchunks`].
pub fn blosc2_schunk_get_slice_nchunks_c(
    schunk: &Schunk,
    start: i64,
    stop: i64,
) -> (i64, Option<Vec<i64>>) {
    let (start, stop) = match schunk_checked_slice_bounds(start, stop) {
        Ok(bounds) => bounds,
        Err(code) => return (i64::from(code), None),
    };
    blosc2_schunk_get_slice_nchunks(schunk, start, stop)
}

/// Exact C-name adapter for C `blosc2_get_slice_nchunks`.
///
/// Plain super-chunks use the first scalar `start`/`stop` item. Super-chunks
/// carrying a `b2nd` or legacy `caterva` metalayer dispatch through the B2ND
/// multidimensional chunk-index logic.
pub fn blosc2_get_slice_nchunks(
    schunk: &Schunk,
    start: &[i64],
    stop: &[i64],
) -> (i64, Option<Vec<i64>>) {
    if schunk_has_b2nd_slice_dispatch_metalayer(schunk) {
        return crate::b2nd::b2nd_schunk_get_slice_nchunks(schunk, start, stop);
    }

    let (Some(&start), Some(&stop)) = (start.first(), stop.first()) else {
        return (i64::from(BLOSC2_ERROR_INVALID_PARAM), None);
    };
    let (start, stop) = match schunk_checked_slice_bounds(start, stop) {
        Ok(bounds) => bounds,
        Err(code) => return (i64::from(code), None),
    };
    schunk_c_slice_nchunks(schunk, start, stop)
}

/// C-name adapter for [`Schunk::get_slice_items`].
pub fn blosc2_schunk_get_slice_buffer(
    schunk: &Schunk,
    start: usize,
    stop: usize,
    dest: &mut [u8],
) -> i32 {
    if schunk.variable_chunks {
        return BLOSC2_ERROR_INVALID_PARAM;
    }
    let (byte_start, byte_len) =
        match item_slice_to_byte_range(start, stop, schunk.cparams.typesize as usize) {
            Ok(range) => range,
            Err("Invalid item slice range" | "Slice range overflow") => {
                return BLOSC2_ERROR_INVALID_PARAM;
            }
            Err(err) => return schunk_error_code(err),
        };
    let located = schunk.chunk_snapshot(None).and_then(|chunks| {
        let slice = chunks.locate_slice(byte_start, byte_len)?;
        Ok((chunks, slice))
    });
    let (chunks, slice) = match located {
        Ok(located) => located,
        Err("Slice range out of bounds" | "Slice range overflow") => return BLOSC2_ERROR_FAILURE,
        Err(err) => return schunk_error_code(err),
    };
    if dest.len() < byte_len {
        return BLOSC2_ERROR_WRITE_BUFFER;
    }
    match chunks.read_slice(&slice) {
        Ok(data) => {
            dest[..data.len()].copy_from_slice(&data);
            BLOSC2_ERROR_SUCCESS
        }
        Err("Slice range out of bounds" | "Slice range overflow") => BLOSC2_ERROR_FAILURE,
        Err(err) => schunk_error_code(err),
    }
}

/// C-name adapter for [`Schunk::get_sparse_items`]. Like C, it refuses chunks of
/// different sizes, and blocks that do not hold whole items.
pub fn blosc2_schunk_get_sparse_buffer(schunk: &Schunk, coords: &[i64], dest: &mut [u8]) -> i32 {
    if coords.is_empty() {
        return BLOSC2_ERROR_SUCCESS;
    }
    let typesize = usize::try_from(schunk.cparams.typesize).unwrap_or(0);
    let is_whole = |nbytes: usize| nbytes > 0 && typesize > 0 && nbytes.is_multiple_of(typesize);
    let blocksize = usize::try_from(schunk.cparams.blocksize).unwrap_or(0);
    if schunk.variable_chunks
        || schunk.vlblocks
        || !is_whole(schunk.chunksize)
        // 0 is an automatic size, which is made of whole items.
        || (blocksize != 0 && !is_whole(blocksize))
    {
        return BLOSC2_ERROR_INVALID_PARAM;
    }
    let result = SparseItems::new(coords, schunk.cparams.typesize).and_then(|items| {
        let chunks = schunk.chunk_snapshot(None)?;
        let located = chunks.locate_items(&items, None)?;
        schunk.read_sparse(&items, &located, &chunks.reader(), dest)
    });
    match result {
        Ok(()) => BLOSC2_ERROR_SUCCESS,
        Err(INVALID_COORDINATE | "Item is not in a single chunk") => BLOSC2_ERROR_INVALID_PARAM,
        Err("Sparse items destination too small") => BLOSC2_ERROR_WRITE_BUFFER,
        Err(err) => schunk_error_code(err),
    }
}

/// C-style signed adapter for [`Schunk::get_slice_items`].
pub fn blosc2_schunk_get_slice_buffer_c(
    schunk: &Schunk,
    start: i64,
    stop: i64,
    dest: &mut [u8],
) -> i32 {
    let (start, stop) = match schunk_checked_slice_bounds(start, stop) {
        Ok(bounds) => bounds,
        Err(code) => return code,
    };
    blosc2_schunk_get_slice_buffer(schunk, start, stop, dest)
}

/// C-style signed adapter for [`Schunk::get_slice_items`] with explicit destination size.
pub fn blosc2_schunk_get_slice_buffer_size_c(
    schunk: &Schunk,
    start: i64,
    stop: i64,
    dest: &mut [u8],
    destsize: i64,
) -> i32 {
    let destsize = match schunk_checked_dest_len(dest.len(), destsize) {
        Ok(destsize) => destsize,
        Err(code) => return code,
    };
    let (start, stop) = match schunk_checked_slice_bounds(start, stop) {
        Ok(bounds) => bounds,
        Err(code) => return code,
    };
    let (byte_start, byte_len) =
        match item_slice_to_byte_range(start, stop, schunk.cparams.typesize as usize) {
            Ok(range) => range,
            Err("Invalid item slice range" | "Slice range overflow") => {
                return BLOSC2_ERROR_INVALID_PARAM;
            }
            Err(err) => return schunk_error_code(err),
        };
    let located = schunk.chunk_snapshot(None).and_then(|chunks| {
        let slice = chunks.locate_slice(byte_start, byte_len)?;
        Ok((chunks, slice))
    });
    let (chunks, slice) = match located {
        Ok(located) => located,
        Err("Slice range out of bounds" | "Slice range overflow") => return BLOSC2_ERROR_FAILURE,
        Err(err) => return schunk_error_code(err),
    };
    if destsize < byte_len {
        return BLOSC2_ERROR_WRITE_BUFFER;
    }
    match chunks.read_slice(&slice) {
        Ok(data) => {
            dest[..destsize].fill(0);
            dest[..data.len()].copy_from_slice(&data);
            BLOSC2_ERROR_SUCCESS
        }
        Err("Slice range out of bounds" | "Slice range overflow") => BLOSC2_ERROR_FAILURE,
        Err(err) => schunk_error_code(err),
    }
}

/// C-name adapter for [`Schunk::set_slice_items`].
pub fn blosc2_schunk_set_slice_buffer(
    schunk: &mut Schunk,
    start: usize,
    stop: usize,
    data: &[u8],
) -> i32 {
    if schunk.variable_chunks {
        return BLOSC2_ERROR_INVALID_PARAM;
    }
    let (_, byte_len) =
        match item_slice_to_byte_range(start, stop, schunk.cparams.typesize as usize) {
            Ok(range) => range,
            Err("Invalid item slice range" | "Slice range overflow") => {
                return BLOSC2_ERROR_INVALID_PARAM;
            }
            Err(err) => return schunk_error_code(err),
        };
    let Some(data) = data.get(..byte_len) else {
        return BLOSC2_ERROR_INVALID_PARAM;
    };
    match schunk.set_slice_items(start, stop, data) {
        Ok(()) => BLOSC2_ERROR_SUCCESS,
        Err("Invalid item slice range" | "Slice data size does not match item range") => {
            BLOSC2_ERROR_INVALID_PARAM
        }
        Err("Slice range out of bounds" | "Slice range overflow") => BLOSC2_ERROR_FAILURE,
        Err(err) => schunk_error_code(err),
    }
}

/// C-style signed adapter for [`Schunk::set_slice_items`].
pub fn blosc2_schunk_set_slice_buffer_c(
    schunk: &mut Schunk,
    start: i64,
    stop: i64,
    data: &[u8],
) -> i32 {
    let (start, stop) = match schunk_checked_slice_bounds(start, stop) {
        Ok(bounds) => bounds,
        Err(code) => return code,
    };
    blosc2_schunk_set_slice_buffer(schunk, start, stop, data)
}

/// C-style signed adapter for [`Schunk::set_slice_items`] with explicit input size.
pub fn blosc2_schunk_set_slice_buffer_size_c(
    schunk: &mut Schunk,
    start: i64,
    stop: i64,
    data: &[u8],
    buffersize: i64,
) -> i32 {
    let data = match schunk_checked_buffer_prefix(data, buffersize) {
        Ok(data) => data,
        Err(code) => return code,
    };
    let (start, stop) = match schunk_checked_slice_bounds(start, stop) {
        Ok(bounds) => bounds,
        Err(code) => return code,
    };
    blosc2_schunk_set_slice_buffer(schunk, start, stop, data)
}

fn schunk_checked_slice_bounds(start: i64, stop: i64) -> Result<(usize, usize), i32> {
    let start = usize::try_from(start).map_err(|_| BLOSC2_ERROR_INVALID_PARAM)?;
    let stop = usize::try_from(stop).map_err(|_| BLOSC2_ERROR_INVALID_PARAM)?;
    Ok((start, stop))
}

/// C-name adapter for [`Schunk::fill_special`].
pub fn blosc2_schunk_fill_special(
    schunk: &mut Schunk,
    nitems: usize,
    special: u8,
    chunksize: usize,
) -> i64 {
    if nitems == 0 {
        return 0;
    }
    match schunk.fill_special(nitems, special, chunksize) {
        Ok(nchunks) => nchunks,
        Err("Can only fill an empty schunk") => i64::from(BLOSC2_ERROR_FRAME_SPECIAL),
        Err("Invalid chunksize" | "Invalid typesize") => i64::from(BLOSC2_ERROR_INVALID_PARAM),
        Err("Unsupported special value")
        | Err("Too many chunks")
        | Err("Special chunk creation failed") => i64::from(BLOSC2_ERROR_SCHUNK_SPECIAL),
        Err(err) => i64::from(schunk_error_code(err)),
    }
}

/// C-name adapter for [`Schunk::meta_exists_c`].
pub fn blosc2_meta_exists(schunk: &Schunk, name: &str) -> i32 {
    schunk.meta_exists_c(name)
}

/// C-name adapter for [`Schunk::meta_add_c`].
pub fn blosc2_meta_add(schunk: &mut Schunk, name: &str, content: &[u8]) -> i32 {
    schunk.meta_add_c(name, content)
}

/// C-style fixed metalayer add adapter with explicit content length.
pub fn blosc2_meta_add_c(schunk: &mut Schunk, name: &str, content: &[u8], content_len: i64) -> i32 {
    let content = match schunk_checked_buffer_prefix(content, content_len) {
        Ok(content) => content,
        Err(code) => return code,
    };
    blosc2_meta_add(schunk, name, content)
}

/// C-name adapter for [`Schunk::meta_update_c`].
pub fn blosc2_meta_update(schunk: &mut Schunk, name: &str, content: &[u8]) -> i32 {
    schunk.meta_update_c(name, content)
}

/// C-style fixed metalayer update adapter with explicit content length.
pub fn blosc2_meta_update_c(
    schunk: &mut Schunk,
    name: &str,
    content: &[u8],
    content_len: i64,
) -> i32 {
    let content = match schunk_checked_buffer_prefix(content, content_len) {
        Ok(content) => content,
        Err(code) => return code,
    };
    blosc2_meta_update(schunk, name, content)
}

/// C-name adapter for fixed metalayer retrieval. Returns the metalayer index
/// and a copied payload on success, or a negative `BLOSC2_ERROR_*` code.
pub fn blosc2_meta_get(schunk: &Schunk, name: &str) -> (i32, Option<Vec<u8>>) {
    let idx = schunk.meta_exists_c(name);
    if idx < 0 {
        return (idx, None);
    }
    match schunk.metalayer(name) {
        Some(content) => (idx, Some(content.to_vec())),
        None => (BLOSC2_ERROR_NOT_FOUND, None),
    }
}

/// Rust extension matching the fixed-metalayer delete semantics used by this
/// crate. C-Blosc2 only exposes delete/get-names for VL metalayers.
pub fn blosc2_meta_delete(schunk: &mut Schunk, name: &str) -> i32 {
    schunk.meta_delete_c(name)
}

/// Rust extension matching the fixed-metalayer names query used by this crate.
/// C-Blosc2 only exposes delete/get-names for VL metalayers.
pub fn blosc2_meta_get_names(schunk: &Schunk) -> (i32, Vec<&str>) {
    schunk.meta_get_names_c()
}

/// C-name adapter for [`Schunk::vlmeta_exists_c`].
pub fn blosc2_vlmeta_exists(schunk: &Schunk, name: &str) -> i32 {
    schunk.vlmeta_exists_c(name)
}

/// C-name adapter for [`Schunk::vlmeta_add_c`].
pub fn blosc2_vlmeta_add(
    schunk: &mut Schunk,
    name: &str,
    content: &[u8],
    cparams: Option<CParams>,
) -> i32 {
    match cparams {
        Some(cparams) => match schunk.add_vlmetalayer_index_c(name, content, Some(cparams)) {
            Ok(idx) => idx as i32,
            Err(err) => metalayer_error_code(err),
        },
        None => schunk.vlmeta_add_c(name, content),
    }
}

/// C-style variable-length metalayer add adapter with explicit content length.
pub fn blosc2_vlmeta_add_c(
    schunk: &mut Schunk,
    name: &str,
    content: &[u8],
    content_len: i64,
    cparams: Option<CParams>,
) -> i32 {
    let content = match schunk_checked_buffer_prefix(content, content_len) {
        Ok(content) => content,
        Err(code) => return code,
    };
    blosc2_vlmeta_add(schunk, name, content, cparams)
}

/// C-name adapter for variable-length metalayer retrieval. Returns the
/// metalayer index and a copied payload on success, or a negative
/// `BLOSC2_ERROR_*` code.
pub fn blosc2_vlmeta_get(schunk: &Schunk, name: &str) -> (i32, Option<Vec<u8>>) {
    let idx = schunk.vlmeta_exists_c(name);
    if idx < 0 {
        return (idx, None);
    }
    match schunk.vlmetalayer(name) {
        Some(content) => (idx, Some(content.to_vec())),
        None => (BLOSC2_ERROR_NOT_FOUND, None),
    }
}

/// C-name adapter for [`Schunk::vlmeta_update_c`].
pub fn blosc2_vlmeta_update(
    schunk: &mut Schunk,
    name: &str,
    content: &[u8],
    cparams: Option<CParams>,
) -> i32 {
    match cparams {
        Some(cparams) => match schunk.update_vlmetalayer_index_c(name, content, Some(cparams)) {
            Ok(idx) => idx as i32,
            Err(err) => metalayer_error_code(err),
        },
        None => schunk.vlmeta_update_c(name, content),
    }
}

/// C-style variable-length metalayer update adapter with explicit content length.
pub fn blosc2_vlmeta_update_c(
    schunk: &mut Schunk,
    name: &str,
    content: &[u8],
    content_len: i64,
    cparams: Option<CParams>,
) -> i32 {
    let content = match schunk_checked_buffer_prefix(content, content_len) {
        Ok(content) => content,
        Err(code) => return code,
    };
    blosc2_vlmeta_update(schunk, name, content, cparams)
}

/// C-name adapter for [`Schunk::vlmeta_delete_c`].
pub fn blosc2_vlmeta_delete(schunk: &mut Schunk, name: &str) -> i32 {
    schunk.vlmeta_delete_c(name)
}

/// C-name adapter for [`Schunk::vlmeta_get_names_c`].
pub fn blosc2_vlmeta_get_names(schunk: &Schunk) -> (i32, Vec<&str>) {
    schunk.vlmeta_get_names_c()
}

fn chunk_header_typesize(typesize: i32) -> u8 {
    if typesize > BLOSC_MAX_TYPESIZE as i32 {
        1
    } else {
        typesize as u8
    }
}

/// Path of one chunk file inside a sparse frame directory.
fn sframe_chunk_path(dir: &Path, chunk_id: u32) -> PathBuf {
    dir.join(format!("{chunk_id:08X}.chunk"))
}

fn sframe_chunk_path_for_id(dir: &Path, chunk_id: u64) -> Result<PathBuf, String> {
    let chunk_id = u32::try_from(chunk_id)
        .map_err(|_| "Invalid frame: sparse chunk ID exceeds filename space".to_string())?;
    Ok(sframe_chunk_path(dir, chunk_id))
}

/// Check that a metalayer name fits in the on-disk format.
fn validate_metalayer_name(name: &str) -> Result<(), &'static str> {
    if name.len() > 31 {
        return Err("Metalayer name too large");
    }
    if name.as_bytes().contains(&0) {
        return Err("Metalayer name contains embedded NUL");
    }
    Ok(())
}

/// Check that a VL-metalayer name fits in the on-disk format.
fn validate_vlmetalayer_name(name: &str) -> Result<(), &'static str> {
    if name.len() > 31 {
        return Err("VL-metalayer name too large");
    }
    if name.as_bytes().contains(&0) {
        return Err("VL-metalayer name contains embedded NUL");
    }
    Ok(())
}

fn metalayer_error_code(err: &str) -> i32 {
    match err {
        "Metalayer does not exist" | "VL-metalayer does not exist" => BLOSC2_ERROR_NOT_FOUND,
        "Metalayer name too large"
        | "VL-metalayer name too large"
        | "VL-metalayer content too large"
        | "Metalayer name contains embedded NUL"
        | "VL-metalayer name contains embedded NUL"
        | "Metalayer already exists"
        | "VL-metalayer already exists" => BLOSC2_ERROR_INVALID_PARAM,
        "Fixed-size metalayer cannot grow" => BLOSC2_ERROR_INVALID_PARAM,
        _ => compress::blosc2_error_code(err),
    }
}

fn schunk_error_code(err: &str) -> i32 {
    match err {
        "Invalid chunk permutation" => BLOSC2_ERROR_DATA,
        "Chunk index out of range"
        | "Chunk does not use VL-blocks"
        | "VL-block index out of range" => BLOSC2_ERROR_INVALID_PARAM,
        "Chunk too small"
        | "Chunk too small for header"
        | "Chunk too small for block table"
        | "Chunk too small for compressed block" => BLOSC2_ERROR_READ_BUFFER,
        err if err.contains("Invalid")
            || err.contains("Malformed")
            || err.contains("Unsupported")
            || err.contains("mismatch") =>
        {
            BLOSC2_ERROR_INVALID_HEADER
        }
        _ => BLOSC2_ERROR_FAILURE,
    }
}

fn schunk_chunk_mutation_error_code(err: &str, operation_error: i32) -> i32 {
    match err {
        "Cannot mix regular and VL-block chunks"
        | "Chunk is larger than frame chunksize"
        | "Cannot append after a short frame tail chunk"
        | "Cannot append two short chunks to frame"
        | "Failed to write attached frame"
        | SFRAME_LOCKED
        | "Sparse frame chunk ID overflow" => operation_error,
        "Chunk truncated" | "Chunk size does not match header" => BLOSC2_ERROR_INVALID_HEADER,
        _ => schunk_error_code(err),
    }
}

fn schunk_string_error_code(err: &str) -> i32 {
    if err.contains("Failed to read file")
        || err.contains("Failed to open")
        || err.contains("No such file")
        || err.contains("Permission denied")
    {
        BLOSC2_ERROR_FILE_OPEN
    } else if err.contains("Invalid frame length")
        || err.contains("Invalid frame offset")
        || err.contains("copy=false requires owned frame buffer")
    {
        BLOSC2_ERROR_INVALID_PARAM
    } else {
        schunk_error_code(err)
    }
}

fn compress_vlmetalayer_content(content: &[u8]) -> Result<Vec<u8>, &'static str> {
    compress_vlmetalayer_content_with_cparams(content, &CParams::default())
}

fn compress_vlmetalayer_content_with_cparams(
    content: &[u8],
    cparams: &CParams,
) -> Result<Vec<u8>, &'static str> {
    let mut cparams = cparams.clone();
    // C cannot read zeros that are not a multiple of the typesize.
    if cparams.typesize > 0
        && !content.len().is_multiple_of(cparams.typesize as usize)
        && content.iter().all(|&byte| byte == 0)
    {
        cparams.typesize = 1;
    }
    // Opening a frame decodes them with the default `DParams`.
    compress::compress_schunk_chunk(content, &cparams, 0)
}

/// Reject VL-metalayer sets whose msgpack-encoded trailer would overflow the
/// signed 32-bit size fields used by the frame format.
fn validate_vlmetalayers_encoded_size_parts<'a>(
    layers: impl Iterator<Item = (&'a str, usize)>,
) -> Result<(), &'static str> {
    let mut index_len = 3usize + 3; // uint16 size + map16 count
    let mut values_len = 3usize; // array16 count
    for (name, compressed_len) in layers {
        validate_vlmetalayer_name(name)?;
        index_len = index_len
            .checked_add(encoded_str_len(name))
            .and_then(|len| len.checked_add(5))
            .ok_or("VL-metalayers too large")?;
        values_len = values_len
            .checked_add(5)
            .and_then(|len| len.checked_add(compressed_len))
            .ok_or("VL-metalayers too large")?;
    }
    if index_len > u16::MAX as usize {
        return Err("VL-metalayer index too large");
    }
    if index_len
        .checked_add(values_len)
        .and_then(|len| len.checked_add(23))
        .is_none_or(|len| len > i32::MAX as usize)
    {
        return Err("VL-metalayers too large");
    }
    Ok(())
}

/// Encoded length in bytes of a msgpack string carrying the given name.
fn encoded_str_len(name: &str) -> usize {
    if name.len() <= 31 {
        1 + name.len()
    } else if name.len() <= u8::MAX as usize {
        2 + name.len()
    } else {
        3 + name.len()
    }
}

/// Reject metalayer sets whose msgpack-encoded header would overflow the
/// signed 32-bit size fields used by the frame format.
fn validate_metalayers_encoded_size<'a>(
    layers: impl Iterator<Item = (&'a str, &'a [u8])>,
) -> Result<(), &'static str> {
    let mut index_len = 1usize + 1 + 2 + 3; // array3 + uint16 size + map16 count
    let mut values_len = 3usize; // array16 count
    let mut count = 0usize;
    for (name, content) in layers {
        validate_metalayer_name(name)?;
        count += 1;
        if count > BLOSC2_MAX_METALAYERS {
            return Err("Too many metalayers");
        }
        index_len = index_len
            .checked_add(encoded_str_len(name))
            .and_then(|len| len.checked_add(5))
            .ok_or("Metalayers too large")?;
        values_len = values_len
            .checked_add(5)
            .and_then(|len| len.checked_add(content.len()))
            .ok_or("Metalayers too large")?;
    }
    if index_len > u16::MAX as usize {
        return Err("Metalayers too large");
    }
    if index_len
        .checked_add(values_len)
        .and_then(|len| len.checked_add(frame::FRAME_HEADER_MIN_LEN))
        .is_none_or(|len| len > i32::MAX as usize)
    {
        return Err("Metalayers too large");
    }
    Ok(())
}

/// Compute `start + len` and verify the resulting byte range fits inside the
/// uncompressed super-chunk.
fn checked_slice_end(start: usize, len: usize, nbytes: i64) -> Result<usize, &'static str> {
    if nbytes < 0 {
        return Err("Invalid schunk nbytes");
    }
    let end = start.checked_add(len).ok_or("Slice range overflow")?;
    if end > nbytes as usize {
        return Err("Slice range out of bounds");
    }
    Ok(end)
}

fn item_slice_to_byte_range(
    start: usize,
    stop: usize,
    typesize: usize,
) -> Result<(usize, usize), &'static str> {
    if stop < start || typesize == 0 {
        return Err("Invalid item slice range");
    }
    let byte_start = start.checked_mul(typesize).ok_or("Slice range overflow")?;
    let byte_len = stop
        .checked_sub(start)
        .and_then(|len| len.checked_mul(typesize))
        .ok_or("Slice range overflow")?;
    Ok((byte_start, byte_len))
}

/// `items` without those at the sorted `indexes`.
fn without_indexes<T>(items: Vec<T>, indexes: &[usize]) -> Vec<T> {
    if indexes.is_empty() {
        return items;
    }
    let mut skip = indexes.iter().copied().peekable();
    items
        .into_iter()
        .enumerate()
        .filter(|(idx, _)| skip.next_if_eq(idx).is_none())
        .map(|(_, item)| item)
        .collect()
}

/// Index that an item had before the ones at the sorted indexes `deleted` were removed.
fn index_before_deletion(deleted: &[usize], idx: usize) -> usize {
    let (mut low, mut high) = (0, deleted.len());
    while low < high {
        let mid = low + (high - low) / 2;
        match deleted[mid] - mid <= idx {
            true => low = mid + 1,
            false => high = mid,
        }
    }
    idx + low
}

/// `items` with new ones inserted so that they end up at the sorted `indexes`.
fn with_inserted<T>(items: Vec<T>, indexes: &[usize], new: impl Fn() -> T) -> Vec<T> {
    if indexes.is_empty() {
        return items;
    }
    let len = items.len() + indexes.len();
    let mut items = items.into_iter();
    let mut insert = indexes.iter().copied().peekable();
    (0..len)
        .filter_map(|idx| match insert.next_if_eq(&idx) {
            Some(_) => Some(new()),
            None => items.next(),
        })
        .collect()
}

fn fixed_tail_chunksize(chunks: &[Vec<u8>]) -> Result<usize, &'static str> {
    let Some((first, rest)) = chunks.split_first() else {
        return Ok(0);
    };
    let (first_nbytes, _, _) = compress::chunk_sizes(first)?;
    for (idx, chunk) in rest.iter().enumerate() {
        let (chunk_nbytes, _, _) = compress::chunk_sizes(chunk)?;
        let is_last = idx + 1 == rest.len();
        if chunk_nbytes != first_nbytes && (!is_last || chunk_nbytes > first_nbytes) {
            return Ok(0);
        }
    }
    Ok(first_nbytes)
}

fn chunks_compatible_with_fixed_chunksize(
    chunks: &[Vec<u8>],
    chunksize: usize,
) -> Result<bool, &'static str> {
    if chunksize == 0 {
        return Ok(false);
    }
    for (idx, chunk) in chunks.iter().enumerate() {
        let (chunk_nbytes, _, _) = compress::chunk_sizes(chunk)?;
        let is_last = idx + 1 == chunks.len();
        if chunk_nbytes > chunksize || (!is_last && chunk_nbytes != chunksize) {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Frame format implementation.
///
/// The frame format uses msgpack encoding for the header and stores
/// compressed chunks contiguously with an offset index.
pub mod frame {
    use super::*;

    // Msgpack format markers
    const MSGPACK_FIXARRAY_14: u8 = 0x9E; // fixarray with 14 elements
    const MSGPACK_STR8: u8 = 0xA8; // fixstr of 8 bytes
    const MSGPACK_INT32: u8 = 0xD2;
    const MSGPACK_UINT64: u8 = 0xCF;
    const MSGPACK_INT64: u8 = 0xD3;
    const MSGPACK_INT16: u8 = 0xD1;
    const MSGPACK_STR4: u8 = 0xA4; // fixstr of 4 bytes
    const MSGPACK_STR16: u8 = 0xDA;
    const MSGPACK_BIN32: u8 = 0xC6;
    const MSGPACK_UINT16: u8 = 0xCD;
    const MSGPACK_UINT32: u8 = 0xCE;
    const MSGPACK_MAP16: u8 = 0xDE;
    const MSGPACK_ARRAY16: u8 = 0xDC;
    const MSGPACK_TRUE: u8 = 0xC3;
    const MSGPACK_FALSE: u8 = 0xC2;
    const MSGPACK_FIXEXT16: u8 = 0xD8;

    const FRAME_MAGIC: &[u8] = b"b2frame\0";
    pub(super) const FRAME_HEADER_MIN_LEN: usize = 87;

    pub(super) fn declared_frame_size_prefix(data: &[u8]) -> Option<usize> {
        if data.len() < 24
            || data[0] != MSGPACK_FIXARRAY_14
            || data[1] != MSGPACK_STR8
            || &data[2..10] != FRAME_MAGIC
            || data[15] != MSGPACK_UINT64
        {
            return None;
        }
        usize::try_from(u64::from_be_bytes(data[16..24].try_into().ok()?)).ok()
    }

    pub(super) fn declared_frame_size(data: &[u8]) -> Option<usize> {
        let frame_size = declared_frame_size_prefix(data)?;
        (frame_size <= data.len()).then_some(frame_size)
    }

    /// Whether the chunks are made of variable-length blocks. They are public, so
    /// `Schunk::vlblocks` may be out of date.
    pub(super) fn has_vlblocks(schunk: &Schunk) -> bool {
        schunk
            .chunks
            .first()
            .and_then(|chunk| ChunkHeader::read(chunk).ok())
            .is_some_and(|header| header.vl_blocks())
    }

    /// Frames cannot hold regular chunks and chunks with VL-blocks together, nor
    /// chunks that are damaged or cut off.
    pub(super) fn validate_chunk_kinds(schunk: &Schunk) -> std::io::Result<()> {
        let is_damaged = |chunk: &Vec<u8>| {
            ChunkHeader::read(chunk).is_err()
                || !compress::chunk_sizes(chunk).is_ok_and(|(_, cbytes, _)| cbytes <= chunk.len())
        };
        if schunk.chunks.iter().any(is_damaged) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "Cannot write a damaged chunk to a frame",
            ));
        }
        let vlblocks = has_vlblocks(schunk);
        let is_other_kind = |chunk: &Vec<u8>| {
            ChunkHeader::read(chunk).is_ok_and(|header| header.vl_blocks() != vlblocks)
        };
        if schunk.chunks.iter().any(is_other_kind) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "Cannot mix regular and VL-block chunks",
            ));
        }
        Ok(())
    }

    /// Return a chunkless view of a schunk whose chunks hold no data at all.
    ///
    /// C treats every frame with zero `nbytes` as having no chunks and expects
    /// the trailer right after the header, so neither empty chunks nor an
    /// offsets chunk may be written.
    fn chunkless_view(schunk: &Schunk) -> Option<Schunk> {
        let has_data = |chunk: &Vec<u8>| ChunkHeader::read(chunk).map_or(true, |h| h.nbytes != 0);
        if schunk.chunks.is_empty() || schunk.chunks.iter().any(has_data) {
            return None;
        }
        let mut view = schunk.detached_with_chunks(Vec::new());
        view.frame_offsets = None;
        view.variable_chunks = false;
        view.vlblocks = false;
        Some(view)
    }

    /// `schunk` with its chunks as they are now, copied only if views share them.
    fn with_current_chunks(schunk: &Schunk) -> Cow<'_, Schunk> {
        match schunk.has_shared_chunks() {
            true => Cow::Owned(schunk.clone()),
            false => Cow::Borrowed(schunk),
        }
    }

    /// Write a frame from a schunk.
    pub fn write_frame(schunk: &Schunk) -> Vec<u8> {
        let schunk = with_current_chunks(schunk);
        let view = chunkless_view(&schunk);
        let schunk = view.as_ref().unwrap_or(&schunk);
        let nbytes: i64 = schunk
            .chunks
            .iter()
            .filter_map(|chunk| ChunkHeader::read(chunk).ok())
            .map(|header| i64::from(header.nbytes))
            .sum();
        let chunksize = derive_frame_chunksize(schunk);
        let special_typesize = special_offset_typesize(schunk, chunksize);
        let cbytes: i64 = schunk
            .chunks
            .iter()
            .map(|chunk| stored_frame_chunk_len(chunk, special_typesize) as i64)
            .sum();

        // Build header first to know its size
        let header = build_header(schunk, nbytes, cbytes, chunksize);
        let header_size = header.len();

        // Build the offset index as a Blosc2 chunk with int64 offsets
        let offsets_data = build_offsets(schunk, header_size, special_typesize);
        let offsets_chunk = if !offsets_data.is_empty() {
            build_offsets_chunk(&offsets_data)
        } else {
            Vec::new()
        };

        // Build trailer
        let trailer = build_trailer(schunk);

        // Assemble the frame
        let frame_size = header_size + cbytes as usize + offsets_chunk.len() + trailer.len();
        let mut frame = Vec::with_capacity(frame_size);
        frame.extend_from_slice(&header);

        // Data chunks
        for chunk in &schunk.chunks {
            let stored = stored_frame_chunk(chunk, special_typesize);
            if let Some(stored) = stored.expect("special chunk was checked for its length") {
                frame.extend_from_slice(&stored);
            }
        }

        // Offset index
        frame.extend_from_slice(&offsets_chunk);

        // Trailer
        frame.extend_from_slice(&trailer);

        // Update frame_size in header (bytes 16-23, big-endian uint64)
        let actual_size = frame.len() as u64;
        frame[16..24].copy_from_slice(&actual_size.to_be_bytes());

        frame
    }

    /// Write a frame directly to a writer without materializing the whole frame.
    pub fn write_frame_to_writer<W: Write>(schunk: &Schunk, writer: &mut W) -> std::io::Result<()> {
        write_frame_to_writer_active_chunks(&with_current_chunks(schunk), writer)
    }

    /// Seekable writer for fixed-size regular contiguous frames.
    ///
    /// This is used by the CLI to avoid retaining every compressed chunk in
    /// memory. It reuses the normal frame helpers for headers, trailers,
    /// special offsets, and offset-index encoding, but deliberately rejects
    /// variable-sized or VL-block sequences so those stay on the general
    /// [`Schunk`] path.
    pub struct FixedFrameStreamWriter<W: Write + Seek> {
        schunk: Schunk,
        writer: W,
        offsets: Vec<u64>,
        nbytes: i64,
        cbytes: i64,
        data_cbytes: u64,
        chunksize: usize,
        last_nbytes: Option<usize>,
        header_len: usize,
        finished: bool,
    }

    impl<W: Write + Seek> FixedFrameStreamWriter<W> {
        pub fn new(template: &Schunk, mut writer: W) -> std::io::Result<Self> {
            let mut schunk = template.clone();
            schunk.chunks.clear();
            schunk.nbytes = 0;
            schunk.cbytes = 0;
            schunk.chunksize = 0;
            schunk.variable_chunks = false;
            schunk.vlblocks = false;
            let header = build_header(&schunk, 0, 0, -1);
            writer.write_all(&header)?;
            Ok(Self {
                schunk,
                writer,
                offsets: Vec::new(),
                nbytes: 0,
                cbytes: 0,
                data_cbytes: 0,
                chunksize: 0,
                last_nbytes: None,
                header_len: header.len(),
                finished: false,
            })
        }

        pub fn append_compressed_chunk(&mut self, chunk: &[u8]) -> std::io::Result<()> {
            if self.finished {
                return Err(std::io::Error::other("Frame stream already finished"));
            }
            let header = ChunkHeader::read(chunk)
                .map_err(|err| std::io::Error::new(std::io::ErrorKind::InvalidData, err))?;
            if header.vl_blocks() {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "streamed frame writer only supports regular chunks",
                ));
            }
            let (chunk_nbytes, chunk_cbytes, _) = compress::chunk_sizes(chunk)
                .map_err(|err| std::io::Error::new(std::io::ErrorKind::InvalidData, err))?;
            if chunk.len() < chunk_cbytes {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "compressed chunk shorter than declared size",
                ));
            }

            if let Some(last_nbytes) = self.last_nbytes {
                if last_nbytes < self.chunksize || chunk_nbytes > self.chunksize {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidInput,
                        "streamed frame writer only supports fixed-size chunk sequences",
                    ));
                }
            } else {
                if chunk_nbytes == 0 {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidInput,
                        "streamed frame writer does not support empty first chunks",
                    ));
                }
                self.chunksize = chunk_nbytes;
            }

            let special_typesize = special_offset_typesize(&self.schunk, self.chunksize as i32);
            if let Some(special) = special_offset_for_chunk(chunk, special_typesize) {
                self.offsets.push(special);
            } else {
                self.offsets.push(self.data_cbytes);
                if let Some(stored) = stored_frame_chunk(chunk, special_typesize)? {
                    self.writer.write_all(&stored)?;
                    self.data_cbytes = self
                        .data_cbytes
                        .checked_add(stored.len() as u64)
                        .ok_or_else(|| {
                            std::io::Error::new(
                                std::io::ErrorKind::InvalidData,
                                "frame data size overflow",
                            )
                        })?;
                }
            }

            self.nbytes = self
                .nbytes
                .checked_add(chunk_nbytes as i64)
                .ok_or_else(|| {
                    std::io::Error::new(std::io::ErrorKind::InvalidData, "nbytes overflow")
                })?;
            self.cbytes = self
                .cbytes
                .checked_add(chunk_cbytes as i64)
                .ok_or_else(|| {
                    std::io::Error::new(std::io::ErrorKind::InvalidData, "cbytes overflow")
                })?;
            self.last_nbytes = Some(chunk_nbytes);
            Ok(())
        }

        pub fn nbytes(&self) -> i64 {
            self.nbytes
        }

        pub fn cbytes(&self) -> i64 {
            self.cbytes
        }

        pub fn finish(mut self) -> std::io::Result<W> {
            self.finished = true;
            self.schunk.nbytes = self.nbytes;
            self.schunk.cbytes = self.cbytes;
            self.schunk.chunksize = self.chunksize;
            self.schunk.variable_chunks = false;
            self.schunk.vlblocks = false;

            let mut header = build_header(
                &self.schunk,
                self.nbytes,
                self.data_cbytes as i64,
                if self.offsets.is_empty() {
                    -1
                } else {
                    self.chunksize as i32
                },
            );
            if header.len() != self.header_len {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "streamed frame header size changed",
                ));
            }
            let offsets_data = offsets_bytes(&self.offsets);
            let offsets_chunk = if offsets_data.is_empty() {
                Vec::new()
            } else {
                build_offsets_chunk(&offsets_data)
            };
            let trailer = build_trailer(&self.schunk);
            let frame_size =
                header.len() + self.data_cbytes as usize + offsets_chunk.len() + trailer.len();
            header[16..24].copy_from_slice(&(frame_size as u64).to_be_bytes());

            self.writer.seek(SeekFrom::Start(0))?;
            self.writer.write_all(&header)?;
            self.writer.seek(SeekFrom::End(0))?;
            self.writer.write_all(&offsets_chunk)?;
            self.writer.write_all(&trailer)?;
            self.writer.flush()?;
            Ok(self.writer)
        }
    }

    fn write_frame_to_writer_active_chunks<W: Write>(
        schunk: &Schunk,
        writer: &mut W,
    ) -> std::io::Result<()> {
        validate_for_frame(schunk)?;
        let view = chunkless_view(schunk);
        let schunk = view.as_ref().unwrap_or(schunk);
        let nbytes: i64 = schunk
            .chunks
            .iter()
            .filter_map(|chunk| ChunkHeader::read(chunk).ok())
            .map(|header| i64::from(header.nbytes))
            .sum();
        let chunksize = derive_frame_chunksize(schunk);
        let special_typesize = special_offset_typesize(schunk, chunksize);
        let cbytes: i64 = schunk
            .chunks
            .iter()
            .map(|chunk| stored_frame_chunk_len(chunk, special_typesize) as i64)
            .sum();

        let mut header = build_header(schunk, nbytes, cbytes, chunksize);
        let offsets_data = build_offsets(schunk, header.len(), special_typesize);
        let offsets_chunk = if offsets_data.is_empty() {
            Vec::new()
        } else {
            build_offsets_chunk(&offsets_data)
        };
        let trailer = build_trailer(schunk);

        let frame_size = header.len() + cbytes as usize + offsets_chunk.len() + trailer.len();
        header[16..24].copy_from_slice(&(frame_size as u64).to_be_bytes());

        writer.write_all(&header)?;
        for chunk in &schunk.chunks {
            if let Some(stored) = stored_frame_chunk(chunk, special_typesize)? {
                writer.write_all(&stored)?;
            }
        }
        writer.write_all(&offsets_chunk)?;
        writer.write_all(&trailer)?;
        Ok(())
    }

    /// Write a sparse frame directory with c-blosc2-compatible chunk files.
    pub fn write_sframe_dir(schunk: &Schunk, path: &Path) -> std::io::Result<()> {
        let path = &resolve_sframe_dir(path);
        let (_change, timeout) = lock_sframe_writers(sframe_slot(path));
        let staging = SframeStagingDir::new(path)?;
        write_sframe_dir_contents(schunk, staging.path())?;
        staging.publish(path, timeout).map(|_| ())
    }

    pub(crate) fn write_sframe_dir_at(
        schunk: &Schunk,
        path: &Path,
        offset: u64,
    ) -> std::io::Result<(i64, Option<FileIdentity>)> {
        validate_for_frame(schunk)
            .map_err(|err| std::io::Error::new(std::io::ErrorKind::InvalidData, err))?;
        let path = &resolve_sframe_dir(path);
        let index_path = path.join("chunks.b2frame");
        let (_change, timeout) = lock_sframe_writers(sframe_slot(path));
        // What surrounds the old frame in the index file.
        let surroundings = {
            if offset == 0 && !index_path.try_exists()? {
                None
            } else {
                let mut source = open_frame_file(&index_path)?;
                let old_frame_len = declared_frame_len(&mut source, offset)?;
                let (mut before, mut after) = (Vec::new(), Vec::new());
                source.rewind()?;
                Read::by_ref(&mut source)
                    .take(offset)
                    .read_to_end(&mut before)?;
                source.seek(SeekFrom::Start(offset + old_frame_len))?;
                source.read_to_end(&mut after)?;
                Some((before, after))
            }
        };
        let staging = SframeStagingDir::new(path)?;
        write_sframe_dir_contents(schunk, staging.path())?;
        let staged_index = staging.path().join("chunks.b2frame");
        let index_len = std::fs::metadata(&staged_index)?.len();
        if let Some((mut index, after)) = surroundings {
            if !index.is_empty() || !after.is_empty() {
                index.extend(std::fs::read(&staged_index)?);
                index.extend(after);
                std::fs::write(&staged_index, index)?;
            }
        }
        let identity = staging.publish(path, timeout)?;
        let index_len = i64::try_from(index_len).map_err(|_| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "Sparse frame index too large",
            )
        })?;
        Ok((index_len, identity))
    }

    /// Turn the sparse frame described by `old` into one of `schunk` by writing only the
    /// chunks that are not in it, and the index file. Returns its new state, or `None`,
    /// without any change, if the whole directory has to be written.
    ///
    /// This needs a lock against other processes, see [`lock_sframe_index`], and is only done
    /// on Unix. Elsewhere chunks can only be appended without writing everything.
    ///
    /// Chunks that were changed have to be marked with [`NEW_SPARSE_CHUNK`]. Only those
    /// that were edited directly are found by their [`chunk_fingerprint`].
    ///
    /// If [`sparse_ids_fit`] does not hold, everything is written. The frame then has fewer
    /// bytes than its largest ID, so this costs little.
    ///
    /// Chunk files are never overwritten: a new chunk gets a new ID, also in place of
    /// another one. As the largest ID never gets smaller, none is used a second time as
    /// long as the directory exists. So a reader with an old index gets the right chunk
    /// or none, even in another process.
    pub(super) fn change_sframe(
        old: &AppendState,
        schunk: &Schunk,
    ) -> std::io::Result<Option<AppendState>> {
        let wanted = schunk.frame_offsets.as_ref();
        let Some(wanted) = wanted.filter(|ids| ids.len() == schunk.chunks.len()) else {
            return Ok(None);
        };
        let is_attached = schunk.attached_frame.as_ref() == Some(&old.frame);
        if cfg!(not(unix))
            || !is_attached
            || old.frame.storage != FrameStorage::Sparse
            || !has_data(schunk)
        {
            return Ok(None);
        }
        validate_for_frame(schunk)
            .map_err(|err| std::io::Error::new(std::io::ErrorKind::InvalidData, err))?;

        let special_typesize = special_offset_typesize(schunk, derive_frame_chunksize(schunk));
        let stored = old.offsets.iter().zip(&old.fingerprints);
        // Chunks that keep their file are taken out.
        let mut unused: std::collections::HashMap<u64, Fingerprint> = stored
            .filter(|(&offset, _)| special_type_from_offset(offset).is_none())
            .map(|(&id, &fingerprint)| (id, fingerprint))
            .collect();
        let old_max = unused.keys().copied().max();
        let mut new_ids = old_max.map_or(0, |id| id + 1)..=u64::from(u32::MAX);

        let mut offsets = Vec::with_capacity(schunk.chunks.len());
        let mut fingerprints = Vec::with_capacity(schunk.chunks.len());
        let mut new_chunks = Vec::new();
        let mut data_cbytes = 0u64;
        let mut kept = std::collections::HashSet::new();
        // Index and size of the smallest chunk that keeps its file.
        let mut smallest: Option<(usize, usize)> = None;
        for (idx, (chunk, id)) in schunk.chunks.iter().zip(wanted).enumerate() {
            let fingerprint = chunk_fingerprint(chunk);
            fingerprints.push(fingerprint);
            if let Some(special) = special_offset_for_chunk(chunk, special_typesize) {
                offsets.push(special);
                continue;
            }
            let is_marked = id & NEW_SPARSE_CHUNK != 0;
            if !is_marked && unused.get(id) == Some(&fingerprint) {
                unused.remove(id);
                let len = stored_frame_chunk_len(chunk, special_typesize);
                data_cbytes += len as u64;
                if smallest.is_none_or(|(_, smallest)| len < smallest) {
                    smallest = Some((idx, len));
                }
                offsets.push(*id);
                kept.insert(*id);
                continue;
            }
            let stored = stored_frame_chunk(chunk, special_typesize)?;
            let (Some(stored), Some(id)) = (stored, new_ids.next()) else {
                return Ok(None);
            };
            data_cbytes += stored.len() as u64;
            offsets.push(id);
            new_chunks.push((id, stored));
        }
        if new_chunks.is_empty() && old_max.is_some_and(|max| unused.contains_key(&max)) {
            // Without a new chunk, the largest ID would be free for another one later.
            // Moving any chunk keeps it from being used again.
            let (Some((idx, _)), Some(id)) = (smallest, new_ids.next()) else {
                return Ok(None);
            };
            let Some(stored) = stored_frame_chunk(&schunk.chunks[idx], special_typesize)? else {
                return Ok(None);
            };
            unused.insert(offsets[idx], fingerprints[idx]);
            offsets[idx] = id;
            new_chunks.push((id, stored));
        }

        if !sparse_ids_fit(&offsets, data_cbytes) {
            // The IDs start from zero again in a new directory.
            return Ok(None);
        }
        let (header, tail) = header_and_tail(schunk, &offsets, data_cbytes, true);
        let new_chunks = new_chunks.iter().map(|(id, chunk)| (*id, chunk));
        let removed: Vec<u64> = unused.into_keys().collect();
        let file = publish_sframe_change(old, new_chunks, &header, &tail, &removed, kept)?;
        Ok(file.map(|file| AppendState {
            frame: old.frame.clone(),
            file,
            header,
            tail,
            offsets,
            data_cbytes,
            is_only_read: false,
            fingerprints,
        }))
    }

    /// Add chunk files to the sparse frame described by `state`, then replace its
    /// index file, and then remove the chunk files `removed`. There is a complete frame
    /// at any time. Returns the identity of the index file, or `None`, without any
    /// change, if the frame is not exactly as `state` says. After an error there
    /// are no new files. Files that cannot be removed do not matter.
    ///
    /// Nothing is changed either if a file of the chunk IDs `kept` is missing. Their lengths
    /// are not compared, which would take longer than all the rest. Files that no
    /// index refers to, left there by a crash, stay until all of the frame is written. They
    /// could belong to a change by C or an older version, which do not know the lock.
    pub(super) fn publish_sframe_change<'a>(
        state: &AppendState,
        chunks: impl Iterator<Item = (u64, &'a Cow<'a, [u8]>)>,
        header: &[u8],
        tail: &[u8],
        removed: &[u64],
        mut kept: std::collections::HashSet<u64>,
    ) -> std::io::Result<Option<FileIdentity>> {
        let dir = &state.frame.path;
        let index_path = dir.join("chunks.b2frame");
        // Nobody may replace the directory meanwhile.
        let slot = sframe_slot(dir);
        let (_change, timeout) = lock_sframe_writers(slot);
        // Without a lock, two processes could remove files that the other one needs. Other
        // systems only get here for chunks that are appended.
        let index_lock = lock_sframe_index(&index_path, Instant::now() + timeout)?;
        if cfg!(unix) && !matches!(index_lock, SframeLock::Locked(_)) {
            return Ok(None);
        }
        let _lock = lock_sframe_for_writing(slot);
        let unchanged = state.frame.offset == 0
            && std::fs::symlink_metadata(&index_path)
                .is_ok_and(|m| m.is_file() && FileIdentity::of(&m) == Some(state.file))
            && std::fs::read(&index_path).is_ok_and(|index| {
                index.strip_prefix(state.header.as_slice()) == Some(state.tail.as_slice())
            });
        if !unchanged {
            return Ok(None);
        }
        if !kept.is_empty() {
            for entry in std::fs::read_dir(dir)? {
                if let Some(id) = sframe_chunk_id(&entry?.file_name()) {
                    kept.remove(&id);
                }
            }
            if !kept.is_empty() {
                return Ok(None);
            }
        }

        let mut options = std::fs::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
        let mut added = Vec::new();
        let write = || {
            #[cfg(unix)]
            let permissions = std::fs::metadata(&index_path)?.permissions();
            for (chunk_id, data) in chunks {
                let path = sframe_chunk_path_for_id(dir, chunk_id)
                    .map_err(|err| std::io::Error::new(std::io::ErrorKind::InvalidInput, err))?;
                let mut file = options.open(&path)?;
                added.push(path);
                #[cfg(unix)]
                let _ = file.set_permissions(permissions.clone());
                file.write_all(data)?;
                after_sframe_step("chunk");
            }
            let (staging, mut file) = ContiguousFrameStagingFile::create(&index_path)?;
            file.write_all(header)?;
            file.write_all(tail)?;
            if !removed.is_empty() {
                // The old one is not at its place any more while files are removed.
                #[cfg(unix)]
                file.try_lock()
                    .map_err(|_| std::io::ErrorKind::Unsupported)?;
            }
            after_sframe_step("new index");
            let identity = staging.publish(&index_path)?;
            Ok(Some((identity.unwrap_or(state.file), file)))
        };
        let result: std::io::Result<_> = write();
        if result.is_ok() {
            after_sframe_step("index");
            for &id in removed {
                if let Ok(path) = sframe_chunk_path_for_id(dir, id) {
                    let _ = std::fs::remove_file(path);
                    after_sframe_step("removed");
                }
            }
        }
        if result.is_err() {
            for path in &added {
                let _ = std::fs::remove_file(path);
            }
        }
        match result {
            // Somebody else's file has the name of a new chunk, the directory is read-only,
            // or there are no locks. Replacing the directory may still work.
            Err(err)
                if matches!(
                    err.kind(),
                    std::io::ErrorKind::AlreadyExists
                        | std::io::ErrorKind::PermissionDenied
                        | std::io::ErrorKind::Unsupported
                ) =>
            {
                Ok(None)
            }
            // This also unlocks the file.
            result => result.map(|written| written.map(|(identity, _)| identity)),
        }
    }

    /// What [`lock_sframe_index`] found.
    enum SframeLock {
        /// Nobody else changes or replaces the frame until this file is closed.
        Locked(std::fs::File),
        /// The file system or the operating system has no locks, so nobody changes the
        /// frame in place. Or we may not open the file, and others who may are not noticed.
        Unsupported,
        /// There is something else in place of the file, such as a FIFO.
        NotAFile,
        /// There is no index file, and maybe no directory.
        Missing,
    }

    /// Keep other processes from changing a sparse frame in place, or from replacing its
    /// directory meanwhile. C does not know this lock, nor do older versions of this crate.
    /// Some network file systems only lock out processes on the same machine.
    ///
    /// If somebody else holds the lock until `deadline`, the error is `TimedOut`.
    fn lock_sframe_index(index_path: &Path, deadline: Instant) -> std::io::Result<SframeLock> {
        use std::io::ErrorKind;
        // Elsewhere the lock would be in the way of readers, and of replacing the file.
        while cfg!(unix) {
            // Opening a FIFO would wait.
            match std::fs::metadata(index_path) {
                Ok(metadata) if metadata.is_file() => {}
                Ok(_) => return Ok(SframeLock::NotAFile),
                Err(err) if err.kind() == ErrorKind::PermissionDenied => break,
                // A link that leads nowhere is there, too.
                Err(_) if std::fs::symlink_metadata(index_path).is_ok_and(|m| !m.is_file()) => {
                    return Ok(SframeLock::NotAFile);
                }
                Err(err) if err.kind() == ErrorKind::NotFound => return Ok(SframeLock::Missing),
                Err(err) => return Err(err),
            }
            match open_for_locking(index_path) {
                Ok(file) => match file.try_lock() {
                    Ok(()) => {
                        let now = std::fs::metadata(index_path);
                        let is_same = now.is_ok_and(|now| {
                            file.metadata()
                                .is_ok_and(|m| inode_of(&m) == inode_of(&now))
                        });
                        if is_same {
                            return Ok(SframeLock::Locked(file));
                        }
                    }
                    Err(std::fs::TryLockError::WouldBlock) => {}
                    Err(std::fs::TryLockError::Error(err)) => {
                        if err.kind() != ErrorKind::Interrupted {
                            break;
                        }
                    }
                },
                Err(err) if err.kind() == ErrorKind::PermissionDenied => break,
                // It is looked for again.
                Err(err) if err.kind() == ErrorKind::NotFound => {}
                // Such as too many open files. Others may well have a lock.
                Err(err) => return Err(err),
            }
            wait_for_sframe_change(deadline)?;
        }
        Ok(SframeLock::Unsupported)
    }

    fn open_for_locking(path: &Path) -> std::io::Result<std::fs::File> {
        // Network file systems need a file that is open for writing.
        let mut options = std::fs::OpenOptions::new();
        let file = options.read(true).write(true).open(path);
        file.or_else(|_| std::fs::File::open(path))
    }

    /// Before looking again at what another process changes.
    fn wait_for_sframe_change(deadline: Instant) -> std::io::Result<()> {
        if Instant::now() > deadline {
            let kind = std::io::ErrorKind::TimedOut;
            return Err(std::io::Error::new(kind, SFRAME_LOCKED));
        }
        std::thread::sleep(Duration::from_millis(1));
        Ok(())
    }

    fn write_sframe_dir_contents(schunk: &Schunk, path: &Path) -> std::io::Result<()> {
        let schunk = with_current_chunks(schunk);
        let view = chunkless_view(&schunk);
        let schunk = view.as_ref().unwrap_or(&schunk);
        validate_for_frame(schunk)?;

        let nbytes: i64 = schunk
            .chunks
            .iter()
            .filter_map(|chunk| ChunkHeader::read(chunk).ok())
            .map(|header| i64::from(header.nbytes))
            .sum();
        let chunksize = derive_frame_chunksize(schunk);
        let special_typesize = special_offset_typesize(schunk, chunksize);
        let cbytes: i64 = schunk
            .chunks
            .iter()
            .map(|chunk| stored_frame_chunk_len(chunk, special_typesize) as i64)
            .sum();

        let mut header = build_header(schunk, nbytes, cbytes, chunksize);
        header[26] = 1;

        if schunk.chunks.len() > u32::MAX as usize {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "too many sparse frame chunks",
            ));
        }
        let offsets = sparse_offsets(schunk);
        let offsets_data = offsets_bytes(&offsets);
        let offsets_chunk = if offsets_data.is_empty() {
            Vec::new()
        } else {
            build_offsets_chunk(&offsets_data)
        };
        let trailer = build_trailer(schunk);

        let frame_size = header.len() + offsets_chunk.len() + trailer.len();
        header[16..24].copy_from_slice(&(frame_size as u64).to_be_bytes());

        for (chunk, &chunk_id) in schunk.chunks.iter().zip(&offsets) {
            if let Some(stored) = stored_frame_chunk(chunk, special_typesize)? {
                let chunk_id = u32::try_from(chunk_id).map_err(|_| {
                    std::io::Error::new(
                        std::io::ErrorKind::InvalidInput,
                        "sparse chunk ID exceeds filename space",
                    )
                })?;
                std::fs::write(sframe_chunk_path(path, chunk_id), &stored)?;
            }
        }

        let mut index = Vec::with_capacity(frame_size);
        index.extend_from_slice(&header);
        index.extend_from_slice(&offsets_chunk);
        index.extend_from_slice(&trailer);
        std::fs::write(path.join("chunks.b2frame"), index)
    }

    /// Whether `name` is a file name used inside sparse frame directories.
    fn is_sframe_file_name(name: &std::ffi::OsStr) -> bool {
        name == "chunks.b2frame" || sframe_chunk_id(name).is_some()
    }

    /// The ID of a chunk file.
    fn sframe_chunk_id(name: &std::ffi::OsStr) -> Option<u64> {
        let id = name.to_str()?.strip_suffix(".chunk")?;
        let is_id = id.len() == 8 && id.bytes().all(|b| b.is_ascii_hexdigit());
        u64::from_str_radix(id, 16).ok().filter(|_| is_id)
    }

    /// Refuse to replace a directory that does not hold a sparse frame.
    ///
    /// C never replaces an existing directory. Here an existing sparse frame may
    /// be rewritten; [`move_foreign_entries`] keeps whatever else is in it.
    fn ensure_replaceable_sframe_dir(target: &Path) -> std::io::Result<()> {
        if !target.exists() {
            return Ok(());
        }
        let mut is_empty = true;
        let mut has_index = false;
        for entry in std::fs::read_dir(target)? {
            let entry = entry?;
            is_empty = false;
            has_index |= entry.file_name() == "chunks.b2frame" && !entry.file_type()?.is_dir();
        }
        if !is_empty && !has_index {
            return Err(std::io::Error::new(
                std::io::ErrorKind::AlreadyExists,
                "directory exists and is not a sparse frame",
            ));
        }
        Ok(())
    }

    /// Move everything that is not a file of the frame from `from` to `to`. After
    /// an error everything that was already moved is moved back.
    fn move_foreign_entries(from: &Path, to: &Path) -> std::io::Result<()> {
        let mut moved = Vec::new();
        let mut move_all = || {
            for entry in std::fs::read_dir(from)? {
                let entry = entry?;
                let name = entry.file_name();
                if !is_sframe_file_name(&name) || entry.file_type()?.is_dir() {
                    std::fs::rename(entry.path(), to.join(&name))?;
                    moved.push(name);
                }
            }
            Ok(())
        };
        let result = move_all();
        if result.is_err() {
            for name in &moved {
                let _ = std::fs::rename(to.join(name), from.join(name));
            }
        }
        result
    }

    /// Remove the frame files of a sparse frame directory, and the directory
    /// itself once nothing else is left in it.
    fn remove_sframe_dir(path: &Path) {
        #[cfg(unix)]
        if let Ok(metadata) = std::fs::metadata(path) {
            // Nothing can be removed from a read-only directory.
            use std::os::unix::fs::PermissionsExt;
            let mode = metadata.permissions().mode();
            if mode & 0o700 != 0o700 {
                let mode = std::fs::Permissions::from_mode(mode | 0o700);
                let _ = std::fs::set_permissions(path, mode);
            }
        }
        if let Ok(entries) = std::fs::read_dir(path) {
            for entry in entries.flatten() {
                if is_sframe_file_name(&entry.file_name()) {
                    let _ = std::fs::remove_file(entry.path());
                }
            }
        }
        let _ = std::fs::remove_dir(path);
    }

    struct SframeStagingDir {
        path: PathBuf,
        cleanup: bool,
    }

    impl SframeStagingDir {
        fn new(target: &Path) -> std::io::Result<Self> {
            if target.exists() && !target.is_dir() {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::AlreadyExists,
                    "sparse frame path exists and is not a directory",
                ));
            }
            ensure_replaceable_sframe_dir(target)?;
            let parent = target.parent().unwrap_or_else(|| Path::new("."));
            #[cfg_attr(not(unix), allow(unused_mut))]
            let mut builder = std::fs::DirBuilder::new();
            #[cfg(unix)]
            if target.exists() {
                // Private until `publish` gives it the permissions of the old one.
                std::os::unix::fs::DirBuilderExt::mode(&mut builder, 0o700);
            }
            #[cfg(unix)]
            if let Ok(old) = std::fs::metadata(target) {
                // `remove_sframe_dir` can remove the old files if we own the directory,
                // so that we may set its permissions, or if we may write to it.
                if std::fs::set_permissions(target, old.permissions()).is_err() {
                    let probe = target.join(staging_name(target, "sframe", "probe", 0));
                    std::fs::create_dir(&probe)?;
                    std::fs::remove_dir(&probe)?;
                }
            }
            for attempt in 0..1000u32 {
                let staging = parent.join(staging_name(target, "sframe", "tmp", attempt));
                match builder.create(&staging) {
                    Ok(()) => {
                        return Ok(Self {
                            path: staging,
                            cleanup: true,
                        });
                    }
                    Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => continue,
                    Err(err) => return Err(err),
                }
            }
            Err(std::io::Error::new(
                std::io::ErrorKind::AlreadyExists,
                "could not create unique sparse frame staging directory",
            ))
        }

        fn path(&self) -> &Path {
            &self.path
        }

        /// Give the new files the permissions of the index file they replace.
        #[cfg(unix)]
        fn take_file_permissions(&self, target: &Path) -> std::io::Result<()> {
            let Ok(old) = std::fs::metadata(target.join("chunks.b2frame")) else {
                return Ok(());
            };
            let new = std::fs::metadata(self.path.join("chunks.b2frame"))?;
            if new.permissions() != old.permissions() {
                for entry in std::fs::read_dir(&self.path)? {
                    let _ = std::fs::set_permissions(entry?.path(), old.permissions());
                }
            }
            Ok(())
        }

        /// Put the directory in place. Returns the identity of its index file.
        ///
        /// Another process may be changing the present frame in place. It finds all files
        /// by their paths, so it would change or remove those of the new one. Therefore a
        /// frame is only moved away with its lock, or if there are no locks at all.
        /// An error leaves the present one there if somebody has the lock for too long.
        fn publish(
            mut self,
            target: &Path,
            timeout: Duration,
        ) -> std::io::Result<Option<FileIdentity>> {
            let deadline = Instant::now() + timeout;
            loop {
                let lock = lock_sframe_index(&target.join("chunks.b2frame"), deadline)?;
                after_sframe_step("looked for index");
                let published = match lock {
                    SframeLock::Missing => self.put_in_free_place(target)?,
                    lock => self.replace(target, lock)?,
                };
                if let Some(identity) = published {
                    self.cleanup = false;
                    return Ok(identity);
                }
                wait_for_sframe_change(deadline)?;
            }
        }

        /// Make lazy handles notice that this is another frame.
        fn new_identity(&self) -> std::io::Result<Option<FileIdentity>> {
            let index = std::fs::metadata(self.path.join("chunks.b2frame"))?;
            let identity = FileIdentity::of_written(&index);
            FrameVersion::publish(&std::fs::metadata(&self.path)?);
            Ok(identity)
        }

        /// Put the directory in place if there is none, or an empty one. Returns `None` if
        /// there is a frame now.
        fn put_in_free_place(
            &self,
            target: &Path,
        ) -> std::io::Result<Option<Option<FileIdentity>>> {
            use std::io::ErrorKind;
            let _lock = lock_sframe_for_writing(sframe_slot(target));
            if let Ok(metadata) = std::fs::metadata(target) {
                let _ = std::fs::set_permissions(&self.path, metadata.permissions());
            }
            let identity = self.new_identity()?;
            // This never replaces a directory with anything in it.
            match std::fs::rename(&self.path, target) {
                Ok(()) => return Ok(Some(identity)),
                Err(err) => match err.kind() {
                    ErrorKind::DirectoryNotEmpty | ErrorKind::AlreadyExists => {}
                    _ => return Err(err),
                },
            }
            match ensure_replaceable_sframe_dir(target) {
                Err(err) if err.kind() != ErrorKind::NotFound => {
                    // Directories of frames always come with their index file.
                    let index = std::fs::symlink_metadata(target.join("chunks.b2frame"));
                    index.map(|_| None).map_err(|_| err)
                }
                _ => Ok(None),
            }
        }

        /// Put the directory in the place of another one. Returns `None` if that one is
        /// still there and has to be locked first.
        fn replace(
            &self,
            target: &Path,
            lock: SframeLock,
        ) -> std::io::Result<Option<Option<FileIdentity>>> {
            #[cfg(unix)]
            self.take_file_permissions(target)?;
            let _lock = lock_sframe_for_writing(sframe_slot(target));
            let identity = self.new_identity()?;
            let has_no_locks = matches!(lock, SframeLock::Unsupported);
            if has_no_locks && !target.exists() {
                std::fs::rename(&self.path, target)?;
                return Ok(Some(identity));
            }
            if !matches!(lock, SframeLock::Locked(_)) {
                ensure_replaceable_sframe_dir(target)?;
            }
            if let Ok(metadata) = std::fs::metadata(target) {
                let _ = std::fs::set_permissions(&self.path, metadata.permissions());
            }
            // An empty directory is replaced at once. So a backup is never empty, and no
            // other process can put its own one in the place of it.
            #[cfg(unix)]
            if has_no_locks && std::fs::rename(&self.path, target).is_ok() {
                return Ok(Some(identity));
            }

            // Nobody else may use the new frame before it is certain that it stays.
            let mut new_lock = open_for_locking(&self.path.join("chunks.b2frame"))
                .ok()
                .filter(|file| cfg!(unix) && file.try_lock().is_ok());

            let mut old_lock = None;
            let moved = match lock {
                SframeLock::Unsupported => Some(Self::move_to_backup(target)?),
                SframeLock::Locked(file) => match Self::move_locked_to_backup(target) {
                    Ok(backup) => {
                        old_lock = Some(file);
                        Some(backup)
                    }
                    // Some file systems do not rename a directory with an open file.
                    Err(_) => {
                        drop(file);
                        after_sframe_step("unlocked");
                        // Who has the lock now had it before the directory was moved, and
                        // goes on using the path. Others find out that it is gone.
                        Self::move_to_backup_if(target, |index| {
                            open_for_locking(index).is_ok_and(|file| file.try_lock().is_ok())
                        })?
                    }
                },
                // Frames are only changed in place if the index is a file.
                SframeLock::NotAFile | SframeLock::Missing => {
                    Self::move_to_backup_if(target, |index| {
                        !std::fs::metadata(index).is_ok_and(|metadata| metadata.is_file())
                    })?
                }
            };
            let Some(backup) = moved else {
                return Ok(None);
            };
            let mut renamed = std::fs::rename(&self.path, target);
            if renamed.is_err() && new_lock.take().is_some() {
                renamed = std::fs::rename(&self.path, target);
            }
            let published = renamed.and_then(|()| {
                after_sframe_step("directory");
                move_foreign_entries(&backup, target).inspect_err(|_| {
                    let _ = std::fs::rename(target, &self.path);
                })
            });
            drop(new_lock);
            match published {
                Ok(()) => {
                    // The new frame is in place and stays there. Leftovers of the
                    // old one are harmless, so a failed cleanup is not an error.
                    // Some file systems do not remove a file that is open. It is not closed
                    // earlier, as there is no directory between the two renames.
                    drop(old_lock);
                    remove_sframe_dir(&backup);
                    Ok(Some(identity))
                }
                Err(err) => {
                    Self::move_back(&backup, target, &err)?;
                    Err(err)
                }
            }
        }

        /// Undo [`Self::move_to_backup`] because of `err`.
        fn move_back(backup: &Path, target: &Path, err: &std::io::Error) -> std::io::Result<()> {
            // This never replaces a directory with anything in it either.
            std::fs::rename(backup, target).map_err(|rollback_err| {
                std::io::Error::new(
                    err.kind(),
                    format!(
                        "failed to publish sparse frame: {err}; failed to restore previous frame: {rollback_err}"
                    ),
                )
            })
        }

        /// Move the old directory out of the way without its lock, and back again if
        /// `is_unused` tells from the path of its index file there that somebody may be
        /// changing it in place. Meanwhile there is no directory, which only gives that
        /// process an error, unless a third one puts a new directory there just then.
        fn move_to_backup_if(
            target: &Path,
            is_unused: impl FnOnce(&Path) -> bool,
        ) -> std::io::Result<Option<PathBuf>> {
            let backup = Self::move_to_backup(target)?;
            if is_unused(&backup.join("chunks.b2frame")) {
                return Ok(Some(backup));
            }
            let err = std::io::Error::new(std::io::ErrorKind::TimedOut, SFRAME_LOCKED);
            Self::move_back(&backup, target, &err)?;
            Ok(None)
        }

        fn move_locked_to_backup(target: &Path) -> std::io::Result<PathBuf> {
            #[cfg(test)]
            if REFUSE_LOCKED_MOVES.get() {
                return Err(std::io::ErrorKind::PermissionDenied.into());
            }
            Self::move_to_backup(target)
        }

        /// Move the old directory out of the way, to the first name that is free.
        fn move_to_backup(target: &Path) -> std::io::Result<PathBuf> {
            let is_taken = |path: &Path| std::fs::symlink_metadata(path).is_ok();
            for attempt in 0..1000u32 {
                let backup = sframe_backup_path(target, attempt);
                if is_taken(&backup) {
                    continue;
                }
                match std::fs::rename(target, &backup) {
                    Ok(()) => return Ok(backup),
                    // Another process, or a frame whose cut name is the same, was faster.
                    Err(_) if is_taken(&backup) && is_taken(target) => continue,
                    Err(err) => return Err(err),
                }
            }
            Err(std::io::Error::new(
                std::io::ErrorKind::AlreadyExists,
                "could not create unique sparse frame backup directory",
            ))
        }
    }

    impl Drop for SframeStagingDir {
        fn drop(&mut self) {
            if self.cleanup {
                // Not `remove_dir_all`: after a failed `publish` that could not be
                // undone, files that do not belong to the frame may be in here.
                remove_sframe_dir(&self.path);
            }
        }
    }

    pub(super) fn offsets_bytes(offsets: &[u64]) -> Vec<u8> {
        let mut data = Vec::with_capacity(offsets.len() * 8);
        for &offset in offsets {
            data.extend_from_slice(&offset.to_le_bytes());
        }
        data
    }

    /// Build the contiguous-frame offsets array: little-endian `u64` offsets
    /// for each chunk relative to the start of the data section (offset 0
    /// being the first chunk just after the header).
    fn build_offsets(schunk: &Schunk, _header_size: usize, special_typesize: usize) -> Vec<u8> {
        let nchunks = schunk.chunks.len();
        if nchunks == 0 {
            return Vec::new();
        }

        let mut offsets = Vec::with_capacity(nchunks * 8);
        let mut coffset: u64 = 0;

        for chunk in &schunk.chunks {
            if let Some(special) = special_offset_for_chunk(chunk, special_typesize) {
                offsets.extend_from_slice(&special.to_le_bytes());
                continue;
            }
            offsets.extend_from_slice(&coffset.to_le_bytes());
            coffset += stored_frame_chunk_len(chunk, special_typesize) as u64;
        }

        offsets
    }

    /// Header, and offsets chunk plus trailer, of a frame whose chunks take up
    /// `cbytes` at `offsets`. The chunks must hold data.
    pub(super) fn header_and_tail(
        schunk: &Schunk,
        offsets: &[u64],
        cbytes: u64,
        sparse: bool,
    ) -> (Vec<u8>, Vec<u8>) {
        let nbytes: i64 = schunk
            .chunks
            .iter()
            .filter_map(|chunk| ChunkHeader::read(chunk).ok())
            .map(|header| i64::from(header.nbytes))
            .sum();
        let chunksize = derive_frame_chunksize(schunk);
        let mut header = build_header(schunk, nbytes, cbytes as i64, chunksize);
        let mut tail = build_offsets_chunk(&offsets_bytes(offsets));
        tail.extend(build_trailer(schunk));
        let mut frame_size = (header.len() + tail.len()) as u64;
        if sparse {
            header[26] = 1;
        } else {
            frame_size += cbytes;
        }
        header[16..24].copy_from_slice(&frame_size.to_be_bytes());
        (header, tail)
    }

    /// Make persisted sparse chunk IDs valid for the current chunks of `schunk`.
    ///
    /// Kept IDs stay stable, but an ID used by several chunks is left to the first
    /// one: even if the chunks are equal, C would change or delete all of them with
    /// one. Special offsets are only valid for chunks that are not stored. Returns
    /// `None` when the IDs cannot be reused and the caller has to number from zero.
    /// Marks with [`NEW_SPARSE_CHUNK`] are kept, and added to IDs that are chosen here.
    pub(super) fn normalized_sparse_offsets(schunk: &Schunk, offsets: &[u64]) -> Option<Vec<u64>> {
        if schunk.storage != FrameStorage::Sparse || offsets.len() != schunk.chunks.len() {
            return None;
        }
        let special_typesize = special_offset_typesize(schunk, derive_frame_chunksize(schunk));
        let mut next_id = offsets
            .iter()
            .filter(|&&offset| special_type_from_offset(offset).is_none())
            .map(|&offset| unmarked_sparse_offset(offset))
            .max()
            .map_or(Some(0), |max_id| max_id.checked_add(1))?;
        let mut used = std::collections::HashSet::with_capacity(offsets.len());
        let mut normalized = Vec::with_capacity(offsets.len());
        for (chunk, &offset) in schunk.chunks.iter().zip(offsets) {
            if let Some(special) = special_offset_for_chunk(chunk, special_typesize) {
                normalized.push(special);
            } else if special_type_from_offset(offset).is_none()
                && used.insert(unmarked_sparse_offset(offset))
            {
                normalized.push(offset);
            } else {
                normalized.push(next_id | NEW_SPARSE_CHUNK);
                next_id = next_id.checked_add(1)?;
            }
        }
        (next_id <= u64::from(u32::MAX) + 1).then_some(normalized)
    }

    /// Whether C opens a sparse frame with these IDs and `data_cbytes` of compressed data.
    /// Since 3.0.0 it checks IDs as if they were positions in a contiguous frame. Only
    /// small frames that were changed often have larger ones. IDs counted from zero
    /// always fit, as each chunk has a header.
    pub(super) fn sparse_ids_fit(offsets: &[u64], data_cbytes: u64) -> bool {
        offsets
            .iter()
            .filter(|&&offset| special_type_from_offset(offset).is_none())
            .max()
            .is_none_or(|max| max + BLOSC_EXTENDED_HEADER_LENGTH as u64 <= data_cbytes)
    }

    /// Chunk file IDs (or special offsets) that a sparse frame of `schunk` gets:
    /// the present ones if they can be reused, otherwise counted from zero.
    pub(super) fn sparse_offsets(schunk: &Schunk) -> Vec<u64> {
        let kept = schunk
            .frame_offsets
            .as_ref()
            .and_then(|offsets| normalized_sparse_offsets(schunk, offsets))
            .map(|ids| ids.into_iter().map(unmarked_sparse_offset).collect())
            .filter(|ids: &Vec<u64>| sparse_ids_fit(ids, frame_data_cbytes(schunk) as u64));
        kept.unwrap_or_else(|| {
            let special_typesize = special_offset_typesize(schunk, derive_frame_chunksize(schunk));
            let mut ids = 0u64..;
            schunk
                .chunks
                .iter()
                .filter_map(|chunk| {
                    special_offset_for_chunk(chunk, special_typesize).or_else(|| ids.next())
                })
                .collect()
        })
    }

    /// The chunk without bytes behind its end, which direct edits can leave there.
    pub(super) fn without_extra_bytes(chunk: &[u8]) -> &[u8] {
        compress::chunk_sizes(chunk)
            .ok()
            .and_then(|(_, cbytes, _)| chunk.get(..cbytes))
            .unwrap_or(chunk)
    }

    pub(super) fn stored_frame_chunk_len(chunk: &[u8], special_typesize: usize) -> usize {
        if special_offset_for_chunk(chunk, special_typesize).is_some() {
            return 0;
        }
        materialized_nbytes(chunk).map_or(without_extra_bytes(chunk).len(), |nbytes| {
            BLOSC_EXTENDED_HEADER_LENGTH + nbytes
        })
    }

    pub(super) fn frame_data_cbytes(schunk: &Schunk) -> i64 {
        let schunk = with_current_chunks(schunk);
        if chunkless_view(&schunk).is_some() {
            return 0;
        }
        let chunksize = derive_frame_chunksize(&schunk);
        let special_typesize = special_offset_typesize(&schunk, chunksize);
        schunk
            .chunks
            .iter()
            .map(|chunk| stored_frame_chunk_len(chunk, special_typesize) as i64)
            .sum()
    }

    /// What the frame stores for `chunk`, of [`stored_frame_chunk_len`] bytes, or
    /// `None` if its offset says it all.
    pub(super) fn stored_frame_chunk(
        chunk: &[u8],
        special_typesize: usize,
    ) -> std::io::Result<Option<Cow<'_, [u8]>>> {
        if special_offset_for_chunk(chunk, special_typesize).is_some() {
            return Ok(None);
        }
        if materialized_nbytes(chunk).is_none() {
            return Ok(Some(Cow::Borrowed(without_extra_bytes(chunk))));
        }
        materialized_special_chunk_for_frame(chunk)
            .map(|chunk| Some(Cow::Owned(chunk)))
            .map_err(std::io::Error::other)
    }

    /// Uncompressed size of a special chunk whose data has to be written out,
    /// since C does not read it from a frame otherwise.
    fn materialized_nbytes(chunk: &[u8]) -> Option<usize> {
        let header = ChunkHeader::read(chunk).ok()?;
        let nbytes = usize::try_from(header.nbytes).ok()?;
        let has_items = match header.special_type() {
            BLOSC2_SPECIAL_ZERO | BLOSC2_SPECIAL_UNINIT => true,
            BLOSC2_SPECIAL_NAN => {
                matches!(header.typesize, 4 | 8)
                    && nbytes.is_multiple_of(usize::from(header.typesize))
            }
            _ => false,
        };
        let stored = chunk.get(..usize::try_from(header.cbytes).ok()?)?;
        (has_items && compress::validate_chunk(stored).is_ok()).then_some(nbytes)
    }

    fn materialized_special_chunk_for_frame(chunk: &[u8]) -> Result<Vec<u8>, &'static str> {
        let header = ChunkHeader::read(chunk)?;
        let data = compress::decompress_chunk(chunk)?;
        let cparams = CParams {
            compcode: header.compcode(),
            compcode_meta: header.compcode_meta,
            clevel: 0,
            typesize: i32::from(header.typesize),
            blocksize: header.blocksize,
            filters: header.filters,
            filters_meta: header.filters_meta,
            ..Default::default()
        };
        let blocksize = header.blocksize.max(1) as usize;
        Ok(compress::memcpy_chunk(&data, &cparams, blocksize))
    }

    /// Typesize that chunk sizes must be a multiple of to be encoded as special
    /// offsets, or 0 when the frame cannot use special offsets at all.
    pub(super) fn special_offset_typesize(schunk: &Schunk, chunksize: i32) -> usize {
        if chunksize > 0 {
            schunk.cparams.typesize.max(1) as usize
        } else {
            0
        }
    }

    /// Return the special offset that stands for `chunk`, or `None` when the
    /// chunk has to be stored. C readers rebuild special chunks from the offset
    /// and reject sizes that are not a multiple of the frame typesize.
    pub(super) fn special_offset_for_chunk(chunk: &[u8], special_typesize: usize) -> Option<u64> {
        let header = ChunkHeader::read(chunk).ok()?;
        if special_typesize == 0
            || header.nbytes <= 0
            || !(header.nbytes as usize).is_multiple_of(special_typesize)
        {
            return None;
        }
        match header.special_type() {
            BLOSC2_SPECIAL_ZERO | BLOSC2_SPECIAL_NAN | BLOSC2_SPECIAL_UNINIT => {
                Some(encoded_special_offset(header.special_type()))
            }
            _ => None,
        }
    }

    pub(super) fn encoded_special_offset(special: u8) -> u64 {
        (1u64 << 63) | ((special as u64) << 56)
    }

    pub(super) fn special_type_from_offset(offset: u64) -> Option<u8> {
        if offset & (1u64 << 63) == 0 {
            return None;
        }
        let special = ((offset >> 56) as u8) & !(1 << 7);
        if offset != encoded_special_offset(special) {
            return None;
        }
        match special {
            BLOSC2_SPECIAL_ZERO | BLOSC2_SPECIAL_UNINIT | BLOSC2_SPECIAL_NAN => Some(special),
            _ => None,
        }
    }

    fn special_chunk_from_offset(
        offset: u64,
        logical_idx: usize,
        nchunks: usize,
        nbytes: i64,
        chunksize: usize,
        blocksize: i32,
        spec: &FrameChunkSpec,
    ) -> Result<Vec<u8>, String> {
        let special_type = special_type_from_offset(offset)
            .ok_or_else(|| "Invalid frame: invalid special chunk offset".to_string())?;
        let chunk_nbytes = special_chunk_nbytes(logical_idx, nchunks, nbytes, chunksize)?;
        synthetic_special_chunk_with_spec(special_type, chunk_nbytes, blocksize, spec)
    }

    fn special_chunk_nbytes(
        logical_idx: usize,
        nchunks: usize,
        nbytes: i64,
        chunksize: usize,
    ) -> Result<usize, String> {
        if nbytes < 0 {
            return Err("Invalid frame: negative nbytes".into());
        }
        if chunksize > 0 {
            if logical_idx + 1 == nchunks {
                (nbytes as usize)
                    .checked_sub(chunksize.saturating_mul(nchunks.saturating_sub(1)))
                    .ok_or_else(|| "Invalid frame: special chunk nbytes underflow".to_string())
            } else {
                Ok(chunksize)
            }
        } else if nchunks == 0 {
            Ok(0)
        } else {
            Err(
                "Invalid frame: a special chunk among variable-size chunks has no known size; \
                 the other chunks can be read with LazySchunk"
                    .into(),
            )
        }
    }

    fn synthetic_special_chunk_with_spec(
        special_type: u8,
        nbytes: usize,
        blocksize: i32,
        spec: &FrameChunkSpec,
    ) -> Result<Vec<u8>, String> {
        if nbytes > i32::MAX as usize {
            return Err("Invalid frame: special chunk is too large".to_string());
        }
        let mut cparams = CParams {
            typesize: spec.typesize,
            blocksize,
            ..Default::default()
        };
        let chunk_blocksize = compress::compute_blocksize(&cparams, nbytes as i32);
        cparams = compress::normalized_cparams(&cparams);
        let typesize = cparams.typesize as usize;
        // Zero and uninitialized chunks have no items to split, so frames written
        // with such a tail stay readable.
        if special_type == BLOSC2_SPECIAL_NAN && !nbytes.is_multiple_of(typesize) {
            return Err("Invalid frame: special chunk size is not a multiple of typesize".into());
        }
        let mut chunk = vec![0u8; BLOSC_EXTENDED_HEADER_LENGTH];
        let header = ChunkHeader {
            version: BLOSC2_VERSION_FORMAT_STABLE,
            versionlz: BLOSC_BLOSCLZ_VERSION_FORMAT,
            flags: BLOSC_DOSHUFFLE | BLOSC_DOBITSHUFFLE,
            typesize: chunk_header_typesize(cparams.typesize),
            nbytes: nbytes as i32,
            blocksize: chunk_blocksize,
            cbytes: BLOSC_EXTENDED_HEADER_LENGTH as i32,
            blosc2_flags: special_type << 4,
            ..Default::default()
        };
        header
            .try_write(&mut chunk)
            .map_err(|_| "Invalid frame: cannot build special chunk".to_string())?;
        Ok(chunk)
    }

    /// Determine the `chunksize` value to record in the frame header.
    /// Returns the fixed chunk size when every chunk has the same uncompressed
    /// size, or `0` when chunks are variable-sized.
    pub(super) fn derive_frame_chunksize(schunk: &Schunk) -> i32 {
        if schunk.chunks.is_empty() {
            return i32::try_from(schunk.chunksize)
                .ok()
                .filter(|&chunksize| chunksize > 0)
                .unwrap_or(-1);
        }
        let vlblocks = has_vlblocks(schunk);
        if schunk.chunksize > 0
            && !vlblocks
            && chunks_compatible_with_fixed_chunksize(&schunk.chunks, schunk.chunksize)
                .unwrap_or(false)
        {
            return i32::try_from(schunk.chunksize).unwrap_or(0);
        }
        if schunk.variable_chunks && !vlblocks {
            return 0;
        }
        fixed_tail_chunksize(&schunk.chunks)
            .ok()
            .and_then(|chunksize| i32::try_from(chunksize).ok())
            .unwrap_or(0)
    }

    fn expected_nchunks_from_frame(nbytes: i64, chunksize: usize) -> Result<Option<usize>, String> {
        if chunksize == 0 {
            return Ok(None);
        }
        let nbytes = usize::try_from(nbytes)
            .map_err(|_| "Invalid frame: invalid uncompressed size".to_string())?;
        Ok(Some(nbytes.div_ceil(chunksize)))
    }

    /// Index of the first of the empty chunks that follow a fixed-size frame.
    ///
    /// Like C, readers stop there. Only a single one that is stored is kept.
    fn terminal_empty_offset_index(
        offsets_len: usize,
        nbytes: i64,
        chunksize: usize,
    ) -> Result<Option<usize>, String> {
        if let Some(expected) = expected_nchunks_from_frame(nbytes, chunksize)? {
            if offsets_len != expected {
                let allows_terminal_empty_chunk = nbytes > 0
                    && chunksize > 0
                    && (nbytes as usize).is_multiple_of(chunksize)
                    && offsets_len > expected;
                if !allows_terminal_empty_chunk {
                    return Err(
                        "Invalid frame: offsets count does not match fixed chunksize".into(),
                    );
                }
                return Ok(Some(expected));
            }
        }
        Ok(None)
    }

    /// Uncompressed size of a frame whose chunks add up to `total`.
    ///
    /// C leaves a too large total in the header of variable-chunk frames after
    /// it replaces or deletes a special chunk or fails to append one. It never
    /// uses that total to locate chunks, so the real sum is the right one.
    fn checked_frame_nbytes(declared: i64, total: i64, chunksize: usize) -> Result<i64, String> {
        if total == declared || (chunksize == 0 && total < declared) {
            Ok(total)
        } else {
            Err("Invalid frame: chunk nbytes total does not match frame".into())
        }
    }

    /// Check that chunks do not partially overlap. Unreferenced bytes are fine:
    /// C leaves them behind when chunks are deleted or updated in place.
    fn validate_frame_data_intervals(intervals: &mut [(usize, usize)]) -> Result<(), String> {
        intervals.sort_unstable_by_key(|&(start, end)| (start, end));
        let mut last: Option<(usize, usize)> = None;
        for &(start, end) in intervals.iter() {
            if end < start {
                return Err("Invalid frame: invalid chunk interval".into());
            }
            if last.is_some_and(|prev| prev != (start, end) && start < prev.1) {
                return Err("Invalid frame: chunk offsets partially overlap".into());
            }
            last = Some((start, end));
        }
        Ok(())
    }

    fn validate_frame_vlblocks_flag(
        frame_vlblocks: bool,
        variable_chunks: bool,
        actual_vlblocks: bool,
        actual_regular_chunks: bool,
    ) -> Result<(), String> {
        if actual_vlblocks && actual_regular_chunks {
            return Err("Invalid frame: VL-block flag mismatch".into());
        }
        if actual_vlblocks && !frame_vlblocks {
            return Err("Invalid frame: VL-block flag mismatch".into());
        }
        if frame_vlblocks && actual_regular_chunks && !variable_chunks {
            return Err("Invalid frame: VL-block flag mismatch".into());
        }
        if frame_vlblocks && !actual_regular_chunks && !actual_vlblocks {
            return Err("Invalid frame: VL-block flag mismatch".into());
        }
        Ok(())
    }

    /// Wrap the offsets payload in a Blosc2 chunk using C-Blosc2's default
    /// one-shot frame parameters for the offset index.
    pub(super) fn build_offsets_chunk(data: &[u8]) -> Vec<u8> {
        let cparams = CParams {
            compcode: BLOSC_BLOSCLZ,
            clevel: 5,
            typesize: 8,
            splitmode: BLOSC_FORWARD_COMPAT_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        compress::compress_schunk_chunk(data, &cparams, 0)
            .expect("offset index compression uses valid parameters")
    }

    // Frame format constants matching C code (frame.h)
    const FRAME_UDCODEC: usize = 77;
    const FRAME_CODEC_META: usize = 78;
    const FRAME_OTHER_FLAGS2: usize = 85;

    /// Build the msgpack frame header. Layout matches the C reference
    /// implementation byte for byte: 14-entry fixarray of `b2frame\0` magic,
    /// sizes, codec flags, filter pipeline, and any metalayers.
    pub(super) fn build_header(
        schunk: &Schunk,
        nbytes: i64,
        cbytes: i64,
        chunksize: i32,
    ) -> Vec<u8> {
        let vlblocks = has_vlblocks(schunk);
        // Start with 87-byte minimum header (zeroed)
        let mut h = vec![0u8; FRAME_HEADER_MIN_LEN];
        let mut pos = 0;

        // [0] fixarray(14)
        h[pos] = 0x9E;
        pos += 1;

        // [1-9] fixstr(8) + "b2frame\0"
        h[pos] = 0xA8;
        pos += 1;
        h[pos..pos + 8].copy_from_slice(FRAME_MAGIC);
        pos += 8;

        // [10-14] int32: header_size (placeholder, updated at end)
        h[pos] = MSGPACK_INT32;
        pos += 1;
        let header_size_pos = pos;
        pos += 4;

        // [15-23] uint64: frame_size (placeholder, updated after assembly)
        h[pos] = MSGPACK_UINT64;
        pos += 1;
        // frame_size at bytes 16-23 — filled later
        pos += 8;

        // [24-28] fixstr(4): flags
        h[pos] = MSGPACK_STR4;
        pos += 1;

        // [25] general_flags: version + 0x10 (64-bit offsets)
        h[pos] = 0x10
            | if chunksize == 0 && !schunk.chunks.is_empty() || vlblocks {
                BLOSC2_VERSION_FRAME_FORMAT
            } else {
                BLOSC2_VERSION_FRAME_FORMAT_RC1
            };
        if chunksize == 0 {
            h[pos] |= FRAME_VARIABLE_CHUNKS;
        }
        if vlblocks {
            h[pos] |= FRAME_VL_BLOCKS;
        }
        pos += 1;

        // [26] frame_type: 0 = contiguous
        h[pos] = 0;
        pos += 1;

        // [27] codec_flags: codec in bits 0-3, clevel in bits 4-7
        let codec_frame_id =
            if compcode_to_compformat(schunk.cparams.compcode) == BLOSC_UDCODEC_FORMAT {
                BLOSC_UDCODEC_FORMAT
            } else {
                schunk.cparams.compcode & 0x0F
            };
        h[pos] = codec_frame_id | ((schunk.cparams.clevel & 0x0F) << 4);
        pos += 1;

        // [28] other_flags: splitmode - 1 (C convention)
        h[pos] = (schunk.cparams.splitmode - 1) as u8;
        pos += 1;

        // [29-37] int64: uncompressed_size
        h[pos] = MSGPACK_INT64;
        pos += 1;
        h[pos..pos + 8].copy_from_slice(&nbytes.to_be_bytes());
        pos += 8;

        // [38-46] int64: compressed_size
        h[pos] = MSGPACK_INT64;
        pos += 1;
        h[pos..pos + 8].copy_from_slice(&cbytes.to_be_bytes());
        pos += 8;

        // [47-51] int32: typesize
        h[pos] = MSGPACK_INT32;
        pos += 1;
        h[pos..pos + 4].copy_from_slice(&schunk.cparams.typesize.to_be_bytes());
        pos += 4;

        // [52-56] int32: blocksize
        h[pos] = MSGPACK_INT32;
        pos += 1;
        h[pos..pos + 4].copy_from_slice(&schunk.cparams.blocksize.to_be_bytes());
        pos += 4;

        // [57-61] int32: chunksize
        h[pos] = MSGPACK_INT32;
        pos += 1;
        h[pos..pos + 4].copy_from_slice(&chunksize.to_be_bytes());
        pos += 4;

        // [62-64] int16: nthreads_comp
        h[pos] = MSGPACK_INT16;
        pos += 1;
        h[pos..pos + 2].copy_from_slice(&schunk.cparams.nthreads.to_be_bytes());
        pos += 2;

        // [65-67] int16: nthreads_decomp
        h[pos] = MSGPACK_INT16;
        pos += 1;
        h[pos..pos + 2].copy_from_slice(&schunk.dparams.nthreads.to_be_bytes());
        pos += 2;

        // [68] bool: has_vlmetalayers
        h[pos] = if schunk.vlmetalayers.is_empty() {
            MSGPACK_FALSE
        } else {
            MSGPACK_TRUE
        };
        pos += 1;

        // [69] fixext16 marker
        h[pos] = MSGPACK_FIXEXT16;
        pos += 1;

        // [70] nfilters
        h[pos] = BLOSC2_MAX_FILTERS as u8;
        let _ = pos; // pos tracking ends here; remaining fields use fixed offsets

        // [71-78] 8 bytes filter codes (6 filters + 2 padding)
        h[71..71 + BLOSC2_MAX_FILTERS].copy_from_slice(&schunk.cparams.filters);
        // [79-86] 8 bytes filter meta
        h[79..79 + BLOSC2_MAX_FILTERS].copy_from_slice(&schunk.cparams.filters_meta);

        // [77] udcodec (at fixed offset, overlaps with filter bytes — C stores it here)
        h[FRAME_UDCODEC] = schunk.cparams.compcode;
        // [78] codec_meta
        h[FRAME_CODEC_META] = schunk.cparams.compcode_meta;

        // [85] other_flags2: bit 0 = use_dict
        h[FRAME_OTHER_FLAGS2] = if schunk.cparams.use_dict { 1 } else { 0 };

        assert_eq!(h.len(), FRAME_HEADER_MIN_LEN);

        h.extend_from_slice(&encode_metalayers(&schunk.metalayers));

        // Update header_size
        let header_size = h.len() as i32;
        h[header_size_pos..header_size_pos + 4].copy_from_slice(&header_size.to_be_bytes());

        h
    }

    /// Encode the metalayers section of the frame header: an index of
    /// `(name, offset)` pairs followed by an array of msgpack `bin32` payloads.
    fn encode_metalayers(metalayers: &[Metalayer]) -> Vec<u8> {
        let mut section = vec![0x93, MSGPACK_UINT16, 0, 0, MSGPACK_MAP16];
        section.extend_from_slice(&(metalayers.len() as u16).to_be_bytes());

        let mut offset_positions = Vec::with_capacity(metalayers.len());
        for layer in metalayers {
            encode_msgpack_str(&mut section, &layer.name);
            section.push(MSGPACK_INT32);
            offset_positions.push(section.len());
            section.extend_from_slice(&0i32.to_be_bytes());
        }

        let index_size = u16::try_from(section.len())
            .expect("metalayer index size is validated before insertion");
        section[2..4].copy_from_slice(&index_size.to_be_bytes());

        section.push(MSGPACK_ARRAY16);
        section.extend_from_slice(&(metalayers.len() as u16).to_be_bytes());
        for (layer, offset_pos) in metalayers.iter().zip(offset_positions) {
            let offset = i32::try_from(FRAME_HEADER_MIN_LEN + section.len())
                .expect("metalayer offset fits i32");
            section[offset_pos..offset_pos + 4].copy_from_slice(&offset.to_be_bytes());
            section.push(MSGPACK_BIN32);
            section.extend_from_slice(&(layer.content.len() as u32).to_be_bytes());
            section.extend_from_slice(&layer.content);
        }

        section
    }

    /// Append a msgpack string (`fixstr`, `str8` or `str16`) to `out`.
    fn encode_msgpack_str(out: &mut Vec<u8>, value: &str) {
        let bytes = value.as_bytes();
        if bytes.len() <= 31 {
            out.push(0xA0 | bytes.len() as u8);
        } else if bytes.len() <= u8::MAX as usize {
            out.push(MSGPACK_STR8);
            out.push(bytes.len() as u8);
        } else {
            out.push(MSGPACK_STR16);
            out.extend_from_slice(&(bytes.len() as u16).to_be_bytes());
        }
        out.extend_from_slice(bytes);
    }

    /// Build the frame trailer: the VL-metalayers index and compressed payload
    /// cbuffers followed by the trailer length and 16-byte fingerprint placeholder.
    pub(super) fn build_trailer(schunk: &Schunk) -> Vec<u8> {
        let vlmetalayers: Vec<_> = schunk
            .vlmetalayers
            .iter()
            .enumerate()
            .map(|(idx, layer)| {
                (
                    layer.name.as_str(),
                    schunk.encoded_vlmetalayer(idx).map_or_else(
                        || {
                            compress_vlmetalayer_content(&layer.content)
                                .expect("VL-metalayer content was validated before insertion")
                        },
                        |encoded| encoded.bytes.clone(),
                    ),
                )
            })
            .collect();

        let mut t = vec![0x94, 0x01, 0x93, MSGPACK_UINT16];
        let map_size_pos = t.len();
        t.extend_from_slice(&0u16.to_be_bytes());
        let index_start = map_size_pos - 1;

        t.push(MSGPACK_MAP16);
        t.extend_from_slice(&(vlmetalayers.len() as u16).to_be_bytes());

        let mut offset_positions = Vec::with_capacity(vlmetalayers.len());
        for (name, _) in &vlmetalayers {
            encode_vlmeta_name(&mut t, name);
            t.push(MSGPACK_INT32);
            offset_positions.push(t.len());
            t.extend_from_slice(&0i32.to_be_bytes());
        }

        let map_size = u16::try_from(t.len() - index_start)
            .expect("VL-metalayer index size is validated when inserting");
        t[map_size_pos..map_size_pos + 2].copy_from_slice(&map_size.to_be_bytes());

        t.push(MSGPACK_ARRAY16);
        t.extend_from_slice(&(vlmetalayers.len() as u16).to_be_bytes());
        for ((_, content), offset_pos) in vlmetalayers.iter().zip(offset_positions) {
            let offset = i32::try_from(t.len()).expect("VL-metalayer trailer offset fits i32");
            t[offset_pos..offset_pos + 4].copy_from_slice(&offset.to_be_bytes());
            t.push(MSGPACK_BIN32);
            t.extend_from_slice(&(content.len() as u32).to_be_bytes());
            t.extend_from_slice(content);
        }

        let trailer_len_pos = t.len();
        t.push(MSGPACK_UINT32);
        t.extend_from_slice(&0u32.to_be_bytes());

        t.push(MSGPACK_FIXEXT16);
        t.push(0x00); // fingerprint type = none
        t.extend_from_slice(&[0u8; 16]);

        let trailer_len = t.len() as u32;
        t[trailer_len_pos + 1..trailer_len_pos + 5].copy_from_slice(&trailer_len.to_be_bytes());

        t
    }

    /// Append a VL-metalayer name as a msgpack `fixstr` (names are limited to
    /// 31 bytes).
    fn encode_vlmeta_name(out: &mut Vec<u8>, name: &str) {
        let bytes = name.as_bytes();
        debug_assert!(bytes.len() <= 31);
        out.push(0xA0 | bytes.len() as u8);
        out.extend_from_slice(bytes);
    }

    /// Cached frame-level parameters needed for special-offset materialization
    /// and frame chunk validation.
    struct FrameChunkSpec {
        typesize: i32,
    }

    struct FrameMetadata {
        cparams: CParams,
        dparams: DParams,
        chunksize: usize,
        nbytes: i64,
        cbytes: i64,
        metalayers: Vec<Metalayer>,
        vlmetalayers: Vec<Metalayer>,
        frame_vlblocks: bool,
        variable_chunks: bool,
    }

    #[derive(Debug)]
    pub(super) struct ParsedVlMetalayers {
        layers: Vec<Metalayer>,
        encoded: Vec<Option<EncodedVlMetalayer>>,
    }

    fn decode_frame_splitmode(other_flags: u8) -> i32 {
        match (other_flags & 0x03) + 1 {
            1 => BLOSC_ALWAYS_SPLIT,
            2 => BLOSC_NEVER_SPLIT,
            3 => BLOSC_AUTO_SPLIT,
            _ => BLOSC_FORWARD_COMPAT_SPLIT,
        }
    }

    fn validate_frame_codec_format(frame_compcode: u8) -> Result<(), String> {
        match frame_compcode {
            BLOSC_BLOSCLZ | BLOSC_LZ4 | BLOSC_LZ4HC | BLOSC_ZLIB | BLOSC_ZSTD
            | BLOSC_UDCODEC_FORMAT | BLOSC_CODEC_NDLZ => Ok(()),
            _ => Err("Invalid frame: unsupported codec".into()),
        }
    }

    /// Read the header of a chunk in a frame.
    ///
    /// C can store a repeated value of size 0, although it refuses to decompress it.
    /// Only here such a chunk gives a header, see [`is_empty_repeat_chunk`].
    fn read_frame_chunk_header(data: &[u8]) -> Result<ChunkHeader, &'static str> {
        ChunkHeader::read(data).or_else(|err| {
            let mut plain = [0u8; BLOSC_EXTENDED_HEADER_LENGTH];
            plain.copy_from_slice(data.get(..BLOSC_EXTENDED_HEADER_LENGTH).ok_or(err)?);
            let blosc2_flags = plain[BLOSC2_CHUNK_BLOSC2_FLAGS];
            plain[BLOSC2_CHUNK_BLOSC2_FLAGS] &= !(BLOSC2_SPECIAL_MASK << 4);
            let mut header = ChunkHeader::read(&plain)?;
            header.blosc2_flags = blosc2_flags;
            let value_size = header.cbytes as usize - header.header_len();
            let is_valid = (1..=BLOSC2_MAXTYPESIZE).contains(&value_size);
            // C neither writes nor reads special chunks with VL-blocks.
            (is_valid && is_empty_repeat_chunk(&header) && !header.vl_blocks())
                .then_some(header)
                .ok_or(err)
        })
    }

    /// Whether this is a repeated value of size 0. Readers replace it by an empty
    /// chunk that can be decompressed.
    fn is_empty_repeat_chunk(ch: &ChunkHeader) -> bool {
        ch.is_extended() && ch.special_type() == BLOSC2_SPECIAL_VALUE && ch.nbytes == 0
    }

    /// Check that this build can decode a chunk with a valid header. The lazy reader
    /// leaves this to the decompression, so that the other chunks can be read.
    fn validate_chunk_codec_support(ch: &ChunkHeader) -> Result<(), String> {
        if ch.special_type() != BLOSC2_NO_SPECIAL || ch.memcpyed() {
            return Ok(());
        }
        let unsupported = |what: &str| {
            Err(format!(
                "Invalid frame: unsupported chunk {what}; the other chunks can be read with LazySchunk"
            ))
        };
        if !matches!(
            ch.compcode(),
            BLOSC_BLOSCLZ | BLOSC_LZ4 | BLOSC_LZ4HC | BLOSC_ZLIB | BLOSC_ZSTD | BLOSC_CODEC_NDLZ
        ) && !codecs::is_registered_codec(ch.compcode())
        {
            return unsupported("codec");
        }
        for &filter in &ch.filters {
            if !matches!(
                filter,
                BLOSC_NOFILTER | BLOSC_SHUFFLE | BLOSC_BITSHUFFLE | BLOSC_DELTA | BLOSC_TRUNC_PREC
            ) && !crate::filters::is_registered_filter(filter)
            {
                return unsupported("filter");
            }
        }
        Ok(())
    }

    /// Check that an embedded chunk header is well-formed. C-Blosc2 can store
    /// materialized chunks whose header parameters differ from the frame
    /// header, so this validates the chunk itself instead of requiring frame
    /// parameter equality.
    fn validate_embedded_chunk_header(
        ch: &ChunkHeader,
        _spec: &FrameChunkSpec,
    ) -> Result<(), String> {
        if is_empty_repeat_chunk(ch) {
            return Ok(());
        }
        if ch.version > BLOSC2_VERSION_FORMAT && (ch.blosc2_flags2 & !BLOSC2_VL_BLOCKS) != 0 {
            return Err("Invalid frame: unsupported chunk flags".into());
        }
        if ch.cbytes <= 0 {
            return Err("Invalid frame: invalid chunk compressed size".into());
        }
        if ch.nbytes < 0 {
            return Err("Invalid frame: invalid chunk uncompressed size".into());
        }
        if ch.cbytes < ch.header_len() as i32 {
            return Err("Invalid frame: chunk cbytes smaller than header".into());
        }
        if ch.memcpyed() {
            let expected = ch
                .header_len()
                .checked_add(ch.nbytes as usize)
                .ok_or_else(|| "Invalid frame: invalid memcpyed chunk size".to_string())?;
            if ch.cbytes as usize != expected {
                return Err("Invalid frame: invalid memcpyed chunk size".into());
            }
        }
        // Also for memcpyed VL-block chunks: the block count sizes allocations.
        if ch.vl_blocks() && ch.nblocks() > (ch.cbytes as usize - ch.header_len()) / 4 {
            return Err("Invalid frame: chunk too small for block table".into());
        }
        if ch.typesize == 0 || ch.typesize as usize > BLOSC_MAX_TYPESIZE {
            return Err("Invalid frame: invalid chunk typesize".into());
        }
        if ch.blocksize <= 0 || ch.blocksize as usize > BLOSC2_MAXBLOCKSIZE {
            return Err("Invalid frame: invalid chunk blocksize".into());
        }
        if ch.special_type() == BLOSC2_NO_SPECIAL
            && ch.blosc2_flags & (BLOSC2_INSTR_CODEC | BLOSC2_LAZY_CHUNK) != 0
        {
            return Err("Invalid frame: unsupported chunk flags".into());
        }
        match ch.special_type() {
            BLOSC2_SPECIAL_VALUE => {
                if ch.use_dict() {
                    return Ok(());
                }
                let value_size = (ch.cbytes as usize)
                    .checked_sub(ch.header_len())
                    .ok_or_else(|| "Invalid frame: invalid special value size".to_string())?;
                if value_size == 0
                    || value_size > BLOSC2_MAXTYPESIZE
                    || value_size > ch.nbytes as usize
                {
                    return Err("Invalid frame: invalid special value size".into());
                }
                if !(ch.nbytes as usize).is_multiple_of(value_size) {
                    return Err("Invalid frame: invalid special value nbytes".into());
                }
            }
            BLOSC2_SPECIAL_NAN | BLOSC2_SPECIAL_ZERO | BLOSC2_SPECIAL_UNINIT => {
                if !ch.use_dict() && ch.cbytes as usize != ch.header_len() {
                    return Err("Invalid frame: invalid special chunk size".into());
                }
                if ch.special_type() == BLOSC2_SPECIAL_NAN
                    && !(ch.nbytes as usize).is_multiple_of(ch.typesize as usize)
                {
                    return Err("Invalid frame: invalid special value nbytes".into());
                }
            }
            BLOSC2_NO_SPECIAL => {}
            _ => return Err("Invalid frame: unknown special value type".into()),
        }
        if ch.special_type() == BLOSC2_NO_SPECIAL && !ch.memcpyed() {
            if !matches!(
                ch.compformat(),
                BLOSC_BLOSCLZ_FORMAT
                    | BLOSC_LZ4_FORMAT
                    | BLOSC_ZLIB_FORMAT
                    | BLOSC_ZSTD_FORMAT
                    | BLOSC_UDCODEC_FORMAT
            ) {
                return Err("Invalid frame: unsupported chunk codec format".into());
            }
            if ch.use_dict() && !codecs::codec_supports_dict(ch.compcode()) {
                return Err(
                    "Invalid frame: dictionary compression is only supported for Zstd, LZ4, and LZ4HC"
                        .into(),
                );
            }
            if !ch.vl_blocks() {
                let nblocks = (ch.nbytes as usize).div_ceil(ch.blocksize as usize);
                let min_block_table_len = nblocks
                    .checked_mul(4)
                    .and_then(|len| ch.header_len().checked_add(len))
                    .ok_or_else(|| "Invalid frame: invalid block table size".to_string())?;
                if (ch.cbytes as usize) < min_block_table_len {
                    return Err("Invalid frame: chunk too small for block table".into());
                }
            }
        }

        Ok(())
    }

    fn read_frame_filters(
        data: &[u8],
        filter_start: usize,
        meta_start: usize,
        nfilters: usize,
    ) -> ([u8; BLOSC2_MAX_FILTERS], [u8; BLOSC2_MAX_FILTERS]) {
        let mut filters = [0u8; BLOSC2_MAX_FILTERS];
        let mut filters_meta = [0u8; BLOSC2_MAX_FILTERS];
        filters[..nfilters].copy_from_slice(&data[filter_start..filter_start + nfilters]);
        filters_meta[..nfilters].copy_from_slice(&data[meta_start..meta_start + nfilters]);
        (filters, filters_meta)
    }

    /// Decode the metalayers section that may follow the 87-byte minimum
    /// frame header.
    pub(super) fn parse_metalayers(header: &[u8]) -> Result<Vec<Metalayer>, String> {
        if header.len() == FRAME_HEADER_MIN_LEN {
            return Ok(Vec::new());
        }

        let mut pos = FRAME_HEADER_MIN_LEN;
        if header.get(pos) != Some(&0x93) {
            return Err("Invalid frame: expected metalayers array".into());
        }
        pos += 1;

        if header.get(pos) != Some(&MSGPACK_UINT16) {
            return Err("Invalid frame: expected metalayers index size".into());
        }
        pos += 1;
        if pos + 2 > header.len() {
            return Err("Invalid frame: truncated metalayers index size".into());
        }
        let index_size = u16::from_be_bytes(header[pos..pos + 2].try_into().unwrap()) as usize;
        pos += 2;
        if index_size < 7 {
            return Err("Invalid frame: invalid metalayers index size".into());
        }
        let index_end = FRAME_HEADER_MIN_LEN
            .checked_add(index_size)
            .ok_or_else(|| "Invalid frame: metalayers index size overflow".to_string())?;
        if index_end > header.len() {
            return Err("Invalid frame: truncated metalayers index".into());
        }

        if header.get(pos) != Some(&MSGPACK_MAP16) {
            return Err("Invalid frame: expected metalayers index map".into());
        }
        pos += 1;
        if pos + 2 > index_end {
            return Err("Invalid frame: truncated metalayers index map".into());
        }
        let count = u16::from_be_bytes(header[pos..pos + 2].try_into().unwrap()) as usize;
        pos += 2;
        if count > BLOSC2_MAX_METALAYERS {
            return Err("Invalid frame: too many metalayers".into());
        }

        let mut index = Vec::with_capacity(count);
        for _ in 0..count {
            let name = decode_msgpack_str(header, &mut pos, index_end)?;
            validate_metalayer_name(&name).map_err(|err| format!("Invalid frame: {err}"))?;
            if header.get(pos) != Some(&MSGPACK_INT32) {
                return Err("Invalid frame: expected metalayer content offset".into());
            }
            pos += 1;
            if pos + 4 > index_end {
                return Err("Invalid frame: truncated metalayer content offset".into());
            }
            let offset = i32::from_be_bytes(header[pos..pos + 4].try_into().unwrap());
            pos += 4;
            if offset < 0 {
                return Err("Invalid frame: invalid metalayer content offset".into());
            }
            let offset = usize::try_from(offset)
                .map_err(|_| "Invalid frame: invalid metalayer content offset".to_string())?;
            if offset >= header.len() {
                return Err("Invalid frame: metalayer content offset out of range".into());
            }
            index.push((name, offset));
        }

        if pos != index_end {
            return Err("Invalid frame: trailing bytes in metalayers index".into());
        }

        if header.get(pos) != Some(&MSGPACK_ARRAY16) {
            return Err("Invalid frame: expected metalayers value array".into());
        }
        pos += 1;
        if pos + 2 > header.len() {
            return Err("Invalid frame: truncated metalayers value array".into());
        }
        let _value_count = u16::from_be_bytes(header[pos..pos + 2].try_into().unwrap()) as usize;
        pos += 2;

        let values_start = pos;
        let values_end = header.len();

        let mut metalayers = Vec::with_capacity(count);
        let mut stored_left = values_end - values_start;
        for (name, offset) in index {
            if offset < values_start {
                return Err("Invalid frame: metalayer content offset before values".into());
            }
            if offset >= values_end {
                return Err("Invalid frame: invalid metalayer content offset".into());
            }
            let mut value_pos = offset;
            let content = decode_msgpack_bin(header, &mut value_pos, values_end)?;
            stored_left = stored_left
                .checked_sub(value_pos - offset)
                .ok_or_else(|| "Invalid frame: metalayers overlap".to_string())?;
            metalayers.push(Metalayer { name, content });
        }

        Ok(metalayers)
    }

    /// Decode the msgpack `fixstr` name form used by C frame metalayers.
    fn decode_msgpack_str(data: &[u8], pos: &mut usize, limit: usize) -> Result<String, String> {
        let marker = *data
            .get(*pos)
            .ok_or_else(|| "Invalid frame: truncated metalayer name".to_string())?;
        *pos += 1;

        if marker & 0xE0 != 0xA0 {
            return Err("Invalid frame: expected metalayer name string".into());
        }
        let len = (marker & 0x1F) as usize;

        let end = (*pos)
            .checked_add(len)
            .ok_or_else(|| "Invalid frame: metalayer name size overflow".to_string())?;
        if end > limit {
            return Err("Invalid frame: truncated metalayer name".into());
        }
        let name = std::str::from_utf8(&data[*pos..end])
            .map_err(|_| "Invalid frame: metalayer name is not UTF-8".to_string())?
            .to_string();
        *pos = end;
        Ok(name)
    }

    /// Decode the msgpack `bin32` payload form used by C frame metalayers.
    fn decode_msgpack_bin(data: &[u8], pos: &mut usize, limit: usize) -> Result<Vec<u8>, String> {
        let marker = *data
            .get(*pos)
            .ok_or_else(|| "Invalid frame: truncated metalayer content".to_string())?;
        *pos += 1;

        if marker != MSGPACK_BIN32 {
            return Err("Invalid frame: expected metalayer content bin".into());
        }
        if *pos + 4 > limit {
            return Err("Invalid frame: truncated metalayer content length".into());
        }
        let len = u32::from_be_bytes(data[*pos..*pos + 4].try_into().unwrap()) as usize;
        if len > i32::MAX as usize {
            return Err("Invalid frame: metalayer content length out of range".into());
        }
        *pos += 4;

        let end = (*pos)
            .checked_add(len)
            .ok_or_else(|| "Invalid frame: metalayer content size overflow".to_string())?;
        if end > limit {
            return Err("Invalid frame: truncated metalayer content".into());
        }
        let content = data[*pos..end].to_vec();
        *pos = end;
        Ok(content)
    }

    /// Whether the trailer directly follows the header, as in every frame that C
    /// writes with zero `nbytes`. The header can still carry a stale `cbytes`
    /// there. Chunks never start with the trailer's msgpack marker.
    fn is_chunkless_frame(nbytes: i64, after_header: Option<u8>) -> bool {
        nbytes == 0 && after_header == Some(0x94)
    }

    /// Total in-frame size of the offsets chunk that starts at `pos`, or `0`
    /// if no offsets chunk is present.
    pub(super) fn offsets_chunk_len(
        data: &[u8],
        pos: usize,
        frame_size: usize,
    ) -> Result<usize, String> {
        if pos >= frame_size {
            return Ok(0);
        }
        if pos + BLOSC_MIN_HEADER_LENGTH > frame_size {
            return Err("Invalid frame: truncated offsets chunk header".into());
        }
        let header = ChunkHeader::read(&data[pos..frame_size])
            .map_err(|_| "Invalid frame: invalid offsets chunk header".to_string())?;
        if header.cbytes < header.header_len() as i32 {
            return Err("Invalid frame: invalid offsets chunk size".into());
        }
        let cbytes = header.cbytes as usize;
        let end = pos
            .checked_add(cbytes)
            .ok_or_else(|| "Invalid frame: offsets chunk size overflow".to_string())?;
        if end > frame_size {
            return Err("Invalid frame: offsets chunk extends past frame".into());
        }
        Ok(cbytes)
    }

    /// Decode the VL-metalayers stored in the frame trailer, decompressing
    /// each payload to recover the original metalayer bytes.
    pub(super) fn parse_vlmetalayers(
        trailer: &[u8],
        has_vlmetalayers: bool,
    ) -> Result<ParsedVlMetalayers, String> {
        if trailer.is_empty() && !has_vlmetalayers {
            return Ok(ParsedVlMetalayers {
                layers: Vec::new(),
                encoded: Vec::new(),
            });
        }
        if trailer.len() < 35 {
            return Err("Invalid frame: truncated trailer".into());
        }
        let mut pos = 0usize;
        if trailer.get(pos) != Some(&0x94) {
            return Err("Invalid frame: expected trailer array".into());
        }
        pos += 1;
        if trailer.get(pos) != Some(&0x01) {
            return Err("Invalid frame: unsupported trailer version".into());
        }
        pos += 1;
        if trailer.get(pos) != Some(&0x93) {
            return Err("Invalid frame: expected VL-metalayers array".into());
        }
        pos += 1;
        if trailer.get(pos) != Some(&MSGPACK_UINT16) {
            return Err("Invalid frame: expected VL-metalayer index size".into());
        }
        pos += 1;
        if pos + 2 > trailer.len() {
            return Err("Invalid frame: truncated VL-metalayer index size".into());
        }
        let index_size = u16::from_be_bytes(trailer[pos..pos + 2].try_into().unwrap()) as usize;
        pos += 2;
        let index_end = 3usize
            .checked_add(index_size)
            .ok_or_else(|| "Invalid frame: VL-metalayer index size overflow".to_string())?;
        if index_end > trailer.len() {
            return Err("Invalid frame: truncated VL-metalayer index".into());
        }

        if trailer.get(pos) != Some(&MSGPACK_MAP16) {
            return Err("Invalid frame: expected VL-metalayer index map".into());
        }
        pos += 1;
        if pos + 2 > index_end {
            return Err("Invalid frame: truncated VL-metalayer count".into());
        }
        let count = u16::from_be_bytes(trailer[pos..pos + 2].try_into().unwrap()) as usize;
        pos += 2;
        if count > BLOSC2_MAX_VLMETALAYERS {
            return Err("Invalid frame: too many VL-metalayers".into());
        }

        let mut entries = Vec::with_capacity(count);
        for _ in 0..count {
            let name = decode_msgpack_str(trailer, &mut pos, index_end)?;
            validate_vlmetalayer_name(&name)
                .map_err(|_| "Invalid frame: invalid VL-metalayer name".to_string())?;
            if trailer.get(pos) != Some(&MSGPACK_INT32) {
                return Err("Invalid frame: expected VL-metalayer offset".into());
            }
            pos += 1;
            if pos + 4 > index_end {
                return Err("Invalid frame: truncated VL-metalayer offset".into());
            }
            let offset = i32::from_be_bytes(trailer[pos..pos + 4].try_into().unwrap());
            pos += 4;
            if offset < 0 || offset as usize >= trailer.len() {
                return Err("Invalid frame: invalid VL-metalayer offset".into());
            }
            entries.push((name, offset as usize));
        }
        if pos != index_end {
            return Err("Invalid frame: trailing bytes in VL-metalayer index".into());
        }

        if trailer.get(pos) != Some(&MSGPACK_ARRAY16) {
            return Err("Invalid frame: expected VL-metalayer value array".into());
        }
        pos += 1;
        if pos + 2 > trailer.len() {
            return Err("Invalid frame: truncated VL-metalayer value count".into());
        }
        let _value_count = u16::from_be_bytes(trailer[pos..pos + 2].try_into().unwrap()) as usize;
        pos += 2;
        let values_start = pos;
        if trailer.len() < 23 {
            return Err("Invalid frame: invalid trailer footer length".into());
        }
        let footer_start = trailer.len() - 23;
        if footer_start < values_start {
            return Err("Invalid frame: invalid trailer footer length".into());
        }
        let values_end = footer_start;
        if trailer.get(footer_start) != Some(&MSGPACK_UINT32) {
            return Err("Invalid frame: expected trailer length".into());
        }
        let declared_len = u32::from_be_bytes(
            trailer[footer_start + 1..footer_start + 5]
                .try_into()
                .unwrap(),
        ) as usize;
        if declared_len != trailer.len() {
            return Err("Invalid frame: trailer length mismatch".into());
        }
        if trailer.get(footer_start + 5) != Some(&MSGPACK_FIXEXT16) {
            return Err("Invalid frame: expected trailer fingerprint".into());
        }
        let _fingerprint_type = trailer[footer_start + 6];
        let _fingerprint = &trailer[footer_start + 7..footer_start + 23];

        let mut metalayers = Vec::with_capacity(count);
        let mut encoded = Vec::with_capacity(count);
        let mut stored = Vec::with_capacity(count);
        let mut stored_left = values_end - values_start;
        let mut expansion_left = MAX_OPEN_EXPANSION;
        for (name, offset) in entries {
            if offset < values_start || offset >= values_end {
                return Err("Invalid frame: invalid VL-metalayer offset".into());
            }
            let mut value_pos = offset;
            let stored_content = decode_msgpack_bin(trailer, &mut value_pos, values_end)?;
            stored_left = stored_left
                .checked_sub(value_pos - offset)
                .ok_or_else(|| "Invalid frame: VL-metalayers overlap".to_string())?;
            compress::validate_chunk(&stored_content)
                .map_err(|err| format!("Invalid frame: invalid VL-metalayer cbuffer: {err}"))?;
            let (content_len, _, _) = compress::chunk_sizes(&stored_content)
                .map_err(|err| format!("Invalid frame: invalid VL-metalayer cbuffer: {err}"))?;
            charge_open_expansion(&mut expansion_left, content_len)?;
            stored.push((name, stored_content));
        }
        // Nothing is expanded before the total size is known to be acceptable.
        for (name, stored_content) in stored {
            let content = compress::decompress_chunk(&stored_content)
                .map_err(|err| format!("Invalid frame: invalid VL-metalayer cbuffer: {err}"))?;
            encoded.push(Some(EncodedVlMetalayer::new(&content, stored_content)));
            metalayers.push(Metalayer { name, content });
        }

        Ok(ParsedVlMetalayers {
            layers: metalayers,
            encoded,
        })
    }

    /// Seek to `offset` and fill `buf` from the file. `context` is used as a
    /// prefix in error messages.
    fn read_exact_at(
        file: &mut std::fs::File,
        offset: u64,
        buf: &mut [u8],
        context: &str,
    ) -> Result<(), String> {
        #[cfg(unix)]
        return std::os::unix::fs::FileExt::read_exact_at(file, buf, offset)
            .map_err(|e| format!("{context}: read failed: {e}"));

        #[cfg(not(unix))]
        {
            use std::io::{Read, Seek, SeekFrom};

            file.seek(SeekFrom::Start(offset))
                .map_err(|e| format!("{context}: seek failed: {e}"))?;
            file.read_exact(buf)
                .map_err(|e| format!("{context}: read failed: {e}"))
        }
    }

    #[cfg(test)]
    thread_local! {
        /// Calls of [`read_chunk_header_at`] by this thread.
        pub(super) static HEADER_READS: std::cell::Cell<usize> =
            const { std::cell::Cell::new(0) };
    }

    /// Read either a 16-byte or 32-byte chunk header from a frame file
    /// starting at `pos`, depending on whether the chunk uses the extended
    /// header format.
    fn read_chunk_header_at(
        file: &mut std::fs::File,
        pos: u64,
        data_end: u64,
    ) -> Result<ChunkHeader, String> {
        #[cfg(test)]
        HEADER_READS.set(HEADER_READS.get() + 1);
        if pos
            .checked_add(BLOSC_MIN_HEADER_LENGTH as u64)
            .is_none_or(|end| end > data_end)
        {
            return Err("Invalid frame: data section ends inside chunk header".into());
        }

        // Both sizes at once, since a frame can have very many chunks.
        let mut header = [0u8; BLOSC_EXTENDED_HEADER_LENGTH];
        let len = (data_end - pos).min(BLOSC_EXTENDED_HEADER_LENGTH as u64) as usize;
        read_exact_at(file, pos, &mut header[..len], "Failed to read chunk header")?;
        let extended = (header[BLOSC2_CHUNK_FLAGS] & BLOSC_DOSHUFFLE != 0)
            && (header[BLOSC2_CHUNK_FLAGS] & BLOSC_DOBITSHUFFLE != 0);
        if extended && len < BLOSC_EXTENDED_HEADER_LENGTH {
            return Err("Invalid frame: data section ends inside extended chunk header".into());
        }
        let len = match extended {
            true => BLOSC_EXTENDED_HEADER_LENGTH,
            false => BLOSC_MIN_HEADER_LENGTH,
        };
        read_frame_chunk_header(&header[..len])
            .map_err(|_| "Invalid frame: invalid chunk header".to_string())
    }

    /// Check the header of the chunk at `pos` like when a frame is opened, for a frame of
    /// regular chunks of `nbytes` bytes. Returns the compressed size.
    pub(super) fn check_regular_chunk_at(
        file: &mut std::fs::File,
        pos: u64,
        data_end: u64,
        nbytes: usize,
    ) -> Result<usize, String> {
        let header = read_chunk_header_at(file, pos, data_end)?;
        validate_embedded_chunk_header(
            &header,
            &FrameChunkSpec {
                typesize: header.typesize as i32,
            },
        )?;
        if header.vl_blocks() {
            return Err("Invalid frame: VL-block flag mismatch".into());
        }
        if usize::try_from(header.nbytes) != Ok(nbytes) {
            return Err("Invalid frame: chunk size does not fit the frame".into());
        }
        Ok(header.cbytes as usize)
    }

    /// Chunks that need not be looked at before they are used, because the frame header
    /// tells their sizes. `None` if they do not, or if anything about the offsets is
    /// unusual: then the caller has to look at all chunks, and finds what is wrong.
    ///
    /// `data` is the absolute start and end of the data section of a contiguous frame;
    /// without it, `open` gives the file of a chunk of a sparse one.
    fn chunks_on_use(
        offsets: &[u64],
        nbytes: i64,
        chunksize: usize,
        spec: &FrameChunkSpec,
        blocksize: i32,
        data: Option<(u64, u64)>,
        open: impl FnOnce(u64) -> Option<std::fs::File>,
    ) -> Result<Option<LazyChunksOnUse>, String> {
        let count = offsets.len();
        let expected = expected_nchunks_from_frame(nbytes, chunksize)?;
        let Some(&last) = offsets.last().filter(|_| expected == Some(count)) else {
            return Ok(None);
        };
        let last_nbytes = nbytes as usize - (count - 1) * chunksize;

        let mut specials = [false; 8];
        let mut stored: Vec<u64> = Vec::new();
        stored
            .try_reserve_exact(count)
            .map_err(|_| "Failed to allocate frame chunks".to_string())?;
        for &offset in offsets {
            match special_type_from_offset(offset) {
                Some(special) if usize::from(special) < specials.len() => {
                    specials[usize::from(special)] = true;
                }
                None if offset & (1u64 << 63) == 0 => stored.push(offset),
                _ => return Ok(None),
            }
        }
        // The size of a special chunk is not stored, so nothing tells whether the
        // smaller chunk is still the last one.
        let last_is_special = special_type_from_offset(last).is_some();
        if last_is_special && last_nbytes != chunksize {
            return Ok(None);
        }
        for special in (0u8..).zip(specials).filter(|s| s.1).map(|s| s.0) {
            let chunk = synthetic_special_chunk_with_spec(special, chunksize, blocksize, spec)?;
            let header = ChunkHeader::read(&chunk)
                .map_err(|_| "Invalid frame: invalid special chunk header".to_string())?;
            validate_embedded_chunk_header(&header, spec)?;
        }

        let is_ascending = stored.windows(2).all(|pair| pair[0] < pair[1]);
        if !is_ascending {
            stored.sort_unstable();
        }
        // Room for the header of every chunk. Smaller ones have no extended header.
        let room = match data {
            Some(_) => BLOSC_EXTENDED_HEADER_LENGTH as u64,
            None => 1,
        };
        if stored.windows(2).any(|pair| pair[1] - pair[0] < room) {
            return Ok(None);
        }
        if let (Some((start, end)), Some(&last)) = (data, stored.last()) {
            if last.checked_add(room).is_none_or(|len| len > end - start) {
                return Ok(None);
            }
        }

        let mut cbytes = Vec::new();
        cbytes
            .try_reserve_exact(count)
            .map_err(|_| "Failed to allocate frame chunks".to_string())?;
        cbytes.resize_with(count, || AtomicU32::new(0));
        let chunks = LazyChunksOnUse {
            offsets: offsets.to_vec(),
            sorted: (!is_ascending && data.is_some()).then_some(stored),
            cbytes,
            data,
            chunksize,
            last_nbytes,
            refs: OnceLock::new(),
        };
        // C can move the smaller chunk to another place. It keeps the total size, so
        // then the last chunk is not the size that is left for it.
        if !last_is_special {
            let mut chunk = chunks.get(count - 1).ok_or("Chunk index out of range")?;
            let Some(mut file) = open(last) else {
                return Ok(None);
            };
            if chunks.check(count - 1, &mut chunk, &mut file).is_err() {
                return Ok(None);
            }
        }
        Ok(Some(chunks))
    }

    /// File-backed counterpart of [`offsets_chunk_len`] used by the lazy
    /// frame reader.
    fn offsets_chunk_len_from_file(
        file: &mut std::fs::File,
        base_offset: u64,
        pos: usize,
        frame_size: usize,
    ) -> Result<usize, String> {
        if pos >= frame_size {
            return Ok(0);
        }
        let absolute_pos = base_offset
            .checked_add(pos as u64)
            .ok_or_else(|| "Invalid frame: offsets chunk offset overflow".to_string())?;
        let absolute_end = base_offset
            .checked_add(frame_size as u64)
            .ok_or_else(|| "Invalid frame: frame size overflow".to_string())?;
        let header = read_chunk_header_at(file, absolute_pos, absolute_end)?;
        if header.cbytes < header.header_len() as i32 {
            return Err("Invalid frame: invalid offsets chunk size".into());
        }
        let cbytes = header.cbytes as usize;
        let end = pos
            .checked_add(cbytes)
            .ok_or_else(|| "Invalid frame: offsets chunk size overflow".to_string())?;
        if end > frame_size {
            return Err("Invalid frame: offsets chunk extends past frame".into());
        }
        Ok(cbytes)
    }

    /// Decompress an offsets chunk, unless it lists far more chunks than the
    /// `max_stored` ones that the frame can really hold.
    fn decompress_offsets(offsets_chunk: &[u8], max_stored: usize) -> Result<Vec<u8>, String> {
        let header = ChunkHeader::read(offsets_chunk)
            .map_err(|_| "Invalid frame: invalid offsets chunk".to_string())?;
        let nchunks = usize::try_from(header.nbytes)
            .map_err(|_| "Invalid frame: invalid offsets chunk".to_string())?
            / 8;
        charge_open_expansion(
            &mut { MAX_OPEN_EXPANSION },
            nchunks
                .saturating_sub(max_stored)
                .saturating_mul(CHUNK_EXPANSION_COST),
        )?;
        // Frames without chunks have no offsets chunk at all.
        if nchunks == 0 {
            return Err("Invalid frame: empty offsets chunk".into());
        }
        compress::decompress_chunk(offsets_chunk)
            .map_err(|_| "Invalid frame: invalid offsets chunk".to_string())
    }

    fn offsets_payload_from_file(
        file: &mut std::fs::File,
        base_offset: u64,
        pos: usize,
        len: usize,
        max_stored: usize,
    ) -> Result<Vec<u64>, String> {
        if len == 0 {
            return Ok(Vec::new());
        }
        let mut offsets_chunk = Vec::new();
        resize_zeroed_fallible(&mut offsets_chunk, len, "offsets chunk")?;
        let absolute_pos = base_offset
            .checked_add(pos as u64)
            .ok_or_else(|| "Invalid frame: offsets chunk offset overflow".to_string())?;
        read_exact_at(
            file,
            absolute_pos,
            &mut offsets_chunk,
            "Failed to read offsets chunk",
        )?;
        let offsets_payload = decompress_offsets(&offsets_chunk, max_stored)?;
        if offsets_payload.len() % 8 != 0 {
            return Err("Invalid frame: offsets payload has invalid length".into());
        }
        Ok(offsets_payload
            .chunks_exact(8)
            .map(|bytes| u64::from_le_bytes(bytes.try_into().unwrap()))
            .collect())
    }

    /// Parsed index file of a sparse frame.
    struct SframeIndex<T> {
        /// Header, offsets chunk and trailer.
        bytes: Vec<u8>,
        header_size: usize,
        offsets: Vec<u64>,
        offsets_end: usize,
        /// The file that it was read from.
        file: Option<FileIdentity>,
        /// What the caller decoded from it.
        decoded: T,
    }

    /// The directory of a sparse frame, as it is while its files are being read.
    struct SframeDir {
        version: FrameVersion,
        /// While it is open, no other directory can get its inode, whoever makes it.
        #[cfg(unix)]
        _open: Option<std::fs::File>,
        /// Directories cannot be told apart safely without inodes.
        #[cfg(not(unix))]
        index_file: Option<(u64, std::time::SystemTime)>,
    }

    impl SframeDir {
        fn open(path: &Path) -> std::io::Result<Self> {
            // Opening something else might wait forever.
            #[cfg(unix)]
            if !std::fs::metadata(path)?.is_dir() {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "not a directory",
                ));
            }
            // It may be allowed to use the directory, but not to list it.
            #[cfg(unix)]
            let open = std::fs::File::open(path).ok();
            #[cfg(unix)]
            let metadata = match &open {
                Some(dir) => dir.metadata()?,
                None => std::fs::metadata(path)?,
            };
            #[cfg(not(unix))]
            let metadata = std::fs::metadata(path)?;
            Ok(Self {
                version: FrameVersion::of(&metadata),
                #[cfg(unix)]
                _open: open,
                #[cfg(not(unix))]
                index_file: Self::index_file(path),
            })
        }

        #[cfg(not(unix))]
        fn index_file(path: &Path) -> Option<(u64, std::time::SystemTime)> {
            let metadata = std::fs::metadata(path.join("chunks.b2frame")).ok()?;
            Some((metadata.len(), metadata.modified().ok()?))
        }

        /// Whether the directory at `path` is still this one. Without inodes, appended
        /// chunks make it another one too.
        fn is_at(&self, path: &Path) -> bool {
            let is_same = std::fs::metadata(path).is_ok_and(|dir| self.version.check(&dir).is_ok());
            #[cfg(not(unix))]
            let is_same = is_same && self.index_file == Self::index_file(path);
            is_same
        }
    }

    /// Keep trying for this long if a sparse frame is replaced while it is read, and at
    /// least [`SFRAME_READ_TRIES`] times, since reading a large one may take longer.
    const SFRAME_READ_TIME: Duration = Duration::from_secs(1);
    const SFRAME_READ_TRIES: usize = 3;

    /// Read the index file of a sparse frame, and then with `read_chunks` the chunk
    /// files that belong to it.
    ///
    /// Decoding may run user codecs, which can use the frame as well, so there is no
    /// lock meanwhile. `read_chunks` runs with a lock and must not call any. Other
    /// processes do not know the lock. If the directory was replaced in between, all is
    /// read again. A change in place replaces the index file and may remove chunk files,
    /// but does not change any, so what could be read is right. Starting again for that
    /// might never end; it is only done if a file is missing.
    fn read_sframe_at<T, U>(
        path: &Path,
        offset: u64,
        decode: impl Fn(&[u8], usize, usize) -> Result<T, String>,
        read_chunks: impl Fn(SframeIndex<T>, &FrameVersion) -> Result<U, String>,
    ) -> Result<U, String> {
        let slot = sframe_slot(path);
        let mut start = None;
        for tries in 1.. {
            let lock = lock_sframe_for_reading(slot);
            let dir = match SframeDir::open(path) {
                Ok(dir) => dir,
                Err(err) => {
                    drop(lock);
                    let start = start.get_or_insert_with(Instant::now);
                    if start.elapsed() < SFRAME_READ_TIME && wait_for_sframe_dir(path, &err) {
                        continue;
                    }
                    return Err(format!("Failed to read sframe directory: {err}"));
                }
            };
            let index = read_sframe_index_at(path, offset);
            drop(lock);
            let file = index.as_ref().ok().and_then(|(_, _, file)| *file);
            let result = index.and_then(|(bytes, header_size, file)| {
                let (offsets, offsets_end) = parse_sframe_offsets(&bytes, header_size)?;
                let index = SframeIndex {
                    decoded: decode(&bytes, header_size, offsets_end)?,
                    bytes,
                    header_size,
                    offsets,
                    offsets_end,
                    file,
                };
                let _lock = lock_sframe_for_reading(slot);
                if !dir.is_at(path) {
                    return Err(FRAME_REWRITTEN.into());
                }
                read_chunks(index, &dir.version)
            });
            // Errors may come from files of different versions as well.
            let is_same = {
                let _lock = lock_sframe_for_reading(slot);
                let index_path = path.join("chunks.b2frame");
                let is_index_same = || file.is_none_or(|file| file.is_at(&index_path));
                dir.is_at(path) && (result.is_ok() || is_index_same())
            };
            if is_same {
                return result;
            }
            let start = start.get_or_insert_with(Instant::now);
            if tries >= SFRAME_READ_TRIES && start.elapsed() >= SFRAME_READ_TIME {
                break;
            }
        }
        Err("Sparse frame keeps being replaced".into())
    }

    /// Bytes of the index of a sparse frame, the size of its header, and its file.
    fn read_sframe_index_at(
        path: &Path,
        offset: u64,
    ) -> Result<(Vec<u8>, usize, Option<FileIdentity>), String> {
        let index_path = path.join("chunks.b2frame");
        let mut file = open_frame_file(&index_path)
            .map_err(|e| format!("Failed to read sframe index: {e}"))?;
        let metadata = file
            .metadata()
            .map_err(|e| format!("Failed to read sframe index metadata: {e}"))?;
        let identity = FileIdentity::of(&metadata);
        let file_len = metadata.len();
        if offset > file_len {
            return Err("Sparse frame offset beyond end of index".into());
        }
        let remaining = file_len - offset;
        if remaining < FRAME_HEADER_MIN_LEN as u64 {
            return Err("Sparse frame index too small".into());
        }
        let mut header = vec![0u8; FRAME_HEADER_MIN_LEN];
        read_exact_at(
            &mut file,
            offset,
            &mut header,
            "Failed to read sframe index",
        )?;
        let index = header.as_slice();
        if index[0] != MSGPACK_FIXARRAY_14 {
            return Err(format!("Invalid frame marker: 0x{:02X}", index[0]));
        }
        if index[1] != MSGPACK_STR8 || &index[2..10] != FRAME_MAGIC {
            return Err("Invalid frame magic".into());
        }
        if index[10] != MSGPACK_INT32 {
            return Err("Expected int32 for header_size".into());
        }
        let header_size_i32 = i32::from_be_bytes(index[11..15].try_into().unwrap());
        if header_size_i32 < FRAME_HEADER_MIN_LEN as i32 {
            return Err("Invalid frame header size".into());
        }
        let header_size = header_size_i32 as usize;
        if header_size as u64 > remaining {
            return Err("Sparse frame index truncated before offsets".into());
        }
        if index[15] != MSGPACK_UINT64 {
            return Err("Expected uint64 for frame_size".into());
        }
        let frame_size = u64::from_be_bytes(index[16..24].try_into().unwrap());
        if frame_size < header_size as u64 || frame_size > remaining {
            return Err("Invalid sparse frame index size".into());
        }
        let frame_size = usize::try_from(frame_size)
            .map_err(|_| "Invalid sparse frame index size".to_string())?;
        let mut full_index = Vec::new();
        resize_zeroed_fallible(&mut full_index, frame_size, "sparse frame index")?;
        full_index[..FRAME_HEADER_MIN_LEN].copy_from_slice(index);
        if frame_size > FRAME_HEADER_MIN_LEN {
            read_exact_at(
                &mut file,
                offset + FRAME_HEADER_MIN_LEN as u64,
                &mut full_index[FRAME_HEADER_MIN_LEN..],
                "Failed to read sframe index",
            )?;
        }
        Ok((full_index, header_size, identity))
    }

    /// Chunk IDs and special offsets in the index of a sparse frame, and the end of
    /// the chunk that holds them.
    fn parse_sframe_offsets(index: &[u8], header_size: usize) -> Result<(Vec<u64>, usize), String> {
        let frame_size = index.len();
        if index[24] != MSGPACK_STR4 {
            return Err("Expected fixstr(4) for flags".into());
        }
        if index[26] != 1 {
            return Err("Invalid frame: expected sparse directory frame type".into());
        }

        if index[38] != MSGPACK_INT64 {
            return Err("Expected int64 for cbytes".into());
        }
        let cbytes = i64::from_be_bytes(index[39..47].try_into().unwrap());
        if cbytes < 0 {
            return Err("Invalid frame: negative cbytes".into());
        }
        let nbytes = i64::from_be_bytes(index[30..38].try_into().unwrap());
        if (cbytes == 0 && nbytes == 0)
            || is_chunkless_frame(nbytes, index.get(header_size).copied())
        {
            return Ok((Vec::new(), header_size));
        }

        let offsets_len = offsets_chunk_len(index, header_size, frame_size)?;
        let offsets_end = header_size
            .checked_add(offsets_len)
            .ok_or_else(|| "Invalid frame: offsets chunk overflow".to_string())?;
        if offsets_end > frame_size {
            return Err("Invalid frame: sparse offsets extend past index".into());
        }
        let offsets_payload = if offsets_len == 0 {
            Vec::new()
        } else {
            decompress_offsets(&index[header_size..offsets_end], 0)?
        };
        if offsets_payload.len() % 8 != 0 {
            return Err("Invalid frame: sparse offsets payload has invalid length".into());
        }
        let mut offsets = Vec::with_capacity(offsets_payload.len() / 8);
        for bytes in offsets_payload.chunks_exact(8) {
            let offset = u64::from_le_bytes(bytes.try_into().unwrap());
            if offset & (1u64 << 63) != 0 && special_type_from_offset(offset).is_none() {
                return Err("Invalid frame: invalid special chunk offset".into());
            }
            if special_type_from_offset(offset).is_none() && offset > u32::MAX as u64 {
                return Err("Invalid frame: sparse chunk ID exceeds filename space".into());
            }
            offsets.push(offset);
        }
        let chunksize = i32::from_be_bytes(index[58..62].try_into().unwrap());
        if chunksize < 0 {
            return Err("Invalid frame: negative chunksize".into());
        }
        terminal_empty_offset_index(offsets.len(), nbytes, chunksize as usize)?;

        Ok((offsets, offsets_end))
    }

    fn parse_sframe_index_metadata(
        index: &[u8],
        header_size: usize,
        offsets_end: usize,
    ) -> Result<FrameMetadata, String> {
        if index.len() < header_size || offsets_end > index.len() {
            return Err("Invalid frame: sparse index truncated".into());
        }
        let metalayers = parse_metalayers(&index[..header_size])?;
        if index[24] != MSGPACK_STR4 {
            return Err("Expected fixstr(4) for flags".into());
        }
        let general_flags = index[25];
        let frame_version = general_flags & 0x0F;
        if frame_version > BLOSC2_VERSION_FRAME_FORMAT {
            return Err("Invalid frame: unsupported frame version".into());
        }
        let frame_vlblocks = general_flags & FRAME_VL_BLOCKS != 0;
        let variable_chunks = general_flags & FRAME_VARIABLE_CHUNKS != 0;
        if index[26] != 1 {
            return Err("Invalid frame: expected sparse directory frame type".into());
        }

        let codec_flags = index[27];
        let frame_compcode = codec_flags & 0x0F;
        validate_frame_codec_format(frame_compcode)?;
        let compcode = if frame_compcode == BLOSC_UDCODEC_FORMAT {
            index[FRAME_UDCODEC]
        } else {
            frame_compcode
        };
        let compcode_meta = index[FRAME_CODEC_META];
        let clevel = (codec_flags >> 4) & 0x0F;
        let splitmode = decode_frame_splitmode(index[28]);

        if index[29] != MSGPACK_INT64 {
            return Err("Expected int64 for nbytes".into());
        }
        let nbytes = i64::from_be_bytes(index[30..38].try_into().unwrap());
        if nbytes < 0 {
            return Err("Invalid frame: negative nbytes".into());
        }
        if index[38] != MSGPACK_INT64 {
            return Err("Expected int64 for cbytes".into());
        }
        let cbytes = i64::from_be_bytes(index[39..47].try_into().unwrap());
        if cbytes < 0 {
            return Err("Invalid frame: negative cbytes".into());
        }
        let cbytes = if is_chunkless_frame(nbytes, index.get(header_size).copied()) {
            0
        } else {
            cbytes
        };
        if index[47] != MSGPACK_INT32 {
            return Err("Expected int32 for typesize".into());
        }
        let typesize = i32::from_be_bytes(index[48..52].try_into().unwrap());
        if !(1..=BLOSC2_MAXTYPESIZE as i32).contains(&typesize) {
            return Err("Invalid frame: invalid typesize".into());
        }
        if index[52] != MSGPACK_INT32 {
            return Err("Expected int32 for blocksize".into());
        }
        let blocksize = i32::from_be_bytes(index[53..57].try_into().unwrap());
        if blocksize < 0 {
            return Err("Invalid frame: negative blocksize".into());
        }
        if index[57] != MSGPACK_INT32 {
            return Err("Expected int32 for chunksize".into());
        }
        let chunksize_i32 = i32::from_be_bytes(index[58..62].try_into().unwrap());
        if chunksize_i32 < -1 || (chunksize_i32 == -1 && (nbytes != 0 || cbytes != 0)) {
            return Err("Invalid frame: negative chunksize".into());
        }
        let chunksize = chunksize_i32.max(0) as usize;
        if variable_chunks && chunksize != 0 {
            return Err("Invalid frame: variable chunk flag with nonzero chunksize".into());
        }

        if index[62] != MSGPACK_INT16 {
            return Err("Expected int16 for nthreads_comp".into());
        }
        if index[65] != MSGPACK_INT16 {
            return Err("Expected int16 for nthreads_decomp".into());
        }
        let has_vlmeta = match index[68] {
            MSGPACK_TRUE => true,
            MSGPACK_FALSE => false,
            _ => return Err("Invalid frame: invalid VL-metalayer flag".into()),
        };
        if index[69] != MSGPACK_FIXEXT16 {
            return Err("Expected fixext16 for filters".into());
        }
        if index[70] as usize > BLOSC2_MAX_FILTERS {
            return Err("Invalid frame: too many filters".into());
        }
        let nfilters = index[70] as usize;
        let (filters, filters_meta) = read_frame_filters(index, 71, 79, nfilters);
        let use_dict = index[FRAME_OTHER_FLAGS2] & 0x01 != 0;
        let parsed_vlmetalayers = parse_vlmetalayers(&index[offsets_end..], has_vlmeta)?;
        Ok(FrameMetadata {
            cparams: CParams {
                compcode,
                clevel,
                typesize,
                blocksize,
                splitmode,
                filters,
                filters_meta,
                compcode_meta,
                use_dict,
                // C ignores the thread counts in the header.
                nthreads: compress::blosc2_get_nthreads(),
                ..Default::default()
            },
            dparams: DParams {
                nthreads: compress::blosc2_get_nthreads(),
                ..Default::default()
            },
            chunksize,
            nbytes,
            cbytes,
            metalayers,
            vlmetalayers: parsed_vlmetalayers.layers,
            frame_vlblocks,
            variable_chunks,
        })
    }

    /// Assemble a contiguous frame in memory from the sparse-frame index and
    /// the per-chunk files in `path` so the regular contiguous-frame reader
    /// can be reused.
    fn contiguous_frame_from_sframe_index(
        index: &[u8],
        header_size: usize,
        offsets: &[u64],
        old_offsets_end: usize,
        path: &Path,
    ) -> Result<Vec<u8>, String> {
        let trailer = &index[old_offsets_end..];
        let mut frame = index[..header_size].to_vec();
        let mut offsets_data = Vec::with_capacity(offsets.len() * 8);
        let mut data_cbytes = 0u64;
        let mut logical_cbytes = 0u64;
        // Chunk ID -> position and size in the assembled data section.
        let mut stored_chunks = std::collections::HashMap::<u64, (u64, u64)>::new();
        for &chunk_id in offsets {
            if special_type_from_offset(chunk_id).is_some() {
                offsets_data.extend_from_slice(&chunk_id.to_le_bytes());
                continue;
            }
            if let Some(&(chunk_offset, chunk_cbytes)) = stored_chunks.get(&chunk_id) {
                offsets_data.extend_from_slice(&chunk_offset.to_le_bytes());
                logical_cbytes = logical_cbytes
                    .checked_add(chunk_cbytes)
                    .ok_or_else(|| "Invalid frame: sparse chunk size overflow".to_string())?;
                continue;
            }
            let chunk_path = sframe_chunk_path_for_id(path, chunk_id)?;
            let (mut file, file_len) = open_sframe_chunk(&chunk_path)
                .map_err(|e| format!("Failed to open sparse frame chunk: {e}"))?;
            let header = read_chunk_header_at(&mut file, 0, file_len)?;
            let chunk_cbytes = usize::try_from(header.cbytes)
                .map_err(|_| "Invalid frame: sparse chunk too large".to_string())?;
            if chunk_cbytes as u64 > file_len {
                return Err("Invalid frame: sparse chunk size mismatch".into());
            }
            // Read into the frame directly, so that there is no other copy.
            let chunk_start = frame.len();
            frame
                .try_reserve(chunk_cbytes)
                .map_err(|_| "Failed to allocate frame buffer".to_string())?;
            frame.resize(chunk_start + chunk_cbytes, 0);
            read_exact_at(
                &mut file,
                0,
                &mut frame[chunk_start..],
                "Failed to read sparse frame chunk",
            )?;
            if !is_empty_repeat_chunk(&header) {
                compress::validate_chunk(&frame[chunk_start..])
                    .map_err(|err| format!("Invalid frame: {err}"))?;
            }
            offsets_data.extend_from_slice(&data_cbytes.to_le_bytes());
            stored_chunks.insert(chunk_id, (data_cbytes, chunk_cbytes as u64));
            data_cbytes = data_cbytes
                .checked_add(chunk_cbytes as u64)
                .ok_or_else(|| "Invalid frame: sparse chunk size overflow".to_string())?;
            logical_cbytes = logical_cbytes
                .checked_add(chunk_cbytes as u64)
                .ok_or_else(|| "Invalid frame: sparse chunk size overflow".to_string())?;
        }
        let nbytes = i64::from_be_bytes(index[30..38].try_into().unwrap());
        let declared_cbytes = if is_chunkless_frame(nbytes, index.get(header_size).copied()) {
            0
        } else {
            i64::from_be_bytes(index[39..47].try_into().unwrap())
        };
        let variable_chunks = index[58..62] == [0; 4];
        if declared_cbytes != data_cbytes as i64
            && declared_cbytes != logical_cbytes as i64
            && !(variable_chunks && declared_cbytes > data_cbytes as i64)
        {
            return Err("Invalid frame: chunk cbytes total does not match frame".into());
        }

        let offsets_chunk = if offsets_data.is_empty() {
            Vec::new()
        } else {
            build_offsets_chunk(&offsets_data)
        };
        let frame_size = header_size
            .checked_add(data_cbytes as usize)
            .and_then(|len| len.checked_add(offsets_chunk.len()))
            .and_then(|len| len.checked_add(trailer.len()))
            .ok_or_else(|| "Invalid frame: sparse frame size overflow".to_string())?;

        frame
            .try_reserve_exact(frame_size - frame.len())
            .map_err(|_| "Failed to allocate frame buffer".to_string())?;
        frame[16..24].copy_from_slice(&(frame_size as u64).to_be_bytes());
        frame[26] = 0;
        frame[39..47].copy_from_slice(&(data_cbytes as i64).to_be_bytes());
        if offsets.is_empty() && variable_chunks {
            frame[30..38].copy_from_slice(&0i64.to_be_bytes());
        }
        frame.extend_from_slice(&offsets_chunk);
        frame.extend_from_slice(trailer);
        Ok(frame)
    }

    /// Read a sparse frame directory eagerly.
    pub fn read_sframe_dir(path: &Path) -> Result<Schunk, String> {
        read_sframe_dir_at(path, 0)
    }

    pub fn read_sframe_dir_at(path: &Path, offset: u64) -> Result<Schunk, String> {
        let read_chunks = |index: SframeIndex<()>, _: &FrameVersion| {
            after_sframe_step("read index");
            let frame = contiguous_frame_from_sframe_index(
                &index.bytes,
                index.header_size,
                &index.offsets,
                index.offsets_end,
                path,
            )?;
            Ok((frame, index))
        };
        let (frame, index) = read_sframe_at(path, offset, |_, _, _| Ok(()), read_chunks)?;
        let mut schunk = read_frame(&frame)?;
        drop(frame);
        schunk.storage = FrameStorage::Sparse;
        let index_len = index.bytes.len();
        // Else there is more in the index file than this frame.
        if offset == 0 && index.file.is_some_and(|file| file.len == index_len as u64) {
            schunk.append_state = opened_sframe_state(&schunk, path, &index);
        }
        let mut offsets = index.offsets;
        // Without the empty chunks at the end that were left out.
        offsets.truncate(schunk.chunks.len());
        schunk.frame_offsets = Some(offsets);
        schunk.attached_frame_len = i64::try_from(index_len).ok();
        Ok(schunk)
    }

    /// What [`change_sframe`] has to know about a sparse frame that was just read into
    /// `schunk`. `None` if it has to be rewritten at the first change, because C or
    /// somebody else gave several chunks the same file, or it holds no data.
    fn opened_sframe_state(
        schunk: &Schunk,
        path: &Path,
        index: &SframeIndex<()>,
    ) -> Option<AppendState> {
        let is_complete = index.offsets.len() == schunk.chunks.len();
        if cfg!(not(unix)) || !is_complete || !has_data(schunk) {
            return None;
        }
        let mut used = std::collections::HashSet::with_capacity(index.offsets.len());
        let mut data_cbytes = 0u64;
        for (chunk, &offset) in schunk.chunks.iter().zip(&index.offsets) {
            if special_type_from_offset(offset).is_none() {
                // C cannot read a special chunk from a file, so that one is replaced too.
                if !used.insert(offset) || materialized_nbytes(chunk).is_some() {
                    return None;
                }
                data_cbytes += chunk.len() as u64;
            }
        }
        let (header, tail) = index.bytes.split_at(index.header_size);
        Some(AppendState {
            frame: AttachedFrame {
                path: path.to_path_buf(),
                storage: FrameStorage::Sparse,
                offset: 0,
            },
            file: index.file?,
            header: header.to_vec(),
            tail: tail.to_vec(),
            offsets: index.offsets.clone(),
            data_cbytes,
            is_only_read: true,
            fingerprints: schunk.chunks.iter().map(|c| chunk_fingerprint(c)).collect(),
        })
    }

    /// Whether a frame of `schunk` has any chunks, see [`chunkless_view`].
    fn has_data(schunk: &Schunk) -> bool {
        let has_data = |chunk: &Vec<u8>| ChunkHeader::read(chunk).map_or(true, |h| h.nbytes != 0);
        schunk.chunks.iter().any(has_data)
    }

    /// Read a sparse frame directory lazily.
    pub fn read_lazy_sframe_dir(path: &Path) -> Result<LazySchunk, String> {
        read_lazy_sframe_dir_at(path, 0)
    }

    pub fn read_lazy_sframe_dir_at(path: &Path, offset: u64) -> Result<LazySchunk, String> {
        read_sframe_at(
            path,
            offset,
            parse_sframe_index_metadata,
            |index, version| {
                // It would only give errors for the chunks that are gone.
                if !has_sframe_chunks(path, offset, &index) {
                    return Err(FRAME_REWRITTEN.into());
                }
                read_lazy_sframe_chunks(path, index, version.clone())
            },
        )
    }

    /// Whether the index file is still the one that was read, or a later one that has all
    /// of its chunks as well.
    fn has_sframe_chunks<T>(path: &Path, offset: u64, index: &SframeIndex<T>) -> bool {
        let index_path = path.join("chunks.b2frame");
        if index.file.is_none_or(|file| file.is_at(&index_path)) {
            return true;
        }
        let now = read_sframe_index_at(path, offset)
            .and_then(|(bytes, header_size, _)| parse_sframe_offsets(&bytes, header_size));
        now.is_ok_and(|(offsets, _)| {
            let offsets: std::collections::HashSet<u64> = offsets.into_iter().collect();
            index.offsets.iter().all(|offset| offsets.contains(offset))
        })
    }

    /// The part of [`read_lazy_sframe_dir_at`] that looks at the chunk files.
    fn read_lazy_sframe_chunks(
        path: &Path,
        index: SframeIndex<FrameMetadata>,
        version: FrameVersion,
    ) -> Result<LazySchunk, String> {
        let (offsets, meta, sframe_index) = (index.offsets, index.decoded, index.file);
        let chunk_spec = FrameChunkSpec {
            typesize: meta.cparams.typesize,
        };
        if !meta.frame_vlblocks {
            let on_use = chunks_on_use(
                &offsets,
                meta.nbytes,
                meta.chunksize,
                &chunk_spec,
                meta.cparams.blocksize,
                None,
                |id| {
                    let path = sframe_chunk_path_for_id(path, id).ok()?;
                    open_sframe_chunk(&path).ok().map(|(file, _)| file)
                },
            )?;
            if let Some(chunks) = on_use {
                return Ok(LazySchunk {
                    cparams: meta.cparams,
                    dparams: meta.dparams,
                    chunksize: meta.chunksize,
                    nbytes: meta.nbytes,
                    cbytes: meta.cbytes,
                    metalayers: meta.metalayers,
                    vlmetalayers: meta.vlmetalayers,
                    path: path.to_path_buf(),
                    frame_offset: 0,
                    regular_nbytes: meta.chunksize,
                    chunks: LazyChunks::OnUse(Arc::new(chunks)),
                    sframe: true,
                    sframe_slot: sframe_slot(path),
                    sframe_index,
                    version,
                });
            }
        }
        let mut chunks = Vec::new();
        chunks
            .try_reserve_exact(offsets.len())
            .map_err(|_| "Failed to allocate frame chunks".to_string())?;
        let mut total_nbytes = 0i64;
        let mut total_cbytes = 0i64;
        let mut unique_total_cbytes = 0i64;
        let mut expansion_left = MAX_OPEN_EXPANSION;
        let mut first_uses = std::collections::HashMap::<u64, usize>::new();
        let mut checked_empties = std::collections::HashSet::<u64>::new();
        let mut actual_vlblocks = false;
        let mut actual_regular_chunks = false;
        let terminal_empty_idx =
            terminal_empty_offset_index(offsets.len(), meta.nbytes, meta.chunksize)?;
        for (idx, &chunk_id) in offsets.iter().enumerate() {
            let terminal_empty = terminal_empty_idx.is_some_and(|first| idx >= first);
            if let Some(special) = special_type_from_offset(chunk_id) {
                if terminal_empty {
                    continue;
                }
                if meta.chunksize == 0 {
                    actual_regular_chunks = true;
                    chunks.push(unknown_size_chunk_ref(chunk_id, special));
                    continue;
                }
                let nbytes = special_chunk_nbytes(idx, offsets.len(), meta.nbytes, meta.chunksize)?;
                let chunk = synthetic_special_chunk_with_spec(
                    special,
                    nbytes,
                    meta.cparams.blocksize,
                    &chunk_spec,
                )?;
                let header = ChunkHeader::read(&chunk)
                    .map_err(|_| "Invalid frame: invalid special chunk header".to_string())?;
                validate_embedded_chunk_header(&header, &chunk_spec)?;
                actual_regular_chunks = true;
                total_nbytes = total_nbytes
                    .checked_add(nbytes as i64)
                    .ok_or_else(|| "Invalid frame: nbytes overflow".to_string())?;
                chunks.push(LazyChunkRef {
                    offset: chunk_id,
                    cbytes: BLOSC_EXTENDED_HEADER_LENGTH,
                    nbytes,
                    special: Some(special),
                    unknown_size: false,
                });
                continue;
            }
            if let Some(&first) = first_uses.get(&chunk_id).filter(|_| !terminal_empty) {
                let shared: LazyChunkRef = chunks[first].clone();
                charge_shared_lazy_chunk(&mut expansion_left, &shared)?;
                total_nbytes = total_nbytes
                    .checked_add(shared.nbytes as i64)
                    .ok_or_else(|| "Invalid frame: nbytes overflow".to_string())?;
                total_cbytes = total_cbytes
                    .checked_add(shared.cbytes as i64)
                    .ok_or_else(|| "Invalid frame: cbytes overflow".to_string())?;
                chunks.push(shared);
                continue;
            }
            if !terminal_empty {
                first_uses.insert(chunk_id, chunks.len());
            } else if !checked_empties.insert(chunk_id) {
                // A small index can repeat it millions of times.
                continue;
            }
            let chunk_path = sframe_chunk_path_for_id(path, chunk_id)?;
            let (mut file, file_len) = open_sframe_chunk(&chunk_path)
                .map_err(|e| format!("Failed to open sparse frame chunk: {e}"))?;
            let header = read_chunk_header_at(&mut file, 0, file_len)?;
            validate_embedded_chunk_header(&header, &chunk_spec)?;
            if terminal_empty && header.nbytes != 0 {
                return Err("Invalid frame: terminal empty chunk has nonzero size".into());
            }
            if header.vl_blocks() {
                actual_vlblocks = true;
            } else {
                actual_regular_chunks = true;
            }
            if header.cbytes as u64 > file_len {
                return Err("Invalid frame: sparse chunk size mismatch".into());
            }
            let cbytes = usize::try_from(header.cbytes)
                .map_err(|_| "Invalid frame: sparse chunk too large".to_string())?;
            total_nbytes = total_nbytes
                .checked_add(header.nbytes as i64)
                .ok_or_else(|| "Invalid frame: nbytes overflow".to_string())?;
            total_cbytes = total_cbytes
                .checked_add(header.cbytes as i64)
                .ok_or_else(|| "Invalid frame: cbytes overflow".to_string())?;
            unique_total_cbytes = unique_total_cbytes
                .checked_add(header.cbytes as i64)
                .ok_or_else(|| "Invalid frame: cbytes overflow".to_string())?;
            if terminal_empty && terminal_empty_idx != Some(offsets.len() - 1) {
                continue;
            }
            chunks.push(lazy_chunk_ref(chunk_id, cbytes, &header));
        }
        // Chunk files used more than once count once, as in the eager reader.
        if total_cbytes != meta.cbytes
            && unique_total_cbytes != meta.cbytes
            && !(meta.chunksize == 0 && unique_total_cbytes < meta.cbytes)
        {
            return Err("Invalid frame: chunk cbytes total does not match frame".into());
        }
        let cbytes = unique_total_cbytes;
        validate_frame_vlblocks_flag(
            meta.frame_vlblocks && !chunks.is_empty(),
            meta.variable_chunks,
            actual_vlblocks,
            actual_regular_chunks,
        )?;
        let nbytes = checked_frame_nbytes(meta.nbytes, total_nbytes, meta.chunksize)?;
        Ok(LazySchunk {
            cparams: meta.cparams,
            dparams: meta.dparams,
            chunksize: meta.chunksize,
            nbytes,
            cbytes,
            metalayers: meta.metalayers,
            vlmetalayers: meta.vlmetalayers,
            path: path.to_path_buf(),
            frame_offset: 0,
            regular_nbytes: regular_lazy_nbytes(&chunks),
            chunks: LazyChunks::Listed(chunks),
            sframe: true,
            sframe_slot: sframe_slot(path),
            sframe_index,
            version,
        })
    }

    /// See [`LazySchunk::regular_nbytes`].
    fn regular_lazy_nbytes(chunks: &[LazyChunkRef]) -> usize {
        let size = chunks.first().map_or(0, |chunk| chunk.nbytes);
        let is_regular = |(idx, chunk): (usize, &LazyChunkRef)| {
            let is_last = idx + 1 == chunks.len();
            !chunk.unknown_size && (chunk.nbytes == size || is_last && chunk.nbytes < size)
        };
        match chunks.iter().enumerate().all(is_regular) {
            true => size,
            false => 0,
        }
    }

    /// Reference to a stored chunk with the given header.
    fn lazy_chunk_ref(offset: u64, cbytes: usize, header: &ChunkHeader) -> LazyChunkRef {
        if is_empty_repeat_chunk(header) {
            return LazyChunkRef {
                offset,
                cbytes: BLOSC_EXTENDED_HEADER_LENGTH,
                nbytes: 0,
                special: Some(BLOSC2_SPECIAL_ZERO),
                unknown_size: false,
            };
        }
        LazyChunkRef {
            offset,
            cbytes,
            nbytes: header.nbytes as usize,
            special: None,
            unknown_size: false,
        }
    }

    fn unknown_size_chunk_ref(offset: u64, special: u8) -> LazyChunkRef {
        LazyChunkRef {
            offset,
            cbytes: BLOSC_EXTENDED_HEADER_LENGTH,
            nbytes: 0,
            special: Some(special),
            unknown_size: true,
        }
    }

    /// Read a frame lazily and return file-backed chunk references.
    pub fn read_lazy_frame(path: &Path) -> Result<LazySchunk, String> {
        read_lazy_frame_at(path, 0)
    }

    /// Read a frame lazily from a byte offset and return file-backed chunk references.
    pub fn read_lazy_frame_at(path: &Path, base_offset: u64) -> Result<LazySchunk, String> {
        let mut file =
            open_frame_file(path).map_err(|e| format!("Failed to open frame file: {e}"))?;
        let lock = lock_frame_for_reading(&file);
        let metadata = file
            .metadata()
            .map_err(|e| format!("Failed to stat frame file: {e}"))?;
        let version = FrameVersion::of(&metadata);
        let file_len = metadata.len();
        let remaining_len = file_len
            .checked_sub(base_offset)
            .ok_or_else(|| "Frame offset beyond end of file".to_string())?;
        if remaining_len < FRAME_HEADER_MIN_LEN as u64 {
            return Err("Frame too small".into());
        }

        let mut header = vec![0u8; FRAME_HEADER_MIN_LEN];
        read_exact_at(
            &mut file,
            base_offset,
            &mut header,
            "Failed to read frame header",
        )?;

        if header[0] != MSGPACK_FIXARRAY_14 {
            return Err(format!("Invalid frame marker: 0x{:02X}", header[0]));
        }
        if header[1] != MSGPACK_STR8 || &header[2..10] != FRAME_MAGIC {
            return Err("Invalid frame magic".into());
        }
        if header[10] != MSGPACK_INT32 {
            return Err("Expected int32 for header_size".into());
        }
        let header_size_i32 = i32::from_be_bytes(header[11..15].try_into().unwrap());
        if header_size_i32 < FRAME_HEADER_MIN_LEN as i32 {
            return Err("Invalid frame header size".into());
        }
        let header_size = header_size_i32 as usize;
        if header_size as u64 > remaining_len {
            return Err("Frame truncated before data section".into());
        }
        resize_zeroed_fallible(&mut header, header_size, "frame header")?;
        if header_size > FRAME_HEADER_MIN_LEN {
            let extended_offset = base_offset
                .checked_add(FRAME_HEADER_MIN_LEN as u64)
                .ok_or_else(|| "Invalid frame: header offset overflow".to_string())?;
            read_exact_at(
                &mut file,
                extended_offset,
                &mut header[FRAME_HEADER_MIN_LEN..],
                "Failed to read extended frame header",
            )?;
        }
        let metalayers = parse_metalayers(&header)?;

        if header[15] != MSGPACK_UINT64 {
            return Err("Expected uint64 for frame_size".into());
        }
        let frame_size_u64 = u64::from_be_bytes(header[16..24].try_into().unwrap());
        if frame_size_u64 < header_size as u64 || frame_size_u64 > remaining_len {
            return Err("Invalid frame size".into());
        }
        let frame_size =
            usize::try_from(frame_size_u64).map_err(|_| "Invalid frame size".to_string())?;

        if header[24] != MSGPACK_STR4 {
            return Err("Expected fixstr(4) for flags".into());
        }
        let general_flags = header[25];
        let frame_version = general_flags & 0x0F;
        if frame_version > BLOSC2_VERSION_FRAME_FORMAT {
            return Err("Invalid frame: unsupported frame version".into());
        }
        let frame_vlblocks = general_flags & FRAME_VL_BLOCKS != 0;
        let variable_chunks = general_flags & FRAME_VARIABLE_CHUNKS != 0;
        if header[26] != 0 {
            return Err("Invalid frame: unsupported frame type".into());
        }

        let codec_flags = header[27];
        let frame_compcode = codec_flags & 0x0F;
        validate_frame_codec_format(frame_compcode)?;
        let compcode = if frame_compcode == BLOSC_UDCODEC_FORMAT {
            header[FRAME_UDCODEC]
        } else {
            frame_compcode
        };
        let compcode_meta = header[FRAME_CODEC_META];
        let clevel = (codec_flags >> 4) & 0x0F;
        let splitmode = decode_frame_splitmode(header[28]);

        if header[29] != MSGPACK_INT64 {
            return Err("Expected int64 for nbytes".into());
        }
        let nbytes = i64::from_be_bytes(header[30..38].try_into().unwrap());
        if nbytes < 0 {
            return Err("Invalid frame: negative nbytes".into());
        }
        if header[38] != MSGPACK_INT64 {
            return Err("Expected int64 for cbytes".into());
        }
        let cbytes = i64::from_be_bytes(header[39..47].try_into().unwrap());

        if header[47] != MSGPACK_INT32 {
            return Err("Expected int32 for typesize".into());
        }
        let typesize = i32::from_be_bytes(header[48..52].try_into().unwrap());
        if !(1..=BLOSC2_MAXTYPESIZE as i32).contains(&typesize) {
            return Err("Invalid frame: invalid typesize".into());
        }
        if header[52] != MSGPACK_INT32 {
            return Err("Expected int32 for blocksize".into());
        }
        let blocksize = i32::from_be_bytes(header[53..57].try_into().unwrap());
        if blocksize < 0 {
            return Err("Invalid frame: negative blocksize".into());
        }
        if header[57] != MSGPACK_INT32 {
            return Err("Expected int32 for chunksize".into());
        }
        let chunksize_i32 = i32::from_be_bytes(header[58..62].try_into().unwrap());
        if chunksize_i32 < -1 || (chunksize_i32 == -1 && (nbytes != 0 || cbytes != 0)) {
            return Err("Invalid frame: negative chunksize".into());
        }
        let chunksize = chunksize_i32.max(0) as usize;
        if variable_chunks && chunksize != 0 {
            return Err("Invalid frame: variable chunk flag with nonzero chunksize".into());
        }

        if header[62] != MSGPACK_INT16 {
            return Err("Expected int16 for nthreads_comp".into());
        }
        if header[65] != MSGPACK_INT16 {
            return Err("Expected int16 for nthreads_decomp".into());
        }
        let has_vlmeta = match header[68] {
            MSGPACK_TRUE => true,
            MSGPACK_FALSE => false,
            _ => return Err("Invalid frame: invalid VL-metalayer flag".into()),
        };

        if header[69] != MSGPACK_FIXEXT16 {
            return Err("Expected fixext16 for filters".into());
        }
        if header[70] as usize > BLOSC2_MAX_FILTERS {
            return Err("Invalid frame: too many filters".into());
        }
        let nfilters = header[70] as usize;
        let (filters, filters_meta) = read_frame_filters(&header, 71, 79, nfilters);
        let use_dict = header[FRAME_OTHER_FLAGS2] & 0x01 != 0;
        let data_start = header_size;
        let mut after_header = [0u8; 1];
        if nbytes == 0 && header_size < frame_size {
            read_exact_at(
                &mut file,
                base_offset + header_size as u64,
                &mut after_header,
                "Failed to read frame trailer",
            )?;
        }
        let cbytes = if is_chunkless_frame(nbytes, Some(after_header[0])) {
            0
        } else {
            cbytes
        };
        if cbytes < 0 {
            return Err("Invalid frame: negative cbytes".into());
        }
        let data_end = data_start
            .checked_add(cbytes as usize)
            .ok_or_else(|| "Invalid frame: cbytes overflow".to_string())?;
        if data_end > frame_size {
            return Err("Invalid frame: truncated data section".into());
        }

        let mut total_nbytes = 0i64;
        let mut total_cbytes = 0i64;
        let chunk_spec = FrameChunkSpec { typesize };
        let offsets_len = if cbytes == 0 && nbytes == 0 {
            0
        } else {
            offsets_chunk_len_from_file(&mut file, base_offset, data_end, frame_size)?
        };
        let offsets = offsets_payload_from_file(
            &mut file,
            base_offset,
            data_end,
            offsets_len,
            cbytes as usize / BLOSC_MIN_HEADER_LENGTH,
        )?;
        let terminal_empty_idx = terminal_empty_offset_index(offsets.len(), nbytes, chunksize)?;
        let mut actual_vlblocks = false;
        let mut actual_regular_chunks = false;
        let mut chunks = Vec::new();
        let on_use = match frame_vlblocks {
            true => None,
            false => chunks_on_use(
                &offsets,
                nbytes,
                chunksize,
                &chunk_spec,
                blocksize,
                Some((
                    base_offset + data_start as u64,
                    base_offset + data_end as u64,
                )),
                |_| file.try_clone().ok(),
            )?,
        };
        if on_use.is_some() {
            actual_regular_chunks = true;
            total_nbytes = nbytes;
        } else if offsets.is_empty() {
            let mut pos = data_start;
            while pos < data_end {
                let absolute_pos = base_offset
                    .checked_add(pos as u64)
                    .ok_or_else(|| "Invalid frame: chunk offset overflow".to_string())?;
                let absolute_data_end = base_offset
                    .checked_add(data_end as u64)
                    .ok_or_else(|| "Invalid frame: data section overflow".to_string())?;
                let ch = read_chunk_header_at(&mut file, absolute_pos, absolute_data_end)?;
                validate_embedded_chunk_header(&ch, &chunk_spec)?;
                if ch.vl_blocks() {
                    actual_vlblocks = true;
                } else {
                    actual_regular_chunks = true;
                }
                let chunk_cbytes = ch.cbytes as usize;
                let chunk_end = pos
                    .checked_add(chunk_cbytes)
                    .ok_or_else(|| "Invalid frame: chunk size overflow".to_string())?;
                if chunk_end > data_end {
                    return Err("Invalid frame: chunk extends past data section".into());
                }
                total_nbytes = total_nbytes
                    .checked_add(ch.nbytes as i64)
                    .ok_or_else(|| "Invalid frame: nbytes overflow".to_string())?;
                total_cbytes = total_cbytes
                    .checked_add(ch.cbytes as i64)
                    .ok_or_else(|| "Invalid frame: cbytes overflow".to_string())?;
                chunks.push(lazy_chunk_ref(absolute_pos, chunk_cbytes, &ch));
                pos = chunk_end;
            }
        } else {
            chunks
                .try_reserve_exact(offsets.len())
                .map_err(|_| "Failed to allocate frame chunks".to_string())?;
            let mut intervals = Vec::new();
            let mut expansion_left = MAX_OPEN_EXPANSION;
            let mut first_uses = std::collections::HashMap::<u64, usize>::new();
            let mut checked_empties = std::collections::HashSet::<u64>::new();
            for (logical_idx, &offset) in offsets.iter().enumerate() {
                let terminal_empty = terminal_empty_idx.is_some_and(|first| logical_idx >= first);
                if let Some(special) = special_type_from_offset(offset) {
                    if terminal_empty {
                        continue;
                    }
                    if chunksize == 0 {
                        actual_regular_chunks = true;
                        chunks.push(unknown_size_chunk_ref(offset, special));
                        continue;
                    }
                    let nbytes =
                        special_chunk_nbytes(logical_idx, offsets.len(), nbytes, chunksize)?;
                    let chunk =
                        synthetic_special_chunk_with_spec(special, nbytes, blocksize, &chunk_spec)?;
                    let header = ChunkHeader::read(&chunk)
                        .map_err(|_| "Invalid frame: invalid special chunk header".to_string())?;
                    validate_embedded_chunk_header(&header, &chunk_spec)?;
                    actual_regular_chunks = true;
                    total_nbytes = total_nbytes
                        .checked_add(nbytes as i64)
                        .ok_or_else(|| "Invalid frame: nbytes overflow".to_string())?;
                    chunks.push(LazyChunkRef {
                        offset,
                        cbytes: BLOSC_EXTENDED_HEADER_LENGTH,
                        nbytes,
                        special: Some(special),
                        unknown_size: false,
                    });
                    continue;
                }
                if offset & (1u64 << 63) != 0 {
                    return Err("Invalid frame: invalid special chunk offset".into());
                }
                if let Some(&first) = first_uses.get(&offset).filter(|_| !terminal_empty) {
                    let shared: LazyChunkRef = chunks[first].clone();
                    charge_shared_lazy_chunk(&mut expansion_left, &shared)?;
                    total_nbytes = total_nbytes
                        .checked_add(shared.nbytes as i64)
                        .ok_or_else(|| "Invalid frame: nbytes overflow".to_string())?;
                    total_cbytes = total_cbytes
                        .checked_add(shared.cbytes as i64)
                        .ok_or_else(|| "Invalid frame: cbytes overflow".to_string())?;
                    chunks.push(shared);
                    continue;
                }
                if !terminal_empty {
                    first_uses.insert(offset, chunks.len());
                } else if !checked_empties.insert(offset) {
                    // A small file can repeat it millions of times.
                    continue;
                }
                let pos = data_start
                    .checked_add(offset as usize)
                    .ok_or_else(|| "Invalid frame: chunk offset overflow".to_string())?;
                let absolute_pos = base_offset
                    .checked_add(pos as u64)
                    .ok_or_else(|| "Invalid frame: chunk offset overflow".to_string())?;
                let absolute_data_end = base_offset
                    .checked_add(data_end as u64)
                    .ok_or_else(|| "Invalid frame: data section overflow".to_string())?;
                let ch = read_chunk_header_at(&mut file, absolute_pos, absolute_data_end)?;
                validate_embedded_chunk_header(&ch, &chunk_spec)?;
                if terminal_empty {
                    if ch.nbytes != 0 {
                        return Err("Invalid frame: terminal empty chunk has nonzero size".into());
                    }
                    let chunk_cbytes = ch.cbytes as usize;
                    let chunk_end = pos
                        .checked_add(chunk_cbytes)
                        .ok_or_else(|| "Invalid frame: chunk size overflow".to_string())?;
                    if chunk_end > data_end {
                        return Err("Invalid frame: chunk extends past data section".into());
                    }
                    intervals.push((pos - data_start, chunk_end - data_start));
                    total_cbytes = total_cbytes
                        .checked_add(ch.cbytes as i64)
                        .ok_or_else(|| "Invalid frame: cbytes overflow".to_string())?;
                    if terminal_empty_idx == Some(offsets.len() - 1) {
                        chunks.push(lazy_chunk_ref(absolute_pos, chunk_cbytes, &ch));
                    }
                    continue;
                }
                if ch.vl_blocks() {
                    actual_vlblocks = true;
                } else {
                    actual_regular_chunks = true;
                }
                let chunk_cbytes = ch.cbytes as usize;
                let chunk_end = pos
                    .checked_add(chunk_cbytes)
                    .ok_or_else(|| "Invalid frame: chunk size overflow".to_string())?;
                if chunk_end > data_end {
                    return Err("Invalid frame: chunk extends past data section".into());
                }
                intervals.push((pos - data_start, chunk_end - data_start));
                total_nbytes = total_nbytes
                    .checked_add(ch.nbytes as i64)
                    .ok_or_else(|| "Invalid frame: nbytes overflow".to_string())?;
                total_cbytes = total_cbytes
                    .checked_add(ch.cbytes as i64)
                    .ok_or_else(|| "Invalid frame: cbytes overflow".to_string())?;
                chunks.push(lazy_chunk_ref(absolute_pos, chunk_cbytes, &ch));
            }
            validate_frame_data_intervals(&mut intervals)?;
        }

        if offsets_len == 0 && total_cbytes != cbytes {
            return Err("Invalid frame: chunk cbytes total does not match frame".into());
        }
        // C keeps the flag when all chunks of a VL-block frame are deleted.
        validate_frame_vlblocks_flag(
            frame_vlblocks && !chunks.is_empty(),
            variable_chunks,
            actual_vlblocks,
            actual_regular_chunks,
        )?;
        let nbytes = checked_frame_nbytes(nbytes, total_nbytes, chunksize)?;
        let trailer_start = data_end
            .checked_add(offsets_len)
            .ok_or_else(|| "Invalid frame: trailer offset overflow".to_string())?;
        if trailer_start > frame_size {
            return Err("Invalid frame: trailer starts past frame".into());
        }
        let trailer_len = frame_size - trailer_start;
        let mut trailer = Vec::new();
        resize_zeroed_fallible(&mut trailer, trailer_len, "frame trailer")?;
        if trailer_len > 0 {
            let absolute_trailer_start = base_offset
                .checked_add(trailer_start as u64)
                .ok_or_else(|| "Invalid frame: trailer offset overflow".to_string())?;
            read_exact_at(
                &mut file,
                absolute_trailer_start,
                &mut trailer,
                "Failed to read frame trailer",
            )?;
        }
        // User codecs may run from here on, and they may open the file too.
        drop(lock);
        let parsed_vlmetalayers = parse_vlmetalayers(&trailer, has_vlmeta)?;

        Ok(LazySchunk {
            cparams: CParams {
                compcode,
                clevel,
                typesize,
                blocksize,
                splitmode,
                filters,
                filters_meta,
                compcode_meta,
                use_dict,
                // C ignores the thread counts in the header.
                nthreads: compress::blosc2_get_nthreads(),
                ..Default::default()
            },
            dparams: DParams {
                nthreads: compress::blosc2_get_nthreads(),
                ..Default::default()
            },
            chunksize,
            nbytes,
            cbytes,
            metalayers,
            vlmetalayers: parsed_vlmetalayers.layers,
            path: path.to_path_buf(),
            frame_offset: base_offset,
            regular_nbytes: match on_use {
                Some(_) => chunksize,
                None => regular_lazy_nbytes(&chunks),
            },
            chunks: match on_use {
                Some(chunks) => LazyChunks::OnUse(Arc::new(chunks)),
                None => LazyChunks::Listed(chunks),
            },
            sframe: false,
            sframe_slot: 0,
            sframe_index: None,
            version,
        })
    }

    /// Validate a chunk of a frame and copy it.
    fn copy_frame_chunk(
        chunk: &[u8],
        header: &ChunkHeader,
        blocksize: i32,
        spec: &FrameChunkSpec,
    ) -> Result<Vec<u8>, String> {
        if is_empty_repeat_chunk(header) {
            return synthetic_special_chunk_with_spec(BLOSC2_SPECIAL_ZERO, 0, blocksize, spec);
        }
        compress::validate_chunk(chunk).map_err(|err| format!("Invalid frame: {err}"))?;
        copy_fallible(chunk)
    }

    /// Read a frame and return a Schunk.
    pub fn read_frame(data: &[u8]) -> Result<Schunk, String> {
        if data.len() < FRAME_HEADER_MIN_LEN {
            return Err("Frame too small".into());
        }

        // Parse header
        // [0] fixarray marker
        if data[0] != MSGPACK_FIXARRAY_14 {
            return Err(format!("Invalid frame marker: 0x{:02X}", data[0]));
        }

        // [1-9] magic
        if data[1] != MSGPACK_STR8 || &data[2..10] != FRAME_MAGIC {
            return Err("Invalid frame magic".into());
        }

        // [10-14] header_size
        if data[10] != MSGPACK_INT32 {
            return Err("Expected int32 for header_size".into());
        }
        let header_size_i32 = i32::from_be_bytes(data[11..15].try_into().unwrap());
        if header_size_i32 < FRAME_HEADER_MIN_LEN as i32 {
            return Err("Invalid frame header size".into());
        }
        let header_size = header_size_i32 as usize;
        if header_size > data.len() {
            return Err("Frame truncated before data section".into());
        }
        let metalayers = parse_metalayers(&data[..header_size])?;

        // [15-23] frame_size
        if data[15] != MSGPACK_UINT64 {
            return Err("Expected uint64 for frame_size".into());
        }
        let frame_size = u64::from_be_bytes(data[16..24].try_into().unwrap());
        if frame_size < header_size as u64 || frame_size > data.len() as u64 {
            return Err("Invalid frame size".into());
        }
        if frame_size != data.len() as u64 {
            return Err("Invalid frame size".into());
        }

        // [24-28] flags string
        if data[24] != MSGPACK_STR4 {
            return Err("Expected fixstr(4) for flags".into());
        }
        let general_flags = data[25];
        let frame_version = general_flags & 0x0F;
        if frame_version > BLOSC2_VERSION_FRAME_FORMAT {
            return Err("Invalid frame: unsupported frame version".into());
        }
        let frame_vlblocks = general_flags & FRAME_VL_BLOCKS != 0;
        let variable_chunks = general_flags & FRAME_VARIABLE_CHUNKS != 0;
        let frame_type = data[26];
        let codec_flags = data[27];
        let other_flags = data[28];
        if frame_type != 0 {
            return Err("Invalid frame: unsupported frame type".into());
        }

        let frame_compcode = codec_flags & 0x0F;
        validate_frame_codec_format(frame_compcode)?;
        let compcode = if frame_compcode == BLOSC_UDCODEC_FORMAT {
            data[FRAME_UDCODEC]
        } else {
            frame_compcode
        };
        let compcode_meta = data[FRAME_CODEC_META];
        let clevel = (codec_flags >> 4) & 0x0F;
        let splitmode = decode_frame_splitmode(other_flags);

        // [29-37] uncompressed_size
        if data[29] != MSGPACK_INT64 {
            return Err("Expected int64 for nbytes".into());
        }
        let nbytes = i64::from_be_bytes(data[30..38].try_into().unwrap());
        if nbytes < 0 {
            return Err("Invalid frame: negative nbytes".into());
        }

        // [38-46] compressed_size
        if data[38] != MSGPACK_INT64 {
            return Err("Expected int64 for cbytes".into());
        }
        let cbytes = i64::from_be_bytes(data[39..47].try_into().unwrap());

        // [47-51] typesize
        if data[47] != MSGPACK_INT32 {
            return Err("Expected int32 for typesize".into());
        }
        let typesize = i32::from_be_bytes(data[48..52].try_into().unwrap());
        if !(1..=BLOSC2_MAXTYPESIZE as i32).contains(&typesize) {
            return Err("Invalid frame: invalid typesize".into());
        }

        // [52-56] blocksize
        if data[52] != MSGPACK_INT32 {
            return Err("Expected int32 for blocksize".into());
        }
        let blocksize = i32::from_be_bytes(data[53..57].try_into().unwrap());
        if blocksize < 0 {
            return Err("Invalid frame: negative blocksize".into());
        }

        // [57-61] chunksize
        if data[57] != MSGPACK_INT32 {
            return Err("Expected int32 for chunksize".into());
        }
        let chunksize_i32 = i32::from_be_bytes(data[58..62].try_into().unwrap());
        if chunksize_i32 < -1 || (chunksize_i32 == -1 && (nbytes != 0 || cbytes != 0)) {
            return Err("Invalid frame: negative chunksize".into());
        }
        let chunksize = chunksize_i32.max(0) as usize;
        if variable_chunks && chunksize != 0 {
            return Err("Invalid frame: variable chunk flag with nonzero chunksize".into());
        }

        // [62-64] nthreads_comp
        if data[62] != MSGPACK_INT16 {
            return Err("Expected int16 for nthreads_comp".into());
        }

        // [65-67] nthreads_decomp
        if data[65] != MSGPACK_INT16 {
            return Err("Expected int16 for nthreads_decomp".into());
        }

        // [68] has_vlmetalayers
        let has_vlmeta = match data[68] {
            MSGPACK_TRUE => true,
            MSGPACK_FALSE => false,
            _ => return Err("Invalid frame: invalid VL-metalayer flag".into()),
        };

        // [69-86] filter info: fixext16
        if data[69] != MSGPACK_FIXEXT16 {
            return Err("Expected fixext16 for filters".into());
        }
        let nfilters = data[70];
        if nfilters as usize > BLOSC2_MAX_FILTERS {
            return Err("Invalid frame: too many filters".into());
        }
        let nfilters = nfilters as usize;
        let (filters, filters_meta) = read_frame_filters(data, 71, 79, nfilters);
        let use_dict = data[FRAME_OTHER_FLAGS2] & 0x01 != 0;
        // Now we need to find and read the chunks
        // The offset index is after the data chunks
        // First, find data start (= header_size) and read the offset index

        // Read chunks from the frame
        let data_start = header_size;
        let cbytes = if is_chunkless_frame(nbytes, data.get(header_size).copied()) {
            0
        } else {
            cbytes
        };

        // The offsets chunk is after all data chunks
        // We need to scan forward from data_start, reading chunk headers to find all chunks
        // We know the total cbytes, so data region ends at data_start + cbytes
        if cbytes < 0 {
            return Err("Invalid frame: negative cbytes".into());
        }
        let data_end = data_start
            .checked_add(cbytes as usize)
            .ok_or_else(|| "Invalid frame: cbytes overflow".to_string())?;
        if data_end > data.len() {
            return Err("Invalid frame: truncated data section".into());
        }
        if frame_size < data_end as u64 {
            return Err("Invalid frame: frame size smaller than data section".into());
        }

        let mut total_nbytes = 0i64;
        let mut total_cbytes = 0i64;
        let mut actual_vlblocks = false;
        let mut actual_regular_chunks = false;
        let chunk_spec = FrameChunkSpec { typesize };
        let offsets_len = if cbytes == 0 && nbytes == 0 {
            0
        } else {
            offsets_chunk_len(data, data_end, frame_size as usize)?
        };
        let mut chunks = Vec::new();
        let mut frame_offsets = Vec::new();
        if offsets_len > 0 {
            let offsets_end = data_end
                .checked_add(offsets_len)
                .ok_or_else(|| "Invalid frame: offsets chunk overflow".to_string())?;
            let offsets_payload = decompress_offsets(
                &data[data_end..offsets_end],
                cbytes as usize / BLOSC_MIN_HEADER_LENGTH,
            )?;
            if offsets_payload.len() % 8 != 0 {
                return Err("Invalid frame: offsets payload has invalid length".into());
            }
            let physical_nchunks = offsets_payload.len() / 8;
            let terminal_empty_idx =
                terminal_empty_offset_index(physical_nchunks, nbytes, chunksize)?;
            let logical_nchunks = terminal_empty_idx.unwrap_or(physical_nchunks);
            chunks
                .try_reserve_exact(physical_nchunks)
                .map_err(|_| "Failed to allocate frame chunks".to_string())?;
            let mut intervals = Vec::new();
            let mut seen_offsets = std::collections::HashSet::new();
            let mut unique_cbytes = 0usize;
            let mut expansion_left = MAX_OPEN_EXPANSION;
            for (logical_idx, bytes) in offsets_payload.chunks_exact(8).enumerate() {
                let offset = u64::from_le_bytes(bytes.try_into().unwrap());
                let terminal_empty = terminal_empty_idx.is_some_and(|first| logical_idx >= first);
                if special_type_from_offset(offset).is_some() {
                    if terminal_empty {
                        continue;
                    }
                    frame_offsets.push(offset);
                    let chunk = special_chunk_from_offset(
                        offset,
                        logical_idx,
                        logical_nchunks,
                        nbytes,
                        chunksize,
                        blocksize,
                        &chunk_spec,
                    )?;
                    let ch = ChunkHeader::read(&chunk)
                        .map_err(|_| "Invalid frame: invalid special chunk header".to_string())?;
                    validate_embedded_chunk_header(&ch, &chunk_spec)?;
                    actual_regular_chunks = true;
                    total_nbytes = total_nbytes
                        .checked_add(ch.nbytes as i64)
                        .ok_or_else(|| "Invalid frame: nbytes overflow".to_string())?;
                    charge_open_expansion(&mut expansion_left, CHUNK_EXPANSION_COST)?;
                    chunks.push(chunk);
                    continue;
                }
                if offset & (1u64 << 63) != 0 {
                    return Err("Invalid frame: invalid special chunk offset".into());
                }

                if !terminal_empty || terminal_empty_idx == Some(physical_nchunks - 1) {
                    frame_offsets.push(offset);
                }
                let offset = usize::try_from(offset)
                    .map_err(|_| "Invalid frame: chunk offset overflow".to_string())?;
                let pos = data_start
                    .checked_add(offset)
                    .ok_or_else(|| "Invalid frame: chunk offset overflow".to_string())?;
                let min_header_end = pos
                    .checked_add(BLOSC_MIN_HEADER_LENGTH)
                    .ok_or_else(|| "Invalid frame: chunk offset overflow".to_string())?;
                if min_header_end > data_end {
                    return Err("Invalid frame: chunk offset outside data section".into());
                }
                let ch = read_frame_chunk_header(&data[pos..data_end])
                    .map_err(|_| "Invalid frame: invalid chunk header".to_string())?;
                validate_embedded_chunk_header(&ch, &chunk_spec)?;
                validate_chunk_codec_support(&ch)?;
                if terminal_empty {
                    if ch.nbytes != 0 {
                        return Err("Invalid frame: terminal empty chunk has nonzero size".into());
                    }
                    if !seen_offsets.insert(offset) {
                        continue;
                    }
                    let chunk_cbytes = ch.cbytes as usize;
                    let chunk_end = pos
                        .checked_add(chunk_cbytes)
                        .ok_or_else(|| "Invalid frame: chunk size overflow".to_string())?;
                    if chunk_end > data_end {
                        return Err("Invalid frame: chunk extends past data section".into());
                    }
                    intervals.push((pos - data_start, chunk_end - data_start));
                    total_cbytes = total_cbytes
                        .checked_add(ch.cbytes as i64)
                        .ok_or_else(|| "Invalid frame: cbytes overflow".to_string())?;
                    if terminal_empty_idx == Some(physical_nchunks - 1) {
                        let chunk = &data[pos..chunk_end];
                        chunks.push(copy_frame_chunk(chunk, &ch, blocksize, &chunk_spec)?);
                    }
                    continue;
                }
                if ch.vl_blocks() {
                    actual_vlblocks = true;
                } else {
                    actual_regular_chunks = true;
                }
                let chunk_cbytes = ch.cbytes as usize;
                let chunk_end = pos
                    .checked_add(chunk_cbytes)
                    .ok_or_else(|| "Invalid frame: chunk size overflow".to_string())?;
                if chunk_end > data_end {
                    return Err("Invalid frame: chunk extends past data section".into());
                }
                if seen_offsets.insert(offset) {
                    // Check this before copying: nested chunks could otherwise take
                    // memory that grows with the square of the frame size.
                    unique_cbytes = unique_cbytes.saturating_add(chunk_cbytes);
                    if unique_cbytes > cbytes as usize {
                        return Err("Invalid frame: chunk offsets partially overlap".into());
                    }
                    intervals.push((pos - data_start, chunk_end - data_start));
                } else {
                    charge_open_expansion(
                        &mut expansion_left,
                        chunk_cbytes.saturating_add(CHUNK_EXPANSION_COST),
                    )?;
                }
                total_nbytes = total_nbytes
                    .checked_add(ch.nbytes as i64)
                    .ok_or_else(|| "Invalid frame: nbytes overflow".to_string())?;
                total_cbytes = total_cbytes
                    .checked_add(ch.cbytes as i64)
                    .ok_or_else(|| "Invalid frame: cbytes overflow".to_string())?;
                let chunk = &data[pos..chunk_end];
                chunks.push(copy_frame_chunk(chunk, &ch, blocksize, &chunk_spec)?);
            }
            validate_frame_data_intervals(&mut intervals)?;
        } else {
            let mut pos = data_start;
            while pos < data_end {
                if pos + BLOSC_MIN_HEADER_LENGTH > data_end {
                    return Err("Invalid frame: data section ends inside chunk header".into());
                }

                let ch = read_frame_chunk_header(&data[pos..data_end])
                    .map_err(|_| "Invalid frame: invalid chunk header".to_string())?;
                validate_embedded_chunk_header(&ch, &chunk_spec)?;
                validate_chunk_codec_support(&ch)?;
                if ch.vl_blocks() {
                    actual_vlblocks = true;
                } else {
                    actual_regular_chunks = true;
                }

                let chunk_cbytes = ch.cbytes as usize;
                let chunk_end = pos
                    .checked_add(chunk_cbytes)
                    .ok_or_else(|| "Invalid frame: chunk size overflow".to_string())?;
                if chunk_end > data_end {
                    return Err("Invalid frame: chunk extends past data section".into());
                }
                total_nbytes = total_nbytes
                    .checked_add(ch.nbytes as i64)
                    .ok_or_else(|| "Invalid frame: nbytes overflow".to_string())?;
                total_cbytes = total_cbytes
                    .checked_add(ch.cbytes as i64)
                    .ok_or_else(|| "Invalid frame: cbytes overflow".to_string())?;
                let chunk = &data[pos..chunk_end];
                chunks.push(copy_frame_chunk(chunk, &ch, blocksize, &chunk_spec)?);
                pos = chunk_end;
            }
        }

        if offsets_len == 0 && total_cbytes != cbytes {
            return Err("Invalid frame: chunk cbytes total does not match frame".into());
        }
        // C keeps the flag when all chunks of a VL-block frame are deleted.
        validate_frame_vlblocks_flag(
            frame_vlblocks && !chunks.is_empty(),
            variable_chunks,
            actual_vlblocks,
            actual_regular_chunks,
        )?;
        let nbytes = checked_frame_nbytes(nbytes, total_nbytes, chunksize)?;
        let trailer_start = data_end
            .checked_add(offsets_len)
            .ok_or_else(|| "Invalid frame: trailer offset overflow".to_string())?;
        if trailer_start > frame_size as usize {
            return Err("Invalid frame: trailer starts past frame".into());
        }
        let parsed_vlmetalayers =
            parse_vlmetalayers(&data[trailer_start..frame_size as usize], has_vlmeta)?;
        let cparams = CParams {
            compcode,
            clevel,
            typesize,
            blocksize,
            splitmode,
            filters,
            filters_meta,
            compcode_meta,
            use_dict,
            // C ignores the thread counts in the header.
            nthreads: compress::blosc2_get_nthreads(),
            ..Default::default()
        };

        let dparams = DParams {
            nthreads: compress::blosc2_get_nthreads(),
            ..Default::default()
        };

        Ok(Schunk {
            cparams,
            dparams,
            counted_chunks: chunks.len(),
            // The header may be wrong about it: C can move a short last chunk forward.
            regular_nbytes: match actual_vlblocks {
                true => 0,
                false => fixed_tail_chunksize(&chunks).unwrap_or(0),
            },
            chunks,
            chunksize,
            nbytes,
            cbytes,
            metalayers,
            vlmetalayers: parsed_vlmetalayers.layers,
            vlmetalayer_encoded: parsed_vlmetalayers.encoded,
            storage: FrameStorage::Contiguous,
            frame_offsets: Some(frame_offsets),
            attached_frame_len: Some(frame_size as i64),
            attached_frame: None,
            view_parent_frame: None,
            borrowed_frame: None,
            variable_chunks,
            vlblocks: actual_vlblocks,
            shared_chunks: Mutex::new(None),
            layout_changes: 0,
            attached_file: None,
            append_state: None,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicI64, AtomicU64, Ordering as AtomicOrdering};

    static CONTEXT_FILTER_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
    /// For tests that use `LAST_PREFILTER_NCHUNK` or `LAST_POSTFILTER_NCHUNK`.
    static LAST_NCHUNK_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
    static LAST_PREFILTER_NCHUNK: AtomicI64 = AtomicI64::new(-99);
    static LAST_POSTFILTER_NCHUNK: AtomicI64 = AtomicI64::new(-99);
    static PARALLEL_POSTFILTER_NCHUNK_MASK: AtomicU64 = AtomicU64::new(0);
    static LAST_CONTEXT_FORWARD_SCHUNK: AtomicU64 = AtomicU64::new(0);
    static LAST_CONTEXT_BACKWARD_SCHUNK: AtomicU64 = AtomicU64::new(0);
    static LAST_CONTEXT_BACKWARD_B2ND_LEN: AtomicU64 = AtomicU64::new(0);

    fn record_prefilter_nchunk(params: &mut compress::PrefilterParams<'_>) -> i32 {
        LAST_PREFILTER_NCHUNK.store(params.nchunk, AtomicOrdering::SeqCst);
        params.output.copy_from_slice(params.input);
        0
    }

    fn record_postfilter_nchunk(params: &mut compress::PostfilterParams<'_>) -> i32 {
        LAST_POSTFILTER_NCHUNK.store(params.nchunk, AtomicOrdering::SeqCst);
        params.output.copy_from_slice(params.input);
        0
    }

    fn record_parallel_postfilter_nchunk(params: &mut compress::PostfilterParams<'_>) -> i32 {
        if (0..64).contains(&params.nchunk) {
            PARALLEL_POSTFILTER_NCHUNK_MASK.fetch_or(1u64 << params.nchunk, AtomicOrdering::SeqCst);
        }
        params.output.copy_from_slice(params.input);
        0
    }

    fn record_context_filter_schunk(
        ctx: &mut crate::filters::FilterCallbackContext<'_>,
        input: &[u8],
        output: &mut [u8],
    ) -> i32 {
        if ctx.cparams.is_some() {
            LAST_CONTEXT_FORWARD_SCHUNK.store(ctx.chunk.schunk as u64, AtomicOrdering::SeqCst);
        }
        if ctx.dparams.is_some() {
            LAST_CONTEXT_BACKWARD_SCHUNK.store(ctx.chunk.schunk as u64, AtomicOrdering::SeqCst);
        }
        output.copy_from_slice(input);
        crate::filters::PluginCallbackStatus::Success as i32
    }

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

    fn xor_record_prefilter_nchunk(params: &mut compress::PrefilterParams<'_>) -> i32 {
        LAST_PREFILTER_NCHUNK.store(params.nchunk, AtomicOrdering::SeqCst);
        for (dst, src) in params.output.iter_mut().zip(params.input.iter()) {
            *dst = *src ^ 0xA5;
        }
        0
    }

    fn xor_postfilter(params: &mut compress::PostfilterParams<'_>) -> i32 {
        for (dst, src) in params.output.iter_mut().zip(params.input.iter()) {
            *dst = *src ^ 0xA5;
        }
        0
    }

    fn first_vlmetalayer_cbuffer(frame: &[u8], data_cbytes: usize) -> Vec<u8> {
        let header_size = i32::from_be_bytes(frame[11..15].try_into().unwrap()) as usize;
        let data_end = header_size + data_cbytes;
        let offsets_header = ChunkHeader::read(&frame[data_end..]).unwrap();
        let trailer_start = data_end + offsets_header.cbytes as usize;
        let index_size = u16::from_be_bytes(
            frame[trailer_start + 4..trailer_start + 6]
                .try_into()
                .unwrap(),
        ) as usize;
        let content_marker_pos = trailer_start + 3 + index_size + 3;
        assert_eq!(frame[content_marker_pos], 0xC6);
        let content_len = u32::from_be_bytes(
            frame[content_marker_pos + 1..content_marker_pos + 5]
                .try_into()
                .unwrap(),
        ) as usize;
        frame[content_marker_pos + 5..content_marker_pos + 5 + content_len].to_vec()
    }

    #[test]
    fn test_schunk_compressed_chunk_mutators_preserve_bytes() {
        let cparams = CParams {
            typesize: 4,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let mut source = Schunk::new(cparams.clone(), DParams::default());
        source.append_buffer(&[1u8; 32]).unwrap();
        source.append_buffer(&[2u8; 32]).unwrap();
        source.append_buffer(&[3u8; 32]).unwrap();
        let first = source.compressed_chunk_bytes(0).unwrap().to_vec();
        let second = source.compressed_chunk_bytes(1).unwrap().to_vec();
        let third = source.compressed_chunk_bytes(2).unwrap().to_vec();

        let mut schunk = Schunk::new(cparams.clone(), DParams::default());
        assert_eq!(blosc2_schunk_append_chunk(&mut schunk, &first, true), 1);
        let mut third_with_tail = third.clone();
        third_with_tail.extend_from_slice(b"tail");
        assert_eq!(
            blosc2_schunk_insert_chunk_c(
                &mut schunk,
                1,
                &third_with_tail,
                third.len() as i64,
                true
            ),
            2
        );
        let mut second_with_tail = second.clone();
        second_with_tail.extend_from_slice(b"tail");
        assert_eq!(
            blosc2_schunk_update_chunk_c(
                &mut schunk,
                1,
                &second_with_tail,
                second.len() as i64,
                true
            ),
            2
        );
        assert_eq!(schunk.compressed_chunk_bytes(0).unwrap(), first.as_slice());
        assert_eq!(schunk.compressed_chunk_bytes(1).unwrap(), second.as_slice());
        assert_eq!(
            schunk.decompress_all().unwrap(),
            [[1u8; 32], [2u8; 32]].concat()
        );
        assert_eq!(blosc2_schunk_delete_chunk(&mut schunk, 0), 1);
        assert_eq!(schunk.decompress_all().unwrap(), [2u8; 32]);
        assert_eq!(
            blosc2_schunk_append_chunk_c(&mut schunk, &first, -1, true),
            i64::from(BLOSC2_ERROR_INVALID_PARAM)
        );
        assert_eq!(
            blosc2_schunk_append_chunk_c(&mut schunk, &first, (first.len() + 1) as i64, true),
            i64::from(BLOSC2_ERROR_INVALID_PARAM)
        );

        let bad = &first[..first.len() - 1];
        assert_eq!(schunk.append_chunk(bad), Err("Chunk truncated"));
        assert!(blosc2_schunk_append_chunk(&mut schunk, bad, true) < 0);

        let mut vl = Schunk::new(cparams, DParams::default());
        vl.append_vlblocks(&[b"one".as_slice()]).unwrap();
        assert_eq!(
            schunk.append_chunk(vl.compressed_chunk_bytes(0).unwrap()),
            Err("Cannot mix regular and VL-block chunks")
        );
        assert_eq!(
            blosc2_schunk_append_chunk(&mut schunk, vl.compressed_chunk_bytes(0).unwrap(), true),
            i64::from(BLOSC2_ERROR_CHUNK_APPEND)
        );
        assert_eq!(
            blosc2_schunk_insert_chunk(&mut schunk, 0, vl.compressed_chunk_bytes(0).unwrap(), true),
            i64::from(BLOSC2_ERROR_CHUNK_INSERT)
        );
        assert_eq!(blosc2_schunk_append_chunk(&mut schunk, &first, true), 2);
        assert_eq!(
            blosc2_schunk_update_chunk(&mut schunk, 0, vl.compressed_chunk_bytes(0).unwrap(), true),
            i64::from(BLOSC2_ERROR_CHUNK_UPDATE)
        );
    }

    #[test]
    fn test_schunk_basic() {
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 4,
            splitmode: BLOSC_FORWARD_COMPAT_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let dparams = DParams::default();

        let mut schunk = Schunk::new(cparams, dparams);

        let data1: Vec<u8> = (0..1000u32).flat_map(|i| i.to_le_bytes()).collect();
        let data2: Vec<u8> = (1000..2000u32).flat_map(|i| i.to_le_bytes()).collect();

        schunk.append_buffer(&data1).unwrap();
        schunk.append_buffer(&data2).unwrap();

        assert_eq!(schunk.nchunks(), 2);

        let d1 = schunk.decompress_chunk(0).unwrap();
        let d2 = schunk.decompress_chunk(1).unwrap();
        assert_eq!(data1, d1);
        assert_eq!(data2, d2);
        assert!(schunk.decompress_chunk(-1).is_err());
    }

    #[test]
    fn test_schunk_c_output_buffers_preflight_destination_size() {
        let mut schunk = Schunk::new(
            CParams {
                compcode: BLOSC_LZ4,
                clevel: 5,
                typesize: 1,
                ..Default::default()
            },
            DParams::default(),
        );
        let first = vec![7u8; 1024];
        let second = vec![9u8; 1024];
        schunk.append_buffer(&first).unwrap();
        schunk.append_buffer(&second).unwrap();

        let mut tiny = [0u8; 8];
        assert_eq!(
            blosc2_schunk_decompress_chunk_c(&schunk, 0, &mut tiny, 8),
            BLOSC2_ERROR_INVALID_PARAM
        );
        let frame_backed =
            Schunk::from_owned_contiguous_frame(schunk.to_contiguous_frame()).unwrap();
        assert_eq!(
            blosc2_schunk_decompress_chunk_c(&frame_backed, 0, &mut tiny, 8),
            BLOSC2_ERROR_WRITE_BUFFER
        );
        assert_eq!(
            blosc2_schunk_decompress_chunk(&frame_backed, 0, &mut tiny),
            BLOSC2_ERROR_WRITE_BUFFER
        );
        assert_eq!(
            blosc2_schunk_get_slice_buffer(&schunk, 0, 1024, &mut tiny),
            BLOSC2_ERROR_WRITE_BUFFER
        );
        assert_eq!(
            blosc2_schunk_get_slice_buffer_size_c(&schunk, 0, 1024, &mut tiny, 8),
            BLOSC2_ERROR_WRITE_BUFFER
        );

        let mut out = vec![0u8; 1024];
        assert_eq!(
            blosc2_schunk_decompress_chunk_c(&schunk, 0, &mut out, 1024),
            1024
        );
        assert_eq!(out, first);
    }

    #[test]
    fn test_filter_callbacks_receive_schunk_chunk_index() {
        let _lock = lock_recovering(&LAST_NCHUNK_LOCK);
        LAST_PREFILTER_NCHUNK.store(-99, AtomicOrdering::SeqCst);
        LAST_POSTFILTER_NCHUNK.store(-99, AtomicOrdering::SeqCst);

        let mut schunk = Schunk::new(
            CParams {
                compcode: BLOSC_LZ4,
                clevel: 5,
                typesize: 1,
                filters: [0; BLOSC2_MAX_FILTERS],
                prefilter: Some(record_prefilter_nchunk),
                ..Default::default()
            },
            DParams {
                postfilter: Some(record_postfilter_nchunk),
                typesize: 1,
                ..Default::default()
            },
        );

        let first = vec![b'a'; 1024];
        let second = vec![b'b'; 1024];
        let updated = vec![b'c'; 1024];

        schunk.append_buffer(&first).unwrap();
        assert_eq!(LAST_PREFILTER_NCHUNK.load(AtomicOrdering::SeqCst), 0);
        schunk.append_buffer(&second).unwrap();
        assert_eq!(LAST_PREFILTER_NCHUNK.load(AtomicOrdering::SeqCst), 1);
        schunk.update_chunk(1, &updated).unwrap();
        assert_eq!(LAST_PREFILTER_NCHUNK.load(AtomicOrdering::SeqCst), 1);

        assert_eq!(schunk.decompress_chunk(1).unwrap(), updated);
        assert_eq!(LAST_POSTFILTER_NCHUNK.load(AtomicOrdering::SeqCst), 1);
    }

    #[test]
    fn test_context_filter_callbacks_receive_live_schunk_handle() {
        let _guard = CONTEXT_FILTER_LOCK.lock().unwrap();
        const FILTER_ID: u8 = BLOSC2_USER_DEFINED_FILTERS_START + 83;
        let _ = crate::filters::register_context_filter(
            FILTER_ID,
            record_context_filter_schunk,
            record_context_filter_schunk,
        );
        LAST_CONTEXT_FORWARD_SCHUNK.store(0, AtomicOrdering::SeqCst);
        LAST_CONTEXT_BACKWARD_SCHUNK.store(0, AtomicOrdering::SeqCst);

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
        let expected = &schunk as *const Schunk as u64;
        let data: Vec<u8> = (0..=255).cycle().take(4096).collect();

        schunk.append_buffer(&data).unwrap();
        assert_eq!(
            LAST_CONTEXT_FORWARD_SCHUNK.load(AtomicOrdering::SeqCst),
            expected
        );
        assert_eq!(schunk.decompress_chunk(0).unwrap(), data);
        assert_eq!(
            LAST_CONTEXT_BACKWARD_SCHUNK.load(AtomicOrdering::SeqCst),
            expected
        );

        // A partial block update runs the inverse and forward filters in place.
        LAST_CONTEXT_FORWARD_SCHUNK.store(0, AtomicOrdering::SeqCst);
        LAST_CONTEXT_BACKWARD_SCHUNK.store(0, AtomicOrdering::SeqCst);
        schunk.set_slice(17, b"abc").unwrap();
        assert_eq!(
            LAST_CONTEXT_FORWARD_SCHUNK.load(AtomicOrdering::SeqCst),
            expected
        );
        assert_eq!(
            LAST_CONTEXT_BACKWARD_SCHUNK.load(AtomicOrdering::SeqCst),
            expected
        );
        let mut updated = data;
        updated[17..20].copy_from_slice(b"abc");
        assert_eq!(schunk.decompress_chunk(0).unwrap(), updated);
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
        std::fs::write(&path, schunk.to_contiguous_frame()).unwrap();
        let lazy = Schunk::open_lazy_frame(&path).unwrap();

        assert_eq!(lazy.decompress_chunk(0).unwrap(), data);
        assert_eq!(
            LAST_CONTEXT_BACKWARD_B2ND_LEN.load(AtomicOrdering::SeqCst),
            b2nd_meta.len() as u64
        );
    }

    #[test]
    fn get_slice_only_postfilters_overlapping_chunks() {
        fn postfilter(params: &mut compress::PostfilterParams<'_>) -> i32 {
            assert_eq!(params.nchunk, 1);
            params.output.copy_from_slice(params.input);
            0
        }

        let mut schunk = Schunk::new(
            CParams {
                typesize: 1,
                ..Default::default()
            },
            DParams {
                typesize: 1,
                postfilter: Some(postfilter),
                ..Default::default()
            },
        );
        schunk.append_buffer(b"first").unwrap();
        schunk.append_buffer(b"second").unwrap();
        schunk.append_buffer(b"third").unwrap();
        assert_eq!(schunk.get_slice(6, 3).unwrap(), b"eco");
        let view = schunk.clone_with_shared_chunks().unwrap();
        assert_eq!(schunk.get_slice(6, 3).unwrap(), b"eco");
        assert_eq!(view.get_slice(6, 3).unwrap(), b"eco");
    }

    #[test]
    fn test_schunk_set_slice_runs_prefilter_with_chunk_index() {
        let _lock = lock_recovering(&LAST_NCHUNK_LOCK);
        LAST_PREFILTER_NCHUNK.store(-99, AtomicOrdering::SeqCst);

        let mut schunk = Schunk::new(
            CParams {
                compcode: BLOSC_LZ4,
                clevel: 5,
                typesize: 1,
                blocksize: 16,
                filters: [0; BLOSC2_MAX_FILTERS],
                prefilter: Some(xor_record_prefilter_nchunk),
                ..Default::default()
            },
            DParams {
                postfilter: Some(xor_postfilter),
                typesize: 1,
                ..Default::default()
            },
        );

        let first = vec![1u8; 64];
        let second = vec![2u8; 64];
        let replacement = vec![3u8; 16];
        schunk.append_buffer(&first).unwrap();
        schunk.append_buffer(&second).unwrap();

        LAST_PREFILTER_NCHUNK.store(-99, AtomicOrdering::SeqCst);
        schunk.set_slice(64, &replacement).unwrap();
        assert_eq!(LAST_PREFILTER_NCHUNK.load(AtomicOrdering::SeqCst), 1);

        let mut expected_second = second;
        expected_second[..replacement.len()].copy_from_slice(&replacement);
        assert_eq!(schunk.decompress_chunk(0).unwrap(), first);
        assert_eq!(schunk.decompress_chunk(1).unwrap(), expected_second);
    }

    #[test]
    fn test_parallel_decompress_all_sets_postfilter_chunk_index() {
        PARALLEL_POSTFILTER_NCHUNK_MASK.store(0, AtomicOrdering::SeqCst);

        let mut schunk = Schunk::new(
            CParams {
                compcode: BLOSC_LZ4,
                clevel: 5,
                typesize: 1,
                filters: [0; BLOSC2_MAX_FILTERS],
                ..Default::default()
            },
            DParams {
                postfilter: Some(record_parallel_postfilter_nchunk),
                typesize: 1,
                nthreads: 2,
                ..Default::default()
            },
        );

        let first = vec![b'a'; 1024];
        let second = vec![b'b'; 1024];
        let third = vec![b'c'; 1024];
        schunk.append_buffer(&first).unwrap();
        schunk.append_buffer(&second).unwrap();
        schunk.append_buffer(&third).unwrap();

        let mut expected = first;
        expected.extend(second);
        expected.extend(third);
        assert_eq!(schunk.decompress_all().unwrap(), expected);
        assert_eq!(
            PARALLEL_POSTFILTER_NCHUNK_MASK.load(AtomicOrdering::SeqCst),
            0b111
        );
    }

    #[test]
    fn test_parallel_decompress_all_reserves_output_before_decompressing() {
        static CALLS: AtomicU64 = AtomicU64::new(0);
        fn count_calls(params: &mut compress::PostfilterParams<'_>) -> i32 {
            CALLS.fetch_add(1, AtomicOrdering::SeqCst);
            params.output.copy_from_slice(params.input);
            0
        }

        let mut schunk = Schunk::new(
            CParams {
                typesize: 1,
                ..Default::default()
            },
            DParams {
                postfilter: Some(count_calls),
                nthreads: 2,
                ..Default::default()
            },
        );
        let expected: Vec<u8> = (0..150 * 64).map(|i| (i / 64) as u8).collect();
        for chunk in expected.chunks(64) {
            schunk.append_buffer(chunk).unwrap();
        }
        assert_eq!(schunk.decompress_all().unwrap(), expected);
        assert_eq!(CALLS.swap(0, AtomicOrdering::SeqCst), 150);

        // The total is a claim of the frame; the chunks here are harmless.
        schunk.nbytes = i64::MAX;
        assert_eq!(schunk.decompress_all(), Err("Output allocation failed"));
        assert_eq!(CALLS.load(AtomicOrdering::SeqCst), 0);
    }

    #[test]
    fn test_special_offset_decoding_requires_canonical_form() {
        let canonical = frame::encoded_special_offset(BLOSC2_SPECIAL_ZERO);
        assert_eq!(
            frame::special_type_from_offset(canonical),
            Some(BLOSC2_SPECIAL_ZERO)
        );
        assert_eq!(
            frame::special_type_from_offset(frame::encoded_special_offset(BLOSC2_SPECIAL_UNINIT)),
            Some(BLOSC2_SPECIAL_UNINIT)
        );
        assert_eq!(frame::special_type_from_offset(canonical | 0x1234), None);
        assert_eq!(
            frame::special_type_from_offset(
                frame::encoded_special_offset(BLOSC2_SPECIAL_UNINIT) | 0x00ff_ffff
            ),
            None
        );
        assert_eq!(frame::special_type_from_offset(0x8500_0000_0000_0001), None);
        assert_eq!(frame::special_type_from_offset(0x8000_0000_0000_0000), None);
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

        let frame = schunk.to_contiguous_frame();
        let header_size = i32::from_be_bytes(frame[11..15].try_into().unwrap()) as usize;
        let cbytes = i64::from_be_bytes(frame[39..47].try_into().unwrap()) as usize;
        let data_start = header_size;
        let data_end = data_start + cbytes;
        let offsets_header = ChunkHeader::read(&frame[data_end..]).unwrap();
        let offsets_end = data_end + offsets_header.cbytes as usize;
        let trailer = &frame[offsets_end..];

        let first_chunk_len = schunk.chunks[0].len();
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

        let mut frame = schunk.to_contiguous_frame();
        frame[71 + BLOSC2_MAX_FILTERS - 1] = BLOSC_FILTER_INT_TRUNC + 1;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("lazy-special-unsupported-filter.b2frame");
        std::fs::write(&path, &frame).unwrap();

        let lazy = Schunk::open_lazy_frame(&path).unwrap();
        assert!(lazy.compressed_chunk_bytes(0).is_ok());
        assert!(blosc2_schunk_get_lazychunk(&lazy, 0).0 > 0);
    }

    #[test]
    fn test_synthetic_special_zero_validates_cparams_and_sizes() {
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 4,
            blocksize: 100,
            filters: [0; BLOSC2_MAX_FILTERS],
            ..Default::default()
        };
        let chunk = synthetic_special_chunk_for_params(BLOSC2_SPECIAL_ZERO, 16, &cparams).unwrap();
        let header = ChunkHeader::read(&chunk).unwrap();
        assert_eq!(header.special_type(), BLOSC2_SPECIAL_ZERO);
        assert_eq!(header.typesize, 4);
        assert_eq!(header.nbytes, 16);
        assert_eq!(header.blocksize, 16);
        assert_eq!(header.cbytes as usize, BLOSC_EXTENDED_HEADER_LENGTH);

        assert!(synthetic_special_chunk_for_params(BLOSC2_SPECIAL_NAN, 18, &cparams).is_err());
        assert!(synthetic_special_chunk_for_params(
            BLOSC2_SPECIAL_ZERO,
            16,
            &CParams {
                typesize: 0,
                ..cparams.clone()
            },
        )
        .is_err());
        assert!(synthetic_special_chunk_for_params(
            BLOSC2_SPECIAL_ZERO,
            16,
            &CParams {
                blocksize: -1,
                ..cparams
            },
        )
        .is_err());
    }

    #[test]
    fn test_schunk_parallel_append_buffers_and_decompress_all() {
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 4,
            nthreads: 4,
            splitmode: BLOSC_FORWARD_COMPAT_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let dparams = DParams {
            nthreads: 4,
            ..Default::default()
        };
        let chunks: Vec<Vec<u8>> = (0..8)
            .map(|chunk| {
                (0..4096u32)
                    .flat_map(|i| (i + chunk * 4096).to_le_bytes())
                    .collect()
            })
            .collect();
        let refs: Vec<&[u8]> = chunks.iter().map(Vec::as_slice).collect();
        let expected: Vec<u8> = chunks.iter().flatten().copied().collect();

        let mut schunk = Schunk::new(cparams.clone(), dparams);
        assert_eq!(schunk.append_buffers(&refs).unwrap(), 0..8);
        assert_eq!(schunk.nchunks(), 8);
        assert_eq!(schunk.decompress_all().unwrap(), expected);

        let mut sequential = Schunk::new(
            CParams {
                nthreads: 1,
                ..cparams
            },
            DParams::default(),
        );
        for chunk in &chunks {
            sequential.append_buffer(chunk).unwrap();
        }
        assert_eq!(schunk.chunks, sequential.chunks);
    }

    #[test]
    fn test_schunk_mutation_and_slice_operations() {
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            splitmode: BLOSC_FORWARD_COMPAT_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let mut schunk = Schunk::new(cparams.clone(), DParams::default());

        assert_eq!(
            blosc2_schunk_get_cparams(&schunk).compcode,
            cparams.compcode
        );
        assert_eq!(
            blosc2_schunk_get_cparams(&schunk).typesize,
            cparams.typesize
        );
        assert_eq!(blosc2_schunk_get_dparams(&schunk).nthreads, 1);
        let cparams_clone = blosc2_schunk_get_cparams(&schunk);
        assert_eq!(cparams_clone.schunk, &schunk as *const Schunk as usize);
        assert_eq!(cparams_clone.nthreads, schunk.cparams.nthreads);
        let dparams_clone = blosc2_schunk_get_dparams(&schunk);
        assert_eq!(dparams_clone.schunk, &schunk as *const Schunk as usize);
        assert_eq!(dparams_clone.nthreads, schunk.dparams.nthreads);
        let (cparams_rc, cparams_c) = blosc2_schunk_get_cparams_c(&schunk);
        assert_eq!(cparams_rc, BLOSC2_ERROR_SUCCESS);
        assert_eq!(cparams_c.compcode, cparams.compcode);
        assert_eq!(cparams_c.typesize, cparams.typesize);
        assert_eq!(cparams_c.schunk, &schunk as *const Schunk as usize);
        assert_eq!(cparams_c.nthreads, schunk.cparams.nthreads);
        let (dparams_rc, dparams_c) = blosc2_schunk_get_dparams_c(&schunk);
        assert_eq!(dparams_rc, BLOSC2_ERROR_SUCCESS);
        assert_eq!(dparams_c.nthreads, 1);
        assert_eq!(dparams_c.schunk, &schunk as *const Schunk as usize);
        schunk.append_buffer(b"aaaa").unwrap();
        schunk.append_buffer(b"cccc").unwrap();
        schunk.insert_buffer(1, b"bbbb").unwrap();
        assert_eq!(schunk.decompress_all().unwrap(), b"aaaabbbbcccc");
        assert_eq!(schunk.nchunks(), 3);
        assert_eq!(schunk.nbytes, 12);

        let mut wrapped = Schunk::new(cparams.clone(), DParams::default());
        assert_eq!(blosc2_schunk_append_buffer(&mut wrapped, b"aaaa"), 1);
        assert_eq!(blosc2_schunk_append_buffer(&mut wrapped, b"cccc"), 2);
        assert_eq!(blosc2_schunk_append_buffer_c(&mut wrapped, b"ddddxx", 4), 3);
        assert_eq!(
            blosc2_schunk_append_buffer_c(&mut wrapped, b"bad", -1),
            i64::from(BLOSC2_ERROR_INVALID_PARAM)
        );
        assert_eq!(
            blosc2_schunk_append_buffer_c(&mut wrapped, b"bad", 4),
            i64::from(BLOSC2_ERROR_INVALID_PARAM)
        );
        assert_eq!(
            blosc2_schunk_insert_buffer_c(&mut wrapped, 1, b"bbbbxx", 4),
            4
        );
        assert_eq!(
            blosc2_schunk_insert_buffer_c(&mut wrapped, 1, b"bad", -1),
            i64::from(BLOSC2_ERROR_INVALID_PARAM)
        );
        assert_eq!(
            blosc2_schunk_insert_buffer_c(&mut wrapped, 1, b"bad", 4),
            i64::from(BLOSC2_ERROR_INVALID_PARAM)
        );
        assert_eq!(blosc2_schunk_delete_chunk(&mut wrapped, 3), 3);
        assert_eq!(
            blosc2_schunk_delete_chunk(&mut wrapped, 99),
            i64::from(BLOSC2_ERROR_INVALID_PARAM)
        );
        assert_eq!(wrapped.decompress_all().unwrap(), b"aaaabbbbcccc");
        let (chunk_rc, chunk, needs_free) = blosc2_schunk_get_chunk(&wrapped, 1);
        assert_eq!(
            chunk_rc,
            wrapped.compressed_chunk_bytes(1).unwrap().len() as i32
        );
        assert!(!needs_free);
        assert_eq!(
            chunk.unwrap().as_ref(),
            wrapped.compressed_chunk_bytes(1).unwrap()
        );
        let (chunk_ref_rc, chunk_ref, chunk_ref_needs_free) =
            blosc2_schunk_get_chunk_ref(&wrapped, 1);
        assert_eq!(
            chunk_ref_rc,
            wrapped.compressed_chunk_bytes(1).unwrap().len() as i32
        );
        assert!(!chunk_ref_needs_free);
        assert_eq!(
            chunk_ref.unwrap(),
            wrapped.compressed_chunk_bytes(1).unwrap()
        );
        assert_eq!(
            blosc2_schunk_get_chunk(&wrapped, wrapped.nchunks()).0,
            BLOSC2_ERROR_INVALID_PARAM
        );
        assert_eq!(
            blosc2_schunk_get_chunk(&wrapped, -1).0,
            BLOSC2_ERROR_INVALID_PARAM
        );
        let mut chunk_dest = vec![0u8; 4];
        assert_eq!(
            blosc2_schunk_decompress_chunk(&wrapped, 1, &mut chunk_dest),
            4
        );
        assert_eq!(chunk_dest, b"bbbb");
        chunk_dest.fill(0);
        assert_eq!(
            blosc2_schunk_decompress_chunk_c(&wrapped, 1, &mut chunk_dest, 4),
            4
        );
        assert_eq!(chunk_dest, b"bbbb");
        assert_eq!(
            blosc2_schunk_decompress_chunk_c(&wrapped, 1, &mut chunk_dest, 3),
            BLOSC2_ERROR_INVALID_PARAM
        );
        assert_eq!(
            blosc2_schunk_decompress_chunk_c(&wrapped, 1, &mut chunk_dest, -1),
            BLOSC2_ERROR_INVALID_PARAM
        );
        let mut short_dest = vec![0u8; 3];
        assert_eq!(
            blosc2_schunk_decompress_chunk(&wrapped, 1, &mut short_dest),
            BLOSC2_ERROR_INVALID_PARAM
        );
        assert_eq!(
            blosc2_schunk_decompress_chunk(&wrapped, wrapped.nchunks(), &mut chunk_dest),
            BLOSC2_ERROR_INVALID_PARAM
        );
        assert_eq!(
            blosc2_schunk_update_buffer_c(&mut wrapped, 1, b"BBBBxx", 4),
            3
        );
        assert_eq!(wrapped.decompress_all().unwrap(), b"aaaaBBBBcccc");
        assert_eq!(
            blosc2_schunk_update_buffer_c(&mut wrapped, 1, b"bad", -1),
            i64::from(BLOSC2_ERROR_INVALID_PARAM)
        );
        assert_eq!(
            blosc2_schunk_update_buffer_c(&mut wrapped, 1, b"bad", 4),
            i64::from(BLOSC2_ERROR_INVALID_PARAM)
        );
        assert!(blosc2_schunk_update_buffer(&mut wrapped, 10, b"bad") < 0);

        schunk.update_chunk(1, b"BBBB").unwrap();
        assert_eq!(schunk.decompress_all().unwrap(), b"aaaaBBBBcccc");

        let removed = schunk.delete_chunk_data(0).unwrap();
        assert_eq!(removed, b"aaaa");
        assert_eq!(schunk.decompress_all().unwrap(), b"BBBBcccc");
        assert_eq!(schunk.chunksize, 4);

        assert_eq!(schunk.get_slice(2, 4).unwrap(), b"BBcc");
        schunk.set_slice(2, b"xyzz").unwrap();
        assert_eq!(schunk.decompress_all().unwrap(), b"BBxyzzcc");
        assert!(schunk.get_slice(7, 2).is_err());
        assert!(schunk.set_slice(7, b"zz").is_err());

        let copied = schunk.copy_schunk();
        schunk.update_chunk(0, b"1111").unwrap();
        assert_eq!(copied.decompress_all().unwrap(), b"BBxyzzcc");
        assert_eq!(schunk.decompress_all().unwrap(), b"1111zzcc");
    }

    #[test]
    fn test_schunk_item_slice_wrappers_are_typesize_based() {
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 4,
            blocksize: 16,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let mut schunk = Schunk::new(cparams.clone(), DParams::default());
        let data: Vec<u8> = (0..6u32).flat_map(u32::to_le_bytes).collect();
        schunk.append_buffer(&data[..12]).unwrap();
        schunk.append_buffer(&data[12..]).unwrap();

        assert_eq!(
            schunk.get_slice_items(1, 3).unwrap(),
            [1u32.to_le_bytes(), 2u32.to_le_bytes()].concat()
        );
        let mut slice_dest = vec![0u8; 8];
        assert_eq!(
            blosc2_schunk_get_slice_buffer(&schunk, 1, 3, &mut slice_dest),
            BLOSC2_ERROR_SUCCESS
        );
        assert_eq!(
            blosc2_schunk_get_slice_buffer_c(&schunk, 1, 3, &mut slice_dest),
            BLOSC2_ERROR_SUCCESS
        );
        let mut wide_slice_dest = vec![0xff; 12];
        assert_eq!(
            blosc2_schunk_get_slice_buffer_size_c(&schunk, 1, 3, &mut wide_slice_dest, 12),
            BLOSC2_ERROR_SUCCESS
        );
        assert_eq!(
            &wide_slice_dest[..8],
            [1u32.to_le_bytes(), 2u32.to_le_bytes()].concat().as_slice()
        );
        assert_eq!(&wide_slice_dest[8..], &[0, 0, 0, 0]);
        assert_eq!(
            blosc2_schunk_get_slice_buffer_size_c(&schunk, 1, 3, &mut wide_slice_dest, 7),
            BLOSC2_ERROR_WRITE_BUFFER
        );
        assert_eq!(
            blosc2_schunk_get_slice_buffer_c(&schunk, -1, 3, &mut slice_dest),
            BLOSC2_ERROR_INVALID_PARAM
        );
        assert_eq!(
            blosc2_schunk_get_slice_nchunks_c(&schunk, -1, 3),
            (i64::from(BLOSC2_ERROR_INVALID_PARAM), None)
        );
        assert_eq!(
            slice_dest,
            [1u32.to_le_bytes(), 2u32.to_le_bytes()].concat()
        );
        let mut short_dest = vec![0u8; 7];
        assert!(blosc2_schunk_get_slice_buffer(&schunk, 1, 3, &mut short_dest) < 0);
        assert_eq!(
            blosc2_schunk_get_slice_buffer(&schunk, 3, 2, &mut slice_dest),
            BLOSC2_ERROR_INVALID_PARAM
        );
        assert_eq!(
            blosc2_schunk_get_slice_buffer(&schunk, 0, 7, &mut slice_dest),
            BLOSC2_ERROR_FAILURE
        );
        schunk
            .set_slice_items(2, 4, &[20u32.to_le_bytes(), 21u32.to_le_bytes()].concat())
            .unwrap();
        assert_eq!(
            blosc2_schunk_set_slice_buffer(&mut schunk, 0, 1, &[100u32.to_le_bytes()].concat()),
            BLOSC2_ERROR_SUCCESS
        );
        assert_eq!(
            blosc2_schunk_set_slice_buffer_c(&mut schunk, -1, 1, &[100u32.to_le_bytes()].concat()),
            BLOSC2_ERROR_INVALID_PARAM
        );
        assert_eq!(
            blosc2_schunk_set_slice_buffer_size_c(
                &mut schunk,
                1,
                2,
                &[101u32.to_le_bytes().as_slice(), b"tail"].concat(),
                4
            ),
            BLOSC2_ERROR_SUCCESS
        );
        assert_eq!(
            blosc2_schunk_set_slice_buffer(
                &mut schunk,
                2,
                3,
                &[102u32.to_le_bytes().as_slice(), b"ignored"].concat()
            ),
            BLOSC2_ERROR_SUCCESS
        );
        assert_eq!(
            blosc2_schunk_set_slice_buffer_size_c(
                &mut schunk,
                3,
                4,
                &[103u32.to_le_bytes().as_slice(), b"available-tail"].concat(),
                8
            ),
            BLOSC2_ERROR_SUCCESS
        );
        let expected: Vec<u8> = [100u32, 101, 102, 103, 4, 5]
            .into_iter()
            .flat_map(u32::to_le_bytes)
            .collect();
        assert_eq!(schunk.decompress_all().unwrap(), expected);
        assert_eq!(
            blosc2_schunk_set_slice_buffer(&mut schunk, 0, 2, &[1, 2]),
            BLOSC2_ERROR_INVALID_PARAM
        );
        assert_eq!(
            blosc2_schunk_set_slice_buffer(&mut schunk, 3, 2, &[]),
            BLOSC2_ERROR_INVALID_PARAM
        );
        assert_eq!(
            blosc2_schunk_set_slice_buffer(&mut schunk, 0, 7, &vec![0; 28]),
            BLOSC2_ERROR_FAILURE
        );
        assert!(schunk.set_slice_items(0, 2, &[1, 2]).is_err());
        assert!(schunk
            .set_slice_items(0, 1, &[1u32.to_le_bytes().as_slice(), b"tail"].concat())
            .is_err());
        assert!(schunk.get_slice_items(3, 2).is_err());
    }

    #[test]
    fn test_schunk_copy_with_params_recompresses_and_preserves_metalayers() {
        let src_cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            blocksize: 16,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_NOFILTER],
            ..Default::default()
        };
        let mut schunk = Schunk::new(src_cparams.clone(), DParams::default());
        let first: Vec<u8> = (0..64u8).collect();
        let second: Vec<u8> = (64..128u8).collect();
        schunk.append_buffer(&first).unwrap();
        schunk.append_buffer(&second).unwrap();
        schunk.add_metalayer("fixed", b"meta").unwrap();
        schunk.add_vlmetalayer("variable", b"payload").unwrap();

        let zstd_first = compress::compress_chunk(
            &first,
            &CParams {
                compcode: BLOSC_ZSTD,
                clevel: 7,
                typesize: 1,
                blocksize: 16,
                splitmode: BLOSC_NEVER_SPLIT,
                filters: [0, 0, 0, 0, 0, BLOSC_NOFILTER],
                ..Default::default()
            },
        )
        .unwrap();
        schunk.replace_compressed_chunk(0, &zstd_first).unwrap();

        let raw_copied = schunk
            .copy_schunk_with_params(src_cparams.clone(), DParams::default())
            .unwrap();
        assert_eq!(raw_copied.get_cparams().compcode, BLOSC_LZ4);
        assert_eq!(raw_copied.get_dparams().nthreads, 1);
        assert_eq!(
            raw_copied.compressed_chunk_bytes(0).unwrap(),
            zstd_first.as_slice()
        );
        assert_eq!(
            raw_copied.decompress_all().unwrap(),
            schunk.decompress_all().unwrap()
        );

        let dst_cparams = CParams {
            compcode: BLOSC_BLOSCLZ,
            clevel: 9,
            typesize: 1,
            blocksize: 32,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_NOFILTER],
            ..Default::default()
        };
        let copied = schunk
            .copy_schunk_with_params(dst_cparams, DParams::default())
            .unwrap();

        assert_eq!(
            copied.decompress_all().unwrap(),
            schunk.decompress_all().unwrap()
        );
        assert_eq!(copied.metalayer("fixed"), Some(&b"meta"[..]));
        assert_eq!(copied.vlmetalayer("variable"), Some(&b"payload"[..]));
        let copied_header = ChunkHeader::read(copied.compressed_chunk_bytes(0).unwrap()).unwrap();
        assert_eq!(copied_header.compcode(), BLOSC_BLOSCLZ);
        assert_eq!(copied_header.blocksize, 32);

        let mut changed = copied.clone();
        changed.update_chunk(0, &[7u8; 64]).unwrap();
        assert_eq!(schunk.decompress_chunk(0).unwrap(), first);
    }

    #[test]
    fn test_schunk_copy_with_params_zero_blocksize_uses_source_blocksize() {
        let src_cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            blocksize: 32,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_NOFILTER],
            ..Default::default()
        };
        let mut schunk = Schunk::new(src_cparams.clone(), DParams::default());
        schunk
            .append_buffer(&(0..96u8).collect::<Vec<_>>())
            .unwrap();
        let original_chunk = schunk.compressed_chunk_bytes(0).unwrap().to_vec();

        let dst_cparams = CParams {
            blocksize: 0,
            ..src_cparams
        };
        let copied = schunk
            .copy_schunk_with_params(dst_cparams, DParams::default())
            .unwrap();

        assert_eq!(copied.get_cparams().blocksize, 32);
        assert_eq!(copied.compressed_chunk_bytes(0).unwrap(), original_chunk);
        assert_eq!(
            copied.decompress_all().unwrap(),
            schunk.decompress_all().unwrap()
        );
    }

    #[test]
    fn test_schunk_copy_raw_copy_ignores_destination_prefilter() {
        let _lock = lock_recovering(&LAST_NCHUNK_LOCK);
        let src_cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            blocksize: 32,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_NOFILTER],
            ..Default::default()
        };
        let mut schunk = Schunk::new(src_cparams.clone(), DParams::default());
        schunk
            .append_buffer(&(0..96u8).collect::<Vec<_>>())
            .unwrap();
        let original_chunk = schunk.compressed_chunk_bytes(0).unwrap().to_vec();

        let dst_cparams = CParams {
            prefilter: Some(record_prefilter_nchunk),
            ..src_cparams
        };
        LAST_PREFILTER_NCHUNK.store(-99, AtomicOrdering::SeqCst);
        let copied = schunk
            .copy_schunk_with_params(dst_cparams, DParams::default())
            .unwrap();

        assert_eq!(copied.compressed_chunk_bytes(0).unwrap(), original_chunk);
        assert_eq!(LAST_PREFILTER_NCHUNK.load(AtomicOrdering::SeqCst), -99);
        assert_eq!(
            copied.decompress_all().unwrap(),
            schunk.decompress_all().unwrap()
        );
    }

    #[test]
    fn test_schunk_c_name_frame_io_aliases() {
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            splitmode: BLOSC_FORWARD_COMPAT_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let mut schunk = Schunk::new(cparams.clone(), DParams::default());
        schunk.append_buffer(b"chunk-zero").unwrap();
        schunk.append_buffer(b"chunk-one").unwrap();
        let (new_rc, new_schunk) = blosc2_schunk_new_c(None, None);
        assert_eq!(new_rc, BLOSC2_ERROR_SUCCESS);
        assert_eq!(new_schunk.unwrap().nchunks(), 0);
        assert_eq!(blosc2_schunk_free_c(None), BLOSC2_ERROR_SUCCESS);

        let (frame_len, frame, needs_free) = blosc2_schunk_to_buffer(&schunk);
        let frame = frame.unwrap();
        assert_eq!(frame_len, frame.len() as i64);
        assert!(needs_free);
        let restored = blosc2_schunk_from_buffer(&frame, frame_len, true).unwrap();
        let (from_buffer_rc, from_buffer_c) = blosc2_schunk_from_buffer_c(&frame, frame_len, true);
        assert_eq!(from_buffer_rc, BLOSC2_ERROR_SUCCESS);
        assert_eq!(
            from_buffer_c.unwrap().decompress_all().unwrap(),
            b"chunk-zerochunk-one"
        );
        assert_eq!(
            blosc2_schunk_from_buffer_c(&frame, -1, true).0,
            BLOSC2_ERROR_INVALID_PARAM
        );
        assert_eq!(restored.decompress_all().unwrap(), b"chunk-zerochunk-one");
        assert_eq!(
            blosc2_schunk_from_buffer_c(&frame, frame_len, false).0,
            BLOSC2_ERROR_INVALID_PARAM
        );
        assert_eq!(
            blosc2_schunk_from_buffer_owned(frame.clone().into_owned(), frame_len, false)
                .unwrap()
                .decompress_all()
                .unwrap(),
            b"chunk-zerochunk-one"
        );
        let mut frame_with_trailing = frame.clone().into_owned();
        frame_with_trailing.extend_from_slice(b"trailing");
        assert!(blosc2_schunk_from_buffer(&frame_with_trailing, frame_len, true).is_ok());
        assert!(blosc2_schunk_from_buffer(
            &frame_with_trailing,
            frame_with_trailing.len() as i64,
            true
        )
        .is_err());
        assert!(
            blosc2_schunk_from_buffer_c(
                &frame_with_trailing,
                frame_with_trailing.len() as i64,
                true
            )
            .0 < 0
        );

        let copied = blosc2_schunk_copy(&restored, None, None).unwrap();
        assert_eq!(
            copied.decompress_all().unwrap(),
            restored.decompress_all().unwrap()
        );
        let (copy_rc, copy_c) = blosc2_schunk_copy_c(&restored, None, None);
        assert_eq!(copy_rc, BLOSC2_ERROR_SUCCESS);
        assert_eq!(
            copy_c.unwrap().decompress_all().unwrap(),
            restored.decompress_all().unwrap()
        );

        let (offset_rc, offsets) = blosc2_frame_get_offsets(&restored);
        assert_eq!(offset_rc, BLOSC2_ERROR_SUCCESS);
        assert_eq!(offsets.unwrap().len(), restored.nchunks() as usize);

        let (nchunks, chunks) = blosc2_get_slice_nchunks(&restored, &[1], &[11]);
        assert_eq!(nchunks, chunks.as_ref().unwrap().len() as i64);
        assert_eq!(chunks.unwrap(), vec![0, 1]);

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("frame.b2frame");
        let frame_len = blosc2_schunk_to_file(&restored, path.to_str().unwrap());
        assert_eq!(frame_len, frame.len() as i64);
        assert_eq!(
            blosc2_schunk_to_file(
                &restored,
                dir.path().join("missing/frame.b2frame").to_str().unwrap()
            ),
            i64::from(BLOSC2_ERROR_FILE_OPEN)
        );
        let opened = blosc2_schunk_open(path.to_str().unwrap()).unwrap();
        assert_eq!(
            opened.decompress_all().unwrap(),
            restored.decompress_all().unwrap()
        );
        assert_eq!(
            blosc2_schunk_open_c(path.to_str().unwrap()).0,
            BLOSC2_ERROR_SUCCESS
        );

        let offset = blosc2_schunk_append_file(&restored, &path);
        assert_eq!(offset, frame_len);
        assert_eq!(
            blosc2_schunk_append_file(&restored, dir.path().join("missing/frame.b2frame")),
            i64::from(BLOSC2_ERROR_FILE_OPEN)
        );
        assert!(blosc2_schunk_open_offset(&path, -1).is_err());
        let opened_negative_offset = blosc2_schunk_open_offset_c(&path, -1);
        assert_ne!(opened_negative_offset.0, BLOSC2_ERROR_SUCCESS);
        assert!(opened_negative_offset.1.is_none());
        let opened_offset = blosc2_schunk_open_offset(&path, offset).unwrap();
        assert_eq!(
            blosc2_schunk_open_offset_c(&path, offset).0,
            BLOSC2_ERROR_SUCCESS
        );
        assert_eq!(
            opened_offset.decompress_all().unwrap(),
            restored.decompress_all().unwrap()
        );
        let lazy = blosc2_schunk_open_lazy(&path).unwrap();
        assert_eq!(blosc2_schunk_open_lazy_c(&path).0, BLOSC2_ERROR_SUCCESS);
        let (lazy_cbytes, lazy_chunk) = blosc2_schunk_get_lazychunk(&lazy, 0);
        assert!(lazy_cbytes > 0);
        assert!(lazy_chunk.unwrap().len() >= BLOSC_EXTENDED_HEADER_LENGTH);
        assert!(blosc2_schunk_open_lazy_offset(&path, -1).is_err());
        let opened_negative_lazy_offset = blosc2_schunk_open_lazy_offset_c(&path, -1);
        assert_ne!(opened_negative_lazy_offset.0, BLOSC2_ERROR_SUCCESS);
        assert!(opened_negative_lazy_offset.1.is_none());
        let lazy_offset = blosc2_schunk_open_lazy_offset(&path, offset).unwrap();
        assert_eq!(
            blosc2_schunk_open_lazy_offset_c(&path, offset).0,
            BLOSC2_ERROR_SUCCESS
        );
        assert_eq!(
            lazy_offset.decompress_chunk(0).unwrap(),
            b"chunk-zero".to_vec()
        );
        let lazy_missing = blosc2_schunk_open_lazy(&path).unwrap();
        std::fs::remove_file(&path).unwrap();
        assert_eq!(
            blosc2_schunk_get_lazychunk(&lazy_missing, 0).0,
            BLOSC2_ERROR_FILE_OPEN
        );
        assert_eq!(
            blosc2_schunk_get_lazychunk_c(&lazy_missing, 0).0,
            BLOSC2_ERROR_FILE_OPEN
        );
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
        let eager_chunk = schunk.compressed_chunk_bytes(0).unwrap().to_vec();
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
    fn test_schunk_copy_with_params_preserves_vlblocks() {
        let src_cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_NOFILTER],
            ..Default::default()
        };
        let mut schunk = Schunk::new(src_cparams, DParams::default());
        schunk
            .append_vlblocks(&[b"alpha".as_slice(), b"bravo-bravo".as_slice()])
            .unwrap();
        schunk.add_metalayer("kind", b"vl").unwrap();
        schunk.add_vlmetalayer("owner", b"rust").unwrap();

        let copied = schunk
            .copy_schunk_with_params(
                CParams {
                    compcode: BLOSC_ZSTD,
                    clevel: 7,
                    typesize: 1,
                    splitmode: BLOSC_NEVER_SPLIT,
                    filters: [0, 0, 0, 0, 0, BLOSC_NOFILTER],
                    ..Default::default()
                },
                DParams::default(),
            )
            .unwrap();

        assert_eq!(copied.metalayer("kind"), Some(&b"vl"[..]));
        assert_eq!(copied.vlmetalayer("owner"), Some(&b"rust"[..]));
        assert_eq!(copied.decompress_vlblock(0, 0).unwrap(), b"alpha");
        assert_eq!(copied.decompress_vlblock(0, 1).unwrap(), b"bravo-bravo");
        assert_eq!(
            copied.decompress_all().unwrap(),
            schunk.decompress_all().unwrap()
        );
        assert!(ChunkHeader::read(copied.compressed_chunk_bytes(0).unwrap())
            .unwrap()
            .vl_blocks());
    }

    #[test]
    fn test_schunk_set_slice_updates_aligned_blocks_without_touching_others() {
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 4,
            blocksize: 128,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let mut schunk = Schunk::new(cparams.clone(), DParams::default());
        let data: Vec<u8> = (0..512u32).flat_map(|i| i.to_le_bytes()).collect();
        schunk.append_buffer(&data).unwrap();

        let replacement = vec![0x5au8; 128];
        schunk.set_slice(128, &replacement).unwrap();

        let mut expected = data;
        expected[128..256].copy_from_slice(&replacement);
        assert_eq!(schunk.decompress_all().unwrap(), expected);
    }

    #[test]
    fn test_schunk_set_slice_aligned_update_ignores_untouched_block_payloads() {
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 4,
            blocksize: 128,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let mut schunk = Schunk::new(cparams.clone(), DParams::default());
        let data: Vec<u8> = (0..512u32).flat_map(|i| i.to_le_bytes()).collect();
        schunk.append_buffer(&data).unwrap();

        let header = ChunkHeader::read(&schunk.chunks[0]).unwrap();
        let block2_bstart_pos = header.header_len() + 2 * 4;
        let block2_start = i32::from_le_bytes(
            schunk.chunks[0][block2_bstart_pos..block2_bstart_pos + 4]
                .try_into()
                .unwrap(),
        ) as usize;
        schunk.chunks[0][block2_start..block2_start + 4].copy_from_slice(&i32::MAX.to_le_bytes());
        assert!(schunk.decompress_all().is_err());

        let replacement = vec![0xa5u8; 128];
        schunk.set_slice(0, &replacement).unwrap();
        assert_eq!(
            compress::get_items(&schunk.chunks[0], 0, 128 / 4).unwrap(),
            replacement
        );
        assert!(schunk.decompress_all().is_err());
    }

    #[test]
    fn test_schunk_set_slice_unaligned_update_ignores_untouched_block_payloads() {
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 4,
            blocksize: 128,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let mut schunk = Schunk::new(cparams, DParams::default());
        let data: Vec<u8> = (0..512u32).flat_map(|i| i.to_le_bytes()).collect();
        schunk.append_buffer(&data).unwrap();

        let header = ChunkHeader::read(&schunk.chunks[0]).unwrap();
        let block2_bstart_pos = header.header_len() + 2 * 4;
        let block2_start = i32::from_le_bytes(
            schunk.chunks[0][block2_bstart_pos..block2_bstart_pos + 4]
                .try_into()
                .unwrap(),
        ) as usize;
        schunk.chunks[0][block2_start..block2_start + 4].copy_from_slice(&i32::MAX.to_le_bytes());
        assert!(schunk.decompress_all().is_err());

        let replacement = vec![0x3cu8; 32];
        schunk.set_slice(16, &replacement).unwrap();
        assert_eq!(
            compress::get_items(&schunk.chunks[0], 4, 8).unwrap(),
            replacement
        );
        assert!(schunk.decompress_all().is_err());
    }

    fn xor_filter(meta: u8, _typesize: usize, _block_offset: usize, src: &[u8], dest: &mut [u8]) {
        for (out, inp) in dest.iter_mut().zip(src) {
            *out = *inp ^ meta;
        }
    }

    fn sequence_frame_codec_compress(_clevel: u8, meta: u8, src: &[u8], dest: &mut [u8]) -> i32 {
        if src.len() < 2 || dest.len() < 3 {
            return 0;
        }
        dest[0] = src[0];
        dest[1] = src[1].wrapping_sub(src[0]);
        dest[2] = meta;
        3
    }

    fn sequence_frame_codec_decompress(meta: u8, src: &[u8], dest: &mut [u8]) -> i32 {
        if src.len() != 3 || src[2] != meta {
            return -1;
        }
        for (idx, byte) in dest.iter_mut().enumerate() {
            *byte = src[0].wrapping_add(src[1].wrapping_mul(idx as u8));
        }
        dest.len() as i32
    }

    #[test]
    fn test_user_defined_filter_frame_roundtrip_and_metadata() {
        const FILTER_ID: u8 = 201;
        crate::filters::register_filter(FILTER_ID, xor_filter, xor_filter).unwrap();

        let data: Vec<u8> = (0..4096u32).flat_map(|i| i.to_le_bytes()).collect();
        let mut filters = [0; BLOSC2_MAX_FILTERS];
        let mut filters_meta = [0; BLOSC2_MAX_FILTERS];
        filters[BLOSC2_MAX_FILTERS - 1] = FILTER_ID;
        filters_meta[BLOSC2_MAX_FILTERS - 1] = 0x5a;

        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 4,
            blocksize: 1024,
            splitmode: BLOSC_NEVER_SPLIT,
            filters,
            filters_meta,
            ..Default::default()
        };
        let mut schunk = Schunk::new(cparams, DParams::default());
        schunk.append_buffer(&data).unwrap();

        let frame = schunk.to_contiguous_frame();
        let restored = Schunk::from_contiguous_frame(&frame).unwrap();
        assert_eq!(restored.cparams.filters, filters);
        assert_eq!(restored.cparams.filters_meta, filters_meta);
        assert_eq!(restored.decompress_all().unwrap(), data);
    }

    #[test]
    fn test_plugin_codec_frame_roundtrip_and_metadata() {
        const CODEC_ID: u8 = 204;
        codecs::register_codec(
            CODEC_ID,
            sequence_frame_codec_compress,
            sequence_frame_codec_decompress,
        )
        .unwrap();

        let data: Vec<u8> = (0..200u8).collect();
        let cparams = CParams {
            compcode: CODEC_ID,
            compcode_meta: 19,
            clevel: 5,
            typesize: 1,
            blocksize: 200,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0; BLOSC2_MAX_FILTERS],
            ..Default::default()
        };
        let mut schunk = Schunk::new(cparams, DParams::default());
        schunk.append_buffer(&data).unwrap();

        let frame = schunk.to_contiguous_frame();
        assert_eq!(frame[27] & 0x0f, BLOSC_UDCODEC_FORMAT);
        assert_eq!(frame[77], CODEC_ID);
        assert_eq!(frame[78], 19);

        let restored = Schunk::from_contiguous_frame(&frame).unwrap();
        assert_eq!(restored.cparams.compcode, CODEC_ID);
        assert_eq!(restored.cparams.compcode_meta, 19);
        assert_eq!(restored.decompress_all().unwrap(), data);
    }

    #[test]
    fn test_frame_stores_builtin_codec_metadata_byte() {
        let cparams = CParams {
            compcode: BLOSC_LZ4HC,
            compcode_meta: 7,
            clevel: 5,
            typesize: 1,
            filters: [0; BLOSC2_MAX_FILTERS],
            ..Default::default()
        };
        let mut schunk = Schunk::new(cparams, DParams::default());
        schunk
            .append_buffer(b"builtin codec frame metadata")
            .unwrap();

        let frame = schunk.to_contiguous_frame();
        assert_eq!(frame[27] & 0x0f, BLOSC_LZ4HC);
        assert_eq!(frame[77], BLOSC_LZ4HC);
        assert_eq!(frame[78], 7);
        let restored = Schunk::from_contiguous_frame(&frame).unwrap();
        assert_eq!(restored.cparams.compcode, BLOSC_LZ4HC);
        assert_eq!(
            restored.decompress_all().unwrap(),
            b"builtin codec frame metadata"
        );
    }

    #[test]
    fn test_unregistered_frame_udcodec_allowed_until_codec_needed() {
        let data = b"frame memcpy payload".repeat(32);
        let mut memcpy_schunk = Schunk::new(
            CParams {
                compcode: BLOSC_LZ4,
                clevel: 0,
                typesize: 1,
                filters: [0; BLOSC2_MAX_FILTERS],
                ..Default::default()
            },
            DParams::default(),
        );
        memcpy_schunk.append_buffer(&data).unwrap();
        let mut memcpy_frame = memcpy_schunk.to_contiguous_frame();
        let header_size = i32::from_be_bytes(memcpy_frame[11..15].try_into().unwrap()) as usize;
        memcpy_frame[27] = (memcpy_frame[27] & 0xf0) | BLOSC_UDCODEC_FORMAT;
        memcpy_frame[77] = 160;
        memcpy_frame[85] |= 0x01;
        memcpy_frame[71 + BLOSC2_MAX_FILTERS - 1] = 99;
        memcpy_frame[header_size + BLOSC2_CHUNK_FILTER_CODES + 5] = 99;
        assert_eq!(
            Schunk::from_contiguous_frame(&memcpy_frame)
                .unwrap()
                .decompress_all()
                .unwrap(),
            data
        );

        let mut special_schunk = Schunk::new(
            CParams {
                compcode: BLOSC_LZ4,
                clevel: 5,
                typesize: 1,
                filters: [0; BLOSC2_MAX_FILTERS],
                ..Default::default()
            },
            DParams::default(),
        );
        special_schunk.append_buffer(&[0u8; 128]).unwrap();
        let mut special_frame = special_schunk.to_contiguous_frame();
        special_frame[27] = (special_frame[27] & 0xf0) | BLOSC_UDCODEC_FORMAT;
        special_frame[77] = 160;
        special_frame[85] |= 0x01;
        special_frame[71 + BLOSC2_MAX_FILTERS - 1] = 99;
        assert_eq!(
            Schunk::from_contiguous_frame(&special_frame)
                .unwrap()
                .decompress_all()
                .unwrap(),
            vec![0u8; 128]
        );

        let mut regular_schunk = Schunk::new(
            CParams {
                compcode: BLOSC_LZ4,
                clevel: 5,
                typesize: 1,
                filters: [0; BLOSC2_MAX_FILTERS],
                ..Default::default()
            },
            DParams::default(),
        );
        regular_schunk.append_buffer(&data).unwrap();
        let mut regular_frame = regular_schunk.to_contiguous_frame();
        let header_size = i32::from_be_bytes(regular_frame[11..15].try_into().unwrap()) as usize;
        regular_frame[27] = (regular_frame[27] & 0xf0) | BLOSC_UDCODEC_FORMAT;
        regular_frame[77] = 160;
        regular_frame[header_size + BLOSC2_CHUNK_FLAGS] =
            (regular_frame[header_size + BLOSC2_CHUNK_FLAGS] & !0xe0) | (BLOSC_UDCODEC_FORMAT << 5);
        regular_frame[header_size + BLOSC2_CHUNK_UDCOMPCODE] = 160;
        assert!(Schunk::from_contiguous_frame(&regular_frame).is_err());

        let mut bad_regular_filter = regular_schunk.to_contiguous_frame();
        let header_size =
            i32::from_be_bytes(bad_regular_filter[11..15].try_into().unwrap()) as usize;
        bad_regular_filter[71 + BLOSC2_MAX_FILTERS - 1] = 99;
        bad_regular_filter[header_size + BLOSC2_CHUNK_FILTER_CODES + 5] = 99;
        assert!(Schunk::from_contiguous_frame(&bad_regular_filter).is_err());
    }

    #[test]
    fn test_schunk_reorder_and_offset_queries() {
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            splitmode: BLOSC_FORWARD_COMPAT_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let mut schunk = Schunk::new(cparams, DParams::default());
        schunk.append_buffer(b"aaaa").unwrap();
        schunk.append_buffer(b"bbbbbb").unwrap();
        schunk.append_buffer(b"cc").unwrap();

        let offsets = schunk.chunk_offsets();
        assert_eq!(offsets.len(), 3);
        assert_eq!(offsets[0], 0);
        assert_eq!(offsets[1], schunk.chunks[0].len() as u64);
        assert_eq!(
            offsets[2],
            (schunk.chunks[0].len() + schunk.chunks[1].len()) as u64
        );
        assert_eq!(
            schunk.frame_get_offsets().unwrap(),
            offsets
                .iter()
                .map(|&offset| offset as i64)
                .collect::<Vec<_>>()
        );
        assert_eq!(
            blosc2_schunk_get_slice_nchunks(&schunk, 2, 8),
            (i64::from(BLOSC2_ERROR_INVALID_PARAM), None)
        );
        assert_eq!(
            blosc2_schunk_get_slice_nchunks(&schunk, 4, 4),
            (i64::from(BLOSC2_ERROR_INVALID_PARAM), None)
        );
        assert_eq!(
            blosc2_schunk_get_slice_nchunks(&schunk, 3, 3),
            (i64::from(BLOSC2_ERROR_INVALID_PARAM), None)
        );
        assert!(blosc2_schunk_get_slice_nchunks(&schunk, 8, 2).0 < 0);
        let empty = Schunk::new(CParams::default(), DParams::default());
        assert_eq!(blosc2_schunk_get_slice_nchunks(&empty, 10, 20), (0, None));
        assert_eq!(blosc2_schunk_get_slice_nchunks_c(&empty, 10, 20), (0, None));
        assert_eq!(blosc2_get_slice_nchunks(&empty, &[10], &[20]), (0, None));
        assert_eq!(
            blosc2_schunk_frame_get_offsets(&schunk),
            (BLOSC2_ERROR_FAILURE, None)
        );
        let opened_empty = Schunk::from_contiguous_frame(
            &Schunk::new(CParams::default(), DParams::default()).to_contiguous_frame(),
        )
        .unwrap();
        let (empty_code, empty_offsets) = blosc2_frame_get_offsets(&opened_empty);
        assert_eq!(empty_code, BLOSC2_ERROR_SUCCESS);
        assert_eq!(empty_offsets, Some(Vec::new()));
        assert_eq!(
            blosc2_schunk_frame_len(&schunk),
            schunk.cbytes + schunk.nchunks() * std::mem::size_of::<i64>() as i64
        );
        let mut typed = Schunk::new(
            CParams {
                typesize: 4,
                ..Default::default()
            },
            DParams::default(),
        );
        typed.append_buffer(&[1u8; 16]).unwrap();
        typed.append_buffer(&[2u8; 16]).unwrap();
        assert_eq!(
            blosc2_schunk_get_slice_nchunks(&typed, 4, 5),
            (1, Some(vec![1]))
        );
        assert_eq!(
            blosc2_schunk_get_slice_nchunks_c(&typed, 7, 10),
            (2, Some(vec![1, 2]))
        );
        assert_eq!(
            blosc2_get_slice_nchunks(&typed, &[4], &[5]),
            (1, Some(vec![1]))
        );
        assert_eq!(
            blosc2_get_slice_nchunks(&typed, &[7], &[10]),
            (2, Some(vec![1, 2]))
        );
        let (code, offsets) = blosc2_frame_get_offsets(&typed);
        assert_ne!(code, BLOSC2_ERROR_SUCCESS);
        assert!(offsets.is_none());

        assert_eq!(schunk.chunk_range_for_byte_slice(2, 6).unwrap(), 0..2);
        assert_eq!(schunk.get_slice_nchunks(2, 8).unwrap(), vec![0, 1]);
        assert_eq!(schunk.chunk_range_for_byte_slice(4, 6).unwrap(), 1..2);
        assert_eq!(schunk.get_slice_nchunks(4, 10).unwrap(), vec![1]);
        assert_eq!(schunk.chunk_range_for_byte_slice(12, 0).unwrap(), 3..3);
        assert_eq!(schunk.get_slice_nchunks(12, 12).unwrap(), Vec::<i64>::new());
        assert!(schunk.chunk_range_for_byte_slice(12, 1).is_err());
        assert!(schunk.get_slice_nchunks(0, 13).is_err());
        assert!(schunk.get_slice_nchunks(8, 2).is_err());

        schunk.reorder_chunks(&[2, 0, 1]).unwrap();
        assert_eq!(schunk.decompress_all().unwrap(), b"ccaaaabbbbbb");
        assert_eq!(schunk.chunksize, 0);

        assert_eq!(
            blosc2_schunk_reorder_offsets(&mut schunk, &[1, 2, 0]),
            BLOSC2_ERROR_SUCCESS
        );
        assert_eq!(schunk.decompress_all().unwrap(), b"aaaabbbbbbcc");
        assert_eq!(
            blosc2_schunk_reorder_offsets(&mut schunk, &[0, 0, 1]),
            BLOSC2_ERROR_DATA
        );
        assert_eq!(schunk.decompress_all().unwrap(), b"aaaabbbbbbcc");
        assert_eq!(
            blosc2_schunk_reorder_offsets(&mut schunk, &[0, 1]),
            BLOSC2_ERROR_DATA
        );
        assert!(schunk.reorder_chunks(&[0, 0, 1]).is_err());
        assert!(schunk.reorder_chunks(&[0, 1]).is_err());
        assert_eq!(schunk.decompress_all().unwrap(), b"aaaabbbbbbcc");
    }

    #[test]
    fn test_frame_get_offsets_with_special_chunks() {
        let mut schunk = Schunk::new(CParams::default(), DParams::default());
        schunk.append_buffer(&[1; 64]).unwrap();
        schunk.append_buffer(&[0; 64]).unwrap();
        let special = frame::encoded_special_offset(BLOSC2_SPECIAL_ZERO) as i64;
        assert!(special < 0);
        assert_eq!(schunk.frame_get_offsets().unwrap(), [0, special]);
        let opened = Schunk::from_owned_contiguous_frame(schunk.to_contiguous_frame()).unwrap();
        let expected = (BLOSC2_ERROR_SUCCESS, Some(vec![0, special]));
        assert_eq!(blosc2_frame_get_offsets(&opened), expected);
        assert_eq!(blosc2_schunk_frame_get_offsets(&opened), expected);
    }

    #[test]
    fn test_attached_sparse_frame_get_offsets_after_fill() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("fill.b2frame");
        let cparams = CParams {
            typesize: 1,
            ..Default::default()
        };
        Schunk::new(cparams, DParams::default())
            .write_sparse_frame_dir(&path)
            .unwrap();
        let mut opened = Schunk::open_sparse_frame(&path).unwrap();
        opened.fill_repeatval(256, &[7], 64).unwrap();
        assert_eq!(opened.frame_get_offsets().unwrap(), [0, 1, 2, 3]);
        opened.delete_chunk(1).unwrap();
        assert_eq!(opened.frame_get_offsets().unwrap(), [0, 2, 3]);
        let reopened = Schunk::open_sparse_frame(&path).unwrap();
        assert_eq!(reopened.frame_get_offsets().unwrap(), [0, 2, 3]);
    }

    #[test]
    fn test_attached_contiguous_frame_get_offsets_after_mutation() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("offsets-after-mutation.b2frame");
        let mut schunk = Schunk::new(CParams::default(), DParams::default());
        schunk.append_buffer(b"aaaa").unwrap();
        schunk.append_buffer(b"bbbb").unwrap();
        schunk.write_contiguous_frame_path(&path).unwrap();

        let mut opened = Schunk::open(path.to_str().unwrap()).unwrap();
        assert!(opened.frame_offsets.is_some());
        opened.update_chunk(1, b"cccc").unwrap();
        assert!(opened.frame_offsets.is_none());

        let (code, offsets) = blosc2_frame_get_offsets(&opened);
        assert_eq!(code, BLOSC2_ERROR_SUCCESS);
        assert_eq!(offsets, Some(vec![0, opened.chunks[0].len() as i64]));
    }

    #[test]
    fn test_public_get_slice_nchunks_dispatches_b2nd_and_caterva() {
        let meta = crate::b2nd::B2ndMeta::with_default_dtype(vec![5, 7], vec![2, 3], vec![2, 3], 1)
            .unwrap();
        let data: Vec<u8> = (0..35).collect();
        let array = crate::b2nd::B2ndArray::from_dense_buffer(
            meta,
            &data,
            CParams {
                typesize: 1,
                ..Default::default()
            },
            DParams::default(),
        )
        .unwrap();

        let expected = array.get_slice_nchunks(&[1, 2], &[4, 6]).unwrap();
        let (nchunks, chunks) = blosc2_get_slice_nchunks(&array.schunk, &[1, 2], &[4, 6]);
        assert_eq!(nchunks, expected.len() as i64);
        assert_eq!(chunks.unwrap(), expected);

        let mut legacy = array.schunk.clone();
        let b2nd_meta = legacy.remove_metalayer("b2nd").unwrap();
        legacy.add_metalayer("caterva", &b2nd_meta).unwrap();
        let (legacy_nchunks, legacy_chunks) = blosc2_get_slice_nchunks(&legacy, &[1, 2], &[4, 6]);
        assert_eq!(legacy_nchunks, expected.len() as i64);
        assert_eq!(legacy_chunks.unwrap(), expected);

        assert_eq!(
            blosc2_schunk_get_slice_nchunks(&array.schunk, 7, 10),
            (1, Some(vec![1]))
        );
        assert_eq!(
            blosc2_schunk_get_slice_nchunks(&array.schunk, 7, 7),
            (1, Some(vec![1]))
        );
        let mut plain = Schunk::new(
            CParams {
                typesize: 1,
                ..Default::default()
            },
            DParams::default(),
        );
        plain.append_buffer(&[0u8; 10]).unwrap();
        plain.append_buffer(&[1u8; 10]).unwrap();
        assert_eq!(
            blosc2_get_slice_nchunks(&plain, &[7], &[7]),
            (1, Some(vec![0]))
        );
    }

    #[test]
    fn test_fill_special_zero_nan_uninit_with_leftover_chunk() {
        let mut zeros = Schunk::new(
            CParams {
                typesize: 1,
                ..Default::default()
            },
            DParams::default(),
        );
        assert_eq!(zeros.fill_special(10, BLOSC2_SPECIAL_ZERO, 4).unwrap(), 3);
        let mut wrapped_zeros = Schunk::new(
            CParams {
                typesize: 1,
                ..Default::default()
            },
            DParams::default(),
        );
        assert_eq!(
            blosc2_schunk_fill_special(&mut wrapped_zeros, 10, BLOSC2_SPECIAL_ZERO, 4),
            3
        );
        assert_eq!(wrapped_zeros.decompress_all().unwrap(), vec![0u8; 10]);
        assert_eq!(
            blosc2_schunk_fill_special(&mut wrapped_zeros, 1, BLOSC2_SPECIAL_ZERO, 1),
            i64::from(BLOSC2_ERROR_FRAME_SPECIAL)
        );
        assert_eq!(
            blosc2_schunk_fill_special(&mut wrapped_zeros, 0, BLOSC2_SPECIAL_ZERO, 0),
            0
        );
        assert_eq!(blosc2_schunk_fill_special(&mut wrapped_zeros, 0, 99, 0), 0);
        assert_eq!(wrapped_zeros.decompress_all().unwrap(), vec![0u8; 10]);
        assert_eq!(
            wrapped_zeros
                .fill_special(0, BLOSC2_SPECIAL_ZERO, 0)
                .unwrap(),
            0
        );
        assert_eq!(wrapped_zeros.decompress_all().unwrap(), vec![0u8; 10]);
        let mut invalid_special = Schunk::new(
            CParams {
                typesize: 1,
                ..Default::default()
            },
            DParams::default(),
        );
        assert_eq!(
            blosc2_schunk_fill_special(&mut invalid_special, 1, 99, 1),
            i64::from(BLOSC2_ERROR_SCHUNK_SPECIAL)
        );
        let mut invalid_chunksize = Schunk::new(
            CParams {
                typesize: 1,
                ..Default::default()
            },
            DParams::default(),
        );
        assert_eq!(
            blosc2_schunk_fill_special(&mut invalid_chunksize, 1, BLOSC2_SPECIAL_ZERO, 0),
            i64::from(BLOSC2_ERROR_INVALID_PARAM)
        );
        let mut too_many = Schunk::new(
            CParams {
                typesize: 1,
                ..Default::default()
            },
            DParams::default(),
        );
        assert_eq!(
            blosc2_schunk_fill_special(
                &mut too_many,
                i32::MAX as usize + 1,
                BLOSC2_SPECIAL_ZERO,
                1
            ),
            i64::from(BLOSC2_ERROR_SCHUNK_SPECIAL)
        );
        assert_eq!(zeros.nbytes, 10);
        assert_eq!(zeros.chunksize, 4);
        assert_eq!(zeros.decompress_all().unwrap(), vec![0u8; 10]);
        assert_eq!(
            Schunk::new(
                CParams {
                    typesize: 1,
                    ..Default::default()
                },
                DParams::default(),
            )
            .fill_special(1, BLOSC2_SPECIAL_ZERO, 0)
            .err(),
            Some("Invalid chunksize")
        );
        let mut non_aligned_chunksize = Schunk::new(
            CParams {
                typesize: 4,
                ..Default::default()
            },
            DParams::default(),
        );
        assert_eq!(
            non_aligned_chunksize
                .fill_special(2, BLOSC2_SPECIAL_ZERO, 6)
                .unwrap(),
            2
        );
        assert_eq!(
            non_aligned_chunksize.decompress_all().unwrap(),
            vec![0u8; 8]
        );
        assert_eq!(non_aligned_chunksize.chunksize, 4);
        assert_eq!(
            Schunk::new(
                CParams {
                    typesize: 1,
                    ..Default::default()
                },
                DParams::default(),
            )
            .fill_special(i32::MAX as usize + 1, BLOSC2_SPECIAL_ZERO, 1)
            .err(),
            Some("Too many chunks")
        );
        assert_eq!(
            Schunk::new(
                CParams {
                    typesize: 1,
                    ..Default::default()
                },
                DParams::default(),
            )
            .fill_special(0, BLOSC2_SPECIAL_ZERO, 0)
            .unwrap(),
            0
        );

        let mut nans = Schunk::new(
            CParams {
                typesize: 4,
                ..Default::default()
            },
            DParams::default(),
        );
        assert_eq!(nans.fill_special(3, BLOSC2_SPECIAL_NAN, 8).unwrap(), 2);
        let data = nans.decompress_all().unwrap();
        assert_eq!(data.len(), 12);
        for item in data.chunks_exact(4) {
            assert!(f32::from_le_bytes(item.try_into().unwrap()).is_nan());
        }
        assert_eq!(
            Schunk::from_contiguous_frame(&nans.to_contiguous_frame())
                .unwrap()
                .decompress_all()
                .unwrap()
                .len(),
            12
        );

        let mut uninit = Schunk::new(
            CParams {
                typesize: 1,
                ..Default::default()
            },
            DParams::default(),
        );
        uninit.fill_special(6, BLOSC2_SPECIAL_UNINIT, 4).unwrap();
        let chunk = uninit.compressed_chunk_bytes(0).unwrap();
        let mut dest = vec![0xAA; 4];
        assert_eq!(compress::decompress_into(chunk, &mut dest).unwrap(), 4);
        assert_eq!(dest, vec![0xAA; 4]);
        assert_eq!(uninit.decompress_all().unwrap(), vec![0u8; 6]);

        let mut invalid_nan = Schunk::new(
            CParams {
                typesize: 2,
                ..Default::default()
            },
            DParams::default(),
        );
        invalid_nan.fill_special(2, BLOSC2_SPECIAL_NAN, 4).unwrap();
        assert_eq!(
            invalid_nan.decompress_all(),
            Err("NaN special only valid for 4 or 8 byte types")
        );
    }

    #[test]
    fn test_variable_chunks_frame_flag_roundtrip() {
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            splitmode: BLOSC_FORWARD_COMPAT_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let mut schunk = Schunk::new(cparams, DParams::default());
        schunk.append_buffer(b"alpha\0").unwrap();
        let zeros = vec![0u8; 8];
        schunk.append_buffer(&zeros).unwrap();
        schunk.append_buffer(b"bravo bravo\0").unwrap();
        schunk.append_buffer(b"charlie-charlie-charlie\0").unwrap();

        assert_eq!(schunk.chunksize, 0);

        let frame = schunk.to_contiguous_frame();
        assert_eq!(frame[25] & 0x0F, BLOSC2_VERSION_FRAME_FORMAT);
        assert_ne!(frame[25] & FRAME_VARIABLE_CHUNKS, 0);
        assert_eq!(frame[25] & FRAME_VL_BLOCKS, 0);
        assert_eq!(i32::from_be_bytes(frame[58..62].try_into().unwrap()), 0);

        let restored = Schunk::from_contiguous_frame(&frame).unwrap();
        assert_eq!(restored.chunksize, 0);
        let restored_zero_header =
            ChunkHeader::read(restored.compressed_chunk_bytes(1).unwrap()).unwrap();
        assert_eq!(restored_zero_header.special_type(), BLOSC2_NO_SPECIAL);
        assert!(restored_zero_header.memcpyed());
        assert_eq!(restored.decompress_chunk(0).unwrap(), b"alpha\0");
        assert_eq!(restored.decompress_chunk(1).unwrap(), zeros);
        assert_eq!(restored.decompress_chunk(2).unwrap(), b"bravo bravo\0");
        assert_eq!(
            restored.decompress_chunk(3).unwrap(),
            b"charlie-charlie-charlie\0"
        );

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("variable-special.b2frame");
        schunk.write_sparse_frame_dir(&path).unwrap();
        assert!(path.join("00000001.chunk").is_file());
        let stored_zero = std::fs::read(path.join("00000001.chunk")).unwrap();
        let stored_zero_header = ChunkHeader::read(&stored_zero).unwrap();
        assert_eq!(stored_zero_header.special_type(), BLOSC2_NO_SPECIAL);
        assert!(stored_zero_header.memcpyed());
        let restored = Schunk::open_sparse_frame(&path).unwrap();
        assert_eq!(restored.decompress_chunk(1).unwrap(), zeros);
    }

    #[test]
    fn test_indexed_frame_accepts_and_mutates_data_section_gaps() {
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            splitmode: BLOSC_FORWARD_COMPAT_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let mut schunk = Schunk::new(cparams, DParams::default());
        schunk.append_buffer(b"first chunk").unwrap();
        schunk.append_buffer(b"short").unwrap();
        schunk.append_buffer(b"secondchunk").unwrap();

        let frame = schunk.to_contiguous_frame();
        let header_size = i32::from_be_bytes(frame[11..15].try_into().unwrap()) as usize;
        let cbytes = i64::from_be_bytes(frame[39..47].try_into().unwrap()) as usize;
        let data_end = header_size + cbytes;
        assert!(frame::offsets_chunk_len(&frame, data_end, frame.len()).unwrap() > 0);

        let gap = b"gap";
        let mut gapped = Vec::with_capacity(frame.len() + gap.len());
        gapped.extend_from_slice(&frame[..data_end]);
        gapped.extend_from_slice(gap);
        gapped.extend_from_slice(&frame[data_end..]);
        let new_frame_size = gapped.len() as u64;
        let new_cbytes = (cbytes + gap.len()) as i64;
        gapped[16..24].copy_from_slice(&new_frame_size.to_be_bytes());
        gapped[39..47].copy_from_slice(&new_cbytes.to_be_bytes());

        // C leaves such bytes behind when it updates a chunk in place.
        let expected = b"first chunkshortsecondchunk";
        let restored = Schunk::from_contiguous_frame(&gapped).unwrap();
        assert_eq!(restored.decompress_all().unwrap(), expected);

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("gapped.b2frame");
        std::fs::write(&path, &gapped).unwrap();
        let lazy = Schunk::open_lazy_frame(&path).unwrap();
        assert_eq!(lazy.decompress_all().unwrap(), expected);

        let path = path.to_str().unwrap();
        let reopened = |want: &[u8]| {
            let schunk = Schunk::open(path).unwrap();
            assert_eq!(schunk.decompress_all().unwrap(), want);
            schunk
        };
        reopened(expected).delete_chunk(1).unwrap();
        let mut schunk = reopened(b"first chunksecondchunk");
        schunk.append_buffer(b"more").unwrap();
        schunk.delete_chunk(0).unwrap();
        reopened(b"secondchunkmore");

        std::fs::write(path, &gapped).unwrap();
        let mut schunk = reopened(expected);
        schunk.add_vlmetalayer("vl", b"value").unwrap();
        schunk.delete_chunk(0).unwrap();
        schunk.update_chunk(0, b"SHORT").unwrap();
        let schunk = reopened(b"SHORTsecondchunk");
        assert_eq!(schunk.vlmetalayer("vl"), Some(&b"value"[..]));
    }

    /// Build a frame whose offsets chunk repeats `offset` for `nchunks` chunks.
    fn frame_with_repeated_offset(
        stored: &[u8],
        offset: u64,
        nchunks: usize,
        chunksize: i32,
        nbytes: i64,
    ) -> Vec<u8> {
        let mut schunk = Schunk::new(
            CParams {
                typesize: 1,
                ..Default::default()
            },
            DParams::default(),
        );
        schunk.append_buffer(b"x").unwrap();
        let mut frame = frame::build_header(&schunk, nbytes, stored.len() as i64, chunksize);
        frame.extend_from_slice(stored);
        let offsets = compress::special_chunk_with_cparams_no_env(
            BLOSC2_SPECIAL_VALUE,
            nchunks * 8,
            &CParams {
                typesize: 8,
                ..Default::default()
            },
            Some(&offset.to_le_bytes()),
        )
        .unwrap();
        frame.extend_from_slice(&offsets);
        frame.extend_from_slice(&frame::build_trailer(&schunk));
        let frame_len = frame.len() as u64;
        frame[16..24].copy_from_slice(&frame_len.to_be_bytes());
        frame
    }

    #[test]
    fn test_small_frames_cannot_expand_without_bound() {
        // Opened frames get the global number of threads, which other tests change.
        let _lock = lock_recovering(&compress::tests::BLOSC_ENV_LOCK);
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("expanding.b2frame");
        let too_much = Some("Frame expands to too much memory".to_string());

        // More repeated chunks than any frame of this size may ask for.
        let chunk = compress::compress_chunk(&[7u8; 64], &CParams::default()).unwrap();
        let nchunks = 1 << 26;
        let frame = frame_with_repeated_offset(&chunk, 0, nchunks, 64, 64 * nchunks as i64);
        std::fs::write(&path, &frame).unwrap();
        assert_eq!(Schunk::from_contiguous_frame(&frame).err(), too_much);
        assert_eq!(Schunk::open_lazy_frame(&path).err(), too_much);

        // A moderate number of repeated chunks still works.
        let frame = frame_with_repeated_offset(&chunk, 0, 1000, 64, 64_000);
        std::fs::write(&path, &frame).unwrap();
        let expected = vec![7u8; 64_000];
        let eager = Schunk::from_contiguous_frame(&frame).unwrap();
        assert_eq!(eager.decompress_all().unwrap(), expected);
        let lazy = Schunk::open_lazy_frame(&path).unwrap();
        assert_eq!(lazy.decompress_all().unwrap(), expected);

        // Opening 1 PiB of zeros is fine, but decompressing it must not abort.
        let zero = frame::encoded_special_offset(BLOSC2_SPECIAL_ZERO);
        let frame = frame_with_repeated_offset(&[], zero, 1 << 20, 1 << 30, 1 << 50);
        std::fs::write(&path, &frame).unwrap();
        let eager = Schunk::from_contiguous_frame(&frame).unwrap();
        assert_eq!(eager.decompress_all(), Err("Output allocation failed"));
        assert!(eager.get_slice(0, 1 << 50).is_err());
        let lazy = Schunk::open_lazy_frame(&path).unwrap();
        assert!(lazy.decompress_all().is_err());
        assert!(lazy.get_slice(0, 1 << 50).is_err());
    }

    #[test]
    fn test_vlmetalayers_cannot_expand_without_bound() {
        // Two payloads of 2 GiB each, in 32 bytes per payload.
        let bomb = compress::special_chunk_with_cparams_no_env(
            BLOSC2_SPECIAL_ZERO,
            BLOSC2_MAX_BUFFERSIZE as usize,
            &CParams {
                typesize: 1,
                ..Default::default()
            },
            None,
        )
        .unwrap();
        let small = compress::compress_chunk(b"small", &CParams::default()).unwrap();
        let mut schunk = Schunk::new(CParams::default(), DParams::default());
        schunk.append_buffer(b"data").unwrap();
        // Pretend that the empty layers were compressed to these chunks.
        let encoded = |bytes: &Vec<u8>| Some(EncodedVlMetalayer::new(&[], bytes.clone()));
        for (name, bytes) in [("a", &bomb), ("b", &bomb)] {
            schunk.vlmetalayers.push(Metalayer {
                name: name.to_string(),
                content: Vec::new(),
            });
            schunk.vlmetalayer_encoded.push(encoded(bytes));
        }
        let trailer = frame::build_trailer(&schunk);
        assert_eq!(
            frame::parse_vlmetalayers(&trailer, true).err(),
            Some("Frame expands to too much memory".to_string())
        );

        // Names sharing one payload would multiply it.
        schunk.vlmetalayer_encoded = vec![encoded(&small), encoded(&small)];
        let mut trailer = frame::build_trailer(&schunk);
        assert!(frame::parse_vlmetalayers(&trailer, true).is_ok());
        let first = trailer.windows(2).position(|w| w == b"a\xd2").unwrap() + 2;
        let second = trailer.windows(2).position(|w| w == b"b\xd2").unwrap() + 2;
        trailer.copy_within(first..first + 4, second);
        assert!(frame::parse_vlmetalayers(&trailer, true).is_ok());
        let long = compress::compress_chunk(&(0..=255).collect::<Vec<u8>>(), &CParams::default());
        schunk.vlmetalayer_encoded[0] = encoded(&long.unwrap());
        let mut trailer = frame::build_trailer(&schunk);
        trailer.copy_within(first..first + 4, second);
        assert_eq!(
            frame::parse_vlmetalayers(&trailer, true).err(),
            Some("Invalid frame: VL-metalayers overlap".to_string())
        );
    }

    #[test]
    fn test_sparse_chunk_size_is_checked_against_its_file() {
        let mut schunk = Schunk::new(CParams::default(), DParams::default());
        schunk.append_buffer(b"sparse chunk").unwrap();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("short-chunk");
        schunk.write_sparse_frame_dir(&path).unwrap();
        let chunk_path = path.join("00000000.chunk");
        let mut chunk = std::fs::read(&chunk_path).unwrap();
        chunk[12..16].copy_from_slice(&i32::MAX.to_le_bytes());
        std::fs::write(&chunk_path, chunk).unwrap();
        assert_eq!(
            Schunk::open_sparse_frame(&path).err(),
            Some("Invalid frame: sparse chunk size mismatch".to_string())
        );
    }

    #[test]
    fn test_indexed_frame_rejects_huge_chunk_offsets_without_panic() {
        let mut schunk = Schunk::new(CParams::default(), DParams::default());
        schunk.append_buffer(b"payload").unwrap();
        let frame = schunk.to_contiguous_frame();
        let header_size = i32::from_be_bytes(frame[11..15].try_into().unwrap()) as usize;
        let cbytes = i64::from_be_bytes(frame[39..47].try_into().unwrap()) as usize;
        let data_end = header_size + cbytes;
        let offsets_len = frame::offsets_chunk_len(&frame, data_end, frame.len()).unwrap();
        let trailer = &frame[data_end + offsets_len..];

        let offsets_payload = (u64::MAX >> 1).to_le_bytes();
        let offsets_chunk = frame::build_offsets_chunk(&offsets_payload);
        let mut malformed = frame[..data_end].to_vec();
        malformed.extend_from_slice(&offsets_chunk);
        malformed.extend_from_slice(trailer);
        let malformed_len = malformed.len() as u64;
        malformed[16..24].copy_from_slice(&malformed_len.to_be_bytes());

        let err = match Schunk::from_contiguous_frame(&malformed) {
            Ok(_) => panic!("huge chunk offset should be rejected"),
            Err(err) => err,
        };
        assert!(
            err.contains("chunk offset overflow")
                || err.contains("chunk offset outside data section"),
            "{err}"
        );
    }

    #[test]
    fn test_frame_rejects_vlblocks_flag_mismatch() {
        let mut regular = Schunk::new(CParams::default(), DParams::default());
        regular.append_buffer(b"regular payload").unwrap();
        let mut regular_frame = regular.to_contiguous_frame();
        regular_frame[25] |= FRAME_VL_BLOCKS;
        assert_eq!(
            Schunk::from_contiguous_frame(&regular_frame).err(),
            Some("Invalid frame: VL-block flag mismatch".to_string())
        );

        let dir = tempfile::tempdir().unwrap();
        let regular_path = dir.path().join("regular-bad-vlflag.b2frame");
        std::fs::write(&regular_path, &regular_frame).unwrap();
        assert_eq!(
            Schunk::open_lazy_frame(&regular_path).err(),
            Some("Invalid frame: VL-block flag mismatch".to_string())
        );

        let mut variable_regular = Schunk::new(CParams::default(), DParams::default());
        variable_regular.append_buffer(b"short").unwrap();
        variable_regular
            .append_buffer(b"longer regular payload")
            .unwrap();
        let mut variable_regular_frame = variable_regular.to_contiguous_frame();
        assert_ne!(variable_regular_frame[25] & FRAME_VARIABLE_CHUNKS, 0);
        variable_regular_frame[25] |= FRAME_VL_BLOCKS;
        let restored = Schunk::from_contiguous_frame(&variable_regular_frame).unwrap();
        assert_eq!(
            restored.decompress_all().unwrap(),
            b"shortlonger regular payload"
        );
        assert_eq!(
            restored.decompress_vlblock(0, 0),
            Err("Schunk does not contain VL-block chunks")
        );
        let variable_regular_path = dir.path().join("variable-regular-c-vlflag.b2frame");
        std::fs::write(&variable_regular_path, &variable_regular_frame).unwrap();
        let lazy = Schunk::open_lazy_frame(&variable_regular_path).unwrap();
        assert_eq!(
            lazy.decompress_all().unwrap(),
            b"shortlonger regular payload"
        );
        assert_eq!(
            lazy.decompress_vlblock(0, 0),
            Err("Schunk does not contain VL-block chunks".into())
        );
        let variable_regular_sframe = dir.path().join("variable-regular-c-vlflag.sframe");
        variable_regular
            .write_sparse_frame_dir(&variable_regular_sframe)
            .unwrap();
        let variable_regular_index = variable_regular_sframe.join("chunks.b2frame");
        let mut index = std::fs::read(&variable_regular_index).unwrap();
        index[25] |= FRAME_VL_BLOCKS;
        std::fs::write(&variable_regular_index, index).unwrap();
        let restored_sparse = Schunk::open_sparse_frame(&variable_regular_sframe).unwrap();
        assert_eq!(
            restored_sparse.decompress_all().unwrap(),
            b"shortlonger regular payload"
        );
        let lazy_sparse = Schunk::open_lazy_sparse_frame(&variable_regular_sframe).unwrap();
        assert_eq!(
            lazy_sparse.decompress_all().unwrap(),
            b"shortlonger regular payload"
        );

        let mut vlblocks = Schunk::new(
            CParams {
                compcode: BLOSC_LZ4,
                clevel: 5,
                typesize: 1,
                ..Default::default()
            },
            DParams::default(),
        );
        vlblocks
            .append_vlblocks(&[b"red\0".as_slice(), b"green\0".as_slice()])
            .unwrap();
        let mut vl_frame = vlblocks.to_contiguous_frame();
        vl_frame[25] &= !FRAME_VL_BLOCKS;
        assert_eq!(
            Schunk::from_contiguous_frame(&vl_frame).err(),
            Some("Invalid frame: VL-block flag mismatch".to_string())
        );

        let vl_path = dir.path().join("vl-bad-vlflag.b2frame");
        std::fs::write(&vl_path, &vl_frame).unwrap();
        assert_eq!(
            Schunk::open_lazy_frame(&vl_path).err(),
            Some("Invalid frame: VL-block flag mismatch".to_string())
        );
    }

    #[test]
    fn test_frame_accepts_materialized_chunk_typesize_mismatch() {
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 4,
            splitmode: BLOSC_FORWARD_COMPAT_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let mut schunk = Schunk::new(cparams, DParams::default());
        let data: Vec<u8> = (0..128u32).flat_map(|i| i.to_le_bytes()).collect();
        schunk.append_buffer(&data).unwrap();

        let mut frame = schunk.to_contiguous_frame();
        frame[48..52].copy_from_slice(&1i32.to_be_bytes());
        let restored = Schunk::from_contiguous_frame(&frame).unwrap();
        assert_eq!(restored.cparams.typesize, 1);
        assert_eq!(restored.decompress_all().unwrap(), data);

        let dir = tempfile::tempdir().unwrap();
        let frame_path = dir.path().join("materialized-typesize-mismatch.b2frame");
        std::fs::write(&frame_path, &frame).unwrap();
        let lazy = Schunk::open_lazy_frame(&frame_path).unwrap();
        assert_eq!(lazy.cparams.typesize, 1);
        assert_eq!(lazy.decompress_all().unwrap(), data);

        let sparse_path = dir.path().join("materialized-typesize-mismatch.sframe");
        schunk.write_sparse_frame_dir(&sparse_path).unwrap();
        let index_path = sparse_path.join("chunks.b2frame");
        let mut index = std::fs::read(&index_path).unwrap();
        index[48..52].copy_from_slice(&1i32.to_be_bytes());
        std::fs::write(&index_path, index).unwrap();
        let restored_sparse = Schunk::open_sparse_frame(&sparse_path).unwrap();
        assert_eq!(restored_sparse.cparams.typesize, 1);
        assert_eq!(restored_sparse.decompress_all().unwrap(), data);
        let lazy_sparse = Schunk::open_lazy_sparse_frame(&sparse_path).unwrap();
        assert_eq!(lazy_sparse.cparams.typesize, 1);
        assert_eq!(lazy_sparse.decompress_all().unwrap(), data);
    }

    #[test]
    fn test_synthetic_special_offset_uses_frame_typesize() {
        let mut schunk = Schunk::new(
            CParams {
                typesize: 4,
                ..Default::default()
            },
            DParams::default(),
        );
        assert_eq!(
            blosc2_schunk_fill_special(&mut schunk, 4, BLOSC2_SPECIAL_NAN, 16),
            1
        );
        let mut frame = schunk.to_contiguous_frame();
        assert!(Schunk::from_contiguous_frame(&frame).is_ok());
        frame[48..52].copy_from_slice(&3i32.to_be_bytes());
        assert_eq!(
            Schunk::from_contiguous_frame(&frame).err(),
            Some("Invalid frame: special chunk size is not a multiple of typesize".to_string())
        );

        let dir = tempfile::tempdir().unwrap();
        let frame_path = dir.path().join("special-offset-frame-typesize.b2frame");
        std::fs::write(&frame_path, &frame).unwrap();
        assert_eq!(
            Schunk::open_lazy_frame(&frame_path).err(),
            Some("Invalid frame: special chunk size is not a multiple of typesize".to_string())
        );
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
    fn test_final_short_chunk_keeps_fixed_frame_chunksize() {
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            splitmode: BLOSC_FORWARD_COMPAT_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let mut schunk = Schunk::new(cparams, DParams::default());
        schunk.append_buffer(b"first chunk").unwrap();
        schunk.append_buffer(b"secondchunk").unwrap();
        schunk.append_buffer(b"short").unwrap();

        assert_eq!(schunk.chunksize, b"first chunk".len());

        let frame = schunk.to_contiguous_frame();
        assert_eq!(frame[25] & 0x0F, BLOSC2_VERSION_FRAME_FORMAT_RC1);
        assert_eq!(frame[25] & FRAME_VARIABLE_CHUNKS, 0);
        assert_eq!(frame[25] & FRAME_VL_BLOCKS, 0);
        assert_eq!(
            i32::from_be_bytes(frame[58..62].try_into().unwrap()),
            b"first chunk".len() as i32
        );

        let restored = Schunk::from_contiguous_frame(&frame).unwrap();
        assert_eq!(restored.chunksize, b"first chunk".len());
        assert_eq!(
            restored.decompress_all().unwrap(),
            b"first chunksecondchunkshort"
        );

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("final-short.b2frame");
        schunk.to_file(path.to_str().unwrap()).unwrap();
        let lazy = Schunk::open_lazy_frame(&path).unwrap();
        assert_eq!(lazy.chunksize, b"first chunk".len());
        assert_eq!(
            lazy.decompress_all().unwrap(),
            b"first chunksecondchunkshort"
        );
    }

    #[test]
    fn test_empty_frame_uses_c_negative_chunksize() {
        let schunk = Schunk::new(CParams::default(), DParams::default());
        let frame = schunk.to_contiguous_frame();
        assert_eq!(frame[25] & 0x0F, BLOSC2_VERSION_FRAME_FORMAT_RC1);
        assert_eq!(frame[25] & FRAME_VARIABLE_CHUNKS, 0);
        assert_eq!(i32::from_be_bytes(frame[58..62].try_into().unwrap()), -1);

        let restored = Schunk::from_contiguous_frame(&frame).unwrap();
        assert_eq!(restored.nchunks(), 0);
        assert_eq!(restored.chunksize, 0);
        assert_eq!(restored.nbytes, 0);
        assert_eq!(restored.cbytes, 0);

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("empty.b2frame");
        std::fs::write(&path, &frame).unwrap();
        let lazy = Schunk::open_lazy_frame(&path).unwrap();
        assert_eq!(lazy.nchunks(), 0);
        assert_eq!(lazy.chunksize, 0);

        let sframe = dir.path().join("empty-sframe.b2frame");
        schunk.write_sparse_frame_dir(&sframe).unwrap();
        let index = std::fs::read(sframe.join("chunks.b2frame")).unwrap();
        assert_eq!(index[25] & 0x0F, BLOSC2_VERSION_FRAME_FORMAT_RC1);
        assert_eq!(index[25] & FRAME_VARIABLE_CHUNKS, 0);
        assert_eq!(i32::from_be_bytes(index[58..62].try_into().unwrap()), -1);
        let restored = Schunk::open_sparse_frame(&sframe).unwrap();
        assert_eq!(restored.nchunks(), 0);
        let lazy = Schunk::open_lazy_sparse_frame(&sframe).unwrap();
        assert_eq!(lazy.nchunks(), 0);
    }

    #[test]
    fn test_empty_frame_preserves_declared_chunksize() {
        let mut schunk = Schunk::new(
            CParams {
                typesize: 4,
                ..Default::default()
            },
            DParams::default(),
        );
        schunk.chunksize = 16;

        let frame = schunk.to_contiguous_frame();
        assert_eq!(frame[25] & 0x0F, BLOSC2_VERSION_FRAME_FORMAT_RC1);
        assert_eq!(frame[25] & FRAME_VARIABLE_CHUNKS, 0);
        assert_eq!(i32::from_be_bytes(frame[58..62].try_into().unwrap()), 16);

        let restored = Schunk::from_contiguous_frame(&frame).unwrap();
        assert_eq!(restored.nchunks(), 0);
        assert_eq!(restored.chunksize, 16);
        assert_eq!(restored.nbytes, 0);
        assert_eq!(restored.cbytes, 0);

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("empty-declared-chunksize.b2frame");
        std::fs::write(&path, &frame).unwrap();
        let lazy = Schunk::open_lazy_frame(&path).unwrap();
        assert_eq!(lazy.nchunks(), 0);
        assert_eq!(lazy.chunksize, 16);
    }

    #[test]
    fn test_non_tail_short_chunk_uses_variable_frame_flag() {
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            splitmode: BLOSC_FORWARD_COMPAT_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let mut schunk = Schunk::new(cparams, DParams::default());
        schunk.append_buffer(b"first chunk").unwrap();
        schunk.append_buffer(b"short").unwrap();
        schunk.append_buffer(b"secondchunk").unwrap();

        assert_eq!(schunk.chunksize, 0);

        let frame = schunk.to_contiguous_frame();
        assert_eq!(frame[25] & 0x0F, BLOSC2_VERSION_FRAME_FORMAT);
        assert_ne!(frame[25] & FRAME_VARIABLE_CHUNKS, 0);
        assert_eq!(i32::from_be_bytes(frame[58..62].try_into().unwrap()), 0);

        let restored = Schunk::from_contiguous_frame(&frame).unwrap();
        assert_eq!(restored.chunksize, 0);
        assert_eq!(
            restored.decompress_all().unwrap(),
            b"first chunkshortsecondchunk"
        );
    }

    #[test]
    fn test_zstd_dictionary_frame_roundtrip_preserves_flag() {
        let cparams = CParams {
            compcode: BLOSC_ZSTD,
            clevel: 5,
            typesize: 4,
            blocksize: 4096,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            use_dict: true,
            ..Default::default()
        };
        let mut schunk = Schunk::new(cparams, DParams::default());
        let data: Vec<u8> = (0..200_000u32)
            .flat_map(|i| (i % 4096).to_le_bytes())
            .collect();

        schunk.append_buffer(&data).unwrap();
        let frame = schunk.to_contiguous_frame();
        assert_eq!(frame[85] & 0x01, 0x01);

        let restored = Schunk::from_contiguous_frame(&frame).unwrap();
        assert!(restored.cparams.use_dict);
        assert_eq!(restored.decompress_chunk(0).unwrap(), data);

        let dir = tempfile::tempdir().unwrap();
        let frame_path = dir.path().join("dict-fallback.b2frame");
        schunk.to_file(frame_path.to_str().unwrap()).unwrap();
        let lazy = Schunk::open_lazy_frame(&frame_path).unwrap();
        assert!(lazy.cparams.use_dict);
        assert_eq!(lazy.decompress_chunk(0).unwrap(), data);

        let sframe_path = dir.path().join("dict-fallback-sframe.b2frame");
        schunk.write_sparse_frame_dir(&sframe_path).unwrap();
        let eager_sframe = Schunk::open_sparse_frame(&sframe_path).unwrap();
        assert!(eager_sframe.cparams.use_dict);
        assert_eq!(eager_sframe.decompress_chunk(0).unwrap(), data);
        let lazy_sframe = Schunk::open_lazy_sparse_frame(&sframe_path).unwrap();
        assert!(lazy_sframe.cparams.use_dict);
        assert_eq!(lazy_sframe.decompress_chunk(0).unwrap(), data);
    }

    #[test]
    fn test_lz4_dictionary_frame_roundtrip_preserves_flag() {
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 4,
            blocksize: 4096,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            use_dict: true,
            ..Default::default()
        };
        let mut schunk = Schunk::new(cparams, DParams::default());
        let data: Vec<u8> = (0..200_000u32)
            .flat_map(|i| (i % 4096).to_le_bytes())
            .collect();

        schunk.append_buffer(&data).unwrap();
        let frame = schunk.to_contiguous_frame();
        assert_eq!(frame[85] & 0x01, 0x01);

        let restored = Schunk::from_contiguous_frame(&frame).unwrap();
        assert!(restored.cparams.use_dict);
        assert_eq!(restored.decompress_chunk(0).unwrap(), data);
    }

    #[test]
    fn test_dictionary_frame_accepts_per_chunk_fallback() {
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            blocksize: 64,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            use_dict: true,
            ..Default::default()
        };
        let mut schunk = Schunk::new(cparams, DParams::default());
        let data = b"small non-special payload".to_vec();

        schunk.append_buffer(&data).unwrap();
        let chunk_header = ChunkHeader::read(schunk.compressed_chunk_bytes(0).unwrap()).unwrap();
        assert_eq!(chunk_header.special_type(), BLOSC2_NO_SPECIAL);
        assert!(!chunk_header.use_dict());

        let frame = schunk.to_contiguous_frame();
        assert_eq!(frame[85] & 0x01, 0x01);

        let restored = Schunk::from_contiguous_frame(&frame).unwrap();
        assert!(restored.cparams.use_dict);
        assert_eq!(restored.decompress_chunk(0).unwrap(), data);
    }

    #[test]
    fn test_frame_accepts_chunk_dictionary_without_frame_flag() {
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 4,
            blocksize: 4096,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            use_dict: true,
            ..Default::default()
        };
        let mut schunk = Schunk::new(cparams, DParams::default());
        let data: Vec<u8> = (0..200_000u32)
            .flat_map(|i| (i % 4096).to_le_bytes())
            .collect();
        schunk.append_buffer(&data).unwrap();
        assert!(ChunkHeader::read(schunk.compressed_chunk_bytes(0).unwrap())
            .unwrap()
            .use_dict());

        let mut frame = schunk.to_contiguous_frame();
        frame[85] &= !0x01;
        let restored = Schunk::from_contiguous_frame(&frame).unwrap();
        assert!(!restored.cparams.use_dict);
        assert_eq!(restored.decompress_chunk(0).unwrap(), data);

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("chunk-dict-no-frame-flag.b2frame");
        std::fs::write(&path, &frame).unwrap();
        let lazy = Schunk::open_lazy_frame(&path).unwrap();
        assert!(!lazy.cparams.use_dict);
        assert_eq!(lazy.decompress_chunk(0).unwrap(), data);
    }

    #[test]
    fn test_fixed_chunks_keep_fixed_frame_flag() {
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            splitmode: BLOSC_FORWARD_COMPAT_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let mut schunk = Schunk::new(cparams, DParams::default());
        schunk.append_buffer(b"one\0").unwrap();
        schunk.append_buffer(b"two\0").unwrap();
        schunk.append_buffer(b"six\0").unwrap();

        assert_eq!(schunk.chunksize, 4);

        let frame = schunk.to_contiguous_frame();
        assert_eq!(frame[25] & 0x0F, BLOSC2_VERSION_FRAME_FORMAT_RC1);
        assert_eq!(frame[25] & FRAME_VARIABLE_CHUNKS, 0);
        assert_eq!(i32::from_be_bytes(frame[58..62].try_into().unwrap()), 4);

        let restored = Schunk::from_contiguous_frame(&frame).unwrap();
        assert_eq!(restored.chunksize, 4);
        assert_eq!(restored.decompress_all().unwrap(), b"one\0two\0six\0");
    }

    #[test]
    fn test_fixed_frame_writer_encodes_special_offsets() {
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            splitmode: BLOSC_FORWARD_COMPAT_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let mut schunk = Schunk::new(cparams, DParams::default());
        let first = vec![1u8; 4096];
        let zeroes = vec![0u8; 4096];
        let last = vec![2u8; 4096];
        let expected = [first.clone(), zeroes.clone(), last.clone()].concat();
        schunk.append_buffer(&first).unwrap();
        schunk.append_buffer(&zeroes).unwrap();
        schunk.append_buffer(&last).unwrap();
        assert_eq!(schunk.chunksize, 4096);
        assert_eq!(
            ChunkHeader::read(&schunk.chunks[1]).unwrap().special_type(),
            BLOSC2_SPECIAL_ZERO
        );
        assert_eq!(
            schunk.chunk_offsets(),
            vec![
                0,
                frame::encoded_special_offset(BLOSC2_SPECIAL_ZERO),
                schunk.chunks[0].len() as u64,
            ]
        );

        let frame = schunk.to_contiguous_frame();
        let header_size = i32::from_be_bytes(frame[11..15].try_into().unwrap()) as usize;
        let cbytes = i64::from_be_bytes(frame[39..47].try_into().unwrap()) as usize;
        let expected_cbytes = schunk.chunks[0].len() + schunk.chunks[2].len();
        assert_eq!(cbytes, expected_cbytes);

        let data_start = header_size;
        let data_end = data_start + cbytes;
        let mut pos = data_start;
        for chunk in [&schunk.chunks[0], &schunk.chunks[2]] {
            assert_eq!(&frame[pos..pos + chunk.len()], chunk);
            pos += chunk.len();
        }
        assert_eq!(pos, data_end);

        let offsets_header = ChunkHeader::read(&frame[data_end..]).unwrap();
        let offsets_end = data_end + offsets_header.cbytes as usize;
        let offsets_payload = compress::decompress_chunk(&frame[data_end..offsets_end]).unwrap();
        let offsets: Vec<u64> = offsets_payload
            .chunks_exact(8)
            .map(|bytes| u64::from_le_bytes(bytes.try_into().unwrap()))
            .collect();
        assert_eq!(
            offsets,
            vec![
                0,
                frame::encoded_special_offset(BLOSC2_SPECIAL_ZERO),
                schunk.chunks[0].len() as u64,
            ]
        );
        assert_eq!(
            Schunk::from_contiguous_frame(&frame)
                .unwrap()
                .decompress_all()
                .unwrap(),
            expected
        );
        assert_eq!(
            Schunk::from_contiguous_frame(&frame).unwrap().cbytes,
            cbytes as i64
        );

        let mut streamed = Vec::new();
        frame::write_frame_to_writer(&schunk, &mut streamed).unwrap();
        assert_eq!(streamed, frame);

        let dir = tempfile::tempdir().unwrap();
        let frame_path = dir.path().join("fixed-special-contiguous.b2frame");
        std::fs::write(&frame_path, &frame).unwrap();
        let lazy = Schunk::open_lazy_frame(&frame_path).unwrap();
        assert_eq!(lazy.cbytes, cbytes as i64);
        assert_eq!(
            lazy.chunk_refs()[1].offset,
            frame::encoded_special_offset(BLOSC2_SPECIAL_ZERO)
        );
        assert_eq!(lazy.chunk_refs()[1].special, Some(BLOSC2_SPECIAL_ZERO));
        assert_eq!(lazy.decompress_chunk(1).unwrap(), zeroes);
        assert_eq!(lazy.decompress_all().unwrap(), expected);

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("fixed-special.b2frame");
        schunk.write_sparse_frame_dir(&path).unwrap();
        assert!(path.join("00000000.chunk").is_file());
        assert!(path.join("00000001.chunk").is_file());
        assert!(!path.join("00000002.chunk").exists());
        assert_eq!(
            Schunk::open_sparse_frame(&path)
                .unwrap()
                .decompress_all()
                .unwrap(),
            expected
        );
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

    fn frame_offsets_from_bytes(frame: &[u8], data_cbytes: usize) -> Vec<u64> {
        let header_size = i32::from_be_bytes(frame[11..15].try_into().unwrap()) as usize;
        let data_end = header_size + data_cbytes;
        let offsets_header = ChunkHeader::read(&frame[data_end..]).unwrap();
        let offsets_end = data_end + offsets_header.cbytes as usize;
        compress::decompress_chunk(&frame[data_end..offsets_end])
            .unwrap()
            .chunks_exact(8)
            .map(|bytes| u64::from_le_bytes(bytes.try_into().unwrap()))
            .collect()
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

    /// Earlier versions stored equal repeat-value chunks only once.
    #[test]
    fn test_frames_with_shared_chunks_are_unshared_when_rewritten() {
        let params = CParams {
            typesize: 1,
            ..Default::default()
        };
        let full = |value: u8| {
            compress::special_chunk_with_cparams_no_env(
                BLOSC2_SPECIAL_VALUE,
                64,
                &params,
                Some(&[value]),
            )
            .unwrap()
        };
        let shared = frame_with_repeated_offset(&full(7), 0, 4, 64, 256);
        let len = full(7).len() as u64;
        let plain = Schunk::new(params.clone(), DParams::default());
        let trailer_len = frame::build_trailer(&plain).len();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("shared.b2frame");
        let sparse_path = dir.path().join("shared-sparse.b2frame");

        type Change = fn(&mut Schunk);
        let changes: [(Change, &[u8]); 7] = [
            (|s| _ = s.delete_chunk(1).unwrap(), &[7, 7, 7]),
            (|s| _ = s.update_chunk(1, &[8; 64]).unwrap(), &[7, 8, 7, 7]),
            (|s| _ = s.append_buffer(&[8; 64]).unwrap(), &[7, 7, 7, 7, 8]),
            (
                |s| _ = s.insert_buffer(0, &[8; 64]).unwrap(),
                &[8, 7, 7, 7, 7],
            ),
            (|s| s.reorder_chunks(&[3, 2, 1, 0]).unwrap(), &[7, 7, 7, 7]),
            (|s| s.set_slice(64, &[8; 64]).unwrap(), &[7, 8, 7, 7]),
            (|s| s.add_vlmetalayer("vl", b"x").unwrap(), &[7, 7, 7, 7]),
        ];
        for (idx, (change, values)) in changes.into_iter().enumerate() {
            let expected: Vec<u8> = values.iter().flat_map(|&value| [value; 64]).collect();

            std::fs::write(&path, &shared).unwrap();
            let mut opened = Schunk::open(path.to_str().unwrap()).unwrap();
            assert_eq!(opened.decompress_all().unwrap(), [7; 256]);
            change(&mut opened);
            let frame = std::fs::read(&path).unwrap();
            let cbytes = i64::from_be_bytes(frame[39..47].try_into().unwrap()) as usize;
            let mut offsets = frame_offsets_from_bytes(&frame, cbytes);
            offsets.sort_unstable();
            assert!(offsets.windows(2).all(|pair| pair[0] + len <= pair[1]));
            assert_eq!(offsets.len(), values.len(), "change {idx}");
            let reopened = Schunk::open(path.to_str().unwrap()).unwrap();
            assert_eq!(reopened.decompress_all().unwrap(), expected, "change {idx}");

            // A sparse frame whose chunks all use the file 00000001.chunk.
            let mut index = shared.clone();
            let header_size = i32::from_be_bytes(index[11..15].try_into().unwrap()) as usize;
            let offsets_start = header_size + len as usize;
            let offsets_end = index.len() - trailer_len;
            let ids = frame::build_offsets_chunk(&frame::offsets_bytes(&[1; 4]));
            index.splice(offsets_start..offsets_end, ids);
            index.drain(header_size..offsets_start);
            index[26] = 1;
            let index_len = index.len() as u64;
            index[16..24].copy_from_slice(&index_len.to_be_bytes());
            let _ = std::fs::remove_dir_all(&sparse_path);
            std::fs::create_dir(&sparse_path).unwrap();
            std::fs::write(sparse_path.join("chunks.b2frame"), index).unwrap();
            std::fs::write(sparse_path.join("00000001.chunk"), full(7)).unwrap();
            let mut opened = Schunk::open_sparse_frame(&sparse_path).unwrap();
            assert_eq!(opened.decompress_all().unwrap(), [7; 256]);
            change(&mut opened);
            let index = std::fs::read(sparse_path.join("chunks.b2frame")).unwrap();
            let ids = frame_offsets_from_bytes(&index, 0);
            assert_eq!(opened.frame_offsets.as_ref(), Some(&ids), "change {idx}");
            let mut files: Vec<String> = ids.iter().map(|id| format!("{id:08x}.chunk")).collect();
            files.push("chunks.b2frame".to_string());
            files.sort_unstable();
            files.dedup();
            assert_eq!(files.len(), values.len() + 1, "change {idx}");
            let mut found: Vec<String> = std::fs::read_dir(&sparse_path)
                .unwrap()
                .map(|entry| entry.unwrap().file_name().into_string().unwrap())
                .collect();
            found.sort_unstable();
            assert_eq!(found, files, "change {idx}");
            let reopened = Schunk::open_sparse_frame(&sparse_path).unwrap();
            assert_eq!(reopened.decompress_all().unwrap(), expected, "change {idx}");
        }

        // Special chunks without data keep their offsets and take no space.
        for special in [
            BLOSC2_SPECIAL_ZERO,
            BLOSC2_SPECIAL_NAN,
            BLOSC2_SPECIAL_UNINIT,
        ] {
            let mut schunk = Schunk::new(CParams::default(), DParams::default());
            schunk.fill_special(24, special, 64).unwrap();
            let frame = schunk.to_contiguous_frame();
            assert_eq!(frame[39..47], [0; 8]);
            let offset = frame::encoded_special_offset(special);
            assert_eq!(frame_offsets_from_bytes(&frame, 0), [offset; 3]);
        }
    }

    #[test]
    fn test_compressed_chunk_accessors_borrow_raw_chunk_bytes() {
        let data: Vec<u8> = (0..4096u32).flat_map(|i| i.to_le_bytes()).collect();
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 4,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let mut schunk = Schunk::new(cparams, DParams::default());
        schunk.append_buffer(&data).unwrap();

        let raw = schunk.compressed_chunk_bytes(0).unwrap();
        assert_eq!(raw, schunk.chunks[0].as_slice());

        let view = schunk.compressed_chunk_view(0).unwrap();
        assert_eq!(view.as_slice(), raw);
        let (nbytes, cbytes, blocksize) = view.sizes().unwrap();
        assert_eq!(nbytes, data.len());
        assert_eq!(cbytes, raw.len());
        assert!(blocksize > 0);
    }

    #[test]
    fn test_from_buffer_copy_false_requires_owned_frame_backing() {
        let mut source = Schunk::new(CParams::default(), DParams::default());
        source.append_buffer(b"borrowed-alpha").unwrap();
        source.append_buffer(b"borrowed-bravo").unwrap();
        let frame = source.to_contiguous_frame();
        let frame_start = frame.as_ptr() as usize;
        let frame_end = frame_start + frame.len();

        match blosc2_schunk_from_buffer(&frame, frame.len() as i64, false) {
            Ok(_) => panic!("borrowed copy=false frame should be rejected"),
            Err(err) => assert_eq!(err, "copy=false requires owned frame buffer"),
        }
        let (borrowed_rc, borrowed) =
            blosc2_schunk_from_buffer_c(&frame, frame.len() as i64, false);
        assert_eq!(borrowed_rc, BLOSC2_ERROR_INVALID_PARAM);
        assert!(borrowed.is_none());

        let owned =
            blosc2_schunk_from_buffer_owned(frame.clone(), frame.len() as i64, false).unwrap();
        assert_eq!(owned.frame_len().unwrap(), frame.len() as i64);
        assert_eq!(blosc2_schunk_frame_len(&owned), frame.len() as i64);
        let (owned_frame_len, owned_frame, owned_needs_free) = blosc2_schunk_to_buffer(&owned);
        assert_eq!(owned_frame_len, frame.len() as i64);
        assert!(!owned_needs_free);
        assert!(matches!(owned_frame.unwrap(), Cow::Borrowed(_)));
        let owned_chunk = owned.compressed_chunk_bytes(1).unwrap();
        let owned_chunk_ptr = owned_chunk.as_ptr() as usize;
        assert!(!(frame_start..frame_end).contains(&owned_chunk_ptr));
        assert_eq!(
            owned.decompress_all().unwrap(),
            b"borrowed-alphaborrowed-bravo"
        );
        let (owned_rc, owned_c) =
            blosc2_schunk_from_buffer_owned_c(frame.clone(), frame.len() as i64, false);
        assert_eq!(owned_rc, BLOSC2_ERROR_SUCCESS);
        assert_eq!(
            owned_c.unwrap().decompress_all().unwrap(),
            b"borrowed-alphaborrowed-bravo"
        );

        let copied = blosc2_schunk_from_buffer(&frame, frame.len() as i64, true).unwrap();
        let copied_ptr = copied.compressed_chunk_bytes(1).unwrap().as_ptr() as usize;
        assert!(!(frame_start..frame_end).contains(&copied_ptr));
        let copied_estimate = copied.cbytes + copied.nchunks() * std::mem::size_of::<i64>() as i64;
        assert_eq!(copied.frame_len().unwrap(), copied_estimate);
        assert_eq!(blosc2_schunk_frame_len(&copied), copied_estimate);
        assert_eq!(
            blosc2_schunk_frame_get_offsets(&copied),
            (BLOSC2_ERROR_FAILURE, None)
        );
        let (_, copied_frame, copied_needs_free) = blosc2_schunk_to_buffer(&copied);
        assert!(copied_needs_free);
        assert!(matches!(copied_frame.unwrap(), Cow::Owned(_)));
    }

    #[test]
    fn test_compressed_chunk_mutator_c_adapters_preserve_validation_codes() {
        let mut source = Schunk::new(CParams::default(), DParams::default());
        source.append_buffer(b"validation-source").unwrap();
        let mut bad = source.compressed_chunk_bytes(0).unwrap().to_vec();
        bad.truncate(bad.len() - 1);

        let mut appended = Schunk::new(CParams::default(), DParams::default());
        assert_eq!(
            blosc2_schunk_append_chunk(&mut appended, &bad, true),
            i64::from(BLOSC2_ERROR_INVALID_HEADER)
        );

        let mut inserted = Schunk::new(CParams::default(), DParams::default());
        inserted.append_buffer(b"insert-target").unwrap();
        assert_eq!(
            blosc2_schunk_insert_chunk(&mut inserted, 0, &bad, true),
            i64::from(BLOSC2_ERROR_INVALID_HEADER)
        );
        assert_eq!(
            blosc2_schunk_insert_chunk(
                &mut inserted,
                99,
                source.compressed_chunk_bytes(0).unwrap(),
                true
            ),
            i64::from(BLOSC2_ERROR_INVALID_PARAM)
        );
        assert_eq!(
            blosc2_schunk_insert_chunk(&mut inserted, 99, &bad, true),
            i64::from(BLOSC2_ERROR_INVALID_HEADER)
        );
        assert_eq!(inserted.nchunks(), 1);
        assert_eq!(inserted.decompress_all().unwrap(), b"insert-target");

        let mut updated = Schunk::new(CParams::default(), DParams::default());
        updated.append_buffer(b"update-target").unwrap();
        assert_eq!(
            blosc2_schunk_update_chunk(&mut updated, 0, &bad, true),
            i64::from(BLOSC2_ERROR_INVALID_HEADER)
        );
        assert_eq!(
            blosc2_schunk_update_chunk(&mut updated, 99, &bad, true),
            i64::from(BLOSC2_ERROR_INVALID_HEADER)
        );
        assert_eq!(
            blosc2_schunk_update_chunk(
                &mut updated,
                99,
                source.compressed_chunk_bytes(0).unwrap(),
                true
            ),
            i64::from(BLOSC2_ERROR_INVALID_PARAM)
        );
    }

    #[test]
    fn test_update_non_last_chunk_away_from_prior_fixed_chunksize_marks_variable() {
        let cparams = CParams {
            typesize: 1,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_NOFILTER],
            ..Default::default()
        };
        let mut replacement_source = Schunk::new(cparams.clone(), DParams::default());
        replacement_source.append_buffer(b"zz").unwrap();
        let replacement = replacement_source
            .compressed_chunk_bytes(0)
            .unwrap()
            .to_vec();
        let mut oversized_source = Schunk::new(cparams.clone(), DParams::default());
        oversized_source.append_buffer(b"zzzzz").unwrap();
        let oversized = oversized_source.compressed_chunk_bytes(0).unwrap().to_vec();

        let mut middle_update = Schunk::new(cparams.clone(), DParams::default());
        middle_update.append_buffer(b"aaaa").unwrap();
        middle_update.append_buffer(b"bbbb").unwrap();
        middle_update.append_buffer(b"cccc").unwrap();
        assert_eq!(middle_update.chunksize, 4);
        assert_eq!(
            blosc2_schunk_update_chunk(&mut middle_update, 1, &replacement, true),
            3
        );
        assert_eq!(middle_update.chunksize, 0);

        let mut first_update_with_tail = Schunk::new(cparams.clone(), DParams::default());
        first_update_with_tail.append_buffer(b"aaaa").unwrap();
        first_update_with_tail.append_buffer(b"bb").unwrap();
        assert_eq!(first_update_with_tail.chunksize, 4);
        assert_eq!(
            blosc2_schunk_update_chunk_owned(&mut first_update_with_tail, 0, replacement),
            2
        );
        assert_eq!(first_update_with_tail.chunksize, 0);

        let mut rust_update = Schunk::new(CParams::default(), DParams::default());
        rust_update.append_buffer(b"aaaa").unwrap();
        rust_update.append_buffer(b"bb").unwrap();
        assert_eq!(rust_update.chunksize, 4);
        rust_update.update_chunk(0, b"cc").unwrap();
        assert_eq!(rust_update.chunksize, 0);

        let mut last_oversized_update = Schunk::new(cparams, DParams::default());
        last_oversized_update.append_buffer(b"aaaa").unwrap();
        last_oversized_update.append_buffer(b"bbbb").unwrap();
        assert_eq!(last_oversized_update.chunksize, 4);
        assert_eq!(
            blosc2_schunk_update_chunk(&mut last_oversized_update, 1, &oversized, true),
            2
        );
        assert_eq!(last_oversized_update.chunksize, 0);
        assert!(last_oversized_update.variable_chunks);
    }

    #[test]
    fn test_insert_non_tail_short_chunk_marks_variable_like_c() {
        let cparams = CParams {
            typesize: 1,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_NOFILTER],
            ..Default::default()
        };
        let mut short_source = Schunk::new(cparams.clone(), DParams::default());
        short_source.append_buffer(b"zz").unwrap();
        let short_chunk = short_source.compressed_chunk_bytes(0).unwrap().to_vec();

        let mut middle_insert = Schunk::new(cparams.clone(), DParams::default());
        middle_insert.append_buffer(b"aaaa").unwrap();
        middle_insert.append_buffer(b"bbbb").unwrap();
        assert_eq!(middle_insert.chunksize, 4);
        assert_eq!(
            blosc2_schunk_insert_chunk(&mut middle_insert, 1, &short_chunk, true),
            3
        );
        assert_eq!(middle_insert.chunksize, 0);
        assert!(middle_insert.variable_chunks);
        assert_eq!(middle_insert.decompress_all().unwrap(), b"aaaazzbbbb");

        let mut tail_append = Schunk::new(cparams.clone(), DParams::default());
        tail_append.append_buffer(b"aaaa").unwrap();
        tail_append.append_buffer(b"bbbb").unwrap();
        assert_eq!(
            blosc2_schunk_insert_chunk_owned(&mut tail_append, 2, short_chunk.clone()),
            3
        );
        assert_eq!(tail_append.chunksize, 4);
        assert!(!tail_append.variable_chunks);

        let mut buffer_insert = Schunk::new(cparams, DParams::default());
        buffer_insert.append_buffer(b"aaaa").unwrap();
        buffer_insert.append_buffer(b"bbbb").unwrap();
        buffer_insert.insert_buffer(1, b"zz").unwrap();
        assert_eq!(buffer_insert.chunksize, 0);
        assert!(buffer_insert.variable_chunks);
    }

    #[test]
    fn test_delete_preserves_existing_chunksize_like_c() {
        let cparams = CParams {
            typesize: 1,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_NOFILTER],
            ..Default::default()
        };
        let mut schunk = Schunk::new(cparams.clone(), DParams::default());
        schunk.append_buffer(b"aaaa").unwrap();
        schunk.append_buffer(b"bb").unwrap();
        assert_eq!(schunk.chunksize, 4);

        assert_eq!(schunk.delete_chunk(0), Ok(1));
        assert_eq!(schunk.chunksize, 4);
        assert!(!schunk.variable_chunks);
        assert_eq!(schunk.decompress_all().unwrap(), b"bb");

        let frame = schunk.to_contiguous_frame();
        assert_eq!(i32::from_be_bytes(frame[58..62].try_into().unwrap()), 4);
        let restored = Schunk::from_contiguous_frame(&frame).unwrap();
        assert_eq!(restored.chunksize, 4);
        assert_eq!(restored.decompress_all().unwrap(), b"bb");

        schunk.delete_chunk(0).unwrap();
        assert_eq!(schunk.chunksize, 4);
        assert!(!schunk.variable_chunks);
        assert_eq!(
            i32::from_be_bytes(schunk.to_contiguous_frame()[58..62].try_into().unwrap()),
            4
        );

        let mut variable = Schunk::new(cparams, DParams::default());
        variable.append_buffer(b"aaaa").unwrap();
        variable.insert_buffer(0, b"bb").unwrap();
        assert_eq!(variable.chunksize, 0);
        assert!(variable.variable_chunks);
        variable.delete_chunk(0).unwrap();
        assert_eq!(variable.chunksize, 0);
        assert!(variable.variable_chunks);
        assert_eq!(
            i32::from_be_bytes(variable.to_contiguous_frame()[58..62].try_into().unwrap()),
            0
        );
    }

    #[test]
    fn test_compressed_chunk_copy_false_slice_adapters_copy_and_owned_paths_transfer() {
        let mut first_source = Schunk::new(CParams::default(), DParams::default());
        first_source.append_buffer(b"owned-append-source").unwrap();
        let mut first_chunk = first_source.compressed_chunk_bytes(0).unwrap().to_vec();
        let first_stored = first_chunk.clone();

        let mut appended = Schunk::new(CParams::default(), DParams::default());
        assert_eq!(
            blosc2_schunk_append_chunk(&mut appended, &first_chunk, false),
            1
        );
        first_chunk[0] ^= 0xff;
        assert_eq!(appended.compressed_chunk_bytes(0).unwrap(), first_stored);
        assert_eq!(appended.decompress_all().unwrap(), b"owned-append-source");
        assert_eq!(
            blosc2_schunk_append_chunk_owned(&mut appended, first_stored),
            2
        );
        assert_eq!(
            appended.decompress_all().unwrap(),
            b"owned-append-sourceowned-append-source"
        );

        let mut second_source = Schunk::new(CParams::default(), DParams::default());
        second_source.append_buffer(b"owned-insert-source").unwrap();
        let mut second_chunk = second_source.compressed_chunk_bytes(0).unwrap().to_vec();
        let second_stored = second_chunk.clone();
        assert_eq!(
            blosc2_schunk_insert_chunk(&mut appended, 0, &second_chunk, false),
            3
        );
        second_chunk[0] ^= 0xff;
        assert_eq!(appended.compressed_chunk_bytes(0).unwrap(), second_stored);
        assert_eq!(
            blosc2_schunk_insert_chunk_owned(&mut appended, 0, second_stored),
            4
        );
        assert_eq!(
            appended.decompress_all().unwrap(),
            b"owned-insert-sourceowned-insert-sourceowned-append-sourceowned-append-source"
        );

        let mut third_source = Schunk::new(CParams::default(), DParams::default());
        third_source.append_buffer(b"owned-update-source").unwrap();
        let mut third_chunk = third_source.compressed_chunk_bytes(0).unwrap().to_vec();
        let third_stored = third_chunk.clone();
        assert_eq!(
            blosc2_schunk_update_chunk(&mut appended, 0, &third_chunk, false),
            4
        );
        third_chunk[0] ^= 0xff;
        assert_eq!(appended.compressed_chunk_bytes(0).unwrap(), third_stored);
        assert_eq!(
            blosc2_schunk_update_chunk_owned(&mut appended, 0, third_stored),
            4
        );
        assert_eq!(
            appended.decompress_all().unwrap(),
            b"owned-update-sourceowned-insert-sourceowned-append-sourceowned-append-source"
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
    fn test_get_chunk_needs_free_tracks_backing_ownership() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("needs-free.b2frame");
        let mut source = Schunk::new(CParams::default(), DParams::default());
        source.append_buffer(b"needs-free").unwrap();
        source.to_file(path.to_str().unwrap()).unwrap();

        let opened = Schunk::open(path.to_str().unwrap()).unwrap();
        let (_, opened_chunk, opened_needs_free) = blosc2_schunk_get_chunk(&opened, 0);
        assert!(opened_needs_free);
        assert!(matches!(opened_chunk.unwrap(), Cow::Owned(_)));

        let frame = source.to_contiguous_frame();
        let owned_frame =
            blosc2_schunk_from_buffer_owned(frame.clone(), frame.len() as i64, false).unwrap();
        let (_, owned_chunk, owned_needs_free) = blosc2_schunk_get_chunk(&owned_frame, 0);
        assert!(!owned_needs_free);
        assert!(matches!(owned_chunk.unwrap(), Cow::Borrowed(_)));

        let mut special = Schunk::new(
            CParams {
                typesize: 1,
                ..Default::default()
            },
            DParams::default(),
        );
        special.fill_special(4, BLOSC2_SPECIAL_ZERO, 4).unwrap();
        let (_, special_chunk, special_needs_free) = blosc2_schunk_get_chunk(&special, 0);
        assert!(!special_needs_free);
        assert!(matches!(special_chunk.unwrap(), Cow::Borrowed(_)));

        let mut plain = Schunk::new(CParams::default(), DParams::default());
        plain.append_buffer(b"plain").unwrap();
        let (_, plain_chunk, plain_needs_free) = blosc2_schunk_get_chunk(&plain, 0);
        assert!(!plain_needs_free);
        assert!(matches!(plain_chunk.unwrap(), Cow::Borrowed(_)));
    }

    #[test]
    fn test_shared_chunk_mutators_refresh_and_publish_backing() {
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_NOFILTER],
            ..Default::default()
        };
        let mut schunk = Schunk::new(cparams.clone(), DParams::default());
        schunk.append_buffer(&[1, 1]).unwrap();
        schunk.append_buffer(&[2, 2]).unwrap();
        let mut sibling = schunk.clone_with_shared_chunks().unwrap();

        sibling.update_chunk(0, &[9, 9]).unwrap();
        assert_eq!(schunk.decompress_chunk(0).unwrap(), vec![9, 9]);

        let mut replacement_source = Schunk::new(cparams, DParams::default());
        replacement_source.append_buffer(&[7, 7]).unwrap();
        schunk.chunks[1] = replacement_source.chunks[0].clone();
        schunk.update_chunk(0, &[8, 8]).unwrap();
        assert_eq!(sibling.decompress_chunk(0).unwrap(), vec![8, 8]);
        assert_eq!(sibling.decompress_chunk(1).unwrap(), vec![7, 7]);

        // A direct edit survives a sibling that writes another chunk first.
        schunk.chunks[1] = replacement_source.chunks[0].clone();
        sibling.update_chunk(1, &[6, 6]).unwrap();
        schunk.chunks[0] = replacement_source.chunks[0].clone();
        assert_eq!(schunk.decompress_chunk(1).unwrap(), vec![6, 6]);
        assert_eq!(schunk.decompress_chunk(0).unwrap(), vec![7, 7]);
        assert_eq!(sibling.decompress_chunk(0).unwrap(), vec![7, 7]);
    }

    #[test]
    fn test_reads_next_to_a_view_compare_only_their_chunks() {
        const NCHUNKS: usize = 20;
        let compressed = |data: &[u8]| {
            let mut schunk = Schunk::new(CParams::default(), DParams::default());
            schunk.append_buffer(data).unwrap();
            schunk.chunks.remove(0)
        };
        let compared = |read: &dyn Fn()| {
            COMPARED_CHUNKS.set(0);
            read();
            COMPARED_CHUNKS.get()
        };
        let mut schunk = Schunk::new(CParams::default(), DParams::default());
        for idx in 0..NCHUNKS {
            schunk.append_buffer(&[idx as u8; 40]).unwrap();
        }
        let view = schunk.clone_with_shared_chunks().unwrap();
        let read = || assert_eq!(schunk.get_slice(210, 40).unwrap()[29..31], [5, 6]);
        assert_eq!(compared(&read), 2);
        let read = || assert_eq!(schunk.decompress_chunk(5).unwrap(), [5; 40]);
        assert_eq!(compared(&read), 1);
        schunk.sync_shared_chunks().unwrap();

        // Reads of this schunk see direct edits at once, also of the size.
        schunk.chunks[3] = compressed(&[33; 50]);
        assert_eq!(schunk.get_slice(4 * 40, 10).unwrap(), [33; 10]);
        assert_eq!(view.decompress_chunk(3).unwrap(), [33; 50]);
        schunk.chunks[7] = compressed(&[77; 40]);
        schunk.decompress_chunk(8).unwrap();
        // Siblings do after a read of that chunk, or a change of any.
        assert_eq!(view.decompress_chunk(7).unwrap(), [7; 40]);
        schunk.update_chunk(8, &[88; 40]).unwrap();
        assert_eq!(view.decompress_chunk(7).unwrap(), [77; 40]);

        // All are compared once more after the last view is gone.
        schunk.chunks[9] = compressed(&[99; 45]);
        drop(view);
        schunk.decompress_chunk(0).unwrap();
        assert!(schunk.has_shared_chunks());
        let read = || assert_eq!(schunk.decompress_chunk(9).unwrap(), [99; 45]);
        assert_eq!(compared(&read), 1);
        schunk.update_chunk(0, &[0; 40]).unwrap();
        assert_eq!(schunk.nbytes, 40 * NCHUNKS as i64 + 10 + 5);
        drop(schunk.clone_with_shared_chunks().unwrap());
        let read = || assert_eq!(schunk.decompress_chunk(5).unwrap(), [5; 40]);
        assert_eq!(compared(&read), NCHUNKS);
        assert!(!schunk.has_shared_chunks());
        assert_eq!(compared(&read), 0);

        // What a view wrote before it was dropped is kept.
        let mut view = schunk.clone_with_shared_chunks().unwrap();
        view.update_chunk(5, &[55; 40]).unwrap();
        drop(view);
        let read = || assert_eq!(schunk.decompress_chunk(5).unwrap(), [55; 40]);
        assert!(compared(&read) <= 1);
        assert!(schunk.has_shared_chunks());

        // After a change of this schunk itself, sharing ends with the last view too.
        let view = schunk.clone_with_shared_chunks().unwrap();
        schunk.update_chunk(5, &[56; 40]).unwrap();
        assert_eq!(view.decompress_chunk(5).unwrap(), [56; 40]);
        drop(view);
        let read = || assert_eq!(schunk.decompress_chunk(5).unwrap(), [56; 40]);
        assert_eq!(compared(&read), NCHUNKS);
        assert!(!schunk.has_shared_chunks());
        assert_eq!(compared(&read), 0);
    }

    #[test]
    fn test_views_come_and_go_while_others_read() {
        let mut schunk = Schunk::new(CParams::default(), DParams::default());
        for idx in 0..8 {
            schunk.append_buffer(&[idx; 40]).unwrap();
        }
        for round in 0..200 {
            let schunk = &schunk.clone();
            let start = &std::sync::Barrier::new(4);
            std::thread::scope(|scope| {
                scope.spawn(move || {
                    start.wait();
                    for value in 0..round % 3 + 1 {
                        let mut view = schunk.clone_with_shared_chunks().unwrap();
                        view.update_chunk(1, &[value; 40]).unwrap();
                        drop(view);
                        assert_eq!(schunk.decompress_chunk(1).unwrap(), [value; 40]);
                    }
                });
                scope.spawn(move || {
                    start.wait();
                    for _ in 0..5 {
                        let view = schunk.clone_with_shared_chunks().unwrap();
                        assert_eq!(view.decompress_chunk(2).unwrap(), [2; 40]);
                    }
                });
                for idx in [3, 4] {
                    scope.spawn(move || {
                        start.wait();
                        for _ in 0..10 {
                            assert_eq!(schunk.decompress_chunk(idx).unwrap(), [idx as u8; 40]);
                        }
                    });
                }
            });
            assert_eq!(schunk.decompress_chunk(1).unwrap(), [round % 3; 40]);
        }
    }

    #[test]
    fn test_shared_chunk_stale_borrow_is_rejected() {
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_NOFILTER],
            ..Default::default()
        };
        let mut schunk = Schunk::new(cparams, DParams::default());
        schunk.append_buffer(&[1, 1]).unwrap();
        let mut sibling = schunk.clone_with_shared_chunks().unwrap();

        sibling.update_chunk(0, &[4, 4]).unwrap();

        assert_eq!(
            schunk.compressed_chunk_bytes(0),
            Err("Chunk backing changed; borrow a fresh Schunk view")
        );
        assert_eq!(
            compress::decompress_chunk(&schunk.compressed_chunk_bytes_owned(0).unwrap()).unwrap(),
            vec![4, 4]
        );
        let (chunk_len, chunk, needs_free) = blosc2_schunk_get_chunk(&schunk, 0);
        assert!(chunk_len > 0);
        assert!(needs_free);
        assert!(matches!(chunk.as_ref().unwrap(), Cow::Owned(_)));
        assert_eq!(
            compress::decompress_chunk(&chunk.unwrap()).unwrap(),
            vec![4, 4]
        );
        assert!(!schunk.lazychunk_for_c(0).unwrap().1);
        assert_eq!(schunk.decompress_chunk(0).unwrap(), vec![4, 4]);

        let detached = schunk.clone();
        assert_eq!(detached.nbytes, 2);
        sibling.update_chunk(0, &[6, 6]).unwrap();
        assert_eq!(detached.decompress_all().unwrap(), [4, 4]);

        // Slices follow chunk sizes that a sibling changed.
        for len in [5usize, 1] {
            let data: Vec<u8> = (1..=len as u8).collect();
            sibling.update_chunk(0, &data).unwrap();
            assert_eq!(schunk.get_slice(len - 1, 1).unwrap(), [len as u8]);
            assert!(schunk.get_slice(len - 1, 2).is_err());
            assert_eq!(schunk.chunk_range_for_byte_slice(0, len), Ok(0..1));
            let mut dest = vec![0; len];
            let code = blosc2_schunk_get_slice_buffer(&schunk, 0, len, &mut dest);
            assert_eq!(code, BLOSC2_ERROR_SUCCESS);
            assert_eq!(dest, data);
        }
    }

    #[test]
    fn test_shared_chunk_validation_uses_active_backing() {
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_NOFILTER],
            ..Default::default()
        };
        let mut schunk = Schunk::new(cparams.clone(), DParams::default());
        schunk.append_vlblocks(&[&[1u8, 2], &[3, 4]]).unwrap();
        let mut sibling = schunk.clone_with_shared_chunks().unwrap();

        let mut regular_source = Schunk::new(cparams, DParams::default());
        regular_source.append_buffer(&[9u8, 9]).unwrap();

        assert_eq!(
            sibling.append_chunk(&regular_source.chunks[0]),
            Err("Cannot mix regular and VL-block chunks")
        );
        assert_eq!(sibling.decompress_vlblock(0, 1).unwrap(), vec![3, 4]);
    }

    #[test]
    fn test_schunk_append_rejects_overflowed_totals() {
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 4,
            splitmode: BLOSC_FORWARD_COMPAT_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let mut schunk = Schunk::new(cparams, DParams::default());
        schunk.nbytes = i64::MAX;

        assert!(schunk.append_buffer(&[1, 2, 3, 4]).is_err());
        assert_eq!(schunk.chunksize, 0);
        assert!(schunk.chunks.is_empty());

        schunk.nbytes = 0;
        schunk.cbytes = i64::MAX;
        assert!(schunk.append_buffer(&[1, 2, 3, 4]).is_err());
        assert_eq!(schunk.nbytes, 0);
        assert_eq!(schunk.chunksize, 0);
        assert!(schunk.chunks.is_empty());
    }

    #[test]
    fn test_schunk_frame_roundtrip() {
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 4,
            splitmode: BLOSC_FORWARD_COMPAT_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let dparams = DParams::default();

        let mut schunk = Schunk::new(cparams, dparams);

        let data: Vec<u8> = (0..5000u32).flat_map(|i| i.to_le_bytes()).collect();
        schunk.append_buffer(&data).unwrap();

        // Serialize to frame
        let frame = schunk.to_contiguous_frame();

        // Deserialize from frame
        let schunk2 = Schunk::from_contiguous_frame(&frame).unwrap();

        assert_eq!(schunk2.nchunks(), 1);
        let decompressed = schunk2.decompress_chunk(0).unwrap();
        assert_eq!(data, decompressed);
    }

    #[test]
    fn test_schunk_frame_roundtrip_matrix() {
        let codecs = vec![
            BLOSC_BLOSCLZ,
            BLOSC_LZ4,
            BLOSC_LZ4HC,
            BLOSC_ZLIB,
            BLOSC_ZSTD,
        ];

        for compcode in codecs {
            let cparams = CParams {
                compcode,
                clevel: 5,
                typesize: 4,
                splitmode: BLOSC_FORWARD_COMPAT_SPLIT,
                filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
                ..Default::default()
            };
            let mut schunk = Schunk::new(cparams, DParams::default());
            let data1: Vec<u8> = (0..4096u32).flat_map(|i| i.to_le_bytes()).collect();
            let data2: Vec<u8> = (4096..8192u32).flat_map(|i| i.to_le_bytes()).collect();
            schunk.append_buffer(&data1).unwrap();
            schunk.append_buffer(&data2).unwrap();

            let frame = schunk.to_contiguous_frame();
            let from_memory = Schunk::from_contiguous_frame(&frame).unwrap();
            assert_eq!(from_memory.nchunks(), 2);
            assert_eq!(from_memory.decompress_chunk(0).unwrap(), data1);
            assert_eq!(from_memory.decompress_chunk(1).unwrap(), data2);

            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join(format!("codec-{compcode}.b2frame"));
            schunk.to_file(path.to_str().unwrap()).unwrap();
            let from_file = Schunk::open(path.to_str().unwrap()).unwrap();
            assert_eq!(from_file.nchunks(), 2);
            assert_eq!(from_file.decompress_chunk(0).unwrap(), data1);
            assert_eq!(from_file.decompress_chunk(1).unwrap(), data2);
        }
    }

    #[test]
    fn test_lazy_schunk_file_backed_roundtrip() {
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 4,
            splitmode: BLOSC_FORWARD_COMPAT_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let mut schunk = Schunk::new(cparams, DParams::default());
        schunk.add_metalayer("codec", b"lz4").unwrap();
        schunk.add_vlmetalayer("owner", b"lazy").unwrap();

        let data1: Vec<u8> = (0..4096u32).flat_map(|i| i.to_le_bytes()).collect();
        let data2: Vec<u8> = (4096..8192u32).flat_map(|i| i.to_le_bytes()).collect();
        let data3: Vec<u8> = (8192..12288u32).flat_map(|i| i.to_le_bytes()).collect();
        schunk.append_buffer(&data1).unwrap();
        schunk.append_buffer(&data2).unwrap();
        schunk.append_buffer(&data3).unwrap();

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("lazy.b2frame");
        schunk.to_file(path.to_str().unwrap()).unwrap();

        let lazy = Schunk::open_lazy_frame(&path).unwrap();
        assert_eq!(lazy.nchunks(), 3);
        assert_eq!(lazy.nbytes, schunk.nbytes);
        assert_eq!(lazy.cbytes, schunk.cbytes);
        assert_eq!(lazy.metalayers[0].content, b"lz4");
        assert_eq!(lazy.vlmetalayers[0].content, b"lazy");
        assert_eq!(lazy.chunk_refs().len(), 3);
        assert!(lazy
            .chunk_refs()
            .windows(2)
            .all(|pair| pair[0].offset + pair[0].cbytes as u64 == pair[1].offset));

        assert_eq!(lazy.decompress_chunk(0).unwrap(), data1);
        assert_eq!(lazy.decompress_chunk(2).unwrap(), data3);

        let start = data1.len() - 8;
        let len = 24;
        let expected: Vec<u8> = data1[data1.len() - 8..]
            .iter()
            .chain(data2[..16].iter())
            .copied()
            .collect();
        assert_eq!(lazy.get_slice(start, len).unwrap(), expected);
        assert_eq!(lazy.chunk_range_for_byte_slice(start, len).unwrap(), 0..2);
        assert!(lazy.decompress_chunk(-1).is_err());
        assert!(lazy.get_slice(schunk.nbytes as usize, 1).is_err());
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
    fn test_frame_len_matches_serialized_frame_size() {
        let empty = Schunk::new(CParams::default(), DParams::default());
        assert_eq!(
            empty.serialized_frame_len().unwrap(),
            empty.to_contiguous_frame().len() as i64
        );
        assert_eq!(empty.frame_len().unwrap(), 0);
        assert_eq!(blosc2_schunk_frame_len(&empty), 0);

        let mut schunk = Schunk::new(CParams::default(), DParams::default());
        schunk.append_buffer(b"payload").unwrap();
        assert_eq!(
            schunk.serialized_frame_len().unwrap(),
            schunk.to_contiguous_frame().len() as i64
        );
        assert_eq!(
            schunk.frame_len().unwrap(),
            schunk.cbytes + schunk.nchunks() * std::mem::size_of::<i64>() as i64
        );
        assert_eq!(
            blosc2_schunk_frame_len(&schunk),
            schunk.cbytes + schunk.nchunks() * std::mem::size_of::<i64>() as i64
        );

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("frame-len.b2frame");
        let written = schunk
            .write_contiguous_frame_file_len(path.to_str().unwrap())
            .unwrap();
        assert_eq!(written, schunk.serialized_frame_len().unwrap());
        assert_eq!(written as u64, std::fs::metadata(&path).unwrap().len());
        let opened = Schunk::open(path.to_str().unwrap()).unwrap();
        assert_eq!(opened.frame_len().unwrap(), written);
        assert_eq!(blosc2_schunk_frame_len(&opened), written);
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

    fn frame_mutation_seed() -> Schunk {
        let mut schunk = Schunk::new(CParams::default(), DParams::default());
        schunk.append_buffer(b"alpha").unwrap();
        schunk.append_buffer(b"bravo").unwrap();
        schunk.append_buffer(b"charlie").unwrap();
        schunk.add_metalayer("fixed", b"oldmeta").unwrap();
        schunk.add_vlmetalayer("vl", b"old-vl").unwrap();
        schunk
    }

    fn mutate_opened_frame_schunk(schunk: &mut Schunk) {
        schunk.append_buffer(b"delta").unwrap();
        schunk.insert_buffer(1, b"insert").unwrap();
        schunk.update_chunk(2, b"BRAVO").unwrap();
        schunk.delete_chunk(0).unwrap();
        schunk.reorder_chunks(&[2, 0, 1, 3]).unwrap();
        schunk.update_metalayer("fixed", b"newmeta").unwrap();
        schunk.update_vlmetalayer("vl", b"new-vl").unwrap();
    }

    fn assert_opened_frame_mutations_persisted(restored: Schunk) {
        assert_eq!(
            restored.decompress_all().unwrap(),
            b"charlieinsertBRAVOdelta"
        );
        assert_eq!(restored.nchunks(), 4);
        assert_eq!(restored.metalayer("fixed"), Some(&b"newmeta"[..]));
        assert_eq!(restored.vlmetalayer("vl"), Some(&b"new-vl"[..]));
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
    fn test_opened_sparse_frame_mutations_persist() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("attached-sparse.b2frame");
        frame_mutation_seed().write_sparse_frame_dir(&path).unwrap();

        let mut opened = Schunk::open_sparse_frame(&path).unwrap();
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
    fn test_opened_sparse_frame_mutations_rewrite_duplicate_ids_and_stale_files() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("attached-duplicate-sparse.b2frame");
        let chunk = b"same-sparse-data".repeat(4);
        let left = b"left-sparse-data".repeat(4);
        let middle = b"mid-sparse-data!".repeat(4);
        let mut schunk = Schunk::new(CParams::default(), DParams::default());
        schunk.append_buffer(&chunk).unwrap();
        schunk.append_buffer(&chunk).unwrap();
        schunk.write_sparse_frame_dir(&path).unwrap();

        let rewrite_sparse_offsets = |offsets: &[u64]| {
            let index_path = path.join("chunks.b2frame");
            let index = std::fs::read(&index_path).unwrap();
            let header_size = i32::from_be_bytes(index[11..15].try_into().unwrap()) as usize;
            let frame_size = u64::from_be_bytes(index[16..24].try_into().unwrap()) as usize;
            let offsets_header = ChunkHeader::read(&index[header_size..]).unwrap();
            let old_offsets_end = header_size + offsets_header.cbytes as usize;
            let mut offsets_payload = Vec::with_capacity(offsets.len() * 8);
            for &offset in offsets {
                offsets_payload.extend_from_slice(&offset.to_le_bytes());
            }
            let offsets_chunk = frame::build_offsets_chunk(&offsets_payload);
            let mut rewritten = index[..header_size].to_vec();
            rewritten.extend_from_slice(&offsets_chunk);
            rewritten.extend_from_slice(&index[old_offsets_end..frame_size]);
            let rewritten_len = rewritten.len() as u64;
            rewritten[16..24].copy_from_slice(&rewritten_len.to_be_bytes());
            std::fs::write(index_path, rewritten).unwrap();
        };

        rewrite_sparse_offsets(&[1, 1]);
        std::fs::write(
            path.join("00000002.chunk"),
            schunk.compressed_chunk_bytes(0).unwrap(),
        )
        .unwrap();

        let mut opened = Schunk::open_sparse_frame(&path).unwrap();
        assert_eq!(
            blosc2_frame_get_offsets(&opened),
            (BLOSC2_ERROR_SUCCESS, Some(vec![1, 1]))
        );
        assert_eq!(
            opened.decompress_all().unwrap(),
            [chunk.as_slice(), chunk.as_slice()].concat()
        );

        opened.update_chunk(0, &left).unwrap();
        opened.insert_buffer(1, &middle).unwrap();
        opened.delete_chunk(2).unwrap();
        opened.reorder_chunks(&[1, 0]).unwrap();

        // Updating chunk 0 moved chunk 1 off the ID they shared.
        assert!(path.join("00000001.chunk").is_file());
        assert!(!path.join("00000002.chunk").exists());
        assert!(path.join("00000003.chunk").is_file());
        let index = std::fs::read(path.join("chunks.b2frame")).unwrap();
        assert_eq!(frame_offsets_from_bytes(&index, 0), vec![3, 1]);
        let expected = [middle.as_slice(), left.as_slice()].concat();
        assert_eq!(
            Schunk::open_sparse_frame(&path)
                .unwrap()
                .decompress_all()
                .unwrap(),
            expected
        );
        assert_eq!(
            Schunk::open_lazy_sparse_frame(&path)
                .unwrap()
                .decompress_all()
                .unwrap(),
            expected
        );
    }

    #[test]
    fn test_lazy_open_defers_later_chunk_payload_validation() {
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 4,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let mut schunk = Schunk::new(cparams, DParams::default());
        let first: Vec<u8> = (0..4096u32).flat_map(|i| i.to_le_bytes()).collect();
        let second: Vec<u8> = (4096..8192u32).flat_map(|i| i.to_le_bytes()).collect();
        schunk.append_buffer(&first).unwrap();
        schunk.append_buffer(&second).unwrap();

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("lazy-corrupt.b2frame");
        schunk.to_file(path.to_str().unwrap()).unwrap();
        let refs = Schunk::open_lazy_frame(&path)
            .unwrap()
            .chunk_refs()
            .to_vec();

        let mut frame = std::fs::read(&path).unwrap();
        let corrupt_pos = refs[1].offset as usize + BLOSC_EXTENDED_HEADER_LENGTH;
        frame[corrupt_pos] ^= 0x5a;
        std::fs::write(&path, frame).unwrap();

        let lazy = Schunk::open_lazy_frame(&path).unwrap();
        assert_eq!(lazy.decompress_chunk(0).unwrap(), first);
        assert_ne!(lazy.decompress_chunk(1).unwrap_or_default(), second);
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
    fn test_sparse_frame_directory_roundtrip() {
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 4,
            splitmode: BLOSC_FORWARD_COMPAT_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let mut schunk = Schunk::new(cparams.clone(), DParams::default());
        schunk.add_metalayer("kind", b"sframe").unwrap();
        schunk.add_vlmetalayer("owner", b"rust").unwrap();
        let chunks: Vec<Vec<u8>> = (0..3)
            .map(|chunk| {
                (0..1024u32)
                    .flat_map(|i| (i + chunk * 1024).to_le_bytes())
                    .collect()
            })
            .collect();
        for chunk in &chunks {
            schunk.append_buffer(chunk).unwrap();
        }
        let zero_chunk = vec![0u8; chunks[0].len()];
        schunk.append_buffer(&zero_chunk).unwrap();
        let special_header = ChunkHeader::read(schunk.compressed_chunk_bytes(3).unwrap()).unwrap();
        assert_eq!(special_header.special_type(), BLOSC2_SPECIAL_ZERO);

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("array.b2frame");
        schunk.write_sparse_frame_dir(&path).unwrap();
        assert!(path.join("chunks.b2frame").is_file());
        assert!(path.join("00000000.chunk").is_file());
        assert!(path.join("00000001.chunk").is_file());
        assert!(path.join("00000002.chunk").is_file());
        assert!(!path.join("00000003.chunk").exists());

        let restored = Schunk::open_sparse_frame(&path).unwrap();
        let restored_cbytes: i64 = (0..3)
            .map(|idx| {
                ChunkHeader::read(restored.compressed_chunk_bytes(idx).unwrap())
                    .unwrap()
                    .cbytes as i64
            })
            .sum();
        assert_eq!(restored.cbytes, restored_cbytes);
        assert_eq!(restored.metalayer("kind"), Some(&b"sframe"[..]));
        assert_eq!(restored.vlmetalayer("owner"), Some(&b"rust"[..]));
        for (idx, expected) in chunks.iter().enumerate() {
            assert_eq!(
                restored.decompress_chunk(idx as i64).unwrap(),
                expected.as_slice()
            );
        }
        assert_eq!(restored.decompress_chunk(3).unwrap(), zero_chunk);
        let restored_special =
            ChunkHeader::read(restored.compressed_chunk_bytes(3).unwrap()).unwrap();
        assert_eq!(restored_special.special_type(), BLOSC2_SPECIAL_ZERO);

        let opened = Schunk::open(path.to_str().unwrap()).unwrap();
        assert_eq!(
            opened.decompress_all().unwrap(),
            schunk.decompress_all().unwrap()
        );

        let lazy = Schunk::open_lazy_sparse_frame(&path).unwrap();
        assert_eq!(lazy.nchunks(), 4);
        assert_eq!(lazy.chunk_refs()[1].offset, 1);
        assert_eq!(
            lazy.chunk_refs()[3].offset,
            frame::encoded_special_offset(BLOSC2_SPECIAL_ZERO)
        );
        assert_eq!(lazy.chunk_refs()[3].special, Some(BLOSC2_SPECIAL_ZERO));
        assert!(lazy.chunk_refs()[3].cbytes > 0);
        assert_eq!(lazy.decompress_chunk(2).unwrap(), chunks[2]);
        assert_eq!(lazy.get_slice(chunks[0].len() - 4, 12).unwrap(), {
            let mut expected = Vec::new();
            expected.extend_from_slice(&chunks[0][chunks[0].len() - 4..]);
            expected.extend_from_slice(&chunks[1][..8]);
            expected
        });

        let mut replacement = Schunk::new(cparams, DParams::default());
        replacement.add_metalayer("kind", b"new").unwrap();
        replacement.append_buffer(b"replacement").unwrap();
        replacement.write_sparse_frame_dir(&path).unwrap();
        assert!(path.join("chunks.b2frame").is_file());
        assert!(path.join("00000000.chunk").is_file());
        assert!(!path.join("00000001.chunk").exists());
        assert!(!path.join("00000002.chunk").exists());

        let overwritten = Schunk::open_sparse_frame(&path).unwrap();
        assert_eq!(overwritten.nchunks(), 1);
        assert_eq!(overwritten.metalayer("kind"), Some(&b"new"[..]));
        assert_eq!(overwritten.decompress_all().unwrap(), b"replacement");
    }

    #[test]
    fn test_sparse_frame_publish_failure_leaves_existing_frame_intact() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("atomic-sframe.b2frame");

        let mut original = Schunk::new(CParams::default(), DParams::default());
        original.append_buffer(b"original").unwrap();
        original.write_sparse_frame_dir(&path).unwrap();

        for attempt in 0..1000u32 {
            let name = format!(".atomic-sframe.b2frame.old.{attempt}");
            std::fs::create_dir(dir.path().join(name)).unwrap();
        }

        let mut replacement = Schunk::new(CParams::default(), DParams::default());
        replacement.append_buffer(b"replacement").unwrap();
        let err = replacement.write_sparse_frame_dir(&path).unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::AlreadyExists);

        let restored = Schunk::open_sparse_frame(&path).unwrap();
        assert_eq!(restored.decompress_all().unwrap(), b"original");
        assert_eq!(
            Schunk::open_lazy_sparse_frame(&path)
                .unwrap()
                .decompress_all()
                .unwrap(),
            b"original"
        );
    }

    #[test]
    fn test_sparse_frame_accepts_duplicate_and_rejects_wrapped_chunk_ids() {
        let mut schunk = Schunk::new(
            CParams {
                compcode: BLOSC_LZ4,
                clevel: 5,
                typesize: 1,
                splitmode: BLOSC_FORWARD_COMPAT_SPLIT,
                filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
                ..Default::default()
            },
            DParams::default(),
        );
        let chunk = b"same sparse chunk payload".repeat(8);
        schunk.append_buffer(&chunk).unwrap();
        schunk.append_buffer(&chunk).unwrap();

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("sparse-id-validation.b2frame");
        schunk.write_sparse_frame_dir(&path).unwrap();

        let rewrite_sparse_offsets = |offsets: &[u64]| {
            let index_path = path.join("chunks.b2frame");
            let index = std::fs::read(&index_path).unwrap();
            let header_size = i32::from_be_bytes(index[11..15].try_into().unwrap()) as usize;
            let frame_size = u64::from_be_bytes(index[16..24].try_into().unwrap()) as usize;
            let offsets_header = ChunkHeader::read(&index[header_size..]).unwrap();
            let old_offsets_end = header_size + offsets_header.cbytes as usize;
            let mut offsets_payload = Vec::with_capacity(offsets.len() * 8);
            for &offset in offsets {
                offsets_payload.extend_from_slice(&offset.to_le_bytes());
            }
            let offsets_chunk = frame::build_offsets_chunk(&offsets_payload);
            let mut rewritten = index[..header_size].to_vec();
            rewritten.extend_from_slice(&offsets_chunk);
            rewritten.extend_from_slice(&index[old_offsets_end..frame_size]);
            let rewritten_len = rewritten.len() as u64;
            rewritten[16..24].copy_from_slice(&rewritten_len.to_be_bytes());
            std::fs::write(index_path, rewritten).unwrap();
        };

        rewrite_sparse_offsets(&[0, 0]);
        let duplicated = Schunk::open_sparse_frame(&path).unwrap();
        assert_eq!(duplicated.decompress_chunk(0).unwrap(), chunk);
        assert_eq!(duplicated.decompress_chunk(1).unwrap(), chunk);
        assert_eq!(
            blosc2_frame_get_offsets(&duplicated),
            (BLOSC2_ERROR_SUCCESS, Some(vec![0, 0]))
        );
        let mut mutated = duplicated.clone();
        mutated.append_buffer(&chunk).unwrap();
        assert_eq!(mutated.nchunks(), 3);
        let (mutated_offsets_rc, mutated_offsets) = blosc2_frame_get_offsets(&mutated);
        assert_eq!(mutated_offsets_rc, BLOSC2_ERROR_SUCCESS);
        assert_eq!(mutated_offsets, Some(vec![0, 2, 1]));

        rewrite_sparse_offsets(&[0x1_0000_0000, 0x1_0000_0000]);
        let eager_err = match Schunk::open_sparse_frame(&path) {
            Ok(_) => panic!("wrapped sparse chunk ID should be rejected"),
            Err(err) => err,
        };
        assert!(
            eager_err.contains("sparse chunk ID exceeds filename space"),
            "{eager_err}"
        );
        let lazy_err = match Schunk::open_lazy_sparse_frame(&path) {
            Ok(_) => panic!("wrapped sparse chunk ID should be rejected"),
            Err(err) => err,
        };
        assert!(
            lazy_err.contains("sparse chunk ID exceeds filename space"),
            "{lazy_err}"
        );
    }

    #[test]
    fn test_sparse_chunk_files_ignore_trailing_bytes() {
        let mut schunk = Schunk::new(CParams::default(), DParams::default());
        schunk.append_buffer(b"first payload").unwrap();
        schunk.append_buffer(b"second payload").unwrap();

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("trailing-sframe.b2frame");
        schunk.write_sparse_frame_dir(&path).unwrap();
        let chunk_path = path.join("00000001.chunk");
        let mut chunk = std::fs::read(&chunk_path).unwrap();
        chunk.extend_from_slice(b"trailing chunk bytes");
        std::fs::write(&chunk_path, chunk).unwrap();

        let eager = Schunk::open_sparse_frame(&path).unwrap();
        let lazy = Schunk::open_lazy_sparse_frame(&path).unwrap();
        assert_eq!(
            eager.decompress_all().unwrap(),
            schunk.decompress_all().unwrap()
        );
        assert_eq!(
            lazy.decompress_all().unwrap(),
            schunk.decompress_all().unwrap()
        );
    }

    #[test]
    fn test_sparse_frame_rejects_mismatched_declared_cbytes() {
        let mut schunk = Schunk::new(CParams::default(), DParams::default());
        schunk.append_buffer(b"first payload").unwrap();
        schunk.append_buffer(b"second payload").unwrap();

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("bad-cbytes-sframe.b2frame");
        schunk.write_sparse_frame_dir(&path).unwrap();

        let index_path = path.join("chunks.b2frame");
        let mut index = std::fs::read(&index_path).unwrap();
        let cbytes = i64::from_be_bytes(index[39..47].try_into().unwrap());
        index[39..47].copy_from_slice(&(cbytes - 1).to_be_bytes());
        std::fs::write(&index_path, index).unwrap();

        assert_eq!(
            Schunk::open_sparse_frame(&path).err(),
            Some("Invalid frame: chunk cbytes total does not match frame".to_string())
        );
        assert_eq!(
            Schunk::open_lazy_sparse_frame(&path).err(),
            Some("Invalid frame: chunk cbytes total does not match frame".to_string())
        );
    }

    #[test]
    fn test_variable_frame_written_by_c_with_stale_nbytes() {
        // Written by C: append 40 zeros as a special chunk and 40 bytes, insert
        // 7 bytes at 1, update chunk 0. The header says 127 bytes instead of 87.
        const FRAME: &str = concat!(
            "9ea862326672616d6500d200000061cf00000000000001a3a453005003d3000000000000007fd300",
            "000000000000e7d200000001d200000000d200000000d10001d10001c2d806000000000001000000",
            "0000000000000093cd0007de0000dc00000501070128000000280000004800000000000000000100",
            "0000000000000000006162636465666768696a6b6c6d6e6f707172737475767778797a3031323334",
            "35363738394142434405010701070000000700000027000000000000000001000000000000000000",
            "00616263646566670501150128000000070000007800000000000000000100000000000000000000",
            "38000000430000004e00000059000000640000006f000000070000006368756e6b20740700000068",
            "617420726570070000006c616365732074070000006865207a65726f07000000732c203430206205",
            "000000797465732e0501070818000000180000003800000000000000000100000000000000000000",
            "6f0000000000000048000000000000000000000000000000940193cd0006de0000dc0000ce000000",
            "23d80000000000000000000000000000000000",
        );
        let mut frame: Vec<u8> = (0..FRAME.len())
            .step_by(2)
            .map(|pos| u8::from_str_radix(&FRAME[pos..pos + 2], 16).unwrap())
            .collect();
        let expected: &[u8] = b"chunk that replaces the zeros, 40 bytes.abcdefg\
            abcdefghijklmnopqrstuvwxyz0123456789ABCD";

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("stale.b2frame");
        std::fs::write(&path, &frame).unwrap();
        let eager = Schunk::open(path.to_str().unwrap()).unwrap();
        let lazy = Schunk::open_lazy_frame(&path).unwrap();
        assert_eq!((eager.nbytes, lazy.nbytes), (87, 87));
        assert_eq!(eager.decompress_all().unwrap(), expected);
        assert_eq!(lazy.decompress_all().unwrap(), expected);

        // C never leaves a total that is too small.
        frame[30..38].copy_from_slice(&86i64.to_be_bytes());
        std::fs::write(&path, &frame).unwrap();
        assert!(Schunk::from_contiguous_frame(&frame).is_err());
        assert!(Schunk::open_lazy_frame(&path).is_err());
    }

    #[test]
    fn test_variable_sparse_frame_accepts_stale_c_totals() {
        let mut schunk = Schunk::new(CParams::default(), DParams::default());
        schunk.append_buffer(b"first payload").unwrap();
        schunk.append_buffer(b"second payload").unwrap();

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("stale.b2sdir");
        schunk.write_sparse_frame_dir(&path).unwrap();
        let index_path = path.join("chunks.b2frame");
        let mut index = std::fs::read(&index_path).unwrap();
        index[30..38].copy_from_slice(&(schunk.nbytes + 100).to_be_bytes());
        index[39..47].copy_from_slice(&(schunk.cbytes + 50).to_be_bytes());
        std::fs::write(&index_path, index).unwrap();

        let eager = Schunk::open_sparse_frame(&path).unwrap();
        let lazy = Schunk::open_lazy_sparse_frame(&path).unwrap();
        assert_eq!((eager.nbytes, eager.cbytes), (27, schunk.cbytes));
        assert_eq!((lazy.nbytes, lazy.cbytes), (27, schunk.cbytes));
        assert_eq!(
            eager.decompress_all().unwrap(),
            b"first payloadsecond payload"
        );
        assert_eq!(
            lazy.decompress_all().unwrap(),
            b"first payloadsecond payload"
        );
    }

    #[test]
    fn test_frame_rejects_memcpyed_vlblock_chunk_with_huge_block_count() {
        let mut schunk = Schunk::new(CParams::default(), DParams::default());
        schunk
            .append_vlblocks(&[&[1u8; 40][..], &[2u8; 50][..]])
            .unwrap();
        let mut frame = schunk.to_contiguous_frame();
        let pos = i32::from_be_bytes(frame[11..15].try_into().unwrap()) as usize;
        let nbytes = schunk.cbytes as i32 - BLOSC_EXTENDED_HEADER_LENGTH as i32;
        frame[pos + BLOSC2_CHUNK_FLAGS] |= BLOSC_MEMCPYED;
        frame[pos + 4..pos + 8].copy_from_slice(&nbytes.to_le_bytes());
        frame[pos + 8..pos + 12].copy_from_slice(&268_000_000i32.to_le_bytes());
        frame[25] |= FRAME_VARIABLE_CHUNKS;
        frame[30..38].copy_from_slice(&i64::from(nbytes).to_be_bytes());
        frame[58..62].copy_from_slice(&0i32.to_be_bytes());

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("huge-block-count.b2frame");
        std::fs::write(&path, &frame).unwrap();
        let expected = Some("Invalid frame: chunk too small for block table".to_string());
        assert_eq!(Schunk::open_lazy_frame(&path).err(), expected);
        assert_eq!(Schunk::from_contiguous_frame(&frame).err(), expected);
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
            assert_eq!(eager.compressed_chunk_bytes(0).unwrap(), expected);
            assert_eq!(lazy.compressed_chunk_bytes(0).unwrap(), expected);
            assert_eq!(lazy.lazy_chunk(0).unwrap(), expected);
        }
    }

    #[test]
    fn test_frame_roundtrip_preserves_splitmode() {
        for splitmode in [
            BLOSC_ALWAYS_SPLIT,
            BLOSC_NEVER_SPLIT,
            BLOSC_AUTO_SPLIT,
            BLOSC_FORWARD_COMPAT_SPLIT,
        ] {
            let cparams = CParams {
                compcode: BLOSC_LZ4,
                clevel: 5,
                typesize: 1,
                splitmode,
                filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
                ..Default::default()
            };
            let mut schunk = Schunk::new(cparams, DParams::default());
            schunk.append_buffer(b"splitmode payload").unwrap();

            let frame = schunk.to_contiguous_frame();
            let restored = Schunk::from_contiguous_frame(&frame).unwrap();
            assert_eq!(restored.cparams.splitmode, splitmode);

            let dir = tempfile::tempdir().unwrap();
            let frame_path = dir.path().join("splitmode.b2frame");
            std::fs::write(&frame_path, &frame).unwrap();
            let lazy = Schunk::open_lazy_frame(&frame_path).unwrap();
            assert_eq!(lazy.cparams.splitmode, splitmode);

            let sframe_path = dir.path().join("splitmode-sframe.b2frame");
            schunk.write_sparse_frame_dir(&sframe_path).unwrap();
            let restored = Schunk::open_sparse_frame(&sframe_path).unwrap();
            assert_eq!(restored.cparams.splitmode, splitmode);
            let lazy = Schunk::open_lazy_sparse_frame(&sframe_path).unwrap();
            assert_eq!(lazy.cparams.splitmode, splitmode);
        }
    }

    #[test]
    fn test_vlblocks_schunk_frame_roundtrip() {
        let _lock = lock_recovering(&LAST_NCHUNK_LOCK);
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            nthreads: 4,
            ..Default::default()
        };
        let mut schunk = Schunk::new(cparams.clone(), DParams::default());
        let blocks: [&[u8]; 3] = [b"red\0", b"green-green\0", b"blue-blue-blue-blue\0"];
        schunk.append_vlblocks(&blocks).unwrap();
        let mut vl_c = Schunk::new(cparams, DParams::default());
        assert_eq!(
            blosc2_schunk_append_vlblocks_c(&mut vl_c, &blocks, &[4, 12, 20], 3),
            1
        );
        assert_eq!(
            blosc2_schunk_append_vlblocks_c(&mut vl_c, &blocks, &[4, 12, 99], 3),
            i64::from(BLOSC2_ERROR_INVALID_PARAM)
        );
        let mut vl_block_dest = vec![0u8; 16];
        assert_eq!(
            blosc2_schunk_decompress_vlblock_c(&vl_c, 0, 1, &mut vl_block_dest, 16),
            b"green-green\0".len() as i32
        );
        assert_eq!(&vl_block_dest[..b"green-green\0".len()], b"green-green\0");
        assert_eq!(
            blosc2_schunk_decompress_vlblock_c(&vl_c, 0, -1, &mut vl_block_dest, 16),
            BLOSC2_ERROR_INVALID_PARAM
        );
        assert_eq!(
            blosc2_schunk_decompress_vlblock_c(&vl_c, 0, 1, &mut vl_block_dest, 4),
            BLOSC2_ERROR_WRITE_BUFFER
        );
        let (vl_rc, vl_block, vl_size) = blosc2_schunk_get_vlblock(&vl_c, 0, 1);
        assert_eq!(vl_rc, b"green-green\0".len() as i32);
        assert_eq!(vl_size, b"green-green\0".len() as i32);
        assert_eq!(vl_block.unwrap(), b"green-green\0");
        assert_eq!(
            blosc2_schunk_get_vlblock(&vl_c, 0, -1).0,
            BLOSC2_ERROR_INVALID_PARAM
        );
        assert_eq!(schunk.nchunks(), 1);
        assert_eq!(schunk.chunksize, 0);
        assert!(schunk.append_buffer(b"regular").is_err());
        assert_eq!(
            schunk.decompress_chunk(0).unwrap(),
            b"red\0green-green\0blue-blue-blue-blue\0"
        );
        assert_eq!(
            schunk.set_slice(0, b"RED"),
            Err("Cannot set byte slices on VL-block chunks")
        );
        assert_eq!(schunk.decompress_vlblock(0, 0).unwrap(), b"red\0");
        assert_eq!(schunk.decompress_vlblock(0, 1).unwrap(), b"green-green\0");
        assert_eq!(
            schunk.decompress_vlblock(0, 2).unwrap(),
            b"blue-blue-blue-blue\0"
        );
        assert!(schunk.decompress_vlblock(0, 3).is_err());
        schunk.dparams.postfilter = Some(record_postfilter_nchunk);
        LAST_POSTFILTER_NCHUNK.store(-99, AtomicOrdering::SeqCst);
        assert_eq!(schunk.decompress_vlblock(0, 1).unwrap(), b"green-green\0");
        assert_eq!(LAST_POSTFILTER_NCHUNK.load(AtomicOrdering::SeqCst), 0);
        schunk.dparams.postfilter = None;

        let frame = schunk.to_contiguous_frame();
        assert_ne!(frame[25] & FRAME_VL_BLOCKS, 0);
        assert_eq!(frame[25] & FRAME_VARIABLE_CHUNKS, 0);
        assert_eq!(frame[25] & 0x0F, BLOSC2_VERSION_FRAME_FORMAT);
        assert_eq!(
            i32::from_be_bytes(frame[58..62].try_into().unwrap()) as usize,
            b"red\0green-green\0blue-blue-blue-blue\0".len()
        );

        let restored = Schunk::from_contiguous_frame(&frame).unwrap();
        assert_eq!(
            restored.decompress_chunk(0).unwrap(),
            schunk.decompress_chunk(0).unwrap()
        );
        assert_eq!(restored.decompress_vlblock(0, 1).unwrap(), b"green-green\0");
        assert!(ChunkHeader::read(&restored.chunks[0]).unwrap().vl_blocks());

        let mut regular = Schunk::new(CParams::default(), DParams::default());
        regular.append_buffer(b"regular").unwrap();
        assert_eq!(
            regular.decompress_vlblock(0, 0),
            Err("Schunk does not contain VL-block chunks")
        );

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("vlblocks.b2frame");
        schunk.to_file(path.to_str().unwrap()).unwrap();
        let lazy = Schunk::open_lazy_frame(&path).unwrap();
        assert_eq!(
            lazy.decompress_chunk(0).unwrap(),
            b"red\0green-green\0blue-blue-blue-blue\0"
        );
        assert_eq!(
            lazy.decompress_vlblock(0, 2).unwrap(),
            b"blue-blue-blue-blue\0"
        );
        assert!(lazy.decompress_vlblock(0, 3).is_err());

        let sframe_dir = dir.path().join("vlblocks-sframe.b2frame");
        schunk.write_sparse_frame_dir(&sframe_dir).unwrap();
        let restored = Schunk::open_sparse_frame(&sframe_dir).unwrap();
        assert_eq!(
            restored.decompress_chunk(0).unwrap(),
            b"red\0green-green\0blue-blue-blue-blue\0"
        );
        let lazy = Schunk::open_lazy_sparse_frame(&sframe_dir).unwrap();
        assert_eq!(
            lazy.decompress_chunk(0).unwrap(),
            b"red\0green-green\0blue-blue-blue-blue\0"
        );
        assert_eq!(lazy.decompress_vlblock(0, 0).unwrap(), b"red\0");

        let mut variable = Schunk::new(
            CParams {
                compcode: BLOSC_LZ4,
                clevel: 5,
                typesize: 1,
                ..Default::default()
            },
            DParams::default(),
        );
        variable.append_vlblocks(&[b"one".as_slice()]).unwrap();
        variable
            .append_vlblocks(&[b"longer".as_slice(), b"chunk".as_slice()])
            .unwrap();
        let frame = variable.to_contiguous_frame();
        assert_ne!(frame[25] & FRAME_VL_BLOCKS, 0);
        assert_ne!(frame[25] & FRAME_VARIABLE_CHUNKS, 0);
        assert_eq!(i32::from_be_bytes(frame[58..62].try_into().unwrap()), 0);
    }

    #[test]
    fn test_vlblock_insert_update_helpers() {
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            ..Default::default()
        };
        let mut schunk = Schunk::new(cparams, DParams::default());
        schunk
            .append_vlblocks(&[b"alpha".as_slice(), b"bravo".as_slice()])
            .unwrap();
        assert_eq!(
            schunk
                .insert_vlblocks(0, &[b"zero".as_slice(), b"one".as_slice()])
                .unwrap(),
            2
        );
        assert_eq!(
            schunk
                .update_vlblocks(1, &[b"charlie".as_slice(), b"delta".as_slice()])
                .unwrap(),
            2
        );
        assert_eq!(schunk.decompress_vlblock(0, 0).unwrap(), b"zero");
        assert_eq!(schunk.decompress_vlblock(0, 1).unwrap(), b"one");
        assert_eq!(schunk.decompress_vlblock(1, 0).unwrap(), b"charlie");
        assert_eq!(schunk.decompress_vlblock(1, 1).unwrap(), b"delta");
        assert_eq!(
            schunk.insert_vlblocks(3, &[b"out".as_slice()]),
            Err("Chunk index out of range")
        );

        let mut regular = Schunk::new(CParams::default(), DParams::default());
        regular.append_buffer(b"regular").unwrap();
        assert_eq!(
            regular.insert_vlblocks(0, &[b"vl".as_slice()]),
            Err("Cannot mix regular and VL-block chunks")
        );
        assert_eq!(
            regular.update_vlblocks(0, &[b"vl".as_slice()]),
            Err("Schunk does not contain VL-block chunks")
        );
    }

    #[test]
    fn test_c_style_vlblock_insert_update_adapters() {
        let mut schunk = Schunk::new(
            CParams {
                compcode: BLOSC_LZ4,
                clevel: 5,
                typesize: 1,
                ..Default::default()
            },
            DParams::default(),
        );
        let first: [&[u8]; 1] = [b"first-full"];
        assert_eq!(
            blosc2_schunk_append_vlblocks_c(&mut schunk, &first, &[5], 1),
            1
        );
        let inserted: [&[u8]; 2] = [b"inserted-a", b"inserted-b"];
        assert_eq!(
            blosc2_schunk_insert_vlblocks_c(&mut schunk, 0, &inserted, &[10, 10], 2),
            2
        );
        let updated: [&[u8]; 1] = [b"updated"];
        assert_eq!(
            blosc2_schunk_update_vlblocks_c(&mut schunk, 1, &updated, &[7], 1),
            2
        );
        assert_eq!(schunk.decompress_vlblock(0, 0).unwrap(), b"inserted-a");
        assert_eq!(schunk.decompress_vlblock(0, 1).unwrap(), b"inserted-b");
        assert_eq!(schunk.decompress_vlblock(1, 0).unwrap(), b"updated");
        assert_eq!(
            blosc2_schunk_insert_vlblocks_c(&mut schunk, 3, &updated, &[7], 1),
            i64::from(BLOSC2_ERROR_INVALID_PARAM)
        );
        assert_eq!(
            blosc2_schunk_update_vlblocks_c(&mut schunk, 0, &updated, &[99], 1),
            i64::from(BLOSC2_ERROR_INVALID_PARAM)
        );
    }

    #[test]
    fn test_frame_writer_derives_totals_from_chunks() {
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 4,
            splitmode: BLOSC_FORWARD_COMPAT_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let mut schunk = Schunk::new(cparams, DParams::default());
        let data: Vec<u8> = (0..5000u32).flat_map(|i| i.to_le_bytes()).collect();
        schunk.append_buffer(&data).unwrap();

        schunk.nbytes = 1;
        schunk.cbytes = 1;
        schunk.chunksize = 1;

        let frame = schunk.to_contiguous_frame();
        let schunk2 = Schunk::from_contiguous_frame(&frame).unwrap();

        assert_eq!(schunk2.nbytes, data.len() as i64);
        assert_eq!(schunk2.cbytes, schunk.chunks[0].len() as i64);
        assert_eq!(schunk2.chunksize, data.len());
        assert_eq!(schunk2.decompress_chunk(0).unwrap(), data);
    }

    #[test]
    fn test_schunk_metalayers_roundtrip_in_frame() {
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            splitmode: BLOSC_FORWARD_COMPAT_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let mut schunk = Schunk::new(cparams, DParams::default());
        schunk.append_buffer(b"payload").unwrap();

        assert_eq!(
            schunk.add_metalayer_index("author", b"pure-rust").unwrap(),
            0
        );
        assert_eq!(
            schunk
                .add_metalayer_index("revision", &[1, 2, 3, 4])
                .unwrap(),
            1
        );
        schunk.add_metalayer("", b"empty-name").unwrap();
        assert_eq!(blosc2_meta_add_c(&mut schunk, "short", b"short-tail", 5), 3);
        assert_eq!(schunk.metalayer("short"), Some(&b"short"[..]));
        assert_eq!(
            blosc2_meta_add_c(&mut schunk, "badlen", b"bad", 4),
            BLOSC2_ERROR_INVALID_PARAM
        );
        assert!(schunk.add_metalayer("author", b"duplicate").is_err());
        assert_eq!(
            schunk.update_metalayer_index("author", b"updated").unwrap(),
            0
        );
        assert_eq!(
            blosc2_meta_update_c(&mut schunk, "short", b"tiny-tail", 4),
            3
        );
        assert_eq!(schunk.metalayer("short"), Some(&b"tinyt"[..]));

        assert_eq!(schunk.metalayers.len(), 4);
        assert_eq!(schunk.metalayer("author"), Some(&b"updatedst"[..]));
        assert_eq!(schunk.metalayer_index("author"), Some(0));
        assert!(schunk.has_metalayer("revision"));
        assert_eq!(
            schunk.metalayer_names(),
            vec!["author", "revision", "", "short"]
        );
        assert_eq!(schunk.remove_metalayer("revision"), Some(vec![1, 2, 3, 4]));
        schunk.add_metalayer("revision", &[5, 6]).unwrap();
        assert_eq!(schunk.metalayer_index("revision"), Some(3));
        assert!(!schunk.has_metalayer("missing"));
        assert_eq!(
            schunk.metalayer_names(),
            vec!["author", "", "short", "revision"]
        );

        let frame = schunk.to_contiguous_frame();
        let header_size = i32::from_be_bytes(frame[11..15].try_into().unwrap()) as usize;
        assert!(header_size > frame::FRAME_HEADER_MIN_LEN);

        let restored = Schunk::from_contiguous_frame(&frame).unwrap();
        assert_eq!(restored.decompress_all().unwrap(), b"payload");
        assert_eq!(restored.metalayer("author"), Some(&b"updatedst"[..]));
        assert_eq!(restored.metalayer(""), Some(&b"empty-name"[..]));
        assert_eq!(restored.metalayer("short"), Some(&b"tinyt"[..]));
        assert_eq!(restored.metalayer("revision"), Some(&[5, 6][..]));
        assert_eq!(restored.metalayer_index(""), Some(1));
        assert_eq!(
            restored.metalayer_names(),
            vec!["author", "", "short", "revision"]
        );
    }

    #[test]
    fn test_c_style_metalayer_add_rejects_overlong_name_before_mutation() {
        let mut schunk = Schunk::new(CParams::default(), DParams::default());
        schunk.append_buffer(b"payload").unwrap();
        let long_name = "x".repeat(32);

        assert_eq!(
            blosc2_meta_add(&mut schunk, &long_name, b"x"),
            BLOSC2_ERROR_INVALID_PARAM
        );
        assert_eq!(
            schunk.add_metalayer_index_c(&long_name, b"x"),
            Err("Metalayer name too large")
        );
        assert_eq!(
            blosc2_meta_exists(&schunk, &long_name),
            BLOSC2_ERROR_INVALID_PARAM
        );
        assert_eq!(schunk.metalayer(&long_name), None);
        assert!(blosc2_schunk_to_buffer(&schunk).0 > 0);

        let mut vl_schunk = Schunk::new(CParams::default(), DParams::default());
        vl_schunk.append_buffer(b"payload").unwrap();
        assert_eq!(
            blosc2_vlmeta_add(&mut vl_schunk, &long_name, b"vl", None),
            BLOSC2_ERROR_INVALID_PARAM
        );
        assert_eq!(
            vl_schunk.add_vlmetalayer_index_c(&long_name, b"vl", None),
            Err("VL-metalayer name too large")
        );
        assert_eq!(
            blosc2_vlmeta_exists(&vl_schunk, &long_name),
            BLOSC2_ERROR_INVALID_PARAM
        );
        assert_eq!(vl_schunk.vlmetalayer(&long_name), None);
        assert!(blosc2_schunk_to_buffer(&vl_schunk).0 > 0);

        let mut full_fixed = Schunk::new(CParams::default(), DParams::default());
        for idx in 0..BLOSC2_MAX_METALAYERS {
            full_fixed.add_metalayer(&format!("m{idx}"), b"x").unwrap();
        }
        assert_eq!(
            full_fixed.add_metalayer_index_c(&long_name, b"x"),
            Err("Metalayer name too large")
        );

        let mut full_vl = Schunk::new(CParams::default(), DParams::default());
        full_vl.vlmetalayers = (0..BLOSC2_MAX_VLMETALAYERS)
            .map(|idx| Metalayer {
                name: format!("vl{idx}"),
                content: Vec::new(),
            })
            .collect();
        full_vl.vlmetalayer_encoded = vec![None; BLOSC2_MAX_VLMETALAYERS];
        assert_eq!(
            full_vl.add_vlmetalayer_index_c(&long_name, b"vl", None),
            Err("VL-metalayer name too large")
        );
    }

    #[test]
    fn test_schunk_metalayers_reject_invalid_inputs() {
        let mut schunk = Schunk::new(CParams::default(), DParams::default());

        schunk.add_metalayer("", b"data").unwrap();
        assert_eq!(schunk.metalayer(""), Some(&b"data"[..]));

        let large_name = "x".repeat(32);
        assert!(schunk.add_metalayer(&large_name, b"data").is_err());
        assert_eq!(
            schunk.add_metalayer("nul\0name", b"data"),
            Err("Metalayer name contains embedded NUL")
        );
        assert_eq!(
            blosc2_meta_add(&mut schunk, "nul\0name", b"data"),
            BLOSC2_ERROR_INVALID_PARAM
        );
        assert_eq!(
            blosc2_meta_exists(&schunk, "nul\0name"),
            BLOSC2_ERROR_INVALID_PARAM
        );
        assert!(schunk.update_metalayer("missing", b"data").is_err());
        schunk.add_metalayer("fixed", b"abc").unwrap();
        schunk.update_metalayer("fixed", b"x").unwrap();
        assert_eq!(schunk.metalayer("fixed"), Some(&b"xbc"[..]));
        assert_eq!(schunk.meta_exists_c("fixed"), 1);
        assert_eq!(blosc2_meta_exists(&schunk, "fixed"), 1);
        assert_eq!(schunk.meta_update_c("fixed", b"yz"), 1);
        assert_eq!(schunk.metalayer("fixed"), Some(&b"yzc"[..]));
        assert_eq!(blosc2_meta_update(&mut schunk, "fixed", b"qw"), 1);
        assert_eq!(
            blosc2_meta_get(&schunk, "fixed"),
            (1, Some(b"qwc".to_vec()))
        );
        assert_eq!(schunk.meta_update_c("fixed", b"abcd"), 1);
        assert_eq!(schunk.metalayer("fixed"), Some(&b"qwc"[..]));
        assert_eq!(
            blosc2_meta_exists(&schunk, "missing"),
            BLOSC2_ERROR_NOT_FOUND
        );
        assert_eq!(
            blosc2_meta_get(&schunk, "missing"),
            (BLOSC2_ERROR_NOT_FOUND, None)
        );
        assert_eq!(
            schunk.meta_update_c(&large_name, b"data"),
            BLOSC2_ERROR_INVALID_PARAM
        );
        assert_eq!(blosc2_meta_add(&mut schunk, "second", b"data"), 2);
        let (count, names) = blosc2_meta_get_names(&schunk);
        assert_eq!(count, names.len() as i32);
        assert_eq!(blosc2_meta_delete(&mut schunk, "fixed"), count - 1);
        assert_eq!(
            blosc2_meta_delete(&mut schunk, "fixed"),
            BLOSC2_ERROR_NOT_FOUND
        );
        assert_eq!(
            schunk.update_metalayer("fixed", b"abcd"),
            Err("Metalayer does not exist")
        );

        assert_eq!(
            schunk.add_vlmetalayer("nul\0vl", b"data"),
            Err("VL-metalayer name contains embedded NUL")
        );
        assert_eq!(
            blosc2_vlmeta_add(&mut schunk, "nul\0vl", b"data", None),
            BLOSC2_ERROR_INVALID_PARAM
        );
        assert_eq!(
            blosc2_vlmeta_exists(&schunk, "nul\0vl"),
            BLOSC2_ERROR_INVALID_PARAM
        );
    }

    #[test]
    fn test_attached_metalayer_mutations_commit_after_persistence() {
        let dir = tempfile::tempdir().unwrap();
        let missing_frame = dir.path().join("missing").join("attached.b2frame");
        let mut schunk = Schunk::new(CParams::default(), DParams::default());
        schunk.append_buffer(b"payload").unwrap();
        schunk.add_metalayer("fixed", b"old").unwrap();
        schunk.add_vlmetalayer("vl", b"old-vl").unwrap();
        schunk.attach_frame(missing_frame, FrameStorage::Contiguous);

        assert!(schunk.add_metalayer("new", b"meta").is_err());
        assert_eq!(schunk.metalayer("new"), None);

        assert!(schunk.update_metalayer("fixed", b"new").is_err());
        assert_eq!(schunk.metalayer("fixed"), Some(&b"old"[..]));

        assert!(schunk.add_vlmetalayer("new-vl", b"meta").is_err());
        assert_eq!(schunk.vlmetalayer("new-vl"), None);

        assert!(schunk.update_vlmetalayer("vl", b"new-vl").is_err());
        assert_eq!(schunk.vlmetalayer("vl"), Some(&b"old-vl"[..]));
    }

    #[test]
    fn test_attached_metalayer_delete_side_effects() {
        let dir = tempfile::tempdir().unwrap();
        let missing_frame = dir.path().join("missing").join("attached.b2frame");
        let mut schunk = Schunk::new(CParams::default(), DParams::default());
        schunk.append_buffer(b"payload").unwrap();
        schunk.add_metalayer("fixed", b"old").unwrap();
        schunk.add_vlmetalayer("vl", b"old-vl").unwrap();
        schunk.attach_frame(missing_frame, FrameStorage::Contiguous);

        assert!(schunk.try_remove_metalayer("fixed").is_err());
        assert_eq!(schunk.metalayer("fixed"), Some(&b"old"[..]));
        assert_eq!(schunk.meta_delete_c("fixed"), BLOSC2_ERROR_FAILURE);
        assert_eq!(schunk.metalayer("fixed"), Some(&b"old"[..]));

        assert!(schunk.try_remove_vlmetalayer("vl").is_err());
        assert_eq!(schunk.vlmetalayer("vl"), Some(&b"old-vl"[..]));
        assert_eq!(schunk.vlmeta_delete_c("vl"), BLOSC2_ERROR_FAILURE);
        assert_eq!(schunk.vlmetalayer("vl"), Some(&b"old-vl"[..]));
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
    fn test_attached_append_allows_variable_chunksize_like_c() {
        let cparams = CParams {
            typesize: 1,
            ..Default::default()
        };
        let full = compress::compress_chunk(&[1u8; 16], &cparams).unwrap();
        let oversized = compress::compress_chunk(&[2u8; 17], &cparams).unwrap();
        let tail = compress::compress_chunk(&[3u8; 4], &cparams).unwrap();

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("attached-append-size.b2frame");
        let mut original = Schunk::new(cparams.clone(), DParams::default());
        original.append_chunk(&full).unwrap();
        original.to_file(path.to_str().unwrap()).unwrap();

        let mut opened = Schunk::open(path.to_str().unwrap()).unwrap();
        assert_eq!(opened.chunksize, 16);
        assert_eq!(opened.append_chunk(&oversized), Ok(2));
        assert_eq!(opened.chunksize, 0);
        assert_eq!(
            Schunk::open(path.to_str().unwrap())
                .unwrap()
                .decompress_all()
                .unwrap(),
            [&[1u8; 16][..], &[2u8; 17][..]].concat()
        );
        assert_eq!(blosc2_schunk_append_chunk(&mut opened, &oversized, true), 3);

        let buffer_path = dir.path().join("attached-append-buffer-size.b2frame");
        let mut buffer_original = Schunk::new(cparams.clone(), DParams::default());
        buffer_original.append_chunk(&full).unwrap();
        buffer_original
            .to_file(buffer_path.to_str().unwrap())
            .unwrap();

        let mut opened_buffer = Schunk::open(buffer_path.to_str().unwrap()).unwrap();
        assert_eq!(opened_buffer.chunksize, 16);
        assert_eq!(opened_buffer.append_buffer(&[4u8; 17]), Ok(2));
        assert_eq!(opened_buffer.chunksize, 0);
        assert_eq!(
            Schunk::open(buffer_path.to_str().unwrap())
                .unwrap()
                .decompress_all()
                .unwrap(),
            [&[1u8; 16][..], &[4u8; 17][..]].concat()
        );

        let tail_path = dir.path().join("attached-append-tail.b2frame");
        let mut with_tail = Schunk::new(cparams.clone(), DParams::default());
        with_tail.append_chunk(&full).unwrap();
        with_tail.append_chunk(&tail).unwrap();
        with_tail.to_file(tail_path.to_str().unwrap()).unwrap();

        let mut opened_tail = Schunk::open(tail_path.to_str().unwrap()).unwrap();
        assert_eq!(opened_tail.chunksize, 16);
        assert_eq!(opened_tail.append_chunk(&tail), Ok(3));
        assert_eq!(opened_tail.chunksize, 0);
        assert_eq!(blosc2_schunk_append_chunk(&mut opened_tail, &tail, true), 4);

        let buffer_tail_path = dir.path().join("attached-append-buffer-tail.b2frame");
        let mut with_buffer_tail = Schunk::new(cparams, DParams::default());
        with_buffer_tail.append_chunk(&full).unwrap();
        with_buffer_tail.append_chunk(&tail).unwrap();
        with_buffer_tail
            .to_file(buffer_tail_path.to_str().unwrap())
            .unwrap();

        let mut opened_buffer_tail = Schunk::open(buffer_tail_path.to_str().unwrap()).unwrap();
        assert_eq!(opened_buffer_tail.chunksize, 16);
        assert_eq!(opened_buffer_tail.append_buffer(&[5u8; 4]), Ok(3));
        assert_eq!(opened_buffer_tail.chunksize, 0);
        assert_eq!(
            Schunk::open(buffer_tail_path.to_str().unwrap())
                .unwrap()
                .decompress_all()
                .unwrap(),
            [&[1u8; 16][..], &[3u8; 4][..], &[5u8; 4][..]].concat()
        );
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
    fn test_frame_rejects_malformed_metalayers() {
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            splitmode: BLOSC_FORWARD_COMPAT_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let mut schunk = Schunk::new(cparams, DParams::default());
        schunk.append_buffer(b"payload").unwrap();
        schunk.add_metalayer("name", b"value").unwrap();
        let mut too_many = vec![0u8; frame::FRAME_HEADER_MIN_LEN + 7];
        too_many[frame::FRAME_HEADER_MIN_LEN] = 0x93;
        too_many[frame::FRAME_HEADER_MIN_LEN + 1] = 0xcd;
        too_many[frame::FRAME_HEADER_MIN_LEN + 2..frame::FRAME_HEADER_MIN_LEN + 4]
            .copy_from_slice(&7u16.to_be_bytes());
        too_many[frame::FRAME_HEADER_MIN_LEN + 4] = 0xde;
        too_many[frame::FRAME_HEADER_MIN_LEN + 5..frame::FRAME_HEADER_MIN_LEN + 7]
            .copy_from_slice(&((BLOSC2_MAX_METALAYERS as u16) + 1).to_be_bytes());
        assert_eq!(
            frame::parse_metalayers(&too_many),
            Err("Invalid frame: too many metalayers".to_string())
        );

        let frame = schunk.to_contiguous_frame();
        let header_size = i32::from_be_bytes(frame[11..15].try_into().unwrap()) as usize;
        let index_size = u16::from_be_bytes(
            frame[frame::FRAME_HEADER_MIN_LEN + 2..frame::FRAME_HEADER_MIN_LEN + 4]
                .try_into()
                .unwrap(),
        ) as usize;
        let value_count_pos = frame::FRAME_HEADER_MIN_LEN + index_size + 1;

        let mut bad_marker = frame.clone();
        bad_marker[frame::FRAME_HEADER_MIN_LEN] = 0x90;
        assert!(Schunk::from_contiguous_frame(&bad_marker).is_err());

        let mut bad_size = frame.clone();
        bad_size[frame::FRAME_HEADER_MIN_LEN + 2..frame::FRAME_HEADER_MIN_LEN + 4]
            .copy_from_slice(&u16::MAX.to_be_bytes());
        assert!(Schunk::from_contiguous_frame(&bad_size).is_err());

        let mut bad_name = frame.clone();
        let name_marker_pos = frame::FRAME_HEADER_MIN_LEN + 7;
        bad_name[name_marker_pos] = 0xC1;
        assert!(Schunk::from_contiguous_frame(&bad_name).is_err());

        let mut str8_name = frame.clone();
        str8_name[name_marker_pos] = 0xD9;
        assert!(Schunk::from_contiguous_frame(&str8_name).is_err());

        let mut mismatched_value_count = frame.clone();
        mismatched_value_count[value_count_pos..value_count_pos + 2]
            .copy_from_slice(&0u16.to_be_bytes());
        let restored = Schunk::from_contiguous_frame(&mismatched_value_count).unwrap();
        assert_eq!(restored.metalayer("name"), Some(&b"value"[..]));

        let mut bin8_content = frame.clone();
        let content_marker_pos = frame
            .windows(b"value".len())
            .position(|window| window == b"value")
            .unwrap()
            - 5;
        bin8_content[content_marker_pos] = 0xC4;
        assert!(Schunk::from_contiguous_frame(&bin8_content).is_err());

        let mut extra = frame.clone();
        extra.insert(header_size, 0);
        let new_header_size = (header_size + 1) as i32;
        extra[11..15].copy_from_slice(&new_header_size.to_be_bytes());
        let new_frame_size = extra.len() as u64;
        extra[16..24].copy_from_slice(&new_frame_size.to_be_bytes());
        let restored = Schunk::from_contiguous_frame(&extra).unwrap();
        assert_eq!(restored.metalayer("name"), Some(&b"value"[..]));
    }

    #[test]
    fn test_schunk_vlmetalayers_roundtrip_in_frame() {
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            splitmode: BLOSC_FORWARD_COMPAT_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let mut schunk = Schunk::new(cparams, DParams::default());
        schunk.append_buffer(b"payload").unwrap();

        let long_content = b"variable metalayer payload ".repeat(32);
        assert_eq!(
            schunk
                .add_vlmetalayer_index("vlmeta1", &long_content)
                .unwrap(),
            0
        );
        assert_eq!(blosc2_vlmeta_add(&mut schunk, "vlmeta2", b"small", None), 1);
        schunk.add_vlmetalayer("", b"empty-vl-name").unwrap();
        assert_eq!(schunk.vlmetalayer_index("vlmeta1"), Some(0));
        assert_eq!(schunk.vlmetalayer_index(""), Some(2));
        assert_eq!(blosc2_vlmeta_exists(&schunk, "vlmeta2"), 1);
        assert!(schunk.has_vlmetalayer("vlmeta2"));
        assert!(!schunk.has_vlmetalayer("missing"));
        assert_eq!(schunk.vlmetalayer_names(), vec!["vlmeta1", "vlmeta2", ""]);
        assert!(schunk.add_vlmetalayer("vlmeta2", b"duplicate").is_err());
        assert_eq!(
            schunk
                .update_vlmetalayer_index("vlmeta2", b"updated")
                .unwrap(),
            1
        );

        assert_eq!(schunk.vlmetalayer("vlmeta1"), Some(long_content.as_slice()));
        assert_eq!(
            blosc2_vlmeta_get(&schunk, "vlmeta2"),
            (1, Some(b"updated".to_vec()))
        );
        let (count, names) = blosc2_vlmeta_get_names(&schunk);
        assert_eq!(count, 3);
        assert_eq!(names, vec!["vlmeta1", "vlmeta2", ""]);
        assert_eq!(
            schunk.remove_vlmetalayer("vlmeta2"),
            Some(b"updated".to_vec())
        );
        assert_eq!(
            blosc2_vlmeta_exists(&schunk, "vlmeta2"),
            BLOSC2_ERROR_NOT_FOUND
        );
        assert_eq!(
            blosc2_vlmeta_get(&schunk, "vlmeta2"),
            (BLOSC2_ERROR_NOT_FOUND, None)
        );
        assert_eq!(
            blosc2_vlmeta_add(&mut schunk, "vlmeta2", b"restored", None),
            2
        );
        assert_eq!(
            blosc2_vlmeta_add_c(&mut schunk, "vlmeta3", b"short-tail", 5, None),
            3
        );
        assert_eq!(schunk.vlmetalayer("vlmeta3"), Some(&b"short"[..]));
        assert_eq!(
            blosc2_vlmeta_add_c(&mut schunk, "badlen", b"bad", 4, None),
            BLOSC2_ERROR_INVALID_PARAM
        );
        assert_eq!(
            blosc2_vlmeta_update(&mut schunk, "vlmeta2", b"restored2", None),
            2
        );
        assert_eq!(
            blosc2_vlmeta_update_c(&mut schunk, "vlmeta3", b"tiny-tail", 4, None),
            3
        );
        assert_eq!(schunk.vlmetalayer("vlmeta3"), Some(&b"tiny"[..]));
        assert_eq!(
            blosc2_vlmeta_update(
                &mut schunk,
                "vlmeta2",
                b"restored3",
                Some(CParams::default()),
            ),
            2
        );
        assert_eq!(
            blosc2_vlmeta_get(&schunk, "vlmeta2"),
            (2, Some(b"restored3".to_vec()))
        );
        assert_eq!(
            blosc2_vlmeta_get(&schunk, "vlmeta3"),
            (3, Some(b"tiny".to_vec()))
        );
        assert_eq!(blosc2_vlmeta_delete(&mut schunk, "vlmeta2"), 3);
        assert_eq!(
            blosc2_vlmeta_delete(&mut schunk, "vlmeta2"),
            BLOSC2_ERROR_NOT_FOUND
        );
        assert_eq!(
            blosc2_vlmeta_add(&mut schunk, "vlmeta2", b"restored", None),
            3
        );

        let frame = schunk.to_contiguous_frame();
        assert_eq!(frame[68], 0xC3);
        let stored = first_vlmetalayer_cbuffer(&frame, schunk.cbytes as usize);
        let header = ChunkHeader::read(&stored).unwrap();
        assert_eq!(header.typesize, 8);
        assert_eq!(header.filters[BLOSC2_MAX_FILTERS - 1], BLOSC_SHUFFLE);
        assert_eq!(header.flags & BLOSC_DONT_SPLIT, 0);

        let restored = Schunk::from_contiguous_frame(&frame).unwrap();
        assert_eq!(restored.decompress_all().unwrap(), b"payload");
        assert_eq!(
            restored.vlmetalayer("vlmeta1"),
            Some(long_content.as_slice())
        );
        assert_eq!(restored.vlmetalayer_index(""), Some(1));
        assert!(restored.has_vlmetalayer("vlmeta2"));
        assert_eq!(
            restored.vlmetalayer_names(),
            vec!["vlmeta1", "", "vlmeta3", "vlmeta2"]
        );
        assert_eq!(restored.vlmetalayer("vlmeta3"), Some(&b"tiny"[..]));
        assert_eq!(restored.vlmetalayer("vlmeta2"), Some(&b"restored"[..]));
        assert_eq!(restored.vlmetalayer(""), Some(&b"empty-vl-name"[..]));
    }

    #[test]
    fn test_schunk_vlmetalayer_writer_uses_vl_frame_limit() {
        let mut schunk = Schunk::new(CParams::default(), DParams::default());
        schunk.append_buffer(b"payload").unwrap();
        for idx in 0..BLOSC2_MAX_METALAYERS {
            let name = format!("vl{idx}");
            let content = format!("content-{idx}");
            schunk.add_vlmetalayer(&name, content.as_bytes()).unwrap();
        }

        let restored = Schunk::from_contiguous_frame(&schunk.to_contiguous_frame()).unwrap();
        for idx in 0..BLOSC2_MAX_METALAYERS {
            let name = format!("vl{idx}");
            let content = format!("content-{idx}");
            assert_eq!(
                restored.vlmetalayer(&name),
                Some(content.as_bytes()),
                "{name}"
            );
        }

        assert_eq!(
            schunk
                .add_vlmetalayer_index("overflow", b"in-memory-overflow")
                .unwrap(),
            BLOSC2_MAX_METALAYERS
        );
        assert_eq!(
            schunk.vlmetalayer("overflow"),
            Some(&b"in-memory-overflow"[..])
        );
        assert_eq!(
            blosc2_vlmeta_add(&mut schunk, "overflow-c", b"in-memory-overflow-c", None),
            (BLOSC2_MAX_METALAYERS + 1) as i32
        );
        assert_eq!(
            schunk.vlmetalayer("overflow-c"),
            Some(&b"in-memory-overflow-c"[..])
        );
        let restored = Schunk::from_contiguous_frame(&schunk.to_contiguous_frame()).unwrap();
        assert_eq!(
            restored.vlmetalayer("overflow-c"),
            Some(&b"in-memory-overflow-c"[..])
        );
        assert!(blosc2_schunk_to_buffer(&schunk).0 > 0);
    }

    #[test]
    fn test_schunk_vlmetalayers_preserve_custom_cparams() {
        let mut schunk = Schunk::new(CParams::default(), DParams::default());
        schunk.append_buffer(b"payload").unwrap();
        let vl_cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0; BLOSC2_MAX_FILTERS],
            ..Default::default()
        };
        let content = b"custom vlmetalayer compression params ".repeat(8);
        schunk
            .add_vlmetalayer_with_cparams("custom", &content, vl_cparams.clone())
            .unwrap();

        let frame = schunk.to_contiguous_frame();
        let stored = first_vlmetalayer_cbuffer(&frame, schunk.cbytes as usize);
        let header = ChunkHeader::read(&stored).unwrap();
        assert_eq!(header.compcode(), BLOSC_LZ4);
        assert_eq!(header.filters, [0; BLOSC2_MAX_FILTERS]);
        assert_eq!(compress::decompress_chunk(&stored).unwrap(), content);

        let restored = Schunk::from_contiguous_frame(&frame).unwrap();
        assert_eq!(restored.vlmetalayer("custom"), Some(content.as_slice()));
        let reserialized = restored.to_contiguous_frame();
        assert_eq!(
            first_vlmetalayer_cbuffer(&reserialized, restored.cbytes as usize),
            stored
        );

        let copied = schunk
            .copy_schunk_with_params(schunk.cparams.clone(), DParams::default())
            .unwrap();
        assert_eq!(copied.vlmetalayer("custom"), Some(content.as_slice()));
        let copied_frame = copied.to_contiguous_frame();
        let copied_stored = first_vlmetalayer_cbuffer(&copied_frame, copied.cbytes as usize);
        let copied_header = ChunkHeader::read(&copied_stored).unwrap();
        assert_eq!(copied_header.compcode(), BLOSC_BLOSCLZ);
        assert_eq!(copied_header.filters[BLOSC2_MAX_FILTERS - 1], BLOSC_SHUFFLE);
        assert_eq!(compress::decompress_chunk(&copied_stored).unwrap(), content);

        let updated = b"updated custom vlmetalayer compression params ".repeat(8);
        let mut changed = restored;
        changed
            .update_vlmetalayer_with_cparams("custom", &updated, vl_cparams)
            .unwrap();
        let changed_frame = changed.to_contiguous_frame();
        let changed_stored = first_vlmetalayer_cbuffer(&changed_frame, changed.cbytes as usize);
        let changed_header = ChunkHeader::read(&changed_stored).unwrap();
        assert_eq!(changed_header.compcode(), BLOSC_LZ4);
        assert_eq!(changed_header.filters, [0; BLOSC2_MAX_FILTERS]);
        assert_eq!(
            compress::decompress_chunk(&changed_stored).unwrap(),
            updated
        );
    }

    #[test]
    fn test_schunk_vlmetalayers_reject_invalid_inputs() {
        let mut schunk = Schunk::new(CParams::default(), DParams::default());

        schunk.add_vlmetalayer("", b"data").unwrap();
        assert_eq!(schunk.vlmetalayer(""), Some(&b"data"[..]));
        assert!(schunk.add_vlmetalayer(&"x".repeat(32), b"data").is_err());
        assert!(schunk.update_vlmetalayer("missing", b"data").is_err());
    }

    #[test]
    fn test_frame_rejects_malformed_vlmetalayers() {
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            splitmode: BLOSC_FORWARD_COMPAT_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let mut schunk = Schunk::new(cparams, DParams::default());
        schunk.append_buffer(b"payload").unwrap();
        schunk.add_vlmetalayer("vlmeta", b"content").unwrap();
        let mut too_many = vec![0u8; 35];
        too_many[0] = 0x94;
        too_many[1] = 0x01;
        too_many[2] = 0x93;
        too_many[3] = 0xcd;
        too_many[4..6].copy_from_slice(&6u16.to_be_bytes());
        too_many[6] = 0xde;
        too_many[7..9].copy_from_slice(&((BLOSC2_MAX_VLMETALAYERS as u16) + 1).to_be_bytes());
        assert_eq!(
            frame::parse_vlmetalayers(&too_many, true).unwrap_err(),
            "Invalid frame: too many VL-metalayers"
        );

        let frame = schunk.to_contiguous_frame();

        let header_size = i32::from_be_bytes(frame[11..15].try_into().unwrap()) as usize;
        let data_end = header_size + schunk.cbytes as usize;
        let offsets_header = ChunkHeader::read(&frame[data_end..]).unwrap();
        let trailer_start = data_end + offsets_header.cbytes as usize;
        let index_size = u16::from_be_bytes(
            frame[trailer_start + 4..trailer_start + 6]
                .try_into()
                .unwrap(),
        ) as usize;
        let value_count_pos = trailer_start + 3 + index_size + 1;
        let content_marker_pos = trailer_start + 3 + index_size + 3;
        let content_len = u32::from_be_bytes(
            frame[content_marker_pos + 1..content_marker_pos + 5]
                .try_into()
                .unwrap(),
        ) as usize;
        let stored_content = &frame[content_marker_pos + 5..content_marker_pos + 5 + content_len];
        assert_ne!(stored_content, b"content");
        assert_eq!(
            compress::decompress_chunk(stored_content).unwrap(),
            b"content"
        );

        let mut bad_trailer_marker = frame.clone();
        bad_trailer_marker[trailer_start] = 0x90;
        assert!(Schunk::from_contiguous_frame(&bad_trailer_marker).is_err());

        let mut bad_index_size = frame.clone();
        bad_index_size[trailer_start + 4..trailer_start + 6]
            .copy_from_slice(&u16::MAX.to_be_bytes());
        assert!(Schunk::from_contiguous_frame(&bad_index_size).is_err());

        let mut bad_offset = frame.clone();
        let offset_pos = trailer_start + 6 + 3 + 1 + "vlmeta".len() + 1;
        bad_offset[offset_pos..offset_pos + 4].copy_from_slice(&(-1i32).to_be_bytes());
        assert!(Schunk::from_contiguous_frame(&bad_offset).is_err());

        let mut str8_name = frame.clone();
        let name_marker_pos = trailer_start + 6 + 3;
        str8_name[name_marker_pos] = 0xD9;
        assert!(Schunk::from_contiguous_frame(&str8_name).is_err());

        let mut bin8_content = frame.clone();
        bin8_content[content_marker_pos] = 0xC4;
        assert!(Schunk::from_contiguous_frame(&bin8_content).is_err());

        let mut mismatched_value_count = frame.clone();
        mismatched_value_count[value_count_pos..value_count_pos + 2]
            .copy_from_slice(&0u16.to_be_bytes());
        let restored = Schunk::from_contiguous_frame(&mismatched_value_count).unwrap();
        assert_eq!(restored.vlmetalayer("vlmeta"), Some(&b"content"[..]));

        let mut raw_content = frame.clone();
        raw_content[content_marker_pos + 5..content_marker_pos + 5 + content_len].fill(0xaa);
        assert!(Schunk::from_contiguous_frame(&raw_content).is_err());

        let mut flag_mismatch = frame.clone();
        flag_mismatch[68] = 0xC2;
        let restored = Schunk::from_contiguous_frame(&flag_mismatch).unwrap();
        assert_eq!(restored.vlmetalayer("vlmeta"), Some(&b"content"[..]));

        let footer_start = frame.len() - 23;
        let mut nonzero_fingerprint = frame.clone();
        nonzero_fingerprint[footer_start + 6] = 17;
        nonzero_fingerprint[footer_start + 7] = 0xA5;
        let restored = Schunk::from_contiguous_frame(&nonzero_fingerprint).unwrap();
        assert_eq!(restored.vlmetalayer("vlmeta"), Some(&b"content"[..]));

        let mut extra = frame.clone();
        let footer_start = frame.len() - 23;
        extra.insert(footer_start, 0);
        let new_frame_size = extra.len() as u64;
        extra[16..24].copy_from_slice(&new_frame_size.to_be_bytes());
        let new_trailer_len = (frame.len() - trailer_start + 1) as u32;
        let new_footer_start = footer_start + 1;
        extra[new_footer_start + 1..new_footer_start + 5]
            .copy_from_slice(&new_trailer_len.to_be_bytes());
        let restored = Schunk::from_contiguous_frame(&extra).unwrap();
        assert_eq!(restored.vlmetalayer("vlmeta"), Some(&b"content"[..]));
    }

    #[test]
    fn test_frame_without_vlmetalayers_accepts_absent_trailer() {
        let mut schunk = Schunk::new(CParams::default(), DParams::default());
        schunk.append_buffer(b"payload").unwrap();
        let frame = schunk.to_contiguous_frame();
        let header_size = i32::from_be_bytes(frame[11..15].try_into().unwrap()) as usize;
        let data_end = header_size + schunk.cbytes as usize;
        let offsets_header = ChunkHeader::read(&frame[data_end..]).unwrap();
        let trailer_start = data_end + offsets_header.cbytes as usize;

        let mut no_trailer = frame[..trailer_start].to_vec();
        let new_frame_size = no_trailer.len() as u64;
        no_trailer[16..24].copy_from_slice(&new_frame_size.to_be_bytes());
        let restored = Schunk::from_contiguous_frame(&no_trailer).unwrap();
        assert!(restored.vlmetalayers.is_empty());
        assert_eq!(restored.decompress_all().unwrap(), b"payload");
    }

    #[test]
    fn test_frame_rejects_invalid_signed_sizes() {
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 4,
            splitmode: BLOSC_FORWARD_COMPAT_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let mut schunk = Schunk::new(cparams, DParams::default());
        let data: Vec<u8> = (0..1000u32).flat_map(|i| i.to_le_bytes()).collect();
        schunk.append_buffer(&data).unwrap();
        let frame = schunk.to_contiguous_frame();

        let mut bad_header_size = frame.clone();
        bad_header_size[11..15].copy_from_slice(&(-1i32).to_be_bytes());
        assert!(Schunk::from_contiguous_frame(&bad_header_size).is_err());

        let mut bad_nbytes = frame.clone();
        bad_nbytes[30..38].copy_from_slice(&(-1i64).to_be_bytes());
        assert!(Schunk::from_contiguous_frame(&bad_nbytes).is_err());

        let mut bad_cbytes = frame.clone();
        bad_cbytes[39..47].copy_from_slice(&(-1i64).to_be_bytes());
        assert!(Schunk::from_contiguous_frame(&bad_cbytes).is_err());

        let mut bad_typesize = frame.clone();
        bad_typesize[48..52].copy_from_slice(&0i32.to_be_bytes());
        assert!(Schunk::from_contiguous_frame(&bad_typesize).is_err());

        let mut bad_chunksize = frame.clone();
        bad_chunksize[58..62].copy_from_slice(&(-1i32).to_be_bytes());
        assert!(Schunk::from_contiguous_frame(&bad_chunksize).is_err());

        let mut bad_blocksize = frame.clone();
        bad_blocksize[53..57].copy_from_slice(&(-1i32).to_be_bytes());
        assert!(Schunk::from_contiguous_frame(&bad_blocksize).is_err());
    }

    #[test]
    fn test_frame_rejects_invalid_codec_level_and_size() {
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 4,
            splitmode: BLOSC_FORWARD_COMPAT_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let mut schunk = Schunk::new(cparams, DParams::default());
        let data: Vec<u8> = (0..1000u32).flat_map(|i| i.to_le_bytes()).collect();
        schunk.append_buffer(&data).unwrap();
        let frame = schunk.to_contiguous_frame();

        let mut bad_codec = frame.clone();
        bad_codec[27] = 0x07 | (5 << 4);
        assert!(Schunk::from_contiguous_frame(&bad_codec).is_err());

        let mut bad_frame_type = frame.clone();
        bad_frame_type[26] = 1;
        assert!(Schunk::from_contiguous_frame(&bad_frame_type).is_err());

        let mut bad_clevel = frame.clone();
        bad_clevel[27] = BLOSC_LZ4 | (10 << 4);
        assert_eq!(
            Schunk::from_contiguous_frame(&bad_clevel)
                .unwrap()
                .decompress_all()
                .unwrap(),
            data
        );

        let mut bad_filter_count = frame.clone();
        bad_filter_count[70] = BLOSC2_MAX_FILTERS as u8 + 1;
        assert!(Schunk::from_contiguous_frame(&bad_filter_count).is_err());

        let mut too_large_frame_size = frame.clone();
        too_large_frame_size[16..24].copy_from_slice(&((frame.len() as u64) + 1).to_be_bytes());
        assert!(Schunk::from_contiguous_frame(&too_large_frame_size).is_err());

        let mut too_small_frame_size = frame.clone();
        too_small_frame_size[16..24].copy_from_slice(&87u64.to_be_bytes());
        assert!(Schunk::from_contiguous_frame(&too_small_frame_size).is_err());
    }

    #[test]
    fn test_frame_rejects_inconsistent_chunk_totals() {
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 4,
            splitmode: BLOSC_FORWARD_COMPAT_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let mut schunk = Schunk::new(cparams, DParams::default());
        let data: Vec<u8> = (0..1000u32).flat_map(|i| i.to_le_bytes()).collect();
        schunk.append_buffer(&data).unwrap();
        let frame = schunk.to_contiguous_frame();

        let mut bad_total_nbytes = frame.clone();
        bad_total_nbytes[30..38].copy_from_slice(&(schunk.nbytes + 1).to_be_bytes());
        assert!(Schunk::from_contiguous_frame(&bad_total_nbytes).is_err());

        let mut bad_total_cbytes = frame.clone();
        bad_total_cbytes[39..47].copy_from_slice(&(schunk.cbytes - 1).to_be_bytes());
        assert!(Schunk::from_contiguous_frame(&bad_total_cbytes).is_err());
    }

    #[test]
    fn test_frame_rejects_invalid_embedded_chunk_headers() {
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 4,
            splitmode: BLOSC_FORWARD_COMPAT_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let mut schunk = Schunk::new(cparams.clone(), DParams::default());
        let data: Vec<u8> = (0..1000u32).flat_map(|i| i.to_le_bytes()).collect();
        schunk.append_buffer(&data).unwrap();
        let frame = schunk.to_contiguous_frame();
        let header_size = i32::from_be_bytes(frame[11..15].try_into().unwrap()) as usize;

        let mut bad_typesize = frame.clone();
        bad_typesize[header_size + BLOSC2_CHUNK_TYPESIZE] = 0;
        assert!(Schunk::from_contiguous_frame(&bad_typesize).is_err());

        let mut bad_filter = frame.clone();
        bad_filter[header_size + BLOSC2_CHUNK_FILTER_CODES + 5] = 99;
        assert!(Schunk::from_contiguous_frame(&bad_filter).is_err());

        let mut reserved_compformat = frame.clone();
        reserved_compformat[header_size + BLOSC2_CHUNK_FLAGS] =
            (reserved_compformat[header_size + BLOSC2_CHUNK_FLAGS] & !0xe0) | (2 << 5);
        assert!(Schunk::from_contiguous_frame(&reserved_compformat).is_err());

        let mut memcpy_schunk = Schunk::new(
            CParams {
                compcode: BLOSC_LZ4,
                clevel: 0,
                typesize: 4,
                filters: [0; BLOSC2_MAX_FILTERS],
                ..Default::default()
            },
            DParams::default(),
        );
        memcpy_schunk.append_buffer(&data).unwrap();
        let mut memcpy_frame = memcpy_schunk.to_contiguous_frame();
        let memcpy_header_size =
            i32::from_be_bytes(memcpy_frame[11..15].try_into().unwrap()) as usize;
        memcpy_frame[memcpy_header_size + BLOSC2_CHUNK_FLAGS] =
            (memcpy_frame[memcpy_header_size + BLOSC2_CHUNK_FLAGS] & !0xe0)
                | (BLOSC_UDCODEC_FORMAT << 5);
        assert_eq!(
            Schunk::from_contiguous_frame(&memcpy_frame)
                .unwrap()
                .decompress_chunk(0)
                .unwrap(),
            data
        );

        let mut special_schunk = Schunk::new(cparams, DParams::default());
        special_schunk.append_buffer(b"alpha").unwrap();
        special_schunk.append_buffer(&[0u8; 8]).unwrap();
        special_schunk.append_buffer(b"charlie-charlie").unwrap();
        let mut special_frame = special_schunk.to_contiguous_frame();
        let special_header_size =
            i32::from_be_bytes(special_frame[11..15].try_into().unwrap()) as usize;
        let special_pos = special_header_size + special_schunk.chunks[0].len();
        special_frame[special_pos + BLOSC2_CHUNK_FLAGS] =
            (special_frame[special_pos + BLOSC2_CHUNK_FLAGS] & !0xe0) | (BLOSC_UDCODEC_FORMAT << 5);
        assert_eq!(
            Schunk::from_contiguous_frame(&special_frame)
                .unwrap()
                .decompress_chunk(1)
                .unwrap(),
            vec![0u8; 8]
        );

        let mut bad_flags = frame.clone();
        bad_flags[header_size + BLOSC2_CHUNK_BLOSC2_FLAGS2] = BLOSC2_VL_BLOCKS;
        assert!(Schunk::from_contiguous_frame(&bad_flags).is_err());

        let mut mismatched_codec = frame.clone();
        mismatched_codec[27] = BLOSC_BLOSCLZ | (5 << 4);
        assert_eq!(
            Schunk::from_contiguous_frame(&mismatched_codec)
                .unwrap()
                .decompress_chunk(0)
                .unwrap(),
            data
        );

        let mut mismatched_filter = frame.clone();
        mismatched_filter[71 + BLOSC2_MAX_FILTERS - 1] = BLOSC_NOFILTER;
        assert_eq!(
            Schunk::from_contiguous_frame(&mismatched_filter)
                .unwrap()
                .decompress_chunk(0)
                .unwrap(),
            data
        );

        let mut ignored_filter_slots = frame.clone();
        ignored_filter_slots[70] = 1;
        ignored_filter_slots[71] = BLOSC_NOFILTER;
        ignored_filter_slots[79] = 0;
        ignored_filter_slots[72..77].fill(99);
        ignored_filter_slots[80..85].fill(99);
        assert_eq!(
            Schunk::from_contiguous_frame(&ignored_filter_slots)
                .unwrap()
                .decompress_chunk(0)
                .unwrap(),
            data
        );
    }

    #[test]
    fn test_fixed_frame_ignores_extra_terminal_empty_offset() {
        let mut schunk = Schunk::new(
            CParams {
                typesize: 1,
                blocksize: 32,
                ..Default::default()
            },
            DParams::default(),
        );
        schunk.append_buffer(&[1u8; 32]).unwrap();
        schunk.append_buffer(&[2u8; 32]).unwrap();
        assert_eq!(schunk.chunksize, 32);
        assert_eq!(schunk.nbytes, 64);

        let frame = schunk.to_contiguous_frame();
        let header_size = i32::from_be_bytes(frame[11..15].try_into().unwrap()) as usize;
        let cbytes = i64::from_be_bytes(frame[39..47].try_into().unwrap()) as usize;
        let data_end = header_size + cbytes;
        let offsets_len = frame::offsets_chunk_len(&frame, data_end, frame.len()).unwrap();
        let offsets_end = data_end + offsets_len;
        let trailer = &frame[offsets_end..];

        let mut offsets_payload =
            compress::decompress_chunk(&frame[data_end..offsets_end]).unwrap();
        offsets_payload
            .extend_from_slice(&frame::encoded_special_offset(BLOSC2_SPECIAL_ZERO).to_le_bytes());
        let offsets_chunk = frame::build_offsets_chunk(&offsets_payload);
        let mut extended = frame[..data_end].to_vec();
        extended.extend_from_slice(&offsets_chunk);
        extended.extend_from_slice(trailer);
        let extended_len = extended.len() as u64;
        extended[16..24].copy_from_slice(&extended_len.to_be_bytes());

        // C writes such a frame when empty data are appended.
        let restored = Schunk::from_contiguous_frame(&extended).unwrap();
        assert_eq!(restored.nchunks(), 2);
        assert_eq!(restored.nbytes, 64);
    }

    #[test]
    fn test_sparse_frame_retains_materialized_terminal_empty_chunk() {
        let mut schunk = Schunk::new(
            CParams {
                typesize: 1,
                blocksize: 32,
                ..Default::default()
            },
            DParams::default(),
        );
        schunk.append_buffer(&[1u8; 32]).unwrap();
        schunk.append_buffer(&[]).unwrap();
        assert_eq!(schunk.nchunks(), 2);
        assert_eq!(schunk.nbytes, 32);
        assert_eq!(schunk.chunksize, 32);

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("terminal-empty.sframe");
        schunk.write_sparse_frame_dir(&path).unwrap();

        let restored = Schunk::open_sparse_frame(&path).unwrap();
        assert_eq!(restored.nchunks(), 2);
        assert_eq!(restored.nbytes, 32);
        assert_eq!(restored.decompress_chunk(0).unwrap(), vec![1u8; 32]);
        assert_eq!(restored.decompress_chunk(1).unwrap(), Vec::<u8>::new());
        assert_eq!(restored.decompress_all().unwrap(), vec![1u8; 32]);

        let lazy = Schunk::open_lazy_sparse_frame(&path).unwrap();
        assert_eq!(lazy.nchunks(), 2);
        assert_eq!(lazy.nbytes, 32);
        assert_eq!(lazy.decompress_chunk(1).unwrap(), Vec::<u8>::new());
        assert_eq!(lazy.decompress_all().unwrap(), vec![1u8; 32]);
    }

    #[test]
    fn test_contiguous_frame_retains_terminal_empty_chunk_offset() {
        let mut schunk = Schunk::new(
            CParams {
                typesize: 1,
                blocksize: 32,
                ..Default::default()
            },
            DParams::default(),
        );
        schunk.append_buffer(&[1u8; 32]).unwrap();
        schunk.append_buffer(&[]).unwrap();

        let frame = schunk.to_contiguous_frame();
        let restored = Schunk::from_contiguous_frame(&frame).unwrap();
        assert_eq!(restored.nchunks(), 2);
        assert_eq!(restored.decompress_chunk(1).unwrap(), Vec::<u8>::new());
        let (rc, offsets) = blosc2_frame_get_offsets(&restored);
        assert_eq!(rc, BLOSC2_ERROR_SUCCESS);
        assert_eq!(offsets.unwrap().len(), 2);

        let borrowed = Schunk::from_owned_contiguous_frame(frame).unwrap();
        assert_eq!(borrowed.nchunks(), 2);
        assert_eq!(borrowed.decompress_chunk(1).unwrap(), Vec::<u8>::new());
    }

    #[test]
    fn test_frame_accepts_heterogeneous_raw_chunk_parameters() {
        let first_data: Vec<u8> = (0..512u32).flat_map(|i| i.to_le_bytes()).collect();
        let second_data: Vec<u8> = (512..1024u32).flat_map(|i| i.to_le_bytes()).collect();
        let first = compress::compress_chunk(
            &first_data,
            &CParams {
                compcode: BLOSC_LZ4,
                clevel: 5,
                typesize: 4,
                splitmode: BLOSC_FORWARD_COMPAT_SPLIT,
                filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
                ..Default::default()
            },
        )
        .unwrap();
        let second = compress::compress_chunk(
            &second_data,
            &CParams {
                compcode: BLOSC_ZSTD,
                clevel: 5,
                typesize: 4,
                splitmode: BLOSC_NEVER_SPLIT,
                filters: [0; BLOSC2_MAX_FILTERS],
                compcode_meta: 7,
                ..Default::default()
            },
        )
        .unwrap();

        let mut schunk = Schunk::new(
            CParams {
                typesize: 4,
                ..Default::default()
            },
            DParams::default(),
        );
        schunk.append_chunk(&first).unwrap();
        schunk.append_chunk(&second).unwrap();
        let restored = Schunk::from_contiguous_frame(&schunk.to_contiguous_frame()).unwrap();
        assert_eq!(
            restored.compressed_chunk_bytes(0).unwrap(),
            first.as_slice()
        );
        assert_eq!(
            restored.compressed_chunk_bytes(1).unwrap(),
            second.as_slice()
        );
        assert_eq!(restored.decompress_chunk(0).unwrap(), first_data);
        assert_eq!(restored.decompress_chunk(1).unwrap(), second_data);
    }

    #[test]
    fn test_frame_rejects_malformed_materialized_chunks_and_offsets() {
        let data = b"abcdefgh".repeat(16);
        let mut memcpy_schunk = Schunk::new(
            CParams {
                compcode: BLOSC_LZ4,
                clevel: 0,
                typesize: 1,
                filters: [0; BLOSC2_MAX_FILTERS],
                ..Default::default()
            },
            DParams::default(),
        );
        memcpy_schunk.append_buffer(&data).unwrap();
        let frame = memcpy_schunk.to_contiguous_frame();
        let header_size = i32::from_be_bytes(frame[11..15].try_into().unwrap()) as usize;
        let old_cbytes = i64::from_be_bytes(frame[39..47].try_into().unwrap()) as usize;
        let chunk_cbytes = i32::from_le_bytes(
            frame[header_size + 12..header_size + 16]
                .try_into()
                .unwrap(),
        );

        let mut bad_memcpy = frame.clone();
        bad_memcpy[header_size + 12..header_size + 16]
            .copy_from_slice(&(chunk_cbytes - 1).to_le_bytes());
        bad_memcpy.remove(header_size + old_cbytes - 1);
        bad_memcpy[39..47].copy_from_slice(&((old_cbytes - 1) as i64).to_be_bytes());
        let bad_memcpy_len = bad_memcpy.len() as u64;
        bad_memcpy[16..24].copy_from_slice(&bad_memcpy_len.to_be_bytes());
        assert!(Schunk::from_contiguous_frame(&bad_memcpy).is_err());

        let mut bad_blocksize = frame.clone();
        bad_blocksize
            [header_size + BLOSC2_CHUNK_BLOCKSIZE..header_size + BLOSC2_CHUNK_BLOCKSIZE + 4]
            .copy_from_slice(&((BLOSC2_MAXBLOCKSIZE as i32).wrapping_add(1)).to_le_bytes());
        assert!(Schunk::from_contiguous_frame(&bad_blocksize).is_err());
        let dir = tempfile::tempdir().unwrap();
        let bad_blocksize_path = dir.path().join("bad-blocksize.b2frame");
        std::fs::write(&bad_blocksize_path, &bad_blocksize).unwrap();
        assert!(Schunk::open_lazy_frame(&bad_blocksize_path).is_err());
    }

    #[test]
    fn test_eager_frame_read_rejects_declared_size_beyond_file() {
        let mut schunk = Schunk::new(CParams::default(), DParams::default());
        schunk.append_buffer(b"small").unwrap();
        let mut frame = schunk.to_contiguous_frame();
        frame[16..24].copy_from_slice(&(1u64 << 40).to_be_bytes());

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("huge-declared.b2frame");
        std::fs::write(&path, &frame).unwrap();
        let err = read_declared_frame_from_file(&path, 0).unwrap_err();
        assert_eq!(err, "Invalid frame size");
    }

    #[test]
    #[ignore = "needs more than 1 GiB of memory"]
    fn test_eager_frame_read_accepts_more_than_one_gib() {
        let mut schunk = Schunk::new(CParams::default(), DParams::default());
        schunk.append_buffer(b"small").unwrap();
        let mut frame = schunk.to_contiguous_frame();
        let declared = (1u64 << 30) + 1;
        frame[16..24].copy_from_slice(&declared.to_be_bytes());

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("large.b2frame");
        std::fs::write(&path, &frame).unwrap();
        let file = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
        file.set_len(declared).unwrap();
        let data = read_declared_frame_from_file(&path, 0).unwrap();
        assert_eq!(data.len() as u64, declared);
    }

    #[test]
    fn test_lazy_frame_rejects_zero_byte_chunk_with_invalid_header_fields() {
        let mut schunk = Schunk::new(CParams::default(), DParams::default());
        schunk.append_buffer(&[]).unwrap();
        let frame = schunk.to_contiguous_frame();
        let header_size = i32::from_be_bytes(frame[11..15].try_into().unwrap()) as usize;

        let mut bad_typesize = frame.clone();
        bad_typesize[header_size + BLOSC2_CHUNK_TYPESIZE] = 0;
        assert!(Schunk::from_contiguous_frame(&bad_typesize).is_err());
        let dir = tempfile::tempdir().unwrap();
        let bad_typesize_path = dir.path().join("bad-zero-typesize.b2frame");
        std::fs::write(&bad_typesize_path, &bad_typesize).unwrap();
        assert!(Schunk::open_lazy_frame(&bad_typesize_path).is_err());

        let mut bad_blocksize = frame;
        bad_blocksize
            [header_size + BLOSC2_CHUNK_BLOCKSIZE..header_size + BLOSC2_CHUNK_BLOCKSIZE + 4]
            .copy_from_slice(&0i32.to_le_bytes());
        assert!(Schunk::from_contiguous_frame(&bad_blocksize).is_err());
        let bad_blocksize_path = dir.path().join("bad-zero-blocksize.b2frame");
        std::fs::write(&bad_blocksize_path, &bad_blocksize).unwrap();
        assert!(Schunk::open_lazy_frame(&bad_blocksize_path).is_err());
    }

    #[test]
    fn test_compressed_chunk_mutators_accept_typesize_mismatch_like_c() {
        let chunk = compress::compress_chunk(
            &[0u8; 16],
            &CParams {
                typesize: 4,
                ..Default::default()
            },
        )
        .unwrap();
        let mut schunk = Schunk::new(
            CParams {
                typesize: 1,
                ..Default::default()
            },
            DParams::default(),
        );
        assert_eq!(schunk.append_chunk(&chunk), Ok(1));
        assert_eq!(schunk.insert_chunk(0, &chunk), Ok(2));
        assert_eq!(schunk.replace_compressed_chunk(1, &chunk), Ok(2));
        assert_eq!(schunk.decompress_chunk(0).unwrap(), vec![0u8; 16]);
        assert_eq!(schunk.decompress_chunk(1).unwrap(), vec![0u8; 16]);
    }

    #[test]
    fn test_compressed_chunk_mutators_ignore_trailing_buffer_bytes_like_c() {
        let chunk = compress::compress_chunk(b"stored-prefix", &CParams::default()).unwrap();
        let mut chunk_with_tail = chunk.clone();
        chunk_with_tail.extend_from_slice(b"ignored tail bytes");

        let mut schunk = Schunk::new(CParams::default(), DParams::default());
        assert_eq!(schunk.append_chunk(&chunk_with_tail), Ok(1));
        assert_eq!(schunk.compressed_chunk_bytes(0).unwrap(), chunk.as_slice());
        assert_eq!(schunk.decompress_chunk(0).unwrap(), b"stored-prefix");

        assert_eq!(schunk.insert_chunk(0, &chunk_with_tail), Ok(2));
        assert_eq!(schunk.compressed_chunk_bytes(0).unwrap(), chunk.as_slice());
        assert_eq!(schunk.decompress_chunk(0).unwrap(), b"stored-prefix");

        let replacement = compress::compress_chunk(b"replacement", &CParams::default()).unwrap();
        let mut replacement_with_tail = replacement.clone();
        replacement_with_tail.extend_from_slice(b"ignored replacement tail");
        assert_eq!(
            schunk.replace_compressed_chunk(1, &replacement_with_tail),
            Ok(2)
        );
        assert_eq!(
            schunk.compressed_chunk_bytes(1).unwrap(),
            replacement.as_slice()
        );
        assert_eq!(schunk.decompress_chunk(1).unwrap(), b"replacement");
    }

    #[test]
    fn test_compressed_chunk_mutations_reject_invalid_header() {
        let valid_chunk = compress::compress_chunk(b"valid chunk", &CParams::default()).unwrap();
        let mut invalid_chunk = valid_chunk.clone();
        invalid_chunk[4..8].copy_from_slice(&i32::MAX.to_le_bytes());

        let mut schunk = Schunk::new(CParams::default(), DParams::default());
        assert!(schunk.append_chunk(&invalid_chunk).is_err());
        assert!(schunk.insert_chunk(0, &invalid_chunk).is_err());

        schunk.append_chunk(&valid_chunk).unwrap();
        assert!(schunk.replace_compressed_chunk(0, &invalid_chunk).is_err());
    }

    #[test]
    fn test_frame_accepts_any_thread_counts() {
        let mut schunk = Schunk::new(CParams::default(), DParams::default());
        schunk.append_buffer(b"thread defaults").unwrap();
        let mut frame = schunk.to_contiguous_frame();
        frame[66..68].copy_from_slice(&i16::MAX.to_be_bytes());
        frame[63..65].copy_from_slice(&(-1i16).to_be_bytes());

        let restored = Schunk::from_contiguous_frame(&frame).unwrap();
        assert!((1..=64).contains(&restored.cparams.nthreads));
        assert!((1..=64).contains(&restored.dparams.nthreads));
        assert_eq!(restored.decompress_all().unwrap(), b"thread defaults");

        let dir = tempfile::tempdir().unwrap();
        let frame_path = dir.path().join("zero-threads.b2frame");
        std::fs::write(&frame_path, &frame).unwrap();
        let lazy = Schunk::open_lazy_frame(&frame_path).unwrap();
        assert!((1..=64).contains(&lazy.cparams.nthreads));
        assert!((1..=64).contains(&lazy.dparams.nthreads));
        assert_eq!(lazy.decompress_all().unwrap(), b"thread defaults");
    }

    #[test]
    fn test_sparse_frame_accepts_any_thread_counts() {
        let mut schunk = Schunk::new(CParams::default(), DParams::default());
        schunk.append_buffer(b"sparse thread defaults").unwrap();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("zero-thread-sframe");
        schunk.write_sparse_frame_dir(&path).unwrap();
        let index_path = path.join("chunks.b2frame");
        let mut index = std::fs::read(&index_path).unwrap();
        index[66..68].copy_from_slice(&i16::MAX.to_be_bytes());
        index[63..65].copy_from_slice(&(-1i16).to_be_bytes());
        std::fs::write(&index_path, index).unwrap();

        let restored = Schunk::open_sparse_frame(&path).unwrap();
        assert!((1..=64).contains(&restored.cparams.nthreads));
        assert!((1..=64).contains(&restored.dparams.nthreads));
        assert_eq!(
            restored.decompress_all().unwrap(),
            b"sparse thread defaults"
        );
        let lazy = Schunk::open_lazy_sparse_frame(&path).unwrap();
        assert!((1..=64).contains(&lazy.cparams.nthreads));
        assert!((1..=64).contains(&lazy.dparams.nthreads));
        assert_eq!(lazy.decompress_all().unwrap(), b"sparse thread defaults");
    }

    #[test]
    fn test_frame_accepts_future_chunk_versions_and_rejects_unknown_flags() {
        let chunk = compress::compress_chunk(b"future-version", &CParams::default()).unwrap();
        let mut future_chunk = chunk.clone();
        future_chunk[BLOSC2_CHUNK_VERSION] = BLOSC2_VERSION_FORMAT.wrapping_add(1);
        assert_eq!(
            compress::decompress_chunk(&future_chunk).unwrap(),
            b"future-version"
        );

        let mut future_unknown_flags_chunk = future_chunk.clone();
        future_unknown_flags_chunk[BLOSC2_CHUNK_BLOSC2_FLAGS2] = 0x80;
        assert!(compress::decompress_chunk(&future_unknown_flags_chunk).is_err());

        let mut schunk = Schunk::new(CParams::default(), DParams::default());
        schunk.append_buffer(b"future-version").unwrap();
        let mut frame = schunk.to_contiguous_frame();
        let header_size = i32::from_be_bytes(frame[11..15].try_into().unwrap()) as usize;
        frame[header_size + BLOSC2_CHUNK_VERSION] = BLOSC2_VERSION_FORMAT.wrapping_add(1);
        assert_eq!(
            Schunk::from_contiguous_frame(&frame)
                .unwrap()
                .decompress_all()
                .unwrap(),
            b"future-version"
        );

        frame[header_size + BLOSC2_CHUNK_BLOSC2_FLAGS2] = 0x80;
        assert!(Schunk::from_contiguous_frame(&frame).is_err());

        let dir = tempfile::tempdir().unwrap();
        let frame_path = dir.path().join("future-version.b2frame");
        std::fs::write(&frame_path, &frame).unwrap();
        assert!(Schunk::open_lazy_frame(&frame_path).is_err());
    }

    fn mixed_data(len: usize) -> Vec<u8> {
        (0..len).map(|i| (i % 251) as u8).collect()
    }

    fn schunk_with_typesize(typesize: i32) -> Schunk {
        Schunk::new(
            CParams {
                typesize,
                ..Default::default()
            },
            DParams::default(),
        )
    }

    fn chunks_on_disk(path: &Path) -> Vec<Vec<u8>> {
        let schunk = Schunk::open(path.to_str().unwrap()).unwrap();
        let chunks: Vec<_> = (0..schunk.nchunks())
            .map(|idx| schunk.decompress_chunk(idx).unwrap())
            .collect();
        let lazy = if path.is_dir() {
            Schunk::open_lazy_sparse_frame(path).unwrap()
        } else {
            Schunk::open_lazy_frame(path).unwrap()
        };
        assert_eq!(lazy.decompress_all().unwrap(), chunks.concat());
        chunks
    }

    #[test]
    fn test_set_slice_with_delta_keeps_tail_of_partial_last_block() {
        let mut schunk = Schunk::new(
            CParams {
                typesize: 1,
                blocksize: 256,
                filters: [0, 0, 0, 0, BLOSC_DELTA, BLOSC_SHUFFLE],
                ..Default::default()
            },
            DParams::default(),
        );
        let mut expected: Vec<u8> = (0..1000).map(|i| (i / 8) as u8).collect();
        schunk.append_buffer(&expected).unwrap();
        for (start, len) in [(0, 900), (0, 1000), (0, 256), (300, 600), (0, 769)] {
            let patch: Vec<u8> = (0..len).map(|i| ((i + len) % 5) as u8).collect();
            schunk.set_slice(start, &patch).unwrap();
            expected[start..start + len].copy_from_slice(&patch);
            assert_eq!(schunk.decompress_all().unwrap(), expected, "{start}+{len}");
        }
    }

    #[test]
    fn test_sparse_special_chunk_is_stored_when_frame_becomes_variable() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("special-to-variable");
        let mut schunk = schunk_with_typesize(4);
        schunk.append_buffer(&[0; 4000]).unwrap();
        schunk.append_buffer(&mixed_data(2000)).unwrap();
        schunk.write_sparse_frame_dir(&path).unwrap();

        let mut opened = Schunk::open(path.to_str().unwrap()).unwrap();
        opened.append_buffer(&mixed_data(4000)).unwrap();
        let mut expected = vec![vec![0; 4000], mixed_data(2000), mixed_data(4000)];
        assert_eq!(chunks_on_disk(&path), expected);

        // And back to a fixed chunksize, where the special offset is used again.
        opened.delete_chunk(1).unwrap();
        opened.set_slice(4000, &[7; 4]).unwrap();
        expected.remove(1);
        expected[1][..4].fill(7);
        assert_eq!(chunks_on_disk(&path), expected);
    }

    #[test]
    fn test_sparse_repeat_value_update_leaves_sibling_chunks_alone() {
        let dir = tempfile::tempdir().unwrap();
        for updated in 0..4 {
            let path = dir.path().join(format!("shared-ids-{updated}"));
            let mut schunk = schunk_with_typesize(4);
            schunk.fill_repeatval(4000, &[1, 2, 3, 4], 4000).unwrap();
            schunk.write_sparse_frame_dir(&path).unwrap();

            let mut expected = vec![[1u8, 2, 3, 4].repeat(1000); 4];
            let mut opened = Schunk::open(path.to_str().unwrap()).unwrap();
            opened.update_chunk(updated, &mixed_data(4000)).unwrap();
            expected[updated as usize] = mixed_data(4000);
            assert_eq!(chunks_on_disk(&path), expected);

            opened
                .set_slice(
                    updated as usize * 4000,
                    &expected[(updated as usize + 1) % 4].clone(),
                )
                .unwrap();
            assert_eq!(chunks_on_disk(&path), vec![[1u8, 2, 3, 4].repeat(1000); 4]);
        }
    }

    #[test]
    fn test_zero_tail_that_is_no_multiple_of_typesize_stays_readable() {
        let dir = tempfile::tempdir().unwrap();
        let mut schunk = schunk_with_typesize(4);
        schunk.append_buffer(&mixed_data(4000)).unwrap();
        schunk.append_buffer(&[0; 1001]).unwrap();
        let expected = vec![mixed_data(4000), vec![0; 1001]];

        let contiguous = dir.path().join("tail.b2frame");
        schunk.to_file(contiguous.to_str().unwrap()).unwrap();
        assert_eq!(chunks_on_disk(&contiguous), expected);
        let sparse = dir.path().join("tail-sparse");
        schunk.write_sparse_frame_dir(&sparse).unwrap();
        assert_eq!(chunks_on_disk(&sparse), expected);

        let template = schunk_with_typesize(4);
        let mut stream =
            frame::FixedFrameStreamWriter::new(&template, std::io::Cursor::new(Vec::new()))
                .unwrap();
        for chunk in &schunk.chunks {
            stream.append_compressed_chunk(chunk).unwrap();
        }
        let streamed = dir.path().join("tail-stream.b2frame");
        std::fs::write(&streamed, stream.finish().unwrap().into_inner()).unwrap();
        assert_eq!(chunks_on_disk(&streamed), expected);

        // Frames that already carry such a tail as a special offset can be opened.
        let mut old = schunk_with_typesize(1);
        old.append_buffer(&mixed_data(4000)).unwrap();
        old.append_buffer(&[0; 1001]).unwrap();
        let mut old_frame = old.to_contiguous_frame();
        old_frame[48..52].copy_from_slice(&4i32.to_be_bytes());
        let old_path = dir.path().join("old-tail.b2frame");
        std::fs::write(&old_path, old_frame).unwrap();
        assert_eq!(chunks_on_disk(&old_path), expected);
    }

    #[test]
    fn test_sparse_frame_write_never_deletes_foreign_files() {
        let dir = tempfile::tempdir().unwrap();
        let mut schunk = schunk_with_typesize(1);
        schunk.append_buffer(&mixed_data(4000)).unwrap();

        let foreign = dir.path().join("not-a-frame");
        std::fs::create_dir(&foreign).unwrap();
        schunk.write_sparse_frame_dir(&foreign).unwrap();
        assert_eq!(chunks_on_disk(&foreign).len(), 1);

        std::fs::remove_file(foreign.join("chunks.b2frame")).unwrap();
        assert!(schunk.write_sparse_frame_dir(&foreign).is_err());
        assert!(foreign.join("00000000.chunk").exists());

        let framed = dir.path().join("frame");
        schunk.write_sparse_frame_dir(&framed).unwrap();
        let mut opened = Schunk::open(framed.to_str().unwrap()).unwrap();
        std::fs::create_dir(framed.join("sub")).unwrap();
        std::fs::write(framed.join("sub").join("notes.txt"), b"keep").unwrap();
        std::fs::write(framed.join(".DS_Store"), b"finder").unwrap();
        let assert_foreign_kept = || {
            assert_eq!(
                std::fs::read(framed.join("sub").join("notes.txt")).unwrap(),
                b"keep"
            );
            assert_eq!(std::fs::read(framed.join(".DS_Store")).unwrap(), b"finder");
        };
        opened.append_buffer(&mixed_data(4000)).unwrap();
        opened.delete_chunk(0).unwrap();
        assert_foreign_kept();
        assert_eq!(chunks_on_disk(&framed).len(), 1);

        // A directory where the next chunk file has to go cannot be kept.
        let clash = framed.join("00000002.chunk");
        std::fs::create_dir(&clash).unwrap();
        std::fs::write(clash.join("inner"), b"keep").unwrap();
        assert!(opened.append_buffer(&mixed_data(4000)).is_err());
        assert_eq!(opened.nchunks(), 1);
        assert_foreign_kept();
        assert_eq!(std::fs::read(clash.join("inner")).unwrap(), b"keep");
        assert_eq!(chunks_on_disk(&framed).len(), 1);
        // Nothing but the two directories is left behind.
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 2);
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
    fn test_to_buffer_contains_metalayer_changes() {
        let mut schunk = schunk_with_typesize(1);
        schunk.add_metalayer("fixed", b"old").unwrap();
        schunk.append_buffer(&mixed_data(4000)).unwrap();
        let frame = schunk.to_contiguous_frame();
        let changes: [fn(&mut Schunk); 3] = [
            |s| s.add_vlmetalayer("vl", b"new").unwrap(),
            |s| s.update_metalayer("fixed", b"new").unwrap(),
            |s| s.metalayers[0].content = b"new".to_vec(),
        ];
        for change in changes {
            let mut owned = Schunk::from_owned_contiguous_frame(frame.clone()).unwrap();
            let (_, buffer, needs_free) = blosc2_schunk_to_buffer(&owned);
            assert_eq!((&buffer.unwrap()[..], needs_free), (&frame[..], false));
            change(&mut owned);
            let (len, buffer, _) = blosc2_schunk_to_buffer(&owned);
            let buffer = buffer.unwrap();
            assert_eq!(len, buffer.len() as i64);
            let reopened = Schunk::from_contiguous_frame(&buffer).unwrap();
            assert_eq!(reopened.metalayers, owned.metalayers);
            assert_eq!(reopened.vlmetalayers, owned.vlmetalayers);
            assert_ne!(
                (&reopened.metalayers, &reopened.vlmetalayers),
                (&schunk.metalayers, &schunk.vlmetalayers)
            );
            assert_eq!(reopened.decompress_all().unwrap(), mixed_data(4000));
        }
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
    fn test_vlmetalayer_index_limit_is_an_error() {
        // The index has 6 fixed bytes and 6 bytes plus the name per layer, and
        // its size is a 16-bit number.
        for (last_name, fits) in [(20, true), (21, false)] {
            let mut schunk = schunk_with_typesize(1);
            schunk.append_buffer(&mixed_data(100)).unwrap();
            let count = (65535 - 6) / 37 - 1;
            for idx in 0..count {
                schunk.vlmetalayers.push(Metalayer {
                    name: format!("{idx:031}"),
                    content: b"v".to_vec(),
                });
                schunk.vlmetalayer_encoded.push(None);
            }
            let left = 65535 - 6 - count * 37;
            schunk
                .add_vlmetalayer(&"a".repeat(left - 6 - 20 - 6), b"v")
                .unwrap();
            let name = "b".repeat(last_name);
            assert_eq!(schunk.add_vlmetalayer(&name, b"v").is_ok(), fits);
            let frame = schunk.to_contiguous_frame();
            let reopened = Schunk::from_contiguous_frame(&frame).unwrap();
            assert_eq!(reopened.vlmetalayers.len(), count + 1 + usize::from(fits));
        }
    }

    #[test]
    fn test_appending_compressed_chunks_does_not_copy_the_others() {
        let regular = |len| {
            let mut schunk = schunk_with_typesize(1);
            schunk.append_buffer(&mixed_data(len)).unwrap();
            schunk.chunks.remove(0)
        };
        let vl = compress::compress_vl_blocks(&[b"one", b"three"], &CParams::default()).unwrap();
        for (chunks, other) in [
            (
                vec![regular(4000), regular(4000), regular(1000), regular(4000)],
                &vl,
            ),
            (vec![vl.clone(); 4], &regular(10)),
        ] {
            let mut schunk = schunk_with_typesize(1);
            schunk.append_chunk(&chunks[0]).unwrap();
            let first = schunk.chunks[0].as_ptr();
            schunk
                .append_compressed_chunk_owned(chunks[1].clone())
                .unwrap();
            // Bytes after the chunk are cut, damaged and mixed chunks refused.
            schunk
                .append_chunk(&[&chunks[2][..], b"tail"].concat())
                .unwrap();
            schunk.append_chunk(&chunks[3]).unwrap();
            assert!(schunk.append_chunk(&chunks[0][..20]).is_err());
            assert_eq!(
                schunk.append_chunk(other),
                Err("Cannot mix regular and VL-block chunks")
            );
            assert_eq!(schunk.chunks[0].as_ptr(), first);
            assert_eq!(schunk.chunks, chunks);

            let mut staged = schunk_with_typesize(1);
            for chunk in &chunks {
                // Known frame offsets rule out the short way.
                staged.frame_offsets = Some(Vec::new());
                staged.append_chunk(chunk).unwrap();
            }
            for schunk in [
                &schunk,
                &schunk
                    .copy_schunk_with_params(schunk.cparams.clone(), schunk.dparams.clone())
                    .unwrap(),
            ] {
                assert_eq!(schunk.chunks, staged.chunks);
                assert_eq!(schunk.nbytes, staged.nbytes);
                assert_eq!(schunk.cbytes, staged.cbytes);
                assert_eq!(schunk.chunksize, staged.chunksize);
                assert_eq!(schunk.variable_chunks, staged.variable_chunks);
                assert_eq!(schunk.vlblocks, staged.vlblocks);
            }

            // Chunks put in place directly are still counted.
            let mut edited = schunk_with_typesize(1);
            edited.chunks.push(chunks[0].clone());
            edited.append_chunk(&chunks[1]).unwrap();
            assert_eq!(
                edited.nbytes as usize,
                edited.decompress_all().unwrap().len()
            );
        }
    }

    #[test]
    fn test_frames_with_long_file_names_can_be_written() {
        let dir = tempfile::tempdir().unwrap();
        let mut schunk = schunk_with_typesize(1);
        schunk.append_buffer(&mixed_data(4000)).unwrap();
        for (idx, name) in ["n".repeat(250), "\u{e5}".repeat(125)].iter().enumerate() {
            let path = dir.path().join(name);
            if std::fs::write(&path, b"").is_err() {
                continue; // the file system has a lower limit
            }
            std::fs::remove_file(&path).unwrap();
            if idx == 0 {
                schunk.to_file(path.to_str().unwrap()).unwrap();
            } else {
                schunk.write_sparse_frame_dir(&path).unwrap();
            }
            let mut opened = Schunk::open(path.to_str().unwrap()).unwrap();
            opened.append_buffer(&mixed_data(4000)).unwrap();
            assert_eq!(chunks_on_disk(&path).len(), 2);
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

    #[test]
    fn test_frame_without_data_has_trailer_after_header_like_c() {
        let dir = tempfile::tempdir().unwrap();
        let mut schunk = schunk_with_typesize(1);
        schunk.append_buffer(&[]).unwrap();
        schunk.add_vlmetalayer("vl", b"kept").unwrap();
        let mut frame = schunk.to_contiguous_frame();
        let header_size = i32::from_be_bytes(frame[11..15].try_into().unwrap()) as usize;
        assert_eq!(frame[header_size], 0x94);

        // C leaves the size of dropped chunks in the header.
        frame[39..47].copy_from_slice(&32i64.to_be_bytes());
        frame[58..62].copy_from_slice(&4000i32.to_be_bytes());
        let path = dir.path().join("empty.b2frame");
        std::fs::write(&path, &frame).unwrap();
        assert_eq!(chunks_on_disk(&path), Vec::<Vec<u8>>::new());
        let opened = Schunk::open(path.to_str().unwrap()).unwrap();
        assert_eq!(opened.vlmetalayer("vl"), Some(&b"kept"[..]));

        let sparse = dir.path().join("empty-sparse");
        schunk.write_sparse_frame_dir(&sparse).unwrap();
        let index_path = sparse.join("chunks.b2frame");
        let mut index = std::fs::read(&index_path).unwrap();
        index[39..47].copy_from_slice(&32i64.to_be_bytes());
        index[58..62].copy_from_slice(&4000i32.to_be_bytes());
        std::fs::write(&index_path, index).unwrap();
        assert_eq!(chunks_on_disk(&sparse), Vec::<Vec<u8>>::new());
    }

    #[test]
    fn test_contiguous_byte_offsets_are_not_used_as_sparse_chunk_ids() {
        let dir = tempfile::tempdir().unwrap();
        let mut schunk = schunk_with_typesize(1);
        schunk.append_buffer(&mixed_data(4000)).unwrap();
        schunk.append_buffer(&mixed_data(3000)).unwrap();
        let mut opened = Schunk::from_contiguous_frame(&schunk.to_contiguous_frame()).unwrap();
        // Byte offsets above 4 GiB do not fit chunk file names.
        opened.frame_offsets.as_mut().unwrap()[1] = 0x1_0000_0000;
        let path = dir.path().join("sparse");
        opened.write_sparse_frame_dir(&path).unwrap();
        assert!(path.join("00000001.chunk").is_file());
        assert_eq!(
            chunks_on_disk(&path),
            vec![mixed_data(4000), mixed_data(3000)]
        );
    }

    #[test]
    fn test_vlmetalayer_name_index_overflow_is_an_error() {
        let mut schunk = schunk_with_typesize(1);
        let mut c_style = schunk_with_typesize(1);
        let mut added = 0;
        while schunk.add_vlmetalayer(&format!("{added:031}"), b"").is_ok() {
            assert!(c_style.vlmeta_add_c(&format!("{added:031}"), b"") >= 0);
            added += 1;
        }
        assert_eq!(added, (u16::MAX as usize - 3) / 37);
        assert!(c_style.vlmeta_add_c(&format!("{added:031}"), b"") < 0);
        let restored = Schunk::from_contiguous_frame(&schunk.to_contiguous_frame()).unwrap();
        assert_eq!(restored.vlmetalayers.len(), added);
    }

    #[test]
    fn test_metalayer_change_refreshes_cbytes_after_contiguous_delete() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cbytes.b2frame");
        let mut schunk = schunk_with_typesize(1);
        schunk.append_buffer(&mixed_data(4000)).unwrap();
        schunk.append_buffer(&mixed_data(4000)).unwrap();
        schunk.to_file(path.to_str().unwrap()).unwrap();
        let mut opened = Schunk::open(path.to_str().unwrap()).unwrap();
        opened.delete_chunk(0).unwrap();
        opened.add_vlmetalayer("vl", b"x").unwrap();
        let reopened = Schunk::open(path.to_str().unwrap()).unwrap();
        assert_eq!(opened.cbytes, reopened.cbytes);
    }

    #[test]
    fn test_concurrent_writes_to_one_path_do_not_remove_each_other() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("shared.b2frame");
        let mut schunk = schunk_with_typesize(1);
        schunk.append_buffer(&mixed_data(4000)).unwrap();
        std::thread::scope(|scope| {
            for _ in 0..8 {
                scope.spawn(|| {
                    for _ in 0..50 {
                        schunk.to_file(path.to_str().unwrap()).unwrap();
                    }
                });
            }
        });
        assert_eq!(chunks_on_disk(&path), vec![mixed_data(4000)]);
    }

    #[cfg(unix)]
    #[test]
    fn test_sparse_frame_stays_in_place_when_old_one_cannot_be_removed() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("frame");
        let mut schunk = schunk_with_typesize(1);
        schunk.append_buffer(&mixed_data(4000)).unwrap();
        schunk.write_sparse_frame_dir(&path).unwrap();
        // Files in a read-only directory cannot be unlinked.
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o555)).unwrap();

        let mut opened = Schunk::open(path.to_str().unwrap()).unwrap();
        let result = opened.append_buffer(&mixed_data(3000));
        for entry in std::fs::read_dir(dir.path()).unwrap() {
            let mode = std::fs::Permissions::from_mode(0o755);
            std::fs::set_permissions(entry.unwrap().path(), mode).unwrap();
        }
        assert_eq!(result, Ok(2));
        assert_eq!(
            chunks_on_disk(&path),
            vec![mixed_data(4000), mixed_data(3000)]
        );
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

    /// `schunk` as a contiguous frame with other offsets, and more data after its chunks.
    fn frame_with_offsets(schunk: &Schunk, more_data: &[u8], offsets: &[u64]) -> Vec<u8> {
        let frame = schunk.to_contiguous_frame();
        let header_size = i32::from_be_bytes(frame[11..15].try_into().unwrap()) as usize;
        let cbytes = i64::from_be_bytes(frame[39..47].try_into().unwrap()) as usize;
        let data_end = header_size + cbytes;
        let offsets_len = frame::offsets_chunk_len(&frame, data_end, frame.len()).unwrap();
        let mut changed = [&frame[..data_end], more_data].concat();
        changed.extend(frame::build_offsets_chunk(&frame::offsets_bytes(offsets)));
        changed.extend_from_slice(&frame[data_end + offsets_len..]);
        let len = changed.len() as u64;
        changed[16..24].copy_from_slice(&len.to_be_bytes());
        let cbytes = (cbytes + more_data.len()) as i64;
        changed[39..47].copy_from_slice(&cbytes.to_be_bytes());
        changed
    }

    fn open_lazy_bytes(frame: &[u8]) -> Result<(tempfile::TempDir, LazySchunk), String> {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("frame.b2frame");
        std::fs::write(&path, frame).unwrap();
        Schunk::open_lazy_frame(&path).map(|lazy| (dir, lazy))
    }

    #[test]
    fn test_nested_chunks_are_rejected_before_they_are_copied() {
        let mut schunk = schunk_with_typesize(1);
        schunk.append_buffer(&mixed_data(100)).unwrap();
        schunk.append_buffer(&mixed_data(300)).unwrap();
        let start = schunk.cbytes as u64;
        // Every chunk contains all that follow. The last one is not even valid, but
        // reading must stop before it, or a small file could use any amount of memory.
        let mut nested = vec![0u8; 5 * 32];
        for idx in 0..4 {
            let cbytes = (nested.len() - idx * 32) as i32;
            let header = ChunkHeader {
                version: BLOSC2_VERSION_FORMAT_STABLE,
                versionlz: 1,
                flags: BLOSC_DOSHUFFLE | BLOSC_DOBITSHUFFLE | BLOSC_MEMCPYED,
                typesize: 1,
                nbytes: cbytes - 32,
                blocksize: cbytes - 32,
                cbytes,
                ..Default::default()
            };
            header.try_write(&mut nested[idx * 32..]).unwrap();
        }
        let mut offsets = vec![0, schunk.chunks[0].len() as u64];
        offsets.extend((0..5).map(|idx| start + idx * 32));
        let frame = frame_with_offsets(&schunk, &nested, &offsets);
        let err = Schunk::from_contiguous_frame(&frame).err().unwrap();
        assert_eq!(err, "Invalid frame: chunk offsets partially overlap");
        assert!(open_lazy_bytes(&frame).is_err());
    }

    #[test]
    fn test_empty_offsets_chunk_is_rejected() {
        let mut schunk = schunk_with_typesize(1);
        schunk.append_buffer(&mixed_data(100)).unwrap();
        schunk.append_buffer(&mixed_data(300)).unwrap();
        let mut frame = schunk.to_contiguous_frame();
        let header_size = i32::from_be_bytes(frame[11..15].try_into().unwrap()) as usize;
        let offsets_start = header_size + schunk.cbytes as usize;
        frame[offsets_start + 4..offsets_start + 8].fill(0);
        for err in [
            Schunk::from_contiguous_frame(&frame).err(),
            open_lazy_bytes(&frame).err(),
        ] {
            assert_eq!(err.unwrap(), "Invalid frame: empty offsets chunk");
        }
    }

    #[test]
    fn test_lazy_reader_skips_special_chunks_of_unknown_size() {
        let (first, last) = (mixed_data(100), mixed_data(300));
        let mut schunk = schunk_with_typesize(1);
        schunk.append_buffer(&first).unwrap();
        schunk.append_buffer(&last).unwrap();
        let second = schunk.chunks[0].len() as u64;
        // C writes this when a frame with a special chunk gets variable-size chunks.
        let zeros = frame::encoded_special_offset(BLOSC2_SPECIAL_ZERO);
        let frame = frame_with_offsets(&schunk, &[], &[0, zeros, second]);
        let err = Schunk::from_contiguous_frame(&frame).err().unwrap();
        assert!(err.contains("LazySchunk"), "{err}");

        let (_dir, lazy) = open_lazy_bytes(&frame).unwrap();
        assert_eq!(lazy.nchunks(), 3);
        assert_eq!(lazy.decompress_chunk(0).unwrap(), first);
        assert_eq!(lazy.decompress_chunk(2).unwrap(), last);
        assert_eq!(lazy.get_slice(10, 90).unwrap(), first[10..]);
        for err in [
            lazy.decompress_chunk(1).err(),
            lazy.lazy_chunk(1).err(),
            lazy.decompress_all().err(),
            lazy.get_slice(50, 100).err(),
            lazy.chunk_range_for_byte_slice(50, 100).err(),
            lazy.chunk_range_for_byte_slice(150, 0).err(),
        ] {
            assert_eq!(err.as_deref(), Some(UNKNOWN_CHUNK_SIZE));
        }
    }

    #[test]
    fn test_lazy_reader_opens_frames_with_unregistered_codecs_and_filters() {
        let mut schunk = schunk_with_typesize(1);
        let data = b"frame payload".repeat(32);
        schunk.append_buffer(&data).unwrap();
        schunk.append_buffer(&data).unwrap();
        let frame = schunk.to_contiguous_frame();
        let header_size = i32::from_be_bytes(frame[11..15].try_into().unwrap()) as usize;
        let mut bad_filter = frame.clone();
        bad_filter[header_size + BLOSC2_CHUNK_FILTER_CODES + 5] = 99;
        let mut bad_codec = frame;
        bad_codec[header_size + BLOSC2_CHUNK_FLAGS] |= 0xe0;
        bad_codec[header_size + BLOSC2_CHUNK_FLAGS] ^= (BLOSC_UDCODEC_FORMAT ^ 7) << 5;
        bad_codec[header_size + BLOSC2_CHUNK_UDCOMPCODE] = 160;
        for (frame, what) in [(bad_filter, "filter"), (bad_codec, "codec")] {
            let err = Schunk::from_contiguous_frame(&frame).err().unwrap();
            assert!(err.contains(what) && err.contains("LazySchunk"), "{err}");
            let (_dir, lazy) = open_lazy_bytes(&frame).unwrap();
            let err = lazy.decompress_chunk(0).unwrap_err();
            assert!(err.contains(what), "{err}");
            assert_eq!(lazy.decompress_chunk(1).unwrap(), data);
        }
    }

    #[test]
    fn test_empty_chunks_written_by_c_are_accepted() {
        let data = mixed_data(64);
        let mut schunk = schunk_with_typesize(1);
        schunk.append_buffer(&data).unwrap();
        schunk.append_buffer(&data).unwrap();
        let second = schunk.chunks[0].len() as u64;
        let end = schunk.cbytes as u64;
        let zeros = frame::encoded_special_offset(BLOSC2_SPECIAL_ZERO);
        // What `blosc2_chunk_repeatval` makes for zero bytes.
        let mut repeat = vec![0u8; 33];
        ChunkHeader {
            version: BLOSC2_VERSION_FORMAT_STABLE,
            versionlz: 1,
            flags: BLOSC_DOSHUFFLE | BLOSC_DOBITSHUFFLE,
            typesize: 1,
            nbytes: 0,
            blocksize: 1,
            cbytes: 33,
            blosc2_flags: BLOSC2_SPECIAL_VALUE << 4,
            ..Default::default()
        }
        .try_write(&mut repeat)
        .unwrap();
        for (offsets, nchunks) in [
            (vec![0, second, zeros], 2),
            (vec![0, second, end], 3),
            (vec![0, second, zeros, end, end], 2),
        ] {
            let frame = frame_with_offsets(&schunk, &repeat, &offsets);
            let (dir, lazy) = open_lazy_bytes(&frame).unwrap();
            assert_eq!(lazy.nchunks(), nchunks);
            assert_eq!(lazy.decompress_all().unwrap(), data.repeat(2));
            let path = dir.path().join("frame.b2frame");
            let mut opened = Schunk::open(path.to_str().unwrap()).unwrap();
            assert_eq!(opened.nchunks(), nchunks);
            assert_eq!(opened.decompress_all().unwrap(), data.repeat(2));
            assert_eq!(opened.frame_get_offsets().unwrap().len(), nchunks as usize);
            opened.append_buffer(&data).unwrap();
            let reopened = Schunk::open(path.to_str().unwrap()).unwrap();
            assert_eq!(reopened.nchunks(), nchunks + 1);
            assert_eq!(reopened.decompress_all().unwrap(), data.repeat(3));
        }
        // An empty offset must really be empty.
        assert!(Schunk::from_contiguous_frame(&frame_with_offsets(
            &schunk,
            &repeat,
            &[0, second, 0]
        ))
        .is_err());
    }

    #[test]
    fn test_overlapping_metalayers_are_rejected() {
        let mut schunk = schunk_with_typesize(1);
        schunk.add_metalayer("a", &[1; 200]).unwrap();
        schunk.add_metalayer("b", &[2; 10]).unwrap();
        schunk.append_buffer(&mixed_data(64)).unwrap();
        let mut frame = schunk.to_contiguous_frame();
        // The index has a string of 2 bytes, a marker and the offset per layer.
        let first = 87 + 7;
        let offset: [u8; 4] = frame[first + 3..first + 7].try_into().unwrap();
        frame[first + 10..first + 14].copy_from_slice(&offset);
        let err = Schunk::from_contiguous_frame(&frame).err().unwrap();
        assert_eq!(err, "Invalid frame: metalayers overlap");
        assert_eq!(open_lazy_bytes(&frame).err().unwrap(), err);
    }

    #[test]
    fn test_lazy_and_eager_agree_on_sizes_of_shared_sparse_chunks() {
        let data = mixed_data(64);
        let mut schunk = schunk_with_typesize(1);
        schunk.append_buffer(&data).unwrap();
        schunk.append_buffer(&data).unwrap();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("shared.b2frame");
        schunk.write_sparse_frame_dir(&path).unwrap();
        let index_path = path.join("chunks.b2frame");
        let index = std::fs::read(&index_path).unwrap();
        let header_size = i32::from_be_bytes(index[11..15].try_into().unwrap()) as usize;
        let offsets_len = frame::offsets_chunk_len(&index, header_size, index.len()).unwrap();
        let mut shared = index[..header_size].to_vec();
        shared.extend(frame::build_offsets_chunk(&frame::offsets_bytes(&[0, 0])));
        shared.extend_from_slice(&index[header_size + offsets_len..]);
        let len = shared.len() as u64;
        shared[16..24].copy_from_slice(&len.to_be_bytes());
        std::fs::write(&index_path, shared).unwrap();
        let eager = Schunk::open_sparse_frame(&path).unwrap();
        let lazy = Schunk::open_lazy_sparse_frame(&path).unwrap();
        assert_eq!(lazy.cbytes, eager.cbytes);
        assert_eq!(lazy.decompress_all().unwrap(), data.repeat(2));
    }

    #[test]
    fn test_repeated_empty_chunks_are_read_once() {
        let data = mixed_data(64);
        let mut schunk = schunk_with_typesize(1);
        schunk.append_buffer(&data).unwrap();
        schunk.append_buffer(&[]).unwrap();
        let dir = tempfile::tempdir().unwrap();
        for (name, empty) in [("contiguous", schunk.chunks[0].len() as u64), ("sparse", 1)] {
            let path = dir.path().join(name);
            let mut offsets = vec![empty; 300_000];
            offsets[0] = 0;
            if name == "contiguous" {
                std::fs::write(&path, frame_with_offsets(&schunk, &[], &offsets)).unwrap();
            } else {
                schunk.write_sparse_frame_dir(&path).unwrap();
                let index_path = path.join("chunks.b2frame");
                let index = std::fs::read(&index_path).unwrap();
                let header_size = i32::from_be_bytes(index[11..15].try_into().unwrap()) as usize;
                let offsets_len =
                    frame::offsets_chunk_len(&index, header_size, index.len()).unwrap();
                let mut repeated = index[..header_size].to_vec();
                repeated.extend(frame::build_offsets_chunk(&frame::offsets_bytes(&offsets)));
                repeated.extend_from_slice(&index[header_size + offsets_len..]);
                let len = repeated.len() as u64;
                repeated[16..24].copy_from_slice(&len.to_be_bytes());
                std::fs::write(&index_path, repeated).unwrap();
            }

            // Two chunks, and the offsets chunk of the contiguous frame.
            frame::HEADER_READS.set(0);
            let lazy = Schunk::open_lazy_frame(&path).unwrap();
            let reads = frame::HEADER_READS.get();
            assert!((2..=3).contains(&reads), "{name}: {reads} header reads");
            assert_eq!(lazy.nchunks(), 1);
            assert_eq!(lazy.decompress_all().unwrap(), data);

            let mut eager = Schunk::open(path.to_str().unwrap()).unwrap();
            assert_eq!((eager.nchunks(), eager.cbytes), (1, lazy.cbytes));
            eager.append_buffer(&data).unwrap();
            let reopened = Schunk::open(path.to_str().unwrap()).unwrap();
            assert_eq!(reopened.decompress_all().unwrap(), data.repeat(2));
        }
    }

    /// `count` chunks of 400 bytes, but the last one of `last`, some of them zeros.
    fn write_regular_frame(path: &Path, count: usize, last: usize, sparse: bool) -> Vec<Vec<u8>> {
        let mut schunk = schunk_with_typesize(1);
        let chunks: Vec<Vec<u8>> = (0..count)
            .map(|idx| match idx % 7 {
                5 => vec![0; 400],
                _ => (0..if idx + 1 == count { last } else { 400 })
                    .map(|i| (i / 9 + idx) as u8)
                    .collect(),
            })
            .collect();
        for chunk in &chunks {
            schunk.append_buffer(chunk).unwrap();
        }
        match sparse {
            true => schunk.write_sparse_frame_dir(path).unwrap(),
            false => schunk.to_file(path.to_str().unwrap()).unwrap(),
        }
        chunks
    }

    #[test]
    fn test_opening_lazily_does_not_look_at_every_chunk() {
        let dir = tempfile::tempdir().unwrap();
        for (sparse, last) in [(false, 400), (false, 90), (true, 400), (true, 90)] {
            let what = format!("sparse {sparse}, last {last}");
            let path = dir.path().join(&what);
            let chunks = write_regular_frame(&path, 300, last, sparse);
            frame::HEADER_READS.set(0);
            let lazy = Schunk::open_lazy_frame(&path).unwrap();
            // The last chunk, and the offsets chunk.
            let reads = frame::HEADER_READS.get();
            assert!(reads <= 2, "{what}: {reads} header reads");

            // Slices too only look at the chunks that they need, and once.
            frame::HEADER_READS.set(0);
            for _ in 0..2 {
                assert_eq!(lazy.decompress_chunk(100).unwrap(), chunks[100]);
                let expected = [&chunks[100][390..], &chunks[101][..7]].concat();
                assert_eq!(lazy.get_slice(100 * 400 + 390, 17).unwrap(), expected);
                assert_eq!(lazy.chunk_range_for_byte_slice(799, 2), Ok(1..3));
                assert!(lazy.lazy_chunk(101).is_ok());
            }
            assert_eq!(frame::HEADER_READS.get(), 2, "{what}");

            let eager = Schunk::open(path.to_str().unwrap()).unwrap();
            let offsets = eager.chunk_offsets();
            assert_eq!(lazy.chunk_refs().len(), 300);
            for (idx, chunk) in lazy.chunk_refs().iter().enumerate() {
                assert_eq!(chunk.nbytes, chunks[idx].len(), "{what} {idx}");
                assert_eq!(chunk.cbytes, eager.chunks[idx].len(), "{what} {idx}");
                if chunk.special.is_none() && !sparse {
                    assert_eq!(chunk.offset - lazy.chunk_refs()[0].offset, offsets[idx]);
                }
            }
            assert_eq!(lazy.decompress_all().unwrap(), chunks.concat());
        }
    }

    #[test]
    fn test_damaged_chunk_of_a_lazy_schunk_gives_an_error_when_it_is_used() {
        let dir = tempfile::tempdir().unwrap();
        // Offset in the header, new content, and the error.
        let damages: [(usize, &[u8], &str); 8] = [
            (
                4,
                &399i32.to_le_bytes(),
                "chunk size does not fit the frame",
            ),
            (
                4,
                &401i32.to_le_bytes(),
                "chunk size does not fit the frame",
            ),
            (4, &i32::MAX.to_le_bytes(), "Invalid frame"),
            (12, &i32::MAX.to_le_bytes(), "Invalid frame"),
            (12, &5000i32.to_le_bytes(), "Invalid frame"),
            (12, &3i32.to_le_bytes(), "Invalid frame"),
            (8, &0i32.to_le_bytes(), "Invalid frame"),
            (BLOSC2_CHUNK_TYPESIZE, &[0], "Invalid frame"),
        ];
        for (sparse, (at, bytes, expected)) in [false, true]
            .into_iter()
            .flat_map(|sparse| damages.map(|damage| (sparse, damage)))
        {
            let what = format!("{sparse} {at} {bytes:?}");
            let path = dir.path().join(what.replace(['[', ']'], ""));
            let chunks = write_regular_frame(&path, 20, 90, sparse);
            // Its chunk number in a sparse frame, where zeros have none.
            let lazy = Schunk::open_lazy_frame(&path).unwrap();
            let offset = lazy.chunk_refs()[8].offset;
            let (file, start) = match sparse {
                true => (sframe_chunk_path(&path, offset as u32), 0),
                false => (path.clone(), offset as usize),
            };
            let mut content = std::fs::read(&file).unwrap();
            content[start + at..][..bytes.len()].copy_from_slice(bytes);
            std::fs::write(&file, content).unwrap();

            assert!(Schunk::open(path.to_str().unwrap()).is_err(), "{what}");
            let lazy = Schunk::open_lazy_frame(&path).unwrap();
            for (idx, chunk) in chunks.iter().enumerate().filter(|(idx, _)| *idx != 8) {
                assert_eq!(&lazy.decompress_chunk(idx as i64).unwrap(), chunk);
            }
            for _ in 0..2 {
                let errors = [
                    lazy.decompress_chunk(8).err(),
                    lazy.compressed_chunk_bytes(8).err(),
                    lazy.lazy_chunk(8).err(),
                    lazy.get_slice(8 * 400 + 3, 1).err(),
                    lazy.decompress_all().err(),
                ];
                for err in errors {
                    let err = err.unwrap();
                    assert!(err.contains(expected), "{what}: {err}");
                }
            }
            assert_eq!(lazy.get_slice(7 * 400, 400).unwrap(), chunks[7]);
            let damaged = &lazy.chunk_refs()[8];
            assert_eq!((damaged.cbytes, damaged.nbytes), (0, 400), "{what}");
            assert!(lazy.chunk_refs()[9].cbytes > 0);
        }
    }

    /// Whatever the offsets and the chunks look like, a lazy schunk gives the same data
    /// as an eager one, and an error somewhere if that cannot be opened.
    #[test]
    fn test_lazy_schunk_agrees_with_the_eager_one_on_odd_frames() {
        let mut state = 0x9E37_79B9_7F4A_7C15u64;
        let mut below = |limit: usize| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state >> 8) as usize % limit
        };
        let (mut readable, mut refused_late) = (0, 0);
        for case in 0..3000 {
            let mut schunk = schunk_with_typesize(1);
            let count = 1 + below(7);
            let last = [100, 100, 60][below(3)];
            for idx in 0..count {
                let len = if idx + 1 == count { last } else { 100 };
                let salt = below(200);
                let data: Vec<u8> = (0..len).map(|i| (i * i / 3 + salt) as u8).collect();
                schunk.append_buffer(&data).unwrap();
            }
            let mut offsets = schunk.chunk_offsets();
            for _ in 0..below(4) {
                let (a, b) = (below(count), below(count));
                match below(9) {
                    0..=3 => offsets.swap(a, b),
                    4 | 5 => offsets[a] = frame::encoded_special_offset(BLOSC2_SPECIAL_ZERO),
                    6 => offsets[a] = offsets[b],
                    7 => offsets[a] = offsets[a].wrapping_add(below(40) as u64),
                    _ => offsets.push(offsets[b]),
                }
            }
            let mut bytes = frame_with_offsets(&schunk, &[], &offsets);
            let header_size = i32::from_be_bytes(bytes[11..15].try_into().unwrap()) as usize;
            if below(3) == 0 {
                let chunk = schunk.chunks[..below(count)].iter().map(Vec::len);
                let at = header_size + chunk.sum::<usize>() + below(32);
                bytes[at] = [0, 1, 60, 100, 255, bytes[at] ^ 1][below(6)];
            }

            let eager = Schunk::from_contiguous_frame(&bytes);
            let lazy = open_lazy_bytes(&bytes);
            let eager = match (eager, lazy) {
                (Err(_), Err(_)) => continue,
                (Err(err), Ok((_dir, lazy))) => {
                    assert!(lazy.decompress_all().is_err(), "case {case}: {err}");
                    refused_late += 1;
                    continue;
                }
                (Ok(eager), lazy) => {
                    let (dir, lazy) = lazy.unwrap_or_else(|err| panic!("case {case}: {err}"));
                    assert_eq!(lazy.nchunks(), eager.nchunks(), "case {case}");
                    assert_eq!(lazy.nbytes, eager.nbytes, "case {case}");
                    let sizes = |idx: usize| ChunkHeader::read(&eager.chunks[idx]).unwrap();
                    for idx in 0..eager.chunks.len() {
                        let (a, b) = (
                            eager.decompress_chunk(idx as i64),
                            lazy.decompress_chunk(idx as i64),
                        );
                        assert_eq!(a.is_ok(), b.is_ok(), "case {case} {idx}");
                        assert_eq!(a.ok(), b.ok(), "case {case} {idx}");
                    }
                    for (idx, chunk) in lazy.chunk_refs().iter().enumerate() {
                        assert_eq!(chunk.nbytes, sizes(idx).nbytes as usize, "case {case}");
                        assert_eq!(chunk.cbytes, sizes(idx).cbytes as usize, "case {case}");
                    }
                    let start = below(eager.nbytes as usize);
                    let len = below(eager.nbytes as usize - start + 1);
                    assert_eq!(
                        eager.get_slice(start, len).ok(),
                        lazy.get_slice(start, len).ok(),
                        "case {case}"
                    );
                    drop(dir);
                    eager
                }
            };
            readable += usize::from(eager.nchunks() > 0);
        }
        assert!(
            readable > 500 && refused_late > 50,
            "{readable} {refused_late}"
        );
    }

    /// Frames of variable chunks still need a look at each of them.
    #[cfg(target_os = "linux")]
    #[test]
    fn test_chunk_headers_take_one_read_each() {
        let reads = || -> Option<usize> {
            let counters = std::fs::read_to_string("/proc/thread-self/io").ok()?;
            let line = counters
                .lines()
                .find_map(|line| line.strip_prefix("syscr: "))?;
            line.parse().ok()
        };
        if reads().is_none() {
            return;
        }
        let mut schunk = schunk_with_typesize(1);
        for idx in 0..400 {
            schunk.append_buffer(&mixed_data(40 + idx % 3)).unwrap();
        }
        assert_eq!(schunk.chunksize, 0);
        let frame = schunk.to_contiguous_frame();
        let (dir, lazy) = open_lazy_bytes(&frame).unwrap();
        let before = reads().unwrap();
        let again = Schunk::open_lazy_frame(dir.path().join("frame.b2frame")).unwrap();
        let taken = reads().unwrap() - before;
        assert!((400..440).contains(&taken), "{taken} reads");
        assert_eq!(again.decompress_all(), lazy.decompress_all());
    }

    #[test]
    fn test_copying_vlmetalayers_looks_at_each_a_few_times() {
        let mut schunk = schunk_with_typesize(1);
        for idx in 0..200 {
            let name = format!("layer{idx}");
            schunk.add_vlmetalayer(&name, &mixed_data(100)).unwrap();
        }
        let frame = schunk.to_contiguous_frame();
        let schunk = Schunk::from_contiguous_frame(&frame).unwrap();
        let mut copy = schunk_with_typesize(1);
        VLMETA_HASHES.set(0);
        schunk.copy_vlmetalayers_to(&mut copy).unwrap();
        assert!(VLMETA_HASHES.get() <= 600, "{}", VLMETA_HASHES.get());
        assert_eq!(copy.vlmetalayers, schunk.vlmetalayers);

        // Layers that were edited directly have no encoded content yet.
        let mut edited = schunk.clone();
        edited.vlmetalayers[3].content = mixed_data(50);
        let mut copy = schunk_with_typesize(1);
        edited.copy_vlmetalayers_to(&mut copy).unwrap();
        let reopened = Schunk::from_contiguous_frame(&copy.to_contiguous_frame()).unwrap();
        assert_eq!(reopened.vlmetalayers, edited.vlmetalayers);
        edited.vlmetalayers[3].name = "layer0".to_string();
        edited.vlmetalayer_encoded[3] = None;
        let mut copy = schunk_with_typesize(1);
        assert!(edited.copy_vlmetalayers_to(&mut copy).is_err());
    }

    #[test]
    fn test_lazy_readers_limit_repeated_reads_of_large_chunks() {
        // 32 bytes in a zstd frame of 1 MB that is full of empty blocks.
        let data = mixed_data(32);
        let mut stream = vec![0x28, 0xb5, 0x2f, 0xfd, 0x20, 32];
        stream.resize(6 + 3 * 350_000, 0);
        stream.extend_from_slice(&((32u32 << 3) | 1).to_le_bytes()[..3]);
        stream.extend_from_slice(&data);
        let mut large = vec![0u8; 32];
        ChunkHeader {
            version: BLOSC2_VERSION_FORMAT_STABLE,
            versionlz: 1,
            flags: BLOSC_DOSHUFFLE | BLOSC_DOBITSHUFFLE | 0x10 | (BLOSC_ZSTD_FORMAT << 5),
            typesize: 1,
            nbytes: 32,
            blocksize: 32,
            cbytes: 40 + stream.len() as i32,
            ..Default::default()
        }
        .try_write(&mut large)
        .unwrap();
        large.extend_from_slice(&36i32.to_le_bytes());
        large.extend_from_slice(&(stream.len() as i32).to_le_bytes());
        large.extend_from_slice(&stream);
        // A constant array as older versions stored it.
        let mut constant = schunk_with_typesize(1000);
        let value = mixed_data(1000);
        constant.append_buffer(&value.repeat(2)).unwrap();
        let constant = constant.chunks.remove(0);
        assert!(constant.len() < 1100);

        let contiguous_and_sparse = |chunk: &[u8], count: usize| {
            let mut schunk = schunk_with_typesize(1);
            schunk.append_chunk(chunk).unwrap();
            let dir = tempfile::tempdir().unwrap();
            let sparse = dir.path().join("sparse");
            schunk.write_sparse_frame_dir(&sparse).unwrap();
            let index_path = sparse.join("chunks.b2frame");
            let index = std::fs::read(&index_path).unwrap();
            let header_size = i32::from_be_bytes(index[11..15].try_into().unwrap()) as usize;
            let nbytes = (schunk.nbytes * count as i64).to_be_bytes();
            let offsets = frame::build_offsets_chunk(&frame::offsets_bytes(&vec![0; count]));
            let offsets_len = frame::offsets_chunk_len(&index, header_size, index.len()).unwrap();
            let trailer = &index[header_size + offsets_len..];
            let mut index = [&index[..header_size], &offsets, trailer].concat();
            let len = index.len() as u64;
            index[16..24].copy_from_slice(&len.to_be_bytes());
            index[30..38].copy_from_slice(&nbytes);
            std::fs::write(&index_path, index).unwrap();

            let contiguous = dir.path().join("contiguous");
            let mut frame = frame_with_offsets(&schunk, &[], &vec![0; count]);
            frame[30..38].copy_from_slice(&nbytes);
            std::fs::write(&contiguous, frame).unwrap();
            let opened = [contiguous, sparse].map(|path| Schunk::open_lazy_frame(&path));
            (dir, opened)
        };
        let (_dir, opened) = contiguous_and_sparse(&large, 3);
        for lazy in opened {
            assert_eq!(lazy.unwrap().decompress_all().unwrap(), data.repeat(3));
        }
        for lazy in contiguous_and_sparse(&large, 3000).1 {
            assert_eq!(lazy.unwrap_err(), "Frame expands to too much memory");
        }
        let (_dir, opened) = contiguous_and_sparse(&constant, 1_000_000);
        for lazy in opened {
            let lazy = lazy.unwrap();
            assert_eq!(lazy.nchunks(), 1_000_000);
            assert_eq!(lazy.decompress_chunk(999_999).unwrap(), value.repeat(2));
        }
    }

    #[test]
    fn test_new_sparse_chunk_ids_take_one_look_at_the_offsets() {
        let mut schunk = schunk_with_typesize(1);
        schunk.append_buffer(&mixed_data(64)).unwrap();
        let chunk = &schunk.chunks[0];
        let zero = frame::encoded_special_offset(BLOSC2_SPECIAL_ZERO);
        let mut ids = SparseChunkIds::default();
        let new = |id: u64| Some(id | NEW_SPARSE_CHUNK);
        assert_eq!(ids.offset_for_chunk(&[zero, 4, 2], chunk, Some(2)), new(2));
        assert_eq!(
            ids.offset_for_chunk(&[zero, 4, 2], chunk, Some(zero)),
            new(5)
        );
        assert_eq!(ids.offset_for_chunk(&[], chunk, None), new(6));
        assert_eq!(
            SparseChunkIds::default().offset_for_chunk(&[], chunk, None),
            new(0)
        );
    }

    #[test]
    fn test_empty_repeated_values_with_vlblocks_are_rejected() {
        let mut schunk = schunk_with_typesize(1);
        schunk.append_buffer(&mixed_data(64)).unwrap();
        let mut repeat = vec![0u8; 33];
        ChunkHeader {
            version: BLOSC2_VERSION_FORMAT_VL_BLOCKS,
            versionlz: 1,
            flags: BLOSC_DOSHUFFLE | BLOSC_DOBITSHUFFLE,
            typesize: 1,
            nbytes: 0,
            blocksize: 1,
            cbytes: 33,
            blosc2_flags: BLOSC2_SPECIAL_VALUE << 4,
            ..Default::default()
        }
        .try_write(&mut repeat)
        .unwrap();
        let offsets = [0, schunk.cbytes as u64];
        let frame = frame_with_offsets(&schunk, &repeat, &offsets);
        assert!(Schunk::from_contiguous_frame(&frame).is_ok());
        assert!(open_lazy_bytes(&frame).is_ok());
        repeat[BLOSC2_CHUNK_BLOSC2_FLAGS2] = BLOSC2_VL_BLOCKS;
        let frame = frame_with_offsets(&schunk, &repeat, &offsets);
        for err in [
            Schunk::from_contiguous_frame(&frame).err(),
            open_lazy_bytes(&frame).err(),
        ] {
            assert_eq!(err.unwrap(), "Invalid frame: invalid chunk header");
        }
    }

    /// A sparse frame of `len` chunks that are filled with `value`.
    fn write_filled_sframe(path: &Path, value: u8, len: usize) {
        let mut schunk = Schunk::new(CParams::default(), DParams::default());
        for idx in 0..len {
            let mut data = vec![value; 400];
            data[0] = idx as u8;
            schunk.append_buffer(&data).unwrap();
        }
        schunk.write_sparse_frame_dir(path).unwrap();
    }

    /// Run `test` while `hook` is called before every chunk file that it opens, with
    /// the number of earlier calls. Returns the number of calls too.
    #[cfg(unix)]
    fn with_chunk_hook<T>(
        mut hook: impl FnMut(usize) + 'static,
        test: impl FnOnce() -> T,
    ) -> (T, usize) {
        let calls = std::rc::Rc::new(std::cell::Cell::new(0));
        let counter = std::rc::Rc::clone(&calls);
        BEFORE_SFRAME_CHUNK.set(Some(Box::new(move || {
            hook(counter.replace(counter.get() + 1));
        })));
        let result = test();
        BEFORE_SFRAME_CHUNK.set(None);
        (result, calls.get())
    }

    /// What all chunks of a frame are filled with, read eagerly or lazily.
    #[cfg(unix)]
    fn sframe_filling(path: &Path, lazy: bool) -> Result<(usize, Vec<u8>), String> {
        let (nchunks, data) = match lazy {
            true => {
                let schunk = Schunk::open_lazy_frame(path)?;
                (schunk.nchunks(), schunk.decompress_all()?)
            }
            false => {
                let schunk = Schunk::open(path.to_str().unwrap())?;
                (schunk.nchunks(), schunk.decompress_all()?)
            }
        };
        let mut values: Vec<u8> = data.chunks(400).flat_map(|c| c[1..].to_vec()).collect();
        values.dedup();
        Ok((nchunks as usize, values))
    }

    /// Other processes replace a directory with plain renames, as this does.
    #[cfg(unix)]
    #[test]
    fn sparse_frame_replaced_by_another_process_is_never_mixed() {
        for (lazy, new_len) in [(false, 4), (false, 1), (true, 4), (true, 1)] {
            let dir = tempfile::tempdir().unwrap();
            let paths = ["frame", "new", ".frame.old.0"].map(|name| dir.path().join(name));
            let [path, new, old] = paths.clone();
            write_filled_sframe(&path, 1, 4);
            write_filled_sframe(&new, 2, new_len);
            // Opening lazily only looks at one chunk.
            let during_open = usize::from(!lazy);
            let swap = move |call| {
                if call == during_open {
                    std::fs::rename(&path, &old).unwrap();
                    std::fs::rename(&new, &path).unwrap();
                }
            };
            let (filling, _) = with_chunk_hook(swap, || sframe_filling(&paths[0], lazy));
            assert_eq!(filling, Ok((new_len, vec![2])), "lazy {lazy}");
        }

        // Too late for opening it again.
        let dir = tempfile::tempdir().unwrap();
        let paths = ["frame", "new", ".frame.old.0"].map(|name| dir.path().join(name));
        let [path, new, old] = paths.clone();
        write_filled_sframe(&path, 1, 4);
        write_filled_sframe(&new, 2, 4);
        let swap = move |call| {
            if call == 2 {
                std::fs::rename(&path, &old).unwrap();
                std::fs::rename(&new, &path).unwrap();
            }
        };
        let (filling, _) = with_chunk_hook(swap, || sframe_filling(&paths[0], true));
        assert_eq!(filling, Err(FRAME_REWRITTEN.to_string()));
    }

    #[cfg(unix)]
    #[test]
    fn sparse_frame_missing_while_it_is_replaced_is_waited_for() {
        let dir = tempfile::tempdir().unwrap();
        let [path, old] = ["frame", ".frame.old.0"].map(|name| dir.path().join(name));
        for lazy in [false, true] {
            write_filled_sframe(&path, 1, 3);
            std::fs::rename(&path, &old).unwrap();
            std::thread::scope(|scope| {
                scope.spawn(|| {
                    std::thread::sleep(Duration::from_millis(30));
                    std::fs::rename(&old, &path).unwrap();
                });
                assert_eq!(sframe_filling(&path, lazy), Ok((3, vec![1])));
            });
            // It goes away while its chunks are being read.
            let (from, to) = (path.clone(), old.clone());
            let hide = move |call| {
                if call == usize::from(!lazy) {
                    std::fs::rename(&from, &to).unwrap();
                    let (from, to) = (from.clone(), to.clone());
                    std::thread::spawn(move || {
                        std::thread::sleep(Duration::from_millis(30));
                        std::fs::rename(&to, &from).unwrap();
                    });
                }
            };
            let (filling, _) = with_chunk_hook(hide, || sframe_filling(&path, lazy));
            assert_eq!(filling, Ok((3, vec![1])));
        }

        // Neither a frame that is not there nor a missing chunk is waited for.
        let missing = dir.path().join("missing");
        let not_found = std::io::ErrorKind::NotFound.into();
        assert!(!is_sframe_being_replaced(&missing, &not_found));
        let err = Schunk::open(missing.to_str().unwrap()).err().unwrap();
        assert!(
            err.starts_with("Failed to read file: No such file"),
            "{err}"
        );
        let err = Schunk::open_sparse_frame(&missing).err().unwrap();
        assert!(
            err.starts_with("Failed to read sframe directory: No such file"),
            "{err}"
        );
        std::fs::rename(sframe_chunk_path(&path, 1), dir.path().join("chunk")).unwrap();
        let (result, calls) = with_chunk_hook(|_| (), || Schunk::open_sparse_frame(&path));
        let err = result.err().unwrap();
        assert!(
            err.starts_with("Failed to open sparse frame chunk: No such file"),
            "{err}"
        );
        assert_eq!(calls, 2);
        // After a crash the old version may stay there without a new one.
        std::fs::rename(&path, &old).unwrap();
        let start = Instant::now();
        assert!(Schunk::open_sparse_frame(&path).is_err());
        assert!(start.elapsed() < Duration::from_secs(2));
    }

    #[cfg(unix)]
    #[test]
    fn reading_a_sparse_frame_that_is_always_replaced_ends() {
        let dir = tempfile::tempdir().unwrap();
        let [path, other] = ["frame", "other"].map(|name| dir.path().join(name));
        let hidden = dir.path().join(".frame.old.0");
        write_filled_sframe(&path, 1, 3);
        write_filled_sframe(&other, 2, 3);
        let target = path.clone();
        let swap = move |_| {
            std::fs::rename(&target, &hidden).unwrap();
            std::fs::rename(&other, &target).unwrap();
            std::fs::rename(&hidden, &other).unwrap();
        };
        let start = Instant::now();
        // Three chunks are an odd number of swaps, so each try ends with the other one.
        let (result, _) = with_chunk_hook(swap, || Schunk::open_sparse_frame(&path));
        assert_eq!(result.err().unwrap(), "Sparse frame keeps being replaced");
        assert!(start.elapsed() < Duration::from_secs(20));
    }

    #[cfg(unix)]
    #[test]
    fn sparse_frame_is_not_read_again_for_each_append() {
        for lazy in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("frame");
            write_filled_sframe(&path, 1, 3);
            let (index, new_index) = (path.join("chunks.b2frame"), path.join("staging"));
            let append = move |_| {
                std::fs::copy(&index, &new_index).unwrap();
                std::fs::rename(&new_index, &index).unwrap();
            };
            let (result, calls) = with_chunk_hook(append, || match lazy {
                true => Schunk::open_lazy_frame(&path).map(|schunk| schunk.nchunks()),
                false => Schunk::open_sparse_frame(&path).map(|schunk| schunk.nchunks()),
            });
            // A lazy one only looks at the last chunk.
            let expected = if lazy { 1 } else { 3 };
            assert_eq!((result, calls), (Ok(3), expected));
        }
    }

    fn copy_dir(from: &Path, to: &Path) {
        std::fs::create_dir(to).unwrap();
        for entry in std::fs::read_dir(from).unwrap() {
            let entry = entry.unwrap();
            std::fs::copy(entry.path(), to.join(entry.file_name())).unwrap();
        }
    }

    /// Changes of a sparse frame of four chunks.
    const SFRAME_CHANGES: [fn(&mut Schunk); 7] = [
        |schunk| assert!(schunk.update_chunk(1, &mixed_data(400)).is_ok()),
        |schunk| assert!(schunk.insert_buffer(1, &mixed_data(400)).is_ok()),
        |schunk| assert!(schunk.delete_chunk(1).is_ok()),
        |schunk| assert!(schunk.delete_chunk(3).is_ok()),
        |schunk| assert!(schunk.reorder_chunks(&[3, 1, 0, 2]).is_ok()),
        |schunk| assert!(schunk.set_slice(350, &mixed_data(500)).is_ok()),
        |schunk| assert!(schunk.add_vlmetalayer("vl", &mixed_data(400)).is_ok()),
    ];

    /// Tests that wait for a locked frame. Other frames can have the same mutex, and would
    /// have less time left.
    #[cfg(unix)]
    static SFRAME_LOCK_TESTS: Mutex<()> = Mutex::new(());

    /// Without the lock the change could destroy the frame of another process.
    #[cfg(unix)]
    #[test]
    fn locked_sparse_frames_are_not_changed() {
        let _alone = lock_recovering(&SFRAME_LOCK_TESTS);
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("frame");
        write_filled_sframe(&path, 1, 4);
        let mut schunk = Schunk::open_sparse_frame(&path).unwrap();
        let names = || -> std::collections::BTreeSet<_> {
            let entries = std::fs::read_dir(&path).unwrap();
            entries.map(|entry| entry.unwrap().file_name()).collect()
        };
        let before = (names(), schunk.decompress_all().unwrap());
        let lock = std::fs::File::open(path.join("chunks.b2frame")).unwrap();
        lock.lock().unwrap();
        for change in SFRAME_CHANGES {
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                change(&mut schunk);
            }));
            assert!(result.is_err());
            assert_eq!(names(), before.0);
            assert_eq!(schunk.decompress_all().unwrap(), before.1);
        }
        assert_eq!(schunk.append_buffer(&mixed_data(400)), Err(SFRAME_LOCKED));
        let start = std::time::Instant::now();
        assert!(schunk.write_sparse_frame_dir(&path).is_err());
        assert!(start.elapsed() < 5 * SFRAME_LOCK_TIMEOUT);
        assert_eq!(names(), before.0);
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1);

        // Somebody who only needs it for a moment is waited for.
        std::thread::scope(|scope| {
            scope.spawn(move || {
                std::thread::sleep(SFRAME_LOCK_TIMEOUT / 5);
                drop(lock);
            });
            schunk.append_buffer(&mixed_data(400)).unwrap();
        });
        let saved = Schunk::open_sparse_frame(&path).unwrap();
        assert_eq!(saved.nchunks(), 5);
    }

    /// Calls `action` the first time that this thread gets to `step`.
    #[cfg(unix)]
    fn at_sframe_step(step: &'static str, action: impl FnOnce() + 'static) {
        let mut action = Some(action);
        AFTER_SFRAME_STEP.set(Some(Box::new(move |now| {
            if let Some(action) = action.take_if(|_| now == step) {
                action();
            }
        })));
    }

    /// The lock that another process has while it changes the frame in place.
    #[cfg(unix)]
    fn lock_of_other_process(frame: &Path) -> std::fs::File {
        let file = std::fs::File::open(frame.join("chunks.b2frame")).unwrap();
        file.try_lock().unwrap();
        file
    }

    /// Between looking for the lock and moving the directory, another frame can get there,
    /// which somebody is changing. It must not be replaced before that is done.
    #[cfg(unix)]
    #[test]
    fn sparse_frame_that_appears_while_replacing_it_is_locked_first() {
        let _alone = lock_recovering(&SFRAME_LOCK_TESTS);
        for was_missing in [true, false] {
            for is_released in [false, true] {
                let dir = tempfile::tempdir().unwrap();
                let [path, aside, old, new] =
                    ["frame", "aside", "old", "new"].map(|name| dir.path().join(name));
                write_filled_sframe(&aside, 1, 3);
                write_filled_sframe(&new, 2, 3);
                let schunk = Schunk::open_sparse_frame(&new).unwrap();
                if !was_missing {
                    // Nobody could lock this one.
                    std::fs::create_dir(&path).unwrap();
                    std::os::unix::fs::symlink("nowhere", path.join("chunks.b2frame")).unwrap();
                }
                let directory = inode_of(&std::fs::metadata(&aside).unwrap());
                let held = std::rc::Rc::new(std::cell::RefCell::new(None));
                let (target, holder) = (path.clone(), held.clone());
                at_sframe_step("looked for index", move || {
                    if !was_missing {
                        std::fs::rename(&target, &old).unwrap();
                    }
                    std::fs::rename(&aside, &target).unwrap();
                    let lock = lock_of_other_process(&target);
                    if is_released {
                        std::thread::spawn(move || {
                            std::thread::sleep(SFRAME_LOCK_TIMEOUT / 5);
                            drop(lock);
                        });
                    } else {
                        *holder.borrow_mut() = Some(lock);
                    }
                });
                let result = schunk.write_sparse_frame_dir(&path);
                AFTER_SFRAME_STEP.set(None);
                let what = format!("missing {was_missing}, released {is_released}");
                let value = if is_released { 2 } else { 1 };
                assert_eq!(result.is_ok(), is_released, "{what}: {result:?}");
                assert_eq!(sframe_filling(&path, false), Ok((3, vec![value])), "{what}");
                let now = inode_of(&std::fs::metadata(&path).unwrap());
                assert_eq!(now == directory, !is_released, "{what}");
                drop(held);
            }
        }
    }

    /// Some file systems do not rename a directory with an open file, so the lock is given
    /// up before.
    #[cfg(unix)]
    #[test]
    fn sparse_frame_is_only_moved_unlocked_if_nobody_else_has_the_lock() {
        let _alone = lock_recovering(&SFRAME_LOCK_TESTS);
        for is_changed in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let [path, new] = ["frame", "new"].map(|name| dir.path().join(name));
            write_filled_sframe(&path, 1, 3);
            write_filled_sframe(&new, 2, 3);
            let schunk = Schunk::open_sparse_frame(&new).unwrap();
            let held = std::rc::Rc::new(std::cell::RefCell::new(None));
            let (target, holder) = (path.clone(), held.clone());
            at_sframe_step("unlocked", move || {
                if is_changed {
                    *holder.borrow_mut() = Some(lock_of_other_process(&target));
                }
            });
            REFUSE_LOCKED_MOVES.set(true);
            let result = schunk.write_sparse_frame_dir(&path);
            REFUSE_LOCKED_MOVES.set(false);
            AFTER_SFRAME_STEP.set(None);
            assert_eq!(result.is_ok(), !is_changed, "{result:?}");
            let value = if is_changed { 1 } else { 2 };
            assert_eq!(sframe_filling(&path, false), Ok((3, vec![value])));
            assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 2);
        }
    }

    /// Until then the new directory may be moved away again.
    #[cfg(unix)]
    #[test]
    fn new_sparse_frame_is_locked_until_foreign_files_are_moved() {
        let dir = tempfile::tempdir().unwrap();
        let [path, new] = ["frame", "new"].map(|name| dir.path().join(name));
        write_filled_sframe(&path, 1, 3);
        write_filled_sframe(&new, 2, 3);
        std::fs::write(path.join("notes"), "text").unwrap();
        let is_locked = std::rc::Rc::new(std::cell::Cell::new(false));
        let (target, found) = (path.clone(), is_locked.clone());
        at_sframe_step("directory", move || {
            assert!(!target.join("notes").exists());
            let index = std::fs::File::open(target.join("chunks.b2frame")).unwrap();
            found.set(index.try_lock().is_err());
        });
        let schunk = Schunk::open_sparse_frame(&new).unwrap();
        schunk.write_sparse_frame_dir(&path).unwrap();
        AFTER_SFRAME_STEP.set(None);
        assert!(is_locked.get());
        assert_eq!(sframe_filling(&path, false), Ok((3, vec![2])));
        assert!(path.join("notes").exists());
        lock_of_other_process(&path);
    }

    #[cfg(unix)]
    #[test]
    fn directories_without_an_index_file_are_not_waited_for() {
        let dir = tempfile::tempdir().unwrap();
        let mut schunk = schunk_with_typesize(1);
        schunk.append_buffer(&[2; 400]).unwrap();
        let start = Instant::now();
        let path = dir.path().join("foreign");
        std::fs::create_dir(&path).unwrap();
        schunk.write_sparse_frame_dir(&path).unwrap();
        // Another directory gets there after looking for an index file.
        let foreign = path.clone();
        std::fs::rename(&path, dir.path().join("frame")).unwrap();
        at_sframe_step("looked for index", move || {
            std::fs::create_dir(&foreign).unwrap();
            std::fs::write(foreign.join("notes"), "text").unwrap();
        });
        assert!(schunk.write_sparse_frame_dir(&path).is_err());
        AFTER_SFRAME_STEP.set(None);
        assert!(schunk.write_sparse_frame_dir(&path).is_err());
        assert_eq!(std::fs::read(path.join("notes")).unwrap(), b"text");
        assert_eq!(std::fs::read_dir(&path).unwrap().count(), 1);
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 2);
        assert!(start.elapsed() < SFRAME_LOCK_TIMEOUT);
    }

    #[cfg(unix)]
    #[test]
    fn threads_do_not_wait_for_a_locked_sparse_frame_one_after_the_other() {
        let _alone = lock_recovering(&SFRAME_LOCK_TESTS);
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("frame");
        write_filled_sframe(&path, 1, 3);
        let handles: Vec<_> = (0..4)
            .map(|_| Schunk::open_sparse_frame(&path).unwrap())
            .collect();
        let _lock = lock_of_other_process(&path);
        let start = Instant::now();
        std::thread::scope(|scope| {
            for (idx, mut schunk) in handles.into_iter().enumerate() {
                let path = &path;
                scope.spawn(move || match idx {
                    0 => assert!(schunk.write_sparse_frame_dir(path).is_err()),
                    _ => assert_eq!(schunk.append_buffer(&[2; 400]), Err(SFRAME_LOCKED)),
                });
            }
        });
        let elapsed = start.elapsed();
        assert!(elapsed >= SFRAME_LOCK_TIMEOUT, "{elapsed:?}");
        assert!(elapsed < 2 * SFRAME_LOCK_TIMEOUT, "{elapsed:?}");
    }

    #[cfg(unix)]
    #[test]
    fn first_append_after_opening_writes_missing_files_again() {
        let changes: [fn(&mut Schunk); 2] = [
            |schunk| assert!(schunk.append_buffer(&mixed_data(400)).is_ok()),
            |schunk| assert!(schunk.add_vlmetalayer("vl", b"content").is_ok()),
        ];
        for change in changes {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("frame");
            let mut schunk = schunk_with_typesize(1);
            for value in 1..4u8 {
                let data: Vec<u8> = mixed_data(400).iter().map(|byte| byte ^ value).collect();
                schunk.append_buffer(&data).unwrap();
            }
            schunk.write_sparse_frame_dir(&path).unwrap();
            let mut schunk = Schunk::open_sparse_frame(&path).unwrap();
            std::fs::remove_file(path.join("00000001.chunk")).unwrap();
            change(&mut schunk);
            let saved = Schunk::open_sparse_frame(&path).unwrap();
            assert_eq!(saved.chunks, schunk.chunks);
        }
    }

    #[cfg(unix)]
    #[test]
    fn missing_files_of_kept_chunks_are_written_again() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("frame");
        write_filled_sframe(&path, 1, 4);
        let mut schunk = Schunk::open_sparse_frame(&path).unwrap();
        schunk.set_slice(0, &mixed_data(1600)).unwrap();
        let id = schunk.frame_offsets.as_ref().unwrap()[2];
        std::fs::remove_file(path.join(format!("{id:08X}.chunk"))).unwrap();
        schunk.update_chunk(0, &[3; 400]).unwrap();
        let saved = Schunk::open_sparse_frame(&path).unwrap();
        assert_eq!(
            saved.decompress_all().unwrap(),
            schunk.decompress_all().unwrap()
        );
    }

    /// All chunks look the same to the hash here, so that it cannot find any change.
    #[test]
    fn changes_of_sparse_frames_do_not_depend_on_a_hash() {
        use crate::b2nd::{B2ndArray, B2ndMeta};
        type Change = fn(&mut Schunk);
        let changes: [Change; 10] = [
            |schunk| assert!(schunk.update_chunk(1, &mixed_data(400)).is_ok()),
            |schunk| {
                let mut other = schunk_with_typesize(1);
                other.append_buffer(&mixed_data(400)).unwrap();
                assert_eq!(
                    schunk.update_compressed_chunk_c(1, &other.chunks[0], true),
                    4
                );
            },
            |schunk| assert!(schunk.set_slice(350, &mixed_data(500)).is_ok()),
            |schunk| {
                let mut other = schunk_with_typesize(1);
                other.append_buffer(&mixed_data(400)).unwrap();
                let updates = vec![(0, other.chunks[0].clone()), (3, other.chunks.remove(0))];
                assert!(schunk.replace_chunks(updates).is_ok());
            },
            |schunk| assert!(schunk.insert_buffer(1, &mixed_data(400)).is_ok()),
            |schunk| assert!(schunk.insert_buffer(4, &mixed_data(400)).is_ok()),
            |schunk| assert!(schunk.delete_chunk(1).is_ok()),
            |schunk| assert!(schunk.delete_chunk(3).is_ok()),
            |schunk| assert!(schunk.reorder_chunks(&[3, 1, 0, 2]).is_ok()),
            |schunk| assert!(schunk.append_buffer(&mixed_data(400)).is_ok()),
        ];
        SAME_FINGERPRINTS.set(true);
        let dir = tempfile::tempdir().unwrap();
        for (nth, change) in changes.into_iter().enumerate() {
            let path = dir.path().join(format!("frame{nth}"));
            let mut schunk = schunk_with_typesize(1);
            for idx in 0..4u8 {
                let data: Vec<u8> = mixed_data(400).iter().map(|b| b ^ (idx + 1)).collect();
                schunk.append_buffer(&data).unwrap();
            }
            schunk.write_sparse_frame_dir(&path).unwrap();
            let directory = inode_of(&std::fs::metadata(&path).unwrap());
            let mut memory = schunk;
            let mut schunk = Schunk::open_sparse_frame(&path).unwrap();
            for round in 0..2 {
                if schunk.nchunks() < 4 {
                    break;
                }
                change(&mut schunk);
                change(&mut memory);
                let expected = memory.decompress_all().unwrap();
                let saved = Schunk::open_sparse_frame(&path).unwrap();
                assert!(saved.decompress_all().unwrap() == expected, "{nth} {round}");
                let ids = schunk.frame_offsets.as_ref().unwrap();
                assert!(ids.iter().all(|&id| id < NEW_SPARSE_CHUNK), "{nth}");
            }
            if cfg!(unix) {
                let now = inode_of(&std::fs::metadata(&path).unwrap());
                assert_eq!(now, directory, "change {nth} wrote everything again");
            }
        }

        let path = dir.path().join("array");
        let meta = B2ndMeta::new(vec![20, 20], vec![4, 4], vec![2, 2], "|u1", 0).unwrap();
        let cparams = schunk_with_typesize(1).cparams;
        let data: Vec<u8> = (0..400).map(|i| (i % 251 + 1) as u8).collect();
        let mut memory =
            B2ndArray::from_dense_buffer(meta, &data, cparams, DParams::default()).unwrap();
        memory.schunk.write_sparse_frame_dir(&path).unwrap();
        let mut array = B2ndArray::open(&path).unwrap();
        let changes: [fn(&mut B2ndArray); 6] = [
            |array| array.set_slice(&[3, 3], &[9, 9], &[77; 36]).unwrap(),
            |array| {
                let mut view = array.expand_dims_view(&[true, false, false]).unwrap();
                view.set_slice(&[0, 2, 2], &[1, 7, 7], &[78; 25]).unwrap();
            },
            |array| array.resize(vec![22, 23]).unwrap(),
            |array| array.set_slice(&[18, 18], &[22, 23], &[79; 20]).unwrap(),
            // Cuts chunks, whose other items become zeros.
            |array| array.resize(vec![13, 14]).unwrap(),
            |array| {
                array
                    .resize_with_start(vec![17, 14], Some(&[4, 0]))
                    .unwrap()
            },
        ];
        for (nth, change) in changes.into_iter().enumerate() {
            for array in [&mut memory, &mut array] {
                change(array);
            }
            let expected = memory.to_dense_buffer().unwrap();
            assert!(array.to_dense_buffer().unwrap() == expected, "{nth}");
            let saved = B2ndArray::open(&path).unwrap();
            assert!(saved.to_dense_buffer().unwrap() == expected, "{nth}");
        }
        SAME_FINGERPRINTS.set(false);
    }

    /// Also over the end of a block, and in the part after the last whole one.
    #[test]
    fn fingerprints_differ_for_all_pairs_of_flipped_bits() {
        let chunk = mixed_data(FINGERPRINT_BLOCK + 8 * 9 + 5);
        let fingerprint = chunk_fingerprint(&chunk);
        let mut edited = chunk.clone();
        for word in [0, 1, 7, FINGERPRINT_BLOCK / 8 - 2, FINGERPRINT_BLOCK / 8] {
            for distance in [0, 1, 2, 4, 8] {
                for (one, two) in (0..64).flat_map(|one| (0..64).map(move |two| (one, two))) {
                    if distance == 0 && one >= two {
                        continue;
                    }
                    for bit in [word * 64 + one, (word + distance) * 64 + two] {
                        edited[bit / 8] ^= 1 << (bit % 8);
                    }
                    let what = (word, distance, one, two);
                    assert_ne!(chunk_fingerprint(&edited), fingerprint, "{what:?}");
                    edited.copy_from_slice(&chunk);
                }
            }
        }
        for bit in 0..chunk.len() * 8 {
            edited[bit / 8] ^= 1 << (bit % 8);
            assert_ne!(chunk_fingerprint(&edited), fingerprint, "{bit}");
            edited[bit / 8] ^= 1 << (bit % 8);
        }
        let zeros = [0; 3 * FINGERPRINT_BLOCK];
        let all: std::collections::HashSet<_> = (0..=zeros.len())
            .map(|len| chunk_fingerprint(&zeros[..len]))
            .collect();
        assert_eq!(all.len(), zeros.len() + 1);
    }

    /// What is there after a crash at any moment is the old or the new frame, and it
    /// can be changed again.
    #[test]
    fn sparse_frame_is_complete_after_every_step_of_a_change() {
        for (nth, change) in SFRAME_CHANGES.into_iter().enumerate() {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("frame");
            write_filled_sframe(&path, 1, 4);
            let mut schunk = Schunk::open_sparse_frame(&path).unwrap();
            let content = |schunk: &Schunk| {
                (
                    schunk.decompress_all().unwrap(),
                    schunk.vlmetalayers.clone(),
                )
            };
            let old = content(&schunk);
            let steps = std::rc::Rc::new(std::cell::RefCell::new(Vec::new()));
            let (seen, source, copies) = (steps.clone(), path.clone(), dir.path().to_path_buf());
            AFTER_SFRAME_STEP.set(Some(Box::new(move |step| {
                let mut seen = seen.borrow_mut();
                copy_dir(&source, &copies.join(format!("copy{}", seen.len())));
                seen.push(step.to_string());
            })));
            change(&mut schunk);
            AFTER_SFRAME_STEP.set(None);
            let new = content(&schunk);
            assert_eq!(content(&Schunk::open_sparse_frame(&path).unwrap()), new);

            let steps = steps.borrow();
            let published = steps.iter().position(|step| step == "index");
            let published = published.expect("it was not changed in place");
            for (idx, step) in steps.iter().enumerate() {
                let what = format!("change {nth}, step {idx} {step}");
                let copy = dir.path().join(format!("copy{idx}"));
                let expected = if idx < published { &old } else { &new };
                let mut found = Schunk::open_sparse_frame(&copy).unwrap();
                assert_eq!(&content(&found), expected, "{what}");
                let lazy = Schunk::open_lazy_frame(&copy).unwrap();
                assert_eq!(lazy.decompress_all().unwrap(), expected.0, "{what}");
                // Leftover files are not in the way.
                for step in 0..3 {
                    found.update_chunk(0, &[9 + step; 400]).unwrap();
                    found.append_buffer(&mixed_data(400)).unwrap();
                    let reopened = Schunk::open_sparse_frame(&copy).unwrap();
                    assert_eq!(content(&reopened), content(&found), "{what}");
                }
            }
        }
    }

    /// Another process changes the frame after its index was read.
    #[cfg(unix)]
    #[test]
    fn sparse_frame_that_is_changed_in_place_while_it_is_opened_is_read_again() {
        for lazy in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let [path, new] = ["frame", "new"].map(|name| dir.path().join(name));
            write_filled_sframe(&path, 1, 3);
            copy_dir(&path, &new);
            let mut schunk = Schunk::open_sparse_frame(&new).unwrap();
            for idx in 0..3 {
                schunk.update_chunk(idx, &[2; 400]).unwrap();
            }
            let target = path.clone();
            let change = move |call| {
                if call > 0 {
                    return;
                }
                let ids = |dir: &Path| -> Vec<_> {
                    let entries = std::fs::read_dir(dir).unwrap();
                    let names = entries.map(|entry| entry.unwrap().file_name());
                    names.filter(|name| name != "chunks.b2frame").collect()
                };
                let old_ids = ids(&target);
                for name in ids(&new) {
                    assert!(!old_ids.contains(&name));
                    std::fs::copy(new.join(&name), target.join(&name)).unwrap();
                }
                std::fs::rename(new.join("chunks.b2frame"), target.join("chunks.b2frame")).unwrap();
                for name in old_ids {
                    std::fs::remove_file(target.join(name)).unwrap();
                }
            };
            let (filling, _) = with_chunk_hook(change, || sframe_filling(&path, lazy));
            assert_eq!(filling, Ok((3, vec![2])), "lazy {lazy}");
        }
    }

    /// Write a frame of either kind that is filled with `value`.
    #[cfg(unix)]
    fn write_filled_frame(path: &Path, value: u8, sparse: bool) {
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
            let mut version = FrameVersion::of(&metadata);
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
            assert_eq!(sframe_filling(&path, true), Ok((3, vec![2])));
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
                    assert!(sframe_filling(&other, true).is_ok());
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

    /// A directory can hold very many frames, so nothing may list it.
    #[cfg(unix)]
    #[test]
    fn missing_frames_take_few_lookups_and_no_listing() {
        use std::os::unix::fs::PermissionsExt;
        let set_mode = |path: &Path, mode| {
            std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap();
        };
        fn lookups<T>(test: impl FnOnce() -> T) -> (T, usize) {
            let before = SFRAME_BACKUP_LOOKUPS.get();
            let result = test();
            (result, SFRAME_BACKUP_LOOKUPS.get() - before)
        }
        let dir = tempfile::tempdir().unwrap();
        let [path, old, file, sparse] =
            ["frame", ".frame.old.0", "file", "sparse"].map(|name| dir.path().join(name));
        // Files can be used and made in it, but listing it fails, unless we are root.
        set_mode(dir.path(), 0o311);

        let limit = SFRAME_BACKUP_LOOKUP_NAMES as usize + 1;
        let name = path.to_str().unwrap();
        assert_eq!(lookups(|| Schunk::open(name).is_err()), (true, limit));
        let open_lazy = || Schunk::open_lazy_frame(&path).is_err();
        assert_eq!(lookups(open_lazy), (true, limit));
        let open_at = || Schunk::open_frame_at(&path, 0).is_err();
        assert_eq!(lookups(open_at), (true, limit));

        // Making, opening, changing and replacing frames does not look for old ones.
        let ((), count) = lookups(|| {
            for (path, is_sparse) in [(&file, false), (&sparse, true)] {
                let mut schunk = Schunk::new(CParams::default(), DParams::default());
                schunk.append_buffer(&[1; 400]).unwrap();
                for _ in 0..2 {
                    match is_sparse {
                        true => schunk.write_sparse_frame_dir(path).unwrap(),
                        false => schunk.to_file(path.to_str().unwrap()).unwrap(),
                    }
                }
                let mut opened = Schunk::open(path.to_str().unwrap()).unwrap();
                for value in 2..5 {
                    opened.append_buffer(&[value; 400]).unwrap();
                }
                opened.update_chunk(0, &[9; 400]).unwrap();
                opened.add_vlmetalayer("vl", b"abc").unwrap();
                opened.delete_chunk(1).unwrap();
                let lazy = Schunk::open_lazy_frame(path).unwrap();
                assert_eq!(lazy.decompress_all().unwrap().len(), 1200);
            }
            schunk_append_twice(&file);
        });
        assert_eq!(count, 0);

        // A frame that is being replaced is found without a listing.
        write_filled_sframe(&path, 1, 3);
        std::fs::rename(&path, &old).unwrap();
        std::thread::scope(|scope| {
            scope.spawn(|| {
                std::thread::sleep(Duration::from_millis(30));
                std::fs::rename(&old, &path).unwrap();
            });
            assert_eq!(sframe_filling(&path, false), Ok((3, vec![1])));
        });
        set_mode(dir.path(), 0o755);
    }

    #[cfg(unix)]
    fn schunk_append_twice(path: &Path) {
        let mut schunk = Schunk::new(CParams::default(), DParams::default());
        schunk.append_buffer(&[1; 400]).unwrap();
        for _ in 0..2 {
            let offset = schunk.append_contiguous_frame_file(path).unwrap();
            assert!(Schunk::open_frame_at(path, offset).is_ok());
        }
    }

    /// Whatever has the name of a backup stays as it is.
    #[cfg(unix)]
    #[test]
    fn sparse_frame_backups_use_free_names() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("frame");
        let taken = |n: u32| sframe_backup_path(&path, n);
        assert_eq!(taken(0), dir.path().join(".frame.old.0"));
        write_filled_sframe(&taken(0), 7, 2);
        std::fs::write(taken(1), b"file").unwrap();
        std::fs::create_dir(taken(2)).unwrap();
        std::os::unix::fs::symlink("nowhere", taken(3)).unwrap();
        // More than readers look for.
        for n in 4..SFRAME_BACKUP_LOOKUP_NAMES + 2 {
            std::fs::create_dir(taken(n)).unwrap();
        }
        let count = || std::fs::read_dir(dir.path()).unwrap().count();
        let before = count();
        // The first one finds an empty directory.
        std::fs::create_dir(&path).unwrap();
        for value in 1..4 {
            write_filled_sframe(&path, value, 3);
            assert_eq!(sframe_filling(&path, false), Ok((3, vec![value])));
            assert_eq!(count(), before + 1);
        }
        assert_eq!(sframe_filling(&taken(0), false), Ok((2, vec![7])));
        assert_eq!(std::fs::read(taken(1)).unwrap(), b"file");
        assert_eq!(std::fs::read_dir(taken(2)).unwrap().count(), 0);
        let link = std::fs::symlink_metadata(taken(3)).unwrap();
        assert!(link.file_type().is_symlink());

        // A file of that name does not make a missing frame worth waiting for.
        let missing = dir.path().join("missing");
        std::fs::write(sframe_backup_path(&missing, 0), b"file").unwrap();
        let not_found = std::io::ErrorKind::NotFound.into();
        assert!(!is_sframe_being_replaced(&missing, &not_found));
    }

    /// Frames whose names are cut to the same one use the same backup names, but not
    /// the same lock, like writers in other processes.
    #[cfg(unix)]
    #[test]
    fn writers_with_the_same_backup_names_keep_their_frames() {
        let dir = tempfile::tempdir().unwrap();
        let paths: Vec<_> = (0..4)
            .map(|idx| dir.path().join(format!("{}{idx}", "n".repeat(210))))
            .collect();
        assert_eq!(
            sframe_backup_path(&paths[0], 0),
            sframe_backup_path(&paths[1], 0)
        );
        std::thread::scope(|scope| {
            for (idx, path) in paths.iter().enumerate() {
                scope.spawn(move || {
                    for round in 0..100 {
                        let value = (idx * 50 + round % 50) as u8;
                        write_filled_sframe(path, value, 3);
                        assert_eq!(sframe_filling(path, false), Ok((3, vec![value])));
                    }
                });
            }
        });
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 4);
    }
}
