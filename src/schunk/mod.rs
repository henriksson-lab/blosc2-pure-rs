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

mod c_api;
#[allow(dead_code)]
mod change;
mod chunk_checks;
mod commit;
mod edit;
pub mod frame;
mod lazy;
mod locks;
mod metalayers;
mod read;
mod shared;
mod sparse_ids;
mod storage;
#[cfg(test)]
mod test_util;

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

pub use self::c_api::*;
pub use self::change::ChunkBytes;
use self::change::*;
use self::chunk_checks::*;
use self::commit::*;
use self::lazy::*;
pub use self::lazy::{LazyChunkRef, LazySchunk, SchunkLazyChunkAccessor};
use self::locks::*;
pub use self::metalayers::Metalayer;
use self::metalayers::*;
pub use self::read::CompressedChunkView;
use self::read::*;
use self::shared::*;
use self::sparse_ids::*;
pub(crate) use self::storage::FrameStorage;
use self::storage::*;

/// Memory that opening a frame may spend on data that is not backed by bytes of
/// its own in the file: special chunks, chunks sharing one offset and expanded
/// VL-metalayers. It always admits one VL-metalayer of the maximum size.
const MAX_OPEN_EXPANSION: usize = i32::MAX as usize;

/// Lower bound for the memory needed per chunk on top of its compressed bytes.
const CHUNK_EXPANSION_COST: usize = 64;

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

impl Clone for Schunk {
    fn clone(&self) -> Self {
        if self.needs_active_metadata_snapshot() {
            self.active_metadata_snapshot()
        } else {
            self.detached_with_chunks(self.chunks.clone())
        }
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

/// Lock a value that is only replaced by plain assignments, so it is consistent
/// even if a panic poisoned the mutex.
fn lock_recovering<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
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
}
