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
mod change;
mod chunk_checks;
mod commit;
mod contents;
mod edit;
mod follow;
pub mod frame;
#[doc(hidden)]
pub mod frame_file;
mod frame_lock;
mod index_file;
mod lazy;
mod locks;
mod metalayers;
mod new_schunk;
mod on_disk;
mod read;
pub(crate) mod read_ahead;
mod shared;
mod storage;
#[cfg(test)]
mod test_util;
mod updates;

use crate::codecs;
use crate::compress::{self, CParams, ChunkBlocks, DParams, MaskOf, StoredChunk};
use crate::constants::*;
use crate::error::Error;
use crate::header::ChunkHeader;
use crate::utils::normalized_path;
use rayon::prelude::*;
use std::borrow::Cow;
use std::io::{BufWriter, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::{
    Arc, Condvar, Mutex, MutexGuard, OnceLock, RwLock, RwLockReadGuard, RwLockWriteGuard, Weak,
};
use std::time::{Duration, Instant};

pub use self::c_api::*;
pub use self::change::ChunkBytes;
use self::change::*;
use self::chunk_checks::*;
use self::commit::*;
use self::contents::*;
pub(crate) use self::follow::exclusive_lock;
pub use self::follow::LockableSchunk;
pub use self::frame_file::Compacted;
pub(crate) use self::frame_lock::sidecar_path;
use self::frame_lock::wait_for_frame;
pub use self::frame_lock::{FrameLock, FrameLockGuard, StdioParams};
use self::index_file::*;
use self::lazy::*;
pub use self::lazy::{LazyChunkRef, LazySchunk, SchunkLazyChunkAccessor};
use self::locks::*;
pub use self::metalayers::Metalayer;
use self::metalayers::*;
pub use self::new_schunk::Storage;
pub(crate) use self::new_schunk::*;
pub use self::on_disk::*;
use self::read::*;
pub(crate) use self::read::{ChunkReader, ChunkSnapshot, ChunkWriter};
pub use self::read_ahead::{
    blosc2_set_prefetch, BLOSC2_PREFETCH_MAX_AHEAD_DEFAULT, BLOSC2_PREFETCH_MAX_NTHREADS,
    BLOSC2_PREFETCH_MIN_PIECE_SIZE, BLOSC2_PREFETCH_PIECE_SIZE_DEFAULT,
};
use self::read_ahead::{read_in_order, OneByOne, Reads, Weight};
pub(crate) use self::shared::Present;
use self::shared::*;
pub(crate) use self::storage::FrameStorage;
use self::storage::*;
use self::updates::*;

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
///
/// If another program changes the same file all the time, opening and reading it can fail often
/// with [`Error::Changed`](crate::Error::Changed). Turn on locking in both programs then, see
/// [`FrameLock`], for example with `BLOSC_LOCKING=1`.
pub struct Schunk {
    /// Compression parameters used when adding or replacing chunks.
    pub cparams: CParams,
    /// Decompression parameters used when reading chunks.
    pub dparams: DParams,
    /// Uncompressed size of each chunk's data, or 0 if it varies.
    ///
    /// After deleting chunks, and with VL-blocks, this can differ from the value that
    /// the frame gives when it is opened again: a frame whose chunks could all be of
    /// one size, except for a smaller last one, may say so, and the other way round.
    /// Reading does not depend on it.
    pub chunksize: usize,
    /// Total uncompressed bytes across all chunks. This and `cbytes` only tell: the next
    /// change of a chunk replaces values that were set here.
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
    /// The compressed chunks, shared with B2ND views.
    backing: Arc<Backing>,
    /// Which changes of the shared chunks the totals include.
    seen_changes: u64,
    /// Which changes of the file by somebody else the metalayers include.
    seen_refreshes: u64,
    is_view: bool,
    /// One claim is held for several changes.
    is_changing: bool,
    storage: FrameStorage,
    variable_chunks: bool,
    attached_frame: Option<AttachedFrame>,
    /// Frame of the array that this schunk is a B2ND view of. Chunks written
    /// through the view are stored there; its metadata is left alone.
    view_parent_frame: Option<AttachedFrame>,
    /// `None` for an attached frame, see [`StoredFrame`].
    read_from: Option<Arc<ReadFrame>>,
    borrowed_frame: Option<BorrowedFrame>,
    /// See [`Self::flush`].
    flushed: Mutex<Option<FlushedFrame>>,
}

impl Clone for Schunk {
    /// The copy is independent of this schunk, but both share the chunks until they change.
    /// Those of a frame file are not read: the copy keeps that file open, and their space is
    /// not used again as long as it exists. If another process changes the file, reading them
    /// can give an error; [`Self::copy_schunk`] and [`Self::to_file`] make a real copy.
    fn clone(&self) -> Self {
        // As reading would show it. If that fails, then reading the copy will tell.
        let present = self.present();
        if let Ok(Some(now)) = present.map(|present| present.schunk) {
            return now;
        }
        let mut copy = self.with_backing(Backing::new(self.last_contents(), None));
        if self.is_current() {
            let stored = self.attached_frame.as_ref().and(self.stored_frame());
            copy.read_from = match stored {
                Some(stored) => Some(Arc::new(ReadFrame {
                    offsets: stored.offsets().to_vec(),
                    frame_len: Some(stored.frame_len()),
                })),
                None => self.read_from.clone(),
            };
            copy.borrowed_frame = self.borrowed_frame.clone();
        } else {
            let contents = copy.last_contents();
            copy.set_totals(contents.totals());
            (copy.chunksize, copy.variable_chunks) = self.current_chunksize();
        }
        (copy.seen_changes, copy.seen_refreshes) = (0, 0);
        copy
    }
}

impl Schunk {
    /// The same parameters and metadata with other chunks, and without a frame.
    fn with_backing(&self, backing: Arc<Backing>) -> Self {
        Self {
            cparams: self.cparams.clone(),
            dparams: self.dparams.clone(),
            chunksize: self.chunksize,
            nbytes: self.nbytes,
            cbytes: self.cbytes,
            metalayers: self.metalayers.clone(),
            vlmetalayers: self.vlmetalayers.clone(),
            vlmetalayer_encoded: self.vlmetalayer_encoded.clone(),
            backing,
            seen_changes: self.seen_changes,
            seen_refreshes: self.seen_refreshes,
            is_view: false,
            is_changing: false,
            storage: self.storage,
            variable_chunks: self.variable_chunks,
            attached_frame: None,
            view_parent_frame: None,
            read_from: None,
            borrowed_frame: None,
            flushed: Mutex::new(None),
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
fn charge_open_expansion(left: &mut usize, cost: usize) -> Result<(), Error> {
    *left = left
        .checked_sub(cost)
        .ok_or(Error::Frame("it expands to too much memory"))?;
    Ok(())
}

/// Take a further use of a chunk that is stored once out of the budget of a lazy
/// reader. It is read from the file every time, which may cost much more than its
/// uncompressed size suggests. Constant arrays share small chunks, and hardly count.
fn charge_shared_lazy_chunk(left: &mut usize, chunk: &LazyChunkRef) -> Result<(), Error> {
    charge_open_expansion(left, chunk.cbytes.saturating_sub(chunk.nbytes))
}

fn copy_fallible(src: &[u8]) -> Result<Vec<u8>, Error> {
    let mut copy = Vec::new();
    copy.try_reserve_exact(src.len())
        .map_err(|_| Error::OutOfMemory("Failed to allocate frame chunk"))?;
    copy.extend_from_slice(src);
    Ok(copy)
}

fn output_with_capacity(len: usize) -> Result<Vec<u8>, Error> {
    let mut out = Vec::new();
    out.try_reserve_exact(len)
        .map_err(|_| Error::OutOfMemory("Output allocation failed"))?;
    Ok(out)
}

fn resize_zeroed_fallible(buf: &mut Vec<u8>, len: usize) -> Result<(), Error> {
    if len > buf.len() {
        buf.try_reserve_exact(len - buf.len())
            .map_err(|_| Error::OutOfMemory("Failed to allocate a part of the frame"))?;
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
            chunksize: 0,
            nbytes: 0,
            cbytes: 0,
            metalayers: Vec::new(),
            vlmetalayers: Vec::new(),
            vlmetalayer_encoded: Vec::new(),
            backing: Backing::new(Arc::new(Contents::default()), None),
            seen_changes: 0,
            seen_refreshes: 0,
            is_view: false,
            is_changing: false,
            storage: FrameStorage::Contiguous,
            variable_chunks: false,
            attached_frame: None,
            view_parent_frame: None,
            read_from: None,
            borrowed_frame: None,
            flushed: Mutex::new(None),
        }
    }

    /// Number of chunks.
    pub fn nchunks(&self) -> i64 {
        self.last_contents().len() as i64
    }

    /// Whether the chunks are made of blocks of variable length.
    pub(super) fn has_vlblocks(&self) -> bool {
        self.last_contents().totals().vlblocks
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

    /// A copy in memory that does not depend on anything else, also not on the file of an
    /// attached frame.
    ///
    /// All compressed chunks of a file are read for this, so there must be enough memory for
    /// them. `cbytes` tells how much that is. Cloning a schunk leaves them in the file
    /// instead, and [`Self::save`] copies them to another one.
    pub fn copy_schunk(&self) -> Result<Self, Error> {
        let present = self.present()?;
        if let Some(now) = &present.schunk {
            return now.copy_schunk();
        }
        let contents = Arc::new(self.last_contents().in_memory()?);
        let mut copy = self.with_backing(Backing::new(Arc::clone(&contents), None));
        (copy.seen_changes, copy.seen_refreshes) = (0, 0);
        copy.set_totals(contents.totals());
        (copy.chunksize, copy.variable_chunks) =
            ChunksizeRule::Derived.chunksize_after(self.chunksize, false, contents.totals());
        Ok(copy)
    }

    /// [`Self::copy_schunk`] with other compression and decompression parameters.
    pub fn copy_schunk_with_params(
        &self,
        cparams: CParams,
        dparams: DParams,
    ) -> Result<Self, Error> {
        self.copy_with_b2nd_metadata(cparams, dparams, None, None)
    }

    /// [`Self::copy_schunk_with_params`] into a file, if there is one.
    fn copy_to(
        &self,
        cparams: CParams,
        dparams: DParams,
        file: Option<NewFile<'_>>,
    ) -> Result<Self, Error> {
        let present = self.present()?;
        let schunk = present.get(self);
        if schunk.chunksize == 0 || schunk.variable_chunks || schunk.has_vlblocks() {
            // Chunks of different sizes cannot be written one by one.
            let copy = schunk.copy_with_b2nd_metadata(cparams, dparams, None, None)?;
            return match file {
                Some(file) => file.save(copy),
                None => Ok(copy),
            };
        }
        schunk.copy_with_b2nd_metadata(cparams, dparams, None, file)
    }

    pub(crate) fn copy_with_b2nd_metadata(
        &self,
        mut cparams: CParams,
        dparams: DParams,
        b2nd: Option<Vec<u8>>,
        file: Option<NewFile<'_>>,
    ) -> Result<Self, Error> {
        let present = self.present()?;
        if let Some(now) = &present.schunk {
            return now.copy_with_b2nd_metadata(cparams, dparams, b2nd, file);
        }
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
        // C needs the size to add chunks to a copy without any.
        copied.chunksize = self.chunksize;

        let is_stored = self.has_vlblocks()
            || (schunk_cparams_raw_copy_compatible(&self.cparams, &copied.cparams)
                && self.dparams.postfilter.is_none());
        if is_stored && file.is_none() {
            let contents = Arc::new(self.last_contents().in_memory()?);
            let totals = *contents.totals();
            if totals.nchunks > 0 {
                let rule = match totals.regular_nbytes {
                    0 => ChunksizeRule::Variable,
                    size => ChunksizeRule::DerivedOr(size),
                };
                (copied.chunksize, copied.variable_chunks) =
                    rule.chunksize_after(0, false, &totals);
            }
            copied.set_totals(&totals);
            copied.backing = Backing::new(contents, None);
            return Ok(copied);
        }
        let chunks = self.chunk_snapshot()?;
        let mut reader = chunks.unmasked_reader();
        let mut copied = SchunkBuilder::new(copied, file)?;
        let mut writer = copied.chunk_writer();
        for idx in 0..chunks.len() {
            copied.append(match is_stored {
                true => chunks.chunk(idx)?,
                false => writer.compress(idx, &reader.read(idx)?)?.into(),
            })?;
        }
        copied.finish()
    }
}
