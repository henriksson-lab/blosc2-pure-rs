//! Reading chunks, slices and single items.

use super::*;

/// Chunks of a schunk at one point in time.
pub(crate) struct ChunkSnapshot<'a> {
    pub(super) schunk: &'a Schunk,
    pub(super) contents: Arc<Contents>,
    pub(super) _guard: Option<FrameLockGuard>,
}

/// Where a byte slice is in a [`ChunkSnapshot`].
pub(super) struct LocatedSlice {
    start: usize,
    pub(super) end: usize,
    /// The chunks that hold its bytes.
    pub(super) chunks: std::ops::Range<usize>,
    /// Position of the first of them.
    pub(super) first_start: usize,
}

impl ChunkSnapshot<'_> {
    pub(crate) fn len(&self) -> usize {
        self.contents.len()
    }

    /// Compressed bytes of a chunk, which may be read from a file for this.
    pub(crate) fn chunk(&self, idx: usize) -> Result<ChunkBytes, Error> {
        self.contents.chunk(idx)
    }

    /// Uncompressed size of a chunk.
    pub(crate) fn chunk_nbytes(&self, idx: usize) -> Result<usize, Error> {
        self.contents.chunk_nbytes(idx)
    }

    /// Uncompressed size of all chunks but the last one, which is not larger, if there
    /// is such a size.
    fn regular_nbytes(&self) -> Option<usize> {
        Some(self.contents.totals().regular_nbytes).filter(|&size| size > 0)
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

    /// Find a byte slice. If the chunks have different sizes, the first time takes one pass
    /// over the chunk headers.
    pub(super) fn locate_slice(&self, start: usize, len: usize) -> Result<LocatedSlice, Error> {
        let end = start
            .checked_add(len)
            .ok_or(Error::OutOfRange("Slice range overflow"))?;
        let nbytes = self.contents.totals().nbytes;
        let is_inside = i64::try_from(end).is_ok_and(|end| end <= nbytes);
        // C can leave a wrong total in a frame with chunks of different sizes.
        if !is_inside && (self.regular_nbytes().is_some() || start == end) {
            return Err(Error::OutOfRange("Slice range out of bounds"));
        }
        if let Some(size) = self.regular_nbytes().filter(|_| start < end) {
            let chunks = start / size..end.div_ceil(size);
            return Ok(LocatedSlice {
                start,
                end,
                first_start: chunks.start * size,
                chunks,
            });
        }
        let ends = self.contents.ends()?;
        let before = |pos: usize| ends.partition_point(|&end| end <= pos as u64);
        let start_of = |idx: usize| idx.checked_sub(1).map_or(0, |last| ends[last] as usize);
        if end > start_of(ends.len()) {
            return Err(Error::OutOfRange("Slice range out of bounds"));
        }
        let chunks = match end.checked_sub(1).filter(|_| start < end) {
            Some(last) => before(start)..before(last) + 1,
            None => {
                let idx = ends.partition_point(|&chunk_end| chunk_end < end as u64);
                let idx = if end == 0 { 0 } else { idx + 1 };
                idx..idx
            }
        };
        Ok(LocatedSlice {
            start,
            end,
            first_start: start_of(chunks.start),
            chunks,
        })
    }

    /// Decompress the chunks of a slice found by [`Self::locate_slice`].
    pub(super) fn read_slice(&self, slice: &LocatedSlice) -> Result<Vec<u8>, Error> {
        let &LocatedSlice { start, end, .. } = slice;
        let len = end - start;
        if len == 0 {
            return Ok(Vec::new());
        }
        let mut out = output_with_capacity(len)?;
        let mut reader = self.reader();
        // The part of a chunk that belongs to the slice.
        let part_of = |idx: usize| -> Result<_, Error> {
            let nbytes = self.chunk_nbytes(idx)?;
            let chunk_start = match self.regular_nbytes() {
                Some(size) => idx * size,
                None => idx.checked_sub(1).map_or(Ok(0), |last| {
                    let ends = self.contents.ends()?;
                    Ok::<_, Error>(ends[last] as usize)
                })?,
            };
            let local_end = end.min(chunk_start + nbytes) - chunk_start;
            Ok((start.saturating_sub(chunk_start)..local_end, nbytes))
        };
        let first = slice.chunks.start;
        let fetcher = reader.fetcher();
        fetcher.in_order(
            slice.chunks.len(),
            |nth, reads| {
                let (range, nbytes) = part_of(first + nth)?;
                let mask_of = |chunk: &[u8]| blocks_outside(chunk, range.clone());
                let is_part = range.len() < nbytes;
                let mask_of: Option<&MaskOf<'_>> = is_part.then_some(&mask_of);
                let chunk = fetcher.fetch(first + nth, mask_of, reads)?;
                Ok((chunk, (range.clone(), nbytes)))
            },
            |nth, (chunk, (range, nbytes))| {
                let mask_of = |chunk: &[u8]| blocks_outside(chunk, range.clone());
                let data = reader.decode(first + nth, &chunk, Some(&mask_of))?;
                if data.len() != nbytes {
                    return Err(Error::Chunk("Chunk uncompressed size mismatch"));
                }
                out.extend_from_slice(data.get(range.clone())?);
                Ok(())
            },
        )?;
        if out.len() != len {
            return Err(Error::OutOfRange("Slice range out of bounds"));
        }
        Ok(out)
    }

    /// Find the chunks that hold `items`. With `size`, all of them must have that size.
    pub(super) fn locate_items(
        &self,
        items: &SparseItems,
        size: Option<usize>,
    ) -> Result<Vec<SparseChunk>, Error> {
        let nbytes = |idx| self.chunk_nbytes(idx);
        if let Some(size) = size.filter(|&size| size > 0) {
            let chunks = items.chunks_of_size(size);
            for chunk in &chunks {
                if nbytes(chunk.idx)? != size {
                    return Err(Error::Chunk("Chunk uncompressed size mismatch"));
                }
            }
            return Ok(chunks);
        }
        if let Some(size) = self.regular_nbytes() {
            let mut chunks = items.chunks_of_size(size);
            // They are in order, and only the last chunk can be smaller.
            if let Some(last) = chunks.last_mut() {
                if last.idx >= self.len() {
                    return Err(INVALID_COORDINATE);
                }
                last.nbytes = nbytes(last.idx)?;
            }
            return Ok(chunks);
        }
        let mut start = 0;
        let sizes = self.contents.ends()?.iter().map(|&end| {
            let nbytes = end - std::mem::replace(&mut start, end);
            Ok(nbytes as usize)
        });
        items.chunks_of_sizes(sizes)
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

impl<'a> ChunkReader<'a> {
    /// Get a chunk, and the parameters ready for it.
    fn take(&mut self, idx: usize) -> Result<ChunkBytes, Error> {
        let chunk = self.chunks.chunk(idx)?;
        self.prepare(idx, &chunk);
        Ok(chunk)
    }

    fn prepare(&mut self, idx: usize, chunk: &[u8]) {
        self.dparams.nchunk = idx as i64;
        self.dparams.typesize = self.chunks.schunk.cparams.typesize;
        compress::use_typesize_of_chunk(&mut self.dparams, chunk);
    }

    pub(crate) fn read(&mut self, idx: usize) -> Result<Vec<u8>, Error> {
        let chunk = self.take(idx)?;
        Ok(compress::decompress_chunk_with_dparams(
            &chunk,
            &self.dparams,
        )?)
    }

    /// Like [`Self::read`] if the caller has the chunk already.
    pub(super) fn decompress(&mut self, idx: usize, chunk: &ChunkBytes) -> Result<Vec<u8>, Error> {
        self.prepare(idx, chunk);
        Ok(compress::decompress_chunk_with_dparams(
            chunk,
            &self.dparams,
        )?)
    }

    fn read_into(&mut self, idx: usize, dest: &mut [u8]) -> Result<usize, Error> {
        let chunk = self.take(idx)?;
        Ok(compress::decompress_chunk_into_with_dparams(
            &chunk,
            dest,
            &self.dparams,
        )?)
    }

    /// What reads chunks for this from files.
    pub(crate) fn fetcher(&self) -> Fetcher<'a> {
        let DParams {
            postfilter,
            block_maskout,
            ..
        } = &self.dparams;
        Fetcher {
            contents: &self.chunks.contents,
            // A postfilter sees where the blocks of the whole chunk are. For a user who sets
            // a mask, masked blocks are zeros.
            needs_all: postfilter.is_some() || block_maskout.is_some(),
        }
    }

    /// Decompress a chunk from [`Self::fetcher`], except for the blocks that `mask_of` sets.
    /// It must be the same mask, or none before.
    pub(crate) fn decode(
        &mut self,
        idx: usize,
        chunk: &StoredChunk<ChunkBytes>,
        mask_of: Option<&MaskOf<'_>>,
    ) -> Result<ChunkBlocks, Error> {
        let chunk = match chunk {
            StoredChunk::Part(part) => {
                self.prepare(idx, part.head());
                return Ok(part.decompress(&self.dparams)?);
            }
            StoredChunk::Whole(chunk) => chunk,
        };
        if self.dparams.block_maskout.is_some() {
            return self.decompress(idx, chunk).map(ChunkBlocks::from);
        }
        self.prepare(idx, chunk);
        self.dparams.block_maskout = mask_of.and_then(|mask_of| mask_of(chunk));
        let result = compress::decompress_unmasked_blocks(chunk, &self.dparams);
        self.dparams.block_maskout = None;
        Ok(result?)
    }

    /// [`Self::decode`] with a mask of full blocks. All blocks are decompressed if the chunk
    /// is divided in another way, since frames can hold such chunks.
    pub(crate) fn decode_blocks(
        &mut self,
        idx: usize,
        chunk: &StoredChunk<ChunkBytes>,
        maskout: Option<&Vec<bool>>,
    ) -> Result<ChunkBlocks, Error> {
        self.decode(idx, chunk, Some(&|chunk| usable_maskout(chunk, maskout)))
    }

    /// The same, or `None` if the chunk says that it is `nbytes` zeros.
    pub(crate) fn decode_unless_zero(
        &mut self,
        idx: usize,
        chunk: &StoredChunk<ChunkBytes>,
        maskout: Option<&Vec<bool>>,
        nbytes: usize,
    ) -> Result<Option<ChunkBlocks>, Error> {
        if let StoredChunk::Whole(chunk) = chunk {
            if self.dparams.postfilter.is_none() && is_zero(chunk, nbytes) {
                return Ok(None);
            }
        }
        self.decode_blocks(idx, chunk, maskout).map(Some)
    }

    /// Give each block of a chunk of `sizes` (all bytes and one block) that `maskout` does not
    /// set to `use_block`, see [`compress::decompress_each_block`]. If this returns false, use
    /// [`Self::decode_blocks`].
    pub(crate) fn decode_each_block(
        &mut self,
        idx: usize,
        chunk: &StoredChunk<ChunkBytes>,
        maskout: Option<&Vec<bool>>,
        sizes: (usize, usize),
        use_block: impl Fn(usize, &[u8]) -> Result<(), Error> + Sync,
    ) -> Result<bool, Error> {
        match chunk {
            StoredChunk::Part(part) => {
                self.prepare(idx, part.head());
                part.decompress_each_block(sizes, &self.dparams, use_block)
            }
            StoredChunk::Whole(chunk) => {
                self.prepare(idx, chunk);
                let maskout = maskout.map(Vec::as_slice);
                compress::decompress_each_block(chunk, sizes, maskout, &self.dparams, use_block)
            }
        }
    }

    /// [`Fetcher::fetch_blocks`] and [`Self::decode_blocks`] in one.
    pub(crate) fn read_blocks(
        &mut self,
        idx: usize,
        maskout: Option<Vec<bool>>,
    ) -> Result<ChunkBlocks, Error> {
        let maskout = maskout.as_ref();
        let chunk = self.fetcher().fetch_blocks(idx, maskout, &OneByOne)?;
        self.decode_blocks(idx, &chunk, maskout)
    }

    /// The items of a chunk that was fetched with their mask.
    fn decode_items(
        &mut self,
        items: &SparseItems,
        place: &SparseChunk,
        chunk: &StoredChunk<ChunkBytes>,
    ) -> Result<Vec<u8>, Error> {
        let mask_of = |bytes: &[u8]| items.maskout(place, bytes);
        items.copy(place, &self.decode(place.idx, chunk, Some(&mask_of))?)
    }
}

/// Reads compressed chunks for a [`ChunkReader`], also in other threads.
#[derive(Clone, Copy)]
pub(crate) struct Fetcher<'a> {
    contents: &'a Contents,
    /// Whether no blocks can be left out.
    needs_all: bool,
}

impl Fetcher<'_> {
    /// Get a chunk. Blocks that `mask_of` sets may be missing.
    pub(super) fn fetch(
        &self,
        idx: usize,
        mask_of: Option<&MaskOf<'_>>,
        reads: &dyn Reads,
    ) -> Result<StoredChunk<ChunkBytes>, Error> {
        let mask_of = mask_of.filter(|_| !self.needs_all);
        self.contents.chunk_blocks(idx, mask_of, reads)
    }

    /// The same with a mask for full blocks.
    pub(crate) fn fetch_blocks(
        &self,
        idx: usize,
        maskout: Option<&Vec<bool>>,
        reads: &dyn Reads,
    ) -> Result<StoredChunk<ChunkBytes>, Error> {
        let mask_of = |chunk: &[u8]| usable_maskout(chunk, maskout);
        self.fetch(idx, maskout.is_some().then_some(&mask_of), reads)
    }

    /// Call `fetch` for the items `0..len`, maybe in other threads, and `use_item` with the
    /// results, one after the other in this one. See [`read_ahead`].
    pub(crate) fn in_order<T: Weight + Send>(
        &self,
        len: usize,
        fetch: impl Fn(usize, &dyn Reads) -> Result<T, Error> + Sync,
        mut use_item: impl FnMut(usize, T) -> Result<(), Error>,
    ) -> Result<(), Error> {
        if self.contents.is_stored() {
            return read_in_order(len, fetch, use_item);
        }
        (0..len).try_for_each(|idx| use_item(idx, fetch(idx, &OneByOne)?))
    }
}

/// Whether a chunk of `nbytes` is known to have only zeros without unpacking it.
fn is_zero(chunk: &[u8], nbytes: usize) -> bool {
    ChunkHeader::read(chunk).is_ok_and(|header| {
        header.nbytes as usize == nbytes
            && header.is_extended()
            && !header.vl_blocks()
            && matches!(
                header.special_type(),
                BLOSC2_SPECIAL_ZERO | BLOSC2_SPECIAL_UNINIT
            )
    })
}

pub(super) const INVALID_COORDINATE: Error = Error::OutOfRange("Invalid item coordinate");

/// Single items to read, in the order in which they are stored.
pub(super) struct SparseItems {
    /// First byte of each item, and its place in the output.
    pub(super) items: Vec<(usize, usize)>,
    typesize: usize,
}

/// A chunk with some of the [`SparseItems`].
pub(super) struct SparseChunk {
    pub(super) idx: usize,
    /// Position of its first byte.
    start: usize,
    nbytes: usize,
    /// Its part of [`SparseItems::items`].
    items: std::ops::Range<usize>,
}

impl SparseItems {
    pub(super) fn new(coords: &[i64], typesize: i32) -> Result<Self, Error> {
        let typesize = usize::try_from(typesize).unwrap_or(0);
        if typesize == 0 {
            return Err(Error::Invalid("Invalid typesize"));
        }
        let mut items = Vec::new();
        items
            .try_reserve_exact(coords.len())
            .map_err(|_| Error::OutOfMemory("Output allocation failed"))?;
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
    pub(super) fn chunks_of_sizes(
        &self,
        nbytes: impl Iterator<Item = Result<usize, Error>>,
    ) -> Result<Vec<SparseChunk>, Error> {
        let mut chunks = Vec::new();
        let (mut first, mut start) = (0, 0usize);
        for (idx, nbytes) in nbytes.enumerate() {
            if first == self.items.len() {
                break;
            }
            let nbytes = nbytes?;
            let chunk_end = start
                .checked_add(nbytes)
                .ok_or(Error::OutOfRange("Slice offset overflow"))?;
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
            return Err(INVALID_COORDINATE);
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
    pub(super) fn maskout(&self, chunk: &SparseChunk, compressed: &[u8]) -> Option<Vec<bool>> {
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
    pub(super) fn copy(&self, chunk: &SparseChunk, data: &ChunkBlocks) -> Result<Vec<u8>, Error> {
        if data.len() != chunk.nbytes {
            return Err(Error::Chunk("Chunk uncompressed size mismatch"));
        }
        let mut out = output_with_capacity(chunk.items.len() * self.typesize)?;
        for range in self.ranges(chunk) {
            if range.end > chunk.nbytes {
                return Err(Error::OutOfRange("Item is not in a single chunk"));
            }
            out.extend_from_slice(data.get(range)?);
        }
        Ok(out)
    }

    /// Put the items of a chunk where they belong in the output.
    pub(super) fn place(&self, chunk: &SparseChunk, copied: &[u8], out: &mut [u8]) {
        let items = &self.items[chunk.items.clone()];
        for (&(_, place), item) in items.iter().zip(copied.chunks_exact(self.typesize)) {
            out[place * self.typesize..][..self.typesize].copy_from_slice(item);
        }
    }

    /// Size of all items in bytes.
    pub(super) fn nbytes(&self) -> Result<usize, Error> {
        self.items
            .len()
            .checked_mul(self.typesize)
            .ok_or(Error::OutOfMemory("Output allocation failed"))
    }
}

/// `maskout` if `chunk` is divided into that many full blocks.
fn usable_maskout(chunk: &[u8], maskout: Option<&Vec<bool>>) -> Option<Vec<bool>> {
    let maskout = maskout?;
    let (nbytes, _, blocksize) = compress::chunk_sizes(chunk).ok()?;
    // With VL blocks, the block size in the header is their number instead.
    let is_vl = ChunkHeader::read(chunk).is_ok_and(|header| header.vl_blocks());
    let fits = !is_vl && maskout.len().checked_mul(blocksize) == Some(nbytes);
    fits.then(|| maskout.clone())
}

/// Mask for the blocks of a chunk that hold no byte of the non-empty `range`. `None` if
/// there are no such blocks, or if they had better be decoded as well.
pub(super) fn blocks_outside(chunk: &[u8], range: std::ops::Range<usize>) -> Option<Vec<bool>> {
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
    pub(super) cparams: CParams,
    /// `postfilter_user_data` for reading the chunks.
    pub(super) decode_user_data: usize,
}

impl ChunkWriter {
    /// How many threads compress a chunk.
    pub(crate) fn nthreads(&self) -> i16 {
        self.cparams.nthreads
    }

    /// Compress `data` like [`Schunk::update_buffer`] would for chunk `nchunk`.
    pub(crate) fn compress(&mut self, nchunk: usize, data: &[u8]) -> Result<Vec<u8>, Error> {
        self.cparams.nchunk = nchunk as i64;
        Ok(compress::compress_schunk_chunk(
            data,
            &self.cparams,
            self.decode_user_data,
        )?)
    }
}

impl Schunk {
    /// Decompress a chunk by index.
    /// Returns the decompressed data.
    pub fn decompress_chunk(&self, nchunk: i64) -> Result<Vec<u8>, Error> {
        if nchunk < 0 {
            return Err(Error::OutOfRange("Chunk index out of range"));
        }
        let idx = nchunk as usize;
        self.chunk_snapshot()?.reader().read(idx)
    }

    /// Read a chunk with [`ChunkSnapshot::unmasked_reader`].
    pub(super) fn decompress_unmasked(&self, idx: usize) -> Result<Vec<u8>, Error> {
        self.chunk_snapshot()?.unmasked_reader().read(idx)
    }

    /// Decompress one variable-length block from a VL-block chunk.
    pub fn decompress_vlblock(&self, nchunk: i64, nblock: usize) -> Result<Vec<u8>, Error> {
        let idx = usize::try_from(nchunk).unwrap_or(usize::MAX);
        let chunks = self.chunk_snapshot()?;
        let chunk = chunks.chunk(idx);
        let vlblocks = match &chunk {
            Ok(chunk) => ChunkHeader::read(chunk)?.vl_blocks(),
            Err(_) => self.has_vlblocks(),
        };
        if !vlblocks {
            return Err(Error::NotAllowed("Schunk does not contain VL-block chunks"));
        }
        Ok(compress::decompress_vl_block_with_dparams(
            &chunk?,
            nblock,
            &chunks.dparams(idx),
        )?)
    }

    /// Compressed bytes of a chunk. They are read from the file if that has them, or else
    /// shared and not copied. Changes that are made later do not affect them.
    pub fn chunk(&self, nchunk: i64) -> Result<ChunkBytes, Error> {
        let idx =
            usize::try_from(nchunk).map_err(|_| Error::OutOfRange("Chunk index out of range"))?;
        self.chunk_snapshot()?.chunk(idx)
    }

    /// Header of a compressed chunk.
    pub fn chunk_header(&self, nchunk: i64) -> Result<ChunkHeader, Error> {
        let idx =
            usize::try_from(nchunk).map_err(|_| Error::OutOfRange("Chunk index out of range"))?;
        self.chunk_snapshot()?.contents.chunk_header(idx)
    }

    /// Compressed bytes of all chunks as they are now, one after another. For a view that
    /// is outdated, they are those from before that.
    ///
    /// Like [`Self::chunk`], this shares the bytes of chunks in memory and does not copy
    /// them. Use [`Self::chunk_header`] if only the sizes are needed. Getting a chunk is
    /// an error if it cannot be read.
    ///
    /// If file locking is on, nobody can change the frame before the iterator is dropped.
    pub fn chunks(&self) -> impl ExactSizeIterator<Item = Result<ChunkBytes, Error>> {
        let present = self.present();
        let contents = match &present {
            Ok(present) => present.get(self).last_contents(),
            Err(_) => self.last_contents(),
        };
        (0..contents.len()).map(move |idx| match &present {
            Ok(_) => contents.chunk(idx),
            Err(err) => Err(err.clone()),
        })
    }

    /// Decompress a chunk by index into a caller-provided destination buffer.
    /// Returns the number of bytes written.
    pub fn decompress_chunk_into(&self, nchunk: i64, dest: &mut [u8]) -> Result<usize, Error> {
        if nchunk < 0 {
            return Err(Error::OutOfRange("Chunk index out of range"));
        }
        let idx = nchunk as usize;
        self.chunk_snapshot()?.reader().read_into(idx, dest)
    }

    /// Return decompressed bytes spanning the whole super-chunk.
    pub fn decompress_all(&self) -> Result<Vec<u8>, Error> {
        let chunks = self.chunk_snapshot()?;
        let nbytes = chunks.contents.totals().nbytes;
        let capacity =
            usize::try_from(nbytes).map_err(|_| Error::Invalid("Invalid schunk nbytes"))?;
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
        let fetcher = reader.fetcher();
        fetcher.in_order(
            chunks.len(),
            |idx, reads| fetcher.fetch(idx, None, reads),
            |idx, chunk| {
                out.extend(reader.decode(idx, &chunk, None)?.into_vec());
                Ok(())
            },
        )?;
        Ok(out)
    }

    /// Read a byte slice spanning one or more chunks.
    pub fn get_slice(&self, start: usize, len: usize) -> Result<Vec<u8>, Error> {
        let chunks = self.chunk_snapshot()?;
        // Only headers are read before the bounds are known to be right.
        let slice = chunks.locate_slice(start, len)?;
        chunks.read_slice(&slice)
    }

    /// Read an item slice `[start, stop)` using `self.cparams.typesize`.
    pub fn get_slice_items(&self, start: usize, stop: usize) -> Result<Vec<u8>, Error> {
        let (byte_start, byte_len) =
            item_slice_to_byte_range(start, stop, self.cparams.typesize as usize)?;
        self.get_slice(byte_start, byte_len)
    }

    /// Read single items, one after another in the order of `coords`. These count items of
    /// `self.cparams.typesize` bytes; they can be unsorted, and repeated.
    ///
    /// Only the blocks with these items are decompressed.
    pub fn get_sparse_items(&self, coords: &[i64]) -> Result<Vec<u8>, Error> {
        let items = SparseItems::new(coords, self.cparams.typesize)?;
        let chunks = self.chunk_snapshot()?;
        let located = chunks.locate_items(&items, None)?;
        let nbytes = items.nbytes()?;
        let mut out = output_with_capacity(nbytes)?;
        out.resize(nbytes, 0);
        self.read_sparse(&items, &located, &chunks.reader(), &mut out)?;
        Ok(out)
    }

    /// [`Self::get_sparse_items`] of an array, for which all chunks must have `chunk_nbytes`.
    /// The buffer comes from `out` once the chunks are known to be fine.
    pub(crate) fn sparse_items_of_array<'a>(
        &self,
        coords: &[i64],
        chunk_nbytes: usize,
        out: impl FnOnce() -> Result<&'a mut [u8], Error>,
    ) -> Result<(), Error> {
        let items = SparseItems::new(coords, self.cparams.typesize)?;
        let chunks = self.chunk_snapshot()?;
        let located = chunks.locate_items(&items, Some(chunk_nbytes))?;
        self.read_sparse(&items, &located, &chunks.unmasked_reader(), out()?)
    }

    /// Read `items` into `out`, which must have room for them.
    pub(super) fn read_sparse(
        &self,
        items: &SparseItems,
        located: &[SparseChunk],
        reader: &ChunkReader<'_>,
        out: &mut [u8],
    ) -> Result<(), Error> {
        let out = out
            .get_mut(..items.nbytes()?)
            .ok_or(Error::TooSmall("Sparse items destination too small"))?;
        let mut reader = reader.clone();
        let pool = compress::thread_pool_for_jobs(self.dparams.nthreads, located.len());
        let Some((pool, _)) = pool else {
            let fetcher = reader.fetcher();
            return fetcher.in_order(
                located.len(),
                |nth, reads| {
                    let mask_of = |bytes: &[u8]| items.maskout(&located[nth], bytes);
                    fetcher.fetch(located[nth].idx, Some(&mask_of), reads)
                },
                |nth, chunk| {
                    let place = &located[nth];
                    items.place(place, &reader.decode_items(items, place, &chunk)?, out);
                    Ok(())
                },
            );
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
                        |reader, place| {
                            let mask_of = |bytes: &[u8]| items.maskout(place, bytes);
                            let fetcher = reader.fetcher();
                            let chunk = fetcher.fetch(place.idx, Some(&mask_of), &OneByOne)?;
                            reader.decode_items(items, place, &chunk)
                        },
                    )
                    .collect::<Result<_, _>>()
            })?;
            for (chunk, copied) in located.iter().zip(&copied) {
                items.place(chunk, copied, out);
            }
        }
        Ok(())
    }

    /// Return compressed chunk offsets relative to the data section of a new frame, without
    /// free space.
    pub fn chunk_offsets(&self) -> Result<Vec<u64>, Error> {
        let present = self.present()?;
        let schunk = present.get(self);
        let contents = schunk.last_contents();
        let totals = contents.totals();
        // Frames without data have no chunks, but these do have offsets.
        let info = FrameInfo {
            nchunks: totals.nchunks,
            chunksize: i32::try_from(schunk.current_chunksize().0).unwrap_or(0),
            ..schunk.metadata().frame_info(totals)
        };
        let layout = frame::FrameParts::new(info, &contents, None).layout(false);
        layout
            .map(|layout| layout.offsets)
            .map_err(Error::io("Failed to read the chunks"))
    }

    /// C-name-style frame offsets accessor. Like in C, offsets that stand for
    /// special chunks have the top bit set, so they are negative.
    pub fn frame_get_offsets(&self) -> Result<Vec<i64>, Error> {
        let known = match (&self.attached_frame, &self.read_from) {
            (Some(_), _) => self.stored_frame().map(|stored| stored.offsets().to_vec()),
            (None, Some(read)) if self.is_current() => Some(read.offsets.clone()),
            _ => None,
        };
        let offsets = known
            .filter(|offsets| offsets.len() == self.nchunks() as usize)
            .map_or_else(|| self.chunk_offsets(), Ok)?;
        Ok(offsets.into_iter().map(|offset| offset as i64).collect())
    }

    /// Return the chunk indexes touched by the half-open byte slice `start..stop`.
    pub fn get_slice_nchunks(&self, start: usize, stop: usize) -> Result<Vec<i64>, Error> {
        if stop < start {
            return Err(Error::Invalid("Invalid slice bounds"));
        }
        let range = self.chunk_range_for_byte_slice(start, stop - start)?;
        range
            .map(|idx| i64::try_from(idx).map_err(|_| Error::OutOfRange("Chunk index too large")))
            .collect()
    }

    /// Return the chunk index range touched by a byte slice.
    pub fn chunk_range_for_byte_slice(
        &self,
        start: usize,
        len: usize,
    ) -> Result<std::ops::Range<usize>, Error> {
        let chunks = self.chunk_snapshot()?;
        let slice = chunks.locate_slice(start, len)?;
        if len > 0 {
            return Ok(slice.chunks);
        }
        let mut offset = 0usize;
        for idx in 0..chunks.len() {
            let nbytes = chunks.chunk_nbytes(idx)?;
            let next_offset = offset
                .checked_add(nbytes)
                .ok_or(Error::OutOfRange("Slice offset overflow"))?;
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
}

/// Compute `start + len` and verify the resulting byte range fits inside the
/// uncompressed super-chunk.
pub(super) fn checked_slice_end(start: usize, len: usize, nbytes: i64) -> Result<usize, Error> {
    if nbytes < 0 {
        return Err(Error::Invalid("Invalid schunk nbytes"));
    }
    let end = start
        .checked_add(len)
        .ok_or(Error::OutOfRange("Slice range overflow"))?;
    if end > nbytes as usize {
        return Err(Error::OutOfRange("Slice range out of bounds"));
    }
    Ok(end)
}

pub(super) fn item_slice_to_byte_range(
    start: usize,
    stop: usize,
    typesize: usize,
) -> Result<(usize, usize), Error> {
    if stop < start || typesize == 0 {
        return Err(Error::Invalid("Invalid item slice range"));
    }
    let byte_start = start
        .checked_mul(typesize)
        .ok_or(Error::OutOfRange("Slice range overflow"))?;
    let byte_len = stop
        .checked_sub(start)
        .and_then(|len| len.checked_mul(typesize))
        .ok_or(Error::OutOfRange("Slice range overflow"))?;
    Ok((byte_start, byte_len))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schunk::test_util::*;
    use std::sync::atomic::{AtomicU64, Ordering as AtomicOrdering};

    static PARALLEL_POSTFILTER_NCHUNK_MASK: AtomicU64 = AtomicU64::new(0);
    static LAST_CONTEXT_FORWARD_SCHUNK: AtomicU64 = AtomicU64::new(0);
    static LAST_CONTEXT_BACKWARD_SCHUNK: AtomicU64 = AtomicU64::new(0);

    fn record_parallel_postfilter_nchunk(params: &mut compress::PostfilterParams<'_>) -> i32 {
        if (0..64).contains(&params.nchunk) {
            PARALLEL_POSTFILTER_NCHUNK_MASK.fetch_or(1u64 << params.nchunk, AtomicOrdering::SeqCst);
        }
        params.output.copy_from_slice(params.input);
        0
    }

    pub(super) fn record_context_filter_schunk(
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
        schunk.update_buffer(1, &updated).unwrap();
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

        // More than there is of address space, in chunks that take next to no memory.
        let mut schunk = Schunk::new(schunk.cparams.clone(), schunk.dparams.clone());
        schunk
            .fill_special(1 << 48, BLOSC2_SPECIAL_ZERO, 1 << 30)
            .unwrap();
        assert_eq!(
            schunk.decompress_all(),
            Err(Error::OutOfMemory("Output allocation failed"))
        );
        assert_eq!(CALLS.load(AtomicOrdering::SeqCst), 0);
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
        assert_eq!(schunk.stored_chunks(), sequential.stored_chunks());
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

        let offsets = schunk.chunk_offsets().unwrap();
        assert_eq!(offsets.len(), 3);
        assert_eq!(offsets[0], 0);
        assert_eq!(offsets[1], schunk.stored_chunks()[0].len() as u64);
        assert_eq!(
            offsets[2],
            (schunk.stored_chunks()[0].len() + schunk.stored_chunks()[1].len()) as u64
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
            &Schunk::new(CParams::default(), DParams::default())
                .to_contiguous_frame()
                .unwrap(),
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
        // C lists chunk 2 as well, which does not exist.
        assert_eq!(
            blosc2_schunk_get_slice_nchunks_c(&typed, 7, 10),
            (1, Some(vec![1]))
        );
        assert_eq!(
            blosc2_get_slice_nchunks(&typed, &[4], &[5]),
            (1, Some(vec![1]))
        );
        assert_eq!(
            blosc2_get_slice_nchunks(&typed, &[7], &[10]),
            (1, Some(vec![1]))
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
        let opened =
            Schunk::from_owned_contiguous_frame(schunk.to_contiguous_frame().unwrap()).unwrap();
        let expected = (BLOSC2_ERROR_SUCCESS, Some(vec![0, special]));
        assert_eq!(blosc2_frame_get_offsets(&opened), expected);
        assert_eq!(blosc2_schunk_frame_get_offsets(&opened), expected);
    }

    #[test]
    #[cfg_attr(not(unix), ignore = "small sparse frames are written again there")]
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
        opened.update_buffer(1, b"cccc").unwrap();

        let (code, offsets) = blosc2_frame_get_offsets(&opened);
        assert_eq!(code, BLOSC2_ERROR_SUCCESS);
        // The new chunk is somewhere behind the frame that was there.
        let offsets = offsets.unwrap();
        let frame = std::fs::read(&path).unwrap();
        let on_disk = frame_offsets_from_bytes(&frame, opened.cbytes as usize);
        let on_disk: Vec<i64> = on_disk.into_iter().map(|offset| offset as i64).collect();
        assert_eq!(offsets, on_disk);
        assert_eq!(offsets[0], 0);
        assert!(offsets[1] > 2 * opened.stored_chunks()[0].len() as i64);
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
    fn chunks_can_be_read_and_kept() {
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
        schunk.append_buffer(&data[..400]).unwrap();

        let chunk = schunk.chunk(0).unwrap();
        let (nbytes, cbytes, blocksize) = chunk.sizes().unwrap();
        assert_eq!((nbytes, cbytes), (data.len(), chunk.len()));
        assert!(blocksize > 0);
        assert_eq!(schunk.chunk_header(1).unwrap().nbytes, 400);
        let all = schunk.chunks();
        assert_eq!(all.len(), 2);
        for idx in [-1, 2, i64::MAX] {
            assert_eq!(
                schunk.chunk(idx),
                Err(Error::OutOfRange("Chunk index out of range"))
            );
            assert!(schunk.chunk_header(idx).is_err());
        }

        // Nothing is copied, whoever hands them out.
        let first = schunk.chunk(0).unwrap();
        assert!(first.ptr_eq(&chunk));
        assert!(schunk.chunks().next().unwrap().unwrap().ptr_eq(&chunk));
        assert!(schunk.clone().chunk(0).unwrap().ptr_eq(&chunk));

        schunk.delete_chunk(0).unwrap();
        assert_eq!(
            all.map(|c| c.unwrap().len()).sum::<usize>(),
            cbytes + schunk.chunk(0).unwrap().len()
        );
        assert_eq!(compress::decompress_chunk(&chunk).unwrap(), data);
    }
}
