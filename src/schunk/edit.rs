//! Operations that change chunks.
//!
//! Each one describes what it does in a [`ChunkChange`]; [`Schunk::apply`] does the rest.

use super::*;

impl Schunk {
    /// Compress and append a data buffer as a new chunk.
    /// Returns the resulting number of chunks, matching the C API.
    pub fn append_buffer(&mut self, data: &[u8]) -> Result<i64, Error> {
        let _claim = self.begin_write()?;
        self.append_buffer_with(data, &mut self.chunk_writer())
    }

    /// [`Self::append_buffer`] with the [`Self::chunk_writer`] of a schunk that shares
    /// no chunks.
    pub(crate) fn append_buffer_with(
        &mut self,
        data: &[u8],
        writer: &mut ChunkWriter,
    ) -> Result<i64, Error> {
        if self.has_vlblocks() {
            return Err(Error::NotAllowed("Cannot mix regular and VL-block chunks"));
        }
        let chunk = writer.compress(self.nchunks() as usize, data)?;
        self.append_one_chunk(chunk.into())
    }

    fn append_one_chunk(&mut self, chunk: ChunkBytes) -> Result<i64, Error> {
        if self.attached_frame.is_some() {
            let totals = *self.contents()?.totals();
            let is_short = |nbytes: usize| nbytes < self.chunksize;
            if totals.nchunks > 0
                && is_short(chunk.sizes()?.0)
                && is_short(totals.last_nbytes)
                && totals.nbytes < self.chunksize as i64
            {
                return Err(Error::NotAllowed("Cannot append two short chunks to frame"));
            }
        }
        self.append_chunks(vec![chunk])
    }

    /// Append chunks that were checked before, in one change.
    pub(crate) fn append_chunks(&mut self, chunks: Vec<ChunkBytes>) -> Result<i64, Error> {
        self.apply(ChunkChange {
            chunksize: self.chunksize_after_append(&chunks)?,
            edit: ChunkEdit::insert(self.nchunks() as usize, chunks),
            ..ChunkChange::default()
        })?;
        Ok(self.nchunks())
    }

    /// Append an already-compressed chunk.
    ///
    /// The chunk is stored byte-for-byte after validating its Blosc header and
    /// regular/VL-block consistency with the existing super-chunk.
    pub fn append_chunk(&mut self, chunk: &[u8]) -> Result<i64, Error> {
        let _claim = self.begin_write()?;
        let cbytes = validate_compressed_chunk_for_schunk(self, chunk, false)?;
        self.append_one_chunk(chunk[..cbytes].to_vec().into())
    }

    /// Append an already-compressed chunk, transferring ownership of the
    /// supplied allocation after validation.
    pub fn append_compressed_chunk_owned(
        &mut self,
        chunk: impl Into<ChunkBytes>,
    ) -> Result<i64, Error> {
        let _claim = self.begin_write()?;
        let chunk = chunk.into();
        let cbytes = validate_compressed_chunk_for_schunk(self, &chunk, false)?;
        let chunk = chunk.cut(cbytes);
        self.append_one_chunk(chunk)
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
    pub fn append_buffers(&mut self, buffers: &[&[u8]]) -> Result<std::ops::Range<i64>, Error> {
        let _claim = self.begin_write()?;
        if self.has_vlblocks() {
            return Err(Error::NotAllowed("Cannot mix regular and VL-block chunks"));
        }
        let start = self.nchunks();
        if buffers.is_empty() {
            return Ok(start..start);
        }
        let mut writer = self.chunk_writer();
        let chunks: Result<Vec<_>, _> = (start as usize..)
            .zip(buffers)
            .map(|(idx, buffer)| writer.compress(idx, buffer).map(ChunkBytes::from))
            .collect();
        Ok(start..self.append_chunks(chunks?)?)
    }

    /// Compress blocks to one VL-block chunk with index `idx`.
    fn compress_vlblocks(&self, idx: usize, blocks: &[&[u8]]) -> Result<ChunkBytes, Error> {
        let cparams = self.chunk_writer().cparams;
        let cparams = CParams {
            nchunk: idx as i64,
            ..cparams
        };
        Ok(compress::compress_vl_blocks(blocks, &cparams)?.into())
    }

    /// Compress and append independent variable-length blocks as one VL-block chunk.
    /// Returns the resulting number of chunks, matching the C API.
    pub fn append_vlblocks(&mut self, blocks: &[&[u8]]) -> Result<i64, Error> {
        let _claim = self.begin_write()?;
        let len = self.nchunks();
        if len != 0 && !self.has_vlblocks() {
            return Err(Error::NotAllowed("Cannot mix regular and VL-block chunks"));
        }
        let chunk = self.compress_vlblocks(len as usize, blocks)?;
        self.append_chunks(vec![chunk])
    }

    /// Compress independent variable-length blocks and insert them as one
    /// VL-block chunk at `nchunk`.
    pub fn insert_vlblocks(&mut self, nchunk: i64, blocks: &[&[u8]]) -> Result<i64, Error> {
        let _claim = self.begin_write()?;
        if self.nchunks() != 0 && !self.has_vlblocks() {
            return Err(Error::NotAllowed("Cannot mix regular and VL-block chunks"));
        }
        let idx = self.checked_index(nchunk, self.nchunks() + 1)?;
        let chunk = self.compress_vlblocks(idx, blocks)?;
        self.insert_one_chunk(idx, chunk)
    }

    /// Compress independent variable-length blocks and replace VL-block chunk
    /// `nchunk` with the result.
    pub fn update_vlblocks(&mut self, nchunk: i64, blocks: &[&[u8]]) -> Result<i64, Error> {
        let _claim = self.begin_write()?;
        if !self.has_vlblocks() {
            return Err(Error::NotAllowed("Schunk does not contain VL-block chunks"));
        }
        let idx = self.checked_index(nchunk, self.nchunks())?;
        let chunk = self.compress_vlblocks(idx, blocks)?;
        self.replace_one_chunk(idx, chunk)
    }

    fn checked_index(&self, nchunk: i64, end: i64) -> Result<usize, Error> {
        match (0..end).contains(&nchunk) {
            true => Ok(nchunk as usize),
            false => Err(Error::OutOfRange("Chunk index out of range")),
        }
    }

    fn insert_one_chunk(&mut self, idx: usize, chunk: ChunkBytes) -> Result<i64, Error> {
        self.apply(ChunkChange {
            chunksize: self.chunksize_after_insert(idx, &chunk)?,
            edit: ChunkEdit::insert(idx, [chunk]),
            ..ChunkChange::default()
        })?;
        Ok(self.nchunks())
    }

    fn replace_one_chunk(&mut self, idx: usize, chunk: ChunkBytes) -> Result<i64, Error> {
        self.replace_checked_chunks(vec![(idx, chunk)])?;
        Ok(self.nchunks())
    }

    fn replace_checked_chunks(&mut self, updates: Vec<(usize, ChunkBytes)>) -> Result<(), Error> {
        self.apply(ChunkChange {
            chunksize: self.chunksize_after_updates(&updates)?,
            edit: ChunkEdit::replace(updates),
            ..ChunkChange::default()
        })
    }

    /// Compress and insert a data buffer before `nchunk`.
    /// Returns the resulting number of chunks, matching the C API.
    pub fn insert_buffer(&mut self, nchunk: i64, data: &[u8]) -> Result<i64, Error> {
        let _claim = self.begin_write()?;
        if self.has_vlblocks() {
            return Err(Error::NotAllowed("Cannot mix regular and VL-block chunks"));
        }
        let idx = self.checked_index(nchunk, self.nchunks() + 1)?;
        let chunk = self.chunk_writer().compress(idx, data)?;
        self.insert_one_chunk(idx, chunk.into())
    }

    /// Insert an already-compressed chunk before `nchunk`.
    ///
    /// The chunk is stored byte-for-byte after validating its Blosc header and
    /// regular/VL-block consistency with the existing super-chunk.
    pub fn insert_chunk(&mut self, nchunk: i64, chunk: &[u8]) -> Result<i64, Error> {
        let _claim = self.begin_write()?;
        let cbytes = validate_compressed_chunk_for_schunk(self, chunk, false)?;
        let idx = self.checked_index(nchunk, self.nchunks() + 1)?;
        self.insert_one_chunk(idx, chunk[..cbytes].to_vec().into())
    }

    /// Insert an already-compressed chunk before `nchunk`, transferring
    /// ownership of the supplied allocation after validation.
    pub fn insert_compressed_chunk_owned(
        &mut self,
        nchunk: i64,
        chunk: impl Into<ChunkBytes>,
    ) -> Result<i64, Error> {
        let _claim = self.begin_write()?;
        let chunk = chunk.into();
        let cbytes = validate_compressed_chunk_for_schunk(self, &chunk, false)?;
        let chunk = chunk.cut(cbytes);
        let idx = self.checked_index(nchunk, self.nchunks() + 1)?;
        self.insert_one_chunk(idx, chunk)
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
    ) -> Result<i64, Error> {
        let _claim = self.begin_write()?;
        if nitems == 0 {
            return Ok(0);
        }
        if self.nchunks() != 0 || self.nbytes != 0 || self.cbytes != 0 {
            return Err(Error::NotAllowed("Can only fill an empty schunk"));
        }
        if self.has_vlblocks() {
            return Err(Error::NotAllowed("Cannot mix regular and VL-block chunks"));
        }
        if !matches!(
            special,
            BLOSC2_SPECIAL_ZERO | BLOSC2_SPECIAL_NAN | BLOSC2_SPECIAL_UNINIT
        ) {
            return Err(Error::Chunk("Unsupported special value"));
        }
        // Items use the real typesize; only the chunk header caps it to one byte.
        let typesize = usize::try_from(self.cparams.typesize)
            .map_err(|_| Error::Invalid("Invalid typesize"))?;
        if typesize == 0 {
            return Err(Error::Invalid("Invalid typesize"));
        }
        if chunksize == 0 {
            return Err(Error::Invalid("Invalid chunksize"));
        }
        let chunkitems = chunksize / typesize;
        if chunkitems == 0 {
            return Err(Error::Invalid("Invalid chunksize"));
        }
        let total_nbytes = nitems
            .checked_mul(typesize)
            .ok_or(Error::TooLarge("Schunk nbytes overflow"))?;
        let chunk_nbytes = chunkitems
            .checked_mul(typesize)
            .ok_or(Error::TooLarge("Schunk nbytes overflow"))?;
        if chunk_nbytes > BLOSC2_MAX_BUFFERSIZE as usize {
            return Err(Error::Invalid("Invalid chunksize"));
        }
        let leftover_items = nitems % chunkitems;
        let nchunks = nitems / chunkitems + usize::from(leftover_items != 0);
        if nchunks > i32::MAX as usize {
            return Err(Error::TooLarge("Too many chunks"));
        }
        let chunks = self.special_chunks(special, None, total_nbytes, chunk_nbytes)?;
        self.apply(ChunkChange {
            edit: ChunkEdit::insert(0, chunks),
            chunksize: match self.attached_frame {
                // Like C, a frame keeps the requested size even for one short chunk.
                Some(_) => ChunksizeRule::Fixed(chunk_nbytes),
                None => ChunksizeRule::Derived,
            },
            ..ChunkChange::default()
        })?;
        Ok(self.nchunks())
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
    ) -> Result<i64, Error> {
        let _claim = self.begin_write()?;
        if self.nchunks() != 0 || self.nbytes != 0 || self.cbytes != 0 {
            return Err(Error::NotAllowed("Can only fill an empty schunk"));
        }
        if self.has_vlblocks() {
            return Err(Error::NotAllowed("Cannot mix regular and VL-block chunks"));
        }
        let typesize = usize::try_from(self.cparams.typesize)
            .map_err(|_| Error::Invalid("Invalid typesize"))?;
        if typesize == 0 || value.len() != typesize {
            return Err(Error::Invalid("Invalid repeat value size"));
        }
        let total_nbytes = nitems
            .checked_mul(typesize)
            .ok_or(Error::TooLarge("Schunk nbytes overflow"))?;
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
            return Err(Error::Invalid("Invalid chunksize"));
        }
        let chunks = self.special_chunks(
            BLOSC2_SPECIAL_VALUE,
            Some(value),
            total_nbytes,
            chunk_nbytes,
        )?;
        self.apply(ChunkChange {
            edit: ChunkEdit::insert(0, chunks),
            chunksize: ChunksizeRule::DerivedOr(chunk_nbytes),
            ..ChunkChange::default()
        })?;
        Ok(self.nchunks())
    }

    /// Special chunks for `nbytes` bytes. Those of the full size share their bytes.
    fn special_chunks(
        &self,
        special: u8,
        value: Option<&[u8]>,
        nbytes: usize,
        chunk_nbytes: usize,
    ) -> Result<Vec<ChunkBytes>, Error> {
        let chunk = |nbytes| {
            compress::special_chunk_with_cparams_no_env(special, nbytes, &self.cparams, value)
                .map(ChunkBytes::from)
        };
        if nbytes == 0 {
            return Ok(Vec::new());
        }
        let mut chunks = Vec::with_capacity(nbytes.div_ceil(chunk_nbytes));
        if nbytes >= chunk_nbytes {
            chunks.resize(nbytes / chunk_nbytes, chunk(chunk_nbytes)?);
        }
        if !nbytes.is_multiple_of(chunk_nbytes) {
            chunks.push(chunk(nbytes % chunk_nbytes)?);
        }
        Ok(chunks)
    }

    /// Delete a chunk and return the resulting number of chunks, matching the C API.
    pub fn delete_chunk(&mut self, nchunk: i64) -> Result<i64, Error> {
        let _claim = self.begin_write()?;
        self.delete_claimed_chunk(nchunk)
    }

    fn delete_claimed_chunk(&mut self, nchunk: i64) -> Result<i64, Error> {
        let idx = self.checked_index(nchunk, self.nchunks())?;
        self.apply(ChunkChange {
            edit: ChunkEdit::delete(idx),
            chunksize: ChunksizeRule::Keep,
            ..ChunkChange::default()
        })?;
        Ok(self.nchunks())
    }

    /// C-style `blosc2_schunk_delete_chunk` adapter.
    pub fn delete_chunk_c(&mut self, nchunk: i64) -> i64 {
        match self.delete_chunk(nchunk) {
            Ok(nchunks) => nchunks,
            Err(
                Error::CannotWrite(_) | Error::Changed(_) | Error::Io { .. } | Error::PartlyWritten,
            ) => i64::from(BLOSC2_ERROR_CHUNK_UPDATE),
            Err(Error::OutOfRange(_)) => i64::from(BLOSC2_ERROR_INVALID_PARAM),
            Err(_) => -1,
        }
    }

    /// Delete a chunk and return its decompressed data.
    pub fn delete_chunk_data(&mut self, nchunk: i64) -> Result<Vec<u8>, Error> {
        let _claim = self.begin_write()?;
        let idx = self.checked_index(nchunk, self.nchunks())?;
        let data = self.decompress_unmasked(idx)?;
        self.delete_claimed_chunk(nchunk)?;
        Ok(data)
    }

    /// Replace a chunk with newly compressed data.
    pub fn update_buffer(&mut self, nchunk: i64, data: &[u8]) -> Result<i64, Error> {
        let _claim = self.begin_write()?;
        if self.has_vlblocks() {
            return Err(Error::NotAllowed(
                "Cannot update a VL-block schunk with regular chunks",
            ));
        }
        let idx = self.checked_index(nchunk, self.nchunks())?;
        let chunk = self.chunk_writer().compress(idx, data)?;
        self.replace_one_chunk(idx, chunk.into())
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
        updates: Vec<(usize, ChunkBytes)>,
    ) -> Result<(), Error> {
        if self.has_vlblocks() {
            return Err(Error::NotAllowed(
                "Cannot update a VL-block schunk with regular chunks",
            ));
        }
        self.replace_checked_chunks(sorted_by_index(updates))
    }

    /// Delete the chunks `deleted`, append `appended`, insert zero chunks so that
    /// they end up at the indexes `fresh`, then store the `replaced` chunks and
    /// the b2nd metalayer. Index lists are sorted; `fresh` and `replaced` count
    /// in the new order. All of it is one change, or nothing when it fails.
    pub(crate) fn rearrange_chunks(
        &mut self,
        deleted: &[usize],
        appended: Option<Vec<u8>>,
        fresh: &[usize],
        zero_nbytes: usize,
        replaced: Vec<(usize, ChunkBytes)>,
        b2nd: &[u8],
    ) -> Result<(), Error> {
        const OUT_OF_RANGE: Error = Error::OutOfRange("Chunk index out of range");
        let old_len = self.nchunks() as usize;
        let kept_len = old_len.checked_sub(deleted.len()).ok_or(OUT_OF_RANGE)?;
        if deleted.last().is_some_and(|&idx| idx >= old_len) {
            return Err(OUT_OF_RANGE);
        }
        let layout_changed = !deleted.is_empty() || appended.is_some() || !fresh.is_empty();
        if self.has_vlblocks() && (layout_changed || !replaced.is_empty()) {
            return Err(Error::NotAllowed("Cannot mix regular and VL-block chunks"));
        }
        if self.is_view_of_attached_frame() {
            return Err(Error::NotAllowed(
                "Cannot add or remove chunks through a view of a file-backed array",
            ));
        }
        let metalayers = self.metalayers_with_b2nd(b2nd)?;

        let mut inserted: Vec<(usize, ChunkBytes)> = Vec::new();
        if !fresh.is_empty() {
            let zero =
                synthetic_special_chunk_for_params(BLOSC2_SPECIAL_ZERO, zero_nbytes, &self.cparams)
                    .map_err(|_| Error::Invalid("Invalid special zero chunk"))?;
            let zero = ChunkBytes::from(zero);
            inserted.extend(fresh.iter().map(|&idx| (idx, zero.clone())));
        }
        if let Some(chunk) = appended {
            // It follows the chunks that stay.
            let mut at = 0;
            while inserted
                .get(at)
                .is_some_and(|&(idx, _)| idx <= kept_len + at)
            {
                at += 1;
            }
            inserted.insert(at, (kept_len + at, chunk.into()));
        }
        let mut replaced_old = Vec::with_capacity(replaced.len());
        for (idx, chunk) in sorted_by_index(replaced) {
            match inserted.binary_search_by_key(&idx, |&(idx, _)| idx) {
                Ok(at) => inserted[at].1 = chunk,
                Err(before) => {
                    replaced_old.push((index_before_deletion(deleted, idx - before), chunk));
                }
            }
        }
        self.apply(ChunkChange {
            edit: ChunkEdit {
                replaced: replaced_old,
                deleted: deleted.to_vec(),
                inserted,
                order: None,
            },
            chunksize: ChunksizeRule::Derived,
            is_new_shape: self.metalayer("b2nd") != Some(b2nd),
            metadata: Some((
                metalayers,
                self.vlmetalayers.clone(),
                self.encoded_vlmetalayers(),
            )),
        })
    }

    /// Replace a chunk with an already-compressed chunk.
    ///
    /// The chunk is stored byte-for-byte after validating its Blosc header and
    /// regular/VL-block consistency with the existing super-chunk.
    pub fn replace_compressed_chunk(&mut self, nchunk: i64, chunk: &[u8]) -> Result<i64, Error> {
        let _claim = self.begin_write()?;
        let (idx, cbytes) = self.check_replacement(nchunk, chunk)?;
        self.replace_one_chunk(idx, chunk[..cbytes].to_vec().into())
    }

    /// Index and compressed size of a chunk that replaces another one.
    fn check_replacement(&self, nchunk: i64, chunk: &[u8]) -> Result<(usize, usize), Error> {
        validate_compressed_chunk_bytes(chunk)?;
        let idx = self.checked_index(nchunk, self.nchunks())?;
        Ok((
            idx,
            validate_compressed_chunk_for_schunk(self, chunk, true)?,
        ))
    }

    /// Replace a chunk with an already-compressed chunk, transferring ownership
    /// of the supplied allocation after validation.
    pub fn replace_compressed_chunk_owned(
        &mut self,
        nchunk: i64,
        chunk: impl Into<ChunkBytes>,
    ) -> Result<i64, Error> {
        let _claim = self.begin_write()?;
        let chunk = chunk.into();
        let (idx, cbytes) = self.check_replacement(nchunk, &chunk)?;
        self.replace_one_chunk(idx, chunk.cut(cbytes))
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

    /// Overwrite a byte slice spanning one or more chunks.
    ///
    /// The replacement length defines the slice length; chunk boundaries and
    /// uncompressed chunk sizes are preserved.
    ///
    /// This is one change: if it fails, everything is as before. Only in a file, a change of
    /// more than 48 MB of compressed chunks is done in parts, so that they need not all be
    /// in memory. If it fails after the first part, some chunks have the new bytes and
    /// others the old ones, and the error says so.
    pub fn set_slice(&mut self, start: usize, data: &[u8]) -> Result<(), Error> {
        let _claim = self.begin_write()?;
        let mut done = self.set_first_bytes(start, data)?;
        while done < data.len() {
            // The sizes of the chunks stay as they are.
            let next = self.set_first_bytes(start + done, &data[done..]);
            done += next.map_err(|_| Error::PartlyWritten)?;
        }
        Ok(())
    }

    /// Overwrite the bytes from `start` on with as many of `data` as one change can have,
    /// and return how many that are.
    fn set_first_bytes(&mut self, start: usize, data: &[u8]) -> Result<usize, Error> {
        let chunks = self.chunk_snapshot()?;
        let slice = chunks.locate_slice(start, data.len())?;
        let end = slice.end;
        if data.is_empty() {
            return Ok(0);
        }
        if self.has_vlblocks() {
            return Err(Error::NotAllowed(
                "Cannot set byte slices on VL-block chunks",
            ));
        }

        let mut reader = chunks.unmasked_reader();
        let mut writer = self.chunk_writer();
        let mut replacements: Vec<(usize, ChunkBytes)> = Vec::new();
        let mut nbytes = 0;
        let mut replacement_pos = 0usize;
        let mut chunk_start = slice.first_start;

        for idx in slice.chunks {
            let chunk_nbytes = chunks.chunk_nbytes(idx)?;
            let chunk_end = chunk_start
                .checked_add(chunk_nbytes)
                .ok_or(Error::OutOfRange("Slice offset overflow"))?;
            if chunk_end > start && chunk_start < end {
                let local_start = start.saturating_sub(chunk_start);
                let local_end = end.min(chunk_end) - chunk_start;
                let copy_len = local_end - local_start;
                let replacement = &data[replacement_pos..replacement_pos + copy_len];
                replacement_pos += copy_len;

                writer.cparams.nchunk = idx as i64;
                let chunk = chunks.chunk(idx)?;
                if let Some(chunk) = compress::replace_aligned_blocks_with_user_data(
                    &chunk,
                    local_start,
                    replacement,
                    &writer.cparams,
                    writer.decode_user_data,
                )? {
                    replacements.push((idx, ChunkBytes::from(chunk)));
                } else {
                    let mut chunk_data = reader.decompress(idx, &chunk)?;
                    chunk_data[local_start..local_end].copy_from_slice(replacement);
                    replacements.push((idx, writer.compress(idx, &chunk_data)?.into()));
                }
                nbytes += replacements.last().map_or(0, |(_, chunk)| chunk.len());
            }
            if chunk_end >= end || nbytes >= self.part_bytes() {
                break;
            }
            chunk_start = chunk_end;
        }

        if replacement_pos != data.len() && nbytes < self.part_bytes() {
            return Err(Error::OutOfRange("Slice range out of bounds"));
        }

        // Else the table of the chunks would be copied.
        drop(chunks);
        self.apply(ChunkChange {
            edit: ChunkEdit::replace(replacements),
            ..ChunkChange::default()
        })?;
        Ok(replacement_pos)
    }

    /// Overwrite an item slice `[start, stop)` using `self.cparams.typesize`.
    pub fn set_slice_items(&mut self, start: usize, stop: usize, data: &[u8]) -> Result<(), Error> {
        let (byte_start, byte_len) =
            item_slice_to_byte_range(start, stop, self.cparams.typesize as usize)?;
        if data.len() != byte_len {
            return Err(Error::Invalid("Slice data size does not match item range"));
        }
        self.set_slice(byte_start, data)
    }

    /// Reorder chunks according to a permutation of current indices.
    pub fn reorder_chunks(&mut self, order: &[i64]) -> Result<(), Error> {
        if self.is_view_of_attached_frame() {
            return Err(Error::NotAllowed(
                "Cannot reorder chunks through a view of a file-backed array",
            ));
        }
        let _claim = self.begin_write()?;
        let order: Result<Vec<_>, _> = order.iter().map(|&idx| usize::try_from(idx)).collect();
        let order = order.map_err(|_| Error::Invalid("Invalid chunk permutation"))?;
        self.apply(ChunkChange {
            edit: ChunkEdit::reorder(order),
            ..ChunkChange::default()
        })
    }

    /// C-style `blosc2_schunk_reorder_offsets` adapter.
    pub fn reorder_offsets_c(&mut self, order: &[i64]) -> i32 {
        self.reorder_chunks(order)
            .map(|()| BLOSC2_ERROR_SUCCESS)
            .unwrap_or_else(|err| match err {
                Error::Invalid(_) => BLOSC2_ERROR_DATA,
                err => schunk_error_code(err),
            })
    }
}

/// As a [`ChunkEdit`] has them.
fn sorted_by_index(mut chunks: Vec<(usize, ChunkBytes)>) -> Vec<(usize, ChunkBytes)> {
    chunks.sort_by_key(|&(idx, _)| idx);
    chunks
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schunk::test_util::*;
    use std::sync::atomic::Ordering as AtomicOrdering;

    pub(super) fn xor_record_prefilter_nchunk(params: &mut compress::PrefilterParams<'_>) -> i32 {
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
        let first = source.chunk(0).unwrap().to_vec();
        let second = source.chunk(1).unwrap().to_vec();
        let third = source.chunk(2).unwrap().to_vec();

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
        assert_eq!(schunk.chunk(0).unwrap(), first.as_slice());
        assert_eq!(schunk.chunk(1).unwrap(), second.as_slice());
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
        assert_eq!(
            schunk.append_chunk(bad),
            Err(Error::Chunk("Chunk truncated"))
        );
        assert!(blosc2_schunk_append_chunk(&mut schunk, bad, true) < 0);

        let mut vl = Schunk::new(cparams, DParams::default());
        vl.append_vlblocks(&[b"one".as_slice()]).unwrap();
        assert_eq!(
            schunk.append_chunk(&vl.chunk(0).unwrap()),
            Err(Error::NotAllowed("Cannot mix regular and VL-block chunks"))
        );
        assert_eq!(
            blosc2_schunk_append_chunk(&mut schunk, &vl.chunk(0).unwrap(), true),
            i64::from(BLOSC2_ERROR_CHUNK_APPEND)
        );
        assert_eq!(
            blosc2_schunk_insert_chunk(&mut schunk, 0, &vl.chunk(0).unwrap(), true),
            i64::from(BLOSC2_ERROR_CHUNK_INSERT)
        );
        assert_eq!(blosc2_schunk_append_chunk(&mut schunk, &first, true), 2);
        assert_eq!(
            blosc2_schunk_update_chunk(&mut schunk, 0, &vl.chunk(0).unwrap(), true),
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
        assert_eq!(chunk_rc, wrapped.chunk(1).unwrap().len() as i32);
        assert!(!needs_free);
        assert_eq!(chunk.unwrap(), wrapped.chunk(1).unwrap());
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

        schunk.update_buffer(1, b"BBBB").unwrap();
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

        let copied = schunk.copy_schunk().unwrap();
        schunk.update_buffer(0, b"1111").unwrap();
        assert_eq!(copied.decompress_all().unwrap(), b"BBxyzzcc");
        assert_eq!(schunk.decompress_all().unwrap(), b"1111zzcc");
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
        assert_eq!(raw_copied.chunk(0).unwrap(), zstd_first.as_slice());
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
        let copied_header = copied.chunk_header(0).unwrap();
        assert_eq!(copied_header.compcode(), BLOSC_BLOSCLZ);
        assert_eq!(copied_header.blocksize, 32);

        let mut changed = copied.clone();
        changed.update_buffer(0, &[7u8; 64]).unwrap();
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
        let original_chunk = schunk.chunk(0).unwrap().to_vec();

        let dst_cparams = CParams {
            blocksize: 0,
            ..src_cparams
        };
        let copied = schunk
            .copy_schunk_with_params(dst_cparams, DParams::default())
            .unwrap();

        assert_eq!(copied.get_cparams().blocksize, 32);
        assert_eq!(copied.chunk(0).unwrap(), original_chunk);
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
        let original_chunk = schunk.chunk(0).unwrap().to_vec();

        let dst_cparams = CParams {
            prefilter: Some(record_prefilter_nchunk),
            ..src_cparams
        };
        LAST_PREFILTER_NCHUNK.store(-99, AtomicOrdering::SeqCst);
        let copied = schunk
            .copy_schunk_with_params(dst_cparams, DParams::default())
            .unwrap();

        assert_eq!(copied.chunk(0).unwrap(), original_chunk);
        assert_eq!(LAST_PREFILTER_NCHUNK.load(AtomicOrdering::SeqCst), -99);
        assert_eq!(
            copied.decompress_all().unwrap(),
            schunk.decompress_all().unwrap()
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
        assert!(copied.chunk_header(0).unwrap().vl_blocks());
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

        let header = ChunkHeader::read(&schunk.stored_chunks()[0]).unwrap();
        let block2_bstart_pos = header.header_len() + 2 * 4;
        let block2_start = i32::from_le_bytes(
            schunk.stored_chunks()[0][block2_bstart_pos..block2_bstart_pos + 4]
                .try_into()
                .unwrap(),
        ) as usize;
        schunk.damage_chunk(0, |bytes| {
            bytes[block2_start..block2_start + 4].copy_from_slice(&i32::MAX.to_le_bytes());
        });
        assert!(schunk.decompress_all().is_err());

        let replacement = vec![0xa5u8; 128];
        schunk.set_slice(0, &replacement).unwrap();
        assert_eq!(
            compress::get_items(&schunk.stored_chunks()[0], 0, 128 / 4).unwrap(),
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

        let header = ChunkHeader::read(&schunk.stored_chunks()[0]).unwrap();
        let block2_bstart_pos = header.header_len() + 2 * 4;
        let block2_start = i32::from_le_bytes(
            schunk.stored_chunks()[0][block2_bstart_pos..block2_bstart_pos + 4]
                .try_into()
                .unwrap(),
        ) as usize;
        schunk.damage_chunk(0, |bytes| {
            bytes[block2_start..block2_start + 4].copy_from_slice(&i32::MAX.to_le_bytes());
        });
        assert!(schunk.decompress_all().is_err());

        let replacement = vec![0x3cu8; 32];
        schunk.set_slice(16, &replacement).unwrap();
        assert_eq!(
            compress::get_items(&schunk.stored_chunks()[0], 4, 8).unwrap(),
            replacement
        );
        assert!(schunk.decompress_all().is_err());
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
            Some(Error::Invalid("Invalid chunksize"))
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
            Some(Error::TooLarge("Too many chunks"))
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
            Schunk::from_contiguous_frame(&nans.to_contiguous_frame().unwrap())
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
        let chunk = uninit.chunk(0).unwrap();
        let mut dest = vec![0xAA; 4];
        assert_eq!(compress::decompress_into(&chunk, &mut dest).unwrap(), 4);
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
            Err(Error::Chunk("NaN special only valid for 4 or 8 byte types"))
        );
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

        let frame = schunk.to_contiguous_frame().unwrap();
        assert_eq!(i32::from_be_bytes(frame[58..62].try_into().unwrap()), 4);
        let restored = Schunk::from_contiguous_frame(&frame).unwrap();
        assert_eq!(restored.chunksize, 4);
        assert_eq!(restored.decompress_all().unwrap(), b"bb");

        schunk.delete_chunk(0).unwrap();
        assert_eq!(schunk.chunksize, 4);
        assert!(!schunk.variable_chunks);
        assert_eq!(
            i32::from_be_bytes(
                schunk.to_contiguous_frame().unwrap()[58..62]
                    .try_into()
                    .unwrap()
            ),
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
            i32::from_be_bytes(
                variable.to_contiguous_frame().unwrap()[58..62]
                    .try_into()
                    .unwrap()
            ),
            0
        );
    }

    #[test]
    fn test_edited_totals_do_not_count() {
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 4,
            splitmode: BLOSC_FORWARD_COMPAT_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let mut schunk = Schunk::new(cparams, DParams::default());
        // The fields are public, but the schunk knows better.
        for value in [i64::MAX, -1, 0] {
            (schunk.nbytes, schunk.cbytes) = (value, value);
            schunk.append_buffer(&[1, 2, 3, 4]).unwrap();
            assert_eq!(schunk.nbytes, 4 * schunk.nchunks());
            let cbytes: usize = schunk.stored_chunks().iter().map(|c| c.len()).sum();
            assert_eq!(schunk.cbytes, cbytes as i64);
        }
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
            Err(Error::OutOfRange("Chunk index out of range"))
        );

        let mut regular = Schunk::new(CParams::default(), DParams::default());
        regular.append_buffer(b"regular").unwrap();
        assert_eq!(
            regular.insert_vlblocks(0, &[b"vl".as_slice()]),
            Err(Error::NotAllowed("Cannot mix regular and VL-block chunks"))
        );
        assert_eq!(
            regular.update_vlblocks(0, &[b"vl".as_slice()]),
            Err(Error::NotAllowed("Schunk does not contain VL-block chunks"))
        );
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
        assert_eq!(schunk.chunk(0).unwrap(), chunk.as_slice());
        assert_eq!(schunk.decompress_chunk(0).unwrap(), b"stored-prefix");

        assert_eq!(schunk.insert_chunk(0, &chunk_with_tail), Ok(2));
        assert_eq!(schunk.chunk(0).unwrap(), chunk.as_slice());
        assert_eq!(schunk.decompress_chunk(0).unwrap(), b"stored-prefix");

        let replacement = compress::compress_chunk(b"replacement", &CParams::default()).unwrap();
        let mut replacement_with_tail = replacement.clone();
        replacement_with_tail.extend_from_slice(b"ignored replacement tail");
        assert_eq!(
            schunk.replace_compressed_chunk(1, &replacement_with_tail),
            Ok(2)
        );
        assert_eq!(schunk.chunk(1).unwrap(), replacement.as_slice());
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
    fn test_sparse_repeat_value_update_leaves_sibling_chunks_alone() {
        let dir = tempfile::tempdir().unwrap();
        for updated in 0..4 {
            let path = dir.path().join(format!("shared-ids-{updated}"));
            let mut schunk = schunk_with_typesize(4);
            schunk.fill_repeatval(4000, &[1, 2, 3, 4], 4000).unwrap();
            schunk.write_sparse_frame_dir(&path).unwrap();

            let mut expected = vec![[1u8, 2, 3, 4].repeat(1000); 4];
            let mut opened = Schunk::open(path.to_str().unwrap()).unwrap();
            opened.update_buffer(updated, &mixed_data(4000)).unwrap();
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
        for chunk in &schunk.stored_chunks() {
            stream.append_compressed_chunk(chunk).unwrap();
        }
        let streamed = dir.path().join("tail-stream.b2frame");
        std::fs::write(&streamed, stream.finish().unwrap().into_inner()).unwrap();
        assert_eq!(chunks_on_disk(&streamed), expected);

        // Frames that already carry such a tail as a special offset can be opened.
        let mut old = schunk_with_typesize(1);
        old.append_buffer(&mixed_data(4000)).unwrap();
        old.append_buffer(&[0; 1001]).unwrap();
        let mut old_frame = old.to_contiguous_frame().unwrap();
        old_frame[48..52].copy_from_slice(&4i32.to_be_bytes());
        let old_path = dir.path().join("old-tail.b2frame");
        std::fs::write(&old_path, old_frame).unwrap();
        assert_eq!(chunks_on_disk(&old_path), expected);
    }

    #[test]
    fn test_appending_compressed_chunks_does_not_copy_the_others() {
        let regular = |len| {
            let mut schunk = schunk_with_typesize(1);
            schunk.append_buffer(&mixed_data(len)).unwrap();
            schunk.chunk(0).unwrap().into_vec()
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
            let first = schunk.stored_chunks()[0].as_ptr();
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
                Err(Error::NotAllowed("Cannot mix regular and VL-block chunks"))
            );
            assert_eq!(schunk.stored_chunks()[0].as_ptr(), first);
            assert_eq!(schunk.stored_chunks(), chunks);

            let mut staged = schunk_with_typesize(1);
            for chunk in &chunks {
                staged.append_chunk(chunk).unwrap();
            }
            for schunk in [
                &schunk,
                &schunk
                    .copy_schunk_with_params(schunk.cparams.clone(), schunk.dparams.clone())
                    .unwrap(),
            ] {
                assert_eq!(schunk.stored_chunks(), staged.stored_chunks());
                assert_eq!(schunk.nbytes, staged.nbytes);
                assert_eq!(schunk.cbytes, staged.cbytes);
                assert_eq!(schunk.chunksize, staged.chunksize);
                assert_eq!(schunk.variable_chunks, staged.variable_chunks);
                assert_eq!(schunk.has_vlblocks(), staged.has_vlblocks());
            }
        }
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
            assert_eq!(err.unwrap(), Error::Frame("invalid chunk header"));
        }
    }

    const CHUNKSIZE: usize = 800;
    const MANY: usize = 50;

    /// Bytes cut into VL blocks.
    fn vl_blocks(data: &[u8]) -> Vec<&[u8]> {
        data.chunks(data.len().div_ceil(3)).collect()
    }

    /// A schunk of [`MANY`] chunks where all but those in `keep` are damaged. What looks at
    /// the others fails.
    fn damaged_except(vl: bool, keep: &[usize]) -> (Schunk, Vec<*const u8>) {
        let mut schunk = Schunk::new(CParams::default(), DParams::default());
        for idx in 0..MANY {
            let data = vec![idx as u8; CHUNKSIZE];
            match vl {
                true => schunk.append_vlblocks(&vl_blocks(&data)).unwrap(),
                false => schunk.append_buffer(&data).unwrap(),
            };
        }
        for idx in (0..MANY).filter(|idx| !keep.contains(idx)) {
            schunk.damage_chunk(idx, |bytes| bytes.truncate(3));
        }
        let chunks = schunk.stored_chunks();
        let places = chunks.iter().map(|chunk| chunk.as_ptr()).collect();
        (schunk, places)
    }

    #[test]
    fn small_changes_do_not_look_at_or_copy_other_chunks() {
        let last = MANY - 1;
        let data = vec![7u8; CHUNKSIZE];
        let one_less = -(CHUNKSIZE as i64);
        let one_more = CHUNKSIZE as i64;
        for vl in [false, true] {
            let mut other = Schunk::new(CParams::default(), DParams::default());
            match vl {
                true => other.append_vlblocks(&vl_blocks(&data)).unwrap(),
                false => other.append_buffer(&data).unwrap(),
            };
            let chunk = &other.chunk(0).unwrap();
            let blocks = &vl_blocks(&data)[..];
            let buffers = [&data[..]; 3];
            let change = |schunk: &mut Schunk, name: &str| match name {
                "replace" => schunk.replace_compressed_chunk(20, chunk),
                "insert" => schunk.insert_chunk(20, chunk),
                "delete" => schunk.delete_chunk(20),
                "delete last" => schunk.delete_chunk(last as i64),
                "append" => schunk.append_chunk(chunk),
                "update" if vl => schunk.update_vlblocks(20, blocks),
                "update" => schunk.update_buffer(20, &data),
                "insert buffer" if vl => schunk.insert_vlblocks(20, blocks),
                "insert buffer" => schunk.insert_buffer(20, &data),
                "set_slice" => schunk.set_slice(20 * CHUNKSIZE + 5, &data[..9]).map(|()| 0),
                _ => schunk.append_buffers(&buffers).map(|_| 0),
            };
            // Where the chunks behind the change go, and what it adds to `nbytes`.
            let mut changes = vec![
                ("replace", 0, 0),
                ("insert", 1, one_more),
                ("delete", -1, one_less),
                ("delete last", 0, one_less),
                ("append", 0, one_more),
                ("update", 0, 0),
                ("insert buffer", 1, one_more),
            ];
            if !vl {
                changes.push(("set_slice", 0, 0));
                changes.push(("append_buffers", 0, 3 * one_more));
            }
            for (name, shift, added) in changes {
                let (mut schunk, places) = damaged_except(vl, &[20, last]);
                let nbytes = schunk.nbytes;
                change(&mut schunk, name).unwrap_or_else(|err| panic!("{name}, vl {vl}: {err}"));
                assert_eq!(schunk.nbytes, nbytes + added, "{name}, vl {vl}");
                let chunks = schunk.stored_chunks();
                for (idx, &place) in places.iter().enumerate() {
                    if idx == 20 || idx == last {
                        continue;
                    }
                    let new = if idx > 20 {
                        idx as isize + shift
                    } else {
                        idx as isize
                    };
                    assert_eq!(chunks[new as usize].as_ptr(), place, "{name} {idx}");
                }
            }
        }
    }

    #[test]
    fn reordering_moves_chunks_without_copying_them() {
        let data: Vec<Vec<u8>> = (0..9u8)
            .map(|idx| vec![idx; if idx == 8 { 100 } else { CHUNKSIZE }])
            .collect();
        let mut schunk = Schunk::new(CParams::default(), DParams::default());
        for chunk in &data {
            schunk.append_buffer(chunk).unwrap();
        }
        let places = |schunk: &Schunk| -> Vec<_> {
            let chunks = schunk.stored_chunks();
            let chunks = chunks.iter();
            chunks.map(|chunk| (chunk.as_ptr(), chunk.len())).collect()
        };
        let before = places(&schunk);
        for order in [&[0i64, 1][..], &[0; 9], &[0, 1, 2, 3, 4, 5, 6, 7, 9]] {
            assert!(schunk.reorder_chunks(order).is_err());
        }
        let order = [3i64, 1, 0, 2, 4, 8, 7, 6, 5];
        let expected: Vec<_> = order.iter().map(|&idx| before[idx as usize]).collect();
        schunk.reorder_chunks(&order).unwrap();
        assert_eq!(places(&schunk), expected);
        let reordered: Vec<u8> = order
            .iter()
            .flat_map(|&idx| data[idx as usize].clone())
            .collect();
        // The short chunk is in the middle now.
        assert_eq!(schunk.chunksize, 0);
        assert_eq!(schunk.nbytes as usize, reordered.len());
        let start = 5 * CHUNKSIZE - 3;
        let slice = schunk.get_slice(start, 200).unwrap();
        assert_eq!(slice, reordered[start..start + 200]);
        let frame = Schunk::from_contiguous_frame(&schunk.to_contiguous_frame().unwrap()).unwrap();
        assert_eq!(frame.decompress_all().unwrap(), reordered);
    }

    #[test]
    fn slices_do_not_look_at_other_chunks() {
        let (schunk, _) = damaged_except(false, &[20, 21, MANY - 1]);
        let start = 21 * CHUNKSIZE - 5;
        let expected = [[20u8; 5], [21; 5]].concat();
        assert_eq!(schunk.get_slice(start, 10).unwrap(), expected);
        assert_eq!(schunk.chunk_range_for_byte_slice(start, 10), Ok(20..22));
        // Looking at another one does fail.
        assert!(schunk.get_slice(0, 1).is_err());
    }

    #[test]
    fn append_buffers_adds_all_chunks_or_none() {
        let data = vec![1u8; CHUNKSIZE];
        let make = || {
            let mut schunk = Schunk::new(CParams::default(), DParams::default());
            schunk.append_buffers(&[&data, &data]).unwrap();
            schunk
        };
        let state = |schunk: &Schunk| (schunk.stored_chunks(), schunk.nbytes, schunk.cbytes);

        let mut schunk = make();
        let before = state(&schunk);
        // The second one cannot be compressed.
        schunk.cparams.prefilter = Some(|params| -i32::from(params.nchunk == 3));
        assert!(schunk.append_buffers(&[&data, &data]).is_err());
        assert_eq!(state(&schunk), before);
    }

    #[test]
    fn failing_changes_in_memory_keep_all_chunks() {
        let mut schunk = schunk_with_typesize(4);
        for _ in 0..4 {
            schunk.append_buffer(&mixed_data(CHUNKSIZE)).unwrap();
        }
        schunk.damage_chunk(2, |bytes| bytes.truncate(3));
        let state = |schunk: &Schunk| (schunk.stored_chunks(), schunk.nbytes, schunk.cbytes);
        let before = state(&schunk);
        // The first of the chunks can be written, the second cannot be read.
        assert!(schunk.set_slice(CHUNKSIZE, &[1; CHUNKSIZE + 1]).is_err());
        assert!(schunk.delete_chunk_data(2).is_err());
        schunk.cparams.prefilter = Some(|_| -1);
        assert!(schunk.insert_buffer(1, &mixed_data(CHUNKSIZE)).is_err());
        assert!(schunk.update_buffer(1, &mixed_data(CHUNKSIZE)).is_err());
        assert_eq!(state(&schunk), before);
    }
}
