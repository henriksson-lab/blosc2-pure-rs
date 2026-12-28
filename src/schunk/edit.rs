//! Operations that change chunks.

use super::*;

impl Schunk {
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
    pub(super) fn can_append_memory_chunk_fast(&self) -> bool {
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
}
