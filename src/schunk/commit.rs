//! Taking over changed chunks, with totals and frame offsets.

use super::*;

pub(super) struct AttachedFrameAppendCheck {
    old_nbytes: i64,
    old_chunksize: usize,
    old_last_nbytes: usize,
    new_nbytes: usize,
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

impl Schunk {
    /// `nbytes` and `cbytes` after a [`Self::rearrange_chunks`] if all chunks have the
    /// [`Self::known_layout`] size, before and after it. Then only the chunks that
    /// come, go or change need to be looked at.
    pub(super) fn totals_after_rearranging(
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
    pub(super) fn totals_after_tail_change(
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

    pub(super) fn recompute_metadata_from_current_chunks(&mut self) -> Result<(), &'static str> {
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

    pub(super) fn commit_chunk_state(
        &mut self,
        chunks: Vec<Vec<u8>>,
        empty_chunksize: Option<usize>,
    ) -> Result<(), &'static str> {
        self.commit_chunk_state_with_offsets(chunks, empty_chunksize, None)
    }

    pub(super) fn commit_chunk_state_with_offsets(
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

    pub(super) fn commit_chunk_state_with_offsets_forced_variable_and_append_check(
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

    pub(super) fn commit_replaced_chunk(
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
    pub(super) fn has_only_own_chunks(&self) -> bool {
        self.attached_frame.is_none()
            && self.view_parent_frame.is_none()
            && !self.has_shared_chunks()
    }

    /// Uncompressed size of all chunks but the last one, which is not larger. `None` if
    /// they differ, or after a direct edit that is easily noticed.
    pub(super) fn regular_chunk_size(&self) -> Option<usize> {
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
    pub(super) fn known_layout(&self) -> Option<usize> {
        if self.chunks.len() < 2 || !self.can_append_memory_chunk_fast() {
            return None;
        }
        match self.vlblocks {
            true => Some(0),
            false => self.regular_chunk_size(),
        }
    }

    /// Sizes of a chunk, `None` if it does not fit in the [`Self::known_layout`] `size`.
    pub(super) fn sizes_in_layout(
        &self,
        chunk: &[u8],
        size: usize,
        is_last: bool,
    ) -> Option<(i64, i64)> {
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
    pub(super) fn set_totals(&mut self, (nbytes, cbytes): (i64, i64)) {
        self.nbytes = nbytes;
        self.cbytes = cbytes;
        self.counted_chunks = self.chunks.len();
        self.attached_frame_len = None;
    }

    /// Set what [`Self::recompute_metadata_from_current_chunks`] would find.
    pub(super) fn set_known_chunksize(&mut self, force_variable_chunksize: bool) {
        self.chunksize = match force_variable_chunksize {
            true => 0,
            false => self.regular_nbytes,
        };
        self.variable_chunks = self.chunksize == 0;
    }

    /// Make `chunks`, taken out of `self.chunks` and with one added or removed,
    /// the new ones. `finish` can change the state computed for them. Gives the
    /// chunks back after an error.
    pub(super) fn commit_own_chunks(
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

    pub(super) fn commit_inserted_chunk(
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
    pub(super) fn commit_replaced_chunks(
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
    pub(super) fn adopt_staged_chunk_state(&mut self, mut staged: Self) {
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

    pub(super) fn swap_metadata(&mut self, metadata: &mut Option<FrameMetadata>) {
        if let Some((metalayers, vlmetalayers, encoded)) = metadata {
            std::mem::swap(&mut self.metalayers, metalayers);
            std::mem::swap(&mut self.vlmetalayers, vlmetalayers);
            std::mem::swap(&mut self.vlmetalayer_encoded, encoded);
        }
    }

    pub(super) fn commit_chunk_state_with_offsets_preserving_chunksize(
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

    pub(super) fn append_forces_variable_chunksize(
        &self,
        chunk: &[u8],
    ) -> Result<bool, &'static str> {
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

    pub(super) fn insert_forces_variable_chunksize(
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

    pub(super) fn attached_frame_append_check(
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

    pub(super) fn update_forces_variable_chunksize(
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
    pub(super) fn commit_attached_contiguous_delete_preserving_data(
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

    pub(super) fn persistent_offsets_after_insert(
        &self,
        idx: usize,
        chunk: &[u8],
    ) -> Option<Vec<u64>> {
        let offsets = self.frame_offsets.as_ref()?;
        if self.storage != FrameStorage::Sparse || offsets.len() != self.active_chunks_len() {
            return None;
        }
        let mut new_offsets = offsets.clone();
        new_offsets.insert(idx, self.next_sparse_offset_for_chunk(chunk, None)?);
        Some(new_offsets)
    }

    pub(super) fn persistent_offsets_after_update(
        &self,
        idx: usize,
        chunk: &[u8],
    ) -> Option<Vec<u64>> {
        let offsets = self.frame_offsets.as_ref()?;
        if self.storage != FrameStorage::Sparse || idx >= offsets.len() {
            return None;
        }
        let mut new_offsets = offsets.clone();
        let old_offset = new_offsets[idx];
        new_offsets[idx] = self.next_sparse_offset_for_chunk(chunk, Some(old_offset))?;
        Some(new_offsets)
    }

    pub(super) fn persistent_offsets_after_delete(&self, idx: usize) -> Option<Vec<u64>> {
        let offsets = self.frame_offsets.as_ref()?;
        if self.storage != FrameStorage::Sparse || idx >= offsets.len() {
            return None;
        }
        let mut new_offsets = offsets.clone();
        new_offsets.remove(idx);
        Some(new_offsets)
    }

    pub(super) fn persistent_offsets_after_reorder(&self, order: &[i64]) -> Option<Vec<u64>> {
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

    pub(super) fn active_metadata_snapshot(&self) -> Self {
        let mut snapshot = self.detached_with_chunks(self.active_chunks_snapshot());
        let _ = snapshot.recompute_metadata_from_current_chunks();
        snapshot
    }

    pub(super) fn needs_active_metadata_snapshot(&self) -> bool {
        self.has_shared_chunks()
    }

    pub(super) fn commit_metalayer_state(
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

/// `items` without those at the sorted `indexes`.
pub(super) fn without_indexes<T>(items: Vec<T>, indexes: &[usize]) -> Vec<T> {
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
pub(super) fn with_inserted<T>(items: Vec<T>, indexes: &[usize], new: impl Fn() -> T) -> Vec<T> {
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

#[cfg(test)]
mod tests {

    use super::*;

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
}
