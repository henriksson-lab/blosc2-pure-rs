//! IDs for the chunk files of sparse frames.

use super::*;

/// Set in the offset of a chunk that a change puts into a sparse frame, until it is
/// written. The other bits are the ID for a new directory. The present one gets another
/// file for this chunk, also if the old one seems to have the same content.
pub(super) const NEW_SPARSE_CHUNK: u64 = 1 << 62;

/// The offset without the [`NEW_SPARSE_CHUNK`] mark.
pub(super) fn unmarked_sparse_offset(offset: u64) -> u64 {
    match frame::special_type_from_offset(offset) {
        Some(_) => offset,
        None => offset & !NEW_SPARSE_CHUNK,
    }
}

/// Chooses offsets for chunks that one change puts into a sparse frame.
#[derive(Default)]
pub(super) struct SparseChunkIds {
    /// Next unused chunk ID. Finding the first one takes a look at all offsets.
    next: Option<u64>,
}

impl SparseChunkIds {
    /// Offset for a new chunk, or for one that replaces the chunk at `old_offset`.
    /// `offsets` are the present ones, and must include the IDs from earlier calls.
    /// IDs are marked with [`NEW_SPARSE_CHUNK`].
    pub(super) fn offset_for_chunk(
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schunk::test_util::*;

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
}
