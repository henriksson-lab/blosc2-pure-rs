//! What a change does to the chunks, and what keeps the chunks in a file.
//!
//! Each change of a [`Schunk`] is described by one [`ChunkEdit`]. The same description
//! goes to the chunks in memory, to the totals, and to the [`Store`] with the frame, so
//! none of them has to look at chunks that stay as they are.

use super::*;

/// The compressed bytes of a chunk. Copies share them, also those that are added to
/// another schunk.
#[derive(Clone, Default)]
pub struct ChunkBytes(Arc<Vec<u8>>);

impl ChunkBytes {
    /// Whether both are the same bytes in memory, not only equal ones.
    pub fn ptr_eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }

    /// The bytes as a vector, copied only if somebody else has them, too.
    pub fn into_vec(self) -> Vec<u8> {
        Arc::try_unwrap(self.0).unwrap_or_else(|shared| shared.to_vec())
    }

    /// The first `len` bytes, of which there must be enough.
    pub(super) fn cut(self, len: usize) -> Self {
        match self.len() == len {
            true => self,
            false => self[..len].to_vec().into(),
        }
    }

    /// Return `(nbytes, cbytes, blocksize)` from the chunk header.
    pub fn sizes(&self) -> Result<(usize, usize, usize), &'static str> {
        compress::chunk_sizes(self)
    }
}

impl std::ops::Deref for ChunkBytes {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        &self.0
    }
}

impl AsRef<[u8]> for ChunkBytes {
    fn as_ref(&self) -> &[u8] {
        &self.0
    }
}

impl From<Vec<u8>> for ChunkBytes {
    fn from(bytes: Vec<u8>) -> Self {
        Self(Arc::new(bytes))
    }
}

impl std::fmt::Debug for ChunkBytes {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("ChunkBytes").field(&self.0).finish()
    }
}

impl<T: AsRef<[u8]> + ?Sized> PartialEq<T> for ChunkBytes {
    fn eq(&self, other: &T) -> bool {
        **self == *other.as_ref()
    }
}

impl Eq for ChunkBytes {}

impl PartialEq<ChunkBytes> for Vec<u8> {
    fn eq(&self, other: &ChunkBytes) -> bool {
        other == self
    }
}

impl PartialEq<ChunkBytes> for &[u8] {
    fn eq(&self, other: &ChunkBytes) -> bool {
        other == self
    }
}

/// Everything that one change does to the chunks.
///
/// The parts apply in the order of the fields: first chunks are replaced and deleted,
/// then others are inserted. An `order` comes alone. All lists are sorted by index,
/// without repeated ones, and no chunk is both replaced and deleted.
#[derive(Clone, Debug, Default)]
pub(super) struct ChunkEdit {
    /// Index before the change, and new bytes.
    pub(super) replaced: Vec<(usize, ChunkBytes)>,
    /// Indexes before the change.
    pub(super) deleted: Vec<usize>,
    /// Index after the change, and bytes. Many of them can share the same ones.
    pub(super) inserted: Vec<(usize, ChunkBytes)>,
    /// For each new index, the one that the chunk had before.
    pub(super) order: Option<Vec<usize>>,
}

impl ChunkEdit {
    /// Put chunks in place of the ones with these indexes.
    pub(super) fn replace(replaced: Vec<(usize, ChunkBytes)>) -> Self {
        Self {
            replaced,
            ..Self::default()
        }
    }

    pub(super) fn delete(idx: usize) -> Self {
        Self {
            deleted: vec![idx],
            ..Self::default()
        }
    }

    /// Insert chunks one after another, the first one at `idx`.
    pub(super) fn insert(idx: usize, chunks: impl IntoIterator<Item = ChunkBytes>) -> Self {
        Self {
            inserted: (idx..).zip(chunks).collect(),
            ..Self::default()
        }
    }

    pub(super) fn reorder(order: Vec<usize>) -> Self {
        Self {
            order: Some(order),
            ..Self::default()
        }
    }

    /// Whether the chunks stay as they are, so that only metadata may change.
    pub(super) fn is_empty(&self) -> bool {
        self.replaced.is_empty() && !self.changes_layout()
    }

    /// Whether chunks get other indexes, or come or go.
    pub(super) fn changes_layout(&self) -> bool {
        !self.deleted.is_empty() || !self.inserted.is_empty() || self.order.is_some()
    }

    /// Number of chunks after the change of `len` chunks. An error if it does not fit
    /// them, or if the lists are not as described for this type.
    pub(super) fn len_after(&self, len: usize) -> Result<usize, &'static str> {
        const INVALID: &str = "Chunk index out of range";
        fn is_sorted(mut indexes: impl Iterator<Item = usize>, end: usize) -> bool {
            let mut next = 0;
            indexes.all(|idx| {
                let fits = next <= idx && idx < end;
                next = idx.saturating_add(1);
                fits
            })
        }
        if let Some(order) = &self.order {
            let mut seen = vec![false; len];
            let is_permutation = order.len() == len
                && order.iter().all(|&idx| {
                    seen.get_mut(idx)
                        .is_some_and(|seen| !std::mem::replace(seen, true))
                });
            let is_alone =
                self.replaced.is_empty() && self.deleted.is_empty() && self.inserted.is_empty();
            return match is_permutation && is_alone {
                true => Ok(len),
                false => Err("Invalid chunk permutation"),
            };
        }
        let replaced = || self.replaced.iter().map(|&(idx, _)| idx);
        if !is_sorted(replaced(), len)
            || !is_sorted(self.deleted.iter().copied(), len)
            || replaced().any(|idx| self.deleted.binary_search(&idx).is_ok())
        {
            return Err(INVALID);
        }
        let new_len = (len - self.deleted.len())
            .checked_add(self.inserted.len())
            .ok_or(INVALID)?;
        match is_sorted(self.inserted.iter().map(|&(idx, _)| idx), new_len) {
            true => Ok(new_len),
            false => Err(INVALID),
        }
    }

    /// Do the change to a list with something for every chunk, such as its offset.
    /// `replaced` and `inserted` give the new items, one for each of the chunks in the
    /// lists of the same name. The change must fit, see [`Self::len_after`].
    pub(super) fn apply_to<T>(
        &self,
        items: &mut Vec<T>,
        replaced: impl IntoIterator<Item = T>,
        inserted: impl IntoIterator<Item = T>,
    ) {
        for (&(idx, _), item) in self.replaced.iter().zip(replaced) {
            items[idx] = item;
        }
        let mut inserted = inserted.into_iter();
        if let Some(order) = &self.order {
            let mut old: Vec<_> = std::mem::take(items).into_iter().map(Some).collect();
            items.extend(order.iter().filter_map(|&idx| old[idx].take()));
        } else if let ([], [(idx, _)]) = (&self.deleted[..], &self.inserted[..]) {
            // Vectors do this and the next one much faster than anything else.
            items.extend(inserted);
            items[*idx..].rotate_right(1);
        } else if let ([idx], []) = (&self.deleted[..], &self.inserted[..]) {
            items.remove(*idx);
        } else if self.changes_layout() {
            let first = [
                self.deleted.first().copied(),
                self.inserted.first().map(|&(idx, _)| idx),
            ];
            let first = first.into_iter().flatten().min().unwrap_or(0);
            let new_len = items.len() - self.deleted.len() + self.inserted.len();
            let mut deleted = self.deleted.iter().copied().peekable();
            let mut kept = items
                .split_off(first)
                .into_iter()
                .zip(first..)
                .filter(|(_, idx)| deleted.next_if_eq(idx).is_none())
                .map(|(item, _)| item);
            let mut new = self.inserted.iter().map(|&(idx, _)| idx).peekable();
            items.extend(
                (first..new_len).filter_map(|idx| match new.next_if_eq(&idx) {
                    Some(_) => inserted.next(),
                    None => kept.next(),
                }),
            );
        }
    }

    /// The last chunk after the change of `old`, for which it must fit.
    pub(super) fn last_after<'a>(&'a self, old: &'a [ChunkBytes]) -> Option<&'a ChunkBytes> {
        if let Some(order) = &self.order {
            return order.last().map(|&idx| &old[idx]);
        }
        let new_len = old.len() - self.deleted.len() + self.inserted.len();
        if let Some((idx, chunk)) = self.inserted.last() {
            if idx + 1 == new_len {
                return Some(chunk);
            }
        }
        let mut last = old.len().checked_sub(1)?;
        for &idx in self.deleted.iter().rev() {
            if idx == last {
                last = last.checked_sub(1)?;
            }
        }
        match self.replaced.last() {
            Some((idx, chunk)) if *idx == last => Some(chunk),
            _ => Some(&old[last]),
        }
    }

    /// Whether chunks are only added behind all `len` present ones, if at all.
    pub(super) fn only_appends(&self, len: usize) -> bool {
        self.replaced.is_empty()
            && self.deleted.is_empty()
            && self.order.is_none()
            && self.inserted.first().is_none_or(|&(idx, _)| idx >= len)
    }

    /// The chunks after the change, one after another. `old` are those before.
    pub(super) fn chunks_after<'a>(
        &'a self,
        old: &'a [ChunkBytes],
    ) -> Box<dyn Iterator<Item = &'a ChunkBytes> + 'a> {
        if let Some(order) = &self.order {
            return Box::new(order.iter().map(|&idx| &old[idx]));
        }
        let mut deleted = self.deleted.iter().copied().peekable();
        let mut replaced = self.replaced.iter().peekable();
        let mut kept = old.iter().enumerate().filter_map(move |(idx, chunk)| {
            if deleted.next_if_eq(&idx).is_some() {
                return None;
            }
            let new = replaced.next_if(|(replaced, _)| *replaced == idx);
            Some(new.map_or(chunk, |(_, new)| new))
        });
        let new_len = old.len() - self.deleted.len() + self.inserted.len();
        let mut new = self.inserted.iter().peekable();
        Box::new((0..new_len).filter_map(move |idx| {
            match new.next_if(|(inserted, _)| *inserted == idx) {
                Some((_, chunk)) => Some(chunk),
                None => kept.next(),
            }
        }))
    }
}

/// What a frame says about itself in its header and trailer, apart from positions.
#[derive(Clone, Copy)]
pub(super) struct FrameInfo<'a> {
    pub(super) cparams: &'a CParams,
    pub(super) dparams: &'a DParams,
    pub(super) metalayers: &'a [Metalayer],
    pub(super) vlmetalayers: &'a [Metalayer],
    /// Compressed VL-metalayers, see [`encoded_vlmetalayer`].
    pub(super) vlmetalayer_encoded: &'a [Option<EncodedVlMetalayer>],
    pub(super) nchunks: usize,
    /// Uncompressed bytes of all chunks. A frame where this is 0 has no chunks.
    pub(super) nbytes: i64,
    /// Chunk size for the header: 0 if it varies, and -1 if it is unknown.
    pub(super) chunksize: i32,
    pub(super) vlblocks: bool,
}

impl FrameInfo<'_> {
    /// What [`frame::special_offset_for_chunk`] needs to tell whether a special chunk is
    /// only an offset. If a change makes this another one, chunks that stay in place may
    /// have to be stored now, or not any more; a [`ChunkEdit`] does not tell this.
    pub(super) fn special_typesize(&self) -> usize {
        frame::special_offset_typesize(self.cparams.typesize, self.chunksize)
    }
}

/// Where the chunks of one version of a frame are: positions in the data section of a
/// contiguous frame, or IDs of chunk files. Special chunks are encoded in it, see
/// [`frame::special_type_from_offset`].
// Until the stores that leave chunks in the file use it.
#[allow(dead_code)]
#[derive(Clone, Debug, Default)]
pub(super) struct Index {
    pub(super) offsets: Vec<u64>,
    /// Something of the store that keeps the bytes of this version in the file for as
    /// long as an index of it exists.
    pub(super) pin: Option<Arc<dyn std::any::Any + Send + Sync>>,
}

impl PartialEq for Index {
    fn eq(&self, other: &Self) -> bool {
        self.offsets == other.offsets
    }
}

impl Eq for Index {}

/// One change of a stored frame.
pub(super) struct Change<'a> {
    pub(super) edit: &'a ChunkEdit,
    /// The frame after the change. It is written also if only this changes.
    pub(super) info: FrameInfo<'a>,
    /// All chunks before the change. Only for stores that write the frame as a whole;
    /// this goes away once chunks stay in the file.
    pub(super) chunks: &'a [ChunkBytes],
}

#[allow(dead_code)]
#[derive(Debug)]
pub(super) enum StoreError {
    /// Another process keeps the frame locked.
    Locked,
    /// The frame in the file is not the one that `old` is about.
    Changed,
    /// Other data follow the frame, and its free space is not enough.
    NoRoom,
    /// The change needs a whole new frame, and the store does not write one of this size
    /// by itself.
    NotInPlace(&'static str),
    /// The change is done and has this index, but the disk did not confirm it.
    NotSynced(std::io::Error, Index),
    Io(std::io::Error),
}

impl From<std::io::Error> for StoreError {
    fn from(err: std::io::Error) -> Self {
        match err.kind() {
            std::io::ErrorKind::TimedOut => Self::Locked,
            _ => Self::Io(err),
        }
    }
}

/// Keeps a frame in a file or a directory.
///
/// One change is made at a time; the caller takes care of that within this process.
/// Reading goes on meanwhile. The index belongs to the caller, so that a view or a
/// snapshot can keep on using the one it has.
#[allow(dead_code)]
pub(super) trait Store: Send + Sync {
    /// Compressed bytes of a chunk.
    fn read(&self, index: &Index, idx: usize) -> Result<ChunkBytes, String>;

    /// Header of a chunk, without reading the rest of it.
    fn read_header(&self, index: &Index, idx: usize) -> Result<ChunkHeader, String>;

    /// Make a change, and return the new index. After an error the frame is as it was,
    /// except for [`StoreError::NotSynced`].
    fn commit(&self, old: &Index, change: &Change<'_>) -> Result<Index, StoreError>;

    /// Size of the data section, free space included. C calls this `cbytes`.
    fn data_cbytes(&self) -> u64;

    /// Length of the frame, or of the index file of a sparse one.
    fn frame_len(&self) -> u64;
}

#[cfg(test)]
mod tests {
    use super::*;

    fn chunk(value: usize) -> ChunkBytes {
        vec![value as u8; 3].into()
    }

    /// All ways to change four chunks with lists of some indexes.
    #[test]
    fn edits_do_the_same_to_lists_and_chunks() {
        let old: Vec<_> = (0..4).map(chunk).collect();
        let chosen = |bits: usize| (0..6).filter(move |idx| bits >> idx & 1 != 0);
        for (deleted, replaced, inserted) in
            (0..16).flat_map(|d| (0..16).flat_map(move |r| (0..64).map(move |i| (d, r, i))))
        {
            let edit = ChunkEdit {
                replaced: chosen(replaced).map(|idx| (idx, chunk(10 + idx))).collect(),
                deleted: chosen(deleted).collect(),
                inserted: chosen(inserted).map(|idx| (idx, chunk(20 + idx))).collect(),
                order: None,
            };
            let new_len = 4 - edit.deleted.len() + edit.inserted.len();
            let fits = deleted & replaced == 0 && chosen(inserted).all(|idx| idx < new_len);
            assert_eq!(edit.len_after(4).ok(), fits.then_some(new_len));
            if !fits {
                continue;
            }
            // One at a time.
            let mut expected: Vec<_> = (0..4).collect();
            chosen(replaced).for_each(|idx| expected[idx] = 10 + idx);
            edit.deleted.iter().rev().for_each(|&idx| {
                expected.remove(idx);
            });
            chosen(inserted).for_each(|idx| expected.insert(idx, 20 + idx));

            let mut items: Vec<_> = (0..4).collect();
            edit.apply_to(
                &mut items,
                chosen(replaced).map(|idx| 10 + idx),
                chosen(inserted).map(|idx| 20 + idx),
            );
            assert_eq!(items, expected);
            let after: Vec<_> = edit.chunks_after(&old).cloned().collect();
            assert_eq!(edit.last_after(&old), after.last());
            assert_eq!(after, expected.into_iter().map(chunk).collect::<Vec<_>>());
        }
    }

    #[test]
    fn chunks_can_be_reordered() {
        let old: Vec<_> = (0..3).map(chunk).collect();
        let edit = ChunkEdit::reorder(vec![2, 0, 1]);
        assert_eq!(edit.len_after(3), Ok(3));
        assert!(edit.len_after(4).is_err());
        assert!(ChunkEdit::reorder(vec![1, 1, 0]).len_after(3).is_err());
        assert!(ChunkEdit::reorder(vec![3, 1, 0]).len_after(3).is_err());
        let mut items = vec![0, 1, 2];
        edit.apply_to(&mut items, [], []);
        assert_eq!(items, [2, 0, 1]);
        assert_eq!(edit.last_after(&old), Some(&old[1]));
        assert!(edit.chunks_after(&old).eq([&old[2], &old[0], &old[1]]));
    }
}
