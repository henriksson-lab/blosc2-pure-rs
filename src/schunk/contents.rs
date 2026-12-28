//! The chunks of a schunk, and what is known about all of them together.

use super::*;
use std::collections::BTreeMap;

/// Sums over all chunks, and the size that they share.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct Totals {
    pub(super) nchunks: usize,
    /// Uncompressed bytes.
    pub(super) nbytes: i64,
    /// Compressed bytes.
    pub(super) cbytes: i64,
    /// Uncompressed size of all chunks but the last one, which is not larger, or 0 if
    /// they differ.
    pub(super) regular_nbytes: usize,
    pub(super) last_nbytes: usize,
    /// Whether the chunks are made of blocks of variable length: all or none.
    pub(super) vlblocks: bool,
}

impl Totals {
    /// Whether all chunks have `chunksize` bytes, except for a last one with less.
    pub(super) fn fit_chunksize(&self, chunksize: usize) -> bool {
        chunksize > 0
            && (self.regular_nbytes == chunksize
                || self.nchunks == 1 && self.last_nbytes <= chunksize)
    }
}

/// [`Totals`] that a [`ChunkEdit`] leads to.
pub(super) struct TotalsAfter {
    pub(super) totals: Totals,
    /// How many chunks more or fewer have each uncompressed size.
    sizes: BTreeMap<usize, isize>,
}

/// The chunks as they are at one time. Changes go through [`Schunk::apply`], which
/// takes a copy first if somebody else uses the same ones.
#[derive(Clone, Default)]
pub(super) struct Contents {
    chunks: Vec<ChunkBytes>,
    totals: Totals,
    /// Number of chunks by uncompressed size, to know what they still have in common
    /// after a change.
    sizes: BTreeMap<usize, usize>,
}

struct ChunkFacts {
    nbytes: usize,
    cbytes: usize,
    vlblocks: bool,
}

fn facts_of(chunk: &[u8]) -> Result<ChunkFacts, &'static str> {
    let vlblocks = ChunkHeader::read(chunk)?.vl_blocks();
    let (nbytes, cbytes, _) = compress::chunk_sizes(chunk)?;
    if cbytes != chunk.len() {
        return Err("Chunk truncated");
    }
    Ok(ChunkFacts {
        nbytes,
        cbytes,
        vlblocks,
    })
}

impl Contents {
    pub(super) fn new(chunks: Vec<ChunkBytes>) -> Result<Self, &'static str> {
        let mut contents = Self::default();
        let edit = ChunkEdit::insert(0, chunks);
        let after = contents.totals_after(&edit)?;
        contents.apply(&edit, after);
        Ok(contents)
    }

    pub(super) fn len(&self) -> usize {
        self.chunks.len()
    }

    pub(super) fn chunks(&self) -> &[ChunkBytes] {
        &self.chunks
    }

    pub(super) fn chunk(&self, idx: usize) -> Result<&ChunkBytes, &'static str> {
        self.chunks.get(idx).ok_or("Chunk index out of range")
    }

    pub(super) fn totals(&self) -> &Totals {
        &self.totals
    }

    /// Check a change, and find the totals after it by looking only at the chunks that
    /// come and go.
    pub(super) fn totals_after(&self, edit: &ChunkEdit) -> Result<TotalsAfter, &'static str> {
        let nchunks = edit.len_after(self.len())?;
        let Totals {
            mut nbytes,
            mut cbytes,
            ..
        } = self.totals;
        let mut sizes = BTreeMap::new();
        let replaced = edit.replaced.iter().map(|&(idx, _)| idx);
        for idx in replaced.chain(edit.deleted.iter().copied()) {
            let old = facts_of(&self.chunks[idx])?;
            nbytes -= old.nbytes as i64;
            cbytes -= old.cbytes as i64;
            *sizes.entry(old.nbytes).or_insert(0) -= 1;
        }
        // Without any old chunk that stays, the kind can change.
        let stays = self.len() > edit.replaced.len() + edit.deleted.len();
        let mut vlblocks = stays.then_some(self.totals.vlblocks);
        for (_, chunk) in edit.replaced.iter().chain(&edit.inserted) {
            let new = facts_of(chunk)?;
            nbytes = nbytes
                .checked_add(new.nbytes as i64)
                .ok_or("Schunk nbytes overflow")?;
            cbytes = cbytes
                .checked_add(new.cbytes as i64)
                .ok_or("Schunk cbytes overflow")?;
            if *vlblocks.get_or_insert(new.vlblocks) != new.vlblocks {
                return Err("Cannot mix regular and VL-block chunks");
            }
            *sizes.entry(new.nbytes).or_insert(0) += 1;
        }
        let left = self.sizes_after(&sizes);
        let last_nbytes = match (left, edit.last_after(&self.chunks)) {
            // All have the same size.
            ([Some((size, _)), None, _], _) => size,
            (_, Some(last)) => last.sizes()?.0,
            (_, None) => 0,
        };
        Ok(TotalsAfter {
            totals: Totals {
                nchunks,
                nbytes,
                cbytes,
                regular_nbytes: regular_nbytes(left, last_nbytes),
                last_nbytes,
                vlblocks: vlblocks.unwrap_or(false),
            },
            sizes,
        })
    }

    /// The first three sizes that chunks have after a change, with their number.
    fn sizes_after(&self, changes: &BTreeMap<usize, isize>) -> [Option<(usize, usize)>; 3] {
        let count = |size: usize| {
            let old = self.sizes.get(&size).copied().unwrap_or(0);
            old.saturating_add_signed(changes.get(&size).copied().unwrap_or(0))
        };
        let old = self.sizes.keys().filter(|size| !changes.contains_key(size));
        let mut found = old
            .chain(changes.keys())
            .map(|&size| (size, count(size)))
            .filter(|&(_, count)| count > 0);
        [found.next(), found.next(), found.next()]
    }

    /// Change the bytes of a chunk without telling the totals, for tests of what looks at
    /// which chunks.
    #[cfg(test)]
    pub(super) fn damage(&mut self, idx: usize, change: impl FnOnce(&mut Vec<u8>)) {
        let mut bytes = std::mem::take(&mut self.chunks[idx]).into_vec();
        change(&mut bytes);
        self.chunks[idx] = bytes.into();
    }

    /// Do a change for which [`Self::totals_after`] was found.
    pub(super) fn apply(&mut self, edit: &ChunkEdit, after: TotalsAfter) {
        for (size, change) in after.sizes {
            let count = self.sizes.entry(size).or_insert(0);
            *count = count.saturating_add_signed(change);
            if *count == 0 {
                self.sizes.remove(&size);
            }
        }
        self.totals = after.totals;
        let new = |chunks: &[(usize, ChunkBytes)]| -> Vec<ChunkBytes> {
            chunks.iter().map(|(_, chunk)| chunk.clone()).collect()
        };
        edit.apply_to(&mut self.chunks, new(&edit.replaced), new(&edit.inserted));
    }
}

/// See [`Totals::regular_nbytes`].
fn regular_nbytes(sizes: [Option<(usize, usize)>; 3], last_nbytes: usize) -> usize {
    match sizes {
        [Some((size, _)), None, _] => size,
        [Some(one), Some(other), None] if one.min(other) == (last_nbytes, 1) => one.max(other).0,
        _ => 0,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn chunk(nbytes: usize) -> ChunkBytes {
        let data = vec![nbytes as u8; nbytes];
        ChunkBytes::from(compress::compress(&data, &CParams::default()).unwrap())
    }

    /// The totals found by looking at all chunks.
    fn counted(chunks: &[ChunkBytes]) -> Totals {
        let sizes: Vec<usize> = chunks.iter().map(|c| c.sizes().unwrap().0).collect();
        let last = sizes.last().copied().unwrap_or(0);
        let first = sizes.first().copied().unwrap_or(0);
        let others = &sizes[..sizes.len().saturating_sub(1)];
        let is_regular = others.iter().all(|&size| size == first) && last <= first;
        Totals {
            nchunks: chunks.len(),
            nbytes: sizes.iter().sum::<usize>() as i64,
            cbytes: chunks.iter().map(|c| c.len()).sum::<usize>() as i64,
            regular_nbytes: if is_regular { first } else { 0 },
            last_nbytes: last,
            vlblocks: false,
        }
    }

    #[test]
    fn totals_follow_all_changes() {
        let mut state = 1u64;
        let mut random = move |end: usize| {
            state = state
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            (state >> 33) as usize % end
        };
        let sizes = [chunk(8), chunk(8), chunk(8), chunk(4), chunk(12), chunk(0)];
        let mut contents = Contents::default();
        for _ in 0..20_000 {
            let len = contents.len();
            // Mostly few sizes, so that all kinds of layouts come up.
            let kinds = [1, 4, 6][random(3)];
            let mut new = || sizes[random(kinds) + usize::from(kinds == 1)].clone();
            let new: Vec<_> = (0..4).map(|_| new()).collect();
            let edit = match random(6) {
                0 if len > 0 => ChunkEdit::replace(vec![(random(len), new[0].clone())]),
                1 if len > 0 => ChunkEdit::replace(vec![(len - 1, new[0].clone())]),
                2 if len > 0 => ChunkEdit::delete(random(len)),
                3 if len > 4 => ChunkEdit {
                    replaced: vec![(1, new[0].clone()), (len - 1, new[1].clone())],
                    deleted: vec![0, 2, len - 2],
                    inserted: vec![(0, new[2].clone()), (len - 2, new[3].clone())],
                    order: None,
                },
                4 if len > 0 => {
                    let mut order: Vec<usize> = (0..len).collect();
                    order.swap(random(len), random(len));
                    ChunkEdit::reorder(order)
                }
                _ if len < 8 => ChunkEdit::insert(random(len + 1), new[..1 + random(2)].to_vec()),
                _ => ChunkEdit::delete(len - 1),
            };
            let expected: Vec<_> = edit.chunks_after(contents.chunks()).cloned().collect();
            let after = contents.totals_after(&edit).unwrap();
            assert_eq!(after.totals, counted(&expected));
            contents.apply(&edit, after);
            assert!(contents.chunks() == expected);
            assert_eq!(contents.sizes.values().sum::<usize>(), expected.len());
        }
    }

    #[test]
    fn wrong_changes_are_refused() {
        let vl = compress::compress_vl_blocks(&[b"abc"], &CParams::default()).unwrap();
        let vl = ChunkBytes::from(vl);
        let mut contents = Contents::new(vec![chunk(8), chunk(8)]).unwrap();
        const MIXED: &str = "Cannot mix regular and VL-block chunks";
        let err = |contents: &Contents, edit| contents.totals_after(&edit).err();
        assert_eq!(
            err(&contents, ChunkEdit::insert(1, [vl.clone()])),
            Some(MIXED)
        );
        assert_eq!(
            err(&contents, ChunkEdit::replace(vec![(1, vl.clone())])),
            Some(MIXED)
        );
        assert!(Contents::new(vec![chunk(8), vl.clone()]).is_err());
        let mut longer = chunk(8).into_vec();
        longer.push(0);
        assert!(Contents::new(vec![longer.into()]).is_err());
        assert!(Contents::new(vec![chunk(8)[..5].to_vec().into()]).is_err());

        let edit = ChunkEdit::delete(0);
        let after = contents.totals_after(&edit).unwrap();
        contents.apply(&edit, after);
        // Nothing of the other kind is left then.
        let edit = ChunkEdit::replace(vec![(0, vl)]);
        assert!(contents.totals_after(&edit).unwrap().totals.vlblocks);
    }
}
