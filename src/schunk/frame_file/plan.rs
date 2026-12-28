//! What an edit makes out of a version, before places are chosen.

use super::storage::Storage;
use super::version::*;
use super::{FrameError, REWRITE_LIMIT};
use crate::constants::*;
use crate::header::ChunkHeader;
use crate::schunk::frame::{self, build_trailer};
use crate::schunk::{Metalayer, Schunk};
use std::borrow::Cow;

/// One change of a frame. All of it is done or nothing, except for very large ones, see
/// [`super::FrameFile::commit`]. The parts apply in this order.
#[derive(Clone, Debug, Default)]
pub struct Edit<'a> {
    /// New chunks for these indexes, which are those before the edit.
    pub replaced: Vec<(usize, Cow<'a, [u8]>)>,
    /// Indexes before the edit.
    pub deleted: Vec<usize>,
    /// Chunks and the indexes that they have after all deletions and insertions.
    pub inserted: Vec<(usize, Cow<'a, [u8]>)>,
    /// Then put chunk `order[idx]` at `idx`.
    pub order: Option<Vec<usize>>,
    pub metadata: MetadataEdit,
}

#[derive(Clone, Debug, Default)]
pub struct MetadataEdit {
    /// New contents of the same length for metalayers that exist. Other changes would
    /// move all chunks.
    pub metalayers: Vec<Metalayer>,
    /// The whole new trailer, see [`trailer_with`].
    pub trailer: Option<Vec<u8>>,
}

impl MetadataEdit {
    fn is_empty(&self) -> bool {
        self.metalayers.is_empty() && self.trailer.is_none()
    }
}

/// A frame trailer with these VL-metalayers.
pub fn trailer_with(vlmetalayers: &[Metalayer]) -> Result<Vec<u8>, FrameError> {
    let mut schunk = Schunk::new(Default::default(), Default::default());
    for layer in vlmetalayers {
        schunk
            .add_vlmetalayer(&layer.name, &layer.content)
            .map_err(FrameError::Invalid)?;
    }
    Ok(build_trailer(&schunk.frame_info()))
}

/// The part of an edit that one switch does.
pub(super) struct Part<'a> {
    pub replaced: &'a [(usize, Cow<'a, [u8]>)],
    /// Everything else comes from here.
    pub edit: Option<&'a Edit<'a>>,
    /// Header and trailer after the edit, if the caller knows them. Frame length and
    /// `cbytes` in it do not matter.
    pub target: Option<&'a (Vec<u8>, Vec<u8>)>,
}

/// Marks an entry of [`Plan::table`] as the index of a new chunk.
pub(super) const NEW: u64 = 1 << 62;
/// Marks the last chunk of the old version, if it is smaller than the others.
const SHORT: u64 = 1 << 61;

pub(super) enum NewChunk<'a> {
    Stored {
        bytes: Cow<'a, [u8]>,
        /// If it was chosen already.
        place: Option<u64>,
    },
    /// Only a mark in the index.
    Special(u64),
}

pub(super) struct Plan<'a> {
    /// Offsets as in the old version, or [`NEW`] and an index of `new`.
    pub table: Vec<u64>,
    pub new: Vec<NewChunk<'a>>,
    /// Offsets of chunks that were taken out. They can still be used elsewhere.
    pub removed: Vec<u64>,
    /// Everything but the frame length and `cbytes` is right.
    pub header: Vec<u8>,
    pub trailer: Vec<u8>,
}

pub(super) fn is_new(entry: u64) -> bool {
    entry >> 62 == 1
}

pub(super) fn new_index(entry: u64) -> usize {
    (entry & !(NEW | SHORT)) as usize
}

/// Sorted indexes below `len`, each only once.
fn sorted_indexes(
    indexes: impl Iterator<Item = usize>,
    len: usize,
) -> Result<Vec<usize>, FrameError> {
    let mut sorted: Vec<usize> = indexes.collect();
    sorted.sort_unstable();
    if sorted.windows(2).any(|pair| pair[0] == pair[1]) {
        return Err(FrameError::Invalid("an index is given twice"));
    }
    match sorted.last().is_some_and(|&last| last >= len) {
        true => Err(FrameError::Invalid("chunk index out of range")),
        false => Ok(sorted),
    }
}

/// Uncompressed size and whether it has VL-blocks.
fn check_new_chunk(chunk: &[u8]) -> Result<(i64, bool), FrameError> {
    const DAMAGED: FrameError = FrameError::Invalid("damaged chunk");
    let header = ChunkHeader::read(chunk).map_err(|_| DAMAGED)?;
    let (_, cbytes, _) = crate::compress::chunk_sizes(chunk).map_err(|_| DAMAGED)?;
    if cbytes > chunk.len() {
        return Err(DAMAGED);
    }
    Ok((i64::from(header.nbytes), header.vl_blocks()))
}

impl<'a> Plan<'a> {
    /// The same content with some chunks in other places.
    pub fn moves(old: &Version, chunks: Vec<(u64, NewChunk<'a>)>) -> Self {
        let mut table = old.offsets.clone();
        let places: std::collections::HashMap<u64, usize> = chunks
            .iter()
            .enumerate()
            .map(|(idx, &(offset, _))| (offset, idx))
            .collect();
        if !places.is_empty() {
            for entry in &mut table {
                if let Some(&idx) = places.get(entry) {
                    *entry = NEW | idx as u64;
                }
            }
        }
        Self {
            table,
            removed: chunks.iter().map(|&(offset, _)| offset).collect(),
            new: chunks.into_iter().map(|(_, chunk)| chunk).collect(),
            header: old.header.clone(),
            trailer: old.trailer.clone(),
        }
    }

    pub fn new<S: Storage>(
        store: &S,
        base: u64,
        old: &Version,
        part: &Part<'a>,
    ) -> Result<Self, FrameError> {
        let replaced = part.replaced;
        let deleted = part.edit.map_or(&[][..], |edit| edit.deleted.as_slice());
        let inserted = part.edit.map_or(&[][..], |edit| edit.inserted.as_slice());
        let order = part.edit.and_then(|edit| edit.order.as_ref());
        let mut plan = Self {
            table: old.offsets.clone(),
            new: Vec::new(),
            removed: Vec::new(),
            header: old.header.clone(),
            trailer: old.trailer.clone(),
        };
        if let Some((header, trailer)) = part.target {
            plan.header = header.clone();
            plan.trailer = trailer.clone();
            // These two change with every place.
            plan.header[FRAME_LEN..FRAME_LEN + 8].copy_from_slice(&old.header[FRAME_LEN..][..8]);
            plan.header[CBYTES..CBYTES + 8].copy_from_slice(&old.header[CBYTES..][..8]);
        } else if let Some(edit) = part.edit {
            plan.set_metadata(&edit.metadata)?;
        }
        let count = old.offsets.len();
        let has_same_chunks = replaced.is_empty() && deleted.is_empty() && inserted.is_empty();
        if has_same_chunks && order.is_none() {
            return Ok(plan);
        }
        if old.regular_nchunks().is_some_and(|n| n != count as u64) {
            return Err(FrameError::NotInPlace("the frame ends with empty chunks"));
        }

        // Size of a chunk of the old version, by layout if there is one.
        let chunksize = i64::from(old.chunksize.max(0));
        let last_size = match count {
            0 => 0,
            _ => old.nbytes - (count as i64 - 1) * chunksize,
        };
        let has_short = chunksize > 0 && count > 0 && last_size != chunksize;
        if has_short {
            let last = old.offsets[count - 1];
            // C can move the smaller chunk away from the end.
            if is_stored(last) && i64::from(old.header_at(store, base, last)?.nbytes) != last_size {
                return Err(FrameError::NotInPlace("the smaller chunk is not the last"));
            }
            plan.table[count - 1] |= SHORT;
        }

        // Take chunks out and put new ones in.
        let mut sizes = Vec::with_capacity(replaced.len() + inserted.len());
        let mut kinds = [false; 2];
        let news = replaced.iter().chain(inserted);
        for (_, chunk) in news.clone() {
            let (size, has_vlblocks) = check_new_chunk(chunk)?;
            sizes.push(size);
            kinds[usize::from(has_vlblocks)] = true;
        }
        let changed = replaced.iter().map(|&(idx, _)| idx);
        let gone = sorted_indexes(changed.chain(deleted.iter().copied()), count)?;
        let mut removed_size = 0i64;
        for &idx in &gone {
            let offset = old.offsets[idx];
            removed_size += match chunksize {
                0 if is_stored(offset) => i64::from(old.header_at(store, base, offset)?.nbytes),
                0 => return Err(FrameError::NotInPlace("a special chunk of unknown size")),
                _ if idx + 1 == count => last_size,
                _ => chunksize,
            };
            if is_stored(offset) {
                plan.removed.push(offset);
            }
        }
        for (idx, &(at, _)) in replaced.iter().enumerate() {
            plan.table[at] = NEW | idx as u64;
        }
        if !deleted.is_empty() {
            let deleted = sorted_indexes(deleted.iter().copied(), count)?;
            let mut deleted = deleted.into_iter().peekable();
            let mut idx = 0;
            plan.table.retain(|_| {
                idx += 1;
                deleted.next_if_eq(&(idx - 1)).is_none()
            });
        }
        if !inserted.is_empty() {
            let len = plan.table.len() + inserted.len();
            sorted_indexes(inserted.iter().map(|&(idx, _)| idx), len)?;
            let mut inserted: Vec<(usize, u64)> = inserted
                .iter()
                .enumerate()
                .map(|(idx, &(at, _))| (at, NEW | (replaced.len() + idx) as u64))
                .collect();
            inserted.sort_unstable();
            let mut inserted = inserted.into_iter().peekable();
            let mut kept = std::mem::take(&mut plan.table).into_iter();
            plan.table = (0..len)
                .map_while(|idx| match inserted.next_if(|&(at, _)| at == idx) {
                    Some((_, entry)) => Some(entry),
                    None => kept.next(),
                })
                .collect();
        }
        if let Some(order) = order {
            if order.len() != plan.table.len() {
                return Err(FrameError::Invalid("the order has another length"));
            }
            sorted_indexes(order.iter().copied(), order.len())?;
            plan.table = order.iter().map(|&idx| plan.table[idx]).collect();
        }

        // Kinds of chunks cannot be mixed.
        let count_after = plan.table.len();
        let has_old = plan.table.iter().any(|&entry| !is_new(entry));
        let flags = old.header[FLAGS];
        let has_vlblocks = if kinds == [true; 2] {
            return Err(FrameError::Invalid("regular and VL-block chunks"));
        } else if !has_old {
            kinds[1]
        } else {
            // C also sets the flag if only the sizes of the chunks differ.
            let kept = plan.table.iter().find(|&&entry| !is_new(entry));
            let kept = kept.map_or(0, |entry| entry & !SHORT);
            let is_vlblocks = flags & FRAME_VL_BLOCKS != 0
                && is_stored(kept)
                && old.header_at(store, base, kept)?.vl_blocks();
            if kinds[usize::from(!is_vlblocks)] {
                return Err(FrameError::Invalid("regular and VL-block chunks"));
            }
            is_vlblocks
        };

        // Without a layout every chunk has to say its size.
        let new_size = |entry: u64| sizes[new_index(entry)];
        let stays_variable = match count {
            0 => flags & FRAME_VARIABLE_CHUNKS != 0,
            _ => chunksize == 0 && has_old,
        };
        let regular = if count_after == 0 || stays_variable {
            None
        } else {
            let size_of = |entry: u64, chunksize: i64| match entry {
                _ if is_new(entry) => new_size(entry),
                _ if entry & SHORT != 0 => last_size,
                _ => chunksize,
            };
            let fits = |chunksize: i64| {
                let (&last, others) = plan.table.split_last()?;
                let last = size_of(last, chunksize);
                ((1..=chunksize).contains(&last)
                    && others.iter().all(|&e| size_of(e, chunksize) == chunksize))
                .then(|| (chunksize, (others.len() as i64) * chunksize + last))
            };
            let first = match has_old {
                false => new_size(plan.table[0]),
                true => 0,
            };
            [chunksize, first]
                .into_iter()
                .filter(|&chunksize| chunksize > 0)
                .find_map(fits)
        };
        let old_total = match count {
            0 => 0,
            _ => old.nbytes,
        };
        let too_large = || FrameError::Invalid("too much data for a frame");
        let total = sizes
            .iter()
            .try_fold(0i64, |sum, &size| sum.checked_add(size));
        let added = total.ok_or_else(too_large)?;
        let (chunksize_after, nbytes) = match (part.target, regular) {
            (Some((header, _)), _) => (
                i64::from(i32::from_be_bytes(be(header, CHUNKSIZE))),
                i64::from_be_bytes(be(header, NBYTES)),
            ),
            (None, Some(sizes)) => sizes,
            (None, None) if count_after == 0 => (i64::from(old.chunksize), 0),
            (None, None) => (
                0,
                (old_total - removed_size)
                    .checked_add(added)
                    .ok_or_else(too_large)?,
            ),
        };
        if part.target.is_some() && nbytes == 0 {
            // There can be chunks without data, but C takes the frame for an empty one.
            plan.removed = old.by_place().to_vec();
            plan.table.clear();
            return Ok(plan);
        }
        if count_after > 0 && nbytes <= 0 {
            return Err(FrameError::NotInPlace("chunks, but no data"));
        }
        let is_regular =
            |chunksize: i64| (nbytes as u64).div_ceil(chunksize as u64) == count_after as u64;
        if chunksize_after < 0 && count_after > 0
            || chunksize_after > 0 && !is_regular(chunksize_after)
        {
            return Err(FrameError::Invalid("sizes that do not fit the chunks"));
        }

        // Special chunks have no known size any more, so they need a header and data.
        if count_after > 0 && chunksize_after == 0 {
            let mut bytes_left = REWRITE_LIMIT;
            for entry in &mut plan.table {
                let mark = *entry & !SHORT;
                if is_new(mark) || is_stored(mark) {
                    continue;
                }
                let size = match *entry & SHORT {
                    0 => chunksize,
                    _ => last_size,
                };
                bytes_left = bytes_left
                    .checked_sub(size as u64 + BLOSC_EXTENDED_HEADER_LENGTH as u64)
                    .ok_or(FrameError::NotInPlace("too many special chunks to store"))?;
                let chunk = old.special_chunk_of(mark, size)?;
                let stored = frame::stored_frame_chunk(&chunk, 0)?.unwrap_or_default();
                let bytes = Cow::Owned(stored.into_owned());
                *entry = NEW | (sizes.len() + plan.new.len()) as u64;
                plan.new.push(NewChunk::Stored { bytes, place: None });
            }
        }
        let made_from_specials = std::mem::take(&mut plan.new);
        for entry in &mut plan.table {
            *entry &= !SHORT;
        }

        let special_typesize = match chunksize_after > 0 {
            true => old.typesize() as usize,
            false => 0,
        };
        for (_, chunk) in news {
            let stored = frame::stored_frame_chunk(chunk, special_typesize)?;
            let special = || frame::special_offset_for_chunk(chunk, special_typesize);
            plan.new.push(match (stored, special()) {
                (Some(bytes), _) => NewChunk::Stored { bytes, place: None },
                (None, Some(mark)) => NewChunk::Special(mark),
                (None, None) => return Err(FrameError::Invalid("damaged chunk")),
            });
        }
        plan.new.extend(made_from_specials);
        if part.target.is_some() {
            return Ok(plan);
        }

        plan.header[NBYTES..NBYTES + 8].copy_from_slice(&nbytes.to_be_bytes());
        plan.header[CHUNKSIZE..CHUNKSIZE + 4]
            .copy_from_slice(&(chunksize_after as i32).to_be_bytes());
        let is_variable = chunksize_after == 0;
        let was_variable = flags & FRAME_VARIABLE_CHUNKS != 0;
        if count_after > 0 && (!has_old || is_variable != was_variable) {
            let mut flags = match is_variable || has_vlblocks {
                true => 0x10 | BLOSC2_VERSION_FRAME_FORMAT,
                false => 0x10 | BLOSC2_VERSION_FRAME_FORMAT_RC1,
            };
            if is_variable {
                flags |= FRAME_VARIABLE_CHUNKS;
            }
            if has_vlblocks {
                flags |= FRAME_VL_BLOCKS;
            }
            plan.header[FLAGS] = flags;
        }
        Ok(plan)
    }

    /// Whether chunks in `replaced` can be switched one after another, that is, whether all
    /// frames in between are as good as `self`, which is what `old` becomes in the end.
    pub fn can_be_split<S: Storage>(
        &self,
        store: &S,
        base: u64,
        old: &Version,
        replaced: &[(usize, Cow<'_, [u8]>)],
    ) -> Result<bool, FrameError> {
        if self.header.len() != old.header.len() {
            return Ok(false);
        }
        let first = old.offsets.iter().find(|&&offset| is_stored(offset));
        let has_vlblocks = match first {
            Some(&offset) if old.header[FLAGS] & FRAME_VL_BLOCKS != 0 => {
                old.header_at(store, base, offset)?.vl_blocks()
            }
            _ => false,
        };
        let chunksize = i64::from(old.chunksize.max(0));
        let last_size = old.nbytes - (old.offsets.len() as i64 - 1) * chunksize;
        for (idx, chunk) in replaced {
            let old_size = match idx + 1 == old.offsets.len() {
                true => last_size,
                false => chunksize,
            };
            let (size, is_vlblocks) = check_new_chunk(chunk)?;
            if is_vlblocks != has_vlblocks || (chunksize > 0 && size != old_size) {
                return Ok(false);
            }
        }
        Ok(true)
    }

    fn set_metadata(&mut self, edit: &MetadataEdit) -> Result<(), FrameError> {
        if edit.is_empty() {
            return Ok(());
        }
        if let Some(trailer) = &edit.trailer {
            let parsed = frame::parse_vlmetalayers(trailer, true)
                .map_err(|_| FrameError::Invalid("damaged trailer"))?;
            self.header[HAS_VLMETA] = match parsed.layers.is_empty() {
                true => 0xc2,
                false => 0xc3,
            };
            self.trailer = trailer.clone();
        }
        if edit.metalayers.is_empty() {
            return Ok(());
        }
        // This checks all positions that are used below.
        let layers = frame::parse_metalayers(&self.header).map_err(FrameError::Corrupt)?;
        let mut pos = HEADER_MIN + 7;
        for layer in layers {
            pos += 1 + layer.name.len() + 1;
            let content = i32::from_be_bytes(be(&self.header, pos)) as usize + 5;
            pos += 4;
            if let Some(new) = edit.metalayers.iter().find(|new| new.name == layer.name) {
                if new.content.len() != layer.content.len() {
                    return Err(FrameError::NotInPlace("a metalayer of another length"));
                }
                self.header[content..content + new.content.len()].copy_from_slice(&new.content);
            }
        }
        let after = frame::parse_metalayers(&self.header).map_err(FrameError::Corrupt)?;
        match edit.metalayers.iter().all(|new| after.contains(new)) {
            true => Ok(()),
            false => Err(FrameError::Invalid("no such metalayer")),
        }
    }
}
