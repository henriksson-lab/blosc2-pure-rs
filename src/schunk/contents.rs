//! The chunks of a schunk, and what is known about all of them together.

use super::*;
use std::collections::BTreeMap;
use std::ops::Range;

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
    /// No old chunk is left.
    is_all_new: bool,
}

/// Chunks whose sizes are read from a file in one step.
const HEADERS_AT_ONCE: usize = 4096;

/// Chunks of a frame in a file, as they were at one time. They stay readable as long as
/// this exists, or there is an error if somebody else has overwritten them.
pub(super) trait ChunkSource: Send + Sync + std::fmt::Debug {
    fn len(&self) -> usize;

    /// Compressed bytes of a chunk, which were checked like those of a new one.
    fn read(&self, idx: usize) -> Result<ChunkBytes, Error>;

    /// Chunks with the same place are the same one. `None` if the chunk takes no space.
    fn place(&self, idx: usize) -> Option<u64>;

    /// Header of a chunk, without reading the rest of it.
    fn read_header(&self, idx: usize) -> Result<ChunkHeader, Error>;

    /// The same for many chunks, if there is a faster way.
    fn read_headers(&self, chunks: Range<usize>) -> Result<Vec<ChunkHeader>, Error> {
        chunks.map(|idx| self.read_header(idx)).collect()
    }

    /// Like [`Self::read`], but it may leave out the blocks that `mask_of` sets. `reads`
    /// should do the reading.
    fn read_blocks(
        &self,
        idx: usize,
        mask_of: Option<&MaskOf<'_>>,
        reads: &dyn Reads,
    ) -> Result<StoredChunk<ChunkBytes>, Error> {
        let _ = (mask_of, reads);
        self.read(idx).map(StoredChunk::Whole)
    }
}

/// A chunk in memory, or one of a file that is read when it is used.
#[derive(Clone, Debug)]
enum Slot {
    Memory(ChunkBytes),
    Stored(Arc<dyn ChunkSource>, usize),
}

impl Default for Slot {
    fn default() -> Self {
        Self::Memory(ChunkBytes::default())
    }
}

impl Slot {
    fn read(&self) -> Result<ChunkBytes, Error> {
        match self {
            Self::Memory(chunk) => Ok(chunk.clone()),
            Self::Stored(source, idx) => source.read(*idx),
        }
    }

    fn read_blocks(
        &self,
        mask_of: Option<&MaskOf<'_>>,
        reads: &dyn Reads,
    ) -> Result<StoredChunk<ChunkBytes>, Error> {
        match self {
            Self::Memory(chunk) => Ok(StoredChunk::Whole(chunk.clone())),
            Self::Stored(source, idx) => source.read_blocks(*idx, mask_of, reads),
        }
    }

    fn header(&self) -> Result<ChunkHeader, Error> {
        match self {
            Self::Memory(chunk) => Ok(ChunkHeader::read(chunk)?),
            Self::Stored(source, idx) => source.read_header(*idx),
        }
    }
}

#[derive(Clone, Debug)]
enum Table {
    /// Any mixture, for schunks without a file.
    Slots(Vec<Slot>),
    /// All chunks of a frame. There is no list of them besides its index.
    Stored(Arc<dyn ChunkSource>),
    Changed(Changed),
}

/// Chunks of a frame, of which some have other ones in their place, and new ones behind them.
#[derive(Clone, Debug)]
struct Changed {
    source: Arc<dyn ChunkSource>,
    replaced: BTreeMap<usize, ChunkBytes>,
    added: Vec<ChunkBytes>,
}

impl Changed {
    fn slot(&self, idx: usize) -> Slot {
        let new = match idx.checked_sub(self.source.len()) {
            Some(idx) => Some(&self.added[idx]),
            None => self.replaced.get(&idx),
        };
        match new {
            Some(chunk) => Slot::Memory(chunk.clone()),
            None => Slot::Stored(self.source.clone(), idx),
        }
    }
}

impl Default for Table {
    fn default() -> Self {
        Self::Slots(Vec::new())
    }
}

/// The chunks as they are at one time. Changes go through [`Schunk::apply`], which
/// takes a copy first if somebody else uses the same ones.
#[derive(Clone, Default)]
pub(super) struct Contents {
    table: Table,
    totals: Totals,
    /// Number of chunks by uncompressed size, to know what they still have in common
    /// after a change. `None` if a frame only says that there are several sizes: to
    /// find them out would take the headers of all chunks.
    sizes: Option<BTreeMap<usize, usize>>,
    /// Where each chunk ends in the uncompressed data. Only for chunks of different sizes,
    /// and only once a slice needed it.
    ends: OnceLock<Vec<u64>>,
}

struct ChunkFacts {
    nbytes: usize,
    cbytes: usize,
    vlblocks: bool,
}

fn facts_of(chunk: &[u8]) -> Result<ChunkFacts, Error> {
    let vlblocks = ChunkHeader::read(chunk)?.vl_blocks();
    let (nbytes, cbytes, _) = compress::chunk_sizes(chunk)?;
    if cbytes != chunk.len() {
        return Err(Error::Chunk("Chunk truncated"));
    }
    Ok(ChunkFacts {
        nbytes,
        cbytes,
        vlblocks,
    })
}

impl Contents {
    pub(super) fn new(chunks: Vec<ChunkBytes>) -> Result<Self, Error> {
        let mut contents = Self {
            sizes: Some(BTreeMap::new()),
            ..Self::default()
        };
        let edit = ChunkEdit::insert(0, chunks);
        let after = contents.totals_after(&edit)?;
        contents.apply(&edit, after, None);
        Ok(contents)
    }

    /// All chunks of a frame. `regular_nbytes` is 0 as well if the sizes are not known, and
    /// then the sums can be wrong, as C leaves them so.
    pub(super) fn stored(source: Arc<dyn ChunkSource>, totals: Totals) -> Self {
        let mut sizes = BTreeMap::new();
        if totals.nchunks > 0 {
            sizes.insert(totals.last_nbytes, 1);
            *sizes.entry(totals.regular_nbytes).or_insert(0) += totals.nchunks - 1;
            sizes.retain(|_, count| *count > 0);
        }
        Self {
            table: Table::Stored(source),
            totals,
            sizes: (totals.nchunks <= 1 || totals.regular_nbytes > 0).then_some(sizes),
            ends: OnceLock::new(),
        }
    }

    pub(super) fn len(&self) -> usize {
        self.totals.nchunks
    }

    /// Compressed bytes of a chunk, from the file if they are there. Callers should do
    /// this once for each use.
    pub(super) fn chunk(&self, idx: usize) -> Result<ChunkBytes, Error> {
        if idx >= self.len() {
            return Err(OUT_OF_RANGE);
        }
        let chunk = match &self.table {
            Table::Slots(slots) => return slots[idx].read(),
            Table::Changed(chunks) => chunks.slot(idx).read()?,
            Table::Stored(source) => source.read(idx)?,
        };
        self.check_nbytes(idx, chunk.sizes()?.0)?;
        Ok(chunk)
    }

    /// Whether chunks have to be read from files.
    pub(super) fn is_stored(&self) -> bool {
        matches!(self.table, Table::Stored(_) | Table::Changed(_))
    }

    /// Like [`Self::chunk`], but blocks that `mask_of` sets may be missing.
    pub(super) fn chunk_blocks(
        &self,
        idx: usize,
        mask_of: Option<&MaskOf<'_>>,
        reads: &dyn Reads,
    ) -> Result<StoredChunk<ChunkBytes>, Error> {
        if idx >= self.len() {
            return Err(OUT_OF_RANGE);
        }
        let chunk = match &self.table {
            Table::Slots(slots) => return slots[idx].read_blocks(mask_of, reads),
            Table::Changed(chunks) => chunks.slot(idx).read_blocks(mask_of, reads)?,
            Table::Stored(source) => source.read_blocks(idx, mask_of, reads)?,
        };
        let nbytes = match &chunk {
            StoredChunk::Whole(chunk) => chunk.sizes()?.0,
            StoredChunk::Part(part) => part.nbytes(),
        };
        self.check_nbytes(idx, nbytes)?;
        Ok(chunk)
    }

    /// Positions of slices rely on this.
    fn check_nbytes(&self, idx: usize, nbytes: usize) -> Result<(), Error> {
        match self.known_nbytes(idx) {
            Some(known) if known != nbytes => Err(Error::Chunk("Chunk uncompressed size mismatch")),
            _ => Ok(()),
        }
    }

    /// A chunk after a change of these ones.
    pub(super) fn edited_chunk(&self, chunk: EditedChunk<'_>) -> Result<ChunkBytes, Error> {
        match chunk {
            EditedChunk::Old(idx) => self.chunk(idx),
            EditedChunk::New(chunk) => Ok(chunk.clone()),
        }
    }

    pub(super) fn chunk_header(&self, idx: usize) -> Result<ChunkHeader, Error> {
        if idx >= self.len() {
            return Err(OUT_OF_RANGE);
        }
        match &self.table {
            Table::Slots(slots) => slots[idx].header(),
            Table::Changed(chunks) => chunks.slot(idx).header(),
            Table::Stored(source) => source.read_header(idx),
        }
    }

    /// Uncompressed size of a chunk, if no header has to be read for that.
    fn known_nbytes(&self, idx: usize) -> Option<usize> {
        if self.totals.regular_nbytes > 0 {
            return Some(match idx + 1 == self.len() {
                true => self.totals.last_nbytes,
                false => self.totals.regular_nbytes,
            });
        }
        let ends = self.ends.get()?;
        let start = idx.checked_sub(1).map_or(0, |before| ends[before]);
        Some((ends[idx] - start) as usize)
    }

    /// Uncompressed size of a chunk.
    pub(super) fn chunk_nbytes(&self, idx: usize) -> Result<usize, Error> {
        if idx >= self.len() {
            return Err(OUT_OF_RANGE);
        }
        match self.known_nbytes(idx) {
            Some(nbytes) => Ok(nbytes),
            None => nbytes_in(&self.chunk_header(idx)?),
        }
    }

    /// Where each chunk ends in the uncompressed data. For chunks of different sizes, the
    /// first call reads all headers.
    pub(super) fn ends(&self) -> Result<&[u64], Error> {
        if let Some(ends) = self.ends.get() {
            return Ok(ends);
        }
        let mut ends = Vec::new();
        ends.try_reserve_exact(self.len())
            .map_err(|_| Error::OutOfMemory("Failed to allocate chunk positions"))?;
        let mut end = 0u64;
        let mut add = |nbytes: usize| {
            end += nbytes as u64;
            ends.push(end);
        };
        match &self.table {
            Table::Stored(source) if self.totals.regular_nbytes == 0 => {
                for start in (0..self.len()).step_by(HEADERS_AT_ONCE) {
                    let chunks = start..self.len().min(start + HEADERS_AT_ONCE);
                    for header in source.read_headers(chunks)? {
                        add(nbytes_in(&header)?);
                    }
                }
            }
            _ => {
                for idx in 0..self.len() {
                    add(self.chunk_nbytes(idx)?);
                }
            }
        }
        Ok(self.ends.get_or_init(|| ends))
    }

    /// The same chunks without any that are in a file.
    pub(super) fn in_memory(&self) -> Result<Self, Error> {
        // A small file can have the same chunk many times.
        let mut known = std::collections::HashMap::new();
        let mut slots = Vec::new();
        slots
            .try_reserve_exact(self.len())
            .map_err(|_| Error::OutOfMemory("Failed to allocate the list of chunks"))?;
        for idx in 0..self.len() {
            let slot = match &self.table {
                Table::Stored(source) => Slot::Stored(source.clone(), idx),
                Table::Changed(chunks) => chunks.slot(idx),
                Table::Slots(all) => all[idx].clone(),
            };
            let place = match &slot {
                Slot::Stored(source, idx) => source.place(*idx).map(|place| {
                    let address = Arc::as_ptr(source).cast::<()>() as usize;
                    (address, place)
                }),
                Slot::Memory(_) => None,
            };
            let chunk = match place.and_then(|place| known.get(&place)) {
                Some(chunk) => ChunkBytes::clone(chunk),
                None => self.chunk(idx)?,
            };
            if let Some(place) = place {
                known.insert(place, chunk.clone());
            }
            slots.push(Slot::Memory(chunk));
        }
        Ok(Self {
            table: Table::Slots(slots),
            ..self.clone()
        })
    }

    pub(super) fn totals(&self) -> &Totals {
        &self.totals
    }

    /// Whether the chunks are those of `source`.
    pub(super) fn is_of(&self, source: &Arc<dyn ChunkSource>) -> bool {
        matches!(&self.table, Table::Stored(own) if is_same_source(own, source))
    }

    /// What goes when a chunk is taken out. A damaged one can go, too, if its size is known.
    fn facts_of_old(&self, idx: usize) -> Result<ChunkFacts, Error> {
        let header = self.chunk_header(idx);
        let vlblocks = self.totals.vlblocks;
        let nbytes = match (self.known_nbytes(idx), &header) {
            (Some(nbytes), _) => nbytes,
            (None, Ok(header)) => nbytes_in(header)?,
            (None, Err(err)) => return Err(err.clone()),
        };
        let cbytes = header.map_or(0, |header| header.cbytes.max(0) as usize);
        Ok(ChunkFacts {
            nbytes,
            cbytes,
            vlblocks,
        })
    }

    /// Check a change, and find the totals after it by looking only at the chunks that
    /// come and go.
    pub(super) fn totals_after(&self, edit: &ChunkEdit) -> Result<TotalsAfter, Error> {
        let nchunks = edit.len_after(self.len())?;
        let Totals {
            mut nbytes,
            mut cbytes,
            ..
        } = self.totals;
        // C can leave a wrong one in a frame when the sizes of chunks change.
        if let Some(&end) = self.ends.get().and_then(|ends| ends.last()) {
            nbytes = i64::try_from(end).map_err(|_| Error::TooLarge("Schunk nbytes overflow"))?;
        }
        let mut sizes = BTreeMap::new();
        // Without any old chunk that stays, the kind can change, and all sizes are known.
        let stays = self.len() > edit.replaced.len() + edit.deleted.len();
        let gone = edit.replaced.iter().map(|&(idx, _)| idx);
        let gone = gone.chain(edit.deleted.iter().copied());
        if !stays {
            (nbytes, cbytes) = (0, 0);
        }
        for idx in gone.filter(|_| stays) {
            let old = self.facts_of_old(idx)?;
            // The totals of a frame can be wrong.
            nbytes = (nbytes - old.nbytes as i64).max(0);
            cbytes = (cbytes - old.cbytes as i64).max(0);
            *sizes.entry(old.nbytes).or_insert(0) -= 1;
        }
        let mut vlblocks = stays.then_some(self.totals.vlblocks);
        for (_, chunk) in edit.replaced.iter().chain(&edit.inserted) {
            let new = facts_of(chunk)?;
            nbytes = nbytes
                .checked_add(new.nbytes as i64)
                .ok_or(Error::TooLarge("Schunk nbytes overflow"))?;
            cbytes = cbytes
                .checked_add(new.cbytes as i64)
                .ok_or(Error::TooLarge("Schunk cbytes overflow"))?;
            if *vlblocks.get_or_insert(new.vlblocks) != new.vlblocks {
                return Err(Error::NotAllowed("Cannot mix regular and VL-block chunks"));
            }
            *sizes.entry(new.nbytes).or_insert(0) += 1;
        }
        let last = edit.last_after(self.len());
        let last_nbytes = |last| match last {
            Some(EditedChunk::New(chunk)) => Ok(chunk.sizes()?.0),
            Some(EditedChunk::Old(idx)) => self.chunk_nbytes(idx),
            None => Ok(0),
        };
        let none = BTreeMap::new();
        let old_sizes = match stays {
            true => self.sizes.as_ref(),
            false => Some(&none),
        };
        let (regular_nbytes, last_nbytes) = match old_sizes {
            Some(old) => match sizes_after(old, &sizes) {
                // All have the same size.
                [Some((size, _)), None, _] => (size, size),
                left => {
                    let last = last_nbytes(last)?;
                    (regular_nbytes(left, last), last)
                }
            },
            // Nobody else needs the size, so a damaged chunk may stay at the end.
            None => (0, last_nbytes(last).unwrap_or(0)),
        };
        Ok(TotalsAfter {
            totals: Totals {
                nchunks,
                nbytes,
                cbytes,
                regular_nbytes,
                last_nbytes,
                vlblocks: vlblocks.unwrap_or(false),
            },
            sizes,
            is_all_new: !stays,
        })
    }

    /// Change the bytes of a chunk without telling the totals, for tests of what looks at
    /// which chunks.
    #[cfg(test)]
    pub(super) fn damage(&mut self, idx: usize, change: impl FnOnce(&mut Vec<u8>)) {
        let mut bytes = self.chunk(idx).unwrap().into_vec();
        change(&mut bytes);
        self.slots()[idx] = Slot::Memory(bytes.into());
    }

    #[cfg(test)]
    pub(super) fn table_ptr(&self) -> *const () {
        match &self.table {
            Table::Slots(slots) => slots.as_ptr().cast(),
            Table::Stored(source) => Arc::as_ptr(source).cast(),
            Table::Changed(chunks) => Arc::as_ptr(&chunks.source).cast(),
        }
    }

    #[cfg(test)]
    pub(super) fn chunk_list(&self) -> Vec<ChunkBytes> {
        (0..self.len())
            .map(|idx| self.chunk(idx).unwrap())
            .collect()
    }

    fn slots(&mut self) -> &mut Vec<Slot> {
        let chunks = 0..self.totals.nchunks;
        match &self.table {
            Table::Slots(_) => {}
            Table::Stored(source) => {
                let slots = chunks.map(|idx| Slot::Stored(source.clone(), idx));
                self.table = Table::Slots(slots.collect());
            }
            Table::Changed(changed) => {
                self.table = Table::Slots(chunks.map(|idx| changed.slot(idx)).collect());
            }
        }
        match &mut self.table {
            Table::Slots(slots) => slots,
            _ => unreachable!(),
        }
    }

    /// Do a change without a list of all chunks, which would take long for very many of them.
    fn change_few(&mut self, edit: &ChunkEdit) -> bool {
        let len = self.len();
        let is_simple = edit.order.is_none()
            && edit.deleted.is_empty()
            && edit.inserted.first().is_none_or(|&(idx, _)| idx >= len);
        if let (true, Table::Stored(source)) = (is_simple, &self.table) {
            self.table = Table::Changed(Changed {
                source: source.clone(),
                replaced: BTreeMap::new(),
                added: Vec::new(),
            });
        }
        let (true, Table::Changed(chunks)) = (is_simple, &mut self.table) else {
            return false;
        };
        for (idx, chunk) in &edit.replaced {
            match idx.checked_sub(chunks.source.len()) {
                Some(idx) => chunks.added[idx] = chunk.clone(),
                None => _ = chunks.replaced.insert(*idx, chunk.clone()),
            }
        }
        let inserted = edit.inserted.iter();
        chunks
            .added
            .extend(inserted.map(|(_, chunk)| chunk.clone()));
        true
    }

    /// The change that makes these chunks from `base`, whose table is that of a frame or
    /// empty. No chunk may have moved in front of one that was before it.
    pub(super) fn edit_since(&self, base: &Self) -> Result<ChunkEdit, Error> {
        let base_source = match &base.table {
            Table::Stored(source) => Some(source),
            _ => None,
        };
        let is_base = |source: &Arc<dyn ChunkSource>| {
            base_source.is_some_and(|base| is_same_source(base, source))
        };
        let mut edit = ChunkEdit::default();
        match &self.table {
            Table::Stored(source) if is_base(source) => {}
            Table::Changed(chunks) if is_base(&chunks.source) => {
                let replaced = chunks.replaced.iter();
                edit.replaced = replaced.map(|(&idx, chunk)| (idx, chunk.clone())).collect();
                edit.inserted = (base.len()..).zip(chunks.added.iter().cloned()).collect();
            }
            _ => {
                // New chunks between two old ones first take the place of those that are gone.
                let mut next_old = 0;
                let mut new = Vec::new();
                let mut add = |new: &mut Vec<_>, gone: Range<usize>| {
                    let mut gone = gone;
                    for (idx, chunk) in new.drain(..) {
                        match gone.next() {
                            Some(old) => edit.replaced.push((old, chunk)),
                            None => edit.inserted.push((idx, chunk)),
                        }
                    }
                    edit.deleted.extend(gone);
                };
                for idx in 0..self.len() {
                    match self.slot(idx) {
                        Slot::Stored(source, old) if is_base(&source) && old >= next_old => {
                            add(&mut new, next_old..old);
                            next_old = old + 1;
                        }
                        other => new.push((idx, other.read()?)),
                    }
                }
                add(&mut new, next_old..base.len());
            }
        }
        Ok(edit)
    }

    fn slot(&self, idx: usize) -> Slot {
        match &self.table {
            Table::Slots(slots) => slots[idx].clone(),
            Table::Stored(source) => Slot::Stored(source.clone(), idx),
            Table::Changed(chunks) => chunks.slot(idx),
        }
    }

    /// All chunks were written to a file, from which they are read now.
    pub(super) fn move_to(&mut self, source: Arc<dyn ChunkSource>) {
        // A frame without data has no chunks.
        if source.len() == self.len() {
            self.table = Table::Stored(source);
        }
    }

    /// Do a change for which [`Self::totals_after`] was found. `source` has all chunks
    /// after it, if they were also written to a file.
    pub(super) fn apply(
        &mut self,
        edit: &ChunkEdit,
        after: TotalsAfter,
        source: Option<Arc<dyn ChunkSource>>,
    ) {
        if after.is_all_new {
            self.sizes = Some(BTreeMap::new());
        }
        if let Some(sizes) = &mut self.sizes {
            for (size, change) in after.sizes {
                let count = sizes.entry(size).or_insert(0);
                *count = count.saturating_add_signed(change);
                if *count == 0 {
                    sizes.remove(&size);
                }
            }
        }
        if let Some(ends) = self.ends.take() {
            if after.totals.regular_nbytes == 0 {
                self.ends = ends_after(ends, edit).into();
            }
        }
        let new = |chunks: &[(usize, ChunkBytes)]| -> Vec<Slot> {
            let chunks = chunks.iter();
            chunks
                .map(|(_, chunk)| Slot::Memory(chunk.clone()))
                .collect()
        };
        match source.filter(|source| source.len() == after.totals.nchunks) {
            Some(source) => self.table = Table::Stored(source),
            None if edit.is_empty() || self.change_few(edit) => {}
            None => edit.apply_to(self.slots(), new(&edit.replaced), new(&edit.inserted)),
        }
        self.totals = after.totals;
    }
}

/// Only looks at the address, as the rest of a pointer to a trait object can differ.
fn is_same_source(one: &Arc<dyn ChunkSource>, other: &Arc<dyn ChunkSource>) -> bool {
    std::ptr::addr_eq(Arc::as_ptr(one), Arc::as_ptr(other))
}

const OUT_OF_RANGE: Error = Error::OutOfRange("Chunk index out of range");

fn nbytes_in(header: &ChunkHeader) -> Result<usize, Error> {
    usize::try_from(header.nbytes).map_err(|_| Error::Invalid("Invalid chunk header"))
}

/// See [`Contents::ends`].
fn ends_after(mut ends: Vec<u64>, edit: &ChunkEdit) -> Vec<u64> {
    let nbytes = |chunk: &ChunkBytes| chunk.sizes().map_or(0, |(nbytes, _, _)| nbytes as u64);
    let new = |chunks: &[(usize, ChunkBytes)]| -> Vec<u64> {
        chunks.iter().map(|(_, chunk)| nbytes(chunk)).collect()
    };
    let start = |idx: usize| idx.checked_sub(1).map_or(0, |before| ends[before]);
    let same_size = |(idx, chunk): &(usize, ChunkBytes)| ends[*idx] - start(*idx) == nbytes(chunk);
    if !edit.changes_layout() && edit.replaced.iter().all(same_size) {
        return ends;
    }
    if edit.only_appends(ends.len()) {
        let mut end = start(ends.len());
        for nbytes in new(&edit.inserted) {
            end += nbytes;
            ends.push(end);
        }
        return ends;
    }
    let mut before = 0;
    for end in &mut ends {
        before = std::mem::replace(end, *end - before);
    }
    edit.apply_to(&mut ends, new(&edit.replaced), new(&edit.inserted));
    let mut last = 0;
    for end in &mut ends {
        last += *end;
        *end = last;
    }
    ends
}

/// The first three sizes that chunks have after a change, with their number.
fn sizes_after(
    old: &BTreeMap<usize, usize>,
    changes: &BTreeMap<usize, isize>,
) -> [Option<(usize, usize)>; 3] {
    let count = |size: usize| {
        let old = old.get(&size).copied().unwrap_or(0);
        old.saturating_add_signed(changes.get(&size).copied().unwrap_or(0))
    };
    let old = old.keys().filter(|size| !changes.contains_key(size));
    let mut found = old
        .chain(changes.keys())
        .map(|&size| (size, count(size)))
        .filter(|&(_, count)| count > 0);
    [found.next(), found.next(), found.next()]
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
            let old = contents.chunk_list();
            let expected = edit.chunks_after(len).map(|chunk| match chunk {
                EditedChunk::Old(idx) => old[idx].clone(),
                EditedChunk::New(chunk) => chunk.clone(),
            });
            let expected: Vec<_> = expected.collect();
            let after = contents.totals_after(&edit).unwrap();
            assert_eq!(after.totals, counted(&expected));
            contents.apply(&edit, after, None);
            assert!(contents.chunk_list() == expected);
            let sizes = contents.sizes.as_ref().unwrap();
            assert_eq!(sizes.values().sum::<usize>(), expected.len());
            if random(3) == 0 {
                contents.ends().unwrap();
            }
            if let Some(ends) = contents.ends.get() {
                let mut end = 0;
                let sums = expected.iter().map(|chunk| {
                    end += chunk.sizes().unwrap().0 as u64;
                    end
                });
                assert!(sums.eq(ends.iter().copied()));
            }
        }
    }

    #[test]
    fn wrong_changes_are_refused() {
        let vl = compress::compress_vl_blocks(&[b"abc"], &CParams::default()).unwrap();
        let vl = ChunkBytes::from(vl);
        let mut contents = Contents::new(vec![chunk(8), chunk(8)]).unwrap();
        const MIXED: Error = Error::NotAllowed("Cannot mix regular and VL-block chunks");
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
        contents.apply(&edit, after, None);
        // Nothing of the other kind is left then.
        let edit = ChunkEdit::replace(vec![(0, vl)]);
        assert!(contents.totals_after(&edit).unwrap().totals.vlblocks);
    }
}
