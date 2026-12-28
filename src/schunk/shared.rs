//! Chunks shared by an array and its B2ND views.

use super::*;

impl SharedChunksHandle {
    fn current_table(&self) -> Result<Arc<ChunkTable>, &'static str> {
        let shared = lock_recovering(&self.backing.state);
        if shared.outdated {
            return Err(VIEW_OUTDATED);
        }
        Ok(Arc::clone(&shared.table))
    }
}

/// Compressed chunks, cheap to copy. Entries and tables are never changed in
/// place while shared, so equal pointers mean equal chunks.
type ChunkTable = Vec<Arc<Vec<u8>>>;

/// Chunks shared by an array and its views.
///
/// Only one of them changes chunks or the attached frame at a time; see
/// [`WriterClaim`]. Readers just take the current table and never wait for a writer.
pub(super) struct SharedBacking {
    /// This lock only guards swapping the fields. Nothing is compressed,
    /// decompressed or written to disk while it is held.
    pub(super) state: Mutex<SharedChunks>,
    writer_done: Condvar,
}

pub(super) struct SharedChunks {
    pub(super) table: Arc<ChunkTable>,
    /// The viewed array inserted, deleted or reordered chunks and left. `table`
    /// stays as it was before, but views must not be used any longer.
    outdated: bool,
    /// Writers take turns in the order of their tickets.
    next_ticket: u64,
    current_ticket: u64,
}

impl SharedChunks {
    fn is_being_written(&self) -> bool {
        self.current_ticket != self.next_ticket
    }
}

thread_local! {
    /// Number of [`WriterClaim`]s of this thread.
    pub(super) static WRITER_CLAIMS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// The right to change shared chunks, given back on drop.
///
/// A thread with a claim never waits for another one, and neither do the worker
/// threads of this crate, which a writer may be waiting for. So writers cannot
/// wait for each other in a circle; callbacks that write get an error instead.
struct WriterClaim {
    backing: Arc<SharedBacking>,
}

impl WriterClaim {
    fn new(backing: Arc<SharedBacking>) -> Result<Self, &'static str> {
        let may_wait = WRITER_CLAIMS.get() == 0 && !compress::is_library_worker();
        let mut state = lock_recovering(&backing.state);
        if state.is_being_written() && !may_wait {
            return Err(BEING_CHANGED);
        }
        let ticket = state.next_ticket;
        state.next_ticket += 1;
        while state.current_ticket != ticket {
            state = backing
                .writer_done
                .wait(state)
                .unwrap_or_else(|poisoned| poisoned.into_inner());
        }
        drop(state);
        WRITER_CLAIMS.set(WRITER_CLAIMS.get() + 1);
        Ok(Self { backing })
    }
}

impl Drop for WriterClaim {
    fn drop(&mut self) {
        lock_recovering(&self.backing.state).current_ticket += 1;
        self.backing.writer_done.notify_all();
        WRITER_CLAIMS.set(WRITER_CLAIMS.get() - 1);
    }
}

/// Access of one schunk to [`SharedChunks`].
#[derive(Clone)]
pub(super) struct SharedChunksHandle {
    pub(super) backing: Arc<SharedBacking>,
    /// The chunks that [`Schunk::chunks`] was last known to be equal to. This
    /// tells apart direct edits of that vector and changes made by siblings.
    base: Arc<ChunkTable>,
    is_view: bool,
    /// Direct edits were published since the totals of the schunk were computed.
    edited: bool,
}

/// Shared backing taken out of a [`Schunk`] while its chunks are being changed.
pub(crate) struct DetachedChunks {
    handle: SharedChunksHandle,
    layout_changes: u64,
    _claim: WriterClaim,
}

const BEING_CHANGED: &str =
    "B2ND array is being changed: a callback cannot write to the array or its views";

const VIEW_OUTDATED: &str =
    "B2ND view is outdated: the viewed array changed its shape, or added, removed or reordered chunks";

/// Current shared chunks, and the ones that [`Schunk::chunks`] was last equal to.
pub(super) struct SharedTable {
    pub(super) table: Arc<ChunkTable>,
    pub(super) base: Arc<ChunkTable>,
}

impl SharedTable {
    /// Whether no sibling has changed the chunk. The one in [`Schunk::chunks`] is then
    /// the same, or a direct edit that takes its place.
    pub(super) fn is_own(&self, idx: usize) -> bool {
        match (self.table.get(idx), self.base.get(idx)) {
            (Some(current), Some(base)) => Arc::ptr_eq(current, base),
            _ => false,
        }
    }
}

fn chunks_from_table(table: &ChunkTable) -> Vec<Vec<u8>> {
    table.iter().map(|chunk| chunk.to_vec()).collect()
}

/// Hash for noticing edited chunks, see [`chunk_fingerprint`].
pub(super) type Fingerprint = [u64; 2];

/// Random numbers for [`chunk_fingerprint`], other ones in every process.
struct FingerprintKeys {
    /// One for each word of a block.
    words: [u64; FINGERPRINT_BLOCK / 8],
    /// Where the polynomials are evaluated.
    points: Fingerprint,
}

/// Bytes that [`chunk_fingerprint`] first reduces to 16.
const FINGERPRINT_BLOCK: usize = 1024;

impl FingerprintKeys {
    fn get() -> &'static Self {
        static KEYS: std::sync::OnceLock<FingerprintKeys> = std::sync::OnceLock::new();
        KEYS.get_or_init(|| {
            use std::hash::BuildHasher;
            // The only source of random numbers in the standard library.
            let random = std::collections::hash_map::RandomState::new();
            Self {
                words: std::array::from_fn(|idx| random.hash_one(idx)),
                points: std::array::from_fn(|idx| random.hash_one((idx, "point")) >> 4),
            }
        })
    }

    /// The hash NH of UMAC and VMAC. For any two different blocks of the same size,
    /// at most one of 2^64 choices of the keys gives the same result.
    #[inline(always)]
    fn hash_block(&self, block: &[u8]) -> u128 {
        let word = |at: usize| u64::from_le_bytes(block[at..at + 8].try_into().unwrap());
        let mut sum = 0u128;
        let mut at = 0;
        // Without `zip`, which is not inlined in builds without LTO.
        while at + 16 <= block.len() {
            let left = word(at).wrapping_add(self.words[at / 8]);
            let right = word(at + 8).wrapping_add(self.words[at / 8 + 1]);
            sum = sum.wrapping_add(u128::from(left) * u128::from(right));
            at += 16;
        }
        sum
    }
}

/// Hash for noticing chunks that were edited directly. It is never stored.
///
/// The hashes of all blocks are the coefficients of a polynomial modulo the prime
/// 2^61 - 1, which is evaluated at two random points. So no edit goes unnoticed for more
/// than a tiny part of the keys, about one of 2^64, whatever is edited.
pub(super) fn chunk_fingerprint(chunk: &[u8]) -> Fingerprint {
    #[cfg(test)]
    if SAME_FINGERPRINTS.get() {
        return [0; 2];
    }
    const PRIME: u64 = (1 << 61) - 1;
    let keys = FingerprintKeys::get();
    // Chunks of other lengths give polynomials with another first coefficient.
    let mut hash = [chunk.len() as u64; 2];
    let mut add = |block_hash: u128| {
        const PART: u64 = (1 << 43) - 1;
        let low = block_hash as u64;
        let middle = (block_hash >> 43) as u64;
        let high = (block_hash >> 86) as u64;
        for coefficient in [low & PART, middle & PART, high] {
            for (hash, point) in hash.iter_mut().zip(keys.points) {
                let product = u128::from(*hash) * u128::from(point) + u128::from(coefficient);
                let sum = (product as u64 & PRIME) + (product >> 61) as u64;
                *hash = if sum >= PRIME { sum - PRIME } else { sum };
            }
        }
    };
    let mut blocks = chunk.chunks_exact(FINGERPRINT_BLOCK);
    for block in &mut blocks {
        add(keys.hash_block(block));
    }
    let rest = blocks.remainder();
    if !rest.is_empty() {
        let mut padded = [0u8; FINGERPRINT_BLOCK];
        padded[..rest.len()].copy_from_slice(rest);
        add(keys.hash_block(&padded[..rest.len().next_multiple_of(16)]));
    }
    hash
}

impl Schunk {
    /// Copy this schunk so that both keep using the same chunks.
    pub(crate) fn clone_with_shared_chunks(&self) -> Result<Self, &'static str> {
        self.publish_direct_edits(None, false);
        let mut handle = lock_recovering(&self.shared_chunks)
            .get_or_insert_with(|| {
                let table = Arc::new(self.chunks.iter().cloned().map(Arc::new).collect());
                SharedChunksHandle {
                    backing: Arc::new(SharedBacking {
                        state: Mutex::new(SharedChunks {
                            table: Arc::clone(&table),
                            outdated: false,
                            next_ticket: 0,
                            current_ticket: 0,
                        }),
                        writer_done: Condvar::new(),
                    }),
                    base: table,
                    is_view: false,
                    edited: false,
                }
            })
            .clone();
        let table = handle.current_table()?;
        let mut cloned = self.detached_with_chunks(chunks_from_table(&table));
        if handle.edited || !Arc::ptr_eq(&table, &handle.base) {
            let _ = cloned.recompute_metadata_from_current_chunks();
        }
        handle.base = table;
        handle.is_view = true;
        handle.edited = false;
        cloned.shared_chunks = Mutex::new(Some(handle));
        Ok(cloned)
    }

    pub(super) fn shared_chunks_handle(&self) -> Option<SharedChunksHandle> {
        lock_recovering(&self.shared_chunks).clone()
    }

    /// Fail if this is a view of an array whose chunk layout changed since.
    pub(crate) fn check_not_outdated(&self) -> Result<(), &'static str> {
        match self.shared_chunks_handle() {
            Some(handle) => handle.current_table().map(|_| ()),
            None => Ok(()),
        }
    }

    pub(super) fn has_shared_chunks(&self) -> bool {
        lock_recovering(&self.shared_chunks).is_some()
    }

    /// Share direct edits of the public chunk vector with the siblings. Finding
    /// them takes a comparison, of just chunk `only` if that is given.
    ///
    /// A chunk that a sibling changed as well keeps the version of the sibling.
    /// Added or removed chunks are not looked at while a sibling is writing;
    /// `is_writer` tells that this schunk itself holds the [`WriterClaim`].
    pub(super) fn publish_direct_edits(&self, only: Option<usize>, is_writer: bool) {
        while let Some(seen) = self.shared_chunks_handle() {
            let same_len = self.chunks.len() == seen.base.len();
            let range = match only {
                _ if !same_len => 0..0,
                Some(idx) if idx < self.chunks.len() => idx..idx + 1,
                Some(_) => 0..0,
                None => 0..self.chunks.len(),
            };
            #[cfg(test)]
            COMPARED_CHUNKS.set(COMPARED_CHUNKS.get() + range.len());
            let edited: Vec<_> = range
                .filter(|&idx| *seen.base[idx] != self.chunks[idx])
                .map(|idx| (idx, Arc::new(self.chunks[idx].clone())))
                .collect();
            if same_len && edited.is_empty() {
                return;
            }

            let mut own = lock_recovering(&self.shared_chunks);
            let Some(handle) = own.as_mut() else {
                return;
            };
            if !Arc::ptr_eq(&handle.base, &seen.base) {
                // Another thread was faster.
                continue;
            }
            // Else `make_mut` below would copy the table.
            drop(seen);
            let mut shared = lock_recovering(&handle.backing.state);
            if shared.outdated {
                return;
            }
            if !same_len {
                if (shared.is_being_written() && !is_writer) || self.is_view_of_attached_frame() {
                    return;
                }
                // As if the chunks were added or removed by a method, unless
                // that would lose chunks written by a sibling.
                let current = shared.table.iter().zip(handle.base.iter());
                if current.into_iter().all(|(a, b)| Arc::ptr_eq(a, b)) {
                    shared.outdated = !handle.is_view;
                    drop(shared);
                    *own = None;
                }
                return;
            }
            for (idx, chunk) in edited {
                if Arc::ptr_eq(&shared.table[idx], &handle.base[idx]) {
                    Arc::make_mut(&mut shared.table)[idx] = Arc::clone(&chunk);
                    Arc::make_mut(&mut handle.base)[idx] = chunk;
                    handle.edited = true;
                }
            }
            return;
        }
    }

    /// Current shared chunks, or `None` when nothing is shared. Direct edits of
    /// chunk `only` are looked for like in [`Self::publish_direct_edits`].
    pub(super) fn shared_table(
        &self,
        only: Option<usize>,
    ) -> Result<Option<SharedTable>, &'static str> {
        self.stop_sharing_if_alone();
        // A comparison of all chunks would cost more than most reads.
        self.publish_direct_edits(only.or(Some(usize::MAX)), false);
        self.shared_chunks_handle()
            .map(|handle| {
                Ok(SharedTable {
                    table: handle.current_table()?,
                    base: handle.base,
                })
            })
            .transpose()
    }

    /// Whether no other schunk or thread uses the shared chunks, and they are the ones
    /// in [`Self::chunks`]. New users copy the handle under the lock of `own`.
    fn is_sole_user(own: &mut Option<SharedChunksHandle>) -> bool {
        own.as_mut().is_some_and(|handle| {
            // Also sees all that a view wrote before it was dropped.
            let Some(backing) = Arc::get_mut(&mut handle.backing) else {
                return false;
            };
            let shared = backing.state.get_mut();
            let shared = shared.unwrap_or_else(|poisoned| poisoned.into_inner());
            !handle.edited && !shared.outdated && Arc::ptr_eq(&shared.table, &handle.base)
        })
    }

    /// Drop the shared chunks after the last view is gone. Direct edits from before
    /// that are looked for once more, and keep them until the next change.
    fn stop_sharing_if_alone(&self) {
        if !Self::is_sole_user(&mut lock_recovering(&self.shared_chunks)) {
            return;
        }
        self.publish_direct_edits(None, false);
        let mut own = lock_recovering(&self.shared_chunks);
        if Self::is_sole_user(&mut own) {
            *own = None;
        }
    }

    /// Check that the chunks still have the layout they had when this schunk
    /// became a view.
    pub(crate) fn sync_shared_chunks(&self) -> Result<(), &'static str> {
        self.shared_table(None).map(|_| ())
    }

    /// Bring the public chunk vector up to date with the shared chunks. If there
    /// are any, the caller must hold the [`WriterClaim`].
    pub(super) fn sync_active_chunks_for_mutation(&mut self) -> Result<(), &'static str> {
        if !self.has_shared_chunks() {
            return Ok(());
        }
        self.publish_direct_edits(None, true);
        let Some(mut handle) = self.shared_chunks_handle() else {
            return self.recompute_metadata_from_current_chunks();
        };
        let table = handle.current_table()?;
        let mut changed = std::mem::take(&mut handle.edited);
        if self.chunks.len() != table.len() {
            self.chunks = chunks_from_table(&table);
            changed = true;
        } else {
            for (idx, chunk) in table.iter().enumerate() {
                if !Arc::ptr_eq(chunk, &handle.base[idx]) {
                    self.chunks[idx] = chunk.to_vec();
                    changed = true;
                }
            }
        }
        handle.base = table;
        self.shared_chunks = Mutex::new(Some(handle));
        if changed {
            self.recompute_metadata_from_current_chunks()?;
        }
        Ok(())
    }

    /// Start a change that siblings must not see before it is complete.
    ///
    /// Waits until no sibling is writing, loads the current shared chunks and
    /// detaches this schunk from the backing, so that the change works on private
    /// chunks without any lock. It ends with [`Self::publish_chunks`] or
    /// [`Self::reattach_chunks`], which must follow all writes to the frame.
    pub(crate) fn detach_chunks(&mut self) -> Result<Option<DetachedChunks>, &'static str> {
        // Without siblings there is nothing to share any more.
        let backing = lock_recovering(&self.shared_chunks)
            .as_ref()
            .filter(|handle| Arc::strong_count(&handle.backing) > 1)
            .map(|handle| Arc::clone(&handle.backing));
        let claim = backing.map(WriterClaim::new).transpose()?;
        self.sync_active_chunks_for_mutation()?;
        let handle = lock_recovering(&self.shared_chunks).take();
        Ok(handle.zip(claim).map(|(handle, claim)| DetachedChunks {
            handle,
            layout_changes: self.layout_changes,
            _claim: claim,
        }))
    }

    /// End a change started by [`Self::detach_chunks`] without publishing it.
    /// The chunks must be the same as before the change.
    pub(crate) fn reattach_chunks(&mut self, detached: Option<DetachedChunks>) {
        if let Some(detached) = detached {
            self.shared_chunks = Mutex::new(Some(detached.handle));
        }
    }

    /// End a change started by [`Self::detach_chunks`] and publish its chunks.
    ///
    /// After adding, removing or reordering chunks nothing is shared any more. A
    /// view becomes an array of its own; the views of any other array are outdated.
    pub(crate) fn publish_chunks(&mut self, detached: Option<DetachedChunks>) {
        let Some(mut detached) = detached else {
            return;
        };
        let handle = &mut detached.handle;
        if self.layout_changes != detached.layout_changes || self.chunks.len() != handle.base.len()
        {
            if !handle.is_view {
                lock_recovering(&handle.backing.state).outdated = true;
            }
            return;
        }
        let changed: Vec<_> = self
            .chunks
            .iter()
            .zip(handle.base.iter())
            .enumerate()
            .filter(|(_, (chunk, base))| ***base != **chunk)
            .map(|(idx, (chunk, _))| (idx, Arc::new(chunk.clone())))
            .collect();
        if !changed.is_empty() {
            let mut shared = lock_recovering(&handle.backing.state);
            // Other chunks may have got direct edits of a sibling meanwhile.
            let table = Arc::make_mut(&mut shared.table);
            let base = Arc::make_mut(&mut handle.base);
            for (idx, chunk) in changed {
                table[idx] = Arc::clone(&chunk);
                base[idx] = chunk;
            }
            // One table again, so that sharing can stop after the last view is gone.
            let mut pairs = table.iter().zip(base.iter());
            if pairs.all(|(current, base)| Arc::ptr_eq(current, base)) {
                handle.base = Arc::clone(&shared.table);
            }
        }
        self.reattach_chunks(Some(detached));
    }

    /// Run a chunk or frame mutation of a schunk with shared chunks.
    ///
    /// `mutation` must leave the chunks alone when it fails, which holds for
    /// everything that ends in one of the `commit_*` functions.
    pub(super) fn mutate_shared<T>(
        &mut self,
        mutation: impl FnOnce(&mut Self) -> Result<T, &'static str>,
    ) -> Result<T, &'static str> {
        let detached = self.detach_chunks()?;
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| mutation(self)));
        match result {
            Ok(Ok(value)) => {
                self.publish_chunks(detached);
                Ok(value)
            }
            Ok(Err(err)) => {
                self.reattach_chunks(detached);
                Err(err)
            }
            Err(panic) => {
                self.reattach_chunks(detached);
                std::panic::resume_unwind(panic)
            }
        }
    }

    /// The chunks as they are now, for reading without a lock: a postfilter or
    /// another thread may use the same backing. They include all direct edits, but
    /// siblings only get those of chunk `only` and of the chunks that are read.
    pub(crate) fn chunk_snapshot(
        &self,
        only: Option<usize>,
    ) -> Result<ChunkSnapshot<'_>, &'static str> {
        Ok(ChunkSnapshot {
            schunk: self,
            shared: self.shared_table(only)?,
        })
    }

    /// Current chunks, copied only if they are not simply `self.chunks`.
    pub(super) fn active_chunks(&self) -> Cow<'_, [Vec<u8>]> {
        self.publish_direct_edits(None, false);
        if let Some(handle) = self.shared_chunks_handle() {
            let table = Arc::clone(&lock_recovering(&handle.backing.state).table);
            return Cow::Owned(chunks_from_table(&table));
        }
        Cow::Borrowed(&self.chunks)
    }

    pub(super) fn active_chunks_snapshot(&self) -> Vec<Vec<u8>> {
        self.active_chunks().into_owned()
    }

    pub(super) fn active_chunks_len(&self) -> usize {
        // Only the length matters, so no chunk has to be compared.
        self.publish_direct_edits(Some(usize::MAX), false);
        self.shared_chunks_handle()
            .map_or(self.chunks.len(), |handle| handle.base.len())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schunk::test_util::*;

    #[test]
    fn test_shared_chunk_mutators_refresh_and_publish_backing() {
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_NOFILTER],
            ..Default::default()
        };
        let mut schunk = Schunk::new(cparams.clone(), DParams::default());
        schunk.append_buffer(&[1, 1]).unwrap();
        schunk.append_buffer(&[2, 2]).unwrap();
        let mut sibling = schunk.clone_with_shared_chunks().unwrap();

        sibling.update_chunk(0, &[9, 9]).unwrap();
        assert_eq!(schunk.decompress_chunk(0).unwrap(), vec![9, 9]);

        let mut replacement_source = Schunk::new(cparams, DParams::default());
        replacement_source.append_buffer(&[7, 7]).unwrap();
        schunk.chunks[1] = replacement_source.chunks[0].clone();
        schunk.update_chunk(0, &[8, 8]).unwrap();
        assert_eq!(sibling.decompress_chunk(0).unwrap(), vec![8, 8]);
        assert_eq!(sibling.decompress_chunk(1).unwrap(), vec![7, 7]);

        // A direct edit survives a sibling that writes another chunk first.
        schunk.chunks[1] = replacement_source.chunks[0].clone();
        sibling.update_chunk(1, &[6, 6]).unwrap();
        schunk.chunks[0] = replacement_source.chunks[0].clone();
        assert_eq!(schunk.decompress_chunk(1).unwrap(), vec![6, 6]);
        assert_eq!(schunk.decompress_chunk(0).unwrap(), vec![7, 7]);
        assert_eq!(sibling.decompress_chunk(0).unwrap(), vec![7, 7]);
    }

    #[test]
    fn test_reads_next_to_a_view_compare_only_their_chunks() {
        const NCHUNKS: usize = 20;
        let compressed = |data: &[u8]| {
            let mut schunk = Schunk::new(CParams::default(), DParams::default());
            schunk.append_buffer(data).unwrap();
            schunk.chunks.remove(0)
        };
        let compared = |read: &dyn Fn()| {
            COMPARED_CHUNKS.set(0);
            read();
            COMPARED_CHUNKS.get()
        };
        let mut schunk = Schunk::new(CParams::default(), DParams::default());
        for idx in 0..NCHUNKS {
            schunk.append_buffer(&[idx as u8; 40]).unwrap();
        }
        let view = schunk.clone_with_shared_chunks().unwrap();
        let read = || assert_eq!(schunk.get_slice(210, 40).unwrap()[29..31], [5, 6]);
        assert_eq!(compared(&read), 2);
        let read = || assert_eq!(schunk.decompress_chunk(5).unwrap(), [5; 40]);
        assert_eq!(compared(&read), 1);
        schunk.sync_shared_chunks().unwrap();

        // Reads of this schunk see direct edits at once, also of the size.
        schunk.chunks[3] = compressed(&[33; 50]);
        assert_eq!(schunk.get_slice(4 * 40, 10).unwrap(), [33; 10]);
        assert_eq!(view.decompress_chunk(3).unwrap(), [33; 50]);
        schunk.chunks[7] = compressed(&[77; 40]);
        schunk.decompress_chunk(8).unwrap();
        // Siblings do after a read of that chunk, or a change of any.
        assert_eq!(view.decompress_chunk(7).unwrap(), [7; 40]);
        schunk.update_chunk(8, &[88; 40]).unwrap();
        assert_eq!(view.decompress_chunk(7).unwrap(), [77; 40]);

        // All are compared once more after the last view is gone.
        schunk.chunks[9] = compressed(&[99; 45]);
        drop(view);
        schunk.decompress_chunk(0).unwrap();
        assert!(schunk.has_shared_chunks());
        let read = || assert_eq!(schunk.decompress_chunk(9).unwrap(), [99; 45]);
        assert_eq!(compared(&read), 1);
        schunk.update_chunk(0, &[0; 40]).unwrap();
        assert_eq!(schunk.nbytes, 40 * NCHUNKS as i64 + 10 + 5);
        drop(schunk.clone_with_shared_chunks().unwrap());
        let read = || assert_eq!(schunk.decompress_chunk(5).unwrap(), [5; 40]);
        assert_eq!(compared(&read), NCHUNKS);
        assert!(!schunk.has_shared_chunks());
        assert_eq!(compared(&read), 0);

        // What a view wrote before it was dropped is kept.
        let mut view = schunk.clone_with_shared_chunks().unwrap();
        view.update_chunk(5, &[55; 40]).unwrap();
        drop(view);
        let read = || assert_eq!(schunk.decompress_chunk(5).unwrap(), [55; 40]);
        assert!(compared(&read) <= 1);
        assert!(schunk.has_shared_chunks());

        // After a change of this schunk itself, sharing ends with the last view too.
        let view = schunk.clone_with_shared_chunks().unwrap();
        schunk.update_chunk(5, &[56; 40]).unwrap();
        assert_eq!(view.decompress_chunk(5).unwrap(), [56; 40]);
        drop(view);
        let read = || assert_eq!(schunk.decompress_chunk(5).unwrap(), [56; 40]);
        assert_eq!(compared(&read), NCHUNKS);
        assert!(!schunk.has_shared_chunks());
        assert_eq!(compared(&read), 0);
    }

    #[test]
    fn test_views_come_and_go_while_others_read() {
        let mut schunk = Schunk::new(CParams::default(), DParams::default());
        for idx in 0..8 {
            schunk.append_buffer(&[idx; 40]).unwrap();
        }
        for round in 0..200 {
            let schunk = &schunk.clone();
            let start = &std::sync::Barrier::new(4);
            std::thread::scope(|scope| {
                scope.spawn(move || {
                    start.wait();
                    for value in 0..round % 3 + 1 {
                        let mut view = schunk.clone_with_shared_chunks().unwrap();
                        view.update_chunk(1, &[value; 40]).unwrap();
                        drop(view);
                        assert_eq!(schunk.decompress_chunk(1).unwrap(), [value; 40]);
                    }
                });
                scope.spawn(move || {
                    start.wait();
                    for _ in 0..5 {
                        let view = schunk.clone_with_shared_chunks().unwrap();
                        assert_eq!(view.decompress_chunk(2).unwrap(), [2; 40]);
                    }
                });
                for idx in [3, 4] {
                    scope.spawn(move || {
                        start.wait();
                        for _ in 0..10 {
                            assert_eq!(schunk.decompress_chunk(idx).unwrap(), [idx as u8; 40]);
                        }
                    });
                }
            });
            assert_eq!(schunk.decompress_chunk(1).unwrap(), [round % 3; 40]);
        }
    }

    #[test]
    fn test_shared_chunk_stale_borrow_is_rejected() {
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_NOFILTER],
            ..Default::default()
        };
        let mut schunk = Schunk::new(cparams, DParams::default());
        schunk.append_buffer(&[1, 1]).unwrap();
        let mut sibling = schunk.clone_with_shared_chunks().unwrap();

        sibling.update_chunk(0, &[4, 4]).unwrap();

        assert_eq!(
            schunk.compressed_chunk_bytes(0),
            Err("Chunk backing changed; borrow a fresh Schunk view")
        );
        assert_eq!(
            compress::decompress_chunk(&schunk.compressed_chunk_bytes_owned(0).unwrap()).unwrap(),
            vec![4, 4]
        );
        let (chunk_len, chunk, needs_free) = blosc2_schunk_get_chunk(&schunk, 0);
        assert!(chunk_len > 0);
        assert!(needs_free);
        assert!(matches!(chunk.as_ref().unwrap(), Cow::Owned(_)));
        assert_eq!(
            compress::decompress_chunk(&chunk.unwrap()).unwrap(),
            vec![4, 4]
        );
        assert!(!schunk.lazychunk_for_c(0).unwrap().1);
        assert_eq!(schunk.decompress_chunk(0).unwrap(), vec![4, 4]);

        let detached = schunk.clone();
        assert_eq!(detached.nbytes, 2);
        sibling.update_chunk(0, &[6, 6]).unwrap();
        assert_eq!(detached.decompress_all().unwrap(), [4, 4]);

        // Slices follow chunk sizes that a sibling changed.
        for len in [5usize, 1] {
            let data: Vec<u8> = (1..=len as u8).collect();
            sibling.update_chunk(0, &data).unwrap();
            assert_eq!(schunk.get_slice(len - 1, 1).unwrap(), [len as u8]);
            assert!(schunk.get_slice(len - 1, 2).is_err());
            assert_eq!(schunk.chunk_range_for_byte_slice(0, len), Ok(0..1));
            let mut dest = vec![0; len];
            let code = blosc2_schunk_get_slice_buffer(&schunk, 0, len, &mut dest);
            assert_eq!(code, BLOSC2_ERROR_SUCCESS);
            assert_eq!(dest, data);
        }
    }

    #[test]
    fn test_shared_chunk_validation_uses_active_backing() {
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_NOFILTER],
            ..Default::default()
        };
        let mut schunk = Schunk::new(cparams.clone(), DParams::default());
        schunk.append_vlblocks(&[&[1u8, 2], &[3, 4]]).unwrap();
        let mut sibling = schunk.clone_with_shared_chunks().unwrap();

        let mut regular_source = Schunk::new(cparams, DParams::default());
        regular_source.append_buffer(&[9u8, 9]).unwrap();

        assert_eq!(
            sibling.append_chunk(&regular_source.chunks[0]),
            Err("Cannot mix regular and VL-block chunks")
        );
        assert_eq!(sibling.decompress_vlblock(0, 1).unwrap(), vec![3, 4]);
    }

    /// Also over the end of a block, and in the part after the last whole one.
    #[test]
    fn fingerprints_differ_for_all_pairs_of_flipped_bits() {
        let chunk = mixed_data(FINGERPRINT_BLOCK + 8 * 9 + 5);
        let fingerprint = chunk_fingerprint(&chunk);
        let mut edited = chunk.clone();
        for word in [0, 1, 7, FINGERPRINT_BLOCK / 8 - 2, FINGERPRINT_BLOCK / 8] {
            for distance in [0, 1, 2, 4, 8] {
                for (one, two) in (0..64).flat_map(|one| (0..64).map(move |two| (one, two))) {
                    if distance == 0 && one >= two {
                        continue;
                    }
                    for bit in [word * 64 + one, (word + distance) * 64 + two] {
                        edited[bit / 8] ^= 1 << (bit % 8);
                    }
                    let what = (word, distance, one, two);
                    assert_ne!(chunk_fingerprint(&edited), fingerprint, "{what:?}");
                    edited.copy_from_slice(&chunk);
                }
            }
        }
        for bit in 0..chunk.len() * 8 {
            edited[bit / 8] ^= 1 << (bit % 8);
            assert_ne!(chunk_fingerprint(&edited), fingerprint, "{bit}");
            edited[bit / 8] ^= 1 << (bit % 8);
        }
        let zeros = [0; 3 * FINGERPRINT_BLOCK];
        let all: std::collections::HashSet<_> = (0..=zeros.len())
            .map(|len| chunk_fingerprint(&zeros[..len]))
            .collect();
        assert_eq!(all.len(), zeros.len() + 1);
    }
}
