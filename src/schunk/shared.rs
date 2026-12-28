//! The chunks behind a schunk, which an array shares with its B2ND views.

use super::*;

/// Chunks of an array and its views, and the frame that all of them write to.
///
/// Only one of them makes changes at a time; see [`WriterClaim`]. Readers just take
/// the current [`Contents`] and never wait for a writer.
pub(super) struct Backing {
    /// This lock only guards the fields. Nothing is compressed, decompressed or
    /// written to disk while it is held.
    pub(super) state: Mutex<BackingState>,
    writer_done: Condvar,
}

pub(super) struct BackingState {
    pub(super) contents: Arc<Contents>,
    /// Counts changes of `contents`.
    changes: u64,
    /// The viewed array inserted, deleted or reordered chunks and left. `contents`
    /// stay as they were before, but views must not be used any longer.
    outdated: bool,
    /// What the attached frame was last seen to be like.
    stored: Option<Arc<StoredFrame>>,
    /// Metadata of the array for the frame, which views leave alone. Only kept while
    /// an attached array may have views.
    metadata: Option<Arc<OwnedMetadata>>,
    /// Writers take turns in the order of their tickets.
    next_ticket: u64,
    current_ticket: u64,
}

impl BackingState {
    fn is_being_written(&self) -> bool {
        self.current_ticket != self.next_ticket
    }
}

impl Backing {
    pub(super) fn new(contents: Arc<Contents>, stored: Option<Arc<StoredFrame>>) -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(BackingState {
                contents,
                changes: 0,
                outdated: false,
                stored,
                metadata: None,
                next_ticket: 0,
                current_ticket: 0,
            }),
            writer_done: Condvar::new(),
        })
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
pub(crate) struct WriterClaim {
    backing: Arc<Backing>,
}

impl WriterClaim {
    fn new(backing: Arc<Backing>) -> Result<Self, &'static str> {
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

const BEING_CHANGED: &str =
    "B2ND array is being changed: a callback cannot write to the array or its views";

const VIEW_OUTDATED: &str =
    "B2ND view is outdated: the viewed array changed its shape, or added, removed or reordered chunks";

impl Schunk {
    /// Copy this schunk so that both keep using the same chunks.
    pub(crate) fn clone_with_shared_chunks(&self) -> Result<Self, &'static str> {
        self.check_not_outdated()?;
        let mut view = Self {
            is_view: true,
            ..self.with_backing(Arc::clone(&self.backing))
        };
        view.follow_siblings()?;
        if self.attached_frame.is_some() {
            let metadata = Some(Arc::new(self.metadata().owned()));
            lock_recovering(&self.backing.state).metadata = metadata;
        }
        Ok(view)
    }

    /// The present chunks. An error if this is a view of an array whose chunk layout
    /// changed since.
    pub(super) fn contents(&self) -> Result<Arc<Contents>, &'static str> {
        let state = lock_recovering(&self.backing.state);
        match state.outdated {
            true => Err(VIEW_OUTDATED),
            false => Ok(Arc::clone(&state.contents)),
        }
    }

    /// [`Self::contents`], or what they were before this view was outdated.
    pub(super) fn last_contents(&self) -> Arc<Contents> {
        Arc::clone(&lock_recovering(&self.backing.state).contents)
    }

    /// The attached frame as it was last written or read.
    pub(super) fn stored_frame(&self) -> Option<Arc<StoredFrame>> {
        lock_recovering(&self.backing.state).stored.clone()
    }

    pub(super) fn set_stored_frame(&self, stored: StoredFrame) {
        lock_recovering(&self.backing.state).stored = Some(Arc::new(stored));
    }

    /// Metadata of the frame for changes through a view.
    pub(super) fn viewed_metadata(&self) -> Option<Arc<OwnedMetadata>> {
        lock_recovering(&self.backing.state).metadata.clone()
    }

    /// Fail if this is a view of an array whose chunk layout changed since.
    pub(crate) fn check_not_outdated(&self) -> Result<(), &'static str> {
        self.contents().map(|_| ())
    }

    /// Whether an array or a view uses the same chunks.
    pub(super) fn has_siblings(&self) -> bool {
        Arc::strong_count(&self.backing) > 1
    }

    /// Whether no sibling has changed chunks since this schunk last followed them.
    pub(super) fn is_current(&self) -> bool {
        lock_recovering(&self.backing.state).changes == self.seen_changes
    }

    /// Take over the totals after changes by siblings.
    fn follow_siblings(&mut self) -> Result<(), &'static str> {
        let state = lock_recovering(&self.backing.state);
        if state.outdated {
            return Err(VIEW_OUTDATED);
        }
        if state.changes == self.seen_changes {
            return Ok(());
        }
        let (changes, totals) = (state.changes, *state.contents.totals());
        drop(state);
        self.seen_changes = changes;
        self.set_totals(&totals);
        (self.chunksize, self.variable_chunks) =
            ChunksizeRule::Derived.chunksize_after(self.chunksize, false, &totals);
        self.read_from = None;
        self.borrowed_frame = None;
        Ok(())
    }

    /// Start a change. Waits until no sibling is writing, and keeps others from doing
    /// so until the claim is dropped. The change itself is one [`Self::apply`], and
    /// siblings see nothing of it before.
    ///
    /// Without siblings there is nothing to claim.
    pub(crate) fn begin_write(&mut self) -> Result<Option<WriterClaim>, &'static str> {
        let claim = match self.has_siblings() {
            true => Some(WriterClaim::new(Arc::clone(&self.backing))?),
            false => None,
        };
        self.follow_siblings()?;
        Ok(claim)
    }

    /// Put a change in place for this schunk and its siblings. Nothing can fail here.
    ///
    /// With another layout or shape nothing is shared any more. A view becomes an
    /// array of its own; the views of any other array are outdated.
    pub(super) fn publish(
        &mut self,
        edit: &ChunkEdit,
        after: TotalsAfter,
        is_new_layout: bool,
        stored: Option<StoredFrame>,
    ) {
        let stored = stored.map(Arc::new);
        let mut state = lock_recovering(&self.backing.state);
        // Writers without siblings have no claim.
        if is_new_layout && state.is_being_written() {
            let mut contents = Arc::clone(&state.contents);
            drop(state);
            Arc::make_mut(&mut contents).apply(edit, after);
            let old = std::mem::replace(&mut self.backing, Backing::new(contents, stored));
            if !self.is_view {
                lock_recovering(&old.state).outdated = true;
            }
            self.is_view = false;
            self.seen_changes = 0;
            return;
        }
        if !edit.is_empty() {
            if Arc::strong_count(&state.contents) > 1 {
                // A reader has them, or a copy of this schunk. Copy the table without
                // the lock; nobody else changes it.
                let mut contents = Arc::clone(&state.contents);
                drop(state);
                Arc::make_mut(&mut contents).apply(edit, after);
                state = lock_recovering(&self.backing.state);
                state.contents = contents;
            } else {
                Arc::make_mut(&mut state.contents).apply(edit, after);
            }
            state.changes += 1;
            self.seen_changes = state.changes;
        }
        if stored.is_some() {
            state.stored = stored;
        }
        if !self.is_view && state.metadata.is_some() {
            // Finding it out takes the lock, too.
            drop(state);
            let siblings = self.has_siblings();
            let metadata = siblings.then(|| Arc::new(self.metadata().owned()));
            lock_recovering(&self.backing.state).metadata = metadata;
        }
    }

    /// The chunks as they are now, for reading without a lock: a postfilter or
    /// another thread may use the same backing.
    pub(crate) fn chunk_snapshot(&self) -> Result<ChunkSnapshot<'_>, &'static str> {
        Ok(ChunkSnapshot {
            schunk: self,
            contents: self.contents()?,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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

        let chunk = compress::compress_chunk(&[7, 7], &cparams).unwrap();
        schunk.replace_compressed_chunk(1, &chunk).unwrap();
        assert_eq!(sibling.decompress_chunk(1).unwrap(), vec![7, 7]);
        sibling.update_chunk(1, &[6, 6]).unwrap();
        assert_eq!(schunk.decompress_chunk(1).unwrap(), vec![6, 6]);
        assert!(schunk.has_siblings());
        drop(sibling);
        assert!(!schunk.has_siblings());
        assert_eq!(schunk.decompress_all().unwrap(), [9, 9, 6, 6]);
    }

    /// A change copies the table of the chunks only if a reader or a copy still has it.
    #[test]
    fn changes_next_to_views_do_not_copy_the_table() {
        let mut schunk = Schunk::new(CParams::default(), DParams::default());
        for idx in 0..20u8 {
            schunk.append_buffer(&[idx; 40]).unwrap();
        }
        let table = |schunk: &Schunk| schunk.last_contents().chunks().as_ptr();
        let before = table(&schunk);
        let mut view = schunk.clone_with_shared_chunks().unwrap();
        view.update_chunk(5, &[55; 40]).unwrap();
        schunk.set_slice(10, &[1; 100]).unwrap();
        assert_eq!(table(&view), before);

        let kept = schunk.chunk_snapshot().unwrap();
        view.update_chunk(6, &[66; 40]).unwrap();
        assert_ne!(table(&view), before);
        assert_eq!(kept.contents.chunks().as_ptr(), before);
        assert_eq!(kept.unmasked_reader().read(6).unwrap()[..], [6; 40]);
        assert_eq!(schunk.decompress_chunk(6).unwrap(), [66; 40]);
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
            compress::decompress_chunk(&schunk.chunk(0).unwrap()).unwrap(),
            vec![4, 4]
        );
        let (chunk_len, chunk, needs_free) = blosc2_schunk_get_chunk(&schunk, 0);
        assert!(chunk_len > 0);
        assert!(needs_free);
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
            sibling.append_chunk(&regular_source.stored_chunks()[0]),
            Err("Cannot mix regular and VL-block chunks")
        );
        assert_eq!(sibling.decompress_vlblock(0, 1).unwrap(), vec![3, 4]);
    }
}
