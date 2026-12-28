//! The chunks behind a schunk, which an array shares with its B2ND views.

use super::*;
use crate::b2nd::{array_meta, B2ndMeta};

/// Chunks of an array and its views, and the frame that all of them write to.
///
/// Only one of them makes changes at a time; see [`WriterClaim`]. Readers just take
/// the current [`Contents`] and never wait for a writer.
pub(super) struct Backing {
    /// This lock only guards the fields. Nothing is compressed, decompressed or
    /// written to disk while it is held.
    pub(super) state: Mutex<BackingState>,
    /// Of these siblings. A contiguous frame has its own.
    turns: Arc<WriterTurns>,
}

pub(super) struct BackingState {
    pub(super) contents: Arc<Contents>,
    /// Counts changes of `contents`.
    changes: u64,
    /// The viewed array inserted, deleted or reordered chunks and left. `contents`
    /// stay as they were before, but views must not be used any longer.
    outdated: bool,
    /// What the attached frame was last seen to be like.
    stored: Option<Stored>,
    /// Counts how often the frame was read again because somebody else changed it.
    refreshes: u64,
    /// Metadata of the array for the frame, which views leave alone. Only kept while
    /// an attached array may have views.
    metadata: Option<Arc<OwnedMetadata>>,
}

impl Backing {
    pub(super) fn new(contents: Arc<Contents>, stored: Option<Stored>) -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(BackingState {
                contents,
                changes: 0,
                outdated: false,
                stored,
                refreshes: 0,
                metadata: None,
            }),
            turns: Arc::default(),
        })
    }
}

/// Writers take turns in the order of their tickets.
#[derive(Debug, Default)]
pub(super) struct WriterTurns {
    tickets: Mutex<Tickets>,
    writer_done: Condvar,
}

#[derive(Debug, Default)]
struct Tickets {
    next: u64,
    current: u64,
}

impl WriterTurns {
    /// Shared by all that have a frame of this file attached. Nobody changes the frame
    /// between the time when one of them reads its present version and writes the new one.
    /// Other names of the file have turns of their own; those writers may get an error.
    pub(super) fn of_file(path: &Path) -> Arc<Self> {
        static TURNS: Mutex<std::collections::BTreeMap<PathBuf, Weak<WriterTurns>>> =
            Mutex::new(std::collections::BTreeMap::new());
        let path = path.canonicalize().unwrap_or_else(|_| path.to_path_buf());
        let mut all = lock_recovering(&TURNS);
        if let Some(turns) = all.get(&path).and_then(Weak::upgrade) {
            return turns;
        }
        // Now and then, so that it takes no time for many files.
        if all.len().is_power_of_two() {
            all.retain(|_, turns| turns.strong_count() > 0);
        }
        let turns = Arc::default();
        all.insert(path, Arc::downgrade(&turns));
        turns
    }
}

thread_local! {
    /// Number of [`WriterClaim`]s of this thread.
    pub(super) static WRITER_CLAIMS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// The right to change shared chunks or a frame file, given back on drop.
///
/// A thread with a claim never waits for another one, and neither do the worker
/// threads of this crate, which a writer may be waiting for. So writers cannot
/// wait for each other in a circle; callbacks that write get an error instead.
pub(crate) struct WriterClaim {
    turns: Arc<WriterTurns>,
}

impl WriterClaim {
    fn new(turns: Arc<WriterTurns>) -> Result<Self, &'static str> {
        let may_wait = WRITER_CLAIMS.get() == 0 && !compress::is_library_worker();
        let mut tickets = lock_recovering(&turns.tickets);
        if tickets.current != tickets.next && !may_wait {
            return Err(BEING_CHANGED);
        }
        let ticket = tickets.next;
        tickets.next += 1;
        while tickets.current != ticket {
            tickets = turns
                .writer_done
                .wait(tickets)
                .unwrap_or_else(|poisoned| poisoned.into_inner());
        }
        drop(tickets);
        WRITER_CLAIMS.set(WRITER_CLAIMS.get() + 1);
        Ok(Self { turns })
    }
}

impl Drop for WriterClaim {
    fn drop(&mut self) {
        lock_recovering(&self.turns.tickets).current += 1;
        self.turns.writer_done.notify_all();
        WRITER_CLAIMS.set(WRITER_CLAIMS.get() - 1);
    }
}

const BEING_CHANGED: &str =
    "B2ND array is being changed: a callback cannot write to the array, its views or its file";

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
    pub(super) fn stored_frame(&self) -> Option<Stored> {
        lock_recovering(&self.backing.state).stored.clone()
    }

    pub(super) fn set_stored_frame(&self, stored: Stored) {
        lock_recovering(&self.backing.state).stored = Some(stored);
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
        let refreshed = match state.refreshes == self.seen_refreshes || self.is_view {
            true => None,
            false => state.metadata.clone(),
        };
        self.seen_refreshes = state.refreshes;
        let (changes, totals) = (state.changes, *state.contents.totals());
        drop(state);
        self.seen_changes = changes;
        self.set_totals(&totals);
        (self.chunksize, self.variable_chunks) =
            ChunksizeRule::Derived.chunksize_after(self.chunksize, false, &totals);
        if let Some(metadata) = refreshed {
            // A view did it, whose metalayers are not those of the frame.
            let layers = metadata.layers.clone();
            (self.metalayers, self.vlmetalayers, self.vlmetalayer_encoded) = layers;
        }
        self.read_from = None;
        self.borrowed_frame = None;
        Ok(())
    }

    /// Start a change. Waits until no sibling is writing, and keeps others from doing
    /// so until the claim is dropped. The change itself is one [`Self::apply`], and
    /// siblings see nothing of it before.
    ///
    /// Without siblings or a contiguous frame there is nothing to claim. If somebody else
    /// changed the frame in the file, its present version is read first, so the change
    /// adds to theirs. Within this process nobody else can do so until the claim is
    /// dropped. If another process does, the change gives an error.
    pub(crate) fn begin_write(&mut self) -> Result<Option<WriterClaim>, &'static str> {
        let turns = match self.stored_frame() {
            Some(Stored::InPlace(frame)) => Some(frame.turns()),
            _ => self.has_siblings().then(|| self.backing.turns.clone()),
        };
        let claim = turns.map(WriterClaim::new).transpose()?;
        self.follow_siblings()?;
        self.follow_file()?;
        Ok(claim)
    }

    /// Go on with the present version of an attached frame if somebody else changed it,
    /// like another process or another handle of the same file. Tells whether that is so.
    ///
    /// Every change does this first. Reading does not: it goes on with the version that
    /// this schunk knows, or gives an error once its chunks are overwritten, which only
    /// other processes do.
    ///
    /// Parameters that were set here stay, and metalayers come from the file. B2ND views
    /// follow if the array kept its shape, and are outdated otherwise. Sparse frames are not
    /// refreshed yet.
    pub fn refresh(&mut self) -> Result<bool, &'static str> {
        let before = match self.stored_frame() {
            Some(Stored::InPlace(frame)) => frame,
            _ => return Ok(false),
        };
        let _claim = self.begin_write()?;
        Ok(match self.stored_frame() {
            Some(Stored::InPlace(frame)) => !frame.is_same_version(&before),
            _ => true,
        })
    }

    /// Changes whenever [`Self::refresh`] or a change finds another version in the file.
    pub(crate) fn refreshes(&self) -> u64 {
        self.seen_refreshes
    }

    fn follow_file(&mut self) -> Result<(), &'static str> {
        let Some(Stored::InPlace(old)) = self.stored_frame() else {
            return Ok(());
        };
        let Some(frame) = old.refreshed()? else {
            return Ok(());
        };
        let fresh = Self::from_contiguous_file(&frame)
            .map_err(|_| "Somebody else changed the frame, and it cannot be read now")?;
        if fresh.cparams.typesize != self.cparams.typesize {
            return Err("Somebody else put a frame with another typesize in the file");
        }
        let contents = fresh.last_contents();
        let layers = (
            fresh.metalayers.clone(),
            fresh.vlmetalayers.clone(),
            fresh.vlmetalayer_encoded.clone(),
        );
        let viewed = self.viewed_metadata();
        let is_same_shape = {
            let viewed = viewed.as_ref().filter(|_| self.is_view);
            let old = viewed.map_or(&self.metalayers, |viewed| &viewed.layers.0);
            let old = array_meta(old, &self.cparams);
            let new = array_meta(&layers.0, &self.cparams);
            if let Some(old) = &old {
                let is_same_grid = |new: &B2ndMeta| {
                    new.chunkshape == old.chunkshape && new.blockshape == old.blockshape
                };
                if !new.as_ref().is_some_and(is_same_grid) {
                    return Err("Somebody else put another array in the frame file");
                }
            }
            contents.len() == self.last_contents().len()
                && fresh.chunksize == self.current_chunksize().0
                && old.map(|meta| meta.shape) == new.map(|meta| meta.shape)
        };
        if !is_same_shape && self.is_view_of_attached_frame() {
            return Err(VIEW_OUTDATED);
        }
        let totals = *contents.totals();
        let viewed = viewed.map(|viewed| Arc::new(viewed.with_layers(layers.clone())));
        let is_shared = !is_same_shape && self.has_siblings();
        let backing = Arc::clone(&self.backing);
        let mut state = lock_recovering(&backing.state);
        if !is_shared {
            state.contents = contents;
            state.stored = Some(Stored::InPlace(frame));
            state.metadata = viewed;
            state.changes += 1;
            state.refreshes += 1;
            (self.seen_changes, self.seen_refreshes) = (state.changes, state.refreshes);
        } else {
            state.outdated = true;
            drop(state);
            self.backing = Backing::new(contents, Some(Stored::InPlace(frame)));
            self.seen_changes = 0;
            self.seen_refreshes += 1;
            lock_recovering(&self.backing.state).refreshes = self.seen_refreshes;
        }
        self.set_totals(&totals);
        (self.chunksize, self.variable_chunks) = (fresh.chunksize, fresh.variable_chunks);
        if !self.is_view {
            (self.metalayers, self.vlmetalayers, self.vlmetalayer_encoded) = layers;
        }
        Ok(())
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
        stored: Option<Stored>,
    ) {
        let source = match &stored {
            Some(Stored::InPlace(frame)) => Some(frame.source()),
            _ => None,
        };
        let mut state = lock_recovering(&self.backing.state);
        if is_new_layout && self.has_siblings() {
            let mut contents = Arc::clone(&state.contents);
            drop(state);
            Arc::make_mut(&mut contents).apply(edit, after, source);
            let old = std::mem::replace(&mut self.backing, Backing::new(contents, stored));
            if !self.is_view {
                lock_recovering(&old.state).outdated = true;
            }
            self.is_view = false;
            self.seen_changes = 0;
            lock_recovering(&self.backing.state).refreshes = self.seen_refreshes;
            return;
        }
        // The chunks can be somewhere else after a change of metadata, too.
        if !edit.is_empty() || source.is_some() {
            if Arc::strong_count(&state.contents) > 1 {
                // A reader has them, or a copy of this schunk. Copy the table without
                // the lock; nobody else changes it.
                let mut contents = Arc::clone(&state.contents);
                drop(state);
                Arc::make_mut(&mut contents).apply(edit, after, source);
                state = lock_recovering(&self.backing.state);
                state.contents = contents;
            } else {
                Arc::make_mut(&mut state.contents).apply(edit, after, source);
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
        let table = |schunk: &Schunk| schunk.last_contents().table_ptr();
        let before = table(&schunk);
        let mut view = schunk.clone_with_shared_chunks().unwrap();
        view.update_chunk(5, &[55; 40]).unwrap();
        schunk.set_slice(10, &[1; 100]).unwrap();
        assert_eq!(table(&view), before);

        let kept = schunk.chunk_snapshot().unwrap();
        view.update_chunk(6, &[66; 40]).unwrap();
        assert_ne!(table(&view), before);
        assert_eq!(kept.contents.table_ptr(), before);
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
