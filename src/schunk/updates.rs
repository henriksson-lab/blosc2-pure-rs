//! Many changes of an attached frame that are written together, see
//! [`Schunk::begin_updates`].

use super::*;

/// The gaps of a frame are closed after updates that wrote at least this part of it.
const WORTH_COMPACTING: u64 = 8;

/// The changes of a frame since [`Schunk::begin_updates`].
#[derive(Default)]
pub(super) struct Updates {
    /// How many times more it was begun than ended.
    open: usize,
    /// Of new chunks that were written.
    written: usize,
    waiting: Option<Waiting>,
    /// Given back after the changes are written.
    _guard: Option<FrameLockGuard>,
}

/// Changes that are not in the file yet.
struct Waiting {
    frame: AttachedFrame,
    /// What the file has.
    before: (Arc<Contents>, OwnedMetadata),
    metadata: OwnedMetadata,
    /// Of new chunks, also of those that were replaced again.
    bytes: usize,
}

impl Waiting {
    /// Write the changes that led to `contents`.
    fn write(&self, contents: &Contents, stored: Stored) -> Result<Stored, Error> {
        let (base, _) = &self.before;
        let edit = contents.edit_since(base)?;
        let change = Change {
            edit: &edit,
            info: self.metadata.as_metadata().frame_info(contents.totals()),
            chunks: base,
        };
        store_frame(&self.frame, Some(stored), &change)
    }
}

impl Updates {
    pub(super) fn is_waiting(&self) -> bool {
        self.waiting.is_some()
    }

    /// Nobody uses the chunks any more, and nobody ended the updates.
    pub(super) fn write_at_drop(&mut self, contents: &Contents, stored: Option<Stored>) {
        if let (Some(waiting), Some(stored)) = (self.waiting.take(), stored) {
            // Without a turn the change is safe, too, but more likely to fail.
            let _claim = WriterClaim::new(waiting.frame.turns.clone(), None);
            let _ = waiting.write(contents, stored);
        }
    }
}

impl Schunk {
    /// Collect the following changes of an attached frame, and write them together. This is
    /// for many small changes in a row: each one writes the index of all chunks otherwise,
    /// which has megabytes for a million chunks.
    ///
    /// New chunks stay in memory until [`Self::end_updates`], or until there are about 48 MB
    /// of them, so do not wait long with ending. Until then only this handle and its B2ND
    /// views know the changes. If the process is killed, the file is as it was at some time
    /// since the beginning.
    ///
    /// If writing fails, which any change can find out, all changes that were not written yet
    /// are undone, and this schunk is as its file. The error is [`Error::UpdatesLost`]. Without
    /// locking, that also happens if somebody else changes the frame meanwhile.
    ///
    /// Can be nested, and only the outermost end writes. If locking is on, this keeps the
    /// exclusive lock, and the end must come from the same thread. For schunks in memory there
    /// is nothing to collect. Dropping the last handle writes the changes, too, but does not
    /// tell about errors.
    ///
    /// This is `blosc2_schunk_begin_updates` of C, which writes the index with each change and
    /// collects gaps instead.
    pub fn begin_updates(&mut self) -> Result<(), Error> {
        let _claim = self.begin_write()?;
        let guard = self.lock_frame(true)?;
        let mut state = lock_recovering(&self.backing.state);
        let updates = state.updates.get_or_insert_with(|| Updates {
            _guard: guard,
            ..Updates::default()
        });
        updates.open += 1;
        Ok(())
    }

    /// Write the changes since [`Self::begin_updates`]. If they are a large part of a
    /// contiguous frame, this also does [`Self::compact`], as far as it moves no more than was
    /// written.
    ///
    /// Also after an error the updates are ended, and the next change is written at once. Only a
    /// callback that is called during a change cannot end them.
    ///
    /// If there is nothing to write, this does not look at what others have changed in the file;
    /// use [`Self::refresh`] for that.
    pub fn end_updates(&mut self) -> Result<(), Error> {
        // This does not look at the file, which could fail: writing finds out what is there.
        let _claim = self.claim_frame(true)?;
        let is_last = {
            let mut state = lock_recovering(&self.backing.state);
            let updates = state.updates.as_mut();
            let updates = updates.ok_or(Error::NotAllowed("There are no updates to end"))?;
            updates.open -= 1;
            updates.open == 0
        };
        if !is_last {
            return Ok(());
        }
        // An outdated view can still write what the array and others did.
        let _ = self.follow_siblings();
        let result = self.write_updates();
        let written = {
            let state = lock_recovering(&self.backing.state);
            state.updates.as_ref().map_or(0, |updates| updates.written) as u64
        };
        if result.is_ok() && written > 0 && written >= self.cbytes.max(0) as u64 / WORTH_COMPACTING
        {
            // The changes are done, whether or not this works.
            let _ = self.compact_frame(written);
        }
        // Dropping the guard takes other locks.
        let updates = lock_recovering(&self.backing.state).updates.take();
        drop(updates);
        result
    }

    /// Whether a change can wait. `contents` are the chunks before it.
    pub(super) fn can_wait(&self, edit: &ChunkEdit, contents: &Contents) -> bool {
        let state = lock_recovering(&self.backing.state);
        let (Some(updates), Some(stored)) = (&state.updates, &state.stored) else {
            return false;
        };
        let is_as_file = || contents.len() == 0 || contents.is_of(&stored.source());
        edit.order.is_none() && (updates.is_waiting() || is_as_file())
    }

    /// Note a change that is not written yet. `metadata` are those of the frame after it, and
    /// `contents` the chunks before.
    pub(super) fn wait_with(
        &self,
        edit: &ChunkEdit,
        contents: &Arc<Contents>,
        metadata: Metadata<'_>,
    ) {
        let new = edit.replaced.iter().chain(&edit.inserted);
        let bytes: usize = new.map(|(_, chunk)| chunk.len()).sum();
        let before = match self.is_view_of_attached_frame() {
            true => self
                .viewed_metadata()
                .map(|viewed| viewed.as_metadata().owned()),
            false => None,
        };
        let mut state = lock_recovering(&self.backing.state);
        let Some(updates) = &mut state.updates else {
            return;
        };
        match &mut updates.waiting {
            Some(waiting) => {
                waiting.bytes += bytes;
                if !waiting.metadata.is_same(&metadata) {
                    waiting.metadata = metadata.owned();
                }
            }
            None => {
                let Some(frame) = self.frame_on_disk().cloned() else {
                    return;
                };
                // Finding it out takes the lock, too.
                let own = || self.metadata_with(self.chunksize, self.variable_chunks);
                updates.waiting = Some(Waiting {
                    frame,
                    before: (contents.clone(), before.unwrap_or_else(|| own().owned())),
                    metadata: metadata.owned(),
                    bytes,
                });
            }
        }
    }

    /// Whether so much is waiting that it has to be written.
    pub(super) fn has_much_waiting(&self) -> bool {
        let state = lock_recovering(&self.backing.state);
        let updates = state.updates.as_ref();
        let waiting = updates.and_then(|updates| updates.waiting.as_ref());
        waiting.is_some_and(|waiting| waiting.bytes >= self.part_bytes())
    }

    /// Whether this is after [`Self::begin_updates`], also through a sibling.
    pub(super) fn has_open_updates(&self) -> bool {
        lock_recovering(&self.backing.state).updates.is_some()
    }

    pub(super) fn has_waiting_updates(&self) -> bool {
        let state = lock_recovering(&self.backing.state);
        state.updates.as_ref().is_some_and(Updates::is_waiting)
    }

    /// Write what waits. After an error, this schunk is as its file. The caller must have the
    /// claim of [`Self::begin_write`].
    pub(super) fn write_updates(&mut self) -> Result<(), Error> {
        let (waiting, contents, stored) = {
            let mut state = lock_recovering(&self.backing.state);
            let updates = state.updates.as_mut();
            let Some(waiting) = updates.and_then(|updates| updates.waiting.take()) else {
                return Ok(());
            };
            (waiting, state.contents.clone(), state.stored.clone())
        };
        let result = match stored {
            Some(stored) => waiting.write(&contents, stored),
            None => Err(Error::NotAllowed("The schunk has no attached frame")),
        };
        drop(contents);
        match result {
            Ok(stored) => {
                if let Some(updates) = &mut lock_recovering(&self.backing.state).updates {
                    updates.written += waiting.bytes;
                }
                self.move_to(stored);
                Ok(())
            }
            Err(err) => {
                self.go_back_to(waiting.before);
                // Somebody else can have changed it.
                let _ = self.follow_file();
                Err(Error::UpdatesLost(Arc::new(err)))
            }
        }
    }

    /// The chunks are the same as before, but `stored` has them now.
    fn move_to(&mut self, stored: Stored) {
        self.cbytes = stored.data_cbytes() as i64;
        let mut state = lock_recovering(&self.backing.state);
        let mut contents = std::mem::take(&mut state.contents);
        Arc::make_mut(&mut contents).move_to(stored.source());
        state.contents = contents;
        let old = state.stored.replace(stored.clone());
        drop(state);
        drop(old);
        if let Stored::InPlace(frame) = stored {
            // The old chunks were in use until now.
            frame.trim();
        }
    }

    /// Give free space in the file of an attached contiguous frame back to the system. For
    /// this, chunks from the end are moved into gaps, about `max_bytes` of them at most.
    /// `u64::MAX` does everything at once. The frame is right all the time, also if the
    /// process is killed, and there is no second copy of the file.
    ///
    /// This is seldom needed. New chunks use the gaps that others left, so a frame that is
    /// only edited or grows has space for some chunks more than it needs, however many edits
    /// there were. It is worth it
    /// - after deleting many chunks or shrinking an array, if the frame is not going to grow
    ///   again,
    /// - after replacing many chunks by smaller ones,
    /// - before the file is copied or archived.
    ///
    /// Gaps that are smaller than any chunk at the end stay. Other handles of the frame in this
    /// process that still read older chunks keep their space until they are dropped or
    /// changed; call this again then. Do not use it while C or other processes read the
    /// frame, unless all of them use locking: chunks they are reading may be overwritten,
    /// as with any change.
    ///
    /// The first call for a file that was written by C reads the header of each chunk, or
    /// about 10,000 of them per call. For a schunk in memory or a sparse frame there is
    /// nothing to do.
    pub fn compact(&mut self, max_bytes: u64) -> Result<Compacted, Error> {
        let _claim = self.begin_write()?;
        self.write_updates()?;
        self.compact_frame(max_bytes)
    }

    fn compact_frame(&mut self, max_bytes: u64) -> Result<Compacted, Error> {
        let mut compacted = Compacted {
            moved: 0,
            done: true,
        };
        loop {
            let (Some(path), Some(Stored::InPlace(stored))) = (
                self.frame_on_disk().map(|frame| frame.path.clone()),
                self.stored_frame(),
            ) else {
                return Ok(compacted);
            };
            let (now, result) = stored.compact(&path, max_bytes - compacted.moved)?;
            drop(stored);
            self.move_to(Stored::InPlace(now));
            let step = result?;
            compacted.done = step.done;
            compacted.moved += step.moved;
            // The space that chunks have left is free now, also for the index.
            if step.moved == 0 || compacted.moved >= max_bytes {
                return Ok(compacted);
            }
        }
    }

    fn go_back_to(&mut self, (contents, metadata): (Arc<Contents>, OwnedMetadata)) {
        // Dropping it can wait.
        let _old;
        let mut state = lock_recovering(&self.backing.state);
        self.nbytes = contents.totals().nbytes;
        self.cbytes = contents.totals().cbytes;
        _old = std::mem::replace(&mut state.contents, contents);
        state.changes += 1;
        // The array takes over the metalayers if this is a view.
        state.refreshes += 1;
        self.seen_changes = state.changes;
        self.seen_refreshes = state.refreshes;
        if state.metadata.is_some() || self.is_view {
            state.metadata = Some(Arc::new(metadata.as_metadata().owned()));
        }
        drop(state);
        (self.chunksize, self.variable_chunks) = metadata.chunksizes();
        if !self.is_view {
            (self.metalayers, self.vlmetalayers, self.vlmetalayer_encoded) = metadata.layers;
        }
    }
}
