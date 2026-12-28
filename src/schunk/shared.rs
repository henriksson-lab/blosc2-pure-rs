//! The chunks behind a schunk, which an array shares with its B2ND views.

use super::*;
use crate::b2nd::{array_meta, B2ndMeta};
use crate::per_process::PerProcess;

/// Chunks of an array and its views, and the frame that all of them write to.
///
/// Only one of them makes changes at a time; see [`WriterClaim`]. Readers just take
/// the current [`Contents`] and never wait for a writer.
pub(super) struct Backing {
    /// This lock only guards the fields. Nothing is compressed, decompressed or
    /// written to disk while it is held.
    pub(super) state: Mutex<BackingState>,
    /// Of these siblings. A frame on disk has its own.
    turns: Arc<WriterTurns>,
}

pub(super) struct BackingState {
    pub(super) contents: Arc<Contents>,
    /// Counts changes of `contents`.
    pub(super) changes: u64,
    /// The viewed array inserted, deleted or reordered chunks and left. `contents`
    /// stay as they were before, but views must not be used any longer.
    outdated: bool,
    /// What the attached frame was last seen to be like.
    pub(super) stored: Option<Stored>,
    /// What somebody else changed the frame to. Reading finds it if locking is on; the
    /// next change goes on with it.
    fresh: Option<Arc<Fresh>>,
    /// Counts how often the frame was read again because somebody else changed it.
    pub(super) refreshes: u64,
    /// Metadata of the array for the frame, which views leave alone. Only kept while
    /// an attached array may have views.
    pub(super) metadata: Option<Arc<OwnedMetadata>>,
    /// Changes that are written together, see [`Schunk::begin_updates`].
    pub(super) updates: Option<Updates>,
}

impl Backing {
    pub(super) fn new(contents: Arc<Contents>, stored: Option<Stored>) -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(BackingState {
                contents,
                changes: 0,
                outdated: false,
                stored,
                fresh: None,
                refreshes: 0,
                metadata: None,
                updates: None,
            }),
            turns: Arc::default(),
        })
    }
}

impl Drop for Backing {
    fn drop(&mut self) {
        let state = self.state.get_mut();
        let state = state.unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(mut updates) = state.updates.take() {
            updates.write_at_drop(&state.contents, state.stored.take());
            // The files of old chunks go as long as the updates have the lock.
            state.contents = Arc::default();
            state.fresh = None;
        }
    }
}

/// Another version of a frame on disk.
struct Fresh {
    stored: Stored,
    contents: Arc<Contents>,
    chunksize: usize,
    variable_chunks: bool,
    typesize: i32,
    layers: Layers,
}

/// Metalayers, and VL-metalayers with their encoded form.
type Layers = (
    Vec<Metalayer>,
    Vec<Metalayer>,
    Vec<Option<EncodedVlMetalayer>>,
);

/// A schunk as its frame is now, which stays like that while this exists, if locking is on.
pub(crate) struct Present {
    /// `None` if the schunk itself is like that.
    pub(crate) schunk: Option<Schunk>,
    _guard: Option<FrameLockGuard>,
}

impl Present {
    /// `own` is the schunk that this was made from.
    pub(super) fn get<'a>(&'a self, own: &'a Schunk) -> &'a Schunk {
        self.schunk.as_ref().unwrap_or(own)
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
        type AllTurns = std::collections::BTreeMap<PathBuf, Weak<WriterTurns>>;
        static TURNS: PerProcess<Mutex<AllTurns>> = PerProcess::new(Mutex::default);
        let path = path.canonicalize().unwrap_or_else(|_| path.to_path_buf());
        let mut all = lock_recovering(TURNS.get());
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
    /// How long this thread waited for its last claim, if it still has that.
    pub(super) static TURN_WAIT: std::cell::Cell<Duration> = const { std::cell::Cell::new(Duration::ZERO) };
}

/// The right to change shared chunks or a frame file, given back on drop.
///
/// A thread with a claim never waits for another one, and neither do the worker
/// threads of this crate, which a writer may be waiting for. So writers cannot
/// wait for each other in a circle; callbacks that write get an error instead.
pub(crate) struct WriterClaim {
    turns: Arc<WriterTurns>,
    /// Given back after the turn, as it is taken before it.
    _guard: Option<FrameLockGuard>,
}

impl WriterClaim {
    pub(super) fn new(
        turns: Arc<WriterTurns>,
        guard: Option<FrameLockGuard>,
    ) -> Result<Self, Error> {
        let may_wait = WRITER_CLAIMS.get() == 0 && !compress::is_library_worker();
        let mut tickets = lock_recovering(&turns.tickets);
        if tickets.current != tickets.next && !may_wait {
            return Err(BEING_CHANGED);
        }
        let start = Instant::now();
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
        TURN_WAIT.set(start.elapsed());
        Ok(Self {
            turns,
            _guard: guard,
        })
    }
}

impl Drop for WriterClaim {
    fn drop(&mut self) {
        lock_recovering(&self.turns.tickets).current += 1;
        self.turns.writer_done.notify_all();
        WRITER_CLAIMS.set(WRITER_CLAIMS.get() - 1);
        TURN_WAIT.set(Duration::ZERO);
    }
}

const BEING_CHANGED: Error = Error::NotAllowed(
    "B2ND array is being changed: a callback cannot write to the array, its views or its file",
);

const VIEW_OUTDATED: Error = Error::Changed("B2ND view is outdated: the viewed array changed its shape, or added, removed or reordered chunks");

impl Schunk {
    /// Copy this schunk so that both keep using the same chunks.
    pub(crate) fn clone_with_shared_chunks(&self) -> Result<Self, Error> {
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
    pub(super) fn contents(&self) -> Result<Arc<Contents>, Error> {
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

    /// The attached frame as it was last written or read. `None` if it does not have the
    /// latest changes, see [`Self::begin_updates`].
    pub(super) fn stored_frame(&self) -> Option<Stored> {
        match self.has_waiting_updates() {
            true => None,
            false => self.known_frame(),
        }
    }

    /// [`Self::stored_frame`], also without the latest changes.
    pub(super) fn known_frame(&self) -> Option<Stored> {
        lock_recovering(&self.backing.state).stored.clone()
    }

    /// Metadata of the frame for changes through a view.
    pub(super) fn viewed_metadata(&self) -> Option<Arc<OwnedMetadata>> {
        lock_recovering(&self.backing.state).metadata.clone()
    }

    /// Fail if this is a view of an array whose chunk layout changed since.
    pub(crate) fn check_not_outdated(&self) -> Result<(), Error> {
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
    pub(super) fn follow_siblings(&mut self) -> Result<(), Error> {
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
    /// Without siblings or a frame on disk there is nothing to claim. If somebody else
    /// changed the frame, its present version is read first, so the change adds to theirs.
    /// Within this process nobody else can do so until the claim is dropped. If another
    /// process does, which locking prevents, the change gives an error.
    pub(crate) fn begin_write(&mut self) -> Result<Option<WriterClaim>, Error> {
        self.begin(true)
    }

    fn begin(&mut self, exclusive: bool) -> Result<Option<WriterClaim>, Error> {
        if self.is_changing {
            return Ok(None);
        }
        let claim = self.claim_frame(exclusive)?;
        self.follow_siblings()?;
        self.follow_file()?;
        Ok(claim)
    }

    /// The first part of [`Self::begin_write`], without looking at what others have changed.
    pub(super) fn claim_frame(&self, exclusive: bool) -> Result<Option<WriterClaim>, Error> {
        if self.is_changing {
            return Ok(None);
        }
        // Always before the turn, as others have it while they wait for their turn.
        let guard = self.lock_frame(exclusive)?;
        let turns = match self.frame_on_disk() {
            Some(frame) => Some(frame.turns.clone()),
            None => self.has_siblings().then(|| self.backing.turns.clone()),
        };
        let claim = turns.map(|turns| WriterClaim::new(turns, guard));
        claim.transpose()
    }

    /// Do several changes with one claim, so that nobody else changes anything in between.
    pub(crate) fn set_changing(&mut self, is_changing: bool) {
        self.is_changing = is_changing;
    }

    pub(crate) fn is_changing(&self) -> bool {
        self.is_changing
    }

    /// Lock the frame on disk, if locking is on.
    pub(super) fn lock_frame(&self, exclusive: bool) -> Result<Option<FrameLockGuard>, Error> {
        let lock = self.frame_on_disk().and_then(|frame| frame.lock.as_ref());
        let Some(lock) = lock else {
            return Ok(None);
        };
        let guard = match exclusive {
            // The reader that a worker is working for would wait for it.
            true if compress::is_library_worker() && lock.is_held() => return Err(BEING_CHANGED),
            true => lock.exclusive(),
            false => lock.shared(),
        };
        guard.map(Some).map_err(Error::lock)
    }

    /// Go on with the present version of an attached frame if somebody else changed it,
    /// like another process or another handle of the same file. Tells whether that is so.
    ///
    /// Every change does this first. Reading chunks does it, too, if locking is on, but
    /// only for the time of reading. Without locking, reading goes on with the version that
    /// this schunk knows, or gives an error once its chunks are overwritten, which only
    /// other processes do. That holds for writers of this crate. C overwrites chunks before
    /// anything tells that the frame is another one, so without locking its changes can go
    /// unnoticed, and reading can give other data without an error. After this function
    /// everything is as C has written it, unless C is still writing.
    ///
    /// Parameters that were set here stay, and metalayers come from the file. B2ND views
    /// follow if the array kept its shape, and are outdated otherwise.
    pub fn refresh(&mut self) -> Result<bool, Error> {
        let before = self.seen_refreshes;
        let _claim = self.begin(false)?;
        Ok(self.seen_refreshes != before)
    }

    /// Changes whenever [`Self::refresh`] or a change finds another version in the file.
    pub(crate) fn refreshes(&self) -> u64 {
        self.seen_refreshes
    }

    /// The version that somebody else put in the place of the one that is known here.
    fn look_at_file(&self) -> Result<Option<Arc<Fresh>>, Error> {
        if self.has_waiting_updates() {
            // Writing them finds out.
            return Ok(None);
        }
        let (known, fresh) = {
            let state = lock_recovering(&self.backing.state);
            (state.stored.clone(), state.fresh.clone())
        };
        let (Some(known), Some(frame)) = (known, self.frame_on_disk()) else {
            return Ok(None);
        };
        let schunk = match known {
            Stored::InPlace(known) => {
                let Some(now) = known.refreshed()? else {
                    return Ok(None);
                };
                let is_now = |fresh: &Arc<Fresh>| match &fresh.stored {
                    Stored::InPlace(fresh) => fresh.is_same_version(&now),
                    Stored::Sparse(_) => false,
                };
                if let Some(fresh) = fresh.filter(is_now) {
                    return Ok(Some(fresh));
                }
                Self::from_contiguous_file(&now)
            }
            Stored::Sparse(known) => {
                let guard = self.lock_frame(false)?;
                if known.is_present(&frame.path, guard.as_ref()) {
                    return Ok(None);
                }
                let is_now = |fresh: &Arc<Fresh>| match &fresh.stored {
                    Stored::Sparse(fresh) => fresh.is_present(&frame.path, guard.as_ref()),
                    Stored::InPlace(_) => false,
                };
                if let Some(fresh) = fresh.filter(is_now) {
                    return Ok(Some(fresh));
                }
                Self::from_sparse_dir(frame)
            }
        };
        let schunk = schunk.map_err(|_| {
            Error::Changed("Somebody else changed the frame, and it cannot be read now")
        })?;
        let stored = schunk.stored_frame();
        let fresh = Arc::new(Fresh {
            stored: stored.ok_or(Error::NotAllowed("The schunk has no attached frame"))?,
            contents: schunk.last_contents(),
            chunksize: schunk.chunksize,
            variable_chunks: schunk.variable_chunks,
            typesize: schunk.cparams.typesize,
            layers: (
                schunk.metalayers,
                schunk.vlmetalayers,
                schunk.vlmetalayer_encoded,
            ),
        });
        let old = lock_recovering(&self.backing.state)
            .fresh
            .replace(fresh.clone());
        drop(old);
        Ok(Some(fresh))
    }

    /// Whether chunks and shape are laid out as they were. It is an error if this schunk or
    /// view cannot go on with `fresh`.
    fn is_same_shape(&self, fresh: &Fresh) -> Result<bool, Error> {
        if fresh.typesize != self.cparams.typesize {
            return Err(Error::Changed(
                "Somebody else put a frame with another typesize in the file",
            ));
        }
        let viewed = self.viewed_metadata().filter(|_| self.is_view);
        let old = match &viewed {
            Some(viewed) => &viewed.layers.0,
            None => &self.metalayers,
        };
        let old = array_meta(old, &self.cparams);
        let new = array_meta(&fresh.layers.0, &self.cparams);
        if let Some(old) = &old {
            let is_same_grid = |new: &B2ndMeta| {
                new.chunkshape == old.chunkshape && new.blockshape == old.blockshape
            };
            if !new.as_ref().is_some_and(is_same_grid) {
                return Err(Error::Changed(
                    "Somebody else put another array in the frame file",
                ));
            }
        }
        let is_same = fresh.contents.len() == self.last_contents().len()
            && fresh.chunksize == self.current_chunksize().0
            && old.map(|meta| meta.shape) == new.map(|meta| meta.shape);
        if !is_same && self.is_view_of_attached_frame() {
            return Err(VIEW_OUTDATED);
        }
        Ok(is_same)
    }

    pub(super) fn follow_file(&mut self) -> Result<(), Error> {
        let Some(fresh) = self.look_at_file()? else {
            return Ok(());
        };
        let is_same_shape = self.is_same_shape(&fresh)?;
        let layers = fresh.layers.clone();
        let viewed = self.viewed_metadata();
        let viewed = viewed.map(|viewed| Arc::new(viewed.with_layers(layers.clone())));
        let (contents, stored) = (fresh.contents.clone(), Some(fresh.stored.clone()));
        let is_shared = !is_same_shape && self.has_siblings();
        let backing = Arc::clone(&self.backing);
        // Dropping the last version of a replaced directory can wait.
        let _old;
        let mut state = lock_recovering(&backing.state);
        let old_fresh = state.fresh.take();
        if !is_shared {
            let old_contents = std::mem::replace(&mut state.contents, contents);
            _old = (
                old_fresh,
                old_contents,
                std::mem::replace(&mut state.stored, stored),
            );
            state.metadata = viewed;
            state.changes += 1;
            state.refreshes += 1;
            (self.seen_changes, self.seen_refreshes) = (state.changes, state.refreshes);
        } else {
            state.outdated = true;
            let updates = state.updates.take();
            drop(state);
            self.backing = Backing::new(contents, stored);
            lock_recovering(&self.backing.state).updates = updates;
            self.seen_changes = 0;
            self.seen_refreshes += 1;
            lock_recovering(&self.backing.state).refreshes = self.seen_refreshes;
        }
        self.set_totals(fresh.contents.totals());
        (self.chunksize, self.variable_chunks) = (fresh.chunksize, fresh.variable_chunks);
        if !self.is_view {
            (self.metalayers, self.vlmetalayers, self.vlmetalayer_encoded) = layers;
        }
        Ok(())
    }

    /// Keep others from changing the frame, if locking is on, and look at what it has now.
    fn begin_read(&self) -> Result<(Option<FrameLockGuard>, Option<Arc<Fresh>>), Error> {
        let guard = self.lock_frame(false)?;
        let fresh = match guard {
            Some(_) => self.look_at_file()?,
            None => None,
        };
        Ok((guard, fresh))
    }

    /// This schunk without its frame, for reading while another frame is locked. Two locks at
    /// once could wait for each other. The chunks of a locked frame are read into memory if
    /// these are not many. Otherwise, reading them later gives an error if somebody else
    /// overwrote them meanwhile.
    pub(crate) fn without_frame(&self) -> Result<Self, Error> {
        let present = self.present()?;
        let now = present.schunk.as_ref().unwrap_or(self);
        let mut contents = now.last_contents();
        let cbytes = contents.totals().cbytes.max(0) as u64;
        if present._guard.is_some() && cbytes <= frame_file::REWRITE_LIMIT {
            contents = Arc::new(contents.in_memory()?);
        }
        let mut copy = now.with_backing(Backing::new(contents, None));
        (copy.chunksize, copy.variable_chunks) = now.current_chunksize();
        copy.set_totals(copy.last_contents().totals());
        (copy.seen_changes, copy.seen_refreshes) = (0, 0);
        Ok(copy)
    }

    /// [`Self::present`] for writing it somewhere.
    pub(super) fn present_to_save(&self) -> std::io::Result<Present> {
        self.present().map_err(std::io::Error::other)
    }

    /// For reading several things that belong together, see [`Present`].
    pub(crate) fn present(&self) -> Result<Present, Error> {
        let (guard, fresh) = self.begin_read()?;
        let schunk = fresh.map(|fresh| -> Result<_, Error> {
            self.is_same_shape(&fresh)?;
            let mut now = self.with_backing(Backing::new(fresh.contents.clone(), None));
            (now.seen_changes, now.seen_refreshes) = (0, 0);
            now.set_totals(fresh.contents.totals());
            (now.chunksize, now.variable_chunks) = (fresh.chunksize, fresh.variable_chunks);
            if !self.is_view {
                (now.metalayers, now.vlmetalayers, now.vlmetalayer_encoded) = fresh.layers.clone();
            }
            Ok(now)
        });
        Ok(Present {
            schunk: schunk.transpose()?,
            _guard: guard,
        })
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
        let source = stored.as_ref().map(Stored::source);
        // Dropping the last version of a replaced directory can wait.
        let _old;
        let mut state = lock_recovering(&self.backing.state);
        if is_new_layout && self.has_siblings() {
            let mut contents = Arc::clone(&state.contents);
            // Without a file, a view leaves the array.
            let (updates, stored) = match self.is_view {
                true => (None, stored),
                false => (state.updates.take(), stored.or_else(|| state.stored.take())),
            };
            drop(state);
            Arc::make_mut(&mut contents).apply(edit, after, source);
            let new = Backing::new(contents, stored);
            lock_recovering(&new.state).updates = updates;
            let old = std::mem::replace(&mut self.backing, new);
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
            _old = std::mem::replace(&mut state.stored, stored);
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
    /// another thread may use the same backing. If file locking is on, nobody else changes
    /// the frame on disk before this is dropped.
    pub(crate) fn chunk_snapshot(&self) -> Result<ChunkSnapshot<'_>, Error> {
        let known = self.contents()?;
        let (guard, fresh) = self.begin_read()?;
        let contents = match fresh {
            Some(fresh) => {
                self.is_same_shape(&fresh)?;
                fresh.contents.clone()
            }
            // Another thread can have changed them since.
            None => match guard {
                Some(_) => self.contents()?,
                None => known,
            },
        };
        Ok(ChunkSnapshot {
            schunk: self,
            contents,
            _guard: guard,
        })
    }
}

impl Schunk {
    /// Keep others that use the lock from changing or reading the frame until the guard is
    /// dropped, to do several things as one, see [`FrameLock`]. Waits until nobody else uses
    /// the frame. `None` if locking is off or there is no frame on disk.
    pub fn lock(&self) -> Result<Option<FrameLockGuard>, Error> {
        exclusive_lock(self)
    }
}

impl LockableSchunk for Schunk {
    fn frame_lock(&self) -> Option<&Arc<FrameLock>> {
        self.frame_on_disk()?.lock.as_ref()
    }

    fn refresh_frame(&mut self) -> Result<bool, Error> {
        self.refresh()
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

        sibling.update_buffer(0, &[9, 9]).unwrap();
        assert_eq!(schunk.decompress_chunk(0).unwrap(), vec![9, 9]);

        let chunk = compress::compress_chunk(&[7, 7], &cparams).unwrap();
        schunk.update_chunk(1, &chunk).unwrap();
        assert_eq!(sibling.decompress_chunk(1).unwrap(), vec![7, 7]);
        sibling.update_buffer(1, &[6, 6]).unwrap();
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
        view.update_buffer(5, &[55; 40]).unwrap();
        schunk.set_slice(10, &[1; 100]).unwrap();
        assert_eq!(table(&view), before);

        let kept = schunk.chunk_snapshot().unwrap();
        view.update_buffer(6, &[66; 40]).unwrap();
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
                        view.update_buffer(1, &[value; 40]).unwrap();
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

        sibling.update_buffer(0, &[4, 4]).unwrap();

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
        sibling.update_buffer(0, &[6, 6]).unwrap();
        assert_eq!(detached.decompress_all().unwrap(), [4, 4]);

        // Slices follow chunk sizes that a sibling changed.
        for len in [5usize, 1] {
            let data: Vec<u8> = (1..=len as u8).collect();
            sibling.update_buffer(0, &data).unwrap();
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
            Err(Error::NotAllowed("Cannot mix regular and VL-block chunks"))
        );
        assert_eq!(sibling.decompress_vlblock(0, 1).unwrap(), vec![3, 4]);
    }
}
