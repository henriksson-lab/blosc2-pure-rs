//! Contiguous frames that are changed in place, without reading or moving other chunks.
//!
//! The design is in `docs/upstream-migration/LARGE-FILES.md`. In short: an edit writes new
//! chunks, a new index and a new trailer only where the present version has nothing. Then
//! one small write to the header switches to the new version. If the process is killed, or
//! a write fails, the file has the old version or the new one. C reads all of these files.
//!
//! ```text
//! header | chunks and free space | reserve | index | list of free space | trailer | spare
//! ```
//!
//! - **Large edits.** Replaced chunks of more than [`PART_BYTES`] together are switched in
//!   parts of that size. Each part is done or not, but not the whole. Otherwise overwriting
//!   an array would take its size once more. Everything else in the edit, that is deleted
//!   and inserted chunks, the order and metadata, comes together in the last part. After a
//!   failure in between, [`FrameError::Unfinished`] says how far it came. An edit that
//!   changes the size of chunks in a frame with a fixed one, or their kind, is not split, as
//!   the frames in between would be of another kind. It needs room for all new chunks.
//! - **Other data behind the frame** stay as they are. The frame can use the free space that
//!   it has. If that is not enough, or if the VL-metalayers of a frame without chunks change,
//!   the file is written again and renamed, but only if the new one takes at most
//!   [`REWRITE_LIMIT`] bytes, see [`Options::rewrite_limit`]. Otherwise there is an error.
//!   Data behind the frame move then. The new file has the permissions of the old one, and
//!   its owner if possible, but no extended attributes or access control lists. A file with
//!   other hard links is never replaced, as they show all changes.
//! - **Power failure.** Without [`Options::sync`] this is only safe against killed processes.
//!   The disk could get the header before the index. With it, a failure to write to the disk
//!   refuses all later edits until the last handle of the file is closed.
//! - **Knowing a version again.** Each version has a stamp that no other one ever has, in
//!   the list of free space, or in the marker behind a frame without chunks. While it is
//!   there, no chunk has moved or grown. C keeps it only if it leaves the chunks alone.
//!   If another process may read older versions, the first edit changes the stamp before
//!   anything else, so that it notices.
//!   Without a stamp nothing is kept between edits. The document has the reasons.
//! - **Files that were made to do harm** cannot make an edit overwrite memory or a chunk by
//!   a wrong list. Chunks that overlap are found if they are near the place that is
//!   written: all that can reach it, if the chunk size is fixed, or the 16 before it. Others
//!   are not found, since that would take the header of every chunk. An edit can then
//!   damage a chunk that overlaps others.
//! - **The header write** is a single call. If it crosses a page (4096 bytes of the file), a
//!   kill can in theory leave half of it. This takes a frame at an offset, or a changed
//!   metalayer behind the first page of the file. A frame that starts the file and has a
//!   short header is not affected.
//! - **Handles** of the same file in this process know about each other. Chunks that a
//!   [`Snapshot`] can still read are neither overwritten nor cut off.
//! - **Other processes** are not known. With [`StdioParams::locking`] they wait while a frame
//!   is read or changed, if they lock it as well. See [`Snapshot`] for what readers get. A
//!   writer finds [`FrameError::Changed`] if its version is not the present one. To change
//!   what is there now, call [`Snapshot::lock`], [`FrameFile::refresh`] and
//!   [`FrameFile::commit`] in this order, and hold the lock until the end.
//!   On Unix, writers of this crate also lock the file itself (`flock`) for each edit, with
//!   and without locking. C does not know this lock.

mod free_space;
mod plan;
mod storage;
mod store;
mod version;

pub use plan::{trailer_with, Edit, MetadataEdit};
pub(super) use storage::read_file_at;
pub use storage::{DiskFile, FileKey, Replaced, Storage};
#[cfg(test)]
pub(super) use store::FAIL_AFTER_FIRST_CHUNK;
pub(super) use store::{edit_of, FrameStore};
pub(super) use version::{new_stamp, Mark, VersionPin};
pub use version::{Snapshot, Version};

use crate::constants::*;
use crate::error::Error;
use crate::schunk::frame;
use crate::schunk::frame_lock::{wait_for_frame, FrameLockGuard, StdioParams};
use free_space::{FreeSpace, LIMIT};
use plan::{is_new, new_index, NewChunk, Part, Plan};
use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::Path;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex, MutexGuard, Weak};
use std::time::SystemTime;
use storage::{Content, FileLock, Shared, CLOCK_STEP};
use version::*;
use zstd_pure_rs::common::xxhash::XXH64;

/// Chunks that one switch replaces or moves at most, unless a single one is larger.
pub const PART_BYTES: u64 = 64 << 20;
/// Size up to which a file is written again if there is no other way.
pub const REWRITE_LIMIT: u64 = 64 << 20;

/// Largest reserve behind the chunks, unless a single chunk needs more.
const RESERVE_LIMIT: u64 = 64 << 20;
/// Chunk headers that an edit reads to find gaps, if nothing fits.
const PROBES: usize = 16;
/// Chunk headers that one call of [`FrameFile::compact`] reads to find gaps.
const COMPACT_PROBES: usize = 10_000;
/// Chunks without a place further down after which compacting gives up.
const COMPACT_MISSES: usize = 64;
/// Chunk lengths to remember.
const KNOWN_LENGTHS: usize = 1 << 20;
/// Frame lengths differ in this many edits after each other, which is how open readers
/// in C notice them.
const LENGTH_CYCLE: u64 = 4096;

const MARKER_MAGIC: &[u8; 8] = b"b2spare\x03";
/// Length of the marker at the end of a frame, see [`marker`].
const MARKER: u64 = 56;
const MARKER_STAMP: usize = 32;

/// Headers of chunks before a place that are looked at before it is written, at least. All
/// that can reach this place, if the chunk size tells which ones these are.
const NEAR: usize = 16;
const NEAR_LIMIT: usize = 1000;

#[derive(Debug)]
pub enum FrameError {
    /// Reading or writing failed. The version from before is still there.
    Io(std::io::Error),
    /// The file is damaged.
    Corrupt(&'static str),
    /// Somebody else changed the frame. Nothing was done; see [`FrameFile::refresh`].
    Changed,
    /// Other data behind the frame leave no room, and the file is too large to be written
    /// again.
    NoRoom,
    /// This edit changes more than single chunks. The caller has to write a new frame.
    NotInPlace(&'static str),
    /// Wrong arguments.
    Invalid(&'static str),
    /// The edit is done, but it may be lost if the power fails.
    NotSynced(std::io::Error),
    /// Nobody knows which version the file has. Either the header could not be written, and
    /// not be read or restored after that, or there is a new file that could not be opened.
    /// See [`FrameFile::refresh`].
    Unknown(std::io::Error),
    /// Only the first `done` of the replaced chunks are in the file, and nothing else of the
    /// edit. The handle has this version, unless [`FrameFile::refresh`] finds another one.
    /// Only for edits that are done in parts, see [`PART_BYTES`].
    Unfinished { done: usize, error: Box<FrameError> },
}

impl std::fmt::Display for FrameError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Io(err) => write!(f, "Failed to access the frame file: {err}"),
            Self::Corrupt(what) => write!(f, "Invalid frame: {what}"),
            Self::Changed => write!(f, "The frame was changed by somebody else"),
            Self::NoRoom => write!(f, "No room: other data follow the frame in the file"),
            Self::NotInPlace(what) => write!(f, "Only possible by writing a new frame: {what}"),
            Self::Invalid(what) => write!(f, "Invalid edit: {what}"),
            Self::NotSynced(err) => write!(f, "The change may not be on the disk yet: {err}"),
            Self::Unknown(err) => write!(f, "The state of the frame is not known: {err}"),
            Self::Unfinished { done, error } => {
                write!(f, "Only {done} chunks were replaced: {error}")
            }
        }
    }
}

impl std::error::Error for FrameError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(err) | Self::NotSynced(err) | Self::Unknown(err) => Some(err),
            Self::Unfinished { error, .. } => Some(error),
            _ => None,
        }
    }
}

impl From<std::io::Error> for FrameError {
    fn from(err: std::io::Error) -> Self {
        Self::Io(err)
    }
}

impl FrameError {
    /// The error for the whole edit if this one came up in a first step that changes nothing
    /// that is visible.
    fn of_unfinished(self) -> Self {
        match self {
            Self::NotSynced(err) => Self::Io(err),
            err => err,
        }
    }
}

fn corrupt(what: &'static str) -> FrameError {
    FrameError::Corrupt(what)
}

/// The error of a function that reads parts of a frame.
fn corrupt_part(err: Error) -> FrameError {
    match Error::in_frame(err) {
        Error::Frame(what) => corrupt(what),
        _ => corrupt("a part cannot be read"),
    }
}

/// A panic in between leaves a state that [`FrameFile::with_state`] throws away.
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

#[derive(Clone, Copy, Debug)]
pub struct Options {
    /// Wait for the disk before and after each switch, so that edits also survive a power
    /// failure. Slow.
    pub sync: bool,
    /// See [`REWRITE_LIMIT`].
    pub rewrite_limit: u64,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            sync: false,
            rewrite_limit: REWRITE_LIMIT,
        }
    }
}

/// What [`FrameFile::compact`] did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Compacted {
    /// Compressed bytes of moved chunks.
    pub moved: u64,
    /// Nothing more to do. There can still be gaps that are too small for any chunk.
    pub done: bool,
}

/// The present version and its free space, for all handles in this process.
#[derive(Debug)]
struct State {
    version: Arc<Version>,
    list: Option<StoredList>,
    /// Everything that no chunk of the present version uses, from the end of the header to
    /// [`LIMIT`]. Index and trailer count as free. Without `resting`. `None` until the
    /// first edit.
    space: Option<FreeSpace>,
    /// There are no gaps that `space` does not know, except for tiny ones.
    is_complete: bool,
    /// Looking for unknown gaps was of no use.
    is_probed: bool,
    /// All gaps before this place are known, see [`FrameFile::compact`].
    scanned_to: u64,
    /// End of the last chunk.
    data_end: u64,
    /// Lengths of stored chunks that were looked at, by offset.
    lengths: HashMap<u64, u64>,
    largest_chunk: u64,
    /// Older versions that somebody uses, with a number for each.
    pinned: Vec<(u64, Weak<Version>)>,
    next_pin: u64,
    /// Chunks that are only in older versions: start to end and who uses them.
    resting: BTreeMap<u64, (u64, Vec<u64>)>,
    /// Pins from before somebody else changed the file. Nobody knows what they use, so
    /// nothing before this place is touched until they are gone.
    unknown_pins: Option<(u64, Vec<u64>)>,
    /// Some header write may not be on the disk.
    is_unsynced: bool,
    /// The system did not write something to the disk. It says so only once, so what it says
    /// later is of no use.
    sync_failed: bool,
    /// The file goes on behind the frame for older versions, see [`FrameFile::trim`].
    is_long: bool,
    /// Another process may still read older versions, see [`FrameFile::claim`].
    has_foreign_readers: bool,
    /// [`Storage::settled`] before `version` was read.
    settled: Option<SystemTime>,
}

/// How far the frame can go, counted like the offsets.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Room {
    /// It is the last thing in the file.
    Open,
    /// Other data start here.
    UpTo(u64),
}

/// The end of a frame whose file goes on: the space up to `end` belongs to it. `was` is the
/// size of the file when this was written, before it got longer, or when it was cut after
/// that. Both count from the start of the frame. If the file has any other size, somebody
/// else added data.
///
/// A frame without chunks keeps it, for the stamp.
struct Marker {
    frame_len: u64,
    was: u64,
    end: u64,
    stamp: Stamp,
}

impl Marker {
    fn to_bytes(&self) -> Vec<u8> {
        let mut bytes = MARKER_MAGIC.to_vec();
        for number in [self.frame_len, self.was, self.end] {
            bytes.extend_from_slice(&number.to_le_bytes());
        }
        bytes.extend_from_slice(&self.stamp);
        let hash = XXH64(&bytes, 0);
        bytes.extend_from_slice(&hash.to_le_bytes());
        bytes
    }

    fn parse(bytes: &[u8], frame_len: u64) -> Option<Self> {
        let number = |at| u64::from_le_bytes(be(bytes, at));
        let marker = Self {
            frame_len,
            was: number(16),
            end: number(24),
            stamp: be(bytes, MARKER_STAMP),
        };
        (marker.to_bytes() == bytes).then_some(marker)
    }
}

/// The marker behind a frame, if the file with `size` bytes has one.
fn marker_at<S: Storage>(
    store: &S,
    base: u64,
    frame_len: u64,
    size: u64,
) -> Result<Option<Marker>, FrameError> {
    if size < base + frame_len + MARKER {
        return Ok(None);
    }
    let found = read_part(store, base + frame_len, MARKER)?;
    Ok(Marker::parse(&found, frame_len))
}

impl State {
    fn new(version: Arc<Version>, list: Option<StoredList>) -> Self {
        Self {
            has_foreign_readers: match &list {
                Some(list) => list.flags.has_readers,
                None => version.offsets.is_empty(),
            },
            is_complete: version.offsets.is_empty()
                || list.as_ref().is_some_and(|list| list.flags.is_complete),
            is_probed: list.as_ref().is_some_and(|list| list.flags.is_probed),
            version,
            list,
            space: None,
            scanned_to: 0,
            data_end: 0,
            lengths: HashMap::new(),
            largest_chunk: 0,
            pinned: Vec::new(),
            next_pin: 0,
            resting: BTreeMap::new(),
            unknown_pins: None,
            is_unsynced: true,
            sync_failed: false,
            is_long: false,
            settled: None,
        }
    }

    /// Whether nobody has changed the frame since `version`, which was `found` in it. The
    /// number in the lock file only tells that somebody may have. A version with a stamp is
    /// never written a second time. C leaves none, and could have written other chunks to the
    /// same places, but not without another time of the file.
    fn is_unchanged<S: Storage>(&self, store: &S, found: Presence) -> bool {
        match found {
            Presence::Sure => true,
            Presence::Likely => self.settled.is_some() && store.settled() == self.settled,
            Presence::No => false,
        }
    }

    /// Continue with what somebody else put into the file, while others still read older
    /// versions. Those find out that their chunks may be gone.
    fn replace(&mut self, version: Arc<Version>, list: Option<StoredList>) {
        self.version.is_lost.store(true, Ordering::SeqCst);
        self.go_on_with(version, list);
        self.lose_pinned();
    }

    fn go_on_with(&mut self, version: Arc<Version>, list: Option<StoredList>) {
        let old = std::mem::replace(self, Self::new(version, list));
        self.next_pin = old.next_pin;
        self.pinned = old.pinned;
        self.unknown_pins = old.unknown_pins;
        self.sync_failed = old.sync_failed;
        self.pin(old.version);
    }

    /// Somebody else may have changed the file since then.
    fn lose_pinned(&mut self) {
        self.pinned
            .retain(|(_, version)| version.strong_count() > 0);
        let pinned = self.pinned.iter();
        let used: Vec<_> = pinned.filter_map(|(_, old)| old.upgrade()).collect();
        for version in &used {
            version.is_lost.store(true, Ordering::SeqCst);
        }
        let older = self.unknown_pins.take();
        if !self.pinned.is_empty() {
            let end = used.iter().map(|version| version.cbytes).max().unwrap_or(0);
            let end = older.map_or(end, |(older, _)| end.max(older));
            self.unknown_pins = Some((end, self.pinned.iter().map(|&(pin, _)| pin).collect()));
        }
        self.resting.clear();
    }

    /// Forget what is known about chunks of the present version, as there may be others in
    /// their places.
    fn distrust(&mut self) {
        self.is_complete = self.version.offsets.is_empty();
        self.is_probed = false;
        self.scanned_to = 0;
        self.space = None;
        self.list = None;
        self.lengths.clear();
        self.lose_pinned();
    }

    /// Note who uses a version that is not the present one any more.
    fn pin(&mut self, version: Arc<Version>) {
        let weak = Arc::downgrade(&version);
        drop(version);
        if weak.strong_count() > 0 {
            self.pinned.push((self.next_pin, weak));
        }
        self.next_pin += 1;
    }

    fn sync<S: Storage>(&mut self, store: &S) -> std::io::Result<()> {
        let result = store.sync();
        self.sync_failed |= result.is_err();
        result
    }

    fn space(&mut self) -> &mut FreeSpace {
        self.space.as_mut().expect("prepared before")
    }

    /// Length of the chunk of the present version at `offset`.
    fn length<S: Storage>(&mut self, store: &S, base: u64, offset: u64) -> Result<u64, FrameError> {
        if let Some(&length) = self.lengths.get(&offset) {
            return Ok(length);
        }
        let length = self.version.header_at(store, base, offset)?.cbytes as u64;
        if self.lengths.len() >= KNOWN_LENGTHS {
            self.lengths.clear();
        }
        self.lengths.insert(offset, length);
        self.largest_chunk = self.largest_chunk.max(length);
        Ok(length)
    }

    /// Get ready for an edit.
    fn prepare<S: Storage>(&mut self, store: &S, base: u64) -> Result<(), FrameError> {
        if self.space.is_none() {
            let version = self.version.clone();
            let places = version.by_place();
            let data_end = match places.last() {
                Some(&last) => last + self.length(store, base, last)?,
                None => 0,
            };
            let list = self.list.take();
            let known = list.and_then(|list| list.decode(places, data_end));
            if known.is_none() && !places.is_empty() {
                self.is_complete = false;
                self.is_probed = false;
            }
            let mut space = known.unwrap_or_default();
            space.give(0, places.first().copied().unwrap_or(0), true);
            space.give(data_end, LIMIT, true);
            self.data_end = data_end;
            self.space = Some(space);
        }
        self.release();
        Ok(())
    }

    /// Free what older versions used that nobody reads any more.
    fn release(&mut self) {
        let count = self.pinned.len();
        self.pinned
            .retain(|(_, version)| version.strong_count() > 0);
        if self.pinned.len() == count {
            return;
        }
        let pinned: HashSet<u64> = self.pinned.iter().map(|&(pin, _)| pin).collect();
        if let Some((_, pins)) = &self.unknown_pins {
            if !pins.iter().any(|pin| pinned.contains(pin)) {
                self.unknown_pins = None;
            }
        }
        let space = self.space.as_mut().expect("prepared before");
        self.resting.retain(|&start, (end, pins)| {
            pins.retain(|pin| pinned.contains(pin));
            if pins.is_empty() {
                space.give(start, *end, true);
            }
            !pins.is_empty()
        });
    }

    /// Mark `start..end` as free, except for what rests or is in `taken`.
    fn give(&mut self, start: u64, end: u64, taken: &[(u64, u64)]) {
        if start >= end {
            return;
        }
        let space = self.space.as_mut().expect("prepared before");
        space.give(start, end, true);
        let before = self.resting.range(..start).next_back();
        for (&from, &(to, _)) in before.into_iter().chain(self.resting.range(start..end)) {
            space.take(from.max(start), to.min(end));
        }
        for &(from, to) in taken {
            space.take(from.max(start), to.min(end));
        }
    }

    /// Look at the chunk at `offset` and find out what is free behind it.
    fn learn<S: Storage>(
        &mut self,
        store: &S,
        base: u64,
        offset: u64,
        taken: &[(u64, u64)],
    ) -> Result<(), FrameError> {
        let version = self.version.clone();
        let places = version.by_place();
        let Some(&next) = places.get(places.partition_point(|&place| place <= offset)) else {
            return Ok(());
        };
        let end = offset + self.length(store, base, offset)?;
        if end > next {
            return Err(corrupt("chunks overlap"));
        }
        self.give(end, next, taken);
        Ok(())
    }

    /// Look at some chunks that have the most room up to the next one.
    fn probe<S: Storage>(
        &mut self,
        store: &S,
        base: u64,
        len: u64,
        taken: &[(u64, u64)],
    ) -> Result<(), FrameError> {
        let version = self.version.clone();
        let smallest = len + BLOSC_MIN_HEADER_LENGTH as u64;
        let mut widest = std::collections::BinaryHeap::with_capacity(PROBES + 1);
        for pair in version.by_place().windows(2) {
            let distance = pair[1] - pair[0];
            let to_beat = match widest.peek() {
                Some(&std::cmp::Reverse((least, _))) if widest.len() == PROBES => least + 1,
                _ => smallest,
            };
            if distance >= to_beat && !self.lengths.contains_key(&pair[0]) {
                widest.push(std::cmp::Reverse((distance, pair[0])));
                if widest.len() > PROBES {
                    widest.pop();
                }
            }
        }
        for std::cmp::Reverse((_, offset)) in widest {
            self.learn(store, base, offset, taken)?;
        }
        Ok(())
    }

    /// A gap for `len` bytes in `floor..below`, which must not go behind the last chunk.
    /// Gaps that were only listed are checked first.
    fn find_gap<S: Storage>(
        &mut self,
        store: &S,
        base: u64,
        len: u64,
        (floor, below): (u64, u64),
        taken: &[(u64, u64)],
    ) -> Result<Option<u64>, FrameError> {
        let version = self.version.clone();
        let places = version.by_place();
        while let Some((place, gap)) = self.space().best_fit(len, floor, below) {
            if gap.trusted {
                return Ok(Some(place));
            }
            let idx = places.partition_point(|&place| place < gap.end);
            // What is really free there replaces what the list said.
            self.space().take(gap.start, gap.end);
            let mut start = gap.start;
            if idx > 0 {
                let before = places[idx - 1];
                start = start.max(before + self.length(store, base, before)?);
            }
            self.give(start, gap.end, taken);
        }
        Ok(None)
    }

    /// Check that no chunk before `place`, where something is going to be written, reaches
    /// over it. Only a file that was made to do harm has chunks that overlap. The chunks
    /// that are looked at are all if the chunk size says how long they can be, otherwise the
    /// nearest ones.
    fn check_before<S: Storage>(
        &mut self,
        store: &S,
        base: u64,
        place: u64,
    ) -> Result<(), FrameError> {
        let version = self.version.clone();
        let places = version.by_place();
        let first = places.partition_point(|&start| start < place);
        let reach = version.chunksize.max(0) as u64 + BLOSC2_MAX_OVERHEAD as u64;
        let mut next = place;
        for (count, &start) in places[..first].iter().rev().enumerate() {
            let is_far = version.chunksize <= 0 || place - start > reach;
            if (count >= NEAR && is_far) || count >= NEAR_LIMIT {
                break;
            }
            if start + self.length(store, base, start)? > next {
                return Err(corrupt("chunks overlap"));
            }
            next = start;
        }
        Ok(())
    }

    /// Where nothing must be written before the switch, although `space` has it: index
    /// and trailer, and the marker behind them.
    fn busy(&self) -> (u64, u64) {
        (self.version.cbytes, self.version.end() + MARKER)
    }

    fn floor(&self) -> u64 {
        self.unknown_pins.as_ref().map_or(0, |&(end, _)| end)
    }

    /// Free ranges from `from` on that can be written before the switch.
    fn writable(&self, from: u64, room: Room) -> impl Iterator<Item = (u64, u64)> + '_ {
        let (busy_start, busy_end) = self.busy();
        let limit = match room {
            Room::Open => LIMIT,
            Room::UpTo(limit) => limit,
        };
        let space = self.space.as_ref().expect("prepared before");
        space
            .gaps_from(from.max(self.floor()))
            .flat_map(move |gap| {
                // If the list was wrong, a chunk of the present version may be there.
                let start = match gap.trusted {
                    true => gap.start,
                    false => gap.start.max(self.data_end),
                };
                [
                    (start, gap.end.min(busy_start)),
                    (start.max(busy_end), gap.end),
                ]
            })
            .map(move |(start, end)| (start, end.min(limit)))
            .filter(|(start, end)| start < end)
    }

    /// Whether anything that older versions use lies behind `end`.
    fn is_pinned_behind(&self, end: u64) -> bool {
        let last = self.resting.values().next_back();
        self.floor() > end || last.is_some_and(|&(to, _)| to > end)
    }
}

/// A frame in a file that can be changed. It can be read like a [`Snapshot`].
#[derive(Debug)]
pub struct FrameFile<S: Storage = DiskFile> {
    snapshot: Snapshot<S>,
    pub options: Options,
}

impl<S: Storage> std::ops::Deref for FrameFile<S> {
    type Target = Snapshot<S>;

    fn deref(&self) -> &Snapshot<S> {
        &self.snapshot
    }
}

impl FrameFile<DiskFile> {
    /// Open the frame that starts at byte `offset` of a file.
    pub fn open(path: impl AsRef<Path>, offset: u64, writable: bool) -> Result<Self, FrameError> {
        Self::open_with(path, offset, writable, StdioParams::default())
    }

    pub fn open_with(
        path: impl AsRef<Path>,
        offset: u64,
        writable: bool,
        params: StdioParams,
    ) -> Result<Self, FrameError> {
        if params.is_locking() {
            wait_for_frame(path.as_ref(), offset)?;
        }
        Self::with_storage(DiskFile::open_with(path, writable, params)?, offset)
    }
}

/// What an edit writes before the switch, with places counted like the offsets.
struct Changes<'a> {
    chunks: Vec<(u64, Cow<'a, [u8]>)>,
    /// Place of the tail, which is index, list and trailer.
    tail_at: u64,
    tail: Vec<u8>,
    header: Vec<u8>,
    /// Of the next version.
    mark: Mark,
    /// Of the version after the switch.
    stamp: Option<Stamp>,
    has_chunks: bool,
}

impl<S: Storage> FrameFile<S> {
    pub fn with_storage(mut store: S, base: u64) -> Result<Self, FrameError> {
        let guard = store.lock_frame(false)?;
        if guard.is_some() && !store.is_current() {
            // It was replaced before we had the lock.
            store = store.reopen()?;
        }
        let store = Arc::new(store);
        let shared = Shared::of(&*store, base)?;
        let version = Self::present_version(&store, base, &shared, guard.as_ref())?;
        if guard.is_some() && version.stamp().is_none() {
            Self::wait_until_settled(&store, &shared, &version);
        }
        Ok(Self {
            snapshot: Snapshot {
                store,
                base,
                version,
                shared,
            },
            options: Options::default(),
        })
    }

    /// What the file has now, shared with the other handles.
    fn present_version(
        store: &Arc<S>,
        base: u64,
        shared: &Shared,
        guard: Option<&FrameLockGuard>,
    ) -> Result<Arc<Version>, FrameError> {
        let mut state = lock(&shared.state);
        if let Some(state) = state.as_mut() {
            let found = match state.version.presence_in(&**store, base) {
                // It got shorter just now.
                Err(FrameError::Io(err)) if err.kind() == std::io::ErrorKind::UnexpectedEof => {
                    Presence::No
                }
                found => found?,
            };
            // Somebody else that uses locks may have changed it and changed it back.
            let may_differ = !shared.is_current(guard) && !state.is_unchanged(&**store, found);
            if found != Presence::No && !may_differ {
                if found == Presence::Likely && state.version.stamp().is_some() {
                    // Without chunks. Somebody added some and took them out, or our marker is
                    // lost.
                    state.distrust();
                    shared.set_marks(vec![state.version.mark().without_end()]);
                }
                shared.has_looked(guard);
                return Ok(state.version.clone());
            }
        }
        let settled = store.settled();
        let (version, list) = Version::load(&**store, base)?;
        let version = Arc::new(version);
        shared.set_marks(vec![version.mark()]);
        match &mut *state {
            Some(state) => state.replace(version.clone(), list),
            None => *state = Some(State::new(version.clone(), list)),
        }
        if let Some(state) = &mut *state {
            state.settled = settled;
        }
        shared.has_looked(guard);
        Ok(version)
    }

    /// Someone who takes the lock and changes nothing must not cost older versions their
    /// chunks. For a frame without a stamp only the time of the file tells, but not directly
    /// after it was written. The caller has the lock.
    fn wait_until_settled(store: &S, shared: &Shared, version: &Arc<Version>) {
        let is_settled = |settled: Option<SystemTime>| {
            let mut state = lock(&shared.state);
            match &mut *state {
                Some(state) if Arc::ptr_eq(&state.version, version) => {
                    state.settled = state.settled.or(settled);
                    state.settled.is_some()
                }
                _ => true,
            }
        };
        if !is_settled(None) && !is_settled(store.settled()) {
            std::thread::sleep(CLOCK_STEP);
            is_settled(store.settled());
        }
    }

    /// Hold on to the present version.
    pub fn snapshot(&self) -> Snapshot<S> {
        self.snapshot.clone()
    }

    /// Go on with the version that is in the file now. Tells whether it is another one.
    pub fn refresh(&mut self) -> Result<bool, FrameError> {
        let guard = self.store.lock_frame(false)?;
        if !self.store.is_current() {
            let options = self.options;
            *self = Self::with_storage(self.store.reopen()?, self.base)?;
            self.options = options;
            return Ok(true);
        }
        let version = Self::present_version(&self.store, self.base, &self.shared, guard.as_ref())?;
        let is_other = !Arc::ptr_eq(&version, &self.snapshot.version);
        self.snapshot.version = version;
        Ok(is_other)
    }

    /// Do `change` while nobody else changes the frame, unless somebody already has.
    fn with_state<T>(
        &mut self,
        change: impl FnOnce(&mut Self, &mut State) -> Result<T, FrameError>,
    ) -> Result<T, FrameError> {
        let frame_guard = self.store.lock_frame(true)?;
        let shared = self.shared.clone();
        let is_poisoned = shared.state.is_poisoned();
        let mut guard = lock(&shared.state);
        if is_poisoned {
            shared.state.clear_poison();
            if let Some(state) = &mut *guard {
                let (version, list) = Version::load(&*self.store, self.base)?;
                shared.set_marks(vec![version.mark()]);
                state.replace(Arc::new(version), list);
            }
        }
        let _file_lock = FileLock::new(&self.store)?;
        let is_present = guard
            .as_ref()
            .is_some_and(|state| Arc::ptr_eq(&state.version, &self.snapshot.version));
        if !is_present || !self.store.is_current() {
            return Err(FrameError::Changed);
        }
        let state = guard.as_mut().expect("checked before");
        let found = self.version.presence_in(&*self.store, self.base)?;
        if !shared.is_current(frame_guard.as_ref()) && !state.is_unchanged(&*self.store, found) {
            return Err(FrameError::Changed);
        }
        match found {
            Presence::Sure => {}
            Presence::Likely => state.distrust(),
            Presence::No => return Err(FrameError::Changed),
        }
        shared.has_looked(frame_guard.as_ref());
        self.claim(state)?;
        state.prepare(&*self.store, self.base)?;
        change(self, state)
    }

    /// Give the version of another process a new stamp before anything is written to its free
    /// space, if that process still read older versions when it wrote this one. It takes the
    /// header for a sign that nobody else used the space of their chunks. So it would not
    /// notice what is written there until the switch. This way it does.
    ///
    /// This is one small write to a part that C does not read. If the process is killed in
    /// the middle of it, there is just no list of free space.
    fn claim(&self, state: &mut State) -> Result<(), FrameError> {
        if !state.has_foreign_readers {
            return Ok(());
        }
        let (store, version) = (&*self.store, &*state.version);
        let stamp = new_stamp();
        let (at, old, new, seal) = if version.has_chunks() {
            let Some(list) = &state.list else {
                state.has_foreign_readers = false;
                return Ok(());
            };
            let end = list.with_stamp(&stamp);
            let at = self.base + version.list_end_at();
            let old = read_part(store, at, LIST_END as u64)?;
            (at, old, end.clone(), version.new_seal(stamp, end))
        } else {
            // There is no list, but the file is longer then.
            let len = version.frame_len;
            let size = store.size()?;
            let marker = match size > self.base + version.file_len() {
                true => marker_at(store, self.base, len, size)?,
                false => None,
            };
            let Some(marker) = marker else {
                state.has_foreign_readers = false;
                return Ok(());
            };
            let new = Marker { stamp, ..marker };
            let seal = version.new_seal(stamp, Vec::new());
            (self.base + len, marker.to_bytes(), new.to_bytes(), seal)
        };
        // Readers in this process go on with it.
        self.shared
            .set_marks(vec![version.mark(), seal.mark.clone()]);
        let written = store.write_at(&new, at);
        if written.is_err() {
            let _ = store.write_at(&old, at);
            self.shared.set_marks(vec![version.mark()]);
        } else {
            self.shared.set_marks(vec![seal.mark.clone()]);
            version.set_seal(seal);
            state.has_foreign_readers = false;
        }
        Ok(written?)
    }

    /// Change the frame. After an error the old version is still there, in the file and for
    /// this handle, except for [`FrameError::NotSynced`], [`FrameError::Unknown`] and
    /// [`FrameError::Unfinished`]. The last one is only possible if the replaced chunks take
    /// more than [`PART_BYTES`]. The edit is checked as a whole before anything is written.
    pub fn commit(&mut self, edit: &Edit) -> Result<(), FrameError> {
        self.commit_to(edit, None)
    }

    /// The caller may know header and trailer after the edit, see [`Part::target`].
    fn commit_to(
        &mut self,
        edit: &Edit,
        target: Option<&(Vec<u8>, Vec<u8>)>,
    ) -> Result<(), FrameError> {
        // Others that use locks see the edit as a whole.
        let _guard = self.store.lock_frame(true)?;
        let count = edit.replaced.len();
        let whole = Part {
            replaced: &edit.replaced,
            edit: Some(edit),
            target,
        };
        let is_large = count_of_part(&edit.replaced) < count;
        // The header and trailer in the end, if the edit is not done yet.
        let in_the_end = self.with_state(|this, state| {
            let old = state.version.clone();
            let plan = Plan::new(&*this.store, this.base, &old, &whole)?;
            if is_large && plan.can_be_split(&*this.store, this.base, &old, &edit.replaced)? {
                return Ok(Some((plan.header, plan.trailer)));
            }
            // Other handles do not count this one.
            drop(old);
            this.apply(state, &plan).map(|()| None)
        })?;
        let Some(in_the_end) = in_the_end else {
            return Ok(());
        };

        let mut done = 0;
        while done < count {
            let end = done + count_of_part(&edit.replaced[done..]);
            let is_last = end == count;
            let part = Part {
                replaced: &edit.replaced[done..end],
                edit: is_last.then_some(edit),
                target: is_last.then_some(&in_the_end),
            };
            let result = self.with_state(|this, state| {
                let plan = Plan::new(&*this.store, this.base, &state.version, &part)?;
                this.apply(state, &plan)
            });
            match result {
                Ok(()) => done = end,
                Err(err) if is_last && matches!(err, FrameError::NotSynced(_)) => return Err(err),
                Err(err) => {
                    if matches!(err, FrameError::NotSynced(_)) {
                        done = end;
                    }
                    if done == 0 {
                        return Err(err);
                    }
                    let error = Box::new(err);
                    return Err(FrameError::Unfinished { done, error });
                }
            }
        }
        Ok(())
    }

    fn apply(&mut self, state: &mut State, plan: &Plan) -> Result<(), FrameError> {
        let old = &state.version;
        if plan.table == old.offsets && plan.header == old.header && plan.trailer == old.trailer {
            return Ok(());
        }
        if plan.header.len() != old.header.len() {
            // All chunks move.
            return self.rewrite(state, plan).map_err(|err| match err {
                FrameError::NoRoom => FrameError::NotInPlace("metalayers of another length"),
                err => err,
            });
        }
        state.space().begin();
        let done = match plan.table.is_empty() {
            true => self.empty(state, plan),
            false => self.apply_in_place(state, plan, true, 0),
        };
        match done {
            Err(FrameError::NoRoom) => self.rewrite(state, plan),
            done => done,
        }
    }

    /// What is behind the frame.
    fn room(&self, version: &Version) -> Result<Room, FrameError> {
        let size = self.store.size()? - self.base;
        let (len, end) = (version.frame_len, version.end());
        let rest = size - len;
        if rest == 0 {
            return Ok(Room::Open);
        }
        if rest < MARKER {
            // Maybe the process was killed while it wrote the marker.
            let found = read_part(&*self.store, self.base + len, rest)?;
            let start = [&MARKER_MAGIC[..], &len.to_le_bytes()].concat();
            let start = &start[..found.len().min(16)];
            return Ok(match found.starts_with(start) {
                true => Room::Open,
                false => Room::UpTo(end),
            });
        }
        let marker = marker_at(&*self.store, self.base, len, self.base + size)?;
        let smallest = |marker: &Marker| marker.was.min(marker.end).min(size);
        let Some(marker) = marker.filter(|marker| smallest(marker) >= len + MARKER) else {
            return Ok(Room::UpTo(end));
        };
        Ok(match size == marker.was || size == marker.end {
            true => Room::Open,
            false => Room::UpTo(smallest(&marker) - version.header.len() as u64),
        })
    }

    /// Do `plan` with an open transaction in `state.space`, which this ends. New chunks go
    /// to `floor` or behind it.
    fn apply_in_place(
        &mut self,
        state: &mut State,
        plan: &Plan,
        with_reserve: bool,
        floor: u64,
    ) -> Result<(), FrameError> {
        // Apart from the state and this handle.
        let is_pinned = Arc::strong_count(&state.version) > 2;
        let mut rested = Vec::new();
        let done = self
            .place(state, plan, with_reserve, floor, is_pinned, &mut rested)
            .and_then(|(room, changes, next)| {
                let not_synced = self.publish(state, room, changes)?;
                Ok((next, not_synced))
            });
        self.finish(state, done, &plan.removed, rested)
    }

    fn finish(
        &mut self,
        state: &mut State,
        done: Result<(Next, Option<std::io::Error>), FrameError>,
        removed: &[u64],
        rested: Vec<u64>,
    ) -> Result<(), FrameError> {
        let (next, not_synced) = match done {
            Ok(done) => done,
            Err(err) => {
                state.space().rollback();
                state.lengths.clear();
                for start in rested {
                    state.resting.remove(&start);
                }
                return Err(err);
            }
        };
        state.space().keep();
        state.data_end = next.data_end;
        state.has_foreign_readers = false;
        state.settled = None;
        for offset in removed {
            state.lengths.remove(offset);
        }
        for (offset, length) in next.lengths {
            state.lengths.insert(offset, length);
            state.largest_chunk = state.largest_chunk.max(length);
        }
        let version = Arc::new(next.version);
        let old = std::mem::replace(&mut state.version, version.clone());
        self.snapshot.version = version;
        state.pin(old);
        match not_synced {
            Some(err) => Err(FrameError::NotSynced(err)),
            None => Ok(()),
        }
    }

    /// Let the chunk at `offset` rest if older versions use it, or the present one if
    /// `is_pinned`.
    fn rest(
        &self,
        state: &mut State,
        offset: u64,
        is_pinned: bool,
        rested: &mut Vec<u64>,
    ) -> Result<(), FrameError> {
        // Where a used version has a chunk, no other chunk has come since then.
        let has_it = |version: &Weak<Version>| {
            let version = version.upgrade();
            version.is_some_and(|version| version.by_place().binary_search(&offset).is_ok())
        };
        let users = state.pinned.iter().filter(|(_, version)| has_it(version));
        let mut users: Vec<u64> = users.map(|&(pin, _)| pin).collect();
        if is_pinned {
            users.push(state.next_pin);
        }
        if !users.is_empty() {
            let end = offset + state.length(&*self.store, self.base, offset)?;
            state.resting.insert(offset, (end, users));
            rested.push(offset);
        }
        Ok(())
    }

    /// Choose places for everything, and note in `state.space` what is free afterwards.
    fn place<'p>(
        &self,
        state: &mut State,
        plan: &'p Plan,
        with_reserve: bool,
        floor: u64,
        is_pinned: bool,
        rested: &mut Vec<u64>,
    ) -> Result<(Room, Changes<'p>, Next), FrameError> {
        let store = &*self.store;
        let old = state.version.clone();
        let room = self.room(&old)?;
        let floor = floor.max(state.floor());
        if plan.table.len() > (i32::MAX as usize - BLOSC2_MAX_OVERHEAD) / 8 {
            return Err(FrameError::NotInPlace("too many chunks"));
        }
        let old_end = state.data_end;

        let mut chunks = Vec::new();
        let mut taken = Vec::new();
        let mut offsets_of_new = Vec::with_capacity(plan.new.len());
        for chunk in &plan.new {
            let (bytes, place) = match chunk {
                NewChunk::Special(mark) => {
                    offsets_of_new.push(*mark);
                    continue;
                }
                NewChunk::Stored { bytes, place } => (bytes, place),
            };
            let len = bytes.len() as u64;
            let place = match place {
                Some(place) => *place,
                None => {
                    // The space behind the last chunk only if nothing else fits. Otherwise
                    // the end of the file would creep up.
                    let bounds = (floor, old_end);
                    let mut gap = state.find_gap(store, self.base, len, bounds, &taken)?;
                    if gap.is_none() && !state.is_complete && !state.is_probed {
                        state.probe(store, self.base, len, &taken)?;
                        gap = state.find_gap(store, self.base, len, bounds, &taken)?;
                        // Do not look again and again when there is nothing.
                        state.is_probed = gap.is_none();
                    }
                    let gap = gap.or_else(|| {
                        let mut writable = state.writable(old_end.max(floor), room);
                        writable
                            .find(|(start, end)| end - start >= len)
                            .map(|(start, _)| start)
                    });
                    let place = gap.ok_or(FrameError::NoRoom)?;
                    state.space().take(place, place + len);
                    place
                }
            };
            taken.push((place, place + len));
            offsets_of_new.push(place);
            chunks.push((place, Cow::Borrowed(&**bytes)));
        }

        let offsets: Vec<u64> = plan
            .table
            .iter()
            .map(|&entry| match is_new(entry) {
                true => offsets_of_new[new_index(entry)],
                false => entry,
            })
            .collect();
        let lengths: Vec<(u64, u64)> = taken
            .iter()
            .map(|&(start, end)| (start, end - start))
            .collect();
        let places = places_after(&old, &offsets, &plan.removed, &lengths);
        let new_lengths: HashMap<u64, u64> = lengths.iter().copied().collect();
        let end_of = |state: &mut State, place: u64| match new_lengths.get(&place) {
            Some(length) => Ok::<u64, FrameError>(place + length),
            None => Ok(place + state.length(store, self.base, place)?),
        };
        let (data_end, tail_from) = match places.last() {
            // C wants more than an extended header between the last chunk and the index.
            Some(&last) => {
                let end = end_of(state, last)?;
                (end, end.max(last + MARKER))
            }
            None => (0, 0),
        };
        // What the present version still uses is not in there yet.
        let candidates: Vec<(u64, u64)> = state.writable(tail_from.max(floor), room).collect();

        // Everything between the chunks that stay is free after the switch.
        let mut last_gap = None;
        for &offset in &plan.removed {
            let after = places.partition_point(|&place| place < offset);
            if places.get(after) == Some(&offset) {
                continue;
            }
            let next = places.get(after).copied().unwrap_or(LIMIT);
            let start = match after {
                0 => 0,
                _ => end_of(state, places[after - 1])?,
            };
            if start > offset.min(next) {
                return Err(corrupt("chunks overlap"));
            }
            self.rest(state, offset, is_pinned, rested)?;
            if last_gap != Some((start, next)) || !rested.is_empty() {
                state.give(start, next, &[]);
                last_gap = Some((start, next));
            }
        }

        let index = frame::build_offsets_chunk(&frame::offsets_bytes(&offsets));
        let smallest = 32.max(data_end / places.len().max(1) as u64 / 16);
        let gaps = listed_gaps(state, data_end, smallest);
        let (pairs, count) = encode_gaps(gaps.into_iter());
        let tail_len = index.len() + pairs.len() + LIST_END + plan.trailer.len();
        if tail_len > i32::MAX as usize {
            return Err(FrameError::NotInPlace("index and trailer take over 2 GB"));
        }
        let largest = lengths.iter().map(|&(_, length)| length).max().unwrap_or(0);
        let largest = largest.max(state.largest_chunk);
        let reserve = match with_reserve {
            true => (2 * largest).min(RESERVE_LIMIT.max(largest)),
            false => 0,
        };
        let header_len = old.header.len() as u64;
        let fit = |from| fit_tail(&candidates, from, tail_len as u64, header_len, &old, room);
        let tail_at = fit(tail_from + reserve)
            .or_else(|| fit(tail_from))
            .ok_or(FrameError::NoRoom)?;

        for &(start, _) in &taken {
            state.check_before(store, self.base, start)?;
        }
        state.check_before(store, self.base, tail_at)?;

        let is_complete = state.is_complete;
        let stamp = new_stamp();
        let list_end = finish_list(
            tail_at,
            old.header.len(),
            &index,
            &pairs,
            count,
            ListFlags {
                is_complete,
                is_probed: state.is_probed,
                has_readers: !state.resting.is_empty(),
            },
            &stamp,
        );
        let index_len = index.len();
        let mut tail = index;
        tail.reserve_exact(tail_len - index_len + MARKER as usize);
        tail.extend_from_slice(&pairs);
        tail.extend_from_slice(&list_end);
        let list_len = tail.len() - index_len;
        tail.extend_from_slice(&plan.trailer);
        let mut header = plan.header.clone();
        let frame_len = header_len + tail_at + tail_len as u64;
        header[FRAME_LEN..FRAME_LEN + 8].copy_from_slice(&frame_len.to_be_bytes());
        header[CBYTES..CBYTES + 8].copy_from_slice(&tail_at.to_be_bytes());
        let version = Version::new(
            header.clone(),
            plan.trailer.clone(),
            offsets,
            places,
            index_len as u64,
            &tail[index_len..index_len + list_len],
            Some(stamp),
        );
        let changes = Changes {
            chunks,
            tail_at,
            tail,
            header,
            mark: version.mark(),
            stamp: Some(stamp),
            has_chunks: true,
        };
        let next = Next {
            version,
            lengths,
            data_end,
        };
        Ok((room, changes, next))
    }

    /// Take out all chunks, or change the metadata of a frame without any. The trailer is
    /// directly behind the header then.
    fn empty(&mut self, state: &mut State, plan: &Plan) -> Result<(), FrameError> {
        let trailer_len = plan.trailer.len() as u64;
        let floor = trailer_len + MARKER;
        let old = state.version.clone();
        let is_empty = old.offsets.is_empty();
        if is_empty && plan.trailer != old.trailer {
            // There is only one place for it.
            state.space().keep();
            return Err(FrameError::NoRoom);
        }
        if !is_empty && (old.cbytes < floor || old.by_place().first().is_some_and(|&o| o < floor)) {
            // Make room for the trailer with a version that has the same content.
            let mut chunks = Vec::new();
            for &offset in old.by_place().iter().take_while(|&&offset| offset < floor) {
                let bytes = Cow::Owned(self.read_stored(offset)?);
                chunks.push((offset, NewChunk::Stored { bytes, place: None }));
            }
            let moved = Plan::moves(&old, chunks);
            drop(old);
            self.apply_in_place(state, &moved, false, floor)
                .map_err(FrameError::of_unfinished)?;
            state.space().begin();
        } else {
            drop(old);
        }

        let is_pinned = Arc::strong_count(&state.version) > 2;
        let old = state.version.clone();
        let mut rested = Vec::new();
        let done = (|| {
            let room = self.room(&old)?;
            let is_free = match room {
                _ if is_empty => true,
                Room::UpTo(end) if trailer_len == end => floor_is_free(state, trailer_len, room),
                _ => floor_is_free(state, floor, room),
            };
            if !is_free {
                return Err(FrameError::NoRoom);
            }
            for &offset in old.by_place() {
                self.rest(state, offset, is_pinned, &mut rested)?;
            }
            state.give(0, LIMIT, &[]);
            let mut header = plan.header.clone();
            let frame_len = header.len() as u64 + trailer_len;
            let (tail_at, tail) = match is_empty {
                true => (old.end(), Vec::new()),
                false => (0, plan.trailer.clone()),
            };
            let frame_len = match is_empty {
                true => old.frame_len,
                false => frame_len,
            };
            header[FRAME_LEN..FRAME_LEN + 8].copy_from_slice(&frame_len.to_be_bytes());
            header[CBYTES..CBYTES + 8].copy_from_slice(&0u64.to_be_bytes());
            let stamp = match room {
                // Only the metadata change.
                _ if is_empty => old.stamp(),
                Room::UpTo(end) if trailer_len == end => None,
                _ => Some(new_stamp()),
            };
            let trailer = plan.trailer.clone();
            let version = Version::new(header.clone(), trailer, vec![], vec![], 0, &[], stamp);
            let changes = Changes {
                chunks: Vec::new(),
                tail_at,
                tail,
                header,
                mark: version.mark(),
                stamp,
                has_chunks: false,
            };
            let not_synced = self.publish(state, room, changes)?;
            let lengths = Vec::new();
            let next = Next {
                version,
                lengths,
                data_end: 0,
            };
            Ok((next, not_synced))
        })();
        let is_done = done.is_ok();
        let removed = old.by_place().to_vec();
        drop(old);
        let done = self.finish(state, done, &removed, rested);
        if is_done {
            state.is_complete = true;
        }
        done
    }

    /// Write `changes` and switch to them. Afterwards an error only means that they may not
    /// be on the disk.
    fn publish(
        &self,
        state: &mut State,
        room: Room,
        mut changes: Changes,
    ) -> Result<Option<std::io::Error>, FrameError> {
        let store = &*self.store;
        let old = state.version.clone();
        let (base, header_len, old_len) = (self.base, old.header.len() as u64, old.frame_len);
        let data = base + header_len;
        let new_end = changes.tail_at + changes.tail.len() as u64;
        let new_len = header_len + new_end;
        // What the file has behind the frame of a version without chunks.
        let own_marker = |len, stamp, end| Marker {
            frame_len: len,
            was: len + MARKER,
            end,
            stamp,
        };
        if self.options.sync {
            if state.sync_failed {
                return Err(FrameError::Io(std::io::Error::other(
                    "an earlier change may not be on the disk; close all handles of the file",
                )));
            }
            if state.is_unsynced {
                // The disk could still have an older version, whose chunks are overwritten now.
                state.sync(store)?;
                state.is_unsynced = false;
            }
        }
        let mut size = store.size()? - base;
        let may_cut = room == Room::Open && !state.is_pinned_behind(old.end());

        let is_header_only = changes.chunks.is_empty() && changes.tail.is_empty();
        let written = (|| -> std::io::Result<()> {
            let end = match room {
                _ if is_header_only => new_len,
                Room::UpTo(end) => header_len + end,
                Room::Open => {
                    // What a killed process left. Some systems do not cut open files.
                    if size > old_len && may_cut && store.set_size(base + old_len).is_ok() {
                        size = old_len;
                    }
                    let ends = changes.chunks.iter();
                    let ends = ends.map(|(at, chunk)| header_len + at + chunk.len() as u64);
                    let mut needed = ends.max().unwrap_or(0).max(new_len).max(size);
                    if needed > new_len || !changes.has_chunks {
                        needed = needed.max(new_len + MARKER);
                    }
                    if needed > size {
                        let was = size.max(old_len + MARKER);
                        size = needed.max(was);
                        let marker = Marker {
                            frame_len: old_len,
                            was,
                            end: size,
                            stamp: old.stamp().unwrap_or_default(),
                        };
                        store.write_at(&marker.to_bytes(), base + old_len)?;
                        store.set_size(base + size)?;
                    }
                    size
                }
            };
            if new_len < end {
                let stamp = changes.stamp.unwrap_or_default();
                let mut marker = own_marker(new_len, stamp, end);
                if changes.has_chunks || room != Room::Open {
                    // It is not cut there.
                    marker.was = end;
                }
                changes.tail.extend(marker.to_bytes());
            }
            for (place, chunk) in &changes.chunks {
                store.write_at(chunk, data + place)?;
            }
            if !changes.tail.is_empty() {
                store.write_at(&changes.tail, data + changes.tail_at)?;
            }
            if self.options.sync {
                state.sync(store)?;
            }
            Ok(())
        })();
        if let Err(err) = written {
            if may_cut && !is_header_only {
                let is_cut = store.set_size(base + old_len).is_ok();
                if let (true, false, Some(stamp)) = (is_cut, old.has_chunks(), old.stamp()) {
                    // Without it, the next edit just does not trust what is known.
                    let marker = own_marker(old_len, stamp, old_len + MARKER);
                    let _ = store.write_at(&marker.to_bytes(), base + old_len);
                }
            }
            return Err(err.into());
        }

        // Readers take either one from here on.
        self.shared
            .set_marks(vec![old.mark(), changes.mark.clone()]);
        let switched = self.switch(&old.header, &changes.header);
        match &switched {
            Ok(()) => self.shared.set_marks(vec![changes.mark]),
            Err(FrameError::Unknown(_)) => {}
            Err(_) => self.shared.set_marks(vec![old.mark()]),
        }
        switched?;
        let mut not_synced = None;
        state.is_unsynced = true;
        if self.options.sync {
            not_synced = state.sync(store).err();
            state.is_unsynced = not_synced.is_some();
        }
        let may_cut = room == Room::Open && !state.is_pinned_behind(new_end);
        let file_len = match (changes.has_chunks, changes.stamp) {
            (false, Some(_)) => new_len + MARKER,
            _ => new_len,
        };
        state.is_long = size > file_len && room == Room::Open;
        if state.is_long && may_cut && not_synced.is_none() {
            state.is_long = false;
            // The marker says that this is ours if it does not work.
            let _ = store.set_size(base + file_len);
        }
        Ok(not_synced)
    }

    /// Write what differs in the header, in one piece. After an error the old one is there.
    fn switch(&self, old: &[u8], new: &[u8]) -> Result<(), FrameError> {
        let differs = |idx: &usize| old[*idx] != new[*idx];
        let Some(first) = (0..new.len()).find(differs) else {
            return Ok(());
        };
        let last = (0..new.len()).rev().find(differs).unwrap_or(first);
        let store = &*self.store;
        let pos = self.base + first as u64;
        let Err(err) = store.write_at(&new[first..=last], pos) else {
            return Ok(());
        };
        let read = || read_part(store, self.base, old.len() as u64).ok();
        match read() {
            Some(now) if now == new => return Ok(()),
            Some(now) if now == old => return Err(FrameError::Io(err)),
            _ => {}
        }
        // Only a part was written.
        let _ = store.write_at(&old[first..=last], pos);
        match read() {
            Some(now) if now == old => Err(FrameError::Io(err)),
            Some(now) if now == new => Ok(()),
            _ => Err(FrameError::Unknown(err)),
        }
    }

    /// Put a new file in the place of this one, if it is small. The transaction in
    /// `state.space` is over already.
    fn rewrite(&mut self, state: &mut State, plan: &Plan) -> Result<(), FrameError> {
        if self.store.has_other_links()? {
            return Err(FrameError::NotInPlace("the file has other hard links"));
        }
        let old = state.version.clone();
        let limit = self.options.rewrite_limit;
        let header_len = old.header.len() as u64;
        let size = self.store.size()?;
        let behind = match self.room(&old)? {
            Room::Open => size,
            Room::UpTo(end) => self.base + header_len + end,
        };
        let check = |len: u64| match len > limit {
            true => Err(FrameError::NoRoom),
            false => Ok(()),
        };
        let around = self.base + (size - behind);
        check(around)?;

        let mut data: Vec<u8> = Vec::new();
        let mut offsets = Vec::with_capacity(plan.table.len());
        let mut places = HashMap::new();
        for &entry in &plan.table {
            let place = data.len() as u64;
            if is_new(entry) {
                match &plan.new[new_index(entry)] {
                    NewChunk::Special(mark) => offsets.push(*mark),
                    NewChunk::Stored { bytes, .. } => {
                        offsets.push(place);
                        data.extend_from_slice(bytes);
                    }
                }
            } else if !is_stored(entry) {
                offsets.push(entry);
            } else if let Some(&place) = places.get(&entry) {
                offsets.push(place);
            } else {
                let length = state.length(&*self.store, self.base, entry)?;
                check(around + place + length)?;
                data.extend(self.read_stored(entry)?);
                places.insert(entry, place);
                offsets.push(place);
            }
        }
        let mut header = plan.header.clone();
        let mut tail = Vec::new();
        let stamp = new_stamp();
        if !offsets.is_empty() {
            // As much as C wants between the last chunk and the index.
            data.resize(data.len() + MARKER as usize, 0);
            let mut index = frame::build_offsets_chunk(&frame::offsets_bytes(&offsets));
            let len = header.len() + data.len() + index.len() + LIST_END + plan.trailer.len();
            if len as u64 == old.frame_len {
                data.push(0);
            }
            let flags = ListFlags {
                is_complete: true,
                is_probed: true,
                has_readers: false,
            };
            let cbytes = data.len() as u64;
            let list_end = finish_list(cbytes, header.len(), &index, &[], 0, flags, &stamp);
            tail.append(&mut index);
            tail.extend(list_end);
        }
        tail.extend_from_slice(&plan.trailer);
        let frame_len = (header.len() + data.len() + tail.len()) as u64;
        // Another frame behind it is expected directly at its end.
        if offsets.is_empty() && behind == size {
            let end = frame_len + MARKER;
            let marker = Marker {
                frame_len,
                was: end,
                end,
                stamp,
            };
            tail.extend(marker.to_bytes());
        }
        check(around + frame_len)?;
        header[FRAME_LEN..FRAME_LEN + 8].copy_from_slice(&frame_len.to_be_bytes());
        header[CBYTES..CBYTES + 8].copy_from_slice(&(data.len() as u64).to_be_bytes());

        let mut content = read_part(&*self.store, 0, self.base)?;
        content.extend(header);
        content.append(&mut data);
        content.append(&mut tail);
        content.extend(read_part(&*self.store, behind, size - behind)?);
        // Reading it now cannot fail after the file is in place.
        let (mut version, list) = Version::load(&Content(&content), self.base)?;
        let replaced = match self.store.replace(&content, self.options.sync) {
            Err(err) if err.kind() == std::io::ErrorKind::Unsupported => {
                return Err(FrameError::NoRoom);
            }
            replaced => replaced?,
        };
        let store = Arc::new(replaced.store.map_err(FrameError::Unknown)?);
        // Without knowing who else has the file, others are like another process.
        let shared = Shared::of(&*store, self.base).unwrap_or_default();
        let version = if Arc::ptr_eq(&shared, &self.shared) {
            // On systems without inodes. Others go on reading the old file.
            let version = Arc::new(version);
            shared.set_marks(vec![version.mark()]);
            state.go_on_with(version.clone(), list);
            state.pinned.clear();
            state.unknown_pins = None;
            version
        } else {
            // Somebody can have opened the new file already, and even changed it.
            let mut present = lock(&shared.state);
            // The state can also be left from a removed file that had the same number.
            let is_there = version.presence_in(&*store, self.base);
            let is_there = is_there.is_ok_and(|found| found != Presence::No);
            match &mut *present {
                Some(state) if state.version.is_same(&version) => state.version.clone(),
                Some(state) if is_there => {
                    let version = Arc::new(version);
                    shared.go_on_from(&self.shared);
                    shared.set_marks(vec![version.mark()]);
                    state.replace(version.clone(), list);
                    version
                }
                Some(_) => {
                    version.is_lost = true.into();
                    Arc::new(version)
                }
                None => {
                    let version = Arc::new(version);
                    shared.go_on_from(&self.shared);
                    shared.set_marks(vec![version.mark()]);
                    *present = Some(State::new(version.clone(), list));
                    version
                }
            }
        };
        self.snapshot = Snapshot {
            store,
            base: self.base,
            version,
            shared,
        };
        match replaced.not_synced {
            Some(err) => Err(FrameError::NotSynced(err)),
            None => Ok(()),
        }
    }

    /// Cut off what only older versions used at the end of the file, once nobody reads them
    /// any more. Otherwise the next edit does that.
    pub fn trim(&mut self) -> Result<(), FrameError> {
        let shared = self.shared.clone();
        if !lock(&shared.state)
            .as_ref()
            .is_some_and(|state| state.is_long)
        {
            return Ok(());
        }
        self.with_state(|this, state| {
            let version = state.version.clone();
            let is_open = this.room(&version)? == Room::Open;
            if is_open && !state.is_pinned_behind(version.end()) {
                this.store.set_size(this.base + version.file_len())?;
                state.is_long = false;
            }
            Ok(())
        })
    }

    /// Move chunks from the end into gaps, up to about `max_bytes`, and cut the file. Each
    /// [`PART_BYTES`] are switched at once, so this can be stopped any time. Call it again
    /// until it is done. The first calls may only look for gaps, if others wrote the file.
    ///
    /// Chunks only move towards the start, so this comes to an end.
    pub fn compact(&mut self, max_bytes: u64) -> Result<Compacted, FrameError> {
        let max_bytes = max_bytes.max(1);
        let mut moved = 0;
        let mut probes = COMPACT_PROBES;
        while moved < max_bytes {
            let limit = (max_bytes - moved).min(PART_BYTES);
            let step = self.with_state(|this, state| this.compact_part(state, limit, &mut probes));
            match step? {
                Step::Moved(bytes) => moved += bytes,
                Step::Stamped => {}
                Step::Paused => return Ok(Compacted { moved, done: false }),
                Step::Done => return Ok(Compacted { moved, done: true }),
            }
        }
        Ok(Compacted { moved, done: false })
    }

    fn compact_part(
        &mut self,
        state: &mut State,
        limit: u64,
        probes: &mut usize,
    ) -> Result<Step, FrameError> {
        if state.version.stamp().is_none() && state.version.offsets.len() > *probes {
            // Looking at all chunks takes several calls, but what the first ones find is only
            // kept for a version with a stamp.
            state.space().begin();
            let plan = Plan::moves(&state.version, Vec::new());
            match self.apply_in_place(state, &plan, false, 0) {
                Ok(()) => return Ok(Step::Stamped),
                // Then all in this call.
                Err(FrameError::NoRoom) => *probes = usize::MAX,
                Err(err) => return Err(err),
            }
        }
        let old = state.version.clone();
        let places = old.by_place();
        if !state.is_complete {
            let first = places.partition_point(|&place| place < state.scanned_to);
            for &offset in &places[first..] {
                if *probes == 0 {
                    return Ok(Step::Paused);
                }
                *probes -= 1;
                state.learn(&*self.store, self.base, offset, &[])?;
                state.scanned_to = offset + 1;
            }
            state.is_complete = true;
        }
        state.space().begin();
        let floor = state.floor();
        let (mut bytes, mut misses) = (0, 0);
        let mut chunks = Vec::new();
        let mut taken = Vec::new();
        let found = (|| {
            for &offset in places.iter().rev() {
                let length = state.length(&*self.store, self.base, offset)?;
                if bytes >= limit || misses >= COMPACT_MISSES {
                    break;
                }
                if bytes > 0 && bytes + length > limit {
                    break;
                }
                let bounds = (floor, offset);
                let gap = state.find_gap(&*self.store, self.base, length, bounds, &taken)?;
                let Some(place) = gap else {
                    misses += 1;
                    continue;
                };
                state.space().take(place, place + length);
                taken.push((place, place + length));
                bytes += length;
                let chunk = NewChunk::Stored {
                    bytes: Cow::Owned(self.read_stored(offset)?),
                    place: Some(place),
                };
                chunks.push((offset, chunk));
            }
            Ok(())
        })();
        if let Err(err) = found {
            state.space().rollback();
            state.lengths.clear();
            return Err(err);
        }
        if chunks.is_empty() {
            // The index can still go down to the last chunk.
            let data_end = state.data_end;
            let tail = old.end() - old.cbytes + 2 * MARKER + LIST_END as u64 + 2 * LENGTH_CYCLE;
            let is_low = old.cbytes < floor.max(data_end) + tail;
            if places.is_empty() || is_low || !floor_is_free_at(state, data_end, tail) {
                state.space().rollback();
                return Ok(Step::Done);
            }
        }
        let plan = Plan::moves(&old, chunks);
        drop(old);
        match self.apply_in_place(state, &plan, false, 0) {
            // The index moves only once, as somebody may still use the space below it.
            Ok(()) if bytes == 0 => Ok(Step::Done),
            Ok(()) => Ok(Step::Moved(bytes)),
            Err(FrameError::NoRoom) => Ok(Step::Done),
            Err(err) => Err(err),
        }
    }
}

/// What one part of [`FrameFile::compact`] did.
enum Step {
    /// Compressed bytes, not 0.
    Moved(u64),
    /// Only a new index with a stamp.
    Stamped,
    /// There are more chunks to look at than one call may do.
    Paused,
    Done,
}

/// How many of these chunks come into one part, see [`PART_BYTES`].
fn count_of_part(chunks: &[(usize, Cow<'_, [u8]>)]) -> usize {
    let mut bytes = 0;
    let fitting = chunks.iter().take_while(|(_, chunk)| {
        let is_first = bytes == 0;
        bytes += chunk.len() as u64;
        is_first || bytes <= PART_BYTES
    });
    fitting.count()
}

/// The version after a switch and the lengths of its new chunks.
struct Next {
    version: Version,
    lengths: Vec<(u64, u64)>,
    data_end: u64,
}

/// Whether the first `len` bytes behind the header can be written.
fn floor_is_free(state: &State, len: u64, room: Room) -> bool {
    let first = state.writable(0, room).next();
    first.is_some_and(|(start, end)| start == 0 && end >= len)
}

fn floor_is_free_at(state: &State, start: u64, len: u64) -> bool {
    let space = state.space.as_ref().expect("prepared before");
    space.is_free(start, start + len)
}

/// Offsets of the stored chunks in ascending order, without sorting all of them if possible.
fn places_after(old: &Version, offsets: &[u64], removed: &[u64], new: &[(u64, u64)]) -> Vec<u64> {
    let before = old.by_place();
    let stored = old.offsets.iter().filter(|&&offset| is_stored(offset));
    let mut added: Vec<u64> = new.iter().map(|&(offset, _)| offset).collect();
    added.sort_unstable();
    if stored.count() != before.len() {
        // Some chunks are used more than once.
        let stored = offsets.iter().copied().filter(|&offset| is_stored(offset));
        let mut places: Vec<u64> = stored.collect();
        places.sort_unstable();
        places.dedup();
        return places;
    }
    let mut removed = removed.to_vec();
    removed.sort_unstable();
    let mut removed = removed.into_iter().peekable();
    let mut added = added.into_iter().peekable();
    let mut places = Vec::with_capacity(before.len() + new.len());
    for &place in before {
        while let Some(new) = added.next_if(|&new| new < place) {
            places.push(new);
        }
        if removed.next_if_eq(&place).is_none() {
            places.push(place);
        }
    }
    places.extend(added);
    places
}

/// Gaps below `data_end` of at least `smallest` bytes, for the list in the file. Smaller ones
/// are found again together with a chunk next to them.
fn listed_gaps(state: &State, data_end: u64, smallest: u64) -> Vec<(u64, u64)> {
    let space = state.space.as_ref().expect("prepared before");
    let gaps = space.gaps_from(0).map(|gap| (gap.start, gap.end));
    let mut gaps: Vec<_> = gaps.take_while(|&(start, _)| start < data_end).collect();
    if !state.resting.is_empty() {
        // Other processes do not know who reads here.
        let resting = state.resting.iter().map(|(&start, &(end, _))| (start, end));
        gaps.extend(resting.filter(|&(start, _)| start < data_end));
        gaps.sort_unstable();
        gaps.dedup_by(|next, last| {
            let is_next = next.0 == last.1;
            if is_next {
                last.1 = next.1;
            }
            is_next
        });
    }
    gaps.retain(|&(start, end)| end - start >= smallest && end <= data_end);
    gaps
}

/// The lowest place for index, list and trailer in `candidates` from `from` on.
fn fit_tail(
    candidates: &[(u64, u64)],
    from: u64,
    len: u64,
    header_len: u64,
    old: &Version,
    room: Room,
) -> Option<u64> {
    // Another frame length than the last versions had.
    let wanted = (old.frame_len + 1) % LENGTH_CYCLE;
    candidates.iter().find_map(|&(start, end)| {
        let start = start.max(from);
        let shift = |at: u64| {
            let rest = (header_len + at + len) % LENGTH_CYCLE;
            (wanted + LENGTH_CYCLE - rest) % LENGTH_CYCLE
        };
        let fits = |at: &u64| {
            let is_exact = room == Room::UpTo(at + len);
            header_len + at + len != old.frame_len
                && (at + len + MARKER <= end || (is_exact && at + len <= end))
        };
        let places = [start + shift(start), start, start + 1];
        let exact = end.checked_sub(len).filter(|&at| at >= start);
        places.into_iter().chain(exact).find(fits)
    })
}

#[cfg(test)]
mod tests;
