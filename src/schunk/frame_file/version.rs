//! Reading: what a frame file held at some time.

use super::free_space::{FreeSpace, LIMIT};
use super::storage::{read_file_at, Shared, Storage};
use super::{
    corrupt, corrupt_part, marker_at, FrameError, FrameFile, Marker, MARKER, MARKER_STAMP,
};
use crate::compress::{self, MaskOf, StoredChunk, FIRST_READ};
use crate::constants::*;
use crate::header::ChunkHeader;
use crate::schunk::frame::{self, FrameChunkSpec};
use crate::schunk::read_ahead::{OneByOne, Reads};
use crate::schunk::{FrameLockGuard, Metalayer};
use std::fs::File;
use std::io::ErrorKind;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;
use zstd_pure_rs::common::xxhash::XXH64;

pub(super) const HEADER_MIN: usize = 87;
/// Trailer without VL-metalayers.
const TRAILER_MIN: u64 = 35;
/// The end of the trailer: its length and a fingerprint.
const TRAILER_END: usize = 23;

pub(super) const FRAME_LEN: usize = 16;
pub(super) const FLAGS: usize = 25;
pub(super) const NBYTES: usize = 30;
pub(super) const CBYTES: usize = 39;
const TYPESIZE: usize = 48;
const BLOCKSIZE: usize = 53;
pub(super) const CHUNKSIZE: usize = 58;
pub(super) const HAS_VLMETA: usize = 68;

const LIST_MAGIC: &[u8; 8] = b"b2free\0\x03";
/// Length of what follows the pairs of the list of free space.
pub(super) const LIST_END: usize = 48;
/// Where the stamp is in it.
const LIST_STAMP: usize = 24;
/// Set in the flags of the list if there may be more gaps than it says.
const LIST_IS_INCOMPLETE: u32 = 1;
/// Set if looking for more was of no use.
const LIST_IS_PROBED: u32 = 2;
/// Set if the process that wrote this still read older versions. Their chunks count as free,
/// but nobody else may write there before the stamp is another one, see
/// [`super::FrameFile::claim`].
const LIST_HAS_READERS: u32 = 4;

/// Parts of a file that are longer than this must not have a hole of this size.
const DENSE_STEP: u64 = 16 << 20;
/// Index entries of stored chunks for each byte of a compressed index, at most. Evenly
/// spaced chunks compress to less than a hundredth.
const MAX_INDEX_RATIO: u64 = 512;

/// How much of a chunk is read at first, at most, to have the table of its blocks. The number
/// of blocks comes from the frame, and may be wrong.
const MAX_TABLE_READ: u64 = 64 << 10;

/// Different for every version that this crate writes, also by other processes. Only the
/// metadata can change while it stays, see [`super`].
pub(in crate::schunk) type Stamp = [u8; 16];

pub(in crate::schunk) fn new_stamp() -> Stamp {
    use std::hash::{BuildHasher, Hasher, RandomState};
    static COUNT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let count = COUNT.fetch_add(1, Ordering::Relaxed);
    let half = |which: u8| {
        // The system gives each process other keys. A forked one has the same keys and
        // count, but another ID.
        let mut hasher = RandomState::new().build_hasher();
        hasher.write_u8(which);
        hasher.write_u64(count);
        #[cfg(any(unix, windows))]
        {
            hasher.write_u32(std::process::id());
            let time = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH);
            hasher.write_u128(time.map_or(0, |time| time.as_nanos()));
        }
        hasher.finish()
    };
    let mut stamp = [0; 16];
    stamp[..8].copy_from_slice(&half(0).to_le_bytes());
    stamp[8..].copy_from_slice(&half(1).to_le_bytes());
    stamp
}

/// What a file has of a version.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Presence {
    /// It is there, and nobody has changed chunks since it was read or written.
    Sure,
    /// All that says where chunks are is the same, but other chunks could be there. C
    /// leaves no stamp.
    Likely,
    No,
}

#[derive(Clone, Copy, Debug)]
pub(super) struct ListFlags {
    pub is_complete: bool,
    pub is_probed: bool,
    pub has_readers: bool,
}

/// Header, index and trailer of a frame, as they were when it was opened or changed.
///
/// While something holds on to a version, its chunks stay in the file.
#[derive(Debug)]
pub struct Version {
    pub(super) header: Vec<u8>,
    pub(super) trailer: Vec<u8>,
    pub(super) frame_len: u64,
    pub(super) nbytes: i64,
    /// Where the index is, counted from the end of the header like the offsets.
    pub(super) cbytes: u64,
    /// 0 if the chunks have different sizes, maybe negative if there are none.
    pub(super) chunksize: i32,
    /// Offsets of chunks, or marks for special ones.
    pub(super) offsets: Vec<u64>,
    /// The offsets of stored chunks in ascending order, each one once.
    by_place: OnceLock<Vec<u64>>,
    pub(super) index_len: u64,
    /// Hash of index and trailer, if there is no list.
    tail_hash: u64,
    seal: Mutex<Arc<Seal>>,
    /// Somebody else changed the frame after this version, and may have used its space.
    pub(super) is_lost: AtomicBool,
}

/// What tells a version from others with the same content.
#[derive(Debug)]
pub(super) struct Seal {
    /// `None` if C wrote it last.
    pub stamp: Option<Stamp>,
    /// The end of the list of free space, with a hash of all before it.
    list_end: Vec<u8>,
    pub mark: Mark,
}

/// Bytes before the trailer that belong to a [`Mark`]: stamp and hash of the list, or the end
/// of the index.
const MARK_END: usize = 24;

/// Few bytes that tell whether a version is still in the file. The header alone would not
/// do: after thousands of edits the same one can come again. The stamp cannot. C writes none;
/// then this has the end of the index, which is better than nothing.
#[derive(Clone, Debug, PartialEq)]
pub(in crate::schunk) struct Mark {
    header: Arc<[u8]>,
    /// The other bytes, and where they are, counted from the start of the frame.
    end: Option<(u64, Arc<[u8]>)>,
}

impl Mark {
    fn new(header: &[u8], end: Option<(u64, &[u8])>) -> Self {
        Self {
            header: header.into(),
            end: end.map(|(pos, end)| (pos, end.into())),
        }
    }

    /// Of a frame without chunks.
    fn of_empty(header: &[u8], stamp: Option<Stamp>) -> Self {
        let at = u64::from_be_bytes(be(header, FRAME_LEN)) + MARKER_STAMP as u64;
        Self::new(header, stamp.as_ref().map(|stamp| (at, &stamp[..])))
    }

    /// `end` is the end of what is before the trailer.
    fn of_chunks(header: &[u8], trailer_len: u64, end: &[u8]) -> Self {
        let trailer = u64::from_be_bytes(be(header, FRAME_LEN)) - trailer_len;
        let end = end.last_chunk::<MARK_END>();
        Self::new(header, end.map(|end| (trailer - MARK_END as u64, &end[..])))
    }

    /// For a frame without chunks whose stamp is lost.
    pub(super) fn without_end(self) -> Self {
        Self { end: None, ..self }
    }

    /// False if it cannot be read.
    pub(super) fn is_in(
        &self,
        read: impl Fn(&mut [u8], u64) -> std::io::Result<()>,
        base: u64,
    ) -> bool {
        // This runs after each chunk that is read, so it does not allocate, as the header
        // can have large metalayers.
        let is_part = |pos: u64, expected: &[u8]| {
            let mut found = [0; 4096];
            let found = &mut found[..expected.len()];
            read(found, base + pos).is_ok() && found == expected
        };
        let mut parts = (0..).step_by(4096).zip(self.header.chunks(4096));
        let end = self.end.as_ref();
        parts.all(|(pos, part)| is_part(pos, part))
            && end.is_none_or(|(pos, end)| is_part(*pos, end))
    }

    /// Whether this crate has written the version that `file` has, if this is its mark.
    pub(in crate::schunk) fn has_stamp(&self, file: &File, base: u64) -> bool {
        let Some((pos, _)) = self.end else {
            return false;
        };
        let mut magic = [0; LIST_MAGIC.len()];
        let start = (base + pos).checked_sub((LIST_END - MARK_END) as u64);
        start.is_some_and(|start| read_file_at(file, &mut magic, start).is_ok())
            && magic == *LIST_MAGIC
    }

    pub(in crate::schunk) fn is_in_file(&self, file: &File, base: u64) -> bool {
        self.is_in(|buf, pos| read_file_at(file, buf, pos), base)
    }

    /// The mark of the frame at `base`, if there is one that is complete.
    pub(in crate::schunk) fn read(file: &File, base: u64) -> Option<Self> {
        let size = file.metadata().ok()?.len().checked_sub(base)?;
        let read = |pos: u64, len: u64| {
            pos.checked_add(len).filter(|&end| end <= size)?;
            let mut part = zeroed(len).ok()?;
            read_file_at(file, &mut part, base + pos).ok()?;
            Some(part)
        };
        let start = read(0, HEADER_MIN as u64)?;
        let header_len = u64::try_from(i32::from_be_bytes(be(&start, 11))).ok()?;
        let header_len = header_len.max(HEADER_MIN as u64);
        let frame_len = u64::from_be_bytes(be(&start, FRAME_LEN));
        let header = read(0, header_len)?;
        let end = read(
            frame_len.checked_sub(TRAILER_END as u64)?,
            TRAILER_END as u64,
        )?;
        let trailer_len = u64::from(u32::from_be_bytes(be(&end, 1)));
        let trailer = frame_len.checked_sub(trailer_len)?;
        if trailer <= header_len {
            let marker = read(frame_len, MARKER);
            let marker = marker.and_then(|marker| Marker::parse(&marker, frame_len));
            return Some(Self::of_empty(&header, marker.map(|marker| marker.stamp)));
        }
        let end = read(trailer.checked_sub(MARK_END as u64)?, MARK_END as u64)?;
        Some(Self::of_chunks(&header, trailer_len, &end))
    }
}

/// List of free space as stored.
#[derive(Debug)]
pub(super) struct StoredList {
    pairs: Vec<u8>,
    count: usize,
    pub flags: ListFlags,
    /// See [`hash_of_list`].
    hash: u64,
}

impl StoredList {
    /// The end of the list with another stamp, for the same version without readers.
    pub fn with_stamp(&self, stamp: &Stamp) -> Vec<u8> {
        let flags = ListFlags {
            has_readers: false,
            ..self.flags
        };
        end_with(self.hash, self.pairs.len(), self.count, flags, stamp)
    }
}

pub(super) fn be<const N: usize>(data: &[u8], at: usize) -> [u8; N] {
    data[at..at + N].try_into().unwrap()
}

pub(super) fn zeroed(len: u64) -> Result<Vec<u8>, FrameError> {
    let len = usize::try_from(len).map_err(|_| corrupt("a part is too large for memory"))?;
    let mut data = Vec::new();
    data.try_reserve_exact(len)
        .map_err(|_| FrameError::Io(std::io::ErrorKind::OutOfMemory.into()))?;
    data.resize(len, 0);
    Ok(data)
}

pub(super) fn read_part<S: Storage>(store: &S, pos: u64, len: u64) -> Result<Vec<u8>, FrameError> {
    let mut data = zeroed(len)?;
    store.read_at(&mut data, pos)?;
    Ok(data)
}

pub(super) fn is_stored(offset: u64) -> bool {
    offset >> 63 == 0
}

pub(super) fn hash_of_parts(parts: &[&[u8]]) -> u64 {
    let hashes: Vec<u8> = parts
        .iter()
        .flat_map(|part| XXH64(part, 0).to_le_bytes())
        .collect();
    XXH64(&hashes, 0)
}

/// Like [`read_part`], but do not fill the memory with holes of a file that only pretends
/// to be large.
fn read_dense<S: Storage>(store: &S, pos: u64, len: u64) -> Result<Vec<u8>, FrameError> {
    if len <= DENSE_STEP {
        return read_part(store, pos, len);
    }
    let mut data = Vec::new();
    let mut done = 0;
    while done < len {
        let part = read_part(store, pos + done, (len - done).min(DENSE_STEP))?;
        if part.len() as u64 == DENSE_STEP && part.iter().all(|&byte| byte == 0) {
            return Err(corrupt("a hole instead of the index or metadata"));
        }
        data.try_reserve(part.len())
            .map_err(|_| FrameError::Io(std::io::ErrorKind::OutOfMemory.into()))?;
        done += part.len() as u64;
        data.extend(part);
    }
    Ok(data)
}

/// Of all that a list belongs to. The end of the list has a hash of this and of itself.
fn hash_of_list(cbytes: u64, header_len: usize, index: &[u8], pairs: &[u8]) -> u64 {
    let place = [cbytes.to_le_bytes(), (header_len as u64).to_le_bytes()].concat();
    hash_of_parts(&[&place, index, pairs])
}

/// Compressed pairs for [`finish_list`]: the distance of each gap from the end of the one
/// before, and its length. This takes fewer bytes than the places.
pub(super) fn encode_gaps(gaps: impl Iterator<Item = (u64, u64)>) -> (Vec<u8>, usize) {
    let mut numbers = Vec::new();
    let mut last = 0;
    for (start, end) in gaps {
        numbers.extend([start - last, end - start]);
        last = end;
    }
    let pairs = match numbers.is_empty() {
        true => Vec::new(),
        false => frame::build_offsets_chunk(&frame::offsets_bytes(&numbers)),
    };
    (pairs, numbers.len() / 2)
}

/// What follows the pairs. It is only valid for this index at this place.
pub(super) fn finish_list(
    cbytes: u64,
    header_len: usize,
    index: &[u8],
    pairs: &[u8],
    count: usize,
    flags: ListFlags,
    stamp: &Stamp,
) -> Vec<u8> {
    let hash = hash_of_list(cbytes, header_len, index, pairs);
    end_with(hash, pairs.len(), count, flags, stamp)
}

fn end_with(hash: u64, pairs_len: usize, count: usize, flags: ListFlags, stamp: &Stamp) -> Vec<u8> {
    let mut end = LIST_MAGIC.to_vec();
    end.extend_from_slice(&(count as u32).to_le_bytes());
    end.extend_from_slice(&(pairs_len as u32).to_le_bytes());
    let mut bits = 0u32;
    if !flags.is_complete {
        bits |= LIST_IS_INCOMPLETE;
    }
    if flags.is_probed {
        bits |= LIST_IS_PROBED;
    }
    if flags.has_readers {
        bits |= LIST_HAS_READERS;
    }
    end.extend_from_slice(&bits.to_le_bytes());
    end.extend_from_slice(&[0; 4]);
    end.extend_from_slice(stamp);
    let hash = hash_of_end(hash, &end);
    end.extend_from_slice(&hash.to_le_bytes());
    end
}

/// The hash that the end of a list has in its last 8 bytes.
fn hash_of_end(hash: u64, end: &[u8]) -> u64 {
    XXH64(&[&hash.to_le_bytes(), &end[8..40]].concat(), 0)
}

impl StoredList {
    /// The gaps below `data_end`, or `None` if they cannot be right. Whether the chunk
    /// before a gap ends there is not known yet.
    pub fn decode(&self, by_place: &[u64], data_end: u64) -> Option<FreeSpace> {
        if self.count == 0 {
            return Some(FreeSpace::default());
        }
        // Look at the size before anything is expanded.
        let header = ChunkHeader::read(&self.pairs).ok()?;
        if usize::try_from(header.nbytes).ok()? != self.count.checked_mul(16)? {
            return None;
        }
        let pairs = crate::compress::decompress_chunk(&self.pairs).ok()?;
        let mut numbers = pairs
            .as_chunks()
            .0
            .iter()
            .map(|&number| u64::from_le_bytes(number));
        let mut gaps = Vec::with_capacity(self.count);
        let (mut last, mut chunks) = (0u64, by_place.iter().peekable());
        while let (Some(distance), Some(len)) = (numbers.next(), numbers.next()) {
            let start = last.checked_add(distance)?;
            let end = start.checked_add(len)?;
            if len == 0 || (distance == 0 && last > 0) || end > data_end {
                return None;
            }
            // The chunk before the gap has a header at least, and none starts inside.
            let mut before = None;
            while let Some(&chunk) = chunks.next_if(|&&chunk| chunk < end) {
                before = Some(chunk);
            }
            if before.is_some_and(|chunk| chunk + BLOSC_MIN_HEADER_LENGTH as u64 > start) {
                return None;
            }
            gaps.push((start, end));
            last = end;
        }
        Some(FreeSpace::of_untrusted(&gaps))
    }
}

/// How much of each end of a file is read at once when a frame is opened. Mostly this has the
/// header, and the index with all behind it. One by one they would take some more round trips
/// on a network, or places on a hard disk.
const END_READ: u64 = 32 << 10;

/// A file whose ends are in memory, as they were at one moment.
struct Ends<'a, S> {
    store: &'a S,
    size: u64,
    /// Position and bytes.
    parts: [(u64, Vec<u8>); 2],
}

impl<'a, S: Storage> Ends<'a, S> {
    /// `base` is where the frame starts.
    fn read(store: &'a S, base: u64) -> Result<Self, FrameError> {
        let size = store.size()?;
        let room = size.saturating_sub(base);
        let (start, end) = match room <= 2 * END_READ {
            true => (room, 0),
            false => (FIRST_READ as u64, END_READ),
        };
        let part = |pos, len| Ok::<_, FrameError>((pos, read_part(store, pos, len)?));
        Ok(Self {
            store,
            size,
            parts: [part(base, start)?, part(size - end, end)?],
        })
    }
}

impl<S: Storage> Storage for Ends<'_, S> {
    fn read_at(&self, buf: &mut [u8], pos: u64) -> std::io::Result<()> {
        for (start, bytes) in &self.parts {
            let from = pos.checked_sub(*start).map(|from| from as usize);
            let known = from.and_then(|from| bytes.get(from..)?.get(..buf.len()));
            if let Some(known) = known {
                buf.copy_from_slice(known);
                return Ok(());
            }
        }
        self.store.read_at(buf, pos)
    }

    fn write_at(&self, _: &[u8], _: u64) -> std::io::Result<()> {
        Err(std::io::ErrorKind::Unsupported.into())
    }

    fn size(&self) -> std::io::Result<u64> {
        Ok(self.size)
    }

    fn set_size(&self, _: u64) -> std::io::Result<()> {
        Err(std::io::ErrorKind::Unsupported.into())
    }

    fn sync(&self) -> std::io::Result<()> {
        Ok(())
    }
}

fn end_of_list(list: &[u8]) -> Vec<u8> {
    list[list.len().saturating_sub(LIST_END)..].to_vec()
}

impl Version {
    #[allow(clippy::too_many_arguments)]
    pub(super) fn new(
        header: Vec<u8>,
        trailer: Vec<u8>,
        offsets: Vec<u64>,
        by_place: Vec<u64>,
        index_len: u64,
        list: &[u8],
        stamp: Option<Stamp>,
    ) -> Self {
        Self {
            seal: Mutex::new(Arc::new(Seal {
                mark: match offsets.is_empty() {
                    true => Mark::of_empty(&header, stamp),
                    false => Mark::of_chunks(&header, trailer.len() as u64, list),
                },
                list_end: end_of_list(list),
                stamp,
            })),
            frame_len: u64::from_be_bytes(be(&header, FRAME_LEN)),
            nbytes: i64::from_be_bytes(be(&header, NBYTES)),
            cbytes: match offsets.is_empty() {
                true => 0,
                false => u64::from_be_bytes(be(&header, CBYTES)),
            },
            chunksize: i32::from_be_bytes(be(&header, CHUNKSIZE)),
            header,
            trailer,
            offsets,
            by_place: by_place.into(),
            index_len,
            tail_hash: 0,
            is_lost: AtomicBool::new(false),
        }
    }

    pub(super) fn mark(&self) -> Mark {
        self.seal().mark.clone()
    }

    pub(super) fn stamp(&self) -> Option<Stamp> {
        self.seal().stamp
    }

    pub(super) fn seal(&self) -> Arc<Seal> {
        super::lock(&self.seal).clone()
    }

    /// What this version has with another stamp. `list_end` is empty without chunks.
    pub(super) fn new_seal(&self, stamp: Stamp, list_end: Vec<u8>) -> Seal {
        Seal {
            mark: match self.offsets.is_empty() {
                true => Mark::of_empty(&self.header, Some(stamp)),
                false => Mark::of_chunks(&self.header, self.trailer.len() as u64, &list_end),
            },
            list_end,
            stamp: Some(stamp),
        }
    }

    /// The file has this now.
    pub(super) fn set_seal(&self, seal: Seal) {
        *super::lock(&self.seal) = Arc::new(seal);
    }

    /// Read the frame at `base`, while other processes may change it.
    pub(super) fn load<S: Storage>(
        store: &S,
        base: u64,
    ) -> Result<(Self, Option<StoredList>), FrameError> {
        let load = || Self::load_once(&Ends::read(store, base)?, base);
        let start = || read_part(store, base, HEADER_MIN as u64).ok();
        let mut before = start();
        let mut result = load();
        for attempt in 0..20 {
            // It belongs together if the header is still the same afterwards. The parts of
            // the version before the present one are never overwritten by us.
            if let Ok((version, _)) = &result {
                let is_same = || {
                    let header = read_part(store, base, version.header.len() as u64)?;
                    let is_same = header == version.header;
                    Ok(is_same && version.has_stamp(store, base)? != Some(false))
                };
                match is_same() {
                    Ok(true) => return result,
                    Ok(false) => {}
                    // It got shorter just now.
                    Err(FrameError::Io(err)) if err.kind() == ErrorKind::UnexpectedEof => {}
                    Err(err) => return Err(err),
                }
            } else if attempt >= 3 && start() == before {
                // Not because somebody keeps changing it.
                return result;
            }
            std::thread::sleep(Duration::from_millis(attempt));
            before = start();
            result = load();
        }
        match result {
            Err(FrameError::Io(err)) if err.kind() != ErrorKind::UnexpectedEof => Err(err.into()),
            // Whatever is wrong with it, somebody was changing it each time.
            _ => Err(FrameError::Changed),
        }
    }

    fn load_once<S: Storage>(
        store: &S,
        base: u64,
    ) -> Result<(Self, Option<StoredList>), FrameError> {
        let size = store.size()?;
        if size >= LIMIT {
            return Err(corrupt("the file is too large"));
        }
        let room = size.saturating_sub(base);
        if room < HEADER_MIN as u64 {
            return Err(corrupt("too small"));
        }
        let mut header = read_part(store, base, HEADER_MIN as u64)?;
        if &header[..11] != b"\x9e\xa8b2frame\0\xd2" {
            return Err(corrupt("no frame starts here"));
        }
        let header_len = i32::from_be_bytes(be(&header, 11));
        let frame_len = u64::from_be_bytes(be(&header, FRAME_LEN));
        let is_marked = header[15] == 0xcf
            && header[24] == 0xa4
            && header[29] == 0xd3
            && header[38] == 0xd3
            && [47, 52, 57].iter().all(|&at| header[at] == 0xd2);
        if !is_marked
            || header_len < HEADER_MIN as i32
            || frame_len > room
            || header_len as u64 + TRAILER_MIN > frame_len
        {
            return Err(corrupt("invalid header or cut off"));
        }
        let header_len = header_len as u64;
        if header[FLAGS] & 0x0f > BLOSC2_VERSION_FRAME_FORMAT || header[26] != 0 {
            return Err(corrupt("not a contiguous frame of a known version"));
        }
        header.extend(read_dense(
            store,
            base + HEADER_MIN as u64,
            header_len - HEADER_MIN as u64,
        )?);

        let nbytes = i64::from_be_bytes(be(&header, NBYTES));
        let cbytes = i64::from_be_bytes(be(&header, CBYTES));
        let chunksize = i32::from_be_bytes(be(&header, CHUNKSIZE));
        let typesize = i32::from_be_bytes(be(&header, TYPESIZE));
        let blocksize = i32::from_be_bytes(be(&header, BLOCKSIZE));
        let is_variable = header[FLAGS] & FRAME_VARIABLE_CHUNKS != 0;
        if nbytes < 0
            || blocksize < 0
            || !(1..=BLOSC2_MAXTYPESIZE as i32).contains(&typesize)
            || (is_variable && chunksize != 0)
        {
            return Err(corrupt("invalid sizes in the header"));
        }

        let end: [u8; TRAILER_END] = {
            let mut end = [0; TRAILER_END];
            store.read_at(&mut end, base + frame_len - TRAILER_END as u64)?;
            end
        };
        let trailer_len = u64::from(u32::from_be_bytes(be(&end, 1)));
        if end[0] != 0xce
            || end[5] != 0xd8
            || trailer_len < TRAILER_MIN
            || trailer_len > frame_len - header_len
        {
            return Err(corrupt("invalid trailer"));
        }

        if nbytes == 0 {
            // C has the trailer here whatever `cbytes` says.
            let trailer = read_dense(store, base + header_len, trailer_len)?;
            if trailer[0] != 0x94 {
                return Err(corrupt("no data, but no trailer behind the header"));
            }
            let stamp = marker_at(store, base, frame_len, size)?.map(|marker| marker.stamp);
            let version = Self::new(header, trailer, vec![], vec![], 0, &[], stamp);
            return Ok((version, None));
        }

        let data_len = frame_len - header_len;
        let cbytes = u64::try_from(cbytes).map_err(|_| corrupt("negative size"))?;
        let tail_len = data_len
            .checked_sub(trailer_len)
            .and_then(|end| end.checked_sub(cbytes))
            .filter(|&len| len >= BLOSC_MIN_HEADER_LENGTH as u64 && len <= i32::MAX as u64)
            .ok_or_else(|| corrupt("no room for the index"))?;
        let trailer = read_dense(store, base + frame_len - trailer_len, trailer_len)?;
        if trailer[0] != 0x94 {
            return Err(corrupt("invalid trailer"));
        }

        let index_pos = base + header_len + cbytes;
        let mut index = read_part(store, index_pos, BLOSC_MIN_HEADER_LENGTH as u64)?;
        let index_len = i64::from(i32::from_le_bytes(be(&index, 12)));
        if index_len < BLOSC_MIN_HEADER_LENGTH as i64 || index_len as u64 > tail_len {
            return Err(corrupt("invalid index"));
        }
        let index_len = index_len as u64;
        let rest = BLOSC_MIN_HEADER_LENGTH as u64;
        index.extend(read_dense(store, index_pos + rest, index_len - rest)?);
        let most_stored = (cbytes / rest).min(index_len.saturating_mul(MAX_INDEX_RATIO));
        let most_stored = usize::try_from(most_stored).unwrap_or(usize::MAX);
        let raw = frame::decompress_offsets(&index, most_stored).map_err(corrupt_part)?;
        if raw.len() % 8 != 0 {
            return Err(corrupt("invalid index"));
        }
        let offsets: Vec<u64> = raw
            .as_chunks()
            .0
            .iter()
            .map(|&offset| u64::from_le_bytes(offset))
            .collect();
        drop(raw);
        let is_valid = |&offset: &u64| match is_stored(offset) {
            true => offset.checked_add(rest).is_some_and(|end| end <= cbytes),
            false => frame::special_type_from_offset(offset).is_some(),
        };
        if !offsets.iter().all(is_valid) {
            return Err(corrupt("a chunk is outside of the data"));
        }
        if chunksize > 0 {
            let expected = (nbytes as u64).div_ceil(chunksize as u64);
            // C can append an empty chunk at the end. The other readers show a single one.
            let is_full = (nbytes as u64).is_multiple_of(chunksize as u64);
            let found = offsets.len() as u64;
            if found < expected || (found > expected && !is_full) {
                return Err(corrupt("the index does not fit the size of the data"));
            }
        } else if chunksize < 0 {
            return Err(corrupt("no chunk size"));
        }

        let (list, stored) = Self::load_list(
            store,
            (index_pos + index_len, tail_len - index_len),
            (cbytes, header_len as usize),
            &index,
            offsets.len(),
        )?;
        let list_end = end_of_list(&stored);
        let tail_hash = match list {
            Some(_) => 0,
            None => hash_of_parts(&[&index, &trailer]),
        };
        // Nothing but the index if C wrote it.
        let end = read_part(
            store,
            base + frame_len - trailer_len - MARK_END as u64,
            MARK_END as u64,
        )?;
        let mark = Mark::of_chunks(&header, trailer_len, &end);
        let version = Self {
            header,
            trailer,
            frame_len,
            nbytes,
            cbytes,
            chunksize,
            offsets,
            by_place: OnceLock::new(),
            index_len,
            seal: Mutex::new(Arc::new(Seal {
                mark,
                stamp: list.as_ref().map(|_| be(&list_end, LIST_STAMP)),
                list_end,
            })),
            tail_hash,
            is_lost: AtomicBool::new(false),
        };
        Ok((version, list))
    }

    /// The list of free space, parsed and as it is in the file. No list is fine, too.
    fn load_list<S: Storage>(
        store: &S,
        (pos, len): (u64, u64),
        (cbytes, header_len): (u64, usize),
        index: &[u8],
        nchunks: usize,
    ) -> Result<(Option<StoredList>, Vec<u8>), FrameError> {
        let none = Ok((None, Vec::new()));
        let Some(pairs_len) = len.checked_sub(LIST_END as u64) else {
            return none;
        };
        let end = read_part(store, pos + pairs_len, LIST_END as u64)?;
        let number = |at| u32::from_le_bytes(be(&end, at));
        let count = number(8) as usize;
        // There is a chunk between any two gaps. Compression can add a header.
        let is_possible = &end[..8] == LIST_MAGIC
            && u64::from(number(12)) == pairs_len
            && count <= nchunks
            && pairs_len <= count as u64 * 16 + BLOSC2_MAX_OVERHEAD as u64;
        if !is_possible {
            return none;
        }
        let mut stored = read_dense(store, pos, pairs_len)?;
        let hash = hash_of_list(cbytes, header_len, index, &stored);
        if hash_of_end(hash, &end).to_le_bytes() != end[40..] {
            return none;
        }
        let list = StoredList {
            pairs: stored.clone(),
            count,
            flags: ListFlags {
                is_complete: number(16) & LIST_IS_INCOMPLETE == 0,
                is_probed: number(16) & LIST_IS_PROBED != 0,
                has_readers: number(16) & LIST_HAS_READERS != 0,
            },
            hash,
        };
        stored.extend(end);
        Ok((Some(list), stored))
    }

    /// Where the stamp is, counted from the start of the frame. The rest of a version with
    /// a stamp is as it was if this is there, and the header.
    pub(in crate::schunk) fn stamp_at(&self) -> Option<(u64, Stamp)> {
        let at = match self.offsets.is_empty() {
            true => self.frame_len + MARKER_STAMP as u64,
            false => self.list_end_at() + LIST_STAMP as u64,
        };
        self.stamp().map(|stamp| (at, stamp))
    }

    /// Whether both were the same state of one file.
    pub(super) fn is_same(&self, other: &Self) -> bool {
        self.stamp() == other.stamp()
            && self.header == other.header
            && self.trailer == other.trailer
    }

    pub(super) fn has_chunks(&self) -> bool {
        !self.offsets.is_empty()
    }

    pub(super) fn list_end_at(&self) -> u64 {
        self.frame_len - self.trailer.len() as u64 - LIST_END as u64
    }

    /// `None` if there is none to look for.
    fn has_stamp<S: Storage>(&self, store: &S, base: u64) -> Result<Option<bool>, FrameError> {
        let Some((at, stamp)) = self.stamp_at() else {
            return Ok(None);
        };
        let is_long = store.size()? >= base + at + stamp.len() as u64;
        let is_there = is_long && read_part(store, base + at, stamp.len() as u64)? == stamp;
        Ok(Some(is_there))
    }

    /// Length of the file if the frame starts it and nothing else is in there.
    pub(super) fn file_len(&self) -> u64 {
        match self.offsets.is_empty() && self.stamp().is_some() {
            true => self.frame_len + MARKER,
            false => self.frame_len,
        }
    }

    /// Whether the file still has this version. Edits can leave the header as it is, for
    /// example when C only changes the order.
    pub(super) fn presence_in<S: Storage>(
        &self,
        store: &S,
        base: u64,
    ) -> Result<Presence, FrameError> {
        if store.size()? < base + self.frame_len
            || read_part(store, base, self.header.len() as u64)? != self.header
        {
            return Ok(Presence::No);
        }
        let trailer_len = self.trailer.len() as u64;
        let trailer_at = match self.offsets.is_empty() {
            true => base + self.header.len() as u64,
            false => base + self.frame_len - trailer_len,
        };
        if self.offsets.is_empty() {
            let is_same = read_part(store, trailer_at, trailer_len)? == self.trailer;
            return Ok(match self.has_stamp(store, base)? {
                _ if !is_same => Presence::No,
                Some(true) => Presence::Sure,
                _ => Presence::Likely,
            });
        }
        let seal = self.seal();
        if seal.stamp.is_some() {
            let end = read_part(
                store,
                base + self.list_end_at(),
                LIST_END as u64 + trailer_len,
            )?;
            let (list_end, trailer) = end.split_at(LIST_END);
            return Ok(match list_end == seal.list_end && trailer == self.trailer {
                true => Presence::Sure,
                false => Presence::No,
            });
        }
        let index_at = base + self.header.len() as u64 + self.cbytes;
        let index = read_part(store, index_at, self.index_len)?;
        let trailer = read_part(store, trailer_at, trailer_len)?;
        Ok(match hash_of_parts(&[&index, &trailer]) == self.tail_hash {
            true => Presence::Likely,
            false => Presence::No,
        })
    }

    pub(super) fn by_place(&self) -> &[u64] {
        self.by_place.get_or_init(|| {
            let stored = self.offsets.iter().copied().filter(|&o| is_stored(o));
            let mut stored: Vec<u64> = stored.collect();
            // Much faster than an unstable sort when most chunks are in order.
            stored.sort();
            stored.dedup();
            stored
        })
    }

    /// The chunk of `nbytes` bytes that a mark in the index stands for.
    pub(super) fn special_chunk_of(&self, mark: u64, nbytes: i64) -> Result<Vec<u8>, FrameError> {
        let size = usize::try_from(nbytes).unwrap_or(0);
        frame::special_chunk_from_offset(mark, 0, 1, nbytes, size, self.blocksize(), &self.spec())
            .map_err(corrupt_part)
    }

    /// Where the frame ends, counted like the offsets.
    pub(super) fn end(&self) -> u64 {
        self.frame_len - self.header.len() as u64
    }

    fn spec(&self) -> FrameChunkSpec {
        FrameChunkSpec {
            typesize: self.typesize(),
        }
    }

    /// Number of chunks that `nbytes` and the chunk size stand for, if there are others.
    pub(super) fn regular_nchunks(&self) -> Option<u64> {
        (self.chunksize > 0).then(|| (self.nbytes as u64).div_ceil(self.chunksize as u64))
    }

    pub fn nchunks(&self) -> usize {
        let len = self.offsets.len();
        let regular = self.regular_nchunks().map_or(len, |n| n as usize);
        let has_empty_chunk = len == regular + 1 && is_stored(self.offsets[regular]);
        if has_empty_chunk {
            len
        } else {
            regular
        }
    }

    /// Uncompressed size of all chunks.
    pub fn nbytes(&self) -> i64 {
        self.nbytes
    }

    /// Where the data end, with everything that is unused, but without the end of the file.
    pub fn cbytes(&self) -> u64 {
        self.cbytes
    }

    /// Uncompressed size of all chunks but the last one, 0 if they differ.
    pub fn chunksize(&self) -> usize {
        self.chunksize.max(0) as usize
    }

    pub fn typesize(&self) -> i32 {
        i32::from_be_bytes(be(&self.header, TYPESIZE))
    }

    pub fn blocksize(&self) -> i32 {
        i32::from_be_bytes(be(&self.header, BLOCKSIZE))
    }

    pub fn frame_len(&self) -> u64 {
        self.frame_len
    }

    pub fn offsets(&self) -> &[u64] {
        &self.offsets
    }

    /// The frame header, as stored.
    pub fn header(&self) -> &[u8] {
        &self.header
    }

    /// The frame trailer, as stored.
    pub fn trailer(&self) -> &[u8] {
        &self.trailer
    }

    pub fn metalayers(&self) -> Result<Vec<Metalayer>, FrameError> {
        frame::parse_metalayers(&self.header).map_err(corrupt_part)
    }

    pub fn vlmetalayers(&self) -> Result<Vec<Metalayer>, FrameError> {
        let has_vlmeta = self.header[HAS_VLMETA] == 0xc3;
        let parsed = frame::parse_vlmetalayers(&self.trailer, has_vlmeta);
        Ok(parsed.map_err(corrupt_part)?.layers)
    }

    /// Header of the chunk stored at `offset`.
    pub(super) fn header_at<S: Storage>(
        &self,
        store: &S,
        base: u64,
        offset: u64,
    ) -> Result<ChunkHeader, FrameError> {
        let room = self.cbytes.saturating_sub(offset);
        let mut start = [0; BLOSC_EXTENDED_HEADER_LENGTH];
        let start = &mut start[..room.min(BLOSC_EXTENDED_HEADER_LENGTH as u64) as usize];
        store.read_at(start, base + self.header.len() as u64 + offset)?;
        self.parse_header(start, room)
    }

    fn parse_header(&self, start: &[u8], room: u64) -> Result<ChunkHeader, FrameError> {
        let header = frame::read_frame_chunk_header(start)
            .map_err(|_| corrupt("invalid header of a chunk"))?;
        frame::validate_embedded_chunk_header(&header, &self.spec()).map_err(corrupt_part)?;
        if header.cbytes as u64 > room {
            return Err(corrupt("a chunk is longer than the data"));
        }
        Ok(header)
    }
}

/// A version of a frame that can be read as long as this exists, whatever other handles in
/// this process change.
///
/// Another process does not know who reads here. When it changed the frame twice, the space
/// of a chunk may hold another one. Then reading gives [`FrameError::Changed`], never a wrong
/// chunk, on these terms:
///
/// - With locking on (see [`crate::schunk::FrameLock`]) nobody changes the frame during a
///   read. If somebody did before, the version counts as lost, even if the chunk may still be
///   there. This holds for all writers that lock, also C. Call [`Self::lock`] to read several
///   chunks of the same version.
/// - Without locking, a look at the header after the read tells the same. This works for
///   writers of this crate, as they overwrite nothing before the header shows another
///   version, or this one another stamp if older ones are still read. C moves chunks
///   before it writes the header, so its changes can go unnoticed.
#[derive(Debug)]
pub struct Snapshot<S: Storage> {
    /// Knows which versions are in use. This goes before the file is closed, as another file
    /// can get the inode then.
    pub(super) shared: Arc<Shared>,
    pub(super) store: Arc<S>,
    pub(super) base: u64,
    pub(super) version: Arc<Version>,
}

impl<S: Storage> Clone for Snapshot<S> {
    fn clone(&self) -> Self {
        Self {
            store: self.store.clone(),
            base: self.base,
            version: self.version.clone(),
            shared: self.shared.clone(),
        }
    }
}

impl<S: Storage> std::ops::Deref for Snapshot<S> {
    type Target = Version;

    fn deref(&self) -> &Version {
        &self.version
    }
}

/// Keeps the chunks of a version in the file like a [`Snapshot`], but does not keep the
/// file open.
#[derive(Debug)]
pub(in crate::schunk) struct VersionPin {
    version: Arc<Version>,
    shared: Arc<Shared>,
}

impl<S: Storage> From<Snapshot<S>> for VersionPin {
    fn from(snapshot: Snapshot<S>) -> Self {
        Self {
            version: snapshot.version,
            shared: snapshot.shared,
        }
    }
}

impl VersionPin {
    /// Whether chunks that were read from `file` before this, where the frame starts at
    /// `base`, are those of the version. Every change by this process is fine, but after one
    /// by somebody else nobody knows.
    pub fn is_intact(&self, file: &File, base: u64) -> bool {
        if self.version.seal().mark.is_in_file(file, base) {
            return true;
        }
        // Nobody in this process changes the header now.
        let state = super::lock(&self.shared.state);
        let is_present = state
            .as_ref()
            .is_some_and(|state| state.version.seal().mark.is_in_file(file, base));
        is_present && !self.version.is_lost.load(Ordering::SeqCst)
    }
}

impl<S: Storage> Snapshot<S> {
    /// Whether the chunks of this version are in the file, as far as one can tell now. Then
    /// also those that were read before belong to it.
    pub fn is_intact(&self) -> bool {
        let is_known =
            || self.shared.is_alone() || self.shared.has_known_version(&*self.store, self.base);
        is_known() && !self.version.is_lost.load(Ordering::SeqCst)
    }

    fn offset(&self, idx: usize) -> Result<u64, FrameError> {
        match idx < self.nchunks() {
            true => Ok(self.offsets[idx]),
            false => Err(FrameError::Invalid("chunk index out of range")),
        }
    }

    /// The header that stands for a chunk that is only a mark in the index.
    fn special_chunk(&self, idx: usize, offset: u64) -> Result<Vec<u8>, FrameError> {
        frame::special_chunk_from_offset(
            offset,
            idx,
            self.nchunks(),
            self.nbytes,
            self.chunksize(),
            self.blocksize(),
            &self.spec(),
        )
        .map_err(corrupt_part)
    }

    /// Keep others that use locks from changing the frame, or from reading it, too. `None` if
    /// locking is off. The version that this holds may be lost already.
    pub fn lock(&self, exclusive: bool) -> Result<Option<FrameLockGuard>, FrameError> {
        Ok(self.store.lock_frame(exclusive)?)
    }

    /// Do `read` so that the result belongs to this version.
    fn read_checked<T>(&self, read: impl Fn() -> Result<T, FrameError>) -> Result<T, FrameError> {
        let is_lost = || self.version.is_lost.load(Ordering::SeqCst);
        // This also notes that this version is lost.
        let look = |guard: Option<&FrameLockGuard>| {
            FrameFile::present_version(&self.store, self.base, &self.shared, guard)
        };
        if let Some(guard) = self.store.lock_frame(false)? {
            // The number in a lock file that was removed starts again.
            let is_known =
                || self.shared.is_alone() || self.shared.has_known_version(&*self.store, self.base);
            if !self.shared.is_current(Some(&guard)) || !is_known() {
                look(Some(&guard))?;
            }
            return match is_lost() {
                true => Err(FrameError::Changed),
                false => read(),
            };
        }
        if self.shared.is_alone() {
            return read();
        }
        for _ in 0..50 {
            if is_lost() {
                break;
            }
            let result = read();
            if self.shared.has_known_version(&*self.store, self.base) && !is_lost() {
                return result;
            }
            match look(None) {
                // Others change it so often that no whole version could be read.
                Err(FrameError::Corrupt(_)) => break,
                Err(FrameError::Io(err)) if err.kind() == ErrorKind::UnexpectedEof => break,
                looked => looked?,
            };
        }
        Err(FrameError::Changed)
    }

    pub fn chunk_header(&self, idx: usize) -> Result<ChunkHeader, FrameError> {
        match is_stored(self.offset(idx)?) {
            true => self.read_checked(|| self.header_of(idx)),
            false => self.header_of(idx),
        }
    }

    /// Headers of several chunks. The version is looked at only once.
    pub(super) fn chunk_headers(
        &self,
        chunks: std::ops::Range<usize>,
    ) -> Result<Vec<ChunkHeader>, FrameError> {
        self.read_checked(|| {
            let headers = chunks.clone().map(|idx| self.header_of(idx));
            headers.collect()
        })
    }

    fn header_of(&self, idx: usize) -> Result<ChunkHeader, FrameError> {
        let offset = self.offset(idx)?;
        if is_stored(offset) {
            return self.version.header_at(&*self.store, self.base, offset);
        }
        ChunkHeader::read(&self.special_chunk(idx, offset)?)
            .map_err(|_| corrupt("invalid special chunk"))
    }

    /// The compressed chunk `idx`.
    pub fn read_chunk(&self, idx: usize) -> Result<Vec<u8>, FrameError> {
        self.read_chunk_blocks(idx, None, &OneByOne)
            .map(StoredChunk::whole)
    }

    /// Like [`Self::read_chunk`], but it may leave out the blocks that `mask_of` sets.
    pub(super) fn read_chunk_blocks(
        &self,
        idx: usize,
        mask_of: Option<&MaskOf<'_>>,
        reads: &dyn Reads,
    ) -> Result<StoredChunk<Vec<u8>>, FrameError> {
        let offset = self.offset(idx)?;
        if !is_stored(offset) {
            return self.special_chunk(idx, offset).map(StoredChunk::Whole);
        }
        let first = match mask_of {
            None => {
                // Mostly the next chunk is right behind it. Else this is only a wrong guess.
                let next = self.offsets.get(idx + 1).copied().filter(|&o| is_stored(o));
                let len = next.unwrap_or(self.cbytes).checked_sub(offset);
                let max_len = self.chunksize() as u64 + BLOSC2_MAX_OVERHEAD as u64;
                len.filter(|&len| len <= max_len).unwrap_or(0)
            }
            Some(_) => {
                let nblocks = self.chunksize() as u64 / self.blocksize().max(1) as u64 + 1;
                (nblocks * 4 + BLOSC_EXTENDED_HEADER_LENGTH as u64).min(MAX_TABLE_READ)
            }
        };
        self.read_checked(|| self.read_stored_blocks(offset, first, mask_of, reads))
    }

    pub(super) fn read_stored(&self, offset: u64) -> Result<Vec<u8>, FrameError> {
        self.read_stored_blocks(offset, 0, None, &OneByOne)
            .map(StoredChunk::whole)
    }

    /// Read the chunk stored at `offset`, starting with at least `first` bytes.
    fn read_stored_blocks(
        &self,
        offset: u64,
        first: u64,
        mask_of: Option<&MaskOf<'_>>,
        reads: &dyn Reads,
    ) -> Result<StoredChunk<Vec<u8>>, FrameError> {
        let room = self.cbytes.saturating_sub(offset);
        let pos = self.base + self.version.header.len() as u64 + offset;
        let read_at = |buf: &mut [u8], pos| self.store.read_at(buf, pos);
        let mut head = zeroed(first.max(FIRST_READ as u64).min(room))?;
        match reads.read(vec![(pos, &mut head)], &read_at) {
            // The file can end sooner than this version did, but not before its last chunk.
            Err(err) if err.kind() == std::io::ErrorKind::UnexpectedEof => {
                head.truncate(BLOSC_EXTENDED_HEADER_LENGTH);
                reads.read(vec![(pos, &mut head)], &read_at)?;
            }
            read => read?,
        }
        let header = self.parse_header(&head, room)?;
        compress::read_chunk(head, &header, mask_of, |pieces| {
            let pieces = pieces.into_iter();
            let pieces = pieces.map(|(at, buf)| (pos + at as u64, buf)).collect();
            Ok(reads.read(pieces, &read_at)?)
        })
    }
}

impl From<&'static str> for FrameError {
    fn from(what: &'static str) -> Self {
        corrupt(what)
    }
}
