//! Tests of what is not visible from outside. The others are in `tests/frame_file.rs`.

use super::*;
use crate::compress::{self, CParams, DParams};
use crate::schunk::change::{Change, ChunkBytes, ChunkEdit, FrameInfo};
use crate::schunk::contents::{ChunkSource, Contents};
use crate::schunk::{Metalayer, Schunk};
use std::sync::atomic::{AtomicU64, Ordering};

const TYPESIZE: usize = 4;

struct Random(u64);

impl Random {
    fn below(&mut self, end: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 >> 8) % end
    }
}

fn data(id: u64, len: usize) -> Vec<u8> {
    let mut random = Random(id * 2 + 1);
    let noise = random.below(len as u64) as usize;
    let mut data = vec![id as u8; len];
    data[..noise].fill_with(|| random.below(256) as u8);
    data
}

fn cparams() -> CParams {
    CParams {
        typesize: TYPESIZE as i32,
        ..Default::default()
    }
}

fn chunk(id: u64, len: usize) -> Vec<u8> {
    compress::compress_chunk(&data(id, len), &cparams()).unwrap()
}

fn replace(idx: usize, chunk: Vec<u8>) -> Edit<'static> {
    Edit {
        replaced: vec![(idx, Cow::Owned(chunk))],
        ..Edit::default()
    }
}

/// Counts bytes that are read and written.
#[derive(Debug)]
struct Counted {
    file: DiskFile,
    read: AtomicU64,
    written: AtomicU64,
}

impl Counted {
    fn open(path: &Path) -> Self {
        Self {
            file: DiskFile::open(path, true).unwrap(),
            read: AtomicU64::new(0),
            written: AtomicU64::new(0),
        }
    }

    fn take(&self) -> (u64, u64) {
        let take = |count: &AtomicU64| count.swap(0, Ordering::Relaxed);
        (take(&self.read), take(&self.written))
    }
}

impl Storage for Counted {
    fn read_at(&self, buf: &mut [u8], pos: u64) -> std::io::Result<()> {
        self.read.fetch_add(buf.len() as u64, Ordering::Relaxed);
        self.file.read_at(buf, pos)
    }

    fn write_at(&self, buf: &[u8], pos: u64) -> std::io::Result<()> {
        self.written.fetch_add(buf.len() as u64, Ordering::Relaxed);
        self.file.write_at(buf, pos)
    }

    fn size(&self) -> std::io::Result<u64> {
        self.file.size()
    }

    fn set_size(&self, size: u64) -> std::io::Result<()> {
        self.file.set_size(size)
    }

    fn sync(&self) -> std::io::Result<()> {
        self.file.sync()
    }
}

/// A file with a list of free space that is not true, but has the right hash.
#[test]
fn wrong_lists_overwrite_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("frame.b2frame");
    let mut random = Random(3);
    let (mut used, mut edits) = (0, 0);
    for round in 0..600 {
        let mut schunk = Schunk::new(cparams(), DParams::default());
        for id in 0..12 {
            schunk.append_chunk(&chunk(round * 100 + id, 1024)).unwrap();
        }
        let content = schunk.to_contiguous_frame().unwrap();
        std::fs::write(&path, &content).unwrap();
        let old = Version::load(&DiskFile::open(&path, false).unwrap(), 0)
            .unwrap()
            .0;
        let index_at = old.header.len() + old.cbytes as usize;
        let index = &content[index_at..index_at + old.index_len as usize];

        // Gaps in chunks, over several of them, in the index or in no order.
        let mut gaps = Vec::new();
        let mut at = 0;
        for _ in 0..1 + random.below(6) {
            let start = at + random.below(old.cbytes / 3);
            let end = start + 1 + random.below(1500);
            gaps.push((start, end));
            at = end;
        }
        if random.below(4) == 0 {
            // Only what the offsets cannot tell.
            let places = old.by_place();
            gaps = places
                .windows(2)
                .map(|pair| (pair[0] + 16 + random.below(16), pair[1]))
                .filter(|(start, end)| start < end)
                .collect();
        }
        let (pairs, count) = encode_gaps(gaps.into_iter());
        let count = match random.below(10) {
            0 => count + 1,
            _ => count,
        };
        let flags = ListFlags {
            is_complete: true,
            is_probed: true,
            has_readers: false,
        };
        let end = finish_list(
            old.cbytes,
            old.header.len(),
            index,
            &pairs,
            count,
            flags,
            &new_stamp(),
        );
        let mut content = content.clone();
        let trailer_at = index_at + index.len();
        content.splice(trailer_at..trailer_at, pairs.into_iter().chain(end));
        let len = content.len() as u64;
        content[FRAME_LEN..FRAME_LEN + 8].copy_from_slice(&len.to_be_bytes());
        std::fs::write(&path, &content).unwrap();

        let (_, list) = Version::load(&DiskFile::open(&path, false).unwrap(), 0).unwrap();
        used += usize::from(list.is_some_and(|l| l.decode(old.by_place(), old.cbytes).is_some()));
        let mut frame = FrameFile::open(&path, 0, true).unwrap();
        let mut ids: Vec<u64> = (0..12).map(|id| round * 100 + id).collect();
        for id in 50..56 {
            let before = std::fs::read(&path).unwrap();
            let held = frame.snapshot();
            let chunks: Vec<_> = (0..ids.len())
                .map(|idx| held.read_chunk(idx).unwrap())
                .collect();
            let idx = match random.below(2) {
                0 => ids.len() - 1,
                _ => random.below(ids.len() as u64) as usize,
            };
            if random.below(3) == 0 {
                ids.remove(idx);
                let edit = Edit {
                    deleted: vec![idx],
                    ..Edit::default()
                };
                frame.commit(&edit).unwrap();
            } else {
                ids[idx] = round * 100 + id;
                frame.commit(&replace(idx, chunk(ids[idx], 1024))).unwrap();
            }
            edits += 1;
            // The old version is whole if only its header comes back.
            let mut file = std::fs::read(&path).unwrap();
            let header_len = held.header.len();
            file[..header_len].copy_from_slice(&before[..header_len]);
            for (&offset, chunk) in held.offsets.iter().zip(&chunks) {
                if is_stored(offset) {
                    let at = header_len + offset as usize;
                    assert!(file[at..at + chunk.len()] == chunk[..]);
                }
            }
            for (idx, &id) in ids.iter().enumerate() {
                let chunk = frame.read_chunk(idx).unwrap();
                assert!(compress::decompress_chunk(&chunk).unwrap() == data(id, 1024));
            }
        }
    }
    println!("{used} lists used, {edits} edits");
    assert!(used > 100);
}

#[test]
fn a_store_does_what_the_super_chunk_says() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("frame.b2frame");
    let mut schunk = Schunk::new(cparams(), DParams::default());
    schunk.add_metalayer("meta", b"abc").unwrap();
    std::fs::write(&path, schunk.to_contiguous_frame().unwrap()).unwrap();
    let store = FrameStore::open(&path, 0, None).unwrap();
    let mut index = store.snapshot();
    let mut random = Random(5);
    let mut ids: Vec<(u64, usize)> = Vec::new();
    let mut metalayers = schunk.metalayers.clone();
    let mut vlmetalayers = Vec::new();
    let zeros = |len: usize| -> ChunkBytes {
        compress::compress_chunk(&vec![0; len], &cparams())
            .unwrap()
            .into()
    };
    let content = |&(id, len): &(u64, usize)| match id {
        0 => vec![0; len],
        _ => data(id, len),
    };
    let first = index.clone();
    for round in 1..300u64 {
        let mut after = ids.clone();
        let len = ids.len();
        let idx = random.below(len as u64 + 1) as usize;
        let new: ChunkBytes = chunk(round, 1024).into();
        let edit = match random.below(8) {
            _ if len < 3 => {
                after.extend([(0, 1024); 5]);
                ChunkEdit::insert(len, vec![zeros(1024); 5])
            }
            0 if round == 299 => ChunkEdit::default(),
            0 | 1 => {
                after.insert(idx, (round, 1024));
                ChunkEdit::insert(idx, [new])
            }
            2 if idx < len => {
                after.remove(idx);
                ChunkEdit::delete(idx)
            }
            3 => {
                let order: Vec<usize> = (0..len).rev().collect();
                after.reverse();
                ChunkEdit::reorder(order)
            }
            4 => {
                metalayers[0].content = vec![round as u8; 3];
                vlmetalayers = vec![Metalayer {
                    name: "vl".into(),
                    content: vec![round as u8; round as usize],
                }];
                ChunkEdit::default()
            }
            // Another length of the header.
            5 if round % 5 == 0 => {
                metalayers[0].content.push(1);
                ChunkEdit::default()
            }
            // Special chunks need data then.
            6 if round > 250 => {
                after.insert(0, (round, 500));
                ChunkEdit::insert(0, [chunk(round, 500).into()])
            }
            _ if idx < len => {
                after[idx] = (round, 1024);
                ChunkEdit::replace(vec![(idx, new)])
            }
            _ => continue,
        };
        let is_regular = after.iter().all(|&(_, len)| len == 1024);
        let info = FrameInfo {
            metalayers: &metalayers,
            vlmetalayers: &vlmetalayers,
            vlmetalayer_encoded: &vec![None; vlmetalayers.len()],
            nchunks: after.len(),
            nbytes: after.iter().map(|&(_, len)| len as i64).sum(),
            chunksize: if is_regular { 1024 } else { 0 },
            ..schunk.frame_info()
        };
        let change = Change {
            edit: &edit,
            info,
            chunks: &Contents::default(),
        };
        let next = store.change(&index, &change, &edit_of(&change)).unwrap();
        for (idx, id) in ids.iter().enumerate() {
            assert!(compress::decompress_chunk(&index.read(idx).unwrap()).unwrap() == content(id));
        }
        if !edit.is_empty() {
            assert!(matches!(
                store.change(&index, &change, &edit_of(&change)),
                Err(FrameError::Changed)
            ));
        }
        (index, ids) = (next, after);
        let opened = Schunk::open(path.to_str().unwrap()).unwrap();
        assert_eq!(opened.nchunks(), ids.len() as i64);
        assert_eq!(opened.metalayers, metalayers);
        assert_eq!(opened.vlmetalayers, vlmetalayers);
        let lazy = Schunk::open_lazy_frame(&path).unwrap();
        assert_eq!(lazy.vlmetalayers, vlmetalayers);
        for (idx, id) in ids.iter().enumerate() {
            assert!(opened.decompress_chunk(idx as i64).unwrap() == content(id));
            assert!(lazy.decompress_chunk(idx as i64).unwrap() == content(id));
            assert_eq!(index.read_header(idx).unwrap().nbytes as usize, id.1);
        }
        assert!(index.frame_len() <= std::fs::metadata(&path).unwrap().len());
        assert!(index.cbytes() < index.frame_len());
    }
    assert!(first.offsets().is_empty() && first.read(0).is_err());
    drop((first, index));
    // Only now nobody reads the old chunks.
    let last = store.snapshot();
    store.trim();
    assert_eq!(last.frame_len(), std::fs::metadata(&path).unwrap().len());
    assert!(ids.iter().any(|&(_, len)| len == 500));
}

/// Replaced chunks of over 64 MB are switched in parts.
#[test]
fn large_edits_come_in_parts() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("frame.b2frame");
    let raw = |id: u8| {
        let cparams = CParams {
            clevel: 0,
            ..cparams()
        };
        compress::compress_chunk(&vec![id; 20 << 20], &cparams).unwrap()
    };
    let mut schunk = Schunk::new(cparams(), DParams::default());
    for id in 0..8 {
        schunk.append_chunk(&raw(id)).unwrap();
    }
    schunk.to_file(path.to_str().unwrap()).unwrap();
    drop(schunk);
    let before = std::fs::metadata(&path).unwrap().len();
    let mut frame = FrameFile::open(&path, 0, true).unwrap();
    let edit = Edit {
        replaced: (0..8)
            .map(|idx| (idx, Cow::Owned(raw(100 + idx as u8))))
            .collect(),
        deleted: vec![],
        order: Some(vec![7, 6, 5, 4, 3, 2, 1, 0]),
        ..Edit::default()
    };
    frame.commit(&edit).unwrap();
    for idx in 0..8 {
        let chunk = frame.read_chunk(idx).unwrap();
        assert_eq!(chunk[32], 107 - idx as u8);
    }
    let after = frame.frame_len();
    println!("{before} bytes, then {after}");
    // The whole thing at once would take twice the size.
    assert!(after < before + 200 * (1 << 20) && after < before * 9 / 4);
    assert!(is_low(before, &path));
}

/// Used blocks, where the system tells.
fn is_low(before: u64, path: &Path) -> bool {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let used = std::fs::metadata(path).unwrap().blocks() * 512;
        println!("{used} bytes used on disk");
        used < before * 8 / 5
    }
    #[cfg(not(unix))]
    {
        let _ = (before, path);
        true
    }
}

impl<S: Storage> FrameFile<S> {
    fn free_space_is_known(&self) -> bool {
        lock(&self.shared.state).as_ref().unwrap().is_complete
    }
}

/// A frame of `count` chunks that claims to have 1 MB each. Most of it are holes in the
/// file. Two headers share a block of the disk, where possible.
fn write_sparse_frame(path: &Path, count: usize, uneven: bool) {
    const CHUNK: usize = 1 << 20;
    let file = std::fs::File::create(path).unwrap();
    drop(file);
    let store = DiskFile::open(path, true).unwrap();
    let mut schunk = Schunk::new(cparams(), DParams::default());
    schunk.add_vlmetalayer("vm", b"abc").unwrap();
    let mut header = frame::build_header(&schunk.frame_info(), 0);
    let len = header.len() as u64;
    let mut random = Random(77);
    let mut offsets = Vec::with_capacity(count);
    let mut at = 0u64;
    for idx in 0..count {
        // Alternating a chunk of 40 bytes and one of 1 MB, which is a hole after its header.
        let value = (idx as u64).to_le_bytes();
        let mut head = [0u8; 48];
        let is_small = idx % 2 == 0;
        let cbytes = if is_small { 40 } else { CHUNK + 32 };
        let chunk_header = crate::header::ChunkHeader {
            version: BLOSC2_VERSION_FORMAT_STABLE,
            versionlz: 1,
            flags: BLOSC_DOSHUFFLE | BLOSC_DOBITSHUFFLE | if is_small { 0 } else { BLOSC_MEMCPYED },
            typesize: 4,
            nbytes: CHUNK as i32,
            blocksize: 1 << 18,
            cbytes: cbytes as i32,
            blosc2_flags: if is_small {
                BLOSC2_SPECIAL_VALUE << 4
            } else {
                0
            },
            ..Default::default()
        };
        chunk_header.write(&mut head);
        head[32..40].copy_from_slice(&value);
        store.write_at(&head[..40], len + at).unwrap();
        offsets.push(at);
        at += cbytes as u64;
        if !is_small {
            // Up to 1 TB for a million.
            at += CHUNK as u64 - 72;
            if uneven {
                at -= random.below(CHUNK as u64 / 2);
            }
        }
    }
    let index = frame::build_offsets_chunk(&frame::offsets_bytes(&offsets));
    let trailer = frame::build_trailer(&schunk.frame_info());
    let frame_len = len + at + (index.len() + trailer.len()) as u64;
    header[FRAME_LEN..FRAME_LEN + 8].copy_from_slice(&frame_len.to_be_bytes());
    header[NBYTES..NBYTES + 8].copy_from_slice(&((count * CHUNK) as i64).to_be_bytes());
    header[CBYTES..CBYTES + 8].copy_from_slice(&at.to_be_bytes());
    header[CHUNKSIZE..CHUNKSIZE + 4].copy_from_slice(&(CHUNK as i32).to_be_bytes());
    header[HAS_VLMETA] = 0xc3;
    store
        .write_at(&[index, trailer].concat(), len + at)
        .unwrap();
    store.write_at(&header, 0).unwrap();
}

fn measure(count: usize, uneven: bool) {
    let dir = match std::env::var_os("BLOSC2_BIG_DIR") {
        Some(dir) => tempfile::tempdir_in(dir).unwrap(),
        None => tempfile::tempdir().unwrap(),
    };
    let path = dir.path().join("frame.b2frame");
    write_sparse_frame(&path, count, uneven);
    let mut random = Random(9);
    let label = if uneven { "uneven" } else { "even" };
    println!("{count} chunks, {label}:");
    let mut frame = None;
    // Bytes do not depend on the time, so they are checked.
    let mut index = 0;
    for step in 0..8 {
        let start = std::time::Instant::now();
        let mut opened = match frame.take() {
            Some(frame) => frame,
            None => FrameFile::with_storage(Counted::open(&path), 0).unwrap(),
        };
        let (read, _) = opened.store.take();
        if step == 0 || step == 5 {
            println!("  open: {:?}, {read} bytes read", start.elapsed());
        }
        let new = chunk(step, 1 << 20);
        let idx = random.below(opened.nchunks() as u64) as usize;
        let start = std::time::Instant::now();
        let (what, bytes) = match step % 5 {
            0 | 1 => {
                opened.commit(&replace(idx, new.clone())).unwrap();
                ("update", new.len())
            }
            2 | 3 => {
                let edit = Edit {
                    deleted: vec![idx],
                    ..Edit::default()
                };
                opened.commit(&edit).unwrap();
                ("delete", 0)
            }
            _ => {
                let at = opened.nchunks();
                let edit = Edit {
                    inserted: vec![(at, Cow::Borrowed(&new[..]))],
                    ..Edit::default()
                };
                opened.commit(&edit).unwrap();
                assert!(opened.read_chunk(at).unwrap() == new);
                ("append", new.len())
            }
        };
        let time = start.elapsed();
        let (read, written) = opened.store.take();
        let tail = opened.frame_len - opened.header.len() as u64 - opened.cbytes;
        println!(
            "  {what}: {time:?}, {read} bytes read, {written} written, chunk {bytes}, tail {tail}"
        );
        let largest = index.max(tail) + 40 * 64;
        assert!(written <= largest + bytes as u64);
        assert!(read <= largest + 32 * 24 + 2 * bytes as u64 + 1024);
        index = tail;
        if step != 4 {
            frame = Some(opened);
        }
    }
    let mut frame = frame.unwrap();
    if uneven {
        // With a list of all free space, which is behind every second chunk.
        while !frame.compact(1).unwrap().done && !frame.free_space_is_known() {}
        for step in 100..106 {
            let start = std::time::Instant::now();
            let mut opened = FrameFile::with_storage(Counted::open(&path), 0).unwrap();
            let open = start.elapsed();
            let (read_to_open, _) = opened.store.take();
            let new = chunk(step, 1 << 20);
            let idx = random.below(opened.nchunks() as u64) as usize;
            for _ in 0..2 {
                let start = std::time::Instant::now();
                opened.commit(&replace(idx, new.clone())).unwrap();
                let (time, (read, written)) = (start.elapsed(), opened.store.take());
                let (len, index, list) = (
                    new.len(),
                    opened.index_len,
                    tail_len(&opened) - opened.index_len,
                );
                println!(
                    "  known gaps: open {open:?}, {read_to_open} bytes read; update {time:?}, \
                     {read} read, {written} written, chunk {len}, index {index}, list {list}"
                );
            }
        }
        frame = FrameFile::with_storage(Counted::open(&path), 0).unwrap();
    }
    for _ in 0..100 {
        let idx = random.below(frame.nchunks() as u64) as usize;
        assert_eq!(frame.chunk_header(idx).unwrap().nbytes, 1 << 20);
    }
    if let Some(kept) = std::env::var_os("BLOSC2_KEEP_BIG") {
        std::fs::rename(&path, kept).unwrap();
    }
}

#[test]
fn an_edit_costs_the_same_in_large_files() {
    measure(16, true);
    measure(2000, true);
}

/// Takes about 2 GB of space, in `BLOSC2_BIG_DIR` if set. For the times, run it with
/// `--release -- --ignored --nocapture`.
#[test]
#[ignore]
fn an_edit_of_a_file_of_1_tb() {
    measure(1_000_000, false);
    measure(1_000_000, true);
}

/// Memory of this process that is not that of a file, in MB.
#[cfg(target_os = "linux")]
fn memory_mb() -> f64 {
    let status = std::fs::read_to_string("/proc/self/status").unwrap();
    let line = status.lines().find(|line| line.starts_with("RssAnon"));
    let kb = line.unwrap().split_whitespace().nth(1).unwrap();
    kb.parse::<f64>().unwrap() / 1024.0
}

/// The same for all that a user has. Run this one alone, see [`an_edit_of_a_file_of_1_tb`].
#[cfg(target_os = "linux")]
#[test]
#[ignore]
fn a_schunk_of_1_tb_is_edited_with_little_memory() {
    const CHUNK: usize = 1 << 20;
    let dir = match std::env::var_os("BLOSC2_BIG_DIR") {
        Some(dir) => tempfile::tempdir_in(dir).unwrap(),
        None => tempfile::tempdir().unwrap(),
    };
    let path = dir.path().join("frame.b2frame");
    write_sparse_frame(&path, 1_000_000, true);
    let before = memory_mb();
    let mut schunk = None;
    let mut time = |what: &str, step: &mut dyn FnMut(&mut Option<Schunk>)| {
        for _ in 0..3 {
            let start = std::time::Instant::now();
            step(&mut schunk);
            let (time, memory) = (start.elapsed(), memory_mb() - before);
            println!("  {what}: {time:?}, {memory:.0} MB");
            assert!(memory < 150.0);
        }
    };
    let new = vec![7; CHUNK];
    time("open", &mut |schunk| {
        *schunk = Some(Schunk::open(path.to_str().unwrap()).unwrap())
    });
    let mut edit = |what: &str, edit: &mut dyn FnMut(&mut Schunk)| {
        time(what, &mut |schunk| edit(schunk.as_mut().unwrap()));
    };
    edit("update", &mut |schunk| {
        schunk.update_buffer(500_000, &new).unwrap();
    });
    edit("set_slice", &mut |schunk| {
        schunk.set_slice(700_000 * CHUNK + 5, &[1; 10]).unwrap()
    });
    edit("get_slice", &mut |schunk| {
        assert_eq!(schunk.get_slice(700_000 * CHUNK + 5, 10).unwrap(), [1; 10]);
    });
    edit("append", &mut |schunk| {
        schunk.append_buffer(&new).unwrap();
    });
    edit("insert", &mut |schunk| {
        schunk.insert_buffer(3, &new).unwrap();
    });
    edit("delete", &mut |schunk| {
        schunk.delete_chunk(900_000).unwrap();
    });
    edit("vlmetalayer", &mut |schunk| {
        schunk.update_vlmetalayer("vm", b"another one").unwrap();
    });
}

/// Bytes from the index to the end, without the trailer.
fn tail_len(version: &Version) -> u64 {
    let start = (version.header.len() + version.trailer.len()) as u64 + version.cbytes;
    version.frame_len - start
}

/// A lazy handle does not keep its file open, so a new file can get the inode when that one
/// is removed.
#[test]
fn a_file_with_the_inode_of_another_frame_in_use_is_a_new_one() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("frame");
    let mut lazy = Vec::new();
    for round in 0..200 {
        let old = dir.path().join("old");
        let mut schunk = Schunk::new(cparams(), DParams::default());
        schunk.append_buffer(&data(round, 1024)).unwrap();
        schunk.to_file(old.to_str().unwrap()).unwrap();
        lazy.push(Schunk::open_lazy_frame(&old).unwrap());

        let mut new = Schunk::new(cparams(), DParams::default());
        new.add_metalayer("meta", b"abc").unwrap();
        new.to_file(path.to_str().unwrap()).unwrap();
        let store = FrameStore::open(&path, 0, None).unwrap();
        std::fs::remove_file(&old).unwrap();
        let chunk = chunk(1000 + round, 1024);
        let append = ChunkEdit::insert(0, [chunk.clone().into()]);
        // Another length of the header puts a new file in place.
        new.metalayers[0].content.push(1);
        for (edit, len) in [(ChunkEdit::default(), 0), (append, 1)] {
            let info = FrameInfo {
                nchunks: len,
                nbytes: 1024 * len as i64,
                chunksize: 1024,
                ..new.frame_info()
            };
            let change = Change {
                edit: &edit,
                info,
                chunks: &Contents::default(),
            };
            let index = store.snapshot();
            store.change(&index, &change, &edit_of(&change)).unwrap();
        }
        assert!(store.snapshot().read(0).unwrap()[..] == chunk[..]);
        assert!(lazy.last().unwrap().decompress_chunk(0).is_err());
    }
}

/// A file that ends too early for one of the reads, as if somebody made it shorter just then.
struct Shrinking {
    file: DiskFile,
    /// Reads until then.
    left: AtomicU64,
}

impl Storage for Shrinking {
    fn read_at(&self, buf: &mut [u8], pos: u64) -> std::io::Result<()> {
        let left = self.left.load(Ordering::Relaxed);
        self.left.store(left.wrapping_sub(1), Ordering::Relaxed);
        match left {
            0 => Err(std::io::ErrorKind::UnexpectedEof.into()),
            _ => self.file.read_at(buf, pos),
        }
    }

    fn write_at(&self, buf: &[u8], pos: u64) -> std::io::Result<()> {
        self.file.write_at(buf, pos)
    }

    fn size(&self) -> std::io::Result<u64> {
        self.file.size()
    }

    fn set_size(&self, size: u64) -> std::io::Result<()> {
        self.file.set_size(size)
    }

    fn sync(&self) -> std::io::Result<()> {
        self.file.sync()
    }
}

#[test]
fn frames_that_get_shorter_are_read_again() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("frame.b2frame");
    let mut schunk = Schunk::new(cparams(), DParams::default());
    for id in 0..3 {
        schunk.append_buffer(&data(id, 400)).unwrap();
    }
    schunk.to_file(&path).unwrap();
    // Now it has a stamp, which is looked at, too.
    let mut frame = FrameFile::with_storage(DiskFile::open(&path, true).unwrap(), 0).unwrap();
    frame.commit(&replace(1, chunk(7, 400))).unwrap();
    drop(frame);
    for nth in 0.. {
        let store = Shrinking {
            file: DiskFile::open(&path, true).unwrap(),
            left: AtomicU64::new(nth),
        };
        let (version, _) = Version::load(&store, 0).unwrap();
        assert_eq!(version.offsets.len(), 3);
        // Not reached any more.
        if store.left.load(Ordering::Relaxed) < u64::MAX / 2 {
            assert!(nth > 3, "{nth}");
            break;
        }
    }
}
