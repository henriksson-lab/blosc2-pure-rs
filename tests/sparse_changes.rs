//! Changes of sparse frames on disk write only what changed, and leave a frame that
//! can be read at any time.
#[cfg(feature = "_ffi")]
mod common;

use blosc2_pure_rs::b2nd::{B2ndArray, B2ndMeta};
use blosc2_pure_rs::compress::{CParams, DParams};
use blosc2_pure_rs::schunk::{LazySchunk, Schunk};
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};

const CHUNK: usize = 400;

/// Data of a chunk that tells which one it is, and does not become a special one.
fn data(version: u32, len: usize) -> Vec<u8> {
    let stamp = version.to_le_bytes();
    (0..len)
        .map(|i| stamp[i % 4] ^ ((i / 4 * 7) as u8))
        .collect()
}

fn schunk_of(chunks: &[Vec<u8>]) -> Schunk {
    let mut schunk = Schunk::new(CParams::default(), DParams::default());
    schunk.add_metalayer("fixed", b"0000").unwrap();
    for chunk in chunks {
        schunk.append_buffer(chunk).unwrap();
    }
    schunk
}

fn create(path: &Path, count: u32) -> Vec<Vec<u8>> {
    let chunks: Vec<_> = (0..count).map(|idx| data(idx, CHUNK)).collect();
    schunk_of(&chunks).write_sparse_frame_dir(path).unwrap();
    chunks
}

fn open(path: &Path) -> Schunk {
    Schunk::open(path.to_str().unwrap()).unwrap()
}

fn chunks_of(schunk: &Schunk) -> Vec<Vec<u8>> {
    (0..schunk.nchunks())
        .map(|idx| schunk.decompress_chunk(idx).unwrap())
        .collect()
}

/// Names of all files with something that differs for a file written later.
fn files(path: &Path) -> BTreeMap<String, (u64, Option<std::time::SystemTime>)> {
    let entries = std::fs::read_dir(path).unwrap().map(|entry| {
        let entry = entry.unwrap();
        let metadata = entry.metadata().unwrap();
        #[cfg(unix)]
        let inode = std::os::unix::fs::MetadataExt::ino(&metadata);
        #[cfg(not(unix))]
        let inode = 0;
        let name = entry.file_name().into_string().unwrap();
        (name, (inode, metadata.modified().ok()))
    });
    entries.collect()
}

/// Held for writing by tests that look at which files are written. Unrelated files can
/// share the counter that tells whether a frame is unchanged, and then all of its files
/// are written again.
static OTHER_WRITES: std::sync::RwLock<()> = std::sync::RwLock::new(());

/// How many files `change` writes in the directory. Files never get new content.
fn written(path: &Path, change: impl FnOnce()) -> usize {
    let before = files(path);
    let contents: Vec<_> = before
        .keys()
        .map(|name| (name.clone(), std::fs::read(path.join(name)).unwrap()))
        .collect();
    change();
    let after = files(path);
    for (name, content) in contents {
        if name != "chunks.b2frame" && after.contains_key(&name) {
            assert!(std::fs::read(path.join(&name)).unwrap() == content);
        }
    }
    let is_new = |(name, file): &(&String, _)| before.get(*name) != Some(*file);
    after.iter().filter(is_new).count()
}

#[cfg(feature = "_ffi")]
fn check_with_c(path: &Path, chunks: &[Vec<u8>]) {
    use common::ffi;
    let urlpath = std::ffi::CString::new(path.to_str().unwrap()).unwrap();
    unsafe {
        let schunk = ffi::blosc2_schunk_open(urlpath.as_ptr());
        assert!(!schunk.is_null(), "C cannot open the frame");
        assert_eq!((*schunk).nchunks, chunks.len() as i64);
        for (idx, chunk) in chunks.iter().enumerate() {
            let mut found = vec![0u8; chunk.len() + 1];
            let len = ffi::blosc2_schunk_decompress_chunk(
                schunk,
                idx as i64,
                found.as_mut_ptr().cast(),
                chunk.len() as i32,
            );
            assert_eq!(len, chunk.len() as i32, "C, chunk {idx}");
            assert!(found[..chunk.len()] == chunk[..], "C, chunk {idx}");
        }
        ffi::blosc2_schunk_free(schunk);
    }
}

/// The frame on disk has these chunks, and no other files.
fn check(path: &Path, chunks: &[Vec<u8>]) {
    let opened = open(path);
    assert!(chunks_of(&opened) == chunks);
    let lazy = Schunk::open_lazy_frame(path).unwrap();
    assert!(lazy.decompress_all().unwrap() == chunks.concat());
    assert_eq!(opened.nbytes as usize, chunks.concat().len());
    let stored = lazy.chunk_refs().iter();
    let mut names: Vec<_> = stored
        .filter(|chunk| chunk.offset >> 63 == 0)
        .map(|chunk| format!("{:08X}.chunk", chunk.offset))
        .collect();
    if opened.nchunks() == 0 {
        names.clear();
    }
    names.push("chunks.b2frame".into());
    names.sort();
    assert!(files(path).into_keys().eq(names));
    #[cfg(feature = "_ffi")]
    check_with_c(path, chunks);
}

/// A lazy schunk that was opened earlier gives the old data or says why not.
fn check_old(lazy: &LazySchunk, chunks: &[Vec<u8>]) -> usize {
    let mut found = 0;
    for (idx, chunk) in chunks.iter().enumerate() {
        for result in [
            lazy.decompress_chunk(idx as i64),
            lazy.lazy_chunk(idx as i64).map(|_| chunk.clone()),
        ] {
            match result {
                Ok(data) => {
                    assert!(data == *chunk, "wrong data of chunk {idx}");
                    found += 1;
                }
                Err(err) => assert!(err.contains("was rewritten"), "{err}"),
            }
        }
    }
    found / 2
}

#[test]
fn single_changes_only_write_what_changed() {
    let _others = OTHER_WRITES.write().unwrap_or_else(|err| err.into_inner());
    #[cfg(feature = "_ffi")]
    let _blosc2 = common::Blosc2::new();
    type Change = fn(&mut Schunk, &mut Vec<Vec<u8>>, u32);
    // With the number of files, one of which is the index.
    let changes: [(&str, usize, Change); 10] = [
        ("update", 2, |schunk, chunks, step| {
            chunks[7] = data(step, CHUNK);
            schunk.update_chunk(7, &chunks[7]).unwrap();
        }),
        ("insert", 2, |schunk, chunks, step| {
            chunks.insert(7, data(step, CHUNK));
            schunk.insert_buffer(7, &chunks[7]).unwrap();
        }),
        ("append", 2, |schunk, chunks, step| {
            chunks.push(data(step, CHUNK));
            schunk.append_buffer(chunks.last().unwrap()).unwrap();
        }),
        ("delete", 1, |schunk, chunks, _| {
            chunks.remove(7);
            schunk.delete_chunk(7).unwrap();
        }),
        ("reorder", 1, |schunk, chunks, _| {
            chunks.reverse();
            let order: Vec<_> = (0..chunks.len() as i64).rev().collect();
            schunk.reorder_chunks(&order).unwrap();
        }),
        ("slice", 4, |schunk, chunks, step| {
            let new = data(step, CHUNK + 20);
            schunk.set_slice(8 * CHUNK - 10, &new).unwrap();
            let mut all = chunks.concat();
            all[8 * CHUNK - 10..][..new.len()].copy_from_slice(&new);
            *chunks = all.chunks(CHUNK).map(<[u8]>::to_vec).collect();
        }),
        ("zeros", 1, |schunk, chunks, step| {
            let idx = step as usize % 20;
            chunks[idx] = vec![0; CHUNK];
            schunk.update_chunk(idx as i64, &chunks[idx]).unwrap();
        }),
        ("other size", 2, |schunk, chunks, step| {
            chunks[5] = data(step, CHUNK + 4 * step as usize);
            schunk.update_chunk(5, &chunks[5]).unwrap();
        }),
        ("metalayer", 1, |schunk, _, step| {
            schunk
                .update_metalayer("fixed", &step.to_le_bytes())
                .unwrap();
        }),
        ("VL-metalayer", 1, |schunk, _, step| {
            let content = data(step, 100 + step as usize);
            schunk
                .add_vlmetalayer(&format!("vl{step}"), &content)
                .unwrap();
        }),
    ];
    let dir = tempfile::tempdir().unwrap();
    for (name, count, change) in changes {
        let path = dir.path().join(name);
        let mut chunks = create(&path, 40);
        // The first change after opening, and later ones.
        for round in 0..2 {
            let mut schunk = open(&path);
            for step in 0..3 {
                let version = 1000 + 10 * round + step;
                let step = if name == "other size" {
                    1 + step + 3 * round
                } else {
                    version
                };
                let found = written(&path, || change(&mut schunk, &mut chunks, step));
                // One more keeps the ID of a deleted chunk from being used again.
                let is_right = found <= count + usize::from(["zeros"].contains(&name));
                assert!(is_right, "{name} {round} {step}: {found} files");
                assert!(chunks_of(&schunk) == chunks, "{name}");
                check(&path, &chunks);
            }
        }
    }
}

/// C takes no ID that is larger than the frame has bytes, so a small frame has to be
/// written with IDs from zero now and then. That must not happen each time from then on,
/// and readers of older versions must not get chunks of the new one.
#[test]
fn small_frames_seldom_start_ids_again() {
    let _others = OTHER_WRITES.write().unwrap_or_else(|err| err.into_inner());
    #[cfg(feature = "_ffi")]
    let _blosc2 = common::Blosc2::new();
    const LEN: usize = 100;
    const UPDATES: u32 = 2000;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("frame");
    // Update number `n` changes chunk `n % 3`, so versions are never more than 2 apart.
    let mut chunks: Vec<_> = (0..3).map(|n| data(n, LEN)).collect();
    schunk_of(&chunks).write_sparse_frame_dir(&path).unwrap();
    let mut schunk = open(&path);
    let mut opened = vec![(Schunk::open_lazy_frame(&path).unwrap(), chunks.clone())];
    /// Lets the readers end also if the test fails.
    struct Done<'a>(&'a AtomicBool);
    impl Drop for Done<'_> {
        fn drop(&mut self) {
            self.0.store(true, Ordering::Relaxed);
        }
    }
    // Index files that follow each other within a tick of the clock look the same. Then
    // the error only tells that the chunk is gone.
    let is_outdated = |err: &str| err.contains("was rewritten") || err.contains("No such file");
    let is_done = &AtomicBool::new(false);
    let mut rewritten = 0;
    std::thread::scope(|scope| {
        let done = Done(is_done);
        let read = || {
            let version = |chunk: Vec<u8>| u32::from_le_bytes(chunk[..4].try_into().unwrap());
            let mut found = 0;
            while !is_done.load(Ordering::Relaxed) {
                let lazy = Schunk::open_lazy_frame(&path).unwrap();
                let versions: Vec<_> = (0..12)
                    .filter_map(|n| match lazy.decompress_chunk(n % 3) {
                        // The first bytes are the number itself.
                        Ok(chunk) => Some((n % 3, version(chunk))),
                        Err(err) => {
                            assert!(is_outdated(&err), "{err}");
                            None
                        }
                    })
                    .collect();
                for &(idx, one) in &versions {
                    assert_eq!(i64::from(one % 3), idx);
                    let is_near = |&(_, other): &(i64, u32)| one.abs_diff(other) <= 2;
                    assert!(versions.iter().all(is_near), "{versions:?}");
                }
                found += versions.len();
            }
            found
        };
        let readers: Vec<_> = (0..2).map(|_| scope.spawn(read)).collect();
        let directory = |path: &Path| std::fs::File::open(path).ok().map(|_| inode(path));
        for n in 3..UPDATES + 3 {
            let idx = n as usize % 3;
            chunks[idx] = data(n, LEN);
            // An open directory keeps its inode from being used again.
            #[cfg(unix)]
            let _old = std::fs::File::open(&path).unwrap();
            let before = directory(&path);
            schunk.update_chunk(idx as i64, &chunks[idx]).unwrap();
            let is_new = directory(&path) != before;
            rewritten += usize::from(is_new);
            for (lazy, chunks) in &opened {
                for (idx, chunk) in chunks.iter().enumerate() {
                    match lazy.decompress_chunk(idx as i64) {
                        Ok(found) => assert!(found == *chunk, "wrong data of chunk {idx}"),
                        Err(err) => assert!(is_outdated(&err), "{err}"),
                    }
                }
            }
            if is_new || n % 100 == 0 {
                check(&path, &chunks);
            }
            opened.truncate(1 + (n % 4) as usize);
            opened.push((Schunk::open_lazy_frame(&path).unwrap(), chunks.clone()));
        }
        drop(done);
        for reader in readers {
            assert!(reader.join().unwrap() > 0);
        }
    });
    if cfg!(unix) {
        // An ID must be smaller than the size of the three chunks by 32.
        let ids = schunk.cbytes as usize - 32;
        assert_eq!(rewritten, UPDATES as usize / (ids - 2));
        assert!((1..10).contains(&rewritten), "{rewritten}");
    }
}

#[test]
fn chunk_ids_are_not_used_again() {
    let _others = OTHER_WRITES.write().unwrap_or_else(|err| err.into_inner());
    #[cfg(feature = "_ffi")]
    let _blosc2 = common::Blosc2::new();
    let dir = tempfile::tempdir().unwrap();
    for (idx, reopen) in [false, true].into_iter().enumerate() {
        let path = dir.path().join(format!("frame{idx}"));
        let mut chunks = create(&path, 5);
        let mut schunk = open(&path);
        let mut opened: Vec<(LazySchunk, Vec<Vec<u8>>)> = Vec::new();
        for step in 0..60 {
            opened.push((Schunk::open_lazy_frame(&path).unwrap(), chunks.clone()));
            match step % 6 {
                0 | 3 => {
                    chunks.pop();
                    schunk.delete_chunk(chunks.len() as i64).unwrap();
                }
                4 => {
                    chunks[1] = vec![0; CHUNK];
                    schunk.update_chunk(1, &chunks[1]).unwrap();
                }
                5 => {
                    chunks[1] = data(500 + step, CHUNK);
                    schunk.update_chunk(1, &chunks[1]).unwrap();
                }
                _ => {
                    // As large as the one that was deleted before.
                    chunks.push(data(100 + step, CHUNK));
                    schunk.append_buffer(chunks.last().unwrap()).unwrap();
                }
            }
            if reopen {
                schunk = open(&path);
            }
            check(&path, &chunks);
            let kept: Vec<_> = opened.iter().map(|(l, c)| check_old(l, c)).collect();
            assert!(*kept.last().unwrap() >= 3, "{kept:?}");
        }
    }
}

/// C refuses sparse frames with IDs above the compressed size, less a chunk header.
#[test]
fn small_frames_changed_often_stay_readable_by_c() {
    let _others = OTHER_WRITES.read().unwrap_or_else(|err| err.into_inner());
    #[cfg(feature = "_ffi")]
    let _blosc2 = common::Blosc2::new();
    let dir = tempfile::tempdir().unwrap();
    for (idx, reopen) in [false, true].into_iter().enumerate() {
        let path = dir.path().join(format!("frame{idx}"));
        let mut chunks: Vec<_> = (0..60).map(|idx| data(idx, 8)).collect();
        schunk_of(&chunks).write_sparse_frame_dir(&path).unwrap();
        let mut schunk = open(&path);
        for step in 0..200 {
            match step {
                // The last chunk that is left has the largest ID.
                0..59 => {
                    chunks.remove(0);
                    schunk.delete_chunk(0).unwrap();
                }
                59..160 => {
                    chunks[0] = data(100 + step, 8);
                    schunk.update_chunk(0, &chunks[0]).unwrap();
                }
                _ => {
                    chunks.push(data(100 + step, 8));
                    schunk.append_buffer(chunks.last().unwrap()).unwrap();
                }
            }
            if reopen {
                schunk = open(&path);
            }
            check(&path, &chunks);
            let max_id = schunk_ids(&path).max().unwrap();
            assert!(max_id + 32 <= schunk.cbytes as u64, "step {step}");
        }
    }
}

struct Rng(u64);

impl Rng {
    fn below(&mut self, limit: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 >> 8) as usize % limit
    }
}

#[test]
fn random_changes_agree_in_memory_on_disk_and_with_c() {
    let _others = OTHER_WRITES.read().unwrap_or_else(|err| err.into_inner());
    #[cfg(feature = "_ffi")]
    let _blosc2 = common::Blosc2::new();
    let dir = tempfile::tempdir().unwrap();
    let (mut in_place, mut rewritten) = (0, 0);
    for seed in 1..=40u64 {
        let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
        let path = dir.path().join(format!("frame{seed}"));
        let mut chunks = create(&path, 1 + rng.below(8) as u32);
        let mut memory = schunk_of(&chunks);
        let mut handles = vec![open(&path)];
        let mut opened: Vec<(LazySchunk, Vec<Vec<u8>>)> = Vec::new();
        for step in 0..30 {
            if rng.below(4) == 0 {
                handles[0] = open(&path);
            }
            if rng.below(6) == 0 {
                // Another handle goes on, while the old one is still there.
                handles.insert(0, open(&path));
                handles.truncate(2);
            }
            if rng.below(3) == 0 {
                opened.push((Schunk::open_lazy_frame(&path).unwrap(), chunks.clone()));
            }
            let len = [CHUNK, CHUNK, CHUNK, CHUNK, 100, 700][rng.below(6)];
            let new = match rng.below(4) {
                0 => vec![0; len],
                _ => data(seed as u32 * 100 + step, len),
            };
            let count = chunks.len();
            let idx = rng.below(count.max(1));
            let op = rng.below(9);
            let start = rng.below(chunks.concat().len() + 1);
            let slice = &new[..new.len().min(chunks.concat().len() - start)];
            let mut order: Vec<i64> = (0..count as i64).collect();
            for pos in (1..count).rev() {
                order.swap(pos, rng.below(pos + 1));
            }
            let edited = schunk_of(std::slice::from_ref(&new)).chunk(0).unwrap();
            let before = std::fs::File::open(&path);
            let directory = inode(&path);
            for schunk in [&mut memory, &mut handles[0]] {
                match op {
                    0 | 1 if count > 0 => schunk.update_chunk(idx as i64, &new).map(|_| ()),
                    2 => schunk.insert_buffer(idx as i64, &new).map(|_| ()),
                    3 if count > 0 => schunk.delete_chunk(idx as i64).map(|_| ()),
                    4 if count > 0 => schunk.reorder_chunks(&order),
                    5 => schunk.set_slice(start, slice),
                    6 => schunk.append_buffers(&[&new, &new]).map(|_| ()),
                    7 if count > 0 => schunk
                        .replace_compressed_chunk(idx as i64, &edited)
                        .map(|_| ()),
                    8 => {
                        let _ = schunk.try_remove_vlmetalayer("vl").unwrap();
                        schunk.add_vlmetalayer("vl", &new)
                    }
                    _ => schunk.append_buffer(&new).map(|_| ()),
                }
                .unwrap_or_else(|err| panic!("seed {seed} step {step} op {op}: {err}"));
            }
            match directory == inode(&path) {
                true => in_place += 1,
                false => rewritten += 1,
            }
            drop(before);
            chunks = chunks_of(&memory);
            assert!(chunks_of(&handles[0]) == chunks, "seed {seed} step {step}");
            assert_eq!(handles[0].nbytes, memory.nbytes, "seed {seed} step {step}");
            check(&path, &chunks);
            for (lazy, old) in &opened {
                check_old(lazy, old);
            }
        }
    }
    if cfg!(unix) {
        assert!(in_place > 10 * rewritten, "{in_place} {rewritten}");
    }
}

fn inode(path: &Path) -> u64 {
    #[cfg(unix)]
    return std::os::unix::fs::MetadataExt::ino(&std::fs::metadata(path).unwrap());
    #[cfg(not(unix))]
    {
        let _ = path;
        0
    }
}

#[test]
fn arrays_and_views_only_write_what_changed() {
    let _others = OTHER_WRITES.write().unwrap_or_else(|err| err.into_inner());
    #[cfg(feature = "_ffi")]
    let _blosc2 = common::Blosc2::new();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("array");
    let meta = B2ndMeta::new(vec![20, 20], vec![4, 4], vec![2, 2], "|u1", 0).unwrap();
    let cparams = CParams {
        typesize: 1,
        ..Default::default()
    };
    let all: Vec<u8> = (0..400).map(|i| (i % 251 + 1) as u8).collect();
    let mut memory = B2ndArray::from_dense_buffer(meta, &all, cparams, DParams::default()).unwrap();
    memory.schunk.write_sparse_frame_dir(&path).unwrap();
    let mut array = B2ndArray::open(&path).unwrap();
    type Change = fn(&mut B2ndArray);
    let changes: [(&str, usize, Change); 7] = [
        ("slice", 2, |array| {
            array.set_slice(&[5, 5], &[6, 7], &[91, 92]).unwrap()
        }),
        ("grow", 1, |array| array.resize(vec![20, 24]).unwrap()),
        ("shrink", 2, |array| array.resize(vec![20, 16]).unwrap()),
        ("insert", 1, |array| {
            array
                .resize_with_start(vec![24, 16], Some(&[8, 0]))
                .unwrap()
        }),
        ("delete", 2, |array| {
            array
                .resize_with_start(vec![16, 16], Some(&[4, 0]))
                .unwrap()
        }),
        ("inside", 1 + 4, |array| array.resize(vec![14, 16]).unwrap()),
        ("view", 2, |array| {
            let mut view = array.expand_dims_view(&[true, false, false]).unwrap();
            let before = view.get_slice(&[0, 1, 1], &[1, 2, 2]).unwrap();
            view.set_slice(&[0, 1, 1], &[1, 2, 2], &[before[0] ^ 1])
                .unwrap();
        }),
    ];
    for (name, count, change) in changes {
        change(&mut memory);
        let found = written(&path, || change(&mut array));
        assert!(found <= count, "{name}: {found} files");
        let expected = memory.to_dense_buffer().unwrap();
        assert!(array.to_dense_buffer().unwrap() == expected, "{name}");
        let reopened = B2ndArray::open(&path).unwrap();
        assert_eq!(reopened.shape(), memory.shape());
        assert!(reopened.to_dense_buffer().unwrap() == expected, "{name}");
        check(&path, &chunks_of(&memory.schunk));
    }
}

#[test]
fn files_in_the_way_do_no_harm() {
    let _others = OTHER_WRITES.read().unwrap_or_else(|err| err.into_inner());
    #[cfg(feature = "_ffi")]
    let _blosc2 = common::Blosc2::new();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("frame");
    let mut chunks = create(&path, 6);
    let mut schunk = open(&path);
    let foreign = path.join("notes.txt");
    std::fs::write(&foreign, "notes").unwrap();
    for step in 0..12u32 {
        let idx = step as usize % chunks.len();
        let next = schunk_ids(&path).max().unwrap() + 1;
        let file = |id: u64| path.join(format!("{id:08X}.chunk"));
        match step % 3 {
            // Left there by a crash, for example.
            0 => std::fs::write(file(next), "something else").unwrap(),
            1 => {
                // Nobody can tell what that is, so it is not replaced.
                std::fs::create_dir(file(next)).unwrap();
                let before = files(&path);
                let new = data(200 + step, CHUNK);
                match schunk.append_buffer(&new) {
                    // All chunks got new IDs, and there is no other one in its place.
                    Ok(_) => chunks.push(new),
                    Err(_) => assert_eq!(files(&path), before),
                }
                assert!(file(next).is_dir());
                assert!(chunks_of(&schunk) == chunks);
                chunks[idx] = data(200 + step, CHUNK);
                schunk.update_chunk(idx as i64, &chunks[idx]).unwrap();
                assert!(chunks_of(&open(&path)) == chunks);
                std::fs::remove_dir(file(next)).unwrap();
            }
            // As if this chunk could not be removed when it was replaced.
            _ => {
                let old = schunk_ids(&path).nth(idx).unwrap();
                let content = std::fs::read(file(old)).unwrap();
                chunks[idx] = data(200 + step, CHUNK);
                schunk.update_chunk(idx as i64, &chunks[idx]).unwrap();
                std::fs::write(file(old), content).unwrap();
            }
        }
        if step % 2 == 0 {
            schunk = open(&path);
        }
        for _ in 0..2 {
            chunks[idx] = data(100 + step, CHUNK);
            schunk.update_chunk(idx as i64, &chunks[idx]).unwrap();
            assert!(chunks_of(&open(&path)) == chunks, "step {step}");
            chunks.push(data(300 + step, CHUNK));
            schunk.append_buffer(chunks.last().unwrap()).unwrap();
            assert!(chunks_of(&open(&path)) == chunks, "step {step}");
        }
        #[cfg(feature = "_ffi")]
        check_with_c(&path, &chunks);
    }
    assert_eq!(std::fs::read(&foreign).unwrap(), b"notes");
}

fn schunk_ids(path: &Path) -> impl Iterator<Item = u64> {
    let lazy = Schunk::open_lazy_frame(path).unwrap();
    let ids: Vec<_> = lazy.chunk_refs().iter().map(|chunk| chunk.offset).collect();
    ids.into_iter()
}

#[cfg(unix)]
#[test]
fn unwritable_frames_are_left_alone() {
    let _others = OTHER_WRITES.read().unwrap_or_else(|err| err.into_inner());
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("parent/frame");
    let parent = path.parent().unwrap();
    std::fs::create_dir(parent).unwrap();
    let mut chunks = create(&path, 6);
    let mut schunk = open(&path);
    let set_mode = |path: &Path, mode| {
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap()
    };
    set_mode(&path, 0o500);
    if std::fs::write(path.join("probe"), "").is_ok() {
        // Permissions do not matter for root.
        return;
    }
    let index = path.join("chunks.b2frame");
    let before = files(&path);
    let mut is_refused = || {
        const REFUSED: &str = "No permission to change the frame";
        assert_eq!(schunk.update_chunk(3, &data(101, CHUNK)), Err(REFUSED));
        assert_eq!(schunk.delete_chunk(3), Err(REFUSED));
        assert_eq!(schunk.reorder_chunks(&[1, 0, 2, 3, 4, 5]), Err(REFUSED));
        assert_eq!(files(&path), before);
        assert!(chunks_of(&schunk) == chunks);
    };
    is_refused();
    set_mode(parent, 0o500);
    is_refused();
    set_mode(parent, 0o700);
    set_mode(&path, 0o700);
    set_mode(&index, 0o400);
    is_refused();
    set_mode(&index, 0o600);
    chunks[3] = data(102, CHUNK);
    schunk.update_chunk(3, &chunks[3]).unwrap();
    assert!(chunks_of(&open(&path)) == chunks);
}

/// Every chunk has a version, and the same data everywhere.
#[test]
fn frames_can_be_read_while_threads_change_them() {
    let _others = OTHER_WRITES.read().unwrap_or_else(|err| err.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let path = &dir.path().join("frame");
    create(path, 30);
    let is_whole = |chunk: &[u8]| {
        let version = std::array::from_fn(|i| chunk[i]);
        chunk == data(u32::from_le_bytes(version), CHUNK)
    };
    let stop = &AtomicBool::new(false);
    let is_done = || stop.load(Ordering::Relaxed);
    let saved = std::thread::scope(|scope| {
        let readers: Vec<_> = (0..2)
            .map(|_| {
                scope.spawn(|| {
                    let (mut eager, mut lazy, mut outdated) = (0, 0, 0);
                    while !is_done() || eager == 0 {
                        assert!(chunks_of(&open(path)).iter().all(|chunk| is_whole(chunk)));
                        eager += 1;
                        let schunk = Schunk::open_lazy_frame(path).unwrap();
                        for idx in 0..schunk.nchunks() {
                            match schunk.decompress_chunk(idx) {
                                Ok(chunk) => {
                                    assert!(is_whole(&chunk));
                                    lazy += 1;
                                }
                                Err(err) => {
                                    assert!(err.contains("was rewritten"), "{err}");
                                    outdated += 1;
                                }
                            }
                        }
                    }
                    (eager, lazy, outdated)
                })
            })
            .collect();
        let writers: Vec<_> = (0..2u64)
            .map(|writer| {
                scope.spawn(move || {
                    let mut rng = Rng(writer + 77);
                    let mut schunk = open(path);
                    let start = std::time::Instant::now();
                    let mut version = 1000 * (writer as u32 + 1);
                    while start.elapsed() < std::time::Duration::from_millis(600) {
                        // Several in a row, so that some are in place.
                        for _ in 0..10 {
                            version += 1;
                            let new = data(version, CHUNK);
                            let count = schunk.nchunks() as usize;
                            let idx = rng.below(count) as i64;
                            let result = match rng.below(4) {
                                0 | 1 => schunk.update_chunk(idx, &new),
                                2 if count > 20 => schunk.delete_chunk(idx),
                                _ => schunk.insert_buffer(idx, &new),
                            };
                            if let Err(err) = result {
                                // The other writer has deleted chunks since.
                                assert_eq!(err, "Chunk index out of range");
                                assert!(idx >= schunk.nchunks());
                            }
                        }
                        std::thread::sleep(std::time::Duration::from_millis(5));
                    }
                    chunks_of(&schunk)
                })
            })
            .collect();
        // Without the panics, or the readers would go on for ever.
        let saved: Vec<_> = writers.into_iter().map(|w| w.join()).collect();
        stop.store(true, Ordering::Relaxed);
        let saved: Vec<_> = saved.into_iter().map(|saved| saved.unwrap()).collect();
        for reader in readers {
            let (eager, lazy, _) = reader.join().unwrap();
            assert!(eager > 0 && lazy > 0);
        }
        saved
    });
    // Changes go on from those of the other one, so the last writer knows all of them.
    assert!(saved.contains(&chunks_of(&open(path))));
}

const SHARED_FRAME: &str = "BLOSC2_TEST_SHARED_FRAME";

/// Runs in several processes at the same time, which do not know the locks of each other.
#[test]
fn child_changes_a_shared_frame() {
    let _others = OTHER_WRITES.read().unwrap_or_else(|err| err.into_inner());
    let Some(path) = std::env::var_os(SHARED_FRAME) else {
        return;
    };
    let path = Path::new(&path);
    let mut rng = Rng(u64::from(std::process::id()) * 7919 + 1);
    let start = std::time::Instant::now();
    let mut done = 0;
    while start.elapsed() < std::time::Duration::from_millis(1500) || done == 0 {
        // The directory is missing for a moment when another process replaces it.
        let Ok(mut schunk) = Schunk::open(path.to_str().unwrap()) else {
            continue;
        };
        for _ in 0..3 {
            let count = schunk.nchunks() as usize;
            let idx = rng.below(count) as i64;
            let new = data(rng.below(1 << 30) as u32, CHUNK);
            let changed = match rng.below(4) {
                0 if count > 10 => schunk.delete_chunk(idx).is_ok(),
                1 => schunk.insert_buffer(idx, &new).is_ok(),
                2 => {
                    let order: Vec<_> = (0..count as i64).rev().collect();
                    schunk.reorder_chunks(&order).is_ok()
                }
                _ => schunk.update_chunk(idx, &new).is_ok(),
            };
            done += usize::from(changed);
        }
    }
}

/// None of them removes a chunk file that the index of another one needs.
#[cfg(unix)]
#[test]
fn processes_that_change_the_same_frame_leave_a_complete_one() {
    let _others = OTHER_WRITES.read().unwrap_or_else(|err| err.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("frame");
    for _ in 0..2 {
        create(&path, 20);
        let children: Vec<_> = (0..4)
            .map(|_| {
                std::process::Command::new(std::env::current_exe().unwrap())
                    .args(["--exact", "child_changes_a_shared_frame"])
                    .env(SHARED_FRAME, &path)
                    .stdout(std::process::Stdio::null())
                    .spawn()
                    .unwrap()
            })
            .collect();
        for mut child in children {
            assert!(child.wait().unwrap().success());
        }
        for chunk in chunks_of(&open(&path)) {
            let version = u32::from_le_bytes(chunk[..4].try_into().unwrap());
            assert!(chunk == data(version, CHUNK));
        }
    }
}

/// Stored without compression, so that every bit of the data is one of the chunk.
fn stored(chunks: &[Vec<u8>]) -> Schunk {
    let cparams = CParams {
        clevel: 0,
        typesize: 8,
        ..Default::default()
    };
    let mut schunk = Schunk::new(cparams, DParams::default());
    schunk.add_metalayer("fixed", b"0000").unwrap();
    for chunk in chunks {
        schunk.append_buffer(chunk).unwrap();
    }
    schunk
}

fn flip(bytes: &mut [u8], bits: &[usize]) {
    for bit in bits {
        bytes[bit / 8] ^= 1 << (bit % 8);
    }
}

/// Changes of two bits that a former hash of the chunks never noticed, and others.
#[test]
fn updates_of_a_few_bits_are_saved() {
    let _others = OTHER_WRITES.read().unwrap_or_else(|err| err.into_inner());
    const LEN: usize = 508;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("frame");
    let mut chunks = vec![data(1, LEN), data(2, LEN), data(3, LEN)];
    stored(&chunks).write_sparse_frame_dir(&path).unwrap();
    let mut schunk = open(&path);
    let mut rng = Rng(12345);
    let pairs = (0..LEN / 8 - 4).map(|word| vec![word * 64 + 63, (word + 4) * 64 + 28]);
    let random = (0..300).map(|step| {
        let bits = [0; 2].map(|_| rng.below(LEN * 8));
        bits[..1 + usize::from(step % 2 == 0 && bits[0] != bits[1])].to_vec()
    });
    for (step, bits) in pairs.chain(random).enumerate() {
        if step % 50 == 0 {
            schunk = open(&path);
        }
        flip(&mut chunks[step % 3], &bits);
        let new = &chunks[step % 3];
        match step % 4 {
            0 | 1 => assert!(schunk.update_chunk(step as i64 % 3, new).is_ok()),
            2 => schunk.set_slice(step % 3 * LEN, new).unwrap(),
            _ => {
                let chunk = stored(std::slice::from_ref(new)).chunk(0).unwrap();
                let count = schunk.update_compressed_chunk_c(step as i64 % 3, &chunk, true);
                assert_eq!(count, 3);
            }
        }
        assert!(chunks_of(&open(&path)) == chunks, "{step}: bits {bits:?}");
    }
}
