//! Other processes that read and change frames with locks, and what they write.
//!
//! The processes run a test of the same binary, called `child`, which does what the variables
//! say. So the C library in the other process is the one that the test is built with.
#![allow(dead_code)]

use blosc2_pure_rs::compress::{self, CParams, DParams};
use blosc2_pure_rs::schunk::frame_file::{Edit, FrameFile};
use blosc2_pure_rs::schunk::{FrameLock, LazySchunk, LockableSchunk, Schunk, StdioParams};
use std::borrow::Cow;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::Duration;

pub const NCHUNKS: usize = 8;
pub const ITEMS: usize = 1000;
pub const LOCKING: StdioParams = StdioParams { locking: true };

pub fn cparams() -> CParams {
    CParams {
        typesize: 4,
        ..Default::default()
    }
}

/// Data that say what they are: `tag`, `idx`, and then numbers that follow from them. Their
/// compressed size differs a lot.
pub fn data(tag: u32, idx: u32) -> Vec<u8> {
    let mut random = u64::from(tag) << 32 | u64::from(idx) | 1;
    let noise = (tag.wrapping_mul(7).wrapping_add(idx * 13) as usize * 97) % ITEMS;
    let mut items = vec![tag; ITEMS];
    items[1] = idx;
    for item in &mut items[2..2 + noise.min(ITEMS - 2)] {
        random = random
            .wrapping_mul(0x5851_F42D_4C95_7F2D)
            .wrapping_add(0x1405_7B7E_F767_814F);
        *item = (random >> 32) as u32;
    }
    items.iter().flat_map(|item| item.to_ne_bytes()).collect()
}

/// `tag` and `idx` of [`data`]. Everything has to be right.
pub fn tag_of(found: &[u8]) -> (u32, u32) {
    let number = |at: usize| u32::from_ne_bytes(found[at..at + 4].try_into().unwrap());
    let (tag, idx) = (number(0), number(4));
    assert!(found == data(tag, idx), "torn or wrong chunk {tag} {idx}");
    (tag, idx)
}

pub fn chunk(tag: u32, idx: u32) -> Vec<u8> {
    compress::compress_chunk(&data(tag, idx), &cparams()).unwrap()
}

/// All chunks of version 1.
pub fn create(path: &Path, is_sparse: bool) {
    let mut schunk = Schunk::new(cparams(), DParams::default());
    for idx in 0..NCHUNKS as u32 {
        schunk.append_buffer(&data(1, idx)).unwrap();
    }
    match is_sparse {
        true => schunk.write_sparse_frame_dir(path).unwrap(),
        false => schunk.to_file(path.to_str().unwrap()).unwrap(),
    }
}

/// Start `role` in another process.
pub fn spawn(role: &str, path: &Path, number: u32, locking: bool) -> Child {
    Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "child", "--nocapture"])
        .env("LOCK_TEST_ROLE", role)
        .env("LOCK_TEST_PATH", path)
        .env("LOCK_TEST_NUMBER", number.to_string())
        .env("BLOSC_LOCKING", if locking { "1" } else { "0" })
        .stdout(Stdio::null())
        .spawn()
        .unwrap()
}

/// Role, path and number, if this is a process from [`spawn`].
pub fn role() -> Option<(String, PathBuf, u32)> {
    let role = std::env::var("LOCK_TEST_ROLE").ok()?;
    let path = std::env::var_os("LOCK_TEST_PATH").unwrap().into();
    let number = std::env::var("LOCK_TEST_NUMBER").unwrap().parse().unwrap();
    Some((role, path, number))
}

pub fn finish(children: Vec<(&str, Child)>) {
    let results: Vec<_> = children
        .into_iter()
        .map(|(role, mut child)| (role, child.wait().unwrap()))
        .collect();
    for (role, status) in results {
        assert!(status.success(), "{role}: {status}");
    }
}

/// The file that says that writers are done.
pub fn stop_file(path: &Path) -> PathBuf {
    path.with_extension("stop")
}

/// Do `read` until the writers are done, and once more after that. Never wait without a limit.
pub fn until_stopped(path: &Path, mut read: impl FnMut(u32)) {
    let start = std::time::Instant::now();
    for round in 0.. {
        let is_last = stop_file(path).exists();
        read(round);
        assert!(
            start.elapsed() < Duration::from_secs(120),
            "the writers never end"
        );
        if is_last {
            return;
        }
    }
}

fn is_sparse(path: &Path) -> bool {
    path.is_dir()
}

/// Write version `tag` of all chunks, in steps, but as one change for all who lock.
pub fn rewrite(path: &Path, frame: &mut Option<FrameFile>, tag: u32) {
    if is_sparse(path) || tag & 1 == 0 {
        let mut schunk = Schunk::open_with(path, 0, LOCKING).unwrap();
        let _guard = schunk.frame_lock().unwrap().exclusive().unwrap();
        schunk.refresh().unwrap();
        for idx in 0..NCHUNKS {
            schunk
                .update_buffer(idx as i64, &data(tag, idx as u32))
                .unwrap();
        }
        return;
    }
    let frame = frame.get_or_insert_with(|| FrameFile::open(path, 0, true).unwrap());
    let _guard = frame.lock(true).unwrap();
    frame.refresh().unwrap();
    for half in [0..NCHUNKS / 2, NCHUNKS / 2..NCHUNKS] {
        let replaced = half.map(|idx| (idx, Cow::Owned(chunk(tag, idx as u32))));
        let edit = Edit {
            replaced: replaced.collect(),
            ..Edit::default()
        };
        frame.commit(&edit).unwrap();
    }
}

pub fn append(path: &Path, frame: &mut Option<FrameFile>, tag: u32, at_start: bool) {
    if is_sparse(path) || tag & 1 == 0 {
        let mut schunk = Schunk::open_with(path, 0, LOCKING).unwrap();
        let _guard = schunk.frame_lock().unwrap().exclusive().unwrap();
        schunk.refresh().unwrap();
        let nchunk = if at_start { 0 } else { schunk.nchunks() };
        schunk.insert_buffer(nchunk, &data(tag, 0)).unwrap();
        return;
    }
    let frame = frame.get_or_insert_with(|| FrameFile::open(path, 0, true).unwrap());
    let _guard = frame.lock(true).unwrap();
    frame.refresh().unwrap();
    let at = if at_start { 0 } else { frame.nchunks() };
    let edit = Edit {
        inserted: vec![(at, Cow::Owned(chunk(tag, 0)))],
        ..Edit::default()
    };
    frame.commit(&edit).unwrap();
}

/// The version that all chunks in `found` have.
pub fn version_of(found: &[u8]) -> u32 {
    let tags: Vec<_> = found.chunks(4 * ITEMS).map(tag_of).collect();
    for (idx, &(tag, stored)) in tags.iter().enumerate() {
        assert_eq!(stored, idx as u32);
        assert_eq!(tag, tags[0].0, "a mix of versions: {tags:?}");
    }
    tags[0].0
}

/// Read with a handle that stays open, and with new ones.
pub fn read_versions(path: &Path) {
    let schunk = LazySchunk::open_with(path, 0, LOCKING).unwrap();
    let mut last = 0;
    until_stopped(path, |round| {
        let all = schunk.get_slice(0, NCHUNKS * 4 * ITEMS).unwrap();
        let version = version_of(&all);
        assert!(version >= last);
        last = version;
        let idx = i64::from(round) % NCHUNKS as i64;
        let (tag, _) = tag_of(&schunk.decompress_chunk(idx).unwrap());
        assert!(tag >= last);
        assert!(!schunk.lazy_chunk(idx).unwrap().is_empty());
        let new = LazySchunk::open_with(path, 0, LOCKING).unwrap();
        assert!(version_of(&new.decompress_all().unwrap()) >= last);
    });
}

/// The same with the reading half of [`FrameFile`].
pub fn read_frame_file(path: &Path) {
    let mut frame = FrameFile::open(path, 0, false).unwrap();
    let mut last = 0;
    until_stopped(path, |_| {
        let _guard = frame.lock(false).unwrap();
        frame.refresh().unwrap();
        let mut all = Vec::new();
        for idx in 0..NCHUNKS {
            all.extend(compress::decompress_chunk(&frame.read_chunk(idx).unwrap()).unwrap());
        }
        let version = version_of(&all);
        assert!(version >= last);
        last = version;
    });
}

/// What the Rust side does in another process.
pub fn run(role: &str, path: &Path, number: u32) {
    let mut frame = None;
    match role {
        // Two writers make different versions, so readers only see growing ones with one.
        "rust writer" => {
            for tag in 2..number {
                rewrite(path, &mut frame, tag);
            }
        }
        "rust reader" => read_versions(path),
        "rust frame reader" => read_frame_file(path),
        "rust appender" | "rust inserter" => {
            for step in 0..100 {
                let tag = number * 1000 + step;
                append(path, &mut frame, tag, role == "rust inserter");
            }
        }
        "rust opener" => {
            until_stopped(path, |_| {
                let schunk = LazySchunk::open_with(path, 0, LOCKING).unwrap();
                assert!(schunk.nchunks() >= NCHUNKS as i64);
            });
        }
        "rust holder" => {
            let mut tag = 1;
            loop {
                tag += 1;
                rewrite(path, &mut frame, tag);
            }
        }
        role => panic!("no role {role}"),
    }
}

/// All tags, after looking at each chunk.
pub fn tags(path: &Path) -> Vec<u32> {
    let schunk = Schunk::open(path.to_str().unwrap()).unwrap();
    (0..schunk.nchunks())
        .map(|idx| tag_of(&schunk.decompress_chunk(idx).unwrap()).0)
        .collect()
}

/// Several writers that add chunks: none may be lost, and those of each writer are in order.
pub fn check_added(path: &Path, writers: &[u32], at_start: bool) {
    let mut tags = tags(path);
    assert_eq!(tags.len(), NCHUNKS + 100 * writers.len());
    if at_start {
        tags.reverse();
    }
    for writer in writers {
        let found: Vec<u32> = tags
            .iter()
            .copied()
            .filter(|t| t / 1000 == *writer)
            .collect();
        let expected: Vec<u32> = (0..100).map(|step| writer * 1000 + step).collect();
        assert_eq!(found, expected);
    }
}

/// Wait until somebody has had the exclusive lock `count` times. This looks at the number in
/// the lock file and takes no lock, as `flock` is not fair: a process that takes it again at
/// once can keep others waiting for long.
pub fn wait_for_changes(path: &Path, count: u64) {
    let sidecar = match is_sparse(path) {
        true => path.join(".b2lock"),
        false => PathBuf::from(format!("{}.b2lock", path.display())),
    };
    let start = std::time::Instant::now();
    loop {
        let content = std::fs::read(&sidecar).unwrap_or_default();
        let number = content
            .get(8..16)
            .map_or(0, |number| u64::from_ne_bytes(number.try_into().unwrap()));
        if number >= count {
            return;
        }
        assert!(start.elapsed() < Duration::from_secs(60), "no changes");
        std::thread::sleep(Duration::from_millis(1));
    }
}

/// Whether `path` can be locked soon. A thread that waits for ever is left behind.
pub fn can_be_locked(path: &Path) -> bool {
    let (send, receive) = std::sync::mpsc::channel();
    let lock = FrameLock::new(path, is_sparse(path)).unwrap();
    std::thread::spawn(move || {
        let guard = lock.exclusive().unwrap();
        let _ = send.send(());
        drop(guard);
    });
    receive.recv_timeout(Duration::from_secs(20)).is_ok()
}
