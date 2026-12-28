//! Frame files under random edits by several processes, and cases that a review found.

mod frame_file_util;

use blosc2_pure_rs::compress::{self, CParams, DParams};
use blosc2_pure_rs::schunk::frame_file::{
    trailer_with, DiskFile, Edit, FileKey, FrameError, FrameFile, Replaced, Storage,
};
use blosc2_pure_rs::schunk::{LazySchunk, Metalayer, Schunk, StdioParams};
use frame_file_util::random::{run, Mem, R};
use frame_file_util::Memory;
use std::borrow::Cow;
use std::io;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{mpsc, Mutex};
use std::time::Duration;

/// Other seeds with `BLOSC2_TEST_SEED`, and more with `BLOSC2_TEST_SEEDS`.
#[test]
fn random_edits_by_several_processes() {
    let number = |name: &str, default: u64| {
        let value = std::env::var(name).ok();
        value.map_or(default, |value| value.parse().unwrap())
    };
    let first = number("BLOSC2_TEST_SEED", 0);
    let end = first + number("BLOSC2_TEST_SEEDS", 100);
    let next = AtomicU64::new(first);
    let counts = Mutex::new([0; 6]);
    std::thread::scope(|scope| {
        for _ in 0..4 {
            scope.spawn(|| loop {
                let seed = next.fetch_add(1, Ordering::Relaxed);
                if seed >= end {
                    break;
                }
                let found = std::panic::catch_unwind(|| run(seed, 100));
                let found = found.unwrap_or_else(|_| panic!("seed {seed}")).unwrap();
                let mut counts = counts.lock().unwrap();
                counts
                    .iter_mut()
                    .zip(found)
                    .for_each(|(sum, count)| *sum += count);
            });
        }
    });
    let counts = counts.into_inner().unwrap();
    println!("edits, changed, failed, unknown, no room, kills: {counts:?}");
    assert!(counts[0] > 1000 && counts[5] > 1000);
}

fn cparams() -> CParams {
    CParams {
        typesize: 1,
        ..Default::default()
    }
}

/// `len` bytes that cannot be compressed, and a chunk of them.
fn raw(len: usize, seed: u64) -> (Vec<u8>, Vec<u8>) {
    let mut random = R(seed * 7919 + 3);
    for _ in 0..5 {
        random.n();
    }
    let mut data: Vec<u8> = (0..len.min(1 << 16)).map(|_| random.n() as u8).collect();
    // Chunks are stored as they are, so repeating it is fine.
    while data.len() < len {
        data.extend_from_within(..data.len().min(len - data.len()));
    }
    let cparams = CParams {
        clevel: 0,
        ..cparams()
    };
    let chunk = compress::compress_chunk(&data, &cparams).unwrap();
    (data, chunk)
}

/// 4000 bytes, of which `len` cannot be compressed.
fn part(len: usize, seed: u64) -> (Vec<u8>, Vec<u8>) {
    let mut data = raw(len, seed).0;
    data.resize(4000, 0);
    let cparams = CParams {
        clevel: 5,
        blocksize: 4000,
        compcode: 5,
        ..cparams()
    };
    let chunk = compress::compress_chunk(&data, &cparams).unwrap();
    (data, chunk)
}

fn replace(idx: usize, chunk: Vec<u8>) -> Edit<'static> {
    replace_all([(idx, chunk)])
}

fn replace_all(chunks: impl IntoIterator<Item = (usize, Vec<u8>)>) -> Edit<'static> {
    let chunks = chunks.into_iter();
    Edit {
        replaced: chunks
            .map(|(idx, chunk)| (idx, Cow::Owned(chunk)))
            .collect(),
        ..Edit::default()
    }
}

fn delete(deleted: Vec<usize>) -> Edit<'static> {
    Edit {
        deleted,
        ..Edit::default()
    }
}

fn append(idx: usize, chunk: Vec<u8>) -> Edit<'static> {
    Edit {
        inserted: vec![(idx, Cow::Owned(chunk))],
        ..Edit::default()
    }
}

fn frame_of(chunks: impl IntoIterator<Item = Vec<u8>>) -> Vec<u8> {
    let mut schunk = Schunk::new(cparams(), DParams::default());
    for chunk in chunks {
        schunk.append_chunk(&chunk).unwrap();
    }
    schunk.to_contiguous_frame().unwrap()
}

fn data_of<S: Storage>(frame: &FrameFile<S>, idx: usize) -> Vec<u8> {
    compress::decompress_chunk(&frame.read_chunk(idx).unwrap()).unwrap()
}

/// Another process edits until header, offsets and frame length are as before, but a chunk
/// is longer. This handle must not go on with what it knows. Returns whether that came up.
fn repeat_a_version(len: usize, warm: usize, behind: usize, max: usize) -> bool {
    let mut want: Vec<_> = (0..16).map(|idx| part(3900 + idx as usize, idx)).collect();
    let store = Mem::new(frame_of(want.iter().map(|(_, chunk)| chunk.clone())));
    let mut ours = FrameFile::with_storage(store.fresh(), 0).unwrap();
    ours.commit(&delete(vec![2, 5, 13, 14, 15])).unwrap();
    for idx in [15, 14, 13, 5, 2] {
        want.remove(idx);
    }
    for round in 0..warm {
        want[1] = part(len, 70 + round as u64);
        ours.commit(&replace(1, want[1].1.clone())).unwrap();
    }
    if behind > 0 {
        ours.compact(u64::MAX).unwrap();
    }
    drop(ours);
    let mut file = store.now();
    file.extend(vec![0xab; behind]);
    let store = Mem::new(file);
    let open = || {
        let mut frame = FrameFile::with_storage(store.fresh(), 0).unwrap();
        if behind > 0 {
            frame.options.rewrite_limit = 0;
        }
        frame
    };
    let mut ours = open();
    for round in 0..10 {
        want[1] = part(len, 7700 + round);
        if ours.commit(&replace(1, want[1].1.clone())).is_err() {
            return false;
        }
    }
    let mut other = open();
    let known = (ours.header().to_vec(), ours.offsets().to_vec());
    for round in 1..=max {
        want[1] = part(len + 1 + round % 30, 1000 + round as u64);
        if other.commit(&replace(1, want[1].1.clone())).is_err() {
            return false;
        }
        if (other.header(), other.offsets()) != (&known.0[..], &known.1[..]) {
            continue;
        }
        let small = part(60, 5);
        let result = ours.commit(&replace(0, small.1.clone()));
        assert!(matches!(result, Err(FrameError::Changed)), "{result:?}");
        assert!(ours.refresh().unwrap());
        if ours.commit(&replace(0, small.1.clone())).is_ok() {
            want[0] = small;
        }
        let frame = open();
        for (idx, (data, _)) in want.iter().enumerate() {
            assert!(data_of(&frame, idx) == *data, "chunk {idx}");
        }
        return true;
    }
    false
}

#[test]
fn a_repeated_version_is_not_taken_for_the_known_one() {
    assert!(repeat_a_version(3700, 1, 0, 2000));
    // The same place comes back after a few edits if other data follow.
    let lens = (3700..3890).step_by(10);
    let tries = lens.flat_map(|len| (0..100).map(move |warm| (len, warm)));
    let found = tries.filter(|&(len, warm)| repeat_a_version(len, warm, 500, 6));
    assert!(found.take(3).count() > 0);
}

const OTHER_PROCESS: &str = "BLOSC2_TEST_OTHER_PROCESS";

#[test]
fn a_repeated_version_of_another_process() {
    let edit = |round: usize| part(3700 + 1 + round % 90, 1000 + round as u64);
    if let Ok(path) = std::env::var(OTHER_PROCESS) {
        let mut frame = FrameFile::open(&path, 0, true).unwrap();
        let known = (frame.header().to_vec(), frame.offsets().to_vec());
        for round in 1..=5000 {
            frame.commit(&replace(1, edit(round).1)).unwrap();
            if (frame.header(), frame.offsets()) == (&known.0[..], &known.1[..]) {
                std::fs::write(path + ".round", round.to_string()).unwrap();
                return;
            }
        }
        panic!("it did not come again");
    }
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("frame.b2frame");
    std::fs::write(
        &path,
        frame_of((0..16).map(|idx| part(3900 + idx as usize, idx).1)),
    )
    .unwrap();
    let mut frame = FrameFile::open(&path, 0, true).unwrap();
    frame.commit(&delete(vec![2, 5, 13, 14, 15])).unwrap();
    for round in 0..11 {
        frame
            .commit(&replace(1, part(3700, 7700 + round).1))
            .unwrap();
    }
    let mut lazy = LazySchunk::open_with(&path, 0, StdioParams::default()).unwrap();
    let known = (frame.header().to_vec(), frame.offsets().to_vec());
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["a_repeated_version_of_another_process", "--exact"])
        .env(OTHER_PROCESS, &path)
        .stdout(std::process::Stdio::null())
        .status();
    assert!(status.unwrap().success());
    let round = std::fs::read_to_string(path.with_extension("b2frame.round")).unwrap();
    let round = round.parse().unwrap();
    // Readers would take the wrong chunk otherwise.
    assert!(lazy.refresh().unwrap());
    let held = frame.snapshot();
    assert!(!held.is_intact());
    let result = held.read_chunk(1);
    assert!(matches!(result, Err(FrameError::Changed)), "{result:?}");
    let now = FrameFile::open(&path, 0, false).unwrap();
    assert!((now.header(), now.offsets()) == (&known.0[..], &known.1[..]));
    let small = part(60, 5);
    let result = frame.commit(&replace(0, small.1.clone()));
    assert!(matches!(result, Err(FrameError::Changed)));
    assert!(frame.refresh().unwrap());
    frame.commit(&replace(0, small.1)).unwrap();
    let frame = FrameFile::open(&path, 0, false).unwrap();
    assert!(data_of(&frame, 0) == small.0);
    assert!(data_of(&frame, 1) == edit(round).0);
}

/// Somebody else writes a longer chunk into the same place of a frame without a stamp, as
/// C can do.
#[test]
fn nothing_is_kept_about_frames_without_a_stamp() {
    let mut file = frame_of((0..4).map(|idx| part(3000, idx).1));
    let store = Memory::new(file.clone());
    let mut frame = FrameFile::with_storage(store.clone(), 0).unwrap();
    // An edit that fails, but makes the handle look at chunks.
    store.faults.lock().unwrap().fail_in = Some(0);
    store.faults.lock().unwrap().fail_count = 100;
    let edit = replace(1, part(2000, 9).1);
    assert!(matches!(frame.commit(&edit), Err(FrameError::Io(_))));
    store.faults.lock().unwrap().fail_in = None;
    // The chunk after it is gone, and the one before takes its place. Same index.
    let header_len = frame.header().len();
    let places: Vec<usize> = frame
        .offsets()
        .iter()
        .map(|&o| header_len + o as usize)
        .collect();
    let short = part(2000, 10).1;
    file[places[1]..places[1] + short.len()].copy_from_slice(&short);
    store.put(file);
    frame.commit(&replace(0, part(100, 11).1)).unwrap();
    frame.commit(&replace(3, part(900, 12).1)).unwrap();
    assert!(data_of(&frame, 0) == part(100, 11).0);
    assert!(data_of(&frame, 1) == part(2000, 10).0);
    assert!(data_of(&frame, 2) == part(3000, 2).0);
    assert!(data_of(&frame, 3) == part(900, 12).0);
}

#[test]
fn compacting_ends_with_old_readers() {
    let chunks = (0..12).map(|idx| raw(4000 + idx as usize, idx).1);
    let mut schunk = Schunk::new(cparams(), DParams::default());
    chunks.for_each(|chunk| {
        schunk.append_chunk(&chunk).unwrap();
    });
    let store = Mem::new(schunk.to_contiguous_frame().unwrap());
    let mut frame = FrameFile::with_storage(store.fresh(), 0).unwrap();
    let _first = frame.snapshot();
    let mut other = FrameFile::with_storage(store.fresh(), 0).unwrap();
    other.commit(&delete((6..12).collect())).unwrap();
    let order = Edit {
        order: Some(vec![1, 0, 2, 3, 4, 5]),
        ..Edit::default()
    };
    other.commit(&order).unwrap();
    frame.refresh().unwrap();
    frame.commit(&append(6, raw(60_000, 99).1)).unwrap();
    let _second = frame.snapshot();
    frame.commit(&delete(vec![6])).unwrap();
    let before = store.c.lock().unwrap().wr;
    let (sender, receiver) = mpsc::channel();
    std::thread::spawn(move || {
        let _ = sender.send((frame.compact(u64::MAX).unwrap(), frame.compact(1).unwrap()));
    });
    let (first, second) = receiver.recv_timeout(Duration::from_secs(20)).unwrap();
    assert!(first.done && second.done);
    let written = store.c.lock().unwrap().wr - before;
    assert!(written < 50_000, "{written} bytes written");
}

/// More than 10,000 chunks from elsewhere take more than one call to look at.
#[test]
fn compacting_many_chunks_goes_on() {
    for behind in [0, 100] {
        let mut file = frame_of((0..25_000).map(|idx| raw(8, idx).1));
        file.extend(vec![0xab; behind]);
        let store = Mem::new(file);
        let mut frame = FrameFile::with_storage(store.fresh(), 0).unwrap();
        frame.options.rewrite_limit = 0;
        let calls = (1..=10).find(|_| frame.compact(1000).unwrap().done);
        assert!(calls.is_some_and(|calls| calls <= 4), "{calls:?}");
        assert!(data_of(&frame, 24_999) == raw(8, 24_999).0);
        assert!(store.now().ends_with(&vec![0xab; behind]));
    }
}

const PART: usize = 9 << 20;

fn large_frame() -> (Vec<u8>, Mem) {
    let file = frame_of((0..10).map(|idx| raw(PART, idx).1));
    (file.clone(), Mem::new(file))
}

/// An edit of more than 64 MB, which is done in parts, is as good as a small one.
#[test]
fn large_and_small_edits_give_the_same() {
    let vlblocks = |len: usize, seed: u64| {
        let data = raw(len, seed).0;
        compress::vlcompress(&[&data[..9], &data[9..]], &cparams()).unwrap()
    };
    let results = [1000, PART].map(|len| {
        let file = frame_of((0..10).map(|idx| raw(len, idx).1));
        let all = |len| replace_all((0..10).map(|idx| (idx, raw(len, 100 + idx as u64).1)));
        let mut twice = all(len);
        twice.replaced.push((0, Cow::Owned(raw(len, 500).1)));
        let with = |deleted: Vec<usize>, base: Edit<'static>| Edit { deleted, ..base };
        let mut some = all(len / 2);
        some.replaced.truncate(9);
        let mut mixed = all(len);
        mixed.replaced[9].1 = Cow::Owned(vlblocks(len, 1));
        let mut layer = all(len);
        layer.metadata.metalayers = vec![Metalayer {
            name: "nothing".into(),
            content: vec![],
        }];
        let edits = [
            with(vec![99], all(len)),
            with(vec![9], all(len)),
            twice,
            mixed,
            layer,
            all(len),
            all(len - len / 10),
            some,
            replace_all((0..10).map(|idx| (idx, vlblocks(len, idx as u64)))),
        ];
        edits.map(|edit| {
            let store = Mem::new(file.clone());
            let mut frame = FrameFile::with_storage(store.fresh(), 0).unwrap();
            let result = frame.commit(&edit);
            let frame = FrameFile::with_storage(store.fresh(), 0).unwrap();
            if result.is_err() {
                assert!(store.now() == file);
            } else {
                for (idx, chunk) in &edit.replaced {
                    assert!(frame.read_chunk(*idx).unwrap() == **chunk);
                }
            }
            (
                result.map_err(|err| err.to_string()),
                frame.header()[25],
                frame.chunksize() * 1000 / len,
                frame.nchunks(),
            )
        })
    });
    assert_eq!(results[0].len(), results[1].len());
    for (small, large) in results[0].iter().zip(&results[1]) {
        // Chunk sizes do not divide evenly.
        assert_eq!((&small.0, small.1, small.3), (&large.0, large.1, large.3));
        assert!(small.2.abs_diff(large.2) <= 1);
    }
    let is_ok = results[0].each_ref().map(|result| result.0.is_ok());
    assert_eq!(
        is_ok,
        [false, false, false, false, false, true, true, true, true]
    );
}

/// A failure behind the first part says so, and the handle has what is in the file.
#[test]
fn unfinished_edits_say_what_is_done() {
    let (file, _) = large_frame();
    let new = |idx: usize| raw(PART, 100 + idx as u64);
    let edit = Edit {
        deleted: vec![9],
        ..replace_all((0..9).map(|idx| (idx, new(idx).1)))
    };
    let mut unfinished = 0;
    for fail_in in [0, 5, 10, 11, 12, 13, 14, 15, 16] {
        let store = Memory::new(file.clone());
        let mut frame = FrameFile::with_storage(store.clone(), 0).unwrap();
        {
            let mut faults = store.faults.lock().unwrap();
            faults.fail_in = Some(fail_in);
            faults.fail_count = 1;
            faults.short = 5;
        }
        let result = frame.commit(&edit);
        store.faults.lock().unwrap().fail_in = None;
        let (done, count) = match result {
            Ok(()) => (9, 9),
            Err(FrameError::Io(_)) => (0, 10),
            Err(FrameError::Unfinished { done, error }) => {
                assert!(matches!(*error, FrameError::Io(_)));
                assert!(done > 0 && done < 9);
                unfinished += 1;
                (done, 10)
            }
            Err(err) => panic!("{err:?}"),
        };
        assert!(!frame.refresh().unwrap());
        frame.commit(&append(count, new(50).1)).unwrap();
        let other = FrameFile::with_storage(store.reopen().unwrap(), 0).unwrap();
        for frame in [&frame, &other] {
            assert_eq!(frame.nchunks(), count + 1);
            // Comparing chunks is faster than unpacking them.
            for idx in 0..count {
                let expected = if idx < done {
                    new(idx).1
                } else {
                    raw(PART, idx as u64).1
                };
                assert!(frame.read_chunk(idx).unwrap() == expected, "chunk {idx}");
            }
        }
    }
    assert!(unfinished > 1, "{unfinished}");
}

/// A frame with these data and offsets, and the metadata of `like`.
fn craft(like: &[u8], data: &[u8], offsets: &[u64], nbytes: i64) -> Vec<u8> {
    let header_len = i32::from_be_bytes(like[11..15].try_into().unwrap()) as usize;
    let end = like.len();
    let trailer_len = u32::from_be_bytes(like[end - 22..end - 18].try_into().unwrap()) as usize;
    let offsets: Vec<u8> = offsets
        .iter()
        .flat_map(|offset| offset.to_le_bytes())
        .collect();
    let cparams = CParams {
        typesize: 8,
        ..Default::default()
    };
    let index = compress::compress_chunk(&offsets, &cparams).unwrap();
    let header = &like[..header_len];
    let mut frame = [header, data, &index, &like[end - trailer_len..]].concat();
    let len = frame.len() as u64;
    frame[16..24].copy_from_slice(&len.to_be_bytes());
    frame[30..38].copy_from_slice(&nbytes.to_be_bytes());
    frame[39..47].copy_from_slice(&(data.len() as u64).to_be_bytes());
    frame
}

#[test]
fn chunks_can_share_a_place() {
    let like = frame_of((0..3).map(|idx| raw(1000, idx).1));
    for seed in 0..100 {
        let mut random = R(seed * 991 + 7);
        let (mut data, mut places) = (vec![], vec![]);
        for idx in 0..5 {
            places.push(data.len() as u64);
            data.extend(raw(1000, idx).1);
            if random.p(40) {
                data.extend(vec![9; random.b(3000)]);
            }
        }
        data.extend([0; 40]);
        let chosen: Vec<usize> = (0..12).map(|_| random.b(5)).collect();
        let offsets: Vec<u64> = chosen.iter().map(|&idx| places[idx]).collect();
        let mut want: Vec<_> = chosen.iter().map(|&idx| raw(1000, idx as u64).0).collect();
        let store = Mem::new(craft(&like, &data, &offsets, 12_000));
        let mut frame = FrameFile::with_storage(store.fresh(), 0).unwrap();
        for round in 0..60 {
            if random.p(10) {
                frame = FrameFile::with_storage(store.fresh(), 0).unwrap();
            }
            let len = want.len();
            let (data, chunk) = raw(1000, 100 * seed + round);
            let idx = random.b(len);
            match random.b(5) {
                0 if len > 2 => {
                    frame.commit(&delete(vec![idx])).unwrap();
                    want.remove(idx);
                }
                1 => {
                    frame.commit(&append(len, chunk)).unwrap();
                    want.push(data);
                }
                2 => {
                    frame.compact(random.b(5000) as u64 + 1).unwrap();
                }
                _ => {
                    frame.commit(&replace(idx, chunk)).unwrap();
                    want[idx] = data;
                }
            }
            let frame = FrameFile::with_storage(store.fresh(), 0).unwrap();
            for (idx, data) in want.iter().enumerate() {
                assert!(
                    data_of(&frame, idx) == *data,
                    "seed {seed} round {round} chunk {idx}"
                );
            }
        }
    }
}

#[test]
fn overlapping_chunks_are_not_overwritten() {
    let like = frame_of([raw(8000, 0).1, raw(100, 1).1, raw(8000, 2).1]);
    let small = raw(100, 1).1;
    let with_inner = |mut data: Vec<u8>, places: &[usize]| {
        for &at in places {
            data[at..at + small.len()].copy_from_slice(&small);
        }
        data
    };
    let large = raw(8000, 0).1;
    let third = large.len() as u64;
    let last = raw(8000, 2).1;
    let inner = [&with_inner(large.clone(), &[1000])[..], &last, &[0; 40]].concat();
    let nested = [
        &with_inner(large.clone(), &[1000, 1200, 1400])[..],
        &last,
        &[0; 40],
    ]
    .concat();
    let at_end = [&small[..], &with_inner(large, &[2000]), &[0; 40]].concat();
    let first = small.len() as u64;
    let (new, tiny) = (raw(3000, 9).1, raw(90, 9).1);
    let cases = [
        (
            craft(&like, &inner, &[0, 1000, third], 16_100),
            replace(2, new.clone()),
        ),
        (
            craft(&like, &inner, &[0, 1000, third], 16_100),
            replace(1, raw(200, 9).1),
        ),
        (
            craft(&like, &nested, &[0, 1000, 1200, 1400, third], 16_100),
            replace(4, new),
        ),
        (
            craft(&like, &at_end, &[first, 2000, 0], 8200),
            replace(2, tiny),
        ),
    ];
    for (file, edit) in cases {
        let mut is_variable = file.clone();
        // The number of chunks comes from the index then.
        is_variable[25] |= 0x40;
        is_variable[58..62].fill(0);
        for file in [file, is_variable] {
            let store = Mem::new(file.clone());
            let Ok(mut frame) = FrameFile::with_storage(store.fresh(), 0) else {
                continue;
            };
            frame.options.rewrite_limit = 0;
            let result = frame.commit(&edit);
            assert!(result.is_err(), "{result:?}");
            assert!(store.now() == file);
        }
    }
}

#[test]
fn sizes_do_not_overflow() {
    let mut file = frame_of([1000, 1500, 1200].map(|len| raw(len, len as u64).1));
    file[30..38].copy_from_slice(&i64::MAX.to_be_bytes());
    let mut frame = FrameFile::with_storage(Mem::new(file), 0).unwrap();
    let result = frame.commit(&append(3, raw(500, 9).1));
    assert!(matches!(result, Err(FrameError::Invalid(_))), "{result:?}");
}

/// A file that has little data, but says that index and trailer are huge.
#[test]
#[cfg(unix)]
fn holes_do_not_fill_the_memory() {
    use std::os::unix::fs::FileExt;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("frame.b2frame");
    let good = frame_of([1000, 1500].map(|len| raw(len, len as u64).1));
    let header_len = i32::from_be_bytes(good[11..15].try_into().unwrap()) as u64;
    let trailer_len =
        u32::from_be_bytes(good[good.len() - 22..good.len() - 18].try_into().unwrap());
    let cbytes = u64::from_be_bytes(good[39..47].try_into().unwrap());
    for is_index in [true, false] {
        let file = std::fs::File::create(&path).unwrap();
        file.write_all_at(&good, 0).unwrap();
        let len = 5u64 << 28;
        file.set_len(len).unwrap();
        file.write_all_at(&len.to_be_bytes(), 16).unwrap();
        let mut end = good[good.len() - trailer_len as usize..].to_vec();
        if is_index {
            let index_at = header_len + cbytes;
            file.write_all_at(&(1i32 << 30).to_le_bytes(), index_at + 12)
                .unwrap();
        } else {
            let at = end.len() - 22;
            end[at..at + 4].copy_from_slice(&(1u32 << 30).to_be_bytes());
            file.write_all_at(&[0x94], len - (1 << 30)).unwrap();
        }
        file.write_all_at(&end, len - end.len() as u64).unwrap();
        let start = std::time::Instant::now();
        let result = FrameFile::open(&path, 0, true).map(|_| ());
        println!("{result:?} after {:?}", start.elapsed());
        assert!(matches!(result, Err(FrameError::Corrupt(_))), "{result:?}");
    }
}

#[test]
fn damaged_trailers_are_refused() {
    let layer = Metalayer {
        name: "v".into(),
        content: vec![1, 2, 3],
    };
    let good = trailer_with(&[layer]).unwrap();
    for at in 0..good.len() + 2 {
        for flip in [1, 0x80] {
            let mut trailer = good.clone();
            match at.checked_sub(good.len()) {
                None => trailer[at] ^= flip,
                Some(0) => trailer.push(0),
                Some(_) => trailer.insert(0, 0x94),
            }
            let store = Mem::new(frame_of((0..3).map(|idx| raw(1000, idx).1)));
            let mut frame = FrameFile::with_storage(store.fresh(), 0).unwrap();
            let mut edit = Edit::default();
            edit.metadata.trailer = Some(trailer);
            if frame.commit(&edit).is_ok() {
                FrameFile::with_storage(store.fresh(), 0).unwrap();
            }
        }
    }
}

/// Once a file could not be written to the disk, later successes mean nothing.
#[test]
fn a_failed_sync_is_not_forgotten() {
    for fails_in in 0..3 {
        let store = Memory::new(frame_of((0..3).map(|idx| raw(1000, idx).1)));
        let mut frame = FrameFile::with_storage(store.clone(), 0).unwrap();
        frame.options.sync = true;
        store.faults.lock().unwrap().sync_fails_in = Some(fails_in);
        let result = frame.commit(&replace(0, raw(1000, 9).1));
        // The first one is about the edits before, the second about the new chunk.
        let is_done = fails_in == 2;
        match result {
            Err(FrameError::NotSynced(_)) => assert!(is_done),
            Err(FrameError::Io(_)) => assert!(!is_done),
            result => panic!("{result:?}"),
        }
        assert!(data_of(&frame, 0) == raw(1000, if is_done { 9 } else { 0 }).0);
        let before = store.content();
        for _ in 0..2 {
            let result = frame.commit(&replace(1, raw(1000, 10).1));
            assert!(matches!(result, Err(FrameError::Io(_))), "{result:?}");
        }
        assert!(store.content() == before);
        let mut frame = FrameFile::with_storage(store.clone(), 0).unwrap();
        frame.options.sync = true;
        frame.commit(&replace(1, raw(1000, 10).1)).unwrap();
    }
}

/// What a rewrite says if something fails after the new file is in place.
#[test]
fn errors_after_a_rewrite_say_that_it_is_done() {
    let new = raw(1000, 9);
    for is_open in [true, false] {
        let mut file = frame_of((0..3).map(|idx| raw(1000, idx).1));
        file.extend(b"other data");
        let store = Memory::new(file);
        let mut frame = FrameFile::with_storage(store.clone(), 0).unwrap();
        {
            let mut faults = store.faults.lock().unwrap();
            faults.replace_not_synced = Some(std::io::ErrorKind::StorageFull.into());
            faults.no_reopening = !is_open;
        }
        let result = frame.commit(&append(3, new.1.clone()));
        match result {
            Err(FrameError::NotSynced(_)) => assert!(is_open),
            Err(FrameError::Unknown(_)) => {
                assert!(!is_open);
                assert!(frame.refresh().unwrap());
            }
            result => panic!("{result:?}"),
        }
        store.faults.lock().unwrap().no_reopening = false;
        assert!(data_of(&frame, 3) == new.0);
        frame.commit(&append(4, new.1.clone())).unwrap();
        assert!(store.content().ends_with(b"other data"));
    }
}

#[test]
#[cfg(unix)]
fn a_rewrite_on_disk_keeps_permissions() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("frame.b2frame");
    let mut file = frame_of((0..4).map(|idx| raw(1000, idx).1));
    file.extend(b"other data");
    std::fs::write(&path, &file).unwrap();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o640)).unwrap();
    let mut frame = FrameFile::open(&path, 0, true).unwrap();
    let reader = FrameFile::open(&path, 0, false).unwrap();
    frame.options.sync = true;
    // The new name cannot be made permanent, as the directory cannot be opened.
    std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o300)).unwrap();
    let result = frame.commit(&append(4, raw(1000, 8).1));
    std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
    // The administrator can open it.
    assert!(
        matches!(result, Ok(()) | Err(FrameError::NotSynced(_))),
        "{result:?}"
    );
    assert_eq!((frame.nchunks(), reader.nchunks()), (5, 4));
    assert!(data_of(&reader, 3) == raw(1000, 3).0);
    let mode = std::fs::metadata(&path).unwrap().permissions().mode();
    assert_eq!(mode & 0o777, 0o640);
    frame.commit(&append(5, raw(1000, 8).1)).unwrap();
    assert_eq!(FrameFile::open(&path, 0, false).unwrap().nchunks(), 6);
}

/// Others open the file, or change it, just when a rewrite has put it in place.
#[test]
#[cfg(unix)]
fn others_can_use_a_new_file_at_once() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("frame.b2frame");
    let mut file = frame_of((0..4).map(|idx| raw(1000, idx).1));
    file.extend(b"other data");
    let is_done = std::sync::atomic::AtomicBool::new(false);
    std::fs::write(&path, &file).unwrap();
    // Each edit adds a chunk, and most of them need a new file.
    let edit = |seed: u64, count: usize| {
        let mut frame = FrameFile::open(&path, 0, true).unwrap();
        for round in 0..count as u64 {
            loop {
                let len = frame.nchunks();
                match frame.commit(&append(len, raw(1000, seed + round).1)) {
                    Ok(()) => break,
                    Err(FrameError::Changed) => {
                        frame.refresh().unwrap();
                    }
                    Err(err) => panic!("{err:?}"),
                }
            }
        }
    };
    std::thread::scope(|scope| {
        scope.spawn(|| {
            while !is_done.load(Ordering::SeqCst) {
                let frame = FrameFile::open(&path, 0, false).unwrap();
                let held = frame.snapshot();
                for idx in 0..held.nchunks() {
                    compress::decompress_chunk(&held.read_chunk(idx).unwrap()).unwrap();
                }
            }
        });
        let writers = [1000, 2000, 3000].map(|seed| scope.spawn(move || edit(seed, 60)));
        let results = writers.map(|writer| writer.join());
        is_done.store(true, Ordering::SeqCst);
        for result in results {
            result.unwrap();
        }
    });
    let frame = FrameFile::open(&path, 0, false).unwrap();
    assert_eq!(frame.nchunks(), 4 + 3 * 60);
    let mut data: Vec<_> = (0..frame.nchunks())
        .map(|idx| data_of(&frame, idx))
        .collect();
    let seeds = (0..4).chain(
        [1000, 2000, 3000]
            .into_iter()
            .flat_map(|seed| seed..seed + 60),
    );
    let mut expected: Vec<_> = seeds.map(|seed| raw(1000, seed).0).collect();
    data.sort_unstable();
    expected.sort_unstable();
    assert!(data == expected);
    assert!(std::fs::read(&path).unwrap().ends_with(b"other data"));
}

/// Ends the process when it is going to change the header.
struct KilledBeforeSwitch(DiskFile);

impl Storage for KilledBeforeSwitch {
    fn read_at(&self, buf: &mut [u8], pos: u64) -> io::Result<()> {
        self.0.read_at(buf, pos)
    }
    fn write_at(&self, buf: &[u8], pos: u64) -> io::Result<()> {
        if pos < 87 {
            std::process::abort();
        }
        self.0.write_at(buf, pos)
    }
    fn size(&self) -> io::Result<u64> {
        self.0.size()
    }
    fn set_size(&self, size: u64) -> io::Result<()> {
        self.0.set_size(size)
    }
    fn sync(&self) -> io::Result<()> {
        self.0.sync()
    }
    fn lock(&self) -> io::Result<()> {
        self.0.lock()
    }
    fn unlock(&self) {
        self.0.unlock()
    }
    fn is_current(&self) -> bool {
        self.0.is_current()
    }
    fn key(&self) -> io::Result<Option<FileKey>> {
        self.0.key()
    }
}

/// Run `test` in another process, which finds `path` and `what` in the environment.
fn run_other_process(test: &str, path: &Path, what: &str) -> std::process::ExitStatus {
    std::process::Command::new(std::env::current_exe().unwrap())
        .args([test, "--exact"])
        .env(OTHER_PROCESS, path)
        .env("BLOSC2_TEST_WHAT", what)
        .stdout(std::process::Stdio::null())
        .status()
        .unwrap()
}

/// Another process writes into space that only an old version uses which is read here, and
/// is killed before its switch. The header does not show that.
#[test]
#[cfg(unix)]
fn a_process_killed_before_its_switch_is_noticed() {
    let new = |idx: usize| raw(1000, 50 + idx as u64).1;
    if let Ok(path) = std::env::var(OTHER_PROCESS) {
        let store = DiskFile::open(path, true).unwrap();
        let mut frame = FrameFile::with_storage(KilledBeforeSwitch(store), 0).unwrap();
        let count = std::env::var("BLOSC2_TEST_WHAT").unwrap().parse().unwrap();
        let _ = frame.commit(&Edit {
            inserted: (0..count).map(|idx| (0, Cow::Owned(new(idx)))).collect(),
            ..Edit::default()
        });
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("frame.b2frame");
    let mut noticed = 0;
    // Which chunks only the old version has: in the middle, first, last, all.
    for deleted in [vec![2, 3], vec![0, 1], vec![4, 5], (0..6).collect()] {
        for count in [1, 2, 8] {
            for behind in [&b""[..], b"other data"] {
                let mut file = frame_of((0..6).map(|idx| raw(1000, idx).1));
                file.extend(behind);
                std::fs::write(&path, file).unwrap();
                let mut frame = FrameFile::open(&path, 0, true).unwrap();
                // Something with a list and room.
                frame.commit(&replace(5, raw(900, 5).1)).unwrap();
                frame.commit(&replace(5, raw(1000, 5).1)).unwrap();
                let held = frame.snapshot();
                let lazy = LazySchunk::open_with(&path, 0, StdioParams::default()).unwrap();
                frame.options.rewrite_limit = 0;
                let is_done = frame.commit(&delete(deleted.clone())).is_ok();
                let check = |is_known: bool| {
                    let mut lost = 0;
                    for idx in 0..6 {
                        match held.read_chunk(idx) {
                            Ok(chunk) => assert!(chunk == raw(1000, idx as u64).1),
                            Err(FrameError::Changed) => lost += 1,
                            Err(err) => panic!("{err:?}"),
                        }
                        if let Ok(data) = lazy.decompress_chunk(idx as i64) {
                            assert!(data == raw(1000, idx as u64).0);
                        }
                    }
                    assert!(!is_known || lost == 0);
                    lost
                };
                check(true);
                let test = "a_process_killed_before_its_switch_is_noticed";
                run_other_process(test, &path, &count.to_string());
                noticed += usize::from(check(false) > 0);
                // The other one changed nothing.
                frame.refresh().unwrap();
                let kept: Vec<u64> = match is_done {
                    true => (0..6)
                        .filter(|idx| !deleted.contains(idx))
                        .map(|i| i as u64)
                        .collect(),
                    false => (0..6).collect(),
                };
                for frame in [&frame, &FrameFile::open(&path, 0, false).unwrap()] {
                    let chunks = (0..frame.nchunks()).map(|idx| frame.read_chunk(idx).unwrap());
                    assert!(chunks.eq(kept.iter().map(|&idx| raw(1000, idx).1)));
                }
                assert!(std::fs::read(&path).unwrap().ends_with(behind) || behind.is_empty());
                // And the space is not lost.
                drop((held, lazy));
                if is_done && !kept.is_empty() {
                    let len = std::fs::metadata(&path).unwrap().len();
                    for idx in 0..2 {
                        frame.commit(&append(0, raw(990, idx).1)).unwrap();
                    }
                    frame.compact(u64::MAX).unwrap();
                    assert!(std::fs::metadata(&path).unwrap().len() <= len + 2500);
                }
            }
        }
    }
    println!("{noticed} noticed");
    assert!(noticed >= 12, "{noticed}");
}

/// The number in a new lock file can be the same as in the old one.
#[test]
#[cfg(unix)]
fn a_removed_lock_file_hides_no_changes() {
    if let Ok(path) = std::env::var(OTHER_PROCESS) {
        let locking = StdioParams { locking: true };
        let mut frame = FrameFile::open_with(&path, 0, true, locking).unwrap();
        let count: u64 = std::env::var("BLOSC2_TEST_WHAT").unwrap().parse().unwrap();
        for round in 0..count {
            let idx = round as usize % 2 * 3;
            frame
                .commit(&replace(idx, raw(1000, 50 + round).1))
                .unwrap();
        }
        return;
    }
    for count in 1..8 {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("frame.b2frame");
        std::fs::write(&path, frame_of((0..6).map(|idx| raw(1000, idx).1))).unwrap();
        let locking = StdioParams { locking: true };
        let mut frame = FrameFile::open_with(&path, 0, true, locking).unwrap();
        for round in 0..3 {
            frame.commit(&replace(5, raw(1000, 40 + round).1)).unwrap();
        }
        let held = frame.snapshot();
        let lazy = LazySchunk::open_with(&path, 0, locking).unwrap();
        held.read_chunk(0).unwrap();
        std::fs::remove_file(dir.path().join("frame.b2frame.b2lock")).unwrap();
        let test = "a_removed_lock_file_hides_no_changes";
        assert!(run_other_process(test, &path, &count.to_string()).success());
        let result = held.read_chunk(0);
        assert!(matches!(result, Err(FrameError::Changed)), "{result:?}");
        let newest = raw(1000, 50 + (count - 1) / 2 * 2).0;
        assert!(lazy.decompress_chunk(0).unwrap() == newest);
        let result = frame.commit(&replace(2, raw(900, 77).1));
        assert!(matches!(result, Err(FrameError::Changed)), "{result:?}");
        frame.refresh().unwrap();
        frame.commit(&replace(2, raw(900, 77).1)).unwrap();
        assert!(data_of(&frame, 0) == newest);
    }
}

/// Memory with the number that a file has on disk.
#[derive(Debug)]
struct Numbered {
    memory: Memory,
    number: u64,
    /// The one that the next file gets.
    next: u64,
}

impl Storage for Numbered {
    fn read_at(&self, buf: &mut [u8], pos: u64) -> io::Result<()> {
        self.memory.read_at(buf, pos)
    }
    fn write_at(&self, buf: &[u8], pos: u64) -> io::Result<()> {
        self.memory.write_at(buf, pos)
    }
    fn size(&self) -> io::Result<u64> {
        self.memory.size()
    }
    fn set_size(&self, size: u64) -> io::Result<()> {
        self.memory.set_size(size)
    }
    fn sync(&self) -> io::Result<()> {
        self.memory.sync()
    }
    fn replace(&self, content: &[u8], sync: bool) -> io::Result<Replaced<Self>> {
        let replaced = self.memory.replace(content, sync)?;
        Ok(Replaced {
            store: replaced.store.map(|memory| Self {
                memory,
                number: self.next,
                next: self.next,
            }),
            not_synced: replaced.not_synced,
        })
    }
    fn key(&self) -> io::Result<Option<FileKey>> {
        Ok(Some(FileKey::Inode(u64::MAX, self.number)))
    }
}

/// The system gives the number of a removed file to a new one, while something in this
/// process still knows the old file.
#[test]
fn a_new_file_can_have_the_number_of_a_removed_one() {
    let open = |number, next| {
        let mut file = frame_of((0..4).map(|idx| raw(1000, idx).1));
        file.extend(b"other data");
        let memory = Memory::new(file);
        let store = Numbered {
            memory,
            number,
            next,
        };
        FrameFile::with_storage(store, 0).unwrap()
    };
    let removed = open(1, 1);
    let mut frame = open(2, 1);
    for idx in 4..8 {
        frame.commit(&append(idx, raw(1000, idx as u64).1)).unwrap();
        for idx in 0..=idx {
            assert!(data_of(&frame, idx) == raw(1000, idx as u64).0);
        }
    }
    drop(removed);
}
