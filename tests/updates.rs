//! Changes that are collected and written together, like `test_deferred_updates.c` of C.
#[cfg(feature = "_ffi")]
mod common;

use blosc2_pure_rs::b2nd::{B2ndArray, B2ndMeta};
use blosc2_pure_rs::compress::{CParams, DParams};
use blosc2_pure_rs::schunk::{LockableSchunk, Schunk, StdioParams};
use blosc2_pure_rs::Error;
use std::path::Path;

const CHUNK: usize = 800;

fn cparams(typesize: i32) -> CParams {
    CParams {
        typesize,
        ..CParams::default()
    }
}

struct Rng(u64);

impl Rng {
    fn below(&mut self, limit: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 % limit as u64) as usize
    }

    /// Zeros, data that compress well, or noise.
    fn chunk(&mut self) -> Vec<u8> {
        let kind = self.below(4);
        let version = self.below(1 << 30) as u32;
        let item = |i: u32| match kind {
            0 => 0,
            1 => version,
            2 => version + i / 9,
            _ => (version ^ i).wrapping_mul(0x9E37_79B9),
        };
        (0..CHUNK as u32 / 4)
            .flat_map(|i| item(i).to_le_bytes())
            .collect()
    }
}

fn chunks_of(schunk: &Schunk) -> Vec<Vec<u8>> {
    (0..schunk.nchunks())
        .map(|idx| schunk.decompress_chunk(idx).unwrap())
        .collect()
}

fn create(path: &Path, is_sparse: bool, chunks: &[Vec<u8>]) {
    let mut schunk = Schunk::new(cparams(4), DParams::default());
    for chunk in chunks {
        schunk.append_buffer(chunk).unwrap();
    }
    match is_sparse {
        true => schunk.write_sparse_frame_dir(path).unwrap(),
        false => schunk.to_file(path.to_str().unwrap()).unwrap(),
    }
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
            let mut found = vec![0u8; chunk.len()];
            let len = ffi::blosc2_schunk_decompress_chunk(
                schunk,
                idx as i64,
                found.as_mut_ptr().cast(),
                chunk.len() as i32,
            );
            assert_eq!(len, chunk.len() as i32);
            assert!(found == *chunk, "C, chunk {idx}");
        }
        ffi::blosc2_schunk_free(schunk);
    }
}

/// One random change of a schunk and of the list of its chunks.
fn change(rng: &mut Rng, schunk: &mut Schunk, chunks: &mut Vec<Vec<u8>>) {
    let new = rng.chunk();
    let idx = rng.below(chunks.len().max(1));
    match rng.below(12) {
        0..=4 if !chunks.is_empty() => {
            schunk.update_buffer(idx as i64, &new).unwrap();
            chunks[idx] = new;
        }
        5 | 6 => {
            schunk.insert_buffer(idx as i64, &new).unwrap();
            chunks.insert(idx, new);
        }
        7 if !chunks.is_empty() => {
            schunk.delete_chunk(idx as i64).unwrap();
            chunks.remove(idx);
        }
        8 if !chunks.is_empty() => {
            let order: Vec<i64> = (0..chunks.len() as i64).rev().collect();
            schunk.reorder_chunks(&order).unwrap();
            chunks.reverse();
        }
        9 => {
            let _ = schunk.try_remove_vlmetalayer("vl").unwrap();
            schunk.add_vlmetalayer("vl", &new).unwrap();
        }
        10 if !chunks.is_empty() => {
            let start = idx * CHUNK + 100;
            let slice = &new[..(chunks.len() * CHUNK - start).min(CHUNK)];
            schunk.set_slice(start, slice).unwrap();
            let mut all = chunks.concat();
            all[start..start + slice.len()].copy_from_slice(slice);
            *chunks = all.chunks(CHUNK).map(<[u8]>::to_vec).collect();
        }
        _ => {
            schunk.append_buffer(&new).unwrap();
            chunks.push(new);
        }
    }
}

#[test]
fn random_changes_are_written_at_the_end() {
    #[cfg(feature = "_ffi")]
    let _blosc2 = common::Blosc2::new();
    let dir = tempfile::tempdir().unwrap();
    for round in 0..60u64 {
        let (is_sparse, locking) = (round % 2 == 1, round % 4 >= 2);
        let mut rng = Rng(round * 77 + 5);
        let path = dir.path().join(format!("frame{round}"));
        let mut chunks: Vec<_> = (0..rng.below(9)).map(|_| rng.chunk()).collect();
        create(&path, is_sparse, &chunks);
        let mut schunk = Schunk::open_with(&path, 0, StdioParams { locking }).unwrap();
        for bracket in 0..5 {
            let before = chunks.clone();
            schunk.begin_updates().unwrap();
            let mut has_reordered = false;
            for step in 0..rng.below(15) {
                let old: Vec<_> = chunks.iter().rev().cloned().collect();
                change(&mut rng, &mut schunk, &mut chunks);
                has_reordered |= old == chunks;
                assert!(chunks_of(&schunk) == chunks, "{round} {bracket} {step}");
                assert_eq!(schunk.nbytes as usize, chunks.concat().len());
                if step % 5 == 4 {
                    // An inner end writes nothing.
                    schunk.begin_updates().unwrap();
                    schunk.end_updates().unwrap();
                }
            }
            let copy = schunk.clone();
            let bytes = schunk.to_contiguous_frame().unwrap();
            if !locking && !has_reordered {
                let other = Schunk::open(path.to_str().unwrap()).unwrap();
                assert!(chunks_of(&other) == before, "{round} {bracket}");
            }
            schunk.end_updates().unwrap();
            assert!(chunks_of(&schunk) == chunks);
            assert!(chunks_of(&copy) == chunks);
            assert!(chunks_of(&Schunk::from_contiguous_frame(&bytes).unwrap()) == chunks);
            let opened = Schunk::open(path.to_str().unwrap()).unwrap();
            assert!(chunks_of(&opened) == chunks, "{round} {bracket}");
            assert_eq!(opened.nbytes, schunk.nbytes);
            assert_eq!(opened.vlmetalayers, schunk.vlmetalayers);
            assert_eq!(opened.frame_len(), schunk.frame_len());
            #[cfg(feature = "_ffi")]
            check_with_c(&path, &chunks);
            // And without collecting.
            change(&mut rng, &mut schunk, &mut chunks);
        }
        assert!(schunk.end_updates().is_err());
        schunk.flush().unwrap();
        assert!(schunk.frame_lock().is_some() == locking);
    }
}

#[test]
fn the_file_only_changes_at_the_end() {
    let dir = tempfile::tempdir().unwrap();
    for is_sparse in [false, true] {
        let path = dir.path().join(format!("frame{is_sparse}"));
        let mut rng = Rng(3);
        let chunks: Vec<_> = (0..20).map(|_| rng.chunk()).collect();
        create(&path, is_sparse, &chunks);
        let main = match is_sparse {
            true => path.join("chunks.b2frame"),
            false => path.clone(),
        };
        let mut schunk = Schunk::open(path.to_str().unwrap()).unwrap();
        let before = std::fs::read(&main).unwrap();
        schunk.begin_updates().unwrap();
        let new = rng.chunk();
        for idx in 0..20 {
            schunk.update_buffer(idx, &new).unwrap();
            schunk.append_buffer(&new).unwrap();
        }
        schunk.delete_chunk(3).unwrap();
        assert!(std::fs::read(&main).unwrap() == before);
        assert!(schunk.flush().is_err());
        // The last handle writes them, too.
        drop(schunk);
        let opened = Schunk::open(path.to_str().unwrap()).unwrap();
        assert!(chunks_of(&opened) == vec![new; 39]);
    }
}

#[test]
fn much_new_data_is_written_before_the_end() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("frame");
    let large = |value: u8| vec![value; 10 << 20];
    let mut schunk = Schunk::new(
        CParams {
            clevel: 0,
            ..cparams(1)
        },
        DParams::default(),
    );
    schunk.append_buffer(&large(0)).unwrap();
    schunk.to_file(path.to_str().unwrap()).unwrap();
    let mut schunk = Schunk::open(path.to_str().unwrap()).unwrap();
    schunk.begin_updates().unwrap();
    for value in 1..13 {
        let mut chunk = large(value);
        chunk[0] = 0;
        schunk.append_buffer(&chunk).unwrap();
    }
    let opened = Schunk::open(path.to_str().unwrap()).unwrap();
    assert_eq!(opened.nchunks(), 11);
    schunk.end_updates().unwrap();
    assert_eq!(Schunk::open(path.to_str().unwrap()).unwrap().nchunks(), 13);
    assert_eq!(schunk.decompress_chunk(12).unwrap()[1], 12);
}

/// Without locking, somebody else can change the frame meanwhile.
#[test]
fn changes_that_cannot_be_written_are_undone() {
    let dir = tempfile::tempdir().unwrap();
    for is_sparse in [false, true] {
        let path = dir.path().join(format!("frame{is_sparse}"));
        let mut rng = Rng(8);
        let mut chunks: Vec<_> = (0..5).map(|_| rng.chunk()).collect();
        create(&path, is_sparse, &chunks);
        let open = || Schunk::open(path.to_str().unwrap()).unwrap();
        let mut schunk = open();
        schunk.begin_updates().unwrap();
        schunk.append_buffer(&rng.chunk()).unwrap();
        schunk.add_vlmetalayer("vl", b"lost").unwrap();
        schunk.update_buffer(0, &rng.chunk()).unwrap();
        let mut other = open();
        chunks[1] = rng.chunk();
        other.update_buffer(1, &chunks[1]).unwrap();
        let err = schunk.end_updates().unwrap_err();
        assert!(matches!(err, Error::UpdatesLost(_)), "{err:?}");
        assert!(err.to_string().contains("changed the frame"), "{err}");
        assert!(chunks_of(&schunk) == chunks);
        assert!(schunk.vlmetalayers.is_empty());
        chunks.push(rng.chunk());
        schunk.append_buffer(&chunks[5]).unwrap();
        assert!(chunks_of(&open()) == chunks);
    }
}

fn items(range: std::ops::Range<i64>) -> Vec<u8> {
    range.flat_map(i64::to_le_bytes).collect()
}

fn array(path: &Path, len: i64) -> B2ndArray {
    let meta = B2ndMeta::new(vec![len], vec![100], vec![20], "<i8", 0).unwrap();
    let data = items(0..len);
    let array = B2ndArray::from_dense_buffer(meta, &data, cparams(8), DParams::default()).unwrap();
    array.schunk.to_file(path.to_str().unwrap()).unwrap();
    B2ndArray::open(path).unwrap()
}

#[test]
fn arrays_and_views_collect_changes() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("array");
    let mut array = array(&path, 250);
    let before = std::fs::read(&path).unwrap();
    array.begin_updates().unwrap();
    for start in (250..1000).step_by(50) {
        array.resize(vec![start + 50]).unwrap();
        array
            .set_slice(&[start], &[start + 50], &items(start..start + 50))
            .unwrap();
    }
    let mut view = array.expand_dims_view(&[true, false]).unwrap();
    view.set_slice(&[0, 3], &[1, 4], &items(-1..0)).unwrap();
    let mut expected = items(0..1000);
    expected[3 * 8..4 * 8].copy_from_slice(&items(-1..0));
    assert!(array.to_dense_buffer().unwrap() == expected);
    assert!(view.to_dense_buffer().unwrap() == expected);
    assert!(std::fs::read(&path).unwrap() == before);
    array.end_updates().unwrap();
    view.set_slice(&[0, 999], &[1, 1000], &items(5..6)).unwrap();
    expected[999 * 8..].copy_from_slice(&items(5..6));
    let opened = B2ndArray::open(&path).unwrap();
    assert_eq!(opened.shape(), &[1000]);
    assert!(opened.to_dense_buffer().unwrap() == expected);
}

/// Also the shape is undone.
#[test]
fn arrays_go_back_if_writing_fails() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("array");
    let mut one = array(&path, 250);
    one.begin_updates().unwrap();
    one.resize(vec![600]).unwrap();
    let mut other = B2ndArray::open(&path).unwrap();
    other.set_slice(&[0], &[2], &items(7..9)).unwrap();
    assert!(one.end_updates().is_err());
    assert_eq!(one.shape(), &[250]);
    let mut expected = items(0..250);
    expected[..16].copy_from_slice(&items(7..9));
    assert!(one.to_dense_buffer().unwrap() == expected);
    one.resize(vec![100]).unwrap();
    assert_eq!(B2ndArray::open(&path).unwrap().shape(), &[100]);
}

/// The lock is kept from the beginning to the end.
#[test]
fn others_that_lock_wait_for_the_end() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("frame");
    let mut rng = Rng(2);
    let chunks: Vec<_> = (0..4).map(|_| rng.chunk()).collect();
    create(&path, false, &chunks);
    let params = StdioParams { locking: true };
    let mut schunk = Schunk::open_with(&path, 0, params).unwrap();
    let other = Schunk::open_with(&path, 0, params).unwrap();
    let new = rng.chunk();
    schunk.begin_updates().unwrap();
    schunk.update_buffer(0, &new).unwrap();
    let is_done = std::sync::atomic::AtomicBool::new(false);
    std::thread::scope(|scope| {
        let reader = scope.spawn(|| {
            let found = other.decompress_chunk(0).unwrap();
            assert!(is_done.load(std::sync::atomic::Ordering::SeqCst));
            found
        });
        std::thread::sleep(std::time::Duration::from_millis(100));
        schunk.update_buffer(1, &new).unwrap();
        is_done.store(true, std::sync::atomic::Ordering::SeqCst);
        schunk.end_updates().unwrap();
        assert!(reader.join().unwrap() == new);
    });
    assert!(other.decompress_chunk(1).unwrap() == new);
}

fn size_of(path: &Path) -> u64 {
    std::fs::metadata(path).unwrap().len()
}

/// Chunks that do not compress.
fn noise(count: usize) -> Vec<Vec<u8>> {
    let mut rng = Rng(7);
    let mut chunk = || (0..CHUNK).map(|_| rng.below(256) as u8).collect();
    (0..count).map(|_| chunk()).collect()
}

#[test]
fn compacting_gives_the_space_of_removed_chunks_back() {
    #[cfg(feature = "_ffi")]
    let _blosc2 = common::Blosc2::new();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("frame");
    let mut chunks = noise(2000);
    create(&path, false, &chunks);
    let mut schunk = Schunk::open(path.to_str().unwrap()).unwrap();
    let old = Schunk::open(path.to_str().unwrap()).unwrap();
    let old_chunks = chunks.clone();
    for _ in 0..1500 {
        schunk.delete_chunk(100).unwrap();
        chunks.remove(100);
    }
    let needed = 500 * (CHUNK as u64 + 40);
    assert!(size_of(&path) > 3 * needed);
    // The space of chunks that `old` can still read is not given back.
    schunk.compact(u64::MAX).unwrap();
    assert!(chunks_of(&old) == old_chunks);
    drop(old);
    let step = schunk.compact(20_000).unwrap();
    assert!(step.moved <= 40_000 && !step.done, "{step:?}");
    assert!(chunks_of(&schunk) == chunks);
    let before = size_of(&path);
    let rest = schunk.compact(u64::MAX).unwrap();
    assert!(rest.done && rest.moved > 0, "{rest:?}");
    let after = size_of(&path);
    assert!(after < before && after < needed + needed / 10, "{after}");
    let again = schunk.compact(u64::MAX).unwrap();
    assert!(again.done && again.moved == 0, "{again:?}");
    assert!(chunks_of(&schunk) == chunks);
    // It can still be changed.
    schunk.append_buffer(&old_chunks[500]).unwrap();
    chunks.push(old_chunks[500].clone());
    assert!(chunks_of(&schunk) == chunks);
    drop(schunk);
    assert!(chunks_of(&Schunk::open(path.to_str().unwrap()).unwrap()) == chunks);
    #[cfg(feature = "_ffi")]
    check_with_c(&path, &chunks);
}

#[test]
fn large_updates_leave_no_gaps() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("frame");
    let mut chunks = noise(1000);
    create(&path, false, &chunks);
    let whole = size_of(&path);
    let mut schunk = Schunk::open(path.to_str().unwrap()).unwrap();
    schunk.begin_updates().unwrap();
    for (idx, chunk) in noise(1300).into_iter().skip(1000).enumerate() {
        schunk.update_buffer((idx * 3) as i64, &chunk).unwrap();
        chunks[idx * 3] = chunk;
    }
    schunk.end_updates().unwrap();
    assert!(size_of(&path) < whole + whole / 10, "{}", size_of(&path));
    assert!(chunks_of(&schunk) == chunks);
}

#[test]
fn there_is_nothing_to_compact_without_a_contiguous_file() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("frame");
    let chunks = noise(20);
    create(&path, true, &chunks);
    let mut schunk = Schunk::open(path.to_str().unwrap()).unwrap();
    schunk.delete_chunk(0).unwrap();
    let mut in_memory = schunk.copy_schunk().unwrap();
    for schunk in [&mut schunk, &mut in_memory] {
        let compacted = schunk.compact(u64::MAX).unwrap();
        assert!(compacted.done && compacted.moved == 0);
        assert!(chunks_of(schunk) == chunks[1..]);
    }
}

#[test]
fn compacting_an_array_and_writing_what_waits() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("array");
    let meta = B2ndMeta::new(vec![4000], vec![100], vec![50], "<i4", 0).unwrap();
    let array = B2ndArray::zeros(meta, cparams(4), DParams::default()).unwrap();
    array.save(&path).unwrap();
    let mut array = B2ndArray::open(&path).unwrap();
    let data = noise(20).concat();
    array.set_slice(&[0], &[4000], &data).unwrap();
    array.begin_updates().unwrap();
    array.resize(vec![1000]).unwrap();
    // This writes what waits.
    array.compact(u64::MAX).unwrap();
    assert!(B2ndArray::open(&path).unwrap().shape() == [1000]);
    assert!(size_of(&path) < 6000, "{}", size_of(&path));
    array.end_updates().unwrap();
    assert!(array.get_slice(&[0], &[1000]).unwrap() == data[..4000]);
}

/// Saving and copying have the changes that are not written yet.
#[test]
fn copies_have_changes_that_wait() {
    let dir = tempfile::tempdir().unwrap();
    for is_sparse in [false, true] {
        let path = dir.path().join(format!("frame {is_sparse}"));
        let mut chunks = noise(5);
        create(&path, is_sparse, &chunks[..4]);
        let mut schunk = Schunk::open(path.to_str().unwrap()).unwrap();
        schunk.begin_updates().unwrap();
        schunk.append_buffer(&chunks[4]).unwrap();
        schunk.delete_chunk(1).unwrap();
        chunks.remove(1);
        assert!(chunks_of(&schunk.copy_schunk().unwrap()) == chunks);
        assert!(chunks_of(&schunk.clone()) == chunks);
        let saved = dir.path().join(format!("saved {is_sparse}"));
        schunk.to_file(saved.to_str().unwrap()).unwrap();
        assert!(chunks_of(&Schunk::open(saved.to_str().unwrap()).unwrap()) == chunks);
        schunk.end_updates().unwrap();
        assert!(chunks_of(&schunk) == chunks);
        assert!(chunks_of(&Schunk::open(path.to_str().unwrap()).unwrap()) == chunks);
    }
}

/// Also if the file cannot be read then, the updates are over.
#[test]
fn updates_end_with_an_error_too() {
    let dir = tempfile::tempdir().unwrap();
    for (is_sparse, is_written) in [(false, false), (false, true), (true, false), (true, true)] {
        let path = dir.path().join(format!("frame{is_sparse}{is_written}"));
        let away = dir.path().join("away");
        let mut rng = Rng(9);
        let mut chunks: Vec<_> = (0..5).map(|_| rng.chunk()).collect();
        create(&path, is_sparse, &chunks);
        let mut schunk = Schunk::open(&path).unwrap();
        schunk.begin_updates().unwrap();
        let new = rng.chunk();
        schunk.append_buffer(&new).unwrap();
        if is_written {
            schunk.compact(1).unwrap();
            chunks.push(new);
        }
        std::fs::rename(&path, &away).unwrap();
        let result = schunk.end_updates();
        std::fs::rename(&away, &path).unwrap();
        match is_written {
            true => result.unwrap(),
            false => {
                let err = result.unwrap_err();
                assert!(matches!(err, Error::UpdatesLost(_)), "{err:?}");
            }
        }
        let err = schunk.end_updates().unwrap_err();
        assert!(matches!(err, Error::NotAllowed(_)), "{err:?}");
        assert!(chunks_of(&schunk) == chunks);
        chunks.push(rng.chunk());
        schunk.append_buffer(&chunks[chunks.len() - 1]).unwrap();
        assert!(chunks_of(&Schunk::open(&path).unwrap()) == chunks);
    }
}

#[test]
fn the_own_frame_is_not_replaced_during_updates() {
    let dir = tempfile::tempdir().unwrap();
    for (is_sparse, locking) in [(false, false), (false, true), (true, false), (true, true)] {
        let path = dir.path().join(format!("frame{is_sparse}{locking}"));
        let mut rng = Rng(10);
        let mut chunks: Vec<_> = (0..5).map(|_| rng.chunk()).collect();
        create(&path, is_sparse, &chunks);
        let mut schunk = Schunk::open_with(&path, 0, StdioParams { locking }).unwrap();
        schunk.begin_updates().unwrap();
        chunks[0] = rng.chunk();
        schunk.update_buffer(0, &chunks[0]).unwrap();
        let err = schunk.save(&path).unwrap_err();
        assert!(matches!(err, Error::NotAllowed(_)), "{err:?}");
        schunk.save(dir.path().join("copy")).unwrap();
        chunks[1] = rng.chunk();
        schunk.update_buffer(1, &chunks[1]).unwrap();
        schunk.end_updates().unwrap();
        assert!(chunks_of(&Schunk::open(&path).unwrap()) == chunks);
        schunk.save(&path).unwrap();
        assert!(chunks_of(&Schunk::open(&path).unwrap()) == chunks);
        let copy = dir.path().join("copy");
        match is_sparse {
            true => std::fs::remove_dir_all(copy).unwrap(),
            false => std::fs::remove_file(copy).unwrap(),
        }
    }
}
