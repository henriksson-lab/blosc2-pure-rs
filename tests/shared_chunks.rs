//! Locking and update rules of the chunks that a B2ND array shares with its views.

use blosc2_pure_rs::compress::{CParams, DParams, PostfilterParams, PrefilterParams};
use blosc2_pure_rs::Error;
use blosc2_pure_rs::{B2ndArray, B2ndMeta, Schunk};
use rayon::prelude::*;
use std::fs::OpenOptions;
use std::io::Write;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Barrier, Mutex, OnceLock};
use std::time::Duration;

const NCHUNKS: usize = 8;
const CHUNK_ITEMS: usize = 16 * 1024;

fn meta() -> B2ndMeta {
    B2ndMeta::new(
        vec![(NCHUNKS * CHUNK_ITEMS) as i64],
        vec![CHUNK_ITEMS as i32],
        vec![1024],
        "<i4",
        0,
    )
    .unwrap()
}

fn cparams() -> CParams {
    CParams {
        typesize: 4,
        ..Default::default()
    }
}

fn data() -> Vec<u8> {
    (0..NCHUNKS * CHUNK_ITEMS * 4)
        .map(|i| ((i * 7919) >> 5) as u8)
        .collect()
}

fn array(nthreads: i16) -> B2ndArray {
    let dparams = DParams {
        nthreads,
        ..Default::default()
    };
    B2ndArray::from_dense_buffer(meta(), &data(), cparams(), dparams).unwrap()
}

/// Fail instead of hanging the test run.
fn no_deadlock(test: impl FnOnce() + Send + 'static) {
    let (done, wait) = std::sync::mpsc::channel();
    let worker = std::thread::spawn(move || {
        test();
        let _ = done.send(());
    });
    match wait.recv_timeout(Duration::from_secs(60)) {
        Err(std::sync::mpsc::RecvTimeoutError::Timeout) => panic!("deadlock"),
        _ => worker.join().unwrap(),
    }
}

#[test]
fn array_can_be_read_from_a_rayon_pool() {
    no_deadlock(|| {
        let array = array(4);
        let expected = data();
        // A thread that waits for the pool of the library steals further items of
        // this loop, each on top of the last one, so the stack has to be large.
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(4)
            .stack_size(1 << 30)
            .build()
            .unwrap();
        pool.install(|| {
            (0..1000usize).into_par_iter().for_each(|i| {
                let idx = i % NCHUNKS;
                let expected = &expected[idx * CHUNK_ITEMS * 4..][..CHUNK_ITEMS * 4];
                if i % 2 == 0 {
                    let chunk = array.schunk.decompress_chunk(idx as i64).unwrap();
                    assert!(chunk == expected);
                } else {
                    let mut chunk = vec![0u8; CHUNK_ITEMS * 4];
                    array
                        .schunk
                        .decompress_chunk_into(idx as i64, &mut chunk)
                        .unwrap();
                    assert!(chunk == expected);
                }
            })
        });
    });
}

#[test]
fn postfilter_can_use_the_array_it_runs_for() {
    static ARRAY: OnceLock<B2ndArray> = OnceLock::new();
    fn postfilter(params: &mut PostfilterParams) -> i32 {
        params.output.copy_from_slice(params.input);
        let array = ARRAY.get().unwrap();
        params.output[0] = array.schunk.nchunks() as u8;
        0
    }
    no_deadlock(|| {
        let mut array = array(1);
        array.schunk.dparams.postfilter = Some(postfilter);
        let array = ARRAY.get_or_init(|| array);
        assert_eq!(array.schunk.decompress_chunk(0).unwrap()[0], NCHUNKS as u8);
    });
}

#[test]
fn array_survives_a_panicking_postfilter() {
    fn postfilter(params: &mut PostfilterParams) -> i32 {
        params.output.copy_from_slice(params.input);
        assert_ne!(params.nchunk, 0, "callback panic");
        0
    }
    let mut array = array(1);
    array.schunk.dparams.postfilter = Some(postfilter);
    let mut chunk = vec![0u8; CHUNK_ITEMS * 4];
    assert!(catch_unwind(AssertUnwindSafe(|| array.schunk.decompress_chunk(0))).is_err());
    assert!(catch_unwind(AssertUnwindSafe(|| {
        array.schunk.decompress_chunk_into(0, &mut chunk)
    }))
    .is_err());
    assert_eq!(
        array.schunk.decompress_chunk(1).unwrap(),
        data()[CHUNK_ITEMS * 4..][..CHUNK_ITEMS * 4]
    );
}

#[test]
fn concurrent_writes_through_views_are_all_kept() {
    const WRITERS: usize = 4;
    const ROUNDS: usize = 24;
    let array = array(1);
    let mut views: Vec<_> = (0..WRITERS)
        .map(|_| array.expand_dims_view(&[false, true]).unwrap())
        .collect();
    let start = Barrier::new(WRITERS);
    std::thread::scope(|scope| {
        for (writer, view) in views.iter_mut().enumerate() {
            let start = &start;
            scope.spawn(move || {
                start.wait();
                for round in 0..ROUNDS {
                    // Neighbouring items: writers mostly meet in the same chunk.
                    let item = (round * 5000 + writer) as i64;
                    let value = ((writer + 1) * 1000 + round) as i32;
                    view.set_slice(&[item, 0], &[item + 1, 1], &value.to_le_bytes())
                        .unwrap();
                }
            });
        }
    });
    let mut expected = data();
    for writer in 0..WRITERS {
        for round in 0..ROUNDS {
            let item = round * 5000 + writer;
            let value = ((writer + 1) * 1000 + round) as i32;
            expected[item * 4..][..4].copy_from_slice(&value.to_le_bytes());
        }
    }
    assert!(array.to_dense_buffer().unwrap() == expected);
}

/// An array in a file, together with something that does not belong to it: other
/// frames around a contiguous one, or a file in the directory of a sparse one.
struct ArrayFile {
    path: PathBuf,
    /// Another frame, unless the array is stored in a sparse directory.
    neighbour: Option<Vec<u8>>,
}

impl ArrayFile {
    fn create(dir: &Path, sparse: bool) -> Self {
        static COUNT: AtomicUsize = AtomicUsize::new(0);
        let path = dir.join(format!("array{}", COUNT.fetch_add(1, Ordering::SeqCst)));
        let source = array(1);
        if sparse {
            source.save_sframe(&path).unwrap();
            assert!(path.is_dir());
            std::fs::write(path.join("notes.txt"), "foreign").unwrap();
            return Self {
                path,
                neighbour: None,
            };
        }
        let mut neighbour = Schunk::new(cparams(), DParams::default());
        neighbour.append_buffer(&data()[..4000]).unwrap();
        let neighbour = neighbour.to_contiguous_frame().unwrap();
        std::fs::write(&path, &neighbour).unwrap();
        source.save_append(&path).unwrap();
        let mut file = OpenOptions::new().append(true).open(&path).unwrap();
        file.write_all(&neighbour).unwrap();
        Self {
            path,
            neighbour: Some(neighbour),
        }
    }

    fn both(dir: &Path) -> [Self; 2] {
        [Self::create(dir, false), Self::create(dir, true)]
    }

    fn open(&self) -> B2ndArray {
        let offset = self.neighbour.as_ref().map_or(0, Vec::len);
        B2ndArray::open_frame_at(&self.path, offset as u64).unwrap()
    }

    /// The file holds just what `array` holds in memory, and all foreign data.
    fn assert_matches(&self, array: &B2ndArray) {
        let stored = self.open();
        assert_eq!(stored.meta, array.meta);
        assert!(chunks_of(&stored) == chunks_of(array), "{:?}", self.path);
        assert_eq!(stored.schunk.vlmetalayers, array.schunk.vlmetalayers);
        self.assert_foreign_data_kept();
    }

    fn assert_foreign_data_kept(&self) {
        let Some(neighbour) = &self.neighbour else {
            let notes = std::fs::read(self.path.join("notes.txt")).unwrap();
            assert_eq!(notes, b"foreign");
            return;
        };
        let file = std::fs::read(&self.path).unwrap();
        let frame_len = self.open().schunk.frame_len().unwrap() as usize;
        assert!(file.starts_with(neighbour));
        assert!(file[neighbour.len() + frame_len..] == neighbour[..]);
    }
}

fn chunks_of(array: &B2ndArray) -> Vec<Vec<u8>> {
    (0..array.schunk.nchunks())
        .map(|idx| array.schunk.decompress_chunk(idx).unwrap())
        .collect()
}

fn column_view(array: &B2ndArray) -> B2ndArray {
    array.expand_dims_view(&[false, true]).unwrap()
}

fn set_item(view: &mut B2ndArray, item: usize, value: i32) -> Result<(), Error> {
    let item = item as i64;
    view.set_slice(&[item, 0], &[item + 1, 1], &value.to_le_bytes())
}

fn item(array: &B2ndArray, item: usize) -> i32 {
    let chunk = array.schunk.decompress_chunk((item / CHUNK_ITEMS) as i64);
    let bytes = &chunk.unwrap()[item % CHUNK_ITEMS * 4..][..4];
    i32::from_le_bytes(bytes.try_into().unwrap())
}

/// Different pseudo-random data for every seed, so that frames change their size.
fn chunk_data(seed: usize) -> Vec<u8> {
    let mut state = seed as u64 * 2 + 1;
    let noise = seed % 3 * 5000;
    (0..CHUNK_ITEMS * 4)
        .map(|i| {
            state = state.wrapping_mul(6364136223846793005).wrapping_add(99);
            [seed as u8, (state >> 33) as u8][usize::from(i < noise)]
        })
        .collect()
}

#[test]
fn callback_gets_an_error_when_it_writes_to_the_array_being_changed() {
    static VIEW: Mutex<Option<B2ndArray>> = Mutex::new(None);
    static CALLS: AtomicUsize = AtomicUsize::new(0);
    fn prefilter(params: &mut PrefilterParams) -> i32 {
        params.output.copy_from_slice(params.input);
        CALLS.fetch_add(1, Ordering::SeqCst);
        let mut view = VIEW.lock().unwrap();
        let view = view.as_mut().unwrap();
        for result in [
            set_item(view, 2, 222),
            view.schunk.update_buffer(0, &[0; 4]).map(|_| ()),
            view.schunk.delete_chunk(0).map(|_| ()),
        ] {
            assert!(result
                .unwrap_err()
                .to_string()
                .contains("array is being changed"));
        }
        // Reading is fine and gives the chunks from before the write.
        let old = i32::from_le_bytes(data()[4..8].try_into().unwrap());
        assert_eq!(item(view, 1), old);
        0
    }
    no_deadlock(|| {
        let dir = tempfile::tempdir().unwrap();
        for file in ArrayFile::both(dir.path()) {
            // With 4 threads, callbacks run in the pool of the library.
            for nthreads in [1, 4] {
                let mut array = file.open();
                array.set_slice(&[0], &[4], &data()[..16]).unwrap();
                *VIEW.lock().unwrap() = Some(column_view(&array));
                array.schunk.cparams.prefilter = Some(prefilter);
                array.schunk.cparams.nthreads = nthreads;
                CALLS.store(0, Ordering::SeqCst);
                array.schunk.update_buffer(0, &chunk_data(1)).unwrap();
                // Once for each block: the write is never repeated.
                assert_eq!(CALLS.load(Ordering::SeqCst), CHUNK_ITEMS / 1024);
                file.assert_matches(&array);
                let mut view = VIEW.lock().unwrap().take().unwrap();
                assert!(chunks_of(&view) == chunks_of(&array));
                set_item(&mut view, 2, 222).unwrap();
                assert_eq!(item(&array, 2), 222);
                file.assert_matches(&array);
            }
        }
    });
}

#[test]
fn callbacks_that_write_to_each_others_arrays_do_not_deadlock() {
    static VIEWS: [Mutex<Option<B2ndArray>>; 2] = [Mutex::new(None), Mutex::new(None)];
    static BOTH_WRITING: Barrier = Barrier::new(2);
    static BOTH_REFUSED: Barrier = Barrier::new(2);
    fn write_other(params: &mut PrefilterParams, other: usize) -> i32 {
        params.output.copy_from_slice(params.input);
        if params.nblock == 0 {
            BOTH_WRITING.wait();
            let result = set_item(VIEWS[other].lock().unwrap().as_mut().unwrap(), 0, 5);
            BOTH_REFUSED.wait();
            assert!(result.unwrap_err().to_string().contains("being changed"));
        }
        0
    }
    no_deadlock(|| {
        for nthreads in [1, 4] {
            std::thread::scope(|scope| {
                for idx in 0..2 {
                    let mut array = array(1);
                    array.schunk.cparams.nthreads = nthreads;
                    array.schunk.cparams.prefilter = Some(match idx {
                        0 => |params| write_other(params, 1),
                        _ => |params| write_other(params, 0),
                    });
                    *VIEWS[idx].lock().unwrap() = Some(column_view(&array));
                    scope.spawn(move || {
                        array.schunk.update_buffer(3, &chunk_data(1)).unwrap();
                    });
                }
            });
        }
    });
}

#[test]
fn views_can_be_written_from_a_rayon_pool() {
    no_deadlock(|| {
        const WRITES: usize = 80;
        let mut array = array(4);
        array.schunk.cparams.nthreads = 4;
        let views: Vec<_> = (0..WRITES).map(|_| column_view(&array)).collect();
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(4)
            .build()
            .unwrap();
        std::thread::scope(|scope| {
            // The workers all wait for this one again and again.
            scope.spawn(|| {
                for value in 0..50 {
                    let bytes = i32::to_le_bytes(value);
                    array.set_slice(&[7], &[8], &bytes).unwrap();
                }
            });
            pool.install(|| {
                views.into_par_iter().enumerate().for_each(|(i, mut view)| {
                    set_item(&mut view, 100 + i, i as i32).unwrap();
                })
            });
        });
        assert_eq!(item(&array, 7), 49);
        for i in 0..WRITES {
            assert_eq!(item(&array, 100 + i), i as i32);
        }
    });
}

#[test]
fn long_write_is_not_held_up_by_many_short_ones() {
    no_deadlock(|| {
        let mut array = array(1);
        let mut view = column_view(&array);
        let done = AtomicBool::new(false);
        std::thread::scope(|scope| {
            scope.spawn(|| {
                while !done.load(Ordering::SeqCst) {
                    set_item(&mut view, 5, 1).unwrap();
                }
            });
            let len = (NCHUNKS * CHUNK_ITEMS) as i64;
            for _ in 0..5 {
                array.set_slice(&[0], &[len], &data()).unwrap();
            }
            done.store(true, Ordering::SeqCst);
        });
    });
}

#[test]
fn concurrent_changes_of_a_file_are_all_kept() {
    let dir = tempfile::tempdir().unwrap();
    for file in ArrayFile::both(dir.path()) {
        for round in 0..8 {
            let mut array = file.open();
            let mut views = [column_view(&array), column_view(&array)];
            let start = Barrier::new(3);
            std::thread::scope(|scope| {
                for (writer, view) in views.iter_mut().enumerate() {
                    let start = &start;
                    scope.spawn(move || {
                        start.wait();
                        for i in 0..3 {
                            // Next to each other, and in the chunk replaced below.
                            set_item(view, 10 + writer, round * 10 + i).unwrap();
                            let chunk = chunk_data(round as usize + writer + i as usize);
                            let idx = 3 + writer as i64;
                            view.schunk.update_buffer(idx, &chunk).unwrap();
                        }
                    });
                }
                start.wait();
                let name = format!("round{round}");
                array.schunk.add_vlmetalayer(&name, b"new").unwrap();
                let new_chunk = chunk_data(round as usize);
                array.schunk.update_buffer(1, &new_chunk).unwrap();
                array.schunk.update_vlmetalayer(&name, b"newer").unwrap();
                let value = round.to_le_bytes();
                array.set_slice(&[12], &[13], &value).unwrap();
            });
            assert_eq!(item(&array, 10), round * 10 + 2);
            assert_eq!(item(&array, 11), round * 10 + 2);
            assert_eq!(item(&array, 12), round);
            let chunks = chunks_of(&array);
            for (idx, seed) in [(1, 0), (3, 2), (4, 3)] {
                assert!(chunks[idx] == chunk_data(round as usize + seed));
            }
            assert_eq!(array.schunk.vlmetalayers.len(), round as usize + 1);
            file.assert_matches(&array);
        }
    }
}

#[test]
fn reordering_while_a_view_writes_keeps_every_chunk() {
    let order: Vec<i64> = (1..NCHUNKS as i64).chain([0]).collect();
    let run = |mut array: B2ndArray, file: Option<&ArrayFile>| {
        let before = chunks_of(&array);
        let mut view = column_view(&array);
        let start = Barrier::new(2);
        let written = std::thread::scope(|scope| {
            let writer = scope.spawn(|| {
                start.wait();
                let idx = (0..NCHUNKS).find(|&idx| {
                    let result = set_item(&mut view, idx * CHUNK_ITEMS, -1);
                    result.is_err_and(|err| {
                        assert!(err.to_string().contains("outdated"), "{err}");
                        true
                    })
                });
                idx.unwrap_or(NCHUNKS)
            });
            start.wait();
            std::thread::yield_now();
            array.schunk.reorder_chunks(&order).unwrap();
            writer.join().unwrap()
        });
        let mut expected = before;
        for chunk in &mut expected[..written] {
            chunk[..4].copy_from_slice(&(-1i32).to_le_bytes());
        }
        expected.rotate_left(1);
        assert!(chunks_of(&array) == expected);
        if let Some(file) = file {
            file.assert_matches(&array);
        }
    };
    for _ in 0..40 {
        run(array(1), None);
    }
    let dir = tempfile::tempdir().unwrap();
    for file in ArrayFile::both(dir.path()) {
        for _ in 0..8 {
            run(file.open(), Some(&file));
        }
    }
}

#[test]
fn resizing_while_a_view_writes_keeps_every_item() {
    const ITEMS: i64 = (NCHUNKS * CHUNK_ITEMS) as i64;
    let run = |mut array: B2ndArray, file: Option<&ArrayFile>| {
        let mut expected = array.to_dense_buffer().unwrap();
        let new_chunk = chunk_data(1);
        let mut view = column_view(&array);
        let start = Barrier::new(2);
        let written = std::thread::scope(|scope| {
            let writer = scope.spawn(|| {
                start.wait();
                let failed = (0..NCHUNKS).find(|&idx| {
                    let result = set_item(&mut view, idx * CHUNK_ITEMS, -1);
                    result.is_err_and(|err| {
                        assert!(err.to_string().contains("outdated"), "{err}");
                        true
                    })
                });
                failed.unwrap_or(NCHUNKS)
            });
            start.wait();
            // The first two keep the number of chunks, and with it the view.
            array.resize(vec![ITEMS - 9]).unwrap();
            array.resize(vec![ITEMS]).unwrap();
            array
                .insert(0, CHUNK_ITEMS as i64, &[CHUNK_ITEMS as i64], &new_chunk)
                .unwrap();
            writer.join().unwrap()
        });
        let len = expected.len();
        expected[len - 36..].fill(0);
        for idx in 0..written {
            expected[idx * CHUNK_ITEMS * 4..][..4].copy_from_slice(&(-1i32).to_le_bytes());
        }
        let at = CHUNK_ITEMS * 4;
        expected.splice(at..at, new_chunk.iter().copied());
        assert!(array.to_dense_buffer().unwrap() == expected);
        if let Some(file) = file {
            file.assert_matches(&array);
            array
                .delete(0, CHUNK_ITEMS as i64, CHUNK_ITEMS as i64)
                .unwrap();
            file.assert_matches(&array);
        }
    };
    for _ in 0..40 {
        run(array(1), None);
    }
    let dir = tempfile::tempdir().unwrap();
    for file in ArrayFile::both(dir.path()) {
        for _ in 0..8 {
            run(file.open(), Some(&file));
        }
    }
}

#[test]
fn view_of_a_file_cannot_change_its_chunk_layout() {
    let dir = tempfile::tempdir().unwrap();
    for file in ArrayFile::both(dir.path()) {
        let mut array = file.open();
        let mut view = column_view(&array);
        let mut order: Vec<i64> = (0..NCHUNKS as i64).collect();
        order.swap(0, 1);
        assert!(view.schunk.reorder_chunks(&order).is_err());
        assert!(view.schunk.delete_chunk(0).is_err());
        assert!(view.schunk.append_buffer(&chunk_data(0)).is_err());
        set_item(&mut view, 0, 1).unwrap();
        assert_eq!(view.schunk.nchunks() as usize, NCHUNKS);
        file.assert_matches(&array);

        // Once the array did so, its old views leave the file alone.
        array.schunk.reorder_chunks(&order).unwrap();
        assert!(set_item(&mut view, 0, 2)
            .unwrap_err()
            .to_string()
            .contains("outdated"));
        assert_eq!(item(&array, CHUNK_ITEMS), 1);
        file.assert_matches(&array);
    }
}

#[test]
fn failing_write_leaves_the_file_and_other_writes_alone() {
    static PANIC: AtomicBool = AtomicBool::new(false);
    fn prefilter(params: &mut PrefilterParams) -> i32 {
        params.output.copy_from_slice(params.input);
        if params.nchunk != 1 {
            return 0;
        }
        // Give the other writer time to queue up.
        std::thread::sleep(Duration::from_millis(2));
        assert!(!PANIC.load(Ordering::SeqCst), "callback panic");
        -1
    }
    let dir = tempfile::tempdir().unwrap();
    let zeros = vec![0; 2 * CHUNK_ITEMS * 4];
    for file in ArrayFile::both(dir.path()) {
        for round in 0..6 {
            PANIC.store(round % 2 == 0, Ordering::SeqCst);
            let mut array = file.open();
            let mut expected = array.to_dense_buffer().unwrap();
            expected[..4].copy_from_slice(&i32::to_le_bytes(round));
            let mut view = column_view(&array);
            array.schunk.cparams.prefilter = Some(prefilter);
            let start = Barrier::new(2);
            std::thread::scope(|scope| {
                scope.spawn(|| {
                    start.wait();
                    set_item(&mut view, 0, round).unwrap();
                });
                start.wait();
                // The first chunk succeeds, the second one fails.
                let end = 2 * CHUNK_ITEMS as i64;
                let set_slice = || array.set_slice(&[0], &[end], &zeros);
                let result = catch_unwind(AssertUnwindSafe(set_slice));
                assert!(!matches!(result, Ok(Ok(()))));
                let update = || array.schunk.update_buffer(1, &chunk_data(1));
                let result = catch_unwind(AssertUnwindSafe(update));
                assert!(!matches!(result, Ok(Ok(_))));
            });
            assert!(array.to_dense_buffer().unwrap() == expected);
            assert!(view.to_dense_buffer().unwrap() == expected);
            file.assert_matches(&array);
        }
    }
}

/// Nothing else in the file may suffer. In a sparse frame whoever writes last wins, and a
/// contiguous one gets all changes.
#[test]
fn arrays_opened_separately_from_one_file_keep_foreign_data() {
    let dir = tempfile::tempdir().unwrap();
    for file in ArrayFile::both(dir.path()) {
        for round in 0..8 {
            let mut arrays = [file.open(), file.open(), file.open()];
            let start = Barrier::new(arrays.len());
            std::thread::scope(|scope| {
                for (writer, array) in arrays.iter_mut().enumerate() {
                    let start = &start;
                    scope.spawn(move || {
                        start.wait();
                        for i in 0..4 {
                            let chunk = chunk_data(round + writer + i);
                            array.schunk.update_buffer(writer as i64, &chunk).unwrap();
                        }
                    });
                }
            });
            let stored = chunks_of(&file.open());
            assert!(arrays.iter().any(|array| chunks_of(array) == stored));
            if !file.path.is_dir() {
                for (writer, chunk) in stored.iter().take(arrays.len()).enumerate() {
                    assert!(*chunk == chunk_data(round + writer + 3));
                }
            }
            file.assert_foreign_data_kept();
        }
    }
}

#[test]
fn panicking_write_changes_nothing_and_keeps_views_connected() {
    static ARMED: AtomicBool = AtomicBool::new(true);
    fn prefilter(params: &mut PrefilterParams) -> i32 {
        params.output.copy_from_slice(params.input);
        if ARMED.load(Ordering::SeqCst) {
            assert_ne!(params.nchunk, 1, "callback panic");
        }
        0
    }
    let mut array = array(1);
    let view = array.expand_dims_view(&[false, true]).unwrap();
    array.schunk.cparams.prefilter = Some(prefilter);
    let len = (2 * CHUNK_ITEMS) as i64;
    let ones = vec![1u8; 2 * CHUNK_ITEMS * 4];

    assert!(catch_unwind(AssertUnwindSafe(|| array.set_slice(&[0], &[len], &ones))).is_err());
    assert!(array.to_dense_buffer().unwrap() == data());
    assert!(view.to_dense_buffer().unwrap() == data());

    ARMED.store(false, Ordering::SeqCst);
    array.set_slice(&[0], &[len], &ones).unwrap();
    assert!(view.to_dense_buffer().unwrap()[..ones.len()] == ones);
}

#[test]
fn views_are_outdated_once_the_array_changes_its_chunk_layout() {
    let grid = |shape: &[i64]| B2ndMeta::new(shape.to_vec(), vec![2, 2], vec![2, 2], "|u1", 0);
    let values: Vec<u8> = (1..=16).collect();
    let create = || {
        let cparams = CParams {
            typesize: 1,
            ..Default::default()
        };
        B2ndArray::from_dense_buffer(grid(&[4, 4]).unwrap(), &values, cparams, DParams::default())
            .unwrap()
    };
    let changes: [fn(&mut B2ndArray); 6] = [
        |array| array.resize(vec![4, 6]).unwrap(),
        |array| array.resize(vec![2, 4]).unwrap(),
        // No chunk comes or goes, but views would still have the old shape.
        |array| array.resize(vec![4, 3]).unwrap(),
        |array| {
            array.resize(vec![2, 4]).unwrap();
            array.resize(vec![2, 8]).unwrap();
        },
        |array| array.schunk.reorder_chunks(&[1, 0, 2, 3]).unwrap(),
        |array| {
            array.schunk.delete_chunk(3).unwrap();
        },
    ];
    for (idx, change) in changes.iter().enumerate() {
        let mut array = create();
        let mut view = array.expand_dims_view(&[true, false, false]).unwrap();
        change(&mut array);
        let after = array.to_dense_buffer();
        for result in [
            view.to_dense_buffer(),
            view.get_slice(&[0, 0, 0], &[1, 1, 1]),
            view.select_orthogonal(&[vec![0], vec![0], vec![0]]),
            view.schunk.decompress_chunk(0),
            view.set_slice(&[0, 0, 0], &[1, 1, 1], &[99])
                .map(|_| vec![]),
            view.schunk.update_buffer(0, &[0; 4]).map(|_| vec![]),
            view.squeeze_view().map(|_| vec![]),
        ] {
            assert!(
                result.unwrap_err().to_string().contains("outdated"),
                "change {idx}"
            );
        }
        assert_eq!(array.to_dense_buffer(), after);
        // What a view was based on can still be saved or cloned.
        assert_eq!(view.clone().to_dense_buffer().unwrap(), values);
        let frame = view.to_contiguous_frame().unwrap();
        let saved = B2ndArray::from_contiguous_frame(&frame).unwrap();
        assert_eq!(saved.to_dense_buffer().unwrap(), values);
        // New views are fine.
        if after.is_ok() {
            let view = array.expand_dims_view(&[true, false, false]).unwrap();
            assert_eq!(view.to_dense_buffer(), after);
        }
    }

    // A resize to the same shape changes nothing, so the view stays valid.
    let mut array = create();
    let view = array.expand_dims_view(&[true, false, false]).unwrap();
    array.resize(vec![4, 4]).unwrap();
    assert!(view.to_dense_buffer().is_ok());

    // A resized view becomes an array of its own.
    let array = create();
    let mut view = array.expand_dims_view(&[true, false, false]).unwrap();
    view.resize(vec![1, 4, 6]).unwrap();
    view.set_slice(&[0, 0, 0], &[1, 1, 1], &[99]).unwrap();
    assert_eq!(view.get_slice(&[0, 0, 0], &[1, 1, 1]).unwrap(), [99]);
    assert_eq!(array.to_dense_buffer().unwrap(), values);
}

#[test]
fn outdated_view_of_a_file_cannot_be_resized_to_its_old_shape() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("array");
    let meta = B2ndMeta::new(vec![4], vec![2], vec![2], "|u1", 0).unwrap();
    let cparams = CParams {
        typesize: 1,
        ..Default::default()
    };
    B2ndArray::from_dense_buffer(meta, &[1, 2, 3, 4], cparams, DParams::default())
        .unwrap()
        .save(&path)
        .unwrap();
    let mut array = B2ndArray::open(&path).unwrap();
    let mut view = array.expand_dims_view(&[true, false]).unwrap();
    view.resize(vec![1, 4]).unwrap();
    array.resize(vec![6]).unwrap();
    let err = view.resize(vec![1, 4]).unwrap_err();
    assert!(err.to_string().contains("outdated"), "{err}");
}

/// A view with the old shape would clear new items as if they were padding.
#[test]
fn views_cannot_clear_items_added_within_a_chunk() {
    let dir = tempfile::tempdir().unwrap();
    for attached in [false, true] {
        let meta = B2ndMeta::new(vec![3], vec![4], vec![2], "|u1", 0).unwrap();
        let cparams = CParams {
            typesize: 1,
            ..Default::default()
        };
        let mut array =
            B2ndArray::from_dense_buffer(meta, &[1, 2, 3], cparams, DParams::default()).unwrap();
        if attached {
            let path = dir.path().join("array");
            array.save(&path).unwrap();
            array = B2ndArray::open(&path).unwrap();
        }
        let mut view = array.expand_dims_view(&[true, false]).unwrap();
        array.resize(vec![4]).unwrap();
        array.set_slice(&[3], &[4], &[99]).unwrap();
        let result = view.set_slice(&[0, 0], &[1, 3], &[7, 8, 9]);
        assert!(result.unwrap_err().to_string().contains("outdated"));
        assert_eq!(array.to_dense_buffer().unwrap(), [1, 2, 3, 99]);
    }

    // The other way round, the view becomes an array of its own.
    let meta = B2ndMeta::new(vec![3], vec![4], vec![2], "|u1", 0).unwrap();
    let cparams = CParams {
        typesize: 1,
        ..Default::default()
    };
    let mut array =
        B2ndArray::from_dense_buffer(meta, &[1, 2, 3], cparams, DParams::default()).unwrap();
    let mut view = array.expand_dims_view(&[true, false]).unwrap();
    view.resize(vec![1, 4]).unwrap();
    view.set_slice(&[0, 3], &[1, 4], &[99]).unwrap();
    array.set_slice(&[0], &[3], &[7, 8, 9]).unwrap();
    assert_eq!(view.to_dense_buffer().unwrap(), [1, 2, 3, 99]);
}

/// With work proportional to the whole array for every chunk, this takes
/// hundreds of times as long as reading the chunks of a plain schunk.
#[test]
fn time_to_read_or_write_an_array_is_linear_in_its_size() {
    const CHUNKS: usize = 2048;
    const CHUNK_BYTES: usize = 16 * 1024;
    let mut state = 88172645463325252u64;
    let data: Vec<u8> = (0..CHUNKS * CHUNK_BYTES)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state as u8
        })
        .collect();
    // Large items, since every item costs time as well.
    const ITEM: usize = 128;
    let len = (data.len() / ITEM) as i64;
    let chunk = (CHUNK_BYTES / ITEM) as i32;
    let meta = B2ndMeta::new(vec![len], vec![chunk], vec![chunk], "|S128", 0).unwrap();
    let cparams = CParams {
        typesize: ITEM as i32,
        clevel: 1,
        ..Default::default()
    };
    let mut array =
        B2ndArray::from_dense_buffer(meta, &data, cparams.clone(), DParams::default()).unwrap();
    let time = |work: &mut dyn FnMut()| {
        let start = std::time::Instant::now();
        work();
        start.elapsed()
    };
    let mut plain = blosc2_pure_rs::Schunk::new(cparams, DParams::default());
    let base = time(&mut || {
        for chunk in data.chunks(CHUNK_BYTES) {
            plain.append_buffer(chunk).unwrap();
        }
        for idx in 0..CHUNKS as i64 {
            plain.decompress_chunk(idx).unwrap();
        }
    });
    let limit = base * 10 + Duration::from_millis(200);
    let check = |what: &str, took: Duration| {
        assert!(took < limit, "{what}: {took:?}, plain schunk {base:?}");
    };
    check(
        "read",
        time(&mut || assert!(array.to_dense_buffer().unwrap() == data)),
    );
    check(
        "write",
        time(&mut || array.set_slice(&[0], &[len], &data).unwrap()),
    );
    let view = array.expand_dims_view(&[true, false]).unwrap();
    check(
        "read, viewed",
        time(&mut || assert!(array.to_dense_buffer().unwrap() == data)),
    );
    check(
        "write, viewed",
        time(&mut || array.set_slice(&[0], &[len], &data).unwrap()),
    );
    check(
        "read view",
        time(&mut || assert!(view.to_dense_buffer().unwrap() == data)),
    );
}

/// An array follows what another handle of its file does, also to its shape.
#[test]
fn arrays_follow_a_shape_changed_by_another_handle() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("array");
    let meta = || B2ndMeta::new(vec![8], vec![4], vec![2], "|u1", 0).unwrap();
    let new = |meta, data: &[u8]| {
        let cparams = CParams {
            typesize: 1,
            ..Default::default()
        };
        B2ndArray::from_dense_buffer(meta, data, cparams, DParams::default()).unwrap()
    };
    let offset = new(meta(), &[1; 8]).save_append(&path).unwrap();
    let mut one = B2ndArray::open_frame_at(&path, offset).unwrap();
    let mut two = B2ndArray::open_frame_at(&path, offset).unwrap();
    let mut view = two.expand_dims_view(&[true, false]).unwrap();
    one.append(0, &[4], &[2; 4]).unwrap();

    // The new size was for the old shape, so nothing is removed.
    let before = std::fs::read(&path).unwrap();
    let err = two.resize(vec![7]);
    assert!(err.unwrap_err().to_string().contains("changed the shape"));
    assert!(std::fs::read(&path).unwrap() == before);
    assert_eq!(two.shape(), [12]);
    assert_eq!(two.to_dense_buffer().unwrap()[8..], [2; 4]);
    assert!(view
        .set_slice_from_dense_buffer(&[0, 0], &[1, 1], &[1, 1], &[9])
        .is_err());
    two.set_slice_from_dense_buffer(&[11], &[12], &[1], &[9])
        .unwrap();
    assert!(one.refresh().unwrap() && !one.refresh().unwrap());
    assert_eq!(one.to_dense_buffer().unwrap()[8..], [2, 2, 2, 9]);

    // Items are added to what is there, and written where they belong.
    one.append(0, &[4], &[3; 4]).unwrap();
    two.append(0, &[4], &[4; 4]).unwrap();
    one.set_slice(&[17], &[18], &[5]).unwrap();
    two.delete(0, 12, 8).unwrap();
    assert!(one.set_slice(&[17], &[18], &[5]).is_err());
    two.set_slice(&[1], &[2], &[1]).unwrap();

    // Views follow while the shape stays.
    let mut view = two.expand_dims_view(&[true, false]).unwrap();
    one.set_slice_from_dense_buffer(&[0], &[1], &[1], &[7])
        .unwrap();
    view.set_slice_from_dense_buffer(&[0, 1], &[1, 2], &[1, 1], &[8])
        .unwrap();
    for array in [
        &two,
        &view,
        &B2ndArray::open_frame_at(&path, offset).unwrap(),
    ] {
        assert_eq!(array.to_dense_buffer().unwrap()[..3], [7, 8, 1]);
    }

    // Another array is not taken for this one.
    std::fs::remove_file(&path).unwrap();
    let meta = B2ndMeta::new(vec![12], vec![6], vec![2], "|u1", 0).unwrap();
    new(meta, &[3; 12]).save_append(&path).unwrap();
    let before = std::fs::read(&path).unwrap();
    for _ in 0..2 {
        assert!(one
            .set_slice_from_dense_buffer(&[0], &[1], &[1], &[9])
            .is_err());
        assert!(std::fs::read(&path).unwrap() == before);
    }
}
