//! Arrays that several processes change at the same time, with locks. After C-Blosc2's
//! `test_b2nd_multiwriter_lock.c`, `test_b2nd_set_slice_lock.c`, `test_b2nd_get_slice_lock.c`
//! and `test_growth_swmr.c`.

#![cfg(any(unix, windows))]

mod frame_lock_util;

use blosc2_pure_rs::b2nd::{b2nd_refresh, B2ndArray, B2ndMeta};
use blosc2_pure_rs::compress::{CParams, DParams};
use blosc2_pure_rs::schunk::{
    blosc2_schunk_lock, blosc2_schunk_unlock, LockableSchunk, Schunk, StdioParams,
};
use frame_lock_util::{finish, role, spawn, stop_file, until_stopped, LOCKING};
use std::path::{Path, PathBuf};
use std::process::Child;

const UNLOCKED: StdioParams = StdioParams { locking: false };

fn create(path: &Path, shape: Vec<i64>, chunk: Vec<i32>, block: Vec<i32>, item: i32) {
    let meta = B2ndMeta::new(shape, chunk, block, "<i4", 0).unwrap();
    let data = bytes(item, meta.nitems().unwrap());
    let cparams = CParams {
        typesize: 4,
        ..Default::default()
    };
    let array = B2ndArray::from_dense_buffer(meta, &data, cparams, DParams::default()).unwrap();
    match path.extension() {
        Some(_) => array.schunk.to_file(path.to_str().unwrap()).unwrap(),
        None => array.save_sframe(path).unwrap(),
    }
}

fn bytes(item: i32, count: usize) -> Vec<u8> {
    item.to_le_bytes().repeat(count)
}

fn items(bytes: &[u8]) -> Vec<i32> {
    let items = bytes.chunks_exact(4);
    items
        .map(|item| i32::from_le_bytes(item.try_into().unwrap()))
        .collect()
}

fn open(path: &Path) -> B2ndArray {
    B2ndArray::open_with(path, 0, LOCKING).unwrap()
}

/// A file and a sparse directory.
fn both() -> (tempfile::TempDir, [PathBuf; 2]) {
    let dir = tempfile::tempdir().unwrap();
    let paths = [dir.path().join("array.b2nd"), dir.path().join("array")];
    (dir, paths)
}

/// Runs in the processes that the tests start.
#[test]
fn child() {
    let Some((role, path, number)) = role() else {
        return;
    };
    let number = number as i32;
    let mut array = B2ndArray::open(&path).unwrap();
    assert!(array.schunk.frame_lock().is_some());
    match role.as_str() {
        "insert" => {
            for step in 0..25 {
                // Each insertion locks and looks at the present shape by itself.
                array
                    .insert(0, 0, &[10], &bytes(number * 1000 + step, 10))
                    .unwrap();
            }
        }
        "append" => {
            for step in 0..40 {
                array
                    .append(0, &[10], &bytes(number * 1000 + step, 10))
                    .unwrap();
            }
        }
        "shrink" => {
            for _ in 0..30 {
                assert_eq!(blosc2_schunk_lock(&array.schunk), 0);
                assert!(b2nd_refresh(&mut array) >= 0);
                let len = array.shape()[0];
                array.resize(vec![len - len.min(7)]).unwrap();
                blosc2_schunk_unlock(&array.schunk);
            }
        }
        "fill" => {
            let data = bytes(number, 200 * 50);
            for _ in 0..150 {
                array.set_slice(&[0, 0], &[200, 50], &data).unwrap();
            }
        }
        "rows" => {
            // Every row says how many there are, as soon as somebody else can see it.
            for rows in (1..60).chain((5..60).rev()) {
                let lock = array.schunk.frame_lock().unwrap().clone();
                let _guard = lock.exclusive().unwrap();
                array.resize(vec![rows, 20]).unwrap();
                let data = bytes(rows as i32, rows as usize * 20);
                array.set_slice(&[0, 0], &[rows, 20], &data).unwrap();
            }
        }
        _ => panic!("unknown role {role}"),
    }
}

/// Lengths of the runs of equal items.
fn runs(items: &[i32]) -> Vec<(i32, usize)> {
    let runs = items.chunk_by(|a, b| a == b);
    runs.map(|run| (run[0], run.len())).collect()
}

#[test]
fn insertions_of_several_processes_are_all_kept() {
    let (_dir, paths) = both();
    for path in &paths {
        create(path, vec![16], vec![10], vec![5], -1);
        let writers = (1..5).map(|n| ("insert", spawn("insert", path, n, true)));
        finish(writers.collect());
        let array = open(path);
        assert_eq!(array.shape(), [16 + 4 * 25 * 10]);
        let mut runs = runs(&items(&array.to_dense_buffer().unwrap()));
        assert_eq!(runs.pop(), Some((-1, 16)));
        for writer in 1..5 {
            // The last one is at the start.
            let own = runs.iter().filter(|(item, _)| item / 1000 == writer);
            let expected = (0..25).rev().map(|step| (writer * 1000 + step, 10));
            assert!(own.copied().eq(expected), "{runs:?}");
        }
        assert_eq!(runs.len(), 100);
    }
}

#[test]
fn an_array_grows_and_shrinks_at_the_same_time() {
    let (_dir, paths) = both();
    for path in &paths {
        create(path, vec![200], vec![80], vec![10], -1);
        let mut children: Vec<(&str, Child)> = (1..4)
            .map(|n| ("append", spawn("append", path, n, true)))
            .collect();
        children.push(("shrink", spawn("shrink", path, 0, true)));
        let reader = open(path);
        while children
            .iter_mut()
            .any(|(_, child)| child.try_wait().unwrap().is_none())
        {
            check_runs(&reader);
        }
        finish(children);
        check_runs(&reader);
        assert_eq!(open(path).shape(), [200 + 3 * 40 * 10 - 30 * 7]);
    }
}

/// Shrinking cuts runs, but they are never mixed.
fn check_runs(array: &B2ndArray) {
    let runs = runs(&items(&array.to_dense_buffer().unwrap()));
    let is_right = |&(item, len): &(i32, usize)| match item {
        -1 => len <= 200,
        _ => (1..4).contains(&(item / 1000)) && item % 1000 < 40 && len <= 10,
    };
    assert!(runs.iter().all(is_right), "{runs:?}");
}

#[test]
fn a_slice_is_written_as_one_change() {
    let (_dir, paths) = both();
    for path in &paths {
        create(path, vec![200, 50], vec![50, 50], vec![50, 50], 0);
        let writers: Vec<_> = (1..3)
            .map(|n| ("fill", spawn("fill", path, n, true)))
            .collect();
        let reader = open(path);
        std::thread::scope(|scope| {
            scope.spawn(|| {
                finish(writers);
                std::fs::write(stop_file(path), b"").unwrap();
            });
            // One guard is held for all chunks of a slice.
            until_stopped(path, |_| {
                let found = items(&reader.get_slice(&[0, 0], &[200, 50]).unwrap());
                assert!((0..3).contains(&found[0]));
                assert_eq!(runs(&found).len(), 1);
            });
        });
        std::fs::remove_file(stop_file(path)).unwrap();
    }
}

#[test]
fn readers_follow_the_shape() {
    let (_dir, paths) = both();
    for path in &paths {
        create(path, vec![1, 20], vec![7, 8], vec![3, 4], 1);
        let writer = spawn("rows", path, 0, true);
        let mut reader = open(path);
        std::thread::scope(|scope| {
            scope.spawn(|| {
                finish(vec![("rows", writer)]);
                std::fs::write(stop_file(path), b"").unwrap();
            });
            until_stopped(path, |round| {
                // The handle is not refreshed, but reads what is there.
                let found = items(&reader.to_dense_buffer().unwrap());
                assert_eq!(runs(&found), [(found.len() as i32 / 20, found.len())]);
                if round % 10 == 0 {
                    reader.refresh().unwrap();
                }
            });
        });
        reader.refresh().unwrap();
        assert_eq!(reader.shape(), [5, 20]);
        std::fs::remove_file(stop_file(path)).unwrap();
    }
}

/// Like `test_growth_swmr.c`, in one process, with and without locks.
#[test]
fn handles_follow_growth() {
    let (_dir, paths) = both();
    for (path, params) in paths
        .iter()
        .zip([LOCKING, UNLOCKED])
        .chain([(&paths[0], UNLOCKED), (&paths[1], LOCKING)])
    {
        create(path, vec![10, 10], vec![5, 5], vec![5, 5], 1);
        let mut writer = B2ndArray::open_with(path, 0, params).unwrap();
        let mut reader = B2ndArray::open_with(path, 0, params).unwrap();
        assert_eq!(b2nd_refresh(&mut reader), 0);
        writer.resize(vec![20, 10]).unwrap();
        writer
            .set_slice(&[10, 0], &[20, 10], &bytes(2, 100))
            .unwrap();
        let grown = bytes(2, 100);
        if params.locking {
            // Without a refresh, too. `shape` still is that from before.
            assert_eq!(reader.get_slice(&[10, 0], &[20, 10]).unwrap(), grown);
            assert_eq!(reader.schunk.decompress_chunk(5).unwrap(), bytes(2, 25));
            assert_eq!(reader.shape(), [10, 10]);
        } else {
            assert!(reader.get_slice(&[10, 0], &[20, 10]).is_err());
        }
        assert_eq!(b2nd_refresh(&mut reader), 1);
        assert_eq!(b2nd_refresh(&mut reader), 0);
        assert_eq!(reader.shape(), [20, 10]);
        assert_eq!(reader.get_slice(&[10, 0], &[20, 10]).unwrap(), grown);

        let view = reader.expand_dims_view(&[true, false, false]).unwrap();
        writer.schunk.add_vlmetalayer("vl", b"content").unwrap();
        if params.locking {
            assert_eq!(view.to_dense_buffer().unwrap().len(), 800);
        }
        writer.resize(vec![5, 10]).unwrap();
        if params.locking {
            assert_eq!(reader.to_dense_buffer().unwrap(), bytes(1, 50));
            assert!(reader.get_slice(&[0, 0], &[6, 10]).is_err());
            assert!(view.to_dense_buffer().is_err());
        }
        assert_eq!(b2nd_refresh(&mut reader), 1);
        assert_eq!(reader.shape(), [5, 10]);
        assert_eq!(reader.schunk.vlmetalayer("vl"), Some(&b"content"[..]));
    }
}

/// Super-chunks without an array, like `test_get_slice_buffer_lock.c`.
#[test]
fn super_chunks_follow_with_locks() {
    let (_dir, paths) = both();
    for path in &paths {
        frame_lock_util::create(path, path.extension().is_none());
        let mut one = Schunk::open_with(path, 0, LOCKING).unwrap();
        let mut two = Schunk::open_with(path, 0, LOCKING).unwrap();
        let data = |tag| frame_lock_util::data(tag, 0);
        let nchunks = one.nchunks();
        one.update_chunk(0, &data(5)).unwrap();
        one.append_buffer(&data(6)).unwrap();
        let len = data(5).len();
        assert!(two.get_slice(0, len).unwrap() == data(5));
        assert!(two.decompress_chunk(nchunks).unwrap() == data(6));
        assert_eq!(two.nchunks(), nchunks);
        two.append_buffer(&data(7)).unwrap();
        assert_eq!(two.nchunks(), nchunks + 2);
        assert!(two.decompress_chunk(nchunks).unwrap() == data(6));
        assert!(one.decompress_chunk(nchunks + 1).unwrap() == data(7));
        assert!(one.refresh().unwrap());
        assert_eq!(one.nchunks(), nchunks + 2);

        // Several changes as one. The other handle would wait, so it is an error here.
        assert_eq!(blosc2_schunk_lock(&one), 0);
        one.delete_chunk(0).unwrap();
        one.delete_chunk(0).unwrap();
        assert!(two.decompress_chunk(0).is_err());
        assert!(two.append_buffer(&data(8)).is_err());
        blosc2_schunk_unlock(&one);
        two.append_buffer(&data(8)).unwrap();
        assert_eq!(two.nchunks(), nchunks + 1);

        // Writing to the own place takes the same lock.
        match path.extension() {
            Some(_) => one
                .refresh()
                .and_then(|_| one.to_file(path.to_str().unwrap()).map_err(|_| "to_file")),
            None => one.refresh().and_then(|_| {
                one.write_sparse_frame_dir(path)
                    .map_err(|_| "to a directory")
            }),
        }
        .unwrap();
        two.append_buffer(&data(9)).unwrap();
        assert_eq!(two.nchunks(), nchunks + 2);
        assert!(one.decompress_chunk(nchunks + 1).unwrap() == data(9));
    }
}
