//! What is saved or copied is what reading shows, also after somebody else changed the frame,
//! and copies need no file.

use blosc2_pure_rs::b2nd::{B2ndArray, B2ndMeta};
use blosc2_pure_rs::blosc2_schunk_copy;
use blosc2_pure_rs::compress::{CParams, DParams};
use blosc2_pure_rs::schunk::{Schunk, StdioParams};
use std::path::{Path, PathBuf};

const LOCKING: StdioParams = StdioParams { locking: true };
const CHUNK: usize = 4000;

fn cparams(typesize: i32) -> CParams {
    CParams {
        typesize,
        ..CParams::default()
    }
}

fn chunk(value: u8) -> Vec<u8> {
    (0..CHUNK).map(|i| (i * i / 7) as u8 ^ value).collect()
}

fn save(schunk: &Schunk, path: &Path, is_sparse: bool) {
    match is_sparse {
        true => schunk.write_sparse_frame_dir(path).unwrap(),
        false => schunk.to_file(path.to_str().unwrap()).unwrap(),
    }
}

fn create(path: &Path, is_sparse: bool) {
    let mut schunk = Schunk::new(cparams(1), DParams::default());
    for value in 1..4 {
        schunk.append_buffer(&chunk(value)).unwrap();
    }
    save(&schunk, path, is_sparse);
}

fn open(path: &Path) -> Schunk {
    Schunk::open(path.to_str().unwrap()).unwrap()
}

fn all(schunk: &Schunk) -> Vec<u8> {
    let chunks = (0..schunk.nchunks()).map(|idx| schunk.decompress_chunk(idx).unwrap());
    chunks.collect::<Vec<_>>().concat()
}

#[test]
fn whatever_is_saved_is_what_reading_shows() {
    let dir = tempfile::tempdir().unwrap();
    for is_sparse in [false, true] {
        let new = |name: &str| -> PathBuf { dir.path().join(format!("{name}{is_sparse}")) };
        let path = new("frame");
        create(&path, is_sparse);
        let one = Schunk::open_with(&path, 0, LOCKING).unwrap();
        let mut two = Schunk::open_with(&path, 0, LOCKING).unwrap();
        two.update_chunk(0, &chunk(9)).unwrap();
        two.append_buffer(&chunk(10)).unwrap();
        two.add_vlmetalayer("vl", b"new").unwrap();
        let expected = [chunk(9), chunk(2), chunk(3), chunk(10)].concat();

        one.to_file(new("file").to_str().unwrap()).unwrap();
        one.write_sparse_frame_dir(new("dir")).unwrap();
        one.save(new("saved")).unwrap();
        let start = one.append_contiguous_frame_file(new("file")).unwrap();
        let mut buffer = Vec::new();
        let in_buffer = one.to_contiguous_frame_in(|len| {
            buffer.resize(len, 0);
            Some(&mut buffer)
        });
        in_buffer.unwrap().unwrap();
        let frame = one.to_contiguous_frame().unwrap();
        assert_eq!(one.serialized_frame_len().unwrap(), frame.len() as i64);
        assert_eq!(one.chunk_offsets().unwrap().len(), 4);
        assert_eq!(one.chunks().map(|chunk| chunk.unwrap()).count(), 4);
        let copies = [
            open(&new("file")),
            open(&new("dir")),
            open(&new("saved")),
            Schunk::open_with(new("file"), start, StdioParams { locking: false }).unwrap(),
            Schunk::from_contiguous_frame(&buffer).unwrap(),
            Schunk::from_contiguous_frame(&frame).unwrap(),
            one.clone(),
            one.copy_schunk().unwrap(),
            blosc2_schunk_copy(&one, Some(cparams(1)), None).unwrap(),
            blosc2_schunk_copy(&one, None, None).unwrap(),
        ];
        for (nth, copy) in copies.iter().enumerate() {
            assert!(all(copy) == expected, "copy {nth}, sparse {is_sparse}");
            assert_eq!(copy.vlmetalayer("vl").unwrap(), b"new", "copy {nth}");
        }

        // In its own place, the change of the other one stays.
        save(&one, &path, is_sparse);
        assert!(all(&open(&path)) == expected);
        assert!(all(&two) == expected);
    }
}

fn new_array(path: &Path, len: i64, value: u8) {
    let meta = B2ndMeta::with_default_dtype(vec![len], vec![40], vec![8], 1).unwrap();
    let data = vec![value; len as usize];
    let array = B2ndArray::from_dense_buffer(meta, &data, cparams(1), DParams::default()).unwrap();
    array.schunk.to_file(path.to_str().unwrap()).unwrap();
}

#[test]
fn arrays_are_saved_as_reading_shows_them() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("array");
    new_array(&path, 100, 1);
    let one = B2ndArray::open_with(&path, 0, LOCKING).unwrap();
    let mut two = B2ndArray::open_with(&path, 0, LOCKING).unwrap();
    two.set_slice(&[0], &[50], &[5; 50]).unwrap();
    two.resize(vec![120]).unwrap();
    let expected = [&[5; 50][..], &[1; 50], &[0; 20]].concat();
    let new = |name: &str| dir.path().join(name);
    one.save(new("saved")).unwrap();
    one.save_sframe(new("sframe")).unwrap();
    let copies = [
        B2ndArray::open(new("saved")).unwrap(),
        B2ndArray::open(new("sframe")).unwrap(),
        one.clone(),
        one.copy_array().unwrap(),
    ];
    for (nth, copy) in copies.iter().enumerate() {
        assert_eq!(copy.shape(), &[120], "copy {nth}");
        assert!(copy.to_dense_buffer().unwrap() == expected, "copy {nth}");
    }
}

#[test]
fn copies_in_memory_need_no_file() {
    let dir = tempfile::tempdir().unwrap();
    for is_sparse in [false, true] {
        let path = dir.path().join(format!("frame{is_sparse}"));
        create(&path, is_sparse);
        let schunk = open(&path);
        let shared = schunk.clone();
        let copies = [
            schunk.copy_schunk().unwrap(),
            shared.copy_schunk().unwrap(),
            blosc2_schunk_copy(&schunk, None, Some(DParams::default())).unwrap(),
        ];
        let array_path = dir.path().join(format!("array{is_sparse}"));
        new_array(&array_path, 100, 3);
        let copied_array = B2ndArray::open(&array_path).unwrap().copy_array().unwrap();
        std::fs::write(&array_path, b"nothing").unwrap();
        match is_sparse {
            true => std::fs::remove_dir_all(&path).unwrap(),
            false => std::fs::write(&path, b"nothing").unwrap(),
        }
        assert!(shared.decompress_chunk(1).is_err());
        let expected = [chunk(1), chunk(2), chunk(3)].concat();
        for copy in &copies {
            assert!(all(copy) == expected);
        }
        assert_eq!(copied_array.to_dense_buffer().unwrap(), [3; 100]);
    }
}

/// Two arrays that grow by each other, and one that grows by itself.
#[test]
fn concatenating_crosswise_does_not_wait_forever() {
    let dir = tempfile::tempdir().unwrap();
    let paths = ["one", "two"].map(|name| dir.path().join(name));
    for (path, len) in paths.iter().zip([0, 8]) {
        new_array(path, len, 0);
    }
    let (done, finished) = std::sync::mpsc::channel();
    for (own, other) in [(0, 1), (1, 0)] {
        let paths = paths.clone();
        let done = done.clone();
        std::thread::spawn(move || {
            for _ in 0..8 {
                let mut array = B2ndArray::open_with(&paths[own], 0, LOCKING).unwrap();
                let other = B2ndArray::open_with(&paths[other], 0, LOCKING).unwrap();
                array.concatenate_in_place(&other, 0).unwrap();
            }
            done.send(()).unwrap();
        });
    }
    for _ in 0..2 {
        let time = std::time::Duration::from_secs(60);
        finished
            .recv_timeout(time)
            .expect("they wait for each other");
    }
    let mut array = B2ndArray::open_with(&paths[1], 0, LOCKING).unwrap();
    let len = array.shape()[0];
    let same = B2ndArray::open_with(&paths[1], 0, LOCKING).unwrap();
    array.concatenate_in_place(&same, 0).unwrap();
    assert_eq!(array.shape(), &[2 * len]);
}

/// Old versions stay readable as long as nothing was written.
#[test]
fn older_handles_survive_what_does_not_change_the_frame() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("frame");
    let path_name = path.to_str().unwrap();
    create(&path, false);
    let mut one = Schunk::open(path_name).unwrap();
    one.update_chunk(0, &chunk(7)).unwrap();
    let old = one.clone();
    one.update_chunk(0, &chunk(8)).unwrap();
    let expected = [chunk(7), chunk(2), chunk(3)].concat();
    let locked = Schunk::open_with(&path, 0, LOCKING).unwrap();
    assert!(all(&old) == expected);
    use blosc2_pure_rs::schunk::LockableSchunk;
    drop(locked.frame_lock().unwrap().exclusive().unwrap());
    let other = Schunk::open_with(&path, 0, LOCKING).unwrap();
    assert!(all(&old) == expected);
    other.to_file(path_name).unwrap();
    assert!(all(&old) == expected);
    assert_eq!(locked.decompress_chunk(0).unwrap(), chunk(8));
}
