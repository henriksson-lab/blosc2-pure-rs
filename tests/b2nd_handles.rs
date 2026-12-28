//! Several handles on one b2nd array (the array, views, views of views, clones,
//! reopened files) with writes that succeed, fail or panic, compared with a dense
//! model after every step.

use blosc2_pure_rs::b2nd::*;
use blosc2_pure_rs::compress::{CParams, DParams, PrefilterParams};
use blosc2_pure_rs::schunk::Schunk;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::Path;
use std::time::{Duration, Instant};

struct Rng(u64);

impl Rng {
    fn below(&mut self, limit: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 >> 11) as usize % limit
    }

    fn bytes(&mut self, len: usize, limit: usize) -> Vec<u8> {
        (0..len).map(|_| self.below(limit) as u8).collect()
    }
}

const POISON: u8 = 77;

fn failing(params: &mut PrefilterParams<'_>) -> i32 {
    if params.input.contains(&POISON) {
        return -1;
    }
    params.output.copy_from_slice(params.input);
    0
}

fn panicking(params: &mut PrefilterParams<'_>) -> i32 {
    assert!(!params.input.contains(&POISON), "expected in this test");
    params.output.copy_from_slice(params.input);
    0
}

fn cparams(typesize: usize) -> CParams {
    CParams {
        typesize: typesize as i32,
        ..Default::default()
    }
}

fn dense(shape: &[i64], chunk: &[i32], block: &[i32], typesize: usize, data: &[u8]) -> B2ndArray {
    let meta =
        B2ndMeta::with_default_dtype(shape.to_vec(), chunk.to_vec(), block.to_vec(), typesize);
    B2ndArray::from_dense_buffer(meta.unwrap(), data, cparams(typesize), DParams::default())
        .unwrap()
}

/// Keep `array` in memory (0), a contiguous file (1), a sparse directory (2) or
/// between other data in a file (3).
fn store(kind: usize, path: &Path, array: &B2ndArray) -> (B2ndArray, u64) {
    let mut offset = 0;
    match kind {
        0 => return (array.clone(), 0),
        2 => array.save_sframe(path).unwrap(),
        _ => {
            if kind == 3 {
                std::fs::write(path, b"prefix").unwrap();
            }
            offset = array.save_append(path).unwrap();
            array.save_append(path).unwrap();
        }
    }
    (B2ndArray::open_frame_at(path, offset).unwrap(), offset)
}

fn stored_data(path: &Path, offset: u64) -> Vec<u8> {
    let array = B2ndArray::open_frame_at(path, offset).unwrap();
    array.to_dense_buffer().unwrap()
}

/// Copy the overlapping part of a dense 2-D array to one of another shape.
fn resized(data: &[u8], old: &[i64], new: &[i64], typesize: usize) -> Vec<u8> {
    let mut out = vec![0; (new[0] * new[1]) as usize * typesize];
    let row = old[1].min(new[1]) as usize * typesize;
    for i in 0..old[0].min(new[0]) {
        let from = (i * old[1]) as usize * typesize;
        let to = (i * new[1]) as usize * typesize;
        out[to..to + row].copy_from_slice(&data[from..from + row]);
    }
    out
}

/// A handle and which of its dimensions were added by a view.
struct Handle(B2ndArray, Vec<bool>);

impl Handle {
    /// Extend a 2-D position to the dimensions of the handle.
    fn full(&self, position: &[i64], added: i64) -> Vec<i64> {
        let mut position = position.iter();
        let dims = self.1.iter();
        dims.map(|&is_added| match is_added {
            true => added,
            false => *position.next().unwrap(),
        })
        .collect()
    }
}

fn run_seed(seed: u64, dir: &Path) {
    let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
    let kind = seed as usize % 4;
    let path = dir.join(format!("array-{seed}"));
    let typesize = [1, 4, 8][rng.below(3)];
    let mut shape = [1 + rng.below(9) as i64, 1 + rng.below(9) as i64];
    let chunk = [1 + rng.below(5) as i32, 1 + rng.below(5) as i32];
    let block = chunk.map(|dim| 1 + rng.below(dim as usize) as i32);
    let limit = [1, 256][rng.below(2)];
    let mut model = rng.bytes((shape[0] * shape[1]) as usize * typesize, limit);
    let original = model.clone();
    let (array, offset) = store(
        kind,
        &path,
        &dense(&shape, &chunk, &block, typesize, &model),
    );
    let mut handles = vec![Handle(array, vec![false; 2])];

    for step in 0..12 {
        let which = rng.below(handles.len());
        let handle = &mut handles[which];
        let op = rng.below(7);
        let what = format!("seed {seed} step {step} op {op} handle {which}");
        match op {
            0 => {
                let mut axes = vec![false; handle.1.len()];
                axes.insert(rng.below(axes.len() + 1), true);
                let view = handle.0.expand_dims_view(&axes).unwrap();
                let mut old = handle.1.iter();
                let added = axes.iter().map(|&new| new || *old.next().unwrap());
                let view = Handle(view, added.collect());
                handles.push(view);
            }
            1 => {
                let view = handle.0.squeeze_index_view(&handle.1).unwrap();
                handles.push(Handle(view, vec![false; 2]));
            }
            2 | 3 => {
                let start = shape.map(|dim| rng.below(dim as usize) as i64);
                let len = [0, 1].map(|i| 1 + rng.below((shape[i] - start[i]) as usize) as i64);
                let stop = [start[0] + len[0], start[1] + len[1]];
                let row = len[1] as usize * typesize;
                let data = rng.bytes(len[0] as usize * row, 256);
                let (from, to) = (handle.full(&start, 0), handle.full(&stop, 1));
                handle.0.set_slice(&from, &to, &data).unwrap();
                for (i, source) in data.chunks(row).enumerate() {
                    let item = (start[0] + i as i64) * shape[1] + start[1];
                    let at = item as usize * typesize;
                    model[at..at + row].copy_from_slice(source);
                }
            }
            4 => {
                // A clone is independent, also of the file, even when it fails.
                let mut clone = handle.0.clone();
                let (zero, full) = (handle.full(&[0, 0], 0), clone.shape().to_vec());
                let mut data = vec![9; model.len()];
                clone.set_slice(&zero, &full, &data).unwrap();
                clone.schunk.cparams.prefilter = Some(failing);
                data.fill(8);
                *data.last_mut().unwrap() = POISON;
                assert!(clone.set_slice(&zero, &full, &data).is_err(), "{what}");
                data.fill(9);
                assert_eq!(clone.to_dense_buffer().unwrap(), data, "{what}");
            }
            5 => {
                // A write or insert whose last chunk fails or panics changes nothing.
                let filters: [fn(&mut PrefilterParams<'_>) -> i32; 2] = [failing, panicking];
                let filter = filters[rng.below(2)];
                handle.0.schunk.cparams.prefilter = Some(filter);
                let (zero, full) = (handle.full(&[0, 0], 0), handle.0.shape().to_vec());
                let mut buffer = full.clone();
                let insert = rng.below(2) == 0;
                let axis = handle.1.iter().position(|&added| !added).unwrap();
                if insert {
                    buffer[axis] = 1 + rng.below(6) as i64;
                }
                let mut data = rng.bytes(buffer.iter().product::<i64>() as usize * typesize, 70);
                *data.last_mut().unwrap() = POISON;
                let result = catch_unwind(AssertUnwindSafe(|| match insert {
                    true => handle.0.insert(axis, full[axis], &buffer, &data),
                    false => handle.0.set_slice(&zero, &full, &data),
                }));
                assert!(!matches!(result, Ok(Ok(()))), "{what}");
                let kept = handle.0.schunk.cparams.prefilter.take();
                assert_eq!(kept.map(|f| f as usize), Some(filter as usize), "{what}");
            }
            _ => {
                let mut new = shape;
                new[rng.below(2)] = 1 + rng.below(10) as i64;
                handles[0].0.resize(new.to_vec()).unwrap();
                for view in &handles[1..] {
                    // Outdated, or still right if the shape did not change.
                    if let Ok(data) = view.0.to_dense_buffer() {
                        assert_eq!(data, model, "{what}");
                    }
                }
                handles.truncate(1);
                model = resized(&model, &shape, &new, typesize);
                shape = new;
            }
        }

        for handle in &handles {
            assert_eq!(handle.0.to_dense_buffer().unwrap(), model, "{what}");
            let copy =
                B2ndArray::from_contiguous_frame(&handle.0.to_contiguous_frame().unwrap()).unwrap();
            assert_eq!(copy.to_dense_buffer().unwrap(), model, "{what}");
        }
        if kind > 0 {
            assert_eq!(stored_data(&path, offset), model, "{what}");
        }
        if kind == 3 {
            let frame = Schunk::open_frame_at(&path, offset).unwrap();
            let next = offset + frame.frame_len().unwrap() as u64;
            assert_eq!(stored_data(&path, next), original, "{what}");
        }
    }
}

#[test]
fn all_handles_and_the_file_agree() {
    let dir = tempfile::tempdir().unwrap();
    for seed in 1..=120 {
        run_seed(seed, dir.path());
    }
}

#[test]
fn failed_write_restores_the_file_of_a_wrapped_schunk() {
    let dir = tempfile::tempdir().unwrap();
    for kind in 1..4 {
        let path = dir.path().join(format!("array-{kind}"));
        let (_, offset) = store(kind, &path, &dense(&[8, 8], &[4, 4], &[2, 2], 1, &[1; 64]));
        let schunk = Schunk::open_frame_at(&path, offset).unwrap();
        let mut array = B2ndArray::from_schunk(schunk).unwrap();
        array.schunk.cparams.prefilter = Some(failing);
        let mut data = [5; 64];
        data[63] = POISON;
        assert!(array.set_slice(&[0, 0], &[8, 8], &data).is_err());
        assert!(array.insert(0, 8, &[8, 8], &data).is_err());
        assert_eq!(array.to_dense_buffer().unwrap(), [1; 64]);
        assert_eq!(stored_data(&path, offset), [1; 64]);
    }
}

#[test]
fn concatenate_ignores_surplus_chunks() {
    let mut first = dense(&[8], &[4], &[4], 1, &[1; 8]);
    let second = dense(&[8], &[4], &[4], 1, &[2; 8]);
    first.schunk.append_buffer(&[99; 4]).unwrap();
    let joined = first.concatenate(&second, 0).unwrap();
    let expected = [[1; 8], [2; 8]].concat();
    assert_eq!(joined.to_dense_buffer().unwrap(), expected);
}

#[test]
#[cfg(target_pointer_width = "64")]
fn enormous_shape_in_a_small_frame_is_an_error() {
    let meta = B2ndMeta::with_default_dtype(vec![1 << 50], vec![1 << 30], vec![1 << 20], 1);
    let array = B2ndArray::zeros(meta.unwrap(), cparams(1), DParams::default()).unwrap();
    let frame = array.to_contiguous_frame().unwrap();
    assert!(frame.len() < 2000);
    let array = B2ndArray::from_contiguous_frame(&frame).unwrap();
    assert!(array.to_dense_buffer().is_err());
    assert!(array.get_slice(&[0], &[1 << 50]).is_err());
}

/// The time must not grow with the square of the number of chunks: that took
/// minutes. The limit is generous, as other tests run at the same time.
#[test]
fn many_chunks_are_changed_in_linear_time() {
    let start = Instant::now();
    let count = 30_000;
    let data: Vec<u8> = (0..count * 4).map(|i| 1 + (i % 251) as u8).collect();
    let len = data.len() as i64;
    let meta = B2ndMeta::with_default_dtype(vec![len], vec![4], vec![4], 1).unwrap();
    let mut array = B2ndArray::zeros(meta, cparams(1), DParams::default()).unwrap();
    array.set_slice(&[0], &[len], &data).unwrap();
    array.resize(vec![2 * len]).unwrap();
    array.delete(0, 4, len).unwrap();
    array.insert(0, 4, &[len], &data).unwrap();
    let mut expected = [&data[..4], &data].concat();
    expected.resize(2 * data.len(), 0);
    assert_eq!(array.to_dense_buffer().unwrap(), expected);

    // Files are written once per change, not once per chunk.
    let dir = tempfile::tempdir().unwrap();
    let data = vec![7; 4_000_000];
    let path = dir.path().join("array");
    dense(&[4_000_000], &[2000], &[2000], 1, &data)
        .save_append(&path)
        .unwrap();
    let mut array = B2ndArray::open(&path).unwrap();
    array.schunk.cparams.clevel = 0;
    array.set_slice(&[0], &[4_000_000], &data).unwrap();
    array.resize(vec![8_000_000]).unwrap();
    array.delete(0, 2000, 4_000_000).unwrap();
    assert_eq!(stored_data(&path, 0).len(), 4_000_000);
    assert!(start.elapsed() < Duration::from_secs(60));
}
