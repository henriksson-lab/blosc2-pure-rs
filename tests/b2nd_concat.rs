//! Concatenation that keeps compressed chunks, compared with arrays made from the
//! whole data: items, padding, metalayers and the stored files.

use blosc2_pure_rs::b2nd::*;
use blosc2_pure_rs::compress::{compress, CParams, DParams, PostfilterParams, PrefilterParams};
use blosc2_pure_rs::constants::BLOSC_ZSTD;
use std::path::Path;

struct Rng(u64);

impl Rng {
    fn below(&mut self, limit: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 >> 11) as usize % limit
    }
}

const TYPESIZE: usize = 4;

fn cparams() -> CParams {
    CParams {
        typesize: TYPESIZE as i32,
        ..Default::default()
    }
}

fn nbytes(shape: &[i64]) -> usize {
    shape.iter().product::<i64>() as usize * TYPESIZE
}

/// Rows of `first` and `second` in turn, as concatenation along `axis` puts them.
fn joined(first: &[u8], second: &[u8], shapes: [&[i64]; 2], axis: usize) -> Vec<u8> {
    let rows = shapes[0][..axis].iter().product::<i64>() as usize;
    let widths = shapes.map(|shape| nbytes(&shape[axis..]));
    (0..rows)
        .flat_map(|row| {
            [
                &first[row * widths[0]..][..widths[0]],
                &second[row * widths[1]..][..widths[1]],
            ]
            .concat()
        })
        .collect()
}

/// `array` holds `data`, and its chunks zeros elsewhere. Items between the chunk and
/// the blocks that stick out of it are not compared, as they never become visible.
fn check(array: &B2ndArray, data: &[u8], what: &str) {
    assert_eq!(array.to_dense_buffer().unwrap(), data, "{what}");
    let fresh = B2ndArray::from_dense_buffer(
        array.meta.clone(),
        data,
        array.schunk.cparams.clone(),
        DParams::default(),
    )
    .unwrap();
    assert_eq!(array.schunk.nchunks(), fresh.schunk.nchunks(), "{what}");
    let mut dims = array.chunkshape().iter().zip(array.blockshape());
    if !dims.all(|(chunk, block)| chunk % block == 0) {
        return;
    }
    for idx in 0..array.schunk.nchunks() {
        assert_eq!(
            array.schunk.decompress_chunk(idx).unwrap(),
            fresh.schunk.decompress_chunk(idx).unwrap(),
            "{what} chunk {idx}"
        );
    }
}

fn run_seed(seed: u64, dir: &Path) {
    let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
    let ndim = 1 + rng.below(4);
    let axis = rng.below(ndim);
    let max = [40, 12, 6, 4][ndim - 1];
    let chunk: Vec<i32> = (0..ndim).map(|_| 1 + rng.below(max / 2) as i32).collect();
    let block: Vec<i32> = chunk
        .iter()
        .map(|&chunk| match rng.below(3) {
            0 => 1 + rng.below(chunk as usize) as i32,
            1 => 1,
            _ => chunk,
        })
        .collect();
    let shape: Vec<i64> = (0..ndim)
        .map(|dim| match rng.below(3) {
            0 => 1 + rng.below(max) as i64,
            _ => (1 + rng.below(3)) as i64 * i64::from(chunk[dim]),
        })
        .collect();
    let mut other_shape = shape.clone();
    other_shape[axis] = rng.below(max) as i64;

    let make = |shape: &[i64], cparams: CParams, rng: &mut Rng| {
        let meta = |shape: Vec<i64>| {
            B2ndMeta::with_default_dtype(shape, chunk.clone(), block.clone(), TYPESIZE).unwrap()
        };
        let dparams = DParams::default();
        match rng.below(6) {
            0 => B2ndArray::uninit(meta(shape.to_vec()), cparams, dparams).unwrap(),
            1 => B2ndArray::nans(meta(shape.to_vec()), cparams, dparams).unwrap(),
            2 => B2ndArray::full(meta(shape.to_vec()), &[1, 2, 3, 4], cparams, dparams).unwrap(),
            // Shrinking leaves old items in the padding.
            shrink => {
                let extra = if shrink < 5 {
                    0
                } else {
                    1 + rng.below(5) as i64
                };
                let larger: Vec<i64> = shape.iter().map(|dim| dim + extra).collect();
                let data: Vec<u8> = (0..nbytes(&larger))
                    .map(|_| 1 + rng.below(9) as u8)
                    .collect();
                let mut array =
                    B2ndArray::from_dense_buffer(meta(larger), &data, cparams, dparams).unwrap();
                array.resize(shape.to_vec()).unwrap();
                array
            }
        }
    };
    let mut array = make(&shape, cparams(), &mut rng);
    array.schunk.add_vlmetalayer("vl", b"variable").unwrap();
    let mut other_cparams = cparams();
    match rng.below(4) {
        0 => other_cparams.clevel = 1,
        1 => other_cparams.nthreads = 3,
        _ => {}
    }
    let mut other = make(&other_shape, other_cparams, &mut rng);

    let what = format!("seed {seed} {shape:?} + {other_shape:?} axis {axis} chunk {chunk:?}");
    let same_rank = vec![false; ndim];
    if rng.below(4) == 0 {
        // Both share their chunks.
        other = array.expand_dims_view(&same_rank).unwrap();
        other_shape = shape.clone();
    }
    let (first, second) = (
        array.to_dense_buffer().unwrap(),
        other.to_dense_buffer().unwrap(),
    );
    let expected = joined(&first, &second, [&shape, &other_shape], axis);

    let view = (rng.below(3) == 0).then(|| array.expand_dims_view(&same_rank).unwrap());
    // Whole chunks along the first axis are taken over with their padding.
    let rows = i64::from(chunk[0]);
    let keeps_padding = axis == 0 && shape[0] % rows == 0 && other_shape[0] % rows == 0;
    let check_copy = |copy: &B2ndArray| match keeps_padding {
        true => assert_eq!(copy.to_dense_buffer().unwrap(), expected, "{what}"),
        false => check(copy, &expected, &what),
    };
    let copy = array.concatenate(&other, axis).unwrap();
    check_copy(&copy);
    assert_eq!(copy.schunk.vlmetalayer("vl"), Some(&b"variable"[..]));
    assert_eq!(array.to_dense_buffer().unwrap(), first, "{what}");
    drop(view);

    // A context can bring its own layout and parameters.
    let mut meta = array.meta.clone();
    let mut params = cparams();
    match rng.below(3) {
        0 => meta.chunkshape = chunk.iter().map(|dim| dim * 2).collect(),
        1 => params.clevel = 9,
        _ => {}
    }
    let copy = array
        .concatenate_with_meta(&other, axis, meta.clone(), params, DParams::default())
        .unwrap();
    assert_eq!(copy.chunkshape(), meta.chunkshape);
    check_copy(&copy);

    // The present chunks are not changed in place, not even old items in the padding.
    let mut shrunk = array.clone();
    shrunk.concatenate_in_place(&other, axis).unwrap();
    assert_eq!(shrunk.to_dense_buffer().unwrap(), expected, "{what}");
    let (meta, params) = (array.meta.clone(), cparams());
    array = B2ndArray::from_dense_buffer(meta, &first, params, DParams::default()).unwrap();
    array.schunk.add_vlmetalayer("vl", b"variable").unwrap();

    let path = dir.join(format!("array-{seed}"));
    match seed % 3 {
        0 => {}
        1 => array.save(&path).unwrap(),
        _ => array.save_sframe(&path).unwrap(),
    }
    if seed % 3 > 0 {
        array = B2ndArray::open(&path).unwrap();
    }
    array.concatenate_in_place(&other, axis).unwrap();
    check(&array, &expected, &what);
    assert_eq!(array.schunk.vlmetalayer("vl"), Some(&b"variable"[..]));
    assert_eq!(other.to_dense_buffer().unwrap(), second, "{what}");
    if seed % 3 > 0 {
        check(&B2ndArray::open(&path).unwrap(), &expected, &what);
    }
}

#[test]
fn concatenation_matches_arrays_made_from_all_data() {
    let dir = tempfile::tempdir().unwrap();
    for seed in 1..=600 {
        run_seed(seed, dir.path());
    }
}

fn array(shape: &[i64], cparams: CParams) -> B2ndArray {
    let data: Vec<u8> = (0..nbytes(shape)).map(|i| (i % 7) as u8).collect();
    let meta = B2ndMeta::with_default_dtype(shape.to_vec(), vec![8, 8], vec![4, 4], TYPESIZE);
    B2ndArray::from_dense_buffer(meta.unwrap(), &data, cparams, DParams::default()).unwrap()
}

/// Compressed in another way, so it is kept only if nobody compresses it again.
fn recode_chunk(array: &mut B2ndArray, idx: i64) -> Vec<u8> {
    let data = array.schunk.decompress_chunk(idx).unwrap();
    let mut params = array.schunk.cparams.clone();
    params.compcode = BLOSC_ZSTD;
    let chunk = compress(&data, &params).unwrap();
    assert_ne!(chunk, array.schunk.compressed_chunk_bytes(idx).unwrap());
    array.schunk.replace_compressed_chunk(idx, &chunk).unwrap();
    chunk
}

#[test]
fn concatenation_keeps_compressed_chunks() {
    let mut first = array(&[20, 16], cparams());
    let mut second = array(&[20, 24], cparams());
    let mut chunks: Vec<_> = (0..6).map(|idx| recode_chunk(&mut first, idx)).collect();
    for idx in 0..9 {
        // Three chunks per row go behind the two of `first`.
        let row = idx / 3;
        chunks.insert(5 * row + 2 + idx % 3, recode_chunk(&mut second, idx as i64));
    }
    let copy = first.concatenate(&second, 1).unwrap();
    first.concatenate_in_place(&second, 1).unwrap();
    for joined in [copy, first] {
        assert_eq!(joined.shape(), [20, 40]);
        for (idx, chunk) in chunks.iter().enumerate() {
            assert_eq!(
                joined.schunk.compressed_chunk_bytes(idx as i64).unwrap(),
                chunk
            );
        }
    }
}

#[test]
fn damaged_chunks_leave_the_first_array_alone() {
    let dir = tempfile::tempdir().unwrap();
    for on_disk in [false, true] {
        let mut first = array(&[20, 16], cparams());
        let path = dir.path().join("array");
        if on_disk {
            first.save(&path).unwrap();
            first = B2ndArray::open(&path).unwrap();
        }
        let before = (first.shape().to_vec(), first.to_contiguous_frame());
        for damage in [0, 1] {
            let mut second = array(&[20, 16], cparams());
            let chunk = &mut second.schunk.chunks[3];
            match damage {
                0 => chunk.truncate(chunk.len() - 1),
                // Another uncompressed size.
                _ => chunk[4..8].copy_from_slice(&128i32.to_le_bytes()),
            }
            assert!(first.concatenate_in_place(&second, 1).is_err());
            assert!(first.concatenate(&second, 1).is_err());
            assert_eq!(first.shape(), before.0);
            assert_eq!(first.to_contiguous_frame(), before.1);
        }
        if on_disk {
            let stored = B2ndArray::open(&path).unwrap();
            assert_eq!(stored.to_contiguous_frame(), before.1);
        }
    }
}

fn plus_one(params: &mut PrefilterParams<'_>) -> i32 {
    for (out, byte) in params.output.iter_mut().zip(params.input) {
        *out = byte + 1;
    }
    0
}

fn times_two(params: &mut PostfilterParams<'_>) -> i32 {
    for (out, byte) in params.output.iter_mut().zip(params.input) {
        *out = byte * 2;
    }
    0
}

#[test]
fn concatenation_runs_the_callbacks_of_the_user() {
    let mut first = array(&[8, 8], cparams());
    let mut second = array(&[8, 8], cparams());
    let (old, new) = (
        first.to_dense_buffer().unwrap(),
        second.to_dense_buffer().unwrap(),
    );
    first.schunk.cparams.prefilter = Some(plus_one);
    second.schunk.dparams.postfilter = Some(times_two);
    first.concatenate_in_place(&second, 1).unwrap();
    let new: Vec<u8> = new.iter().map(|byte| byte * 2 + 1).collect();
    assert_eq!(
        first.to_dense_buffer().unwrap(),
        joined(&old, &new, [&[8, 8], &[8, 8]], 1)
    );
}
