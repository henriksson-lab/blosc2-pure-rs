//! Concatenation that keeps compressed chunks, compared with arrays made from the
//! whole data: items, padding, metalayers and the stored files.

use blosc2_pure_rs::b2nd::*;
use blosc2_pure_rs::compress::{compress, CParams, DParams, PostfilterParams, PrefilterParams};
use blosc2_pure_rs::constants::{
    BLOSC_CODEC_ZFP_FIXED_PRECISION, BLOSC_FILTER_NDMEAN, BLOSC_TRUNC_PREC, BLOSC_ZSTD,
};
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
    assert_ne!(chunk, array.schunk.chunk(idx).unwrap());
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
    let places: Vec<_> = (0..9)
        .map(|idx| second.schunk.chunk(idx).unwrap())
        .collect();
    first.concatenate_in_place(&second, 1).unwrap();
    // Their bytes are shared. Only the last row is cut by the shape and looked at.
    for (idx, place) in places.iter().enumerate() {
        let joined = first.schunk.chunk((5 * (idx / 3) + 2 + idx % 3) as i64);
        assert!(joined.unwrap().ptr_eq(place), "{idx}");
    }
    for joined in [copy, first] {
        assert_eq!(joined.shape(), [20, 40]);
        for (idx, chunk) in chunks.iter().enumerate() {
            assert_eq!(joined.schunk.chunk(idx as i64).unwrap(), chunk);
        }
    }
}

#[test]
fn concatenation_shares_chunks_in_memory() {
    let first = array(&[16, 16], cparams());
    let second = array(&[24, 16], cparams());
    let joined = first.concatenate(&second, 0).unwrap();
    let chunks = first.schunk.chunks().chain(second.schunk.chunks());
    assert_eq!(joined.schunk.nchunks(), 10);
    for (joined, chunk) in joined.schunk.chunks().zip(chunks) {
        assert!(joined.unwrap().ptr_eq(&chunk.unwrap()));
    }
    // Changes of one array still leave the others alone.
    let mut changed = joined.copy_array().unwrap();
    changed
        .set_slice(&[0, 0], &[40, 16], &[9; 40 * 16 * TYPESIZE])
        .unwrap();
    assert_eq!(
        first.to_dense_buffer().unwrap(),
        array(&[16, 16], cparams()).to_dense_buffer().unwrap()
    );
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
        let before = (first.shape().to_vec(), first.to_contiguous_frame().unwrap());
        for damage in [0, 1] {
            let mut second = array(&[20, 16], cparams());
            let mut chunk = second.schunk.chunk(3).unwrap().into_vec();
            let short = &chunk[..chunk.len() - 1];
            assert!(second.schunk.replace_compressed_chunk(3, short).is_err());
            // Another uncompressed size, smaller or larger.
            chunk = compress(&vec![1; [128, 512][damage]], &second.schunk.cparams).unwrap();
            second.schunk.replace_compressed_chunk(3, &chunk).unwrap();
            assert!(first.concatenate_in_place(&second, 1).is_err());
            assert!(first.concatenate(&second, 1).is_err());
            assert_eq!(first.shape(), before.0);
            assert_eq!(first.to_contiguous_frame().unwrap(), before.1);
        }
        if on_disk {
            let stored = B2ndArray::open(&path).unwrap();
            assert_eq!(stored.to_contiguous_frame().unwrap(), before.1);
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

#[test]
fn concatenation_does_not_compress_lossy_chunks_again() {
    let mut ndmean = cparams();
    ndmean.filters = [0, 0, 0, 0, 0, BLOSC_FILTER_NDMEAN];
    ndmean.filters_meta[5] = 4;
    let mut trunc = cparams();
    trunc.filters[0] = BLOSC_TRUNC_PREC;
    trunc.filters_meta[0] = 10;
    let mut zfp = cparams();
    zfp.compcode = BLOSC_CODEC_ZFP_FIXED_PRECISION;
    zfp.compcode_meta = 12;
    zfp.filters = [0; 6];
    let floats = |shape: &[i64]| -> Vec<u8> {
        let count = nbytes(shape) / TYPESIZE;
        let items = (0..count).map(|i| 8.0 + (i % 5) as f32);
        items.flat_map(f32::to_le_bytes).collect()
    };
    for (params, is_exact_for_zeros) in [(ndmean, false), (trunc, true), (zfp, false)] {
        let make = |shape: &[i64]| {
            let (chunk, block) = (vec![32, 32], vec![16, 16]);
            let meta = B2ndMeta::with_default_dtype(shape.to_vec(), chunk, block, TYPESIZE);
            let dparams = DParams::default();
            B2ndArray::from_dense_buffer(meta.unwrap(), &floats(shape), params.clone(), dparams)
                .unwrap()
        };
        let mut first = make(&[64, 45]);
        let mut second = make(&[20, 45]);
        // Old items stay behind the new end.
        first.resize(vec![64, 38]).unwrap();
        second.resize(vec![20, 38]).unwrap();
        let expected = joined(
            &first.to_dense_buffer().unwrap(),
            &second.to_dense_buffer().unwrap(),
            [&[64, 38], &[20, 38]],
            0,
        );
        let copy = first.concatenate(&second, 0).unwrap();
        first.concatenate_in_place(&second, 0).unwrap();
        for array in [copy, first] {
            assert!(array.to_dense_buffer().unwrap() == expected);
            let view = array.expand_dims_view(&[false, false]).unwrap();
            assert!(view.to_dense_buffer().unwrap() == expected);

            // The old items never come into view, just what is stored for the new ones.
            let mut dense = vec![0; nbytes(&[90, 50])];
            for (row, items) in expected.chunks(38 * TYPESIZE).enumerate() {
                dense[nbytes(&[row as i64, 50])..][..items.len()].copy_from_slice(items);
            }
            let mut grown = array.clone();
            grown.resize(vec![90, 50]).unwrap();
            let grown = grown.to_dense_buffer().unwrap();
            // Compressed from the same items, with zeros in place of the old ones.
            let mut fresh = array.meta.clone();
            fresh.shape = vec![90, 50];
            let (params, dparams) = (params.clone(), DParams::default());
            let fresh = B2ndArray::from_dense_buffer(fresh, &dense, params, dparams).unwrap();
            let fresh = fresh.to_dense_buffer().unwrap();
            for row in 0..90 {
                let new = nbytes(&[row, 50]) + nbytes(&[38])..nbytes(&[row + 1, 50]);
                assert!(grown[new.clone()] == fresh[new.clone()], "row {row}");
                assert!(!is_exact_for_zeros || grown[new].iter().all(|&byte| byte == 0));
            }

            let mut appended = array.clone();
            let ones = 1f32.to_le_bytes().repeat(84 * 3);
            appended.append(1, &[84, 3], &ones).unwrap();
            let appended = appended.to_dense_buffer().unwrap();
            for row in appended.chunks(41 * TYPESIZE) {
                for item in row[38 * TYPESIZE..].chunks(TYPESIZE) {
                    // A mean can mix them with the visible items, but not with old ones.
                    let item = f32::from_le_bytes(item.try_into().unwrap());
                    assert!((0.0..=12.0).contains(&item));
                    assert!(!is_exact_for_zeros || item == 1.0);
                }
            }
        }
    }
}
