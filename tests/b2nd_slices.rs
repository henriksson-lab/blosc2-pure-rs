//! Slices of b2nd arrays in every kind of buffer, and copies between buffers, after the
//! tests test_b2nd_get_slice_buffer_into, test_b2nd_slice_paths (uninitialized chunks) and
//! test_b2nd_copy_buffer_rows of C-Blosc2.

use blosc2_pure_rs::b2nd::*;
use blosc2_pure_rs::compress::{CParams, DParams, PostfilterParams};
use blosc2_pure_rs::constants::*;

const UNTOUCHED: u8 = 0xa5;

struct Rng(u64);

impl Rng {
    fn below(&mut self, n: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 >> 33) as usize % n
    }
}

fn len_of(shape: &[i64]) -> usize {
    shape.iter().product::<i64>() as usize
}

/// Call `f` with the index of every item of a box: in `outer`, and in the box itself.
fn for_each_item(outer: &[i64], start: &[i64], extents: &[i64], mut f: impl FnMut(usize, usize)) {
    for nth in 0..len_of(extents) {
        let (mut rest, mut stride, mut at) = (nth, 1, 0);
        for dim in (0..extents.len()).rev() {
            at += (start[dim] as usize + rest % extents[dim] as usize) * stride;
            rest /= extents[dim] as usize;
            stride *= outer[dim] as usize;
        }
        f(at, nth);
    }
}

/// Copy a box, item by item.
fn copy_items(
    (src, src_shape, src_start): (&[u8], &[i64], &[i64]),
    (dst, dst_shape, dst_start): (&mut [u8], &[i64], &[i64]),
    extents: &[i64],
    size: usize,
) {
    let mut from = Vec::new();
    for_each_item(src_shape, src_start, extents, |at, _| from.push(at));
    for_each_item(dst_shape, dst_start, extents, |at, nth| {
        let item = &src[from[nth] * size..][..size];
        dst[at * size..][..size].copy_from_slice(item);
    });
}

fn random_slice(shape: &[i64], rng: &mut Rng) -> (Vec<i64>, Vec<i64>) {
    let bounds = shape.iter().map(|&dim| {
        let start = rng.below(dim as usize) as i64;
        (start, start + 1 + rng.below((dim - start) as usize) as i64)
    });
    bounds.unzip()
}

fn storages(dir: &std::path::Path) -> [B2ndStorage; 4] {
    [
        B2ndStorage::in_memory(true),
        B2ndStorage::in_memory(false),
        B2ndStorage::contiguous_urlpath(dir.join("contiguous")),
        B2ndStorage::sparse_urlpath(dir.join("sparse")),
    ]
}

#[derive(Clone, Copy, PartialEq)]
enum Source {
    Data,
    /// Special chunks, with one box written.
    Zeros,
    Uninit,
}

fn check_slices(
    (shape, chunkshape, blockshape): (&[i64], &[i32], &[i32]),
    size: usize,
    source: Source,
    storage: B2ndStorage,
    rng: &mut Rng,
) {
    let mut cparams = CParams {
        typesize: size as i32,
        nthreads: 1 + rng.below(2) as i16,
        ..Default::default()
    };
    if rng.below(3) == 0 {
        cparams.filters[4] = BLOSC_DELTA;
    }
    let dparams = DParams {
        nthreads: 1 + rng.below(2) as i16,
        ..Default::default()
    };
    let meta = B2ndMeta::new(
        shape.to_vec(),
        chunkshape.to_vec(),
        blockshape.to_vec(),
        "",
        0,
    );
    let ctx = b2nd_create_ctx_with_storage(meta.unwrap(), cparams, dparams, Vec::new(), storage);
    let ctx = ctx.unwrap();
    let mut data: Vec<u8> = (0..len_of(shape) * size)
        .map(|_| rng.below(256) as u8)
        .collect();
    let mut array = match source {
        Source::Data => b2nd_from_cbuffer_ctx_c(&ctx, &data, data.len() as i64),
        Source::Zeros => b2nd_zeros_ctx_c(&ctx),
        Source::Uninit => b2nd_uninit_ctx_c(&ctx),
    }
    .1
    .unwrap();
    if source != Source::Data {
        data.fill(0);
        assert_eq!(array.to_dense_buffer().unwrap(), data);
    }

    for round in 0..12 {
        let (start, stop) = random_slice(shape, rng);
        let extents: Vec<i64> = start.iter().zip(&stop).map(|(a, b)| b - a).collect();
        // Where the slice is in a larger buffer.
        let pad: Vec<i64> = extents.iter().map(|_| rng.below(3) as i64).collect();
        let dims = extents.iter().zip(&pad);
        let buffershape: Vec<i64> = dims.map(|(a, b)| a + b + rng.below(3) as i64).collect();
        let nbytes = len_of(&buffershape) * size;
        let mut origin = 0;
        let ones = vec![1; shape.len()];
        for_each_item(&buffershape, &pad, &ones, |at, _| origin = at * size);
        let mut span = 0;
        let zeros = vec![0; shape.len()];
        for_each_item(&buffershape, &zeros, &extents, |at, _| {
            span = (at + 1) * size
        });

        let mut expected = vec![UNTOUCHED; nbytes];
        let slice = (&data[..], shape, &start[..]);
        copy_items(slice, (&mut expected, &buffershape, &pad), &extents, size);
        let mut out = vec![UNTOUCHED; nbytes];
        let read = |out: &mut [u8], stop: &[i64], buffershape: &[i64]| {
            let len = out.len() as i64;
            b2nd_get_slice_cbuffer_into(&array, &start, stop, out, buffershape, len)
        };
        assert_eq!(read(&mut out[origin..], &stop, &buffershape), 0);
        assert!(
            out == expected,
            "{shape:?} {start:?} {stop:?} {buffershape:?}"
        );

        out.fill(UNTOUCHED);
        let mut empty = stop.clone();
        empty[0] = start[0];
        assert_eq!(read(&mut out, &empty, &buffershape), 0);
        assert_eq!(read(&mut [], &empty, &buffershape), 0);
        // The exact size is enough.
        assert_eq!(read(&mut out[..span], &stop, &buffershape), 0);
        assert!(read(&mut out[..span - 1], &stop, &buffershape) < 0);
        let mut small = buffershape.clone();
        small[0] = extents[0] - 1;
        assert!(read(&mut out, &stop, &small) < 0);
        let mut outside = stop.clone();
        outside[0] = shape[0] + 1;
        assert!(read(&mut out, &outside, &buffershape) < 0);
        assert!(array
            .read_slice_into(&start, &stop, &buffershape[1..], &mut out)
            .is_err());

        // The other functions put zeros around the slice.
        let mut expected = vec![0; nbytes];
        copy_items(slice, (&mut expected, &buffershape, &zeros), &extents, size);
        out.fill(UNTOUCHED);
        let len = nbytes as i64;
        let rc = b2nd_get_slice_cbuffer_c(&array, &start, &stop, &mut out, &buffershape, len);
        assert_eq!(rc, 0);
        assert!(out == expected);
        out.fill(UNTOUCHED);
        let rc = b2nd_get_slice_cbuffer(&array, &start, &stop, &mut out, &buffershape);
        assert_eq!(rc, 0);
        assert!(out == expected);
        let dense = array.slice_to_dense_buffer(&start, &stop, &buffershape);
        assert!(dense.unwrap() == expected);
        let mut exact = vec![UNTOUCHED; len_of(&extents) * size];
        let len = exact.len() as i64;
        let rc = b2nd_get_slice_cbuffer_c(&array, &start, &stop, &mut exact, &extents, len);
        assert_eq!(rc, 0);
        assert!(exact == array.get_slice(&start, &stop).unwrap());

        if round % 4 == 3 {
            let new: Vec<u8> = (0..nbytes).map(|_| rng.below(256) as u8).collect();
            let slice = array.set_slice_from_dense_buffer(&start, &stop, &buffershape, &new);
            slice.unwrap();
            let from = (&new[..], &buffershape[..], &zeros[..]);
            copy_items(from, (&mut data, shape, &start), &extents, size);
            assert!(array.to_dense_buffer().unwrap() == data);
        }
    }
}

#[test]
fn slices_go_to_their_place_in_a_buffer() {
    let mut rng = Rng(0x9E37_79B9_7F4A_7C15);
    let shapes: [(&[i64], &[i32], &[i32]); 6] = [
        (&[50], &[12], &[5]),
        (&[21, 17], &[8, 6], &[3, 4]),
        (&[13, 11, 9], &[5, 4, 4], &[2, 2, 3]),
        (&[3, 9, 8, 7], &[1, 4, 3, 4], &[1, 2, 3, 2]),
        (&[16, 12, 10], &[4, 4, 4], &[2, 2, 2]),
        (&[40, 20, 12], &[8, 20, 12], &[2, 10, 12]),
    ];
    for shapes in shapes {
        for size in [1, 2, 3, 4, 7, 8, 16, 300] {
            for source in [Source::Data, Source::Zeros, Source::Uninit] {
                let dir = tempfile::tempdir().unwrap();
                let storage = storages(dir.path())[rng.below(4)].clone();
                check_slices(shapes, size, source, storage, &mut rng);
            }
        }
    }
}

#[test]
fn single_items_and_postfilters() {
    let meta = B2ndMeta::with_default_dtype(Vec::new(), Vec::new(), Vec::new(), 8).unwrap();
    let cparams = CParams {
        typesize: 8,
        ..Default::default()
    };
    let scalar = B2ndArray::uninit(meta, cparams.clone(), DParams::default()).unwrap();
    let mut out = [UNTOUCHED; 16];
    assert_eq!(
        b2nd_get_slice_cbuffer_into(&scalar, &[], &[], &mut out, &[], 8),
        0
    );
    assert_eq!(out[..8], [0; 8]);
    assert_eq!(out[8..], [UNTOUCHED; 8]);

    // Special chunks have to be unpacked for a postfilter.
    fn postfilter(params: &mut PostfilterParams<'_>) -> i32 {
        for (out, byte) in params.output.iter_mut().zip(params.input) {
            *out = byte + 3;
        }
        0
    }
    let meta = B2ndMeta::with_default_dtype(vec![20], vec![10], vec![5], 8).unwrap();
    let dparams = DParams {
        postfilter: Some(postfilter),
        ..Default::default()
    };
    let zeros = B2ndArray::zeros(meta, cparams, dparams).unwrap();
    assert_eq!(zeros.get_slice(&[3], &[17]).unwrap(), [3; 14 * 8]);
    zeros.read_slice_into(&[4], &[5], &[1], &mut out).unwrap();
    assert_eq!(out[..8], [3; 8]);
}

#[test]
fn rows_of_every_length() {
    let mut rng = Rng(7);
    let src: Vec<u8> = (0..60_000).map(|_| rng.below(256) as u8).collect();
    let mut check = |src_shape: &[i64], dst_shape: &[i64], extents: &[i64], size: usize| {
        let mut place = |shape: &[i64]| -> Vec<i64> {
            let dims = shape.iter().zip(extents);
            dims.map(|(outer, inner)| rng.below((outer - inner + 1) as usize) as i64)
                .collect()
        };
        let (from, to) = (place(src_shape), place(dst_shape));
        let stop: Vec<i64> = from.iter().zip(extents).map(|(a, b)| a + b).collect();
        let src = &src[..len_of(src_shape) * size];
        let mut expected = vec![UNTOUCHED; len_of(dst_shape) * size];
        let mut out = expected.clone();
        copy_items(
            (src, src_shape, &from),
            (&mut expected, dst_shape, &to),
            extents,
            size,
        );
        copy_buffer2(src, src_shape, &from, &stop, &mut out, dst_shape, &to, size).unwrap();
        assert!(
            out == expected,
            "{src_shape:?} {dst_shape:?} {extents:?} {size}"
        );
    };
    for size in [1, 2, 4] {
        for row in 1..=130 {
            check(&[5, row + 3], &[4, row + 1], &[3, row], size);
            check(&[5, row], &[4, row], &[3, row], size);
        }
    }
    let mut rng = Rng(8);
    for _ in 0..2000 {
        let ndim = 1 + rng.below(16);
        let max = [40, 12, 8, 6, 4, 3, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2][ndim - 1];
        let mut random = |max: usize| (0..ndim).map(|_| rng.below(max) as i64).collect::<Vec<_>>();
        let extents: Vec<i64> = random(max).iter().map(|dim| dim + 1).collect();
        let mut outer = || -> Vec<i64> {
            let pad = random(if ndim < 6 { 3 } else { 1 });
            extents.iter().zip(pad).map(|(a, b)| a + b).collect()
        };
        let (src_shape, dst_shape) = (outer(), outer());
        let size = [1, 2, 3, 4, 8, 16, 20, 33][rng.below(8)];
        if len_of(&src_shape) * size <= src.len() {
            check(&src_shape, &dst_shape, &extents, size);
        }
    }
}

#[test]
fn bad_blocks_give_the_same_error_with_any_threads() {
    let mut rng = Rng(21);
    let (shape, size) = ([64, 96], 4);
    for filter in [BLOSC_NOFILTER, BLOSC_SHUFFLE, BLOSC_DELTA] {
        let meta = B2ndMeta::with_default_dtype(shape.to_vec(), vec![64, 96], vec![32, 32], size);
        let mut cparams = CParams {
            typesize: size as i32,
            ..Default::default()
        };
        cparams.filters[5] = filter;
        let data: Vec<u8> = (0..64 * 96 * size)
            .map(|i| match rng.below(12) {
                0 => rng.below(256) as u8,
                _ => (i / 9) as u8,
            })
            .collect();
        let array = B2ndArray::from_dense_buffer(meta.unwrap(), &data, cparams, DParams::default());
        let array = array.unwrap();
        let frame = array.to_contiguous_frame().unwrap();
        let chunk = array.schunk.chunk(0).unwrap();
        let chunk_at = frame.windows(chunk.len()).position(|part| chunk == *part);
        let chunk_at = chunk_at.unwrap();
        let (mut failed, mut read) = (0, 0);
        for _ in 0..600 {
            let mut bad = frame.clone();
            for _ in 0..3 {
                bad[chunk_at + rng.below(chunk.len())] = rng.below(256) as u8;
            }
            let Ok(mut array) = B2ndArray::from_contiguous_frame(&bad) else {
                continue;
            };
            if array.meta.shape != shape || array.meta.blockshape != [32, 32] {
                continue;
            }
            // The whole chunk, unpacked in the way that does not depend on the array.
            let expected = array.schunk.decompress_chunk(0);
            let (start, stop) = match rng.below(2) {
                0 => (vec![0, 0], shape.to_vec()),
                _ => random_slice(&shape, &mut rng),
            };
            let mut results = Vec::new();
            for threads in [1, 4] {
                array.schunk.dparams.nthreads = threads;
                results.push(array.get_slice(&start, &stop));
            }
            assert_eq!(results[0], results[1]);
            match (&results[0], expected) {
                (Ok(items), Ok(chunk)) if chunk.len() == data.len() => {
                    let block = |x: usize, y: usize| x / 32 * 3 + y / 32;
                    let mut nth = 0;
                    for x in start[0] as usize..stop[0] as usize {
                        for y in start[1] as usize..stop[1] as usize {
                            let from = (block(x, y) * 1024 + x % 32 * 32 + y % 32) * size;
                            assert_eq!(items[nth * size..][..size], chunk[from..][..size]);
                            nth += 1;
                        }
                    }
                    read += 1;
                }
                (Err(err), Err(expected)) if len_of(&stop) == len_of(&shape) && start == [0, 0] => {
                    assert_eq!(*err, expected);
                    failed += 1;
                }
                _ => (),
            }
        }
        assert!(failed > 5 && read > 50, "{failed} {read}");
    }
}

#[test]
fn threads_write_large_blocks_side_by_side() {
    let mut rng = Rng(5);
    let shape = [70, 90, 50];
    for (codec, clevel, size) in [
        (BLOSC_LZ4, 5, 1),
        (BLOSC_ZSTD, 1, 4),
        (BLOSC_BLOSCLZ, 5, 8),
        // Chunks that are only copied.
        (BLOSC_LZ4, 0, 4),
    ] {
        let meta =
            B2ndMeta::with_default_dtype(shape.to_vec(), vec![40, 33, 50], vec![16, 11, 20], size);
        let cparams = CParams {
            typesize: size as i32,
            compcode: codec,
            clevel,
            ..Default::default()
        };
        let data: Vec<u8> = (0..len_of(&shape) * size)
            .map(|i| (i / 100) as u8 ^ (rng.below(20) == 0) as u8)
            .collect();
        let dparams = DParams {
            nthreads: 4,
            ..Default::default()
        };
        let array = B2ndArray::from_dense_buffer(meta.unwrap(), &data, cparams, dparams).unwrap();
        let dir = tempfile::tempdir().unwrap();
        array
            .schunk
            .write_contiguous_frame_path(dir.path().join("a"))
            .unwrap();
        let file = B2ndArray::open(dir.path().join("a")).unwrap();
        for _ in 0..40 {
            let (start, stop) = random_slice(&shape, &mut rng);
            let extents: Vec<i64> = start.iter().zip(&stop).map(|(a, b)| b - a).collect();
            let mut expected = vec![0; len_of(&extents) * size];
            let slice = (&data[..], &shape[..], &start[..]);
            copy_items(slice, (&mut expected, &extents, &[0; 3]), &extents, size);
            assert!(array.get_slice(&start, &stop).unwrap() == expected);
            assert!(file.get_slice(&start, &stop).unwrap() == expected);
        }
        assert!(array.to_dense_buffer().unwrap() == data);
    }
}

#[test]
fn threads_fill_chunks_like_one_thread() {
    let mut rng = Rng(6);
    let shape = [90, 110, 100];
    // Above and below the size from which threads share the copy, with and without padding.
    for (codec, chunks, blocks, size) in [
        (BLOSC_LZ4, vec![80, 90, 80], vec![16, 32, 30], 4),
        (BLOSC_BLOSCLZ, vec![90, 55, 100], vec![90, 1, 100], 1),
        (BLOSC_ZSTD, vec![64, 64, 64], vec![5, 7, 9], 3),
        (BLOSC_LZ4, vec![20, 110, 100], vec![20, 110, 100], 2),
        (BLOSC_LZ4, vec![16, 16, 16], vec![8, 8, 8], 4),
    ] {
        let bytes = |rng: &mut Rng, len: usize| -> Vec<u8> {
            (0..len * size)
                .map(|i| (i / 100) as u8 ^ (rng.below(20) == 0) as u8)
                .collect()
        };
        let data = bytes(&mut rng, len_of(&shape));
        let mut arrays = [1, 4].map(|nthreads| {
            let meta =
                B2ndMeta::with_default_dtype(shape.to_vec(), chunks.clone(), blocks.clone(), size);
            let cparams = CParams {
                typesize: size as i32,
                compcode: codec,
                clevel: 1,
                nthreads,
                ..Default::default()
            };
            B2ndArray::from_dense_buffer(meta.unwrap(), &data, cparams, DParams::default()).unwrap()
        });
        let mut expected = data;
        for round in 0..4 {
            let (start, stop) = match round {
                0 => (vec![0; 3], shape.to_vec()),
                _ => random_slice(&shape, &mut rng),
            };
            let extents: Vec<i64> = start.iter().zip(&stop).map(|(a, b)| b - a).collect();
            let items = bytes(&mut rng, len_of(&extents));
            let to = (&mut expected[..], &shape[..], &start[..]);
            copy_items((&items, &extents, &[0; 3]), to, &extents, size);
            for array in &mut arrays {
                array.set_slice(&start, &stop, &items).unwrap();
            }
            let [one, four] = &arrays;
            assert!(four.to_dense_buffer().unwrap() == expected);
            for idx in 0..one.schunk.nchunks() {
                // Also the padding.
                assert!(one.schunk.chunk(idx).unwrap() == four.schunk.chunk(idx).unwrap());
            }
        }
        let [one, four] = arrays.map(|array| {
            let slice = array.slice(&[3, 5, 7], &[89, 105, 95]).unwrap();
            (0..slice.schunk.nchunks())
                .map(|idx| slice.schunk.decompress_chunk(idx).unwrap())
                .collect::<Vec<_>>()
        });
        assert!(one == four);
    }
}
