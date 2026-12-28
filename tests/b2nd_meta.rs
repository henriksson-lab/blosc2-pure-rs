//! Arrays whose metadata is damaged or contradicts their chunks, after the tests
//! test_b2nd_shape_overflow, test_b2nd_meta_mismatch and gen_b2nd_corpus of C-Blosc2.

use blosc2_pure_rs::b2nd::*;
use blosc2_pure_rs::compress::{compress, CParams, DParams};
use blosc2_pure_rs::constants::*;
use blosc2_pure_rs::schunk::{
    blosc2_get_slice_nchunks, blosc2_schunk_append_buffer, blosc2_schunk_append_chunk, Schunk,
};

/// A shape[0] that bit flips left in a fuzzed frame of 25 chunks.
const HUGE_DIM: i64 = 137_438_953_481;

fn cparams(typesize: i32) -> CParams {
    CParams {
        typesize,
        ..Default::default()
    }
}

/// The metalayer for any shapes, also ones that [`B2ndMeta::serialize`] refuses.
fn raw_meta(shape: &[i64], chunkshape: &[i32], blockshape: &[i32], dtype: &str) -> Vec<u8> {
    let ndim = shape.len() as u8;
    let mut out = vec![0x97, 0, ndim, 0x90 + ndim];
    for dim in shape {
        out.push(0xd3);
        out.extend(dim.to_be_bytes());
    }
    for dims in [chunkshape, blockshape] {
        out.push(0x90 + ndim);
        for dim in dims {
            out.push(0xd2);
            out.extend(dim.to_be_bytes());
        }
    }
    out.extend([0, 0xdb]);
    out.extend((dtype.len() as i32).to_be_bytes());
    out.extend(dtype.as_bytes());
    out
}

fn schunk_with_meta(
    shape: &[i64],
    chunkshape: &[i32],
    blockshape: &[i32],
    dtype: &str,
    typesize: i32,
) -> Schunk {
    let mut schunk = Schunk::new(cparams(typesize), DParams::default());
    let meta = raw_meta(shape, chunkshape, blockshape, dtype);
    schunk.add_metalayer(B2ND_METALAYER_NAME, &meta).unwrap();
    schunk
}

fn open_code(schunk: Schunk) -> i32 {
    let (code, array) = b2nd_from_schunk_c(schunk);
    assert_eq!(code == 0, array.is_some());
    code
}

/// Code of opening an array with `nchunks` chunks of `chunk_nbytes`, or of the right size.
fn from_crafted(
    shape: &[i64],
    chunks: &[i32],
    dtype: &str,
    typesize: i32,
    nchunks: usize,
    chunk_nbytes: Option<i32>,
) -> i32 {
    let mut schunk = schunk_with_meta(shape, chunks, chunks, dtype, typesize);
    let chunk_nbytes = chunk_nbytes.unwrap_or(typesize * chunks.iter().product::<i32>());
    let data: Vec<u8> = (0..chunk_nbytes).map(|i| (i * 7) as u8).collect();
    let chunk = compress(&data, &cparams(1)).unwrap();
    for _ in 0..nchunks {
        assert!(blosc2_schunk_append_chunk(&mut schunk, &chunk, true) > 0);
    }
    open_code(schunk)
}

#[test]
fn overflowing_shapes_are_refused() {
    let big = 65536;
    for (shape, chunkshape, blockshape) in [
        ([65536, 65536], [big, 1], [big, big]),
        ([65536, 65536], [big, big], [1, 1]),
        ([1 << 62, 4], [1, 1], [1, 1]),
        // Rounded up to chunks.
        ([i64::MAX, 1], [2, 1], [1, 1]),
        ([(1 << 62) - 1, 2], [2, 1], [1, 1]),
    ] {
        let schunk = schunk_with_meta(&shape, &chunkshape, &blockshape, "|u1", 1);
        assert_eq!(open_code(schunk), BLOSC2_ERROR_INVALID_PARAM);
        let meta = B2ndMeta::new(
            shape.to_vec(),
            chunkshape.to_vec(),
            blockshape.to_vec(),
            "",
            0,
        );
        assert!(meta.is_err());
    }
    let parts = |shape: [i64; 2], chunkshape: [i32; 2], blockshape: [i32; 2]| {
        b2nd_create_ctx_parts_c(
            shape.to_vec(),
            chunkshape.to_vec(),
            blockshape.to_vec(),
            None,
            0,
            cparams(1),
            DParams::default(),
            Vec::new(),
        )
    };
    assert!(parts([65536; 2], [big; 2], [big; 2]).1.is_none());

    let array = b2nd_zeros_ctx_c(&parts([20, 10], [7, 5], [3, 5]).1.unwrap());
    let array = array.1.unwrap();
    let slice = array.slice_to_dense_buffer(&[1, 1], &[3, 4], &[2, 3]);
    assert_eq!(slice.unwrap(), [0; 6]);
    let (code, array) = b2nd_empty_ctx_c(&parts([0, 0], [0, 0], [0, 0]).1.unwrap());
    assert_eq!(code, 0);
    assert_eq!(array.unwrap().to_dense_buffer().unwrap(), []);
}

/// Chunks of different sizes are not checked when opening, so that a slice is the first
/// to need a buffer for the chunk, which is too large.
#[test]
fn oversized_chunk_buffers_are_refused() {
    let dim = 1_073_741_952;
    let mut schunk = schunk_with_meta(&[dim], &[dim as i32], &[128], "|u1", 4);
    assert!(open_code(schunk.clone()) < 0);
    assert_eq!(blosc2_schunk_append_buffer(&mut schunk, &[0; 4]), 1);
    assert_eq!(blosc2_schunk_append_buffer(&mut schunk, &[0; 8]), 2);
    let array = B2ndArray::from_schunk(schunk).unwrap();
    let mut out = [0; 8];
    assert!(b2nd_get_slice_cbuffer_c(&array, &[0], &[1], &mut out, &[1], 8) < 0);
    assert!(array.slice_to_dense_buffer(&[0], &[1], &[1]).is_err());
}

#[test]
fn arrays_that_contradict_their_chunks_are_refused() {
    const BAD: i32 = BLOSC2_ERROR_INVALID_HEADER;
    let (shape, chunks) = ([10], [5]);
    let open = |dtype, typesize, nchunks, chunk_nbytes| {
        from_crafted(&shape, &chunks, dtype, typesize, nchunks, chunk_nbytes)
    };
    // More chunks than needed are fine, missing ones are not.
    assert_eq!(open("<i4", 4, 2, None), 0);
    assert_eq!(open("<i4", 4, 3, None), 0);
    assert_eq!(open("<i4", 4, 1, None), BAD);
    let huge = from_crafted(&[HUGE_DIM, 193], &[16, 193], "<i2", 2, 25, None);
    assert_eq!(huge, BAD);
    assert_eq!(from_crafted(&[0, 5], &[4, 5], "<i4", 4, 0, None), 0);
    assert_eq!(from_crafted(&[], &[], "<f8", 8, 1, None), 0);
    assert_eq!(from_crafted(&[], &[], "<f8", 8, 0, None), BAD);
    let wide = from_crafted(
        &[2, 1 << 40, 1 << 20],
        &[1, 1 << 20, 1 << 10],
        "|u1",
        1,
        1,
        Some(8),
    );
    assert_eq!(wide, BAD);

    assert_eq!(open("<f8", 24, 2, Some(40)), BAD);
    assert_eq!(open("|u1", 4, 2, Some(5)), BAD);
    // The dtype does not matter: C stored "|u1" for many arrays.
    assert_eq!(open("|u1", 8, 2, None), 0);
    assert_eq!(open("|u1", 300, 2, None), 0);
    assert_eq!(open("<U10", 40, 2, None), 0);
    assert_eq!(open("[('a', '<i4'), ('b', '<f8')]", 12, 2, None), 0);
}

/// Resize an array in a file, then change `value` in its frame. All ways to open it as
/// an array must fail while the super-chunk still opens.
fn open_damaged(dtype: &str, typesize: i32, at: Option<usize>, value: &[u8]) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("array.b2nd");
    let nbytes = 11 * 16 * typesize as usize;
    let data: Vec<u8> = (0..nbytes).map(|i| (i % 251) as u8).collect();
    let meta = B2ndMeta::new(vec![11, 16], vec![3, 16], vec![3, 8], dtype, 0).unwrap();
    let array = B2ndArray::from_dense_buffer(meta, &data, cparams(typesize), DParams::default());
    std::fs::write(&path, array.unwrap().to_contiguous_frame().unwrap()).unwrap();
    let mut array = B2ndArray::open(&path).unwrap();
    array.resize(vec![22, 16]).unwrap();
    let mut array = B2ndArray::open(&path).unwrap();
    array.resize(vec![4, 16]).unwrap();
    let array = B2ndArray::open(&path).unwrap();
    assert_eq!(array.shape(), [4, 16]);

    let mut frame = std::fs::read(&path).unwrap();
    let at = at.unwrap_or_else(|| {
        let meta = array.meta.serialize().unwrap();
        let start = frame.windows(meta.len()).position(|bytes| bytes == meta);
        start.unwrap() + 5
    });
    frame[at..at + value.len()].copy_from_slice(value);
    std::fs::write(&path, &frame).unwrap();

    let name = path.to_str().unwrap();
    assert_eq!(b2nd_open_c(name).0, BLOSC2_ERROR_INVALID_HEADER);
    assert_eq!(b2nd_open_offset_c(name, 0).0, BLOSC2_ERROR_INVALID_HEADER);
    let from_cframe = b2nd_from_cframe_c(&frame, frame.len() as i64, true);
    assert_eq!(from_cframe.0, BLOSC2_ERROR_INVALID_HEADER);
    let schunk = Schunk::open(name).unwrap();
    let nchunks = blosc2_get_slice_nchunks(&schunk, &[0, 0], &[1, 1]);
    assert!(nchunks.0 < 0);
    assert_eq!(open_code(schunk), BLOSC2_ERROR_INVALID_HEADER);
}

#[test]
fn damaged_frames_do_not_open_as_arrays() {
    const TYPESIZE_AT: usize = 48;
    open_damaged("<f8", 8, Some(TYPESIZE_AT), &24i32.to_be_bytes());
    open_damaged("|u1", 4, Some(TYPESIZE_AT), &(4 + 65536i32).to_be_bytes());
    open_damaged("<f8", 8, None, &HUGE_DIM.to_be_bytes());
}

/// Changes of the shape of an array that has nothing in one dimension, or no chunks.
#[test]
fn changes_out_of_range_are_refused() {
    let zeros = |shape: [i64; 2], chunks: [i32; 2]| {
        let meta =
            B2ndMeta::with_default_dtype(shape.to_vec(), chunks.to_vec(), chunks.to_vec(), 1);
        B2ndArray::zeros(meta.unwrap(), cparams(1), DParams::default()).unwrap()
    };
    const BAD: i32 = BLOSC2_ERROR_INVALID_PARAM;

    let mut unchunked = zeros([0, 0], [0, 0]);
    assert_eq!(b2nd_resize_c(&mut unchunked, vec![0, 0], None), 0);
    for shape in [vec![2, 2], vec![2, 0], vec![0, -1]] {
        assert_eq!(b2nd_resize_c(&mut unchunked, shape, None), BAD);
    }
    assert_eq!(b2nd_append_axis_c(&mut unchunked, &[1], 1, 0), BAD);
    assert_eq!(b2nd_insert_axis_c(&mut unchunked, &[1], 1, 0, 0), BAD);
    assert_eq!(b2nd_delete_axis_c(&mut unchunked, 0, 0, 1), BAD);

    let mut empty = zeros([4, 0], [2, 2]);
    for data in [&[][..], &[1]] {
        assert_eq!(
            b2nd_append_axis_c(&mut empty, data, data.len() as i64, 0),
            BAD
        );
        assert_eq!(
            b2nd_insert_axis_c(&mut empty, data, data.len() as i64, 0, 0),
            BAD
        );
    }
    assert_eq!(b2nd_append_axis_c(&mut empty, &[1; 8], 8, 1), 0);
    assert_eq!(empty.shape(), [4, 2]);
    assert_eq!(empty.to_dense_buffer().unwrap(), [1; 8]);

    let mut array = zeros([4, 4], [2, 2]);
    let frame = array.to_contiguous_frame().unwrap();
    for start in [vec![-2, 0], vec![5, 0], vec![1, 0]] {
        assert_eq!(b2nd_resize_c(&mut array, vec![6, 4], Some(&start)), BAD);
    }
    for (axis, start, size) in [(-1, 0, 4), (2, 0, 4), (0, -2, 4), (0, 5, 4), (0, 0, -4)] {
        assert_eq!(
            b2nd_insert_axis_c(&mut array, &[1; 8], size, axis, start),
            BAD
        );
    }
    for (axis, size) in [(-1, 4), (2, 4), (0, -4), (0, 3)] {
        assert_eq!(b2nd_append_axis_c(&mut array, &[1; 8], size, axis), BAD);
    }
    for (axis, start, len) in [
        (-1, 0, 2),
        (2, 0, 2),
        (0, -2, 2),
        (0, 0, -2),
        (0, 4, -2),
        (0, 0, 6),
        (0, 4, 2),
        (0, 2, i64::MAX),
        (0, i64::MAX, 2),
        (0, 0, i64::MIN),
    ] {
        assert_eq!(b2nd_delete_axis_c(&mut array, axis, start, len), BAD);
    }
    assert_eq!(array.to_contiguous_frame().unwrap(), frame);
}
