//! Damaged frames and wrong arguments that C-Blosc2 3.1 learned to refuse, made like in
//! its tests: `test_frame_malformed_offsets.c`, `test_frame_malformed_trailer_len.c`,
//! `test_frame_metalayer_overflow.c`, `test_frame_trailer_neg_nvlmeta.c`,
//! `test_frame_lazychunk_malformed_cbytes.c`, `test_schunk_frame.c`,
//! `test_insert_chunk_reopen.c`, `test_reorder_offsets_negative.c`,
//! `test_schunk_negative_index.c`, `test_b2nd_deserialize_meta_security.c`,
//! `test_b2nd_zero_chunkshape_nonzero_shape.c` and `test_b2nd_chunk_overflow.c`.
#[cfg(feature = "_ffi")]
mod common;

use blosc2_pure_rs::b2nd::*;
use blosc2_pure_rs::compress::{compress, CParams, DParams};
use blosc2_pure_rs::constants::*;
use blosc2_pure_rs::schunk::*;
use std::path::PathBuf;

const HEADER_LEN: usize = 11;
const FRAME_LEN: usize = 16;
const CBYTES: usize = 39;
/// Of the length of the trailer, counted from the end of the frame.
const TRAILER_LEN: usize = 22;

fn temp_path(name: &str) -> PathBuf {
    std::env::temp_dir().join(format!("frame_checks_{name}_{}", std::process::id()))
}

fn numbers(start: i32) -> Vec<u8> {
    (start..start + 256).flat_map(i32::to_le_bytes).collect()
}

fn schunk_of(nchunks: i32) -> Schunk {
    let cparams = CParams {
        typesize: 4,
        ..Default::default()
    };
    let mut schunk = Schunk::new(cparams, DParams::default());
    for idx in 0..nchunks {
        schunk.append_buffer(&numbers(idx)).unwrap();
    }
    schunk
}

fn put(frame: &mut [u8], pos: usize, value: u32) {
    frame[pos..pos + 4].copy_from_slice(&value.to_be_bytes());
}

fn header_len(frame: &[u8]) -> usize {
    u32::from_be_bytes(frame[HEADER_LEN..HEADER_LEN + 4].try_into().unwrap()) as usize
}

fn offsets_pos(frame: &[u8]) -> usize {
    let cbytes = u64::from_be_bytes(frame[CBYTES..CBYTES + 8].try_into().unwrap());
    header_len(frame) + cbytes as usize
}

/// All ways to open the frame give an error, also those of C.
fn assert_refused(frame: &[u8], what: &str) {
    assert!(Schunk::from_contiguous_frame(frame).is_err(), "{what}");
    let len = frame.len() as i64;
    let owned = blosc2_schunk_from_buffer_owned_c(frame.to_vec(), len, false);
    assert!(owned.0 < 0 && owned.1.is_none(), "{what}, owned");
    let path = temp_path("refused");
    std::fs::write(&path, frame).unwrap();
    assert!(
        Schunk::open(path.to_str().unwrap()).is_err(),
        "{what}, file"
    );
    assert!(Schunk::open_lazy_frame(&path).is_err(), "{what}, lazy");
    std::fs::remove_file(&path).unwrap();
    #[cfg(feature = "_ffi")]
    unsafe {
        let mut frame = frame.to_vec();
        let schunk = common::ffi::blosc2_schunk_from_buffer(frame.as_mut_ptr(), len, true);
        assert!(schunk.is_null(), "{what}, C");
    }
}

/// Tests of this file run one after another, as some use the same file.
fn guard() -> impl Sized {
    static LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
    (
        LOCK.lock().unwrap_or_else(|poisoned| poisoned.into_inner()),
        #[cfg(feature = "_ffi")]
        common::Blosc2::new(),
    )
}

#[test]
fn damaged_headers_and_trailers() {
    let _guard = guard();
    let frame = schunk_of(1).to_contiguous_frame().unwrap();
    let mut bad = frame.clone();
    bad[2] ^= 1;
    assert_refused(&bad, "magic");
    assert_refused(&bad[..86], "short buffer");
    assert_refused(&frame[..86], "short buffer with right magic");

    for len in [
        0,
        86,
        111,
        frame.len() as u64 + 1,
        1 << 40,
        i64::MAX as u64,
        u64::MAX,
    ] {
        let mut bad = frame.clone();
        bad[FRAME_LEN..FRAME_LEN + 8].copy_from_slice(&len.to_be_bytes());
        assert_refused(&bad, &format!("frame of {len} bytes"));
    }
    // The same for a frame somewhere in a file.
    let path = temp_path("offset");
    std::fs::write(&path, [&[7; 50][..], &frame].concat()).unwrap();
    let lazy = Schunk::open_lazy_frame_at(&path, 50).unwrap();
    assert_eq!(lazy.decompress_all().unwrap(), numbers(0));
    for offset in [
        -1,
        i64::MIN,
        49,
        51,
        50 + frame.len() as i64,
        1 << 40,
        i64::MAX,
    ] {
        assert!(blosc2_schunk_open_offset_c(&path, offset).1.is_none());
        assert!(blosc2_schunk_open_lazy_offset_c(&path, offset).1.is_none());
    }
    std::fs::write(&path, [&[7; 50][..], &frame[..frame.len() - 1]].concat()).unwrap();
    assert!(Schunk::open_lazy_frame_at(&path, 50).is_err());
    std::fs::remove_file(&path).unwrap();

    let trailer_len = frame.len() - TRAILER_LEN;
    for len in [
        u32::MAX,
        i32::MAX as u32,
        24,
        0,
        frame.len() as u32 + 1,
        frame.len() as u32 - 86,
    ] {
        let mut bad = frame.clone();
        put(&mut bad, trailer_len, len);
        assert_refused(&bad, &format!("trailer of {len} bytes"));
    }
}

/// The frame with other chunk offsets, or numbers of chunk files.
fn with_offsets(frame: &[u8], start: usize, offsets: &[i64]) -> Vec<u8> {
    let cbytes = u32::from_le_bytes(frame[start + 12..start + 16].try_into().unwrap()) as usize;
    let cparams = CParams {
        typesize: 8,
        ..Default::default()
    };
    let offsets: Vec<u8> = offsets.iter().flat_map(|i| i.to_le_bytes()).collect();
    let mut changed = frame[..start].to_vec();
    changed.extend(compress(&offsets, &cparams).unwrap());
    changed.extend_from_slice(&frame[start + cbytes..]);
    let len = changed.len() as u64;
    changed[FRAME_LEN..FRAME_LEN + 8].copy_from_slice(&len.to_be_bytes());
    changed
}

#[test]
fn damaged_chunk_offsets() {
    let _guard = guard();
    let frame = schunk_of(32).to_contiguous_frame().unwrap();
    let start = offsets_pos(&frame);
    let data_len = (start - header_len(&frame)) as i64;
    let offsets = Schunk::from_contiguous_frame(&frame)
        .unwrap()
        .frame_get_offsets()
        .unwrap();
    for (offset, what) in [
        (i64::MAX / 4, "far away"),
        (data_len - 31, "without room for a header"),
        (data_len, "at the end"),
    ] {
        assert_refused(&with_offsets(&frame, start, &[offset; 32]), what);
        let mut offsets = offsets.clone();
        offsets[31] = offset;
        assert_refused(&with_offsets(&frame, start, &offsets), what);
    }
    let mut bad = frame.clone();
    let cbytes = u32::from_le_bytes(frame[start + 12..start + 16].try_into().unwrap()) as usize;
    bad[start + 32..start + cbytes].fill(0xff);
    assert_refused(&bad, "offsets that cannot be decompressed");

    // They need not be in ascending order.
    let mut reversed = offsets.clone();
    reversed.reverse();
    #[allow(unused_mut)]
    let mut reversed = with_offsets(&frame, start, &reversed);
    let expected: Vec<u8> = (0..32).rev().flat_map(numbers).collect();
    let schunk = Schunk::from_contiguous_frame(&reversed).unwrap();
    assert_eq!(schunk.decompress_all().unwrap(), expected);
    let path = temp_path("reversed");
    std::fs::write(&path, &reversed).unwrap();
    let lazy = Schunk::open_lazy_frame(&path).unwrap();
    assert_eq!(lazy.decompress_all().unwrap(), expected);
    std::fs::remove_file(&path).unwrap();
    #[cfg(feature = "_ffi")]
    unsafe {
        let len = reversed.len() as i64;
        let schunk = common::ffi::blosc2_schunk_from_buffer(reversed.as_mut_ptr(), len, true);
        assert!(!schunk.is_null());
        common::ffi::blosc2_schunk_free(schunk);
    }
}

/// Position of the length of the content of a metalayer.
fn content_len_pos(frame: &[u8], name: &str, len: usize) -> Option<usize> {
    let name = name.as_bytes();
    let mut marker = vec![0xc6];
    marker.extend_from_slice(&(len as u32).to_be_bytes());
    let named = frame.windows(name.len()).position(|part| part == name)?;
    let content = frame[named..].windows(5).position(|part| part == marker)?;
    Some(named + content + 1)
}

#[test]
fn damaged_metalayers() {
    let _guard = guard();
    let mut schunk = schunk_of(4);
    schunk
        .add_metalayer("ovrfl", &[0xde, 0xad, 0xbe, 0xef])
        .unwrap();
    let frame = schunk.to_contiguous_frame().unwrap();
    let pos = content_len_pos(&frame, "ovrfl", 4).unwrap();
    for len in [1 << 28, i32::MAX as u32, u32::MAX, 1 << 31] {
        let mut bad = frame.clone();
        put(&mut bad, pos, len);
        assert_refused(&bad, &format!("metalayer of {len} bytes"));
    }

    let mut schunk = schunk_of(4);
    let content: Vec<u8> = (0..64).map(|i| 0xa5 ^ i).collect();
    schunk.add_vlmetalayer("vlovr", &content).unwrap();
    let frame = schunk.to_contiguous_frame().unwrap();
    // The content is a chunk, and longer than its data.
    let pos = (64..=128)
        .find_map(|len| content_len_pos(&frame, "vlovr", len))
        .unwrap();
    for len in [1 << 28, i32::MAX as u32, u32::MAX, 1 << 31] {
        let mut bad = frame.clone();
        put(&mut bad, pos, len);
        assert_refused(&bad, &format!("VL-metalayer of {len} bytes"));
    }

    let start = [0x94, 1, 0x93, 0xcd];
    let trailer = frame.windows(4).rposition(|part| part == start).unwrap();
    assert_eq!(frame[trailer + 6..trailer + 9], [0xde, 0, 1]);
    for count in [0xffff, BLOSC2_MAX_VLMETALAYERS as u16 + 1] {
        let mut bad = frame.clone();
        bad[trailer + 7..trailer + 9].copy_from_slice(&count.to_be_bytes());
        assert_refused(&bad, &format!("{count} VL-metalayers"));
    }
}

#[test]
fn metalayers_of_wrong_or_no_size() {
    let _guard = guard();
    let mut schunk = schunk_of(1);
    assert!(blosc2_meta_add_c(&mut schunk, "bad", &[1, 2], -1) < 0);
    assert!(blosc2_vlmeta_add_c(&mut schunk, "bad", &[1, 2], -1, None) < 0);
    assert!(blosc2_meta_add_c(&mut schunk, "bad", &[1, 2], 3) < 0);
    assert!(blosc2_vlmeta_add_c(&mut schunk, "bad", &[1, 2], 3, None) < 0);
    assert!(schunk.metalayers.is_empty() && schunk.vlmetalayers.is_empty());
    assert!(blosc2_meta_add_c(&mut schunk, "empty", &[], 0) >= 0);
    assert!(blosc2_vlmeta_add_c(&mut schunk, "empty", &[], 0, None) >= 0);
    // This only takes address space, as it is refused before it is read.
    let large = vec![0; BLOSC2_MAX_BUFFERSIZE as usize + 1];
    for cparams in [None, Some(CParams::default())] {
        let rc = blosc2_vlmeta_add(&mut schunk, "large", &large, cparams.clone());
        assert_eq!(rc, BLOSC2_ERROR_INVALID_PARAM);
        let rc = blosc2_vlmeta_update(&mut schunk, "empty", &large, cparams);
        assert_eq!(rc, BLOSC2_ERROR_INVALID_PARAM);
    }
    let opened = Schunk::from_contiguous_frame(&schunk.to_contiguous_frame().unwrap()).unwrap();
    assert_eq!(opened.metalayer("empty"), Some(&[][..]));
    assert_eq!(opened.vlmetalayer("empty"), Some(&[][..]));
}

/// C opens a frame without looking at its later chunks. Reading them must be an error.
#[test]
#[cfg_attr(not(unix), ignore = "old handles give an error after a change there")]
fn chunk_that_claims_to_be_larger_than_the_frame() {
    let _guard = guard();
    let mut frame = schunk_of(2).to_contiguous_frame().unwrap();
    let path = temp_path("cbytes");
    std::fs::write(&path, &frame).unwrap();
    let lazy = Schunk::open_lazy_frame(&path).unwrap();
    assert_eq!(lazy.decompress_chunk(1).unwrap(), numbers(1));

    let first = header_len(&frame);
    let cbytes = u32::from_le_bytes(frame[first + 12..first + 16].try_into().unwrap());
    let second = first + cbytes as usize;
    frame[second + 12..second + 16].copy_from_slice(&i32::MAX.to_le_bytes());
    std::fs::write(&path, &frame).unwrap();
    assert!(lazy.decompress_chunk(1).is_err());
    assert!(lazy.lazy_chunk(1).is_err());
    assert_eq!(lazy.decompress_chunk(0).unwrap(), numbers(0));
    if let Ok(lazy) = Schunk::open_lazy_frame(&path) {
        assert!(lazy.decompress_chunk(1).is_err());
        assert!(lazy.lazy_chunk(1).is_err());
        assert!(lazy.get_sparse_items(&[256]).is_err());
    }
    assert!(Schunk::from_contiguous_frame(&frame).is_err());
    std::fs::remove_file(&path).unwrap();
}

#[test]
fn inserted_chunk_after_opening_again() {
    let _guard = guard();
    let path = temp_path("insert");
    let schunk = schunk_of(3);
    schunk.to_file(path.to_str().unwrap()).unwrap();
    let mut schunk = Schunk::open(path.to_str().unwrap()).unwrap();
    let new = compress(&numbers(-5), &schunk.cparams).unwrap();
    assert_eq!(blosc2_schunk_insert_chunk(&mut schunk, 1, &new, true), 4);
    let expected = [0, -5, 1, 2].map(numbers).concat();
    let opened = Schunk::open(path.to_str().unwrap()).unwrap();
    assert_eq!(opened.decompress_all().unwrap(), expected);
    let lazy = Schunk::open_lazy_frame(&path).unwrap();
    assert_eq!(lazy.decompress_all().unwrap(), expected);
    #[cfg(feature = "_ffi")]
    unsafe {
        use common::ffi;
        let c_path = std::ffi::CString::new(path.to_str().unwrap()).unwrap();
        let schunk = ffi::blosc2_schunk_open(c_path.as_ptr());
        assert!(!schunk.is_null());
        let mut dest = vec![0u8; expected.len()];
        for (idx, dest) in dest.chunks_mut(1024).enumerate() {
            let dest = dest.as_mut_ptr().cast();
            let len = ffi::blosc2_schunk_decompress_chunk(schunk, idx as i64, dest, 1024);
            assert_eq!(len, 1024);
        }
        assert_eq!(dest, expected);
        ffi::blosc2_schunk_free(schunk);
    }
    std::fs::remove_file(&path).unwrap();
}

#[test]
fn chunk_indexes_out_of_range() {
    let _guard = guard();
    let path = temp_path("index");
    let frame = schunk_of(1).to_contiguous_frame().unwrap();
    std::fs::write(&path, &frame).unwrap();
    let lazy = Schunk::open_lazy_frame(&path).unwrap();
    for (mut schunk, what) in [
        (schunk_of(1), "memory"),
        (Schunk::from_contiguous_frame(&frame).unwrap(), "frame"),
        (Schunk::open(path.to_str().unwrap()).unwrap(), "file"),
    ] {
        let schunk = &mut schunk;
        let new = compress(&numbers(9), &schunk.cparams).unwrap();
        let wrong = i64::from(BLOSC2_ERROR_INVALID_PARAM);
        let mut dest = [0; 1024];
        for idx in [-1, 1, 2, i64::MIN, i64::MAX] {
            let context = format!("{what}, chunk {idx}");
            let code = BLOSC2_ERROR_INVALID_PARAM;
            assert_eq!(blosc2_schunk_get_chunk(schunk, idx).0, code, "{context}");
            assert_eq!(
                blosc2_schunk_get_lazychunk(schunk, idx).0,
                code,
                "{context}"
            );
            assert_eq!(blosc2_schunk_get_lazychunk(&lazy, idx).0, code, "{context}");
            let rc = blosc2_schunk_decompress_chunk(schunk, idx, &mut dest);
            assert_eq!(rc, code, "{context}");
            let rc = blosc2_schunk_update_chunk(schunk, idx, &new, true);
            assert_eq!(rc, wrong, "{context}");
            let rc = blosc2_schunk_update_chunk_owned(schunk, idx, new.clone());
            assert_eq!(rc, wrong, "{context}");
            assert_eq!(blosc2_schunk_delete_chunk(schunk, idx), wrong, "{context}");
            if idx != 1 {
                let rc = blosc2_schunk_insert_chunk(schunk, idx, &new, true);
                assert_eq!(rc, wrong, "{context}");
                let rc = blosc2_schunk_insert_chunk_owned(schunk, idx, new.clone());
                assert_eq!(rc, wrong, "{context}");
            }
            assert_eq!(schunk.nchunks(), 1);
        }
        assert_eq!(blosc2_schunk_insert_chunk(schunk, 1, &new, true), 2);
        assert_eq!(schunk.decompress_chunk(1).unwrap(), numbers(9));
        for order in [[0, -1], [0, 2], [0, i64::MIN], [1, 1]] {
            assert_eq!(
                blosc2_schunk_reorder_offsets(schunk, &order),
                BLOSC2_ERROR_DATA
            );
        }
        assert_eq!(blosc2_schunk_delete_chunk(schunk, 1), 1);
        assert_eq!(schunk.decompress_all().unwrap(), numbers(0));
    }
    std::fs::remove_file(&path).unwrap();
}

/// The numbers in the names of chunk files have 32 bits.
#[test]
fn sparse_chunk_number_out_of_range() {
    let _guard = guard();
    let path = temp_path("sframe");
    schunk_of(2).write_sparse_frame_dir(&path).unwrap();
    let index_path = path.join("chunks.b2frame");
    let index = std::fs::read(&index_path).unwrap();
    for (id, is_valid) in [(1, true), (1i64 << 32, false), ((1 << 32) + 1, false)] {
        let changed = with_offsets(&index, header_len(&index), &[0, id]);
        std::fs::write(&index_path, &changed).unwrap();
        let opened = Schunk::open(path.to_str().unwrap());
        assert_eq!(opened.is_ok(), is_valid, "chunk file {id}");
        assert_eq!(Schunk::open_lazy_frame(&path).is_ok(), is_valid);
    }
    std::fs::remove_dir_all(&path).unwrap();
}

/// Position of the first chunk length and of the first block length in the metadata.
fn chunk_and_block_pos(ndim: usize) -> (usize, usize) {
    let chunks = 3 + 1 + ndim * 9;
    (chunks + 2, chunks + 1 + ndim * 5 + 2)
}

#[test]
fn damaged_b2nd_metadata() {
    let _guard = guard();
    let meta = B2ndMeta::new(vec![20, 10], vec![7, 5], vec![3, 5], "|u1", 0).unwrap();
    let encoded = meta.serialize().unwrap();
    for len in 0..encoded.len() {
        let result = b2nd_deserialize_meta_c(&encoded[..len]);
        // Old arrays end before the dtype.
        if len != chunk_and_block_pos(2).1 + 9 {
            assert_eq!(result, (BLOSC2_ERROR_FAILURE, None), "{len} bytes");
        }
        assert!(B2ndMeta::deserialize(&encoded[..len]).is_err());
    }
    let (chunk, block) = chunk_and_block_pos(2);
    let dtype_len = encoded.len() - 7;
    assert_eq!(encoded[dtype_len..dtype_len + 4], [0, 0, 0, 3]);
    let mut bad = encoded.clone();
    for len in [u32::MAX, i32::MAX as u32, 1 << 31, 4] {
        put(&mut bad, dtype_len, len);
        assert_eq!(b2nd_deserialize_meta_c(&bad), (BLOSC2_ERROR_FAILURE, None));
        assert!(B2ndMeta::deserialize(&bad).is_err());
    }

    let cparams = CParams {
        typesize: 1,
        ..Default::default()
    };
    let array = B2ndArray::zeros(meta, cparams, DParams::default()).unwrap();
    // No blocks in a chunk, and no chunks for the items of an axis. C divided by zero.
    for zeros in [
        &[block][..],
        &[block + 5],
        &[chunk, block],
        &[chunk + 5, block + 5],
    ] {
        let mut bad = encoded.clone();
        for &pos in zeros {
            put(&mut bad, pos, 0);
        }
        let mut frame = array.to_contiguous_frame().unwrap();
        let pos = frame
            .windows(encoded.len())
            .position(|part| part == encoded);
        frame[pos.unwrap()..][..bad.len()].copy_from_slice(&bad);
        assert!(B2ndArray::from_contiguous_frame(&frame).is_err());
        let mut schunk = Schunk::from_contiguous_frame(&frame).unwrap();
        assert!(B2ndArray::from_schunk(schunk.clone()).is_err());
        schunk = Schunk::from_contiguous_frame(&array.to_contiguous_frame().unwrap()).unwrap();
        assert!(schunk.update_metalayer("b2nd", &bad).is_ok());
        assert!(B2ndArray::from_schunk(schunk).is_err());
        #[cfg(feature = "_ffi")]
        unsafe {
            use common::ffi;
            let mut c_array = std::ptr::null_mut();
            let len = frame.len() as i64;
            let rc = ffi::b2nd_from_cframe(frame.as_mut_ptr(), len, true, &mut c_array);
            assert!(rc < 0 && c_array.is_null());
        }
    }
}

#[test]
fn b2nd_chunks_above_the_size_limit() {
    let size = vec![i32::MAX];
    let meta = B2ndMeta::new(vec![i64::from(i32::MAX)], size, vec![1], "|u1", 0).unwrap();
    let cparams = CParams {
        typesize: 1,
        ..Default::default()
    };
    let (rc, ctx) = b2nd_create_ctx_c(meta, cparams, DParams::default(), Vec::new());
    assert_eq!(rc, BLOSC2_ERROR_SUCCESS);
    let (rc, array) = b2nd_empty_ctx_c(&ctx.unwrap());
    assert_eq!(rc, BLOSC2_ERROR_MAX_BUFSIZE_EXCEEDED);
    assert!(array.is_none());
}
