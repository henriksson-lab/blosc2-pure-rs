//! Damaged and unusual chunks in super-chunks and frames, after the tests of C-Blosc2 for
//! 28e59ae5, 599b6655, e5086bf5, 533a79cf, b3fa6a2a, 3a55b797, 4a2d0a29, d3b4bdb7, 4ab03ea2,
//! b4b060b9, 7489677e, 34faca6d and fb655025.

use blosc2_pure_rs::compress::{compress, CParams, DParams};
use blosc2_pure_rs::constants::*;
use blosc2_pure_rs::schunk::*;
use std::path::Path;

const CBYTES: usize = 39;
const CHUNKSIZE: usize = 58;
/// Of a chunk.
const NBYTES_AT: usize = 4;
const CBYTES_AT: usize = 12;

fn cparams(typesize: i32, blocksize: i32) -> CParams {
    CParams {
        typesize,
        blocksize,
        ..Default::default()
    }
}

fn numbers(start: i32) -> Vec<u8> {
    (start..start + 256).flat_map(i32::to_le_bytes).collect()
}

fn schunk_of(nchunks: i32, blocksize: i32) -> Schunk {
    let mut schunk = Schunk::new(cparams(4, blocksize), DParams::default());
    for idx in 0..nchunks {
        schunk.append_buffer(&numbers(idx * 256)).unwrap();
    }
    schunk
}

fn header_len(frame: &[u8]) -> usize {
    u32::from_be_bytes(frame[11..15].try_into().unwrap()) as usize
}

fn open_all_ways(frame: &[u8], path: &Path) -> [bool; 3] {
    std::fs::write(path, frame).unwrap();
    [
        Schunk::from_contiguous_frame(frame).is_ok(),
        Schunk::open(path.to_str().unwrap()).is_ok(),
        Schunk::open_lazy_frame(path).is_ok(),
    ]
}

/// A Blosc1 chunk without data has only 16 bytes, so there are no flags of Blosc2 to look at.
/// The bytes behind it must not be taken for them.
#[test]
fn chunks_with_a_short_header() {
    let mut chunk = vec![5, 1, 2, 1, 0, 0, 0, 0, 1, 0, 0, 0, 16, 0, 0, 0];
    for tail in [0, 0xff] {
        chunk.resize(16, 0);
        chunk.resize(64, tail);
        for len in [16, 64] {
            let chunk = &chunk[..len];
            let mut schunk = Schunk::new(cparams(1, 0), DParams::default());
            assert_eq!(blosc2_schunk_append_chunk(&mut schunk, chunk, true), 1);
            assert_eq!(blosc2_schunk_append_chunk(&mut schunk, chunk, true), 2);
            assert_eq!(blosc2_schunk_update_chunk(&mut schunk, 0, chunk, true), 2);
            assert_eq!(blosc2_schunk_insert_chunk(&mut schunk, 1, chunk, true), 3);
            assert_eq!(schunk.decompress_all().unwrap(), []);
        }
    }

    // Byte 0x1e says "VL-blocks" in a longer header. Here it belongs to the data.
    let mut chunk = vec![5, 1, 2, 1, 24, 0, 0, 0, 24, 0, 0, 0, 40, 0, 0, 0];
    chunk.extend([0; 24]);
    chunk[0x1e] = BLOSC2_VL_BLOCKS;
    let mut schunk = Schunk::new(cparams(1, 0), DParams::default());
    assert_eq!(blosc2_schunk_append_chunk(&mut schunk, &chunk, true), 1);
    // Refused if the first chunk counts as one with VL-blocks.
    let other = compress(&[7; 24], &cparams(1, 0)).unwrap();
    assert_eq!(blosc2_schunk_append_chunk(&mut schunk, &other, true), 2);
    assert_eq!(blosc2_schunk_update_chunk(&mut schunk, 1, &chunk, true), 2);
    assert_eq!(blosc2_schunk_insert_chunk(&mut schunk, 1, &other, true), 3);
    let expected = [&chunk[16..], &[7; 24], &chunk[16..]].concat();
    assert_eq!(schunk.decompress_all().unwrap(), expected);
    let opened = Schunk::from_contiguous_frame(&schunk.to_contiguous_frame().unwrap()).unwrap();
    assert_eq!(opened.decompress_all().unwrap(), expected);
}

/// Special chunks have no size of their own in a frame.
#[test]
fn special_chunks_without_a_chunksize() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("frame");
    let mut schunk = Schunk::new(cparams(4, 0), DParams::default());
    schunk.fill_special(1000, 0x1, 400).unwrap();
    let frame = schunk.to_contiguous_frame().unwrap();
    assert_eq!(open_all_ways(&frame, &path), [true; 3]);
    let mut bad = frame;
    assert_eq!(bad[CHUNKSIZE..CHUNKSIZE + 4], 400i32.to_be_bytes());
    for chunksize in [0, -1, i32::MIN] {
        bad[CHUNKSIZE..CHUNKSIZE + 4].copy_from_slice(&chunksize.to_be_bytes());
        assert_eq!(open_all_ways(&bad, &path)[..2], [false; 2], "{chunksize}");
        if let Ok(lazy) = Schunk::open_lazy_frame(&path) {
            assert!(lazy.decompress_chunk(0).is_err(), "{chunksize}");
            assert!(lazy.lazy_chunk(0).is_err(), "{chunksize}");
            assert!(lazy.compressed_chunk_bytes(0).is_err(), "{chunksize}");
        }
    }
}

/// The size in the header of a chunk against that of its file.
#[test]
fn chunk_files_of_another_length() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("sparse");
    schunk_of(2, 0).write_sparse_frame_dir(&path).unwrap();
    let chunk_file = path.join("00000001.chunk");
    let chunk = std::fs::read(&chunk_file).unwrap();

    std::fs::write(&chunk_file, [&chunk[..], &[7; 100]].concat()).unwrap();
    let schunk = Schunk::open(path.to_str().unwrap()).unwrap();
    assert_eq!(schunk.decompress_chunk(1).unwrap(), numbers(256));
    let (code, stored, _) = blosc2_schunk_get_chunk(&schunk, 1);
    assert_eq!(code as usize, chunk.len());
    assert_eq!(&stored.unwrap()[..], chunk);
    let lazy = Schunk::open_lazy_frame(&path).unwrap();
    assert_eq!(lazy.decompress_chunk(1).unwrap(), numbers(256));

    for len in [0, 1, 15, 31, 32, chunk.len() - 1] {
        std::fs::write(&chunk_file, &chunk[..len]).unwrap();
        let schunk = Schunk::open(path.to_str().unwrap()).unwrap();
        assert!(schunk.decompress_chunk(1).is_err(), "{len}");
        assert!(schunk.decompress_all().is_err(), "{len}");
        assert_eq!(schunk.decompress_chunk(0).unwrap(), numbers(0));
        if let Ok(lazy) = Schunk::open_lazy_frame(&path) {
            assert!(lazy.lazy_chunk(1).is_err(), "{len}");
            assert!(lazy.decompress_chunk(1).is_err(), "{len}");
            assert_eq!(lazy.decompress_chunk(0).unwrap(), numbers(0));
        }
    }
}

/// The second chunk of a frame gets a header or block starts that point out of it.
#[test]
fn damaged_block_starts() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("frame");
    let frame = schunk_of(2, 256).to_contiguous_frame().unwrap();
    let first = header_len(&frame);
    let at = |pos: usize| i32::from_le_bytes(frame[pos..pos + 4].try_into().unwrap());
    let second = first + at(first + CBYTES_AT) as usize;
    let cbytes = at(second + CBYTES_AT);
    let damages: [&[(usize, i32)]; 5] = [
        &[(NBYTES_AT, 256 << 20), (CBYTES_AT, i32::MAX)],
        &[(32, -2_000_000_000), (36, 2_000_000_000)],
        &[(32, 10)],
        &[(36, cbytes)],
        &[(36, cbytes + 1)],
    ];
    for damage in damages {
        let mut bad = frame.clone();
        for &(pos, value) in damage {
            bad[second + pos..second + pos + 4].copy_from_slice(&value.to_le_bytes());
        }
        std::fs::write(&path, &bad).unwrap();
        let schunk = Schunk::from_contiguous_frame(&bad);
        let data = schunk.map(|schunk| schunk.decompress_chunk(1));
        assert!(!matches!(data, Ok(Ok(_))), "{damage:?}");
        if let Ok(lazy) = Schunk::open_lazy_frame(&path) {
            // A block without data at the very end is only noticed when it is unpacked.
            if *damage != [(36, cbytes)] {
                assert!(lazy.lazy_chunk(1).is_err(), "{damage:?}");
            }
            assert!(lazy.decompress_chunk(1).is_err(), "{damage:?}");
            assert!(lazy.get_sparse_items(&[256, 511]).is_err(), "{damage:?}");
            assert_eq!(lazy.decompress_chunk(0).unwrap(), numbers(0));
        }
    }
}

/// Sizes of the data section that do not fit, in frames of every kind.
#[test]
fn damaged_sizes_of_the_data() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("frame");
    let mut variable = schunk_of(1, 0);
    variable.append_buffer(&numbers(0)[..100]).unwrap();
    variable.append_buffer(&numbers(0)).unwrap();
    for (what, schunk) in [
        ("fixed", schunk_of(2, 0)),
        ("variable", variable),
        ("empty", schunk_of(0, 0)),
    ] {
        let frame = schunk.to_contiguous_frame().unwrap();
        assert_eq!(open_all_ways(&frame, &path), [true; 3], "{what}");
        for cbytes in [
            -1,
            i64::MIN,
            i64::MAX,
            i64::MAX - header_len(&frame) as i64 + 1,
        ] {
            let mut bad = frame.clone();
            bad[CBYTES..CBYTES + 8].copy_from_slice(&cbytes.to_be_bytes());
            assert_eq!(open_all_ways(&bad, &path), [false; 3], "{what} {cbytes}");
        }
        let path = dir.path().join(what);
        schunk.write_sparse_frame_dir(&path).unwrap();
        let index = path.join("chunks.b2frame");
        let mut bad = std::fs::read(&index).unwrap();
        for cbytes in [-1, i64::MIN] {
            bad[CBYTES..CBYTES + 8].copy_from_slice(&i64::to_be_bytes(cbytes));
            std::fs::write(&index, &bad).unwrap();
            assert!(Schunk::open(path.to_str().unwrap()).is_err(), "{what}");
            assert!(Schunk::open_lazy_frame(&path).is_err(), "{what}");
        }
    }
}

/// The content of a VL-metalayer is a chunk, so it cannot be shorter than its header.
#[test]
fn short_vlmetalayer_content() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("frame");
    let mut schunk = schunk_of(1, 0);
    schunk.add_vlmetalayer("vlmeta", &[1, 2, 3, 4]).unwrap();
    let frame = schunk.to_contiguous_frame().unwrap();
    let marker = [0xc6, 0, 0, 0, 36];
    let at = frame.windows(5).rposition(|part| part == marker).unwrap();
    for len in [0, 1, 4, 15, 16, 31] {
        let mut bad = frame.clone();
        bad[at + 4] = len;
        assert_eq!(open_all_ways(&bad, &path), [false; 3], "{len}");
    }
}

/// Frames without chunks have no index that could be copied.
#[test]
fn frames_without_chunks() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("frame");
    let mut schunk = schunk_of(0, 0);
    schunk.add_vlmetalayer("vlmeta", &[7; 100]).unwrap();
    schunk.to_file(path.to_str().unwrap()).unwrap();
    let opened = Schunk::open(path.to_str().unwrap()).unwrap();
    let copy = Schunk::from_contiguous_frame(&opened.to_contiguous_frame().unwrap()).unwrap();
    for schunk in [&opened, &copy] {
        assert_eq!((schunk.nchunks(), schunk.nbytes), (0, 0));
        assert_eq!(schunk.vlmetalayer("vlmeta"), Some(&[7; 100][..]));
        assert_eq!(schunk.frame_get_offsets().unwrap(), []);
    }
}
