//! Frames in files and in buffers of the caller, and the functions that compress a buffer
//! into a chunk, after test_schunk_to_buffer_alloc, test_b2nd_chunk_range,
//! test_frame_close_error and test_schunk_buffer of C-Blosc2.

use blosc2_pure_rs::b2nd::*;
use blosc2_pure_rs::compress::*;
use blosc2_pure_rs::constants::*;
use blosc2_pure_rs::schunk::*;
use std::path::Path;

fn cparams() -> CParams {
    CParams {
        typesize: 4,
        ..Default::default()
    }
}

/// The same schunk in memory, from a buffer, and attached to files.
fn in_all_storages(schunk: Schunk, dir: &Path) -> Vec<Schunk> {
    let frame = schunk.to_contiguous_frame();
    let file = dir.join("contiguous");
    schunk.to_file(file.to_str().unwrap()).unwrap();
    let embedded = dir.join("embedded");
    std::fs::write(&embedded, [&b"before"[..], &frame, b"behind"].concat()).unwrap();
    let sparse = dir.join("sparse");
    schunk.write_sparse_frame_dir(&sparse).unwrap();
    vec![
        schunk,
        Schunk::from_contiguous_frame(&frame).unwrap(),
        Schunk::from_owned_contiguous_frame(frame).unwrap(),
        Schunk::open(file.to_str().unwrap()).unwrap(),
        Schunk::open_frame_at(&embedded, 6).unwrap(),
        Schunk::open(sparse.to_str().unwrap()).unwrap(),
    ]
}

#[test]
fn frames_in_buffers_of_the_caller() {
    for is_empty in [false, true] {
        let mut schunk = Schunk::new(cparams(), DParams::default());
        schunk.add_metalayer("meta1", b"abcde").unwrap();
        if !is_empty {
            let nbytes = 200_000;
            let special = [
                blosc2_chunk_zeros_with_cparams(nbytes, &cparams()),
                blosc2_chunk_nans_with_cparams(nbytes, &cparams()),
                blosc2_chunk_uninit_with_cparams(nbytes, &cparams()),
            ];
            let data: Vec<u8> = (0..nbytes as u32 / 4).flat_map(u32::to_le_bytes).collect();
            for chunk in special {
                schunk.append_buffer(&data).unwrap();
                schunk.append_chunk(&chunk.unwrap()).unwrap();
            }
            schunk.append_buffer(&data[..nbytes / 3 / 4 * 4]).unwrap();
        }
        schunk.add_vlmetalayer("vlmeta1", &[7; 1000]).unwrap();
        let dir = tempfile::tempdir().unwrap();
        for schunk in in_all_storages(schunk, dir.path()) {
            let expected = schunk.to_contiguous_frame();
            // A part of the buffer is left.
            let mut out = vec![1; expected.len() + 1];
            let mut asked = Vec::new();
            let len = blosc2_schunk_to_buffer_alloc(&schunk, |len| {
                asked.push(len);
                Some(&mut out)
            });
            assert_eq!(len, expected.len() as i64);
            assert_eq!(asked, [len]);
            assert!(out[..expected.len()] == expected);
            assert_eq!(out[expected.len()], 1);
            assert!(blosc2_schunk_to_buffer_alloc(&schunk, |_| None) < 0);
            assert!(blosc2_schunk_to_buffer_alloc(&schunk, |_| Some(&mut out[1..][..1])) < 0);
        }
    }
}

#[test]
fn chunks_are_where_their_range_says() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("array");
    let shape = vec![40, 50, 61];
    let meta = B2ndMeta::with_default_dtype(shape, vec![10, 20, 16], vec![5, 8, 8], 4).unwrap();
    let storage = B2ndStorage::contiguous_urlpath(&path);
    let ctx = b2nd_create_ctx_with_storage(meta, cparams(), DParams::default(), vec![], storage);
    let mut array = b2nd_zeros_ctx_c(&ctx.unwrap()).1.unwrap();
    let data = (0..40 * 30 * 61u32).map(|i| i.wrapping_mul(2654435761) >> 7);
    let data: Vec<u8> = data.flat_map(u32::to_le_bytes).collect();
    let stop = [40, 30, 61];
    array.set_slice(&[0; 3], &stop, &data).unwrap();

    let check = |schunk: &Schunk, path: &Path, is_in_order: bool| {
        let file = std::fs::read(path).unwrap();
        let mut special = 0;
        for nchunk in 0..schunk.nchunks() {
            let (mut offset, mut nbytes) = (-1, -1);
            let rc = blosc2_schunk_get_chunk_range(schunk, nchunk, &mut offset, &mut nbytes);
            assert_eq!(rc, 0);
            if nbytes == 0 {
                special += 1;
                continue;
            }
            let chunk = schunk.chunk(nchunk).unwrap();
            let range = &file[offset as usize..][..nbytes as usize];
            assert!(range.starts_with(&chunk));
            assert!(!is_in_order || range.len() == chunk.len());
        }
        for nchunk in [-1, schunk.nchunks(), i64::MIN, i64::MAX] {
            assert!(blosc2_schunk_get_chunk_range(schunk, nchunk, &mut 0, &mut 0) < 0);
        }
        special
    };
    let reopened = Schunk::open(path.to_str().unwrap()).unwrap();
    assert!(check(&reopened, &path, false) > 0);
    check(&array.schunk, &path, false);
    // As written at once, and behind other data.
    in_all_storages(reopened, dir.path());
    let written = Schunk::open(dir.path().join("contiguous").to_str().unwrap()).unwrap();
    assert!(check(&written, &dir.path().join("contiguous"), true) > 0);
    let embedded = Schunk::open_frame_at(dir.path().join("embedded"), 6).unwrap();
    assert!(check(&embedded, &dir.path().join("embedded"), true) > 0);
    let sparse = Schunk::open(dir.path().join("sparse").to_str().unwrap()).unwrap();
    assert!(sparse.chunk_range(0).is_err());
    assert!(Schunk::new(cparams(), DParams::default())
        .chunk_range(0)
        .is_err());

    // After other changes.
    let mut array = b2nd_open(path.to_str().unwrap()).unwrap();
    array.resize(vec![70, 50, 61]).unwrap();
    array.set_slice(&[30, 0, 0], &[70, 30, 61], &data).unwrap();
    array
        .schunk
        .reorder_chunks(&(0..array.schunk.nchunks()).rev().collect::<Vec<_>>())
        .unwrap();
    assert!(check(&array.schunk, &path, false) > 0);
}

#[test]
fn flushed_files() {
    let mut schunk = Schunk::new(cparams(), DParams::default());
    schunk.append_buffer(&[3; 4000]).unwrap();
    let dir = tempfile::tempdir().unwrap();
    for mut schunk in in_all_storages(schunk, dir.path()) {
        assert_eq!(blosc2_schunk_flush(&schunk), 0);
        schunk.append_buffer(&[4; 4000]).unwrap();
        assert_eq!(blosc2_schunk_flush(&schunk), 0);
        assert_eq!(schunk.nchunks(), 2);
    }
    let lost = Schunk::open(dir.path().join("contiguous").to_str().unwrap()).unwrap();
    std::fs::remove_file(dir.path().join("contiguous")).unwrap();
    assert_eq!(blosc2_schunk_flush(&lost), BLOSC2_ERROR_FILE_OPEN);

    let meta = B2ndMeta::with_default_dtype(vec![10, 20], vec![5, 10], vec![5, 5], 4).unwrap();
    let array = B2ndArray::zeros(meta, cparams(), DParams::default()).unwrap();
    assert_eq!(b2nd_flush(&array), 0);
    assert_eq!(
        b2nd_flush(&array.expand_dims_view(&[true, false, false]).unwrap()),
        0
    );
}

const NITEMS: usize = 20_000;
const STAMP: i32 = 1 << 20;

fn stamp_prefilter(params: &mut PrefilterParams<'_>) -> i32 {
    let items = params.input.chunks_exact(4);
    for (item, out) in items.zip(params.output.chunks_exact_mut(4)) {
        let item = i32::from_le_bytes(item.try_into().unwrap());
        out.copy_from_slice(&(item + params.nchunk as i32 * STAMP).to_le_bytes());
    }
    0
}

fn numbers(from: i32) -> Vec<u8> {
    let items = (0..NITEMS as i32).map(|i| from + i % 1000);
    items.flat_map(i32::to_le_bytes).collect()
}

#[test]
fn prefilters_get_the_number_of_the_chunk() {
    let dir = tempfile::tempdir().unwrap();
    let new = Schunk::new(cparams(), DParams::default());
    for (case, mut schunk) in in_all_storages(new, dir.path()).into_iter().enumerate() {
        schunk.cparams.prefilter = Some(stamp_prefilter);
        let holds = |schunk: &Schunk, nchunk: i64, from: i32, stamp: i64| {
            assert!(
                schunk.decompress_chunk(nchunk).unwrap() == numbers(from + stamp as i32 * STAMP),
                "{case} {nchunk}"
            );
        };
        for i in 0..5 {
            let rc = blosc2_schunk_append_buffer(&mut schunk, &numbers(i * 1000));
            assert_eq!(rc, i64::from(i) + 1);
        }
        assert_eq!(
            blosc2_schunk_insert_buffer(&mut schunk, 2, &numbers(-7000)),
            6
        );
        holds(&schunk, 1, 1000, 1);
        holds(&schunk, 2, -7000, 2);
        holds(&schunk, 3, 2000, 2);
        assert_eq!(
            blosc2_schunk_insert_buffer(&mut schunk, 6, &numbers(-8000)),
            7
        );
        holds(&schunk, 6, -8000, 6);
        for round in 0..3 {
            for n in (0..7).rev() {
                let data = numbers(round * 100_000 + n as i32 * 10);
                assert_eq!(blosc2_schunk_update_buffer(&mut schunk, n, &data), 7);
            }
        }
        let data = numbers(0);
        assert!(blosc2_schunk_update_buffer(&mut schunk, 7, &data) < 0);
        assert!(blosc2_schunk_update_buffer(&mut schunk, -1, &data) < 0);
        assert!(blosc2_schunk_insert_buffer(&mut schunk, 8, &data) < 0);
        assert!(blosc2_schunk_append_buffer_c(&mut schunk, &data, -1) < 0);
        assert_eq!(schunk.nchunks(), 7);
        assert_eq!(schunk.nbytes, 7 * data.len() as i64);
        let reopened = Schunk::from_contiguous_frame(&schunk.to_contiguous_frame()).unwrap();
        for n in 0..7 {
            holds(&schunk, n, 200_000 + n as i32 * 10, n);
            holds(&reopened, n, 200_000 + n as i32 * 10, n);
        }
    }
}
