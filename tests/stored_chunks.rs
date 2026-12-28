//! Saving keeps the chunks as they are stored, copies hold the data as it is read, and
//! VL-metalayers are not data of chunks. After the tests test_vlmeta_prepostfilter,
//! test_schunk_to_buffer_filters, test_b2nd_save_filters, test_b2nd_large_typesize,
//! test_b2nd_expand_dims and test_b2nd_squeeze of C-Blosc2.

use blosc2_pure_rs::b2nd::*;
use blosc2_pure_rs::compress::{CParams, DParams, PostfilterParams, PrefilterParams};
use blosc2_pure_rs::constants::*;
use blosc2_pure_rs::schunk::*;
use std::cell::Cell;
use std::path::Path;

const NITEMS: i32 = 4 * 3000;
const ADD: i32 = 1_000_000;

thread_local! {
    static PREFILTERED: Cell<usize> = const { Cell::new(0) };
    static POSTFILTERED: Cell<usize> = const { Cell::new(0) };
}

fn map_items(input: &[u8], output: &mut [u8], f: impl Fn(i32) -> i32) {
    for (item, out) in input.as_chunks().0.iter().zip(output.as_chunks_mut().0) {
        *out = f(i32::from_le_bytes(*item)).to_le_bytes();
    }
}

fn double_prefilter(params: &mut PrefilterParams<'_>) -> i32 {
    PREFILTERED.set(PREFILTERED.get() + 1);
    map_items(params.input, params.output, |item| 2 * item);
    0
}

fn add_postfilter(params: &mut PostfilterParams<'_>) -> i32 {
    POSTFILTERED.set(POSTFILTERED.get() + 1);
    map_items(params.input, params.output, |item| item + ADD);
    0
}

fn items(f: impl Fn(i32) -> i32) -> Vec<u8> {
    (0..NITEMS).flat_map(|i| f(i).to_le_bytes()).collect()
}

/// In memory and in files, contiguous and sparse.
fn storages(dir: &Path) -> [B2ndStorage; 4] {
    [
        B2ndStorage::in_memory(true),
        B2ndStorage::in_memory(false),
        B2ndStorage::contiguous_urlpath(dir.join("contiguous")),
        B2ndStorage::sparse_urlpath(dir.join("sparse")),
    ]
}

fn cparams(prefilter: bool) -> CParams {
    CParams {
        typesize: 4,
        prefilter: prefilter.then_some(double_prefilter),
        ..Default::default()
    }
}

fn dparams(postfilter: bool) -> DParams {
    DParams {
        postfilter: postfilter.then_some(add_postfilter),
        ..Default::default()
    }
}

fn meta(chunk: i32, block: i32) -> B2ndMeta {
    B2ndMeta::new(vec![NITEMS.into()], vec![chunk], vec![block], "<i4", 0).unwrap()
}

fn array_of_numbers(cparams: CParams, dparams: DParams, storage: B2ndStorage) -> B2ndArray {
    let meta = meta(NITEMS / 4, NITEMS / 16);
    let (_, ctx) = b2nd_create_ctx_with_storage_c(meta, cparams, dparams, Vec::new(), storage);
    // The first chunk is a special one.
    let mut data = items(|i| i);
    data[..NITEMS as usize].fill(0);
    let nbytes = data.len() as i64;
    let (code, array) = b2nd_from_cbuffer_ctx_c(&ctx.unwrap(), &data, nbytes);
    assert_eq!(code, 0);
    array.unwrap()
}

fn chunks(schunk: &Schunk) -> Vec<Vec<u8>> {
    let chunk = |i| blosc2_schunk_get_chunk(schunk, i).1.unwrap().to_vec();
    (0..schunk.nchunks()).map(chunk).collect()
}

#[test]
fn saved_chunks_are_the_stored_ones() {
    let dir = tempfile::tempdir().unwrap();
    for storage in storages(dir.path()) {
        for prefilter in [false, true] {
            let _ = std::fs::remove_file(dir.path().join("contiguous"));
            let _ = std::fs::remove_dir_all(dir.path().join("sparse"));
            let array = array_of_numbers(cparams(prefilter), dparams(!prefilter), storage.clone());
            let read = array.to_dense_buffer().unwrap();
            let add = if prefilter { 0 } else { ADD };
            let factor = if prefilter { 2 } else { 1 };
            let value = |i| if i < NITEMS / 4 { 0 } else { factor * i };
            assert_eq!(read, items(|i| value(i) + add));
            let stored = items(value);

            let check = |other: B2ndArray, what: &str| {
                let pairs = chunks(&other.schunk).into_iter().zip(chunks(&array.schunk));
                for (nchunk, (other, chunk)) in pairs.enumerate() {
                    // Frames only keep the size and kind of a special chunk.
                    let is_same = match nchunk {
                        0 => other[..16] == chunk[..16] && other[31] == chunk[31],
                        _ => other == chunk,
                    };
                    assert!(is_same, "{what}, chunk {nchunk}");
                }
                assert_eq!(other.to_dense_buffer().unwrap(), stored, "{what}");
            };
            let frame = array.to_contiguous_frame().unwrap();
            assert_eq!(blosc2_schunk_to_buffer_vec(&array.schunk).unwrap(), frame);
            let mut again = B2ndArray::from_contiguous_frame(&frame).unwrap();
            check(again.clone(), "frame");
            again.schunk.dparams = array.schunk.dparams.clone();
            assert_eq!(again.to_dense_buffer().unwrap(), read);

            let path = dir.path().join("saved");
            array.save(&path).unwrap();
            assert_eq!(path.is_file(), storage.contiguous);
            check(B2ndArray::open(&path).unwrap(), "save");
            if storage.contiguous {
                assert_eq!(std::fs::read(&path).unwrap(), frame);
            }

            let name = path.with_extension("schunk");
            let len = blosc2_schunk_to_file(&array.schunk, name.to_str().unwrap());
            assert_eq!(len, frame.len() as i64);
            assert_eq!(std::fs::read(&name).unwrap(), frame);
            let offset = array.save_append(&name).unwrap();
            assert_eq!(offset, frame.len() as u64);
            assert_eq!(std::fs::read(&name).unwrap()[frame.len()..], frame);
            check(B2ndArray::open_frame_at(&name, offset).unwrap(), "append");
            std::fs::remove_file(&name).unwrap();
            let _ = std::fs::remove_file(&path);
            let _ = std::fs::remove_dir_all(&path);

            // Copies have the data as it was read.
            let copy = array
                .copy_with_meta(array.meta.clone(), cparams(false), dparams(false))
                .unwrap();
            assert_eq!(copy.to_dense_buffer().unwrap(), read);
            let schunk = array
                .schunk
                .copy_schunk_with_params(cparams(false), dparams(false));
            assert_eq!(schunk.unwrap().decompress_all().unwrap(), read);
        }
    }
}

#[test]
fn vlmetalayers_are_not_filtered() {
    let small = b"\x81\xa6answer*";
    let mut large: Vec<u8> = (0..100_000).map(|i| (i % 251) as u8).collect();
    let dir = tempfile::tempdir().unwrap();
    for storage in storages(dir.path()) {
        let mut array = array_of_numbers(cparams(true), dparams(true), storage);
        assert!(PREFILTERED.get() > 0);
        PREFILTERED.set(0);
        POSTFILTERED.set(0);
        let schunk = &mut array.schunk;
        for (name, content) in [("small", &small[..]), ("large", &large)] {
            assert!(blosc2_vlmeta_add(schunk, name, content, Some(cparams(true))) >= 0);
        }
        large[0] ^= 1;
        assert!(blosc2_vlmeta_update(schunk, "large", &large, Some(cparams(true))) >= 0);
        let check = |schunk: &Schunk| {
            assert_eq!(schunk.vlmetalayer("small"), Some(&small[..]));
            assert_eq!(schunk.vlmetalayer("large"), Some(&large[..]));
        };
        check(&array.schunk);
        let frame = array.to_contiguous_frame().unwrap();
        check(&Schunk::from_contiguous_frame(&frame).unwrap());
        assert_eq!((PREFILTERED.get(), POSTFILTERED.get()), (0, 0));

        check(&array.schunk.copy_schunk().unwrap());
        let lossy = CParams {
            filters: [BLOSC_TRUNC_PREC, 0, 0, 0, 0, BLOSC_SHUFFLE],
            filters_meta: [8, 0, 0, 0, 0, 0],
            ..cparams(true)
        };
        let copy = array
            .schunk
            .copy_schunk_with_params(lossy.clone(), dparams(true));
        check(
            &Schunk::from_contiguous_frame(&copy.unwrap().to_contiguous_frame().unwrap()).unwrap(),
        );
        for meta in [array.meta.clone(), meta(500, 50)] {
            PREFILTERED.set(0);
            let copy = array.copy_with_meta(meta, lossy.clone(), dparams(true));
            assert!(PREFILTERED.get() > 0);
            let frame = copy.unwrap().to_contiguous_frame().unwrap();
            check(&Schunk::from_contiguous_frame(&frame).unwrap());
        }
    }
}

/// Such items do not fit the header of a chunk, which says 1 then.
#[test]
fn large_items_keep_their_size() {
    for typesize in [255, 256, 300, 1000] {
        let cparams = CParams {
            typesize,
            ..Default::default()
        };
        let data: Vec<u8> = (0..20 * typesize).map(|i| (i % 251) as u8).collect();
        let meta = B2ndMeta::new(vec![20], vec![7], vec![3], "|u1", 0).unwrap();
        let array =
            B2ndArray::from_dense_buffer(meta.clone(), &data, cparams.clone(), DParams::default());
        let array = array.unwrap();
        let frame =
            B2ndArray::from_contiguous_frame(&array.to_contiguous_frame().unwrap()).unwrap();
        let schunk = array
            .schunk
            .copy_schunk_with_params(cparams.clone(), DParams::default());
        let copy = array.copy_with_meta(meta, cparams, DParams::default());
        for other in [
            frame,
            B2ndArray::from_schunk(schunk.unwrap()).unwrap(),
            copy.unwrap(),
            array.copy_array().unwrap(),
        ] {
            assert_eq!(other.schunk.cparams.typesize, typesize);
            let item = typesize as usize;
            let slice = other.slice_to_dense_buffer(&[5], &[9], &[4]).unwrap();
            assert_eq!(slice, data[5 * item..9 * item]);
        }
    }
}

#[test]
fn views_have_their_own_vlmetalayers() {
    let mut array = array_of_numbers(cparams(false), dparams(false), B2ndStorage::default());
    array
        .schunk
        .add_vlmetalayer("vlmeta", &[b'x'; 100])
        .unwrap();
    let mut view = array.expand_dims_view(&[true, false]).unwrap();
    assert_eq!(view.schunk.vlmetalayer("vlmeta"), Some(&[b'x'; 100][..]));
    let again = view.squeeze_view().unwrap();
    assert_eq!(again.schunk.vlmetalayer("vlmeta"), Some(&[b'x'; 100][..]));
    view.schunk.update_vlmetalayer("vlmeta", b"other").unwrap();
    assert_eq!(array.schunk.vlmetalayer("vlmeta"), Some(&[b'x'; 100][..]));
    drop(view);
    drop(array);
    assert_eq!(again.schunk.vlmetalayer("vlmeta"), Some(&[b'x'; 100][..]));
}
