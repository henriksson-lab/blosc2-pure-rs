//! Reading single items at any positions, after `test_schunk_get_sparse.c` and
//! `test_b2nd_get_sparse.c` of C-Blosc2.
#[cfg(feature = "_ffi")]
mod common;

use blosc2_pure_rs::b2nd::{b2nd_get_sparse_cbuffer, B2ndArray, B2ndMeta};
use blosc2_pure_rs::compress::{CParams, DParams};
use blosc2_pure_rs::constants::*;
use blosc2_pure_rs::schunk::{blosc2_schunk_get_sparse_buffer, Schunk};

const CHUNK_ITEMS: usize = 128;
const BLOCK_ITEMS: usize = 32;
const NITEMS: usize = 8 * CHUNK_ITEMS;
const COORDS: [i64; 32] = [
    0, 1, 2, 31, 32, 33, 63, 64, 65, 127, 128, 129, 130, 191, 192, 255, 256, 257, 300, 383, 384,
    511, 512, 513, 700, 701, 702, 895, 896, 897, 1022, 1023,
];
const UNSORTED: [i64; 14] = [
    999, 998, 997, 997, 500, 129, 128, 127, 126, 33, 32, 31, 31, 0,
];

fn reference(nitems: usize, typesize: usize) -> Vec<u8> {
    (0..nitems as u64)
        .flat_map(|i| {
            let item = (i * 1315423911 + 0x12345678).to_le_bytes();
            item.into_iter().cycle().take(typesize)
        })
        .collect()
}

fn pick(data: &[u8], typesize: usize, coords: &[i64]) -> Vec<u8> {
    coords
        .iter()
        .flat_map(|&coord| &data[coord as usize * typesize..][..typesize])
        .copied()
        .collect()
}

fn cparams(typesize: usize, last_filters: [u8; 2]) -> CParams {
    CParams {
        typesize: typesize as i32,
        blocksize: (BLOCK_ITEMS * typesize) as i32,
        filters: [0, 0, 0, 0, last_filters[0], last_filters[1]],
        ..Default::default()
    }
}

fn schunk_of(data: &[u8], cparams: CParams, nthreads: i16) -> Schunk {
    let chunksize = CHUNK_ITEMS * cparams.typesize as usize;
    let dparams = DParams {
        nthreads,
        ..Default::default()
    };
    let mut schunk = Schunk::new(cparams, dparams);
    for chunk in data.chunks(chunksize) {
        schunk.append_buffer(chunk).unwrap();
    }
    schunk
}

#[cfg(feature = "_ffi")]
fn c_schunk_items(frame: &mut [u8], coords: &[i64], typesize: usize) -> Result<Vec<u8>, i32> {
    use common::ffi;
    let mut out = vec![0u8; coords.len() * typesize];
    unsafe {
        let schunk = ffi::blosc2_schunk_from_buffer(frame.as_mut_ptr(), frame.len() as i64, true);
        assert!(!schunk.is_null());
        let rc = ffi::blosc2_schunk_get_sparse_buffer(
            schunk,
            coords.len() as i64,
            coords.as_ptr(),
            out.as_mut_ptr().cast(),
        );
        ffi::blosc2_schunk_free(schunk);
        (rc == 0).then_some(out).ok_or(rc)
    }
}

#[test]
fn items_of_schunks() {
    #[cfg(feature = "_ffi")]
    let _blosc = common::Blosc2::new();
    let path = std::env::temp_dir().join(format!("sparse_items_{}.b2frame", std::process::id()));
    for (typesize, filters) in [
        (4, [BLOSC_NOFILTER, BLOSC_SHUFFLE]),
        (2, [BLOSC_NOFILTER, BLOSC_NOFILTER]),
        (8, [BLOSC_NOFILTER, BLOSC_BITSHUFFLE]),
        (4, [BLOSC_DELTA, BLOSC_BITSHUFFLE]),
        (13, [BLOSC_NOFILTER, BLOSC_SHUFFLE]),
    ] {
        for nthreads in [1, 4] {
            // The last chunk of the second one is shorter.
            for (nitems, coords) in [(NITEMS, &COORDS[..]), (1000, &UNSORTED), (1000, &[5])] {
                let data = reference(nitems, typesize);
                let schunk = schunk_of(&data, cparams(typesize, filters), nthreads);
                let expected = pick(&data, typesize, coords);
                assert_eq!(schunk.get_sparse_items(coords).unwrap(), expected);
                let mut dest = vec![7; expected.len() + 1];
                assert_eq!(
                    blosc2_schunk_get_sparse_buffer(&schunk, coords, &mut dest),
                    0
                );
                assert_eq!(dest[..expected.len()], expected);
                assert_eq!(dest[expected.len()], 7);

                #[allow(unused_mut)]
                let mut frame = schunk.to_contiguous_frame().unwrap();
                std::fs::write(&path, &frame).unwrap();
                let lazy = Schunk::open_lazy_frame(&path).unwrap();
                assert_eq!(lazy.get_sparse_items(coords).unwrap(), expected);
                assert!(lazy.get_sparse_items(&[nitems as i64]).is_err());
                #[cfg(feature = "_ffi")]
                assert_eq!(c_schunk_items(&mut frame, coords, typesize), Ok(expected));
            }
        }
    }
    std::fs::remove_file(&path).unwrap();
}

#[test]
fn items_of_special_and_uneven_chunks() {
    let mut zeros = Schunk::new(cparams(4, [0, BLOSC_SHUFFLE]), DParams::default());
    zeros
        .fill_special(NITEMS, BLOSC2_SPECIAL_ZERO, CHUNK_ITEMS * 4)
        .unwrap();
    assert_eq!(zeros.get_sparse_items(&COORDS).unwrap(), vec![0; 4 * 32]);

    // Chunks of different sizes, one of them empty of wanted items.
    let data = reference(300, 4);
    let mut uneven = Schunk::new(cparams(4, [0, BLOSC_SHUFFLE]), DParams::default());
    for range in [0..40, 40..800, 800..1000, 1000..1200] {
        uneven.append_buffer(&data[range]).unwrap();
    }
    let coords = [299, 9, 10, 0, 199, 9];
    let expected = pick(&data, 4, &coords);
    assert_eq!(uneven.get_sparse_items(&coords).unwrap(), expected);
    assert!(uneven.get_sparse_items(&[300]).is_err());
    assert_eq!(
        blosc2_schunk_get_sparse_buffer(&uneven, &coords, &mut [0; 24]),
        BLOSC2_ERROR_INVALID_PARAM
    );
    // An item in two chunks.
    let mut split = Schunk::new(cparams(4, [0, 0]), DParams::default());
    split.append_buffer(&data[..10]).unwrap();
    split.append_buffer(&data[..10]).unwrap();
    assert!(split.get_sparse_items(&[2]).is_err());
    assert_eq!(split.get_sparse_items(&[1]).unwrap(), data[4..8]);
    assert!(split.get_sparse_items(&[4]).unwrap().len() == 4);
    assert!(split.get_sparse_items(&[5]).is_err());
}

#[test]
fn wrong_items_of_schunks() {
    #[cfg(feature = "_ffi")]
    let _blosc = common::Blosc2::new();
    let data = reference(1000, 4);
    let schunk = schunk_of(&data, cparams(4, [0, BLOSC_SHUFFLE]), 4);
    let mut dest = [0; 8];
    // The last ones are in the space that the last chunk does not use.
    for wrong in [-1, i64::MIN, i64::MAX, NITEMS as i64, 1000, 1023] {
        for coords in [vec![wrong], vec![0, wrong]] {
            assert!(schunk.get_sparse_items(&coords).is_err());
            assert_eq!(
                blosc2_schunk_get_sparse_buffer(&schunk, &coords, &mut dest),
                BLOSC2_ERROR_INVALID_PARAM
            );
            #[cfg(feature = "_ffi")]
            assert!(
                c_schunk_items(&mut schunk.to_contiguous_frame().unwrap(), &coords, 4).is_err()
            );
        }
    }
    assert_eq!(
        blosc2_schunk_get_sparse_buffer(&schunk, &[1, 2, 3], &mut dest),
        BLOSC2_ERROR_WRITE_BUFFER
    );
    assert_eq!(dest, [0; 8]);
    assert_eq!(schunk.get_sparse_items(&[]).unwrap(), []);
    assert_eq!(blosc2_schunk_get_sparse_buffer(&schunk, &[], &mut []), 0);
    let empty = Schunk::new(CParams::default(), DParams::default());
    assert!(empty.get_sparse_items(&[0]).is_err());
    assert_eq!(empty.get_sparse_items(&[]).unwrap(), []);
}

fn check_array(
    shape: &[i64],
    chunkshape: &[i32],
    blockshape: &[i32],
    typesize: usize,
    coords: &[i64],
) {
    let nitems = shape.iter().product::<i64>() as usize;
    let data = reference(nitems, typesize);
    let meta =
        B2ndMeta::with_default_dtype(shape.into(), chunkshape.into(), blockshape.into(), typesize)
            .unwrap();
    let cparams = CParams {
        typesize: typesize as i32,
        ..Default::default()
    };
    let array = B2ndArray::from_dense_buffer(meta, &data, cparams, DParams::default()).unwrap();
    let expected = pick(&data, typesize, coords);
    assert_eq!(array.select_sparse(coords).unwrap(), expected);
    let all: Vec<i64> = (0..nitems as i64).rev().collect();
    assert_eq!(
        array.select_sparse(&all).unwrap(),
        pick(&data, typesize, &all)
    );

    let mut dest = vec![0; expected.len()];
    let size = dest.len() as i64;
    let read =
        |coords: &[i64], dest: &mut [u8], size| b2nd_get_sparse_cbuffer(&array, coords, dest, size);
    assert_eq!(read(coords, &mut dest, size), 0);
    assert_eq!(dest, expected);
    assert_eq!(read(&[], &mut dest, 0), 0);
    for (coords, size) in [
        (coords, size - 1),
        (coords, size + 1),
        (coords, -1),
        (&[nitems as i64][..], size),
        (&[-1], size),
    ] {
        assert_eq!(read(coords, &mut dest, size), BLOSC2_ERROR_INVALID_PARAM);
    }

    #[cfg(feature = "_ffi")]
    unsafe {
        use common::ffi;
        let mut frame = array.to_contiguous_frame().unwrap();
        let mut c_array = std::ptr::null_mut();
        let rc = ffi::b2nd_from_cframe(frame.as_mut_ptr(), frame.len() as i64, true, &mut c_array);
        assert_eq!(rc, 0);
        for coords in [coords, &all] {
            let expected = pick(&data, typesize, coords);
            let mut dest = vec![0u8; expected.len()];
            let rc = ffi::b2nd_get_sparse_cbuffer(
                c_array,
                coords.len() as i64,
                coords.as_ptr(),
                dest.as_mut_ptr().cast(),
                dest.len() as i64,
            );
            assert_eq!(rc, 0);
            assert_eq!(dest, expected);
        }
        ffi::b2nd_free(c_array);
    }
}

#[test]
fn items_of_arrays() {
    #[cfg(feature = "_ffi")]
    let _blosc = common::Blosc2::new();
    check_array(&[100], &[44], &[33], 8, &[5, 1, 5, 99, 0, 44, 43]);
    let coords = [0, 6, 7, 13, 20, 41, 20, 5];
    check_array(&[6, 7], &[4, 5], &[3, 4], 4, &coords);
    let coords = [0, 359, 202, 120, 35, 210, 202];
    check_array(&[3, 4, 5, 6], &[2, 3, 4, 5], &[2, 2, 3, 4], 4, &coords);
}

#[test]
fn items_of_arrays_without_dimensions_or_items() {
    let cparams = CParams {
        typesize: 2,
        ..Default::default()
    };
    let new = |shape: Vec<i64>, data: &[u8]| {
        let sizes = vec![1; shape.len()];
        let meta = B2ndMeta::with_default_dtype(shape, sizes.clone(), sizes, 2).unwrap();
        B2ndArray::from_dense_buffer(meta, data, cparams.clone(), DParams::default()).unwrap()
    };
    let scalar = new(vec![], &[3, 4]);
    assert_eq!(scalar.select_sparse(&[0, 0]).unwrap(), [3, 4, 3, 4]);
    assert_eq!(
        b2nd_get_sparse_cbuffer(&scalar, &[0], &mut [0; 2], 2),
        BLOSC2_ERROR_INVALID_PARAM
    );
    let empty = new(vec![3, 0], &[]);
    assert!(empty.select_sparse(&[0]).is_err());
    assert_eq!(empty.select_sparse(&[]).unwrap(), []);

    // Metadata that claims more than the chunks hold.
    let mut damaged = new(vec![2], &[1, 2, 3, 4]);
    damaged.meta.shape = vec![i64::MAX];
    assert!(damaged.select_sparse(&[0]).is_err());
    damaged.meta.shape = vec![2];
    damaged.meta.chunkshape = vec![2];
    assert!(damaged.select_sparse(&[0]).is_err());
}
