//! Operations that must not unpack or copy the whole array, checked by the bytes
//! they allocate.

use blosc2_pure_rs::b2nd::*;
use blosc2_pure_rs::compress::{CParams, DParams};
use blosc2_pure_rs::schunk::blosc2_get_slice_nchunks;
use blosc2_pure_rs::Error;
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering};

static ALLOCATED: AtomicUsize = AtomicUsize::new(0);
static FREED: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);

fn count(allocated: usize, freed: usize) {
    let allocated = ALLOCATED.fetch_add(allocated, Ordering::Relaxed) + allocated;
    let freed = FREED.fetch_add(freed, Ordering::Relaxed) + freed;
    PEAK.fetch_max(allocated.saturating_sub(freed), Ordering::Relaxed);
}

struct Counting;

// SAFETY: everything is passed on to the system allocator unchanged.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        count(layout.size(), 0);
        System.alloc(layout)
    }
    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        count(layout.size(), 0);
        System.alloc_zeroed(layout)
    }
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        count(size, layout.size());
        System.realloc(ptr, layout, size)
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        count(0, layout.size());
        System.dealloc(ptr, layout)
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

/// Allocations are counted for the whole process.
static ALONE: std::sync::Mutex<()> = std::sync::Mutex::new(());

fn allocated<T>(f: impl FnOnce() -> T) -> (T, usize) {
    let before = ALLOCATED.load(Ordering::Relaxed);
    let result = f();
    (result, ALLOCATED.load(Ordering::Relaxed) - before)
}

#[test]
fn whole_arrays_are_not_unpacked_or_copied() {
    let _alone = ALONE.lock();
    const SIDE: usize = 2048;
    let shape = vec![SIDE as i64; 2];
    let data: Vec<u8> = (0..SIDE * SIDE)
        .map(|i| 1 + (i / SIDE / 256 * 8 + i % SIDE / 256) as u8)
        .collect();
    let meta = B2ndMeta::with_default_dtype(shape.clone(), vec![256; 2], vec![64; 2], 1).unwrap();
    let cparams = CParams {
        typesize: 1,
        ..Default::default()
    };
    let mut array = B2ndArray::from_dense_buffer(meta, &data, cparams, DParams::default()).unwrap();
    assert!(array.to_contiguous_frame().unwrap().len() < data.len() / 20);

    // Compressed chunks are copied a few times, but not decompressed.
    let (copy, bytes) = allocated(|| array.concatenate(&array, 1).unwrap());
    assert!(bytes < data.len() / 2, "concatenate: {bytes}");
    let other = array.copy_array().unwrap();
    let (_, bytes) = allocated(|| array.concatenate_in_place(&other, 1).unwrap());
    assert!(bytes < data.len() / 2, "concatenate_in_place: {bytes}");
    let expected: Vec<u8> = data
        .chunks(SIDE)
        .flat_map(|row| [row, row].concat())
        .collect();
    assert_eq!(copy.to_dense_buffer().unwrap(), expected);
    assert_eq!(array.to_dense_buffer().unwrap(), expected);

    // Chunks are unpacked one by one, 4 MB in all, but there is no copy of the array.
    let mut dest = vec![1; data.len() + 9];
    let len = dest.len() as i64;
    let limit = data.len() + data.len() / 2;
    let (code, bytes) = allocated(|| b2nd_to_cbuffer(&other, &mut dest));
    assert!(code == 0 && bytes < limit, "b2nd_to_cbuffer: {bytes}");
    assert!(dest[..data.len()] == data && dest[data.len()..] == [1; 9]);
    dest.fill(1);
    let (code, bytes) = allocated(|| b2nd_to_cbuffer_c(&other, &mut dest, len));
    assert!(code == 0 && bytes < limit, "b2nd_to_cbuffer_c: {bytes}");
    assert!(dest[..data.len()] == data && dest[data.len()..] == [0; 9]);
    dest.fill(1);
    let (code, bytes) =
        allocated(|| b2nd_get_slice_cbuffer(&other, &[0, 0], &shape, &mut dest, &shape));
    assert!(
        code == 0 && bytes < limit,
        "b2nd_get_slice_cbuffer: {bytes}"
    );
    assert!(dest[..data.len()] == data && dest[data.len()..] == [1; 9]);

    // Padding of a larger buffer is cleared, as before.
    let code = b2nd_get_slice_cbuffer(&other, &[0, 0], &[2, 3], &mut dest, &[2, 5]);
    assert_eq!(code, 0);
    assert_eq!(dest[3..5], [0, 0]);
    assert_eq!(dest[8..10], [0, 0]);
    assert_eq!(dest[5..8], data[SIDE..SIDE + 3]);

    // Questions about the layout do not copy the compressed chunks, 1 MB here.
    let mut state = 1u32;
    let noise: Vec<u8> = (0..1 << 20)
        .map(|_| {
            state = state.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
            (state >> 24) as u8
        })
        .collect();
    let meta = B2ndMeta::with_default_dtype(vec![1024; 2], vec![256; 2], vec![64; 2], 1).unwrap();
    let cparams = CParams {
        typesize: 1,
        ..Default::default()
    };
    let array = B2ndArray::from_dense_buffer(meta, &noise, cparams, DParams::default()).unwrap();
    let nchunks = || blosc2_get_slice_nchunks(&array.schunk, &[0, 300], &[300, 600]);
    let expected = (4, Some(vec![1, 2, 5, 6]));
    assert_eq!(
        b2nd_get_slice_nchunks(&array, &[0, 300], &[300, 600]),
        expected
    );
    let (result, bytes) = allocated(nchunks);
    assert!(bytes < 10_000, "blosc2_get_slice_nchunks: {bytes}");
    assert_eq!(result, expected);
    let offsets = array.schunk.chunk_offsets().unwrap();
    // The chunks are now shared with a view.
    let _view = array.expand_dims_view(&[true, false, false]).unwrap();
    let (result, bytes) = allocated(nchunks);
    assert!(bytes < 10_000, "with a view: {bytes}");
    assert_eq!(result, expected);
    let (result, bytes) = allocated(|| array.schunk.chunk_offsets().unwrap());
    assert!(bytes < 10_000, "chunk_offsets: {bytes}");
    assert_eq!(result, offsets);
}

/// Except for the index: a few numbers for each chunk are copied.
#[test]
fn edits_cost_what_they_change() {
    let _alone = ALONE.lock();
    const CHUNK: usize = 256;
    const ROW: usize = 8 * CHUNK;
    let cparams = CParams {
        typesize: 1,
        ..Default::default()
    };
    let dir = tempfile::tempdir().unwrap();
    let mut small = Vec::new();
    for (chunk_rows, is_file) in [(20, false), (2000, false), (20, true), (2000, true)] {
        let rows = (chunk_rows * CHUNK) as i64;
        let (chunks, blocks) = (vec![CHUNK as i32; 2], vec![64; 2]);
        let meta = B2ndMeta::with_default_dtype(vec![rows, ROW as i64], chunks, blocks, 1).unwrap();
        let mut array = B2ndArray::full(meta, &[7], cparams.clone(), DParams::default()).unwrap();
        if is_file {
            let path = dir.path().join(chunk_rows.to_string());
            array.save(&path).unwrap();
            array = b2nd_open(path.to_str().unwrap()).unwrap();
        }
        let middle = rows / 2;
        let noise: Vec<u8> = (0..CHUNK * ROW).map(|i| (i * i / 7) as u8).collect();
        type Edit<'a> = &'a dyn Fn(&mut B2ndArray) -> Result<(), Error>;
        let edits: [(&str, Edit<'_>); 7] = [
            ("set_slice", &|array| {
                array.set_slice(&[middle + 5, 9], &[middle + 105, 509], &noise[..50_000])
            }),
            ("append", &|array| {
                array.append(0, &[CHUNK as i64, ROW as i64], &noise)
            }),
            ("insert", &|array| {
                array.insert(0, middle, &[CHUNK as i64, ROW as i64], &noise)
            }),
            ("delete", &|array| array.delete(0, middle, CHUNK as i64)),
            ("shrink", &|array| array.resize(vec![rows - 5, ROW as i64])),
            ("grow", &|array| array.resize(vec![rows + 300, ROW as i64])),
            ("grow in the middle", &|array| {
                array.resize_with_start(vec![rows + 556, ROW as i64], Some(&[middle, 0]))
            }),
        ];
        for (idx, (name, edit)) in edits.into_iter().enumerate() {
            let (result, bytes) = allocated(|| edit(&mut array));
            assert_eq!(result, Ok(()), "{name}");
            if chunk_rows == 20 {
                small.push(bytes);
            } else {
                let index = 8 * chunk_rows * 300;
                let small = small[idx + 7 * usize::from(is_file)];
                // Elsewhere most changes write a sparse directory of this size again.
                let is_in_place = cfg!(unix) || !is_file || name == "append";
                assert!(
                    !is_in_place || bytes < small + index,
                    "{name}: {bytes}, not {small}"
                );
            }
        }
    }
}

/// Bytes in use at the same time on top of those before `f`.
fn peak<T>(f: impl FnOnce() -> T) -> (T, usize) {
    let before = ALLOCATED.load(Ordering::Relaxed) - FREED.load(Ordering::Relaxed);
    PEAK.store(before, Ordering::Relaxed);
    let result = f();
    (result, PEAK.load(Ordering::Relaxed) - before)
}

#[test]
fn new_arrays_do_not_unpack_all_items() {
    let _alone = ALONE.lock();
    const SIDE: i64 = 8192;
    let cparams = CParams {
        typesize: 1,
        nthreads: 1,
        ..Default::default()
    };
    let layout = |chunk: i32| {
        B2ndMeta::with_default_dtype(vec![SIDE; 2], vec![chunk; 2], vec![chunk / 4; 2], 1).unwrap()
    };
    let row: Vec<u8> = (0..SIDE).map(|i| (i / 40) as u8).collect();
    let data = row.repeat(SIDE as usize);
    let dparams = DParams::default();
    let array =
        B2ndArray::from_dense_buffer(layout(512), &data, cparams.clone(), dparams.clone()).unwrap();
    drop(data);
    // 64 MB of items. In memory are 16 MB of them, a few chunks and the result.
    let limit = 26_000_000;
    let (_, bytes) = peak(|| {
        let copy = array.copy_with_meta(layout(640), cparams.clone(), dparams.clone());
        copy.unwrap()
    });
    assert!(bytes < limit, "copy: {bytes}");
    let (part, bytes) = peak(|| array.slice(&[7, 9], &[SIDE, SIDE]).unwrap());
    assert!(bytes < limit, "slice: {bytes}");
    let (_, bytes) = peak(|| {
        let both = part.concatenate_with_meta(&part, 0, layout(640), cparams, dparams);
        both.unwrap()
    });
    assert!(bytes < limit, "concatenate: {bytes}");
    let mut grown = part.copy_array().unwrap();
    let (_, bytes) = peak(|| grown.concatenate_in_place(&part, 1).unwrap());
    assert!(bytes < limit / 4, "concatenate_in_place: {bytes}");

    // A slice of whole chunks takes them as they are.
    let (_, bytes) = peak(|| array.slice(&[512, 0], &[SIDE, 4096]).unwrap());
    assert!(bytes < 2_000_000, "aligned slice: {bytes}");
}
