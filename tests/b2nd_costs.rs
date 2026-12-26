//! Operations that must not unpack or copy the whole array, checked by the bytes
//! they allocate. A single test, because the counter is for the whole process.

use blosc2_pure_rs::b2nd::*;
use blosc2_pure_rs::compress::{CParams, DParams};
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering};

static ALLOCATED: AtomicUsize = AtomicUsize::new(0);

struct Counting;

// SAFETY: everything is passed on to the system allocator unchanged.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        ALLOCATED.fetch_add(layout.size(), Ordering::Relaxed);
        System.alloc(layout)
    }
    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        ALLOCATED.fetch_add(layout.size(), Ordering::Relaxed);
        System.alloc_zeroed(layout)
    }
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        ALLOCATED.fetch_add(size, Ordering::Relaxed);
        System.realloc(ptr, layout, size)
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        System.dealloc(ptr, layout)
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

fn allocated<T>(f: impl FnOnce() -> T) -> (T, usize) {
    let before = ALLOCATED.load(Ordering::Relaxed);
    let result = f();
    (result, ALLOCATED.load(Ordering::Relaxed) - before)
}

#[test]
fn whole_arrays_are_not_unpacked_or_copied() {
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
    assert!(array.to_contiguous_frame().len() < data.len() / 20);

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
}
