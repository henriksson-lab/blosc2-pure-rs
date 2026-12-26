//! Reading must not cost much more than the data in a file justify. This counts
//! allocated bytes and decoded blocks instead of taking the time.

use blosc2_pure_rs::b2nd::{B2ndArray, B2ndMeta};
use blosc2_pure_rs::compress::{CParams, DParams, PostfilterParams};
use blosc2_pure_rs::header::ChunkHeader;
use blosc2_pure_rs::schunk::Schunk;
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;

static ALLOCATED: AtomicUsize = AtomicUsize::new(0);
static ZEROED: AtomicUsize = AtomicUsize::new(0);
static COUNTERS: Mutex<()> = Mutex::new(());

struct Counting;

// SAFETY: everything is passed on to the system allocator unchanged.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        ALLOCATED.fetch_add(layout.size(), Ordering::Relaxed);
        System.alloc(layout)
    }
    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        ZEROED.fetch_add(layout.size(), Ordering::Relaxed);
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

/// Megabytes that `f` allocates without asking for zeroed memory.
fn allocated_mb<T>(f: impl FnOnce() -> T) -> (T, usize) {
    let before = ALLOCATED.load(Ordering::Relaxed);
    let result = f();
    let after = ALLOCATED.load(Ordering::Relaxed);
    (result, (after - before) >> 20)
}

fn cparams(typesize: i32) -> CParams {
    CParams {
        typesize,
        ..Default::default()
    }
}

const NCHUNKS: usize = 300;

#[test]
fn large_b2nd_metalayers_are_not_copied_for_every_chunk() {
    let _lock = COUNTERS.lock().unwrap_or_else(|err| err.into_inner());
    let data: Vec<u8> = (0..NCHUNKS * 64).map(|i| (i * i / 7) as u8).collect();
    let dtype = "x".repeat(1 << 20);
    let shape = vec![(NCHUNKS * 64) as i64];
    let meta = B2ndMeta::new(shape.clone(), vec![64], vec![32], dtype, 0).unwrap();

    let make = || B2ndArray::from_dense_buffer(meta.clone(), &data, cparams(1), DParams::default());
    let (array, mb) = allocated_mb(|| make().unwrap());
    assert!(mb < 60, "create: {mb} MB");
    let mut array = array;
    let frame = array.to_contiguous_frame();
    let file = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(file.path(), &frame).unwrap();
    let lazy = Schunk::open_lazy_frame(file.path()).unwrap();
    let mut schunk = Schunk::from_contiguous_frame(&frame).unwrap();

    for nthreads in [1, 2] {
        schunk.dparams.nthreads = nthreads;
        let (all, mb) = allocated_mb(|| schunk.decompress_all().unwrap());
        assert_eq!(all, data);
        assert!(mb < 20, "{nthreads} threads: {mb} MB");
    }
    // Chunks with another typesize than the frame need other parameters.
    let mut other = schunk.clone();
    other.cparams.typesize = 2;
    let (all, mb) = allocated_mb(|| other.decompress_all().unwrap());
    assert_eq!(all, data);
    assert!(mb < 20, "other typesize: {mb} MB");

    let len = data.len();
    let reads: [(&str, &dyn Fn() -> Vec<u8>); 6] = [
        ("get_slice", &|| schunk.get_slice(0, len).unwrap()),
        ("lazy", &|| lazy.decompress_all().unwrap()),
        ("lazy slice", &|| lazy.get_slice(0, len).unwrap()),
        ("b2nd", &|| array.to_dense_buffer().unwrap()),
        ("b2nd slice", &|| array.get_slice(&[0], &shape).unwrap()),
        ("orthogonal", &|| {
            let all = (0..shape[0]).collect();
            array.select_orthogonal(&[all]).unwrap()
        }),
    ];
    for (name, read) in reads {
        let (all, mb) = allocated_mb(read);
        assert_eq!(all, data);
        assert!(mb < 20, "{name}: {mb} MB");
    }

    let changed: Vec<u8> = data.iter().map(|byte| byte ^ 0x5a).collect();
    let (_, mb) = allocated_mb(|| schunk.set_slice(1, &changed[1..len - 1]).unwrap());
    assert!(mb < 20, "set_slice: {mb} MB");
    let (_, mb) = allocated_mb(|| array.set_slice(&[1], &shape, &changed[1..]).unwrap());
    assert!(mb < 40, "b2nd set_slice: {mb} MB");
    assert_eq!(array.to_dense_buffer().unwrap()[1..], changed[1..]);
    let buffers: Vec<&[u8]> = data.chunks(64).collect();
    let (_, mb) = allocated_mb(|| schunk.append_buffers(&buffers).unwrap());
    assert!(mb < 40, "append_buffers: {mb} MB");
    let mut params = cparams(1);
    params.clevel = 1;
    let copy = || schunk.copy_schunk_with_params(params, DParams::default());
    let (_, mb) = allocated_mb(|| copy().unwrap());
    assert!(mb < 40, "copy: {mb} MB");
}

#[test]
fn small_slices_do_not_write_the_whole_chunk() {
    let _lock = COUNTERS.lock().unwrap_or_else(|err| err.into_inner());
    let len = 32 << 20;
    let data: Vec<u8> = (0..len).map(|i| (i / 64 % 251) as u8).collect();
    let meta = B2ndMeta::new(vec![len as i64], vec![len], vec![65536], "|u1", 0).unwrap();
    let array = B2ndArray::from_dense_buffer(meta, &data, cparams(1), DParams::default()).unwrap();
    let zeroed = ZEROED.load(Ordering::Relaxed);
    let (item, mb) = allocated_mb(|| array.get_slice(&[70_000], &[70_001]).unwrap());
    assert_eq!(item, data[70_000..70_001]);
    assert!(mb < 4, "{mb} MB");
    assert!(ZEROED.load(Ordering::Relaxed) - zeroed >= len as usize);
}

static DECODED_BLOCKS: AtomicUsize = AtomicUsize::new(0);

fn count_blocks(params: &mut PostfilterParams<'_>) -> i32 {
    DECODED_BLOCKS.fetch_add(1, Ordering::Relaxed);
    params.output.copy_from_slice(params.input);
    0
}

#[test]
fn whole_array_reads_skip_blocks_of_padding() {
    let dparams = DParams {
        postfilter: Some(count_blocks),
        ..Default::default()
    };
    let meta = B2ndMeta::new(vec![5, 11], vec![2, 1000], vec![2, 10], "|u1", 0).unwrap();
    let data: Vec<u8> = (1..56).collect();
    let array = B2ndArray::from_dense_buffer(meta, &data, cparams(1), dparams).unwrap();
    assert_eq!(array.to_dense_buffer().unwrap(), data);
    assert_eq!(DECODED_BLOCKS.load(Ordering::Relaxed), 3 * 2);
}

/// Special chunks take their block size from the frame, which need not be the one
/// of the array.
#[test]
fn slices_of_chunks_with_another_block_size() {
    let meta = B2ndMeta::new(vec![4, 100], vec![2, 50], vec![1, 10], "|u1", 0).unwrap();
    let array = B2ndArray::zeros(meta, cparams(1), DParams::default()).unwrap();
    let mut frame = array.to_contiguous_frame();
    for blocksize in [0, 11, 100] {
        frame[53..57].copy_from_slice(&i32::to_be_bytes(blocksize));
        let array = B2ndArray::from_contiguous_frame(&frame).unwrap();
        let header = ChunkHeader::read(&array.schunk.chunks[0]).unwrap();
        assert_ne!(header.blocksize, 10);
        assert_eq!(array.to_dense_buffer().unwrap(), vec![0; 400]);
        assert_eq!(array.get_slice(&[1, 45], &[3, 55]).unwrap(), vec![0; 20]);
        let selection = [vec![3, 0], vec![99]];
        assert_eq!(array.select_orthogonal(&selection).unwrap(), vec![0; 2]);
    }
}
