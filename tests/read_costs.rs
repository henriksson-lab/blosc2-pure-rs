//! Reading must not cost much more than the data in a file justify. This counts
//! allocated bytes and decoded blocks instead of taking the time.

use blosc2_pure_rs::b2nd::{b2nd_get_slice_nchunks, B2ndArray, B2ndMeta};
use blosc2_pure_rs::compress::{decompress, CContext, CParams, DParams, PostfilterParams};
use blosc2_pure_rs::constants::{
    BLOSC2_ERROR_INVALID_HEADER, BLOSC2_ERROR_INVALID_PARAM, BLOSC_LZ4, BLOSC_SHUFFLE,
    BLOSC_TRUNC_PREC, BLOSC_ZLIB,
};
use blosc2_pure_rs::header::ChunkHeader;
use blosc2_pure_rs::schunk::*;
use blosc2_pure_rs::Error;
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;

static ALLOCATED: AtomicUsize = AtomicUsize::new(0);
static ZEROED: AtomicUsize = AtomicUsize::new(0);
static COUNTERS: Mutex<()> = Mutex::new(());

/// More than any test needs. A larger request fails, so that a missing check does not
/// use up the memory of the machine.
const LARGEST: usize = 1 << 30;

struct Counting;

// SAFETY: everything is passed on to the system allocator unchanged, or refused.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        ALLOCATED.fetch_add(layout.size(), Ordering::Relaxed);
        if layout.size() > LARGEST {
            return std::ptr::null_mut();
        }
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

/// A frame with 30 chunks of one 4-byte item, of which the header then claims `typesize`,
/// and also `chunksize` if there is one.
fn frame_with_typesize(typesize: i32, chunksize: Option<i32>) -> (Vec<u8>, Vec<u8>) {
    let data: Vec<u8> = (0..30i32).flat_map(|i| (i * 77).to_le_bytes()).collect();
    let meta = B2ndMeta::new(vec![30], vec![1], vec![1], "<i4", 0).unwrap();
    let array = B2ndArray::from_dense_buffer(meta, &data, cparams(4), DParams::default()).unwrap();
    let mut frame = array.to_contiguous_frame().unwrap();
    assert_eq!(frame[48..52], 4i32.to_be_bytes());
    assert_eq!(frame[58..62], 4i32.to_be_bytes());
    frame[48..52].copy_from_slice(&typesize.to_be_bytes());
    if let Some(chunksize) = chunksize {
        frame[58..62].copy_from_slice(&chunksize.to_be_bytes());
        assert_eq!(frame[30..38], 120i64.to_be_bytes());
        frame[30..38].copy_from_slice(&(30 * i64::from(chunksize).max(4)).to_be_bytes());
    }
    (frame, data)
}

/// The size of the output comes from the typesize, which is four bytes of the header.
#[test]
fn reads_with_a_damaged_typesize_do_not_allocate_their_output() {
    let _lock = COUNTERS.lock().unwrap_or_else(|err| err.into_inner());
    let all: Vec<i64> = (0..30).collect();
    let selection = [all.clone()];
    type Read<'a> = (&'a str, &'a dyn Fn(&B2ndArray) -> Result<Vec<u8>, Error>);
    let reads: [Read<'_>; 8] = [
        ("select_sparse", &|array| array.select_sparse(&all)),
        ("select_orthogonal", &|array| {
            array.select_orthogonal(&selection)
        }),
        ("padded orthogonal", &|array| {
            array.orthogonal_selection_to_dense_buffer(&selection, &[30])
        }),
        ("to_dense_buffer", &|array| array.to_dense_buffer()),
        ("get_slice", &|array| array.get_slice(&[0], &[30])),
        ("slice", &|array| {
            array.slice(&[0], &[30])?.to_dense_buffer()
        }),
        ("empty slice", &|array| {
            array.slice_to_dense_buffer(&[3], &[3], &[30])
        }),
        ("empty orthogonal", &|array| {
            array.orthogonal_selection_to_dense_buffer(&[vec![]], &[30])
        }),
    ];
    let (frame, data) = frame_with_typesize(4, None);
    let array = B2ndArray::from_contiguous_frame(&frame).unwrap();
    for (name, read) in &reads[..6] {
        assert_eq!(read(&array).unwrap(), data, "{name}");
    }
    for (name, read) in &reads[6..] {
        assert_eq!(read(&array).unwrap(), [0; 120], "{name}");
    }
    let size = 0x1300_0001;
    // With 0 the frame has chunks of any size. Other wrong sizes do not get past opening.
    let (frame, _) = frame_with_typesize(size, Some(0));
    let array = B2ndArray::from_contiguous_frame(&frame).unwrap();
    for (name, read) in &reads {
        let (result, mb) = allocated_mb(|| read(&array));
        assert!(result.is_err(), "{name}");
        assert!(mb < 4, "{name}: {mb} MB");
    }
    for chunksize in [None, Some(size)] {
        let (frame, _) = frame_with_typesize(size, chunksize);
        let (result, mb) = allocated_mb(|| B2ndArray::from_contiguous_frame(&frame));
        assert!(result.is_err() && mb < 4, "{mb} MB");
    }
}

/// With huge items or shapes, a slice could seem to touch millions of chunks.
#[test]
fn slices_only_list_chunks_that_exist() {
    let _lock = COUNTERS.lock().unwrap_or_else(|err| err.into_inner());
    let invalid = i64::from(BLOSC2_ERROR_INVALID_PARAM);
    let mut plain = Schunk::new(cparams(4), DParams::default());
    for _ in 0..5 {
        plain.append_buffer(&[1; 40]).unwrap();
    }
    let list = |start, stop| blosc2_schunk_get_slice_nchunks(&plain, start, stop);
    assert_eq!(list(9, 21), (3, Some(vec![0, 1, 2])));
    assert_eq!(list(35, 50), (2, Some(vec![3, 4])));
    assert_eq!(list(35, 1 << 60), (2, Some(vec![3, 4])));
    assert_eq!(list(50, 60), (0, None));
    assert_eq!(list((1 << 62) - 1, (1 << 62) - 1), (0, None));
    assert_eq!(list(21, 9), (invalid, None));

    let size = 0x1300_0001;
    for chunksize in [None, Some(0)] {
        let (frame, _) = frame_with_typesize(size, chunksize);
        let schunk = Schunk::from_contiguous_frame(&frame).unwrap();
        let ((count, _), mb) = allocated_mb(|| blosc2_schunk_get_slice_nchunks(&schunk, 1, 500));
        assert!(count <= 30 && mb < 4, "{count} chunks, {mb} MB");
    }

    // The metadata ask for a million chunks, but there is one.
    let cparams = cparams(1);
    let mut schunk = Schunk::new(cparams.clone(), DParams::default());
    schunk.append_buffer(&[1]).unwrap();
    let meta = B2ndMeta::new(vec![1 << 20], vec![1], vec![1], "|u1", 0).unwrap();
    schunk
        .add_metalayer("b2nd", &meta.serialize().unwrap())
        .unwrap();
    let (result, mb) = allocated_mb(|| blosc2_get_slice_nchunks(&schunk, &[0], &[1 << 20]));
    assert_eq!(result, (i64::from(BLOSC2_ERROR_INVALID_HEADER), None));
    assert!(mb < 4, "{mb} MB");
    let array = B2ndArray::zeros(meta, cparams, DParams::default()).unwrap();
    let (count, chunks) = b2nd_get_slice_nchunks(&array, &[5], &[i64::MAX / 2]);
    assert_eq!(count, (1 << 20) - 5);
    assert_eq!(chunks.unwrap(), (5..1 << 20).collect::<Vec<i64>>());
}

/// The output may well be much larger than the frame.
#[test]
fn large_selections_of_a_small_array_can_be_read() {
    let _lock = COUNTERS.lock().unwrap_or_else(|err| err.into_inner());
    let meta = B2ndMeta::new(vec![4, 1000], vec![2, 100], vec![1, 100], "|V64", 0).unwrap();
    let array = B2ndArray::zeros(meta, cparams(64), DParams::default()).unwrap();
    assert!(array.to_contiguous_frame().unwrap().len() < 1000);
    let len = 32 << 20;
    let coords = vec![3999; len / 64];
    assert_eq!(array.select_sparse(&coords).unwrap(), vec![0; len]);
    let selection = [vec![1; len / 64 / 1000], (0..1000).collect()];
    let expected = len / 64 / 1000 * 64_000;
    assert_eq!(
        array.select_orthogonal(&selection).unwrap(),
        vec![0; expected]
    );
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
    let frame = array.to_contiguous_frame().unwrap();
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
    let zeroed = ZEROED.load(Ordering::Relaxed) - zeroed;
    assert!(zeroed < 4 << 20, "{zeroed} zeroed bytes");
}

/// Tables with an entry per block would take many times the size of such a chunk.
#[test]
fn slices_of_tiny_blocks_allocate_little_more_than_the_chunk() {
    let _lock = COUNTERS.lock().unwrap_or_else(|err| err.into_inner());
    let len = 1 << 20;
    let meta = B2ndMeta::new(vec![len as i64], vec![len], vec![1], "|u1", 0).unwrap();
    let array = B2ndArray::zeros(meta, cparams(1), DParams::default()).unwrap();
    // The mask, the chunk and the result, and a short-lived index for every block read.
    for (range, limit) in [(5..6, 4 * len), (1..len as i64, 13 * len)] {
        let read = || array.get_slice(&[range.start], &[range.end]).unwrap();
        let mut data = Vec::new();
        let bytes = all_allocated(|| data = read());
        assert_eq!(data, vec![0; (range.end - range.start) as usize]);
        assert!(bytes < limit as usize, "{range:?}: {bytes} bytes");
    }
}

/// Bytes that `f` allocates, zeroed or not.
fn all_allocated(f: impl FnOnce()) -> usize {
    let count = || ALLOCATED.load(Ordering::Relaxed) + ZEROED.load(Ordering::Relaxed);
    let before = count();
    f();
    count() - before
}

#[test]
fn raw_chunks_are_written_straight_to_the_destination() {
    let _lock = COUNTERS.lock().unwrap_or_else(|err| err.into_inner());
    let len = 8 << 20;
    let mut state = 1u64;
    let data: Vec<u8> = std::iter::repeat_with(|| {
        state = state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (state >> 56) as u8
    })
    .take(len)
    .collect();
    let mut dest = vec![0; len + 32];
    // With compression there is one buffer, for the chunk that turns out too large, and LZ4
    // allocates a small table per stream.
    for (clevel, limit) in [(5, len + (4 << 20)), (0, 1 << 20)] {
        let context = CContext::new(CParams {
            compcode: BLOSC_LZ4,
            clevel,
            nthreads: 1,
            ..cparams(4)
        });
        let bytes = all_allocated(|| {
            assert_eq!(context.compress_into(&data, &mut dest), Ok(len + 32));
        });
        assert!(ChunkHeader::read(&dest).unwrap().memcpyed());
        assert!(dest[32..] == data[..]);
        assert!(bytes < limit, "level {clevel}: {bytes} bytes");
    }
}

#[test]
fn zlib_does_not_allocate_its_state_for_every_block() {
    let _lock = COUNTERS.lock().unwrap_or_else(|err| err.into_inner());
    let len = 1 << 20;
    let data: Vec<u8> = (0..len).map(|i| (i / 64 % 251) as u8).collect();
    let context = CContext::new(CParams {
        compcode: BLOSC_ZLIB,
        blocksize: 256,
        nthreads: 1,
        ..cparams(1)
    });
    let mut chunk = Vec::new();
    let bytes = all_allocated(|| chunk = context.compress(&data).unwrap());
    assert!(!ChunkHeader::read(&chunk).unwrap().memcpyed());
    assert!(bytes < 4 << 20, "compress: {bytes} bytes");
    let bytes = all_allocated(|| assert!(decompress(&chunk).unwrap() == data));
    assert!(bytes < 4 << 20, "decompress: {bytes} bytes");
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
    let mut frame = array.to_contiguous_frame().unwrap();
    for blocksize in [0, 11, 100] {
        frame[53..57].copy_from_slice(&i32::to_be_bytes(blocksize));
        let array = B2ndArray::from_contiguous_frame(&frame).unwrap();
        let header = array.schunk.chunk_header(0).unwrap();
        assert_ne!(header.blocksize, 10);
        assert_eq!(array.to_dense_buffer().unwrap(), vec![0; 400]);
        assert_eq!(array.get_slice(&[1, 45], &[3, 55]).unwrap(), vec![0; 20]);
        let selection = [vec![3, 0], vec![99]];
        assert_eq!(array.select_orthogonal(&selection).unwrap(), vec![0; 2]);
    }
}

/// NDLZ works on cells of 16 or 64 bytes, too small to allocate for each.
#[cfg(feature = "plugin-ndlz")]
#[test]
fn ndlz_does_not_allocate_for_every_cell() {
    use blosc2_pure_rs::codecs::{compress_ndlz_2d_block, decompress_block_with_meta};
    let _lock = COUNTERS.lock().unwrap_or_else(|err| err.into_inner());
    const SIDE: usize = 512;
    // Half of the cells are constant, so that the block can be compressed.
    let data: Vec<u8> = (0..SIDE * SIDE)
        .map(|i| if i % 32 < 16 { 0 } else { (i * i / 7) as u8 })
        .collect();
    let total = || ALLOCATED.load(Ordering::Relaxed) + ZEROED.load(Ordering::Relaxed);
    for meta in [4, 8] {
        let mut packed = vec![0; SIDE * SIDE * 2];
        let mut unpacked = vec![0; SIDE * SIDE];
        let before = total();
        let size = compress_ndlz_2d_block(meta, [SIDE as i32; 2], &data, &mut packed);
        let compressed = total();
        assert!(size > 0 && (size as usize) < data.len());
        let size = decompress_block_with_meta(
            blosc2_pure_rs::constants::BLOSC_CODEC_NDLZ,
            meta,
            &packed[..size as usize],
            &mut unpacked,
        );
        let decompressed = total();
        assert_eq!(size as usize, data.len());
        assert!(unpacked == data);
        // Other test threads may allocate a little meanwhile.
        assert!(compressed - before < data.len() / 8, "compress {meta}");
        assert!(
            decompressed - compressed < data.len() / 8,
            "decompress {meta}"
        );
    }
}

/// NDLZ needs the block shape for every block, but not the dtype.
#[cfg(feature = "plugin-ndlz")]
#[test]
fn ndlz_does_not_copy_the_dtype_for_every_block() {
    let _lock = COUNTERS.lock().unwrap_or_else(|err| err.into_inner());
    const SIDE: usize = 256;
    let data: Vec<u8> = (0..SIDE * SIDE).map(|i| (i / 40) as u8).collect();
    let dtype = "x".repeat(1 << 20);
    let shape = vec![SIDE as i64; 2];
    let meta = B2ndMeta::new(shape, vec![SIDE as i32; 2], vec![16; 2], dtype, 0).unwrap();
    let cparams = CParams {
        compcode: blosc2_pure_rs::constants::BLOSC_CODEC_NDLZ,
        compcode_meta: 4,
        filters: [0; 6],
        ..cparams(1)
    };
    let (array, mb) =
        allocated_mb(|| B2ndArray::from_dense_buffer(meta, &data, cparams, DParams::default()));
    let array = array.unwrap();
    assert!(mb < 30, "create: {mb} MB");
    assert!(array.to_dense_buffer().unwrap() == data);
}

/// ZFP needs the block shape for every block, but not the dtype.
#[cfg(feature = "plugin-zfp")]
#[test]
fn zfp_does_not_copy_the_dtype_for_every_block() {
    let _lock = COUNTERS.lock().unwrap_or_else(|err| err.into_inner());
    const NITEMS: usize = 32 * 1024;
    let data: Vec<u8> = (0..NITEMS)
        .flat_map(|i| (i as f32 * 0.01).sin().to_le_bytes())
        .collect();
    let dtype = "x".repeat(1 << 20);
    let shape = vec![NITEMS as i64];
    let meta = B2ndMeta::new(shape, vec![NITEMS as i32], vec![64], dtype, 0).unwrap();
    let cparams = CParams {
        compcode: blosc2_pure_rs::constants::BLOSC_CODEC_ZFP_FIXED_ACCURACY,
        compcode_meta: -3i8 as u8,
        filters: [0; 6],
        ..cparams(4)
    };
    let (array, mb) =
        allocated_mb(|| B2ndArray::from_dense_buffer(meta, &data, cparams, DParams::default()));
    let array = array.unwrap();
    assert!(mb < 30, "create: {mb} MB");
    let (_, mb) = allocated_mb(|| array.to_dense_buffer().unwrap());
    assert!(mb < 30, "read: {mb} MB");
}

/// Like C with a context, compressing many chunks with one thread uses the same buffers.
#[test]
fn compressing_with_one_thread_reuses_its_buffers() {
    let _lock = COUNTERS.lock().unwrap_or_else(|err| err.into_inner());
    let data: Vec<u8> = (0..64u32 << 10)
        .map(|i| (i.wrapping_mul(2654435761) >> 24) as u8)
        .collect();
    let mut dest = vec![0; data.len() + 32];
    for filters in [
        [0; 6],
        [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
        [0, 0, 0, 0, BLOSC_TRUNC_PREC, BLOSC_SHUFFLE],
    ] {
        let context = CContext::new(CParams {
            compcode: BLOSC_LZ4,
            filters,
            filters_meta: [0, 0, 0, 0, 10, 0],
            ..cparams(4)
        });
        context.compress_into(&data, &mut dest).unwrap();
        let total = || ALLOCATED.load(Ordering::Relaxed) + ZEROED.load(Ordering::Relaxed);
        let before = total();
        for _ in 0..100 {
            context.compress_into(&data, &mut dest).unwrap();
        }
        let per_call = (total() - before) / 100;
        // The chunk is put together in a new buffer, and LZ4 has a table for every stream.
        let limit = data.len() + 4 * 16 * 1024 + 1024;
        assert!(per_call < limit, "{filters:?}: {per_call} bytes");
    }
}

/// The chunks of a contiguous frame stay in the file, whatever is done to a few of them.
#[test]
fn a_frame_is_edited_without_reading_it() {
    let _alone = COUNTERS.lock().unwrap_or_else(|err| err.into_inner());
    const NCHUNKS: i64 = 100;
    const ITEMS: i64 = 1 << 18;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("frame");
    let noise = |seed: u64, items: i64| -> Vec<u8> {
        let mut x = seed + 1;
        let next = |_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            (x as u32).to_le_bytes()
        };
        (0..items).flat_map(next).collect()
    };
    let shape = vec![NCHUNKS * ITEMS];
    let meta = B2ndMeta::new(shape, vec![ITEMS as i32], vec![1 << 14], "<i4", 0).unwrap();
    let all = noise(0, NCHUNKS * ITEMS);
    let array = B2ndArray::from_dense_buffer(meta, &all, cparams(4), DParams::default()).unwrap();
    array.save_append(&path).unwrap();
    drop((array, all));
    let file_mb = std::fs::metadata(&path).unwrap().len() >> 20;
    assert!(file_mb >= 100, "{file_mb}");

    let (mut array, mb) = allocated_mb(|| B2ndArray::open(&path).unwrap());
    assert!(mb < 1, "opening: {mb} MB");
    // A chunk takes 1 MB. Compressing and checking one takes a few buffers of that size.
    let mut check = |what: &str, edit: &mut dyn FnMut(&mut B2ndArray)| {
        for _ in 0..3 {
            let mb = allocated_mb(|| edit(&mut array)).1;
            assert!(mb < 16, "{what}: {mb} MB");
        }
    };
    let (ten, chunk) = (noise(1, 10), noise(2, ITEMS));
    check("set_slice", &mut |array| {
        let start = 50 * ITEMS + 7;
        array
            .set_slice_from_dense_buffer(&[start], &[start + 10], &[10], &ten)
            .unwrap()
    });
    check("get_slice", &mut |array| {
        let start = 70 * ITEMS + 7;
        array.get_slice(&[start], &[start + 10]).unwrap();
    });
    check("update", &mut |array| {
        array.schunk.update_buffer(30, &chunk).unwrap();
    });
    check("view", &mut |array| {
        let mut view = array.expand_dims_view(&[true, false]).unwrap();
        view.schunk.update_buffer(31, &chunk).unwrap();
    });
    check("append", &mut |array| {
        array.append(0, &[ITEMS], &chunk).unwrap()
    });
    check("vlmetalayer", &mut |array| {
        array.schunk.try_remove_vlmetalayer("layer").unwrap();
        array.schunk.add_vlmetalayer("layer", b"content").unwrap();
    });
    drop(array);

    let mut schunk = Schunk::open(path.to_str().unwrap()).unwrap();
    let mb = allocated_mb(|| {
        schunk.insert_buffer(5, &chunk).unwrap();
        schunk.delete_chunk(9).unwrap();
        schunk.set_slice(12_345_678, &ten).unwrap();
        // The copy keeps the chunks that it had.
        let copy = schunk.clone();
        schunk.update_buffer(7, &chunk).unwrap();
        assert!(copy.decompress_chunk(7).unwrap() != chunk);
    })
    .1;
    assert!(mb < 40, "{mb} MB");
}

/// Bytes that this process has read from files.
#[cfg(target_os = "linux")]
fn bytes_read() -> u64 {
    let io = std::fs::read_to_string("/proc/self/io").unwrap();
    let count = io.lines().find_map(|line| line.strip_prefix("rchar: "));
    count.unwrap().parse().unwrap()
}

#[cfg(target_os = "linux")]
#[test]
fn slices_read_only_the_blocks_they_need() {
    let _alone = COUNTERS.lock().unwrap_or_else(|err| err.into_inner());
    let mut x = 1u32;
    let noise = (0..4 << 20).map(|_| {
        x = x.wrapping_mul(1664525).wrapping_add(1013904223);
        (x >> 24) as u8
    });
    let data: Vec<u8> = noise.collect();
    let meta = B2ndMeta::new(
        vec![4, 1 << 18],
        vec![1, 1 << 18],
        vec![1, 1 << 12],
        "<i4",
        0,
    );
    let array =
        B2ndArray::from_dense_buffer(meta.unwrap(), &data, cparams(4), DParams::default()).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let paths = [dir.path().join("array.b2nd"), dir.path().join("array")];
    array.schunk.to_file(paths[0].to_str().unwrap()).unwrap();
    array.save_sframe(&paths[1]).unwrap();
    for path in paths {
        let array = B2ndArray::open(&path).unwrap();
        let lazy = LazySchunk::open_with(&path, 0, StdioParams::default()).unwrap();
        let start = 4 * ((1 << 18) + 5000);
        let expected = &data[start..start + 40];
        let cost = |read: &dyn Fn() -> Vec<u8>| {
            let before = bytes_read();
            assert_eq!(read(), expected);
            bytes_read() - before
        };
        let slices: [&dyn Fn() -> Vec<u8>; 4] = [
            &|| array.get_slice(&[1, 5000], &[2, 5010]).unwrap(),
            &|| {
                array
                    .select_orthogonal(&[vec![1], (5000..5010).collect()])
                    .unwrap()
            },
            &|| array.schunk.get_slice(start, 40).unwrap(),
            &|| lazy.get_slice(start, 40).unwrap(),
        ];
        for (idx, slice) in slices.iter().enumerate() {
            // A chunk has 1 MiB and a block 16 KiB.
            let cost = cost(slice);
            assert!(cost < 40_000, "{path:?}: slice {idx} read {cost} bytes");
        }
    }
}
