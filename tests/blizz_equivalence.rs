//! Comparison of the Blizz codec with C. All tests are skipped if the C version is older
//! than the codec.
#![cfg(feature = "_ffi")]
mod common;

use blosc2_pure_rs::b2nd::{b2nd_get_slice_cbuffer, b2nd_set_slice_cbuffer, B2ndArray, B2ndMeta};
use blosc2_pure_rs::compress::{
    compress_vl_blocks, decompress_chunk, decompress_chunk_into, decompress_chunk_with_threads,
    decompress_vl_blocks, getitem, CContext, CParams, DParams,
};
use blosc2_pure_rs::schunk::Schunk;
use blosc2_pure_rs::{BLOSC2_MAX_FILTERS, BLOSC_BLIZZ};
use common::ffi;
use std::ffi::c_void;
use std::time::{Duration, Instant};

/// Bytes that a chunk may be larger than its data.
const OVERHEAD: usize = 32;

/// The guard for tests with C, or `None` if this C version has no Blizz.
fn c_with_blizz() -> Option<common::Blosc2> {
    let guard = common::Blosc2::new();
    // SAFETY: a valid C string.
    let code = unsafe { ffi::blosc2_compname_to_compcode(c"blizz".as_ptr()) };
    if code != i32::from(BLOSC_BLIZZ) {
        println!("skipped: this C version has no Blizz");
        return None;
    }
    Some(guard)
}

struct Random(u64);

impl Random {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0.wrapping_mul(0x2545_F491_4F6C_DD1D) >> 8
    }

    fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }

    fn pick<T: Copy>(&mut self, items: &[T]) -> T {
        items[self.below(items.len())]
    }
}

const KINDS: usize = 21;

/// Data that makes the codec use its different modes.
fn data(random: &mut Random, kind: usize, len: usize, typesize: usize) -> Vec<u8> {
    let mut out = vec![0u8; len];
    let rare = 1 + random.below(60);
    let mask = random.next() as u8;
    match kind {
        0 => out.fill_with(|| random.next() as u8),
        // Sparse values.
        1 => {
            let mut i = random.below(300);
            while i < len {
                out[i] = random.next() as u8;
                i += 1 + random.below(8 * rare);
            }
        }
        // Few symbols.
        2 | 3 => {
            let count = if kind == 2 { 1 + random.below(17) } else { 2 };
            let symbols: Vec<u8> = (0..count).map(|_| random.next() as u8).collect();
            out.fill_with(|| symbols[random.below(count)]);
        }
        // Counters with noise.
        4 | 5 => {
            let step = random.next() >> random.below(50);
            let noise = random.below(40) as u32;
            let mut value = random.next();
            for item in out.chunks_mut(typesize) {
                value = value.wrapping_add(step);
                let noisy = if kind == 5 {
                    value ^ (random.next() & ((1 << noise) - 1))
                } else {
                    value
                };
                for (byte, value) in item.iter_mut().zip(noisy.to_le_bytes()) {
                    *byte = value;
                }
            }
        }
        // Floating-point numbers.
        6 | 7 => {
            let scale = (1 + random.below(1000)) as f64 / 7000.0;
            for (i, item) in out.chunks_mut(typesize).enumerate() {
                let value = (i as f64 * scale).sin() * 100.0;
                let bytes = if typesize >= 8 {
                    value.to_le_bytes()
                } else {
                    let bytes = (value as f32).to_le_bytes();
                    [bytes[0], bytes[1], bytes[2], bytes[3], 0, 0, 0, 0]
                };
                let skip = if kind == 7 && typesize == 2 { 2 } else { 0 };
                for (byte, value) in item.iter_mut().zip(&bytes[skip..]) {
                    *byte = *value;
                }
            }
        }
        // BF16 weights, with outliers.
        8 | 9 => {
            for item in out.chunks_mut(2) {
                let sum: i64 = (0..6).map(|_| random.below(2001) as i64 - 1000).sum();
                let mut word = ((sum as f32 / 40000.0).to_bits() >> 16) as u16;
                if kind == 9 && random.below(8 * rare) == 0 {
                    word = random.next() as u16;
                }
                for (byte, value) in item.iter_mut().zip(word.to_le_bytes()) {
                    *byte = value;
                }
            }
        }
        // Repeated pieces.
        10 | 11 => {
            let period = 1 + random.below(if kind == 10 { 20 } else { 40000 });
            for i in 0..len {
                out[i] = if i < period || random.below(200 * rare) == 0 {
                    random.next() as u8
                } else {
                    out[i - period]
                };
            }
        }
        // Noise in some bits.
        12 => out.fill_with(|| random.next() as u8 & mask),
        // Different noise in each byte of an item.
        13 => {
            let masks: Vec<u8> = (0..typesize)
                .map(|_| (random.next() >> random.below(12)) as u8)
                .collect();
            for (i, byte) in out.iter_mut().enumerate() {
                *byte = random.next() as u8 & masks[i % typesize];
            }
        }
        // Noise with random walks in the last bytes.
        14 | 15 => {
            let noisy = random.below(typesize + 1);
            let mut walk = vec![0u8; typesize];
            for (i, byte) in out.iter_mut().enumerate() {
                let place = i % typesize;
                if random.below(rare) == 0 {
                    let step = if kind == 14 {
                        random.below(3)
                    } else {
                        random.below(9)
                    };
                    walk[place] = walk[place].wrapping_add(step as u8).wrapping_sub(1);
                }
                *byte = if place < noisy {
                    random.next() as u8
                } else {
                    walk[place]
                };
            }
        }
        // Skewed symbols for Huffman codes, some with long ones.
        16 => {
            let flat = random.below(3) as u32;
            out.fill_with(|| ((random.next() | 1 << 40).trailing_zeros() >> flat) as u8 ^ mask);
        }
        // Repeated labels.
        17 => {
            let run = typesize * (1 + random.below(100));
            for part in out.chunks_mut(run) {
                let label: Vec<u8> = (0..typesize).map(|_| random.next() as u8).collect();
                for (byte, label) in part.iter_mut().zip(label.iter().cycle()) {
                    *byte = *label;
                }
            }
        }
        // Runs with random lengths.
        18 => {
            let mut i = 0;
            while i < len {
                let bits = random.below(17);
                let run = 1 + random.below(1 << bits).min(len - i - 1);
                if random.below(2) == 0 {
                    out[i..i + run].fill(random.next() as u8);
                } else {
                    out[i..i + run].fill_with(|| random.next() as u8);
                }
                i += run;
            }
        }
        // Values at regular places.
        19 => {
            let step = typesize * (2 + random.below(60));
            let few = random.below(2) == 0;
            for byte in out.iter_mut().skip(random.below(step)).step_by(step) {
                *byte = if few { mask } else { random.next() as u8 };
            }
        }
        // A mixture.
        _ => {
            let mut i = 0;
            while i < len {
                let part = (typesize * (1 + random.below(20000 / typesize))).min(len - i);
                let kind = random.below(KINDS - 1);
                out[i..i + part].copy_from_slice(&data(random, kind, part, typesize));
                i += part;
            }
        }
    }
    out
}

fn cparams(clevel: u8, typesize: usize, blocksize: usize) -> CParams {
    CParams {
        compcode: BLOSC_BLIZZ,
        clevel,
        typesize: typesize as i32,
        blocksize: blocksize as i32,
        filters: [0; BLOSC2_MAX_FILTERS],
        ..Default::default()
    }
}

fn to_c(cparams: &CParams) -> ffi::blosc2_cparams {
    // SAFETY: a plain C function.
    let mut out = unsafe { ffi::blosc2_get_blosc2_cparams_defaults() };
    out.compcode = cparams.compcode;
    out.compcode_meta = cparams.compcode_meta;
    out.clevel = cparams.clevel;
    out.typesize = cparams.typesize;
    out.blocksize = cparams.blocksize;
    out.splitmode = cparams.splitmode;
    out.nthreads = cparams.nthreads;
    out.filters = cparams.filters;
    out.filters_meta = cparams.filters_meta;
    out
}

struct CCompress(*mut ffi::blosc2_context);

impl CCompress {
    fn new(cparams: &CParams) -> Self {
        // SAFETY: valid parameters.
        let context = unsafe { ffi::blosc2_create_cctx(to_c(cparams)) };
        assert!(!context.is_null());
        CCompress(context)
    }

    fn compress(&self, src: &[u8], dest: &mut [u8]) -> i32 {
        // SAFETY: the pointers and lengths belong together.
        unsafe {
            ffi::blosc2_compress_ctx(
                self.0,
                src.as_ptr().cast(),
                src.len() as i32,
                dest.as_mut_ptr().cast(),
                dest.len() as i32,
            )
        }
    }
}

impl Drop for CCompress {
    fn drop(&mut self) {
        // SAFETY: made by `new`.
        unsafe { ffi::blosc2_free_ctx(self.0) };
    }
}

fn c_decompress(chunk: &[u8], dest: &mut [u8]) -> i32 {
    // SAFETY: the pointers and lengths belong together.
    unsafe {
        let context = ffi::blosc2_create_dctx(ffi::blosc2_get_blosc2_dparams_defaults());
        let len = ffi::blosc2_decompress_ctx(
            context,
            chunk.as_ptr().cast(),
            chunk.len() as i32,
            dest.as_mut_ptr().cast(),
            dest.len() as i32,
        );
        ffi::blosc2_free_ctx(context);
        len
    }
}

/// Like `assert_eq!`, but without printing everything.
#[track_caller]
fn assert_same(ours: &[u8], expected: &[u8], context: &str) {
    assert_eq!(ours.len(), expected.len(), "{context}");
    if let Some(pos) = ours.iter().zip(expected).position(|(a, b)| a != b) {
        let part = pos.saturating_sub(16)..(pos + 16).min(ours.len());
        panic!(
            "byte {pos} of {}: {:?} but expected {:?}: {context}",
            ours.len(),
            &ours[part.clone()],
            &expected[part]
        );
    }
}

/// The first bytes of the blocks of a chunk, which tell their encodings.
fn block_tags(chunk: &[u8]) -> Vec<u8> {
    let word = |pos: usize| i32::from_le_bytes(chunk[pos..pos + 4].try_into().unwrap());
    let (nbytes, blocksize) = (word(4), word(8));
    if chunk[2] & 2 != 0 || chunk[31] & 0x70 != 0 {
        return Vec::new();
    }
    (0..(nbytes + blocksize - 1) / blocksize)
        .filter_map(|block| {
            let start = word(32 + 4 * block as usize) as usize;
            let raw = blocksize.min(nbytes - block * blocksize);
            (word(start) > 0 && word(start) != raw).then(|| chunk[start + 4])
        })
        .collect()
}

/// How long the randomized tests run, per seed.
fn time_limit() -> Duration {
    let seconds = std::env::var("BLIZZ_TEST_SECONDS").ok();
    Duration::from_secs(seconds.and_then(|s| s.parse().ok()).unwrap_or(3))
}

fn seed() -> u64 {
    let seed = std::env::var("BLIZZ_TEST_SEED").ok();
    seed.and_then(|s| s.parse().ok()).unwrap_or(1) * 0x9E37_79B9_7F4A_7C15
}

/// A size that is often small or near a power of two.
fn random_size(random: &mut Random, max: usize) -> usize {
    let bits = 1 + random.below(max.ilog2() as usize);
    let size = match random.below(3) {
        0 => (1 << bits) + random.below(5),
        1 => (1usize << bits).saturating_sub(random.below(5)),
        _ => 1 + random.below(1 << (bits + 1)),
    };
    size.clamp(1, max)
}

const TYPESIZES: [usize; 14] = [1, 1, 1, 2, 2, 2, 3, 4, 4, 5, 7, 8, 16, 31];

#[test]
fn chunks_have_the_same_bytes_as_from_c() {
    let Some(_guard) = c_with_blizz() else { return };
    let mut random = Random(seed());
    let start = Instant::now();
    let mut tags = std::collections::BTreeMap::new();
    let mut rounds = 0;
    while start.elapsed() < time_limit() || rounds < 300 {
        let typesize = random.pick(&TYPESIZES);
        let len = random_size(&mut random, 600_000);
        let kind = rounds % KINDS;
        let src = data(&mut random, kind, len, typesize);
        let blocksize = if random.below(2) == 0 {
            0
        } else {
            random_size(&mut random, 300_000)
        };
        for clevel in [random.below(10) as u8, random.below(10) as u8] {
            let context = format!("{kind} {len} {typesize} {blocksize} {clevel} {rounds}");
            let cparams = cparams(clevel, typesize, blocksize);
            let c = CCompress::new(&cparams);
            let rust = CContext::new(cparams.clone());
            let mut expected = vec![0; len + OVERHEAD];
            let expected_len = c.compress(&src, &mut expected);
            let mut chunk = vec![0; len + OVERHEAD];
            let chunk_len = rust
                .compress_chunk_into(&src, &mut chunk)
                .unwrap_or_else(|err| panic!("{err}: {context}"));
            assert_eq!(chunk_len as i32, expected_len, "{context}");
            chunk.truncate(chunk_len);
            assert_same(&chunk, &expected[..chunk_len], &context);
            assert!(rust.compress_chunk(&src).unwrap() == chunk, "{context}");
            for tag in block_tags(&chunk) {
                *tags.entry(tag).or_insert(0) += 1;
            }

            let mut back = vec![1; len];
            assert_eq!(c_decompress(&chunk, &mut back), len as i32, "{context}");
            assert!(back == src, "{context}");
            let back = decompress_chunk(&chunk).expect(&context);
            assert!(back == src, "{context}");

            // Output limits.
            let around = chunk_len.saturating_sub(random.below(4)) + random.below(3);
            for room in [
                around,
                random.below(chunk_len + 1),
                chunk_len,
                2 * len + 100,
            ] {
                let mut expected = vec![0; room];
                let expected_len = c.compress(&src, &mut expected);
                let mut limited = vec![0; room];
                match rust.compress_chunk_into(&src, &mut limited) {
                    Ok(len) => {
                        assert_eq!(len as i32, expected_len, "room {room}: {context}");
                        assert!(limited[..len] == expected[..len], "room {room}: {context}");
                    }
                    Err(err) => {
                        assert!(expected_len <= 0, "{err}, room {room}: {context}");
                    }
                }
            }
        }
        rounds += 1;
    }
    println!("{rounds} rounds, blocks by tag: {tags:?}");
}

/// `len` bytes of random kinds.
fn mixed_data(random: &mut Random, len: usize, typesize: usize) -> Vec<u8> {
    let kind = random.below(KINDS);
    data(random, kind, len, typesize)
}

/// Compress with C, the way it does for a super-chunk.
fn c_chunk(cparams: &CParams, src: &[u8]) -> Vec<u8> {
    let mut chunk = vec![0; src.len() + OVERHEAD];
    let len = CCompress::new(cparams).compress(src, &mut chunk);
    assert!(len > 0);
    chunk.truncate(len as usize);
    chunk
}

/// C uses one thread for these, whose limit for the output changes what Blizz stores.
#[test]
fn threads_do_not_change_chunks_of_one_block_and_a_rest() {
    let Some(_guard) = c_with_blizz() else { return };
    let mut random = Random(seed());
    for round in 0..3000 {
        let typesize = random.pick(&TYPESIZES);
        let blocksize = typesize * (1 + random.below(4000 / typesize));
        let len = blocksize + 1 + random.below(blocksize);
        if len == 2 * blocksize {
            // Threads write two whole blocks in any order.
            continue;
        }
        let src = mixed_data(&mut random, len, typesize);
        let mut cparams = cparams(1 + (round % 9) as u8, typesize, blocksize);
        cparams.nthreads = 3;
        let expected = c_chunk(&cparams, &src);
        let mut chunk = vec![0; expected.len().max(len + OVERHEAD)];
        let context = CContext::new(cparams);
        let written = context.compress_chunk_into(&src, &mut chunk).unwrap();
        let name =
            format!("round {round}, {len} bytes, blocks of {blocksize}, items of {typesize}");
        assert_same(&chunk[..written], &expected, &name);
    }
}

#[test]
fn threads_and_items_work_both_ways() {
    let Some(_guard) = c_with_blizz() else { return };
    let mut random = Random(seed());
    for round in 0..60 {
        let typesize = random.pick(&TYPESIZES);
        let nitems = 1 + random.below(1_000_000 / typesize);
        let src = mixed_data(&mut random, nitems * typesize, typesize);
        let mut cparams = cparams(1 + (round % 9) as u8, typesize, 0);
        cparams.nthreads = 3;
        let ours = CContext::new(cparams.clone()).compress_chunk(&src).unwrap();
        let theirs = c_chunk(&cparams, &src);
        assert_eq!(ours[8..12], theirs[8..12], "block size of round {round}");
        for chunk in [&ours, &theirs] {
            let mut back = vec![0; src.len()];
            assert_eq!(c_decompress(chunk, &mut back), src.len() as i32);
            assert!(back == src);
            assert!(decompress_chunk_with_threads(chunk, 3).unwrap() == src);
            for _ in 0..5 {
                let start = random.below(nitems);
                let limit = 1 << random.below(18);
                let count = 1 + random.below((nitems - start).min(limit));
                let part = &src[start * typesize..(start + count) * typesize];
                assert!(getitem(chunk, start, count).unwrap() == part);
                let mut found = vec![0; part.len()];
                // SAFETY: the pointers and lengths belong together.
                let len = unsafe {
                    ffi::blosc2_getitem(
                        chunk.as_ptr().cast(),
                        chunk.len() as i32,
                        start as i32,
                        count as i32,
                        found.as_mut_ptr().cast(),
                        found.len() as i32,
                    )
                };
                assert_eq!(len, part.len() as i32);
                assert!(found == part);
            }
        }
    }
}

#[test]
fn chunks_of_blocks_with_own_lengths_work_both_ways() {
    let Some(_guard) = c_with_blizz() else { return };
    let mut random = Random(seed());
    for round in 0..150 {
        let typesize = random.pick(&TYPESIZES);
        let blocks: Vec<Vec<u8>> = (0..1 + random.below(6))
            .map(|_| {
                let len = random_size(&mut random, 100_000);
                mixed_data(&mut random, len, typesize)
            })
            .collect();
        let refs: Vec<&[u8]> = blocks.iter().map(Vec::as_slice).collect();
        // C reads outside of its tables at level 0.
        let cparams = cparams(1 + (round % 9) as u8, typesize, 0);
        let ours = compress_vl_blocks(&refs, &cparams).unwrap();

        let sources: Vec<*const c_void> = blocks.iter().map(|b| b.as_ptr().cast()).collect();
        let sizes: Vec<i32> = blocks.iter().map(|b| b.len() as i32).collect();
        let total: usize = blocks.iter().map(Vec::len).sum();
        let mut theirs = vec![0; total + OVERHEAD + 8 * blocks.len()];
        let context = CCompress::new(&cparams);
        // SAFETY: the pointers and lengths belong together.
        let len = unsafe {
            ffi::blosc2_vlcompress_ctx(
                context.0,
                sources.as_ptr(),
                sizes.as_ptr(),
                blocks.len() as i32,
                theirs.as_mut_ptr().cast(),
                theirs.len() as i32,
            )
        };
        assert!(len > 0, "{len}");
        theirs.truncate(len as usize);
        assert_same(
            &ours,
            &theirs,
            &format!("round {round}, {sizes:?}, {typesize}"),
        );
        assert!(decompress_vl_blocks(&theirs).unwrap() == blocks);

        let mut found = vec![std::ptr::null_mut::<c_void>(); blocks.len()];
        let mut found_sizes = vec![0; blocks.len()];
        // SAFETY: there is room for as many blocks as the chunk has. C allocates each of
        // them with `malloc`.
        unsafe {
            let context = ffi::blosc2_create_dctx(ffi::blosc2_get_blosc2_dparams_defaults());
            let count = ffi::blosc2_vldecompress_ctx(
                context,
                ours.as_ptr().cast(),
                ours.len() as i32,
                found.as_mut_ptr(),
                found_sizes.as_mut_ptr(),
                blocks.len() as i32,
            );
            ffi::blosc2_free_ctx(context);
            assert_eq!(count, blocks.len() as i32);
            for ((&found, len), block) in found.iter().zip(found_sizes).zip(&blocks) {
                let found_block = std::slice::from_raw_parts(found.cast::<u8>(), len as usize);
                assert!(found_block == block);
                free(found);
            }
        }
    }
}

extern "C" {
    fn free(ptr: *mut c_void);
}

/// Frames store a chunk of zeros only as a mark, and make a new header when it is read.
fn is_only_a_mark(chunk: &[u8]) -> bool {
    chunk[31] & 0x70 != 0
}

/// All chunks of a super-chunk of C, compressed and decompressed.
unsafe fn c_chunks(schunk: *mut ffi::blosc2_schunk) -> Vec<(Vec<u8>, Vec<u8>)> {
    (0..(*schunk).nchunks)
        .map(|i| {
            let mut chunk = std::ptr::null_mut();
            let mut needs_free = false;
            let len = ffi::blosc2_schunk_get_chunk(schunk, i, &mut chunk, &mut needs_free);
            assert!(len > 0);
            let compressed = std::slice::from_raw_parts(chunk, len as usize).to_vec();
            if needs_free {
                free(chunk.cast());
            }
            let mut plain = vec![0u8; (*schunk).chunksize as usize];
            let dest = plain.as_mut_ptr().cast();
            let len = ffi::blosc2_schunk_decompress_chunk(schunk, i, dest, plain.len() as i32);
            assert!(len > 0, "C, chunk {i}: {len}");
            plain.truncate(len as usize);
            (compressed, plain)
        })
        .collect()
}

#[test]
fn frames_work_both_ways() {
    let Some(_guard) = c_with_blizz() else { return };
    let dir = tempfile::tempdir().unwrap();
    let mut random = Random(seed());
    for round in 0..24 {
        let sparse = round % 3 == 2;
        let on_disk = round % 3 > 0;
        let typesize = random.pick(&TYPESIZES);
        let cparams = cparams((round % 10) as u8, typesize, 0);
        let len = typesize * (1 + random.below(150_000 / typesize));
        let mut parts: Vec<_> = (0..4)
            .map(|_| mixed_data(&mut random, len, typesize))
            .collect();
        let replacement = mixed_data(&mut random, len, typesize);

        // From Rust to C, with a change there.
        let mut schunk = Schunk::new(cparams.clone(), DParams::default());
        for part in &parts {
            schunk.append_buffer(part).unwrap();
        }
        let path = dir.path().join(format!("rust-{round}"));
        let urlpath = std::ffi::CString::new(path.to_str().unwrap()).unwrap();
        let mut frame = schunk.to_contiguous_frame().unwrap();
        // SAFETY: valid arguments. `frame` lives longer than the super-chunk.
        unsafe {
            let c_schunk = if sparse {
                schunk.write_sparse_frame_dir(&path).unwrap();
                ffi::blosc2_schunk_open(urlpath.as_ptr())
            } else if on_disk {
                std::fs::write(&path, &frame).unwrap();
                ffi::blosc2_schunk_open(urlpath.as_ptr())
            } else {
                ffi::blosc2_schunk_from_buffer(frame.as_mut_ptr(), frame.len() as i64, true)
            };
            assert!(!c_schunk.is_null());
            assert_eq!((*c_schunk).compcode, BLOSC_BLIZZ);
            for (i, (chunk, plain)) in c_chunks(c_schunk).into_iter().enumerate() {
                assert!(plain == parts[i], "round {round}, chunk {i}");
                assert!(
                    is_only_a_mark(&chunk) || chunk == c_chunk(&cparams, &plain),
                    "round {round}, chunk {i}"
                );
            }
            if on_disk {
                parts[1].clone_from(&replacement);
                let mut chunk = c_chunk(&cparams, &replacement);
                let count = ffi::blosc2_schunk_update_chunk(c_schunk, 1, chunk.as_mut_ptr(), true);
                assert_eq!(count, 4);
                parts.push(replacement[..typesize].to_vec());
                let last = parts[4].as_ptr().cast();
                let count = ffi::blosc2_schunk_append_buffer(c_schunk, last, typesize as i32);
                assert_eq!(count, 5);
            }
            ffi::blosc2_schunk_free(c_schunk);
        }
        if on_disk {
            let schunk = Schunk::open(path.to_str().unwrap()).unwrap();
            assert_eq!(schunk.cparams.compcode, BLOSC_BLIZZ);
            for (i, part) in parts.iter().enumerate() {
                assert!(schunk.decompress_chunk(i as i64).unwrap() == *part);
            }
            assert!(
                schunk.get_slice(len - 1, 2 * len).unwrap() == parts.concat()[len - 1..][..2 * len]
            );
        }

        // From C to Rust, with a change here.
        let path = dir.path().join(format!("c-{round}"));
        let urlpath = std::ffi::CString::new(path.to_str().unwrap()).unwrap();
        let mut c_cparams = to_c(&cparams);
        // SAFETY: valid arguments.
        let frame = unsafe {
            let mut storage: ffi::blosc2_storage = std::mem::zeroed();
            storage.contiguous = !sparse;
            storage.cparams = &mut c_cparams;
            if on_disk {
                storage.urlpath = urlpath.as_ptr().cast_mut();
            }
            let c_schunk = ffi::blosc2_schunk_new(&mut storage);
            assert!(!c_schunk.is_null());
            for part in &parts {
                let count = ffi::blosc2_schunk_append_buffer(
                    c_schunk,
                    part.as_ptr().cast(),
                    part.len() as i32,
                );
                assert!(count > 0);
            }
            let mut frame = std::ptr::null_mut();
            let mut needs_free = false;
            let len = ffi::blosc2_schunk_to_buffer(c_schunk, &mut frame, &mut needs_free);
            assert!(len > 0);
            let copy = std::slice::from_raw_parts(frame, len as usize).to_vec();
            if needs_free {
                free(frame.cast());
            }
            ffi::blosc2_schunk_free(c_schunk);
            copy
        };
        let mut schunk = if on_disk {
            Schunk::open(path.to_str().unwrap()).unwrap()
        } else {
            Schunk::from_contiguous_frame(&frame).unwrap()
        };
        assert_eq!(schunk.cparams.compcode, BLOSC_BLIZZ);
        assert_eq!(schunk.cparams.clevel, cparams.clevel);
        for (i, part) in parts.iter().enumerate() {
            assert!(schunk.decompress_chunk(i as i64).unwrap() == *part);
        }
        // Part of two chunks.
        let start = len - len / 3 / typesize * typesize;
        let count = (len / 2 / typesize).max(1) * typesize;
        schunk.set_slice(start, &replacement[..count]).unwrap();
        let mut all = parts.concat();
        all[start..start + count].copy_from_slice(&replacement[..count]);
        assert!(schunk.get_slice(0, all.len()).unwrap() == all);
        if on_disk {
            drop(schunk);
            // SAFETY: valid arguments.
            unsafe {
                let c_schunk = ffi::blosc2_schunk_open(urlpath.as_ptr());
                assert!(!c_schunk.is_null());
                let chunks: Vec<u8> = c_chunks(c_schunk).into_iter().flat_map(|c| c.1).collect();
                assert!(chunks == all, "round {round}");
                ffi::blosc2_schunk_free(c_schunk);
            }
        }
    }
}

/// A two-dimensional array and a slice of it.
struct Model {
    shape: [usize; 2],
    typesize: usize,
    data: Vec<u8>,
}

impl Model {
    fn rows(
        &self,
        start: [i64; 2],
        stop: [i64; 2],
    ) -> impl Iterator<Item = std::ops::Range<usize>> {
        let (width, typesize) = (self.shape[1], self.typesize);
        (start[0] as usize..stop[0] as usize).map(move |row| {
            let at = |column: i64| (row * width + column as usize) * typesize;
            at(start[1])..at(stop[1])
        })
    }

    fn get(&self, start: [i64; 2], stop: [i64; 2]) -> Vec<u8> {
        self.rows(start, stop)
            .flat_map(|row| self.data[row].to_vec())
            .collect()
    }

    fn set(&mut self, start: [i64; 2], stop: [i64; 2], values: &[u8]) {
        let mut values = values.iter();
        for row in self.rows(start, stop) {
            self.data[row].fill_with(|| *values.next().unwrap());
        }
    }

    fn random_slice(&self, random: &mut Random) -> ([i64; 2], [i64; 2]) {
        let start = self.shape.map(|dim| random.below(dim) as i64);
        let mut stop = self.shape.map(|dim| dim as i64);
        for (stop, start) in stop.iter_mut().zip(start) {
            *stop = start + 1 + random.below((*stop - start) as usize) as i64;
        }
        (start, stop)
    }
}

#[test]
fn arrays_work_both_ways() {
    let Some(_guard) = c_with_blizz() else { return };
    let mut random = Random(seed());
    for round in 0..40 {
        let typesize = random.pick(&[1, 2, 4, 8, 3]);
        let shape = [1 + random.below(300), 1 + random.below(300)];
        let chunkshape = shape.map(|dim| 1 + random.below(dim + 5) as i32);
        let blockshape = chunkshape.map(|dim| 1 + random.below(dim as usize) as i32);
        let len = shape[0] * shape[1] * typesize;
        let mut model = Model {
            shape,
            typesize,
            data: mixed_data(&mut random, len, typesize),
        };
        let mut cparams = cparams((round % 10) as u8, typesize, 0);
        cparams.nthreads = 1 + (round % 2) as i16;
        let c_shape = shape.map(|dim| dim as i64);

        // SAFETY: all pointers are valid, and shapes and buffers belong together.
        unsafe {
            let mut c_cparams = to_c(&cparams);
            let mut dparams = ffi::blosc2_get_blosc2_dparams_defaults();
            let mut storage: ffi::blosc2_storage = std::mem::zeroed();
            storage.contiguous = true;
            storage.cparams = &mut c_cparams;
            storage.dparams = &mut dparams;
            let context = ffi::b2nd_create_ctx(
                &storage,
                2,
                c_shape.as_ptr(),
                chunkshape.as_ptr(),
                blockshape.as_ptr(),
                std::ptr::null(),
                0,
                std::ptr::null(),
                0,
            );
            assert!(!context.is_null());
            let mut theirs = std::ptr::null_mut();
            let source = model.data.as_ptr().cast();
            let code = ffi::b2nd_from_cbuffer(context, &mut theirs, source, len as i64);
            assert_eq!(code, 0);
            ffi::b2nd_free_ctx(context);

            let meta = B2ndMeta::with_default_dtype(
                c_shape.to_vec(),
                chunkshape.to_vec(),
                blockshape.to_vec(),
                typesize,
            )
            .unwrap();
            let ours = B2ndArray::from_dense_buffer(
                meta,
                &model.data,
                cparams.clone(),
                DParams::default(),
            )
            .unwrap();
            // The same chunks, if the threads of C do not change their order.
            if cparams.nthreads == 1 {
                for (i, (chunk, _)) in c_chunks((*theirs).sc).iter().enumerate() {
                    let own = ours.schunk.chunk(i as i64).unwrap();
                    if !is_only_a_mark(chunk) {
                        assert_same(&own, chunk, &format!("round {round}, chunk {i}"));
                    }
                }
            }

            // Each side goes on with the array of the other one.
            let mut frame = std::ptr::null_mut();
            let (mut frame_len, mut needs_free) = (0, false);
            let code = ffi::b2nd_to_cframe(theirs, &mut frame, &mut frame_len, &mut needs_free);
            assert_eq!(code, 0);
            let copy = std::slice::from_raw_parts(frame, frame_len as usize).to_vec();
            if needs_free {
                free(frame.cast());
            }
            assert_eq!(ffi::b2nd_free(theirs), 0);
            let mut rust = B2ndArray::from_contiguous_frame(&copy).unwrap();
            let mut frame = ours.to_contiguous_frame().unwrap();
            let mut c = std::ptr::null_mut();
            let code = ffi::b2nd_from_cframe(frame.as_mut_ptr(), frame.len() as i64, true, &mut c);
            assert_eq!(code, 0);

            for step in 0..8 {
                let context = format!("round {round}, step {step}");
                let (start, stop) = model.random_slice(&mut random);
                let part_shape = [stop[0] - start[0], stop[1] - start[1]];
                let expected = model.get(start, stop);
                let mut part = vec![0; expected.len()];
                let code = b2nd_get_slice_cbuffer(&rust, &start, &stop, &mut part, &part_shape);
                assert!(code >= 0, "{context}: {code}");
                assert!(part == expected, "{context}");
                part.fill(0);
                let part_len = part.len() as i64;
                let code = ffi::b2nd_get_slice_cbuffer(
                    c,
                    start.as_ptr(),
                    stop.as_ptr(),
                    part.as_mut_ptr().cast(),
                    part_shape.as_ptr(),
                    part_len,
                );
                assert_eq!(code, 0, "{context}");
                assert!(part == expected, "{context}");

                let (start, stop) = model.random_slice(&mut random);
                let part_shape = [stop[0] - start[0], stop[1] - start[1]];
                let part_len = (part_shape[0] * part_shape[1]) as usize * typesize;
                let part = mixed_data(&mut random, part_len, typesize);
                model.set(start, stop, &part);
                let code = b2nd_set_slice_cbuffer(&part, &part_shape, &start, &stop, &mut rust);
                assert!(code >= 0, "{context}: {code}");
                let code = ffi::b2nd_set_slice_cbuffer(
                    part.as_ptr().cast(),
                    part_shape.as_ptr(),
                    part.len() as i64,
                    start.as_ptr(),
                    stop.as_ptr(),
                    c,
                );
                assert_eq!(code, 0, "{context}");
            }
            assert!(rust.to_dense_buffer().unwrap() == model.data);
            let mut dense = vec![0; len];
            let code = ffi::b2nd_to_cbuffer(c, dense.as_mut_ptr().cast(), len as i64);
            assert_eq!(code, 0);
            assert!(dense == model.data);
            assert_eq!(ffi::b2nd_free(c), 0);
        }
    }
}

#[test]
fn damaged_chunks_are_treated_as_in_c() {
    let Some(_guard) = c_with_blizz() else { return };
    let mut random = Random(seed());
    let start = Instant::now();
    let (mut accepted, mut rejected, mut stricter) = (0, 0, 0);
    while start.elapsed() < time_limit() {
        let typesize = random.pick(&TYPESIZES);
        let len = random_size(&mut random, 6000);
        let src = mixed_data(&mut random, len, typesize);
        let blocksize = random.pick(&[0, 0, 1024, 3000]);
        let clevel = 1 + random.below(9) as u8;
        let chunk = c_chunk(&cparams(clevel, typesize, blocksize), &src);
        let (mut ours, mut theirs) = (vec![0; len], vec![0; len]);
        for _ in 0..100 {
            let mut damaged = chunk.clone();
            for _ in 0..1 + random.below(3) {
                // The headers and the first bytes of the blocks matter most.
                let end = random.pick(&[OVERHEAD, OVERHEAD + 40, chunk.len(), chunk.len()]);
                let pos = random.below(end.min(chunk.len()));
                damaged[pos] = match random.below(3) {
                    0 => random.next() as u8,
                    1 => damaged[pos] ^ 1 << random.below(8),
                    _ => random.pick(&[0, 1, 255, 127, 128]),
                };
            }
            ours.fill(0xa5);
            theirs.fill(0xa5);
            let their_len = c_decompress(&damaged, &mut theirs);
            let result = decompress_chunk_into(&damaged, &mut ours);
            match (result, their_len) {
                (Ok(our_len), 0..) if our_len as i32 == their_len => {
                    accepted += 1;
                    assert!(ours[..our_len] == theirs[..our_len], "{damaged:?}");
                }
                (Err(_), i32::MIN..0) => rejected += 1,
                // Both sides check headers in their own ways, for all codecs. We also check
                // the places and lengths of the blocks more strictly. Only the codec itself has to agree.
                (result, _) => {
                    let same_header = damaged[..OVERHEAD] == chunk[..OVERHEAD];
                    let ours_only =
                        matches!(result, Err(error) if error != "Codec decompression failed");
                    assert!(
                        !same_header || ours_only,
                        "{result:?}, C {their_len}: {damaged:?}"
                    );
                    stricter += 1;
                }
            }
        }
    }
    println!("{accepted} accepted, {rejected} rejected, {stricter} checked differently");
}
