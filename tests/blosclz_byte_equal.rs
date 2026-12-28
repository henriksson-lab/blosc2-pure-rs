#![cfg(feature = "_ffi")]
//! Rust and C BloscLZ must give the same bytes, and accept the same streams.
//!
//! The library does not export C's BloscLZ functions, so this takes the streams out of chunks
//! with a single block.
use blosc2_pure_rs::codecs::blosclz;
use blosc2_pure_rs::compress::{compress, CParams};
use blosc2_pure_rs::constants::*;
mod common;
use common::ffi;

/// What stands before the stream: the header, the start of the block and its size.
const BEFORE_STREAM: usize = BLOSC_EXTENDED_HEADER_LENGTH + 4 + 4;

/// Older versions give other bytes.
const VERSION: &str = "2.7.2";

fn c_has_this_version() -> bool {
    let (mut name, mut version) = (std::ptr::null_mut(), std::ptr::null_mut());
    // SAFETY: C sets both pointers to strings that it allocated, which are not freed here.
    let version = unsafe {
        ffi::blosc2_get_complib_info(c"blosclz".as_ptr(), &mut name, &mut version);
        std::ffi::CStr::from_ptr(version)
    };
    let same = version.to_str() == Ok(VERSION);
    if !same {
        eprintln!("skipped, as the C library has BloscLZ {version:?} and not {VERSION}");
    }
    same
}

/// Compress to a chunk of one block, with no more than `room` bytes for the stream.
fn c_compress(data: &[u8], clevel: u8, room: usize) -> Option<Vec<u8>> {
    let mut out = vec![0u8; BEFORE_STREAM + room];
    // SAFETY: the pointers and lengths come from live slices.
    let len = unsafe {
        let mut cparams = ffi::blosc2_get_blosc2_cparams_defaults();
        cparams.compcode = BLOSC_BLOSCLZ;
        cparams.clevel = clevel;
        cparams.typesize = 1;
        cparams.nthreads = 1;
        cparams.blocksize = data.len() as i32;
        cparams.splitmode = BLOSC_NEVER_SPLIT;
        cparams.filters = [BLOSC_NOFILTER; BLOSC2_MAX_FILTERS];
        let cctx = ffi::blosc2_create_cctx(cparams);
        assert!(!cctx.is_null());
        let len = ffi::blosc2_compress_ctx(
            cctx,
            data.as_ptr().cast(),
            data.len() as i32,
            out.as_mut_ptr().cast(),
            out.len() as i32,
        );
        ffi::blosc2_free_ctx(cctx);
        len
    };
    assert!(len >= 0, "{len}");
    out.truncate(len as usize);
    // Not compressed: nothing, or only copied, all of it or the block.
    if out.is_empty() || out[2] & 0x2 != 0 || out.len() == BEFORE_STREAM + data.len() {
        return None;
    }
    let blocksize = i32::from_le_bytes(out[8..12].try_into().unwrap());
    assert_eq!(blocksize as usize, data.len());
    let stream_len = i32::from_le_bytes(out[BEFORE_STREAM - 4..BEFORE_STREAM].try_into().unwrap());
    assert_eq!(stream_len as usize, out.len() - BEFORE_STREAM);
    Some(out)
}

struct Random(u64);

impl Random {
    fn below(&mut self, n: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0.wrapping_mul(0x2545_F491_4F6C_DD1D) >> 33) as usize % n
    }
}

fn datasets(random: &mut Random) -> Vec<(&'static str, Vec<u8>)> {
    let wave: Vec<u8> = (0..32768)
        .flat_map(|i| ((i as f32 * 0.01).sin()).to_le_bytes())
        .collect();
    let planes = (0..4)
        .flat_map(|plane| wave.iter().skip(plane).step_by(4).copied())
        .collect::<Vec<_>>();
    let few = (0..40_000).map(|_| random.below(3) as u8).collect();
    let sparse = (0..70_000)
        .map(|i| if i % 131 == 0 { random.below(256) } else { 0 } as u8)
        .collect();
    let noise: Vec<u8> = (0..20_000).map(|_| random.below(256) as u8).collect();
    let mut noise_then_run = noise.clone();
    noise_then_run.resize(40_000, 9);
    // Matches at all kinds of distances, with special ones where the encoding changes.
    let mut copies: Vec<u8> = noise.iter().map(|byte| byte / 2).collect();
    while copies.len() < 200_000 {
        let distance = match random.below(4) {
            0 => 1 + random.below(40),
            1 => 8189 + random.below(6),
            2 => (65533 + random.below(8200)).min(copies.len()),
            _ => 1 + random.below(copies.len()),
        };
        let max_len = [12, 300, 9000][random.below(3)];
        for _ in 0..4 + random.below(max_len) {
            copies.push(copies[copies.len() - distance]);
        }
        for _ in 0..random.below(40) {
            copies.push(random.below(256) as u8);
        }
    }
    vec![
        ("wave", wave),
        ("planes", planes),
        ("few", few),
        ("sparse", sparse),
        ("noise", noise),
        ("noise then run", noise_then_run),
        ("copies", copies),
        ("tiny", b"0123456789".repeat(12)),
    ]
}

#[test]
fn blosclz_compressed_bytes_match_c() {
    let _b = common::Blosc2::new();
    if !c_has_this_version() {
        return;
    }
    let mut random = Random(1);
    let mut state = blosclz::HashState::new();
    let mut compressed = 0;
    for (name, data) in datasets(&mut random) {
        for clevel in 1..=9 {
            let mut check = |room: usize| {
                let chunk = c_compress(&data, clevel, room);
                let expected = chunk
                    .as_ref()
                    .map_or(&[][..], |chunk| &chunk[BEFORE_STREAM..]);
                let mut out = vec![0; room.min(data.len())];
                let len = blosclz::compress_with_state(clevel.into(), &data, &mut out, &mut state);
                assert_eq!(len as usize, expected.len(), "{name} {clevel} {room}");
                assert!(out[..len as usize] == *expected, "{name} {clevel} {room}");
                len as usize
            };
            let len = check(data.len());
            if len == 0 {
                continue;
            }
            compressed += 1;
            for room in [len + 1, len, len - 1, random.below(len), 66, 65] {
                check(room);
            }
        }
    }
    assert!(compressed > 40, "{compressed}");
}

#[test]
fn blosclz_accepts_the_same_damaged_streams_as_c() {
    let _b = common::Blosc2::new();
    if !c_has_this_version() {
        return;
    }
    let mut random = Random(2);
    let mut accepted = 0;
    for (name, data) in datasets(&mut random) {
        for clevel in [1, 9] {
            let Some(chunk) = c_compress(&data, clevel, data.len()) else {
                continue;
            };
            for round in 0..200 {
                let mut chunk = chunk.clone();
                for _ in 0..round % 4 {
                    let pos = BEFORE_STREAM + random.below(chunk.len() - BEFORE_STREAM);
                    chunk[pos] = match random.below(3) {
                        0 => 255,
                        1 => chunk[pos] ^ 1 << random.below(8),
                        _ => random.below(256) as u8,
                    };
                }
                let mut expected = vec![0u8; data.len()];
                // SAFETY: the pointers and lengths come from live slices.
                let c_len = unsafe {
                    ffi::blosc2_decompress(
                        chunk.as_ptr().cast(),
                        chunk.len() as i32,
                        expected.as_mut_ptr().cast(),
                        expected.len() as i32,
                    )
                };
                let mut out = vec![0u8; data.len()];
                let len = blosclz::decompress(&chunk[BEFORE_STREAM..], &mut out);
                // C reports a block that has another length as an error.
                assert_eq!(
                    len as usize == data.len(),
                    c_len >= 0,
                    "{name} {clevel} {round}: {len} {c_len}"
                );
                if c_len >= 0 {
                    assert!(out == expected, "{name} {clevel} {round}");
                    accepted += 1;
                }
            }
        }
    }
    assert!(accepted > 700, "{accepted}");
}

#[test]
fn blosclz_chunks_match_c_for_all_ways_to_split() {
    let _b = common::Blosc2::new();
    if !c_has_this_version() {
        return;
    }
    let mut random = Random(3);
    for (name, data) in datasets(&mut random) {
        for clevel in [1, 3, 5, 8, 9] {
            for typesize in [1, 2, 4, 8, 16] {
                for blocksize in [4 << 10, 32 << 10, 64 << 10, 256 << 10] {
                    for splitmode in [
                        BLOSC_ALWAYS_SPLIT,
                        BLOSC_NEVER_SPLIT,
                        BLOSC_AUTO_SPLIT,
                        BLOSC_FORWARD_COMPAT_SPLIT,
                    ] {
                        let cparams = CParams {
                            compcode: BLOSC_BLOSCLZ,
                            clevel,
                            typesize,
                            blocksize,
                            splitmode,
                            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
                            nthreads: 1,
                            ..Default::default()
                        };
                        let chunk = compress(&data, &cparams).unwrap();
                        let mut expected = vec![0u8; data.len() + 4096 + BLOSC2_MAX_OVERHEAD];
                        // SAFETY: the pointers and lengths come from live slices.
                        let len = unsafe {
                            let mut c_cparams = ffi::blosc2_get_blosc2_cparams_defaults();
                            c_cparams.compcode = BLOSC_BLOSCLZ;
                            c_cparams.clevel = clevel;
                            c_cparams.typesize = typesize;
                            c_cparams.blocksize = blocksize;
                            c_cparams.splitmode = splitmode;
                            c_cparams.filters = cparams.filters;
                            c_cparams.nthreads = 1;
                            let cctx = ffi::blosc2_create_cctx(c_cparams);
                            assert!(!cctx.is_null());
                            let len = ffi::blosc2_compress_ctx(
                                cctx,
                                data.as_ptr().cast(),
                                data.len() as i32,
                                expected.as_mut_ptr().cast(),
                                expected.len() as i32,
                            );
                            ffi::blosc2_free_ctx(cctx);
                            len
                        };
                        assert!(len > 0, "{len}");
                        assert!(
                            chunk == expected[..len as usize],
                            "{name}: {} and {len} bytes, {cparams:?}",
                            chunk.len()
                        );
                    }
                }
            }
        }
    }
}
