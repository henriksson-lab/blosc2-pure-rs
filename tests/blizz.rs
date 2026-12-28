//! The Blizz codec through the public functions. Upstream: test_blizz.c. The checks of
//! single blocks are next to the codec.

use blosc2_pure_rs::compress::*;
use blosc2_pure_rs::schunk::Schunk;
use blosc2_pure_rs::*;

const HEADER: usize = BLOSC_EXTENDED_HEADER_LENGTH;

fn cparams(clevel: u8, typesize: i32) -> CParams {
    CParams {
        compcode: BLOSC_BLIZZ,
        clevel,
        typesize,
        filters: [0; BLOSC2_MAX_FILTERS],
        ..Default::default()
    }
}

fn compress(cparams: &CParams, src: &[u8]) -> Vec<u8> {
    CContext::new(cparams.clone()).compress_chunk(src).unwrap()
}

/// The length, or the error code of C.
fn decompress_c(chunk: &[u8], dest: &mut [u8], dparams: DParams) -> i32 {
    let context = blosc2_create_dctx(dparams).unwrap();
    let destsize = dest.len() as i32;
    blosc2_decompress_ctx(&context, chunk, chunk.len() as i32, dest, destsize)
}

fn load32(bytes: &[u8]) -> i32 {
    i32::from_le_bytes(bytes[..4].try_into().unwrap())
}

struct Random(u32);

impl Random {
    fn byte(&mut self) -> u8 {
        self.0 = self.0.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
        (self.0 >> 24) as u8
    }
}

#[test]
fn names_and_versions() {
    assert_eq!(BLOSC_BLIZZ, 6);
    assert_eq!(blosc2_compcode_to_compname(6), Some("blizz"));
    assert_eq!(blosc2_compname_to_compcode("blizz"), Some(6));
    assert!(blosc2_list_compressors().ends_with(",blizz"));
    assert_eq!(
        blosc2_get_complib_info("blizz"),
        Some((BLOSC_BLIZZ_LIB, "Blizz", "1.0.0beta1"))
    );
    assert_eq!(blosc2_get_complib_info("nf12"), None);
}

#[test]
fn other_headers_are_refused() {
    let src: Vec<u8> = (0..65536).map(|i| (i / 32) as u8).collect();
    let mut dest = vec![0; src.len()];
    let mut chunk = compress(&cparams(9, 4), &src);
    assert!(chunk.len() < src.len());
    assert_eq!(chunk[BLOSC2_CHUNK_FLAGS] >> 5, BLOSC_BLIZZ_FORMAT);
    assert_eq!(chunk[BLOSC2_CHUNK_VERSIONLZ], BLOSC_BLIZZ_VERSION_FORMAT);
    assert_eq!(chunk_compressor_library(&chunk), Some("Blizz"));
    assert_eq!(decompress_c(&chunk, &mut dest, DParams::default()), 65536);
    assert!(dest == src);

    chunk[BLOSC2_CHUNK_VERSIONLZ] += 1;
    let code = decompress_c(&chunk, &mut dest, DParams::default());
    assert_eq!(code, BLOSC2_ERROR_VERSION_SUPPORT);
    assert!(getitem(&chunk, 0, 4).is_err());
    chunk[BLOSC2_CHUNK_VERSIONLZ] -= 1;

    // The same chunk with the header of Blosc1.
    let removed = HEADER - BLOSC_MIN_HEADER_LENGTH;
    let blocksize = load32(&chunk[BLOSC2_CHUNK_BLOCKSIZE..]) as usize;
    let mut old = chunk.clone();
    old.drain(BLOSC_MIN_HEADER_LENGTH..HEADER);
    old[BLOSC2_CHUNK_FLAGS] &= !(BLOSC_DOSHUFFLE | BLOSC_DOBITSHUFFLE);
    let len = old.len() as i32;
    old[BLOSC2_CHUNK_CBYTES..][..4].copy_from_slice(&len.to_le_bytes());
    for i in 0..src.len().div_ceil(blocksize) {
        let start = &mut old[BLOSC_MIN_HEADER_LENGTH + 4 * i..][..4];
        let moved = load32(start) - removed as i32;
        start.copy_from_slice(&moved.to_le_bytes());
    }
    let code = decompress_c(&old, &mut dest, DParams::default());
    assert_eq!(code, BLOSC2_ERROR_INVALID_HEADER);
    assert_eq!(
        getitem_c(&old, 0, 4, &mut dest[..16]),
        BLOSC2_ERROR_INVALID_HEADER
    );

    // Bytes that are only copied do not make a difference.
    old.truncate(BLOSC_MIN_HEADER_LENGTH);
    old.extend(&src);
    old[BLOSC2_CHUNK_FLAGS] = BLOSC_BLIZZ_FORMAT << 5 | BLOSC_MEMCPYED;
    let len = old.len() as i32;
    old[BLOSC2_CHUNK_CBYTES..][..4].copy_from_slice(&len.to_le_bytes());
    let code = decompress_c(&old, &mut dest, DParams::default());
    assert_eq!(code, BLOSC2_ERROR_INVALID_HEADER);
}

#[test]
fn frames_keep_the_codec() {
    let src: Vec<u8> = (0..65536).map(|i| (i / 32) as u8).collect();
    let mut schunk = Schunk::new(cparams(9, 4), DParams::default());
    schunk.append_buffer(&src).unwrap();
    let copy = Schunk::from_contiguous_frame(&schunk.to_contiguous_frame().unwrap()).unwrap();
    assert_eq!(copy.cparams.compcode, BLOSC_BLIZZ);
    assert_eq!(copy.cparams.clevel, 9);
    assert!(copy.decompress_chunk(0).unwrap() == src);
}

fn copy_postfilter(params: &mut PostfilterParams) -> i32 {
    params.output.copy_from_slice(params.input);
    0
}

/// Fails unless the output has only 0xa5 before the postfilter runs.
fn untouched_postfilter(params: &mut PostfilterParams) -> i32 {
    i32::from(params.output.iter().any(|&byte| byte != 0xa5))
}

#[test]
fn layouts_and_postfilters() {
    const BLOCK: usize = 32768;
    let mut random = Random(1234);
    let mut src = vec![0; 4 * BLOCK];
    for i in 0..BLOCK {
        src[i] = if i % 2 == 1 { 17 } else { (i / 2) as u8 };
        src[BLOCK + i] = if i % 2 == 1 { 23 } else { (i / 2 % 8) as u8 };
        src[2 * BLOCK + i] = random.byte();
        src[3 * BLOCK + i] = 37;
    }
    let cparams = CParams {
        blocksize: BLOCK as i32,
        nthreads: 4,
        ..cparams(5, 2)
    };
    let chunk = compress(&cparams, &src);
    assert_ne!(chunk[BLOSC2_CHUNK_FLAGS] & 0x10, 0);
    let block = |i: usize| &chunk[load32(&chunk[HEADER + 4 * i..]) as usize..];
    // The layout, and 4 for byte deltas.
    assert_eq!(block(0)[4] & 7, BLOSC_SHUFFLE | 4);
    assert_eq!(block(1)[4] & 7, BLOSC_BITSHUFFLE);
    assert_eq!(load32(block(2)), BLOCK as i32);
    assert_eq!(load32(block(3)), -37);
    assert!(decompress_chunk(&chunk).unwrap() == src);

    let src = &src[..2 * BLOCK];
    let chunk = compress(&cparams, src);
    for nthreads in [1, 2] {
        let mut dest = vec![0; src.len()];
        let dparams = |postfilter| DParams {
            nthreads,
            postfilter: Some(postfilter),
            ..Default::default()
        };
        let code = decompress_c(&chunk, &mut dest, dparams(copy_postfilter));
        assert_eq!(code, src.len() as i32);
        assert!(dest == src);

        dest.fill(0xa5);
        let code = decompress_c(&chunk, &mut dest, dparams(untouched_postfilter));
        assert_eq!(code, src.len() as i32);
        assert!(dest.iter().all(|&byte| byte == 0xa5));

        // Items go through a buffer of their own, so here only the result matters.
        let context = blosc2_create_dctx(dparams(copy_postfilter)).unwrap();
        let (len, part) = (chunk.len() as i32, &mut dest[..BLOCK]);
        let nitems = BLOCK as i32 / 2;
        let code = blosc2_getitem_ctx_c(&context, &chunk, len, 0, nitems, part, BLOCK as i32);
        assert_eq!(code, BLOCK as i32);
        assert!(*part == src[..BLOCK]);
    }
}

#[test]
fn automatic_block_sizes() {
    let mut src = vec![0; 1 << 20];
    src[0] = 1;
    for (clevel, nthreads, kib) in [(1, 1, 128), (5, 12, 128), (9, 16, 64)] {
        let cparams = CParams {
            nthreads,
            ..cparams(clevel, 8)
        };
        let chunk = compress(&cparams, &src);
        assert_eq!(load32(&chunk[BLOSC2_CHUNK_BLOCKSIZE..]), kib * 1024);
    }
}

#[test]
fn all_levels() {
    const LEN: usize = 100_003;
    let mut random = Random(1234);
    for typesize in [1, 2, 3, 4, 8] {
        for (nthreads, clevel) in [1, 4].iter().flat_map(|n| (0..=9).map(move |c| (*n, c))) {
            let blocksize = 32768 / typesize * typesize;
            let cparams = CParams {
                nthreads,
                blocksize: blocksize as i32,
                ..cparams(clevel, typesize as i32)
            };
            for noise in [false, true] {
                let len = LEN / typesize * typesize;
                let src: Vec<u8> = (0..len)
                    .map(|i| match noise || (typesize > 1 && i % typesize == 0) {
                        true => random.byte(),
                        false => (i / 80) as u8,
                    })
                    .collect();
                let chunk = compress(&cparams, &src);
                assert!(chunk.len() <= src.len() + HEADER);
                assert!(decompress_chunk_with_threads(&chunk, nthreads).unwrap() == src);
                // Across the end of the first block.
                let start = blocksize / typesize - 3;
                let items = getitem(&chunk, start, 17).unwrap();
                assert!(items == src[start * typesize..][..17 * typesize]);
            }
        }
    }
}

fn copy_prefilter(params: &mut PrefilterParams) -> i32 {
    params.output.copy_from_slice(params.input);
    0
}

#[test]
fn parameters_that_do_not_fit() {
    let src = vec![3; 65536];
    let mut shuffled = cparams(9, 4);
    shuffled.filters[BLOSC2_MAX_FILTERS - 1] = BLOSC_SHUFFLE;
    let bad = [
        shuffled,
        CParams {
            compcode_meta: 1,
            ..cparams(9, 4)
        },
        CParams {
            splitmode: BLOSC_ALWAYS_SPLIT,
            ..cparams(9, 4)
        },
        CParams {
            prefilter: Some(copy_prefilter),
            ..cparams(9, 4)
        },
        CParams {
            use_dict: true,
            ..cparams(9, 4)
        },
    ];
    for (i, cparams) in bad.into_iter().enumerate() {
        let result = CContext::new(cparams.clone()).compress_chunk(&src);
        assert!(result.is_err(), "case {i}");
        // As for other codecs, blocks with own lengths go without the dictionary.
        let result = compress_vl_blocks(&[&src], &cparams);
        assert_eq!(result.is_err(), !cparams.use_dict, "case {i}");
        let mut schunk = Schunk::new(cparams, DParams::default());
        assert!(schunk.append_buffer(&src).is_err(), "case {i}");
    }
}

#[test]
fn blocks_with_own_lengths() {
    let mut random = Random(5);
    let blocks: Vec<Vec<u8>> = [1, 100, 70_000, 4096]
        .iter()
        .map(|&len| {
            (0..len)
                .map(|i| random.byte() & 3 | (i >> 8) as u8)
                .collect()
        })
        .collect();
    let refs: Vec<&[u8]> = blocks.iter().map(Vec::as_slice).collect();
    // C reads outside of its tables at level 0.
    for clevel in 0..=9 {
        let chunk = compress_vl_blocks(&refs, &cparams(clevel, 2)).unwrap();
        assert!(decompress_vl_blocks(&chunk).unwrap() == blocks);
    }
}
