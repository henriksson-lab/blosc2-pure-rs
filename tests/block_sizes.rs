//! Automatic and requested block sizes, after `test_blocksize_typesize.c` of C-Blosc2.

use blosc2_pure_rs::compress::{
    chunk_sizes, compress, compress_many, decompress_with_threads, CParams,
};
use blosc2_pure_rs::constants::*;

const MAX_NBYTES: usize = 1 << 20;

fn data(nbytes: usize) -> Vec<u8> {
    (0..nbytes).map(|i| ((i * 7) ^ (i >> 5)) as u8).collect()
}

fn cparams(compcode: u8, filter: u8, typesize: i32, blocksize: i32, nthreads: i16) -> CParams {
    CParams {
        compcode,
        clevel: 5,
        typesize,
        blocksize,
        nthreads,
        filters: [0, 0, 0, 0, 0, filter],
        ..Default::default()
    }
}

/// The block size in the header is the one used, which holds whole items.
#[test]
fn requested_blocksize_that_is_not_a_multiple_of_the_typesize() {
    for compcode in [BLOSC_BLOSCLZ, BLOSC_LZ4] {
        for filter in [BLOSC_NOFILTER, BLOSC_SHUFFLE, BLOSC_BITSHUFFLE] {
            for typesize in [3, 4, 17, 255] {
                for multiple in [1, 40, 1000] {
                    for blocksize in [typesize * multiple + 1, typesize * (multiple + 1) - 1] {
                        for nbytes in [5000, 40001] {
                            let src = data(nbytes);
                            for nthreads in [1, 2] {
                                let cparams =
                                    cparams(compcode, filter, typesize, blocksize, nthreads);
                                let chunk = compress(&src, &cparams).unwrap();
                                let stored = chunk_sizes(&chunk).unwrap().2 as i32;
                                assert_eq!(
                                    stored,
                                    blocksize.min(nbytes as i32) / typesize * typesize
                                );
                                assert!(decompress_with_threads(&chunk, nthreads).unwrap() == src);
                            }
                        }
                    }
                }
            }
        }
    }
}

/// A typesize above 255 is stored as 1, so the blocks are those of single bytes too.
#[test]
fn large_typesize_is_a_byte_stream() {
    for typesize in [256, 300, 1000] {
        for nbytes in [1, 32, 200, 1000, 70000, MAX_NBYTES] {
            let src = data(nbytes);
            for filter in [BLOSC_NOFILTER, BLOSC_SHUFFLE, BLOSC_BITSHUFFLE] {
                let bytes = compress(&src, &cparams(BLOSC_LZ4, filter, 1, 0, 1)).unwrap();
                let chunk = compress(&src, &cparams(BLOSC_LZ4, filter, typesize, 0, 1)).unwrap();
                assert_eq!(chunk[BLOSC2_CHUNK_TYPESIZE], 1);
                assert!(
                    chunk == bytes,
                    "typesize {typesize} nbytes {nbytes} filter {filter}"
                );
                assert!(decompress_with_threads(&chunk, 1).unwrap() == src);
            }
        }
    }
}

#[test]
fn automatic_blocksize_depends_on_threads_for_fast_codecs() {
    let src = data(MAX_NBYTES);
    for (compcode, filter, nthreads, requested_kib, expected_kib) in [
        (BLOSC_BLOSCLZ, BLOSC_SHUFFLE, 1, 0, 512),
        (BLOSC_BLOSCLZ, BLOSC_SHUFFLE, 4, 0, 256),
        (BLOSC_LZ4, BLOSC_SHUFFLE, 16, 0, 128),
        (BLOSC_LZ4, BLOSC_BITSHUFFLE, 16, 0, 64),
        (BLOSC_LZ4, BLOSC_SHUFFLE, 16, 384, 384),
        (BLOSC_LZ4HC, BLOSC_SHUFFLE, 16, 0, 256),
        (BLOSC_ZSTD, BLOSC_SHUFFLE, 16, 0, 512),
    ] {
        let cparams = cparams(compcode, filter, 8, requested_kib * 1024, nthreads);
        let chunk = compress(&src, &cparams).unwrap();
        assert_eq!(chunk_sizes(&chunk).unwrap().2, expected_kib * 1024);
        assert!(decompress_with_threads(&chunk, 1).unwrap() == src);

        // The chunks of `compress_many` are the same, although each is made by one thread.
        let many = compress_many(&[&src, &src[..100]], &cparams).unwrap();
        assert!(many[0] == chunk);
    }

    // Six threads aim for four blocks, rounded down to whole items.
    let cparams = CParams {
        clevel: 9,
        ..cparams(BLOSC_LZ4, BLOSC_SHUFFLE, 3, 0, 6)
    };
    for (nbytes, expected) in [(900_009, 225_000), (60_000, 60_000), (900_009, 225_000)] {
        let chunk = compress(&src[..nbytes], &cparams).unwrap();
        assert_eq!(chunk_sizes(&chunk).unwrap().2, expected);
        assert!(decompress_with_threads(&chunk, 1).unwrap() == src[..nbytes]);
    }
}
