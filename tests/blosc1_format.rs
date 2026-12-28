//! Chunks in the format of Blosc1, after `test_blosc1_format.c` of C-Blosc2.

use blosc2_pure_rs::compress::{
    blosc2_ctx_get_blosc1_format, blosc2_ctx_set_blosc1_format, blosc2_error_code,
    decompress_with_threads, CContext, CParams,
};
use blosc2_pure_rs::constants::*;

const CODECS: [u8; 5] = [
    BLOSC_BLOSCLZ,
    BLOSC_LZ4,
    BLOSC_LZ4HC,
    BLOSC_ZLIB,
    BLOSC_ZSTD,
];
const FILTERS: [u8; 3] = [BLOSC_NOFILTER, BLOSC_SHUFFLE, BLOSC_BITSHUFFLE];

fn data(nbytes: usize) -> Vec<u8> {
    (0..nbytes).map(|i| ((i * 7) ^ (i >> 5)) as u8).collect()
}

fn blosc1_context(cparams: CParams) -> CContext {
    let mut context = CContext::new(cparams);
    context.set_blosc1_format(true);
    context
}

fn roundtrip(
    compcode: u8,
    filter: u8,
    typesize: i32,
    nbytes: usize,
    blocksize: i32,
    nthreads: i16,
) {
    let src = data(nbytes);
    let cparams = CParams {
        compcode,
        typesize,
        blocksize,
        nthreads,
        filters: [0, 0, 0, 0, 0, filter],
        ..Default::default()
    };
    let chunk = blosc1_context(cparams.clone()).compress(&src).unwrap();
    assert_eq!(chunk[BLOSC2_CHUNK_VERSION], BLOSC1_VERSION_FORMAT);
    assert!(
        decompress_with_threads(&chunk, nthreads).unwrap() == src,
        "nbytes {nbytes} {cparams:?}"
    );
}

#[test]
fn header_and_flag() {
    let src = data(4096);
    let mut context = CContext::new(CParams {
        typesize: 4,
        ..Default::default()
    });
    let plain = context.compress(&src).unwrap();
    assert_ne!(plain[0], BLOSC1_VERSION_FORMAT);
    assert!(!blosc2_ctx_get_blosc1_format(&context));
    assert_eq!(blosc2_ctx_set_blosc1_format(&mut context, true), 0);
    assert!(blosc2_ctx_get_blosc1_format(&context));
    assert_eq!(context.compress(&src).unwrap()[0], BLOSC1_VERSION_FORMAT);
    assert!(context.compress_vl_blocks(&[&src]).is_err());
    context.set_blosc1_format(false);
    assert!(context.compress(&src).unwrap() == plain);

    let raw = blosc1_context(CParams {
        clevel: 0,
        ..Default::default()
    })
    .compress(&src)
    .unwrap();
    assert_eq!(raw.len(), src.len() + BLOSC_MIN_HEADER_LENGTH);
    assert_eq!(raw[0], BLOSC1_VERSION_FORMAT);
}

#[test]
fn unsupported_parameters_are_refused() {
    let src = data(4096);
    let last = |filter| [0, 0, 0, 0, 0, filter];
    let base = CParams {
        typesize: 4,
        ..Default::default()
    };
    for (cparams, code) in [
        (
            CParams {
                filters: [0, 0, 0, 0, BLOSC_SHUFFLE, BLOSC_SHUFFLE],
                ..base.clone()
            },
            BLOSC2_ERROR_FILTER_PIPELINE,
        ),
        (
            CParams {
                filters: last(BLOSC_DELTA),
                ..base.clone()
            },
            BLOSC2_ERROR_FILTER_PIPELINE,
        ),
        (
            CParams {
                filters: last(BLOSC_TRUNC_PREC),
                ..base.clone()
            },
            BLOSC2_ERROR_FILTER_PIPELINE,
        ),
        (
            CParams {
                filters_meta: [0, 0, 0, 0, 0, 2],
                ..base.clone()
            },
            BLOSC2_ERROR_FILTER_PIPELINE,
        ),
        (
            CParams {
                use_dict: true,
                compcode: BLOSC_ZSTD,
                ..base.clone()
            },
            BLOSC2_ERROR_INVALID_PARAM,
        ),
        (
            CParams {
                compcode: 3,
                ..base.clone()
            },
            BLOSC2_ERROR_CODEC_SUPPORT,
        ),
        (
            CParams {
                typesize: 0,
                ..base.clone()
            },
            BLOSC2_ERROR_INVALID_PARAM,
        ),
        (
            CParams {
                typesize: -1,
                ..base.clone()
            },
            BLOSC2_ERROR_INVALID_PARAM,
        ),
    ] {
        let err = blosc1_context(cparams.clone()).compress(&src).unwrap_err();
        assert_eq!(blosc2_error_code(err), code, "{err} {cparams:?}");
    }
}

#[test]
fn codecs_and_filters_roundtrip() {
    for compcode in CODECS {
        for filter in FILTERS {
            for typesize in [1, 2, 3, 4, 8, 16, 17, 32, 300] {
                for nbytes in [1, 31, 32, 33, 1000, 4097, 40001, 65536] {
                    roundtrip(compcode, filter, typesize, nbytes, 0, 1);
                }
            }
            for typesize in [1, 4, 8, 16, 17] {
                for blocksize in [0, 1024, 4096] {
                    for nthreads in [2, 4] {
                        roundtrip(compcode, filter, typesize, 40001, blocksize, nthreads);
                    }
                }
            }
        }
    }
}

#[test]
fn filter_in_any_slot() {
    let src = data(4096);
    for slot in 0..BLOSC2_MAX_FILTERS {
        for filter in [BLOSC_SHUFFLE, BLOSC_BITSHUFFLE] {
            let mut filters = [0; BLOSC2_MAX_FILTERS];
            filters[slot] = filter;
            let chunk = blosc1_context(CParams {
                typesize: 4,
                filters,
                ..Default::default()
            })
            .compress(&src)
            .unwrap();
            assert!(decompress_with_threads(&chunk, 1).unwrap() == src);
        }
    }
}

/// C-Blosc 1.x only splits blocks with a typesize up to 16 and 128 items or more.
#[test]
fn split_flag() {
    let src = data(16 * 1024);
    for (typesize, blocksize, split) in [
        (4, 4096, true),
        (4, 512, true),
        (4, 508, false),
        (4, 256, false),
        (16, 4096, true),
        (17, 17 * 256, false),
        (32, 32 * 256, false),
        (1, 100, false),
        (1, 128, true),
    ] {
        let chunk = blosc1_context(CParams {
            compcode: BLOSC_LZ4,
            typesize,
            blocksize,
            splitmode: BLOSC_ALWAYS_SPLIT,
            ..Default::default()
        })
        .compress(&src)
        .unwrap();
        assert_eq!(chunk[BLOSC2_CHUNK_FLAGS] & BLOSC_DONT_SPLIT == 0, split);
    }
}
