#![cfg(feature = "_ffi")]
//! `BLOSC_BLOSC1_COMPAT` gives the bytes of C. This is the only test of this binary, because
//! it sets the variable for the whole process.

mod common;

use blosc2_pure_rs::compress::{blosc1_set_compressor, blosc1_set_splitmode, blosc2_compress};
use blosc2_pure_rs::constants::*;
use common::ffi;

#[test]
fn chunks_in_the_format_of_blosc1_match_c() {
    let _b = common::Blosc2::new();
    // Older versions wrote the version number of Blosc2 and runs, which Blosc1 cannot read.
    if (ffi::BLOSC2_VERSION_MAJOR, ffi::BLOSC2_VERSION_MINOR) < (3, 10) {
        return;
    }
    // SAFETY: no other thread runs yet.
    unsafe { std::env::set_var("BLOSC_BLOSC1_COMPAT", "1") };
    let mut state = 9u32;
    let (mut raw, mut same, mut smaller) = (0, 0, 0);
    for kind in 0..3 {
        let data: Vec<u8> = (0..70_000usize)
            .map(|i| match kind {
                0 => ((i * 7) ^ (i >> 5)) as u8,
                1 => 0,
                _ => {
                    state = state.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
                    (state >> 24) as u8
                }
            })
            .collect();
        for name in ["blosclz", "lz4", "lz4hc", "zlib", "zstd"] {
            let c_name = std::ffi::CString::new(name).unwrap();
            blosc1_set_compressor(name).unwrap();
            assert!(unsafe { ffi::blosc1_set_compressor(c_name.as_ptr()) } >= 0);
            for splitmode in [
                BLOSC_ALWAYS_SPLIT,
                BLOSC_NEVER_SPLIT,
                BLOSC_FORWARD_COMPAT_SPLIT,
            ] {
                blosc1_set_splitmode(splitmode);
                unsafe { ffi::blosc1_set_splitmode(splitmode) };
                for filter in [BLOSC_NOFILTER, BLOSC_SHUFFLE, BLOSC_BITSHUFFLE] {
                    for typesize in [1, 3, 4, 16, 17, 300] {
                        for nbytes in [0usize, 1, 31, 32, 500, 4097, 70_000] {
                            for clevel in [0, 5] {
                                let src = &data[..nbytes];
                                let size =
                                    (nbytes + BLOSC_MIN_HEADER_LENGTH).max(BLOSC2_MAX_OVERHEAD);
                                let mut rust = vec![0; size];
                                let mut c = vec![0u8; size];
                                let rc = blosc2_compress(
                                    clevel,
                                    filter as i32,
                                    typesize,
                                    src,
                                    nbytes as i32,
                                    &mut rust,
                                    size as i32,
                                );
                                let c_rc = unsafe {
                                    ffi::blosc2_compress(
                                        clevel,
                                        filter as i32,
                                        typesize,
                                        src.as_ptr().cast(),
                                        nbytes as i32,
                                        c.as_mut_ptr().cast(),
                                        size as i32,
                                    )
                                };
                                let case = format!(
                                    "{name} split {splitmode} filter {filter} typesize \
                                     {typesize} nbytes {nbytes} clevel {clevel} kind {kind}"
                                );
                                assert!(rc > 0 || nbytes == 0, "{case}: {rc}");
                                let len = rc as usize;
                                if rc < c_rc {
                                    // C gives the codec only the rest of the destination, with
                                    // which Zstd fails although its output fits.
                                    assert_eq!(name, "zstd", "{case}: {rc} {c_rc}");
                                    assert_ne!(c[2] & BLOSC_MEMCPYED, 0, "{case}");
                                    smaller += 1;
                                } else {
                                    assert_eq!(rc, c_rc, "{case}");
                                    assert!(rust[..len] == c[..len], "{case}");
                                    same += 1;
                                }
                                raw += u32::from(rust[2] & BLOSC_MEMCPYED != 0 && clevel > 0);
                                let mut back = vec![1u8; nbytes];
                                let rc = unsafe {
                                    ffi::blosc2_decompress(
                                        rust.as_ptr().cast(),
                                        len as i32,
                                        back.as_mut_ptr().cast(),
                                        nbytes as i32,
                                    )
                                };
                                assert_eq!(rc, nbytes as i32, "{case}");
                                assert!(back == src, "{case}");
                            }
                        }
                    }
                }
            }
        }
    }
    println!("{same} the same, {smaller} smaller than those of C, {raw} raw");
    assert!(raw > 100 && smaller * 50 < same, "{raw} {same} {smaller}");
}
